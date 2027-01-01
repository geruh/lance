// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Single-domain L0-to-L1 flush and L1/index compaction planning for Manifest LSM.

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};

use crate::feature_flags::{CoveringContract, tracks_index_minor_versions};
use crate::format::manifest_lsm::LsmDomain;
use crate::format::{Fragment, Manifest, pb};
use crate::transaction::{CompactFlush, CompactMerge};

use super::super::{
    LsmConfig, MAINTENANCE_REQUIRED_PREFIX, frag_l1_partition_count, idx_l1_partition_count,
    maintenance_required_error, read_frag_l0_actions, read_idx_l0_actions, rebind_frag_root,
    rebind_idx_root, validate_superblock_base_id,
};
use super::select::{
    RangeKey, blocked_packs_for_coalesce, check_frag_compaction_budget, check_l1_merge_budget,
    classify_l1_ranges, find_coalesce_groups, select_frag_compaction_candidates,
    total_frag_l1_run_bytes,
};
use super::{
    FragmentMembership, MAX_L1_BYTES, MAX_L1_PARTITIONS, MAX_PENDING_RUNS, PlannedCompaction,
    check_frag_run_budget, check_idx_run_budget, compute_root_live_fragment_ids,
    count_frag_l1_buckets, prepare_partitioned_frag_l1, put_prepared_frag_l1,
};
use crate::io::manifest_lsm::arrow_leaf::PrefixBudget;
use crate::io::manifest_lsm::codec::{
    encode_index_metadata, encode_roaring_bitmap, index_sort_key,
};
use crate::io::manifest_lsm::sst::{
    prepare_frag_base_packs, prepare_idx_delta_pack, write_idx_base_packs,
};
use crate::io::manifest_lsm::store::{
    LSM_READ_CONCURRENCY, LsmManifestReader, coalesce_action_list, join_relative_path,
};

pub async fn plan_l0_flush_to_l1(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    domain: LsmDomain,
    config: &LsmConfig,
) -> Result<Option<PlannedCompaction>> {
    plan_domain_compaction_impl(
        object_store,
        base_path,
        reader,
        snapshot_manifest,
        domain,
        config,
        true,
    )
    .await
}

/// Plan a single-domain metadata compaction for `LsmDomain::Frag` or `LsmDomain::Idx`.
pub async fn plan_domain_compaction(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    domain: LsmDomain,
    config: &LsmConfig,
) -> Result<Option<PlannedCompaction>> {
    plan_domain_compaction_impl(
        object_store,
        base_path,
        reader,
        snapshot_manifest,
        domain,
        config,
        false,
    )
    .await
}

/// An L1 merge starts at the L2 base, before any of the runs covered by the
/// root's live-ID bitmap. A zero-net removal cancels an insert only if that
/// ID was absent from the base. Existing fragments can have zero visible rows.
async fn cancel_l1_insert_removals(
    actions: &mut Vec<pb::FragmentDeltaAction>,
    (packs, leaves): (&[pb::FragmentBasePackRef], &[pb::FragmentLeafPointer]),
    reader: &LsmManifestReader,
    manifest: &Manifest,
    budget: &PrefixBudget,
    mut merge_bytes: u64,
    config: &LsmConfig,
) -> Result<()> {
    let mut last_pack = None;
    let mut cancelled = Vec::new();
    let mut fragments: Vec<Fragment> = Vec::new();
    for action in actions.iter() {
        if action.visible_rows_delta != 0
            || !matches!(
                action.action,
                Some(pb::fragment_delta_action::Action::RemoveFragment(_))
            )
        {
            continue;
        }

        let id = action.fragment_id;
        let pos = leaves.partition_point(|leaf| leaf.max_fragment_id < id);
        let Some(leaf) = leaves.get(pos).filter(|leaf| id >= leaf.min_fragment_id) else {
            // Includes the common case of an append beyond the last base ID.
            cancelled.push(id);
            continue;
        };
        let pack = &packs[leaf.pack_index as usize];
        if id == leaf.min_fragment_id
            || id == leaf.max_fragment_id
            || pack.max_fragment_id - pack.min_fragment_id + 1 == pack.num_entries
        {
            continue;
        }

        // Only interior IDs in sparse packs are ambiguous. Coalesced actions
        // are sorted, so each such leaf is read at most once.
        if fragments.last().is_none_or(|f| f.id < id) {
            if last_pack != Some(leaf.pack_index) {
                let bytes = pack.object.as_ref().map_or(0, |o| o.file_size_bytes);
                merge_bytes = merge_bytes.saturating_add(bytes);
                check_l1_merge_budget(merge_bytes, config)?;
                last_pack = Some(leaf.pack_index);
            }
            let start = leaves.partition_point(|l| l.pack_index < leaf.pack_index);
            let end = leaves.partition_point(|l| l.pack_index <= leaf.pack_index);
            let (base, _) = reader
                .open_frag_base_pack_leaf_reader(manifest, None, pack, end - start)
                .await?;
            fragments = base.read_leaf_fragments(leaf, budget).await?;
        }
        if fragments.binary_search_by_key(&id, |f| f.id).is_err() {
            cancelled.push(id);
        }
    }
    if !cancelled.is_empty() {
        actions.retain(|a| cancelled.binary_search(&a.fragment_id).is_err());
    }
    Ok(())
}

async fn plan_domain_compaction_impl(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    domain: LsmDomain,
    config: &LsmConfig,
    l0_flush_only: bool,
) -> Result<Option<PlannedCompaction>> {
    let Some(lsm) = &snapshot_manifest.manifest_lsm else {
        return Ok(None);
    };
    let inherited_base = validate_superblock_base_id(lsm, &snapshot_manifest.base_paths)?;
    let loaded_sb = reader.load_superblock(snapshot_manifest).await?;
    let sb = &loaded_sb.superblock;

    if l0_flush_only {
        match domain {
            LsmDomain::Frag => {
                let runs = sb
                    .fragment_root
                    .as_ref()
                    .map_or(&[][..], |r| r.l1_runs.as_slice());
                if runs.len() >= MAX_PENDING_RUNS {
                    return Err(maintenance_required_error(format!(
                        "{MAINTENANCE_REQUIRED_PREFIX} for {domain:?} before another flush ({} pending runs). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                        runs.len()
                    )));
                }
                check_frag_run_budget(runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
            }
            LsmDomain::Idx => {
                let runs = sb
                    .index_root
                    .as_ref()
                    .map_or(&[][..], |r| r.l1_runs.as_slice());
                if runs.len() >= MAX_PENDING_RUNS {
                    return Err(maintenance_required_error(format!(
                        "{MAINTENANCE_REQUIRED_PREFIX} for {domain:?} before another flush ({} pending runs). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                        runs.len()
                    )));
                }
                check_idx_run_budget(runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
            }
        }
    }

    match domain {
        LsmDomain::Frag => {
            let orig_root = sb.fragment_root.clone();
            let mut root = orig_root.clone().unwrap_or_default();
            if let Some(base_id) = inherited_base {
                rebind_frag_root(&mut root, base_id);
            }
            let has_l0 = !lsm.fragment_l0_tail.is_empty();
            let has_aged_l1 = !l0_flush_only
                && config.max_pending_age_versions > 0
                && root.l1_runs.iter().any(|r| {
                    snapshot_manifest.version.saturating_sub(r.min_seq)
                        >= config.max_pending_age_versions
                });
            let has_eligible_l2 = if !l0_flush_only && !root.l1_runs.is_empty() {
                classify_l1_ranges(&root.l2_packs, &root.l1_runs)?
                    .iter()
                    .any(|r| {
                        let aged = config.max_pending_age_versions > 0
                            && snapshot_manifest.version.saturating_sub(r.oldest_min_seq)
                                >= config.max_pending_age_versions;
                        match r.key {
                            RangeKey::Pack(_) => {
                                r.overlap_bytes != 0
                                    && (aged
                                        || (r.overlap_bytes as f64) / (r.base_bytes.max(1) as f64)
                                            >= config.l2_rewrite_ratio)
                            }
                            RangeKey::Gap(_) => {
                                root.l2_packs.is_empty()
                                    || r.total_entries >= config.leaf_entries as u64
                                    || aged
                            }
                        }
                    })
            } else {
                false
            };
            let has_coalesce_l2 = if !l0_flush_only && config.min_l2_pack_fill_ratio > 0.0 {
                let (blocked, gap_blocked) =
                    blocked_packs_for_coalesce(&root.l2_packs, &root.l1_runs);
                !find_coalesce_groups(&root.l2_packs, &blocked, &gap_blocked, config).is_empty()
            } else {
                false
            };
            let need_l1_merge = if l0_flush_only {
                false
            } else if config.is_full_drain() {
                !root.l1_runs.is_empty() || has_coalesce_l2
            } else {
                root.l1_runs.len() >= config.max_l1_runs.max(2)
                    || has_aged_l1
                    || has_eligible_l2
                    || has_coalesce_l2
            };
            if !has_l0 && !need_l1_merge {
                return Ok(None);
            }

            let expected_materialized_seq = root.materialized_seq;
            let to_seq = lsm
                .fragment_l0_tail
                .last()
                .map_or(expected_materialized_seq, |e| e.seq);

            // Compute live_fragment_ids at materialized_seq (zero L2 reads) and advance it
            // with the consumed L0 interval.
            let live_before = compute_root_live_fragment_ids(&root)?;
            let mut live_after = live_before.clone();

            let mut staged_paths = Vec::new();
            let decoded_limit = config.effective_decoded_budget();
            let in_full_drain = config.is_full_drain();
            let l0_actions = read_frag_l0_actions(
                reader,
                snapshot_manifest,
                &lsm.fragment_l0_tail,
                decoded_limit,
                in_full_drain,
            )
            .await?;

            // Materialize inline_fragments in memory first so admission checks inspect exact
            // pack boundaries and sizes before performing any object-store PUT.
            let mut l2_packs = root.l2_packs.clone();
            let mut l2_leaves = root.l2_leaves.clone();
            let mut inline_frags_remaining = root.inline_fragments.clone();
            let pending_inline_packs = if !inline_frags_remaining.is_empty()
                && l2_packs.is_empty()
                && root.l1_runs.is_empty()
            {
                let mut sorted_inline: Vec<Fragment> = inline_frags_remaining
                    .iter()
                    .cloned()
                    .map(Fragment::try_from)
                    .collect::<Result<Vec<_>>>()?;
                sorted_inline.sort_by_key(|f| f.id);
                let prepared = prepare_frag_base_packs(
                    &sorted_inline,
                    config.leaf_entries,
                    config.sst_leaves,
                    0,
                )?;
                l2_packs = prepared.iter().map(|p| p.pack_ref.clone()).collect();
                l2_leaves = prepared.iter().flat_map(|p| p.leaves.clone()).collect();
                inline_frags_remaining.clear();
                Some(prepared)
            } else {
                None
            };

            let mut l1_runs = root.l1_runs.clone();
            let mut coalesced_l0 = if !l0_actions.is_empty() {
                coalesce_action_list(l0_actions)?
            } else {
                Vec::new()
            };

            // Update `live_after` and omit cancelling insert+remove pairs for IDs absent before interval.
            for act in &coalesced_l0 {
                let id_u32 = u32::try_from(act.fragment_id).map_err(|_| {
                    Error::corrupt_file_named("manifest_lsm", "fragment_id exceeds u32::MAX")
                })?;
                match &act.action {
                    Some(pb::fragment_delta_action::Action::UpsertFragment(_)) => {
                        live_after.insert(id_u32);
                    }
                    Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
                        live_after.remove(id_u32);
                    }
                    Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_)) => {}
                    None => {}
                }
            }
            super::drop_cancelled_removals(&mut coalesced_l0, &live_before);

            if !l0_flush_only && coalesced_l0.is_empty() {
                check_frag_compaction_budget(
                    &l2_packs,
                    &l1_runs,
                    snapshot_manifest.version,
                    config,
                )?;
            }

            let min_l0_seq = lsm.fragment_l0_tail.first().map_or(to_seq, |e| e.seq);
            let prepared_l0_l1 = if !coalesced_l0.is_empty() {
                if l0_flush_only {
                    let existing_parts = frag_l1_partition_count(&l1_runs);
                    let new_parts = count_frag_l1_buckets(&coalesced_l0, &l2_packs);
                    if existing_parts.saturating_add(new_parts) > MAX_L1_PARTITIONS {
                        return Err(maintenance_required_error(format!(
                            "{MAINTENANCE_REQUIRED_PREFIX}, flush of {new_parts} partitions onto {existing_parts} existing exceeds budget {MAX_L1_PARTITIONS}. Drain with compact_metadata (CompactionPolicy::FullDrain)."
                        )));
                    }
                }
                prepare_partitioned_frag_l1(
                    &coalesced_l0,
                    &l2_packs,
                    config.leaf_entries,
                    FragmentMembership::BeforeFlush(&live_before),
                )?
            } else {
                Vec::new()
            };

            if !prepared_l0_l1.is_empty() {
                let mut candidate_l1 = l1_runs.clone();
                candidate_l1.push(pb::FragmentL1Run {
                    min_seq: min_l0_seq,
                    max_seq: to_seq,
                    partitions: prepared_l0_l1.iter().map(|p| p.pack_ref.clone()).collect(),
                });
                if l0_flush_only {
                    check_frag_run_budget(&candidate_l1, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
                } else {
                    check_frag_compaction_budget(
                        &l2_packs,
                        &candidate_l1,
                        snapshot_manifest.version,
                        config,
                    )?;
                }
            }

            let materialized_inline = pending_inline_packs.is_some();
            if let Some(prepared) = pending_inline_packs {
                let mut new_packs = Vec::with_capacity(prepared.len());
                let mut new_leaves = Vec::new();
                for p in prepared {
                    let obj = p.pack_ref.object.as_ref().expect("prepared object");
                    let full_path = join_relative_path(base_path, &obj.relative_path)?;
                    object_store.put(&full_path, &p.bytes).await?;
                    let key = reader.cache().scope_key(object_store, &full_path);
                    reader.cache().insert_pack_dict(key, p.dict);
                    staged_paths.push(obj.relative_path.clone());
                    new_packs.push(p.pack_ref);
                    new_leaves.extend(p.leaves);
                }
                l2_packs = new_packs;
                l2_leaves = new_leaves;
            }
            let direct_l1_merge =
                !l0_flush_only && !in_full_drain && !prepared_l0_l1.is_empty() && {
                    let mut cand = l1_runs.clone();
                    cand.push(pb::FragmentL1Run {
                        min_seq: min_l0_seq,
                        max_seq: to_seq,
                        partitions: prepared_l0_l1.iter().map(|p| p.pack_ref.clone()).collect(),
                    });
                    cand.len() >= config.max_l1_runs.max(2)
                        && select_frag_compaction_candidates(
                            &l2_packs,
                            &cand,
                            snapshot_manifest.version,
                            config,
                        )?
                        .is_empty()
                };

            // Only the direct L1 merge still needs expanded L0 actions.
            if !direct_l1_merge {
                coalesced_l0 = Vec::new();
            }

            let mut l1_merge_bytes = None;
            if direct_l1_merge {
                // Merge existing L1 runs + incoming L0 directly in memory without writing a
                // throwaway intermediate L1 pack.
                let total_bytes = total_frag_l1_run_bytes(&l1_runs).saturating_add(
                    prepared_l0_l1
                        .iter()
                        .filter_map(|p| p.pack_ref.object.as_ref())
                        .fold(0u64, |acc, o| acc.saturating_add(o.file_size_bytes)),
                );
                l1_merge_bytes = Some(total_bytes);
            } else if !prepared_l0_l1.is_empty() {
                let partitions = put_prepared_frag_l1(
                    prepared_l0_l1,
                    object_store,
                    base_path,
                    &mut staged_paths,
                    Some(reader.cache()),
                )
                .await?;
                if !partitions.is_empty() {
                    l1_runs.push(pb::FragmentL1Run {
                        min_seq: min_l0_seq,
                        max_seq: to_seq,
                        partitions,
                    });
                }
            }

            let mut merge_read_range: Option<(u64, u64)> = None;
            let l2_changed = materialized_inline;
            let (new_l2_packs, new_l2_leaves, mut new_l1_runs) = if l0_flush_only || direct_l1_merge
            {
                (l2_packs, l2_leaves, l1_runs)
            } else {
                if !in_full_drain && l1_runs.len() >= config.max_l1_runs.max(2) {
                    l1_merge_bytes = Some(total_frag_l1_run_bytes(&l1_runs));
                }
                (l2_packs, l2_leaves, l1_runs)
            };

            if let Some(total_bytes) = l1_merge_bytes {
                check_l1_merge_budget(total_bytes, config)?;
                // L1 runs are chronological. A direct merge also consumes
                // the incoming L0 interval, which was never written as a run.
                let min_seq = new_l1_runs.first().map_or(min_l0_seq, |run| run.min_seq);
                let max_seq = if direct_l1_merge {
                    to_seq
                } else {
                    new_l1_runs.last().map_or(to_seq, |run| run.max_seq)
                };
                merge_read_range = Some((min_seq, max_seq));
                let merge_budget = PrefixBudget::tracked(decoded_limit, false);
                let mut part_futs = Vec::with_capacity(frag_l1_partition_count(&new_l1_runs));
                for part in new_l1_runs.iter().flat_map(|run| &run.partitions) {
                    part_futs.push(reader.read_all_frag_delta_sst_with_budget(
                        snapshot_manifest,
                        None,
                        part,
                        false,
                        Some(&merge_budget),
                    ));
                }
                let mut pending = stream::iter(part_futs).buffered(LSM_READ_CONCURRENCY);
                let mut merged_actions = Vec::new();
                while let Some(batch) = pending.try_next().await? {
                    merged_actions.extend(batch);
                }
                drop(pending);
                if direct_l1_merge {
                    merged_actions.extend(coalesced_l0);
                }
                let mut coalesced = coalesce_action_list(merged_actions)?;
                cancel_l1_insert_removals(
                    &mut coalesced,
                    (&new_l2_packs, &new_l2_leaves),
                    reader,
                    snapshot_manifest,
                    &merge_budget,
                    total_bytes,
                    config,
                )
                .await?;
                let prepared_merged = prepare_partitioned_frag_l1(
                    &coalesced,
                    &new_l2_packs,
                    config.leaf_entries,
                    FragmentMembership::AfterMerge(&live_after),
                )?;
                let candidate_merged = if prepared_merged.is_empty() {
                    vec![]
                } else {
                    vec![pb::FragmentL1Run {
                        min_seq,
                        max_seq,
                        partitions: prepared_merged.iter().map(|p| p.pack_ref.clone()).collect(),
                    }]
                };
                check_frag_run_budget(&candidate_merged, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
                let partitions = put_prepared_frag_l1(
                    prepared_merged,
                    object_store,
                    base_path,
                    &mut staged_paths,
                    Some(reader.cache()),
                )
                .await?;
                new_l1_runs = if partitions.is_empty() {
                    vec![]
                } else {
                    vec![pb::FragmentL1Run {
                        min_seq,
                        max_seq,
                        partitions,
                    }]
                };
            }

            let flush = has_l0.then_some(CompactFlush {
                from_seq: expected_materialized_seq,
                to_seq,
            });
            let merge = if let Some((min_seq, max_seq)) = merge_read_range {
                Some(CompactMerge { min_seq, max_seq })
            } else if l2_changed {
                Some(CompactMerge {
                    min_seq: 0,
                    max_seq: 0,
                })
            } else {
                None
            };
            if flush.is_none() && merge.is_none() {
                return Ok(None);
            }

            check_frag_run_budget(&new_l1_runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;

            let live_fragment_ids = if !new_l2_packs.is_empty() || !new_l1_runs.is_empty() {
                encode_roaring_bitmap(&live_after)?
            } else {
                Vec::new()
            };

            Ok(Some(PlannedCompaction {
                domain: LsmDomain::Frag,
                flush,
                merge,
                read_version: snapshot_manifest.version,
                inline_superblock_bytes: config.inline_superblock_bytes,
                expected_sb_base_id: inherited_base,
                expected_frag_root: orig_root,
                expected_idx_root: None,
                expected_frag_l0_prefix: lsm.fragment_l0_tail.clone(),
                expected_idx_l0_prefix: Vec::new(),
                new_frag_root: Some(pb::FragmentDomainRoot {
                    materialized_seq: to_seq,
                    inline_fragments: inline_frags_remaining,
                    l2_packs: new_l2_packs,
                    l2_leaves: new_l2_leaves,
                    l1_runs: new_l1_runs,
                    live_fragment_ids,
                }),
                new_idx_root: None,
                staged_paths,
            }))
        }
        LsmDomain::Idx => {
            let orig_root = sb.index_root.clone();
            let mut root = orig_root.clone().unwrap_or_default();
            if let Some(base_id) = inherited_base {
                rebind_idx_root(&mut root, base_id);
            }
            let has_l0 = !lsm.index_l0_tail.is_empty();
            let idx_trigger = if config.is_full_drain() {
                1
            } else {
                config.max_l1_runs
            };
            let need_l1_merge = !l0_flush_only && root.l1_runs.len() >= idx_trigger;
            if !has_l0 && !need_l1_merge {
                return Ok(None);
            }

            let expected_materialized_seq = root.materialized_seq;
            let to_seq = lsm
                .index_l0_tail
                .last()
                .map_or(expected_materialized_seq, |e| e.seq);

            let mut staged_paths = Vec::new();
            let need_inline_materialize =
                !root.inline_index_metadata.is_empty() && root.l2_packs.is_empty();
            let incremental_l1_only = has_l0
                && !need_inline_materialize
                && (l0_flush_only
                    || (!config.is_full_drain() && root.l1_runs.len() + 1 < config.max_l1_runs));

            let (new_l1_runs, new_l2) = if incremental_l1_only {
                let (mut by_key, saw_upsert) = read_idx_l0_actions(
                    reader,
                    snapshot_manifest,
                    &lsm.index_l0_tail,
                    config.effective_decoded_budget(),
                    config.is_full_drain(),
                )
                .await?;

                // Omit insert+remove pairs where the key did not exist prior to the interval.
                let mut cancel_keys = Vec::new();
                for (key, act) in &by_key {
                    if matches!(
                        act.action,
                        Some(pb::index_delta_action::Action::RemoveIndex(_))
                    ) && saw_upsert.contains(key)
                        && !reader
                            .index_key_exists_in_root(snapshot_manifest, None, &root, key)
                            .await?
                    {
                        cancel_keys.push(key.clone());
                    }
                }
                for key in cancel_keys {
                    by_key.remove(&key);
                }

                let mut l1_runs = root.l1_runs.clone();
                if !by_key.is_empty() {
                    let existing_parts = idx_l1_partition_count(&l1_runs);
                    if l1_runs.len() >= MAX_PENDING_RUNS || existing_parts >= MAX_L1_PARTITIONS {
                        return Err(maintenance_required_error(format!(
                            "{MAINTENANCE_REQUIRED_PREFIX}, index L1 flush exceeds run/partition budget ({}/{existing_parts} vs {MAX_PENDING_RUNS}/{MAX_L1_PARTITIONS}). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                            l1_runs.len()
                        )));
                    }
                    let coalesced: Vec<pb::IndexDeltaAction> = by_key.into_values().collect();
                    let min_seq = lsm.index_l0_tail.first().map_or(to_seq, |e| e.seq);
                    let prepared_idx_l1 = prepare_idx_delta_pack(&coalesced, config.leaf_entries)?;
                    let mut candidate_l1 = l1_runs.clone();
                    candidate_l1.push(pb::IndexL1Run {
                        min_seq,
                        max_seq: to_seq,
                        partitions: vec![prepared_idx_l1.pack_ref.clone()],
                    });
                    check_idx_run_budget(&candidate_l1, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
                    let pack_ref = prepared_idx_l1
                        .put(object_store, base_path, Some(reader.cache()))
                        .await?;
                    if let Some(o) = &pack_ref.object {
                        staged_paths.push(o.relative_path.clone());
                    }
                    l1_runs.push(pb::IndexL1Run {
                        min_seq,
                        max_seq: to_seq,
                        partitions: vec![pack_ref],
                    });
                }
                (l1_runs, root.l2_packs.clone())
            } else {
                let contract = CoveringContract::of(snapshot_manifest);
                let track_minor = tracks_index_minor_versions(snapshot_manifest);
                let all_indices = reader.resolve_all_indices(snapshot_manifest).await?;
                let mut ordered: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(all_indices.len());
                for idx in &all_indices {
                    ordered.push((
                        index_sort_key(&idx.name, &idx.uuid),
                        encode_index_metadata(idx, contract, track_minor)?,
                    ));
                }
                ordered.sort_by(|a, b| a.0.cmp(&b.0));

                let new_l2 = write_idx_base_packs(
                    object_store,
                    base_path,
                    &ordered,
                    config.leaf_entries,
                    config.sst_leaves,
                    Some(reader.cache()),
                )
                .await?;
                for s in &new_l2 {
                    if let Some(o) = &s.object {
                        staged_paths.push(o.relative_path.clone());
                    }
                }
                (vec![], new_l2)
            };

            check_idx_run_budget(&new_l1_runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;

            let flush = has_l0.then_some(CompactFlush {
                from_seq: expected_materialized_seq,
                to_seq,
            });
            let merge = if incremental_l1_only {
                None
            } else if has_l0 {
                let min_l0_seq = lsm.index_l0_tail.first().map_or(to_seq, |e| e.seq);
                Some(CompactMerge {
                    min_seq: root.l1_runs.first().map_or(min_l0_seq, |r| r.min_seq),
                    max_seq: to_seq,
                })
            } else {
                let (min_seq, max_seq) = match (root.l1_runs.first(), root.l1_runs.last()) {
                    (Some(first), Some(last)) => (first.min_seq, last.max_seq),
                    _ => (0, 0),
                };
                Some(CompactMerge { min_seq, max_seq })
            };
            Ok(Some(PlannedCompaction {
                domain: LsmDomain::Idx,
                flush,
                merge,
                read_version: snapshot_manifest.version,
                inline_superblock_bytes: config.inline_superblock_bytes,
                expected_sb_base_id: inherited_base,
                expected_frag_root: None,
                expected_idx_root: orig_root,
                expected_frag_l0_prefix: Vec::new(),
                expected_idx_l0_prefix: lsm.index_l0_tail.clone(),
                new_frag_root: None,
                new_idx_root: Some(pb::IndexDomainRoot {
                    materialized_seq: to_seq,
                    inline_index_metadata: vec![],
                    l2_packs: new_l2,
                    l1_runs: new_l1_runs,
                }),
                staged_paths,
            }))
        }
    }
}
