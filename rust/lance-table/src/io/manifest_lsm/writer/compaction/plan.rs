// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! L0-to-L1 flush planning for Manifest LSM domains.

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
use super::{
    FragmentMembership, MAX_L1_BYTES, MAX_L1_PARTITIONS, MAX_PENDING_RUNS, PlannedCompaction,
    check_frag_run_budget, check_idx_run_budget, compute_root_live_fragment_ids,
    count_frag_l1_buckets, prepare_partitioned_frag_l1, put_prepared_frag_l1,
};
use crate::io::manifest_lsm::codec::{
    encode_index_metadata, encode_roaring_bitmap, index_sort_key,
};
use crate::io::manifest_lsm::sst::{
    prepare_frag_base_packs, prepare_idx_delta_pack, write_idx_base_packs,
};
use crate::io::manifest_lsm::store::{LsmManifestReader, coalesce_action_list, join_relative_path};

/// Plan an incremental L0-to-L1 flush for `LsmDomain::Frag` or `LsmDomain::Idx`.
pub async fn plan_l0_flush_to_l1(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    domain: LsmDomain,
    config: &LsmConfig,
) -> Result<Option<PlannedCompaction>> {
    let Some(lsm) = &snapshot_manifest.manifest_lsm else {
        return Ok(None);
    };
    let inherited_base = validate_superblock_base_id(lsm, &snapshot_manifest.base_paths)?;
    let loaded_sb = reader.load_superblock(snapshot_manifest).await?;
    let sb = &loaded_sb.superblock;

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

    match domain {
        LsmDomain::Frag => {
            let orig_root = sb.fragment_root.clone();
            let mut root = orig_root.clone().unwrap_or_default();
            if let Some(base_id) = inherited_base {
                rebind_frag_root(&mut root, base_id);
            }
            if lsm.fragment_l0_tail.is_empty() {
                return Ok(None);
            }

            let expected_materialized_seq = root.materialized_seq;
            let to_seq = lsm
                .fragment_l0_tail
                .last()
                .map_or(expected_materialized_seq, |e| e.seq);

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
                    Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_)) | None => {}
                }
            }
            super::drop_cancelled_removals(&mut coalesced_l0, &live_before);

            let min_l0_seq = lsm.fragment_l0_tail.first().map_or(to_seq, |e| e.seq);
            let prepared_l0_l1 = if !coalesced_l0.is_empty() {
                let existing_parts = frag_l1_partition_count(&l1_runs);
                let new_parts = count_frag_l1_buckets(&coalesced_l0, &l2_packs);
                if existing_parts.saturating_add(new_parts) > MAX_L1_PARTITIONS {
                    return Err(maintenance_required_error(format!(
                        "{MAINTENANCE_REQUIRED_PREFIX}, flush of {new_parts} partitions onto {existing_parts} existing exceeds budget {MAX_L1_PARTITIONS}. Drain with compact_metadata (CompactionPolicy::FullDrain)."
                    )));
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
                check_frag_run_budget(&candidate_l1, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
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

            if !prepared_l0_l1.is_empty() {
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

            check_frag_run_budget(&l1_runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;

            let live_fragment_ids = if !l2_packs.is_empty() || !l1_runs.is_empty() {
                encode_roaring_bitmap(&live_after)?
            } else {
                Vec::new()
            };

            Ok(Some(PlannedCompaction {
                domain: LsmDomain::Frag,
                flush: Some(CompactFlush {
                    from_seq: expected_materialized_seq,
                    to_seq,
                }),
                merge: materialized_inline.then_some(CompactMerge {
                    min_seq: 0,
                    max_seq: 0,
                }),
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
                    l2_packs,
                    l2_leaves,
                    l1_runs,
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
            if lsm.index_l0_tail.is_empty() {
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

            let (new_l1_runs, new_l2) = if !need_inline_materialize {
                let (mut by_key, saw_upsert) = read_idx_l0_actions(
                    reader,
                    snapshot_manifest,
                    &lsm.index_l0_tail,
                    config.effective_decoded_budget(),
                    config.is_full_drain(),
                )
                .await?;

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

            let min_l0_seq = lsm.index_l0_tail.first().map_or(to_seq, |e| e.seq);
            let merge = need_inline_materialize.then(|| CompactMerge {
                min_seq: root.l1_runs.first().map_or(min_l0_seq, |r| r.min_seq),
                max_seq: to_seq,
            });
            Ok(Some(PlannedCompaction {
                domain: LsmDomain::Idx,
                flush: Some(CompactFlush {
                    from_seq: expected_materialized_seq,
                    to_seq,
                }),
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

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Storage;

    use super::super::build_compacted_manifest_with_cache;
    use super::*;
    use crate::feature_flags::FLAG_MANIFEST_LSM;
    use crate::format::manifest_lsm::{
        LsmSuperblockLocation, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata,
    };
    use crate::format::{DataFile, DataStorageFormat};
    use crate::io::manifest_lsm::codec::make_upsert_frag_action;
    use crate::io::manifest_lsm::sst::SstCache;

    fn sample_fragment(id: u64) -> Fragment {
        let mut df = DataFile::new(
            format!("{id:08x}.lance"),
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(1024),
            None,
        );
        df.file_metadata_size_bytes = NonZero::new(64);
        Fragment {
            id,
            files: vec![df],
            deletion_file: None,
            physical_rows: Some(10),
            row_id_meta: None,
            created_at_version_meta: None,
            last_updated_at_version_meta: None,
            overlays: vec![],
            clustering_id: None,
            metadata: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn plan_l0_flush_to_l1_materializes_frag_l0_and_caches_superblock() {
        let (store, base) = Storage::from_uri("memory://l0-flush-test").await.unwrap();
        let schema = Schema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int64,
            false,
        )]))
        .unwrap();
        let mut manifest = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        manifest.version = 2;
        manifest.max_fragment_id = Some(1);
        manifest.reader_feature_flags = FLAG_MANIFEST_LSM;
        manifest.writer_feature_flags = FLAG_MANIFEST_LSM;
        manifest.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: 2,
            total_rows: 20,
            visible_rows: 20,
            total_data_files: 2,
            total_data_file_bytes: 2048,
            total_deletion_files: 0,
            superblock: LsmSuperblockLocation::Inline(Box::new(pb::LsmSuperblock {
                fragment_root: Some(pb::FragmentDomainRoot {
                    materialized_seq: 1,
                    inline_fragments: vec![pb::DataFragment::from(&sample_fragment(0))],
                    ..Default::default()
                }),
                index_root: None,
            })),
            fragment_l0_tail: vec![pb::FragmentL0Entry {
                seq: 2,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![make_upsert_frag_action(None, &sample_fragment(1)).unwrap()],
                    },
                )),
            }],
            index_l0_tail: Vec::new(),
        }));

        let cache = Arc::new(SstCache::default());
        let reader = LsmManifestReader::with_cache(store.clone(), base.clone(), cache.clone());
        let config = LsmConfig::default();

        let plan = plan_l0_flush_to_l1(&store, &base, &reader, &manifest, LsmDomain::Frag, &config)
            .await
            .unwrap()
            .expect("non-empty L0 tail produces a flush plan");
        assert_eq!(
            plan.flush,
            Some(CompactFlush {
                from_seq: 1,
                to_seq: 2,
            })
        );
        assert_eq!(
            plan.merge,
            Some(CompactMerge {
                min_seq: 0,
                max_seq: 0,
            })
        );

        let sb = reader.load_superblock(&manifest).await.unwrap();
        let compacted = build_compacted_manifest_with_cache(
            &store,
            &base,
            &manifest,
            &sb,
            &plan,
            1_000,
            Some(cache.as_ref()),
        )
        .await
        .unwrap()
        .expect("compacted manifest built");

        assert_eq!(compacted.version, 3);
        let lsm = compacted.manifest_lsm.as_ref().unwrap();
        assert!(lsm.fragment_l0_tail.is_empty());
        let frags = reader.resolve_all_fragments(&compacted).await.unwrap();
        assert_eq!(frags.len(), 2);
        assert_eq!(frags[0].id, 0);
        assert_eq!(frags[1].id, 1);
    }
}
