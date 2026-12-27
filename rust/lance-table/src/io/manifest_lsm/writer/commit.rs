// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Cutover, incremental commit, overwrite, and restore builders for Manifest LSM tables.

use std::collections::HashMap;
use std::sync::Arc;

use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use prost::Message;
use roaring::RoaringBitmap;

use crate::feature_flags::{
    CoveringContract, FLAG_DELETION_FILE_PATHS, FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS,
    FLAG_MANIFEST_LSM, FLAG_NON_REUSABLE_FIELD_IDS, FLAG_SPILLED_ROW_LINEAGE,
    FLAG_UNSTABLE_DATA_OVERLAY_FILES, ensure_can_read_manifest, ensure_can_write_manifest,
    inherit_sticky_feature_flags, tracks_index_minor_versions,
};
use crate::format::manifest_lsm::{
    LsmDomain, LsmSuperblockLocation, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata,
};
use crate::format::{Fragment, IndexMetadata, Manifest, ManifestBuildConfig, pb};
use crate::system_index::frag_reuse::metadata::validate_flags;
use crate::system_index::mem_wal::MEM_WAL_INDEX_NAME;

use super::compaction::{
    MAX_L1_BYTES, MAX_L1_PARTITIONS, MAX_PENDING_RUNS, apply_compaction_in_place,
    check_frag_run_budget, check_idx_run_budget, count_frag_l1_buckets, plan_l0_flush_to_l1,
    prepare_partitioned_frag_l1,
};
use super::{
    LsmCommitDelta, LsmConfig, MAINTENANCE_REQUIRED_PREFIX, frag_l0_tail_bytes,
    frag_l1_partition_count, idx_l0_tail_bytes, idx_l1_partition_count, maintenance_required_error,
    read_frag_l0_actions_with_budget, read_idx_l0_actions_with_budget, validate_superblock_base_id,
};
use crate::io::manifest_lsm::arrow_leaf::PrefixBudget;
use crate::io::manifest_lsm::codec::{
    action_visible_rows_delta, encode_roaring_bitmap, fragment_physical_rows,
    fragment_visible_rows, index_metadata_to_pb, index_sort_key,
};
use crate::io::manifest_lsm::sst::{
    PreparedFragDeltaPack, PreparedIdxPack, SstCache, prepare_frag_base_packs,
    prepare_frag_delta_pack, prepare_idx_delta_pack, write_frag_base_packs, write_idx_base_packs,
};
use crate::io::manifest_lsm::store::{
    LsmManifestReader, coalesce_action_list, join_relative_path, write_superblock,
};

fn summarize_fragments_exact(fragments: &[Fragment]) -> Result<(u64, u64, u64, RoaringBitmap)> {
    let mut total_rows = 0u64;
    let mut visible_rows = 0u64;
    let mut live_bm = RoaringBitmap::new();

    for frag in fragments {
        let fid_u32 = u32::try_from(frag.id).map_err(|_| {
            Error::invalid_input(format!(
                "Fragment id {} exceeds the Manifest LSM u32 limit",
                frag.id
            ))
        })?;
        live_bm.insert(fid_u32);
        let phys = fragment_physical_rows(frag)?;
        let vis = fragment_visible_rows(frag)?;
        total_rows = total_rows.checked_add(phys).ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "total_rows overflowed u64")
        })?;
        visible_rows = visible_rows.checked_add(vis).ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "visible_rows overflowed u64")
        })?;
    }

    Ok((fragments.len() as u64, total_rows, visible_rows, live_bm))
}

fn fragment_derived_feature_flags(fragments: &[Fragment]) -> (u64, u64) {
    let mut reader_flags = 0u64;
    let mut writer_flags = 0u64;
    for frag in fragments {
        if let Some(del) = &frag.deletion_file {
            reader_flags |= FLAG_DELETION_FILES;
            writer_flags |= FLAG_DELETION_FILES;
            if del.is_inline() {
                reader_flags |= FLAG_INLINE_DELETIONS;
                writer_flags |= FLAG_INLINE_DELETIONS;
            }
            if del.path.is_some() {
                reader_flags |= FLAG_DELETION_FILE_PATHS;
                writer_flags |= FLAG_DELETION_FILE_PATHS;
            }
        }
        if !frag.overlays.is_empty() {
            reader_flags |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
            writer_flags |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        }
        if frag.has_spilled_row_lineage() {
            reader_flags |= FLAG_SPILLED_ROW_LINEAGE;
            writer_flags |= FLAG_SPILLED_ROW_LINEAGE;
        }
    }
    (reader_flags, writer_flags)
}

#[allow(clippy::too_many_arguments)]
async fn materialize_clean_lsm_manifest(
    object_store: &Storage,
    base_path: &Path,
    mut shell: Manifest,
    sorted_fragments: &[Fragment],
    indices: &[IndexMetadata],
    config: &LsmConfig,
    cache: Option<&SstCache>,
) -> Result<Manifest> {
    let contract = CoveringContract::of(&shell);
    let track_minor = tracks_index_minor_versions(&shell);
    let uses_stable_row_ids =
        shell.uses_stable_row_ids() || sorted_fragments.iter().any(|f| f.row_id_meta.is_some());

    let mut ordered_indices: Vec<(Vec<u8>, pb::IndexMetadata)> = Vec::with_capacity(indices.len());
    for idx in indices {
        ordered_indices.push((
            index_sort_key(&idx.name, &idx.uuid),
            index_metadata_to_pb(idx, contract, track_minor)?,
        ));
    }
    ordered_indices.sort_by(|a, b| a.0.cmp(&b.0));

    let (total_fragments, total_rows, visible_rows, live_bm) =
        summarize_fragments_exact(sorted_fragments)?;

    let idx_inline_bytes: usize = ordered_indices.iter().map(|(_, p)| p.encoded_len()).sum();

    let (frag_r_flags, frag_w_flags) = fragment_derived_feature_flags(sorted_fragments);
    shell.reader_feature_flags |= FLAG_MANIFEST_LSM | frag_r_flags;
    shell.writer_feature_flags |= FLAG_MANIFEST_LSM | frag_w_flags;
    shell.clear_fragments_for_lsm();
    shell.index_section = None;

    // Length-prefixed manifest framing: 4-byte u32 length prefix + 16-byte footer.
    const MANIFEST_FILE_FRAMING_BYTES: usize = 20;

    let version = shell.version;
    let inline_candidate = if config.inline_micro_table_bytes == 0 {
        (sorted_fragments.is_empty() && ordered_indices.is_empty()).then(|| pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: version,
                inline_fragments: vec![],
                l2_packs: vec![],
                l2_leaves: vec![],
                l1_runs: vec![],
                live_fragment_ids: vec![],
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: vec![],
                l2_packs: vec![],
                l1_runs: vec![],
            }),
        })
    } else if idx_inline_bytes.saturating_add(MANIFEST_FILE_FRAMING_BYTES)
        <= config.inline_micro_table_bytes
    {
        let mut pb_frags = Vec::with_capacity(sorted_fragments.len());
        let mut payload_bytes = idx_inline_bytes.saturating_add(MANIFEST_FILE_FRAMING_BYTES);
        let mut fits_payload = true;
        for frag in sorted_fragments {
            let pb_frag = pb::DataFragment::from(frag);
            payload_bytes = payload_bytes.saturating_add(pb_frag.encoded_len());
            if payload_bytes > config.inline_micro_table_bytes {
                fits_payload = false;
                break;
            }
            pb_frags.push(pb_frag);
        }
        fits_payload.then(|| pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: version,
                inline_fragments: pb_frags,
                l2_packs: vec![],
                l2_leaves: vec![],
                l1_runs: vec![],
                live_fragment_ids: vec![],
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: ordered_indices.iter().map(|(_, p)| p.clone()).collect(),
                l2_packs: vec![],
                l1_runs: vec![],
            }),
        })
    } else {
        None
    };

    let kept_inline = if let Some(sb) = inline_candidate {
        shell.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments,
            total_rows,
            visible_rows,
            superblock: LsmSuperblockLocation::Inline(Box::new(sb)),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        }));
        if config.inline_micro_table_bytes == 0 {
            true
        } else {
            let encoded_manifest_bytes =
                pb::Manifest::from(&shell).encoded_len() + MANIFEST_FILE_FRAMING_BYTES;
            encoded_manifest_bytes <= config.inline_micro_table_bytes
        }
    } else {
        false
    };

    if !kept_inline {
        let (l2_packs, l2_leaves) = write_frag_base_packs(
            object_store,
            base_path,
            sorted_fragments,
            config.leaf_entries,
            config.sst_leaves,
            uses_stable_row_ids,
            0,
            cache,
        )
        .await?;
        let live_fragment_ids = if !l2_packs.is_empty() {
            encode_roaring_bitmap(&live_bm)?
        } else {
            vec![]
        };

        // Keep small index inventories inline inside the external superblock so
        // indexed queries avoid an extra serial SST RTT after reading `.sb`.
        let index_root = if idx_inline_bytes <= config.inline_micro_table_bytes {
            pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: ordered_indices.into_iter().map(|(_, p)| p).collect(),
                l2_packs: vec![],
                l1_runs: vec![],
            }
        } else {
            let ordered_idx_bytes: Vec<(Vec<u8>, Vec<u8>)> = ordered_indices
                .iter()
                .map(|(k, p)| (k.clone(), p.encode_to_vec()))
                .collect();
            let idx_l2_packs = write_idx_base_packs(
                object_store,
                base_path,
                &ordered_idx_bytes,
                config.leaf_entries,
                config.sst_leaves,
                cache,
            )
            .await?;
            pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: vec![],
                l2_packs: idx_l2_packs,
                l1_runs: vec![],
            }
        };
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: version,
                inline_fragments: vec![],
                l2_packs,
                l2_leaves,
                l1_runs: vec![],
                live_fragment_ids,
            }),
            index_root: Some(index_root),
        };
        let sb_ref = write_superblock(
            object_store,
            base_path,
            &sb,
            version,
            shell.max_fragment_id,
            Some(shell.next_row_id),
        )
        .await?;
        shell.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments,
            total_rows,
            visible_rows,
            superblock: LsmSuperblockLocation::External(sb_ref),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        }));
    }
    if let Some(lsm) = &shell.manifest_lsm {
        lsm.validate(
            shell.version,
            shell.max_fragment_id,
            Some(shell.next_row_id),
        )?;
    }
    Ok(shell)
}

/// Convert a flat [`Manifest`] into a Metadata LSM manifest at `target_version`.
///
/// Preserves outer manifest fields, feature flags, monotonic high-water marks,
/// ascending `frag.id` order, and all [`IndexMetadata`] entries. Rejects fragments
/// with unknown `physical_rows` or `num_deleted_rows` or non-ascending fragment IDs.
#[allow(clippy::too_many_arguments)]
pub async fn cutover_flat_to_lsm(
    object_store: &Storage,
    base_path: &Path,
    flat_manifest: &Manifest,
    flat_indices: &[IndexMetadata],
    target_version: u64,
    timestamp_nanos: u128,
    config: &LsmConfig,
) -> Result<Manifest> {
    if flat_manifest.is_lsm() {
        return Err(Error::invalid_input(
            "Cannot run flat-to-LSM cutover on a manifest that is already in LSM format",
        ));
    }
    let sorted_fragments = flat_manifest.fragments.as_slice();
    if let Some(pair) = sorted_fragments
        .windows(2)
        .find(|pair| pair[0].id >= pair[1].id)
    {
        return Err(Error::invalid_input(format!(
            "Manifest LSM cutover requires strictly increasing fragment IDs, found {} followed by {}",
            pair[0].id, pair[1].id
        )));
    }

    let mut shell = flat_manifest.clone();
    // Cutover produces a new manifest version; never inherit the parent's transaction references.
    shell.transaction_file = None;
    shell.transaction_section = None;
    if let Some(last) = sorted_fragments.last() {
        let high = u32::try_from(last.id).map_err(|_| {
            Error::invalid_input(format!(
                "Fragment id {} exceeds the row address limit",
                last.id
            ))
        })?;
        shell.max_fragment_id = shell.max_fragment_id.max(Some(high));
    }
    shell.version = target_version;
    shell.timestamp_nanos = flat_manifest.timestamp_nanos.max(timestamp_nanos);

    materialize_clean_lsm_manifest(
        object_store,
        base_path,
        shell,
        sorted_fragments,
        flat_indices,
        config,
        None,
    )
    .await
}

enum PreparedFragL0Payload {
    Inline(pb::FragmentL0InlineDelta),
    Spilled(PreparedFragDeltaPack),
}

impl PreparedFragL0Payload {
    fn byte_len(&self) -> u64 {
        match self {
            Self::Inline(d) => d.encoded_len() as u64,
            Self::Spilled(p) => p.pack_ref.object.as_ref().map_or(0, |o| o.file_size_bytes),
        }
    }

    async fn into_payload(
        self,
        object_store: &Storage,
        base_path: &Path,
        cache: Option<&SstCache>,
    ) -> Result<pb::fragment_l0_entry::Payload> {
        match self {
            Self::Inline(d) => Ok(pb::fragment_l0_entry::Payload::InlineDelta(d)),
            Self::Spilled(p) => Ok(pb::fragment_l0_entry::Payload::SpilledPack(
                p.put(object_store, base_path, cache).await?,
            )),
        }
    }
}

enum PreparedIdxL0Payload {
    Inline(pb::IndexL0InlineDelta),
    Spilled(PreparedIdxPack),
}

impl PreparedIdxL0Payload {
    fn byte_len(&self) -> u64 {
        match self {
            Self::Inline(d) => d.encoded_len() as u64,
            Self::Spilled(p) => p.pack_ref.object.as_ref().map_or(0, |o| o.file_size_bytes),
        }
    }

    async fn into_payload(
        self,
        object_store: &Storage,
        base_path: &Path,
        cache: Option<&SstCache>,
    ) -> Result<pb::index_l0_entry::Payload> {
        match self {
            Self::Inline(d) => Ok(pb::index_l0_entry::Payload::InlineDelta(d)),
            Self::Spilled(p) => Ok(pb::index_l0_entry::Payload::SpilledPack(
                p.put(object_store, base_path, cache).await?,
            )),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn preflight_l0_flush_admission(
    reader: &LsmManifestReader,
    parent_manifest: &Manifest,
    parent_lsm: &ManifestLsmMetadata,
    version: u64,
    frag_payload_plan: Option<&PreparedFragL0Payload>,
    idx_payload_plan: Option<&PreparedIdxL0Payload>,
    will_flush_frag: bool,
    will_flush_idx: bool,
    config: &LsmConfig,
) -> Result<()> {
    let loaded_sb = reader.load_superblock(parent_manifest).await?;
    let sb = &loaded_sb.superblock;
    let decoded_limit = config.effective_decoded_budget();
    let in_full_drain = config.is_full_drain();
    let uses_stable_row_ids = parent_manifest.uses_stable_row_ids();

    if will_flush_frag {
        let runs = sb
            .fragment_root
            .as_ref()
            .map_or(&[][..], |r| r.l1_runs.as_slice());
        if runs.len() >= MAX_PENDING_RUNS {
            return Err(maintenance_required_error(format!(
                "{MAINTENANCE_REQUIRED_PREFIX} for {:?} before another flush ({} pending runs). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                LsmDomain::Frag,
                runs.len()
            )));
        }
        check_frag_run_budget(runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
        if !parent_lsm.fragment_l0_tail.is_empty() || frag_payload_plan.is_some() {
            let budget = PrefixBudget::tracked(decoded_limit, in_full_drain);
            let mut combined_actions = read_frag_l0_actions_with_budget(
                reader,
                parent_manifest,
                &parent_lsm.fragment_l0_tail,
                &budget,
            )
            .await?;
            match frag_payload_plan {
                Some(PreparedFragL0Payload::Spilled(prepared)) => {
                    combined_actions.extend(prepared.decode_actions_with_budget(&budget)?);
                }
                Some(PreparedFragL0Payload::Inline(inline)) => {
                    combined_actions.extend(inline.actions.iter().cloned());
                }
                None => {}
            }
            let frag_root = sb.fragment_root.as_ref();
            let mut l2_packs = frag_root.map_or_else(Vec::new, |r| r.l2_packs.clone());
            if let Some(root) = frag_root
                && !root.inline_fragments.is_empty()
                && l2_packs.is_empty()
            {
                let mut sorted_inline: Vec<Fragment> = root
                    .inline_fragments
                    .iter()
                    .cloned()
                    .map(Fragment::try_from)
                    .collect::<Result<Vec<_>>>()?;
                sorted_inline.sort_by_key(|f| f.id);
                let prepared = prepare_frag_base_packs(
                    &sorted_inline,
                    config.leaf_entries,
                    config.sst_leaves,
                    uses_stable_row_ids,
                    0,
                )?;
                l2_packs = prepared.into_iter().map(|p| p.pack_ref).collect();
            }
            let coalesced = if !combined_actions.is_empty() {
                coalesce_action_list(combined_actions)?
            } else {
                Vec::new()
            };
            if !coalesced.is_empty() {
                // Account for the Arrow IPC leaf buffer built alongside `coalesced` during L1 pack encoding.
                let encode_work_bytes: usize = coalesced
                    .iter()
                    .map(|a| std::mem::size_of_val(a) + a.encoded_len())
                    .sum();
                budget.charge(encode_work_bytes)?;
                let existing_parts = frag_l1_partition_count(runs);
                let new_parts = count_frag_l1_buckets(&coalesced, &l2_packs);
                if existing_parts.saturating_add(new_parts) > MAX_L1_PARTITIONS {
                    return Err(maintenance_required_error(format!(
                        "{MAINTENANCE_REQUIRED_PREFIX}, flush of {new_parts} partitions onto {existing_parts} existing exceeds budget {MAX_L1_PARTITIONS}. Drain with compact_metadata (CompactionPolicy::FullDrain)."
                    )));
                }
                let min_l0_seq = parent_lsm
                    .fragment_l0_tail
                    .first()
                    .map_or(version, |e| e.seq);
                let prepared_l0_l1 = prepare_partitioned_frag_l1(
                    &coalesced,
                    &l2_packs,
                    config.leaf_entries,
                    uses_stable_row_ids,
                )?;
                if !prepared_l0_l1.is_empty() {
                    let mut candidate_l1 = runs.to_vec();
                    candidate_l1.push(pb::FragmentL1Run {
                        min_seq: min_l0_seq,
                        max_seq: version,
                        partitions: prepared_l0_l1.iter().map(|p| p.pack_ref.clone()).collect(),
                    });
                    check_frag_run_budget(&candidate_l1, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
                }
            }
        }
    }

    if will_flush_idx {
        let runs = sb
            .index_root
            .as_ref()
            .map_or(&[][..], |r| r.l1_runs.as_slice());
        if runs.len() >= MAX_PENDING_RUNS {
            return Err(maintenance_required_error(format!(
                "{MAINTENANCE_REQUIRED_PREFIX} for {:?} before another flush ({} pending runs). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                LsmDomain::Idx,
                runs.len()
            )));
        }
        check_idx_run_budget(runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
        let idx_root = sb.index_root.as_ref();
        let need_inline_materialize =
            idx_root.is_some_and(|r| !r.inline_index_metadata.is_empty() && r.l2_packs.is_empty());
        if !need_inline_materialize
            && (!parent_lsm.index_l0_tail.is_empty() || idx_payload_plan.is_some())
        {
            let budget = PrefixBudget::tracked(decoded_limit, in_full_drain);
            let (mut by_key, _) = read_idx_l0_actions_with_budget(
                reader,
                parent_manifest,
                &parent_lsm.index_l0_tail,
                &budget,
            )
            .await?;
            match idx_payload_plan {
                Some(PreparedIdxL0Payload::Spilled(prepared)) => {
                    for act in prepared.decode_actions_with_budget(&budget)? {
                        by_key.insert(act.index_key.clone(), act);
                    }
                }
                Some(PreparedIdxL0Payload::Inline(inline)) => {
                    for act in &inline.actions {
                        by_key.insert(act.index_key.clone(), act.clone());
                    }
                }
                None => {}
            }
            if !by_key.is_empty() {
                let existing_parts = idx_l1_partition_count(runs);
                if runs.len() >= MAX_PENDING_RUNS || existing_parts >= MAX_L1_PARTITIONS {
                    return Err(maintenance_required_error(format!(
                        "{MAINTENANCE_REQUIRED_PREFIX}, index L1 flush exceeds run/partition budget ({}/{existing_parts} vs {MAX_PENDING_RUNS}/{MAX_L1_PARTITIONS}). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                        runs.len()
                    )));
                }
                let coalesced: Vec<pb::IndexDeltaAction> = by_key.into_values().collect();
                let min_seq = parent_lsm.index_l0_tail.first().map_or(version, |e| e.seq);
                let prepared_idx_l1 = prepare_idx_delta_pack(&coalesced, config.leaf_entries)?;
                let mut candidate_l1 = runs.to_vec();
                candidate_l1.push(pb::IndexL1Run {
                    min_seq,
                    max_seq: version,
                    partitions: vec![prepared_idx_l1.pack_ref],
                });
                check_idx_run_budget(&candidate_l1, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
            }
        }
    }

    Ok(())
}

async fn flush_domain_l0_if_needed(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    mut manifest: Manifest,
    domain: LsmDomain,
    config: &LsmConfig,
) -> Result<Manifest> {
    let need_flush = manifest
        .manifest_lsm
        .as_ref()
        .is_some_and(|lsm| match domain {
            LsmDomain::Frag => config.l0_needs_flush(
                lsm.fragment_l0_tail.len(),
                frag_l0_tail_bytes(&lsm.fragment_l0_tail),
            ),
            LsmDomain::Idx => config.l0_needs_flush(
                lsm.index_l0_tail.len(),
                idx_l0_tail_bytes(&lsm.index_l0_tail),
            ),
        });
    if need_flush
        && let Some(plan) =
            plan_l0_flush_to_l1(object_store, base_path, reader, &manifest, domain, config).await?
    {
        let loaded_sb = reader.load_superblock(&manifest).await?;
        if let Some(flushed) = apply_compaction_in_place(
            object_store,
            base_path,
            &manifest,
            &loaded_sb,
            &plan,
            Some(reader.cache()),
        )
        .await?
        {
            manifest = flushed;
        }
    }
    Ok(manifest)
}

/// Build the next incremental LSM Commit Pointer from `parent_manifest` and `delta`.
///
/// Small commits (`<= config.inline_l0_bytes`) embed an inline L0 delta directly with zero
/// SST writes; larger commits spill a single immutable delta pack (with required Roaring
/// filter for fragments). When a domain's L0 tail reaches its entry or byte limit, only a
/// bounded `O(tail)` `L0 -> L1` flush runs.
pub async fn build_lsm_commit_manifest(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    parent_manifest: &Manifest,
    delta: LsmCommitDelta,
    config: &LsmConfig,
) -> Result<Manifest> {
    let parent_lsm = parent_manifest
        .manifest_lsm
        .as_ref()
        .ok_or_else(|| Error::invalid_input("Parent manifest is not in LSM format"))?;
    validate_superblock_base_id(parent_lsm, &parent_manifest.base_paths)?;

    let uses_stable_row_ids = parent_manifest.uses_stable_row_ids();

    // Prepare incoming L0 payloads in memory first so admission checks use exact sizes
    // before writing any spilled pack.
    let frag_payload_plan = if !delta.frag_actions.is_empty() {
        let inline_delta = pb::FragmentL0InlineDelta {
            actions: delta.frag_actions.clone(),
        };
        if inline_delta.encoded_len() <= config.inline_l0_bytes {
            Some(PreparedFragL0Payload::Inline(inline_delta))
        } else {
            let mut sorted_actions = delta.frag_actions.clone();
            sorted_actions.sort_by_key(|a| a.fragment_id);
            Some(PreparedFragL0Payload::Spilled(prepare_frag_delta_pack(
                &sorted_actions,
                config.leaf_entries,
                uses_stable_row_ids,
            )?))
        }
    } else {
        None
    };

    let idx_payload_plan = if !delta.idx_actions.is_empty() {
        let inline_delta = pb::IndexL0InlineDelta {
            actions: delta.idx_actions.clone(),
        };
        if inline_delta.encoded_len() <= config.inline_l0_bytes {
            Some(PreparedIdxL0Payload::Inline(inline_delta))
        } else {
            let mut sorted = delta.idx_actions.clone();
            sorted.sort_by(|a, b| a.index_key.cmp(&b.index_key));
            Some(PreparedIdxL0Payload::Spilled(prepare_idx_delta_pack(
                &sorted,
                config.leaf_entries,
            )?))
        }
    } else {
        None
    };

    let projected_frag_l0 =
        parent_lsm.fragment_l0_tail.len() + usize::from(frag_payload_plan.is_some());
    let projected_idx_l0 = parent_lsm.index_l0_tail.len() + usize::from(idx_payload_plan.is_some());
    let frag_incoming_bytes = frag_payload_plan.as_ref().map_or(0, |p| p.byte_len());
    let idx_incoming_bytes = idx_payload_plan.as_ref().map_or(0, |p| p.byte_len());
    let will_flush_frag = config.l0_needs_flush(
        projected_frag_l0,
        frag_l0_tail_bytes(&parent_lsm.fragment_l0_tail).saturating_add(frag_incoming_bytes),
    );
    let will_flush_idx = config.l0_needs_flush(
        projected_idx_l0,
        idx_l0_tail_bytes(&parent_lsm.index_l0_tail).saturating_add(idx_incoming_bytes),
    );
    if will_flush_frag || will_flush_idx {
        preflight_l0_flush_admission(
            reader,
            parent_manifest,
            parent_lsm,
            delta.version,
            frag_payload_plan.as_ref(),
            idx_payload_plan.as_ref(),
            will_flush_frag,
            will_flush_idx,
            config,
        )
        .await?;
    }

    let mut visible_delta: i128 = 0;
    for act in &delta.frag_actions {
        visible_delta += i128::from(action_visible_rows_delta(act));
    }

    let new_total_fragments = i128::from(parent_lsm.total_fragments)
        .checked_add(i128::from(delta.frag_count_delta))
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "total_fragments underflow/overflow")
        })?;
    let new_total_rows = i128::from(parent_lsm.total_rows)
        .checked_add(i128::from(delta.total_rows_delta))
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "total_rows underflow/overflow")
        })?;
    let new_visible_rows = i128::from(parent_lsm.visible_rows)
        .checked_add(visible_delta)
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "visible_rows underflow/overflow")
        })?;
    if new_visible_rows > new_total_rows {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("visible_rows ({new_visible_rows}) exceeds total_rows ({new_total_rows})"),
        ));
    }

    let mut next_frag_l0 = parent_lsm.fragment_l0_tail.clone();
    let mut next_idx_l0 = parent_lsm.index_l0_tail.clone();

    if let Some(plan) = frag_payload_plan {
        let payload = plan
            .into_payload(object_store, base_path, Some(reader.cache()))
            .await?;
        next_frag_l0.push(pb::FragmentL0Entry {
            seq: delta.version,
            payload: Some(payload),
        });
    }

    if let Some(plan) = idx_payload_plan {
        let payload = plan
            .into_payload(object_store, base_path, Some(reader.cache()))
            .await?;
        next_idx_l0.push(pb::IndexL0Entry {
            seq: delta.version,
            payload: Some(payload),
        });
    }

    let mut next_manifest = parent_manifest.clone();
    if let Some(new_schema) = delta.updated_schema {
        next_manifest.schema = new_schema;
    }
    next_manifest.version = delta.version;
    next_manifest.timestamp_nanos = parent_manifest.timestamp_nanos.max(delta.timestamp_nanos);
    next_manifest.max_fragment_id = parent_manifest
        .max_fragment_id
        .max(delta.next_max_fragment_id);
    next_manifest.next_row_id = parent_manifest.next_row_id.max(delta.next_row_id);
    next_manifest.max_allocated_field_id = parent_manifest
        .max_allocated_field_id
        .max(delta.next_max_allocated_field_id);
    next_manifest.max_clustering_id = parent_manifest
        .max_clustering_id
        .max(delta.next_max_clustering_id);
    next_manifest.transaction_file = delta.transaction_file;
    next_manifest.transaction_section = None;
    next_manifest.reader_feature_flags |= FLAG_MANIFEST_LSM | delta.extra_reader_flags;
    next_manifest.writer_feature_flags |= FLAG_MANIFEST_LSM | delta.extra_writer_flags;
    next_manifest.clear_fragments_for_lsm();
    next_manifest.index_section = None;

    next_manifest.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
        format_version: MANIFEST_LSM_FORMAT_VERSION,
        total_fragments: new_total_fragments,
        total_rows: new_total_rows,
        visible_rows: new_visible_rows,
        superblock: parent_lsm.superblock.clone(),
        fragment_l0_tail: next_frag_l0,
        index_l0_tail: next_idx_l0,
    }));

    next_manifest = flush_domain_l0_if_needed(
        object_store,
        base_path,
        reader,
        next_manifest,
        LsmDomain::Frag,
        config,
    )
    .await?;
    flush_domain_l0_if_needed(
        object_store,
        base_path,
        reader,
        next_manifest,
        LsmDomain::Idx,
        config,
    )
    .await
}

/// Build an overwrite base-reset LSM [`Manifest`] preserving monotonic high-water marks,
/// sticky flags, and `table_uuid`.
#[allow(clippy::too_many_arguments)]
pub async fn build_lsm_overwrite_manifest(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    current_manifest: Option<&Manifest>,
    new_schema: Schema,
    new_fragments: &[Fragment],
    timestamp_nanos: u128,
    config: &LsmConfig,
) -> Result<Manifest> {
    let target_version = current_manifest.map_or(1, |curr| curr.version + 1);
    build_lsm_overwrite_manifest_at_version(
        object_store,
        base_path,
        reader,
        current_manifest,
        new_schema,
        new_fragments,
        target_version,
        timestamp_nanos,
        config,
    )
    .await
}

/// [`build_lsm_overwrite_manifest`] materializing the fresh LSM root directly at
/// `target_version` (supporting detached versions as well as sequential commits).
#[allow(clippy::too_many_arguments)]
pub async fn build_lsm_overwrite_manifest_at_version(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    current_manifest: Option<&Manifest>,
    new_schema: Schema,
    new_fragments: &[Fragment],
    target_version: u64,
    timestamp_nanos: u128,
    config: &LsmConfig,
) -> Result<Manifest> {
    let mut sorted_fragments = new_fragments.to_vec();
    sorted_fragments.sort_by_key(|f| f.id);

    let shell = match current_manifest {
        Some(curr) => {
            let mut m = Manifest::new_from_previous(curr, new_schema, Arc::new(vec![]));
            m.version = target_version;
            m.timestamp_nanos = curr.timestamp_nanos.max(timestamp_nanos);
            let max_new_fid = sorted_fragments.iter().map(|f| f.id as u32).max();
            m.max_fragment_id = curr.max_fragment_id.max(max_new_fid);
            m
        }
        None => {
            let mut m = Manifest::new(
                new_schema,
                Arc::new(vec![]),
                Default::default(),
                HashMap::new(),
            );
            m.version = target_version;
            m.timestamp_nanos = timestamp_nanos;
            m.max_fragment_id = sorted_fragments.iter().map(|f| f.id as u32).max();
            m
        }
    };

    materialize_clean_lsm_manifest(
        object_store,
        base_path,
        shell,
        &sorted_fragments,
        &[],
        config,
        Some(reader.cache()),
    )
    .await
}

/// Build a restore base-reset LSM [`Manifest`] targeting `target_manifest` (either a
/// historical LSM snapshot or a pre-cutover flat snapshot).
///
/// Enforces the `restore_old_manifest` rejection rules: supplied `clustering_definitions`,
/// unsupported target feature flags, `table_uuid` mismatch, MemWAL presence on either
/// version, and attempts to disable non-reusable field IDs or stable row IDs.
/// Always materializes a fresh LSM root with monotonic high-water marks and sticky flags.
#[allow(clippy::too_many_arguments)]
pub async fn build_lsm_restore_manifest(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    current_manifest: &Manifest,
    target_manifest: &Manifest,
    target_indices: &[IndexMetadata],
    build_config: &ManifestBuildConfig,
    tx_path: &str,
    config: &LsmConfig,
) -> Result<Manifest> {
    build_lsm_restore_manifest_at_version(
        object_store,
        base_path,
        reader,
        current_manifest,
        target_manifest,
        target_indices,
        current_manifest.version + 1,
        build_config,
        tx_path,
        config,
    )
    .await
}

/// [`build_lsm_restore_manifest`] materializing the restored LSM root directly
/// at `target_version` (supporting detached versions as well as sequential commits).
#[allow(clippy::too_many_arguments)]
pub async fn build_lsm_restore_manifest_at_version(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    current_manifest: &Manifest,
    target_manifest: &Manifest,
    target_indices: &[IndexMetadata],
    target_version: u64,
    build_config: &ManifestBuildConfig,
    tx_path: &str,
    config: &LsmConfig,
) -> Result<Manifest> {
    if build_config.clustering_definitions().is_some() {
        return Err(Error::invalid_input(
            "a complete clustering definitions list can only be committed with UpdateConfig",
        ));
    }

    ensure_can_read_manifest(target_manifest)?;
    ensure_can_write_manifest(target_manifest)?;

    if let Some(target_uuid) = target_manifest.table_uuid
        && current_manifest.table_uuid != Some(target_uuid)
    {
        return Err(Error::invalid_input(format!(
            "Cannot restore version {} with table_uuid {target_uuid} into a table with table_uuid {:?}",
            target_manifest.version, current_manifest.table_uuid
        )));
    }

    validate_flags(target_manifest, target_indices)?;

    let has_mem_wal =
        |indices: &[IndexMetadata]| indices.iter().any(|idx| idx.name == MEM_WAL_INDEX_NAME);
    if has_mem_wal(target_indices) {
        return Err(Error::not_supported(format!(
            "Cannot restore version {}: the target version (current is {}) has a \
             MemWAL, and restore cannot roll back MemWAL shard state",
            target_manifest.version, current_manifest.version
        )));
    }
    let current_indices = reader.resolve_all_indices(current_manifest).await?;
    if has_mem_wal(&current_indices) {
        return Err(Error::not_supported(format!(
            "Cannot restore version {}: the current version (current is {}) has a \
             MemWAL, and restore cannot roll back MemWAL shard state",
            target_manifest.version, current_manifest.version
        )));
    }

    if current_manifest.uses_non_reusable_field_ids()
        && target_manifest.max_allocated_field_id.is_none()
    {
        return Err(Error::invalid_input(format!(
            "Cannot restore version {}: non-reusable field IDs were activated after that version",
            target_manifest.version
        )));
    }

    if current_manifest.uses_stable_row_ids() && !target_manifest.uses_stable_row_ids() {
        return Err(Error::invalid_input(format!(
            "Cannot restore version {}: stable row ids were enabled after it, and turning \
             them back off would let row addresses collide with ids this table has already used",
            target_manifest.version
        )));
    }

    let target_schema = reader.load_schema(target_manifest).await?;
    let mut sorted_fragments = reader.resolve_all_fragments(target_manifest).await?;
    sorted_fragments.sort_by_key(|f| f.id);

    let mut shell = target_manifest.clone();
    shell.schema = target_schema;
    shell.version = target_version;
    shell.set_timestamp(
        current_manifest
            .timestamp_nanos
            .max(build_config.timestamp_nanos().unwrap_or(0)),
    );
    shell.transaction_file = (!tx_path.is_empty()).then(|| tx_path.to_string());
    shell.transaction_section = None;
    shell.max_fragment_id = target_manifest
        .max_fragment_id
        .max(current_manifest.max_fragment_id);
    if current_manifest.uses_non_reusable_field_ids() {
        let restored_max = target_manifest
            .max_allocated_field_id
            .expect("checked above");
        shell.max_allocated_field_id = Some(restored_max.max(current_manifest.max_field_id()));
        shell.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
    }
    shell.next_row_id = target_manifest
        .next_row_id
        .max(current_manifest.next_row_id);
    shell.max_clustering_id = target_manifest
        .max_clustering_id
        .max(current_manifest.max_clustering_id);
    shell.table_uuid = current_manifest.table_uuid;
    inherit_sticky_feature_flags(&mut shell, current_manifest)?;

    materialize_clean_lsm_manifest(
        object_store,
        base_path,
        shell,
        &sorted_fragments,
        target_indices,
        config,
        Some(reader.cache()),
    )
    .await
}

fn stamp_fragment_root_base_id(frag_root: &mut pb::FragmentDomainRoot, base_id: u32) {
    let stamp_obj = |obj: &mut pb::RelativeObjectRef| {
        if obj.base_id.is_none() {
            obj.base_id = Some(base_id);
        }
    };
    for frag in &mut frag_root.inline_fragments {
        for file in &mut frag.files {
            if file.base_id.is_none() {
                file.base_id = Some(base_id);
            }
        }
        for overlay in &mut frag.overlays {
            if let Some(df) = &mut overlay.data_file
                && df.base_id.is_none()
            {
                df.base_id = Some(base_id);
            }
        }
        if let Some(del) = &mut frag.deletion_file
            && del.base_id.is_none()
        {
            del.base_id = Some(base_id);
        }
    }
    for pack in &mut frag_root.l2_packs {
        if let Some(obj) = &mut pack.object {
            stamp_obj(obj);
        }
    }
    for run in &mut frag_root.l1_runs {
        for sst in &mut run.partitions {
            if let Some(obj) = &mut sst.object {
                stamp_obj(obj);
            }
        }
    }
}

/// Rewrite ONLY the index domain of a shallow-cloned Manifest LSM manifest when
/// `updated_indices` differs from the source's inherited indices (e.g., new
/// MemWAL `dir_id` or relocated tagged FRI entries). Keeps `fragment_root` and
/// `fragment_l0_tail` zero-copy shared with the source via `base_id`, writing
/// any new index packs / external superblock locally (`base_id = None`) in the
/// clone's `_meta/`. Returns newly written clone `_meta/` paths for cleanup on
/// commit failure.
#[allow(clippy::too_many_arguments)]
pub async fn rewrite_lsm_shallow_clone_indices(
    target_store: &Storage,
    target_base_path: &Path,
    source_reader: &LsmManifestReader,
    source_manifest: &Manifest,
    clone_manifest: &mut Manifest,
    updated_indices: &[IndexMetadata],
    new_base_id: u32,
    config: &LsmConfig,
) -> Result<Vec<Path>> {
    let (source_was_inline, fragment_root) = {
        let lsm = clone_manifest.manifest_lsm.as_ref().ok_or_else(|| {
            Error::internal("rewrite_lsm_shallow_clone_indices called on non-LSM clone manifest")
        })?;
        match &lsm.superblock {
            LsmSuperblockLocation::Inline(sb) => (true, sb.fragment_root.clone()),
            LsmSuperblockLocation::External(obj) => {
                // On chained shallow clones, `obj.base_id` already names the
                // upstream dataset owning the superblock; stamp that inherited
                // root onto unset refs inside `fragment_root`.
                let inherited_base_id = obj.base_id.unwrap_or(new_base_id);
                let mut frag_root = source_reader
                    .load_superblock(source_manifest)
                    .await?
                    .superblock
                    .fragment_root;
                if let Some(root) = &mut frag_root {
                    stamp_fragment_root_base_id(root, inherited_base_id);
                }
                (false, frag_root)
            }
        }
    };

    let contract = CoveringContract::of(clone_manifest);
    let track_minor = tracks_index_minor_versions(clone_manifest);
    let mut ordered_indices: Vec<(Vec<u8>, pb::IndexMetadata)> =
        Vec::with_capacity(updated_indices.len());
    for idx in updated_indices {
        ordered_indices.push((
            index_sort_key(&idx.name, &idx.uuid),
            index_metadata_to_pb(idx, contract, track_minor)?,
        ));
    }
    ordered_indices.sort_by(|a, b| a.0.cmp(&b.0));
    let idx_inline_bytes: usize = ordered_indices.iter().map(|(_, p)| p.encoded_len()).sum();

    const MANIFEST_FILE_FRAMING_BYTES: usize = 20;
    let version = clone_manifest.version;
    let mut spilled_paths = Vec::new();

    let kept_inline = if source_was_inline && config.inline_micro_table_bytes > 0 {
        let candidate_sb = pb::LsmSuperblock {
            fragment_root: fragment_root.clone(),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: ordered_indices.iter().map(|(_, p)| p.clone()).collect(),
                l2_packs: vec![],
                l1_runs: vec![],
            }),
        };
        let mut candidate = clone_manifest.clone();
        if let Some(lsm) = candidate.manifest_lsm.as_mut() {
            lsm.superblock = LsmSuperblockLocation::Inline(Box::new(candidate_sb.clone()));
            lsm.index_l0_tail.clear();
        }
        let encoded_bytes = pb::Manifest::from(&candidate)
            .encoded_len()
            .saturating_add(MANIFEST_FILE_FRAMING_BYTES);
        if encoded_bytes <= config.inline_micro_table_bytes {
            if let Some(lsm) = clone_manifest.manifest_lsm.as_mut() {
                lsm.superblock = LsmSuperblockLocation::Inline(Box::new(candidate_sb));
                lsm.index_l0_tail.clear();
            }
            true
        } else {
            false
        }
    } else {
        false
    };

    if !kept_inline {
        let index_root = if idx_inline_bytes <= config.inline_micro_table_bytes {
            pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: ordered_indices.into_iter().map(|(_, p)| p).collect(),
                l2_packs: vec![],
                l1_runs: vec![],
            }
        } else {
            let ordered_idx_bytes: Vec<(Vec<u8>, Vec<u8>)> = ordered_indices
                .iter()
                .map(|(k, p)| (k.clone(), p.encode_to_vec()))
                .collect();
            let idx_l2_packs = write_idx_base_packs(
                target_store,
                target_base_path,
                &ordered_idx_bytes,
                config.leaf_entries,
                config.sst_leaves,
                None,
            )
            .await?;
            for pack in &idx_l2_packs {
                if let Some(obj) = &pack.object {
                    spilled_paths.push(join_relative_path(
                        target_base_path,
                        obj.relative_path.as_str(),
                    )?);
                }
            }
            pb::IndexDomainRoot {
                materialized_seq: version,
                inline_index_metadata: vec![],
                l2_packs: idx_l2_packs,
                l1_runs: vec![],
            }
        };
        let sb = pb::LsmSuperblock {
            fragment_root,
            index_root: Some(index_root),
        };
        let sb_ref = write_superblock(
            target_store,
            target_base_path,
            &sb,
            version,
            clone_manifest.max_fragment_id,
            Some(clone_manifest.next_row_id),
        )
        .await?;
        spilled_paths.push(join_relative_path(
            target_base_path,
            sb_ref.relative_path.as_str(),
        )?);
        if let Some(lsm) = clone_manifest.manifest_lsm.as_mut() {
            lsm.superblock = LsmSuperblockLocation::External(sb_ref);
            lsm.index_l0_tail.clear();
        }
    }

    if let Some(lsm) = &clone_manifest.manifest_lsm {
        lsm.validate(
            clone_manifest.version,
            clone_manifest.max_fragment_id,
            Some(clone_manifest.next_row_id),
        )?;
    }
    Ok(spilled_paths)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{DataFile, DataStorageFormat};
    use crate::io::manifest_lsm::codec::make_upsert_frag_action;
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema as LanceSchema;
    use lance_file::version::ConcreteFileVersion;
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    fn sample_flat_manifest(fragments: Vec<Fragment>) -> Manifest {
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
        .unwrap();
        let mut m = Manifest::new(
            schema,
            Arc::new(fragments),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        m.version = 1;
        m.max_fragment_id = m.fragments.iter().map(|f| f.id as u32).max();
        m
    }

    fn known_frag(id: u64, rows: usize) -> Fragment {
        let mut f = Fragment::new(id).with_physical_rows(rows);
        f.files.push(DataFile::new(
            format!("{id:08x}.lance"),
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(256),
            None,
        ));
        f
    }

    #[tokio::test]
    async fn cutover_commit_overwrite_restore_and_unknown_rows_rejected() {
        let (store, base) = Storage::from_uri("memory://writer-commit-unit")
            .await
            .unwrap();
        let cfg = LsmConfig::default();

        // Unknown physical_rows must be rejected cleanly on cutover.
        let bad_flat = sample_flat_manifest(vec![Fragment::new(0)]);
        let err = cutover_flat_to_lsm(&store, &base, &bad_flat, &[], 2, 100, &cfg)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("physical_rows"), "{err}");

        // Valid cutover -> commit delta -> overwrite -> restore round-trips.
        let flat = sample_flat_manifest(vec![known_frag(0, 10), known_frag(1, 20)]);
        let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 100, &cfg)
            .await
            .unwrap();
        assert_eq!(v2.version, 2);
        assert!(v2.uses_manifest_lsm());
        let lsm2 = v2.manifest_lsm.as_ref().unwrap();
        assert_eq!(
            (lsm2.total_fragments, lsm2.total_rows, lsm2.visible_rows),
            (2, 30, 30)
        );

        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let f2 = known_frag(2, 15);
        let delta = LsmCommitDelta {
            version: 3,
            timestamp_nanos: 200,
            frag_actions: vec![make_upsert_frag_action(None, &f2).unwrap()],
            frag_count_delta: 1,
            total_rows_delta: 15,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(2),
            next_row_id: v2.next_row_id,
            next_max_allocated_field_id: v2.max_allocated_field_id,
            next_max_clustering_id: v2.max_clustering_id,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        };
        let v3 = build_lsm_commit_manifest(&store, &base, &reader, &v2, delta, &cfg)
            .await
            .unwrap();
        assert_eq!(v3.version, 3);
        let resolved3 = reader.resolve_all_fragments(&v3).await.unwrap();
        assert_eq!(
            resolved3.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![0, 1, 2]
        );

        let v4 = build_lsm_overwrite_manifest(
            &store,
            &base,
            &reader,
            Some(&v3),
            v3.schema.clone(),
            &[known_frag(0, 7)],
            300,
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(v4.version, 4);
        let resolved4 = reader.resolve_all_fragments(&v4).await.unwrap();
        assert_eq!(resolved4.len(), 1);
        assert_eq!(resolved4[0].physical_rows, Some(7));

        // With FLAG_MANIFEST_LSM enabled, restoring from both an LSM target and
        // a flat snapshot succeeds cleanly.
        let build_cfg = ManifestBuildConfig::default().with_timestamp_nanos(400);
        let v5_from_lsm = build_lsm_restore_manifest(
            &store,
            &base,
            &reader,
            &v4,
            &v2,
            &[],
            &build_cfg,
            "restore-lsm.txn",
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(v5_from_lsm.version, 5);
        let resolved_lsm = reader.resolve_all_fragments(&v5_from_lsm).await.unwrap();
        assert_eq!(
            resolved_lsm.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![0, 1]
        );

        let v5 = build_lsm_restore_manifest(
            &store,
            &base,
            &reader,
            &v4,
            &flat,
            &[],
            &build_cfg,
            "restore.txn",
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(v5.version, 5);
        let resolved5 = reader.resolve_all_fragments(&v5).await.unwrap();
        assert_eq!(
            resolved5.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![0, 1]
        );
    }
}
