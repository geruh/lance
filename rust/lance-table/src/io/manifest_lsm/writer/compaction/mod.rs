// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Compaction types, precondition validation, run-budget admission,
//! partitioned L1 preparation, and atomic superblock application.

mod l2;
mod plan;
mod select;

use std::collections::{BTreeMap, HashSet};

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use roaring::RoaringBitmap;

use crate::format::manifest_lsm::{LsmDomain, LsmSuperblockLocation};
use crate::format::{Manifest, pb};
use crate::transaction::{CompactFlush, CompactMerge, Operation};

use super::{
    MAINTENANCE_REQUIRED_PREFIX, maintenance_required_error, rebind_frag_root, rebind_idx_root,
    validate_superblock_base_id,
};
use crate::io::manifest_lsm::codec::decode_roaring_bitmap_strict;
use crate::io::manifest_lsm::sst::{PreparedFragDeltaPack, SstCache, prepare_frag_delta_pack};
use crate::io::manifest_lsm::store::LoadedSuperblock;

pub use plan::{plan_domain_compaction, plan_l0_flush_to_l1};

pub const MAX_PENDING_RUNS: usize = 8;
pub const MAX_L1_PARTITIONS: usize = 256;
pub const MAX_L1_BYTES: u64 = 64 << 20;

#[derive(Debug, Clone)]
pub struct PlannedCompaction {
    pub domain: LsmDomain,
    pub flush: Option<CompactFlush>,
    pub merge: Option<CompactMerge>,
    pub read_version: u64,
    /// Recheck placement after rebasing against the latest other-domain root.
    pub inline_superblock_bytes: usize,
    pub expected_sb_base_id: Option<u32>,
    pub expected_frag_root: Option<pb::FragmentDomainRoot>,
    pub expected_idx_root: Option<pb::IndexDomainRoot>,
    pub expected_frag_l0_prefix: Vec<pb::FragmentL0Entry>,
    pub expected_idx_l0_prefix: Vec<pb::IndexL0Entry>,
    pub new_frag_root: Option<pb::FragmentDomainRoot>,
    pub new_idx_root: Option<pb::IndexDomainRoot>,
    /// Staged `_meta/` paths written during planning (safe to delete only if proven unpublished).
    pub staged_paths: Vec<String>,
}

impl PlannedCompaction {
    /// Convert this plan into the durable [`Operation::CompactMetadata`] transaction operation.
    pub fn to_operation(&self) -> Operation {
        Operation::CompactMetadata {
            domain: self.domain,
            flush: self.flush,
            merge: self.merge,
        }
    }
}

/// Validate compaction parent-state preconditions against `latest_manifest` and `latest_sb`:
/// target domain root matches the snapshot the plan was built from, `flush`/`merge` bounds are
/// valid, and any consumed L0 prefix matches identically.
pub fn validate_compaction_preconditions(
    latest_manifest: &Manifest,
    latest_sb: &pb::LsmSuperblock,
    plan: &PlannedCompaction,
) -> bool {
    let Some(lsm) = &latest_manifest.manifest_lsm else {
        return false;
    };
    let sb_base_id = match &lsm.superblock {
        LsmSuperblockLocation::External(obj) => obj.base_id,
        LsmSuperblockLocation::Inline(_) => None,
    };
    if sb_base_id != plan.expected_sb_base_id {
        return false;
    }
    if (plan.flush.is_none() && plan.merge.is_none()) || plan.read_version > latest_manifest.version
    {
        return false;
    }
    if let Some(flush) = plan.flush
        && (flush.from_seq >= flush.to_seq || flush.to_seq > plan.read_version)
    {
        return false;
    }
    if let Some(merge) = plan.merge {
        if (merge.min_seq == 0) != (merge.max_seq == 0) || merge.min_seq > merge.max_seq {
            return false;
        }
        if let Some(flush) = plan.flush
            && merge.max_seq > 0
            && merge.max_seq > flush.to_seq
        {
            return false;
        }
    }

    match plan.domain {
        LsmDomain::Frag => {
            let actual_root = latest_sb.fragment_root.clone().unwrap_or_default();
            let expected_root = plan.expected_frag_root.clone().unwrap_or_default();
            if actual_root != expected_root {
                return false;
            }
            let Some(new_root) = &plan.new_frag_root else {
                return false;
            };
            if plan.new_idx_root.is_some() {
                return false;
            }
            if let Some(flush) = plan.flush {
                if actual_root.materialized_seq != flush.from_seq
                    || new_root.materialized_seq != flush.to_seq
                {
                    return false;
                }
                let cut = lsm
                    .fragment_l0_tail
                    .partition_point(|entry| entry.seq <= flush.to_seq);
                let prefix = &lsm.fragment_l0_tail[..cut];
                prefix.last().map(|e| e.seq) == Some(flush.to_seq)
                    && prefix == plan.expected_frag_l0_prefix.as_slice()
            } else {
                new_root.materialized_seq == actual_root.materialized_seq
                    && plan.expected_frag_l0_prefix.is_empty()
            }
        }
        LsmDomain::Idx => {
            let actual_root = latest_sb.index_root.clone().unwrap_or_default();
            let expected_root = plan.expected_idx_root.clone().unwrap_or_default();
            if actual_root != expected_root {
                return false;
            }
            let Some(new_root) = &plan.new_idx_root else {
                return false;
            };
            if plan.new_frag_root.is_some() {
                return false;
            }
            if let Some(flush) = plan.flush {
                if actual_root.materialized_seq != flush.from_seq
                    || new_root.materialized_seq != flush.to_seq
                {
                    return false;
                }
                let cut = lsm
                    .index_l0_tail
                    .partition_point(|entry| entry.seq <= flush.to_seq);
                let prefix = &lsm.index_l0_tail[..cut];
                prefix.last().map(|e| e.seq) == Some(flush.to_seq)
                    && prefix == plan.expected_idx_l0_prefix.as_slice()
            } else {
                new_root.materialized_seq == actual_root.materialized_seq
                    && plan.expected_idx_l0_prefix.is_empty()
            }
        }
    }
}

pub(super) fn compute_root_live_fragment_ids(
    root: &pb::FragmentDomainRoot,
) -> Result<RoaringBitmap> {
    if !root.l2_packs.is_empty() || !root.l1_runs.is_empty() {
        decode_roaring_bitmap_strict(&root.live_fragment_ids, "fragment_root.live_fragment_ids")
    } else {
        let mut bm = RoaringBitmap::new();
        for frag in &root.inline_fragments {
            let id = u32::try_from(frag.id).map_err(|_| {
                Error::corrupt_file_named("manifest_lsm", "inline fragment ID exceeds u32::MAX")
            })?;
            bm.insert(id);
        }
        Ok(bm)
    }
}

pub(super) fn update_live_ids(
    live: &mut RoaringBitmap,
    actions: &[pb::FragmentDeltaAction],
) -> Result<()> {
    for act in actions {
        let id_u32 = u32::try_from(act.fragment_id).map_err(|_| {
            Error::corrupt_file_named("manifest_lsm", "fragment_id exceeds u32::MAX")
        })?;
        match &act.action {
            Some(pb::fragment_delta_action::Action::UpsertFragment(_)) => {
                live.insert(id_u32);
            }
            Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
                live.remove(id_u32);
            }
            Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_)) | None => {}
        }
    }
    Ok(())
}

pub(super) fn frag_bucket_id(frag_id: u64, l2_packs: &[pb::FragmentBasePackRef]) -> usize {
    let pos = l2_packs.partition_point(|p| p.max_fragment_id < frag_id);
    if pos < l2_packs.len() && frag_id >= l2_packs[pos].min_fragment_id {
        pos * 2 + 1
    } else {
        pos * 2
    }
}

pub fn count_frag_l1_buckets(
    actions: &[pb::FragmentDeltaAction],
    l2_packs: &[pb::FragmentBasePackRef],
) -> usize {
    let mut buckets = HashSet::new();
    for act in actions {
        buckets.insert(frag_bucket_id(act.fragment_id, l2_packs));
    }
    buckets.len()
}

pub fn check_frag_run_budget(
    runs: &[pb::FragmentL1Run],
    partitions_limit: usize,
    bytes_limit: u64,
) -> Result<()> {
    if runs.len() > MAX_PENDING_RUNS {
        return Err(maintenance_required_error(format!(
            "{MAINTENANCE_REQUIRED_PREFIX} for {} pending runs, drain with compact_metadata (CompactionPolicy::FullDrain).",
            runs.len()
        )));
    }
    let mut bytes = 0u64;
    for (i, part) in runs.iter().flat_map(|run| &run.partitions).enumerate() {
        let object = part
            .object
            .as_ref()
            .ok_or_else(|| Error::invalid_input("Missing L1 partition object"))?;
        bytes = bytes.saturating_add(object.file_size_bytes);
        if i >= partitions_limit || bytes > bytes_limit {
            return Err(maintenance_required_error(format!(
                "{MAINTENANCE_REQUIRED_PREFIX}, {} partitions or {bytes} bytes exceed budgets {partitions_limit}/{bytes_limit}. Drain with compact_metadata (CompactionPolicy::FullDrain).",
                i + 1
            )));
        }
    }
    Ok(())
}

pub fn check_idx_run_budget(
    runs: &[pb::IndexL1Run],
    partitions_limit: usize,
    bytes_limit: u64,
) -> Result<()> {
    if runs.len() > MAX_PENDING_RUNS {
        return Err(maintenance_required_error(format!(
            "{MAINTENANCE_REQUIRED_PREFIX} for {} pending runs, drain with compact_metadata (CompactionPolicy::FullDrain).",
            runs.len()
        )));
    }
    let mut bytes = 0u64;
    for (i, part) in runs.iter().flat_map(|run| &run.partitions).enumerate() {
        let object = part
            .object
            .as_ref()
            .ok_or_else(|| Error::invalid_input("Missing index L1 partition object"))?;
        bytes = bytes.saturating_add(object.file_size_bytes);
        if i >= partitions_limit || bytes > bytes_limit {
            return Err(maintenance_required_error(format!(
                "{MAINTENANCE_REQUIRED_PREFIX}, {} partitions or {bytes} bytes exceed budgets {partitions_limit}/{bytes_limit}. Drain with compact_metadata (CompactionPolicy::FullDrain).",
                i + 1
            )));
        }
    }
    Ok(())
}

// An insert followed by removal in one flush leaves no tombstone.
pub(super) fn drop_cancelled_removals(
    actions: &mut Vec<pb::FragmentDeltaAction>,
    before: &RoaringBitmap,
) {
    actions.retain(|a| {
        !matches!(
            a.action,
            Some(pb::fragment_delta_action::Action::RemoveFragment(_))
        ) || before.contains(a.fragment_id as u32)
    });
}

pub(super) enum FragmentMembership<'a> {
    BeforeFlush(&'a RoaringBitmap),
    AfterMerge(&'a RoaringBitmap),
}

/// Partition coalesced fragment delta actions along active L2 pack boundaries in memory
/// so admission checks observe exact compressed SST byte counts.
pub(super) fn prepare_partitioned_frag_l1(
    coalesced: &[pb::FragmentDeltaAction],
    l2_packs: &[pb::FragmentBasePackRef],
    leaf_entries: usize,
    membership: FragmentMembership<'_>,
) -> Result<Vec<PreparedFragDeltaPack>> {
    if coalesced.is_empty() {
        return Ok(Vec::new());
    }
    let mut buckets: BTreeMap<usize, Vec<pb::FragmentDeltaAction>> = BTreeMap::new();
    for act in coalesced {
        buckets
            .entry(frag_bucket_id(act.fragment_id, l2_packs))
            .or_default()
            .push(act.clone());
    }

    buckets
        .into_iter()
        .map(|(bucket, mut acts)| {
            acts.sort_by_key(|a| a.fragment_id);
            let net = match membership {
                FragmentMembership::BeforeFlush(before) => acts
                    .iter()
                    .map(|a| match a.action {
                        Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => -1,
                        Some(pb::fragment_delta_action::Action::UpsertFragment(_))
                            if !before.contains(a.fragment_id as u32) =>
                        {
                            1
                        }
                        _ => 0,
                    })
                    .sum(),
                // Merging all L1 runs starts at L2, not at the root bitmap,
                // which already includes those runs. Each bucket covers one
                // whole pack or a gap (empty in L2) so no leaf reads are needed.
                FragmentMembership::AfterMerge(after) if bucket % 2 == 1 => {
                    let pack = &l2_packs[bucket / 2];
                    let range = pack.min_fragment_id as u32..=pack.max_fragment_id as u32;
                    after.range_cardinality(range) as i64 - pack.num_entries as i64
                }
                FragmentMembership::AfterMerge(_) => acts.len() as i64,
            };
            prepare_frag_delta_pack(&acts, net, leaf_entries)
        })
        .collect()
}

pub(super) async fn put_prepared_frag_l1(
    prepared: Vec<PreparedFragDeltaPack>,
    object_store: &Storage,
    base_path: &Path,
    staged_paths: &mut Vec<String>,
    cache: Option<&SstCache>,
) -> Result<Vec<pb::FragmentDeltaPackRef>> {
    let mut part_futs = Vec::with_capacity(prepared.len());
    for p in prepared {
        part_futs.push(p.put(object_store, base_path, cache));
    }
    let partitions: Vec<pb::FragmentDeltaPackRef> =
        stream::iter(part_futs).buffered(8).try_collect().await?;
    for sst in &partitions {
        if let Some(o) = &sst.object {
            staged_paths.push(o.relative_path.clone());
        }
    }
    Ok(partitions)
}

/// Apply a [`PlannedCompaction`] to the latest Manifest LSM manifest after re-validating preconditions.
pub async fn build_compacted_manifest(
    object_store: &Storage,
    base_path: &Path,
    latest_manifest: &Manifest,
    latest_sb: &LoadedSuperblock,
    plan: &PlannedCompaction,
    timestamp_nanos: u128,
) -> Result<Option<Manifest>> {
    build_compacted_manifest_with_cache(
        object_store,
        base_path,
        latest_manifest,
        latest_sb,
        plan,
        timestamp_nanos,
        None,
    )
    .await
}

/// Same as [`build_compacted_manifest`], optionally writing through the new superblock into
/// `cache` so subsequent reads or maintenance passes avoid an extra superblock GET.
pub async fn build_compacted_manifest_with_cache(
    object_store: &Storage,
    base_path: &Path,
    latest_manifest: &Manifest,
    latest_sb: &LoadedSuperblock,
    plan: &PlannedCompaction,
    timestamp_nanos: u128,
    cache: Option<&SstCache>,
) -> Result<Option<Manifest>> {
    let Some(mut updated) = apply_compaction_in_place(
        object_store,
        base_path,
        latest_manifest,
        latest_sb,
        plan,
        cache,
    )
    .await?
    else {
        return Ok(None);
    };
    updated.version = latest_manifest.version + 1;
    updated.timestamp_nanos = latest_manifest.timestamp_nanos.max(timestamp_nanos);
    Ok(Some(updated))
}

pub async fn apply_compaction_in_place(
    object_store: &Storage,
    base_path: &Path,
    latest_manifest: &Manifest,
    latest_sb: &LoadedSuperblock,
    plan: &PlannedCompaction,
    cache: Option<&SstCache>,
) -> Result<Option<Manifest>> {
    if !validate_compaction_preconditions(latest_manifest, &latest_sb.superblock, plan) {
        return Ok(None);
    }
    let latest_lsm = latest_manifest
        .manifest_lsm
        .as_ref()
        .ok_or_else(|| Error::invalid_input("Latest manifest is not an LSM manifest"))?;
    let inherited_base = validate_superblock_base_id(latest_lsm, &latest_manifest.base_paths)?;

    let mut new_sb = latest_sb.superblock.clone();
    match plan.domain {
        LsmDomain::Frag => {
            if let Some(frag_root) = &plan.new_frag_root {
                new_sb.fragment_root = Some(frag_root.clone());
            }
            if let (Some(base_id), Some(idx_root)) = (inherited_base, new_sb.index_root.as_mut()) {
                rebind_idx_root(idx_root, base_id);
            }
        }
        LsmDomain::Idx => {
            if let Some(idx_root) = &plan.new_idx_root {
                new_sb.index_root = Some(idx_root.clone());
            }
            if let (Some(base_id), Some(frag_root)) =
                (inherited_base, new_sb.fragment_root.as_mut())
            {
                rebind_frag_root(frag_root, base_id);
            }
        }
    }

    let mut next_lsm = latest_lsm.clone();
    let version_hint = plan.flush.map_or(latest_manifest.version, |f| {
        latest_manifest.version.max(f.to_seq)
    });
    next_lsm.superblock = super::place_superblock(
        object_store,
        base_path,
        new_sb,
        version_hint,
        latest_manifest.max_fragment_id,
        plan.inline_superblock_bytes,
        cache,
    )
    .await?;
    if let Some(flush) = plan.flush {
        match plan.domain {
            LsmDomain::Frag => {
                next_lsm.fragment_l0_tail.retain(|e| e.seq > flush.to_seq);
            }
            LsmDomain::Idx => {
                next_lsm.index_l0_tail.retain(|e| e.seq > flush.to_seq);
            }
        }
    }

    let mut next_manifest = latest_manifest.clone();
    next_manifest.manifest_lsm = Some(next_lsm);
    Ok(Some(next_manifest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_flags::FLAG_MANIFEST_LSM;
    use crate::format::manifest_lsm::{MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata};
    use crate::format::{DataStorageFormat, Fragment};
    use crate::io::manifest_lsm::LsmManifestReader;
    use crate::io::manifest_lsm::codec::make_upsert_frag_action;
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema as LanceSchema;
    use lance_file::version::ConcreteFileVersion;
    use std::collections::HashMap;
    use std::sync::Arc;

    #[tokio::test]
    async fn l0_flush_to_l1_and_build_compacted_manifest_roundtrip() {
        let (store, base) = Storage::from_uri("memory://l0-flush-unit").await.unwrap();
        let f0 = pb::DataFragment {
            id: 0,
            physical_rows: 10,
            ..Default::default()
        };
        let f1 = Fragment::new(1).with_physical_rows(5);
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                inline_fragments: vec![f0],
                ..Default::default()
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: 1,
                ..Default::default()
            }),
        };
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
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
            total_rows: 15,
            visible_rows: 15,
            total_data_files: 0,
            total_data_file_bytes: 0,
            total_deletion_files: 0,
            superblock: LsmSuperblockLocation::Inline(Box::new(sb)),
            fragment_l0_tail: vec![pb::FragmentL0Entry {
                seq: 2,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![make_upsert_frag_action(None, &f1).unwrap()],
                    },
                )),
            }],
            index_l0_tail: vec![],
        }));

        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let plan = plan_l0_flush_to_l1(
            &store,
            &base,
            &reader,
            &manifest,
            LsmDomain::Frag,
            &super::super::LsmConfig::default(),
        )
        .await
        .unwrap()
        .expect("should flush L0 entry to L1");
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
        assert!(matches!(
            plan.to_operation(),
            Operation::CompactMetadata {
                domain: LsmDomain::Frag,
                flush: Some(CompactFlush {
                    from_seq: 1,
                    to_seq: 2,
                }),
                merge: Some(CompactMerge {
                    min_seq: 0,
                    max_seq: 0,
                }),
            }
        ));

        let loaded = reader.load_superblock(&manifest).await.unwrap();
        assert!(validate_compaction_preconditions(
            &manifest,
            &loaded.superblock,
            &plan
        ));
        assert!(plan.new_frag_root.as_ref().unwrap().l1_runs.len() == 1);
    }
}
