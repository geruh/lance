// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Write, cutover, commit, overwrite, restore, and per-domain watermark
//! compaction for disaggregated Metadata LSM manifests.

mod commit;
mod compaction;

use std::collections::{BTreeMap, HashMap};

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use prost::Message;

use crate::format::manifest_lsm::{LsmSuperblockLocation, stamp_idx_action_base_id};
use crate::format::{BasePath, Manifest, pb};

use super::arrow_leaf::PrefixBudget;
use super::sst::{DEFAULT_LEAF_ENTRIES, DEFAULT_SST_LEAVES};
use super::store::{LSM_READ_CONCURRENCY, LsmManifestReader};

pub(super) use super::maintenance_required_error;
pub use super::{MAINTENANCE_REQUIRED_PREFIX, is_maintenance_required_error};

pub use commit::{
    build_lsm_commit_manifest, build_lsm_overwrite_manifest,
    build_lsm_overwrite_manifest_at_version, build_lsm_restore_manifest,
    build_lsm_restore_manifest_at_version, cutover_flat_to_lsm, rewrite_lsm_shallow_clone_indices,
};
pub use compaction::{
    DomainMaintenanceStatus, L2PageCopyStats, PlannedCompaction, build_compacted_manifest,
    inspect_domain_status, l2_copy_page_stats_snapshot, plan_domain_compaction,
    plan_l0_flush_to_l1, validate_compaction_preconditions,
};

/// Compaction strategy for L1/L2 maintenance on a Manifest LSM domain.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub enum CompactionPolicy {
    /// Bounded maintenance: flush L0 on entry or byte caps, merge L1 at `max_l1_runs`,
    /// retire aged ranges past `max_pending_age_versions`, selectively rewrite L2 packs
    /// meeting `l2_rewrite_ratio`, and coalesce balanced adjacent underfilled L2 packs.
    #[default]
    Default,
    /// Drain all pending L0 entries, L1 runs, short gaps, and balanced adjacent
    /// underfilled L2 packs into packed L2 SSTs.
    FullDrain,
}

/// Default maximum encoded manifest size (protobuf + 20-byte file framing) kept
/// inline inside `LsmSuperblockLocation::Inline` so small tables fit in S3's
/// initial 64 KiB manifest prefetch read with zero `_meta/` requests.
pub const DEFAULT_INLINE_MICRO_TABLE_BYTES: usize = 64 * 1024;
/// Default hard cap on pending L0 tail bytes per domain before foreground L0 -> L1 flush.
pub const DEFAULT_MAX_L0_BYTES: usize = 512 * 1024;
/// Default age threshold (committed versions) for retiring unresolved L1 deltas to L2.
pub const DEFAULT_MAX_PENDING_AGE_VERSIONS: u64 = 64;
/// Default minimum L2 pack fill ratio below which balanced adjacent packs may coalesce.
pub const DEFAULT_MIN_L2_PACK_FILL_RATIO: f64 = 0.5;
/// Default live decoded buffer budget across concurrent compaction tasks (64 MiB).
pub const DEFAULT_MAX_DECODED_COMPACTION_BYTES: usize = 64 * 1024 * 1024;

/// Tuning parameters for Metadata LSM materialization, L0 spilling, and compaction.
#[derive(Debug, Clone)]
pub struct LsmConfig {
    /// Max encoded manifest bytes (protobuf + framing) kept inline in `inline_superblock`
    /// (0 `_meta/` SSTs). Set to `0` to force external SSTs for any non-empty table.
    pub inline_micro_table_bytes: usize,
    /// Max serialized bytes for an inline L0 delta before spilling a delta pack.
    pub inline_l0_bytes: usize,
    /// Hard cap on pending L0 tail entries per domain before foreground `L0 -> L1` flush.
    pub max_l0_entries: usize,
    /// Hard cap on pending L0 tail bytes (inline encoded + spilled pack sizes) per domain
    /// before foreground `L0 -> L1` flush (`0` disables byte-based L0 admission).
    pub max_l0_bytes: usize,
    /// Max L1 delta runs before merging overlapping L1 partitions.
    pub max_l1_runs: usize,
    /// Overlapping L1 delta bytes / L2 base pack bytes ratio that triggers selective L2 rewrite.
    /// Setting this to `0.0` also selects [`CompactionPolicy::FullDrain`].
    pub l2_rewrite_ratio: f64,
    /// Maximum version age an unresolved L1 range may remain unretired before forced retirement
    /// to L2 on compaction (`0` disables age-based retirement).
    pub max_pending_age_versions: u64,
    /// Minimum L2 pack entry fill ratio relative to `leaf_entries * sst_leaves` below which
    /// balanced adjacent packs coalesce (`0.0` disables L2 coalescing).
    pub min_l2_pack_fill_ratio: f64,
    /// Optional per-step compressed I/O byte budget for resumable `Default` compaction
    /// (`0` = unlimited step budget; ignored by [`CompactionPolicy::FullDrain`]).
    /// Fails closed with [`MAINTENANCE_REQUIRED_PREFIX`] when smaller than one work unit.
    pub max_compaction_bytes: u64,
    /// Maximum live decoded buffer bytes permitted across concurrent compaction tasks.
    pub max_decoded_compaction_bytes: usize,
    /// Compaction strategy overriding legacy `l2_rewrite_ratio` sentinel values.
    pub compaction_policy: CompactionPolicy,
    /// Target entries per packed SST leaf page.
    pub leaf_entries: usize,
    /// Target leaves per L2 SST pack.
    pub sst_leaves: usize,
    /// Disable raw compressed leaf copying for untouched L2 pages during compaction
    /// (forces full decode/re-encode of every leaf). Defaults to `false`.
    pub disable_copy_unchanged_pages: bool,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            inline_micro_table_bytes: DEFAULT_INLINE_MICRO_TABLE_BYTES,
            inline_l0_bytes: 16 * 1024,
            max_l0_entries: 16,
            max_l0_bytes: DEFAULT_MAX_L0_BYTES,
            max_l1_runs: 4,
            l2_rewrite_ratio: 0.25,
            max_pending_age_versions: DEFAULT_MAX_PENDING_AGE_VERSIONS,
            min_l2_pack_fill_ratio: DEFAULT_MIN_L2_PACK_FILL_RATIO,
            max_compaction_bytes: 0,
            max_decoded_compaction_bytes: DEFAULT_MAX_DECODED_COMPACTION_BYTES,
            compaction_policy: CompactionPolicy::Default,
            leaf_entries: DEFAULT_LEAF_ENTRIES,
            sst_leaves: DEFAULT_SST_LEAVES,
            disable_copy_unchanged_pages: false,
        }
    }
}

impl LsmConfig {
    pub(super) fn is_full_drain(&self) -> bool {
        self.compaction_policy == CompactionPolicy::FullDrain || self.l2_rewrite_ratio == 0.0
    }

    pub(super) fn effective_decoded_budget(&self) -> usize {
        self.max_decoded_compaction_bytes.max(1)
    }

    pub fn target_pack_entries(&self) -> usize {
        self.leaf_entries.saturating_mul(self.sst_leaves).max(1)
    }

    pub fn l0_needs_flush(&self, entries: usize, bytes: u64) -> bool {
        entries >= self.max_l0_entries
            || (self.max_l0_bytes > 0 && bytes >= self.max_l0_bytes as u64)
    }
}

/// Total accounted bytes across a fragment L0 tail (`InlineDelta` encoded bytes + spilled pack sizes).
pub fn frag_l0_tail_bytes(tail: &[pb::FragmentL0Entry]) -> u64 {
    tail.iter().fold(0u64, |acc, entry| {
        let bytes = match &entry.payload {
            Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => delta.encoded_len() as u64,
            Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                pack.object.as_ref().map_or(0, |o| o.file_size_bytes)
            }
            None => 0,
        };
        acc.saturating_add(bytes)
    })
}

/// Total accounted bytes across an index L0 tail (`InlineDelta` encoded bytes + spilled pack sizes).
pub fn idx_l0_tail_bytes(tail: &[pb::IndexL0Entry]) -> u64 {
    tail.iter().fold(0u64, |acc, entry| {
        let bytes = match &entry.payload {
            Some(pb::index_l0_entry::Payload::InlineDelta(delta)) => delta.encoded_len() as u64,
            Some(pb::index_l0_entry::Payload::SpilledPack(pack)) => {
                pack.object.as_ref().map_or(0, |o| o.file_size_bytes)
            }
            None => 0,
        };
        acc.saturating_add(bytes)
    })
}

/// Incremental delta input for building the next LSM Commit Pointer on top of `parent`.
#[derive(Debug, Clone)]
pub struct LsmCommitDelta {
    /// New commit version (`parent.version + 1`).
    pub version: u64,
    /// Wall-clock timestamp in nanoseconds (clamped to `max(parent.timestamp_nanos, timestamp_nanos)`).
    pub timestamp_nanos: u128,
    /// Fragment delta actions produced by this commit (unique `fragment_id`, ascending).
    pub frag_actions: Vec<pb::FragmentDeltaAction>,
    /// Net change in live fragment count (`+1` per inserted fragment, `-1` per removed fragment).
    pub frag_count_delta: i64,
    /// Net change in physical row count (`sum(after.physical_rows - before.physical_rows)`).
    pub total_rows_delta: i64,
    /// Index delta actions produced by this commit (unique `index_key`, ascending).
    pub idx_actions: Vec<pb::IndexDeltaAction>,
    /// Updated schema if this commit altered schema (`None` preserves parent's inline schema).
    pub updated_schema: Option<Schema>,
    pub next_max_fragment_id: Option<u32>,
    pub next_row_id: u64,
    pub next_max_allocated_field_id: Option<i32>,
    pub next_max_clustering_id: u32,
    pub transaction_file: Option<String>,
    /// Additional fragment-derived reader/writer feature flags required by newly written fragments.
    pub extra_reader_flags: u64,
    pub extra_writer_flags: u64,
}

impl LsmCommitDelta {
    /// Record an upsert fragment action and update `frag_count_delta` and `total_rows_delta`.
    pub fn push_upsert(
        &mut self,
        prev: Option<&crate::format::Fragment>,
        next: &crate::format::Fragment,
    ) -> Result<()> {
        let next_phys = super::codec::fragment_physical_rows(next)? as i64;
        match prev {
            Some(p) => {
                self.total_rows_delta +=
                    next_phys - super::codec::fragment_physical_rows(p)? as i64;
            }
            None => {
                self.frag_count_delta += 1;
                self.total_rows_delta += next_phys;
            }
        }
        if let Ok(id_u32) = u32::try_from(next.id) {
            self.next_max_fragment_id = self.next_max_fragment_id.max(Some(id_u32));
        }
        self.frag_actions
            .push(super::codec::make_upsert_frag_action(prev, next)?);
        Ok(())
    }

    /// Record a deletion-only replacement action (physical rows and fragment count unchanged).
    pub fn push_replace_deletion(
        &mut self,
        prev: &crate::format::Fragment,
        new_deletion: Option<&crate::format::DeletionFile>,
    ) -> Result<()> {
        self.frag_actions
            .push(super::codec::make_replace_deletion_action(
                prev,
                new_deletion,
            )?);
        Ok(())
    }

    /// Record a fragment removal action and update `frag_count_delta` and `total_rows_delta`.
    pub fn push_remove(&mut self, prev: &crate::format::Fragment) -> Result<()> {
        self.frag_count_delta -= 1;
        self.total_rows_delta -= super::codec::fragment_physical_rows(prev)? as i64;
        self.frag_actions
            .push(super::codec::make_remove_frag_action(prev)?);
        Ok(())
    }
}

/// Validate an inherited external superblock `base_id` against `Manifest.base_paths`.
///
/// Fails closed if the base entry is missing or non-root (`is_dataset_root == false`).
pub(super) fn validate_superblock_base_id(
    lsm: &crate::format::manifest_lsm::ManifestLsmMetadata,
    base_paths: &HashMap<u32, BasePath>,
) -> Result<Option<u32>> {
    let LsmSuperblockLocation::External(obj) = &lsm.superblock else {
        return Ok(None);
    };
    let Some(base_id) = obj.base_id else {
        return Ok(None);
    };
    let base = base_paths.get(&base_id).ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Inherited superblock references unknown base_id {base_id}"),
        )
    })?;
    if !base.is_dataset_root {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Inherited superblock references non-root base_id {base_id}"),
        ));
    }
    Ok(Some(base_id))
}

pub(super) fn rebind_obj_ref(obj: &mut pb::RelativeObjectRef, base_id: u32) {
    if obj.base_id.is_none() {
        obj.base_id = Some(base_id);
    }
}

pub(super) fn rebind_frag_root(root: &mut pb::FragmentDomainRoot, base_id: u32) {
    for pack in &mut root.l2_packs {
        if let Some(obj) = pack.object.as_mut() {
            rebind_obj_ref(obj, base_id);
        }
    }
    for run in &mut root.l1_runs {
        for part in &mut run.partitions {
            if let Some(obj) = part.object.as_mut() {
                rebind_obj_ref(obj, base_id);
            }
        }
    }
    for frag in &mut root.inline_fragments {
        for file in &mut frag.files {
            if file.base_id.is_none() {
                file.base_id = Some(base_id);
            }
        }
        for ov in &mut frag.overlays {
            if let Some(df) = &mut ov.data_file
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
}

pub(super) fn rebind_idx_root(root: &mut pb::IndexDomainRoot, base_id: u32) {
    for pack in &mut root.l2_packs {
        if let Some(obj) = pack.object.as_mut() {
            rebind_obj_ref(obj, base_id);
        }
    }
    for run in &mut root.l1_runs {
        for part in &mut run.partitions {
            if let Some(obj) = part.object.as_mut() {
                rebind_obj_ref(obj, base_id);
            }
        }
    }
    for idx in &mut root.inline_index_metadata {
        if idx.base_id.is_none() {
            idx.base_id = Some(base_id);
        }
    }
}

pub(super) async fn read_frag_l0_actions_with_budget(
    reader: &LsmManifestReader,
    manifest: &Manifest,
    tail: &[pb::FragmentL0Entry],
    budget: &PrefixBudget,
) -> Result<Vec<pb::FragmentDeltaAction>> {
    if tail.is_empty() {
        return Ok(Vec::new());
    }
    let mut futs = Vec::with_capacity(tail.len());
    for entry in tail {
        futs.push(async move {
            let acts = match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.actions {
                        budget.charge(act.encoded_len())?;
                    }
                    delta.actions.clone()
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                    reader
                        .read_all_frag_delta_sst_with_budget(
                            manifest,
                            None,
                            pack,
                            true,
                            Some(budget),
                        )
                        .await?
                }
                None => Vec::new(),
            };
            Ok::<Vec<pb::FragmentDeltaAction>, Error>(acts)
        });
    }
    let batches: Vec<Vec<pb::FragmentDeltaAction>> = stream::iter(futs)
        .buffered(LSM_READ_CONCURRENCY)
        .try_collect()
        .await?;
    let mut actions = Vec::new();
    for batch in batches {
        actions.extend(batch);
    }
    Ok(actions)
}

pub(super) async fn read_frag_l0_actions(
    reader: &LsmManifestReader,
    manifest: &Manifest,
    tail: &[pb::FragmentL0Entry],
    decoded_limit: usize,
    in_full_drain: bool,
) -> Result<Vec<pb::FragmentDeltaAction>> {
    if tail.is_empty() {
        return Ok(Vec::new());
    }
    let budget = PrefixBudget::tracked(decoded_limit, in_full_drain);
    read_frag_l0_actions_with_budget(reader, manifest, tail, &budget).await
}

/// Read all index L0 actions across `tail`, returning `(by_key, saw_upsert_before_remove)` so
/// compaction can omit keys inserted and then removed within the same flushed interval.
pub(super) async fn read_idx_l0_actions_with_budget(
    reader: &LsmManifestReader,
    manifest: &Manifest,
    tail: &[pb::IndexL0Entry],
    budget: &PrefixBudget,
) -> Result<(
    BTreeMap<Vec<u8>, pb::IndexDeltaAction>,
    std::collections::HashSet<Vec<u8>>,
)> {
    let mut by_key = BTreeMap::new();
    let mut saw_upsert = std::collections::HashSet::new();
    if tail.is_empty() {
        return Ok((by_key, saw_upsert));
    }
    for entry in tail {
        match &entry.payload {
            Some(pb::index_l0_entry::Payload::InlineDelta(delta)) => {
                for act in &delta.actions {
                    budget.charge(act.encoded_len())?;
                    if matches!(
                        act.action,
                        Some(pb::index_delta_action::Action::UpsertIndexMetadata(_))
                    ) {
                        saw_upsert.insert(act.index_key.clone());
                    }
                    by_key.insert(act.index_key.clone(), act.clone());
                }
            }
            Some(pb::index_l0_entry::Payload::SpilledPack(pack)) => {
                let acts = reader
                    .read_all_idx_delta_sst_with_budget(manifest, None, pack, Some(budget))
                    .await?;
                for (eff_base, mut act) in acts {
                    if let Some(bid) = eff_base {
                        stamp_idx_action_base_id(&mut act, bid);
                    }
                    if matches!(
                        act.action,
                        Some(pb::index_delta_action::Action::UpsertIndexMetadata(_))
                    ) {
                        saw_upsert.insert(act.index_key.clone());
                    }
                    by_key.insert(act.index_key.clone(), act);
                }
            }
            None => {}
        }
    }
    Ok((by_key, saw_upsert))
}

pub(super) async fn read_idx_l0_actions(
    reader: &LsmManifestReader,
    manifest: &Manifest,
    tail: &[pb::IndexL0Entry],
    decoded_limit: usize,
    in_full_drain: bool,
) -> Result<(
    BTreeMap<Vec<u8>, pb::IndexDeltaAction>,
    std::collections::HashSet<Vec<u8>>,
)> {
    if tail.is_empty() {
        return Ok((BTreeMap::new(), std::collections::HashSet::new()));
    }
    let budget = PrefixBudget::tracked(decoded_limit, in_full_drain);
    read_idx_l0_actions_with_budget(reader, manifest, tail, &budget).await
}

/// Count total fragment L1 partitions across all runs.
pub(super) fn frag_l1_partition_count(runs: &[pb::FragmentL1Run]) -> usize {
    runs.iter().map(|r| r.partitions.len()).sum()
}

/// Count total index L1 partitions across all runs.
pub(super) fn idx_l1_partition_count(runs: &[pb::IndexL1Run]) -> usize {
    runs.iter().map(|r| r.partitions.len()).sum()
}
