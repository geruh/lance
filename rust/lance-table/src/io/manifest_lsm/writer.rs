// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Write, Cutover, Incremental Commit, Restore, Idempotency, and Independent
//! Per-Domain Watermark Compaction for Disaggregated Metadata LSM manifests.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use lance_file::datatypes::FieldsWithMeta;
use lance_io::object_store::ObjectStore;
use object_store::path::Path;
use prost::Message;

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
use crate::io::commit::CommitHandler;
use crate::io::manifest::read_manifest;
use crate::system_index::frag_reuse::metadata::validate_flags;
use crate::system_index::mem_wal::MEM_WAL_INDEX_NAME;
use crate::transaction::Operation;

use super::codec::{
    action_visible_rows_delta, apply_frag_action_to_state, compute_domain_root_hash,
    compute_l0_prefix_digest, encode_index_metadata, fragment_visible_rows, index_sort_key,
    summarize_actions_touched_fields,
};
use super::sst::{
    DEFAULT_LEAF_ENTRIES, DEFAULT_SST_LEAVES, recompute_global_leaf_prefix_sums,
    write_frag_delta_sst_with_auth, write_idx_base_ssts, write_idx_delta_sst,
};
use super::sst_2d::{
    FieldProjectionMode, TwoDimLayoutConfig, write_frag_base_packs_with_config,
    write_supplemental_field_group_pack,
};
use super::store::{
    LSM_READ_CONCURRENCY, LoadedSuperblock, LsmManifestReader, coalesce_action_list,
    write_recent_tx_index, write_schema_snapshot, write_superblock,
};

/// Compaction strategy for L1/L2 maintenance on a Manifest LSM domain.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CompactionPolicy {
    /// Merge L1 runs and selectively rewrite L2 packs using `l2_rewrite_ratio`.
    #[default]
    Default,
    /// Consolidate only the oldest contiguous L1 prefix when at least `max_runs` runs exist.
    PrefixConsolidation { max_runs: usize },
    /// Incrementally consolidate pending pure column-scoped deltas into supplemental
    /// `_meta/sst/fg-*.sst` packs without rewriting unchanged `RowSpine` / `l2_packs`.
    PartialFieldGroup,
    /// Fully drain pending L1 runs and short gap inserts into clean L2 packs
    /// (preserving clean `l2_packs` via supplemental `fg-*.sst` when `incremental_field_group_consolidation` is enabled).
    FullDrain,
    /// Force full rewrite of all L2 packs, merging all supplemental `fg-*.sst` packs back into unified L2 packs.
    FullRewrite,
}

/// Tuning parameters for Metadata LSM materialization, L0 spilling, compaction, and 2D projection.
#[derive(Debug, Clone)]
pub struct LsmConfig {
    /// Max serialized bytes to embed directly in `InlineLsmSuperblock` (0 `_meta/` SSTs).
    pub inline_micro_table_bytes: usize,
    /// Max serialized schema bytes to embed inline on outer `Manifest.fields`.
    pub inline_schema_bytes: usize,
    /// Max serialized bytes for an `L0InlineDelta` before spilling an L0 delta SST.
    pub inline_l0_bytes: usize,
    /// Hard cap on pending `l0_tail` entries per domain before foreground `L0 -> L1` flush.
    pub max_l0_entries: usize,
    /// Max L1 delta runs before merging overlapping L1 partitions.
    pub max_l1_runs: usize,
    /// Overlapping L1 delta bytes / L2 base pack bytes ratio that triggers selective L2 rewrite.
    /// Setting this to `0.0` also triggers [`CompactionPolicy::FullDrain`] for compatibility.
    pub l2_rewrite_ratio: f64,
    /// Explicit compaction strategy overriding the legacy `l2_rewrite_ratio` sentinel values.
    pub compaction_policy: CompactionPolicy,
    /// Target entries per packed SST leaf page.
    pub leaf_entries: usize,
    /// Target leaves per L2 SST pack.
    pub sst_leaves: usize,
    /// Maximum recent `(tx_uuid -> version)` entries retained in `_meta/txidx/`.
    pub recent_tx_window: usize,
    /// Experimental Two-Dimensional Metadata Projection configuration (Candidates A–E).
    pub two_dim: TwoDimLayoutConfig,
}

impl Default for LsmConfig {
    fn default() -> Self {
        Self {
            inline_micro_table_bytes: 32 * 1024,
            inline_schema_bytes: 4 * 1024,
            inline_l0_bytes: 16 * 1024,
            max_l0_entries: 16,
            max_l1_runs: 4,
            l2_rewrite_ratio: 0.25,
            compaction_policy: CompactionPolicy::Default,
            leaf_entries: DEFAULT_LEAF_ENTRIES,
            sst_leaves: DEFAULT_SST_LEAVES,
            recent_tx_window: 512,
            two_dim: TwoDimLayoutConfig::default(),
        }
    }
}

const EXP_CFG_PREFIX: &str = "lance.exp.manifest_lsm.";

impl LsmConfig {
    /// Construct an `LsmConfig` configured for a specific Candidate A–E projection mode.
    pub fn with_projection_mode(mode: FieldProjectionMode) -> Self {
        Self {
            two_dim: TwoDimLayoutConfig::for_mode(mode),
            ..Self::default()
        }
    }

    /// Construct an `LsmConfig` with Candidate E (`Adaptive2D`) defaults.
    pub fn adaptive_2d() -> Self {
        Self::with_projection_mode(FieldProjectionMode::Adaptive2D)
    }

    /// Parse experimental LSM configuration persisted in `Manifest.config`.
    pub fn from_manifest_config(config: &HashMap<String, String>) -> Self {
        let mut cfg = Self::default();
        if let Some(mode_str) = config.get(&format!("{EXP_CFG_PREFIX}mode"))
            && let Some(mode) = FieldProjectionMode::parse(mode_str)
        {
            cfg.two_dim = TwoDimLayoutConfig::for_mode(mode);
        }
        let parse_usize = |k: &str| -> Option<usize> {
            config.get(&format!("{EXP_CFG_PREFIX}{k}"))?.parse().ok()
        };
        let parse_u64 = |k: &str| -> Option<u64> {
            config.get(&format!("{EXP_CFG_PREFIX}{k}"))?.parse().ok()
        };
        let parse_bool = |k: &str| -> Option<bool> {
            config.get(&format!("{EXP_CFG_PREFIX}{k}"))?.parse().ok()
        };
        if let Some(v) = parse_usize("leaf_entries") {
            cfg.leaf_entries = v;
        }
        if let Some(v) = parse_usize("sst_leaves") {
            cfg.sst_leaves = v;
        }
        if let Some(v) = parse_usize("inline_micro_table_bytes") {
            cfg.inline_micro_table_bytes = v;
        }
        if let Some(v) = parse_usize("inline_l0_bytes") {
            cfg.inline_l0_bytes = v;
        }
        if let Some(v) = parse_usize("max_l0_entries") {
            cfg.max_l0_entries = v;
        }
        if let Some(v) = parse_usize("max_l1_runs") {
            cfg.max_l1_runs = v;
        }
        if let Some(v) = parse_usize("adaptive_inline_file_threshold") {
            cfg.two_dim.adaptive_inline_file_threshold = v;
        }
        if let Some(v) = parse_usize("target_group_block_bytes") {
            cfg.two_dim.target_group_block_bytes = v;
        }
        if let Some(v) = parse_usize("fixed_groups_per_block") {
            cfg.two_dim.fixed_groups_per_block = v;
        }
        if let Some(v) = parse_bool("use_column_scoped_deltas") {
            cfg.two_dim.use_column_scoped_deltas = v;
        }
        if let Some(v) = parse_bool("authenticate_dict_independently") {
            cfg.two_dim.authenticate_dict_independently = v;
        }
        if let Some(v) = parse_u64("coalesce_gap_bytes") {
            cfg.two_dim.coalesce_gap_bytes = v;
        }
        if let Some(v) = parse_bool("incremental_field_group_consolidation") {
            cfg.two_dim.incremental_field_group_consolidation = v;
        }
        cfg
    }

    /// Persist experimental 2D configuration knobs into `Manifest.config` so subsequent commits
    /// and cold-cache workers automatically inherit the table's layout settings.
    pub fn write_to_manifest_config(&self, config: &mut HashMap<String, String>) {
        if self.two_dim == TwoDimLayoutConfig::default()
            && self.leaf_entries == DEFAULT_LEAF_ENTRIES
            && self.sst_leaves == DEFAULT_SST_LEAVES
            && self.inline_micro_table_bytes == 32 * 1024
        {
            return;
        }
        let mut put = |k: &str, v: String| {
            config.insert(format!("{EXP_CFG_PREFIX}{k}"), v);
        };
        put("mode", self.two_dim.mode.as_str().to_string());
        put("leaf_entries", self.leaf_entries.to_string());
        put("sst_leaves", self.sst_leaves.to_string());
        put(
            "inline_micro_table_bytes",
            self.inline_micro_table_bytes.to_string(),
        );
        put("inline_l0_bytes", self.inline_l0_bytes.to_string());
        put("max_l0_entries", self.max_l0_entries.to_string());
        put("max_l1_runs", self.max_l1_runs.to_string());
        put(
            "adaptive_inline_file_threshold",
            self.two_dim.adaptive_inline_file_threshold.to_string(),
        );
        put(
            "target_group_block_bytes",
            self.two_dim.target_group_block_bytes.to_string(),
        );
        put(
            "fixed_groups_per_block",
            self.two_dim.fixed_groups_per_block.to_string(),
        );
        put(
            "use_column_scoped_deltas",
            self.two_dim.use_column_scoped_deltas.to_string(),
        );
        put(
            "authenticate_dict_independently",
            self.two_dim.authenticate_dict_independently.to_string(),
        );
        put(
            "coalesce_gap_bytes",
            self.two_dim.coalesce_gap_bytes.to_string(),
        );
        put(
            "incremental_field_group_consolidation",
            self.two_dim
                .incremental_field_group_consolidation
                .to_string(),
        );
    }

    fn is_full_drain(&self) -> bool {
        matches!(
            self.compaction_policy,
            CompactionPolicy::FullDrain | CompactionPolicy::FullRewrite
        ) || self.l2_rewrite_ratio == 0.0
    }

    fn prefix_consolidation_max_runs(&self) -> Option<usize> {
        match self.compaction_policy {
            CompactionPolicy::PrefixConsolidation { max_runs } => Some(max_runs.max(2)),
            CompactionPolicy::Default
            | CompactionPolicy::PartialFieldGroup
            | CompactionPolicy::FullDrain
            | CompactionPolicy::FullRewrite => None,
        }
    }
}

/// Incremental delta input for building the next LSM Commit Pointer on top of `parent`.
#[derive(Debug, Clone)]
pub struct LsmCommitDelta {
    /// Transaction UUID (`Transaction.uuid`, branch-scoped).
    pub tx_uuid: String,
    /// New commit version (`parent.version + 1`).
    pub version: u64,
    /// Wall-clock timestamp in nanoseconds (clamped to `max(parent.timestamp_nanos, timestamp_nanos)`).
    pub timestamp_nanos: u128,
    /// Fragment delta actions produced by this commit.
    pub frag_actions: Vec<pb::LsmFragDeltaAction>,
    /// Index delta actions produced by this commit (secondary indices, FRI, MemWAL).
    pub idx_actions: Vec<pb::LsmIdxDeltaAction>,
    /// Updated schema if this commit altered schema (`None` preserves parent's schema/schema_ref).
    pub updated_schema: Option<Schema>,
    /// Optional updated outer manifest scalars (high-water marks, config, base_paths, etc.).
    pub next_max_fragment_id: Option<u32>,
    pub next_row_id: u64,
    pub next_max_allocated_field_id: Option<i32>,
    pub next_max_clustering_id: u32,
    pub transaction_file: Option<String>,
    /// Additional fragment-derived reader/writer feature flags required by newly written fragments.
    pub extra_reader_flags: u64,
    pub extra_writer_flags: u64,
}

/// Compute exact `(total_fragments, total_rows, visible_rows)` across a slice of fragments.
fn summarize_fragments(fragments: &[Fragment]) -> Result<(u64, Option<u64>, Option<u64>)> {
    let mut total_rows = 0u64;
    let mut total_rows_known = true;
    let mut visible_rows = 0u64;
    let mut visible_rows_known = true;

    for frag in fragments {
        match frag.physical_rows {
            Some(p) => {
                total_rows = total_rows.checked_add(p as u64).ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "total_rows overflowed u64")
                })?;
            }
            None => total_rows_known = false,
        }
        match fragment_visible_rows(frag)? {
            Some(v) => {
                visible_rows = visible_rows.checked_add(v).ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "visible_rows overflowed u64")
                })?;
            }
            None => visible_rows_known = false,
        }
    }

    Ok((
        fragments.len() as u64,
        total_rows_known.then_some(total_rows),
        visible_rows_known.then_some(visible_rows),
    ))
}

fn schema_encoded_size(schema: &Schema) -> usize {
    let fwm: FieldsWithMeta = schema.into();
    let snap = pb::LsmSchemaSnapshot {
        fields: fwm.fields.0,
        schema_metadata: schema
            .metadata
            .iter()
            .map(|(k, v)| (k.clone(), v.as_bytes().to_vec()))
            .collect(),
    };
    snap.encoded_len()
}

fn fragment_derived_feature_flags(fragments: &[Fragment]) -> (u64, u64) {
    let mut r = 0u64;
    let mut w = 0u64;
    for frag in fragments {
        if let Some(del) = &frag.deletion_file {
            r |= FLAG_DELETION_FILES;
            w |= FLAG_DELETION_FILES;
            if del.is_inline() {
                r |= FLAG_INLINE_DELETIONS;
                w |= FLAG_INLINE_DELETIONS;
            }
            if del.path.is_some() {
                r |= FLAG_DELETION_FILE_PATHS;
                w |= FLAG_DELETION_FILE_PATHS;
            }
        }
        if !frag.overlays.is_empty() {
            r |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
            w |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        }
        if frag.has_spilled_row_lineage() {
            r |= FLAG_SPILLED_ROW_LINEAGE;
            w |= FLAG_SPILLED_ROW_LINEAGE;
        }
    }
    (r, w)
}

/// Materialize a `frag.id`-sorted fragment list and index list into a clean LSM root
/// (`materialized_seq = version`, empty `frag_l0_tail` and `idx_l0_tail`).
#[allow(clippy::too_many_arguments)]
async fn materialize_clean_lsm_manifest(
    object_store: &ObjectStore,
    base_path: &Path,
    mut shell: Manifest,
    parent_version: Option<u64>,
    tx_uuid: String,
    sorted_fragments: &[Fragment],
    indices: &[IndexMetadata],
    recent_tx_index_ref: Option<pb::RelativeObjectRef>,
    config: &LsmConfig,
) -> Result<Manifest> {
    let contract = CoveringContract::of(&shell);
    let track_minor = tracks_index_minor_versions(&shell);

    let mut ordered_indices: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(indices.len());
    for idx in indices {
        let key = index_sort_key(&idx.name, &idx.uuid);
        let bytes = encode_index_metadata(idx, contract, track_minor)?;
        ordered_indices.push((key, bytes));
    }
    ordered_indices.sort_by(|a, b| a.0.cmp(&b.0));

    let (total_fragments, total_rows, visible_rows) = summarize_fragments(sorted_fragments)?;

    // Decide inline vs external schema.
    let schema_ref = if schema_encoded_size(&shell.schema) > config.inline_schema_bytes {
        Some(write_schema_snapshot(object_store, base_path, &shell.schema).await?)
    } else {
        None
    };

    // Check micro-table inline fast path (<= inline_micro_table_bytes, 0 _meta/ SSTs).
    let pb_frags: Vec<pb::DataFragment> = sorted_fragments
        .iter()
        .map(pb::DataFragment::from)
        .collect();
    let inline_bytes: usize = pb_frags.iter().map(Message::encoded_len).sum::<usize>()
        + ordered_indices
            .iter()
            .map(|(k, v)| k.len() + v.len())
            .sum::<usize>();

    let version = shell.version;
    let superblock = if inline_bytes <= config.inline_micro_table_bytes {
        let sb = pb::LsmSuperblock {
            frag_root: Some(pb::FragDomainRoot {
                materialized_seq: version,
                l1_runs: vec![],
                l2_packs: vec![],
                l2_leaves: vec![],
                l2_field_group_packs: vec![],
            }),
            idx_root: Some(pb::IdxDomainRoot {
                materialized_seq: version,
                l1_runs: vec![],
                l2_base: vec![],
            }),
            recent_tx_index_ref,
        };
        LsmSuperblockLocation::Inline(Box::new(pb::InlineLsmSuperblock {
            superblock: Some(sb),
            inline_fragments: pb_frags,
            inline_indices_pb: ordered_indices.into_iter().map(|(_, v)| v).collect(),
        }))
    } else {
        let (l2_packs, l2_leaves) = write_frag_base_packs_with_config(
            object_store,
            base_path,
            version,
            sorted_fragments,
            config.leaf_entries,
            config.sst_leaves,
            &config.two_dim,
        )
        .await?;
        let idx_l2_base = write_idx_base_ssts(
            object_store,
            base_path,
            version,
            &ordered_indices,
            config.leaf_entries,
            config.sst_leaves,
        )
        .await?;
        let sb = pb::LsmSuperblock {
            frag_root: Some(pb::FragDomainRoot {
                materialized_seq: version,
                l1_runs: vec![],
                l2_packs,
                l2_leaves,
                l2_field_group_packs: vec![],
            }),
            idx_root: Some(pb::IdxDomainRoot {
                materialized_seq: version,
                l1_runs: vec![],
                l2_base: idx_l2_base,
            }),
            recent_tx_index_ref,
        };
        let sb_ref = write_superblock(object_store, base_path, &sb).await?;
        LsmSuperblockLocation::External(sb_ref)
    };

    config.write_to_manifest_config(&mut shell.config);
    let (frag_r_flags, frag_w_flags) = fragment_derived_feature_flags(sorted_fragments);
    shell.reader_feature_flags |= FLAG_MANIFEST_LSM | frag_r_flags;
    shell.writer_feature_flags |= FLAG_MANIFEST_LSM | frag_w_flags;
    shell.fragments = std::sync::Arc::new(Vec::new());
    shell.index_section = None;
    shell.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
        format_version: MANIFEST_LSM_FORMAT_VERSION,
        parent_version,
        tx_uuid,
        total_fragments,
        total_rows,
        visible_rows,
        schema_ref,
        superblock,
        frag_l0_tail: vec![],
        idx_l0_tail: vec![],
    }));
    if let Some(lsm) = &shell.manifest_lsm {
        lsm.validate(shell.version, lsm.schema_ref.is_some())?;
    }
    Ok(shell)
}

/// Lossless in-place Cutover from a Flat `Manifest` (at version `v`) to a Metadata LSM
/// `Manifest` (at version `v + 1`, or `target_version`).
///
/// Preserves 100% of outer Manifest fields, feature flags, monotonic high-water marks,
/// canonical `frag.id` ascending order, and all `IndexMetadata` entries.
#[allow(clippy::too_many_arguments)]
pub async fn cutover_flat_to_lsm(
    object_store: &ObjectStore,
    base_path: &Path,
    flat_manifest: &Manifest,
    flat_indices: &[IndexMetadata],
    tx_uuid: String,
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
    // The flat reader can infer a missing watermark from the inventory.
    // Persist it before the inventory moves out of the manifest.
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
        Some(flat_manifest.version),
        tx_uuid,
        sorted_fragments,
        flat_indices,
        None,
        config,
    )
    .await
}

// Validate any inherited external superblock `base_id` against `Manifest.base_paths`.
// Fail closed if the base entry is missing. When present, localization rebinds
// untouched relative references explicitly to `Some(base_id)` while newly written
// objects under the clone root stay `None`.
fn validate_superblock_base_id(
    lsm: &ManifestLsmMetadata,
    base_paths: &HashMap<u32, crate::format::BasePath>,
) -> Result<Option<u32>> {
    let LsmSuperblockLocation::External(obj) = &lsm.superblock else {
        return Ok(None);
    };
    let Some(base_id) = obj.base_id else {
        return Ok(None);
    };
    if !base_paths.contains_key(&base_id) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Inherited superblock references unknown base_id {base_id}"),
        ));
    }
    Ok(Some(base_id))
}

fn rebind_obj_ref(obj: &mut pb::RelativeObjectRef, base_id: u32) {
    if obj.base_id.is_none() {
        obj.base_id = Some(base_id);
    }
}

fn rebind_frag_root(root: &mut pb::FragDomainRoot, base_id: u32) {
    for pack in &mut root.l2_packs {
        if let Some(obj) = pack.object.as_mut() {
            rebind_obj_ref(obj, base_id);
        }
    }
    for pack in &mut root.l2_field_group_packs {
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
}

fn rebind_idx_root(root: &mut pb::IdxDomainRoot, base_id: u32) {
    for sst in &mut root.l2_base {
        if let Some(obj) = sst.object.as_mut() {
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
}

/// Build the next incremental LSM Commit Pointer from `parent_manifest` + [`LsmCommitDelta`].
///
/// - Normal small commits (`<= config.inline_l0_bytes`) embed `L0InlineDelta` directly (0 SST writes).
/// - Giant commits spill 1 immutable delta SST (`_meta/sst/fd-...sst` / `id-...sst`).
/// - If pending `l0_tail` reaches `config.max_l0_entries`, performs a bounded `O(tail)` `L0 -> L1`
///   flush into a new Superblock so foreground reads stay strictly bounded.
pub async fn build_lsm_commit_manifest(
    object_store: &ObjectStore,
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

    let mut frag_count_delta: i128 = 0;
    let mut visible_delta: i128 = 0;
    let mut any_unknown_visible = parent_lsm.visible_rows.is_none();
    let mut total_rows_delta: i128 = 0;
    let mut any_unknown_total = parent_lsm.total_rows.is_none();

    for act in &delta.frag_actions {
        let was_present = act.prev_visible_rows.is_some()
            || act.prev_had_unknown_rows
            || act.prev_deletion_digest.is_some();
        let is_present = !matches!(
            act.action,
            Some(pb::lsm_frag_delta_action::Action::RemoveFragment(_))
        );
        match (was_present, is_present) {
            (false, true) => frag_count_delta += 1,
            (true, false) => frag_count_delta -= 1,
            _ => {}
        }
        let (vd, unk) = action_visible_rows_delta(act)?;
        if unk {
            any_unknown_visible = true;
        } else {
            visible_delta += i128::from(vd);
        }
        if let Some(pb::lsm_frag_delta_action::Action::UpsertFragment(pb_frag)) = &act.action {
            if pb_frag.physical_rows == 0 {
                any_unknown_total = true;
            } else if !was_present {
                total_rows_delta += i128::from(pb_frag.physical_rows);
            } else if act.prev_visible_rows.is_none()
                || act.prev_deletion_digest != act.new_deletion_digest
            {
                // A new mask changes visibility independently of physical rows.
                any_unknown_total = true;
            } else {
                total_rows_delta += i128::from(vd);
            }
        } else if matches!(
            act.action,
            Some(pb::lsm_frag_delta_action::Action::RemoveFragment(_))
        ) {
            if act.prev_deletion_digest.is_some() || act.prev_visible_rows.is_none() {
                any_unknown_total = true;
            } else {
                total_rows_delta -= i128::from(act.prev_visible_rows.unwrap_or(0));
            }
        }
    }

    let new_total_fragments = i128::from(parent_lsm.total_fragments)
        .checked_add(frag_count_delta)
        .and_then(|v| u64::try_from(v).ok())
        .ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "total_fragments underflow/overflow")
        })?;
    let new_visible_rows = if any_unknown_visible {
        None
    } else {
        let base_vis = i128::from(parent_lsm.visible_rows.unwrap_or(0));
        let sum = base_vis
            .checked_add(visible_delta)
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "visible_rows overflow"))?;
        if sum < 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("visible_rows became negative ({sum})"),
            ));
        }
        Some(sum as u64)
    };
    let new_total_rows = if any_unknown_total {
        None
    } else {
        let base_tot = i128::from(parent_lsm.total_rows.unwrap_or(0));
        let sum = base_tot
            .checked_add(total_rows_delta)
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "total_rows overflow"))?;
        u64::try_from(sum).ok()
    };

    let mut next_frag_l0 = parent_lsm.frag_l0_tail.clone();
    let mut next_idx_l0 = parent_lsm.idx_l0_tail.clone();

    if !delta.frag_actions.is_empty() {
        let (touched_field_ids, touches_row_spine) =
            summarize_actions_touched_fields(&delta.frag_actions);
        let inline_delta = pb::L0InlineDelta {
            frag_actions: delta.frag_actions.clone(),
            idx_actions: vec![],
        };
        let payload = if inline_delta.encoded_len() <= config.inline_l0_bytes {
            pb::l0_entry::Payload::InlineDelta(inline_delta)
        } else {
            let mut sorted_actions = delta.frag_actions.clone();
            sorted_actions.sort_by_key(|a| a.frag_id);
            let sst = write_frag_delta_sst_with_auth(
                object_store,
                base_path,
                delta.version,
                delta.version,
                &sorted_actions,
                config.leaf_entries,
                Some(reader.cache()),
                config.two_dim.authenticate_dict_independently,
            )
            .await?;
            pb::l0_entry::Payload::SpilledSst(sst)
        };
        next_frag_l0.push(pb::L0Entry {
            seq: delta.version,
            domain: LsmDomain::Frag.into(),
            tx_uuid: delta.tx_uuid.clone(),
            payload: Some(payload),
            touched_field_ids,
            touches_row_spine,
        });
    }

    if !delta.idx_actions.is_empty() {
        let inline_delta = pb::L0InlineDelta {
            frag_actions: vec![],
            idx_actions: delta.idx_actions.clone(),
        };
        let payload = if inline_delta.encoded_len() <= config.inline_l0_bytes {
            pb::l0_entry::Payload::InlineDelta(inline_delta)
        } else {
            let mut sorted = delta.idx_actions.clone();
            sorted.sort_by(|a, b| a.index_key.cmp(&b.index_key));
            let sst = write_idx_delta_sst(
                object_store,
                base_path,
                delta.version,
                delta.version,
                &sorted,
                config.leaf_entries,
            )
            .await?;
            pb::l0_entry::Payload::SpilledSst(sst)
        };
        next_idx_l0.push(pb::L0Entry {
            seq: delta.version,
            domain: LsmDomain::Idx.into(),
            tx_uuid: delta.tx_uuid.clone(),
            payload: Some(payload),
            touched_field_ids: Vec::new(),
            touches_row_spine: false,
        });
    }

    let (schema, schema_ref) = match delta.updated_schema {
        Some(new_schema) => {
            let sref = if schema_encoded_size(&new_schema) > config.inline_schema_bytes {
                let sref = write_schema_snapshot(object_store, base_path, &new_schema).await?;
                if let Ok(full_path) =
                    super::store::join_relative_path(base_path, &sref.relative_path)
                    && let Ok(hash) = <[u8; 32]>::try_from(sref.content_hash.as_slice())
                {
                    let key = reader.cache().object_key(object_store, &full_path);
                    reader
                        .cache()
                        .insert_schema(key, hash, Arc::new(new_schema.clone()));
                }
                Some(sref)
            } else {
                None
            };
            (new_schema, sref)
        }
        None => (
            parent_manifest.schema.clone(),
            parent_lsm.schema_ref.clone(),
        ),
    };

    let mut next_manifest = parent_manifest.clone();
    next_manifest.schema = schema;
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
    next_manifest.fragments = std::sync::Arc::new(Vec::new());
    next_manifest.index_section = None;

    next_manifest.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
        format_version: MANIFEST_LSM_FORMAT_VERSION,
        parent_version: Some(parent_manifest.version),
        tx_uuid: delta.tx_uuid.clone(),
        total_fragments: new_total_fragments,
        total_rows: new_total_rows,
        visible_rows: new_visible_rows,
        schema_ref,
        superblock: parent_lsm.superblock.clone(),
        frag_l0_tail: next_frag_l0,
        idx_l0_tail: next_idx_l0,
    }));

    // Foreground backpressure: if either L0 tail hit the hard ceiling, flush ONLY L0 -> L1 in O(tail).
    // Never trigger synchronous L1 merge or L2 compaction on the foreground commit path.
    let need_frag_flush = next_manifest
        .manifest_lsm
        .as_ref()
        .is_some_and(|l| l.frag_l0_tail.len() >= config.max_l0_entries);
    if need_frag_flush
        && let Some(plan) = plan_l0_flush_to_l1(
            object_store,
            base_path,
            reader,
            &next_manifest,
            LsmDomain::Frag,
            config,
        )
        .await?
    {
        let loaded_sb = reader.load_superblock(&next_manifest).await?;
        if let Some(flushed) = apply_compaction_in_place(
            object_store,
            base_path,
            &next_manifest,
            &loaded_sb,
            &plan,
            Some(reader.cache()),
        )
        .await?
        {
            next_manifest = flushed;
        }
    }

    let need_idx_flush = next_manifest
        .manifest_lsm
        .as_ref()
        .is_some_and(|l| l.idx_l0_tail.len() >= config.max_l0_entries);
    if need_idx_flush
        && let Some(plan) = plan_l0_flush_to_l1(
            object_store,
            base_path,
            reader,
            &next_manifest,
            LsmDomain::Idx,
            config,
        )
        .await?
    {
        let loaded_sb = reader.load_superblock(&next_manifest).await?;
        if let Some(flushed) = apply_compaction_in_place(
            object_store,
            base_path,
            &next_manifest,
            &loaded_sb,
            &plan,
            Some(reader.cache()),
        )
        .await?
        {
            next_manifest = flushed;
        }
    }

    Ok(next_manifest)
}

// A reset drops both L0 tails, including their unarchived retry receipts.
fn reset_receipts(manifest: &Manifest, uuid: &str, version: u64) -> Vec<(String, u64)> {
    let mut entries = vec![(uuid.to_owned(), version)];
    if let Some(lsm) = &manifest.manifest_lsm {
        entries.extend(
            lsm.frag_l0_tail
                .iter()
                .chain(&lsm.idx_l0_tail)
                .filter(|entry| !entry.tx_uuid.is_empty())
                .map(|entry| (entry.tx_uuid.clone(), entry.seq)),
        );
    }
    entries
}

/// Build an Overwrite base-reset LSM `Manifest` preserving monotonic high-water marks,
/// sticky flags, `table_uuid`, and `recent_tx_index_ref`.
#[allow(clippy::too_many_arguments)]
pub async fn build_lsm_overwrite_manifest(
    object_store: &ObjectStore,
    base_path: &Path,
    reader: &LsmManifestReader,
    current_manifest: Option<&Manifest>,
    new_schema: Schema,
    new_fragments: &[Fragment],
    tx_uuid: String,
    timestamp_nanos: u128,
    config: &LsmConfig,
) -> Result<Manifest> {
    let mut sorted_fragments = new_fragments.to_vec();
    sorted_fragments.sort_by_key(|f| f.id);

    let (shell, parent_version, tx_index_ref) = match current_manifest {
        Some(curr) => {
            let mut m = Manifest::new_from_previous(curr, new_schema, std::sync::Arc::new(vec![]));
            m.timestamp_nanos = curr.timestamp_nanos.max(timestamp_nanos);
            let max_new_fid = sorted_fragments.iter().map(|f| f.id as u32).max();
            m.max_fragment_id = curr.max_fragment_id.max(max_new_fid);
            let tx_ref = if curr.is_lsm() {
                let sb = reader.load_superblock(curr).await?;
                update_recent_tx_index(
                    object_store,
                    base_path,
                    reader,
                    curr,
                    &sb,
                    &reset_receipts(curr, &tx_uuid, m.version),
                    config,
                )
                .await?
            } else {
                None
            };
            (m, Some(curr.version), tx_ref)
        }
        None => {
            let mut m = Manifest::new(
                new_schema,
                std::sync::Arc::new(vec![]),
                Default::default(),
                HashMap::new(),
            );
            m.timestamp_nanos = timestamp_nanos;
            m.max_fragment_id = sorted_fragments.iter().map(|f| f.id as u32).max();
            (m, None, None)
        }
    };

    materialize_clean_lsm_manifest(
        object_store,
        base_path,
        shell,
        parent_version,
        tx_uuid,
        &sorted_fragments,
        &[],
        tx_index_ref,
        config,
    )
    .await
}

/// Build a Restore base-reset LSM `Manifest` targeting `target_manifest` (which may be either
/// a historical LSM snapshot OR a pre-Cutover Flat snapshot).
///
/// Enforces ALL 6 existing `restore_old_manifest` rejection rules:
/// 1. Rejects supplied `clustering_definitions` on `build_config`;
/// 2. Rejects unsupported target reader/writer feature flags;
/// 3. Rejects `table_uuid` mismatch;
/// 4. Rejects Restore when either current or target has MemWAL (`__lance_mem_wal`);
/// 5. Rejects Restore when `FLAG_NON_REUSABLE_FIELD_IDS` was activated after target;
/// 6. Rejects Restore when `FLAG_STABLE_ROW_IDS` was enabled after target;
///
/// Always materializes a fresh LSM root at `materialized_seq = current.version + 1` with empty
/// `l0_tail`, preserves all monotonic high-water marks (`max_fragment_id`, `next_row_id`,
/// `max_allocated_field_id`, `max_clustering_id`), preserves `table_uuid` and sticky feature flags,
/// carries forward `recent_tx_index_ref`, and NEVER downgrades an LSM table back to Flat.
#[allow(clippy::too_many_arguments)]
pub async fn build_lsm_restore_manifest(
    object_store: &ObjectStore,
    base_path: &Path,
    reader: &LsmManifestReader,
    current_manifest: &Manifest,
    target_manifest: &Manifest,
    target_indices: &[IndexMetadata],
    build_config: &ManifestBuildConfig,
    tx_uuid: String,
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
    shell.version = current_manifest.version + 1;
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

    let tx_index_ref = if current_manifest.is_lsm() {
        let curr_sb = reader.load_superblock(current_manifest).await?;
        update_recent_tx_index(
            object_store,
            base_path,
            reader,
            current_manifest,
            &curr_sb,
            &reset_receipts(current_manifest, &tx_uuid, shell.version),
            config,
        )
        .await?
    } else {
        None
    };

    materialize_clean_lsm_manifest(
        object_store,
        base_path,
        shell,
        Some(current_manifest.version),
        tx_uuid,
        &sorted_fragments,
        target_indices,
        tx_index_ref,
        config,
    )
    .await
}

/// Output of planning a single-domain Watermark Compaction (`frag` or `idx`).
#[derive(Debug, Clone)]
pub struct PlannedCompaction {
    pub domain: LsmDomain,
    pub from_seq: u64,
    pub to_seq: u64,
    pub expected_domain_root_hash: [u8; 32],
    pub expected_materialized_seq: u64,
    pub expected_l0_digest: [u8; 32],
    pub new_frag_root: Option<pb::FragDomainRoot>,
    pub new_idx_root: Option<pb::IdxDomainRoot>,
    pub new_tx_index_ref: Option<pb::RelativeObjectRef>,
    /// Staged `_meta/` paths written during planning (safe to delete ONLY if proven `NotPublished`).
    pub staged_paths: Vec<String>,
}

impl PlannedCompaction {
    /// Convert this plan into the durable [`Operation::CompactMetadata`] transaction operation.
    pub fn to_operation(&self) -> Operation {
        Operation::CompactMetadata {
            domain: self.domain,
            from_seq: self.from_seq,
            to_seq: self.to_seq,
            expected_domain_root_hash: self.expected_domain_root_hash,
            expected_materialized_seq: self.expected_materialized_seq,
            expected_l0_digest: self.expected_l0_digest,
        }
    }
}

// A compactor publishing a receipt index also depends on the shared parent index.
// If there was no index yet, another compactor may safely install identical contents.
// Domain-separate inherited superblocks so a plan prepared on a clone source can
// never be applied blindly against a shallow clone.
fn compaction_root_hash(
    domain: LsmDomain,
    sb: &pb::LsmSuperblock,
    sb_base_id: Option<u32>,
    staged: Option<&pb::RelativeObjectRef>,
) -> [u8; 32] {
    let root = compute_domain_root_hash(domain, sb);
    if sb_base_id.is_none() && staged.is_none() {
        return root;
    }
    let mut hasher = blake3::Hasher::new();
    if let Some(base_id) = sb_base_id {
        hasher.update(b"inherited_base:");
        hasher.update(&base_id.to_le_bytes());
    }
    hasher.update(&root);
    if let Some(staged) = staged {
        let parent = sb.recent_tx_index_ref.as_ref().unwrap_or(staged);
        hasher.update(&parent.content_hash);
    }
    *hasher.finalize().as_bytes()
}

/// Validate ALL THREE Compaction parent-state preconditions against `latest_manifest` and its
/// decoded `latest_sb`:
/// 1. The domain root and any shared receipt dependency still match.
/// 2. `latest_domain_materialized_seq == plan.expected_materialized_seq`
/// 3. `compute_l0_prefix_digest(latest_l0_tail[seq <= plan.to_seq]) == plan.expected_l0_digest`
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
    let actual_root_hash = compaction_root_hash(
        plan.domain,
        latest_sb,
        sb_base_id,
        plan.new_tx_index_ref.as_ref(),
    );
    if actual_root_hash != plan.expected_domain_root_hash {
        return false;
    }
    let (actual_mat_seq, tail) = match plan.domain {
        LsmDomain::Frag => (
            latest_sb
                .frag_root
                .as_ref()
                .map_or(0, |r| r.materialized_seq),
            &lsm.frag_l0_tail,
        ),
        LsmDomain::Idx => (
            latest_sb
                .idx_root
                .as_ref()
                .map_or(0, |r| r.materialized_seq),
            &lsm.idx_l0_tail,
        ),
    };
    if actual_mat_seq != plan.expected_materialized_seq
        || plan.from_seq != actual_mat_seq
        || plan.to_seq < plan.from_seq
    {
        return false;
    }
    // Removing the prefix without installing the matching replacement would
    // silently discard all consumed edits.
    let output_seq = match (&plan.domain, &plan.new_frag_root, &plan.new_idx_root) {
        (LsmDomain::Frag, Some(root), None) => root.materialized_seq,
        (LsmDomain::Idx, None, Some(root)) => root.materialized_seq,
        _ => return false,
    };
    let prefix = &tail[..tail.partition_point(|entry| entry.seq <= plan.to_seq)];
    output_seq == plan.to_seq
        && prefix.last().map_or(actual_mat_seq, |entry| entry.seq) == plan.to_seq
        && prefix.iter().any(|entry| !entry.tx_uuid.is_empty()) == plan.new_tx_index_ref.is_some()
        && compute_l0_prefix_digest(prefix) == plan.expected_l0_digest
}

/// Plan a pure `O(L0)` flush (`l0_tail -> 1 new L1 run`) for foreground backpressure.
async fn plan_l0_flush_to_l1(
    object_store: &ObjectStore,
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

/// Plan a single-domain Watermark Compaction (`LsmDomain::Frag` or `LsmDomain::Idx`).
///
/// - Partitions flushed L0/L1 deltas strictly along active L2 pack boundaries (no straddling!).
/// - Rewrites an L2 pack ONLY when overlapping L1 delta bytes / base pack bytes `>= config.l2_rewrite_ratio`.
/// - Leaves the other domain, all high-water marks, and outer `Manifest` scalars completely untouched.
/// - Returns `Ok(None)` if there is nothing to compact for `domain`.
pub async fn plan_domain_compaction(
    object_store: &ObjectStore,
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

// Experimental per-domain limits. The caller can explicitly drain to L2 without
// relying on another writer or a service. Keep that path available at the limit.
const MAX_PENDING_RUNS: usize = 8;

fn check_run_budget(runs: &[pb::L1Run], partitions_limit: usize, bytes_limit: u64) -> Result<()> {
    if runs.len() > MAX_PENDING_RUNS {
        return Err(Error::not_supported(format!(
            "Metadata maintenance required for {} pending runs, drain with compact_metadata (CompactionPolicy::FullDrain).",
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
            return Err(Error::not_supported(format!(
                "Metadata maintenance required, {} partitions or {bytes} bytes exceed budgets {partitions_limit}/{bytes_limit}. Drain with compact_metadata (CompactionPolicy::FullDrain).",
                i + 1
            )));
        }
    }
    Ok(())
}

async fn plan_domain_compaction_impl(
    object_store: &ObjectStore,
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

    if l0_flush_only && !config.two_dim.incremental_field_group_consolidation {
        let runs = match domain {
            LsmDomain::Frag => sb.frag_root.as_ref().map(|r| r.l1_runs.as_slice()),
            LsmDomain::Idx => sb.idx_root.as_ref().map(|r| r.l1_runs.as_slice()),
        }
        .unwrap_or_default();
        if runs.len() >= MAX_PENDING_RUNS {
            return Err(Error::not_supported(format!(
                "Metadata maintenance required for {domain:?} before another flush ({} pending runs). Drain with compact_metadata (CompactionPolicy::FullDrain).",
                runs.len()
            )));
        }
    }

    match domain {
        LsmDomain::Frag => {
            let mut root = sb.frag_root.clone().unwrap_or_default();
            if let Some(base_id) = inherited_base {
                rebind_frag_root(&mut root, base_id);
            }
            let has_l0 = !lsm.frag_l0_tail.is_empty();
            let trigger_runs = match config.compaction_policy {
                CompactionPolicy::FullDrain
                | CompactionPolicy::FullRewrite
                | CompactionPolicy::PartialFieldGroup => 1,
                _ => config
                    .prefix_consolidation_max_runs()
                    .unwrap_or(config.max_l1_runs),
            };
            let need_l1_merge = !l0_flush_only
                && (root.l1_runs.len() >= trigger_runs
                    || (config.compaction_policy == CompactionPolicy::FullRewrite
                        && !root.l2_field_group_packs.is_empty()));
            if !has_l0 && !need_l1_merge {
                return Ok(None);
            }

            let expected_materialized_seq = root.materialized_seq;
            let to_seq = lsm
                .frag_l0_tail
                .last()
                .map_or(expected_materialized_seq, |e| e.seq);
            let expected_l0_digest = compute_l0_prefix_digest(&lsm.frag_l0_tail);

            let mut staged_paths = Vec::new();
            let mut tx_entries: Vec<(String, u64)> = Vec::new();
            for entry in &lsm.frag_l0_tail {
                if !entry.tx_uuid.is_empty() {
                    tx_entries.push((entry.tx_uuid.clone(), entry.seq));
                }
            }

            let l0_futs: Vec<_> = lsm
                .frag_l0_tail
                .iter()
                .map(|entry| async move {
                    let acts = match &entry.payload {
                        Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                            delta.frag_actions.clone()
                        }
                        Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                            reader
                                .read_all_frag_delta_sst(snapshot_manifest, None, sst)
                                .await?
                        }
                        None => Vec::new(),
                    };
                    Ok::<Vec<pb::LsmFragDeltaAction>, Error>(acts)
                })
                .collect();
            let l0_batches: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(l0_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            let mut l0_actions = Vec::new();
            for batch in l0_batches {
                l0_actions.extend(batch);
            }

            // Materialize inline_fragments if micro-table outgrew inline threshold.
            let mut l2_packs = root.l2_packs.clone();
            let mut l2_leaves = root.l2_leaves.clone();
            let l2_field_group_packs = root.l2_field_group_packs.clone();
            if !loaded_sb.inline_fragments.is_empty() && l2_packs.is_empty() {
                let mut sorted_inline = loaded_sb.inline_fragments.clone();
                sorted_inline.sort_by_key(|f| f.id);
                let (new_packs, new_leaves) = write_frag_base_packs_with_config(
                    object_store,
                    base_path,
                    to_seq,
                    &sorted_inline,
                    config.leaf_entries,
                    config.sst_leaves,
                    &config.two_dim,
                )
                .await?;
                for p in &new_packs {
                    if let Some(o) = &p.object {
                        staged_paths.push(o.relative_path.clone());
                    }
                }
                l2_packs = new_packs;
                l2_leaves = new_leaves;
            }

            let mut l1_runs = root.l1_runs.clone();

            // Flush L0 -> 1 new partitioned L1 run aligned strictly to active L2 pack boundaries!
            if !l0_actions.is_empty() {
                let coalesced = coalesce_action_list(l0_actions)?;
                let min_seq = lsm.frag_l0_tail.first().map_or(to_seq, |e| e.seq);
                let partitions = write_partitioned_frag_l1(
                    object_store,
                    base_path,
                    min_seq,
                    to_seq,
                    &coalesced,
                    &l2_packs,
                    config.leaf_entries,
                    config.two_dim.authenticate_dict_independently,
                    &mut staged_paths,
                    Some(reader.cache()),
                )
                .await?;
                if !partitions.is_empty() {
                    l1_runs.push(pb::L1Run {
                        min_seq,
                        max_seq: to_seq,
                        partitions,
                    });
                }
            }

            // When 2D incremental consolidation is enabled and foreground L0->L1 flush reaches
            // MAX_PENDING_RUNS (e.g. adding 1,000 embedding groups before explicit compaction),
            // coalesce oldest L1 runs into 1 run so writes never stall while preserving L1 for compaction.
            if l0_flush_only
                && config.two_dim.incremental_field_group_consolidation
                && l1_runs.len() >= MAX_PENDING_RUNS
            {
                let mut min_seq = u64::MAX;
                let mut max_seq = 0u64;
                let mut all_parts = Vec::new();
                for run in &l1_runs {
                    min_seq = min_seq.min(run.min_seq);
                    max_seq = max_seq.max(run.max_seq);
                    for part in &run.partitions {
                        all_parts.push(part);
                    }
                }
                let part_futs: Vec<_> = all_parts
                    .into_iter()
                    .map(|part| {
                        // `root` has already been rebound with `rebind_frag_root`, so inherited
                        // objects carry explicit `Some(base_id)` while newly flushed local SSTs
                        // carry `None` (primary store).
                        reader.read_all_frag_delta_sst(snapshot_manifest, None, part)
                    })
                    .collect();
                let batches: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(part_futs)
                    .buffered(LSM_READ_CONCURRENCY)
                    .try_collect()
                    .await?;
                let mut merged = Vec::new();
                for b in batches {
                    merged.extend(b);
                }
                let coalesced = coalesce_action_list(merged)?;
                let partitions = write_partitioned_frag_l1(
                    object_store,
                    base_path,
                    min_seq,
                    max_seq,
                    &coalesced,
                    &l2_packs,
                    config.leaf_entries,
                    config.two_dim.authenticate_dict_independently,
                    &mut staged_paths,
                    Some(reader.cache()),
                )
                .await?;
                l1_runs = if partitions.is_empty() {
                    vec![]
                } else {
                    vec![pb::L1Run {
                        min_seq,
                        max_seq,
                        partitions,
                    }]
                };
            }

            let (new_l2_packs, new_l2_leaves, new_l2_fg_packs, new_l1_runs) = if l0_flush_only {
                (l2_packs, l2_leaves, l2_field_group_packs, l1_runs)
            } else if config.compaction_policy == CompactionPolicy::PartialFieldGroup {
                // Partial field-group consolidation: consolidate the oldest half of pending L1 runs
                // (or all if <= 1) into supplemental `_meta/sst/fg-*.sst` packs WITHOUT touching
                // `l2_packs` (`RowSpine` + earlier groups)!
                let take_runs = if l1_runs.len() > 1 {
                    (l1_runs.len() / 2).max(1)
                } else {
                    l1_runs.len()
                };
                let trailing_runs = l1_runs.split_off(take_runs);
                let (p, l, fg, mut rem) = selective_l2_frag_compaction(
                    object_store,
                    base_path,
                    reader,
                    snapshot_manifest,
                    None,
                    to_seq,
                    l2_packs,
                    l2_leaves,
                    l2_field_group_packs,
                    l1_runs,
                    config,
                    &mut staged_paths,
                    true, // partial_fg_only
                )
                .await?;
                rem.extend(trailing_runs);
                (p, l, fg, rem)
            } else {
                // Pure L1 maintenance can merge a contiguous prefix without changing
                // precedence. A forced drain always processes the complete suffix.
                let prefix_only = !has_l0 && config.prefix_consolidation_max_runs().is_some();
                let newer = if prefix_only {
                    let newer = l1_runs.split_off(2);
                    check_run_budget(&l1_runs, 32, 4 << 20)?;
                    newer
                } else {
                    vec![]
                };
                let merge_threshold = if config.is_full_drain() {
                    1
                } else {
                    config
                        .prefix_consolidation_max_runs()
                        .unwrap_or(config.max_l1_runs)
                };
                if prefix_only || l1_runs.len() >= merge_threshold {
                    let mut min_seq = u64::MAX;
                    let mut max_seq = 0u64;
                    let mut all_parts = Vec::new();
                    for run in &l1_runs {
                        min_seq = min_seq.min(run.min_seq);
                        max_seq = max_seq.max(run.max_seq);
                        for part in &run.partitions {
                            all_parts.push(part);
                        }
                    }
                    let prefix_budget = prefix_only.then(|| AtomicUsize::new(32 << 20));
                    let part_futs: Vec<_> = all_parts
                        .into_iter()
                        .map(|part| {
                            reader.read_all_frag_delta_sst_with_budget(
                                snapshot_manifest,
                                None,
                                part,
                                prefix_budget.as_ref(),
                            )
                        })
                        .collect();
                    let mut pending = stream::iter(part_futs).buffered(if prefix_only {
                        1
                    } else {
                        LSM_READ_CONCURRENCY
                    });
                    let mut merged_actions = Vec::new();
                    while let Some(batch) = pending.try_next().await? {
                        merged_actions.extend(batch);
                    }
                    drop(pending);
                    let coalesced = coalesce_action_list(merged_actions)?;
                    let partitions = write_partitioned_frag_l1(
                        object_store,
                        base_path,
                        min_seq,
                        max_seq,
                        &coalesced,
                        &l2_packs,
                        config.leaf_entries,
                        config.two_dim.authenticate_dict_independently,
                        &mut staged_paths,
                        Some(reader.cache()),
                    )
                    .await?;
                    l1_runs = if partitions.is_empty() {
                        vec![]
                    } else {
                        vec![pb::L1Run {
                            min_seq,
                            max_seq,
                            partitions,
                        }]
                    };
                }

                if prefix_only {
                    l1_runs.extend(newer);
                    (l2_packs, l2_leaves, l2_field_group_packs, l1_runs)
                } else {
                    selective_l2_frag_compaction(
                        object_store,
                        base_path,
                        reader,
                        snapshot_manifest,
                        None,
                        to_seq,
                        l2_packs,
                        l2_leaves,
                        l2_field_group_packs,
                        l1_runs,
                        config,
                        &mut staged_paths,
                        false,
                    )
                    .await?
                }
            };

            check_run_budget(&new_l1_runs, 256, 64 << 20)?;
            let new_tx_index_ref = update_recent_tx_index(
                object_store,
                base_path,
                reader,
                snapshot_manifest,
                &loaded_sb,
                &tx_entries,
                config,
            )
            .await?;
            if let Some(r) = &new_tx_index_ref {
                staged_paths.push(r.relative_path.clone());
            }

            let new_frag_root = pb::FragDomainRoot {
                materialized_seq: to_seq,
                l1_runs: new_l1_runs,
                l2_packs: new_l2_packs,
                l2_leaves: new_l2_leaves,
                l2_field_group_packs: new_l2_fg_packs,
            };

            Ok(Some(PlannedCompaction {
                domain: LsmDomain::Frag,
                from_seq: expected_materialized_seq,
                to_seq,
                expected_domain_root_hash: compaction_root_hash(
                    domain,
                    sb,
                    inherited_base,
                    new_tx_index_ref.as_ref(),
                ),
                expected_materialized_seq,
                expected_l0_digest,
                new_frag_root: Some(new_frag_root),
                new_idx_root: None,
                new_tx_index_ref,
                staged_paths,
            }))
        }
        LsmDomain::Idx => {
            let mut root = sb.idx_root.clone().unwrap_or_default();
            if let Some(base_id) = inherited_base {
                rebind_idx_root(&mut root, base_id);
            }
            let has_l0 = !lsm.idx_l0_tail.is_empty();
            let idx_trigger = if config.compaction_policy == CompactionPolicy::FullDrain {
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
                .idx_l0_tail
                .last()
                .map_or(expected_materialized_seq, |e| e.seq);
            let expected_l0_digest = compute_l0_prefix_digest(&lsm.idx_l0_tail);

            let mut staged_paths = Vec::new();
            let mut tx_entries: Vec<(String, u64)> = Vec::new();
            for entry in &lsm.idx_l0_tail {
                if !entry.tx_uuid.is_empty() {
                    tx_entries.push((entry.tx_uuid.clone(), entry.seq));
                }
            }

            let need_inline_materialize =
                !loaded_sb.inline_indices_pb.is_empty() && root.l2_base.is_empty();
            let incremental_l1_only = has_l0
                && !need_inline_materialize
                && config.compaction_policy != CompactionPolicy::FullDrain
                && (l0_flush_only || root.l1_runs.len() + 1 < config.max_l1_runs);

            let (new_l1_runs, new_l2) = if incremental_l1_only {
                let mut by_key: BTreeMap<Vec<u8>, pb::LsmIdxDeltaAction> = BTreeMap::new();
                for entry in &lsm.idx_l0_tail {
                    match &entry.payload {
                        Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                            for act in &delta.idx_actions {
                                by_key.insert(act.index_key.clone(), act.clone());
                            }
                        }
                        Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                            let acts = reader
                                .read_all_idx_delta_sst(snapshot_manifest, None, sst)
                                .await?;
                            for act in acts {
                                by_key.insert(act.index_key.clone(), act);
                            }
                        }
                        None => {}
                    }
                }
                let mut l1_runs = root.l1_runs.clone();
                if !by_key.is_empty() {
                    let coalesced: Vec<pb::LsmIdxDeltaAction> = by_key.into_values().collect();
                    let min_seq = lsm.idx_l0_tail.first().map_or(to_seq, |e| e.seq);
                    let sst_ref = write_idx_delta_sst(
                        object_store,
                        base_path,
                        min_seq,
                        to_seq,
                        &coalesced,
                        config.leaf_entries,
                    )
                    .await?;
                    if let Some(o) = &sst_ref.object {
                        staged_paths.push(o.relative_path.clone());
                    }
                    l1_runs.push(pb::L1Run {
                        min_seq,
                        max_seq: to_seq,
                        partitions: vec![sst_ref],
                    });
                }
                (l1_runs, root.l2_base.clone())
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

                let new_l2 = write_idx_base_ssts(
                    object_store,
                    base_path,
                    to_seq,
                    &ordered,
                    config.leaf_entries,
                    config.sst_leaves,
                )
                .await?;
                for s in &new_l2 {
                    if let Some(o) = &s.object {
                        staged_paths.push(o.relative_path.clone());
                    }
                }
                (vec![], new_l2)
            };

            check_run_budget(&new_l1_runs, 256, 64 << 20)?;
            let new_tx_index_ref = update_recent_tx_index(
                object_store,
                base_path,
                reader,
                snapshot_manifest,
                &loaded_sb,
                &tx_entries,
                config,
            )
            .await?;
            if let Some(r) = &new_tx_index_ref {
                staged_paths.push(r.relative_path.clone());
            }

            let new_idx_root = pb::IdxDomainRoot {
                materialized_seq: to_seq,
                l1_runs: new_l1_runs,
                l2_base: new_l2,
            };

            Ok(Some(PlannedCompaction {
                domain: LsmDomain::Idx,
                from_seq: expected_materialized_seq,
                to_seq,
                expected_domain_root_hash: compaction_root_hash(
                    domain,
                    sb,
                    inherited_base,
                    new_tx_index_ref.as_ref(),
                ),
                expected_materialized_seq,
                expected_l0_digest,
                new_frag_root: None,
                new_idx_root: Some(new_idx_root),
                new_tx_index_ref,
                staged_paths,
            }))
        }
    }
}

/// Partition coalesced fragment delta actions strictly along active L2 pack boundaries so no
/// L1 delta SST ever straddles two L2 base packs.
#[allow(clippy::too_many_arguments)]
async fn write_partitioned_frag_l1(
    object_store: &ObjectStore,
    base_path: &Path,
    min_seq: u64,
    max_seq: u64,
    coalesced: &[pb::LsmFragDeltaAction],
    l2_packs: &[pb::LsmSstPackRef],
    leaf_entries: usize,
    include_suffix_hash: bool,
    staged_paths: &mut Vec<String>,
    cache: Option<&super::sst::SstCache>,
) -> Result<Vec<pb::SstRef>> {
    if coalesced.is_empty() {
        return Ok(Vec::new());
    }
    // Bucket index: 2*i = gap before pack[i], 2*i+1 = pack[i], 2*M = gap after last pack.
    let mut buckets: BTreeMap<usize, Vec<pb::LsmFragDeltaAction>> = BTreeMap::new();
    for act in coalesced {
        let fid = act.frag_id;
        let pos = l2_packs.partition_point(|p| p.max_frag_id < fid);
        let bucket_id = if pos < l2_packs.len() && fid >= l2_packs[pos].min_frag_id {
            pos * 2 + 1
        } else {
            pos * 2
        };
        buckets.entry(bucket_id).or_default().push(act.clone());
    }

    let bucket_list: Vec<Vec<pb::LsmFragDeltaAction>> = buckets
        .into_values()
        .map(|mut acts| {
            acts.sort_by_key(|a| a.frag_id);
            acts
        })
        .collect();
    let part_futs: Vec<_> = bucket_list
        .into_iter()
        .map(|acts| async move {
            write_frag_delta_sst_with_auth(
                object_store,
                base_path,
                min_seq,
                max_seq,
                &acts,
                leaf_entries,
                cache,
                include_suffix_hash,
            )
            .await
        })
        .collect();
    let partitions: Vec<pb::SstRef> = stream::iter(part_futs).buffered(8).try_collect().await?;
    for sst in &partitions {
        if let Some(o) = &sst.object {
            staged_paths.push(o.relative_path.clone());
        }
    }
    Ok(partitions)
}

#[allow(clippy::too_many_arguments, clippy::type_complexity)]
async fn selective_l2_frag_compaction(
    object_store: &ObjectStore,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    sb_base_id: Option<u32>,
    seq: u64,
    l2_packs: Vec<pb::LsmSstPackRef>,
    l2_leaves: Vec<pb::LsmFlatLeafPtr>,
    mut l2_field_group_packs: Vec<pb::LsmSstPackRef>,
    l1_runs: Vec<pb::L1Run>,
    config: &LsmConfig,
    staged_paths: &mut Vec<String>,
    partial_fg_only: bool,
) -> Result<(
    Vec<pb::LsmSstPackRef>,
    Vec<pb::LsmFlatLeafPtr>,
    Vec<pb::LsmSstPackRef>,
    Vec<pb::L1Run>,
)> {
    let force_full_rewrite = config.compaction_policy == CompactionPolicy::FullRewrite;
    if l1_runs.is_empty() && !(force_full_rewrite && !l2_field_group_packs.is_empty()) {
        return Ok((l2_packs, l2_leaves, l2_field_group_packs, l1_runs));
    }

    let mut overlap_bytes = vec![0u64; l2_packs.len()];
    let mut overlap_parts: Vec<Vec<&pb::SstRef>> = vec![Vec::new(); l2_packs.len()];
    let mut gaps = BTreeMap::<usize, (u64, Vec<&pb::SstRef>)>::new();
    for part in l1_runs.iter().flat_map(|run| &run.partitions) {
        let pos = l2_packs.partition_point(|p| p.max_frag_id < part.min_frag_id);
        if let Some(pack) = l2_packs.get(pos)
            && part.max_frag_id >= pack.min_frag_id
        {
            if part.min_frag_id < pack.min_frag_id || part.max_frag_id > pack.max_frag_id {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "L1 partition crosses an L2 pack boundary",
                ));
            }
            let object = part
                .object
                .as_ref()
                .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "Missing L1 partition"))?;
            overlap_bytes[pos] = overlap_bytes[pos]
                .checked_add(object.file_size_bytes)
                .ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "L1 overlap size overflow")
                })?;
            overlap_parts[pos].push(part);
        } else {
            let (entries, parts) = gaps.entry(pos).or_default();
            *entries = entries
                .checked_add(part.num_entries)
                .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "L1 gap size overflow"))?;
            parts.push(part);
        }
    }

    let mut leaves_by_pack: Vec<Vec<pb::LsmFlatLeafPtr>> = vec![Vec::new(); l2_packs.len()];
    for leaf in l2_leaves {
        leaves_by_pack[leaf.pack_idx as usize].push(leaf);
    }

    let mut consumed_part_paths: HashMap<String, bool> = HashMap::new();
    let mut rewrite_mask = vec![false; l2_packs.len()];

    // Step A: Incremental Field-Group Consolidation!
    // When all overlapping L1 partitions for `l2_packs[i]` are pure additive column-scoped patches
    // (`touches_row_spine == false`, `removed_paths` empty, `replaced_field_ids` empty), pack ONLY
    // those new field groups into a supplemental `_meta/sst/fg-*.sst` pack WITHOUT rewriting `l2_packs[i]`!
    let allow_incremental_fg =
        config.two_dim.incremental_field_group_consolidation && !force_full_rewrite;
    for (i, pack) in l2_packs.iter().enumerate() {
        if overlap_parts[i].is_empty() {
            if force_full_rewrite
                && l2_field_group_packs
                    .iter()
                    .any(|fg| fg.min_frag_id <= pack.max_frag_id && fg.max_frag_id >= pack.min_frag_id)
            {
                rewrite_mask[i] = true;
            }
            continue;
        }
        let all_pure_col_parts = allow_incremental_fg
            && overlap_parts[i]
                .iter()
                .all(|p| !p.touches_row_spine && !p.touched_field_ids.is_empty());

        if all_pure_col_parts {
            let delta_futs: Vec<_> = overlap_parts[i]
                .iter()
                .map(|part| reader.read_all_frag_delta_sst(snapshot_manifest, sb_base_id, part))
                .collect();
            let delta_batches: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(delta_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            let mut all_acts = Vec::new();
            for b in delta_batches {
                all_acts.extend(b);
            }
            let coalesced = coalesce_action_list(all_acts)?;
            let is_pure_additive = coalesced.iter().all(|act| {
                matches!(
                    &act.action,
                    Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(p))
                        if !p.has_deletion_update
                            && p.removed_paths.is_empty()
                            && p.replaced_field_ids.is_empty()
                )
            });
            if is_pure_additive {
                let mut entries_by_frag: Vec<(u64, Vec<crate::format::DataFile>)> =
                    Vec::with_capacity(coalesced.len());
                for act in coalesced {
                    if let Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(p)) = act.action {
                        let dfs = p
                            .added_files
                            .into_iter()
                            .map(crate::format::DataFile::try_from)
                            .collect::<Result<Vec<_>>>()?;
                        if !dfs.is_empty() {
                            entries_by_frag.push((act.frag_id, dfs));
                        }
                    }
                }
                let tile_bounds: Vec<(u64, u64)> = leaves_by_pack[i]
                    .iter()
                    .map(|l| (l.min_frag_id, l.max_frag_id))
                    .collect();
                if let Some(fg_pack) = write_supplemental_field_group_pack(
                    object_store,
                    base_path,
                    seq,
                    pack.min_frag_id,
                    pack.max_frag_id,
                    &tile_bounds,
                    &entries_by_frag,
                    &config.two_dim,
                )
                .await?
                {
                    if let Some(o) = &fg_pack.object {
                        staged_paths.push(o.relative_path.clone());
                    }
                    l2_field_group_packs.push(fg_pack);
                }
                for part in &overlap_parts[i] {
                    if let Some(o) = &part.object {
                        consumed_part_paths.insert(o.relative_path.clone(), true);
                    }
                }
                continue;
            }
        }

        if !partial_fg_only {
            let base_bytes = pack.object.as_ref().map_or(1, |o| o.file_size_bytes).max(1);
            rewrite_mask[i] = force_full_rewrite
                || config.is_full_drain()
                || (overlap_bytes[i] as f64) / (base_bytes as f64) >= config.l2_rewrite_ratio;
        }
    }

    if partial_fg_only {
        gaps.clear();
    } else {
        gaps.retain(|_, (entries, _)| {
            l2_packs.is_empty() || config.is_full_drain() || *entries >= config.leaf_entries as u64
        });
    }

    if gaps.is_empty() && !rewrite_mask.iter().any(|&v| v) {
        let mut flat_leaves = Vec::new();
        for ls in leaves_by_pack {
            flat_leaves.extend(ls);
        }
        let mut remaining_l1 = Vec::new();
        for mut run in l1_runs {
            run.partitions.retain(|p| {
                p.object
                    .as_ref()
                    .is_none_or(|o| !consumed_part_paths.contains_key(&o.relative_path))
            });
            if !run.partitions.is_empty() {
                remaining_l1.push(run);
            }
        }
        return Ok((l2_packs, flat_leaves, l2_field_group_packs, remaining_l1));
    }

    let mut folded_fg_pack_indices: HashSet<usize> = HashSet::new();
    let mut rewrite_jobs: Vec<(
        usize,
        &pb::LsmSstPackRef,
        &[pb::LsmFlatLeafPtr],
        Vec<&pb::LsmSstPackRef>,
        Vec<&pb::SstRef>,
    )> = Vec::new();
    for (i, pack) in l2_packs.iter().enumerate() {
        if !rewrite_mask[i] {
            continue;
        }
        let mut parts = Vec::new();
        for part in &overlap_parts[i] {
            if let Some(o) = &part.object {
                consumed_part_paths.insert(o.relative_path.clone(), true);
            }
            parts.push(*part);
        }
        let mut fg_for_pack = Vec::new();
        for (fg_idx, fg_pack) in l2_field_group_packs.iter().enumerate() {
            if fg_pack.min_frag_id <= pack.max_frag_id && fg_pack.max_frag_id >= pack.min_frag_id {
                folded_fg_pack_indices.insert(fg_idx);
                fg_for_pack.push(fg_pack);
            }
        }
        rewrite_jobs.push((i, pack, leaves_by_pack[i].as_slice(), fg_for_pack, parts));
    }

    let job_futs: Vec<_> = rewrite_jobs
        .into_iter()
        .map(|(i, pack, pack_leaves, fg_packs_for_i, parts)| async move {
            let leaf_refs: Vec<&pb::LsmFlatLeafPtr> = pack_leaves.iter().collect();
            let base_fut =
                reader.read_all_frag_base_pack(snapshot_manifest, sb_base_id, pack, &leaf_refs);
            let delta_futs: Vec<_> = parts
                .into_iter()
                .map(|part| reader.read_all_frag_delta_sst(snapshot_manifest, sb_base_id, part))
                .collect();
            let deltas_fut = stream::iter(delta_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect::<Vec<_>>();
            let (mut base_frags, delta_batches) = tokio::try_join!(base_fut, deltas_fut)?;

            // Fold any supplemental field-group packs belonging to this base pack before applying deltas.
            if !fg_packs_for_i.is_empty() {
                let owned_fg: Vec<pb::LsmSstPackRef> =
                    fg_packs_for_i.into_iter().cloned().collect();
                let mut by_id_tmp: HashMap<u64, Fragment> =
                    base_frags.into_iter().map(|f| (f.id, f)).collect();
                for fg_pack in &owned_fg {
                    let rows = reader
                        .read_all_supplemental_fg_pack(snapshot_manifest, sb_base_id, fg_pack)
                        .await?;
                    for (fid, df) in rows {
                        if let Some(frag) = by_id_tmp.get_mut(&fid)
                            && !frag.files.iter().any(|e| e.path == df.path)
                        {
                            if let Some(pos) = frag.files.iter().position(|e| e.fields == df.fields)
                            {
                                frag.files[pos] = df;
                            } else {
                                frag.files.push(df);
                            }
                        }
                    }
                }
                base_frags = by_id_tmp.into_values().collect();
            }

            let mut by_id: HashMap<u64, Fragment> =
                base_frags.into_iter().map(|f| (f.id, f)).collect();
            for batch in delta_batches {
                for act in batch {
                    let fid = act.frag_id;
                    let prev = by_id.remove(&fid);
                    if let Some(next) = apply_frag_action_to_state(prev, act)? {
                        by_id.insert(fid, next);
                    }
                }
            }
            let mut sorted: Vec<Fragment> = by_id.into_values().collect();
            sorted.sort_by_key(|f| f.id);
            let (rebuilt_packs, rebuilt_leaves) = write_frag_base_packs_with_config(
                object_store,
                base_path,
                seq,
                &sorted,
                config.leaf_entries,
                config.sst_leaves,
                &config.two_dim,
            )
            .await?;
            drop(sorted);
            Ok::<(usize, Vec<pb::LsmSstPackRef>, Vec<pb::LsmFlatLeafPtr>), Error>((
                i,
                rebuilt_packs,
                rebuilt_leaves,
            ))
        })
        .collect();
    let rebuilt_by_idx: Vec<(usize, Vec<pb::LsmSstPackRef>, Vec<pb::LsmFlatLeafPtr>)> =
        stream::iter(job_futs).buffered(2).try_collect().await?;

    let mut rebuilt_map: HashMap<usize, (Vec<pb::LsmSstPackRef>, Vec<pb::LsmFlatLeafPtr>)> =
        rebuilt_by_idx
            .into_iter()
            .map(|(i, ps, ls)| (i, (ps, ls)))
            .collect();

    let mut assembled: Vec<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>)> =
        Vec::with_capacity(l2_packs.len() + 2);
    for (i, pack) in l2_packs.into_iter().enumerate() {
        if let Some((r_packs, r_leaves)) = rebuilt_map.remove(&i) {
            let mut by_sub: Vec<Vec<pb::LsmFlatLeafPtr>> = vec![Vec::new(); r_packs.len()];
            for l in r_leaves {
                by_sub[l.pack_idx as usize].push(l);
            }
            for (p, ls) in r_packs.into_iter().zip(by_sub) {
                if let Some(o) = &p.object {
                    staged_paths.push(o.relative_path.clone());
                }
                assembled.push((p, ls));
            }
        } else {
            let ls = std::mem::take(&mut leaves_by_pack[i]);
            assembled.push((pack, ls));
        }
    }

    for (_, tail_parts) in gaps.into_values() {
        for part in &tail_parts {
            if let Some(o) = &part.object {
                consumed_part_paths.insert(o.relative_path.clone(), true);
            }
        }
        let tail_futs: Vec<_> = tail_parts
            .into_iter()
            .map(|part| reader.read_all_frag_delta_sst(snapshot_manifest, sb_base_id, part))
            .collect();
        let tail_batches: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(tail_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;
        let mut by_id: HashMap<u64, Fragment> = HashMap::new();
        for batch in tail_batches {
            for act in batch {
                let fid = act.frag_id;
                let prev = by_id.remove(&fid);
                if let Some(next) = apply_frag_action_to_state(prev, act)? {
                    by_id.insert(fid, next);
                }
            }
        }
        let mut sorted: Vec<Fragment> = by_id.into_values().collect();
        sorted.sort_by_key(|f| f.id);
        let (tail_packs, tail_leaves) = write_frag_base_packs_with_config(
            object_store,
            base_path,
            seq,
            &sorted,
            config.leaf_entries,
            config.sst_leaves,
            &config.two_dim,
        )
        .await?;
        let mut by_sub: Vec<Vec<pb::LsmFlatLeafPtr>> = vec![Vec::new(); tail_packs.len()];
        for l in tail_leaves {
            by_sub[l.pack_idx as usize].push(l);
        }
        for (p, ls) in tail_packs.into_iter().zip(by_sub) {
            if let Some(o) = &p.object {
                staged_paths.push(o.relative_path.clone());
            }
            assembled.push((p, ls));
        }
    }

    assembled.sort_by_key(|(p, _)| p.min_frag_id);
    let mut new_packs = Vec::with_capacity(assembled.len());
    let mut new_leaves = Vec::new();
    for (new_idx, (pack, mut ls)) in assembled.into_iter().enumerate() {
        let pack_idx_u32 = u32::try_from(new_idx)
            .map_err(|_| Error::internal("L2 pack_idx exceeded u32::MAX".to_string()))?;
        for l in &mut ls {
            l.pack_idx = pack_idx_u32;
        }
        new_packs.push(pack);
        new_leaves.extend(ls);
    }
    recompute_global_leaf_prefix_sums(&mut new_leaves)?;

    let remaining_fg_packs: Vec<pb::LsmSstPackRef> = l2_field_group_packs
        .into_iter()
        .enumerate()
        .filter(|(idx, _)| !folded_fg_pack_indices.contains(idx))
        .map(|(_, p)| p)
        .collect();

    let mut remaining_l1 = Vec::new();
    for mut run in l1_runs {
        run.partitions.retain(|p| {
            p.object
                .as_ref()
                .is_none_or(|o| !consumed_part_paths.contains_key(&o.relative_path))
        });
        if !run.partitions.is_empty() {
            remaining_l1.push(run);
        }
    }

    Ok((new_packs, new_leaves, remaining_fg_packs, remaining_l1))
}

/// Apply a [`PlannedCompaction`] to the latest Commit Pointer after re-validating ALL THREE
/// parent-state preconditions.
pub async fn build_compacted_manifest(
    object_store: &ObjectStore,
    base_path: &Path,
    latest_manifest: &Manifest,
    latest_sb: &LoadedSuperblock,
    plan: &PlannedCompaction,
    tx_uuid: String,
    timestamp_nanos: u128,
) -> Result<Option<Manifest>> {
    let Some(mut updated) = apply_compaction_in_place(
        object_store,
        base_path,
        latest_manifest,
        latest_sb,
        plan,
        None,
    )
    .await?
    else {
        return Ok(None);
    };
    updated.version = latest_manifest.version + 1;
    updated.timestamp_nanos = latest_manifest.timestamp_nanos.max(timestamp_nanos);
    if let Some(lsm) = &mut updated.manifest_lsm {
        lsm.parent_version = Some(latest_manifest.version);
        lsm.tx_uuid = tx_uuid;
    }
    Ok(Some(updated))
}

async fn apply_compaction_in_place(
    object_store: &ObjectStore,
    base_path: &Path,
    latest_manifest: &Manifest,
    latest_sb: &LoadedSuperblock,
    plan: &PlannedCompaction,
    cache: Option<&super::sst::SstCache>,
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
                new_sb.frag_root = Some(frag_root.clone());
            }
            if let (Some(base_id), Some(idx_root)) = (inherited_base, new_sb.idx_root.as_mut()) {
                rebind_idx_root(idx_root, base_id);
            }
        }
        LsmDomain::Idx => {
            if let Some(idx_root) = &plan.new_idx_root {
                new_sb.idx_root = Some(idx_root.clone());
            }
            if let (Some(base_id), Some(frag_root)) = (inherited_base, new_sb.frag_root.as_mut()) {
                rebind_frag_root(frag_root, base_id);
            }
        }
    }
    if let Some(tx_ref) = &plan.new_tx_index_ref {
        new_sb.recent_tx_index_ref = Some(tx_ref.clone());
    } else if let (Some(base_id), Some(tx_ref)) =
        (inherited_base, new_sb.recent_tx_index_ref.as_mut())
    {
        rebind_obj_ref(tx_ref, base_id);
    }

    let mut next_lsm = latest_lsm.clone();
    // Inline base records live outside the encoded superblock. Retain the
    // untouched domain until its own flush has moved those records to packs.
    match &mut next_lsm.superblock {
        LsmSuperblockLocation::Inline(inline)
            if match plan.domain {
                LsmDomain::Frag => !inline.inline_indices_pb.is_empty(),
                LsmDomain::Idx => !inline.inline_fragments.is_empty(),
            } =>
        {
            inline.superblock = Some(new_sb);
            match plan.domain {
                LsmDomain::Frag => inline.inline_fragments.clear(),
                LsmDomain::Idx => inline.inline_indices_pb.clear(),
            }
        }
        _ => {
            next_lsm.superblock = LsmSuperblockLocation::External({
                let sb_ref = write_superblock(object_store, base_path, &new_sb).await?;
                if let Some(cache) = cache
                    && let Ok(full_path) =
                        super::store::join_relative_path(base_path, &sb_ref.relative_path)
                    && let Ok(hash) = <[u8; 32]>::try_from(sb_ref.content_hash.as_slice())
                {
                    let key = cache.object_key(object_store, &full_path);
                    cache.insert_superblock(key, hash, Arc::new(new_sb));
                }
                sb_ref
            });
        }
    }
    match plan.domain {
        LsmDomain::Frag => {
            next_lsm.frag_l0_tail.retain(|e| e.seq > plan.to_seq);
        }
        LsmDomain::Idx => {
            next_lsm.idx_l0_tail.retain(|e| e.seq > plan.to_seq);
        }
    }

    let mut next_manifest = latest_manifest.clone();
    next_manifest.manifest_lsm = Some(next_lsm);
    Ok(Some(next_manifest))
}

/// Update the immutable lazy-loaded `LsmRecentTxIndex` with newly compacted `(tx_uuid, version)` pairs.
async fn update_recent_tx_index(
    object_store: &ObjectStore,
    base_path: &Path,
    reader: &LsmManifestReader,
    manifest: &Manifest,
    loaded_sb: &LoadedSuperblock,
    new_entries: &[(String, u64)],
    config: &LsmConfig,
) -> Result<Option<pb::RelativeObjectRef>> {
    if new_entries.is_empty() {
        // The latest superblock already owns the shared index. L1-only maintenance
        // must neither claim it as staged nor replace a sibling's newer index.
        return Ok(None);
    }
    let mut existing = reader
        .load_recent_tx_index(manifest, loaded_sb)
        .await?
        .unwrap_or(pb::LsmRecentTxIndex {
            min_covered_version: u64::MAX,
            max_covered_version: 0,
            entries: vec![],
        });

    let mut by_uuid: HashMap<String, u64> = existing
        .entries
        .into_iter()
        .map(|e| (e.tx_uuid, e.version))
        .collect();
    for (uuid, ver) in new_entries {
        by_uuid.insert(uuid.clone(), *ver);
        existing.min_covered_version = existing.min_covered_version.min(*ver);
        existing.max_covered_version = existing.max_covered_version.max(*ver);
    }

    let mut pairs: Vec<(u64, String)> = by_uuid.into_iter().map(|(u, v)| (v, u)).collect();
    pairs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    if pairs.len() > config.recent_tx_window {
        let drop_count = pairs.len() - config.recent_tx_window;
        pairs.drain(0..drop_count);
        if let Some((min_v, _)) = pairs.first() {
            existing.min_covered_version = *min_v;
        }
    }
    if existing.min_covered_version == u64::MAX {
        existing.min_covered_version = pairs.first().map_or(0, |(v, _)| *v);
    }
    let index = pb::LsmRecentTxIndex {
        min_covered_version: existing.min_covered_version,
        max_covered_version: existing.max_covered_version,
        entries: pairs
            .into_iter()
            .map(|(version, tx_uuid)| pb::LsmRecentTxEntry { tx_uuid, version })
            .collect(),
    };
    let obj_ref = write_recent_tx_index(object_store, base_path, &index).await?;
    if let Ok(full_path) = super::store::join_relative_path(base_path, &obj_ref.relative_path)
        && let Ok(hash) = <[u8; 32]>::try_from(obj_ref.content_hash.as_slice())
    {
        let key = reader.cache().object_key(object_store, &full_path);
        reader
            .cache()
            .insert_recent_tx_index(key, hash, Arc::new(index));
    }
    Ok(Some(obj_ref))
}

/// Result of checking whether a transaction UUID already committed across `(initial_read_version, latest]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TxIdempotencyCheck {
    /// Transaction already committed at `version` (safe to return immediately).
    AlreadyCommitted { version: u64 },
    /// Every version in `(initial_read_version, latest]` was verified and did NOT contain `tx_uuid`.
    NotCommitted,
    /// At least one intervening version was GC'd and falls outside `recent_tx_index` coverage;
    /// callers MUST return `Error::CommitStatusUnknown` and NEVER double-commit.
    GapAmbiguous { missing_version: u64 },
}

/// Exact lost-ACK idempotency check spanning `Superblock.recent_tx_index_ref`, `latest`'s L0 tail,
/// and intervening Commit Pointers from `(initial_read_version, latest_manifest.version]`.
pub async fn check_tx_idempotency(
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    base_path: &Path,
    reader: &LsmManifestReader,
    latest_manifest: &Manifest,
    initial_read_version: u64,
    tx_uuid: &str,
) -> Result<TxIdempotencyCheck> {
    if let Some(lsm) = &latest_manifest.manifest_lsm {
        if lsm.tx_uuid == tx_uuid {
            return Ok(TxIdempotencyCheck::AlreadyCommitted {
                version: latest_manifest.version,
            });
        }
        for e in lsm.frag_l0_tail.iter().chain(lsm.idx_l0_tail.iter()) {
            if e.tx_uuid == tx_uuid {
                return Ok(TxIdempotencyCheck::AlreadyCommitted { version: e.seq });
            }
        }
        let loaded_sb = reader.load_superblock(latest_manifest).await?;
        let tx_index = reader
            .load_recent_tx_index(latest_manifest, &loaded_sb)
            .await?;
        if let Some(idx) = &tx_index
            && let Some(found) = idx.entries.iter().find(|e| e.tx_uuid == tx_uuid)
        {
            return Ok(TxIdempotencyCheck::AlreadyCommitted {
                version: found.version,
            });
        }

        let covered_versions: HashSet<u64> = tx_index
            .as_ref()
            .map(|idx| idx.entries.iter().map(|e| e.version).collect())
            .unwrap_or_default();
        let mut v = initial_read_version.saturating_add(1);
        while v < latest_manifest.version {
            if covered_versions.contains(&v) {
                v += 1;
                continue;
            }
            match commit_handler
                .resolve_version_location(base_path, v, object_store.inner.as_ref())
                .await
            {
                Ok(loc) => match read_manifest(object_store, &loc.path, loc.size).await {
                    Ok(m) => {
                        if m.manifest_lsm
                            .as_ref()
                            .is_some_and(|m_lsm| m_lsm.tx_uuid == tx_uuid)
                        {
                            return Ok(TxIdempotencyCheck::AlreadyCommitted { version: v });
                        }
                    }
                    Err(e) if e.is_not_found() => {
                        return Ok(TxIdempotencyCheck::GapAmbiguous { missing_version: v });
                    }
                    Err(e) => return Err(e),
                },
                Err(e) if e.is_not_found() => {
                    return Ok(TxIdempotencyCheck::GapAmbiguous { missing_version: v });
                }
                Err(e) => return Err(e),
            }
            v += 1;
        }
        return Ok(TxIdempotencyCheck::NotCommitted);
    }
    Ok(TxIdempotencyCheck::NotCommitted)
}
