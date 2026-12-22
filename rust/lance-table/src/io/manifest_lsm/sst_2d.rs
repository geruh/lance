// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Two-Dimensional Metadata Projection SSTable writer & reader (Candidates A–E).
//!
//! Layout of each immutable 2D `_meta/sst/fb2d-{uuid}.sst` (v3, group-major):
//! ```text
//! [ spine_tile_0 .. spine_tile_{T-1}   : Arrow IPC Zstd (frag_spine_leaf_schema)        ]
//! [ group_0_tile_0 .. group_0_tile_{T-1}: Arrow IPC Zstd (frag_field_group_block_schema)]
//! [ group_1_tile_0 .. group_1_tile_{T-1}: Arrow IPC Zstd (frag_field_group_block_schema)]
//! ...
//! [ dict : Zstd(pb::LsmLayoutDict)       (authenticated by independent pack.dict_hash)  ]
//! [ dir  : Zstd(pb::LsmLeafDirectory)    (authenticated by independent pack.dir_hash)   ]
//! [ 48-byte LSST trailer (format_ver = 3)                                               ]
//! ```
//!
//! Supplemental consolidated field-group packs (`_meta/sst/fg-{uuid}.sst`, v3 with
//! `is_supplemental_group_pack = true`, `spine_length = 0`) carry ONLY newly added/consolidated
//! field-group blocks so `+1` or `+64` column additions never rewrite unchanged `RowSpine` or
//! previously consolidated field-group packs.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use object_store::path::Path;
use prost::Message;
use rayon::prelude::*;
use uuid::Uuid;

use crate::format::{DataFile, Fragment, pb};

use super::arrow_leaf::{
    decode_ipc_leaf_stream, decode_ipc_leaf_stream_projected, encode_frag_columnar_leaf_ipc,
    encode_frag_field_group_block_ipc, encode_frag_spine_leaf_ipc, lookup_field_group_batch_by_id,
    lookup_frag_base_batch_by_offset, lookup_frag_columnar_batch_by_id,
    lookup_frag_columnar_batch_by_offset, lookup_frag_spine_batch_by_id,
    lookup_frag_spine_batch_by_offset, materialize_frag_columnar_batch,
    materialize_frag_field_group_batch, materialize_frag_spine_batch, validate_frag_base_leaf,
};
use super::codec::{LayoutDictBuilder, LayoutDictResolver, fragment_visible_rows};
use super::sst::{
    DEFAULT_SST_CACHE_BYTES, SST_FORMAT_VERSION_2D, SST_FORMAT_VERSION_COLUMNAR_IPC, SST_MAGIC,
    SstCache, checked_span, decode_layout_dict_block, dict_key, fetch_verified_pack_leaf,
    leaf_key, lookup_pack_ids, read_whole_frag_base_pack, recompute_global_leaf_prefix_sums,
    verify_content_hash, write_frag_base_packs, zstd_compress,
};

/// Candidate layout mode for Two-Dimensional Metadata Projection (Candidates A–E).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FieldProjectionMode {
    /// Candidate A: Hardened Arrow IPC LSM baseline (SST v2, monolithic `files: List<Struct>`).
    #[default]
    Monolithic,
    /// Candidate B: Single Arrow IPC stream per leaf with separate top-level `fg_k: List<Struct>`
    /// columns decoded via `FileDecoder::with_projection`.
    ArrowColumnarProjection,
    /// Candidate C: Authoritative RowSpine + pack-wide field-group blocks (`tiles = 1` per group)
    /// + independent `dict_hash` + column-scoped deltas.
    PackWideFieldGroups,
    /// Candidate D: Authoritative RowSpine + 2D `(frag_tile x field_group)` blocks packed
    /// group-major (`[Spine tiles][G0 tiles][G1 tiles]...`) + independent `dict_hash` +
    /// column-scoped deltas (no narrow-table collapse or adaptive group binning).
    Tiled2D,
    /// Candidate E: Unified adaptive 2D layout:
    /// - Collapses to monolithic when distinct groups <= `adaptive_inline_file_threshold` (default 4)
    /// - Isolates Group 0 & adaptively packs remaining groups to `target_group_block_bytes`
    /// - Group-major 2D packing with range coalescing (`coalesce_gap_bytes`)
    /// - Shared pack `LsmLayoutDict` authenticated via independent 32B BLAKE3 `dict_hash`
    /// - Column-scoped deltas + incremental supplemental field-group packs (`_meta/sst/fg-*.sst`)
    Adaptive2D,
}

impl FieldProjectionMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Monolithic => "monolithic",
            Self::ArrowColumnarProjection => "arrow_columnar",
            Self::PackWideFieldGroups => "pack_wide_groups",
            Self::Tiled2D => "tiled_2d",
            Self::Adaptive2D => "adaptive_2d",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "monolithic" => Some(Self::Monolithic),
            "arrow_columnar" => Some(Self::ArrowColumnarProjection),
            "pack_wide_groups" => Some(Self::PackWideFieldGroups),
            "tiled_2d" => Some(Self::Tiled2D),
            "adaptive_2d" => Some(Self::Adaptive2D),
            _ => None,
        }
    }
}

/// Experimental 2D layout & ablation knobs embedded in `LsmConfig`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwoDimLayoutConfig {
    pub mode: FieldProjectionMode,
    /// Collapse to single monolithic block when distinct canonical groups <= threshold (Adaptive2D).
    /// Default: `4`. Set `0` to disable adaptive collapse (ablation).
    pub adaptive_inline_file_threshold: usize,
    /// Target uncompressed DataFile bytes per adaptive field-group block (Adaptive2D).
    /// Default: `16 * 1024` (16 KiB). Set `0` to force 1 canonical group per block (ablation).
    pub target_group_block_bytes: usize,
    /// Fixed canonical groups per block for Candidate C / D / B (`0` = 1 group per block).
    pub fixed_groups_per_block: usize,
    /// Emit column-scoped `PatchDataFiles` deltas on `Merge`/`DataReplacement` & skip disjoint deltas.
    pub use_column_scoped_deltas: bool,
    /// Authenticate pack `LsmLayoutDict` via independent 32B BLAKE3 `dict_hash` (0 whole-pack validation).
    pub authenticate_dict_independently: bool,
    /// Coalesce adjacent/nearby pack Range GETs separated by <= this many bytes (default `4096`; `0` = off).
    pub coalesce_gap_bytes: u64,
    /// Consolidate column-scoped deltas into immutable supplemental `_meta/sst/fg-*.sst` packs
    /// without rewriting RowSpine or untouched earlier field-group packs.
    pub incremental_field_group_consolidation: bool,
}

impl Default for TwoDimLayoutConfig {
    fn default() -> Self {
        Self::for_mode(FieldProjectionMode::Monolithic)
    }
}

impl TwoDimLayoutConfig {
    /// Construct canonical defaults for one of Candidates A–E.
    pub fn for_mode(mode: FieldProjectionMode) -> Self {
        match mode {
            FieldProjectionMode::Monolithic => Self {
                mode,
                adaptive_inline_file_threshold: 0,
                target_group_block_bytes: 0,
                fixed_groups_per_block: 0,
                use_column_scoped_deltas: false,
                authenticate_dict_independently: false,
                coalesce_gap_bytes: 0,
                incremental_field_group_consolidation: false,
            },
            FieldProjectionMode::ArrowColumnarProjection => Self {
                mode,
                adaptive_inline_file_threshold: 0,
                target_group_block_bytes: 0,
                fixed_groups_per_block: 0,
                use_column_scoped_deltas: false,
                authenticate_dict_independently: true,
                coalesce_gap_bytes: 4 * 1024,
                incremental_field_group_consolidation: false,
            },
            FieldProjectionMode::PackWideFieldGroups => Self {
                mode,
                adaptive_inline_file_threshold: 0,
                target_group_block_bytes: 0,
                fixed_groups_per_block: 1,
                use_column_scoped_deltas: true,
                authenticate_dict_independently: true,
                coalesce_gap_bytes: 4 * 1024,
                incremental_field_group_consolidation: true,
            },
            FieldProjectionMode::Tiled2D => Self {
                mode,
                adaptive_inline_file_threshold: 0,
                target_group_block_bytes: 0,
                fixed_groups_per_block: 1,
                use_column_scoped_deltas: true,
                authenticate_dict_independently: true,
                coalesce_gap_bytes: 4 * 1024,
                incremental_field_group_consolidation: true,
            },
            FieldProjectionMode::Adaptive2D => Self {
                mode,
                adaptive_inline_file_threshold: 4,
                target_group_block_bytes: 64 * 1024,
                fixed_groups_per_block: 0,
                use_column_scoped_deltas: true,
                authenticate_dict_independently: true,
                coalesce_gap_bytes: 4 * 1024,
                incremental_field_group_consolidation: true,
            },
        }
    }
}

/// Canonical field-group assignment plan for one SST pack.
struct CanonicalGroupPlan {
    /// Maps each `DataFile`'s canonical anchor (`fields.iter().min()`) to its `group_id`.
    anchor_to_group: HashMap<i32, usize>,
    /// Sorted unique union of all `DataFile.fields` stored in each group.
    group_covered_fields: Vec<Vec<i32>>,
}

pub(crate) fn canonical_file_anchor(file: &DataFile) -> i32 {
    file.fields.iter().copied().min().unwrap_or(0)
}

/// Returns `None` when `Adaptive2D` collapses a narrow table (`distinct_anchors <= threshold`)
/// into the monolithic combined v2 leaf format for 0% overhead.
fn build_canonical_group_plan(
    frags: &[Fragment],
    cfg: &TwoDimLayoutConfig,
) -> Option<CanonicalGroupPlan> {
    let mut anchor_stats: BTreeMap<i32, (usize, HashSet<i32>)> = BTreeMap::new();
    for f in frags {
        for df in &f.files {
            let anchor = canonical_file_anchor(df);
            let entry = anchor_stats.entry(anchor).or_default();
            entry.0 += 1;
            entry.1.extend(df.fields.iter().copied());
        }
    }
    if cfg.mode == FieldProjectionMode::Adaptive2D
        && anchor_stats.len() <= cfg.adaptive_inline_file_threshold
    {
        return None;
    }

    let anchors: Vec<(i32, usize, HashSet<i32>)> = anchor_stats
        .into_iter()
        .map(|(a, (cnt, fset))| (a, cnt, fset))
        .collect();
    if anchors.is_empty() {
        return Some(CanonicalGroupPlan {
            anchor_to_group: HashMap::new(),
            group_covered_fields: Vec::new(),
        });
    }

    let mut anchor_to_group = HashMap::with_capacity(anchors.len());
    let mut group_covered_fields: Vec<Vec<i32>> = Vec::new();

    match cfg.mode {
        FieldProjectionMode::Adaptive2D => {
            // Isolate Group 0 (lowest anchor, e.g., initial `(id, image, label)` files) in its own
            // dedicated block so hot base projections never co-fetch unrelated embedding groups.
            let mut iter = anchors.into_iter();
            if let Some((a0, _cnt0, fset0)) = iter.next() {
                anchor_to_group.insert(a0, 0);
                let mut fields: Vec<i32> = fset0.into_iter().collect();
                fields.sort_unstable();
                group_covered_fields.push(fields);
            }
            const EST_BYTES_PER_DATA_FILE: usize = 64;
            let target = cfg.target_group_block_bytes;
            let mut cur_bytes = 0usize;
            let mut cur_fields: HashSet<i32> = HashSet::new();
            let mut cur_anchors: Vec<i32> = Vec::new();

            for (anchor, cnt, fset) in iter {
                let est = cnt.saturating_mul(EST_BYTES_PER_DATA_FILE).max(64);
                if target == 0 {
                    let gid = group_covered_fields.len();
                    anchor_to_group.insert(anchor, gid);
                    let mut fields: Vec<i32> = fset.into_iter().collect();
                    fields.sort_unstable();
                    group_covered_fields.push(fields);
                } else {
                    if !cur_anchors.is_empty() && cur_bytes + est > target {
                        let gid = group_covered_fields.len();
                        for a in cur_anchors.drain(..) {
                            anchor_to_group.insert(a, gid);
                        }
                        let mut fields: Vec<i32> = cur_fields.drain().collect();
                        fields.sort_unstable();
                        group_covered_fields.push(fields);
                        cur_bytes = 0;
                    }
                    cur_anchors.push(anchor);
                    cur_fields.extend(fset);
                    cur_bytes += est;
                }
            }
            if !cur_anchors.is_empty() {
                let gid = group_covered_fields.len();
                for a in cur_anchors {
                    anchor_to_group.insert(a, gid);
                }
                let mut fields: Vec<i32> = cur_fields.into_iter().collect();
                fields.sort_unstable();
                group_covered_fields.push(fields);
            }
        }
        FieldProjectionMode::PackWideFieldGroups
        | FieldProjectionMode::Tiled2D
        | FieldProjectionMode::ArrowColumnarProjection
        | FieldProjectionMode::Monolithic => {
            let per_bin = cfg.fixed_groups_per_block.max(1);
            for chunk in anchors.chunks(per_bin) {
                let gid = group_covered_fields.len();
                let mut fields_set = HashSet::new();
                for (anchor, _, fset) in chunk {
                    anchor_to_group.insert(*anchor, gid);
                    fields_set.extend(fset.iter().copied());
                }
                let mut fields: Vec<i32> = fields_set.into_iter().collect();
                fields.sort_unstable();
                group_covered_fields.push(fields);
            }
        }
    }

    Some(CanonicalGroupPlan {
        anchor_to_group,
        group_covered_fields,
    })
}

/// Write `frag.id`-sorted fragments into 1+ immutable L2 packs using `two_dim` layout mode.
#[allow(clippy::too_many_arguments)]
pub async fn write_frag_base_packs_with_config(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    sorted_fragments: &[Fragment],
    leaf_entries: usize,
    sst_leaves: usize,
    two_dim: &TwoDimLayoutConfig,
) -> Result<(Vec<pb::LsmSstPackRef>, Vec<pb::LsmFlatLeafPtr>)> {
    if sorted_fragments.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    if two_dim.mode == FieldProjectionMode::Monolithic {
        return write_frag_base_packs(
            object_store,
            base_path,
            seq,
            sorted_fragments,
            leaf_entries,
            sst_leaves,
        )
        .await;
    }

    let leaf_cap = leaf_entries.max(1);
    let sst_cap = leaf_cap.saturating_mul(sst_leaves.max(1));

    let futs: Vec<_> = sorted_fragments
        .chunks(sst_cap)
        .enumerate()
        .map(|(pack_idx, sst_chunk)| async move {
            let Some(plan) = build_canonical_group_plan(sst_chunk, two_dim) else {
                // Adaptive2D narrow-table collapse -> identical to v2 monolithic (0% overhead!).
                let (mut ps, mut ls) = write_frag_base_packs(
                    object_store,
                    base_path,
                    seq,
                    sst_chunk,
                    leaf_cap,
                    sst_leaves,
                )
                .await?;
                let pack_idx_u32 = u32::try_from(pack_idx)
                    .map_err(|_| Error::internal("L2 pack_idx exceeded u32::MAX".to_string()))?;
                for l in &mut ls {
                    l.pack_idx = pack_idx_u32;
                }
                return Ok::<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>), Error>((
                    ps.remove(0),
                    ls,
                ));
            };

            match two_dim.mode {
                FieldProjectionMode::ArrowColumnarProjection => {
                    write_one_columnar_pack(
                        object_store,
                        base_path,
                        seq,
                        pack_idx,
                        sst_chunk,
                        leaf_cap,
                        &plan,
                        two_dim.authenticate_dict_independently,
                    )
                    .await
                }
                FieldProjectionMode::PackWideFieldGroups
                | FieldProjectionMode::Tiled2D
                | FieldProjectionMode::Adaptive2D => {
                    let pack_wide = two_dim.mode == FieldProjectionMode::PackWideFieldGroups;
                    write_one_2d_pack(
                        object_store,
                        base_path,
                        seq,
                        pack_idx,
                        sst_chunk,
                        if pack_wide { sst_chunk.len().max(1) } else { leaf_cap },
                        &plan,
                        two_dim.authenticate_dict_independently,
                    )
                    .await
                }
                FieldProjectionMode::Monolithic => unreachable!(),
            }
        })
        .collect();

    let results: Vec<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>)> =
        stream::iter(futs).buffered(8).try_collect().await?;

    let mut packs = Vec::with_capacity(results.len());
    let mut leaves = Vec::new();
    for (pack, pack_leaves) in results {
        packs.push(pack);
        leaves.extend(pack_leaves);
    }
    recompute_global_leaf_prefix_sums(&mut leaves)?;
    Ok((packs, leaves))
}

#[allow(clippy::too_many_arguments)]
async fn write_one_2d_pack(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    pack_idx: usize,
    sst_chunk: &[Fragment],
    tile_cap: usize,
    plan: &CanonicalGroupPlan,
    auth_dict_independently: bool,
) -> Result<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>)> {
    let mut dict_builder = LayoutDictBuilder::default();
    let tile_chunks: Vec<&[Fragment]> = sst_chunk.chunks(tile_cap.max(1)).collect();
    let num_tiles = tile_chunks.len();
    let num_groups = plan.group_covered_fields.len();

    let mut spine_meta = Vec::with_capacity(num_tiles);
    let mut pack_vis_prefix = 0u64;
    let mut pack_has_unknown = false;

    for tile in &tile_chunks {
        let mut min_fid = u64::MAX;
        let mut max_fid = 0u64;
        let mut tile_vis = 0u64;
        let mut tile_unknown = false;
        for frag in *tile {
            min_fid = min_fid.min(frag.id);
            max_fid = max_fid.max(frag.id);
            match fragment_visible_rows(frag)? {
                Some(v) => {
                    tile_vis = tile_vis.checked_add(v).ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Tile visible_rows overflowed")
                    })?;
                }
                None => {
                    tile_unknown = true;
                    pack_has_unknown = true;
                }
            }
            for df in &frag.files {
                dict_builder.intern_data_file(df)?;
            }
        }
        spine_meta.push((min_fid, max_fid, tile.len() as u32, tile_vis, tile_unknown));
        if !pack_has_unknown {
            pack_vis_prefix = pack_vis_prefix.checked_add(tile_vis).ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "Pack visible_rows overflowed")
            })?;
        }
    }

    // Encode all spine tiles in parallel.
    let spine_pages: Vec<Vec<u8>> = if num_tiles > 1 {
        tile_chunks
            .par_iter()
            .map(|chunk| encode_frag_spine_leaf_ipc(chunk))
            .collect::<Result<Vec<_>>>()?
    } else {
        tile_chunks
            .iter()
            .map(|chunk| encode_frag_spine_leaf_ipc(chunk))
            .collect::<Result<Vec<_>>>()?
    };

    // Partition files per (group_id, tile_idx) — canonical 1 group per DataFile, zero duplicates!
    let mut group_tile_entries: Vec<Vec<Vec<(u64, &DataFile)>>> =
        vec![vec![Vec::new(); num_tiles]; num_groups];
    for (t_idx, tile) in tile_chunks.iter().enumerate() {
        for frag in *tile {
            for df in &frag.files {
                let anchor = canonical_file_anchor(df);
                if let Some(&gid) = plan.anchor_to_group.get(&anchor) {
                    group_tile_entries[gid][t_idx].push((frag.id, df));
                }
            }
        }
    }

    // Encode all (group, tile) field-group blocks in parallel.
    let encoded_groups: Vec<Vec<(u32, Vec<u8>)>> = group_tile_entries
        .par_iter()
        .map(|tiles_for_g| {
            tiles_for_g
                .iter()
                .map(|entries| {
                    let bytes = encode_frag_field_group_block_ipc(entries, &dict_builder)?;
                    Ok((entries.len() as u32, bytes))
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;

    // Assemble group-major buffer: [Spine tiles][Group 0 tiles][Group 1 tiles]...[dict][dir][trailer]
    let mut buf = Vec::with_capacity(
        spine_pages.iter().map(Vec::len).sum::<usize>()
            + encoded_groups
                .iter()
                .flat_map(|g| g.iter().map(|(_, b)| b.len()))
                .sum::<usize>()
            + 4096,
    );
    let mut dir_entries = Vec::new();
    let mut flat_leaves = Vec::with_capacity(num_tiles);
    let pack_idx_u32 = u32::try_from(pack_idx)
        .map_err(|_| Error::internal("L2 pack_idx exceeded u32::MAX".to_string()))?;

    let spine_offset = 0u64;
    for (t_idx, (ipc_page, (min_fid, max_fid, num_entries, tile_vis, tile_unknown))) in
        spine_pages.iter().zip(spine_meta).enumerate()
    {
        let offset = buf.len() as u64;
        let length = u32::try_from(ipc_page.len())
            .map_err(|_| Error::internal("Spine leaf exceeded u32::MAX".to_string()))?;
        let hash = blake3::hash(ipc_page).as_bytes().to_vec();
        buf.extend_from_slice(ipc_page);

        dir_entries.push(pb::LsmLeafDirEntry {
            leaf_idx: dir_entries.len() as u32,
            offset,
            length,
            content_hash: hash.clone(),
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            min_key: Vec::new(),
            max_key: Vec::new(),
            num_entries,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: if tile_unknown { 0 } else { tile_vis },
            visible_rows_delta: 0,
            has_unknown_visible_rows: tile_unknown,
        });
        flat_leaves.push(pb::LsmFlatLeafPtr {
            pack_idx: pack_idx_u32,
            offset,
            length,
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            num_entries,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: if tile_unknown { 0 } else { tile_vis },
            has_unknown_visible_rows: tile_unknown,
            content_hash: hash,
        });
        let _ = t_idx;
    }
    let spine_length = u32::try_from(buf.len() as u64 - spine_offset)
        .map_err(|_| Error::internal("Spine section exceeded u32::MAX".to_string()))?;

    let mut field_groups = Vec::with_capacity(num_groups);
    for (g_idx, group_tiles) in encoded_groups.into_iter().enumerate() {
        let group_offset = buf.len() as u64;
        let mut tiles = Vec::with_capacity(group_tiles.len());
        for (num_rows, bytes) in group_tiles {
            let offset = buf.len() as u64;
            let length = u32::try_from(bytes.len())
                .map_err(|_| Error::internal("Field-group block exceeded u32::MAX".to_string()))?;
            let content_hash = if length > 0 {
                let h = blake3::hash(&bytes).as_bytes().to_vec();
                buf.extend_from_slice(&bytes);
                // Field-group tile offsets/hashes live directly in `pack_ref.field_groups[g].tiles`,
                // so avoid duplicating them in the pack's trailing `LsmLeafDirectory`.
                h
            } else {
                Vec::new()
            };
            tiles.push(pb::LsmBlockPtr {
                offset,
                length,
                num_rows,
                content_hash,
            });
        }
        let group_length = u32::try_from(buf.len() as u64 - group_offset)
            .map_err(|_| Error::internal("Field-group section exceeded u32::MAX".to_string()))?;
        field_groups.push(pb::LsmFieldGroupDesc {
            group_id: g_idx as u32,
            covered_field_ids: plan.group_covered_fields[g_idx].clone(),
            group_offset,
            group_length,
            tiles,
        });
    }

    let layout_dict = dict_builder.finish();
    let dict_offset = buf.len() as u64;
    let (dict_len, dict_hash) = if layout_dict.shapes.is_empty() {
        (0u32, Vec::new())
    } else {
        let compressed_dict = zstd_compress(&layout_dict.encode_to_vec())?;
        let hash = if auth_dict_independently {
            blake3::hash(&compressed_dict).as_bytes().to_vec()
        } else {
            Vec::new()
        };
        let len = u32::try_from(compressed_dict.len())
            .map_err(|_| Error::internal("Compressed dict exceeded u32::MAX".to_string()))?;
        buf.extend_from_slice(&compressed_dict);
        (len, hash)
    };

    let dir_offset = buf.len() as u64;
    let num_leaves = dir_entries.len() as u32;
    let compressed_dir = zstd_compress(
        &pb::LsmLeafDirectory {
            entries: dir_entries,
        }
        .encode_to_vec(),
    )?;
    let dir_hash = if auth_dict_independently {
        blake3::hash(&compressed_dir).as_bytes().to_vec()
    } else {
        Vec::new()
    };
    let dir_len = u32::try_from(compressed_dir.len())
        .map_err(|_| Error::internal("Compressed dir exceeded u32::MAX".to_string()))?;
    buf.extend_from_slice(&compressed_dir);

    let filter_offset = buf.len() as u64;
    let filter_len = 0u32;
    buf.extend_from_slice(&dict_offset.to_le_bytes());
    buf.extend_from_slice(&dict_len.to_le_bytes());
    buf.extend_from_slice(&dir_offset.to_le_bytes());
    buf.extend_from_slice(&dir_len.to_le_bytes());
    buf.extend_from_slice(&filter_offset.to_le_bytes());
    buf.extend_from_slice(&filter_len.to_le_bytes());
    buf.extend_from_slice(&num_leaves.to_le_bytes());
    buf.extend_from_slice(&SST_FORMAT_VERSION_2D.to_le_bytes());
    buf.extend_from_slice(&SST_MAGIC);

    let file_size_bytes = buf.len() as u64;
    let content_hash = blake3::hash(&buf).as_bytes().to_vec();
    let rel_path = format!("_meta/sst/fb2d-{}.sst", Uuid::new_v4());
    let obj_path = super::store::join_relative_path(base_path, &rel_path)?;
    object_store.put(&obj_path, &buf).await?;

    let min_frag_id = sst_chunk.first().map_or(0, |f| f.id);
    let max_frag_id = sst_chunk.last().map_or(0, |f| f.id);
    let pack_ref = pb::LsmSstPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path,
            base_id: None,
            content_hash,
            file_size_bytes,
        }),
        seq,
        min_frag_id,
        max_frag_id,
        num_entries: sst_chunk.len() as u64,
        visible_rows: (!pack_has_unknown).then_some(pack_vis_prefix),
        has_unknown_visible_rows: pack_has_unknown,
        dict_offset,
        dict_len,
        dir_offset,
        dir_len,
        dict_hash,
        dir_hash,
        sst_format_version: SST_FORMAT_VERSION_2D,
        field_groups,
        spine_offset,
        spine_length,
        is_supplemental_group_pack: false,
    };

    Ok((pack_ref, flat_leaves))
}

/// Write Candidate B (`ArrowColumnarProjection`, SST v4): single Arrow IPC stream per leaf with
/// 14 Row Spine columns + `G` top-level `fg_k: List<Struct>` columns.
#[allow(clippy::too_many_arguments)]
async fn write_one_columnar_pack(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    pack_idx: usize,
    sst_chunk: &[Fragment],
    leaf_cap: usize,
    plan: &CanonicalGroupPlan,
    auth_dict_independently: bool,
) -> Result<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>)> {
    let mut dict_builder = LayoutDictBuilder::default();
    let leaf_chunks: Vec<&[Fragment]> = sst_chunk.chunks(leaf_cap.max(1)).collect();
    let mut leaf_meta = Vec::with_capacity(leaf_chunks.len());
    let mut pack_vis_prefix = 0u64;
    let mut pack_has_unknown = false;

    for chunk in &leaf_chunks {
        let mut min_fid = u64::MAX;
        let mut max_fid = 0u64;
        let mut leaf_vis = 0u64;
        let mut leaf_unknown = false;
        for frag in *chunk {
            min_fid = min_fid.min(frag.id);
            max_fid = max_fid.max(frag.id);
            match fragment_visible_rows(frag)? {
                Some(v) => {
                    leaf_vis = leaf_vis.checked_add(v).ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Leaf visible_rows overflowed")
                    })?;
                }
                None => {
                    leaf_unknown = true;
                    pack_has_unknown = true;
                }
            }
            for df in &frag.files {
                dict_builder.intern_data_file(df)?;
            }
        }
        leaf_meta.push((min_fid, max_fid, chunk.len() as u32, leaf_vis, leaf_unknown));
        if !pack_has_unknown {
            pack_vis_prefix = pack_vis_prefix.checked_add(leaf_vis).ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "Pack visible_rows overflowed")
            })?;
        }
    }

    let num_groups = plan.group_covered_fields.len();
    let leaf_pages: Vec<Vec<u8>> = leaf_chunks
        .par_iter()
        .map(|chunk| {
            encode_frag_columnar_leaf_ipc(
                chunk,
                num_groups,
                |df| {
                    let a = canonical_file_anchor(df);
                    plan.anchor_to_group.get(&a).copied().unwrap_or(0)
                },
                &dict_builder,
            )
        })
        .collect::<Result<Vec<_>>>()?;

    let mut buf = Vec::with_capacity(leaf_pages.iter().map(Vec::len).sum::<usize>() + 4096);
    let mut dir_entries = Vec::with_capacity(leaf_pages.len());
    let mut flat_leaves = Vec::with_capacity(leaf_pages.len());
    let pack_idx_u32 = u32::try_from(pack_idx)
        .map_err(|_| Error::internal("L2 pack_idx exceeded u32::MAX".to_string()))?;

    for (idx, (ipc_page, (min_fid, max_fid, num_entries, leaf_vis, leaf_unknown))) in
        leaf_pages.iter().zip(leaf_meta).enumerate()
    {
        let offset = buf.len() as u64;
        let length = u32::try_from(ipc_page.len())
            .map_err(|_| Error::internal("Columnar leaf exceeded u32::MAX".to_string()))?;
        let hash = blake3::hash(ipc_page).as_bytes().to_vec();
        buf.extend_from_slice(ipc_page);
        dir_entries.push(pb::LsmLeafDirEntry {
            leaf_idx: idx as u32,
            offset,
            length,
            content_hash: hash.clone(),
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            min_key: Vec::new(),
            max_key: Vec::new(),
            num_entries,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: if leaf_unknown { 0 } else { leaf_vis },
            visible_rows_delta: 0,
            has_unknown_visible_rows: leaf_unknown,
        });
        flat_leaves.push(pb::LsmFlatLeafPtr {
            pack_idx: pack_idx_u32,
            offset,
            length,
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            num_entries,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: if leaf_unknown { 0 } else { leaf_vis },
            has_unknown_visible_rows: leaf_unknown,
            content_hash: hash,
        });
    }

    let layout_dict = dict_builder.finish();
    let dict_offset = buf.len() as u64;
    let (dict_len, dict_hash) = if layout_dict.shapes.is_empty() {
        (0u32, Vec::new())
    } else {
        let compressed_dict = zstd_compress(&layout_dict.encode_to_vec())?;
        let hash = if auth_dict_independently {
            blake3::hash(&compressed_dict).as_bytes().to_vec()
        } else {
            Vec::new()
        };
        let len = u32::try_from(compressed_dict.len())
            .map_err(|_| Error::internal("Compressed dict exceeded u32::MAX".to_string()))?;
        buf.extend_from_slice(&compressed_dict);
        (len, hash)
    };

    let dir_offset = buf.len() as u64;
    let num_leaves = dir_entries.len() as u32;
    let compressed_dir = zstd_compress(
        &pb::LsmLeafDirectory {
            entries: dir_entries,
        }
        .encode_to_vec(),
    )?;
    let dir_hash = if auth_dict_independently {
        blake3::hash(&compressed_dir).as_bytes().to_vec()
    } else {
        Vec::new()
    };
    let dir_len = u32::try_from(compressed_dir.len())
        .map_err(|_| Error::internal("Compressed dir exceeded u32::MAX".to_string()))?;
    buf.extend_from_slice(&compressed_dir);

    let filter_offset = buf.len() as u64;
    buf.extend_from_slice(&dict_offset.to_le_bytes());
    buf.extend_from_slice(&dict_len.to_le_bytes());
    buf.extend_from_slice(&dir_offset.to_le_bytes());
    buf.extend_from_slice(&dir_len.to_le_bytes());
    buf.extend_from_slice(&filter_offset.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&num_leaves.to_le_bytes());
    buf.extend_from_slice(&SST_FORMAT_VERSION_COLUMNAR_IPC.to_le_bytes());
    buf.extend_from_slice(&SST_MAGIC);

    let file_size_bytes = buf.len() as u64;
    let content_hash = blake3::hash(&buf).as_bytes().to_vec();
    let rel_path = format!("_meta/sst/fbcol-{}.sst", Uuid::new_v4());
    let obj_path = super::store::join_relative_path(base_path, &rel_path)?;
    object_store.put(&obj_path, &buf).await?;

    // Store group -> covered_field_ids mapping so Candidate B projects only matching `fg_{g}` columns.
    let field_groups = plan
        .group_covered_fields
        .iter()
        .enumerate()
        .map(|(g_idx, fields)| pb::LsmFieldGroupDesc {
            group_id: g_idx as u32,
            covered_field_ids: fields.clone(),
            group_offset: 0,
            group_length: 0,
            tiles: Vec::new(),
        })
        .collect();

    let min_frag_id = sst_chunk.first().map_or(0, |f| f.id);
    let max_frag_id = sst_chunk.last().map_or(0, |f| f.id);
    let pack_ref = pb::LsmSstPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path,
            base_id: None,
            content_hash,
            file_size_bytes,
        }),
        seq,
        min_frag_id,
        max_frag_id,
        num_entries: sst_chunk.len() as u64,
        visible_rows: (!pack_has_unknown).then_some(pack_vis_prefix),
        has_unknown_visible_rows: pack_has_unknown,
        dict_offset,
        dict_len,
        dir_offset,
        dir_len,
        dict_hash,
        dir_hash,
        sst_format_version: SST_FORMAT_VERSION_COLUMNAR_IPC,
        field_groups,
        spine_offset: 0,
        spine_length: 0,
        is_supplemental_group_pack: false,
    };
    Ok((pack_ref, flat_leaves))
}

/// Write an immutable supplemental consolidated Field-Group-only pack (`_meta/sst/fg-{uuid}.sst`)
/// covering `min_frag_id..=max_frag_id` aligned to `tile_bounds` (`&[(min_id, max_id)]`), without
/// touching or duplicating `RowSpine` or unrelated field groups!
#[allow(clippy::too_many_arguments)]
pub async fn write_supplemental_field_group_pack(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    min_frag_id: u64,
    max_frag_id: u64,
    tile_bounds: &[(u64, u64)],
    entries_by_frag: &[(u64, Vec<DataFile>)],
    two_dim: &TwoDimLayoutConfig,
) -> Result<Option<pb::LsmSstPackRef>> {
    if entries_by_frag.is_empty() {
        return Ok(None);
    }

    // Build canonical group plan across all added DataFiles (never collapse supplemental packs).
    let mut synth_cfg = two_dim.clone();
    synth_cfg.adaptive_inline_file_threshold = 0;
    if synth_cfg.mode == FieldProjectionMode::Monolithic
        || synth_cfg.mode == FieldProjectionMode::ArrowColumnarProjection
    {
        synth_cfg.mode = FieldProjectionMode::Adaptive2D;
    }
    let dummy_frags: Vec<Fragment> = entries_by_frag
        .iter()
        .map(|(fid, files)| {
            let mut f = Fragment::new(*fid);
            f.files = files.clone();
            f
        })
        .collect();
    let Some(plan) = build_canonical_group_plan(&dummy_frags, &synth_cfg) else {
        return Ok(None);
    };
    if plan.group_covered_fields.is_empty() {
        return Ok(None);
    }

    let mut dict_builder = LayoutDictBuilder::default();
    for (_, files) in entries_by_frag {
        for df in files {
            dict_builder.intern_data_file(df)?;
        }
    }

    let effective_bounds: Vec<(u64, u64)> =
        if two_dim.mode == FieldProjectionMode::PackWideFieldGroups || tile_bounds.is_empty() {
            vec![(min_frag_id, max_frag_id)]
        } else {
            tile_bounds.to_vec()
        };
    let num_tiles = effective_bounds.len();
    let num_groups = plan.group_covered_fields.len();

    let mut group_tile_entries: Vec<Vec<Vec<(u64, &DataFile)>>> =
        vec![vec![Vec::new(); num_tiles]; num_groups];
    for (fid, files) in entries_by_frag {
        let t_idx = effective_bounds
            .partition_point(|&(_, hi)| hi < *fid)
            .min(num_tiles - 1);
        for df in files {
            let anchor = canonical_file_anchor(df);
            if let Some(&gid) = plan.anchor_to_group.get(&anchor) {
                group_tile_entries[gid][t_idx].push((*fid, df));
            }
        }
    }

    let encoded_groups: Vec<Vec<(u32, Vec<u8>)>> = group_tile_entries
        .par_iter()
        .map(|tiles_for_g| {
            tiles_for_g
                .iter()
                .map(|entries| {
                    let bytes = encode_frag_field_group_block_ipc(entries, &dict_builder)?;
                    Ok((entries.len() as u32, bytes))
                })
                .collect::<Result<Vec<_>>>()
        })
        .collect::<Result<Vec<_>>>()?;

    let mut buf = Vec::with_capacity(4096);
    let mut dir_entries = Vec::new();
    let mut field_groups = Vec::with_capacity(num_groups);

    for (g_idx, group_tiles) in encoded_groups.into_iter().enumerate() {
        let group_offset = buf.len() as u64;
        let mut tiles = Vec::with_capacity(group_tiles.len());
        for (t_idx, (num_rows, bytes)) in group_tiles.into_iter().enumerate() {
            let offset = buf.len() as u64;
            let length = u32::try_from(bytes.len())
                .map_err(|_| Error::internal("Supplemental block exceeded u32::MAX".to_string()))?;
            let content_hash = if length > 0 {
                let h = blake3::hash(&bytes).as_bytes().to_vec();
                buf.extend_from_slice(&bytes);
                let (lo, hi) = effective_bounds[t_idx];
                dir_entries.push(pb::LsmLeafDirEntry {
                    leaf_idx: dir_entries.len() as u32,
                    offset,
                    length,
                    content_hash: h.clone(),
                    min_frag_id: lo,
                    max_frag_id: hi,
                    min_key: Vec::new(),
                    max_key: Vec::new(),
                    num_entries: num_rows.max(1),
                    visible_rows_prefix_sum: 0,
                    leaf_visible_rows: 0,
                    visible_rows_delta: 0,
                    has_unknown_visible_rows: false,
                });
                h
            } else {
                Vec::new()
            };
            tiles.push(pb::LsmBlockPtr {
                offset,
                length,
                num_rows,
                content_hash,
            });
        }
        let group_length = u32::try_from(buf.len() as u64 - group_offset)
            .map_err(|_| Error::internal("Supplemental group exceeded u32::MAX".to_string()))?;
        field_groups.push(pb::LsmFieldGroupDesc {
            group_id: g_idx as u32,
            covered_field_ids: plan.group_covered_fields[g_idx].clone(),
            group_offset,
            group_length,
            tiles,
        });
    }

    if dir_entries.is_empty() {
        return Ok(None);
    }

    let layout_dict = dict_builder.finish();
    let dict_offset = buf.len() as u64;
    let (dict_len, dict_hash) = if layout_dict.shapes.is_empty() {
        (0u32, Vec::new())
    } else {
        let compressed_dict = zstd_compress(&layout_dict.encode_to_vec())?;
        let hash = if two_dim.authenticate_dict_independently {
            blake3::hash(&compressed_dict).as_bytes().to_vec()
        } else {
            Vec::new()
        };
        let len = u32::try_from(compressed_dict.len())
            .map_err(|_| Error::internal("Compressed dict exceeded u32::MAX".to_string()))?;
        buf.extend_from_slice(&compressed_dict);
        (len, hash)
    };

    let dir_offset = buf.len() as u64;
    let num_leaves = dir_entries.len() as u32;
    let compressed_dir = zstd_compress(
        &pb::LsmLeafDirectory {
            entries: dir_entries,
        }
        .encode_to_vec(),
    )?;
    let dir_hash = if two_dim.authenticate_dict_independently {
        blake3::hash(&compressed_dir).as_bytes().to_vec()
    } else {
        Vec::new()
    };
    let dir_len = u32::try_from(compressed_dir.len())
        .map_err(|_| Error::internal("Compressed dir exceeded u32::MAX".to_string()))?;
    buf.extend_from_slice(&compressed_dir);

    let filter_offset = buf.len() as u64;
    buf.extend_from_slice(&dict_offset.to_le_bytes());
    buf.extend_from_slice(&dict_len.to_le_bytes());
    buf.extend_from_slice(&dir_offset.to_le_bytes());
    buf.extend_from_slice(&dir_len.to_le_bytes());
    buf.extend_from_slice(&filter_offset.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
    buf.extend_from_slice(&num_leaves.to_le_bytes());
    buf.extend_from_slice(&SST_FORMAT_VERSION_2D.to_le_bytes());
    buf.extend_from_slice(&SST_MAGIC);

    let file_size_bytes = buf.len() as u64;
    let content_hash = blake3::hash(&buf).as_bytes().to_vec();
    let rel_path = format!("_meta/sst/fg-{}.sst", Uuid::new_v4());
    let obj_path = super::store::join_relative_path(base_path, &rel_path)?;
    object_store.put(&obj_path, &buf).await?;

    Ok(Some(pb::LsmSstPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path,
            base_id: None,
            content_hash,
            file_size_bytes,
        }),
        seq,
        min_frag_id,
        max_frag_id,
        num_entries: entries_by_frag.len() as u64,
        visible_rows: None,
        has_unknown_visible_rows: false,
        dict_offset,
        dict_len,
        dir_offset,
        dir_len,
        dict_hash,
        dir_hash,
        sst_format_version: SST_FORMAT_VERSION_2D,
        field_groups,
        spine_offset: 0,
        spine_length: 0,
        is_supplemental_group_pack: true,
    }))
}

// ============================================================================
// Coalesced Range Fetching & Projected Pack Readers (v2, v3, v4)
// ============================================================================

/// Coalesce sorted byte ranges within `coalesce_gap_bytes` and fetch all requested spans in
/// ONE single `ScanScheduler::open_file_for_ranges` (or single `read_range`) RTT.
async fn fetch_ranges_coalesced(
    store: &Arc<ObjectStore>,
    path: &Path,
    spans: &[(u64, u32)],
    coalesce_gap_bytes: u64,
) -> Result<HashMap<(u64, u32), Bytes>> {
    if spans.is_empty() {
        return Ok(HashMap::new());
    }
    let mut unique: Vec<(u64, u32)> = spans.iter().copied().filter(|&(_, l)| l > 0).collect();
    if unique.is_empty() {
        return Ok(HashMap::new());
    }
    unique.sort_unstable();
    unique.dedup();

    let mut merged: Vec<Range<u64>> = Vec::new();
    for &(off, len) in &unique {
        let end = off
            .checked_add(u64::from(len))
            .ok_or_else(|| Error::corrupt_file(path.clone(), "SST range overflow"))?;
        if let Some(last) = merged.last_mut()
            && off <= last.end.saturating_add(coalesce_gap_bytes)
        {
            last.end = last.end.max(end);
        } else {
            merged.push(off..end);
        }
    }

    let buffers: Vec<Bytes> = if merged.len() == 1 {
        vec![store.read_range(path, merged[0].clone()).await?]
    } else {
        let scheduler = ScanScheduler::new(
            Arc::clone(store),
            SchedulerConfig::new(DEFAULT_SST_CACHE_BYTES as u64),
        );
        let file = scheduler.open_file_for_ranges(path).await?;
        file.submit_request(merged.clone(), 0).await?
    };

    if buffers.len() != merged.len() {
        return Err(Error::corrupt_file(
            path.clone(),
            "Incomplete coalesced range response",
        ));
    }

    let mut out = HashMap::with_capacity(unique.len());
    let mut m_idx = 0usize;
    for (off, len) in unique {
        let end = off + u64::from(len);
        while m_idx < merged.len() && merged[m_idx].end < end {
            m_idx += 1;
        }
        let m = &merged[m_idx];
        let rel_start = (off - m.start) as usize;
        let rel_end = rel_start + len as usize;
        out.insert((off, len), buffers[m_idx].slice(rel_start..rel_end));
    }
    Ok(out)
}

pub(crate) fn group_intersects_projection(
    group: &pb::LsmFieldGroupDesc,
    projected_field_ids: Option<&[i32]>,
) -> bool {
    match projected_field_ids {
        None => true,
        Some(proj) => {
            if proj.is_empty() {
                return false;
            }
            group
                .covered_field_ids
                .iter()
                .any(|f| proj.contains(f))
        }
    }
}

pub(crate) fn filter_fragment_files(frag: &mut Fragment, projected_field_ids: Option<&[i32]>) {
    let Some(proj) = projected_field_ids else {
        return;
    };
    if proj.is_empty() {
        frag.files.clear();
        return;
    }
    frag.files
        .retain(|df| df.fields.iter().any(|f| proj.contains(f)));
}

/// Read all fragments from one L2 base pack (v2, v3, or v4) with optional field projection.
///
/// - `projected_field_ids == None` (`SELECT *`): 1 single whole-object GET + parallel rayon decode.
/// - `projected_field_ids == Some(fields)` on v3 2D pack: fetches ONLY cached misses among
///   `[RowSpine tiles + intersecting field-group tiles + dict (if independent dict_hash)]` in
///   ONE coalesced `ScanScheduler` RTT (0 GETs when warm!).
#[allow(clippy::too_many_arguments)]
pub async fn read_frag_base_pack_projected(
    store: &Arc<ObjectStore>,
    full_path: &Path,
    expected_hash: &[u8],
    pack: &pb::LsmSstPackRef,
    pack_leaves: &[&pb::LsmFlatLeafPtr],
    projected_field_ids: Option<&[i32]>,
    coalesce_gap_bytes: u64,
    cache: Option<&SstCache>,
) -> Result<Vec<Fragment>> {
    match pack.sst_format_version {
        0 | 2 => {
            let mut frags = read_whole_frag_base_pack(
                store,
                full_path,
                expected_hash,
                pack,
                pack_leaves,
                cache,
            )
            .await?;
            if projected_field_ids.is_some() {
                for f in &mut frags {
                    filter_fragment_files(f, projected_field_ids);
                }
            }
            Ok(frags)
        }
        SST_FORMAT_VERSION_COLUMNAR_IPC => {
            read_columnar_pack_projected(
                store,
                full_path,
                expected_hash,
                pack,
                pack_leaves,
                projected_field_ids,
                cache,
            )
            .await
        }
        SST_FORMAT_VERSION_2D => {
            read_2d_base_pack_projected(
                store,
                full_path,
                expected_hash,
                pack,
                pack_leaves,
                projected_field_ids,
                coalesce_gap_bytes,
                cache,
            )
            .await
        }
        other => Err(Error::not_supported(format!(
            "Unsupported L2 pack SST format version {other}"
        ))),
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_2d_base_pack_projected(
    store: &Arc<ObjectStore>,
    full_path: &Path,
    expected_hash: &[u8],
    pack: &pb::LsmSstPackRef,
    pack_leaves: &[&pb::LsmFlatLeafPtr],
    projected_field_ids: Option<&[i32]>,
    coalesce_gap_bytes: u64,
    cache: Option<&SstCache>,
) -> Result<Vec<Fragment>> {
    let selected_groups: Vec<&pb::LsmFieldGroupDesc> = pack
        .field_groups
        .iter()
        .filter(|g| group_intersects_projection(g, projected_field_ids))
        .collect();

    // Full scan (`SELECT *`) OR all groups selected when cold: 1 whole-object GET + parallel decode!
    let full_pack_mode = projected_field_ids.is_none()
        || (!pack.field_groups.is_empty() && selected_groups.len() == pack.field_groups.len());

    let obj_key = cache.map(|sc| sc.object_key(store, full_path));
    let d_key = obj_key
        .as_ref()
        .map(|k| dict_key(k, pack, expected_hash));

    // Check if everything needed is already warm in SstCache!
    let cached_dict = if pack.dict_len == 0 || selected_groups.is_empty() {
        Some(Arc::new(LayoutDictResolver::default()))
    } else if let (Some(sc), Some(dk)) = (cache, d_key.as_deref()) {
        sc.get_pack_dict(dk)
    } else {
        None
    };

    let mut spine_batches: Vec<Option<Arc<RecordBatch>>> = vec![None; pack_leaves.len()];
    let mut missing_spans: Vec<(u64, u32)> = Vec::new();
    for (i, leaf) in pack_leaves.iter().enumerate() {
        if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
            let lk = leaf_key(k, leaf.length, &leaf.content_hash);
            if let Some(b) = sc.get_leaf_batch(&lk, leaf.offset) {
                validate_frag_base_leaf(&b, leaf)?;
                spine_batches[i] = Some(b);
                continue;
            }
        }
        missing_spans.push((leaf.offset, leaf.length));
    }

    let mut group_batches: Vec<Vec<Option<Arc<RecordBatch>>>> = selected_groups
        .iter()
        .map(|g| vec![None; g.tiles.len()])
        .collect();
    for (gi, grp) in selected_groups.iter().enumerate() {
        for (ti, tile) in grp.tiles.iter().enumerate() {
            if tile.length == 0 {
                continue;
            }
            if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                let lk = leaf_key(k, tile.length, &tile.content_hash);
                if let Some(b) = sc.get_leaf_batch(&lk, tile.offset) {
                    group_batches[gi][ti] = Some(b);
                    continue;
                }
            }
            missing_spans.push((tile.offset, tile.length));
        }
    }

    let need_dict = cached_dict.is_none();
    let can_auth_dict_independently = pack.dict_hash.len() == 32;

    let dict: Arc<LayoutDictResolver> = if !missing_spans.is_empty() || need_dict {
        if full_pack_mode || (need_dict && !can_auth_dict_independently) {
            // Whole-pack verified GET (1 GET for full scan or unauthenticated-dict ablation).
            let raw = store.read_object(full_path).await?.bytes().await?;
            verify_content_hash(&raw, expected_hash, full_path)?;
            let dict = if let Some(d) = cached_dict {
                d
            } else {
                let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), full_path)?;
                if can_auth_dict_independently {
                    verify_content_hash(&raw[d_span.clone()], &pack.dict_hash, full_path)?;
                }
                let d = Arc::new(decode_layout_dict_block(&raw[d_span], full_path)?);
                if let (Some(sc), Some(dk)) = (cache, d_key) {
                    sc.insert_pack_dict(dk, Arc::clone(&d));
                }
                d
            };

            // Decode missing spine tiles in parallel.
            let decoded_spines: Vec<(usize, Arc<RecordBatch>)> = pack_leaves
                .par_iter()
                .enumerate()
                .filter(|(i, _)| spine_batches[*i].is_none())
                .map(|(i, leaf)| {
                    let span = checked_span(leaf.offset, leaf.length, raw.len(), full_path)?;
                    verify_content_hash(&raw[span.clone()], &leaf.content_hash, full_path)?;
                    let b = decode_ipc_leaf_stream(
                        Bytes::copy_from_slice(&raw[span]),
                        "2d_spine_leaf",
                    )?;
                    validate_frag_base_leaf(&b, leaf)?;
                    Ok((i, b))
                })
                .collect::<Result<Vec<_>>>()?;
            for (i, b) in decoded_spines {
                if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                    let leaf = pack_leaves[i];
                    sc.insert_leaf_batch(
                        leaf_key(k, leaf.length, &leaf.content_hash),
                        leaf.offset,
                        Arc::clone(&b),
                    );
                }
                spine_batches[i] = Some(b);
            }

            // Decode missing group tiles in parallel.
            let group_jobs: Vec<(usize, usize, &pb::LsmBlockPtr)> = selected_groups
                .iter()
                .enumerate()
                .flat_map(|(gi, g)| {
                    g.tiles
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| t.length > 0)
                        .map(move |(ti, t)| (gi, ti, t))
                })
                .filter(|&(gi, ti, _)| group_batches[gi][ti].is_none())
                .collect();
            let decoded_groups: Vec<(usize, usize, Arc<RecordBatch>)> = group_jobs
                .par_iter()
                .map(|&(gi, ti, tile)| {
                    let span = checked_span(tile.offset, tile.length, raw.len(), full_path)?;
                    verify_content_hash(&raw[span.clone()], &tile.content_hash, full_path)?;
                    let b = decode_ipc_leaf_stream(
                        Bytes::copy_from_slice(&raw[span]),
                        "2d_group_block",
                    )?;
                    Ok((gi, ti, b))
                })
                .collect::<Result<Vec<_>>>()?;
            for (gi, ti, b) in decoded_groups {
                if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                    let tile = &selected_groups[gi].tiles[ti];
                    sc.insert_leaf_batch(
                        leaf_key(k, tile.length, &tile.content_hash),
                        tile.offset,
                        Arc::clone(&b),
                    );
                }
                group_batches[gi][ti] = Some(b);
            }
            dict
        } else {
            // Narrow projected 1-RTT coalesced Range GET (dict + spine + selected group tiles)!
            if need_dict && pack.dict_len > 0 {
                missing_spans.push((pack.dict_offset, pack.dict_len));
            }
            let fetched =
                fetch_ranges_coalesced(store, full_path, &missing_spans, coalesce_gap_bytes)
                    .await?;

            let dict = if let Some(d) = cached_dict {
                d
            } else {
                let d_bytes = fetched
                    .get(&(pack.dict_offset, pack.dict_len))
                    .ok_or_else(|| Error::corrupt_file(full_path.clone(), "Missing fetched dict"))?;
                verify_content_hash(d_bytes, &pack.dict_hash, full_path)?;
                let d = Arc::new(decode_layout_dict_block(d_bytes, full_path)?);
                if let (Some(sc), Some(dk)) = (cache, d_key) {
                    sc.insert_pack_dict(dk, Arc::clone(&d));
                }
                d
            };

            let decoded_spines: Vec<(usize, Arc<RecordBatch>)> = pack_leaves
                .par_iter()
                .enumerate()
                .filter(|(i, _)| spine_batches[*i].is_none())
                .map(|(i, leaf)| {
                    let bytes = fetched.get(&(leaf.offset, leaf.length)).ok_or_else(|| {
                        Error::corrupt_file(full_path.clone(), "Missing fetched spine tile")
                    })?;
                    verify_content_hash(bytes, &leaf.content_hash, full_path)?;
                    let b = decode_ipc_leaf_stream(
                        Bytes::copy_from_slice(bytes),
                        "2d_spine_leaf",
                    )?;
                    validate_frag_base_leaf(&b, leaf)?;
                    Ok((i, b))
                })
                .collect::<Result<Vec<_>>>()?;
            for (i, b) in decoded_spines {
                if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                    let leaf = pack_leaves[i];
                    sc.insert_leaf_batch(
                        leaf_key(k, leaf.length, &leaf.content_hash),
                        leaf.offset,
                        Arc::clone(&b),
                    );
                }
                spine_batches[i] = Some(b);
            }

            let group_jobs: Vec<(usize, usize, &pb::LsmBlockPtr)> = selected_groups
                .iter()
                .enumerate()
                .flat_map(|(gi, g)| {
                    g.tiles
                        .iter()
                        .enumerate()
                        .filter(|(_, t)| t.length > 0)
                        .map(move |(ti, t)| (gi, ti, t))
                })
                .filter(|&(gi, ti, _)| group_batches[gi][ti].is_none())
                .collect();
            let decoded_groups: Vec<(usize, usize, Arc<RecordBatch>)> = group_jobs
                .par_iter()
                .map(|&(gi, ti, tile)| {
                    let bytes = fetched.get(&(tile.offset, tile.length)).ok_or_else(|| {
                        Error::corrupt_file(full_path.clone(), "Missing fetched group tile")
                    })?;
                    verify_content_hash(bytes, &tile.content_hash, full_path)?;
                    let b = decode_ipc_leaf_stream(
                        Bytes::copy_from_slice(bytes),
                        "2d_group_block",
                    )?;
                    Ok((gi, ti, b))
                })
                .collect::<Result<Vec<_>>>()?;
            for (gi, ti, b) in decoded_groups {
                if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                    let tile = &selected_groups[gi].tiles[ti];
                    sc.insert_leaf_batch(
                        leaf_key(k, tile.length, &tile.content_hash),
                        tile.offset,
                        Arc::clone(&b),
                    );
                }
                group_batches[gi][ti] = Some(b);
            }
            dict
        }
    } else {
        cached_dict.unwrap()
    };

    // Materialize Row Spine fragments in canonical frag_id order.
    let mut frags: Vec<Fragment> = Vec::with_capacity(pack.num_entries as usize);
    for b_opt in spine_batches {
        let b = b_opt.expect("spine tile loaded");
        frags.extend(materialize_frag_spine_batch(&b)?);
    }

    if !selected_groups.is_empty() {
        let mut idx_by_id: HashMap<u64, usize> = HashMap::with_capacity(frags.len());
        for (pos, f) in frags.iter().enumerate() {
            idx_by_id.insert(f.id, pos);
        }
        for grp_tiles in group_batches {
            for b_opt in grp_tiles {
                let Some(b) = b_opt else { continue };
                let rows = materialize_frag_field_group_batch(&b, &dict, projected_field_ids)?;
                for (fid, df) in rows {
                    if let Some(&pos) = idx_by_id.get(&fid) {
                        frags[pos].files.push(df);
                    }
                }
            }
        }
    }

    Ok(frags)
}

/// Read ONLY intersecting field groups from one supplemental `_meta/sst/fg-*.sst` pack,
/// returning `(frag_id, DataFile)` pairs ready to join onto authoritative RowSpine fragments.
#[allow(clippy::too_many_arguments)]
pub async fn read_supplemental_field_group_pack_projected(
    store: &Arc<ObjectStore>,
    full_path: &Path,
    expected_hash: &[u8],
    pack: &pb::LsmSstPackRef,
    projected_field_ids: Option<&[i32]>,
    coalesce_gap_bytes: u64,
    cache: Option<&SstCache>,
) -> Result<Vec<(u64, DataFile)>> {
    let selected_groups: Vec<&pb::LsmFieldGroupDesc> = pack
        .field_groups
        .iter()
        .filter(|g| group_intersects_projection(g, projected_field_ids))
        .collect();
    if selected_groups.is_empty() {
        return Ok(Vec::new());
    }

    let obj_key = cache.map(|sc| sc.object_key(store, full_path));
    let d_key = obj_key.as_ref().map(|k| dict_key(k, pack, expected_hash));
    let cached_dict = if pack.dict_len == 0 {
        Some(Arc::new(LayoutDictResolver::default()))
    } else if let (Some(sc), Some(dk)) = (cache, d_key.as_deref()) {
        sc.get_pack_dict(dk)
    } else {
        None
    };

    let mut group_batches: Vec<Vec<Option<Arc<RecordBatch>>>> = selected_groups
        .iter()
        .map(|g| vec![None; g.tiles.len()])
        .collect();
    let mut missing_spans: Vec<(u64, u32)> = Vec::new();
    for (gi, grp) in selected_groups.iter().enumerate() {
        for (ti, tile) in grp.tiles.iter().enumerate() {
            if tile.length == 0 {
                continue;
            }
            if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                let lk = leaf_key(k, tile.length, &tile.content_hash);
                if let Some(b) = sc.get_leaf_batch(&lk, tile.offset) {
                    group_batches[gi][ti] = Some(b);
                    continue;
                }
            }
            missing_spans.push((tile.offset, tile.length));
        }
    }

    let need_dict = cached_dict.is_none();
    let full_pack_mode = projected_field_ids.is_none()
        || selected_groups.len() == pack.field_groups.len();
    let can_auth_dict = pack.dict_hash.len() == 32;

    let dict = if !missing_spans.is_empty() || need_dict {
        if full_pack_mode || (need_dict && !can_auth_dict) {
            let raw = store.read_object(full_path).await?.bytes().await?;
            verify_content_hash(&raw, expected_hash, full_path)?;
            let dict = if let Some(d) = cached_dict {
                d
            } else {
                let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), full_path)?;
                if can_auth_dict {
                    verify_content_hash(&raw[d_span.clone()], &pack.dict_hash, full_path)?;
                }
                let d = Arc::new(decode_layout_dict_block(&raw[d_span], full_path)?);
                if let (Some(sc), Some(dk)) = (cache, d_key) {
                    sc.insert_pack_dict(dk, Arc::clone(&d));
                }
                d
            };
            for (gi, grp) in selected_groups.iter().enumerate() {
                for (ti, tile) in grp.tiles.iter().enumerate() {
                    if tile.length == 0 || group_batches[gi][ti].is_some() {
                        continue;
                    }
                    let span = checked_span(tile.offset, tile.length, raw.len(), full_path)?;
                    verify_content_hash(&raw[span.clone()], &tile.content_hash, full_path)?;
                    let b = decode_ipc_leaf_stream(
                        Bytes::copy_from_slice(&raw[span]),
                        "fg_pack_block",
                    )?;
                    if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                        sc.insert_leaf_batch(
                            leaf_key(k, tile.length, &tile.content_hash),
                            tile.offset,
                            Arc::clone(&b),
                        );
                    }
                    group_batches[gi][ti] = Some(b);
                }
            }
            dict
        } else {
            if need_dict && pack.dict_len > 0 {
                missing_spans.push((pack.dict_offset, pack.dict_len));
            }
            let fetched =
                fetch_ranges_coalesced(store, full_path, &missing_spans, coalesce_gap_bytes)
                    .await?;
            let dict = if let Some(d) = cached_dict {
                d
            } else {
                let d_bytes = fetched
                    .get(&(pack.dict_offset, pack.dict_len))
                    .ok_or_else(|| Error::corrupt_file(full_path.clone(), "Missing fetched dict"))?;
                verify_content_hash(d_bytes, &pack.dict_hash, full_path)?;
                let d = Arc::new(decode_layout_dict_block(d_bytes, full_path)?);
                if let (Some(sc), Some(dk)) = (cache, d_key) {
                    sc.insert_pack_dict(dk, Arc::clone(&d));
                }
                d
            };
            for (gi, grp) in selected_groups.iter().enumerate() {
                for (ti, tile) in grp.tiles.iter().enumerate() {
                    if tile.length == 0 || group_batches[gi][ti].is_some() {
                        continue;
                    }
                    let bytes = fetched.get(&(tile.offset, tile.length)).ok_or_else(|| {
                        Error::corrupt_file(full_path.clone(), "Missing fetched fg tile")
                    })?;
                    verify_content_hash(bytes, &tile.content_hash, full_path)?;
                    let b = decode_ipc_leaf_stream(
                        Bytes::copy_from_slice(bytes),
                        "fg_pack_block",
                    )?;
                    if let (Some(sc), Some(k)) = (cache, obj_key.as_deref()) {
                        sc.insert_leaf_batch(
                            leaf_key(k, tile.length, &tile.content_hash),
                            tile.offset,
                            Arc::clone(&b),
                        );
                    }
                    group_batches[gi][ti] = Some(b);
                }
            }
            dict
        }
    } else {
        cached_dict.unwrap()
    };

    let mut out = Vec::new();
    for grp_tiles in group_batches {
        for b_opt in grp_tiles {
            let Some(b) = b_opt else { continue };
            out.extend(materialize_frag_field_group_batch(
                &b,
                &dict,
                projected_field_ids,
            )?);
        }
    }
    Ok(out)
}

/// Candidate B (`ArrowColumnarProjection`, v4) reader: reads leaf bytes and uses Arrow IPC
/// `FileDecoder::with_projection` to decode ONLY the 14 spine columns + intersecting `fg_k` columns.
#[allow(clippy::too_many_arguments)]
async fn read_columnar_pack_projected(
    store: &Arc<ObjectStore>,
    full_path: &Path,
    expected_hash: &[u8],
    pack: &pb::LsmSstPackRef,
    pack_leaves: &[&pb::LsmFlatLeafPtr],
    projected_field_ids: Option<&[i32]>,
    cache: Option<&SstCache>,
) -> Result<Vec<Fragment>> {
    let mut col_indices: Vec<usize> = (0..14).collect();
    for g in &pack.field_groups {
        if group_intersects_projection(g, projected_field_ids) {
            col_indices.push(14 + g.group_id as usize);
        }
    }
    let raw = store.read_object(full_path).await?.bytes().await?;
    verify_content_hash(&raw, expected_hash, full_path)?;
    let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), full_path)?;
    if pack.dict_hash.len() == 32 {
        verify_content_hash(&raw[d_span.clone()], &pack.dict_hash, full_path)?;
    }
    let dict = Arc::new(decode_layout_dict_block(&raw[d_span], full_path)?);
    if let Some(sc) = cache {
        let k = sc.object_key(store, full_path);
        sc.insert_pack_dict(dict_key(&k, pack, expected_hash), Arc::clone(&dict));
    }

    let per_leaf = pack_leaves
        .par_iter()
        .map(|leaf| {
            let span = checked_span(leaf.offset, leaf.length, raw.len(), full_path)?;
            verify_content_hash(&raw[span.clone()], &leaf.content_hash, full_path)?;
            let batch = decode_ipc_leaf_stream_projected(
                raw.slice(span),
                "v4_columnar_leaf",
                &col_indices,
            )?;
            validate_frag_base_leaf(&batch, leaf)?;
            materialize_frag_columnar_batch(&batch, &dict, projected_field_ids)
        })
        .collect::<Result<Vec<_>>>()?;

    let mut out = Vec::with_capacity(per_leaf.iter().map(Vec::len).sum());
    for frags in per_leaf {
        out.extend(frags);
    }
    Ok(out)
}

/// Point / batch ID lookup in one base pack (v2, v3, or v4) with optional field projection!
///
/// On v3 2D packs: fetches ONLY the requested spine tile(s) + matching field-group tile(s) +
/// dict (verified by `dict_hash`) in **1 coalesced Range GET RTT** (0 GETs warm).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn lookup_pack_ids_projected(
    store: &Arc<ObjectStore>,
    path: &Path,
    pack: &pb::LsmSstPackRef,
    all_pack_leaves: &[&pb::LsmFlatLeafPtr],
    groups: &[(usize, &pb::LsmFlatLeafPtr, Vec<u64>)], // (local_tile_idx, leaf_ptr, ids)
    projected_field_ids: Option<&[i32]>,
    coalesce_gap_bytes: u64,
    cache: &SstCache,
) -> Result<Vec<(u64, Option<Fragment>)>> {
    match pack.sst_format_version {
        0 | 2 => {
            let plain: Vec<(&pb::LsmFlatLeafPtr, Vec<u64>)> = groups
                .iter()
                .map(|(_, leaf, ids)| (*leaf, ids.clone()))
                .collect();
            let mut res = lookup_pack_ids(store, path, pack, &plain, cache).await?;
            if projected_field_ids.is_some() {
                for (_, frag) in &mut res {
                    if let Some(f) = frag {
                        filter_fragment_files(f, projected_field_ids);
                    }
                }
            }
            Ok(res)
        }
        SST_FORMAT_VERSION_COLUMNAR_IPC => {
            let obj = pack
                .object
                .as_ref()
                .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing L2 pack object"))?;
            let mut col_indices: Vec<usize> = (0..14).collect();
            for g in &pack.field_groups {
                if group_intersects_projection(g, projected_field_ids) {
                    col_indices.push(14 + g.group_id as usize);
                }
            }
            let key = cache.object_key(store, path);
            let d_key = dict_key(&key, pack, &obj.content_hash);
            let cached_dict = if pack.dict_len == 0 {
                Some(Arc::new(LayoutDictResolver::default()))
            } else {
                cache.get_pack_dict(&d_key)
            };
            let mut spans: Vec<(u64, u32)> = groups
                .iter()
                .map(|(_, leaf, _)| (leaf.offset, leaf.length))
                .collect();
            if cached_dict.is_none() && pack.dict_len > 0 && pack.dict_hash.len() == 32 {
                spans.push((pack.dict_offset, pack.dict_len));
            }
            let (dict, fetched) = if cached_dict.is_none() && pack.dict_hash.len() != 32 {
                let raw = store.read_object(path).await?.bytes().await?;
                verify_content_hash(&raw, &obj.content_hash, path)?;
                let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), path)?;
                let dict = Arc::new(decode_layout_dict_block(&raw[d_span], path)?);
                cache.insert_pack_dict(d_key, Arc::clone(&dict));
                let mut map = HashMap::new();
                for &(_, leaf, _) in groups {
                    let s = checked_span(leaf.offset, leaf.length, raw.len(), path)?;
                    map.insert((leaf.offset, leaf.length), raw.slice(s));
                }
                (dict, map)
            } else {
                let map = fetch_ranges_coalesced(store, path, &spans, coalesce_gap_bytes).await?;
                let dict = if let Some(d) = cached_dict {
                    d
                } else {
                    let db = map
                        .get(&(pack.dict_offset, pack.dict_len))
                        .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing fetched dict"))?;
                    verify_content_hash(db, &pack.dict_hash, path)?;
                    let d = Arc::new(decode_layout_dict_block(db, path)?);
                    cache.insert_pack_dict(d_key, Arc::clone(&d));
                    d
                };
                (dict, map)
            };
            let mut out = Vec::new();
            for (_, leaf, ids) in groups {
                let bytes = fetched
                    .get(&(leaf.offset, leaf.length))
                    .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing fetched v4 leaf"))?;
                verify_content_hash(bytes, &leaf.content_hash, path)?;
                let batch = decode_ipc_leaf_stream_projected(
                    Bytes::copy_from_slice(bytes),
                    "v4_col_lookup",
                    &col_indices,
                )?;
                validate_frag_base_leaf(&batch, leaf)?;
                for &id in ids {
                    out.push((
                        id,
                        lookup_frag_columnar_batch_by_id(&batch, id, &dict, projected_field_ids)?,
                    ));
                }
            }
            Ok(out)
        }
        SST_FORMAT_VERSION_2D => {
            let _ = all_pack_leaves;
            let obj = pack
                .object
                .as_ref()
                .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing L2 pack object"))?;
            let selected_groups: Vec<&pb::LsmFieldGroupDesc> = pack
                .field_groups
                .iter()
                .filter(|g| group_intersects_projection(g, projected_field_ids))
                .collect();
            let key = cache.object_key(store, path);
            let d_key = dict_key(&key, pack, &obj.content_hash);
            let cached_dict = if pack.dict_len == 0 || selected_groups.is_empty() {
                Some(Arc::new(LayoutDictResolver::default()))
            } else {
                cache.get_pack_dict(&d_key)
            };

            let mut missing_spans: Vec<(u64, u32)> = Vec::new();
            let mut spine_batches: Vec<Option<Arc<RecordBatch>>> = vec![None; groups.len()];
            for (gi_req, (_, leaf, _)) in groups.iter().enumerate() {
                let lk = leaf_key(&key, leaf.length, &leaf.content_hash);
                if let Some(b) = cache.get_leaf_batch(&lk, leaf.offset) {
                    validate_frag_base_leaf(&b, leaf)?;
                    spine_batches[gi_req] = Some(b);
                } else {
                    missing_spans.push((leaf.offset, leaf.length));
                }
            }

            // Collect needed (group_idx, tile_idx) blocks.
            let mut needed_fg_tiles: Vec<(usize, usize)> = Vec::new();
            let mut fg_batches: HashMap<(usize, usize), Arc<RecordBatch>> = HashMap::new();
            for (g_pos, grp) in selected_groups.iter().enumerate() {
                for &(local_tile_idx, _, _) in groups {
                    let tile_idx = if grp.tiles.len() == 1 {
                        0
                    } else {
                        local_tile_idx.min(grp.tiles.len().saturating_sub(1))
                    };
                    if let Some(tile) = grp.tiles.get(tile_idx)
                        && tile.length > 0
                    {
                        if fg_batches.contains_key(&(g_pos, tile_idx)) {
                            continue;
                        }
                        let lk = leaf_key(&key, tile.length, &tile.content_hash);
                        if let Some(b) = cache.get_leaf_batch(&lk, tile.offset) {
                            fg_batches.insert((g_pos, tile_idx), b);
                        } else {
                            needed_fg_tiles.push((g_pos, tile_idx));
                            missing_spans.push((tile.offset, tile.length));
                        }
                    }
                }
            }
            needed_fg_tiles.sort_unstable();
            needed_fg_tiles.dedup();

            let need_dict = cached_dict.is_none();
            let can_auth_dict = pack.dict_hash.len() == 32;
            let dict = if !missing_spans.is_empty() || need_dict {
                if need_dict && !can_auth_dict {
                    let raw = store.read_object(path).await?.bytes().await?;
                    verify_content_hash(&raw, &obj.content_hash, path)?;
                    let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), path)?;
                    let d = Arc::new(decode_layout_dict_block(&raw[d_span], path)?);
                    cache.insert_pack_dict(d_key, Arc::clone(&d));
                    for (gi_req, (_, leaf, _)) in groups.iter().enumerate() {
                        if spine_batches[gi_req].is_some() {
                            continue;
                        }
                        let span = checked_span(leaf.offset, leaf.length, raw.len(), path)?;
                        verify_content_hash(&raw[span.clone()], &leaf.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(&raw[span]),
                            "2d_spine_lookup",
                        )?;
                        validate_frag_base_leaf(&b, leaf)?;
                        cache.insert_leaf_batch(
                            leaf_key(&key, leaf.length, &leaf.content_hash),
                            leaf.offset,
                            Arc::clone(&b),
                        );
                        spine_batches[gi_req] = Some(b);
                    }
                    for (g_pos, tile_idx) in needed_fg_tiles {
                        let tile = &selected_groups[g_pos].tiles[tile_idx];
                        let span = checked_span(tile.offset, tile.length, raw.len(), path)?;
                        verify_content_hash(&raw[span.clone()], &tile.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(&raw[span]),
                            "2d_fg_lookup",
                        )?;
                        cache.insert_leaf_batch(
                            leaf_key(&key, tile.length, &tile.content_hash),
                            tile.offset,
                            Arc::clone(&b),
                        );
                        fg_batches.insert((g_pos, tile_idx), b);
                    }
                    d
                } else {
                    if need_dict && pack.dict_len > 0 {
                        missing_spans.push((pack.dict_offset, pack.dict_len));
                    }
                    let fetched =
                        fetch_ranges_coalesced(store, path, &missing_spans, coalesce_gap_bytes)
                            .await?;
                    let d = if let Some(d) = cached_dict {
                        d
                    } else {
                        let db = fetched
                            .get(&(pack.dict_offset, pack.dict_len))
                            .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing dict"))?;
                        verify_content_hash(db, &pack.dict_hash, path)?;
                        let d = Arc::new(decode_layout_dict_block(db, path)?);
                        cache.insert_pack_dict(d_key, Arc::clone(&d));
                        d
                    };
                    for (gi_req, (_, leaf, _)) in groups.iter().enumerate() {
                        if spine_batches[gi_req].is_some() {
                            continue;
                        }
                        let bytes = fetched
                            .get(&(leaf.offset, leaf.length))
                            .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing spine"))?;
                        verify_content_hash(bytes, &leaf.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(bytes),
                            "2d_spine_lookup",
                        )?;
                        validate_frag_base_leaf(&b, leaf)?;
                        cache.insert_leaf_batch(
                            leaf_key(&key, leaf.length, &leaf.content_hash),
                            leaf.offset,
                            Arc::clone(&b),
                        );
                        spine_batches[gi_req] = Some(b);
                    }
                    for (g_pos, tile_idx) in needed_fg_tiles {
                        let tile = &selected_groups[g_pos].tiles[tile_idx];
                        let bytes = fetched
                            .get(&(tile.offset, tile.length))
                            .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing fg tile"))?;
                        verify_content_hash(bytes, &tile.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(bytes),
                            "2d_fg_lookup",
                        )?;
                        cache.insert_leaf_batch(
                            leaf_key(&key, tile.length, &tile.content_hash),
                            tile.offset,
                            Arc::clone(&b),
                        );
                        fg_batches.insert((g_pos, tile_idx), b);
                    }
                    d
                }
            } else {
                cached_dict.unwrap()
            };

            let mut out = Vec::new();
            for (gi_req, (local_tile_idx, _, ids)) in groups.iter().enumerate() {
                let spine_batch = spine_batches[gi_req].as_ref().expect("spine loaded");
                for &id in ids {
                    let Some(mut frag) = lookup_frag_spine_batch_by_id(spine_batch, id)? else {
                        out.push((id, None));
                        continue;
                    };
                    for (g_pos, grp) in selected_groups.iter().enumerate() {
                        let tile_idx = if grp.tiles.len() == 1 {
                            0
                        } else {
                            (*local_tile_idx).min(grp.tiles.len().saturating_sub(1))
                        };
                        if let Some(fg_b) = fg_batches.get(&(g_pos, tile_idx)) {
                            let files = lookup_field_group_batch_by_id(
                                fg_b,
                                id,
                                &dict,
                                projected_field_ids,
                            )?;
                            frag.files.extend(files);
                        }
                    }
                    out.push((id, Some(frag)));
                }
            }
            Ok(out)
        }
        other => Err(Error::not_supported(format!(
            "Unsupported L2 pack SST format version {other}"
        ))),
    }
}

/// Point / batch lookup in one supplemental `_meta/sst/fg-*.sst` pack for specific `ids` and
/// optional tile indices, reading ONLY intersecting field-group tiles + dict in 1 coalesced RTT!
#[allow(clippy::too_many_arguments)]
pub(crate) async fn lookup_supplemental_pack_ids_projected(
    store: &Arc<ObjectStore>,
    path: &Path,
    pack: &pb::LsmSstPackRef,
    tile_bounds: &[(u64, u64)],
    ids: &[u64],
    projected_field_ids: Option<&[i32]>,
    coalesce_gap_bytes: u64,
    cache: &SstCache,
) -> Result<HashMap<u64, Vec<DataFile>>> {
    let selected_groups: Vec<&pb::LsmFieldGroupDesc> = pack
        .field_groups
        .iter()
        .filter(|g| group_intersects_projection(g, projected_field_ids))
        .collect();
    if selected_groups.is_empty() || ids.is_empty() {
        return Ok(HashMap::new());
    }
    let obj = pack
        .object
        .as_ref()
        .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing supplemental pack object"))?;
    let key = cache.object_key(store, path);
    let d_key = dict_key(&key, pack, &obj.content_hash);
    let cached_dict = if pack.dict_len == 0 {
        Some(Arc::new(LayoutDictResolver::default()))
    } else {
        cache.get_pack_dict(&d_key)
    };

    let tile_for_id = |fid: u64, num_tiles: usize| -> usize {
        if num_tiles <= 1 || tile_bounds.is_empty() {
            0
        } else {
            tile_bounds
                .partition_point(|&(_, hi)| hi < fid)
                .min(num_tiles - 1)
        }
    };

    let mut missing_spans = Vec::new();
    let mut needed_tiles = Vec::new();
    let mut fg_batches: HashMap<(usize, usize), Arc<RecordBatch>> = HashMap::new();
    for (g_pos, grp) in selected_groups.iter().enumerate() {
        for &fid in ids {
            let ti = tile_for_id(fid, grp.tiles.len());
            if let Some(tile) = grp.tiles.get(ti)
                && tile.length > 0
                && !fg_batches.contains_key(&(g_pos, ti))
            {
                let lk = leaf_key(&key, tile.length, &tile.content_hash);
                if let Some(b) = cache.get_leaf_batch(&lk, tile.offset) {
                    fg_batches.insert((g_pos, ti), b);
                } else {
                    needed_tiles.push((g_pos, ti));
                    missing_spans.push((tile.offset, tile.length));
                }
            }
        }
    }
    needed_tiles.sort_unstable();
    needed_tiles.dedup();

    let need_dict = cached_dict.is_none();
    let can_auth_dict = pack.dict_hash.len() == 32;
    let dict = if !missing_spans.is_empty() || need_dict {
        if need_dict && !can_auth_dict {
            let raw = store.read_object(path).await?.bytes().await?;
            verify_content_hash(&raw, &obj.content_hash, path)?;
            let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), path)?;
            let d = Arc::new(decode_layout_dict_block(&raw[d_span], path)?);
            cache.insert_pack_dict(d_key, Arc::clone(&d));
            for (g_pos, ti) in needed_tiles {
                let tile = &selected_groups[g_pos].tiles[ti];
                let span = checked_span(tile.offset, tile.length, raw.len(), path)?;
                verify_content_hash(&raw[span.clone()], &tile.content_hash, path)?;
                let b = decode_ipc_leaf_stream(
                    Bytes::copy_from_slice(&raw[span]),
                    "fg_sup_lookup",
                )?;
                cache.insert_leaf_batch(
                    leaf_key(&key, tile.length, &tile.content_hash),
                    tile.offset,
                    Arc::clone(&b),
                );
                fg_batches.insert((g_pos, ti), b);
            }
            d
        } else {
            if need_dict && pack.dict_len > 0 {
                missing_spans.push((pack.dict_offset, pack.dict_len));
            }
            let fetched =
                fetch_ranges_coalesced(store, path, &missing_spans, coalesce_gap_bytes).await?;
            let d = if let Some(d) = cached_dict {
                d
            } else {
                let db = fetched
                    .get(&(pack.dict_offset, pack.dict_len))
                    .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing fg dict"))?;
                verify_content_hash(db, &pack.dict_hash, path)?;
                let d = Arc::new(decode_layout_dict_block(db, path)?);
                cache.insert_pack_dict(d_key, Arc::clone(&d));
                d
            };
            for (g_pos, ti) in needed_tiles {
                let tile = &selected_groups[g_pos].tiles[ti];
                let bytes = fetched
                    .get(&(tile.offset, tile.length))
                    .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing fg tile"))?;
                verify_content_hash(bytes, &tile.content_hash, path)?;
                let b =
                    decode_ipc_leaf_stream(Bytes::copy_from_slice(bytes), "fg_sup_lookup")?;
                cache.insert_leaf_batch(
                    leaf_key(&key, tile.length, &tile.content_hash),
                    tile.offset,
                    Arc::clone(&b),
                );
                fg_batches.insert((g_pos, ti), b);
            }
            d
        }
    } else {
        cached_dict.unwrap()
    };

    let mut out: HashMap<u64, Vec<DataFile>> = HashMap::new();
    for &fid in ids {
        for (g_pos, grp) in selected_groups.iter().enumerate() {
            let ti = tile_for_id(fid, grp.tiles.len());
            if let Some(b) = fg_batches.get(&(g_pos, ti)) {
                let files = lookup_field_group_batch_by_id(b, fid, &dict, projected_field_ids)?;
                if !files.is_empty() {
                    out.entry(fid).or_default().extend(files);
                }
            }
        }
    }
    Ok(out)
}

/// Offset lookup on a single leaf of a pack (v2, v3, or v4) with optional field projection!
#[allow(clippy::too_many_arguments)]
pub(crate) async fn lookup_pack_leaf_by_offset_projected(
    store: &Arc<ObjectStore>,
    path: &Path,
    pack: &pb::LsmSstPackRef,
    local_tile_idx: usize,
    leaf: &pb::LsmFlatLeafPtr,
    local_in_leaf: u64,
    projected_field_ids: Option<&[i32]>,
    coalesce_gap_bytes: u64,
    cache: &SstCache,
) -> Result<Option<(Fragment, u64)>> {
    match pack.sst_format_version {
        0 | 2 => {
            let (dict, batch) = fetch_verified_pack_leaf(store, path, pack, leaf, cache).await?;
            let Some((mut frag, off)) =
                lookup_frag_base_batch_by_offset(&batch, local_in_leaf, &dict)?
            else {
                return Ok(None);
            };
            filter_fragment_files(&mut frag, projected_field_ids);
            Ok(Some((frag, off)))
        }
        SST_FORMAT_VERSION_COLUMNAR_IPC => {
            let obj = pack
                .object
                .as_ref()
                .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing L2 pack object"))?;
            let mut col_indices: Vec<usize> = (0..14).collect();
            for g in &pack.field_groups {
                if group_intersects_projection(g, projected_field_ids) {
                    col_indices.push(14 + g.group_id as usize);
                }
            }
            let key = cache.object_key(store, path);
            let d_key = dict_key(&key, pack, &obj.content_hash);
            let cached_dict = if pack.dict_len == 0 {
                Some(Arc::new(LayoutDictResolver::default()))
            } else {
                cache.get_pack_dict(&d_key)
            };
            let mut spans = vec![(leaf.offset, leaf.length)];
            if cached_dict.is_none() && pack.dict_len > 0 && pack.dict_hash.len() == 32 {
                spans.push((pack.dict_offset, pack.dict_len));
            }
            let fetched = fetch_ranges_coalesced(store, path, &spans, coalesce_gap_bytes).await?;
            let dict = if let Some(d) = cached_dict {
                d
            } else {
                let db = fetched
                    .get(&(pack.dict_offset, pack.dict_len))
                    .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing dict"))?;
                verify_content_hash(db, &pack.dict_hash, path)?;
                let d = Arc::new(decode_layout_dict_block(db, path)?);
                cache.insert_pack_dict(d_key, Arc::clone(&d));
                d
            };
            let bytes = fetched
                .get(&(leaf.offset, leaf.length))
                .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing leaf"))?;
            verify_content_hash(bytes, &leaf.content_hash, path)?;
            let batch = decode_ipc_leaf_stream_projected(
                Bytes::copy_from_slice(bytes),
                "v4_offset_leaf",
                &col_indices,
            )?;
            validate_frag_base_leaf(&batch, leaf)?;
            lookup_frag_columnar_batch_by_offset(&batch, local_in_leaf, &dict, projected_field_ids)
        }
        SST_FORMAT_VERSION_2D => {
            let obj = pack
                .object
                .as_ref()
                .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing L2 pack object"))?;
            let selected_groups: Vec<&pb::LsmFieldGroupDesc> = pack
                .field_groups
                .iter()
                .filter(|g| group_intersects_projection(g, projected_field_ids))
                .collect();
            let key = cache.object_key(store, path);
            let d_key = dict_key(&key, pack, &obj.content_hash);
            let cached_dict = if pack.dict_len == 0 || selected_groups.is_empty() {
                Some(Arc::new(LayoutDictResolver::default()))
            } else {
                cache.get_pack_dict(&d_key)
            };

            let mut missing_spans = Vec::new();
            let spine_lk = leaf_key(&key, leaf.length, &leaf.content_hash);
            let mut spine_batch = cache.get_leaf_batch(&spine_lk, leaf.offset);
            if let Some(ref b) = spine_batch {
                validate_frag_base_leaf(b, leaf)?;
            } else {
                missing_spans.push((leaf.offset, leaf.length));
            }

            let mut fg_batches: Vec<Option<Arc<RecordBatch>>> = vec![None; selected_groups.len()];
            let mut needed_fg = Vec::new();
            for (g_pos, grp) in selected_groups.iter().enumerate() {
                let ti = if grp.tiles.len() == 1 {
                    0
                } else {
                    local_tile_idx.min(grp.tiles.len().saturating_sub(1))
                };
                if let Some(tile) = grp.tiles.get(ti)
                    && tile.length > 0
                {
                    let lk = leaf_key(&key, tile.length, &tile.content_hash);
                    if let Some(b) = cache.get_leaf_batch(&lk, tile.offset) {
                        fg_batches[g_pos] = Some(b);
                    } else {
                        needed_fg.push((g_pos, ti));
                        missing_spans.push((tile.offset, tile.length));
                    }
                }
            }

            let need_dict = cached_dict.is_none();
            let can_auth_dict = pack.dict_hash.len() == 32;
            let dict = if !missing_spans.is_empty() || need_dict {
                if need_dict && !can_auth_dict {
                    let raw = store.read_object(path).await?.bytes().await?;
                    verify_content_hash(&raw, &obj.content_hash, path)?;
                    let d_span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), path)?;
                    let d = Arc::new(decode_layout_dict_block(&raw[d_span], path)?);
                    cache.insert_pack_dict(d_key, Arc::clone(&d));
                    if spine_batch.is_none() {
                        let span = checked_span(leaf.offset, leaf.length, raw.len(), path)?;
                        verify_content_hash(&raw[span.clone()], &leaf.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(&raw[span]),
                            "2d_spine_off",
                        )?;
                        validate_frag_base_leaf(&b, leaf)?;
                        cache.insert_leaf_batch(spine_lk, leaf.offset, Arc::clone(&b));
                        spine_batch = Some(b);
                    }
                    for (g_pos, ti) in needed_fg {
                        let tile = &selected_groups[g_pos].tiles[ti];
                        let span = checked_span(tile.offset, tile.length, raw.len(), path)?;
                        verify_content_hash(&raw[span.clone()], &tile.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(&raw[span]),
                            "2d_fg_off",
                        )?;
                        cache.insert_leaf_batch(
                            leaf_key(&key, tile.length, &tile.content_hash),
                            tile.offset,
                            Arc::clone(&b),
                        );
                        fg_batches[g_pos] = Some(b);
                    }
                    d
                } else {
                    if need_dict && pack.dict_len > 0 {
                        missing_spans.push((pack.dict_offset, pack.dict_len));
                    }
                    let fetched =
                        fetch_ranges_coalesced(store, path, &missing_spans, coalesce_gap_bytes)
                            .await?;
                    let d = if let Some(d) = cached_dict {
                        d
                    } else {
                        let db = fetched
                            .get(&(pack.dict_offset, pack.dict_len))
                            .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing dict"))?;
                        verify_content_hash(db, &pack.dict_hash, path)?;
                        let d = Arc::new(decode_layout_dict_block(db, path)?);
                        cache.insert_pack_dict(d_key, Arc::clone(&d));
                        d
                    };
                    if spine_batch.is_none() {
                        let bytes = fetched
                            .get(&(leaf.offset, leaf.length))
                            .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing spine"))?;
                        verify_content_hash(bytes, &leaf.content_hash, path)?;
                        let b = decode_ipc_leaf_stream(
                            Bytes::copy_from_slice(bytes),
                            "2d_spine_off",
                        )?;
                        validate_frag_base_leaf(&b, leaf)?;
                        cache.insert_leaf_batch(spine_lk, leaf.offset, Arc::clone(&b));
                        spine_batch = Some(b);
                    }
                    for (g_pos, ti) in needed_fg {
                        let tile = &selected_groups[g_pos].tiles[ti];
                        let bytes = fetched
                            .get(&(tile.offset, tile.length))
                            .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing fg tile"))?;
                        verify_content_hash(bytes, &tile.content_hash, path)?;
                        let b =
                            decode_ipc_leaf_stream(Bytes::copy_from_slice(bytes), "2d_fg_off")?;
                        cache.insert_leaf_batch(
                            leaf_key(&key, tile.length, &tile.content_hash),
                            tile.offset,
                            Arc::clone(&b),
                        );
                        fg_batches[g_pos] = Some(b);
                    }
                    d
                }
            } else {
                cached_dict.unwrap()
            };

            let sb = spine_batch.as_ref().expect("spine loaded");
            let Some((mut frag, local_off)) =
                lookup_frag_spine_batch_by_offset(sb, local_in_leaf)?
            else {
                return Ok(None);
            };
            for fg_opt in fg_batches {
                if let Some(fg_b) = fg_opt {
                    let files =
                        lookup_field_group_batch_by_id(&fg_b, frag.id, &dict, projected_field_ids)?;
                    frag.files.extend(files);
                }
            }
            Ok(Some((frag, local_off)))
        }
        other => Err(Error::not_supported(format!(
            "Unsupported L2 pack SST format version {other}"
        ))),
    }
}
