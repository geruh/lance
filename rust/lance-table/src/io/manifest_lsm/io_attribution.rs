// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Exact byte- and request-level IO attribution for Manifest LSM (Candidates A–E).
//!
//! Uses exact byte ranges from the loaded [`pb::LsmSuperblock`] (`l2_packs`,
//! `l2_field_group_packs`, `l1_runs`, `l0_tail`) to classify every recorded
//! `(method, path, range)` request into orthogonal metadata and data categories:
//! `manifest`, `superblock`, `schema`, `txidx`, `directory`, `dictionary`, `footer`,
//! `validation`, `row_spine`, `projected_field_group`, `unrelated_field_group`,
//! `deltas`, and `data_files`.

use std::collections::HashMap;
use std::ops::Range;

use lance_core::Result;

use crate::format::{Manifest, pb};

use super::sst::SST_TRAILER_LEN;
use super::sst_2d::group_intersects_projection;
use super::store::LsmManifestReader;

/// Per-category byte, GET/PUT, and serial-stage breakdown for a Manifest LSM operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LsmIoBreakdown {
    pub manifest_bytes: u64,
    pub manifest_gets: u64,
    pub superblock_bytes: u64,
    pub superblock_gets: u64,
    pub schema_bytes: u64,
    pub schema_gets: u64,
    pub txidx_bytes: u64,
    pub txidx_gets: u64,
    pub directory_bytes: u64,
    pub directory_gets: u64,
    pub dictionary_bytes: u64,
    pub dictionary_gets: u64,
    pub footer_bytes: u64,
    pub footer_gets: u64,
    pub validation_bytes: u64,
    pub validation_gets: u64,
    pub row_spine_bytes: u64,
    pub row_spine_gets: u64,
    pub projected_field_group_bytes: u64,
    pub projected_field_group_gets: u64,
    pub unrelated_field_group_bytes: u64,
    pub unrelated_field_group_gets: u64,
    pub delta_bytes: u64,
    pub delta_gets: u64,
    pub data_file_bytes: u64,
    pub data_file_gets: u64,
    pub other_bytes: u64,
    pub other_gets: u64,
    pub total_read_bytes: u64,
    pub total_read_gets: u64,
    pub total_written_bytes: u64,
    pub total_write_puts: u64,
    pub num_stages: u64,
}

impl LsmIoBreakdown {
    /// Total metadata bytes read (everything except `data_file_bytes`).
    pub fn total_metadata_read_bytes(&self) -> u64 {
        self.total_read_bytes.saturating_sub(self.data_file_bytes)
    }

    /// Total metadata GETs issued (everything except `data_file_gets`).
    pub fn total_metadata_read_gets(&self) -> u64 {
        self.total_read_gets.saturating_sub(self.data_file_gets)
    }
}

#[derive(Debug, Clone)]
struct PackLayoutInfo {
    file_size_bytes: u64,
    sst_format_version: u32,
    is_supplemental: bool,
    spine_range: Range<u64>,
    field_groups: Vec<(Vec<i32>, Range<u64>)>,
    dict_range: Range<u64>,
    dir_range: Range<u64>,
    footer_range: Range<u64>,
    has_independent_dict_hash: bool,
}

/// Pre-indexed byte-range map built from a snapshot's Superblock for exact IO attribution.
#[derive(Debug, Clone, Default)]
pub struct LsmIoAttributionMap {
    packs_by_suffix: HashMap<String, PackLayoutInfo>,
    delta_sizes_by_suffix: HashMap<String, u64>,
    other_meta_sizes_by_suffix: HashMap<String, u64>,
}

fn overlap_len(a: &Range<u64>, b: &Range<u64>) -> u64 {
    let start = a.start.max(b.start);
    let end = a.end.min(b.end);
    end.saturating_sub(start)
}

fn pack_info_from_ref(pack: &pb::LsmSstPackRef) -> Option<(String, PackLayoutInfo)> {
    let obj = pack.object.as_ref()?;
    let size = obj.file_size_bytes;
    let footer_start = size.saturating_sub(SST_TRAILER_LEN as u64);
    let dict_range = pack.dict_offset..pack.dict_offset.saturating_add(u64::from(pack.dict_len));
    let dir_range = pack.dir_offset..pack.dir_offset.saturating_add(u64::from(pack.dir_len));
    let spine_range = if pack.sst_format_version == 3 {
        pack.spine_offset..pack.spine_offset.saturating_add(u64::from(pack.spine_length))
    } else {
        0..pack.dict_offset
    };
    let field_groups = if pack.sst_format_version == 3 {
        pack.field_groups
            .iter()
            .map(|g| {
                (
                    g.covered_field_ids.clone(),
                    g.group_offset..g.group_offset.saturating_add(u64::from(g.group_length)),
                )
            })
            .collect()
    } else {
        Vec::new()
    };
    Some((
        obj.relative_path.clone(),
        PackLayoutInfo {
            file_size_bytes: size,
            sst_format_version: pack.sst_format_version,
            is_supplemental: pack.is_supplemental_group_pack,
            spine_range,
            field_groups,
            dict_range,
            dir_range,
            footer_range: footer_start..size,
            has_independent_dict_hash: pack.dict_hash.len() == 32,
        },
    ))
}

impl LsmManifestReader {
    /// Build an [`LsmIoAttributionMap`] from `manifest` (and its cached/loaded Superblock)
    /// for exact per-category byte & GET attribution in benchmarks.
    pub async fn build_io_attribution_map(
        &self,
        manifest: &Manifest,
    ) -> Result<LsmIoAttributionMap> {
        let mut map = LsmIoAttributionMap::default();
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(map);
        };
        if let Some(sr) = &lsm.schema_ref {
            map.other_meta_sizes_by_suffix
                .insert(sr.relative_path.clone(), sr.file_size_bytes);
        }
        if let crate::format::LsmSuperblockLocation::External(sb_ref) = &lsm.superblock {
            map.other_meta_sizes_by_suffix
                .insert(sb_ref.relative_path.clone(), sb_ref.file_size_bytes);
        }
        let loaded = self.load_superblock(manifest).await?;
        if let Some(tx_ref) = &loaded.superblock.recent_tx_index_ref {
            map.other_meta_sizes_by_suffix
                .insert(tx_ref.relative_path.clone(), tx_ref.file_size_bytes);
        }
        if let Some(root) = &loaded.superblock.frag_root {
            for pack in root
                .l2_packs
                .iter()
                .chain(root.l2_field_group_packs.iter())
            {
                if let Some((path, info)) = pack_info_from_ref(pack) {
                    map.packs_by_suffix.insert(path, info);
                }
            }
            for run in &root.l1_runs {
                for part in &run.partitions {
                    if let Some(obj) = &part.object {
                        map.delta_sizes_by_suffix
                            .insert(obj.relative_path.clone(), obj.file_size_bytes);
                    }
                }
            }
        }
        for entry in &lsm.frag_l0_tail {
            if let Some(pb::l0_entry::Payload::SpilledSst(sst)) = &entry.payload
                && let Some(obj) = &sst.object
            {
                map.delta_sizes_by_suffix
                    .insert(obj.relative_path.clone(), obj.file_size_bytes);
            }
        }
        Ok(map)
    }
}

impl LsmIoAttributionMap {
    fn find_pack(&self, path: &str) -> Option<&PackLayoutInfo> {
        self.packs_by_suffix
            .iter()
            .find(|(suffix, _)| path.ends_with(suffix.as_str()))
            .map(|(_, info)| info)
    }

    fn find_delta_size(&self, path: &str) -> Option<u64> {
        self.delta_sizes_by_suffix
            .iter()
            .find(|(suffix, _)| path.ends_with(suffix.as_str()))
            .map(|(_, &sz)| sz)
    }

    fn find_other_meta_size(&self, path: &str) -> Option<u64> {
        self.other_meta_sizes_by_suffix
            .iter()
            .find(|(suffix, _)| path.ends_with(suffix.as_str()))
            .map(|(_, &sz)| sz)
    }

    /// Classify recorded `(method, path, range)` IO entries (e.g. from `IoStats::requests` under
    /// `test-util`) into exact per-category byte and GET/PUT counts.
    pub fn classify_records<'a>(
        &self,
        records: impl IntoIterator<Item = (&'a str, &'a str, Option<Range<u64>>)>,
        projected_field_ids: Option<&[i32]>,
        total_written_bytes: u64,
        total_write_puts: u64,
        num_stages: u64,
    ) -> LsmIoBreakdown {
        let mut out = LsmIoBreakdown {
            total_written_bytes,
            total_write_puts,
            num_stages,
            ..Default::default()
        };

        for (method, path, range) in records {
            // Only attribute read GET/range operations (skip put/head/list/delete).
            if method != "get"
                && method != "get_opts"
                && method != "get_range"
                && method != "get_ranges"
            {
                continue;
            }
            out.total_read_gets += 1;

            let range_len = range
                .as_ref()
                .map(|r| r.end.saturating_sub(r.start));

            if path.contains("_versions/") || path.ends_with(".manifest") {
                let bytes = range_len.unwrap_or(0);
                out.manifest_bytes += bytes;
                out.manifest_gets += 1;
                out.total_read_bytes += bytes;
            } else if path.contains("_meta/sb/") {
                let bytes = range_len
                    .or_else(|| self.find_other_meta_size(path))
                    .unwrap_or(0);
                out.superblock_bytes += bytes;
                out.superblock_gets += 1;
                out.total_read_bytes += bytes;
            } else if path.contains("_meta/schema/") {
                let bytes = range_len
                    .or_else(|| self.find_other_meta_size(path))
                    .unwrap_or(0);
                out.schema_bytes += bytes;
                out.schema_gets += 1;
                out.total_read_bytes += bytes;
            } else if path.contains("_meta/txidx/") {
                let bytes = range_len
                    .or_else(|| self.find_other_meta_size(path))
                    .unwrap_or(0);
                out.txidx_bytes += bytes;
                out.txidx_gets += 1;
                out.total_read_bytes += bytes;
            } else if path.contains("_meta/sst/fd-") || path.contains("_meta/sst/id-") {
                let bytes = range_len
                    .or_else(|| self.find_delta_size(path))
                    .unwrap_or(0);
                out.delta_bytes += bytes;
                out.delta_gets += 1;
                out.total_read_bytes += bytes;
            } else if let Some(pack) = self.find_pack(path) {
                let is_whole_get = range.is_none()
                    || range
                        .as_ref()
                        .is_some_and(|r| r.start == 0 && r.end >= pack.file_size_bytes);
                let eff_range = range.unwrap_or(0..pack.file_size_bytes);
                let bytes = eff_range.end.saturating_sub(eff_range.start);
                out.total_read_bytes += bytes;

                let dict_ov = overlap_len(&eff_range, &pack.dict_range);
                let dir_ov = overlap_len(&eff_range, &pack.dir_range);
                let footer_ov = overlap_len(&eff_range, &pack.footer_range);
                if dict_ov > 0 {
                    out.dictionary_bytes += dict_ov;
                    out.dictionary_gets += 1;
                }
                if dir_ov > 0 {
                    out.directory_bytes += dir_ov;
                    out.directory_gets += 1;
                }
                if footer_ov > 0 {
                    out.footer_bytes += footer_ov;
                    out.footer_gets += 1;
                }

                if pack.sst_format_version == 3 {
                    let spine_ov = if pack.is_supplemental {
                        0
                    } else {
                        overlap_len(&eff_range, &pack.spine_range)
                    };
                    if spine_ov > 0 {
                        out.row_spine_bytes += spine_ov;
                        out.row_spine_gets += 1;
                    }
                    let mut proj_fg_ov = 0u64;
                    let mut unrel_fg_ov = 0u64;
                    for (covered, grange) in &pack.field_groups {
                        let ov = overlap_len(&eff_range, grange);
                        if ov == 0 {
                            continue;
                        }
                        let dummy = pb::LsmFieldGroupDesc {
                            group_id: 0,
                            covered_field_ids: covered.clone(),
                            group_offset: 0,
                            group_length: 0,
                            tiles: Vec::new(),
                        };
                        if group_intersects_projection(&dummy, projected_field_ids) {
                            proj_fg_ov += ov;
                        } else {
                            unrel_fg_ov += ov;
                        }
                    }
                    if proj_fg_ov > 0 {
                        out.projected_field_group_bytes += proj_fg_ov;
                        out.projected_field_group_gets += 1;
                    }
                    if unrel_fg_ov > 0 {
                        out.unrelated_field_group_bytes += unrel_fg_ov;
                        out.unrelated_field_group_gets += 1;
                    }
                    if is_whole_get && projected_field_ids.is_some() && !pack.has_independent_dict_hash {
                        out.validation_bytes += unrel_fg_ov + dir_ov + footer_ov;
                        out.validation_gets += 1;
                    }
                } else {
                    // v2 monolithic or v4 columnar IPC: payload `[0..dict_offset)` combines row spine + all field groups.
                    let payload_ov = overlap_len(&eff_range, &pack.spine_range);
                    if projected_field_ids.is_some() {
                        // In monolithic / single-IPC layouts, reading all columns for a narrow query
                        // forces transfer of unrelated column metadata inside the same leaf blob.
                        out.projected_field_group_bytes += payload_ov;
                        out.projected_field_group_gets += 1;
                        if is_whole_get && !pack.has_independent_dict_hash {
                            out.validation_bytes += dir_ov + footer_ov;
                            out.validation_gets += 1;
                        }
                    } else {
                        out.projected_field_group_bytes += payload_ov;
                        out.projected_field_group_gets += 1;
                    }
                }
            } else if path.contains("/data/") || path.starts_with("data/") || path.ends_with(".lance") {
                let bytes = range_len.unwrap_or(0);
                out.data_file_bytes += bytes;
                out.data_file_gets += 1;
                out.total_read_bytes += bytes;
            } else {
                let bytes = range_len.unwrap_or(0);
                out.other_bytes += bytes;
                out.other_gets += 1;
                out.total_read_bytes += bytes;
            }
        }

        out
    }
}
