// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! 1-RTT footer suffix reads, strict per-role trailer/directory/filter validation,
//! and cached leaf decoding for Manifest LSM packed SSTables (`pack_version = 1`).

use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use roaring::RoaringBitmap;

use crate::format::manifest_lsm::decode_strict_envelope;
use crate::format::{Fragment, pb};

use super::super::arrow_leaf::{
    LeafSchemaKind, decode_leaf_ipc_batch, lookup_frag_base_batch_by_id,
    materialize_frag_base_batch, materialize_frag_delta_batch,
    validate_frag_base_batch_against_ptr,
};
use super::super::codec::{
    LayoutDictResolver, RowIdBounds, decode_roaring_bitmap_strict, validate_index_key,
};
use super::{
    CachedFragmentDeltaMeta, CachedIndexMeta, LsmReadDiagnostics, SST_FORMAT_VERSION, SST_MAGIC,
    SST_TRAILER_LEN, SstReadCaches, zstd_decompress_single_frame,
};

/// Which of the 4 pack roles an `.sst` file must obey.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SstPackRole {
    FragmentBase,
    FragmentDelta { require_filter: bool },
    IndexBase,
    IndexDelta,
}

/// Validated 48-byte packed SSTable trailer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParsedTrailer {
    pub dict_offset: u64,
    pub dict_length: u32,
    pub dir_offset: u64,
    pub dir_length: u32,
    pub filter_offset: u64,
    pub filter_length: u32,
    pub leaf_count: u32,
    pub pack_version: u32,
    pub footer_offset: u64,
}

/// Parse and strictly validate the 48-byte trailer against `file_size_bytes`,
/// `footer_size_bytes`, and per-role section rules.
pub fn parse_trailer(
    trailer_bytes: &[u8],
    file_size_bytes: u64,
    footer_size_bytes: u32,
    role: SstPackRole,
    path: &Path,
) -> Result<ParsedTrailer> {
    let corrupt = |msg: String| Error::corrupt_file(path.clone(), msg);
    if trailer_bytes.len() != SST_TRAILER_LEN {
        return Err(corrupt(format!(
            "Invalid SST trailer length {}, expected {SST_TRAILER_LEN}",
            trailer_bytes.len()
        )));
    }
    if (footer_size_bytes as usize) < SST_TRAILER_LEN
        || u64::from(footer_size_bytes) >= file_size_bytes
    {
        return Err(corrupt(format!(
            "Invalid footer_size_bytes {footer_size_bytes} for file_size_bytes {file_size_bytes}"
        )));
    }
    let magic = &trailer_bytes[44..48];
    if magic != SST_MAGIC {
        return Err(corrupt(format!(
            "Invalid SST magic {magic:?}, expected LSST"
        )));
    }
    let pack_version = u32::from_le_bytes(trailer_bytes[40..44].try_into().unwrap());
    if pack_version != SST_FORMAT_VERSION {
        return Err(corrupt(format!(
            "Unsupported or invalid SST pack_version {pack_version} (expected {SST_FORMAT_VERSION})"
        )));
    }
    let dict_offset = u64::from_le_bytes(trailer_bytes[0..8].try_into().unwrap());
    let dict_length = u32::from_le_bytes(trailer_bytes[8..12].try_into().unwrap());
    let dir_offset = u64::from_le_bytes(trailer_bytes[12..20].try_into().unwrap());
    let dir_length = u32::from_le_bytes(trailer_bytes[20..24].try_into().unwrap());
    let filter_offset = u64::from_le_bytes(trailer_bytes[24..32].try_into().unwrap());
    let filter_length = u32::from_le_bytes(trailer_bytes[32..36].try_into().unwrap());
    let leaf_count = u32::from_le_bytes(trailer_bytes[36..40].try_into().unwrap());

    if leaf_count == 0 {
        return Err(corrupt("SST trailer leaf_count must be >= 1".to_string()));
    }

    let footer_offset = file_size_bytes - u64::from(footer_size_bytes);
    let sections_sum = u64::from(dict_length)
        .checked_add(u64::from(dir_length))
        .and_then(|s| s.checked_add(u64::from(filter_length)))
        .and_then(|s| s.checked_add(SST_TRAILER_LEN as u64));
    if sections_sum != Some(u64::from(footer_size_bytes)) {
        return Err(corrupt(format!(
            "SST footer section lengths ({dict_length} + {dir_length} + {filter_length} + 48) != footer_size_bytes ({footer_size_bytes})"
        )));
    }

    // Exact offset contiguity and zero-offset rule for absent sections.
    if dict_length == 0 {
        if dict_offset != 0 {
            return Err(corrupt(
                "Absent LayoutDictionary must have dictionary_offset == 0".to_string(),
            ));
        }
    } else if dict_offset != footer_offset {
        return Err(corrupt(format!(
            "dictionary_offset ({dict_offset}) != footer_offset ({footer_offset})"
        )));
    }

    let expected_dir_off = footer_offset + u64::from(dict_length);
    if dir_length == 0 {
        if dir_offset != 0 {
            return Err(corrupt(
                "Absent leaf directory must have directory_offset == 0".to_string(),
            ));
        }
    } else if dir_offset != expected_dir_off {
        return Err(corrupt(format!(
            "directory_offset ({dir_offset}) != expected ({expected_dir_off})"
        )));
    }

    let expected_filter_off = expected_dir_off + u64::from(dir_length);
    if filter_length == 0 {
        if filter_offset != 0 {
            return Err(corrupt(
                "Absent Roaring filter must have filter_offset == 0".to_string(),
            ));
        }
    } else if filter_offset != expected_filter_off {
        return Err(corrupt(format!(
            "filter_offset ({filter_offset}) != expected ({expected_filter_off})"
        )));
    }

    // Per-role section presence/forbidden rules.
    match role {
        SstPackRole::FragmentBase => {
            if dir_length != 0 || filter_length != 0 {
                return Err(corrupt(format!(
                    "FragmentBase pack forbids directory/filter (dir_len={dir_length}, filter_len={filter_length})"
                )));
            }
        }
        SstPackRole::FragmentDelta { require_filter } => {
            if dir_length == 0 {
                return Err(corrupt(
                    "FragmentDelta pack requires FragmentDeltaLeafDirectory (dir_len == 0)"
                        .to_string(),
                ));
            }
            if require_filter && filter_length == 0 {
                return Err(corrupt(
                    "Spilled L0 FragmentDelta pack requires Roaring filter (filter_len == 0)"
                        .to_string(),
                ));
            }
        }
        SstPackRole::IndexBase | SstPackRole::IndexDelta => {
            if dict_length != 0 || filter_length != 0 {
                return Err(corrupt(format!(
                    "Index pack forbids dictionary/filter (dict_len={dict_length}, filter_len={filter_length})"
                )));
            }
            if dir_length == 0 {
                return Err(corrupt(
                    "Index pack requires IndexLeafDirectory (dir_len == 0)".to_string(),
                ));
            }
        }
    }

    Ok(ParsedTrailer {
        dict_offset,
        dict_length,
        dir_offset,
        dir_length,
        filter_offset,
        filter_length,
        leaf_count,
        pack_version,
        footer_offset,
    })
}

fn decode_layout_dict(
    footer_bytes: &[u8],
    trailer: &ParsedTrailer,
    path: &Path,
) -> Result<Arc<LayoutDictResolver>> {
    if trailer.dict_length == 0 {
        return Ok(Arc::new(LayoutDictResolver::default()));
    }
    let slice = &footer_bytes[0..trailer.dict_length as usize];
    let raw = zstd_decompress_single_frame(slice, path, "LayoutDictionary")?;
    let pb_dict: pb::LayoutDictionary = decode_strict_envelope(&raw, &[1], "LayoutDictionary")?;
    Ok(Arc::new(LayoutDictResolver::from_proto(&pb_dict)))
}

/// Parse and validate an L2 `fragment_base` pack footer suffix (`[LayoutDictionary?][trailer]`).
pub fn parse_frag_base_footer(
    footer_bytes: &[u8],
    pack: &pb::FragmentBasePackRef,
    expected_leaf_count: usize,
    path: &Path,
) -> Result<(ParsedTrailer, Arc<LayoutDictResolver>)> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentBasePackRef missing object".to_string(),
        )
    })?;
    if footer_bytes.len() != pack.footer_size_bytes as usize {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Footer byte length {} != footer_size_bytes {}",
                footer_bytes.len(),
                pack.footer_size_bytes
            ),
        ));
    }
    let trailer_start = footer_bytes.len() - SST_TRAILER_LEN;
    let trailer = parse_trailer(
        &footer_bytes[trailer_start..],
        obj.file_size_bytes,
        pack.footer_size_bytes,
        SstPackRole::FragmentBase,
        path,
    )?;
    if trailer.leaf_count as usize != expected_leaf_count {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentBase trailer leaf_count ({}) != l2_leaves count ({expected_leaf_count})",
                trailer.leaf_count
            ),
        ));
    }
    let dict = decode_layout_dict(footer_bytes, &trailer, path)?;
    Ok((trailer, dict))
}

/// Parse and validate a `fragment_delta` pack footer suffix
/// (`[LayoutDictionary?][FragmentDeltaLeafDirectory][RoaringFilter?][trailer]`).
pub fn parse_frag_delta_footer(
    footer_bytes: &[u8],
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
    next_row_id: Option<u64>,
    path: &Path,
) -> Result<(ParsedTrailer, Arc<CachedFragmentDeltaMeta>)> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentDeltaPackRef missing object".to_string(),
        )
    })?;
    if footer_bytes.len() != pack.footer_size_bytes as usize {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Footer byte length {} != footer_size_bytes {}",
                footer_bytes.len(),
                pack.footer_size_bytes
            ),
        ));
    }
    let trailer_start = footer_bytes.len() - SST_TRAILER_LEN;
    let trailer = parse_trailer(
        &footer_bytes[trailer_start..],
        obj.file_size_bytes,
        pack.footer_size_bytes,
        SstPackRole::FragmentDelta { require_filter },
        path,
    )?;

    let dict = decode_layout_dict(footer_bytes, &trailer, path)?;
    let has_dictionary = trailer.dict_length > 0;

    let dir_start = trailer.dict_length as usize;
    let dir_end = dir_start + trailer.dir_length as usize;
    let dir_raw = zstd_decompress_single_frame(
        &footer_bytes[dir_start..dir_end],
        path,
        "FragmentDeltaLeafDirectory",
    )?;
    let pb_dir: pb::FragmentDeltaLeafDirectory =
        decode_strict_envelope(&dir_raw, &[1, 2], "FragmentDeltaLeafDirectory")?;

    if pb_dir.entries.len() != trailer.leaf_count as usize {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentDeltaLeafDirectory entries ({}) != trailer leaf_count ({})",
                pb_dir.entries.len(),
                trailer.leaf_count
            ),
        ));
    }

    let pack_bounds = RowIdBounds::from_pb(
        pack.row_id_bounds,
        next_row_id,
        "FragmentDeltaPackRef.row_id_bounds",
    )?;
    let mut leaf_end = 0u64;
    let mut prev_max: Option<u64> = None;
    let mut sum_delta = 0i64;
    let mut any_leaf_unknown = false;
    for (idx, entry) in pb_dir.entries.iter().enumerate() {
        if entry.length == 0 || entry.offset != leaf_end {
            return Err(Error::corrupt_file(
                path.clone(),
                format!("FragmentDeltaLeafEntry[{idx}] non-contiguous byte range"),
            ));
        }
        leaf_end = leaf_end
            .checked_add(u64::from(entry.length))
            .ok_or_else(|| Error::corrupt_file(path.clone(), "leaf offset overflow".to_string()))?;
        if entry.min_fragment_id > entry.max_fragment_id
            || entry.max_fragment_id > u64::from(u32::MAX)
            || prev_max.is_some_and(|p| p >= entry.min_fragment_id)
        {
            return Err(Error::corrupt_file(
                path.clone(),
                format!("FragmentDeltaLeafEntry[{idx}] invalid or overlapping fragment_id bounds"),
            ));
        }
        prev_max = Some(entry.max_fragment_id);
        sum_delta = sum_delta
            .checked_add(entry.visible_rows_delta)
            .ok_or_else(|| {
                Error::corrupt_file(path.clone(), "visible_rows_delta overflow".to_string())
            })?;
        let leaf_bounds = RowIdBounds::from_pb(
            entry.row_id_bounds,
            next_row_id,
            &format!("FragmentDeltaLeafEntry[{idx}].row_id_bounds"),
        )?;
        if leaf_bounds == RowIdBounds::Unknown {
            any_leaf_unknown = true;
        }
        if !pack_bounds.contains_bounds(leaf_bounds) {
            return Err(Error::corrupt_file(
                path.clone(),
                format!("FragmentDeltaPackRef row_id_bounds does not contain leaf[{idx}] bounds"),
            ));
        }
    }
    if any_leaf_unknown && pack_bounds != RowIdBounds::Unknown {
        return Err(Error::corrupt_file(
            path.clone(),
            "FragmentDeltaPackRef row_id_bounds must be absent when any leaf has absent bounds"
                .to_string(),
        ));
    }
    if leaf_end != trailer.footer_offset {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentDelta leaves end ({leaf_end}) != footer_offset ({})",
                trailer.footer_offset
            ),
        ));
    }
    let first = pb_dir.entries.first().unwrap();
    let last = pb_dir.entries.last().unwrap();
    if first.min_fragment_id != pack.min_fragment_id
        || last.max_fragment_id != pack.max_fragment_id
        || sum_delta != pack.visible_rows_delta
    {
        return Err(Error::corrupt_file(
            path.clone(),
            "FragmentDeltaLeafDirectory bounds or visible_rows_delta disagree with FragmentDeltaPackRef"
                .to_string(),
        ));
    }

    let removed_fragment_ids = if pb_dir.removed_fragment_ids.is_empty() {
        RoaringBitmap::new()
    } else {
        let bm = decode_roaring_bitmap_strict(
            &pb_dir.removed_fragment_ids,
            "FragmentDeltaLeafDirectory.removed_fragment_ids",
        )?;
        if bm.is_empty() {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDeltaLeafDirectory.removed_fragment_ids must be empty bytes when no fragments are removed"
                    .to_string(),
            ));
        }
        bm
    };

    let frag_filter = if trailer.filter_length > 0 {
        let filter_end = dir_end + trailer.filter_length as usize;
        let filter =
            decode_roaring_bitmap_strict(&footer_bytes[dir_end..filter_end], "SST Roaring filter")?;
        if filter.len() != pack.num_entries {
            return Err(Error::corrupt_file(
                path.clone(),
                format!(
                    "FragmentDelta Roaring filter cardinality ({}) != num_entries ({})",
                    filter.len(),
                    pack.num_entries
                ),
            ));
        }
        if filter.min().map(u64::from) != Some(pack.min_fragment_id)
            || filter.max().map(u64::from) != Some(pack.max_fragment_id)
        {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta Roaring filter min/max disagrees with pack fragment_id bounds"
                    .to_string(),
            ));
        }
        if !removed_fragment_ids.is_subset(&filter) {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta removed_fragment_ids is not a subset of Roaring filter".to_string(),
            ));
        }
        Some(filter)
    } else {
        None
    };

    let meta = Arc::new(CachedFragmentDeltaMeta {
        layout_dict: dict,
        has_dictionary,
        entries: pb_dir.entries,
        removed_fragment_ids,
        frag_filter,
    });
    Ok((trailer, meta))
}

/// Parse and validate an `index_base` or `index_delta` pack footer suffix
/// (`[IndexLeafDirectory][trailer]`).
pub fn parse_idx_footer(
    footer_bytes: &[u8],
    pack: &pb::IndexPackRef,
    role: SstPackRole,
    path: &Path,
) -> Result<(ParsedTrailer, Arc<CachedIndexMeta>)> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(path.clone(), "IndexPackRef missing object".to_string())
    })?;
    if footer_bytes.len() != pack.footer_size_bytes as usize {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Footer byte length {} != footer_size_bytes {}",
                footer_bytes.len(),
                pack.footer_size_bytes
            ),
        ));
    }
    let trailer_start = footer_bytes.len() - SST_TRAILER_LEN;
    let trailer = parse_trailer(
        &footer_bytes[trailer_start..],
        obj.file_size_bytes,
        pack.footer_size_bytes,
        role,
        path,
    )?;
    let dir_raw = zstd_decompress_single_frame(
        &footer_bytes[0..trailer.dir_length as usize],
        path,
        "IndexLeafDirectory",
    )?;
    let pb_dir: pb::IndexLeafDirectory =
        decode_strict_envelope(&dir_raw, &[1], "IndexLeafDirectory")?;

    if pb_dir.entries.len() != trailer.leaf_count as usize {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "IndexLeafDirectory entries ({}) != trailer leaf_count ({})",
                pb_dir.entries.len(),
                trailer.leaf_count
            ),
        ));
    }

    let mut leaf_end = 0u64;
    let mut prev_max: Option<&[u8]> = None;
    for (idx, entry) in pb_dir.entries.iter().enumerate() {
        if entry.length == 0 || entry.offset != leaf_end {
            return Err(Error::corrupt_file(
                path.clone(),
                format!("IndexLeafEntry[{idx}] non-contiguous byte range"),
            ));
        }
        leaf_end = leaf_end
            .checked_add(u64::from(entry.length))
            .ok_or_else(|| Error::corrupt_file(path.clone(), "leaf offset overflow".to_string()))?;
        validate_index_key(&entry.min_key, &format!("IndexLeafEntry[{idx}].min_key"))?;
        validate_index_key(&entry.max_key, &format!("IndexLeafEntry[{idx}].max_key"))?;
        if entry.min_key > entry.max_key || prev_max.is_some_and(|p| p >= entry.min_key.as_slice())
        {
            return Err(Error::corrupt_file(
                path.clone(),
                format!("IndexLeafEntry[{idx}] invalid or overlapping index key bounds"),
            ));
        }
        prev_max = Some(entry.max_key.as_slice());
    }
    if leaf_end != trailer.footer_offset {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Index leaves end ({leaf_end}) != footer_offset ({})",
                trailer.footer_offset
            ),
        ));
    }
    let first = pb_dir.entries.first().unwrap();
    let last = pb_dir.entries.last().unwrap();
    if first.min_key != pack.min_key || last.max_key != pack.max_key {
        return Err(Error::corrupt_file(
            path.clone(),
            "IndexLeafDirectory key bounds disagree with IndexPackRef".to_string(),
        ));
    }

    Ok((
        trailer,
        Arc::new(CachedIndexMeta {
            entries: pb_dir.entries,
        }),
    ))
}

async fn get_range_checked(
    store: &Storage,
    path: &Path,
    range: Range<u64>,
    file_size: Option<u64>,
    caches: SstReadCaches<'_>,
) -> Result<bytes::Bytes> {
    let expected = (range.end - range.start) as usize;
    let reader = store.open_range_reader(path, file_size).await?;
    let bytes = reader.get_range_u64(range).await?;
    if bytes.len() != expected {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Short range read: got {} bytes, expected {expected}",
                bytes.len()
            ),
        ));
    }
    if let Some(diag) = caches.diagnostics() {
        LsmReadDiagnostics::inc(&diag.range_reads);
        LsmReadDiagnostics::add(&diag.range_bytes, expected as u64);
    }
    Ok(bytes)
}

async fn get_whole_checked(
    store: &Storage,
    path: &Path,
    expected_size: u64,
    caches: SstReadCaches<'_>,
) -> Result<bytes::Bytes> {
    let bytes = store.read_object(path).await?.bytes().await?;
    if bytes.len() as u64 != expected_size {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "SST file size mismatch: stored {} bytes, ref claims {expected_size}",
                bytes.len()
            ),
        ));
    }
    if let Some(diag) = caches.diagnostics() {
        LsmReadDiagnostics::inc(&diag.whole_pack_reads);
        LsmReadDiagnostics::add(&diag.whole_pack_bytes, expected_size);
    }
    Ok(bytes)
}

/// Fetch and cache the `LayoutDictionary` of an L2 `fragment_base` pack in 1 RTT via its footer suffix.
pub async fn fetch_frag_base_pack_dict_cached<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    expected_leaf_count: usize,
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Arc<LayoutDictResolver>> {
    let caches = cache.into();
    if let Some(hit) = caches.get_snapshot_pack_dict(store, path) {
        return Ok(hit);
    }
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentBasePackRef missing object".to_string(),
        )
    })?;
    let footer_offset = obj
        .file_size_bytes
        .checked_sub(u64::from(pack.footer_size_bytes))
        .ok_or_else(|| {
            Error::corrupt_file(
                path.clone(),
                "footer_size_bytes exceeds file size".to_string(),
            )
        })?;
    let _guard = if let Some(lock) =
        caches.range_load_lock(store, path, footer_offset, pack.footer_size_bytes)
    {
        let g = lock.lock_owned().await;
        if let Some(hit) = caches.get_pack_dict(store, path) {
            return Ok(hit);
        }
        Some(g)
    } else if let Some(hit) = caches.get_session_pack_dict(store, path) {
        return Ok(hit);
    } else {
        None
    };
    let footer_bytes = get_range_checked(
        store,
        path,
        footer_offset..obj.file_size_bytes,
        Some(obj.file_size_bytes),
        caches,
    )
    .await?;
    let (_, dict) = parse_frag_base_footer(&footer_bytes, pack, expected_leaf_count, path)?;
    caches.insert_pack_dict(store, path, Arc::clone(&dict));
    Ok(dict)
}

/// Packs at or below this size are read in a single whole-object GET when the pack
/// `LayoutDictionary` is cold, avoiding a second range GET for the leaf payload.
/// Larger packs use parallel 1-RTT range GETs (`footer` + `leaf`).
const SMALL_PACK_WHOLE_READ_BYTES: u64 = 64 * 1024;

/// Fetch and cache one decoded Arrow IPC leaf batch by byte range.
pub async fn fetch_leaf_batch_cached<'a>(
    store: &Storage,
    path: &Path,
    offset: u64,
    length: u32,
    file_size: Option<u64>,
    kind: LeafSchemaKind,
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Arc<RecordBatch>> {
    let caches = cache.into();
    if let Some(hit) = caches.get_snapshot_leaf(store, path, offset, length) {
        return Ok(hit);
    }
    let _guard = if let Some(lock) = caches.range_load_lock(store, path, offset, length) {
        let g = lock.lock_owned().await;
        if let Some(hit) = caches.get_leaf(store, path, offset, length) {
            return Ok(hit);
        }
        Some(g)
    } else if let Some(hit) = caches.get_session_leaf(store, path, offset, length) {
        return Ok(hit);
    } else {
        None
    };
    let end = offset
        .checked_add(u64::from(length))
        .ok_or_else(|| Error::corrupt_file(path.clone(), "leaf byte range overflow".to_string()))?;
    let bytes = get_range_checked(store, path, offset..end, file_size, caches).await?;
    let batch = Arc::new(decode_leaf_ipc_batch(&bytes, kind)?);
    if let Some(diag) = caches.diagnostics() {
        LsmReadDiagnostics::inc(&diag.ipc_decodes);
    }
    caches.insert_leaf(store, path, offset, length, Arc::clone(&batch));
    Ok(batch)
}

fn decode_leaf_from_whole_pack_cached(
    raw: &[u8],
    store: &Storage,
    path: &Path,
    leaf: &pb::FragmentLeafPointer,
    caches: SstReadCaches<'_>,
) -> Result<Arc<RecordBatch>> {
    if let Some(hit) = caches.get_leaf(store, path, leaf.offset, leaf.length) {
        validate_frag_base_batch_against_ptr(&hit, leaf)?;
        return Ok(hit);
    }
    let start = usize::try_from(leaf.offset)
        .map_err(|_| Error::corrupt_file(path.clone(), "leaf offset overflows usize"))?;
    let end = start
        .checked_add(leaf.length as usize)
        .filter(|&e| e <= raw.len())
        .ok_or_else(|| {
            Error::corrupt_file(path.clone(), "leaf byte range exceeds pack file size")
        })?;
    let batch = Arc::new(decode_leaf_ipc_batch(
        &raw[start..end],
        LeafSchemaKind::FragmentBase,
    )?);
    validate_frag_base_batch_against_ptr(&batch, leaf)?;
    if let Some(diag) = caches.diagnostics() {
        LsmReadDiagnostics::inc(&diag.ipc_decodes);
    }
    caches.insert_leaf(store, path, leaf.offset, leaf.length, Arc::clone(&batch));
    Ok(batch)
}

async fn fetch_small_frag_base_pack_cold(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    expected_leaf_count: usize,
    leaves: &[&pb::FragmentLeafPointer],
    caches: SstReadCaches<'_>,
) -> Result<(Arc<LayoutDictResolver>, Vec<Arc<RecordBatch>>)> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentBasePackRef missing object".to_string(),
        )
    })?;
    let footer_offset = obj
        .file_size_bytes
        .checked_sub(u64::from(pack.footer_size_bytes))
        .ok_or_else(|| {
            Error::corrupt_file(
                path.clone(),
                "footer_size_bytes exceeds file size".to_string(),
            )
        })?;
    let _guard = if let Some(lock) = caches.pack_load_lock(store, path) {
        let g = lock.lock_owned().await;
        if let Some(dict) = caches.get_snapshot_pack_dict(store, path) {
            let mut hits = Vec::with_capacity(leaves.len());
            let mut all_hit = true;
            for &leaf in leaves {
                if let Some(batch) = caches.get_snapshot_leaf(store, path, leaf.offset, leaf.length)
                {
                    validate_frag_base_batch_against_ptr(&batch, leaf)?;
                    hits.push(batch);
                } else {
                    all_hit = false;
                    break;
                }
            }
            if all_hit {
                return Ok((dict, hits));
            }
        }
        Some(g)
    } else {
        None
    };
    let raw = get_whole_checked(store, path, obj.file_size_bytes, caches).await?;
    let (_, dict) = parse_frag_base_footer(
        &raw[footer_offset as usize..],
        pack,
        expected_leaf_count,
        path,
    )?;
    caches.insert_pack_dict(store, path, Arc::clone(&dict));
    let mut batches = Vec::with_capacity(leaves.len());
    for &leaf in leaves {
        batches.push(decode_leaf_from_whole_pack_cached(
            &raw, store, path, leaf, caches,
        )?);
    }
    Ok((dict, batches))
}

/// Fetch one L2 `fragment_base` leaf + its pack `LayoutDictionary` (1 whole-pack GET for small
/// cold packs, parallel 1-RTT range GETs for large cold packs, and leaf-only GET when dict is warm).
pub async fn fetch_frag_base_leaf_cached<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    expected_leaf_count: usize,
    leaf: &pb::FragmentLeafPointer,
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<(Arc<LayoutDictResolver>, Arc<RecordBatch>)> {
    let caches = cache.into();
    let file_size = pack.object.as_ref().map(|o| o.file_size_bytes);
    if let Some(dict) = caches.get_pack_dict(store, path) {
        let batch = fetch_leaf_batch_cached(
            store,
            path,
            leaf.offset,
            leaf.length,
            file_size,
            LeafSchemaKind::FragmentBase,
            caches,
        )
        .await?;
        validate_frag_base_batch_against_ptr(&batch, leaf)?;
        return Ok((dict, batch));
    }
    if file_size.unwrap_or(u64::MAX) <= SMALL_PACK_WHOLE_READ_BYTES {
        let (dict, mut batches) = fetch_small_frag_base_pack_cold(
            store,
            path,
            pack,
            expected_leaf_count,
            &[leaf],
            caches,
        )
        .await?;
        return Ok((dict, batches.pop().expect("one leaf requested")));
    }
    let (dict, batch) = tokio::try_join!(
        fetch_frag_base_pack_dict_cached(store, path, pack, expected_leaf_count, caches),
        fetch_leaf_batch_cached(
            store,
            path,
            leaf.offset,
            leaf.length,
            file_size,
            LeafSchemaKind::FragmentBase,
            caches
        ),
    )?;
    validate_frag_base_batch_against_ptr(&batch, leaf)?;
    Ok((dict, batch))
}

/// Fetch one or more L2 `fragment_base` leaves from a single pack (1 whole-pack GET for small
/// cold packs, parallel 1-RTT range GETs for large cold packs, leaf-only GETs when dict is warm).
pub async fn fetch_frag_base_leaves_in_pack<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    expected_leaf_count: usize,
    leaves: &[&pb::FragmentLeafPointer],
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<(Arc<LayoutDictResolver>, Vec<Arc<RecordBatch>>)> {
    if leaves.is_empty() {
        return Ok((Arc::new(LayoutDictResolver::default()), Vec::new()));
    }
    let caches = cache.into();
    let file_size = pack.object.as_ref().map(|o| o.file_size_bytes);
    if let Some(dict) = caches.get_pack_dict(store, path) {
        let batches = futures::future::try_join_all(leaves.iter().map(|&leaf| async move {
            let batch = fetch_leaf_batch_cached(
                store,
                path,
                leaf.offset,
                leaf.length,
                file_size,
                LeafSchemaKind::FragmentBase,
                caches,
            )
            .await?;
            validate_frag_base_batch_against_ptr(&batch, leaf)?;
            Ok::<_, Error>(batch)
        }))
        .await?;
        return Ok((dict, batches));
    }
    if file_size.is_some_and(|sz| sz <= SMALL_PACK_WHOLE_READ_BYTES) {
        return fetch_small_frag_base_pack_cold(
            store,
            path,
            pack,
            expected_leaf_count,
            leaves,
            caches,
        )
        .await;
    }
    let dict_fut = fetch_frag_base_pack_dict_cached(store, path, pack, expected_leaf_count, caches);
    let leaves_fut = futures::future::try_join_all(leaves.iter().map(|&leaf| async move {
        let batch = fetch_leaf_batch_cached(
            store,
            path,
            leaf.offset,
            leaf.length,
            file_size,
            LeafSchemaKind::FragmentBase,
            caches,
        )
        .await?;
        validate_frag_base_batch_against_ptr(&batch, leaf)?;
        Ok::<_, Error>(batch)
    }));
    tokio::try_join!(dict_fut, leaves_fut)
}

/// Batched point lookup of `(leaf, requested_ids)` within one L2 `fragment_base` pack.
pub async fn lookup_frag_base_pack_ids<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    expected_leaf_count: usize,
    requests: &[(&pb::FragmentLeafPointer, Vec<u64>)],
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Vec<(u64, Option<Fragment>)>> {
    if requests.is_empty() {
        return Ok(Vec::new());
    }
    let leaf_ptrs: Vec<&pb::FragmentLeafPointer> = requests.iter().map(|(l, _)| *l).collect();
    let (dict, batches) = fetch_frag_base_leaves_in_pack(
        store,
        path,
        pack,
        expected_leaf_count,
        &leaf_ptrs,
        cache.into(),
    )
    .await?;

    let mut out = Vec::new();
    for ((_, ids), batch) in requests.iter().zip(batches.iter()) {
        for &id in ids {
            let frag = lookup_frag_base_batch_by_id(batch, id, &dict)?;
            out.push((id, frag));
        }
    }
    Ok(out)
}

/// Fetch and cache a `fragment_delta` pack's footer metadata in 1 RTT.
pub async fn fetch_frag_delta_meta_cached<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
    next_row_id: Option<u64>,
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Arc<CachedFragmentDeltaMeta>> {
    let caches = cache.into();
    if let Some(hit) = caches.get_snapshot_frag_delta_meta(store, path) {
        if require_filter && hit.frag_filter.is_none() {
            return Err(Error::corrupt_file(
                path.clone(),
                "Spilled L0 FragmentDelta pack is missing required Roaring filter".to_string(),
            ));
        }
        return Ok(hit);
    }
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentDeltaPackRef missing object".to_string(),
        )
    })?;
    let footer_offset = obj
        .file_size_bytes
        .checked_sub(u64::from(pack.footer_size_bytes))
        .ok_or_else(|| {
            Error::corrupt_file(
                path.clone(),
                "footer_size_bytes exceeds file size".to_string(),
            )
        })?;
    let _guard = if let Some(lock) =
        caches.range_load_lock(store, path, footer_offset, pack.footer_size_bytes)
    {
        let g = lock.lock_owned().await;
        if let Some(hit) = caches.get_frag_delta_meta(store, path) {
            if require_filter && hit.frag_filter.is_none() {
                return Err(Error::corrupt_file(
                    path.clone(),
                    "Spilled L0 FragmentDelta pack is missing required Roaring filter".to_string(),
                ));
            }
            return Ok(hit);
        }
        Some(g)
    } else if let Some(hit) = caches.get_session_frag_delta_meta(store, path) {
        if require_filter && hit.frag_filter.is_none() {
            return Err(Error::corrupt_file(
                path.clone(),
                "Spilled L0 FragmentDelta pack is missing required Roaring filter".to_string(),
            ));
        }
        return Ok(hit);
    } else {
        None
    };
    let footer_bytes = get_range_checked(
        store,
        path,
        footer_offset..obj.file_size_bytes,
        Some(obj.file_size_bytes),
        caches,
    )
    .await?;
    let (_, meta) =
        parse_frag_delta_footer(&footer_bytes, pack, require_filter, next_row_id, path)?;
    caches.insert_frag_delta_meta(store, path, Arc::clone(&meta));
    Ok(meta)
}

/// Fetch and cache an index pack's footer metadata in 1 RTT.
pub async fn fetch_idx_meta_cached<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::IndexPackRef,
    role: SstPackRole,
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Arc<CachedIndexMeta>> {
    let caches = cache.into();
    if let Some(hit) = caches.get_snapshot_idx_meta(store, path) {
        return Ok(hit);
    }
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(path.clone(), "IndexPackRef missing object".to_string())
    })?;
    let footer_offset = obj
        .file_size_bytes
        .checked_sub(u64::from(pack.footer_size_bytes))
        .ok_or_else(|| {
            Error::corrupt_file(
                path.clone(),
                "footer_size_bytes exceeds file size".to_string(),
            )
        })?;
    let _guard = if let Some(lock) =
        caches.range_load_lock(store, path, footer_offset, pack.footer_size_bytes)
    {
        let g = lock.lock_owned().await;
        if let Some(hit) = caches.get_idx_meta(store, path) {
            return Ok(hit);
        }
        Some(g)
    } else if let Some(hit) = caches.get_session_idx_meta(store, path) {
        return Ok(hit);
    } else {
        None
    };
    let footer_bytes = get_range_checked(
        store,
        path,
        footer_offset..obj.file_size_bytes,
        Some(obj.file_size_bytes),
        caches,
    )
    .await?;
    let (_, meta) = parse_idx_footer(&footer_bytes, pack, role, path)?;
    caches.insert_idx_meta(store, path, Arc::clone(&meta));
    Ok(meta)
}

fn try_read_cached_frag_base_pack(
    caches: SstReadCaches<'_>,
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    pack_leaves: &[&pb::FragmentLeafPointer],
) -> Result<Option<Vec<Fragment>>> {
    let Some(dict) = caches.get_pack_dict(store, path) else {
        return Ok(None);
    };
    let mut cached = Vec::with_capacity(pack_leaves.len());
    for &leaf in pack_leaves {
        let Some(batch) = caches.get_leaf(store, path, leaf.offset, leaf.length) else {
            return Ok(None);
        };
        cached.push((leaf, batch));
    }
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    for (leaf, batch) in cached {
        validate_frag_base_batch_against_ptr(&batch, leaf)?;
        out.extend(materialize_frag_base_batch(&batch, &dict)?);
    }
    if out.len() as u64 != pack.num_entries {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentBase pack decoded {} fragments != pack.num_entries {}",
                out.len(),
                pack.num_entries
            ),
        ));
    }
    Ok(Some(out))
}

/// Read an entire L2 `fragment_base` pack (reusing `SstCache` with 0 GETs when all leaves
/// and pack dictionary are already cached; otherwise 1 single-flight whole-object GET),
/// validating trailer, dict, every leaf pointer, and exact `pack.num_entries`.
pub async fn read_whole_frag_base_pack<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentBasePackRef,
    pack_leaves: &[&pb::FragmentLeafPointer],
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Vec<Fragment>> {
    let caches = cache.into();
    let _in_flight_guard = if let Some(lock) = caches.pack_load_lock(store, path) {
        if let Some(hit) = try_read_cached_frag_base_pack(caches, store, path, pack, pack_leaves)? {
            return Ok(hit);
        }
        let guard = lock.lock_owned().await;
        if let Some(hit) = try_read_cached_frag_base_pack(caches, store, path, pack, pack_leaves)? {
            return Ok(hit);
        }
        Some(guard)
    } else {
        None
    };
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentBasePackRef missing object".to_string(),
        )
    })?;
    let raw = get_whole_checked(store, path, obj.file_size_bytes, caches).await?;
    let footer_start = raw.len() - pack.footer_size_bytes as usize;
    let (_, dict) = parse_frag_base_footer(&raw[footer_start..], pack, pack_leaves.len(), path)?;
    caches.insert_pack_dict(store, path, Arc::clone(&dict));
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    for leaf in pack_leaves {
        let start = leaf.offset as usize;
        let end = start + leaf.length as usize;
        let batch = Arc::new(decode_leaf_ipc_batch(
            &raw[start..end],
            LeafSchemaKind::FragmentBase,
        )?);
        validate_frag_base_batch_against_ptr(&batch, leaf)?;
        if let Some(diag) = caches.diagnostics() {
            LsmReadDiagnostics::inc(&diag.ipc_decodes);
        }
        caches.insert_leaf(store, path, leaf.offset, leaf.length, Arc::clone(&batch));
        out.extend(materialize_frag_base_batch(&batch, &dict)?);
    }
    if out.len() as u64 != pack.num_entries {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentBase pack decoded {} fragments != pack.num_entries {}",
                out.len(),
                pack.num_entries
            ),
        ));
    }
    Ok(out)
}

fn try_read_cached_frag_delta_pack(
    caches: SstReadCaches<'_>,
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
) -> Result<Option<Vec<pb::FragmentDeltaAction>>> {
    let Some(meta) = caches.get_frag_delta_meta(store, path) else {
        return Ok(None);
    };
    if require_filter && meta.frag_filter.is_none() {
        return Ok(None);
    }
    let mut cached = Vec::with_capacity(meta.entries.len());
    for entry in &meta.entries {
        let Some(batch) = caches.get_leaf(store, path, entry.offset, entry.length) else {
            return Ok(None);
        };
        cached.push(batch);
    }
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    for batch in cached {
        out.extend(materialize_frag_delta_batch(
            &batch,
            &meta.layout_dict,
            meta.has_dictionary,
        )?);
    }
    if out.len() as u64 != pack.num_entries {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentDelta pack decoded {} actions != pack.num_entries {}",
                out.len(),
                pack.num_entries
            ),
        ));
    }
    Ok(Some(out))
}

/// Read an entire `fragment_delta` pack (reusing `SstCache` with 0 GETs when footer metadata
/// and all leaves are already cached; otherwise 1 single-flight whole-object GET), validating
/// footer, leaves, exact Roaring filter equality, and exact `removed_fragment_ids` equality.
pub async fn read_whole_frag_delta_pack<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
    next_row_id: Option<u64>,
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Vec<pb::FragmentDeltaAction>> {
    let caches = cache.into();
    let _in_flight_guard = if let Some(lock) = caches.pack_load_lock(store, path) {
        if let Some(hit) =
            try_read_cached_frag_delta_pack(caches, store, path, pack, require_filter)?
        {
            return Ok(hit);
        }
        let guard = lock.lock_owned().await;
        if let Some(hit) =
            try_read_cached_frag_delta_pack(caches, store, path, pack, require_filter)?
        {
            return Ok(hit);
        }
        Some(guard)
    } else {
        None
    };
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(
            path.clone(),
            "FragmentDeltaPackRef missing object".to_string(),
        )
    })?;
    let raw = get_whole_checked(store, path, obj.file_size_bytes, caches).await?;
    let footer_start = raw.len() - pack.footer_size_bytes as usize;
    let (_, meta) = parse_frag_delta_footer(
        &raw[footer_start..],
        pack,
        require_filter,
        next_row_id,
        path,
    )?;
    caches.insert_frag_delta_meta(store, path, Arc::clone(&meta));

    let mut out = Vec::with_capacity(pack.num_entries as usize);
    let mut actual_touched = RoaringBitmap::new();
    let mut actual_removed = RoaringBitmap::new();

    for entry in &meta.entries {
        let start = entry.offset as usize;
        let end = start + entry.length as usize;
        let batch = Arc::new(decode_leaf_ipc_batch(
            &raw[start..end],
            LeafSchemaKind::FragmentDelta,
        )?);
        if let Some(diag) = caches.diagnostics() {
            LsmReadDiagnostics::inc(&diag.ipc_decodes);
        }
        caches.insert_leaf(store, path, entry.offset, entry.length, Arc::clone(&batch));
        let actions = materialize_frag_delta_batch(&batch, &meta.layout_dict, meta.has_dictionary)?;
        if actions.first().map(|a| a.fragment_id) != Some(entry.min_fragment_id)
            || actions.last().map(|a| a.fragment_id) != Some(entry.max_fragment_id)
        {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta leaf min/max fragment_id disagrees with FragmentDeltaLeafEntry"
                    .to_string(),
            ));
        }
        let leaf_delta: i64 = actions
            .iter()
            .try_fold(0i64, |acc, a| acc.checked_add(a.visible_rows_delta))
            .ok_or_else(|| {
                Error::corrupt_file(path.clone(), "leaf visible_rows_delta overflow".to_string())
            })?;
        if leaf_delta != entry.visible_rows_delta {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta leaf visible_rows_delta sum disagrees with directory".to_string(),
            ));
        }
        for act in &actions {
            let id_u32 = u32::try_from(act.fragment_id).map_err(|_| {
                Error::corrupt_file(path.clone(), "fragment_id exceeds u32::MAX".to_string())
            })?;
            actual_touched.insert(id_u32);
            if matches!(
                act.action,
                Some(pb::fragment_delta_action::Action::RemoveFragment(_))
            ) {
                actual_removed.insert(id_u32);
            }
        }
        out.extend(actions);
    }

    if out.len() as u64 != pack.num_entries {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentDelta pack decoded {} actions != pack.num_entries {}",
                out.len(),
                pack.num_entries
            ),
        ));
    }
    if let Some(filter) = &meta.frag_filter
        && *filter != actual_touched
    {
        return Err(Error::corrupt_file(
            path.clone(),
            "FragmentDelta Roaring filter disagrees with exact touched fragment IDs".to_string(),
        ));
    }
    if meta.removed_fragment_ids != actual_removed {
        return Err(Error::corrupt_file(
            path.clone(),
            "FragmentDeltaLeafDirectory.removed_fragment_ids disagrees with exact remove_fragment actions"
                .to_string(),
        ));
    }
    Ok(out)
}

type DecodedIdxEntries<T> = Vec<(Vec<u8>, T)>;

fn try_read_cached_idx_pack<T>(
    caches: SstReadCaches<'_>,
    store: &Storage,
    path: &Path,
    pack: &pb::IndexPackRef,
    decode_batch: &impl Fn(&RecordBatch) -> Result<DecodedIdxEntries<T>>,
) -> Result<Option<DecodedIdxEntries<T>>> {
    let Some(meta) = caches.get_idx_meta(store, path) else {
        return Ok(None);
    };
    let mut cached = Vec::with_capacity(meta.entries.len());
    for entry in &meta.entries {
        let Some(batch) = caches.get_leaf(store, path, entry.offset, entry.length) else {
            return Ok(None);
        };
        cached.push(batch);
    }
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    for batch in cached {
        out.extend(decode_batch(&batch)?);
    }
    if out.len() as u64 != pack.num_entries {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Index pack decoded {} entries != pack.num_entries {}",
                out.len(),
                pack.num_entries
            ),
        ));
    }
    Ok(Some(out))
}

/// Read an entire `index_base` or `index_delta` pack (reusing `SstCache` with 0 GETs when
/// footer metadata and all leaves are already cached; otherwise 1 single-flight whole-object GET).
pub async fn read_whole_idx_pack<'a, T>(
    store: &Storage,
    path: &Path,
    pack: &pb::IndexPackRef,
    role: SstPackRole,
    cache: impl Into<SstReadCaches<'a>>,
    decode_batch: impl Fn(&RecordBatch) -> Result<Vec<(Vec<u8>, T)>>,
) -> Result<Vec<(Vec<u8>, T)>> {
    let kind = match role {
        SstPackRole::IndexBase => LeafSchemaKind::IndexBase,
        SstPackRole::IndexDelta => LeafSchemaKind::IndexDelta,
        _ => {
            return Err(Error::internal(
                "read_whole_idx_pack called with non-index role".to_string(),
            ));
        }
    };
    let caches = cache.into();
    let _in_flight_guard = if let Some(lock) = caches.pack_load_lock(store, path) {
        if let Some(hit) = try_read_cached_idx_pack(caches, store, path, pack, &decode_batch)? {
            return Ok(hit);
        }
        let guard = lock.lock_owned().await;
        if let Some(hit) = try_read_cached_idx_pack(caches, store, path, pack, &decode_batch)? {
            return Ok(hit);
        }
        Some(guard)
    } else {
        None
    };
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file(path.clone(), "IndexPackRef missing object".to_string())
    })?;
    let raw = get_whole_checked(store, path, obj.file_size_bytes, caches).await?;
    let footer_start = raw.len() - pack.footer_size_bytes as usize;
    let (_, meta) = parse_idx_footer(&raw[footer_start..], pack, role, path)?;
    caches.insert_idx_meta(store, path, Arc::clone(&meta));
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    for entry in &meta.entries {
        let start = entry.offset as usize;
        let end = start + entry.length as usize;
        let batch = Arc::new(decode_leaf_ipc_batch(&raw[start..end], kind)?);
        if let Some(diag) = caches.diagnostics() {
            LsmReadDiagnostics::inc(&diag.ipc_decodes);
        }
        caches.insert_leaf(store, path, entry.offset, entry.length, Arc::clone(&batch));
        let rows = decode_batch(&batch)?;
        if rows.first().map(|(k, _)| k.as_slice()) != Some(entry.min_key.as_slice())
            || rows.last().map(|(k, _)| k.as_slice()) != Some(entry.max_key.as_slice())
        {
            return Err(Error::corrupt_file(
                path.clone(),
                "Index leaf min/max key disagrees with IndexLeafEntry".to_string(),
            ));
        }
        out.extend(rows);
    }
    if out.len() as u64 != pack.num_entries {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Index pack decoded {} entries != pack.num_entries {}",
                out.len(),
                pack.num_entries
            ),
        ));
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::num::NonZero;

    use lance_file::version::ConcreteFileVersion;
    use prost::Message;

    use super::super::super::arrow_leaf::{encode_frag_base_leaf_ipc, encode_frag_delta_leaf_ipc};
    use super::super::super::codec::{
        LayoutDictBuilder, encode_roaring_bitmap, make_remove_frag_action, make_upsert_frag_action,
    };
    use super::super::{SstCache, zstd_compress_single_frame};
    use super::*;
    use crate::format::DataFile;

    fn sample_fragment(id: u64) -> Fragment {
        let mut df = DataFile::new(
            format!("{id:08x}.lance"),
            vec![0, 1],
            vec![0, 1],
            ConcreteFileVersion::V2_2,
            NonZero::new(4096),
            None,
        );
        df.file_metadata_size_bytes = NonZero::new(128);
        Fragment {
            id,
            files: vec![df],
            deletion_file: None,
            physical_rows: Some(100),
            row_id_meta: None,
            created_at_version_meta: None,
            last_updated_at_version_meta: None,
            overlays: vec![],
            clustering_id: None,
            metadata: HashMap::new(),
        }
    }

    fn append_trailer(
        buf: &mut Vec<u8>,
        dict: (u64, u32),
        dir: (u64, u32),
        filter: (u64, u32),
        leaf_count: u32,
        pack_version: u32,
    ) {
        buf.extend_from_slice(&dict.0.to_le_bytes());
        buf.extend_from_slice(&dict.1.to_le_bytes());
        buf.extend_from_slice(&dir.0.to_le_bytes());
        buf.extend_from_slice(&dir.1.to_le_bytes());
        buf.extend_from_slice(&filter.0.to_le_bytes());
        buf.extend_from_slice(&filter.1.to_le_bytes());
        buf.extend_from_slice(&leaf_count.to_le_bytes());
        buf.extend_from_slice(&pack_version.to_le_bytes());
        buf.extend_from_slice(&SST_MAGIC);
    }

    #[test]
    fn parse_trailer_rejects_bad_magic_version_and_forbidden_sections() {
        let path = Path::from("_meta/sst/corrupt.sst");
        let mut trailer = Vec::new();
        append_trailer(
            &mut trailer,
            (100, 16),
            (0, 0),
            (0, 0),
            1,
            SST_FORMAT_VERSION,
        );
        let parsed = parse_trailer(&trailer, 164, 64, SstPackRole::FragmentBase, &path).unwrap();
        assert_eq!(
            (parsed.dict_offset, parsed.dict_length, parsed.leaf_count),
            (100, 16, 1)
        );

        // Bad magic rejected.
        let mut bad_magic = trailer.clone();
        bad_magic[47] = b'X';
        assert!(parse_trailer(&bad_magic, 164, 64, SstPackRole::FragmentBase, &path).is_err());

        // Unsupported pack_version rejected.
        let mut bad_ver = Vec::new();
        append_trailer(&mut bad_ver, (100, 16), (0, 0), (0, 0), 1, 99);
        assert!(parse_trailer(&bad_ver, 164, 64, SstPackRole::FragmentBase, &path).is_err());

        // FragmentBase forbids an embedded directory.
        let mut bad_dir = Vec::new();
        append_trailer(
            &mut bad_dir,
            (100, 16),
            (116, 8),
            (0, 0),
            1,
            SST_FORMAT_VERSION,
        );
        assert!(parse_trailer(&bad_dir, 172, 72, SstPackRole::FragmentBase, &path).is_err());
    }

    #[tokio::test]
    async fn frag_base_and_delta_sst_read_and_cache_rules() {
        let (store, base) = Storage::from_uri("memory://sst-read-unit").await.unwrap();
        let frags: Vec<Fragment> = (0..6u64).map(sample_fragment).collect();

        // Build a 2-leaf FragmentBase pack.
        let mut dict_builder = LayoutDictBuilder::default();
        let mut bytes = Vec::new();
        let mut leaves = Vec::new();
        for chunk in frags.chunks(3) {
            let offset = bytes.len() as u64;
            let (ipc, vis, bounds) =
                encode_frag_base_leaf_ipc(chunk, &mut dict_builder, false).unwrap();
            bytes.extend_from_slice(&ipc);
            leaves.push(pb::FragmentLeafPointer {
                pack_index: 0,
                offset,
                length: ipc.len() as u32,
                min_fragment_id: chunk.first().unwrap().id,
                max_fragment_id: chunk.last().unwrap().id,
                leaf_visible_rows: vis,
                row_id_bounds: bounds.to_pb(),
            });
        }
        let dict_off = bytes.len() as u64;
        let dict_zstd = zstd_compress_single_frame(&dict_builder.build().encode_to_vec()).unwrap();
        bytes.extend_from_slice(&dict_zstd);
        let footer_size = dict_zstd.len() as u32 + SST_TRAILER_LEN as u32;
        append_trailer(
            &mut bytes,
            (dict_off, dict_zstd.len() as u32),
            (0, 0),
            (0, 0),
            leaves.len() as u32,
            SST_FORMAT_VERSION,
        );
        let base_path = base.child("_meta").child("sst").child("base.sst");
        store.put(&base_path, &bytes).await.unwrap();
        let pack_ref = pb::FragmentBasePackRef {
            object: Some(pb::RelativeObjectRef {
                relative_path: "_meta/sst/base.sst".into(),
                file_size_bytes: bytes.len() as u64,
                base_id: None,
            }),
            footer_size_bytes: footer_size,
            min_fragment_id: 0,
            max_fragment_id: 5,
            num_entries: 6,
            visible_rows: 600,
        };

        let cache = SstCache::default();
        store.io_stats_incremental();
        let (dict, leaf0) = fetch_frag_base_leaf_cached(
            &store,
            &base_path,
            &pack_ref,
            leaves.len(),
            &leaves[0],
            Some(&cache),
        )
        .await
        .unwrap();
        let cold = store.io_stats_incremental();
        assert_eq!((cold.read_iops, cold.read_bytes), (1, bytes.len() as u64));
        assert_eq!(
            materialize_frag_base_batch(&leaf0, &dict).unwrap(),
            frags[0..3]
        );

        // Warm hit does 0 IOPS; second leaf with warm dict fetches only leaf1's byte range.
        fetch_frag_base_leaf_cached(
            &store,
            &base_path,
            &pack_ref,
            leaves.len(),
            &leaves[0],
            Some(&cache),
        )
        .await
        .unwrap();
        assert_eq!(store.io_stats_incremental().read_iops, 0);

        let (dict1, leaf1) = fetch_frag_base_leaf_cached(
            &store,
            &base_path,
            &pack_ref,
            leaves.len(),
            &leaves[1],
            Some(&cache),
        )
        .await
        .unwrap();
        let warm_leaf = store.io_stats_incremental();
        assert_eq!(
            (warm_leaf.read_iops, warm_leaf.read_bytes),
            (1, u64::from(leaves[1].length))
        );
        assert_eq!(
            materialize_frag_base_batch(&leaf1, &dict1).unwrap(),
            frags[3..6]
        );

        // Corrupt leaf pointer metadata fails validation.
        let mut wrong = leaves[0];
        wrong.leaf_visible_rows += 1;
        assert!(
            fetch_frag_base_leaf_cached(
                &store,
                &base_path,
                &pack_ref,
                leaves.len(),
                &wrong,
                Some(&cache)
            )
            .await
            .is_err()
        );

        // Build a 1-leaf FragmentDelta pack with Roaring filter and verify filter + read_whole.
        let actions = vec![
            make_upsert_frag_action(Some(&frags[1]), &frags[1]).unwrap(),
            make_remove_frag_action(&frags[4]).unwrap(),
        ];
        let mut d_dict_builder = LayoutDictBuilder::default();
        let mut d_bytes = Vec::new();
        let (d_ipc, d_vis, d_bounds) =
            encode_frag_delta_leaf_ipc(&actions, Some(&mut d_dict_builder), false).unwrap();
        d_bytes.extend_from_slice(&d_ipc);
        let d_dict_off = d_bytes.len() as u64;
        let d_dict_zstd =
            zstd_compress_single_frame(&d_dict_builder.build().encode_to_vec()).unwrap();
        d_bytes.extend_from_slice(&d_dict_zstd);
        let d_dir_off = d_bytes.len() as u64;
        let dir_pb = pb::FragmentDeltaLeafDirectory {
            entries: vec![pb::FragmentDeltaLeafEntry {
                offset: 0,
                length: d_ipc.len() as u32,
                min_fragment_id: 1,
                max_fragment_id: 4,
                visible_rows_delta: d_vis,
                row_id_bounds: d_bounds.to_pb(),
            }],
            removed_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([4u32])).unwrap(),
        };
        let d_dir_zstd = zstd_compress_single_frame(&dir_pb.encode_to_vec()).unwrap();
        d_bytes.extend_from_slice(&d_dir_zstd);
        let d_filter_off = d_bytes.len() as u64;
        let mut bm = RoaringBitmap::new();
        bm.insert(1);
        bm.insert(4);
        let d_filter = encode_roaring_bitmap(&bm).unwrap();
        d_bytes.extend_from_slice(&d_filter);
        let d_footer_size =
            (d_dict_zstd.len() + d_dir_zstd.len() + d_filter.len() + SST_TRAILER_LEN) as u32;
        append_trailer(
            &mut d_bytes,
            (d_dict_off, d_dict_zstd.len() as u32),
            (d_dir_off, d_dir_zstd.len() as u32),
            (d_filter_off, d_filter.len() as u32),
            1,
            SST_FORMAT_VERSION,
        );
        let delta_path = base.child("_meta").child("sst").child("delta.sst");
        store.put(&delta_path, &d_bytes).await.unwrap();
        let delta_ref = pb::FragmentDeltaPackRef {
            object: Some(pb::RelativeObjectRef {
                relative_path: "_meta/sst/delta.sst".into(),
                file_size_bytes: d_bytes.len() as u64,
                base_id: None,
            }),
            footer_size_bytes: d_footer_size,
            min_fragment_id: 1,
            max_fragment_id: 4,
            num_entries: 2,
            visible_rows_delta: d_vis,
            row_id_bounds: d_bounds.to_pb(),
        };
        let meta =
            fetch_frag_delta_meta_cached(&store, &delta_path, &delta_ref, true, None, Some(&cache))
                .await
                .unwrap();
        let filter = meta.frag_filter.as_ref().unwrap();
        assert!(filter.contains(1) && filter.contains(4) && !filter.contains(2));
        let decoded =
            read_whole_frag_delta_pack(&store, &delta_path, &delta_ref, true, None, Some(&cache))
                .await
                .unwrap();
        assert_eq!(decoded, actions);
    }
}
