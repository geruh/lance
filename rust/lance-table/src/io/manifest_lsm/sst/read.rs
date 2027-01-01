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

use crate::format::manifest_lsm::{
    FRAGMENT_DELTA_LEAF_DIRECTORY_SPEC, INDEX_LEAF_DIRECTORY_SPEC, LAYOUT_DICTIONARY_SPEC,
    decode_strict_envelope_spec,
};
use crate::format::{Fragment, pb};

use super::super::arrow_leaf::{
    LeafSchemaKind, decode_leaf_ipc_batch, lookup_frag_base_batch_by_id,
    materialize_frag_base_batch, materialize_frag_delta_batch,
    validate_frag_base_batch_against_ptr,
};
use super::super::codec::{LayoutDictResolver, decode_roaring_bitmap_strict, validate_index_key};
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
    let pb_dict: pb::LayoutDictionary = decode_strict_envelope_spec(&raw, &LAYOUT_DICTIONARY_SPEC)?;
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
        decode_strict_envelope_spec(&dir_raw, &FRAGMENT_DELTA_LEAF_DIRECTORY_SPEC)?;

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

    let mut leaf_end = 0u64;
    let mut prev_max: Option<u64> = None;
    let mut sum_delta = 0i64;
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

    check_delta_summary(
        path,
        pack,
        &pb_dir.entries,
        sum_delta,
        removed_fragment_ids.len(),
    )?;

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
        decode_strict_envelope_spec(&dir_raw, &INDEX_LEAF_DIRECTORY_SPEC)?;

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

pub async fn get_whole_checked(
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

pub fn decode_leaf_from_whole_pack_cached(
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
    cache: impl Into<SstReadCaches<'a>>,
) -> Result<Arc<CachedFragmentDeltaMeta>> {
    let caches = cache.into();
    let checked = |hit: Arc<CachedFragmentDeltaMeta>| {
        check_cached_delta(path, pack, &hit)?;
        if require_filter && hit.frag_filter.is_none() {
            return Err(Error::corrupt_file(
                path.clone(),
                "Spilled L0 FragmentDelta pack is missing required Roaring filter",
            ));
        }
        Ok(hit)
    };
    if let Some(hit) = caches.get_snapshot_frag_delta_meta(store, path) {
        return checked(hit);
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
            return checked(hit);
        }
        Some(g)
    } else if let Some(hit) = caches.get_session_frag_delta_meta(store, path) {
        return checked(hit);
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
    let (_, meta) = parse_frag_delta_footer(&footer_bytes, pack, require_filter, path)?;
    caches.insert_frag_delta_meta(store, path, Arc::clone(&meta));
    Ok(meta)
}

fn check_delta_summary(
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    entries: &[pb::FragmentDeltaLeafEntry],
    sum_delta: i64,
    removed: u64,
) -> Result<()> {
    if removed != pack.removed_fragments
        || removed > pack.num_entries
        || pack.added_fragments > pack.num_entries - removed
    {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "FragmentDeltaPackRef has {} additions, {} removals and {} entries, footer removed_fragment_ids has {removed} IDs",
                pack.added_fragments, pack.removed_fragments, pack.num_entries
            ),
        ));
    }
    if entries.first().map(|e| e.min_fragment_id) != Some(pack.min_fragment_id)
        || entries.last().map(|e| e.max_fragment_id) != Some(pack.max_fragment_id)
        || sum_delta != pack.visible_rows_delta
    {
        return Err(Error::corrupt_file(
            path.clone(),
            "FragmentDeltaLeafDirectory bounds or visible_rows_delta disagree with FragmentDeltaPackRef"
                .to_string(),
        ));
    }
    Ok(())
}

pub fn check_cached_delta(
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    meta: &CachedFragmentDeltaMeta,
) -> Result<()> {
    let sum = meta
        .entries
        .iter()
        .try_fold(0i64, |n, e| n.checked_add(e.visible_rows_delta))
        .ok_or_else(|| Error::corrupt_file(path.clone(), "visible_rows_delta overflow"))?;
    check_delta_summary(
        path,
        pack,
        &meta.entries,
        sum,
        meta.removed_fragment_ids.len(),
    )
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
    check_cached_delta(path, pack, &meta)?;
    let mut cached = Vec::with_capacity(meta.entries.len());
    for entry in &meta.entries {
        let Some(batch) = caches.get_leaf(store, path, entry.offset, entry.length) else {
            return Ok(None);
        };
        cached.push(batch);
    }
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    let mut validation = DeltaValidation::default();
    for (entry, batch) in meta.entries.iter().zip(cached) {
        let actions = materialize_frag_delta_batch(&batch, &meta.layout_dict, meta.has_dictionary)?;
        validation.observe(path, entry, &meta, &actions)?;
        out.extend(actions);
    }
    validation.finish(path, pack.num_entries, &meta)?;
    Ok(Some(out))
}

/// Shared checks for whole-pack reads and incremental L1 rewrites.
#[derive(Default)]
pub struct DeltaValidation {
    count: u64,
    removes: u64,
    last: Option<u64>,
    leaf_delta: i64,
}
impl DeltaValidation {
    fn observe(
        &mut self,
        path: &Path,
        entry: &pb::FragmentDeltaLeafEntry,
        meta: &CachedFragmentDeltaMeta,
        actions: &[pb::FragmentDeltaAction],
    ) -> Result<()> {
        for (row, action) in actions.iter().enumerate() {
            self.row(path, entry, meta, action, row, actions.len())?;
        }
        Ok(())
    }

    // Strict ordering plus cardinality proves exact bitmap equality without
    // accumulating another copy of each input's filter during the merge.
    pub fn row(
        &mut self,
        path: &Path,
        entry: &pb::FragmentDeltaLeafEntry,
        meta: &CachedFragmentDeltaMeta,
        act: &pb::FragmentDeltaAction,
        row: usize,
        len: usize,
    ) -> Result<()> {
        if self.last.is_some_and(|prev| prev >= act.fragment_id) {
            return Err(Error::corrupt_file(
                path.clone(),
                "fragment_delta leaf fragment_id column is not strictly increasing",
            ));
        }
        self.last = Some(act.fragment_id);
        if (row == 0 && act.fragment_id != entry.min_fragment_id)
            || (row + 1 == len && act.fragment_id != entry.max_fragment_id)
        {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta leaf min/max fragment_id disagrees with FragmentDeltaLeafEntry",
            ));
        }
        self.leaf_delta = self
            .leaf_delta
            .checked_add(act.visible_rows_delta)
            .ok_or_else(|| Error::corrupt_file(path.clone(), "leaf visible_rows_delta overflow"))?;
        if row + 1 == len && std::mem::take(&mut self.leaf_delta) != entry.visible_rows_delta {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta leaf visible_rows_delta sum disagrees with directory",
            ));
        }
        let id = u32::try_from(act.fragment_id)
            .map_err(|_| Error::corrupt_file(path.clone(), "fragment_id exceeds u32::MAX"))?;
        if meta.frag_filter.as_ref().is_some_and(|f| !f.contains(id)) {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta Roaring filter disagrees with exact touched fragment IDs",
            ));
        }
        if matches!(
            act.action,
            Some(pb::fragment_delta_action::Action::RemoveFragment(_))
        ) {
            if !meta.removed_fragment_ids.contains(id) {
                return Err(Error::corrupt_file(
                    path.clone(),
                    "FragmentDeltaLeafDirectory.removed_fragment_ids disagrees with exact remove_fragment actions",
                ));
            }
            self.removes += 1;
        }
        self.count += 1;
        Ok(())
    }

    pub fn finish(
        &self,
        path: &Path,
        num_entries: u64,
        meta: &CachedFragmentDeltaMeta,
    ) -> Result<()> {
        if self.count != num_entries {
            return Err(Error::corrupt_file(
                path.clone(),
                format!(
                    "FragmentDelta pack decoded {} actions != pack.num_entries {}",
                    self.count, num_entries
                ),
            ));
        }
        if let Some(filter) = &meta.frag_filter
            && filter.len() != self.count
        {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDelta Roaring filter disagrees with exact touched fragment IDs"
                    .to_string(),
            ));
        }
        if meta.removed_fragment_ids.len() != self.removes {
            return Err(Error::corrupt_file(
                path.clone(),
                "FragmentDeltaLeafDirectory.removed_fragment_ids disagrees with exact remove_fragment actions",
            ));
        }
        Ok(())
    }
}

pub async fn load_delta_pack(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
    caches: SstReadCaches<'_>,
) -> Result<(bytes::Bytes, Arc<CachedFragmentDeltaMeta>)> {
    let obj = pack
        .object
        .as_ref()
        .ok_or_else(|| Error::corrupt_file(path.clone(), "FragmentDeltaPackRef missing object"))?;
    let raw = get_whole_checked(store, path, obj.file_size_bytes, caches).await?;
    let footer_start = raw
        .len()
        .checked_sub(pack.footer_size_bytes as usize)
        .ok_or_else(|| Error::corrupt_file(path.clone(), "footer exceeds delta pack size"))?;
    let (_, meta) = parse_frag_delta_footer(&raw[footer_start..], pack, require_filter, path)?;
    caches.insert_frag_delta_meta(store, path, Arc::clone(&meta));

    Ok((raw, meta))
}

pub fn decode_delta_leaf(
    raw: &[u8],
    store: &Storage,
    path: &Path,
    entry: &pb::FragmentDeltaLeafEntry,
    caches: SstReadCaches<'_>,
    admit: bool,
) -> Result<Arc<RecordBatch>> {
    let start = entry.offset as usize;
    let end = start + entry.length as usize;
    let batch = Arc::new(decode_leaf_ipc_batch(
        &raw[start..end],
        LeafSchemaKind::FragmentDelta,
    )?);
    if let Some(diag) = caches.diagnostics() {
        LsmReadDiagnostics::inc(&diag.ipc_decodes);
    }
    if admit {
        caches.insert_leaf(store, path, entry.offset, entry.length, Arc::clone(&batch));
    }
    Ok(batch)
}

/// Read an entire `fragment_delta` pack (reusing `SstCache` with 0 GETs when footer metadata
/// and all leaves are already cached; otherwise 1 single-flight whole-object GET), validating
/// footer, leaves, exact Roaring filter equality, and exact `removed_fragment_ids` equality.
pub async fn read_whole_frag_delta_pack<'a>(
    store: &Storage,
    path: &Path,
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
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
    let (raw, meta) = load_delta_pack(store, path, pack, require_filter, caches).await?;
    let mut out = Vec::with_capacity(pack.num_entries as usize);
    let mut validation = DeltaValidation::default();
    for entry in &meta.entries {
        let batch = decode_delta_leaf(&raw, store, path, entry, caches, true)?;
        let actions = materialize_frag_delta_batch(&batch, &meta.layout_dict, meta.has_dictionary)?;
        validation.observe(path, entry, &meta, &actions)?;
        out.extend(actions);
    }

    validation.finish(path, pack.num_entries, &meta)?;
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
    use super::*;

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
}
