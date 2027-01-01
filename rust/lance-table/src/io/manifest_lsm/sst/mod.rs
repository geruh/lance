// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Packed Arrow IPC (`CompressionType::ZSTD`, `pack_version = 1`) SSTable
//! constants, single-frame Zstd helpers, and bounded cache for Manifest LSM.

mod cache;
mod read;
#[cfg(test)]
pub(crate) mod test_util;

pub use cache::{
    CachedFragmentDeltaMeta, CachedIndexMeta, LsmReadDiagnostics, LsmReadDiagnosticsSnapshot,
    SstCache, SstCachePoolStats, SstCacheStats, SstReadCaches, StoreScopeKey,
};
pub use read::{
    ParsedTrailer, SstPackRole, fetch_frag_base_leaf_cached, fetch_frag_base_leaves_in_pack,
    fetch_frag_base_pack_dict_cached, fetch_frag_delta_meta_cached, fetch_idx_meta_cached,
    fetch_leaf_batch_cached, lookup_frag_base_pack_ids, parse_frag_base_footer,
    parse_frag_delta_footer, parse_idx_footer, parse_trailer, read_whole_frag_base_pack,
    read_whole_frag_delta_pack, read_whole_idx_pack,
};

use lance_core::{Error, Result};
use lance_io::storage::Path;

/// Magic bytes terminating every packed Manifest LSM SST file.
pub const SST_MAGIC: [u8; 4] = *b"LSST";
/// Current SST framing format version (1 per Manifest LSM v1 spec).
pub const SST_FORMAT_VERSION: u32 = 1;
/// Fixed trailer byte length.
pub const SST_TRAILER_LEN: usize = 48;
/// Zstd compression level for layout dicts and directories.
const ZSTD_LEVEL: i32 = 3;

/// Default logical leaf capacity (entries per leaf page).
pub const DEFAULT_LEAF_ENTRIES: usize = 2_048;
/// Default maximum leaves per L2 pack.
pub const DEFAULT_SST_LEAVES: usize = 32;
/// Default decoded byte budget for [`SstCache::with_capacity`].
pub const DEFAULT_SST_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum cached SST metadata entries (directories, layout dicts, Roaring filters).
pub const DEFAULT_SST_META_CACHE_ENTRIES: usize = 4_096;
/// Default maximum cached Superblock entries.
pub const DEFAULT_SUPERBLOCK_CACHE_ENTRIES: usize = 1_024;
/// Default maximum cached decompressed immutable SST leaf pages.
pub const DEFAULT_LEAF_PAGE_CACHE_ENTRIES: usize = 4_096;

/// Compress a metadata dictionary or directory into a single RFC 8878 Zstandard frame.
pub fn zstd_compress_single_frame(raw: &[u8]) -> Result<Vec<u8>> {
    if raw.len() > DEFAULT_SST_CACHE_BYTES {
        return Err(Error::invalid_input(
            "Metadata dictionary or directory exceeds 64 MiB",
        ));
    }
    zstd::bulk::compress(raw, ZSTD_LEVEL)
        .map_err(|e| Error::internal(format!("Failed to Zstd-compress LSM SST block: {e}")))
}

/// Decompress exactly ONE RFC 8878 Zstandard frame, rejecting concatenated frames or trailing bytes.
pub fn zstd_decompress_single_frame(
    compressed: &[u8],
    path: &Path,
    label: &str,
) -> Result<Vec<u8>> {
    if compressed.is_empty() {
        return Err(Error::corrupt_file(
            path.clone(),
            format!("Empty Zstd frame for LSM SST {label}"),
        ));
    }
    let frame_size = zstd::zstd_safe::find_frame_compressed_size(compressed).map_err(|code| {
        Error::corrupt_file(
            path.clone(),
            format!(
                "Invalid Zstd frame for LSM SST {label}: {}",
                zstd::zstd_safe::get_error_name(code)
            ),
        )
    })?;
    if frame_size != compressed.len() {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "LSM SST {label} has trailing bytes or concatenated Zstd frames (frame={frame_size}, total={})",
                compressed.len()
            ),
        ));
    }
    use std::io::Read;
    let mut raw = Vec::new();
    zstd::stream::read::Decoder::new(compressed)
        .and_then(|r| {
            r.take(DEFAULT_SST_CACHE_BYTES as u64 + 1)
                .read_to_end(&mut raw)
        })
        .map_err(|e| {
            Error::corrupt_file(
                path.clone(),
                format!("Failed to Zstd-decompress LSM SST {label}: {e}"),
            )
        })?;
    if raw.len() > DEFAULT_SST_CACHE_BYTES {
        return Err(Error::corrupt_file(
            path.clone(),
            format!("{label} exceeds 64 MiB decompression budget"),
        ));
    }
    Ok(raw)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use lance_io::storage::Storage;

    use super::cache::BoundedLru;
    use super::*;

    #[tokio::test]
    async fn decoded_cache_evicts_by_bytes_and_skips_oversized_entries() {
        let mut lru = BoundedLru::new(100, 1024);
        lru.insert(1, 1, 700);
        lru.insert(2, 2, 700);
        assert_eq!(lru.get(&1), None);
        assert_eq!(lru.get(&2), Some(2));
        lru.insert(3, 3, 2048);
        assert_eq!(lru.len(), 1);
        lru.clear();
        assert_eq!(lru.used, 0);

        let (store, base) = Storage::from_uri("memory://sst-cache-budget")
            .await
            .unwrap();
        let cache = SstCache::with_capacity(1);
        let dict_key = cache.scope_key(&store, &base.child("dict.sst"));
        let sb_key = cache.scope_key(&store, &base.child("sb.bin"));
        cache.insert_pack_dict(dict_key.clone(), Arc::default());
        cache.insert_superblock(sb_key.clone(), Arc::default());
        assert!(cache.get_pack_dict(&dict_key).is_none());
        assert!(cache.get_superblock(&sb_key).is_none());
        let stats = cache.stats();
        assert_eq!(stats.total_entries, 0);
        assert!(
            stats.oversized_skips >= 2,
            "tiny budget must skip oversized pack dict and superblock inserts"
        );
    }

    #[test]
    fn zstd_single_frame_roundtrips_and_rejects_concat_or_trailing() {
        let path = Path::from("_meta/sst/test.sst");
        let compressed = zstd_compress_single_frame(b"hello manifest lsm").unwrap();
        assert_eq!(
            zstd_decompress_single_frame(&compressed, &path, "test").unwrap(),
            b"hello manifest lsm"
        );

        let mut concat = compressed.clone();
        concat.extend_from_slice(&compressed);
        assert!(zstd_decompress_single_frame(&concat, &path, "concat").is_err());

        let mut trailing = compressed;
        trailing.push(0x00);
        assert!(zstd_decompress_single_frame(&trailing, &path, "trailing").is_err());

        assert!(zstd_decompress_single_frame(&[], &path, "empty").is_err());
    }
}
