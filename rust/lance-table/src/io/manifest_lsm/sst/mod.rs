// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Packed Arrow IPC (`CompressionType::ZSTD`, `pack_version = 1`) SSTable
//! constants, single-frame Zstd helpers, and bounded cache for Manifest LSM.

mod cache;
mod read;
#[cfg(test)]
pub(crate) mod test_util;
mod write;

pub use cache::{
    CachedFragmentDeltaMeta, CachedIndexMeta, LsmReadDiagnostics, LsmReadDiagnosticsSnapshot,
    SstCache, SstCachePoolStats, SstCacheStats, SstReadCaches, StoreScopeKey,
};
pub(super) use read::{DeltaValidation, check_cached_delta, decode_delta_leaf, load_delta_pack};
pub use read::{
    ParsedTrailer, SstPackRole, fetch_frag_base_leaf_cached, fetch_frag_base_leaves_in_pack,
    fetch_frag_base_pack_dict_cached, fetch_frag_delta_meta_cached, fetch_idx_meta_cached,
    fetch_leaf_batch_cached, lookup_frag_base_pack_ids, parse_frag_base_footer,
    parse_frag_delta_footer, parse_idx_footer, parse_trailer, read_whole_frag_base_pack,
    read_whole_frag_delta_pack, read_whole_idx_pack,
};
pub(super) use read::{decode_leaf_from_whole_pack_cached, get_whole_checked};
pub(super) use write::put_prepared_frag_base;
#[cfg(test)]
pub use write::write_frag_delta_pack;
pub use write::{
    FragPackSplitTracker, PreparedFragBasePack, PreparedFragDeltaPack, PreparedIdxPack,
    StreamingFragBasePackWriter, prepare_frag_base_packs, prepare_frag_delta_pack,
    prepare_idx_base_packs, prepare_idx_delta_pack, write_frag_base_packs, write_idx_base_packs,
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
/// Default live decoded buffer budget across concurrent compaction tasks (64 MiB).
pub const DEFAULT_MAX_DECODED_COMPACTION_BYTES: usize = 64 * 1024 * 1024;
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
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Storage;

    use super::super::arrow_leaf::materialize_frag_base_batch;
    use super::super::codec::{
        make_remove_frag_action, make_replace_deletion_action, make_upsert_frag_action,
    };
    use super::super::store::join_relative_path;
    use super::cache::BoundedLru;
    use super::*;
    use crate::format::{DataFile, DeletionFile, DeletionFileType, Fragment};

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

    #[test]
    fn initial_base_and_delta_split_wide_fragments_like_compaction() {
        let mut tracker = FragPackSplitTracker::new(
            DEFAULT_LEAF_ENTRIES,
            1,
            DEFAULT_MAX_DECODED_COMPACTION_BYTES,
        );
        let mut fragments = Vec::new();
        for id in 0..32 {
            let mut fragment = Fragment::new(id);
            fragment.physical_rows = Some(1);
            fragment.files = (0..1_000)
                .map(|field| {
                    DataFile::new(
                        format!("{id:032x}{field:018x}.lance"),
                        vec![field],
                        vec![0],
                        ConcreteFileVersion::V2_2,
                        NonZero::new(4096),
                        None,
                    )
                })
                .collect();
            tracker.push_fragment(&fragment);
            fragments.push(fragment);
        }
        let packs = prepare_frag_base_packs(&fragments, DEFAULT_LEAF_ENTRIES, 1, 7).unwrap();
        assert!(tracker.total_packs() > 1);
        assert_eq!(packs.len(), tracker.total_packs());
        for (i, pack) in packs.iter().enumerate() {
            assert_eq!(pack.leaves.len(), 1);
            assert_eq!(pack.leaves[0].pack_index, 7 + i as u32);
        }

        // A merge keeps a page from each pending run live at once.
        let changes: Vec<_> = fragments
            .iter()
            .map(|f| make_upsert_frag_action(None, f).unwrap())
            .collect();
        let delta =
            prepare_frag_delta_pack(&changes, changes.len() as i64, DEFAULT_LEAF_ENTRIES).unwrap();
        assert!(delta.cached_meta.entries.len() > 1);
        let budget = super::super::arrow_leaf::PrefixBudget::tracked(
            DEFAULT_MAX_DECODED_COMPACTION_BYTES,
            true,
        );
        assert_eq!(delta.decode_actions_with_budget(&budget).unwrap(), changes);
    }

    #[tokio::test]
    async fn test_frag_base_and_delta_sst_roundtrip_and_filter() {
        let (store, base) = Storage::from_uri("memory://sst-test").await.unwrap();

        let mut sorted = Vec::new();
        for id in 0..20u64 {
            let mut df = DataFile::new(
                format!("{id:08x}.lance"),
                vec![0, 1, 2],
                vec![0, 1, 2],
                ConcreteFileVersion::V2_2,
                NonZero::new(4096),
                None,
            );
            df.file_metadata_size_bytes = NonZero::new(256);
            sorted.push(Fragment {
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
            });
        }

        let (packs, leaves) = write_frag_base_packs(&store, &base, &sorted, 7, 16, 0, None)
            .await
            .unwrap();
        assert_eq!(packs.len(), 1);
        assert_eq!(packs[0].visible_rows, 2000);
        assert_eq!(leaves.len(), 3);
        assert_eq!(leaves[0].leaf_visible_rows, 700);
        assert_eq!(leaves[1].leaf_visible_rows, 700);
        assert_eq!(leaves[2].leaf_visible_rows, 600);
        assert_eq!(
            (leaves[0].min_fragment_id, leaves[0].max_fragment_id),
            (0, 6)
        );
        assert_eq!(
            (leaves[1].min_fragment_id, leaves[1].max_fragment_id),
            (7, 13)
        );
        assert_eq!(
            (leaves[2].min_fragment_id, leaves[2].max_fragment_id),
            (14, 19)
        );

        let pack_obj = packs[0].object.as_ref().unwrap();
        let full_path = join_relative_path(&base, &pack_obj.relative_path).unwrap();

        let raw_base = store
            .open(&full_path)
            .await
            .unwrap()
            .get_all()
            .await
            .unwrap();
        let base_trailer = parse_trailer(
            &raw_base[raw_base.len() - SST_TRAILER_LEN..],
            pack_obj.file_size_bytes,
            packs[0].footer_size_bytes,
            SstPackRole::FragmentBase,
            &full_path,
        )
        .unwrap();
        assert_eq!(base_trailer.dir_length, 0);
        assert_eq!(base_trailer.filter_length, 0);
        assert!(base_trailer.dict_length > 0);
        assert_eq!(base_trailer.leaf_count, 3);
        assert_eq!(base_trailer.pack_version, SST_FORMAT_VERSION);

        let cache = SstCache::default();
        store.io_stats_incremental();
        let (dict, leaf1_batch) = fetch_frag_base_leaf_cached(
            &store,
            &full_path,
            &packs[0],
            leaves.len(),
            &leaves[1],
            Some(&cache),
        )
        .await
        .unwrap();
        let cold = store.io_stats_incremental();
        assert_eq!(
            (cold.read_iops, cold.read_bytes),
            (1, pack_obj.file_size_bytes)
        );
        let leaf1_frags = materialize_frag_base_batch(&leaf1_batch, &dict).unwrap();
        assert_eq!(leaf1_frags, sorted[7..14]);

        fetch_frag_base_leaf_cached(
            &store,
            &full_path,
            &packs[0],
            leaves.len(),
            &leaves[1],
            Some(&cache),
        )
        .await
        .unwrap();
        assert_eq!(store.io_stats_incremental().read_iops, 0);

        let (dict2, leaf2_batch) = fetch_frag_base_leaf_cached(
            &store,
            &full_path,
            &packs[0],
            leaves.len(),
            &leaves[2],
            Some(&cache),
        )
        .await
        .unwrap();
        let warm = store.io_stats_incremental();
        assert_eq!(
            (warm.read_iops, warm.read_bytes),
            (1, u64::from(leaves[2].length))
        );
        assert_eq!(
            materialize_frag_base_batch(&leaf2_batch, &dict2).unwrap(),
            sorted[14..20]
        );

        let mut wrong = leaves[1];
        wrong.leaf_visible_rows += 1;
        assert!(
            fetch_frag_base_leaf_cached(
                &store,
                &full_path,
                &packs[0],
                leaves.len(),
                &wrong,
                Some(&cache),
            )
            .await
            .is_err()
        );
        let mut wrong = leaves[1];
        wrong.max_fragment_id += 1;
        assert!(
            fetch_frag_base_leaf_cached(
                &store,
                &full_path,
                &packs[0],
                leaves.len(),
                &wrong,
                Some(&cache),
            )
            .await
            .is_err()
        );
        let mut wrong = leaves[1];
        wrong.min_fragment_id += 1;
        assert!(
            fetch_frag_base_leaf_cached(
                &store,
                &full_path,
                &packs[0],
                leaves.len(),
                &wrong,
                Some(&cache),
            )
            .await
            .is_err()
        );

        let mut upserted = sorted[5].clone();
        upserted.physical_rows = Some(120);
        let del = DeletionFile {
            read_version: 2,
            id: 7,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(12),
            base_id: None,
            path: None,
            inline: None,
        };
        let actions = vec![
            make_upsert_frag_action(Some(&sorted[5]), &upserted).unwrap(),
            make_replace_deletion_action(&sorted[10], Some(&del)).unwrap(),
            make_remove_frag_action(&sorted[15]).unwrap(),
        ];
        let delta_ref = write_frag_delta_pack(&store, &base, &actions, -1, 2, None)
            .await
            .unwrap();
        assert_eq!(
            (delta_ref.min_fragment_id, delta_ref.max_fragment_id),
            (5, 15)
        );
        assert_eq!(delta_ref.num_entries, 3);
        assert_eq!(delta_ref.visible_rows_delta, 20 - 12 - 100);
        let delta_obj = delta_ref.object.as_ref().unwrap();
        let delta_path = join_relative_path(&base, &delta_obj.relative_path).unwrap();

        let raw_delta = store
            .open(&delta_path)
            .await
            .unwrap()
            .get_all()
            .await
            .unwrap();
        let delta_trailer = parse_trailer(
            &raw_delta[raw_delta.len() - SST_TRAILER_LEN..],
            delta_obj.file_size_bytes,
            delta_ref.footer_size_bytes,
            SstPackRole::FragmentDelta {
                require_filter: true,
            },
            &delta_path,
        )
        .unwrap();
        assert!(delta_trailer.dir_length > 0);
        assert!(delta_trailer.filter_length > 0);
        assert_eq!(delta_trailer.leaf_count, 2);

        let meta =
            fetch_frag_delta_meta_cached(&store, &delta_path, &delta_ref, true, Some(&cache))
                .await
                .unwrap();
        assert_eq!(
            (delta_ref.added_fragments, delta_ref.removed_fragments),
            (0, 1)
        );
        // An immutable pack can be referenced by a different snapshot.
        // Even a warm footer must reject a conflicting removal count.
        let mut bad = delta_ref.clone();
        bad.removed_fragments = 0;
        for cached in [Some(&cache), None] {
            let result =
                fetch_frag_delta_meta_cached(&store, &delta_path, &bad, true, cached).await;
            assert!(matches!(result, Err(lance_core::Error::CorruptFile { .. })));
        }
        let filter = meta
            .frag_filter
            .as_ref()
            .expect("delta pack must carry Roaring filter");
        assert!(filter.contains(5));
        assert!(filter.contains(10));
        assert!(filter.contains(15));
        assert!(!filter.contains(0));
        assert!(!filter.contains(6));
        assert!(!filter.contains(11));
        assert!(!filter.contains(16));

        let decoded_actions =
            read_whole_frag_delta_pack(&store, &delta_path, &delta_ref, true, Some(&cache))
                .await
                .unwrap();
        assert_eq!(decoded_actions, actions);

        let mut stale = delta_ref.clone();
        stale.max_fragment_id += 1;
        for cache in [Some(&cache), None] {
            let err = read_whole_frag_delta_pack(&store, &delta_path, &stale, true, cache)
                .await
                .unwrap_err();
            assert!(err.to_string().contains("bounds or visible_rows_delta"));
        }

        // A retry can find every leaf in cache after a failed footer check.
        let mut invalid = (*meta).clone();
        invalid.removed_fragment_ids.clear();
        cache.insert_frag_delta_meta(cache.scope_key(&store, &delta_path), Arc::new(invalid));
        let err = read_whole_frag_delta_pack(&store, &delta_path, &delta_ref, true, Some(&cache))
            .await
            .unwrap_err();
        assert!(err.to_string().contains("removed_fragment_ids"));
    }
}
