// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Cache isolation and fail-closed corruption tests for Manifest LSM commit and cutover.

use lance_core::Result;
use lance_table::format::{DeletionFile, Fragment};
use lance_table::io::manifest_lsm::LsmCommitDelta;

fn checked_i64_delta(before: u64, after: u64, label: &str) -> Result<i64> {
    i64::try_from(i128::from(after) - i128::from(before)).map_err(|_| {
        lance_core::Error::corrupt_file_named("manifest_lsm", format!("{label} overflow"))
    })
}

fn checked_add_i64(acc: i64, delta: i64, label: &str) -> Result<i64> {
    acc.checked_add(delta).ok_or_else(|| {
        lance_core::Error::corrupt_file_named("manifest_lsm", format!("{label} overflow"))
    })
}

fn checked_add_i128(acc: i128, delta: i128, label: &str) -> Result<i128> {
    acc.checked_add(delta).ok_or_else(|| {
        lance_core::Error::corrupt_file_named("manifest_lsm", format!("{label} overflow"))
    })
}

#[allow(dead_code)]
trait LsmCommitDeltaTestExt {
    fn push_upsert(&mut self, prev: Option<&Fragment>, next: &Fragment) -> Result<()>;
    fn push_replace_deletion(
        &mut self,
        prev: &Fragment,
        new_deletion: Option<&DeletionFile>,
    ) -> Result<()>;
    fn push_remove(&mut self, prev: &Fragment) -> Result<()>;
}

impl LsmCommitDeltaTestExt for LsmCommitDelta {
    fn push_upsert(&mut self, prev: Option<&Fragment>, next: &Fragment) -> Result<()> {
        let next_counts = lance_table::io::manifest_lsm::codec::fragment_lsm_counts(next)?;
        let action = lance_table::io::manifest_lsm::make_upsert_frag_action(prev, next)?;
        let (frag_delta, rows_delta, files_delta, bytes_delta, del_delta) = match prev {
            Some(p) => {
                let prev_counts = lance_table::io::manifest_lsm::codec::fragment_lsm_counts(p)?;
                (
                    0i64,
                    checked_i64_delta(
                        prev_counts.physical_rows,
                        next_counts.physical_rows,
                        "total_rows_delta",
                    )?,
                    checked_i64_delta(
                        prev_counts.data_files,
                        next_counts.data_files,
                        "data_files_delta",
                    )?,
                    i128::from(next_counts.data_file_bytes)
                        - i128::from(prev_counts.data_file_bytes),
                    checked_i64_delta(
                        prev_counts.deletion_files,
                        next_counts.deletion_files,
                        "deletion_files_delta",
                    )?,
                )
            }
            None => (
                1i64,
                checked_i64_delta(0, next_counts.physical_rows, "total_rows_delta")?,
                checked_i64_delta(0, next_counts.data_files, "data_files_delta")?,
                i128::from(next_counts.data_file_bytes),
                checked_i64_delta(0, next_counts.deletion_files, "deletion_files_delta")?,
            ),
        };
        self.frag_count_delta =
            checked_add_i64(self.frag_count_delta, frag_delta, "frag_count_delta")?;
        self.total_rows_delta =
            checked_add_i64(self.total_rows_delta, rows_delta, "total_rows_delta")?;
        self.data_files_delta =
            checked_add_i64(self.data_files_delta, files_delta, "data_files_delta")?;
        self.data_file_bytes_delta = checked_add_i128(
            self.data_file_bytes_delta,
            bytes_delta,
            "data_file_bytes_delta",
        )?;
        self.deletion_files_delta =
            checked_add_i64(self.deletion_files_delta, del_delta, "deletion_files_delta")?;
        if let Ok(id_u32) = u32::try_from(next.id) {
            self.next_max_fragment_id = self.next_max_fragment_id.max(Some(id_u32));
        }
        self.frag_actions.push(action);
        Ok(())
    }

    fn push_replace_deletion(
        &mut self,
        prev: &Fragment,
        new_deletion: Option<&DeletionFile>,
    ) -> Result<()> {
        let action =
            lance_table::io::manifest_lsm::make_replace_deletion_action(prev, new_deletion)?;
        let prev_del = u64::from(prev.deletion_file.as_ref().is_some_and(|d| !d.is_inline()));
        let next_del = u64::from(new_deletion.is_some_and(|d| !d.is_inline()));
        let del_delta = checked_i64_delta(prev_del, next_del, "deletion_files_delta")?;
        self.deletion_files_delta =
            checked_add_i64(self.deletion_files_delta, del_delta, "deletion_files_delta")?;
        self.frag_actions.push(action);
        Ok(())
    }

    fn push_remove(&mut self, prev: &Fragment) -> Result<()> {
        let prev_counts = lance_table::io::manifest_lsm::codec::fragment_lsm_counts(prev)?;
        let action = lance_table::io::manifest_lsm::make_remove_frag_action(prev)?;
        let rows_delta = checked_i64_delta(prev_counts.physical_rows, 0, "total_rows_delta")?;
        let files_delta = checked_i64_delta(prev_counts.data_files, 0, "data_files_delta")?;
        let bytes_delta = -i128::from(prev_counts.data_file_bytes);
        let del_delta = checked_i64_delta(prev_counts.deletion_files, 0, "deletion_files_delta")?;

        self.frag_count_delta = checked_add_i64(self.frag_count_delta, -1, "frag_count_delta")?;
        self.total_rows_delta =
            checked_add_i64(self.total_rows_delta, rows_delta, "total_rows_delta")?;
        self.data_files_delta =
            checked_add_i64(self.data_files_delta, files_delta, "data_files_delta")?;
        self.data_file_bytes_delta = checked_add_i128(
            self.data_file_bytes_delta,
            bytes_delta,
            "data_file_bytes_delta",
        )?;
        self.deletion_files_delta =
            checked_add_i64(self.deletion_files_delta, del_delta, "deletion_files_delta")?;
        self.frag_actions.push(action);
        Ok(())
    }
}

mod cache_isolation {
    use super::LsmCommitDeltaTestExt;
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::Result;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Path;
    use lance_io::storage::Storage;
    use lance_table::format::{
        DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest,
    };
    use lance_table::io::manifest_lsm::{
        CompactionPolicy, LsmCommitDelta, LsmConfig, LsmManifestReader, SstCache,
        build_lsm_commit_manifest, cutover_flat_to_lsm,
    };
    fn test_schema() -> Schema {
        let arrow = ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("val", DataType::Utf8, true),
        ]);
        Schema::try_from(&arrow).unwrap()
    }

    fn make_frag(id: u64, rows: usize, deleted: Option<usize>) -> Fragment {
        let mut df = DataFile::new(
            format!("{id:08x}-data.lance"),
            vec![0, 1],
            vec![0, 1],
            ConcreteFileVersion::V2_2,
            NonZero::new(8192),
            None,
        );
        df.file_metadata_size_bytes = NonZero::new(256);
        let deletion_file = deleted.map(|d| DeletionFile {
            read_version: 1,
            id: id + 10_000,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(d),
            base_id: None,
            path: None,
            inline: None,
        });
        Fragment {
            id,
            files: vec![df],
            deletion_file,
            physical_rows: Some(rows),
            row_id_meta: None,
            created_at_version_meta: None,
            last_updated_at_version_meta: None,
            overlays: vec![],
            clustering_id: None,
            metadata: HashMap::new(),
        }
    }

    fn make_flat_manifest(version: u64, frags: Vec<Fragment>) -> Manifest {
        let mut m = Manifest::new(
            test_schema(),
            Arc::new(frags.clone()),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        m.version = version;
        m.timestamp_nanos = version as u128 * 1_000_000_000;
        m.max_fragment_id = frags.iter().map(|f| f.id as u32).max();
        m
    }

    fn cache_lsm_config() -> LsmConfig {
        LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 4 * 1024,
            max_l0_entries: 16,
            max_l1_runs: 2,
            l2_rewrite_ratio: 0.25,
            compaction_policy: CompactionPolicy::Default,
            leaf_entries: 16,
            sst_leaves: 4, // 64 frags per L2 pack; 256 frags = 4 packs x 4 leaves = 16 leaves.
            ..Default::default()
        }
    }

    fn empty_delta(version: u64, _tx: &str) -> LsmCommitDelta {
        LsmCommitDelta {
            version,
            timestamp_nanos: version as u128 * 1_000_000_000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: None,
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        }
    }

    async fn fresh_mem_store(tag: &str) -> Result<(Arc<Storage>, Path)> {
        Ok(Storage::from_uri(&format!("memory://{tag}")).await?)
    }

    #[tokio::test]
    async fn two_memory_stores_identical_urls_isolated() -> Result<()> {
        let (store_a, base) = fresh_mem_store("identical-url/same/table/path").await?;
        let (store_b, _) = fresh_mem_store("identical-url/same/table/path").await?;
        let shared_cache = Arc::new(SstCache::default());

        let frags_a: Vec<Fragment> = (0..16).map(|i| make_frag(i, 100, None)).collect();
        let frags_b: Vec<Fragment> = (0..16).map(|i| make_frag(i, 999, Some(1))).collect();
        let m_a = cutover_flat_to_lsm(
            &store_a,
            &base,
            &make_flat_manifest(1, frags_a),
            &[],
            2,
            10,
            &cache_lsm_config(),
        )
        .await?;
        let m_b = cutover_flat_to_lsm(
            &store_b,
            &base,
            &make_flat_manifest(1, frags_b),
            &[],
            2,
            10,
            &cache_lsm_config(),
        )
        .await?;

        let reader_a = LsmManifestReader::with_cache(
            Arc::clone(&store_a),
            base.clone(),
            Arc::clone(&shared_cache),
        );
        let reader_b = LsmManifestReader::with_cache(
            Arc::clone(&store_b),
            base.clone(),
            Arc::clone(&shared_cache),
        );

        let got_a = reader_a.lookup_fragment(&m_a, 5).await?.unwrap();
        let got_b = reader_b.lookup_fragment(&m_b, 5).await?.unwrap();
        assert_eq!(got_a.physical_rows, Some(100));
        assert_eq!(got_b.physical_rows, Some(999));
        assert!(got_a.deletion_file.is_none());
        assert!(got_b.deletion_file.is_some());

        // Even identical serialized bytes in two distinct stores must NOT alias.
        let frags_same: Vec<Fragment> = (0..8).map(|i| make_frag(i, 77, None)).collect();
        let cfg = cache_lsm_config();
        let m_same_a = cutover_flat_to_lsm(
            &store_a,
            &base,
            &make_flat_manifest(1, frags_same.clone()),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let m_same_b = cutover_flat_to_lsm(
            &store_b,
            &base,
            &make_flat_manifest(1, frags_same),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let _ = store_a.io_stats_incremental();
        let _ = store_b.io_stats_incremental();
        let _ = reader_a.lookup_fragment(&m_same_a, 0).await?;
        assert!(store_a.io_stats_incremental().read_iops >= 1);
        let _ = reader_b.lookup_fragment(&m_same_b, 0).await?;
        assert!(
            store_b.io_stats_incremental().read_iops >= 1,
            "distinct stores with identical memory:/// URLs must never alias cached leaves"
        );
        Ok(())
    }

    #[tokio::test]
    async fn two_tables_sharing_cache_isolated() -> Result<()> {
        let (store, _) = fresh_mem_store("two-tables-root").await?;
        let base_a = Path::from("tables/alpha");
        let base_b = Path::from("tables/beta");
        let shared_cache = Arc::new(SstCache::default());
        let cfg = cache_lsm_config();

        let frags_a: Vec<Fragment> = (0..32)
            .map(|i| make_frag(i, 100 + i as usize, None))
            .collect();
        let frags_b: Vec<Fragment> = (0..32)
            .map(|i| make_frag(i, 500 + i as usize, None))
            .collect();

        let m_a = cutover_flat_to_lsm(
            &store,
            &base_a,
            &make_flat_manifest(1, frags_a),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let m_b = cutover_flat_to_lsm(
            &store,
            &base_b,
            &make_flat_manifest(1, frags_b),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;

        let ra =
            LsmManifestReader::with_cache(Arc::clone(&store), base_a, Arc::clone(&shared_cache));
        let rb =
            LsmManifestReader::with_cache(Arc::clone(&store), base_b, Arc::clone(&shared_cache));

        assert_eq!(
            ra.lookup_fragment(&m_a, 7).await?.unwrap().physical_rows,
            Some(107)
        );
        assert_eq!(
            rb.lookup_fragment(&m_b, 7).await?.unwrap().physical_rows,
            Some(507)
        );

        // Warm re-reads hit cache with 0 GETs.
        let _ = store.io_stats_incremental();
        assert_eq!(
            ra.lookup_fragment(&m_a, 7).await?.unwrap().physical_rows,
            Some(107)
        );
        assert_eq!(
            rb.lookup_fragment(&m_b, 7).await?.unwrap().physical_rows,
            Some(507)
        );
        assert_eq!(store.io_stats_incremental().read_iops, 0);
        Ok(())
    }

    #[tokio::test]
    async fn failed_cas_abandoned_ssts_do_not_poison_live() -> Result<()> {
        let (store, base) = fresh_mem_store("cas-table").await?;
        let shared_cache = Arc::new(SstCache::with_capacity(512 * 1024));
        let cfg = cache_lsm_config();

        let frags: Vec<Fragment> = (0..128).map(|i| make_frag(i, 100, None)).collect();
        let live = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags.clone()),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let reader = LsmManifestReader::with_cache(
            Arc::clone(&store),
            base.clone(),
            Arc::clone(&shared_cache),
        );

        // Warm hot entry (frag 0).
        assert_eq!(
            reader
                .lookup_fragment(&live, 0)
                .await?
                .unwrap()
                .physical_rows,
            Some(100)
        );
        let _ = store.io_stats_incremental();

        // Build an abandoned SST commit (never published as live manifest).
        let mut abandoned_delta = empty_delta(3, "abandoned-3");
        for fid in 0..80u64 {
            abandoned_delta.push_upsert(Some(&frags[fid as usize]), &make_frag(fid, 9999, None))?;
        }
        let _abandoned =
            build_lsm_commit_manifest(&store, &base, &reader, &live, abandoned_delta, &cfg).await?;

        // Live snapshot must remain completely unpoisoned.
        assert_eq!(
            reader
                .lookup_fragment(&live, 0)
                .await?
                .unwrap()
                .physical_rows,
            Some(100)
        );
        assert_eq!(
            reader
                .lookup_fragment(&live, 50)
                .await?
                .unwrap()
                .physical_rows,
            Some(100)
        );
        assert_eq!(reader.resolve_all_fragments(&live).await?.len(), 128);
        assert!(
            reader
                .resolve_all_fragments(&live)
                .await?
                .iter()
                .all(|f| f.physical_rows == Some(100))
        );
        Ok(())
    }

    #[tokio::test]
    async fn full_scan_preserves_hot_leaves() -> Result<()> {
        let cfg = cache_lsm_config();
        let (store, base) = fresh_mem_store("scan-mix-ds").await?;
        // 256 KiB total -> 128 KiB leaf budget.
        let cache = Arc::new(SstCache::with_capacity(256 * 1024));
        let reader =
            LsmManifestReader::with_cache(Arc::clone(&store), base.clone(), Arc::clone(&cache));

        let frags: Vec<Fragment> = (0..256).map(|i| make_frag(i, 1000, None)).collect();
        let m = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;

        // Touch two hot leaves (frag 0 in pack 0, frag 64 in pack 1) twice to make them hot.
        for _ in 0..3 {
            let _ = reader.lookup_fragment(&m, 0).await?;
            let _ = reader.lookup_fragment(&m, 64).await?;
        }
        let _ = store.io_stats_incremental();
        cache.reset_stats();

        // Run a one-pass full scan across all 256 fragments (all 4 packs, 16 leaves).
        let all = reader.resolve_all_fragments(&m).await?;
        assert_eq!(all.len(), 256);

        // Re-read the 2 hot leaves immediately after the full scan!
        let _scan_io = store.io_stats_incremental();
        let _ = reader.lookup_fragment(&m, 0).await?;
        let _ = reader.lookup_fragment(&m, 64).await?;
        let hot_io = store.io_stats_incremental();
        assert_eq!(
            hot_io.read_iops, 0,
            "one-pass full scan must not evict hot protected point-lookup leaves"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cache_clear_clears_all_pools() -> Result<()> {
        let cfg = cache_lsm_config();
        let (store, base) = fresh_mem_store("clear-pools").await?;
        let cache = Arc::new(SstCache::default());
        let reader =
            LsmManifestReader::with_cache(Arc::clone(&store), base.clone(), Arc::clone(&cache));
        let frags: Vec<Fragment> = (0..32).map(|i| make_frag(i, 100, None)).collect();
        let m = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let _ = reader.lookup_fragment(&m, 0).await?;
        let st_before = cache.stats();
        assert!(st_before.superblocks.entries >= 1);
        assert!(st_before.pack_dicts.entries >= 1);
        assert!(st_before.leaf_pages.entries >= 1);
        cache.clear();
        let st_after = cache.stats();
        assert_eq!(st_after.superblocks.entries, 0);
        assert_eq!(st_after.pack_dicts.entries, 0);
        assert_eq!(st_after.leaf_pages.entries, 0);
        Ok(())
    }

    #[tokio::test]
    async fn immutable_path_leaf_cache_hit_and_store_isolation() -> Result<()> {
        let (store_a, base) = fresh_mem_store("ca-reuse-a").await?;
        let (store_b, _) = fresh_mem_store("ca-reuse-b").await?;
        let cache = Arc::new(SstCache::with_capacity(2 * 1024 * 1024));
        let cfg = cache_lsm_config();

        let frags: Vec<Fragment> = (0..32).map(|i| make_frag(i, 100, None)).collect();
        let m_a = cutover_flat_to_lsm(
            &store_a,
            &base,
            &make_flat_manifest(1, frags.clone()),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let m_b = cutover_flat_to_lsm(
            &store_b,
            &base,
            &make_flat_manifest(1, frags),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let reader_a =
            LsmManifestReader::with_cache(Arc::clone(&store_a), base.clone(), Arc::clone(&cache));
        let reader_b =
            LsmManifestReader::with_cache(Arc::clone(&store_b), base.clone(), Arc::clone(&cache));

        let _ = reader_a.lookup_fragment(&m_a, 16).await?;
        let _ = store_a.io_stats_incremental();
        cache.reset_stats();
        let got = reader_a.lookup_fragment(&m_a, 16).await?.unwrap();
        assert_eq!(got.id, 16);
        assert_eq!(store_a.io_stats_incremental().read_iops, 0);
        assert_eq!(cache.stats().ipc_decodes, 0);

        let _ = store_b.io_stats_incremental();
        let got_b = reader_b.lookup_fragment(&m_b, 16).await?.unwrap();
        assert_eq!(got_b.id, 16);
        assert!(store_b.io_stats_incremental().read_iops >= 1);
        Ok(())
    }
}

mod corrupt_fail_closed {
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::Result;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::{Path, Storage};
    use lance_table::feature_flags::FLAG_MANIFEST_LSM;
    use lance_table::format::{
        DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest,
        RowDatasetVersionMeta, pb,
    };
    use lance_table::io::manifest_lsm::arrow_leaf::{
        LeafSchemaKind, decode_leaf_ipc_batch, encode_frag_base_leaf_ipc,
        encode_frag_delta_leaf_ipc, materialize_frag_base_batch,
    };
    use lance_table::io::manifest_lsm::codec::{LayoutDictBuilder, LayoutDictResolver};
    use lance_table::io::manifest_lsm::{
        LsmConfig, cutover_flat_to_lsm, make_replace_deletion_action,
    };

    fn test_schema() -> Schema {
        let arrow = ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("a", DataType::Int32, true),
        ]);
        Schema::try_from(&arrow).unwrap()
    }

    fn df(
        path: &str,
        fields: Vec<i32>,
        col_indices: Vec<i32>,
        base_id: Option<u32>,
        size: u64,
    ) -> DataFile {
        let mut f = DataFile::new(
            path.to_string(),
            fields,
            col_indices,
            ConcreteFileVersion::V2_2,
            NonZero::new(size),
            base_id,
        );
        f.file_metadata_size_bytes = NonZero::new(128);
        f
    }

    fn base_frag(id: u64, files: Vec<DataFile>, physical_rows: usize) -> Fragment {
        Fragment {
            id,
            files,
            deletion_file: None,
            physical_rows: Some(physical_rows),
            row_id_meta: None,
            created_at_version_meta: None,
            last_updated_at_version_meta: None,
            overlays: vec![],
            clustering_id: None,
            metadata: HashMap::new(),
        }
    }

    fn make_del(
        id: u64,
        read_version: u64,
        num_deleted: Option<usize>,
        base_id: Option<u32>,
        path: Option<&str>,
        inline: Option<&'static [u8]>,
    ) -> DeletionFile {
        DeletionFile {
            read_version,
            id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: num_deleted,
            base_id,
            path: path.map(str::to_string),
            inline: inline.map(bytes::Bytes::from_static),
        }
    }

    fn make_flat_manifest(version: u64, frags: Vec<Fragment>) -> Manifest {
        let mut m = Manifest::new(
            test_schema(),
            Arc::new(frags.clone()),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        m.version = version;
        m.timestamp_nanos = version as u128 * 1_000_000;
        m.max_fragment_id = frags.iter().map(|f| f.id as u32).max();
        m
    }

    #[tokio::test]
    async fn corrupted_routing_filter_dict_block_and_manifest_flags_fail_closed() -> Result<()> {
        let store = Arc::new(Storage::memory());
        let base_path = Path::from("corrupt_suite");
        let frags: Vec<Fragment> = (0..8)
            .map(|id| {
                base_frag(
                    id,
                    vec![df(&format!("f{id}.lance"), vec![0], vec![0], None, 100)],
                    50,
                )
            })
            .collect();
        let act0 = make_replace_deletion_action(
            &frags[0],
            Some(&make_del(1, 2, Some(5), None, None, None)),
        )?;

        let mut dict = LayoutDictBuilder::default();
        let (leaf_bytes, _) = encode_frag_base_leaf_ipc(&frags[..1], &mut dict)?;
        let batch = decode_leaf_ipc_batch(&leaf_bytes, LeafSchemaKind::FragmentBase)?;
        let empty_dict = LayoutDictResolver::from_proto(&pb::LayoutDictionary { shapes: vec![] });
        assert!(materialize_frag_base_batch(&batch, &empty_dict).is_err());

        let (mut bad_leaf, _) = encode_frag_delta_leaf_ipc(&[act0], None)?;
        if let Some(last) = bad_leaf.last_mut() {
            *last ^= 0x55;
        }
        assert!(decode_leaf_ipc_batch(&bad_leaf, LeafSchemaKind::FragmentDelta).is_err());

        let bad_dir = pb::FragmentDeltaPackRef {
            added_fragments: 0,
            removed_fragments: 0,
            object: Some(pb::RelativeObjectRef {
                relative_path: "_meta/sst/bad.sst".into(),
                base_id: None,
                file_size_bytes: 128,
            }),
            min_fragment_id: 99,
            max_fragment_id: 1,
            num_entries: 1,
            visible_rows_delta: 0,
            footer_size_bytes: 64,
        };
        assert!(
            lance_table::format::manifest_lsm::validate_fragment_delta_pack_ref(
                &bad_dir,
                Some(100),
                "bad_dir"
            )
            .is_err()
        );

        let flat = make_flat_manifest(1, frags.clone());
        let cfg = LsmConfig::default();
        let lsm = cutover_flat_to_lsm(&store, &base_path, &flat, &[], 1, 1_000_000, &cfg).await?;
        let mut bad_pb = pb::Manifest::from(&lsm);
        bad_pb.manifest_lsm.as_mut().unwrap().format_version = 99;
        assert!(Manifest::try_from(bad_pb).is_err());

        let mut half_flag = pb::Manifest::from(&lsm);
        half_flag.reader_feature_flags &= !FLAG_MANIFEST_LSM;
        assert!(Manifest::try_from(half_flag).is_err());

        let mut non_empty = pb::Manifest::from(&lsm);
        non_empty.fragments.push(pb::DataFragment::from(&frags[0]));
        assert!(Manifest::try_from(non_empty).is_err());

        let mut created_col = frags[0].clone();
        created_col.created_at_version_meta = Some(RowDatasetVersionMeta::Column);
        assert!(created_col.has_spilled_row_lineage());
        let mut updated_col = frags[0].clone();
        updated_col.last_updated_at_version_meta = Some(RowDatasetVersionMeta::Column);
        assert!(updated_col.has_spilled_row_lineage());

        Ok(())
    }
}
