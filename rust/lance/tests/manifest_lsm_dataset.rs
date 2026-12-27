// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Dataset-level Manifest LSM integration tests covering caller compatibility,
//! cleanup cache sharing, operability, split planning, row-offset projection,
//! corruption fail-closed checks, and streaming pack scans.

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use chrono::TimeDelta;
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::{CleanupPolicyBuilder, cleanup_old_versions};
use lance::dataset::index::frag_reuse::cleanup_frag_reuse_index;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::{WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance_arrow::FixedSizeListArrayExt;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_io::storage::{
    BackendWrapper, CopyOptions, Error as StorageError, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, PaginatedListOptions, PaginatedListResult, Path,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as OSResult,
    StorageBackend as OSObjectStore, StorageParams,
};
use lance_linalg::distance::MetricType;
use lance_table::format::LsmDomain;
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmConfig, SstCache, is_maintenance_required_error,
};

#[derive(Debug, Default)]
struct CountingFaultState {
    meta_gets: AtomicUsize,
    meta_get_ranges: AtomicUsize,
    meta_get_bytes: AtomicUsize,
    meta_get_paths: Mutex<BTreeMap<String, usize>>,
    meta_puts: Mutex<Vec<String>>,
    fail_put_substring: Mutex<Option<String>>,
    fail_next_put_once: AtomicBool,
}

impl CountingFaultState {
    fn reset(&self) {
        self.meta_gets.store(0, Ordering::SeqCst);
        self.meta_get_ranges.store(0, Ordering::SeqCst);
        self.meta_get_bytes.store(0, Ordering::SeqCst);
        self.meta_get_paths.lock().unwrap().clear();
        self.meta_puts.lock().unwrap().clear();
    }

    fn total_meta_reads(&self) -> usize {
        self.meta_gets.load(Ordering::SeqCst) + self.meta_get_ranges.load(Ordering::SeqCst)
    }

    fn meta_get_bytes(&self) -> usize {
        self.meta_get_bytes.load(Ordering::SeqCst)
    }

    fn distinct_meta_paths(&self) -> usize {
        self.meta_get_paths.lock().unwrap().len()
    }

    fn distinct_sst_paths(&self) -> usize {
        self.meta_get_paths
            .lock()
            .unwrap()
            .keys()
            .filter(|p| p.contains("/_meta/sst/"))
            .count()
    }

    fn meta_puts_count(&self) -> usize {
        self.meta_puts.lock().unwrap().len()
    }

    fn sst_puts_count(&self) -> usize {
        self.meta_puts
            .lock()
            .unwrap()
            .iter()
            .filter(|p| p.contains("/_meta/sst/"))
            .count()
    }

    fn max_reads_per_sst_object(&self) -> (String, usize) {
        self.meta_get_paths
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p.contains("/_meta/sst/"))
            .max_by_key(|(_, count)| *count)
            .map(|(p, c)| (p.clone(), *c))
            .unwrap_or_default()
    }
}

#[derive(Debug)]
struct CountingFaultStore {
    inner: Arc<dyn OSObjectStore>,
    state: Arc<CountingFaultState>,
}

impl std::fmt::Display for CountingFaultStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingFaultStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl OSObjectStore for CountingFaultStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        let s = location.as_ref();
        if s.contains("/_meta/") {
            let should_fail = self
                .state
                .fail_put_substring
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|needle| s.contains(needle));
            if should_fail && self.state.fail_next_put_once.swap(false, Ordering::SeqCst) {
                return Err(StorageError::Generic {
                    store: "CountingFaultStore",
                    source: format!("injected PUT failure on {s}").into(),
                });
            }
            self.state.meta_puts.lock().unwrap().push(s.to_string());
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> OSResult<GetResult> {
        let s = location.as_ref();
        let range = options.range.clone();
        let result = self.inner.get_opts(location, options).await?;
        if s.contains("/_meta/") {
            let bytes = if range.is_some() {
                self.state.meta_get_ranges.fetch_add(1, Ordering::SeqCst);
                result.range.end.saturating_sub(result.range.start) as usize
            } else {
                self.state.meta_gets.fetch_add(1, Ordering::SeqCst);
                result.meta.size as usize
            };
            self.state.meta_get_bytes.fetch_add(bytes, Ordering::SeqCst);
            *self
                .state
                .meta_get_paths
                .lock()
                .unwrap()
                .entry(s.to_string())
                .or_default() += 1;
        }
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> OSResult<Vec<bytes::Bytes>> {
        let s = location.as_ref();
        let result = self.inner.get_ranges(location, ranges).await?;
        if s.contains("/_meta/") {
            self.state
                .meta_get_ranges
                .fetch_add(ranges.len(), Ordering::SeqCst);
            let bytes: usize = result.iter().map(|b| b.len()).sum();
            self.state.meta_get_bytes.fetch_add(bytes, Ordering::SeqCst);
            *self
                .state
                .meta_get_paths
                .lock()
                .unwrap()
                .entry(s.to_string())
                .or_default() += 1;
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OSResult<Path>>,
    ) -> BoxStream<'static, OSResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> OSResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> OSResult<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> OSResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> OSResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

#[derive(Debug)]
struct CountingFaultWrapper {
    state: Arc<CountingFaultState>,
}

impl BackendWrapper for CountingFaultWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn OSObjectStore>,
    ) -> Arc<dyn OSObjectStore> {
        Arc::new(CountingFaultStore {
            inner: original,
            state: Arc::clone(&self.state),
        })
    }
}

fn test_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]))
}

fn make_batch(start: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count).collect();
    let labels: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .unwrap()
}

fn make_extra_batch(start: i32, count: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("score", DataType::Int32, false),
    ]));
    let ids: Vec<i32> = (start..start + count).collect();
    let scores: Vec<i32> = ids.iter().map(|i| i * 10).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(scores)),
        ],
    )
    .unwrap()
}

fn lsm_config_external() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
}

async fn collect_id_scores(ds: &Dataset) -> BTreeMap<i32, i32> {
    let batches = ds
        .scan()
        .project(&["id", "score"])
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    let mut out = BTreeMap::new();
    for b in batches {
        let b = b.unwrap();
        let ids = b.column(0).as_primitive::<Int32Type>();
        let scores = b.column(1).as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            out.insert(ids.value(i), scores.value(i));
        }
    }
    out
}

async fn write_dataset(uri: &str, batches: Vec<RecordBatch>, lsm: bool) -> Dataset {
    let schema = batches[0].schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    if lsm {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .unwrap();
    }
    ds
}

#[tokio::test]
async fn test_merge_join_and_delta_on_lsm_match_flat() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let flat_uri = format!("{tmp}/flat");
    let lsm_uri = format!("{tmp}/lsm");

    let initial = vec![make_batch(0, 4), make_batch(4, 4), make_batch(8, 4)];
    let mut flat = write_dataset(&flat_uri, initial.clone(), false).await;
    let mut lsm = write_dataset(&lsm_uri, initial, true).await;

    let v_before_flat = flat.version().version;
    let v_before_lsm = lsm.version().version;

    // 1. Merge join (previously P0 silent empty merge on LSM)
    let extra_flat = make_extra_batch(0, 12);
    let extra_lsm = make_extra_batch(0, 12);
    flat.merge(
        RecordBatchIterator::new(vec![Ok(extra_flat.clone())], extra_flat.schema()),
        "id",
        "id",
    )
    .await
    .unwrap();
    lsm.merge(
        RecordBatchIterator::new(vec![Ok(extra_lsm.clone())], extra_lsm.schema()),
        "id",
        "id",
    )
    .await
    .unwrap();

    let flat_scores = collect_id_scores(&flat).await;
    let lsm_scores = collect_id_scores(&lsm).await;
    assert_eq!(flat_scores.len(), 12);
    assert_eq!(
        lsm_scores, flat_scores,
        "LSM merge_join must populate every fragment, matching Flat"
    );

    // Reopen cold to confirm merged column files were committed durably
    let lsm_reopened = Dataset::open(&lsm_uri).await.unwrap();
    assert_eq!(collect_id_scores(&lsm_reopened).await, flat_scores);

    // 2. Append + delete, then verify DatasetDelta (inserted + deleted row ids)
    let append_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
        Field::new("score", DataType::Int32, true),
    ]));
    let append_batch = RecordBatch::try_new(
        append_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![12, 13, 14, 15])),
            Arc::new(StringArray::from(vec![
                "row-12", "row-13", "row-14", "row-15",
            ])),
            Arc::new(Int32Array::from(vec![
                Some(120),
                Some(130),
                Some(140),
                Some(150),
            ])),
        ],
    )
    .unwrap();
    flat.append(
        RecordBatchIterator::new(vec![Ok(append_batch.clone())], append_schema.clone()),
        None,
    )
    .await
    .unwrap();
    lsm.append(
        RecordBatchIterator::new(vec![Ok(append_batch)], append_schema),
        None,
    )
    .await
    .unwrap();
    flat.delete("id IN (1, 5, 9)").await.unwrap();
    lsm.delete("id IN (1, 5, 9)").await.unwrap();

    let mut flat_deleted = Vec::new();
    let mut s = flat
        .delta()
        .compared_against_version(v_before_flat)
        .build()
        .unwrap()
        .get_deleted_row_ids()
        .await
        .unwrap();
    while let Some(b) = s.next().await {
        flat_deleted.push(b.unwrap().num_rows());
    }
    let mut lsm_deleted = Vec::new();
    let mut s = lsm
        .delta()
        .compared_against_version(v_before_lsm)
        .build()
        .unwrap()
        .get_deleted_row_ids()
        .await
        .unwrap();
    while let Some(b) = s.next().await {
        lsm_deleted.push(b.unwrap().num_rows());
    }
    assert_eq!(lsm_deleted.iter().sum::<usize>(), 3);
    assert_eq!(lsm_deleted, flat_deleted);

    let mut lsm_inserted = 0usize;
    let mut s = lsm
        .delta()
        .compared_against_version(v_before_lsm)
        .build()
        .unwrap()
        .get_inserted_rows()
        .await
        .unwrap();
    while let Some(b) = s.next().await {
        lsm_inserted += b.unwrap().num_rows();
    }
    assert_eq!(lsm_inserted, 4);
}

#[tokio::test]
async fn test_index_stats_pruning_and_frag_reuse_cleanup_on_lsm() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let lsm_uri = format!("{tmp}/lsm_idx");
    let mut ds = write_dataset(
        &lsm_uri,
        vec![make_batch(0, 4), make_batch(4, 4), make_batch(8, 4)],
        true,
    )
    .await;

    // Create scalar index on LSM table
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .unwrap();

    // Statistics should report indexed rows (not 0 from empty manifest.fragments)
    let stats_json = ds.index_statistics("id_btree").await.unwrap();
    let stats: serde_json::Value = serde_json::from_str(&stats_json).unwrap();
    assert_eq!(
        stats["num_indexed_rows"].as_u64().unwrap(),
        12,
        "LSM index_statistics must resolve fragments: {stats_json}"
    );
    assert_eq!(stats["num_unindexed_rows"].as_u64().unwrap(), 0);

    // Compact files to create fragment-reuse history, then ensure cleanup_frag_reuse_index
    // does NOT silently delete healthy index segments (P0 bug if live bitmap is empty).
    compact_files(&mut ds, CompactionOptions::default(), None)
        .await
        .unwrap();
    let indices_before = ds.load_indices().await.unwrap();
    assert!(
        indices_before.iter().any(|i| i.name == "id_btree"),
        "expected id_btree before frag_reuse cleanup"
    );
    cleanup_frag_reuse_index(&mut ds).await.unwrap();
    let indices_after = ds.load_indices().await.unwrap();
    assert!(
        indices_after.iter().any(|i| i.name == "id_btree"),
        "cleanup_frag_reuse_index must NOT delete healthy segments on LSM tables"
    );

    // Verify indexed query still returns exact rows
    let rows = ds
        .scan()
        .project(&["id"])
        .unwrap()
        .filter("id >= 8")
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    let total: usize = rows.into_iter().map(|b| b.unwrap().num_rows()).sum();
    assert_eq!(total, 4);
}

#[tokio::test]
async fn test_vector_subset_create_and_training_sample_on_lsm() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/lsm_vec");

    let dim = 4;
    let make_vec_batch = |start: i32, count: usize| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                false,
            ),
        ]));
        let ids: Vec<i32> = (start..start + count as i32).collect();
        let vals: Vec<f32> = ids
            .iter()
            .flat_map(|i| (0..dim).map(move |d| (*i as f32) + d as f32 * 0.1))
            .collect();
        let arr = FixedSizeListArray::try_new_from_values(Float32Array::from(vals), dim).unwrap();
        RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(ids)), Arc::new(arr)]).unwrap()
    };

    let mut ds = write_dataset(
        &uri,
        vec![make_vec_batch(0, 64), make_vec_batch(64, 64)],
        true,
    )
    .await;

    let all_ids: Vec<u32> = ds
        .resolve_fragments()
        .await
        .unwrap()
        .iter()
        .map(|f| f.id as u32)
        .collect();
    assert!(all_ids.len() >= 2);

    // Passing all fragment IDs exercises effective_vector_fragments() AND should_train_index()
    // AND vector/utils.rs training sample resolution on an LSM table.
    let params = VectorIndexParams::ivf_flat(2, MetricType::L2);
    ds.create_index_builder(&["vec"], IndexType::Vector, &params)
        .name("vec_idx".to_string())
        .fragments(all_ids.clone())
        .await
        .unwrap();

    let indices = ds.load_indices().await.unwrap();
    let vec_meta = indices.iter().find(|i| i.name == "vec_idx").unwrap();
    let bm = vec_meta.fragment_bitmap.as_ref().unwrap();
    assert_eq!(bm.len(), all_ids.len() as u64);
    for id in all_ids {
        assert!(bm.contains(id));
    }
}

#[tokio::test]
async fn test_tracked_files_fails_closed_on_lsm() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/lsm_files");
    let ds = write_dataset(&uri, vec![make_batch(0, 8)], true).await;

    // Healthy external LSM tables must resolve and emit tracked data/manifest rows.
    let healthy_batches: Vec<_> = ds
        .tracked_files()
        .await
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .expect("tracked_files must succeed on a healthy Manifest LSM table");
    let has_data_file = healthy_batches.iter().any(|batch| {
        let ty_col = batch
            .column_by_name("type")
            .unwrap()
            .as_dictionary::<arrow_array::types::Int8Type>();
        let values = ty_col.values().as_string::<i32>();
        (0..batch.num_rows()).any(|i| values.value(ty_col.keys().value(i) as usize) == "data file")
    });
    assert!(
        has_data_file,
        "tracked_files must emit data file rows for external Manifest LSM snapshots"
    );

    // When external LSM SST metadata is missing/unreadable, tracked_files must still fail
    // closed with an explicit error instead of silently returning an empty fragment list.
    let cold = DatasetBuilder::from_uri(&uri)
        .with_session(Arc::new(lance::session::Session::new(
            0,
            0,
            Default::default(),
        )))
        .load()
        .await
        .unwrap();
    std::fs::remove_dir_all(std::path::Path::new(&uri).join("_meta")).unwrap();
    let results: Vec<_> = cold.tracked_files().await.collect().await;
    assert!(
        results.iter().any(Result::is_err),
        "tracked_files must fail closed when external Manifest LSM metadata is unreadable"
    );
}

#[tokio::test]
async fn test_cleanup_shares_sst_cache_across_versions() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/lsm_gc_cache");
    let state = Arc::new(CountingFaultState::default());
    let params = StorageParams {
        backend_wrappers: vec![Arc::new(CountingFaultWrapper {
            state: Arc::clone(&state),
        })],
        ..Default::default()
    };

    let reader = RecordBatchIterator::new(vec![Ok(make_batch(0, 4))], test_schema());
    let mut ds = Dataset::write(
        reader,
        &uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            store_params: Some(params.clone()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .unwrap();

    // Create multiple LSM versions that share the same immutable L2 base SSTs.
    for i in 1..6 {
        let b = make_batch(i * 4, 4);
        ds.append(RecordBatchIterator::new(vec![Ok(b)], test_schema()), None)
            .await
            .unwrap();
    }
    ds.compact_metadata(
        LsmDomain::Frag,
        Some(LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..lsm_config_external()
        }),
    )
    .await
    .unwrap();

    // Clear counters and run cleanup across all versions (dry-run / no delete).
    state.reset();
    let ds_open = DatasetBuilder::from_uri(&uri)
        .with_store_params(params)
        .load()
        .await
        .unwrap();
    let policy = CleanupPolicyBuilder::default()
        .before_timestamp(chrono::Utc::now() + TimeDelta::seconds(1))
        .build();
    let _stats = cleanup_old_versions(&ds_open, policy).await.unwrap();

    let (hottest_sst, max_reads) = state.max_reads_per_sst_object();
    assert!(
        state.total_meta_reads() > 0,
        "expected cleanup to read LSM metadata objects"
    );
    // With shared cleanup-local SstCache, immutable SSTs should be fetched once
    // (or at most once per distinct cache pool lookup during cutover/compaction),
    // not once per inspected manifest version.
    assert!(
        max_reads <= 2,
        "expected shared cleanup SstCache to prevent re-reading {hottest_sst} per version (got {max_reads} reads)"
    );
}

#[tokio::test]
async fn test_oss_operability_inspect_maintain_stall_recover_and_overhead() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/lsm_ops");
    let state = Arc::new(CountingFaultState::default());
    let params = StorageParams {
        backend_wrappers: vec![Arc::new(CountingFaultWrapper {
            state: Arc::clone(&state),
        })],
        ..Default::default()
    };

    let reader = RecordBatchIterator::new(vec![Ok(make_batch(0, 4))], test_schema());
    let mut ds = Dataset::write(
        reader,
        &uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            store_params: Some(params.clone()),
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // Configure strict small threshold to demonstrate inspecting debt & stall recovery.
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 4,
        max_l1_runs: 2,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    };
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await.unwrap();

    // 1. Inspect accumulating work
    for i in 1..4 {
        let b = make_batch(i * 4, 4);
        ds.append(RecordBatchIterator::new(vec![Ok(b)], test_schema()), None)
            .await
            .unwrap();
    }
    let lsm_meta = ds.manifest.manifest_lsm.as_ref().unwrap();
    assert_eq!(lsm_meta.total_fragments, 4);
    let l0_before = lsm_meta.fragment_l0_tail.len();
    assert!(
        l0_before >= 1,
        "expected accumulating L0 entries before maintenance"
    );

    // 2. Inject PUT failure during maintenance, verify live snapshot untouched & recovery works
    *state.fail_put_substring.lock().unwrap() = Some("/_meta/sst/".to_string());
    state.fail_next_put_once.store(true, Ordering::SeqCst);
    let drain_cfg = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg.clone()
    };
    let injected_err = ds
        .compact_metadata(LsmDomain::Frag, Some(drain_cfg.clone()))
        .await;
    assert!(injected_err.is_err(), "expected injected PUT failure");
    assert_eq!(ds.count_rows(None).await.unwrap(), 16);

    // Retry maintenance cleanly without fault
    let compacted = ds
        .compact_metadata(LsmDomain::Frag, Some(drain_cfg))
        .await
        .unwrap();
    assert!(compacted);
    assert_eq!(
        ds.manifest
            .manifest_lsm
            .as_ref()
            .unwrap()
            .fragment_l0_tail
            .len(),
        0
    );
    assert_eq!(ds.count_rows(None).await.unwrap(), 16);

    // Verify typed stall detection helper recognizes MAINTENANCE_REQUIRED_PREFIX
    let synth_stall = lance::Error::not_supported(
        "Metadata maintenance required for Frag before another flush (8 pending runs).",
    );
    assert!(is_maintenance_required_error(&synth_stall));
    assert!(!is_maintenance_required_error(&lance::Error::internal(
        "other"
    )));

    // 3. Measure instrumentation overhead (SstCache::stats() + LsmReadDiagnostics snapshot)
    let cache = SstCache::default();
    let iters = 10_000usize;
    let t0 = Instant::now();
    let mut sink = 0u64;
    for _ in 0..iters {
        let s = cache.stats();
        sink = sink.wrapping_add(s.leaf_pages.hits + s.frag_delta_meta.hits + s.superblocks.hits);
    }
    let stats_ns_per_call = t0.elapsed().as_nanos() as f64 / iters as f64;
    assert_eq!(sink, 0);

    let diag = cache.diagnostics();
    let t1 = Instant::now();
    for _ in 0..iters {
        let snap = diag.snapshot();
        sink = sink.wrapping_add(snap.superblock_hits + snap.leaf_hits);
    }
    let diag_ns_per_call = t1.elapsed().as_nanos() as f64 / iters as f64;
    assert_eq!(sink, 0);
    let _ = (stats_ns_per_call, diag_ns_per_call);
}

// The counts and the async resolver must agree with every legacy public view.
#[tokio::test]
async fn sync_inventory_after_reopen() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    for lsm in [false, true] {
        let uri = format!("{tmp}/test-{lsm}");
        let ds = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await;
        drop(ds);
        let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        assert_eq!(ds.is_manifest_lsm(), lsm);
        assert_eq!(ds.count_fragments(), 2);
        assert_eq!(ds.count_rows(None).await.unwrap(), 8);
        let sync = (
            ds.get_fragments().len(),
            ds.iter_fragments().count(),
            ds.fragments().len(),
            ds.get_fragment(0).is_some(),
            ds.fragment_bitmap().len(),
        );
        assert_eq!(ds.resolve_file_fragments().await.unwrap().len(), 2);
        assert_eq!(
            sync,
            (2, 2, 2, true, 2),
            "sync fragment inventory for lsm={lsm}"
        );
    }
}

#[rstest::rstest]
#[case::small(4)]
#[case::boundary(256)]
#[case::fallback(257)]
#[tokio::test]
async fn stable_ids_after_reopen(#[case] n: usize) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let ids = (0..n as u64).rev().collect::<Vec<_>>();
    for lsm in [false, true] {
        let uri = format!("{tmp}/stable-{lsm}");
        let ds = write_dataset(&uri, vec![make_batch(0, 260)], lsm).await;
        drop(ds);
        let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        assert_eq!(ds.is_manifest_lsm(), lsm);
        assert!(ds.manifest().uses_stable_row_ids());
        let proj = ds.schema().project(&["id"]).unwrap();
        let batch = ds.take_rows(&ids, proj).await.unwrap();
        assert_eq!(
            batch.num_rows(),
            n,
            "take_rows returned wrong length for lsm={lsm}"
        );
        let values = batch["id"].as_primitive::<Int32Type>();
        for (pos, id) in ids.iter().enumerate() {
            assert_eq!(values.value(pos), *id as i32, "lsm={lsm} at offset {pos}");
        }
    }
}

#[tokio::test]
async fn cold_and_warm_stable_take() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    for lsm in [false, true] {
        let uri = format!("{tmp}/ordered-{lsm}");
        let ds = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await;
        drop(ds);
        let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        let projection = ds.schema().project(&["id"]).unwrap();
        let ids = [7, 0, 7, 4];
        let cold = ds.take_rows(&ids, projection.clone()).await.unwrap();
        let _ = lance::dataset::rowids::get_row_id_index(&ds)
            .await
            .unwrap()
            .unwrap();
        let warm = ds.take_rows(&ids, projection).await.unwrap();
        let values =
            |batch: &RecordBatch| batch["id"].as_primitive::<Int32Type>().values().to_vec();
        let expected = vec![7, 0, 7, 4];
        assert_eq!(
            (values(&cold), values(&warm)),
            (expected.clone(), expected),
            "lsm={lsm}"
        );
    }
}

#[tokio::test]
async fn logical_offsets_control() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    for lsm in [false, true] {
        let uri = format!("{tmp}/offsets-{lsm}");
        let ds = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await;
        drop(ds);
        let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        let result = ds
            .take(&[7, 0, 7, 4], ds.schema().project(&["id"]).unwrap())
            .await
            .unwrap();
        assert_eq!(
            result["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[7, 0, 7, 4]
        );
    }
}

#[rstest::rstest]
#[case::flat(false, false)]
#[case::flat_append(false, true)]
#[case::external(true, false)]
#[case::external_append(true, true)]
#[tokio::test]
async fn lazy_review_staged_reads(#[case] lsm: bool, #[case] append: bool) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staging");
    drop(write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await);
    let base = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(base.count_rows(None).await?, 8);
    let mut tx = base.begin_experimental_transaction().await?;
    if append {
        tx.append(vec![make_batch(8, 4)]).await?;
    }
    let batch = tx.scan()?.try_into_batch().await?;
    let mut ids = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    let end = if append { 12 } else { 8 };
    assert_eq!(ids, (0..end).collect::<Vec<_>>());
    assert_eq!(base.count_rows(None).await?, 8);
    Ok(())
}

#[rstest::rstest]
#[case::worker_one_pack(16, false)]
#[case::worker_four_packs(64, false)]
#[case::worker_eight_packs(128, false)]
#[case::bound_four_packs(64, true)]
#[case::bound_eight_packs(128, true)]
#[tokio::test]
async fn lazy_review_one_worker_slice(#[case] count: i32, #[case] bind: bool) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/slice");
    let batches = (0..count).map(|i| make_batch(i * 4, 4)).collect();
    drop(write_dataset(&uri, batches, true).await);
    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    assert_eq!(ds.count_fragments(), count as usize);
    state.reset();
    let mut worker = ds.scan();
    if bind {
        let view = lance_table_runtime::TableView::from(&ds);
        let fragment = view.resolve_fragment(2).await?.expect("fragment 2 exists");
        worker.with_fragments(vec![fragment]);
    }
    worker
        .with_fragment_slices(&[lance::dataset::scanner::FragmentSlice {
            fragment_id: 2,
            row_offset: 1,
            row_count: 2,
        }])
        .await?;
    let batch = worker.try_into_batch().await?;
    assert_eq!(
        batch["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[9, 10]
    );
    let paths = state.meta_get_paths.lock().unwrap();
    let packs = paths.keys().filter(|p| p.contains("/_meta/sst/")).count();
    // Performance target for this disjoint, clean fixture.
    assert_eq!(
        packs, 1,
        "distinct SSTs for two rows in {count} fragments, bind={bind}"
    );
    Ok(())
}

#[rstest::rstest]
#[case::unfiltered_four_packs(64, false)]
#[case::filtered_four_packs(64, true)]
#[case::unfiltered_eight_packs(128, false)]
#[case::filtered_eight_packs(128, true)]
#[tokio::test]
async fn lazy_review_scoped_planning(
    #[case] count: i32,
    #[case] filtered: bool,
) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/scoped-planning");
    let batches = (0..count).map(|i| make_batch(i * 4, 4)).collect();
    drop(write_dataset(&uri, batches, true).await);
    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    assert_eq!(ds.count_fragments(), count as usize);
    state.reset();

    let view = lance_table_runtime::TableView::from(&ds);
    let fragment = view.resolve_fragment(2).await?.expect("fragment 2 exists");
    let mut scanner = ds.scan();
    scanner.with_fragments(vec![fragment]);
    if filtered {
        scanner.filter("id >= 9")?;
    }
    let splits = scanner.plan_splits(&Default::default()).await?;
    let intervals = splits
        .iter()
        .flatten()
        .map(|s| (s.fragment_id, s.row_offset, s.row_count))
        .collect::<Vec<_>>();
    assert_eq!(intervals, [(2, 0, 4)]);

    let paths = state.meta_get_paths.lock().unwrap();
    let packs = paths.keys().filter(|p| p.contains("/_meta/sst/")).count();
    assert_eq!(
        packs, 1,
        "distinct SSTs while planning fragment 2 of {count}, filtered={filtered}"
    );
    Ok(())
}

#[rstest::rstest]
#[case::flat("flat")]
#[case::external("external")]
#[tokio::test]
async fn lazy_review_scalar_lookup(#[case] mode: &str) -> lance::Result<()> {
    use lance_index::scalar::BuiltinIndexType;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/scalar-lookup");
    let mut ds = write_dataset_with_mode_and_row_ids(
        &uri,
        (0..4).map(|i| make_batch(i * 4, 4)).collect(),
        mode,
        false,
    )
    .await;
    ds.create_index(
        &["id"],
        IndexType::ZoneMap,
        None,
        &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
        false,
    )
    .await?;
    let version = ds.version().version;
    drop(ds);

    let pinned = DatasetBuilder::from_uri(&uri)
        .with_version(version)
        .load()
        .await?;
    let indices = pinned.load_indices().await?;
    assert_eq!(indices.len(), 1);
    let coverage = indices[0]
        .fragment_bitmap
        .as_ref()
        .expect("zone map coverage");
    assert_eq!(coverage.iter().collect::<Vec<_>>(), [0, 1, 2, 3]);
    let selected = pinned
        .load_scalar_index(lance_index::IndexCriteria::default().for_column("id"))
        .await?;
    assert_eq!(
        selected.as_ref().map(|idx| idx.uuid),
        Some(indices[0].uuid),
        "{mode} scalar lookup should see the registered index"
    );
    Ok(())
}

#[rstest::rstest]
#[case::flat_wide("flat", false)]
#[case::external_wide("external", false)]
#[case::flat_siblings("flat", true)]
#[case::external_siblings("external", true)]
#[tokio::test]
async fn lazy_review_index_replacement(
    #[case] mode: &str,
    #[case] siblings: bool,
) -> lance::Result<()> {
    use lance_index::scalar::BuiltinIndexType;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/replacement");
    let mut ds = write_dataset_with_mode_and_row_ids(
        &uri,
        (0..2).map(|i| make_batch(i * 4, 4)).collect(),
        mode,
        false,
    )
    .await;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
    let name = "id_zones";
    let scopes = if siblings {
        vec![vec![0], vec![1]]
    } else {
        vec![vec![0, 1]]
    };
    let mut segments = Vec::new();
    for scope in scopes {
        let segment = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(name.into())
            .fragments(scope)
            .execute_uncommitted()
            .await?;
        segments.push(segment);
    }
    let old = segments.last().unwrap().uuid;
    ds.commit_existing_index_segments(name, "id", segments)
        .await?;
    drop(ds);
    let mut ds = DatasetBuilder::from_uri(&uri).load().await?;
    let before = ds.load_indices_by_name(name).await?;
    assert_eq!(before.len(), if siblings { 2 } else { 1 });
    assert!(
        before
            .iter()
            .any(|idx| idx.uuid == old && idx.fragment_bitmap.as_ref().unwrap().contains(1))
    );
    let version = ds.version().version;
    let replacement = ds
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name(name.into())
        .replace(true)
        .fragments(vec![0])
        .execute_uncommitted()
        .await?;
    assert_eq!(
        replacement
            .fragment_bitmap
            .as_ref()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [0]
    );
    let new = replacement.uuid;
    let result = ds
        .commit_existing_index_segments(name, "id", vec![replacement])
        .await;
    let after = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(after.count_rows(None).await?, 8);
    let committed = after.load_indices_by_name(name).await?;
    let coverage: Vec<_> = committed
        .iter()
        .map(|idx| idx.fragment_bitmap.clone())
        .collect();
    if siblings {
        result?;
        assert!(committed.iter().any(|idx| idx.uuid == new));
        assert!(
            committed.iter().any(|idx| idx.uuid == old),
            "{mode} lost a disjoint sibling, persisted coverage {coverage:?}"
        );
    } else {
        let err = result.expect_err(&format!(
            "{mode} accepted partial replacement at v{version}, reopened v{} with {coverage:?}",
            after.version().version
        ));
        assert!(err.to_string().contains("would orphan fragments"), "{err}");
        assert_eq!(after.version().version, version);
    }
    Ok(())
}

async fn open_counted_dataset(uri: &str, state: &Arc<CountingFaultState>) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_store_params(StorageParams {
            backend_wrappers: vec![Arc::new(CountingFaultWrapper {
                state: Arc::clone(state),
            })],
            ..Default::default()
        })
        .load()
        .await
        .unwrap()
}

#[tokio::test]
async fn stable_take_parity_sizes_duplicates_missing_deleted_and_history() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    for lsm in [false, true] {
        let uri = format!("{tmp}/parity-{lsm}");
        let batches = (0..66).map(|i| make_batch(i * 4, 4)).collect::<Vec<_>>();
        // 66 fragments * 4 rows = 264 rows (IDs 0..264)
        let mut ds = write_dataset(&uri, batches, lsm).await;
        let v_before_delete = ds.version().version;

        // Delete a handful of rows across multiple fragments.
        ds.delete("id IN (0, 5, 100, 255, 256, 260)").await.unwrap();
        let v_after_delete = ds.version().version;
        assert!(v_after_delete > v_before_delete);
        drop(ds);

        // Fresh cold handle for latest version.
        let latest = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        let proj = latest.schema().project(&["id"]).unwrap();
        let deleted = [0u64, 5, 100, 255, 256, 260];
        let is_deleted = |id: u64| deleted.contains(&id);

        // Check batch sizes 1, 4, 256, 257 (including duplicates, deleted, and missing >= next_row_id).
        let cases: Vec<Vec<u64>> = vec![vec![7], vec![7, 0, 7, 4], (0u64..256).rev().collect(), {
            let mut v: Vec<u64> = (0u64..254).rev().collect();
            v.extend_from_slice(&[7, 999_999, 260]);
            assert_eq!(v.len(), 257);
            v
        }];

        let mut cold_results = Vec::new();
        for ids in &cases {
            let batch = latest.take_rows(ids, proj.clone()).await.unwrap();
            cold_results.push(batch["id"].as_primitive::<Int32Type>().values().to_vec());
        }

        // Verify exact expected ordering & filtering on cold results.
        for (ids, got) in cases.iter().zip(&cold_results) {
            let expected: Vec<i32> = ids
                .iter()
                .copied()
                .filter(|&id| id < 264 && !is_deleted(id))
                .map(|id| id as i32)
                .collect();
            assert_eq!(got, &expected, "cold mismatch lsm={lsm} len={}", ids.len());
        }

        // Warm full RowIdIndex and verify cold == warm parity for all sizes including 257.
        let _ = lance::dataset::rowids::get_row_id_index(&latest)
            .await
            .unwrap()
            .unwrap();
        for (ids, cold) in cases.iter().zip(&cold_results) {
            let batch = latest.take_rows(ids, proj.clone()).await.unwrap();
            let warm = batch["id"].as_primitive::<Int32Type>().values().to_vec();
            assert_eq!(&warm, cold, "cold!=warm lsm={lsm} len={}", ids.len());
        }

        // MissingRowPolicy::Error rejects deleted and unknown IDs.
        let err = Arc::new(latest)
            .take_builder(&[7, 0], proj.clone())
            .unwrap()
            .with_missing_row_policy(lance_table_runtime::MissingRowPolicy::Error)
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("deleted or unknown"),
            "unexpected error: {err}"
        );

        // Historical read sees deleted rows as live again, both cold and warm.
        let hist = DatasetBuilder::from_uri(&uri)
            .with_version(v_before_delete)
            .load()
            .await
            .unwrap();
        let hist_ids = [260u64, 0, 260, 5, 100, 255, 256, 999_999];
        let hist_cold = hist.take_rows(&hist_ids, proj.clone()).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let expected_hist = vec![260, 0, 260, 5, 100, 255, 256];
        assert_eq!(hist_cold, expected_hist, "hist cold lsm={lsm}");
        let _ = lance::dataset::rowids::get_row_id_index(&hist)
            .await
            .unwrap()
            .unwrap();
        let hist_warm = hist.take_rows(&hist_ids, proj).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(hist_warm, expected_hist, "hist warm lsm={lsm}");
    }
}

#[tokio::test]
async fn sparse_take_io_and_lazy_open_and_point_lookup() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/io-proof");
    let batches = (0..16).map(|i| make_batch(i * 4, 4)).collect::<Vec<_>>();
    let ds = write_dataset(&uri, batches, true).await;
    assert!(ds.is_manifest_lsm());
    assert_eq!(ds.count_fragments(), 16);
    drop(ds);

    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    assert!(ds.is_manifest_lsm());
    // O(1) open: Dataset::load() reads no superblock or SST inventory objects (schema is inline).
    {
        let paths = state.meta_get_paths.lock().unwrap();
        assert!(
            paths.is_empty(),
            "Dataset::load must stay O(1) without reading _meta/sb or _meta/sst, got: {paths:?}"
        );
    }
    state.reset();

    // count_rows uses commit pointer visible_rows -> 0 _meta/ reads.
    assert_eq!(ds.count_rows(None).await.unwrap(), 64);
    assert_eq!(state.total_meta_reads(), 0);

    // Logical take uses point lookup -> still does NOT hydrate full inventory.
    let proj = ds.schema().project(&["id"]).unwrap();
    let taken = ds.take(&[0, 63], proj.clone()).await.unwrap();
    assert_eq!(
        taken["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[0, 63]
    );
    let _ = state.total_meta_reads();
    state.reset();

    // Sync get_fragment(id) uses single-fragment point lookup without hydrating full inventory.
    let frag = ds.get_fragment(5).expect("fragment 5 exists");
    assert_eq!(frag.id(), 5);
    assert!(ds.get_fragment(999).is_none());

    // Stable-ID take_rows now routes via LsmFlatLeafPtr bounds and reuses the single
    // pack already warmed in SstCache by take()/get_fragment() -> 0 additional _meta/ reads.
    state.reset();
    let b1 = ds.take_rows(&[63, 0, 12], proj.clone()).await.unwrap();
    assert_eq!(
        b1["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[63, 0, 12]
    );
    assert_eq!(
        state.total_meta_reads(),
        0,
        "warmed single-pack stable-ID take_rows must reuse SstCache"
    );

    // Repeated sparse take_rows also hits SstCache -> 0 additional _meta/ reads.
    state.reset();
    let b2 = ds.take_rows(&[7, 4, 7, 19], proj.clone()).await.unwrap();
    assert_eq!(
        b2["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[7, 4, 7, 19]
    );
    assert_eq!(
        state.total_meta_reads(),
        0,
        "repeated sparse take_rows must reuse SstCache"
    );

    // Because take_rows() no longer hydrates the full fragment inventory, the first sync
    // inventory access (ds.fragments()) hydrates the 1-pack table once; subsequent sync
    // accessors reuse the cached Arc<Vec<Fragment>> with 0 additional _meta/ reads.
    assert_eq!(ds.fragments().len(), 16);
    assert_eq!(
        state.distinct_sst_paths(),
        1,
        "first sync fragments() hydrates the single pack once"
    );
    state.reset();
    assert_eq!(ds.get_fragments().len(), 16);
    assert_eq!(ds.iter_fragments().count(), 16);
    assert_eq!(ds.fragment_bitmap().len(), 16);
    assert_eq!(state.total_meta_reads(), 0);

    // On a truly cold handle, first stable-ID take_rows reads _meta/ once and repeat hits cache.
    let cold_state = Arc::new(CountingFaultState::default());
    let cold_ds = DatasetBuilder::from_uri(&uri)
        .with_session(Arc::new(lance::session::Session::default()))
        .with_store_params(StorageParams {
            backend_wrappers: vec![Arc::new(CountingFaultWrapper {
                state: Arc::clone(&cold_state),
            })],
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    cold_state.reset();
    let c1 = cold_ds.take_rows(&[63, 0, 12], proj.clone()).await.unwrap();
    assert_eq!(
        c1["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[63, 0, 12]
    );
    assert!(
        cold_state.total_meta_reads() > 0,
        "cold stable-ID take_rows must fetch metadata once"
    );
    assert_eq!(
        cold_state.distinct_sst_paths(),
        1,
        "cold stable-ID take_rows on 1-pack table must read 1 SST"
    );
    // c1 (&[63, 0, 12]) only fetches leaves 0 and 3; c2 (&[7, 4, 7, 19]) fetches leaf 1
    // (1 range GET); repeating c2 hits SstCache with 0 _meta/ reads.
    cold_state.reset();
    let c2 = cold_ds
        .take_rows(&[7, 4, 7, 19], proj.clone())
        .await
        .unwrap();
    assert_eq!(
        c2["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[7, 4, 7, 19]
    );
    assert_eq!(
        cold_state.total_meta_reads(),
        1,
        "second cold stable-ID take_rows fetches only the newly touched leaf"
    );
    cold_state.reset();
    let c2_repeat = cold_ds
        .take_rows(&[7, 4, 7, 19], proj.clone())
        .await
        .unwrap();
    assert_eq!(
        c2_repeat["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[7, 4, 7, 19]
    );
    assert_eq!(
        cold_state.total_meta_reads(),
        0,
        "repeated stable-ID take_rows on cold handle must reuse SstCache"
    );

    // Warm RowIdIndex serves even > 256 ID requests with 0 _meta/ reads.
    let _ = lance::dataset::rowids::get_row_id_index(&ds)
        .await
        .unwrap()
        .unwrap();
    let big_ids: Vec<u64> = (0..300).map(|i| i % 64).collect();
    state.reset();
    let b3 = ds.take_rows(&big_ids, proj).await.unwrap();
    assert_eq!(b3.num_rows(), 300);
    assert_eq!(state.total_meta_reads(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sync_inventory_bridge_multi_thread_and_outside_runtime_and_inline() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();

    // 1. External LSM on multi_thread runtime.
    let uri_ext = format!("{tmp}/ext-mt");
    let ds = write_dataset(&uri_ext, vec![make_batch(0, 4), make_batch(4, 4)], true).await;
    drop(ds);

    let mt = DatasetBuilder::from_uri(&uri_ext).load().await.unwrap();
    assert_eq!(mt.fragments().len(), 2);
    assert_eq!(mt.get_fragments().len(), 2);
    assert_eq!(mt.iter_fragments().count(), 2);
    assert_eq!(mt.fragment_bitmap().len(), 2);
    assert!(mt.get_fragment(0).is_some());
    assert!(mt.get_fragment(1).is_some());
    assert!(mt.get_fragment(2).is_none());

    // 2. External LSM outside any Tokio runtime (plain OS thread).
    let no_rt = DatasetBuilder::from_uri(&uri_ext).load().await.unwrap();
    let counts = std::thread::spawn(move || {
        (
            no_rt.get_fragment(1).is_some(),
            no_rt.fragments().len(),
            no_rt.get_fragments().len(),
            no_rt.iter_fragments().count(),
            no_rt.fragment_bitmap().len(),
        )
    })
    .join()
    .unwrap();
    assert_eq!(counts, (true, 2, 2, 2, 2));

    // 3. Inline micro-table hydrates cleanly in RAM on load with 0 _meta/ reads.
    let uri_inline = format!("{tmp}/inline");
    let schema = test_schema();
    let reader = RecordBatchIterator::new(
        vec![make_batch(0, 4), make_batch(4, 4)].into_iter().map(Ok),
        schema,
    );
    let mut inline_ds = Dataset::write(
        reader,
        &uri_inline,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    inline_ds
        .upgrade_manifest_to_lsm(Some(LsmConfig {
            inline_micro_table_bytes: 32 * 1024,
            ..Default::default()
        }))
        .await
        .unwrap();
    drop(inline_ds);

    let state = Arc::new(CountingFaultState::default());
    let inline_reopened = open_counted_dataset(&uri_inline, &state).await;
    assert!(inline_reopened.is_manifest_lsm());
    assert_eq!(inline_reopened.fragments().len(), 2);
    assert_eq!(inline_reopened.get_fragments().len(), 2);
    assert_eq!(inline_reopened.iter_fragments().count(), 2);
    assert_eq!(inline_reopened.fragment_bitmap().len(), 2);
    assert!(inline_reopened.get_fragment(0).is_some());
    assert_eq!(
        state.total_meta_reads(),
        0,
        "inline micro-table must hydrate in RAM with 0 _meta/ reads"
    );
}

// Deleting original IDs and appending disjoint ranges keeps every subsequence valid.
mod snapshot_histories {
    use super::*;
    use lance::dataset::scanner::SplitOptions;
    use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Append(i32),
        Delete(i32),
        Compact,
    }

    #[derive(Debug)]
    struct Difference {
        mode: &'static str,
        check: &'static str,
        version: u64,
        expected: Vec<i32>,
        actual: Vec<i32>,
    }

    async fn replay(mode: &'static str, steps: &[Step]) -> lance::Result<Option<Difference>> {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/history");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let mut expected: Vec<i32> = (0..8).collect();
        // Cutover and compaction may advance only one of the two version sequences.
        let mut snapshots = vec![(ds.version().version, expected.clone())];
        for &step in steps {
            match step {
                Step::Append(first) => {
                    ds.append(
                        RecordBatchIterator::new(vec![Ok(make_batch(first, 4))], test_schema()),
                        None,
                    )
                    .await?;
                    expected.extend(first..first + 4);
                    expected.sort_unstable();
                }
                Step::Delete(id) => {
                    ds.delete(&format!("id = {id}")).await?;
                    expected.retain(|row| *row != id);
                }
                Step::Compact if mode == "external" => {
                    ds.compact_metadata(
                        LsmDomain::Frag,
                        Some(LsmConfig {
                            compaction_policy: CompactionPolicy::FullDrain,
                            ..lsm_config_external()
                        }),
                    )
                    .await?;
                }
                Step::Compact => {}
            }
            ds = DatasetBuilder::from_uri(&uri).load().await?;
            let version = ds.version().version;
            snapshots.push((version, expected.clone()));
            let splits = ds
                .scan()
                .plan_splits(&SplitOptions {
                    max_rows: Some(5),
                    max_bytes: None,
                })
                .await?;
            let mut actual = scan_splits_at_version(&uri, version, &splits, None, false).await;
            actual.sort_unstable();
            if actual != expected {
                return Ok(Some(Difference {
                    mode,
                    check: "split union",
                    version,
                    expected,
                    actual,
                }));
            }
        }
        // Read every saved snapshot again after the later changes have landed.
        for (version, expected) in snapshots.into_iter().rev() {
            let pinned = DatasetBuilder::from_uri(&uri)
                .with_version(version)
                .load()
                .await?;
            let batch = pinned.scan().project(&["id"])?.try_into_batch().await?;
            let mut actual = batch["id"].as_primitive::<Int32Type>().values().to_vec();
            actual.sort_unstable();
            if actual != expected {
                return Ok(Some(Difference {
                    mode,
                    check: "historical scan",
                    version,
                    expected,
                    actual,
                }));
            }
        }
        Ok(None)
    }

    #[rstest::rstest]
    #[case::seed_3(3)]
    #[case::seed_17(17)]
    #[case::seed_41(41)]
    #[case::seed_73(73)]
    #[tokio::test]
    async fn rows_survive_reopen_and_splits(#[case] seed: u64) {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut steps = vec![
            Step::Append(8),
            Step::Append(12),
            Step::Delete(rng.random_range(0..4)),
            Step::Delete(rng.random_range(4..8)),
        ];
        steps.shuffle(&mut rng);
        steps.insert(rng.random_range(1..4), Step::Compact);
        for mode in ["flat", "external"] {
            let Some(mut failure) = replay(mode, &steps).await.unwrap_or_else(|err| {
                panic!("seed={seed} mode={mode} steps={steps:?} error={err}")
            }) else {
                continue;
            };
            // Minimize row mismatches only. A storage error or a different failure cannot replace one.
            let original = steps.clone();
            let mut idx = 0;
            while idx < steps.len() {
                let mut shorter = steps.clone();
                shorter.remove(idx);
                if let Ok(Some(other)) = replay(mode, &shorter).await
                    && other.check == failure.check
                {
                    steps = shorter;
                    failure = other;
                    idx = 0;
                } else {
                    idx += 1;
                }
            }
            panic!(
                "seed={seed} original={original:?} reduced={steps:?} mode={} check={} version={} expected={:?} actual={:?}",
                failure.mode, failure.check, failure.version, failure.expected, failure.actual
            );
        }
    }
}

// Split planning and worker error propagation on Manifest LSM.

async fn write_dataset_with_mode_and_row_ids(
    uri: &str,
    batches: Vec<RecordBatch>,
    mode: &str,
    enable_stable_row_ids: bool,
) -> Dataset {
    let schema = batches[0].schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    match mode {
        "flat" => {}
        "inline" => {
            ds.upgrade_manifest_to_lsm(Some(LsmConfig {
                inline_micro_table_bytes: 32 * 1024,
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        "external" => {
            ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
                .await
                .unwrap();
        }
        other => panic!("unexpected mode: {other}"),
    }
    ds
}

async fn write_dataset_with_mode(uri: &str, batches: Vec<RecordBatch>, mode: &str) -> Dataset {
    write_dataset_with_mode_and_row_ids(uri, batches, mode, true).await
}

async fn scan_splits_at_version(
    uri: &str,
    version: u64,
    splits: &[Vec<lance::dataset::scanner::FragmentSlice>],
    filter: Option<&str>,
    include_deleted_rows: bool,
) -> Vec<i32> {
    let mut ids = Vec::new();
    for split in splits {
        let worker_ds = DatasetBuilder::from_uri(uri)
            .with_version(version)
            .load()
            .await
            .unwrap();
        let mut worker = worker_ds.scan();
        worker.project(&["id"]).unwrap();
        if let Some(f) = filter {
            worker.filter(f).unwrap();
        }
        if include_deleted_rows {
            worker
                .project(&["id", "_rowid"])
                .unwrap()
                .include_deleted_rows()
                .use_scalar_index(false);
        }
        worker.with_fragment_slices(split).await.unwrap();
        let batch = worker.try_into_batch().await.unwrap();
        ids.extend_from_slice(batch["id"].as_primitive::<Int32Type>().values().as_ref());
    }
    ids
}

#[rstest::rstest]
#[case::flat_cold("flat", false)]
#[case::flat_warm("flat", true)]
#[case::inline_cold("inline", false)]
#[case::inline_warm("inline", true)]
#[case::external_cold("external", false)]
#[case::external_warm("external", true)]
#[tokio::test]
async fn split_planning_unscoped_coverage_and_order(#[case] mode: &str, #[case] warm: bool) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/{mode}-{warm}");
    let batches = (0..4).map(|i| make_batch(i * 4, 4)).collect();
    let source = write_dataset_with_mode(&uri, batches, mode).await;
    let planned_version = source.version().version;
    drop(source);

    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    if warm {
        assert_eq!(ds.get_fragments().len(), 4);
    }
    let splits = ds.scan().plan_splits(&Default::default()).await.unwrap();
    assert_eq!(splits.len(), 4);
    let frag_ids: Vec<u32> = splits.iter().map(|s| s[0].fragment_id).collect();
    assert_eq!(frag_ids, vec![0, 1, 2, 3], "canonical fragment order");

    let ids = scan_splits_at_version(&uri, planned_version, &splits, None, false).await;
    assert_eq!(ids, (0..16).collect::<Vec<_>>());
}

#[rstest::rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn split_planning_scoped_cold_reopen(#[case] mode: &str) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/scoped-{mode}");
    let batches = (0..4).map(|i| make_batch(i * 4, 4)).collect();
    let source = write_dataset_with_mode(&uri, batches, mode).await;
    let version = source.version().version;
    let frags = source.resolve_file_fragments().await.unwrap();
    let f0 = frags[0].metadata().clone();
    let f2 = frags[2].metadata().clone();
    drop(source);

    // Valid reordered scope on cold reopen must return canonical table order [0, 2].
    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    let mut scan = ds.scan();
    scan.with_fragments(vec![f2.clone(), f0.clone()]);
    let splits = scan.plan_splits(&Default::default()).await.unwrap();
    let flat_slices: Vec<(u32, u64, u64)> = splits
        .iter()
        .flatten()
        .map(|s| (s.fragment_id, s.row_offset, s.row_count))
        .collect();
    assert_eq!(flat_slices, vec![(0, 0, 4), (2, 0, 4)]);
    let ids = scan_splits_at_version(&uri, version, &splits, None, false).await;
    assert_eq!(ids, vec![0, 1, 2, 3, 8, 9, 10, 11]);

    // Empty scope yields zero splits.
    let mut empty_scan = ds.scan();
    empty_scan.with_fragments(vec![]);
    assert!(
        empty_scan
            .plan_splits(&Default::default())
            .await
            .unwrap()
            .is_empty()
    );

    // Duplicate fragment ID in scope returns InvalidInput.
    let mut dup_scan = ds.scan();
    dup_scan.with_fragments(vec![f2.clone(), f2]);
    let err = dup_scan.plan_splits(&Default::default()).await.unwrap_err();
    assert!(
        matches!(err, lance::Error::InvalidInput { .. })
            && err.to_string().contains("fragment_id=2 more than once"),
        "{err}"
    );

    // Missing fragment ID in scope returns InvalidInput.
    let mut missing_scan = ds.scan();
    missing_scan.with_fragments(vec![lance_table::format::Fragment::new(99)]);
    let err = missing_scan
        .plan_splits(&Default::default())
        .await
        .unwrap_err();
    assert!(
        matches!(err, lance::Error::InvalidInput { .. })
            && err
                .to_string()
                .contains("fragment_id=99, which is not in version"),
        "{err}"
    );
}

#[tokio::test]
async fn aggregate_split_planning_parity_flat_and_external_lsm() {
    use futures::TryStreamExt;
    use lance::dataset::scanner::{AggregateExpr, SplitOptions};

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let flat_uri = format!("{tmp}/agg-flat");
    let lsm_uri = format!("{tmp}/agg-lsm");
    let batches: Vec<_> = (0..3).map(|i| make_batch(i * 4, 4)).collect();
    let flat_src = write_dataset_with_mode(&flat_uri, batches.clone(), "flat").await;
    let lsm_src = write_dataset_with_mode(&lsm_uri, batches, "external").await;
    let flat_v = flat_src.version().version;
    let lsm_v = lsm_src.version().version;
    drop(flat_src);
    drop(lsm_src);

    let opts = SplitOptions {
        max_rows: Some(3),
        max_bytes: None,
    };
    let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
    let lsm_ds = DatasetBuilder::from_uri(&lsm_uri).load().await.unwrap();

    let agg = AggregateExpr::builder()
        .count_star()
        .alias("n")
        .sum("id")
        .alias("total")
        .build();

    let mut flat_scanner = flat_ds.scan();
    flat_scanner.aggregate(agg.clone()).unwrap();
    let flat_plan = flat_scanner.plan_aggregate_splits(&opts).await.unwrap();

    let mut lsm_scanner = lsm_ds.scan();
    lsm_scanner.aggregate(agg.clone()).unwrap();
    let lsm_plan = lsm_scanner.plan_aggregate_splits(&opts).await.unwrap();

    assert_eq!(flat_plan.splits(), lsm_plan.splits());

    let mut partials = Vec::new();
    for split in lsm_plan.splits() {
        let worker_ds = DatasetBuilder::from_uri(&lsm_uri)
            .with_version(lsm_v)
            .load()
            .await
            .unwrap();
        let mut worker = worker_ds.scan();
        worker.aggregate(agg.clone()).unwrap();
        let mut stream = worker.execute_aggregate_split(split).await.unwrap();
        while let Some(batch) = stream.try_next().await.unwrap() {
            partials.push(Ok(batch));
        }
    }
    let merged = lsm_plan
        .merge(futures::stream::iter(partials))
        .unwrap()
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let merged = arrow_select::concat::concat_batches(&merged[0].schema(), &merged).unwrap();
    assert_eq!(
        merged["n"]
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0),
        12
    );
    assert_eq!(
        merged["total"]
            .as_primitive::<arrow_array::types::Int64Type>()
            .value(0),
        (0..12_i64).sum::<i64>()
    );
    let _ = flat_v;
}

#[tokio::test]
async fn missing_sst_propagates_error_on_planner_and_worker() {
    use lance::dataset::scanner::{AggregateExpr, FragmentSlice, RowAddrTreeMap};

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/missing-sst-all");
    let src =
        write_dataset_with_mode(&uri, vec![make_batch(0, 4), make_batch(4, 4)], "external").await;
    let frags = src.resolve_file_fragments().await.unwrap();
    let f0 = frags[0].metadata().clone();
    drop(src);

    std::fs::rename(format!("{uri}/_meta/sst"), format!("{uri}/_meta/hidden")).unwrap();

    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();

    // Unscoped planner
    let res = ds.scan().plan_splits(&Default::default()).await;
    assert!(res.is_err(), "unscoped plan_splits must error: {res:?}");

    // Scoped planner
    let mut scoped = ds.scan();
    scoped.with_fragments(vec![f0]);
    let res = scoped.plan_splits(&Default::default()).await;
    assert!(res.is_err(), "scoped plan_splits must error: {res:?}");

    // Aggregate split planner
    let mut agg = ds.scan();
    agg.aggregate(AggregateExpr::builder().count_star().build())
        .unwrap();
    let res = agg.plan_aggregate_splits(&Default::default()).await;
    assert!(res.is_err(), "plan_aggregate_splits must error: {res:?}");

    // Worker with_fragment_slices
    let mut worker = ds.scan();
    let res = worker
        .with_fragment_slices(&[FragmentSlice {
            fragment_id: 0,
            row_offset: 0,
            row_count: 4,
        }])
        .await;
    assert!(
        res.is_err(),
        "with_fragment_slices must return Err on missing SST"
    );

    // Worker with_physical_row_addr_prefilter (calls validate_physical_rows during execution)
    let mut rows = RowAddrTreeMap::new();
    rows.insert_bitmap(0, roaring::RoaringBitmap::from_iter([0, 1]));
    let mut worker = ds.scan();
    worker.with_physical_row_addr_prefilter(rows);
    let res = worker.try_into_batch().await;
    assert!(
        res.is_err(),
        "physical row selection scan must return Err on missing SST: {res:?}"
    );
}

#[tokio::test]
async fn split_planning_filters_deletes_caps_empty_and_pinning() {
    use lance::dataset::scanner::SplitOptions;
    use lance_index::scalar::BuiltinIndexType;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();

    // 1. Empty external LSM table
    let empty_uri = format!("{tmp}/empty-lsm");
    let empty_batch = RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int32Array::from(Vec::<i32>::new())),
            Arc::new(StringArray::from(Vec::<String>::new())),
        ],
    )
    .unwrap();
    let mut empty_ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(empty_batch)], test_schema()),
        &empty_uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    empty_ds
        .upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .unwrap();
    drop(empty_ds);
    let empty_reopen = DatasetBuilder::from_uri(&empty_uri).load().await.unwrap();
    assert!(
        empty_reopen
            .scan()
            .plan_splits(&Default::default())
            .await
            .unwrap()
            .is_empty()
    );

    // 2. Filters, deletions (with/without include_deleted_rows), zone map pruning, caps, and version pinning
    //    (use physical row addresses so ZoneMap prunes fragments without a stable-row-id remapper).
    let uri = format!("{tmp}/lsm-rich");
    let mut ds = write_dataset_with_mode_and_row_ids(
        &uri,
        (0..4).map(|i| make_batch(i * 4, 4)).collect(),
        "external",
        false,
    )
    .await;
    let flat_uri = format!("{tmp}/flat-rich");
    let mut flat_ds = write_dataset_with_mode_and_row_ids(
        &flat_uri,
        (0..4).map(|i| make_batch(i * 4, 4)).collect(),
        "flat",
        false,
    )
    .await;
    ds.delete("id < 3").await.unwrap();
    flat_ds.delete("id < 3").await.unwrap();
    ds.create_index(
        &["id"],
        IndexType::ZoneMap,
        None,
        &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
        false,
    )
    .await
    .unwrap();
    flat_ds
        .create_index(
            &["id"],
            IndexType::ZoneMap,
            None,
            &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
            false,
        )
        .await
        .unwrap();
    let pinned_version = ds.version().version;
    drop(ds);

    // Reopen cold at pinned version.
    let pinned = DatasetBuilder::from_uri(&uri)
        .with_version(pinned_version)
        .load()
        .await
        .unwrap();

    // Concurrent write advances latest version after planning snapshot.
    let mut writer = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    writer
        .append(
            RecordBatchIterator::new(vec![Ok(make_batch(100, 4))], test_schema()),
            None,
        )
        .await
        .unwrap();
    drop(writer);

    // Pruned filter without deleted rows omits fragments 0 and 1 on both Flat and external LSM.
    let mut scan = pinned.scan();
    scan.filter("id >= 8").unwrap();
    let pruned_splits = scan.plan_splits(&Default::default()).await.unwrap();
    let mut flat_scan = flat_ds.scan();
    flat_scan.filter("id >= 8").unwrap();
    let flat_pruned = flat_scan.plan_splits(&Default::default()).await.unwrap();
    assert_eq!(
        flat_pruned
            .iter()
            .map(|s| s[0].fragment_id)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
    let lsm_pruned_frags: Vec<u32> = pruned_splits.iter().map(|s| s[0].fragment_id).collect();
    assert_eq!(
        lsm_pruned_frags,
        vec![2, 3],
        "external LSM ZoneMap pruning should match Flat"
    );
    let ids =
        scan_splits_at_version(&uri, pinned_version, &pruned_splits, Some("id >= 8"), false).await;
    assert_eq!(ids, (8..16).collect::<Vec<_>>());

    // Direct `_rowaddr` pruning works on external LSM without scalar index metadata:
    // fragment 0 has a deletion file, so without `include_deleted_rows` it is pruned,
    // and with `include_deleted_rows` it is retained via our resolved inventory.
    let frag1_row0 = 1_u64 << 32;
    let addr_filter = format!("_rowaddr = {frag1_row0}");
    let mut addr_scan = pinned.scan();
    addr_scan.filter(&addr_filter).unwrap();
    let addr_splits = addr_scan.plan_splits(&Default::default()).await.unwrap();
    assert_eq!(
        addr_splits
            .iter()
            .map(|s| s[0].fragment_id)
            .collect::<Vec<_>>(),
        vec![1]
    );
    let mut addr_del_scan = pinned.scan();
    addr_del_scan
        .filter(&addr_filter)
        .unwrap()
        .include_deleted_rows();
    let addr_del_splits = addr_del_scan
        .plan_splits(&Default::default())
        .await
        .unwrap();
    assert_eq!(
        addr_del_splits
            .iter()
            .map(|s| s[0].fragment_id)
            .collect::<Vec<_>>(),
        vec![0, 1]
    );

    // With include_deleted_rows, fragment 0 (which has a deletion file) is retained even when pruned.
    let mut del_scan = pinned.scan();
    del_scan
        .filter("id < 2 OR id >= 8")
        .unwrap()
        .include_deleted_rows();
    let del_splits = del_scan
        .plan_splits(&SplitOptions {
            max_rows: Some(3),
            max_bytes: None,
        })
        .await
        .unwrap();
    let mut flat_del_scan = flat_ds.scan();
    flat_del_scan
        .filter("id < 2 OR id >= 8")
        .unwrap()
        .include_deleted_rows();
    let flat_del_splits = flat_del_scan
        .plan_splits(&SplitOptions {
            max_rows: Some(3),
            max_bytes: None,
        })
        .await
        .unwrap();
    assert_eq!(
        flat_del_splits
            .iter()
            .flatten()
            .map(|s| s.fragment_id)
            .collect::<std::collections::BTreeSet<_>>(),
        std::collections::BTreeSet::from([0, 2, 3]),
    );
    assert!(
        del_splits.iter().flatten().any(|s| s.fragment_id == 0),
        "include_deleted_rows must retain fragment 0 with deletion file"
    );
    assert!(
        del_splits
            .iter()
            .all(|s| s.iter().map(|sl| sl.row_count).sum::<u64>() <= 3),
        "max_rows=3 cap must hold on every split"
    );
    let mut got_del = scan_splits_at_version(
        &uri,
        pinned_version,
        &del_splits,
        Some("id < 2 OR id >= 8"),
        true,
    )
    .await;
    got_del.sort_unstable();
    let mut expected_del: Vec<i32> = (0..2).chain(8..16).collect();
    expected_del.sort_unstable();
    assert_eq!(got_del, expected_del);

    // max_bytes cap packs/splits without panicking and matches full pinned scan.
    let byte_splits = pinned
        .scan()
        .plan_splits(&SplitOptions {
            max_rows: None,
            max_bytes: Some(1),
        })
        .await
        .unwrap();
    assert!(byte_splits.len() >= 16);
    let mut got_bytes =
        scan_splits_at_version(&uri, pinned_version, &byte_splits, None, false).await;
    got_bytes.sort_unstable();
    assert_eq!(got_bytes, (3..16).collect::<Vec<_>>());

    // Unsupported options explicitly return NotSupported.
    let mut limited = pinned.scan();
    limited.limit(Some(5), None).unwrap();
    assert!(matches!(
        limited.plan_splits(&Default::default()).await.unwrap_err(),
        lance::Error::NotSupported { .. }
    ));

    let mut ordered = pinned.scan();
    ordered
        .order_by(Some(vec![
            lance::dataset::scanner::ColumnOrdering::asc_nulls_first("id".into()),
        ]))
        .unwrap();
    assert!(matches!(
        ordered.plan_splits(&Default::default()).await.unwrap_err(),
        lance::Error::NotSupported { .. }
    ));
}
async fn write_dataset_with_mode_for_rowoffset(
    uri: &str,
    batches: Vec<RecordBatch>,
    mode: &str,
) -> Dataset {
    let schema = test_schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    match mode {
        "flat" => {}
        "inline" => {
            ds.upgrade_manifest_to_lsm(Some(LsmConfig {
                inline_micro_table_bytes: 32 * 1024,
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        "external" => {
            ds.upgrade_manifest_to_lsm(Some(LsmConfig {
                inline_micro_table_bytes: 0,
                inline_l0_bytes: 0,
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        other => panic!("unexpected mode {other}"),
    }
    ds
}

#[rstest::rstest]
#[case::flat("flat", false)]
#[case::flat_deleted("flat", true)]
#[case::inline("inline", false)]
#[case::inline_deleted("inline", true)]
#[case::external("external", false)]
#[case::external_deleted("external", true)]
#[tokio::test]
async fn rowoffset_projection_multi_fragment_and_multi_batch(
    #[case] mode: &str,
    #[case] deleted: bool,
) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/rowoffset-{mode}-{deleted}");
    let mut ds = write_dataset_with_mode_for_rowoffset(
        &uri,
        vec![make_batch(0, 4), make_batch(4, 4), make_batch(8, 4)],
        mode,
    )
    .await;
    if deleted {
        ds.delete("id IN (1, 5, 9)").await.unwrap();
    }
    drop(ds);

    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    if mode != "flat" {
        assert!(ds.is_manifest_lsm());
    }

    // 1. End-to-end scan projection of `_rowoffset` across all 3 fragments.
    let mut scan = ds.scan();
    scan.project(&["id", "_rowoffset"]).unwrap();
    scan.batch_size(2);
    let batches: Vec<RecordBatch> = scan
        .try_into_stream()
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<_, _>>()
        .unwrap();
    assert!(batches.len() >= 2, "expected multiple batches");
    let mut pairs = Vec::new();
    for batch in &batches {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let offsets = batch["_rowoffset"].as_primitive::<arrow_array::types::UInt64Type>();
        for (id, off) in ids.iter().zip(offsets.iter()) {
            pairs.push((id.unwrap(), off.unwrap()));
        }
    }
    pairs.sort_unstable();
    let expected: Vec<_> = (0..12)
        .filter(|id| !deleted || ![1, 5, 9].contains(id))
        .enumerate()
        .map(|(i, id)| (id, i as u64))
        .collect();
    assert_eq!(pairs, expected);
    if mode == "inline" {
        assert_eq!(state.total_meta_reads(), 0);
    }

    // 2. Directly exercise AddRowOffsetExec / RowOffsetLookup::compute across 3 separate
    //    batches (one fragment per batch) so the `pending` lazy deletion-vector loading branch
    //    runs on batches 2 and 3.
    let cold_state = Arc::new(CountingFaultState::default());
    let cold = Arc::new(open_counted_dataset(&uri, &cold_state).await);
    let per_frag = if deleted { 3u64 } else { 4u64 };
    let live_phys = if deleted { 2u32 } else { 1u32 };
    let addr_schema = Arc::new(Schema::new(vec![lance_core::ROW_ADDR_FIELD.clone()]));
    let input_batches = vec![
        RecordBatch::try_new(
            addr_schema.clone(),
            vec![Arc::new(arrow_array::UInt64Array::from(vec![u64::from(
                lance_core::utils::address::RowAddress::new_from_parts(0, 0),
            )]))],
        )
        .unwrap(),
        RecordBatch::try_new(
            addr_schema.clone(),
            vec![Arc::new(arrow_array::UInt64Array::from(vec![u64::from(
                lance_core::utils::address::RowAddress::new_from_parts(1, live_phys),
            )]))],
        )
        .unwrap(),
        RecordBatch::try_new(
            addr_schema.clone(),
            vec![Arc::new(arrow_array::UInt64Array::from(vec![u64::from(
                lance_core::utils::address::RowAddress::new_from_parts(2, live_phys),
            )]))],
        )
        .unwrap(),
    ];
    let mem_plan = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[input_batches],
        addr_schema,
        None,
    )
    .unwrap();
    let exec = lance::io::exec::AddRowOffsetExec::try_new(mem_plan, cold)
        .await
        .unwrap();
    let ctx = Arc::new(datafusion::execution::TaskContext::default());
    let mut stream = datafusion::physical_plan::ExecutionPlan::execute(&exec, 0, ctx).unwrap();

    let out0 = stream.next().await.unwrap().unwrap();
    assert_eq!(
        out0["_rowoffset"]
            .as_primitive::<arrow_array::types::UInt64Type>()
            .values(),
        &[0]
    );
    let meta_after_first_batch = cold_state.total_meta_reads();

    let out1 = stream.next().await.unwrap().unwrap();
    assert_eq!(
        out1["_rowoffset"]
            .as_primitive::<arrow_array::types::UInt64Type>()
            .values(),
        &[per_frag + 1]
    );

    let out2 = stream.next().await.unwrap().unwrap();
    assert_eq!(
        out2["_rowoffset"]
            .as_primitive::<arrow_array::types::UInt64Type>()
            .values(),
        &[2 * per_frag + 1]
    );
    assert!(stream.next().await.is_none());
    assert_eq!(
        cold_state.total_meta_reads(),
        meta_after_first_batch,
        "subsequent RowOffsetLookup batches must reuse the snapshot fragments with 0 extra _meta/ reads"
    );
    if mode == "inline" {
        assert_eq!(meta_after_first_batch, 0);
    }
}

#[tokio::test]
async fn rowoffset_cold_load_error_propagates_without_panic() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/rowoffset-missing-sst");
    let ds = write_dataset_with_mode_for_rowoffset(
        &uri,
        vec![make_batch(0, 4), make_batch(4, 4)],
        "external",
    )
    .await;
    drop(ds);
    let ds = Arc::new(DatasetBuilder::from_uri(&uri).load().await.unwrap());
    std::fs::rename(format!("{uri}/_meta/sst"), format!("{uri}/_meta/hidden")).unwrap();

    let addr_schema = Arc::new(Schema::new(vec![lance_core::ROW_ADDR_FIELD.clone()]));
    let input = RecordBatch::try_new(
        addr_schema.clone(),
        vec![Arc::new(arrow_array::UInt64Array::from(vec![u64::from(
            lance_core::utils::address::RowAddress::new_from_parts(0, 0),
        )]))],
    )
    .unwrap();
    let mem_plan = datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
        &[vec![input]],
        addr_schema,
        None,
    )
    .unwrap();
    let exec = lance::io::exec::AddRowOffsetExec::try_new(mem_plan, ds)
        .await
        .unwrap();
    let ctx = Arc::new(datafusion::execution::TaskContext::default());
    let mut stream = datafusion::physical_plan::ExecutionPlan::execute(&exec, 0, ctx).unwrap();
    let err = stream
        .next()
        .await
        .expect("expected error item")
        .expect_err("cold RowOffsetLookup failure must return Err");
    assert!(
        !err.to_string().is_empty(),
        "expected descriptive IO error, got empty message"
    );
}

#[rstest::rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn detached_manifest_clone_stays_isolated(#[case] mode: &str) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/detached-{mode}");
    let mut writer = write_dataset_with_mode_for_rowoffset(
        &uri,
        vec![make_batch(0, 4), make_batch(4, 4), make_batch(8, 4)],
        mode,
    )
    .await;

    let old = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    // Warm both async fragment cache and sync bitmap cache on `old`.
    assert_eq!(old.resolve_file_fragments().await.unwrap().len(), 3);
    assert_eq!(old.fragment_bitmap().len(), 3);
    assert_eq!(old.fragments().len(), 3);

    // v2 deletes fragment 0 -> 2 fragments (ids 1, 2).
    writer.delete("id < 4").await.unwrap();
    let v2 = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(v2.count_fragments(), 2);

    // v3 deletes fragment 1 -> 1 fragment (id 2).
    writer.delete("id < 8").await.unwrap();
    let v3 = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(v3.count_fragments(), 1);

    let proj = old.schema().project(&["id"]).unwrap();
    let mut view = old.clone();

    // First replacement: v2.
    view.manifest = v2.manifest.clone();
    assert_eq!(view.count_fragments(), 2);
    let v2_frags = view.resolve_file_fragments().await.unwrap();
    assert_eq!(
        v2_frags.iter().map(|f| f.id()).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert!(view.get_fragment(0).is_none());
    assert!(view.get_fragment(1).is_some());
    assert_eq!(
        view.get_frags_from_ordered_ids(&[0, 1, 2])
            .iter()
            .filter(|f| f.is_some())
            .count(),
        2
    );
    assert_eq!(view.fragments().len(), 2);
    assert_eq!(view.iter_fragments().count(), 2);
    assert_eq!(view.fragment_bitmap().len(), 2);
    assert!(!view.fragment_bitmap().contains(0));
    let taken_v2 = view.take(&[0], proj.clone()).await.unwrap();
    assert_eq!(taken_v2["id"].as_primitive::<Int32Type>().value(0), 4);

    // Second replacement: v3.
    view.manifest = v3.manifest.clone();
    assert_eq!(view.count_fragments(), 1);
    assert_eq!(view.resolve_file_fragments().await.unwrap().len(), 1);
    assert!(view.get_fragment(1).is_none());
    assert!(view.get_fragment(2).is_some());
    assert_eq!(view.fragments().len(), 1);
    assert_eq!(view.fragment_bitmap().len(), 1);
    assert!(view.fragment_bitmap().contains(2));
    let taken_v3 = view.take(&[0], proj.clone()).await.unwrap();
    assert_eq!(taken_v3["id"].as_primitive::<Int32Type>().value(0), 8);

    // Concurrent resolve_fragments on `old` and detached `view` (set back to v2) stays isolated.
    view.manifest = v2.manifest.clone();
    let (old_frags, view_frags) = tokio::join!(old.resolve_fragments(), view.resolve_fragments());
    assert_eq!(old_frags.unwrap().len(), 3);
    assert_eq!(view_frags.unwrap().len(), 2);

    // `checkout_latest` transitions `view` back to an attached snapshot of v3.
    view.checkout_latest().await.unwrap();
    assert_eq!(view.count_fragments(), 1);
    assert_eq!(view.resolve_file_fragments().await.unwrap().len(), 1);
    assert_eq!(view.fragment_bitmap().len(), 1);
    assert!(view.fragment_bitmap().contains(2));

    // `old` must remain completely unpoisoned across every operation above.
    assert_eq!(old.count_fragments(), 3);
    assert_eq!(old.resolve_file_fragments().await.unwrap().len(), 3);
    assert!(old.get_fragment(0).is_some());
    assert_eq!(old.fragments().len(), 3);
    assert_eq!(old.fragment_bitmap().len(), 3);
    assert!(old.fragment_bitmap().contains(0));
    let taken_old = old.take(&[0], proj).await.unwrap();
    assert_eq!(taken_old["id"].as_primitive::<Int32Type>().value(0), 0);
}

#[tokio::test]
async fn detached_manifest_cold_load_error_does_not_poison_old() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/detached-cold-err");
    let _writer = write_dataset_with_mode_for_rowoffset(
        &uri,
        vec![make_batch(0, 4), make_batch(4, 4)],
        "external",
    )
    .await;
    let old = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(old.resolve_file_fragments().await.unwrap().len(), 2);
    assert_eq!(old.fragment_bitmap().len(), 2);

    // Create a distinct external LSM manifest whose SST is not in `old`'s session cache
    // and is absent under `old`'s `_meta/` directory.
    let other_uri = format!("{tmp}/detached-cold-err-other");
    let _other =
        write_dataset_with_mode_for_rowoffset(&other_uri, vec![make_batch(8, 4)], "external").await;
    let other = DatasetBuilder::from_uri(&other_uri).load().await.unwrap();

    let mut view = old.clone();
    view.manifest = other.manifest.clone();
    let err = view
        .resolve_fragments()
        .await
        .expect_err("detached cold resolve_fragments failure must return Err");
    assert!(!err.to_string().is_empty());

    // `old`'s warm cache remains completely intact and accurate.
    assert_eq!(old.resolve_file_fragments().await.unwrap().len(), 2);
    assert_eq!(old.fragment_bitmap().len(), 2);
    assert!(old.get_fragment(0).is_some());
}

mod corruption {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use lance::dataset::WriteParams;
    use lance::{Dataset, Error, Result};
    use lance_table::format::{LsmSuperblockLocation, Manifest, pb};
    use lance_table::io::manifest_lsm::{LsmConfig, cutover_flat_to_lsm, make_remove_frag_action};
    use rstest::rstest;

    async fn six_fragments(uri: &str) -> Result<Dataset> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int32Array::from_iter_values(0..6)) as arrow_array::ArrayRef,
        )])?;
        Dataset::write(
            RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: 1,
                ..Default::default()
            }),
        )
        .await
    }

    #[rstest]
    #[case::duplicate_id(|r: &mut pb::FragmentDomainRoot| { r.l2_leaves[1].min_fragment_id = 0; r.l2_leaves[1].max_fragment_id = 0; }, "fragment ID")]
    #[case::missing_middle(|r: &mut pb::FragmentDomainRoot| { r.l2_leaves.remove(1); }, "leaf")]
    #[case::missing_last(|r: &mut pb::FragmentDomainRoot| { r.l2_leaves.pop(); }, "pack")]
    #[case::missing_pack(|r: &mut pb::FragmentDomainRoot| r.l2_leaves.truncate(3), "pack")]
    #[case::pack_count(|r: &mut pb::FragmentDomainRoot| r.l2_packs[0].num_entries += 1, "num_entries")]
    #[case::pack_rows(|r: &mut pb::FragmentDomainRoot| r.l2_packs[0].visible_rows = 4, "disagrees with its l2_leaves")]
    #[case::overflow(|r: &mut pb::FragmentDomainRoot| { r.l2_leaves[0].leaf_visible_rows = u64::MAX; r.l2_packs[0].visible_rows = u64::MAX; }, "overflow")]
    #[case::bounds(|r: &mut pb::FragmentDomainRoot| r.l2_packs[0].footer_size_bytes = u32::MAX, "footer")]
    #[tokio::test]
    async fn corrupt_directory_fails_all_read_paths(
        #[case] corrupt: fn(&mut pb::FragmentDomainRoot),
        #[case] message: &str,
    ) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut ds = six_fragments(dir.path().to_str().unwrap()).await?;
        ds.upgrade_manifest_to_lsm(Some(LsmConfig {
            inline_micro_table_bytes: 0,
            leaf_entries: 1,
            sst_leaves: 3,
            ..Default::default()
        }))
        .await?;
        let reader = ds.lsm_reader();
        let mut manifest = ds.manifest().clone();
        let mut sb = reader.load_superblock(&manifest).await?.superblock;
        let root = sb.fragment_root.as_mut().unwrap();
        assert_eq!((root.l2_packs.len(), root.l2_leaves.len()), (2, 6));
        assert_eq!(reader.resolve_all_fragments(&manifest).await?.len(), 6);
        assert_eq!(reader.lookup_fragment(&manifest, 5).await?.unwrap().id, 5);
        assert_eq!(
            reader
                .lookup_fragment_by_row_offset(&manifest, 0)
                .await?
                .unwrap()
                .0
                .id,
            0
        );

        // Keep the real packs (including any cached pages) but change only the decoded
        // directory. Structural corruption must be detected even for unrelated keys.
        corrupt(root);
        manifest.manifest_lsm.as_mut().unwrap().superblock =
            LsmSuperblockLocation::Inline(Box::new(sb));
        for err in [
            reader.lookup_fragment(&manifest, 5).await.unwrap_err(),
            reader
                .lookup_fragment_by_row_offset(&manifest, 0)
                .await
                .unwrap_err(),
            reader.resolve_all_fragments(&manifest).await.unwrap_err(),
        ] {
            assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
            assert!(err.to_string().contains(message), "{err}");
        }
        Ok(())
    }

    #[rstest]
    #[case::duplicate(0)]
    #[case::reordered(3)]
    #[tokio::test]
    async fn cutover_rejects_noncanonical_ids_before_writing(
        #[case] replacement: u64,
    ) -> Result<()> {
        let dir = tempfile::tempdir()?;
        let ds = six_fragments(dir.path().to_str().unwrap()).await?;
        let mut flat = ds.manifest().clone();
        let frags = Arc::make_mut(&mut flat.fragments);
        if replacement == 0 {
            frags[1].id = 0;
        } else {
            frags.swap(1, replacement as usize);
        }
        let store = ds.storage(None).await?;
        let _ = store.io_stats_incremental();
        let err = cutover_flat_to_lsm(
            &store,
            &Default::default(),
            &flat,
            &[],
            2,
            2,
            &LsmConfig::default(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
        assert!(
            err.to_string().contains("strictly increasing fragment IDs"),
            "{err}"
        );
        assert_eq!(store.io_stats_incremental().write_iops, 0);
        Ok(())
    }

    #[tokio::test]
    async fn duplicate_ids_in_inline_base_and_delta_fail_on_manifest_decode() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let mut ds = six_fragments(dir.path().to_str().unwrap()).await?;
        let action = make_remove_frag_action(&ds.manifest().fragments[2])?;
        ds.upgrade_manifest_to_lsm(Some(LsmConfig::default()))
            .await?;
        let mut wire = pb::Manifest::from(ds.manifest());
        Manifest::try_from(wire.clone())?;

        let mut bad_base = wire.clone();
        let Some(pb::manifest_lsm_metadata::Superblock::InlineSuperblock(inline)) =
            &mut bad_base.manifest_lsm.as_mut().unwrap().superblock
        else {
            panic!("small table should be inline");
        };
        inline.fragment_root.as_mut().unwrap().inline_fragments[1].id = 0;
        let err = Manifest::try_from(bad_base).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
        assert!(
            err.to_string().contains("strictly increasing 32-bit IDs"),
            "{err}"
        );

        wire.version += 1;
        wire.manifest_lsm
            .as_mut()
            .unwrap()
            .fragment_l0_tail
            .push(pb::FragmentL0Entry {
                seq: wire.version,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![action.clone(), action],
                    },
                )),
            });
        let err = Manifest::try_from(wire).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
        assert!(err.to_string().contains("duplicate fragment_id"), "{err}");
        Ok(())
    }
}

mod stream_packs {
    use std::sync::Arc;

    use lance::Result;

    #[tokio::test]
    async fn stream_lsm_packs_matches_native_plan_clean_and_dirty() -> Result<()> {
        use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator, StringArray};
        use arrow_schema::{DataType, Field, Schema};
        use futures::TryStreamExt;
        use lance::dataset::{Dataset, WriteMode, WriteParams};
        use lance_table::io::manifest_lsm::LsmConfig;

        let dir = tempfile::tempdir()?;
        let uri = dir.path().join("stream_packs.lance");
        let uri_str = uri.to_str().unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let mk_batch = |start: i64, count: usize| -> Result<RecordBatch> {
            let ids: Vec<i64> = (start..start + count as i64).collect();
            let labels: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
            Ok(RecordBatch::try_new(
                Arc::clone(&schema),
                vec![
                    Arc::new(Int64Array::from(ids)),
                    Arc::new(StringArray::from(labels)),
                ],
            )?)
        };

        // 8 packs × 10 rows per fragment, tiny leaf/sst sizes so LSM creates multiple L2 packs.
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(mk_batch(0, 80)?)], Arc::clone(&schema)),
            uri_str,
            Some(WriteParams {
                max_rows_per_file: 10,
                mode: WriteMode::Create,
                ..Default::default()
            }),
        )
        .await?;
        let cfg = LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            max_l0_entries: 16,
            max_l1_runs: 16,
            leaf_entries: 2,
            sst_leaves: 1,
            ..LsmConfig::default()
        };
        ds.upgrade_manifest_to_lsm(Some(cfg)).await?;

        let check_parity = |ds: Dataset| async move {
            let clean_ids = |batches: Vec<RecordBatch>| -> Vec<(i64, String)> {
                let mut rows = Vec::new();
                for b in batches {
                    let id_col = b
                        .column_by_name("id")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    let lbl_col = b
                        .column_by_name("label")
                        .unwrap()
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .unwrap();
                    for i in 0..b.num_rows() {
                        rows.push((id_col.value(i), lbl_col.value(i).to_string()));
                    }
                }
                rows
            };

            // Reordered column projection + _rowid goes through stream_lsm_packs.
            let mut streamed_scanner = ds.scan();
            streamed_scanner.project(&["label", "id"])?.with_row_id();
            let streamed_batches: Vec<RecordBatch> = streamed_scanner
                .try_into_stream()
                .await?
                .try_collect()
                .await?;
            assert_eq!(streamed_batches[0].schema().field(0).name(), "label");
            assert_eq!(streamed_batches[0].schema().field(1).name(), "id");
            assert!(streamed_batches[0].column_by_name("_rowid").is_some());

            // Compare against single-plan path (strict_batch_size bypasses stream_lsm_packs).
            let mut oracle_scanner = ds.scan();
            oracle_scanner
                .project(&["label", "id"])?
                .with_row_id()
                .batch_size(4096)
                .strict_batch_size(true);
            let oracle_batches: Vec<RecordBatch> = oracle_scanner
                .try_into_stream()
                .await?
                .try_collect()
                .await?;

            let mut got = clean_ids(streamed_batches);
            let mut exp = clean_ids(oracle_batches);
            got.sort();
            exp.sort();
            assert_eq!(got, exp);
            Result::Ok(())
        };

        // 1. Clean multi-pack LSM scan parity.
        check_parity(ds.clone()).await?;

        // 2. Dirty LSM scan parity: delete rows + append new fragments on top of L2 packs.
        ds.delete("id IN (5, 15, 42, 79)").await?;
        ds.append(
            RecordBatchIterator::new([Ok(mk_batch(80, 20)?)], Arc::clone(&schema)),
            Some(WriteParams {
                max_rows_per_file: 10,
                ..Default::default()
            }),
        )
        .await?;
        check_parity(ds).await?;
        Ok(())
    }
}

#[rstest::rstest]
#[case::flat(false, false, false)]
#[case::external_cold(true, false, false)]
#[case::external_warm(true, true, false)]
#[case::external_explicit_slices(true, false, true)]
#[tokio::test]
async fn r2_review_worker_coverage(
    #[case] lsm: bool,
    #[case] warm: bool,
    #[case] explicit_slices: bool,
) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/splits");
    drop(write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await);
    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(ds.count_fragments(), 2);
    assert_eq!(ds.count_rows(None).await.unwrap(), 8);
    if warm {
        assert_eq!(ds.get_fragments().len(), 2);
    }
    let splits = if explicit_slices {
        (0..2)
            .map(|fragment_id| {
                vec![lance::dataset::scanner::FragmentSlice {
                    fragment_id,
                    row_offset: 0,
                    row_count: 4,
                }]
            })
            .collect()
    } else {
        ds.scan().plan_splits(&Default::default()).await.unwrap()
    };
    let mut ids = Vec::new();
    for split in &splits {
        let reopened = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        let mut worker = reopened.scan();
        worker.with_fragment_slices(split).await.unwrap();
        let batch = worker.try_into_batch().await.unwrap();
        ids.extend_from_slice(batch["id"].as_primitive::<Int32Type>().values().as_ref());
    }
    let batch = ds.scan().try_into_batch().await.unwrap();
    let mut expected = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    expected.sort_unstable();
    ids.sort_unstable();
    assert_eq!(expected, (0..8).collect::<Vec<_>>());
    assert_eq!(ids, expected, "{} planned splits", splits.len());
    assert_eq!(splits.len(), 2);
}

#[tokio::test]
async fn r2_review_split_planner_propagates_storage_error() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/missing-sst");
    drop(write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], true).await);
    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 8);
    std::fs::rename(format!("{uri}/_meta/sst"), format!("{uri}/_meta/hidden")).unwrap();
    let result = ds.scan().plan_splits(&Default::default()).await;
    assert!(
        result.is_err(),
        "a missing pack must return an error, got {result:?}"
    );
}

#[rstest::rstest]
#[case::point(0, 64)]
#[case::logical_take(1, 64)]
#[case::stable_take(2, 64)]
#[case::stable_one_pack(2, 16)]
#[case::stable_eight_packs(2, 128)]
#[tokio::test]
async fn r2_review_single_row_inventory_reads(#[case] operation: u8, #[case] count: i32) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/sparse");
    let batches = (0..count).map(|i| make_batch(i * 4, 4)).collect();
    drop(write_dataset(&uri, batches, true).await);
    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    assert_eq!(ds.count_fragments(), count as usize);
    state.reset();
    let proj = ds.schema().project(&["id"]).unwrap();
    match operation {
        0 => assert_eq!(ds.get_fragment(0).unwrap().id(), 0),
        1 | 2 => {
            let batch = if operation == 1 {
                ds.take(&[0], proj).await.unwrap()
            } else {
                ds.take_rows(&[0], proj).await.unwrap()
            };
            assert_eq!(batch.num_rows(), 1, "requested one row");
            assert_eq!(batch["id"].as_primitive::<Int32Type>().value(0), 0);
        }
        _ => unreachable!(),
    }
    let paths = state.meta_get_paths.lock().unwrap();
    let ssts = paths.keys().filter(|p| p.contains("/_meta/sst/")).count();
    // This assertion measures a performance target for the disjoint packs in this fixture.
    assert_eq!(
        ssts, 1,
        "distinct SSTs for one requested row in {count} fragments"
    );
}

#[rstest::rstest]
#[case::flat(false, false)]
#[case::flat_deleted(false, true)]
#[case::external(true, false)]
#[case::external_deleted(true, true)]
#[tokio::test]
async fn r2_review_project_rowoffset(#[case] lsm: bool, #[case] deleted: bool) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/offset");
    let mut ds = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await;
    if deleted {
        ds.delete("id IN (1, 5)").await.unwrap();
    }
    drop(ds);
    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    let mut scan = ds.scan();
    scan.project(&["id", "_rowoffset"]).unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    let ids = batch["id"].as_primitive::<Int32Type>();
    let offsets = batch["_rowoffset"].as_primitive::<arrow_array::types::UInt64Type>();
    let mut pairs: Vec<_> = ids
        .iter()
        .zip(offsets.iter())
        .map(|(id, offset)| (id.unwrap(), offset.unwrap()))
        .collect();
    pairs.sort_unstable();
    let expected: Vec<_> = (0..8)
        .filter(|id| !deleted || ![1, 5].contains(id))
        .enumerate()
        .map(|(i, id)| (id, i as u64))
        .collect();
    assert_eq!(pairs, expected);
}

#[rstest::rstest]
#[case::public_field(true)]
#[case::checkout(false)]
#[tokio::test]
async fn r2_review_manifest_replaced_on_public_clone(#[case] direct: bool) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/clone");
    let mut writer = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], true).await;
    let old = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(old.resolve_file_fragments().await.unwrap().len(), 2);
    let _bitmap = old.fragment_bitmap();
    writer.delete("id < 4").await.unwrap();
    let latest = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    assert_eq!(latest.count_fragments(), 1);
    let mut view = old.clone();
    if direct {
        view.manifest = latest.manifest.clone();
    } else {
        view.checkout_latest().await.unwrap();
    }
    assert_eq!(view.count_fragments(), 1);
    assert_eq!(view.resolve_file_fragments().await.unwrap().len(), 1);
    assert!(view.get_fragment(0).is_none());
    assert_eq!(view.fragment_bitmap().len(), 1);
    assert_eq!(old.count_fragments(), 2);
    assert_eq!(old.fragment_bitmap().len(), 2);
}

#[rstest::rstest]
#[case::flat(false)]
#[case::external(true)]
#[tokio::test]
async fn r2_review_scoped_plan_on_reopen(#[case] lsm: bool) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/scoped");
    let source = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await;
    let fragments = source.resolve_file_fragments().await.unwrap();
    let scoped = fragments[1].metadata().clone();
    let ds = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    let mut scan = ds.scan();
    scan.with_fragments(vec![scoped]);
    let splits = scan.plan_splits(&Default::default()).await.unwrap();
    let slices = splits
        .iter()
        .flatten()
        .map(|s| (s.fragment_id, s.row_offset, s.row_count))
        .collect::<Vec<_>>();
    assert_eq!(slices, vec![(1, 0, 4)]);
}

#[rstest::rstest]
#[case::flat("flat")]
#[case::external("external")]
#[tokio::test]
async fn index_concurrent_sibling_and_stale_replacement_parity(
    #[case] mode: &str,
) -> lance::Result<()> {
    use lance_index::scalar::BuiltinIndexType;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/concurrent-index");
    let mut ds = write_dataset_with_mode_and_row_ids(
        &uri,
        (0..2).map(|i| make_batch(i * 4, 4)).collect(),
        mode,
        false,
    )
    .await;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
    let name = "id_zones";

    let initial = ds
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name(name.into())
        .fragments(vec![0])
        .execute_uncommitted()
        .await?;
    ds.commit_existing_index_segments(name, "id", vec![initial])
        .await?;
    drop(ds);

    let mut left = DatasetBuilder::from_uri(&uri).load().await?;
    let mut right = DatasetBuilder::from_uri(&uri).load().await?;
    let left_seg = left
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name(name.into())
        .replace(true)
        .fragments(vec![0])
        .execute_uncommitted()
        .await?;
    let right_seg = right
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name(name.into())
        .replace(true)
        .fragments(vec![1])
        .execute_uncommitted()
        .await?;
    let left_uuid = left_seg.uuid;
    let right_uuid = right_seg.uuid;

    left.commit_existing_index_segments(name, "id", vec![left_seg])
        .await?;
    let version_after_left = left.version().version;
    let err = right
        .commit_existing_index_segments(name, "id", vec![right_seg.clone()])
        .await
        .expect_err("stale concurrent CreateIndex on same name must conflict");
    assert!(
        matches!(
            err.find_root(),
            lance::Error::RetryableCommitConflict { .. }
        ),
        "{mode} expected RetryableCommitConflict, got {err}"
    );
    let after_conflict = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(after_conflict.version().version, version_after_left);

    right.checkout_latest().await?;
    right
        .commit_existing_index_segments(name, "id", vec![right_seg])
        .await?;

    let reopened = DatasetBuilder::from_uri(&uri).load().await?;
    let siblings = reopened.load_indices_by_name(name).await?;
    assert_eq!(siblings.len(), 2, "{mode} expected both siblings");
    assert!(siblings.iter().any(|idx| idx.uuid == left_uuid));
    assert!(siblings.iter().any(|idx| idx.uuid == right_uuid));

    let mut stale_a = DatasetBuilder::from_uri(&uri).load().await?;
    let mut stale_b = DatasetBuilder::from_uri(&uri).load().await?;
    let wide = stale_a
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name(name.into())
        .replace(true)
        .fragments(vec![0, 1])
        .execute_uncommitted()
        .await?;
    let wide_uuid = wide.uuid;
    let partial = stale_b
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name(name.into())
        .replace(true)
        .fragments(vec![0])
        .execute_uncommitted()
        .await?;
    stale_a
        .commit_existing_index_segments(name, "id", vec![wide])
        .await?;
    let version_after_wide = stale_a.version().version;

    let err = stale_b
        .commit_existing_index_segments(name, "id", vec![partial.clone()])
        .await
        .expect_err("stale partial replacement must conflict before retry");
    assert!(
        matches!(
            err.find_root(),
            lance::Error::RetryableCommitConflict { .. }
        ),
        "{mode} expected RetryableCommitConflict, got {err}"
    );

    stale_b.checkout_latest().await?;
    let err = stale_b
        .commit_existing_index_segments(name, "id", vec![partial])
        .await
        .expect_err("partial replacement must fail against wide segment");
    assert!(err.to_string().contains("would orphan fragments"), "{err}");

    let after = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(after.version().version, version_after_wide);
    let committed = after.load_indices_by_name(name).await?;
    assert_eq!(committed.len(), 1);
    assert_eq!(committed[0].uuid, wide_uuid);
    assert_eq!(
        committed[0]
            .fragment_bitmap
            .as_ref()
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        [0, 1]
    );
    Ok(())
}

#[rstest::rstest]
#[case::flat("flat")]
#[case::external("external")]
#[tokio::test]
async fn index_scalar_lookup_filters_deleted_segments(#[case] mode: &str) -> lance::Result<()> {
    use lance_index::scalar::BuiltinIndexType;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/scalar-deleted");
    let mut ds = write_dataset_with_mode_and_row_ids(
        &uri,
        (0..2).map(|i| make_batch(i * 4, 4)).collect(),
        mode,
        false,
    )
    .await;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
    let seg = ds
        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
        .name("id_zones".into())
        .fragments(vec![0])
        .execute_uncommitted()
        .await?;
    let seg_uuid = seg.uuid;
    ds.commit_existing_index_segments("id_zones", "id", vec![seg])
        .await?;
    drop(ds);

    let live = DatasetBuilder::from_uri(&uri).load().await?;
    let found = live
        .load_scalar_index(lance_index::IndexCriteria::default().for_column("id"))
        .await?;
    assert_eq!(found.as_ref().map(|idx| idx.uuid), Some(seg_uuid));

    let mut writer = DatasetBuilder::from_uri(&uri).load().await?;
    writer.delete("id < 4").await?;
    drop(writer);

    let after = DatasetBuilder::from_uri(&uri).load().await?;
    let found = after
        .load_scalar_index(lance_index::IndexCriteria::default().for_column("id"))
        .await?;
    assert_eq!(found.as_ref().map(|idx| idx.uuid), None);
    Ok(())
}

async fn collect_sorted_ids_from_scan(
    scanner: &lance::dataset::scanner::Scanner,
) -> lance::Result<Vec<i32>> {
    let batch = scanner.try_into_batch().await?;
    let mut ids = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    Ok(ids)
}

async fn collect_sorted_ids(ds: &Dataset) -> lance::Result<Vec<i32>> {
    collect_sorted_ids_from_scan(&ds.scan()).await
}

#[rstest::rstest]
#[case::flat(false)]
#[case::external(true)]
#[tokio::test]
async fn staged_visibility_and_failed_steps(#[case] lsm: bool) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staged-failed-steps");
    drop(write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await);
    let base = DatasetBuilder::from_uri(&uri).load().await?;
    let mut tx = base.begin_experimental_transaction().await?;

    // Clean staged transaction reads all committed rows.
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        (0..8).collect::<Vec<_>>()
    );

    tx.append(vec![make_batch(8, 2)]).await?;
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        (0..10).collect::<Vec<_>>()
    );
    assert_eq!(collect_sorted_ids(&base).await?, (0..8).collect::<Vec<_>>());

    // Failed streaming append leaves prior staged view intact.
    let marker = make_batch(90, 2);
    let source = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
        marker.schema(),
        futures::stream::iter([
            Ok(marker),
            Err(datafusion::common::DataFusionError::Execution(
                "source stopped".into(),
            )),
        ]),
    );
    let err = tx
        .append_stream_with_params(
            Box::pin(source) as datafusion::execution::SendableRecordBatchStream,
            &WriteParams {
                mode: WriteMode::Append,
                max_rows_per_file: 1,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, lance::Error::Execution { .. }), "{err}");
    assert!(err.to_string().contains("source stopped"), "{err}");
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        (0..10).collect::<Vec<_>>()
    );

    // Invalid WriteParams leaves prior staged view intact.
    let err = tx
        .append_with_params(
            vec![make_batch(100, 1)],
            &WriteParams {
                mode: WriteMode::Create,
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, lance::Error::InvalidInput { .. }), "{err}");
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        (0..10).collect::<Vec<_>>()
    );

    // Delete targeting a committed base row sees and removes it without mutating base.
    assert_eq!(tx.delete("id = 1").await?, 1);
    let after_delete: Vec<i32> = (0..10).filter(|&id| id != 1).collect();
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        after_delete
    );

    // Failed delete leaves prior staged view intact.
    assert!(tx.delete("nonexistent_col = 1").await.is_err());
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        after_delete
    );

    // Update targeting a committed base row sees and rewrites it without mutating base.
    let updated = tx
        .update()?
        .update_where("id = 2")?
        .set("id", "20")?
        .execute()
        .await?;
    assert_eq!(updated, 1);
    let mut after_update: Vec<i32> = (0..10).filter(|&id| id != 1 && id != 2).collect();
    after_update.push(20);
    after_update.sort_unstable();
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        after_update
    );
    assert_eq!(collect_sorted_ids(&base).await?, (0..8).collect::<Vec<_>>());
    Ok(())
}

#[rstest::rstest]
#[case::flat(false)]
#[case::external(true)]
#[tokio::test]
async fn staged_scan_pinning_and_concurrent_base_commit(#[case] lsm: bool) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staged-pinning");
    drop(write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await);
    let base = DatasetBuilder::from_uri(&uri).load().await?;
    let base_version = base.version_id();

    let mut tx = base.begin_experimental_transaction().await?;
    // Create unpolled scans before and after staged mutations.
    let scan_before = tx.scan()?;
    tx.append(vec![make_batch(8, 4)]).await?;
    let scan_after_append = tx.scan()?;
    assert_eq!(tx.delete("id = 1").await?, 1);
    let scan_after_delete = tx.scan()?;

    // Advance base concurrently on another handle.
    let mut writer = DatasetBuilder::from_uri(&uri).load().await?;
    let extra = make_batch(100, 2);
    writer
        .append(
            RecordBatchIterator::new(vec![Ok(extra.clone())], extra.schema()),
            None,
        )
        .await?;
    let concurrent_version = writer.version_id();
    assert!(concurrent_version > base_version);

    let mut expected_head: Vec<i32> = (0..8).collect();
    expected_head.extend([100, 101]);

    // Every unpolled scan stays pinned to the exact snapshot at creation time.
    assert_eq!(
        collect_sorted_ids_from_scan(&scan_before).await?,
        (0..8).collect::<Vec<_>>()
    );
    assert_eq!(
        collect_sorted_ids_from_scan(&scan_after_append).await?,
        (0..12).collect::<Vec<_>>()
    );
    let expected_after_delete: Vec<i32> = (0..12).filter(|&id| id != 1).collect();
    assert_eq!(
        collect_sorted_ids_from_scan(&scan_after_delete).await?,
        expected_after_delete
    );
    // Fresh scan on tx still sees base snapshot plus staged edits.
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        expected_after_delete
    );
    assert_eq!(collect_sorted_ids(&base).await?, (0..8).collect::<Vec<_>>());
    let head = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(collect_sorted_ids(&head).await?, expected_head);

    // Publication was pinned by tx.scan() even before polling.
    let err = tx.commit().await.unwrap_err();
    assert!(
        matches!(err, lance::Error::RetryableCommitConflict { .. }),
        "{err}"
    );
    assert!(err.to_string().contains("latest version advanced"), "{err}");
    let head_after = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(head_after.version_id(), concurrent_version);
    assert_eq!(collect_sorted_ids(&head_after).await?, expected_head);
    Ok(())
}

#[rstest::rstest]
#[case::flat(false)]
#[case::external(true)]
#[tokio::test]
async fn staged_unscanned_retry_and_lsm_commit_gap(#[case] lsm: bool) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staged-unscanned-retry");
    drop(write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await);
    let base = DatasetBuilder::from_uri(&uri).load().await?;
    let base_version = base.version_id();

    if lsm {
        // Empty commit on LSM is a no-op returning the base snapshot.
        let empty = base.begin_experimental_transaction().await?;
        let committed_empty = empty.commit().await?;
        assert_eq!(committed_empty.version_id(), base_version);

        // Non-empty CompositeOperation commit publishes one atomic LSM version.
        let mut non_empty = base.begin_experimental_transaction().await?;
        non_empty.append(vec![make_batch(8, 2)]).await?;
        let committed = non_empty.commit().await?;
        assert_eq!(committed.version_id(), base_version + 1);
        let head = DatasetBuilder::from_uri(&uri).load().await?;
        assert_eq!(head.version_id(), base_version + 1);
        assert_eq!(
            collect_sorted_ids(&head).await?,
            (0..10).collect::<Vec<_>>()
        );
    }

    let retry_base = DatasetBuilder::from_uri(&uri).load().await?;
    let retry_base_version = retry_base.version_id();
    let expected_retry_base_ids: Vec<i32> = if lsm {
        (0..10).collect()
    } else {
        (0..8).collect()
    };

    // Legal unscanned retry: append without calling scan(), then advance base concurrently.
    let mut tx = retry_base.begin_experimental_transaction().await?;
    tx.append(vec![make_batch(20, 4)]).await?;
    let mut writer = DatasetBuilder::from_uri(&uri).load().await?;
    let extra = make_batch(100, 2);
    writer
        .append(
            RecordBatchIterator::new(vec![Ok(extra.clone())], extra.schema()),
            None,
        )
        .await?;
    let concurrent_version = writer.version_id();
    assert!(concurrent_version > retry_base_version);

    let committed = tx.commit().await?;
    assert_eq!(committed.version_id(), concurrent_version + 1);
    let mut expected_merged = expected_retry_base_ids.clone();
    expected_merged.extend(20..24);
    expected_merged.extend([100, 101]);
    assert_eq!(collect_sorted_ids(&committed).await?, expected_merged);
    let head = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(head.version_id(), concurrent_version + 1);
    assert_eq!(collect_sorted_ids(&head).await?, expected_merged);
    assert_eq!(
        collect_sorted_ids(&retry_base).await?,
        expected_retry_base_ids
    );
    Ok(())
}

#[rstest::rstest]
#[case::flat(false)]
#[case::external(true)]
#[tokio::test]
async fn staged_atomic_commit_modes_and_reopen(#[case] lsm: bool) -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staged-atomic-modes");
    let base = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], lsm).await;
    let v0 = base.version_id();

    // 1. Append alone in one version.
    let mut tx = base.begin_experimental_transaction().await?;
    tx.append(vec![make_batch(8, 4)]).await?;
    let after_append = tx.commit().await?;
    let v1 = after_append.version_id();
    assert_eq!(v1, v0 + 1);
    let cold_v1 = DatasetBuilder::from_uri(&uri)
        .with_version(v1)
        .load()
        .await?;
    assert_eq!(
        collect_sorted_ids(&cold_v1).await?,
        (0..12).collect::<Vec<_>>()
    );

    // 2. Delete from base alone in one version.
    let mut tx = after_append.begin_experimental_transaction().await?;
    assert_eq!(tx.delete("id = 2").await?, 1);
    let after_base_del = tx.commit().await?;
    let v2 = after_base_del.version_id();
    assert_eq!(v2, v1 + 1);
    let cold_v2 = DatasetBuilder::from_uri(&uri)
        .with_version(v2)
        .load()
        .await?;
    let expected_v2: Vec<i32> = (0..12).filter(|&id| id != 2).collect();
    assert_eq!(collect_sorted_ids(&cold_v2).await?, expected_v2);

    // 3. Delete from a staged append in one version.
    let mut tx = after_base_del.begin_experimental_transaction().await?;
    tx.append(vec![make_batch(12, 4)]).await?;
    assert_eq!(tx.delete("id = 14").await?, 1);
    let after_staged_del = tx.commit().await?;
    let v3 = after_staged_del.version_id();
    assert_eq!(v3, v2 + 1);
    let cold_v3 = DatasetBuilder::from_uri(&uri)
        .with_version(v3)
        .load()
        .await?;
    let expected_v3: Vec<i32> = (0..16).filter(|&id| id != 2 && id != 14).collect();
    assert_eq!(collect_sorted_ids(&cold_v3).await?, expected_v3);

    // 4. Combined append + delete of base row in one atomic version.
    let mut tx = after_staged_del.begin_experimental_transaction().await?;
    tx.append(vec![make_batch(16, 4)]).await?;
    assert_eq!(tx.delete("id = 5").await?, 1);
    let after_combo = tx.commit().await?;
    let v4 = after_combo.version_id();
    assert_eq!(v4, v3 + 1);
    let cold_v3_again = DatasetBuilder::from_uri(&uri)
        .with_version(v3)
        .load()
        .await?;
    assert_eq!(collect_sorted_ids(&cold_v3_again).await?, expected_v3);
    let cold_v4 = DatasetBuilder::from_uri(&uri)
        .with_version(v4)
        .load()
        .await?;
    let expected_v4: Vec<i32> = (0..20)
        .filter(|&id| id != 2 && id != 5 && id != 14)
        .collect();
    assert_eq!(collect_sorted_ids(&cold_v4).await?, expected_v4);

    // 5. Abort leaves head unchanged on cold reopen.
    let mut aborted = after_combo.begin_experimental_transaction().await?;
    aborted.append(vec![make_batch(50, 4)]).await?;
    aborted.delete("id = 0").await?;
    aborted.abort();
    let cold_after_abort = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(cold_after_abort.version_id(), v4);
    assert_eq!(collect_sorted_ids(&cold_after_abort).await?, expected_v4);

    // 6. Conflicting parent advancement after scan pins base and rejects cleanly.
    let mut scanned = after_combo.begin_experimental_transaction().await?;
    scanned.append(vec![make_batch(60, 2)]).await?;
    let _ = scanned.scan()?;
    let mut racer = DatasetBuilder::from_uri(&uri).load().await?;
    let racer_batch = make_batch(100, 2);
    racer
        .append(
            RecordBatchIterator::new(vec![Ok(racer_batch.clone())], racer_batch.schema()),
            None,
        )
        .await?;
    let v5 = racer.version_id();
    assert_eq!(v5, v4 + 1);
    let err = scanned.commit().await.unwrap_err();
    assert!(
        matches!(err, lance::Error::RetryableCommitConflict { .. }),
        "{err}"
    );
    let mut expected_v5 = expected_v4.clone();
    expected_v5.extend([100, 101]);
    let cold_v5 = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(cold_v5.version_id(), v5);
    assert_eq!(collect_sorted_ids(&cold_v5).await?, expected_v5);

    // 7. Legal unscanned retry (append + delete base row) over concurrent append.
    let mut retry_tx = cold_v5.begin_experimental_transaction().await?;
    retry_tx.append(vec![make_batch(70, 2)]).await?;
    assert_eq!(retry_tx.delete("id = 6").await?, 1);
    let mut racer2 = DatasetBuilder::from_uri(&uri).load().await?;
    let racer2_batch = make_batch(110, 2);
    racer2
        .append(
            RecordBatchIterator::new(vec![Ok(racer2_batch.clone())], racer2_batch.schema()),
            None,
        )
        .await?;
    let v6 = racer2.version_id();
    assert_eq!(v6, v5 + 1);
    let merged = retry_tx.commit().await?;
    let v7 = merged.version_id();
    assert_eq!(v7, v6 + 1);
    let mut expected_v7: Vec<i32> = expected_v5.into_iter().filter(|&id| id != 6).collect();
    expected_v7.extend([70, 71, 110, 111]);
    expected_v7.sort_unstable();
    let cold_v7 = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(cold_v7.version_id(), v7);
    assert_eq!(collect_sorted_ids(&cold_v7).await?, expected_v7);

    // Original base version remains readable.
    let cold_v0 = DatasetBuilder::from_uri(&uri)
        .with_version(v0)
        .load()
        .await?;
    assert_eq!(
        collect_sorted_ids(&cold_v0).await?,
        (0..8).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn composite_lsm_rejects_unsupported_actions_without_mutating_state() -> lance::Result<()> {
    use lance::dataset::CommitBuilder;
    use lance_core::datatypes::Field as LanceField;
    use lance_table::transaction::action::{
        Action, AddField, CompositeOperation, ConfigUpdate, DropField, FieldRef, UserStep,
    };
    use lance_table::transaction::{Operation, Transaction, UpdateMap, UpdateMapEntry};

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/composite-lsm-unsupported");
    let ds = write_dataset(&uri, vec![make_batch(0, 4), make_batch(4, 4)], true).await;
    let base_version = ds.version_id();

    let extra_field = LanceField::try_from(&Field::new("extra", DataType::Int32, true))?;
    let cases = vec![
        ("AddField", Action::AddField(AddField::new(0, extra_field))),
        (
            "DropField",
            Action::DropField(DropField::new(FieldRef::Committed(1))),
        ),
        (
            "ConfigUpdate",
            Action::ConfigUpdate(ConfigUpdate::default().with_config(UpdateMap {
                update_entries: vec![UpdateMapEntry {
                    key: "test.key".to_string(),
                    value: Some("test.val".to_string()),
                }],
                replace: false,
            })),
        ),
    ];

    for (label, action) in cases {
        let tx = Transaction::new(
            base_version,
            Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
                label,
                vec![action],
            )])),
            None,
        );
        let err = CommitBuilder::new(Arc::new(ds.clone()))
            .with_experimental_composite_operations(true)
            .execute(tx)
            .await
            .unwrap_err();
        assert!(
            matches!(err, lance::Error::NotSupported { .. }),
            "case={label} expected NotSupported, got: {err}"
        );
        let cold = DatasetBuilder::from_uri(&uri).load().await?;
        assert_eq!(
            cold.version_id(),
            base_version,
            "case={label} must not mutate committed version"
        );
        assert_eq!(
            collect_sorted_ids(&cold).await?,
            (0..8).collect::<Vec<_>>(),
            "case={label} must not mutate committed rows"
        );
    }
    Ok(())
}

#[tokio::test]
async fn staged_composite_lsm_work_counts() -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staged-work-counts");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    drop(write_dataset(&uri, batches, true).await);

    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    let base_version = ds.version_id();

    // 1. Cold staged open (full-inventory hydration via staged_parent_manifest).
    state.reset();
    let mut tx = ds.begin_experimental_transaction().await?;
    let open_stats = (
        state.total_meta_reads(),
        state.distinct_meta_paths(),
        state.distinct_sst_paths(),
        state.meta_get_bytes(),
        state.meta_puts_count(),
    );
    assert!(open_stats.0 > 0 && open_stats.2 > 0 && open_stats.3 > 0);
    assert_eq!(open_stats.4, 0);

    // 2. Staged append (writes data file only, no metadata I/O).
    state.reset();
    tx.append(vec![make_batch(256, 4)]).await?;
    assert_eq!(state.total_meta_reads(), 0);
    assert_eq!(state.meta_puts_count(), 0);

    // 3. Staged delete of a base row (reuses hydrated staged manifest, no metadata I/O).
    state.reset();
    assert_eq!(tx.delete("id = 5").await?, 1);
    assert_eq!(state.total_meta_reads(), 0);
    assert_eq!(state.meta_puts_count(), 0);

    // 4. Non-conflicting staged commit (reuses cached parent hydration on `ds`).
    state.reset();
    let committed = tx.commit().await?;
    assert_eq!(committed.version_id(), base_version + 1);
    let commit_stats = (
        state.total_meta_reads(),
        state.distinct_meta_paths(),
        state.distinct_sst_paths(),
        state.meta_get_bytes(),
        state.meta_puts_count(),
        state.sst_puts_count(),
    );
    assert_eq!(commit_stats.2, 0, "warm commit must not reread SSTs");
    assert_eq!(
        commit_stats.5, 0,
        "small composite delta stays inline in L0"
    );

    // 5. Concurrent-append retry on a cold handle (window check + full-inventory hydration).
    let retry_state = Arc::new(CountingFaultState::default());
    let retry_base = open_counted_dataset(&uri, &retry_state).await;
    let mut retry_tx = retry_base.begin_experimental_transaction().await?;
    retry_tx.append(vec![make_batch(260, 4)]).await?;
    assert_eq!(retry_tx.delete("id = 9").await?, 1);

    let mut racer = DatasetBuilder::from_uri(&uri).load().await?;
    let racer_batch = make_batch(300, 4);
    racer
        .append(
            RecordBatchIterator::new(vec![Ok(racer_batch.clone())], racer_batch.schema()),
            None,
        )
        .await?;
    let racer_version = racer.version_id();

    retry_state.reset();
    let merged = retry_tx.commit().await?;
    assert_eq!(merged.version_id(), racer_version + 1);
    let retry_stats = (
        retry_state.total_meta_reads(),
        retry_state.distinct_meta_paths(),
        retry_state.distinct_sst_paths(),
        retry_state.meta_get_bytes(),
        retry_state.meta_puts_count(),
        retry_state.sst_puts_count(),
    );
    // Cold open hydrates the full 64-fragment inventory (superblock + 4 SST packs).
    assert_eq!(
        open_stats.1, 5,
        "open distinct metadata paths: {open_stats:?}"
    );
    assert_eq!(open_stats.2, 4, "open distinct SST packs: {open_stats:?}");
    assert!(open_stats.3 > 0, "open metadata bytes: {open_stats:?}");
    assert_eq!(open_stats.4, 0, "open must not write metadata");
    // Non-conflicting commit reuses cached hydration and stays inline in L0.
    assert_eq!(
        commit_stats,
        (0, 0, 0, 0, 0, 0),
        "warm non-conflicting commit: {commit_stats:?}"
    );
    // Warm SstCache on `retry_base` reuses cached superblock & base L2 SSTs; small inline L0 delta writes 0 SSTs.
    assert_eq!(
        retry_stats.1, 0,
        "retry should reuse cached superblock in warm SstCache: {retry_stats:?}"
    );
    assert_eq!(
        retry_stats.2, 0,
        "retry with warm SstCache must not reread base SST packs: {retry_stats:?}"
    );
    assert_eq!(
        retry_stats.4, 0,
        "small inline L0 delta writes no _meta objects"
    );
    assert_eq!(retry_stats.5, 0, "small inline L0 delta writes no SSTs");

    let mut expected: Vec<i32> = (0..264).filter(|&id| id != 5 && id != 9).collect();
    expected.extend(300..304);
    let cold = DatasetBuilder::from_uri(&uri).load().await?;
    assert_eq!(collect_sorted_ids(&cold).await?, expected);
    Ok(())
}

#[tokio::test]
async fn staged_parent_hydration_cost_external_lsm() -> lance::Result<()> {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/staged-cost");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    drop(write_dataset(&uri, batches, true).await);

    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;
    state.reset();

    let mut tx = ds.begin_experimental_transaction().await?;
    assert!(
        state.total_meta_reads() > 0,
        "expected cold hydration to read metadata"
    );
    assert_eq!(
        collect_sorted_ids_from_scan(&tx.scan()?).await?,
        (0..256).collect::<Vec<_>>()
    );

    // Second staged transaction on the same Dataset reuses cached fragments.
    state.reset();
    let mut tx2 = ds.begin_experimental_transaction().await?;
    assert_eq!(state.total_meta_reads(), 0);
    assert_eq!(
        collect_sorted_ids_from_scan(&tx2.scan()?).await?,
        (0..256).collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn scoped_planning_preserves_uncovered_and_deleted_candidates() -> lance::Result<()> {
    use lance_index::scalar::BuiltinIndexType;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/scoped-index-pruning");
    let batches = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset(&uri, batches, true).await;
    // Delete one row in fragment 2 before indexing so fragment 2 has a deletion file.
    ds.delete("id = 9").await?;
    // Build a ZoneMap covering only fragments 2 and 3; fragment 4 stays uncovered.
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
    let segment = ds
        .create_index_builder(&["id"], IndexType::Scalar, &params)
        .name("id_zm".to_string())
        .fragments(vec![2, 3])
        .execute_uncommitted()
        .await?;
    ds.commit_existing_index_segments("id_zm", "id", vec![segment])
        .await?;
    drop(ds);

    let reopened = DatasetBuilder::from_uri(&uri).load().await?;
    let view = lance_table_runtime::TableView::from(&reopened);
    let scope: Vec<_> = view
        .resolve_fragments_by_ids(&[2, 3, 4])
        .await?
        .into_iter()
        .map(|f| f.expect("scoped fragment exists"))
        .collect();

    // Fragment 2 has ids [8, 10, 11], fragment 3 has [12..16], fragment 4 is uncovered.
    let mut scan = reopened.scan();
    scan.with_fragments(scope.clone()).filter("id >= 100")?;
    let pruned = scan.plan_splits(&Default::default()).await?;
    let pruned_ids: Vec<_> = pruned.iter().flatten().map(|s| s.fragment_id).collect();
    assert_eq!(pruned_ids, vec![4]);
    // Note: scalar_index_info_for_segments_ignoring (index/loading.rs) currently
    // resolves the full live fragment bitmap when a non-empty index exists.

    // With include_deleted_rows, scoped fragment 2 is retained because it has a deletion file.
    let mut with_deleted = reopened.scan();
    with_deleted
        .with_fragments(scope)
        .with_row_id()
        .include_deleted_rows()
        .filter("id >= 100")?;
    let kept = with_deleted.plan_splits(&Default::default()).await?;
    let kept_ids: Vec<_> = kept.iter().flatten().map(|s| s.fragment_id).collect();
    assert_eq!(kept_ids, vec![2, 4]);
    Ok(())
}

#[rstest::rstest]
#[case::fragments_then_slices(false)]
#[case::slices_then_fragments(true)]
#[tokio::test]
async fn worker_slice_intersects_explicit_fragments_and_preserves_order(
    #[case] slices_first: bool,
) -> lance::Result<()> {
    use lance::dataset::scanner::FragmentSlice;

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/slice-intersect");
    let batches = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    drop(write_dataset(&uri, batches, true).await);

    let ds = DatasetBuilder::from_uri(&uri).load().await?;
    let view = lance_table_runtime::TableView::from(&ds);
    let frags = view.resolve_fragments_by_ids(&[5, 2]).await?;
    let scope: Vec<_> = frags.into_iter().map(|f| f.expect("fragment")).collect();
    let slices = [
        FragmentSlice {
            fragment_id: 2,
            row_offset: 1,
            row_count: 2,
        },
        FragmentSlice {
            fragment_id: 5,
            row_offset: 0,
            row_count: 2,
        },
        FragmentSlice {
            fragment_id: 8,
            row_offset: 0,
            row_count: 1,
        },
    ];

    let mut scan = ds.scan();
    scan.scan_in_order(true);
    if slices_first {
        scan.with_fragment_slices(&slices).await?;
        scan.with_fragments(scope);
    } else {
        scan.with_fragments(scope);
        scan.with_fragment_slices(&slices).await?;
    }
    let batch = scan.try_into_batch().await?;
    assert_eq!(
        batch["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[20, 21, 9, 10]
    );
    Ok(())
}

#[tokio::test]
async fn worker_slice_preserves_deleted_rows_rowoffset_and_aggregates() -> lance::Result<()> {
    use arrow_array::Array;
    use arrow_array::types::{Int64Type, UInt64Type};
    use futures::TryStreamExt;
    use lance::dataset::scanner::{AggregateExpr, FragmentSlice};

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/slice-semantics");
    let batches = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset(&uri, batches, true).await;
    // Delete id=5 (fragment 1) and id=9 (fragment 2).
    ds.delete("id IN (5, 9)").await?;
    drop(ds);

    let state = Arc::new(CountingFaultState::default());
    let ds = open_counted_dataset(&uri, &state).await;

    // 1. Deleted rows stay visible when include_deleted_rows is enabled.
    state.reset();
    let mut del_scan = ds.scan();
    del_scan
        .project(&["id"])?
        .with_row_id()
        .include_deleted_rows()
        .with_fragment_slices(&[FragmentSlice {
            fragment_id: 2,
            row_offset: 0,
            row_count: 4,
        }])
        .await?;
    let del_batch = del_scan.try_into_batch().await?;
    assert_eq!(
        del_batch["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[8, 9, 10, 11]
    );
    let row_ids = del_batch["_rowid"].as_primitive::<UInt64Type>();
    assert!(row_ids.is_null(1));
    assert!(!row_ids.is_null(0));
    let del_packs = state
        .meta_get_paths
        .lock()
        .unwrap()
        .keys()
        .filter(|p| p.contains("/_meta/sst/"))
        .count();
    assert_eq!(del_packs, 1);

    // 2. Empty slice returns no rows without reading unrelated packs.
    state.reset();
    let mut empty_scan = ds.scan();
    empty_scan
        .project(&["id"])?
        .with_fragment_slices(&[FragmentSlice {
            fragment_id: 2,
            row_offset: 1,
            row_count: 0,
        }])
        .await?;
    assert_eq!(empty_scan.try_into_batch().await?.num_rows(), 0);
    let empty_packs = state
        .meta_get_paths
        .lock()
        .unwrap()
        .keys()
        .filter(|p| p.contains("/_meta/sst/"))
        .count();
    assert!(empty_packs <= 1);

    // 3. _rowoffset remains global (fragment 0 has 4 rows, fragment 1 has 3, fragment 2 has [8, (9 deleted), 10, 11]).
    let mut offset_scan = ds.scan();
    offset_scan
        .project(&["id", "_rowoffset"])?
        .with_fragment_slices(&[FragmentSlice {
            fragment_id: 2,
            row_offset: 1,
            row_count: 3,
        }])
        .await?;
    let offset_batch = offset_scan.try_into_batch().await?;
    assert_eq!(
        offset_batch["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[10, 11]
    );
    assert_eq!(
        offset_batch["_rowoffset"]
            .as_primitive::<UInt64Type>()
            .values()
            .as_ref(),
        &[8, 9]
    );

    // 4. Scoped aggregate planning and worker execution match expected counts and stay in 1 SST.
    let view = lance_table_runtime::TableView::from(&ds);
    let frag2 = view.resolve_fragment(2).await?.expect("fragment 2 exists");
    state.reset();
    let mut agg_scan = ds.scan();
    agg_scan
        .with_fragments(vec![frag2])
        .filter("id >= 10")?
        .aggregate(AggregateExpr::builder().count_star().build())?;
    let plan = agg_scan.plan_aggregate_splits(&Default::default()).await?;
    let agg_plan_packs = state
        .meta_get_paths
        .lock()
        .unwrap()
        .keys()
        .filter(|p| p.contains("/_meta/sst/"))
        .count();
    assert!(agg_plan_packs <= 1);
    let partials = futures::stream::iter(plan.splits().to_vec())
        .then(move |split| {
            let worker = agg_scan.clone();
            async move { worker.execute_aggregate_split(&split).await }
        })
        .try_flatten();
    let merged: Vec<_> = plan.merge(partials)?.try_collect().await?;
    assert_eq!(merged[0].column(0).as_primitive::<Int64Type>().value(0), 2);
    Ok(())
}

mod independent_histories {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;

    use super::{CountingFaultState, open_counted_dataset};
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int32Type;
    use arrow_array::{Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::builder::DatasetBuilder;
    use lance::dataset::scanner::{ColumnOrdering, SplitOptions};
    use lance::dataset::{NewColumnTransform, WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance::{Dataset, Error};
    use lance_index::scalar::BuiltinIndexType;
    use lance_index::scalar::ScalarIndexParams;
    use lance_index::{IndexCriteria, IndexType};
    use lance_table::format::{Fragment, IndexMetadata, LsmDomain};
    use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
    use rand::rngs::StdRng;
    use rand::seq::IndexedRandom;
    use rand::{Rng, SeedableRng};
    use roaring::RoaringBitmap;
    use uuid::Uuid;

    use super::{lsm_config_external, make_batch, write_dataset_with_mode_and_row_ids};

    const INDEX_NAME: &str = "id_zones";

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Op {
        Append(i32),
        DeleteOne(i32),
        AddScoreColumn,
        IndexBuildWide,
        IndexBuildSiblings,
        IndexReplaceSibling(usize),
        IndexRejectPartialReplace,
        IndexRejectDuplicateCreate,
        IndexRejectEmptyCommit,
        IndexRejectOverlappingSegments,
        IndexDrop,
        StagedAppendDeleteCommit { append_start: i32, delete_id: i32 },
        StagedAppendAbort(i32),
        StagedRejectInvalidParams(i32),
        ScanRejectUnsupported,
        CompactFrag,
        CompactIdx,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct RowModel {
        label: String,
        score: Option<i32>,
        fragment_id: u32,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct SemanticState {
        has_score: bool,
        rows: BTreeMap<i32, (String, Option<i32>)>,
        index_coverage: Vec<Vec<u32>>,
        has_scalar_index: bool,
    }

    #[derive(Clone, Debug)]
    struct Model {
        has_score: bool,
        rows: BTreeMap<i32, RowModel>,
        fragments: BTreeMap<u32, usize>,
        next_fragment_id: u32,
        index_segments: BTreeMap<Uuid, BTreeSet<u32>>,
    }

    impl Model {
        fn initial() -> Self {
            let mut rows = BTreeMap::new();
            for id in 0..8 {
                rows.insert(
                    id,
                    RowModel {
                        label: format!("row-{id}"),
                        score: None,
                        fragment_id: (id / 4) as u32,
                    },
                );
            }
            let fragments = BTreeMap::from([(0, 4), (1, 4)]);
            Self {
                has_score: false,
                rows,
                fragments,
                next_fragment_id: 2,
                index_segments: BTreeMap::new(),
            }
        }

        fn semantic(&self) -> SemanticState {
            let mut coverage: Vec<Vec<u32>> = self
                .index_segments
                .values()
                .map(|bm| bm.iter().copied().collect())
                .collect();
            coverage.sort();
            SemanticState {
                has_score: self.has_score,
                rows: self
                    .rows
                    .iter()
                    .map(|(id, r)| (*id, (r.label.clone(), r.score)))
                    .collect(),
                has_scalar_index: !self.index_segments.is_empty(),
                index_coverage: coverage,
            }
        }

        fn single_fragment_segments(&self) -> Vec<(Uuid, u32)> {
            let mut segs: Vec<(Uuid, u32)> = self
                .index_segments
                .iter()
                .filter_map(|(uuid, bm)| {
                    if bm.len() == 1 {
                        bm.first().copied().map(|frag| (*uuid, frag))
                    } else {
                        None
                    }
                })
                .collect();
            segs.sort_by_key(|(_, frag)| *frag);
            segs
        }

        fn wide_segment(&self) -> Option<(Uuid, Vec<u32>)> {
            self.index_segments
                .iter()
                .filter(|(_, bm)| bm.len() >= 2)
                .map(|(uuid, bm)| (*uuid, bm.iter().copied().collect::<Vec<_>>()))
                .min_by_key(|(_, bm)| bm.clone())
        }

        fn precondition_ok(&self, op: Op) -> bool {
            match op {
                Op::Append(start) => (start..start + 4).all(|id| !self.rows.contains_key(&id)),
                Op::DeleteOne(id) => self.rows.get(&id).is_some_and(|row| {
                    self.fragments
                        .get(&row.fragment_id)
                        .is_some_and(|count| *count >= 2)
                }),
                Op::AddScoreColumn => !self.has_score,
                Op::IndexBuildWide | Op::IndexBuildSiblings => !self.fragments.is_empty(),
                Op::IndexReplaceSibling(_) => self.single_fragment_segments().len() >= 2,
                Op::IndexRejectPartialReplace => self.wide_segment().is_some(),
                Op::IndexRejectDuplicateCreate | Op::IndexDrop => !self.index_segments.is_empty(),
                Op::IndexRejectEmptyCommit => true,
                Op::IndexRejectOverlappingSegments => !self.fragments.is_empty(),
                Op::StagedAppendDeleteCommit {
                    append_start,
                    delete_id,
                } => {
                    (append_start..append_start + 4).all(|id| !self.rows.contains_key(&id))
                        && (self.rows.get(&delete_id).is_some_and(|row| {
                            self.fragments
                                .get(&row.fragment_id)
                                .is_some_and(|count| *count >= 2)
                        }) || (append_start..append_start + 4).contains(&delete_id))
                }
                Op::StagedAppendAbort(start) | Op::StagedRejectInvalidParams(start) => {
                    (start..start + 4).all(|id| !self.rows.contains_key(&id))
                }
                Op::ScanRejectUnsupported | Op::CompactFrag | Op::CompactIdx => true,
            }
        }

        fn apply_append(&mut self, start: i32) {
            let frag_id = self.next_fragment_id;
            self.next_fragment_id += 1;
            for id in start..start + 4 {
                self.rows.insert(
                    id,
                    RowModel {
                        label: format!("row-{id}"),
                        score: self.has_score.then_some(id * 10),
                        fragment_id: frag_id,
                    },
                );
            }
            self.fragments.insert(frag_id, 4);
        }

        fn apply_delete_one(&mut self, id: i32) {
            if let Some(removed) = self.rows.remove(&id)
                && let Some(count) = self.fragments.get_mut(&removed.fragment_id)
            {
                *count -= 1;
                if *count == 0 {
                    self.fragments.remove(&removed.fragment_id);
                }
            }
        }

        fn apply_score_column(&mut self) {
            self.has_score = true;
            for (id, row) in &mut self.rows {
                row.score = Some(*id * 10);
            }
        }

        fn expected_rows_map(&self) -> BTreeMap<i32, (String, Option<i32>)> {
            self.rows
                .iter()
                .map(|(id, r)| (*id, (r.label.clone(), r.score)))
                .collect()
        }
    }

    fn preconditions_hold(ops: &[Op]) -> bool {
        let mut model = Model::initial();
        for &op in ops {
            if !model.precondition_ok(op) {
                return false;
            }
            match op {
                Op::Append(start) => model.apply_append(start),
                Op::DeleteOne(id) => model.apply_delete_one(id),
                Op::AddScoreColumn => model.apply_score_column(),
                Op::IndexBuildWide => {
                    let all: BTreeSet<u32> = model.fragments.keys().copied().collect();
                    model.index_segments.clear();
                    model.index_segments.insert(Uuid::new_v4(), all);
                }
                Op::IndexBuildSiblings => {
                    let frags: Vec<u32> = model.fragments.keys().copied().collect();
                    model.index_segments.clear();
                    for f in frags {
                        model
                            .index_segments
                            .insert(Uuid::new_v4(), BTreeSet::from([f]));
                    }
                }
                Op::IndexReplaceSibling(idx) => {
                    let singles = model.single_fragment_segments();
                    let (old_uuid, frag) = singles[idx % singles.len()];
                    model.index_segments.remove(&old_uuid);
                    model
                        .index_segments
                        .insert(Uuid::new_v4(), BTreeSet::from([frag]));
                }
                Op::IndexDrop => model.index_segments.clear(),
                Op::StagedAppendDeleteCommit {
                    append_start,
                    delete_id,
                } => {
                    model.apply_append(append_start);
                    model.apply_delete_one(delete_id);
                }
                Op::IndexRejectPartialReplace
                | Op::IndexRejectDuplicateCreate
                | Op::IndexRejectEmptyCommit
                | Op::IndexRejectOverlappingSegments
                | Op::StagedAppendAbort(_)
                | Op::StagedRejectInvalidParams(_)
                | Op::ScanRejectUnsupported
                | Op::CompactFrag
                | Op::CompactIdx => {}
            }
        }
        true
    }

    #[derive(Clone, Debug)]
    struct Mismatch {
        root: &'static str,
        step_index: usize,
        op: Option<Op>,
        check: &'static str,
        version: u64,
        detail: String,
    }

    struct RootRunner {
        mode: &'static str,
        uri: String,
        ds: Dataset,
        model: Model,
        snapshots: Vec<(u64, Model)>,
    }

    fn make_batch_for_schema(start: i32, count: i32, ds: &Dataset, has_score: bool) -> RecordBatch {
        if !has_score {
            return make_batch(start, count);
        }
        let ids: Vec<i32> = (start..start + count).collect();
        let labels: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
        let scores: Vec<i32> = ids.iter().map(|i| i * 10).collect();
        let score_nullable = ds
            .schema()
            .field("score")
            .expect("score field must exist")
            .nullable;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("label", DataType::Utf8, false),
            Field::new("score", DataType::Int32, score_nullable),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(StringArray::from(labels)),
                Arc::new(Int32Array::from(scores)),
            ],
        )
        .unwrap()
    }

    fn decode_rows(
        batches: &[RecordBatch],
        has_score: bool,
    ) -> Result<BTreeMap<i32, (String, Option<i32>)>, String> {
        let mut out = BTreeMap::new();
        for batch in batches {
            let ids = batch["id"].as_primitive::<Int32Type>();
            let labels = batch["label"].as_string::<i32>();
            let scores = has_score.then(|| batch["score"].as_primitive::<Int32Type>());
            for i in 0..batch.num_rows() {
                let id = ids.value(i);
                let label = labels.value(i).to_string();
                let score = scores.map(|col| (!col.is_null(i)).then(|| col.value(i)));
                let score = score.flatten();
                if let Some(prev) = out.insert(id, (label.clone(), score)) {
                    return Err(format!(
                        "duplicate id {id}: prev={prev:?} new=({label:?}, {score:?})"
                    ));
                }
            }
        }
        Ok(out)
    }

    fn validate_schema(ds: &Dataset, has_score: bool) -> Result<(), String> {
        let expected: Vec<(&str, DataType)> = if has_score {
            vec![
                ("id", DataType::Int32),
                ("label", DataType::Utf8),
                ("score", DataType::Int32),
            ]
        } else {
            vec![("id", DataType::Int32), ("label", DataType::Utf8)]
        };
        let actual: Vec<(&str, DataType)> = ds
            .schema()
            .fields
            .iter()
            .map(|f| (f.name.as_str(), f.data_type()))
            .collect();
        if actual != expected {
            return Err(format!(
                "schema mismatch: expected={expected:?} actual={actual:?}"
            ));
        }
        Ok(())
    }

    async fn scan_rows_and_workers(
        uri: &str,
        version: u64,
        has_score: bool,
        filter: Option<&str>,
    ) -> Result<
        (
            BTreeMap<i32, (String, Option<i32>)>,
            BTreeMap<i32, (String, Option<i32>)>,
        ),
        String,
    > {
        let proj: Vec<&str> = if has_score {
            vec!["id", "label", "score"]
        } else {
            vec!["id", "label"]
        };
        let pinned = DatasetBuilder::from_uri(uri)
            .with_version(version)
            .load()
            .await
            .map_err(|e| format!("cold reopen v{version} failed: {e}"))?;

        let mut ordinary = pinned.scan();
        ordinary
            .project(&proj)
            .map_err(|e| format!("project failed: {e}"))?;
        if let Some(f) = filter {
            ordinary
                .filter(f)
                .map_err(|e| format!("filter {f} failed: {e}"))?;
        }
        let ordinary_batch = ordinary
            .try_into_batch()
            .await
            .map_err(|e| format!("ordinary scan failed: {e}"))?;
        let ordinary_rows = decode_rows(&[ordinary_batch], has_score)?;

        let mut planner = pinned.scan();
        planner
            .project(&proj)
            .map_err(|e| format!("planner project failed: {e}"))?;
        if let Some(f) = filter {
            planner
                .filter(f)
                .map_err(|e| format!("planner filter {f} failed: {e}"))?;
        }
        let splits = planner
            .plan_splits(&SplitOptions {
                max_rows: Some(3),
                max_bytes: None,
            })
            .await
            .map_err(|e| format!("plan_splits failed: {e}"))?;

        let mut worker_rows = BTreeMap::new();
        for split in &splits {
            let split_sum: u64 = split.iter().map(|s| s.row_count).sum();
            if split_sum > 3 {
                return Err(format!("split row_count {split_sum} exceeds max_rows=3"));
            }
            let worker_ds = DatasetBuilder::from_uri(uri)
                .with_version(version)
                .load()
                .await
                .map_err(|e| format!("worker reopen v{version} failed: {e}"))?;
            let mut worker = worker_ds.scan();
            worker
                .project(&proj)
                .map_err(|e| format!("worker project failed: {e}"))?;
            if let Some(f) = filter {
                worker
                    .filter(f)
                    .map_err(|e| format!("worker filter {f} failed: {e}"))?;
            }
            worker
                .with_fragment_slices(split)
                .await
                .map_err(|e| format!("with_fragment_slices failed: {e}"))?;
            let batch = worker
                .try_into_batch()
                .await
                .map_err(|e| format!("worker scan failed: {e}"))?;
            let part = decode_rows(&[batch], has_score)?;
            for (id, val) in part {
                if let Some(prev) = worker_rows.insert(id, val.clone()) {
                    return Err(format!(
                        "worker multiset duplicate id {id}: prev={prev:?} new={val:?} split={split:?}"
                    ));
                }
            }
        }
        Ok((ordinary_rows, worker_rows))
    }

    async fn validate_indices(ds: &Dataset, model: &Model, label: &str) -> Result<(), String> {
        let all = ds
            .load_indices()
            .await
            .map_err(|e| format!("{label}: load_indices failed: {e}"))?;
        let by_name = ds
            .load_indices_by_name(INDEX_NAME)
            .await
            .map_err(|e| format!("{label}: load_indices_by_name failed: {e}"))?;
        let actual_all_uuids: BTreeSet<Uuid> = all.iter().map(|i| i.uuid).collect();
        let actual_map: BTreeMap<Uuid, BTreeSet<u32>> = by_name
            .iter()
            .map(|idx| {
                let bm = idx
                    .fragment_bitmap
                    .as_ref()
                    .map(|b| b.iter().collect())
                    .unwrap_or_default();
                (idx.uuid, bm)
            })
            .collect();
        if actual_map != model.index_segments {
            return Err(format!(
                "{label}: index segments mismatch: expected={:?} actual={actual_map:?}",
                model.index_segments
            ));
        }
        if actual_all_uuids
            != model
                .index_segments
                .keys()
                .copied()
                .collect::<BTreeSet<_>>()
        {
            return Err(format!(
                "{label}: load_indices UUID set mismatch: expected={:?} actual={actual_all_uuids:?}",
                model.index_segments.keys().collect::<Vec<_>>()
            ));
        }
        let scalar = ds
            .load_scalar_index(IndexCriteria::default().for_column("id"))
            .await
            .map_err(|e| format!("{label}: load_scalar_index failed: {e}"))?;
        if model.index_segments.is_empty() {
            if let Some(found) = scalar {
                return Err(format!(
                    "{label}: expected no scalar index on id, got {}",
                    found.uuid
                ));
            }
        } else {
            let Some(found) = scalar else {
                return Err(format!(
                    "{label}: expected scalar index on id covering {:?}, got None",
                    model.index_segments
                ));
            };
            if !model.index_segments.contains_key(&found.uuid) {
                return Err(format!(
                    "{label}: load_scalar_index returned unexpected uuid {}",
                    found.uuid
                ));
            }
        }
        Ok(())
    }

    async fn validate_snapshot(
        uri: &str,
        mode: &'static str,
        live_ds: Option<&Dataset>,
        version: u64,
        model: &Model,
        step_index: usize,
        op: Option<Op>,
    ) -> Result<(), Mismatch> {
        let mk = |check, detail| Mismatch {
            root: mode,
            step_index,
            op,
            check,
            version,
            detail,
        };
        if let Some(ds) = live_ds {
            if let Err(detail) = validate_schema(ds, model.has_score) {
                return Err(mk("live schema", detail));
            }
            if let Err(detail) = validate_indices(ds, model, "live").await {
                return Err(mk("live index coverage", detail));
            }
        }
        let cold = DatasetBuilder::from_uri(uri)
            .with_version(version)
            .load()
            .await
            .map_err(|e| mk("cold reopen", format!("load v{version} failed: {e}")))?;
        if let Err(detail) = validate_schema(&cold, model.has_score) {
            return Err(mk("cold schema", detail));
        }
        if let Err(detail) = validate_indices(&cold, model, "cold").await {
            return Err(mk("cold index coverage", detail));
        }

        let expected_rows = model.expected_rows_map();
        let (ordinary, workers) = scan_rows_and_workers(uri, version, model.has_score, None)
            .await
            .map_err(|d| mk("row scan", d))?;
        if ordinary != expected_rows {
            return Err(mk(
                "ordinary rows",
                format!("expected={expected_rows:?} actual={ordinary:?}"),
            ));
        }
        if workers != expected_rows {
            return Err(mk(
                "worker split union",
                format!("expected={expected_rows:?} actual={workers:?}"),
            ));
        }

        let expected_filtered: BTreeMap<i32, (String, Option<i32>)> = expected_rows
            .into_iter()
            .filter(|(id, _)| *id >= 4)
            .collect();
        let (ord_f, work_f) = scan_rows_and_workers(uri, version, model.has_score, Some("id >= 4"))
            .await
            .map_err(|d| mk("filtered scan", d))?;
        if ord_f != expected_filtered {
            return Err(mk(
                "filtered ordinary rows",
                format!("expected={expected_filtered:?} actual={ord_f:?}"),
            ));
        }
        if work_f != expected_filtered {
            return Err(mk(
                "filtered worker split union",
                format!("expected={expected_filtered:?} actual={work_f:?}"),
            ));
        }
        Ok(())
    }

    async fn apply_op(root: &mut RootRunner, step_index: usize, op: Op) -> Result<(), Mismatch> {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let mode = root.mode;
        let version_before = root.ds.version().version;
        let mk = |check, detail| Mismatch {
            root: mode,
            step_index,
            op: Some(op),
            check,
            version: version_before,
            detail,
        };

        match op {
            Op::Append(start) => {
                let batch = make_batch_for_schema(start, 4, &root.ds, root.model.has_score);
                let schema = batch.schema();
                root.ds
                    .append(RecordBatchIterator::new(vec![Ok(batch)], schema), None)
                    .await
                    .map_err(|e| mk("append failed", e.to_string()))?;
                root.model.apply_append(start);
            }
            Op::DeleteOne(id) => {
                root.ds
                    .delete(&format!("id = {id}"))
                    .await
                    .map_err(|e| mk("delete failed", e.to_string()))?;
                root.model.apply_delete_one(id);
            }
            Op::AddScoreColumn => {
                root.ds
                    .add_columns(
                        NewColumnTransform::SqlExpressions(vec![(
                            "score".to_string(),
                            "CAST(id * 10 AS INT)".to_string(),
                        )]),
                        None,
                        None,
                    )
                    .await
                    .map_err(|e| mk("add_columns failed", e.to_string()))?;
                root.model.apply_score_column();
            }
            Op::IndexBuildWide => {
                let frags: Vec<u32> = root.model.fragments.keys().copied().collect();
                let replace = !root.model.index_segments.is_empty();
                let seg = root
                    .ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(INDEX_NAME.to_string())
                    .replace(replace)
                    .fragments(frags.clone())
                    .execute_uncommitted()
                    .await
                    .map_err(|e| mk("build wide segment failed", e.to_string()))?;
                let seg_uuid = seg.uuid;
                root.ds
                    .commit_existing_index_segments(INDEX_NAME, "id", vec![seg])
                    .await
                    .map_err(|e| mk("commit wide segment failed", e.to_string()))?;
                root.model.index_segments.clear();
                root.model
                    .index_segments
                    .insert(seg_uuid, frags.into_iter().collect());
            }
            Op::IndexBuildSiblings => {
                let frags: Vec<u32> = root.model.fragments.keys().copied().collect();
                let replace = !root.model.index_segments.is_empty();
                let mut segs = Vec::with_capacity(frags.len());
                let mut expected_segs = BTreeMap::new();
                for frag in frags {
                    let seg = root
                        .ds
                        .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                        .name(INDEX_NAME.to_string())
                        .replace(replace)
                        .fragments(vec![frag])
                        .execute_uncommitted()
                        .await
                        .map_err(|e| mk("build sibling segment failed", e.to_string()))?;
                    expected_segs.insert(seg.uuid, BTreeSet::from([frag]));
                    segs.push(seg);
                }
                root.ds
                    .commit_existing_index_segments(INDEX_NAME, "id", segs)
                    .await
                    .map_err(|e| mk("commit sibling segments failed", e.to_string()))?;
                root.model.index_segments = expected_segs;
            }
            Op::IndexReplaceSibling(idx) => {
                let singles = root.model.single_fragment_segments();
                let (old_uuid, frag) = singles[idx % singles.len()];
                let replacement = root
                    .ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(INDEX_NAME.to_string())
                    .replace(true)
                    .fragments(vec![frag])
                    .execute_uncommitted()
                    .await
                    .map_err(|e| mk("build sibling replacement failed", e.to_string()))?;
                let new_uuid = replacement.uuid;
                root.ds
                    .commit_existing_index_segments(INDEX_NAME, "id", vec![replacement])
                    .await
                    .map_err(|e| mk("commit sibling replacement failed", e.to_string()))?;
                root.model.index_segments.remove(&old_uuid);
                root.model
                    .index_segments
                    .insert(new_uuid, BTreeSet::from([frag]));
            }
            Op::IndexRejectPartialReplace => {
                let (_, wide_frags) = root
                    .model
                    .wide_segment()
                    .expect("precondition requires wide segment");
                let replacement = root
                    .ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(INDEX_NAME.to_string())
                    .replace(true)
                    .fragments(vec![wide_frags[0]])
                    .execute_uncommitted()
                    .await
                    .map_err(|e| mk("build partial replacement failed", e.to_string()))?;
                let res = root
                    .ds
                    .commit_existing_index_segments(INDEX_NAME, "id", vec![replacement])
                    .await;
                match res {
                    Ok(()) => {
                        let new_v = root.ds.version().version;
                        let persisted = root
                            .ds
                            .load_indices_by_name(INDEX_NAME)
                            .await
                            .unwrap_or_default();
                        return Err(mk(
                            "expected rejection: partial replace",
                            format!(
                                "accepted partial replacement of {wide_frags:?} with [{}], v{version_before}->v{new_v}, persisted={persisted:?}",
                                wide_frags[0]
                            ),
                        ));
                    }
                    Err(err) => {
                        if !matches!(err, Error::InvalidInput { .. })
                            || !err.to_string().contains("would orphan fragments")
                        {
                            return Err(mk(
                                "wrong rejection error: partial replace",
                                format!("{err:?}"),
                            ));
                        }
                    }
                }
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "rejected write changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::IndexRejectDuplicateCreate => {
                let res = root
                    .ds
                    .create_index(
                        &["id"],
                        IndexType::ZoneMap,
                        Some(INDEX_NAME.to_string()),
                        &params,
                        false,
                    )
                    .await;
                match res {
                    Ok(meta) => {
                        return Err(mk(
                            "expected rejection: duplicate create_index",
                            format!("succeeded with {meta:?}"),
                        ));
                    }
                    Err(err) => {
                        if !matches!(err, Error::Index { .. })
                            || !err.to_string().contains("already exists")
                        {
                            return Err(mk(
                                "wrong rejection error: duplicate create_index",
                                format!("{err:?}"),
                            ));
                        }
                    }
                }
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "rejected write changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::IndexRejectEmptyCommit => {
                let res = root
                    .ds
                    .commit_existing_index_segments(INDEX_NAME, "id", Vec::<IndexMetadata>::new())
                    .await;
                match res {
                    Ok(()) => {
                        return Err(mk(
                            "expected rejection: empty index commit",
                            "empty segment commit succeeded".to_string(),
                        ));
                    }
                    Err(err) => {
                        if !matches!(err, Error::InvalidInput { .. })
                            || !err
                                .to_string()
                                .contains("at least one index segment is required")
                        {
                            return Err(mk(
                                "wrong rejection error: empty index commit",
                                format!("{err:?}"),
                            ));
                        }
                    }
                }
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "rejected write changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::IndexRejectOverlappingSegments => {
                let f0 = *root.model.fragments.keys().next().unwrap();
                let overlap_name = "overlap_zones";
                let s1 = root
                    .ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(overlap_name.to_string())
                    .fragments(vec![f0])
                    .execute_uncommitted()
                    .await
                    .map_err(|e| mk("build overlapping seg 1 failed", e.to_string()))?;
                let s2 = root
                    .ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(overlap_name.to_string())
                    .fragments(vec![f0])
                    .execute_uncommitted()
                    .await
                    .map_err(|e| mk("build overlapping seg 2 failed", e.to_string()))?;
                let res = root
                    .ds
                    .commit_existing_index_segments(overlap_name, "id", vec![s1, s2])
                    .await;
                match res {
                    Ok(()) => {
                        return Err(mk(
                            "expected rejection: overlapping index segments",
                            format!("accepted two segments covering fragment {f0}"),
                        ));
                    }
                    Err(err) => {
                        if !matches!(err, Error::InvalidInput { .. })
                            || !err
                                .to_string()
                                .contains("overlapping fragment coverage in segment set")
                        {
                            return Err(mk(
                                "wrong rejection error: overlapping index segments",
                                format!("{err:?}"),
                            ));
                        }
                    }
                }
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "rejected write changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::IndexDrop => {
                root.ds
                    .drop_index(INDEX_NAME)
                    .await
                    .map_err(|e| mk("drop_index failed", e.to_string()))?;
                root.model.index_segments.clear();
            }
            Op::StagedAppendDeleteCommit {
                append_start,
                delete_id,
            } => {
                let batch = make_batch_for_schema(append_start, 4, &root.ds, root.model.has_score);
                let mut tx = root
                    .ds
                    .begin_experimental_transaction()
                    .await
                    .map_err(|e| mk("begin staged tx failed", e.to_string()))?;
                tx.append(vec![batch])
                    .await
                    .map_err(|e| mk("staged append failed", e.to_string()))?;
                tx.delete(format!("id = {delete_id}"))
                    .await
                    .map_err(|e| mk("staged delete failed", e.to_string()))?;
                let mut staged_model = root.model.clone();
                staged_model.apply_append(append_start);
                staged_model.apply_delete_one(delete_id);
                let staged_batch = tx
                    .scan()
                    .map_err(|e| mk("staged scan failed", e.to_string()))?
                    .try_into_batch()
                    .await
                    .map_err(|e| mk("staged scan execute failed", e.to_string()))?;
                let staged_rows = decode_rows(&[staged_batch], staged_model.has_score)
                    .map_err(|d| mk("staged decode failed", d))?;
                if staged_rows != staged_model.expected_rows_map() {
                    return Err(mk(
                        "staged view rows mismatch",
                        format!(
                            "expected={:?} actual={staged_rows:?}",
                            staged_model.expected_rows_map()
                        ),
                    ));
                }
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "uncommitted staged tx changed base version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
                let committed = tx
                    .commit()
                    .await
                    .map_err(|e| mk("staged commit failed", e.to_string()))?;
                root.ds = committed;
                root.model = staged_model;
            }
            Op::StagedAppendAbort(start) => {
                let batch = make_batch_for_schema(start, 4, &root.ds, root.model.has_score);
                let mut tx = root
                    .ds
                    .begin_experimental_transaction()
                    .await
                    .map_err(|e| mk("begin staged abort tx failed", e.to_string()))?;
                tx.append(vec![batch])
                    .await
                    .map_err(|e| mk("staged abort append failed", e.to_string()))?;
                let mut staged_model = root.model.clone();
                staged_model.apply_append(start);
                let staged_batch = tx
                    .scan()
                    .map_err(|e| mk("staged abort scan failed", e.to_string()))?
                    .try_into_batch()
                    .await
                    .map_err(|e| mk("staged abort scan execute failed", e.to_string()))?;
                let staged_rows = decode_rows(&[staged_batch], staged_model.has_score)
                    .map_err(|d| mk("staged abort decode failed", d))?;
                if staged_rows != staged_model.expected_rows_map() {
                    return Err(mk(
                        "staged abort view mismatch",
                        format!(
                            "expected={:?} actual={staged_rows:?}",
                            staged_model.expected_rows_map()
                        ),
                    ));
                }
                tx.abort();
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "aborted staged tx changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::StagedRejectInvalidParams(start) => {
                let batch = make_batch_for_schema(start, 4, &root.ds, root.model.has_score);
                let mut tx = root
                    .ds
                    .begin_experimental_transaction()
                    .await
                    .map_err(|e| mk("begin invalid params tx failed", e.to_string()))?;
                let err = match tx
                    .append_with_params(
                        vec![batch],
                        &WriteParams {
                            mode: WriteMode::Create,
                            ..Default::default()
                        },
                    )
                    .await
                {
                    Ok(()) => {
                        return Err(mk(
                            "expected rejection: staged invalid mode",
                            "accepted WriteMode::Create".to_string(),
                        ));
                    }
                    Err(e) => e,
                };
                if !matches!(err, Error::InvalidInput { .. })
                    || !err
                        .to_string()
                        .contains("Staged append requires mode Append")
                {
                    return Err(mk(
                        "wrong rejection error: staged invalid mode",
                        format!("{err:?}"),
                    ));
                }
                let staged_batch = tx
                    .scan()
                    .map_err(|e| mk("staged scan after reject failed", e.to_string()))?
                    .try_into_batch()
                    .await
                    .map_err(|e| mk("staged execute after reject failed", e.to_string()))?;
                let staged_rows = decode_rows(&[staged_batch], root.model.has_score)
                    .map_err(|d| mk("staged decode after reject failed", d))?;
                if staged_rows != root.model.expected_rows_map() {
                    return Err(mk(
                        "rejected staged append mutated staged view",
                        format!(
                            "expected={:?} actual={staged_rows:?}",
                            root.model.expected_rows_map()
                        ),
                    ));
                }
                tx.abort();
                if root.ds.version().version != version_before {
                    return Err(mk(
                        "rejected staged write changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::ScanRejectUnsupported => {
                let mut limited = root.ds.scan();
                limited.limit(Some(2), None).unwrap();
                match limited.plan_splits(&Default::default()).await {
                    Ok(_) => {
                        return Err(mk(
                            "expected rejection: plan_splits limit",
                            "accepted limit".to_string(),
                        ));
                    }
                    Err(err)
                        if !matches!(err, Error::NotSupported { .. })
                            || !err
                                .to_string()
                                .contains("cannot plan splits of a scan that sets limit") =>
                    {
                        return Err(mk(
                            "wrong rejection error: plan_splits limit",
                            format!("{err:?}"),
                        ));
                    }
                    Err(_) => {}
                }

                let mut ordered = root.ds.scan();
                ordered
                    .order_by(Some(vec![ColumnOrdering::asc_nulls_first("id".into())]))
                    .unwrap();
                match ordered.plan_splits(&Default::default()).await {
                    Ok(_) => {
                        return Err(mk(
                            "expected rejection: plan_splits order_by",
                            "accepted order_by".to_string(),
                        ));
                    }
                    Err(err)
                        if !matches!(err, Error::NotSupported { .. })
                            || !err
                                .to_string()
                                .contains("cannot plan splits of a scan that sets order_by") =>
                    {
                        return Err(mk(
                            "wrong rejection error: plan_splits order_by",
                            format!("{err:?}"),
                        ));
                    }
                    Err(_) => {}
                }

                let f0 = *root.model.fragments.keys().next().unwrap();
                let frags = root
                    .ds
                    .resolve_file_fragments()
                    .await
                    .map_err(|e| mk("resolve_file_fragments failed", e.to_string()))?;
                let first_meta = frags
                    .iter()
                    .find(|f| f.id() == f0 as usize)
                    .unwrap()
                    .metadata()
                    .clone();
                let mut dup = root.ds.scan();
                dup.with_fragments(vec![first_meta.clone(), first_meta]);
                match dup.plan_splits(&Default::default()).await {
                    Ok(_) => {
                        return Err(mk(
                            "expected rejection: plan_splits duplicate fragment",
                            "accepted duplicate fragment".to_string(),
                        ));
                    }
                    Err(err)
                        if !matches!(err, Error::InvalidInput { .. })
                            || !err.to_string().contains("more than once") =>
                    {
                        return Err(mk(
                            "wrong rejection error: plan_splits duplicate fragment",
                            format!("{err:?}"),
                        ));
                    }
                    Err(_) => {}
                }

                let mut missing = root.ds.scan();
                missing.with_fragments(vec![Fragment::new(99)]);
                match missing.plan_splits(&Default::default()).await {
                    Ok(_) => {
                        return Err(mk(
                            "expected rejection: plan_splits missing fragment",
                            "accepted missing fragment 99".to_string(),
                        ));
                    }
                    Err(err)
                        if !matches!(err, Error::InvalidInput { .. })
                            || !err.to_string().contains("which is not in version") =>
                    {
                        return Err(mk(
                            "wrong rejection error: plan_splits missing fragment",
                            format!("{err:?}"),
                        ));
                    }
                    Err(_) => {}
                }

                if root.ds.version().version != version_before {
                    return Err(mk(
                        "rejected scan changed version",
                        format!("v{version_before} -> v{}", root.ds.version().version),
                    ));
                }
            }
            Op::CompactFrag if root.mode == "external" => {
                root.ds
                    .compact_metadata(
                        LsmDomain::Frag,
                        Some(LsmConfig {
                            compaction_policy: CompactionPolicy::FullDrain,
                            ..lsm_config_external()
                        }),
                    )
                    .await
                    .map_err(|e| mk("compact_metadata Frag failed", e.to_string()))?;
            }
            Op::CompactIdx if root.mode == "external" => {
                root.ds
                    .compact_metadata(
                        LsmDomain::Idx,
                        Some(LsmConfig {
                            compaction_policy: CompactionPolicy::FullDrain,
                            ..lsm_config_external()
                        }),
                    )
                    .await
                    .map_err(|e| mk("compact_metadata Idx failed", e.to_string()))?;
            }
            Op::CompactFrag | Op::CompactIdx => {}
        }

        let current_version = root.ds.version().version;
        validate_snapshot(
            &root.uri,
            root.mode,
            Some(&root.ds),
            current_version,
            &root.model,
            step_index,
            Some(op),
        )
        .await?;
        if root.snapshots.last().map(|(v, _)| *v) != Some(current_version) {
            root.snapshots.push((current_version, root.model.clone()));
        }
        Ok(())
    }

    #[derive(Debug)]
    struct ReplayReport {
        ops_reached: usize,
        flat_versions: Vec<u64>,
        external_versions: Vec<u64>,
        versions_replayed: Vec<(&'static str, u64)>,
        mismatch: Option<Mismatch>,
    }

    async fn replay_pair(ops: &[Op]) -> ReplayReport {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat");
        let ext_uri = format!("{tmp}/external");
        let flat_ds = write_dataset_with_mode_and_row_ids(
            &flat_uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            "flat",
            false,
        )
        .await;
        let ext_ds = write_dataset_with_mode_and_row_ids(
            &ext_uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            "external",
            false,
        )
        .await;
        let flat_v0 = flat_ds.version().version;
        let ext_v0 = ext_ds.version().version;
        let mut flat = RootRunner {
            mode: "flat",
            uri: flat_uri,
            ds: flat_ds,
            model: Model::initial(),
            snapshots: vec![(flat_v0, Model::initial())],
        };
        let mut ext = RootRunner {
            mode: "external",
            uri: ext_uri,
            ds: ext_ds,
            model: Model::initial(),
            snapshots: vec![(ext_v0, Model::initial())],
        };
        let finish = |flat: &RootRunner,
                      ext: &RootRunner,
                      ops_reached: usize,
                      versions_replayed: Vec<(&'static str, u64)>,
                      mismatch: Option<Mismatch>| ReplayReport {
            ops_reached,
            flat_versions: flat.snapshots.iter().map(|(v, _)| *v).collect(),
            external_versions: ext.snapshots.iter().map(|(v, _)| *v).collect(),
            versions_replayed,
            mismatch,
        };

        for root in [&flat, &ext] {
            if let Err(m) = validate_snapshot(
                &root.uri,
                root.mode,
                Some(&root.ds),
                root.ds.version().version,
                &root.model,
                0,
                None,
            )
            .await
            {
                return finish(&flat, &ext, 0, Vec::new(), Some(m));
            }
        }
        if flat.model.semantic() != ext.model.semantic() {
            return finish(
                &flat,
                &ext,
                0,
                Vec::new(),
                Some(Mismatch {
                    root: "flat vs external",
                    step_index: 0,
                    op: None,
                    check: "initial cross-root semantic parity",
                    version: flat_v0,
                    detail: format!("{:?} vs {:?}", flat.model.semantic(), ext.model.semantic()),
                }),
            );
        }

        for (i, &op) in ops.iter().enumerate() {
            if let Err(m) = Box::pin(apply_op(&mut flat, i + 1, op)).await {
                return finish(&flat, &ext, i, Vec::new(), Some(m));
            }
            if let Err(m) = Box::pin(apply_op(&mut ext, i + 1, op)).await {
                return finish(&flat, &ext, i, Vec::new(), Some(m));
            }
            if flat.model.semantic() != ext.model.semantic() {
                return finish(
                    &flat,
                    &ext,
                    i,
                    Vec::new(),
                    Some(Mismatch {
                        root: "flat vs external",
                        step_index: i + 1,
                        op: Some(op),
                        check: "cross-root semantic parity",
                        version: ext.ds.version().version,
                        detail: format!(
                            "flat={:?} external={:?}",
                            flat.model.semantic(),
                            ext.model.semantic()
                        ),
                    }),
                );
            }
        }

        let mut versions_replayed = Vec::new();
        for root in [&flat, &ext] {
            for (version, model) in root.snapshots.iter().rev() {
                versions_replayed.push((root.mode, *version));
                if let Err(m) =
                    validate_snapshot(&root.uri, root.mode, None, *version, model, ops.len(), None)
                        .await
                {
                    return finish(&flat, &ext, ops.len(), versions_replayed, Some(m));
                }
            }
        }
        finish(&flat, &ext, ops.len(), versions_replayed, None)
    }

    async fn shrink_trace(original: &[Op], initial: Mismatch) -> (Vec<Op>, Mismatch) {
        let mut current = original.to_vec();
        let mut failure = initial;
        let mut idx = 0;
        while idx < current.len() {
            let mut candidate = current.clone();
            candidate.remove(idx);
            if preconditions_hold(&candidate)
                && let Some(other) = Box::pin(replay_pair(&candidate)).await.mismatch
                && other.check == failure.check
                && other.root == failure.root
            {
                current = candidate;
                failure = other;
                idx = 0;
                continue;
            }
            idx += 1;
        }
        (current, failure)
    }

    async fn run_and_assert(seed: u64, trace: Vec<Op>) {
        assert!(
            preconditions_hold(&trace),
            "seed={seed} generated invalid trace: {trace:?}"
        );
        let report = Box::pin(replay_pair(&trace)).await;
        if let Some(original_failure) = report.mismatch {
            let (shrunk, shrunk_failure) =
                Box::pin(shrink_trace(&trace, original_failure.clone())).await;
            panic!(
                "seed={seed} ops_reached={}/{} flat_versions={:?} external_versions={:?} versions_replayed={:?} \
                 first_failure=(root={} check={} step={} op={:?} version={} detail={}) \
                 shrunk_failure=(root={} check={} step={} op={:?} version={} detail={}) \
                 original={trace:?} shrunk={shrunk:?}",
                report.ops_reached,
                trace.len(),
                report.flat_versions,
                report.external_versions,
                report.versions_replayed,
                original_failure.root,
                original_failure.check,
                original_failure.step_index,
                original_failure.op,
                original_failure.version,
                original_failure.detail,
                shrunk_failure.root,
                shrunk_failure.check,
                shrunk_failure.step_index,
                shrunk_failure.op,
                shrunk_failure.version,
                shrunk_failure.detail
            );
        }
        assert_eq!(report.ops_reached, trace.len());
        assert_eq!(
            report.versions_replayed.len(),
            report.flat_versions.len() + report.external_versions.len(),
            "seed={seed} did not replay all saved versions"
        );
    }

    fn structured_trace(seed: u64) -> Vec<Op> {
        match seed {
            101 => vec![
                Op::IndexBuildWide,
                Op::IndexRejectPartialReplace,
                Op::Append(8),
                Op::StagedAppendDeleteCommit {
                    append_start: 12,
                    delete_id: 1,
                },
                Op::AddScoreColumn,
                Op::CompactFrag,
                Op::CompactIdx,
                Op::StagedAppendAbort(16),
                Op::IndexDrop,
                Op::IndexBuildSiblings,
                Op::IndexReplaceSibling(0),
            ],
            202 => vec![
                Op::AddScoreColumn,
                Op::IndexBuildSiblings,
                Op::IndexReplaceSibling(1),
                Op::StagedAppendDeleteCommit {
                    append_start: 8,
                    delete_id: 9,
                },
                Op::CompactIdx,
                Op::IndexRejectDuplicateCreate,
                Op::IndexRejectEmptyCommit,
                Op::IndexRejectOverlappingSegments,
                Op::StagedRejectInvalidParams(12),
                Op::CompactFrag,
                Op::IndexDrop,
            ],
            303 => vec![
                Op::StagedAppendDeleteCommit {
                    append_start: 8,
                    delete_id: 2,
                },
                Op::CompactFrag,
                Op::IndexBuildWide,
                Op::IndexRejectPartialReplace,
                Op::AddScoreColumn,
                Op::CompactIdx,
                Op::ScanRejectUnsupported,
                Op::Append(12),
                Op::StagedAppendAbort(16),
                Op::IndexBuildSiblings,
                Op::IndexReplaceSibling(2),
            ],
            404 => vec![
                Op::IndexBuildSiblings,
                Op::CompactIdx,
                Op::StagedAppendAbort(8),
                Op::DeleteOne(5),
                Op::Append(8),
                Op::IndexReplaceSibling(0),
                Op::AddScoreColumn,
                Op::StagedAppendDeleteCommit {
                    append_start: 12,
                    delete_id: 13,
                },
                Op::CompactFrag,
                Op::IndexBuildWide,
                Op::IndexRejectPartialReplace,
                Op::IndexDrop,
            ],
            _ => unreachable!("unknown structured seed {seed}"),
        }
    }

    fn seeded_trace(seed: u64) -> Vec<Op> {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut model = Model::initial();
        let mut next_id = 8;
        let mut ops = Vec::with_capacity(12);
        while ops.len() < 12 {
            let mut choices = Vec::new();
            choices.push(Op::Append(next_id));
            if let Some(&del) = model
                .rows
                .keys()
                .find(|&&id| model.precondition_ok(Op::DeleteOne(id)))
            {
                choices.push(Op::DeleteOne(del));
            }
            if !model.has_score {
                choices.push(Op::AddScoreColumn);
            }
            choices.push(Op::IndexBuildWide);
            choices.push(Op::IndexBuildSiblings);
            if model.single_fragment_segments().len() >= 2 {
                choices.push(Op::IndexReplaceSibling(rng.random_range(0..4)));
            }
            if model.wide_segment().is_some() {
                choices.push(Op::IndexRejectPartialReplace);
            }
            if !model.index_segments.is_empty() {
                choices.push(Op::IndexRejectDuplicateCreate);
                choices.push(Op::IndexDrop);
            }
            choices.push(Op::IndexRejectEmptyCommit);
            choices.push(Op::IndexRejectOverlappingSegments);
            choices.push(Op::StagedAppendDeleteCommit {
                append_start: next_id,
                delete_id: next_id + 1,
            });
            choices.push(Op::StagedAppendAbort(next_id));
            choices.push(Op::StagedRejectInvalidParams(next_id));
            choices.push(Op::ScanRejectUnsupported);
            choices.push(Op::CompactFrag);
            choices.push(Op::CompactIdx);

            let op = *choices.choose(&mut rng).unwrap();
            if !model.precondition_ok(op) {
                continue;
            }
            match op {
                Op::Append(start) => {
                    model.apply_append(start);
                    next_id += 4;
                }
                Op::DeleteOne(id) => model.apply_delete_one(id),
                Op::AddScoreColumn => model.apply_score_column(),
                Op::IndexBuildWide => {
                    let all: BTreeSet<u32> = model.fragments.keys().copied().collect();
                    model.index_segments.clear();
                    model.index_segments.insert(Uuid::new_v4(), all);
                }
                Op::IndexBuildSiblings => {
                    let frags: Vec<u32> = model.fragments.keys().copied().collect();
                    model.index_segments.clear();
                    for f in frags {
                        model
                            .index_segments
                            .insert(Uuid::new_v4(), BTreeSet::from([f]));
                    }
                }
                Op::IndexReplaceSibling(idx) => {
                    let singles = model.single_fragment_segments();
                    let (old_uuid, frag) = singles[idx % singles.len()];
                    model.index_segments.remove(&old_uuid);
                    model
                        .index_segments
                        .insert(Uuid::new_v4(), BTreeSet::from([frag]));
                }
                Op::IndexDrop => model.index_segments.clear(),
                Op::StagedAppendDeleteCommit {
                    append_start,
                    delete_id,
                } => {
                    model.apply_append(append_start);
                    model.apply_delete_one(delete_id);
                    next_id += 4;
                }
                Op::IndexRejectPartialReplace
                | Op::IndexRejectDuplicateCreate
                | Op::IndexRejectEmptyCommit
                | Op::IndexRejectOverlappingSegments
                | Op::StagedAppendAbort(_)
                | Op::StagedRejectInvalidParams(_)
                | Op::ScanRejectUnsupported
                | Op::CompactFrag
                | Op::CompactIdx => {}
            }
            ops.push(op);
        }
        ops
    }

    #[rstest::rstest]
    #[case::wide_lifecycle_and_staged(101)]
    #[case::schema_first_and_rejections(202)]
    #[case::staged_first_and_scan_rejects(303)]
    #[case::siblings_compact_and_schema(404)]
    #[tokio::test]
    async fn structured_stateful_histories(#[case] seed: u64) {
        Box::pin(run_and_assert(seed, structured_trace(seed))).await;
    }

    #[rstest::rstest]
    #[case::seed_11(11)]
    #[case::seed_29(29)]
    #[case::seed_53(53)]
    #[case::seed_97(97)]
    #[tokio::test]
    async fn seeded_stateful_histories(#[case] seed: u64) {
        Box::pin(run_and_assert(seed, seeded_trace(seed))).await;
    }

    #[tokio::test]
    async fn regression_external_lsm_load_scalar_index_matches_flat() {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        for case in ["direct_create", "commit_wide", "commit_siblings"] {
            for mode in ["flat", "external"] {
                let tmp = lance_core::utils::tempfile::TempStrDir::default();
                let uri = format!("{tmp}/scalar-{case}-{mode}");
                let mut ds = write_dataset_with_mode_and_row_ids(
                    &uri,
                    vec![make_batch(0, 4), make_batch(4, 4)],
                    mode,
                    false,
                )
                .await;
                let expected_uuids: BTreeSet<Uuid> = match case {
                    "direct_create" => {
                        let meta = ds
                            .create_index(
                                &["id"],
                                IndexType::ZoneMap,
                                Some(INDEX_NAME.to_string()),
                                &params,
                                false,
                            )
                            .await
                            .unwrap();
                        BTreeSet::from([meta.uuid])
                    }
                    "commit_wide" => {
                        let seg = ds
                            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                            .name(INDEX_NAME.to_string())
                            .fragments(vec![0, 1])
                            .execute_uncommitted()
                            .await
                            .unwrap();
                        let uuid = seg.uuid;
                        ds.commit_existing_index_segments(INDEX_NAME, "id", vec![seg])
                            .await
                            .unwrap();
                        BTreeSet::from([uuid])
                    }
                    "commit_siblings" => {
                        let mut segs = Vec::with_capacity(2);
                        let mut uuids = BTreeSet::new();
                        for frag in [0u32, 1u32] {
                            let seg = ds
                                .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                                .name(INDEX_NAME.to_string())
                                .fragments(vec![frag])
                                .execute_uncommitted()
                                .await
                                .unwrap();
                            uuids.insert(seg.uuid);
                            segs.push(seg);
                        }
                        ds.commit_existing_index_segments(INDEX_NAME, "id", segs)
                            .await
                            .unwrap();
                        uuids
                    }
                    _ => unreachable!(),
                };
                let live = ds
                    .load_scalar_index(IndexCriteria::default().for_column("id"))
                    .await
                    .unwrap();
                assert!(
                    live.as_ref()
                        .is_some_and(|idx| expected_uuids.contains(&idx.uuid)),
                    "case={case} mode={mode} live load_scalar_index={live:?} expected_uuids={expected_uuids:?}"
                );
                let version = ds.version().version;
                drop(ds);
                let cold = DatasetBuilder::from_uri(&uri)
                    .with_version(version)
                    .load()
                    .await
                    .unwrap();
                let cold_scalar = cold
                    .load_scalar_index(IndexCriteria::default().for_column("id"))
                    .await
                    .unwrap();
                assert!(
                    cold_scalar
                        .as_ref()
                        .is_some_and(|idx| expected_uuids.contains(&idx.uuid)),
                    "case={case} mode={mode} cold load_scalar_index={cold_scalar:?} expected_uuids={expected_uuids:?}"
                );
            }
        }
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn regression_partial_replace_of_wide_segment_rejected(#[case] mode: &str) {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/partial-{mode}");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let wide = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(INDEX_NAME.to_string())
            .fragments(vec![0, 1])
            .execute_uncommitted()
            .await
            .unwrap();
        let wide_uuid = wide.uuid;
        ds.commit_existing_index_segments(INDEX_NAME, "id", vec![wide])
            .await
            .unwrap();
        let version_before = ds.version().version;

        let partial = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(INDEX_NAME.to_string())
            .replace(true)
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        let err = ds
            .commit_existing_index_segments(INDEX_NAME, "id", vec![partial])
            .await
            .expect_err("partial replacement of wider segment must be rejected");
        assert!(
            matches!(err, Error::InvalidInput { .. })
                && err.to_string().contains("would orphan fragments"),
            "mode={mode} unexpected error: {err}"
        );

        let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        assert_eq!(cold.version().version, version_before);
        let segs = cold.load_indices_by_name(INDEX_NAME).await.unwrap();
        assert_eq!(segs.len(), 1);
        assert_eq!(segs[0].uuid, wide_uuid);
        assert_eq!(
            segs[0]
                .fragment_bitmap
                .as_ref()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![0, 1]
        );
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn regression_replace_sibling_preserves_disjoint_segment(#[case] mode: &str) {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/sibling-{mode}");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let seg0 = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(INDEX_NAME.to_string())
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        let seg1 = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(INDEX_NAME.to_string())
            .fragments(vec![1])
            .execute_uncommitted()
            .await
            .unwrap();
        let seg1_uuid = seg1.uuid;
        ds.commit_existing_index_segments(INDEX_NAME, "id", vec![seg0, seg1])
            .await
            .unwrap();

        let replacement = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(INDEX_NAME.to_string())
            .replace(true)
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        let new0_uuid = replacement.uuid;
        ds.commit_existing_index_segments(INDEX_NAME, "id", vec![replacement])
            .await
            .unwrap();

        let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        let segs: BTreeMap<Uuid, Vec<u32>> = cold
            .load_indices_by_name(INDEX_NAME)
            .await
            .unwrap()
            .into_iter()
            .map(|idx| (idx.uuid, idx.fragment_bitmap.unwrap().iter().collect()))
            .collect();
        assert_eq!(
            segs,
            BTreeMap::from([(new0_uuid, vec![0]), (seg1_uuid, vec![1])]),
            "mode={mode} must replace fragment 0 and preserve fragment 1 sibling uuid"
        );
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn regression_staged_view_preserves_base_rows(#[case] mode: &str) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/staged-base-{mode}");
        let base = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let base_version = base.version().version;

        let mut tx = base.begin_experimental_transaction().await.unwrap();
        let empty_batch = tx.scan().unwrap().try_into_batch().await.unwrap();
        let empty_rows = decode_rows(&[empty_batch], false).unwrap();
        assert_eq!(
            empty_rows.keys().copied().collect::<Vec<_>>(),
            (0..8).collect::<Vec<_>>(),
            "mode={mode} empty staged scan must include base rows"
        );

        let deleted = tx.delete("id = 1").await.unwrap();
        assert_eq!(deleted, 1, "mode={mode} staged delete of base row 1");
        tx.append(vec![make_batch(8, 4)]).await.unwrap();
        let staged_batch = tx.scan().unwrap().try_into_batch().await.unwrap();
        let staged_rows = decode_rows(&[staged_batch], false).unwrap();
        let mut expected_ids: Vec<i32> = (0..12).filter(|id| *id != 1).collect();
        expected_ids.sort_unstable();
        assert_eq!(
            staged_rows.keys().copied().collect::<Vec<_>>(),
            expected_ids,
            "mode={mode} staged scan after delete+append"
        );
        tx.abort();

        let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        assert_eq!(cold.version().version, base_version);
        let cold_batch = cold.scan().try_into_batch().await.unwrap();
        let cold_rows = decode_rows(&[cold_batch], false).unwrap();
        assert_eq!(
            cold_rows.keys().copied().collect::<Vec<_>>(),
            (0..8).collect::<Vec<_>>()
        );
    }

    #[tokio::test]
    async fn regression_external_lsm_staged_commit_publishes_atomically_and_reopens() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/staged-commit-atomic");
        let base = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            "external",
            false,
        )
        .await;
        let base_version = base.version().version;

        let mut tx = base.begin_experimental_transaction().await.unwrap();
        tx.append(vec![make_batch(8, 4)]).await.unwrap();
        assert_eq!(tx.delete("id = 1").await.unwrap(), 1);
        let committed = tx.commit().await.unwrap();
        assert_eq!(committed.version().version, base_version + 1);

        let cold_before = DatasetBuilder::from_uri(&uri)
            .with_version(base_version)
            .load()
            .await
            .unwrap();
        let before_batch = cold_before.scan().try_into_batch().await.unwrap();
        let before_rows = decode_rows(&[before_batch], false).unwrap();
        assert_eq!(
            before_rows.keys().copied().collect::<Vec<_>>(),
            (0..8).collect::<Vec<_>>()
        );

        let cold_after = DatasetBuilder::from_uri(&uri)
            .with_version(base_version + 1)
            .load()
            .await
            .unwrap();
        assert_eq!(cold_after.version().version, base_version + 1);
        let after_batch = cold_after.scan().try_into_batch().await.unwrap();
        let after_rows = decode_rows(&[after_batch], false).unwrap();
        assert_eq!(
            after_rows.keys().copied().collect::<Vec<_>>(),
            (0..12).filter(|id| *id != 1).collect::<Vec<_>>()
        );
    }

    fn supported_trace(seed: u64) -> Vec<Op> {
        match seed {
            501 => vec![
                Op::IndexBuildWide,
                Op::DeleteOne(1),
                Op::Append(8),
                Op::AddScoreColumn,
                Op::CompactFrag,
                Op::CompactIdx,
                Op::StagedAppendAbort(12),
                Op::IndexBuildSiblings,
                Op::IndexReplaceSibling(0),
                Op::IndexBuildWide,
                Op::IndexRejectPartialReplace,
                Op::IndexDrop,
            ],
            502 => vec![
                Op::AddScoreColumn,
                Op::IndexBuildSiblings,
                Op::IndexReplaceSibling(1),
                Op::CompactIdx,
                Op::IndexRejectDuplicateCreate,
                Op::IndexRejectEmptyCommit,
                Op::IndexRejectOverlappingSegments,
                Op::StagedRejectInvalidParams(8),
                Op::ScanRejectUnsupported,
                Op::IndexBuildWide,
                Op::Append(8),
                Op::DeleteOne(5),
                Op::CompactFrag,
                Op::IndexDrop,
            ],
            503 => vec![
                Op::Append(8),
                Op::DeleteOne(2),
                Op::CompactFrag,
                Op::IndexBuildWide,
                Op::IndexBuildSiblings,
                Op::IndexReplaceSibling(2),
                Op::AddScoreColumn,
                Op::CompactIdx,
                Op::StagedAppendAbort(12),
                Op::ScanRejectUnsupported,
                Op::IndexBuildWide,
                Op::DeleteOne(9),
                Op::IndexBuildSiblings,
            ],
            _ => unreachable!("unknown supported seed {seed}"),
        }
    }

    #[rstest::rstest]
    #[case::wide_rebuild_delete_and_schema(501)]
    #[case::siblings_rebuild_and_rejections(502)]
    #[case::append_delete_before_siblings_and_rebuilds(503)]
    #[tokio::test]
    async fn supported_stateful_histories(#[case] seed: u64) {
        Box::pin(run_and_assert(seed, supported_trace(seed))).await;
    }

    async fn build_initial_zones(
        ds: &mut Dataset,
        siblings: bool,
    ) -> BTreeMap<Uuid, BTreeSet<u32>> {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        if siblings {
            let mut segs = Vec::with_capacity(2);
            let mut map = BTreeMap::new();
            for frag in [0u32, 1u32] {
                let seg = ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(INDEX_NAME.to_string())
                    .fragments(vec![frag])
                    .execute_uncommitted()
                    .await
                    .unwrap();
                map.insert(seg.uuid, BTreeSet::from([frag]));
                segs.push(seg);
            }
            ds.commit_existing_index_segments(INDEX_NAME, "id", segs)
                .await
                .unwrap();
            map
        } else {
            let seg = ds
                .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                .name(INDEX_NAME.to_string())
                .fragments(vec![0, 1])
                .execute_uncommitted()
                .await
                .unwrap();
            let uuid = seg.uuid;
            ds.commit_existing_index_segments(INDEX_NAME, "id", vec![seg])
                .await
                .unwrap();
            BTreeMap::from([(uuid, BTreeSet::from([0, 1]))])
        }
    }

    async fn assert_unchanged_snapshot(
        uri: &str,
        mode: &'static str,
        expected_version: u64,
        model: &Model,
        label: &str,
    ) {
        let latest = DatasetBuilder::from_uri(uri).load().await.unwrap();
        assert_eq!(
            latest.version().version,
            expected_version,
            "{label} ({mode}): rejected operation advanced version"
        );
        validate_snapshot(uri, mode, None, expected_version, model, 0, None)
            .await
            .unwrap_or_else(|m| panic!("{label} ({mode}): unchanged state check failed: {m:?}"));
    }

    #[rstest::rstest]
    #[case::flat_siblings_to_wide("flat", true)]
    #[case::external_siblings_to_wide("external", true)]
    #[case::flat_wide_to_siblings("flat", false)]
    #[case::external_wide_to_siblings("external", false)]
    #[tokio::test]
    async fn regression_index_rebuild_shape_transition(
        #[case] mode: &'static str,
        #[case] start_siblings: bool,
    ) {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/rebuild-shape-{mode}-{start_siblings}");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;

        let mut old_model = Model::initial();
        old_model.index_segments = build_initial_zones(&mut ds, start_siblings).await;
        let old_version = ds.version().version;
        let old_uuids: BTreeSet<Uuid> = old_model.index_segments.keys().copied().collect();

        let mut new_model = old_model.clone();
        new_model.index_segments.clear();
        if start_siblings {
            let seg = ds
                .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                .name(INDEX_NAME.to_string())
                .replace(true)
                .fragments(vec![0, 1])
                .execute_uncommitted()
                .await
                .unwrap();
            new_model
                .index_segments
                .insert(seg.uuid, BTreeSet::from([0, 1]));
            ds.commit_existing_index_segments(INDEX_NAME, "id", vec![seg])
                .await
                .unwrap();
        } else {
            let mut segs = Vec::with_capacity(2);
            for frag in [0u32, 1u32] {
                let seg = ds
                    .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                    .name(INDEX_NAME.to_string())
                    .replace(true)
                    .fragments(vec![frag])
                    .execute_uncommitted()
                    .await
                    .unwrap();
                new_model
                    .index_segments
                    .insert(seg.uuid, BTreeSet::from([frag]));
                segs.push(seg);
            }
            ds.commit_existing_index_segments(INDEX_NAME, "id", segs)
                .await
                .unwrap();
        }

        let new_version = ds.version().version;
        assert!(new_version > old_version);
        let new_uuids: BTreeSet<Uuid> = new_model.index_segments.keys().copied().collect();
        assert!(
            old_uuids.is_disjoint(&new_uuids),
            "mode={mode} start_siblings={start_siblings}: rebuild reused old UUIDs"
        );

        validate_snapshot(&uri, mode, Some(&ds), new_version, &new_model, 2, None)
            .await
            .unwrap_or_else(|m| panic!("new version validation failed: {m:?}"));
        validate_snapshot(&uri, mode, None, old_version, &old_model, 1, None)
            .await
            .unwrap_or_else(|m| panic!("pinned old version validation failed: {m:?}"));
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn refusal_index_duplicate_create(#[case] mode: &'static str) {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/refusal-dup-create-{mode}");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let mut model = Model::initial();
        model.index_segments = build_initial_zones(&mut ds, false).await;
        let version_before = ds.version().version;

        let err = ds
            .create_index(
                &["id"],
                IndexType::ZoneMap,
                Some(INDEX_NAME.to_string()),
                &params,
                false,
            )
            .await
            .expect_err("duplicate create_index with replace=false must be rejected");
        assert!(
            matches!(err, Error::Index { .. })
                && err
                    .to_string()
                    .contains("Index name 'id_zones' already exists"),
            "mode={mode} unexpected error: {err:?}"
        );

        assert_unchanged_snapshot(&uri, mode, version_before, &model, "duplicate create").await;
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn refusal_index_partial_replace(#[case] mode: &'static str) {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/refusal-partial-replace-{mode}");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let mut model = Model::initial();
        model.index_segments = build_initial_zones(&mut ds, false).await;
        let version_before = ds.version().version;

        let partial = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name(INDEX_NAME.to_string())
            .replace(true)
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        let err = ds
            .commit_existing_index_segments(INDEX_NAME, "id", vec![partial])
            .await
            .expect_err("partial replace of wide segment must be rejected");
        assert!(
            matches!(err, Error::InvalidInput { .. })
                && err.to_string().contains("would orphan fragments"),
            "mode={mode} unexpected error: {err:?}"
        );

        assert_unchanged_snapshot(&uri, mode, version_before, &model, "partial replace").await;
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn refusal_index_overlapping_segments(#[case] mode: &'static str) {
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/refusal-overlap-{mode}");
        let mut ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let model = Model::initial();
        let version_before = ds.version().version;

        let s1 = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name("overlap_zones".to_string())
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        let s2 = ds
            .create_index_builder(&["id"], IndexType::ZoneMap, &params)
            .name("overlap_zones".to_string())
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        let err = ds
            .commit_existing_index_segments("overlap_zones", "id", vec![s1, s2])
            .await
            .expect_err("overlapping index segments must be rejected");
        assert!(
            matches!(err, Error::InvalidInput { .. })
                && err
                    .to_string()
                    .contains("overlapping fragment coverage in segment set"),
            "mode={mode} unexpected error: {err:?}"
        );

        assert_unchanged_snapshot(&uri, mode, version_before, &model, "overlapping segments").await;
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn refusal_staged_invalid_params(#[case] mode: &'static str) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/refusal-staged-params-{mode}");
        let ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let model = Model::initial();
        let version_before = ds.version().version;

        let mut tx = ds.begin_experimental_transaction().await.unwrap();
        let err = tx
            .append_with_params(
                vec![make_batch(8, 4)],
                &WriteParams {
                    mode: WriteMode::Create,
                    ..Default::default()
                },
            )
            .await
            .expect_err("WriteMode::Create must be rejected in staged append");
        assert!(
            matches!(err, Error::InvalidInput { .. })
                && err
                    .to_string()
                    .contains("Staged append requires mode Append"),
            "mode={mode} unexpected error: {err:?}"
        );
        let staged_rows =
            decode_rows(&[tx.scan().unwrap().try_into_batch().await.unwrap()], false).unwrap();
        assert_eq!(staged_rows, model.expected_rows_map());
        tx.abort();

        assert_unchanged_snapshot(&uri, mode, version_before, &model, "staged invalid params")
            .await;
    }

    #[rstest::rstest]
    #[case::flat("flat")]
    #[case::external("external")]
    #[tokio::test]
    async fn refusal_scan_unsupported_options(#[case] mode: &'static str) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/refusal-scan-options-{mode}");
        let ds = write_dataset_with_mode_and_row_ids(
            &uri,
            vec![make_batch(0, 4), make_batch(4, 4)],
            mode,
            false,
        )
        .await;
        let model = Model::initial();
        let version_before = ds.version().version;

        let mut limited = ds.scan();
        limited.limit(Some(2), None).unwrap();
        let err = limited
            .plan_splits(&Default::default())
            .await
            .expect_err("plan_splits with limit must be rejected");
        assert!(
            matches!(err, Error::NotSupported { .. })
                && err
                    .to_string()
                    .contains("cannot plan splits of a scan that sets limit"),
            "mode={mode} unexpected error: {err:?}"
        );

        let mut ordered = ds.scan();
        ordered
            .order_by(Some(vec![ColumnOrdering::asc_nulls_first("id".into())]))
            .unwrap();
        let err = ordered
            .plan_splits(&Default::default())
            .await
            .expect_err("plan_splits with order_by must be rejected");
        assert!(
            matches!(err, Error::NotSupported { .. })
                && err
                    .to_string()
                    .contains("cannot plan splits of a scan that sets order_by"),
            "mode={mode} unexpected error: {err:?}"
        );

        let frags = ds.resolve_file_fragments().await.unwrap();
        let first_meta = frags
            .iter()
            .find(|f| f.id() == 0)
            .unwrap()
            .metadata()
            .clone();
        let mut dup = ds.scan();
        dup.with_fragments(vec![first_meta.clone(), first_meta]);
        let err = dup
            .plan_splits(&Default::default())
            .await
            .expect_err("plan_splits with duplicate fragment must be rejected");
        assert!(
            matches!(err, Error::InvalidInput { .. }) && err.to_string().contains("more than once"),
            "mode={mode} unexpected error: {err:?}"
        );

        let mut missing = ds.scan();
        missing.with_fragments(vec![Fragment::new(99)]);
        let err = missing
            .plan_splits(&Default::default())
            .await
            .expect_err("plan_splits with missing fragment must be rejected");
        assert!(
            matches!(err, Error::InvalidInput { .. })
                && err.to_string().contains("which is not in version"),
            "mode={mode} unexpected error: {err:?}"
        );

        assert_unchanged_snapshot(&uri, mode, version_before, &model, "scan options").await;
    }

    async fn build_sibling_zonemap_dataset(
        uri: &str,
        num_frags: i32,
        mode: &str,
        indexed_frags: &[u32],
    ) -> (Dataset, Vec<(Uuid, RoaringBitmap)>) {
        let batches = (0..num_frags).map(|i| make_batch(i * 4, 4)).collect();
        let mut ds = write_dataset_with_mode_and_row_ids(uri, batches, mode, false).await;
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
        let mut segs = Vec::with_capacity(indexed_frags.len());
        let mut built = Vec::with_capacity(indexed_frags.len());
        for &frag in indexed_frags {
            let seg = ds
                .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                .name(INDEX_NAME.to_string())
                .fragments(vec![frag])
                .execute_uncommitted()
                .await
                .unwrap();
            built.push((seg.uuid, RoaringBitmap::from([frag])));
            segs.push(seg);
        }
        ds.commit_existing_index_segments(INDEX_NAME, "id", segs)
            .await
            .unwrap();
        (ds, built)
    }

    async fn sorted_segment_coverage(ds: &Dataset) -> Vec<(Uuid, RoaringBitmap)> {
        let mut entries = ds
            .load_indices_by_name(INDEX_NAME)
            .await
            .unwrap()
            .into_iter()
            .map(|m| (m.uuid, m.fragment_bitmap.unwrap_or_default()))
            .collect::<Vec<_>>();
        entries.sort_by_key(|(uuid, _)| *uuid);
        entries
    }

    #[tokio::test]
    async fn multi_segment_delete_partial_row_removal_matches_flat() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let mut expected_rows = None;
        for mode in ["flat", "external"] {
            let uri = format!("{tmp}/partial-{mode}");
            let (mut ds, built) = build_sibling_zonemap_dataset(&uri, 2, mode, &[0, 1]).await;
            let mut expected = built;
            expected.sort_by_key(|(uuid, _)| *uuid);

            ds.delete("id = 5").await.unwrap();
            assert_eq!(sorted_segment_coverage(&ds).await, expected);

            let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
            assert_eq!(sorted_segment_coverage(&cold).await, expected);
            let rows = decode_rows(&[cold.scan().try_into_batch().await.unwrap()], false).unwrap();
            let row_ids: Vec<i32> = rows.keys().copied().collect();
            assert_eq!(row_ids, vec![0, 1, 2, 3, 4, 6, 7]);
            if let Some(prev) = &expected_rows {
                assert_eq!(&rows, prev);
            } else {
                expected_rows = Some(rows);
            }
        }
    }

    #[tokio::test]
    async fn multi_segment_delete_drops_only_emptied_segment_matches_flat() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        for mode in ["flat", "external"] {
            let uri = format!("{tmp}/drop-one-{mode}");
            let (mut ds, built) = build_sibling_zonemap_dataset(&uri, 2, mode, &[0, 1]).await;
            let (seg0_uuid, seg0_bitmap) = built[0].clone();

            ds.delete("id >= 4").await.unwrap();
            let expected = vec![(seg0_uuid, seg0_bitmap)];
            assert_eq!(sorted_segment_coverage(&ds).await, expected);

            let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
            assert_eq!(sorted_segment_coverage(&cold).await, expected);
            let rows = decode_rows(&[cold.scan().try_into_batch().await.unwrap()], false).unwrap();
            assert_eq!(rows.keys().copied().collect::<Vec<_>>(), vec![0, 1, 2, 3]);
        }
    }

    #[tokio::test]
    async fn multi_segment_delete_all_covered_keeps_oldest_empty_matches_flat() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        for mode in ["flat", "external"] {
            let uri = format!("{tmp}/drop-all-{mode}");
            let batches = vec![make_batch(0, 4), make_batch(4, 4)];
            let mut ds = write_dataset_with_mode_and_row_ids(&uri, batches, mode, false).await;
            let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);

            let seg0 = ds
                .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                .name(INDEX_NAME.to_string())
                .fragments(vec![0])
                .execute_uncommitted()
                .await
                .unwrap();
            let oldest_uuid = seg0.uuid;

            let seg1 = ds
                .create_index_builder(&["id"], IndexType::ZoneMap, &params)
                .name(INDEX_NAME.to_string())
                .fragments(vec![1])
                .execute_uncommitted()
                .await
                .unwrap();

            // Commit separately so build_index_metadata_from_segments does not
            // overwrite both segments' created_at in the same millisecond.
            ds.commit_existing_index_segments(INDEX_NAME, "id", vec![seg0])
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            ds.commit_existing_index_segments(INDEX_NAME, "id", vec![seg1])
                .await
                .unwrap();

            ds.delete("id >= 0").await.unwrap();
            let live = ds.load_indices_by_name(INDEX_NAME).await.unwrap();
            assert_eq!(
                live.iter().map(|i| i.uuid).collect::<Vec<_>>(),
                vec![oldest_uuid],
                "mode={mode} must keep only the oldest empty segment"
            );

            let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
            let persisted = cold.load_indices_by_name(INDEX_NAME).await.unwrap();
            assert_eq!(
                persisted.iter().map(|i| i.uuid).collect::<Vec<_>>(),
                vec![oldest_uuid],
                "mode={mode} cold reopen must match live index retention"
            );
            assert_eq!(cold.count_rows(None).await.unwrap(), 0);
        }
    }

    #[tokio::test]
    async fn multi_segment_delete_rebases_over_concurrent_append_and_delete() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/rebase-siblings");
        let (ds_base, built) = build_sibling_zonemap_dataset(&uri, 2, "external", &[0, 1]).await;
        let (seg0_uuid, seg0_bitmap) = built[0].clone();
        let (seg1_uuid, seg1_bitmap) = built[1].clone();

        // Concurrent Append + partial Delete on sibling-indexed LSM dataset.
        let mut ds_append = ds_base.clone();
        let mut ds_del_partial = ds_base.clone();
        let batch = make_batch(8, 4);
        let schema = batch.schema();
        ds_append
            .append(RecordBatchIterator::new(vec![Ok(batch)], schema), None)
            .await
            .unwrap();
        ds_del_partial.delete("id = 5").await.unwrap();

        let after_append_rebase = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        let mut expected_both = vec![(seg0_uuid, seg0_bitmap.clone()), (seg1_uuid, seg1_bitmap)];
        expected_both.sort_by_key(|(uuid, _)| *uuid);
        assert_eq!(
            sorted_segment_coverage(&after_append_rebase).await,
            expected_both
        );

        // Concurrent full Delete of fragment 0 + partial Delete of fragment 1.
        let mut ds_del_frag0 = after_append_rebase.clone();
        let mut ds_del_frag1 = after_append_rebase.clone();
        ds_del_frag0.delete("id < 4").await.unwrap();
        ds_del_frag1.delete("id = 6").await.unwrap();

        let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        assert_eq!(
            cold.load_indices_by_name(INDEX_NAME)
                .await
                .unwrap()
                .iter()
                .map(|m| m.uuid)
                .collect::<Vec<_>>(),
            vec![seg1_uuid]
        );
        let rows = decode_rows(&[cold.scan().try_into_batch().await.unwrap()], false).unwrap();
        assert_eq!(
            rows.keys().copied().collect::<Vec<_>>(),
            vec![4, 7, 8, 9, 10, 11]
        );
    }

    #[tokio::test]
    async fn multi_segment_delete_avoids_full_inventory_enumeration() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/counted-multi-seg-delete");
        let (mut writer, built) =
            build_sibling_zonemap_dataset(&uri, 32, "external", &[0, 15]).await;
        let drain = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..lsm_config_external()
        };
        writer
            .compact_metadata(LsmDomain::Frag, Some(drain.clone()))
            .await
            .unwrap();
        writer
            .compact_metadata(LsmDomain::Idx, Some(drain))
            .await
            .unwrap();
        drop(writer);

        let state = Arc::new(CountingFaultState::default());
        let mut ds = open_counted_dataset(&uri, &state).await;
        let mut expected_both = built.clone();
        expected_both.sort_by_key(|(uuid, _)| *uuid);

        state.reset();
        // Row 61 lives in fragment 15 (id in 60..64).
        ds.delete("id = 61").await.unwrap();
        let partial_paths = state.meta_get_paths.lock().unwrap().clone();
        let partial_sst_count = partial_paths
            .keys()
            .filter(|p| p.contains("/_meta/sst/"))
            .count();
        let (_, partial_max_per_sst) = state.max_reads_per_sst_object();
        assert!(
            partial_max_per_sst <= 2,
            "partial delete should not repeatedly scan SSTs: {partial_paths:?}"
        );
        assert!(
            partial_sst_count <= 4,
            "partial delete should touch only bounded SSTs, got {partial_sst_count}: {partial_paths:?}"
        );
        assert_eq!(sorted_segment_coverage(&ds).await, expected_both);

        // Now drop all rows in fragment 15; sibling 0 remains live via a single point probe.
        state.reset();
        ds.delete("id >= 60 AND id < 64").await.unwrap();
        let drop_paths = state.meta_get_paths.lock().unwrap().clone();
        let drop_sst_count = drop_paths
            .keys()
            .filter(|p| p.contains("/_meta/sst/"))
            .count();
        assert!(
            drop_sst_count <= 4,
            "fragment delete should touch only bounded SSTs, got {drop_sst_count}: {drop_paths:?}"
        );
        assert_eq!(sorted_segment_coverage(&ds).await, vec![built[0].clone()]);

        let cold = DatasetBuilder::from_uri(&uri).load().await.unwrap();
        assert_eq!(sorted_segment_coverage(&cold).await, vec![built[0].clone()]);
    }
}

mod locality_and_stable_id_probes {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use arrow_array::RecordBatch;
    use arrow_array::cast::AsArray;
    use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
    use futures::TryStreamExt;
    use lance::Dataset;
    use lance::dataset::UpdateBuilder;
    use lance::dataset::builder::DatasetBuilder;
    use lance::dataset::optimize::{CompactionOptions, compact_files};
    use lance::dataset::rowids::{load_row_id_sequence, row_ids_to_row_addrs};
    use lance::dataset::scanner::{AggregateExpr, FragmentSlice, SplitOptions};
    use lance::index::DatasetIndexExt;
    use lance_index::IndexType;
    use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
    use lance_table::format::LsmDomain;
    use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig, cutover_flat_to_lsm};
    use lance_table_runtime::MissingRowPolicy;

    use super::{
        CountingFaultState, lsm_config_external, make_batch, open_counted_dataset, write_dataset,
    };

    #[derive(Debug, Clone, Copy)]
    struct PhaseMetrics {
        distinct_ssts: usize,
        #[allow(dead_code)]
        meta_reads: usize,
        #[allow(dead_code)]
        read_bytes: u64,
        #[allow(dead_code)]
        elapsed: Duration,
    }

    fn capture_phase(state: &CountingFaultState, ds: &Dataset, start: Instant) -> PhaseMetrics {
        let elapsed = start.elapsed();
        let distinct_ssts = state
            .meta_get_paths
            .lock()
            .unwrap()
            .keys()
            .filter(|p| p.contains("/_meta/sst/"))
            .count();
        let meta_reads = state.total_meta_reads();
        let read_bytes = ds.io_stats_incremental().read_bytes;
        PhaseMetrics {
            distinct_ssts,
            meta_reads,
            read_bytes,
            elapsed,
        }
    }

    fn reset_phase(state: &CountingFaultState, ds: &Dataset) -> Instant {
        state.reset();
        let _ = ds.io_stats_incremental();
        Instant::now()
    }

    fn full_drain_cfg() -> LsmConfig {
        LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..lsm_config_external()
        }
    }

    async fn compact_frag_and_idx(ds: &mut Dataset) {
        let cfg = full_drain_cfg();
        let _ = ds
            .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
            .await
            .unwrap();
        let _ = ds
            .compact_metadata(LsmDomain::Idx, Some(cfg))
            .await
            .unwrap();
    }

    async fn collect_id_rowoffset(scan: &mut lance::dataset::scanner::Scanner) -> Vec<(i32, u64)> {
        let batches: Vec<RecordBatch> = scan
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut out = Vec::new();
        for batch in batches {
            let ids = batch["id"].as_primitive::<Int32Type>();
            let offsets = batch["_rowoffset"].as_primitive::<UInt64Type>();
            for i in 0..batch.num_rows() {
                out.push((ids.value(i), offsets.value(i)));
            }
        }
        out.sort_unstable();
        out
    }

    async fn execute_splits_ids(
        ds: &Dataset,
        splits: &[Vec<FragmentSlice>],
        filter: Option<&str>,
    ) -> Vec<i32> {
        let mut ids = Vec::new();
        for split in splits {
            let mut scan = ds.scan();
            scan.project(&["id"]).unwrap();
            if let Some(expr) = filter {
                scan.filter(expr).unwrap();
            }
            scan.with_fragment_slices(split).await.unwrap();
            let batches: Vec<RecordBatch> = scan
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            for batch in batches {
                ids.extend_from_slice(batch["id"].as_primitive::<Int32Type>().values().as_ref());
            }
        }
        ids.sort_unstable();
        ids
    }

    #[derive(Debug)]
    struct DirectoryEvidence {
        pack_count: usize,
        pack_ranges: Vec<(u64, u64, u64, u64)>,
    }

    async fn inspect_lsm_directory(ds: &Dataset) -> DirectoryEvidence {
        let loaded = ds.lsm_reader().load_superblock(&ds.manifest).await.unwrap();
        let frag_root = loaded.superblock.fragment_root.as_ref().unwrap();
        let pack_ranges = frag_root
            .l2_packs
            .iter()
            .map(|p| {
                (
                    p.min_fragment_id,
                    p.max_fragment_id,
                    p.num_entries,
                    p.visible_rows,
                )
            })
            .collect();
        DirectoryEvidence {
            pack_count: frag_root.l2_packs.len(),
            pack_ranges,
        }
    }

    #[rstest::rstest]
    #[case::unindexed_4_packs(64, false)]
    #[case::indexed_4_packs(64, true)]
    #[case::unindexed_8_packs(128, false)]
    #[case::indexed_8_packs(128, true)]
    #[tokio::test]
    async fn indexed_vs_unindexed_cold_planning_and_execution(
        #[case] num_frags: i32,
        #[case] indexed: bool,
    ) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-{num_frags}-{indexed}");
        let lsm_uri = format!("{tmp}/lsm-{num_frags}-{indexed}");
        let batches: Vec<_> = (0..num_frags).map(|i| make_batch(i * 4, 4)).collect();
        let mut flat = write_dataset(&flat_uri, batches.clone(), false).await;
        let mut lsm = write_dataset(&lsm_uri, batches, true).await;

        if indexed {
            let params = ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap);
            flat.create_index(
                &["id"],
                IndexType::ZoneMap,
                Some("id_zm".into()),
                &params,
                false,
            )
            .await
            .unwrap();
            lsm.create_index(
                &["id"],
                IndexType::ZoneMap,
                Some("id_zm".into()),
                &params,
                false,
            )
            .await
            .unwrap();
        }
        compact_frag_and_idx(&mut lsm).await;
        let ev = inspect_lsm_directory(&lsm).await;
        assert_eq!(ev.pack_count, (num_frags / 16) as usize);
        drop(flat);
        drop(lsm);

        let min_id = (num_frags - 4) * 4;
        let filter = format!("id >= {min_id}");
        let opts = SplitOptions::default();

        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let mut flat_scan = flat_ds.scan();
        flat_scan.project(&["id"]).unwrap().filter(&filter).unwrap();
        let flat_splits = flat_scan.plan_splits(&opts).await.unwrap();
        let flat_rows = execute_splits_ids(&flat_ds, &flat_splits, Some(&filter)).await;

        let state = Arc::new(CountingFaultState::default());
        let t_open = Instant::now();
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let m_open = capture_phase(&state, &lsm_ds, t_open);

        let t_plan = reset_phase(&state, &lsm_ds);
        let mut lsm_scan = lsm_ds.scan();
        lsm_scan.project(&["id"]).unwrap().filter(&filter).unwrap();
        let lsm_splits = lsm_scan.plan_splits(&opts).await.unwrap();
        let m_plan = capture_phase(&state, &lsm_ds, t_plan);

        let t_exec = reset_phase(&state, &lsm_ds);
        let lsm_rows = execute_splits_ids(&lsm_ds, &lsm_splits, Some(&filter)).await;
        let m_exec = capture_phase(&state, &lsm_ds, t_exec);

        assert_eq!(m_open.distinct_ssts, 0);
        assert_eq!(m_exec.distinct_ssts, 0);
        assert_eq!(m_plan.distinct_ssts, ev.pack_count + usize::from(indexed));
        assert_eq!(lsm_splits, flat_splits);
        assert_eq!(lsm_rows, flat_rows);
        assert_eq!(lsm_rows, (min_id..num_frags * 4).collect::<Vec<_>>());
        if indexed {
            assert!(lsm_splits.len() < num_frags as usize);
        } else {
            assert_eq!(lsm_splits.len(), num_frags as usize);
        }
    }

    #[rstest::rstest]
    #[case::partial_overlap_4_packs(64, false)]
    #[case::disjoint_4_packs(64, true)]
    #[case::partial_overlap_8_packs(128, false)]
    #[case::disjoint_8_packs(128, true)]
    #[tokio::test]
    async fn explicit_scope_partial_overlap_and_disjoint(
        #[case] num_frags: i32,
        #[case] disjoint: bool,
    ) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-scope-{num_frags}-{disjoint}");
        let lsm_uri = format!("{tmp}/lsm-scope-{num_frags}-{disjoint}");
        let batches: Vec<_> = (0..num_frags).map(|i| make_batch(i * 4, 4)).collect();
        let flat_src = write_dataset(&flat_uri, batches.clone(), false).await;
        let mut lsm_src = write_dataset(&lsm_uri, batches, true).await;
        compact_frag_and_idx(&mut lsm_src).await;
        let ev = inspect_lsm_directory(&lsm_src).await;
        assert_eq!(ev.pack_count, (num_frags / 16) as usize);

        let frag_ids: &[u64] = if disjoint {
            &[0, 1]
        } else {
            &[0, 1, 16, 17, 48]
        };
        let slice_ids: &[u32] = if disjoint { &[32, 33] } else { &[1, 17, 32] };
        let flat_frags: Vec<_> = lance_table_runtime::TableView::from(&flat_src)
            .resolve_fragments_by_ids(frag_ids)
            .await
            .unwrap()
            .into_iter()
            .map(Option::unwrap)
            .collect();
        let lsm_frags: Vec<_> = lance_table_runtime::TableView::from(&lsm_src)
            .resolve_fragments_by_ids(frag_ids)
            .await
            .unwrap()
            .into_iter()
            .map(Option::unwrap)
            .collect();
        let slices: Vec<_> = slice_ids
            .iter()
            .map(|&fragment_id| FragmentSlice {
                fragment_id,
                row_offset: 0,
                row_count: 4,
            })
            .collect();
        drop(flat_src);
        drop(lsm_src);

        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let mut flat_scope_scan = flat_ds.scan();
        flat_scope_scan
            .project(&["id"])
            .unwrap()
            .with_fragments(flat_frags.clone());
        let flat_scope_splits = flat_scope_scan
            .plan_splits(&SplitOptions::default())
            .await
            .unwrap();
        let mut flat_scan = flat_ds.scan();
        flat_scan
            .project(&["id"])
            .unwrap()
            .with_fragments(flat_frags)
            .with_fragment_slices(&slices)
            .await
            .unwrap();
        let flat_slice_err = flat_scan
            .plan_splits(&SplitOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(flat_slice_err, lance::Error::NotSupported { .. }));
        let flat_rows = {
            let batches: Vec<RecordBatch> = flat_scan
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let mut ids: Vec<i32> = batches
                .into_iter()
                .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
                .collect();
            ids.sort_unstable();
            ids
        };

        let state = Arc::new(CountingFaultState::default());
        let t_open = Instant::now();
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let m_open = capture_phase(&state, &lsm_ds, t_open);

        let t_plan = reset_phase(&state, &lsm_ds);
        let mut lsm_scope_scan = lsm_ds.scan();
        lsm_scope_scan
            .project(&["id"])
            .unwrap()
            .with_fragments(lsm_frags.clone());
        let lsm_scope_splits = lsm_scope_scan
            .plan_splits(&SplitOptions::default())
            .await
            .unwrap();
        let m_plan = capture_phase(&state, &lsm_ds, t_plan);

        let mut lsm_scan = lsm_ds.scan();
        lsm_scan
            .project(&["id"])
            .unwrap()
            .with_fragments(lsm_frags)
            .with_fragment_slices(&slices)
            .await
            .unwrap();
        let lsm_slice_err = lsm_scan
            .plan_splits(&SplitOptions::default())
            .await
            .unwrap_err();
        assert!(matches!(lsm_slice_err, lance::Error::NotSupported { .. }));

        let t_exec = reset_phase(&state, &lsm_ds);
        let lsm_rows = {
            let batches: Vec<RecordBatch> = lsm_scan
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let mut ids: Vec<i32> = batches
                .into_iter()
                .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
                .collect();
            ids.sort_unstable();
            ids
        };
        let m_exec = capture_phase(&state, &lsm_ds, t_exec);

        assert_eq!(m_open.distinct_ssts, 0);
        assert_eq!(m_exec.distinct_ssts, 0);
        assert!(m_plan.distinct_ssts < ev.pack_count);
        assert_eq!(lsm_scope_splits, flat_scope_splits);
        assert_eq!(lsm_rows, flat_rows);
        if disjoint {
            assert_eq!(m_plan.distinct_ssts, 1);
            assert!(lsm_rows.is_empty());
        } else {
            assert_eq!(m_plan.distinct_ssts, 3);
            assert_eq!(lsm_rows, vec![4, 5, 6, 7, 68, 69, 70, 71]);
        }
    }

    #[rstest::rstest]
    #[case::unscoped_4_packs(false)]
    #[case::scoped_single_pack(true)]
    #[tokio::test]
    async fn aggregate_workers_parity_and_work_counts(#[case] single_pack: bool) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-agg-{single_pack}");
        let lsm_uri = format!("{tmp}/lsm-agg-{single_pack}");
        let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
        let mut flat_src = write_dataset(&flat_uri, batches.clone(), false).await;
        let mut lsm_src = write_dataset(&lsm_uri, batches, true).await;
        flat_src.delete("id IN (1, 5, 65, 250)").await.unwrap();
        lsm_src.delete("id IN (1, 5, 65, 250)").await.unwrap();
        compact_frag_and_idx(&mut lsm_src).await;
        let ev = inspect_lsm_directory(&lsm_src).await;
        assert_eq!(ev.pack_count, 4);

        let scope_ids: &[u64] = &[0, 1, 2, 3];
        let flat_scope: Option<Vec<_>> = if single_pack {
            Some(
                lance_table_runtime::TableView::from(&flat_src)
                    .resolve_fragments_by_ids(scope_ids)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(Option::unwrap)
                    .collect(),
            )
        } else {
            None
        };
        let lsm_scope: Option<Vec<_>> = if single_pack {
            Some(
                lance_table_runtime::TableView::from(&lsm_src)
                    .resolve_fragments_by_ids(scope_ids)
                    .await
                    .unwrap()
                    .into_iter()
                    .map(Option::unwrap)
                    .collect(),
            )
        } else {
            None
        };
        drop(flat_src);
        drop(lsm_src);

        let agg = AggregateExpr::builder()
            .count_star()
            .alias("n")
            .sum("id")
            .alias("s")
            .min("id")
            .alias("lo")
            .max("id")
            .alias("hi")
            .build();
        let opts = SplitOptions {
            max_rows: Some(8),
            max_bytes: None,
        };

        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let mut flat_scan = flat_ds.scan();
        flat_scan
            .filter("id >= 2")
            .unwrap()
            .aggregate(agg.clone())
            .unwrap();
        if let Some(scope) = flat_scope {
            flat_scan.with_fragments(scope);
        }
        let flat_plan = flat_scan.plan_aggregate_splits(&opts).await.unwrap();
        let mut flat_partials = Vec::new();
        for split in flat_plan.splits() {
            let mut stream = flat_scan.execute_aggregate_split(split).await.unwrap();
            while let Some(b) = stream.try_next().await.unwrap() {
                flat_partials.push(Ok(b));
            }
        }
        let flat_merged: Vec<RecordBatch> = flat_plan
            .merge(futures::stream::iter(flat_partials))
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let flat_batch =
            arrow_select::concat::concat_batches(&flat_merged[0].schema(), &flat_merged).unwrap();

        let state = Arc::new(CountingFaultState::default());
        let t_open = Instant::now();
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let m_open = capture_phase(&state, &lsm_ds, t_open);

        let t_plan = reset_phase(&state, &lsm_ds);
        let mut lsm_scan = lsm_ds.scan();
        lsm_scan.filter("id >= 2").unwrap().aggregate(agg).unwrap();
        if let Some(scope) = lsm_scope {
            lsm_scan.with_fragments(scope);
        }
        let lsm_plan = lsm_scan.plan_aggregate_splits(&opts).await.unwrap();
        let m_plan = capture_phase(&state, &lsm_ds, t_plan);

        let t_exec = reset_phase(&state, &lsm_ds);
        let mut lsm_partials = Vec::new();
        for split in lsm_plan.splits() {
            let mut stream = lsm_scan.execute_aggregate_split(split).await.unwrap();
            while let Some(b) = stream.try_next().await.unwrap() {
                lsm_partials.push(Ok(b));
            }
        }
        let lsm_merged: Vec<RecordBatch> = lsm_plan
            .merge(futures::stream::iter(lsm_partials))
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let lsm_batch =
            arrow_select::concat::concat_batches(&lsm_merged[0].schema(), &lsm_merged).unwrap();
        let m_exec = capture_phase(&state, &lsm_ds, t_exec);

        assert_eq!(m_open.distinct_ssts, 0);
        assert_eq!(m_exec.distinct_ssts, 0);
        assert_eq!(lsm_plan.splits(), flat_plan.splits());
        for col in ["n", "s", "lo", "hi"] {
            assert_eq!(
                lsm_batch[col].as_ref(),
                flat_batch[col].as_ref(),
                "col={col}"
            );
        }
        if single_pack {
            assert_eq!(
                lsm_batch["n"].as_primitive::<Int64Type>().value(0),
                13,
                "ids 2..16 excluding deleted 5"
            );
            assert_eq!(m_plan.distinct_ssts, 1);
        } else {
            assert_eq!(m_plan.distinct_ssts, 4);
        }
    }

    #[tokio::test]
    async fn rowoffset_parity_flat_vs_external_lsm() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-rowoff");
        let lsm_uri = format!("{tmp}/lsm-rowoff");
        let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
        let mut flat_src = write_dataset(&flat_uri, batches.clone(), false).await;
        let mut lsm_src = write_dataset(&lsm_uri, batches, true).await;
        flat_src
            .delete("id IN (1, 5, 65, 130) OR (id >= 16 AND id < 20)")
            .await
            .unwrap();
        lsm_src
            .delete("id IN (1, 5, 65, 130) OR (id >= 16 AND id < 20)")
            .await
            .unwrap();
        compact_frag_and_idx(&mut lsm_src).await;
        let scope_ids: &[u64] = &[0, 2, 16, 48];
        let filt_scope_ids: &[u64] = &[0, 1, 2, 16, 17, 48];
        let flat_scope: Vec<_> = lance_table_runtime::TableView::from(&flat_src)
            .resolve_fragments_by_ids(scope_ids)
            .await
            .unwrap()
            .into_iter()
            .map(Option::unwrap)
            .collect();
        let lsm_scope: Vec<_> = lance_table_runtime::TableView::from(&lsm_src)
            .resolve_fragments_by_ids(scope_ids)
            .await
            .unwrap()
            .into_iter()
            .map(Option::unwrap)
            .collect();
        let flat_filt_scope: Vec<_> = lance_table_runtime::TableView::from(&flat_src)
            .resolve_fragments_by_ids(filt_scope_ids)
            .await
            .unwrap()
            .into_iter()
            .map(Option::unwrap)
            .collect();
        let lsm_filt_scope: Vec<_> = lance_table_runtime::TableView::from(&lsm_src)
            .resolve_fragments_by_ids(filt_scope_ids)
            .await
            .unwrap()
            .into_iter()
            .map(Option::unwrap)
            .collect();
        drop(flat_src);
        drop(lsm_src);

        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let state = Arc::new(CountingFaultState::default());
        let t_open = Instant::now();
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let m_open = capture_phase(&state, &lsm_ds, t_open);
        assert_eq!(m_open.distinct_ssts, 0);

        let slices = [
            FragmentSlice {
                fragment_id: 2,
                row_offset: 1,
                row_count: 3,
            },
            FragmentSlice {
                fragment_id: 16,
                row_offset: 0,
                row_count: 2,
            },
            FragmentSlice {
                fragment_id: 48,
                row_offset: 2,
                row_count: 2,
            },
        ];

        for case in [
            "full",
            "filtered",
            "scoped_frags",
            "scoped_slices",
            "scoped_filtered",
        ] {
            let mut fs = flat_ds.scan();
            fs.project(&["id", "_rowoffset"]).unwrap();
            let mut ls = lsm_ds.scan();
            ls.project(&["id", "_rowoffset"]).unwrap();
            match case {
                "full" => {}
                "filtered" => {
                    fs.filter("id % 3 = 0").unwrap();
                    ls.filter("id % 3 = 0").unwrap();
                }
                "scoped_frags" => {
                    fs.with_fragments(flat_scope.clone());
                    ls.with_fragments(lsm_scope.clone());
                }
                "scoped_slices" => {
                    fs.with_fragment_slices(&slices).await.unwrap();
                    ls.with_fragment_slices(&slices).await.unwrap();
                }
                "scoped_filtered" => {
                    fs.with_fragments(flat_filt_scope.clone())
                        .filter("id >= 8 AND id < 72")
                        .unwrap();
                    ls.with_fragments(lsm_filt_scope.clone())
                        .filter("id >= 8 AND id < 72")
                        .unwrap();
                }
                _ => unreachable!(),
            }

            let flat_pairs = collect_id_rowoffset(&mut fs).await;
            if case == "scoped_slices" {
                let err = ls.plan_splits(&SplitOptions::default()).await.unwrap_err();
                assert!(matches!(err, lance::Error::NotSupported { .. }));
            } else {
                let t_plan = reset_phase(&state, &lsm_ds);
                let _ = ls.plan_splits(&SplitOptions::default()).await.unwrap();
                let m_plan = capture_phase(&state, &lsm_ds, t_plan);
                if case == "full" {
                    assert_eq!(m_plan.distinct_ssts, 4);
                } else {
                    assert_eq!(m_plan.distinct_ssts, 0);
                }
            }
            let t_exec = reset_phase(&state, &lsm_ds);
            let lsm_pairs = collect_id_rowoffset(&mut ls).await;
            let m_exec = capture_phase(&state, &lsm_ds, t_exec);
            assert_eq!(m_exec.distinct_ssts, 0);
            assert_eq!(lsm_pairs, flat_pairs, "case={case}");
        }
    }

    async fn expected_candidate_l2_packs(ds: &Dataset, query: &[u64]) -> usize {
        let loaded = ds.lsm_reader().load_superblock(&ds.manifest).await.unwrap();
        let frag_root = loaded.superblock.fragment_root.as_ref().unwrap();
        let frags = ds.resolve_fragments().await.unwrap();
        let next_row_id = ds.manifest.next_row_id;
        let mut q: Vec<u64> = query
            .iter()
            .copied()
            .filter(|&id| id < next_row_id)
            .collect();
        q.sort_unstable();
        q.dedup();
        if q.is_empty() {
            return 0;
        }
        let mut frag_bounds = Vec::with_capacity(frags.len());
        for frag in frags.iter() {
            let seq = load_row_id_sequence(ds, frag).await.unwrap();
            let mut min_id: Option<u64> = None;
            let mut max_id: Option<u64> = None;
            for id in seq.iter() {
                min_id = Some(min_id.map_or(id, |m| m.min(id)));
                max_id = Some(max_id.map_or(id, |m| m.max(id)));
            }
            frag_bounds.push((frag.id, min_id.zip(max_id)));
        }
        let mut packs = std::collections::BTreeSet::new();
        for leaf in &frag_root.l2_leaves {
            let mut leaf_min: Option<u64> = None;
            let mut leaf_max: Option<u64> = None;
            for &(fid, bounds) in &frag_bounds {
                if fid < leaf.min_fragment_id || fid > leaf.max_fragment_id {
                    continue;
                }
                if let Some((lo, hi)) = bounds {
                    leaf_min = Some(leaf_min.map_or(lo, |m| m.min(lo)));
                    leaf_max = Some(leaf_max.map_or(hi, |m| m.max(hi)));
                }
            }
            if let (Some(lo), Some(hi)) = (leaf_min, leaf_max)
                && q.iter().any(|&id| id >= lo && id <= hi)
            {
                packs.insert(leaf.pack_index);
            }
        }
        packs.len()
    }

    #[rstest::rstest]
    #[case::frags_16(16)]
    #[case::frags_48(48)]
    #[case::frags_64(64)]
    #[case::frags_80(80)]
    #[case::frags_128(128)]
    #[tokio::test]
    async fn stable_id_routing_dense_and_holes(#[case] count: i32) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-sid-{count}");
        let lsm_uri = format!("{tmp}/lsm-sid-{count}");
        let batches: Vec<_> = (0..count).map(|i| make_batch(i * 4, 4)).collect();
        let flat = write_dataset(&flat_uri, batches.clone(), false).await;
        let mut lsm = write_dataset(&lsm_uri, batches, true).await;
        compact_frag_and_idx(&mut lsm).await;

        let ev_dense = inspect_lsm_directory(&lsm).await;
        let dense_visible_sum: u64 = ev_dense.pack_ranges.iter().map(|p| p.3).sum();
        assert_eq!(dense_visible_sum, (count * 4) as u64);

        let mid = (count / 2 * 4) as u64;
        let last = (count * 4 - 1) as u64;
        let query = vec![0u64, mid, last, 999_999];
        drop(flat);
        drop(lsm);

        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let state = Arc::new(CountingFaultState::default());
        let t_open = Instant::now();
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let m_open = capture_phase(&state, &lsm_ds, t_open);
        let proj = lsm_ds.schema().project(&["id"]).unwrap();
        let t_exec = reset_phase(&state, &lsm_ds);
        let lsm_ids = lsm_ds.take_rows(&query, proj.clone()).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let m_exec = capture_phase(&state, &lsm_ds, t_exec);
        let flat_ids = flat_ds.take_rows(&query, proj.clone()).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(lsm_ids, flat_ids);
        assert_eq!(m_open.distinct_ssts, 0);
        let expected_dense_packs = expected_candidate_l2_packs(&lsm_ds, &query).await;
        assert_eq!(m_exec.distinct_ssts, expected_dense_packs);
        if ev_dense.pack_count > 3 {
            assert!(m_exec.distinct_ssts < ev_dense.pack_count);
        }
        assert_eq!(
            row_ids_to_row_addrs(&lsm_ds, &query).await.unwrap(),
            row_ids_to_row_addrs(&flat_ds, &query).await.unwrap()
        );
        drop(flat_ds);
        drop(lsm_ds);

        // Holes: delete sparse rows and entire fragment 2 (ids 8..12).
        let mut flat = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let mut lsm = DatasetBuilder::from_uri(&lsm_uri).load().await.unwrap();
        let del_expr = format!("id IN (1, {mid}) OR (id >= 8 AND id < 12)");
        flat.delete(&del_expr).await.unwrap();
        lsm.delete(&del_expr).await.unwrap();
        compact_frag_and_idx(&mut lsm).await;
        let ev_holes = inspect_lsm_directory(&lsm).await;
        let holes_visible_sum: u64 = ev_holes.pack_ranges.iter().map(|p| p.3).sum();
        assert_eq!(holes_visible_sum, (count * 4 - 6) as u64);
        drop(flat);
        drop(lsm);

        let hole_query = vec![0u64, 1, 8, 10, 0, mid, last, 999_999];
        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let state = Arc::new(CountingFaultState::default());
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let t_exec = reset_phase(&state, &lsm_ds);
        let lsm_ids = lsm_ds.take_rows(&hole_query, proj.clone()).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let m_holes = capture_phase(&state, &lsm_ds, t_exec);
        let flat_ids = flat_ds.take_rows(&hole_query, proj.clone()).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(lsm_ids, flat_ids);
        assert_eq!(lsm_ids, vec![0, 0, last as i32]);
        assert_eq!(
            row_ids_to_row_addrs(&lsm_ds, &hole_query).await.unwrap(),
            row_ids_to_row_addrs(&flat_ds, &hole_query).await.unwrap()
        );
        let expected_hole_packs = expected_candidate_l2_packs(&lsm_ds, &hole_query).await;
        let lsm_err = Arc::new(lsm_ds)
            .take_builder(&[0, 8], proj.clone())
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Error)
            .execute()
            .await
            .unwrap_err();
        let flat_err = Arc::new(flat_ds)
            .take_builder(&[0, 8], proj)
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Error)
            .execute()
            .await
            .unwrap_err();
        assert_eq!(m_holes.distinct_ssts, expected_hole_packs);
        if expected_hole_packs < ev_holes.pack_count {
            assert!(m_holes.distinct_ssts < ev_holes.pack_count);
        }
        assert!(lsm_err.to_string().contains("deleted or unknown"));
        assert!(flat_err.to_string().contains("deleted or unknown"));
    }

    #[rstest::rstest]
    #[case::frags_16(16)]
    #[case::frags_48(48)]
    #[case::frags_64(64)]
    #[case::frags_80(80)]
    #[case::frags_128(128)]
    #[tokio::test]
    async fn stable_id_routing_rewrites_and_compaction(#[case] count: i32) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-rw-{count}");
        let lsm_uri = format!("{tmp}/lsm-rw-{count}");
        let batches: Vec<_> = (0..count).map(|i| make_batch(i * 4, 4)).collect();
        // Rewrite on Flat to place row IDs 0, 1, 4, 5 into newly appended high fragment IDs,
        // then upgrade the second copy to external LSM (UpdateBuilder on external LSM itself
        // is tracked separately by `update_builder_on_external_lsm_matches_flat`).
        let flat = write_dataset(&flat_uri, batches.clone(), false).await;
        let lsm_base = write_dataset(&lsm_uri, batches, false).await;

        let flat = UpdateBuilder::new(Arc::new(flat))
            .update_where("id IN (0, 1, 4, 5)")
            .unwrap()
            .set("label", "'rewritten'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap()
            .new_dataset;
        let lsm = UpdateBuilder::new(Arc::new(lsm_base))
            .update_where("id IN (0, 1, 4, 5)")
            .unwrap()
            .set("label", "'rewritten'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap()
            .new_dataset;
        let mut lsm = Arc::try_unwrap(lsm).unwrap_or_else(|a| (*a).clone());
        lsm.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .unwrap();
        compact_frag_and_idx(&mut lsm).await;

        let ev = inspect_lsm_directory(&lsm).await;
        let frags = lsm.resolve_fragments().await.unwrap();
        let first_frag = frags.first().unwrap();
        let last_frag = frags.last().unwrap();
        let first_min_rid = load_row_id_sequence(&lsm, first_frag)
            .await
            .unwrap()
            .iter()
            .min()
            .unwrap();
        let last_min_rid = load_row_id_sequence(&lsm, last_frag)
            .await
            .unwrap()
            .iter()
            .min()
            .unwrap();
        assert!(
            last_frag.id > first_frag.id && first_min_rid == 0 && last_min_rid == 0,
            "expected tombstoned copy in first frag and rewritten copy in last frag: first=({}, min_rid={first_min_rid}) last=({}, min_rid={last_min_rid})",
            first_frag.id,
            last_frag.id
        );
        let addrs_check = row_ids_to_row_addrs(&lsm, &[0, 2]).await.unwrap();
        let live_frag_0 = addrs_check[0].unwrap() >> 32;
        let live_frag_2 = addrs_check[1].unwrap() >> 32;
        assert_eq!(live_frag_0, last_frag.id);
        assert_eq!(live_frag_2, first_frag.id);
        assert!(live_frag_0 > live_frag_2);
        let first_pack = ev.pack_ranges.first().unwrap();
        let last_pack = ev.pack_ranges.last().unwrap();
        assert!(last_pack.1 >= last_frag.id && first_pack.0 <= first_frag.id);
        drop(flat);
        drop(lsm);

        let query = vec![0u64, 0, 1, 2, 4, 6, (count * 4 - 1) as u64, 999_999];
        let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
        let state = Arc::new(CountingFaultState::default());
        let lsm_ds = open_counted_dataset(&lsm_uri, &state).await;
        let proj = lsm_ds.schema().project(&["id", "label"]).unwrap();
        let t_exec = reset_phase(&state, &lsm_ds);
        let lsm_batch = lsm_ds.take_rows(&query, proj.clone()).await.unwrap();
        let m_exec = capture_phase(&state, &lsm_ds, t_exec);
        let flat_batch = flat_ds.take_rows(&query, proj).await.unwrap();
        assert_eq!(lsm_batch, flat_batch);
        let expected_rw_packs = expected_candidate_l2_packs(&lsm_ds, &query).await;
        assert_eq!(m_exec.distinct_ssts, expected_rw_packs);
        if ev.pack_count > 3 {
            assert!(m_exec.distinct_ssts < ev.pack_count);
        }
        assert_eq!(
            row_ids_to_row_addrs(&lsm_ds, &query).await.unwrap(),
            row_ids_to_row_addrs(&flat_ds, &query).await.unwrap()
        );
    }

    #[rstest::rstest]
    #[case::frags_48(48)]
    #[case::frags_80(80)]
    #[tokio::test]
    async fn stable_id_duplicate_live_copies_rejected_flat_and_lsm(#[case] count: i32) {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-dup-{count}");
        let batches: Vec<_> = (0..count).map(|i| make_batch(i * 4, 4)).collect();
        let mut flat = write_dataset(&flat_uri, batches, false).await;

        let mut dup_manifest = flat.manifest.as_ref().clone();
        let dup_meta = dup_manifest.fragments[0].row_id_meta.clone();
        Arc::make_mut(&mut dup_manifest.fragments)[1].row_id_meta = dup_meta;
        flat.manifest = Arc::new(dup_manifest.clone());

        let flat_validate_err = flat.validate().await.unwrap_err();
        let flat_take_err = flat
            .take_rows(&[0], flat.schema().project(&["id"]).unwrap())
            .await
            .unwrap_err();
        assert!(
            flat_validate_err.to_string().contains("live in both"),
            "flat validate: {flat_validate_err}"
        );
        assert!(
            flat_take_err
                .to_string()
                .contains("live in multiple fragments"),
            "flat take: {flat_take_err}"
        );

        let store = flat.storage(None).await.unwrap();
        let base_path = lance_io::storage::Storage::from_uri(&flat_uri)
            .await
            .unwrap()
            .1;
        let lsm_manifest = cutover_flat_to_lsm(
            &store,
            &base_path,
            &dup_manifest,
            &[],
            dup_manifest.version + 1,
            2,
            &lsm_config_external(),
        )
        .await
        .unwrap();
        let mut lsm = flat.clone();
        lsm.manifest = Arc::new(lsm_manifest);
        let lsm_validate_err = lsm.validate().await.unwrap_err();
        let lsm_take_err = lsm
            .take_rows(&[0], lsm.schema().project(&["id"]).unwrap())
            .await
            .unwrap_err();
        assert!(
            lsm_validate_err.to_string().contains("live in both"),
            "lsm validate: {lsm_validate_err}"
        );
        assert!(
            lsm_take_err
                .to_string()
                .contains("live in multiple fragments"),
            "lsm take: {lsm_take_err}"
        );
        let row_addr_err = row_ids_to_row_addrs(&lsm, &[0]).await.unwrap_err();
        assert!(
            row_addr_err
                .to_string()
                .contains("live in multiple fragments"),
            "lsm row_ids_to_row_addrs: {row_addr_err}"
        );
    }

    #[tokio::test]
    async fn stable_id_routing_compaction_rewrite_merges_fragments() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-compact");
        let lsm_uri = format!("{tmp}/lsm-compact");
        let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
        let mut flat = write_dataset(&flat_uri, batches.clone(), false).await;
        let mut lsm = write_dataset(&lsm_uri, batches, true).await;
        flat.delete("id IN (0, 5, 250)").await.unwrap();
        lsm.delete("id IN (0, 5, 250)").await.unwrap();

        let opts = CompactionOptions {
            target_rows_per_fragment: 16,
            ..Default::default()
        };
        compact_files(&mut flat, opts.clone(), None).await.unwrap();
        compact_files(&mut lsm, opts, None).await.unwrap();
        compact_frag_and_idx(&mut lsm).await;

        let ev = inspect_lsm_directory(&lsm).await;
        let query = vec![0u64, 1, 5, 16, 128, 250, 255, 999_999];
        let proj = lsm.schema().project(&["id"]).unwrap();
        let lsm_ids = lsm.take_rows(&query, proj.clone()).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        let flat_ids = flat.take_rows(&query, proj).await.unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(lsm_ids, flat_ids);
        let addr_lsm = row_ids_to_row_addrs(&lsm, &query).await.unwrap();
        let addr_flat = row_ids_to_row_addrs(&flat, &query).await.unwrap();
        assert_eq!(addr_lsm.len(), addr_flat.len());
        assert_eq!(lsm_ids, vec![1, 16, 128, 255]);
        assert!(ev.pack_ranges[0].0 >= 64);
        assert_eq!(ev.pack_ranges[0].3, 253);
    }

    #[tokio::test]
    async fn update_builder_on_external_lsm_matches_flat() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let flat_uri = format!("{tmp}/flat-upd");
        let lsm_uri = format!("{tmp}/lsm-upd");
        let batches: Vec<_> = (0..16).map(|i| make_batch(i * 4, 4)).collect();
        let flat = write_dataset(&flat_uri, batches.clone(), false).await;
        let lsm = write_dataset(&lsm_uri, batches, true).await;

        let flat = UpdateBuilder::new(Arc::new(flat))
            .update_where("id IN (0, 1, 4, 5)")
            .unwrap()
            .set("label", "'rewritten'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap()
            .new_dataset;
        let lsm = UpdateBuilder::new(Arc::new(lsm))
            .update_where("id IN (0, 1, 4, 5)")
            .unwrap()
            .set("label", "'rewritten'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap()
            .new_dataset;

        let proj = flat.schema().project(&["id", "label"]).unwrap();
        let query = vec![0u64, 1, 2, 4, 5, 6, 63];
        assert_eq!(
            lsm.take_rows(&query, proj.clone()).await.unwrap(),
            flat.take_rows(&query, proj).await.unwrap()
        );
    }
}
