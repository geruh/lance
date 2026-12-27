// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Step 6 adversarial Manifest LSM test suite ("try to break it"):
//!
//! 1. Two concurrent writers at once across supported write pairs (`Append+Append`,
//!    `Append+Delete`, `Append+Rewrite`, `Delete+Delete` disjoint & overlapping,
//!    `Delete+Rewrite`, `Update+Append`, `CreateIndex+Append`, `Overwrite+Append`),
//!    comparing cold-reopened final rows & index queries against Flat with zero lost rows.
//! 2. Old versions after compaction AND cleanup (strictly on throwaway copies):
//!    retained versions remain readable with exact historical rows; cleaned versions
//!    fail cleanly without panicking or returning empty.
//! 3. Injected storage errors mid-read AND mid-commit via `BackendWrapper`:
//!    - Mid-read errors on `/_meta/sst/` and `/_meta/sb/` return `Err(...)` on every
//!      async read path (never panicking, never looking like an empty table).
//!    - Mid-commit errors on `/_meta/` return `Err(...)` and leave the table at its
//!      exact prior version and rows on cold reopen.
//! 4. Unsupported operations on LSM (e.g. `migrate_to_stable_row_ids`) fail clearly
//!    with `Error::NotSupported` and leave the table completely unchanged on cold reopen.

use std::collections::BTreeSet;
use std::path::Path as FsPath;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use chrono::{TimeDelta, Utc};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::CleanupPolicyBuilder;
use lance::dataset::optimize::{CompactionOptions, compact_files, plan_compaction};
use lance::dataset::scanner::SplitOptions;
use lance::dataset::statistics::DatasetStatisticsExt;
use lance::dataset::write::merge_insert::{MergeInsertBuilder, WhenMatched, WhenNotMatched};
use lance::dataset::write::update::UpdateBuilder;
use lance::dataset::{CommitBuilder, InsertBuilder, ProjectionRequest, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance_arrow::FixedSizeListArrayExt;
use lance_core::utils::tempfile::TempStrDir;
use lance_core::{Error, ROW_ID};
use lance_index::IndexType;
use lance_index::scalar::{
    BuiltinIndexType, FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams,
};
use lance_io::storage::{
    BackendWrapper, CopyOptions, Error as StorageError, GetOptions, GetResult, ListResult,
    MultipartUpload, ObjectMeta, PaginatedListOptions, PaginatedListResult, Path as StorePath,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result as OSResult,
    StorageBackend, StorageParams,
};
use lance_linalg::distance::MetricType;
use lance_table::format::LsmDomain;
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig, SstCache};
use lance_table_runtime::MissingRowPolicy;
use rstest::rstest;
use tokio::sync::Barrier;

const DIM: usize = 8;
const ROWS_PER_FRAG: i32 = 12;
const NUM_INDEXED_FRAGS: i32 = 8;

fn lsm_config_multipack() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }
}

fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("tag", DataType::Int32, false),
        ArrowField::new("bucket", DataType::Int32, false),
        ArrowField::new("text", DataType::Utf8, false),
        ArrowField::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                DIM as i32,
            ),
            false,
        ),
    ]))
}

fn make_batch(start_id: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start_id..start_id + count).collect();
    let tags: Vec<i32> = ids.iter().map(|i| i.rem_euclid(6)).collect();
    let buckets: Vec<i32> = ids.iter().map(|i| i / ROWS_PER_FRAG).collect();
    let texts: Vec<String> = ids
        .iter()
        .map(|i| {
            let pad_len = (i.rem_euclid(53) + 1) as usize;
            let extra = (0..pad_len)
                .map(|k| format!("tok{k}x{i}"))
                .collect::<Vec<_>>()
                .join(" ");
            let rare = if i % 2 == 0 { "photon" } else { "quartz" };
            format!("lance rust {rare} doc{i} grp{} {extra}", i.rem_euclid(6))
        })
        .collect();
    let vals: Vec<f32> = ids
        .iter()
        .flat_map(|i| {
            let base = *i as f32;
            (0..DIM).map(move |d| base * 0.13 + (d as f32) * 0.07 + ((base * 0.017).sin() * 0.001))
        })
        .collect();
    let vec_arr =
        FixedSizeListArray::try_new_from_values(Float32Array::from(vals), DIM as i32).unwrap();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(tags)),
            Arc::new(Int32Array::from(buckets)),
            Arc::new(StringArray::from(texts)),
            Arc::new(vec_arr),
        ],
    )
    .unwrap()
}

fn query_vec_for_id(target_id: i32) -> Float32Array {
    let base = target_id as f32;
    let vals: Vec<f32> = (0..DIM)
        .map(|d| base * 0.13 + (d as f32) * 0.07 + ((base * 0.017).sin() * 0.001))
        .collect();
    Float32Array::from(vals)
}

fn copy_dir_recursive(src: &FsPath, dst: &FsPath) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&src_path, &dst_path);
        } else {
            std::fs::copy(&src_path, &dst_path).unwrap();
        }
    }
}

async fn open_cold(uri: &str) -> Dataset {
    let session = Session::new(0, 0, Default::default())
        .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)));
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(session))
        .load()
        .await
        .unwrap();
    if ds.is_manifest_lsm() {
        assert!(
            ds.manifest().fragments.is_empty(),
            "cold LSM handle must not eagerly hydrate manifest.fragments"
        );
    }
    ds
}

async fn open_cold_version(uri: &str, version: u64) -> lance::Result<Dataset> {
    let session = Session::new(0, 0, Default::default())
        .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)));
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(session))
        .with_version(version)
        .load()
        .await
}

struct AdversarialPair {
    _flat_dir: TempStrDir,
    _lsm_dir: TempStrDir,
    flat_uri: String,
    lsm_uri: String,
}

async fn build_pair(stable_row_ids: bool) -> AdversarialPair {
    let flat_dir = TempStrDir::default();
    let lsm_dir = TempStrDir::default();
    let flat_uri = flat_dir.as_str().to_string();
    let lsm_uri = lsm_dir.as_str().to_string();

    let s = schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, ROWS_PER_FRAG))], s.clone()),
        &flat_uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    for f in 1..NUM_INDEXED_FRAGS {
        ds = Dataset::write(
            RecordBatchIterator::new(
                vec![Ok(make_batch(f * ROWS_PER_FRAG, ROWS_PER_FRAG))],
                s.clone(),
            ),
            &flat_uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }

    ds.create_index(
        &["vec"],
        IndexType::Vector,
        Some("vec_idx".into()),
        &VectorIndexParams::ivf_flat(4, MetricType::L2),
        true,
    )
    .await
    .unwrap();
    ds.create_index(
        &["tag"],
        IndexType::Scalar,
        Some("tag_idx".into()),
        &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
        true,
    )
    .await
    .unwrap();
    ds.create_index(
        &["text"],
        IndexType::Inverted,
        Some("fts_idx".into()),
        &InvertedIndexParams::default(),
        true,
    )
    .await
    .unwrap();

    ds.delete("id IN (1, 13, 25, 49)").await.unwrap();
    // Append one unindexed tail fragment before upgrading LSM so L2 packs cover both indexed & unindexed.
    Dataset::write(
        RecordBatchIterator::new(
            vec![Ok(make_batch(
                NUM_INDEXED_FRAGS * ROWS_PER_FRAG,
                ROWS_PER_FRAG,
            ))],
            s.clone(),
        ),
        &flat_uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    // Clone directory identically so Flat and LSM start with identical data files & indexes.
    copy_dir_recursive(FsPath::new(&flat_uri), FsPath::new(&lsm_uri));
    let mut lsm = open_cold(&lsm_uri).await;
    lsm.upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
        .await
        .unwrap();
    assert!(lsm.is_manifest_lsm());

    // Append one more tail fragment to BOTH so LSM has >= 3 L2 packs + live L0 tail.
    for uri in [&flat_uri, &lsm_uri] {
        Dataset::write(
            RecordBatchIterator::new(
                vec![Ok(make_batch(
                    (NUM_INDEXED_FRAGS + 1) * ROWS_PER_FRAG,
                    ROWS_PER_FRAG,
                ))],
                s.clone(),
            ),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }

    AdversarialPair {
        _flat_dir: flat_dir,
        _lsm_dir: lsm_dir,
        flat_uri,
        lsm_uri,
    }
}

async fn cold_row_set(uri: &str) -> BTreeSet<(i32, i32, i32)> {
    let ds = open_cold(uri).await;
    let mut s = ds.scan();
    s.project(&["id", "tag", "bucket"]).unwrap();
    let batches: Vec<RecordBatch> = s
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = BTreeSet::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
        let tags = b.column_by_name("tag").unwrap().as_primitive::<Int32Type>();
        let buckets = b
            .column_by_name("bucket")
            .unwrap()
            .as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            assert!(
                out.insert((ids.value(i), tags.value(i), buckets.value(i))),
                "duplicate row id {} detected in {uri}",
                ids.value(i)
            );
        }
    }
    out
}

async fn cold_row_set_at_version(uri: &str, version: u64) -> BTreeSet<(i32, i32, i32)> {
    let ds = open_cold_version(uri, version).await.unwrap();
    let mut s = ds.scan();
    s.project(&["id", "tag", "bucket"]).unwrap();
    let batches: Vec<RecordBatch> = s
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = BTreeSet::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
        let tags = b.column_by_name("tag").unwrap().as_primitive::<Int32Type>();
        let buckets = b
            .column_by_name("bucket")
            .unwrap()
            .as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            out.insert((ids.value(i), tags.value(i), buckets.value(i)));
        }
    }
    out
}

async fn assert_cold_parity_set_and_queries(flat_uri: &str, lsm_uri: &str, ctx: &str) {
    let flat_rows = cold_row_set(flat_uri).await;
    let lsm_rows = cold_row_set(lsm_uri).await;
    assert_eq!(flat_rows, lsm_rows, "[{ctx}] cold row-set mismatch");

    let flat_cnt = open_cold(flat_uri).await.count_rows(None).await.unwrap();
    let lsm_cnt = open_cold(lsm_uri).await.count_rows(None).await.unwrap();
    assert_eq!(flat_cnt, lsm_cnt, "[{ctx}] count_rows(None) mismatch");

    let flat_fcnt = open_cold(flat_uri)
        .await
        .count_rows(Some("tag = 2".into()))
        .await
        .unwrap();
    let lsm_fcnt = open_cold(lsm_uri)
        .await
        .count_rows(Some("tag = 2".into()))
        .await
        .unwrap();
    assert_eq!(flat_fcnt, lsm_fcnt, "[{ctx}] count_rows(tag = 2) mismatch");

    let q = query_vec_for_id(40);
    let extract_ids = |batches: &[RecordBatch]| -> Vec<i32> {
        batches
            .iter()
            .flat_map(|b| {
                let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
                (0..b.num_rows()).map(move |i| ids.value(i))
            })
            .collect()
    };
    let flat_vec = {
        let ds = open_cold(flat_uri).await;
        let mut s = ds.scan();
        s.project(&["id"])
            .unwrap()
            .filter("tag = 2")
            .unwrap()
            .nearest("vec", &q, 6)
            .unwrap()
            .prefilter(true);
        extract_ids(
            &s.try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        )
    };
    let lsm_vec = {
        let ds = open_cold(lsm_uri).await;
        let mut s = ds.scan();
        s.project(&["id"])
            .unwrap()
            .filter("tag = 2")
            .unwrap()
            .nearest("vec", &q, 6)
            .unwrap()
            .prefilter(true);
        extract_ids(
            &s.try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        )
    };
    assert_eq!(
        flat_vec, lsm_vec,
        "[{ctx}] cold filtered vector search mismatch"
    );
}

// =============================================================================
// Fault-Injecting BackendWrapper (mid-read & mid-commit storage failures)
// =============================================================================

#[derive(Debug, Default)]
struct FaultConfig {
    fail_get_substring: Mutex<Option<String>>,
    fail_put_substrings: Mutex<Vec<String>>,
    fail_put_once: AtomicBool,
    injected_get_errors: AtomicUsize,
    injected_put_errors: AtomicUsize,
}

impl FaultConfig {
    fn fail_gets_matching(needle: &str) -> Arc<Self> {
        Arc::new(Self {
            fail_get_substring: Mutex::new(Some(needle.to_string())),
            ..Default::default()
        })
    }

    fn fail_all_puts_matching(needles: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            fail_put_substrings: Mutex::new(needles.iter().map(|s| s.to_string()).collect()),
            fail_put_once: AtomicBool::new(false),
            ..Default::default()
        })
    }

    fn fail_next_put_matching(needle: &str) -> Arc<Self> {
        Arc::new(Self {
            fail_put_substrings: Mutex::new(vec![needle.to_string()]),
            fail_put_once: AtomicBool::new(true),
            ..Default::default()
        })
    }

    fn should_fail_get(&self, path: &str) -> bool {
        let guard = self.fail_get_substring.lock().unwrap();
        if guard.as_deref().is_some_and(|n| path.contains(n)) {
            self.injected_get_errors.fetch_add(1, Ordering::SeqCst);
            true
        } else {
            false
        }
    }

    fn should_fail_put(&self, path: &str) -> bool {
        let guard = self.fail_put_substrings.lock().unwrap();
        let matched = guard.iter().any(|n| path.contains(n.as_str()));
        if !matched {
            return false;
        }
        if self.fail_put_once.load(Ordering::SeqCst) {
            if self.fail_put_once.swap(false, Ordering::SeqCst) {
                self.injected_put_errors.fetch_add(1, Ordering::SeqCst);
                return true;
            }
            return false;
        }
        self.injected_put_errors.fetch_add(1, Ordering::SeqCst);
        true
    }
}

#[derive(Debug)]
struct FaultBackend {
    inner: Arc<dyn StorageBackend>,
    cfg: Arc<FaultConfig>,
}

impl std::fmt::Display for FaultBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "FaultBackend({})", self.inner)
    }
}

#[async_trait::async_trait]
impl StorageBackend for FaultBackend {
    async fn put_opts(
        &self,
        location: &StorePath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        let s = location.as_ref();
        if self.cfg.should_fail_put(s) {
            return Err(StorageError::Generic {
                store: "FaultBackend",
                source: format!("injected mid-commit PUT failure on {s}").into(),
            });
        }
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StorePath,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        let s = location.as_ref();
        if self.cfg.should_fail_put(s) {
            return Err(StorageError::Generic {
                store: "FaultBackend",
                source: format!("injected mid-commit multipart PUT failure on {s}").into(),
            });
        }
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &StorePath, options: GetOptions) -> OSResult<GetResult> {
        let s = location.as_ref();
        if self.cfg.should_fail_get(s) {
            return Err(StorageError::Generic {
                store: "FaultBackend",
                source: format!("injected mid-read GET failure on {s}").into(),
            });
        }
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &StorePath,
        ranges: &[std::ops::Range<u64>],
    ) -> OSResult<Vec<bytes::Bytes>> {
        let s = location.as_ref();
        if self.cfg.should_fail_get(s) {
            return Err(StorageError::Generic {
                store: "FaultBackend",
                source: format!("injected mid-read GET_RANGES failure on {s}").into(),
            });
        }
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OSResult<StorePath>>,
    ) -> BoxStream<'static, OSResult<StorePath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&StorePath>) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&StorePath>,
        offset: &StorePath,
    ) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&StorePath>) -> OSResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> OSResult<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn copy_opts(&self, from: &StorePath, to: &StorePath, opts: CopyOptions) -> OSResult<()> {
        let s = to.as_ref();
        if self.cfg.should_fail_put(s) {
            return Err(StorageError::Generic {
                store: "FaultBackend",
                source: format!("injected mid-commit COPY failure on {s}").into(),
            });
        }
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(
        &self,
        from: &StorePath,
        to: &StorePath,
        opts: RenameOptions,
    ) -> OSResult<()> {
        let s = to.as_ref();
        if self.cfg.should_fail_put(s) {
            return Err(StorageError::Generic {
                store: "FaultBackend",
                source: format!("injected mid-commit RENAME failure on {s}").into(),
            });
        }
        self.inner.rename_opts(from, to, opts).await
    }
}

#[derive(Debug)]
struct FaultWrapper {
    cfg: Arc<FaultConfig>,
}

impl BackendWrapper for FaultWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn StorageBackend>,
    ) -> Arc<dyn StorageBackend> {
        Arc::new(FaultBackend {
            inner: original,
            cfg: self.cfg.clone(),
        })
    }
}

async fn open_cold_with_fault(uri: &str, cfg: Arc<FaultConfig>) -> lance::Result<Dataset> {
    let session = Session::new(0, 0, Default::default())
        .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)));
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(session))
        .with_store_params(StorageParams {
            backend_wrappers: vec![Arc::new(FaultWrapper { cfg })],
            ..Default::default()
        })
        .load()
        .await
}

// =============================================================================
// 1. Concurrent Writers (all supported pairs, deterministic same-base overlap)
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_append_append(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds_a = Arc::new(open_cold(uri).await);
        let ds_b = Arc::new(open_cold(uri).await);
        assert_eq!(ds_a.version().version, ds_b.version().version);

        // Both prepare uncommitted Append transactions against the exact same base version,
        // then race `CommitBuilder::execute` behind a barrier.
        let tx_a = InsertBuilder::new(ds_a.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(300, 10)])
            .await
            .unwrap();
        let tx_b = InsertBuilder::new(ds_b.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(400, 10)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let (res_a, res_b) = tokio::join!(
            async move {
                b1.wait().await;
                CommitBuilder::new(ds_a).execute(tx_a).await
            },
            async move {
                b2.wait().await;
                CommitBuilder::new(ds_b).execute(tx_b).await
            }
        );
        res_a.expect("writer A append must succeed");
        res_b.expect("writer B append must succeed");
    }

    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Append+Append(stable={stable_row_ids})"),
    )
    .await;
    let rows = cold_row_set(&pair.lsm_uri).await;
    assert!(rows.iter().any(|(id, _, _)| *id == 305));
    assert!(rows.iter().any(|(id, _, _)| *id == 405));
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_append_delete(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds_append = Arc::new(open_cold(uri).await);
        let mut ds_delete = open_cold(uri).await;
        assert_eq!(ds_append.version().version, ds_delete.version().version);

        let tx_append = InsertBuilder::new(ds_append.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(310, 12)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let (res_a, res_b) = tokio::join!(
            async move {
                b1.wait().await;
                CommitBuilder::new(ds_append).execute(tx_append).await
            },
            async move {
                b2.wait().await;
                ds_delete.delete("id IN (2, 14, 74)").await
            }
        );
        res_a.expect("concurrent append must succeed");
        res_b.expect("concurrent delete must succeed");
    }

    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Append+Delete(stable={stable_row_ids})"),
    )
    .await;
    let rows = cold_row_set(&pair.lsm_uri).await;
    assert!(rows.iter().any(|(id, _, _)| *id == 315));
    assert!(!rows.iter().any(|(id, _, _)| matches!(*id, 2 | 14 | 74)));
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_append_rewrite(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;
    let opts = CompactionOptions {
        target_rows_per_fragment: 40,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.05,
        num_threads: Some(1),
        ..Default::default()
    };

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds_append = Arc::new(open_cold(uri).await);
        let mut ds_compact = open_cold(uri).await;
        assert_eq!(ds_append.version().version, ds_compact.version().version);

        let tx_append = InsertBuilder::new(ds_append.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(320, 12)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let compact_opts = opts.clone();
        let (res_a, res_b) = tokio::join!(
            async move {
                b1.wait().await;
                CommitBuilder::new(ds_append).execute(tx_append).await
            },
            async move {
                b2.wait().await;
                compact_files(&mut ds_compact, compact_opts, None).await
            }
        );
        res_a.expect("concurrent append with rewrite must succeed");
        res_b.expect("concurrent rewrite with append must succeed");
    }

    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Append+Rewrite(stable={stable_row_ids})"),
    )
    .await;
    let rows = cold_row_set(&pair.lsm_uri).await;
    assert!(rows.iter().any(|(id, _, _)| *id == 325));
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_delete_delete(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    // Disjoint + overlapping concurrent deletes from the exact same base version.
    for (pred_a, pred_b, label) in [
        ("id IN (2, 4)", "id IN (62, 64)", "disjoint"),
        ("id IN (8, 10)", "id IN (10, 14)", "overlapping"),
    ] {
        for uri in [&pair.flat_uri, &pair.lsm_uri] {
            let mut ds_a = open_cold(uri).await;
            let mut ds_b = open_cold(uri).await;
            assert_eq!(ds_a.version().version, ds_b.version().version);
            let barrier = Arc::new(Barrier::new(2));
            let b1 = barrier.clone();
            let b2 = barrier.clone();
            let (res_a, res_b) = tokio::join!(
                async move {
                    b1.wait().await;
                    ds_a.delete(pred_a).await
                },
                async move {
                    b2.wait().await;
                    ds_b.delete(pred_b).await
                }
            );
            res_a.unwrap_or_else(|e| panic!("delete A ({label}) failed: {e}"));
            res_b.unwrap_or_else(|e| panic!("delete B ({label}) failed: {e}"));
        }
        assert_cold_parity_set_and_queries(
            &pair.flat_uri,
            &pair.lsm_uri,
            &format!("Delete+Delete-{label}(stable={stable_row_ids})"),
        )
        .await;
    }
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_delete_rewrite(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;
    let opts = CompactionOptions {
        target_rows_per_fragment: 40,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.05,
        num_threads: Some(1),
        ..Default::default()
    };

    // Deterministic overlap: compact plans against base v0, then delete commits v0+1 on
    // fragment 0 (which compaction is rewriting), then compaction tries to commit!
    // Verify Flat and LSM produce the exact same conflict/success outcome AND identical rows.
    let mut outcomes = Vec::new();
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds_compact = open_cold(uri).await;
        let plan = lance::dataset::optimize::plan_compaction(&ds_compact, &opts)
            .await
            .unwrap();
        let mut results = Vec::new();
        for task in plan.compaction_tasks() {
            results.push(task.execute(&ds_compact).await.unwrap());
        }

        // Concurrent delete lands FIRST on fragment 0 while compaction was in flight!
        let mut ds_del = open_cold(uri).await;
        ds_del.delete("id = 2").await.unwrap();

        let commit_res = lance::dataset::optimize::commit_compaction(
            &mut ds_compact,
            results,
            Arc::new(lance::dataset::index::DatasetIndexRemapperOptions::default()),
            &opts,
        )
        .await;
        outcomes.push(commit_res.is_ok());
    }

    assert_eq!(
        outcomes[0], outcomes[1],
        "Delete+Rewrite conflict outcome mismatch (stable={stable_row_ids}): flat_ok={} lsm_ok={}",
        outcomes[0], outcomes[1]
    );
    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Delete+Rewrite(stable={stable_row_ids})"),
    )
    .await;
    // Row id=2 must NEVER resurrect after delete!
    assert!(
        !cold_row_set(&pair.lsm_uri)
            .await
            .iter()
            .any(|(id, _, _)| *id == 2)
    );
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_update_append(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds_upd = Arc::new(open_cold(uri).await);
        let ds_app = Arc::new(open_cold(uri).await);
        assert_eq!(ds_upd.version().version, ds_app.version().version);

        let tx_app = InsertBuilder::new(ds_app.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(350, 10)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let (res_upd, res_app) = tokio::join!(
            async move {
                b1.wait().await;
                UpdateBuilder::new(ds_upd)
                    .update_where("id IN (4, 16)")
                    .unwrap()
                    .set("bucket", "bucket + 500")
                    .unwrap()
                    .build()
                    .unwrap()
                    .execute()
                    .await
            },
            async move {
                b2.wait().await;
                CommitBuilder::new(ds_app).execute(tx_app).await
            }
        );
        res_upd.expect("concurrent update must succeed");
        res_app.expect("concurrent append must succeed");
    }

    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Update+Append(stable={stable_row_ids})"),
    )
    .await;
    let rows = cold_row_set(&pair.lsm_uri).await;
    assert!(rows.iter().any(|(id, _, _)| *id == 355));
    assert!(rows.iter().any(|(id, _, b)| *id == 4 && *b == 500));
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_create_index_append(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds_idx = open_cold(uri).await;
        let ds_app = Arc::new(open_cold(uri).await);
        assert_eq!(ds_idx.version().version, ds_app.version().version);

        let tx_app = InsertBuilder::new(ds_app.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(360, 10)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let (res_idx, res_app) = tokio::join!(
            async move {
                b1.wait().await;
                ds_idx
                    .create_index(
                        &["id"],
                        IndexType::Scalar,
                        Some("id_idx".into()),
                        &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
                        true,
                    )
                    .await
            },
            async move {
                b2.wait().await;
                CommitBuilder::new(ds_app).execute(tx_app).await
            }
        );
        res_idx.expect("concurrent create_index must succeed");
        res_app.expect("concurrent append must succeed");
    }

    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("CreateIndex+Append(stable={stable_row_ids})"),
    )
    .await;
    // Verify cold indexed lookup on newly created `id_idx` sees appended row too!
    let flat_hit = open_cold(&pair.flat_uri)
        .await
        .count_rows(Some("id = 365".into()))
        .await
        .unwrap();
    let lsm_hit = open_cold(&pair.lsm_uri)
        .await
        .count_rows(Some("id = 365".into()))
        .await
        .unwrap();
    assert_eq!(flat_hit, 1);
    assert_eq!(flat_hit, lsm_hit);
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_overwrite_append(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    // Deterministic conflict order: Append prepares against base v0, Overwrite commits first,
    // then stale Append attempts to commit against v0 with max_retries=0.
    // Flat and LSM must return the exact same conflict outcome and identical post-state!
    let mut append_results = Vec::new();
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds_app = Arc::new(open_cold(uri).await);
        let tx_app = InsertBuilder::new(ds_app.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(380, 10)])
            .await
            .unwrap();

        // Overwrite lands first.
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(900, 18))], schema()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Overwrite,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();

        // Now stale Append tries to commit against pre-overwrite base version.
        let res = CommitBuilder::new(ds_app)
            .with_max_retries(0)
            .execute(tx_app)
            .await;
        append_results.push(res);
    }

    assert!(
        append_results[0].is_err(),
        "Flat stale Append after Overwrite should conflict"
    );
    assert!(
        append_results[1].is_err(),
        "LSM stale Append after Overwrite should conflict"
    );
    assert_eq!(
        cold_row_set(&pair.flat_uri).await,
        cold_row_set(&pair.lsm_uri).await,
        "post-Overwrite conflict cold rows mismatch (stable={stable_row_ids})"
    );
    assert_eq!(cold_row_set(&pair.lsm_uri).await.len(), 18);
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_merge_insert_append(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;
    let src_batch = make_batch(390, 6);

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds_merge = Arc::new(open_cold(uri).await);
        let ds_app = Arc::new(open_cold(uri).await);
        assert_eq!(ds_merge.version().version, ds_app.version().version);

        let tx_app = InsertBuilder::new(ds_app.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(410, 8)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let batch = src_batch.clone();
        let (res_m, res_a) = tokio::join!(
            async move {
                b1.wait().await;
                let mut builder = MergeInsertBuilder::try_new(ds_merge, vec!["id".into()]).unwrap();
                builder
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::InsertAll);
                let job = builder.try_build().unwrap();
                let reader = RecordBatchIterator::new(vec![Ok(batch)], schema());
                job.execute_reader(Box::new(reader)).await
            },
            async move {
                b2.wait().await;
                CommitBuilder::new(ds_app).execute(tx_app).await
            }
        );
        res_m.expect("concurrent merge_insert must succeed");
        res_a.expect("concurrent append with merge_insert must succeed");
    }

    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("MergeInsert+Append(stable={stable_row_ids})"),
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_concurrent_update_config_append(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds_cfg = open_cold(uri).await;
        let ds_app = Arc::new(open_cold(uri).await);
        assert_eq!(ds_cfg.version().version, ds_app.version().version);

        let tx_app = InsertBuilder::new(ds_app.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(430, 6)])
            .await
            .unwrap();

        let barrier = Arc::new(Barrier::new(2));
        let b1 = barrier.clone();
        let b2 = barrier.clone();
        let (res_c, res_a) = tokio::join!(
            async move {
                b1.wait().await;
                ds_cfg.update_config([("adv.key", Some("adv.val"))]).await
            },
            async move {
                b2.wait().await;
                CommitBuilder::new(ds_app).execute(tx_app).await
            }
        );
        res_c.expect("concurrent update_config must succeed");
        res_a.expect("concurrent append with update_config must succeed");
    }

    assert_eq!(
        open_cold(&pair.flat_uri).await.config().get("adv.key"),
        open_cold(&pair.lsm_uri).await.config().get("adv.key"),
    );
    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("UpdateConfig+Append(stable={stable_row_ids})"),
    )
    .await;
}

// =============================================================================
// 2. Old Versions After Compaction AND Cleanup (Strictly on Throwaway Copies!)
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_old_versions_after_compaction_and_cleanup(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;

    let flat_v_pre = open_cold(&pair.flat_uri).await.version().version;
    let lsm_v_pre = open_cold(&pair.lsm_uri).await.version().version;

    // 1. Compaction on both
    let compact_opts = CompactionOptions {
        target_rows_per_fragment: 40,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.05,
        num_threads: Some(1),
        ..Default::default()
    };
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
        compact_files(&mut ds, compact_opts.clone(), None)
            .await
            .unwrap();
    }
    let flat_v_compact = open_cold(&pair.flat_uri).await.version().version;
    let lsm_v_compact = open_cold(&pair.lsm_uri).await.version().version;

    // 2. Post-compaction Append
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(600, 12))], schema()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }
    let flat_v_post = open_cold(&pair.flat_uri).await.version().version;
    let lsm_v_post = open_cold(&pair.lsm_uri).await.version().version;

    // 3. Overwrite to create latest version
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(700, 18))], schema()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Overwrite,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    }
    let flat_v_latest = open_cold(&pair.flat_uri).await.version().version;
    let lsm_v_latest = open_cold(&pair.lsm_uri).await.version().version;

    // Before cleanup: EVERY historical version opens COLD and matches Flat 100%!
    let expected_pre = cold_row_set_at_version(&pair.flat_uri, flat_v_pre).await;
    let expected_compact = cold_row_set_at_version(&pair.flat_uri, flat_v_compact).await;
    let expected_post = cold_row_set_at_version(&pair.flat_uri, flat_v_post).await;
    let expected_latest = cold_row_set_at_version(&pair.flat_uri, flat_v_latest).await;

    assert_eq!(
        expected_pre,
        cold_row_set_at_version(&pair.lsm_uri, lsm_v_pre).await,
        "pre-cleanup v_pre mismatch"
    );
    assert_eq!(
        expected_compact,
        cold_row_set_at_version(&pair.lsm_uri, lsm_v_compact).await,
        "pre-cleanup v_compact mismatch"
    );
    assert_eq!(
        expected_post,
        cold_row_set_at_version(&pair.lsm_uri, lsm_v_post).await,
        "pre-cleanup v_post mismatch"
    );
    assert_eq!(
        expected_latest,
        cold_row_set_at_version(&pair.lsm_uri, lsm_v_latest).await,
        "pre-cleanup v_latest mismatch"
    );

    // Partial cleanup on THROWAWAY COPY #1: expire versions 1..v_compact, retain v_compact..=v_latest.
    let flat_partial = TempStrDir::default();
    let lsm_partial = TempStrDir::default();
    copy_dir_recursive(
        FsPath::new(&pair.flat_uri),
        FsPath::new(flat_partial.as_str()),
    );
    copy_dir_recursive(
        FsPath::new(&pair.lsm_uri),
        FsPath::new(lsm_partial.as_str()),
    );

    let flat_partial_policy = CleanupPolicyBuilder::default()
        .versions((1..flat_v_compact).collect())
        .unwrap()
        .delete_unverified(true)
        .build();
    let lsm_partial_policy = CleanupPolicyBuilder::default()
        .versions((1..lsm_v_compact).collect())
        .unwrap()
        .delete_unverified(true)
        .build();

    let flat_rep = open_cold(flat_partial.as_str())
        .await
        .cleanup(flat_partial_policy)
        .execute_with_report()
        .await
        .unwrap();
    let lsm_rep = open_cold(lsm_partial.as_str())
        .await
        .cleanup(lsm_partial_policy)
        .execute_with_report()
        .await
        .unwrap();
    assert_eq!(flat_rep.stats.failed_deletes, 0);
    assert_eq!(lsm_rep.stats.failed_deletes, 0);

    // Retained versions must still open COLD and return exact historical rows!
    assert_eq!(
        expected_compact,
        cold_row_set_at_version(lsm_partial.as_str(), lsm_v_compact).await,
        "post-partial-cleanup v_compact mismatch"
    );
    assert_eq!(
        expected_post,
        cold_row_set_at_version(lsm_partial.as_str(), lsm_v_post).await,
        "post-partial-cleanup v_post mismatch"
    );
    assert_eq!(
        expected_latest,
        cold_row_set_at_version(lsm_partial.as_str(), lsm_v_latest).await,
        "post-partial-cleanup v_latest mismatch"
    );
    // Cleaned pre-compaction version must fail cleanly with Err (no panic, not empty)!
    assert!(
        open_cold_version(flat_partial.as_str(), flat_v_pre)
            .await
            .is_err(),
        "cleaned Flat v_pre must error"
    );
    assert!(
        open_cold_version(lsm_partial.as_str(), lsm_v_pre)
            .await
            .is_err(),
        "cleaned LSM v_pre must error"
    );

    // Full cleanup on THROWAWAY COPY #2: retain ONLY v_latest.
    let flat_full = TempStrDir::default();
    let lsm_full = TempStrDir::default();
    copy_dir_recursive(FsPath::new(&pair.flat_uri), FsPath::new(flat_full.as_str()));
    copy_dir_recursive(FsPath::new(&pair.lsm_uri), FsPath::new(lsm_full.as_str()));

    let full_policy = CleanupPolicyBuilder::default()
        .before_timestamp(Utc::now() + TimeDelta::days(1))
        .delete_unverified(true)
        .build();
    open_cold(flat_full.as_str())
        .await
        .cleanup(full_policy.clone())
        .execute_with_report()
        .await
        .unwrap();
    open_cold(lsm_full.as_str())
        .await
        .cleanup(full_policy)
        .execute_with_report()
        .await
        .unwrap();

    assert_eq!(
        expected_latest,
        cold_row_set(lsm_full.as_str()).await,
        "post-full-cleanup v_latest mismatch"
    );
    for expired in [lsm_v_pre, lsm_v_compact, lsm_v_post] {
        assert!(
            open_cold_version(lsm_full.as_str(), expired).await.is_err(),
            "expired LSM version {expired} must fail cleanly after full cleanup"
        );
    }
}

// =============================================================================
// 3. Injected Storage Errors Mid-Read AND Mid-Commit
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_injected_mid_read_storage_error(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;
    let lsm_uri = pair.lsm_uri.clone();

    // Capture a real live `_rowid` and prior version before fault injection.
    let sample_row_id = {
        let ds = open_cold(&lsm_uri).await;
        let mut s = ds.scan();
        s.project(&["id"])
            .unwrap()
            .with_row_id()
            .limit(Some(1), Some(40))
            .unwrap();
        let batches: Vec<RecordBatch> = s
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        batches[0]
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>()
            .value(0)
    };
    let current_v = open_cold(&lsm_uri).await.version().version;
    let prev_v = current_v - 1;
    let proj = ProjectionRequest::from_columns(["id", "tag"], open_cold(&lsm_uri).await.schema());
    let q = query_vec_for_id(40);

    // 3a. Superblock read failure (`/_meta/sb/`): opening or reading MUST error cleanly!
    {
        let sb_cfg = FaultConfig::fail_gets_matching("/_meta/sb/");
        let open_res = open_cold_with_fault(&lsm_uri, sb_cfg.clone()).await;
        match open_res {
            Err(_) => assert!(
                sb_cfg.injected_get_errors.load(Ordering::SeqCst) > 0,
                "expected injected superblock GET error"
            ),
            Ok(ds) => {
                // If open defers superblock read, scanning MUST return Err (never empty!).
                let scan_res = async {
                    let stream = ds.scan().try_into_stream().await?;
                    stream.try_collect::<Vec<_>>().await
                }
                .await;
                assert!(
                    scan_res.is_err(),
                    "superblock GET failure must error on scan (never return empty)"
                );
                assert!(sb_cfg.injected_get_errors.load(Ordering::SeqCst) > 0);
            }
        }
    }

    // 3b. SST pack read failure (`/_meta/sst/`): EVERY async read API MUST return Err
    // (never panic, never look like an empty table)!
    let sst_fail_case = |label: &str, res_is_err: bool, cfg: &FaultConfig| {
        assert!(
            res_is_err,
            "[{label}] (stable={stable_row_ids}) mid-read /_meta/sst/ failure did NOT return Err!"
        );
        assert!(
            cfg.injected_get_errors.load(Ordering::SeqCst) > 0,
            "[{label}] (stable={stable_row_ids}) failed without hitting injected /_meta/sst/ fault"
        );
    };

    // Plain scan
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = async {
            let s = ds.scan().try_into_stream().await?;
            s.try_collect::<Vec<_>>().await
        }
        .await;
        sst_fail_case("plain_scan", res.is_err(), &cfg);
    }

    // Indexed filtered scan
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = async {
            let mut s = ds.scan();
            s.filter("tag = 2")?;
            let stream = s.try_into_stream().await?;
            stream.try_collect::<Vec<_>>().await
        }
        .await;
        sst_fail_case("filtered_scan", res.is_err(), &cfg);
    }

    // Filtered count_rows
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds.count_rows(Some("tag = 2".into())).await;
        sst_fail_case("count_rows_filtered", res.is_err(), &cfg);
    }

    // take by offset
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds.take(&[0, 50], proj.clone()).await;
        sst_fail_case("take_by_offset", res.is_err(), &cfg);
    }

    // take_rows by row ID
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds.take_rows(&[sample_row_id], proj.clone()).await;
        sst_fail_case("take_rows_by_id", res.is_err(), &cfg);
    }

    // Filtered vector search
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = async {
            let mut s = ds.scan();
            s.filter("tag = 2")?;
            s.nearest("vec", &q, 6)?.prefilter(true);
            let stream = s.try_into_stream().await?;
            stream.try_collect::<Vec<_>>().await
        }
        .await;
        sst_fail_case("vector_search", res.is_err(), &cfg);
    }

    // Filtered FTS search
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = async {
            let mut s = ds.scan();
            s.filter("tag = 2")?;
            s.full_text_search(FullTextSearchQuery::new("lance photon".into()))?
                .prefilter(true)
                .limit(Some(5), None)?;
            let stream = s.try_into_stream().await?;
            stream.try_collect::<Vec<_>>().await
        }
        .await;
        sst_fail_case("fts_search", res.is_err(), &cfg);
    }

    // plan_splits
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds
            .scan()
            .plan_splits(&SplitOptions {
                max_rows: Some(15),
                max_bytes: None,
            })
            .await;
        sst_fail_case("plan_splits", res.is_err(), &cfg);
    }

    // tracked_files
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds
            .tracked_files()
            .await
            .try_collect::<Vec<RecordBatch>>()
            .await;
        sst_fail_case("tracked_files", res.is_err(), &cfg);
    }

    // deep_clone
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let mut ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let dst = TempStrDir::default();
        let res = ds.deep_clone(dst.as_str(), current_v, None).await;
        sst_fail_case("deep_clone", res.is_err(), &cfg);
    }

    // Dataset::delta (on stable_row_ids=true, reading inserted rows exercises fragment loads)
    if stable_row_ids {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = async {
            let delta = ds.delta().compared_against_version(prev_v).build()?;
            let stream = delta.get_inserted_rows().await?;
            stream.try_collect::<Vec<_>>().await
        }
        .await;
        sst_fail_case("delta_inserted_rows", res.is_err(), &cfg);
    }

    // index_statistics (async — must return Err, NEVER panic!)
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds.index_statistics("tag_idx").await;
        sst_fail_case("index_statistics", res.is_err(), &cfg);
    }

    // plan_compaction (async — must return Err, NEVER panic!)
    {
        let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
        let ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = plan_compaction(
            &ds,
            &CompactionOptions {
                target_rows_per_fragment: 40,
                ..Default::default()
            },
        )
        .await;
        sst_fail_case("plan_compaction", res.is_err(), &cfg);
    }
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_injected_mid_read_calculate_data_stats(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;
    let cfg = FaultConfig::fail_gets_matching("/_meta/sst/");
    let ds = Arc::new(
        open_cold_with_fault(&pair.lsm_uri, cfg.clone())
            .await
            .unwrap(),
    );
    // Async `calculate_data_stats` must propagate storage error as `Err(...)`, NEVER panic!
    let res = ds.calculate_data_stats().await;
    assert!(
        res.is_err(),
        "calculate_data_stats (stable={stable_row_ids}) must return Err on /_meta/sst/ failure"
    );
    assert!(cfg.injected_get_errors.load(Ordering::SeqCst) > 0);
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn adversarial_injected_mid_commit_storage_error(#[case] stable_row_ids: bool) {
    let pair = build_pair(stable_row_ids).await;
    let lsm_uri = pair.lsm_uri.clone();

    let v_before = open_cold(&lsm_uri).await.version().version;
    let rows_before = cold_row_set(&lsm_uri).await;

    // 1. Mid-commit metadata/manifest write failure during Append
    {
        let cfg = FaultConfig::fail_all_puts_matching(&["/_meta/", "/_versions/"]);
        let ds = Arc::new(open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap());
        let tx = InsertBuilder::new(ds.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(950, 8)])
            .await
            .unwrap();
        let res = CommitBuilder::new(ds).with_max_retries(0).execute(tx).await;
        assert!(res.is_err(), "mid-commit Append failure must return Err");
        assert!(cfg.injected_put_errors.load(Ordering::SeqCst) >= 1);
        assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
        assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    }

    // 2. Mid-commit metadata/manifest write failure during Delete
    {
        let cfg = FaultConfig::fail_all_puts_matching(&["/_meta/", "/_versions/"]);
        let mut ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds.delete("id IN (2, 14)").await;
        assert!(res.is_err(), "mid-commit Delete failure must return Err");
        assert!(cfg.injected_put_errors.load(Ordering::SeqCst) >= 1);
        assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
        assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    }

    // 3. Mid-commit metadata/manifest write failure during Update
    {
        let cfg = FaultConfig::fail_all_puts_matching(&["/_meta/", "/_versions/"]);
        let ds = Arc::new(open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap());
        let res = UpdateBuilder::new(ds)
            .update_where("id = 4")
            .unwrap()
            .set("bucket", "bucket + 999")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await;
        assert!(res.is_err(), "mid-commit Update failure must return Err");
        assert!(cfg.injected_put_errors.load(Ordering::SeqCst) >= 1);
        assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
        assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    }

    // 4. Mid-commit metadata/manifest write failure during Rewrite/Compaction
    {
        let cfg = FaultConfig::fail_all_puts_matching(&["/_meta/", "/_versions/"]);
        let mut ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = compact_files(
            &mut ds,
            CompactionOptions {
                target_rows_per_fragment: 40,
                materialize_deletions: true,
                materialize_deletions_threshold: 0.05,
                num_threads: Some(1),
                ..Default::default()
            },
            None,
        )
        .await;
        assert!(res.is_err(), "mid-commit Rewrite failure must return Err");
        assert!(cfg.injected_put_errors.load(Ordering::SeqCst) >= 1);
        assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
        assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    }

    // 5. Mid-commit metadata/manifest write failure during CreateIndex
    {
        let cfg = FaultConfig::fail_all_puts_matching(&["/_meta/", "/_versions/"]);
        let mut ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let res = ds
            .create_index(
                &["id"],
                IndexType::Scalar,
                Some("id_idx".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
                true,
            )
            .await;
        assert!(
            res.is_err(),
            "mid-commit CreateIndex failure must return Err"
        );
        assert!(cfg.injected_put_errors.load(Ordering::SeqCst) >= 1);
        assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
        assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    }

    // 6. Mid-commit `/_meta/sst/` PUT failure specifically during LSM metadata compaction
    {
        let cfg = FaultConfig::fail_next_put_matching("/_meta/sst/");
        let mut ds = open_cold_with_fault(&lsm_uri, cfg.clone()).await.unwrap();
        let drain_cfg = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..lsm_config_multipack()
        };
        let res = ds.compact_metadata(LsmDomain::Frag, Some(drain_cfg)).await;
        assert!(
            res.is_err(),
            "mid-commit /_meta/sst/ PUT failure must return Err"
        );
        assert_eq!(cfg.injected_put_errors.load(Ordering::SeqCst), 1);
        assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
        assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    }

    // Final cold parity check against untouched Flat control
    assert_cold_parity_set_and_queries(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Post-Mid-Commit-Errors(stable={stable_row_ids})"),
    )
    .await;
}

// =============================================================================
// 4. Unsupported Operations on LSM
// =============================================================================

#[tokio::test]
async fn adversarial_unsupported_ops_leave_table_unchanged() {
    let pair = build_pair(false).await;
    let lsm_uri = pair.lsm_uri.clone();

    let v_before = open_cold(&lsm_uri).await.version().version;
    let rows_before = cold_row_set(&lsm_uri).await;

    // 1. Direct commit of CompactMetadata via CommitBuilder is intentionally unsupported
    //    (must go through Dataset::compact_metadata) and leaves the table unchanged.
    let ds = open_cold(&lsm_uri).await;
    let compact_tx = lance::dataset::transaction::Transaction::new(
        ds.version().version,
        lance::dataset::transaction::Operation::CompactMetadata {
            domain: lance_table::format::manifest_lsm::LsmDomain::Frag,
            from_seq: 1,
            to_seq: 1,
        },
        None,
    );
    let err = lance::dataset::CommitBuilder::new(Arc::new(ds))
        .execute(compact_tx)
        .await
        .expect_err("CompactMetadata via CommitBuilder must fail on Manifest LSM");
    assert!(
        matches!(err, Error::NotSupported { .. }),
        "expected Error::NotSupported for direct CompactMetadata commit on LSM, got: {err:?}"
    );
    let reopened = open_cold(&lsm_uri).await;
    assert_eq!(reopened.version().version, v_before);
    assert_eq!(cold_row_set(&lsm_uri).await, rows_before);

    // 2. Non-existent historical version fails cleanly without mutating or panicking.
    let missing_v_err = open_cold_version(&lsm_uri, 999_999)
        .await
        .expect_err("checkout of non-existent version must fail");
    assert!(
        !format!("{missing_v_err}").is_empty(),
        "expected informative error message"
    );

    // 3. Strict take_rows on unknown/deleted row ID fails cleanly matching Flat.
    let flat_ds = Arc::new(open_cold(&pair.flat_uri).await);
    let lsm_ds = Arc::new(open_cold(&lsm_uri).await);
    let proj = ProjectionRequest::from_columns(["id"], flat_ds.schema());
    let flat_err = flat_ds
        .take_builder(&[u64::MAX - 9], proj.clone())
        .unwrap()
        .with_missing_row_policy(MissingRowPolicy::Error)
        .execute()
        .await
        .expect_err("Flat strict take_rows on missing ID must error");
    let lsm_err = lsm_ds
        .take_builder(&[u64::MAX - 9], proj)
        .unwrap()
        .with_missing_row_policy(MissingRowPolicy::Error)
        .execute()
        .await
        .expect_err("LSM strict take_rows on missing ID must error");
    assert_eq!(
        std::mem::discriminant(&flat_err),
        std::mem::discriminant(&lsm_err),
        "strict take_rows error variant mismatch: flat={flat_err:?} lsm={lsm_err:?}"
    );

    assert_eq!(open_cold(&lsm_uri).await.version().version, v_before);
    assert_eq!(cold_row_set(&lsm_uri).await, rows_before);
    assert_cold_parity_set_and_queries(&pair.flat_uri, &lsm_uri, "Post-Unsupported-Ops").await;
}
