// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Step 4 Flat-vs-Manifest-LSM full parity suite on cold-reopened multi-pack tables.
//!
//! Exercises identical data in Flat and external multi-pack Manifest LSM (`manifest.fragments`
//! empty on cold open, `>= 3` L2 packs + live L0 tail, partial & whole-fragment deletions,
//! partially covered vector + BTree + ZoneMap + FTS indexes) for BOTH `stable_row_ids = false`
//! and `stable_row_ids = true`, reopening COLD before every query and inspection:
//!
//! 1. Scans: plain scan, indexed/unindexed/compound filters, LIMIT/OFFSET, ORDER BY,
//!    `count_rows`, and `plan_splits` + `with_fragment_slices`.
//! 2. Indexes / Search: vector (`nearest` unfiltered, `prefilter=true/false`, `with_fragments`,
//!    `fast_search`), FTS (`full_text_search` unfiltered/filtered), hybrid (`HybridQueryUDTF`
//!    RRF & weighted, unfiltered/filtered), and cursor pagination (`Scanner::paginate` across
//!    plain, ordered, filtered, vector, and FTS scans with cold reopen between pages).
//! 3. Row IDs / Point lookups: `take` (by offset) and `take_rows` (by `_rowid`).
//! 4. Statistics, version diffs, compaction plans, and cleanup (`explain` + `execute_with_report`
//!    strictly on throwaway directory copies).
//! 5. Every supported write (`Append`, `Delete` partial & whole, `Update`, `MergeInsert`,
//!    `Rewrite`/compaction, `CreateIndex`+`optimize_indices`, `Overwrite`, `Restore`,
//!    `UpdateConfig`, staged `CommitBuilder`), each followed by cold scan AND indexed queries.

use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int32Type, Int64Type, UInt64Type};
use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use chrono::{TimeDelta, Utc};
use datafusion::prelude::{SessionContext, col, lit};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::{CleanupFileKind, CleanupPolicyBuilder};
use lance::dataset::optimize::{CompactionOptions, compact_files, plan_compaction};
use lance::dataset::scanner::{
    ColumnOrdering, MetadataRequest, PageRequest, SplitOptions, VectorPaginationMode,
};
use lance::dataset::statistics::DatasetStatisticsExt;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::udtf::HybridQueryUDTFBuilder;
use lance::dataset::write::merge_insert::{
    MergeInsertBuilder, WhenMatched, WhenNotMatched, WhenNotMatchedBySource,
};
use lance::dataset::write::update::UpdateBuilder;
use lance::dataset::{CommitBuilder, InsertBuilder, ProjectionRequest, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance_arrow::FixedSizeListArrayExt;
use lance_core::utils::tempfile::TempStrDir;
use lance_core::{ROW_ADDR, ROW_ID};
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{
    BuiltinIndexType, FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams,
};
use lance_linalg::distance::MetricType;
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig, SstCache};
use rstest::rstest;

const DIM: usize = 8;
const ROWS_PER_FRAG: i32 = 12;
const NUM_INDEXED_FRAGS: i32 = 10;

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

/// Deterministic batch with unique `id`, strictly unique L2 vector distances from
/// query vectors, and distinct FTS term frequencies per row so rankings have no ties.
fn make_batch(start_id: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start_id..start_id + count).collect();
    let tags: Vec<i32> = ids.iter().map(|i| i.rem_euclid(6)).collect();
    let buckets: Vec<i32> = ids.iter().map(|i| i / ROWS_PER_FRAG).collect();
    let texts: Vec<String> = ids
        .iter()
        .map(|i| {
            // Give each row a distinct document length (modulo 97) so BM25 scores are
            // strictly unique without parallel-partition tie flakiness.
            let pad_len = (i.rem_euclid(97) + 1) as usize;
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

fn query_vec_json_for_id(target_id: i32) -> String {
    let arr = query_vec_for_id(target_id);
    let nums: Vec<String> = arr.values().iter().map(|v| format!("{v:.7}")).collect();
    format!("[{}]", nums.join(","))
}

struct ParityPair {
    _flat_dir: TempStrDir,
    _lsm_dir: TempStrDir,
    flat_uri: String,
    lsm_uri: String,
}

async fn build_single_dataset(uri: &str, stable_row_ids: bool, upgrade_to_lsm: bool) -> Dataset {
    let s = schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, ROWS_PER_FRAG))], s.clone()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    for frag_idx in 1..NUM_INDEXED_FRAGS {
        ds = Dataset::write(
            RecordBatchIterator::new(
                vec![Ok(make_batch(frag_idx * ROWS_PER_FRAG, ROWS_PER_FRAG))],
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

    // Create 4 indexes covering fragments 0..NUM_INDEXED_FRAGS.
    let vec_params = VectorIndexParams::ivf_flat(4, MetricType::L2);
    ds.create_index(
        &["vec"],
        IndexType::Vector,
        Some("vec_idx".into()),
        &vec_params,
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
        &["bucket"],
        IndexType::Scalar,
        Some("bucket_zm".into()),
        &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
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

    // Partial deletions across multiple fragments + whole-fragment deletion (frag 3: ids 36..48).
    ds.delete("id IN (1, 13, 25, 49, 73, 109)").await.unwrap();
    ds.delete("id >= 36 AND id < 48").await.unwrap();

    // Tail fragment 10 (unindexed) before LSM upgrade so L2 packs include an unindexed tail too.
    let tail1_start = NUM_INDEXED_FRAGS * ROWS_PER_FRAG;
    ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(tail1_start, ROWS_PER_FRAG))], s.clone()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    if upgrade_to_lsm {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
            .await
            .unwrap();
        assert!(ds.is_manifest_lsm());
    }

    // Tail fragment 11 (unindexed) AFTER LSM upgrade so LSM has BOTH >= 3 L2 packs AND L0 delta.
    let tail2_start = (NUM_INDEXED_FRAGS + 1) * ROWS_PER_FRAG;
    ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(tail2_start, ROWS_PER_FRAG))], s),
        uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .unwrap();

    ds
}

async fn build_parity_pair(stable_row_ids: bool) -> ParityPair {
    let flat_dir = TempStrDir::default();
    let lsm_dir = TempStrDir::default();
    let flat_uri = flat_dir.as_str().to_string();
    let lsm_uri = lsm_dir.as_str().to_string();

    let _flat = build_single_dataset(&flat_uri, stable_row_ids, false).await;
    let lsm = build_single_dataset(&lsm_uri, stable_row_ids, true).await;

    // Verify cold LSM invariants immediately: manifest.fragments empty & >= 3 external L2 packs.
    let cold_lsm = open_cold(&lsm_uri).await;
    assert!(cold_lsm.is_manifest_lsm());
    assert!(
        cold_lsm.manifest().fragments.is_empty(),
        "cold LSM manifest.fragments must be empty"
    );
    let pack_count = frag_l2_pack_count(&lsm).await;
    assert!(
        pack_count >= 3,
        "expected >= 3 external L2 fragment packs, got {pack_count}"
    );

    ParityPair {
        _flat_dir: flat_dir,
        _lsm_dir: lsm_dir,
        flat_uri,
        lsm_uri,
    }
}

/// Opens a dataset strictly COLD with a brand-new 0-capacity `Session` and 0-capacity `SstCache`.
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
            "cold LSM handle unexpectedly hydrated manifest.fragments on open"
        );
    }
    ds
}

/// Opens a dataset cold with a fresh default `Session` (default cache capacities).
async fn open_cold_default_session(uri: &str) -> Dataset {
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .unwrap();
    if ds.is_manifest_lsm() {
        assert!(
            ds.manifest().fragments.is_empty(),
            "cold default-session LSM handle unexpectedly hydrated manifest.fragments on open"
        );
    }
    ds
}

async fn frag_l2_pack_count(dataset: &Dataset) -> usize {
    let loaded = dataset
        .lsm_reader()
        .load_superblock(dataset.manifest())
        .await
        .expect("load superblock");
    loaded
        .superblock
        .fragment_root
        .as_ref()
        .expect("fragment_root")
        .l2_packs
        .len()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RowTuple {
    id: i32,
    tag: i32,
    bucket: i32,
    text: String,
    row_id: Option<u64>,
    row_addr: Option<u64>,
}

fn batches_to_rows(batches: &[RecordBatch]) -> Vec<RowTuple> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
        let tags = b.column_by_name("tag").unwrap().as_primitive::<Int32Type>();
        let buckets = b
            .column_by_name("bucket")
            .unwrap()
            .as_primitive::<Int32Type>();
        let texts = b.column_by_name("text").unwrap().as_string::<i32>();
        let row_ids = b
            .column_by_name(ROW_ID)
            .map(|c| c.as_primitive::<UInt64Type>());
        let row_addrs = b
            .column_by_name(ROW_ADDR)
            .map(|c| c.as_primitive::<UInt64Type>());
        for i in 0..b.num_rows() {
            out.push(RowTuple {
                id: ids.value(i),
                tag: tags.value(i),
                bucket: buckets.value(i),
                text: texts.value(i).to_string(),
                row_id: row_ids.map(|c| c.value(i)),
                row_addr: row_addrs.map(|c| c.value(i)),
            });
        }
    }
    out
}

fn batches_to_ids(batches: &[RecordBatch]) -> Vec<i32> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            out.push(ids.value(i));
        }
    }
    out
}

fn batches_to_id_score_f32(batches: &[RecordBatch], score_col: &str) -> Vec<(i32, u32)> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
        let scores = b
            .column_by_name(score_col)
            .unwrap()
            .as_primitive::<Float32Type>();
        for i in 0..b.num_rows() {
            // Quantize to 1e-4 to avoid harmless cross-thread SIMD rounding noise while still
            // catching any real scoring discrepancy.
            let q = (scores.value(i) * 10_000.0).round() as i64;
            out.push((ids.value(i), q as u32));
        }
    }
    out
}

fn batches_to_id_score_f64(batches: &[RecordBatch], score_col: &str) -> Vec<(i32, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let ids = b.column_by_name("id").unwrap().as_primitive::<Int32Type>();
        let scores = b
            .column_by_name(score_col)
            .unwrap()
            .as_primitive::<Float64Type>();
        for i in 0..b.num_rows() {
            let q = (scores.value(i) * 10_000.0).round() as i64;
            out.push((ids.value(i), q));
        }
    }
    out
}

async fn scan_all_rows_cold(uri: &str, with_sys_cols: bool) -> Vec<RowTuple> {
    let ds = open_cold(uri).await;
    let mut scan = ds.scan();
    scan.project(&["id", "tag", "bucket", "text"]).unwrap();
    if with_sys_cols {
        scan.with_row_id();
        scan.with_row_address();
    }
    let batches: Vec<RecordBatch> = scan
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches_to_rows(&batches)
}

/// Shared post-write cold verification: full scan, default-Session scan, `count_rows`,
/// indexed scalar filter, filtered vector search (`prefilter=true`), and filtered FTS search
/// (`prefilter=true`). Collects ALL mismatches instead of stopping on the first so no
/// downstream parity diff is masked.
async fn assert_cold_scan_and_indexed_parity(
    flat_uri: &str,
    lsm_uri: &str,
    ctx: &str,
    expect_fts_index: bool,
) {
    Box::pin(async move {
        let mut diffs = Vec::new();

        // 1. Cold full scan (0-cap SstCache)
        let flat_rows = scan_all_rows_cold(flat_uri, false).await;
        let lsm_rows = scan_all_rows_cold(lsm_uri, false).await;
        if flat_rows != lsm_rows {
            diffs.push(format!(
                "cold full scan mismatch: flat_len={} lsm_len={}",
                flat_rows.len(),
                lsm_rows.len()
            ));
        }

        // 2. Cold default-Session full scan spot-check
        let flat_def = {
            let ds = open_cold_default_session(flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        let lsm_def = {
            let ds = open_cold_default_session(lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        if flat_def != lsm_def {
            diffs.push(format!(
                "cold default-session scan mismatch: flat_len={} lsm_len={}",
                flat_def.len(),
                lsm_def.len()
            ));
        }

        // 3. Cold count_rows (unfiltered + indexed filter)
        let flat_cnt = open_cold(flat_uri).await.count_rows(None).await.unwrap();
        let lsm_cnt = open_cold(lsm_uri).await.count_rows(None).await.unwrap();
        if flat_cnt != lsm_cnt {
            diffs.push(format!("count_rows(None): flat={flat_cnt} lsm={lsm_cnt}"));
        }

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
        if flat_fcnt != lsm_fcnt {
            diffs.push(format!(
                "count_rows(tag = 2): flat={flat_fcnt} lsm={lsm_fcnt}"
            ));
        }

        // 4. Cold indexed scalar filter scan
        let flat_scalar = {
            let ds = open_cold(flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"])
                .unwrap()
                .filter("tag = 2")
                .unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        let lsm_scalar = {
            let ds = open_cold(lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"])
                .unwrap()
                .filter("tag = 2")
                .unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        if flat_scalar != lsm_scalar {
            diffs.push(format!(
                "cold indexed scalar filter mismatch: flat_len={} lsm_len={}",
                flat_scalar.len(),
                lsm_scalar.len()
            ));
        }

        // 5. Cold filtered vector search (prefilter=true)
        let q = query_vec_for_id(50);
        let flat_vec = {
            let ds = open_cold(flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag"])
                .unwrap()
                .filter("tag = 2")
                .unwrap()
                .nearest("vec", &q, 8)
                .unwrap()
                .prefilter(true);
            batches_to_id_score_f32(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
                "_distance",
            )
        };
        let lsm_vec = {
            let ds = open_cold(lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag"])
                .unwrap()
                .filter("tag = 2")
                .unwrap()
                .nearest("vec", &q, 8)
                .unwrap()
                .prefilter(true);
            batches_to_id_score_f32(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
                "_distance",
            )
        };
        if flat_vec != lsm_vec {
            diffs.push(format!(
                "cold filtered vector search mismatch: flat={flat_vec:?} lsm={lsm_vec:?}"
            ));
        }

        // 6. Cold filtered FTS search (prefilter=true)
        if expect_fts_index {
            let flat_fts = {
                let ds = open_cold(flat_uri).await;
                let mut s = ds.scan();
                s.project(&["id", "tag"])
                    .unwrap()
                    .filter("tag = 2")
                    .unwrap()
                    .full_text_search(FullTextSearchQuery::new("lance photon".into()))
                    .unwrap()
                    .prefilter(true)
                    .limit(Some(10), None)
                    .unwrap();
                batches_to_id_score_f32(
                    &s.try_into_stream()
                        .await
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap(),
                    "_score",
                )
            };
            let lsm_fts = {
                let ds = open_cold(lsm_uri).await;
                let mut s = ds.scan();
                s.project(&["id", "tag"])
                    .unwrap()
                    .filter("tag = 2")
                    .unwrap()
                    .full_text_search(FullTextSearchQuery::new("lance photon".into()))
                    .unwrap()
                    .prefilter(true)
                    .limit(Some(10), None)
                    .unwrap();
                batches_to_id_score_f32(
                    &s.try_into_stream()
                        .await
                        .unwrap()
                        .try_collect::<Vec<_>>()
                        .await
                        .unwrap(),
                    "_score",
                )
            };
            if flat_fts != lsm_fts {
                diffs.push(format!(
                    "cold filtered FTS search mismatch: flat={flat_fts:?} lsm={lsm_fts:?}"
                ));
            }
        } else {
            // After Overwrite, both Flat and LSM have no indexes; FTS must fail identically on both.
            let flat_idx = open_cold(flat_uri).await.load_indices().await.unwrap();
            let lsm_idx = open_cold(lsm_uri).await.load_indices().await.unwrap();
            if flat_idx.len() != lsm_idx.len() {
                diffs.push(format!(
                    "post-overwrite index count mismatch: flat={} lsm={}",
                    flat_idx.len(),
                    lsm_idx.len()
                ));
            }
            let flat_err = {
                let ds = open_cold(flat_uri).await;
                let mut s = ds.scan();
                s.full_text_search(FullTextSearchQuery::new("lance".into()))
                    .unwrap();
                s.try_into_stream().await.err().map(|e| format!("{e}"))
            };
            let lsm_err = {
                let ds = open_cold(lsm_uri).await;
                let mut s = ds.scan();
                s.full_text_search(FullTextSearchQuery::new("lance".into()))
                    .unwrap();
                s.try_into_stream().await.err().map(|e| format!("{e}"))
            };
            if flat_err.is_none() || lsm_err.is_none() {
                diffs.push(format!(
                    "post-overwrite FTS error parity mismatch: flat={flat_err:?} lsm={lsm_err:?}"
                ));
            }
        }

        assert!(
            diffs.is_empty(),
            "[{ctx}] {} parity diff(s):\n  - {}",
            diffs.len(),
            diffs.join("\n  - ")
        );
    })
    .await;
}

fn copy_dir_recursive(src: &Path, dst: &Path) {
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

// =============================================================================
// Area 1 — Scans, Filters, LIMIT/OFFSET, ORDER BY, count_rows, Split Planning
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area1_scans_filters_limit_order_count(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    // 1. Plain full scan including system columns (_rowid, _rowaddr)
    let flat_full = scan_all_rows_cold(&pair.flat_uri, true).await;
    let lsm_full = scan_all_rows_cold(&pair.lsm_uri, true).await;
    assert_eq!(flat_full.len(), lsm_full.len());
    assert_eq!(
        flat_full, lsm_full,
        "plain scan with _rowid/_rowaddr mismatch (stable={stable_row_ids})"
    );

    // 2. Indexed, unindexed, and compound filters spanning indexed + unindexed tail
    for expr in [
        "tag = 2",
        "tag IN (1, 4)",
        "id % 7 = 3",
        "tag = 2 AND id >= 100",
        "bucket >= 8",
    ] {
        let flat = {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"])
                .unwrap()
                .filter(expr)
                .unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        let lsm = {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"])
                .unwrap()
                .filter(expr)
                .unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        assert_eq!(
            flat, lsm,
            "filter `{expr}` mismatch (stable={stable_row_ids})"
        );
    }

    // 3. LIMIT + OFFSET (unfiltered & filtered across deleted rows and fragment boundaries)
    for (filter, limit, offset) in [
        (None, Some(17), Some(29)),
        (None, Some(25), Some(95)),
        (Some("tag = 2"), Some(5), Some(4)),
        (Some("id % 5 = 0"), Some(7), Some(3)),
    ] {
        let flat = {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.limit(limit, offset).unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        let lsm = {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.limit(limit, offset).unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        assert_eq!(
            flat, lsm,
            "limit/offset ({filter:?}, {limit:?}, {offset:?}) mismatch (stable={stable_row_ids})"
        );
    }

    // 4. ORDER BY (single & multi-column, with and without LIMIT/OFFSET)
    let orderings = [
        vec![ColumnOrdering::desc_nulls_last("id".into())],
        vec![
            ColumnOrdering::asc_nulls_first("tag".into()),
            ColumnOrdering::desc_nulls_last("id".into()),
        ],
    ];
    for (idx, ord) in orderings.iter().enumerate() {
        let flat = {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"])
                .unwrap()
                .order_by(Some(ord.clone()))
                .unwrap()
                .limit(Some(20), Some(7))
                .unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        let lsm = {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"])
                .unwrap()
                .order_by(Some(ord.clone()))
                .unwrap()
                .limit(Some(20), Some(7))
                .unwrap();
            batches_to_rows(
                &s.try_into_stream()
                    .await
                    .unwrap()
                    .try_collect::<Vec<_>>()
                    .await
                    .unwrap(),
            )
        };
        assert_eq!(
            flat, lsm,
            "order_by case {idx} mismatch (stable={stable_row_ids})"
        );
    }

    // 5. count_rows (unfiltered, indexed, unindexed, empty match)
    for filter in [
        None,
        Some("tag = 2"),
        Some("id % 7 = 3"),
        Some("id > 99999"),
    ] {
        let flat = open_cold(&pair.flat_uri)
            .await
            .count_rows(filter.map(String::from))
            .await
            .unwrap();
        let lsm = open_cold(&pair.lsm_uri)
            .await
            .count_rows(filter.map(String::from))
            .await
            .unwrap();
        assert_eq!(
            flat, lsm,
            "count_rows({filter:?}) mismatch (stable={stable_row_ids})"
        );
    }
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area1_split_planning_and_execution(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    let cases: Vec<(Option<&str>, SplitOptions)> = vec![
        (
            None,
            SplitOptions {
                max_rows: Some(15),
                max_bytes: None,
            },
        ),
        (
            Some("tag = 2"),
            SplitOptions {
                max_rows: Some(15),
                max_bytes: None,
            },
        ),
        (
            Some("id % 7 = 3"),
            SplitOptions {
                max_rows: Some(10),
                max_bytes: None,
            },
        ),
        (
            None,
            SplitOptions {
                max_rows: None,
                max_bytes: Some(512),
            },
        ),
    ];

    for (idx, (filter, opts)) in cases.iter().enumerate() {
        let flat_splits = {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.plan_splits(opts).await.unwrap()
        };
        let lsm_splits = {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.plan_splits(opts).await.unwrap()
        };
        assert_eq!(
            flat_splits, lsm_splits,
            "plan_splits case {idx} ({filter:?}, {opts:?}) mismatch (stable={stable_row_ids})"
        );

        // Execute every planned split on a cold-reopened handle and compare combined rows.
        let mut flat_rows = Vec::new();
        for split in &flat_splits {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.with_fragment_slices(split).await.unwrap();
            let batches: Vec<RecordBatch> = s
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            flat_rows.extend(batches_to_rows(&batches));
        }

        let mut lsm_rows = Vec::new();
        for split in &lsm_splits {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag", "bucket", "text"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.with_fragment_slices(split).await.unwrap();
            let batches: Vec<RecordBatch> = s
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            lsm_rows.extend(batches_to_rows(&batches));
        }

        assert_eq!(
            flat_rows, lsm_rows,
            "split execution rows case {idx} mismatch (stable={stable_row_ids})"
        );
    }
}

// =============================================================================
// Area 2 — Indexes / Search (Vector, FTS, Hybrid, Paginated)
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area2_vector_and_fts_search(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    let q_mid = query_vec_for_id(62);
    let q_tail = query_vec_for_id(137);

    // --- Vector searches ---
    let vec_cases: Vec<(&str, &Float32Array, Option<&str>, bool, bool)> = vec![
        ("unfiltered_mid", &q_mid, None, false, false),
        ("unfiltered_tail", &q_tail, None, false, false),
        ("prefilter_indexed", &q_mid, Some("tag = 2"), true, false),
        ("postfilter_indexed", &q_mid, Some("tag = 2"), false, false),
        (
            "prefilter_unindexed",
            &q_mid,
            Some("id % 5 = 0"),
            true,
            false,
        ),
        (
            "postfilter_unindexed",
            &q_mid,
            Some("id % 5 = 0"),
            false,
            false,
        ),
        (
            "prefilter_tail_only",
            &q_tail,
            Some("id >= 120"),
            true,
            false,
        ),
        ("fast_search_filtered", &q_mid, Some("tag = 2"), true, true),
    ];

    for (name, q, filter, prefilter, fast) in vec_cases {
        let flat = {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.nearest("vec", q, 10).unwrap().prefilter(prefilter);
            if fast {
                s.fast_search();
            }
            let batches: Vec<RecordBatch> = s
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            batches_to_id_score_f32(&batches, "_distance")
        };
        let lsm = {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.nearest("vec", q, 10).unwrap().prefilter(prefilter);
            if fast {
                s.fast_search();
            }
            let batches: Vec<RecordBatch> = s
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            batches_to_id_score_f32(&batches, "_distance")
        };
        assert_eq!(
            flat, lsm,
            "vector search `{name}` mismatch (stable={stable_row_ids})"
        );
    }

    // Vector search with `with_fragments` subset spanning indexed + unindexed tail fragments
    {
        let flat_ds = open_cold(&pair.flat_uri).await;
        let flat_frags: Vec<_> = flat_ds
            .resolve_file_fragments()
            .await
            .unwrap()
            .into_iter()
            .filter(|f| matches!(f.id(), 1 | 7 | 11))
            .map(|f| f.metadata().clone())
            .collect();
        let mut fs = flat_ds.scan();
        fs.with_fragments(flat_frags)
            .project(&["id", "tag"])
            .unwrap()
            .filter("tag = 2")
            .unwrap()
            .nearest("vec", &q_mid, 10)
            .unwrap()
            .prefilter(true);
        let flat = batches_to_id_score_f32(
            &fs.try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            "_distance",
        );

        let lsm_ds = open_cold(&pair.lsm_uri).await;
        let lsm_frags: Vec<_> = lsm_ds
            .resolve_file_fragments()
            .await
            .unwrap()
            .into_iter()
            .filter(|f| matches!(f.id(), 1 | 7 | 11))
            .map(|f| f.metadata().clone())
            .collect();
        let mut ls = lsm_ds.scan();
        ls.with_fragments(lsm_frags)
            .project(&["id", "tag"])
            .unwrap()
            .filter("tag = 2")
            .unwrap()
            .nearest("vec", &q_mid, 10)
            .unwrap()
            .prefilter(true);
        let lsm = batches_to_id_score_f32(
            &ls.try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
            "_distance",
        );
        assert_eq!(
            flat, lsm,
            "vector with_fragments mismatch (stable={stable_row_ids})"
        );
    }

    // --- Full-text (FTS) searches ---
    let fts_cases: Vec<(&str, &str, Option<&str>, bool, bool)> = vec![
        ("fts_unfiltered_common", "lance photon", None, false, false),
        ("fts_unfiltered_tail", "doc137", None, false, false),
        (
            "fts_prefilter_indexed",
            "lance photon",
            Some("tag = 2"),
            true,
            false,
        ),
        (
            "fts_postfilter_indexed",
            "lance photon",
            Some("tag = 2"),
            false,
            false,
        ),
        (
            "fts_prefilter_unindexed",
            "lance rust",
            Some("id % 5 = 0"),
            true,
            false,
        ),
        (
            "fts_postfilter_unindexed",
            "lance rust",
            Some("id % 5 = 0"),
            false,
            false,
        ),
        (
            "fts_fast_search",
            "lance photon",
            Some("tag = 2"),
            true,
            true,
        ),
    ];

    for (name, query, filter, prefilter, fast) in fts_cases {
        let flat = {
            let ds = open_cold(&pair.flat_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.full_text_search(FullTextSearchQuery::new(query.into()))
                .unwrap()
                .prefilter(prefilter)
                .limit(Some(15), None)
                .unwrap();
            if fast {
                s.fast_search();
            }
            let batches: Vec<RecordBatch> = s
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            batches_to_id_score_f32(&batches, "_score")
        };
        let lsm = {
            let ds = open_cold(&pair.lsm_uri).await;
            let mut s = ds.scan();
            s.project(&["id", "tag"]).unwrap();
            if let Some(f) = filter {
                s.filter(f).unwrap();
            }
            s.full_text_search(FullTextSearchQuery::new(query.into()))
                .unwrap()
                .prefilter(prefilter)
                .limit(Some(15), None)
                .unwrap();
            if fast {
                s.fast_search();
            }
            let batches: Vec<RecordBatch> = s
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            batches_to_id_score_f32(&batches, "_score")
        };
        assert_eq!(
            flat, lsm,
            "FTS search `{name}` mismatch (stable={stable_row_ids})"
        );
    }
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area2_fts_tie_cutoff_exhaustive_limit(#[case] stable_row_ids: bool) {
    // Dedicated regression probe for `io/exec/fts/segments.rs::exhaustive_limit`, which
    // widens FTS searches when re-ranking a cutoff tie on `(score DESC, _rowaddr ASC)`.
    let flat_dir = TempStrDir::default();
    let lsm_dir = TempStrDir::default();
    let tie_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("text", DataType::Utf8, false),
    ]));

    // Build the Flat dataset + FTS index + compaction once, then copy the directory
    // and upgrade the copy to Manifest LSM so both sides share identical posting
    // doc-ID orderings (eliminating parallel index-build tie-order variance on
    // `stable_row_ids=false`).
    {
        let mut ds = Dataset::write(
            RecordBatchIterator::new(
                vec![Ok(RecordBatch::try_new(
                    tie_schema.clone(),
                    vec![
                        Arc::new(Int32Array::from((0..12).collect::<Vec<_>>())),
                        Arc::new(StringArray::from(vec!["tiebreak alpha"; 12])),
                    ],
                )
                .unwrap())],
                tie_schema.clone(),
            ),
            flat_dir.as_str(),
            Some(WriteParams {
                mode: WriteMode::Create,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        for f in 1..6 {
            ds = Dataset::write(
                RecordBatchIterator::new(
                    vec![Ok(RecordBatch::try_new(
                        tie_schema.clone(),
                        vec![
                            Arc::new(Int32Array::from(
                                ((f * 12)..((f + 1) * 12)).collect::<Vec<_>>(),
                            )),
                            Arc::new(StringArray::from(vec!["tiebreak alpha"; 12])),
                        ],
                    )
                    .unwrap())],
                    tie_schema.clone(),
                ),
                flat_dir.as_str(),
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
            &["text"],
            IndexType::Inverted,
            Some("fts_tie".into()),
            &InvertedIndexParams::default(),
            true,
        )
        .await
        .unwrap();
        // Compact so fragment-reuse remapping occurs on stable_row_ids=true, forcing
        // tie-cutoff rerank (`exhaustive_limit`) on bounded FTS queries.
        compact_files(
            &mut ds,
            CompactionOptions {
                target_rows_per_fragment: 36,
                num_threads: Some(1),
                ..Default::default()
            },
            None,
        )
        .await
        .unwrap();
    }
    copy_dir_recursive(Path::new(flat_dir.as_str()), Path::new(lsm_dir.as_str()));
    {
        let mut lsm_ds = open_cold(lsm_dir.as_str()).await;
        lsm_ds
            .upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
            .await
            .unwrap();
    }

    let flat_ids = {
        let ds = open_cold(flat_dir.as_str()).await;
        let mut s = ds.scan();
        s.project(&["id"])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("tiebreak".into()))
            .unwrap()
            .limit(Some(5), None)
            .unwrap();
        batches_to_ids(
            &s.try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        )
    };
    let lsm_ids = {
        let ds = open_cold(lsm_dir.as_str()).await;
        let mut s = ds.scan();
        s.project(&["id"])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("tiebreak".into()))
            .unwrap()
            .limit(Some(5), None)
            .unwrap();
        batches_to_ids(
            &s.try_into_stream()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        )
    };
    assert_eq!(flat_ids.len(), 5, "expected 5 tied FTS hits in Flat");
    assert_eq!(
        flat_ids, lsm_ids,
        "FTS tie-cutoff exhaustive_limit mismatch (stable={stable_row_ids})"
    );
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area2_hybrid_search(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    let vec_json = format!(r#"{{"column":"vec","q":{}}}"#, query_vec_json_for_id(62));
    let fts_json = r#"{"match":{"column":"text","terms":"lance photon"}}"#;

    let option_cases = [
        (
            "rrf_unfiltered",
            r#"{"vector_candidates":25,"fts_candidates":25,"limit":12,"fusion":"rrf","rrf_k":60}"#,
        ),
        (
            "rrf_filtered_indexed",
            r#"{"vector_candidates":25,"fts_candidates":25,"limit":12,"fusion":"rrf","filter":"tag = 2"}"#,
        ),
        (
            "rrf_filtered_tail",
            r#"{"vector_candidates":25,"fts_candidates":25,"limit":12,"fusion":"rrf","filter":"id >= 100"}"#,
        ),
        (
            "weighted_unfiltered",
            r#"{"vector_candidates":25,"fts_candidates":25,"limit":12,"fusion":"weighted","alpha":0.6}"#,
        ),
        (
            "weighted_filtered",
            r#"{"vector_candidates":25,"fts_candidates":25,"limit":12,"fusion":"weighted","alpha":0.6,"filter":"tag = 3"}"#,
        ),
    ];

    for (name, opts) in option_cases {
        let sql = format!(
            "SELECT id, _relevance_score FROM hybrid('docs', '{vec_json}', '{fts_json}', '{opts}') ORDER BY _relevance_score DESC, id ASC"
        );

        let flat = {
            let ds = Arc::new(open_cold(&pair.flat_uri).await);
            let ctx = SessionContext::new();
            ctx.register_udtf(
                "hybrid",
                Arc::new(
                    HybridQueryUDTFBuilder::builder()
                        .register_table("docs", ds)
                        .build(),
                ),
            );
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            batches_to_id_score_f64(&batches, "_relevance_score")
        };

        let lsm = {
            let ds = Arc::new(open_cold(&pair.lsm_uri).await);
            let ctx = SessionContext::new();
            ctx.register_udtf(
                "hybrid",
                Arc::new(
                    HybridQueryUDTFBuilder::builder()
                        .register_table("docs", ds)
                        .build(),
                ),
            );
            let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
            batches_to_id_score_f64(&batches, "_relevance_score")
        };

        assert!(!flat.is_empty(), "hybrid `{name}` unexpectedly empty");
        assert_eq!(
            flat, lsm,
            "hybrid search `{name}` mismatch (stable={stable_row_ids})"
        );
    }
}

async fn run_paginated_ids<F>(uri: &str, page_size: usize, configure: F) -> Vec<Vec<i32>>
where
    F: Fn(&mut lance::dataset::scanner::Scanner, PageRequest),
{
    let mut pages = Vec::new();
    let mut token: Option<String> = None;
    loop {
        // Reopen COLD before EVERY page!
        let ds = open_cold(uri).await;
        let mut req = PageRequest::new(NonZeroUsize::new(page_size).unwrap());
        if let Some(t) = token.take() {
            req = req.with_page_token(t);
        }
        let mut scan = ds.scan();
        configure(&mut scan, req);
        let mut qr = scan
            .try_into_stream_with_metadata(MetadataRequest::default())
            .await
            .unwrap();
        let mut batches = Vec::new();
        while let Some(b) = qr.try_next().await.unwrap() {
            batches.push(b);
        }
        let meta = qr.finish().await.unwrap();
        pages.push(batches_to_ids(&batches));
        match meta.next_page_token {
            Some(next) => token = Some(next),
            None => break,
        }
        assert!(
            pages.len() < 100,
            "pagination loop failed to terminate for {uri}"
        );
    }
    pages
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area2_paginated_search(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    // 1. Plain scan pagination
    let flat_plain = run_paginated_ids(&pair.flat_uri, 17, |s, req| {
        s.project(&["id"]).unwrap().paginate(req);
    })
    .await;
    let lsm_plain = run_paginated_ids(&pair.lsm_uri, 17, |s, req| {
        s.project(&["id"]).unwrap().paginate(req);
    })
    .await;
    assert_eq!(
        flat_plain, lsm_plain,
        "plain scan pagination mismatch (stable={stable_row_ids})"
    );

    // 2. Ordered scan pagination (`ORDER BY id DESC`)
    let flat_ord = run_paginated_ids(&pair.flat_uri, 13, |s, req| {
        s.project(&["id"])
            .unwrap()
            .order_by(Some(vec![ColumnOrdering::desc_nulls_last("id".into())]))
            .unwrap()
            .paginate(req);
    })
    .await;
    let lsm_ord = run_paginated_ids(&pair.lsm_uri, 13, |s, req| {
        s.project(&["id"])
            .unwrap()
            .order_by(Some(vec![ColumnOrdering::desc_nulls_last("id".into())]))
            .unwrap()
            .paginate(req);
    })
    .await;
    assert_eq!(
        flat_ord, lsm_ord,
        "ordered scan pagination mismatch (stable={stable_row_ids})"
    );

    // 3. Filtered scan pagination
    let flat_filt = run_paginated_ids(&pair.flat_uri, 5, |s, req| {
        s.project(&["id"])
            .unwrap()
            .filter("tag = 2")
            .unwrap()
            .paginate(req);
    })
    .await;
    let lsm_filt = run_paginated_ids(&pair.lsm_uri, 5, |s, req| {
        s.project(&["id"])
            .unwrap()
            .filter("tag = 2")
            .unwrap()
            .paginate(req);
    })
    .await;
    assert_eq!(
        flat_filt, lsm_filt,
        "filtered scan pagination mismatch (stable={stable_row_ids})"
    );

    // 4. Vector search pagination (`ProgressiveRelaxed` and `StrictDistanceOrder`)
    let q = query_vec_for_id(62);
    for mode in [
        VectorPaginationMode::ProgressiveRelaxed,
        VectorPaginationMode::StrictDistanceOrder,
    ] {
        let flat_vec = run_paginated_ids(&pair.flat_uri, 6, |s, req| {
            s.project(&["id"])
                .unwrap()
                .nearest("vec", &q, 18)
                .unwrap()
                .paginate(req.with_vector_ordering_mode(mode));
        })
        .await;
        let lsm_vec = run_paginated_ids(&pair.lsm_uri, 6, |s, req| {
            s.project(&["id"])
                .unwrap()
                .nearest("vec", &q, 18)
                .unwrap()
                .paginate(req.with_vector_ordering_mode(mode));
        })
        .await;
        assert_eq!(
            flat_vec, lsm_vec,
            "vector pagination ({mode:?}) mismatch (stable={stable_row_ids})"
        );
    }

    // 5. FTS search pagination
    let flat_fts = run_paginated_ids(&pair.flat_uri, 7, |s, req| {
        s.project(&["id"])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("lance photon".into()))
            .unwrap()
            .paginate(req.with_max_results(20));
    })
    .await;
    let lsm_fts = run_paginated_ids(&pair.lsm_uri, 7, |s, req| {
        s.project(&["id"])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("lance photon".into()))
            .unwrap()
            .paginate(req.with_max_results(20));
    })
    .await;
    assert_eq!(
        flat_fts, lsm_fts,
        "FTS pagination mismatch (stable={stable_row_ids})"
    );
}

// =============================================================================
// Area 3 — Row IDs & Point Lookups (`take` by offset and `take_rows` by row ID)
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area3_take_by_offset_and_row_id(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    let all_rows = scan_all_rows_cold(&pair.flat_uri, true).await;
    let total = all_rows.len() as u64;
    assert!(total > 100);

    let proj = ProjectionRequest::from_columns(
        ["id", "tag", "bucket", "text"],
        open_cold(&pair.flat_uri).await.schema(),
    );

    // 1. `take` by offset: contiguous, cross-fragment, reordered, duplicates, and tail rows
    let offset_sets: Vec<(&str, Vec<u64>)> = vec![
        ("contiguous_head", (0..15).collect()),
        (
            "cross_deleted_gap",
            vec![0, 10, 20, 30, 35, 45, 70, total - 2, total - 1],
        ),
        (
            "reordered_and_dups",
            vec![total - 1, 5, 42, 5, 0, total - 13, 42],
        ),
    ];

    for (name, offsets) in offset_sets {
        let flat = open_cold(&pair.flat_uri)
            .await
            .take(&offsets, proj.clone())
            .await
            .unwrap();
        let lsm = open_cold(&pair.lsm_uri)
            .await
            .take(&offsets, proj.clone())
            .await
            .unwrap();
        assert_eq!(
            batches_to_rows(&[flat]),
            batches_to_rows(&[lsm]),
            "take({name}) mismatch (stable={stable_row_ids})"
        );
    }

    // 2. `take_rows` by row ID: live IDs across early, middle, and tail packs + reordered/dups
    let pick = |idx: usize| all_rows[idx].row_id.unwrap();
    let live_ids = vec![
        pick(0),
        pick(11),
        pick(34),
        pick(60),
        pick(all_rows.len() - 15),
        pick(all_rows.len() - 1),
    ];
    let reordered_dup_ids = vec![
        pick(all_rows.len() - 1),
        pick(11),
        pick(60),
        pick(11),
        pick(0),
        pick(all_rows.len() - 15),
    ];

    for (name, row_ids) in [
        ("live_multi_pack", live_ids),
        ("reordered_dups", reordered_dup_ids),
    ] {
        let flat = open_cold(&pair.flat_uri)
            .await
            .take_rows(&row_ids, proj.clone())
            .await
            .unwrap();
        let lsm = open_cold(&pair.lsm_uri)
            .await
            .take_rows(&row_ids, proj.clone())
            .await
            .unwrap();
        assert_eq!(
            batches_to_rows(&[flat]),
            batches_to_rows(&[lsm]),
            "take_rows({name}) mismatch (stable={stable_row_ids})"
        );
    }

    // 3. `take_rows` including missing / deleted row IDs
    let bogus_ids = vec![pick(0), u64::MAX - 7, pick(all_rows.len() - 1)];
    let flat_res = open_cold(&pair.flat_uri)
        .await
        .take_rows(&bogus_ids, proj.clone())
        .await;
    let lsm_res = open_cold(&pair.lsm_uri)
        .await
        .take_rows(&bogus_ids, proj.clone())
        .await;
    match (flat_res, lsm_res) {
        (Ok(fb), Ok(lb)) => assert_eq!(
            batches_to_rows(&[fb]),
            batches_to_rows(&[lb]),
            "take_rows(missing) rows mismatch (stable={stable_row_ids})"
        ),
        (Err(fe), Err(le)) => assert_eq!(
            std::mem::discriminant(&fe),
            std::mem::discriminant(&le),
            "take_rows(missing) error variant mismatch: flat={fe:?} lsm={le:?}"
        ),
        (f, l) => panic!("take_rows(missing) parity mismatch: flat={f:?}, lsm={l:?}"),
    }
}

// =============================================================================
// Area 4 — Statistics, Version Diffs, Compaction Plans & Cleanup
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area4_statistics(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    // 1. DatasetStatisticsExt::calculate_data_stats
    let flat_stats = Arc::new(open_cold(&pair.flat_uri).await)
        .calculate_data_stats()
        .await
        .unwrap();
    let lsm_stats = Arc::new(open_cold(&pair.lsm_uri).await)
        .calculate_data_stats()
        .await
        .unwrap();
    let flat_fields: Vec<(u32, u64)> = flat_stats
        .fields
        .iter()
        .map(|f| (f.id, f.bytes_on_disk))
        .collect();
    let lsm_fields: Vec<(u32, u64)> = lsm_stats
        .fields
        .iter()
        .map(|f| (f.id, f.bytes_on_disk))
        .collect();
    assert!(
        flat_fields.iter().any(|(_, b)| *b > 0),
        "expected non-zero bytes_on_disk in Flat: {flat_fields:?}"
    );
    let mut stat_diffs = Vec::new();
    if flat_fields != lsm_fields {
        stat_diffs.push(format!(
            "calculate_data_stats mismatch: flat={flat_fields:?} lsm={lsm_fields:?}"
        ));
    }

    // 2. index_statistics across all 4 indexes (partial coverage!)
    for idx_name in ["vec_idx", "tag_idx", "bucket_zm", "fts_idx"] {
        let flat_raw = open_cold(&pair.flat_uri)
            .await
            .index_statistics(idx_name)
            .await
            .unwrap();
        let lsm_raw = open_cold(&pair.lsm_uri)
            .await
            .index_statistics(idx_name)
            .await
            .unwrap();
        let flat_v: serde_json::Value = serde_json::from_str(&flat_raw).unwrap();
        let lsm_v: serde_json::Value = serde_json::from_str(&lsm_raw).unwrap();
        for key in [
            "index_type",
            "metric_type",
            "num_indexed_rows",
            "num_unindexed_rows",
            "num_indexed_fragments",
            "num_unindexed_fragments",
            "num_indices",
        ] {
            if flat_v.get(key) != lsm_v.get(key) {
                stat_diffs.push(format!(
                    "index_statistics({idx_name}).{key} mismatch: flat={:?} lsm={:?}",
                    flat_v.get(key),
                    lsm_v.get(key)
                ));
            }
        }
    }

    // 3. column_value_range: None while partially covered, exact Some((min, max)) after optimize_indices
    let flat_partial_range = open_cold(&pair.flat_uri)
        .await
        .statistics()
        .column_value_range("bucket")
        .await
        .unwrap();
    let lsm_partial_range = open_cold(&pair.lsm_uri)
        .await
        .statistics()
        .column_value_range("bucket")
        .await
        .unwrap();
    if flat_partial_range.is_some() || flat_partial_range != lsm_partial_range {
        stat_diffs.push(format!(
            "partial column_value_range mismatch: flat={flat_partial_range:?} lsm={lsm_partial_range:?}"
        ));
    }

    // Optimize indices on throwaway copies and compare full-coverage column_value_range
    let flat_copy = TempStrDir::default();
    let lsm_copy = TempStrDir::default();
    copy_dir_recursive(Path::new(&pair.flat_uri), Path::new(flat_copy.as_str()));
    copy_dir_recursive(Path::new(&pair.lsm_uri), Path::new(lsm_copy.as_str()));

    open_cold(flat_copy.as_str())
        .await
        .optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap();
    open_cold(lsm_copy.as_str())
        .await
        .optimize_indices(&OptimizeOptions::default())
        .await
        .unwrap();

    let flat_full_range = open_cold(flat_copy.as_str())
        .await
        .statistics()
        .column_value_range("bucket")
        .await
        .unwrap();
    let lsm_full_range = open_cold(lsm_copy.as_str())
        .await
        .statistics()
        .column_value_range("bucket")
        .await
        .unwrap();
    if flat_full_range.is_none() || flat_full_range != lsm_full_range {
        stat_diffs.push(format!(
            "full column_value_range mismatch: flat={flat_full_range:?} lsm={lsm_full_range:?}"
        ));
    }

    // 4. column_layout_stats parity
    let flat_layout = open_cold(&pair.flat_uri)
        .await
        .resolve_column_layout_stats()
        .await
        .unwrap();
    let lsm_layout = open_cold(&pair.lsm_uri)
        .await
        .resolve_column_layout_stats()
        .await
        .unwrap();
    if flat_layout.is_empty() || flat_layout != lsm_layout {
        stat_diffs.push(format!(
            "column_layout_stats mismatch: flat_len={} lsm_len={}",
            flat_layout.len(),
            lsm_layout.len()
        ));
    }

    assert!(
        stat_diffs.is_empty(),
        "statistics parity diffs (stable={stable_row_ids}):\n  - {}",
        stat_diffs.join("\n  - ")
    );
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area4_tracked_files(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    let count_by_type = |batches: &[RecordBatch]| -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for b in batches {
            let ty_col = b
                .column_by_name("type")
                .unwrap()
                .as_dictionary::<Int8Type>();
            let values = ty_col.values().as_string::<i32>();
            for i in 0..b.num_rows() {
                let key = ty_col.keys().value(i) as usize;
                *counts.entry(values.value(key).to_string()).or_default() += 1;
            }
        }
        counts
    };

    let flat_batches: Vec<RecordBatch> = open_cold(&pair.flat_uri)
        .await
        .tracked_files()
        .await
        .try_collect()
        .await
        .unwrap();
    let lsm_batches: Vec<RecordBatch> = open_cold(&pair.lsm_uri)
        .await
        .tracked_files()
        .await
        .try_collect()
        .await
        .unwrap();

    let flat_counts = count_by_type(&flat_batches);
    let lsm_counts = count_by_type(&lsm_batches);

    // Compare data file and deletion file counts for the latest version (and across tracked files)
    // candidly excluding `manifest` / `transaction file` counts which differ by +1 for the LSM upgrade commit.
    assert!(
        flat_counts.get("data file").copied().unwrap_or(0) > 0,
        "expected tracked data files in Flat: {flat_counts:?}"
    );
    assert!(
        flat_counts.get("deletion file").copied().unwrap_or(0) > 0,
        "expected tracked deletion files in Flat: {flat_counts:?}"
    );

    // Compare specifically at each dataset's latest version so the extra LSM upgrade version doesn't skew counts.
    let latest_counts = |batches: &[RecordBatch], target_v: u64| -> BTreeMap<String, usize> {
        let mut counts = BTreeMap::new();
        for b in batches {
            let versions = b
                .column_by_name("version")
                .unwrap()
                .as_primitive::<Int64Type>();
            let ty_col = b
                .column_by_name("type")
                .unwrap()
                .as_dictionary::<Int8Type>();
            let values = ty_col.values().as_string::<i32>();
            for i in 0..b.num_rows() {
                if versions.value(i) as u64 == target_v {
                    let key = ty_col.keys().value(i) as usize;
                    *counts.entry(values.value(key).to_string()).or_default() += 1;
                }
            }
        }
        counts
    };
    let flat_v = open_cold(&pair.flat_uri).await.version().version;
    let lsm_v = open_cold(&pair.lsm_uri).await.version().version;
    let flat_latest = latest_counts(&flat_batches, flat_v);
    let lsm_latest = latest_counts(&lsm_batches, lsm_v);

    for kind in ["data file", "deletion file", "index file"] {
        assert_eq!(
            flat_latest.get(kind),
            lsm_latest.get(kind),
            "tracked_files latest-version `{kind}` mismatch (stable={stable_row_ids}): flat={flat_latest:?} lsm={lsm_latest:?} (all: flat={flat_counts:?} lsm={lsm_counts:?})"
        );
    }
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area4_version_diffs(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    let flat_base_v = open_cold(&pair.flat_uri).await.version().version;
    let lsm_base_v = open_cold(&pair.lsm_uri).await.version().version;

    // Apply identical Append + Delete + Update sequence on both
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let s = schema();
        let mut ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(500, 6))], s),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        ds.delete("id IN (2, 14, 121)").await.unwrap();
        let ds_arc = Arc::new(open_cold(uri).await);
        UpdateBuilder::new(ds_arc)
            .update_where("id IN (4, 64)")
            .unwrap()
            .set("bucket", "bucket + 100")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
    }

    let flat_ds = open_cold(&pair.flat_uri).await;
    let lsm_ds = open_cold(&pair.lsm_uri).await;

    let flat_delta = flat_ds
        .delta()
        .compared_against_version(flat_base_v)
        .build()
        .unwrap();
    let lsm_delta = lsm_ds
        .delta()
        .compared_against_version(lsm_base_v)
        .build()
        .unwrap();

    // 1. list_transactions parity
    let flat_txs = flat_delta.list_transactions().await.unwrap();
    let lsm_txs = lsm_delta.list_transactions().await.unwrap();
    let tx_tags = |txs: &[Transaction]| -> Vec<&'static str> {
        txs.iter()
            .map(|t| match t.operation {
                Operation::Append { .. } => "Append",
                Operation::Delete { .. } => "Delete",
                Operation::Update { .. } => "Update",
                Operation::Overwrite { .. } => "Overwrite",
                Operation::Rewrite { .. } => "Rewrite",
                _ => "Other",
            })
            .collect()
    };
    assert_eq!(
        tx_tags(&flat_txs),
        tx_tags(&lsm_txs),
        "delta list_transactions mismatch (stable={stable_row_ids})"
    );

    if stable_row_ids {
        // 2. Inserted rows
        let flat_ins = batches_to_rows(
            &flat_delta
                .get_inserted_rows()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        let lsm_ins = batches_to_rows(
            &lsm_delta
                .get_inserted_rows()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert_eq!(flat_ins, lsm_ins, "delta get_inserted_rows mismatch");

        // 3. Updated rows
        let flat_upd = batches_to_rows(
            &flat_delta
                .get_updated_rows()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        let lsm_upd = batches_to_rows(
            &lsm_delta
                .get_updated_rows()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert_eq!(flat_upd, lsm_upd, "delta get_updated_rows mismatch");

        // 4. Upserted rows
        let flat_ups = batches_to_rows(
            &flat_delta
                .get_upserted_rows()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        let lsm_ups = batches_to_rows(
            &lsm_delta
                .get_upserted_rows()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert_eq!(flat_ups, lsm_ups, "delta get_upserted_rows mismatch");

        // 5. Deleted row IDs
        let extract_u64 = |batches: &[RecordBatch]| -> BTreeSet<u64> {
            let mut s = BTreeSet::new();
            for b in batches {
                let col = b.column(0).as_primitive::<UInt64Type>();
                for i in 0..b.num_rows() {
                    s.insert(col.value(i));
                }
            }
            s
        };
        let flat_del = extract_u64(
            &flat_delta
                .get_deleted_row_ids()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        let lsm_del = extract_u64(
            &lsm_delta
                .get_deleted_row_ids()
                .await
                .unwrap()
                .try_collect::<Vec<_>>()
                .await
                .unwrap(),
        );
        assert!(!flat_del.is_empty());
        assert_eq!(flat_del, lsm_del, "delta get_deleted_row_ids mismatch");
    } else {
        // On stable_row_ids=false, verify error/result parity on row-level delta calls.
        let flat_ins = flat_delta.get_inserted_rows().await;
        let lsm_ins = lsm_delta.get_inserted_rows().await;
        assert_eq!(
            flat_ins.is_ok(),
            lsm_ins.is_ok(),
            "stable=false delta get_inserted_rows ok/err parity mismatch: flat={} lsm={}",
            flat_ins.is_ok(),
            lsm_ins.is_ok()
        );
    }
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area4_compaction_plan(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    let opts = CompactionOptions {
        target_rows_per_fragment: 40,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.05,
        // `execute_tasks_with_stages` collects task results via `buffer_unordered`, so
        // fix single-threaded execution to keep fragment commit order deterministic
        // between Flat and LSM for ordered scan comparisons.
        num_threads: Some(1),
        ..Default::default()
    };

    let flat_plan = plan_compaction(&open_cold(&pair.flat_uri).await, &opts)
        .await
        .unwrap();
    let lsm_plan = plan_compaction(&open_cold(&pair.lsm_uri).await, &opts)
        .await
        .unwrap();

    let flat_groups: Vec<Vec<u64>> = flat_plan
        .tasks
        .iter()
        .map(|t| t.fragments.iter().map(|f| f.id).collect())
        .collect();
    let lsm_groups: Vec<Vec<u64>> = lsm_plan
        .tasks
        .iter()
        .map(|t| t.fragments.iter().map(|f| f.id).collect())
        .collect();
    assert!(
        !flat_groups.is_empty(),
        "expected non-empty compaction plan"
    );
    assert_eq!(
        flat_groups, lsm_groups,
        "plan_compaction tasks mismatch (stable={stable_row_ids})"
    );
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area4_cleanup_on_throwaway_copies(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    // Strictly copy to throwaway tempdirs before mutating or cleaning!
    let flat_tmp = TempStrDir::default();
    let lsm_tmp = TempStrDir::default();
    copy_dir_recursive(Path::new(&pair.flat_uri), Path::new(flat_tmp.as_str()));
    copy_dir_recursive(Path::new(&pair.lsm_uri), Path::new(lsm_tmp.as_str()));

    // Compact + overwrite on both throwaway copies so unreferenced data/deletion/index/tx files exist.
    let compact_opts = CompactionOptions {
        target_rows_per_fragment: 40,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.05,
        num_threads: Some(1),
        ..Default::default()
    };
    for uri in [flat_tmp.as_str(), lsm_tmp.as_str()] {
        let mut ds = open_cold(uri).await;
        compact_files(&mut ds, compact_opts.clone(), None)
            .await
            .unwrap();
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
    }

    let policy = CleanupPolicyBuilder::default()
        .before_timestamp(Utc::now() + TimeDelta::days(1))
        .delete_unverified(true)
        .build();

    let flat_ds = open_cold(flat_tmp.as_str()).await;
    let lsm_ds = open_cold(lsm_tmp.as_str()).await;

    let flat_exp = flat_ds
        .cleanup(policy.clone())
        .with_max_candidate_files(10_000)
        .explain()
        .await
        .unwrap();
    let lsm_exp = lsm_ds
        .cleanup(policy.clone())
        .with_max_candidate_files(10_000)
        .explain()
        .await
        .unwrap();

    // Candidate file counts by logical kind (excluding Manifest/_meta format-specific differences)
    let count_kinds = |files: &[lance::dataset::cleanup::CleanupCandidateFile]| {
        let mut map: BTreeMap<String, usize> = BTreeMap::new();
        for f in files {
            *map.entry(format!("{:?}", f.kind)).or_default() += 1;
        }
        map
    };
    let flat_kinds = count_kinds(&flat_exp.candidate_files);
    let lsm_kinds = count_kinds(&lsm_exp.candidate_files);

    assert_eq!(
        flat_exp.stats.data_files_removed, lsm_exp.stats.data_files_removed,
        "cleanup explain data_files_removed mismatch (stable={stable_row_ids}): flat_kinds={flat_kinds:?} lsm_kinds={lsm_kinds:?}"
    );
    assert_eq!(
        flat_exp.stats.deletion_files_removed, lsm_exp.stats.deletion_files_removed,
        "cleanup explain deletion_files_removed mismatch (stable={stable_row_ids}): flat_kinds={flat_kinds:?} lsm_kinds={lsm_kinds:?}"
    );
    assert_eq!(
        flat_exp.stats.index_files_removed, lsm_exp.stats.index_files_removed,
        "cleanup explain index_files_removed mismatch (stable={stable_row_ids}): flat_kinds={flat_kinds:?} lsm_kinds={lsm_kinds:?}"
    );
    for k in [
        CleanupFileKind::Data,
        CleanupFileKind::Deletion,
        CleanupFileKind::Index,
    ] {
        let key = format!("{k:?}");
        assert_eq!(
            flat_kinds.get(&key),
            lsm_kinds.get(&key),
            "cleanup explain candidate_files[{key}] count mismatch (stable={stable_row_ids}): flat={flat_kinds:?} lsm={lsm_kinds:?}"
        );
    }

    // Execute cleanup on both throwaway copies and compare RemovalStats
    let flat_rep = open_cold(flat_tmp.as_str())
        .await
        .cleanup(policy.clone())
        .execute_with_report()
        .await
        .unwrap();
    let lsm_rep = open_cold(lsm_tmp.as_str())
        .await
        .cleanup(policy)
        .execute_with_report()
        .await
        .unwrap();

    assert_eq!(flat_rep.stats.failed_deletes, 0);
    assert_eq!(lsm_rep.stats.failed_deletes, 0);
    assert_eq!(
        flat_rep.stats.data_files_removed, lsm_rep.stats.data_files_removed,
        "cleanup execute data_files_removed mismatch (stable={stable_row_ids})"
    );
    assert_eq!(
        flat_rep.stats.deletion_files_removed, lsm_rep.stats.deletion_files_removed,
        "cleanup execute deletion_files_removed mismatch (stable={stable_row_ids})"
    );
    assert_eq!(
        flat_rep.stats.index_files_removed, lsm_rep.stats.index_files_removed,
        "cleanup execute index_files_removed mismatch (stable={stable_row_ids})"
    );

    // Cold reopen cleaned throwaway copies and verify post-cleanup data is intact and identical!
    let flat_after = scan_all_rows_cold(flat_tmp.as_str(), false).await;
    let lsm_after = scan_all_rows_cold(lsm_tmp.as_str(), false).await;
    assert_eq!(flat_after.len(), 18);
    assert_eq!(
        flat_after, lsm_after,
        "post-cleanup cold scan mismatch (stable={stable_row_ids})"
    );
}

// =============================================================================
// Area 5 — Every Supported Write Followed by Cold Scan AND Indexed Query
// =============================================================================

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_append(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(300, 15))], schema()),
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
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Append(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_delete_partial_and_whole(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    // Partial delete across indexed + tail fragments
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
        ds.delete("id IN (2, 14, 74, 122, 134)").await.unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Delete-partial(stable={stable_row_ids})"),
        true,
    )
    .await;

    // Whole-fragment delete (frag 5: ids 60..72)
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
        ds.delete("id >= 60 AND id < 72").await.unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Delete-whole(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_update(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds = Arc::new(open_cold(uri).await);
        UpdateBuilder::new(ds)
            .update_where("tag = 1")
            .unwrap()
            .set("bucket", "bucket + 1000")
            .unwrap()
            .set("tag", "2")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Update(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_merge_insert(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    // Source batch: updates existing ids (2, 14, 122), inserts new ids (400..406),
    // and deletes unmatched target rows where `id >= 126`.
    let src_ids = [2, 14, 122, 400, 401, 402, 403, 404, 405];
    let tags: Vec<i32> = src_ids.iter().map(|_| 2).collect();
    let buckets: Vec<i32> = src_ids.iter().map(|i| i + 5000).collect();
    let texts: Vec<String> = src_ids
        .iter()
        .map(|i| format!("lance rust photon merged_doc_{i}"))
        .collect();
    let vals: Vec<f32> = src_ids
        .iter()
        .flat_map(|i| {
            let base = *i as f32;
            (0..DIM).map(move |d| base * 0.13 + (d as f32) * 0.07 + 0.005)
        })
        .collect();
    let vec_arr =
        FixedSizeListArray::try_new_from_values(Float32Array::from(vals), DIM as i32).unwrap();
    let src_batch = RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int32Array::from(src_ids.to_vec())),
            Arc::new(Int32Array::from(tags)),
            Arc::new(Int32Array::from(buckets)),
            Arc::new(StringArray::from(texts)),
            Arc::new(vec_arr),
        ],
    )
    .unwrap();

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds = Arc::new(open_cold(uri).await);
        let mut builder = MergeInsertBuilder::try_new(ds, vec!["id".into()]).unwrap();
        builder
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .when_not_matched_by_source(WhenNotMatchedBySource::DeleteIf(
                col("id").gt_eq(lit(126)),
            ));
        let job = builder.try_build().unwrap();
        let reader = RecordBatchIterator::new(vec![Ok(src_batch.clone())], schema());
        job.execute_reader(Box::new(reader)).await.unwrap();
    }

    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("MergeInsert(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_rewrite_compaction(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    let opts = CompactionOptions {
        target_rows_per_fragment: 40,
        materialize_deletions: true,
        materialize_deletions_threshold: 0.05,
        // `execute_tasks_with_stages` collects task results via `buffer_unordered`, so
        // fix single-threaded execution to keep fragment commit order deterministic
        // between Flat and LSM for ordered scan comparisons.
        num_threads: Some(1),
        ..Default::default()
    };
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
        compact_files(&mut ds, opts.clone(), None).await.unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Rewrite/Compaction(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_create_index_and_optimize(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
        ds.create_index(
            &["id"],
            IndexType::Scalar,
            Some("id_idx".into()),
            &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
            true,
        )
        .await
        .unwrap();
        ds.optimize_indices(&OptimizeOptions::default())
            .await
            .unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("CreateIndex+Optimize(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_overwrite(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(700, 24))], schema()),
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
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Overwrite(stable={stable_row_ids})"),
        false,
    )
    .await;
    // Also rebuild an index after Overwrite and verify indexed query parity on both!
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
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
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Overwrite+Reindex(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_restore(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    let flat_prev_v = open_cold(&pair.flat_uri).await.version().version;
    let lsm_prev_v = open_cold(&pair.lsm_uri).await.version().version;

    // Mutate both, then restore each to its saved version
    for (uri, prev_v) in [(&pair.flat_uri, flat_prev_v), (&pair.lsm_uri, lsm_prev_v)] {
        let mut ds = open_cold(uri).await;
        ds.delete("tag = 2").await.unwrap();
        let mut old = open_cold(uri).await.checkout_version(prev_v).await.unwrap();
        old.restore().await.unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("Restore(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_update_config(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let mut ds = open_cold(uri).await;
        ds.update_config([("parity.k1", Some("v1")), ("parity.k2", Some("v2"))])
            .await
            .unwrap();
        let mut ds = open_cold(uri).await;
        ds.update_config([("parity.k2", None::<&str>), ("parity.k3", Some("v3"))])
            .await
            .unwrap();
    }
    let flat_cfg = open_cold(&pair.flat_uri).await.config().clone();
    let lsm_cfg = open_cold(&pair.lsm_uri).await.config().clone();
    for k in ["parity.k1", "parity.k2", "parity.k3"] {
        assert_eq!(
            flat_cfg.get(k),
            lsm_cfg.get(k),
            "UpdateConfig key `{k}` mismatch (stable={stable_row_ids})"
        );
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("UpdateConfig(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_staged_commit_builder(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds = Arc::new(open_cold(uri).await);
        let tx = InsertBuilder::new(ds.clone())
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            })
            .execute_uncommitted(vec![make_batch(800, 12)])
            .await
            .unwrap();
        CommitBuilder::new(ds).execute(tx).await.unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("StagedCommitBuilder(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_staged_transaction(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;

    for uri in [&pair.flat_uri, &pair.lsm_uri] {
        let ds = open_cold(uri).await;
        let mut tx = ds.begin_experimental_transaction().await.unwrap();
        tx.append(vec![make_batch(850, 8)]).await.unwrap();
        tx.update()
            .unwrap()
            .update_where("id IN (2, 852)")
            .unwrap()
            .set("bucket", "bucket + 2000")
            .unwrap()
            .execute()
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    assert_cold_scan_and_indexed_parity(
        &pair.flat_uri,
        &pair.lsm_uri,
        &format!("StagedTransaction(stable={stable_row_ids})"),
        true,
    )
    .await;
}

#[rstest]
#[case::stable_off(false)]
#[case::stable_on(true)]
#[tokio::test]
async fn parity_area5_write_deep_clone(#[case] stable_row_ids: bool) {
    let pair = build_parity_pair(stable_row_ids).await;
    let flat_clone_dir = TempStrDir::default();
    let lsm_clone_dir = TempStrDir::default();

    let mut flat_ds = open_cold(&pair.flat_uri).await;
    let flat_v = flat_ds.version().version;
    flat_ds
        .deep_clone(flat_clone_dir.as_str(), flat_v, None)
        .await
        .unwrap();

    let mut lsm_ds = open_cold(&pair.lsm_uri).await;
    let lsm_v = lsm_ds.version().version;
    lsm_ds
        .deep_clone(lsm_clone_dir.as_str(), lsm_v, None)
        .await
        .unwrap();

    assert_cold_scan_and_indexed_parity(
        flat_clone_dir.as_str(),
        lsm_clone_dir.as_str(),
        &format!("DeepClone(stable={stable_row_ids})"),
        true,
    )
    .await;
}
