// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Private Manifest LSM proof for filtered vector and full-text (FTS) search
//! prefilter fragment lookup parity against Flat.
//!
//! Proves on cold-reopened multi-pack Manifest LSM tables (`manifest.fragments`
//! empty, 0-cap `SstCache` AND default `Session`):
//! 1. Filtered vector search (`prefilter=true`, indexed & unindexed filters,
//!    partial index coverage, deletions, `with_fragments`, `fast_search`) matches
//!    Flat 100% for both `stable_row_ids=false` and `stable_row_ids=true`.
//! 2. Filtered full-text (FTS) search (`prefilter=true`, indexed & unindexed
//!    filters, partial index coverage, deletions, `with_fragments`, `fast_search`)
//!    matches Flat 100% for both `stable_row_ids=false` and `stable_row_ids=true`.
//! 3. Cold L2 pack-read diagnostics (`IOTracker` + `LsmReadDiagnosticsSnapshot`)
//!    candidly report pack locality for `with_fragments` vs full-table filtered
//!    vector & FTS searches.

use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance_arrow::FixedSizeListArrayExt;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::scalar::{
    BuiltinIndexType, FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams,
};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::{IOTracker, IoStats};
use lance_linalg::distance::MetricType;
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmConfig, LsmReadDiagnosticsSnapshot, SstCache,
};
use lance_table_runtime::TableView;
use rstest::rstest;

const DIM: usize = 8;

fn lsm_config_multipack() -> LsmConfig {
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

fn schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("tag", DataType::Int32, false),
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

fn make_batch(start: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count).collect();
    let tags: Vec<i32> = ids.iter().map(|i| i % 4).collect();
    let texts: Vec<String> = ids
        .iter()
        .map(|i| format!("lance rust prefilter doc_{i} bucket_{}", i % 4))
        .collect();
    let vals: Vec<f32> = ids
        .iter()
        .flat_map(|i| (0..DIM).map(move |d| (*i as f32) * 0.01 + (d as f32) * 0.1))
        .collect();
    let vec_arr =
        FixedSizeListArray::try_new_from_values(Float32Array::from(vals), DIM as i32).unwrap();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(tags)),
            Arc::new(StringArray::from(texts)),
            Arc::new(vec_arr),
        ],
    )
    .unwrap()
}

async fn build_dataset(
    uri: &str,
    num_indexed_frags: i32,
    rows_per_frag: i32,
    stable_row_ids: bool,
    upgrade_to_lsm: bool,
) -> Dataset {
    let s = schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, rows_per_frag))], s.clone()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    for frag_idx in 1..num_indexed_frags {
        ds = Dataset::write(
            RecordBatchIterator::new(
                vec![Ok(make_batch(frag_idx * rows_per_frag, rows_per_frag))],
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

    // Create IVF_FLAT vector index, Inverted FTS index, and BTree scalar index on `tag`.
    let vec_params = VectorIndexParams::ivf_flat(2, MetricType::L2);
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
        &["text"],
        IndexType::Inverted,
        Some("fts_idx".into()),
        &InvertedIndexParams::default(),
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

    // Delete a few rows so deletions are exercised across both Flat and LSM.
    ds.delete("id IN (1, 5, 17, 33)").await.unwrap();

    // Append 1 extra unindexed fragment to exercise partial index coverage.
    let tail_start = num_indexed_frags * rows_per_frag;
    ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(tail_start, rows_per_frag))], s),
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
    ds
}

async fn open_cold(uri: &str, cache_enabled: bool) -> (Dataset, Arc<IOTracker>) {
    let tracker = Arc::new(IOTracker::default());
    let session = if cache_enabled {
        Session::default()
    } else {
        Session::new(0, 0, Default::default())
            .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)))
    };
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(session))
        .with_store_params(StorageParams {
            backend_wrappers: vec![tracker.clone()],
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    (ds, tracker)
}

async fn frag_l2_pack_info(dataset: &Dataset) -> Vec<(String, u64, u64)> {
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
        .iter()
        .map(|p| {
            (
                p.object
                    .as_ref()
                    .expect("pack object")
                    .relative_path
                    .clone(),
                p.min_fragment_id,
                p.max_fragment_id,
            )
        })
        .collect()
}

fn summarize_packs(stats: &IoStats, l2_packs: &[(String, u64, u64)]) -> (usize, usize, usize) {
    let mut meta_gets = 0usize;
    let mut pack_gets = 0usize;
    let mut distinct = BTreeSet::new();
    for rec in &stats.requests {
        if !rec.method.starts_with("get") {
            continue;
        }
        let path = rec.path.as_ref();
        if !path.contains("/_meta/") {
            continue;
        }
        meta_gets += 1;
        if let Some((pack_rel, _, _)) = l2_packs.iter().find(|(rel, _, _)| path.ends_with(rel)) {
            pack_gets += 1;
            distinct.insert(pack_rel.clone());
        }
    }
    (meta_gets, pack_gets, distinct.len())
}

#[allow(clippy::too_many_arguments)]
fn record_diag(
    label: &str,
    stable_row_ids: bool,
    cache_enabled: bool,
    meta_gets: usize,
    pack_gets: usize,
    distinct_packs: usize,
    total_packs: usize,
    before: LsmReadDiagnosticsSnapshot,
    after: LsmReadDiagnosticsSnapshot,
) {
    if let Ok(path) = std::env::var("LANCE_PREFILTER_METRICS_OUT") {
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let sb_gets = after.superblock_misses - before.superblock_misses;
            let sb_hits = after.superblock_hits - before.superblock_hits;
            let leaf_lookups =
                (after.leaf_hits - before.leaf_hits) + (after.leaf_misses - before.leaf_misses);
            let _ = writeln!(
                f,
                "{label} | stable={stable_row_ids} | cache={cache_enabled} | meta_gets={meta_gets} | pack_gets={pack_gets} ({distinct_packs}/{total_packs} distinct) | sb_calls={} (hits={sb_hits}, gets={sb_gets}) | leaf_lookups={leaf_lookups}",
                sb_hits + sb_gets
            );
        }
    }
}

async fn collect_ids(mut scanner: lance::dataset::scanner::Scanner) -> BTreeSet<i32> {
    let batches: Vec<RecordBatch> = scanner
        .project(&["id"])
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
        .collect()
}

#[rstest]
#[case::physical_row_ids(false)]
#[case::stable_row_ids(true)]
#[tokio::test]
async fn prefilter_vector_and_fts_cold_reopen_parity(#[case] stable_row_ids: bool) {
    let flat_dir = TempStrDir::default();
    let lsm_dir = TempStrDir::default();
    let flat_uri = flat_dir.to_string();
    let lsm_uri = lsm_dir.to_string();

    // 63 indexed fragments + 1 unindexed tail fragment = 64 fragments (4 L2 packs of 16).
    let _ = build_dataset(&flat_uri, 63, 4, stable_row_ids, false).await;
    let lsm_built = build_dataset(&lsm_uri, 63, 4, stable_row_ids, true).await;
    let l2_packs = frag_l2_pack_info(&lsm_built).await;
    assert_eq!(l2_packs.len(), 4, "expected 4 L2 packs");
    let pack2 = &l2_packs[2];

    let qvec = Float32Array::from_iter_values((0..DIM).map(|d| 0.5 + (d as f32) * 0.1));

    for cache_enabled in [true, false] {
        // 1. Filtered vector search (prefilter=true, indexed scalar `tag = 1`, partial coverage + deletions).
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;
            assert!(lsm.manifest().fragments.is_empty());

            let mut fs = flat.scan();
            fs.nearest("vec", &qvec, 20)
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let flat_ids = collect_ids(fs).await;

            let _ = tracker.incremental_stats();
            let d0 = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls = lsm.scan();
            ls.nearest("vec", &qvec, 20)
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let lsm_ids = collect_ids(ls).await;
            let (mg, pg, dp) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "vec_filtered_indexed_full",
                stable_row_ids,
                cache_enabled,
                mg,
                pg,
                dp,
                l2_packs.len(),
                d0,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(flat_ids.len(), 20);
            assert_eq!(lsm_ids, flat_ids);
            assert!(!lsm_ids.contains(&1) && !lsm_ids.contains(&5));
        }

        // 2. Filtered vector search (prefilter=true, unindexed predicate `id >= 20 AND id < 80`).
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;

            let mut fs = flat.scan();
            fs.nearest("vec", &qvec, 20)
                .unwrap()
                .filter("id >= 20 AND id < 80")
                .unwrap()
                .prefilter(true);
            let flat_ids = collect_ids(fs).await;

            let _ = tracker.incremental_stats();
            let d0 = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls = lsm.scan();
            ls.nearest("vec", &qvec, 20)
                .unwrap()
                .filter("id >= 20 AND id < 80")
                .unwrap()
                .prefilter(true);
            let lsm_ids = collect_ids(ls).await;
            let (mg, pg, dp) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "vec_filtered_unindexed_full",
                stable_row_ids,
                cache_enabled,
                mg,
                pg,
                dp,
                l2_packs.len(),
                d0,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(flat_ids.len(), 20);
            assert_eq!(lsm_ids, flat_ids);
        }

        // 3. Filtered vector search with `fast_search(true)` (skips unindexed tail fragment).
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;

            let mut fs = flat.scan();
            fs.nearest("vec", &qvec, 20)
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true)
                .fast_search();
            let flat_ids = collect_ids(fs).await;

            let _ = tracker.incremental_stats();
            let d0 = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls = lsm.scan();
            ls.nearest("vec", &qvec, 20)
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true)
                .fast_search();
            let lsm_ids = collect_ids(ls).await;
            let (mg, pg, dp) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "vec_filtered_indexed_fast_search",
                stable_row_ids,
                cache_enabled,
                mg,
                pg,
                dp,
                l2_packs.len(),
                d0,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(flat_ids.len(), 20);
            assert_eq!(lsm_ids, flat_ids);
            // Tail fragment ids (252..256) must be absent under fast_search.
            assert!(lsm_ids.iter().all(|&id| id < 252));
        }

        // 4. Filtered vector search with `.with_fragments([f_pack2, f_pack2 + 1])` scoped to pack 2.
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;
            let f0 = pack2.1;
            let f1 = pack2.1 + 1;
            let flat_frags: Vec<_> = flat
                .fragments()
                .iter()
                .filter(|f| f.id == f0 || f.id == f1)
                .cloned()
                .collect();
            let lsm_frags = vec![
                TableView::from(&lsm_built)
                    .resolve_fragment(f0)
                    .await
                    .unwrap()
                    .unwrap(),
                TableView::from(&lsm_built)
                    .resolve_fragment(f1)
                    .await
                    .unwrap()
                    .unwrap(),
            ];

            let mut fs = flat.scan();
            fs.with_fragments(flat_frags)
                .nearest("vec", &qvec, 20)
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let flat_ids = collect_ids(fs).await;

            let _ = tracker.incremental_stats();
            let d0 = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls = lsm.scan();
            ls.with_fragments(lsm_frags)
                .nearest("vec", &qvec, 20)
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let lsm_ids = collect_ids(ls).await;
            let (mg, pg, dp) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "vec_filtered_indexed_with_fragments_pack2",
                stable_row_ids,
                cache_enabled,
                mg,
                pg,
                dp,
                l2_packs.len(),
                d0,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert!(!flat_ids.is_empty());
            assert_eq!(lsm_ids, flat_ids);
        }

        // 5. Filtered FTS search (prefilter=true, indexed scalar `tag = 1`, partial coverage + deletions).
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;

            let mut fs = flat.scan();
            fs.full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let flat_ids = collect_ids(fs).await;

            let _ = tracker.incremental_stats();
            let d0 = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls = lsm.scan();
            ls.full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let lsm_ids = collect_ids(ls).await;
            let (mg, pg, dp) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "fts_filtered_indexed_full",
                stable_row_ids,
                cache_enabled,
                mg,
                pg,
                dp,
                l2_packs.len(),
                d0,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(flat_ids.len(), 60); // 64 tag==1 rows minus 4 deleted (1,5,17,33)
            assert_eq!(lsm_ids, flat_ids);
        }

        // 6. Filtered FTS search (prefilter=true, unindexed predicate `id >= 20 AND id < 80`).
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;

            let mut fs = flat.scan();
            fs.full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("id >= 20 AND id < 80")
                .unwrap()
                .prefilter(true);
            let flat_ids = collect_ids(fs).await;

            let _ = tracker.incremental_stats();
            let d0 = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls = lsm.scan();
            ls.full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("id >= 20 AND id < 80")
                .unwrap()
                .prefilter(true);
            let lsm_ids = collect_ids(ls).await;
            let (mg, pg, dp) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "fts_filtered_unindexed_full",
                stable_row_ids,
                cache_enabled,
                mg,
                pg,
                dp,
                l2_packs.len(),
                d0,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(flat_ids.len(), 59); // 60 rows minus deleted id=33
            assert_eq!(lsm_ids, flat_ids);
        }

        // 7. Filtered FTS search with `fast_search(true)` and `.with_fragments([f_pack2, f_pack2 + 1])`.
        {
            let (flat, _) = open_cold(&flat_uri, cache_enabled).await;
            let (lsm, tracker) = open_cold(&lsm_uri, cache_enabled).await;
            let f0 = pack2.1;
            let f1 = pack2.1 + 1;
            let flat_frags: Vec<_> = flat
                .fragments()
                .iter()
                .filter(|f| f.id == f0 || f.id == f1)
                .cloned()
                .collect();
            let lsm_frags = vec![
                TableView::from(&lsm_built)
                    .resolve_fragment(f0)
                    .await
                    .unwrap()
                    .unwrap(),
                TableView::from(&lsm_built)
                    .resolve_fragment(f1)
                    .await
                    .unwrap()
                    .unwrap(),
            ];

            let mut fs_fast = flat.scan();
            fs_fast
                .full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true)
                .fast_search();
            let flat_fast_ids = collect_ids(fs_fast).await;

            let _ = tracker.incremental_stats();
            let d0_fast = lsm.lsm_reader().cache().diagnostics().snapshot();
            let mut ls_fast = lsm.scan();
            ls_fast
                .full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true)
                .fast_search();
            let lsm_fast_ids = collect_ids(ls_fast).await;
            let (mg_f, pg_f, dp_f) = summarize_packs(&tracker.incremental_stats(), &l2_packs);
            record_diag(
                "fts_filtered_indexed_fast_search",
                stable_row_ids,
                cache_enabled,
                mg_f,
                pg_f,
                dp_f,
                l2_packs.len(),
                d0_fast,
                lsm.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(lsm_fast_ids, flat_fast_ids);
            assert!(lsm_fast_ids.iter().all(|&id| id < 252));

            let (lsm_wf, tracker_wf) = open_cold(&lsm_uri, cache_enabled).await;
            let mut fs_wf = flat.scan();
            fs_wf
                .with_fragments(flat_frags)
                .full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let flat_wf_ids = collect_ids(fs_wf).await;

            let _ = tracker_wf.incremental_stats();
            let d0_wf = lsm_wf.lsm_reader().cache().diagnostics().snapshot();
            let mut ls_wf = lsm_wf.scan();
            ls_wf
                .with_fragments(lsm_frags)
                .full_text_search(FullTextSearchQuery::new("prefilter".into()).limit(Some(500)))
                .unwrap()
                .filter("tag = 1")
                .unwrap()
                .prefilter(true);
            let lsm_wf_ids = collect_ids(ls_wf).await;
            let (mg_w, pg_w, dp_w) = summarize_packs(&tracker_wf.incremental_stats(), &l2_packs);
            record_diag(
                "fts_filtered_indexed_with_fragments_pack2",
                stable_row_ids,
                cache_enabled,
                mg_w,
                pg_w,
                dp_w,
                l2_packs.len(),
                d0_wf,
                lsm_wf.lsm_reader().cache().diagnostics().snapshot(),
            );
            assert_eq!(flat_wf_ids.len(), 2);
            assert_eq!(lsm_wf_ids, flat_wf_ids);
        }
    }
}
