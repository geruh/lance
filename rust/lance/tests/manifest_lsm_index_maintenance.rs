// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Regression tests comparing Flat and external Manifest LSM index maintenance
//! across in-place column updates (`Operation::Update` / `RewriteColumns`),
//! row-rewrite updates (`UpdateBuilder`), compaction (`Operation::Rewrite`),
//! fragment reuse history (tagged and v0), concurrent retries, and metadata I/O.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::index::DatasetIndexRemapperOptions;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::transaction::{Operation, Transaction, UpdateMode, UpdatedFragmentOffsets};
use lance::dataset::{
    CommitBuilder, MergeInsertBuilder, MergeInsertWriteMode, UpdateBuilder, WhenMatched,
    WhenNotMatched, WriteMode, WriteParams,
};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::{IOTracker, IoRequestRecord};
use lance_table::feature_flags::{FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS, FLAG_FRAGMENT_REUSE_INDEX};
use lance_table::format::{IndexMetadata, LsmDomain, pb};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use lance_table::transaction::RewriteGroup;
use prost::Message;
use roaring::RoaringTreemap;
use rstest::rstest;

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

fn schema_3col() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
        ArrowField::new("keep", DataType::Int32, false),
    ]))
}

fn make_batch(start: i32, count: i32) -> RecordBatch {
    let vals = Arc::new(Int32Array::from_iter_values(start..start + count));
    RecordBatch::try_new(schema_3col(), vec![vals.clone(), vals.clone(), vals])
        .expect("build batch")
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("open cold dataset")
}

async fn open_cold_tracked(uri: &str) -> (Arc<Dataset>, Arc<IOTracker>) {
    let tracker = Arc::new(IOTracker::default());
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .with_store_params(StorageParams {
            backend_wrappers: vec![tracker.clone()],
            ..Default::default()
        })
        .load()
        .await
        .expect("open cold tracked dataset");
    (Arc::new(ds), tracker)
}

fn is_read_method(method: &str) -> bool {
    matches!(
        method,
        "get" | "get_opts" | "get_range" | "get_ranges" | "head" | "open_file" | "read"
    )
}

async fn frag_l2_pack_paths(dataset: &Dataset) -> Vec<String> {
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
            p.object
                .as_ref()
                .expect("pack object")
                .relative_path
                .clone()
        })
        .collect()
}

#[allow(dead_code)]
struct MetaIoSummary {
    total_meta_reads: usize,
    frag_sst_reads: usize,
    idx_sst_reads: usize,
    touched_l2_packs: BTreeSet<String>,
}

fn summarize_meta_io(requests: &[IoRequestRecord], pack_paths: &[String]) -> MetaIoSummary {
    let mut total_meta_reads = 0usize;
    let mut frag_sst_reads = 0usize;
    let mut idx_sst_reads = 0usize;
    let mut touched_l2_packs = BTreeSet::new();
    for r in requests {
        if !is_read_method(r.method) {
            continue;
        }
        let path = r.path.as_ref();
        if path.contains("_meta/") {
            total_meta_reads += 1;
            if path.contains("_meta/sst/fb-") || path.contains("_meta/sst/fd-") {
                frag_sst_reads += 1;
            } else if path.contains("_meta/sst/ib-") || path.contains("_meta/sst/id-") {
                idx_sst_reads += 1;
            }
        }
        if let Some(pack) = pack_paths.iter().find(|pack| path.ends_with(pack.as_str())) {
            touched_l2_packs.insert(pack.clone());
        }
    }
    MetaIoSummary {
        total_meta_reads,
        frag_sst_reads,
        idx_sst_reads,
        touched_l2_packs,
    }
}

async fn filter_ids(
    dataset: &Dataset,
    predicate: &str,
    use_scalar_index: bool,
) -> (Vec<i32>, String) {
    let mut scan = dataset.scan();
    scan.project(&["id"])
        .expect("project id")
        .filter(predicate)
        .expect("filter")
        .use_scalar_index(use_scalar_index);
    let plan = scan.explain_plan(false).await.expect("explain plan");
    if !use_scalar_index {
        assert!(
            !plan.contains("ScalarIndexQuery"),
            "forced-unindexed scan unexpectedly planned ScalarIndexQuery for `{predicate}`:\n{plan}"
        );
    }
    let batches = scan
        .try_into_stream()
        .await
        .expect("stream filtered ids")
        .try_collect::<Vec<_>>()
        .await
        .expect("collect filtered ids");
    let mut ids = Vec::new();
    for batch in batches {
        ids.extend_from_slice(batch["id"].as_primitive::<Int32Type>().values());
    }
    ids.sort_unstable();
    (ids, plan)
}

async fn read_id_j_map(dataset: &Dataset) -> BTreeMap<i32, i32> {
    let batches = dataset
        .scan()
        .project(&["id", "j"])
        .expect("project id,j")
        .try_into_stream()
        .await
        .expect("stream id,j")
        .try_collect::<Vec<_>>()
        .await
        .expect("collect id,j");
    let mut out = BTreeMap::new();
    for batch in batches {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let js = batch["j"].as_primitive::<Int32Type>();
        for i in 0..batch.num_rows() {
            let prev = out.insert(ids.value(i), js.value(i));
            assert!(prev.is_none(), "duplicate id {}", ids.value(i));
        }
    }
    out
}

async fn index_by_name(dataset: &Dataset, name: &str) -> Option<IndexMetadata> {
    dataset
        .load_indices()
        .await
        .expect("load indices")
        .iter()
        .find(|idx| idx.name == name)
        .cloned()
}

async fn collect_delta_updated(dataset: &Dataset, against_version: u64) -> Vec<(i32, i32)> {
    let builder = dataset
        .delta()
        .compared_against_version(against_version)
        .build()
        .expect("build delta");
    let mut upd = Vec::new();
    let mut stream = builder.get_updated_rows().await.expect("updated rows");
    while let Some(batch) = stream.try_next().await.expect("next updated") {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let js = batch["j"].as_primitive::<Int32Type>();
        for i in 0..batch.num_rows() {
            upd.push((ids.value(i), js.value(i)));
        }
    }
    upd.sort_unstable();
    upd
}

async fn collect_delta_inserted(dataset: &Dataset, against_version: u64) -> Vec<i32> {
    let builder = dataset
        .delta()
        .compared_against_version(against_version)
        .build()
        .expect("build delta");
    let mut ins = Vec::new();
    let mut stream = builder.get_inserted_rows().await.expect("inserted rows");
    while let Some(batch) = stream.try_next().await.expect("next inserted") {
        ins.extend_from_slice(batch["id"].as_primitive::<Int32Type>().values());
    }
    ins.sort_unstable();
    ins
}

async fn create_dataset(
    uri: &str,
    external_lsm: bool,
    stable_row_ids: bool,
    num_rows: i32,
    rows_per_file: usize,
) -> Dataset {
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(make_batch(0, num_rows))], schema_3col()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: rows_per_file,
            ..Default::default()
        }),
    )
    .await
    .expect("create dataset");
    if external_lsm {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
    }
    ds
}

async fn run_rewrite_columns(uri: &str, pairs: Vec<(i32, i32)>) -> Dataset {
    let src_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
    ]));
    let (ids, js): (Vec<i32>, Vec<i32>) = pairs.into_iter().unzip();
    let src = RecordBatch::try_new(
        src_schema.clone(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(js)),
        ],
    )
    .expect("build rewrite src");
    let (ds, stats) =
        MergeInsertBuilder::try_new(Arc::new(open_cold(uri).await), vec!["id".to_string()])
            .expect("merge insert builder")
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::DoNothing)
            .write_mode(MergeInsertWriteMode::RewriteColumns)
            .try_build()
            .expect("build merge insert")
            .execute_reader(RecordBatchIterator::new([Ok(src)], src_schema))
            .await
            .expect("execute RewriteColumns");
    assert!(stats.num_updated_rows > 0);
    Arc::try_unwrap(ds).unwrap_or_else(|d| (*d).clone())
}

/// Issue A: In-place `RewriteColumns` update on an indexed column `j` must
/// withdraw coverage ONLY for the rewritten fragments, leave untouched
/// fragments and unrelated indices (`id_btree`) intact, return exact answers
/// under both indexed and forced-unindexed scans (cold reopen, historical
/// version, and post-compaction), and work in both stable and physical row-ID modes.
#[rstest]
#[case::flat_stable("flat_stable", false, true)]
#[case::lsm_stable("lsm_stable", true, true)]
#[case::flat_physical("flat_physical", false, false)]
#[case::lsm_physical("lsm_physical", true, false)]
#[tokio::test]
async fn issue_a_rewrite_columns_updates_indexed_column_accurately(
    #[case] variant: &str,
    #[case] external_lsm: bool,
    #[case] stable_row_ids: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-a-{variant}");
    // 4 fragments x 64 rows = 256 rows (frag 0: 0..64, frag 1: 64..128, frag 2: 128..192, frag 3: 192..256).
    let mut ds = create_dataset(&uri, external_lsm, stable_row_ids, 256, 64).await;
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id_btree");
    ds.create_index(
        &["j"],
        IndexType::BTree,
        Some("j_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create j_btree");
    let v_indexed = ds.version_id();

    let (old_j1, old_j1_plan) = filter_ids(&ds, "j = 1", true).await;
    assert_eq!(old_j1, vec![1]);
    assert!(
        old_j1_plan.contains("ScalarIndexQuery"),
        "plan:\n{old_j1_plan}"
    );

    // Rewrite j for keys 1 (frag 0) and 65 (frag 1), leaving frags 2 and 3 untouched.
    let updated = run_rewrite_columns(&uri, vec![(1, 1001), (65, 1065)]).await;
    let v_updated = updated.version_id();
    let reopened = open_cold(&uri).await;

    let mut expected_map: BTreeMap<i32, i32> = (0..256).map(|i| (i, i)).collect();
    expected_map.insert(1, 1001);
    expected_map.insert(65, 1065);
    assert_eq!(read_id_j_map(&reopened).await, expected_map);

    // Verify old, new, and untouched values under BOTH indexed and forced-unindexed plans
    // BEFORE checking bitmap metadata so we explicitly prove any silent wrong answer.
    for (pred, expected, expect_scalar_idx) in [
        ("j = 1", vec![], true),
        ("j = 65", vec![], true),
        ("j = 1001", vec![1], true),
        ("j = 1065", vec![65], true),
        ("j = 129", vec![129], true),
        ("j = 200", vec![200], true),
        ("id >= 200", (200..256).collect::<Vec<_>>(), true),
    ] {
        let (idx_ids, idx_plan) = filter_ids(&reopened, pred, true).await;
        let (scan_ids, _) = filter_ids(&reopened, pred, false).await;
        assert_eq!(
            scan_ids, expected,
            "variant={variant} unindexed mismatch for `{pred}`"
        );
        assert_eq!(
            idx_ids, expected,
            "variant={variant} indexed mismatch for `{pred}`\nplan:\n{idx_plan}"
        );
        if expect_scalar_idx {
            assert!(
                idx_plan.contains("ScalarIndexQuery"),
                "variant={variant} expected ScalarIndexQuery for `{pred}`:\n{idx_plan}"
            );
        }
    }

    // Check per-fragment index coverage: j_btree must withdraw ONLY frags 0 and 1; id_btree keeps all 4.
    let j_meta = index_by_name(&reopened, "j_btree").await.expect("j_btree");
    let id_meta = index_by_name(&reopened, "id_btree")
        .await
        .expect("id_btree");
    let j_bitmap: Vec<u32> = j_meta.fragment_bitmap.expect("j bitmap").iter().collect();
    let id_bitmap: Vec<u32> = id_meta.fragment_bitmap.expect("id bitmap").iter().collect();
    assert_eq!(
        j_bitmap,
        vec![2, 3],
        "variant={variant} j_btree bitmap mismatch"
    );
    assert_eq!(
        id_bitmap,
        vec![0, 1, 2, 3],
        "variant={variant} id_btree bitmap mismatch"
    );

    if stable_row_ids {
        assert_eq!(
            collect_delta_updated(&reopened, v_indexed).await,
            vec![(1, 1001), (65, 1065)]
        );
    }

    // Historical snapshot preserves pre-update values and full coverage on all 4 fragments.
    let hist = reopened
        .checkout_version(v_indexed)
        .await
        .expect("checkout v_indexed");
    let (hist_j1, hist_plan) = filter_ids(&hist, "j = 1", true).await;
    assert_eq!(hist_j1, vec![1]);
    assert!(
        hist_plan.contains("ScalarIndexQuery"),
        "hist plan:\n{hist_plan}"
    );
    let hist_j_bitmap: Vec<u32> = index_by_name(&hist, "j_btree")
        .await
        .unwrap()
        .fragment_bitmap
        .unwrap()
        .iter()
        .collect();
    assert_eq!(hist_j_bitmap, vec![0, 1, 2, 3]);

    // Subsequent compaction + metadata compaction + cold reopen.
    let mut to_compact = reopened;
    compact_files(&mut to_compact, CompactionOptions::default(), None)
        .await
        .expect("compact files");
    if external_lsm {
        to_compact
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact frag metadata");
        to_compact
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact idx metadata");
    }
    let after_compact = open_cold(&uri).await;
    assert_eq!(read_id_j_map(&after_compact).await, expected_map);
    for (pred, expected) in [
        ("j = 1", vec![]),
        ("j = 1001", vec![1]),
        ("j = 200", vec![200]),
        ("id >= 200", (200..256).collect::<Vec<_>>()),
    ] {
        let (idx_ids, idx_plan) = filter_ids(&after_compact, pred, true).await;
        let (scan_ids, _) = filter_ids(&after_compact, pred, false).await;
        assert_eq!(
            idx_ids, expected,
            "variant={variant} post-compact indexed `{pred}`"
        );
        assert_eq!(
            scan_ids, expected,
            "variant={variant} post-compact unindexed `{pred}`"
        );
        assert!(
            idx_plan.contains("ScalarIndexQuery"),
            "variant={variant} expected ScalarIndexQuery post-compact for `{pred}`:\n{idx_plan}"
        );
    }

    // Historical v_updated still matches post-update values.
    let hist_upd = after_compact
        .checkout_version(v_updated)
        .await
        .expect("checkout v_updated");
    assert_eq!(read_id_j_map(&hist_upd).await, expected_map);
}

/// Issue A (partial coverage + concurrent retry + UpdateBuilder RewriteRows).
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn issue_a_partial_coverage_and_concurrent_retry(
    #[case] variant: &str,
    #[case] external_lsm: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-a-retry-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, true, 128, 32).await; // 4 frags: 0..4
    ds.create_index(
        &["j"],
        IndexType::BTree,
        Some("j_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create j_btree");
    // Append unindexed frag 4 (ids 128..160).
    ds.append(
        RecordBatchIterator::new([Ok(make_batch(128, 32))], schema_3col()),
        None,
    )
    .await
    .expect("append frag 4");
    let read_version = ds.version_id();

    // Stage a direct RewriteColumns update on indexed frag 1 (id 33 -> 1033) and unindexed frag 4 (id 130 -> 1130).
    let src_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
    ]));
    let mut frag1 = lance::dataset::fragment::FileFragment::new(
        Arc::new(ds.clone()),
        ds.table_view()
            .resolve_fragment(1)
            .await
            .expect("resolve frag 1")
            .expect("frag 1"),
    );
    let out1 = frag1
        .update_columns_with_offsets(
            RecordBatchIterator::new(
                [Ok(RecordBatch::try_new(
                    src_schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![33])),
                        Arc::new(Int32Array::from(vec![1033])),
                    ],
                )
                .unwrap())],
                src_schema.clone(),
            ),
            "id",
            "id",
        )
        .await
        .expect("update frag 1");
    let mut frag4 = lance::dataset::fragment::FileFragment::new(
        Arc::new(ds.clone()),
        ds.table_view()
            .resolve_fragment(4)
            .await
            .expect("resolve frag 4")
            .expect("frag 4"),
    );
    let out4 = frag4
        .update_columns_with_offsets(
            RecordBatchIterator::new(
                [Ok(RecordBatch::try_new(
                    src_schema.clone(),
                    vec![
                        Arc::new(Int32Array::from(vec![130])),
                        Arc::new(Int32Array::from(vec![1130])),
                    ],
                )
                .unwrap())],
                src_schema,
            ),
            "id",
            "id",
        )
        .await
        .expect("update frag 4");

    // Force a concurrent append (frag 5: ids 160..192) before our RewriteColumns commits.
    let mut rival = open_cold(&uri).await;
    rival
        .append(
            RecordBatchIterator::new([Ok(make_batch(160, 32))], schema_3col()),
            None,
        )
        .await
        .expect("rival append");

    let op = Operation::Update {
        removed_fragment_ids: vec![],
        updated_fragments: vec![out1.fragment, out4.fragment],
        new_fragments: vec![],
        fields_modified: out1.fields_modified,
        mem_wal_dir_id: None,
        compacted_sstables: vec![],
        fields_for_preserving_frag_bitmap: vec![],
        update_mode: Some(UpdateMode::RewriteColumns),
        inserted_rows_filter: None,
        updated_fragment_offsets: Some(UpdatedFragmentOffsets(
            [(1, out1.matched_offsets), (4, out4.matched_offsets)]
                .into_iter()
                .collect(),
        )),
    };
    let committed = CommitBuilder::new(Arc::new(ds))
        .execute(Transaction::new_from_version(read_version, op))
        .await
        .expect("commit rebased RewriteColumns");
    let reopened = open_cold(&uri).await;
    let (old33, plan33) = filter_ids(&reopened, "j = 33", true).await;
    let (old33_scan, _) = filter_ids(&reopened, "j = 33", false).await;
    let (new33, plan1033) = filter_ids(&reopened, "j = 1033", true).await;
    let (new33_scan, _) = filter_ids(&reopened, "j = 1033", false).await;
    let (new130, plan1130) = filter_ids(&reopened, "j = 1130", true).await;
    let (new130_scan, _) = filter_ids(&reopened, "j = 1130", false).await;
    assert_eq!(
        old33,
        Vec::<i32>::new(),
        "variant={variant} stale index hit for j = 33\nplan:\n{plan33}"
    );
    assert_eq!(old33_scan, Vec::<i32>::new());
    assert_eq!(
        new33,
        vec![33],
        "variant={variant} missing updated row for j = 1033"
    );
    assert_eq!(new33_scan, vec![33]);
    assert_eq!(
        new130,
        vec![130],
        "variant={variant} missing updated row for j = 1130"
    );
    assert_eq!(new130_scan, vec![130]);
    assert!(plan33.contains("ScalarIndexQuery"), "plan:\n{plan33}");
    assert!(plan1033.contains("ScalarIndexQuery"), "plan:\n{plan1033}");
    assert!(plan1130.contains("ScalarIndexQuery"), "plan:\n{plan1130}");
    let j_bitmap: Vec<u32> = index_by_name(&reopened, "j_btree")
        .await
        .unwrap()
        .fragment_bitmap
        .unwrap()
        .iter()
        .collect();
    assert_eq!(
        j_bitmap,
        vec![0, 2, 3],
        "variant={variant} retry withdrew wrong fragments"
    );
    assert_eq!(
        collect_delta_updated(&committed, read_version).await,
        vec![(33, 1033), (130, 1130)]
    );
    assert_eq!(
        collect_delta_inserted(&committed, read_version).await,
        (160..192).collect::<Vec<_>>()
    );
}

/// Issue A (UpdateBuilder / RewriteRows removing a full fragment preserves surviving multi-segment index).
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn issue_a_update_builder_rewrite_rows_maintains_multi_segment_index(
    #[case] variant: &str,
    #[case] external_lsm: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-a-row-rewrite-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, true, 64, 32).await; // frag 0: 0..32, frag 1: 32..64
    ds.create_index(
        &["j"],
        IndexType::BTree,
        Some("j_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create j_btree");
    ds.append(
        RecordBatchIterator::new([Ok(make_batch(64, 32))], schema_3col()),
        None,
    )
    .await
    .expect("append frag 2");
    ds.optimize_indices(&Default::default())
        .await
        .expect("optimize indices");

    // Update all rows in frag 0 so frag 0 is completely removed while frags 1 & 2 stay.
    let updated = UpdateBuilder::new(Arc::new(ds))
        .update_where("id < 32")
        .expect("update_where")
        .set("j", "j + 5000")
        .expect("set j")
        .build()
        .expect("build update")
        .execute()
        .await
        .expect("execute update");
    let reopened = open_cold(&uri).await;
    assert_eq!(updated.new_dataset.version_id(), reopened.version_id());
    let (old_vals, _) = filter_ids(&reopened, "j = 5", true).await;
    let (old_scan, _) = filter_ids(&reopened, "j = 5", false).await;
    let (new_vals, _) = filter_ids(&reopened, "j = 5005", true).await;
    let (new_scan, _) = filter_ids(&reopened, "j = 5005", false).await;
    let (kept_vals, kept_plan) = filter_ids(&reopened, "j = 40", true).await;
    let (kept_scan, _) = filter_ids(&reopened, "j = 40", false).await;
    assert_eq!(old_vals, Vec::<i32>::new());
    assert_eq!(old_scan, Vec::<i32>::new());
    assert_eq!(new_vals, vec![5]);
    assert_eq!(new_scan, vec![5]);
    assert_eq!(kept_vals, vec![40]);
    assert_eq!(kept_scan, vec![40]);
    assert!(
        kept_plan.contains("ScalarIndexQuery"),
        "variant={variant} plan:\n{kept_plan}"
    );
}

/// Issue B: `Operation::Rewrite` (compaction) must preserve scalar index coverage
/// and FRI history identically to Flat in both stable (v0 FRI) and physical (tagged FRI) modes,
/// across metadata compaction, cold reopen, historical reads, and subsequent operations
/// after a tagged FRI exists.
#[rstest]
#[case::flat_stable("flat_stable", false, true)]
#[case::lsm_stable("lsm_stable", true, true)]
#[case::flat_physical("flat_physical", false, false)]
#[case::lsm_physical("lsm_physical", true, false)]
#[tokio::test]
async fn issue_b_compaction_preserves_scalar_index_and_fri_history(
    #[case] variant: &str,
    #[case] external_lsm: bool,
    #[case] stable_row_ids: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-b-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, stable_row_ids, 256, 4).await; // 64 small fragments
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id_btree");
    ds.create_index(
        &["j"],
        IndexType::BTree,
        Some("j_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create j_btree");
    let v_pre_compact = ds.version_id();

    let compact_opts = CompactionOptions {
        defer_index_remap: true,
        ..Default::default()
    };
    let metrics = compact_files(&mut ds, compact_opts.clone(), None)
        .await
        .expect("compact files");
    assert!(metrics.fragments_removed > 0);
    let v_compact = ds.version_id();

    if external_lsm {
        ds.compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact frag metadata");
        ds.compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact idx metadata");
    }

    let reopened = open_cold(&uri).await;
    let expected_ge_200: Vec<i32> = (200..256).collect();
    let (idx_ids, idx_plan) = filter_ids(&reopened, "id >= 200", true).await;
    let (scan_ids, _) = filter_ids(&reopened, "id >= 200", false).await;
    assert_eq!(idx_ids, expected_ge_200);
    assert_eq!(scan_ids, expected_ge_200);
    assert!(
        idx_plan.contains("ScalarIndexQuery"),
        "variant={variant} expected ScalarIndexQuery after compaction:\n{idx_plan}"
    );

    let (j_ids, j_plan) = filter_ids(&reopened, "j = 42", true).await;
    let (j_scan, _) = filter_ids(&reopened, "j = 42", false).await;
    assert_eq!(j_ids, vec![42]);
    assert_eq!(j_scan, vec![42]);
    assert!(
        j_plan.contains("ScalarIndexQuery"),
        "variant={variant} expected ScalarIndexQuery on j_btree after compaction:\n{j_plan}"
    );

    // FRI entry and feature flags must match Flat semantics.
    let fri = index_by_name(&reopened, FRAG_REUSE_INDEX_NAME).await;
    assert!(
        fri.is_some(),
        "variant={variant} missing {FRAG_REUSE_INDEX_NAME} after compaction"
    );
    let fri = fri.unwrap();
    assert_eq!(
        fri.index_version, 0,
        "variant={variant} expected v0 FRI on ordinary deferred compaction"
    );
    if stable_row_ids {
        assert_ne!(
            reopened.manifest().reader_feature_flags & FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS,
            0,
            "variant={variant} missing FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS"
        );
    }

    // Subsequent operations AFTER a FRI (including tagged FRI!) exists on the table.
    let mut seq = reopened;
    // 1) Append
    seq.append(
        RecordBatchIterator::new([Ok(make_batch(256, 4))], schema_3col()),
        None,
    )
    .await
    .expect("append after FRI");
    // 2) Delete
    seq.delete("id = 10").await.expect("delete after FRI");
    // 3) RewriteColumns on indexed column `j` (exercises tagged-lineage withdrawal on physical mode!).
    let mut seq = run_rewrite_columns(&uri, vec![(42, 4242)]).await;
    // 4) Second append + second compaction appending a second transition to the FRI.
    seq.append(
        RecordBatchIterator::new([Ok(make_batch(260, 4))], schema_3col()),
        None,
    )
    .await
    .expect("second append after FRI");
    compact_files(&mut seq, compact_opts, None)
        .await
        .expect("second compact files");
    if external_lsm {
        seq.compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("second compact frag metadata");
        seq.compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("second compact idx metadata");
    }

    let final_ds = open_cold(&uri).await;
    let mut expected_final: BTreeMap<i32, i32> = (0..264).map(|i| (i, i)).collect();
    expected_final.remove(&10);
    expected_final.insert(42, 4242);
    assert_eq!(read_id_j_map(&final_ds).await, expected_final);

    for (pred, expected) in [
        ("j = 42", vec![]),
        ("j = 4242", vec![42]),
        ("j = 100", vec![100]),
        ("id = 10", vec![]),
        ("id >= 250", (250..264).collect::<Vec<_>>()),
    ] {
        let (idx_ids, idx_plan) = filter_ids(&final_ds, pred, true).await;
        let (scan_ids, _) = filter_ids(&final_ds, pred, false).await;
        assert_eq!(
            idx_ids, expected,
            "variant={variant} final indexed `{pred}`\nplan:\n{idx_plan}"
        );
        assert_eq!(
            scan_ids, expected,
            "variant={variant} final unindexed `{pred}`"
        );
    }
    let (id_100, id_100_plan) = filter_ids(&final_ds, "id = 100", true).await;
    assert_eq!(id_100, vec![100]);
    assert!(
        id_100_plan.contains("ScalarIndexQuery"),
        "variant={variant} expected id_btree ScalarIndexQuery after second compaction:\n{id_100_plan}"
    );

    // Historical versions remain readable and exact.
    let hist_pre = final_ds
        .checkout_version(v_pre_compact)
        .await
        .expect("checkout pre-compact");
    assert_eq!(hist_pre.count_rows(None).await.unwrap(), 256);
    assert!(
        index_by_name(&hist_pre, FRAG_REUSE_INDEX_NAME)
            .await
            .is_none()
    );
    let (hist_ids, hist_plan) = filter_ids(&hist_pre, "j = 42", true).await;
    assert_eq!(hist_ids, vec![42]);
    assert!(hist_plan.contains("ScalarIndexQuery"));

    let hist_compact = final_ds
        .checkout_version(v_compact)
        .await
        .expect("checkout v_compact");
    assert_eq!(hist_compact.count_rows(None).await.unwrap(), 256);
    assert!(
        index_by_name(&hist_compact, FRAG_REUSE_INDEX_NAME)
            .await
            .is_some()
    );
}

/// Issue B (concurrent retry): compaction racing against a concurrent append preserves
/// index coverage and FRI history without losing transitions.
#[rstest]
#[case::flat_stable("flat_stable", false, true)]
#[case::lsm_stable("lsm_stable", true, true)]
#[case::flat_physical("flat_physical", false, false)]
#[case::lsm_physical("lsm_physical", true, false)]
#[tokio::test]
async fn issue_b_concurrent_rewrite_retry_preserves_index_and_fri(
    #[case] variant: &str,
    #[case] external_lsm: bool,
    #[case] stable_row_ids: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-b-retry-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, stable_row_ids, 64, 8).await; // 8 fragments
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id_btree");

    let mut rival = open_cold(&uri).await;
    let opts = CompactionOptions {
        target_rows_per_fragment: 32,
        defer_index_remap: true,
        ..Default::default()
    };
    let plan = lance::dataset::optimize::plan_compaction(&ds, &opts)
        .await
        .expect("plan compaction");
    let mut results = Vec::new();
    for task in plan.compaction_tasks() {
        results.push(task.execute(&ds).await.expect("execute compaction task"));
    }

    // Land a concurrent append before committing the planned compaction.
    rival
        .append(
            RecordBatchIterator::new([Ok(make_batch(64, 8))], schema_3col()),
            None,
        )
        .await
        .expect("rival append");

    // Commit compaction against stale `read_version` so it must rebase and retry.
    let remapper = Arc::new(DatasetIndexRemapperOptions::default());
    let _ = lance::dataset::optimize::commit_compaction(&mut ds, results, remapper, &opts)
        .await
        .expect("commit rebased compaction");

    let reopened = open_cold(&uri).await;
    let (idx_ids, idx_plan) = filter_ids(&reopened, "id >= 40", true).await;
    let (scan_ids, _) = filter_ids(&reopened, "id >= 40", false).await;
    assert_eq!(idx_ids, (40..72).collect::<Vec<_>>());
    assert_eq!(scan_ids, (40..72).collect::<Vec<_>>());
    assert!(
        idx_plan.contains("ScalarIndexQuery"),
        "variant={variant} expected ScalarIndexQuery after retried compaction:\n{idx_plan}"
    );
    assert!(
        index_by_name(&reopened, FRAG_REUSE_INDEX_NAME)
            .await
            .is_some(),
        "variant={variant} missing FRI after retried compaction"
    );
}

/// Issue B (partial coverage & multi-group out-of-ID-order splice on external LSM).
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn issue_b_partial_coverage_compaction_matches_flat(
    #[case] variant: &str,
    #[case] external_lsm: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-b-partial-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, true, 64, 16).await; // frags 0..4
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id_btree");
    // Append unindexed frags 4 and 5 (ids 64..96).
    let mut ds_ext = ds;
    for start in [64, 80] {
        ds_ext
            .append(
                RecordBatchIterator::new([Ok(make_batch(start, 16))], schema_3col()),
                None,
            )
            .await
            .expect("append unindexed frag");
    }
    compact_files(
        &mut ds_ext,
        CompactionOptions {
            target_rows_per_fragment: 32,
            ..Default::default()
        },
        None,
    )
    .await
    .expect("compact partial coverage");
    let reopened = open_cold(&uri).await;
    let (idx_ids, idx_plan) = filter_ids(&reopened, "id >= 48", true).await;
    let (scan_ids, _) = filter_ids(&reopened, "id >= 48", false).await;
    assert_eq!(idx_ids, (48..96).collect::<Vec<_>>());
    assert_eq!(scan_ids, (48..96).collect::<Vec<_>>());
    assert!(
        idx_plan.contains("ScalarIndexQuery"),
        "variant={variant} expected ScalarIndexQuery after partial compaction:\n{idx_plan}"
    );
}

/// Metadata I/O measurements separating fragment SST vs index SST reads across:
/// direct cold RewriteColumns (unindexed vs indexed), single/multi-fragment Rewrite,
/// metadata compaction, and cold indexed query after compaction.
#[tokio::test]
async fn metadata_io_measurements_for_shared_index_paths() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/meta-io-suite");
    let mut ds = create_dataset(&uri, true, true, 256, 4).await; // 64 frags, 4 L2 packs
    let pack_paths = frag_l2_pack_paths(&ds).await;
    assert_eq!(pack_paths.len(), 4);

    let stage_patch = |d: Dataset, id: i32, new_j: i32| async move {
        let src_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("j", DataType::Int32, false),
        ]));
        let fid = (id / 4) as u64;
        let mut frag = lance::dataset::fragment::FileFragment::new(
            Arc::new(d.clone()),
            d.table_view()
                .resolve_fragment(fid)
                .await
                .expect("resolve fragment")
                .expect("fragment"),
        );
        let out = frag
            .update_columns_with_offsets(
                RecordBatchIterator::new(
                    [Ok(RecordBatch::try_new(
                        src_schema.clone(),
                        vec![
                            Arc::new(Int32Array::from(vec![id])),
                            Arc::new(Int32Array::from(vec![new_j])),
                        ],
                    )
                    .unwrap())],
                    src_schema,
                ),
                "id",
                "id",
            )
            .await
            .expect("update columns");
        let op = Operation::Update {
            removed_fragment_ids: vec![],
            updated_fragments: vec![out.fragment],
            new_fragments: vec![],
            fields_modified: out.fields_modified,
            mem_wal_dir_id: None,
            compacted_sstables: vec![],
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: Some(UpdateMode::RewriteColumns),
            inserted_rows_filter: None,
            updated_fragment_offsets: Some(UpdatedFragmentOffsets(
                [(fid, out.matched_offsets)].into_iter().collect(),
            )),
        };
        (fid, op)
    };

    // 1. Cold direct RewriteColumns (unindexed).
    let begin_unidx = ds.version_id();
    let (_, op_unidx) = stage_patch(ds.clone(), 5, 1005).await;
    let (cold_unidx, tr_unidx) = open_cold_tracked(&uri).await;
    let _ = tr_unidx.incremental_stats();
    CommitBuilder::new(cold_unidx)
        .execute(Transaction::new_from_version(begin_unidx, op_unidx))
        .await
        .expect("commit unindexed RewriteColumns");
    let s1 = summarize_meta_io(&tr_unidx.incremental_stats().requests, &pack_paths);
    assert_eq!(s1.touched_l2_packs.len(), 1);

    // 2. Create scalar indices, then cold direct RewriteColumns on indexed column `j`.
    ds.checkout_latest().await.unwrap();
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .unwrap();
    ds.create_index(
        &["j"],
        IndexType::BTree,
        Some("j_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .unwrap();
    let begin_idx = ds.version_id();
    let (_, op_idx) = stage_patch(ds.clone(), 9, 1009).await;
    let (cold_idx, tr_idx) = open_cold_tracked(&uri).await;
    let _ = tr_idx.incremental_stats();
    CommitBuilder::new(cold_idx)
        .execute(Transaction::new_from_version(begin_idx, op_idx))
        .await
        .expect("commit indexed RewriteColumns");
    let s2 = summarize_meta_io(&tr_idx.incremental_stats().requests, &pack_paths);
    assert_eq!(s2.touched_l2_packs.len(), 1);

    // 3. Cold single-group (2-frag) Rewrite commit.
    ds.checkout_latest().await.unwrap();
    let single_opts = CompactionOptions {
        target_rows_per_fragment: 8,
        defer_index_remap: true,
        ..Default::default()
    };
    let plan = lance::dataset::optimize::plan_compaction(&ds, &single_opts)
        .await
        .expect("plan compaction");
    let first_task = plan.compaction_tasks().next().expect("first task");
    let first_res = first_task.execute(&ds).await.expect("exec first task");
    let (cold_rw, tr_rw) = open_cold_tracked(&uri).await;
    let mut cold_rw_mut = (*cold_rw).clone();
    let _ = tr_rw.incremental_stats();
    let remapper = Arc::new(DatasetIndexRemapperOptions::default());
    lance::dataset::optimize::commit_compaction(
        &mut cold_rw_mut,
        vec![first_res],
        remapper,
        &single_opts,
    )
    .await
    .expect("commit single-group rewrite");
    let _s3 = summarize_meta_io(&tr_rw.incremental_stats().requests, &pack_paths);

    // 4. Cold multi-group compaction + metadata compaction + cold indexed query.
    let (cold_all, tr_all) = open_cold_tracked(&uri).await;
    let mut cold_all_mut = (*cold_all).clone();
    // Eager compaction over a pending deferred FRI must be rejected identically to Flat.
    let eager_err = compact_files(&mut cold_all_mut, CompactionOptions::default(), None)
        .await
        .expect_err("eager compact over pending FRI must fail");
    assert!(
        eager_err.to_string().contains("defer_index_remap=true"),
        "unexpected error: {eager_err}"
    );

    let full_opts = CompactionOptions {
        defer_index_remap: true,
        ..Default::default()
    };
    let _ = tr_all.incremental_stats();
    compact_files(&mut cold_all_mut, full_opts, None)
        .await
        .expect("full compact");
    let _s4 = summarize_meta_io(&tr_all.incremental_stats().requests, &pack_paths);

    cold_all_mut
        .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
        .await
        .expect("compact frag meta");
    cold_all_mut
        .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
        .await
        .expect("compact idx meta");

    let (cold_q, tr_q) = open_cold_tracked(&uri).await;
    let _ = tr_q.incremental_stats();
    let (ids, plan_str) = filter_ids(&cold_q, "id >= 200", true).await;
    let _s5 = summarize_meta_io(&tr_q.incremental_stats().requests, &pack_paths);
    assert_eq!(ids, (200..256).collect::<Vec<_>>());
    assert!(plan_str.contains("ScalarIndexQuery"), "plan:\n{plan_str}");
}

/// Issue B (tagged v1 FRI): committing a tagged v1 `Operation::Rewrite` on a
/// physical-row-ID table sets `FLAG_FRAGMENT_REUSE_INDEX` and `index_version == 1`,
/// preserves `ScalarIndexQuery` coverage, and supports subsequent `Append`, `Delete`,
/// `RewriteColumns` on an indexed column (exercising tagged-lineage withdrawal with
/// sparse liveness probing!), and a second tagged `Rewrite` appending another transition.
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn issue_b_tagged_v1_fri_subsequent_ops_and_second_rewrite(
    #[case] variant: &str,
    #[case] external_lsm: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-b-tagged-v1-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, false, 64, 16).await; // frags 0..4 (16 rows each)
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id_btree");
    ds.create_index(
        &["j"],
        IndexType::BTree,
        Some("j_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create j_btree");
    let v_indexed = ds.version_id();

    let commit_tagged_rewrite = |ds: Dataset, old_ids: Vec<u64>| async move {
        let mut ds = ds;
        let opts = CompactionOptions {
            target_rows_per_fragment: 32,
            defer_index_remap: true,
            ..Default::default()
        };
        let plan = lance::dataset::optimize::plan_compaction(&ds, &opts)
            .await
            .expect("plan compaction");
        let mut results = Vec::new();
        for task in plan.compaction_tasks() {
            let group_ids: Vec<u64> = task.task.fragments.iter().map(|f| f.id).collect();
            if old_ids.iter().any(|id| group_ids.contains(id)) {
                results.push(task.execute(&ds).await.expect("execute task"));
            }
        }
        assert_eq!(results.len(), 1, "expected 1 rewrite task for {old_ids:?}");
        let mut res = results.pop().unwrap();
        let num_new = res.new_fragments.len() as u32;
        let read_ver = ds.version_id();

        // Reserve destination fragment IDs so transition digests bind cleanly.
        let reserved = CommitBuilder::new(Arc::new(ds.clone()))
            .execute(Transaction::new_from_version(
                read_ver,
                Operation::ReserveFragments {
                    num_fragments: num_new,
                },
            ))
            .await
            .expect("reserve fragments");
        let new_max = reserved
            .manifest()
            .max_fragment_id
            .expect("max_fragment_id") as u64;
        for (idx, frag) in res.new_fragments.iter_mut().enumerate() {
            frag.id = new_max + 1 - num_new as u64 + idx as u64;
        }
        ds.checkout_latest().await.expect("checkout after reserve");

        let changed_bytes = res.row_addrs.clone().expect("row_addrs");
        // Verify row addresses decode cleanly.
        let _decoded =
            RoaringTreemap::deserialize_from(std::io::Cursor::new(&changed_bytes)).unwrap();
        let to_digest =
            |f: &lance_table::format::Fragment| pb::fragment_reuse_index_details::FragmentDigest {
                id: f.id,
                physical_rows: f.physical_rows.unwrap() as u64,
                num_deleted_rows: f
                    .deletion_file
                    .as_ref()
                    .and_then(|d| d.num_deleted_rows)
                    .unwrap_or(0) as u64,
            };
        let transition = pb::fragment_reuse_index_details::Transition {
            sources: res.original_fragments.iter().map(to_digest).collect(),
            destinations: res.new_fragments.iter().map(to_digest).collect(),
            mapping: Some(
                pb::fragment_reuse_index_details::transition::Mapping::OrderedCompaction(
                    pb::fragment_reuse_index_details::OrderedCompaction {
                        changed_row_addrs: changed_bytes,
                    },
                ),
            ),
        };
        let existing_indices = ds.load_indices().await.expect("load indices");
        let existing_fri = existing_indices
            .iter()
            .find(|idx| idx.name == FRAG_REUSE_INDEX_NAME);
        let mut content = existing_fri
            .and_then(|entry| entry.index_details.as_ref())
            .map(|details| {
                pb::FragmentReuseIndexDetails::decode(details.value.as_slice())
                    .expect("decode existing FRI details")
                    .content
                    .and_then(|c| match c {
                        pb::fragment_reuse_index_details::Content::Inline(inline) => Some(inline),
                        _ => None,
                    })
                    .unwrap_or_default()
            })
            .unwrap_or_default();
        let mut bitmap = existing_fri
            .and_then(|entry| entry.fragment_bitmap.clone())
            .unwrap_or_default();
        for d in transition
            .sources
            .iter()
            .chain(transition.destinations.iter())
        {
            bitmap.insert(d.id as u32);
        }
        content.transitions.push(transition);
        let details = pb::FragmentReuseIndexDetails {
            content: Some(pb::fragment_reuse_index_details::Content::Inline(content)),
        };
        let intent = IndexMetadata {
            uuid: uuid::Uuid::new_v4(),
            name: FRAG_REUSE_INDEX_NAME.to_string(),
            fields: vec![],
            dataset_version: ds.version_id(),
            fragment_bitmap: Some(bitmap),
            index_details: Some(Arc::new(prost_types::Any {
                type_url: "/lance.table.FragmentReuseIndexDetails".to_string(),
                value: details.encode_to_vec(),
            })),
            index_version: 1,
            created_at: None,
            base_id: None,
            files: None,
            covering_fields: vec![],
            minor_version: 0,
            clustering_id: None,
            local_fragment_aliases: Default::default(),
            metadata: Default::default(),
        };
        CommitBuilder::new(Arc::new(ds))
            .execute(Transaction::new_from_version(
                reserved.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res.original_fragments,
                        new_fragments: res.new_fragments,
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: Some(intent),
                },
            ))
            .await
            .expect("commit tagged v1 rewrite")
    };

    // First tagged v1 rewrite compacts frags [0, 1] -> [4].
    let ds = Box::pin(commit_tagged_rewrite(ds, vec![0, 1])).await;
    let fri = index_by_name(&ds, FRAG_REUSE_INDEX_NAME)
        .await
        .expect("tagged FRI after first rewrite");
    assert_eq!(
        fri.index_version, 1,
        "variant={variant} expected tagged v1 FRI"
    );
    assert_ne!(
        ds.manifest().reader_feature_flags & FLAG_FRAGMENT_REUSE_INDEX,
        0,
        "variant={variant} missing FLAG_FRAGMENT_REUSE_INDEX"
    );
    let reopened = open_cold(&uri).await;
    let (ids, plan) = filter_ids(&reopened, "id >= 40", true).await;
    let (scan_ids, _) = filter_ids(&reopened, "id >= 40", false).await;
    assert_eq!(ids, (40..64).collect::<Vec<_>>());
    assert_eq!(scan_ids, (40..64).collect::<Vec<_>>());
    assert!(
        plan.contains("ScalarIndexQuery"),
        "variant={variant} plan:\n{plan}"
    );

    // Subsequent Append, Delete, and RewriteColumns on indexed column `j`
    // (exercises tagged-lineage withdrawal and sparse liveness probe!).
    let mut seq = reopened;
    seq.append(
        RecordBatchIterator::new([Ok(make_batch(64, 16))], schema_3col()),
        None,
    )
    .await
    .expect("append after tagged FRI");
    seq.delete("id = 5").await.expect("delete after tagged FRI");
    let seq = run_rewrite_columns(&uri, vec![(1, 1001)]).await;

    // Verify stale index hit for j = 1 does NOT occur after tagged withdrawal!
    let (old_j1, _) = filter_ids(&seq, "j = 1", true).await;
    let (old_j1_scan, _) = filter_ids(&seq, "j = 1", false).await;
    let (new_j1, _) = filter_ids(&seq, "j = 1001", true).await;
    let (new_j1_scan, _) = filter_ids(&seq, "j = 1001", false).await;
    let (untouched_j40, _) = filter_ids(&seq, "j = 40", true).await;
    let (untouched_j40_scan, _) = filter_ids(&seq, "j = 40", false).await;
    assert_eq!(
        old_j1,
        Vec::<i32>::new(),
        "variant={variant} stale hit for j = 1 after tagged withdrawal"
    );
    assert_eq!(old_j1_scan, Vec::<i32>::new());
    assert_eq!(new_j1, vec![1]);
    assert_eq!(new_j1_scan, vec![1]);
    assert_eq!(untouched_j40, vec![40]);
    assert_eq!(untouched_j40_scan, vec![40]);
    // Tagged withdrawal clears the unmentioned live-only remainder `[2, 3]` so the
    // raw segment cannot serve withdrawn rows of retired `[0, 1]`. Both Flat and
    // external LSM expose zero usable coverage for `j_btree` afterwards.
    let j_after_withdraw = index_by_name(&seq, "j_btree").await;
    assert!(
        j_after_withdraw
            .as_ref()
            .is_none_or(|m| m.fragment_bitmap.as_ref().is_some_and(|b| b.is_empty())),
        "variant={variant} expected j_btree withdrawn whole, got {j_after_withdraw:?}"
    );

    // Second tagged rewrite compacts frags [2, 3] and appends a second transition.
    let mut seq = Box::pin(commit_tagged_rewrite(seq, vec![2, 3])).await;
    if external_lsm {
        seq.compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact frag meta");
        seq.compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact idx meta");
    }

    let final_ds = open_cold(&uri).await;
    let mut expected: BTreeMap<i32, i32> = (0..80).map(|i| (i, i)).collect();
    expected.remove(&5);
    expected.insert(1, 1001);
    assert_eq!(read_id_j_map(&final_ds).await, expected);
    let (old_j1, _) = filter_ids(&final_ds, "j = 1", true).await;
    let (old_j1_scan, _) = filter_ids(&final_ds, "j = 1", false).await;
    let (new_j1, _) = filter_ids(&final_ds, "j = 1001", true).await;
    let (new_j1_scan, _) = filter_ids(&final_ds, "j = 1001", false).await;
    let (id_40, id_40_plan) = filter_ids(&final_ds, "id = 40", true).await;
    let (id_40_scan, _) = filter_ids(&final_ds, "id = 40", false).await;
    assert_eq!(old_j1, Vec::<i32>::new());
    assert_eq!(old_j1_scan, Vec::<i32>::new());
    assert_eq!(new_j1, vec![1]);
    assert_eq!(new_j1_scan, vec![1]);
    assert_eq!(id_40, vec![40]);
    assert_eq!(id_40_scan, vec![40]);
    assert!(
        id_40_plan.contains("ScalarIndexQuery"),
        "variant={variant} plan:\n{id_40_plan}"
    );

    // Historical pre-rewrite version still has original rows and no FRI.
    let hist = final_ds
        .checkout_version(v_indexed)
        .await
        .expect("checkout v_indexed");
    assert_eq!(hist.count_rows(None).await.unwrap(), 64);
    assert!(index_by_name(&hist, FRAG_REUSE_INDEX_NAME).await.is_none());
}

/// Issue B (non-remappable index): compacting a stable-row-ID table with a
/// ZoneMap index drops rewritten fragment coverage identically to Flat while
/// keeping exact scan results.
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn issue_b_non_remappable_zonemap_withdraws_coverage_matching_flat(
    #[case] variant: &str,
    #[case] external_lsm: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/issue-b-zonemap-{variant}");
    let mut ds = create_dataset(&uri, external_lsm, true, 128, 32).await; // frags 0..4
    ds.create_index(
        &["j"],
        IndexType::ZoneMap,
        Some("j_zm".to_string()),
        &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
        true,
    )
    .await
    .expect("create j_zm");
    compact_files(
        &mut ds,
        CompactionOptions {
            target_rows_per_fragment: 64,
            ..Default::default()
        },
        None,
    )
    .await
    .expect("compact zonemap table");
    let reopened = open_cold(&uri).await;
    let zm = index_by_name(&reopened, "j_zm")
        .await
        .expect("j_zm preserved as definition");
    let zm_bitmap: Vec<u32> = zm.fragment_bitmap.expect("zm bitmap").iter().collect();
    assert!(
        zm_bitmap.is_empty(),
        "variant={variant} expected ZoneMap coverage withdrawn after rewrite, got {zm_bitmap:?}"
    );
    let (ids, _) = filter_ids(&reopened, "j >= 100", true).await;
    let (scan_ids, _) = filter_ids(&reopened, "j >= 100", false).await;
    assert_eq!(ids, (100..128).collect::<Vec<_>>());
    assert_eq!(scan_ids, (100..128).collect::<Vec<_>>());
}
