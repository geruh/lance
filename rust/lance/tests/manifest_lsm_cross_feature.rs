// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Cross-feature integration test exercising both tracks together on Flat and
//! external Manifest LSM: scalar indices, `RewriteColumns`, indexed column drop,
//! replacement `AllNulls` and `SqlExpressions` columns, append, data/metadata
//! compaction, cold reopen, delta verification, historical reads, and locality.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::transaction::{Operation, Transaction, UpdateMode, UpdatedFragmentOffsets};
use lance::dataset::{
    CommitBuilder, MergeInsertBuilder, MergeInsertWriteMode, NewColumnTransform, WhenMatched,
    WhenNotMatched, WriteMode, WriteParams,
};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::utils::tempfile::TempStrDir;
use lance_core::{ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::{IOTracker, IoRequestRecord};
use lance_table::format::{Fragment, LsmDomain};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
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

fn base_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
        ArrowField::new("drop_me", DataType::Int32, false),
        ArrowField::new("keep", DataType::Int32, false),
    ]))
}

fn make_base_batch(start: i32, count: i32) -> RecordBatch {
    let vals = Arc::new(Int32Array::from_iter_values(start..start + count));
    RecordBatch::try_new(
        base_schema(),
        vec![vals.clone(), vals.clone(), vals.clone(), vals],
    )
    .expect("base batch")
}

fn is_read_method(method: &str) -> bool {
    matches!(
        method,
        "get" | "get_opts" | "get_range" | "get_ranges" | "head" | "open_file" | "read"
    )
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
        .expect("open tracked dataset");
    (Arc::new(ds), tracker)
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("open cold dataset")
}

fn count_meta_and_pack_reads(
    requests: &[IoRequestRecord],
    pack_paths: &[String],
) -> (usize, BTreeSet<String>) {
    let meta_reads = requests
        .iter()
        .filter(|r| is_read_method(r.method) && r.path.as_ref().contains("_meta/"))
        .count();
    let touched_packs = requests
        .iter()
        .filter(|r| is_read_method(r.method))
        .filter_map(|r| {
            pack_paths
                .iter()
                .find(|pack| r.path.as_ref().ends_with(pack.as_str()))
                .cloned()
        })
        .collect();
    (meta_reads, touched_packs)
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

type FullRow = (i32, i32, Option<String>, i32, u64, u64, u64);

async fn read_full_rows(dataset: &Dataset) -> BTreeMap<i32, FullRow> {
    let batches = dataset
        .scan()
        .project(&[
            "id",
            "j",
            "keep",
            "replacement_null",
            "replacement_score",
            ROW_ID,
            ROW_CREATED_AT_VERSION,
            ROW_LAST_UPDATED_AT_VERSION,
        ])
        .expect("project full rows")
        .try_into_stream()
        .await
        .expect("stream full rows")
        .try_collect::<Vec<_>>()
        .await
        .expect("collect full rows");
    let mut rows = BTreeMap::new();
    for batch in batches {
        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>();
        let j_col = batch
            .column_by_name("j")
            .unwrap()
            .as_primitive::<Int32Type>();
        let keep_col = batch
            .column_by_name("keep")
            .unwrap()
            .as_primitive::<Int32Type>();
        let null_col = batch
            .column_by_name("replacement_null")
            .unwrap()
            .as_string::<i32>();
        let score_col = batch
            .column_by_name("replacement_score")
            .unwrap()
            .as_primitive::<Int32Type>();
        let rid_col = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>();
        let created_col = batch
            .column_by_name(ROW_CREATED_AT_VERSION)
            .unwrap()
            .as_primitive::<UInt64Type>();
        let updated_col = batch
            .column_by_name(ROW_LAST_UPDATED_AT_VERSION)
            .unwrap()
            .as_primitive::<UInt64Type>();
        for idx in 0..batch.num_rows() {
            let null_val = (!null_col.is_null(idx)).then(|| null_col.value(idx).to_string());
            rows.insert(
                id_col.value(idx),
                (
                    j_col.value(idx),
                    keep_col.value(idx),
                    null_val,
                    score_col.value(idx),
                    rid_col.value(idx),
                    created_col.value(idx),
                    updated_col.value(idx),
                ),
            );
        }
    }
    rows
}

async fn read_base_rows(dataset: &Dataset) -> BTreeMap<i32, (i32, i32, i32, u64, u64, u64)> {
    let batches = dataset
        .scan()
        .project(&[
            "id",
            "j",
            "drop_me",
            "keep",
            ROW_ID,
            ROW_CREATED_AT_VERSION,
            ROW_LAST_UPDATED_AT_VERSION,
        ])
        .expect("project base rows")
        .try_into_stream()
        .await
        .expect("stream base rows")
        .try_collect::<Vec<_>>()
        .await
        .expect("collect base rows");
    let mut rows = BTreeMap::new();
    for batch in batches {
        let id_col = batch
            .column_by_name("id")
            .unwrap()
            .as_primitive::<Int32Type>();
        let j_col = batch
            .column_by_name("j")
            .unwrap()
            .as_primitive::<Int32Type>();
        let drop_col = batch
            .column_by_name("drop_me")
            .unwrap()
            .as_primitive::<Int32Type>();
        let keep_col = batch
            .column_by_name("keep")
            .unwrap()
            .as_primitive::<Int32Type>();
        let rid_col = batch
            .column_by_name(ROW_ID)
            .unwrap()
            .as_primitive::<UInt64Type>();
        let created_col = batch
            .column_by_name(ROW_CREATED_AT_VERSION)
            .unwrap()
            .as_primitive::<UInt64Type>();
        let updated_col = batch
            .column_by_name(ROW_LAST_UPDATED_AT_VERSION)
            .unwrap()
            .as_primitive::<UInt64Type>();
        for idx in 0..batch.num_rows() {
            rows.insert(
                id_col.value(idx),
                (
                    j_col.value(idx),
                    drop_col.value(idx),
                    keep_col.value(idx),
                    rid_col.value(idx),
                    created_col.value(idx),
                    updated_col.value(idx),
                ),
            );
        }
    }
    rows
}

async fn collect_delta(
    dataset: &Dataset,
    against_version: u64,
) -> (Vec<i32>, Vec<(i32, i32)>, Vec<u64>) {
    let builder = dataset
        .delta()
        .compared_against_version(against_version)
        .build()
        .expect("build delta");
    let mut ins = Vec::new();
    let mut ins_stream = builder.get_inserted_rows().await.expect("inserted rows");
    while let Some(batch) = ins_stream.try_next().await.expect("next inserted") {
        ins.extend_from_slice(batch["id"].as_primitive::<Int32Type>().values());
    }
    ins.sort_unstable();

    let mut upd = Vec::new();
    let mut upd_stream = builder.get_updated_rows().await.expect("updated rows");
    while let Some(batch) = upd_stream.try_next().await.expect("next updated") {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let js = batch["j"].as_primitive::<Int32Type>();
        for idx in 0..batch.num_rows() {
            upd.push((ids.value(idx), js.value(idx)));
        }
    }
    upd.sort_unstable();

    let mut del = Vec::new();
    let mut del_stream = builder
        .get_deleted_row_ids()
        .await
        .expect("deleted row ids");
    while let Some(batch) = del_stream.try_next().await.expect("next deleted") {
        del.extend_from_slice(batch[ROW_ID].as_primitive::<UInt64Type>().values());
    }
    del.sort_unstable();
    (ins, upd, del)
}

fn find_duplicate_file_field_ids(fragments: &[Fragment]) -> Vec<(u64, i32)> {
    let mut duplicates = Vec::new();
    for fragment in fragments {
        let mut seen = BTreeSet::new();
        for file in fragment.referenced_lance_files() {
            for &field_id in file.fields.iter() {
                if field_id >= 0 && !seen.insert(field_id) {
                    duplicates.push((fragment.id, field_id));
                }
            }
        }
    }
    duplicates
}

async fn filter_ids(dataset: &Dataset, predicate: &str, use_index: bool) -> (Vec<i32>, String) {
    let mut scan = dataset.scan();
    scan.project(&["id"])
        .expect("project id")
        .filter(predicate)
        .expect("filter")
        .use_scalar_index(use_index);
    let plan = scan.explain_plan(false).await.expect("explain plan");
    if !use_index {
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

async fn index_names(dataset: &Dataset) -> BTreeSet<String> {
    dataset
        .load_indices()
        .await
        .expect("load indices")
        .iter()
        .map(|idx| idx.name.clone())
        .collect()
}

#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn cross_feature_rewrite_drop_backfill_append_and_compact(
    #[case] variant: &str,
    #[case] external_lsm: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/cross-feature-{variant}");

    // 1. Create 64-fragment x 4-row (256-row) dataset with stable row IDs.
    let initial = make_base_batch(0, 256);
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(initial)], base_schema()),
        &uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .expect("create base dataset");
    if external_lsm {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
    }
    let v_base = ds.version_id();
    let base_rows = read_base_rows(&ds).await;
    assert_eq!(base_rows.len(), 256);
    let dropped_field_id = ds.schema().field("drop_me").expect("drop_me").id;
    let pack_paths = if external_lsm {
        let packs = frag_l2_pack_paths(&ds).await;
        assert_eq!(packs.len(), 4);
        packs
    } else {
        Vec::new()
    };

    // 2. Create two scalar BTree indices (`id_btree`, `drop_me_btree`).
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
        &["drop_me"],
        IndexType::BTree,
        Some("drop_me_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create drop_me_btree");
    let v_indexed = ds.version_id();
    assert_eq!(
        index_names(&ds).await,
        BTreeSet::from(["id_btree".to_string(), "drop_me_btree".to_string()])
    );

    // 3. Rewrite columns (`j -> j + 1000`) for keys 1 and 65 via MergeInsertBuilder.
    let src_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
    ]));
    let src = RecordBatch::try_new(
        src_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 65])),
            Arc::new(Int32Array::from(vec![1001, 1065])),
        ],
    )
    .expect("rewrite batch");
    let (rewritten, stats) =
        MergeInsertBuilder::try_new(Arc::new(open_cold(&uri).await), vec!["id".to_string()])
            .expect("merge insert builder")
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::DoNothing)
            .write_mode(MergeInsertWriteMode::RewriteColumns)
            .try_build()
            .expect("build merge insert")
            .execute_reader(RecordBatchIterator::new([Ok(src)], src_schema))
            .await
            .expect("execute RewriteColumns merge insert");
    assert_eq!(stats.num_updated_rows, 2);
    let v_rewrite = rewritten.version_id();
    assert_eq!(v_rewrite, v_indexed + 1);
    let rewrite_rows = read_base_rows(&rewritten).await;
    for key in 0..256i32 {
        let expected_j = if key == 1 || key == 65 {
            key + 1000
        } else {
            key
        };
        let expected_upd = if key == 1 || key == 65 { v_rewrite } else { 1 };
        assert_eq!(
            rewrite_rows[&key],
            (expected_j, key, key, base_rows[&key].3, 1, expected_upd)
        );
    }
    let (ins, upd, del) = collect_delta(&rewritten, v_indexed).await;
    assert!(ins.is_empty() && del.is_empty());
    assert_eq!(upd, vec![(1, 1001), (65, 1065)]);

    // 4. Drop indexed column `drop_me` (measuring cold `_meta/` reads on external LSM).
    let (tracked_drop, io_drop) = open_cold_tracked(&uri).await;
    let mut drop_ds = Arc::try_unwrap(tracked_drop).unwrap_or_else(|d| (*d).clone());
    drop_ds
        .drop_columns(&["drop_me"])
        .await
        .expect("drop drop_me");
    let drop_stats = io_drop.incremental_stats();
    if external_lsm {
        let (_meta_reads, _touched_packs) =
            count_meta_and_pack_reads(&drop_stats.requests, &pack_paths);
    }
    let v_drop = drop_ds.version_id();
    assert_eq!(v_drop, v_rewrite + 1);
    assert_eq!(
        index_names(&drop_ds).await,
        BTreeSet::from(["id_btree".to_string()])
    );
    let expected_ge_200: Vec<i32> = (200..256).collect();
    let (idx_ids, idx_plan) = filter_ids(&drop_ds, "id >= 200", true).await;
    let (scan_ids, _) = filter_ids(&drop_ds, "id >= 200", false).await;
    assert_eq!(idx_ids, expected_ge_200);
    assert_eq!(scan_ids, expected_ge_200);
    assert!(
        idx_plan.contains("ScalarIndexQuery"),
        "expected ScalarIndexQuery in plan:\n{idx_plan}"
    );

    // 5. Add replacement columns (`AllNulls` and `SqlExpressions`).
    let null_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "replacement_null",
        DataType::Utf8,
        true,
    )]));
    drop_ds
        .add_columns(NewColumnTransform::AllNulls(null_schema), None, None)
        .await
        .expect("add replacement_null");
    drop_ds
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![(
                "replacement_score".to_string(),
                "id + 500".to_string(),
            )]),
            None,
            None,
        )
        .await
        .expect("add replacement_score");
    let v_add = drop_ds.version_id();
    let null_field_id = drop_ds
        .schema()
        .field("replacement_null")
        .expect("replacement_null")
        .id;
    let score_field_id = drop_ds
        .schema()
        .field("replacement_score")
        .expect("replacement_score")
        .id;
    assert!(
        null_field_id > dropped_field_id,
        "replacement_null id={null_field_id} must exceed dropped drop_me id={dropped_field_id}"
    );
    assert!(
        score_field_id > null_field_id,
        "replacement_score id={score_field_id} must exceed replacement_null id={null_field_id}"
    );
    let frags_after_add = drop_ds
        .resolve_fragments()
        .await
        .expect("resolve fragments");
    assert!(
        find_duplicate_file_field_ids(&frags_after_add).is_empty(),
        "duplicate file field IDs found after replacement"
    );

    // 6. Append 8 additional rows (`id = 256..264`).
    let append_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
        ArrowField::new("keep", DataType::Int32, false),
        ArrowField::new("replacement_null", DataType::Utf8, true),
        ArrowField::new("replacement_score", DataType::Int32, true),
    ]));
    let append_ids: Vec<i32> = (256..264).collect();
    let append_batch = RecordBatch::try_new(
        append_schema.clone(),
        vec![
            Arc::new(Int32Array::from(append_ids.clone())),
            Arc::new(Int32Array::from(append_ids.clone())),
            Arc::new(Int32Array::from(append_ids.clone())),
            Arc::new(StringArray::from(vec![Some("appended"); 8])),
            Arc::new(Int32Array::from_iter_values(
                append_ids.iter().map(|i| i + 500),
            )),
        ],
    )
    .expect("append batch");
    drop_ds
        .append(
            RecordBatchIterator::new([Ok(append_batch)], append_schema),
            None,
        )
        .await
        .expect("append 8 rows");
    let v_append = drop_ds.version_id();
    let (ins, upd, del) = collect_delta(&drop_ds, v_add).await;
    assert_eq!(ins, append_ids);
    assert!(upd.is_empty() && del.is_empty());
    let rows_before_compact = read_full_rows(&drop_ds).await;
    let (pre_compact_idx_ids, pre_compact_plan) = filter_ids(&drop_ds, "id >= 200", true).await;
    assert_eq!(pre_compact_idx_ids, (200..264).collect::<Vec<_>>());
    assert!(
        pre_compact_plan.contains("ScalarIndexQuery"),
        "expected ScalarIndexQuery before compaction:\n{pre_compact_plan}"
    );

    // 7. Compact data (and metadata on external LSM).
    compact_files(&mut drop_ds, CompactionOptions::default(), None)
        .await
        .expect("compact files");
    if external_lsm {
        drop_ds
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact frag metadata");
        drop_ds
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact idx metadata");
    }

    // 8. Reopen cold and verify against an independent expected model.
    let reopened = open_cold(&uri).await;
    let final_rows = read_full_rows(&reopened).await;
    let mut expected = BTreeMap::new();
    for key in 0..264i32 {
        let rid = rows_before_compact[&key].4;
        if key < 256 {
            let expected_j = if key == 1 || key == 65 {
                key + 1000
            } else {
                key
            };
            assert_eq!(
                rid, base_rows[&key].3,
                "stable row id drifted for key {key}"
            );
            // `add_columns(SqlExpressions)` commits `Operation::Merge` and stamps
            // `last_updated_at = v_add` on the rewritten fragments on both Flat and LSM.
            expected.insert(key, (expected_j, key, None, key + 500, rid, 1, v_add));
        } else {
            expected.insert(
                key,
                (
                    key,
                    key,
                    Some("appended".to_string()),
                    key + 500,
                    rid,
                    v_append,
                    v_append,
                ),
            );
        }
    }
    assert_eq!(final_rows, expected);
    assert_eq!(
        index_names(&reopened).await,
        BTreeSet::from(["id_btree".to_string()])
    );
    let expected_ge_200_final: Vec<i32> = (200..264).collect();
    let (idx_ids, idx_plan) = filter_ids(&reopened, "id >= 200", true).await;
    let (scan_ids, _) = filter_ids(&reopened, "id >= 200", false).await;
    assert_eq!(idx_ids, expected_ge_200_final);
    assert_eq!(scan_ids, expected_ge_200_final);
    assert!(
        idx_plan.contains("ScalarIndexQuery"),
        "expected ScalarIndexQuery after compaction:\n{idx_plan}"
    );
    let (ins, upd, del) = collect_delta(&reopened, v_add).await;
    assert_eq!(ins, append_ids);
    assert!(upd.is_empty() && del.is_empty());
    let (ins, upd, del) = collect_delta(&reopened, v_indexed).await;
    let expected_upd: Vec<(i32, i32)> = (0..256)
        .map(|i| (i, if i == 1 || i == 65 { i + 1000 } else { i }))
        .collect();
    assert_eq!(ins, append_ids);
    assert_eq!(upd, expected_upd);
    assert!(del.is_empty());

    // Historical versions preserve original schema, values, and both indices.
    let hist_base = reopened
        .checkout_version(v_base)
        .await
        .expect("checkout v_base");
    assert_eq!(read_base_rows(&hist_base).await, base_rows);
    assert_eq!(
        hist_base.schema().field("drop_me").unwrap().id,
        dropped_field_id
    );

    let hist_rewrite = reopened
        .checkout_version(v_rewrite)
        .await
        .expect("checkout v_rewrite");
    assert_eq!(read_base_rows(&hist_rewrite).await, rewrite_rows);
    assert_eq!(
        index_names(&hist_rewrite).await,
        BTreeSet::from(["id_btree".to_string(), "drop_me_btree".to_string()])
    );
}

#[tokio::test]
async fn direct_rewrite_columns_preserves_single_pack_locality() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/cross-feature-locality");
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(make_base_batch(0, 256))], base_schema()),
        &uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .expect("create base dataset");
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");
    let pack_paths = frag_l2_pack_paths(&ds).await;
    assert_eq!(pack_paths.len(), 4);
    let begin = ds.version_id();

    let src_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("j", DataType::Int32, false),
    ]));
    let src = RecordBatch::try_new(
        src_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![5])),
            Arc::new(Int32Array::from(vec![1005])),
        ],
    )
    .expect("patch batch");
    let mut frag_1 = lance::dataset::fragment::FileFragment::new(
        Arc::new(ds.clone()),
        ds.table_view()
            .resolve_fragment(1)
            .await
            .expect("resolve fragment 1")
            .expect("fragment 1"),
    );
    let out = frag_1
        .update_columns_with_offsets(RecordBatchIterator::new([Ok(src)], src_schema), "id", "id")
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
            [(1, out.matched_offsets)].into_iter().collect(),
        )),
    };

    let (cold_commit, tracker) = open_cold_tracked(&uri).await;
    let _ = tracker.incremental_stats();
    let committed = CommitBuilder::new(cold_commit)
        .execute(Transaction::new_from_version(begin, op))
        .await
        .expect("commit direct RewriteColumns");
    let stats = tracker.incremental_stats();
    let (_meta_reads, touched_packs) = count_meta_and_pack_reads(&stats.requests, &pack_paths);
    assert_eq!(touched_packs.len(), 1);
    let (ins, upd, del) = collect_delta(&committed, begin).await;
    assert!(ins.is_empty() && del.is_empty());
    assert_eq!(upd, vec![(5, 1005)]);
}
