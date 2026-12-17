// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Regression tests for the narrow read-primitives architecture, Bugs 1–5,
//! staged index creation/querying, and uncommitted cache isolation.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, Float32Array, Int32Array, LargeBinaryArray, RecordBatch,
    StringArray, StructArray,
};
use arrow_schema::{DataType, Field as ArrowField, Fields as ArrowFields, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_arrow::BLOB_META_KEY;
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_index::IndexType;
use lance_index::scalar::{FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams};
use lance_linalg::distance::MetricType;
use lance_table::system_index::mem_wal::{
    CompactedSsTable, MemWalIndexDetails, new_mem_wal_index_meta,
};
use lance_table::transaction::{Operation, Transaction};
use rstest::rstest;
use uuid::Uuid;

use super::*;
use crate::dataset::mem_wal::DatasetMemWalExt;
use crate::dataset::{CommitBuilder, InsertBuilder, MergeInsertWriteMode, WriteMode, WriteParams};
use crate::index::DatasetIndexExt;
use crate::index::vector::VectorIndexParams;

fn pk_val_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY.to_string(),
            "true".to_string(),
        )])),
        ArrowField::new("val", DataType::Utf8, true),
        ArrowField::new("extra", DataType::Int32, true),
    ]))
}

fn pk_val_batch(rows: &[(i32, Option<&str>, Option<i32>)]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    let extras = Int32Array::from_iter(rows.iter().map(|r| r.2));
    RecordBatch::try_new(
        pk_val_schema(),
        vec![Arc::new(ids), Arc::new(vals), Arc::new(extras)],
    )
    .unwrap()
}

fn count_blob_files(root: &Path) -> usize {
    let blobs_dir = root.join("_blobs");
    if !blobs_dir.exists() {
        return 0;
    }
    std::fs::read_dir(&blobs_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().is_file())
        .count()
}

async fn read_id_val_map(dataset: &Dataset) -> BTreeMap<i32, Option<String>> {
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    for batch in batches {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let vals = batch["val"].as_string::<i32>();
        for i in 0..batch.num_rows() {
            let val = if vals.is_null(i) {
                None
            } else {
                Some(vals.value(i).to_string())
            };
            out.insert(ids.value(i), val);
        }
    }
    out
}

/// Bug 1: Mid-execution error during merge-insert on a table with managed Blob v2
/// columns must reclaim newly written `_blobs/*.blob` files rather than leaking them.
#[tokio::test]
async fn test_bug1_merge_insert_blob_v2_error_cleans_managed_blob_payloads() {
    let dir = TempStrDir::default();
    let blob_meta = HashMap::from([(BLOB_META_KEY.to_string(), "true".to_string())]);
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("payload", DataType::LargeBinary, true).with_metadata(blob_meta),
    ]));
    let big_payload = vec![b'x'; 256 * 1024];
    let init = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
            Arc::new(LargeBinaryArray::from(vec![Some(big_payload.as_slice())])) as ArrayRef,
        ],
    )
    .unwrap();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![init])
        .await
        .unwrap();
    let blobs_before = count_blob_files(Path::new(dir.as_str()));
    assert!(blobs_before >= 1, "initial blob v2 payload should exist");

    // Feed a stream where batch 1 writes a valid managed blob payload and batch 2 errors mid-stream.
    let good_batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            Arc::new(LargeBinaryArray::from(vec![Some(big_payload.as_slice())])) as ArrayRef,
        ],
    )
    .unwrap();
    let failing_stream = RecordBatchStreamAdapter::new(
        schema.clone(),
        futures::stream::iter(vec![
            Ok(good_batch),
            Err(DataFusionError::Execution(
                "injected mid-stream merge-insert failure".to_string(),
            )),
        ]),
    );

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let err = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute(Box::pin(failing_stream) as SendableRecordBatchStream)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("injected mid-stream merge-insert failure"),
        "{err}"
    );
    assert_eq!(
        count_blob_files(Path::new(dir.as_str())),
        blobs_before,
        "failed staged merge-insert must not leak managed _blobs/*.blob files"
    );
}

/// Bug 2: Raw `CommitBuilder::execute` on a `CompositeOp` containing
/// `AddIndexSegment(Ref::Local)` must reject rebasing over a concurrent append.
#[tokio::test]
async fn test_bug2_raw_commit_builder_composite_op_with_local_index_segment_rejects_rebase() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![id_batch([0, 1])])
        .await
        .unwrap();

    // Blind append alone does not pin base_version.
    let mut blind_tx = dataset.begin_experimental_transaction().await.unwrap();
    blind_tx.append(vec![id_batch([2, 3])]).await.unwrap();
    assert!(!blind_tx.state.changes.requires_original_version());
    drop(blind_tx);

    // Stage an append + BTree index covering that local fragment, then extract the raw
    // CompositeOperation transaction and submit it via raw CommitBuilder::execute AFTER
    // a concurrent append (without setting expected_latest_version).
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![id_batch([10, 11])]).await.unwrap();
    tx.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_idx".to_string()),
        &ScalarIndexParams::default(),
        None,
    )
    .await
    .unwrap();
    let raw_tx = tx
        .state
        .changes
        .into_transaction(tx.id, None, None)
        .expect("staged composite transaction");

    // Concurrent append advances HEAD to version 2.
    let racer = InsertBuilder::new(Arc::new(dataset.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![id_batch([50, 51])])
        .await
        .unwrap();
    assert_eq!(racer.version_id(), 2);

    // Raw CommitBuilder::execute without expected_latest_version MUST still refuse rebase.
    let err = CommitBuilder::new(Arc::new(dataset))
        .with_experimental_composite_operations(true)
        .execute(raw_tx)
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::RetryableCommitConflict { .. } | Error::CommitConflict { .. }
        ),
        "expected commit conflict when rebasing local index segment, got: {err:?}"
    );
}

/// Bug 3: Empty no-op staged merges must not publish a new version, and delete-only /
/// `RewriteColumns` (`WhenNotMatched::DoNothing`) merges on PK tables must not emit
/// fabricated `AssertUniqueKeys` that falsely conflict with concurrent appends.
#[tokio::test]
async fn test_bug3_staged_merge_insert_noop_delete_only_and_rewrite_columns_skip_spurious_pk_assert()
 {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![pk_val_batch(&[
            (1, Some("a"), Some(10)),
            (2, Some("b"), Some(20)),
        ])])
        .await
        .unwrap();
    let base_ver = dataset.version_id();

    // 1. Empty no-op merge-insert commits without bumping dataset version.
    let mut noop_tx = dataset.begin_experimental_transaction().await.unwrap();
    let noop_stats = noop_tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .execute_batches(vec![pk_val_batch(&[(999, Some("z"), Some(99))])])
        .await
        .unwrap();
    assert_eq!(noop_stats.num_inserted_rows, 0);
    assert_eq!(noop_stats.num_updated_rows, 0);
    assert_eq!(noop_stats.num_deleted_rows, 0);
    let after_noop = noop_tx.commit().await.unwrap();
    assert_eq!(
        after_noop.version_id(),
        base_ver,
        "no-op staged merge-insert must not publish an empty version"
    );

    // 2. Delete-only merge-insert on PK table rebases cleanly over concurrent Append.
    let mut del_tx = dataset.begin_experimental_transaction().await.unwrap();
    let del_stats = del_tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Delete)
        .when_not_matched(WhenNotMatched::DoNothing)
        .execute_batches(vec![pk_val_batch(&[(1, None, None)])])
        .await
        .unwrap();
    assert_eq!(del_stats.num_deleted_rows, 1);

    let after_racer = InsertBuilder::new(Arc::new(dataset.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![pk_val_batch(&[(100, Some("racer"), Some(100))])])
        .await
        .unwrap();
    let after_del = del_tx.commit().await.unwrap();
    assert_eq!(after_del.version_id(), after_racer.version_id() + 1);
    let rows = read_id_val_map(&after_del).await;
    assert_eq!(
        rows,
        BTreeMap::from([(2, Some("b".to_string())), (100, Some("racer".to_string())),])
    );

    // 3. RewriteColumns merge-insert (`WhenNotMatched::DoNothing`) on PK table rebases cleanly
    // over a concurrent Append.
    let mut patch_tx = after_del.begin_experimental_transaction().await.unwrap();
    let patch_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
    ]));
    let patch_batch = RecordBatch::try_new(
        patch_schema,
        vec![
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("b_patched")])) as ArrayRef,
        ],
    )
    .unwrap();
    let patch_stats = patch_tx
        .merge_insert(["id"])
        .unwrap()
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .execute_batches(vec![patch_batch])
        .await
        .unwrap();
    assert_eq!(patch_stats.num_updated_rows, 1);
    assert_eq!(patch_stats.num_inserted_rows, 0);

    let after_racer2 = InsertBuilder::new(Arc::new(after_del.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![pk_val_batch(&[(200, Some("racer2"), Some(200))])])
        .await
        .unwrap();
    let after_patch = patch_tx.commit().await.unwrap();
    assert_eq!(after_patch.version_id(), after_racer2.version_id() + 1);
    let rows2 = read_id_val_map(&after_patch).await;
    assert_eq!(
        rows2,
        BTreeMap::from([
            (2, Some("b_patched".to_string())),
            (100, Some("racer".to_string())),
            (200, Some("racer2".to_string())),
        ])
    );
}

/// Bug 4: `WhenMatched::UpdateIf` predicates referencing source-only columns, target
/// columns, and unqualified nested struct fields (`s.x = 1`) must parse consistently
/// with execution on both full-scan and `use_index(true)` paths and fence the read
/// target columns.
#[rstest]
#[case::full_scan(false)]
#[case::indexed(true)]
#[tokio::test]
async fn test_bug4_staged_merge_insert_update_if_source_and_nested_struct_fencing(
    #[case] use_index: bool,
) {
    let dir = TempStrDir::default();
    let struct_fields = ArrowFields::from(vec![ArrowField::new("x", DataType::Int32, false)]);
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
        ArrowField::new("s", DataType::Struct(struct_fields.clone()), false),
    ]));
    let make_target = |ids: Vec<i32>, vals: Vec<&str>, xs: Vec<i32>| {
        let s = StructArray::try_new(
            struct_fields.clone(),
            vec![Arc::new(Int32Array::from(xs)) as ArrayRef],
            None,
        )
        .unwrap();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(vals)) as ArrayRef,
                Arc::new(s) as ArrayRef,
            ],
        )
        .unwrap()
    };
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![make_target(vec![1, 2], vec!["a", "b"], vec![1, 2])])
        .await
        .unwrap();
    if use_index {
        dataset
            .create_index(
                &["id"],
                IndexType::BTree,
                None,
                &ScalarIndexParams::default(),
                false,
            )
            .await
            .unwrap();
    }

    // Case A: qualified `source.*` and `target.*` columns (`source.val = 'updated_1' AND target.val = 'a'`).
    let src_batch = make_target(vec![1, 2], vec!["updated_1", "updated_2"], vec![1, 2]);

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let stats = tx
        .merge_insert(["id"])
        .unwrap()
        .use_index(use_index)
        .when_matched(
            WhenMatched::update_if(&dataset, "source.val = 'updated_1' AND target.val = 'a'")
                .unwrap(),
        )
        .when_not_matched(WhenNotMatched::DoNothing)
        .execute_batches(vec![src_batch])
        .await
        .unwrap();
    assert_eq!(stats.num_updated_rows, 1);
    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_id_val_map(&committed).await,
        BTreeMap::from([
            (1, Some("updated_1".to_string())),
            (2, Some("b".to_string())),
        ])
    );

    // Case B: qualified nested struct predicate `target.s.x = 1` in full-schema mode.
    let patch_batch = make_target(vec![1, 2], vec!["struct_1", "struct_2"], vec![10, 20]);
    let mut tx2 = committed.begin_experimental_transaction().await.unwrap();
    let stats2 = tx2
        .merge_insert(["id"])
        .unwrap()
        .use_index(use_index)
        .when_matched(WhenMatched::update_if(&committed, "target.s.x = 1").unwrap())
        .when_not_matched(WhenNotMatched::DoNothing)
        .execute_batches(vec![patch_batch])
        .await
        .unwrap();
    assert_eq!(stats2.num_updated_rows, 1);
    let committed2 = tx2.commit().await.unwrap();
    assert_eq!(
        read_id_val_map(&committed2).await,
        BTreeMap::from([
            (1, Some("struct_1".to_string())),
            (2, Some("b".to_string())),
        ])
    );

    // Case C (indexed): unqualified nested struct predicate `s.x = 10` when source
    // omits `s` (RewriteColumns) — verifies Bug 4 execution-time column propagation
    // matches `MergerCondition` and does not fail post-write or drop `s` from fencing.
    if use_index {
        let partial_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("val", DataType::Utf8, true),
        ]));
        let partial_batch = RecordBatch::try_new(
            partial_schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
                Arc::new(StringArray::from(vec!["unqual_1", "unqual_2"])) as ArrayRef,
            ],
        )
        .unwrap();
        let mut tx3 = committed2.begin_experimental_transaction().await.unwrap();
        let stats3 = tx3
            .merge_insert(["id"])
            .unwrap()
            .use_index(true)
            .write_mode(MergeInsertWriteMode::RewriteColumns)
            .when_matched(WhenMatched::update_if(&committed2, "s.x = 10").unwrap())
            .when_not_matched(WhenNotMatched::DoNothing)
            .execute_batches(vec![partial_batch])
            .await
            .unwrap();
        assert_eq!(stats3.num_updated_rows, 1);
        let committed3 = tx3.commit().await.unwrap();
        assert_eq!(
            read_id_val_map(&committed3).await,
            BTreeMap::from([
                (1, Some("unqual_1".to_string())),
                (2, Some("b".to_string())),
            ])
        );
    }
}

/// Bug 5: When a staged MemWAL compaction deletes the final remaining rows of a base
/// table, `rederive_mem_wal_coverage` must still credit `proven_final` and advance
/// the MemWAL compaction generation.
#[tokio::test]
async fn test_bug5_staged_memwal_tombstone_compaction_emptying_base_table_credits_generation() {
    let dir = TempStrDir::default();
    let base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![pk_val_batch(&[(1, Some("only"), Some(10))])])
        .await
        .unwrap();
    let details = MemWalIndexDetails {
        dir_id: "memwal-empty".to_string(),
        ..Default::default()
    };
    let index = new_mem_wal_index_meta(base.manifest.version, details).unwrap();
    let init_txn = Transaction::new(
        base.manifest.version,
        Operation::CreateIndex {
            new_indices: vec![index],
            removed_indices: vec![],
        },
        None,
    );
    let dataset = CommitBuilder::new(Arc::new(base))
        .execute(init_txn)
        .await
        .unwrap();
    let shard = Uuid::from_u128(0xB5);

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let deleted = tx.delete("id = 1").await.unwrap();
    assert_eq!(deleted, 1);
    tx.mark_sstables_as_compacted("memwal-empty", vec![CompactedSsTable::new(shard, 1)])
        .unwrap();
    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.count_rows(None).await.unwrap(), 0);

    let details = committed.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(
        details.compacted_sstables,
        vec![CompactedSsTable::new(shard, 1)],
        "emptying base table via tombstone compaction must still credit generation 1"
    );
}

/// Staged BTree index creation over staged appends is immediately queryable via
/// `ScalarIndexQuery` before commit and persists cleanly after atomic commit.
#[rstest]
#[case::physical_row_ids(false)]
#[case::stable_row_ids(true)]
#[tokio::test]
async fn test_staged_btree_create_index_queryable_before_and_after_commit(
    #[case] enable_stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids,
            ..Default::default()
        })
        .execute(vec![id_batch([1, 2, 3])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![id_batch([10, 20, 30])]).await.unwrap();
    let _segment = tx
        .create_index(
            &["id"],
            IndexType::BTree,
            Some("id_btree".to_string()),
            &ScalarIndexParams::default(),
            None,
        )
        .await
        .unwrap();

    // Pre-commit scan MUST use the staged BTree index and return the staged row.
    let mut staged_scan = tx.scan().unwrap();
    staged_scan.filter("id = 20").unwrap();
    let plan = staged_scan.explain_plan(false).await.unwrap();
    assert!(
        plan.contains("ScalarIndexQuery"),
        "staged scan should use staged BTree index, got plan:\n{plan}"
    );
    let pre_commit = staged_scan.try_into_batch().await.unwrap();
    assert_eq!(pre_commit["id"].as_primitive::<Int32Type>().values(), &[20]);

    // Committed dataset before commit must not see the staged index or rows.
    let untouched = Dataset::open(dir.as_str()).await.unwrap();
    assert!(untouched.load_indices().await.unwrap().is_empty());
    assert_eq!(ids(&untouched).await, vec![1, 2, 3]);

    // Atomic commit publishes both the appended fragment and its BTree index together.
    let committed = tx.commit().await.unwrap();
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), committed.version_id());
    let indices = reopened.load_indices().await.unwrap();
    assert_eq!(indices.len(), 1);
    assert_eq!(indices[0].name, "id_btree");

    let mut post_scan = reopened.scan();
    post_scan.filter("id = 20").unwrap();
    let post_plan = post_scan.explain_plan(false).await.unwrap();
    assert!(
        post_plan.contains("ScalarIndexQuery"),
        "committed scan should use published BTree index, got plan:\n{post_plan}"
    );
    let post_commit = post_scan.try_into_batch().await.unwrap();
    assert_eq!(
        post_commit["id"].as_primitive::<Int32Type>().values(),
        &[20]
    );
}

/// Staged FTS (`IndexType::Inverted`) creation over staged appends is immediately
/// queryable before commit and persists cleanly after atomic commit.
#[tokio::test]
async fn test_staged_fts_create_index_queryable_before_and_after_commit() {
    let dir = TempStrDir::default();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("text", DataType::Utf8, false),
    ]));
    let batch = |rows: &[(i32, &str)]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
                Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef,
            ],
        )
        .unwrap()
    };
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![batch(&[(1, "alpha beta"), (2, "gamma delta")])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![batch(&[(3, "staged quartz crystal")])])
        .await
        .unwrap();
    tx.create_index(
        &["text"],
        IndexType::Inverted,
        Some("text_fts".to_string()),
        &InvertedIndexParams::default(),
        None,
    )
    .await
    .unwrap();

    let mut pre_scan = tx.scan().unwrap();
    pre_scan
        .full_text_search(FullTextSearchQuery::new("quartz".to_string()))
        .unwrap();
    let pre_res = pre_scan.try_into_batch().await.unwrap();
    assert_eq!(pre_res["id"].as_primitive::<Int32Type>().values(), &[3]);

    let committed = tx.commit().await.unwrap();
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), committed.version_id());
    let mut post_scan = reopened.scan();
    post_scan
        .full_text_search(FullTextSearchQuery::new("quartz".to_string()))
        .unwrap();
    let post_res = post_scan.try_into_batch().await.unwrap();
    assert_eq!(post_res["id"].as_primitive::<Int32Type>().values(), &[3]);
}

/// Vector index builds on uncommitted staged transactions return a clear `NotSupported`
/// error (explicit scope boundary), while querying an already-committed vector index
/// over a staged append works end-to-end.
#[tokio::test]
async fn test_staged_vector_index_build_unsupported_but_committed_vector_index_queries_staged() {
    let dir = TempStrDir::default();
    let dim = 4i32;
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                dim,
            ),
            false,
        ),
    ]));
    let make_vecs = |start: i32, count: i32| {
        let ids: Vec<i32> = (start..start + count).collect();
        let values: Vec<f32> = ids
            .iter()
            .flat_map(|&i| [i as f32, 0.0, 0.0, 0.0])
            .collect();
        let fsl = FixedSizeListArray::try_new(
            Arc::new(ArrowField::new("item", DataType::Float32, true)),
            dim,
            Arc::new(Float32Array::from(values)),
            None,
        )
        .unwrap();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)) as ArrayRef,
                Arc::new(fsl) as ArrayRef,
            ],
        )
        .unwrap()
    };

    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![make_vecs(0, 64)])
        .await
        .unwrap();
    let vec_params = VectorIndexParams::ivf_flat(2, MetricType::L2);
    dataset
        .create_index(&["vec"], IndexType::Vector, None, &vec_params, false)
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![make_vecs(1000, 4)]).await.unwrap();

    // Querying the committed vector index + unindexed staged append succeeds.
    let mut scan = tx.scan().unwrap();
    scan.nearest("vec", &Float32Array::from(vec![1002.0, 0.0, 0.0, 0.0]), 1)
        .unwrap();
    let nearest = scan.try_into_batch().await.unwrap();
    assert_eq!(nearest["id"].as_primitive::<Int32Type>().values(), &[1002]);

    // Building a new vector index inside an uncommitted staged transaction returns NotSupported.
    let err = tx
        .create_index(
            &["vec"],
            IndexType::Vector,
            Some("staged_vec".to_string()),
            &vec_params,
            None,
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::NotSupported { .. }),
        "expected NotSupported for uncommitted vector index build, got: {err:?}"
    );
}

/// Captured scanners over staged states remain isolated across subsequent mutations
/// (append, delete, update) and never pollute the committed dataset's caches.
#[tokio::test]
async fn test_captured_staged_scanner_and_cache_isolation_across_mutations() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![pk_val_batch(&[
            (1, Some("v0"), Some(1)),
            (2, Some("v0"), Some(2)),
        ])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![pk_val_batch(&[(3, Some("v1"), Some(3))])])
        .await
        .unwrap();
    let scan_after_append = tx.scan().unwrap();

    tx.delete("id = 1").await.unwrap();
    let scan_after_delete = tx.scan().unwrap();

    tx.update()
        .unwrap()
        .update_where("id = 3")
        .unwrap()
        .set("val", "'v2'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    let scan_after_update = tx.scan().unwrap();

    // Execute all three captured scanners AFTER all mutations completed — each must
    // see its exact point-in-time state without cache collisions!
    let b1 = scan_after_append.try_into_batch().await.unwrap();
    let b2 = scan_after_delete.try_into_batch().await.unwrap();
    let b3 = scan_after_update.try_into_batch().await.unwrap();

    let extract = |batch: RecordBatch| -> BTreeMap<i32, Option<String>> {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let vals = batch["val"].as_string::<i32>();
        (0..batch.num_rows())
            .map(|i| {
                (
                    ids.value(i),
                    (!vals.is_null(i)).then(|| vals.value(i).to_string()),
                )
            })
            .collect()
    };

    assert_eq!(
        extract(b1),
        BTreeMap::from([
            (1, Some("v0".to_string())),
            (2, Some("v0".to_string())),
            (3, Some("v1".to_string())),
        ])
    );
    assert_eq!(
        extract(b2),
        BTreeMap::from([(2, Some("v0".to_string())), (3, Some("v1".to_string()))])
    );
    assert_eq!(
        extract(b3),
        BTreeMap::from([(2, Some("v0".to_string())), (3, Some("v2".to_string()))])
    );

    // Committed base dataset remains completely untouched and cache-clean.
    assert_eq!(
        read_id_val_map(&dataset).await,
        BTreeMap::from([(1, Some("v0".to_string())), (2, Some("v0".to_string()))])
    );
}
