// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Portable consumer-facing correctness and concurrency audit suite for
//! [`StagedTransaction`].
//!
//! Uses only the public/consumer-facing `StagedTransaction` APIs and never
//! accesses private transaction internals so it compiles and runs identically
//! across competing staged-transaction implementations.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_core::utils::tempfile::TempStrDir;
use lance_core::{ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_table::system_index::mem_wal::{
    CompactedSsTable, MEM_WAL_INDEX_NAME, MemWalIndexDetails, new_mem_wal_index_meta,
};
use lance_table::transaction::{Operation, Transaction};
use lance_table_runtime::rowids::{
    INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY, SPILL_ROW_LINEAGE_CONFIG_KEY,
};
use rstest::rstest;
use uuid::Uuid;

use super::*;
use crate::dataset::mem_wal::DatasetMemWalExt;
use crate::dataset::{
    CommitBuilder, MergeInsertBuilder, MergeInsertWriteMode, WhenMatched, WhenNotMatched,
};
use crate::utils::test::{AmbiguousCommitHandler, AmbiguousFailure};

// ---------------------------------------------------------------------------
// Portable test helpers (consumer-facing APIs + filesystem inspection only)
// ---------------------------------------------------------------------------

fn audit_schema(pk: bool) -> Arc<ArrowSchema> {
    let mut id_field = ArrowField::new("id", DataType::Int32, false);
    if pk {
        id_field = id_field.with_metadata(HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY.to_string(),
            "true".to_string(),
        )]));
    }
    Arc::new(ArrowSchema::new(vec![
        id_field,
        ArrowField::new("val", DataType::Utf8, true),
        ArrowField::new("extra", DataType::Int32, true),
    ]))
}

fn audit_batch(pk: bool, rows: &[(i32, Option<&str>, Option<i32>)]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    let extras = Int32Array::from_iter(rows.iter().map(|r| r.2));
    RecordBatch::try_new(
        audit_schema(pk),
        vec![Arc::new(ids), Arc::new(vals), Arc::new(extras)],
    )
    .unwrap()
}

fn partial_id_val_batch(rows: &[(i32, Option<&str>)]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
    ]));
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(vals)]).unwrap()
}

fn partial_extra_id_batch(rows: &[(i32, i32)]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("extra", DataType::Int32, true),
        ArrowField::new("id", DataType::Int32, false),
    ]));
    let extras = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.1));
    RecordBatch::try_new(schema, vec![Arc::new(extras), Arc::new(ids)]).unwrap()
}

fn partial_id_extra_batch(rows: &[(i32, i32)]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("extra", DataType::Int32, true),
    ]));
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let extras = Int32Array::from_iter_values(rows.iter().map(|r| r.1));
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(extras)]).unwrap()
}

fn key_only_id_batch(ids: &[i32]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "id",
        DataType::Int32,
        false,
    )]));
    let ids = Int32Array::from_iter_values(ids.iter().copied());
    RecordBatch::try_new(schema, vec![Arc::new(ids)]).unwrap()
}

async fn read_audit_rows(dataset: &Dataset) -> BTreeMap<i32, (Option<String>, Option<i32>)> {
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    rows_from_batches(&batches)
}

async fn scan_staged_rows(
    tx: &mut StagedTransaction,
) -> BTreeMap<i32, (Option<String>, Option<i32>)> {
    let batches: Vec<RecordBatch> = tx
        .scan()
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    rows_from_batches(&batches)
}

fn rows_from_batches(batches: &[RecordBatch]) -> BTreeMap<i32, (Option<String>, Option<i32>)> {
    let mut out = BTreeMap::new();
    for batch in batches {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let vals = batch["val"].as_string::<i32>();
        let extras = batch["extra"].as_primitive::<Int32Type>();
        for i in 0..batch.num_rows() {
            let v = (!vals.is_null(i)).then(|| vals.value(i).to_string());
            let e = (!extras.is_null(i)).then(|| extras.value(i));
            out.insert(ids.value(i), (v, e));
        }
    }
    out
}

/// Returns `id -> (row_id, created_at_version, last_updated_at_version)`.
async fn read_audit_lineage(dataset: &Dataset) -> BTreeMap<i32, (u64, u64, u64)> {
    let batches: Vec<RecordBatch> = dataset
        .scan()
        .project(&[
            "id",
            ROW_ID,
            ROW_CREATED_AT_VERSION,
            ROW_LAST_UPDATED_AT_VERSION,
        ])
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut out = BTreeMap::new();
    for batch in batches {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let row_ids = batch[ROW_ID].as_primitive::<UInt64Type>();
        let created = batch[ROW_CREATED_AT_VERSION].as_primitive::<UInt64Type>();
        let updated = batch[ROW_LAST_UPDATED_AT_VERSION].as_primitive::<UInt64Type>();
        for i in 0..batch.num_rows() {
            out.insert(
                ids.value(i),
                (row_ids.value(i), created.value(i), updated.value(i)),
            );
        }
    }
    out
}

fn list_subdir_files(root: &str, subdir: &str) -> BTreeSet<String> {
    let dir = Path::new(root).join(subdir);
    if !dir.exists() {
        return BTreeSet::new();
    }
    std::fs::read_dir(&dir)
        .unwrap()
        .filter_map(|entry| {
            let entry = entry.ok()?;
            entry
                .file_type()
                .ok()?
                .is_file()
                .then(|| entry.file_name().to_string_lossy().into_owned())
        })
        .collect()
}

fn is_conflict_error(err: &Error) -> bool {
    matches!(
        err,
        Error::CommitConflict { .. } | Error::RetryableCommitConflict { .. }
    )
}

async fn enable_audit_mem_wal(dataset: Dataset, dir_id: &str) -> Dataset {
    let details = MemWalIndexDetails {
        dir_id: dir_id.to_string(),
        ..Default::default()
    };
    let index = new_mem_wal_index_meta(dataset.manifest.version, details).unwrap();
    let txn = Transaction::new(
        dataset.manifest.version,
        Operation::CreateIndex {
            new_indices: vec![index],
            removed_indices: vec![],
        },
        None,
    );
    CommitBuilder::new(Arc::new(dataset))
        .execute(txn)
        .await
        .unwrap()
}

async fn disable_audit_mem_wal(dataset: Dataset) -> Dataset {
    let mem_wal = dataset
        .load_index_by_name(MEM_WAL_INDEX_NAME)
        .await
        .unwrap()
        .expect("MemWAL index must exist");
    let txn = Transaction::new(
        dataset.manifest.version,
        Operation::CreateIndex {
            new_indices: vec![],
            removed_indices: vec![mem_wal],
        },
        None,
    );
    CommitBuilder::new(Arc::new(dataset))
        .execute(txn)
        .await
        .unwrap()
}

// ===========================================================================
// Scenario 1: Failed operations leaving staged state unchanged
// ===========================================================================

#[tokio::test]
async fn test_audit_01_failed_operations_preserve_staged_state_and_commit() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    assert_eq!(tx.base_version(), dataset.version_id());

    // Step 1: valid append that must survive all subsequent failing steps.
    tx.append(vec![audit_batch(true, &[(10, Some("staged"), Some(100))])])
        .await
        .unwrap();

    // Failing delete (invalid predicate column).
    assert!(tx.delete("no_such_column = 1").await.is_err());

    // Failing update (invalid filter column, invalid target column, invalid expression).
    let bad_where = tx
        .update()
        .and_then(|b| b.update_where("no_such_col = 1"))
        .and_then(|b| b.set("val", "'boom'"));
    if let Ok(builder) = bad_where {
        assert!(builder.execute().await.is_err());
    }
    let bad_target = tx
        .update()
        .and_then(|b| b.update_where("id = 1"))
        .and_then(|b| b.set("no_such_col", "'boom'"));
    if let Ok(builder) = bad_target {
        assert!(builder.execute().await.is_err());
    }

    // Failing append (incompatible schema).
    let wrong_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "wrong_col",
        DataType::Int32,
        false,
    )]));
    let wrong_batch =
        RecordBatch::try_new(wrong_schema, vec![Arc::new(Int32Array::from(vec![999]))]).unwrap();
    assert!(tx.append(vec![wrong_batch]).await.is_err());

    // Failing merge_insert (WhenMatched::Fail on existing id=1).
    let mi_err = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Fail)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(
            true,
            &[
                (1, Some("collide"), Some(1)),
                (99, Some("should_not_exist"), Some(99)),
            ],
        )])
        .await
        .unwrap_err();
    assert!(
        mi_err.to_string().contains("found matching row"),
        "{mi_err}"
    );

    // Staged view must still contain exactly base + Step 1.
    assert_eq!(
        scan_staged_rows(&mut tx).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(10))),
            (2, (Some("b".into()), Some(20))),
            (10, (Some("staged".into()), Some(100))),
        ])
    );

    // Step 2: valid update on the earlier staged row succeeds and commits cleanly.
    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 10")
        .unwrap()
        .set("val", "'survived'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 1);

    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), dataset.version_id() + 1);
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(10))),
            (2, (Some("b".into()), Some(20))),
            (10, (Some("survived".into()), Some(100))),
        ])
    );

    // Verify abort() leaves committed dataset untouched.
    let mut tx_abort = committed.begin_experimental_transaction().await.unwrap();
    tx_abort
        .append(vec![audit_batch(true, &[(55, Some("aborted"), Some(55))])])
        .await
        .unwrap();
    tx_abort.abort();
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), committed.version_id());
    assert!(!read_audit_rows(&reopened).await.contains_key(&55));
}

// ===========================================================================
// Scenario 2: Concurrent modification of join keys and read columns
// ===========================================================================

#[tokio::test]
async fn test_audit_02a_concurrent_join_key_rewrite_conflicts_with_column_rewrite_merge_insert() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            false,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();

    // tx_a joins on `id` and rewrites `val` in column-rewrite mode.
    let mut tx_a = dataset.begin_experimental_transaction().await.unwrap();
    let stats_a = tx_a
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_id_val_batch(&[(1, Some("a_from_a"))])])
        .await
        .unwrap();
    assert_eq!(stats_a.num_updated_rows, 1);

    // Concurrent tx_b rewrites the join key `id` in the same fragment via column rewrite.
    let mut tx_b = dataset.begin_experimental_transaction().await.unwrap();
    let stats_b = tx_b
        .merge_insert(["extra"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_extra_id_batch(&[(10, 99)])])
        .await
        .unwrap();
    assert_eq!(stats_b.num_updated_rows, 1);
    tx_b.commit().await.unwrap();

    // tx_a matched on `id = 1`, which tx_b concurrently modified to `99` in the same fragment.
    // Rebasing tx_a without conflict would apply `val = "a_from_a"` to row `id = 99`.
    let err = tx_a
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        is_conflict_error(&err),
        "expected commit conflict when concurrent tx rewrites join key `id`, got: {err}"
    );
}

#[tokio::test]
async fn test_audit_02b_concurrent_join_key_modification_conflicts_with_key_only_merge_insert() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            false,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();

    // tx_a does a key-only merge-insert match on `id = 1` (no value columns rewritten).
    // RewriteColumns intentionally rejects key-only sources, so Auto selects RewriteRows.
    let mut tx_a = dataset.begin_experimental_transaction().await.unwrap();
    tx_a.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::Auto)
        .execute_batches(vec![key_only_id_batch(&[1])])
        .await
        .unwrap();

    // Concurrent tx_b rewrites the join key `id` on that row.
    let mut tx_b = dataset.begin_experimental_transaction().await.unwrap();
    tx_b.merge_insert(["extra"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_extra_id_batch(&[(10, 99)])])
        .await
        .unwrap();
    tx_b.commit().await.unwrap();

    let err = tx_a
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        is_conflict_error(&err),
        "expected commit conflict when concurrent tx modifies join key of key-only merge_insert, got: {err}"
    );
}

#[tokio::test]
async fn test_audit_02c_concurrent_read_column_modification_conflicts_with_conditional_merge_insert_and_update()
 {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();

    // Part A: conditional merge_insert reads `extra` via UpdateIf while rewriting `val`.
    let mut tx_a = dataset.begin_experimental_transaction().await.unwrap();
    tx_a.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateIf("target.extra > 5".into()))
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_id_val_batch(&[(1, Some("cond_updated"))])])
        .await
        .unwrap();

    // Concurrent tx_b modifies `extra` from 10 -> 0 in the same fragment via column rewrite.
    let mut tx_b = dataset.begin_experimental_transaction().await.unwrap();
    tx_b.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_id_extra_batch(&[(1, 0)])])
        .await
        .unwrap();
    let after_b = tx_b.commit().await.unwrap();

    let err_a = tx_a
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        is_conflict_error(&err_a),
        "expected commit conflict when concurrent tx modifies UpdateIf read column `extra`, got: {err_a}"
    );

    // Part B: staged update reads `extra` in WHERE predicate while updating `val`.
    let mut tx_c = after_b.begin_experimental_transaction().await.unwrap();
    let updated = tx_c
        .update()
        .unwrap()
        .update_where("extra > 5")
        .unwrap()
        .set("val", "'from_c'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 1); // matches id=2 (extra=20)

    // Concurrent tx_d modifies `extra` on id=2 from 20 -> 0.
    let mut tx_d = after_b.begin_experimental_transaction().await.unwrap();
    tx_d.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_id_extra_batch(&[(2, 0)])])
        .await
        .unwrap();
    tx_d.commit().await.unwrap();

    let err_c = tx_c
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        is_conflict_error(&err_c),
        "expected commit conflict when concurrent tx modifies update WHERE column `extra`, got: {err_c}"
    );
}

// ===========================================================================
// Scenario 3: Stable row IDs and spilled row lineage
// ===========================================================================

#[tokio::test]
async fn test_audit_03_stable_row_ids_and_spilled_row_lineage_across_update_and_merge_insert() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[
                (1, Some("a"), Some(10)),
                (2, Some("b"), Some(20)),
                (3, Some("c"), Some(30)),
            ],
        )])
        .await
        .unwrap();

    // Force spilled row lineage on rewritten fragments.
    dataset
        .update_config(HashMap::from([
            (SPILL_ROW_LINEAGE_CONFIG_KEY.to_string(), "true".to_string()),
            (
                INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.to_string(),
                "0".to_string(),
            ),
        ]))
        .await
        .unwrap();

    // Produce a committed fragment whose row IDs & lineage are spilled to columns.
    MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .try_build()
        .unwrap()
        .execute_batches(vec![audit_batch(
            true,
            &[
                (1, Some("a_spilled"), Some(11)),
                (2, Some("b_spilled"), Some(21)),
            ],
        )])
        .await
        .unwrap();
    dataset.checkout_latest().await.unwrap();

    let before = read_audit_lineage(&dataset).await;
    assert_eq!(before[&1].1, 1); // created_at preserved at v1
    assert_eq!(before[&2].1, 1);
    assert_eq!(before[&3].1, 1);

    // Combine staged update + merge_insert over spilled lineage fragments in one transaction.
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 1")
        .unwrap()
        .set("val", "'a_tx'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 1);

    let stats = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(
            true,
            &[(2, Some("b_tx"), Some(22)), (4, Some("d_tx"), Some(40))],
        )])
        .await
        .unwrap();
    assert_eq!(stats.num_updated_rows, 1);
    assert_eq!(stats.num_inserted_rows, 1);

    let committed = tx.commit().await.unwrap();
    let v_commit = committed.version_id();
    assert_eq!(v_commit, dataset.version_id() + 1);

    let after = read_audit_lineage(&committed).await;
    // id=1 and id=2 keep stable row_ids and v1 created_at, with last_updated_at == v_commit.
    assert_eq!(after[&1], (before[&1].0, 1, v_commit));
    assert_eq!(after[&2], (before[&2].0, 1, v_commit));
    // id=3 untouched.
    assert_eq!(after[&3], before[&3]);
    // id=4 newly inserted.
    assert_eq!(after[&4].1, v_commit);
    assert_eq!(after[&4].2, v_commit);
    assert_ne!(after[&4].0, before[&1].0);
    assert_ne!(after[&4].0, before[&2].0);
    assert_ne!(after[&4].0, before[&3].0);
}

// ===========================================================================
// Scenario 4: Append followed by Update or Delete in the same transaction
// ===========================================================================

#[rstest]
#[tokio::test]
async fn test_audit_04a_append_then_delete_newly_appended_rows(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![audit_batch(
        true,
        &[
            (10, Some("x"), Some(100)),
            (11, Some("y"), Some(110)),
            (12, Some("z"), Some(120)),
        ],
    )])
    .await
    .unwrap();

    // Delete 1 committed row (id=1) and 1 newly appended local row (id=10).
    let deleted1 = tx.delete("id = 1 OR id = 10").await.unwrap();
    assert_eq!(deleted1, 2);
    assert_eq!(
        scan_staged_rows(&mut tx).await,
        BTreeMap::from([
            (2, (Some("b".into()), Some(20))),
            (11, (Some("y".into()), Some(110))),
            (12, (Some("z".into()), Some(120))),
        ])
    );

    // Delete all remaining rows from the newly appended local fragment.
    let deleted2 = tx.delete("id >= 11").await.unwrap();
    assert_eq!(deleted2, 2);

    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), dataset.version_id() + 1);
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([(2, (Some("b".into()), Some(20)))])
    );
}

#[rstest]
#[tokio::test]
async fn test_audit_04b_append_then_update_newly_appended_rows(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![audit_batch(true, &[(1, Some("a"), Some(10))])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![audit_batch(
        true,
        &[(10, Some("x"), Some(100)), (11, Some("y"), Some(110))],
    )])
    .await
    .unwrap();

    // Update a row residing in the newly appended local fragment.
    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 10")
        .unwrap()
        .set("val", "'x_updated'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 1);

    assert_eq!(
        scan_staged_rows(&mut tx).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(10))),
            (10, (Some("x_updated".into()), Some(100))),
            (11, (Some("y".into()), Some(110))),
        ])
    );

    let committed = tx.commit().await.unwrap();
    let v_commit = committed.version_id();
    assert_eq!(v_commit, dataset.version_id() + 1);
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(10))),
            (10, (Some("x_updated".into()), Some(100))),
            (11, (Some("y".into()), Some(110))),
        ])
    );

    if stable_row_ids {
        let lineage = read_audit_lineage(&committed).await;
        assert_eq!(lineage[&10].1, v_commit);
        assert_eq!(lineage[&10].2, v_commit);
        assert_eq!(lineage[&11].1, v_commit);
        assert_eq!(lineage[&11].2, v_commit);
        let unique_row_ids: BTreeSet<u64> = lineage.values().map(|v| v.0).collect();
        assert_eq!(unique_row_ids.len(), 3);
    }
}

// ===========================================================================
// Scenario 5: Provisional creation versions after rebasing
// ===========================================================================

#[tokio::test]
async fn test_audit_05a_provisional_created_at_versions_after_append_and_delete_rebase() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(true, &[(1, Some("a"), Some(10))])])
        .await
        .unwrap();
    assert_eq!(dataset.version_id(), 1);

    // tx starts at v1, appends rows (provisional version 2), deletes one local row.
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![audit_batch(
        true,
        &[(10, Some("x"), Some(100)), (11, Some("y"), Some(110))],
    )])
    .await
    .unwrap();
    let deleted = tx.delete("id = 10").await.unwrap();
    assert_eq!(deleted, 1);

    // Concurrent commit lands at v2.
    let mut racer = dataset.begin_experimental_transaction().await.unwrap();
    racer
        .append(vec![audit_batch(true, &[(99, Some("race"), Some(99))])])
        .await
        .unwrap();
    let after_racer = racer.commit().await.unwrap();
    assert_eq!(after_racer.version_id(), 2);

    // tx rebases over v2 and commits at v3.
    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), 3);

    let lineage = read_audit_lineage(&committed).await;
    assert_eq!(lineage[&1].1, 1);
    assert_eq!(lineage[&1].2, 1);
    assert_eq!(lineage[&99].1, 2);
    assert_eq!(lineage[&99].2, 2);
    // Crucial: row 11 was created by tx which committed at v3 (must NOT retain provisional v2!).
    assert_eq!(lineage[&11].1, 3);
    assert_eq!(lineage[&11].2, 3);
    assert!(!lineage.contains_key(&10));
}

#[tokio::test]
async fn test_audit_05b_provisional_created_at_versions_after_update_and_merge_insert_rebase() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            max_rows_per_file: 1,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();
    assert_eq!(dataset.version_id(), 1);
    let before = read_audit_lineage(&dataset).await;

    // tx updates committed id=1 and merge-inserts (updates committed id=2, inserts new id=30).
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 1")
        .unwrap()
        .set("val", "'a_v3'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 1);

    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(
            true,
            &[(2, Some("b_v3"), Some(20)), (30, Some("new_v3"), Some(300))],
        )])
        .await
        .unwrap();

    // Concurrent disjoint commit lands at v2.
    let mut racer = dataset.begin_experimental_transaction().await.unwrap();
    racer
        .merge_insert(["id"])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(true, &[(99, Some("race"), Some(99))])])
        .await
        .unwrap();
    let after_racer = racer.commit().await.unwrap();
    assert_eq!(after_racer.version_id(), 2);

    // tx rebases over v2 and commits at v3.
    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), 3);

    let after = read_audit_lineage(&committed).await;
    // Rewritten committed rows preserve original row_id and created_at=1, last_updated_at=3.
    assert_eq!(after[&1], (before[&1].0, 1, 3));
    assert_eq!(after[&2], (before[&2].0, 1, 3));
    // Newly inserted row id=30 MUST have created_at=3 and last_updated_at=3 (not provisional 2).
    assert_eq!(after[&30].1, 3);
    assert_eq!(after[&30].2, 3);
    // Racer row id=99 keeps v2.
    assert_eq!(after[&99].1, 2);
    assert_eq!(after[&99].2, 2);

    // Updating a locally-appended row carries provisional row IDs, so a concurrent commit MUST
    // conflict rather than rebase with colliding row IDs or stale provisional created_at.
    let mut tx_pinned = committed.begin_experimental_transaction().await.unwrap();
    tx_pinned
        .append(vec![audit_batch(true, &[(40, Some("p"), Some(400))])])
        .await
        .unwrap();
    let upd_local = tx_pinned
        .update()
        .unwrap()
        .update_where("id = 40")
        .unwrap()
        .set("val", "'p2'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(upd_local, 1);

    let mut racer2 = committed.begin_experimental_transaction().await.unwrap();
    racer2
        .append(vec![audit_batch(true, &[(100, Some("r2"), Some(100))])])
        .await
        .unwrap();
    racer2.commit().await.unwrap();

    let err = tx_pinned
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        is_conflict_error(&err),
        "updating a locally-appended row with stable row IDs must pin base version on concurrent commit, got: {err}"
    );
}

// ===========================================================================
// Scenario 6: Local fragment references and external deletion files
// ===========================================================================

#[rstest]
#[tokio::test]
async fn test_audit_06_local_fragment_deletion_files_and_rebase(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![audit_batch(true, &[(1, Some("v1"), Some(1))])])
        .await
        .unwrap();
    // Force external deletion files whenever inline is not mandated.
    dataset
        .update_config(HashMap::from([(
            "lance.deletions.inline_max_bytes".to_string(),
            "0".to_string(),
        )]))
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![audit_batch(
        true,
        &[(10, Some("v10"), Some(10)), (11, Some("v11"), Some(11))],
    )])
    .await
    .unwrap();
    let deleted = tx.delete("id = 10").await.unwrap();
    assert_eq!(deleted, 1);

    // Concurrent append claims the next fragment ID, forcing tx's local fragment to renumber on rebase.
    let mut racer = dataset.begin_experimental_transaction().await.unwrap();
    racer
        .append(vec![audit_batch(true, &[(99, Some("race"), Some(99))])])
        .await
        .unwrap();
    racer.commit().await.unwrap();

    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("v1".into()), Some(1))),
            (11, (Some("v11".into()), Some(11))),
            (99, (Some("race".into()), Some(99))),
        ])
    );

    let rebased_local_frag = committed
        .get_fragments()
        .into_iter()
        .find(|f| f.metadata().deletion_file.is_some())
        .expect("rebased local fragment must retain its deletion file");
    let df = rebased_local_frag
        .metadata()
        .deletion_file
        .as_ref()
        .unwrap();
    if stable_row_ids {
        assert!(
            df.is_inline(),
            "stable row IDs require inline deletion vector on local fragment"
        );
    } else {
        assert!(
            !df.is_inline(),
            "without stable row IDs and inline_max_bytes=0, deletion file should be external"
        );
        assert!(
            df.path.is_some(),
            "external deletion file on local fragment must carry explicit path to survive rebase"
        );
    }
}

// ===========================================================================
// Scenario 7: Artifact reclamation after confirmed failure
// ===========================================================================

#[tokio::test]
async fn test_audit_07a_reclaims_data_and_deletion_files_on_confirmed_commit_conflict() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: false,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();
    // Force external deletion files so _deletions/ reclamation is exercised on disk.
    dataset
        .update_config(HashMap::from([(
            "lance.deletions.inline_max_bytes".to_string(),
            "0".to_string(),
        )]))
        .await
        .unwrap();

    let base_data_files = list_subdir_files(dir.as_str(), "data");
    let base_del_files = list_subdir_files(dir.as_str(), "_deletions");

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![audit_batch(true, &[(10, Some("staged"), Some(100))])])
        .await
        .unwrap();
    let deleted = tx.delete("id = 1").await.unwrap();
    assert_eq!(deleted, 1);

    let tx_data_files: BTreeSet<String> = list_subdir_files(dir.as_str(), "data")
        .difference(&base_data_files)
        .cloned()
        .collect();
    let tx_del_files: BTreeSet<String> = list_subdir_files(dir.as_str(), "_deletions")
        .difference(&base_del_files)
        .cloned()
        .collect();
    assert!(
        !tx_data_files.is_empty(),
        "staged append must write data file"
    );
    assert!(
        !tx_del_files.is_empty(),
        "staged delete with inline_max_bytes=0 must write external deletion file"
    );

    // Concurrent tx deletes from the same fragment and commits first, causing confirmed conflict.
    let mut racer = dataset.begin_experimental_transaction().await.unwrap();
    racer.delete("id = 1").await.unwrap();
    racer.commit().await.unwrap();

    let err = tx
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(is_conflict_error(&err), "{err}");

    let remaining_data = list_subdir_files(dir.as_str(), "data");
    let remaining_del = list_subdir_files(dir.as_str(), "_deletions");
    for f in &tx_data_files {
        assert!(
            !remaining_data.contains(f),
            "conflicted data file {f} must be reclaimed after confirmed NotPublished"
        );
    }
    for f in &tx_del_files {
        assert!(
            !remaining_del.contains(f),
            "conflicted deletion file {f} must be reclaimed after confirmed NotPublished"
        );
    }
}

#[tokio::test]
async fn test_audit_07b_reclaims_only_failed_step_artifacts_leaving_prior_step_intact() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(true, &[(1, Some("base"), Some(1))])])
        .await
        .unwrap();

    let base_data_files = list_subdir_files(dir.as_str(), "data");

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![audit_batch(true, &[(2, Some("step1"), Some(2))])])
        .await
        .unwrap();

    let after_step1_files = list_subdir_files(dir.as_str(), "data");
    let step1_files: BTreeSet<String> = after_step1_files
        .difference(&base_data_files)
        .cloned()
        .collect();
    assert_eq!(step1_files.len(), 1);

    // Step 2 fails with WhenMatched::Fail; any artifacts written by step 2 must be reclaimed
    // while step 1's file stays intact.
    let err = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Fail)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(
            true,
            &[(1, Some("boom"), Some(1)), (3, Some("orphan"), Some(3))],
        )])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("found matching row"), "{err}");

    let after_failed_step2_files = list_subdir_files(dir.as_str(), "data");
    assert_eq!(
        after_failed_step2_files, after_step1_files,
        "failed step 2 must leave no orphan files and must not delete step 1 files"
    );

    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("base".into()), Some(1))),
            (2, (Some("step1".into()), Some(2))),
        ])
    );
}

// ===========================================================================
// Scenario 8: Preservation of artifacts when publication is ambiguous
// ===========================================================================

#[tokio::test]
async fn test_audit_08_preserves_artifacts_on_ambiguous_publication() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: false,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();
    dataset
        .update_config(HashMap::from([(
            "lance.deletions.inline_max_bytes".to_string(),
            "0".to_string(),
        )]))
        .await
        .unwrap();

    // Case A: Commit physically lands, handler returns I/O error, verification fails -> ambiguous.
    let before_a_data = list_subdir_files(dir.as_str(), "data");
    let before_a_del = list_subdir_files(dir.as_str(), "_deletions");

    let mut tx_a = dataset.begin_experimental_transaction().await.unwrap();
    let tx_a_id = tx_a.id().to_string();
    tx_a.append(vec![audit_batch(true, &[(10, Some("landed"), Some(100))])])
        .await
        .unwrap();
    tx_a.delete("id = 1").await.unwrap();

    let tx_a_data: BTreeSet<String> = list_subdir_files(dir.as_str(), "data")
        .difference(&before_a_data)
        .cloned()
        .collect();
    let tx_a_del: BTreeSet<String> = list_subdir_files(dir.as_str(), "_deletions")
        .difference(&before_a_del)
        .cloned()
        .collect();
    assert!(!tx_a_data.is_empty());
    assert!(!tx_a_del.is_empty());

    let handler_a = Arc::new(AmbiguousCommitHandler::default());
    handler_a.fail_resolve.store(true, Ordering::SeqCst);
    handler_a.fail_next(AmbiguousFailure::LandAndErrorWithoutVerification);

    let err_a = tx_a
        .commit_with()
        .with_commit_handler(handler_a)
        .execute()
        .await
        .unwrap_err();
    assert!(!is_conflict_error(&err_a), "{err_a}");

    // Artifacts MUST remain untouched because publication outcome was ambiguous (and in fact landed!).
    let after_a_data = list_subdir_files(dir.as_str(), "data");
    let after_a_del = list_subdir_files(dir.as_str(), "_deletions");
    for f in &tx_a_data {
        assert!(
            after_a_data.contains(f),
            "ambiguous data file {f} was wrongly deleted"
        );
    }
    for f in &tx_a_del {
        assert!(
            after_a_del.contains(f),
            "ambiguous deletion file {f} was wrongly deleted"
        );
    }

    // Reopening the dataset confirms the landed commit is readable and matches tx_a.id().
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), dataset.version_id() + 1);
    let committed_txn = reopened
        .read_transaction_by_version(reopened.version_id())
        .await
        .unwrap()
        .expect("committed transaction file must exist");
    assert_eq!(committed_txn.uuid, tx_a_id);
    assert_eq!(
        read_audit_rows(&reopened).await,
        BTreeMap::from([
            (2, (Some("b".into()), Some(20))),
            (10, (Some("landed".into()), Some(100))),
        ])
    );

    // Case B: Simulated network error where commit did NOT land, but verification also fails ->
    // still ambiguous, so artifacts MUST NOT be deleted.
    let before_b_data = list_subdir_files(dir.as_str(), "data");
    let mut tx_b = reopened.begin_experimental_transaction().await.unwrap();
    tx_b.append(vec![audit_batch(true, &[(20, Some("unknown"), Some(200))])])
        .await
        .unwrap();
    let tx_b_data: BTreeSet<String> = list_subdir_files(dir.as_str(), "data")
        .difference(&before_b_data)
        .cloned()
        .collect();
    assert!(!tx_b_data.is_empty());

    let handler_b = Arc::new(AmbiguousCommitHandler::default());
    handler_b.fail_resolve.store(true, Ordering::SeqCst);
    handler_b.fail_next(AmbiguousFailure::FailOutright);

    let err_b = tx_b
        .commit_with()
        .with_commit_handler(handler_b)
        .execute()
        .await
        .unwrap_err();
    assert!(!is_conflict_error(&err_b), "{err_b}");

    let after_b_data = list_subdir_files(dir.as_str(), "data");
    for f in &tx_b_data {
        assert!(
            after_b_data.contains(f),
            "unverified network-error data file {f} must be preserved"
        );
    }
}

// ===========================================================================
// Scenario 9: MemWAL fencing and compaction progress
// ===========================================================================

#[tokio::test]
async fn test_audit_09_mem_wal_fencing_compaction_progress_and_dir_id_conflict() {
    let dir = TempStrDir::default();
    let base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[(1, Some("v1"), Some(10)), (2, Some("v2"), Some(20))],
        )])
        .await
        .unwrap();
    let base = enable_audit_mem_wal(base, "dir-alpha").await;
    let shard_a = Uuid::from_u128(0xAA01);
    let shard_b = Uuid::from_u128(0xBB02);

    // Part A: Atomic delete + update + merge_insert + mark_sstables_as_compacted in one commit.
    let mut tx = base.begin_experimental_transaction().await.unwrap();
    assert_eq!(tx.delete("id = 2").await.unwrap(), 1);
    assert_eq!(
        tx.update()
            .unwrap()
            .update_where("id = 1")
            .unwrap()
            .set("val", "'v1_compacted'")
            .unwrap()
            .execute()
            .await
            .unwrap(),
        1
    );
    tx.merge_insert(["id"])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(true, &[(3, Some("v3"), Some(30))])])
        .await
        .unwrap();
    tx.mark_sstables_as_compacted("dir-alpha", vec![CompactedSsTable::new(shard_a, 5)])
        .unwrap();

    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), base.version_id() + 1);
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("v1_compacted".into()), Some(10))),
            (3, (Some("v3".into()), Some(30))),
        ])
    );
    let details = committed.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(details.dir_id, "dir-alpha");
    assert_eq!(
        details.compacted_sstables,
        vec![CompactedSsTable::new(shard_a, 5)]
    );

    // Part B: Concurrent dir_id change fences out stale MemWAL transaction.
    let mut stale_tx = committed.begin_experimental_transaction().await.unwrap();
    stale_tx
        .append(vec![audit_batch(true, &[(99, Some("stale"), Some(99))])])
        .await
        .unwrap();
    stale_tx
        .mark_sstables_as_compacted("dir-alpha", vec![CompactedSsTable::new(shard_a, 10)])
        .unwrap();

    let disabled = disable_audit_mem_wal(committed).await;
    let reenabled = enable_audit_mem_wal(disabled, "dir-beta").await;

    let stale_err = stale_tx
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        matches!(stale_err, Error::StaleMemWal { .. })
            || is_conflict_error(&stale_err)
            || matches!(stale_err, Error::InvalidInput { .. }),
        "stale dir_id must be rejected on commit, got: {stale_err}"
    );
    let latest = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(latest.version_id(), reenabled.version_id());
    assert!(!read_audit_rows(&latest).await.contains_key(&99));
    assert_eq!(
        latest
            .mem_wal_index_details()
            .await
            .unwrap()
            .unwrap()
            .dir_id,
        "dir-beta"
    );

    // Part C: Same-shard concurrent progress conflicts; disjoint-shard progress rebases cleanly.
    let mut tx_same_shard = latest.begin_experimental_transaction().await.unwrap();
    tx_same_shard
        .mark_sstables_as_compacted("dir-beta", vec![CompactedSsTable::new(shard_a, 20)])
        .unwrap();

    let mut tx_disjoint_shard = latest.begin_experimental_transaction().await.unwrap();
    tx_disjoint_shard
        .mark_sstables_as_compacted("dir-beta", vec![CompactedSsTable::new(shard_b, 3)])
        .unwrap();

    let mut racer = latest.begin_experimental_transaction().await.unwrap();
    racer
        .mark_sstables_as_compacted("dir-beta", vec![CompactedSsTable::new(shard_a, 15)])
        .unwrap();
    racer.commit().await.unwrap();

    let shard_err = tx_same_shard
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        is_conflict_error(&shard_err),
        "concurrent progress on the same MemWAL shard must conflict, got: {shard_err}"
    );

    let after_disjoint = tx_disjoint_shard.commit().await.unwrap();
    let mut progress: Vec<(Uuid, u64)> = after_disjoint
        .mem_wal_index_details()
        .await
        .unwrap()
        .unwrap()
        .compacted_sstables
        .into_iter()
        .map(|s| (s.shard_id, s.generation))
        .collect();
    progress.sort();
    assert_eq!(progress, vec![(shard_a, 15), (shard_b, 3)]);
}

// ===========================================================================
// Scenario 10: Atomic publication of combined operations
// ===========================================================================

#[rstest]
#[tokio::test]
async fn test_audit_10_atomic_combined_append_update_delete_merge_insert(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![audit_batch(
            true,
            &[
                (1, Some("a"), Some(10)),
                (2, Some("b"), Some(20)),
                (3, Some("c"), Some(30)),
                (4, Some("d"), Some(40)),
                (5, Some("e"), Some(50)),
            ],
        )])
        .await
        .unwrap();
    assert_eq!(dataset.version_id(), 1);
    let before_lineage = if stable_row_ids {
        Some(read_audit_lineage(&dataset).await)
    } else {
        None
    };

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();

    // 1. Append two new rows into a local fragment.
    tx.append(vec![audit_batch(
        true,
        &[(6, Some("f"), Some(60)), (7, Some("g"), Some(70))],
    )])
    .await
    .unwrap();

    // 2. Update 1 committed row (id=2) and 1 newly appended local row (id=6).
    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 2 OR id = 6")
        .unwrap()
        .set("val", "'updated'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 2);

    // 3. Delete 1 committed row (id=3) and 1 newly appended local row (id=7).
    let deleted = tx.delete("id = 3 OR id = 7").await.unwrap();
    assert_eq!(deleted, 2);

    // 4. Merge-insert updating committed row (id=4) and inserting new row (id=8).
    let mi_stats = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![audit_batch(
            true,
            &[(4, Some("d_merged"), Some(400)), (8, Some("h"), Some(80))],
        )])
        .await
        .unwrap();
    assert_eq!(mi_stats.num_updated_rows, 1);
    assert_eq!(mi_stats.num_inserted_rows, 1);

    // Atomicity check: external reader sees nothing before commit().
    let pre_commit_reader = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(pre_commit_reader.version_id(), 1);
    assert_eq!(pre_commit_reader.count_rows(None).await.unwrap(), 5);

    // Single atomic commit.
    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), 2);
    assert_eq!(committed.count_rows(None).await.unwrap(), 6);
    assert_eq!(
        read_audit_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(10))),
            (2, (Some("updated".into()), Some(20))),
            (4, (Some("d_merged".into()), Some(400))),
            (5, (Some("e".into()), Some(50))),
            (6, (Some("updated".into()), Some(60))),
            (8, (Some("h".into()), Some(80))),
        ])
    );

    if let Some(before) = before_lineage {
        let after = read_audit_lineage(&committed).await;
        assert_eq!(after.len(), 6);
        // Untouched rows preserve row_id, created_at=1, last_updated_at=1.
        assert_eq!(after[&1], before[&1]);
        assert_eq!(after[&5], before[&5]);
        // Updated committed rows preserve row_id and created_at=1, last_updated_at=2.
        assert_eq!(after[&2], (before[&2].0, 1, 2));
        assert_eq!(after[&4], (before[&4].0, 1, 2));
        // Newly created rows get fresh unique row_ids, created_at=2, last_updated_at=2.
        assert_eq!(after[&6].1, 2);
        assert_eq!(after[&6].2, 2);
        assert_eq!(after[&8].1, 2);
        assert_eq!(after[&8].2, 2);
        let unique_ids: BTreeSet<u64> = after.values().map(|v| v.0).collect();
        assert_eq!(unique_ids.len(), 6);
    }
}
