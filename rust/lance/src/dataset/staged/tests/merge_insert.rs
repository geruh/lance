// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::dataset::{MergeInsertWriteMode, WhenMatched, WhenNotMatched};
use crate::utils::test::{AmbiguousCommitHandler, AmbiguousFailure};
use arrow_array::types::UInt64Type;
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_core::{ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_index::scalar::ScalarIndexParams;
use lance_index::{IndexCriteria, IndexType};
use lance_table_runtime::rowids::{
    INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY, SPILL_ROW_LINEAGE_CONFIG_KEY,
};
use roaring::RoaringBitmap;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::Ordering;

fn kv_schema(pk: bool) -> Arc<ArrowSchema> {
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

fn kv_batch(pk: bool, rows: &[(i32, Option<&str>, Option<i32>)]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    let extras = Int32Array::from_iter(rows.iter().map(|r| r.2));
    RecordBatch::try_new(
        kv_schema(pk),
        vec![Arc::new(ids), Arc::new(vals), Arc::new(extras)],
    )
    .unwrap()
}

fn partial_kv_batch(rows: &[(i32, Option<&str>)]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
    ]));
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(vals)]).unwrap()
}

async fn read_kv_map(dataset: &Dataset) -> BTreeMap<i32, (Option<String>, Option<i32>)> {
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
        let extras = batch["extra"].as_primitive::<Int32Type>();
        for i in 0..batch.num_rows() {
            let v = (!vals.is_null(i)).then(|| vals.value(i).to_string());
            let e = (!extras.is_null(i)).then(|| extras.value(i));
            out.insert(ids.value(i), (v, e));
        }
    }
    out
}

async fn read_lineage_by_id(dataset: &Dataset) -> BTreeMap<i32, (u64, u64, u64)> {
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

#[rstest]
#[tokio::test]
async fn test_staged_merge_insert_single_and_chained_mutations(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![kv_batch(
            true,
            &[
                (1, Some("a1"), Some(10)),
                (2, Some("b1"), Some(20)),
                (3, Some("c1"), Some(30)),
            ],
        )])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    // Step 1: full-schema upsert updating id=2 and inserting id=4.
    let stats1 = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            true,
            &[(2, Some("b2"), Some(200)), (4, Some("d1"), Some(40))],
        )])
        .await
        .unwrap();
    assert_eq!(stats1.num_updated_rows, 1);
    assert_eq!(stats1.num_inserted_rows, 1);

    // Step 2: append row id=5, then partial-schema column patch touching both committed (id=1)
    // and newly staged (id=4, id=5) rows, plus unmatched-by-source delete on id=3? No, keep id=3
    // and delete id=3 in Step 3 so partial-schema path stays tested cleanly.
    tx.append(vec![kv_batch(true, &[(5, Some("e1"), Some(50))])])
        .await
        .unwrap();
    let stats2 = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_kv_batch(&[(1, Some("a2")), (4, Some("d2"))])])
        .await
        .unwrap();
    assert_eq!(stats2.num_updated_rows, 2);

    // Step 3: delete committed id=3 and staged id=5 while rewriting/inserting id=6.
    let stats3 = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Delete)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            true,
            &[(3, None, None), (5, None, None), (6, Some("f1"), Some(60))],
        )])
        .await
        .unwrap();
    assert_eq!(stats3.num_deleted_rows, 2);
    assert_eq!(stats3.num_inserted_rows, 1);

    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), 2);
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("a2".into()), Some(10))),
            (2, (Some("b2".into()), Some(200))),
            (4, (Some("d2".into()), Some(40))),
            (6, (Some("f1".into()), Some(60))),
        ])
    );
}

#[tokio::test]
async fn test_staged_append_then_merge_insert_use_index_then_scan_and_commit() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(true, &[(1, Some("v1"), Some(1))])])
        .await
        .unwrap();
    dataset = InsertBuilder::new(Arc::new(dataset))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(true, &[(2, Some("v2"), Some(2))])])
        .await
        .unwrap();
    assert_eq!(dataset.get_fragments().len(), 2);
    dataset
        .create_index(
            &["id"],
            IndexType::BTree,
            Some("id_idx".into()),
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(true, &[(10, Some("v10"), Some(10))])])
        .await
        .unwrap();

    // Indexed merge_insert must observe both indexed committed rows (id=1) and
    // unindexed staged rows (id=10), keeping updates and inserts in separate fragments.
    let stats = tx
        .merge_insert(["id"])
        .unwrap()
        .use_index(true)
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            true,
            &[
                (1, Some("v1_new"), Some(11)),
                (10, Some("v10_new"), Some(100)),
                (20, Some("v20"), Some(200)),
            ],
        )])
        .await
        .unwrap();
    assert_eq!(stats.num_updated_rows, 2);
    assert_eq!(stats.num_inserted_rows, 1);

    let scanned = tx.scan().unwrap().try_into_batch().await.unwrap();
    assert_eq!(scanned.num_rows(), 4);

    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("v1_new".into()), Some(11))),
            (2, (Some("v2".into()), Some(2))),
            (10, (Some("v10_new".into()), Some(100))),
            (20, (Some("v20".into()), Some(200))),
        ])
    );

    // Also verify effective index coverage excludes removed fragment 0 while keeping fragment 1
    // (id=2), and indexed point scans return the updated and retained rows accurately.
    let live_bitmap: RoaringBitmap = committed
        .get_fragments()
        .iter()
        .map(|f| f.id() as u32)
        .collect();
    assert!(!live_bitmap.contains(0));
    assert!(live_bitmap.contains(1));
    let idx = committed
        .load_scalar_index(IndexCriteria::default().for_column("id"))
        .await
        .unwrap()
        .unwrap();
    let effective = idx.effective_fragment_bitmap(&live_bitmap).unwrap();
    assert!(!effective.contains(0));
    assert!(effective.contains(1));

    let row1 = committed
        .scan()
        .filter("id = 1")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(row1.num_rows(), 1);
    assert_eq!(
        row1.column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "v1_new"
    );
    let row2 = committed
        .scan()
        .filter("id = 2")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(row2.num_rows(), 1);
    assert_eq!(
        row2.column_by_name("val")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "v2"
    );
}

#[tokio::test]
async fn test_staged_merge_insert_preserves_lineage_across_rebase_and_spilled_lineage() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(
            true,
            &[(1, Some("init1"), Some(1)), (2, Some("init2"), Some(2))],
        )])
        .await
        .unwrap();

    // Enable lineage spilling and rewrite rows in v2 so fragment has spilled RowLineage columns.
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
    MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .try_build()
        .unwrap()
        .execute_batches(vec![kv_batch(true, &[(1, Some("spilled1"), Some(10))])])
        .await
        .unwrap();
    dataset.checkout_latest().await.unwrap();
    let before_lineage = read_lineage_by_id(&dataset).await;
    assert_eq!(before_lineage[&1].1, 1); // created_at preserved at v1
    assert_eq!(before_lineage[&2].1, 1);

    // Allow inline lineage for the staged output so reading spilled committed lineage still rebases.
    dataset
        .update_config(HashMap::from([(
            INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.to_string(),
            "65536".to_string(),
        )]))
        .await
        .unwrap();

    // Stage a merge_insert (partial column patch + full rewrite) WITHOUT scanning, then race a
    // concurrent disjoint merge_insert before committing so staged tx rebases.
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            true,
            &[
                (1, Some("staged_upd"), Some(11)),
                (100, Some("staged_ins"), Some(100)),
            ],
        )])
        .await
        .unwrap();

    // Concurrent disjoint upsert on id=200 lands first.
    let concurrent = MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .try_build()
        .unwrap();
    concurrent
        .execute_batches(vec![kv_batch(true, &[(200, Some("race_ins"), Some(200))])])
        .await
        .unwrap();

    let committed = tx.commit().await.unwrap();
    let after_lineage = read_lineage_by_id(&committed).await;
    // id=1 kept its original row_id and created_at=1, while last_updated_at got commit version.
    assert_eq!(after_lineage[&1].0, before_lineage[&1].0);
    assert_eq!(after_lineage[&1].1, 1);
    assert_eq!(after_lineage[&1].2, committed.version_id());
    // id=100 inserted on rebase got the commit version for both created_at and last_updated_at.
    assert_eq!(after_lineage[&100].1, committed.version_id());
    assert_eq!(after_lineage[&100].2, committed.version_id());
    assert!(after_lineage.contains_key(&200));

    // When the staged step's own output spills row IDs to RowIdMeta::Column, it pins base
    // version for rebase safety while committing cleanly when uncontended.
    let mut spilled_base = committed;
    spilled_base
        .update_config(HashMap::from([(
            INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.to_string(),
            "0".to_string(),
        )]))
        .await
        .unwrap();
    let mut tx_spilled = spilled_base.begin_experimental_transaction().await.unwrap();
    tx_spilled
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .execute_batches(vec![kv_batch(true, &[(1, Some("spilled_out"), Some(12))])])
        .await
        .unwrap();
    let committed_spilled = tx_spilled.commit().await.unwrap();
    let spilled_lineage = read_lineage_by_id(&committed_spilled).await;
    assert_eq!(spilled_lineage[&1].0, before_lineage[&1].0);
    assert_eq!(spilled_lineage[&1].1, 1);
    assert_eq!(spilled_lineage[&1].2, committed_spilled.version_id());
}

#[tokio::test]
async fn test_staged_merge_insert_spilled_last_updated_at_partial_patch_rebase() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(
            true,
            &[(1, Some("a"), Some(1)), (2, Some("b"), Some(2))],
        )])
        .await
        .unwrap();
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
    // Force spilled lineage on rewritten fragment.
    MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .try_build()
        .unwrap()
        .execute_batches(vec![kv_batch(true, &[(1, Some("a1"), Some(10))])])
        .await
        .unwrap();
    dataset.checkout_latest().await.unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_kv_batch(&[(1, Some("a2"))])])
        .await
        .unwrap();

    // Disjoint concurrent insert lands first; rebase must reload spilled LastUpdatedAt via lineage.rs.
    MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .try_build()
        .unwrap()
        .execute_batches(vec![kv_batch(true, &[(99, Some("z"), Some(99))])])
        .await
        .unwrap();

    let committed = tx.commit().await.unwrap();
    let lineage = read_lineage_by_id(&committed).await;
    assert_eq!(lineage[&1].1, 1);
    assert_eq!(lineage[&1].2, committed.version_id());
    assert_eq!(read_kv_map(&committed).await[&99].0.as_deref(), Some("z"));
}

#[rstest]
#[tokio::test]
async fn test_staged_merge_insert_pk_rebase_and_collision(#[values(false, true)] v2_racer: bool) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(true, &[(1, Some("base"), Some(1))])])
        .await
        .unwrap();

    // Case 1: disjoint PK inserts commute against both V1 and V2 racers.
    let mut tx1 = dataset.begin_experimental_transaction().await.unwrap();
    tx1.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(true, &[(10, Some("staged"), Some(10))])])
        .await
        .unwrap();

    if v2_racer {
        let mut racer = dataset.begin_experimental_transaction().await.unwrap();
        racer
            .merge_insert(["id"])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .execute_batches(vec![kv_batch(true, &[(20, Some("v2"), Some(20))])])
            .await
            .unwrap();
        racer.commit().await.unwrap();
    } else {
        MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .try_build()
            .unwrap()
            .execute_batches(vec![kv_batch(true, &[(20, Some("v1"), Some(20))])])
            .await
            .unwrap();
    }

    let committed = tx1.commit().await.unwrap();
    assert!(read_kv_map(&committed).await.contains_key(&10));
    assert!(read_kv_map(&committed).await.contains_key(&20));

    // Case 2: colliding PK insert fails cleanly and reclaims uncommitted files.
    let mut tx2 = committed.begin_experimental_transaction().await.unwrap();
    tx2.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(true, &[(30, Some("collide_tx"), Some(30))])])
        .await
        .unwrap();
    let staged_files: Vec<String> = tx2
        .state
        .artifacts
        .data_fragments
        .iter()
        .flat_map(|f| f.files.iter().map(|df| df.path.clone()))
        .collect();
    assert!(!staged_files.is_empty());

    if v2_racer {
        let mut racer = committed.begin_experimental_transaction().await.unwrap();
        racer
            .merge_insert(["id"])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .execute_batches(vec![kv_batch(true, &[(30, Some("racer"), Some(30))])])
            .await
            .unwrap();
        racer.commit().await.unwrap();
    } else {
        MergeInsertBuilder::try_new(Arc::new(committed.clone()), vec!["id".into()])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .try_build()
            .unwrap()
            .execute_batches(vec![kv_batch(true, &[(30, Some("racer"), Some(30))])])
            .await
            .unwrap();
    }

    let err = tx2
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .unwrap_err();
    assert!(
        matches!(
            err,
            Error::CommitConflict { .. } | Error::RetryableCommitConflict { .. }
        ),
        "{err}"
    );
    for rel in staged_files {
        assert!(
            !committed
                .table_state
                .object_store
                .exists(&committed.table_state.base.clone().join("data").join(&*rel))
                .await
                .unwrap(),
            "conflicted file {rel} must be reclaimed on confirmed NotPublished"
        );
    }
}

#[tokio::test]
async fn test_staged_failed_step_reclaims_only_step_artifacts_and_preserves_prior_steps() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(true, &[(1, Some("base"), Some(1))])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(true, &[(2, Some("step1"), Some(2))])])
        .await
        .unwrap();
    let step1_files: Vec<String> = tx
        .state
        .artifacts
        .data_fragments
        .iter()
        .flat_map(|f| f.files.iter().map(|df| df.path.clone()))
        .collect();
    assert_eq!(step1_files.len(), 1);

    // Inject a failure during step 2 lowering (WhenMatched::Fail on matched key id=1).
    let err = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Fail)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            true,
            &[(1, Some("boom"), Some(1)), (3, Some("new3"), Some(3))],
        )])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("found matching row"), "{err}");

    // Step 1's uncommitted file MUST remain intact and committable!
    assert!(
        dataset
            .table_state
            .object_store
            .exists(&dataset.table_state.base.join("data").join(&*step1_files[0]))
            .await
            .unwrap()
    );
    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("base".into()), Some(1))),
            (2, (Some("step1".into()), Some(2))),
        ])
    );
}

#[tokio::test]
async fn test_staged_column_patch_disjoint_rebase_and_ambiguous_preservation() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(true, &[(1, Some("a"), Some(10))])])
        .await
        .unwrap();

    // Disjoint column-patch rebase: staged patches column `val`, concurrent writer inserts id=2.
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::DoNothing)
        .write_mode(MergeInsertWriteMode::RewriteColumns)
        .execute_batches(vec![partial_kv_batch(&[(1, Some("a2"))])])
        .await
        .unwrap();

    MergeInsertBuilder::try_new(Arc::new(dataset.clone()), vec!["id".into()])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .try_build()
        .unwrap()
        .execute_batches(vec![kv_batch(true, &[(2, Some("b"), Some(20))])])
        .await
        .unwrap();

    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("a2".into()), Some(10))),
            (2, (Some("b".into()), Some(20))),
        ])
    );

    // Ambiguous publication must leave uncommitted artifacts untouched.
    let handler = Arc::new(AmbiguousCommitHandler::default());
    handler.fail_resolve.store(true, Ordering::SeqCst);
    handler.fail_next(AmbiguousFailure::LandAndErrorWithoutVerification);

    let mut tx_ambig = committed.begin_experimental_transaction().await.unwrap();
    tx_ambig
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(true, &[(3, Some("c"), Some(30))])])
        .await
        .unwrap();
    let ambig_files: Vec<String> = tx_ambig
        .state
        .artifacts
        .data_fragments
        .iter()
        .flat_map(|f| f.files.iter().map(|df| df.path.clone()))
        .collect();
    assert!(!ambig_files.is_empty());

    let err = tx_ambig
        .commit_with()
        .with_commit_handler(handler)
        .execute()
        .await
        .unwrap_err();
    assert!(!matches!(err, Error::CommitConflict { .. }), "{err}");
    for rel in ambig_files {
        assert!(
            committed
                .table_state
                .object_store
                .exists(&committed.table_state.base.clone().join("data").join(&*rel))
                .await
                .unwrap(),
            "ambiguous publication must preserve artifact {rel}"
        );
    }
}

#[tokio::test]
async fn test_staged_local_external_deletion_explicit_path_without_stable_row_ids() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: false,
            ..Default::default()
        })
        .execute(vec![kv_batch(true, &[(1, Some("v1"), Some(1))])])
        .await
        .unwrap();
    dataset
        .update_config(HashMap::from([(
            "lance.deletions.inline_max_bytes".to_string(),
            "0".to_string(),
        )]))
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    // Stage an insert into a local fragment, then delete one of its rows via a chained
    // merge_insert: without stable row IDs, the local fragment uses an external deletion
    // file with an explicit path so rebasing onto a concurrent append still finds it.
    tx.merge_insert(["id"])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            true,
            &[(2, Some("v2"), Some(2)), (3, Some("v3"), Some(3))],
        )])
        .await
        .unwrap();
    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Delete)
        .execute_batches(vec![kv_batch(true, &[(2, None, None)])])
        .await
        .unwrap();

    assert_eq!(tx.state.artifacts.deletion_files.len(), 1);
    let committed_dv_count_before = dataset.get_fragments().len();

    let mut concurrent = dataset.clone();
    MergeInsertBuilder::try_new(Arc::new(concurrent.clone()), vec!["id".into()])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .try_build()
        .unwrap()
        .execute_batches(vec![kv_batch(true, &[(99, Some("race"), Some(99))])])
        .await
        .unwrap();
    concurrent.checkout_latest().await.unwrap();
    assert_eq!(
        concurrent.get_fragments().len(),
        committed_dv_count_before + 1
    );

    let committed = tx.commit().await.unwrap();
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("v1".into()), Some(1))),
            (3, (Some("v3".into()), Some(3))),
            (99, (Some("race".into()), Some(99))),
        ])
    );

    let rebased_local_frag = committed
        .get_fragments()
        .into_iter()
        .find(|f| f.metadata().deletion_file.is_some())
        .expect("rebased local fragment must retain external deletion file");
    let df = rebased_local_frag
        .metadata()
        .deletion_file
        .as_ref()
        .unwrap();
    assert!(!df.is_inline());
    assert!(df.path.is_some());
}

#[rstest]
#[tokio::test]
async fn test_staged_composed_append_update_delete_merge_insert(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![kv_batch(
            false,
            &[(1, Some("a"), Some(10)), (2, Some("b"), Some(20))],
        )])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    // 1. Append
    tx.append(vec![kv_batch(
        false,
        &[(3, Some("c"), Some(30)), (4, Some("d"), Some(40))],
    )])
    .await
    .unwrap();
    // 2. Update both a committed row and an appended row
    assert_eq!(
        tx.update()
            .unwrap()
            .update_where("id IN (1, 3)")
            .unwrap()
            .set("extra", "extra * 10")
            .unwrap()
            .execute()
            .await
            .unwrap(),
        2
    );
    // 3. Delete one committed row and one appended row
    assert_eq!(tx.delete("id IN (2, 4)").await.unwrap(), 2);
    // 4. Merge-insert updating id=3 and inserting id=5
    let stats = tx
        .merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(
            false,
            &[(3, Some("c_merged"), Some(333)), (5, Some("e"), Some(50))],
        )])
        .await
        .unwrap();
    assert_eq!(stats.num_updated_rows, 1);
    assert_eq!(stats.num_inserted_rows, 1);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.version().version, 2);
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(100))),
            (3, (Some("c_merged".into()), Some(333))),
            (5, (Some("e".into()), Some(50))),
        ])
    );
}
