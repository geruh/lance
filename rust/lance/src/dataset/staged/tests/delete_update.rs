// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_core::{ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_table_runtime::rowids::{
    INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY, SPILL_ROW_LINEAGE_CONFIG_KEY,
};
use std::collections::{BTreeMap, HashMap};

fn kv_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
        ArrowField::new("extra", DataType::Int32, true),
    ]))
}

fn kv_batch(rows: &[(i32, Option<&str>, Option<i32>)]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    let extras = Int32Array::from_iter(rows.iter().map(|r| r.2));
    RecordBatch::try_new(
        kv_schema(),
        vec![Arc::new(ids), Arc::new(vals), Arc::new(extras)],
    )
    .unwrap()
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
async fn test_staged_delete_committed_and_local_fragments(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![id_batch(0..4)])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append_with_params(
        vec![id_batch([10, 11, 12])],
        &WriteParams {
            mode: WriteMode::Append,
            max_rows_per_file: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // No-op delete matching 0 rows.
    assert_eq!(tx.delete("id < 0").await.unwrap(), 0);

    // Partial delete across both committed fragment 0 and local fragment.
    assert_eq!(tx.delete("id = 0 OR id = 10").await.unwrap(), 2);

    let staged_batch = tx.scan().unwrap().try_into_batch().await.unwrap();
    let mut staged_ids = staged_batch["id"]
        .as_primitive::<Int32Type>()
        .values()
        .to_vec();
    staged_ids.sort_unstable();
    assert_eq!(staged_ids, vec![1, 2, 3, 11, 12]);

    // Full fragment removal across both committed fragment 1 and local fragment holding [12].
    assert_eq!(tx.delete("id IN (2, 3, 12)").await.unwrap(), 3);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(ids(&committed).await, vec![1, 11]);
    assert_eq!(committed.count_fragments(), 2);
}

#[rstest]
#[tokio::test]
async fn test_staged_delete_true_removes_all_committed_and_local_fragments(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![id_batch(0..4)])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![id_batch([10, 11])]).await.unwrap();

    assert_eq!(tx.delete("true").await.unwrap(), 6);
    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.count_rows(None).await.unwrap(), 0);
    assert_eq!(committed.count_fragments(), 0);
}

#[tokio::test]
async fn test_staged_delete_noop_empty_tx_does_not_commit() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .execute(vec![id_batch(0..3)])
        .await
        .unwrap();
    let base_version = dataset.version().version;

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    assert_eq!(tx.delete("id > 100").await.unwrap(), 0);
    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version().version, base_version);
    assert_eq!(ids(&committed).await, vec![0, 1, 2]);
}

#[rstest]
#[tokio::test]
async fn test_staged_delete_rebases_over_concurrent_append(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![id_batch(0..4)])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    assert_eq!(tx.delete("id = 1").await.unwrap(), 1);

    // Concurrent append lands before tx commits.
    let concurrent = InsertBuilder::new(Arc::new(dataset))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![id_batch([100, 101])])
        .await
        .unwrap();
    assert_eq!(concurrent.version().version, 2);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.version().version, 3);
    assert_eq!(ids(&committed).await, vec![0, 2, 3, 100, 101]);
}

#[rstest]
#[tokio::test]
async fn test_staged_update_committed_and_local_with_lineage(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[
            (1, Some("a"), Some(10)),
            (2, Some("b"), Some(20)),
            (3, Some("c"), Some(30)),
        ])])
        .await
        .unwrap();
    let before_lineage = if stable_row_ids {
        Some(read_lineage_by_id(&dataset).await)
    } else {
        None
    };

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(&[(4, Some("d"), Some(40))])])
        .await
        .unwrap();

    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 2 OR id = 4")
        .unwrap()
        .set("val", "'updated'")
        .unwrap()
        .set("extra", "extra + 100")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 2);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("a".into()), Some(10))),
            (2, (Some("updated".into()), Some(120))),
            (3, (Some("c".into()), Some(30))),
            (4, (Some("updated".into()), Some(140))),
        ])
    );

    if let Some(before) = before_lineage {
        let after = read_lineage_by_id(&committed).await;
        // Row 2 kept its original stable row ID and created_at version (1), with bumped last_updated_at (2).
        assert_eq!(after[&2].0, before[&2].0);
        assert_eq!(after[&2].1, 1);
        assert_eq!(after[&2].2, 2);
        // Row 4 was inserted and updated in the same transaction at version 2.
        assert_eq!(after[&4].1, 2);
        assert_eq!(after[&4].2, 2);
    }
}

#[tokio::test]
async fn test_staged_update_spilled_lineage_preserves_created_at_without_re_resolving() {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[
            (1, Some("a"), Some(10)),
            (2, Some("b"), Some(20)),
            (3, Some("c"), Some(30)),
        ])])
        .await
        .unwrap();

    // Configure spill budget so the next update spills row lineage to a column.
    dataset
        .update_config(HashMap::from([
            (SPILL_ROW_LINEAGE_CONFIG_KEY.to_string(), "true".to_string()),
            (
                INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.to_string(),
                "1".to_string(),
            ),
        ]))
        .await
        .unwrap();
    // Rewrite row 1 once so a fragment with spilled lineage exists on disk.
    let updated_v = crate::dataset::UpdateBuilder::new(Arc::new(dataset))
        .update_where("id = 1")
        .unwrap()
        .set("val", "'a_spilled'")
        .unwrap()
        .build()
        .unwrap()
        .execute()
        .await
        .unwrap();
    let dataset = Arc::try_unwrap(updated_v.new_dataset).unwrap();
    let before = read_lineage_by_id(&dataset).await;
    assert_eq!(before[&1].1, 1);

    // Now run a staged update on the spilled fragment. UpdateJob carries created_at directly
    // (carry_created_at = true), so StagedStep does not redundantly re-resolve spilled lineage.
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let rows = tx
        .update()
        .unwrap()
        .update_where("id = 1")
        .unwrap()
        .set("val", "'a_staged'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(rows, 1);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    let after = read_lineage_by_id(&committed).await;
    assert_eq!(after[&1].0, before[&1].0);
    assert_eq!(after[&1].1, 1);
    assert_eq!(after[&1].2, committed.version().version);
    assert_eq!(
        read_kv_map(&committed).await[&1],
        (Some("a_staged".into()), Some(10))
    );
}

#[rstest]
#[tokio::test]
async fn test_staged_update_noop_and_rebases_over_concurrent_append(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[
            (1, Some("a"), Some(10)),
            (2, Some("b"), Some(20)),
        ])])
        .await
        .unwrap();

    // No-op update leaves transaction empty.
    let mut noop_tx = dataset.begin_experimental_transaction().await.unwrap();
    let updated = noop_tx
        .update()
        .unwrap()
        .update_where("id = 999")
        .unwrap()
        .set("val", "'never'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 0);
    let unchanged = noop_tx.commit().await.unwrap();
    assert_eq!(unchanged.version().version, 1);

    // Real update rebases over a concurrent append.
    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    let updated = tx
        .update()
        .unwrap()
        .update_where("id = 1")
        .unwrap()
        .set("val", "'a2'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(updated, 1);

    let concurrent = InsertBuilder::new(Arc::new(dataset))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[(3, Some("c"), Some(30))])])
        .await
        .unwrap();
    assert_eq!(concurrent.version().version, 2);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.version().version, 3);
    assert_eq!(
        read_kv_map(&committed).await,
        BTreeMap::from([
            (1, (Some("a2".into()), Some(10))),
            (2, (Some("b".into()), Some(20))),
            (3, (Some("c".into()), Some(30))),
        ])
    );
    if stable_row_ids {
        let lineage = read_lineage_by_id(&committed).await;
        assert_eq!(lineage[&1].1, 1);
        assert_eq!(lineage[&1].2, 3);
    }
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
        .execute(vec![kv_batch(&[
            (1, Some("a"), Some(10)),
            (2, Some("b"), Some(20)),
        ])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    // 1. Append
    tx.append(vec![kv_batch(&[
        (3, Some("c"), Some(30)),
        (4, Some("d"), Some(40)),
    ])])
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
        .execute_batches(vec![kv_batch(&[
            (3, Some("c_merged"), Some(333)),
            (5, Some("e"), Some(50)),
        ])])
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
