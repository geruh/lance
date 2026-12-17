// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::dataset::rowids::get_row_id_index_on_snapshot;
use crate::dataset::{ProjectionRequest, WhenMatched, WhenNotMatched};
use crate::index::vector::VectorIndexParams;
use arrow_array::types::UInt64Type;
use arrow_array::{FixedSizeListArray, Float32Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::ROW_ID;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_linalg::distance::MetricType;
use std::collections::BTreeMap;
use std::sync::Arc;

fn kv_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, false),
    ]))
}

fn kv_batch(rows: &[(i32, &str)]) -> RecordBatch {
    RecordBatch::try_new(
        kv_schema(),
        vec![
            Arc::new(Int32Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))),
        ],
    )
    .unwrap()
}

fn batch_to_kv(batch: &RecordBatch) -> Vec<(i32, String)> {
    let ids = batch["id"].as_primitive::<Int32Type>();
    let vals = batch["val"].as_string::<i32>();
    let mut rows: Vec<_> = (0..batch.num_rows())
        .map(|i| (ids.value(i), vals.value(i).to_string()))
        .collect();
    rows.sort_unstable();
    rows
}

async fn collect_kv(snapshot: &ReadState) -> Vec<(i32, String)> {
    let batch = snapshot.scan().try_into_batch().await.unwrap();
    batch_to_kv(&batch)
}

async fn collect_row_ids(mut scanner: Scanner) -> BTreeMap<i32, u64> {
    let batch = scanner.with_row_id().try_into_batch().await.unwrap();
    let ids = batch["id"].as_primitive::<Int32Type>();
    let row_ids = batch[ROW_ID].as_primitive::<UInt64Type>();
    (0..batch.num_rows())
        .map(|i| (ids.value(i), row_ids.value(i)))
        .collect()
}

#[tokio::test]
async fn test_captured_private_snapshots_remain_consistent_across_mutations() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[(1, "a"), (2, "b")])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(&[(3, "c"), (4, "d")])])
        .await
        .unwrap();
    let snap_after_append = tx.read_state().unwrap();

    tx.delete("id = 2").await.unwrap();
    let snap_after_delete = tx.read_state().unwrap();

    tx.update()
        .unwrap()
        .update_where("id = 3")
        .unwrap()
        .set("val", "'c2'")
        .unwrap()
        .execute()
        .await
        .unwrap();
    let snap_after_update = tx.read_state().unwrap();

    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(&[(4, "d2"), (5, "e")])])
        .await
        .unwrap();
    let snap_after_merge = tx.read_state().unwrap();

    // Every earlier captured private snapshot reads its exact point-in-time state,
    // proving both immutability and cache isolation across uncommitted revisions.
    assert_eq!(
        collect_kv(&snap_after_append).await,
        vec![
            (1, "a".into()),
            (2, "b".into()),
            (3, "c".into()),
            (4, "d".into())
        ]
    );
    assert_eq!(
        collect_kv(&snap_after_delete).await,
        vec![(1, "a".into()), (3, "c".into()), (4, "d".into())]
    );
    assert_eq!(
        collect_kv(&snap_after_update).await,
        vec![(1, "a".into()), (3, "c2".into()), (4, "d".into())]
    );
    assert_eq!(
        collect_kv(&snap_after_merge).await,
        vec![
            (1, "a".into()),
            (3, "c2".into()),
            (4, "d2".into()),
            (5, "e".into())
        ]
    );

    let committed = tx.commit().await.unwrap();
    assert_eq!(
        collect_kv(&committed.read_state()).await,
        vec![
            (1, "a".into()),
            (3, "c2".into()),
            (4, "d2".into()),
            (5, "e".into())
        ]
    );
    // Earlier captured snapshots remain readable after commit as well.
    assert_eq!(
        collect_kv(&snap_after_append).await,
        vec![
            (1, "a".into()),
            (2, "b".into()),
            (3, "c".into()),
            (4, "d".into())
        ]
    );
}

#[tokio::test]
async fn test_create_index_over_staged_append_queryable_before_and_after_commit() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[(1, "one"), (2, "two")])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(&[(3, "three"), (4, "four")])])
        .await
        .unwrap();
    let segment = tx
        .create_index(
            &["id"],
            IndexType::BTree,
            Some("id_idx".into()),
            &ScalarIndexParams::default(),
            None,
        )
        .await
        .unwrap();
    assert!(!segment.fragment_bitmap().is_empty());

    // Mid-transaction filtered scan sees the newly staged index and staged rows.
    let staged_snap = tx.read_state().unwrap();
    assert_eq!(staged_snap.load_indices().await.unwrap().len(), 1);
    let mid_batch = staged_snap
        .scan()
        .filter("id = 3")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(mid_batch.num_rows(), 1);
    assert_eq!(mid_batch["val"].as_string::<i32>().value(0), "three");

    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.load_indices().await.unwrap().len(), 1);
    let post_batch = committed
        .scan()
        .filter("id = 3")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(post_batch.num_rows(), 1);
    assert_eq!(post_batch["val"].as_string::<i32>().value(0), "three");
}

#[rstest]
#[tokio::test]
async fn test_append_delete_update_scan_commit_workflow(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 2,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[(1, "a"), (2, "b"), (3, "c")])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(&[(4, "d"), (5, "e")])])
        .await
        .unwrap();
    assert_eq!(tx.delete("id = 2 OR id = 4").await.unwrap(), 2);
    assert_eq!(
        tx.update()
            .unwrap()
            .update_where("id = 1 OR id = 5")
            .unwrap()
            .set("val", "'updated'")
            .unwrap()
            .execute()
            .await
            .unwrap(),
        2
    );

    let mid_tx_rows = batch_to_kv(&tx.scan().unwrap().try_into_batch().await.unwrap());
    let expected = vec![
        (1, "updated".into()),
        (3, "c".into()),
        (5, "updated".into()),
    ];
    assert_eq!(mid_tx_rows, expected);

    // Uncommitted writes remain invisible to external readers before commit().
    let external = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(external.version_id(), 1);
    assert_eq!(
        collect_kv(&external.read_state()).await,
        vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
    );

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.version_id(), 2);
    assert_eq!(collect_kv(&committed.read_state()).await, mid_tx_rows);

    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), 2);
    assert_eq!(collect_kv(&reopened.read_state()).await, mid_tx_rows);
}

#[rstest]
#[tokio::test]
async fn test_indexed_merge_insert_reads_staged_append_delete_and_update(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            max_rows_per_file: 3,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[
            (1, "v1"),
            (2, "v2"),
            (5, "v5"),
            (3, "v3"),
            (4, "v4"),
        ])])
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
    tx.append(vec![kv_batch(&[(10, "v10"), (11, "v11")])])
        .await
        .unwrap();
    assert_eq!(tx.delete("id = 2 OR id = 11").await.unwrap(), 2);
    assert_eq!(
        tx.update()
            .unwrap()
            .update_where("id = 1")
            .unwrap()
            .set("val", "'v1_upd'")
            .unwrap()
            .execute()
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        tx.update()
            .unwrap()
            .update_where("id = 10")
            .unwrap()
            .set("val", "'v10_upd'")
            .unwrap()
            .execute()
            .await
            .unwrap(),
        1
    );

    // Indexed merge_insert must observe staged updates (matching UpdateIf on their
    // updated target.val), staged deletes (treating id=2 and id=11 as not matched),
    // staged appends, and untouched indexed rows.
    let stats = tx
        .merge_insert(["id"])
        .unwrap()
        .use_index(true)
        .when_matched(WhenMatched::UpdateIf(
            "target.val = 'v1_upd' OR target.val = 'v10_upd' OR target.val = 'v3'".into(),
        ))
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![kv_batch(&[
            (1, "v1_merged"),
            (2, "v2_reinserted"),
            (3, "v3_merged"),
            (10, "v10_merged"),
            (11, "v11_reinserted"),
            (20, "v20_new"),
        ])])
        .await
        .unwrap();
    assert_eq!(stats.num_updated_rows, 3);
    assert_eq!(stats.num_inserted_rows, 3);

    let expected = vec![
        (1, "v1_merged".into()),
        (2, "v2_reinserted".into()),
        (3, "v3_merged".into()),
        (4, "v4".into()),
        (5, "v5".into()),
        (10, "v10_merged".into()),
        (11, "v11_reinserted".into()),
        (20, "v20_new".into()),
    ];
    let mid_tx_rows = batch_to_kv(&tx.scan().unwrap().try_into_batch().await.unwrap());
    assert_eq!(mid_tx_rows, expected);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(collect_kv(&committed.read_state()).await, expected);

    for (id, val) in [
        (1, "v1_merged"),
        (2, "v2_reinserted"),
        (3, "v3_merged"),
        (5, "v5"),
        (10, "v10_merged"),
    ] {
        let found = committed
            .scan()
            .filter(&format!("id = {id}"))
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        assert_eq!(found.num_rows(), 1);
        assert_eq!(found["val"].as_string::<i32>().value(0), val);
    }
}

#[rstest]
#[tokio::test]
async fn test_index_segment_builder_over_staged_append_queryable_before_and_after_commit(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let mut dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[(1, "one"), (2, "two")])])
        .await
        .unwrap();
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
    tx.append(vec![kv_batch(&[(3, "three"), (4, "four")])])
        .await
        .unwrap();
    let snap_before_index = tx.read_state().unwrap();
    assert_eq!(snap_before_index.load_indices().await.unwrap().len(), 1);

    let local_frag_id = u32::try_from(snap_before_index.fragments()[1].id).unwrap();
    let segment = snap_before_index
        .index_segment_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .fragments(vec![local_frag_id])
        .execute()
        .await
        .unwrap();
    assert!(segment.fragment_bitmap().contains(local_frag_id));

    tx.stage_index_segment("id_idx", &segment).unwrap();

    // Earlier captured snapshot remains isolated from the newly staged segment.
    assert_eq!(snap_before_index.load_indices().await.unwrap().len(), 1);

    let staged_snap = tx.read_state().unwrap();
    assert_eq!(staged_snap.load_indices().await.unwrap().len(), 2);
    let mid_staged = tx
        .scan()
        .unwrap()
        .filter("id = 3")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(mid_staged.num_rows(), 1);
    assert_eq!(mid_staged["val"].as_string::<i32>().value(0), "three");
    let mid_committed = tx
        .scan()
        .unwrap()
        .filter("id = 1")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(mid_committed.num_rows(), 1);
    assert_eq!(mid_committed["val"].as_string::<i32>().value(0), "one");

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.load_indices().await.unwrap().len(), 2);
    let post_staged = committed
        .scan()
        .filter("id = 3")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(post_staged.num_rows(), 1);
    assert_eq!(post_staged["val"].as_string::<i32>().value(0), "three");
    let post_base = committed
        .scan()
        .filter("id = 1")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(post_base.num_rows(), 1);
    assert_eq!(post_base["val"].as_string::<i32>().value(0), "one");
}

#[tokio::test]
async fn test_captured_snapshot_row_id_index_cache_isolation_and_pinning() {
    let dir = TempStrDir::default();
    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![kv_batch(&[(1, "a"), (2, "b")])])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(&[(3, "c"), (4, "d")])])
        .await
        .unwrap();

    let snap = tx.read_state().unwrap();
    let snap_rids = collect_row_ids(snap.scan()).await;
    let rid_1 = snap_rids[&1];
    let rid_2 = snap_rids[&2];
    let rid_3 = snap_rids[&3];

    // Warm snap's row_id_index cache before staging further mutations.
    let idx_snap_before = get_row_id_index_on_snapshot(&snap)
        .await
        .unwrap()
        .unwrap();
    let addr_1_before = idx_snap_before.get(rid_1).unwrap().unwrap();
    let addr_2_before = idx_snap_before.get(rid_2).unwrap().unwrap();
    let addr_3_before = idx_snap_before.get(rid_3).unwrap().unwrap();
    let snap_take_before = batch_to_kv(
        &snap
            .take_rows(
                &[rid_1, rid_2, rid_3],
                ProjectionRequest::from_columns(["id", "val"], snap.schema()),
            )
            .await
            .unwrap(),
    );
    assert_eq!(
        snap_take_before,
        vec![(1, "a".into()), (2, "b".into()), (3, "c".into())]
    );

    // Stage delete, update (relocating row_id 1 and rewriting staged row 3), and append.
    assert_eq!(tx.delete("id = 2").await.unwrap(), 1);
    assert_eq!(
        tx.update()
            .unwrap()
            .update_where("id = 1 OR id = 3")
            .unwrap()
            .set("val", "'updated'")
            .unwrap()
            .execute()
            .await
            .unwrap(),
        2
    );
    tx.append(vec![kv_batch(&[(5, "e")])]).await.unwrap();

    // tx.scan() reflects all new writes.
    let tx_rows = batch_to_kv(&tx.scan().unwrap().try_into_batch().await.unwrap());
    let expected_after = vec![
        (1, "updated".into()),
        (3, "updated".into()),
        (4, "d".into()),
        (5, "e".into()),
    ];
    assert_eq!(tx_rows, expected_after);

    let tx_rids = collect_row_ids(tx.scan().unwrap()).await;
    let rid_5 = tx_rids[&5];
    let tx_snap = tx.read_state().unwrap();
    let idx_tx = get_row_id_index_on_snapshot(&tx_snap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(idx_tx.get(rid_2).unwrap(), None);
    let addr_1_after = idx_tx.get(rid_1).unwrap().unwrap();
    assert_ne!(addr_1_after, addr_1_before);
    assert!(idx_tx.get(rid_5).unwrap().is_some());
    let tx_take = batch_to_kv(
        &tx_snap
            .take_rows(
                &[rid_1, rid_5],
                ProjectionRequest::from_columns(["id", "val"], tx_snap.schema()),
            )
            .await
            .unwrap(),
    );
    assert_eq!(tx_take, vec![(1, "updated".into()), (5, "e".into())]);

    // Earlier captured snap stays consistent with zero row_id_index cache collision.
    assert_eq!(
        collect_kv(&snap).await,
        vec![
            (1, "a".into()),
            (2, "b".into()),
            (3, "c".into()),
            (4, "d".into()),
        ]
    );
    let idx_snap_after = get_row_id_index_on_snapshot(&snap)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(idx_snap_after.get(rid_1).unwrap(), Some(addr_1_before));
    assert_eq!(idx_snap_after.get(rid_2).unwrap(), Some(addr_2_before));
    assert_eq!(idx_snap_after.get(rid_3).unwrap(), Some(addr_3_before));
    assert_eq!(idx_snap_after.get(rid_5).unwrap(), None);
    let snap_take_after = batch_to_kv(
        &snap
            .take_rows(
                &[rid_1, rid_2, rid_3],
                ProjectionRequest::from_columns(["id", "val"], snap.schema()),
            )
            .await
            .unwrap(),
    );
    assert_eq!(snap_take_after, snap_take_before);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(collect_kv(&committed.read_state()).await, expected_after);
    assert_eq!(
        batch_to_kv(
            &snap
                .take_rows(
                    &[rid_1, rid_2, rid_3],
                    ProjectionRequest::from_columns(["id", "val"], snap.schema()),
                )
                .await
                .unwrap(),
        ),
        snap_take_before
    );

    // Capturing tx.snapshot() pins the base version and rejects concurrent commits.
    let mut tx_pinned = committed.begin_experimental_transaction().await.unwrap();
    tx_pinned
        .append(vec![kv_batch(&[(6, "f")])])
        .await
        .unwrap();
    let pinned_snap = tx_pinned.read_state().unwrap();
    InsertBuilder::new(Arc::new(committed))
        .with_params(&append_params())
        .execute(vec![kv_batch(&[(99, "racer")])])
        .await
        .unwrap();
    assert_eq!(
        collect_kv(&pinned_snap).await,
        vec![
            (1, "updated".into()),
            (3, "updated".into()),
            (4, "d".into()),
            (5, "e".into()),
            (6, "f".into()),
        ]
    );
    let err = tx_pinned.commit().await.unwrap_err();
    assert!(
        matches!(err, Error::RetryableCommitConflict { .. }),
        "expected RetryableCommitConflict after tx.read_state() pinned base, got: {err:?}"
    );
}

#[rstest]
#[tokio::test]
async fn test_staged_vector_index_build_and_query_before_and_after_commit(
    #[values(false, true)] stable_row_ids: bool,
) {
    const DIM: i32 = 8;
    let dir = TempStrDir::default();

    let make_vec_batch = |start_id: i32, count: usize| {
        let ids = Int32Array::from_iter_values((0..count).map(|i| start_id + i as i32));
        let mut flat = Vec::with_capacity(count * DIM as usize);
        for i in 0..count {
            let v = (start_id + i as i32) as f32;
            for d in 0..DIM {
                flat.push(v * 10.0 + d as f32);
            }
        }
        let values = Float32Array::from(flat);
        let field = Arc::new(ArrowField::new("item", DataType::Float32, true));
        let vecs = FixedSizeListArray::try_new(field.clone(), DIM, Arc::new(values), None).unwrap();
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("vec", DataType::FixedSizeList(field, DIM), false),
        ]));
        RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(vecs)]).unwrap()
    };

    let base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![make_vec_batch(0, 32)])
        .await
        .unwrap();

    let mut tx = base.begin_experimental_transaction().await.unwrap();
    tx.append(vec![make_vec_batch(32, 32)]).await.unwrap();

    let params = VectorIndexParams::ivf_flat(2, MetricType::L2);
    let segment = tx
        .create_index(&["vec"], IndexType::Vector, Some("vec_idx".into()), &params, None)
        .await
        .unwrap();
    assert_eq!(segment.fragment_bitmap().len(), 2);

    // Mid-transaction ANN search uses the uncommitted vector index over committed + staged rows.
    let query = Float32Array::from_iter_values((0..DIM).map(|d| 50.0 * 10.0 + d as f32));
    let mut staged_scan = tx.scan().unwrap();
    staged_scan
        .project(&["id"])
        .unwrap()
        .nearest("vec", &query, 3)
        .unwrap();
    let staged_batch = staged_scan.try_into_batch().await.unwrap();
    let staged_ids = staged_batch["id"].as_primitive::<Int32Type>();
    assert_eq!(staged_ids.value(0), 50);

    let staged_rs = tx.read_state().unwrap();
    assert_eq!(staged_rs.load_indices().await.unwrap().len(), 1);

    let committed = tx.commit().await.unwrap();
    committed.validate().await.unwrap();
    assert_eq!(committed.load_indices().await.unwrap().len(), 1);

    let mut committed_scan = committed.scan();
    committed_scan
        .project(&["id"])
        .unwrap()
        .nearest("vec", &query, 3)
        .unwrap();
    let committed_batch = committed_scan.try_into_batch().await.unwrap();
    let committed_ids = committed_batch["id"].as_primitive::<Int32Type>();
    assert_eq!(committed_ids.value(0), 50);
}

#[tokio::test]
async fn test_staged_count_rows_structurally_pins_base_version() {
    let dir = TempStrDir::default();
    let base = InsertBuilder::new(dir.as_str())
        .execute(vec![kv_batch(&[(1, "a"), (2, "b")])])
        .await
        .unwrap();

    let mut tx = base.begin_experimental_transaction().await.unwrap();
    tx.append(vec![kv_batch(&[(3, "c"), (4, "d")])])
        .await
        .unwrap();

    assert_eq!(tx.count_rows(None).await.unwrap(), 4);
    assert_eq!(tx.count_rows(Some("id >= 3".into())).await.unwrap(), 2);

    // A concurrent append lands while tx is open.
    InsertBuilder::new(Arc::new(base))
        .with_params(&append_params())
        .execute(vec![kv_batch(&[(99, "racer")])])
        .await
        .unwrap();

    // Because count_rows() routed through StagedTransaction::read_state(), base_version is
    // structurally pinned and commit rejects the stale rebase.
    let err = tx.commit().await.unwrap_err();
    assert!(
        matches!(err, Error::RetryableCommitConflict { .. }),
        "expected RetryableCommitConflict after count_rows() structurally pinned base, got: {err:?}"
    );
}
