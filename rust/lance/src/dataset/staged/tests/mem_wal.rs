// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::dataset::mem_wal::DatasetMemWalExt;
use crate::dataset::{CommitBuilder, MergeInsertBuilder, WhenMatched, WhenNotMatched};
use crate::index::DatasetIndexExt;
use arrow_array::{Array, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_table::system_index::mem_wal::{
    CompactedSsTable, MEM_WAL_INDEX_NAME, MemWalIndexDetails, new_mem_wal_index_meta,
};
use lance_table::transaction::action::{
    Action, AddIndexSegment, Ref, UpdateCompactedSsTables, UserStep,
};
use lance_table::transaction::{Operation, Transaction, TransactionBuilder};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use uuid::Uuid;

fn rte_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY.to_string(),
            "true".to_string(),
        )])),
        ArrowField::new("val", DataType::Utf8, true),
        ArrowField::new("extra", DataType::Int32, true),
    ]))
}

fn rte_batch(rows: &[(i32, Option<&str>, Option<i32>)]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter(rows.iter().map(|r| r.1));
    let extras = Int32Array::from_iter(rows.iter().map(|r| r.2));
    RecordBatch::try_new(
        rte_schema(),
        vec![Arc::new(ids), Arc::new(vals), Arc::new(extras)],
    )
    .unwrap()
}

async fn read_rows(dataset: &Dataset) -> BTreeMap<i32, (Option<String>, Option<i32>)> {
    let batch = dataset.scan().try_into_batch().await.unwrap();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    let vals = batch
        .column_by_name("val")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let extras = batch
        .column_by_name("extra")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap();
    (0..batch.num_rows())
        .map(|i| {
            let val = (!vals.is_null(i)).then(|| vals.value(i).to_string());
            let extra = (!extras.is_null(i)).then(|| extras.value(i));
            (ids.value(i), (val, extra))
        })
        .collect()
}

async fn enable_mem_wal(dataset: Dataset, dir_id: &str) -> Dataset {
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

async fn disable_mem_wal(dataset: Dataset) -> Dataset {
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

#[tokio::test]
async fn test_staged_rte_tombstone_upsert_and_mark_compacted_single_commit() {
    let dir = TempStrDir::default();
    let base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![rte_batch(&[
            (1, Some("v1"), Some(10)),
            (2, Some("v2"), Some(20)),
        ])])
        .await
        .unwrap();
    let base = enable_mem_wal(base, "memwal-rte-a").await;
    let base_version = base.version_id();
    let shard_a = Uuid::from_u128(0xA1);

    let mut tx = base.begin_experimental_transaction().await.unwrap();
    // 1. Delete tombstone key id=2.
    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::Delete)
        .execute_batches(vec![rte_batch(&[(2, None, None)])])
        .await
        .unwrap();
    // 2. Upsert compacted rows and advance shard progress in the same transaction.
    tx.merge_insert(["id"])
        .unwrap()
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![rte_batch(&[
            (1, Some("v1_new"), Some(11)),
            (3, Some("v3"), Some(30)),
        ])])
        .await
        .unwrap();
    tx.mark_sstables_as_compacted("memwal-rte-a", vec![CompactedSsTable::new(shard_a, 4)])
        .unwrap();

    // Uncommitted until single commit lands.
    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    assert_eq!(reopened.version_id(), base_version);

    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.version_id(), base_version + 1);
    assert_eq!(
        read_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("v1_new".into()), Some(11))),
            (3, (Some("v3".into()), Some(30))),
        ])
    );
    let details = committed.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(
        details.compacted_sstables,
        vec![CompactedSsTable::new(shard_a, 4)]
    );
}

#[tokio::test]
async fn test_staged_memwal_fencing_and_stale_memwal_rejection() {
    let dir = TempStrDir::default();
    let base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![rte_batch(&[(1, Some("v1"), Some(1))])])
        .await
        .unwrap();
    let base = enable_mem_wal(base, "dir-a").await;
    let shard_a = Uuid::from_u128(0xB1);

    // Empty-progress fencing commits cleanly while dir-a is active.
    let mut tx_fence = base.begin_experimental_transaction().await.unwrap();
    tx_fence
        .mark_sstables_as_compacted("dir-a", Vec::new())
        .unwrap();
    let fenced = tx_fence.commit().await.unwrap();
    assert_eq!(
        fenced
            .mem_wal_index_details()
            .await
            .unwrap()
            .unwrap()
            .dir_id,
        "dir-a"
    );

    // Start another staged transaction with empty-progress fencing, then concurrently
    // replace MemWAL with dir-b before commit.
    let mut tx_stale_fence = fenced.begin_experimental_transaction().await.unwrap();
    tx_stale_fence
        .merge_insert(["id"])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![rte_batch(&[(2, Some("v2"), Some(2))])])
        .await
        .unwrap();
    tx_stale_fence
        .mark_sstables_as_compacted("dir-a", Vec::new())
        .unwrap();
    let staged_files: Vec<String> = tx_stale_fence
        .state
        .artifacts
        .data_fragments
        .iter()
        .flat_map(|f| f.files.iter().map(|df| df.path.clone()))
        .collect();
    assert!(!staged_files.is_empty());

    let replaced = enable_mem_wal(disable_mem_wal(fenced).await, "dir-b").await;

    let err = tx_stale_fence.commit().await.unwrap_err();
    assert!(err.is_stale_mem_wal(), "expected StaleMemWal, got: {err}");
    for rel in staged_files {
        assert!(
            !replaced
                .table_state
                .object_store
                .exists(&replaced.table_state.base.clone().join("data").join(&*rel))
                .await
                .unwrap(),
            "stale MemWAL commit rejection must reclaim uncommitted fragment {rel}"
        );
    }

    // Rebased progress after MemWAL removal also returns Error::StaleMemWal.
    let mut tx_progress = replaced.begin_experimental_transaction().await.unwrap();
    tx_progress
        .mark_sstables_as_compacted("dir-b", vec![CompactedSsTable::new(shard_a, 1)])
        .unwrap();
    let _disabled = disable_mem_wal(replaced).await;
    let err = tx_progress.commit().await.unwrap_err();
    assert!(err.is_stale_mem_wal(), "expected StaleMemWal, got: {err}");
}

#[rstest::rstest]
#[tokio::test]
async fn test_staged_memwal_disjoint_shards_commute_and_same_shard_conflicts(
    #[values(false, true)] v1_racer: bool,
) {
    let dir = TempStrDir::default();
    let base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![rte_batch(&[(1, Some("init"), Some(1))])])
        .await
        .unwrap();
    let base = enable_mem_wal(base, "dir-commute").await;
    let shard_a = Uuid::from_u128(0xC1);
    let shard_b = Uuid::from_u128(0xC2);

    let mut tx_a = base.begin_experimental_transaction().await.unwrap();
    tx_a.merge_insert(["id"])
        .unwrap()
        .when_not_matched(WhenNotMatched::InsertAll)
        .execute_batches(vec![rte_batch(&[(10, Some("from_a"), Some(10))])])
        .await
        .unwrap();
    tx_a.mark_sstables_as_compacted("dir-commute", vec![CompactedSsTable::new(shard_a, 2)])
        .unwrap();

    if v1_racer {
        MergeInsertBuilder::try_new(Arc::new(base.clone()), vec!["id".into()])
            .unwrap()
            .when_not_matched(WhenNotMatched::InsertAll)
            .mark_sstables_as_compacted("dir-commute", vec![CompactedSsTable::new(shard_b, 5)])
            .try_build()
            .unwrap()
            .execute_batches(vec![rte_batch(&[(20, Some("from_b"), Some(20))])])
            .await
            .unwrap();
    } else {
        let mut tx_b = base.begin_experimental_transaction().await.unwrap();
        tx_b.merge_insert(["id"])
            .unwrap()
            .when_not_matched(WhenNotMatched::InsertAll)
            .execute_batches(vec![rte_batch(&[(20, Some("from_b"), Some(20))])])
            .await
            .unwrap();
        tx_b.mark_sstables_as_compacted("dir-commute", vec![CompactedSsTable::new(shard_b, 5)])
            .unwrap();
        tx_b.commit().await.unwrap();
    }

    let committed = tx_a.commit().await.unwrap();
    assert_eq!(
        read_rows(&committed).await,
        BTreeMap::from([
            (1, (Some("init".into()), Some(1))),
            (10, (Some("from_a".into()), Some(10))),
            (20, (Some("from_b".into()), Some(20))),
        ])
    );
    let mut sstables = committed
        .mem_wal_index_details()
        .await
        .unwrap()
        .unwrap()
        .compacted_sstables;
    sstables.sort_by_key(|s| s.shard_id);
    let mut expected = vec![
        CompactedSsTable::new(shard_a, 2),
        CompactedSsTable::new(shard_b, 5),
    ];
    expected.sort_by_key(|s| s.shard_id);
    assert_eq!(sstables, expected);

    // Same-shard race must conflict.
    let mut tx_overlap_1 = committed.begin_experimental_transaction().await.unwrap();
    tx_overlap_1
        .mark_sstables_as_compacted("dir-commute", vec![CompactedSsTable::new(shard_a, 6)])
        .unwrap();
    let mut tx_overlap_2 = committed.begin_experimental_transaction().await.unwrap();
    tx_overlap_2
        .mark_sstables_as_compacted("dir-commute", vec![CompactedSsTable::new(shard_a, 7)])
        .unwrap();
    tx_overlap_1.commit().await.unwrap();
    let err = tx_overlap_2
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
        "unexpected error on same-shard race: {err}"
    );
}

#[tokio::test]
async fn test_same_commit_index_catchup_via_index_segment_builder_and_composite_op() {
    let dir = TempStrDir::default();
    let mut base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![rte_batch(&[(1, Some("a"), Some(1))])])
        .await
        .unwrap();
    base.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_idx".into()),
        &ScalarIndexParams::default(),
        false,
    )
    .await
    .unwrap();
    let shard = Uuid::from_u128(0xD1);
    let details = MemWalIndexDetails {
        dir_id: "dir-catchup".to_string(),
        compacted_sstables: vec![CompactedSsTable::new(shard, 1)],
        ..Default::default()
    };
    let mem_wal = new_mem_wal_index_meta(base.manifest.version, details).unwrap();
    let base_ver = base.manifest.version;
    let base = CommitBuilder::new(Arc::new(base))
        .execute(Transaction::new(
            base_ver,
            Operation::CreateIndex {
                new_indices: vec![mem_wal],
                removed_indices: vec![],
            },
            None,
        ))
        .await
        .unwrap();

    // Stage an appended fragment and build an uncommitted scalar segment over it.
    let mut tx = base.begin_experimental_transaction().await.unwrap();
    tx.append(vec![rte_batch(&[(2, Some("b"), Some(2))])])
        .await
        .unwrap();
    let read_state = tx.staged_read_state().unwrap();
    let local_frag_id = u32::try_from(read_state.read_ctx.fragments()[1].id).unwrap();
    let built_segment = IndexSegmentBuilder::from_read_state(
        read_state.read_ctx,
        read_state.catalog,
        read_state.caches,
        read_state.history,
        &["id"],
        IndexType::BTree,
        &ScalarIndexParams::default(),
    )
    .fragments(vec![local_frag_id])
    .execute()
    .await
    .unwrap();
    let mut add_seg_parts = built_segment
        .into_add_index_segment_unchecked("id_idx")
        .unwrap()
        .into_parts();
    add_seg_parts.covered_fragments = Some(vec![Ref::Local(0)]);
    add_seg_parts.dataset_version = None;

    // Compose the append, MemWAL generation advance, and new index segment in one commit.
    let base_version = tx.base_version();
    let tx_id = tx.id().to_string();
    let append_txn = tx
        .state
        .changes
        .into_transaction(tx_id, None, None)
        .unwrap();
    let Operation::CompositeOperation(mut composite) = append_txn.operation else {
        unreachable!()
    };
    composite.steps.push(UserStep::new(
        "memwal_and_index",
        vec![
            Action::UpdateCompactedSsTables(UpdateCompactedSsTables::try_new_for_mem_wal(
                "dir-catchup",
                vec![CompactedSsTable::new(shard, 5)],
            )),
            Action::AddIndexSegment(AddIndexSegment::try_new_unchecked(add_seg_parts).unwrap()),
        ],
    ));

    let committed = CommitBuilder::new(Arc::new(base))
        .with_experimental_composite_operations(true)
        .execute(
            TransactionBuilder::new(base_version, Operation::CompositeOperation(composite)).build(),
        )
        .await
        .unwrap();

    let after_details = committed.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(
        after_details.compacted_sstables,
        vec![CompactedSsTable::new(shard, 5)]
    );
    assert_eq!(after_details.index_catchup.len(), 1);
    assert_eq!(after_details.index_catchup[0].index_name, "id_idx");
    assert_eq!(
        after_details.index_catchup[0].caught_up_generation_for_shard(&shard),
        Some(5)
    );
}
