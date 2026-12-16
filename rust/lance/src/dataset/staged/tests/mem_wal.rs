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
    let staged_ds = tx.staged_dataset().unwrap();
    let local_frag_id = u32::try_from(staged_ds.get_fragments()[1].id()).unwrap();
    let built_segment = staged_ds
        .index_segment_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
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
            Action::UpdateCompactedSsTables(UpdateCompactedSsTables::new_for_mem_wal(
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

#[tokio::test]
async fn test_mem_wal_index_catchup_caps_at_read_when_concurrent_append_uncovered() {
    use lance_table::transaction::action::{
        AddDataFile, AddFragment, AddFragmentParts, FieldRef, ReserveFragmentIds,
    };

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
    let shard = Uuid::from_u128(0xE1);
    let details = MemWalIndexDetails {
        dir_id: "dir-rebase-catchup".to_string(),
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

    // Reserve a permanent fragment ID so data file and BTree segment survive rebase.
    let base_ver = base.version_id();
    let reserved = CommitBuilder::new(Arc::new(base))
        .with_experimental_composite_operations(true)
        .execute(
            TransactionBuilder::new(
                base_ver,
                Operation::CompositeOperation(
                    lance_table::transaction::action::CompositeOperation::new(vec![UserStep::new(
                        "reserve",
                        vec![Action::ReserveFragmentIds(ReserveFragmentIds::new(1))],
                    )]),
                ),
            )
            .build(),
        )
        .await
        .unwrap();
    let reserved_frag_id = reserved.manifest.max_fragment_id.unwrap();
    assert_eq!(reserved_frag_id, 1);

    let mut writer_tx = reserved.begin_experimental_transaction().await.unwrap();
    writer_tx
        .append(vec![rte_batch(&[(2, Some("b"), Some(2))])])
        .await
        .unwrap();
    let staged_ds = writer_tx.staged_dataset().unwrap();
    let frag = staged_ds.get_fragments()[1].metadata().clone();

    let mut tx_for_seg = reserved.begin_experimental_transaction().await.unwrap();
    let mut step_data = tx_for_seg.state.changes.step("claim_reserved_tmp");
    let frag_actions = |frag_meta: &lance_table::format::Fragment| -> Vec<Action> {
        let mut actions = vec![Action::AddFragment(AddFragment::new_unchecked(
            AddFragmentParts {
                id: Ref::Committed(u64::from(reserved_frag_id)),
                physical_rows: frag_meta.physical_rows.unwrap() as u64,
                row_id_meta: None,
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                clustering_id: None,
                metadata: Default::default(),
                data_change: true,
            },
        ))];
        for file in &frag_meta.files {
            let field_ids = file
                .fields
                .iter()
                .copied()
                .map(FieldRef::Committed)
                .collect();
            let stripped = lance_table::format::DataFile {
                fields: Arc::<[i32]>::from([]),
                base_id: None,
                ..file.clone()
            };
            actions.push(Action::AddDataFile(
                AddDataFile::try_new_unchecked(
                    Ref::Committed(u64::from(reserved_frag_id)),
                    stripped,
                    field_ids,
                    None,
                    true,
                )
                .unwrap(),
            ));
        }
        actions
    };
    for action in frag_actions(&frag) {
        step_data.push_action(action).unwrap();
    }
    step_data.commit().unwrap();

    let seg_ds = tx_for_seg.staged_dataset().unwrap();
    let built_segment = seg_ds
        .index_segment_builder(&["id"], IndexType::BTree, &ScalarIndexParams::default())
        .fragments(vec![reserved_frag_id])
        .execute()
        .await
        .unwrap();
    let mut add_seg_parts = built_segment
        .into_add_index_segment_unchecked("id_idx")
        .unwrap()
        .into_parts();
    add_seg_parts.covered_fragments = Some(vec![Ref::Committed(u64::from(reserved_frag_id))]);
    add_seg_parts.dataset_version = None;

    let mut data_actions = frag_actions(&frag);
    data_actions.push(Action::UpdateCompactedSsTables(
        UpdateCompactedSsTables::new_for_mem_wal(
            "dir-rebase-catchup",
            vec![CompactedSsTable::new(shard, 5)],
        ),
    ));
    data_actions.push(Action::AddIndexSegment(
        AddIndexSegment::try_new_unchecked(add_seg_parts).unwrap(),
    ));

    // Concurrent append adds an uncovered fragment ahead of commit.
    let mut racer = reserved.begin_experimental_transaction().await.unwrap();
    racer
        .append(vec![rte_batch(&[(99, Some("race"), Some(99))])])
        .await
        .unwrap();
    racer.commit().await.unwrap();

    let res_ver = reserved.version_id();
    let committed = CommitBuilder::new(Arc::new(reserved))
        .with_experimental_composite_operations(true)
        .execute(
            TransactionBuilder::new(
                res_ver,
                Operation::CompositeOperation(
                    lance_table::transaction::action::CompositeOperation::new(vec![UserStep::new(
                        "memwal_and_index",
                        data_actions,
                    )]),
                ),
            )
            .build(),
        )
        .await
        .unwrap();

    let after_details = committed.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(
        after_details.compacted_sstables,
        vec![CompactedSsTable::new(shard, 5)]
    );
    // Uncovered concurrent fragment caps index_catchup at read generation (1), never 5.
    assert_eq!(after_details.index_catchup.len(), 1);
    assert_eq!(after_details.index_catchup[0].index_name, "id_idx");
    assert_eq!(
        after_details.index_catchup[0].caught_up_generation_for_shard(&shard),
        Some(1)
    );

    let found = committed
        .scan()
        .filter("id = 2")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(found.num_rows(), 1);
    assert_eq!(
        found["id"]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        2
    );
}

#[tokio::test]
async fn test_mem_wal_empty_table_compaction_credits_index_catchup() {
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
    let shard = Uuid::from_u128(0xF1);
    let details = MemWalIndexDetails {
        dir_id: "dir-empty".to_string(),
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

    // Delete the only row so the final compacted table is empty (0 fragments), while
    // advancing compacted_sstables for this shard.
    let mut tx = base.begin_experimental_transaction().await.unwrap();
    assert_eq!(tx.delete("id = 1").await.unwrap(), 1);
    tx.mark_sstables_as_compacted("dir-empty", vec![CompactedSsTable::new(shard, 3)])
        .unwrap();
    let committed = tx.commit().await.unwrap();
    assert_eq!(committed.count_rows(None).await.unwrap(), 0);

    let after_details = committed.mem_wal_index_details().await.unwrap().unwrap();
    assert_eq!(
        after_details.compacted_sstables,
        vec![CompactedSsTable::new(shard, 3)]
    );
    assert_eq!(after_details.index_catchup.len(), 1);
    assert_eq!(after_details.index_catchup[0].index_name, "id_idx");
    assert_eq!(
        after_details.index_catchup[0].caught_up_generation_for_shard(&shard),
        Some(3)
    );
}

#[tokio::test]
async fn test_staged_commit_builder_with_skip_auto_cleanup() {
    use mock_instant::thread_local::MockClock;
    use std::time::Duration;

    let dir = TempStrDir::default();
    MockClock::set_system_time(Duration::from_secs(1));
    let v1 = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            auto_cleanup: Some(crate::dataset::AutoCleanupParams {
                interval: 1,
                older_than: chrono::TimeDelta::zero(),
            }),
            ..Default::default()
        })
        .execute(vec![rte_batch(&[(1, Some("a"), Some(1))])])
        .await
        .unwrap();

    MockClock::set_system_time(Duration::from_secs(2));
    let mut tx_skip1 = v1.begin_experimental_transaction().await.unwrap();
    tx_skip1
        .append(vec![rte_batch(&[(2, Some("b"), Some(2))])])
        .await
        .unwrap();
    let v2 = tx_skip1
        .commit_with()
        .with_skip_auto_cleanup(true)
        .execute()
        .await
        .unwrap();
    assert!(v2.checkout_version(1).await.is_ok());

    MockClock::set_system_time(Duration::from_secs(3));
    let mut tx_skip2 = v2.begin_experimental_transaction().await.unwrap();
    tx_skip2
        .append(vec![rte_batch(&[(3, Some("c"), Some(3))])])
        .await
        .unwrap();
    let v3 = tx_skip2
        .commit_with()
        .with_skip_auto_cleanup(true)
        .execute()
        .await
        .unwrap();
    assert!(v3.checkout_version(1).await.is_ok());
    assert!(v3.checkout_version(2).await.is_ok());

    MockClock::set_system_time(Duration::from_secs(4));
    let mut tx_default = v3.begin_experimental_transaction().await.unwrap();
    tx_default
        .append(vec![rte_batch(&[(4, Some("d"), Some(4))])])
        .await
        .unwrap();
    let v4 = tx_default.commit().await.unwrap();
    assert!(v4.checkout_version(1).await.is_err());
    assert!(v4.checkout_version(2).await.is_err());
    assert!(v4.checkout_version(3).await.is_ok());
}
