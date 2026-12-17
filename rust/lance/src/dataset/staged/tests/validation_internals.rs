// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::dataset::mem_wal::DatasetMemWalExt;
use crate::dataset::{CommitBuilder, WhenMatched, WhenNotMatched};
use crate::index::DatasetIndexExt;
use arrow_array::{Int32Array, LargeBinaryArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_arrow::BLOB_META_KEY;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_table::system_index::mem_wal::{
    CompactedSsTable, MemWalIndexDetails, new_mem_wal_index_meta,
};
use lance_table::transaction::action::{
    Action, AddFragment, AddFragmentParts, AddIndexSegment, Ref, ReserveFragmentIds,
    UpdateCompactedSsTables, UserStep,
};
use lance_table::transaction::{Operation, Transaction, TransactionBuilder};
use rstest::rstest;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

fn int_val_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
    ]))
}

fn int_val_batch(rows: &[(i32, &str)]) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|r| r.0));
    let vals = StringArray::from_iter_values(rows.iter().map(|r| r.1));
    RecordBatch::try_new(int_val_schema(), vec![Arc::new(ids), Arc::new(vals)]).unwrap()
}

#[tokio::test]
async fn test_validation_03_failed_steps_preserve_all_internal_transaction_fields() {
    let dir = TempStrDir::default();
    let blob_meta = HashMap::from([(BLOB_META_KEY.to_string(), "true".to_string())]);
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("blob", DataType::LargeBinary, true).with_metadata(blob_meta),
    ]));
    let batch = |id: i32, payload: &[u8]| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(vec![id])) as ArrayRef,
                Arc::new(LargeBinaryArray::from(vec![Some(payload)])) as ArrayRef,
            ],
        )
        .unwrap()
    };

    let dataset = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            data_storage_version: Some(LanceFileVersion::V2_1),
            ..Default::default()
        })
        .execute(vec![batch(0, b"v21")])
        .await
        .unwrap();

    let mut tx = dataset.begin_experimental_transaction().await.unwrap();
    // Step 1: append a V2_2 fragment that promotes legacy blob to blob v2.
    tx.append_with_params(
        vec![batch(1, b"v22")],
        &WriteParams {
            mode: WriteMode::Append,
            data_storage_version: Some(LanceFileVersion::V2_2),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Populate read_state.
    let snap_before = tx.staged_read_state().unwrap().read_ctx;
    let live_frags_before = tx.state.changes.local_fragment_ids();
    let steps_len_before = tx.state.changes.steps().len();
    let next_local_before = tx.state.changes.next_local_fragment_id();
    let artifacts_frags_before = tx.state.artifacts.data_fragments.len();
    let artifacts_files_before = tx.state.artifacts.data_files.len();
    let artifacts_dels_before = tx.state.artifacts.deletion_files.len();
    let built_before = tx.state.changes.built_manifest().unwrap();

    // Failure 1: invalid WriteParams on append_with_params.
    assert!(
        tx.append_with_params(
            vec![batch(2, b"bad")],
            &WriteParams {
                mode: WriteMode::Overwrite,
                ..Default::default()
            }
        )
        .await
        .is_err()
    );

    // Failure 2: corrupted fragment in stage_append.
    let mut written =
        write_staged_append_for_test(&tx, vec![batch(2, b"bad")], &append_params()).await;
    written.fragments[0].clustering_id = Some(42);
    assert!(tx.stage_append(written).await.is_err());

    // Failure 3: failing delete.
    assert!(tx.delete("missing_col = 1").await.is_err());

    // Failure 4: failing update.
    let bad_upd = tx
        .update()
        .unwrap()
        .update_where("id = 0")
        .unwrap()
        .set("missing_col", "1");
    if let Ok(builder) = bad_upd {
        assert!(builder.execute().await.is_err());
    }

    // Failure 5: failing merge_insert (WhenMatched::Fail).
    assert!(
        tx.merge_insert(["id"])
            .unwrap()
            .when_matched(WhenMatched::Fail)
            .when_not_matched(WhenNotMatched::InsertAll)
            .execute_batches(vec![batch(0, b"collide")])
            .await
            .is_err()
    );

    // Failure 6: failing mark_sstables_as_compacted.
    assert!(
        tx.mark_sstables_as_compacted("no-memwal", Vec::new())
            .is_err()
    );

    // Verify every single transaction-local state field remained unchanged.
    assert_eq!(tx.state.changes.local_fragment_ids(), live_frags_before);
    assert_eq!(tx.state.changes.steps().len(), steps_len_before);
    assert_eq!(tx.state.changes.next_local_fragment_id(), next_local_before);
    assert_eq!(
        tx.state.artifacts.data_fragments.len(),
        artifacts_frags_before
    );
    assert_eq!(tx.state.artifacts.data_files.len(), artifacts_files_before);
    assert_eq!(
        tx.state.artifacts.deletion_files.len(),
        artifacts_dels_before
    );
    assert!(Arc::ptr_eq(
        &tx.state.read_state.as_ref().unwrap().read_ctx,
        &snap_before
    ));
    assert_eq!(tx.state.changes.built_manifest().unwrap(), built_before);
}

#[rstest]
#[tokio::test]
async fn test_validation_13_14_index_segment_ref_local_uncontended(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let mut base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![int_val_batch(&[(1, "one")])])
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

    let mut tx = base.begin_experimental_transaction().await.unwrap();
    tx.append(vec![int_val_batch(&[(2, "two")])]).await.unwrap();
    let read_state = tx.staged_read_state().unwrap();
    let local_frag_id = u32::try_from(read_state.read_ctx.fragments()[1].id).unwrap();
    assert_eq!(local_frag_id, 1);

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

    let base_version = tx.base_version();
    let tx_id = tx.id().to_string();
    let Operation::CompositeOperation(mut composite) = tx
        .state
        .changes
        .into_transaction(tx_id, None, None)
        .unwrap()
        .operation
    else {
        unreachable!()
    };
    composite.steps.push(UserStep::new(
        "add_index_segment",
        vec![Action::AddIndexSegment(
            AddIndexSegment::try_new_unchecked(add_seg_parts).unwrap(),
        )],
    ));

    let committed = CommitBuilder::new(Arc::new(base))
        .with_experimental_composite_operations(true)
        .execute(
            TransactionBuilder::new(base_version, Operation::CompositeOperation(composite)).build(),
        )
        .await
        .unwrap();

    let segs = committed.load_indices().await.unwrap();
    assert_eq!(segs.len(), 2);
    for seg in segs.iter() {
        assert_eq!(seg.results_are_row_addrs(), stable_row_ids);
    }

    let found = committed
        .scan()
        .filter("id = 2")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(found.num_rows(), 1);
    assert_eq!(found["val"].as_string::<i32>().value(0), "two");
}

#[rstest]
#[tokio::test]
async fn test_validation_13_14_index_segment_ref_local_pins_base_version_and_conflicts_on_concurrent_append(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let mut base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![int_val_batch(&[(1, "one")])])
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

    let mut tx = base.begin_experimental_transaction().await.unwrap();
    tx.append(vec![int_val_batch(&[(2, "two")])]).await.unwrap();
    let read_state = tx.staged_read_state().unwrap();
    let local_frag_id = u32::try_from(read_state.read_ctx.fragments()[1].id).unwrap();
    assert_eq!(local_frag_id, 1);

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

    let mut step = tx.state.changes.step("add_index_segment");
    step.push_action(Action::AddIndexSegment(
        AddIndexSegment::try_new_unchecked(add_seg_parts).unwrap(),
    ))
    .unwrap();
    step.commit().unwrap();
    assert!(
        tx.state.changes.requires_original_version(),
        "AddIndexSegment covering Ref::Local must pin base_version"
    );

    // Concurrent append moves latest version forward so pinned tx must reject rather than
    // rebasing Ref::Local(0) from fragment_id=1->2 while physical index rows still point to 1.
    let mut racer = base.begin_experimental_transaction().await.unwrap();
    racer
        .append(vec![int_val_batch(&[(99, "racer")])])
        .await
        .unwrap();
    racer.commit().await.unwrap();

    let err = tx
        .commit_with()
        .with_max_retries(0)
        .execute()
        .await
        .expect_err("AddIndexSegment(Ref::Local) must conflict on concurrent commit instead of corrupting row addresses");
    assert!(
        err.to_string().contains("Conflict")
            || matches!(
                err,
                Error::CommitConflict { .. }
                    | Error::RetryableCommitConflict { .. }
                    | Error::IncompatibleTransaction { .. }
            ),
        "unexpected error: {err:?}"
    );
}

#[rstest]
#[tokio::test]
async fn test_validation_14_reserved_fragment_id_index_segment_survives_rebase(
    #[values(false, true)] stable_row_ids: bool,
) {
    let dir = TempStrDir::default();
    let mut base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        })
        .execute(vec![int_val_batch(&[(1, "one")])])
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

    // Reserve 1 fragment ID (fragment id=1) via ReserveFragmentIds before writing fragment+index.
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

    // Stage fragment at reserved_frag_id via Ref::Committed(1) and build index over it.
    let written = InsertBuilder::new(Arc::new(reserved.clone()))
        .with_params(&append_params())
        .write_uncommitted_fragments(vec![int_val_batch(&[(2, "two")])])
        .await
        .unwrap();
    let mut frag = written.fragments[0].clone();
    frag.id = u64::from(reserved_frag_id);
    // Build a temporary uncommitted FragmentReadContext holding the fragment at reserved_frag_id
    // so IndexSegmentBuilder bakes (reserved_frag_id << 32) | offset into the physical BTree file.
    let mut staged_manifest = reserved.manifest.as_ref().clone();
    Arc::make_mut(&mut staged_manifest.fragments).push(frag.clone());
    let read_ctx = Arc::new(FragmentReadContext::from_uncommitted(
        Arc::new(reserved.table_state.to_storage()),
        Arc::new(staged_manifest),
        reserved.table_state.file_reader_options.clone(),
        reserved.table_view().read_context().read_budget().cloned(),
    ));
    let catalog = IndexCatalog::InMemory(reserved.load_indices().await.unwrap());
    let built_segment = IndexSegmentBuilder::from_read_state(
        read_ctx,
        catalog,
        reserved.index_caches(),
        Some(reserved.commit_history()),
        &["id"],
        IndexType::BTree,
        &ScalarIndexParams::default(),
    )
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

    // Concurrent append lands and gets fragment id=2 (after the reserved id=1!).
    let mut racer = reserved.begin_experimental_transaction().await.unwrap();
    racer
        .append(vec![int_val_batch(&[(99, "racer")])])
        .await
        .unwrap();
    racer.commit().await.unwrap();

    let mut step = vec![Action::AddFragment(AddFragment::new_unchecked(
        AddFragmentParts {
            id: Ref::Committed(u64::from(reserved_frag_id)),
            physical_rows: frag.physical_rows.unwrap() as u64,
            row_id_meta: None,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            data_change: true,
        },
    ))];
    for file in frag.files {
        let field_ids = file
            .fields
            .iter()
            .copied()
            .map(lance_table::transaction::action::FieldRef::Committed)
            .collect();
        let stripped = lance_table::format::DataFile {
            fields: Arc::<[i32]>::from([]),
            base_id: None,
            ..file
        };
        step.push(Action::AddDataFile(
            lance_table::transaction::action::AddDataFile::try_new_unchecked(
                Ref::Committed(u64::from(reserved_frag_id)),
                stripped,
                field_ids,
                None,
                true,
            )
            .unwrap(),
        ));
    }
    step.push(Action::AddIndexSegment(
        AddIndexSegment::try_new_unchecked(add_seg_parts).unwrap(),
    ));

    let res_ver = reserved.version_id();
    let committed = CommitBuilder::new(Arc::new(reserved))
        .with_experimental_composite_operations(true)
        .execute(
            TransactionBuilder::new(
                res_ver,
                Operation::CompositeOperation(
                    lance_table::transaction::action::CompositeOperation::new(vec![UserStep::new(
                        "claim_and_index",
                        step,
                    )]),
                ),
            )
            .build(),
        )
        .await
        .unwrap();

    let found = committed
        .scan()
        .filter("id = 2")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(found.num_rows(), 1);
    assert_eq!(found["id"].as_primitive::<Int32Type>().value(0), 2);
    assert_eq!(found["val"].as_string::<i32>().value(0), "two");
}

#[tokio::test]
async fn test_validation_15_mem_wal_index_catchup_caps_at_read_when_concurrent_append_uncovered() {
    let dir = TempStrDir::default();
    let mut base = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        })
        .execute(vec![int_val_batch(&[(1, "a")])])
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

    // Reserve a permanent fragment ID first so both data file and BTree index segment survive
    // rebase when a concurrent uncovered append lands ahead of this transaction.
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
        .append(vec![int_val_batch(&[(2, "b")])])
        .await
        .unwrap();
    let staged_state = writer_tx.staged_read_state().unwrap();
    let mut frag = staged_state.read_ctx.fragments()[1].clone();
    frag.id = u64::from(reserved_frag_id);
    // Re-point a standalone segment built over the fragment assigned the reserved ID.
    let mut tx_for_seg = reserved.begin_experimental_transaction().await.unwrap();
    let mut step_data = tx_for_seg.state.changes.step("claim_reserved_tmp");
    step_data
        .push_action(Action::AddFragment(AddFragment::new_unchecked(
            AddFragmentParts {
                id: Ref::Committed(u64::from(reserved_frag_id)),
                physical_rows: frag.physical_rows.unwrap() as u64,
                row_id_meta: None,
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                data_change: true,
            },
        )))
        .unwrap();
    for file in &frag.files {
        let field_ids = file
            .fields
            .iter()
            .copied()
            .map(lance_table::transaction::action::FieldRef::Committed)
            .collect();
        let stripped = lance_table::format::DataFile {
            fields: Arc::<[i32]>::from([]),
            base_id: None,
            ..file.clone()
        };
        step_data
            .push_action(Action::AddDataFile(
                lance_table::transaction::action::AddDataFile::try_new_unchecked(
                    Ref::Committed(u64::from(reserved_frag_id)),
                    stripped,
                    field_ids,
                    None,
                    true,
                )
                .unwrap(),
            ))
            .unwrap();
    }
    step_data.commit().unwrap();
    let seg_state = tx_for_seg.staged_read_state().unwrap();
    let built_segment = IndexSegmentBuilder::from_read_state(
        seg_state.read_ctx,
        seg_state.catalog,
        seg_state.caches,
        seg_state.history,
        &["id"],
        IndexType::BTree,
        &ScalarIndexParams::default(),
    )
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

    let mut composite_steps = Vec::new();
    let mut data_actions = vec![Action::AddFragment(AddFragment::new_unchecked(
        AddFragmentParts {
            id: Ref::Committed(u64::from(reserved_frag_id)),
            physical_rows: frag.physical_rows.unwrap() as u64,
            row_id_meta: None,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            data_change: true,
        },
    ))];
    for file in frag.files {
        let field_ids = file
            .fields
            .iter()
            .copied()
            .map(lance_table::transaction::action::FieldRef::Committed)
            .collect();
        let stripped = lance_table::format::DataFile {
            fields: Arc::<[i32]>::from([]),
            base_id: None,
            ..file
        };
        data_actions.push(Action::AddDataFile(
            lance_table::transaction::action::AddDataFile::try_new_unchecked(
                Ref::Committed(u64::from(reserved_frag_id)),
                stripped,
                field_ids,
                None,
                true,
            )
            .unwrap(),
        ));
    }
    data_actions.push(Action::UpdateCompactedSsTables(
        UpdateCompactedSsTables::try_new_for_mem_wal(
            "dir-rebase-catchup",
            vec![CompactedSsTable::new(shard, 5)],
        ),
    ));
    data_actions.push(Action::AddIndexSegment(
        AddIndexSegment::try_new_unchecked(add_seg_parts).unwrap(),
    ));
    composite_steps.push(UserStep::new("memwal_and_index", data_actions));

    // Concurrent append adds an uncovered fragment before this transaction commits.
    let mut racer = reserved.begin_experimental_transaction().await.unwrap();
    racer
        .append(vec![int_val_batch(&[(99, "race")])])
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
                    lance_table::transaction::action::CompositeOperation::new(composite_steps),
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
    // Because the concurrent commit's fragment is NOT covered by id_idx, index_catchup must stay
    // capped at the read generation (1), never falsely advancing to 5.
    assert_eq!(after_details.index_catchup.len(), 1);
    assert_eq!(after_details.index_catchup[0].index_name, "id_idx");
    assert_eq!(
        after_details.index_catchup[0].caught_up_generation_for_shard(&shard),
        Some(1)
    );

    // Unlike Ref::Local, the reserved-ID BTree segment remains accurate after rebase.
    let found = committed
        .scan()
        .filter("id = 2")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(found.num_rows(), 1);
    assert_eq!(found["id"].as_primitive::<Int32Type>().value(0), 2);
    assert_eq!(found["val"].as_string::<i32>().value(0), "b");
}
