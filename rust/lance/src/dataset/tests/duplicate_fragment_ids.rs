// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::Error;
use lance_core::utils::tempfile::TempStrDir;
use lance_table::io::commit::write_manifest_file_to_path;
use rstest::rstest;

use crate::Dataset;
use crate::dataset::transaction::{Operation, RewriteGroup, Transaction};
use crate::dataset::write::{CommitBuilder, InsertBuilder, WriteMode, WriteParams};
use crate::dataset::{MergeInsertBuilder, UpdateBuilder, WhenMatched, WhenNotMatched};

fn make_batch(ids: Range<i32>) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "id",
        DataType::Int32,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from_iter_values(ids))]).unwrap()
}

fn make_batch_from_slice(ids: &[i32]) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "id",
        DataType::Int32,
        false,
    )]));
    RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from_iter_values(ids.iter().copied()))],
    )
    .unwrap()
}

/// Create a dataset whose latest manifest has `fragment_ids` (one 5-row fragment
/// per entry: `0..5`, `100..105`, `200..205`, ...), returning `(dataset, good_version)`
/// where `good_version` is the clean version immediately preceding the rewritten manifest.
async fn create_dataset_with_fragment_ids(dir: &str, fragment_ids: &[u64]) -> (Dataset, u64) {
    assert!(!fragment_ids.is_empty());
    let mut ds = InsertBuilder::new(dir)
        .execute(vec![make_batch(0..5)])
        .await
        .unwrap();
    for idx in 1..fragment_ids.len() {
        let start = (idx as i32) * 100;
        ds = InsertBuilder::new(Arc::new(ds))
            .with_params(&WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            })
            .execute(vec![make_batch(start..(start + 5))])
            .await
            .unwrap();
    }
    let good_version = ds.manifest.version;
    assert_eq!(ds.manifest.fragments.len(), fragment_ids.len());

    let mut rewritten_manifest = (*ds.manifest).clone();
    rewritten_manifest.version += 1;
    let frags = Arc::make_mut(&mut rewritten_manifest.fragments);
    for (frag, &id) in frags.iter_mut().zip(fragment_ids) {
        frag.id = id;
    }
    rewritten_manifest.max_fragment_id = fragment_ids.iter().copied().max().map(|id| id as u32);

    ds.commit_handler()
        .commit(
            &mut rewritten_manifest,
            None,
            &ds.table_state.base,
            &ds.table_state.storage,
            write_manifest_file_to_path,
            ds.manifest_location().naming_scheme,
            None,
        )
        .await
        .unwrap();

    (Dataset::open(dir).await.unwrap(), good_version)
}

async fn read_sorted_ids(dataset: &Dataset) -> Vec<i32> {
    let batch = dataset.scan().try_into_batch().await.unwrap();
    let mut ids = batch["id"].as_primitive::<Int32Type>().values().to_vec();
    ids.sort();
    ids
}

async fn assert_dataset_unchanged(dir: &str, expected_version: u64, expected_ids: &[i32]) {
    let reopened = Dataset::open(dir).await.unwrap();
    assert_eq!(reopened.manifest.version, expected_version);
    assert_eq!(read_sorted_ids(&reopened).await, expected_ids);
}

fn assert_duplicate_parent_error(err: Error, duplicate_id: u64) {
    assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(
        msg.contains(&format!(
            "already contains two fragments with id {duplicate_id}"
        )) && msg.contains("before 11.0.0")
            && msg.contains("overwrite the dataset or restore an older version"),
        "unexpected error: {msg}"
    );
}

#[rstest]
#[case::pair(&[0, 0])]
#[case::leading_dup(&[0, 0, 1])]
#[case::unsorted_dup(&[0, 1, 0])]
#[tokio::test]
async fn test_commits_refuse_duplicate_fragment_ids_without_data_loss(
    #[case] fragment_ids: &[u64],
) {
    let dir = TempStrDir::default();
    let (ds, _good_version) = create_dataset_with_fragment_ids(dir.as_str(), fragment_ids).await;
    let before_version = ds.manifest.version;
    let expected_ids = read_sorted_ids(&ds).await;
    assert_eq!(expected_ids.len(), fragment_ids.len() * 5);

    // Predicate delete (repro: `delete("id < 5")` on `[0, 0]` used to drop every row).
    let mut ds_delete = ds.clone();
    let err = ds_delete.delete("id < 5").await.unwrap_err();
    assert_duplicate_parent_error(err, 0);
    assert_dataset_unchanged(dir.as_str(), before_version, &expected_ids).await;

    // `delete("true")` is refused too.
    let mut ds_delete_all = ds.clone();
    let err = ds_delete_all.delete("true").await.unwrap_err();
    assert_duplicate_parent_error(err, 0);
    assert_dataset_unchanged(dir.as_str(), before_version, &expected_ids).await;

    // Update is refused.
    let err = UpdateBuilder::new(Arc::new(ds.clone()))
        .update_where("id < 5")
        .unwrap()
        .set("id", "id + 1000")
        .unwrap()
        .build()
        .unwrap()
        .execute()
        .await
        .unwrap_err();
    assert_duplicate_parent_error(err, 0);
    assert_dataset_unchanged(dir.as_str(), before_version, &expected_ids).await;

    // Merge insert is refused.
    let mut merge_builder =
        MergeInsertBuilder::try_new(Arc::new(ds.clone()), vec!["id".into()]).unwrap();
    merge_builder
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll);
    let err = merge_builder
        .try_build()
        .unwrap()
        .execute_batches(vec![make_batch_from_slice(&[0, 999])])
        .await
        .unwrap_err();
    assert_duplicate_parent_error(err, 0);
    assert_dataset_unchanged(dir.as_str(), before_version, &expected_ids).await;

    // Append is refused.
    let err = InsertBuilder::new(Arc::new(ds.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![make_batch(500..505)])
        .await
        .unwrap_err();
    assert_duplicate_parent_error(err, 0);
    assert_dataset_unchanged(dir.as_str(), before_version, &expected_ids).await;

    // Hand-built Rewrite (replacing one fragment so `old_fragments` itself has
    // unique ids and reaches `seal_manifest_after_migration`) is refused.
    let uncommitted = InsertBuilder::new(Arc::new(ds.clone()))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute_uncommitted(vec![make_batch(0..5)])
        .await
        .unwrap();
    let Operation::Append {
        fragments: new_fragments,
    } = uncommitted.operation
    else {
        panic!("expected uncommitted append fragments");
    };
    let rewrite_tx = Transaction::new(
        ds.manifest.version,
        Operation::Rewrite {
            groups: vec![RewriteGroup {
                old_fragments: vec![ds.manifest.fragments[0].clone()],
                new_fragments,
            }],
            rewritten_indices: vec![],
            frag_reuse_index: None,
        },
        None,
    );
    let err = CommitBuilder::new(Arc::new(ds))
        .execute(rewrite_tx)
        .await
        .unwrap_err();
    assert_duplicate_parent_error(err, 0);
    assert_dataset_unchanged(dir.as_str(), before_version, &expected_ids).await;
}

#[rstest]
#[case::pair(&[0, 0])]
#[case::leading_dup(&[0, 0, 1])]
#[case::unsorted_dup(&[0, 1, 0])]
#[tokio::test]
async fn test_overwrite_and_restore_repair_duplicate_fragment_ids(#[case] fragment_ids: &[u64]) {
    // Overwrite succeeds and repairs the table.
    let overwrite_dir = TempStrDir::default();
    let (ds, _good_version) =
        create_dataset_with_fragment_ids(overwrite_dir.as_str(), fragment_ids).await;
    let overwritten = InsertBuilder::new(Arc::new(ds))
        .with_params(&WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        })
        .execute(vec![make_batch(900..903)])
        .await
        .unwrap();
    let reopened = Dataset::open(overwrite_dir.as_str()).await.unwrap();
    assert_eq!(reopened.manifest.version, overwritten.manifest.version);
    assert_eq!(read_sorted_ids(&reopened).await, vec![900, 901, 902]);
    let unique_ids: HashSet<u64> = reopened.manifest.fragments.iter().map(|f| f.id).collect();
    assert_eq!(unique_ids.len(), reopened.manifest.fragments.len());

    // Restore succeeds and repairs the table.
    let restore_dir = TempStrDir::default();
    let (ds, good_version) =
        create_dataset_with_fragment_ids(restore_dir.as_str(), fragment_ids).await;
    let expected_ids = read_sorted_ids(&ds).await;
    let mut checked_out = ds.checkout_version(good_version).await.unwrap();
    checked_out.restore().await.unwrap();

    let mut reopened = Dataset::open(restore_dir.as_str()).await.unwrap();
    assert_eq!(read_sorted_ids(&reopened).await, expected_ids);
    let unique_ids: HashSet<u64> = reopened.manifest.fragments.iter().map(|f| f.id).collect();
    assert_eq!(unique_ids.len(), reopened.manifest.fragments.len());
    // Subsequent mutations succeed once restored.
    reopened.delete("id < 5").await.unwrap();
    let after_delete = Dataset::open(restore_dir.as_str()).await.unwrap();
    let remaining: Vec<i32> = expected_ids.into_iter().filter(|&id| id >= 5).collect();
    assert_eq!(read_sorted_ids(&after_delete).await, remaining);
}

#[tokio::test]
async fn test_unsorted_unique_fragment_ids_still_commit() {
    let dir = TempStrDir::default();
    let (ds, _good_version) = create_dataset_with_fragment_ids(dir.as_str(), &[2, 0, 1]).await;

    let mut appended = InsertBuilder::new(Arc::new(ds))
        .with_params(&WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        })
        .execute(vec![make_batch(300..305)])
        .await
        .unwrap();
    appended.delete("id < 5").await.unwrap();

    let reopened = Dataset::open(dir.as_str()).await.unwrap();
    let expected: Vec<i32> = (100..105).chain(200..205).chain(300..305).collect();
    assert_eq!(read_sorted_ids(&reopened).await, expected);
}
