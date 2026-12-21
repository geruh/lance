// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Public-API regression probes. Each flat control uses the same branch and data.

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, record_batch};
use arrow_schema::{DataType, Field, Schema};
use futures::stream;
use lance::dataset::fragment::FileFragment;
use lance::dataset::transaction::{DataReplacementGroup, Operation};
use lance::dataset::{CommitBuilder, WriteDestination, WriteParams};
use lance::{Dataset, Error, Result};
use lance_table::io::manifest_lsm::LsmConfig;
use lance_table::transaction::Transaction;
use lance_table_runtime::commit::{CommitArtifacts, CommitDecision, PreparedCommit};
use rstest::rstest;
use tempfile::{TempDir, tempdir};

fn config() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: 4,
        sst_leaves: 2,
        ..LsmConfig::default()
    }
}

fn base() -> RecordBatch {
    let batch = record_batch!(
        ("id", Int32, [0, 1, 2, 3]),
        ("emb", Int32, [10, 11, 12, 13])
    )
    .unwrap();
    let fields = ["id", "emb"].map(|name| Field::new(name, DataType::Int32, false));
    RecordBatch::try_new(
        Arc::new(Schema::new(fields.to_vec())),
        batch.columns().to_vec(),
    )
    .unwrap()
}

async fn fixture(lsm: bool) -> (TempDir, Dataset) {
    let dir = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let batch = base();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(
            [Ok(batch.slice(0, 2)), Ok(batch.slice(2, 2))],
            batch.schema(),
        ),
        uri,
        Some(WriteParams {
            max_rows_per_file: 2,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    if lsm {
        ds.upgrade_manifest_to_lsm(Some(config())).await.unwrap();
    }
    let ds = Dataset::open(uri).await.unwrap();
    assert_eq!(ds.is_manifest_lsm(), lsm);
    assert_eq!(ds.resolve_fragments().await.unwrap().len(), 2);
    assert_eq!(ds.count_rows(None).await.unwrap(), 4);
    (dir, ds)
}

async fn commit(ds: &Dataset, op: Operation) -> Result<Dataset> {
    Dataset::commit(
        WriteDestination::Dataset(Arc::new(ds.clone())),
        op,
        Some(ds.version_id()),
        None,
        None,
        Arc::new(Default::default()),
        false,
    )
    .await
}

async fn stage(ds: &Dataset, field: &str, values: Vec<i32>) -> Result<DataReplacementGroup> {
    let schema = ds.schema().project(&[field])?;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::from(&schema)),
        vec![Arc::new(Int32Array::from(values))],
    )?;
    let first = if ds.is_manifest_lsm() {
        ds.lsm_reader()
            .lookup_fragment(ds.manifest(), 0)
            .await?
            .unwrap()
    } else {
        ds.manifest().fragment_by_id(0).unwrap().clone()
    };
    FileFragment::new(Arc::new(ds.clone()), first)
        .write_columns(stream::iter([Ok(batch)]), &schema)
        .await
}

fn replace(group: DataReplacementGroup) -> Operation {
    Operation::DataReplacement {
        replacements: vec![group],
        data_change: true,
    }
}

fn values(batch: &RecordBatch, field: &str) -> Vec<Option<i32>> {
    batch[field]
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .iter()
        .collect()
}

async fn expect_values(ds: &Dataset, ids: [i32; 4], emb: [i32; 4]) -> Result<()> {
    let actual = ds.scan().project(&["id", "emb"])?.try_into_batch().await?;
    assert_eq!(values(&actual, "id"), ids.map(Some));
    assert_eq!(values(&actual, "emb"), emb.map(Some));
    Ok(())
}

#[rstest]
#[case::flat(false)]
#[case::lsm(true)]
#[tokio::test]
async fn ordinary_replacement_has_no_source_dependency(#[case] lsm: bool) -> Result<()> {
    let (_dir, old) = fixture(lsm).await;
    let staged = stage(&old, "emb", vec![30, 31]).await?;
    let winner = commit(&old, replace(stage(&old, "id", vec![100, 101]).await?)).await?;
    let result = commit(&old, replace(staged)).await?;
    assert_eq!(result.version_id(), winner.version_id() + 1);
    expect_values(&winner, [100, 101, 2, 3], [10, 11, 12, 13]).await?;
    expect_values(
        &Dataset::open(old.uri()).await?,
        [100, 101, 2, 3],
        [30, 31, 12, 13],
    )
    .await?;
    expect_values(&old, [0, 1, 2, 3], [10, 11, 12, 13]).await
}

#[rstest]
#[case::flat(false)]
#[case::lsm(true)]
#[tokio::test]
async fn pinned_source_recomputes(#[case] lsm: bool) -> Result<()> {
    let (_dir, base) = fixture(lsm).await;
    let original = base.version_id();
    let published = CommitBuilder::new(Arc::new(base.clone()))
        .with_max_retries(2)
        .execute_with_decision(move |current| async move {
            let version = current.version_id();
            let batch = current.scan().project(&["id"])?.try_into_batch().await?;
            let source = values(&batch, "id");
            let derived = source[..2].iter().map(|v| v.unwrap() + 30).collect();
            let output = stage(&current, "emb", derived).await?;
            if version == original {
                // The first staged output now has a stale source but a live target.
                let changed = stage(&current, "id", vec![100, 101]).await?;
                commit(&current, replace(changed)).await?;
            }
            let artifacts = CommitArtifacts::new().with_data_files(vec![output.1.clone()]);
            let tx = Transaction::new_from_version(version, replace(output));
            Ok(CommitDecision::PinnedToReadVersion(
                PreparedCommit::new(tx).with_artifacts(artifacts),
            ))
        })
        .await?;
    assert_eq!(published.version_id(), original + 2);
    let fresh = Dataset::open(base.uri()).await?;

    expect_values(&fresh, [100, 101, 2, 3], [130, 131, 12, 13]).await?;
    expect_values(&base, [0, 1, 2, 3], [10, 11, 12, 13]).await
}

// A producer with row identity can check alignment before dropping those IDs.
// This fixture uses an undeleted, dense fragment so every physical slot is present.
async fn produce(ds: &Dataset, pairs: &[(i32, i32)]) -> Result<Dataset> {
    let input = ds.scan().project(&["id"])?.try_into_batch().await?;
    let ids = values(&input, "id");
    if pairs.len() != 2 || !pairs.iter().map(|p| Some(p.0)).eq(ids[..2].iter().copied()) {
        return Err(Error::invalid_input("Producer changed physical row order"));
    }
    let file = stage(ds, "emb", pairs.iter().map(|p| p.1).collect()).await?;
    commit(ds, replace(file)).await
}

#[rstest]
#[case::flat(false)]
#[case::lsm(true)]
#[tokio::test]
async fn reject_same_length_permutation_at_producer(#[case] lsm: bool) -> Result<()> {
    let (_dir, ds) = fixture(lsm).await;
    let err = produce(&ds, &[(1, 31), (0, 30)]).await.unwrap_err();
    assert!(
        matches!(err, Error::InvalidInput { .. }) && err.to_string().contains("physical row order"),
        "{err}"
    );
    let original = Dataset::open(ds.uri()).await?;
    assert_eq!(original.version_id(), ds.version_id());
    expect_values(&original, [0, 1, 2, 3], [10, 11, 12, 13]).await?;
    let valid = produce(&ds, &[(0, 30), (1, 31)]).await?;
    expect_values(&valid, [0, 1, 2, 3], [30, 31, 12, 13]).await?;
    // The low-level writer only sees a two-slot file. Demonstrate the
    // consequence of discarding the identity check in a disposable table.
    let swapped = stage(&valid, "emb", vec![31, 30]).await?;
    commit(&valid, replace(swapped)).await?;
    expect_values(
        &Dataset::open(ds.uri()).await?,
        [0, 1, 2, 3],
        [31, 30, 12, 13],
    )
    .await
}
