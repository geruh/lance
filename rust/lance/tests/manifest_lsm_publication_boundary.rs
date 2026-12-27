// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Flat-to-LSM upgrade and metadata compaction publish a manifest outside the
//! transaction pipeline. These tests pin the rules every publisher must obey:
//! refuse a parent that needs a writer feature this build lacks (before any
//! `_meta` object is written), and give the new version its own transaction
//! identity instead of the parent's.

use std::collections::HashMap;
use std::path::Path as FsPath;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::Operation;
use lance::dataset::{WriteMode, WriteParams};
use lance::{Dataset, Error};
use lance_io::storage::{Path, Storage};
use lance_table::feature_flags::FLAG_UNKNOWN;
use lance_table::format::{
    IndexMetadata, LsmDomain, Manifest, ManifestBuildConfig, Transaction as TableTransaction,
};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table_runtime::commit::{CommitHooks, write_manifest_file};
use rstest::rstest;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
}

fn batch(start: i32, rows: i32) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int32Array::from_iter_values(start..start + rows))],
    )
    .unwrap()
}

async fn append(ds: &mut Dataset, start: i32, properties: Option<(&str, &str)>) {
    let reader = RecordBatchIterator::new([Ok(batch(start, 1))], schema());
    ds.append(
        reader,
        Some(WriteParams {
            mode: WriteMode::Append,
            transaction_properties: properties
                .map(|(k, v)| Arc::new(HashMap::from([(k.to_string(), v.to_string())]))),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
}

async fn create(uri: &str) -> Dataset {
    let reader = RecordBatchIterator::new([Ok(batch(0, 2))], schema());
    Dataset::write(reader, uri, None).await.unwrap()
}

fn lsm_config(force_external: bool) -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: if force_external { 0 } else { 64 * 1024 },
        inline_l0_bytes: if force_external { 0 } else { 64 * 1024 },
        compaction_policy: CompactionPolicy::FullDrain,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
}

fn meta_objects(uri: &str) -> usize {
    fn walk(dir: &FsPath) -> usize {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return 0;
        };
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() { walk(&path) } else { 1 }
            })
            .sum()
    }
    walk(&FsPath::new(uri).join("_meta"))
}

/// Publish a successor version whose writer word carries a bit this build
/// does not know. Readers can still open it; writers must refuse it.
async fn publish_unsupported_successor(uri: &str) {
    let ds = Dataset::open(uri).await.unwrap();
    let mut manifest = ds.manifest().clone();
    manifest.version += 1;
    manifest.writer_feature_flags |= FLAG_UNKNOWN;
    manifest.transaction_file = None;
    let storage = ds.storage(None).await.unwrap();
    write_manifest_file(
        storage.as_ref(),
        ds.commit_handler().as_ref(),
        &ds.branch_location().path,
        &mut manifest,
        None,
        &ManifestBuildConfig::default().with_auto_set_feature_flags(false),
        ds.manifest_location().naming_scheme,
        None,
        false,
        CommitHooks::default(),
    )
    .await
    .unwrap();
}

/// Lets a competing writer publish an unsupported successor just before the
/// first manifest this handler is asked to commit, so that commit loses.
#[derive(Debug)]
struct InjectUnsupportedSuccessor {
    inner: Arc<dyn CommitHandler>,
    uri: String,
    injected: AtomicBool,
}

#[lance_derive::async_trait]
impl CommitHandler for InjectUnsupportedSuccessor {
    fn is_manifest_write_once(&self) -> bool {
        self.inner.is_manifest_write_once()
    }

    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<TableTransaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        if !self.injected.swap(true, Ordering::SeqCst) {
            publish_unsupported_successor(&self.uri).await;
        }
        self.inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
    }
}

async fn open_racing(uri: &str) -> Dataset {
    let plain = Dataset::open(uri).await.unwrap();
    DatasetBuilder::from_uri(uri)
        .with_commit_handler(Arc::new(InjectUnsupportedSuccessor {
            inner: plain.commit_handler(),
            uri: uri.to_string(),
            injected: AtomicBool::new(false),
        }))
        .load()
        .await
        .unwrap()
}

async fn lsm_table_with_l0(uri: &str, force_external: bool) -> Dataset {
    let mut ds = create(uri).await;
    ds.upgrade_manifest_to_lsm(Some(lsm_config(force_external)))
        .await
        .unwrap();
    for i in 1..4 {
        append(&mut ds, i * 10, None).await;
    }
    ds
}

fn assert_not_supported(result: lance::Result<impl std::fmt::Debug>) {
    let error = result.unwrap_err();
    assert!(
        matches!(error, Error::NotSupported { .. }),
        "expected NotSupported, got {error:?}"
    );
}

// ---- (a) writer feature validation -------------------------------------

#[rstest]
#[tokio::test]
async fn upgrade_refuses_unsupported_writer_feature_before_writing_meta(
    #[values(false, true)] force_external: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    create(uri).await;
    publish_unsupported_successor(uri).await;

    let mut ds = Dataset::open(uri).await.unwrap();
    let version = ds.version().version;
    assert_not_supported(
        ds.upgrade_manifest_to_lsm(Some(lsm_config(force_external)))
            .await,
    );

    assert_eq!(meta_objects(uri), 0, "upgrade wrote _meta before refusing");
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version().version, version);
    assert!(!reopened.manifest().is_lsm());
}

#[rstest]
#[tokio::test]
async fn compaction_refuses_unsupported_writer_feature_before_writing_meta(
    #[values(false, true)] force_external: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    lsm_table_with_l0(uri, force_external).await;
    publish_unsupported_successor(uri).await;

    let mut ds = Dataset::open(uri).await.unwrap();
    let version = ds.version().version;
    let before = meta_objects(uri);
    assert_not_supported(
        ds.compact_metadata(LsmDomain::Frag, Some(lsm_config(force_external)))
            .await,
    );

    assert_eq!(meta_objects(uri), before, "compaction wrote _meta");
    assert_eq!(Dataset::open(uri).await.unwrap().version().version, version);
}

#[tokio::test]
async fn upgrade_that_loses_to_an_unsupported_successor_publishes_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    create(uri).await;
    let mut ds = open_racing(uri).await;

    let before = ds.version().version;
    assert!(
        ds.upgrade_manifest_to_lsm(Some(lsm_config(true)))
            .await
            .is_err()
    );

    let head = Dataset::open(uri).await.unwrap();
    assert_eq!(head.version().version, before + 1, "only the competitor");
    assert!(!head.manifest().is_lsm());
}

#[rstest]
#[tokio::test]
async fn compaction_retry_refuses_a_refreshed_parent_with_an_unsupported_writer_feature(
    #[values(false, true)] force_external: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    lsm_table_with_l0(uri, force_external).await;
    let mut ds = open_racing(uri).await;

    let before = ds.version().version;
    assert_not_supported(
        ds.compact_metadata(LsmDomain::Frag, Some(lsm_config(force_external)))
            .await,
    );

    let head = Dataset::open(uri).await.unwrap();
    assert_eq!(
        head.version().version,
        before + 1,
        "compaction published on top of the unsupported successor"
    );
}

// ---- (b) transaction identity ------------------------------------------

#[rstest]
#[tokio::test]
async fn upgrade_does_not_inherit_the_previous_transaction(
    #[values(false, true)] force_external: bool,
) {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut ds = create(uri).await;
    append(&mut ds, 2, Some(("audit", "v2 append"))).await;
    let append_version = ds.version().version;
    let append_tx = ds
        .read_transaction_by_version(append_version)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(append_tx.operation, Operation::Append { .. }));

    ds.upgrade_manifest_to_lsm(Some(lsm_config(force_external)))
        .await
        .unwrap();
    let reopened = Dataset::open(uri).await.unwrap();
    assert_eq!(reopened.version().version, append_version + 1);
    assert!(reopened.manifest().is_lsm());
    assert_eq!(reopened.count_rows(None).await.unwrap(), 3);

    let upgrade_tx = reopened
        .read_transaction_by_version(append_version + 1)
        .await
        .unwrap()
        .expect("the upgrade version keeps its own transaction record");
    assert_ne!(upgrade_tx.uuid, append_tx.uuid);
    assert_eq!(upgrade_tx.read_version, append_version);
    assert!(!matches!(upgrade_tx.operation, Operation::Append { .. }));
    assert!(
        upgrade_tx.transaction_properties.is_none()
            || !upgrade_tx
                .transaction_properties
                .as_ref()
                .unwrap()
                .contains_key("audit")
    );
}

/// A writer that read the table before the upgrade must still be able to
/// rebase over it. Rebasing reads the transaction of every version it skips,
/// so a version with no record at all would fail that writer.
#[tokio::test]
async fn writer_from_before_the_upgrade_rebases_over_it() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let mut ds = create(uri).await;
    append(&mut ds, 2, None).await;
    let mut stale = Dataset::open(uri).await.unwrap();

    ds.upgrade_manifest_to_lsm(Some(lsm_config(true)))
        .await
        .unwrap();
    append(&mut stale, 10, None).await;

    let head = Dataset::open(uri).await.unwrap();
    assert!(head.manifest().is_lsm());
    assert_eq!(head.count_rows(None).await.unwrap(), 4);
}
