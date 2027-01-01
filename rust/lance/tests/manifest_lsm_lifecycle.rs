// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end lifecycle and failure-mode tests for Manifest LSM:
//! 1. upgrade (including legacy row-count migration)
//! 2. restore (LSM-from-LSM and flat-from-LSM)
//! 3. overwrite (replacing schema, data, and dropping old indexes)
//! 4. shallow clone from `file://` URI with external metadata
//! 5. branch from `file://` URI with external metadata
//! 6. cleanup during a concurrent write and compaction
//! 7. lost publish acknowledgement recovery
//! 8. missing `_meta` file failing closed on read, `serialize_partial_state`, and write

use std::collections::BTreeSet;
use std::path::Path as FsPath;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use chrono::TimeDelta;
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::{CleanupPolicyBuilder, cleanup_old_versions};
use lance::dataset::fragment::FileFragment;
use lance::dataset::scanner::FragmentSlice;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance::{Dataset, Result};
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_io::storage::{
    BackendWrapper, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, Path, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, Result as OSResult, Storage, StorageBackend, StorageParams,
};
use lance_table::format::{
    IndexMetadata, LsmDomain, LsmSuperblockLocation, Manifest, Transaction as TableTransaction,
};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use tokio::sync::Notify;

fn id_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
}

fn make_batch(start: i32, count: usize) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count as i32).collect();
    RecordBatch::try_new(id_schema(), vec![Arc::new(Int32Array::from(ids))]).unwrap()
}

fn external_lsm_config() -> LsmConfig {
    LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }
}

fn full_drain_config() -> LsmConfig {
    LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..external_lsm_config()
    }
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .unwrap()
}

async fn collect_sorted_ids(ds: &Dataset) -> Vec<i32> {
    let batches: Vec<RecordBatch> = ds
        .scan()
        .project(&["id"])
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut ids: Vec<i32> = batches
        .iter()
        .flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().iter())
        .copied()
        .collect();
    ids.sort_unstable();
    ids
}

fn copy_dir_recursive(src: &FsPath, dst: &FsPath) {
    std::fs::create_dir_all(dst).unwrap();
    for entry in std::fs::read_dir(src).unwrap() {
        let entry = entry.unwrap();
        let ty = entry.file_type().unwrap();
        let target = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_recursive(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

// 1. Upgrade: standard flat-to-LSM upgrade (external superblock + idempotent re-upgrade)
//    plus legacy v0.7.5/v0.8.0 row-count preservation.
#[tokio::test]
async fn upgrade_flat_to_lsm_preserves_data_and_legacy_counts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(
            vec![Ok(make_batch(0, 4)), Ok(make_batch(4, 4))],
            id_schema(),
        ),
        uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await?;
    assert!(!ds.is_manifest_lsm());

    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    assert!(ds.is_manifest_lsm());
    assert_eq!(ds.version_id(), 2);
    assert!(matches!(
        ds.manifest().manifest_lsm.as_ref().unwrap().superblock,
        LsmSuperblockLocation::External(_)
    ));

    // Re-upgrading an already-LSM table is an idempotent no-op.
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    assert_eq!(ds.version_id(), 2);

    let cold = open_cold(uri).await;
    assert!(cold.is_manifest_lsm());
    assert_eq!(collect_sorted_ids(&cold).await, (0..8).collect::<Vec<_>>());

    // Legacy v0.7.5 (missing counts) and v0.8.0 (incorrect counts) preserve exact live/deleted counts.
    let repo_root = FsPath::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap();
    for (fixture, live) in [
        ("v0.7.5/with_deletions", 90usize),
        ("v0.8.0/migrated_from_v0.7.5", 92usize),
    ] {
        let tmp = tempfile::tempdir()?;
        copy_dir_recursive(&repo_root.join("test_data").join(fixture), tmp.path());
        let legacy_uri = tmp.path().to_str().unwrap();
        let mut legacy = Dataset::open(legacy_uri).await?;
        let before = legacy.scan().try_into_batch().await?;
        assert_eq!(before.num_rows(), live);

        legacy.upgrade_manifest_to_lsm(None).await?;
        let upgraded = open_cold(legacy_uri).await;
        assert!(upgraded.is_manifest_lsm());
        assert_eq!(upgraded.count_rows(None).await?, live);
        assert_eq!(upgraded.count_deleted_rows().await?, 10);
        assert_eq!(upgraded.scan().try_into_batch().await?, before);
    }
    Ok(())
}

// 2. Restore: LSM-from-LSM restore and flat-from-LSM restore preserve history and flags.
#[tokio::test]
async fn restore_lsm_snapshot_preserves_history_and_flags() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, 4))], id_schema()),
        uri,
        None,
    )
    .await?; // v1 (flat)
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?; // v2 (LSM)
    ds.append(
        RecordBatchIterator::new(vec![Ok(make_batch(4, 4))], id_schema()),
        None,
    )
    .await?; // v3 (LSM)
    ds.delete("id IN (1, 5)").await?; // v4 (LSM)
    assert_eq!(collect_sorted_ids(&ds).await, vec![0, 2, 3, 4, 6, 7]);

    // Restore LSM v2 over LSM v4 -> v5 stays LSM and v4 remains readable in history.
    let mut snap_v2 = ds.checkout_version(2).await?;
    snap_v2.restore().await?;
    let v5 = open_cold(uri).await;
    assert_eq!(v5.version_id(), 5);
    assert!(v5.is_manifest_lsm());
    assert_eq!(collect_sorted_ids(&v5).await, vec![0, 1, 2, 3]);
    let hist_v4 = v5.checkout_version(4).await?;
    assert_eq!(collect_sorted_ids(&hist_v4).await, vec![0, 2, 3, 4, 6, 7]);

    // Restore pre-cutover flat v1 over LSM v5 -> v6 stays LSM with v1's logical data,
    // while historical v1 remains flat in history.
    let mut snap_v1 = v5.checkout_version(1).await?;
    assert!(!snap_v1.is_manifest_lsm());
    snap_v1.restore().await?;
    let v6 = open_cold(uri).await;
    assert_eq!(v6.version_id(), 6);
    assert!(v6.is_manifest_lsm());
    assert_eq!(collect_sorted_ids(&v6).await, vec![0, 1, 2, 3]);
    assert!(!v6.checkout_version(1).await?.is_manifest_lsm());
    Ok(())
}

// 3. Overwrite: replaces schema, data, and drops prior indexes while staying LSM.
#[tokio::test]
async fn overwrite_lsm_replaces_schema_data_and_drops_old_indexes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, 6))], id_schema()),
        uri,
        None,
    )
    .await?;
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        false,
    )
    .await?;
    let indexed_ver = ds.version_id();
    assert_eq!(ds.load_indices().await?.len(), 1);

    let new_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let replacement = RecordBatch::try_new(
        Arc::clone(&new_schema),
        vec![
            Arc::new(Int32Array::from(vec![100, 200])),
            Arc::new(StringArray::from(vec!["alpha", "beta"])),
        ],
    )?;
    let overwritten = Dataset::write(
        RecordBatchIterator::new(vec![Ok(replacement.clone())], new_schema),
        uri,
        Some(WriteParams {
            mode: WriteMode::Overwrite,
            ..Default::default()
        }),
    )
    .await?;
    assert!(overwritten.is_manifest_lsm());

    let cold = open_cold(uri).await;
    assert!(cold.is_manifest_lsm());
    assert!(cold.load_indices().await?.is_empty());
    assert_eq!(cold.scan().try_into_batch().await?, replacement);

    // Pre-overwrite version and its index remain readable.
    let prior = cold.checkout_version(indexed_ver).await?;
    assert_eq!(prior.load_indices().await?.len(), 1);
    assert_eq!(collect_sorted_ids(&prior).await, (0..6).collect::<Vec<_>>());
    Ok(())
}

// 4. Shallow clone from a `file://` URI with external metadata: reopen cold, scan, append.
#[tokio::test]
async fn shallow_clone_from_file_uri_with_external_metadata_reopen_scan_append() -> Result<()> {
    let src_dir = tempfile::tempdir()?;
    let file_uri = url::Url::from_directory_path(src_dir.path())
        .unwrap()
        .to_string();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(
            vec![
                Ok(make_batch(0, 4)),
                Ok(make_batch(4, 4)),
                Ok(make_batch(8, 4)),
            ],
            id_schema(),
        ),
        &file_uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await?;
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    assert!(matches!(
        ds.manifest().manifest_lsm.as_ref().unwrap().superblock,
        LsmSuperblockLocation::External(_)
    ));

    let clone_dir = tempfile::tempdir()?;
    let clone_uri = clone_dir.path().to_str().unwrap();
    let _created = ds.shallow_clone(clone_uri, ds.version_id(), None).await?;

    let mut cloned = open_cold(clone_uri).await;
    assert!(cloned.is_manifest_lsm());
    assert_eq!(
        collect_sorted_ids(&cloned).await,
        (0..12).collect::<Vec<_>>()
    );
    cloned
        .append(
            RecordBatchIterator::new(vec![Ok(make_batch(100, 4))], id_schema()),
            None,
        )
        .await?;

    let cloned_cold = open_cold(clone_uri).await;
    assert!(cloned_cold.is_manifest_lsm());
    let mut expected: Vec<i32> = (0..12).collect();
    expected.extend(100..104);
    assert_eq!(collect_sorted_ids(&cloned_cold).await, expected);
    Ok(())
}

// 5. Branch from a `file://` URI with external metadata: reopen cold, scan, append.
#[tokio::test]
async fn branch_from_file_uri_with_external_metadata_reopen_scan_append() -> Result<()> {
    let src_dir = tempfile::tempdir()?;
    let file_uri = url::Url::from_directory_path(src_dir.path())
        .unwrap()
        .to_string();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(
            vec![
                Ok(make_batch(0, 4)),
                Ok(make_batch(4, 4)),
                Ok(make_batch(8, 4)),
            ],
            id_schema(),
        ),
        &file_uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await?;
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    assert!(matches!(
        ds.manifest().manifest_lsm.as_ref().unwrap().superblock,
        LsmSuperblockLocation::External(_)
    ));

    let _created = ds
        .create_branch("file_branch", ds.version_id(), None)
        .await?;

    let mut branch = DatasetBuilder::from_uri(&file_uri)
        .with_branch("file_branch", None)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?;
    assert!(branch.is_manifest_lsm());
    assert_eq!(
        collect_sorted_ids(&branch).await,
        (0..12).collect::<Vec<_>>()
    );
    branch
        .append(
            RecordBatchIterator::new(vec![Ok(make_batch(12, 4))], id_schema()),
            None,
        )
        .await?;

    let branch_cold = DatasetBuilder::from_uri(&file_uri)
        .with_branch("file_branch", None)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?;
    assert!(branch_cold.is_manifest_lsm());
    assert_eq!(
        collect_sorted_ids(&branch_cold).await,
        (0..16).collect::<Vec<_>>()
    );
    Ok(())
}

#[derive(Debug, Default)]
struct PauseListState {
    pause_prefix: Mutex<Option<String>>,
    did_pause: AtomicBool,
    paused: Notify,
    resume: Notify,
    deletes: Mutex<Vec<String>>,
}

#[derive(Debug)]
struct PauseListBackend {
    inner: Arc<dyn StorageBackend>,
    state: Arc<PauseListState>,
}

impl std::fmt::Display for PauseListBackend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "PauseListBackend({})", self.inner)
    }
}

#[async_trait::async_trait]
impl StorageBackend for PauseListBackend {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> OSResult<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> OSResult<Vec<bytes::Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OSResult<Path>>,
    ) -> BoxStream<'static, OSResult<Path>> {
        let state = Arc::clone(&self.state);
        let tracked = locations.map(move |item| {
            if let Ok(ref p) = item {
                state.deletes.lock().unwrap().push(p.to_string());
            }
            item
        });
        self.inner.delete_stream(Box::pin(tracked))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, OSResult<ObjectMeta>> {
        let should_pause = prefix
            .zip(self.state.pause_prefix.lock().unwrap().clone())
            .is_some_and(|(p, sub)| p.as_ref().contains(sub.as_str()));
        if should_pause && !self.state.did_pause.swap(true, Ordering::SeqCst) {
            let state = Arc::clone(&self.state);
            let inner_stream = self.inner.list(prefix);
            return stream::once(async move {
                state.paused.notify_one();
                state.resume.notified().await;
                inner_stream
            })
            .flatten()
            .boxed();
        }
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> OSResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> OSResult<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> OSResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> OSResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

#[derive(Debug)]
struct PauseListWrapper(Arc<PauseListState>);

impl BackendWrapper for PauseListWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn StorageBackend>,
    ) -> Arc<dyn StorageBackend> {
        Arc::new(PauseListBackend {
            inner: original,
            state: Arc::clone(&self.0),
        })
    }
}

// 6. Cleanup during a concurrent write + compaction preserves published `_meta/` and fails closed
//    if a tagged snapshot's SST is missing.
#[tokio::test]
async fn cleanup_during_concurrent_write_preserves_published_meta() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let state = Arc::new(PauseListState::default());
    let params = StorageParams {
        backend_wrappers: vec![Arc::new(PauseListWrapper(Arc::clone(&state)))],
        ..Default::default()
    };

    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, 12))], id_schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            store_params: Some(params.clone()),
            ..Default::default()
        }),
    )
    .await?;
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    let keep_tag_ver = ds.version_id();
    ds.tags().create("pinned", keep_tag_ver).await?;
    let pinned_batch = ds.scan().try_into_batch().await?;

    ds.append(
        RecordBatchIterator::new(vec![Ok(make_batch(12, 4))], id_schema()),
        None,
    )
    .await?;

    // Pause GC right when it begins listing `_meta/`.
    let gc_ds = DatasetBuilder::from_uri(uri)
        .with_store_params(params)
        .load()
        .await?;
    *state.pause_prefix.lock().unwrap() = Some("_meta".to_string());
    let mut gc_task = tokio::spawn(async move {
        cleanup_old_versions(
            &gc_ds,
            CleanupPolicyBuilder::default()
                .before_timestamp(chrono::Utc::now() + TimeDelta::seconds(0))
                .error_if_tagged_old_versions(false)
                .delete_unverified(false)
                .build(),
        )
        .await
    });

    tokio::select! {
        () = state.paused.notified() => {}
        early = &mut gc_task => panic!("GC task exited before pausing at _meta: {early:?}"),
    }

    // While GC is mid-flight, publish an append, a delete, and a FullDrain compaction.
    let mut writer = Dataset::open(uri).await?;
    writer
        .append(
            RecordBatchIterator::new(vec![Ok(make_batch(16, 4))], id_schema()),
            None,
        )
        .await?;
    writer.delete("id IN (3, 17)").await?;
    writer
        .compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
        .await?;
    let expected_head = writer.scan().try_into_batch().await?;
    let live_reach = writer
        .lsm_reader()
        .collect_reachable_files(writer.manifest())
        .await?;
    let live_meta: BTreeSet<String> = live_reach
        .meta_objects
        .into_iter()
        .map(|(_, p)| p)
        .collect();

    state.resume.notify_one();
    gc_task.await.unwrap()?;

    let deleted = state.deletes.lock().unwrap().clone();
    for del in &deleted {
        for live in &live_meta {
            assert!(
                !del.ends_with(live),
                "GC deleted live metadata object {live} (delete path: {del})"
            );
        }
    }

    let head = open_cold(uri).await;
    assert_eq!(head.scan().try_into_batch().await?, expected_head);
    let pinned = head.checkout_version("pinned").await?;
    assert_eq!(pinned.scan().try_into_batch().await?, pinned_batch);

    // Missing tagged SST must cause GC to fail closed without deleting live HEAD files.
    let head_reach = head
        .lsm_reader()
        .collect_reachable_files(head.manifest())
        .await?;
    let head_meta: Vec<String> = head_reach
        .meta_objects
        .into_iter()
        .map(|(_, p)| p)
        .collect();
    let pinned_reach = pinned
        .lsm_reader()
        .collect_reachable_files(pinned.manifest())
        .await?;
    let pinned_only_sst = pinned_reach
        .meta_objects
        .into_iter()
        .map(|(_, p)| p)
        .find(|p| p.ends_with(".sst") && !head_meta.contains(p))
        .expect("pinned snapshot must have at least one SST not in HEAD");
    let hidden = dir.path().join("hidden.sst");
    let target = dir.path().join(&pinned_only_sst);
    std::fs::rename(&target, &hidden)?;
    let gc_err = cleanup_old_versions(
        &head,
        CleanupPolicyBuilder::default()
            .before_timestamp(chrono::Utc::now())
            .error_if_tagged_old_versions(false)
            .delete_unverified(true)
            .build(),
    )
    .await;
    std::fs::rename(&hidden, &target)?;
    assert!(gc_err.is_err(), "GC must fail closed on missing tagged SST");
    assert_eq!(
        open_cold(uri).await.scan().try_into_batch().await?,
        expected_head
    );
    Ok(())
}

#[derive(Debug)]
struct LostAckCommitHandler {
    inner: Arc<dyn CommitHandler>,
    drop_next_ack: AtomicBool,
    attempts: AtomicUsize,
}

impl LostAckCommitHandler {
    fn new(inner: Arc<dyn CommitHandler>) -> Self {
        Self {
            inner,
            drop_next_ack: AtomicBool::new(true),
            attempts: AtomicUsize::new(0),
        }
    }
}

#[lance_derive::async_trait]
impl CommitHandler for LostAckCommitHandler {
    fn is_manifest_write_once(&self) -> bool {
        self.inner.is_manifest_write_once()
    }

    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    async fn resolve_version_location(
        &self,
        base_path: &Path,
        version: u64,
        object_store: &Storage,
    ) -> lance_core::Result<ManifestLocation> {
        self.inner
            .resolve_version_location(base_path, version, object_store)
            .await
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
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let loc = self
            .inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await?;
        if self.drop_next_ack.swap(false, Ordering::SeqCst) {
            return Err(CommitError::CommitConflict);
        }
        Ok(loc)
    }

    async fn commit_with_transaction_id(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<TableTransaction>,
        transaction_uuid: &str,
        read_version: u64,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        let loc = self
            .inner
            .commit_with_transaction_id(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
                transaction_uuid,
                read_version,
            )
            .await?;
        if self.drop_next_ack.swap(false, Ordering::SeqCst) {
            return Err(CommitError::CommitConflict);
        }
        Ok(loc)
    }
}

// 7. Lost publish acknowledgement recovers idempotently without duplicate commit (append & compaction).
#[tokio::test]
async fn lost_publish_ack_recovers_idempotently_without_duplicate_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, 8))], id_schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await?;
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;
    let base_ver = ds.version_id();

    let new_frag = FileFragment::create(
        uri,
        0,
        RecordBatchIterator::new(vec![Ok(make_batch(8, 4))], id_schema()),
        None,
    )
    .await?;
    let tx = Transaction::new(
        base_ver,
        Operation::Append {
            fragments: vec![new_frag],
        },
        None,
    );
    let lost_ack = Arc::new(LostAckCommitHandler::new(ds.commit_handler()));
    let committed = CommitBuilder::new(Arc::new(ds.clone()))
        .with_commit_handler(lost_ack.clone())
        .with_max_retries(3)
        .execute(tx)
        .await?;
    assert_eq!(committed.version_id(), base_ver + 1);
    assert_eq!(lost_ack.attempts.load(Ordering::SeqCst), 1);

    let compact_lost_ack = Arc::new(LostAckCommitHandler::new(ds.commit_handler()));
    let mut compactor = DatasetBuilder::from_uri(uri)
        .with_commit_handler(compact_lost_ack.clone())
        .load()
        .await?;
    assert!(
        compactor
            .compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
            .await?
    );
    assert_eq!(compactor.version_id(), base_ver + 2);
    assert_eq!(compact_lost_ack.attempts.load(Ordering::SeqCst), 1);

    let reopened = open_cold(uri).await;
    assert_eq!(reopened.version_id(), base_ver + 2);
    assert_eq!(
        collect_sorted_ids(&reopened).await,
        (0..12).collect::<Vec<_>>()
    );
    Ok(())
}

// 8. Missing `_meta` file fails closed on scan, fragment load, `serialize_partial_state`, and write.
#[tokio::test]
async fn missing_meta_file_fails_closed_on_read_and_write() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let uri = dir.path().to_str().unwrap();

    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_batch(0, 4))], id_schema()),
        uri,
        None,
    )
    .await?;
    ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await?;

    let mut cold = open_cold(uri).await;
    assert!(cold.is_manifest_lsm());
    std::fs::remove_dir_all(dir.path().join("_meta"))?;

    assert!(cold.scan().try_into_batch().await.is_err());
    assert!(cold.load_all_fragments().await.is_err());

    let err = cold
        .serialize_partial_state(&[FragmentSlice {
            fragment_id: 0,
            row_offset: 0,
            row_count: 1,
        }])
        .expect_err(
            "serialize_partial_state must return Err instead of panicking on missing _meta",
        );
    assert!(!err.to_string().is_empty());

    assert!(cold.delete("id = 0").await.is_err());
    Ok(())
}
