// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::commit::{
    CommitDecision, CommitLifecycleHook, ManifestPublication, PreparedCommit,
    TransactionReadSource, load_and_sort_new_transactions,
};
use crate::paths::TRANSACTIONS_DIR;
use crate::refs::branch_contents_path;
use crate::{InsertBuilder, WriteParams};
use arrow_array::record_batch;
use lance_io::storage::providers::memory::MemoryStoreProvider;
use lance_io::storage::{BackendWrapper, StorageParams, StorageProvider};
use lance_io::utils::testing::{ProxyBackend, ProxyBackendPolicy, TestStorageProvider};
use lance_table::feature_flags::MANAGED_BLOBS_META_KEY;
use lance_table::format::is_detached_version;
use lance_table::io::commit::VERSIONS_DIR;
use lance_table::io::manifest_lsm::LsmConfig;
use lance_table::transaction::DataReplacementGroup;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Mutex, mpsc};
use tokio::sync::oneshot;
use url::Url;

#[derive(Default)]
pub(super) struct PauseNewHistory {
    barrier: Mutex<Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>>,
    clock_reads: AtomicU32,
}

pub(super) fn fixed_clock() -> impl CommitLifecycleHook {
    PauseNewHistory::default()
}

impl PauseNewHistory {
    pub(super) fn new() -> (Arc<Self>, oneshot::Receiver<()>, mpsc::Sender<()>) {
        let (reached, wait_for_create) = oneshot::channel();
        let (resume, wait_for_resume) = mpsc::channel();
        (
            Arc::new(Self {
                barrier: Mutex::new(Some((reached, wait_for_resume))),
                ..Default::default()
            }),
            wait_for_create,
            resume,
        )
    }

    pub(super) fn pause(&self) {
        let barrier = self.barrier.lock().unwrap().take();
        if let Some((reached, resume)) = barrier {
            reached.send(()).unwrap();
            resume.recv_timeout(Duration::from_secs(15)).unwrap();
        }
    }
}

#[lance_derive::async_trait]
impl CommitLifecycleHook for PauseNewHistory {
    async fn copy_managed_blobs(
        &self,
        _source: Table,
        _destination_store: &Storage,
        _destination_base: &Path,
        _destination_uri: &str,
        _manifest: &mut Manifest,
    ) -> lance_core::Result<()> {
        unreachable!("this fixture does not copy blobs")
    }

    async fn after_commit(&self, _table: &Table, _manifest: &Manifest) {}

    fn timestamp_nanos(&self) -> u128 {
        self.clock_reads.fetch_add(1, Ordering::Relaxed);
        self.pause();
        1
    }
}

#[rstest::rstest]
#[case::project(false)]
#[case::composite(true)]
#[tokio::test]
async fn hydrated_commit_resolves_one_timestamp_per_attempt(#[case] composite: bool) {
    let mut table = test_commit_table(4, 2).await;
    table.upgrade_manifest_to_lsm(None).await.unwrap();
    let tx = if composite {
        action_set(
            &table,
            vec![Action::ReserveFragmentIds(ReserveFragmentIds::new(1))],
        )
    } else {
        Transaction::new_from_version(
            table.version_id(),
            Operation::Project {
                schema: table.schema().project(&["a"]).unwrap(),
                preserves_nullability: true,
            },
        )
    };
    let clock = PauseNewHistory::default();
    let committed = CommitBuilder::new(&table)
        .with_experimental_composite_operations(composite)
        .execute_with_lifecycle(tx, Some(&clock))
        .await
        .unwrap();
    assert_eq!(clock.clock_reads.load(Ordering::Relaxed), 1);
    assert_eq!(
        committed.manifest.timestamp().timestamp_nanos_opt(),
        Some(1)
    );
    assert_eq!(committed.version_id(), table.version_id() + 1);
    assert_eq!(committed.count_rows().await.unwrap(), 4);
}

pub(super) fn initial_batch(value: i32) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "value",
        DataType::Int32,
        false,
    )]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![value]))]).unwrap()
}

pub(super) fn create_local(
    uri: &str,
    use_v2: bool,
    value: i32,
    hook: Arc<PauseNewHistory>,
) -> tokio::task::JoinHandle<lance_core::Result<Table>> {
    let uri = uri.to_owned();
    tokio::spawn(async move {
        InsertBuilder::new(uri.as_str())
            .with_params(&WriteParams {
                enable_v2_manifest_paths: use_v2,
                ..Default::default()
            })
            .with_lifecycle_hook(hook)
            .execute(vec![initial_batch(value)])
            .await
    })
}

#[rstest::rstest]
#[case::mixed_v1_first(false, true)]
#[case::mixed_v2_first(true, false)]
#[case::v1_only(false, false)]
#[case::v2_only(true, true)]
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn local_initial_create_has_one_winner(#[case] winner_v2: bool, #[case] loser_v2: bool) {
    let directory = tempfile::tempdir().unwrap();
    let uri = directory.path().to_str().unwrap();
    let (winner_hook, winner_ready, release_winner) = PauseNewHistory::new();
    let (loser_hook, loser_ready, release_loser) = PauseNewHistory::new();
    let winner = create_local(uri, winner_v2, 10, winner_hook);
    let loser = create_local(uri, loser_v2, 20, loser_hook);

    // Both calls have completed their final destination lookup before we
    // permit either of the native commit handlers to publish.
    tokio::time::timeout(Duration::from_secs(10), async {
        winner_ready.await.unwrap();
        loser_ready.await.unwrap();
    })
    .await
    .unwrap();
    release_winner.send(()).unwrap();
    let winning_table = winner.await.unwrap().unwrap();
    release_loser.send(()).unwrap();
    let losing_result = loser.await.unwrap();
    assert!(
        matches!(losing_result, Err(Error::DatasetAlreadyExists { .. })),
        "expected a create conflict for the second writer, got {losing_result:?}"
    );

    let reopened = Table::open(uri).await.unwrap();
    assert_eq!(reopened.version_id(), 1);
    assert_eq!(winning_table.version_id(), 1);
    assert_eq!(reopened.count_rows().await.unwrap(), 1);
    assert_eq!(
        reopened.take(&[0], reopened.schema()).await.unwrap(),
        initial_batch(10)
    );
    assert_eq!(
        std::fs::read_dir(directory.path().join("_versions"))
            .unwrap()
            .filter(|entry| entry
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "manifest"))
            .count(),
        1
    );
    assert_eq!(
        std::fs::read_dir(directory.path().join("data"))
            .unwrap()
            .count(),
        1
    );
}

#[rstest::rstest]
#[case::flat_changed(false, true)]
#[case::flat_relocated(false, false)]
#[case::lsm_changed(true, true)]
#[case::lsm_relocated(true, false)]
#[tokio::test]
async fn indexed_fragment_edits(#[case] lsm: bool, #[case] data_change: bool) {
    let table = test_commit_table(4, 2).await;
    let coverage = Some(RoaringBitmap::from_iter([0, 1]));
    let mut expected = vec![
        opaque_segment("a_idx", coverage.clone()),
        opaque_segment("b_idx", coverage),
    ];
    expected[1].fields = vec![1];
    let create = Transaction::new_from_version(
        table.version_id(),
        Operation::CreateIndex {
            new_indices: expected.clone(),
            removed_indices: vec![],
        },
    );
    let mut indexed = CommitBuilder::new(table).execute(create).await.unwrap();
    if lsm {
        indexed
            .upgrade_manifest_to_lsm(Some(LsmConfig {
                inline_superblock_bytes: 0,
                inline_micro_table_bytes: 0,
                ..Default::default()
            }))
            .await
            .unwrap();
    }

    let offset = if data_change { 70 } else { 0 };
    let batch = record_batch!(("a", Int32, [offset, offset + 1])).unwrap();
    let file = write_file(
        &indexed.state.storage,
        &indexed.state.base,
        "replacement.lance",
        &batch,
        ConcreteFileVersion::V2_1,
    )
    .await;
    let replace = Transaction::new_from_version(
        indexed.version_id(),
        Operation::DataReplacement {
            replacements: vec![DataReplacementGroup(0, file)],
            data_change,
        },
    );
    let append = append_transaction(&indexed, "new.lance", &[4, 5]).await;
    let replaced = CommitBuilder::new(&indexed).execute(replace).await.unwrap();

    // A cached transaction can outlive its weak reference to the index listing.
    indexed.index_cache().clear().await;
    let stored = read_stored_indices(&replaced).await;
    for source in [
        TransactionReadSource::Storage,
        TransactionReadSource::SessionCache,
    ] {
        let (latest, _) = load_and_sort_new_transactions(&indexed, source)
            .await
            .unwrap();
        assert_eq!(latest.version_id(), replaced.version_id());
        assert_eq!(
            latest.load_index_metadata().await.unwrap().as_ref(),
            &stored
        );
    }
    let appended = CommitBuilder::new(&indexed).execute(append).await.unwrap();
    assert_eq!(appended.version_id(), replaced.version_id() + 1);
    let delete = Transaction::new_from_version(
        appended.version_id(),
        Operation::Delete {
            updated_fragments: vec![],
            deleted_fragment_ids: vec![1],
            predicate: "a IN (2, 3)".into(),
        },
    );
    let deleted = CommitBuilder::new(&appended).execute(delete).await.unwrap();

    // A single segment retains its stored bitmap for retired IDs. Only
    // changed values invalidate coverage, and only for dependent fields.
    assert_eq!(read_stored_indices(&indexed).await, expected);
    if data_change {
        expected[0].fragment_bitmap = Some(RoaringBitmap::from_iter([1]));
    }
    for snapshot in [&replaced, &appended, &deleted] {
        let location = snapshot.manifest_location();
        let store = &snapshot.state.storage;
        let manifest = read_manifest(store, &location.path, location.size)
            .await
            .unwrap();
        let stored = read_manifest_indexes(store, location, &manifest)
            .await
            .unwrap();
        assert_eq!(stored, expected, "version {}", snapshot.version_id());
        assert_eq!(
            snapshot.load_index_metadata().await.unwrap().as_ref(),
            &stored
        );
    }

    // Reusing the retired ID would silently apply the surviving entries to new rows.
    let mut claim = append_transaction(&deleted, "reused.lance", &[6, 7]).await;
    let Operation::Append { fragments } = &mut claim.operation else {
        unreachable!();
    };
    fragments[0].id = 1;
    let error = CommitBuilder::new(&deleted)
        .execute(claim)
        .await
        .unwrap_err();
    assert!(matches!(error, Error::InvalidInput { .. }), "{error}");
    assert!(error.to_string().contains("coverage"), "{error}");
    assert_eq!(
        deleted.latest_version_id().await.unwrap(),
        deleted.version_id()
    );
}

#[tokio::test]
async fn lsm_sparse_delete_prunes_empty_index_segment_and_keeps_live_sibling() {
    let table = test_commit_table(4, 2).await;
    let seg0 = opaque_segment("a_idx", Some(RoaringBitmap::from_iter([0])));
    let seg0_uuid = seg0.uuid;
    let seg1 = opaque_segment("a_idx", Some(RoaringBitmap::from_iter([1])));
    let create = Transaction::new_from_version(
        table.version_id(),
        Operation::CreateIndex {
            new_indices: vec![seg0, seg1],
            removed_indices: vec![],
        },
    );
    let mut indexed = CommitBuilder::new(table).execute(create).await.unwrap();
    indexed.upgrade_manifest_to_lsm(None).await.unwrap();
    let version = indexed.version_id();
    let delete = Transaction::new_from_version(
        version,
        Operation::Delete {
            updated_fragments: vec![],
            deleted_fragment_ids: vec![1],
            predicate: "a IN (2, 3)".into(),
        },
    );
    let deleted = CommitBuilder::new(&indexed).execute(delete).await.unwrap();
    let surviving = deleted.load_index_metadata().await.unwrap();
    assert_eq!(
        surviving.iter().map(|i| i.uuid).collect::<Vec<_>>(),
        vec![seg0_uuid]
    );
    assert_eq!(surviving[0].fragment_bitmap, Some(RoaringBitmap::from([0])));
}

/// A handler whose commit never returns in time.
#[derive(Debug)]
struct SlowCommitHandler;

#[lance_derive::async_trait]
impl CommitHandler for SlowCommitHandler {
    async fn commit(
        &self,
        _manifest: &mut Manifest,
        _indices: Option<Vec<IndexMetadata>>,
        _base_path: &Path,
        _storage: &Storage,
        _manifest_writer: ManifestWriter,
        _naming_scheme: ManifestNamingScheme,
        _transaction: Option<lance_table::format::Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        tokio::time::sleep(Duration::from_secs(3600)).await;
        unreachable!("every commit here is cut off by its timeout")
    }
}

/// A timeout drops the commit wherever it was, possibly after the manifest
/// landed, so it must report the publication as unknown rather than leave the
/// caller's verdict standing.
#[tokio::test]
async fn commit_timeout_reports_unknown_publication() {
    let table = test_commit_table(2, 1).await;
    let transaction = append_transaction(&table, "commit-timeout.lance", &[1, 2, 3]).await;
    let mut publication = ManifestPublication::NotPublished;
    let error = CommitBuilder::new(Arc::new(table))
        .with_commit_handler(Arc::new(SlowCommitHandler))
        .with_timeout(Some(Duration::from_millis(1)))
        .execute_with_publication(transaction, None, Some(&mut publication))
        .await
        .expect_err("the commit must time out");
    assert!(matches!(error, Error::Timeout { .. }), "{error}");
    assert_eq!(publication, ManifestPublication::Unknown);
}

struct FailManagedBlobCopy;

#[lance_derive::async_trait]
impl CommitLifecycleHook for FailManagedBlobCopy {
    async fn copy_managed_blobs(
        &self,
        _source: Table,
        destination_store: &Storage,
        destination_base: &Path,
        _destination_uri: &str,
        _manifest: &mut Manifest,
    ) -> lance_core::Result<()> {
        let transactions = destination_base.clone().join(TRANSACTIONS_DIR);
        let files = destination_store
            .list(Some(&transactions))
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(files.len(), 1, "the transaction file must already exist");
        Err(Error::io("injected managed blob copy failure"))
    }

    async fn after_commit(&self, _table: &Table, _manifest: &Manifest) {}
}

#[tokio::test]
async fn failed_managed_blob_copy_reclaims_clone_transaction() {
    let session = Arc::new(crate::TableSession::default());
    let (store, base) =
        Storage::from_uri_and_params(session.store_registry(), "memory:///", &Default::default())
            .await
            .unwrap();
    let arrow_schema = ArrowSchema::new_with_metadata(
        vec![ArrowField::new("a", DataType::Int32, false)],
        HashMap::from([(MANAGED_BLOBS_META_KEY.to_owned(), "true".to_owned())]),
    );
    let source = CommitBuilder::new("memory:///source")
        .with_session(session.clone())
        .with_storage(store.clone())
        .execute(Transaction::new_from_version(
            0,
            Operation::Overwrite {
                schema: Schema::try_from(&arrow_schema).unwrap(),
                fragments: vec![],
                config_upsert_values: None,
                initial_bases: None,
            },
        ))
        .await
        .unwrap();
    assert!(source.manifest.has_managed_blobs());

    let clone = Transaction::new_from_version(
        source.version_id(),
        Operation::Clone {
            is_shallow: false,
            ref_name: None,
            ref_version: source.version_id(),
            ref_path: source.uri().to_owned(),
            branch_name: None,
        },
    );
    let mut publication = ManifestPublication::NotPublished;
    let error = CommitBuilder::new("memory:///target")
        .with_session(session)
        .with_storage(store.clone())
        .with_source_store(store.clone())
        .with_deep_clone_files_copied()
        .execute_with_publication(clone, Some(&FailManagedBlobCopy), Some(&mut publication))
        .await
        .expect_err("the managed blob copy must fail");
    assert!(matches!(error, Error::IO { .. }), "{error}");
    assert!(
        error
            .to_string()
            .contains("injected managed blob copy failure"),
        "{error}"
    );
    assert_eq!(publication, ManifestPublication::NotPublished);

    let target = base.join("target");
    let versions = target.clone().join(VERSIONS_DIR);
    assert!(
        store
            .list(Some(&versions))
            .try_next()
            .await
            .unwrap()
            .is_none()
    );
    let transactions = target.join(TRANSACTIONS_DIR);
    let leaked = store.list(Some(&transactions)).try_next().await.unwrap();
    assert!(leaked.is_none(), "unexpected transaction file: {leaked:?}");
}

#[derive(Debug)]
struct AmbiguousMissingHandler;

#[lance_derive::async_trait]
impl CommitHandler for AmbiguousMissingHandler {
    fn is_version_not_found_definitive(&self) -> bool {
        false
    }

    async fn commit(
        &self,
        _manifest: &mut Manifest,
        _indices: Option<Vec<IndexMetadata>>,
        _base_path: &Path,
        _storage: &Storage,
        _manifest_writer: ManifestWriter,
        _naming_scheme: ManifestNamingScheme,
        _transaction: Option<lance_table::format::Transaction>,
    ) -> Result<ManifestLocation, CommitError> {
        Err(CommitError::OtherError(Error::io(
            "ambiguous transport failure".to_string(),
        )))
    }
}

#[tokio::test]
async fn commit_artifacts_reclaimed_only_on_confirmed_not_published() {
    use crate::commit::CommitArtifacts;

    let table = test_commit_table(2, 1).await;
    let store = table.state.storage.clone();
    let base = table.state.base.clone();

    // 1. Confirmed NotPublished (e.g. CompositeOperation without opt-in): reclaims data, patch, deletion & index dir.
    let transaction = append_transaction(&table, "early-reject.lance", &[1, 2]).await;
    let Operation::Append { fragments } = &transaction.operation else {
        unreachable!()
    };
    let data_path = base
        .clone()
        .join("data")
        .join(fragments[0].files[0].path.as_str());
    let mut patch_file = fragments[0].files[0].clone();
    patch_file.path = "early-patch.lance".to_string();
    let patch_path = base.clone().join("data").join("early-patch.lance");
    store.put(&patch_path, b"patch-bytes").await.unwrap();
    let del_rel = "_deletions/0-1-99.arrow".to_string();
    let del_path = base.clone().join("_deletions").join("0-1-99.arrow");
    store.put(&del_path, b"del-bytes").await.unwrap();
    let idx_dir = table.indices_dir().join(Uuid::new_v4().to_string());
    let idx_file = idx_dir.clone().join("index.idx");
    store.put(&idx_file, b"index-bytes").await.unwrap();
    assert!(store.exists(&data_path).await.unwrap());
    assert!(store.exists(&patch_path).await.unwrap());
    assert!(store.exists(&del_path).await.unwrap());
    assert!(store.exists(&idx_file).await.unwrap());

    let artifacts = CommitArtifacts::new()
        .with_data_fragments(fragments.clone())
        .with_data_files(vec![patch_file])
        .with_deletion_files(vec![del_rel])
        .with_minted_index_dirs(vec![idx_dir.clone()]);
    let composite_reject = Transaction::new(
        table.version_id(),
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new("step", vec![])])),
        None,
    );
    let err = CommitBuilder::new(Arc::new(table.clone()))
        .with_artifacts(artifacts)
        .execute(composite_reject)
        .await
        .expect_err("unopted composite operation must fail");
    assert!(matches!(err, Error::NotSupported { .. }), "{err}");
    assert!(!store.exists(&data_path).await.unwrap());
    assert!(!store.exists(&patch_path).await.unwrap());
    assert!(!store.exists(&del_path).await.unwrap());
    assert!(!store.exists(&idx_file).await.unwrap());

    // 2. Timeout / Unknown outcome: artifacts must NOT be deleted.
    let transaction = append_transaction(&table, "timeout-keep.lance", &[3, 4]).await;
    let Operation::Append { fragments } = &transaction.operation else {
        unreachable!()
    };
    let data_path = base
        .clone()
        .join("data")
        .join(fragments[0].files[0].path.as_str());
    let idx_dir = table.indices_dir().join(Uuid::new_v4().to_string());
    let idx_file = idx_dir.clone().join("index.idx");
    store.put(&idx_file, b"index-bytes").await.unwrap();

    let artifacts = CommitArtifacts::new()
        .with_data_fragments(fragments.clone())
        .with_minted_index_dirs(vec![idx_dir.clone()]);
    let err = CommitBuilder::new(Arc::new(table.clone()))
        .with_commit_handler(Arc::new(SlowCommitHandler))
        .with_timeout(Some(Duration::from_millis(1)))
        .with_artifacts(artifacts)
        .execute(transaction)
        .await
        .expect_err("slow handler must time out");
    assert!(matches!(err, Error::Timeout { .. }), "{err}");
    assert!(store.exists(&data_path).await.unwrap());
    assert!(store.exists(&idx_file).await.unwrap());

    // 3. Ambiguous error with non-definitive not-found: artifacts must NOT be deleted.
    let transaction = append_transaction(&table, "ambiguous-keep.lance", &[5, 6]).await;
    let Operation::Append { fragments } = &transaction.operation else {
        unreachable!()
    };
    let data_path = base
        .clone()
        .join("data")
        .join(fragments[0].files[0].path.as_str());
    let artifacts = CommitArtifacts::new().with_data_fragments(fragments.clone());
    let mut publication = ManifestPublication::NotPublished;
    let err = CommitBuilder::new(Arc::new(table.clone()))
        .with_commit_handler(Arc::new(AmbiguousMissingHandler))
        .with_artifacts(artifacts)
        .execute_with_publication(transaction, None, Some(&mut publication))
        .await
        .expect_err("ambiguous error must fail");
    assert!(err.is_commit_status_unknown(), "{err:?}");
    assert_eq!(publication, ManifestPublication::Unknown);
    assert!(store.exists(&data_path).await.unwrap());
}

#[tokio::test]
async fn retry_pinned_decision_on_conflict_and_handle_noop() {
    use crate::commit::{CommitDecision, PreparedCommit};
    use std::sync::atomic::AtomicBool;

    let table = test_commit_table(2, 1).await;
    let initial_version = table.version_id();
    let raced = Arc::new(AtomicBool::new(false));
    let attempts = Arc::new(AtomicU32::new(0));

    let committed = Box::pin(
        CommitBuilder::new(Arc::new(table.clone()))
            .with_max_retries(3)
            .execute_with_decision(|current| {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                let raced = raced.clone();
                async move {
                    if attempt == 1 && !raced.swap(true, Ordering::SeqCst) {
                        // Race a concurrent commit before returning a pinned decision
                        // so the conditional commit sees ConcurrentVersion and retries.
                        let concurrent = append_transaction(&current, "racer.lance", &[9]).await;
                        CommitBuilder::new(Arc::new(current.clone()))
                            .execute(concurrent)
                            .await
                            .unwrap();
                        let pinned = append_transaction(&current, "pinned.lance", &[10]).await;
                        let Operation::Append { fragments } = &pinned.operation else {
                            unreachable!()
                        };
                        let artifacts = crate::commit::CommitArtifacts::new()
                            .with_data_fragments(fragments.clone());
                        return Ok(CommitDecision::PinnedToReadVersion(
                            PreparedCommit::new(pinned).with_artifacts(artifacts),
                        ));
                    }
                    let retried = append_transaction(&current, "retried.lance", &[11]).await;
                    Ok(CommitDecision::Rebaseable(PreparedCommit::new(retried)))
                }
            }),
    )
    .await
    .expect("pinned commit retry must succeed after concurrent commit");

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(committed.version_id(), initial_version + 2);
    assert!(
        !table
            .state
            .storage
            .exists(&table.state.base.join("data").join("pinned.lance"))
            .await
            .unwrap(),
        "artifacts from lost pinned attempt must be reclaimed"
    );

    // NoOp returns the current table without bumping the version.
    let noop = Box::pin(
        CommitBuilder::new(Arc::new(committed.clone()))
            .execute_with_decision(|_| async { Ok(CommitDecision::NoOp) }),
    )
    .await
    .unwrap();
    assert_eq!(noop.version_id(), committed.version_id());
}

#[tokio::test]
async fn detached_commit_reports_manifest_publication() {
    let table = test_commit_table(2, 1).await;
    let tx = append_transaction(&table, "detached-pub.lance", &[1]).await;
    let mut publication = ManifestPublication::NotPublished;
    let committed = CommitBuilder::new(Arc::new(table))
        .with_detached(true)
        .execute_with_publication(tx, None, Some(&mut publication))
        .await
        .unwrap();
    assert_eq!(
        publication,
        ManifestPublication::Published(committed.version_id())
    );
}

#[tokio::test]
async fn execute_with_decision_shares_retry_budget_across_pinned_and_rebaseable() {
    use crate::commit::{CommitDecision, PreparedCommit};
    use std::sync::atomic::AtomicBool;

    // With max_retries=2 (budget=3): 1 pinned conflict leaves 2 attempts (1 initial + 1 retry)
    // for the subsequent Rebaseable decision. Injecting 2 conflicts must exhaust after 2
    // publication attempts on the Rebaseable commit (3 total), not 3.
    let table = test_commit_table(2, 1).await;
    let raced = Arc::new(AtomicBool::new(false));
    let decisions = Arc::new(AtomicU32::new(0));
    let rebase_handler = Arc::new(ConflictHandler {
        conflicts: 2,
        ..Default::default()
    });
    let err = Box::pin(
        CommitBuilder::new(Arc::new(table.clone()))
            .with_commit_handler(rebase_handler.clone())
            .with_max_retries(2)
            .execute_with_decision(|current| {
                let decision = decisions.fetch_add(1, Ordering::SeqCst) + 1;
                let raced = raced.clone();
                async move {
                    if decision == 1 && !raced.swap(true, Ordering::SeqCst) {
                        let concurrent =
                            append_transaction(&current, "racer-budget.lance", &[9]).await;
                        CommitBuilder::new(Arc::new(current.clone()))
                            .execute(concurrent)
                            .await
                            .unwrap();
                        let pinned =
                            append_transaction(&current, "pinned-budget.lance", &[10]).await;
                        return Ok(CommitDecision::PinnedToReadVersion(PreparedCommit::new(
                            pinned,
                        )));
                    }
                    let rebaseable =
                        append_transaction(&current, "rebaseable-budget.lance", &[11]).await;
                    Ok(CommitDecision::Rebaseable(PreparedCommit::new(rebaseable)))
                }
            }),
    )
    .await
    .expect_err("2 conflicts on the remaining 1-retry rebaseable budget must fail");
    assert!(matches!(err, Error::CommitConflict { .. }), "{err}");
    assert!(err.to_string().contains("after 1 retries"), "{err}");
    assert_eq!(decisions.load(Ordering::SeqCst), 2);
    // Pinned attempt does not reach commit_handler (fails in pre-check), so handler sees
    // only the 2 rebaseable attempts (1 initial + 1 retry).
    assert_eq!(rebase_handler.attempts.load(Ordering::SeqCst), 2);

    // With max_retries=0 (budget=1): a single pinned conflict fails immediately without retry.
    let table_zero = test_commit_table(2, 1).await;
    let zero_decisions = Arc::new(AtomicU32::new(0));
    let err = Box::pin(
        CommitBuilder::new(Arc::new(table_zero))
            .with_max_retries(0)
            .execute_with_decision(|current| {
                zero_decisions.fetch_add(1, Ordering::SeqCst);
                async move {
                    let concurrent = append_transaction(&current, "racer-zero.lance", &[1]).await;
                    CommitBuilder::new(Arc::new(current.clone()))
                        .execute(concurrent)
                        .await
                        .unwrap();
                    let pinned = append_transaction(&current, "pinned-zero.lance", &[2]).await;
                    Ok(CommitDecision::PinnedToReadVersion(PreparedCommit::new(
                        pinned,
                    )))
                }
            }),
    )
    .await
    .expect_err("max_retries=0 must not retry after a pinned conflict");
    assert!(crate::commit::ConcurrentVersion::caused(&err), "{err}");
    assert_eq!(zero_decisions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn execute_with_decision_final_attempt_overwrite_rebases() {
    use crate::commit::{CommitDecision, PreparedCommit};
    use std::sync::atomic::AtomicBool;

    let table = test_commit_table(2, 1).await;
    let initial_version = table.version_id();
    let raced_first = Arc::new(AtomicBool::new(false));
    let decisions = Arc::new(AtomicU32::new(0));

    // Caller configures non-strict max_retries=1 (budget=2). Attempt 1 hits a pinned
    // conflict; attempt 2 is the final attempt (remaining_retries=0) and returns a
    // Rebaseable Overwrite while another concurrent commit lands. It must rebase and
    // commit instead of silently flipping into strict_overwrite mode.
    let committed = Box::pin(
        CommitBuilder::new(Arc::new(table.clone()))
            .with_max_retries(1)
            .execute_with_decision(|current| {
                let decision = decisions.fetch_add(1, Ordering::SeqCst) + 1;
                let raced_first = raced_first.clone();
                async move {
                    if decision == 1 && !raced_first.swap(true, Ordering::SeqCst) {
                        let concurrent = append_transaction(&current, "racer1.lance", &[9]).await;
                        CommitBuilder::new(Arc::new(current.clone()))
                            .execute(concurrent)
                            .await
                            .unwrap();
                        let pinned = append_transaction(&current, "pinned-ow.lance", &[10]).await;
                        return Ok(CommitDecision::PinnedToReadVersion(PreparedCommit::new(
                            pinned,
                        )));
                    }
                    // Land another concurrent commit while deciding so the final-attempt
                    // Overwrite must rebase onto it.
                    let concurrent = append_transaction(&current, "racer2.lance", &[11]).await;
                    CommitBuilder::new(Arc::new(current.clone()))
                        .execute(concurrent)
                        .await
                        .unwrap();
                    let overwrite = Transaction::new(
                        current.version_id(),
                        Operation::Overwrite {
                            fragments: vec![],
                            schema: current.schema().clone(),
                            config_upsert_values: None,
                            initial_bases: None,
                        },
                        None,
                    );
                    Ok(CommitDecision::Rebaseable(PreparedCommit::new(overwrite)))
                }
            }),
    )
    .await
    .expect("final-attempt rebaseable overwrite must rebase when caller set max_retries > 0");

    assert_eq!(decisions.load(Ordering::SeqCst), 2);
    assert_eq!(committed.version_id(), initial_version + 3);
    assert_eq!(committed.count_fragments(), 0);
}

#[derive(Debug, Clone, Copy)]
enum FinalPinnedDecision {
    Append,
    NoOp,
    Invalid,
    Exhausted,
}

#[rstest::rstest]
#[case::last_attempt(FinalPinnedDecision::Append, 2)]
#[case::out_of_retries(FinalPinnedDecision::Exhausted, 1)]
#[case::already_done(FinalPinnedDecision::NoOp, 3)]
#[case::decision_error(FinalPinnedDecision::Invalid, 3)]
#[tokio::test]
async fn pinned_decision_after_two_winners(
    #[case] final_decision: FinalPinnedDecision,
    #[case] retries: u32,
) {
    async fn values(table: &Table) -> Vec<i32> {
        let count = table.count_rows().await.unwrap();
        let offsets = (0..count as u64).collect::<Vec<_>>();
        let data = table
            .take(&offsets, &table.schema().project(&["a"]).unwrap())
            .await
            .unwrap();
        data["a"]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    let initial = test_commit_table(2, 1).await;
    let mut decided_at = Vec::new();
    let result = Box::pin(
        CommitBuilder::new(Arc::new(initial.clone()))
            .with_max_retries(retries)
            .execute_with_decision(|current| {
                let version = current.version_id();
                decided_at.push(version);
                async move {
                    if version <= 2 {
                        let name = format!("winner-{version}.lance");
                        let winner =
                            append_transaction(&current, &name, &[10 * version as i32]).await;
                        CommitBuilder::new(Arc::new(current.clone()))
                            .execute(winner)
                            .await?;
                    } else {
                        match final_decision {
                            FinalPinnedDecision::NoOp => return Ok(CommitDecision::NoOp),
                            FinalPinnedDecision::Invalid => {
                                return Err(Error::invalid_input("decision rejected at v3"));
                            }
                            FinalPinnedDecision::Exhausted => {
                                panic!("a third decision exceeds one retry")
                            }
                            FinalPinnedDecision::Append => {}
                        }
                    }
                    let name = format!("candidate-{version}.lance");
                    let candidate = append_transaction(&current, &name, &[-(version as i32)]).await;
                    Ok(CommitDecision::PinnedToReadVersion(PreparedCommit::new(
                        candidate,
                    )))
                }
            }),
    )
    .await;

    let mut expected = vec![0, 1, 10, 20];
    match final_decision {
        FinalPinnedDecision::Append => {
            expected.push(-3);
            let committed = result.unwrap();
            assert_eq!(committed.version_id(), 4);
            assert_eq!(values(&committed).await, expected);
        }
        FinalPinnedDecision::NoOp => {
            let current = result.unwrap();
            assert_eq!(current.version_id(), 3);
            assert_eq!(values(&current).await, expected);
        }
        FinalPinnedDecision::Invalid => {
            let error = result.unwrap_err();
            assert!(matches!(error, Error::InvalidInput { .. }), "{error}");
            assert!(error.to_string().contains("decision rejected at v3"));
        }
        FinalPinnedDecision::Exhausted => assert!(crate::commit::ConcurrentVersion::caused(
            &result.unwrap_err()
        )),
    }
    let expected_decisions: &[u64] = if retries == 1 { &[1, 2] } else { &[1, 2, 3] };
    assert_eq!(decided_at, expected_decisions);
    let head = crate::TableBuilder::from_uri(initial.uri())
        .with_session(initial.session())
        .load()
        .await
        .unwrap();
    assert_eq!(
        head.version_id(),
        if matches!(final_decision, FinalPinnedDecision::Append) {
            4
        } else {
            3
        }
    );
    assert_eq!(values(&head).await, expected);
    assert_eq!(values(&initial).await, [0, 1]);
}

async fn shared_memory_main_table() -> Table {
    // Register one shared in-memory backend so wrapped stores created through
    // CommitDestination::Uri still see the same table and branch files.
    let session = Arc::new(crate::TableSession::default());
    let config = MemoryStoreProvider
        .new_backend(Url::parse("memory:///").unwrap(), &StorageParams::default())
        .await
        .unwrap();
    session
        .store_registry()
        .insert("memory", Arc::new(TestStorageProvider(config)));
    let (store, base) = Storage::from_uri_and_params(
        session.store_registry(),
        "memory:///table",
        &Default::default(),
    )
    .await
    .unwrap();
    let schema = Schema::try_from(&ArrowSchema::new(vec![
        ArrowField::new("a", DataType::Int32, false),
        ArrowField::new("b", DataType::Int32, true),
    ]))
    .unwrap();
    let batch = RecordBatch::try_new(
        Arc::new(ArrowSchema::from(&schema)),
        vec![
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(Int32Array::from(vec![Some(0), Some(0)])),
        ],
    )
    .unwrap();
    let file = write_file(&store, &base, "0.lance", &batch, ConcreteFileVersion::V2_1).await;
    let operation = Operation::Overwrite {
        schema,
        fragments: vec![Fragment {
            files: vec![file],
            physical_rows: Some(2),
            ..Fragment::new(0)
        }],
        config_upsert_values: None,
        initial_bases: None,
    };
    CommitBuilder::new("memory:///table")
        .with_session(session)
        .with_storage(store)
        .execute(Transaction::new(0, operation, None))
        .await
        .unwrap()
}

async fn create_test_branch(source: &Table, name: &str) -> Table {
    let reservation = source.reserve_branch(name, 1).await.unwrap();
    let location = source.branch_location().find_branch(Some(name)).unwrap();
    let destination = CommitBuilder::new(&location.uri)
        .with_session(source.session())
        .with_storage(source.state.storage.clone())
        .with_source_store(source.state.storage.clone());
    source
        .branches()
        .complete_reservation(&reservation, destination, None)
        .await
        .unwrap()
}

struct ArmFaultAfterCommit {
    armed: Arc<AtomicBool>,
}

#[lance_derive::async_trait]
impl CommitLifecycleHook for ArmFaultAfterCommit {
    async fn copy_managed_blobs(
        &self,
        _source: Table,
        _destination_store: &Storage,
        _destination_base: &Path,
        _destination_uri: &str,
        _manifest: &mut Manifest,
    ) -> lance_core::Result<()> {
        unreachable!("this fixture does not copy blobs")
    }

    async fn after_commit(&self, _table: &Table, _manifest: &Manifest) {
        self.armed.store(true, Ordering::SeqCst);
    }
}

fn fail_branch_read_after_manifest_put(
    branch_file: Path,
    allow_post_put_reads: usize,
    external_arm: Option<Arc<AtomicBool>>,
) -> (Arc<dyn BackendWrapper>, Arc<AtomicUsize>) {
    let manifest_put_seen = AtomicBool::new(false);
    let post_put_reads = AtomicUsize::new(0);
    let injected_failures = Arc::new(AtomicUsize::new(0));

    let mut policy = ProxyBackendPolicy::new();
    let injected_failures_policy = injected_failures.clone();
    policy.set_before_policy(
        "fail_branch_read_after_manifest_put",
        Arc::new(move |method, path| {
            if method == "put" && path.as_ref().ends_with(".manifest") {
                manifest_put_seen.store(true, Ordering::SeqCst);
                return Ok(());
            }
            let armed = match &external_arm {
                Some(flag) => flag.load(Ordering::SeqCst),
                None => manifest_put_seen.load(Ordering::SeqCst),
            };
            if armed && method == "get_opts" && path == &branch_file {
                let read_index = post_put_reads.fetch_add(1, Ordering::SeqCst);
                if read_index >= allow_post_put_reads {
                    injected_failures_policy.fetch_add(1, Ordering::SeqCst);
                    return Err(Error::io("injected transient branch ref read error"));
                }
            }
            Ok(())
        }),
    );

    let policy = Arc::new(Mutex::new(policy));
    let wrapper: Arc<dyn BackendWrapper> = Arc::new(TestBackendWrapper::new(move |backend| {
        Arc::new(ProxyBackend::new(backend, policy.clone())) as Arc<dyn StorageBackend>
    }));
    (wrapper, injected_failures)
}

#[derive(Debug, Clone, Copy)]
enum BranchPostPublishRead {
    DirectAfterPut,
    RecordCommitBeforeCache,
    RecordCommitAfterHook,
    VerifiedReadbackAfterConflict,
    VerifiedReadbackAfterHook,
    DetachedAfterPut,
    DetachedAfterUnknown,
    UriExistingBranch,
}

#[rstest::rstest]
#[case::direct_after_put(BranchPostPublishRead::DirectAfterPut)]
#[case::record_commit_before_cache(BranchPostPublishRead::RecordCommitBeforeCache)]
#[case::record_commit_after_hook(BranchPostPublishRead::RecordCommitAfterHook)]
#[case::verified_readback_after_conflict(BranchPostPublishRead::VerifiedReadbackAfterConflict)]
#[case::verified_readback_after_hook(BranchPostPublishRead::VerifiedReadbackAfterHook)]
#[case::detached_after_put(BranchPostPublishRead::DetachedAfterPut)]
#[case::detached_after_unknown(BranchPostPublishRead::DetachedAfterUnknown)]
#[case::uri_existing_branch(BranchPostPublishRead::UriExistingBranch)]
#[tokio::test]
async fn branch_commit_status_transient_read_after_publish(#[case] case: BranchPostPublishRead) {
    let main = shared_memory_main_table().await;
    let branch = create_test_branch(&main, "dev").await;
    let tx = append_transaction(&branch, "branch-post-publish.lance", &[7]).await;
    let branch_file = branch_contents_path(&main.state.base, "dev");

    let after_commit_hook = matches!(
        case,
        BranchPostPublishRead::RecordCommitAfterHook
            | BranchPostPublishRead::VerifiedReadbackAfterHook
    )
    .then(|| ArmFaultAfterCommit {
        armed: Arc::new(AtomicBool::new(false)),
    });
    let external_arm = after_commit_hook.as_ref().map(|hook| hook.armed.clone());
    let lifecycle: Option<&dyn CommitLifecycleHook> = after_commit_hook
        .as_ref()
        .map(|hook| hook as &dyn CommitLifecycleHook);

    let allow_post_put_reads = match case {
        BranchPostPublishRead::DirectAfterPut
        | BranchPostPublishRead::RecordCommitAfterHook
        | BranchPostPublishRead::VerifiedReadbackAfterConflict
        | BranchPostPublishRead::VerifiedReadbackAfterHook
        | BranchPostPublishRead::DetachedAfterPut
        | BranchPostPublishRead::DetachedAfterUnknown => 0,
        BranchPostPublishRead::RecordCommitBeforeCache => 1,
        BranchPostPublishRead::UriExistingBranch => 3,
    };
    let (wrapper, injected_failures) =
        fail_branch_read_after_manifest_put(branch_file, allow_post_put_reads, external_arm);

    let mut publication = ManifestPublication::NotPublished;
    let error = match case {
        BranchPostPublishRead::UriExistingBranch => {
            let params = StorageParams {
                backend_wrappers: vec![wrapper],
                ..Default::default()
            };
            CommitBuilder::new(branch.uri())
                .with_session(main.session())
                .with_store_params(params)
                .execute_with_publication(tx, None, Some(&mut publication))
                .await
                .expect_err("transient branch read failure after publish must fail")
        }
        _ => {
            let faulty_branch = branch.with_backend_wrappers([wrapper]);
            let mut builder = CommitBuilder::new(Arc::new(faulty_branch));
            match case {
                BranchPostPublishRead::VerifiedReadbackAfterConflict
                | BranchPostPublishRead::VerifiedReadbackAfterHook => {
                    builder = builder.with_commit_handler(Arc::new(ConflictHandler {
                        conflict: InjectedConflict::AfterWrite,
                        conflicts: 1,
                        ..Default::default()
                    }));
                }
                BranchPostPublishRead::DetachedAfterPut => {
                    builder = builder.with_detached(true);
                }
                BranchPostPublishRead::DetachedAfterUnknown => {
                    builder = builder.with_detached(true).with_commit_handler(Arc::new(
                        ConflictHandler {
                            conflict: InjectedConflict::AfterWriteWithoutVerification,
                            conflicts: 1,
                            ..Default::default()
                        },
                    ));
                }
                _ => {}
            }
            builder
                .execute_with_publication(tx, lifecycle, Some(&mut publication))
                .await
                .expect_err("transient branch read failure after publish must fail")
        }
    };

    assert!(
        injected_failures.load(Ordering::SeqCst) > 0,
        "fault policy must have injected a branch read failure"
    );
    assert!(
        error.is_commit_status_unknown(),
        "expected CommitStatusUnknown after manifest landed, got {error:?}"
    );
    let expected_message = match case {
        BranchPostPublishRead::DetachedAfterUnknown => "could not be read back for verification",
        _ => "injected transient branch ref read error",
    };
    assert!(
        error.to_string().contains(expected_message),
        "expected {expected_message:?} in {error}"
    );
    match case {
        BranchPostPublishRead::UriExistingBranch => {
            assert_eq!(publication, ManifestPublication::Published(2));
        }
        BranchPostPublishRead::DetachedAfterPut => {
            assert!(
                matches!(
                    publication,
                    ManifestPublication::Published(version) if is_detached_version(version)
                ),
                "expected Published detached version, got {publication:?}"
            );
        }
        _ => assert_eq!(publication, ManifestPublication::Unknown),
    }

    match case {
        BranchPostPublishRead::DetachedAfterPut | BranchPostPublishRead::DetachedAfterUnknown => {
            let manifests = main
                .state
                .storage
                .list(Some(&branch.state.base.join(VERSIONS_DIR)))
                .try_collect::<Vec<_>>()
                .await
                .unwrap();
            let manifest_count = manifests
                .iter()
                .filter(|meta| meta.location.as_ref().ends_with(".manifest"))
                .count();
            assert_eq!(manifest_count, 2, "detached manifest must have landed");
            let head = main.checkout_branch("dev").await.unwrap();
            assert_eq!(head.version_id(), 1);
        }
        _ => {
            let reopened = main.checkout_branch("dev").await.unwrap();
            assert_eq!(reopened.version_id(), 2);
            assert_eq!(reopened.count_rows().await.unwrap(), 3);
        }
    }
}

#[tokio::test]
async fn branch_commit_status_transient_read_after_new_branch_publish() {
    let main = shared_memory_main_table().await;
    let reservation = main.reserve_branch("dev", 1).await.unwrap();
    let location = main.branch_location().find_branch(Some("dev")).unwrap();
    let branch_file = branch_contents_path(&main.state.base, "dev");
    let (wrapper, injected_failures) = fail_branch_read_after_manifest_put(branch_file, 0, None);

    let mut wrapped_store = main.state.storage.as_ref().clone();
    wrapped_store.apply_wrapper(wrapper.as_ref());
    let destination = CommitBuilder::new(&location.uri)
        .with_session(main.session())
        .with_storage(Arc::new(wrapped_store))
        .with_source_store(main.state.storage.clone());

    let error = main
        .branches()
        .complete_reservation(&reservation, destination, None)
        .await
        .expect_err("transient branch read after new branch publish must fail");

    assert!(
        injected_failures.load(Ordering::SeqCst) > 0,
        "fault policy must have injected a branch read failure"
    );
    assert!(
        error.is_commit_status_unknown(),
        "expected CommitStatusUnknown after new branch manifest landed, got {error:?}"
    );
    assert!(
        error
            .to_string()
            .contains("injected transient branch ref read error"),
        "{error}"
    );

    let reopened = main.checkout_branch("dev").await.unwrap();
    assert_eq!(reopened.version_id(), 1);
    assert_eq!(reopened.count_rows().await.unwrap(), 2);

    // Deleting the branch must succeed: the clone manifest already landed, so
    // the failed identifier lookup must not leave a publish intent behind.
    main.branches().delete("dev", false).await.unwrap();
}

struct DeleteBranchAfterCommit {
    main: Table,
    branch_name: &'static str,
}

#[lance_derive::async_trait]
impl CommitLifecycleHook for DeleteBranchAfterCommit {
    async fn copy_managed_blobs(
        &self,
        _source: Table,
        _destination_store: &Storage,
        _destination_base: &Path,
        _destination_uri: &str,
        _manifest: &mut Manifest,
    ) -> lance_core::Result<()> {
        unreachable!("this fixture does not copy blobs")
    }

    async fn after_commit(&self, _table: &Table, _manifest: &Manifest) {
        self.main
            .branches()
            .delete(self.branch_name, false)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn branch_commit_status_deleted_after_publish_still_returns_ref_not_found() {
    let main = shared_memory_main_table().await;
    let branch = create_test_branch(&main, "dev").await;
    let tx = append_transaction(&branch, "deleted-after-put.lance", &[9]).await;

    let hook = DeleteBranchAfterCommit {
        main,
        branch_name: "dev",
    };
    let mut publication = ManifestPublication::NotPublished;
    let error = CommitBuilder::new(Arc::new(branch))
        .execute_with_publication(tx, Some(&hook), Some(&mut publication))
        .await
        .expect_err("deleting the branch after publish must still return RefNotFound");

    assert!(matches!(error, Error::RefNotFound { .. }), "{error}");
    assert!(!error.is_commit_status_unknown(), "{error}");
    assert!(error.to_string().contains("dev"), "{error}");
    assert_eq!(publication, ManifestPublication::Unknown);
}

#[tokio::test]
async fn lsm_uuid_collision_does_not_confirm_a_different_payload() {
    use crate::commit::publish::{CommitOutcome, verify_commit_outcome};

    let mut table = test_commit_table(4, 2).await;
    table.upgrade_manifest_to_lsm(None).await.unwrap();
    let winner = append_transaction(&table, "winner.lance", &[51]).await;
    let mut attempted = append_transaction(&table, "other.lance", &[61]).await;
    attempted.uuid.clone_from(&winner.uuid);
    let committed = CommitBuilder::new(table)
        .execute(winner.clone())
        .await
        .unwrap();
    for (transaction, same_payload) in [(&winner, true), (&attempted, false)] {
        let result = verify_commit_outcome(
            &committed.state.storage,
            committed.state.commit_handler.as_ref(),
            &committed.state.base,
            committed.version_id(),
            None,
            transaction,
            None,
        )
        .await;
        if same_payload {
            assert!(matches!(result, CommitOutcome::Ours { .. }));
        } else {
            assert!(matches!(result, CommitOutcome::Unknown));
        }
    }
}

#[rstest::rstest]
#[case::success(None)]
#[case::lost_ack(Some(InjectedConflict::AfterWrite))]
#[case::unverifiable(Some(InjectedConflict::AfterWriteWithoutVerification))]
#[tokio::test]
async fn lsm_compaction_transaction_identity(#[case] conflict: Option<InjectedConflict>) {
    let mut table = test_commit_table(4, 2).await;
    table.upgrade_manifest_to_lsm(None).await.unwrap();
    let tx = append_transaction(&table, "next.lance", &[57, 58]).await;
    let mut advanced = CommitBuilder::new(table).execute(tx).await.unwrap();
    let version = advanced.version_id() + 1;
    let handler = conflict.map(|conflict| {
        Arc::new(ConflictHandler {
            conflict,
            ..Default::default()
        })
    });
    if let Some(handler) = &handler {
        advanced.state.commit_handler = handler.clone();
    }
    let result = advanced
        .compact_metadata(lance_table::format::LsmDomain::Frag, None)
        .await;
    if matches!(
        conflict,
        Some(InjectedConflict::AfterWriteWithoutVerification)
    ) {
        assert!(result.unwrap_err().is_commit_status_unknown());
    } else {
        assert!(result.unwrap());
        assert_eq!(advanced.version_id(), version);
    }
    if let Some(handler) = handler {
        assert_eq!(handler.attempts.load(Ordering::Relaxed), 1);
    }
    let reopened = crate::TableBuilder::from_uri(advanced.uri())
        .with_session(advanced.session())
        .load()
        .await
        .unwrap();
    assert_eq!(reopened.version_id(), version);
    assert_eq!(reopened.load_all_fragments().await.unwrap().len(), 3);
    let recorded = reopened.read_transaction().await.unwrap().unwrap();
    assert!(matches!(
        recorded.operation,
        Operation::CompactMetadata {
            domain: lance_table::format::LsmDomain::Frag,
            ..
        }
    ));
}

#[rstest::rstest]
#[case::verified(InjectedConflict::AfterWrite)]
#[case::unverifiable(InjectedConflict::AfterWriteWithoutVerification)]
#[tokio::test]
async fn lsm_lost_ack_preserves_published_files(#[case] conflict: InjectedConflict) {
    let mut table = test_commit_table(4, 2).await;
    table.upgrade_manifest_to_lsm(None).await.unwrap();
    let version = table.version_id() + 1;
    let tx = append_transaction(&table, "lost-ack.lance", &[41, 42]).await;
    let uuid = tx.uuid.clone();
    let Operation::Append { fragments } = &tx.operation else {
        unreachable!()
    };
    let assets = crate::commit::CommitArtifacts::new().with_data_fragments(fragments.clone());
    let handler = Arc::new(ConflictHandler {
        conflict,
        ..Default::default()
    });
    let mut publication = ManifestPublication::NotPublished;
    let result = CommitBuilder::new(Arc::new(table.clone()))
        .with_commit_handler(handler.clone())
        .with_artifacts(assets)
        .execute_with_publication(tx, None, Some(&mut publication))
        .await;
    assert_eq!(handler.attempts.load(Ordering::Relaxed), 1);
    if matches!(conflict, InjectedConflict::AfterWriteWithoutVerification) {
        assert!(result.unwrap_err().is_commit_status_unknown());
        assert_eq!(publication, ManifestPublication::Unknown);
    } else {
        assert_eq!(result.unwrap().version_id(), version);
        assert_eq!(publication, ManifestPublication::Published(version));
    }
    let reopened = crate::TableBuilder::from_uri(table.uri())
        .with_session(table.session())
        .load()
        .await
        .unwrap();
    assert_eq!(reopened.version_id(), version);
    assert_eq!(
        reopened.read_transaction().await.unwrap().unwrap().uuid,
        uuid
    );
    let actual = reopened
        .take(&[0, 3, 4, 5], &reopened.schema().project(&["a"]).unwrap())
        .await
        .unwrap();
    assert_eq!(
        actual["a"].as_any().downcast_ref::<Int32Array>().unwrap(),
        &Int32Array::from(vec![0, 3, 41, 42])
    );
}
