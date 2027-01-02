// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use lance_core::utils::backoff::SlotBackoff;
use lance_core::{Error, Result};
use lance_io::storage::{Storage, strong_etag};
use lance_select::RowAddrTreeMap;
use lance_table::feature_flags::{CoveringContract, ensure_can_write_manifest};
use lance_table::format::storage_contract::finalize_manifest_storage_version;
use lance_table::format::{
    IndexMetadata, Manifest, ManifestBuildConfig, is_detached_version, operation_may_change_schema,
    pb,
};
use lance_table::io::commit::{
    CommitConfig, CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme,
    uses_version_hint,
};
use lance_table::io::manifest::{read_manifest, read_manifest_indexes};
use lance_table::io::manifest_lsm::store::join_relative_path;
use lance_table::io::manifest_lsm::writer::PendingLsmUploads;
use lance_table::io::manifest_lsm::{LsmCommitDelta, LsmConfig, cutover_flat_to_lsm};
use lance_table::transaction::action::{Action, ApplyError, Footprint};
use lance_table::transaction::{
    FragReuseUpdate, Operation, PreparedIndices, ReadVersionState, Transaction,
    canonicalize_non_reusable_field_ids, seal_manifest_after_migration, validate_operation,
};
use prost::Message;
use tokio::time::Instant;
use uuid::Uuid;

use crate::caches::{IndexMetadataKey, ManifestTransactionKey};
use crate::frag_reuse::history::{ReadSnapshot, validate_frag_reuse_history};
use crate::manifest::etags_match;
use crate::{Table, TableView};

use super::conflict_resolver::{self, AppendIdempotencyKey, TransactionRebase};
use super::encoding;
use super::index::{
    finalize_index_coverage, index_usability, load_attempt_indices, validate_new_segments,
};
use super::lineage::load_attempt_lineage;
use super::migration::{
    migrate_fragment_stats, migrate_manifest, populate_missing_data_file_sizes,
};
use super::publish::{
    CommitOutcome, cleanup_transaction_file, new_transaction_file_name, put_transaction_file,
    verify_commit_outcome, write_manifest_file_for_transaction_with_barrier,
};
use super::retry::{default_commit_retry_timeout, maybe_timeout, slot_backoff_unit, timeout_error};
use super::transactions::{
    TransactionReadSource, cache_catch_up_transaction,
    load_and_sort_new_transactions_with_location, prepare_managed_history,
    validate_manifest_location,
};
use super::{CommitHooks, CommitIndexHook, CommitLifecycleHook};

const MANIFEST_COMMIT_LOG_TARGET: &str = "lance::manifest_commit";

/// The build config for one commit attempt against `dataset`'s current manifest.
///
/// Resolves the commit timestamp and loads
/// spilled row lineage when the operation needs existing lineage sequences.
pub(super) async fn build_config_for_attempt(
    dataset: TableView<'_>,
    transaction: &Transaction,
    build_config: &ManifestBuildConfig,
    hooks: CommitHooks<'_>,
) -> Result<ManifestBuildConfig> {
    let mut config = build_config
        .clone()
        .with_timestamp_nanos(hooks.timestamp_nanos());
    if let Operation::DataReplacement { replacements, .. } = &transaction.operation {
        let context = dataset.read_context().without_metadata_cache();
        use futures::{StreamExt, TryStreamExt, stream};
        // Read each replacement independently of the old fragment's cached row count.
        // Preserve transaction order even when file opens finish out of order.
        let mut reads = Vec::with_capacity(replacements.len());
        for group in replacements {
            let context = &context;
            reads.push(async move {
                let mut file = lance_table::format::Fragment::new(group.0);
                file.files.push(group.1.clone());
                let reader = context
                    .open_reader(&file, &group.1, None, &Default::default(), None)
                    .await?
                    .ok_or_else(|| {
                        Error::invalid_input(format!(
                            "Replacement file {} has no matching fields",
                            group.1.path
                        ))
                    })?;
                Ok::<_, Error>(reader.footer_rows())
            });
        }
        let rows = stream::iter(reads)
            .buffered(dataset.state.storage.io_parallelism())
            .try_collect()
            .await?;
        config = config.with_replacement_rows(rows);
    }
    if let Some(lineage) = load_attempt_lineage(dataset, &transaction.operation).await? {
        config = config.with_spilled_row_lineage(lineage);
    }
    Ok(config)
}

/// Applies `submitted` to `read`, the version it read, for
/// [`classify_failed_apply`]. The outer error means the replay could not be
/// prepared or built.
async fn replay_at_read_version(
    read: &Table,
    submitted: &Transaction,
    build_config: &ManifestBuildConfig,
    transaction_file: &str,
    read_manifest: &Arc<Manifest>,
    read_indices: &[IndexMetadata],
    hooks: CommitHooks<'_>,
) -> Result<std::result::Result<(), ApplyError>> {
    let parent = TableView {
        manifest: read_manifest,
        ..read.view()
    };
    let build_config = build_config_for_attempt(parent, submitted, build_config, hooks).await?;
    let prepared = prepare_attempt(
        read,
        parent.manifest,
        submitted,
        &build_config,
        FragReuseUpdate::None,
        hooks.index,
    )
    .await?;
    let replayed = submitted.build_manifest_prepared_or_apply_error(
        Some(parent.manifest),
        prepared,
        transaction_file,
        &build_config,
        Some(ReadVersionState {
            manifest: read_manifest,
            indices: read_indices,
        }),
    )?;
    Ok(replayed.map(|_| ()))
}

/// Decides how to report `rejected`, the latest version's
/// [`ApplyError::Rejected`] in `step`, given `replay`, the result of
/// [`replay_at_read_version`]. `commits` landed since the read, in version
/// order.
///
/// If the read version accepts the set, what committed since broke it, so it
/// is a retryable conflict. If the read version rejects it too, the set was
/// malformed and keeps its error. Any other replay failure is reported as
/// itself, since the set was never judged at its read version.
fn classify_failed_apply(
    rejected: Error,
    step: Option<usize>,
    replay: Result<std::result::Result<(), ApplyError>>,
    submitted: &Transaction,
    commits: &[(u64, Arc<Transaction>)],
    latest: u64,
) -> Error {
    match replay {
        Ok(Ok(())) => {
            let Operation::CompositeOperation(submitted) = &submitted.operation else {
                return rejected;
            };
            let commits: Vec<(u64, &Transaction)> = commits
                .iter()
                .map(|(version, transaction)| (*version, transaction.as_ref()))
                .collect();
            Error::retryable_commit_conflict_source(
                latest,
                conflict_resolver::message::replay_conflict_message(
                    step, submitted, &commits, &rejected,
                )
                .into(),
            )
        }
        Ok(Err(ApplyError::Rejected { .. })) => rejected,
        Ok(Err(replay_error)) => replay_error.into(),
        Err(replay_error) => replay_error,
    }
}

/// What an action-based transaction's attempt supplies for the fragment reuse
/// history: the history itself when it lives in an external file, which
/// applying the actions cannot read, and this build's notion of a usable
/// segment, which a trim judges coverage by. `None` for any other operation.
async fn composite_frag_reuse_update(
    dataset: &Table,
    transaction: &Transaction,
    index_hook: Option<&dyn CommitIndexHook>,
) -> Result<Option<FragReuseUpdate>> {
    if !matches!(transaction.operation, Operation::CompositeOperation(_)) {
        return Ok(None);
    }
    let history = crate::frag_reuse::preload_external_frag_reuse_history(dataset).await?;
    Ok(Some(FragReuseUpdate::Actions(Arc::new(
        lance_table::system_index::frag_reuse::FragReuseActionInputs {
            history,
            index_is_usable: index_usability(index_hook),
        },
    ))))
}

/// The IO a freshly built manifest still needs: an action-based history that
/// outgrew the inline limit moves to an external file. Keeping this behind one
/// await point keeps the commit loop's future under the `large_futures` limit.
async fn finish_built_manifest(
    dataset: &Table,
    transaction: &Transaction,
    indices: &mut [IndexMetadata],
) -> Result<()> {
    if matches!(transaction.operation, Operation::CompositeOperation(_)) {
        crate::frag_reuse::spill_frag_reuse_history(dataset, indices).await?;
    }
    Ok(())
}

fn manifest_inline_lsm_has_mem_wal(manifest: &Manifest) -> bool {
    let Some(lsm) = manifest.manifest_lsm.as_deref() else {
        return false;
    };
    if let lance_table::format::manifest_lsm::LsmSuperblockLocation::Inline(sb) = &lsm.superblock
        && sb.index_root.as_ref().is_some_and(|root| {
            root.inline_index_metadata
                .iter()
                .any(|idx| idx.name == lance_table::system_index::mem_wal::MEM_WAL_INDEX_NAME)
        })
    {
        return true;
    }
    lsm.index_l0_tail.iter().any(|entry| {
        matches!(
            &entry.payload,
            Some(pb::index_l0_entry::Payload::InlineDelta(delta))
                if delta.actions.iter().any(|action| {
                    action.index_key.starts_with(
                        lance_table::system_index::mem_wal::MEM_WAL_INDEX_NAME.as_bytes(),
                    )
                })
        )
    })
}

fn is_plain_lsm_auto_id_append(
    manifest: &Manifest,
    operation: &Operation,
    build_config: &ManifestBuildConfig,
) -> bool {
    manifest.is_lsm()
        && !manifest_inline_lsm_has_mem_wal(manifest)
        && (manifest.reader_feature_flags
            & (lance_table::feature_flags::FLAG_FRAGMENT_REUSE_INDEX
                | lance_table::feature_flags::FLAG_FRAG_REUSE_WITH_STABLE_ROW_IDS))
            == 0
        && build_config.migration_next_row_id().is_none()
        && !build_config.activate_non_reusable_field_ids()
        && matches!(
            operation,
            Operation::Append { fragments } if fragments.iter().all(|f| f.id == 0)
        )
}

/// Step one of a commit attempt (`Transaction::prepare_indices`): the index
/// list as read from the manifest current at this attempt, and the prepared
/// list an in-place column rewrite has already withdrawn or pruned. For such
/// a rewrite on a table with a tagged fragment reuse history the entry's
/// history is decoded here, once per attempt, so the preparation can walk
/// the lineage without guessing; other operations never interpret the
/// entry: an append, or a merge that only adds columns, must carry a
/// history a newer writer recorded through untouched. `frag_reuse` is what
/// the rebase settled about the entry for this attempt; for an action-based
/// transaction, which settles nothing beforehand, it is derived here. Nothing
/// flows back into `transaction`.
async fn prepare_attempt(
    dataset: &Table,
    prepare_manifest: &Manifest,
    transaction: &Transaction,
    build_config: &ManifestBuildConfig,
    frag_reuse: FragReuseUpdate,
    index_hook: Option<&dyn CommitIndexHook>,
) -> Result<PreparedIndices> {
    if is_plain_lsm_auto_id_append(prepare_manifest, &transaction.operation, build_config) {
        return transaction.prepare_indices(
            Some(prepare_manifest),
            Vec::new(),
            build_config,
            None,
            FragReuseUpdate::None,
        );
    }
    let frag_reuse = match frag_reuse {
        FragReuseUpdate::None => composite_frag_reuse_update(dataset, transaction, index_hook)
            .await?
            .unwrap_or_default(),
        settled => settled,
    };
    let indices = load_attempt_indices(dataset, &transaction.operation, index_hook).await?;
    // Same rewrite set the preparation withdraws from; nothing else interprets the entry.
    let rewrites = Transaction::rewritten_physical_columns(
        &transaction.operation,
        &prepare_manifest.schema,
        &prepare_manifest.fragments,
    );
    let rewrites_in_place = !rewrites.is_empty();
    // A deferred rewrite withdrawing an undeferrable segment's coverage walks
    // the history too, to find the retired sources that reach the rewritten
    // fragments.
    let withdraws_undeferrable = matches!(
        &frag_reuse,
        FragReuseUpdate::Rewrite(assembly) if !assembly.undeferrable_segments.is_empty()
    );
    let mut prepared_manifest = None;
    let ledger = if rewrites_in_place || withdraws_undeferrable {
        match indices
            .iter()
            .find(|index| lance_table::system_index::frag_reuse::metadata::is_tagged(index))
        {
            Some(entry) => {
                let ledger =
                    Arc::new(crate::frag_reuse::decode_frag_reuse_ledger(dataset, entry).await?);
                if prepare_manifest.is_lsm() && prepare_manifest.fragments.is_empty() {
                    let live_fragments = if let Some(cached) = dataset.view().cached_fragments() {
                        cached
                            .iter()
                            .map(|found| lance_table::format::Fragment::new(found.id))
                            .collect()
                    } else {
                        let undeferrable = match &frag_reuse {
                            FragReuseUpdate::Rewrite(assembly) => {
                                assembly.undeferrable_segments.as_slice()
                            }
                            _ => &[],
                        };
                        let rewritten_fields: HashSet<i64> = rewrites
                            .into_iter()
                            .flat_map(|(_, fields)| {
                                Transaction::with_descendants(&prepare_manifest.schema, fields)
                            })
                            .map(i64::from)
                            .collect();
                        let mut candidate_ids: Vec<u64> = indices
                            .iter()
                            .filter(|index| {
                                !lance_table::system_index::is_system_index(index)
                                    && (undeferrable.contains(&index.uuid)
                                        || index.dependency_fields().iter().any(|field| {
                                            rewritten_fields.contains(&i64::from(*field))
                                        }))
                            })
                            .filter_map(|index| index.fragment_bitmap.as_ref())
                            .flat_map(|bitmap| bitmap.iter().map(u64::from))
                            .collect();
                        candidate_ids.sort_unstable();
                        candidate_ids.dedup();
                        if candidate_ids.is_empty() {
                            Vec::new()
                        } else {
                            dataset
                                .view()
                                .load_fragments(&candidate_ids)
                                .await?
                                .into_iter()
                                .flatten()
                                .map(|found| lance_table::format::Fragment::new(found.id))
                                .collect()
                        }
                    };
                    let mut manifest = (*dataset.manifest).clone();
                    manifest.fragments = Arc::new(live_fragments);
                    prepared_manifest = Some(manifest);
                }
                Some(ledger)
            }
            None => None,
        }
    } else {
        None
    };
    let prepare_manifest = prepared_manifest.as_ref().unwrap_or(prepare_manifest);
    transaction.prepare_indices(
        Some(prepare_manifest),
        indices.as_ref().clone(),
        build_config,
        ledger,
        frag_reuse,
    )
}

pub(super) struct CachedCommit {
    transaction: Arc<Transaction>,
    pub(super) manifest: Arc<Manifest>,
    indices: Option<Arc<Vec<IndexMetadata>>>,
}

/// Map a branch check error after a manifest write was submitted.
///
/// `RefNotFound` means the branch was deleted or recreated and stays a
/// refusal. Any other failure leaves the commit outcome uncertain, so return
/// `CommitStatusUnknown` rather than a plain error after the manifest may have
/// landed.
pub(super) fn map_branch_error_after_publish(version: u64, error: Error) -> Error {
    match error {
        error @ Error::RefNotFound { .. } => error,
        error => Error::commit_status_unknown_source(version, Box::new(error)),
    }
}

pub(super) async fn ensure_branch_exists_after_publish(
    dataset: &Table,
    version: u64,
) -> Result<()> {
    dataset
        .view()
        .ensure_branch_exists()
        .await
        .map_err(|error| map_branch_error_after_publish(version, error))
}

/// Cache the publication and run the auto-cleanup hook once the commit succeeds.
#[allow(clippy::too_many_arguments)]
pub(super) async fn record_successful_commit(
    dataset: &Table,
    storage: &Storage,
    transaction: &Transaction,
    manifest: &Manifest,
    location: &ManifestLocation,
    indices: Vec<IndexMetadata>,
    skip_auto_cleanup: bool,
    lifecycle_hook: Option<&dyn CommitLifecycleHook>,
) -> Result<CachedCommit> {
    ensure_branch_exists_after_publish(dataset, manifest.version).await?;
    let cached_transaction = Arc::new(transaction.clone());
    let cached_manifest = Arc::new(manifest.clone());
    if let Some(key) = ManifestTransactionKey::new(storage, location) {
        dataset
            .state
            .metadata_cache
            .insert_with_key(&key, cached_transaction.clone())
            .await;
    }

    let manifest_key = crate::caches::ManifestKey {
        version: location.version,
        e_tag: location.e_tag.as_deref(),
    };
    dataset
        .state
        .metadata_cache
        .insert_with_key(&manifest_key, cached_manifest.clone())
        .await;
    dataset
        .state
        .session
        .record_cached_manifest_version(&dataset.state.uri, location.version);
    // Leave unreadable timestamps to the manifest reader. The decoder must be
    // able to narrow the stored u64 and reconstruct the timestamp.
    let cached_indices = if !indices.is_empty()
        && indices.iter().all(|index| {
            index.created_at.is_none_or(|created_at| {
                let millis = created_at.timestamp_millis();
                millis >= 0 && DateTime::from_timestamp_millis(millis).is_some()
            })
        }) {
        let key = IndexMetadataKey {
            version: manifest.version,
            store_identity: &dataset.state.storage.store_prefix,
            e_tag: location.e_tag.as_deref(),
        };
        let contract = CoveringContract::of(manifest);
        let indices = Arc::new(
            indices
                .into_iter()
                .map(|index| index.into_stored_shape(contract))
                .collect::<Vec<_>>(),
        );
        dataset
            .index_cache()
            .insert_with_key(&key, indices.clone())
            .await;
        Some(indices)
    } else {
        None
    };

    if !skip_auto_cleanup && let Some(hook) = lifecycle_hook {
        hook.after_commit(dataset, manifest).await;
    }
    ensure_branch_exists_after_publish(dataset, manifest.version).await?;
    Ok(CachedCommit {
        transaction: cached_transaction,
        manifest: cached_manifest,
        indices: cached_indices,
    })
}

/// Best-effort removal of `_indices/{uuid}` directories a commit call minted
/// before its manifest write was confirmed not to have landed.
///
/// Only call this when every manifest write was confirmed lost and the caller
/// owns the directories. A retry mints new UUIDs (see [`ReclaimOnLoss`]).
///
/// The latest manifest is re-read first as defense in depth. The candidates
/// are UUIDs generated by this call, so no other writer should reference
/// them, but a mistake in collecting candidates or in opting a caller in
/// must not remove a live index.
/// If that read fails, nothing is removed: leaving an orphaned directory for
/// GC is always safer than deleting a referenced one.
async fn cleanup_minted_index_dirs(dataset: &Table, storage: &Storage, candidates: &HashSet<Uuid>) {
    if candidates.is_empty() {
        return;
    }
    let location = match dataset
        .state
        .commit_handler
        .resolve_latest_location(&dataset.state.base, &dataset.state.storage)
        .await
    {
        Ok(location) => location,
        Err(error) => {
            log::warn!(
                "Failed to resolve the latest version while reclaiming index directories from a \
                 failed commit; leaving them for GC: {error}"
            );
            return;
        }
    };
    // Read without touching the dataset caches: loading a manifest through
    // `Table` also decodes its inline transaction into the session cache,
    // which would replace the caller's in-memory transaction for that version.
    let manifest = match read_manifest(&dataset.state.storage, &location.path, location.size).await
    {
        Ok(manifest) => manifest,
        Err(error) => {
            log::warn!(
                "Failed to read the latest manifest while reclaiming index directories from a \
                 failed commit; leaving them for GC: {error}"
            );
            return;
        }
    };
    let referenced = match read_manifest_indexes(&dataset.state.storage, &location, &manifest).await
    {
        Ok(indices) => indices
            .into_iter()
            .map(|index| index.uuid)
            .collect::<HashSet<_>>(),
        Err(error) => {
            log::warn!(
                "Failed to read the index list of the latest manifest while reclaiming index \
                 directories from a failed commit; leaving them for GC: {error}"
            );
            return;
        }
    };
    for uuid in candidates.difference(&referenced) {
        let path = dataset.indices_dir().join(uuid.to_string());
        // A missing directory is the normal case: a fragment reuse entry, for
        // instance, is inline and never writes a directory.
        if let Err(error) = storage.remove_dir_all(path.clone()).await
            && !matches!(error, lance_io::storage::Error::NotFound { .. })
        {
            log::warn!(
                "Failed to reclaim index directory '{}' from a failed commit; leaving it for \
                 GC: {}",
                path,
                error
            );
        }
    }
}

/// Whether a failed commit may reclaim the index directories its transaction
/// minted before the commit was attempted.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ReclaimOnLoss {
    /// Leave every minted directory for dataset GC.
    ///
    /// This is the only safe choice for a caller that may retry the same
    /// transaction, because its index UUIDs keep pointing at those
    /// directories across attempts.
    #[default]
    None,
    /// Remove the minted `_indices/{uuid}` directories once the commit is
    /// verified not to have landed. Only for callers that minted them inside
    /// the call and rebuild them (with fresh UUIDs) on a retry.
    MintedIndexDirs,
}

/// Publication evidence for one attached transaction, across all its retries.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum ManifestPublication {
    #[default]
    NotPublished,
    Unknown,
    Published(u64),
}

/// Tracks publication and the index directories created across rebases.
#[derive(Debug, Default)]
struct CommitAttemptState {
    /// Directories minted by this call, from the input transaction and every
    /// rebased transaction.
    uuids: HashSet<Uuid>,
    /// Rows the committed Delete removed that no earlier version had removed.
    newly_deleted_rows: Option<u64>,
    publication: ManifestPublication,
    #[cfg(feature = "metrics")]
    manifest_submissions: u32,
    #[cfg(feature = "metrics")]
    retry_exhaustion: Option<&'static str>,
}

/// The index UUIDs whose directories `operation` minted for its caller. Only
/// ids that differ from an existing index are included: a remap can decide to
/// keep the original instead of writing a new directory.
fn minted_index_uuids(operation: &Operation) -> Vec<Uuid> {
    match operation {
        Operation::Rewrite {
            rewritten_indices,
            frag_reuse_index,
            ..
        } => rewritten_indices
            .iter()
            .filter(|index| index.new_id != index.old_id)
            .map(|index| index.new_id)
            .chain(frag_reuse_index.iter().map(|index| index.uuid))
            .collect(),
        Operation::CreateIndex { new_indices, .. } => new_indices
            .iter()
            .filter(|index| index.base_id.is_none())
            .map(|index| index.uuid)
            .collect(),
        _ => Vec::new(),
    }
}

/// Options for [`commit_transaction`].
pub struct CommitTransactionOptions<'a> {
    pub build_config: &'a ManifestBuildConfig,
    pub commit_config: &'a CommitConfig,
    pub retry_timeout: Duration,
    pub manifest_naming_scheme: ManifestNamingScheme,
    pub affected_rows: Option<&'a RowAddrTreeMap>,
    inserted_row_count: Option<u64>,
    append_idempotency_key: Option<AppendIdempotencyKey<'a>>,
    pub expected_latest_version: Option<u64>,
    /// Whether this commit is a tagged fragment-reuse-index trim derived by the
    /// maintenance path against the current manifest entry (`FragReuseUpdate::Trim`).
    pub tagged_frag_reuse_trim: bool,
    reclaim_on_loss: ReclaimOnLoss,
    allow_overwrite_rebase: bool,
    pending_data_uploads: Option<lance_io::object_writer::PendingSinglePutCollector>,
    read_snapshot: Option<&'a super::ReadSnapshot>,
    pub(super) restore_source: Option<&'a Table>,
    pub(super) publication: Option<&'a mut ManifestPublication>,
}

impl<'a> CommitTransactionOptions<'a> {
    pub fn new(
        build_config: &'a ManifestBuildConfig,
        commit_config: &'a CommitConfig,
        manifest_naming_scheme: ManifestNamingScheme,
    ) -> Self {
        Self {
            build_config,
            commit_config,
            retry_timeout: default_commit_retry_timeout(),
            manifest_naming_scheme,
            affected_rows: None,
            inserted_row_count: None,
            append_idempotency_key: None,
            expected_latest_version: None,
            tagged_frag_reuse_trim: false,
            reclaim_on_loss: ReclaimOnLoss::None,
            allow_overwrite_rebase: false,
            pending_data_uploads: None,
            read_snapshot: None,
            restore_source: None,
            publication: None,
        }
    }

    pub(crate) fn with_pending_data_uploads(
        mut self,
        pending: Option<lance_io::object_writer::PendingSinglePutCollector>,
    ) -> Self {
        self.pending_data_uploads = pending;
        self
    }

    pub fn with_retry_timeout(mut self, retry_timeout: Duration) -> Self {
        self.retry_timeout = retry_timeout;
        self
    }

    pub fn with_affected_rows(mut self, affected_rows: Option<&'a RowAddrTreeMap>) -> Self {
        self.affected_rows = affected_rows;
        self
    }

    pub(super) fn with_inserted_row_count(mut self, count: Option<u64>) -> Self {
        self.inserted_row_count = count;
        self
    }

    pub(crate) fn with_append_idempotency_key(
        mut self,
        key: Option<AppendIdempotencyKey<'a>>,
    ) -> Self {
        self.append_idempotency_key = key;
        self
    }

    pub fn with_expected_latest_version(mut self, version: u64) -> Self {
        self.expected_latest_version = Some(version);
        self
    }

    /// Set the ownership policy for index directories on a verified commit loss.
    pub fn with_reclaim_on_loss(mut self, reclaim_on_loss: ReclaimOnLoss) -> Self {
        self.reclaim_on_loss = reclaim_on_loss;
        self
    }

    pub(super) fn with_allow_overwrite_rebase(mut self, allow_overwrite_rebase: bool) -> Self {
        self.allow_overwrite_rebase = allow_overwrite_rebase;
        self
    }

    /// The snapshot that the committed table was checked out from.
    pub(super) fn with_read_snapshot(mut self, snapshot: Option<&'a super::ReadSnapshot>) -> Self {
        self.read_snapshot = snapshot;
        self
    }

    pub fn with_tagged_frag_reuse_trim(mut self) -> Self {
        self.tagged_frag_reuse_trim = true;
        self
    }
}

/// The source of the retryable conflict a conditional commit reports when
/// another writer committed first: the latest version had moved past the
/// expected one, or the handler reported the target version taken. A write
/// that failed on its own reports its error as the source instead.
#[derive(Debug)]
pub struct ConcurrentVersion(String);

impl ConcurrentVersion {
    pub fn conflict(version: u64, message: String) -> Error {
        Error::retryable_commit_conflict_source(version, Box::new(Self(message)))
    }

    /// Whether `error` is a conditional commit's loss to another writer.
    pub fn caused(error: &Error) -> bool {
        matches!(
            error.find_root(),
            Error::RetryableCommitConflict { source, .. }
                if source.downcast_ref::<Self>().is_some()
        )
    }
}

impl std::fmt::Display for ConcurrentVersion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ConcurrentVersion {}

/// The first commit attempt plus the configured number of retries, capped at `u32::MAX`.
pub fn commit_attempt_budget(commit_config: &CommitConfig) -> u32 {
    commit_config.num_retries.saturating_add(1)
}

/// The history check required by a clustering allocation from a reusable-ID
/// read version. It remains fixed even if a concurrent commit activates IDs.
enum ClusteringIdentityFence {
    Named(lance_core::datatypes::Schema),
    Actions,
}

fn clustering_identity_fence(
    read_version_dataset: &Table,
    transaction: &Transaction,
    build_config: &ManifestBuildConfig,
) -> Option<ClusteringIdentityFence> {
    if read_version_dataset.manifest.uses_non_reusable_field_ids() {
        return None;
    }
    if build_config.allocates_clustering_definitions(&read_version_dataset.manifest) {
        return Some(ClusteringIdentityFence::Named(
            read_version_dataset.schema().clone(),
        ));
    }
    match &transaction.operation {
        Operation::CompositeOperation(operation)
            if operation.iter_actions().any(|action| {
                matches!(action, Action::AddClustering(clustering)
                if clustering.columns().iter().any(|column| column.committed().is_some()))
            }) =>
        {
            Some(ClusteringIdentityFence::Actions)
        }
        _ => None,
    }
}

pub(super) fn ensure_same_table(dataset: &Table, observed: &Manifest) -> Result<()> {
    let expected = dataset.manifest();
    ensure_same_table_uuid(
        dataset.uri(),
        (expected.version, expected.table_uuid),
        (observed.version, observed.table_uuid),
    )
}

/// Refuse a commit that read one table and would write to another. Each side is
/// a version and the table UUID it carries.
pub(super) fn ensure_same_table_uuid(
    uri: &str,
    (expected_version, expected): (u64, Option<Uuid>),
    (observed_version, observed): (u64, Option<Uuid>),
) -> Result<()> {
    if expected != observed {
        let message = format!(
            "Cannot commit across a change in table identity: version {expected_version} has table_uuid {expected:?}, version {observed_version} has table_uuid {observed:?}"
        );
        if expected.is_some() && observed.is_some() {
            return Err(Error::dataset_not_found(uri, message.into()));
        }
        return Err(Error::RefConflict { message });
    }
    Ok(())
}

pub(super) fn validate_commit_progress(dataset: &Table, location: &ManifestLocation) -> Result<()> {
    let base = dataset.manifest_location();
    // Both the attached version and the V1 to V2 migration are monotonic.
    let version_regressed =
        !is_detached_version(dataset.version_id()) && location.version < dataset.version_id();
    let scheme_regressed = base.naming_scheme == ManifestNamingScheme::V2
        && location.naming_scheme == ManifestNamingScheme::V1;
    if version_regressed || scheme_regressed {
        return Err(Error::RefConflict {
            message: format!(
                "Cannot verify table identity: manifest regressed from {:?} version {} to {:?} version {}",
                base.naming_scheme,
                dataset.version_id(),
                location.naming_scheme,
                location.version
            ),
        });
    }
    Ok(())
}

/// Validate a head that we did not already load during rebase.
async fn validate_commit_location(
    dataset: &Table,
    storage: &Storage,
    location: &ManifestLocation,
) -> Result<()> {
    validate_commit_progress(dataset, location)?;
    let base = dataset.manifest_location();
    // ETags are comparable only for the same object. A rewrite can change
    // the ETag without changing the table, so confirm against the stored UUID.
    if location.version == dataset.version_id()
        && location.path == base.path
        && let (Some(previous), Some(current)) = (&base.e_tag, &location.e_tag)
        && strong_etag(previous)
        && strong_etag(current)
        && !etags_match(storage.scheme(), previous, current)
    {
        let head = read_manifest(storage, &location.path, location.size).await?;
        validate_manifest_location(dataset, location, &head)?;
        ensure_can_write_manifest(&head)?;
        ensure_same_table(dataset, &head)?;
    }
    Ok(())
}

/// What [`check_commit_window`] checked a transaction against.
struct CommitWindow<'a> {
    /// The latest table the checks covered.
    dataset: Table,
    /// The rebase to finish against `dataset`.
    rebase: TransactionRebase<'a>,
    other_transactions: Vec<(u64, Arc<Transaction>)>,
    latest_location: Option<ManifestLocation>,
}

/// Checks `transaction` against every version committed after `dataset` by
/// the ordinary conflict rules. Writes nothing.
#[allow(clippy::too_many_arguments)]
async fn check_commit_window<'a>(
    original_dataset: &Table,
    dataset: &Table,
    read_version_dataset: &Table,
    read_version: u64,
    transaction: Transaction,
    affected_rows: Option<&'a RowAddrTreeMap>,
    inserted_row_count: Option<u64>,
    append_idempotency_key: Option<AppendIdempotencyKey<'_>>,
    identity_fence: Option<&ClusteringIdentityFence>,
    registered: Option<Vec<ManifestLocation>>,
) -> Result<CommitWindow<'a>> {
    let checked_since = dataset.manifest.clone();
    let source = if append_idempotency_key.is_some() {
        TransactionReadSource::Storage
    } else {
        TransactionReadSource::SessionCache
    };
    // V1 already includes the base to detect naming migrations. An ordered
    // listing sees it for free, but probing a V2 base by hint can add a HEAD.
    let include_base = dataset.manifest_location().naming_scheme == ManifestNamingScheme::V1
        || !uses_version_hint(&dataset.state.storage);
    let since_version = checked_since
        .version
        .saturating_sub(u64::from(include_base));
    let previous = dataset;
    let (dataset, other_transactions, latest_location) =
        load_and_sort_new_transactions_with_location(previous, source, registered, since_version)
            .await?;

    match &latest_location {
        Some(location) if location.version == checked_since.version => {
            validate_commit_location(&dataset, &dataset.state.storage, location).await?;
        }
        Some(_) => ensure_same_table(original_dataset, &dataset.manifest)?,
        None if include_base => {
            return Err(Error::RefConflict {
                message: format!(
                    "Cannot verify table identity: no manifest at or after version {}",
                    checked_since.version
                ),
            });
        }
        None => {}
    }
    ensure_can_write_manifest(&dataset.manifest)?;

    // See if we can retry the commit. Try to account for all
    // transactions that have been committed since the read_version.
    // Use small amount of backoff to handle transactions that all
    // started at exact same time better.

    let mut rebase = TransactionRebase::for_commit_attempt(
        original_dataset,
        previous,
        transaction,
        affected_rows,
        (!other_transactions.is_empty()).then_some(read_version_dataset),
        inserted_row_count,
    )
    .await?;
    if !other_transactions.is_empty() {
        rebase = rebase
            .with_read_version_dataset(read_version_dataset)
            .await?;
    }
    rebase.load_current_lineage(&dataset).await?;
    let seen = other_transactions
        .iter()
        .map(|(version, _)| *version)
        .collect::<HashSet<_>>();
    if is_detached_version(dataset.manifest.version) {
        return Err(Error::internal(format!(
            "commit catch-up resolved detached version {} as latest version; \
             detached versions cannot be part of the main version history",
            dataset.manifest.version
        )));
    }
    let missing = (checked_since.version + 1..=dataset.manifest.version)
        .filter(|version| !seen.contains(version))
        .collect::<Vec<_>>();
    if let Some(key) = append_idempotency_key {
        if let Some(version) = key.committed_version(&other_transactions) {
            original_dataset.view().ensure_branch_exists().await?;
            return Err(Error::append_already_committed(version));
        }
        if !missing.is_empty() {
            return Err(Error::commit_conflict_source(
                dataset.manifest.version,
                format!(
                    "Cannot check append idempotency because the transaction history is \
                     missing at versions {missing:?}"
                )
                .into(),
            ));
        }
    }
    rebase.check_missing_versions(
        &missing,
        dataset.manifest.version,
        read_version_dataset.schema(),
        dataset.schema(),
    )?;
    rebase
        .check_missing_index_changes(&missing, read_version_dataset, &dataset)
        .await?;
    // A retry's window starts after its previous attempt, so it would
    // miss the moves recorded there; not tracking only costs coverage.
    if checked_since.version == read_version && missing.is_empty() {
        rebase.track_moved_files();
    }
    // A cleaned-up version may have replaced a key field; an identity
    // window with a hole cannot be judged, so it is refused.
    if identity_fence.is_some() && !missing.is_empty() {
        return Err(Error::commit_conflict_source(
            dataset.manifest.version,
            format!(
                "versions {missing:?} between this submission's read version and the \
                 latest were cleaned up, so the field identity of its clustering keys \
                 cannot be checked; reload the table and rebuild the list"
            )
            .into(),
        ));
    }

    match identity_fence {
        Some(ClusteringIdentityFence::Named(read_schema)) => {
            for (other_version, other_transaction) in other_transactions.iter() {
                conflict_resolver::refuse_field_identity_change(
                    read_schema,
                    other_transaction,
                    *other_version,
                )?;
            }
        }
        Some(ClusteringIdentityFence::Actions) => {
            // Explicit actions retain changes later undone. The endpoint check
            // also catches implicit schema changes, such as blob promotion.
            let changed_at = other_transactions
                .iter()
                .find_map(|(version, transaction)| {
                    Footprint::of(transaction, &checked_since)
                        .changes_schema()
                        .then_some(*version)
                })
                .or_else(|| {
                    (checked_since.schema != dataset.manifest.schema
                        || checked_since.schema.metadata != dataset.manifest.schema.metadata)
                        .then_some(dataset.manifest.version)
                });
            if let Some(version) = changed_at {
                return Err(Error::retryable_commit_conflict_source(
                    version,
                    "AddClustering cannot replay committed keys from a reusable-field-ID \
                     read version across a schema change; reload the table and rebuild \
                     the definition"
                        .into(),
                ));
            }
        }
        None => {}
    }
    // The cutover records a step for history but makes no logical edits.
    // Including it in a named operation's conflict checks would turn disjoint
    // row and overlay changes into a whole-window conflict. Keep the complete
    // history for version checks, idempotency and pending action sets.
    let named_across_upgrade = !checked_since.is_lsm()
        && dataset.manifest.is_lsm()
        && !matches!(rebase.operation(), Operation::CompositeOperation(_));
    let committed: Vec<(u64, &Transaction)> = other_transactions
        .iter()
        .filter(|(_, tx)| {
            !named_across_upgrade
                || !matches!(&tx.operation, Operation::CompositeOperation(op) if op.iter_actions().next().is_none())
        })
        .map(|(version, transaction)| (*version, transaction.as_ref()))
        .collect();
    // check_missing_versions ensured no commit up to `dataset` is missing,
    // which an action set's window check relies on.
    let needs_lsm_window_fragments = (checked_since.is_lsm() || dataset.manifest.is_lsm())
        && (matches!(rebase.operation(), Operation::CompositeOperation(_))
            || committed
                .iter()
                .any(|(_, tx)| matches!(tx.operation, Operation::CompositeOperation(_))));
    if needs_lsm_window_fragments {
        let mut frag_ids = Footprint::operation_fragment_ids(rebase.operation());
        for (_, tx) in &committed {
            frag_ids.extend(Footprint::operation_fragment_ids(&tx.operation));
        }
        frag_ids.sort_unstable();
        frag_ids.dedup();
        let reader = dataset.lsm_reader();
        let load = async |manifest: &Manifest| {
            if !manifest.is_lsm() {
                return Ok::<_, Error>(None);
            }
            encoding::lookup_fragments(&reader, manifest, &frag_ids)
                .await
                .map(Some)
        };
        let (since_fragments, latest_fragments) =
            futures::try_join!(load(&checked_since), load(&dataset.manifest))?;
        rebase.check_txns_with_fragments(
            &checked_since,
            &dataset.manifest,
            &committed,
            since_fragments,
            latest_fragments,
        )?;
    } else {
        rebase.check_txns(&checked_since, &dataset.manifest, &committed)?;
    }
    // After the pairwise checks, so that a conflict with a transaction that
    // can still be read keeps its own error.
    rebase.check_missing_config_changes(
        &missing,
        &read_version_dataset.manifest,
        &dataset.manifest,
    )?;
    Ok(CommitWindow {
        dataset,
        rebase,
        other_transactions,
        latest_location,
    })
}

/// Checks `transaction`, read from `dataset`, against every version
/// committed since by the rules [`commit_transaction`] applies before it
/// rebases, and returns the latest table those checks covered. Writes
/// nothing.
pub async fn check_versions_since_read(
    dataset: &Table,
    transaction: &Transaction,
    build_config: &ManifestBuildConfig,
) -> Result<Table> {
    if dataset.manifest.version != transaction.read_version {
        return Err(Error::internal(format!(
            "the versions since read version {} must be checked from that version, not {}",
            transaction.read_version, dataset.manifest.version
        )));
    }
    let mut current = dataset.clone();
    let history = prepare_managed_history(&mut current).await?;
    let identity_fence = clustering_identity_fence(&current, transaction, build_config);
    let window = check_commit_window(
        &current,
        &current,
        &current,
        transaction.read_version,
        transaction.clone(),
        None,
        None,
        None,
        identity_fence.as_ref(),
        history,
    )
    .await?;
    Ok(window.dataset)
}

/// Statistics a commit produces that only the conflict resolver can compute.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CommitStats {
    /// For a Delete, the rows this commit removed that no earlier version had
    /// removed. `None` when the transaction was not a Delete or no rebase ran;
    /// in both cases the caller's own count already equals this value.
    pub newly_deleted_rows: Option<u64>,
}

/// Attempt to commit a transaction, with retries and conflict resolution.
pub async fn commit_transaction(
    dataset: &Table,
    storage: &Storage,
    commit_handler: &dyn CommitHandler,
    transaction: &Transaction,
    options: CommitTransactionOptions<'_>,
    hooks: CommitHooks<'_>,
) -> Result<(Manifest, ManifestLocation)> {
    let (manifest, location, _) = commit_transaction_with_stats(
        dataset,
        storage,
        commit_handler,
        transaction,
        options,
        hooks,
    )
    .await?;
    Ok((manifest, location))
}

/// [`commit_transaction`], also returning what the resolver counted while
/// rebasing.
pub async fn commit_transaction_with_stats(
    dataset: &Table,
    storage: &Storage,
    commit_handler: &dyn CommitHandler,
    transaction: &Transaction,
    mut options: CommitTransactionOptions<'_>,
    hooks: CommitHooks<'_>,
) -> Result<(Manifest, ManifestLocation, CommitStats)> {
    let reclaim = options.reclaim_on_loss;
    let publication = options.publication.take();
    let pending_guard = options.pending_data_uploads.clone();
    let mut attempt = CommitAttemptState {
        uuids: minted_index_uuids(&transaction.operation)
            .into_iter()
            .collect(),
        ..Default::default()
    };
    let result = Box::pin(commit_transaction_inner(
        dataset,
        storage,
        commit_handler,
        transaction,
        options,
        hooks,
        &mut attempt,
    ))
    .await;
    if result.is_err()
        && let Some(pending) = pending_guard
    {
        let _ = pending.wait_all().await;
    }
    if let Some(publication) = publication {
        *publication = attempt.publication;
    }
    if result.is_err()
        && reclaim == ReclaimOnLoss::MintedIndexDirs
        && attempt.publication == ManifestPublication::NotPublished
    {
        cleanup_minted_index_dirs(dataset, storage, &attempt.uuids).await;
    }
    #[cfg(feature = "metrics")]
    if attempt.manifest_submissions > 0 {
        let outcome = if result.is_ok() {
            "success"
        } else {
            attempt.retry_exhaustion.unwrap_or("error")
        };
        metrics::histogram!("lance_manifest_commit_retries", "outcome" => outcome)
            .record(f64::from(attempt.manifest_submissions - 1));
    }
    result.map(|(manifest, location)| {
        (
            manifest,
            location,
            CommitStats {
                newly_deleted_rows: attempt.newly_deleted_rows,
            },
        )
    })
}

fn log_manifest_retry_exhausted(
    reason: &str,
    attempts: u32,
    versions_advanced: u64,
    retry_start: Instant,
) {
    log::info!(
        target: MANIFEST_COMMIT_LOG_TARGET,
        "Manifest commit conflict retries exhausted reason={reason} attempts={attempts} \
         versions_advanced={versions_advanced} elapsed_ms={}",
        retry_start.elapsed().as_millis()
    );
}

pub(super) fn ensure_prepared_on_published(transaction: &Transaction) -> Result<()> {
    if transaction.read_version == lance_table::format::STAGED_VERSION {
        return Err(Error::invalid_input(format!(
            "Transaction {} was prepared on an uncommitted staged dataset. Prepare it on a committed dataset",
            transaction.uuid
        )));
    }
    Ok(())
}

/// Inputs needed for a single attempt. A plan is bound to one parent only.
pub(super) enum CommitPlan {
    Flat,
    Sparse,
    Schema(Arc<Manifest>),
    Composite(Arc<Manifest>),
    FullRewrite(Arc<Manifest>),
    IndexChanges,
    Header,
    Restore(u64),
}

impl CommitPlan {
    pub(super) async fn for_attempt(
        table: &Table,
        operation: &Operation,
        build_config: &ManifestBuildConfig,
    ) -> Result<Self> {
        if let Operation::Restore { version } = operation {
            return Ok(Self::Restore(*version));
        }
        if !table.manifest.is_lsm() {
            return Ok(Self::Flat);
        }
        if build_config.migration_next_row_id().is_some()
            || build_config.activate_non_reusable_field_ids()
        {
            return Ok(Self::FullRewrite(
                encoding::hydrate_logical_manifest(table).await?,
            ));
        }
        Ok(match operation {
            Operation::Append { .. }
            | Operation::Delete { .. }
            | Operation::DataOverlay { .. }
            | Operation::DataReplacement { .. }
            | Operation::Update { .. }
            | Operation::Rewrite { .. }
            | Operation::ReserveFragments { .. } => {
                if Transaction::operation_promotes_blob_v2(&table.manifest.schema, operation)? {
                    Self::FullRewrite(encoding::hydrate_logical_manifest(table).await?)
                } else {
                    Self::Sparse
                }
            }
            Operation::Project { .. } | Operation::Merge { .. } => {
                Self::Schema(encoding::hydrate_logical_manifest(table).await?)
            }
            Operation::CompositeOperation(_) => {
                Self::Composite(encoding::hydrate_logical_manifest(table).await?)
            }
            Operation::CreateIndex { new_indices, .. } => {
                if CoveringContract::of(&table.manifest) == CoveringContract::Suffix
                    && new_indices
                        .iter()
                        .any(IndexMetadata::requires_independent_contract)
                {
                    Self::FullRewrite(encoding::hydrate_logical_manifest(table).await?)
                } else {
                    Self::IndexChanges
                }
            }
            Operation::UpdateMemWalState { .. } => Self::IndexChanges,
            Operation::UpdateConfig { config_updates, .. } => {
                if encoding::update_config_requires_full_inventory(
                    &table.manifest,
                    config_updates.as_ref(),
                    build_config,
                ) {
                    Self::FullRewrite(encoding::hydrate_logical_manifest(table).await?)
                } else {
                    Self::Header
                }
            }
            Operation::UpdateBases { .. } => Self::Header,
            // The replacement contains every output file. Only the parent's
            // schema and watermarks are needed to prepare it.
            Operation::Overwrite { .. } => Self::FullRewrite(Arc::new(encoding::logical_manifest(
                &table.manifest,
                Arc::default(),
            ))),
            Operation::Restore { .. } => unreachable!(),
            Operation::Clone { .. } => {
                return Err(Error::internal(
                    "Clone operation should not enter build_manifest.".to_string(),
                ));
            }
            Operation::CompactMetadata { .. } | Operation::Unknown { .. } => {
                return Err(Error::not_supported(format!(
                    "Operation '{}' is not yet supported on Manifest LSM tables",
                    operation.name()
                )));
            }
        })
    }

    pub(super) fn parent<'a>(&'a self, dataset: &'a Table) -> TableView<'a> {
        match self {
            Self::Schema(manifest) | Self::Composite(manifest) | Self::FullRewrite(manifest) => {
                TableView {
                    manifest,
                    ..dataset.view()
                }
            }
            _ => dataset.view(),
        }
    }

    pub(super) async fn for_detached_version(
        &self,
        dataset: &Table,
        version: u64,
    ) -> Result<Option<Self>> {
        // A detached child can draw a lower sequence number than its parent.
        // It needs a standalone root because L0 entries must increase.
        if version > dataset.version_id()
            || matches!(self, Self::Flat | Self::Restore(_) | Self::FullRewrite(_))
        {
            return Ok(None);
        }
        Ok(Some(Self::FullRewrite(match self {
            Self::Schema(parent) | Self::Composite(parent) => Arc::clone(parent),
            _ => encoding::hydrate_logical_manifest(dataset).await?,
        })))
    }
}

pub(super) struct RebaseContext<'a> {
    read: &'a Table,
    indices: &'a [IndexMetadata],
    submitted: &'a Transaction,
    build_config: &'a ManifestBuildConfig,
    committed: &'a [(u64, Arc<Transaction>)],
    operation: &'a Operation,
    restore_source: &'a Table,
}

pub(super) struct CommitAttempt<'a> {
    pub(super) dataset: &'a Table,
    pub(super) storage: &'a Storage,
    pub(super) commit_handler: &'a dyn CommitHandler,
    pub(super) transaction: &'a Transaction,
    pub(super) target_version: u64,
    pub(super) transaction_file: &'a str,
    pub(super) config: &'a ManifestBuildConfig,
    pub(super) hooks: CommitHooks<'a>,
    pub(super) rebase: Option<RebaseContext<'a>>,
}

/// Full manifests and deltas have different sealing obligations. An LSM root
/// with no inline fragments is never a complete manifest for validation.
enum PreparedLayout {
    Full(Box<Manifest>),
    Delta(Box<LsmCommitDelta>, Option<Box<Manifest>>),
}

impl CommitAttempt<'_> {
    async fn apply(
        &self,
        plan: &CommitPlan,
        frag_reuse: FragReuseUpdate,
        read: Option<ReadVersionState<'_>>,
    ) -> Result<(PreparedLayout, Vec<IndexMetadata>)> {
        let parent = plan.parent(self.dataset);
        let prepared = prepare_attempt(
            self.dataset,
            parent.manifest,
            self.transaction,
            self.config,
            frag_reuse,
            self.hooks.index,
        )
        .await?;
        let recompute = self.rebase.is_some() && self.dataset.manifest.writer_version.is_none();
        if matches!(plan, CommitPlan::Sparse) {
            let (mut delta, indices) = Box::pin(self.transaction.build_lsm_delta(
                &self.dataset.manifest,
                &self.dataset.lsm_reader(),
                prepared,
                self.transaction_file,
                self.config,
                read,
                |fragments| migrate_fragment_stats(self.dataset, fragments, recompute),
            ))
            .await?;
            if self.rebase.is_none() {
                delta.version = self.target_version;
            }
            return Ok((PreparedLayout::Delta(Box::new(delta), None), indices));
        }

        // Rebased actions must validate against the original read snapshot.
        // Preserve it for replay if applying against the landing parent fails.
        let rebased = self
            .rebase
            .as_ref()
            .filter(|ctx| ctx.read.version_id() != parent.version_id());
        let read_manifest = if matches!(self.transaction.operation, Operation::Overwrite { .. }) {
            // Replacement discards the old indices and files, even on retry.
            Arc::clone(parent.manifest)
        } else if let Some(ctx) = rebased {
            encoding::hydrate_logical_manifest(ctx.read).await?
        } else {
            Arc::clone(parent.manifest)
        };
        let read = read.map(|state| ReadVersionState {
            manifest: &read_manifest,
            indices: state.indices,
        });
        let built = self.transaction.build_manifest_prepared_or_apply_error(
            Some(parent.manifest),
            prepared,
            self.transaction_file,
            self.config,
            read,
        )?;
        let (mut checked, mut indices) = match (built, rebased) {
            (Err(ApplyError::Rejected { error, step }), Some(ctx)) => {
                let replay = Box::pin(replay_at_read_version(
                    ctx.read,
                    ctx.submitted,
                    ctx.build_config,
                    self.transaction_file,
                    &read_manifest,
                    ctx.indices,
                    self.hooks,
                ))
                .await;
                return Err(classify_failed_apply(
                    error,
                    step,
                    replay,
                    ctx.submitted,
                    ctx.committed,
                    parent.version_id(),
                ));
            }
            (built, _) => built.map_err(Error::from)?,
        };
        finish_built_manifest(self.dataset, self.transaction, &mut indices).await?;
        if matches!(plan, CommitPlan::Flat | CommitPlan::FullRewrite(_)) {
            if self.dataset.manifest.is_lsm() {
                checked.fragments =
                    populate_missing_data_file_sizes(self.dataset, checked.fragments).await?;
            }
            return Ok((PreparedLayout::Full(Box::new(checked)), indices));
        }
        if matches!(plan, CommitPlan::Composite(_)) {
            let migrated =
                migrate_fragment_stats(self.dataset, Arc::clone(&checked.fragments), recompute)
                    .await?;
            if !Arc::ptr_eq(&checked.fragments, &migrated)
                && !checked
                    .fragments
                    .iter()
                    .map(|f| f.id)
                    .eq(migrated.iter().map(|f| f.id))
            {
                return Err(Error::internal(
                    "Migration changed the composite fragment write set",
                ));
            }
            checked.fragments = migrated;
            let has_explicit_schema_change = matches!(
                &self.transaction.operation,
                Operation::CompositeOperation(op) if Footprint::from(op).changes_schema()
            );
            let only_supported_header = checked.data_storage_format
                == self.dataset.manifest.data_storage_format
                && checked.config == self.dataset.manifest.config
                && checked.table_metadata == self.dataset.manifest.table_metadata
                && checked.base_paths == self.dataset.manifest.base_paths
                && checked.clustering == self.dataset.manifest.clustering
                && checked.branch == self.dataset.manifest.branch
                && checked.table_uuid == self.dataset.manifest.table_uuid
                && !has_explicit_schema_change;
            let implicit_blob_promotion = only_supported_header
                && (checked.schema != parent.manifest.schema
                    || checked.schema.metadata != parent.manifest.schema.metadata);
            let covering_contract_transition = only_supported_header
                && CoveringContract::of(&checked) != CoveringContract::of(&self.dataset.manifest);
            if implicit_blob_promotion || covering_contract_transition {
                checked.fragments =
                    populate_missing_data_file_sizes(self.dataset, checked.fragments).await?;
                return Ok((PreparedLayout::Full(Box::new(checked)), indices));
            }
        } else if matches!(plan, CommitPlan::Schema(_)) {
            checked.fragments =
                populate_missing_data_file_sizes(self.dataset, checked.fragments).await?;
        }
        let mut delta = self.transaction.build_lsm_delta_from_checked(
            &self.dataset.manifest,
            &parent.manifest.fragments,
            checked,
            self.config,
            matches!(plan, CommitPlan::Schema(_)),
        )?;
        if self.rebase.is_none() {
            delta.version = self.target_version;
        }
        Ok((PreparedLayout::Delta(Box::new(delta), None), indices))
    }

    pub(super) async fn stage(
        &self,
        plan: &CommitPlan,
        frag_reuse: FragReuseUpdate,
    ) -> Result<(Manifest, Vec<IndexMetadata>, PendingLsmUploads)> {
        let dataset = self.dataset;
        let tx = self.transaction;
        let version = self.target_version;
        let skip_indices = matches!(plan, CommitPlan::Sparse)
            && is_plain_lsm_auto_id_append(&dataset.manifest, &tx.operation, self.config);
        // Only a rebasing commit has a read snapshot that can prove index coverage.
        let read = self.rebase.as_ref().map(|ctx| ReadVersionState {
            manifest: &ctx.read.manifest,
            indices: ctx.indices,
        });
        let timestamp = self
            .config
            .timestamp_nanos()
            .unwrap_or_else(|| self.hooks.timestamp_nanos());
        let (mut result, mut indices) = match plan {
            CommitPlan::Flat
            | CommitPlan::Sparse
            | CommitPlan::Schema(_)
            | CommitPlan::Composite(_)
            | CommitPlan::FullRewrite(_) => Box::pin(self.apply(plan, frag_reuse, read)).await?,
            CommitPlan::IndexChanges => {
                let (delta, indices) = encoding::prepare_index_changes(
                    dataset,
                    tx,
                    version,
                    self.transaction_file,
                    self.config,
                    frag_reuse,
                    read,
                    timestamp,
                )
                .await?;
                (PreparedLayout::Delta(Box::new(delta), None), indices)
            }
            CommitPlan::Header => {
                let (delta, header) = encoding::prepare_header(
                    dataset,
                    tx,
                    version,
                    self.transaction_file,
                    self.config,
                    read,
                    timestamp,
                )?;
                (
                    PreparedLayout::Delta(Box::new(delta), Some(Box::new(header))),
                    dataset.load_index_metadata().await?.as_ref().clone(),
                )
            }
            CommitPlan::Restore(target) => {
                let held = self
                    .rebase
                    .as_ref()
                    .map_or(dataset, |ctx| ctx.restore_source);
                let (manifest, indices) = super::transactions::restore_manifest(
                    held,
                    dataset,
                    self.storage,
                    self.commit_handler,
                    *target,
                    self.config,
                    self.transaction_file,
                )
                .await?;
                (PreparedLayout::Full(Box::new(manifest)), indices)
            }
        };
        if let PreparedLayout::Full(manifest) = &mut result {
            manifest.version = version;
            let recompute = self.rebase.is_some() && dataset.manifest.writer_version.is_none();
            migrate_manifest(dataset, manifest, recompute).await?;
            seal_manifest_after_migration(plan.parent(dataset).manifest, manifest, &tx.operation)?;
        }

        // Coverage recovery can change a segment while retaining its UUID.
        // Finish it before deriving any index delta from the final entries.
        if !skip_indices {
            let recovered =
                finalize_index_coverage(dataset, &tx.operation, &mut indices, self.hooks.index)
                    .await?;
            Transaction::withdraw_coverage_invalidated_after_build(
                &mut indices,
                &recovered,
                version,
            )?;
        }
        let mut pending = PendingLsmUploads::default();
        let manifest = match result {
            PreparedLayout::Full(mut manifest) if dataset.manifest.is_lsm() => {
                // Derive mixed-version flags while the actual files are in scope.
                lance_table::feature_flags::validate_data_overlay_files(&manifest)?;
                finalize_manifest_storage_version(&mut manifest)?;
                Box::pin(cutover_flat_to_lsm(
                    self.storage,
                    &dataset.state.base,
                    &manifest,
                    &indices,
                    version,
                    manifest
                        .timestamp_nanos
                        .max(dataset.manifest.timestamp_nanos),
                    &LsmConfig::default(),
                ))
                .await?
            }
            PreparedLayout::Full(manifest) => *manifest,
            PreparedLayout::Delta(delta, header) => {
                let (mut manifest, uploads) = Box::pin(encoding::encode_changes(
                    dataset,
                    self.storage,
                    *delta,
                    (!skip_indices).then_some(indices.as_slice()),
                    tx.tag.clone(),
                    version,
                ))
                .await?;
                if self.rebase.is_some() {
                    pending = uploads;
                } else if !uploads.is_empty() {
                    uploads
                        .put_all(
                            self.storage,
                            &dataset.state.base,
                            Some(dataset.lsm_reader().cache()),
                        )
                        .await?;
                }
                if let Some(header) = header {
                    manifest.config = header.config;
                    manifest.table_metadata = header.table_metadata;
                    manifest.clustering = header.clustering;
                    manifest.base_paths = header.base_paths;
                }
                manifest
            }
        };
        if !skip_indices {
            let (operation, snapshot) = match &self.rebase {
                Some(ctx) => (
                    ctx.operation,
                    ReadSnapshot::Loaded {
                        dataset: ctx.read,
                        indices: ctx.indices,
                    },
                ),
                None => (
                    &tx.operation,
                    ReadSnapshot::Version {
                        base: dataset,
                        version: tx.read_version,
                    },
                ),
            };
            validate_frag_reuse_history(operation, dataset, snapshot, &manifest, &indices).await?;
            validate_new_segments(
                self.hooks.index,
                dataset,
                &tx.operation,
                &manifest,
                &indices,
            )
            .await?;
        }
        Ok((manifest, indices, pending))
    }
}

// None of these files make the transaction visible. Wait for every PUT,
// even on failure, before deleting anything or attempting the manifest CAS.
async fn write_commit_inputs(
    dataset: &Table,
    storage: &Storage,
    file: &str,
    transaction: &pb::Transaction,
    pending: PendingLsmUploads,
) -> Result<()> {
    let base = &dataset.state.base;
    let has_txn = !file.is_empty();
    if pending.is_empty() {
        return if has_txn {
            put_transaction_file(storage, base, file, transaction).await
        } else {
            Ok(())
        };
    }
    let pending_paths: Vec<lance_io::storage::Path> = pending
        .relative_paths()
        .into_iter()
        .map(|rel| join_relative_path(base, &rel))
        .collect::<Result<Vec<_>>>()?;
    let reader = dataset.lsm_reader();
    let (uploads, sidecar) = futures::join!(
        pending.put_all_raw(storage, base, Some(reader.cache())),
        async {
            if has_txn {
                put_transaction_file(storage, base, file, transaction).await
            } else {
                Ok(())
            }
        }
    );
    if uploads.is_err() || sidecar.is_err() {
        // A failed PUT can still have created its uniquely named object.
        if has_txn {
            cleanup_transaction_file(storage, base, file).await;
        }
        for path in pending_paths {
            if let Err(err) = storage.delete(&path).await {
                log::warn!("Failed to clean up unpublished LSM commit input '{path}': {err}");
            }
        }
    }
    uploads?;
    sidecar
}

async fn commit_transaction_inner(
    dataset: &Table,
    storage: &Storage,
    commit_handler: &dyn CommitHandler,
    transaction: &Transaction,
    options: CommitTransactionOptions<'_>,
    hooks: CommitHooks<'_>,
    attempt: &mut CommitAttemptState,
) -> Result<(Manifest, ManifestLocation)> {
    let CommitTransactionOptions {
        build_config,
        commit_config,
        retry_timeout,
        mut manifest_naming_scheme,
        affected_rows,
        inserted_row_count,
        append_idempotency_key,
        expected_latest_version,
        tagged_frag_reuse_trim,
        allow_overwrite_rebase,
        pending_data_uploads,
        read_snapshot,
        restore_source,
        ..
    } = options;
    let restore_source = restore_source.unwrap_or(dataset);
    commit_handler.check_can_commit()?;
    // Direct callers can supply a distinct publication handler. Only a
    // reader bound to the same catalog can select its commit history.
    if let Some(reader) = dataset.state.commit_handler.version_tag_resolver() {
        crate::table::validate_commit_handler(reader, commit_handler)?;
    } else if commit_handler.version_tag_resolver().is_some() {
        return Err(Error::invalid_input(
            "A managed commit requires a catalog reader",
        ));
    }
    // The next attached version follows the one the transaction read. A
    // detached version has no place in the history to follow, so this is the
    // caller's mistake rather than an exhausted version space.
    ensure_prepared_on_published(transaction)?;
    if is_detached_version(transaction.read_version) {
        return Err(Error::invalid_input(format!(
            "cannot commit on top of detached version {}: detached versions are not part of \
             the dataset's history. Commit the change as detached to build on it, or restore \
             the detached version to make it the latest version first",
            transaction.read_version
        )));
    }
    if append_idempotency_key.is_some()
        && (expected_latest_version.is_some() || build_config.disable_transaction_file())
    {
        return Err(Error::invalid_input(
            "append idempotency requires conflict resolution and transaction files",
        ));
    }
    dataset.view().ensure_branch_exists().await?;
    // Only the supplied storage is guaranteed to use the current WriteParams.
    let read_version = transaction.read_version;
    let mut target_version = read_version + 1;
    let original_dataset = dataset.clone();
    // Read-side locations are authoritative for publication only when both
    // bindings match; callers may override the write handler or store.
    let reuse_read_location = std::ptr::eq(commit_handler, dataset.state.commit_handler.as_ref())
        && std::ptr::eq(storage, dataset.state.storage.as_ref());
    let conditional_commit = expected_latest_version.is_some();
    if let Some(expected) = expected_latest_version
        && expected != read_version
    {
        return Err(Error::invalid_input(format!(
            "expected latest version {expected} does not match the transaction read version \
             {read_version}"
        )));
    }

    // read_version sometimes defaults to zero for overwrite.
    // If num_retries is zero, we are in "strict overwrite" mode unless a
    // decision loop narrowed a non-zero caller budget down to its last attempt.
    // Strict overwrites are not subject to any sort of automatic conflict resolution.
    let strict_overwrite = matches!(transaction.operation, Operation::Overwrite { .. })
        && commit_config.num_retries == 0
        && !allow_overwrite_rebase;
    let mut dataset =
        if dataset.manifest.version != read_version && (read_version != 0 || strict_overwrite) {
            // If the dataset version is not the same as the read version, we need to
            // checkout the read version.
            let checked_out = dataset.checkout_version(read_version).await?;
            ensure_same_table(dataset, &checked_out.manifest)?;
            checked_out
        } else {
            // If the dataset version is the same as the read version, we can use it directly.
            dataset.clone()
        };

    // A strict overwrite skips rebase but still allocates stable row IDs
    // from its read version.
    let mut registered = prepare_managed_history(&mut dataset).await?;
    let original_dataset = if registered.is_some() {
        dataset.clone()
    } else {
        original_dataset
    };

    // The version this transaction read, captured before the retry loop moves
    // `dataset` forward. MemWAL index catch-up is derived from it: an index
    // covering every fragment live here holds every row compaction had copied
    // in by then. Fragment reuse history refusals are classified against it,
    // never against a rebased read version.
    //
    // The Arc is kept rather than cloned out: `load_all_indices` returns shared
    // cached data, so the common case is a cache hit rather than a read.
    let read_version_dataset = dataset.clone();
    let skip_read_version_indices = is_plain_lsm_auto_id_append(
        &read_version_dataset.manifest,
        &transaction.operation,
        build_config,
    );
    let read_version_indices = if skip_read_version_indices {
        Arc::new(Vec::new())
    } else {
        load_attempt_indices(&read_version_dataset, &transaction.operation, hooks.index).await?
    };
    if let Some(index_hook) = hooks.index {
        index_hook
            .prepare_new_segments(&read_version_dataset, transaction)
            .await;
    }
    let submitted_transaction = transaction;
    let row_write = affected_rows.is_some()
        && matches!(
            &transaction.operation,
            Operation::Update { .. } | Operation::Delete { .. }
        );
    let mut transaction = transaction.clone();
    // What a rewrite on a tagged fragment reuse history assembled for the
    // attempt; handed to the manifest build, never written back into
    // `transaction`.
    let mut tagged_rewrite = None;

    let num_attempts = if conditional_commit {
        1
    } else {
        commit_attempt_budget(commit_config)
    };
    let mut backoff = SlotBackoff::default();
    // `retry_timeout` bounds the conflict-retry phase, which starts once the
    // first attempt has caught up with the versions committed since
    // `read_version`. A long-running writer (index build, compaction) on a
    // write-heavy table can be thousands of versions behind, and that initial
    // catch-up is work the commit must do however many retries it gets.
    let mut retry_start: Option<Instant> = None;

    // An allocating clustering submission from a reusable-id snapshot: judge
    // every transaction in its window for field-identity changes; see
    // `refuse_field_identity_change`. Decided from the version the transaction
    // read, not from the handle it was submitted through, which may already
    // be at a later, activated version.
    let identity_fence =
        clustering_identity_fence(&read_version_dataset, &transaction, build_config);

    // What committed since the read version, kept across attempts so an
    // action set the latest version rejects can say what landed in between.
    let mut committed_since_read: Vec<(u64, Arc<Transaction>)> = Vec::new();

    while backoff.attempt() < num_attempts {
        let mut latest_location = None;
        if backoff.attempt() > 0 && !strict_overwrite {
            registered = prepare_managed_history(&mut dataset).await?;
        }
        // We are pessimistic here and assume there may be other transactions
        // we need to check for. We could be optimistic here and blindly
        // attempt to commit, giving faster performance for sequence writes and
        // slower performance for concurrent writes. But that makes the fast path
        // faster and the slow path slower, which makes performance less predictable
        // for users. So we always check for other transactions.
        if let Some(expected_version) = expected_latest_version {
            ensure_can_write_manifest(&dataset.manifest)?;
            let registered_head = registered.as_ref().and_then(|r| r.first());
            let location = if let Some(head) = registered_head {
                head.clone()
            } else {
                commit_handler
                    .resolve_latest_location(&dataset.state.base, storage)
                    .await?
            };
            if location.version != expected_version {
                return Err(ConcurrentVersion::conflict(
                    expected_version,
                    format!(
                        "latest version advanced from the expected {expected_version} to {} \
                         before the conditional commit could be applied",
                        location.version
                    ),
                ));
            }
            // The registered head pins the version even if the writer overrides
            // the reader's bindings. Only use a write-side location for publication.
            if registered_head.is_none() || reuse_read_location {
                validate_commit_location(&dataset, storage, &location).await?;
                latest_location = Some(location);
            }
        } else if !strict_overwrite {
            let checked_since = dataset.manifest.version;
            let window = check_commit_window(
                &original_dataset,
                &dataset,
                &read_version_dataset,
                read_version,
                transaction,
                affected_rows,
                inserted_row_count,
                append_idempotency_key,
                identity_fence.as_ref(),
                registered.take(),
            )
            .await;
            // A replacement table can reuse the same path and version numbers. Only
            // interpret newer versions, or retry, if the original is still there.
            if let Some(snapshot) = read_snapshot
                && (backoff.attempt() > 0
                    || !window
                        .as_ref()
                        .is_ok_and(|window| window.dataset.manifest.version == read_version))
            {
                snapshot.recheck_main(&read_version_dataset).await?;
            }
            let CommitWindow {
                dataset: loaded_dataset,
                mut rebase,
                other_transactions,
                latest_location: location,
            } = window?;
            dataset = loaded_dataset;
            latest_location = location.filter(|_| reuse_read_location);

            if matches!(
                submitted_transaction.operation,
                Operation::CompositeOperation(_)
            ) {
                committed_since_read.extend(
                    other_transactions
                        .iter()
                        .map(|(version, transaction)| (*version, transaction.clone())),
                );
            }

            if row_write && checked_since != read_version && !other_transactions.is_empty() {
                rebase.recheck_fragment_removals(submitted_transaction);
            }
            let (rebased, assembly, newly_deleted_rows) =
                rebase.finish_with_stats(&dataset, hooks.index).await?;
            // A later attempt can skip the deletion-vector merge once the
            // rebased transaction already carries the merged file. Keep the
            // count an earlier attempt computed instead of clearing it.
            if newly_deleted_rows.is_some() {
                attempt.newly_deleted_rows = newly_deleted_rows;
            }
            transaction = rebased;
            // Restamping or trimming v0 fragment reuse history can spill details under a new UUID.
            attempt
                .uuids
                .extend(minted_index_uuids(&transaction.operation));
            if let Some(assembly) = assembly.as_ref() {
                attempt.uuids.insert(assembly.entry.uuid);
            }
            tagged_rewrite = assembly;
        } else {
            ensure_can_write_manifest(&dataset.manifest)?;
        }

        // Migration can rename manifests without advancing the version, leaving
        // idle writers' cached V1 locations stale. Reuse catch-up's authoritative
        // location when possible. Strict overwrites skip catch-up and must look
        // up the latest location, since their historical manifest may be pruned.
        // Keep an observed V2 scheme across retries: migration is one-way.
        if manifest_naming_scheme == ManifestNamingScheme::V1 {
            manifest_naming_scheme = match latest_location {
                Some(location) => location.naming_scheme,
                None => {
                    let location = commit_handler
                        .resolve_latest_location(&dataset.state.base, storage)
                        .await?;
                    validate_commit_location(&dataset, storage, &location).await?;
                    location.naming_scheme
                }
            };
        }
        let attempt_start = Instant::now();
        let retry_start = *retry_start.get_or_insert(attempt_start);

        // Merge preserves fields from the read version; Overwrite replaces all
        // fields. Allocate new IDs above the latest high-water mark.
        // Each attempt remaps its own copy of the
        // staged files, so a retry never mistakes a provisional ID for a field
        // introduced by a concurrent commit.
        // Keep the per-attempt copy out of the commit future's inline state.
        let mut attempt_transaction = Box::new(transaction.clone());
        let plan = CommitPlan::for_attempt(&dataset, &transaction.operation, build_config).await?;
        // Canonicalization, validation and apply must agree on the live files.
        // Keep the physical snapshot for index I/O, delta encoding and publication.
        let parent = plan.parent(&dataset);
        canonicalize_non_reusable_field_ids(
            Some(parent.manifest),
            &mut attempt_transaction.operation,
            Some(read_version_dataset.schema()),
        )?;
        validate_operation(Some(parent.manifest), &attempt_transaction.operation)?;

        // Recomputed every attempt: the rebase above may have rewritten the
        // transaction.
        let pb_transaction = pb::Transaction::try_from(attempt_transaction.as_ref())?;
        let inline_transaction = hooks.inlines_transaction(
            pb_transaction.encoded_len(),
            build_config.disable_transaction_file(),
        )?;
        // Classified from the operation itself. Reading it back off the inline
        // copy would tie the verdict to the payload size instead.
        let may_change_schema = operation_may_change_schema(&pb_transaction);

        // Only the name is needed until publication: the manifest records it,
        // but nothing reads the file before the manifest that names it is
        // written. Writing it just before that point means a refusal by any
        // check in between leaves nothing behind to clean up.
        let current_transaction_file = if !build_config.disable_transaction_file() {
            new_transaction_file_name(&pb_transaction)
        } else {
            String::new()
        };
        let transaction_file = current_transaction_file.as_str();

        target_version = dataset.manifest.version + 1;
        if is_detached_version(target_version) {
            return Err(Error::internal(
                "more than 2^63 versions have been created and so regular version numbers are appearing as 'detached' versions.",
            ));
        }
        // Build an up-to-date manifest from the transaction and current
        // manifest: prepare the index list against this attempt's manifest
        // first, then build from the prepared result.
        let mut attempt_build_config =
            build_config_for_attempt(parent, &attempt_transaction, build_config, hooks).await?;
        if matches!(identity_fence, Some(ClusteringIdentityFence::Actions))
            && expected_latest_version.is_none()
            && !strict_overwrite
        {
            // Every retry checked its complete window using the original read
            // mode. Bind the accumulated proof to the exact build versions.
            attempt_build_config = attempt_build_config
                .with_verified_clustering_schema(read_version, dataset.manifest.version);
        }
        let frag_reuse = match tagged_rewrite.take() {
            Some(assembly) => FragReuseUpdate::Rewrite(assembly),
            None if tagged_frag_reuse_trim => FragReuseUpdate::Trim,
            None => FragReuseUpdate::None,
        };
        let staged = CommitAttempt {
            dataset: &dataset,
            storage,
            commit_handler,
            transaction: &attempt_transaction,
            target_version,
            transaction_file,
            config: &attempt_build_config,
            hooks,
            rebase: Some(RebaseContext {
                read: &read_version_dataset,
                indices: &read_version_indices,
                submitted: submitted_transaction,
                build_config,
                committed: &committed_since_read,
                operation: &transaction.operation,
                restore_source,
            }),
        };
        let (mut manifest, indices, pending) = Box::pin(staged.stage(&plan, frag_reuse)).await?;

        // Try to commit the manifest
        original_dataset.view().ensure_branch_exists().await?;
        if !current_transaction_file.is_empty() || !pending.is_empty() {
            write_commit_inputs(
                &dataset,
                storage,
                &current_transaction_file,
                &pb_transaction,
                pending,
            )
            .await?;
        }
        // Preserve `pending_data_uploads` across every retry attempt so a
        // custom `CommitHandler::commit_with_barrier` returning
        // `CommitConflict` without polling (or after partially polling) the
        // barrier can never cause a later retry to publish without waiting for
        // every deferred data PUT to succeed.
        let durability_barrier = pending_data_uploads.as_ref().map(|pending| {
            let pending = pending.clone();
            Box::pin(async move { pending.wait_all().await })
                as futures::future::BoxFuture<'static, Result<()>>
        });
        let prior_publication = attempt.publication;
        attempt.publication = ManifestPublication::Unknown;
        let mut submitted = false;
        let result = write_manifest_file_for_transaction_with_barrier(
            || dataset.state.to_storage(),
            storage,
            commit_handler,
            &dataset.state.base,
            &mut manifest,
            Some(&dataset.manifest),
            (!indices.is_empty()).then(|| indices.clone()),
            &attempt_build_config,
            manifest_naming_scheme,
            inline_transaction.then(|| pb_transaction.into()),
            &attempt_transaction,
            &mut submitted,
            None,
            may_change_schema,
            hooks,
            durability_barrier,
        )
        .await;
        let attempt_elapsed = attempt_start.elapsed();
        // A retry can fail before submission, including at the durability barrier.
        #[cfg(feature = "metrics")]
        if submitted && !conditional_commit && !strict_overwrite {
            attempt.manifest_submissions += 1;
        }
        let error = match result {
            Ok(manifest_location) => {
                ensure_branch_exists_after_publish(&original_dataset, manifest.version).await?;
                let cached = record_successful_commit(
                    &dataset,
                    storage,
                    &attempt_transaction,
                    &manifest,
                    &manifest_location,
                    indices,
                    commit_config.skip_auto_cleanup,
                    hooks.lifecycle,
                )
                .await?;
                attempt.publication = ManifestPublication::Published(manifest.version);
                if commit_handler.returns_written_manifest_etag()
                    && storage.same_backend(&dataset.state.storage)
                {
                    cache_catch_up_transaction(
                        &dataset,
                        &manifest_location,
                        cached.transaction,
                        Some(&cached.manifest),
                        cached.indices.as_ref(),
                    )
                    .await;
                }
                return Ok((manifest, manifest_location));
            }
            Err(error) if !submitted => {
                attempt.publication = prior_publication;
                cleanup_transaction_file(storage, &dataset.state.base, &current_transaction_file)
                    .await;
                return Err(error.into());
            }
            Err(error) => error,
        };

        // Even a reported conflict can be a lost acknowledgement of our PUT.
        let outcome = verify_commit_outcome(
            storage,
            commit_handler,
            &dataset.state.base,
            target_version,
            Some(manifest_naming_scheme),
            &attempt_transaction,
            append_idempotency_key.map(|key| (key, transaction_file)),
        )
        .await;
        // A replacement branch can reuse the same path and version number.
        // Only interpret the verification read for the original generation.
        ensure_branch_exists_after_publish(&original_dataset, target_version).await?;
        match outcome {
            CommitOutcome::Ours {
                manifest: committed_manifest,
                location,
            } => {
                let committed_manifest = *committed_manifest;
                record_successful_commit(
                    &dataset,
                    storage,
                    &attempt_transaction,
                    &committed_manifest,
                    &location,
                    indices,
                    commit_config.skip_auto_cleanup,
                    hooks.lifecycle,
                )
                .await?;
                attempt.publication = ManifestPublication::Published(committed_manifest.version);
                if let CommitError::OtherError(err) = error
                    && commit_handler.propagate_commit_error_after_success()
                {
                    return Err(err);
                }
                return Ok((committed_manifest, location));
            }
            CommitOutcome::Foreign { duplicate_append } => {
                if commit_handler.is_manifest_write_once() {
                    attempt.publication = prior_publication;
                    cleanup_transaction_file(
                        storage,
                        &dataset.state.base,
                        &current_transaction_file,
                    )
                    .await;
                }
                if duplicate_append {
                    if let Some(snapshot) = read_snapshot {
                        snapshot.recheck_main(&read_version_dataset).await?;
                    }
                    return Err(Error::append_already_committed(target_version));
                }
            }
            // A timed-out PUT may still finish after the verification read.
            CommitOutcome::Absent => {}
            CommitOutcome::Unknown => {
                let source: Box<dyn std::error::Error + Send + Sync> = match error {
                    CommitError::CommitConflict => {
                        "commit reported a conflict but the manifest at the target \
                        version could not be read back for verification"
                            .into()
                    }
                    CommitError::OtherError(err) => Box::new(err),
                };
                return Err(Error::commit_status_unknown_source(target_version, source));
            }
        };
        match error {
            CommitError::CommitConflict => {
                let attempts = backoff.attempt() + 1;

                if backoff.attempt() == 0 {
                    // We add 10% buffer here, to allow concurrent writes to complete.
                    // We pass the first attempt's time to the backoff so it's used
                    // as the unit for backoff time slots. The catch-up before the
                    // attempt and the verification and cleanup after it are
                    // excluded: they are not the window in which concurrent writers
                    // collide with this one.
                    // See SlotBackoff implementation for more details on how this works.
                    backoff = backoff.with_unit(slot_backoff_unit(attempt_elapsed));
                }

                let versions_advanced = dataset
                    .manifest
                    .version
                    .saturating_sub(read_version_dataset.manifest.version);
                if attempts < num_attempts {
                    let backoff_result = if retry_start.elapsed() > retry_timeout {
                        Err(timeout_error(retry_timeout, attempts))
                    } else {
                        let sleep_fut = tokio::time::sleep(backoff.next_backoff_within(
                            retry_timeout.saturating_sub(retry_start.elapsed()),
                            num_attempts - attempts,
                        ));
                        maybe_timeout(backoff.attempt(), retry_start, retry_timeout, sleep_fut)
                            .await
                    };
                    if let Err(error) = backoff_result {
                        let reason = "timeout";
                        #[cfg(feature = "metrics")]
                        {
                            attempt.retry_exhaustion = Some(reason);
                        }
                        log_manifest_retry_exhausted(
                            reason,
                            attempts,
                            versions_advanced,
                            retry_start,
                        );
                        return Err(error);
                    }
                    // A backoff that timed out did not advance to the next iteration.
                    log::debug!(
                        target: MANIFEST_COMMIT_LOG_TARGET,
                        "Manifest commit conflict retry attempts={attempts} \
                         versions_advanced={versions_advanced} elapsed_ms={}",
                        retry_start.elapsed().as_millis()
                    );
                    continue;
                }
                if !conditional_commit && !strict_overwrite {
                    let reason = "attempt_limit";
                    #[cfg(feature = "metrics")]
                    {
                        attempt.retry_exhaustion = Some(reason);
                    }
                    log_manifest_retry_exhausted(reason, attempts, versions_advanced, retry_start);
                }
                break;
            }
            CommitError::OtherError(err) => {
                if conditional_commit {
                    return Err(Error::retryable_commit_conflict_source(
                        target_version,
                        Box::new(err),
                    ));
                }
                return Err(err);
            }
        }
    }

    let message = format!(
        "Failed to commit the transaction after {} retries.",
        commit_config.num_retries
    );
    // A conditional commit makes one attempt and reaches this point only
    // after the handler reported the target version taken. Only report a
    // retryable version conflict when verification proved our manifest did
    // not land; otherwise a delayed write may still publish.
    if conditional_commit {
        if attempt.publication == ManifestPublication::NotPublished {
            Err(ConcurrentVersion::conflict(target_version, message))
        } else {
            Err(Error::commit_status_unknown_source(
                target_version,
                message.into(),
            ))
        }
    } else {
        Err(Error::commit_conflict_source(
            target_version,
            message.into(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CommitBuilder;
    use crate::test_util::test_commit_table;
    use lance_table::transaction::RewrittenIndex;
    use lance_table::transaction::action::{
        AddClustering, AlterField, CompositeOperation, FieldRef, UserStep,
    };
    use roaring::RoaringBitmap;
    #[rstest::rstest]
    #[tokio::test]
    async fn clustering_retry_keeps_the_original_field_identity_mode(
        #[values(false, true)] is_read_after_activation: bool,
    ) {
        let legacy = Arc::new(test_commit_table(0, 0).await);
        let cluster = |version, key| {
            Transaction::new_from_version(
                version,
                Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
                    "cluster",
                    vec![Action::AddClustering(
                        AddClustering::try_new(
                            0,
                            vec![FieldRef::Committed(key)],
                            "provider".into(),
                            1,
                        )
                        .unwrap(),
                    )],
                )])),
            )
        };
        let active = Arc::new(
            CommitBuilder::new(legacy.clone())
                .with_experimental_composite_operations(true)
                .execute(cluster(legacy.version_id(), 1))
                .await
                .unwrap(),
        );
        assert!(active.manifest.uses_non_reusable_field_ids());
        let read = if is_read_after_activation {
            active.clone()
        } else {
            legacy.clone()
        };
        let pending = cluster(read.version_id(), 0);
        let fence = clustering_identity_fence(&read, &pending, &ManifestBuildConfig::default());
        let window = check_commit_window(
            &read,
            &read,
            &read,
            read.version_id(),
            pending.clone(),
            None,
            None,
            None,
            fence.as_ref(),
            None,
        )
        .await
        .unwrap();
        assert_eq!(window.dataset.version_id(), active.version_id());

        CommitBuilder::new(active.clone())
            .with_experimental_composite_operations(true)
            .execute(Transaction::new_from_version(
                active.version_id(),
                Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
                    "rename",
                    vec![Action::AlterField(
                        AlterField::new(FieldRef::Committed(0)).with_name("renamed"),
                    )],
                )])),
            ))
            .await
            .unwrap();
        // The next attempt starts at the activated version, but its proof must
        // still enforce the mode of the snapshot the definition was built from.
        let result = check_commit_window(
            &read,
            &window.dataset,
            &read,
            read.version_id(),
            pending,
            None,
            None,
            None,
            fence.as_ref(),
            None,
        )
        .await;
        if is_read_after_activation {
            assert_eq!(
                result
                    .unwrap()
                    .dataset
                    .schema()
                    .field_by_id(0)
                    .unwrap()
                    .name,
                "renamed"
            );
        } else {
            let error = result.err().unwrap();
            assert!(
                matches!(error, Error::RetryableCommitConflict { version: 3, .. }),
                "{error:?}"
            );
            assert!(
                error.to_string().contains("across a schema change"),
                "{error}"
            );
        }
    }

    fn test_index_metadata(uuid: Uuid, base_id: Option<u32>) -> IndexMetadata {
        IndexMetadata {
            uuid,
            fields: vec![0],
            covering_fields: vec![],
            name: "test_index".to_string(),
            dataset_version: 1,
            fragment_bitmap: Some(RoaringBitmap::new()),
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        }
    }

    /// Only directories this transaction minted are candidates. A remap
    /// that keeps the original index and an index that replaces another one
    /// must not put either existing UUID in the set.
    #[test]
    fn test_minted_index_uuids_collects_only_new_ids() {
        let kept = Uuid::new_v4();
        let old = Uuid::new_v4();
        let remapped = Uuid::new_v4();
        let frag_reuse = Uuid::new_v4();
        let created = Uuid::new_v4();
        let replaced = Uuid::new_v4();
        let foreign = Uuid::new_v4();

        let operation = Operation::Rewrite {
            groups: vec![],
            rewritten_indices: vec![
                RewrittenIndex {
                    old_id: kept,
                    new_id: kept,
                    new_index_details: prost_types::Any::default(),
                    new_index_version: 0,
                    new_index_files: None,
                    new_minor_version: None,
                },
                RewrittenIndex {
                    old_id: old,
                    new_id: remapped,
                    new_index_details: prost_types::Any::default(),
                    new_index_version: 0,
                    new_index_files: None,
                    new_minor_version: None,
                },
            ],
            frag_reuse_index: Some(test_index_metadata(frag_reuse, None)),
        };
        assert_eq!(
            minted_index_uuids(&operation)
                .into_iter()
                .collect::<HashSet<_>>(),
            HashSet::from([remapped, frag_reuse])
        );

        let operation = Operation::CreateIndex {
            new_indices: vec![
                test_index_metadata(created, None),
                // Files of an imported index live in another base directory,
                // so this call did not mint one under `_indices`.
                test_index_metadata(foreign, Some(7)),
            ],
            removed_indices: vec![test_index_metadata(replaced, None)],
        };
        assert_eq!(minted_index_uuids(&operation), vec![created]);

        assert!(minted_index_uuids(&Operation::Append { fragments: vec![] }).is_empty());
    }

    fn submitted() -> Transaction {
        Transaction::new_from_version(
            1,
            Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
                "drop column 'b'",
                vec![],
            )])),
        )
    }

    #[test]
    fn test_a_failed_apply_its_read_version_accepts_is_a_conflict() {
        let classified = classify_failed_apply(
            Error::invalid_input("rejected at the latest version"),
            Some(0),
            Ok(Ok(())),
            &submitted(),
            &[],
            2,
        );

        assert!(
            matches!(
                classified,
                Error::RetryableCommitConflict { version: 2, .. }
            ),
            "{classified:?}"
        );
        assert!(
            classified
                .to_string()
                .contains("in step \"drop column 'b'\":"),
            "{classified}"
        );
    }

    #[rstest::rstest]
    #[case::rejected_at_read_too(
        Ok(Err(ApplyError::Rejected {
            error: Error::invalid_input("rejected at the read version"),
            step: None,
        })),
        "rejected at the latest version"
    )]
    #[case::unsupported_at_read(
        Ok(Err(ApplyError::Unsupported(Error::not_supported("stable row ids")))),
        "stable row ids"
    )]
    #[case::internal_at_read(Ok(Err(ApplyError::Internal(Error::internal("drifted")))), "drifted")]
    // For example, the read version's external fragment reuse history is missing.
    #[case::not_prepared(Err(Error::not_found("missing.binpb")), "missing.binpb")]
    fn test_a_failed_apply_otherwise_reports_its_own_error(
        #[case] replay: Result<std::result::Result<(), ApplyError>>,
        #[case] reported: &str,
    ) {
        let classified = classify_failed_apply(
            Error::invalid_input("rejected at the latest version"),
            Some(0),
            replay,
            &submitted(),
            &[],
            2,
        );

        assert!(
            !matches!(classified, Error::RetryableCommitConflict { .. })
                && classified.to_string().contains(reported),
            "{classified:?}"
        );
    }

    #[tokio::test]
    async fn commit_plan_schema_populates_missing_data_file_sizes_on_lsm() {
        use std::num::NonZero;

        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use lance_core::datatypes::Schema as LanceSchema;
        use lance_file::version::ConcreteFileVersion;
        use lance_table::format::{DataFile, pb};
        use lance_table::io::manifest_lsm::{LsmConfig, cutover_flat_to_lsm};

        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Int32Array::from(vec![1, 2, 3, 4]))],
        )
        .unwrap();
        let flat_table = crate::InsertBuilder::new(dir.as_str())
            .execute(vec![batch])
            .await
            .unwrap();
        let mut flat = (*flat_table.manifest).clone();
        for frag in Arc::make_mut(&mut flat.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = flat_table.state.base.child("data").child(df.path.as_str());
                    let sz = flat_table.state.storage.size(&path).await.unwrap();
                    df.file_size_bytes = NonZero::new(sz).into();
                }
            }
        }
        let cfg = LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            ..Default::default()
        };
        let lsm = cutover_flat_to_lsm(
            &flat_table.state.storage,
            &flat_table.state.base,
            &flat,
            &[],
            flat.version + 1,
            1_000,
            &cfg,
        )
        .await
        .unwrap();

        let mut lsm_table = flat_table.clone();
        lsm_table.manifest = Arc::new(lsm);

        // Write a dummy column file on disk and build an Operation::Merge fragment with file_size_bytes = None.
        let extra_bytes = vec![42u8; 321];
        let extra_path = lsm_table.state.base.child("data").child("extra_col.lance");
        lsm_table
            .state
            .storage
            .put(&extra_path, &extra_bytes)
            .await
            .unwrap();

        let mut merged_schema = LanceSchema::try_from(&ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("extra", DataType::Int32, true),
        ]))
        .unwrap();
        merged_schema.set_field_id(Some(-1));

        let mut merged_frag = flat.fragments[0].clone();
        merged_frag.files.push(DataFile::new(
            "extra_col.lance",
            vec![1],
            vec![0],
            ConcreteFileVersion::V2_2,
            None,
            None,
        ));

        let tx = Transaction::new(
            lsm_table.version_id(),
            Operation::Merge {
                fragments: vec![merged_frag],
                schema: merged_schema,
                preserves_nullability: true,
            },
            None,
        );
        let logical = encoding::hydrate_logical_manifest(&lsm_table)
            .await
            .unwrap();
        let build_cfg = ManifestBuildConfig::default();
        let attempt = CommitAttempt {
            dataset: &lsm_table,
            storage: &lsm_table.state.storage,
            commit_handler: lsm_table.state.commit_handler.as_ref(),
            transaction: &tx,
            target_version: lsm_table.version_id() + 1,
            transaction_file: "merge.txn",
            config: &build_cfg,
            hooks: CommitHooks::default(),
            rebase: None,
        };
        let (prepared, _indices) = attempt
            .apply(&CommitPlan::Schema(logical), FragReuseUpdate::None, None)
            .await
            .unwrap();
        let PreparedLayout::Delta(delta, _) = prepared else {
            panic!("expected PreparedLayout::Delta for CommitPlan::Schema");
        };
        assert_eq!(delta.frag_actions.len(), 1);
        let Some(pb::fragment_delta_action::Action::PatchDataFiles(patch)) =
            &delta.frag_actions[0].action
        else {
            panic!("expected PatchDataFiles action");
        };
        assert_eq!(patch.files.len(), 1);
        assert_eq!(patch.files[0].position, 1);
        let extra_file = patch.files[0].file.as_ref().unwrap();
        assert_eq!(extra_file.path, "extra_col.lance");
        assert_eq!(extra_file.file_size_bytes, extra_bytes.len() as u64);
    }

    #[tokio::test]
    async fn lsm_commit_builder_respects_flag_gate() {
        use std::num::NonZero;

        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use lance_table::io::commit::{ManifestNamingScheme, write_manifest_file_to_path};
        use lance_table::io::manifest_lsm::{LsmConfig, cutover_flat_to_lsm};

        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]));
        let batch =
            RecordBatch::try_new(arrow_schema, vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();
        let flat_table = crate::InsertBuilder::new(dir.as_str())
            .execute(vec![batch])
            .await
            .unwrap();
        let mut flat = (*flat_table.manifest).clone();
        for frag in Arc::make_mut(&mut flat.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = flat_table.state.base.child("data").child(df.path.as_str());
                    let sz = flat_table.state.storage.size(&path).await.unwrap();
                    df.file_size_bytes = NonZero::new(sz).into();
                }
            }
        }
        let mut lsm = cutover_flat_to_lsm(
            &flat_table.state.storage,
            &flat_table.state.base,
            &flat,
            &[],
            flat.version + 1,
            1_000,
            &LsmConfig::default(),
        )
        .await
        .unwrap();
        let v2_path = ManifestNamingScheme::V2.manifest_path(&flat_table.state.base, lsm.version);
        write_manifest_file_to_path(&flat_table.state.storage, &mut lsm, None, &v2_path, None)
            .await
            .unwrap();

        let mut lsm_table = flat_table.clone();
        lsm_table.manifest = Arc::new(lsm);

        let tx = Transaction::new(
            lsm_table.version_id(),
            Operation::Append { fragments: vec![] },
            None,
        );
        let res = crate::CommitBuilder::new(Arc::new(lsm_table))
            .execute(tx)
            .await;
        if lance_table::feature_flags::can_write_dataset(
            lance_table::feature_flags::FLAG_MANIFEST_LSM,
        ) {
            let committed = res.unwrap();
            assert!(committed.is_manifest_lsm());
            assert_eq!(committed.version_id(), 3);
        } else {
            let err = res.unwrap_err();
            assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
        }
    }

    #[rstest::rstest]
    #[case::fragment_spill(".sst")]
    #[case::transaction(".txn")]
    #[tokio::test]
    async fn failed_commit_input_never_publishes(#[case] suffix: &str) {
        use std::num::NonZero;
        use std::sync::Mutex;

        use arrow_array::{Int32Array, RecordBatch};
        use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use futures::stream::{BoxStream, StreamExt};
        use lance_io::storage::{
            BackendWrapper, CopyOptions, Error as StorageError, GetOptions, GetResult, ListResult,
            MultipartUpload, ObjectMeta, PaginatedListOptions, PaginatedListResult, Path,
            PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
            Result as OSResult, StorageBackend, StorageParams,
        };
        use lance_table::io::manifest_lsm::writer::prepare_lsm_commit_manifest;
        use lance_table::io::manifest_lsm::{
            LsmCommitDelta, LsmConfig, cutover_flat_to_lsm, make_upsert_frag_action,
        };

        #[derive(Debug)]
        struct InputFaultState {
            barrier: Mutex<Option<Arc<tokio::sync::Barrier>>>,
            fail_suffix: Mutex<Option<String>>,
            puts: Mutex<Vec<String>>,
            deletes: Mutex<Vec<String>>,
        }

        #[derive(Debug)]
        struct InputFaultStore {
            inner: Arc<dyn StorageBackend>,
            state: Arc<InputFaultState>,
        }

        impl std::fmt::Display for InputFaultStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "InputFaultStore({})", self.inner)
            }
        }

        #[async_trait::async_trait]
        impl StorageBackend for InputFaultStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> OSResult<PutResult> {
                let s = location.to_string();
                let barrier = self.state.barrier.lock().unwrap().clone();
                if let Some(b) = barrier {
                    self.state.puts.lock().unwrap().push(s.clone());
                    tokio::time::timeout(std::time::Duration::from_secs(3), b.wait())
                        .await
                        .expect("transaction and spill PUTs did not overlap");
                }
                if self
                    .state
                    .fail_suffix
                    .lock()
                    .unwrap()
                    .as_deref()
                    .is_some_and(|suf| s.ends_with(suf))
                {
                    return Err(StorageError::Generic {
                        store: "InputFaultStore",
                        source: format!("injected PUT failure on {s}").into(),
                    });
                }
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

            async fn rename_opts(
                &self,
                from: &Path,
                to: &Path,
                opts: RenameOptions,
            ) -> OSResult<()> {
                self.inner.rename_opts(from, to, opts).await
            }
        }

        #[derive(Debug)]
        struct InputFaultWrapper(Arc<InputFaultState>);

        impl BackendWrapper for InputFaultWrapper {
            fn wrap(
                &self,
                _store_prefix: &str,
                original: Arc<dyn StorageBackend>,
            ) -> Arc<dyn StorageBackend> {
                Arc::new(InputFaultStore {
                    inner: original,
                    state: Arc::clone(&self.0),
                })
            }
        }

        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let state = Arc::new(InputFaultState {
            barrier: Mutex::new(None),
            fail_suffix: Mutex::new(None),
            puts: Mutex::new(Vec::new()),
            deletes: Mutex::new(Vec::new()),
        });
        let arrow_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]));
        let batch = RecordBatch::try_new(
            arrow_schema,
            vec![Arc::new(Int32Array::from(vec![0, 1, 2, 3]))],
        )
        .unwrap();
        let flat_table = crate::InsertBuilder::new(dir.as_str())
            .with_params(&crate::WriteParams {
                store_params: Some(StorageParams {
                    backend_wrappers: vec![Arc::new(InputFaultWrapper(Arc::clone(&state)))],
                    ..Default::default()
                }),
                ..Default::default()
            })
            .execute(vec![batch])
            .await
            .unwrap();
        let mut flat = (*flat_table.manifest).clone();
        for frag in Arc::make_mut(&mut flat.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = flat_table.state.base.child("data").child(df.path.as_str());
                    let sz = flat_table.state.storage.size(&path).await.unwrap();
                    df.file_size_bytes = NonZero::new(sz).into();
                }
            }
        }
        let cfg = LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            ..Default::default()
        };
        let lsm = cutover_flat_to_lsm(
            &flat_table.state.storage,
            &flat_table.state.base,
            &flat,
            &[],
            flat.version + 1,
            1_000,
            &cfg,
        )
        .await
        .unwrap();

        let mut lsm_table = flat_table.clone();
        lsm_table.manifest = Arc::new(lsm);

        // Prepare a spilling fragment L0 pack without uploading it yet.
        let mut new_frag = flat.fragments[0].clone();
        new_frag.id = 1;
        let act = make_upsert_frag_action(None, &new_frag).unwrap();
        let size_bytes = new_frag
            .files
            .iter()
            .map(|f| f.file_size_bytes.get().unwrap().get() as i128)
            .sum();
        let delta = LsmCommitDelta {
            version: lsm_table.version_id() + 1,
            timestamp_nanos: 2_000,
            frag_actions: vec![act],
            frag_count_delta: 1,
            total_rows_delta: 4,
            data_files_delta: new_frag.files.len() as i64,
            data_file_bytes_delta: size_bytes,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(1),
            next_row_id: lsm_table.manifest.next_row_id,
            next_max_allocated_field_id: lsm_table.manifest.max_allocated_field_id,
            next_max_clustering_id: lsm_table.manifest.max_clustering_id,
            transaction_file: Some("overlap-test.txn".to_string()),
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        };
        let (_next_manifest, pending) = prepare_lsm_commit_manifest(
            &lsm_table.state.storage,
            &lsm_table.state.base,
            &lsm_table.lsm_reader(),
            &lsm_table.manifest,
            delta,
            &cfg,
        )
        .await
        .unwrap();
        assert_eq!(
            pending.frag_delta_packs.len(),
            1,
            "inline_l0_bytes=0 must produce one deferred spill pack"
        );
        let spill_rel = pending.frag_delta_packs[0]
            .pack_ref
            .object
            .as_ref()
            .unwrap()
            .relative_path
            .clone();

        // Arm a 2-party barrier so the test proves .sst and .txn PUTs overlap concurrently,
        // and inject a failure on `suffix`.
        *state.barrier.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(2)));
        *state.fail_suffix.lock().unwrap() = Some(suffix.to_string());
        let pb_tx = lance_table::format::pb::Transaction {
            read_version: lsm_table.version_id(),
            uuid: "overlap-test".to_string(),
            ..Default::default()
        };
        let err = write_commit_inputs(
            &lsm_table,
            &lsm_table.state.storage,
            "overlap-test.txn",
            &pb_tx,
            pending,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::IO { .. }), "{err:?}");
        assert!(err.to_string().contains("injected PUT failure"), "{err}");

        let puts = state.puts.lock().unwrap().clone();
        assert_eq!(puts.len(), 2, "{puts:?}");
        let deletes = state.deletes.lock().unwrap().clone();
        for ext in [".sst", ".txn"] {
            let key = puts.iter().find(|k| k.ends_with(ext)).unwrap();
            assert!(
                deletes.contains(key),
                "expected failed commit cleanup to delete {key}, got {deletes:?}"
            );
        }
        assert!(
            !std::path::Path::new(dir.as_str()).join(&spill_rel).exists(),
            "unpublished spill pack must be deleted"
        );
        assert!(
            !std::path::Path::new(dir.as_str())
                .join("_transactions/overlap-test.txn")
                .exists(),
            "unpublished transaction file must be deleted"
        );

        // Also prove a flush commit overlaps L1 .sst, external .sb, and .txn PUTs
        // concurrently (3-party barrier) and deletes all three if any PUT fails.
        let flush_cfg = LsmConfig {
            max_l0_entries: 1,
            ..cfg
        };
        let flush_delta = LsmCommitDelta {
            version: lsm_table.version_id() + 1,
            timestamp_nanos: 3_000,
            frag_actions: vec![make_upsert_frag_action(None, &new_frag).unwrap()],
            frag_count_delta: 1,
            total_rows_delta: 4,
            data_files_delta: new_frag.files.len() as i64,
            data_file_bytes_delta: size_bytes,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(1),
            next_row_id: lsm_table.manifest.next_row_id,
            next_max_allocated_field_id: lsm_table.manifest.max_allocated_field_id,
            next_max_clustering_id: lsm_table.manifest.max_clustering_id,
            transaction_file: Some("flush-overlap.txn".to_string()),
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        };
        let (_flush_manifest, flush_pending) = prepare_lsm_commit_manifest(
            &lsm_table.state.storage,
            &lsm_table.state.base,
            &lsm_table.lsm_reader(),
            &lsm_table.manifest,
            flush_delta,
            &flush_cfg,
        )
        .await
        .unwrap();
        assert_eq!(flush_pending.frag_delta_packs.len(), 1);
        assert!(flush_pending.superblock.is_some());
        let flush_rels = flush_pending.relative_paths();
        assert_eq!(flush_rels.len(), 2);

        state.puts.lock().unwrap().clear();
        state.deletes.lock().unwrap().clear();
        *state.barrier.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(3)));
        *state.fail_suffix.lock().unwrap() =
            Some(if suffix == ".sst" { ".sb" } else { suffix }.to_string());
        let err = write_commit_inputs(
            &lsm_table,
            &lsm_table.state.storage,
            "flush-overlap.txn",
            &pb_tx,
            flush_pending,
        )
        .await
        .unwrap_err();
        assert!(matches!(err, Error::IO { .. }), "{err:?}");
        let flush_puts = state.puts.lock().unwrap().clone();
        assert_eq!(flush_puts.len(), 3, "{flush_puts:?}");
        for rel in &flush_rels {
            assert!(
                !std::path::Path::new(dir.as_str()).join(rel).exists(),
                "unpublished flush file {rel} must be deleted"
            );
        }
        assert!(
            !std::path::Path::new(dir.as_str())
                .join("_transactions/flush-overlap.txn")
                .exists(),
            "unpublished flush transaction file must be deleted"
        );
    }
}
