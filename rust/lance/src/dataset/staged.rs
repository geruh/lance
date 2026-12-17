// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Experimental staged transactions.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use lance_datafusion::utils::StreamingWriteSource;
use lance_index::{IndexParams, IndexType};
use lance_table::format::is_detached_version;
use lance_table::io::commit::CommitHandler;
use lance_table::system_index::mem_wal::CompactedSsTable;
use lance_table::transaction::action::{
    Action, RowSelection, SelectedRows, UpdateCompactedSsTables,
};
use lance_table::transaction::{StagedChanges, StagedStep};
use lance_table_runtime::write::{
    AppendTarget, DeletionArtifacts, DeletionWriteOptions, write_uncommitted_append_fragments,
    write_uncommitted_append_stream,
};
use uuid::Uuid;

use super::write::{
    CommitArtifacts, DataFusionWriteSource, DeleteBuilder, WrittenFragments,
    into_runtime_write_params, seeds::LanceWriteSeedHook,
};
use super::{CommitBuilder, ManifestBuildConfig, Scanner, ReadState, WriteMode, WriteParams};
use crate::index::{IndexSegment, IndexSegmentBuilder};
use crate::index::loading::load_all_indices;
use crate::{Dataset, Error, Result};

mod merge_insert;
mod update;

pub use merge_insert::StagedMergeInsertBuilder;
pub use update::StagedUpdateBuilder;

/// An experimental append transaction committed as one dataset version.
///
/// Each append sees the base plus the appends before it. Appends that have not
/// been scanned can rebase over concurrent commits, though a concurrent legacy
/// `Append` still conflicts until `CompositeOperation` rebases over it.
/// [`Self::scan`] pins the
/// base, and [`Self::commit`] then requires that version to still be the
/// latest, so the row ids and addresses the scanner returned stay valid. That
/// commit gets one attempt. A commit with no staged appends returns the base
/// snapshot and does not check for a newer version. Retries reuse the files
/// already written.
///
/// A failed append leaves the previous snapshot in place. Aborting or dropping
/// the transaction deletes nothing, so an earlier scanner can finish. Nothing
/// protects the uncommitted files from cleanup. `delete_unverified` removes
/// them, and any cleanup removes a staged file older than seven days. A later
/// commit would then point at missing files. The same cleanup reclaims files
/// from failed writes. A blob object that a staged row borrows is unprotected
/// too. Cleanup that drops its last committed reference leaves the later
/// commit pointing at a missing object.
///
/// [`Self::commit`] consumes the transaction even when it fails. An error
/// after submission can mean the commit landed. Do not resubmit it or delete
/// its files. Compare [`Self::id`] with the dataset history first.
///
/// ```
/// # use lance::{Dataset, Result};
/// # use arrow_array::RecordBatch;
/// # async fn example(dataset: &Dataset, batches: Vec<RecordBatch>) -> Result<()> {
/// let mut tx = dataset.begin_experimental_transaction().await?;
/// tx.append(batches).await?;
/// let rows = tx.scan()?.try_into_batch().await?;
/// let committed = tx.commit().await?;
/// # let _ = (rows, committed);
/// # Ok(())
/// # }
/// ```
pub struct StagedTransaction {
    base: Arc<Dataset>,
    id: String,
    state: StagedState,
}

/// Publication options for a [`StagedTransaction`].
///
/// Retry settings apply only while the transaction can rebase over concurrent
/// commits. After [`StagedTransaction::scan`] has pinned the base, publication
/// gets one attempt.
pub struct StagedCommitBuilder {
    transaction: StagedTransaction,
    commit: CommitBuilder<'static>,
    transaction_properties: Option<HashMap<String, String>>,
}

impl StagedCommitBuilder {
    /// Set how many times publication retries when it can rebase over
    /// concurrent commits.
    pub fn with_max_retries(mut self, max_retries: u32) -> Self {
        self.commit = self.commit.with_max_retries(max_retries);
        self
    }

    /// Set how long publication keeps retrying.
    pub fn with_retry_timeout(mut self, retry_timeout: Duration) -> Self {
        self.commit = self.commit.with_retry_timeout(retry_timeout);
        self
    }

    /// Bound the whole publication by `timeout`. `None` means no bound.
    ///
    /// A zero timeout is rejected when publication runs.
    pub fn with_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.commit = self.commit.with_timeout(timeout);
        self
    }

    /// Publish through `commit_handler` instead of the handler the dataset was
    /// opened with.
    pub fn with_commit_handler(mut self, commit_handler: Arc<dyn CommitHandler>) -> Self {
        self.commit = self.commit.with_commit_handler(commit_handler);
        self
    }

    /// Record `transaction_properties` on the committed transaction.
    pub fn with_transaction_properties(
        mut self,
        transaction_properties: HashMap<String, String>,
    ) -> Self {
        self.transaction_properties = Some(transaction_properties);
        self
    }

    /// Publish every staged append as one version.
    ///
    /// See [`StagedTransaction::commit`] for a transaction with no staged
    /// writes, and for a commit whose outcome is unknown.
    pub async fn execute(self) -> Result<Dataset> {
        let StagedTransaction { base, id, state } = self.transaction;
        let requires_original_version = state.changes.requires_original_version();
        let Some(transaction) =
            state
                .changes
                .into_transaction(id, None, self.transaction_properties.map(Arc::new))
        else {
            return Ok(base.as_ref().clone());
        };
        let mut commit = self.commit;
        if requires_original_version {
            commit = commit.with_expected_latest_version(base.manifest.version);
        }
        if !state.artifacts.is_empty() {
            commit = commit.with_artifacts(state.artifacts);
        }
        commit.execute(transaction).await
    }
}

struct StagedState {
    changes: StagedChanges,
    cached_read_state: Option<Arc<ReadState>>,
    artifacts: CommitArtifacts,
}

impl Dataset {
    /// Begin an experimental staged transaction from this committed version.
    ///
    /// See [`StagedTransaction`].
    pub async fn begin_experimental_transaction(&self) -> Result<StagedTransaction> {
        if is_detached_version(self.manifest.version) {
            return Err(Error::not_supported(format!(
                "Staged transactions require a mainline dataset version, got detached version {}",
                self.manifest.version
            )));
        }
        let indices = load_all_indices(self).await?;
        let changes = StagedChanges::new(
            self.manifest.clone(),
            Arc::unwrap_or_clone(indices),
            &ManifestBuildConfig::default(),
        )?;
        let base = Arc::new(self.clone());
        Ok(StagedTransaction {
            id: Uuid::new_v4().to_string(),
            state: StagedState {
                changes,
                cached_read_state: None,
                artifacts: CommitArtifacts::new(),
            },
            base,
        })
    }
}

impl StagedTransaction {
    /// Transaction id used to check an ambiguous commit.
    ///
    /// Save this before calling [`Self::commit`] or [`Self::commit_with`], which
    /// consume the transaction. After publication returns an unknown outcome,
    /// compare the saved id with [`Dataset::read_transaction_by_version`]. Do
    /// not write the same files again only because the acknowledgement was lost.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Committed version this transaction started from.
    pub fn base_version(&self) -> u64 {
        self.base.manifest.version
    }

    /// Private lazy builder for the current uncommitted [`ReadState`].
    ///
    /// Public read entrypoints must never call this directly; they obtain a
    /// pinned handle through [`Self::read_state`], while conflict-fenced
    /// mutations inside `dataset::staged` use [`Self::mutation_read_state`].
    fn ensure_read_state(&mut self) -> Result<Arc<ReadState>> {
        if let Some(cached) = self.state.cached_read_state.as_ref() {
            return Ok(cached.clone());
        }
        let (manifest, indices) = self.state.changes.built_manifest()?;
        let read_state = Arc::new(ReadState::from_uncommitted(
            &self.base,
            Arc::new(manifest),
            Arc::new(indices),
        ));
        self.state.cached_read_state = Some(read_state.clone());
        Ok(read_state)
    }

    /// Capture an immutable, readable [`ReadState`] of the current uncommitted state.
    ///
    /// Structurally pins a non-empty commit to [`Self::base_version`] so row
    /// identities and query results observed through this handle remain valid
    /// at commit time. Subsequent mutations staged on this transaction do not
    /// alter an already captured [`ReadState`].
    pub fn read_state(&mut self) -> Result<Arc<ReadState>> {
        let read_state = self.ensure_read_state()?;
        self.state.changes.pin_base_version();
        Ok(read_state)
    }

    /// Internal unpinned read state for conflict-fenced staged mutations
    /// (`delete`, `update`, `merge_insert`, `create_index`) that encode explicit
    /// rebase constraints rather than blindly pinning every mutation.
    pub(super) fn mutation_read_state(&mut self) -> Result<Arc<ReadState>> {
        self.ensure_read_state()
    }

    /// Scan the uncommitted state.
    ///
    /// Structurally pins a non-empty commit to [`Self::base_version`] via
    /// [`Self::read_state`], even if the returned scanner is never polled.
    pub fn scan(&mut self) -> Result<Scanner> {
        Ok(self.read_state()?.scan())
    }

    /// Count rows matching an optional SQL filter over the uncommitted state.
    ///
    /// Structurally pins a non-empty commit to [`Self::base_version`] via
    /// [`Self::read_state`].
    pub async fn count_rows(&mut self, filter: Option<String>) -> Result<usize> {
        self.read_state()?.count_rows(filter).await
    }

    /// Append batches.
    ///
    /// An error leaves the previous snapshot usable. Use [`Self::append_stream`]
    /// when the input does not fit in memory.
    pub async fn append(&mut self, batches: Vec<RecordBatch>) -> Result<()> {
        self.append_with_params(batches, &append_params()).await
    }

    /// Append batches with the writer's file, encoding, progress, and blob options.
    pub async fn append_with_params(
        &mut self,
        batches: Vec<RecordBatch>,
        params: &WriteParams,
    ) -> Result<()> {
        self.validate_append_params(params)?;
        let written = {
            let storage = self.base.table_state.to_storage();
            let working = self.state.changes.working_manifest();
            let write_schema = working.effective_write_schema()?;
            let base_paths = working.effective_base_paths();
            let seed_table = self.base.table_view().to_table();
            let seed_hook = LanceWriteSeedHook::new(self.base.session.clone());
            let target = AppendTarget {
                storage: &storage,
                schema: &write_schema,
                base_paths: &base_paths,
                data_storage_format: working.data_storage_format(),
                uses_stable_row_ids: working.uses_stable_row_ids(),
                writer_feature_flags: working.writer_feature_flags(),
                seed_table: Some(&seed_table),
                seed_hook: Some(&seed_hook),
                seed_collector: None,
            };
            let runtime_params = into_runtime_write_params(params.clone());
            write_uncommitted_append_fragments(target, batches, &runtime_params).await?
        };
        self.stage_append(written).await
    }

    /// Append a stream without collecting it first.
    ///
    /// A cancelled or failed write can leave orphan files. It does not replace
    /// the last valid snapshot.
    pub async fn append_stream(&mut self, source: impl StreamingWriteSource) -> Result<()> {
        self.append_stream_with_params(source, &append_params())
            .await
    }

    /// Append a stream with the same options and restrictions as
    /// [`Self::append_with_params`]. The params are checked before the source
    /// is read.
    pub async fn append_stream_with_params(
        &mut self,
        source: impl StreamingWriteSource,
        params: &WriteParams,
    ) -> Result<()> {
        self.validate_append_params(params)?;
        let written = {
            let storage = self.base.table_state.to_storage();
            let working = self.state.changes.working_manifest();
            let write_schema = working.effective_write_schema()?;
            let base_paths = working.effective_base_paths();
            let seed_table = self.base.table_view().to_table();
            let seed_hook = LanceWriteSeedHook::new(self.base.session.clone());
            let target = AppendTarget {
                storage: &storage,
                schema: &write_schema,
                base_paths: &base_paths,
                data_storage_format: working.data_storage_format(),
                uses_stable_row_ids: working.uses_stable_row_ids(),
                writer_feature_flags: working.writer_feature_flags(),
                seed_table: Some(&seed_table),
                seed_hook: Some(&seed_hook),
                seed_collector: None,
            };
            let runtime_params = into_runtime_write_params(params.clone());
            write_uncommitted_append_stream(target, DataFusionWriteSource(source), &runtime_params)
                .await?
        };
        self.stage_append(written).await
    }

    /// Delete rows matching `predicate` from the current staged table view.
    ///
    /// Returns the number of rows deleted.
    pub async fn delete(&mut self, predicate: impl Into<String>) -> Result<u64> {
        let predicate = predicate.into();
        let target = self.mutation_read_state()?;
        let mut filter_scanner = target.scan();
        filter_scanner.with_row_id();
        filter_scanner.filter(&predicate)?;
        let filter_expr = filter_scanner.get_expr_filter()?;
        let predicate_field_ids: Vec<i32> = filter_expr
            .iter()
            .flat_map(|expr| {
                expr.column_refs()
                    .into_iter()
                    .filter_map(|col| {
                        let name = match col.relation.as_ref() {
                            None => col.name.as_str(),
                            Some(datafusion::common::TableReference::Bare { table }) => {
                                table.as_ref()
                            }
                            Some(datafusion::common::TableReference::Partial {
                                schema, ..
                            }) => schema.as_ref(),
                            Some(datafusion::common::TableReference::Full { catalog, .. }) => {
                                catalog.as_ref()
                            }
                        };
                        resolve_top_level_field_id(target.schema(), name)
                    })
                    .collect::<Vec<_>>()
            })
            .collect();

        let deletion_options = self.deletion_write_options();
        let delete_builder = match filter_expr {
            Some(expr) => DeleteBuilder::from_snapshot_expr(target, expr),
            None => DeleteBuilder::from_read_state(target, predicate),
        };
        let (deletions, num_deleted_rows) = delete_builder
            .with_deletion_options(deletion_options)
            .execute_uncommitted_artifacts()
            .await?;
        if deletions.is_empty() {
            return Ok(num_deleted_rows);
        }
        let artifacts =
            CommitArtifacts::new().with_deletion_files(deletions.external_relative_paths());
        let staged = (|| {
            let mut step = self.state.changes.step("delete");
            let fence_selections = Self::committed_deletion_selections(&step, &deletions)?;
            step.assert_cells_unchanged(predicate_field_ids, fence_selections)?;
            Self::stage_deletions(&mut step, deletions)?;
            step.commit()?;
            Ok(num_deleted_rows)
        })();
        self.finalize_step(artifacts, staged).await
    }

    /// Build and stage an index segment over the current uncommitted table state.
    ///
    /// When `fragments` is `Some`, indexes only those fragments (which may include
    /// fragments appended earlier in this transaction); otherwise indexes all live
    /// fragments in the current staged state.
    pub async fn create_index(
        &mut self,
        columns: &[&str],
        index_type: IndexType,
        name: Option<String>,
        params: &dyn IndexParams,
        fragments: Option<Vec<u32>>,
    ) -> Result<IndexSegment> {
        let snapshot = self.mutation_read_state()?;
        let index_name = match name {
            Some(name) => name,
            None => {
                if columns.len() != 1 {
                    return Err(Error::index(
                        "Only support building index on 1 column at the moment".to_string(),
                    ));
                }
                format!("{}_idx", columns[0])
            }
        };
        let mut step_artifacts = CommitArtifacts::new();
        let mut builder = IndexSegmentBuilder::for_read_state(
            snapshot.as_ref().clone(),
            columns,
            index_type,
            params,
        )
        .name_hint(index_name.clone());
        if let Some(fragment_ids) = fragments {
            builder = builder.fragments(fragment_ids);
        }
        let segment = match builder.execute_with_artifacts(&mut step_artifacts).await {
            Ok(segment) => segment,
            Err(err) => {
                step_artifacts
                    .reclaim(
                        &self.base.table_state.object_store,
                        &self.base.table_state.base,
                    )
                    .await;
                return Err(err);
            }
        };
        let staged = self.stage_index_segment_inner(&index_name, &segment);
        self.finalize_step(step_artifacts, staged.map(|()| segment))
            .await
    }

    /// Stage an already-built [`IndexSegment`] under `index_name` into this transaction.
    ///
    /// Provisional local fragment IDs covered by `segment` are automatically bound to
    /// their [`Ref::Local`] actions within this transaction.
    pub fn stage_index_segment(
        &mut self,
        index_name: impl Into<String>,
        segment: &IndexSegment,
    ) -> Result<()> {
        let index_name = index_name.into();
        self.stage_index_segment_inner(&index_name, segment)?;
        self.record_committed_step(CommitArtifacts::new());
        Ok(())
    }

    fn stage_index_segment_inner(&mut self, index_name: &str, segment: &IndexSegment) -> Result<()> {
        let add = segment.to_add_index_segment_unchecked(index_name)?;
        let mut step = self.state.changes.step("add_index_segment");
        step.add_index_segment(add.parts().clone())?;
        step.commit()?;
        Ok(())
    }

    /// Configure an update operation over the current staged table view.
    pub fn update(&mut self) -> Result<StagedUpdateBuilder<'_>> {
        StagedUpdateBuilder::try_new(self)
    }

    /// Configure a merge-insert operation over the current staged table view.
    ///
    /// When `on` is empty, falls back to the table schema's unenforced primary key.
    /// Does not pin the base version on its own; only reading committed row
    /// identities or emitting provisional row IDs restricts rebasing.
    pub fn merge_insert<I, S>(&mut self, on: I) -> Result<StagedMergeInsertBuilder<'_>>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        StagedMergeInsertBuilder::try_new(self, on)
    }

    /// Record MemWAL SSTable compaction progress (or empty-progress fencing)
    /// against `dir_id` as a step in this staged transaction.
    pub fn mark_sstables_as_compacted(
        &mut self,
        dir_id: impl Into<String>,
        compacted_sstables: Vec<CompactedSsTable>,
    ) -> Result<()> {
        let mut step = self.state.changes.step("update_compacted_sstables");
        step.push_action(Action::UpdateCompactedSsTables(
            UpdateCompactedSsTables::try_new_for_mem_wal(dir_id.into(), compacted_sstables),
        ))?;
        step.commit()?;
        self.record_committed_step(CommitArtifacts::new());
        Ok(())
    }

    pub(super) fn deletion_write_options(&self) -> DeletionWriteOptions {
        let local_fragment_ids = self.state.changes.local_fragment_ids();
        let deletion_options =
            DeletionWriteOptions::default().with_read_version(self.base_version());
        if self.state.changes.working_manifest().uses_stable_row_ids() {
            // Stable-row-id rebases need inline deleted offsets without I/O so WorkingManifest can
            // reclaim provisional row IDs across chained staged steps.
            deletion_options.with_inline_for(local_fragment_ids)
        } else {
            deletion_options.with_explicit_paths_for(local_fragment_ids)
        }
    }

    pub(super) fn committed_deletion_selections(
        step: &StagedStep<'_>,
        deletions: &DeletionArtifacts,
    ) -> Result<Vec<RowSelection>> {
        let mut frag_ids: Vec<u64> = deletions
            .removed_fragment_ids
            .iter()
            .copied()
            .chain(deletions.updated.iter().map(|entry| entry.fragment_id))
            .filter(|&frag_id| step.fragment_ref(frag_id).committed().is_some())
            .collect();
        frag_ids.sort_unstable();
        frag_ids.dedup();
        frag_ids
            .into_iter()
            .map(|frag_id| {
                let fragment_id = u32::try_from(frag_id).map_err(|_| {
                    Error::invalid_input(format!(
                        "Committed fragment id {frag_id} exceeds u32 selection range"
                    ))
                })?;
                Ok(RowSelection {
                    fragment_id,
                    rows: SelectedRows::Full,
                })
            })
            .collect()
    }

    pub(super) fn stage_deletions(
        step: &mut StagedStep<'_>,
        deletions: DeletionArtifacts,
    ) -> Result<()> {
        for frag_id in deletions.removed_fragment_ids {
            step.remove_fragment(frag_id);
        }
        for entry in deletions.updated {
            if let Some(deletion_file) = entry.deletion_file {
                step.set_deletion_file(entry.fragment_id, deletion_file)?;
            }
        }
        Ok(())
    }

    fn validate_append_params(&self, params: &WriteParams) -> Result<()> {
        if !matches!(params.mode, WriteMode::Append) {
            return Err(Error::invalid_input(format!(
                "Staged append requires mode Append, got {:?}",
                params.mode
            )));
        }
        for (field, unsupported) in [
            ("commit_handler", params.commit_handler.is_some()),
            ("auto_cleanup", params.auto_cleanup.is_some()),
            (
                "transaction_properties",
                params.transaction_properties.is_some(),
            ),
            ("session", params.session.is_some()),
            ("base_store_params", params.base_store_params.is_some()),
            ("initial_bases", params.initial_bases.is_some()),
            ("enable_v2_manifest_paths", !params.enable_v2_manifest_paths),
            ("skip_auto_cleanup", params.skip_auto_cleanup),
        ] {
            if unsupported {
                return Err(Error::invalid_input(format!(
                    "WriteParams.{field} cannot be set on one staged append. Leave it at the default"
                )));
            }
        }
        Ok(())
    }

    fn record_committed_step(&mut self, artifacts: CommitArtifacts) {
        self.state.artifacts.extend(artifacts);
        self.state.cached_read_state = None;
    }

    pub(super) async fn finalize_step<T>(
        &mut self,
        artifacts: CommitArtifacts,
        result: Result<T>,
    ) -> Result<T> {
        match result {
            Ok(value) => {
                self.record_committed_step(artifacts);
                Ok(value)
            }
            Err(err) => {
                artifacts
                    .reclaim(
                        &self.base.table_state.object_store,
                        &self.base.table_state.base,
                    )
                    .await;
                Err(err)
            }
        }
    }

    async fn stage_append(&mut self, written: WrittenFragments) -> Result<()> {
        if written.fragments.is_empty() {
            return Ok(());
        }
        let artifacts = written.commit_artifacts();
        let staged = (|| {
            let mut step = self.state.changes.step("append");
            step.add_fragments(written.fragments)?;
            step.commit()?;
            Ok(())
        })();
        self.finalize_step(artifacts, staged).await
    }

    /// Set retries, timeout, properties, or a commit handler, then publish.
    pub fn commit_with(self) -> StagedCommitBuilder {
        let commit =
            CommitBuilder::new(self.base.clone()).with_experimental_composite_operations(true);
        StagedCommitBuilder {
            transaction: self,
            commit,
            transaction_properties: None,
        }
    }

    /// Publish every append as one version.
    ///
    /// The transaction is consumed on failure. No staged appends returns the
    /// original snapshot, including after a scan or a concurrent commit.
    pub async fn commit(self) -> Result<Dataset> {
        self.commit_with().execute().await
    }

    /// Abandon this transaction without publishing.
    ///
    /// No objects are deleted. A scanner that already started can finish, and
    /// unpublished objects stay eligible for orphan cleanup.
    pub fn abort(self) {}
}

fn append_params() -> WriteParams {
    WriteParams {
        mode: WriteMode::Append,
        ..Default::default()
    }
}

pub(super) fn resolve_top_level_field_id(
    schema: &lance_core::datatypes::Schema,
    name: &str,
) -> Option<i32> {
    if let Some(field) = schema
        .fields
        .iter()
        .find(|field| field.name.eq_ignore_ascii_case(name))
    {
        return Some(field.id);
    }
    let mut field = schema.field_case_insensitive(name)?;
    while field.parent_id >= 0 {
        let Some(parent) = schema.field_by_id(field.parent_id) else {
            break;
        };
        field = parent;
    }
    Some(field.id)
}

#[cfg(test)]
mod tests;
