// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Merge-insert execution and Transaction V2 lowering for [`StagedTransaction`].

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::execution::runtime_env::RuntimeEnv;
use lance_core::Result;
use lance_datafusion::utils::StreamingWriteSource;
use lance_file::version::LanceFileVersion;
use lance_table::format::key_existence::KeyExistenceFilterBuilder;
use lance_table::transaction::{StagedColumnRewrite, StagedDeletionUpdate, StagedRowRewrite};
use lance_table_runtime::commit::{
    load_last_updated_at_lineage_for_rewrites, load_rewrite_row_lineage,
};
use lance_table_runtime::write::DeletionWriteOptions;

use super::StagedTransaction;
use crate::Dataset;
use crate::dataset::WriteParams;
use crate::dataset::write::merge_insert::exec::{MergeInsertOutput, MergeInsertWriteResult};
use crate::dataset::write::merge_insert::{
    MergeInsertBuilder, MergeInsertParams, MergeInsertWriteMode, MergeStats, SourceDedupeBehavior,
    WhenMatched, WhenNotMatched, WhenNotMatchedBySource,
};

/// Builder for executing a merge-insert step inside a [`StagedTransaction`].
pub struct StagedMergeInsertBuilder<'a> {
    tx: &'a mut StagedTransaction,
    target: Arc<Dataset>,
    builder: MergeInsertBuilder,
}

impl<'a> StagedMergeInsertBuilder<'a> {
    pub(super) fn try_new<I, S>(tx: &'a mut StagedTransaction, on: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let on: Vec<String> = on.into_iter().map(|s| s.as_ref().to_owned()).collect();
        let target = tx.staged_dataset()?;
        let builder = MergeInsertBuilder::try_new(target.clone(), on)?;
        Ok(Self {
            tx,
            target,
            builder,
        })
    }

    /// Specify what should happen when a target row matches a row in the source.
    pub fn when_matched(mut self, behavior: WhenMatched) -> Self {
        self.builder.when_matched(behavior);
        self
    }

    /// Specify what should happen when a source row has no match in the target.
    pub fn when_not_matched(mut self, behavior: WhenNotMatched) -> Self {
        self.builder.when_not_matched(behavior);
        self
    }

    /// Specify what should happen when a target row has no match in the source.
    pub fn when_not_matched_by_source(mut self, behavior: WhenNotMatchedBySource) -> Self {
        self.builder.when_not_matched_by_source(behavior);
        self
    }

    /// Controls whether to use scalar indices for the join probe.
    pub fn use_index(mut self, use_index: bool) -> Self {
        self.builder.use_index(use_index);
        self
    }

    /// Selects how matched rows are written to disk.
    pub fn write_mode(mut self, mode: MergeInsertWriteMode) -> Self {
        self.builder.write_mode(mode);
        self
    }

    /// Specify how to handle duplicate source rows.
    pub fn source_dedupe_behavior(mut self, behavior: SourceDedupeBehavior) -> Self {
        self.builder.source_dedupe_behavior(behavior);
        self
    }

    /// Set the exact V2 data file version for rows written by this merge.
    pub fn data_storage_version(mut self, version: LanceFileVersion) -> Self {
        self.builder.data_storage_version(version);
        self
    }

    /// Set the write parameters for the data files this merge writes.
    pub fn with_params(mut self, params: &WriteParams) -> Self {
        self.builder.with_params(params);
        self
    }

    /// Route new fragments produced by this merge to registered base IDs.
    pub fn target_bases(mut self, base_ids: Vec<u32>) -> Self {
        self.builder.target_bases(base_ids);
        self
    }

    /// Like [`Self::target_bases`], referencing bases by name or path URI.
    pub fn target_base_names_or_paths(mut self, refs: Vec<String>) -> Self {
        self.builder.target_base_names_or_paths(refs);
        self
    }

    /// Route new fragments across all registered bases.
    pub fn target_all_bases(mut self, include_primary: bool) -> Self {
        self.builder.target_all_bases(include_primary);
        self
    }

    /// Use the caller's DataFusion runtime for this merge step.
    pub fn with_runtime_env(mut self, runtime: Arc<RuntimeEnv>) -> Self {
        self.builder.with_runtime_env(runtime);
        self
    }

    /// Execute the merge-insert step over a streaming source into the owning transaction.
    pub async fn execute(mut self, source: impl StreamingWriteSource) -> Result<MergeStats> {
        let params = self.builder.params().clone();
        let job = self.build_job()?.execute_uncommitted_output(source).await?;
        self.finish_execution(params, job).await
    }

    /// Execute the merge-insert step over collected batches into the owning transaction.
    pub async fn execute_batches(mut self, batches: Vec<RecordBatch>) -> Result<MergeStats> {
        let params = self.builder.params().clone();
        let job = self
            .build_job()?
            .execute_uncommitted_output_batches(batches)
            .await?;
        self.finish_execution(params, job).await
    }

    fn build_job(&mut self) -> Result<crate::dataset::write::merge_insert::MergeInsertJob> {
        let local_fragment_ids = self.tx.state.changes.local_fragment_ids();
        let deletion_options = DeletionWriteOptions::default().with_read_version(self.tx.base_version());
        let deletion_options = if self
            .tx
            .state
            .changes
            .working_manifest()
            .uses_stable_row_ids()
        {
            // Stable-row-id rebases need inline deleted offsets without I/O so WorkingManifest can
            // reclaim provisional row IDs across chained staged steps.
            deletion_options.with_inline_for(local_fragment_ids)
        } else {
            deletion_options.with_explicit_paths_for(local_fragment_ids)
        };
        Ok(self
            .builder
            .try_build()?
            .with_deletion_write_options(deletion_options)
            .with_separate_update_and_insert_fragments(true))
    }

    async fn finish_execution(
        mut self,
        params: MergeInsertParams,
        output: MergeInsertOutput,
    ) -> Result<MergeStats> {
        let step_artifacts = output.commit_artifacts();
        match self.apply_output(params, output).await {
            Ok(stats) => {
                self.tx.state.artifacts.extend(step_artifacts);
                self.tx.state.staged_dataset = None;
                Ok(stats)
            }
            Err(err) => {
                step_artifacts
                    .reclaim(
                        &self.tx.base.table_state.object_store,
                        &self.tx.base.table_state.base,
                    )
                    .await;
                Err(err)
            }
        }
    }

    async fn apply_output(
        &mut self,
        params: MergeInsertParams,
        output: MergeInsertOutput,
    ) -> Result<MergeStats> {
        let stats = output.stats.clone();
        let schema = self.target.schema();
        let key_filter = params.primary_key_field_ids(schema).map(|pk_ids| {
            output
                .inserted_rows_filter
                .unwrap_or_else(|| KeyExistenceFilterBuilder::new(pk_ids).build())
        });

        match output.write_result {
            MergeInsertWriteResult::RewriteRows {
                deletions,
                updated_fragments,
                inserted_fragments,
                ..
            } => {
                if self
                    .tx
                    .state
                    .changes
                    .working_manifest()
                    .uses_stable_row_ids()
                    && !updated_fragments.is_empty()
                {
                    let local_ids: HashSet<u64> = self
                        .tx
                        .state
                        .changes
                        .local_fragment_ids()
                        .into_iter()
                        .collect();
                    let updated_ids: HashSet<u64> = deletions
                        .updated
                        .iter()
                        .map(|entry| entry.fragment_id)
                        .filter(|id| !local_ids.contains(id))
                        .collect();
                    let removed_ids: HashSet<u64> = deletions
                        .removed_fragment_ids
                        .iter()
                        .copied()
                        .filter(|id| !local_ids.contains(id))
                        .collect();
                    let loaded = load_rewrite_row_lineage(
                        self.tx.base.table_view(),
                        &updated_fragments,
                        &updated_ids,
                        &removed_ids,
                    )
                    .await?;
                    if !loaded.is_empty() {
                        self.tx
                            .state
                            .changes
                            .extend_spilled_row_lineage(&Arc::new(loaded))?;
                    }
                }

                let deletion_updates = deletions
                    .updated
                    .into_iter()
                    .filter_map(|entry| {
                        entry
                            .deletion_file
                            .map(|deletion_file| StagedDeletionUpdate {
                                fragment_id: entry.fragment_id,
                                deletion_file,
                            })
                    })
                    .collect();

                self.tx.state.changes.stage_row_rewrite(
                    "merge_insert",
                    StagedRowRewrite {
                        removed_fragment_ids: deletions.removed_fragment_ids,
                        deletion_updates,
                        updated_fragments,
                        inserted_fragments,
                        key_filter,
                        data_change: true,
                    },
                )?;
            }
            MergeInsertWriteResult::RewriteColumns {
                rewritten_fragments,
                inserted_fragments,
                ..
            } => {
                if self
                    .tx
                    .state
                    .changes
                    .working_manifest()
                    .uses_stable_row_ids()
                {
                    let skip_ids: HashSet<u64> = self
                        .tx
                        .state
                        .changes
                        .local_fragment_ids()
                        .into_iter()
                        .chain(
                            rewritten_fragments
                                .iter()
                                .filter(|rewrite| {
                                    self.tx
                                        .state
                                        .changes
                                        .working_manifest()
                                        .spilled_row_lineage_for(rewrite.fragment_id)
                                        .and_then(|lineage| lineage.last_updated_at.as_ref())
                                        .is_some()
                                })
                                .map(|rewrite| rewrite.fragment_id),
                        )
                        .collect();
                    let loaded = load_last_updated_at_lineage_for_rewrites(
                        self.tx.base.table_view(),
                        &rewritten_fragments,
                        &skip_ids,
                    )
                    .await?;
                    if !loaded.is_empty() {
                        self.tx
                            .state
                            .changes
                            .extend_spilled_row_lineage(&Arc::new(loaded))?;
                    }
                }

                let key_fields_for_fence = params
                    .on
                    .iter()
                    .filter_map(|name| schema.field(name).map(|field| field.id))
                    .collect();

                self.tx.state.changes.stage_column_rewrite(
                    "merge_insert",
                    StagedColumnRewrite {
                        rewritten_fragments,
                        inserted_fragments,
                        key_fields_for_fence,
                        key_filter,
                        data_change: true,
                    },
                )?;
            }
        }

        Ok(stats)
    }
}
