// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Merge-insert execution and Transaction V2 lowering for [`StagedTransaction`].

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::execution::runtime_env::RuntimeEnv;
use lance_core::{Error, Result};
use lance_datafusion::utils::StreamingWriteSource;
use lance_file::version::LanceFileVersion;
use lance_table::format::key_existence::KeyExistenceFilterBuilder;
use lance_table::transaction::action::{
    Action, RefreshRowVersionMetadata, RowSelection, SelectedRows,
};
use lance_table_runtime::commit::{
    load_last_updated_at_lineage_for_rewrites, load_rewrite_row_lineage,
};

use super::StagedTransaction;
use crate::Dataset;
use crate::dataset::WriteParams;
use crate::dataset::write::merge_insert::exec::{MergeInsertOutput, MergeInsertWriteResult};
use crate::dataset::write::merge_insert::{
    MergeInsertBuilder, MergeInsertParams, MergeInsertWriteMode, MergeStats, SourceDedupeBehavior,
    WhenMatched, WhenNotMatched, WhenNotMatchedBySource, parse_delete_condition,
    parse_update_condition,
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
        let deletion_options = self.tx.deletion_write_options();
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
        let applied = self.apply_output(params, output).await;
        self.tx.finalize_step(step_artifacts, applied).await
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
        let mut read_fields_for_fence: Vec<i32> = params
            .on
            .iter()
            .filter_map(|name| super::resolve_top_level_field_id(schema, name))
            .collect();
        read_fields_for_fence.extend(target_condition_field_ids(&params, schema)?);

        match output.write_result {
            MergeInsertWriteResult::RewriteRows {
                deletions,
                mut updated_fragments,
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
                    self.tx
                        .state
                        .changes
                        .resolve_created_at_versions(&mut updated_fragments)?;
                }

                let fenced_fields = if updated_fragments.is_empty() {
                    read_fields_for_fence
                } else {
                    // Row-rewrite updates copy unmodified columns from touched fragments into
                    // new fragments; fence assertable columns on touched fragments while
                    // Forbid::RelocationFrom guards non-assertable columns.
                    schema
                        .fields
                        .iter()
                        .filter(|field| field.children.is_empty() || field.is_packed_struct())
                        .map(|field| field.id)
                        .collect()
                };

                let mut step = self.tx.state.changes.step("merge_insert");
                let fence_selections =
                    StagedTransaction::committed_deletion_selections(&step, &deletions)?;
                step.assert_cells_unchanged(fenced_fields, fence_selections)?;
                StagedTransaction::stage_deletions(&mut step, deletions)?;
                step.add_fragments(updated_fragments)?;
                step.add_fragments(inserted_fragments)?;
                if let Some(key_filter) = key_filter {
                    step.assert_unique_keys(key_filter)?;
                }
                step.commit()?;
            }
            MergeInsertWriteResult::RewriteColumns {
                rewritten_fragments,
                inserted_fragments,
                ..
            } => {
                let uses_stable_row_ids = self
                    .tx
                    .state
                    .changes
                    .working_manifest()
                    .uses_stable_row_ids();
                if uses_stable_row_ids {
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

                let mut step = self.tx.state.changes.step("merge_insert");
                let mut refresh_selections = Vec::new();
                let mut fence_selections = Vec::new();

                for frag in rewritten_fragments {
                    let has_tombstones = !frag.tombstoned_fields.is_empty();
                    let has_added_files = !frag.added_files.is_empty();
                    let is_committed = step.fragment_ref(frag.fragment_id).committed().is_some();

                    if has_tombstones {
                        step.tombstone_field_data(frag.fragment_id, frag.tombstoned_fields);
                    }
                    for file in frag.added_files {
                        step.add_data_file(frag.fragment_id, file)?;
                    }

                    if is_committed {
                        let committed_frag_id = u32::try_from(frag.fragment_id).map_err(|_| {
                            Error::invalid_input(format!(
                                "Committed fragment id {} exceeds u32 selection range",
                                frag.fragment_id
                            ))
                        })?;
                        let has_offsets = !frag.updated_row_offsets.is_empty();
                        let selected_rows = if frag.full_coverage || !has_offsets {
                            SelectedRows::Full
                        } else {
                            SelectedRows::Offsets(frag.updated_row_offsets)
                        };
                        if uses_stable_row_ids && (has_tombstones || has_added_files || has_offsets)
                        {
                            refresh_selections.push(RowSelection {
                                fragment_id: committed_frag_id,
                                rows: selected_rows.clone(),
                            });
                        }
                        fence_selections.push(RowSelection {
                            fragment_id: committed_frag_id,
                            rows: selected_rows,
                        });
                    }
                }

                if !refresh_selections.is_empty() {
                    step.push_action(Action::RefreshRowVersionMetadata(
                        RefreshRowVersionMetadata::try_new(refresh_selections)?,
                    ))?;
                }
                step.assert_cells_unchanged(read_fields_for_fence, fence_selections)?;
                step.add_fragments(inserted_fragments)?;
                if let Some(key_filter) = key_filter {
                    step.assert_unique_keys(key_filter)?;
                }
                step.commit()?;
            }
        }

        Ok(stats)
    }
}

fn target_condition_field_ids(
    params: &MergeInsertParams,
    schema: &lance_core::datatypes::Schema,
) -> Result<Vec<i32>> {
    let arrow_schema: arrow_schema::Schema = schema.into();
    let mut field_ids = Vec::new();
    for condition in [
        parse_update_condition(params, &arrow_schema)?,
        parse_delete_condition(params)?,
    ]
    .into_iter()
    .flatten()
    {
        for col in condition.column_refs() {
            let top_level_name = match col.relation.as_ref() {
                None => Some(col.name.as_str()),
                Some(datafusion::common::TableReference::Bare { table })
                    if table.as_ref().eq_ignore_ascii_case("target") =>
                {
                    Some(col.name.as_str())
                }
                Some(datafusion::common::TableReference::Partial { schema, table })
                    if schema.as_ref().eq_ignore_ascii_case("target") =>
                {
                    Some(table.as_ref())
                }
                Some(datafusion::common::TableReference::Full {
                    catalog, schema, ..
                }) if catalog.as_ref().eq_ignore_ascii_case("target") => Some(schema.as_ref()),
                _ => None,
            };
            if let Some(name) = top_level_name
                && let Some(field_id) = super::resolve_top_level_field_id(schema, name)
            {
                field_ids.push(field_id);
            }
        }
    }
    Ok(field_ids)
}
