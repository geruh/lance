// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

mod condition;
mod delete;
mod in_place;
mod write;

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datafusion::common::{DataFusionError, Result as DFResult};
use datafusion::execution::SendableRecordBatchStream;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures::StreamExt;

use arrow_array::RecordBatch;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::{Count, ExecutionPlanMetricsSet, MetricBuilder};
use lance_core::Result;
use lance_select::RowAddrTreeMap;
use lance_table::format::Fragment;
use lance_table_runtime::write::{AppliedDeletions, ColumnPatchArtifacts, DeletionArtifacts};

pub use condition::MergeConditionExec;
pub use delete::DeleteOnlyMergeInsertExec;
pub use in_place::InPlaceMergeInsertExec;
pub use write::FullSchemaMergeInsertExec;

use super::inserted_rows::KeyExistenceFilter;
use super::{MergeInsertParams, MergeStats};
use crate::Dataset;
use crate::dataset::WhenMatched;
use crate::dataset::blob::BlobPayloadInventory;
use crate::dataset::transaction::{Operation, Transaction, TransactionBuilder, UpdateMode};
use crate::dataset::write::{CommitArtifacts, TargetBaseInfo};

#[derive(Debug)]
pub(in crate::dataset) enum MergeInsertWriteResult {
    RewriteRows {
        deletions: DeletionArtifacts,
        new_fragments: Vec<Fragment>,
        updated_fragment_count: usize,
        fields_for_preserving_frag_bitmap: Vec<u32>,
        affected_rows: Option<RowAddrTreeMap>,
        written_key_batches: Vec<RecordBatch>,
    },
    RewriteColumns {
        column_patches: ColumnPatchArtifacts,
        new_fragments: Vec<Fragment>,
        fields_modified: Vec<u32>,
    },
}

/// Physical outputs emitted by merge-insert execution before lowering into a
/// legacy or staged transaction.
pub(in crate::dataset) struct MergeInsertOutput {
    pub(in crate::dataset) read_version: u64,
    pub(in crate::dataset) write_result: MergeInsertWriteResult,
    pub(in crate::dataset) inserted_rows_filter: Option<KeyExistenceFilter>,
    pub(in crate::dataset) target_bases_info: Option<Vec<TargetBaseInfo>>,
    pub(in crate::dataset) created_blob_payloads: Option<BlobPayloadInventory>,
    pub(in crate::dataset) stats: MergeStats,
}

impl std::fmt::Debug for MergeInsertOutput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MergeInsertOutput")
            .field("read_version", &self.read_version)
            .field("write_result", &self.write_result)
            .field("inserted_rows_filter", &self.inserted_rows_filter)
            .field(
                "target_bases_count",
                &self.target_bases_info.as_ref().map(Vec::len),
            )
            .field(
                "has_blob_payloads",
                &self
                    .created_blob_payloads
                    .as_ref()
                    .is_some_and(|p| !p.is_empty()),
            )
            .field("stats", &self.stats)
            .finish()
    }
}

impl MergeInsertOutput {
    pub(in crate::dataset) fn affected_rows(&self) -> Option<&RowAddrTreeMap> {
        match &self.write_result {
            MergeInsertWriteResult::RewriteRows { affected_rows, .. } => affected_rows.as_ref(),
            MergeInsertWriteResult::RewriteColumns { .. } => None,
        }
    }

    pub(super) fn fragments_touched(&self) -> usize {
        match &self.write_result {
            MergeInsertWriteResult::RewriteRows { deletions, .. } => {
                deletions.updated.len() + deletions.removed_fragment_ids.len()
            }
            MergeInsertWriteResult::RewriteColumns { column_patches, .. } => column_patches.len(),
        }
    }

    pub(in crate::dataset) fn commit_artifacts(&self) -> CommitArtifacts {
        let (data_fragments, data_files, deletion_files) = match &self.write_result {
            MergeInsertWriteResult::RewriteRows {
                deletions,
                new_fragments,
                ..
            } => (
                new_fragments.clone(),
                Vec::new(),
                deletions.external_relative_paths(),
            ),
            MergeInsertWriteResult::RewriteColumns {
                column_patches,
                new_fragments,
                ..
            } => (
                new_fragments.clone(),
                column_patches.added_files(),
                Vec::new(),
            ),
        };
        let mut artifacts = CommitArtifacts::new()
            .with_data_fragments(data_fragments)
            .with_data_files(data_files)
            .with_target_bases(self.target_bases_info.clone())
            .with_deletion_files(deletion_files);
        if let Some(payloads) = self
            .created_blob_payloads
            .as_ref()
            .filter(|payloads| !payloads.is_empty())
        {
            artifacts = artifacts.with_blob_payloads(Some(payloads.clone()));
        }
        artifacts
    }

    pub(super) async fn into_transaction(
        self,
        dataset: &Dataset,
        params: &MergeInsertParams,
        transaction_properties: Option<Arc<HashMap<String, String>>>,
    ) -> Result<Transaction> {
        let operation = match self.write_result {
            MergeInsertWriteResult::RewriteRows {
                deletions,
                new_fragments,
                fields_for_preserving_frag_bitmap,
                ..
            } => {
                let AppliedDeletions {
                    updated_fragments,
                    removed_fragment_ids,
                } = deletions.into_applied_deletions(dataset.table_view())?;
                Operation::Update {
                    removed_fragment_ids,
                    updated_fragments,
                    new_fragments,
                    fields_modified: vec![],
                    compacted_sstables: params.compacted_sstables.clone(),
                    mem_wal_dir_id: params.mem_wal_dir_id.clone(),
                    fields_for_preserving_frag_bitmap,
                    update_mode: Some(UpdateMode::RewriteRows),
                    inserted_rows_filter: self.inserted_rows_filter,
                    updated_fragment_offsets: None,
                }
            }
            MergeInsertWriteResult::RewriteColumns {
                column_patches,
                new_fragments,
                fields_modified,
            } => {
                let matched_offsets = column_patches.matched_offsets();
                let updated_fragments = column_patches
                    .into_updated_fragments(
                        dataset.table_view(),
                        dataset.manifest.version.saturating_add(1),
                    )
                    .await?;
                Operation::Update {
                    removed_fragment_ids: Vec::new(),
                    updated_fragments,
                    new_fragments,
                    fields_modified,
                    compacted_sstables: params.compacted_sstables.clone(),
                    mem_wal_dir_id: params.mem_wal_dir_id.clone(),
                    fields_for_preserving_frag_bitmap: vec![],
                    update_mode: Some(UpdateMode::RewriteColumns),
                    inserted_rows_filter: self.inserted_rows_filter,
                    updated_fragment_offsets: Some(matched_offsets),
                }
            }
        };
        Ok(TransactionBuilder::new(self.read_version, operation)
            .transaction_properties(transaction_properties)
            .build())
    }
}

pub(super) fn take_exec_output(plan: &dyn ExecutionPlan) -> Option<MergeInsertOutput> {
    if let Some(full_exec) = plan.downcast_ref::<FullSchemaMergeInsertExec>() {
        full_exec.take_output()
    } else if let Some(in_place_exec) = plan.downcast_ref::<InPlaceMergeInsertExec>() {
        in_place_exec.take_output()
    } else if let Some(delete_exec) = plan.downcast_ref::<DeleteOnlyMergeInsertExec>() {
        delete_exec.take_output()
    } else {
        None
    }
}

pub(super) fn all_preserving_field_ids(schema: &lance_core::datatypes::Schema) -> Vec<u32> {
    schema.fields_pre_order().map(|f| f.id as u32).collect()
}

/// `when_matched` for a write node's plan display; an `UpdateIf` gated by
/// `MergeConditionExec` names that node rather than a predicate it does not evaluate.
pub(super) fn when_matched_label(when_matched: &WhenMatched, update_if_deferred: bool) -> String {
    match when_matched {
        WhenMatched::UpdateIf(_) | WhenMatched::UpdateIfExpr(_) if update_if_deferred => {
            "UpdateIf(MergeCondition)".to_string()
        }
        WhenMatched::UpdateIf(condition) => format!("UpdateIf({condition})"),
        WhenMatched::UpdateIfExpr(expr) => format!("UpdateIf({})", expr.human_display()),
        other => format!("{other:?}"),
    }
}

pub(super) struct MergeInsertMetrics {
    pub num_inserted_rows: Count,
    pub num_updated_rows: Count,
    pub num_deleted_rows: Count,
    pub bytes_written: Count,
    pub num_files_written: Count,
    pub num_skipped_duplicates: Count,
}

impl From<&MergeInsertMetrics> for MergeStats {
    fn from(value: &MergeInsertMetrics) -> Self {
        Self {
            num_deleted_rows: value.num_deleted_rows.value() as u64,
            num_inserted_rows: value.num_inserted_rows.value() as u64,
            num_updated_rows: value.num_updated_rows.value() as u64,
            bytes_written: value.bytes_written.value() as u64,
            num_files_written: value.num_files_written.value() as u64,
            num_skipped_duplicates: value.num_skipped_duplicates.value() as u64,
            num_attempts: 1,
        }
    }
}

impl MergeInsertMetrics {
    pub fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        let num_inserted_rows = MetricBuilder::new(metrics).counter("num_inserted_rows", partition);
        let num_updated_rows = MetricBuilder::new(metrics).counter("num_updated_rows", partition);
        let num_deleted_rows = MetricBuilder::new(metrics).counter("num_deleted_rows", partition);
        let bytes_written = MetricBuilder::new(metrics).counter("bytes_written", partition);
        let num_files_written = MetricBuilder::new(metrics).counter("num_files_written", partition);
        let num_skipped_duplicates =
            MetricBuilder::new(metrics).counter("num_skipped_duplicates", partition);
        Self {
            num_inserted_rows,
            num_updated_rows,
            num_deleted_rows,
            bytes_written,
            num_files_written,
            num_skipped_duplicates,
        }
    }
}

/// Tap a DataFusion stream to capture projected join-key columns in exact write order.
pub(in crate::dataset::write::merge_insert) fn tap_stream_keys(
    stream: SendableRecordBatchStream,
    key_columns: &[String],
) -> DFResult<(SendableRecordBatchStream, Arc<Mutex<Vec<RecordBatch>>>)> {
    let schema = stream.schema();
    let indices = key_columns
        .iter()
        .map(|col| schema.index_of(col))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let captured_ref = captured.clone();
    let tapped = stream.map(move |batch_res| {
        let batch = batch_res?;
        let projected = batch.project(&indices)?;
        if projected.num_rows() > 0 {
            captured_ref
                .lock()
                .map_err(|_| DataFusionError::Execution("Key capture lock poisoned".into()))?
                .push(projected);
        }
        Ok(batch)
    });
    Ok((
        Box::pin(RecordBatchStreamAdapter::new(schema, tapped)),
        captured,
    ))
}
