// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Update execution and Transaction V2 lowering for [`StagedTransaction`].

use std::sync::Arc;

use datafusion::prelude::Expr;
use lance_core::Result;
use lance_file::version::LanceFileVersion;

use super::StagedTransaction;
use crate::Dataset;
use crate::dataset::UpdateBuilder;
use crate::dataset::write::CommitArtifacts;

/// Builder for executing an update step inside a [`StagedTransaction`].
pub struct StagedUpdateBuilder<'a> {
    tx: &'a mut StagedTransaction,
    target: Arc<Dataset>,
    builder: UpdateBuilder,
}

impl<'a> StagedUpdateBuilder<'a> {
    pub(super) fn try_new(tx: &'a mut StagedTransaction) -> Result<Self> {
        let target = tx.staged_dataset()?;
        let builder = UpdateBuilder::new(target.clone());
        Ok(Self {
            tx,
            target,
            builder,
        })
    }

    /// Filter rows to update with a SQL predicate string.
    pub fn update_where(mut self, filter: &str) -> Result<Self> {
        self.builder = self.builder.update_where(filter)?;
        Ok(self)
    }

    /// Filter rows to update with a DataFusion expression.
    pub fn update_where_expr(mut self, expr: Expr) -> Result<Self> {
        self.builder = self.builder.update_where_expr(expr)?;
        Ok(self)
    }

    /// Assign the SQL expression `value` to `column` in every matched row.
    pub fn set(mut self, column: impl AsRef<str>, value: &str) -> Result<Self> {
        self.builder = self.builder.set(column, value)?;
        Ok(self)
    }

    /// Set the exact V2 data file version for rewritten rows.
    pub fn data_storage_version(mut self, version: LanceFileVersion) -> Self {
        self.builder = self.builder.data_storage_version(version);
        self
    }

    /// Execute the update step against the current staged table view and stage its changes.
    ///
    /// Returns the number of rows matched and updated.
    pub async fn execute(self) -> Result<u64> {
        let deletion_options = self.tx.deletion_write_options();
        let uncommitted = self
            .builder
            .build()?
            .with_deletion_options(deletion_options)
            .execute_uncommitted()
            .await?;

        if uncommitted.is_noop() {
            return Ok(uncommitted.rows_updated);
        }

        // Row-rewrite updates read predicates, SET expressions, and copy all unmodified
        // columns from each touched fragment into new fragments; fence every assertable
        // column on touched committed fragments against concurrent column rewrites.
        let read_field_ids: Vec<i32> = self
            .target
            .schema()
            .fields
            .iter()
            .map(|field| field.id)
            .collect();

        let artifacts = CommitArtifacts::new()
            .with_data_fragments(uncommitted.new_fragments.clone())
            .with_deletion_files(uncommitted.deletions.external_relative_paths());
        let rows_updated = uncommitted.rows_updated;
        let staged = (|| {
            let mut step = self.tx.state.changes.step("update");
            let fence_selections =
                StagedTransaction::committed_deletion_selections(&step, &uncommitted.deletions)?;
            step.assert_cells_unchanged(read_field_ids, fence_selections)?;
            StagedTransaction::stage_deletions(&mut step, uncommitted.deletions)?;
            step.add_fragments(uncommitted.new_fragments)?;
            step.commit()?;
            Ok(rows_updated)
        })();
        self.tx.finalize_step(artifacts, staged).await
    }
}
