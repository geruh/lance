// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Flat cutover and metadata compaction have their own parent and retry rules.

use std::borrow::Cow;
use std::sync::Arc;

use lance_core::{Error, Result};
use lance_table::feature_flags::ensure_can_write_manifest;
use lance_table::format::{ManifestBuildConfig, is_detached_version};
use lance_table::io::manifest_lsm::LsmConfig;
use lance_table::transaction::action::{Action, CompositeOperation, UserStep};
use lance_table::transaction::{Operation, Transaction};

use super::{
    CommitHooks,
    migration::{migrate_fragments, populate_missing_data_file_sizes},
    publish::publish_maintenance_manifest,
    transaction::{ensure_same_table, validate_commit_progress},
    transactions::prepare_managed_history,
};
use crate::Table;

// Upgrading a flat manifest to Manifest LSM changes only storage layout, not
// logical table state, so an empty step lets concurrent writers rebase cleanly.
fn upgrade_transaction(version: u64) -> Transaction {
    let step = UserStep::new("Upgrade manifest to LSM", vec![]);
    Transaction::new(
        version,
        Operation::CompositeOperation(CompositeOperation::new(vec![step])),
        None,
    )
}

impl Table {
    // Path migration can change the manifest key without advancing the version.
    // Verify the head before writing packs, including on a compaction retry.
    async fn refresh_maintenance_parent(&mut self) -> Result<()> {
        self.state.commit_handler.check_can_commit()?;
        ensure_can_write_manifest(&self.manifest)?;
        let version = self.version_id();
        if is_detached_version(version) {
            return Err(Error::invalid_input(format!(
                "Cannot publish Manifest LSM maintenance from detached version {version}"
            )));
        }
        prepare_managed_history(self).await?;
        let (head, location) = self.latest_manifest().await?;
        validate_commit_progress(self, &location)?;
        ensure_same_table(self, &head)?;
        ensure_can_write_manifest(&head)?;
        if is_detached_version(head.version) || is_detached_version(head.version + 1) {
            return Err(Error::invalid_input(format!(
                "Cannot publish a regular version after version {}",
                head.version
            )));
        }
        if !self.manifest.is_lsm() && head.version != version {
            return Err(Error::commit_conflict_source(
                version + 1,
                "concurrent commit conflicted with flat-to-LSM cutover".into(),
            ));
        }
        if head.version != version
            || location.naming_scheme != self.manifest_location().naming_scheme
        {
            self.state.validate_base_paths(&head)?;
            self.set_manifest(head, location);
        }
        Ok(())
    }

    /// Upgrade a Flat manifest snapshot in place to Manifest LSM (`v -> v + 1`),
    /// preserving the table's existing manifest naming scheme and committing via its
    /// configured [`CommitHandler`](lance_table::io::commit::CommitHandler).
    ///
    /// Returns `Ok(())` without writing if the table is already in LSM format.
    pub async fn upgrade_manifest_to_lsm(&mut self, config: Option<LsmConfig>) -> Result<()> {
        self.upgrade_manifest_to_lsm_with_options(
            config,
            &ManifestBuildConfig::default().with_disable_transaction_file(true),
            CommitHooks::default(),
        )
        .await
    }

    /// Use the caller's transaction storage policy and lifecycle hooks for maintenance.
    #[doc(hidden)]
    pub async fn upgrade_manifest_to_lsm_with_options(
        &mut self,
        config: Option<LsmConfig>,
        build_config: &ManifestBuildConfig,
        hooks: CommitHooks<'_>,
    ) -> Result<()> {
        if self.manifest.is_lsm() {
            return Ok(());
        }
        self.refresh_maintenance_parent().await?;
        let cfg = config.unwrap_or_default();
        let indices = self.load_index_metadata().await?;
        // Unlike Flat, LSM records exact physical and visible counts in each leaf.
        let mut parent = Cow::Borrowed(self.manifest.as_ref());
        // As in the normal commit path, pre-writer-version counts can be
        // present but wrong (e.g. v0.8.0 subtracted deletions twice).
        let recompute_stats = parent.writer_version.is_none();
        if recompute_stats
            || parent
                .fragments
                .iter()
                .any(|fragment| fragment.num_rows().is_none())
        {
            let migrated = migrate_fragments(self, &parent.fragments, recompute_stats).await?;
            // Migration drops empty or inconsistent fragments. A layout change
            // may fill missing counts, but must never remove a fragment.
            if migrated.len() != parent.fragments.len() {
                return Err(Error::invalid_input(format!(
                    "Manifest LSM upgrade must preserve all {} fragments, but only {} have valid nonempty row counts",
                    parent.fragments.len(),
                    migrated.len()
                )));
            }
            parent.to_mut().fragments = Arc::new(migrated);
        } else {
            let populated =
                populate_missing_data_file_sizes(self, Arc::clone(&parent.fragments)).await?;
            if !Arc::ptr_eq(&populated, &parent.fragments) {
                parent.to_mut().fragments = populated;
            }
        }
        let now_nanos = build_config
            .timestamp_nanos()
            .unwrap_or_else(|| hooks.timestamp_nanos());
        let next_manifest = lance_table::io::manifest_lsm::cutover_flat_to_lsm_with_cache(
            &self.state.storage,
            &self.state.base,
            &parent,
            indices.as_ref(),
            self.manifest.version + 1,
            now_nanos,
            &cfg,
            Some(self.state.session.lsm_sst_cache()),
        )
        .await?;
        let transaction = upgrade_transaction(self.manifest.version);
        let version = next_manifest.version;
        if !publish_maintenance_manifest(self, next_manifest, &transaction, build_config, hooks)
            .await?
        {
            return Err(Error::commit_conflict_source(
                version,
                "concurrent commit conflicted with flat-to-LSM cutover".into(),
            ));
        }
        Ok(())
    }

    /// Run single-domain metadata compaction (`Frag` or `Idx`) on a Manifest LSM table,
    /// retrying CAS publication against concurrent appends/deletes without recomputing SSTs
    /// and preserving post-watermark `l0_tail` deltas. Use `CompactionPolicy::MergeL1`
    /// for background maintenance and `FullDrain` to include the active tail.
    ///
    /// Returns `Ok(true)` if a compaction commit was published, or `Ok(false)` if there was
    /// nothing to compact or a concurrent compactor/reset invalidated preconditions.
    pub async fn compact_metadata(
        &mut self,
        domain: lance_table::format::LsmDomain,
        config: Option<LsmConfig>,
    ) -> Result<bool> {
        self.compact_metadata_with_options(
            domain,
            config,
            &ManifestBuildConfig::default().with_disable_transaction_file(true),
            CommitHooks::default(),
        )
        .await
    }

    /// Use the caller's transaction storage policy and lifecycle hooks for maintenance.
    #[doc(hidden)]
    pub async fn compact_metadata_with_options(
        &mut self,
        domain: lance_table::format::LsmDomain,
        config: Option<LsmConfig>,
        build_config: &ManifestBuildConfig,
        hooks: CommitHooks<'_>,
    ) -> Result<bool> {
        const MAX_COMPACT_CAS_RETRIES: usize = 16;
        if !self.manifest.is_lsm() {
            return Err(Error::invalid_input(
                "compact_metadata requires a Manifest LSM table (FLAG_MANIFEST_LSM)",
            ));
        }
        self.refresh_maintenance_parent().await?;
        let cfg = config.unwrap_or_default();
        let reader = self.lsm_reader();
        let Some(plan) = lance_table::io::manifest_lsm::plan_domain_compaction(
            &self.state.storage,
            &self.state.base,
            &reader,
            &self.manifest,
            domain,
            &cfg,
        )
        .await?
        else {
            return Ok(false);
        };

        let transaction = Transaction::new(plan.read_version, plan.to_operation(), None);
        for attempt in 0..MAX_COMPACT_CAS_RETRIES {
            let now_nanos = build_config
                .timestamp_nanos()
                .unwrap_or_else(|| hooks.timestamp_nanos());
            let latest_sb = reader.load_superblock(&self.manifest).await?;
            let Some(compacted) =
                lance_table::io::manifest_lsm::build_compacted_manifest_with_cache(
                    &self.state.storage,
                    &self.state.base,
                    &self.manifest,
                    &latest_sb,
                    &plan,
                    now_nanos,
                    Some(reader.cache()),
                    Some(Arc::new(self.state.to_storage())),
                )
                .await?
            else {
                return Ok(false);
            };

            let version = compacted.version;
            if publish_maintenance_manifest(self, compacted, &transaction, build_config, hooks)
                .await?
            {
                return Ok(true);
            }
            if attempt + 1 == MAX_COMPACT_CAS_RETRIES {
                return Err(Error::commit_conflict_source(
                    version,
                    format!(
                        "CompactMetadata exceeded {MAX_COMPACT_CAS_RETRIES} CAS retry attempts"
                    )
                    .into(),
                ));
            }
            let previous = self.version_id();
            self.refresh_maintenance_parent().await?;
            // A restore can reinstate byte-identical pack references. Check
            // intervening transactions even if the latest root still matches.
            for version in previous + 1..=self.version_id() {
                let Some(txn) = self.read_transaction_by_version(version).await? else {
                    return Ok(false);
                };
                let invalidated = match &txn.operation {
                    Operation::Overwrite { .. }
                    | Operation::Restore { .. }
                    | Operation::Unknown { .. } => true,
                    Operation::CompactMetadata {
                        domain: other,
                        flush: other_flush,
                        merge: other_merge,
                    } => {
                        *other == domain
                            && ((plan.flush.is_some() && other_flush.is_some())
                                || (plan.merge.is_some() && other_merge.is_some()))
                    }
                    Operation::CompositeOperation(op) => op
                        .iter_actions()
                        .any(|a| matches!(a, Action::ResetTable(_))),
                    _ => false,
                };
                if invalidated {
                    return Ok(false);
                }
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use lance_table::format::LsmDomain;

    use super::*;

    #[tokio::test]
    async fn lsm_maintenance_enforces_flag_gate_and_preconditions() {
        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![1, 2, 3]))]).unwrap();
        let mut table = crate::InsertBuilder::new(dir.as_str())
            .execute(vec![batch])
            .await
            .unwrap();
        assert!(!table.is_manifest_lsm());

        // 1. compact_metadata on a flat table fails with InvalidInput.
        let err = table
            .compact_metadata(LsmDomain::Frag, None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

        // 2. Detached version maintenance is rejected before I/O.
        let detached_ver = 1u64 << 63 | 1;
        assert!(is_detached_version(detached_ver));
        let mut detached_flat = table.clone();
        Arc::make_mut(&mut detached_flat.manifest).version = detached_ver;
        let err = detached_flat
            .upgrade_manifest_to_lsm(None)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
        assert!(err.to_string().contains("detached version"), "{err}");

        // 3. upgrade_manifest_to_lsm fails with NotSupported while FLAG_MANIFEST_LSM is gated,
        //    and succeeds cleanly once enabled.
        let upgrade_res = table.upgrade_manifest_to_lsm(None).await;
        if lance_table::feature_flags::can_write_dataset(
            lance_table::feature_flags::FLAG_MANIFEST_LSM,
        ) {
            upgrade_res.unwrap();
            assert!(table.is_manifest_lsm());
            assert_eq!(table.version_id(), 2);
        } else {
            let err = upgrade_res.unwrap_err();
            assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
            let reopened = crate::TableBuilder::from_uri(dir.as_str())
                .load()
                .await
                .unwrap();
            assert_eq!(reopened.version_id(), 1);
            assert!(!reopened.is_manifest_lsm());
        }
    }
}
