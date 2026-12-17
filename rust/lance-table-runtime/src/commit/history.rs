// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Read-only handle to a table's committed version history up to a base version.

use std::sync::Arc;

use crate::paths::TRANSACTIONS_DIR;
use lance_core::{Error, Result, box_error};
use lance_io::utils::read_message;
use lance_table::format::{IndexMetadata, Manifest, pb};
use lance_table::io::commit::{CommitHandler, ManifestLocation};
use lance_table::io::manifest::{read_manifest_indexes, read_manifest_with_size};
use lance_table::transaction::Transaction;
use prost::Message;

use crate::TableStorage;
use crate::caches::ManifestKey;
use crate::fragment::FragmentReadContext;
use crate::refs::{self, BranchIdentifier};

/// Read-only binding to a table's committed transaction log up to [`Self::base_version`].
///
/// Used by provenance checks and proto identifiers that must inspect historical
/// committed versions without carrying a mutable [`crate::Table`] or `Dataset`
/// through uncommitted read paths.
#[derive(Clone)]
pub struct CommitHistory {
    pub storage: Arc<TableStorage>,
    pub commit_handler: Arc<dyn CommitHandler>,
    pub base_version: u64,
    pub base_manifest: Arc<Manifest>,
    pub branch: Option<String>,
    pub branch_identifier: Arc<BranchIdentifier>,
    pub manifest_location: ManifestLocation,
}

impl std::fmt::Debug for CommitHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CommitHistory")
            .field("uri", &self.storage.uri)
            .field("base_version", &self.base_version)
            .finish()
    }
}

impl CommitHistory {
    /// Resolve and read the committed manifest at `version`.
    pub async fn checkout_manifest(
        &self,
        version: u64,
    ) -> Result<(ManifestLocation, Arc<Manifest>)> {
        if version == self.base_version && self.branch.is_none() {
            return Ok((self.manifest_location.clone(), self.base_manifest.clone()));
        }

        let mut manifest_location = self
            .commit_handler
            .resolve_version_location(
                &self.storage.base,
                version,
                &self.storage.object_store.inner,
            )
            .await?;

        let cached_manifest = if manifest_location.size.is_some()
            && (self.branch.is_none() || manifest_location.e_tag.is_some())
        {
            let manifest_key = ManifestKey {
                version: manifest_location.version,
                e_tag: manifest_location.e_tag.as_deref(),
            };
            self.storage
                .metadata_cache
                .get_with_key(&manifest_key)
                .await
        } else {
            None
        };

        let manifest = match cached_manifest {
            Some(manifest) => manifest,
            None => {
                let (manifest, file_size) = read_manifest_with_size(
                    &self.storage.object_store,
                    &manifest_location.path,
                    manifest_location.size,
                )
                .await
                .map_err(|e| match &e {
                    Error::NotFound { uri, .. } => {
                        Error::dataset_not_found(uri.clone(), box_error(e))
                    }
                    _ => e,
                })?;
                manifest_location.size = Some(file_size);
                Arc::new(manifest)
            }
        };

        let expected_branch = self.branch.as_deref();
        if manifest.branch.as_deref() != expected_branch {
            return Err(Error::internal(format!(
                "reading version {} on branch '{}' resolved a manifest belonging to branch '{}'",
                version,
                refs::normalize_branch(expected_branch),
                refs::normalize_branch(manifest.branch.as_deref()),
            )));
        }

        Ok((manifest_location, manifest))
    }

    /// Resolve a historical committed version into a [`FragmentReadContext`].
    pub async fn checkout_read_context(
        &self,
        version: u64,
    ) -> Result<(ManifestLocation, FragmentReadContext)> {
        let (location, manifest) = self.checkout_manifest(version).await?;
        let ctx = FragmentReadContext::from_manifest(self.storage.clone(), manifest);
        Ok((location, ctx))
    }

    /// Read the transaction recorded for committed `version`, if any.
    pub async fn read_transaction_by_version(&self, version: u64) -> Result<Option<Transaction>> {
        let (manifest_location, manifest) = self.checkout_manifest(version).await?;
        if let Some(pos) = manifest.transaction_section {
            let reader = match manifest_location.size {
                Some(size) => {
                    self.storage
                        .object_store
                        .open_with_size_u64(&manifest_location.path, size)
                        .await?
                }
                None => {
                    self.storage
                        .object_store
                        .open(&manifest_location.path)
                        .await?
                }
            };

            let tx: pb::Transaction = match read_message(reader.as_ref(), pos).await {
                Err(e)
                    if manifest_location.size.is_some()
                        && e.to_string().contains("file size is too small") =>
                {
                    let reader = self
                        .storage
                        .object_store
                        .open(&manifest_location.path)
                        .await?;
                    read_message(reader.as_ref(), pos).await?
                }
                other => other?,
            };
            Transaction::try_from(tx).map(Some)
        } else if let Some(path) = &manifest.transaction_file {
            let full_path = self
                .storage
                .base
                .clone()
                .join(TRANSACTIONS_DIR)
                .join(path.as_str());
            let data = self
                .storage
                .object_store
                .read_object(&full_path)
                .await?
                .bytes()
                .await?;
            Transaction::try_from(pb::Transaction::decode(data)?).map(Some)
        } else {
            Ok(None)
        }
    }

    /// Read raw index metadata from a resolved historical committed manifest.
    pub async fn read_indices_at(
        &self,
        manifest_location: &ManifestLocation,
        manifest: &Manifest,
    ) -> Result<Vec<IndexMetadata>> {
        read_manifest_indexes(&self.storage.object_store, manifest_location, manifest).await
    }
}
