// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Read-only handle to a table's committed version history up to a base version.

use std::sync::Arc;

use lance_table::io::commit::{CommitHandler, ManifestLocation};

use crate::TableStorage;
use crate::refs::BranchIdentifier;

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
