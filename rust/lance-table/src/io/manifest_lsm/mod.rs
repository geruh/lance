// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Disaggregated Metadata LSM storage layer (`FLAG_MANIFEST_LSM`).

use lance_core::Error;

pub mod arrow_leaf;
pub mod cdc;
pub mod codec;
pub mod sst;
pub mod store;
pub mod writer;

pub use cdc::{LsmCdcDiff, diff_lsm_snapshots, is_data_unchanged_operation};
pub use sst::{
    LsmReadDiagnostics, LsmReadDiagnosticsSnapshot, SstCache, SstCachePoolStats, SstCacheStats,
};
pub use store::{LoadedSuperblock, LsmManifestReader, LsmReachableFiles, META_DIR};
pub use writer::{
    CompactionPolicy, DomainMaintenanceStatus, LsmCommitDelta, LsmConfig, PlannedCompaction,
    build_compacted_manifest, build_lsm_commit_manifest, build_lsm_overwrite_manifest,
    build_lsm_overwrite_manifest_at_version, build_lsm_restore_manifest,
    build_lsm_restore_manifest_at_version, cutover_flat_to_lsm, inspect_domain_status,
    plan_domain_compaction, rewrite_lsm_shallow_clone_indices, validate_compaction_preconditions,
};

/// Error prefix returned when Manifest LSM backpressure requires maintenance.
pub const MAINTENANCE_REQUIRED_PREFIX: &str = "Metadata maintenance required";

/// Returns `true` if `err` indicates Manifest LSM backpressure that can be
/// resolved by running metadata compaction.
pub fn is_maintenance_required_error(err: &Error) -> bool {
    matches!(err, Error::NotSupported { source, .. } if source.to_string().starts_with(MAINTENANCE_REQUIRED_PREFIX))
}

pub(crate) fn maintenance_required_error(message: String) -> Error {
    debug_assert!(message.starts_with(MAINTENANCE_REQUIRED_PREFIX));
    Error::not_supported(message)
}
