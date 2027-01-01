// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM storage layer (`FLAG_MANIFEST_LSM`).

use lance_core::Error;

pub mod arrow_leaf;
pub mod codec;
pub mod sst;
pub mod store;
pub mod writer;

pub use sst::{
    LsmReadDiagnostics, LsmReadDiagnosticsSnapshot, SstCache, SstCachePoolStats, SstCacheStats,
};
pub use store::{
    LoadedSuperblock, LsmBaseResolver, LsmManifestReader, LsmReachableFiles, META_DIR,
    UriBaseResolver,
};
pub use writer::{
    CompactionPolicy, LsmCommitDelta, LsmConfig, PlannedCompaction, build_compacted_manifest,
    build_compacted_manifest_with_cache, frag_l0_tail_bytes, idx_l0_tail_bytes,
    validate_compaction_preconditions,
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
