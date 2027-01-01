// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM engine for Lance table manifests (`FLAG_MANIFEST_LSM`).
//!
//! Replaces monolithic flat Protobuf manifests with three orthogonal primitives over
//! minimal packed Arrow IPC SSTables (`pack_version = 1`):
//! 1. Manifest extension (`Manifest.manifest_lsm`, field 22, outer `Manifest` remains sole authority);
//! 2. Packed Arrow IPC SSTables (`_meta/sst/<id>.sst`, Zstd-compressed Arrow IPC Stream V5 leaves
//!    + optional per-pack `LayoutDictionary` + optional directory + optional `RoaringBitmap` filter);
//! 3. Immutable Superblock (`_meta/sb/<id>.sb` or inline `LsmSuperblock`) carrying a flat L2 leaf
//!    directory (`l2_packs` + `l2_leaves`), `live_fragment_ids`, and independent fragment/index roots.

use lance_core::Error;

pub mod arrow_leaf;
pub mod codec;
pub mod sst;
pub mod store;
pub mod writer;

#[cfg(test)]
mod tests;

/// Error prefix returned when Manifest LSM backpressure requires maintenance.
pub const MAINTENANCE_REQUIRED_PREFIX: &str = "Metadata maintenance required";

/// Returns `true` if `err` indicates Manifest LSM backpressure that can be
/// resolved by running metadata compaction (typically [`CompactionPolicy::FullDrain`]).
pub fn is_maintenance_required_error(err: &Error) -> bool {
    matches!(err, Error::NotSupported { source, .. } if source.to_string().starts_with(MAINTENANCE_REQUIRED_PREFIX))
}

pub(crate) fn maintenance_required_error(message: String) -> Error {
    debug_assert!(message.starts_with(MAINTENANCE_REQUIRED_PREFIX));
    Error::not_supported(message)
}

pub use codec::{
    FragmentLsmCounts, LayoutDictBuilder, LayoutDictResolver, action_visible_rows_delta,
    apply_frag_action_to_state, apply_idx_action_to_state, coalesce_frag_actions,
    decode_index_metadata_bytes, decode_roaring_bitmap_strict, encode_fragment_delta,
    encode_index_metadata, encode_roaring_bitmap, fragment_lsm_counts, fragment_physical_rows,
    fragment_visible_rows, index_metadata_to_pb, index_sort_key, make_remove_frag_action,
    make_remove_idx_action, make_replace_deletion_action, make_upsert_frag_action,
    make_upsert_idx_action, pb_fragment_visible_rows, validate_index_key,
};
pub use sst::{
    CachedFragmentDeltaMeta, CachedIndexMeta, DEFAULT_LEAF_ENTRIES, DEFAULT_SST_CACHE_BYTES,
    DEFAULT_SST_LEAVES, LsmReadDiagnostics, LsmReadDiagnosticsSnapshot, SstCache,
    SstCachePoolStats, SstCacheStats,
};
pub use store::{
    LoadedSuperblock, LsmBaseResolver, LsmManifestReader, LsmReachableFiles, META_DIR, META_SB_DIR,
    META_SST_DIR, ResolvedMetaObject, UriBaseResolver, coalesce_action_list,
    inherit_fragment_base_id, inherit_index_base_id, resolve_nested_ref,
};
pub use writer::{
    CompactionPolicy, LsmCommitDelta, LsmConfig, PlannedCompaction, build_compacted_manifest,
    build_compacted_manifest_with_cache, build_lsm_commit_manifest, cutover_flat_to_lsm,
    cutover_flat_to_lsm_with_cache, frag_l0_tail_bytes, idx_l0_tail_bytes, plan_domain_compaction,
    rewrite_lsm_shallow_clone_indices, validate_compaction_preconditions,
};
