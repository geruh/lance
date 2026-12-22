// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Disaggregated Metadata LSM engine for Lance table manifests (`FLAG_MANIFEST_LSM`).
//!
//! Replaces monolithic flat Protobuf manifests with three orthogonal primitives over
//! minimal packed Arrow IPC SSTables:
//! 1. Commit Pointer (`Manifest.manifest_lsm`, field 22, outer `Manifest` remains sole authority);
//! 2. Packed Arrow IPC SSTables (`_meta/sst/*.sst`, Zstd-compressed Arrow IPC Stream leaf pages
//!    + per-pack `LsmLayoutDict` + self-describing directory + optional `RoaringBitmap` filter);
//! 3. Immutable Superblock (`_meta/sb/*.sb`) carrying a flat L2 leaf byte-range directory
//!    (`l2_packs` + `l2_leaves`) and independent `frag` / `idx` compaction roots.

pub mod arrow_leaf;
pub mod cdc;
pub mod codec;
pub mod io_attribution;
pub mod sst;
pub mod sst_2d;
pub mod store;
pub mod writer;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_2d;

pub use cdc::{LsmCdcDiff, diff_lsm_snapshots, is_data_unchanged_operation};
pub use codec::{
    LayoutDictBuilder, LayoutDictResolver, action_visible_rows_delta, apply_frag_action_to_state,
    apply_patch_to_files, coalesce_frag_actions, compute_domain_root_hash,
    compute_l0_prefix_digest, decode_index_metadata_bytes, deletion_file_digest,
    encode_index_metadata, fragment_visible_rows, index_sort_key, make_patch_data_files_action,
    make_remove_frag_action, make_replace_deletion_action, make_upsert_frag_action,
    summarize_actions_touched_fields,
};
pub use io_attribution::{LsmIoAttributionMap, LsmIoBreakdown};
pub use sst::{
    CachedSstMeta, DEFAULT_LEAF_ENTRIES, DEFAULT_SST_CACHE_BYTES, DEFAULT_SST_LEAVES,
    SST_FORMAT_VERSION, SST_FORMAT_VERSION_2D, SST_FORMAT_VERSION_COLUMNAR_IPC, SstCache,
};
pub use sst_2d::{FieldProjectionMode, TwoDimLayoutConfig};
pub use store::{
    LoadedSuperblock, LsmManifestReader, LsmReachableFiles, META_DIR, META_SB_DIR, META_SCHEMA_DIR,
    META_SST_DIR, META_TXIDX_DIR, ResolvedMetaObject, inherit_fragment_base_id,
    inherit_index_base_id, resolve_nested_ref,
};
pub use writer::{
    CompactionPolicy, LsmCommitDelta, LsmConfig, PlannedCompaction, TxIdempotencyCheck,
    build_compacted_manifest, build_lsm_commit_manifest, build_lsm_overwrite_manifest,
    build_lsm_restore_manifest, check_tx_idempotency, cutover_flat_to_lsm, plan_domain_compaction,
    validate_compaction_preconditions,
};
