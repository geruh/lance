// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Disaggregated Metadata LSM engine for Lance table manifests (`FLAG_MANIFEST_LSM`).
//!
//! Replaces monolithic flat Protobuf manifests with three orthogonal primitives over
//! native Lance File v2.2 SSTables:
//! 1. Commit Pointer (`Manifest.manifest_lsm`, field 22, outer `Manifest` remains sole authority);
//! 2. Native Lance File v2.2 SSTables (`_meta/sst/*.lance`, `1-row-per-leaf Binary fullzip+zstd`);
//! 3. Immutable Superblock (`_meta/sb/*.sb`) with independent `frag` and `idx` compaction roots.

pub mod cdc;
pub mod codec;
pub mod order_key;
pub mod sst;
pub mod store;
pub mod writer;

#[cfg(test)]
mod tests;

pub use cdc::{LsmCdcDiff, diff_lsm_snapshots, is_data_unchanged_operation};
pub use codec::{
    LayoutDictBuilder, LayoutDictResolver, action_visible_rows_delta, apply_frag_action_to_state,
    coalesce_frag_actions, compute_domain_root_hash, compute_l0_prefix_digest,
    decode_index_metadata_bytes, deletion_file_digest, encode_index_metadata,
    fragment_visible_rows, index_sort_key, make_remove_frag_action, make_replace_deletion_action,
    make_upsert_frag_action,
};
pub use order_key::{
    RewriteKeyAssignment, RewriteKeyGroup, allocate_half_open_keys, assign_append_order_key,
    assign_cutover_order_keys, assign_rewrite_order_keys, default_order_key, is_default_order_key,
    midpoint_between, next_tail_order_key,
};
pub use sst::{
    CachedSstMeta, DEFAULT_LEAF_ENTRIES, DEFAULT_SST_CACHE_BYTES, DEFAULT_SST_LEAVES, SstCache,
};
pub use store::{
    LoadedSuperblock, LsmManifestReader, LsmReachableFiles, META_DIR, META_SB_DIR, META_SCHEMA_DIR,
    META_SST_DIR, META_TXIDX_DIR, ResolvedMetaObject, inherit_fragment_base_id,
    inherit_index_base_id, resolve_nested_ref,
};
pub use writer::{
    LsmCommitDelta, LsmConfig, PlannedCompaction, TxIdempotencyCheck, build_compacted_manifest,
    build_lsm_commit_manifest, build_lsm_overwrite_manifest, build_lsm_restore_manifest,
    check_tx_idempotency, cutover_flat_to_lsm, plan_domain_compaction,
    validate_compaction_preconditions,
};
