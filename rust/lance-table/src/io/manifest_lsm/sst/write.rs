// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Spec-compliant packed Arrow IPC SSTable (`pack_version = 1`) writers for
//! `fragment_base`, `fragment_delta`, `index_base`, and `index_delta` packs.

use std::sync::Arc;

use arrow_array::RecordBatch;
use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use prost::Message;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::format::{Fragment, pb};

use super::super::arrow_leaf::{
    LeafSchemaKind, PrefixBudget, batch_decoded_bytes, decode_leaf_ipc_batch,
    encode_frag_base_leaf_ipc, encode_frag_delta_leaf_ipc_with_batch, encode_idx_base_leaf_ipc,
    encode_idx_delta_leaf_ipc_with_batch, materialize_frag_delta_batch,
    materialize_idx_delta_batch,
};
use super::super::codec::{LayoutDictBuilder, LayoutDictResolver, encode_roaring_bitmap};
use super::super::store::{META_SST_DIR, join_relative_path};
use super::{
    CachedFragmentDeltaMeta, CachedIndexMeta, DEFAULT_MAX_DECODED_COMPACTION_BYTES,
    SST_FORMAT_VERSION, SST_MAGIC, SST_TRAILER_LEN, SstCache, zstd_compress_single_frame,
};

#[allow(clippy::too_many_arguments)]
fn write_trailer(
    buf: &mut Vec<u8>,
    dict_off: u64,
    dict_len: u32,
    dir_off: u64,
    dir_len: u32,
    filter_off: u64,
    filter_len: u32,
    leaf_count: u32,
) {
    buf.extend_from_slice(&dict_off.to_le_bytes());
    buf.extend_from_slice(&dict_len.to_le_bytes());
    buf.extend_from_slice(&dir_off.to_le_bytes());
    buf.extend_from_slice(&dir_len.to_le_bytes());
    buf.extend_from_slice(&filter_off.to_le_bytes());
    buf.extend_from_slice(&filter_len.to_le_bytes());
    buf.extend_from_slice(&leaf_count.to_le_bytes());
    buf.extend_from_slice(&SST_FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&SST_MAGIC);
}

/// Max total decoded leaf batch bytes retained on a prepared delta pack for
/// write-through caching into [`SstCache`] on `put()`.
const MAX_WRITE_CACHE_PAGE_BYTES: usize = 4 * 1024 * 1024;

/// Prepared immutable L2 fragment base pack ready to write to `_meta/sst/<id>.sst`.
pub struct PreparedFragBasePack {
    pub bytes: Vec<u8>,
    pub pack_ref: pb::FragmentBasePackRef,
    pub leaves: Vec<pb::FragmentLeafPointer>,
    pub dict: Arc<LayoutDictResolver>,
}

impl PreparedFragBasePack {
    pub async fn put(
        self,
        store: &Storage,
        base_path: &Path,
        cache: Option<&SstCache>,
    ) -> Result<pb::FragmentBasePackRef> {
        let obj = self.pack_ref.object.as_ref().expect("prepared object");
        let full_path = join_relative_path(base_path, &obj.relative_path)?;
        store.put(&full_path, &self.bytes).await?;
        if let Some(cache) = cache {
            let key = cache.scope_key(store, &full_path);
            cache.insert_pack_dict(key, self.dict);
        }
        Ok(self.pack_ref)
    }
}

/// Prepared immutable fragment delta pack ready to write to `_meta/sst/<id>.sst`.
pub struct PreparedFragDeltaPack {
    pub bytes: Vec<u8>,
    pub pack_ref: pb::FragmentDeltaPackRef,
    pub cached_meta: Arc<CachedFragmentDeltaMeta>,
    pub(crate) pages: Vec<(u64, u32, Arc<RecordBatch>)>,
}

impl PreparedFragDeltaPack {
    pub async fn put(
        self,
        store: &Storage,
        base_path: &Path,
        cache: Option<&SstCache>,
    ) -> Result<pb::FragmentDeltaPackRef> {
        let obj = self.pack_ref.object.as_ref().expect("prepared object");
        let full_path = join_relative_path(base_path, &obj.relative_path)?;
        store.put(&full_path, &self.bytes).await?;
        if let Some(cache) = cache {
            let key = cache.scope_key(store, &full_path);
            cache.insert_frag_delta_meta(key.clone(), self.cached_meta);
            for (offset, length, batch) in self.pages {
                cache.insert_leaf(key.clone(), offset, length, batch);
            }
        }
        Ok(self.pack_ref)
    }

    pub fn decode_actions_with_budget(
        &self,
        budget: &PrefixBudget,
    ) -> Result<Vec<pb::FragmentDeltaAction>> {
        let mut out = Vec::new();
        for entry in &self.cached_meta.entries {
            let start = entry.offset as usize;
            let end = start + entry.length as usize;
            let batch =
                decode_leaf_ipc_batch(&self.bytes[start..end], LeafSchemaKind::FragmentDelta)?;
            let batch_bytes = batch_decoded_bytes(&batch);
            budget.charge(batch_bytes)?;
            let actions = materialize_frag_delta_batch(
                &batch,
                &self.cached_meta.layout_dict,
                self.cached_meta.has_dictionary,
            )?;
            for act in actions {
                budget.charge(std::mem::size_of_val(&act) + act.encoded_len())?;
                out.push(act);
            }
            drop(batch);
            budget.release(batch_bytes);
        }
        Ok(out)
    }
}

/// Prepared immutable index pack (`index_base` or `index_delta`) ready to write.
pub struct PreparedIdxPack {
    pub bytes: Vec<u8>,
    pub pack_ref: pb::IndexPackRef,
    pub cached_meta: Arc<CachedIndexMeta>,
    pub(crate) pages: Vec<(u64, u32, Arc<RecordBatch>)>,
}

impl PreparedIdxPack {
    pub async fn put(
        self,
        store: &Storage,
        base_path: &Path,
        cache: Option<&SstCache>,
    ) -> Result<pb::IndexPackRef> {
        let obj = self.pack_ref.object.as_ref().expect("prepared object");
        let full_path = join_relative_path(base_path, &obj.relative_path)?;
        store.put(&full_path, &self.bytes).await?;
        if let Some(cache) = cache {
            let key = cache.scope_key(store, &full_path);
            cache.insert_idx_meta(key.clone(), self.cached_meta);
            for (offset, length, batch) in self.pages {
                cache.insert_leaf(key.clone(), offset, length, batch);
            }
        }
        Ok(self.pack_ref)
    }

    pub fn decode_actions_with_budget(
        &self,
        budget: &PrefixBudget,
    ) -> Result<Vec<pb::IndexDeltaAction>> {
        let mut out = Vec::new();
        for entry in &self.cached_meta.entries {
            let start = entry.offset as usize;
            let end = start + entry.length as usize;
            let batch = decode_leaf_ipc_batch(&self.bytes[start..end], LeafSchemaKind::IndexDelta)?;
            let batch_bytes = batch_decoded_bytes(&batch);
            budget.charge(batch_bytes)?;
            let actions = materialize_idx_delta_batch(&batch)?;
            for act in actions {
                budget.charge(std::mem::size_of_val(&act) + act.encoded_len())?;
                out.push(act);
            }
            drop(batch);
            budget.release(batch_bytes);
        }
        Ok(out)
    }
}

/// Prepare one or more L2 `fragment_base` packs from sorted fragments.
///
/// L2 fragment base packs omit the in-pack leaf directory (`directory_length = 0`)
/// and Roaring filter (`filter_length = 0`) per the Manifest LSM spec.
pub fn prepare_frag_base_packs(
    sorted_fragments: &[Fragment],
    leaf_entries: usize,
    sst_leaves: usize,
    start_pack_index: u32,
) -> Result<Vec<PreparedFragBasePack>> {
    if sorted_fragments.is_empty() {
        return Ok(Vec::new());
    }
    // Initial packs must be readable under the same decoded budget as a later merge.
    let mut tracker = FragPackSplitTracker::new(
        leaf_entries,
        sst_leaves,
        DEFAULT_MAX_DECODED_COMPACTION_BYTES,
    );
    tracker.push_fragment(&sorted_fragments[0]);
    let mut pages = sorted_fragments.chunk_by(|_, next| {
        tracker.push_fragment(next);
        tracker.cur_leaf_entries > 1
    });
    let mut prepared = Vec::new();
    let mut end = 0;

    while end < sorted_fragments.len() {
        let start = end;
        let pack_index = start_pack_index + prepared.len() as u32;
        let mut dict_builder = LayoutDictBuilder::new();
        let mut buf = Vec::new();
        let mut leaves = Vec::new();
        let mut pack_visible = 0u64;

        for leaf_frags in pages.by_ref().take(sst_leaves.max(1)) {
            end += leaf_frags.len();
            let offset = buf.len() as u64;
            let (ipc, leaf_visible) = encode_frag_base_leaf_ipc(leaf_frags, &mut dict_builder)?;
            let length = u32::try_from(ipc.len()).map_err(|_| {
                Error::internal("fragment_base Arrow IPC leaf exceeds u32::MAX bytes".to_string())
            })?;
            buf.extend_from_slice(&ipc);
            pack_visible = pack_visible
                .checked_add(leaf_visible)
                .ok_or_else(|| Error::internal("pack visible_rows overflow".to_string()))?;
            leaves.push(pb::FragmentLeafPointer {
                pack_index,
                offset,
                length,
                min_fragment_id: leaf_frags.first().unwrap().id,
                max_fragment_id: leaf_frags.last().unwrap().id,
                leaf_visible_rows: leaf_visible,
            });
        }

        let (dict_off, dict_len, resolved_dict) = if dict_builder.is_empty() {
            (0u64, 0u32, Arc::new(LayoutDictResolver::default()))
        } else {
            let pb_dict = dict_builder.build();
            let resolved = Arc::new(LayoutDictResolver::from_proto(&pb_dict));
            let compressed = zstd_compress_single_frame(&pb_dict.encode_to_vec())?;
            let off = buf.len() as u64;
            let len = u32::try_from(compressed.len()).map_err(|_| {
                Error::internal("LayoutDictionary exceeds u32::MAX bytes".to_string())
            })?;
            buf.extend_from_slice(&compressed);
            (off, len, resolved)
        };

        let leaf_count = u32::try_from(leaves.len()).map_err(|_| {
            Error::internal("fragment_base leaf_count exceeds u32::MAX".to_string())
        })?;
        // L2 fragment base packs forbid in-pack leaf directory and Roaring filter.
        write_trailer(&mut buf, dict_off, dict_len, 0, 0, 0, 0, leaf_count);
        let footer_size_bytes = dict_len
            .checked_add(SST_TRAILER_LEN as u32)
            .ok_or_else(|| Error::internal("footer_size_bytes overflow".to_string()))?;
        let relative_path = format!("{META_SST_DIR}/{}.sst", Uuid::new_v4());
        let file_size_bytes = buf.len() as u64;

        let pack_frags = &sorted_fragments[start..end];
        let pack_ref = pb::FragmentBasePackRef {
            object: Some(pb::RelativeObjectRef {
                relative_path,
                base_id: None,
                file_size_bytes,
            }),
            min_fragment_id: pack_frags.first().unwrap().id,
            max_fragment_id: pack_frags.last().unwrap().id,
            num_entries: pack_frags.len() as u64,
            visible_rows: pack_visible,
            footer_size_bytes,
        };
        prepared.push(PreparedFragBasePack {
            bytes: buf,
            pack_ref,
            leaves,
            dict: resolved_dict,
        });
    }

    Ok(prepared)
}

/// Write sorted fragments into one or more L2 `fragment_base` SST packs.
#[allow(clippy::too_many_arguments)]
pub async fn write_frag_base_packs(
    store: &Storage,
    base_path: &Path,
    sorted_fragments: &[Fragment],
    leaf_entries: usize,
    sst_leaves: usize,
    start_pack_index: u32,
    cache: Option<&SstCache>,
) -> Result<(Vec<pb::FragmentBasePackRef>, Vec<pb::FragmentLeafPointer>)> {
    let prepared =
        prepare_frag_base_packs(sorted_fragments, leaf_entries, sst_leaves, start_pack_index)?;
    put_prepared_frag_base(store, base_path, prepared, cache, None).await
}

pub(in crate::io::manifest_lsm) async fn put_prepared_frag_base(
    store: &Storage,
    base_path: &Path,
    prepared: Vec<PreparedFragBasePack>,
    cache: Option<&SstCache>,
    mut staged_paths: Option<&mut Vec<String>>,
) -> Result<(Vec<pb::FragmentBasePackRef>, Vec<pb::FragmentLeafPointer>)> {
    let mut pack_refs = Vec::with_capacity(prepared.len());
    let mut all_leaves = Vec::new();
    for p in prepared {
        let obj = p.pack_ref.object.as_ref().expect("prepared object");
        let full_path = join_relative_path(base_path, &obj.relative_path)?;
        store.put(&full_path, &p.bytes).await?;
        if let Some(paths) = &mut staged_paths {
            paths.push(obj.relative_path.clone());
        }
        if let Some(cache) = cache {
            let key = cache.scope_key(store, &full_path);
            cache.insert_pack_dict(key, p.dict);
        }
        pack_refs.push(p.pack_ref);
        all_leaves.extend(p.leaves);
    }
    Ok((pack_refs, all_leaves))
}

/// Prepare one `fragment_delta` pack (L1 partition or spilled L0 entry) from sorted actions.
///
/// Always writes an uncompressed 32-bit portable Roaring filter covering exact touched IDs
/// and `FragmentDeltaLeafDirectory.removed_fragment_ids` covering exact `remove_fragment` IDs.
pub fn prepare_frag_delta_pack(
    sorted_actions: &[pb::FragmentDeltaAction],
    frag_count_delta: i64,
    leaf_entries: usize,
) -> Result<PreparedFragDeltaPack> {
    if sorted_actions.is_empty() {
        return Err(Error::invalid_input(
            "Cannot write empty fragment_delta pack",
        ));
    }
    let any_lifted_files = sorted_actions.iter().any(|a| {
        matches!(
            &a.action,
            Some(pb::fragment_delta_action::Action::UpsertFragment(f))
                if !f.files.is_empty() || !f.overlays.is_empty()
        )
    });

    let mut dict_builder = any_lifted_files.then(LayoutDictBuilder::new);
    let mut buf = Vec::new();
    let mut dir_entries = Vec::new();
    let mut pages: Vec<(u64, u32, Arc<RecordBatch>)> = Vec::new();
    let mut cache_pages_bytes = 0usize;
    let mut keep_pages = true;
    let mut touched_ids = RoaringBitmap::new();
    let mut removed_ids = RoaringBitmap::new();
    let mut total_delta = 0i64;

    // A merge holds one page per run. Account for the decoded file descriptors
    // as well as the variable-length payload, even when paths compress well.
    let mut tracker =
        FragPackSplitTracker::new(leaf_entries, 1, DEFAULT_MAX_DECODED_COMPACTION_BYTES);
    tracker.push_action(&sorted_actions[0]);
    for leaf_actions in sorted_actions.chunk_by(|_, next| {
        tracker.push_action(next);
        tracker.cur_leaf_entries > 1
    }) {
        for act in leaf_actions {
            let id_u32 = u32::try_from(act.fragment_id).map_err(|_| {
                Error::invalid_input(format!("Fragment ID {} exceeds u32::MAX", act.fragment_id))
            })?;
            if !touched_ids.insert(id_u32) {
                return Err(Error::invalid_input(format!(
                    "Duplicate fragment ID {id_u32} in fragment delta pack"
                )));
            }
            if matches!(
                act.action,
                Some(pb::fragment_delta_action::Action::RemoveFragment(_))
            ) {
                removed_ids.insert(id_u32);
            }
        }
        let offset = buf.len() as u64;
        let (ipc, leaf_delta, batch) =
            encode_frag_delta_leaf_ipc_with_batch(leaf_actions, dict_builder.as_mut())?;
        let length = u32::try_from(ipc.len()).map_err(|_| {
            Error::internal("fragment_delta Arrow IPC leaf exceeds u32::MAX bytes".to_string())
        })?;
        buf.extend_from_slice(&ipc);
        if keep_pages {
            let mem = batch.get_array_memory_size().max(64);
            cache_pages_bytes = cache_pages_bytes.saturating_add(mem);
            if cache_pages_bytes <= MAX_WRITE_CACHE_PAGE_BYTES {
                pages.push((offset, length, Arc::new(batch)));
            } else {
                pages.clear();
                keep_pages = false;
            }
        }
        total_delta = total_delta.checked_add(leaf_delta).ok_or_else(|| {
            Error::internal("fragment_delta visible_rows_delta overflow".to_string())
        })?;
        dir_entries.push(pb::FragmentDeltaLeafEntry {
            offset,
            length,
            min_fragment_id: leaf_actions.first().unwrap().fragment_id,
            max_fragment_id: leaf_actions.last().unwrap().fragment_id,
            visible_rows_delta: leaf_delta,
        });
    }

    let (dict_off, dict_len, has_dictionary, resolved_dict) = match dict_builder {
        Some(builder) if !builder.is_empty() => {
            let pb_dict = builder.build();
            let resolved = Arc::new(LayoutDictResolver::from_proto(&pb_dict));
            let compressed = zstd_compress_single_frame(&pb_dict.encode_to_vec())?;
            let off = buf.len() as u64;
            let len = u32::try_from(compressed.len()).map_err(|_| {
                Error::internal("LayoutDictionary exceeds u32::MAX bytes".to_string())
            })?;
            buf.extend_from_slice(&compressed);
            (off, len, true, resolved)
        }
        _ => (0u64, 0u32, false, Arc::new(LayoutDictResolver::default())),
    };

    let removed_fragment_ids_bytes = if removed_ids.is_empty() {
        Vec::new()
    } else {
        encode_roaring_bitmap(&removed_ids)?
    };
    let pb_dir = pb::FragmentDeltaLeafDirectory {
        entries: dir_entries.clone(),
        removed_fragment_ids: removed_fragment_ids_bytes,
    };
    let dir_compressed = zstd_compress_single_frame(&pb_dir.encode_to_vec())?;
    let dir_off = buf.len() as u64;
    let dir_len = u32::try_from(dir_compressed.len()).map_err(|_| {
        Error::internal("FragmentDeltaLeafDirectory exceeds u32::MAX bytes".to_string())
    })?;
    buf.extend_from_slice(&dir_compressed);

    let filter_bytes = encode_roaring_bitmap(&touched_ids)?;
    let filter_off = buf.len() as u64;
    let filter_len = u32::try_from(filter_bytes.len())
        .map_err(|_| Error::internal("Roaring filter exceeds u32::MAX bytes".to_string()))?;
    buf.extend_from_slice(&filter_bytes);

    let leaf_count = u32::try_from(dir_entries.len())
        .map_err(|_| Error::internal("fragment_delta leaf_count exceeds u32::MAX".to_string()))?;
    write_trailer(
        &mut buf, dict_off, dict_len, dir_off, dir_len, filter_off, filter_len, leaf_count,
    );

    let footer_size_bytes = dict_len
        .checked_add(dir_len)
        .and_then(|s| s.checked_add(filter_len))
        .and_then(|s| s.checked_add(SST_TRAILER_LEN as u32))
        .ok_or_else(|| Error::internal("footer_size_bytes overflow".to_string()))?;
    let relative_path = format!("{META_SST_DIR}/{}.sst", Uuid::new_v4());
    let file_size_bytes = buf.len() as u64;

    // Each ID occurs once. Count removals from the footer bitmap and
    // recover insertions from the logical delta without loading the parent.
    let removed_fragments = removed_ids.len();
    let added_fragments = removed_fragments.checked_add_signed(frag_count_delta)
        .filter(|&added| added <= touched_ids.len() - removed_fragments)
        .ok_or_else(|| Error::invalid_input(format!(
            "Fragment count delta {frag_count_delta} inconsistent with {} entries and {removed_fragments} removals", touched_ids.len()
        )))?;
    let pack_ref = pb::FragmentDeltaPackRef {
        added_fragments,
        removed_fragments,
        object: Some(pb::RelativeObjectRef {
            relative_path,
            base_id: None,
            file_size_bytes,
        }),
        min_fragment_id: sorted_actions.first().unwrap().fragment_id,
        max_fragment_id: sorted_actions.last().unwrap().fragment_id,
        num_entries: sorted_actions.len() as u64,
        visible_rows_delta: total_delta,
        footer_size_bytes,
    };
    let cached_meta = Arc::new(CachedFragmentDeltaMeta {
        layout_dict: resolved_dict,
        has_dictionary,
        entries: dir_entries,
        removed_fragment_ids: removed_ids,
        frag_filter: Some(touched_ids),
    });

    Ok(PreparedFragDeltaPack {
        bytes: buf,
        pack_ref,
        cached_meta,
        pages,
    })
}

/// Write one `fragment_delta` pack to object storage.
#[cfg(test)]
pub async fn write_frag_delta_pack(
    store: &Storage,
    base_path: &Path,
    sorted_actions: &[pb::FragmentDeltaAction],
    frag_count_delta: i64,
    leaf_entries: usize,
    cache: Option<&SstCache>,
) -> Result<pb::FragmentDeltaPackRef> {
    prepare_frag_delta_pack(sorted_actions, frag_count_delta, leaf_entries)?
        .put(store, base_path, cache)
        .await
}

fn finalize_idx_pack(
    mut buf: Vec<u8>,
    dir_entries: Vec<pb::IndexLeafEntry>,
    num_entries: u64,
    pages: Vec<(u64, u32, Arc<RecordBatch>)>,
) -> Result<PreparedIdxPack> {
    let pb_dir = pb::IndexLeafDirectory {
        entries: dir_entries.clone(),
    };
    let dir_compressed = zstd_compress_single_frame(&pb_dir.encode_to_vec())?;
    let dir_off = buf.len() as u64;
    let dir_len = u32::try_from(dir_compressed.len())
        .map_err(|_| Error::internal("IndexLeafDirectory exceeds u32::MAX bytes".to_string()))?;
    buf.extend_from_slice(&dir_compressed);

    let leaf_count = u32::try_from(dir_entries.len())
        .map_err(|_| Error::internal("index leaf_count exceeds u32::MAX".to_string()))?;
    // Index packs forbid LayoutDictionary and Roaring filter.
    write_trailer(&mut buf, 0, 0, dir_off, dir_len, 0, 0, leaf_count);
    let footer_size_bytes = dir_len
        .checked_add(SST_TRAILER_LEN as u32)
        .ok_or_else(|| Error::internal("footer_size_bytes overflow".to_string()))?;

    let relative_path = format!("{META_SST_DIR}/{}.sst", Uuid::new_v4());
    let file_size_bytes = buf.len() as u64;
    let pack_ref = pb::IndexPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path,
            base_id: None,
            file_size_bytes,
        }),
        min_key: dir_entries.first().unwrap().min_key.clone(),
        max_key: dir_entries.last().unwrap().max_key.clone(),
        num_entries,
        footer_size_bytes,
    };
    Ok(PreparedIdxPack {
        bytes: buf,
        pack_ref,
        cached_meta: Arc::new(CachedIndexMeta {
            entries: dir_entries,
        }),
        pages,
    })
}

/// Prepare one or more L2 `index_base` packs from sorted `(index_key, index_metadata_pb)` pairs.
pub fn prepare_idx_base_packs(
    sorted_entries: &[(Vec<u8>, Vec<u8>)],
    leaf_entries: usize,
    sst_leaves: usize,
) -> Result<Vec<PreparedIdxPack>> {
    if sorted_entries.is_empty() {
        return Ok(Vec::new());
    }
    let leaf_cap = leaf_entries.max(1);
    let pack_cap = leaf_cap.saturating_mul(sst_leaves.max(1)).max(1);
    let mut packs = Vec::new();
    for pack_entries in sorted_entries.chunks(pack_cap) {
        let mut buf = Vec::new();
        let mut dir_entries = Vec::new();
        for leaf in pack_entries.chunks(leaf_cap) {
            let offset = buf.len() as u64;
            let ipc = encode_idx_base_leaf_ipc(leaf)?;
            let length = u32::try_from(ipc.len())
                .map_err(|_| Error::internal("index_base leaf exceeds u32::MAX".to_string()))?;
            buf.extend_from_slice(&ipc);
            dir_entries.push(pb::IndexLeafEntry {
                offset,
                length,
                min_key: leaf.first().unwrap().0.clone(),
                max_key: leaf.last().unwrap().0.clone(),
            });
        }
        packs.push(finalize_idx_pack(
            buf,
            dir_entries,
            pack_entries.len() as u64,
            Vec::new(),
        )?);
    }
    Ok(packs)
}

/// Write one or more L2 `index_base` packs to object storage.
pub async fn write_idx_base_packs(
    store: &Storage,
    base_path: &Path,
    sorted_entries: &[(Vec<u8>, Vec<u8>)],
    leaf_entries: usize,
    sst_leaves: usize,
    cache: Option<&SstCache>,
) -> Result<Vec<pb::IndexPackRef>> {
    let prepared = prepare_idx_base_packs(sorted_entries, leaf_entries, sst_leaves)?;
    let mut out = Vec::with_capacity(prepared.len());
    for p in prepared {
        out.push(p.put(store, base_path, cache).await?);
    }
    Ok(out)
}

/// Prepare one `index_delta` pack from sorted [`pb::IndexDeltaAction`]s.
pub fn prepare_idx_delta_pack(
    sorted_actions: &[pb::IndexDeltaAction],
    leaf_entries: usize,
) -> Result<PreparedIdxPack> {
    if sorted_actions.is_empty() {
        return Err(Error::invalid_input("Cannot write empty index_delta pack"));
    }
    let leaf_cap = leaf_entries.max(1);
    let mut buf = Vec::new();
    let mut dir_entries = Vec::new();
    let mut pages: Vec<(u64, u32, Arc<RecordBatch>)> = Vec::new();
    let mut cache_pages_bytes = 0usize;
    let mut keep_pages = true;
    for leaf in sorted_actions.chunks(leaf_cap) {
        let offset = buf.len() as u64;
        let (ipc, batch) = encode_idx_delta_leaf_ipc_with_batch(leaf)?;
        let length = u32::try_from(ipc.len())
            .map_err(|_| Error::internal("index_delta leaf exceeds u32::MAX".to_string()))?;
        buf.extend_from_slice(&ipc);
        if keep_pages {
            let mem = batch.get_array_memory_size().max(64);
            cache_pages_bytes = cache_pages_bytes.saturating_add(mem);
            if cache_pages_bytes <= MAX_WRITE_CACHE_PAGE_BYTES {
                pages.push((offset, length, Arc::new(batch)));
            } else {
                pages.clear();
                keep_pages = false;
            }
        }
        dir_entries.push(pb::IndexLeafEntry {
            offset,
            length,
            min_key: leaf.first().unwrap().index_key.clone(),
            max_key: leaf.last().unwrap().index_key.clone(),
        });
    }
    finalize_idx_pack(buf, dir_entries, sorted_actions.len() as u64, pages)
}

/// Tracks leaf/pack split boundaries for initial writes and coalesce preflights.
pub struct FragPackSplitTracker {
    leaf_entries: usize,
    sst_leaves: usize,
    max_leaf_decoded_bytes: usize,
    cur_leaf_entries: usize,
    cur_leaf_bytes: usize,
    cur_pack_leaves: usize,
    completed_packs: usize,
}

fn frag_leaf_decoded_limit(decoded_budget: usize) -> usize {
    const MAX_LEAF_DECODED_BYTES: usize = 4 * 1024 * 1024;
    (decoded_budget / 8).clamp(1, MAX_LEAF_DECODED_BYTES)
}

impl FragPackSplitTracker {
    pub fn new(leaf_entries: usize, sst_leaves: usize, decoded_budget: usize) -> Self {
        Self {
            leaf_entries: leaf_entries.max(1),
            sst_leaves: sst_leaves.max(1),
            max_leaf_decoded_bytes: frag_leaf_decoded_limit(decoded_budget),
            cur_leaf_entries: 0,
            cur_leaf_bytes: 0,
            cur_pack_leaves: 0,
            completed_packs: 0,
        }
    }

    pub fn push_fragment(&mut self, frag: &Fragment) {
        self.push_bytes(frag.deep_size_of());
    }

    fn push_action(&mut self, action: &pb::FragmentDeltaAction) {
        let files = match &action.action {
            Some(pb::fragment_delta_action::Action::UpsertFragment(f)) => {
                std::mem::size_of_val(f.files.as_slice())
            }
            Some(pb::fragment_delta_action::Action::PatchDataFiles(patch)) => {
                std::mem::size_of_val(patch.files.as_slice())
            }
            _ => 0,
        };
        self.push_bytes(std::mem::size_of_val(action) + action.encoded_len() + files);
    }

    fn push_bytes(&mut self, sz: usize) {
        if self.cur_leaf_entries > 0
            && (self.cur_leaf_entries >= self.leaf_entries
                || self.cur_leaf_bytes.saturating_add(sz) > self.max_leaf_decoded_bytes)
        {
            self.finish_leaf();
        }
        self.cur_leaf_entries += 1;
        self.cur_leaf_bytes = self.cur_leaf_bytes.saturating_add(sz);
    }

    fn finish_leaf(&mut self) {
        if self.cur_leaf_entries == 0 {
            return;
        }
        self.cur_leaf_entries = 0;
        self.cur_leaf_bytes = 0;
        self.cur_pack_leaves += 1;
        if self.cur_pack_leaves >= self.sst_leaves {
            self.completed_packs += 1;
            self.cur_pack_leaves = 0;
        }
    }

    pub fn total_packs(&self) -> usize {
        let pending_leaf = usize::from(self.cur_leaf_entries > 0);
        let pending_pack = usize::from(self.cur_pack_leaves + pending_leaf > 0);
        self.completed_packs + pending_pack
    }
}

/// Streaming L2 `fragment_base` pack writer that encodes one leaf at a time under a
/// live decoded-byte budget and writes immutable packs to object storage.
pub struct StreamingFragBasePackWriter<'a> {
    store: &'a Storage,
    base_path: &'a Path,
    leaf_entries: usize,
    sst_leaves: usize,
    max_leaf_decoded_bytes: usize,
    cache: Option<&'a SstCache>,
    staged_paths: Option<&'a mut Vec<String>>,
    cur_leaf: Vec<Fragment>,
    cur_leaf_charged: usize,
    cur_dict: LayoutDictBuilder,
    cur_buf: Vec<u8>,
    cur_leaves: Vec<pb::FragmentLeafPointer>,
    cur_pack_entries: u64,
    cur_pack_visible: u64,
    cur_pack_min_id: Option<u64>,
    cur_pack_max_id: u64,
    emitted: Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>,
}

impl<'a> StreamingFragBasePackWriter<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        store: &'a Storage,
        base_path: &'a Path,
        leaf_entries: usize,
        sst_leaves: usize,
        decoded_budget: usize,
        cache: Option<&'a SstCache>,
        staged_paths: Option<&'a mut Vec<String>>,
    ) -> Self {
        Self {
            store,
            base_path,
            leaf_entries: leaf_entries.max(1),
            sst_leaves: sst_leaves.max(1),
            max_leaf_decoded_bytes: frag_leaf_decoded_limit(decoded_budget),
            cache,
            staged_paths,
            cur_leaf: Vec::new(),
            cur_leaf_charged: 0,
            cur_dict: LayoutDictBuilder::new(),
            cur_buf: Vec::new(),
            cur_leaves: Vec::new(),
            cur_pack_entries: 0,
            cur_pack_visible: 0,
            cur_pack_min_id: None,
            cur_pack_max_id: 0,
            emitted: Vec::new(),
        }
    }

    pub async fn push(
        &mut self,
        frag: Fragment,
        charged_bytes: usize,
        budget: &PrefixBudget,
    ) -> Result<()> {
        if !self.cur_leaf.is_empty()
            && (self.cur_leaf.len() >= self.leaf_entries
                || self.cur_leaf_charged.saturating_add(charged_bytes)
                    > self.max_leaf_decoded_bytes)
        {
            self.flush_leaf(budget).await?;
        }
        self.cur_leaf.push(frag);
        self.cur_leaf_charged = self.cur_leaf_charged.saturating_add(charged_bytes);
        if self.cur_leaf.len() >= self.leaf_entries {
            self.flush_leaf(budget).await?;
        }
        Ok(())
    }

    async fn flush_leaf(&mut self, budget: &PrefixBudget) -> Result<()> {
        if self.cur_leaf.is_empty() {
            return Ok(());
        }
        let offset = self.cur_buf.len() as u64;
        let (ipc, leaf_visible) = encode_frag_base_leaf_ipc(&self.cur_leaf, &mut self.cur_dict)?;
        let length = u32::try_from(ipc.len()).map_err(|_| {
            Error::internal("fragment_base Arrow IPC leaf exceeds u32::MAX bytes".to_string())
        })?;
        let min_id = self.cur_leaf.first().unwrap().id;
        let max_id = self.cur_leaf.last().unwrap().id;
        let count = self.cur_leaf.len() as u64;

        self.cur_buf.extend_from_slice(&ipc);
        self.cur_pack_entries += count;
        self.cur_pack_visible = self
            .cur_pack_visible
            .checked_add(leaf_visible)
            .ok_or_else(|| Error::internal("pack visible_rows overflow".to_string()))?;
        if self.cur_pack_min_id.is_none() {
            self.cur_pack_min_id = Some(min_id);
        }
        self.cur_pack_max_id = max_id;
        self.cur_leaves.push(pb::FragmentLeafPointer {
            pack_index: 0,
            offset,
            length,
            min_fragment_id: min_id,
            max_fragment_id: max_id,
            leaf_visible_rows: leaf_visible,
        });

        self.cur_leaf.clear();
        let release = std::mem::take(&mut self.cur_leaf_charged);
        budget.release(release);

        if self.cur_leaves.len() >= self.sst_leaves {
            self.flush_pack().await?;
        }
        Ok(())
    }

    async fn flush_pack(&mut self) -> Result<()> {
        if self.cur_leaves.is_empty() {
            return Ok(());
        }
        let dict_builder = std::mem::take(&mut self.cur_dict);
        let (dict_off, dict_len, resolved_dict) = if dict_builder.is_empty() {
            (0u64, 0u32, Arc::new(LayoutDictResolver::default()))
        } else {
            let pb_dict = dict_builder.build();
            let resolved = Arc::new(LayoutDictResolver::from_proto(&pb_dict));
            let compressed = zstd_compress_single_frame(&pb_dict.encode_to_vec())?;
            let off = self.cur_buf.len() as u64;
            let len = u32::try_from(compressed.len()).map_err(|_| {
                Error::internal("LayoutDictionary exceeds u32::MAX bytes".to_string())
            })?;
            self.cur_buf.extend_from_slice(&compressed);
            (off, len, resolved)
        };
        let leaf_count = u32::try_from(self.cur_leaves.len()).map_err(|_| {
            Error::internal("fragment_base leaf_count exceeds u32::MAX".to_string())
        })?;
        write_trailer(
            &mut self.cur_buf,
            dict_off,
            dict_len,
            0,
            0,
            0,
            0,
            leaf_count,
        );
        let footer_size_bytes = dict_len
            .checked_add(SST_TRAILER_LEN as u32)
            .ok_or_else(|| Error::internal("footer_size_bytes overflow".to_string()))?;
        let relative_path = format!("{META_SST_DIR}/{}.sst", Uuid::new_v4());
        let file_size_bytes = self.cur_buf.len() as u64;
        let full_path = join_relative_path(self.base_path, &relative_path)?;
        self.store.put(&full_path, &self.cur_buf).await?;
        if let Some(cache) = self.cache {
            let key = cache.scope_key(self.store, &full_path);
            cache.insert_pack_dict(key, resolved_dict);
        }
        if let Some(staged) = self.staged_paths.as_deref_mut() {
            staged.push(relative_path.clone());
        }
        let pack_ref = pb::FragmentBasePackRef {
            object: Some(pb::RelativeObjectRef {
                relative_path,
                base_id: None,
                file_size_bytes,
            }),
            min_fragment_id: self.cur_pack_min_id.unwrap_or(0),
            max_fragment_id: self.cur_pack_max_id,
            num_entries: self.cur_pack_entries,
            visible_rows: self.cur_pack_visible,
            footer_size_bytes,
        };
        let leaves = std::mem::take(&mut self.cur_leaves);
        self.cur_buf.clear();
        self.cur_pack_entries = 0;
        self.cur_pack_visible = 0;
        self.cur_pack_min_id = None;
        self.cur_pack_max_id = 0;
        self.emitted.push((pack_ref, leaves));
        Ok(())
    }

    pub async fn finish(
        mut self,
        budget: &PrefixBudget,
    ) -> Result<Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>> {
        self.flush_leaf(budget).await?;
        self.flush_pack().await?;
        Ok(self.emitted)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema as LanceSchema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Storage;

    use super::*;
    use crate::format::{DataStorageFormat, Manifest};
    use crate::io::manifest_lsm::arrow_leaf::PrefixBudget;
    use crate::io::manifest_lsm::codec::{make_remove_frag_action, make_upsert_frag_action};
    use crate::io::manifest_lsm::is_maintenance_required_error;
    use crate::io::manifest_lsm::sst::test_util::sample_fragment;
    use crate::io::manifest_lsm::sst::{fetch_frag_delta_meta_cached, lookup_frag_base_pack_ids};
    use crate::io::manifest_lsm::store::LsmManifestReader;

    fn minimal_flat_manifest(frags: Vec<Fragment>) -> Manifest {
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
        .unwrap();
        let mut m = Manifest::new(
            schema,
            Arc::new(frags),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        m.version = 1;
        m
    }

    #[tokio::test]
    async fn prefix_decode_budget_spans_parallel_leaves_and_successive_ssts() -> Result<()> {
        let (store, base) = Storage::from_uri("memory://").await?;
        let reader = LsmManifestReader::new(store.clone(), base.clone());
        let manifest = minimal_flat_manifest(vec![sample_fragment(0, 10, None)]);
        let actions = [
            make_remove_frag_action(&sample_fragment(1, 10, None))?,
            make_remove_frag_action(&sample_fragment(2, 10, None))?,
        ];
        let first = write_frag_delta_pack(&store, &base, &actions, -2, 1, None).await?;
        let second = write_frag_delta_pack(&store, &base, &actions, -2, 1, None).await?;
        let retained: usize = actions
            .iter()
            .map(|action| std::mem::size_of_val(action) + prost::Message::encoded_len(action))
            .sum();
        let tight = PrefixBudget::tracked(2 * retained - 1, false);
        reader
            .read_all_frag_delta_sst_with_budget(&manifest, None, &first, true, Some(&tight))
            .await?;
        let err = reader
            .read_all_frag_delta_sst_with_budget(&manifest, None, &second, true, Some(&tight))
            .await
            .unwrap_err();
        assert!(is_maintenance_required_error(&err), "{err}");
        assert_eq!(
            reader
                .read_all_frag_delta_sst(&manifest, None, &second, true)
                .await?,
            actions
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_delta_sst_write_through_and_footer_1rtt() -> Result<()> {
        let (store, base) = Storage::from_uri("memory://delta-sst-prewarm").await?;
        let cache = Arc::new(SstCache::default());

        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut actions = Vec::new();
        for id in 0u64..16 {
            let mut frag = sample_fragment(id, 100, None);
            for k in 0..80 {
                let mut s = String::with_capacity(140);
                for _ in 0..10 {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    s.push_str(&format!("{state:016x}"));
                }
                frag.metadata.insert(format!("k{k:03}_{id}"), s);
            }
            actions.push(make_upsert_frag_action(None, &frag)?);
        }
        let pack_ref =
            write_frag_delta_pack(&store, &base, &actions, 16, 16, Some(cache.as_ref())).await?;
        let obj = pack_ref.object.as_ref().unwrap();
        assert!(obj.file_size_bytes > 64 * 1024);
        let full_path = join_relative_path(&base, &obj.relative_path)?;

        // Write-through cached footer metadata takes 0 GETs.
        let _ = store.io_stats_incremental();
        let meta =
            fetch_frag_delta_meta_cached(&store, &full_path, &pack_ref, true, Some(cache.as_ref()))
                .await?;
        assert_eq!(meta.entries.len(), 1);
        assert_eq!(store.io_stats_incremental().read_iops, 0);

        // Cold 1-RTT footer suffix fetch reads exact footer_size_bytes in 1 GET.
        let cold_cache = Arc::new(SstCache::default());
        let _ = store.io_stats_incremental();
        let cold_meta = fetch_frag_delta_meta_cached(
            &store,
            &full_path,
            &pack_ref,
            true,
            Some(cold_cache.as_ref()),
        )
        .await?;
        let cold = store.io_stats_incremental();
        assert_eq!(cold_meta.entries.len(), 1);
        assert_eq!(cold.read_iops, 1);
        assert_eq!(cold.read_bytes, u64::from(pack_ref.footer_size_bytes));
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_sst_write_through_and_partial_cache_hits() -> Result<()> {
        let (store, base) = Storage::from_uri("memory://sst-write-through").await?;
        let cache = Arc::new(SstCache::default());

        let frags: Vec<Fragment> = (0..16u64)
            .map(|id| sample_fragment(id, 100, None))
            .collect();
        let (packs, leaves) =
            write_frag_base_packs(&store, &base, &frags, 8, 16, 0, Some(cache.as_ref())).await?;
        let pack = &packs[0];
        let pack_obj = pack.object.as_ref().unwrap();
        let pack_path = join_relative_path(&base, &pack_obj.relative_path)?;
        let leaf_refs: Vec<&pb::FragmentLeafPointer> = leaves.iter().collect();

        // Warm pack dict + leaf 0 via lookup_frag_base_pack_ids -> only 1 leaf range GET.
        cache.reset_stats();
        let _ = store.io_stats_incremental();
        let reqs: Vec<(&pb::FragmentLeafPointer, Vec<u64>)> = vec![(&leaves[0], vec![0])];
        let found = lookup_frag_base_pack_ids(
            &store,
            &pack_path,
            pack,
            leaf_refs.len(),
            &reqs,
            Some(cache.as_ref()),
        )
        .await?;
        assert_eq!(found.len(), 1);
        let io1 = store.io_stats_incremental();
        assert_eq!(io1.read_iops, 1, "write-through dict means only 1 leaf GET");
        assert_eq!(io1.read_bytes, u64::from(leaves[0].length));

        // Repeat same lookup -> 0 GETs, 0 IPC decodes.
        cache.reset_stats();
        let _ = store.io_stats_incremental();
        let found2 = lookup_frag_base_pack_ids(
            &store,
            &pack_path,
            pack,
            leaf_refs.len(),
            &reqs,
            Some(cache.as_ref()),
        )
        .await?;
        assert_eq!(found2.len(), 1);
        assert_eq!(store.io_stats_incremental().read_iops, 0);
        assert_eq!(cache.diagnostics().snapshot().ipc_decodes, 0);

        // Cold lookup on small pack fetches the whole pack in 1 GET (dict + leaf together).
        let cold_cache = Arc::new(SstCache::default());
        let _ = store.io_stats_incremental();
        let _ = lookup_frag_base_pack_ids(
            &store,
            &pack_path,
            pack,
            leaf_refs.len(),
            &reqs,
            Some(cold_cache.as_ref()),
        )
        .await?;
        let io_cold = store.io_stats_incremental();
        assert_eq!(io_cold.read_iops, 1);
        assert_eq!(io_cold.read_bytes, pack_obj.file_size_bytes);
        Ok(())
    }
}
