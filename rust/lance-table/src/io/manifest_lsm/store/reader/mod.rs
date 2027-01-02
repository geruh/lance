// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Spec-compliant Manifest LSM reader: 1-RTT footer reads, leaf-free `live_fragment_ids`,
//! conservative `RowIdBounds` candidate lookup, O(log N) visible-row offset routing,
//! pack-streamed scans, prefix-pruned index lookups, and GC reachability tracing.

mod lookup;
mod resolve;

use std::collections::HashMap;
use std::sync::Arc;

use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::format::manifest_lsm::{
    LsmSuperblockLocation, stamp_action_base_id, validate_fragment_l0_tail, validate_index_l0_tail,
    validate_superblock,
};
use crate::format::{Fragment, Manifest, pb};

use super::super::arrow_leaf::{
    LeafSchemaKind, PrefixBudget, batch_decoded_bytes, materialize_frag_base_batch,
    materialize_frag_delta_batch, materialize_idx_base_batch, materialize_idx_delta_batch,
};
use super::super::codec::{LayoutDictResolver, decode_roaring_bitmap_strict};
use super::super::sst::{
    SstCache, SstPackRole, SstReadCaches, fetch_frag_base_pack_dict_cached,
    fetch_frag_delta_meta_cached, fetch_idx_meta_cached, fetch_leaf_batch_cached,
    read_whole_frag_base_pack, read_whole_frag_delta_pack, read_whole_idx_pack,
};
use super::objects::{
    LoadedSuperblock, ResolvedMetaObject, inherit_fragment_base_id, read_superblock_bytes,
    resolve_nested_ref, resolve_object_store_and_path,
};

#[derive(Clone)]
struct SnapshotSuperblockMemo {
    backend: lance_io::storage::BackendIdentity,
    base: Path,
    manifest_version: u64,
    external_sb_path: Option<String>,
    superblock: Arc<tokio::sync::OnceCell<Arc<LoadedSuperblock>>>,
}

/// Reader for Manifest LSM snapshots bound to a primary [`Storage`], base path,
/// optional registered clone base stores, and bounded [`SstCache`].
#[derive(Clone)]
pub struct LsmManifestReader {
    primary_store: Arc<Storage>,
    primary_base: Path,
    base_stores: HashMap<u32, (Arc<Storage>, Path)>,
    cache: Arc<SstCache>,
    snapshot_sb: Option<SnapshotSuperblockMemo>,
    snapshot_cache: Option<Arc<SstCache>>,
}

impl LsmManifestReader {
    pub fn new(primary_store: Arc<Storage>, primary_base: Path) -> Self {
        Self {
            primary_store,
            primary_base,
            base_stores: HashMap::new(),
            cache: Arc::new(SstCache::default()),
            snapshot_sb: None,
            snapshot_cache: None,
        }
    }

    pub fn with_cache(
        primary_store: Arc<Storage>,
        primary_base: Path,
        cache: Arc<SstCache>,
    ) -> Self {
        Self {
            primary_store,
            primary_base,
            base_stores: HashMap::new(),
            cache,
            snapshot_sb: None,
            snapshot_cache: None,
        }
    }

    /// Attach a snapshot-scoped single-flight superblock cell and immutable `_meta`
    /// read cache scoped to `(backend, base, manifest_version, external_sb_path)` so
    /// one opened snapshot never reads the same `.sb` or `.sst` range twice, even when
    /// the session-level [`SstCache`] is cold or 0-capacity, and two roots sharing a
    /// version and relative path never collide.
    #[doc(hidden)]
    pub fn with_snapshot_cache(
        mut self,
        backend: lance_io::storage::BackendIdentity,
        base: Path,
        manifest_version: u64,
        external_sb_path: Option<String>,
        superblock: Arc<tokio::sync::OnceCell<Arc<LoadedSuperblock>>>,
        read_cache: Arc<SstCache>,
    ) -> Self {
        self.snapshot_sb = Some(SnapshotSuperblockMemo {
            backend,
            base,
            manifest_version,
            external_sb_path,
            superblock,
        });
        self.snapshot_cache = Some(read_cache);
        self
    }

    fn read_caches(&self) -> SstReadCaches<'_> {
        SstReadCaches::new(Some(self.cache.as_ref()), self.snapshot_cache.as_deref())
    }

    fn with_op_local_cache(&self, local: Arc<SstCache>) -> Self {
        let mut cloned = self.clone();
        if cloned.snapshot_cache.is_none() {
            cloned.snapshot_cache = Some(local);
        }
        cloned
    }

    pub fn register_base_store(&mut self, base_id: u32, store: Arc<Storage>, root: Path) {
        self.base_stores.insert(base_id, (store, root));
    }

    pub fn cache(&self) -> &Arc<SstCache> {
        &self.cache
    }

    /// Return the table schema (always stored inline on `Manifest.fields` per spec).
    pub async fn load_schema(&self, manifest: &Manifest) -> Result<Schema> {
        Ok(manifest.schema.clone())
    }

    fn resolve_meta_store_and_path(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        obj: &pb::RelativeObjectRef,
    ) -> Result<(ResolvedMetaObject, Arc<Storage>, Path)> {
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        Ok((resolved, store, path))
    }

    /// Load and validate the snapshot's [`pb::LsmSuperblock`] (inline or external `_meta/sb/<id>.sb`).
    pub async fn load_superblock(&self, manifest: &Manifest) -> Result<LoadedSuperblock> {
        let lsm = manifest.manifest_lsm.as_ref().ok_or_else(|| {
            Error::invalid_input("load_superblock called on a non-LSM manifest".to_string())
        })?;
        let external_path = match &lsm.superblock {
            LsmSuperblockLocation::External(obj_ref) => Some(obj_ref.relative_path.as_str()),
            LsmSuperblockLocation::Inline(_) => None,
        };
        if let Some(memo) = &self.snapshot_sb
            && memo.backend.ptr_eq(&self.primary_store.backend_identity())
            && memo.base == self.primary_base
            && memo.manifest_version == manifest.version
            && memo.external_sb_path.as_deref() == external_path
        {
            let loaded = memo
                .superblock
                .get_or_try_init(|| async {
                    let loaded = self.load_superblock_uncached_snapshot(manifest).await?;
                    Ok::<_, Error>(Arc::new(loaded))
                })
                .await?;
            return Ok((**loaded).clone());
        }
        self.load_superblock_uncached_snapshot(manifest).await
    }

    async fn load_superblock_uncached_snapshot(
        &self,
        manifest: &Manifest,
    ) -> Result<LoadedSuperblock> {
        let lsm = manifest.manifest_lsm.as_ref().ok_or_else(|| {
            Error::invalid_input("load_superblock called on a non-LSM manifest".to_string())
        })?;
        lsm.validate(
            manifest.version,
            manifest.max_fragment_id,
            Some(manifest.next_row_id),
        )?;

        let (sb, effective_base_id) = match &lsm.superblock {
            LsmSuperblockLocation::Inline(sb) => ((**sb).clone(), None),
            LsmSuperblockLocation::External(obj_ref) => {
                let (resolved, store, full_path) =
                    self.resolve_meta_store_and_path(manifest, None, obj_ref)?;
                let cached = if let Some(snap) = &self.snapshot_cache {
                    let skey = snap.scope_key(&store, &full_path);
                    snap.get_superblock(&skey)
                } else {
                    None
                };
                let sb = if let Some(hit) = cached {
                    (*hit).clone()
                } else {
                    let lock = self.read_caches().pack_load_lock(&store, &full_path);
                    let _guard = match &lock {
                        Some(l) => Some(l.lock().await),
                        None => None,
                    };
                    let snap_hit = self.snapshot_cache.as_ref().and_then(|snap| {
                        let skey = snap.scope_key(&store, &full_path);
                        snap.get_superblock(&skey)
                    });
                    if let Some(hit) = snap_hit {
                        (*hit).clone()
                    } else {
                        let key = self.cache.scope_key(&store, &full_path);
                        if let Some(hit) = self.cache.get_superblock(&key) {
                            if let Some(snap) = &self.snapshot_cache {
                                let skey = snap.scope_key(&store, &full_path);
                                snap.insert_superblock(skey, Arc::clone(&hit));
                            }
                            (*hit).clone()
                        } else {
                            let decoded =
                                read_superblock_bytes(&store, &full_path, resolved.file_size_bytes)
                                    .await?;
                            let arc = Arc::new(decoded.clone());
                            self.cache.insert_superblock(key, Arc::clone(&arc));
                            if let Some(snap) = &self.snapshot_cache {
                                let skey = snap.scope_key(&store, &full_path);
                                snap.insert_superblock(skey, arc);
                            }
                            decoded
                        }
                    }
                };
                validate_superblock(
                    &sb,
                    manifest.version,
                    manifest.max_fragment_id,
                    Some(manifest.next_row_id),
                )?;
                (sb, resolved.effective_base_id)
            }
        };

        let frag_mat_seq = sb.fragment_root.as_ref().map_or(0, |r| r.materialized_seq);
        let idx_mat_seq = sb.index_root.as_ref().map_or(0, |r| r.materialized_seq);
        validate_fragment_l0_tail(
            &lsm.fragment_l0_tail,
            manifest.version,
            Some(frag_mat_seq),
            manifest.max_fragment_id,
            Some(manifest.next_row_id),
        )?;
        validate_index_l0_tail(&lsm.index_l0_tail, manifest.version, Some(idx_mat_seq))?;

        Ok(LoadedSuperblock {
            superblock: sb,
            effective_base_id,
        })
    }

    /// Resolve the exact live fragment ID bitmap (`RoaringBitmap`) **without reading any
    /// fragment leaves**, using `FragmentDomainRoot.live_fragment_ids` (or `inline_fragments`)
    /// plus `fragment_l0_tail` (inline actions or 1-RTT spilled L0 footers).
    pub async fn resolve_live_fragment_ids(&self, manifest: &Manifest) -> Result<RoaringBitmap> {
        let Some(lsm) = &manifest.manifest_lsm else {
            let mut bm = RoaringBitmap::new();
            for frag in manifest.fragments.iter() {
                if let Ok(id) = u32::try_from(frag.id) {
                    bm.insert(id);
                }
            }
            return Ok(bm);
        };

        let loaded = self.load_superblock(manifest).await?;
        let frag_root = loaded
            .superblock
            .fragment_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let mut live = if !frag_root.l2_packs.is_empty() || !frag_root.l1_runs.is_empty() {
            decode_roaring_bitmap_strict(
                &frag_root.live_fragment_ids,
                "fragment_root.live_fragment_ids",
            )?
        } else {
            let mut bm = RoaringBitmap::new();
            for frag in &frag_root.inline_fragments {
                let id = u32::try_from(frag.id).map_err(|_| {
                    Error::corrupt_file_named("manifest_lsm", "inline fragment ID exceeds u32::MAX")
                })?;
                bm.insert(id);
            }
            bm
        };

        // Apply fragment_l0_tail from oldest to newest without reading any fragment leaves.
        for entry in &lsm.fragment_l0_tail {
            match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    for action in &delta.actions {
                        let id = u32::try_from(action.fragment_id).map_err(|_| {
                            Error::corrupt_file_named(
                                "manifest_lsm",
                                "L0 fragment_id exceeds u32::MAX",
                            )
                        })?;
                        match &action.action {
                            Some(pb::fragment_delta_action::Action::UpsertFragment(_)) => {
                                live.insert(id);
                            }
                            Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
                                live.remove(id);
                            }
                            Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_)) => {}
                            None => {
                                return Err(Error::corrupt_file_named(
                                    "manifest_lsm",
                                    "L0 FragmentDeltaAction missing oneof arm",
                                ));
                            }
                        }
                    }
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Spilled L0 pack missing object")
                    })?;
                    let (_, store, path) = self.resolve_meta_store_and_path(manifest, None, obj)?;
                    let meta = fetch_frag_delta_meta_cached(
                        &store,
                        &path,
                        pack,
                        true,
                        Some(manifest.next_row_id),
                        self.read_caches(),
                    )
                    .await?;
                    let filter = meta.frag_filter.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named(
                            "manifest_lsm",
                            "Spilled L0 fragment pack missing required Roaring filter",
                        )
                    })?;
                    live |= filter;
                    live -= &meta.removed_fragment_ids;
                }
                None => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "FragmentL0Entry missing payload",
                    ));
                }
            }
        }

        if live.len() != lsm.total_fragments {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Resolved live fragment count ({}) != ManifestLsmMetadata.total_fragments ({})",
                    live.len(),
                    lsm.total_fragments
                ),
            ));
        }
        if let Some(max_id) = live.max() {
            match manifest.max_fragment_id {
                Some(high) if max_id <= high => {}
                _ => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "Resolved live fragment ID {max_id} exceeds Manifest.max_fragment_id ({:?})",
                            manifest.max_fragment_id
                        ),
                    ));
                }
            }
        }
        Ok(live)
    }

    /// Read all fragments from one L2 `fragment_base` pack with nested `base_id` inheritance.
    pub async fn read_all_frag_base_pack(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentBasePackRef,
        pack_leaves: &[&pb::FragmentLeafPointer],
    ) -> Result<Vec<Fragment>> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentBasePackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let mut frags =
            read_whole_frag_base_pack(&store, &path, pack, pack_leaves, self.read_caches()).await?;
        for frag in &mut frags {
            inherit_fragment_base_id(frag, resolved.effective_base_id);
        }
        Ok(frags)
    }

    /// Read all delta actions from one `fragment_delta` pack with nested `base_id` inheritance.
    pub async fn read_all_frag_delta_sst(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentDeltaPackRef,
        require_filter: bool,
    ) -> Result<Vec<pb::FragmentDeltaAction>> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentDeltaPackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let mut actions = read_whole_frag_delta_pack(
            &store,
            &path,
            pack,
            require_filter,
            Some(manifest.next_row_id),
            self.read_caches(),
        )
        .await?;
        for act in &mut actions {
            stamp_action_base_id(act, resolved.effective_base_id);
        }
        Ok(actions)
    }

    /// Read each `(FragmentDeltaLeafEntry, Vec<FragmentDeltaAction>)` of a `fragment_delta` pack
    /// so integration tests can independently audit per-leaf `RowIdBounds` against decoded actions.
    #[doc(hidden)]
    pub async fn inspect_frag_delta_pack_leaves(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentDeltaPackRef,
        require_filter: bool,
    ) -> Result<Vec<(pb::FragmentDeltaLeafEntry, Vec<pb::FragmentDeltaAction>)>> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentDeltaPackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let meta = fetch_frag_delta_meta_cached(
            &store,
            &path,
            pack,
            require_filter,
            Some(manifest.next_row_id),
            self.read_caches(),
        )
        .await?;
        let mut out = Vec::with_capacity(meta.entries.len());
        for entry in &meta.entries {
            let batch = fetch_leaf_batch_cached(
                &store,
                &path,
                entry.offset,
                entry.length,
                Some(resolved.file_size_bytes),
                LeafSchemaKind::FragmentDelta,
                self.read_caches(),
            )
            .await?;
            let mut actions =
                materialize_frag_delta_batch(&batch, &meta.layout_dict, meta.has_dictionary)?;
            for act in &mut actions {
                stamp_action_base_id(act, resolved.effective_base_id);
            }
            out.push((*entry, actions));
        }
        Ok(out)
    }

    /// Read all delta actions from one `index_delta` pack.
    pub async fn read_all_idx_delta_sst(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::IndexPackRef,
    ) -> Result<Vec<(Option<u32>, pb::IndexDeltaAction)>> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "IndexPackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let rows = read_whole_idx_pack(
            &store,
            &path,
            pack,
            SstPackRole::IndexDelta,
            self.read_caches(),
            |batch| {
                Ok(materialize_idx_delta_batch(batch)?
                    .into_iter()
                    .map(|a| (a.index_key.clone(), a))
                    .collect())
            },
        )
        .await?;
        Ok(rows
            .into_iter()
            .map(|(_, a)| (resolved.effective_base_id, a))
            .collect())
    }

    /// Read all delta actions from one `fragment_delta` pack with nested `base_id` inheritance,
    /// charging decoded bytes against an optional compaction [`PrefixBudget`].
    pub async fn read_all_frag_delta_sst_with_budget(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentDeltaPackRef,
        require_filter: bool,
        budget: Option<&PrefixBudget>,
    ) -> Result<Vec<pb::FragmentDeltaAction>> {
        let actions = self
            .read_all_frag_delta_sst(manifest, parent_base_id, pack, require_filter)
            .await?;
        if let Some(budget) = budget {
            use prost::Message;
            for act in &actions {
                budget.charge(std::mem::size_of_val(act) + act.encoded_len())?;
            }
        }
        Ok(actions)
    }

    /// Read all delta actions from one `index_delta` pack, charging decoded bytes against an
    /// optional compaction [`PrefixBudget`].
    pub async fn read_all_idx_delta_sst_with_budget(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::IndexPackRef,
        budget: Option<&PrefixBudget>,
    ) -> Result<Vec<(Option<u32>, pb::IndexDeltaAction)>> {
        let actions = self
            .read_all_idx_delta_sst(manifest, parent_base_id, pack)
            .await?;
        if let Some(budget) = budget {
            use prost::Message;
            for (_, act) in &actions {
                budget.charge(std::mem::size_of_val(act) + act.encoded_len())?;
            }
        }
        Ok(actions)
    }

    /// Open a leaf-by-leaf reader for an L2 `fragment_base` pack (fetches the pack's
    /// `LayoutDictionary` once via 1-RTT footer suffix read or cache).
    pub async fn open_frag_base_pack_leaf_reader(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentBasePackRef,
        expected_leaf_count: usize,
    ) -> Result<(FragBasePackLeafReader, Option<u32>)> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentBasePackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let dict = fetch_frag_base_pack_dict_cached(
            &store,
            &path,
            pack,
            expected_leaf_count,
            self.read_caches(),
        )
        .await?;
        Ok((
            FragBasePackLeafReader {
                store,
                path,
                file_size: Some(resolved.file_size_bytes),
                resolver: dict,
                cache: Arc::clone(&self.cache),
                snapshot_cache: self.snapshot_cache.clone(),
            },
            resolved.effective_base_id,
        ))
    }

    /// Check whether an index key exists in the pre-L0 layers (L2 base + L1 runs) of `idx_root`.
    pub async fn index_key_exists_in_root(
        &self,
        manifest: &Manifest,
        sb_base_id: Option<u32>,
        idx_root: &pb::IndexDomainRoot,
        key: &[u8],
    ) -> Result<bool> {
        let mut present = false;
        if !idx_root.inline_index_metadata.is_empty() {
            for proto in &idx_root.inline_index_metadata {
                let uuid = proto
                    .uuid
                    .as_ref()
                    .and_then(|u| Uuid::from_slice(&u.uuid).ok());
                if let Some(u) = uuid {
                    let k = super::super::codec::index_sort_key(&proto.name, &u);
                    if k.as_slice() == key {
                        present = true;
                        break;
                    }
                }
            }
        } else {
            for pack in &idx_root.l2_packs {
                if pack.min_key.as_slice() <= key && key <= pack.max_key.as_slice() {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "IndexPackRef missing object")
                    })?;
                    let (resolved, store, path) =
                        self.resolve_meta_store_and_path(manifest, sb_base_id, obj)?;
                    let meta = fetch_idx_meta_cached(
                        &store,
                        &path,
                        pack,
                        SstPackRole::IndexBase,
                        self.read_caches(),
                    )
                    .await?;
                    for entry in &meta.entries {
                        if entry.min_key.as_slice() <= key && key <= entry.max_key.as_slice() {
                            let batch = fetch_leaf_batch_cached(
                                &store,
                                &path,
                                entry.offset,
                                entry.length,
                                Some(resolved.file_size_bytes),
                                LeafSchemaKind::IndexBase,
                                self.read_caches(),
                            )
                            .await?;
                            for (k, _) in materialize_idx_base_batch(&batch)? {
                                if k.as_slice() == key {
                                    present = true;
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        }
        for run in &idx_root.l1_runs {
            for part in &run.partitions {
                if part.min_key.as_slice() <= key && key <= part.max_key.as_slice() {
                    let obj = part.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "IndexPackRef missing object")
                    })?;
                    let (resolved, store, path) =
                        self.resolve_meta_store_and_path(manifest, sb_base_id, obj)?;
                    let meta = fetch_idx_meta_cached(
                        &store,
                        &path,
                        part,
                        SstPackRole::IndexDelta,
                        self.read_caches(),
                    )
                    .await?;
                    for entry in &meta.entries {
                        if entry.min_key.as_slice() <= key && key <= entry.max_key.as_slice() {
                            let batch = fetch_leaf_batch_cached(
                                &store,
                                &path,
                                entry.offset,
                                entry.length,
                                Some(resolved.file_size_bytes),
                                LeafSchemaKind::IndexDelta,
                                self.read_caches(),
                            )
                            .await?;
                            for act in materialize_idx_delta_batch(&batch)? {
                                if act.index_key.as_slice() == key {
                                    present = matches!(
                                        act.action,
                                        Some(pb::index_delta_action::Action::UpsertIndexMetadata(
                                            _
                                        ))
                                    );
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(present)
    }
}

/// Leaf-by-leaf reader for an L2 `fragment_base` pack with pre-fetched `LayoutDictionary`.
pub struct FragBasePackLeafReader {
    store: Arc<Storage>,
    path: Path,
    file_size: Option<u64>,
    pub(crate) resolver: Arc<LayoutDictResolver>,
    cache: Arc<SstCache>,
    snapshot_cache: Option<Arc<SstCache>>,
}

impl FragBasePackLeafReader {
    pub fn resolver(&self) -> &Arc<LayoutDictResolver> {
        &self.resolver
    }

    /// Read a raw contiguous compressed byte range from this pack's `.sst` object
    /// without decompressing or decoding any Arrow IPC leaves.
    pub async fn read_raw_range(&self, start: u64, end: u64) -> Result<bytes::Bytes> {
        if start >= end {
            return Ok(bytes::Bytes::new());
        }
        let expected_len = usize::try_from(end - start)
            .map_err(|_| Error::corrupt_file_named("manifest_lsm", "raw leaf range overflow"))?;
        let reader = match self.file_size {
            Some(sz) => self.store.open_with_size_u64(&self.path, sz).await?,
            None => self.store.open(&self.path).await?,
        };
        let bytes = reader.get_range_u64(start..end).await?;
        if bytes.len() != expected_len {
            return Err(Error::corrupt_file(
                self.path.clone(),
                format!(
                    "short raw leaf read at {start}..{end}: expected {expected_len} bytes, got {}",
                    bytes.len()
                ),
            ));
        }
        Ok(bytes)
    }

    /// Decode one `fragment_base` leaf directly from already-fetched raw IPC bytes,
    /// charging decoded Arrow buffers against `budget` without issuing any storage I/O.
    pub fn decode_leaf_fragments_from_raw(
        &self,
        raw_ipc: &[u8],
        budget: &PrefixBudget,
    ) -> Result<Vec<Fragment>> {
        let batch =
            super::super::arrow_leaf::decode_leaf_ipc_batch(raw_ipc, LeafSchemaKind::FragmentBase)?;
        let batch_bytes = batch_decoded_bytes(&batch);
        budget.charge(batch_bytes)?;
        let frags = materialize_frag_base_batch(&batch, &self.resolver)?;
        drop(batch);
        budget.release(batch_bytes);
        Ok(frags)
    }

    pub async fn read_leaf_fragments(
        &self,
        leaf: &pb::FragmentLeafPointer,
        budget: &PrefixBudget,
    ) -> Result<Vec<Fragment>> {
        let batch = fetch_leaf_batch_cached(
            &self.store,
            &self.path,
            leaf.offset,
            leaf.length,
            self.file_size,
            LeafSchemaKind::FragmentBase,
            SstReadCaches::new(Some(self.cache.as_ref()), self.snapshot_cache.as_deref()),
        )
        .await?;
        let batch_bytes = batch_decoded_bytes(&batch);
        budget.charge(batch_bytes)?;
        let frags = materialize_frag_base_batch(&batch, &self.resolver)?;
        drop(batch);
        budget.release(batch_bytes);
        Ok(frags)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_flags::FLAG_MANIFEST_LSM;
    use crate::format::manifest_lsm::{
        LsmSuperblockLocation, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata,
    };
    use crate::format::{DataStorageFormat, Manifest};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema as LanceSchema;
    use lance_file::version::ConcreteFileVersion;
    use roaring::RoaringBitmap;

    fn empty_lsm_manifest(sb: pb::LsmSuperblock, l0_tail: Vec<pb::FragmentL0Entry>) -> Manifest {
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
        .unwrap();
        let mut m = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        m.version = 3;
        m.max_fragment_id = Some(4);
        m.reader_feature_flags = FLAG_MANIFEST_LSM;
        m.writer_feature_flags = FLAG_MANIFEST_LSM;
        m.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: 2,
            total_rows: 20,
            visible_rows: 20,
            superblock: LsmSuperblockLocation::Inline(Box::new(sb)),
            fragment_l0_tail: l0_tail,
            index_l0_tail: vec![],
        }));
        m
    }

    #[tokio::test]
    async fn reader_core_resolves_inline_superblock_l0_cancellation_and_reachable() {
        let (store, base) = Storage::from_uri("memory://reader-core-unit")
            .await
            .unwrap();
        let f0 = pb::DataFragment {
            id: 0,
            physical_rows: 10,
            ..Default::default()
        };
        let f1 = pb::DataFragment {
            id: 1,
            physical_rows: 10,
            ..Default::default()
        };
        let f2 = Fragment::new(2).with_physical_rows(10);
        let f1_frag = Fragment::new(1).with_physical_rows(10);
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                inline_fragments: vec![f0, f1],
                ..Default::default()
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: 1,
                ..Default::default()
            }),
        };
        let l0 = vec![pb::FragmentL0Entry {
            seq: 2,
            payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                pb::FragmentL0InlineDelta {
                    actions: vec![
                        crate::io::manifest_lsm::codec::make_remove_frag_action(&f1_frag).unwrap(),
                        crate::io::manifest_lsm::codec::make_upsert_frag_action(None, &f2).unwrap(),
                    ],
                },
            )),
        }];
        let manifest = empty_lsm_manifest(sb, l0);
        let reader = LsmManifestReader::new(store, base);

        let live = reader.resolve_live_fragment_ids(&manifest).await.unwrap();
        assert_eq!(live, RoaringBitmap::from_iter([0u32, 2u32]));

        let frags = reader.resolve_all_fragments(&manifest).await.unwrap();
        assert_eq!(frags.iter().map(|f| f.id).collect::<Vec<_>>(), vec![0, 2]);

        let indices = reader.resolve_all_indices(&manifest).await.unwrap();
        assert!(indices.is_empty());

        let reachable = reader.collect_reachable_files(&manifest).await.unwrap();
        assert!(reachable.meta_objects.is_empty());
        assert_eq!(reachable.fragments.len(), 2);
    }
}
