// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Spec-compliant Manifest LSM reader: 1-RTT footer reads, leaf-free `live_fragment_ids`,
//! O(log N) visible-row offset routing, pack-streamed scans, prefix-pruned index lookups,
//! and GC reachability tracing.

mod delta;
pub(in crate::io::manifest_lsm) use delta::DeltaCursor;
mod lookup;
mod resolve;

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
    materialize_idx_base_batch, materialize_idx_delta_batch,
};
use super::super::codec::{LayoutDictResolver, decode_roaring_bitmap_strict};
use super::super::sst::{
    SstCache, SstPackRole, SstReadCaches, decode_leaf_from_whole_pack_cached,
    fetch_frag_base_pack_dict_cached, fetch_frag_delta_meta_cached, fetch_idx_meta_cached,
    fetch_leaf_batch_cached, get_whole_checked, parse_frag_base_footer, read_whole_frag_base_pack,
    read_whole_frag_delta_pack, read_whole_idx_pack,
};
use super::objects::{
    LoadedSuperblock, LsmBaseResolver, ResolvedMetaObject, inherit_fragment_base_id,
    read_superblock_bytes, resolve_nested_ref, resolve_object_store_and_path,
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
/// optional external base resolver, and bounded [`SstCache`].
#[derive(Clone)]
pub struct LsmManifestReader {
    primary_store: Arc<Storage>,
    primary_base: Path,
    base_resolver: Option<Arc<dyn LsmBaseResolver>>,
    cache: Arc<SstCache>,
    snapshot_sb: Option<SnapshotSuperblockMemo>,
    snapshot_cache: Option<Arc<SstCache>>,
}

impl LsmManifestReader {
    pub fn new(primary_store: Arc<Storage>, primary_base: Path) -> Self {
        Self {
            primary_store,
            primary_base,
            base_resolver: None,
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
            base_resolver: None,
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

    // A drain can replace an inline directory without changing the parent
    // version. Its immutable SSTs are cacheable, but the published snapshot's
    // superblock cell must never serve or retain the unpublished directory.
    pub(in crate::io::manifest_lsm) fn for_unpublished_manifest(&self) -> Self {
        Self {
            snapshot_sb: None,
            ..self.clone()
        }
    }

    fn read_caches(&self) -> SstReadCaches<'_> {
        SstReadCaches::new(Some(self.cache.as_ref()), self.snapshot_cache.as_deref())
    }

    pub fn with_base_resolver(mut self, resolver: Arc<dyn LsmBaseResolver>) -> Self {
        self.base_resolver = Some(resolver);
        self
    }

    pub(in crate::io::manifest_lsm) fn base_resolver(&self) -> Option<Arc<dyn LsmBaseResolver>> {
        self.base_resolver.clone()
    }

    pub fn cache(&self) -> &Arc<SstCache> {
        &self.cache
    }

    /// Return the table schema (always stored inline on `Manifest.fields` per spec).
    pub async fn load_schema(&self, manifest: &Manifest) -> Result<Schema> {
        Ok(manifest.schema.clone())
    }

    async fn resolve_meta_store_and_path(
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
            self.base_resolver.as_deref(),
            &resolved,
        )
        .await?;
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
        lsm.validate(manifest.version, manifest.max_fragment_id)?;

        let (sb, effective_base_id) = match &lsm.superblock {
            LsmSuperblockLocation::Inline(sb) => ((**sb).clone(), None),
            LsmSuperblockLocation::External(obj_ref) => {
                let (resolved, store, full_path) = self
                    .resolve_meta_store_and_path(manifest, None, obj_ref)
                    .await?;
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
                validate_superblock(&sb, manifest.version, manifest.max_fragment_id)?;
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
        )?;
        validate_index_l0_tail(&lsm.index_l0_tail, manifest.version, Some(idx_mat_seq))?;

        Ok(LoadedSuperblock {
            superblock: sb,
            effective_base_id,
        })
    }

    /// Resolve the exact live fragment ID bitmap (`RoaringBitmap`) **without reading any
    /// fragment leaves**, using `FragmentDomainRoot.live_fragment_ids` (or `inline_fragments`)
    /// plus the L0 tail. Only mixed changes, removals and gapped appends need footers.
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
                            Some(pb::fragment_delta_action::Action::PatchDataFiles(_))
                            | Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_)) => {}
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
                    let (_, store, path) = self
                        .resolve_meta_store_and_path(manifest, None, obj)
                        .await?;
                    // load_superblock validated the tail bounds and counts. A
                    // gap before this pack is fine, a gap inside it is not.
                    if pack.removed_fragments == 0 {
                        if pack.added_fragments == 0 {
                            continue;
                        }
                        if pack.added_fragments == pack.num_entries
                            && pack.max_fragment_id - pack.min_fragment_id + 1 == pack.num_entries
                        {
                            let range = pack.min_fragment_id as u32..=pack.max_fragment_id as u32;
                            if live.insert_range(range) != pack.added_fragments {
                                return Err(Error::corrupt_file(
                                    path,
                                    "Spilled append overlaps live fragment IDs",
                                ));
                            }
                            continue;
                        }
                    }
                    let meta =
                        fetch_frag_delta_meta_cached(&store, &path, pack, true, self.read_caches())
                            .await?;
                    let filter = meta.frag_filter.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named(
                            "manifest_lsm",
                            "Spilled L0 fragment pack missing required Roaring filter",
                        )
                    })?;
                    if !meta.removed_fragment_ids.is_subset(&live)
                        || filter.difference_len(&live) != pack.added_fragments
                    {
                        return Err(Error::corrupt_file(
                            path,
                            "Spilled fragment counters disagree with live IDs",
                        ));
                    }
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
        let (resolved, store, path) = self
            .resolve_meta_store_and_path(manifest, parent_base_id, obj)
            .await?;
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
        let (resolved, store, path) = self
            .resolve_meta_store_and_path(manifest, parent_base_id, obj)
            .await?;
        let mut actions =
            read_whole_frag_delta_pack(&store, &path, pack, require_filter, self.read_caches())
                .await?;
        for act in &mut actions {
            stamp_action_base_id(act, resolved.effective_base_id);
        }
        Ok(actions)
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
        let (resolved, store, path) = self
            .resolve_meta_store_and_path(manifest, parent_base_id, obj)
            .await?;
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
        self.open_base_reader(manifest, parent_base_id, pack, expected_leaf_count, None)
            .await
    }

    /// A rewrite consumes every leaf. Keep at most one bounded, compressed object
    /// per worker and decode just the current leaf against its normal budget.
    pub(crate) async fn open_base_reader(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentBasePackRef,
        expected_leaf_count: usize,
        rewrite: Option<(&[pb::FragmentLeafPointer], usize)>,
    ) -> Result<(FragBasePackLeafReader, Option<u32>)> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentBasePackRef missing object")
        })?;
        let (resolved, store, path) = self
            .resolve_meta_store_and_path(manifest, parent_base_id, obj)
            .await?;
        let caches = self.read_caches();
        let prefetch = rewrite.is_some_and(|(leaves, budget)| {
            !leaves.is_empty()
                && resolved.file_size_bytes <= (budget / 8).min(8 * 1024 * 1024) as u64
                && !leaves.iter().any(|leaf| {
                    caches
                        .get_leaf(&store, &path, leaf.offset, leaf.length)
                        .is_some()
                })
        });
        let (dict, raw) = if prefetch {
            let raw = get_whole_checked(&store, &path, resolved.file_size_bytes, caches).await?;
            let offset = raw
                .len()
                .checked_sub(pack.footer_size_bytes as usize)
                .ok_or_else(|| {
                    Error::corrupt_file(path.clone(), "footer exceeds base pack size")
                })?;
            let (_, dict) =
                parse_frag_base_footer(&raw[offset..], pack, expected_leaf_count, &path)?;
            caches.insert_pack_dict(&store, &path, Arc::clone(&dict));
            (dict, Some(raw))
        } else {
            (
                fetch_frag_base_pack_dict_cached(&store, &path, pack, expected_leaf_count, caches)
                    .await?,
                None,
            )
        };
        Ok((
            FragBasePackLeafReader {
                raw,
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
                    let (resolved, store, path) = self
                        .resolve_meta_store_and_path(manifest, sb_base_id, obj)
                        .await?;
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
                    let (resolved, store, path) = self
                        .resolve_meta_store_and_path(manifest, sb_base_id, obj)
                        .await?;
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
    raw: Option<bytes::Bytes>,
    store: Arc<Storage>,
    path: Path,
    file_size: Option<u64>,
    pub(crate) resolver: Arc<LayoutDictResolver>,
    cache: Arc<SstCache>,
    snapshot_cache: Option<Arc<SstCache>>,
}

impl FragBasePackLeafReader {
    pub async fn read_leaf_fragments(
        &self,
        leaf: &pb::FragmentLeafPointer,
        budget: &PrefixBudget,
    ) -> Result<Vec<Fragment>> {
        let caches = SstReadCaches::new(Some(self.cache.as_ref()), self.snapshot_cache.as_deref());
        let batch = if let Some(raw) = &self.raw {
            decode_leaf_from_whole_pack_cached(raw, &self.store, &self.path, leaf, caches)?
        } else {
            let batch = fetch_leaf_batch_cached(
                &self.store,
                &self.path,
                leaf.offset,
                leaf.length,
                self.file_size,
                LeafSchemaKind::FragmentBase,
                caches,
            )
            .await?;
            crate::io::manifest_lsm::arrow_leaf::validate_frag_base_batch_against_ptr(
                &batch, leaf,
            )?;
            batch
        };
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
    use std::collections::HashMap;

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
            total_data_files: 0,
            total_data_file_bytes: 0,
            total_deletion_files: 0,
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

    #[tokio::test]
    async fn external_superblock_replays_l2_l1_and_l0_with_upserts_and_deletions() {
        use crate::io::manifest_lsm::codec::{
            encode_roaring_bitmap, make_remove_frag_action, make_replace_deletion_action,
            make_upsert_frag_action,
        };
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack, write_raw_frag_delta_pack,
        };

        let (store, base) = Storage::from_uri("memory://reader-ext-replay")
            .await
            .unwrap();
        let base_frags: Vec<Fragment> =
            (0..6u64).map(|id| sample_fragment(id, 100, None)).collect();
        let (pack0, mut leaves) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/l2_0.sst", 0, &base_frags[0..3], 2)
                .await;
        let (pack1, leaves1) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/l2_1.sst", 1, &base_frags[3..6], 2)
                .await;
        leaves.extend(leaves1);

        // L1 run (seq 2..=2): delete 10 rows in frag 1, remove frag 4.
        let frag1_del = sample_fragment(1, 100, Some(10));
        let l1_part0 = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/l1_p0.sst",
            &[
                make_replace_deletion_action(&base_frags[1], frag1_del.deletion_file.as_ref())
                    .unwrap(),
            ],
            0,
            2,
        )
        .await;
        let l1_part1 = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/l1_p1.sst",
            &[make_remove_frag_action(&base_frags[4]).unwrap()],
            0,
            2,
        )
        .await;

        let live_at_mat = RoaringBitmap::from_iter([0u32, 1, 2, 3, 5]);
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 2,
                l1_runs: vec![pb::FragmentL1Run {
                    min_seq: 2,
                    max_seq: 2,
                    partitions: vec![l1_part0, l1_part1],
                }],
                l2_packs: vec![pack0, pack1],
                l2_leaves: leaves,
                inline_fragments: vec![],
                live_fragment_ids: encode_roaring_bitmap(&live_at_mat).unwrap(),
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/sb1.sb", &sb).await;

        // L0 seq 3 (inline): append frag 6.
        let frag6 = sample_fragment(6, 50, None);
        // L0 seq 4 (spilled): upsert frag 2 (120 rows), remove frag 5.
        let frag2_upd = sample_fragment(2, 120, Some(5));
        let l0_spilled = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/l0_s4.sst",
            &[
                make_upsert_frag_action(Some(&base_frags[2]), &frag2_upd).unwrap(),
                make_remove_frag_action(&base_frags[5]).unwrap(),
            ],
            0,
            2,
        )
        .await;

        let l0_tail = vec![
            pb::FragmentL0Entry {
                seq: 3,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![make_upsert_frag_action(None, &frag6).unwrap()],
                    },
                )),
            },
            pb::FragmentL0Entry {
                seq: 4,
                payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(l0_spilled)),
            },
        ];

        // Live fragments: 0 (100/100), 1 (100/90, del), 2 (120/115, del), 3 (100/100), 6 (50/50).
        let manifest = build_lsm_manifest(
            4,
            Some(6),
            LsmSuperblockLocation::External(sb_ref),
            5,
            470,
            455,
            5,
            5 * 4096,
            2,
            l0_tail,
            vec![],
        );

        let reader = LsmManifestReader::new(store, base);
        let resolved = reader.resolve_all_fragments(&manifest).await.unwrap();
        assert_eq!(
            resolved.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![0, 1, 2, 3, 6]
        );
        assert_eq!(resolved[1], frag1_del);
        assert_eq!(resolved[2], frag2_upd);
        assert_eq!(resolved[4], frag6);
    }

    #[tokio::test]
    async fn resolve_live_fragment_ids_is_leaf_free_and_applies_cancellations() {
        use crate::io::manifest_lsm::codec::{
            encode_roaring_bitmap, make_remove_frag_action, make_upsert_frag_action,
        };
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack, write_raw_frag_delta_pack,
        };

        let (store, base) = Storage::from_uri("memory://reader-live-leaf-free")
            .await
            .unwrap();
        let base_frags: Vec<Fragment> = (0..4u64).map(|id| sample_fragment(id, 50, None)).collect();
        let (pack0, leaves) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/l2_0.sst", 0, &base_frags, 2).await;

        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l1_runs: vec![],
                l2_packs: vec![pack0],
                l2_leaves: leaves,
                inline_fragments: vec![],
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([
                    0u32, 1, 2, 3,
                ]))
                .unwrap(),
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/sb_live.sb", &sb).await;

        // Spilled seq 2: remove frag 1, add frag 10.
        let frag10 = sample_fragment(10, 20, None);
        let spilled_s2 = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/l0_s2.sst",
            &[
                make_remove_frag_action(&base_frags[1]).unwrap(),
                make_upsert_frag_action(None, &frag10).unwrap(),
            ],
            1,
            2,
        )
        .await;
        // Inline seq 3: cancel frag 10 (remove it) and add frag 11.
        let frag11 = sample_fragment(11, 20, None);
        let l0_tail = vec![
            pb::FragmentL0Entry {
                seq: 2,
                payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(spilled_s2)),
            },
            pb::FragmentL0Entry {
                seq: 3,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![
                            make_remove_frag_action(&frag10).unwrap(),
                            make_upsert_frag_action(None, &frag11).unwrap(),
                        ],
                    },
                )),
            },
        ];

        let manifest = build_lsm_manifest(
            3,
            Some(11),
            LsmSuperblockLocation::External(sb_ref),
            4,
            170,
            170,
            4,
            4 * 4096,
            0,
            l0_tail,
            vec![],
        );

        let reader = LsmManifestReader::new(store.clone(), base);
        let _ = reader.load_superblock(&manifest).await.unwrap();
        store.io_stats_incremental();

        let live = reader.resolve_live_fragment_ids(&manifest).await.unwrap();
        assert_eq!(live, RoaringBitmap::from_iter([0u32, 2, 3, 11]));

        let io = store.io_stats_incremental();
        assert!(
            !io.requests
                .iter()
                .any(|r| r.path.as_ref().contains("l2_0.sst")),
            "resolve_live_fragment_ids must not read L2 base packs: {:?}",
            io.requests
        );
    }

    #[tokio::test]
    async fn resolve_all_indices_replays_base_l1_and_l0_overrides() {
        use crate::feature_flags::CoveringContract;
        use crate::io::manifest_lsm::codec::{make_remove_idx_action, make_upsert_idx_action};
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_index, write_raw_external_superblock,
            write_raw_idx_base_pack, write_raw_idx_delta_pack,
        };

        let (store, base) = Storage::from_uri("memory://reader-indices-replay")
            .await
            .unwrap();
        let idx_a = sample_index("idx_a", 1, &[0, 1]);
        let idx_b = sample_index("idx_b", 2, &[0]);
        let base_pack = write_raw_idx_base_pack(
            &store,
            &base,
            "_meta/sst/idx_l2.sst",
            &[idx_a.clone(), idx_b.clone()],
            1,
        )
        .await;

        // L1 updates idx_a and removes idx_b.
        let idx_a_v2 = sample_index("idx_a", 1, &[0, 1, 2]);
        let l1_pack = write_raw_idx_delta_pack(
            &store,
            &base,
            "_meta/sst/idx_l1.sst",
            &[
                make_upsert_idx_action(&idx_a_v2, CoveringContract::Suffix, false).unwrap(),
                make_remove_idx_action(&idx_b.name, &idx_b.uuid).unwrap(),
            ],
        )
        .await;

        let sb = pb::LsmSuperblock {
            fragment_root: None,
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: 2,
                l1_runs: vec![pb::IndexL1Run {
                    min_seq: 2,
                    max_seq: 2,
                    partitions: vec![l1_pack],
                }],
                l2_packs: vec![base_pack],
                inline_index_metadata: vec![],
            }),
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/idx_sb.sb", &sb).await;

        // Inline L0 adds idx_c; spilled L0 updates idx_c.
        let idx_c_v1 = sample_index("idx_c", 3, &[0]);
        let idx_c_v2 = sample_index("idx_c", 3, &[0, 3]);
        let l0_spilled = write_raw_idx_delta_pack(
            &store,
            &base,
            "_meta/sst/idx_l0.sst",
            &[make_upsert_idx_action(&idx_c_v2, CoveringContract::Suffix, false).unwrap()],
        )
        .await;
        let idx_l0_tail = vec![
            pb::IndexL0Entry {
                seq: 3,
                payload: Some(pb::index_l0_entry::Payload::InlineDelta(
                    pb::IndexL0InlineDelta {
                        actions: vec![
                            make_upsert_idx_action(&idx_c_v1, CoveringContract::Suffix, false)
                                .unwrap(),
                        ],
                    },
                )),
            },
            pb::IndexL0Entry {
                seq: 4,
                payload: Some(pb::index_l0_entry::Payload::SpilledPack(l0_spilled)),
            },
        ];

        let manifest = build_lsm_manifest(
            4,
            None,
            LsmSuperblockLocation::External(sb_ref),
            0,
            0,
            0,
            0,
            0,
            0,
            vec![],
            idx_l0_tail,
        );

        let reader = LsmManifestReader::new(store, base);
        let indices = reader.resolve_all_indices(&manifest).await.unwrap();
        assert_eq!(indices, vec![idx_a_v2, idx_c_v2]);
    }

    #[tokio::test]
    async fn collect_reachable_files_tracks_meta_objects_and_nested_base_ids() {
        use crate::format::BasePath;
        use crate::io::manifest_lsm::codec::{encode_roaring_bitmap, make_upsert_frag_action};
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack, write_raw_frag_delta_pack,
        };

        struct FixedBaseResolver {
            base_id: u32,
            store: Arc<Storage>,
            path: Path,
        }

        #[async_trait::async_trait]
        impl LsmBaseResolver for FixedBaseResolver {
            async fn resolve_base(
                &self,
                base_id: u32,
                _base_paths: &HashMap<u32, BasePath>,
            ) -> Result<(Arc<Storage>, Path)> {
                assert_eq!(base_id, self.base_id);
                Ok((self.store.clone(), self.path.clone()))
            }
        }

        let (parent_store, parent_base) = Storage::from_uri("memory://parent-base").await.unwrap();
        let (child_store, child_base) = Storage::from_uri("memory://child-base").await.unwrap();

        let f0 = sample_fragment(0, 50, None);
        let (pack0, leaves) = write_raw_frag_base_pack(
            &parent_store,
            &parent_base,
            "_meta/sst/parent_l2.sst",
            0,
            std::slice::from_ref(&f0),
            1,
        )
        .await;
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l1_runs: vec![],
                l2_packs: vec![pack0],
                l2_leaves: leaves,
                inline_fragments: vec![],
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([0u32]))
                    .unwrap(),
            }),
            index_root: None,
        };
        let mut sb_ref =
            write_raw_external_superblock(&parent_store, &parent_base, "_meta/sb/parent.sb", &sb)
                .await;
        sb_ref.base_id = Some(7);

        let f1 = sample_fragment(1, 30, None);
        let child_l0 = write_raw_frag_delta_pack(
            &child_store,
            &child_base,
            "_meta/sst/child_l0.sst",
            &[make_upsert_frag_action(None, &f1).unwrap()],
            1,
            1,
        )
        .await;

        let mut manifest = build_lsm_manifest(
            2,
            Some(1),
            LsmSuperblockLocation::External(sb_ref),
            2,
            80,
            80,
            2,
            2 * 4096,
            0,
            vec![pb::FragmentL0Entry {
                seq: 2,
                payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(child_l0)),
            }],
            vec![],
        );
        manifest.base_paths.insert(
            7,
            BasePath {
                id: 7,
                name: Some("parent".to_string()),
                is_dataset_root: true,
                path: "memory://parent-base".to_string(),
            },
        );

        let reader = LsmManifestReader::new(child_store, child_base).with_base_resolver(Arc::new(
            FixedBaseResolver {
                base_id: 7,
                store: parent_store,
                path: parent_base,
            },
        ));
        let reachable = reader.collect_reachable_files(&manifest).await.unwrap();
        assert!(
            reachable
                .meta_objects
                .contains(&(Some(7), "_meta/sb/parent.sb".to_string()))
        );
        assert!(
            reachable
                .meta_objects
                .contains(&(Some(7), "_meta/sst/parent_l2.sst".to_string()))
        );
        assert!(
            reachable
                .meta_objects
                .contains(&(None, "_meta/sst/child_l0.sst".to_string()))
        );
        assert_eq!(reachable.meta_objects.len(), 3);
        assert_eq!(
            reachable.fragments.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![0, 1]
        );
    }

    #[tokio::test]
    async fn spilled_membership_reads_only_ambiguous_footers() {
        use crate::io::manifest_lsm::codec::{
            encode_roaring_bitmap, make_remove_frag_action, make_upsert_frag_action,
        };
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack, write_raw_frag_delta_pack,
        };

        let (store, base) = Storage::from_uri("memory://reader-spilled-membership")
            .await
            .unwrap();
        let base_frags: Vec<Fragment> = (0..3u64).map(|id| sample_fragment(id, 40, None)).collect();
        let (pack0, leaves) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/base.sst", 0, &base_frags, 3).await;
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l1_runs: vec![],
                l2_packs: vec![pack0],
                l2_leaves: leaves,
                inline_fragments: vec![],
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([0u32, 1, 2]))
                    .unwrap(),
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/sb.sb", &sb).await;

        // Seq 2: contiguous pure append [3, 4] -> fast path, zero footer reads.
        let f3 = sample_fragment(3, 40, None);
        let f4 = sample_fragment(4, 40, None);
        let pure_append = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/pure_append.sst",
            &[
                make_upsert_frag_action(None, &f3).unwrap(),
                make_upsert_frag_action(None, &f4).unwrap(),
            ],
            2,
            2,
        )
        .await;

        // Seq 3: mixed remove + add -> must read this pack's footer only.
        let f6 = sample_fragment(6, 40, None);
        let mixed = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/mixed.sst",
            &[
                make_remove_frag_action(&base_frags[1]).unwrap(),
                make_upsert_frag_action(None, &f6).unwrap(),
            ],
            1,
            2,
        )
        .await;

        let manifest = build_lsm_manifest(
            3,
            Some(6),
            LsmSuperblockLocation::External(sb_ref),
            5,
            200,
            200,
            5,
            5 * 4096,
            0,
            vec![
                pb::FragmentL0Entry {
                    seq: 2,
                    payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(pure_append)),
                },
                pb::FragmentL0Entry {
                    seq: 3,
                    payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(mixed)),
                },
            ],
            vec![],
        );

        let reader = LsmManifestReader::new(store.clone(), base);
        let _ = reader.load_superblock(&manifest).await.unwrap();
        store.io_stats_incremental();

        let live = reader.resolve_live_fragment_ids(&manifest).await.unwrap();
        assert_eq!(live, RoaringBitmap::from_iter([0u32, 2, 3, 4, 6]));

        let io = store.io_stats_incremental();
        let paths: Vec<&str> = io.requests.iter().map(|r| r.path.as_ref()).collect();
        assert!(
            paths.iter().any(|p| p.contains("mixed.sst")),
            "ambiguous mixed pack footer must be read: {paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("pure_append.sst")),
            "contiguous pure-append pack must skip footer read: {paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("base.sst")),
            "L2 base pack must not be read: {paths:?}"
        );
    }

    #[tokio::test]
    async fn reader_rejects_corrupt_live_fragment_ids_counters_and_spilled_filters() {
        use crate::format::BasePath;
        use crate::io::manifest_lsm::codec::encode_roaring_bitmap;
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack,
        };

        let (store, base) = Storage::from_uri("memory://reader-corrupt-cases")
            .await
            .unwrap();
        let f0 = sample_fragment(0, 10, None);
        let (pack0, leaves) = write_raw_frag_base_pack(
            &store,
            &base,
            "_meta/sst/ok_l2.sst",
            0,
            std::slice::from_ref(&f0),
            1,
        )
        .await;
        let valid_bm = encode_roaring_bitmap(&RoaringBitmap::from_iter([0u32])).unwrap();

        // 1. Empty live_fragment_ids when l2_packs is non-empty -> CorruptFile.
        let sb_empty_live = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l2_packs: vec![pack0.clone()],
                l2_leaves: leaves.clone(),
                live_fragment_ids: vec![],
                ..Default::default()
            }),
            index_root: None,
        };
        let m_empty = build_lsm_manifest(
            1,
            Some(0),
            LsmSuperblockLocation::Inline(Box::new(sb_empty_live)),
            1,
            10,
            10,
            1,
            4096,
            0,
            vec![],
            vec![],
        );
        let reader = LsmManifestReader::new(store.clone(), base.clone());
        let err = reader
            .resolve_live_fragment_ids(&m_empty)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

        // 2. Trailing garbage bytes after valid Roaring bitmap -> CorruptFile.
        let mut trailing_bm = valid_bm.clone();
        trailing_bm.push(0xFF);
        let sb_trailing = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l2_packs: vec![pack0.clone()],
                l2_leaves: leaves.clone(),
                live_fragment_ids: trailing_bm,
                ..Default::default()
            }),
            index_root: None,
        };
        let m_trailing = build_lsm_manifest(
            1,
            Some(0),
            LsmSuperblockLocation::Inline(Box::new(sb_trailing)),
            1,
            10,
            10,
            1,
            4096,
            0,
            vec![],
            vec![],
        );
        let err = reader
            .resolve_live_fragment_ids(&m_trailing)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

        // 3. total_fragments counter disagrees with resolved fragments -> CorruptFile.
        let sb_ok = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l2_packs: vec![pack0],
                l2_leaves: leaves,
                live_fragment_ids: valid_bm,
                ..Default::default()
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/ok.sb", &sb_ok).await;
        let m_bad_count = build_lsm_manifest(
            1,
            Some(0),
            LsmSuperblockLocation::External(sb_ref.clone()),
            99,
            10,
            10,
            1,
            4096,
            0,
            vec![],
            vec![],
        );
        let err = reader
            .resolve_all_fragments(&m_bad_count)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

        // 4. Non-root base_id on RelativeObjectRef -> CorruptFile.
        let mut sb_non_root = sb_ref.clone();
        sb_non_root.base_id = Some(5);
        let mut m_non_root = build_lsm_manifest(
            1,
            Some(0),
            LsmSuperblockLocation::External(sb_non_root),
            1,
            10,
            10,
            1,
            4096,
            0,
            vec![],
            vec![],
        );
        m_non_root.base_paths.insert(
            5,
            BasePath {
                id: 5,
                name: None,
                is_dataset_root: false,
                path: "memory://non-root".to_string(),
            },
        );
        let err = reader.load_superblock(&m_non_root).await.unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

        // 5. Traversal path in RelativeObjectRef -> rejected.
        let mut sb_traversal = sb_ref;
        sb_traversal.relative_path = "_meta/sb/../evil.sb".to_string();
        let m_traversal = build_lsm_manifest(
            1,
            Some(0),
            LsmSuperblockLocation::External(sb_traversal),
            1,
            10,
            10,
            1,
            4096,
            0,
            vec![],
            vec![],
        );
        assert!(reader.load_superblock(&m_traversal).await.is_err());
    }
}
