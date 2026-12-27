// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, OnceLock, Weak};

use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use itertools::Either;
use lance_core::utils::address::RowAddress;
use lance_core::{Error, Result};
use lance_io::storage::{BackendIdentity, Path, Storage};
use lance_table::feature_flags::{
    FLAG_DELETION_FILES, FLAG_MANIFEST_LSM, FLAG_UNSTABLE_DATA_OVERLAY_FILES,
    ensure_can_write_manifest,
};
use lance_table::format::{
    Fragment, IndexMetadata, LsmDomain, LsmSuperblockLocation, Manifest, ManifestBuildConfig,
    is_detached_version,
};
use lance_table::io::commit::{CommitError, ManifestLocation};
use lance_table::transaction::{Operation, Transaction};
use roaring::RoaringBitmap;

use super::{Table, TableState, TableView};
use crate::commit::{
    CommitHooks, MaintenanceCommitOutcome, ensure_same_table, migrate_fragments,
    publish_maintenance_manifest,
};
use crate::fragment::FileFragment;
use lance_core::utils::deletion::OffsetMapper;

const SNAPSHOT_LSM_READ_CACHE_BYTES: usize = 16 * 1024 * 1024;
const MAX_CACHED_LSM_SNAPSHOTS: usize = 4;

type LsmBorrowedSlots<'a> = (
    &'a OnceLock<Arc<Vec<Fragment>>>,
    &'a OnceLock<Arc<RoaringBitmap>>,
);

/// Run a Manifest LSM metadata load on a small dedicated Tokio runtime so
/// synchronous Rust APIs (`get_fragments`, `get_fragment`, `fragments`,
/// `fragment_bitmap`) never call `Handle::block_on` on the caller thread and
/// never wait on work only the blocked caller can drive.
fn run_sync_lsm_load<T, F>(future: F) -> Result<T>
where
    T: Send + 'static,
    F: std::future::Future<Output = Result<T>> + Send + 'static,
{
    static SYNC_LSM_RT: OnceLock<tokio::runtime::Runtime> = OnceLock::new();
    let rt = SYNC_LSM_RT.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("lance-sync-lsm")
            .enable_all()
            .build()
            .expect("failed to build Manifest LSM sync runtime")
    });
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    rt.spawn(async move {
        let _ = tx.send(future.await);
    });
    rx.recv()
        .map_err(|_| Error::internal("Manifest LSM sync loader task terminated unexpectedly"))?
}

fn try_hydrate_inline_lsm_fragments(manifest: &Manifest) -> Option<Arc<Vec<Fragment>>> {
    let lsm = manifest.manifest_lsm.as_ref()?;
    if !lsm.fragment_l0_tail.is_empty() {
        return None;
    }
    let LsmSuperblockLocation::Inline(sb) = &lsm.superblock else {
        return None;
    };
    let frag_root = sb.fragment_root.as_ref()?;
    if frag_root.inline_fragments.is_empty()
        || !frag_root.l1_runs.is_empty()
        || !frag_root.l2_packs.is_empty()
    {
        return None;
    }
    let mut frags = Vec::with_capacity(frag_root.inline_fragments.len());
    let mut total_rows = 0u64;
    let mut visible_rows = 0u64;
    for pb_frag in &frag_root.inline_fragments {
        let frag = Fragment::try_from(pb_frag.clone()).ok()?;
        let phys = lance_table::io::manifest_lsm::codec::fragment_physical_rows(&frag).ok()?;
        let vis = lance_table::io::manifest_lsm::codec::fragment_visible_rows(&frag).ok()?;
        total_rows = total_rows.checked_add(phys)?;
        visible_rows = visible_rows.checked_add(vis)?;
        frags.push(frag);
    }
    if total_rows != lsm.total_rows || visible_rows != lsm.visible_rows {
        return None;
    }
    Some(Arc::new(frags))
}

fn external_sb_path(manifest: &Manifest) -> Option<String> {
    let lsm = manifest.manifest_lsm.as_ref()?;
    match &lsm.superblock {
        LsmSuperblockLocation::External(obj_ref) => Some(obj_ref.relative_path.clone()),
        LsmSuperblockLocation::Inline(_) => None,
    }
}

/// Runtime-scoped cache for one Manifest LSM snapshot, bound to one
/// `(BackendIdentity, base_path, manifest_version, external_sb_path)` scope.
#[derive(Clone)]
pub(super) struct LsmSnapshotCache {
    backend: BackendIdentity,
    base: Path,
    manifest_version: u64,
    external_sb_path: Option<String>,
    fragments: Arc<OnceLock<Arc<Vec<Fragment>>>>,
    fragment_bitmap: Arc<OnceLock<Arc<RoaringBitmap>>>,
    superblock: Arc<tokio::sync::OnceCell<Arc<lance_table::io::manifest_lsm::LoadedSuperblock>>>,
    read_cache: Arc<lance_table::io::manifest_lsm::SstCache>,
}

impl LsmSnapshotCache {
    pub(super) fn new(storage: &Storage, base: &Path, manifest: &Manifest) -> Self {
        let fragments = OnceLock::new();
        let fragment_bitmap = OnceLock::new();
        if let Some(frags) = try_hydrate_inline_lsm_fragments(manifest) {
            let bm = Arc::new(frags.iter().map(|f| f.id as u32).collect());
            let _ = fragments.set(frags);
            let _ = fragment_bitmap.set(bm);
        }
        Self {
            backend: storage.backend_identity(),
            base: base.clone(),
            manifest_version: manifest.version,
            external_sb_path: external_sb_path(manifest),
            fragments: Arc::new(fragments),
            fragment_bitmap: Arc::new(fragment_bitmap),
            superblock: Arc::new(tokio::sync::OnceCell::new()),
            read_cache: Arc::new(lance_table::io::manifest_lsm::SstCache::with_capacity(
                SNAPSHOT_LSM_READ_CACHE_BYTES,
            )),
        }
    }

    fn matches_scope(&self, storage: &Storage, base: &Path, manifest: &Manifest) -> bool {
        self.backend.ptr_eq(&storage.backend_identity())
            && self.base == *base
            && self.manifest_version == manifest.version
            && self.external_sb_path == external_sb_path(manifest)
    }
}

struct LsmRuntimeEntry {
    manifest: Weak<Manifest>,
    cache: Arc<LsmSnapshotCache>,
}

/// Strictly bounded runtime LRU for hand-swapped / detached LSM manifests so
/// repeated manifest swaps never grow unboundedly and two roots with the same
/// version and relative path never share cached superblocks or SST ranges.
#[derive(Default)]
pub(super) struct LsmRuntimeCache {
    entries: VecDeque<LsmRuntimeEntry>,
}

impl LsmRuntimeCache {
    fn get_or_insert(
        &mut self,
        storage: &Storage,
        base: &Path,
        manifest: &Arc<Manifest>,
    ) -> Arc<LsmSnapshotCache> {
        self.entries
            .retain(|entry| entry.manifest.strong_count() > 0);
        if let Some(pos) = self.entries.iter().position(|entry| {
            std::ptr::eq(entry.manifest.as_ptr(), Arc::as_ptr(manifest))
                && entry.cache.matches_scope(storage, base, manifest)
        }) {
            let entry = self.entries.remove(pos).expect("position in bounds");
            let cache = Arc::clone(&entry.cache);
            self.entries.push_back(entry);
            return cache;
        }
        while self.entries.len() >= MAX_CACHED_LSM_SNAPSHOTS {
            self.entries.pop_front();
        }
        let cache = Arc::new(LsmSnapshotCache::new(storage, base, manifest));
        self.entries.push_back(LsmRuntimeEntry {
            manifest: Arc::downgrade(manifest),
            cache: Arc::clone(&cache),
        });
        cache
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

#[inline]
fn advance_gallop<'a>(
    fragments: &'a [Fragment],
    cursor: &mut usize,
    prev: &mut Option<u64>,
    last: &mut Option<&'a Fragment>,
    id: u64,
) -> Option<&'a Fragment> {
    if *prev == Some(id) {
        return *last;
    }
    let len = fragments.len();
    if *cursor < len && fragments[*cursor].id < id {
        let mut step = 1usize;
        while *cursor + step < len && fragments[*cursor + step].id < id {
            *cursor += step;
            step <<= 1;
        }
        let end = (*cursor + step + 1).min(len);
        *cursor += fragments[*cursor..end].partition_point(|fragment| fragment.id < id);
    }
    let found = fragments.get(*cursor).filter(|fragment| fragment.id == id);
    if found.is_some() {
        *cursor += 1;
    }
    *prev = Some(id);
    *last = found;
    found
}

fn build_fragment_map(fragments: &[Fragment]) -> HashMap<u64, &Fragment> {
    let mut by_id = HashMap::with_capacity(fragments.len());
    for fragment in fragments {
        by_id.entry(fragment.id).or_insert(fragment);
    }
    by_id
}

fn find_fragment_in_slice_ordered(
    fragments: &[Fragment],
    sorted: bool,
    id: u64,
) -> Option<&Fragment> {
    if sorted {
        fragments
            .binary_search_by_key(&id, |fragment| fragment.id)
            .ok()
            .map(|idx| &fragments[idx])
    } else {
        fragments.iter().find(|fragment| fragment.id == id)
    }
}

pub fn find_fragment_in_slice(fragments: &[Fragment], id: u64) -> Option<&Fragment> {
    fragments
        .binary_search_by_key(&id, |fragment| fragment.id)
        .ok()
        .map(|idx| &fragments[idx])
        .or_else(|| fragments.iter().find(|fragment| fragment.id == id))
}

pub struct ResolvedRowOffsets {
    pub(crate) addresses: Vec<u64>,
    /// Fragments already fetched from external LSM metadata during offset
    /// resolution, keyed by fragment ID so `take` does not look them up twice.
    /// `None` for Flat and already-hydrated LSM snapshots (zero extra
    /// allocation or `Fragment` cloning).
    pub(crate) preloaded_fragments: Option<HashMap<u32, Fragment>>,
}

impl TableState {
    fn lsm_snapshot_cache_for(&self, manifest: &Arc<Manifest>) -> Option<Arc<LsmSnapshotCache>> {
        manifest.manifest_lsm.as_ref()?;
        if self.is_same_manifest(manifest)
            && let Some(active) = &self.lsm_active
            && active.matches_scope(&self.storage, &self.base, manifest)
        {
            return Some(Arc::clone(active));
        }
        let mut guard = self
            .lsm_runtime_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Some(guard.get_or_insert(&self.storage, &self.base, manifest))
    }

    fn active_lsm_cache_ref(&self, manifest: &Manifest) -> Option<&LsmSnapshotCache> {
        if manifest.manifest_lsm.is_none() || !self.is_same_manifest(manifest) {
            return None;
        }
        self.lsm_active
            .as_deref()
            .filter(|active| active.matches_scope(&self.storage, &self.base, manifest))
    }

    pub(crate) fn lsm_reader(&self) -> lance_table::io::manifest_lsm::LsmManifestReader {
        let reader = lance_table::io::manifest_lsm::LsmManifestReader::with_cache(
            Arc::clone(&self.storage),
            self.base.clone(),
            Arc::clone(self.session.lsm_sst_cache()),
        );
        if let Some(lsm) = &self.lsm_active
            && lsm.backend.ptr_eq(&self.storage.backend_identity())
            && lsm.base == self.base
        {
            reader.with_snapshot_cache(
                lsm.backend.clone(),
                lsm.base.clone(),
                lsm.manifest_version,
                lsm.external_sb_path.clone(),
                Arc::clone(&lsm.superblock),
                Arc::clone(&lsm.read_cache),
            )
        } else {
            reader
        }
    }

    pub(crate) fn lsm_reader_for(
        &self,
        manifest: &Arc<Manifest>,
    ) -> lance_table::io::manifest_lsm::LsmManifestReader {
        let reader = lance_table::io::manifest_lsm::LsmManifestReader::with_cache(
            Arc::clone(&self.storage),
            self.base.clone(),
            Arc::clone(self.session.lsm_sst_cache()),
        );
        if let Some(lsm) = self.lsm_snapshot_cache_for(manifest) {
            reader.with_snapshot_cache(
                lsm.backend.clone(),
                lsm.base.clone(),
                lsm.manifest_version,
                lsm.external_sb_path.clone(),
                Arc::clone(&lsm.superblock),
                Arc::clone(&lsm.read_cache),
            )
        } else {
            reader
        }
    }

    #[cfg(test)]
    pub(crate) fn lsm_runtime_cache_len(&self) -> usize {
        self.lsm_runtime_cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    #[doc(hidden)]
    pub async fn resolve_fragments_for(
        &self,
        manifest: &Arc<Manifest>,
    ) -> Result<Arc<Vec<Fragment>>> {
        let Some(lsm) = self.lsm_snapshot_cache_for(manifest) else {
            return Ok(Arc::clone(&manifest.fragments));
        };
        if let Some(cached) = lsm.fragments.get() {
            return Ok(Arc::clone(cached));
        }
        let reader = self.lsm_reader_for(manifest);
        let frags = Arc::new(reader.resolve_all_fragments(manifest).await?);
        let _ = lsm.fragments.set(Arc::clone(&frags));
        let resolved = lsm.fragments.get().expect("fragments just initialized");
        if lsm.fragment_bitmap.get().is_none() {
            let _ = lsm
                .fragment_bitmap
                .set(Arc::new(resolved.iter().map(|f| f.id as u32).collect()));
        }
        Ok(Arc::clone(resolved))
    }

    fn sync_lsm_reader(&self) -> lance_table::io::manifest_lsm::LsmManifestReader {
        lance_table::io::manifest_lsm::LsmManifestReader::with_cache(
            Arc::clone(&self.storage),
            self.base.clone(),
            Arc::new(self.session.lsm_sst_cache().detached_in_flight()),
        )
    }

    pub(crate) async fn resolve_live_fragment_ids_for(
        &self,
        manifest: &Manifest,
    ) -> Result<RoaringBitmap> {
        if manifest.is_lsm() {
            self.lsm_reader().resolve_live_fragment_ids(manifest).await
        } else {
            Ok(manifest.fragments.iter().map(|f| f.id as u32).collect())
        }
    }

    pub(crate) async fn load_fragments_for(
        &self,
        manifest: &Manifest,
        ids: &[u64],
    ) -> Result<HashMap<u64, Fragment>> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        if manifest.is_lsm() {
            let entries = self.lsm_reader().lookup_fragments(manifest, ids).await?;
            let mut map = HashMap::with_capacity(entries.len());
            for (fid, found) in entries {
                if let Some(frag) = found {
                    if frag.id != fid {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            format!("Expected fragment {fid}, resolved {}", frag.id),
                        ));
                    }
                    map.insert(fid, frag);
                }
            }
            Ok(map)
        } else {
            let mut map = HashMap::with_capacity(ids.len());
            for &id in ids {
                if let Some(frag) = manifest.find_present_fragment(id) {
                    map.insert(id, frag.clone());
                }
            }
            Ok(map)
        }
    }

    #[doc(hidden)]
    pub async fn resolve_manifest_indexes(
        &self,
        location: &ManifestLocation,
        manifest: &Manifest,
    ) -> Result<Vec<IndexMetadata>> {
        if manifest.is_lsm() {
            self.lsm_reader().resolve_all_indices(manifest).await
        } else {
            lance_table::io::manifest::read_manifest_indexes(&self.storage, location, manifest)
                .await
        }
    }
}

impl<'a> TableView<'a> {
    fn is_lsm(&self) -> bool {
        self.manifest.manifest_lsm.is_some()
    }

    fn fragments_are_sorted(&self) -> bool {
        self.state.is_same_manifest(self.manifest) && self.state.fragments_sorted
    }

    fn lsm_borrowed_slots(&self) -> LsmBorrowedSlots<'a> {
        if let Some(active) = self.state.active_lsm_cache_ref(self.manifest) {
            return (&active.fragments, &active.fragment_bitmap);
        }
        let backend = self.state.storage.backend_identity();
        self.manifest
            .lsm_borrowed_view(&backend, &self.state.base)
            .unwrap_or_else(|| {
                panic!(
                    "detached Manifest LSM version {} is already bound to a different store/root",
                    self.manifest.version
                )
            })
    }

    fn peek_lsm_borrowed_slots(&self) -> Option<LsmBorrowedSlots<'a>> {
        if let Some(active) = self.state.active_lsm_cache_ref(self.manifest) {
            return Some((&active.fragments, &active.fragment_bitmap));
        }
        let backend = self.state.storage.backend_identity();
        self.manifest
            .peek_lsm_borrowed_view(&backend, &self.state.base)
    }

    /// Borrow the full fragment inventory if it is already resident in memory
    /// without performing any I/O.
    #[doc(hidden)]
    pub fn cached_fragments(&self) -> Option<&'a Arc<Vec<Fragment>>> {
        if !self.is_lsm() {
            return Some(&self.manifest.fragments);
        }
        self.peek_lsm_borrowed_slots()
            .and_then(|(fragments, _)| fragments.get())
    }

    /// Borrow the live fragment ID bitmap if it is already resident in memory
    /// without performing any I/O.
    #[doc(hidden)]
    pub fn cached_fragment_bitmap(&self) -> Option<&'a Arc<RoaringBitmap>> {
        if !self.is_lsm() {
            return Some(if self.state.is_same_manifest(self.manifest) {
                &self.state.fragment_bitmap
            } else {
                self.manifest.detached_flat_fragment_bitmap()
            });
        }
        let (fragments, bitmap) = self.peek_lsm_borrowed_slots()?;
        if let Some(bm) = bitmap.get() {
            return Some(bm);
        }
        let frags = fragments.get()?;
        let _ = bitmap.set(Arc::new(frags.iter().map(|f| f.id as u32).collect()));
        bitmap.get()
    }

    /// Returns `true` when the manifest carries inline fragments directly in
    /// `manifest.fragments` (Flat snapshots).
    #[doc(hidden)]
    pub fn has_inline_manifest_fragments(&self) -> bool {
        !self.is_lsm()
    }

    /// O(1) snapshot-level visible row count if the manifest layout maintains
    /// an authoritative aggregate count (`None` when callers must sum fragments).
    #[doc(hidden)]
    pub fn known_visible_rows(&self) -> Option<u64> {
        self.manifest
            .manifest_lsm
            .as_ref()
            .map(|lsm| lsm.visible_rows)
    }

    /// Whether this snapshot may contain data overlay files.
    #[doc(hidden)]
    pub fn may_have_overlay_files(&self) -> bool {
        if !self.is_lsm() {
            true
        } else {
            (self.manifest.reader_feature_flags & FLAG_UNSTABLE_DATA_OVERLAY_FILES) != 0
        }
    }

    /// Whether this snapshot may contain deletion files.
    #[doc(hidden)]
    pub fn may_have_deletion_files(&self) -> bool {
        if !self.is_lsm() {
            true
        } else {
            (self.manifest.reader_feature_flags & FLAG_DELETION_FILES) != 0
        }
    }

    /// Whether this snapshot may contain index metadata.
    #[doc(hidden)]
    pub fn may_have_indices(&self) -> bool {
        if !self.is_lsm() {
            self.manifest.index_section.is_some()
        } else {
            true
        }
    }

    /// Look up the fragment with `id` in resident in-memory metadata, loading on
    /// first use for unhydrated Manifest LSM snapshots.
    pub fn find_fragment(&self, id: u64) -> Option<&'a Fragment> {
        if self.is_lsm() {
            return find_fragment_in_slice_ordered(self.fragments(), true, id);
        }
        let fragments = self.manifest.fragments.as_slice();
        if self.fragments_are_sorted() {
            fragments
                .binary_search_by_key(&id, |fragment| fragment.id)
                .ok()
                .map(|idx| &fragments[idx])
        } else if self.state.is_same_manifest(self.manifest) {
            fragments.iter().find(|fragment| fragment.id == id)
        } else {
            self.manifest.find_present_fragment(id)
        }
    }

    /// Look up a single fragment by `id` synchronously without hydrating the
    /// full fragment inventory on an unhydrated Manifest LSM snapshot, returning
    /// any storage or decoding error directly.
    #[doc(hidden)]
    pub fn try_load_fragment_sync(&self, id: u64) -> Result<Option<Fragment>> {
        if !self.is_lsm() {
            return Ok(self.find_fragment(id).cloned());
        }
        if let Some(cached) = self.cached_fragments() {
            return Ok(find_fragment_in_slice_ordered(cached, true, id).cloned());
        }
        if let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest)
            && let Some(cached) = lsm.fragments.get()
        {
            return Ok(find_fragment_in_slice_ordered(cached, true, id).cloned());
        }
        let reader = self.state.sync_lsm_reader();
        let manifest = Arc::clone(self.manifest);
        run_sync_lsm_load(async move { reader.lookup_fragment(&manifest, id).await })
    }

    /// Look up a single fragment by `id` synchronously without hydrating the
    /// full fragment inventory on an unhydrated Manifest LSM snapshot.
    ///
    /// Panics only if loading the fragment metadata itself fails.
    #[doc(hidden)]
    pub fn load_fragment_sync(&self, id: u64) -> Option<Fragment> {
        self.try_load_fragment_sync(id).unwrap_or_else(|err| {
            panic!(
                "failed to load Manifest LSM fragment {id} for version {}: {err}",
                self.manifest.version
            )
        })
    }

    /// Look up the fragment with `id` synchronously, loading on first use for
    /// unhydrated Manifest LSM snapshots.
    #[doc(hidden)]
    pub fn find_resident_fragment(&self, id: u64) -> Option<&'a Fragment> {
        self.find_fragment(id)
    }

    /// Look up fragments for `ids` synchronously, loading on first use for
    /// unhydrated Manifest LSM snapshots.
    #[doc(hidden)]
    pub fn find_resident_fragments(&self, ids: &[u32]) -> Vec<Option<&'a Fragment>> {
        self.find_fragments(ids).collect()
    }

    /// Look up fragments for the given ids synchronously, loading on first use
    /// for unhydrated Manifest LSM snapshots.
    ///
    /// The ids do not need to be sorted or deduplicated.
    #[inline]
    pub fn find_fragments<'b>(
        &'b self,
        ids: &'b [u32],
    ) -> impl Iterator<Item = Option<&'a Fragment>> + 'b {
        let is_lsm = self.is_lsm();
        let (fragments, fragments_sorted, same_manifest): (&'a [Fragment], bool, bool) = if is_lsm {
            if ids.is_empty() {
                (&[], true, true)
            } else {
                (self.fragments().as_slice(), true, true)
            }
        } else {
            (
                self.manifest.fragments.as_slice(),
                self.fragments_are_sorted(),
                self.state.is_same_manifest(self.manifest),
            )
        };
        if fragments_sorted && ids.windows(2).all(|w| w[0] <= w[1]) {
            let mut cursor = 0usize;
            let mut prev = None;
            let mut last = None;
            Either::Left(ids.iter().map(move |&id| {
                advance_gallop(fragments, &mut cursor, &mut prev, &mut last, u64::from(id))
            }))
        } else {
            let by_id = (ids.len() > 1).then(|| build_fragment_map(fragments));
            let manifest = self.manifest;
            Either::Right(ids.iter().map(move |&id| {
                let id = u64::from(id);
                if let Some(by_id) = &by_id {
                    by_id.get(&id).copied()
                } else if same_manifest {
                    fragments.iter().find(|fragment| fragment.id == id)
                } else {
                    manifest.find_present_fragment(id)
                }
            }))
        }
    }

    /// Load fragment metadata for `id` in this snapshot.
    ///
    /// Returns `Ok(None)` when `id` is absent. Borrows directly from loaded
    /// manifests and hydrated snapshots without cloning; unhydrated external
    /// snapshots perform a scoped point lookup without hydrating the full
    /// fragment inventory.
    #[doc(hidden)]
    pub async fn load_fragment(&self, id: u64) -> Result<Option<Cow<'a, Fragment>>> {
        if !self.is_lsm() {
            return Ok(self.find_fragment(id).map(Cow::Borrowed));
        }
        if let Some(cached) = self.cached_fragments() {
            return Ok(find_fragment_in_slice_ordered(cached, true, id).map(Cow::Borrowed));
        }
        if let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest)
            && let Some(cached) = lsm.fragments.get()
        {
            return Ok(find_fragment_in_slice_ordered(cached, true, id)
                .cloned()
                .map(Cow::Owned));
        }
        Ok(self
            .lsm_reader()
            .lookup_fragment(self.manifest, id)
            .await?
            .map(Cow::Owned))
    }

    /// Load fragment metadata for each requested ID in order.
    ///
    /// The returned vector has the same length and order as `ids`, containing
    /// `None` for any absent ID and preserving duplicate or unsorted requests.
    #[doc(hidden)]
    pub async fn load_fragments(&self, ids: &[u64]) -> Result<Vec<Option<Cow<'a, Fragment>>>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if ids.len() == 1 {
            return Ok(vec![self.load_fragment(ids[0]).await?]);
        }
        if !self.is_lsm() {
            let fragments = self.manifest.fragments.as_slice();
            if self.fragments_are_sorted() && ids.windows(2).all(|w| w[0] <= w[1]) {
                let mut cursor = 0usize;
                let mut prev = None;
                let mut last = None;
                return Ok(ids
                    .iter()
                    .map(|&id| {
                        advance_gallop(fragments, &mut cursor, &mut prev, &mut last, id)
                            .map(Cow::Borrowed)
                    })
                    .collect());
            }
            let by_id = build_fragment_map(fragments);
            return Ok(ids
                .iter()
                .map(|&id| by_id.get(&id).copied().map(Cow::Borrowed))
                .collect());
        }
        if let Some(cached) = self.cached_fragments() {
            let fragments = cached.as_slice();
            if ids.windows(2).all(|w| w[0] <= w[1]) {
                let mut cursor = 0usize;
                let mut prev = None;
                let mut last = None;
                return Ok(ids
                    .iter()
                    .map(|&id| {
                        advance_gallop(fragments, &mut cursor, &mut prev, &mut last, id)
                            .map(Cow::Borrowed)
                    })
                    .collect());
            }
            let by_id = build_fragment_map(fragments);
            return Ok(ids
                .iter()
                .map(|&id| by_id.get(&id).copied().map(Cow::Borrowed))
                .collect());
        }
        if let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest)
            && let Some(cached) = lsm.fragments.get()
        {
            let fragments = cached.as_slice();
            if ids.windows(2).all(|w| w[0] <= w[1]) {
                let mut cursor = 0usize;
                let mut prev = None;
                let mut last = None;
                return Ok(ids
                    .iter()
                    .map(|&id| {
                        advance_gallop(fragments, &mut cursor, &mut prev, &mut last, id)
                            .cloned()
                            .map(Cow::Owned)
                    })
                    .collect());
            }
            let by_id = build_fragment_map(fragments);
            return Ok(ids
                .iter()
                .map(|&id| by_id.get(&id).copied().cloned().map(Cow::Owned))
                .collect());
        }
        let resolved = self
            .lsm_reader()
            .lookup_fragments(self.manifest, ids)
            .await?;
        Ok(resolved
            .into_iter()
            .map(|(_, frag)| frag.map(Cow::Owned))
            .collect())
    }

    pub(crate) async fn row_offsets_to_row_addresses_for_take(
        &self,
        row_indices: &[u64],
        io_parallelism: usize,
    ) -> Result<ResolvedRowOffsets> {
        if row_indices.is_empty() {
            return Ok(ResolvedRowOffsets {
                addresses: Vec::new(),
                preloaded_fragments: None,
            });
        }
        if let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest)
            && lsm.fragments.get().is_none()
        {
            let reader = self.lsm_reader();
            let (addresses, fragments_by_id) = self
                .lsm_row_offsets_to_row_addresses(&reader, row_indices, io_parallelism)
                .await?;
            return Ok(ResolvedRowOffsets {
                addresses,
                preloaded_fragments: Some(fragments_by_id),
            });
        }
        let ctx = self.read_context();
        let fragments = self.resolve_fragments().await?;
        let addresses = crate::take::offsets::map_row_offsets_to_row_addresses(
            fragments.iter().zip(std::iter::repeat(&ctx)),
            row_indices,
            io_parallelism,
        )
        .await?;
        Ok(ResolvedRowOffsets {
            addresses,
            preloaded_fragments: None,
        })
    }

    /// Resolve logical row offsets directly through Manifest LSM's `O(log N)` prefix-sum
    /// router without materializing the full table fragment list.
    async fn lsm_row_offsets_to_row_addresses(
        &self,
        reader: &lance_table::io::manifest_lsm::LsmManifestReader,
        indices: &[u64],
        concurrency: usize,
    ) -> Result<(Vec<u64>, HashMap<u32, Fragment>)> {
        if indices.is_empty() {
            return Ok((Vec::new(), HashMap::new()));
        }
        let found_list = reader
            .lookup_fragments_by_row_offsets(self.manifest, indices)
            .await?;

        let mut fragments_by_id: HashMap<u32, Fragment> = HashMap::new();
        let mut by_fragment: HashMap<u32, Vec<(usize, u64)>> = HashMap::new();
        let mut addresses = vec![RowAddress::TOMBSTONE_ROW; indices.len()];

        for (pos, found) in found_list.into_iter().enumerate() {
            let Some((frag, local_visible_offset)) = found else {
                continue;
            };
            let fid = frag.id as u32;
            fragments_by_id.entry(fid).or_insert(frag);
            by_fragment
                .entry(fid)
                .or_default()
                .push((pos, local_visible_offset));
        }

        let read_ctx = self.read_context();
        let dv_map: HashMap<u32, Arc<lance_core::utils::deletion::DeletionVector>> = {
            let dv_futs: Vec<_> = by_fragment
                .keys()
                .filter_map(|&fid| {
                    let frag = fragments_by_id.get(&fid)?;
                    frag.deletion_file.as_ref()?;
                    let ctx = &read_ctx;
                    Some(async move {
                        let dv = ctx.get_deletion_vector(frag).await?;
                        Ok::<_, Error>((fid, dv))
                    })
                })
                .collect();
            stream::iter(dv_futs)
                .buffer_unordered(concurrency.max(1))
                .try_collect::<Vec<_>>()
                .await?
                .into_iter()
                .filter_map(|(fid, dv)| dv.map(|d| (fid, d)))
                .collect()
        };

        for (fid, mut items) in by_fragment {
            items.sort_unstable_by_key(|&(_, local_off)| local_off);
            let mut mapper = dv_map.get(&fid).cloned().map(OffsetMapper::new);
            for (pos, local_off) in items {
                let mut phys = local_off as u32;
                if let Some(m) = &mut mapper {
                    phys = m.map_offset(phys);
                }
                addresses[pos] = RowAddress::new_from_parts(fid, phys).into();
            }
        }

        Ok((addresses, fragments_by_id))
    }

    /// Create an [`LsmManifestReader`](lance_table::io::manifest_lsm::LsmManifestReader)
    /// bound to this snapshot's object store, base path, and session-level bounded [`SstCache`].
    pub fn lsm_reader(&self) -> lance_table::io::manifest_lsm::LsmManifestReader {
        self.state.lsm_reader_for(self.manifest)
    }

    /// Resolve all live fragments in scan order.
    ///
    /// For Flat manifests this returns the manifest's fragment list immediately with zero I/O.
    /// For Manifest LSM snapshots this lazily materializes and caches the fragment list on demand.
    pub async fn resolve_fragments(&self) -> Result<Arc<Vec<Fragment>>> {
        self.state.resolve_fragments_for(self.manifest).await
    }

    /// Resolve multiple fragments by persisted `id` without hydrating the full
    /// fragment inventory when not already cached.
    #[doc(hidden)]
    pub async fn resolve_fragments_by_ids(&self, ids: &[u64]) -> Result<Vec<Option<Fragment>>> {
        Ok(self
            .load_fragments(ids)
            .await?
            .into_iter()
            .map(|opt| opt.map(Cow::into_owned))
            .collect())
    }

    /// Resolve live fragments to inspect for the sorted deduplicated stable row
    /// IDs in `unique_ids`.
    ///
    /// For unhydrated externalized snapshots, uses conservative directory
    /// bounds without hydrating unrelated SST packs. For Flat and resident
    /// snapshots, delegates to [`Self::resolve_fragments`].
    #[doc(hidden)]
    pub async fn resolve_fragments_for_row_id_lookup(
        &self,
        unique_ids: &[u64],
    ) -> Result<Arc<Vec<Fragment>>> {
        if unique_ids.is_empty() {
            return Ok(Arc::new(Vec::new()));
        }
        let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest) else {
            return Ok(Arc::clone(&self.manifest.fragments));
        };
        if let Some(cached) = lsm.fragments.get() {
            return Ok(Arc::clone(cached));
        }
        let candidates = self
            .lsm_reader()
            .lookup_candidate_fragments_for_row_ids(self.manifest, unique_ids)
            .await?;
        Ok(Arc::new(candidates))
    }

    /// Resolve only the fragments intersecting `[offset, offset + limit)` when
    /// the snapshot layout supports O(log N) prefix-sum offset routing without
    /// hydrating the full inventory. Returns `Ok(None)` for Flat snapshots or
    /// when more than `max_fragments` fragments would be needed.
    #[doc(hidden)]
    pub async fn try_resolve_fragments_for_row_range(
        &self,
        offset: u64,
        limit: u64,
        max_fragments: usize,
    ) -> Result<Option<(Vec<Fragment>, Option<i64>)>> {
        let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest) else {
            return Ok(None);
        };
        if lsm.fragments.get().is_some() {
            return Ok(None);
        }
        let Some(total_rows) = self.manifest.manifest_lsm.as_ref().map(|l| l.visible_rows) else {
            return Ok(None);
        };
        let start = offset.min(total_rows);
        let end = start.saturating_add(limit).min(total_rows);
        if start >= end {
            return Ok(Some((Vec::new(), None)));
        }
        let reader = self.lsm_reader();
        let mut selected = Vec::new();
        let mut cursor = start;
        let mut first_local_offset: Option<i64> = None;
        while cursor < end {
            if selected.len() >= max_fragments {
                return Ok(None);
            }
            let Some((frag, local_vis)) = reader
                .lookup_fragment_by_row_offset(self.manifest, cursor)
                .await?
            else {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("No fragment for row offset {cursor} within {total_rows} visible rows"),
                ));
            };
            if first_local_offset.is_none() {
                first_local_offset = i64::try_from(local_vis).ok();
            }
            let frag_vis = lance_table::io::manifest_lsm::codec::fragment_visible_rows(&frag)?;
            let remaining_in_frag = frag_vis.saturating_sub(local_vis);
            if remaining_in_frag == 0 {
                return Ok(None);
            }
            selected.push(frag);
            cursor = cursor.saturating_add(remaining_in_frag);
        }
        Ok(Some((selected, first_local_offset.filter(|&o| o > 0))))
    }

    /// Stream fragment batches across externalized snapshot packs without
    /// hydrating the full inventory. Returns `Ok(None)` for Flat snapshots.
    #[doc(hidden)]
    pub async fn try_stream_fragment_batches(
        &self,
    ) -> Result<Option<BoxStream<'static, Result<Vec<Fragment>>>>> {
        if !self.is_lsm() {
            return Ok(None);
        }
        let stream = self
            .lsm_reader()
            .stream_fragment_batches(Arc::clone(self.manifest))
            .await?;
        Ok(Some(stream))
    }

    /// Build a detached in-memory flat manifest carrying `fragments`, clearing
    /// any Manifest LSM payload and feature flag bits so the detached view
    /// resolves exactly `fragments`.
    #[doc(hidden)]
    pub fn detached_manifest_with_fragments(&self, fragments: Vec<Fragment>) -> Arc<Manifest> {
        let mut manifest = self.manifest.as_ref().clone();
        manifest.fragments = Arc::new(fragments);
        manifest.manifest_lsm = None;
        manifest.reader_feature_flags &= !FLAG_MANIFEST_LSM;
        manifest.writer_feature_flags &= !FLAG_MANIFEST_LSM;
        Arc::new(manifest)
    }

    /// Return a detached logical manifest with inline `fragments` populated for
    /// callers such as staged transactions that build a `WorkingManifest`.
    #[doc(hidden)]
    pub async fn materialize_working_manifest(&self) -> Result<Arc<Manifest>> {
        if !self.is_lsm() {
            return Ok(Arc::clone(self.manifest));
        }
        let fragments = self.resolve_fragments().await?;
        let mut manifest = (**self.manifest).clone();
        manifest.fragments = fragments;
        manifest.manifest_lsm = None;
        manifest.reader_feature_flags &= !FLAG_MANIFEST_LSM;
        manifest.writer_feature_flags &= !FLAG_MANIFEST_LSM;
        Ok(Arc::new(manifest))
    }

    /// Compute the authoritative field-ID high-water mark for allocating new
    /// field IDs on this snapshot.
    #[doc(hidden)]
    pub async fn max_field_id_for_allocation(
        &self,
        resolved_fragments: Option<&[Fragment]>,
    ) -> Result<i32> {
        if self.manifest.uses_non_reusable_field_ids() || !self.is_lsm() {
            return Ok(self.manifest.max_field_id());
        }
        let schema_max = self.manifest.schema.max_field_id().unwrap_or(-1);
        let frag_max = if let Some(fragments) = resolved_fragments {
            fragments
                .iter()
                .flat_map(|fragment| fragment.referenced_lance_files())
                .flat_map(|file| file.fields.iter().copied())
                .max()
                .unwrap_or(-1)
        } else {
            self.resolve_fragments()
                .await?
                .iter()
                .flat_map(|fragment| fragment.referenced_lance_files())
                .flat_map(|file| file.fields.iter().copied())
                .max()
                .unwrap_or(-1)
        };
        Ok(schema_max.max(frag_max))
    }

    /// Resolve a single fragment by persisted `id`.
    ///
    /// For Manifest LSM snapshots without a materialized fragment list, performs an `O(log N)`
    /// point lookup without downloading the full table fragment set.
    pub async fn resolve_fragment(&self, id: u64) -> Result<Option<Fragment>> {
        Ok(self.load_fragment(id).await?.map(Cow::into_owned))
    }

    /// Resolve readable [`FileFragment`] handles in scan order, supporting both Flat and LSM tables.
    pub async fn resolve_file_fragments(&self) -> Result<Vec<FileFragment>> {
        let fragments = self.resolve_fragments().await?;
        let table = Arc::new(self.to_table());
        Ok(fragments
            .iter()
            .map(|fragment| FileFragment::new(table.clone(), fragment.clone()))
            .collect())
    }

    /// Load all fragments in this snapshot.
    ///
    /// Returns a cloned handle to the snapshot's fragment list without cloning
    /// individual [`Fragment`] entries.
    #[doc(hidden)]
    pub async fn load_all_fragments(&self) -> Result<Arc<Vec<Fragment>>> {
        self.resolve_fragments().await
    }

    pub fn count_fragments(&self) -> usize {
        if !self.is_lsm() {
            self.manifest.fragments.len()
        } else {
            self.manifest
                .manifest_lsm
                .as_ref()
                .map_or(0, |lsm| lsm.total_fragments as usize)
        }
    }

    pub fn fragments(&self) -> &'a Arc<Vec<Fragment>> {
        if !self.is_lsm() {
            return &self.manifest.fragments;
        }
        let (fragments_slot, bitmap_slot) = self.lsm_borrowed_slots();
        if let Some(cached) = fragments_slot.get() {
            return cached;
        }
        if let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest)
            && let Some(cached) = lsm.fragments.get()
        {
            let _ = fragments_slot.set(Arc::clone(cached));
            let res = fragments_slot.get().expect("fragments just initialized");
            if bitmap_slot.get().is_none() {
                let _ = bitmap_slot.set(Arc::new(res.iter().map(|f| f.id as u32).collect()));
            }
            return res;
        }
        let reader = self.state.sync_lsm_reader();
        let manifest = Arc::clone(self.manifest);
        let loaded =
            run_sync_lsm_load(async move { reader.resolve_all_fragments(&manifest).await })
                .unwrap_or_else(|err| {
                    panic!(
                        "failed to load Manifest LSM fragments for version {}: {err}",
                        self.manifest.version
                    )
                });
        let loaded = Arc::new(loaded);
        let _ = fragments_slot.set(Arc::clone(&loaded));
        let cached = fragments_slot.get().expect("fragments just initialized");
        if bitmap_slot.get().is_none() {
            let _ = bitmap_slot.set(Arc::new(cached.iter().map(|f| f.id as u32).collect()));
        }
        cached
    }

    /// Iterate over manifest fragments without allocating data readers.
    pub fn iter_fragments(&self) -> impl Iterator<Item = &'a Fragment> + use<'a> {
        self.fragments().iter()
    }

    /// Resolve the live fragment ID bitmap asynchronously.
    ///
    /// For externalized snapshots this reads `FragmentDomainRoot.live_fragment_ids` plus
    /// `fragment_l0_tail` (only 1-RTT footers on spilled L0 packs) without reading any
    /// fragment leaves.
    pub async fn resolve_fragment_bitmap(&self) -> Result<Arc<RoaringBitmap>> {
        if !self.is_lsm() {
            return if self.state.is_same_manifest(self.manifest) {
                Ok(Arc::clone(&self.state.fragment_bitmap))
            } else {
                Ok(Arc::new(
                    self.manifest
                        .fragments
                        .iter()
                        .map(|fragment| fragment.id as u32)
                        .collect(),
                ))
            };
        }
        let lsm = self
            .state
            .lsm_snapshot_cache_for(self.manifest)
            .expect("LSM manifest has snapshot cache");
        if let Some(cached) = lsm.fragment_bitmap.get() {
            return Ok(Arc::clone(cached));
        }
        let bm = if let Some(frags) = lsm.fragments.get() {
            Arc::new(frags.iter().map(|f| f.id as u32).collect())
        } else {
            Arc::new(
                self.lsm_reader()
                    .resolve_live_fragment_ids(self.manifest)
                    .await?,
            )
        };
        let _ = lsm.fragment_bitmap.set(Arc::clone(&bm));
        Ok(Arc::clone(
            lsm.fragment_bitmap
                .get()
                .expect("fragment bitmap just initialized"),
        ))
    }

    /// Ids of the fragments in this version, loading on first use for
    /// unhydrated Manifest LSM snapshots.
    pub fn fragment_bitmap(&self) -> &'a Arc<RoaringBitmap> {
        if !self.is_lsm() {
            return if self.state.is_same_manifest(self.manifest) {
                &self.state.fragment_bitmap
            } else {
                self.manifest.detached_flat_fragment_bitmap()
            };
        }
        let (fragments_slot, bitmap_slot) = self.lsm_borrowed_slots();
        if let Some(cached) = bitmap_slot.get() {
            return cached;
        }
        if let Some(frags) = fragments_slot.get() {
            let _ = bitmap_slot.set(Arc::new(frags.iter().map(|f| f.id as u32).collect()));
            return bitmap_slot.get().expect("fragment bitmap just initialized");
        }
        if let Some(lsm) = self.state.lsm_snapshot_cache_for(self.manifest)
            && let Some(cached) = lsm.fragment_bitmap.get()
        {
            let _ = bitmap_slot.set(Arc::clone(cached));
            return bitmap_slot.get().expect("fragment bitmap just initialized");
        }
        let reader = self.state.sync_lsm_reader();
        let manifest = Arc::clone(self.manifest);
        let bm =
            run_sync_lsm_load(async move { reader.resolve_live_fragment_ids(&manifest).await })
                .unwrap_or_else(|err| {
                    panic!(
                        "failed to load Manifest LSM fragment bitmap for version {}: {err}",
                        self.manifest.version
                    )
                });
        let _ = bitmap_slot.set(Arc::new(bm));
        bitmap_slot.get().expect("fragment bitmap just initialized")
    }

    /// Ids of the fragments in the active manifest, reusing `state.fragment_bitmap`
    /// when the manifest has not been replaced and computing from `manifest.fragments`
    /// otherwise (or resolving lazily for Manifest LSM snapshots).
    #[doc(hidden)]
    pub fn current_fragment_bitmap(&self) -> Cow<'a, RoaringBitmap> {
        if self.is_lsm() {
            Cow::Borrowed(self.fragment_bitmap().as_ref())
        } else if self.state.is_same_manifest(self.manifest) {
            Cow::Borrowed(self.state.fragment_bitmap.as_ref())
        } else {
            Cow::Owned(
                self.manifest
                    .fragments
                    .iter()
                    .map(|fragment| fragment.id as u32)
                    .collect(),
            )
        }
    }
}

impl Table {
    /// Upgrade a Flat manifest snapshot in place to Manifest LSM (`v -> v + 1`),
    /// preserving the table's existing manifest naming scheme and committing via its
    /// configured [`CommitHandler`].
    ///
    /// Returns `Ok(())` without writing if the table is already in LSM format.
    pub async fn upgrade_manifest_to_lsm(
        &mut self,
        config: Option<lance_table::io::manifest_lsm::LsmConfig>,
    ) -> Result<()> {
        self.upgrade_manifest_to_lsm_with_options(
            config,
            &ManifestBuildConfig::default(),
            CommitHooks::default(),
        )
        .await
    }

    #[doc(hidden)]
    pub async fn upgrade_manifest_to_lsm_with_options(
        &mut self,
        config: Option<lance_table::io::manifest_lsm::LsmConfig>,
        build_config: &ManifestBuildConfig,
        hooks: CommitHooks<'_>,
    ) -> Result<()> {
        if self.manifest.is_lsm() {
            return Ok(());
        }
        // Validate writer eligibility, version chain, and branch before writing any `_meta` object.
        self.state.commit_handler.check_can_commit()?;
        ensure_can_write_manifest(&self.manifest)?;
        let prev_version = self.manifest.version;
        if is_detached_version(prev_version) {
            return Err(Error::invalid_input(format!(
                "cannot upgrade detached version {prev_version} to Manifest LSM"
            )));
        }
        let target_version = prev_version + 1;
        if is_detached_version(target_version) {
            return Err(Error::internal(
                "more than 2^63 versions have been created and so regular version numbers are appearing as 'detached' versions.",
            ));
        }
        self.view().ensure_branch_exists().await?;

        let cfg = config.unwrap_or_default();
        let indices = self.load_index_metadata().await?;

        // Resolve legacy unknown `physical_rows` / `num_deleted_rows` counts before cutover
        // so Manifest LSM receives exact counts per spec.
        let needs_row_count_migration = self.manifest.fragments.iter().any(|f| {
            f.physical_rows.is_none()
                || f.deletion_file
                    .as_ref()
                    .is_some_and(|d| d.num_deleted_rows.is_none())
        });
        let resolved_parent: Cow<'_, Manifest> = if needs_row_count_migration {
            let mut migrated = (*self.manifest).clone();
            migrated.fragments =
                Arc::new(migrate_fragments(self, &self.manifest.fragments, false).await?);
            Cow::Owned(migrated)
        } else {
            Cow::Borrowed(self.manifest.as_ref())
        };

        let now_nanos = build_config
            .timestamp_nanos()
            .unwrap_or_else(|| hooks.timestamp_nanos());
        let mut next_manifest = lance_table::io::manifest_lsm::cutover_flat_to_lsm(
            &self.state.storage,
            &self.state.base,
            resolved_parent.as_ref(),
            indices.as_ref(),
            target_version,
            now_nanos,
            &cfg,
        )
        .await?;
        next_manifest.writer_version = Some(Default::default());

        // Record an explicit maintenance transaction so history readers, concurrent rebases
        // (including keyed idempotent appends and deletes), and lost-ack verification observe
        // a distinct version identity rather than inheriting the preceding commit's record.
        let tx = Transaction::new(
            prev_version,
            Operation::CompactMetadata {
                domain: LsmDomain::Frag,
                from_seq: prev_version,
                to_seq: prev_version,
            },
            None,
        );
        match publish_maintenance_manifest(self, &mut next_manifest, &tx, build_config, hooks)
            .await?
        {
            MaintenanceCommitOutcome::Committed(committed_loc) => {
                self.state
                    .set_manifest(&mut self.manifest, Arc::new(next_manifest), committed_loc);
                Ok(())
            }
            MaintenanceCommitOutcome::Conflict(CommitError::CommitConflict) => {
                Err(Error::commit_conflict_source(
                    next_manifest.version,
                    "concurrent commit conflicted with flat-to-LSM cutover".into(),
                ))
            }
            MaintenanceCommitOutcome::Conflict(CommitError::OtherError(err)) => Err(err),
        }
    }

    /// Run single-domain Watermark Compaction (`Frag` or `Idx`) on a Manifest LSM table,
    /// retrying CAS publication against concurrent appends/deletes without recomputing SSTs
    /// and preserving post-watermark `l0_tail` deltas.
    ///
    /// Returns `Ok(true)` if a compaction commit was published, or `Ok(false)` if there was
    /// nothing to compact or a concurrent compactor/reset invalidated preconditions.
    pub async fn compact_metadata(
        &mut self,
        domain: LsmDomain,
        config: Option<lance_table::io::manifest_lsm::LsmConfig>,
    ) -> Result<bool> {
        self.compact_metadata_with_options(
            domain,
            config,
            &ManifestBuildConfig::default(),
            CommitHooks::default(),
        )
        .await
    }

    #[doc(hidden)]
    pub async fn compact_metadata_with_options(
        &mut self,
        domain: LsmDomain,
        config: Option<lance_table::io::manifest_lsm::LsmConfig>,
        build_config: &ManifestBuildConfig,
        hooks: CommitHooks<'_>,
    ) -> Result<bool> {
        const MAX_COMPACT_CAS_RETRIES: usize = 16;
        if !self.manifest.is_lsm() {
            return Err(Error::invalid_input(
                "compact_metadata requires a Manifest LSM table (FLAG_MANIFEST_LSM)",
            ));
        }
        // Validate writer eligibility, version chain, and branch before planning or writing `_meta`.
        self.state.commit_handler.check_can_commit()?;
        ensure_can_write_manifest(&self.manifest)?;
        if is_detached_version(self.manifest.version) {
            return Err(Error::invalid_input(format!(
                "cannot compact metadata on detached version {}",
                self.manifest.version
            )));
        }
        self.view().ensure_branch_exists().await?;

        let initial_table = self.clone();
        let cfg = config.unwrap_or_default();
        let reader = self.lsm_reader();
        let Some(plan) = lance_table::io::manifest_lsm::plan_domain_compaction(
            &self.state.storage,
            &self.state.base,
            &reader,
            &self.manifest,
            domain,
            &cfg,
        )
        .await?
        else {
            return Ok(false);
        };

        let tx_uuid = uuid::Uuid::new_v4().to_string();
        for attempt in 0..MAX_COMPACT_CAS_RETRIES {
            if attempt > 0 {
                ensure_same_table(&initial_table, &self.manifest)?;
            }
            ensure_can_write_manifest(&self.manifest)?;
            if is_detached_version(self.manifest.version) {
                return Err(Error::internal(format!(
                    "compaction retry resolved detached version {} as latest version",
                    self.manifest.version
                )));
            }
            if is_detached_version(self.manifest.version + 1) {
                return Err(Error::internal(
                    "more than 2^63 versions have been created and so regular version numbers are appearing as 'detached' versions.",
                ));
            }

            let now_nanos = build_config
                .timestamp_nanos()
                .unwrap_or_else(|| hooks.timestamp_nanos());
            let latest_sb = reader.load_superblock(&self.manifest).await?;
            let Some(mut compacted) = lance_table::io::manifest_lsm::build_compacted_manifest(
                &self.state.storage,
                &self.state.base,
                &self.manifest,
                &latest_sb,
                &plan,
                now_nanos,
            )
            .await?
            else {
                return Ok(false);
            };
            compacted.writer_version = Some(Default::default());

            let mut tx = Transaction::new(plan.read_version, plan.to_operation(), None);
            tx.uuid.clone_from(&tx_uuid);
            match publish_maintenance_manifest(self, &mut compacted, &tx, build_config, hooks)
                .await?
            {
                MaintenanceCommitOutcome::Committed(committed_loc) => {
                    self.state
                        .set_manifest(&mut self.manifest, Arc::new(compacted), committed_loc);
                    return Ok(true);
                }
                MaintenanceCommitOutcome::Conflict(CommitError::CommitConflict)
                    if attempt + 1 < MAX_COMPACT_CAS_RETRIES =>
                {
                    self.checkout_latest().await?;
                }
                MaintenanceCommitOutcome::Conflict(CommitError::CommitConflict) => {
                    return Err(Error::commit_conflict_source(
                        compacted.version,
                        format!(
                            "CompactMetadata exceeded {MAX_COMPACT_CAS_RETRIES} CAS retry attempts"
                        )
                        .into(),
                    ));
                }
                MaintenanceCommitOutcome::Conflict(CommitError::OtherError(err)) => {
                    return Err(err);
                }
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
#[cfg(test)]
mod lsm_cache_tests {
    use super::*;
    use std::collections::HashMap;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema as LanceSchema;
    use lance_file::version::ConcreteFileVersion;
    use lance_table::feature_flags::FLAG_MANIFEST_LSM;
    use lance_table::format::{
        DataStorageFormat, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata, pb,
    };
    use lance_table::io::commit::RenameCommitHandler;
    use lance_table::io::manifest_lsm::{LsmManifestReader, SstCache};

    use crate::Table;
    use crate::branch_location::BranchLocation;
    use crate::caches::DSMetadataCache;
    use crate::refs::{BranchIdentifier, Refs};
    use crate::session::TableSession;

    fn test_schema() -> LanceSchema {
        LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
        .unwrap()
    }

    fn pb_frag(id: u64, rows: u64) -> pb::DataFragment {
        pb::DataFragment {
            id,
            physical_rows: rows,
            ..Default::default()
        }
    }

    async fn build_external_sb_manifest(
        store: &Storage,
        base: &Path,
        version: u64,
        frag_ids: &[u64],
        fixed_rel_path: Option<&str>,
    ) -> Arc<Manifest> {
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: version,
                inline_fragments: frag_ids.iter().map(|&id| pb_frag(id, 10)).collect(),
                ..Default::default()
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: version,
                ..Default::default()
            }),
        };
        let rel = fixed_rel_path
            .map(ToString::to_string)
            .unwrap_or_else(|| format!("_meta/sb/v{version}.sb"));
        let mut bytes = Vec::new();
        prost::Message::encode(&sb, &mut bytes).unwrap();
        let full_path = rel.split('/').fold(base.clone(), |p, seg| p.join(seg));
        store.put(&full_path, &bytes).await.unwrap();
        let sb_ref = pb::RelativeObjectRef {
            relative_path: rel,
            file_size_bytes: bytes.len() as u64,
            base_id: None,
        };
        let mut manifest = Manifest::new(
            test_schema(),
            Arc::new(Vec::new()),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        manifest.version = version;
        manifest.max_fragment_id = frag_ids.iter().copied().max().map(|id| id as u32);
        manifest.next_row_id = frag_ids.len() as u64 * 10;
        manifest.reader_feature_flags = FLAG_MANIFEST_LSM;
        manifest.writer_feature_flags = FLAG_MANIFEST_LSM;
        manifest.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: frag_ids.len() as u64,
            total_rows: frag_ids.len() as u64 * 10,
            visible_rows: frag_ids.len() as u64 * 10,
            superblock: LsmSuperblockLocation::External(sb_ref),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        }));
        Arc::new(manifest)
    }

    fn make_table(
        store: Arc<Storage>,
        base: Path,
        uri: &str,
        manifest: Arc<Manifest>,
        session: Arc<TableSession>,
    ) -> Table {
        let commit_handler: Arc<dyn lance_table::io::commit::CommitHandler> =
            Arc::new(RenameCommitHandler);
        let branch_id = Arc::new(BranchIdentifier::main());
        let manifest_location = ManifestLocation {
            version: manifest.version,
            path: base
                .clone()
                .join("_versions")
                .join(format!("{}.manifest", manifest.version)),
            size: None,
            naming_scheme: lance_table::io::commit::ManifestNamingScheme::V2,
            e_tag: None,
            identity: None,
            last_modified: None,
        };
        let state = TableState::new(
            Arc::clone(&store),
            base.clone(),
            uri.to_string(),
            &manifest,
            manifest_location,
            Arc::clone(&session),
            Arc::new(DSMetadataCache::no_cache()),
            Arc::clone(&commit_handler),
            branch_id,
            None,
            None,
            None,
        );
        let refs = Refs::new(
            store,
            commit_handler,
            BranchLocation {
                path: base,
                uri: uri.to_string(),
                branch: None,
            },
        );
        Table::from_parts(state, manifest, refs)
    }

    #[tokio::test]
    async fn two_roots_same_version_and_relative_path_do_not_collide() {
        let (store, root) = Storage::from_uri("memory://lsm-two-roots").await.unwrap();
        let root_a = root.clone().join("table_a");
        let root_b = root.clone().join("table_b");
        let shared_rel_sb = "_meta/sb/shared_v2.sb";

        let manifest_a =
            build_external_sb_manifest(&store, &root_a, 2, &[10, 11], Some(shared_rel_sb)).await;
        let manifest_b =
            build_external_sb_manifest(&store, &root_b, 2, &[20, 21, 22], Some(shared_rel_sb))
                .await;

        let shared_session =
            Arc::new(TableSession::default().with_lsm_sst_cache(Arc::new(SstCache::default())));
        let table_a = make_table(
            Arc::clone(&store),
            root_a.clone(),
            "memory://lsm-two-roots/table_a",
            Arc::clone(&manifest_a),
            Arc::clone(&shared_session),
        );
        let table_b = make_table(
            Arc::clone(&store),
            root_b.clone(),
            "memory://lsm-two-roots/table_b",
            Arc::clone(&manifest_b),
            Arc::clone(&shared_session),
        );

        let frags_a = table_a.resolve_fragments().await.unwrap();
        let frags_b = table_b.resolve_fragments().await.unwrap();
        assert_eq!(
            frags_a.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![10, 11]
        );
        assert_eq!(
            frags_b.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![20, 21, 22]
        );
        assert_eq!(
            table_a
                .view()
                .fragments()
                .iter()
                .map(|f| f.id)
                .collect::<Vec<_>>(),
            vec![10, 11]
        );
        assert_eq!(
            table_b
                .view()
                .fragments()
                .iter()
                .map(|f| f.id)
                .collect::<Vec<_>>(),
            vec![20, 21, 22]
        );

        // Even if a snapshot superblock memo from root A is attached to a reader for root B
        // with the exact same (version=2, relative_path="_meta/sb/shared_v2.sb"), root B must
        // reject the mismatched base and load root B's own superblock.
        let active_a = table_a.state.lsm_active.as_ref().unwrap();
        let reader_b_with_a_memo = LsmManifestReader::with_cache(
            Arc::clone(&store),
            root_b.clone(),
            Arc::clone(shared_session.lsm_sst_cache()),
        )
        .with_snapshot_cache(
            active_a.backend.clone(),
            active_a.base.clone(),
            active_a.manifest_version,
            active_a.external_sb_path.clone(),
            Arc::clone(&active_a.superblock),
            Arc::clone(&active_a.read_cache),
        );
        let resolved_b = reader_b_with_a_memo
            .resolve_all_fragments(&manifest_b)
            .await
            .unwrap();
        assert_eq!(
            resolved_b.iter().map(|f| f.id).collect::<Vec<_>>(),
            vec![20, 21, 22]
        );
    }

    #[tokio::test]
    async fn repeated_lsm_manifest_swaps_keep_bounded_retention() {
        let (store, base) = Storage::from_uri("memory://lsm-bounded-swaps")
            .await
            .unwrap();
        let session = Arc::new(TableSession::default());
        let initial = build_external_sb_manifest(&store, &base, 1, &[0], None).await;
        let mut table = make_table(
            Arc::clone(&store),
            base.clone(),
            "memory://lsm-bounded-swaps",
            initial,
            session,
        );

        let mut dropped_weaks = Vec::new();
        for i in 2..=66u64 {
            let next = build_external_sb_manifest(&store, &base, i, &[i, i + 1000], None).await;
            let weak = Arc::downgrade(&next);
            table.manifest = next;
            let frags = table.resolve_fragments().await.unwrap();
            assert_eq!(
                frags.iter().map(|f| f.id).collect::<Vec<_>>(),
                vec![i, i + 1000]
            );
            assert_eq!(
                table
                    .view()
                    .fragments()
                    .iter()
                    .map(|f| f.id)
                    .collect::<Vec<_>>(),
                vec![i, i + 1000]
            );
            assert!(
                table.state.lsm_runtime_cache_len() <= MAX_CACHED_LSM_SNAPSHOTS,
                "runtime LSM cache must stay bounded (got {})",
                table.state.lsm_runtime_cache_len()
            );
            if i < 66 {
                dropped_weaks.push(weak);
            }
        }
        // Every previously swapped-out manifest must have zero retained strong references.
        assert!(
            dropped_weaks.iter().all(|w| w.strong_count() == 0),
            "swapped-out LSM manifests must not be retained by TableState"
        );
        assert!(table.state.lsm_runtime_cache_len() <= MAX_CACHED_LSM_SNAPSHOTS);
    }

    #[test]
    fn sync_lsm_loading_works_on_current_thread_and_single_worker_runtimes() {
        for single_thread in [true, false] {
            let rt = if single_thread {
                tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap()
            } else {
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap()
            };
            rt.block_on(async {
                let (store, base) = Storage::from_uri("memory://lsm-sync-rt").await.unwrap();
                let manifest = build_external_sb_manifest(&store, &base, 2, &[5, 9], None).await;
                let table = make_table(
                    store,
                    base,
                    "memory://lsm-sync-rt",
                    manifest,
                    Arc::new(TableSession::default()),
                );
                assert_eq!(table.view().fragments().len(), 2);
                assert_eq!(table.view().fragment_bitmap().len(), 2);
                assert_eq!(table.view().load_fragment_sync(9).unwrap().id, 9);
                assert!(table.view().load_fragment_sync(999).is_none());
            });
        }
    }
}
