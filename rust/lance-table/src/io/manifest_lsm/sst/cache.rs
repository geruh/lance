// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Bounded in-memory caches and read diagnostics for Manifest LSM SST objects.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use arrow_array::RecordBatch;
use lance_core::deepsize::DeepSizeOf;
use lance_io::storage::{BackendIdentity, Path, Storage};
use prost::Message;
use roaring::RoaringBitmap;

use crate::format::pb;

use super::super::codec::LayoutDictResolver;
use super::{
    DEFAULT_LEAF_PAGE_CACHE_ENTRIES, DEFAULT_SST_CACHE_BYTES, DEFAULT_SST_META_CACHE_ENTRIES,
    DEFAULT_SUPERBLOCK_CACHE_ENTRIES,
};

/// Per-pool statistics snapshot for [`SstCache`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SstCachePoolStats {
    pub entries: usize,
    pub budget_bytes: usize,
    pub used_bytes: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub bytes_inserted: u64,
    pub bytes_evicted: u64,
    pub bytes_invalidated: u64,
    pub oversized_skips: u64,
}

/// Aggregate statistics snapshot across all [`SstCache`] pools.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SstCacheStats {
    pub total_budget_bytes: usize,
    pub total_used_bytes: usize,
    pub total_entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub bytes_inserted: u64,
    pub bytes_evicted: u64,
    pub bytes_invalidated: u64,
    pub oversized_skips: u64,
    pub ipc_decodes: u64,
    pub pack_dicts: SstCachePoolStats,
    pub frag_delta_meta: SstCachePoolStats,
    pub idx_meta: SstCachePoolStats,
    pub superblocks: SstCachePoolStats,
    pub leaf_pages: SstCachePoolStats,
}

impl SstCacheStats {
    pub fn hit_rate(&self) -> f64 {
        let total = self.hits + self.misses;
        if total == 0 {
            0.0
        } else {
            self.hits as f64 / total as f64
        }
    }
}

struct LruEntry<V> {
    val: V,
    tick: u64,
    weight: usize,
    protected: bool,
}

fn lru_entry_overhead<K, V>() -> usize {
    let hash_slot = size_of::<K>() + size_of::<LruEntry<V>>() + 1;
    let hash_bytes = hash_slot + hash_slot / 7;
    let btree_bytes = size_of::<u64>() + size_of::<K>() + 24;
    hash_bytes + btree_bytes
}

/// Bounded scan-resistant segmented LRU (SLRU) map with entry and decoded-byte limits.
pub(super) struct BoundedLru<K, V> {
    max_entries: usize,
    budget: usize,
    protected_budget: usize,
    pub(super) used: usize,
    protected_used: usize,
    tick: u64,
    entries: HashMap<K, LruEntry<V>>,
    probationary: BTreeMap<u64, K>,
    protected: BTreeMap<u64, K>,
    hits: u64,
    misses: u64,
    evictions: u64,
    bytes_inserted: u64,
    bytes_evicted: u64,
    bytes_invalidated: u64,
    oversized_skips: u64,
}

impl<K: Eq + Hash + Clone, V: Clone> BoundedLru<K, V> {
    #[allow(dead_code)]
    #[cfg(test)]
    pub(super) fn new(max_entries: usize, budget: usize) -> Self {
        Self::with_protected_ratio(max_entries, budget, 0)
    }

    fn with_protected_ratio(max_entries: usize, budget: usize, protected_percent: usize) -> Self {
        let protected_budget = budget.saturating_mul(protected_percent) / 100;
        Self {
            max_entries,
            budget,
            protected_budget,
            used: 0,
            protected_used: 0,
            tick: 0,
            entries: HashMap::new(),
            probationary: BTreeMap::new(),
            protected: BTreeMap::new(),
            hits: 0,
            misses: 0,
            evictions: 0,
            bytes_inserted: 0,
            bytes_evicted: 0,
            bytes_invalidated: 0,
            oversized_skips: 0,
        }
    }

    pub(super) fn get(&mut self, key: &K) -> Option<V> {
        let Some(entry) = self.entries.get_mut(key) else {
            self.misses += 1;
            return None;
        };
        self.hits += 1;
        let old_tick = entry.tick;
        let weight = entry.weight;
        let was_protected = entry.protected;
        self.tick = self.tick.wrapping_add(1);
        let new_tick = self.tick;
        entry.tick = new_tick;
        let val = entry.val.clone();

        if was_protected {
            self.protected.remove(&old_tick);
            self.protected.insert(new_tick, key.clone());
        } else if self.protected_budget > 0 && weight <= self.protected_budget {
            self.probationary.remove(&old_tick);
            entry.protected = true;
            self.protected_used += weight;
            self.protected.insert(new_tick, key.clone());
            self.demote_protected_to_budget();
        } else {
            self.probationary.remove(&old_tick);
            self.probationary.insert(new_tick, key.clone());
        }
        Some(val)
    }

    fn demote_protected_to_budget(&mut self) {
        while self.protected_used > self.protected_budget {
            let Some((&oldest_tick, oldest_key)) = self.protected.iter().next() else {
                break;
            };
            let oldest_key = oldest_key.clone();
            self.protected.remove(&oldest_tick);
            if let Some(demoted) = self.entries.get_mut(&oldest_key) {
                demoted.protected = false;
                self.protected_used = self.protected_used.saturating_sub(demoted.weight);
                self.tick = self.tick.wrapping_add(1);
                demoted.tick = self.tick;
                self.probationary.insert(demoted.tick, oldest_key);
            }
        }
    }

    fn evict_one(&mut self) -> bool {
        let target = if let Some((&tick, key)) = self.probationary.iter().next() {
            Some((false, tick, key.clone()))
        } else {
            self.protected
                .iter()
                .next()
                .map(|(&tick, key)| (true, tick, key.clone()))
        };
        let Some((from_protected, tick, key)) = target else {
            return false;
        };
        if from_protected {
            self.protected.remove(&tick);
        } else {
            self.probationary.remove(&tick);
        }
        if let Some(old) = self.entries.remove(&key) {
            self.used = self.used.saturating_sub(old.weight);
            if old.protected {
                self.protected_used = self.protected_used.saturating_sub(old.weight);
            }
            self.evictions += 1;
            self.bytes_evicted += old.weight as u64;
        }
        true
    }

    pub(super) fn insert(&mut self, key: K, val: V, weight: usize) {
        let weight = weight.saturating_add(lru_entry_overhead::<K, V>());
        if self.max_entries == 0 || self.budget == 0 || weight > self.budget {
            self.oversized_skips += 1;
            return;
        }
        let was_protected = if let Some(old) = self.entries.remove(&key) {
            if old.protected {
                self.protected.remove(&old.tick);
                self.protected_used = self.protected_used.saturating_sub(old.weight);
            } else {
                self.probationary.remove(&old.tick);
            }
            self.used = self.used.saturating_sub(old.weight);
            self.bytes_invalidated += old.weight as u64;
            old.protected
        } else {
            false
        };
        while (self.entries.len() >= self.max_entries
            || self.used.saturating_add(weight) > self.budget)
            && !self.entries.is_empty()
        {
            if !self.evict_one() {
                break;
            }
        }
        self.tick = self.tick.wrapping_add(1);
        let tick = self.tick;
        self.used += weight;
        self.bytes_inserted += weight as u64;
        let keep_protected =
            was_protected && self.protected_used.saturating_add(weight) <= self.protected_budget;
        if keep_protected {
            self.protected_used += weight;
            self.protected.insert(tick, key.clone());
        } else {
            self.probationary.insert(tick, key.clone());
        }
        self.entries.insert(
            key,
            LruEntry {
                val,
                tick,
                weight,
                protected: keep_protected,
            },
        );
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
        self.probationary.clear();
        self.protected.clear();
        self.used = 0;
        self.protected_used = 0;
    }

    pub(super) fn reset_stats(&mut self) {
        self.hits = 0;
        self.misses = 0;
        self.evictions = 0;
        self.bytes_inserted = 0;
        self.bytes_evicted = 0;
        self.bytes_invalidated = 0;
        self.oversized_skips = 0;
    }

    #[allow(dead_code)]
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    fn stats(&self) -> SstCachePoolStats {
        SstCachePoolStats {
            entries: self.entries.len(),
            budget_bytes: self.budget,
            used_bytes: self.used,
            hits: self.hits,
            misses: self.misses,
            evictions: self.evictions,
            bytes_inserted: self.bytes_inserted,
            bytes_evicted: self.bytes_evicted,
            bytes_invalidated: self.bytes_invalidated,
            oversized_skips: self.oversized_skips,
        }
    }
}

/// Decoded footer metadata cached for a fragment delta pack (L1 partition or spilled L0).
#[derive(Debug, Clone)]
pub struct CachedFragmentDeltaMeta {
    pub layout_dict: Arc<LayoutDictResolver>,
    pub has_dictionary: bool,
    pub entries: Vec<pb::FragmentDeltaLeafEntry>,
    pub removed_fragment_ids: RoaringBitmap,
    pub frag_filter: Option<RoaringBitmap>,
}

impl CachedFragmentDeltaMeta {
    pub fn approx_bytes(&self) -> usize {
        self.layout_dict.approx_bytes()
            + self.entries.len() * std::mem::size_of::<pb::FragmentDeltaLeafEntry>()
            + self.removed_fragment_ids.serialized_size()
            + self
                .frag_filter
                .as_ref()
                .map_or(0, RoaringBitmap::serialized_size)
    }
}

/// Decoded footer metadata cached for an index pack (L2 base, L1 delta, or spilled L0).
#[derive(Debug, Clone)]
pub struct CachedIndexMeta {
    pub entries: Vec<pb::IndexLeafEntry>,
}

impl CachedIndexMeta {
    pub fn approx_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|e| std::mem::size_of::<pb::IndexLeafEntry>() + e.min_key.len() + e.max_key.len())
            .sum()
    }
}

/// Snapshot of runtime read diagnostics collected across an [`SstCache`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LsmReadDiagnosticsSnapshot {
    pub superblock_hits: u64,
    pub superblock_misses: u64,
    pub sst_meta_hits: u64,
    pub sst_meta_misses: u64,
    pub pack_dict_hits: u64,
    pub pack_dict_misses: u64,
    pub leaf_hits: u64,
    pub leaf_misses: u64,
    pub ipc_decodes: u64,
    pub whole_pack_reads: u64,
    pub range_reads: u64,
    pub range_bytes: u64,
    pub whole_pack_bytes: u64,
}

#[derive(Debug, Default)]
pub struct LsmReadDiagnostics {
    pub superblock_hits: AtomicU64,
    pub superblock_misses: AtomicU64,
    pub sst_meta_hits: AtomicU64,
    pub sst_meta_misses: AtomicU64,
    pub pack_dict_hits: AtomicU64,
    pub pack_dict_misses: AtomicU64,
    pub leaf_hits: AtomicU64,
    pub leaf_misses: AtomicU64,
    pub ipc_decodes: AtomicU64,
    pub whole_pack_reads: AtomicU64,
    pub range_reads: AtomicU64,
    pub range_bytes: AtomicU64,
    pub whole_pack_bytes: AtomicU64,
}

impl LsmReadDiagnostics {
    pub fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> LsmReadDiagnosticsSnapshot {
        LsmReadDiagnosticsSnapshot {
            superblock_hits: self.superblock_hits.load(Ordering::Relaxed),
            superblock_misses: self.superblock_misses.load(Ordering::Relaxed),
            sst_meta_hits: self.sst_meta_hits.load(Ordering::Relaxed),
            sst_meta_misses: self.sst_meta_misses.load(Ordering::Relaxed),
            pack_dict_hits: self.pack_dict_hits.load(Ordering::Relaxed),
            pack_dict_misses: self.pack_dict_misses.load(Ordering::Relaxed),
            leaf_hits: self.leaf_hits.load(Ordering::Relaxed),
            leaf_misses: self.leaf_misses.load(Ordering::Relaxed),
            ipc_decodes: self.ipc_decodes.load(Ordering::Relaxed),
            whole_pack_reads: self.whole_pack_reads.load(Ordering::Relaxed),
            range_reads: self.range_reads.load(Ordering::Relaxed),
            range_bytes: self.range_bytes.load(Ordering::Relaxed),
            whole_pack_bytes: self.whole_pack_bytes.load(Ordering::Relaxed),
        }
    }

    pub fn reset(&self) {
        self.superblock_hits.store(0, Ordering::Relaxed);
        self.superblock_misses.store(0, Ordering::Relaxed);
        self.sst_meta_hits.store(0, Ordering::Relaxed);
        self.sst_meta_misses.store(0, Ordering::Relaxed);
        self.pack_dict_hits.store(0, Ordering::Relaxed);
        self.pack_dict_misses.store(0, Ordering::Relaxed);
        self.leaf_hits.store(0, Ordering::Relaxed);
        self.leaf_misses.store(0, Ordering::Relaxed);
        self.ipc_decodes.store(0, Ordering::Relaxed);
        self.whole_pack_reads.store(0, Ordering::Relaxed);
        self.range_reads.store(0, Ordering::Relaxed);
        self.range_bytes.store(0, Ordering::Relaxed);
        self.whole_pack_bytes.store(0, Ordering::Relaxed);
    }
}

/// Stable identifier scoping cache entries to one [`Storage`] backend instance.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StoreScopeKey {
    store_id: u64,
    path: String,
}

struct BackendRegistryEntry {
    id: u64,
    identity: BackendIdentity,
}

#[derive(Default)]
struct BackendRegistry {
    next_id: u64,
    entries: Vec<BackendRegistryEntry>,
}

impl BackendRegistry {
    fn id_for(&mut self, store: &Storage) -> u64 {
        let identity = store.backend_identity();
        self.entries.retain(|e| e.identity.is_alive());
        if let Some(found) = self.entries.iter().find(|e| e.identity.ptr_eq(&identity)) {
            return found.id;
        }
        self.next_id += 1;
        let id = self.next_id;
        self.entries.push(BackendRegistryEntry { id, identity });
        id
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LeafCacheKey {
    pack: StoreScopeKey,
    offset: u64,
    length: u32,
}

struct CachePools {
    pack_dicts: BoundedLru<StoreScopeKey, Arc<LayoutDictResolver>>,
    frag_delta_meta: BoundedLru<StoreScopeKey, Arc<CachedFragmentDeltaMeta>>,
    idx_meta: BoundedLru<StoreScopeKey, Arc<CachedIndexMeta>>,
    superblocks: BoundedLru<StoreScopeKey, Arc<pb::LsmSuperblock>>,
    leaf_pages: BoundedLru<LeafCacheKey, Arc<RecordBatch>>,
    backends: BackendRegistry,
}

/// Thread-safe, byte-bounded in-memory cache for Manifest LSM immutable `_meta/` objects.
#[derive(Clone)]
pub struct SstCache {
    pools: Arc<Mutex<CachePools>>,
    in_flight: Arc<Mutex<HashMap<StoreScopeKey, Weak<tokio::sync::Mutex<()>>>>>,
    in_flight_ranges: Arc<Mutex<HashMap<LeafCacheKey, Weak<tokio::sync::Mutex<()>>>>>,
    diag: Arc<LsmReadDiagnostics>,
    total_budget: usize,
}

impl std::fmt::Debug for SstCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SstCache")
            .field("total_budget", &self.total_budget)
            .finish()
    }
}

impl DeepSizeOf for SstCache {
    fn deep_size_of_children(&self, _context: &mut lance_core::deepsize::Context) -> usize {
        self.stats().total_used_bytes
    }
}

impl Default for SstCache {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_SST_CACHE_BYTES)
    }
}

impl SstCache {
    /// Create a cache with the given total byte budget across all pools.
    pub fn with_capacity(total_budget_bytes: usize) -> Self {
        let dict_budget = total_budget_bytes / 10;
        let delta_meta_budget = total_budget_bytes / 10;
        let idx_meta_budget = total_budget_bytes / 20;
        let sb_budget = total_budget_bytes / 10;
        let leaf_budget = total_budget_bytes
            .saturating_sub(dict_budget + delta_meta_budget + idx_meta_budget + sb_budget);

        Self {
            pools: Arc::new(Mutex::new(CachePools {
                pack_dicts: BoundedLru::with_protected_ratio(
                    DEFAULT_SST_META_CACHE_ENTRIES,
                    dict_budget,
                    50,
                ),
                frag_delta_meta: BoundedLru::with_protected_ratio(
                    DEFAULT_SST_META_CACHE_ENTRIES,
                    delta_meta_budget,
                    50,
                ),
                idx_meta: BoundedLru::with_protected_ratio(
                    DEFAULT_SST_META_CACHE_ENTRIES,
                    idx_meta_budget,
                    50,
                ),
                superblocks: BoundedLru::with_protected_ratio(
                    DEFAULT_SUPERBLOCK_CACHE_ENTRIES,
                    sb_budget,
                    50,
                ),
                leaf_pages: BoundedLru::with_protected_ratio(
                    DEFAULT_LEAF_PAGE_CACHE_ENTRIES,
                    leaf_budget,
                    60,
                ),
                backends: BackendRegistry::default(),
            })),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            in_flight_ranges: Arc::new(Mutex::new(HashMap::new())),
            diag: Arc::new(LsmReadDiagnostics::default()),
            total_budget: total_budget_bytes,
        }
    }

    /// Return a clone sharing the in-memory cache pools and diagnostics with
    /// fresh single-flight lock tables, so synchronous fallback loads never
    /// wait on an async task paused on the caller's thread.
    pub fn detached_in_flight(&self) -> Self {
        Self {
            pools: Arc::clone(&self.pools),
            in_flight: Arc::new(Mutex::new(HashMap::new())),
            in_flight_ranges: Arc::new(Mutex::new(HashMap::new())),
            diag: Arc::clone(&self.diag),
            total_budget: self.total_budget,
        }
    }

    /// Return a per-object single-flight lock to coalesce concurrent cold reads of the same SST.
    pub fn pack_load_lock(&self, key: &StoreScopeKey) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(key).and_then(Weak::upgrade) {
            return existing;
        }
        if guard.len() > 256 {
            guard.retain(|_, v| v.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        guard.insert(key.clone(), Arc::downgrade(&lock));
        lock
    }

    /// Return a per-range single-flight lock so concurrent reads of the same `(path, offset, length)`
    /// coalesce into one storage GET while distinct ranges in the same pack stay parallel.
    pub fn range_load_lock(
        &self,
        pack: &StoreScopeKey,
        offset: u64,
        length: u32,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let key = LeafCacheKey {
            pack: pack.clone(),
            offset,
            length,
        };
        let mut guard = self
            .in_flight_ranges
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(&key).and_then(Weak::upgrade) {
            return existing;
        }
        if guard.len() > 512 {
            guard.retain(|_, v| v.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        guard.insert(key, Arc::downgrade(&lock));
        lock
    }

    /// Return a cheap clone sharing the underlying cache pools and diagnostics.
    pub fn shared(&self) -> Self {
        self.clone()
    }

    /// Reference to the runtime read diagnostics counters.
    pub fn diagnostics(&self) -> &Arc<LsmReadDiagnostics> {
        &self.diag
    }

    /// Clear all cached entries across all pools.
    pub fn clear(&self) {
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.pack_dicts.clear();
        guard.frag_delta_meta.clear();
        guard.idx_meta.clear();
        guard.superblocks.clear();
        guard.leaf_pages.clear();
    }

    /// Reset diagnostic and pool hit/miss/eviction counters without clearing entries.
    pub fn reset_stats(&self) {
        self.diag.reset();
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.pack_dicts.reset_stats();
        guard.frag_delta_meta.reset_stats();
        guard.idx_meta.reset_stats();
        guard.superblocks.reset_stats();
        guard.leaf_pages.reset_stats();
    }

    /// Snapshot current pool usage and hit/miss statistics.
    pub fn stats(&self) -> SstCacheStats {
        let guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let pack_dicts = guard.pack_dicts.stats();
        let frag_delta_meta = guard.frag_delta_meta.stats();
        let idx_meta = guard.idx_meta.stats();
        let superblocks = guard.superblocks.stats();
        let leaf_pages = guard.leaf_pages.stats();
        let all = [
            &pack_dicts,
            &frag_delta_meta,
            &idx_meta,
            &superblocks,
            &leaf_pages,
        ];
        SstCacheStats {
            total_budget_bytes: self.total_budget,
            total_used_bytes: all.iter().map(|s| s.used_bytes).sum(),
            total_entries: all.iter().map(|s| s.entries).sum(),
            hits: all.iter().map(|s| s.hits).sum(),
            misses: all.iter().map(|s| s.misses).sum(),
            evictions: all.iter().map(|s| s.evictions).sum(),
            bytes_inserted: all.iter().map(|s| s.bytes_inserted).sum(),
            bytes_evicted: all.iter().map(|s| s.bytes_evicted).sum(),
            bytes_invalidated: all.iter().map(|s| s.bytes_invalidated).sum(),
            oversized_skips: all.iter().map(|s| s.oversized_skips).sum(),
            ipc_decodes: self.diag.ipc_decodes.load(Ordering::Relaxed),
            pack_dicts,
            frag_delta_meta,
            idx_meta,
            superblocks,
            leaf_pages,
        }
    }

    pub fn scope_key(&self, store: &Storage, path: &Path) -> StoreScopeKey {
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let store_id = guard.backends.id_for(store);
        StoreScopeKey {
            store_id,
            path: path.as_ref().to_string(),
        }
    }

    pub fn get_superblock(&self, key: &StoreScopeKey) -> Option<Arc<pb::LsmSuperblock>> {
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let hit = guard.superblocks.get(key);
        if hit.is_some() {
            LsmReadDiagnostics::inc(&self.diag.superblock_hits);
        } else {
            LsmReadDiagnostics::inc(&self.diag.superblock_misses);
        }
        hit
    }

    pub fn insert_superblock(&self, key: StoreScopeKey, sb: Arc<pb::LsmSuperblock>) {
        let weight = sb.encoded_len().max(64);
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.superblocks.insert(key, sb, weight);
    }

    pub fn get_pack_dict(&self, key: &StoreScopeKey) -> Option<Arc<LayoutDictResolver>> {
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let hit = guard.pack_dicts.get(key);
        if hit.is_some() {
            LsmReadDiagnostics::inc(&self.diag.pack_dict_hits);
        } else {
            LsmReadDiagnostics::inc(&self.diag.pack_dict_misses);
        }
        hit
    }

    pub fn insert_pack_dict(&self, key: StoreScopeKey, dict: Arc<LayoutDictResolver>) {
        let weight = dict.approx_bytes().max(64);
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.pack_dicts.insert(key, dict, weight);
    }

    pub fn get_frag_delta_meta(&self, key: &StoreScopeKey) -> Option<Arc<CachedFragmentDeltaMeta>> {
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let hit = guard.frag_delta_meta.get(key);
        if hit.is_some() {
            LsmReadDiagnostics::inc(&self.diag.sst_meta_hits);
        } else {
            LsmReadDiagnostics::inc(&self.diag.sst_meta_misses);
        }
        hit
    }

    pub fn insert_frag_delta_meta(&self, key: StoreScopeKey, meta: Arc<CachedFragmentDeltaMeta>) {
        let weight = meta.approx_bytes().max(64);
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.frag_delta_meta.insert(key, meta, weight);
    }

    pub fn get_idx_meta(&self, key: &StoreScopeKey) -> Option<Arc<CachedIndexMeta>> {
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let hit = guard.idx_meta.get(key);
        if hit.is_some() {
            LsmReadDiagnostics::inc(&self.diag.sst_meta_hits);
        } else {
            LsmReadDiagnostics::inc(&self.diag.sst_meta_misses);
        }
        hit
    }

    pub fn insert_idx_meta(&self, key: StoreScopeKey, meta: Arc<CachedIndexMeta>) {
        let weight = meta.approx_bytes().max(64);
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.idx_meta.insert(key, meta, weight);
    }

    pub fn get_leaf(
        &self,
        pack: &StoreScopeKey,
        offset: u64,
        length: u32,
    ) -> Option<Arc<RecordBatch>> {
        let key = LeafCacheKey {
            pack: pack.clone(),
            offset,
            length,
        };
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        let hit = guard.leaf_pages.get(&key);
        if hit.is_some() {
            LsmReadDiagnostics::inc(&self.diag.leaf_hits);
        } else {
            LsmReadDiagnostics::inc(&self.diag.leaf_misses);
        }
        hit
    }

    pub fn insert_leaf(
        &self,
        pack: StoreScopeKey,
        offset: u64,
        length: u32,
        batch: Arc<RecordBatch>,
    ) {
        let weight = batch.get_array_memory_size().max(64);
        let key = LeafCacheKey {
            pack,
            offset,
            length,
        };
        let mut guard = self.pools.lock().unwrap_or_else(|e| e.into_inner());
        guard.leaf_pages.insert(key, batch, weight);
    }
}

#[derive(Clone, Copy, Default)]
pub struct SstReadCaches<'a> {
    pub session: Option<&'a SstCache>,
    pub snapshot: Option<&'a SstCache>,
}

impl<'a> SstReadCaches<'a> {
    pub fn new(session: Option<&'a SstCache>, snapshot: Option<&'a SstCache>) -> Self {
        Self { session, snapshot }
    }

    pub fn diagnostics(&self) -> Option<&Arc<LsmReadDiagnostics>> {
        self.session.map(SstCache::diagnostics)
    }

    pub fn pack_load_lock(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<tokio::sync::Mutex<()>>> {
        let lock_cache = self.snapshot.or(self.session)?;
        let key = lock_cache.scope_key(store, path);
        Some(lock_cache.pack_load_lock(&key))
    }

    pub fn range_load_lock(
        &self,
        store: &Storage,
        path: &Path,
        offset: u64,
        length: u32,
    ) -> Option<Arc<tokio::sync::Mutex<()>>> {
        let lock_cache = self.snapshot.or(self.session)?;
        let key = lock_cache.scope_key(store, path);
        Some(lock_cache.range_load_lock(&key, offset, length))
    }

    pub fn get_snapshot_pack_dict(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<LayoutDictResolver>> {
        let snap = self.snapshot?;
        let key = snap.scope_key(store, path);
        snap.get_pack_dict(&key)
    }

    pub fn get_session_pack_dict(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<LayoutDictResolver>> {
        let sess = self.session?;
        let key = sess.scope_key(store, path);
        let hit = sess.get_pack_dict(&key)?;
        if let Some(snap) = self.snapshot {
            let skey = snap.scope_key(store, path);
            snap.insert_pack_dict(skey, Arc::clone(&hit));
        }
        Some(hit)
    }

    pub fn get_pack_dict(&self, store: &Storage, path: &Path) -> Option<Arc<LayoutDictResolver>> {
        self.get_snapshot_pack_dict(store, path)
            .or_else(|| self.get_session_pack_dict(store, path))
    }

    pub fn insert_pack_dict(&self, store: &Storage, path: &Path, dict: Arc<LayoutDictResolver>) {
        if let Some(sess) = self.session {
            let key = sess.scope_key(store, path);
            sess.insert_pack_dict(key, Arc::clone(&dict));
        }
        if let Some(snap) = self.snapshot {
            let key = snap.scope_key(store, path);
            snap.insert_pack_dict(key, dict);
        }
    }

    pub fn get_snapshot_frag_delta_meta(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<CachedFragmentDeltaMeta>> {
        let snap = self.snapshot?;
        let key = snap.scope_key(store, path);
        snap.get_frag_delta_meta(&key)
    }

    pub fn get_session_frag_delta_meta(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<CachedFragmentDeltaMeta>> {
        let sess = self.session?;
        let key = sess.scope_key(store, path);
        let hit = sess.get_frag_delta_meta(&key)?;
        if let Some(snap) = self.snapshot {
            let skey = snap.scope_key(store, path);
            snap.insert_frag_delta_meta(skey, Arc::clone(&hit));
        }
        Some(hit)
    }

    pub fn get_frag_delta_meta(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<CachedFragmentDeltaMeta>> {
        self.get_snapshot_frag_delta_meta(store, path)
            .or_else(|| self.get_session_frag_delta_meta(store, path))
    }

    pub fn insert_frag_delta_meta(
        &self,
        store: &Storage,
        path: &Path,
        meta: Arc<CachedFragmentDeltaMeta>,
    ) {
        if let Some(sess) = self.session {
            let key = sess.scope_key(store, path);
            sess.insert_frag_delta_meta(key, Arc::clone(&meta));
        }
        if let Some(snap) = self.snapshot {
            let key = snap.scope_key(store, path);
            snap.insert_frag_delta_meta(key, meta);
        }
    }

    pub fn get_snapshot_idx_meta(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<CachedIndexMeta>> {
        let snap = self.snapshot?;
        let key = snap.scope_key(store, path);
        snap.get_idx_meta(&key)
    }

    pub fn get_session_idx_meta(
        &self,
        store: &Storage,
        path: &Path,
    ) -> Option<Arc<CachedIndexMeta>> {
        let sess = self.session?;
        let key = sess.scope_key(store, path);
        let hit = sess.get_idx_meta(&key)?;
        if let Some(snap) = self.snapshot {
            let skey = snap.scope_key(store, path);
            snap.insert_idx_meta(skey, Arc::clone(&hit));
        }
        Some(hit)
    }

    pub fn get_idx_meta(&self, store: &Storage, path: &Path) -> Option<Arc<CachedIndexMeta>> {
        self.get_snapshot_idx_meta(store, path)
            .or_else(|| self.get_session_idx_meta(store, path))
    }

    pub fn insert_idx_meta(&self, store: &Storage, path: &Path, meta: Arc<CachedIndexMeta>) {
        if let Some(sess) = self.session {
            let key = sess.scope_key(store, path);
            sess.insert_idx_meta(key, Arc::clone(&meta));
        }
        if let Some(snap) = self.snapshot {
            let key = snap.scope_key(store, path);
            snap.insert_idx_meta(key, meta);
        }
    }

    pub fn get_snapshot_leaf(
        &self,
        store: &Storage,
        path: &Path,
        offset: u64,
        length: u32,
    ) -> Option<Arc<RecordBatch>> {
        let snap = self.snapshot?;
        let key = snap.scope_key(store, path);
        snap.get_leaf(&key, offset, length)
    }

    pub fn get_session_leaf(
        &self,
        store: &Storage,
        path: &Path,
        offset: u64,
        length: u32,
    ) -> Option<Arc<RecordBatch>> {
        let sess = self.session?;
        let key = sess.scope_key(store, path);
        let hit = sess.get_leaf(&key, offset, length)?;
        if let Some(snap) = self.snapshot {
            let skey = snap.scope_key(store, path);
            snap.insert_leaf(skey, offset, length, Arc::clone(&hit));
        }
        Some(hit)
    }

    pub fn get_leaf(
        &self,
        store: &Storage,
        path: &Path,
        offset: u64,
        length: u32,
    ) -> Option<Arc<RecordBatch>> {
        self.get_snapshot_leaf(store, path, offset, length)
            .or_else(|| self.get_session_leaf(store, path, offset, length))
    }

    pub fn insert_leaf(
        &self,
        store: &Storage,
        path: &Path,
        offset: u64,
        length: u32,
        batch: Arc<RecordBatch>,
    ) {
        if let Some(sess) = self.session {
            let key = sess.scope_key(store, path);
            sess.insert_leaf(key, offset, length, Arc::clone(&batch));
        }
        if let Some(snap) = self.snapshot {
            let key = snap.scope_key(store, path);
            snap.insert_leaf(key, offset, length, batch);
        }
    }
}

impl<'a> From<Option<&'a SstCache>> for SstReadCaches<'a> {
    fn from(session: Option<&'a SstCache>) -> Self {
        Self {
            session,
            snapshot: None,
        }
    }
}

impl<'a> From<Option<&'a Arc<SstCache>>> for SstReadCaches<'a> {
    fn from(session: Option<&'a Arc<SstCache>>) -> Self {
        Self {
            session: session.map(Arc::as_ref),
            snapshot: None,
        }
    }
}

#[allow(dead_code)]
fn _unused_weak_marker(_: Weak<()>) {}
