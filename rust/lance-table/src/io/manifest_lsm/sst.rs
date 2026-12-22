// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Minimal packed Arrow IPC (`CompressionType::ZSTD`) SSTable writer and reader for Metadata LSM.
//!
//! Layout of each immutable `_meta/sst/{uuid}.sst` file:
//! ```text
//! [ leaf_0: Arrow IPC Stream (CompressionType::ZSTD)       ]
//! [ leaf_1: Arrow IPC Stream (CompressionType::ZSTD)       ]
//! ...
//! [ dict:   Zstd(pb::LsmLayoutDict)     (0 bytes if empty) ]
//! [ dir:    Zstd(pb::LsmLeafDirectory)                     ]
//! [ filter: RoaringBitmap (optional, frag delta SSTs only) ]
//! [ 48-byte fixed trailer:
//!     dict_off(u64 LE)   dict_len(u32 LE)
//!     dir_off(u64 LE)    dir_len(u32 LE)
//!     filter_off(u64 LE) filter_len(u32 LE)
//!     num_leaves(u32 LE) format_ver(u32 LE = 2)
//!     MAGIC("LSST")                                        ]
//! ```
//!
//! Every leaf page is a standard, unmodified Arrow IPC Stream with built-in Zstd buffer
//! compression — zero custom leaf wire format and zero outer Zstd wrapper:
//! - Cold L2 lookup verifies the entire pack for a missing dictionary, then uses authenticated leaf ranges.
//! - Warm leaf cache holds decoded zero-copy `Arc<RecordBatch>` for O(log N) lazy 1-row lookups (~1 us).
//! - Full L2 scan fetches each pack in 1 parallel whole-object GET and decodes leaves in parallel via `rayon`.
//! - Directory and filter misses require a verified whole SST until they have independent digests.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Mutex, Weak};

use arrow_array::RecordBatch;
use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::datatypes::Schema as LanceSchema;
use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use object_store::path::Path;
use prost::Message;
use rayon::prelude::*;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::format::{Fragment, pb};

use super::arrow_leaf::{
    decode_ipc_leaf_stream, decode_ipc_leaf_stream_with_budget, encode_frag_base_leaf_ipc,
    encode_frag_delta_leaf_ipc, encode_idx_base_leaf_ipc, encode_idx_delta_leaf_ipc,
    lookup_frag_base_batch_by_id, materialize_frag_base_batch, validate_frag_base_leaf,
};
use super::codec::{
    LayoutDictBuilder, LayoutDictResolver, action_visible_rows_delta, fragment_visible_rows,
};

/// Magic bytes terminating every packed Metadata LSM SST file.
pub const SST_MAGIC: [u8; 4] = *b"LSST";
/// Current SST framing format version (2 = Arrow IPC Zstd leaves).
pub const SST_FORMAT_VERSION: u32 = 2;
/// Experimental 2D RowSpine + FieldGroup packed SST format version.
pub const SST_FORMAT_VERSION_2D: u32 = 3;
/// Experimental Candidate B single-IPC multi-column projection SST format version.
pub const SST_FORMAT_VERSION_COLUMNAR_IPC: u32 = 4;
/// Fixed trailer byte length.
pub const SST_TRAILER_LEN: usize = 48;
/// Zstd compression level for leaf pages, layout dicts, and directories (fast + strong ratio).
const ZSTD_LEVEL: i32 = 3;
/// Small delta/index SSTs up to this size are fetched in 1 whole GET to pre-warm all leaves.
const SMALL_SST_WHOLE_FETCH_BYTES: u64 = 64 * 1024;

/// Default logical leaf capacity (entries per leaf page).
pub const DEFAULT_LEAF_ENTRIES: usize = 2_048;
/// Default maximum leaves per L2 pack (~65,536 fragments -> ~2-3 MiB compressed per pack).
pub const DEFAULT_SST_LEAVES: usize = 32;
/// Default decoded byte budget for [`SstCache::with_capacity`].
pub const DEFAULT_SST_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum cached SST metadata entries (directories, layout dicts, Roaring filters).
pub const DEFAULT_SST_META_CACHE_ENTRIES: usize = 4_096;
/// Default maximum cached verified Superblock entries.
pub const DEFAULT_SUPERBLOCK_CACHE_ENTRIES: usize = 1_024;
/// Default maximum cached external Schema entries.
pub const DEFAULT_SCHEMA_CACHE_ENTRIES: usize = 1_024;
/// Default maximum cached decompressed immutable SST leaf pages.
pub const DEFAULT_LEAF_PAGE_CACHE_ENTRIES: usize = 4_096;

/// Bounded LRU map with entry and decoded-byte limits.
struct BoundedLru<K, V> {
    max_entries: usize,
    budget: usize,
    used: usize,
    tick: u64,
    entries: HashMap<K, (V, u64, usize)>,
    order: BTreeMap<u64, K>,
}

impl<K: Eq + Hash + Clone, V: Clone> BoundedLru<K, V> {
    fn new(max_entries: usize, budget: usize) -> Self {
        Self {
            max_entries,
            budget,
            used: 0,
            tick: 0,
            entries: HashMap::new(),
            order: BTreeMap::new(),
        }
    }

    fn next_tick(&mut self) -> u64 {
        self.tick = self.tick.wrapping_add(1);
        self.tick
    }

    fn get(&mut self, key: &K) -> Option<V> {
        let (val, old_tick, _) = self.entries.get(key)?.clone();
        self.order.remove(&old_tick);
        let new_tick = self.next_tick();
        if let Some(entry) = self.entries.get_mut(key) {
            entry.1 = new_tick;
        }
        self.order.insert(new_tick, key.clone());
        Some(val)
    }

    fn insert(&mut self, key: K, val: V, weight: usize) {
        if let Some((_, old_tick, previous)) = self.entries.remove(&key) {
            self.order.remove(&old_tick);
            self.used -= previous;
        }
        // Both maps own a key. The caller accounts for the two string buffers.
        let weight = weight.saturating_add(2 * size_of::<K>() + size_of::<(V, u64, usize)>());
        if self.max_entries == 0 || weight > self.budget {
            return;
        }
        while self.entries.len() >= self.max_entries || self.used > self.budget - weight {
            let Some((_, oldest)) = self.order.pop_first() else {
                return;
            };
            if let Some((_, _, bytes)) = self.entries.remove(&oldest) {
                self.used -= bytes;
            }
        }
        self.used += weight;
        let tick = self.next_tick();
        self.order.insert(tick, key.clone());
        self.entries.insert(key, (val, tick, weight));
    }

    fn clear(&mut self) {
        self.used = 0;
        self.entries.clear();
        self.order.clear();
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Lightweight singleflight lock table backed by weak references so idle keys reclaim automatically.
#[derive(Default)]
struct InflightLocks<K> {
    locks: Mutex<HashMap<K, Weak<tokio::sync::Mutex<()>>>>,
}

impl<K: Eq + Hash> InflightLocks<K> {
    fn lock_for(&self, key: K) -> Arc<tokio::sync::Mutex<()>> {
        let mut guard = self.locks.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = guard.get(&key).and_then(Weak::upgrade) {
            return existing;
        }
        if guard.len() > 256 {
            guard.retain(|_, weak| weak.strong_count() > 0);
        }
        let lock = Arc::new(tokio::sync::Mutex::new(()));
        guard.insert(key, Arc::downgrade(&lock));
        lock
    }
}

/// Cached metadata for one immutable delta or index SSTable.
#[derive(Clone)]
pub struct CachedSstMeta {
    pub cache_key: String,
    pub layout_dict: Arc<LayoutDictResolver>,
    pub leaf_dir: Arc<Vec<pb::LsmLeafDirEntry>>,
    pub frag_filter: Option<Arc<RoaringBitmap>>,
}

/// Key for immutable `_meta/` metadata objects cached in [`SstCache`]: `(full_path, blake3_hash)`.
type MetaCacheKey = (String, [u8; 32]);

/// Shared bounded cache for immutable SST layout dictionaries, delta/index SST directories &
/// RoaringBitmap filters, verified Superblocks, external Schemas, and decoded Arrow `RecordBatch`
/// leaf pages, with weak-referenced singleflight deduplication for concurrent cold loads.
pub struct SstCache {
    namespaces: Mutex<Vec<(Weak<dyn object_store::ObjectStore>, Uuid)>>,
    pack_dicts: Mutex<BoundedLru<String, Arc<LayoutDictResolver>>>,
    ssts: Mutex<BoundedLru<String, CachedSstMeta>>,
    superblocks: Mutex<BoundedLru<MetaCacheKey, Arc<pb::LsmSuperblock>>>,
    schemas: Mutex<BoundedLru<MetaCacheKey, Arc<LanceSchema>>>,
    recent_tx_indices: Mutex<BoundedLru<MetaCacheKey, Arc<pb::LsmRecentTxIndex>>>,
    leaf_pages: Mutex<BoundedLru<(String, u64), Arc<RecordBatch>>>,
    leaf_budget_bytes: usize,
    dict_load_locks: InflightLocks<String>,
    sst_open_locks: InflightLocks<String>,
    sb_load_locks: InflightLocks<MetaCacheKey>,
    txidx_load_locks: InflightLocks<MetaCacheKey>,
    leaf_load_locks: InflightLocks<(String, u64)>,
}

impl Default for SstCache {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_SST_CACHE_BYTES)
    }
}

impl SstCache {
    /// Reserve half of the decoded byte budget for leaves and equal shares for the other caches.
    pub fn with_capacity(capacity_bytes: usize) -> Self {
        Self::with_budgets(
            capacity_bytes,
            DEFAULT_SST_META_CACHE_ENTRIES,
            DEFAULT_SUPERBLOCK_CACHE_ENTRIES,
            DEFAULT_SCHEMA_CACHE_ENTRIES,
            DEFAULT_LEAF_PAGE_CACHE_ENTRIES,
        )
    }

    /// Create a cache with explicit per-table entry limits.
    pub fn with_limits(
        max_ssts: usize,
        max_superblocks: usize,
        max_schemas: usize,
        max_leaf_pages: usize,
    ) -> Self {
        Self::with_budgets(
            DEFAULT_SST_CACHE_BYTES,
            max_ssts,
            max_superblocks,
            max_schemas,
            max_leaf_pages,
        )
    }

    fn with_budgets(
        bytes: usize,
        max_ssts: usize,
        max_superblocks: usize,
        max_schemas: usize,
        max_leaf_pages: usize,
    ) -> Self {
        let leaf_budget_bytes = bytes / 2;
        Self {
            namespaces: Mutex::default(),
            pack_dicts: Mutex::new(BoundedLru::new(max_ssts, bytes / 8)),
            ssts: Mutex::new(BoundedLru::new(max_ssts, bytes / 8)),
            superblocks: Mutex::new(BoundedLru::new(max_superblocks, bytes / 12)),
            schemas: Mutex::new(BoundedLru::new(max_schemas, bytes / 12)),
            recent_tx_indices: Mutex::new(BoundedLru::new(max_superblocks, bytes / 12)),
            leaf_pages: Mutex::new(BoundedLru::new(max_leaf_pages, leaf_budget_bytes)),
            leaf_budget_bytes,
            dict_load_locks: InflightLocks::default(),
            sst_open_locks: InflightLocks::default(),
            sb_load_locks: InflightLocks::default(),
            txidx_load_locks: InflightLocks::default(),
            leaf_load_locks: InflightLocks::default(),
        }
    }

    pub(crate) fn leaf_budget_bytes(&self) -> usize {
        self.leaf_budget_bytes
    }

    // Backend identity is independent of the path, even for two memory stores
    // with the same URL. A weak reference prevents address reuse aliasing.
    pub(crate) fn object_key(&self, store: &ObjectStore, path: &Path) -> String {
        let backend = Arc::downgrade(&store.inner);
        let mut namespaces = self.namespaces.lock().unwrap_or_else(|e| e.into_inner());
        namespaces.retain(|(weak, _)| weak.strong_count() > 0);
        let id = if let Some((_, id)) = namespaces.iter().find(|(weak, _)| weak.ptr_eq(&backend)) {
            *id
        } else {
            let id = Uuid::new_v4();
            if namespaces.len() < 256 {
                namespaces.push((backend, id));
            }
            id
        };
        format!("{id}/{SST_FORMAT_VERSION}/{path}")
    }

    pub fn get_pack_dict(&self, key: &str) -> Option<Arc<LayoutDictResolver>> {
        self.pack_dicts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key.to_string())
    }

    pub fn insert_pack_dict(&self, key: String, dict: Arc<LayoutDictResolver>) {
        let bytes = 2 * key.capacity() + dict.decoded_bytes();
        self.pack_dicts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, dict, bytes);
    }

    pub fn get(&self, key: &str) -> Option<CachedSstMeta> {
        self.ssts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key.to_string())
    }

    pub fn insert(&self, key: String, meta: CachedSstMeta) {
        let bytes = 2 * key.capacity()
            + meta.cache_key.capacity()
            + meta.layout_dict.decoded_bytes()
            + meta.leaf_dir.capacity() * size_of::<pb::LsmLeafDirEntry>()
            + meta
                .leaf_dir
                .iter()
                .map(|entry| {
                    entry.min_key.capacity()
                        + entry.max_key.capacity()
                        + entry.content_hash.capacity()
                })
                .sum::<usize>()
            + meta
                .frag_filter
                .as_ref()
                .map_or(0, |filter| 4 * filter.serialized_size());
        self.ssts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, meta, bytes);
    }

    pub fn get_superblock(&self, path: &str, hash: [u8; 32]) -> Option<Arc<pb::LsmSuperblock>> {
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(path.to_string(), hash))
    }

    pub fn insert_superblock(&self, path: String, hash: [u8; 32], sb: Arc<pb::LsmSuperblock>) {
        let runs = |runs: &Vec<pb::L1Run>| {
            runs.capacity() * size_of::<pb::L1Run>()
                + runs
                    .iter()
                    .map(|r| r.partitions.capacity() * size_of::<pb::SstRef>())
                    .sum::<usize>()
        };
        // Charge the repeated struct storage separately from variable-length protobuf payloads.
        let bytes = 2 * path.capacity()
            + size_of::<pb::LsmSuperblock>()
            + 2 * sb.encoded_len()
            + sb.frag_root.as_ref().map_or(0, |root| {
                runs(&root.l1_runs)
                    + root.l2_packs.capacity() * size_of::<pb::LsmSstPackRef>()
                    + root.l2_leaves.capacity() * size_of::<pb::LsmFlatLeafPtr>()
            })
            + sb.idx_root.as_ref().map_or(0, |root| {
                runs(&root.l1_runs) + root.l2_base.capacity() * size_of::<pb::SstRef>()
            });
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((path, hash), sb, bytes);
    }

    pub fn get_schema(&self, path: &str, hash: [u8; 32]) -> Option<Arc<LanceSchema>> {
        self.schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(path.to_string(), hash))
    }

    pub fn insert_schema(&self, path: String, hash: [u8; 32], schema: Arc<LanceSchema>) {
        let bytes = 2 * path.capacity() + schema.as_ref().deep_size_of();
        self.schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((path, hash), schema, bytes);
    }

    pub fn get_recent_tx_index(
        &self,
        path: &str,
        hash: [u8; 32],
    ) -> Option<Arc<pb::LsmRecentTxIndex>> {
        self.recent_tx_indices
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(path.to_string(), hash))
    }

    pub fn insert_recent_tx_index(
        &self,
        path: String,
        hash: [u8; 32],
        index: Arc<pb::LsmRecentTxIndex>,
    ) {
        let bytes = 2 * path.capacity()
            + size_of::<pb::LsmRecentTxIndex>()
            + index.entries.capacity() * size_of::<pb::LsmRecentTxEntry>()
            + index
                .entries
                .iter()
                .map(|e| e.tx_uuid.capacity())
                .sum::<usize>();
        self.recent_tx_indices
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((path, hash), index, bytes);
    }

    pub fn get_leaf_batch(&self, sst_key: &str, leaf_offset: u64) -> Option<Arc<RecordBatch>> {
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(sst_key.to_string(), leaf_offset))
    }

    pub fn insert_leaf_batch(&self, sst_key: String, leaf_offset: u64, batch: Arc<RecordBatch>) {
        let bytes =
            2 * sst_key.capacity() + batch.get_array_memory_size() + size_of::<RecordBatch>();
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((sst_key, leaf_offset), batch, bytes);
    }

    pub(crate) fn dict_load_lock(&self, key: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.dict_load_locks.lock_for(key.to_string())
    }

    pub(crate) fn sst_open_lock(&self, sst_key: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.sst_open_locks.lock_for(sst_key.to_string())
    }

    pub(crate) fn sb_load_lock(&self, path: &str, hash: [u8; 32]) -> Arc<tokio::sync::Mutex<()>> {
        self.sb_load_locks.lock_for((path.to_string(), hash))
    }

    pub(crate) fn txidx_load_lock(
        &self,
        path: &str,
        hash: [u8; 32],
    ) -> Arc<tokio::sync::Mutex<()>> {
        self.txidx_load_locks.lock_for((path.to_string(), hash))
    }

    pub(crate) fn leaf_load_lock(
        &self,
        sst_key: &str,
        leaf_offset: u64,
    ) -> Arc<tokio::sync::Mutex<()>> {
        self.leaf_load_locks
            .lock_for((sst_key.to_string(), leaf_offset))
    }

    pub fn sst_len(&self) -> usize {
        self.ssts.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn pack_dict_len(&self) -> usize {
        self.pack_dicts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn superblock_len(&self) -> usize {
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn schema_len(&self) -> usize {
        self.schemas.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    pub fn leaf_page_len(&self) -> usize {
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn clear(&self) {
        self.pack_dicts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.ssts.lock().unwrap_or_else(|e| e.into_inner()).clear();
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

/// Verify raw object or leaf bytes against an expected 32-byte BLAKE3 content hash.
pub fn verify_content_hash(bytes: &[u8], expected: &[u8], path: &Path) -> Result<()> {
    if expected.len() != 32 {
        return Err(Error::corrupt_file(
            path.clone(),
            format!(
                "Invalid content_hash length {}, expected 32",
                expected.len()
            ),
        ));
    }
    let actual = blake3::hash(bytes);
    if actual.as_bytes() != expected {
        return Err(Error::corrupt_file(
            path.clone(),
            "BLAKE3 content_hash mismatch on Metadata LSM object".to_string(),
        ));
    }
    Ok(())
}

pub(super) fn zstd_compress(raw: &[u8]) -> Result<Vec<u8>> {
    if raw.len() > DEFAULT_SST_CACHE_BYTES {
        return Err(Error::invalid_input(
            "Metadata dictionary or directory exceeds 64 MiB",
        ));
    }
    zstd::bulk::compress(raw, ZSTD_LEVEL)
        .map_err(|e| Error::internal(format!("Failed to Zstd-compress LSM SST block: {e}")))
}

pub(super) fn zstd_decompress(compressed: &[u8], path: &Path, label: &str) -> Result<Vec<u8>> {
    use std::io::Read;
    let mut raw = Vec::new();
    zstd::stream::read::Decoder::new(compressed)
        .and_then(|r| {
            r.take(DEFAULT_SST_CACHE_BYTES as u64 + 1)
                .read_to_end(&mut raw)
        })
        .map_err(|e| {
            Error::corrupt_file(
                path.clone(),
                format!("Failed to Zstd-decompress LSM SST {label}: {e}"),
            )
        })?;
    if raw.len() > DEFAULT_SST_CACHE_BYTES {
        return Err(Error::corrupt_file(
            path.clone(),
            format!("{label} exceeds 64 MiB decompression budget"),
        ));
    }
    Ok(raw)
}

/// Section offsets returned by [`write_packed_sst`].
#[allow(clippy::type_complexity)]
struct WrittenSstLayout {
    object: pb::RelativeObjectRef,
    leaf_spans: Vec<(u64, u32, Vec<u8>)>, // (offset, length, blake3_hash)
    dict_offset: u64,
    dict_len: u32,
    dir_offset: u64,
    dir_len: u32,
    filter_offset: u64,
    filter_len: u32,
    suffix_hash: Vec<u8>,
    cached_meta: Option<(
        String,
        pb::LsmLayoutDict,
        Vec<pb::LsmLeafDirEntry>,
        Option<RoaringBitmap>,
    )>,
}

/// Assemble and atomically PUT one packed Arrow IPC SST file at `rel_path`.
///
/// Each entry in `ipc_leaf_pages` is an already-encoded Arrow IPC Stream (`CompressionType::ZSTD`).
async fn write_packed_sst(
    object_store: &ObjectStore,
    base_path: &Path,
    rel_path: &str,
    ipc_leaf_pages: Vec<Vec<u8>>,
    layout_dict: pb::LsmLayoutDict,
    dir_entries: Vec<pb::LsmLeafDirEntry>,
    frag_filter: Option<&RoaringBitmap>,
) -> Result<WrittenSstLayout> {
    write_packed_sst_cached(
        object_store,
        base_path,
        rel_path,
        ipc_leaf_pages,
        layout_dict,
        dir_entries,
        frag_filter,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_packed_sst_cached(
    object_store: &ObjectStore,
    base_path: &Path,
    rel_path: &str,
    ipc_leaf_pages: Vec<Vec<u8>>,
    layout_dict: pb::LsmLayoutDict,
    mut dir_entries: Vec<pb::LsmLeafDirEntry>,
    frag_filter: Option<&RoaringBitmap>,
    cache: Option<&SstCache>,
) -> Result<WrittenSstLayout> {
    if ipc_leaf_pages.len() != dir_entries.len() {
        return Err(Error::internal(format!(
            "SST leaf count {} != dir_entries count {}",
            ipc_leaf_pages.len(),
            dir_entries.len()
        )));
    }

    let total_leaf_bytes: usize = ipc_leaf_pages.iter().map(Vec::len).sum();
    let mut buf = Vec::with_capacity(total_leaf_bytes + 4096);
    let mut leaf_spans = Vec::with_capacity(ipc_leaf_pages.len());

    for (idx, ipc_page) in ipc_leaf_pages.iter().enumerate() {
        let offset = buf.len() as u64;
        let length = u32::try_from(ipc_page.len()).map_err(|_| {
            Error::internal("Arrow IPC SST leaf page exceeded u32::MAX bytes".to_string())
        })?;
        let hash = blake3::hash(ipc_page).as_bytes().to_vec();
        buf.extend_from_slice(ipc_page);

        dir_entries[idx].leaf_idx = u32::try_from(idx)
            .map_err(|_| Error::internal("SST leaf index exceeded u32::MAX".to_string()))?;
        dir_entries[idx].offset = offset;
        dir_entries[idx].length = length;
        dir_entries[idx].content_hash = hash.clone();
        leaf_spans.push((offset, length, hash));
    }

    let dict_offset = buf.len() as u64;
    let dict_len = if layout_dict.shapes.is_empty() {
        0u32
    } else {
        let compressed_dict = zstd_compress(&layout_dict.encode_to_vec())?;
        let len = u32::try_from(compressed_dict.len()).map_err(|_| {
            Error::internal("Compressed LsmLayoutDict exceeded u32::MAX bytes".to_string())
        })?;
        buf.extend_from_slice(&compressed_dict);
        len
    };

    let dir_offset = buf.len() as u64;
    let dir_pb = pb::LsmLeafDirectory {
        entries: dir_entries,
    };
    let layout_dict_clone = cache.is_some().then(|| layout_dict.clone());
    let dir_entries_clone = cache.is_some().then(|| dir_pb.entries.clone());
    let frag_filter_clone = cache.and_then(|_| frag_filter.cloned());
    let compressed_dir = zstd_compress(&dir_pb.encode_to_vec())?;
    let dir_len = u32::try_from(compressed_dir.len()).map_err(|_| {
        Error::internal("Compressed LsmLeafDirectory exceeded u32::MAX bytes".to_string())
    })?;
    buf.extend_from_slice(&compressed_dir);

    let filter_offset = buf.len() as u64;
    let filter_len = if let Some(bm) = frag_filter {
        let mut raw_filter = Vec::new();
        bm.serialize_into(&mut raw_filter).map_err(|e| {
            Error::internal(format!("Failed to serialize SST RoaringBitmap filter: {e}"))
        })?;
        let len = u32::try_from(raw_filter.len()).map_err(|_| {
            Error::internal("RoaringBitmap filter exceeded u32::MAX bytes".to_string())
        })?;
        buf.extend_from_slice(&raw_filter);
        len
    } else {
        0u32
    };

    let suffix_hash = blake3::hash(&buf[dict_offset as usize..buf.len()])
        .as_bytes()
        .to_vec();

    // Append fixed 48-byte self-describing trailer.
    let num_leaves = u32::try_from(ipc_leaf_pages.len())
        .map_err(|_| Error::internal("SST leaf count exceeded u32::MAX".to_string()))?;
    buf.extend_from_slice(&dict_offset.to_le_bytes());
    buf.extend_from_slice(&dict_len.to_le_bytes());
    buf.extend_from_slice(&dir_offset.to_le_bytes());
    buf.extend_from_slice(&dir_len.to_le_bytes());
    buf.extend_from_slice(&filter_offset.to_le_bytes());
    buf.extend_from_slice(&filter_len.to_le_bytes());
    buf.extend_from_slice(&num_leaves.to_le_bytes());
    buf.extend_from_slice(&SST_FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&SST_MAGIC);

    let file_size_bytes = buf.len() as u64;
    let content_hash = blake3::hash(&buf).as_bytes().to_vec();
    let obj_path = super::store::join_relative_path(base_path, rel_path)?;
    object_store.put(&obj_path, &buf).await?;

    let cached_meta = if let Some(sc) = cache
        && let (Some(dict), Some(entries)) = (layout_dict_clone, dir_entries_clone)
        && entries.len() <= 8
        && buf.len() <= sc.leaf_budget_bytes() / 4
    {
        let key = sc.object_key(object_store, &obj_path);
        for entry in &entries {
            if let Ok(span) = checked_span(entry.offset, entry.length, buf.len(), &obj_path)
                && let Ok(batch) = decode_ipc_leaf_stream(
                    bytes::Bytes::copy_from_slice(&buf[span]),
                    "written_sst_leaf",
                )
            {
                sc.insert_leaf_batch(
                    leaf_key(&key, entry.length, &entry.content_hash),
                    entry.offset,
                    batch,
                );
            }
        }
        Some((key, dict, entries, frag_filter_clone))
    } else {
        None
    };

    Ok(WrittenSstLayout {
        object: pb::RelativeObjectRef {
            relative_path: rel_path.to_string(),
            base_id: None,
            content_hash,
            file_size_bytes,
        },
        leaf_spans,
        dict_offset,
        dict_len,
        dir_offset,
        dir_len,
        filter_offset,
        filter_len,
        suffix_hash,
        cached_meta,
    })
}

/// Write `frag.id`-sorted fragments into 1+ immutable L2 fragment SST packs and return
/// `(l2_packs, l2_leaves)` ready for `FragDomainRoot`.
pub async fn write_frag_base_packs(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    sorted_fragments: &[Fragment],
    leaf_entries: usize,
    sst_leaves: usize,
) -> Result<(Vec<pb::LsmSstPackRef>, Vec<pb::LsmFlatLeafPtr>)> {
    if sorted_fragments.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
    let leaf_cap = leaf_entries.max(1);
    let sst_cap = leaf_cap.saturating_mul(sst_leaves.max(1));

    let futs: Vec<_> = sorted_fragments
        .chunks(sst_cap)
        .enumerate()
        .map(|(pack_idx, sst_chunk)| async move {
            // Pass 1: intern all DataFile shapes by content and compute leaf metadata.
            let mut dict_builder = LayoutDictBuilder::default();
            let leaf_chunks: Vec<&[Fragment]> = sst_chunk.chunks(leaf_cap).collect();
            let mut dir_entries = Vec::with_capacity(leaf_chunks.len());
            let mut pack_vis_prefix = 0u64;
            let mut pack_has_unknown = false;

            for (leaf_idx, leaf_chunk) in leaf_chunks.iter().enumerate() {
                let mut min_fid = u64::MAX;
                let mut max_fid = 0u64;
                let mut leaf_vis = 0u64;
                let mut leaf_unknown = false;

                for frag in *leaf_chunk {
                    min_fid = min_fid.min(frag.id);
                    max_fid = max_fid.max(frag.id);
                    match fragment_visible_rows(frag)? {
                        Some(v) => {
                            leaf_vis = leaf_vis.checked_add(v).ok_or_else(|| {
                                Error::corrupt_file_named(
                                    "manifest_lsm",
                                    "Leaf visible_rows overflowed u64",
                                )
                            })?;
                        }
                        None => {
                            leaf_unknown = true;
                            pack_has_unknown = true;
                        }
                    }
                    for df in &frag.files {
                        dict_builder.intern_data_file(df)?;
                    }
                }

                dir_entries.push(pb::LsmLeafDirEntry {
                    leaf_idx: u32::try_from(leaf_idx).map_err(|_| {
                        Error::internal("SST leaf index exceeded u32::MAX".to_string())
                    })?,
                    offset: 0,
                    length: 0,
                    content_hash: Vec::new(),
                    min_frag_id: min_fid,
                    max_frag_id: max_fid,
                    min_key: Vec::new(),
                    max_key: Vec::new(),
                    num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                        Error::internal("SST leaf entry count exceeded u32::MAX".to_string())
                    })?,
                    visible_rows_prefix_sum: if pack_has_unknown { 0 } else { pack_vis_prefix },
                    leaf_visible_rows: if leaf_unknown { 0 } else { leaf_vis },
                    visible_rows_delta: 0,
                    has_unknown_visible_rows: leaf_unknown,
                });
                if !pack_has_unknown {
                    pack_vis_prefix = pack_vis_prefix.checked_add(leaf_vis).ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "SST visible_rows overflowed u64")
                    })?;
                }
            }

            // Pass 2: encode all Arrow IPC (Zstd) leaves in parallel across CPU cores.
            let leaf_pages: Vec<Vec<u8>> = if leaf_chunks.len() > 1 {
                leaf_chunks
                    .par_iter()
                    .map(|chunk| encode_frag_base_leaf_ipc(chunk, &dict_builder))
                    .collect::<Result<Vec<_>>>()?
            } else {
                leaf_chunks
                    .iter()
                    .map(|chunk| encode_frag_base_leaf_ipc(chunk, &dict_builder))
                    .collect::<Result<Vec<_>>>()?
            };

            let rel_path = format!("_meta/sst/fb-{}.sst", Uuid::new_v4());
            let dir_copy = dir_entries.clone();
            let layout = write_packed_sst(
                object_store,
                base_path,
                &rel_path,
                leaf_pages,
                dict_builder.finish(),
                dir_entries,
                None,
            )
            .await?;

            let min_frag_id = sst_chunk.first().map_or(0, |f| f.id);
            let max_frag_id = sst_chunk.last().map_or(0, |f| f.id);
            let pack_ref = pb::LsmSstPackRef {
                object: Some(layout.object),
                seq,
                min_frag_id,
                max_frag_id,
                num_entries: sst_chunk.len() as u64,
                visible_rows: (!pack_has_unknown).then_some(pack_vis_prefix),
                has_unknown_visible_rows: pack_has_unknown,
                dict_offset: layout.dict_offset,
                dict_len: layout.dict_len,
                dir_offset: layout.dir_offset,
                dir_len: layout.dir_len,
                dict_hash: Vec::new(),
                dir_hash: Vec::new(),
                sst_format_version: SST_FORMAT_VERSION,
                field_groups: Vec::new(),
                spine_offset: 0,
                spine_length: 0,
                is_supplemental_group_pack: false,
            };

            let pack_idx_u32 = u32::try_from(pack_idx)
                .map_err(|_| Error::internal("L2 pack_idx exceeded u32::MAX".to_string()))?;
            let flat_leaves: Vec<pb::LsmFlatLeafPtr> = dir_copy
                .into_iter()
                .zip(layout.leaf_spans)
                .map(|(de, (offset, length, content_hash))| pb::LsmFlatLeafPtr {
                    pack_idx: pack_idx_u32,
                    offset,
                    length,
                    min_frag_id: de.min_frag_id,
                    max_frag_id: de.max_frag_id,
                    num_entries: de.num_entries,
                    visible_rows_prefix_sum: 0, // Recomputed globally below.
                    leaf_visible_rows: de.leaf_visible_rows,
                    has_unknown_visible_rows: de.has_unknown_visible_rows,
                    content_hash,
                })
                .collect();

            Ok::<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>), Error>((pack_ref, flat_leaves))
        })
        .collect();

    let results: Vec<(pb::LsmSstPackRef, Vec<pb::LsmFlatLeafPtr>)> =
        stream::iter(futs).buffered(8).try_collect().await?;

    let mut packs = Vec::with_capacity(results.len());
    let mut leaves = Vec::new();
    for (pack, pack_leaves) in results {
        packs.push(pack);
        leaves.extend(pack_leaves);
    }
    recompute_global_leaf_prefix_sums(&mut leaves)?;
    Ok((packs, leaves))
}

/// Recompute global `visible_rows_prefix_sum` across a sorted `l2_leaves` slice.
pub fn recompute_global_leaf_prefix_sums(leaves: &mut [pb::LsmFlatLeafPtr]) -> Result<()> {
    let any_unknown = leaves.iter().any(|l| l.has_unknown_visible_rows);
    let mut prefix = 0u64;
    for leaf in leaves {
        if any_unknown {
            leaf.visible_rows_prefix_sum = 0;
        } else {
            leaf.visible_rows_prefix_sum = prefix;
            prefix = prefix.checked_add(leaf.leaf_visible_rows).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "Global L2 visible_rows_prefix_sum overflowed u64",
                )
            })?;
        }
    }
    Ok(())
}

/// Write `frag_id`-sorted fragment delta actions into 1 immutable L0/L1 delta SSTable
/// with a serialized `RoaringBitmap` touched-frag_id filter.
pub async fn write_frag_delta_sst(
    object_store: &ObjectStore,
    base_path: &Path,
    min_seq: u64,
    max_seq: u64,
    actions: &[pb::LsmFragDeltaAction],
    leaf_entries: usize,
) -> Result<pb::SstRef> {
    write_frag_delta_sst_cached(
        object_store,
        base_path,
        min_seq,
        max_seq,
        actions,
        leaf_entries,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_frag_delta_sst_cached(
    object_store: &ObjectStore,
    base_path: &Path,
    min_seq: u64,
    max_seq: u64,
    actions: &[pb::LsmFragDeltaAction],
    leaf_entries: usize,
    cache: Option<&SstCache>,
) -> Result<pb::SstRef> {
    write_frag_delta_sst_with_auth(
        object_store,
        base_path,
        min_seq,
        max_seq,
        actions,
        leaf_entries,
        cache,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_frag_delta_sst_with_auth(
    object_store: &ObjectStore,
    base_path: &Path,
    min_seq: u64,
    max_seq: u64,
    actions: &[pb::LsmFragDeltaAction],
    leaf_entries: usize,
    cache: Option<&SstCache>,
    include_suffix_hash: bool,
) -> Result<pb::SstRef> {
    if actions.is_empty() {
        return Err(Error::invalid_input(
            "Cannot write empty fragment delta SST".to_string(),
        ));
    }
    let leaf_cap = leaf_entries.max(1);
    let mut dict_builder = LayoutDictBuilder::default();
    let mut leaf_pages = Vec::new();
    let mut dir_entries = Vec::new();
    let mut filter = RoaringBitmap::new();
    let mut sst_delta = 0i64;
    let mut sst_has_unknown = false;

    for (leaf_idx, leaf_chunk) in actions.chunks(leaf_cap).enumerate() {
        let mut encoded_actions = Vec::with_capacity(leaf_chunk.len());
        let mut min_fid = u64::MAX;
        let mut max_fid = 0u64;
        let mut leaf_delta = 0i64;
        let mut leaf_unknown = false;

        for action in leaf_chunk {
            min_fid = min_fid.min(action.frag_id);
            max_fid = max_fid.max(action.frag_id);
            if let Ok(fid32) = u32::try_from(action.frag_id) {
                filter.insert(fid32);
            }
            let (d, unk) = action_visible_rows_delta(action)?;
            if unk {
                leaf_unknown = true;
                sst_has_unknown = true;
            } else {
                leaf_delta = leaf_delta.checked_add(d).ok_or_else(|| {
                    Error::corrupt_file_named(
                        "manifest_lsm",
                        "Leaf visible_rows_delta overflowed i64",
                    )
                })?;
            }
            let mut compact_action = action.clone();
            match compact_action.action.take() {
                Some(pb::lsm_frag_delta_action::Action::UpsertFragment(pb_frag)) => {
                    let frag = Fragment::try_from(pb_frag)?;
                    let compact = dict_builder.encode_fragment(&frag)?;
                    compact_action.action = Some(
                        pb::lsm_frag_delta_action::Action::UpsertCompactFragment(compact),
                    );
                }
                Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(patch)) => {
                    let mut compact_files = Vec::with_capacity(patch.added_files.len());
                    for pb_df in patch.added_files {
                        let df = crate::format::DataFile::try_from(pb_df)?;
                        compact_files.push(dict_builder.encode_compact_data_file(&df)?);
                    }
                    compact_action.action = Some(
                        pb::lsm_frag_delta_action::Action::PatchCompactDataFiles(
                            pb::lsm_frag_delta_action::PatchCompactDataFiles {
                                replaced_field_ids: patch.replaced_field_ids,
                                removed_paths: patch.removed_paths,
                                added_files: compact_files,
                                has_deletion_update: patch.has_deletion_update,
                                deletion_file: patch.deletion_file,
                            },
                        ),
                    );
                }
                other => {
                    compact_action.action = other;
                }
            }
            encoded_actions.push(compact_action);
        }

        if !leaf_unknown {
            sst_delta = sst_delta.checked_add(leaf_delta).ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "SST visible_rows_delta overflowed i64")
            })?;
        }
        leaf_pages.push(encode_frag_delta_leaf_ipc(&encoded_actions)?);

        dir_entries.push(pb::LsmLeafDirEntry {
            leaf_idx: u32::try_from(leaf_idx).map_err(|_| {
                Error::internal("Delta SST leaf index exceeded u32::MAX".to_string())
            })?,
            offset: 0,
            length: 0,
            content_hash: Vec::new(),
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            min_key: Vec::new(),
            max_key: Vec::new(),
            num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                Error::internal("Delta SST leaf entry count exceeded u32::MAX".to_string())
            })?,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: 0,
            visible_rows_delta: leaf_delta,
            has_unknown_visible_rows: leaf_unknown,
        });
    }

    let rel_path = format!("_meta/sst/fd-{}.sst", Uuid::new_v4());
    let mut layout = write_packed_sst_cached(
        object_store,
        base_path,
        &rel_path,
        leaf_pages,
        dict_builder.finish(),
        dir_entries,
        Some(&filter),
        cache,
    )
    .await?;
    let cached_meta = layout.cached_meta.take();

    let (touched_field_ids, touches_row_spine) =
        super::codec::summarize_actions_touched_fields(actions);
    let min_frag_id = actions.first().map_or(0, |a| a.frag_id);
    let max_frag_id = actions.last().map_or(0, |a| a.frag_id);
    let sst_ref = pb::SstRef {
        object: Some(layout.object),
        min_seq,
        max_seq,
        min_frag_id,
        max_frag_id,
        min_key: Vec::new(),
        max_key: Vec::new(),
        num_entries: actions.len() as u64,
        visible_rows: None,
        visible_rows_delta: sst_delta,
        has_unknown_visible_rows: sst_has_unknown,
        dict_offset: layout.dict_offset,
        dict_len: layout.dict_len,
        dir_offset: layout.dir_offset,
        dir_len: layout.dir_len,
        filter_offset: layout.filter_offset,
        filter_len: layout.filter_len,
        row_id_base: None,
        touched_field_ids,
        touches_row_spine,
        suffix_hash: if include_suffix_hash {
            layout.suffix_hash
        } else {
            Vec::new()
        },
    };
    if let (Some(sc), Some((obj_key, dict_pb, entries, filter_opt))) = (cache, cached_meta)
        && let Some(obj) = &sst_ref.object
    {
        let meta_key = sst_key(&obj_key, &sst_ref, &obj.content_hash);
        sc.insert(
            meta_key.clone(),
            CachedSstMeta {
                cache_key: meta_key,
                layout_dict: Arc::new(LayoutDictResolver::from_proto(dict_pb)),
                leaf_dir: Arc::new(entries),
                frag_filter: filter_opt.map(Arc::new),
            },
        );
    }
    Ok(sst_ref)
}

/// Write sorted `(index_key, pb_index_bytes)` entries into 1+ immutable index L2 base SSTables.
pub async fn write_idx_base_ssts(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    ordered_indices: &[(Vec<u8>, Vec<u8>)],
    leaf_entries: usize,
    sst_leaves: usize,
) -> Result<Vec<pb::SstRef>> {
    if ordered_indices.is_empty() {
        return Ok(Vec::new());
    }
    let leaf_cap = leaf_entries.max(1);
    let sst_cap = leaf_cap.saturating_mul(sst_leaves.max(1));

    let futs: Vec<_> = ordered_indices
        .chunks(sst_cap)
        .map(|sst_chunk| async move {
            let mut leaf_pages = Vec::new();
            let mut dir_entries = Vec::new();
            for (leaf_idx, leaf_chunk) in sst_chunk.chunks(leaf_cap).enumerate() {
                let min_key = leaf_chunk
                    .first()
                    .map(|(k, _)| k.clone())
                    .unwrap_or_default();
                let max_key = leaf_chunk
                    .last()
                    .map(|(k, _)| k.clone())
                    .unwrap_or_default();
                leaf_pages.push(encode_idx_base_leaf_ipc(leaf_chunk)?);
                dir_entries.push(pb::LsmLeafDirEntry {
                    leaf_idx: u32::try_from(leaf_idx).map_err(|_| {
                        Error::internal("Index SST leaf index exceeded u32::MAX".to_string())
                    })?,
                    offset: 0,
                    length: 0,
                    content_hash: Vec::new(),
                    min_frag_id: 0,
                    max_frag_id: 0,
                    min_key,
                    max_key,
                    num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                        Error::internal("Index SST leaf entry count exceeded u32::MAX".to_string())
                    })?,
                    visible_rows_prefix_sum: 0,
                    leaf_visible_rows: 0,
                    visible_rows_delta: 0,
                    has_unknown_visible_rows: false,
                });
            }

            let rel_path = format!("_meta/sst/ib-{}.sst", Uuid::new_v4());
            let layout = write_packed_sst(
                object_store,
                base_path,
                &rel_path,
                leaf_pages,
                pb::LsmLayoutDict::default(),
                dir_entries,
                None,
            )
            .await?;
            let min_key = sst_chunk
                .first()
                .map(|(k, _)| k.clone())
                .unwrap_or_default();
            let max_key = sst_chunk.last().map(|(k, _)| k.clone()).unwrap_or_default();
            Ok::<pb::SstRef, Error>(pb::SstRef {
                object: Some(layout.object),
                min_seq: seq,
                max_seq: seq,
                min_frag_id: 0,
                max_frag_id: 0,
                min_key,
                max_key,
                num_entries: sst_chunk.len() as u64,
                visible_rows: None,
                visible_rows_delta: 0,
                has_unknown_visible_rows: false,
                dict_offset: layout.dict_offset,
                dict_len: layout.dict_len,
                dir_offset: layout.dir_offset,
                dir_len: layout.dir_len,
                filter_offset: layout.filter_offset,
                filter_len: layout.filter_len,
                row_id_base: None,
                touched_field_ids: Vec::new(),
                touches_row_spine: false,
                suffix_hash: Vec::new(),
            })
        })
        .collect();
    stream::iter(futs).buffered(8).try_collect().await
}

/// Write sorted index delta actions into 1 immutable index delta SSTable.
pub async fn write_idx_delta_sst(
    object_store: &ObjectStore,
    base_path: &Path,
    min_seq: u64,
    max_seq: u64,
    actions: &[pb::LsmIdxDeltaAction],
    leaf_entries: usize,
) -> Result<pb::SstRef> {
    if actions.is_empty() {
        return Err(Error::invalid_input(
            "Cannot write empty index delta SST".to_string(),
        ));
    }
    let leaf_cap = leaf_entries.max(1);
    let mut leaf_pages = Vec::new();
    let mut dir_entries = Vec::new();
    for (leaf_idx, leaf_chunk) in actions.chunks(leaf_cap).enumerate() {
        leaf_pages.push(encode_idx_delta_leaf_ipc(leaf_chunk)?);
        let min_key = leaf_chunk
            .first()
            .map(|a| a.index_key.clone())
            .unwrap_or_default();
        let max_key = leaf_chunk
            .last()
            .map(|a| a.index_key.clone())
            .unwrap_or_default();
        dir_entries.push(pb::LsmLeafDirEntry {
            leaf_idx: u32::try_from(leaf_idx).map_err(|_| {
                Error::internal("Index delta SST leaf index exceeded u32::MAX".to_string())
            })?,
            offset: 0,
            length: 0,
            content_hash: Vec::new(),
            min_frag_id: 0,
            max_frag_id: 0,
            min_key,
            max_key,
            num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                Error::internal("Index delta SST leaf count exceeded u32::MAX".to_string())
            })?,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: 0,
            visible_rows_delta: 0,
            has_unknown_visible_rows: false,
        });
    }

    let rel_path = format!("_meta/sst/id-{}.sst", Uuid::new_v4());
    let layout = write_packed_sst(
        object_store,
        base_path,
        &rel_path,
        leaf_pages,
        pb::LsmLayoutDict::default(),
        dir_entries,
        None,
    )
    .await?;
    let min_key = actions
        .first()
        .map(|a| a.index_key.clone())
        .unwrap_or_default();
    let max_key = actions
        .last()
        .map(|a| a.index_key.clone())
        .unwrap_or_default();
    Ok(pb::SstRef {
        object: Some(layout.object),
        min_seq,
        max_seq,
        min_frag_id: 0,
        max_frag_id: 0,
        min_key,
        max_key,
        num_entries: actions.len() as u64,
        visible_rows: None,
        visible_rows_delta: 0,
        has_unknown_visible_rows: false,
        dict_offset: layout.dict_offset,
        dict_len: layout.dict_len,
        dir_offset: layout.dir_offset,
        dir_len: layout.dir_len,
        filter_offset: layout.filter_offset,
        filter_len: layout.filter_len,
        row_id_base: None,
        touched_field_ids: Vec::new(),
        touches_row_spine: false,
        suffix_hash: Vec::new(),
    })
}

pub(super) fn decode_layout_dict_block(compressed: &[u8], path: &Path) -> Result<LayoutDictResolver> {
    if compressed.is_empty() {
        return Ok(LayoutDictResolver::default());
    }
    let raw = zstd_decompress(compressed, path, "LsmLayoutDict")?;
    let pb_dict = pb::LsmLayoutDict::decode(raw.as_slice()).map_err(|e| {
        Error::corrupt_file(path.clone(), format!("Failed to decode LsmLayoutDict: {e}"))
    })?;
    Ok(LayoutDictResolver::from_proto(pb_dict))
}

fn decode_leaf_dir_block(compressed: &[u8], path: &Path) -> Result<Vec<pb::LsmLeafDirEntry>> {
    let raw = zstd_decompress(compressed, path, "LsmLeafDirectory")?;
    let dir_pb = pb::LsmLeafDirectory::decode(raw.as_slice()).map_err(|e| {
        Error::corrupt_file(
            path.clone(),
            format!("Failed to decode LsmLeafDirectory: {e}"),
        )
    })?;
    Ok(dir_pb.entries)
}

fn decode_filter_block(raw: &[u8], path: &Path) -> Result<RoaringBitmap> {
    RoaringBitmap::deserialize_from(raw).map_err(|e| {
        Error::corrupt_file(
            path.clone(),
            format!("Failed to decode SST RoaringBitmap filter: {e}"),
        )
    })
}

pub(super) fn leaf_key(key: &str, length: u32, hash: &[u8]) -> String {
    format!("{key}/ipc/{length}/{hash:02x?}")
}

pub(super) fn dict_key(key: &str, pack: &pb::LsmSstPackRef, hash: &[u8]) -> String {
    format!(
        "{key}/dict/{}/{}/{hash:02x?}",
        pack.dict_offset, pack.dict_len
    )
}

fn sst_key(key: &str, sst: &pb::SstRef, hash: &[u8]) -> String {
    format!(
        "{key}/meta/{}/{hash:02x?}",
        blake3::hash(&sst.encode_to_vec())
    )
}

pub(super) fn checked_span(
    offset: u64,
    length: u32,
    size: usize,
    path: &Path,
) -> Result<std::ops::Range<usize>> {
    let start = usize::try_from(offset)
        .map_err(|_| Error::corrupt_file(path.clone(), "SST offset overflow"))?;
    let end = start
        .checked_add(length as usize)
        .filter(|&end| end <= size)
        .ok_or_else(|| Error::corrupt_file(path.clone(), "SST range out of bounds"))?;
    Ok(start..end)
}

// The trailer and the caller's reference must describe the same immutable
// bytes. Only enter this path after verifying a whole-object digest.
fn checked_directory(
    raw: &[u8],
    path: &Path,
    object: Option<&pb::RelativeObjectRef>,
    dict: (u64, u32),
    dir: (u64, u32),
    filter: Option<(u64, u32)>,
) -> Result<Vec<pb::LsmLeafDirEntry>> {
    let malformed =
        || Error::corrupt_file(path.clone(), "Invalid SST size, section bounds or trailer");
    let trailer = raw.last_chunk::<SST_TRAILER_LEN>().ok_or_else(malformed)?;
    let trailer_offset = (raw.len() - SST_TRAILER_LEN) as u64;
    let filter = filter.unwrap_or((trailer_offset, 0));
    if object.map(|obj| obj.file_size_bytes) != Some(raw.len() as u64)
        || trailer[44..] != SST_MAGIC
        || dir.1 == 0
        || dict.0.checked_add(u64::from(dict.1)) != Some(dir.0)
        || dir.0.checked_add(u64::from(dir.1)) != Some(filter.0)
        || filter.0.checked_add(u64::from(filter.1)) != Some(trailer_offset)
    {
        return Err(malformed());
    }
    let ver = u32::from_le_bytes(trailer[40..44].try_into().unwrap());
    if ver != SST_FORMAT_VERSION {
        return Err(Error::not_supported(format!(
            "Unsupported SST version {ver} at {path}"
        )));
    }
    for ((offset, length), section) in [dict, dir, filter]
        .into_iter()
        .zip(trailer[..36].as_chunks::<12>().0)
    {
        if section[..8] != offset.to_le_bytes() || section[8..] != length.to_le_bytes() {
            return Err(malformed());
        }
    }
    let entries = decode_leaf_dir_block(&raw[checked_span(dir.0, dir.1, raw.len(), path)?], path)?;
    if entries.is_empty() || trailer[36..40] != (entries.len() as u32).to_le_bytes() {
        return Err(Error::corrupt_file(
            path.clone(),
            "SST leaf count disagrees with trailer",
        ));
    }
    let mut end = 0;
    for (i, entry) in entries.iter().enumerate() {
        if entry.leaf_idx as usize != i
            || entry.num_entries == 0
            || entry.offset != end
            || entry.length == 0
            || entry.content_hash.len() != 32
        {
            return Err(malformed());
        }
        end = end
            .checked_add(u64::from(entry.length))
            .ok_or_else(malformed)?;
    }
    if end != dict.0 {
        return Err(malformed());
    }
    Ok(entries)
}

fn checked_pack_dict(
    raw: &[u8],
    path: &Path,
    pack: &pb::LsmSstPackRef,
) -> Result<Arc<LayoutDictResolver>> {
    checked_directory(
        raw,
        path,
        pack.object.as_ref(),
        (pack.dict_offset, pack.dict_len),
        (pack.dir_offset, pack.dir_len),
        None,
    )?;
    let span = checked_span(pack.dict_offset, pack.dict_len, raw.len(), path)?;
    Ok(Arc::new(decode_layout_dict_block(&raw[span], path)?))
}

// This format authenticates the dictionary only as part of the entire pack.
// Extract the requested leaf from the same verified GET on a cold miss.
pub(crate) async fn fetch_verified_pack_leaf(
    store: &ObjectStore,
    path: &Path,
    pack: &pb::LsmSstPackRef,
    leaf: &pb::LsmFlatLeafPtr,
    cache: &SstCache,
) -> Result<(Arc<LayoutDictResolver>, Arc<RecordBatch>)> {
    let obj = pack
        .object
        .as_ref()
        .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing L2 pack object"))?;
    let key = cache.object_key(store, path);
    let dict_key = dict_key(&key, pack, &obj.content_hash);
    let resolver = if pack.dict_len == 0 {
        Arc::new(LayoutDictResolver::default())
    } else if let Some(dict) = cache.get_pack_dict(&dict_key) {
        dict
    } else {
        let lock = cache.dict_load_lock(&dict_key);
        let _guard = lock.lock().await;
        if let Some(dict) = cache.get_pack_dict(&dict_key) {
            dict
        } else {
            let raw = store.read_object(path).await?.bytes().await?;
            verify_content_hash(&raw, &obj.content_hash, path)?;
            let dict = checked_pack_dict(&raw, path, pack)?;
            let span = checked_span(leaf.offset, leaf.length, raw.len(), path)?;
            verify_content_hash(&raw[span.clone()], &leaf.content_hash, path)?;
            // A sliced Bytes would retain the full underlying pack in a single cache entry.
            let batch =
                decode_ipc_leaf_stream(bytes::Bytes::copy_from_slice(&raw[span]), "L2 leaf")?;
            validate_frag_base_leaf(&batch, leaf)?;
            cache.insert_leaf_batch(
                leaf_key(&key, leaf.length, &leaf.content_hash),
                leaf.offset,
                Arc::clone(&batch),
            );
            cache.insert_pack_dict(dict_key, Arc::clone(&dict));
            return Ok((dict, batch));
        }
    };
    let batch = fetch_leaf_batch_cached(
        store,
        path,
        leaf.offset,
        leaf.length,
        &leaf.content_hash,
        Some(cache),
    )
    .await?;
    validate_frag_base_leaf(&batch, leaf)?;
    Ok((resolver, batch))
}

// The caller groups sorted unique IDs by leaf, then by immutable pack.
// Keep the wire ranges together for scheduling, but decode only one missed
// batch at a time. Every ID gets an explicit hit or verified absence.
pub(crate) async fn lookup_pack_ids(
    store: &Arc<ObjectStore>,
    path: &Path,
    pack: &pb::LsmSstPackRef,
    groups: &[(&pb::LsmFlatLeafPtr, Vec<u64>)],
    cache: &SstCache,
) -> Result<Vec<(u64, Option<Fragment>)>> {
    let mut out = Vec::new();
    if let [(leaf, ids)] = groups {
        let (dict, batch) = fetch_verified_pack_leaf(store, path, pack, leaf, cache).await?;
        for &id in ids {
            out.push((id, lookup_frag_base_batch_by_id(&batch, id, &dict)?));
        }
        return Ok(out);
    }

    let obj = pack
        .object
        .as_ref()
        .ok_or_else(|| Error::corrupt_file(path.clone(), "Missing L2 pack object"))?;
    let key = cache.object_key(store, path);
    let dict_key = dict_key(&key, pack, &obj.content_hash);
    let mut raw = None;
    let dict = if pack.dict_len == 0 {
        Arc::new(LayoutDictResolver::default())
    } else if let Some(dict) = cache.get_pack_dict(&dict_key) {
        dict
    } else {
        let bytes = store.read_object(path).await?.bytes().await?;
        verify_content_hash(&bytes, &obj.content_hash, path)?;
        let dict = checked_pack_dict(&bytes, path, pack)?;
        cache.insert_pack_dict(dict_key, Arc::clone(&dict));
        raw = Some(bytes);
        dict
    };

    let mut missing = Vec::new();
    let mut ranges = Vec::new();
    for (leaf, ids) in groups {
        let batch_key = leaf_key(&key, leaf.length, &leaf.content_hash);
        if let Some(batch) = cache.get_leaf_batch(&batch_key, leaf.offset) {
            validate_frag_base_leaf(&batch, leaf)?;
            for &id in ids {
                out.push((id, lookup_frag_base_batch_by_id(&batch, id, &dict)?));
            }
        } else {
            let end = leaf
                .offset
                .checked_add(u64::from(leaf.length))
                .filter(|&end| end <= obj.file_size_bytes)
                .ok_or_else(|| Error::corrupt_file(path.clone(), "Invalid L2 leaf range"))?;
            ranges.push(leaf.offset..end);
            missing.push((*leaf, ids, batch_key));
        }
    }
    let buffers = if let Some(bytes) = raw {
        ranges
            .into_iter()
            .map(|range| {
                let span = checked_span(
                    range.start,
                    (range.end - range.start) as u32,
                    bytes.len(),
                    path,
                )?;
                Ok::<_, Error>(bytes.slice(span))
            })
            .collect::<Result<Vec<_>>>()?
    } else if !ranges.is_empty() {
        let scheduler = ScanScheduler::new(
            Arc::clone(store),
            SchedulerConfig::new(DEFAULT_SST_CACHE_BYTES as u64),
        );
        let file = scheduler.open_file_for_ranges(path).await?;
        file.submit_request(ranges, 0).await?
    } else {
        Vec::new()
    };
    if buffers.len() != missing.len() {
        return Err(Error::corrupt_file(
            path.clone(),
            "Incomplete L2 range response",
        ));
    }
    for ((leaf, ids, batch_key), bytes) in missing.into_iter().zip(buffers) {
        verify_content_hash(&bytes, &leaf.content_hash, path)?;
        let batch = decode_ipc_leaf_stream(bytes::Bytes::copy_from_slice(&bytes), "L2 leaf")?;
        validate_frag_base_leaf(&batch, leaf)?;
        for &id in ids {
            out.push((id, lookup_frag_base_batch_by_id(&batch, id, &dict)?));
        }
        cache.insert_leaf_batch(batch_key, leaf.offset, batch);
    }
    Ok(out)
}

/// Raw dictionary utility. The range lacks an independent digest, so it is isolated
/// from the verified cache used for all manifest reads.
pub async fn fetch_pack_dict_cached(
    object_store: &ObjectStore,
    full_path: &Path,
    dict_offset: u64,
    dict_len: u32,
    cache: Option<&SstCache>,
) -> Result<Arc<LayoutDictResolver>> {
    if dict_len == 0 {
        return Ok(Arc::new(LayoutDictResolver::default()));
    }
    let cache_key = cache
        .map(|sc| {
            format!(
                "{}/raw-dict/{dict_offset}/{dict_len}",
                sc.object_key(object_store, full_path)
            )
        })
        .unwrap_or_default();
    if let Some(sc) = cache
        && let Some(cached) = sc.get_pack_dict(&cache_key)
    {
        return Ok(cached);
    }
    let inflight = cache.map(|sc| sc.dict_load_lock(&cache_key));
    let _guard = match inflight.as_ref() {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };
    if let Some(sc) = cache
        && let Some(cached) = sc.get_pack_dict(&cache_key)
    {
        return Ok(cached);
    }
    let end = dict_offset
        .checked_add(u64::from(dict_len))
        .ok_or_else(|| Error::corrupt_file(full_path.clone(), "dict range overflow"))?;
    let bytes = object_store.read_range(full_path, dict_offset..end).await?;
    let resolver = Arc::new(decode_layout_dict_block(&bytes, full_path)?);
    if let Some(sc) = cache {
        sc.insert_pack_dict(cache_key, Arc::clone(&resolver));
    }
    Ok(resolver)
}

/// Fetch, BLAKE3-verify, zero-copy decode, and cache one Arrow IPC leaf `RecordBatch`
/// by exact byte range (0 GETs warm, 1 exact Range GET cold).
#[allow(clippy::too_many_arguments)]
pub async fn fetch_leaf_batch_cached(
    object_store: &ObjectStore,
    full_path: &Path,
    leaf_offset: u64,
    leaf_length: u32,
    expected_hash: &[u8],
    cache: Option<&SstCache>,
) -> Result<Arc<RecordBatch>> {
    let cache_key = cache
        .map(|sc| {
            leaf_key(
                &sc.object_key(object_store, full_path),
                leaf_length,
                expected_hash,
            )
        })
        .unwrap_or_default();
    if let Some(sc) = cache
        && let Some(batch) = sc.get_leaf_batch(&cache_key, leaf_offset)
    {
        return Ok(batch);
    }
    let inflight = cache.map(|sc| sc.leaf_load_lock(&cache_key, leaf_offset));
    let _guard = match inflight.as_ref() {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };
    if let Some(sc) = cache
        && let Some(batch) = sc.get_leaf_batch(&cache_key, leaf_offset)
    {
        return Ok(batch);
    }
    let end = leaf_offset
        .checked_add(u64::from(leaf_length))
        .ok_or_else(|| Error::corrupt_file(full_path.clone(), "leaf range overflow"))?;
    let ipc_bytes = object_store.read_range(full_path, leaf_offset..end).await?;
    verify_content_hash(&ipc_bytes, expected_hash, full_path)?;
    let batch = decode_ipc_leaf_stream(ipc_bytes, "leaf_page")?;
    if let Some(sc) = cache {
        sc.insert_leaf_batch(cache_key, leaf_offset, Arc::clone(&batch));
    }
    Ok(batch)
}

/// Read an entire L2 fragment base pack in 1 whole-object GET, verify its BLAKE3 content hash,
/// and decode all Arrow IPC leaves in parallel via `rayon` (zero footer round-trips!).
pub async fn read_whole_frag_base_pack(
    object_store: &ObjectStore,
    full_path: &Path,
    expected_hash: &[u8],
    pack: &pb::LsmSstPackRef,
    pack_leaves: &[&pb::LsmFlatLeafPtr],
    cache: Option<&SstCache>,
) -> Result<Vec<Fragment>> {
    let raw = object_store.read_object(full_path).await?.bytes().await?;
    verify_content_hash(&raw, expected_hash, full_path)?;

    let resolver = checked_pack_dict(&raw, full_path, pack)?;
    if let Some(sc) = cache {
        sc.insert_pack_dict(
            dict_key(&sc.object_key(object_store, full_path), pack, expected_hash),
            Arc::clone(&resolver),
        );
    }

    let per_leaf = pack_leaves
        .par_iter()
        .map(|leaf| {
            let span = checked_span(leaf.offset, leaf.length, raw.len(), full_path)?;
            verify_content_hash(&raw[span.clone()], &leaf.content_hash, full_path)?;
            let batch = decode_ipc_leaf_stream(raw.slice(span), "L2 leaf_page")?;
            validate_frag_base_leaf(&batch, leaf)?;
            materialize_frag_base_batch(&batch, &resolver)
        })
        .collect::<Result<Vec<_>>>()?;
    let mut out = Vec::with_capacity(per_leaf.iter().map(Vec::len).sum());
    for frags in per_leaf {
        out.extend(frags);
    }
    Ok(out)
}

/// Open a delta or index SSTable's metadata (`LayoutDict`, `LeafDirectory`, optional `RoaringBitmap`).
///
/// - Warm hit: 0 GETs.
/// - Cold small SST (`<= 64 KiB`): 1 whole-object GET that populates both `CachedSstMeta` AND
///   every decompressed leaf page into `SstCache` in a single RTT.
/// - Cold large SST (`> 64 KiB`): verify the whole object before trusting the filter.
pub async fn open_sst_meta(
    object_store: &ObjectStore,
    full_path: &Path,
    sst_ref: &pb::SstRef,
    expected_hash: &[u8],
    file_size_bytes: u64,
    cache: Option<&SstCache>,
) -> Result<CachedSstMeta> {
    let cache_key = cache
        .map(|sc| {
            sst_key(
                &sc.object_key(object_store, full_path),
                sst_ref,
                expected_hash,
            )
        })
        .unwrap_or_default();
    if let Some(sc) = cache
        && let Some(cached) = sc.get(&cache_key)
    {
        return Ok(cached);
    }
    let inflight = cache.map(|sc| sc.sst_open_lock(&cache_key));
    let _guard = match inflight.as_ref() {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };
    if let Some(sc) = cache
        && let Some(cached) = sc.get(&cache_key)
    {
        return Ok(cached);
    }

    // Independent suffix authentication: for large delta SSTs carrying a 32-byte `suffix_hash`,
    // fetch ONLY `[dict_offset..filter_end]` in 1 small Range GET instead of reading the whole SST.
    if file_size_bytes > SMALL_SST_WHOLE_FETCH_BYTES
        && sst_ref.suffix_hash.len() == 32
        && sst_ref.dict_offset <= sst_ref.dir_offset
        && sst_ref.dir_offset <= sst_ref.filter_offset
    {
        let suffix_start = sst_ref.dict_offset;
        let suffix_end = sst_ref
            .filter_offset
            .checked_add(u64::from(sst_ref.filter_len))
            .ok_or_else(|| Error::corrupt_file(full_path.clone(), "SST suffix range overflow"))?;
        let suffix_bytes = object_store
            .read_range(full_path, suffix_start..suffix_end)
            .await?;
        verify_content_hash(&suffix_bytes, &sst_ref.suffix_hash, full_path)?;
        let dict_rel = 0usize;
        let dict_end = sst_ref.dict_len as usize;
        let dir_rel = (sst_ref.dir_offset - suffix_start) as usize;
        let dir_end = dir_rel + sst_ref.dir_len as usize;
        let filter_rel = (sst_ref.filter_offset - suffix_start) as usize;
        let filter_end = filter_rel + sst_ref.filter_len as usize;
        if dict_end > suffix_bytes.len()
            || dir_end > suffix_bytes.len()
            || filter_end > suffix_bytes.len()
        {
            return Err(Error::corrupt_file(
                full_path.clone(),
                "SST suffix bounds out of range",
            ));
        }
        let dict = decode_layout_dict_block(&suffix_bytes[dict_rel..dict_end], full_path)?;
        let dir = decode_leaf_dir_block(&suffix_bytes[dir_rel..dir_end], full_path)?;
        let filter = if sst_ref.filter_len > 0 {
            Some(decode_filter_block(
                &suffix_bytes[filter_rel..filter_end],
                full_path,
            )?)
        } else {
            None
        };
        let meta = CachedSstMeta {
            cache_key: cache_key.clone(),
            layout_dict: Arc::new(dict),
            leaf_dir: Arc::new(dir),
            frag_filter: filter.map(Arc::new),
        };
        if let Some(sc) = cache {
            sc.insert(cache_key, meta.clone());
        }
        return Ok(meta);
    }

    let raw = object_store.read_object(full_path).await?.bytes().await?;
    verify_content_hash(&raw, expected_hash, full_path)?;
    let (dict, dir, filter) = parse_sst_metadata(&raw, sst_ref, full_path)?;
    if let Some(sc) = cache
        && (file_size_bytes <= SMALL_SST_WHOLE_FETCH_BYTES
            || (dir.len() <= 8 && raw.len() <= sc.leaf_budget_bytes() / 4))
    {
        let key = sc.object_key(object_store, full_path);
        for entry in &dir {
            let span = checked_span(entry.offset, entry.length, raw.len(), full_path)?;
            verify_content_hash(&raw[span.clone()], &entry.content_hash, full_path)?;
            let batch = decode_ipc_leaf_stream(
                bytes::Bytes::copy_from_slice(&raw[span]),
                "small_sst_leaf",
            )?;
            sc.insert_leaf_batch(
                leaf_key(&key, entry.length, &entry.content_hash),
                entry.offset,
                batch,
            );
        }
    }
    let meta = CachedSstMeta {
        cache_key: cache_key.clone(),
        layout_dict: Arc::new(dict),
        leaf_dir: Arc::new(dir),
        frag_filter: filter.map(Arc::new),
    };
    if let Some(sc) = cache {
        sc.insert(cache_key, meta.clone());
    }
    Ok(meta)
}

fn parse_sst_metadata(
    buf: &[u8],
    sst_ref: &pb::SstRef,
    full_path: &Path,
) -> Result<(
    LayoutDictResolver,
    Vec<pb::LsmLeafDirEntry>,
    Option<RoaringBitmap>,
)> {
    let dir = checked_directory(
        buf,
        full_path,
        sst_ref.object.as_ref(),
        (sst_ref.dict_offset, sst_ref.dict_len),
        (sst_ref.dir_offset, sst_ref.dir_len),
        Some((sst_ref.filter_offset, sst_ref.filter_len)),
    )?;
    let dict = decode_layout_dict_block(
        &buf[checked_span(sst_ref.dict_offset, sst_ref.dict_len, buf.len(), full_path)?],
        full_path,
    )?;
    let filter = if sst_ref.filter_len > 0 {
        Some(decode_filter_block(
            &buf[checked_span(
                sst_ref.filter_offset,
                sst_ref.filter_len,
                buf.len(),
                full_path,
            )?],
            full_path,
        )?)
    } else {
        None
    };
    Ok((dict, dir, filter))
}

/// Read all Arrow IPC leaves + metadata from a delta or index SSTable in 1 whole-object GET.
pub async fn read_whole_sst_leaves(
    object_store: &ObjectStore,
    full_path: &Path,
    sst_ref: &pb::SstRef,
    expected_hash: &[u8],
    cache: Option<&SstCache>,
) -> Result<(CachedSstMeta, Vec<Arc<RecordBatch>>)> {
    read_whole_sst_leaves_with_budget(object_store, full_path, sst_ref, expected_hash, cache, None)
        .await
}

pub(super) async fn read_whole_sst_leaves_with_budget(
    object_store: &ObjectStore,
    full_path: &Path,
    sst_ref: &pb::SstRef,
    expected_hash: &[u8],
    cache: Option<&SstCache>,
    prefix_budget: Option<&AtomicUsize>,
) -> Result<(CachedSstMeta, Vec<Arc<RecordBatch>>)> {
    let raw = object_store.read_object(full_path).await?.bytes().await?;
    verify_content_hash(&raw, expected_hash, full_path)?;
    let (dict, dir, filter) = parse_sst_metadata(&raw, sst_ref, full_path)?;
    let cache_key = cache
        .map(|sc| {
            sst_key(
                &sc.object_key(object_store, full_path),
                sst_ref,
                expected_hash,
            )
        })
        .unwrap_or_default();

    let spans: Vec<(u64, usize, usize)> = dir
        .iter()
        .map(|entry| {
            let s = entry.offset as usize;
            let e = s
                .checked_add(entry.length as usize)
                .filter(|&end| end <= raw.len())
                .ok_or_else(|| {
                    Error::corrupt_file(full_path.clone(), "SST leaf byte range out of bounds")
                })?;
            verify_content_hash(&raw[s..e], &entry.content_hash, full_path)?;
            Ok((entry.offset, s, e))
        })
        .collect::<Result<Vec<_>>>()?;

    let decode = |&(_, s, e): &(u64, usize, usize)| {
        decode_ipc_leaf_stream_with_budget(
            bytes::Bytes::copy_from_slice(&raw[s..e]),
            "sst_leaf",
            prefix_budget,
        )
    };
    let batches = if spans.len() > 1 {
        spans.par_iter().map(decode).collect::<Result<Vec<_>>>()?
    } else {
        spans.iter().map(decode).collect::<Result<Vec<_>>>()?
    };

    if let Some(sc) = cache {
        let key = sc.object_key(object_store, full_path);
        for (entry, batch) in dir.iter().zip(&batches) {
            sc.insert_leaf_batch(
                leaf_key(&key, entry.length, &entry.content_hash),
                entry.offset,
                Arc::clone(batch),
            );
        }
    }
    let meta = CachedSstMeta {
        cache_key: cache_key.clone(),
        layout_dict: Arc::new(dict),
        leaf_dir: Arc::new(dir),
        frag_filter: filter.map(Arc::new),
    };
    if let Some(sc) = cache {
        sc.insert(cache_key, meta.clone());
    }
    Ok((meta, batches))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{DataFile, DeletionFile, DeletionFileType};
    use lance_file::version::ConcreteFileVersion;
    use std::num::NonZero;

    #[test]
    fn decoded_cache_evicts_by_bytes_and_skips_oversized_entries() {
        let mut lru = BoundedLru::new(100, 1024);
        lru.insert(1, 1, 700);
        lru.insert(2, 2, 700);
        assert_eq!(lru.get(&1), None);
        assert_eq!(lru.get(&2), Some(2));
        lru.insert(3, 3, 2048);
        assert_eq!(lru.len(), 1);
        lru.clear();
        assert_eq!(lru.used, 0);

        let cache = SstCache::with_capacity(1);
        cache.insert_pack_dict("dict".into(), Arc::default());
        cache.insert_superblock("sb".into(), [0; 32], Arc::default());
        assert!(cache.get_pack_dict("dict").is_none());
        assert!(cache.get_superblock("sb", [0; 32]).is_none());
    }

    #[tokio::test]
    async fn test_frag_base_and_delta_sst_roundtrip_and_filter() {
        let (store, base) = ObjectStore::from_uri("memory://sst-test").await.unwrap();
        let store = Arc::new(store);

        let mut sorted = Vec::new();
        for id in 0..20u64 {
            let mut df = DataFile::new(
                format!("{id:08x}.lance"),
                vec![0, 1, 2],
                vec![0, 1, 2],
                ConcreteFileVersion::V2_2,
                NonZero::new(4096),
                None,
            );
            df.file_metadata_size_bytes = NonZero::new(256);
            sorted.push(Fragment {
                id,
                files: vec![df],
                deletion_file: None,
                physical_rows: Some(100),
                row_id_meta: None,
                created_at_version_meta: None,
                last_updated_at_version_meta: None,
                overlays: vec![],
                clustering_id: None,
                metadata: HashMap::new(),
            });
        }

        let (packs, leaves) = write_frag_base_packs(&store, &base, 1, &sorted, 7, 16)
            .await
            .unwrap();
        assert_eq!(packs.len(), 1);
        assert_eq!(packs[0].visible_rows, Some(2000));
        assert_eq!(leaves.len(), 3);
        assert_eq!(leaves[0].visible_rows_prefix_sum, 0);
        assert_eq!(leaves[1].visible_rows_prefix_sum, 700);
        assert_eq!(leaves[2].visible_rows_prefix_sum, 1400);

        let cache = SstCache::default();
        let pack_obj = packs[0].object.as_ref().unwrap();
        let full_path =
            super::super::store::join_relative_path(&base, &pack_obj.relative_path).unwrap();
        store.io_stats_incremental();
        let (dict, leaf1_batch) =
            fetch_verified_pack_leaf(&store, &full_path, &packs[0], &leaves[1], &cache)
                .await
                .unwrap();
        let cold = store.io_stats_incremental();
        assert_eq!(
            (cold.read_iops, cold.read_bytes),
            (1, pack_obj.file_size_bytes)
        );
        fetch_verified_pack_leaf(&store, &full_path, &packs[0], &leaves[1], &cache)
            .await
            .unwrap();
        assert_eq!(store.io_stats_incremental().read_iops, 0);
        fetch_verified_pack_leaf(&store, &full_path, &packs[0], &leaves[2], &cache)
            .await
            .unwrap();
        let warm = store.io_stats_incremental();
        assert_eq!(
            (warm.read_iops, warm.read_bytes),
            (1, u64::from(leaves[2].length))
        );

        let mut wrong = leaves[1].clone();
        wrong.leaf_visible_rows += 1;
        assert!(
            fetch_verified_pack_leaf(&store, &full_path, &packs[0], &wrong, &cache)
                .await
                .is_err()
        );
        wrong = leaves[1].clone();
        wrong.max_frag_id += 1;
        assert!(
            fetch_verified_pack_leaf(&store, &full_path, &packs[0], &wrong, &cache)
                .await
                .is_err()
        );
        wrong = leaves[1].clone();
        wrong.num_entries += 1;
        assert!(
            fetch_verified_pack_leaf(&store, &full_path, &packs[0], &wrong, &cache)
                .await
                .is_err()
        );
        // A cold dictionary costs the entire pack even for a single logical key.
        // A verified dictionary permits the scheduler to coalesce adjacent misses.
        let grouped = SstCache::default();
        store.io_stats_incremental();
        let one = [(&leaves[2], vec![17])];
        let _ = lookup_pack_ids(&store, &full_path, &packs[0], &one, &grouped)
            .await
            .unwrap();
        assert_eq!(
            store.io_stats_incremental().read_bytes,
            pack_obj.file_size_bytes
        );
        let two = [(&leaves[0], vec![0, 3]), (&leaves[1], vec![9, 12])];
        let fetched = lookup_pack_ids(&store, &full_path, &packs[0], &two, &grouped)
            .await
            .unwrap();
        assert_eq!(fetched.len(), 4);
        for (id, fragment) in fetched {
            assert_eq!(fragment.as_ref(), sorted.get(id as usize));
        }
        let grouped_io = store.io_stats_incremental();
        assert_eq!(grouped_io.read_iops, 1);
        assert_eq!(
            grouped_io.read_bytes,
            u64::from(leaves[0].length + leaves[1].length)
        );
        assert!(grouped_io.read_bytes < pack_obj.file_size_bytes);
        let _ = lookup_pack_ids(&store, &full_path, &packs[0], &two, &grouped)
            .await
            .unwrap();
        assert_eq!(store.io_stats_incremental().read_iops, 0);

        let other = ObjectStore::memory();
        assert!(
            fetch_verified_pack_leaf(&other, &full_path, &packs[0], &leaves[1], &cache)
                .await
                .is_err()
        );
        let mut corrupt = leaves[1].clone();
        corrupt.content_hash[0] ^= 1;
        assert!(
            fetch_verified_pack_leaf(&store, &full_path, &packs[0], &corrupt, &cache)
                .await
                .is_err()
        );
        let mut corrupt = packs[0].clone();
        corrupt.object.as_mut().unwrap().content_hash[0] ^= 1;
        assert!(
            fetch_verified_pack_leaf(&store, &full_path, &corrupt, &leaves[1], &cache)
                .await
                .is_err()
        );
        let decoded = materialize_frag_base_batch(&leaf1_batch, &dict).unwrap();
        assert_eq!(decoded.len(), 7);
        assert_eq!(decoded[0], sorted[7]);
        let found = super::super::arrow_leaf::lookup_frag_base_batch_by_id(
            &leaf1_batch,
            sorted[10].id,
            &dict,
        )
        .unwrap()
        .unwrap();
        assert_eq!(found, sorted[10]);
        let (off_frag, local_off) =
            super::super::arrow_leaf::lookup_frag_base_batch_by_offset(&leaf1_batch, 250, &dict)
                .unwrap()
                .unwrap();
        assert_eq!(off_frag, sorted[9]);
        assert_eq!(local_off, 50);

        // Whole-pack scan roundtrip.
        let leaf_refs: Vec<&pb::LsmFlatLeafPtr> = leaves.iter().collect();
        let whole = read_whole_frag_base_pack(
            &store,
            &full_path,
            &pack_obj.content_hash,
            &packs[0],
            &leaf_refs,
            Some(&cache),
        )
        .await
        .unwrap();
        assert_eq!(whole, sorted);

        // Delta SST with RoaringBitmap filter.
        let del = DeletionFile {
            read_version: 2,
            id: 42,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(10),
            base_id: None,
            path: None,
            inline: None,
        };
        let action =
            super::super::codec::make_replace_deletion_action(&sorted[5], Some(&del)).unwrap();
        let delta_ref = write_frag_delta_sst(&store, &base, 2, 2, &[action], 16)
            .await
            .unwrap();
        assert_eq!(delta_ref.visible_rows_delta, -10);
        let delta_obj = delta_ref.object.as_ref().unwrap();
        let delta_path =
            super::super::store::join_relative_path(&base, &delta_obj.relative_path).unwrap();
        let raw = store
            .read_object(&delta_path)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let mut wrong_size = delta_ref.clone();
        wrong_size.object.as_mut().unwrap().file_size_bytes += 1;
        assert!(parse_sst_metadata(&raw, &wrong_size, &delta_path).is_err());
        for offset in [0, 12, 24, 36, 40, 44] {
            let mut corrupt = raw.to_vec();
            corrupt[raw.len() - SST_TRAILER_LEN + offset] ^= 1;
            assert!(parse_sst_metadata(&corrupt, &delta_ref, &delta_path).is_err());
        }
        let dmeta = open_sst_meta(
            &store,
            &delta_path,
            &delta_ref,
            &delta_obj.content_hash,
            delta_obj.file_size_bytes,
            Some(&cache),
        )
        .await
        .unwrap();
        let filter = dmeta.frag_filter.as_ref().unwrap();
        assert!(filter.contains(5));
        assert!(!filter.contains(6));
        let dle = &dmeta.leaf_dir[0];
        let dleaf = fetch_leaf_batch_cached(
            &store,
            &delta_path,
            dle.offset,
            dle.length,
            &dle.content_hash,
            Some(&cache),
        )
        .await
        .unwrap();
        let dactions =
            super::super::arrow_leaf::lookup_frag_delta_batch_by_id(&dleaf, 5, &dmeta.layout_dict)
                .unwrap();
        assert_eq!(dactions.len(), 1);
        assert_eq!(dactions[0].frag_id, 5);
    }
}
