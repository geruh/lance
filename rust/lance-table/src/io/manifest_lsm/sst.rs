// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Native Lance File v2.2 SSTable writer and reader for Metadata LSM.
//!
//! Layout of each `_meta/sst/{uuid}.lance` file:
//! - Column 0: `leaf_page: Binary` (`fullzip + zstd`), 1 row per logical leaf.
//! - Global Buffer 1: SST-local [`pb::LsmLayoutDict`] (empty for `idx`/`fidx` SSTs).
//! - Global Buffer 2: [`pb::LsmLeafDirectory`] routing each leaf row by `order_key`,
//!   `frag_id`, and `visible_rows` / `visible_rows_delta`.
//! - Global Buffer 3 (frag delta SSTs only): serialized `RoaringBitmap` of touched
//!   `frag_id`s so point lookups skip non-matching delta SSTs in 0 leaf Range GETs.

use std::collections::{BTreeMap, HashMap};
use std::hash::Hash;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll};

use arrow_array::builder::BinaryBuilder;
use arrow_array::{Array, BinaryArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::cache::LanceCache;
use lance_core::datatypes::Schema as LanceSchema;
use lance_core::{Error, Result};
use lance_derive::async_trait;
use lance_file::LanceEncodingsIo;
use lance_file::reader::{CachedFileMetadata, FileReader, FileReaderOptions, FilterExpression};
use lance_file::versions;
use lance_file::writer::{FileWriter, FileWriterOptions};
use lance_io::ReadBatchParams;
use lance_io::object_store::ObjectStore;
use lance_io::object_writer::WriteResult;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_io::traits::Writer;
use lance_io::utils::CachedFileSize;
use object_store::path::Path;
use prost::Message;
use roaring::RoaringBitmap;
use tokio::io::AsyncWrite;
use uuid::Uuid;

use crate::format::{Fragment, pb};

use super::codec::{
    LayoutDictBuilder, LayoutDictResolver, action_visible_rows_delta, fragment_visible_rows,
    materialize_delta_action,
};

/// Default logical leaf capacity (entries per `leaf_page` row).
pub const DEFAULT_LEAF_ENTRIES: usize = 2_048;
/// Default maximum leaves per SST (~65,536 fragments -> 8-16 MiB per SST).
pub const DEFAULT_SST_LEAVES: usize = 32;
/// Default `LanceCache` capacity (64 MiB) for SST `fullzip` `rep_index` caching.
pub const DEFAULT_SST_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Default maximum cached SST metadata entries (directories, layout dicts, Roaring filters).
pub const DEFAULT_SST_META_CACHE_ENTRIES: usize = 4_096;
/// Default maximum cached verified Superblock entries.
pub const DEFAULT_SUPERBLOCK_CACHE_ENTRIES: usize = 1_024;
/// Default maximum cached external Schema entries.
pub const DEFAULT_SCHEMA_CACHE_ENTRIES: usize = 1_024;
/// Default maximum cached decoded `fidx` table entries.
pub const DEFAULT_FIDX_CACHE_ENTRIES: usize = 1_024;
/// Default maximum cached raw immutable SST leaf pages (each leaf ~16–64 KiB compressed).
pub const DEFAULT_LEAF_PAGE_CACHE_ENTRIES: usize = 4_096;

/// Bounded LRU map with deterministic entry-count eviction and zero external dependencies.
struct BoundedLru<K, V> {
    max_entries: usize,
    tick: u64,
    entries: HashMap<K, (V, u64)>,
    order: BTreeMap<u64, K>,
}

impl<K: Eq + Hash + Clone, V: Clone> BoundedLru<K, V> {
    fn new(max_entries: usize) -> Self {
        Self {
            max_entries,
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
        let (val, old_tick) = self.entries.get(key)?.clone();
        self.order.remove(&old_tick);
        let new_tick = self.next_tick();
        if let Some(entry) = self.entries.get_mut(key) {
            entry.1 = new_tick;
        }
        self.order.insert(new_tick, key.clone());
        Some(val)
    }

    fn insert(&mut self, key: K, val: V) {
        if self.max_entries == 0 {
            return;
        }
        if let Some((_, old_tick)) = self.entries.remove(&key) {
            self.order.remove(&old_tick);
        }
        while self.entries.len() >= self.max_entries {
            if let Some((oldest_tick, oldest_key)) = self.order.pop_first() {
                let _ = oldest_tick;
                self.entries.remove(&oldest_key);
            } else {
                break;
            }
        }
        let tick = self.next_tick();
        self.order.insert(tick, key.clone());
        self.entries.insert(key, (val, tick));
    }

    fn clear(&mut self) {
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

/// Cached metadata for one immutable SSTable.
#[derive(Clone)]
pub struct CachedSstMeta {
    pub cache_key: String,
    pub file_meta: Arc<CachedFileMetadata>,
    pub layout_dict: Arc<LayoutDictResolver>,
    pub leaf_dir: Arc<Vec<pb::LsmLeafDirEntry>>,
    pub frag_filter: Option<Arc<RoaringBitmap>>,
}

/// Cached `frag_id -> Option<order_key>` lookup table decoded from an immutable `fidx` SST.
pub type CachedFidxMap = HashMap<u64, Option<Vec<u8>>>;

/// Key for immutable `_meta/` metadata objects cached in [`SstCache`]: `(full_path, blake3_hash)`.
type MetaCacheKey = (String, [u8; 32]);

/// Shared bounded cache for immutable SST metadata, Lance File `fullzip` `rep_index` buffers,
/// verified Superblocks, external Schemas, decoded `fidx` tables, and immutable SST leaf pages,
/// with weak-referenced singleflight deduplication for concurrent cold loads.
pub struct SstCache {
    pub lance_cache: Arc<LanceCache>,
    ssts: Mutex<BoundedLru<String, CachedSstMeta>>,
    superblocks: Mutex<BoundedLru<MetaCacheKey, Arc<pb::LsmSuperblock>>>,
    schemas: Mutex<BoundedLru<MetaCacheKey, Arc<LanceSchema>>>,
    fidx_maps: Mutex<BoundedLru<MetaCacheKey, Arc<CachedFidxMap>>>,
    leaf_pages: Mutex<BoundedLru<(String, u32), Bytes>>,
    sst_open_locks: InflightLocks<String>,
    sb_load_locks: InflightLocks<MetaCacheKey>,
    leaf_load_locks: InflightLocks<(String, u32)>,
}

impl Default for SstCache {
    fn default() -> Self {
        Self::with_capacity(DEFAULT_SST_CACHE_BYTES)
    }
}

impl SstCache {
    /// Create a cache with the given byte capacity for Lance File page/rep_index metadata
    /// and default bounded entry limits for SST metadata, Superblocks, Schemas, `fidx` maps,
    /// and immutable SST leaf pages.
    pub fn with_capacity(capacity_bytes: usize) -> Self {
        Self::with_limits(
            capacity_bytes,
            DEFAULT_SST_META_CACHE_ENTRIES,
            DEFAULT_SUPERBLOCK_CACHE_ENTRIES,
            DEFAULT_SCHEMA_CACHE_ENTRIES,
            DEFAULT_FIDX_CACHE_ENTRIES,
        )
    }

    /// Create a cache with explicit byte capacity and per-table entry limits.
    pub fn with_limits(
        capacity_bytes: usize,
        max_ssts: usize,
        max_superblocks: usize,
        max_schemas: usize,
        max_fidx_maps: usize,
    ) -> Self {
        Self {
            lance_cache: Arc::new(LanceCache::with_capacity(capacity_bytes)),
            ssts: Mutex::new(BoundedLru::new(max_ssts)),
            superblocks: Mutex::new(BoundedLru::new(max_superblocks)),
            schemas: Mutex::new(BoundedLru::new(max_schemas)),
            fidx_maps: Mutex::new(BoundedLru::new(max_fidx_maps)),
            leaf_pages: Mutex::new(BoundedLru::new(DEFAULT_LEAF_PAGE_CACHE_ENTRIES)),
            sst_open_locks: InflightLocks::default(),
            sb_load_locks: InflightLocks::default(),
            leaf_load_locks: InflightLocks::default(),
        }
    }

    pub fn get(&self, key: &str) -> Option<CachedSstMeta> {
        self.ssts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&key.to_string())
    }

    pub fn insert(&self, key: String, meta: CachedSstMeta) {
        self.ssts
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(key, meta);
    }

    pub fn get_superblock(&self, path: &str, hash: [u8; 32]) -> Option<Arc<pb::LsmSuperblock>> {
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(path.to_string(), hash))
    }

    pub fn insert_superblock(&self, path: String, hash: [u8; 32], sb: Arc<pb::LsmSuperblock>) {
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((path, hash), sb);
    }

    pub fn get_schema(&self, path: &str, hash: [u8; 32]) -> Option<Arc<LanceSchema>> {
        self.schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(path.to_string(), hash))
    }

    pub fn insert_schema(&self, path: String, hash: [u8; 32], schema: Arc<LanceSchema>) {
        self.schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((path, hash), schema);
    }

    pub fn get_fidx_map(&self, path: &str, hash: [u8; 32]) -> Option<Arc<CachedFidxMap>> {
        self.fidx_maps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(path.to_string(), hash))
    }

    pub fn insert_fidx_map(&self, path: String, hash: [u8; 32], map: Arc<CachedFidxMap>) {
        self.fidx_maps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((path, hash), map);
    }

    pub fn get_leaf_page(&self, sst_key: &str, row_idx: u32) -> Option<Bytes> {
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&(sst_key.to_string(), row_idx))
    }

    pub fn insert_leaf_page(&self, sst_key: String, row_idx: u32, page: Bytes) {
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert((sst_key, row_idx), page);
    }

    pub(crate) fn sst_open_lock(&self, sst_key: &str) -> Arc<tokio::sync::Mutex<()>> {
        self.sst_open_locks.lock_for(sst_key.to_string())
    }

    pub(crate) fn sb_load_lock(&self, path: &str, hash: [u8; 32]) -> Arc<tokio::sync::Mutex<()>> {
        self.sb_load_locks.lock_for((path.to_string(), hash))
    }

    pub(crate) fn leaf_load_lock(
        &self,
        sst_key: &str,
        row_idx: u32,
    ) -> Arc<tokio::sync::Mutex<()>> {
        self.leaf_load_locks
            .lock_for((sst_key.to_string(), row_idx))
    }

    pub fn sst_len(&self) -> usize {
        self.ssts.lock().unwrap_or_else(|e| e.into_inner()).len()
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

    pub fn fidx_len(&self) -> usize {
        self.fidx_maps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn leaf_page_len(&self) -> usize {
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .len()
    }

    pub fn clear(&self) {
        self.ssts.lock().unwrap_or_else(|e| e.into_inner()).clear();
        self.superblocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.schemas
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.fidx_maps
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
        self.leaf_pages
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }
}

/// Verify raw object bytes against an expected 32-byte BLAKE3 content hash.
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

/// In-memory [`Writer`] collecting the exact SST bytes so we compute exact BLAKE3
/// `content_hash`, `file_size_bytes`, and `file_metadata_size_bytes` before atomic PUT.
struct BufferWriter {
    buf: Arc<Mutex<Vec<u8>>>,
}

impl BufferWriter {
    fn new() -> (Self, Arc<Mutex<Vec<u8>>>) {
        let buf = Arc::new(Mutex::new(Vec::with_capacity(64 * 1024)));
        (
            Self {
                buf: Arc::clone(&buf),
            },
            buf,
        )
    }
}

impl AsyncWrite for BufferWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut guard = self.buf.lock().unwrap_or_else(|e| e.into_inner());
        guard.extend_from_slice(data);
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

#[async_trait]
impl Writer for BufferWriter {
    async fn tell(&mut self) -> Result<usize> {
        Ok(self.buf.lock().unwrap_or_else(|e| e.into_inner()).len())
    }

    async fn shutdown(&mut self) -> Result<WriteResult> {
        let size = self.buf.lock().unwrap_or_else(|e| e.into_inner()).len();
        Ok(WriteResult { size, e_tag: None })
    }

    fn needs_batch_flush(&self) -> bool {
        false
    }
}

fn leaf_sst_arrow_schema() -> Arc<ArrowSchema> {
    let mut meta = HashMap::new();
    meta.insert(
        "lance-encoding:structural-encoding".to_string(),
        "fullzip".to_string(),
    );
    meta.insert("lance-encoding:compression".to_string(), "zstd".to_string());
    let field = Field::new("leaf_page", DataType::Binary, false).with_metadata(meta);
    Arc::new(ArrowSchema::new(vec![field]))
}

/// Write raw leaf pages + GB1 (`LsmLayoutDict`) + GB2 (`LsmLeafDirectory`) + optional GB3
/// (`RoaringBitmap`) into an immutable native Lance File v2.2 SSTable under `rel_path`.
async fn write_raw_sst(
    object_store: &ObjectStore,
    base_path: &Path,
    rel_path: &str,
    leaf_pages: Vec<Vec<u8>>,
    layout_dict: pb::LsmLayoutDict,
    leaf_dir: pb::LsmLeafDirectory,
    frag_filter: Option<&RoaringBitmap>,
) -> Result<(pb::RelativeObjectRef, u64)> {
    let arrow_schema = leaf_sst_arrow_schema();
    let lance_schema = LanceSchema::try_from(arrow_schema.as_ref())?;
    let (writer, shared_buf) = BufferWriter::new();
    let mut file_writer: FileWriter = versions::v2_2::create_writer(
        Box::new(writer),
        lance_schema,
        FileWriterOptions::default(),
    )?
    .into();

    let mut builder =
        BinaryBuilder::with_capacity(leaf_pages.len(), leaf_pages.iter().map(Vec::len).sum());
    for page in &leaf_pages {
        builder.append_value(page);
    }
    let array = Arc::new(builder.finish());
    let batch = RecordBatch::try_new(arrow_schema, vec![array])?;
    file_writer.write_batch(&batch).await?;

    let gb1_idx = file_writer
        .add_global_buffer(Bytes::from(layout_dict.encode_to_vec()))
        .await?;
    debug_assert_eq!(gb1_idx, 1);
    let gb2_idx = file_writer
        .add_global_buffer(Bytes::from(leaf_dir.encode_to_vec()))
        .await?;
    debug_assert_eq!(gb2_idx, 2);
    if let Some(bm) = frag_filter {
        let mut raw = Vec::new();
        bm.serialize_into(&mut raw).map_err(|e| {
            Error::internal(format!("Failed to serialize SST RoaringBitmap filter: {e}"))
        })?;
        let gb3_idx = file_writer.add_global_buffer(Bytes::from(raw)).await?;
        debug_assert_eq!(gb3_idx, 3);
    }

    let write_res = file_writer.finish_with_metadata_size().await?;
    let metadata_size_bytes = write_res.metadata_size_bytes().get();
    let raw_bytes = {
        let mut guard = shared_buf.lock().unwrap_or_else(|e| e.into_inner());
        std::mem::take(&mut *guard)
    };
    let file_size_bytes = raw_bytes.len() as u64;
    let content_hash = blake3::hash(&raw_bytes).as_bytes().to_vec();

    let obj_path = super::store::join_relative_path(base_path, rel_path)?;
    object_store.put(&obj_path, &raw_bytes).await?;

    Ok((
        pb::RelativeObjectRef {
            relative_path: rel_path.to_string(),
            base_id: None,
            content_hash,
            file_size_bytes,
        },
        metadata_size_bytes,
    ))
}

/// Write sorted `(order_key, Fragment)` slices into 1+ immutable L2 fragment base SSTables.
pub async fn write_frag_base_ssts(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    ordered_fragments: &[(Vec<u8>, Fragment)],
    leaf_entries: usize,
    sst_leaves: usize,
) -> Result<Vec<pb::SstRef>> {
    if ordered_fragments.is_empty() {
        return Ok(Vec::new());
    }
    let leaf_cap = leaf_entries.max(1);
    let sst_cap = leaf_cap.saturating_mul(sst_leaves.max(1));

    let futs: Vec<_> = ordered_fragments
        .chunks(sst_cap)
        .map(|sst_chunk| async move {
            let mut dict_builder = LayoutDictBuilder::default();
            let mut leaf_pages = Vec::new();
            let mut dir_entries = Vec::new();
            let mut vis_prefix = 0u64;
            let mut sst_has_unknown = false;

            for (row_idx, leaf_chunk) in sst_chunk.chunks(leaf_cap).enumerate() {
                let mut compact_frags = Vec::with_capacity(leaf_chunk.len());
                let mut min_fid = u64::MAX;
                let mut max_fid = 0u64;
                let mut leaf_vis = 0u64;
                let mut leaf_unknown = false;

                for (order_key, frag) in leaf_chunk {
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
                            sst_has_unknown = true;
                        }
                    }
                    compact_frags.push(dict_builder.encode_fragment(order_key, frag)?);
                }

                let leaf_pb = pb::LsmFragLeafPage {
                    fragments: compact_frags,
                };
                leaf_pages.push(leaf_pb.encode_to_vec());

                let min_order_key = leaf_chunk
                    .first()
                    .map(|(k, _)| k.clone())
                    .unwrap_or_default();
                let max_order_key = leaf_chunk
                    .last()
                    .map(|(k, _)| k.clone())
                    .unwrap_or_default();
                dir_entries.push(pb::LsmLeafDirEntry {
                    row_idx: u32::try_from(row_idx).map_err(|_| {
                        Error::internal("SST leaf row_idx exceeded u32::MAX".to_string())
                    })?,
                    min_order_key,
                    max_order_key,
                    min_frag_id: min_fid,
                    max_frag_id: max_fid,
                    num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                        Error::internal("SST leaf entry count exceeded u32::MAX".to_string())
                    })?,
                    visible_rows_prefix_sum: if sst_has_unknown { 0 } else { vis_prefix },
                    leaf_visible_rows: if leaf_unknown { 0 } else { leaf_vis },
                    visible_rows_delta: 0,
                    has_unknown_visible_rows: leaf_unknown,
                });
                if !sst_has_unknown {
                    vis_prefix = vis_prefix.checked_add(leaf_vis).ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "SST visible_rows overflowed u64")
                    })?;
                }
            }

            let rel_path = format!("_meta/sst/fb-{}.lance", Uuid::new_v4());
            let (object, metadata_size_bytes) = write_raw_sst(
                object_store,
                base_path,
                &rel_path,
                leaf_pages,
                dict_builder.finish(),
                pb::LsmLeafDirectory {
                    entries: dir_entries,
                },
                None,
            )
            .await?;

            let min_order_key = sst_chunk
                .first()
                .map(|(k, _)| k.clone())
                .unwrap_or_default();
            let max_order_key = sst_chunk.last().map(|(k, _)| k.clone()).unwrap_or_default();
            Ok::<pb::SstRef, Error>(pb::SstRef {
                object: Some(object),
                min_seq: seq,
                max_seq: seq,
                min_order_key,
                max_order_key,
                num_entries: sst_chunk.len() as u64,
                visible_rows: (!sst_has_unknown).then_some(vis_prefix),
                visible_rows_delta: 0,
                has_unknown_visible_rows: sst_has_unknown,
                file_metadata_size_bytes: Some(metadata_size_bytes),
                row_id_base: None,
                order_key_base: None,
            })
        })
        .collect();
    let sst_refs: Vec<pb::SstRef> = stream::iter(futs).buffered(8).try_collect().await?;

    Ok(sst_refs)
}

/// Write sorted fragment delta actions into 1 immutable L0/L1 delta SSTable with GB3 `RoaringBitmap`.
///
/// `actions` MUST be sorted ascending by `order_key` and contain at most one coalesced action
/// per `frag_id`.
#[allow(clippy::too_many_arguments)]
pub async fn write_frag_delta_sst(
    object_store: &ObjectStore,
    base_path: &Path,
    min_seq: u64,
    max_seq: u64,
    actions: &[pb::LsmFragDeltaAction],
    leaf_entries: usize,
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

    for (row_idx, leaf_chunk) in actions.chunks(leaf_cap).enumerate() {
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
            // Compact UpsertFragment through SST-local LayoutDict for wide-table savings.
            let mut compact_action = action.clone();
            if matches!(
                compact_action.action,
                Some(pb::lsm_frag_delta_action::Action::UpsertFragment(_))
            ) && let Some(pb::lsm_frag_delta_action::Action::UpsertFragment(pb_frag)) =
                compact_action.action.take()
            {
                let frag = Fragment::try_from(pb_frag)?;
                let compact = dict_builder.encode_fragment(&compact_action.order_key, &frag)?;
                compact_action.action = Some(
                    pb::lsm_frag_delta_action::Action::UpsertCompactFragment(compact),
                );
            }
            encoded_actions.push(compact_action);
        }

        if !leaf_unknown {
            sst_delta = sst_delta.checked_add(leaf_delta).ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "SST visible_rows_delta overflowed i64")
            })?;
        }
        let leaf_pb = pb::LsmFragDeltaLeafPage {
            actions: encoded_actions,
        };
        leaf_pages.push(leaf_pb.encode_to_vec());

        let min_order_key = leaf_chunk
            .first()
            .map(|a| a.order_key.clone())
            .unwrap_or_default();
        let max_order_key = leaf_chunk
            .last()
            .map(|a| a.order_key.clone())
            .unwrap_or_default();
        dir_entries.push(pb::LsmLeafDirEntry {
            row_idx: u32::try_from(row_idx).map_err(|_| {
                Error::internal("Delta SST leaf row_idx exceeded u32::MAX".to_string())
            })?,
            min_order_key,
            max_order_key,
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                Error::internal("Delta SST leaf entry count exceeded u32::MAX".to_string())
            })?,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: 0,
            visible_rows_delta: leaf_delta,
            has_unknown_visible_rows: leaf_unknown,
        });
    }

    let rel_path = format!("_meta/sst/fd-{}.lance", Uuid::new_v4());
    let (object, metadata_size_bytes) = write_raw_sst(
        object_store,
        base_path,
        &rel_path,
        leaf_pages,
        dict_builder.finish(),
        pb::LsmLeafDirectory {
            entries: dir_entries,
        },
        Some(&filter),
    )
    .await?;

    let min_order_key = actions
        .first()
        .map(|a| a.order_key.clone())
        .unwrap_or_default();
    let max_order_key = actions
        .last()
        .map(|a| a.order_key.clone())
        .unwrap_or_default();
    Ok(pb::SstRef {
        object: Some(object),
        min_seq,
        max_seq,
        min_order_key,
        max_order_key,
        num_entries: actions.len() as u64,
        visible_rows: None,
        visible_rows_delta: sst_delta,
        has_unknown_visible_rows: sst_has_unknown,
        file_metadata_size_bytes: Some(metadata_size_bytes),
        row_id_base: None,
        order_key_base: None,
    })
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
            for (row_idx, leaf_chunk) in sst_chunk.chunks(leaf_cap).enumerate() {
                let mut keys = Vec::with_capacity(leaf_chunk.len());
                let mut indices_pb = Vec::with_capacity(leaf_chunk.len());
                for (k, v) in leaf_chunk {
                    keys.push(k.clone());
                    indices_pb.push(v.clone());
                }
                let min_order_key = keys.first().cloned().unwrap_or_default();
                let max_order_key = keys.last().cloned().unwrap_or_default();
                let page = pb::LsmIdxLeafPage { keys, indices_pb };
                leaf_pages.push(page.encode_to_vec());
                dir_entries.push(pb::LsmLeafDirEntry {
                    row_idx: u32::try_from(row_idx).map_err(|_| {
                        Error::internal("Index SST leaf row_idx exceeded u32::MAX".to_string())
                    })?,
                    min_order_key,
                    max_order_key,
                    min_frag_id: 0,
                    max_frag_id: 0,
                    num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                        Error::internal("Index SST leaf entry count exceeded u32::MAX".to_string())
                    })?,
                    visible_rows_prefix_sum: 0,
                    leaf_visible_rows: 0,
                    visible_rows_delta: 0,
                    has_unknown_visible_rows: false,
                });
            }

            let rel_path = format!("_meta/sst/ib-{}.lance", Uuid::new_v4());
            let (object, metadata_size_bytes) = write_raw_sst(
                object_store,
                base_path,
                &rel_path,
                leaf_pages,
                pb::LsmLayoutDict::default(),
                pb::LsmLeafDirectory {
                    entries: dir_entries,
                },
                None,
            )
            .await?;
            let min_order_key = sst_chunk
                .first()
                .map(|(k, _)| k.clone())
                .unwrap_or_default();
            let max_order_key = sst_chunk.last().map(|(k, _)| k.clone()).unwrap_or_default();
            Ok::<pb::SstRef, Error>(pb::SstRef {
                object: Some(object),
                min_seq: seq,
                max_seq: seq,
                min_order_key,
                max_order_key,
                num_entries: sst_chunk.len() as u64,
                visible_rows: None,
                visible_rows_delta: 0,
                has_unknown_visible_rows: false,
                file_metadata_size_bytes: Some(metadata_size_bytes),
                row_id_base: None,
                order_key_base: None,
            })
        })
        .collect();
    let refs: Vec<pb::SstRef> = stream::iter(futs).buffered(8).try_collect().await?;

    Ok(refs)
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
    for (row_idx, leaf_chunk) in actions.chunks(leaf_cap).enumerate() {
        let page = pb::LsmIdxDeltaLeafPage {
            actions: leaf_chunk.to_vec(),
        };
        leaf_pages.push(page.encode_to_vec());
        let min_order_key = leaf_chunk
            .first()
            .map(|a| a.index_key.clone())
            .unwrap_or_default();
        let max_order_key = leaf_chunk
            .last()
            .map(|a| a.index_key.clone())
            .unwrap_or_default();
        dir_entries.push(pb::LsmLeafDirEntry {
            row_idx: u32::try_from(row_idx).map_err(|_| {
                Error::internal("Index delta SST leaf row_idx exceeded u32::MAX".to_string())
            })?,
            min_order_key,
            max_order_key,
            min_frag_id: 0,
            max_frag_id: 0,
            num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                Error::internal("Index delta SST leaf count exceeded u32::MAX".to_string())
            })?,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: 0,
            visible_rows_delta: 0,
            has_unknown_visible_rows: false,
        });
    }

    let rel_path = format!("_meta/sst/id-{}.lance", Uuid::new_v4());
    let (object, metadata_size_bytes) = write_raw_sst(
        object_store,
        base_path,
        &rel_path,
        leaf_pages,
        pb::LsmLayoutDict::default(),
        pb::LsmLeafDirectory {
            entries: dir_entries,
        },
        None,
    )
    .await?;
    let min_order_key = actions
        .first()
        .map(|a| a.index_key.clone())
        .unwrap_or_default();
    let max_order_key = actions
        .last()
        .map(|a| a.index_key.clone())
        .unwrap_or_default();
    Ok(pb::SstRef {
        object: Some(object),
        min_seq,
        max_seq,
        min_order_key,
        max_order_key,
        num_entries: actions.len() as u64,
        visible_rows: None,
        visible_rows_delta: 0,
        has_unknown_visible_rows: false,
        file_metadata_size_bytes: Some(metadata_size_bytes),
        row_id_base: None,
        order_key_base: None,
    })
}

/// Write sorted `fidx` redirect entries (`frag_id -> Option<order_key>`) into an immutable SST.
pub async fn write_fidx_sst(
    object_store: &ObjectStore,
    base_path: &Path,
    seq: u64,
    entries: &[pb::FidxEntry],
    leaf_entries: usize,
) -> Result<pb::SstRef> {
    if entries.is_empty() {
        return Err(Error::invalid_input(
            "Cannot write empty fidx SST".to_string(),
        ));
    }
    let leaf_cap = leaf_entries.max(1);
    let mut leaf_pages = Vec::new();
    let mut dir_entries = Vec::new();
    for (row_idx, leaf_chunk) in entries.chunks(leaf_cap).enumerate() {
        let min_fid = leaf_chunk.first().map_or(0, |e| e.frag_id);
        let max_fid = leaf_chunk.last().map_or(0, |e| e.frag_id);
        let page = pb::L0InlineDelta {
            frag_actions: vec![],
            idx_actions: vec![],
            fidx_updates: leaf_chunk.to_vec(),
        };
        leaf_pages.push(page.encode_to_vec());
        dir_entries.push(pb::LsmLeafDirEntry {
            row_idx: u32::try_from(row_idx).map_err(|_| {
                Error::internal("fidx SST leaf row_idx exceeded u32::MAX".to_string())
            })?,
            min_order_key: min_fid.to_be_bytes().to_vec(),
            max_order_key: max_fid.to_be_bytes().to_vec(),
            min_frag_id: min_fid,
            max_frag_id: max_fid,
            num_entries: u32::try_from(leaf_chunk.len()).map_err(|_| {
                Error::internal("fidx SST leaf count exceeded u32::MAX".to_string())
            })?,
            visible_rows_prefix_sum: 0,
            leaf_visible_rows: 0,
            visible_rows_delta: 0,
            has_unknown_visible_rows: false,
        });
    }

    let rel_path = format!("_meta/sst/fx-{}.lance", Uuid::new_v4());
    let (object, metadata_size_bytes) = write_raw_sst(
        object_store,
        base_path,
        &rel_path,
        leaf_pages,
        pb::LsmLayoutDict::default(),
        pb::LsmLeafDirectory {
            entries: dir_entries,
        },
        None,
    )
    .await?;
    let min_fid = entries.first().map_or(0, |e| e.frag_id);
    let max_fid = entries.last().map_or(0, |e| e.frag_id);
    Ok(pb::SstRef {
        object: Some(object),
        min_seq: seq,
        max_seq: seq,
        min_order_key: min_fid.to_be_bytes().to_vec(),
        max_order_key: max_fid.to_be_bytes().to_vec(),
        num_entries: entries.len() as u64,
        visible_rows: None,
        visible_rows_delta: 0,
        has_unknown_visible_rows: false,
        file_metadata_size_bytes: Some(metadata_size_bytes),
        row_id_base: None,
        order_key_base: None,
    })
}

/// Open a native Lance v2.2 SSTable reader with cached `FileMetadata`, GB1, GB2, GB3, and `LanceCache`.
pub async fn open_sst_reader(
    object_store: Arc<ObjectStore>,
    full_path: &Path,
    file_size_bytes: u64,
    has_filter_gb3: bool,
    cache: Option<&SstCache>,
) -> Result<(FileReader, CachedSstMeta)> {
    let scheduler = ScanScheduler::new(
        object_store,
        SchedulerConfig::new(SchedulerConfig::default_io_buffer_bytes()),
    );
    let size_hint = if file_size_bytes > 0 {
        CachedFileSize::new(file_size_bytes)
    } else {
        CachedFileSize::unknown()
    };
    let file_scheduler = scheduler.open_file(full_path, &size_hint).await?;
    let cache_key = full_path.to_string();

    if let Some(sc) = cache
        && let Some(cached) = sc.get(&cache_key)
    {
        let io = Arc::new(LanceEncodingsIo::new(file_scheduler));
        let reader = FileReader::try_open_with_file_metadata(
            io,
            full_path.clone(),
            None,
            Arc::default(),
            cached.file_meta.clone(),
            sc.lance_cache.as_ref(),
            FileReaderOptions::default(),
        )
        .await?;
        return Ok((reader, cached));
    }

    // Coalesce concurrent cold opens of the same immutable SSTable so parallel point lookups
    // share 1 footer/global-buffer S3 fetch instead of issuing duplicate requests.
    let inflight_lock = cache.map(|sc| sc.sst_open_lock(&cache_key));
    let _inflight_guard = match inflight_lock.as_ref() {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };
    if let Some(sc) = cache
        && let Some(cached) = sc.get(&cache_key)
    {
        let io = Arc::new(LanceEncodingsIo::new(file_scheduler));
        let reader = FileReader::try_open_with_file_metadata(
            io,
            full_path.clone(),
            None,
            Arc::default(),
            cached.file_meta.clone(),
            sc.lance_cache.as_ref(),
            FileReaderOptions::default(),
        )
        .await?;
        return Ok((reader, cached));
    }

    let no_cache = LanceCache::no_cache();
    let active_cache = cache.map_or(&no_cache, |c| c.lance_cache.as_ref());
    let reader = FileReader::try_open(
        file_scheduler,
        None,
        Arc::default(),
        active_cache,
        FileReaderOptions::default(),
    )
    .await?;

    let gb1 = reader.read_global_buffer(1).await?;
    let gb2 = reader.read_global_buffer(2).await?;
    let layout_dict_pb = pb::LsmLayoutDict::decode(gb1).map_err(|e| {
        Error::corrupt_file(
            full_path.clone(),
            format!("Failed to decode SST GB1 LsmLayoutDict: {e}"),
        )
    })?;
    let leaf_dir_pb = pb::LsmLeafDirectory::decode(gb2).map_err(|e| {
        Error::corrupt_file(
            full_path.clone(),
            format!("Failed to decode SST GB2 LsmLeafDirectory: {e}"),
        )
    })?;
    let frag_filter = if has_filter_gb3 {
        let gb3 = reader.read_global_buffer(3).await?;
        let bm = RoaringBitmap::deserialize_from(&gb3[..]).map_err(|e| {
            Error::corrupt_file(
                full_path.clone(),
                format!("Failed to decode SST GB3 RoaringBitmap: {e}"),
            )
        })?;
        Some(Arc::new(bm))
    } else {
        None
    };

    let meta = CachedSstMeta {
        cache_key: cache_key.clone(),
        file_meta: reader.metadata().clone(),
        layout_dict: Arc::new(LayoutDictResolver::from_proto(layout_dict_pb)),
        leaf_dir: Arc::new(leaf_dir_pb.entries),
        frag_filter,
    };
    if let Some(sc) = cache {
        sc.insert(cache_key, meta.clone());
    }
    Ok((reader, meta))
}

fn extract_binary_column(batch: &RecordBatch) -> Result<&BinaryArray> {
    let col = batch
        .column_by_name("leaf_page")
        .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "SST missing leaf_page column"))?;
    col.as_any().downcast_ref::<BinaryArray>().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            "SST leaf_page column has unexpected Arrow type (expected Binary)",
        )
    })
}

/// Read one logical leaf row from an open SST [`FileReader`] (1 Range GET when cached).
pub async fn read_sst_leaf_bytes(reader: &FileReader, row_idx: u32) -> Result<Bytes> {
    let params = ReadBatchParams::Range(row_idx as usize..(row_idx as usize + 1));
    let stream = reader
        .read_stream(params, 1, 1, FilterExpression::no_filter())
        .await?;
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    for batch in batches {
        let arr = extract_binary_column(&batch)?;
        if !arr.is_empty() {
            return Ok(Bytes::copy_from_slice(arr.value(0)));
        }
    }
    Err(Error::corrupt_file_named(
        "manifest_lsm",
        format!("SST leaf row_idx {row_idx} returned empty batch"),
    ))
}

/// Read one logical leaf row using [`SstCache`]'s bounded LRU leaf-page cache and singleflight
/// deduplication (0 S3 GETs on warm hit; 1 Range GET per unique cold leaf).
pub async fn read_sst_leaf_bytes_cached(
    reader: &FileReader,
    meta: &CachedSstMeta,
    row_idx: u32,
    cache: Option<&SstCache>,
) -> Result<Bytes> {
    if let Some(sc) = cache
        && let Some(page) = sc.get_leaf_page(&meta.cache_key, row_idx)
    {
        return Ok(page);
    }
    let inflight_lock = cache.map(|sc| sc.leaf_load_lock(&meta.cache_key, row_idx));
    let _inflight_guard = match inflight_lock.as_ref() {
        Some(lock) => Some(lock.lock().await),
        None => None,
    };
    if let Some(sc) = cache
        && let Some(page) = sc.get_leaf_page(&meta.cache_key, row_idx)
    {
        return Ok(page);
    }
    let page = read_sst_leaf_bytes(reader, row_idx).await?;
    if let Some(sc) = cache {
        sc.insert_leaf_page(meta.cache_key.clone(), row_idx, page.clone());
    }
    Ok(page)
}

/// Read all logical leaf rows from an open SST [`FileReader`].
pub async fn read_all_sst_leaf_bytes(reader: &FileReader) -> Result<Vec<Bytes>> {
    let num_rows = reader.metadata().num_rows as u32;
    if num_rows == 0 {
        return Ok(Vec::new());
    }
    let stream = reader
        .read_stream(
            ReadBatchParams::RangeFull,
            num_rows.min(1024),
            4,
            FilterExpression::no_filter(),
        )
        .await?;
    let batches: Vec<RecordBatch> = stream.try_collect().await?;
    let mut pages = Vec::with_capacity(num_rows as usize);
    for batch in batches {
        let arr = extract_binary_column(&batch)?;
        for i in 0..arr.len() {
            pages.push(Bytes::copy_from_slice(arr.value(i)));
        }
    }
    Ok(pages)
}

/// Decode one L2 fragment base leaf row into `(order_key, Fragment)` records.
pub fn decode_frag_base_leaf(
    leaf_bytes: &[u8],
    dict: &LayoutDictResolver,
) -> Result<Vec<(Vec<u8>, Fragment)>> {
    let page = pb::LsmFragLeafPage::decode(leaf_bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode LsmFragLeafPage: {e}"),
        )
    })?;
    let mut out = Vec::with_capacity(page.fragments.len());
    for compact in page.fragments {
        out.push(dict.decode_fragment(compact)?);
    }
    Ok(out)
}

/// Decode one L0/L1 fragment delta leaf row into materialized [`pb::LsmFragDeltaAction`]s.
pub fn decode_frag_delta_leaf(
    leaf_bytes: &[u8],
    dict: &LayoutDictResolver,
) -> Result<Vec<pb::LsmFragDeltaAction>> {
    let page = pb::LsmFragDeltaLeafPage::decode(leaf_bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode LsmFragDeltaLeafPage: {e}"),
        )
    })?;
    let mut out = Vec::with_capacity(page.actions.len());
    for action in page.actions {
        out.push(materialize_delta_action(action, Some(dict))?);
    }
    Ok(out)
}

/// Decode one L2 index base leaf row into `(index_key, pb_index_bytes)` pairs.
pub fn decode_idx_base_leaf(leaf_bytes: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let page = pb::LsmIdxLeafPage::decode(leaf_bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode LsmIdxLeafPage: {e}"),
        )
    })?;
    if page.keys.len() != page.indices_pb.len() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "LsmIdxLeafPage keys len ({}) != indices_pb len ({})",
                page.keys.len(),
                page.indices_pb.len()
            ),
        ));
    }
    Ok(page.keys.into_iter().zip(page.indices_pb).collect())
}

/// Decode one L0/L1 index delta leaf row into [`pb::LsmIdxDeltaAction`]s.
pub fn decode_idx_delta_leaf(leaf_bytes: &[u8]) -> Result<Vec<pb::LsmIdxDeltaAction>> {
    let page = pb::LsmIdxDeltaLeafPage::decode(leaf_bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode LsmIdxDeltaLeafPage: {e}"),
        )
    })?;
    Ok(page.actions)
}

/// Decode one `fidx` SST leaf row into [`pb::FidxEntry`]s.
pub fn decode_fidx_leaf(leaf_bytes: &[u8]) -> Result<Vec<pb::FidxEntry>> {
    let page = pb::L0InlineDelta::decode(leaf_bytes).map_err(|e| {
        Error::corrupt_file_named("manifest_lsm", format!("Failed to decode fidx leaf: {e}"))
    })?;
    Ok(page.fidx_updates)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{DataFile, DeletionFile, DeletionFileType};
    use lance_file::version::ConcreteFileVersion;
    use std::num::NonZero;

    #[tokio::test]
    async fn test_frag_base_and_delta_sst_roundtrip_and_filter() {
        let (store, base) = ObjectStore::from_uri("memory://sst-test").await.unwrap();
        let store = Arc::new(store);

        let mut ordered = Vec::new();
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
            let frag = Fragment {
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
            };
            ordered.push(((id as u32).to_be_bytes().to_vec(), frag));
        }

        let sst_refs = write_frag_base_ssts(&store, &base, 1, &ordered, 7, 16)
            .await
            .unwrap();
        assert_eq!(sst_refs.len(), 1);
        assert_eq!(sst_refs[0].visible_rows, Some(2000));
        assert!(sst_refs[0].file_metadata_size_bytes.is_some());

        let cache = SstCache::default();
        let full_path = super::super::store::join_relative_path(
            &base,
            sst_refs[0].object.as_ref().unwrap().relative_path.as_str(),
        )
        .unwrap();
        let (reader, meta) = open_sst_reader(
            Arc::clone(&store),
            &full_path,
            sst_refs[0].object.as_ref().unwrap().file_size_bytes,
            false,
            Some(&cache),
        )
        .await
        .unwrap();
        assert_eq!(meta.leaf_dir.len(), 3);
        assert_eq!(meta.leaf_dir[0].visible_rows_prefix_sum, 0);
        assert_eq!(meta.leaf_dir[1].visible_rows_prefix_sum, 700);
        assert_eq!(meta.leaf_dir[2].visible_rows_prefix_sum, 1400);

        let leaf1 = read_sst_leaf_bytes(&reader, 1).await.unwrap();
        let decoded = decode_frag_base_leaf(&leaf1, &meta.layout_dict).unwrap();
        assert_eq!(decoded.len(), 7);
        assert_eq!(decoded[0].1, ordered[7].1);

        // Delta SST with GB3 RoaringBitmap filter
        let del = DeletionFile {
            read_version: 2,
            id: 42,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(10),
            base_id: None,
            path: None,
            inline: None,
        };
        let action = super::super::codec::make_replace_deletion_action(
            ordered[5].0.clone(),
            &ordered[5].1,
            Some(&del),
        )
        .unwrap();
        let delta_ref = write_frag_delta_sst(&store, &base, 2, 2, &[action], 16)
            .await
            .unwrap();
        assert_eq!(delta_ref.visible_rows_delta, -10);
        let delta_path = super::super::store::join_relative_path(
            &base,
            delta_ref.object.as_ref().unwrap().relative_path.as_str(),
        )
        .unwrap();
        let (dreader, dmeta) = open_sst_reader(
            Arc::clone(&store),
            &delta_path,
            delta_ref.object.as_ref().unwrap().file_size_bytes,
            true,
            Some(&cache),
        )
        .await
        .unwrap();
        let filter = dmeta.frag_filter.as_ref().unwrap();
        assert!(filter.contains(5));
        assert!(!filter.contains(6));
        let dleaf = read_sst_leaf_bytes(&dreader, 0).await.unwrap();
        let dactions = decode_frag_delta_leaf(&dleaf, &dmeta.layout_dict).unwrap();
        assert_eq!(dactions.len(), 1);
        assert_eq!(dactions[0].frag_id, 5);
    }
}
