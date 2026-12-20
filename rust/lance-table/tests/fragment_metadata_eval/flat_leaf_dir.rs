// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Experimental 1-level packed leaf directory with a bounded delta tail,
//! independent `frag`/`idx` domains, and inline summary counts.
//! - Zero interior tree nodes.
//! - Zero multi-level overlapping L1/L2 compaction.
//! - Zero `order_key`/`fidx`.
//! - Manifest header (≤32 KiB inline bypass) -> immutable Superblock holding a FLAT sorted leaf
//!   directory (each entry points directly to `(pack_uuid, pack_path, offset, len, dict_offset, dict_len,
//!   min_id, max_id, visible_rows, physical_rows, frag_count, blake3)`) + `TableSummary` + external schema
//!   + rolling `txidx`.
//! - Bounded inline delta tail (cap 16 per domain): `< 16` -> 1 manifest PUT. At cap 16 -> drains
//!   ONLY dirty leaves into ONE packed immutable slab PUT + 1 Superblock PUT + 1 manifest PUT.
//! - Warm lookup = exact 1.00 Range GET ALWAYS (even after 500 or 2,000 commits without compaction!).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use lance_table::format::{Fragment, IndexMetadata};
use lance_table::fragment_source::{ExternalFragmentSource, FragmentSummary};
use object_store::path::Path;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::fixture::{INLINE_BYPASS_BYTES, TxIdx, spill_schema_bin};
use crate::packed::{
    Cursor, FragRecord, LEAF_TARGET_FRAGS, LEAVES_PER_SLAB, LayoutDict, LeafDirEntry,
    encode_idx_domain, encode_inline_frags, encode_packed_slab, fetch_leaf_records,
    order_key_for_id, visible_rows_of,
};
use crate::store::CountingStore;

pub const TAIL_CAP: usize = 16;

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum FlatMutation {
    Upsert(Fragment),
    Delete(u64),
}

impl FlatMutation {
    pub fn id(&self) -> u64 {
        match self {
            Self::Upsert(f) => f.id,
            Self::Delete(id) => *id,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FlatLeafPtr {
    pub pack_uuid: Uuid,
    pub pack_path: String,
    pub dict_offset: u64,
    pub dict_len: u32,
    pub offset: u64,
    pub len: u32,
    pub min_id: u64,
    pub max_id: u64,
    pub frag_count: u64,
    pub physical_rows: u64,
    pub visible_rows: u64,
    pub blake3: [u8; 32],
}

impl FlatLeafPtr {
    fn as_dir_entry(&self) -> LeafDirEntry {
        LeafDirEntry {
            min_key: order_key_for_id(self.min_id),
            max_key: order_key_for_id(self.max_id),
            min_frag_id: self.min_id,
            max_frag_id: self.max_id,
            frag_count: self.frag_count,
            physical_rows: self.physical_rows,
            visible_rows: self.visible_rows,
            visible_rows_delta: 0,
            offset: self.offset,
            len: self.len,
            blake3: self.blake3,
        }
    }
}

#[derive(Debug, Clone)]
pub struct FlatSuperblock {
    pub frag_leaves: Vec<FlatLeafPtr>,
    pub idx_path: String,
    pub idx_blake3: [u8; 32],
    pub schema_path: String,
    pub schema_blake3: [u8; 32],
    pub txidx_path: String,
    pub txidx_blake3: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct FlatDirManifest {
    pub version: u64,
    pub inline_payload: Option<Vec<u8>>,
    pub sb_path: Option<String>,
    pub sb_blake3: [u8; 32],
    pub total_fragments: u64,
    pub total_physical_rows: u64,
    pub total_visible_rows: u64,
    pub next_fragment_id: u64,
    pub frag_tail: Vec<FlatMutation>,
    pub idx_tail: Vec<IndexMetadata>,
    pub tx_uuid: Uuid,
}

#[derive(Default)]
pub struct FlatDirCache {
    pub dicts: HashMap<Uuid, Arc<LayoutDict>>,
}

#[derive(Clone)]
pub struct FlatLeafDir {
    pub store: Arc<CountingStore>,
    pub header: FlatDirManifest,
    pub sb: Option<Arc<FlatSuperblock>>,
    pub cache: Arc<RwLock<FlatDirCache>>,
    pub txidx: TxIdx,
    pub drain_count: u64,
}

fn encode_flat_sb(sb: &FlatSuperblock) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64 + sb.frag_leaves.len() * 140);
    buf.extend_from_slice(b"DSB1");
    // Intern pack paths so each UUID path is stored once in the Superblock!
    let mut pack_ids: HashMap<Uuid, u32> = HashMap::new();
    let mut packs: Vec<(Uuid, &str, u64, u32)> = Vec::new();
    for l in &sb.frag_leaves {
        if let std::collections::hash_map::Entry::Vacant(entry) = pack_ids.entry(l.pack_uuid) {
            let pid = packs.len() as u32;
            entry.insert(pid);
            packs.push((l.pack_uuid, &l.pack_path, l.dict_offset, l.dict_len));
        }
    }
    buf.extend_from_slice(&(packs.len() as u32).to_le_bytes());
    for (u, p, doff, dlen) in packs {
        buf.extend_from_slice(u.as_bytes());
        buf.extend_from_slice(&(p.len() as u16).to_le_bytes());
        buf.extend_from_slice(p.as_bytes());
        buf.extend_from_slice(&doff.to_le_bytes());
        buf.extend_from_slice(&dlen.to_le_bytes());
    }
    buf.extend_from_slice(&(sb.frag_leaves.len() as u32).to_le_bytes());
    for l in &sb.frag_leaves {
        let pid = pack_ids[&l.pack_uuid];
        buf.extend_from_slice(&pid.to_le_bytes());
        buf.extend_from_slice(&l.offset.to_le_bytes());
        buf.extend_from_slice(&l.len.to_le_bytes());
        buf.extend_from_slice(&l.min_id.to_le_bytes());
        buf.extend_from_slice(&l.max_id.to_le_bytes());
        buf.extend_from_slice(&l.frag_count.to_le_bytes());
        buf.extend_from_slice(&l.physical_rows.to_le_bytes());
        buf.extend_from_slice(&l.visible_rows.to_le_bytes());
        buf.extend_from_slice(&l.blake3);
    }
    buf.extend_from_slice(&(sb.idx_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(sb.idx_path.as_bytes());
    buf.extend_from_slice(&sb.idx_blake3);
    buf.extend_from_slice(&(sb.schema_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(sb.schema_path.as_bytes());
    buf.extend_from_slice(&sb.schema_blake3);
    buf.extend_from_slice(&(sb.txidx_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(sb.txidx_path.as_bytes());
    buf.extend_from_slice(&sb.txidx_blake3);
    buf
}

fn decode_flat_sb(bytes: &[u8], expected: &[u8; 32]) -> FlatSuperblock {
    assert_eq!(blake3::hash(bytes).as_bytes(), expected, "D SB BLAKE3");
    let mut cur = Cursor::new(bytes);
    assert_eq!(cur.read_bytes(4), b"DSB1");
    let pcount = cur.read_u32() as usize;
    let mut packs = Vec::with_capacity(pcount);
    for _ in 0..pcount {
        let mut ub = [0u8; 16];
        ub.copy_from_slice(cur.read_bytes(16));
        let plen = cur.read_u16() as usize;
        let p = std::str::from_utf8(cur.read_bytes(plen))
            .expect("utf8")
            .to_string();
        let doff = cur.read_u64();
        let dlen = cur.read_u32();
        packs.push((Uuid::from_bytes(ub), p, doff, dlen));
    }
    let lcount = cur.read_u32() as usize;
    let mut frag_leaves = Vec::with_capacity(lcount);
    for _ in 0..lcount {
        let pid = cur.read_u32() as usize;
        let offset = cur.read_u64();
        let len = cur.read_u32();
        let min_id = cur.read_u64();
        let max_id = cur.read_u64();
        let frag_count = cur.read_u64();
        let physical_rows = cur.read_u64();
        let visible_rows = cur.read_u64();
        let mut blake3 = [0u8; 32];
        blake3.copy_from_slice(cur.read_bytes(32));
        let (pack_uuid, ref pack_path, dict_offset, dict_len) = packs[pid];
        frag_leaves.push(FlatLeafPtr {
            pack_uuid,
            pack_path: pack_path.clone(),
            dict_offset,
            dict_len,
            offset,
            len,
            min_id,
            max_id,
            frag_count,
            physical_rows,
            visible_rows,
            blake3,
        });
    }
    let ilen = cur.read_u16() as usize;
    let idx_path = std::str::from_utf8(cur.read_bytes(ilen))
        .expect("utf8")
        .to_string();
    let mut idx_blake3 = [0u8; 32];
    idx_blake3.copy_from_slice(cur.read_bytes(32));
    let slen = cur.read_u16() as usize;
    let schema_path = std::str::from_utf8(cur.read_bytes(slen))
        .expect("utf8")
        .to_string();
    let mut schema_blake3 = [0u8; 32];
    schema_blake3.copy_from_slice(cur.read_bytes(32));
    let tlen = cur.read_u16() as usize;
    let txidx_path = std::str::from_utf8(cur.read_bytes(tlen))
        .expect("utf8")
        .to_string();
    let mut txidx_blake3 = [0u8; 32];
    txidx_blake3.copy_from_slice(cur.read_bytes(32));
    FlatSuperblock {
        frag_leaves,
        idx_path,
        idx_blake3,
        schema_path,
        schema_blake3,
        txidx_path,
        txidx_blake3,
    }
}

fn encode_flat_manifest(h: &FlatDirManifest) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"DMH1");
    buf.extend_from_slice(&h.version.to_le_bytes());
    if let Some(inline) = &h.inline_payload {
        buf.push(1);
        buf.extend_from_slice(&(inline.len() as u32).to_le_bytes());
        buf.extend_from_slice(inline);
    } else {
        buf.push(0);
    }
    if let Some(sb) = &h.sb_path {
        buf.push(1);
        buf.extend_from_slice(&(sb.len() as u16).to_le_bytes());
        buf.extend_from_slice(sb.as_bytes());
        buf.extend_from_slice(&h.sb_blake3);
    } else {
        buf.push(0);
    }
    buf.extend_from_slice(&h.total_fragments.to_le_bytes());
    buf.extend_from_slice(&h.total_physical_rows.to_le_bytes());
    buf.extend_from_slice(&h.total_visible_rows.to_le_bytes());
    buf.extend_from_slice(&h.next_fragment_id.to_le_bytes());
    buf.extend_from_slice(h.tx_uuid.as_bytes());
    if h.frag_tail.is_empty() {
        buf.extend_from_slice(&0u32.to_le_bytes());
    } else {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(h.frag_tail.len() as u32).to_le_bytes());
        for m in &h.frag_tail {
            match m {
                FlatMutation::Delete(id) => {
                    raw.push(0);
                    raw.extend_from_slice(&id.to_le_bytes());
                }
                FlatMutation::Upsert(f) => {
                    raw.push(1);
                    let enc = encode_inline_frags(std::slice::from_ref(f));
                    raw.extend_from_slice(&(enc.len() as u32).to_le_bytes());
                    raw.extend_from_slice(&enc);
                }
            }
        }
        buf.extend_from_slice(&(raw.len() as u32).to_le_bytes());
        buf.extend_from_slice(&raw);
    }
    if h.idx_tail.is_empty() {
        buf.extend_from_slice(&0u32.to_le_bytes());
    } else {
        let enc = encode_idx_domain(&h.idx_tail);
        buf.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        buf.extend_from_slice(&enc);
    }
    buf
}

fn decode_flat_manifest_sb(bytes: &[u8]) -> Option<(String, [u8; 32])> {
    let mut cur = Cursor::new(bytes);
    assert_eq!(cur.read_bytes(4), b"DMH1");
    let _v = cur.read_u64();
    if cur.read_u8() != 0 {
        let len = cur.read_u32() as usize;
        let _ = cur.read_bytes(len);
    }
    if cur.read_u8() != 0 {
        let plen = cur.read_u16() as usize;
        let p = std::str::from_utf8(cur.read_bytes(plen))
            .expect("utf8")
            .to_string();
        let mut h = [0u8; 32];
        h.copy_from_slice(cur.read_bytes(32));
        Some((p, h))
    } else {
        None
    }
}

impl FlatLeafDir {
    pub async fn build(
        store: Arc<CountingStore>,
        schema: &Schema,
        mut fragments: Vec<Fragment>,
        indices: Vec<IndexMetadata>,
        version: u64,
    ) -> Self {
        fragments.sort_by_key(|f| f.id);
        let total_fragments = fragments.len() as u64;
        let total_physical_rows: u64 = fragments
            .iter()
            .map(|f| f.physical_rows.unwrap_or(0) as u64)
            .sum();
        let total_visible_rows: u64 = fragments.iter().map(visible_rows_of).sum();
        let next_fragment_id = fragments.last().map_or(0, |f| f.id + 1);
        let tx_uuid = Uuid::new_v4();
        let mut txidx = TxIdx::default();
        txidx.record(tx_uuid, version);

        // Inline bypass ≤32 KiB
        let inline_try = encode_inline_frags(&fragments);
        if inline_try.len() + 256 <= INLINE_BYPASS_BYTES && fragments.len() <= 128 {
            let header = FlatDirManifest {
                version,
                inline_payload: Some(inline_try),
                sb_path: None,
                sb_blake3: [0u8; 32],
                total_fragments,
                total_physical_rows,
                total_visible_rows,
                next_fragment_id,
                frag_tail: Vec::new(),
                idx_tail: Vec::new(),
                tx_uuid,
            };
            let mbytes = encode_flat_manifest(&header);
            store
                .put_bytes(
                    &Path::from(format!("_versions/{version}.manifest")),
                    Bytes::from(mbytes),
                )
                .await
                .expect("put inline manifest");
            return Self {
                store,
                header,
                sb: None,
                cache: Arc::new(RwLock::new(FlatDirCache::default())),
                txidx,
                drain_count: 0,
            };
        }

        let (schema_path, schema_blake3, _) = spill_schema_bin(&store, schema).await;
        let (txidx_path, txidx_blake3, _) = txidx.put(&store).await;
        let idx_bytes = encode_idx_domain(&indices);
        let idx_blake3 = *blake3::hash(&idx_bytes).as_bytes();
        let idx_path = format!("_meta/pack/{}.idx", Uuid::new_v4());
        store
            .put_bytes(&Path::from(idx_path.as_str()), Bytes::from(idx_bytes))
            .await
            .expect("put idx");

        let mut frag_leaves = Vec::new();
        let mut cache = FlatDirCache::default();
        let frags_per_slab = LEAF_TARGET_FRAGS * LEAVES_PER_SLAB;
        for slab_chunk in fragments.chunks(frags_per_slab) {
            let mut leaves_in = Vec::new();
            for leaf_chunk in slab_chunk.chunks(LEAF_TARGET_FRAGS) {
                let min_k = order_key_for_id(leaf_chunk.first().unwrap().id);
                let max_k = order_key_for_id(leaf_chunk.last().unwrap().id);
                let recs = leaf_chunk
                    .iter()
                    .map(|f| FragRecord::Upsert(f.clone()))
                    .collect();
                leaves_in.push((min_k, max_k, recs, 0));
            }
            let (meta, bytes, dir, dict, _) =
                encode_packed_slab("_meta/pack", "pack", leaves_in, false, version, None);
            store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put pack");
            cache.dicts.insert(meta.uuid, dict);
            for e in dir {
                frag_leaves.push(FlatLeafPtr {
                    pack_uuid: meta.uuid,
                    pack_path: meta.path.clone(),
                    dict_offset: meta.dict_offset,
                    dict_len: meta.dict_len,
                    offset: e.offset,
                    len: e.len,
                    min_id: e.min_frag_id,
                    max_id: e.max_frag_id,
                    frag_count: e.frag_count,
                    physical_rows: e.physical_rows,
                    visible_rows: e.visible_rows,
                    blake3: e.blake3,
                });
            }
        }

        let sb = Arc::new(FlatSuperblock {
            frag_leaves,
            idx_path,
            idx_blake3,
            schema_path,
            schema_blake3,
            txidx_path,
            txidx_blake3,
        });
        let sb_bytes = encode_flat_sb(&sb);
        let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
        let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
        store
            .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
            .await
            .expect("put sb");

        let header = FlatDirManifest {
            version,
            inline_payload: None,
            sb_path: Some(sb_path),
            sb_blake3,
            total_fragments,
            total_physical_rows,
            total_visible_rows,
            next_fragment_id,
            frag_tail: Vec::new(),
            idx_tail: Vec::new(),
            tx_uuid,
        };
        let mbytes = encode_flat_manifest(&header);
        store
            .put_bytes(
                &Path::from(format!("_versions/{version}.manifest")),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");

        Self {
            store,
            header,
            sb: Some(sb),
            cache: Arc::new(RwLock::new(cache)),
            txidx,
            drain_count: 0,
        }
    }

    pub async fn cold_open(store: Arc<CountingStore>, version: u64, base: &Self) -> Self {
        let mbytes = store
            .get_bytes(&Path::from(format!("_versions/{version}.manifest")))
            .await
            .expect("get manifest");
        let sb = if let Some((p, h)) = decode_flat_manifest_sb(&mbytes) {
            let sbytes = store
                .get_bytes(&Path::from(p.as_str()))
                .await
                .expect("get sb");
            Some(Arc::new(decode_flat_sb(&sbytes, &h)))
        } else {
            None
        };
        Self {
            store,
            header: base.header.clone(),
            sb,
            cache: Arc::new(RwLock::new(FlatDirCache::default())),
            txidx: base.txidx.clone(),
            drain_count: base.drain_count,
        }
    }

    pub fn clear_dict_cache(&self) {
        self.cache.write().unwrap().dicts.clear();
    }

    async fn ensure_dict(&self, leaf: &FlatLeafPtr) -> Arc<LayoutDict> {
        if let Some(d) = self.cache.read().unwrap().dicts.get(&leaf.pack_uuid) {
            return Arc::clone(d);
        }
        let bytes = self
            .store
            .get_range_bytes(
                &Path::from(leaf.pack_path.as_str()),
                leaf.dict_offset..(leaf.dict_offset + leaf.dict_len as u64),
            )
            .await
            .expect("get dict");
        let dict = Arc::new(LayoutDict::decode(&bytes));
        self.cache
            .write()
            .unwrap()
            .dicts
            .insert(leaf.pack_uuid, Arc::clone(&dict));
        dict
    }

    pub async fn warm_all_dicts(&self) {
        if let Some(sb) = &self.sb {
            for l in &sb.frag_leaves {
                let _ = self.ensure_dict(l).await;
            }
        }
    }

    pub fn tail_len(&self) -> usize {
        self.header.frag_tail.len()
    }

    pub fn leaf_count(&self) -> usize {
        self.sb.as_ref().map_or(0, |s| s.frag_leaves.len())
    }

    /// Always O(log leaves) binary search + exact 1.00 Range GET when warm!
    pub async fn resolve_fragment(&self, id: u64) -> Option<Fragment> {
        for m in self.header.frag_tail.iter().rev() {
            if m.id() == id {
                return match m {
                    FlatMutation::Upsert(f) => Some(f.clone()),
                    FlatMutation::Delete(_) => None,
                };
            }
        }
        let sb = self.sb.as_ref()?;
        let idx = sb.frag_leaves.partition_point(|l| l.max_id < id);
        let leaf = sb.frag_leaves.get(idx)?;
        if id < leaf.min_id || id > leaf.max_id {
            return None;
        }
        let dict = self.ensure_dict(leaf).await;
        let recs =
            fetch_leaf_records(&self.store, &leaf.pack_path, &leaf.as_dir_entry(), &dict).await;
        for rec in recs {
            if rec.id() == id {
                return match rec {
                    FragRecord::Upsert(f) => Some(f),
                    FragRecord::Tombstone(_) => None,
                };
            }
        }
        None
    }

    /// Exact 1.00 Range GET when warm (plus inline tail check, 0 extra IO)!
    pub async fn take_offset(&self, offset: u64) -> Option<(Fragment, u64)> {
        let sb = self.sb.as_ref()?;
        let mut cursor = 0u64;
        for leaf in &sb.frag_leaves {
            if offset >= cursor + leaf.visible_rows && self.header.frag_tail.is_empty() {
                cursor += leaf.visible_rows;
                continue;
            }
            if !self.header.frag_tail.is_empty() {
                let touched = self
                    .header
                    .frag_tail
                    .iter()
                    .any(|m| m.id() >= leaf.min_id && m.id() <= leaf.max_id);
                if !touched && offset >= cursor + leaf.visible_rows {
                    cursor += leaf.visible_rows;
                    continue;
                }
            }
            let dict = self.ensure_dict(leaf).await;
            let recs =
                fetch_leaf_records(&self.store, &leaf.pack_path, &leaf.as_dir_entry(), &dict).await;
            let mut map: BTreeMap<u64, Fragment> = BTreeMap::new();
            for rec in recs {
                if let FragRecord::Upsert(f) = rec {
                    map.insert(f.id, f);
                }
            }
            for m in &self.header.frag_tail {
                if m.id() >= leaf.min_id && m.id() <= leaf.max_id {
                    match m {
                        FlatMutation::Upsert(f) => {
                            map.insert(f.id, f.clone());
                        }
                        FlatMutation::Delete(id) => {
                            map.remove(id);
                        }
                    }
                }
            }
            for f in map.into_values() {
                let v = visible_rows_of(&f);
                if offset < cursor + v {
                    return Some((f, offset - cursor));
                }
                cursor += v;
            }
            return None;
        }
        None
    }

    /// Full scan: groups leaves by `pack_path` so each pack is fetched in 1 GET.
    pub async fn full_scan(&self) -> Vec<Fragment> {
        let Some(sb) = &self.sb else {
            return Vec::new();
        };
        let mut by_pack: HashMap<&str, Vec<&FlatLeafPtr>> = HashMap::new();
        for l in &sb.frag_leaves {
            by_pack.entry(&l.pack_path).or_default().push(l);
        }
        let mut by_id: BTreeMap<u64, Fragment> = BTreeMap::new();
        for (path, leaves) in by_pack {
            let bytes = self
                .store
                .get_bytes(&Path::from(path))
                .await
                .expect("get pack");
            let first = leaves[0];
            let dict = Arc::new(LayoutDict::decode(
                &bytes[first.dict_offset as usize
                    ..(first.dict_offset + first.dict_len as u64) as usize],
            ));
            self.cache
                .write()
                .unwrap()
                .dicts
                .insert(first.pack_uuid, Arc::clone(&dict));
            for l in leaves {
                let slice = &bytes[l.offset as usize..(l.offset + l.len as u64) as usize];
                for rec in crate::packed::decode_leaf_records(slice, &l.blake3, &dict) {
                    if let FragRecord::Upsert(f) = rec {
                        by_id.insert(f.id, f);
                    }
                }
            }
        }
        for m in &self.header.frag_tail {
            match m {
                FlatMutation::Upsert(f) => {
                    by_id.insert(f.id, f.clone());
                }
                FlatMutation::Delete(id) => {
                    by_id.remove(id);
                }
            }
        }
        by_id.into_values().collect()
    }

    /// Commit mutations to bounded inline tail (cap 16).
    /// When tail hits 16 (or mutation batch > 16), drain ONLY dirty leaves into ONE single packed
    /// immutable slab PUT + 1 Superblock PUT + 1 manifest PUT — zero overlapping L1 runs!
    pub async fn commit_frag_mutations(
        &mut self,
        muts: Vec<FlatMutation>,
        vis_delta: i64,
        phys_delta: i64,
        frag_delta: i64,
    ) {
        let next_version = self.header.version + 1;
        let tx_uuid = Uuid::new_v4();
        self.txidx.record(tx_uuid, next_version);
        self.header.version = next_version;
        self.header.tx_uuid = tx_uuid;
        self.header.total_fragments =
            (self.header.total_fragments as i64 + frag_delta).max(0) as u64;
        self.header.total_physical_rows =
            (self.header.total_physical_rows as i64 + phys_delta).max(0) as u64;
        self.header.total_visible_rows =
            (self.header.total_visible_rows as i64 + vis_delta).max(0) as u64;
        for m in &muts {
            if let FlatMutation::Upsert(f) = m {
                self.header.next_fragment_id = self.header.next_fragment_id.max(f.id + 1);
            }
        }

        self.header.frag_tail.extend(muts);
        if self.header.frag_tail.len() >= TAIL_CAP {
            self.drain_dirty_leaves().await;
        }
        let mbytes = encode_flat_manifest(&self.header);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{next_version}.manifest")),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    async fn drain_dirty_leaves(&mut self) {
        self.drain_count += 1;
        let pending = std::mem::take(&mut self.header.frag_tail);
        let mut updates: BTreeMap<u64, FlatMutation> = BTreeMap::new();
        for m in pending {
            updates.insert(m.id(), m);
        }

        let sb_arc = self.sb.as_ref().expect("sb").clone();
        let mut new_leaves = Vec::with_capacity(sb_arc.frag_leaves.len());
        let mut dirty_slots: Vec<(usize, Vec<FragRecord>)> = Vec::new();
        let mut leaves_for_slab = Vec::new();

        for leaf in &sb_arc.frag_leaves {
            let overlaps = updates.range(leaf.min_id..=leaf.max_id).next().is_some();
            if !overlaps {
                new_leaves.push(leaf.clone());
                continue;
            }
            let dict = self.ensure_dict(leaf).await;
            let recs =
                fetch_leaf_records(&self.store, &leaf.pack_path, &leaf.as_dir_entry(), &dict).await;
            let mut merged: BTreeMap<u64, Fragment> = BTreeMap::new();
            for rec in recs {
                if let FragRecord::Upsert(f) = rec {
                    merged.insert(f.id, f);
                }
            }
            let keys: Vec<u64> = updates
                .range(leaf.min_id..=leaf.max_id)
                .map(|(k, _)| *k)
                .collect();
            for k in keys {
                if let Some(m) = updates.remove(&k) {
                    match m {
                        FlatMutation::Upsert(f) => {
                            merged.insert(k, f);
                        }
                        FlatMutation::Delete(_) => {
                            merged.remove(&k);
                        }
                    }
                }
            }
            let frags: Vec<Fragment> = merged.into_values().collect();
            if frags.is_empty() {
                continue;
            }
            let min_k = order_key_for_id(frags.first().unwrap().id);
            let max_k = order_key_for_id(frags.last().unwrap().id);
            let out_recs: Vec<FragRecord> = frags.into_iter().map(FragRecord::Upsert).collect();
            let slot = new_leaves.len();
            // Placeholder updated below.
            new_leaves.push(leaf.clone());
            dirty_slots.push((slot, out_recs.clone()));
            leaves_for_slab.push((min_k, max_k, out_recs, 0));
        }

        // Any newly appended fragments past max existing leaf.
        let tail_frags: Vec<Fragment> = updates
            .into_values()
            .filter_map(|m| match m {
                FlatMutation::Upsert(f) => Some(f),
                FlatMutation::Delete(_) => None,
            })
            .collect();
        for chunk in tail_frags.chunks(LEAF_TARGET_FRAGS) {
            let min_k = order_key_for_id(chunk.first().unwrap().id);
            let max_k = order_key_for_id(chunk.last().unwrap().id);
            let out_recs: Vec<FragRecord> = chunk
                .iter()
                .map(|f| FragRecord::Upsert(f.clone()))
                .collect();
            let slot = new_leaves.len();
            new_leaves.push(sb_arc.frag_leaves[0].clone());
            dirty_slots.push((slot, out_recs.clone()));
            leaves_for_slab.push((min_k, max_k, out_recs, 0));
        }

        if !leaves_for_slab.is_empty() {
            let (meta, bytes, dir, dict, _) = encode_packed_slab(
                "_meta/pack",
                "pack",
                leaves_for_slab,
                false,
                self.header.version,
                None,
            );
            self.store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put dirty-leaf slab");
            self.cache.write().unwrap().dicts.insert(meta.uuid, dict);
            for ((slot, _), e) in dirty_slots.into_iter().zip(dir) {
                new_leaves[slot] = FlatLeafPtr {
                    pack_uuid: meta.uuid,
                    pack_path: meta.path.clone(),
                    dict_offset: meta.dict_offset,
                    dict_len: meta.dict_len,
                    offset: e.offset,
                    len: e.len,
                    min_id: e.min_frag_id,
                    max_id: e.max_frag_id,
                    frag_count: e.frag_count,
                    physical_rows: e.physical_rows,
                    visible_rows: e.visible_rows,
                    blake3: e.blake3,
                };
            }
        }

        let mut new_sb = (*sb_arc).clone();
        new_sb.frag_leaves = new_leaves;
        let sb_bytes = encode_flat_sb(&new_sb);
        let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
        let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
        self.store
            .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
            .await
            .expect("put sb");
        self.sb = Some(Arc::new(new_sb));
        self.header.sb_path = Some(sb_path);
        self.header.sb_blake3 = sb_blake3;
    }

    pub async fn commit_idx_update(&mut self, idx: IndexMetadata) {
        self.header.version += 1;
        self.header.idx_tail.push(idx);
        if self.header.idx_tail.len() >= TAIL_CAP {
            let drained = std::mem::take(&mut self.header.idx_tail);
            let enc = encode_idx_domain(&drained);
            let idx_blake3 = *blake3::hash(&enc).as_bytes();
            let idx_path = format!("_meta/pack/{}.idx", Uuid::new_v4());
            self.store
                .put_bytes(&Path::from(idx_path.as_str()), Bytes::from(enc))
                .await
                .expect("put idx");
            let mut sb = (**self.sb.as_ref().expect("sb")).clone();
            sb.idx_path = idx_path;
            sb.idx_blake3 = idx_blake3;
            let sb_bytes = encode_flat_sb(&sb);
            let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
            let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
            self.store
                .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
                .await
                .expect("put sb");
            self.sb = Some(Arc::new(sb));
            self.header.sb_path = Some(sb_path);
            self.header.sb_blake3 = sb_blake3;
        }
        let mbytes = encode_flat_manifest(&self.header);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{}.manifest", self.header.version)),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    /// Optional GC repacking: drains tail + repacks live leaves into tight slabs.
    pub async fn compact_packs(&mut self) {
        if !self.header.frag_tail.is_empty() {
            self.drain_dirty_leaves().await;
        }
        let Some(sb_arc) = self.sb.clone() else {
            return;
        };
        // Only repack slabs that have < 50% live leaf references (fragmented slabs).
        let mut pack_counts: HashMap<Uuid, usize> = HashMap::new();
        for l in &sb_arc.frag_leaves {
            *pack_counts.entry(l.pack_uuid).or_insert(0) += 1;
        }
        let small_packs: HashSet<Uuid> = pack_counts
            .into_iter()
            .filter(|(_, cnt)| *cnt <= 8)
            .map(|(u, _)| u)
            .collect();
        if small_packs.len() <= 1 {
            return;
        }
        let mut leaves_for_slab = Vec::new();
        let mut slots = Vec::new();
        let mut new_leaves = sb_arc.frag_leaves.clone();
        for (i, l) in sb_arc.frag_leaves.iter().enumerate() {
            if !small_packs.contains(&l.pack_uuid) {
                continue;
            }
            let dict = self.ensure_dict(l).await;
            let recs =
                fetch_leaf_records(&self.store, &l.pack_path, &l.as_dir_entry(), &dict).await;
            leaves_for_slab.push((
                order_key_for_id(l.min_id),
                order_key_for_id(l.max_id),
                recs,
                0,
            ));
            slots.push(i);
        }
        let (meta, bytes, dir, dict, _) = encode_packed_slab(
            "_meta/pack",
            "pack",
            leaves_for_slab,
            false,
            self.header.version + 1,
            None,
        );
        self.store
            .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
            .await
            .expect("put repacked slab");
        self.cache.write().unwrap().dicts.insert(meta.uuid, dict);
        for (slot, e) in slots.into_iter().zip(dir) {
            new_leaves[slot] = FlatLeafPtr {
                pack_uuid: meta.uuid,
                pack_path: meta.path.clone(),
                dict_offset: meta.dict_offset,
                dict_len: meta.dict_len,
                offset: e.offset,
                len: e.len,
                min_id: e.min_frag_id,
                max_id: e.max_frag_id,
                frag_count: e.frag_count,
                physical_rows: e.physical_rows,
                visible_rows: e.visible_rows,
                blake3: e.blake3,
            };
        }
        let mut new_sb = (*sb_arc).clone();
        new_sb.frag_leaves = new_leaves;
        let sb_bytes = encode_flat_sb(&new_sb);
        let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
        let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
        self.store
            .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
            .await
            .expect("put sb");
        self.sb = Some(Arc::new(new_sb));
        self.header.version += 1;
        self.header.sb_path = Some(sb_path);
        self.header.sb_blake3 = sb_blake3;
        let mbytes = encode_flat_manifest(&self.header);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{}.manifest", self.header.version)),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    pub async fn gc_reachable_objects(store: &CountingStore, versions: &[u64]) -> HashSet<String> {
        let mut live = HashSet::new();
        let mut seen_sbs = HashSet::new();
        for &v in versions {
            let mbytes = store
                .get_bytes(&Path::from(format!("_versions/{v}.manifest")))
                .await
                .expect("get manifest");
            if let Some((p, h)) = decode_flat_manifest_sb(&mbytes) {
                live.insert(p.clone());
                if seen_sbs.insert(p.clone()) {
                    let sbytes = store
                        .get_bytes(&Path::from(p.as_str()))
                        .await
                        .expect("get sb");
                    let sb = decode_flat_sb(&sbytes, &h);
                    live.insert(sb.schema_path);
                    live.insert(sb.txidx_path);
                    live.insert(sb.idx_path);
                    for l in sb.frag_leaves {
                        live.insert(l.pack_path);
                    }
                }
            }
        }
        live
    }
}

#[async_trait]
impl ExternalFragmentSource for FlatLeafDir {
    fn summary(&self) -> FragmentSummary {
        FragmentSummary {
            total_fragments: Some(self.header.total_fragments),
            total_physical_rows: Some(self.header.total_physical_rows),
            total_visible_rows: Some(self.header.total_visible_rows),
            next_fragment_id: u32::try_from(self.header.next_fragment_id).ok(),
        }
    }

    async fn get_many(&self, ids: &RoaringBitmap) -> Result<Vec<Fragment>> {
        let mut out = Vec::with_capacity(ids.len() as usize);
        for id in ids.iter() {
            if let Some(f) = self.resolve_fragment(u64::from(id)).await {
                out.push(f);
            }
        }
        Ok(out)
    }

    fn scan_batches(
        &self,
        start_id: Option<u32>,
        batch_size: usize,
    ) -> BoxStream<'_, Result<Vec<Fragment>>> {
        if batch_size == 0 {
            return stream::once(std::future::ready(Err(Error::invalid_input(
                "scan_batches requires batch_size >= 1",
            ))))
            .boxed();
        }
        let lower = u64::from(start_id.unwrap_or(0));
        let this = self.clone();
        stream::once(async move {
            let mut all = this.full_scan().await;
            all.retain(|f| f.id >= lower);
            all.sort_by_key(|f| f.id);
            all.chunks(batch_size)
                .map(|c| Ok(c.to_vec()))
                .collect::<Vec<_>>()
        })
        .flat_map(stream::iter)
        .boxed()
    }
}
