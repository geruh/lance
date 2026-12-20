// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Local spec-based model of the proposed Manifest LSM design.
//!
//! This is an independent prototype built from the written Manifest LSM design
//! proposal for comparative evaluation — it is NOT Xuanwo's implementation and
//! omits production protocol details such as distributed compaction leases and
//! full wire protobuf compatibility.
//! - Manifest header (≤32 KiB inline bypass) -> immutable Superblock (`_meta/sb/{uuid}.sb`).
//! - Dual independent domains: `frag` and `idx`.
//! - L0 inline tail (cap 16) -> auto-flush to L1 delta SST with touched-fragment RoaringBitmap.
//! - Non-overlapping L2 base SSTs (~32 logical leaves/SST).
//! - Fractional `order_key` + sparse `fidx`.
//! - External content-addressed schema spill + rolling `txidx`.
//! - Manual `compact_metadata(domain)`.
//! - Warm cache holding Superblock + leaf directories + layout dicts + touched bitmaps.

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
    Cursor, FragRecord, LEAF_TARGET_FRAGS, LEAVES_PER_SLAB, LoadedSlabDir, SlabMeta,
    encode_idx_domain, encode_inline_frags, encode_packed_slab, fetch_leaf_records,
    fetch_slab_all_records, fetch_slab_dir, midpoint_key, order_key_for_id, visible_rows_of,
};
use crate::store::CountingStore;

pub const L0_INLINE_CAP: usize = 16;

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum FragMutation {
    Upsert(Fragment),
    Delete(u64),
}

impl FragMutation {
    pub fn id(&self) -> u64 {
        match self {
            Self::Upsert(f) => f.id,
            Self::Delete(id) => *id,
        }
    }
}

#[derive(Debug, Clone)]
pub struct IdxDeltaEntry {
    pub index: IndexMetadata,
}

#[derive(Debug, Clone)]
pub struct ManifestLsmHeader {
    pub version: u64,
    pub inline_payload: Option<Vec<u8>>, // ≤32 KiB inline bypass
    pub sb_path: Option<String>,
    pub sb_blake3: [u8; 32],
    pub total_fragments: u64,
    pub total_physical_rows: u64,
    pub total_visible_rows: u64,
    pub next_fragment_id: u64,
    pub frag_l0_inline: Vec<(u64, FragMutation)>,
    pub idx_l0_inline: Vec<IdxDeltaEntry>,
    pub tx_uuid: Uuid,
    pub schema_path: String,
    pub txidx_path: String,
    pub seq: u64,
}

#[derive(Debug, Clone)]
pub struct Superblock {
    pub frag_l2: Vec<SlabMeta>,
    pub frag_l1: Vec<SlabMeta>,
    pub frag_fidx: BTreeMap<u64, Vec<u8>>,
    pub idx_l2_path: Option<String>,
    pub idx_l2_blake3: [u8; 32],
    pub idx_l1_paths: Vec<String>,
    pub schema_path: String,
    pub schema_blake3: [u8; 32],
    pub txidx_path: String,
    pub txidx_blake3: [u8; 32],
}

#[derive(Default)]
pub struct LsmWarmCache {
    pub sb: Option<Arc<Superblock>>,
    pub dirs: HashMap<Uuid, Arc<LoadedSlabDir>>,
}

#[derive(Clone)]
pub struct ManifestLsm {
    pub store: Arc<CountingStore>,
    pub header: ManifestLsmHeader,
    pub sb: Option<Arc<Superblock>>,
    pub cache: Arc<RwLock<LsmWarmCache>>,
    pub txidx: TxIdx,
    pub indices: Vec<IndexMetadata>,
    pub num_cols_hint: usize,
}

fn encode_slab_meta(buf: &mut Vec<u8>, m: &SlabMeta) {
    buf.extend_from_slice(m.uuid.as_bytes());
    let pb = m.path.as_bytes();
    buf.extend_from_slice(&(pb.len() as u16).to_le_bytes());
    buf.extend_from_slice(pb);
    buf.extend_from_slice(&m.total_size.to_le_bytes());
    buf.extend_from_slice(&m.blake3);
    buf.extend_from_slice(&(m.min_key.len() as u16).to_le_bytes());
    buf.extend_from_slice(&m.min_key);
    buf.extend_from_slice(&(m.max_key.len() as u16).to_le_bytes());
    buf.extend_from_slice(&m.max_key);
    buf.extend_from_slice(&m.min_frag_id.to_le_bytes());
    buf.extend_from_slice(&m.max_frag_id.to_le_bytes());
    buf.extend_from_slice(&m.frag_count.to_le_bytes());
    buf.extend_from_slice(&m.physical_rows.to_le_bytes());
    buf.extend_from_slice(&m.visible_rows.to_le_bytes());
    buf.extend_from_slice(&m.visible_rows_delta.to_le_bytes());
    buf.extend_from_slice(&m.dict_offset.to_le_bytes());
    buf.extend_from_slice(&m.dict_len.to_le_bytes());
    buf.extend_from_slice(&m.dir_offset.to_le_bytes());
    buf.extend_from_slice(&m.dir_len.to_le_bytes());
    buf.push(if m.is_delta { 1 } else { 0 });
    buf.extend_from_slice(&m.watermark.to_le_bytes());
    buf.extend_from_slice(&m.touched_offset.to_le_bytes());
    buf.extend_from_slice(&m.touched_len.to_le_bytes());
}

fn decode_slab_meta(cur: &mut Cursor<'_>) -> SlabMeta {
    let mut ub = [0u8; 16];
    ub.copy_from_slice(cur.read_bytes(16));
    let uuid = Uuid::from_bytes(ub);
    let plen = cur.read_u16() as usize;
    let path = std::str::from_utf8(cur.read_bytes(plen))
        .expect("utf8")
        .to_string();
    let total_size = cur.read_u64();
    let mut blake3 = [0u8; 32];
    blake3.copy_from_slice(cur.read_bytes(32));
    let mink_len = cur.read_u16() as usize;
    let min_key = cur.read_bytes(mink_len).to_vec();
    let maxk_len = cur.read_u16() as usize;
    let max_key = cur.read_bytes(maxk_len).to_vec();
    let min_frag_id = cur.read_u64();
    let max_frag_id = cur.read_u64();
    let frag_count = cur.read_u64();
    let physical_rows = cur.read_u64();
    let visible_rows = cur.read_u64();
    let visible_rows_delta = cur.read_i64();
    let dict_offset = cur.read_u64();
    let dict_len = cur.read_u32();
    let dir_offset = cur.read_u64();
    let dir_len = cur.read_u32();
    let is_delta = cur.read_u8() != 0;
    let watermark = cur.read_u64();
    let touched_offset = cur.read_u64();
    let touched_len = cur.read_u32();
    SlabMeta {
        uuid,
        path,
        total_size,
        blake3,
        min_key,
        max_key,
        min_frag_id,
        max_frag_id,
        frag_count,
        physical_rows,
        visible_rows,
        visible_rows_delta,
        dict_offset,
        dict_len,
        dir_offset,
        dir_len,
        is_delta,
        watermark,
        touched_offset,
        touched_len,
    }
}

fn encode_superblock(sb: &Superblock) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"LSB1");
    buf.extend_from_slice(&(sb.frag_l2.len() as u32).to_le_bytes());
    for m in &sb.frag_l2 {
        encode_slab_meta(&mut buf, m);
    }
    buf.extend_from_slice(&(sb.frag_l1.len() as u32).to_le_bytes());
    for m in &sb.frag_l1 {
        encode_slab_meta(&mut buf, m);
    }
    buf.extend_from_slice(&(sb.frag_fidx.len() as u32).to_le_bytes());
    for (&fid, key) in &sb.frag_fidx {
        buf.extend_from_slice(&fid.to_le_bytes());
        buf.extend_from_slice(&(key.len() as u16).to_le_bytes());
        buf.extend_from_slice(key);
    }
    if let Some(p) = &sb.idx_l2_path {
        buf.push(1);
        buf.extend_from_slice(&(p.len() as u16).to_le_bytes());
        buf.extend_from_slice(p.as_bytes());
        buf.extend_from_slice(&sb.idx_l2_blake3);
    } else {
        buf.push(0);
    }
    buf.extend_from_slice(&(sb.idx_l1_paths.len() as u32).to_le_bytes());
    for p in &sb.idx_l1_paths {
        buf.extend_from_slice(&(p.len() as u16).to_le_bytes());
        buf.extend_from_slice(p.as_bytes());
    }
    buf.extend_from_slice(&(sb.schema_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(sb.schema_path.as_bytes());
    buf.extend_from_slice(&sb.schema_blake3);
    buf.extend_from_slice(&(sb.txidx_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(sb.txidx_path.as_bytes());
    buf.extend_from_slice(&sb.txidx_blake3);
    buf
}

fn decode_superblock(bytes: &[u8], expected_blake3: &[u8; 32]) -> Superblock {
    assert_eq!(blake3::hash(bytes).as_bytes(), expected_blake3, "SB BLAKE3");
    let mut cur = Cursor::new(bytes);
    assert_eq!(cur.read_bytes(4), b"LSB1");
    let l2_len = cur.read_u32() as usize;
    let mut frag_l2 = Vec::with_capacity(l2_len);
    for _ in 0..l2_len {
        frag_l2.push(decode_slab_meta(&mut cur));
    }
    let l1_len = cur.read_u32() as usize;
    let mut frag_l1 = Vec::with_capacity(l1_len);
    for _ in 0..l1_len {
        frag_l1.push(decode_slab_meta(&mut cur));
    }
    let fidx_len = cur.read_u32() as usize;
    let mut frag_fidx = BTreeMap::new();
    for _ in 0..fidx_len {
        let fid = cur.read_u64();
        let klen = cur.read_u16() as usize;
        let key = cur.read_bytes(klen).to_vec();
        frag_fidx.insert(fid, key);
    }
    let has_idx = cur.read_u8() != 0;
    let (idx_l2_path, idx_l2_blake3) = if has_idx {
        let plen = cur.read_u16() as usize;
        let p = std::str::from_utf8(cur.read_bytes(plen))
            .expect("utf8")
            .to_string();
        let mut h = [0u8; 32];
        h.copy_from_slice(cur.read_bytes(32));
        (Some(p), h)
    } else {
        (None, [0u8; 32])
    };
    let il1_len = cur.read_u32() as usize;
    let mut idx_l1_paths = Vec::with_capacity(il1_len);
    for _ in 0..il1_len {
        let plen = cur.read_u16() as usize;
        idx_l1_paths.push(
            std::str::from_utf8(cur.read_bytes(plen))
                .expect("utf8")
                .to_string(),
        );
    }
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
    Superblock {
        frag_l2,
        frag_l1,
        frag_fidx,
        idx_l2_path,
        idx_l2_blake3,
        idx_l1_paths,
        schema_path,
        schema_blake3,
        txidx_path,
        txidx_blake3,
    }
}

fn encode_manifest_header(h: &ManifestLsmHeader) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"LMH1");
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
    buf.extend_from_slice(&h.seq.to_le_bytes());
    buf.extend_from_slice(h.tx_uuid.as_bytes());
    // Inline L0 frag tail (encoded compactly via zstd when non-empty)
    if h.frag_l0_inline.is_empty() {
        buf.extend_from_slice(&0u32.to_le_bytes());
    } else {
        let mut raw = Vec::new();
        raw.extend_from_slice(&(h.frag_l0_inline.len() as u32).to_le_bytes());
        for (seq, m) in &h.frag_l0_inline {
            raw.extend_from_slice(&seq.to_le_bytes());
            match m {
                FragMutation::Delete(id) => {
                    raw.push(0);
                    raw.extend_from_slice(&id.to_le_bytes());
                }
                FragMutation::Upsert(f) => {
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
    // Inline L0 idx tail
    buf.extend_from_slice(&(h.idx_l0_inline.len() as u32).to_le_bytes());
    if !h.idx_l0_inline.is_empty() {
        let idxs: Vec<_> = h.idx_l0_inline.iter().map(|e| e.index.clone()).collect();
        let enc = encode_idx_domain(&idxs);
        buf.extend_from_slice(&(enc.len() as u32).to_le_bytes());
        buf.extend_from_slice(&enc);
    }
    buf.extend_from_slice(&(h.schema_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(h.schema_path.as_bytes());
    buf.extend_from_slice(&(h.txidx_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(h.txidx_path.as_bytes());
    buf
}

type ManifestHeaderMeta = (u64, Option<(String, [u8; 32])>, u64, u64, u64, u64, bool);

fn decode_manifest_header_meta(bytes: &[u8]) -> ManifestHeaderMeta {
    let mut cur = Cursor::new(bytes);
    assert_eq!(cur.read_bytes(4), b"LMH1");
    let version = cur.read_u64();
    let is_inline = cur.read_u8() != 0;
    if is_inline {
        let len = cur.read_u32() as usize;
        let _ = cur.read_bytes(len);
    }
    let has_sb = cur.read_u8() != 0;
    let sb_ref = if has_sb {
        let plen = cur.read_u16() as usize;
        let p = std::str::from_utf8(cur.read_bytes(plen))
            .expect("utf8")
            .to_string();
        let mut h = [0u8; 32];
        h.copy_from_slice(cur.read_bytes(32));
        Some((p, h))
    } else {
        None
    };
    let tf = cur.read_u64();
    let tp = cur.read_u64();
    let tv = cur.read_u64();
    let nf = cur.read_u64();
    (version, sb_ref, tf, tp, tv, nf, is_inline)
}

impl ManifestLsm {
    pub async fn build(
        store: Arc<CountingStore>,
        schema: &Schema,
        mut fragments: Vec<Fragment>,
        indices: Vec<IndexMetadata>,
        version: u64,
        num_cols: usize,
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

        // Check inline bypass (≤32 KiB)
        let inline_try = encode_inline_frags(&fragments);
        if inline_try.len() + 256 <= INLINE_BYPASS_BYTES && fragments.len() <= 128 {
            let header = ManifestLsmHeader {
                version,
                inline_payload: Some(inline_try),
                sb_path: None,
                sb_blake3: [0u8; 32],
                total_fragments,
                total_physical_rows,
                total_visible_rows,
                next_fragment_id,
                frag_l0_inline: Vec::new(),
                idx_l0_inline: Vec::new(),
                tx_uuid,
                schema_path: String::new(),
                txidx_path: String::new(),
                seq: 1,
            };
            let mbytes = encode_manifest_header(&header);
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
                cache: Arc::new(RwLock::new(LsmWarmCache::default())),
                txidx,
                indices,
                num_cols_hint: num_cols,
            };
        }

        // Spill schema & txidx & idx domain
        let (schema_path, schema_blake3, _) = spill_schema_bin(&store, schema).await;
        let (txidx_path, txidx_blake3, _) = txidx.put(&store).await;
        let idx_bytes = encode_idx_domain(&indices);
        let idx_blake3 = *blake3::hash(&idx_bytes).as_bytes();
        let idx_l2_path = format!("_meta/sst/{}.idx", Uuid::new_v4());
        store
            .put_bytes(&Path::from(idx_l2_path.as_str()), Bytes::from(idx_bytes))
            .await
            .expect("put idx");

        // Build non-overlapping L2 SSTs (~32 logical leaves / SST, ~2,048 frags/leaf)
        let frags_per_slab = LEAF_TARGET_FRAGS * LEAVES_PER_SLAB;
        let mut frag_l2 = Vec::new();
        let mut cache = LsmWarmCache::default();
        for slab_chunk in fragments.chunks(frags_per_slab) {
            let mut leaves_in = Vec::new();
            for leaf_chunk in slab_chunk.chunks(LEAF_TARGET_FRAGS) {
                let min_k = order_key_for_id(leaf_chunk.first().unwrap().id);
                let max_k = order_key_for_id(leaf_chunk.last().unwrap().id);
                let recs: Vec<FragRecord> = leaf_chunk
                    .iter()
                    .map(|f| FragRecord::Upsert(f.clone()))
                    .collect();
                leaves_in.push((min_k, max_k, recs, 0));
            }
            let (meta, bytes, dir, dict, touched) =
                encode_packed_slab("_meta/sst", "lance", leaves_in, false, 1, None);
            store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put l2 sst");
            cache.dirs.insert(
                meta.uuid,
                Arc::new(LoadedSlabDir {
                    dict,
                    leaves: dir,
                    touched,
                }),
            );
            frag_l2.push(meta);
        }

        let sb = Arc::new(Superblock {
            frag_l2,
            frag_l1: Vec::new(),
            frag_fidx: BTreeMap::new(),
            idx_l2_path: Some(idx_l2_path),
            idx_l2_blake3: idx_blake3,
            idx_l1_paths: Vec::new(),
            schema_path: schema_path.clone(),
            schema_blake3,
            txidx_path: txidx_path.clone(),
            txidx_blake3,
        });
        let sb_bytes = encode_superblock(&sb);
        let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
        let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
        store
            .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
            .await
            .expect("put sb");

        let header = ManifestLsmHeader {
            version,
            inline_payload: None,
            sb_path: Some(sb_path),
            sb_blake3,
            total_fragments,
            total_physical_rows,
            total_visible_rows,
            next_fragment_id,
            frag_l0_inline: Vec::new(),
            idx_l0_inline: Vec::new(),
            tx_uuid,
            schema_path,
            txidx_path,
            seq: 1,
        };
        let mbytes = encode_manifest_header(&header);
        store
            .put_bytes(
                &Path::from(format!("_versions/{version}.manifest")),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");

        cache.sb = Some(Arc::clone(&sb));
        Self {
            store,
            header,
            sb: Some(sb),
            cache: Arc::new(RwLock::new(cache)),
            txidx,
            indices,
            num_cols_hint: num_cols,
        }
    }

    /// Cold open: read manifest + Superblock only (NO SST reads!).
    pub async fn cold_open(store: Arc<CountingStore>, version: u64, base: &Self) -> Self {
        let mbytes = store
            .get_bytes(&Path::from(format!("_versions/{version}.manifest")))
            .await
            .expect("get manifest");
        let (_, sb_ref, _, _, _, _, _) = decode_manifest_header_meta(&mbytes);
        let sb = if let Some((sb_path, sb_blake3)) = sb_ref {
            let sbytes = store
                .get_bytes(&Path::from(sb_path.as_str()))
                .await
                .expect("get sb");
            Some(Arc::new(decode_superblock(&sbytes, &sb_blake3)))
        } else {
            None
        };
        let cache = LsmWarmCache {
            sb: sb.clone(),
            ..Default::default()
        };
        Self {
            store,
            header: base.header.clone(),
            sb,
            cache: Arc::new(RwLock::new(cache)),
            txidx: base.txidx.clone(),
            indices: base.indices.clone(),
            num_cols_hint: base.num_cols_hint,
        }
    }

    pub fn clear_sst_cache(&self) {
        let mut c = self.cache.write().unwrap();
        c.dirs.clear();
    }

    pub fn l0_inline_len(&self) -> usize {
        self.header.frag_l0_inline.len()
    }

    pub fn l1_run_count(&self) -> usize {
        self.sb.as_ref().map_or(0, |s| s.frag_l1.len())
    }

    pub fn l2_sst_count(&self) -> usize {
        self.sb.as_ref().map_or(0, |s| s.frag_l2.len())
    }

    pub fn fidx_len(&self) -> usize {
        self.sb.as_ref().map_or(0, |s| s.frag_fidx.len())
    }

    async fn ensure_dir(&self, meta: &SlabMeta) -> Arc<LoadedSlabDir> {
        if let Some(d) = self.cache.read().unwrap().dirs.get(&meta.uuid) {
            return Arc::clone(d);
        }
        let loaded = Arc::new(fetch_slab_dir(&self.store, meta).await);
        self.cache
            .write()
            .unwrap()
            .dirs
            .insert(meta.uuid, Arc::clone(&loaded));
        loaded
    }

    pub async fn warm_all_dirs(&self) {
        if let Some(sb) = &self.sb {
            for m in sb.frag_l2.iter().chain(sb.frag_l1.iter()) {
                let _ = self.ensure_dir(m).await;
            }
        }
    }

    fn effective_key(&self, id: u64) -> Vec<u8> {
        if let Some(sb) = &self.sb
            && let Some(k) = sb.frag_fidx.get(&id)
        {
            return k.clone();
        }
        order_key_for_id(id)
    }

    /// Single-fragment point lookup following the proposed LSM lookup path.
    pub async fn resolve_fragment(&self, id: u64) -> Option<Fragment> {
        // 1. Check L0 inline tail (newest wins).
        for (_, m) in self.header.frag_l0_inline.iter().rev() {
            if m.id() == id {
                return match m {
                    FragMutation::Upsert(f) => Some(f.clone()),
                    FragMutation::Delete(_) => None,
                };
            }
        }
        let sb = self.sb.as_ref()?;
        let key = self.effective_key(id);

        // 2. Check L1 delta runs (newest watermark first), skipping non-touched via RoaringBitmap.
        for run in sb.frag_l1.iter().rev() {
            if key < run.min_key || key > run.max_key {
                continue;
            }
            let dir = self.ensure_dir(run).await;
            if let Some(touched) = &dir.touched
                && let Ok(id32) = u32::try_from(id)
                && !touched.contains(id32)
            {
                continue;
            }
            if let Some(leaf) = dir
                .leaves
                .iter()
                .find(|l| key >= l.min_key && key <= l.max_key)
            {
                let recs = fetch_leaf_records(&self.store, &run.path, leaf, &dir.dict).await;
                for rec in recs.into_iter().rev() {
                    if rec.id() == id {
                        return match rec {
                            FragRecord::Upsert(f) => Some(f),
                            FragRecord::Tombstone(_) => None,
                        };
                    }
                }
            }
        }

        // 3. Check non-overlapping L2 base SST (exact 1 Range GET when warm!).
        let sst_idx = sb.frag_l2.partition_point(|m| m.max_key < key);
        let sst = sb.frag_l2.get(sst_idx)?;
        if key < sst.min_key || key > sst.max_key {
            return None;
        }
        let dir = self.ensure_dir(sst).await;
        let leaf_idx = dir.leaves.partition_point(|l| l.max_key < key);
        let leaf = dir.leaves.get(leaf_idx)?;
        if key < leaf.min_key || key > leaf.max_key {
            return None;
        }
        let recs = fetch_leaf_records(&self.store, &sst.path, leaf, &dir.dict).await;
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

    /// `take(offset)`: find fragment holding the `offset`-th visible row.
    /// Uses cached `visible_rows` + signed `visible_rows_delta` to skip non-straddling leaves.
    pub async fn take_offset(&self, offset: u64) -> Option<(Fragment, u64)> {
        let sb = self.sb.as_ref()?;
        let mut cursor = 0u64;
        // Fast path when no uncompacted deltas: exact 1 Range GET!
        if self.header.frag_l0_inline.is_empty() && sb.frag_l1.is_empty() {
            for sst in &sb.frag_l2 {
                if offset >= cursor + sst.visible_rows {
                    cursor += sst.visible_rows;
                    continue;
                }
                let dir = self.ensure_dir(sst).await;
                for leaf in &dir.leaves {
                    if offset >= cursor + leaf.visible_rows {
                        cursor += leaf.visible_rows;
                        continue;
                    }
                    let recs = fetch_leaf_records(&self.store, &sst.path, leaf, &dir.dict).await;
                    for rec in recs {
                        if let FragRecord::Upsert(f) = rec {
                            let v = visible_rows_of(&f);
                            if offset < cursor + v {
                                return Some((f, offset - cursor));
                            }
                            cursor += v;
                        }
                    }
                    return None;
                }
            }
            return None;
        }

        // Uncompacted path: compute effective visible rows per L2 leaf using signed
        // `visible_rows_delta` from L1/L0 deltas, fetching only straddling leaves.
        let mut l1_dirs = Vec::with_capacity(sb.frag_l1.len());
        for run in &sb.frag_l1 {
            l1_dirs.push((run, self.ensure_dir(run).await));
        }
        for sst in &sb.frag_l2 {
            let dir = self.ensure_dir(sst).await;
            for leaf in &dir.leaves {
                let mut delta = 0i64;
                let mut overlapping_runs = Vec::new();
                for (run, l1_dir) in &l1_dirs {
                    for l1_leaf in &l1_dir.leaves {
                        if l1_leaf.max_key >= leaf.min_key && l1_leaf.min_key <= leaf.max_key {
                            delta += l1_leaf.visible_rows_delta;
                            overlapping_runs.push((run, l1_dir, l1_leaf));
                        }
                    }
                }
                let l0_touches = self
                    .header
                    .frag_l0_inline
                    .iter()
                    .any(|(_, m)| m.id() >= leaf.min_frag_id && m.id() <= leaf.max_frag_id);
                let eff_vis = (leaf.visible_rows as i64 + delta).max(0) as u64;
                if !l0_touches && offset >= cursor + eff_vis {
                    cursor += eff_vis;
                    continue;
                }
                // Straddling leaf: fetch L2 leaf + overlapping delta leaves.
                let mut map: BTreeMap<u64, Fragment> = BTreeMap::new();
                for rec in fetch_leaf_records(&self.store, &sst.path, leaf, &dir.dict).await {
                    if let FragRecord::Upsert(f) = rec {
                        map.insert(f.id, f);
                    }
                }
                for (run, l1_dir, l1_leaf) in overlapping_runs {
                    for rec in
                        fetch_leaf_records(&self.store, &run.path, l1_leaf, &l1_dir.dict).await
                    {
                        match rec {
                            FragRecord::Upsert(f) => {
                                map.insert(f.id, f);
                            }
                            FragRecord::Tombstone(id) => {
                                map.remove(&id);
                            }
                        }
                    }
                }
                for (_, m) in &self.header.frag_l0_inline {
                    let id = m.id();
                    if id >= leaf.min_frag_id && id <= leaf.max_frag_id {
                        match m {
                            FragMutation::Upsert(f) => {
                                map.insert(f.id, f.clone());
                            }
                            FragMutation::Delete(did) => {
                                map.remove(did);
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
        }
        None
    }

    /// Full scan: reads whole SSTs (1 GET per SST) and merges L1/L0 deltas.
    pub async fn full_scan(&self) -> Vec<Fragment> {
        let Some(sb) = &self.sb else {
            return Vec::new();
        };
        let mut by_id: BTreeMap<u64, Fragment> = BTreeMap::new();
        for sst in &sb.frag_l2 {
            let (dir, leaves) = fetch_slab_all_records(&self.store, sst).await;
            self.cache
                .write()
                .unwrap()
                .dirs
                .insert(sst.uuid, Arc::new(dir));
            for l in leaves {
                for rec in l {
                    if let FragRecord::Upsert(f) = rec {
                        by_id.insert(f.id, f);
                    }
                }
            }
        }
        for run in &sb.frag_l1 {
            let (dir, leaves) = fetch_slab_all_records(&self.store, run).await;
            self.cache
                .write()
                .unwrap()
                .dirs
                .insert(run.uuid, Arc::new(dir));
            for l in leaves {
                for rec in l {
                    match rec {
                        FragRecord::Upsert(f) => {
                            by_id.insert(f.id, f);
                        }
                        FragRecord::Tombstone(id) => {
                            by_id.remove(&id);
                        }
                    }
                }
            }
        }
        for (_, m) in &self.header.frag_l0_inline {
            match m {
                FragMutation::Upsert(f) => {
                    by_id.insert(f.id, f.clone());
                }
                FragMutation::Delete(id) => {
                    by_id.remove(id);
                }
            }
        }
        by_id.into_values().collect()
    }

    /// Commit fragment mutations to L0 inline tail, auto-flushing to L1 delta SST at cap 16.
    pub async fn commit_frag_mutations(
        &mut self,
        muts: Vec<FragMutation>,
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

        for m in muts.iter() {
            if let FragMutation::Upsert(f) = m {
                self.header.next_fragment_id = self.header.next_fragment_id.max(f.id + 1);
            }
        }

        // Large delta (e.g., wide backfill touching 100K frags) bypasses L0 inline cap directly
        // into an L1 delta SST with touched-fragment bitmap.
        if muts.len() > L0_INLINE_CAP {
            self.flush_slice_to_l1(muts, vis_delta).await;
            let mbytes = encode_manifest_header(&self.header);
            self.store
                .put_bytes(
                    &Path::from(format!("_versions/{next_version}.manifest")),
                    Bytes::from(mbytes),
                )
                .await
                .expect("put manifest");
            return;
        }

        for m in muts {
            self.header.seq += 1;
            self.header.frag_l0_inline.push((self.header.seq, m));
        }

        if self.header.frag_l0_inline.len() >= L0_INLINE_CAP {
            let drained: Vec<_> = self
                .header
                .frag_l0_inline
                .drain(..)
                .map(|(_, m)| m)
                .collect();
            self.flush_slice_to_l1(drained, 0).await;
        }

        let mbytes = encode_manifest_header(&self.header);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{next_version}.manifest")),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    async fn flush_slice_to_l1(&mut self, mut muts: Vec<FragMutation>, vis_delta_override: i64) {
        let mut touched = RoaringBitmap::new();
        muts.sort_by_key(|m| m.id());
        // Dedup by id (last wins).
        let mut dedup: BTreeMap<u64, FragMutation> = BTreeMap::new();
        for m in muts {
            if let Ok(id32) = u32::try_from(m.id()) {
                touched.insert(id32);
            }
            dedup.insert(m.id(), m);
        }
        let recs: Vec<FragRecord> = dedup
            .into_values()
            .map(|m| match m {
                FragMutation::Upsert(f) => FragRecord::Upsert(f),
                FragMutation::Delete(id) => FragRecord::Tombstone(id),
            })
            .collect();
        let mut leaves_in = Vec::new();
        for (idx, chunk) in recs.chunks(LEAF_TARGET_FRAGS).enumerate() {
            let min_k = order_key_for_id(chunk.first().unwrap().id());
            let max_k = order_key_for_id(chunk.last().unwrap().id());
            let d = if idx == 0 { vis_delta_override } else { 0 };
            leaves_in.push((min_k, max_k, chunk.to_vec(), d));
        }
        let (meta, bytes, dir, dict, touched_opt) = encode_packed_slab(
            "_meta/sst",
            "lance",
            leaves_in,
            true,
            self.header.seq,
            Some(touched),
        );
        self.store
            .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
            .await
            .expect("put l1 sst");
        self.cache.write().unwrap().dirs.insert(
            meta.uuid,
            Arc::new(LoadedSlabDir {
                dict,
                leaves: dir,
                touched: touched_opt,
            }),
        );

        let mut sb = (**self.sb.as_ref().expect("sb")).clone();
        sb.frag_l1.push(meta);
        let sb_bytes = encode_superblock(&sb);
        let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
        let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
        self.store
            .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
            .await
            .expect("put sb");
        let sb_arc = Arc::new(sb);
        self.cache.write().unwrap().sb = Some(Arc::clone(&sb_arc));
        self.sb = Some(sb_arc);
        self.header.sb_path = Some(sb_path);
        self.header.sb_blake3 = sb_blake3;
    }

    /// Out-of-order rewrite demonstrating sparse `fidx` + fractional `order_key`.
    pub fn relocate_fragment_order_key(&mut self, frag_id: u64, after_id: u64, before_id: u64) {
        let a = order_key_for_id(after_id);
        let b = order_key_for_id(before_id);
        let mid = midpoint_key(&a, &b);
        if let Some(sb) = &mut self.sb {
            let mut new_sb = (**sb).clone();
            new_sb.frag_fidx.insert(frag_id, mid);
            *sb = Arc::new(new_sb);
        }
    }

    /// Dual-domain isolation: update `idx` domain ONLY (rewrites 0 `frag` bytes!).
    pub async fn commit_idx_update(&mut self, idx: IndexMetadata) {
        let next_version = self.header.version + 1;
        self.header.version = next_version;
        self.header.seq += 1;
        self.header.idx_l0_inline.push(IdxDeltaEntry { index: idx });
        if self.header.idx_l0_inline.len() >= L0_INLINE_CAP {
            let drained: Vec<_> = self
                .header
                .idx_l0_inline
                .drain(..)
                .map(|e| e.index)
                .collect();
            let enc = encode_idx_domain(&drained);
            let idx_path = format!("_meta/sst/{}.idx.delta", Uuid::new_v4());
            self.store
                .put_bytes(&Path::from(idx_path.as_str()), Bytes::from(enc))
                .await
                .expect("put idx delta");
            let mut sb = (**self.sb.as_ref().expect("sb")).clone();
            sb.idx_l1_paths.push(idx_path);
            let sb_bytes = encode_superblock(&sb);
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
        let mbytes = encode_manifest_header(&self.header);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{next_version}.manifest")),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    /// Manual `compact_metadata(frag)`: merge L0 + L1 runs into overlapping L2 SSTs,
    /// dropping tombstones, leaving `idx` domain untouched.
    pub async fn compact_metadata_frag(&mut self) {
        let Some(sb_arc) = self.sb.clone() else {
            return;
        };
        if self.header.frag_l0_inline.is_empty() && sb_arc.frag_l1.is_empty() {
            return;
        }
        // Collect touched ranges from L0 + L1.
        let mut updates: BTreeMap<u64, FragMutation> = BTreeMap::new();
        for run in &sb_arc.frag_l1 {
            let (_, leaves) = fetch_slab_all_records(&self.store, run).await;
            for l in leaves {
                for rec in l {
                    match rec {
                        FragRecord::Upsert(f) => {
                            updates.insert(f.id, FragMutation::Upsert(f));
                        }
                        FragRecord::Tombstone(id) => {
                            updates.insert(id, FragMutation::Delete(id));
                        }
                    }
                }
            }
        }
        for (_, m) in self.header.frag_l0_inline.drain(..) {
            updates.insert(m.id(), m);
        }

        let mut new_l2 = Vec::with_capacity(sb_arc.frag_l2.len());
        let mut remaining_updates = updates;
        for sst in &sb_arc.frag_l2 {
            let overlaps = remaining_updates
                .range(sst.min_frag_id..=sst.max_frag_id)
                .next()
                .is_some();
            if !overlaps {
                new_l2.push(sst.clone());
                continue;
            }
            let (_, leaves) = fetch_slab_all_records(&self.store, sst).await;
            let mut merged: BTreeMap<u64, Fragment> = BTreeMap::new();
            for l in leaves {
                for rec in l {
                    if let FragRecord::Upsert(f) = rec {
                        merged.insert(f.id, f);
                    }
                }
            }
            let keys_in: Vec<u64> = remaining_updates
                .range(sst.min_frag_id..=sst.max_frag_id)
                .map(|(k, _)| *k)
                .collect();
            for k in keys_in {
                if let Some(m) = remaining_updates.remove(&k) {
                    match m {
                        FragMutation::Upsert(f) => {
                            merged.insert(k, f);
                        }
                        FragMutation::Delete(_) => {
                            merged.remove(&k);
                        }
                    }
                }
            }
            let all_frags: Vec<Fragment> = merged.into_values().collect();
            let mut leaves_in = Vec::new();
            for chunk in all_frags.chunks(LEAF_TARGET_FRAGS) {
                let min_k = order_key_for_id(chunk.first().unwrap().id);
                let max_k = order_key_for_id(chunk.last().unwrap().id);
                let recs = chunk
                    .iter()
                    .map(|f| FragRecord::Upsert(f.clone()))
                    .collect();
                leaves_in.push((min_k, max_k, recs, 0));
            }
            let (meta, bytes, dir, dict, touched) = encode_packed_slab(
                "_meta/sst",
                "lance",
                leaves_in,
                false,
                self.header.seq,
                None,
            );
            self.store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put compacted l2");
            self.cache.write().unwrap().dirs.insert(
                meta.uuid,
                Arc::new(LoadedSlabDir {
                    dict,
                    leaves: dir,
                    touched,
                }),
            );
            new_l2.push(meta);
        }
        // Any appended fragments beyond max L2 key go into tail SST.
        let tail_frags: Vec<Fragment> = remaining_updates
            .into_values()
            .filter_map(|m| match m {
                FragMutation::Upsert(f) => Some(f),
                FragMutation::Delete(_) => None,
            })
            .collect();
        if !tail_frags.is_empty() {
            let mut leaves_in = Vec::new();
            for chunk in tail_frags.chunks(LEAF_TARGET_FRAGS) {
                let min_k = order_key_for_id(chunk.first().unwrap().id);
                let max_k = order_key_for_id(chunk.last().unwrap().id);
                let recs = chunk
                    .iter()
                    .map(|f| FragRecord::Upsert(f.clone()))
                    .collect();
                leaves_in.push((min_k, max_k, recs, 0));
            }
            let (meta, bytes, dir, dict, touched) = encode_packed_slab(
                "_meta/sst",
                "lance",
                leaves_in,
                false,
                self.header.seq,
                None,
            );
            self.store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put tail l2");
            self.cache.write().unwrap().dirs.insert(
                meta.uuid,
                Arc::new(LoadedSlabDir {
                    dict,
                    leaves: dir,
                    touched,
                }),
            );
            new_l2.push(meta);
        }

        let mut new_sb = (*sb_arc).clone();
        new_sb.frag_l2 = new_l2;
        new_sb.frag_l1.clear();
        let sb_bytes = encode_superblock(&new_sb);
        let sb_blake3 = *blake3::hash(&sb_bytes).as_bytes();
        let sb_path = format!("_meta/sb/{}.sb", Uuid::new_v4());
        self.store
            .put_bytes(&Path::from(sb_path.as_str()), Bytes::from(sb_bytes))
            .await
            .expect("put compacted sb");
        let sb_new_arc = Arc::new(new_sb);
        self.cache.write().unwrap().sb = Some(Arc::clone(&sb_new_arc));
        self.sb = Some(sb_new_arc);
        self.header.version += 1;
        self.header.sb_path = Some(sb_path);
        self.header.sb_blake3 = sb_blake3;
        let mbytes = encode_manifest_header(&self.header);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{}.manifest", self.header.version)),
                Bytes::from(mbytes),
            )
            .await
            .expect("put compacted manifest");
    }

    /// GC reachability walk over retained versions.
    pub async fn gc_reachable_objects(store: &CountingStore, versions: &[u64]) -> HashSet<String> {
        let mut live = HashSet::new();
        let mut seen_sbs = HashSet::new();
        for &v in versions {
            let mbytes = store
                .get_bytes(&Path::from(format!("_versions/{v}.manifest")))
                .await
                .expect("get manifest");
            let (_, sb_ref, _, _, _, _, _) = decode_manifest_header_meta(&mbytes);
            if let Some((sb_path, sb_hash)) = sb_ref {
                live.insert(sb_path.clone());
                if seen_sbs.insert(sb_path.clone()) {
                    let sbytes = store
                        .get_bytes(&Path::from(sb_path.as_str()))
                        .await
                        .expect("get sb");
                    let sb = decode_superblock(&sbytes, &sb_hash);
                    live.insert(sb.schema_path);
                    live.insert(sb.txidx_path);
                    if let Some(ip) = sb.idx_l2_path {
                        live.insert(ip);
                    }
                    for ip in sb.idx_l1_paths {
                        live.insert(ip);
                    }
                    for m in sb.frag_l2.iter().chain(sb.frag_l1.iter()) {
                        live.insert(m.path.clone());
                    }
                }
            }
        }
        live
    }
}

#[async_trait]
impl ExternalFragmentSource for ManifestLsm {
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
        // Note: this model sorts natively by fractional `order_key`
        // (for CompactFiles logical order), whereas FragmentSource contract requires
        // strictly ascending u32 frag_id order.
        out.sort_by_key(|f| f.id);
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
