// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Shared packed slab encoding reused by the packed tree, flat leaf directory,
//! and spec-based LSM prototypes:
//! - ~32 logical leaves per immutable slab (target `LEAF_TARGET_FRAGS = 2048`).
//! - Per-slab layout dictionary deduplicating `field_ids` and `column_indices`.
//! - One Zstd-compressed (level 3) binary row per logical leaf.
//! - Byte-range leaf directory with key ranges, signed `visible_rows_delta`,
//!   exact `visible_rows`/`physical_rows`/`frag_count`, and per-leaf BLAKE3.
//! - Optional touched-fragment `RoaringBitmap` filter for delta SSTs.

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;

use lance_file::version::ConcreteFileVersion;
use lance_table::format::{DataFile, DeletionFile, DeletionFileType, Fragment, IndexMetadata};
use object_store::path::Path;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::store::CountingStore;

pub const LEAF_TARGET_FRAGS: usize = 2048;
pub const LEAVES_PER_SLAB: usize = 32;
pub const ZSTD_LEVEL: i32 = 3;

#[derive(Debug, Clone)]
pub struct LayoutDict {
    pub entries: Vec<Arc<[i32]>>,
}

impl LayoutDict {
    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for list in &self.entries {
            buf.extend_from_slice(&(list.len() as u32).to_le_bytes());
            for &v in list.iter() {
                buf.extend_from_slice(&v.to_le_bytes());
            }
        }
        buf
    }

    pub fn decode(bytes: &[u8]) -> Self {
        let mut cur = Cursor::new(bytes);
        let count = cur.read_u32() as usize;
        let mut entries = Vec::with_capacity(count);
        for _ in 0..count {
            let len = cur.read_u32() as usize;
            let mut v = Vec::with_capacity(len);
            for _ in 0..len {
                v.push(cur.read_i32());
            }
            entries.push(Arc::from(v));
        }
        Self { entries }
    }
}

struct DictBuilder {
    entries: Vec<Arc<[i32]>>,
    by_ptr: HashMap<(*const i32, usize), u32>,
    by_val: HashMap<Vec<i32>, u32>,
}

impl DictBuilder {
    fn new() -> Self {
        Self {
            entries: Vec::new(),
            by_ptr: HashMap::new(),
            by_val: HashMap::new(),
        }
    }

    fn intern(&mut self, list: &Arc<[i32]>) -> u32 {
        let ptr_key = (list.as_ptr(), list.len());
        if let Some(&id) = self.by_ptr.get(&ptr_key) {
            return id;
        }
        if let Some(&id) = self.by_val.get(list.as_ref()) {
            self.by_ptr.insert(ptr_key, id);
            return id;
        }
        let id = self.entries.len() as u32;
        self.entries.push(Arc::clone(list));
        self.by_val.insert(list.as_ref().to_vec(), id);
        self.by_ptr.insert(ptr_key, id);
        id
    }

    fn finish(self) -> LayoutDict {
        LayoutDict {
            entries: self.entries,
        }
    }
}

/// One record inside a leaf (supports tombstones for delta SSTs).
#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum FragRecord {
    Upsert(Fragment),
    Tombstone(u64),
}

impl FragRecord {
    pub fn id(&self) -> u64 {
        match self {
            Self::Upsert(f) => f.id,
            Self::Tombstone(id) => *id,
        }
    }
}

#[derive(Debug, Clone)]
pub struct LeafDirEntry {
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub min_frag_id: u64,
    pub max_frag_id: u64,
    pub frag_count: u64,
    pub physical_rows: u64,
    pub visible_rows: u64,
    pub visible_rows_delta: i64,
    pub offset: u64,
    pub len: u32,
    pub blake3: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct SlabMeta {
    pub uuid: Uuid,
    pub path: String,
    pub total_size: u64,
    pub blake3: [u8; 32],
    pub min_key: Vec<u8>,
    pub max_key: Vec<u8>,
    pub min_frag_id: u64,
    pub max_frag_id: u64,
    pub frag_count: u64,
    pub physical_rows: u64,
    pub visible_rows: u64,
    pub visible_rows_delta: i64,
    pub dict_offset: u64,
    pub dict_len: u32,
    pub dir_offset: u64,
    pub dir_len: u32,
    pub is_delta: bool,
    pub watermark: u64,
    pub touched_offset: u64,
    pub touched_len: u32,
}

#[derive(Debug, Clone)]
pub struct LoadedSlabDir {
    pub dict: Arc<LayoutDict>,
    pub leaves: Vec<LeafDirEntry>,
    pub touched: Option<RoaringBitmap>,
}

/// Input leaf tuple: `(min_key, max_key, records, visible_rows_delta)`.
pub type SlabLeafInput = (Vec<u8>, Vec<u8>, Vec<FragRecord>, i64);

/// Encodes a set of logical leaves into one packed immutable slab.
/// Returns `(SlabMeta, encoded_bytes, Vec<LeafDirEntry>, Arc<LayoutDict>, Option<RoaringBitmap>)`.
pub fn encode_packed_slab(
    prefix: &str,
    ext: &str,
    leaves_in: Vec<SlabLeafInput>,
    is_delta: bool,
    watermark: u64,
    touched: Option<RoaringBitmap>,
) -> (
    SlabMeta,
    Vec<u8>,
    Vec<LeafDirEntry>,
    Arc<LayoutDict>,
    Option<RoaringBitmap>,
) {
    let mut dict_builder = DictBuilder::new();
    let mut buf = Vec::new();
    let mut dir = Vec::with_capacity(leaves_in.len());

    let mut total_frags = 0u64;
    let mut total_phys = 0u64;
    let mut total_vis = 0u64;
    let mut total_delta = 0i64;
    let mut min_frag_id = u64::MAX;
    let mut max_frag_id = 0u64;
    let mut min_key = Vec::new();
    let mut max_key = Vec::new();

    for (li, (l_min_key, l_max_key, records, vis_delta)) in leaves_in.into_iter().enumerate() {
        let mut raw = Vec::with_capacity(records.len() * 88 + 8);
        raw.extend_from_slice(&(records.len() as u32).to_le_bytes());

        let mut l_min_id = u64::MAX;
        let mut l_max_id = 0u64;
        let mut l_frags = 0u64;
        let mut l_phys = 0u64;
        let mut l_vis = 0u64;

        for rec in &records {
            let id = rec.id();
            l_min_id = l_min_id.min(id);
            l_max_id = l_max_id.max(id);
            match rec {
                FragRecord::Tombstone(_) => {
                    raw.push(0); // tombstone tag
                    raw.extend_from_slice(&id.to_le_bytes());
                }
                FragRecord::Upsert(f) => {
                    raw.push(1); // upsert tag
                    raw.extend_from_slice(&f.id.to_le_bytes());
                    raw.extend_from_slice(&f.physical_rows.unwrap_or(usize::MAX).to_le_bytes());
                    if let Some(p) = f.physical_rows {
                        l_phys += p as u64;
                        let del = f
                            .deletion_file
                            .as_ref()
                            .and_then(|d| d.num_deleted_rows)
                            .unwrap_or(0) as u64;
                        l_vis += (p as u64).saturating_sub(del);
                    }
                    l_frags += 1;
                    let has_del = f.deletion_file.is_some();
                    raw.push(if has_del { 1 } else { 0 });
                    if let Some(df) = &f.deletion_file {
                        raw.extend_from_slice(&df.read_version.to_le_bytes());
                        raw.extend_from_slice(&df.id.to_le_bytes());
                        raw.push(match df.file_type {
                            DeletionFileType::Array => 0,
                            DeletionFileType::Bitmap => 1,
                        });
                        raw.extend_from_slice(
                            &df.num_deleted_rows.unwrap_or(usize::MAX).to_le_bytes(),
                        );
                    }
                    raw.extend_from_slice(&(f.files.len() as u32).to_le_bytes());
                    for file in &f.files {
                        let pb = file.path.as_bytes();
                        raw.extend_from_slice(&(pb.len() as u16).to_le_bytes());
                        raw.extend_from_slice(pb);
                        let fid = dict_builder.intern(&file.fields);
                        let cid = dict_builder.intern(&file.column_indices);
                        raw.extend_from_slice(&fid.to_le_bytes());
                        raw.extend_from_slice(&cid.to_le_bytes());
                        raw.extend_from_slice(&file.file_major_version.to_le_bytes());
                        raw.extend_from_slice(&file.file_minor_version.to_le_bytes());
                        let fsize = file.file_size_bytes.get().map_or(0, |v| v.get());
                        raw.extend_from_slice(&fsize.to_le_bytes());
                        raw.extend_from_slice(&file.base_id.unwrap_or(u32::MAX).to_le_bytes());
                    }
                }
            }
        }

        let compressed = zstd::bulk::compress(&raw, ZSTD_LEVEL).expect("zstd compress leaf");
        let leaf_hash = *blake3::hash(&compressed).as_bytes();
        let offset = buf.len() as u64;
        let len = compressed.len() as u32;
        buf.extend_from_slice(&compressed);

        if l_min_id == u64::MAX {
            l_min_id = 0;
        }
        if li == 0 {
            min_key = l_min_key.clone();
            min_frag_id = l_min_id;
        } else if l_min_key < min_key {
            min_key = l_min_key.clone();
            min_frag_id = min_frag_id.min(l_min_id);
        } else {
            min_frag_id = min_frag_id.min(l_min_id);
        }
        if l_max_key > max_key {
            max_key = l_max_key.clone();
        }
        max_frag_id = max_frag_id.max(l_max_id);
        total_frags += l_frags;
        total_phys += l_phys;
        total_vis += l_vis;
        total_delta += vis_delta;

        dir.push(LeafDirEntry {
            min_key: l_min_key,
            max_key: l_max_key,
            min_frag_id: l_min_id,
            max_frag_id: l_max_id,
            frag_count: l_frags,
            physical_rows: l_phys,
            visible_rows: l_vis,
            visible_rows_delta: vis_delta,
            offset,
            len,
            blake3: leaf_hash,
        });
    }

    let dict = Arc::new(dict_builder.finish());
    let dict_raw = dict.encode();
    let dict_offset = buf.len() as u64;
    let dict_len = dict_raw.len() as u32;
    buf.extend_from_slice(&dict_raw);

    let dir_raw = encode_leaf_dir(&dir);
    let dir_offset = buf.len() as u64;
    let dir_len = dir_raw.len() as u32;
    buf.extend_from_slice(&dir_raw);

    let (touched_offset, touched_len) = if let Some(bm) = &touched {
        let mut tbuf = Vec::new();
        bm.serialize_into(&mut tbuf).expect("serialize bitmap");
        let off = buf.len() as u64;
        let len = tbuf.len() as u32;
        buf.extend_from_slice(&tbuf);
        (off, len)
    } else {
        (0, 0)
    };

    // 36-byte trailer for self-describing reads.
    buf.extend_from_slice(b"LPK1");
    buf.extend_from_slice(&dict_offset.to_le_bytes());
    buf.extend_from_slice(&dict_len.to_le_bytes());
    buf.extend_from_slice(&dir_offset.to_le_bytes());
    buf.extend_from_slice(&dir_len.to_le_bytes());
    buf.extend_from_slice(&touched_offset.to_le_bytes());
    buf.extend_from_slice(&touched_len.to_le_bytes());

    let slab_hash = *blake3::hash(&buf).as_bytes();
    let uuid = Uuid::new_v4();
    let path = format!("{prefix}/{uuid}.{ext}");
    let total_size = buf.len() as u64;
    if min_frag_id == u64::MAX {
        min_frag_id = 0;
    }

    let meta = SlabMeta {
        uuid,
        path,
        total_size,
        blake3: slab_hash,
        min_key,
        max_key,
        min_frag_id,
        max_frag_id,
        frag_count: total_frags,
        physical_rows: total_phys,
        visible_rows: total_vis,
        visible_rows_delta: total_delta,
        dict_offset,
        dict_len,
        dir_offset,
        dir_len,
        is_delta,
        watermark,
        touched_offset,
        touched_len,
    };

    (meta, buf, dir, dict, touched)
}

pub fn encode_leaf_dir(dir: &[LeafDirEntry]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(4 + dir.len() * 96);
    buf.extend_from_slice(&(dir.len() as u32).to_le_bytes());
    for e in dir {
        buf.extend_from_slice(&(e.min_key.len() as u16).to_le_bytes());
        buf.extend_from_slice(&e.min_key);
        buf.extend_from_slice(&(e.max_key.len() as u16).to_le_bytes());
        buf.extend_from_slice(&e.max_key);
        buf.extend_from_slice(&e.min_frag_id.to_le_bytes());
        buf.extend_from_slice(&e.max_frag_id.to_le_bytes());
        buf.extend_from_slice(&e.frag_count.to_le_bytes());
        buf.extend_from_slice(&e.physical_rows.to_le_bytes());
        buf.extend_from_slice(&e.visible_rows.to_le_bytes());
        buf.extend_from_slice(&e.visible_rows_delta.to_le_bytes());
        buf.extend_from_slice(&e.offset.to_le_bytes());
        buf.extend_from_slice(&e.len.to_le_bytes());
        buf.extend_from_slice(&e.blake3);
    }
    buf
}

pub fn decode_leaf_dir(bytes: &[u8]) -> Vec<LeafDirEntry> {
    let mut cur = Cursor::new(bytes);
    let count = cur.read_u32() as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let min_len = cur.read_u16() as usize;
        let min_key = cur.read_bytes(min_len).to_vec();
        let max_len = cur.read_u16() as usize;
        let max_key = cur.read_bytes(max_len).to_vec();
        let min_frag_id = cur.read_u64();
        let max_frag_id = cur.read_u64();
        let frag_count = cur.read_u64();
        let physical_rows = cur.read_u64();
        let visible_rows = cur.read_u64();
        let visible_rows_delta = cur.read_i64();
        let offset = cur.read_u64();
        let len = cur.read_u32();
        let mut blake3 = [0u8; 32];
        blake3.copy_from_slice(cur.read_bytes(32));
        out.push(LeafDirEntry {
            min_key,
            max_key,
            min_frag_id,
            max_frag_id,
            frag_count,
            physical_rows,
            visible_rows,
            visible_rows_delta,
            offset,
            len,
            blake3,
        });
    }
    out
}

pub fn decode_leaf_records(
    compressed: &[u8],
    expected_blake3: &[u8; 32],
    dict: &LayoutDict,
) -> Vec<FragRecord> {
    let actual = blake3::hash(compressed);
    assert_eq!(actual.as_bytes(), expected_blake3, "leaf BLAKE3 mismatch");
    let raw = zstd::bulk::decompress(compressed, 64 * 1024 * 1024).expect("zstd decompress leaf");
    let mut cur = Cursor::new(&raw);
    let count = cur.read_u32() as usize;
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let tag = cur.read_u8();
        if tag == 0 {
            let id = cur.read_u64();
            out.push(FragRecord::Tombstone(id));
        } else {
            let id = cur.read_u64();
            let phys_raw = cur.read_u64();
            let physical_rows = (phys_raw != usize::MAX as u64).then_some(phys_raw as usize);
            let has_del = cur.read_u8() != 0;
            let deletion_file = if has_del {
                let read_version = cur.read_u64();
                let del_id = cur.read_u64();
                let file_type = if cur.read_u8() == 0 {
                    DeletionFileType::Array
                } else {
                    DeletionFileType::Bitmap
                };
                let nd_raw = cur.read_u64();
                let num_deleted_rows = (nd_raw != usize::MAX as u64).then_some(nd_raw as usize);
                Some(DeletionFile {
                    read_version,
                    id: del_id,
                    file_type,
                    num_deleted_rows,
                    path: None,
                    inline: None,
                    base_id: None,
                })
            } else {
                None
            };
            let file_count = cur.read_u32() as usize;
            let mut files = Vec::with_capacity(file_count);
            for _ in 0..file_count {
                let plen = cur.read_u16() as usize;
                let path = std::str::from_utf8(cur.read_bytes(plen))
                    .expect("utf8 path")
                    .to_string();
                let fid = cur.read_u32() as usize;
                let cid = cur.read_u32() as usize;
                let major = cur.read_u32();
                let minor = cur.read_u32();
                let fsize = cur.read_u64();
                let base_raw = cur.read_u32();
                let base_id = (base_raw != u32::MAX).then_some(base_raw);
                let ver = ConcreteFileVersion::from_data_file_numbers(major, minor)
                    .unwrap_or(ConcreteFileVersion::V2_0);
                let (file_major_version, file_minor_version) = ver.to_data_file_numbers();
                files.push(DataFile {
                    path,
                    fields: Arc::clone(&dict.entries[fid]),
                    column_indices: Arc::clone(&dict.entries[cid]),
                    file_major_version,
                    file_minor_version,
                    file_size_bytes: NonZero::new(fsize).into(),
                    file_metadata_size_bytes: None,
                    base_id,
                });
            }
            out.push(FragRecord::Upsert(Fragment {
                id,
                files,
                deletion_file,
                row_id_meta: None,
                physical_rows,
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                overlays: vec![],
                clustering_id: None,
                metadata: HashMap::new(),
            }));
        }
    }
    out
}

/// Fetch dict + dir (+ optional touched bitmap) in a SINGLE Range GET using offsets stored in parent.
pub async fn fetch_slab_dir(store: &CountingStore, meta: &SlabMeta) -> LoadedSlabDir {
    let start = meta.dict_offset;
    let end = if meta.touched_len > 0 {
        meta.touched_offset + meta.touched_len as u64
    } else {
        meta.dir_offset + meta.dir_len as u64
    };
    let tail = store
        .get_range_bytes(&Path::from(meta.path.as_str()), start..end)
        .await
        .expect("range get slab dir");
    let d_end = meta.dict_len as usize;
    let dict = Arc::new(LayoutDict::decode(&tail[0..d_end]));
    let dir_rel_start = (meta.dir_offset - start) as usize;
    let dir_rel_end = dir_rel_start + meta.dir_len as usize;
    let leaves = decode_leaf_dir(&tail[dir_rel_start..dir_rel_end]);
    let touched = if meta.touched_len > 0 {
        let t_rel_start = (meta.touched_offset - start) as usize;
        let t_rel_end = t_rel_start + meta.touched_len as usize;
        Some(RoaringBitmap::deserialize_from(&tail[t_rel_start..t_rel_end]).expect("bitmap"))
    } else {
        None
    };
    LoadedSlabDir {
        dict,
        leaves,
        touched,
    }
}

/// Fetch a single leaf via Range GET and decode using cached layout dict.
pub async fn fetch_leaf_records(
    store: &CountingStore,
    path: &str,
    entry: &LeafDirEntry,
    dict: &LayoutDict,
) -> Vec<FragRecord> {
    let bytes = store
        .get_range_bytes(
            &Path::from(path),
            entry.offset..(entry.offset + entry.len as u64),
        )
        .await
        .expect("range get leaf");
    decode_leaf_records(&bytes, &entry.blake3, dict)
}

/// Fetch an entire slab in ONE GET (used on full scan) and verify BLAKE3.
pub async fn fetch_slab_all_records(
    store: &CountingStore,
    meta: &SlabMeta,
) -> (LoadedSlabDir, Vec<Vec<FragRecord>>) {
    let bytes = store
        .get_bytes(&Path::from(meta.path.as_str()))
        .await
        .expect("get whole slab");
    let actual = blake3::hash(&bytes);
    assert_eq!(actual.as_bytes(), &meta.blake3, "slab BLAKE3 mismatch");
    let dict_bytes =
        &bytes[meta.dict_offset as usize..(meta.dict_offset + meta.dict_len as u64) as usize];
    let dict = Arc::new(LayoutDict::decode(dict_bytes));
    let dir_bytes =
        &bytes[meta.dir_offset as usize..(meta.dir_offset + meta.dir_len as u64) as usize];
    let leaves = decode_leaf_dir(dir_bytes);
    let touched = if meta.touched_len > 0 {
        let tb = &bytes[meta.touched_offset as usize
            ..(meta.touched_offset + meta.touched_len as u64) as usize];
        Some(RoaringBitmap::deserialize_from(tb).expect("bitmap"))
    } else {
        None
    };
    let mut all_recs = Vec::with_capacity(leaves.len());
    for entry in &leaves {
        let slice = &bytes[entry.offset as usize..(entry.offset + entry.len as u64) as usize];
        all_recs.push(decode_leaf_records(slice, &entry.blake3, &dict));
    }
    (
        LoadedSlabDir {
            dict,
            leaves,
            touched,
        },
        all_recs,
    )
}

/// Encode `IndexMetadata` list compactly with Zstd (used identically by B, C, D `idx` domain).
pub fn encode_idx_domain(indices: &[IndexMetadata]) -> Vec<u8> {
    let mut raw = Vec::new();
    raw.extend_from_slice(&(indices.len() as u32).to_le_bytes());
    for idx in indices {
        raw.extend_from_slice(idx.uuid.as_bytes());
        let nb = idx.name.as_bytes();
        raw.extend_from_slice(&(nb.len() as u16).to_le_bytes());
        raw.extend_from_slice(nb);
        raw.extend_from_slice(&idx.dataset_version.to_le_bytes());
        raw.extend_from_slice(&idx.index_version.to_le_bytes());
        raw.extend_from_slice(&(idx.fields.len() as u32).to_le_bytes());
        for &f in &idx.fields {
            raw.extend_from_slice(&f.to_le_bytes());
        }
        if let Some(bm) = &idx.fragment_bitmap {
            let mut bm_buf = Vec::new();
            bm.serialize_into(&mut bm_buf)
                .expect("serialize idx bitmap");
            raw.extend_from_slice(&(bm_buf.len() as u32).to_le_bytes());
            raw.extend_from_slice(&bm_buf);
        } else {
            raw.extend_from_slice(&0u32.to_le_bytes());
        }
    }
    zstd::bulk::compress(&raw, ZSTD_LEVEL).expect("zstd idx")
}

/// Encode inline fragments (for ≤32 KiB inline bypass).
pub fn encode_inline_frags(frags: &[Fragment]) -> Vec<u8> {
    let mut dict = DictBuilder::new();
    let mut raw = Vec::new();
    raw.extend_from_slice(&(frags.len() as u32).to_le_bytes());
    for f in frags {
        raw.extend_from_slice(&f.id.to_le_bytes());
        raw.extend_from_slice(&f.physical_rows.unwrap_or(usize::MAX).to_le_bytes());
        raw.push(if f.deletion_file.is_some() { 1 } else { 0 });
        if let Some(df) = &f.deletion_file {
            raw.extend_from_slice(&df.num_deleted_rows.unwrap_or(usize::MAX).to_le_bytes());
        }
        raw.extend_from_slice(&(f.files.len() as u32).to_le_bytes());
        for file in &f.files {
            let pb = file.path.as_bytes();
            raw.extend_from_slice(&(pb.len() as u16).to_le_bytes());
            raw.extend_from_slice(pb);
            raw.extend_from_slice(&dict.intern(&file.fields).to_le_bytes());
            raw.extend_from_slice(&dict.intern(&file.column_indices).to_le_bytes());
        }
    }
    let dict_bytes = dict.finish().encode();
    let mut out = Vec::with_capacity(4 + dict_bytes.len() + raw.len());
    out.extend_from_slice(&(dict_bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(&dict_bytes);
    out.extend_from_slice(&raw);
    zstd::bulk::compress(&out, ZSTD_LEVEL).expect("zstd inline")
}

pub fn visible_rows_of(f: &Fragment) -> u64 {
    let phys = f.physical_rows.unwrap_or(0) as u64;
    let del = f
        .deletion_file
        .as_ref()
        .and_then(|d| d.num_deleted_rows)
        .unwrap_or(0) as u64;
    phys.saturating_sub(del)
}

pub fn order_key_for_id(id: u64) -> Vec<u8> {
    id.to_be_bytes().to_vec()
}

/// Compute a variable-length midpoint byte key strictly between `a` and `b`.
pub fn midpoint_key(a: &[u8], b: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(a.len().max(b.len()) + 1);
    let max_len = a.len().max(b.len());
    for i in 0..max_len {
        let ca = a.get(i).copied().unwrap_or(0);
        let cb = b.get(i).copied().unwrap_or(255);
        if ca == cb {
            out.push(ca);
        } else if cb - ca > 1 {
            out.push(ca + (cb - ca) / 2);
            return out;
        } else {
            out.push(ca);
            out.push(128);
            return out;
        }
    }
    out.push(128);
    out
}

pub struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, pos: 0 }
    }

    pub fn read_u8(&mut self) -> u8 {
        let v = self.bytes[self.pos];
        self.pos += 1;
        v
    }

    pub fn read_u16(&mut self) -> u16 {
        let v = u16::from_le_bytes(self.bytes[self.pos..self.pos + 2].try_into().unwrap());
        self.pos += 2;
        v
    }

    pub fn read_u32(&mut self) -> u32 {
        let v = u32::from_le_bytes(self.bytes[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        v
    }

    pub fn read_i32(&mut self) -> i32 {
        let v = i32::from_le_bytes(self.bytes[self.pos..self.pos + 4].try_into().unwrap());
        self.pos += 4;
        v
    }

    pub fn read_u64(&mut self) -> u64 {
        let v = u64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        v
    }

    pub fn read_i64(&mut self) -> i64 {
        let v = i64::from_le_bytes(self.bytes[self.pos..self.pos + 8].try_into().unwrap());
        self.pos += 8;
        v
    }

    pub fn read_bytes(&mut self, len: usize) -> &'a [u8] {
        let s = &self.bytes[self.pos..self.pos + len];
        self.pos += len;
        s
    }
}
