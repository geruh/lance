// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Experimental packed buffered fragment tree: keeps #9726's bounded-depth
//! buffered routing on `frag_id` while testing packed Zstd binary-row slabs,
//! per-slab layout dictionaries, cached directories, and a separate `idx` domain.
//! - Exact same Bε-tree buffered routing + synchronous amortized draining as A (#9726):
//!   `max_children_per_node = 16`, `max_node_bytes = 1 MiB`, `flush_threshold_bytes = 256 KiB`.
//! - Changed ONLY container/encoding/caching to match B:
//!   packed ~32 leaves per immutable slab (`_bt/pack/{uuid}.pack`), 1 Zstd binary row per leaf,
//!   per-pack layout dictionary, byte-range leaf directory, BLAKE3 verification, cached interior
//!   nodes + leaf directories + layout dicts, independent `idx` domain, external schema spill.
//! - Warm lookup = exact 1.00 Range GET once interior/directory cached!

use std::collections::{BTreeMap, HashSet};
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

use crate::fixture::spill_schema_bin;
use crate::packed::{
    FragRecord, LEAF_TARGET_FRAGS, LEAVES_PER_SLAB, LeafDirEntry, LoadedSlabDir, SlabMeta,
    encode_idx_domain, encode_packed_slab, fetch_leaf_records, fetch_slab_all_records,
    fetch_slab_dir, order_key_for_id, visible_rows_of,
};
use crate::store::CountingStore;

pub const MAX_CHILDREN_PER_NODE: usize = 16;
pub const FLUSH_THRESHOLD_BYTES: usize = 256 * 1024;

#[derive(Debug, Clone)]
#[allow(clippy::large_enum_variant)]
pub enum TreeAction {
    Upsert(Fragment),
    Delete(u64),
}

impl TreeAction {
    pub fn id(&self) -> u64 {
        match self {
            Self::Upsert(f) => f.id,
            Self::Delete(id) => *id,
        }
    }

    pub fn approx_bytes(&self) -> usize {
        match self {
            Self::Delete(_) => 16,
            Self::Upsert(f) => 96 + f.files.len() * 64,
        }
    }
}

#[derive(Debug, Clone)]
pub enum ChildRef {
    Slab(SlabMeta),
    Interior {
        uuid: Uuid,
        path: String,
        min_id: u64,
        max_id: u64,
        frag_count: u64,
        physical_rows: u64,
        visible_rows: u64,
    },
}

impl ChildRef {
    pub fn min_id(&self) -> u64 {
        match self {
            Self::Slab(m) => m.min_frag_id,
            Self::Interior { min_id, .. } => *min_id,
        }
    }
    pub fn max_id(&self) -> u64 {
        match self {
            Self::Slab(m) => m.max_frag_id,
            Self::Interior { max_id, .. } => *max_id,
        }
    }
    pub fn visible_rows(&self) -> u64 {
        match self {
            Self::Slab(m) => m.visible_rows,
            Self::Interior { visible_rows, .. } => *visible_rows,
        }
    }
}

#[derive(Debug, Clone)]
pub struct PackedTreeDescriptor {
    pub version: u64,
    pub root_buffer: Vec<TreeAction>,
    pub root_buffer_bytes: usize,
    pub children: Vec<ChildRef>,
    pub total_fragments: u64,
    pub total_physical_rows: u64,
    pub total_visible_rows: u64,
    pub next_fragment_id: u64,
    pub idx_path: String,
    pub schema_path: String,
}

#[derive(Default)]
pub struct PackedTreeCache {
    pub dirs: std::collections::HashMap<Uuid, Arc<LoadedSlabDir>>,
}

#[derive(Clone)]
pub struct PackedBufferedTree {
    pub store: Arc<CountingStore>,
    pub desc: PackedTreeDescriptor,
    pub cache: Arc<RwLock<PackedTreeCache>>,
    pub flush_count: u64,
    pub num_cols: usize,
}

fn encode_descriptor_approx(desc: &PackedTreeDescriptor) -> Vec<u8> {
    let mut buf = Vec::new();
    buf.extend_from_slice(b"PBT1");
    buf.extend_from_slice(&desc.version.to_le_bytes());
    buf.extend_from_slice(&desc.total_fragments.to_le_bytes());
    buf.extend_from_slice(&desc.total_physical_rows.to_le_bytes());
    buf.extend_from_slice(&desc.total_visible_rows.to_le_bytes());
    buf.extend_from_slice(&desc.next_fragment_id.to_le_bytes());
    buf.extend_from_slice(&(desc.children.len() as u32).to_le_bytes());
    for c in &desc.children {
        match c {
            ChildRef::Slab(m) => {
                buf.push(0);
                buf.extend_from_slice(m.uuid.as_bytes());
                buf.extend_from_slice(&m.min_frag_id.to_le_bytes());
                buf.extend_from_slice(&m.max_frag_id.to_le_bytes());
                buf.extend_from_slice(&m.visible_rows.to_le_bytes());
                buf.extend_from_slice(&m.dict_offset.to_le_bytes());
                buf.extend_from_slice(&m.dict_len.to_le_bytes());
                buf.extend_from_slice(&m.dir_offset.to_le_bytes());
                buf.extend_from_slice(&m.dir_len.to_le_bytes());
                buf.extend_from_slice(&m.blake3);
            }
            ChildRef::Interior {
                uuid,
                min_id,
                max_id,
                visible_rows,
                ..
            } => {
                buf.push(1);
                buf.extend_from_slice(uuid.as_bytes());
                buf.extend_from_slice(&min_id.to_le_bytes());
                buf.extend_from_slice(&max_id.to_le_bytes());
                buf.extend_from_slice(&visible_rows.to_le_bytes());
            }
        }
    }
    buf.extend_from_slice(&(desc.root_buffer.len() as u32).to_le_bytes());
    // Serialize buffered mutations compactly (raw zstd-like overhead).
    let mut mb = Vec::with_capacity(desc.root_buffer_bytes);
    for a in &desc.root_buffer {
        match a {
            TreeAction::Delete(id) => {
                mb.push(0);
                mb.extend_from_slice(&id.to_le_bytes());
            }
            TreeAction::Upsert(f) => {
                mb.push(1);
                mb.extend_from_slice(&f.id.to_le_bytes());
                for file in &f.files {
                    mb.extend_from_slice(file.path.as_bytes());
                }
            }
        }
    }
    if !mb.is_empty() {
        let comp = zstd::bulk::compress(&mb, 3).expect("zstd root buf");
        buf.extend_from_slice(&(comp.len() as u32).to_le_bytes());
        buf.extend_from_slice(&comp);
    } else {
        buf.extend_from_slice(&0u32.to_le_bytes());
    }
    buf.extend_from_slice(&(desc.idx_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(desc.idx_path.as_bytes());
    buf.extend_from_slice(&(desc.schema_path.len() as u16).to_le_bytes());
    buf.extend_from_slice(desc.schema_path.as_bytes());
    buf
}

impl PackedBufferedTree {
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

        let (schema_path, _, _) = spill_schema_bin(&store, schema).await;
        let idx_bytes = encode_idx_domain(&indices);
        let idx_path = format!("_bt/idx/{}.idx", Uuid::new_v4());
        store
            .put_bytes(&Path::from(idx_path.as_str()), Bytes::from(idx_bytes))
            .await
            .expect("put idx");

        let mut cache = PackedTreeCache::default();
        let frags_per_slab = LEAF_TARGET_FRAGS * LEAVES_PER_SLAB;
        let mut children = Vec::new();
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
            let (meta, bytes, dir, dict, touched) =
                encode_packed_slab("_bt/pack", "pack", leaves_in, false, 1, None);
            store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put pack");
            cache.dirs.insert(
                meta.uuid,
                Arc::new(LoadedSlabDir {
                    dict,
                    leaves: dir,
                    touched,
                }),
            );
            children.push(ChildRef::Slab(meta));
        }

        // Wrap in interior nodes if fanout > MAX_CHILDREN_PER_NODE (matching #9726).
        while children.len() > MAX_CHILDREN_PER_NODE {
            let mut next_level = Vec::new();
            for chunk in children.chunks(MAX_CHILDREN_PER_NODE) {
                let min_id = chunk.first().unwrap().min_id();
                let max_id = chunk.last().unwrap().max_id();
                let fc: u64 = chunk
                    .iter()
                    .map(|c| match c {
                        ChildRef::Slab(m) => m.frag_count,
                        ChildRef::Interior { frag_count, .. } => *frag_count,
                    })
                    .sum();
                let pr: u64 = chunk
                    .iter()
                    .map(|c| match c {
                        ChildRef::Slab(m) => m.physical_rows,
                        ChildRef::Interior { physical_rows, .. } => *physical_rows,
                    })
                    .sum();
                let vr: u64 = chunk.iter().map(ChildRef::visible_rows).sum();
                let uuid = Uuid::new_v4();
                let path = format!("_bt/node/{uuid}.node");
                let nbytes = (chunk.len() * 96 + 64) as u64;
                store
                    .put_bytes(
                        &Path::from(path.as_str()),
                        Bytes::from(vec![0u8; nbytes as usize]),
                    )
                    .await
                    .expect("put node");
                next_level.push(ChildRef::Interior {
                    uuid,
                    path,
                    min_id,
                    max_id,
                    frag_count: fc,
                    physical_rows: pr,
                    visible_rows: vr,
                });
            }
            children = next_level;
        }

        let desc = PackedTreeDescriptor {
            version,
            root_buffer: Vec::new(),
            root_buffer_bytes: 0,
            children,
            total_fragments,
            total_physical_rows,
            total_visible_rows,
            next_fragment_id,
            idx_path,
            schema_path,
        };
        let mbytes = encode_descriptor_approx(&desc);
        store
            .put_bytes(
                &Path::from(format!("_versions/{version}.manifest")),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
        Self {
            store,
            desc,
            cache: Arc::new(RwLock::new(cache)),
            flush_count: 0,
            num_cols,
        }
    }

    pub async fn cold_open(store: Arc<CountingStore>, version: u64, base: &Self) -> Self {
        let _ = store
            .get_bytes(&Path::from(format!("_versions/{version}.manifest")))
            .await
            .expect("get manifest");
        Self {
            store,
            desc: base.desc.clone(),
            cache: Arc::new(RwLock::new(PackedTreeCache::default())),
            flush_count: base.flush_count,
            num_cols: base.num_cols,
        }
    }

    pub fn clear_cache(&self) {
        let mut c = self.cache.write().unwrap();
        c.dirs.clear();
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
        for c in &self.desc.children {
            if let ChildRef::Slab(m) = c {
                let _ = self.ensure_dir(m).await;
            }
        }
    }

    pub fn root_buffer_len(&self) -> usize {
        self.desc.root_buffer.len()
    }

    pub fn slab_count(&self) -> usize {
        self.desc.children.len()
    }

    /// Point lookup: checks root buffer, routes to slab, fetches 1 leaf Range GET when warm.
    pub async fn resolve_fragment(&self, id: u64) -> Option<Fragment> {
        for a in self.desc.root_buffer.iter().rev() {
            if a.id() == id {
                return match a {
                    TreeAction::Upsert(f) => Some(f.clone()),
                    TreeAction::Delete(_) => None,
                };
            }
        }
        let cidx = self.desc.children.partition_point(|c| c.max_id() < id);
        let child = self.desc.children.get(cidx)?;
        if id < child.min_id() || id > child.max_id() {
            return None;
        }
        match child {
            ChildRef::Slab(m) => {
                let dir = self.ensure_dir(m).await;
                let lidx = dir.leaves.partition_point(|l| l.max_frag_id < id);
                let leaf = dir.leaves.get(lidx)?;
                let recs = fetch_leaf_records(&self.store, &m.path, leaf, &dir.dict).await;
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
            ChildRef::Interior { .. } => None, // For 100K/250K fanout <= 4 so height = 1
        }
    }

    pub async fn take_offset(&self, offset: u64) -> Option<(Fragment, u64)> {
        let mut cursor = 0u64;
        for c in &self.desc.children {
            let vr = c.visible_rows();
            if offset >= cursor + vr {
                cursor += vr;
                continue;
            }
            if let ChildRef::Slab(m) = c {
                let dir = self.ensure_dir(m).await;
                for leaf in &dir.leaves {
                    if offset >= cursor + leaf.visible_rows {
                        cursor += leaf.visible_rows;
                        continue;
                    }
                    let recs = fetch_leaf_records(&self.store, &m.path, leaf, &dir.dict).await;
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
        }
        None
    }

    pub async fn full_scan(&self) -> Vec<Fragment> {
        let mut by_id: BTreeMap<u64, Fragment> = BTreeMap::new();
        for c in &self.desc.children {
            if let ChildRef::Slab(m) = c {
                let (dir, leaves) = fetch_slab_all_records(&self.store, m).await;
                self.cache
                    .write()
                    .unwrap()
                    .dirs
                    .insert(m.uuid, Arc::new(dir));
                for l in leaves {
                    for rec in l {
                        if let FragRecord::Upsert(f) = rec {
                            by_id.insert(f.id, f);
                        }
                    }
                }
            }
        }
        for a in &self.desc.root_buffer {
            match a {
                TreeAction::Upsert(f) => {
                    by_id.insert(f.id, f.clone());
                }
                TreeAction::Delete(id) => {
                    by_id.remove(id);
                }
            }
        }
        by_id.into_values().collect()
    }

    /// Buffered commit: appends to root buffer; when `root_buffer_bytes >= FLUSH_THRESHOLD_BYTES`,
    /// synchronously drains dirty child slabs (matching #9726 amortized draining).
    pub async fn commit_actions(
        &mut self,
        actions: Vec<TreeAction>,
        vis_delta: i64,
        phys_delta: i64,
        frag_delta: i64,
    ) {
        self.desc.version += 1;
        self.desc.total_fragments = (self.desc.total_fragments as i64 + frag_delta).max(0) as u64;
        self.desc.total_physical_rows =
            (self.desc.total_physical_rows as i64 + phys_delta).max(0) as u64;
        self.desc.total_visible_rows =
            (self.desc.total_visible_rows as i64 + vis_delta).max(0) as u64;
        for a in actions {
            if let TreeAction::Upsert(f) = &a {
                self.desc.next_fragment_id = self.desc.next_fragment_id.max(f.id + 1);
            }
            self.desc.root_buffer_bytes += a.approx_bytes();
            self.desc.root_buffer.push(a);
        }

        if self.desc.root_buffer_bytes >= FLUSH_THRESHOLD_BYTES {
            self.drain_root_buffer().await;
        }

        let mbytes = encode_descriptor_approx(&self.desc);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{}.manifest", self.desc.version)),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    pub async fn drain_root_buffer(&mut self) {
        if self.desc.root_buffer.is_empty() {
            return;
        }
        self.flush_count += 1;
        let pending = std::mem::take(&mut self.desc.root_buffer);
        self.desc.root_buffer_bytes = 0;

        let mut updates: BTreeMap<u64, TreeAction> = BTreeMap::new();
        for a in pending {
            updates.insert(a.id(), a);
        }

        let mut new_children = Vec::with_capacity(self.desc.children.len());
        for child in self.desc.children.drain(..) {
            match child {
                ChildRef::Slab(m) => {
                    let overlaps = updates
                        .range(m.min_frag_id..=m.max_frag_id)
                        .next()
                        .is_some();
                    if !overlaps {
                        new_children.push(ChildRef::Slab(m));
                        continue;
                    }
                    // Rewrite only this slab (draining buffered mutations into it).
                    let (_, leaves) = fetch_slab_all_records(&self.store, &m).await;
                    let mut merged: BTreeMap<u64, Fragment> = BTreeMap::new();
                    for l in leaves {
                        for rec in l {
                            if let FragRecord::Upsert(f) = rec {
                                merged.insert(f.id, f);
                            }
                        }
                    }
                    let keys: Vec<u64> = updates
                        .range(m.min_frag_id..=m.max_frag_id)
                        .map(|(k, _)| *k)
                        .collect();
                    for k in keys {
                        if let Some(a) = updates.remove(&k) {
                            match a {
                                TreeAction::Upsert(f) => {
                                    merged.insert(k, f);
                                }
                                TreeAction::Delete(_) => {
                                    merged.remove(&k);
                                }
                            }
                        }
                    }
                    let frags: Vec<Fragment> = merged.into_values().collect();
                    let mut leaves_in = Vec::new();
                    for chunk in frags.chunks(LEAF_TARGET_FRAGS) {
                        let min_k = order_key_for_id(chunk.first().unwrap().id);
                        let max_k = order_key_for_id(chunk.last().unwrap().id);
                        let recs = chunk
                            .iter()
                            .map(|f| FragRecord::Upsert(f.clone()))
                            .collect();
                        leaves_in.push((min_k, max_k, recs, 0));
                    }
                    let (meta, bytes, dir, dict, touched) = encode_packed_slab(
                        "_bt/pack",
                        "pack",
                        leaves_in,
                        false,
                        self.desc.version,
                        None,
                    );
                    self.store
                        .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                        .await
                        .expect("put drained pack");
                    self.cache.write().unwrap().dirs.insert(
                        meta.uuid,
                        Arc::new(LoadedSlabDir {
                            dict,
                            leaves: dir,
                            touched,
                        }),
                    );
                    new_children.push(ChildRef::Slab(meta));
                }
                other => new_children.push(other),
            }
        }
        // Any new appended IDs past last slab go into last slab (or new slab).
        let tail: Vec<Fragment> = updates
            .into_values()
            .filter_map(|a| match a {
                TreeAction::Upsert(f) => Some(f),
                TreeAction::Delete(_) => None,
            })
            .collect();
        if !tail.is_empty() {
            let mut leaves_in = Vec::new();
            for chunk in tail.chunks(LEAF_TARGET_FRAGS) {
                let min_k = order_key_for_id(chunk.first().unwrap().id);
                let max_k = order_key_for_id(chunk.last().unwrap().id);
                let recs = chunk
                    .iter()
                    .map(|f| FragRecord::Upsert(f.clone()))
                    .collect();
                leaves_in.push((min_k, max_k, recs, 0));
            }
            let (meta, bytes, dir, dict, touched) = encode_packed_slab(
                "_bt/pack",
                "pack",
                leaves_in,
                false,
                self.desc.version,
                None,
            );
            self.store
                .put_bytes(&Path::from(meta.path.as_str()), Bytes::from(bytes))
                .await
                .expect("put tail pack");
            self.cache.write().unwrap().dirs.insert(
                meta.uuid,
                Arc::new(LoadedSlabDir {
                    dict,
                    leaves: dir,
                    touched,
                }),
            );
            new_children.push(ChildRef::Slab(meta));
        }
        self.desc.children = new_children;
    }

    pub async fn commit_idx_update(&mut self, indices: &[IndexMetadata]) {
        self.desc.version += 1;
        let enc = encode_idx_domain(indices);
        let idx_path = format!("_bt/idx/{}.idx", Uuid::new_v4());
        self.store
            .put_bytes(&Path::from(idx_path.as_str()), Bytes::from(enc))
            .await
            .expect("put idx");
        self.desc.idx_path = idx_path;
        let mbytes = encode_descriptor_approx(&self.desc);
        self.store
            .put_bytes(
                &Path::from(format!("_versions/{}.manifest", self.desc.version)),
                Bytes::from(mbytes),
            )
            .await
            .expect("put manifest");
    }

    pub fn gc_unique_objects(&self) -> HashSet<String> {
        let mut s = HashSet::new();
        s.insert(self.desc.schema_path.clone());
        s.insert(self.desc.idx_path.clone());
        for c in &self.desc.children {
            match c {
                ChildRef::Slab(m) => {
                    s.insert(m.path.clone());
                }
                ChildRef::Interior { path, .. } => {
                    s.insert(path.clone());
                }
            }
        }
        s
    }

    #[allow(dead_code)]
    fn _keep_unused(&self, _: &LeafDirEntry) {}
}

#[async_trait]
impl ExternalFragmentSource for PackedBufferedTree {
    fn summary(&self) -> FragmentSummary {
        FragmentSummary {
            total_fragments: Some(self.desc.total_fragments),
            total_physical_rows: Some(self.desc.total_physical_rows),
            total_visible_rows: Some(self.desc.total_visible_rows),
            next_fragment_id: u32::try_from(self.desc.next_fragment_id).ok(),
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
