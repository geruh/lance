// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Full-snapshot resolution, streaming fragment batches, and reachable-file collection
//! for [`LsmManifestReader`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use lance_core::{Error, Result};
use uuid::Uuid;

use crate::feature_flags::CoveringContract;
use crate::format::manifest_lsm::LsmSuperblockLocation;
use crate::format::{Fragment, IndexMetadata, Manifest, pb};

use super::super::super::arrow_leaf::materialize_idx_base_batch;
use super::super::super::codec::{
    apply_frag_action_to_state, apply_idx_action_to_state, decode_index_metadata_bytes,
    fragment_physical_rows, fragment_visible_rows, index_sort_key, validate_index_key,
};
use super::super::super::sst::{SstPackRole, read_whole_idx_pack};
use super::super::objects::{
    LSM_READ_CONCURRENCY, LsmReachableFiles, inherit_fragment_base_id, inherit_index_base_id,
    resolve_nested_ref,
};
use super::LsmManifestReader;

impl LsmManifestReader {
    /// Resolve all live fragments in ascending `fragment_id` order.
    pub async fn resolve_all_fragments(&self, manifest: &Manifest) -> Result<Vec<Fragment>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(manifest.fragments.as_ref().clone());
        };
        let loaded = self.load_superblock(manifest).await?;
        let frag_root = loaded
            .superblock
            .fragment_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        // 1. Load L2 base (inline or parallel external packs).
        let mut by_id: BTreeMap<u64, Fragment> = BTreeMap::new();
        if !frag_root.inline_fragments.is_empty() {
            for pb_frag in &frag_root.inline_fragments {
                let mut frag = Fragment::try_from(pb_frag.clone())?;
                inherit_fragment_base_id(&mut frag, loaded.effective_base_id);
                by_id.insert(frag.id, frag);
            }
        } else if !frag_root.l2_packs.is_empty() {
            let mut leaves_by_pack: Vec<Vec<&pb::FragmentLeafPointer>> =
                vec![Vec::new(); frag_root.l2_packs.len()];
            for leaf in &frag_root.l2_leaves {
                leaves_by_pack[leaf.pack_index as usize].push(leaf);
            }
            let mut pack_futs = Vec::with_capacity(frag_root.l2_packs.len());
            for (pack, leaves) in frag_root.l2_packs.iter().zip(leaves_by_pack.iter()) {
                pack_futs.push(self.read_all_frag_base_pack(
                    manifest,
                    loaded.effective_base_id,
                    pack,
                    leaves,
                ));
            }
            let pack_results: Vec<Vec<Fragment>> = stream::iter(pack_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            for frags in pack_results {
                for frag in frags {
                    by_id.insert(frag.id, frag);
                }
            }
        }

        // 2. Load L1 runs + L0 tail in chronological order.
        enum DeltaSource<'a> {
            Inline(&'a [pb::FragmentDeltaAction]),
            Pack {
                parent_base_id: Option<u32>,
                pack: &'a pb::FragmentDeltaPackRef,
                require_filter: bool,
            },
        }
        let mut sources = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                sources.push(DeltaSource::Pack {
                    parent_base_id: loaded.effective_base_id,
                    pack: part,
                    require_filter: false,
                });
            }
        }
        for entry in &lsm.fragment_l0_tail {
            match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    sources.push(DeltaSource::Inline(&delta.actions));
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                    sources.push(DeltaSource::Pack {
                        parent_base_id: None,
                        pack,
                        require_filter: true,
                    });
                }
                None => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "FragmentL0Entry missing payload",
                    ));
                }
            }
        }
        let mut delta_futs = Vec::with_capacity(sources.len());
        for src in sources {
            delta_futs.push(async move {
                match src {
                    DeltaSource::Inline(acts) => Ok(acts.to_vec()),
                    DeltaSource::Pack {
                        parent_base_id,
                        pack,
                        require_filter,
                    } => {
                        self.read_all_frag_delta_sst(manifest, parent_base_id, pack, require_filter)
                            .await
                    }
                }
            });
        }
        let delta_batches: Vec<Vec<pb::FragmentDeltaAction>> = stream::iter(delta_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;

        for batch in delta_batches {
            for act in batch {
                let fid = act.fragment_id;
                let prev = by_id.remove(&fid);
                if let Some(next) = apply_frag_action_to_state(prev, act)? {
                    by_id.insert(fid, next);
                }
            }
        }

        let resolved: Vec<Fragment> = by_id.into_values().collect();
        if resolved.len() as u64 != lsm.total_fragments {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Resolved {} fragments != ManifestLsmMetadata.total_fragments ({})",
                    resolved.len(),
                    lsm.total_fragments
                ),
            ));
        }
        let mut total_rows = 0u64;
        let mut visible_rows = 0u64;
        for frag in &resolved {
            total_rows = total_rows
                .checked_add(fragment_physical_rows(frag)?)
                .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "total_rows overflow"))?;
            visible_rows = visible_rows
                .checked_add(fragment_visible_rows(frag)?)
                .ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "visible_rows overflow")
                })?;
        }
        if total_rows != lsm.total_rows || visible_rows != lsm.visible_rows {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Resolved row counts (total={total_rows}, visible={visible_rows}) != ManifestLsmMetadata (total={}, visible={})",
                    lsm.total_rows, lsm.visible_rows
                ),
            ));
        }
        Ok(resolved)
    }

    /// Stream live fragments in ascending `fragment_id` order, yielding one pack-sized batch
    /// at a time so plain table scans run in O(1 pack) peak metadata memory.
    pub async fn stream_fragment_batches(
        &self,
        manifest: Arc<Manifest>,
    ) -> Result<BoxStream<'static, Result<Vec<Fragment>>>> {
        let Some(lsm) = manifest.manifest_lsm.clone() else {
            let frags = manifest.fragments.to_vec();
            let s = if frags.is_empty() {
                stream::empty().boxed()
            } else {
                stream::once(async move { Ok(frags) }).boxed()
            };
            return Ok(s);
        };
        let loaded = self.load_superblock(&manifest).await?;
        let frag_root = loaded.superblock.fragment_root.clone().unwrap_or_default();
        let reader = self.clone();

        if !frag_root.inline_fragments.is_empty() || frag_root.l2_packs.is_empty() {
            return Ok(stream::once(async move {
                let ordered = reader.resolve_all_fragments(&manifest).await?;
                Ok(ordered)
            })
            .filter(|res| futures::future::ready(!matches!(res, Ok(v) if v.is_empty())))
            .boxed());
        }

        // If there are no L1/L0 deltas, stream each L2 pack directly in 1 GET per pack.
        if frag_root.l1_runs.is_empty() && lsm.fragment_l0_tail.is_empty() {
            let num_packs = frag_root.l2_packs.len();
            let sb_base_id = loaded.effective_base_id;
            let expected_total = lsm.total_fragments;
            let s = stream::try_unfold(
                (0usize, 0u64, reader, manifest, frag_root),
                move |(pack_idx, yielded, reader, manifest, frag_root)| async move {
                    if pack_idx >= num_packs {
                        if yielded != expected_total {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!(
                                    "Streamed {yielded} fragments != total_fragments ({expected_total})"
                                ),
                            ));
                        }
                        return Ok(None);
                    }
                    let pack = &frag_root.l2_packs[pack_idx];
                    let pack_leaves: Vec<&pb::FragmentLeafPointer> = frag_root
                        .l2_leaves
                        .iter()
                        .filter(|l| l.pack_index as usize == pack_idx)
                        .collect();
                    let batch = reader
                        .read_all_frag_base_pack(&manifest, sb_base_id, pack, &pack_leaves)
                        .await?;
                    let next_yielded = yielded + batch.len() as u64;
                    Ok(Some((
                        batch,
                        (pack_idx + 1, next_yielded, reader, manifest, frag_root),
                    )))
                },
            );
            return Ok(s.boxed());
        }

        // Dirty snapshot (with L1/L0 deltas): resolve once and chunk by pack size.
        Ok(stream::once(async move {
            let ordered = reader.resolve_all_fragments(&manifest).await?;
            Ok(ordered)
        })
        .filter(|res| futures::future::ready(!matches!(res, Ok(v) if v.is_empty())))
        .boxed())
    }

    /// Resolve all live [`IndexMetadata`] entries across inline base, L2 packs, L1 runs, and L0 tail.
    pub async fn resolve_all_indices(&self, manifest: &Manifest) -> Result<Vec<IndexMetadata>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(Vec::new());
        };
        let contract = CoveringContract::of(manifest);
        let loaded = self.load_superblock(manifest).await?;
        let idx_root = loaded
            .superblock
            .index_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let mut by_key: BTreeMap<Vec<u8>, IndexMetadata> = BTreeMap::new();

        // Fetch L2 base packs, L1 delta packs, and L0 spilled packs concurrently, then apply
        // in chronological order.
        let l2_fut = async {
            if !idx_root.inline_index_metadata.is_empty() || idx_root.l2_packs.is_empty() {
                return Ok::<_, Error>(Vec::new());
            }
            let mut futs = Vec::with_capacity(idx_root.l2_packs.len());
            for pack in &idx_root.l2_packs {
                futs.push(async move {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Index L2 pack missing object")
                    })?;
                    let (resolved, store, path) =
                        self.resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)?;
                    let rows = read_whole_idx_pack(
                        &store,
                        &path,
                        pack,
                        SstPackRole::IndexBase,
                        self.read_caches(),
                        materialize_idx_base_batch,
                    )
                    .await?;
                    Ok::<_, Error>((resolved.effective_base_id, rows))
                });
            }
            stream::iter(futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect::<Vec<_>>()
                .await
        };

        let mut l1_futs = Vec::new();
        for run in &idx_root.l1_runs {
            for part in &run.partitions {
                l1_futs.push(self.read_all_idx_delta_sst(manifest, loaded.effective_base_id, part));
            }
        }
        let l1_fut = stream::iter(l1_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>();

        let mut l0_futs = Vec::new();
        for (idx, entry) in lsm.index_l0_tail.iter().enumerate() {
            if let Some(pb::index_l0_entry::Payload::SpilledPack(pack)) = &entry.payload {
                l0_futs.push(async move {
                    let acts = self.read_all_idx_delta_sst(manifest, None, pack).await?;
                    Ok::<_, Error>((idx, acts))
                });
            }
        }
        let l0_fut = stream::iter(l0_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>();

        let (l2_batches, l1_batches, l0_spilled_batches) =
            tokio::try_join!(l2_fut, l1_fut, l0_fut)?;

        // 1. L2 base (inline or external packs).
        if !idx_root.inline_index_metadata.is_empty() {
            for proto in &idx_root.inline_index_metadata {
                let mut meta = IndexMetadata::from_manifest_proto(proto.clone(), contract)?;
                inherit_index_base_id(&mut meta, loaded.effective_base_id);
                let key = index_sort_key(&meta.name, &meta.uuid);
                by_key.insert(key, meta);
            }
        } else {
            for (eff_base, rows) in l2_batches {
                for (key, pb_bytes) in rows {
                    let (expected_name, expected_uuid) =
                        validate_index_key(&key, "index_base.index_key")?;
                    let mut meta = decode_index_metadata_bytes(&pb_bytes, contract)?;
                    if meta.name != expected_name || *meta.uuid.as_bytes() != expected_uuid {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            "index_base index_metadata_pb disagrees with index_key",
                        ));
                    }
                    inherit_index_base_id(&mut meta, eff_base);
                    by_key.insert(key, meta);
                }
            }
        }

        // 2. L1 runs + L0 tail in chronological order.
        for acts in l1_batches {
            for (eff_base, act) in acts {
                let key = act.index_key.clone();
                let prev = by_key.remove(&key);
                if let Some(mut next) = apply_idx_action_to_state(prev, act, contract)? {
                    inherit_index_base_id(&mut next, eff_base);
                    by_key.insert(key, next);
                }
            }
        }
        let mut l0_spilled_by_idx: HashMap<usize, Vec<(Option<u32>, pb::IndexDeltaAction)>> =
            l0_spilled_batches.into_iter().collect();
        for (idx, entry) in lsm.index_l0_tail.iter().enumerate() {
            match &entry.payload {
                Some(pb::index_l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.actions {
                        let key = act.index_key.clone();
                        let prev = by_key.remove(&key);
                        if let Some(next) = apply_idx_action_to_state(prev, act.clone(), contract)?
                        {
                            by_key.insert(key, next);
                        }
                    }
                }
                Some(pb::index_l0_entry::Payload::SpilledPack(_)) => {
                    if let Some(acts) = l0_spilled_by_idx.remove(&idx) {
                        for (eff_base, act) in acts {
                            let key = act.index_key.clone();
                            let prev = by_key.remove(&key);
                            if let Some(mut next) = apply_idx_action_to_state(prev, act, contract)?
                            {
                                inherit_index_base_id(&mut next, eff_base);
                                by_key.insert(key, next);
                            }
                        }
                    }
                }
                None => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "IndexL0Entry missing payload",
                    ));
                }
            }
        }

        // Verify global UUID uniqueness across all live index segments per spec.
        let mut seen_uuids: HashSet<Uuid> = HashSet::with_capacity(by_key.len());
        let mut out = Vec::with_capacity(by_key.len());
        for meta in by_key.into_values() {
            if !seen_uuids.insert(meta.uuid) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Duplicate live IndexMetadata UUID {}", meta.uuid),
                ));
            }
            out.push(meta);
        }
        Ok(out)
    }

    /// Collect all reachable `_meta/` objects (`sb`, `sst`), live fragments, and live indices
    /// for garbage collection.
    pub async fn collect_reachable_files(&self, manifest: &Manifest) -> Result<LsmReachableFiles> {
        let mut reachable = LsmReachableFiles::default();
        let Some(lsm) = &manifest.manifest_lsm else {
            reachable.fragments = manifest.fragments.as_ref().clone();
            return Ok(reachable);
        };

        let mut record_obj =
            |parent_base_id: Option<u32>, obj: &pb::RelativeObjectRef| -> Result<()> {
                let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
                reachable
                    .meta_objects
                    .insert((resolved.effective_base_id, resolved.relative_path));
                Ok(())
            };

        if let LsmSuperblockLocation::External(sb_ref) = &lsm.superblock {
            record_obj(None, sb_ref)?;
        }
        let loaded = self.load_superblock(manifest).await?;
        let sb_base = loaded.effective_base_id;

        if let Some(frag_root) = &loaded.superblock.fragment_root {
            for pack in &frag_root.l2_packs {
                if let Some(obj) = &pack.object {
                    record_obj(sb_base, obj)?;
                }
            }
            for run in &frag_root.l1_runs {
                for part in &run.partitions {
                    if let Some(obj) = &part.object {
                        record_obj(sb_base, obj)?;
                    }
                }
            }
        }
        if let Some(idx_root) = &loaded.superblock.index_root {
            for pack in &idx_root.l2_packs {
                if let Some(obj) = &pack.object {
                    record_obj(sb_base, obj)?;
                }
            }
            for run in &idx_root.l1_runs {
                for part in &run.partitions {
                    if let Some(obj) = &part.object {
                        record_obj(sb_base, obj)?;
                    }
                }
            }
        }
        for entry in &lsm.fragment_l0_tail {
            if let Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) = &entry.payload
                && let Some(obj) = &pack.object
            {
                record_obj(None, obj)?;
            }
        }
        for entry in &lsm.index_l0_tail {
            if let Some(pb::index_l0_entry::Payload::SpilledPack(pack)) = &entry.payload
                && let Some(obj) = &pack.object
            {
                record_obj(None, obj)?;
            }
        }

        let (fragments, indices) = tokio::try_join!(
            self.resolve_all_fragments(manifest),
            self.resolve_all_indices(manifest),
        )?;
        reachable.fragments = fragments;
        reachable.indices = indices;
        Ok(reachable)
    }
}
