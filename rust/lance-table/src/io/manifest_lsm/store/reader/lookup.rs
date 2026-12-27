// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Scoped point/batch fragment lookups, `RowIdBounds` candidate routing,
//! visible-row offset lookups, and prefix-pruned index lookups for
//! [`LsmManifestReader`].

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::{Error, Result};

use crate::feature_flags::CoveringContract;
use crate::format::manifest_lsm::stamp_action_base_id;
use crate::format::{Fragment, IndexMetadata, Manifest, RowIdMeta, pb};
use crate::rowids::{parse_single_inline_range, read_row_ids};

use super::super::super::arrow_leaf::{
    LeafSchemaKind, lookup_frag_base_batch_by_offset, lookup_frag_delta_batch_by_id,
    materialize_frag_base_batch, materialize_frag_delta_batch, materialize_idx_base_batch,
    materialize_idx_delta_batch,
};
use super::super::super::codec::{
    RowIdBounds, apply_frag_action_to_state, apply_idx_action_to_state,
    decode_index_metadata_bytes, fragment_visible_rows, index_name_key_prefix, index_sort_key,
};
use super::super::super::sst::{
    SstCache, SstPackRole, fetch_frag_base_leaf_cached, fetch_frag_base_leaves_in_pack,
    fetch_frag_delta_meta_cached, fetch_idx_meta_cached, fetch_leaf_batch_cached,
    lookup_frag_base_pack_ids,
};
use super::super::objects::{
    LSM_READ_CONCURRENCY, LoadedSuperblock, inherit_fragment_base_id, inherit_index_base_id,
};
use super::LsmManifestReader;

impl LsmManifestReader {
    /// Check which of `ids` are present in the supplied L2 packs/leaves.
    /// IDs outside all leaf ranges are rejected without any object-store I/O.
    pub(crate) async fn l2_contains_fragment_ids(
        &self,
        manifest: &Manifest,
        effective_base_id: Option<u32>,
        l2_packs: &[pb::FragmentBasePackRef],
        l2_leaves: &[pb::FragmentLeafPointer],
        ids: &[u64],
    ) -> Result<HashSet<u64>> {
        if ids.is_empty() || l2_packs.is_empty() || l2_leaves.is_empty() {
            return Ok(HashSet::new());
        }
        let mut unique: Vec<u64> = ids.to_vec();
        unique.sort_unstable();
        unique.dedup();

        let mut by_pack: BTreeMap<usize, BTreeMap<usize, Vec<u64>>> = BTreeMap::new();
        let mut leaves_count_per_pack: Vec<usize> = vec![0; l2_packs.len()];
        for leaf in l2_leaves {
            leaves_count_per_pack[leaf.pack_index as usize] += 1;
        }
        for &id in &unique {
            let leaf_idx = l2_leaves.partition_point(|l| l.max_fragment_id < id);
            if let Some(leaf) = l2_leaves.get(leaf_idx)
                && id >= leaf.min_fragment_id
                && id <= leaf.max_fragment_id
            {
                by_pack
                    .entry(leaf.pack_index as usize)
                    .or_default()
                    .entry(leaf_idx)
                    .or_default()
                    .push(id);
            }
        }
        if by_pack.is_empty() {
            return Ok(HashSet::new());
        }

        let mut pack_futs = Vec::with_capacity(by_pack.len());
        for (pack_idx, leaf_map) in by_pack {
            let pack = &l2_packs[pack_idx];
            let expected_leaf_count = leaves_count_per_pack[pack_idx];
            pack_futs.push(async move {
                let obj = pack.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
                })?;
                let (_resolved, store, path) =
                    self.resolve_meta_store_and_path(manifest, effective_base_id, obj)?;
                let reqs: Vec<(&pb::FragmentLeafPointer, Vec<u64>)> = leaf_map
                    .into_iter()
                    .map(|(li, qids)| (&l2_leaves[li], qids))
                    .collect();
                lookup_frag_base_pack_ids(
                    &store,
                    &path,
                    pack,
                    expected_leaf_count,
                    &reqs,
                    self.read_caches(),
                )
                .await
            });
        }
        let results: Vec<Vec<(u64, Option<Fragment>)>> = stream::iter(pack_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;
        let mut present = HashSet::new();
        for found in results {
            for (id, maybe_frag) in found {
                if maybe_frag.is_some() {
                    present.insert(id);
                }
            }
        }
        Ok(present)
    }

    /// Resolve a single fragment by `fragment_id` using O(log N) L2 leaf binary search and
    /// filter-pruned L1/L0 delta reads.
    pub async fn lookup_fragment(
        &self,
        manifest: &Manifest,
        fragment_id: u64,
    ) -> Result<Option<Fragment>> {
        let mut results = self.lookup_fragments(manifest, &[fragment_id]).await?;
        Ok(results.pop().and_then(|(_, f)| f))
    }

    /// Batched point lookup for `ids`, preserving input order and duplicates.
    pub async fn lookup_fragments(
        &self,
        manifest: &Manifest,
        ids: &[u64],
    ) -> Result<Vec<(u64, Option<Fragment>)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(ids
                .iter()
                .map(|&id| (id, manifest.find_present_fragment(id).cloned()))
                .collect());
        };

        let mut unique: Vec<u64> = ids.to_vec();
        unique.sort_unstable();
        unique.dedup();
        let loaded = self.load_superblock(manifest).await?;
        let frag_root = loaded
            .superblock
            .fragment_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        // 1. Fetch L2 base packs, matching L1 partitions, and matching L0 spilled packs
        //    in parallel (1 wave across tiers), then apply in exact chronological order.
        let mut state: HashMap<u64, Fragment> = HashMap::new();
        let l2_fut = async {
            if !frag_root.inline_fragments.is_empty() {
                let mut inline_hits = Vec::new();
                for &id in &unique {
                    if let Ok(idx) = frag_root
                        .inline_fragments
                        .binary_search_by_key(&id, |f| f.id)
                    {
                        let mut frag = Fragment::try_from(frag_root.inline_fragments[idx].clone())?;
                        inherit_fragment_base_id(&mut frag, loaded.effective_base_id);
                        inline_hits.push((id, frag));
                    }
                }
                return Ok::<_, Error>(inline_hits);
            }
            if frag_root.l2_packs.is_empty() {
                return Ok(Vec::new());
            }
            let mut by_pack: BTreeMap<usize, BTreeMap<usize, Vec<u64>>> = BTreeMap::new();
            let mut leaves_count_per_pack: Vec<usize> = vec![0; frag_root.l2_packs.len()];
            for leaf in &frag_root.l2_leaves {
                leaves_count_per_pack[leaf.pack_index as usize] += 1;
            }
            for &id in &unique {
                let leaf_idx = frag_root
                    .l2_leaves
                    .partition_point(|l| l.max_fragment_id < id);
                if let Some(leaf) = frag_root.l2_leaves.get(leaf_idx)
                    && id >= leaf.min_fragment_id
                    && id <= leaf.max_fragment_id
                {
                    by_pack
                        .entry(leaf.pack_index as usize)
                        .or_default()
                        .entry(leaf_idx)
                        .or_default()
                        .push(id);
                }
            }

            let mut pack_futs = Vec::with_capacity(by_pack.len());
            for (pack_idx, leaf_map) in by_pack {
                let pack = &frag_root.l2_packs[pack_idx];
                let expected_leaf_count = leaves_count_per_pack[pack_idx];
                let l2_leaves = &frag_root.l2_leaves;
                pack_futs.push(async move {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
                    })?;
                    let (resolved, store, path) =
                        self.resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)?;
                    let reqs: Vec<(&pb::FragmentLeafPointer, Vec<u64>)> = leaf_map
                        .into_iter()
                        .map(|(li, qids)| (&l2_leaves[li], qids))
                        .collect();
                    let found = lookup_frag_base_pack_ids(
                        &store,
                        &path,
                        pack,
                        expected_leaf_count,
                        &reqs,
                        self.read_caches(),
                    )
                    .await?;
                    Ok::<_, Error>((resolved.effective_base_id, found))
                });
            }
            type PackFragmentHits = (Option<u32>, Vec<(u64, Option<Fragment>)>);
            let results: Vec<PackFragmentHits> = stream::iter(pack_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            let mut out = Vec::new();
            for (eff_base, found) in results {
                for (id, maybe_frag) in found {
                    if let Some(mut frag) = maybe_frag {
                        inherit_fragment_base_id(&mut frag, eff_base);
                        out.push((id, frag));
                    }
                }
            }
            Ok(out)
        };

        let mut l1_futs = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                let matching = ids_in_range(&unique, part.min_fragment_id, part.max_fragment_id);
                if !matching.is_empty() {
                    l1_futs.push(self.lookup_frag_delta_pack_ids(
                        manifest,
                        loaded.effective_base_id,
                        part,
                        false,
                        matching,
                    ));
                }
            }
        }
        let l1_fut = stream::iter(l1_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>();

        let mut l0_futs = Vec::new();
        for (idx, entry) in lsm.fragment_l0_tail.iter().enumerate() {
            if let Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) = &entry.payload {
                let matching = ids_in_range(&unique, pack.min_fragment_id, pack.max_fragment_id);
                if !matching.is_empty() {
                    l0_futs.push(async move {
                        let actions = self
                            .lookup_frag_delta_pack_ids(manifest, None, pack, true, matching)
                            .await?;
                        Ok::<_, Error>((idx, actions))
                    });
                }
            }
        }
        let l0_fut = stream::iter(l0_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>();

        let (l2_hits, l1_results, l0_spilled_results) = tokio::try_join!(l2_fut, l1_fut, l0_fut)?;
        for (id, frag) in l2_hits {
            state.insert(id, frag);
        }

        // 2. Apply L1 and L0 actions in exact chronological order.
        for actions in l1_results {
            for act in actions {
                let fid = act.fragment_id;
                let prev = state.remove(&fid);
                if let Some(next) = apply_frag_action_to_state(prev, act)? {
                    state.insert(fid, next);
                }
            }
        }

        let mut l0_spilled_by_idx: HashMap<usize, Vec<pb::FragmentDeltaAction>> =
            l0_spilled_results.into_iter().collect();
        for (idx, entry) in lsm.fragment_l0_tail.iter().enumerate() {
            match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.actions {
                        if unique.binary_search(&act.fragment_id).is_ok() {
                            let fid = act.fragment_id;
                            let prev = state.remove(&fid);
                            if let Some(next) = apply_frag_action_to_state(prev, act.clone())? {
                                state.insert(fid, next);
                            }
                        }
                    }
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(_)) => {
                    if let Some(actions) = l0_spilled_by_idx.remove(&idx) {
                        for act in actions {
                            let fid = act.fragment_id;
                            let prev = state.remove(&fid);
                            if let Some(next) = apply_frag_action_to_state(prev, act)? {
                                state.insert(fid, next);
                            }
                        }
                    }
                }
                None => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "FragmentL0Entry missing payload",
                    ));
                }
            }
        }

        Ok(ids
            .iter()
            .map(|&id| (id, state.get(&id).cloned()))
            .collect())
    }

    async fn lookup_frag_delta_pack_ids(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentDeltaPackRef,
        require_filter: bool,
        sorted_ids: &[u64],
    ) -> Result<Vec<pb::FragmentDeltaAction>> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentDeltaPackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let meta = fetch_frag_delta_meta_cached(
            &store,
            &path,
            pack,
            require_filter,
            Some(manifest.next_row_id),
            self.read_caches(),
        )
        .await?;

        // Prune via Roaring filter when present.
        let candidate_ids: Vec<u64> = if let Some(filter) = &meta.frag_filter {
            sorted_ids
                .iter()
                .copied()
                .filter(|&id| u32::try_from(id).ok().is_some_and(|u| filter.contains(u)))
                .collect()
        } else {
            sorted_ids.to_vec()
        };
        if candidate_ids.is_empty() {
            return Ok(Vec::new());
        }

        // Group candidate IDs by leaf entry and fetch all matching leaves in parallel.
        let mut by_leaf: BTreeMap<usize, Vec<u64>> = BTreeMap::new();
        for id in candidate_ids {
            let li = meta.entries.partition_point(|e| e.max_fragment_id < id);
            if let Some(entry) = meta.entries.get(li)
                && id >= entry.min_fragment_id
                && id <= entry.max_fragment_id
            {
                by_leaf.entry(li).or_default().push(id);
            }
        }

        let store_ref = &store;
        let path_ref = &path;
        let entries_ref = &meta.entries;
        let caches = self.read_caches();
        let file_size = Some(resolved.file_size_bytes);
        let leaf_batches: Vec<(Vec<u64>, Arc<arrow_array::RecordBatch>)> =
            futures::future::try_join_all(by_leaf.into_iter().map(|(li, qids)| async move {
                let entry = &entries_ref[li];
                let batch = fetch_leaf_batch_cached(
                    store_ref,
                    path_ref,
                    entry.offset,
                    entry.length,
                    file_size,
                    LeafSchemaKind::FragmentDelta,
                    caches,
                )
                .await?;
                Ok::<_, Error>((qids, batch))
            }))
            .await?;

        let mut out = Vec::new();
        for (qids, batch) in leaf_batches {
            for id in qids {
                if let Some(mut act) = lookup_frag_delta_batch_by_id(
                    &batch,
                    id,
                    &meta.layout_dict,
                    meta.has_dictionary,
                )? {
                    stamp_action_base_id(&mut act, resolved.effective_base_id);
                    out.push(act);
                }
            }
        }
        Ok(out)
    }

    /// Resolve candidate live fragments for a set of stable row IDs following the spec's
    /// `"Stable row ID bounds"` algorithm:
    /// 1. Collect candidate `fragment_id`s from L2 base (inline or external), L1 packs, and
    ///    L0 entries, skipping ONLY what `RowIdBounds` allows (never stopping at first match).
    /// 2. Resolve EVERY candidate through all layers to its current `DataFragment`.
    /// 3. Drop candidates that were removed or no longer contain any requested row ID,
    ///    returning all surviving live candidates so callers check deletion vectors across
    ///    all copies (handling updated rows whose old copy is soft-deleted).
    pub async fn lookup_candidate_fragments_for_row_ids(
        &self,
        manifest: &Manifest,
        unique_ids: &[u64],
    ) -> Result<Vec<Fragment>> {
        if unique_ids.is_empty() {
            return Ok(Vec::new());
        }
        let sorted_ids: Cow<'_, [u64]> = if unique_ids.windows(2).any(|w| w[0] >= w[1]) {
            let mut v = unique_ids.to_vec();
            v.sort_unstable();
            v.dedup();
            Cow::Owned(v)
        } else {
            Cow::Borrowed(unique_ids)
        };
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(manifest
                .fragments
                .iter()
                .filter(|f| fragment_may_contain_any_row_id(f, &sorted_ids))
                .cloned()
                .collect());
        };

        let loaded = self.load_superblock(manifest).await?;
        let frag_root = loaded
            .superblock
            .fragment_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let has_deltas = !frag_root.l1_runs.is_empty() || !lsm.fragment_l0_tail.is_empty();
        // When deltas are present and no snapshot cache is attached, attach an operation-local
        // cache so Pass 2 (`lookup_fragments`) reuses every superblock/dict/footer/leaf fetched
        // in Pass 1 with zero duplicate storage GETs.
        let op_reader: Cow<'_, Self> = if has_deltas && self.snapshot_cache.is_none() {
            Cow::Owned(
                self.with_op_local_cache(Arc::new(SstCache::with_capacity(16 * 1024 * 1024))),
            )
        } else {
            Cow::Borrowed(self)
        };
        let r = op_reader.as_ref();

        // Step 1: Collect candidate fragment IDs across L2 base, L1 runs, and L0 spilled packs
        // concurrently (1 wave across tiers).
        let mut candidate_fids: BTreeSet<u64> = BTreeSet::new();
        let mut l2_candidates: BTreeMap<u64, Fragment> = BTreeMap::new();

        let l2_fut = async {
            if !frag_root.inline_fragments.is_empty() {
                let mut hits = Vec::new();
                for pb_frag in &frag_root.inline_fragments {
                    if pb_fragment_may_contain_any_row_id(pb_frag, &sorted_ids) {
                        let mut frag = Fragment::try_from(pb_frag.clone())?;
                        inherit_fragment_base_id(&mut frag, loaded.effective_base_id);
                        hits.push(frag);
                    }
                }
                return Ok::<_, Error>(hits);
            }
            if frag_root.l2_packs.is_empty() {
                return Ok(Vec::new());
            }
            let mut leaves_count_per_pack: Vec<usize> = vec![0; frag_root.l2_packs.len()];
            for leaf in &frag_root.l2_leaves {
                leaves_count_per_pack[leaf.pack_index as usize] += 1;
            }
            let mut matching_by_pack: BTreeMap<usize, Vec<&pb::FragmentLeafPointer>> =
                BTreeMap::new();
            for leaf in &frag_root.l2_leaves {
                let bounds = RowIdBounds::from_pb(
                    leaf.row_id_bounds,
                    Some(manifest.next_row_id),
                    "FragmentLeafPointer.row_id_bounds",
                )?;
                if bounds.overlaps_sorted_ids(&sorted_ids) {
                    matching_by_pack
                        .entry(leaf.pack_index as usize)
                        .or_default()
                        .push(leaf);
                }
            }

            let mut futs = Vec::with_capacity(matching_by_pack.len());
            for (pack_idx, leaves) in matching_by_pack {
                let pack = &frag_root.l2_packs[pack_idx];
                let expected_leaf_count = leaves_count_per_pack[pack_idx];
                let sorted_ids = sorted_ids.as_ref();
                futs.push(async move {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
                    })?;
                    let (resolved, store, path) =
                        r.resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)?;
                    let (dict, batches) = fetch_frag_base_leaves_in_pack(
                        &store,
                        &path,
                        pack,
                        expected_leaf_count,
                        &leaves,
                        r.read_caches(),
                    )
                    .await?;
                    let mut hits = Vec::new();
                    for batch in batches {
                        for mut f in materialize_frag_base_batch(&batch, &dict)? {
                            if fragment_may_contain_any_row_id(&f, sorted_ids) {
                                inherit_fragment_base_id(&mut f, resolved.effective_base_id);
                                hits.push(f);
                            }
                        }
                    }
                    Ok::<_, Error>(hits)
                });
            }
            let batches: Vec<Vec<Fragment>> = stream::iter(futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            Ok(batches.into_iter().flatten().collect())
        };

        let sorted_slice = sorted_ids.as_ref();
        let mut l1_futs = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                let pack_bounds = RowIdBounds::from_pb(
                    part.row_id_bounds,
                    Some(manifest.next_row_id),
                    "FragmentDeltaPackRef.row_id_bounds",
                )?;
                if pack_bounds.overlaps_sorted_ids(&sorted_ids) {
                    l1_futs.push(r.collect_row_id_candidates_from_delta_pack(
                        manifest,
                        loaded.effective_base_id,
                        part,
                        false,
                        sorted_slice,
                    ));
                }
            }
        }
        let l1_fut = stream::iter(l1_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>();

        let mut l0_futs = Vec::new();
        for entry in &lsm.fragment_l0_tail {
            match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.actions {
                        if let Some(pb::fragment_delta_action::Action::UpsertFragment(pb_frag)) =
                            &act.action
                            && pb_fragment_may_contain_any_row_id(pb_frag, &sorted_ids)
                        {
                            candidate_fids.insert(act.fragment_id);
                        }
                    }
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                    let pack_bounds = RowIdBounds::from_pb(
                        pack.row_id_bounds,
                        Some(manifest.next_row_id),
                        "FragmentDeltaPackRef.row_id_bounds",
                    )?;
                    if pack_bounds.overlaps_sorted_ids(&sorted_ids) {
                        l0_futs.push(r.collect_row_id_candidates_from_delta_pack(
                            manifest,
                            None,
                            pack,
                            true,
                            sorted_slice,
                        ));
                    }
                }
                None => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "FragmentL0Entry missing payload",
                    ));
                }
            }
        }
        let l0_fut = stream::iter(l0_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>();

        let (l2_hits, l1_hits, l0_hits) = tokio::try_join!(l2_fut, l1_fut, l0_fut)?;
        for f in l2_hits {
            candidate_fids.insert(f.id);
            if !has_deltas {
                l2_candidates.insert(f.id, f);
            }
        }

        // Fast path when L1 runs and L0 tail are both empty: return materialized L2 hits directly
        // with zero second lookup pass (1 pack GET / 1 leaf lookup even with cache disabled).
        if !has_deltas {
            return Ok(l2_candidates.into_values().collect());
        }

        for hits in l1_hits.into_iter().chain(l0_hits) {
            candidate_fids.extend(hits);
        }

        if candidate_fids.is_empty() {
            return Ok(Vec::new());
        }

        // Step 2 & 3: Resolve EVERY candidate through all layers to its current DataFragment,
        // dropping removed fragments or fragments that no longer contain any requested row ID.
        let ids_vec: Vec<u64> = candidate_fids.into_iter().collect();
        let resolved = r.lookup_fragments(manifest, &ids_vec).await?;
        let mut surviving = Vec::with_capacity(resolved.len());
        for (_, maybe_frag) in resolved {
            if let Some(frag) = maybe_frag
                && fragment_may_contain_any_row_id(&frag, &sorted_ids)
            {
                surviving.push(frag);
            }
        }
        Ok(surviving)
    }

    async fn collect_row_id_candidates_from_delta_pack(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::FragmentDeltaPackRef,
        require_filter: bool,
        sorted_ids: &[u64],
    ) -> Result<Vec<u64>> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "FragmentDeltaPackRef missing object")
        })?;
        let (resolved, store, path) =
            self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
        let meta = fetch_frag_delta_meta_cached(
            &store,
            &path,
            pack,
            require_filter,
            Some(manifest.next_row_id),
            self.read_caches(),
        )
        .await?;

        let mut matching_entries = Vec::new();
        for entry in &meta.entries {
            let leaf_bounds = RowIdBounds::from_pb(
                entry.row_id_bounds,
                Some(manifest.next_row_id),
                "FragmentDeltaLeafEntry.row_id_bounds",
            )?;
            if leaf_bounds.overlaps_sorted_ids(sorted_ids) {
                matching_entries.push(entry);
            }
        }
        let store_ref = &store;
        let path_ref = &path;
        let caches = self.read_caches();
        let file_size = Some(resolved.file_size_bytes);
        let batches =
            futures::future::try_join_all(matching_entries.into_iter().map(|entry| async move {
                fetch_leaf_batch_cached(
                    store_ref,
                    path_ref,
                    entry.offset,
                    entry.length,
                    file_size,
                    LeafSchemaKind::FragmentDelta,
                    caches,
                )
                .await
            }))
            .await?;
        let mut hits = Vec::new();
        for batch in batches {
            let actions =
                materialize_frag_delta_batch(&batch, &meta.layout_dict, meta.has_dictionary)?;
            for act in actions {
                if let Some(pb::fragment_delta_action::Action::UpsertFragment(pb_frag)) =
                    &act.action
                    && pb_fragment_may_contain_any_row_id(pb_frag, sorted_ids)
                {
                    hits.push(act.fragment_id);
                }
            }
        }
        Ok(hits)
    }

    /// Resolve a single logical visible-row offset to `(Fragment, local_visible_offset)`.
    pub async fn lookup_fragment_by_row_offset(
        &self,
        manifest: &Manifest,
        target_offset: u64,
    ) -> Result<Option<(Fragment, u64)>> {
        let mut results = self
            .lookup_fragments_by_row_offsets(manifest, &[target_offset])
            .await?;
        Ok(results.pop().flatten())
    }

    /// Resolve a batch of logical visible-row offsets into `(Fragment, local_visible_offset)`.
    pub async fn lookup_fragments_by_row_offsets(
        &self,
        manifest: &Manifest,
        target_offsets: &[u64],
    ) -> Result<Vec<Option<(Fragment, u64)>>> {
        if target_offsets.is_empty() {
            return Ok(Vec::new());
        }
        let mut results: Vec<Option<(Fragment, u64)>> = vec![None; target_offsets.len()];

        let Some(lsm) = &manifest.manifest_lsm else {
            let mut indexed: Vec<(usize, u64)> =
                target_offsets.iter().copied().enumerate().collect();
            indexed.sort_unstable_by_key(|&(_, off)| off);
            let mut cursor = 0u64;
            let mut q = 0usize;
            for frag in manifest.fragments.iter() {
                let vis = fragment_visible_rows(frag)?;
                let next = cursor + vis;
                while q < indexed.len() && indexed[q].1 < next {
                    results[indexed[q].0] = Some((frag.clone(), indexed[q].1 - cursor));
                    q += 1;
                }
                cursor = next;
                if q >= indexed.len() {
                    break;
                }
            }
            return Ok(results);
        };

        // Filter out-of-range offsets immediately using ManifestLsmMetadata.visible_rows (0 I/O).
        let in_range: Vec<(usize, u64)> = target_offsets
            .iter()
            .copied()
            .enumerate()
            .filter(|&(_, off)| off < lsm.visible_rows)
            .collect();
        if in_range.is_empty() {
            return Ok(results);
        }

        let loaded = self.load_superblock(manifest).await?;
        let frag_root = loaded
            .superblock
            .fragment_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        // Fast path 1: Clean L2 external snapshot (no L1 runs, no L0 tail): O(log N) binary
        // search over superblock `l2_leaves` prefix sums, fetching ONLY matching leaves!
        if frag_root.inline_fragments.is_empty()
            && !frag_root.l2_packs.is_empty()
            && frag_root.l1_runs.is_empty()
            && lsm.fragment_l0_tail.is_empty()
        {
            let mut leaves_count_per_pack: Vec<usize> = vec![0; frag_root.l2_packs.len()];
            let mut prefixes: Vec<u64> = Vec::with_capacity(frag_root.l2_leaves.len());
            let mut running = 0u64;
            for leaf in &frag_root.l2_leaves {
                leaves_count_per_pack[leaf.pack_index as usize] += 1;
                prefixes.push(running);
                running = running.checked_add(leaf.leaf_visible_rows).ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "l2_leaves visible_rows overflow")
                })?;
            }
            if running != lsm.visible_rows {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "l2_leaves visible_rows sum ({running}) != ManifestLsmMetadata.visible_rows ({})",
                        lsm.visible_rows
                    ),
                ));
            }

            // Group queries by target leaf index (first leaf i where prefix[i] + leaf_vis[i] > off).
            let mut by_leaf: BTreeMap<usize, Vec<(usize, u64)>> = BTreeMap::new();
            for (orig_pos, off) in in_range {
                let li = frag_root
                    .l2_leaves
                    .iter()
                    .enumerate()
                    .collect::<Vec<_>>()
                    .partition_point(|&(i, l)| prefixes[i] + l.leaf_visible_rows <= off);
                if li < frag_root.l2_leaves.len() {
                    by_leaf
                        .entry(li)
                        .or_default()
                        .push((orig_pos, off - prefixes[li]));
                }
            }

            let mut leaf_futs = Vec::with_capacity(by_leaf.len());
            for (li, queries) in by_leaf {
                let leaf = &frag_root.l2_leaves[li];
                let pack = &frag_root.l2_packs[leaf.pack_index as usize];
                let expected_leaf_count = leaves_count_per_pack[leaf.pack_index as usize];
                leaf_futs.push(async move {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
                    })?;
                    let (resolved, store, path) =
                        self.resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)?;
                    let (dict, batch) = fetch_frag_base_leaf_cached(
                        &store,
                        &path,
                        pack,
                        expected_leaf_count,
                        leaf,
                        self.read_caches(),
                    )
                    .await?;
                    let mut hits = Vec::with_capacity(queries.len());
                    for (orig_pos, local_off) in queries {
                        if let Some((mut frag, frag_off)) =
                            lookup_frag_base_batch_by_offset(&batch, local_off, &dict)?
                        {
                            inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                            hits.push((orig_pos, Some((frag, frag_off))));
                        }
                    }
                    Ok::<_, Error>(hits)
                });
            }
            type LeafOffsetHits = Vec<(usize, Option<(Fragment, u64)>)>;
            let batches: Vec<LeafOffsetHits> = stream::iter(leaf_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            for b in batches {
                for (pos, hit) in b {
                    results[pos] = hit;
                }
            }
            return Ok(results);
        }

        // Fast path 2: External L2 with L1/L0 deltas — partition the keyspace along L2 leaves
        // + gaps between/after L2 leaves, adjust each region's visible rows using delta
        // `visible_rows_delta` without fetching untouched L2 leaves!
        if frag_root.inline_fragments.is_empty() && !frag_root.l2_packs.is_empty() {
            return self
                .lookup_offsets_with_deltas(manifest, &loaded, &frag_root, lsm, in_range, results)
                .await;
        }

        // Inline base or empty-L2 snapshot: resolve fragments directly and walk visible rows.
        let frags = self.resolve_all_fragments(manifest).await?;
        let mut sorted_q = in_range;
        sorted_q.sort_unstable_by_key(|&(_, off)| off);
        let mut cursor = 0u64;
        let mut qi = 0usize;
        for frag in &frags {
            let vis = fragment_visible_rows(frag)?;
            let next = cursor + vis;
            while qi < sorted_q.len() && sorted_q[qi].1 < next {
                results[sorted_q[qi].0] = Some((frag.clone(), sorted_q[qi].1 - cursor));
                qi += 1;
            }
            cursor = next;
            if qi >= sorted_q.len() {
                break;
            }
        }
        Ok(results)
    }

    async fn lookup_offsets_with_deltas(
        &self,
        manifest: &Manifest,
        loaded: &LoadedSuperblock,
        frag_root: &pb::FragmentDomainRoot,
        lsm: &crate::format::ManifestLsmMetadata,
        in_range: Vec<(usize, u64)>,
        mut results: Vec<Option<(Fragment, u64)>>,
    ) -> Result<Vec<Option<(Fragment, u64)>>> {
        // Load all L1 + L0 actions (small compared to L2; L2 leaves remain unread unless hit!).
        let mut delta_by_id: BTreeMap<u64, Vec<pb::FragmentDeltaAction>> = BTreeMap::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                let acts = self
                    .read_all_frag_delta_sst(manifest, loaded.effective_base_id, part, false)
                    .await?;
                for a in acts {
                    delta_by_id.entry(a.fragment_id).or_default().push(a);
                }
            }
        }
        for entry in &lsm.fragment_l0_tail {
            match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    for a in &delta.actions {
                        delta_by_id
                            .entry(a.fragment_id)
                            .or_default()
                            .push(a.clone());
                    }
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                    let acts = self
                        .read_all_frag_delta_sst(manifest, None, pack, true)
                        .await?;
                    for a in acts {
                        delta_by_id.entry(a.fragment_id).or_default().push(a);
                    }
                }
                None => {}
            }
        }

        // Build contiguous keyspace regions alternating Gap and L2Leaf.
        #[derive(Debug)]
        enum Region {
            Gap {
                min_id: u64,
                max_id: u64,
            },
            Leaf {
                leaf_idx: usize,
                min_id: u64,
                max_id: u64,
            },
        }
        let mut regions: Vec<(Region, u64)> = Vec::new();
        let mut prev_end: Option<u64> = None;

        let gap_delta =
            |lo: u64, hi: u64, map: &BTreeMap<u64, Vec<pb::FragmentDeltaAction>>| -> Result<i64> {
                let mut sum = 0i64;
                for (_, acts) in map.range(lo..=hi) {
                    for a in acts {
                        sum = sum.checked_add(a.visible_rows_delta).ok_or_else(|| {
                            Error::corrupt_file_named(
                                "manifest_lsm",
                                "region visible_rows_delta overflow",
                            )
                        })?;
                    }
                }
                Ok(sum)
            };

        for (li, leaf) in frag_root.l2_leaves.iter().enumerate() {
            let gap_start = prev_end.map_or(0, |p| p + 1);
            if gap_start < leaf.min_fragment_id {
                let gd = gap_delta(gap_start, leaf.min_fragment_id - 1, &delta_by_id)?;
                if gd < 0 {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "Negative visible rows in inter-leaf gap",
                    ));
                }
                if gd > 0 {
                    regions.push((
                        Region::Gap {
                            min_id: gap_start,
                            max_id: leaf.min_fragment_id - 1,
                        },
                        gd as u64,
                    ));
                }
            }
            let ld = gap_delta(leaf.min_fragment_id, leaf.max_fragment_id, &delta_by_id)?;
            let eff = i128::from(leaf.leaf_visible_rows) + i128::from(ld);
            let eff_u64 = u64::try_from(eff).map_err(|_| {
                Error::corrupt_file_named("manifest_lsm", "Negative effective leaf visible rows")
            })?;
            regions.push((
                Region::Leaf {
                    leaf_idx: li,
                    min_id: leaf.min_fragment_id,
                    max_id: leaf.max_fragment_id,
                },
                eff_u64,
            ));
            prev_end = Some(leaf.max_fragment_id);
        }
        let tail_start = prev_end.map_or(0, |p| p + 1);
        if let Some(&max_delta_id) = delta_by_id.keys().next_back()
            && max_delta_id >= tail_start
        {
            let td = gap_delta(tail_start, max_delta_id, &delta_by_id)?;
            if td < 0 {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "Negative visible rows in trailing delta gap",
                ));
            }
            if td > 0 {
                regions.push((
                    Region::Gap {
                        min_id: tail_start,
                        max_id: max_delta_id,
                    },
                    td as u64,
                ));
            }
        }

        // Prefix sums over regions.
        let mut prefixes = Vec::with_capacity(regions.len());
        let mut running = 0u64;
        for (_, rows) in &regions {
            prefixes.push(running);
            running = running
                .checked_add(*rows)
                .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "region rows overflow"))?;
        }
        if running != lsm.visible_rows {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Delta-adjusted visible_rows sum ({running}) != ManifestLsmMetadata.visible_rows ({})",
                    lsm.visible_rows
                ),
            ));
        }

        let mut leaves_count_per_pack: Vec<usize> = vec![0; frag_root.l2_packs.len()];
        for leaf in &frag_root.l2_leaves {
            leaves_count_per_pack[leaf.pack_index as usize] += 1;
        }

        let mut by_region: BTreeMap<usize, Vec<(usize, u64)>> = BTreeMap::new();
        for (orig_pos, off) in in_range {
            let ri = regions
                .iter()
                .enumerate()
                .collect::<Vec<_>>()
                .partition_point(|&(i, (_, rows))| prefixes[i] + *rows <= off);
            if ri < regions.len() {
                by_region
                    .entry(ri)
                    .or_default()
                    .push((orig_pos, off - prefixes[ri]));
            }
        }

        for (ri, mut queries) in by_region {
            queries.sort_unstable_by_key(|&(_, off)| off);
            let mut frags: BTreeMap<u64, Fragment> = BTreeMap::new();
            let (min_id, max_id) = match regions[ri].0 {
                Region::Gap { min_id, max_id } => (min_id, max_id),
                Region::Leaf {
                    leaf_idx,
                    min_id,
                    max_id,
                } => {
                    let leaf = &frag_root.l2_leaves[leaf_idx];
                    let pack = &frag_root.l2_packs[leaf.pack_index as usize];
                    let expected_leaf_count = leaves_count_per_pack[leaf.pack_index as usize];
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
                    })?;
                    let (resolved, store, path) =
                        self.resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)?;
                    let (dict, batch) = fetch_frag_base_leaf_cached(
                        &store,
                        &path,
                        pack,
                        expected_leaf_count,
                        leaf,
                        self.read_caches(),
                    )
                    .await?;
                    for mut f in materialize_frag_base_batch(&batch, &dict)? {
                        inherit_fragment_base_id(&mut f, resolved.effective_base_id);
                        frags.insert(f.id, f);
                    }
                    (min_id, max_id)
                }
            };
            for (&fid, acts) in delta_by_id.range(min_id..=max_id) {
                for a in acts {
                    let prev = frags.remove(&fid);
                    if let Some(next) = apply_frag_action_to_state(prev, a.clone())? {
                        frags.insert(fid, next);
                    }
                }
            }
            let mut cursor = 0u64;
            let mut qi = 0usize;
            for frag in frags.values() {
                let vis = fragment_visible_rows(frag)?;
                let next = cursor + vis;
                while qi < queries.len() && queries[qi].1 < next {
                    results[queries[qi].0] = Some((frag.clone(), queries[qi].1 - cursor));
                    qi += 1;
                }
                cursor = next;
                if qi >= queries.len() {
                    break;
                }
            }
        }
        Ok(results)
    }

    /// Look up all live segments for one logical index `index_name` (prefix-pruned, 0 fragment GETs).
    pub async fn lookup_indices_by_name(
        &self,
        manifest: &Manifest,
        index_name: &str,
    ) -> Result<Vec<IndexMetadata>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(Vec::new());
        };
        let contract = CoveringContract::of(manifest);
        let prefix = index_name_key_prefix(index_name);
        let loaded = self.load_superblock(manifest).await?;
        let idx_root = loaded
            .superblock
            .index_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let overlaps_prefix = |min_k: &[u8], max_k: &[u8]| -> bool {
            let max_ge_prefix = max_k >= prefix.as_slice();
            let min_le_prefix_end = min_k.starts_with(&prefix) || min_k < prefix.as_slice();
            max_ge_prefix && min_le_prefix_end
        };

        let mut by_key: BTreeMap<Vec<u8>, IndexMetadata> = BTreeMap::new();

        // 1. L2 base.
        if !idx_root.inline_index_metadata.is_empty() {
            for proto in &idx_root.inline_index_metadata {
                if proto.name == index_name {
                    let mut meta = IndexMetadata::from_manifest_proto(proto.clone(), contract)?;
                    inherit_index_base_id(&mut meta, loaded.effective_base_id);
                    let key = index_sort_key(&meta.name, &meta.uuid);
                    by_key.insert(key, meta);
                }
            }
        } else {
            for pack in &idx_root.l2_packs {
                if !overlaps_prefix(&pack.min_key, &pack.max_key) {
                    continue;
                }
                let obj = pack.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "Index L2 pack missing object")
                })?;
                let (resolved, store, path) =
                    self.resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)?;
                let meta_dir = fetch_idx_meta_cached(
                    &store,
                    &path,
                    pack,
                    SstPackRole::IndexBase,
                    self.read_caches(),
                )
                .await?;
                for entry in &meta_dir.entries {
                    if !overlaps_prefix(&entry.min_key, &entry.max_key) {
                        continue;
                    }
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
                    for (k, v) in materialize_idx_base_batch(&batch)? {
                        if k.starts_with(&prefix) {
                            let mut meta = decode_index_metadata_bytes(&v, contract)?;
                            inherit_index_base_id(&mut meta, resolved.effective_base_id);
                            by_key.insert(k, meta);
                        }
                    }
                }
            }
        }

        // 2. L1 runs + L0 tail.
        let mut delta_packs: Vec<(Option<u32>, &pb::IndexPackRef)> = Vec::new();
        for run in &idx_root.l1_runs {
            for part in &run.partitions {
                if overlaps_prefix(&part.min_key, &part.max_key) {
                    delta_packs.push((loaded.effective_base_id, part));
                }
            }
        }
        for (parent_base_id, pack) in delta_packs {
            let obj = pack.object.as_ref().ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "Index L1 pack missing object")
            })?;
            let (resolved, store, path) =
                self.resolve_meta_store_and_path(manifest, parent_base_id, obj)?;
            let meta_dir = fetch_idx_meta_cached(
                &store,
                &path,
                pack,
                SstPackRole::IndexDelta,
                self.read_caches(),
            )
            .await?;
            for entry in &meta_dir.entries {
                if !overlaps_prefix(&entry.min_key, &entry.max_key) {
                    continue;
                }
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
                    if act.index_key.starts_with(&prefix) {
                        let key = act.index_key.clone();
                        let prev = by_key.remove(&key);
                        if let Some(mut next) = apply_idx_action_to_state(prev, act, contract)? {
                            inherit_index_base_id(&mut next, resolved.effective_base_id);
                            by_key.insert(key, next);
                        }
                    }
                }
            }
        }
        for entry in &lsm.index_l0_tail {
            match &entry.payload {
                Some(pb::index_l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.actions {
                        if act.index_key.starts_with(&prefix) {
                            let key = act.index_key.clone();
                            let prev = by_key.remove(&key);
                            if let Some(next) =
                                apply_idx_action_to_state(prev, act.clone(), contract)?
                            {
                                by_key.insert(key, next);
                            }
                        }
                    }
                }
                Some(pb::index_l0_entry::Payload::SpilledPack(pack)) => {
                    if !overlaps_prefix(&pack.min_key, &pack.max_key) {
                        continue;
                    }
                    let acts = self.read_all_idx_delta_sst(manifest, None, pack).await?;
                    for (eff_base, act) in acts {
                        if act.index_key.starts_with(&prefix) {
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
        Ok(by_key.into_values().collect())
    }
}

fn ids_in_range(sorted_ids: &[u64], min_id: u64, max_id: u64) -> &[u64] {
    let start = sorted_ids.partition_point(|&id| id < min_id);
    let end = sorted_ids.partition_point(|&id| id <= max_id);
    &sorted_ids[start..end]
}

fn inline_row_ids_contain_any(bytes: &[u8], sorted_ids: &[u64]) -> bool {
    if let Some(range) = parse_single_inline_range(bytes) {
        if range.is_empty() {
            return false;
        }
        let idx = sorted_ids.partition_point(|&id| id < range.start);
        return idx < sorted_ids.len() && sorted_ids[idx] < range.end;
    }
    let Ok(seq) = read_row_ids(bytes) else {
        return true;
    };
    for &id in sorted_ids {
        if seq.iter().any(|r| r == id) {
            return true;
        }
    }
    false
}

fn fragment_may_contain_any_row_id(fragment: &Fragment, sorted_ids: &[u64]) -> bool {
    match &fragment.row_id_meta {
        Some(RowIdMeta::Inline(bytes)) => inline_row_ids_contain_any(bytes, sorted_ids),
        Some(RowIdMeta::Column) | None => true,
    }
}

fn pb_fragment_may_contain_any_row_id(frag: &pb::DataFragment, sorted_ids: &[u64]) -> bool {
    match &frag.row_id_sequence {
        Some(pb::data_fragment::RowIdSequence::InlineRowIds(bytes)) => {
            inline_row_ids_contain_any(bytes, sorted_ids)
        }
        Some(pb::data_fragment::RowIdSequence::ColumnRowIds(_)) | None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_flags::{FLAG_MANIFEST_LSM, FLAG_STABLE_ROW_IDS};
    use crate::format::manifest_lsm::{
        LsmSuperblockLocation, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata,
    };
    use crate::format::{DataStorageFormat, Manifest};
    use crate::rowids::{RowIdSequence, write_row_ids};
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::datatypes::Schema as LanceSchema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Storage;

    #[tokio::test]
    async fn reader_lookup_by_id_row_id_and_offset() {
        let (store, base) = Storage::from_uri("memory://reader-lookup-unit")
            .await
            .unwrap();
        let make_pb_frag = |id: u64, start: u64, len: u64| pb::DataFragment {
            id,
            physical_rows: len,
            row_id_sequence: Some(pb::data_fragment::RowIdSequence::InlineRowIds(
                write_row_ids(&RowIdSequence::from(start..start + len)).into(),
            )),
            ..Default::default()
        };
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                inline_fragments: vec![make_pb_frag(0, 100, 10), make_pb_frag(3, 200, 15)],
                ..Default::default()
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: 1,
                ..Default::default()
            }),
        };
        let schema = LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
        .unwrap();
        let mut manifest = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        manifest.version = 2;
        manifest.max_fragment_id = Some(3);
        manifest.next_row_id = 300;
        manifest.reader_feature_flags = FLAG_MANIFEST_LSM | FLAG_STABLE_ROW_IDS;
        manifest.writer_feature_flags = FLAG_MANIFEST_LSM | FLAG_STABLE_ROW_IDS;
        manifest.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: 2,
            total_rows: 25,
            visible_rows: 25,
            superblock: LsmSuperblockLocation::Inline(Box::new(sb)),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        }));

        let reader = LsmManifestReader::new(store, base);
        let found = reader.lookup_fragments(&manifest, &[3, 99]).await.unwrap();
        assert_eq!(found.len(), 2);
        assert_eq!(found[0].0, 3);
        assert!(found[0].1.is_some());
        assert_eq!(found[1].0, 99);
        assert!(found[1].1.is_none());

        let candidates = reader
            .lookup_candidate_fragments_for_row_ids(&manifest, &[205])
            .await
            .unwrap();
        assert_eq!(candidates.iter().map(|f| f.id).collect::<Vec<_>>(), vec![3]);

        let by_offset = reader
            .lookup_fragments_by_row_offsets(&manifest, &[0, 12])
            .await
            .unwrap();
        assert_eq!(by_offset.len(), 2);
        assert_eq!(by_offset[0].as_ref().unwrap().0.id, 0);
        assert_eq!(by_offset[1].as_ref().unwrap().0.id, 3);
        assert_eq!(by_offset[1].as_ref().unwrap().1, 2);

        assert!(
            reader
                .lookup_indices_by_name(&manifest, "missing")
                .await
                .unwrap()
                .is_empty()
        );
    }
}
