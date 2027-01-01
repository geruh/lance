// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Scoped point/batch fragment lookups and visible-row offset lookups for
//! [`LsmManifestReader`].

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use futures::future::{Either, ready};
use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::{Error, Result};

use crate::format::manifest_lsm::stamp_action_base_id;
use crate::format::{Fragment, Manifest, pb};

use super::super::super::arrow_leaf::{
    LeafSchemaKind, lookup_frag_base_batch_by_offset, lookup_frag_delta_batch_by_id,
    materialize_frag_base_batch,
};
use super::super::super::codec::{apply_frag_action_to_state, fragment_visible_rows};
use super::super::super::sst::{
    fetch_frag_base_leaf_cached, fetch_frag_delta_meta_cached, fetch_leaf_batch_cached,
    lookup_frag_base_pack_ids,
};
use super::super::objects::{LSM_READ_CONCURRENCY, LoadedSuperblock, inherit_fragment_base_id};
use super::LsmManifestReader;

impl LsmManifestReader {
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
                    let (resolved, store, path) = self
                        .resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)
                        .await?;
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
        let (resolved, store, path) = self
            .resolve_meta_store_and_path(manifest, parent_base_id, obj)
            .await?;
        let meta =
            fetch_frag_delta_meta_cached(&store, &path, pack, require_filter, self.read_caches())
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
                    let (resolved, store, path) = self
                        .resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)
                        .await?;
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
        // Overlap pack reads, but replay L1 runs and the interleaved inline
        // and spilled L0 entries in sequence order, including repeated IDs.
        let mut reads = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                reads.push(Either::Left(self.read_all_frag_delta_sst(
                    manifest,
                    loaded.effective_base_id,
                    part,
                    false,
                )));
            }
        }
        for entry in &lsm.fragment_l0_tail {
            match &entry.payload {
                Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                    reads.push(Either::Right(ready(Ok(delta.actions.clone()))));
                }
                Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                    reads.push(Either::Left(
                        self.read_all_frag_delta_sst(manifest, None, pack, true),
                    ));
                }
                None => {}
            }
        }
        let mut pending = stream::iter(reads).buffered(LSM_READ_CONCURRENCY);
        let mut delta_by_id: BTreeMap<u64, Vec<pb::FragmentDeltaAction>> = BTreeMap::new();
        while let Some(actions) = pending.try_next().await? {
            for action in actions {
                delta_by_id
                    .entry(action.fragment_id)
                    .or_default()
                    .push(action);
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
                    let (resolved, store, path) = self
                        .resolve_meta_store_and_path(manifest, loaded.effective_base_id, obj)
                        .await?;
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
}

fn ids_in_range(sorted_ids: &[u64], min_id: u64, max_id: u64) -> &[u64] {
    let start = sorted_ids.partition_point(|&id| id < min_id);
    let end = sorted_ids.partition_point(|&id| id <= max_id);
    &sorted_ids[start..end]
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
    use roaring::RoaringBitmap;

    #[tokio::test]
    async fn reader_lookup_by_id_and_offset() {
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
            total_data_files: 0,
            total_data_file_bytes: 0,
            total_deletion_files: 0,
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

        let by_offset = reader
            .lookup_fragments_by_row_offsets(&manifest, &[0, 12])
            .await
            .unwrap();
        assert_eq!(by_offset.len(), 2);
        assert_eq!(by_offset[0].as_ref().unwrap().0.id, 0);
        assert_eq!(by_offset[1].as_ref().unwrap().0.id, 3);
        assert_eq!(by_offset[1].as_ref().unwrap().1, 2);
    }

    #[tokio::test]
    async fn lookup_fragments_across_external_l2_l1_l0_reads_only_target_packs() {
        use crate::io::manifest_lsm::codec::{
            encode_roaring_bitmap, make_remove_frag_action, make_replace_deletion_action,
            make_upsert_frag_action,
        };
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack, write_raw_frag_delta_pack,
        };

        let (store, base) = Storage::from_uri("memory://lookup-ext-locality")
            .await
            .unwrap();
        let frags: Vec<Fragment> = (0..6u64).map(|id| sample_fragment(id, 100, None)).collect();
        let (p0, mut leaves) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/l2_0.sst", 0, &frags[0..2], 1).await;
        let (p1, l1) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/l2_1.sst", 1, &frags[2..4], 1).await;
        let (p2, l2) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/l2_2.sst", 2, &frags[4..6], 1).await;
        leaves.extend(l1);
        leaves.extend(l2);

        // L1 run touches pack 1 only: updates frag 2 and removes frag 3.
        let frag2_upd = sample_fragment(2, 120, Some(5));
        let l1_part = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/l1_p1.sst",
            &[
                make_upsert_frag_action(Some(&frags[2]), &frag2_upd).unwrap(),
                make_remove_frag_action(&frags[3]).unwrap(),
            ],
            0,
            2,
        )
        .await;
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 2,
                l1_runs: vec![pb::FragmentL1Run {
                    min_seq: 2,
                    max_seq: 2,
                    partitions: vec![l1_part],
                }],
                l2_packs: vec![p0, p1, p2],
                l2_leaves: leaves,
                inline_fragments: vec![],
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([
                    0u32, 1, 2, 4, 5,
                ]))
                .unwrap(),
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/sb.sb", &sb).await;

        // Inline L0 seq 3 updates frag 0 deletion file; spilled L0 seq 4 adds frag 6.
        let frag0_del = sample_fragment(0, 100, Some(15));
        let frag6 = sample_fragment(6, 40, None);
        let l0_spilled = write_raw_frag_delta_pack(
            &store,
            &base,
            "_meta/sst/l0_s4.sst",
            &[make_upsert_frag_action(None, &frag6).unwrap()],
            1,
            1,
        )
        .await;

        let manifest = build_lsm_manifest(
            4,
            Some(6),
            LsmSuperblockLocation::External(sb_ref),
            6,
            560,
            540,
            6,
            6 * 4096,
            2,
            vec![
                pb::FragmentL0Entry {
                    seq: 3,
                    payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                        pb::FragmentL0InlineDelta {
                            actions: vec![
                                make_replace_deletion_action(
                                    &frags[0],
                                    frag0_del.deletion_file.as_ref(),
                                )
                                .unwrap(),
                            ],
                        },
                    )),
                },
                pb::FragmentL0Entry {
                    seq: 4,
                    payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(l0_spilled)),
                },
            ],
            vec![],
        );

        let reader = LsmManifestReader::new(store.clone(), base.clone());
        let res = reader
            .lookup_fragments(&manifest, &[6, 0, 3, 2, 99, 2])
            .await
            .unwrap();
        assert_eq!(res.len(), 6);
        assert_eq!(res[0], (6, Some(frag6)));
        assert_eq!(res[1], (0, Some(frag0_del)));
        assert_eq!(res[2], (3, None));
        assert_eq!(res[3], (2, Some(frag2_upd.clone())));
        assert_eq!(res[4], (99, None));
        assert_eq!(res[5], (2, Some(frag2_upd)));

        // Cold lookup for frag 5 must touch ONLY l2_2.sst, never l2_0.sst or l2_1.sst.
        let cold = LsmManifestReader::new(store.clone(), base);
        let _ = cold.load_superblock(&manifest).await.unwrap();
        store.io_stats_incremental();
        let single = cold.lookup_fragments(&manifest, &[5]).await.unwrap();
        assert_eq!(single, vec![(5, Some(frags[5].clone()))]);
        let io = store.io_stats_incremental();
        let paths: Vec<&str> = io.requests.iter().map(|r| r.path.as_ref()).collect();
        assert!(paths.iter().any(|p| p.contains("l2_2.sst")), "{paths:?}");
        assert!(!paths.iter().any(|p| p.contains("l2_0.sst")), "{paths:?}");
        assert!(!paths.iter().any(|p| p.contains("l2_1.sst")), "{paths:?}");
    }

    #[tokio::test]
    async fn lookup_fragments_by_row_offsets_prunes_clean_packs_and_handles_dirty_deletions() {
        use crate::io::manifest_lsm::codec::{
            encode_roaring_bitmap, make_remove_frag_action, make_replace_deletion_action,
        };
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack,
        };

        let (store, base) = Storage::from_uri("memory://lookup-offsets-prune")
            .await
            .unwrap();
        let frags: Vec<Fragment> = (0..6u64).map(|id| sample_fragment(id, 100, None)).collect();
        let (p0, mut leaves) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/off_l2_0.sst", 0, &frags[0..2], 1)
                .await;
        let (p1, l1) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/off_l2_1.sst", 1, &frags[2..4], 1)
                .await;
        let (p2, l2) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/off_l2_2.sst", 2, &frags[4..6], 1)
                .await;
        leaves.extend(l1);
        leaves.extend(l2);

        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l1_runs: vec![],
                l2_packs: vec![p0, p1, p2],
                l2_leaves: leaves,
                inline_fragments: vec![],
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([
                    0u32, 1, 2, 3, 4, 5,
                ]))
                .unwrap(),
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/off.sb", &sb).await;

        // Clean table: 6 fragments * 100 rows = 600 rows. Offset 450 -> (frag 4, 50) reading ONLY pack 2.
        let clean = build_lsm_manifest(
            1,
            Some(5),
            LsmSuperblockLocation::External(sb_ref.clone()),
            6,
            600,
            600,
            6,
            6 * 4096,
            0,
            vec![],
            vec![],
        );
        let reader = LsmManifestReader::new(store.clone(), base.clone());
        let _ = reader.load_superblock(&clean).await.unwrap();
        store.io_stats_incremental();
        let clean_res = reader
            .lookup_fragments_by_row_offsets(&clean, &[450, 600])
            .await
            .unwrap();
        assert_eq!(clean_res[0].as_ref().unwrap().0.id, 4);
        assert_eq!(clean_res[0].as_ref().unwrap().1, 50);
        assert!(clean_res[1].is_none());
        let io = store.io_stats_incremental();
        let paths: Vec<&str> = io.requests.iter().map(|r| r.path.as_ref()).collect();
        assert!(
            paths.iter().any(|p| p.contains("off_l2_2.sst")),
            "{paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("off_l2_0.sst")),
            "{paths:?}"
        );
        assert!(
            !paths.iter().any(|p| p.contains("off_l2_1.sst")),
            "{paths:?}"
        );

        // Dirty L0: delete 50 rows from frag 0 and remove frag 2 completely.
        // Remaining visible rows: f0=50, f1=100, f3=100, f4=100, f5=100 (total 450).
        let frag0_del = sample_fragment(0, 100, Some(50));
        let dirty = build_lsm_manifest(
            2,
            Some(5),
            LsmSuperblockLocation::External(sb_ref),
            5,
            500,
            450,
            5,
            5 * 4096,
            1,
            vec![pb::FragmentL0Entry {
                seq: 2,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![
                            make_replace_deletion_action(
                                &frags[0],
                                frag0_del.deletion_file.as_ref(),
                            )
                            .unwrap(),
                            make_remove_frag_action(&frags[2]).unwrap(),
                        ],
                    },
                )),
            }],
            vec![],
        );
        let dirty_reader = LsmManifestReader::new(store, base);
        let dirty_res = dirty_reader
            .lookup_fragments_by_row_offsets(&dirty, &[49, 50, 150, 250, 450])
            .await
            .unwrap();
        assert_eq!(dirty_res[0].as_ref().unwrap().0.id, 0);
        assert_eq!(dirty_res[0].as_ref().unwrap().1, 49);
        assert_eq!(dirty_res[1].as_ref().unwrap().0.id, 1);
        assert_eq!(dirty_res[1].as_ref().unwrap().1, 0);
        assert_eq!(dirty_res[2].as_ref().unwrap().0.id, 3);
        assert_eq!(dirty_res[2].as_ref().unwrap().1, 0);
        assert_eq!(dirty_res[3].as_ref().unwrap().0.id, 4);
        assert_eq!(dirty_res[3].as_ref().unwrap().1, 0);
        assert!(dirty_res[4].is_none());
    }

    #[tokio::test]
    async fn lookup_fragment_single_and_empty_inputs() {
        use crate::io::manifest_lsm::codec::{encode_roaring_bitmap, make_remove_frag_action};
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack,
        };

        let (store, base) = Storage::from_uri("memory://lookup-single-empty")
            .await
            .unwrap();
        let f0 = sample_fragment(0, 25, None);
        let f1 = sample_fragment(1, 25, None);
        let (p0, leaves) = write_raw_frag_base_pack(
            &store,
            &base,
            "_meta/sst/s_l2.sst",
            0,
            &[f0.clone(), f1.clone()],
            2,
        )
        .await;
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l2_packs: vec![p0],
                l2_leaves: leaves,
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([0u32, 1]))
                    .unwrap(),
                ..Default::default()
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/s.sb", &sb).await;
        let manifest = build_lsm_manifest(
            2,
            Some(1),
            LsmSuperblockLocation::External(sb_ref),
            1,
            25,
            25,
            1,
            4096,
            0,
            vec![pb::FragmentL0Entry {
                seq: 2,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta {
                        actions: vec![make_remove_frag_action(&f1).unwrap()],
                    },
                )),
            }],
            vec![],
        );

        let reader = LsmManifestReader::new(store, base);
        assert!(
            reader
                .lookup_fragments(&manifest, &[])
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            reader
                .lookup_fragments_by_row_offsets(&manifest, &[])
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            reader.lookup_fragment(&manifest, 0).await.unwrap(),
            Some(f0)
        );
        assert_eq!(reader.lookup_fragment(&manifest, 1).await.unwrap(), None);
        assert_eq!(reader.lookup_fragment(&manifest, 42).await.unwrap(), None);
    }

    #[tokio::test]
    async fn lookup_fragments_overlaps_reads_across_multiple_l2_packs() {
        use std::sync::Mutex;

        use futures::stream::BoxStream;
        use lance_io::storage::{
            BackendWrapper, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload,
            ObjectMeta, PaginatedListOptions, PaginatedListResult, Path, PutMultipartOptions,
            PutOptions, PutPayload, PutResult, RenameOptions, Result as OSResult, StorageBackend,
            StorageParams, StorageRegistry,
        };

        use crate::io::manifest_lsm::codec::encode_roaring_bitmap;
        use crate::io::manifest_lsm::sst::test_util::{
            build_lsm_manifest, sample_fragment, write_raw_external_superblock,
            write_raw_frag_base_pack,
        };

        #[derive(Debug)]
        struct ReadBarrierStore {
            inner: Arc<dyn StorageBackend>,
            barrier: Arc<Mutex<Option<Arc<tokio::sync::Barrier>>>>,
        }

        impl std::fmt::Display for ReadBarrierStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "ReadBarrierStore({})", self.inner)
            }
        }

        #[async_trait::async_trait]
        impl StorageBackend for ReadBarrierStore {
            async fn put_opts(
                &self,
                location: &Path,
                payload: PutPayload,
                opts: PutOptions,
            ) -> OSResult<PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }

            async fn put_multipart_opts(
                &self,
                location: &Path,
                opts: PutMultipartOptions,
            ) -> OSResult<Box<dyn MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }

            async fn get_opts(&self, location: &Path, options: GetOptions) -> OSResult<GetResult> {
                if location.as_ref().contains("_meta/sst/") {
                    let barrier = self.barrier.lock().unwrap().clone();
                    if let Some(b) = barrier {
                        tokio::time::timeout(std::time::Duration::from_secs(3), b.wait())
                            .await
                            .expect("multi-pack L2 reads did not overlap concurrently");
                    }
                }
                self.inner.get_opts(location, options).await
            }

            async fn get_ranges(
                &self,
                location: &Path,
                ranges: &[std::ops::Range<u64>],
            ) -> OSResult<Vec<bytes::Bytes>> {
                if location.as_ref().contains("_meta/sst/") {
                    let barrier = self.barrier.lock().unwrap().clone();
                    if let Some(b) = barrier {
                        tokio::time::timeout(std::time::Duration::from_secs(3), b.wait())
                            .await
                            .expect("multi-pack L2 range reads did not overlap concurrently");
                    }
                }
                self.inner.get_ranges(location, ranges).await
            }

            fn delete_stream(
                &self,
                locations: BoxStream<'static, OSResult<Path>>,
            ) -> BoxStream<'static, OSResult<Path>> {
                self.inner.delete_stream(locations)
            }

            fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, OSResult<ObjectMeta>> {
                self.inner.list(prefix)
            }

            fn list_with_offset(
                &self,
                prefix: Option<&Path>,
                offset: &Path,
            ) -> BoxStream<'static, OSResult<ObjectMeta>> {
                self.inner.list_with_offset(prefix, offset)
            }

            async fn list_with_delimiter(&self, prefix: Option<&Path>) -> OSResult<ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }

            async fn list_paginated(
                &self,
                prefix: Option<&str>,
                options: PaginatedListOptions,
            ) -> OSResult<PaginatedListResult> {
                self.inner.list_paginated(prefix, options).await
            }

            async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> OSResult<()> {
                self.inner.copy_opts(from, to, opts).await
            }

            async fn rename_opts(
                &self,
                from: &Path,
                to: &Path,
                opts: RenameOptions,
            ) -> OSResult<()> {
                self.inner.rename_opts(from, to, opts).await
            }
        }

        #[derive(Debug)]
        struct ReadBarrierWrapper(Arc<Mutex<Option<Arc<tokio::sync::Barrier>>>>);

        impl BackendWrapper for ReadBarrierWrapper {
            fn wrap(
                &self,
                _store_prefix: &str,
                original: Arc<dyn StorageBackend>,
            ) -> Arc<dyn StorageBackend> {
                Arc::new(ReadBarrierStore {
                    inner: original,
                    barrier: Arc::clone(&self.0),
                })
            }
        }

        let barrier_slot = Arc::new(Mutex::new(None));
        let (store, base) = Storage::from_uri_and_params(
            Arc::new(StorageRegistry::default()),
            "memory://lookup-overlap-packs",
            &StorageParams {
                backend_wrappers: vec![Arc::new(ReadBarrierWrapper(Arc::clone(&barrier_slot)))],
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let frags: Vec<Fragment> = (0..4u64).map(|id| sample_fragment(id, 50, None)).collect();
        let (p0, mut leaves) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/ov_p0.sst", 0, &frags[0..2], 1)
                .await;
        let (p1, l1) =
            write_raw_frag_base_pack(&store, &base, "_meta/sst/ov_p1.sst", 1, &frags[2..4], 1)
                .await;
        leaves.extend(l1);
        let sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 1,
                l2_packs: vec![p0, p1],
                l2_leaves: leaves,
                live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::from_iter([
                    0u32, 1, 2, 3,
                ]))
                .unwrap(),
                ..Default::default()
            }),
            index_root: None,
        };
        let sb_ref = write_raw_external_superblock(&store, &base, "_meta/sb/ov.sb", &sb).await;
        let manifest = build_lsm_manifest(
            1,
            Some(3),
            LsmSuperblockLocation::External(sb_ref),
            4,
            200,
            200,
            4,
            4 * 4096,
            0,
            vec![],
            vec![],
        );

        let reader = LsmManifestReader::new(Arc::clone(&store), base);
        let _ = reader.load_superblock(&manifest).await.unwrap();

        // Arm a 2-party barrier across pack 0 and pack 1: lookup_fragments(&[3, 0])
        // can only pass if both pack reads are in-flight concurrently.
        *barrier_slot.lock().unwrap() = Some(Arc::new(tokio::sync::Barrier::new(2)));
        let found = reader.lookup_fragments(&manifest, &[3, 0]).await.unwrap();
        assert_eq!(
            found,
            vec![(3, Some(frags[3].clone())), (0, Some(frags[0].clone()))]
        );
    }
}
