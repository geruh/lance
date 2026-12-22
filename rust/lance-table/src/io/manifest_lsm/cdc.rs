// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Symmetric long-window CDC diffing and short-window `data_unchanged` helpers
//! for Disaggregated Metadata LSM snapshots.

use std::collections::{BTreeMap, HashMap, HashSet};

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::Result;

use crate::format::{Fragment, Manifest, pb};
use crate::transaction::Operation;

use super::store::{LSM_READ_CONCURRENCY, LsmManifestReader, resolve_nested_ref};

/// Result of comparing two Metadata LSM snapshots (`v1` -> `v2`).
#[derive(Debug, Clone, Default)]
pub struct LsmCdcDiff {
    /// Fragments present in `v2` that did not exist in `v1`.
    pub added_fragments: Vec<Fragment>,
    /// Fragment IDs present in `v1` that no longer exist in `v2`.
    pub removed_fragment_ids: Vec<u64>,
    /// Fragments present in both `v1` and `v2` whose metadata changed (`(before, after)`).
    pub modified_fragments: Vec<(Fragment, Fragment)>,
    /// Number of unchanged L2 base packs skipped in 0 GETs by the symmetric physical skip filter.
    pub skipped_unchanged_ssts: usize,
    /// Number of L2 base packs read during the diff.
    pub inspected_ssts: usize,
}

/// Returns true when a transaction operation guarantees logical row data did not change
/// (used by short-window CDC to skip pure metadata/storage maintenance commits).
pub fn is_data_unchanged_operation(operation: &Operation) -> bool {
    match operation {
        Operation::CompactMetadata { .. }
        | Operation::Rewrite { .. }
        | Operation::ReserveFragments { .. }
        | Operation::CreateIndex { .. }
        | Operation::UpdateConfig { .. }
        | Operation::UpdateBases { .. }
        | Operation::UpdateMemWalState { .. } => true,
        Operation::DataReplacement { data_change, .. } => !*data_change,
        _ => false,
    }
}

fn pack_has_overlapping_delta(
    pack: &pb::LsmSstPackRef,
    l1_runs: &[pb::L1Run],
    l0_tail: &[pb::L0Entry],
) -> bool {
    let min_id = pack.min_frag_id;
    let max_id = pack.max_frag_id;
    for run in l1_runs {
        for part in &run.partitions {
            if part.min_frag_id <= max_id && part.max_frag_id >= min_id {
                return true;
            }
        }
    }
    for entry in l0_tail {
        match &entry.payload {
            Some(pb::l0_entry::Payload::SpilledSst(delta_sst)) => {
                if delta_sst.min_frag_id <= max_id && delta_sst.max_frag_id >= min_id {
                    return true;
                }
            }
            Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                for act in &delta.frag_actions {
                    if act.frag_id >= min_id && act.frag_id <= max_id {
                        return true;
                    }
                }
            }
            None => {}
        }
    }
    false
}

/// Compute a symmetric long-window CDC diff between two snapshots (`v1` -> `v2`).
///
/// Physical skip invariant: an L2 base pack is skipped in **0 GETs** ONLY when:
/// 1. It appears in BOTH `v1` and `v2` with identical `(content_hash, resolved_base_root, min_frag_id, max_frag_id)`;
/// 2. Neither `v1` nor `v2` has any overlapping L1 or L0 delta covering `[min_frag_id, max_frag_id]`.
///
/// Any pack present on only one side (added or removed) is always diffed symmetrically.
pub async fn diff_lsm_snapshots(
    reader: &LsmManifestReader,
    v1: &Manifest,
    v2: &Manifest,
) -> Result<LsmCdcDiff> {
    let (Some(lsm1), Some(lsm2)) = (&v1.manifest_lsm, &v2.manifest_lsm) else {
        let f1 = reader.resolve_all_fragments(v1).await?;
        let f2 = reader.resolve_all_fragments(v2).await?;
        return Ok(logical_diff_maps(
            f1.into_iter().map(|f| (f.id, f)).collect(),
            f2.into_iter().map(|f| (f.id, f)).collect(),
            0,
            0,
        ));
    };

    let sb1 = reader.load_superblock(v1).await?;
    let sb2 = reader.load_superblock(v2).await?;
    if !sb1.inline_fragments.is_empty()
        || !sb2.inline_fragments.is_empty()
        || sb1
            .superblock
            .frag_root
            .as_ref()
            .is_some_and(|r| !r.l2_field_group_packs.is_empty())
        || sb2
            .superblock
            .frag_root
            .as_ref()
            .is_some_and(|r| !r.l2_field_group_packs.is_empty())
    {
        let f1 = reader.resolve_all_fragments(v1).await?;
        let f2 = reader.resolve_all_fragments(v2).await?;
        return Ok(logical_diff_maps(
            f1.into_iter().map(|f| (f.id, f)).collect(),
            f2.into_iter().map(|f| (f.id, f)).collect(),
            0,
            0,
        ));
    }

    let root1 = sb1
        .superblock
        .frag_root
        .as_ref()
        .cloned()
        .unwrap_or_default();
    let root2 = sb2
        .superblock
        .frag_root
        .as_ref()
        .cloned()
        .unwrap_or_default();

    type PackIdentity = ([u8; 32], Option<String>, u64, u64);

    let pack_identity = |manifest: &Manifest,
                         parent_base_id: Option<u32>,
                         pack: &pb::LsmSstPackRef|
     -> Result<PackIdentity> {
        let obj = pack.object.as_ref().ok_or_else(|| {
            lance_core::Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
        })?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let base_root_str = resolved
            .effective_base_id
            .and_then(|id| manifest.base_paths.get(&id))
            .map(|b| b.path.clone());
        Ok((
            resolved.content_hash,
            base_root_str,
            pack.min_frag_id,
            pack.max_frag_id,
        ))
    };

    let mut clean_v1_ids: HashSet<PackIdentity> = HashSet::new();
    for pack in &root1.l2_packs {
        if !pack_has_overlapping_delta(pack, &root1.l1_runs, &lsm1.frag_l0_tail) {
            clean_v1_ids.insert(pack_identity(v1, sb1.effective_base_id, pack)?);
        }
    }

    let mut skippable: HashSet<PackIdentity> = HashSet::new();
    for pack in &root2.l2_packs {
        if !pack_has_overlapping_delta(pack, &root2.l1_runs, &lsm2.frag_l0_tail) {
            let id = pack_identity(v2, sb2.effective_base_id, pack)?;
            if clean_v1_ids.contains(&id) {
                skippable.insert(id);
            }
        }
    }

    let skipped = skippable.len();

    let mut v1_pack_indices = Vec::new();
    for (idx, pack) in root1.l2_packs.iter().enumerate() {
        let id = pack_identity(v1, sb1.effective_base_id, pack)?;
        if !skippable.contains(&id) {
            v1_pack_indices.push(idx);
        }
    }
    let mut v2_pack_indices = Vec::new();
    for (idx, pack) in root2.l2_packs.iter().enumerate() {
        let id = pack_identity(v2, sb2.effective_base_id, pack)?;
        if !skippable.contains(&id) {
            v2_pack_indices.push(idx);
        }
    }
    let inspected = v1_pack_indices.len() + v2_pack_indices.len();

    let (map1, map2) = tokio::try_join!(
        load_cdc_side(
            reader,
            v1,
            sb1.effective_base_id,
            &v1_pack_indices,
            &root1,
            lsm1
        ),
        load_cdc_side(
            reader,
            v2,
            sb2.effective_base_id,
            &v2_pack_indices,
            &root2,
            lsm2
        ),
    )?;

    Ok(logical_diff_maps(map1, map2, skipped, inspected))
}

async fn load_cdc_side(
    reader: &LsmManifestReader,
    manifest: &Manifest,
    sb_base_id: Option<u32>,
    pack_indices: &[usize],
    root: &pb::FragDomainRoot,
    lsm: &crate::format::ManifestLsmMetadata,
) -> Result<HashMap<u64, Fragment>> {
    let base_futs: Vec<_> = pack_indices
        .iter()
        .copied()
        .map(|pack_idx| {
            let pack = &root.l2_packs[pack_idx];
            let pack_leaves: Vec<&pb::LsmFlatLeafPtr> = root
                .l2_leaves
                .iter()
                .filter(|l| l.pack_idx as usize == pack_idx)
                .collect();
            async move {
                reader
                    .read_all_frag_base_pack(manifest, sb_base_id, pack, &pack_leaves)
                    .await
            }
        })
        .collect();
    let base_fut = stream::iter(base_futs)
        .buffered(LSM_READ_CONCURRENCY)
        .try_collect::<Vec<_>>();
    let delta_fut = load_all_deltas(reader, manifest, sb_base_id, root, lsm);
    let (base_batches, all_actions) = tokio::try_join!(base_fut, delta_fut)?;

    let mut map = HashMap::new();
    for batch in base_batches {
        for frag in batch {
            map.insert(frag.id, frag);
        }
    }
    for act in all_actions {
        let fid = act.frag_id;
        let prev = map.remove(&fid);
        if let Some(next) = super::codec::apply_frag_action_to_state(prev, act)? {
            map.insert(fid, next);
        }
    }
    Ok(map)
}

async fn load_all_deltas(
    reader: &LsmManifestReader,
    manifest: &Manifest,
    sb_base_id: Option<u32>,
    root: &pb::FragDomainRoot,
    lsm: &crate::format::ManifestLsmMetadata,
) -> Result<Vec<pb::LsmFragDeltaAction>> {
    enum DeltaSrc<'a> {
        Inline(&'a [pb::LsmFragDeltaAction]),
        Sst(Option<u32>, &'a pb::SstRef),
    }
    let mut srcs = Vec::new();
    for run in &root.l1_runs {
        for part in &run.partitions {
            srcs.push(DeltaSrc::Sst(sb_base_id, part));
        }
    }
    for entry in &lsm.frag_l0_tail {
        match &entry.payload {
            Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                srcs.push(DeltaSrc::Inline(&delta.frag_actions));
            }
            Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                srcs.push(DeltaSrc::Sst(None, sst));
            }
            None => {}
        }
    }
    let delta_futs: Vec<_> = srcs
        .into_iter()
        .map(|src| async move {
            match src {
                DeltaSrc::Inline(acts) => Ok(acts.to_vec()),
                DeltaSrc::Sst(base_id, sst) => {
                    reader.read_all_frag_delta_sst(manifest, base_id, sst).await
                }
            }
        })
        .collect();
    let batches: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(delta_futs)
        .buffered(LSM_READ_CONCURRENCY)
        .try_collect()
        .await?;
    let mut all_actions = Vec::new();
    for batch in batches {
        all_actions.extend(batch);
    }
    Ok(all_actions)
}

fn logical_diff_maps(
    map1: HashMap<u64, Fragment>,
    map2: HashMap<u64, Fragment>,
    skipped_unchanged_ssts: usize,
    inspected_ssts: usize,
) -> LsmCdcDiff {
    let mut added = BTreeMap::new();
    let mut modified = BTreeMap::new();
    let mut removed = Vec::new();

    for (id, f2) in &map2 {
        match map1.get(id) {
            None => {
                added.insert(*id, f2.clone());
            }
            Some(f1) if f1 != f2 => {
                modified.insert(*id, (f1.clone(), f2.clone()));
            }
            Some(_) => {}
        }
    }
    for id in map1.keys() {
        if !map2.contains_key(id) {
            removed.push(*id);
        }
    }
    removed.sort_unstable();

    LsmCdcDiff {
        added_fragments: added.into_values().collect(),
        removed_fragment_ids: removed,
        modified_fragments: modified.into_values().collect(),
        skipped_unchanged_ssts,
        inspected_ssts,
    }
}
