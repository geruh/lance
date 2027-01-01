// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Streaming L2 fragment-pack rewrite and buddy coalescing execution for
//! Manifest LSM compaction.

use std::collections::{HashMap, HashSet, VecDeque};

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::deepsize::DeepSizeOf;
use lance_core::utils::tokio::{capture_compute_concurrency, get_num_compute_intensive_cpus};
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use tokio::task::JoinSet;

use crate::format::{Fragment, Manifest, pb};

use super::super::{LsmConfig, is_maintenance_required_error};
use super::select::{FragWorkKind, find_coalesce_groups, select_frag_compaction_candidates};
use crate::io::manifest_lsm::arrow_leaf::PrefixBudget;
use crate::io::manifest_lsm::codec::apply_frag_action_to_state;
use crate::io::manifest_lsm::sst::{
    FragPackSplitTracker, StreamingFragBasePackWriter, write_frag_base_packs,
};
use crate::io::manifest_lsm::store::{
    DeltaCursor, FragBasePackLeafReader, LSM_READ_CONCURRENCY, LsmManifestReader,
    inherit_fragment_base_id, join_relative_path,
};

fn estimate_streaming_rewrite_decoded_bytes(
    pack: &pb::FragmentBasePackRef,
    pack_leaves: &[pb::FragmentLeafPointer],
    parts: &[&pb::FragmentDeltaPackRef],
) -> u64 {
    let pack_compressed = pack.object.as_ref().map_or(0, |o| o.file_size_bytes);
    let max_leaf_compressed = pack_leaves
        .iter()
        .map(|l| u64::from(l.length))
        .max()
        .unwrap_or(pack_compressed);
    let est_leaf_decoded = max_leaf_compressed.saturating_mul(16);
    let est_delta_decoded = parts
        .iter()
        .filter_map(|p| p.object.as_ref())
        .fold(0u64, |acc, o| {
            acc.saturating_add(o.file_size_bytes.saturating_mul(16))
        });
    est_leaf_decoded
        .saturating_mul(2)
        .saturating_add(est_delta_decoded)
}

async fn apply_and_stream_frag(
    id: u64,
    mut cur: Option<Fragment>,
    cursors: &mut [DeltaCursor],
    reader: &LsmManifestReader,
    writer: &mut StreamingFragBasePackWriter<'_>,
    budget: &PrefixBudget,
) -> Result<()> {
    for cursor in cursors {
        if cursor.id() == Some(id) {
            cur = apply_frag_action_to_state(cur, cursor.take()?)?;
            cursor.advance(reader, budget).await?;
        }
    }
    if let Some(next) = cur {
        let charged = next.deep_size_of();
        budget.charge(charged)?;
        writer.push(next, charged, budget).await?;
    }
    Ok(())
}

pub(super) async fn cleanup_staged_paths(
    object_store: &Storage,
    base_path: &Path,
    paths: &[String],
) {
    for rel in paths {
        if let Ok(full_path) = join_relative_path(base_path, rel) {
            let _ = object_store.delete(&full_path).await;
        }
    }
}

fn push_emitted_packs(
    emitted: Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>,
    staged_paths: &mut Vec<String>,
    assembled: &mut Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>,
) {
    for (p, ls) in emitted {
        if let Some(o) = &p.object {
            staged_paths.push(o.relative_path.clone());
        }
        assembled.push((p, ls));
    }
}

fn finalize_l2_packs_and_leaves(
    mut assembled: Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>,
) -> Result<(Vec<pb::FragmentBasePackRef>, Vec<pb::FragmentLeafPointer>)> {
    assembled.sort_by_key(|(p, _)| p.min_fragment_id);
    let mut new_packs = Vec::with_capacity(assembled.len());
    let mut new_leaves = Vec::new();
    for (new_idx, (pack, mut ls)) in assembled.into_iter().enumerate() {
        let pack_index = u32::try_from(new_idx)
            .map_err(|_| Error::internal("L2 pack_index exceeded u32::MAX".to_string()))?;
        for l in &mut ls {
            l.pack_index = pack_index;
        }
        new_packs.push(pack);
        new_leaves.extend(ls);
    }
    Ok((new_packs, new_leaves))
}

struct RewriteInput {
    cursors: Vec<DeltaCursor>,
    leaf_reader: FragBasePackLeafReader,
    effective_base_id: Option<u32>,
    budget: PrefixBudget,
}

#[allow(clippy::too_many_arguments)]
async fn open_rewrite_input(
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    sb_base_id: Option<u32>,
    pack: &pb::FragmentBasePackRef,
    pack_leaves: &[pb::FragmentLeafPointer],
    parts: &[&pb::FragmentDeltaPackRef],
    transient: &HashMap<String, bytes::Bytes>,
    task_decode_budget: usize,
    in_full_drain: bool,
) -> Result<RewriteInput> {
    let budget = PrefixBudget::tracked(task_decode_budget, in_full_drain);

    // Limit compressed read-ahead across all inputs. Large jobs fall back
    // to ranges. Buffered opens preserve run order for edits of the same ID.
    let input_bytes = parts
        .iter()
        .filter_map(|p| p.object.as_ref())
        .fold(0u64, |sum, obj| sum.saturating_add(obj.file_size_bytes));
    let prefetch = input_bytes <= (task_decode_budget / 2) as u64;
    let mut pending = Vec::with_capacity(parts.len());
    for part in parts {
        pending.push(DeltaCursor::open(
            reader,
            snapshot_manifest,
            sb_base_id,
            part,
            &budget,
            prefetch,
            part.object
                .as_ref()
                .and_then(|obj| transient.get(&obj.relative_path))
                .cloned(),
        ));
    }
    let cursors: Vec<_> = stream::iter(pending)
        .buffered(LSM_READ_CONCURRENCY)
        .try_collect()
        .await?;
    let (leaf_reader, effective_base_id) = reader
        .open_base_reader(
            snapshot_manifest,
            sb_base_id,
            pack,
            pack_leaves.len(),
            Some((pack_leaves, task_decode_budget)),
        )
        .await?;
    Ok(RewriteInput {
        cursors,
        leaf_reader,
        effective_base_id,
        budget,
    })
}

impl RewriteInput {
    async fn rewrite(
        self,
        reader: &LsmManifestReader,
        pack_leaves: &[pb::FragmentLeafPointer],
        mut pack_writer: StreamingFragBasePackWriter<'_>,
    ) -> Result<Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>> {
        let Self {
            mut cursors,
            leaf_reader,
            effective_base_id,
            budget,
        } = self;
        for leaf in pack_leaves {
            let frags = leaf_reader.read_leaf_fragments(leaf, &budget).await?;
            for mut frag in frags {
                inherit_fragment_base_id(&mut frag, effective_base_id);
                while let Some(id) = cursors
                    .iter()
                    .filter_map(DeltaCursor::id)
                    .min()
                    .filter(|id| *id < frag.id)
                {
                    apply_and_stream_frag(
                        id,
                        None,
                        &mut cursors,
                        reader,
                        &mut pack_writer,
                        &budget,
                    )
                    .await?;
                }
                apply_and_stream_frag(
                    frag.id,
                    Some(frag),
                    &mut cursors,
                    reader,
                    &mut pack_writer,
                    &budget,
                )
                .await?;
            }
        }
        while let Some(id) = cursors.iter().filter_map(DeltaCursor::id).min() {
            apply_and_stream_frag(id, None, &mut cursors, reader, &mut pack_writer, &budget)
                .await?;
        }
        pack_writer.finish(&budget).await
    }
}

async fn preflight_coalesce_would_shrink(
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    sources: &[(
        &pb::FragmentBasePackRef,
        &[pb::FragmentLeafPointer],
        Option<u32>,
    )],
    config: &LsmConfig,
    task_decode_budget: usize,
    in_full_drain: bool,
) -> Result<bool> {
    if sources.len() < 2 || sources.iter().any(|(pack, _, _)| pack.object.is_none()) {
        return Ok(false);
    }
    let budget = PrefixBudget::tracked(task_decode_budget, in_full_drain);
    let mut tracker = FragPackSplitTracker::new(
        config.leaf_entries,
        config.sst_leaves,
        config.effective_decoded_budget(),
    );
    let input_packs = sources.len();
    for &(pack, pack_leaves, parent_base) in sources {
        let (leaf_reader, effective_base_id) = reader
            .open_frag_base_pack_leaf_reader(
                snapshot_manifest,
                parent_base,
                pack,
                pack_leaves.len(),
            )
            .await?;
        for leaf in pack_leaves {
            let frags = leaf_reader.read_leaf_fragments(leaf, &budget).await?;
            let mut exceeded = false;
            for mut frag in frags {
                inherit_fragment_base_id(&mut frag, effective_base_id);
                let charged = frag.deep_size_of();
                budget.charge(charged)?;
                tracker.push_fragment(&frag);
                drop(frag);
                budget.release(charged);
                if tracker.total_packs() >= input_packs {
                    exceeded = true;
                    break;
                }
            }
            if exceeded {
                return Ok(false);
            }
        }
    }
    Ok(tracker.total_packs() < input_packs)
}

#[allow(clippy::too_many_arguments)]
async fn streaming_coalesce_frag_packs(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    sources: &[(
        &pb::FragmentBasePackRef,
        &[pb::FragmentLeafPointer],
        Option<u32>,
    )],
    config: &LsmConfig,
    task_decode_budget: usize,
    in_full_drain: bool,
) -> Result<Option<Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>>> {
    if !preflight_coalesce_would_shrink(
        reader,
        snapshot_manifest,
        sources,
        config,
        task_decode_budget,
        in_full_drain,
    )
    .await?
    {
        return Ok(None);
    }
    let budget = PrefixBudget::tracked(task_decode_budget, in_full_drain);
    let mut pack_writer = StreamingFragBasePackWriter::new(
        object_store,
        base_path,
        config.leaf_entries,
        config.sst_leaves,
        task_decode_budget,
        Some(reader.cache()),
        None,
    );

    for &(pack, pack_leaves, parent_base) in sources {
        let (leaf_reader, effective_base_id) = reader
            .open_frag_base_pack_leaf_reader(
                snapshot_manifest,
                parent_base,
                pack,
                pack_leaves.len(),
            )
            .await?;
        for leaf in pack_leaves {
            let frags = leaf_reader.read_leaf_fragments(leaf, &budget).await?;
            for mut frag in frags {
                inherit_fragment_base_id(&mut frag, effective_base_id);
                let charged = frag.deep_size_of();
                budget.charge(charged)?;
                pack_writer.push(frag, charged, &budget).await?;
            }
        }
    }

    let emitted = pack_writer.finish(&budget).await?;
    Ok(Some(emitted))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn selective_l2_frag_compaction(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    sb_base_id: Option<u32>,
    l2_packs: Vec<pb::FragmentBasePackRef>,
    l2_leaves: Vec<pb::FragmentLeafPointer>,
    l1_runs: Vec<pb::FragmentL1Run>,
    transient: &HashMap<String, bytes::Bytes>,
    config: &LsmConfig,
    staged_paths: &mut Vec<String>,
) -> Result<(
    Vec<pb::FragmentBasePackRef>,
    Vec<pb::FragmentLeafPointer>,
    Vec<pb::FragmentL1Run>,
    Option<(u64, u64)>,
    bool,
)> {
    let selected =
        select_frag_compaction_candidates(&l2_packs, &l1_runs, snapshot_manifest.version, config)?;
    if selected.is_empty() {
        return Ok((l2_packs, l2_leaves, l1_runs, None, false));
    }

    let mut rewrite_jobs = VecDeque::new();
    let mut gap_jobs: Vec<Vec<&pb::FragmentDeltaPackRef>> = Vec::new();
    let mut coalesce_jobs: Vec<(Vec<usize>, u64)> = Vec::new();
    let mut consumed_part_paths: HashMap<String, bool> = HashMap::new();
    let mut replaced_pack_indices: HashSet<usize> = HashSet::new();

    for c in selected {
        match c.kind {
            FragWorkKind::Pack { pack_idx, parts } => {
                for p in &parts {
                    if let Some(o) = &p.object {
                        consumed_part_paths.insert(o.relative_path.clone(), true);
                    }
                }
                replaced_pack_indices.insert(pack_idx);
                rewrite_jobs.push_back((pack_idx, parts));
            }
            FragWorkKind::Gap { parts } => {
                for p in &parts {
                    if let Some(o) = &p.object {
                        consumed_part_paths.insert(o.relative_path.clone(), true);
                    }
                }
                gap_jobs.push(parts);
            }
            FragWorkKind::Coalesce { pack_indices } => {
                for &idx in &pack_indices {
                    replaced_pack_indices.insert(idx);
                }
                coalesce_jobs.push((pack_indices, c.cost_bytes));
            }
        }
    }

    let mut leaves_by_pack: Vec<Vec<pb::FragmentLeafPointer>> = vec![Vec::new(); l2_packs.len()];
    for leaf in l2_leaves {
        leaves_by_pack[leaf.pack_index as usize].push(leaf);
    }

    let total_decode_budget = config.effective_decoded_budget();
    // Keep whole-pack reads eligible as we add workers. open_base_reader
    // allows up to 1/8 of each worker's share for compressed read-ahead.
    let max_estimate = rewrite_jobs
        .iter()
        .map(|(i, parts)| {
            let pack = &l2_packs[*i];
            let estimate =
                estimate_streaming_rewrite_decoded_bytes(pack, &leaves_by_pack[*i], parts);
            let read_ahead = pack
                .object
                .as_ref()
                .map_or(0, |o| o.file_size_bytes.saturating_mul(8));
            estimate.max(read_ahead)
        })
        .max()
        .unwrap_or(1)
        .max(1);
    let mut concurrency = get_num_compute_intensive_cpus()
        .min(LSM_READ_CONCURRENCY)
        .min((total_decode_budget as u64 / max_estimate) as usize)
        .max(1);
    let in_full_drain = config.is_full_drain();

    let mut assembled: Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)> =
        Vec::with_capacity(l2_packs.len() + gap_jobs.len());

    let mut pack_slots: Vec<Option<pb::FragmentBasePackRef>> =
        l2_packs.into_iter().map(Some).collect();
    for (i, slot) in pack_slots.iter_mut().enumerate() {
        if !replaced_pack_indices.contains(&i)
            && let Some(pack) = slot.take()
        {
            assembled.push((pack, std::mem::take(&mut leaves_by_pack[i])));
        }
    }

    let made_non_coalesce_progress = !rewrite_jobs.is_empty() || !gap_jobs.is_empty();
    let staged_before = staged_paths.len();
    while !rewrite_jobs.is_empty() {
        let width = concurrency.min(rewrite_jobs.len());
        let share = total_decode_budget / width;
        let batch: Vec<_> = rewrite_jobs.drain(..width).collect();
        // Resolve the borrowed snapshot here. Workers own only the cursors,
        // pack and cache handles, never a clone of the manifest or L0 tail.
        let mut opens = Vec::with_capacity(width);
        for (slot, (i, parts)) in batch.iter().enumerate() {
            let pack = pack_slots[*i].as_ref();
            let leaves = &leaves_by_pack[*i];
            opens.push(async move {
                let input = match pack {
                    Some(pack) => {
                        open_rewrite_input(
                            reader,
                            snapshot_manifest,
                            sb_base_id,
                            pack,
                            leaves,
                            parts,
                            transient,
                            share,
                            in_full_drain,
                        )
                        .await
                    }
                    None => Err(Error::internal("missing L2 rewrite pack")),
                };
                (slot, input)
            });
        }
        let mut workers = JoinSet::new();
        let mut retry = Vec::new();
        let mut failure = None;
        let mut inputs = stream::iter(opens).buffer_unordered(width);
        while let Some((slot, input)) = inputs.next().await {
            let input = match input {
                Ok(input) => input,
                Err(err) if width > 1 && is_maintenance_required_error(&err) => {
                    retry.push(slot);
                    continue;
                }
                Err(err) => {
                    failure = Some(err);
                    break;
                }
            };
            let leaves = leaves_by_pack[batch[slot].0].clone();
            let (store, base, reader) = (object_store.clone(), base_path.clone(), reader.clone());
            let (leaf_entries, sst_leaves) = (config.leaf_entries, config.sst_leaves);
            // More workers must not shrink the old two-way split target.
            // PrefixBudget still charges every decoded byte against share.
            let split_budget = total_decode_budget / width.min(2);
            workers.spawn(capture_compute_concurrency(async move {
                let mut staged = Vec::new();
                let writer = StreamingFragBasePackWriter::new(
                    &store,
                    &base,
                    leaf_entries,
                    sst_leaves,
                    split_budget,
                    Some(reader.cache()),
                    Some(&mut staged),
                );
                let result = input.rewrite(&reader, &leaves, writer).await;
                (slot, result, staged)
            }));
        }
        // Join every sibling, even after an error. A late PUT must be
        // accounted for before cleanup or a full-budget retry starts.
        while let Some(outcome) = workers.join_next().await {
            let (slot, result, staged) = match outcome {
                Ok(outcome) => outcome,
                Err(err) => {
                    failure = Some(err.into());
                    continue;
                }
            };
            match result {
                Ok(emitted) => push_emitted_packs(emitted, staged_paths, &mut assembled),
                Err(err) => {
                    cleanup_staged_paths(object_store, base_path, &staged).await;
                    if width > 1 && is_maintenance_required_error(&err) {
                        retry.push(slot);
                    } else {
                        failure = Some(err);
                    }
                }
            }
        }
        if let Some(err) = failure {
            cleanup_staged_paths(object_store, base_path, &staged_paths[staged_before..]).await;
            staged_paths.truncate(staged_before);
            return Err(err);
        }
        if !retry.is_empty() {
            concurrency = 1;
            retry.sort_unstable();
            for slot in retry.into_iter().rev() {
                rewrite_jobs.push_front(batch[slot].clone());
            }
        }
    }

    let mut made_coalesce_progress = false;
    let mut any_coalesce_rewrote = false;
    for (indices, _cost) in coalesce_jobs {
        let sources: Vec<(
            &pb::FragmentBasePackRef,
            &[pb::FragmentLeafPointer],
            Option<u32>,
        )> = indices
            .iter()
            .map(|&idx| {
                let pack = pack_slots[idx]
                    .as_ref()
                    .expect("coalesce pack slot present");
                (pack, leaves_by_pack[idx].as_slice(), sb_base_id)
            })
            .collect();
        match streaming_coalesce_frag_packs(
            object_store,
            base_path,
            reader,
            snapshot_manifest,
            &sources,
            config,
            total_decode_budget,
            in_full_drain,
        )
        .await?
        {
            Some(emitted) => {
                any_coalesce_rewrote = true;
                if emitted.len() < indices.len() {
                    made_coalesce_progress = true;
                }
                push_emitted_packs(emitted, staged_paths, &mut assembled);
            }
            None => {
                for idx in indices {
                    if let Some(pack) = pack_slots[idx].take() {
                        assembled.push((pack, std::mem::take(&mut leaves_by_pack[idx])));
                    }
                }
            }
        }
    }

    for tail_parts in gap_jobs {
        let gap_budget = PrefixBudget::tracked(total_decode_budget, in_full_drain);
        let mut tail_futs = Vec::with_capacity(tail_parts.len());
        for part in tail_parts {
            tail_futs.push(reader.read_all_frag_delta_sst_with_budget(
                snapshot_manifest,
                sb_base_id,
                part,
                false,
                Some(&gap_budget),
            ));
        }
        let tail_batches: Vec<Vec<pb::FragmentDeltaAction>> = stream::iter(tail_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;
        let mut by_id: HashMap<u64, Fragment> = HashMap::new();
        for batch in tail_batches {
            for act in batch {
                let fid = act.fragment_id;
                let prev = by_id.remove(&fid);
                if let Some(next) = apply_frag_action_to_state(prev, act)? {
                    by_id.insert(fid, next);
                }
            }
        }
        let mut sorted: Vec<Fragment> = by_id.into_values().collect();
        sorted.sort_by_key(|f| f.id);
        let (tail_packs, tail_leaves) = write_frag_base_packs(
            object_store,
            base_path,
            &sorted,
            config.leaf_entries,
            config.sst_leaves,
            0,
            Some(reader.cache()),
        )
        .await?;
        drop(sorted);
        let mut by_sub: Vec<Vec<pb::FragmentLeafPointer>> = vec![Vec::new(); tail_packs.len()];
        for l in tail_leaves {
            by_sub[l.pack_index as usize].push(l);
        }
        push_emitted_packs(
            tail_packs.into_iter().zip(by_sub).collect(),
            staged_paths,
            &mut assembled,
        );
    }

    let (mut new_packs, mut new_leaves) = finalize_l2_packs_and_leaves(assembled)?;

    let mut remaining_l1 = Vec::new();
    let mut merge_read_range: Option<(u64, u64)> = None;
    for mut run in l1_runs {
        let before_len = run.partitions.len();
        run.partitions.retain(|p| {
            p.object
                .as_ref()
                .is_none_or(|o| !consumed_part_paths.contains_key(&o.relative_path))
        });
        if run.partitions.len() < before_len {
            merge_read_range = Some(match merge_read_range {
                Some((min_s, max_s)) => (min_s.min(run.min_seq), max_s.max(run.max_seq)),
                None => (run.min_seq, run.max_seq),
            });
        }
        if !run.partitions.is_empty() {
            remaining_l1.push(run);
        }
    }

    if config.is_full_drain()
        && config.min_l2_pack_fill_ratio > 0.0
        && remaining_l1.is_empty()
        && (made_non_coalesce_progress || made_coalesce_progress)
    {
        let empty_blocked = HashSet::new();
        let groups = find_coalesce_groups(&new_packs, &empty_blocked, &empty_blocked, config);
        if !groups.is_empty() {
            let mut leaves_by_idx: Vec<Vec<pb::FragmentLeafPointer>> =
                vec![Vec::new(); new_packs.len()];
            for l in new_leaves {
                leaves_by_idx[l.pack_index as usize].push(l);
            }
            let mut replaced = HashSet::new();
            for g in &groups {
                for &idx in g {
                    replaced.insert(idx);
                }
            }
            let mut next_assembled: Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)> =
                Vec::with_capacity(new_packs.len());
            let mut pack_slots: Vec<Option<pb::FragmentBasePackRef>> =
                new_packs.into_iter().map(Some).collect();
            for (i, slot) in pack_slots.iter_mut().enumerate() {
                if !replaced.contains(&i)
                    && let Some(p) = slot.take()
                {
                    next_assembled.push((p, std::mem::take(&mut leaves_by_idx[i])));
                }
            }
            for g in groups {
                let sources: Vec<(
                    &pb::FragmentBasePackRef,
                    &[pb::FragmentLeafPointer],
                    Option<u32>,
                )> =
                    g.iter()
                        .map(|&idx| {
                            let pack = pack_slots[idx].as_ref().expect("post-drain pack present");
                            let is_fresh = pack.object.as_ref().is_some_and(|o| {
                                staged_paths.iter().any(|p| p == &o.relative_path)
                            });
                            let parent_base = if is_fresh { None } else { sb_base_id };
                            (pack, leaves_by_idx[idx].as_slice(), parent_base)
                        })
                        .collect();
                match streaming_coalesce_frag_packs(
                    object_store,
                    base_path,
                    reader,
                    snapshot_manifest,
                    &sources,
                    config,
                    total_decode_budget,
                    in_full_drain,
                )
                .await?
                {
                    Some(emitted) => {
                        any_coalesce_rewrote = true;
                        push_emitted_packs(emitted, staged_paths, &mut next_assembled);
                    }
                    None => {
                        for idx in g {
                            if let Some(pack) = pack_slots[idx].take() {
                                next_assembled
                                    .push((pack, std::mem::take(&mut leaves_by_idx[idx])));
                            }
                        }
                    }
                }
            }
            (new_packs, new_leaves) = finalize_l2_packs_and_leaves(next_assembled)?;
        }
    }

    let l2_changed = made_non_coalesce_progress || any_coalesce_rewrote;
    Ok((
        new_packs,
        new_leaves,
        remaining_l1,
        merge_read_range,
        l2_changed,
    ))
}
