// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Streaming L2 fragment-pack rewrite and buddy coalescing execution for
//! Manifest LSM compaction.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};

use crate::format::{Fragment, Manifest, pb};

use super::super::{LsmConfig, is_maintenance_required_error};
use super::select::{FragWorkKind, find_coalesce_groups, select_frag_compaction_candidates};
use crate::io::manifest_lsm::arrow_leaf::{
    LeafSchemaKind, PrefixBudget, inspect_raw_leaf_ipc_rows,
};
use crate::io::manifest_lsm::codec::apply_frag_action_to_state;
use crate::io::manifest_lsm::sst::{
    FragPackSplitTracker, StreamingFragBasePackWriter, write_frag_base_packs,
};
use crate::io::manifest_lsm::store::{
    FragBasePackLeafReader, LSM_READ_CONCURRENCY, LsmManifestReader, inherit_fragment_base_id,
    join_relative_path,
};

/// Upper bound on one coalesced raw-copy range read during L2 compaction.
const MAX_RAW_COPY_CHUNK_BYTES: usize = 8 * 1024 * 1024;

/// Cumulative counters for L2 page-copy vs decode/re-encode activity.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct L2PageCopyStats {
    pub copied_leaves: u64,
    pub decoded_leaves: u64,
    pub copied_bytes: u64,
    pub coalesced_raw_reads: u64,
}

impl L2PageCopyStats {
    pub fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            copied_leaves: self.copied_leaves.saturating_sub(earlier.copied_leaves),
            decoded_leaves: self.decoded_leaves.saturating_sub(earlier.decoded_leaves),
            copied_bytes: self.copied_bytes.saturating_sub(earlier.copied_bytes),
            coalesced_raw_reads: self
                .coalesced_raw_reads
                .saturating_sub(earlier.coalesced_raw_reads),
        }
    }
}

static COPIED_LEAVES: AtomicU64 = AtomicU64::new(0);
static DECODED_LEAVES: AtomicU64 = AtomicU64::new(0);
static COPIED_BYTES: AtomicU64 = AtomicU64::new(0);
static COALESCED_RAW_READS: AtomicU64 = AtomicU64::new(0);

#[doc(hidden)]
pub fn l2_copy_page_stats_snapshot() -> L2PageCopyStats {
    L2PageCopyStats {
        copied_leaves: COPIED_LEAVES.load(Ordering::Relaxed),
        decoded_leaves: DECODED_LEAVES.load(Ordering::Relaxed),
        copied_bytes: COPIED_BYTES.load(Ordering::Relaxed),
        coalesced_raw_reads: COALESCED_RAW_READS.load(Ordering::Relaxed),
    }
}

/// Read one contiguous run of untouched `pack_leaves[run_start..run_end]` in a single
/// range GET, validate each leaf's Arrow IPC framing and schema header without Zstd
/// decompression, and append the raw compressed leaf bytes directly to `pack_writer`.
async fn copy_raw_leaf_run(
    leaf_reader: &FragBasePackLeafReader,
    run_leaves: &[pb::FragmentLeafPointer],
    start_off: u64,
    end_off: u64,
    pack_writer: &mut StreamingFragBasePackWriter<'_>,
    budget: &PrefixBudget,
) -> Result<()> {
    debug_assert!(!run_leaves.is_empty());
    let run_len = usize::try_from(end_off - start_off)
        .map_err(|_| Error::corrupt_file_named("manifest_lsm", "raw leaf run length overflow"))?;
    // Release any buffered dirty fragments before charging the raw compressed buffer.
    pack_writer.flush_buffered_leaf(budget).await?;
    budget.charge(run_len)?;
    let raw_run = match leaf_reader.read_raw_range(start_off, end_off).await {
        Ok(bytes) => bytes,
        Err(err) => {
            budget.release(run_len);
            return Err(err);
        }
    };
    COALESCED_RAW_READS.fetch_add(1, Ordering::Relaxed);
    for ptr in run_leaves {
        let rel_start = (ptr.offset - start_off) as usize;
        let rel_end = rel_start + ptr.length as usize;
        let raw_ipc = &raw_run[rel_start..rel_end];
        let num_entries = match inspect_raw_leaf_ipc_rows(raw_ipc, LeafSchemaKind::FragmentBase) {
            Ok(n) => n,
            Err(err) => {
                budget.release(run_len);
                return Err(err);
            }
        };
        if let Err(err) = pack_writer
            .push_raw_leaf(raw_ipc, ptr, num_entries, budget)
            .await
        {
            budget.release(run_len);
            return Err(err);
        }
        COPIED_LEAVES.fetch_add(1, Ordering::Relaxed);
        COPIED_BYTES.fetch_add(raw_ipc.len() as u64, Ordering::Relaxed);
    }
    drop(raw_run);
    budget.release(run_len);
    Ok(())
}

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
    base: Option<Fragment>,
    actions: Vec<pb::FragmentDeltaAction>,
    writer: &mut StreamingFragBasePackWriter<'_>,
    budget: &PrefixBudget,
) -> Result<()> {
    let mut cur = base;
    for act in actions {
        cur = apply_frag_action_to_state(cur, act)?;
    }
    if let Some(next) = cur {
        let charged = next.deep_size_of();
        budget.charge(charged)?;
        writer.push(next, charged, budget).await?;
    }
    Ok(())
}

async fn cleanup_staged_paths(object_store: &Storage, base_path: &Path, paths: &[String]) {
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

#[allow(clippy::too_many_arguments)]
async fn streaming_rewrite_frag_pack(
    object_store: &Storage,
    base_path: &Path,
    reader: &LsmManifestReader,
    snapshot_manifest: &Manifest,
    sb_base_id: Option<u32>,
    uses_stable_row_ids: bool,
    pack: &pb::FragmentBasePackRef,
    pack_leaves: &[pb::FragmentLeafPointer],
    parts: Vec<&pb::FragmentDeltaPackRef>,
    config: &LsmConfig,
    task_decode_budget: usize,
    in_full_drain: bool,
    task_staged: &mut Vec<String>,
) -> Result<Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>> {
    let budget = PrefixBudget::tracked(task_decode_budget, in_full_drain);

    let mut delta_futs = Vec::with_capacity(parts.len());
    for part in parts {
        delta_futs.push(reader.read_all_frag_delta_sst_with_budget(
            snapshot_manifest,
            sb_base_id,
            part,
            false,
            Some(&budget),
        ));
    }
    let delta_batches: Vec<Vec<pb::FragmentDeltaAction>> = stream::iter(delta_futs)
        .buffered(LSM_READ_CONCURRENCY)
        .try_collect()
        .await?;
    let mut pending_deltas: BTreeMap<u64, Vec<pb::FragmentDeltaAction>> = BTreeMap::new();
    for batch in delta_batches {
        for act in batch {
            pending_deltas.entry(act.fragment_id).or_default().push(act);
        }
    }

    let (leaf_reader, effective_base_id) = reader
        .open_frag_base_pack_leaf_reader(snapshot_manifest, sb_base_id, pack, pack_leaves.len())
        .await?;
    // Shallow-cloned packs with an inherited `effective_base_id` must decode and
    // materialize explicit `base_id`s onto their files rather than copying raw leaves.
    let can_copy = !config.disable_copy_unchanged_pages && effective_base_id.is_none();
    let min_leaf_fill = (config.leaf_entries / 2).max(1);
    let mut pack_writer = StreamingFragBasePackWriter::new(
        object_store,
        base_path,
        config.leaf_entries,
        config.sst_leaves,
        uses_stable_row_ids,
        task_decode_budget,
        Some(reader.cache()),
        Some(task_staged),
    );
    if can_copy {
        pack_writer = pack_writer.with_seed_dict(Arc::clone(leaf_reader.resolver()));
    }

    // Stream contiguous pack windows in large coalesced range GETs when page-copy is
    // enabled so even scattered dirty leaves (e.g. 25% dirty) cost ~1 pack GET instead
    // of 1 GET per leaf or per clean run. Dirty leaves decode in-memory from the window;
    // clean leaves copy raw compressed bytes with zero Zstd decompression.
    let mut idx = 0usize;
    while idx < pack_leaves.len() {
        if !can_copy {
            let leaf = &pack_leaves[idx];
            let frags = leaf_reader.read_leaf_fragments(leaf, &budget).await?;
            DECODED_LEAVES.fetch_add(1, Ordering::Relaxed);
            for mut frag in frags {
                inherit_fragment_base_id(&mut frag, effective_base_id);
                while let Some((&next_id, _)) = pending_deltas.first_key_value() {
                    if next_id >= frag.id {
                        break;
                    }
                    let (_, gap_acts) = pending_deltas.pop_first().unwrap();
                    apply_and_stream_frag(None, gap_acts, &mut pack_writer, &budget).await?;
                }
                let matching_acts = pending_deltas.remove(&frag.id).unwrap_or_default();
                apply_and_stream_frag(Some(frag), matching_acts, &mut pack_writer, &budget).await?;
            }
            idx += 1;
            continue;
        }

        // Build one contiguous byte window starting at `idx`, bounded by remaining budget.
        let win_start = idx;
        let start_off = pack_leaves[win_start].offset;
        let mut end_off = pack_leaves[win_start]
            .offset
            .checked_add(u64::from(pack_leaves[win_start].length))
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "leaf byte range overflow"))?;
        // Reserve half of remaining budget for decoding dirty leaves inside the window.
        let max_win_bytes = (budget.remaining() / 2).clamp(1, MAX_RAW_COPY_CHUNK_BYTES);
        let mut win_end = win_start + 1;
        while win_end < pack_leaves.len() {
            let next = &pack_leaves[win_end];
            if next.offset != end_off {
                break;
            }
            let next_end = next
                .offset
                .checked_add(u64::from(next.length))
                .ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "leaf byte range overflow")
                })?;
            if (next_end - start_off) as usize > max_win_bytes {
                break;
            }
            end_off = next_end;
            win_end += 1;
        }

        let win_len = usize::try_from(end_off - start_off).map_err(|_| {
            Error::corrupt_file_named("manifest_lsm", "raw leaf window length overflow")
        })?;
        // If even a single leaf's raw window exceeds remaining budget, fall back to
        // single-leaf streaming decode so budget accounting stays strictly per-leaf.
        if win_len > budget.remaining() {
            let leaf = &pack_leaves[idx];
            let frags = leaf_reader.read_leaf_fragments(leaf, &budget).await?;
            DECODED_LEAVES.fetch_add(1, Ordering::Relaxed);
            for mut frag in frags {
                inherit_fragment_base_id(&mut frag, effective_base_id);
                while let Some((&next_id, _)) = pending_deltas.first_key_value() {
                    if next_id >= frag.id {
                        break;
                    }
                    let (_, gap_acts) = pending_deltas.pop_first().unwrap();
                    apply_and_stream_frag(None, gap_acts, &mut pack_writer, &budget).await?;
                }
                let matching_acts = pending_deltas.remove(&frag.id).unwrap_or_default();
                apply_and_stream_frag(Some(frag), matching_acts, &mut pack_writer, &budget).await?;
            }
            idx += 1;
            continue;
        }

        budget.charge(win_len)?;
        let win_bytes = match leaf_reader.read_raw_range(start_off, end_off).await {
            Ok(bytes) => bytes,
            Err(err) => {
                budget.release(win_len);
                return Err(err);
            }
        };
        COALESCED_RAW_READS.fetch_add(1, Ordering::Relaxed);

        let window_res: Result<()> = async {
            for leaf in &pack_leaves[win_start..win_end] {
                let rel_start = (leaf.offset - start_off) as usize;
                let rel_end = rel_start + leaf.length as usize;
                let raw_ipc = &win_bytes[rel_start..rel_end];

                // Drain any gap deltas strictly before this leaf.
                while let Some((&next_id, _)) = pending_deltas.first_key_value() {
                    if next_id >= leaf.min_fragment_id {
                        break;
                    }
                    let (_, gap_acts) = pending_deltas.pop_first().unwrap();
                    apply_and_stream_frag(None, gap_acts, &mut pack_writer, &budget).await?;
                }

                let is_clean = pending_deltas
                    .range(leaf.min_fragment_id..=leaf.max_fragment_id)
                    .next()
                    .is_none();
                let buffered_len = pack_writer.cur_leaf_len();
                if is_clean && (buffered_len == 0 || buffered_len >= min_leaf_fill) {
                    let num_entries =
                        inspect_raw_leaf_ipc_rows(raw_ipc, LeafSchemaKind::FragmentBase)?;
                    pack_writer
                        .push_raw_leaf(raw_ipc, leaf, num_entries, &budget)
                        .await?;
                    COPIED_LEAVES.fetch_add(1, Ordering::Relaxed);
                    COPIED_BYTES.fetch_add(raw_ipc.len() as u64, Ordering::Relaxed);
                    continue;
                }

                // Decode this leaf directly from the prefetched window bytes (0 extra GETs).
                let frags = leaf_reader.decode_leaf_fragments_from_raw(raw_ipc, &budget)?;
                DECODED_LEAVES.fetch_add(1, Ordering::Relaxed);

                // If we decoded a clean neighbor only to absorb an underfilled buffered
                // partial leaf (`0 < buffered_len < min_leaf_fill`) and the combined count
                // exceeds `leaf_entries`, split evenly into two >=50%-full leaves so
                // `cur_leaf` ends empty and does NOT cascade into the remaining clean leaves.
                if is_clean && buffered_len > 0 && buffered_len + frags.len() > config.leaf_entries
                {
                    let total = buffered_len + frags.len();
                    let first_target = total / 2;
                    let take_for_first = first_target.saturating_sub(buffered_len);
                    let mut iter = frags.into_iter();
                    for mut frag in iter.by_ref().take(take_for_first) {
                        inherit_fragment_base_id(&mut frag, effective_base_id);
                        apply_and_stream_frag(Some(frag), Vec::new(), &mut pack_writer, &budget)
                            .await?;
                    }
                    pack_writer.flush_buffered_leaf(&budget).await?;
                    for mut frag in iter {
                        inherit_fragment_base_id(&mut frag, effective_base_id);
                        apply_and_stream_frag(Some(frag), Vec::new(), &mut pack_writer, &budget)
                            .await?;
                    }
                    pack_writer.flush_buffered_leaf(&budget).await?;
                    continue;
                }

                for mut frag in frags {
                    inherit_fragment_base_id(&mut frag, effective_base_id);
                    while let Some((&next_id, _)) = pending_deltas.first_key_value() {
                        if next_id >= frag.id {
                            break;
                        }
                        let (_, gap_acts) = pending_deltas.pop_first().unwrap();
                        apply_and_stream_frag(None, gap_acts, &mut pack_writer, &budget).await?;
                    }
                    let matching_acts = pending_deltas.remove(&frag.id).unwrap_or_default();
                    apply_and_stream_frag(Some(frag), matching_acts, &mut pack_writer, &budget)
                        .await?;
                }
            }
            Ok(())
        }
        .await;
        drop(win_bytes);
        budget.release(win_len);
        window_res?;
        idx = win_end;
    }

    pack_writer.clear_seed_dict();
    while let Some((_, gap_acts)) = pending_deltas.pop_first() {
        apply_and_stream_frag(None, gap_acts, &mut pack_writer, &budget).await?;
    }

    pack_writer.finish(&budget).await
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
    uses_stable_row_ids: bool,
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
    let min_leaf_fill = (config.leaf_entries / 2).max(1);
    let mut opened = Vec::with_capacity(sources.len());
    for &(pack, pack_leaves, parent_base) in sources {
        let (leaf_reader, effective_base_id) = reader
            .open_frag_base_pack_leaf_reader(
                snapshot_manifest,
                parent_base,
                pack,
                pack_leaves.len(),
            )
            .await?;
        opened.push((leaf_reader, effective_base_id, pack_leaves));
    }

    let total_input_leaves: usize = opened.iter().map(|(_, _, leaves)| leaves.len()).sum();
    let raw_copy_shrinks = total_input_leaves.div_ceil(config.sst_leaves.max(1)) < sources.len();
    // Only raw-copy during buddy coalescing when the source leaves themselves are already
    // well-filled (>= 50% of `leaf_entries`); sparse underfilled leaves must be repacked
    // so multi-round buddy coalescing converges to optimal pack counts.
    let leaves_are_dense = sources.iter().all(|(pack, pack_leaves, _)| {
        !pack_leaves.is_empty()
            && pack.num_entries >= (pack_leaves.len() as u64).saturating_mul(min_leaf_fill as u64)
    });
    let seed_dict = (!config.disable_copy_unchanged_pages && raw_copy_shrinks && leaves_are_dense)
        .then(|| {
            opened
                .iter()
                .find(|(_, eff, _)| eff.is_none())
                .map(|(lr, _, _)| Arc::clone(lr.resolver()))
        })
        .flatten();
    let mut pack_writer = StreamingFragBasePackWriter::new(
        object_store,
        base_path,
        config.leaf_entries,
        config.sst_leaves,
        uses_stable_row_ids,
        task_decode_budget,
        Some(reader.cache()),
        None,
    );
    if let Some(dict) = &seed_dict {
        pack_writer = pack_writer.with_seed_dict(Arc::clone(dict));
    }

    for (leaf_reader, effective_base_id, pack_leaves) in &opened {
        let source_can_copy = effective_base_id.is_none()
            && seed_dict
                .as_deref()
                .is_some_and(|seed| leaf_reader.resolver().matches_prefix(seed));
        let mut idx = 0usize;
        while idx < pack_leaves.len() {
            let leaf = &pack_leaves[idx];
            let buffered_ok =
                pack_writer.cur_leaf_len() == 0 || pack_writer.cur_leaf_len() >= min_leaf_fill;
            if source_can_copy && buffered_ok {
                let run_start = idx;
                let start_off = leaf.offset;
                let mut end_off =
                    leaf.offset
                        .checked_add(u64::from(leaf.length))
                        .ok_or_else(|| {
                            Error::corrupt_file_named("manifest_lsm", "leaf byte range overflow")
                        })?;
                let max_chunk = budget.remaining().clamp(1, MAX_RAW_COPY_CHUNK_BYTES);
                let mut run_end = idx + 1;
                while run_end < pack_leaves.len() {
                    let next = &pack_leaves[run_end];
                    if next.offset != end_off {
                        break;
                    }
                    let next_end =
                        next.offset
                            .checked_add(u64::from(next.length))
                            .ok_or_else(|| {
                                Error::corrupt_file_named(
                                    "manifest_lsm",
                                    "leaf byte range overflow",
                                )
                            })?;
                    if (next_end - start_off) as usize > max_chunk {
                        break;
                    }
                    end_off = next_end;
                    run_end += 1;
                }
                copy_raw_leaf_run(
                    leaf_reader,
                    &pack_leaves[run_start..run_end],
                    start_off,
                    end_off,
                    &mut pack_writer,
                    &budget,
                )
                .await?;
                idx = run_end;
                continue;
            }
            let frags = leaf_reader.read_leaf_fragments(leaf, &budget).await?;
            DECODED_LEAVES.fetch_add(1, Ordering::Relaxed);
            for mut frag in frags {
                inherit_fragment_base_id(&mut frag, *effective_base_id);
                let charged = frag.deep_size_of();
                budget.charge(charged)?;
                pack_writer.push(frag, charged, &budget).await?;
            }
            idx += 1;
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
    uses_stable_row_ids: bool,
    l2_packs: Vec<pb::FragmentBasePackRef>,
    l2_leaves: Vec<pb::FragmentLeafPointer>,
    l1_runs: Vec<pb::FragmentL1Run>,
    config: &LsmConfig,
    staged_paths: &mut Vec<String>,
) -> Result<(
    Vec<pb::FragmentBasePackRef>,
    Vec<pb::FragmentLeafPointer>,
    Vec<pb::FragmentL1Run>,
)> {
    let selected =
        select_frag_compaction_candidates(&l2_packs, &l1_runs, snapshot_manifest.version, config)?;
    if selected.is_empty() {
        return Ok((l2_packs, l2_leaves, l1_runs));
    }

    let mut rewrite_jobs: Vec<(usize, Vec<&pb::FragmentDeltaPackRef>, u64)> = Vec::new();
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
                rewrite_jobs.push((pack_idx, parts, c.cost_bytes));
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
    let max_est_task_decoded_bytes = rewrite_jobs
        .iter()
        .map(|(pack_idx, parts, _)| {
            estimate_streaming_rewrite_decoded_bytes(
                &l2_packs[*pack_idx],
                &leaves_by_pack[*pack_idx],
                parts,
            )
        })
        .max()
        .unwrap_or(0);
    let pack_concurrency = if rewrite_jobs.len() <= 1
        || max_est_task_decoded_bytes > (total_decode_budget / 2) as u64
    {
        1
    } else {
        2
    };
    let per_task_decode_budget = total_decode_budget / pack_concurrency;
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
    let mut pending_jobs: VecDeque<(usize, Vec<&pb::FragmentDeltaPackRef>, u64)> =
        rewrite_jobs.into_iter().collect();
    let mut serial_mode = pack_concurrency <= 1;
    while !pending_jobs.is_empty() {
        if !serial_mode && pending_jobs.len() >= 2 {
            let batch_len = pack_concurrency.min(pending_jobs.len());
            let mut batch = Vec::with_capacity(batch_len);
            for _ in 0..batch_len {
                if let Some(job) = pending_jobs.pop_front() {
                    batch.push(job);
                }
            }
            struct BatchOutcome<'a> {
                job: (usize, Vec<&'a pb::FragmentDeltaPackRef>, u64),
                result: Result<Vec<(pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>)>>,
                task_staged: Vec<String>,
            }
            let mut batch_futs = Vec::with_capacity(batch.len());
            for (i, parts, cost) in batch {
                let pack = pack_slots[i].as_ref().expect("pack slot present");
                let pack_leaves = leaves_by_pack[i].as_slice();
                let parts_clone = parts.clone();
                batch_futs.push(async move {
                    let mut task_staged = Vec::new();
                    let result = streaming_rewrite_frag_pack(
                        object_store,
                        base_path,
                        reader,
                        snapshot_manifest,
                        sb_base_id,
                        uses_stable_row_ids,
                        pack,
                        pack_leaves,
                        parts_clone,
                        config,
                        per_task_decode_budget,
                        in_full_drain,
                        &mut task_staged,
                    )
                    .await;
                    BatchOutcome {
                        job: (i, parts, cost),
                        result,
                        task_staged,
                    }
                });
            }
            let outcomes: Vec<BatchOutcome<'_>> = futures::future::join_all(batch_futs).await;

            if outcomes.iter().any(|o| {
                o.result
                    .as_ref()
                    .is_err_and(|e| !is_maintenance_required_error(e))
            }) {
                for o in &outcomes {
                    cleanup_staged_paths(object_store, base_path, &o.task_staged).await;
                }
                return Err(outcomes
                    .into_iter()
                    .find_map(|o| o.result.err().filter(|e| !is_maintenance_required_error(e)))
                    .expect("non-budget error present"));
            }

            let mut retry_jobs = Vec::new();
            for o in outcomes {
                match o.result {
                    Ok(emitted) => push_emitted_packs(emitted, staged_paths, &mut assembled),
                    Err(_budget_err) => {
                        cleanup_staged_paths(object_store, base_path, &o.task_staged).await;
                        retry_jobs.push(o.job);
                        serial_mode = true;
                    }
                }
            }
            for job in retry_jobs.into_iter().rev() {
                pending_jobs.push_front(job);
            }
        } else {
            let (i, parts, _cost) = pending_jobs.pop_front().expect("pending job present");
            let pack = pack_slots[i].as_ref().expect("pack slot present");
            let pack_leaves = leaves_by_pack[i].as_slice();
            let mut task_staged = Vec::new();
            match streaming_rewrite_frag_pack(
                object_store,
                base_path,
                reader,
                snapshot_manifest,
                sb_base_id,
                uses_stable_row_ids,
                pack,
                pack_leaves,
                parts,
                config,
                total_decode_budget,
                in_full_drain,
                &mut task_staged,
            )
            .await
            {
                Ok(emitted) => push_emitted_packs(emitted, staged_paths, &mut assembled),
                Err(err) => {
                    cleanup_staged_paths(object_store, base_path, &task_staged).await;
                    return Err(err);
                }
            }
        }
    }

    let mut made_coalesce_progress = false;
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
            uses_stable_row_ids,
            &sources,
            config,
            total_decode_budget,
            in_full_drain,
        )
        .await?
        {
            Some(emitted) => {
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
            uses_stable_row_ids,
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
    for mut run in l1_runs {
        run.partitions.retain(|p| {
            p.object
                .as_ref()
                .is_none_or(|o| !consumed_part_paths.contains_key(&o.relative_path))
        });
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
                    uses_stable_row_ids,
                    &sources,
                    config,
                    total_decode_budget,
                    in_full_drain,
                )
                .await?
                {
                    Some(emitted) => push_emitted_packs(emitted, staged_paths, &mut next_assembled),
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

    Ok((new_packs, new_leaves, remaining_l1))
}
