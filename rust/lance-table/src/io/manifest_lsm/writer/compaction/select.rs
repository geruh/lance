// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! L1 range classification, buddy-coalesce grouping, and selective L2
//! compaction candidate selection for Manifest LSM.

use std::collections::{BTreeMap, HashSet};

use lance_core::{Error, Result};

use crate::format::pb;

use super::super::{LsmConfig, MAINTENANCE_REQUIRED_PREFIX, maintenance_required_error};
use super::{MAX_L1_BYTES, MAX_L1_PARTITIONS, check_frag_run_budget};

pub(super) const MAX_COALESCE_PACK_BYTES: u64 = 256 * 1024;

pub(super) fn check_l1_merge_budget(total_l1_bytes: u64, config: &LsmConfig) -> Result<()> {
    if config.max_compaction_bytes > 0 && total_l1_bytes > config.max_compaction_bytes {
        return Err(maintenance_required_error(format!(
            "{MAINTENANCE_REQUIRED_PREFIX}, compaction budget {} bytes is smaller than L1 merge unit ({total_l1_bytes} bytes). Increase max_compaction_bytes or drain with CompactionPolicy::FullDrain.",
            config.max_compaction_bytes
        )));
    }
    Ok(())
}

pub(super) fn check_frag_compaction_budget(
    l2_packs: &[pb::FragmentBasePackRef],
    runs: &[pb::FragmentL1Run],
    snapshot_version: u64,
    config: &LsmConfig,
) -> Result<()> {
    let pre_selected = select_frag_compaction_candidates(l2_packs, runs, snapshot_version, config)?;
    if !config.is_full_drain() {
        if !pre_selected.is_empty() {
            let remaining_l1 = remaining_l1_after_selection(runs, &pre_selected);
            check_frag_run_budget(&remaining_l1, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
        } else if runs.len() >= config.max_l1_runs.max(2) {
            check_l1_merge_budget(total_frag_l1_run_bytes(runs), config)?;
        } else {
            check_frag_run_budget(runs, MAX_L1_PARTITIONS, MAX_L1_BYTES)?;
        }
    }
    Ok(())
}

pub(super) fn total_frag_l1_run_bytes(runs: &[pb::FragmentL1Run]) -> u64 {
    runs.iter()
        .flat_map(|r| &r.partitions)
        .filter_map(|p| p.object.as_ref())
        .fold(0u64, |acc, o| acc.saturating_add(o.file_size_bytes))
}

pub(super) fn total_idx_l1_run_bytes(runs: &[pb::IndexL1Run]) -> u64 {
    runs.iter()
        .flat_map(|r| &r.partitions)
        .filter_map(|p| p.object.as_ref())
        .fold(0u64, |acc, o| acc.saturating_add(o.file_size_bytes))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum RangeKey {
    Pack(usize),
    Gap(usize),
}

#[derive(Debug)]
pub(super) struct RangeStats<'a> {
    pub(super) key: RangeKey,
    pub(super) base_bytes: u64,
    pub(super) overlap_bytes: u64,
    pub(super) oldest_min_seq: u64,
    pub(super) total_entries: u64,
    parts: Vec<&'a pb::FragmentDeltaPackRef>,
}

pub(super) fn classify_l1_part(
    l2_packs: &[pb::FragmentBasePackRef],
    part: &pb::FragmentDeltaPackRef,
) -> (RangeKey, u64) {
    let pos = l2_packs.partition_point(|p| p.max_fragment_id < part.min_fragment_id);
    if let Some(pack) = l2_packs.get(pos)
        && part.max_fragment_id >= pack.min_fragment_id
    {
        let base = pack.object.as_ref().map_or(1, |o| o.file_size_bytes).max(1);
        (RangeKey::Pack(pos), base)
    } else {
        (RangeKey::Gap(pos), 0)
    }
}

pub(super) fn classify_l1_ranges<'a>(
    l2_packs: &[pb::FragmentBasePackRef],
    l1_runs: &'a [pb::FragmentL1Run],
) -> Result<Vec<RangeStats<'a>>> {
    let mut by_key: BTreeMap<RangeKey, RangeStats<'a>> = BTreeMap::new();

    for run in l1_runs {
        for part in &run.partitions {
            let (key, base_bytes) = classify_l1_part(l2_packs, part);
            if let RangeKey::Pack(pos) = key {
                let pack = &l2_packs[pos];
                if part.min_fragment_id < pack.min_fragment_id
                    || part.max_fragment_id > pack.max_fragment_id
                {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "L1 partition crosses an L2 pack boundary",
                    ));
                }
            }
            let object = part
                .object
                .as_ref()
                .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "Missing L1 partition"))?;
            let entry = by_key.entry(key).or_insert_with(|| RangeStats {
                key,
                base_bytes,
                overlap_bytes: 0,
                oldest_min_seq: u64::MAX,
                total_entries: 0,
                parts: Vec::new(),
            });
            entry.overlap_bytes = entry
                .overlap_bytes
                .checked_add(object.file_size_bytes)
                .ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "L1 overlap size overflow")
                })?;
            entry.total_entries = entry
                .total_entries
                .checked_add(part.num_entries)
                .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "L1 gap size overflow"))?;
            entry.oldest_min_seq = entry.oldest_min_seq.min(run.min_seq);
            entry.parts.push(part);
        }
    }

    Ok(by_key.into_values().collect())
}

pub(super) fn is_pack_size_eligible(pack: &pb::FragmentBasePackRef, config: &LsmConfig) -> bool {
    config.min_l2_pack_fill_ratio > 0.0
        && pack
            .object
            .as_ref()
            .is_some_and(|obj| obj.file_size_bytes < MAX_COALESCE_PACK_BYTES)
}

pub(super) fn is_pack_underfilled(pack: &pb::FragmentBasePackRef, config: &LsmConfig) -> bool {
    if !is_pack_size_eligible(pack, config) {
        return false;
    }
    let threshold = (config.target_pack_entries() as f64) * config.min_l2_pack_fill_ratio;
    (pack.num_entries as f64) <= threshold
}

pub(super) fn is_coalesce_candidate(pack: &pb::FragmentBasePackRef, config: &LsmConfig) -> bool {
    is_pack_size_eligible(pack, config) && pack.num_entries < config.target_pack_entries() as u64
}

pub(super) fn buddy_class(entries: u64) -> u32 {
    63 - entries.max(1).leading_zeros()
}

pub(super) fn blocked_packs_for_coalesce(
    l2_packs: &[pb::FragmentBasePackRef],
    l1_runs: &[pb::FragmentL1Run],
) -> (HashSet<usize>, HashSet<usize>) {
    let mut blocked_packs = HashSet::new();
    let mut blocked_gaps = HashSet::new();
    for run in l1_runs {
        for part in &run.partitions {
            match classify_l1_part(l2_packs, part).0 {
                RangeKey::Pack(pos) => {
                    blocked_packs.insert(pos);
                }
                RangeKey::Gap(pos) => {
                    blocked_gaps.insert(pos);
                }
            }
        }
    }
    (blocked_packs, blocked_gaps)
}

pub(super) fn find_coalesce_groups(
    l2_packs: &[pb::FragmentBasePackRef],
    blocked_packs: &HashSet<usize>,
    blocked_gaps: &HashSet<usize>,
    config: &LsmConfig,
) -> Vec<Vec<usize>> {
    if config.min_l2_pack_fill_ratio <= 0.0 || l2_packs.len() < 2 {
        return Vec::new();
    }
    let target = config.target_pack_entries() as u64;
    let mut groups = Vec::new();
    let mut i = 0usize;
    while i < l2_packs.len() {
        if blocked_packs.contains(&i) || !is_coalesce_candidate(&l2_packs[i], config) {
            i += 1;
            continue;
        }
        let mut stack: Vec<(Vec<usize>, u64)> = vec![(vec![i], l2_packs[i].num_entries)];
        let mut j = i + 1;
        while j < l2_packs.len() {
            if blocked_gaps.contains(&j)
                || blocked_packs.contains(&j)
                || !is_coalesce_candidate(&l2_packs[j], config)
            {
                break;
            }
            stack.push((vec![j], l2_packs[j].num_entries));
            while stack.len() >= 2 {
                let len = stack.len();
                let a = stack[len - 2].1;
                let b = stack[len - 1].1;
                if buddy_class(a) == buddy_class(b) && a.saturating_add(b) <= target {
                    let (right_ids, right_n) = stack.pop().unwrap();
                    let left = stack.last_mut().unwrap();
                    left.0.extend(right_ids);
                    left.1 = left.1.saturating_add(right_n);
                } else {
                    break;
                }
            }
            j += 1;
        }
        for (ids, _) in stack {
            if ids.len() >= 2 {
                groups.push(ids);
            }
        }
        i = j;
    }
    groups
}

pub(super) enum FragWorkKind<'a> {
    Pack {
        pack_idx: usize,
        parts: Vec<&'a pb::FragmentDeltaPackRef>,
    },
    Gap {
        parts: Vec<&'a pb::FragmentDeltaPackRef>,
    },
    Coalesce {
        pack_indices: Vec<usize>,
    },
}

pub(super) struct FragCompactionCandidate<'a> {
    pub(super) cost_bytes: u64,
    priority: (u8, u64, u64),
    pub(super) kind: FragWorkKind<'a>,
}

pub(super) fn select_frag_compaction_candidates<'a>(
    l2_packs: &[pb::FragmentBasePackRef],
    l1_runs: &'a [pb::FragmentL1Run],
    snapshot_version: u64,
    config: &LsmConfig,
) -> Result<Vec<FragCompactionCandidate<'a>>> {
    let ranges = if l1_runs.is_empty() {
        Vec::new()
    } else {
        classify_l1_ranges(l2_packs, l1_runs)?
    };

    let mut candidates = Vec::new();
    let mut blocked_packs = HashSet::new();
    let mut blocked_gaps = HashSet::new();

    for range in &ranges {
        let aged = config.max_pending_age_versions > 0
            && snapshot_version.saturating_sub(range.oldest_min_seq)
                >= config.max_pending_age_versions;
        match range.key {
            RangeKey::Pack(i) => {
                blocked_packs.insert(i);
                let ratio = (range.overlap_bytes as f64) / (range.base_bytes.max(1) as f64);
                let eligible = range.overlap_bytes != 0
                    && (config.is_full_drain() || ratio >= config.l2_rewrite_ratio || aged);
                if eligible {
                    let cost = range.base_bytes.saturating_add(range.overlap_bytes);
                    let priority = if aged {
                        (0, range.oldest_min_seq, 0)
                    } else {
                        (
                            1,
                            u64::MAX - (ratio * 1_000_000.0) as u64,
                            range.oldest_min_seq,
                        )
                    };
                    candidates.push(FragCompactionCandidate {
                        cost_bytes: cost,
                        priority,
                        kind: FragWorkKind::Pack {
                            pack_idx: i,
                            parts: range.parts.clone(),
                        },
                    });
                }
            }
            RangeKey::Gap(pos) => {
                blocked_gaps.insert(pos);
                let eligible = l2_packs.is_empty()
                    || config.is_full_drain()
                    || range.total_entries >= config.leaf_entries as u64
                    || aged;
                if eligible {
                    let priority = if aged {
                        (0, range.oldest_min_seq, 0)
                    } else {
                        (2, u64::MAX - range.total_entries, range.oldest_min_seq)
                    };
                    candidates.push(FragCompactionCandidate {
                        cost_bytes: range.overlap_bytes,
                        priority,
                        kind: FragWorkKind::Gap {
                            parts: range.parts.clone(),
                        },
                    });
                }
            }
        }
    }

    for group in find_coalesce_groups(l2_packs, &blocked_packs, &blocked_gaps, config) {
        let cost: u64 = group
            .iter()
            .filter_map(|&idx| l2_packs[idx].object.as_ref())
            .fold(0u64, |acc, o| acc.saturating_add(o.file_size_bytes));
        candidates.push(FragCompactionCandidate {
            cost_bytes: cost,
            priority: (3, cost, group[0] as u64),
            kind: FragWorkKind::Coalesce {
                pack_indices: group,
            },
        });
    }

    if candidates.is_empty() {
        return Ok(Vec::new());
    }

    candidates.sort_by_key(|c| c.priority);

    let step_budget = if config.is_full_drain() || config.max_compaction_bytes == 0 {
        None
    } else {
        Some(config.max_compaction_bytes)
    };
    if let Some(limit) = step_budget {
        let min_cost = candidates.iter().map(|c| c.cost_bytes).min().unwrap_or(0);
        let mut used = 0u64;
        let mut selected = Vec::new();
        for c in candidates {
            if used.saturating_add(c.cost_bytes) <= limit {
                used = used.saturating_add(c.cost_bytes);
                selected.push(c);
            }
        }
        if selected.is_empty() {
            return Err(maintenance_required_error(format!(
                "{MAINTENANCE_REQUIRED_PREFIX}, compaction budget {limit} bytes is smaller than minimum work unit ({min_cost} bytes). Increase max_compaction_bytes or drain with CompactionPolicy::FullDrain."
            )));
        }
        Ok(selected)
    } else {
        Ok(candidates)
    }
}

pub(super) fn remaining_l1_after_selection(
    l1_runs: &[pb::FragmentL1Run],
    selected: &[FragCompactionCandidate<'_>],
) -> Vec<pb::FragmentL1Run> {
    let mut consumed = HashSet::new();
    for c in selected {
        match &c.kind {
            FragWorkKind::Pack { pack_idx, parts } => {
                debug_assert!(*pack_idx < usize::MAX);
                for p in parts {
                    if let Some(o) = &p.object {
                        consumed.insert(o.relative_path.as_str());
                    }
                }
            }
            FragWorkKind::Gap { parts } => {
                for p in parts {
                    if let Some(o) = &p.object {
                        consumed.insert(o.relative_path.as_str());
                    }
                }
            }
            FragWorkKind::Coalesce { pack_indices } => {
                debug_assert!(pack_indices.len() >= 2);
            }
        }
    }
    l1_runs
        .iter()
        .filter_map(|run| {
            let partitions: Vec<pb::FragmentDeltaPackRef> = run
                .partitions
                .iter()
                .filter(|p| {
                    p.object
                        .as_ref()
                        .is_none_or(|o| !consumed.contains(o.relative_path.as_str()))
                })
                .cloned()
                .collect();
            (!partitions.is_empty()).then_some(pb::FragmentL1Run {
                min_seq: run.min_seq,
                max_seq: run.max_seq,
                partitions,
            })
        })
        .collect()
}
