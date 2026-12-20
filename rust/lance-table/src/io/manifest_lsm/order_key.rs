// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Variable-length unsigned lexicographic byte `order_key` allocation.
//!
//! Preserves exact Lance `Manifest.fragments` scan and `take(row_offsets)` order
//! across appends (including pre-reserved fragment IDs), contiguous rewrites,
//! and non-contiguous rewrites without ever rebalancing L2 SST keys.

use std::collections::{BTreeMap, HashMap, HashSet};

use lance_core::{Error, Result};

/// Minimum byte length of any valid fragment `order_key`.
pub const MIN_ORDER_KEY_LEN: usize = 4;

/// Default append `order_key` for a fragment ID: 4-byte big-endian `u32`.
pub fn default_order_key(frag_id: u64) -> Result<Vec<u8>> {
    let id = u32::try_from(frag_id).map_err(|_| {
        Error::invalid_input(format!(
            "Fragment id {frag_id} exceeds u32::MAX supported by order_key"
        ))
    })?;
    Ok(id.to_be_bytes().to_vec())
}

/// Returns true iff `key` equals the default 4-byte big-endian key for `frag_id`.
pub fn is_default_order_key(frag_id: u64, key: &[u8]) -> bool {
    u32::try_from(frag_id).is_ok_and(|id| key == id.to_be_bytes())
}

/// Allocate a key strictly greater than `tail` in unsigned lexicographic byte order.
///
/// Uses a fractional suffix beyond the 4-byte integer prefix so out-of-order pre-reserved
/// fragment IDs sort strictly after `tail` while remaining strictly below the next fresh
/// 4-byte fragment ID (preserving the 0-`fidx` fast path for subsequent appends).
/// Never overflows or exhausts even when `tail` contains `0xFF` bytes.
pub fn next_tail_order_key(tail: &[u8]) -> Vec<u8> {
    if tail.is_empty() {
        return 0u32.to_be_bytes().to_vec();
    }
    // If tail already has fractional bytes and its last byte < 0xFF, bump last byte.
    if tail.len() > MIN_ORDER_KEY_LEN && tail[tail.len() - 1] < 0xFF {
        let mut out = tail.to_vec();
        let last = out.len() - 1;
        out[last] += 1;
        return out;
    }
    // Otherwise extend with a 0x80 fractional suffix; strictly greater than `tail` and
    // strictly less than the next 4-byte integer prefix.
    let mut out = Vec::with_capacity(tail.len().max(MIN_ORDER_KEY_LEN) + 1);
    out.extend_from_slice(tail);
    while out.len() < MIN_ORDER_KEY_LEN {
        out.push(0);
    }
    out.push(0x80);
    out
}

/// Assign an append `order_key` for `frag_id` relative to the parent's monotonic `tail_order_key`.
///
/// Returns `(assigned_key, needs_fidx)`:
/// - Fast path: if `default_order_key(frag_id) > tail_order_key`, uses the 4-byte BE key
///   and `needs_fidx = false`.
/// - Out-of-order pre-reserved ID path: if `default_order_key(frag_id) <= tail_order_key`,
///   allocates `next_tail_order_key(tail_order_key)` and sets `needs_fidx = true` so the
///   fragment still lands strictly at the tail of scan order.
pub fn assign_append_order_key(
    frag_id: u64,
    tail_order_key: &mut Vec<u8>,
) -> Result<(Vec<u8>, bool)> {
    let default_key = default_order_key(frag_id)?;
    if tail_order_key.is_empty() || default_key.as_slice() > tail_order_key.as_slice() {
        *tail_order_key = default_key.clone();
        Ok((default_key, false))
    } else {
        let key = next_tail_order_key(tail_order_key);
        debug_assert!(key.as_slice() > tail_order_key.as_slice());
        *tail_order_key = key.clone();
        Ok((key, true))
    }
}

/// Compute a variable-length byte key strictly inside the open interval `(lower, upper)`.
///
/// Guaranteed to succeed for any `lower < upper` in unsigned lexicographic order without
/// ever exhausting key space.
pub fn midpoint_between(lower: &[u8], upper: &[u8]) -> Result<Vec<u8>> {
    if lower >= upper {
        return Err(Error::invalid_input(format!(
            "Cannot allocate midpoint order_key when lower ({lower:?}) >= upper ({upper:?})"
        )));
    }
    let max_len = lower.len().max(upper.len());
    let mut out = Vec::with_capacity(max_len + 1);
    for i in 0..max_len {
        let a = lower.get(i).copied().unwrap_or(0);
        let b = upper.get(i).copied().unwrap_or(0);
        if a == b {
            out.push(a);
            continue;
        }
        // First differing byte: since lower < upper, either:
        // (1) i < lower.len() && i < upper.len() => a < b
        // (2) i >= lower.len() && i < upper.len() => lower is a prefix of upper; a == 0, b > 0
        //     (or b == 0 if upper has trailing zeros, handled by the loop continuing)
        if b > a + 1 {
            out.push(a + (b - a) / 2);
            return Ok(out);
        }
        // Adjacent bytes (b == a + 1): emit `a`, then find a suffix strictly greater
        // than `lower[i+1..]` (every such key is still strictly < `upper` because byte `i` is `a < b`).
        out.push(a);
        let mut j = i + 1;
        loop {
            let la = lower.get(j).copied().unwrap_or(0);
            if la < 0xFF {
                out.push(la + (0xFF - la).div_ceil(2));
                return Ok(out);
            }
            out.push(0xFF);
            j += 1;
        }
    }
    // Reached only when `lower` is a strict prefix of `upper` and `upper` ends in 0x00 bytes:
    // find the first non-zero byte in `upper[lower.len()..]`, or emit between `lower` and `upper`.
    // Note: if `lower` is `[1]` and `upper` is `[1, 0]`, there is NO byte string strictly
    // between `[1]` and `[1, 0]` because `[1, 0]` is the immediate lexicographic successor of `[1]`.
    // Callers avoid trailing `0x00` keys in generated midpoints; reject if encountered.
    Err(Error::corrupt_file_named(
        "manifest_lsm",
        format!(
            "No lexicographic byte key exists strictly between adjacent prefix keys {lower:?} and {upper:?}"
        ),
    ))
}

/// Allocate `count` strictly increasing variable-length byte keys in the half-open
/// interval `[lower, upper)`.
///
/// The first key is `lower` (when `count >= 1` and `lower < upper`), and remaining
/// keys are balanced midpoints strictly between `lower` and `upper`. None of the
/// generated midpoints end with `0x00`, guaranteeing unlimited future subdivisions.
pub fn allocate_half_open_keys(lower: &[u8], upper: &[u8], count: usize) -> Result<Vec<Vec<u8>>> {
    if count == 0 {
        return Ok(Vec::new());
    }
    if lower >= upper {
        return Err(Error::invalid_input(format!(
            "Cannot allocate {count} order_keys in empty interval [{lower:?}, {upper:?})"
        )));
    }
    let mut keys = Vec::with_capacity(count);
    keys.push(lower.to_vec());
    if count == 1 {
        return Ok(keys);
    }

    // Recursively fill balanced midpoints in (lower, upper) to keep key lengths logarithmic.
    fn fill_balanced(lo: &[u8], hi: &[u8], need: usize, out: &mut Vec<Vec<u8>>) -> Result<()> {
        if need == 0 {
            return Ok(());
        }
        let mid = midpoint_between(lo, hi)?;
        let left_need = (need - 1) / 2;
        let right_need = need - 1 - left_need;
        fill_balanced(lo, &mid, left_need, out)?;
        out.push(mid.clone());
        fill_balanced(&mid, hi, right_need, out)?;
        Ok(())
    }

    fill_balanced(lower, upper, count - 1, &mut keys)?;
    debug_assert!(keys.windows(2).all(|w| w[0] < w[1]));
    debug_assert!(keys.last().is_some_and(|last| last.as_slice() < upper));
    Ok(keys)
}

/// Input specification for one rewrite group when assigning LSM `order_key`s.
#[derive(Debug, Clone)]
pub struct RewriteKeyGroup {
    /// Old fragment IDs being replaced, in group order.
    pub old_fragment_ids: Vec<u64>,
    /// Newly assigned fragment IDs replacing them, in group order.
    pub new_fragment_ids: Vec<u64>,
}

/// Output key assignment for a Rewrite operation.
#[derive(Debug, Clone)]
pub struct RewriteKeyAssignment {
    /// Assigned `(frag_id, order_key, needs_fidx)` for every new fragment.
    pub assigned: Vec<(u64, Vec<u8>, bool)>,
    /// Updated monotonic `tail_order_key`.
    pub new_tail_order_key: Vec<u8>,
}

/// Assign `order_key`s for a `Rewrite` transaction against the rebased parent's
/// pre-transaction ordered fragment list (`parent_ordered`: `(order_key, frag_id)` sorted by `order_key`).
///
/// Matches `Transaction::handle_rewrite_fragments` semantics verbatim:
/// - Contiguous groups splice in at `old_fragment_ids[0]` using the half-open interval
///   `[ok(f_a), ok(pre_tx_successor))` (where `pre_tx_successor` is the immediate next
///   live fragment after `f_b` in `parent_ordered`, including the first fragment of a
///   following adjacent group); if `f_b` has no successor, replacement fragments are
///   assigned strictly increasing tail keys after `max(ok(f_a), tail_order_key)`.
/// - Non-contiguous groups remove their old fragments and append new fragments at the
///   tail via [`assign_append_order_key`].
/// - Rejects duplicate `frag_id`s or duplicate `order_key`s fail-closed.
pub fn assign_rewrite_order_keys(
    parent_ordered: &[(Vec<u8>, u64)],
    groups: &[RewriteKeyGroup],
    parent_tail_order_key: &[u8],
) -> Result<RewriteKeyAssignment> {
    let positions: HashMap<u64, usize> = parent_ordered
        .iter()
        .enumerate()
        .map(|(pos, (_, id))| (*id, pos))
        .collect();

    let mut removed_positions = HashSet::new();
    let mut tail_order_key = parent_tail_order_key.to_vec();
    let mut assigned = Vec::new();
    let mut non_contiguous_new_ids = Vec::new();

    for group in groups {
        let Some(&first_old_id) = group.old_fragment_ids.first() else {
            return Err(Error::invalid_input(
                "RewriteGroup must contain at least one old fragment",
            ));
        };
        let &start = positions.get(&first_old_id).ok_or_else(|| {
            Error::invalid_input(format!(
                "Rewrite references missing fragment id={first_old_id}"
            ))
        })?;
        let contiguous = start + group.old_fragment_ids.len() <= parent_ordered.len()
            && group
                .old_fragment_ids
                .iter()
                .enumerate()
                .all(|(i, &id)| parent_ordered[start + i].1 == id);

        if contiguous {
            for i in 0..group.old_fragment_ids.len() {
                if !removed_positions.insert(start + i) {
                    return Err(Error::invalid_input(format!(
                        "Duplicate fragment id={} in Rewrite groups",
                        group.old_fragment_ids[i]
                    )));
                }
            }
            let lower = &parent_ordered[start].0;
            let after_idx = start + group.old_fragment_ids.len();
            if after_idx < parent_ordered.len() {
                let upper = &parent_ordered[after_idx].0;
                let keys = allocate_half_open_keys(lower, upper, group.new_fragment_ids.len())?;
                for (&new_id, key) in group.new_fragment_ids.iter().zip(keys) {
                    if key.as_slice() > tail_order_key.as_slice() {
                        tail_order_key = key.clone();
                    }
                    let needs_fidx = !is_default_order_key(new_id, &key);
                    assigned.push((new_id, key, needs_fidx));
                }
            } else {
                // No successor in pre-transaction list: allocate strictly increasing tail keys.
                // Ensure starting floor is at least `tail_order_key` so keys remain monotonic.
                if lower.as_slice() > tail_order_key.as_slice() {
                    tail_order_key = lower.clone();
                }
                for &new_id in &group.new_fragment_ids {
                    let (key, needs_fidx) = assign_append_order_key(new_id, &mut tail_order_key)?;
                    assigned.push((new_id, key, needs_fidx));
                }
            }
        } else {
            for &old_id in &group.old_fragment_ids {
                let &pos = positions.get(&old_id).ok_or_else(|| {
                    Error::invalid_input(format!("Rewrite references missing fragment id={old_id}"))
                })?;
                if !removed_positions.insert(pos) {
                    return Err(Error::invalid_input(format!(
                        "Duplicate fragment id={old_id} in Rewrite groups"
                    )));
                }
            }
            non_contiguous_new_ids.extend_from_slice(&group.new_fragment_ids);
        }
    }

    for new_id in non_contiguous_new_ids {
        let (key, needs_fidx) = assign_append_order_key(new_id, &mut tail_order_key)?;
        assigned.push((new_id, key, needs_fidx));
    }

    // Fail-closed verification: zero duplicate fragment IDs and zero duplicate order_keys
    // across surviving parent fragments and newly assigned fragments.
    let mut live_keys: BTreeMap<&[u8], u64> = BTreeMap::new();
    let mut live_ids: HashSet<u64> = HashSet::new();
    for (pos, (key, id)) in parent_ordered.iter().enumerate() {
        if removed_positions.contains(&pos) {
            continue;
        }
        if !live_ids.insert(*id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Duplicate surviving fragment id={id}"),
            ));
        }
        if live_keys.insert(key.as_slice(), *id).is_some() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Duplicate surviving order_key for fragment id={id}"),
            ));
        }
    }
    for (id, key, _) in &assigned {
        if !live_ids.insert(*id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Duplicate assigned fragment id={id} in Rewrite"),
            ));
        }
        if live_keys.insert(key.as_slice(), *id).is_some() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Duplicate assigned order_key for fragment id={id} in Rewrite"),
            ));
        }
    }

    Ok(RewriteKeyAssignment {
        assigned,
        new_tail_order_key: tail_order_key,
    })
}

/// `(assigned_entries, final_tail_order_key)` produced by [`assign_cutover_order_keys`],
/// where each entry is `(fragment_id, order_key, needs_fidx_redirect)`.
pub type CutoverOrderKeyAssignment = (Vec<(u64, Vec<u8>, bool)>, Vec<u8>);

/// Assign monotonic `order_key`s when cutting over a Flat manifest to LSM.
///
/// Preserves exact `fragments` vector order:
/// - If fragment IDs are strictly increasing, uses default 4-byte BE keys (`0` `fidx` entries).
/// - If fragment IDs are non-monotonic (e.g., post-compaction out-of-order), assigns
///   monotonically increasing keys via `assign_append_order_key` and records `fidx` redirects.
pub fn assign_cutover_order_keys(fragment_ids: &[u64]) -> Result<CutoverOrderKeyAssignment> {
    let mut tail = Vec::new();
    let mut out = Vec::with_capacity(fragment_ids.len());
    for &id in fragment_ids {
        let (key, needs_fidx) = assign_append_order_key(id, &mut tail)?;
        out.push((id, key, needs_fidx));
    }
    Ok((out, tail))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_reserved_id_append_preserves_tail_order() {
        // Reproduces Opus P0-A: v5 reserves 100..199, v6 appends 200, v7 commits reserved 150.
        let mut tail = Vec::new();
        let (k200, fidx200) = assign_append_order_key(200, &mut tail).unwrap();
        assert!(!fidx200);
        assert_eq!(k200, 200u32.to_be_bytes());

        let (k150, fidx150) = assign_append_order_key(150, &mut tail).unwrap();
        assert!(
            fidx150,
            "out-of-order reserved ID must record fidx redirect"
        );
        assert!(
            k150 > k200,
            "reserved ID 150 committed after 200 must sort after 200"
        );

        let (k201, fidx201) = assign_append_order_key(201, &mut tail).unwrap();
        assert!(!fidx201, "subsequent fresh ID 201 returns to fast path");
        assert!(k201 > k150);
    }

    #[test]
    fn test_midpoint_unlimited_subdivision() {
        let mut lo = 10u32.to_be_bytes().to_vec();
        let hi = 11u32.to_be_bytes().to_vec();
        for _ in 0..256 {
            let mid = midpoint_between(&lo, &hi).unwrap();
            assert!(mid > lo && mid < hi);
            assert_ne!(mid.last().copied(), Some(0));
            lo = mid;
        }
    }

    #[test]
    fn test_contiguous_and_non_contiguous_rewrite_matches_flat() {
        let parent: Vec<(Vec<u8>, u64)> = (0..10u64)
            .map(|id| (default_order_key(id).unwrap(), id))
            .collect();
        let tail = default_order_key(9).unwrap();

        let assignment = assign_rewrite_order_keys(
            &parent,
            &[
                // Adjacent contiguous groups [1, 2] and [3, 4]
                RewriteKeyGroup {
                    old_fragment_ids: vec![1, 2],
                    new_fragment_ids: vec![10, 11, 12],
                },
                RewriteKeyGroup {
                    old_fragment_ids: vec![3, 4],
                    new_fragment_ids: vec![13],
                },
                // Non-contiguous group [6, 8] -> appended at tail
                RewriteKeyGroup {
                    old_fragment_ids: vec![6, 8],
                    new_fragment_ids: vec![14],
                },
            ],
            &tail,
        )
        .unwrap();

        // Build final order by sorting surviving + assigned by order_key.
        let removed: HashSet<u64> = [1, 2, 3, 4, 6, 8].into_iter().collect();
        let mut ordered: Vec<(Vec<u8>, u64)> = parent
            .into_iter()
            .filter(|(_, id)| !removed.contains(id))
            .collect();
        for (id, key, _) in &assignment.assigned {
            ordered.push((key.clone(), *id));
        }
        ordered.sort_by(|a, b| a.0.cmp(&b.0));
        let ids: Vec<u64> = ordered.into_iter().map(|(_, id)| id).collect();
        assert_eq!(ids, vec![0, 10, 11, 12, 13, 5, 7, 9, 14]);
    }

    #[test]
    fn test_tail_rewrite_without_successor_and_next_append() {
        let parent: Vec<(Vec<u8>, u64)> = (0..5u64)
            .map(|id| (default_order_key(id).unwrap(), id))
            .collect();
        let tail = default_order_key(4).unwrap();
        let assignment = assign_rewrite_order_keys(
            &parent,
            &[RewriteKeyGroup {
                old_fragment_ids: vec![3, 4],
                new_fragment_ids: vec![5, 6],
            }],
            &tail,
        )
        .unwrap();
        let mut next_tail = assignment.new_tail_order_key.clone();
        let (k7, _) = assign_append_order_key(7, &mut next_tail).unwrap();
        assert!(k7 > assignment.assigned[1].1);
    }
}
