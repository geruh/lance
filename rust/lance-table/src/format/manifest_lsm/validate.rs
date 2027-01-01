// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Wire-level validation for Manifest LSM superblocks, domain roots, and L0 tails.

use std::collections::HashSet;

use lance_core::{Error, Result};
use roaring::RoaringBitmap;

use super::{
    MetaObjectKind, SST_TRAILER_SIZE_BYTES, decode_roaring_bitmap_strict, validate_index_key,
    validate_relative_object_ref,
};
use crate::format::pb;

fn validate_footer_size(footer_size_bytes: u32, file_size_bytes: u64, label: &str) -> Result<()> {
    if footer_size_bytes < SST_TRAILER_SIZE_BYTES || u64::from(footer_size_bytes) >= file_size_bytes
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has invalid footer_size_bytes {footer_size_bytes} for file_size_bytes {file_size_bytes}"
            ),
        ));
    }
    Ok(())
}

impl pb::fragment_delta_action::PatchDataFiles {
    pub(crate) fn validate(&self, id: u64, visible_delta: i64) -> Result<()> {
        if self.files.is_empty() || (self.deletion.is_none() && visible_delta != 0) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Invalid patch_data_files for fragment {id}: {} files, visible_rows_delta {visible_delta}",
                    self.files.len()
                ),
            ));
        }
        let mut previous = None;
        for entry in &self.files {
            if previous.is_some_and(|p| p >= entry.position)
                || entry
                    .file
                    .as_ref()
                    .is_none_or(|file| file.path.is_empty() || file.file_size_bytes == 0)
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {id} file position {} must increase and carry a nonempty path and recorded file_size_bytes",
                        entry.position
                    ),
                ));
            }
            previous = Some(entry.position);
        }
        Ok(())
    }
}

/// Validate a [`pb::FragmentBasePackRef`] wire entry.
pub fn validate_fragment_base_pack_ref(
    pack: &pb::FragmentBasePackRef,
    max_fragment_id: Option<u32>,
    label: &str,
) -> Result<()> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is missing object reference"),
        )
    })?;
    validate_relative_object_ref(obj, Some(MetaObjectKind::Sst), label)?;
    validate_footer_size(pack.footer_size_bytes, obj.file_size_bytes, label)?;
    if pack.num_entries == 0
        || pack.min_fragment_id > pack.max_fragment_id
        || pack.max_fragment_id > u64::from(u32::MAX)
        || pack.num_entries > (pack.max_fragment_id - pack.min_fragment_id).saturating_add(1)
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has invalid fragment_id range [{}, {}] for num_entries {}",
                pack.min_fragment_id, pack.max_fragment_id, pack.num_entries
            ),
        ));
    }
    if let Some(high) = max_fragment_id {
        if pack.max_fragment_id > u64::from(high) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} max_fragment_id {} exceeds Manifest.max_fragment_id {high}",
                    pack.max_fragment_id
                ),
            ));
        }
    } else {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is nonempty while Manifest.max_fragment_id is absent"),
        ));
    }
    Ok(())
}

/// Validate a [`pb::FragmentDeltaPackRef`] wire entry.
pub fn validate_fragment_delta_pack_ref(
    pack: &pb::FragmentDeltaPackRef,
    max_fragment_id: Option<u32>,
    label: &str,
) -> Result<()> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is missing object reference"),
        )
    })?;
    validate_relative_object_ref(obj, Some(MetaObjectKind::Sst), label)?;
    validate_footer_size(pack.footer_size_bytes, obj.file_size_bytes, label)?;
    if pack.num_entries == 0
        || pack.min_fragment_id > pack.max_fragment_id
        || pack.max_fragment_id > u64::from(u32::MAX)
        || pack.num_entries > (pack.max_fragment_id - pack.min_fragment_id).saturating_add(1)
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has invalid fragment_id range [{}, {}] for num_entries {}",
                pack.min_fragment_id, pack.max_fragment_id, pack.num_entries
            ),
        ));
    }
    if pack.added_fragments > pack.num_entries
        || pack.removed_fragments > pack.num_entries - pack.added_fragments
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has {} additions and {} removals for {} entries",
                pack.added_fragments, pack.removed_fragments, pack.num_entries
            ),
        ));
    }
    if let Some(high) = max_fragment_id {
        if pack.max_fragment_id > u64::from(high) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} max_fragment_id {} exceeds Manifest.max_fragment_id {high}",
                    pack.max_fragment_id
                ),
            ));
        }
    } else {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is nonempty while Manifest.max_fragment_id is absent"),
        ));
    }
    Ok(())
}

/// Validate an [`pb::IndexPackRef`] wire entry.
pub fn validate_index_pack_ref(pack: &pb::IndexPackRef, label: &str) -> Result<()> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is missing object reference"),
        )
    })?;
    validate_relative_object_ref(obj, Some(MetaObjectKind::Sst), label)?;
    validate_footer_size(pack.footer_size_bytes, obj.file_size_bytes, label)?;
    if pack.num_entries == 0 || pack.min_key.is_empty() || pack.max_key.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has empty entries or empty index key bounds"),
        ));
    }
    validate_index_key(&pack.min_key, &format!("{label}.min_key"))?;
    validate_index_key(&pack.max_key, &format!("{label}.max_key"))?;
    if pack.min_key > pack.max_key {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has inverted index key range"),
        ));
    }
    Ok(())
}

/// Map a fragment ID to a monotonic bucket index over sorted, disjoint L2 packs:
/// even values `2 * i` are gaps before pack `i` (`2 * l2_packs.len()` is the trailing gap),
/// odd values `2 * i + 1` are inside pack `i`.
fn frag_bucket_id(fragment_id: u64, l2_packs: &[pb::FragmentBasePackRef]) -> usize {
    let idx = l2_packs.partition_point(|pack| pack.max_fragment_id < fragment_id);
    if idx < l2_packs.len() && fragment_id >= l2_packs[idx].min_fragment_id {
        2 * idx + 1
    } else {
        2 * idx
    }
}

/// Validate [`pb::FragmentDomainRoot`], including `l2_packs`/`l2_leaves` contiguity,
/// `inline_fragments` mutual exclusivity, `live_fragment_ids` presence & bitmap validity,
/// and `l1_runs` sequence intervals.
pub fn validate_fragment_domain_root(
    root: &pb::FragmentDomainRoot,
    manifest_version: u64,
    max_fragment_id: Option<u32>,
) -> Result<()> {
    if manifest_version > 0 && root.materialized_seq > manifest_version {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "fragment_root.materialized_seq ({}) exceeds Manifest.version ({manifest_version})",
                root.materialized_seq
            ),
        ));
    }
    if root.l2_packs.is_empty() != root.l2_leaves.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "fragment_root.l2_packs must be empty if and only if l2_leaves is empty",
        ));
    }
    if !root.inline_fragments.is_empty() && !root.l2_packs.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "fragment_root cannot carry both inline_fragments and l2_packs/l2_leaves",
        ));
    }

    // Validate live_fragment_ids presence rule.
    let requires_live_bitmap = !root.l2_packs.is_empty() || !root.l1_runs.is_empty();
    if requires_live_bitmap {
        if root.live_fragment_ids.is_empty() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "fragment_root.live_fragment_ids must be set when l2_packs or l1_runs is nonempty",
            ));
        }
        let bitmap = decode_roaring_bitmap_strict(
            &root.live_fragment_ids,
            "fragment_root.live_fragment_ids",
        )?;
        if let Some(max_id) = bitmap.max() {
            match max_fragment_id {
                Some(high) if max_id <= high => {}
                Some(high) => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "fragment_root.live_fragment_ids contains {max_id} exceeding Manifest.max_fragment_id {high}"
                        ),
                    ));
                }
                None => {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "fragment_root.live_fragment_ids is nonempty while Manifest.max_fragment_id is absent",
                    ));
                }
            }
        }
    } else if !root.live_fragment_ids.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "fragment_root.live_fragment_ids must be empty bytes when l2_packs and l1_runs are empty",
        ));
    }

    // Validate inline_fragments order and bounds.
    let mut prev_inline: Option<u64> = None;
    for frag in &root.inline_fragments {
        if frag.id > u64::from(u32::MAX) || prev_inline.is_some_and(|p| p >= frag.id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "fragment_root.inline_fragments requires strictly increasing 32-bit IDs, found {} after {prev_inline:?}",
                    frag.id
                ),
            ));
        }
        match max_fragment_id {
            Some(high) if frag.id <= u64::from(high) => {}
            Some(high) => {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "fragment_root.inline_fragments contains id {} exceeding Manifest.max_fragment_id {high}",
                        frag.id
                    ),
                ));
            }
            None => {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "fragment_root.inline_fragments is nonempty while Manifest.max_fragment_id is absent",
                ));
            }
        }
        if let Some(file) = frag.files.iter().find(|f| f.file_size_bytes == 0) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "fragment_root.inline_fragments fragment {} data file '{}' is missing recorded file_size_bytes",
                    frag.id, file.path
                ),
            ));
        }
        prev_inline = Some(frag.id);
    }

    // Validate L2 packs and flat l2_leaves directory.
    let mut next_leaf = 0usize;
    let mut prev_max_id: Option<u64> = None;
    let mut global_rows = 0u64;
    for (idx, pack) in root.l2_packs.iter().enumerate() {
        validate_fragment_base_pack_ref(
            pack,
            max_fragment_id,
            &format!("fragment_root.l2_packs[{idx}]"),
        )?;
        if prev_max_id.is_some_and(|prev| prev >= pack.min_fragment_id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "fragment_root.l2_packs[{idx}] overlaps or is out of order with previous pack"
                ),
            ));
        }
        let obj = pack.object.as_ref().expect("validated");
        let expected_leaves_end = obj.file_size_bytes - u64::from(pack.footer_size_bytes);
        let mut leaf_end = 0u64;
        let mut pack_leaf_count = 0usize;
        let mut pack_rows = 0u64;
        while let Some(leaf) = root.l2_leaves.get(next_leaf)
            && leaf.pack_index as usize == idx
        {
            let label = format!("fragment_root.l2_leaves[{next_leaf}]");
            let corrupt =
                |msg: &str| Error::corrupt_file_named("manifest_lsm", format!("{label} {msg}"));
            if leaf.min_fragment_id > leaf.max_fragment_id
                || leaf.max_fragment_id > pack.max_fragment_id
                || (pack_leaf_count == 0 && leaf.min_fragment_id != pack.min_fragment_id)
                || prev_max_id.is_some_and(|prev| prev >= leaf.min_fragment_id)
            {
                return Err(corrupt("has invalid or overlapping fragment IDs"));
            }
            if leaf.length == 0 || leaf.offset != leaf_end {
                return Err(corrupt("has a missing or non-contiguous leaf byte range"));
            }
            leaf_end = leaf_end
                .checked_add(u64::from(leaf.length))
                .ok_or_else(|| corrupt("byte range overflow"))?;
            pack_rows = pack_rows
                .checked_add(leaf.leaf_visible_rows)
                .ok_or_else(|| corrupt("pack visible_rows overflow"))?;
            global_rows = global_rows
                .checked_add(leaf.leaf_visible_rows)
                .ok_or_else(|| corrupt("global visible_rows overflow"))?;
            prev_max_id = Some(leaf.max_fragment_id);
            pack_leaf_count += 1;
            next_leaf += 1;
        }
        if pack_leaf_count == 0
            || prev_max_id != Some(pack.max_fragment_id)
            || leaf_end != expected_leaves_end
            || pack_rows != pack.visible_rows
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "fragment_root.l2_packs[{idx}] disagrees with its l2_leaves coverage or counts"
                ),
            ));
        }
    }
    if next_leaf != root.l2_leaves.len() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "fragment_root.l2_leaves[{next_leaf}] references invalid or out-of-order pack_index"
            ),
        ));
    }

    // Validate L1 runs.
    let mut prev_run_max_seq: Option<u64> = None;
    for (run_idx, run) in root.l1_runs.iter().enumerate() {
        if run.min_seq == 0
            || run.min_seq > run.max_seq
            || run.max_seq > root.materialized_seq
            || prev_run_max_seq.is_some_and(|prev| run.min_seq <= prev)
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "fragment_root.l1_runs[{run_idx}] has invalid seq interval [{}, {}] (materialized_seq={})",
                    run.min_seq, run.max_seq, root.materialized_seq
                ),
            ));
        }
        if run.partitions.is_empty() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("fragment_root.l1_runs[{run_idx}] has empty partitions"),
            ));
        }
        let mut prev_part_max: Option<u64> = None;
        for (part_idx, part) in run.partitions.iter().enumerate() {
            validate_fragment_delta_pack_ref(
                part,
                max_fragment_id,
                &format!("fragment_root.l1_runs[{run_idx}].partitions[{part_idx}]"),
            )?;
            if prev_part_max.is_some_and(|prev| prev >= part.min_fragment_id) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "fragment_root.l1_runs[{run_idx}].partitions[{part_idx}] overlaps or is out of order with previous partition"
                    ),
                ));
            }
            if frag_bucket_id(part.min_fragment_id, &root.l2_packs)
                != frag_bucket_id(part.max_fragment_id, &root.l2_packs)
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "fragment_root.l1_runs[{run_idx}].partitions[{part_idx}] range [{}, {}] crosses an L2 pack boundary",
                        part.min_fragment_id, part.max_fragment_id
                    ),
                ));
            }
            prev_part_max = Some(part.max_fragment_id);
        }
        prev_run_max_seq = Some(run.max_seq);
    }
    Ok(())
}

/// Validate [`pb::IndexDomainRoot`].
pub fn validate_index_domain_root(root: &pb::IndexDomainRoot, manifest_version: u64) -> Result<()> {
    if manifest_version > 0 && root.materialized_seq > manifest_version {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "index_root.materialized_seq ({}) exceeds Manifest.version ({manifest_version})",
                root.materialized_seq
            ),
        ));
    }
    if !root.inline_index_metadata.is_empty() && !root.l2_packs.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "index_root cannot carry both inline_index_metadata and l2_packs",
        ));
    }
    let mut prev_inline_key: Option<Vec<u8>> = None;
    for (idx, meta) in root.inline_index_metadata.iter().enumerate() {
        let uuid_bytes = meta.uuid.as_ref().map(|u| u.uuid.as_slice()).unwrap_or(&[]);
        if meta.name.is_empty()
            || meta.name.contains('\0')
            || uuid_bytes.len() != 16
            || uuid_bytes.iter().all(|&b| b == 0)
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("index_root.inline_index_metadata[{idx}] has invalid name or uuid"),
            ));
        }
        let mut key = Vec::with_capacity(meta.name.len() + 1 + 16);
        key.extend_from_slice(meta.name.as_bytes());
        key.push(0);
        key.extend_from_slice(uuid_bytes);
        if prev_inline_key
            .as_deref()
            .is_some_and(|p| p >= key.as_slice())
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("index_root.inline_index_metadata[{idx}] is out of order or duplicate key"),
            ));
        }
        prev_inline_key = Some(key);
    }

    let mut prev_pack_max: Option<&[u8]> = None;
    for (idx, pack) in root.l2_packs.iter().enumerate() {
        validate_index_pack_ref(pack, &format!("index_root.l2_packs[{idx}]"))?;
        if prev_pack_max.is_some_and(|prev| prev >= pack.min_key.as_slice()) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "index_root.l2_packs[{idx}] overlaps or is out of order with previous pack"
                ),
            ));
        }
        prev_pack_max = Some(pack.max_key.as_slice());
    }

    let mut prev_run_max_seq: Option<u64> = None;
    for (run_idx, run) in root.l1_runs.iter().enumerate() {
        if run.min_seq == 0
            || run.min_seq > run.max_seq
            || run.max_seq > root.materialized_seq
            || prev_run_max_seq.is_some_and(|prev| run.min_seq <= prev)
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "index_root.l1_runs[{run_idx}] has invalid seq interval [{}, {}] (materialized_seq={})",
                    run.min_seq, run.max_seq, root.materialized_seq
                ),
            ));
        }
        if run.partitions.is_empty() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("index_root.l1_runs[{run_idx}] has empty partitions"),
            ));
        }
        let mut prev_part_max: Option<&[u8]> = None;
        for (part_idx, part) in run.partitions.iter().enumerate() {
            validate_index_pack_ref(
                part,
                &format!("index_root.l1_runs[{run_idx}].partitions[{part_idx}]"),
            )?;
            if prev_part_max.is_some_and(|prev| prev >= part.min_key.as_slice()) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "index_root.l1_runs[{run_idx}].partitions[{part_idx}] overlaps or is out of order with previous partition"
                    ),
                ));
            }
            prev_part_max = Some(part.max_key.as_slice());
        }
        prev_run_max_seq = Some(run.max_seq);
    }
    Ok(())
}

/// Validate an [`pb::LsmSuperblock`] decoded from inline or external storage.
pub fn validate_superblock(
    sb: &pb::LsmSuperblock,
    manifest_version: u64,
    max_fragment_id: Option<u32>,
) -> Result<()> {
    if let Some(frag_root) = &sb.fragment_root {
        validate_fragment_domain_root(frag_root, manifest_version, max_fragment_id)?;
    }
    if let Some(idx_root) = &sb.index_root {
        validate_index_domain_root(idx_root, manifest_version)?;
    }
    Ok(())
}

pub fn validate_fragment_l0_tail(
    entries: &[pb::FragmentL0Entry],
    manifest_version: u64,
    materialized_seq: Option<u64>,
    max_fragment_id: Option<u32>,
) -> Result<()> {
    let mut prev_seq: Option<u64> = None;
    for (idx, entry) in entries.iter().enumerate() {
        let label = format!("fragment_l0_tail[{idx}]");
        if let Some(prev) = prev_seq
            && entry.seq <= prev
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} seq {} is not strictly greater than previous {prev}",
                    entry.seq
                ),
            ));
        }
        if let Some(mat_seq) = materialized_seq
            && entry.seq <= mat_seq
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} seq {} is not greater than materialized_seq {mat_seq}",
                    entry.seq
                ),
            ));
        }
        if entry.seq == 0 || (manifest_version > 0 && entry.seq > manifest_version) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} seq {} out of bounds for version {manifest_version}",
                    entry.seq
                ),
            ));
        }
        match &entry.payload {
            Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                if delta.actions.is_empty() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("{label} inline_delta must be nonempty"),
                    ));
                }
                let mut seen = RoaringBitmap::new();
                for action in &delta.actions {
                    let id = u32::try_from(action.fragment_id).map_err(|_| {
                        Error::corrupt_file_named(
                            "manifest_lsm",
                            format!(
                                "{label} fragment_id {} exceeds u32::MAX",
                                action.fragment_id
                            ),
                        )
                    })?;
                    match max_fragment_id {
                        Some(high) if id <= high => {}
                        Some(high) => {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!(
                                    "{label} fragment_id {id} exceeds Manifest.max_fragment_id {high}"
                                ),
                            ));
                        }
                        None => {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!(
                                    "{label} has fragment action while Manifest.max_fragment_id is absent"
                                ),
                            ));
                        }
                    }
                    if !seen.insert(id) {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            format!("{label} has duplicate fragment_id {id}"),
                        ));
                    }
                    match &action.action {
                        Some(pb::fragment_delta_action::Action::UpsertFragment(frag)) => {
                            if frag.id != action.fragment_id {
                                return Err(Error::corrupt_file_named(
                                    "manifest_lsm",
                                    format!(
                                        "{label} upsert_fragment.id ({}) != fragment_id ({})",
                                        frag.id, action.fragment_id
                                    ),
                                ));
                            }
                            if let Some(file) = frag.files.iter().find(|f| f.file_size_bytes == 0) {
                                return Err(Error::corrupt_file_named(
                                    "manifest_lsm",
                                    format!(
                                        "{label} upsert_fragment {} data file '{}' is missing recorded file_size_bytes",
                                        frag.id, file.path
                                    ),
                                ));
                            }
                        }
                        Some(pb::fragment_delta_action::Action::PatchDataFiles(patch)) => {
                            patch.validate(action.fragment_id, action.visible_rows_delta)?;
                        }
                        Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
                        | Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {}
                        None => {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!("{label} action for fragment {id} is missing oneof arm"),
                            ));
                        }
                    }
                }
            }
            Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) => {
                validate_fragment_delta_pack_ref(
                    pack,
                    max_fragment_id,
                    &format!("{label}.spilled_pack"),
                )?;
            }
            None => {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("{label} is missing payload"),
                ));
            }
        }
        prev_seq = Some(entry.seq);
    }
    Ok(())
}

pub fn validate_index_l0_tail(
    entries: &[pb::IndexL0Entry],
    manifest_version: u64,
    materialized_seq: Option<u64>,
) -> Result<()> {
    let mut prev_seq: Option<u64> = None;
    for (idx, entry) in entries.iter().enumerate() {
        let label = format!("index_l0_tail[{idx}]");
        if let Some(prev) = prev_seq
            && entry.seq <= prev
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} seq {} is not strictly greater than previous {prev}",
                    entry.seq
                ),
            ));
        }
        if let Some(mat_seq) = materialized_seq
            && entry.seq <= mat_seq
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} seq {} is not greater than materialized_seq {mat_seq}",
                    entry.seq
                ),
            ));
        }
        if entry.seq == 0 || (manifest_version > 0 && entry.seq > manifest_version) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} seq {} out of bounds for version {manifest_version}",
                    entry.seq
                ),
            ));
        }
        match &entry.payload {
            Some(pb::index_l0_entry::Payload::InlineDelta(delta)) => {
                if delta.actions.is_empty() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("{label} inline_delta must be nonempty"),
                    ));
                }
                let mut seen = HashSet::new();
                for action in &delta.actions {
                    validate_index_key(&action.index_key, &label)?;
                    if !seen.insert(action.index_key.as_slice()) {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            format!("{label} has duplicate index_key"),
                        ));
                    }
                    match &action.action {
                        Some(pb::index_delta_action::Action::UpsertIndexMetadata(meta)) => {
                            let uuid_bytes =
                                meta.uuid.as_ref().map(|u| u.uuid.as_slice()).unwrap_or(&[]);
                            let mut expected = Vec::with_capacity(meta.name.len() + 1 + 16);
                            expected.extend_from_slice(meta.name.as_bytes());
                            expected.push(0);
                            expected.extend_from_slice(uuid_bytes);
                            if expected != action.index_key {
                                return Err(Error::corrupt_file_named(
                                    "manifest_lsm",
                                    format!(
                                        "{label} upsert_index_metadata does not match index_key"
                                    ),
                                ));
                            }
                        }
                        Some(pb::index_delta_action::Action::RemoveIndex(_)) => {}
                        None => {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!("{label} index action is missing oneof arm"),
                            ));
                        }
                    }
                }
            }
            Some(pb::index_l0_entry::Payload::SpilledPack(pack)) => {
                validate_index_pack_ref(pack, &format!("{label}.spilled_pack"))?;
            }
            None => {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("{label} is missing payload"),
                ));
            }
        }
        prev_seq = Some(entry.seq);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sst_ref(id: &str, size: u64) -> pb::RelativeObjectRef {
        pb::RelativeObjectRef {
            relative_path: format!("_meta/sst/{id}.sst"),
            file_size_bytes: size,
            base_id: None,
        }
    }

    fn encode_bitmap(ids: &[u32]) -> Vec<u8> {
        let mut bm = RoaringBitmap::new();
        for &id in ids {
            bm.insert(id);
        }
        let mut out = Vec::new();
        bm.serialize_into(&mut out).unwrap();
        out
    }

    #[test]
    fn validate_superblock_and_l0_tail_checks_wire_invariants() {
        let mut sb = pb::LsmSuperblock {
            fragment_root: Some(pb::FragmentDomainRoot {
                materialized_seq: 3,
                l2_packs: vec![pb::FragmentBasePackRef {
                    object: Some(sst_ref("p1", 1024)),
                    footer_size_bytes: 64,
                    min_fragment_id: 0,
                    max_fragment_id: 2,
                    num_entries: 2,
                    visible_rows: 8,
                }],
                l2_leaves: vec![pb::FragmentLeafPointer {
                    pack_index: 0,
                    offset: 0,
                    length: 960,
                    min_fragment_id: 0,
                    max_fragment_id: 2,
                    leaf_visible_rows: 8,
                }],
                l1_runs: Vec::new(),
                inline_fragments: Vec::new(),
                live_fragment_ids: encode_bitmap(&[0, 2]),
            }),
            index_root: Some(pb::IndexDomainRoot {
                materialized_seq: 3,
                l2_packs: Vec::new(),
                l1_runs: Vec::new(),
                inline_index_metadata: Vec::new(),
            }),
        };
        validate_superblock(&sb, 4, Some(2)).unwrap();

        // Bad footer_size_bytes (< 48) fails closed.
        sb.fragment_root.as_mut().unwrap().l2_packs[0].footer_size_bytes = 16;
        assert!(validate_superblock(&sb, 4, Some(2)).is_err());

        // Non-monotonic L0 tail fails closed.
        let tail = vec![
            pb::FragmentL0Entry {
                seq: 4,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta { actions: vec![] },
                )),
            },
            pb::FragmentL0Entry {
                seq: 4,
                payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                    pb::FragmentL0InlineDelta { actions: vec![] },
                )),
            },
        ];
        assert!(validate_fragment_l0_tail(&tail, 5, Some(3), Some(2)).is_err());
    }

    #[test]
    fn validate_fragment_domain_root_rejects_l1_partition_crossing_l2_pack_boundary() {
        let delta_part = |id: &str, min_id: u64, max_id: u64| pb::FragmentDeltaPackRef {
            object: Some(sst_ref(id, 512)),
            footer_size_bytes: 64,
            min_fragment_id: min_id,
            max_fragment_id: max_id,
            num_entries: 2,
            visible_rows_delta: 0,
            added_fragments: 0,
            removed_fragments: 0,
        };
        let make_root = |partitions: Vec<pb::FragmentDeltaPackRef>| pb::FragmentDomainRoot {
            materialized_seq: 4,
            l2_packs: vec![
                pb::FragmentBasePackRef {
                    object: Some(sst_ref("p0", 1024)),
                    footer_size_bytes: 64,
                    min_fragment_id: 10,
                    max_fragment_id: 20,
                    num_entries: 2,
                    visible_rows: 4,
                },
                pb::FragmentBasePackRef {
                    object: Some(sst_ref("p1", 1024)),
                    footer_size_bytes: 64,
                    min_fragment_id: 30,
                    max_fragment_id: 40,
                    num_entries: 2,
                    visible_rows: 4,
                },
            ],
            l2_leaves: vec![
                pb::FragmentLeafPointer {
                    pack_index: 0,
                    offset: 0,
                    length: 960,
                    min_fragment_id: 10,
                    max_fragment_id: 20,
                    leaf_visible_rows: 4,
                },
                pb::FragmentLeafPointer {
                    pack_index: 1,
                    offset: 0,
                    length: 960,
                    min_fragment_id: 30,
                    max_fragment_id: 40,
                    leaf_visible_rows: 4,
                },
            ],
            l1_runs: vec![pb::FragmentL1Run {
                min_seq: 2,
                max_seq: 4,
                partitions,
            }],
            inline_fragments: Vec::new(),
            live_fragment_ids: encode_bitmap(&[10, 20, 30, 40]),
        };

        // Valid: partitions strictly inside gaps or inside a single L2 pack.
        let valid_root = make_root(vec![
            delta_part("d0", 0, 9),
            delta_part("d1", 10, 20),
            delta_part("d2", 21, 29),
            delta_part("d3", 30, 40),
            delta_part("d4", 41, 50),
        ]);
        validate_fragment_domain_root(&valid_root, 5, Some(50)).unwrap();

        // Invalid: gap-to-pack, pack-to-gap, and pack-to-pack crossings must all fail.
        for (min_id, max_id) in [(9, 10), (15, 21), (20, 30), (12, 35), (25, 35), (40, 41)] {
            let bad_root = make_root(vec![delta_part("bad", min_id, max_id)]);
            let err = validate_fragment_domain_root(&bad_root, 5, Some(50)).unwrap_err();
            assert!(
                err.to_string().contains("crosses an L2 pack boundary"),
                "unexpected error for [{min_id}, {max_id}]: {err}"
            );
        }
    }

    #[test]
    fn validate_file_count_invariants_and_required_data_file_sizes() {
        use super::super::{
            LsmSuperblockLocation, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata,
        };

        let make_meta = |frags, rows, vis, files, bytes, dels| ManifestLsmMetadata {
            format_version: MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: frags,
            total_rows: rows,
            visible_rows: vis,
            total_data_files: files,
            total_data_file_bytes: bytes,
            total_deletion_files: dels,
            superblock: LsmSuperblockLocation::Inline(Box::default()),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        };

        // Valid empty and non-empty metadata pass.
        make_meta(0, 0, 0, 0, 0, 0).validate(1, None).unwrap();
        make_meta(2, 20, 15, 3, 3072, 2)
            .validate(1, Some(1))
            .unwrap();

        // total_deletion_files > total_fragments fails closed.
        assert!(
            make_meta(1, 10, 10, 1, 1024, 2)
                .validate(1, Some(0))
                .is_err()
        );
        // Empty table with non-zero counts fails closed.
        assert!(make_meta(0, 0, 0, 1, 1024, 0).validate(1, None).is_err());
        assert!(make_meta(0, 0, 0, 0, 1024, 0).validate(1, None).is_err());
        assert!(make_meta(0, 1, 1, 0, 0, 0).validate(1, None).is_err());
        // total_data_files == 0 with non-zero bytes fails closed.
        assert!(
            make_meta(1, 10, 10, 0, 512, 0)
                .validate(1, Some(0))
                .is_err()
        );
        // total_data_files > 0 with total_data_file_bytes == 0 fails closed.
        assert!(make_meta(1, 10, 10, 1, 0, 0).validate(1, Some(0)).is_err());

        // Inline fragment with missing DataFile.file_size_bytes fails closed,
        // whereas an overlay file without file_size_bytes is allowed.
        let good_frag = pb::DataFragment {
            id: 0,
            physical_rows: 10,
            files: vec![pb::DataFile {
                path: "a.lance".to_string(),
                file_size_bytes: 1024,
                ..Default::default()
            }],
            overlays: vec![pb::DataOverlayFile {
                data_file: Some(pb::DataFile {
                    path: "ov.lance".to_string(),
                    file_size_bytes: 0,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let good_root = pb::FragmentDomainRoot {
            materialized_seq: 1,
            inline_fragments: vec![good_frag.clone()],
            ..Default::default()
        };
        validate_fragment_domain_root(&good_root, 1, Some(0)).unwrap();

        let mut bad_frag = good_frag;
        bad_frag.files[0].file_size_bytes = 0;
        let bad_root = pb::FragmentDomainRoot {
            materialized_seq: 1,
            inline_fragments: vec![bad_frag.clone()],
            ..Default::default()
        };
        let err = validate_fragment_domain_root(&bad_root, 1, Some(0)).unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");

        let bad_tail = vec![pb::FragmentL0Entry {
            seq: 2,
            payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                pb::FragmentL0InlineDelta {
                    actions: vec![pb::FragmentDeltaAction {
                        fragment_id: 0,
                        visible_rows_delta: 10,
                        action: Some(pb::fragment_delta_action::Action::UpsertFragment(bad_frag)),
                    }],
                },
            )),
        }];
        let err = validate_fragment_l0_tail(&bad_tail, 2, Some(1), Some(0)).unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");
    }
}
