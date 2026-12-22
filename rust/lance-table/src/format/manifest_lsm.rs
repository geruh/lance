// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Validated wire types for Disaggregated Metadata LSM manifests (`FLAG_MANIFEST_LSM`).

use std::collections::HashSet;
use std::fmt;

use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use prost::Message;
use roaring::RoaringBitmap;

use crate::format::pb;

/// Current wire format version for [`ManifestLsmMetadata`].
pub const MANIFEST_LSM_FORMAT_VERSION: u32 = 1;

/// Metadata domain compacted independently under the same atomic Commit Pointer CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, DeepSizeOf)]
pub enum LsmDomain {
    /// Fragment metadata domain (`frag_root`, `frag_l0_tail`).
    Frag,
    /// Index metadata domain (`idx_root`, `idx_l0_tail`).
    Idx,
}

impl fmt::Display for LsmDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frag => write!(f, "frag"),
            Self::Idx => write!(f, "idx"),
        }
    }
}

impl From<LsmDomain> for pb::LsmDomain {
    fn from(domain: LsmDomain) -> Self {
        match domain {
            LsmDomain::Frag => Self::Frag,
            LsmDomain::Idx => Self::Idx,
        }
    }
}

impl From<LsmDomain> for i32 {
    fn from(domain: LsmDomain) -> Self {
        pb::LsmDomain::from(domain) as Self
    }
}

impl TryFrom<i32> for LsmDomain {
    type Error = Error;

    fn try_from(value: i32) -> Result<Self> {
        match pb::LsmDomain::try_from(value) {
            Ok(pb::LsmDomain::Frag) => Ok(Self::Frag),
            Ok(pb::LsmDomain::Idx) => Ok(Self::Idx),
            Ok(pb::LsmDomain::Unspecified) | Err(_) => Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Invalid or unspecified LsmDomain value: {value}"),
            )),
        }
    }
}

/// Unified Superblock storage mode on a Commit Pointer.
#[derive(Debug, Clone, PartialEq)]
pub enum LsmSuperblockLocation {
    /// Micro-table fast path (`<= 32 KiB`, zero external `_meta/` SST objects).
    Inline(Box<pb::InlineLsmSuperblock>),
    /// External immutable Superblock at `_meta/sb/{uuid}.sb`.
    External(pb::RelativeObjectRef),
}

impl DeepSizeOf for LsmSuperblockLocation {
    fn deep_size_of_children(&self, _context: &mut lance_core::deepsize::Context) -> usize {
        match self {
            Self::Inline(sb) => sb.encoded_len(),
            Self::External(obj) => obj.encoded_len(),
        }
    }
}

/// Validated Commit Pointer extension stored at `Manifest.manifest_lsm` (field 22).
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestLsmMetadata {
    /// Wire format version (must equal [`MANIFEST_LSM_FORMAT_VERSION`]).
    pub format_version: u32,
    /// Parent version number on this branch (`None` for version 1).
    pub parent_version: Option<u64>,
    /// Branch-scoped transaction UUID (`Transaction.uuid`).
    pub tx_uuid: String,
    /// Exact count of live fragments in this snapshot.
    pub total_fragments: u64,
    /// Exact sum of physical rows across all live fragments, if known for all fragments.
    pub total_rows: Option<u64>,
    /// Exact sum of visible rows across all live fragments, if known for all fragments.
    pub visible_rows: Option<u64>,
    /// External immutable schema snapshot (`_meta/schema/{uuid}.pb`), if not inline on `Manifest`.
    pub schema_ref: Option<pb::RelativeObjectRef>,
    /// Inline or external Superblock.
    pub superblock: LsmSuperblockLocation,
    /// Pending fragment L0 tail entries with strictly increasing `seq` in `(frag_materialized_seq, version]`.
    pub frag_l0_tail: Vec<pb::L0Entry>,
    /// Pending index L0 tail entries with strictly increasing `seq` in `(idx_materialized_seq, version]`.
    pub idx_l0_tail: Vec<pb::L0Entry>,
}

impl DeepSizeOf for ManifestLsmMetadata {
    fn deep_size_of_children(&self, context: &mut lance_core::deepsize::Context) -> usize {
        self.tx_uuid.deep_size_of_children(context)
            + self.schema_ref.as_ref().map_or(0, Message::encoded_len)
            + self.superblock.deep_size_of_children(context)
            + self
                .frag_l0_tail
                .iter()
                .map(Message::encoded_len)
                .sum::<usize>()
            + self
                .idx_l0_tail
                .iter()
                .map(Message::encoded_len)
                .sum::<usize>()
    }
}

/// Validate a [`pb::RelativeObjectRef`] for safe relative path and 32-byte BLAKE3 hash.
pub fn validate_relative_object_ref(obj: &pb::RelativeObjectRef, label: &str) -> Result<()> {
    if obj.relative_path.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has empty relative_path"),
        ));
    }
    if obj.relative_path.starts_with('/')
        || obj.relative_path.contains('\\')
        || obj
            .relative_path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has invalid relative_path '{}': must be normalized relative path",
                obj.relative_path
            ),
        ));
    }
    if obj.content_hash.len() != 32 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} ('{}') has invalid content_hash length {}, expected 32",
                obj.relative_path,
                obj.content_hash.len()
            ),
        ));
    }
    Ok(())
}

/// Validate an [`pb::SstRef`] wire entry for `domain`.
pub fn validate_sst_ref(sst: &pb::SstRef, domain: LsmDomain, label: &str) -> Result<()> {
    let obj = sst.object.as_ref().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is missing object reference"),
        )
    })?;
    validate_relative_object_ref(obj, label)?;
    if sst.min_seq > sst.max_seq {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} ('{}') has inverted seq range [{}, {}]",
                obj.relative_path, sst.min_seq, sst.max_seq
            ),
        ));
    }
    if sst.num_entries > 0 {
        match domain {
            LsmDomain::Frag => {
                if sst.min_frag_id > sst.max_frag_id {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "{label} ('{}') has inverted frag_id range [{}, {}]",
                            obj.relative_path, sst.min_frag_id, sst.max_frag_id
                        ),
                    ));
                }
            }
            LsmDomain::Idx => {
                if sst.min_key.is_empty() || sst.max_key.is_empty() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "{label} ('{}') has {} entries but empty index key bounds",
                            obj.relative_path, sst.num_entries
                        ),
                    ));
                }
                if sst.min_key > sst.max_key {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "{label} ('{}') has inverted index key range",
                            obj.relative_path
                        ),
                    ));
                }
            }
        }
    }
    let size = obj.file_size_bytes;
    let check_range = |off: u64, len: u32, name: &str| -> Result<()> {
        if len > 0 {
            let end = off.checked_add(u64::from(len)).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "{label} ('{}') {name} range overflows u64",
                        obj.relative_path
                    ),
                )
            })?;
            if end > size {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "{label} ('{}') {name} range [{off}..{end}] exceeds file_size_bytes {size}",
                        obj.relative_path
                    ),
                ));
            }
        }
        Ok(())
    };
    check_range(sst.dict_offset, sst.dict_len, "dict")?;
    check_range(sst.dir_offset, sst.dir_len, "dir")?;
    check_range(sst.filter_offset, sst.filter_len, "filter")?;
    Ok(())
}

/// Validate an [`pb::LsmSstPackRef`] wire entry.
pub fn validate_pack_ref(pack: &pb::LsmSstPackRef, label: &str) -> Result<()> {
    let obj = pack.object.as_ref().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} is missing object reference"),
        )
    })?;
    validate_relative_object_ref(obj, label)?;
    if pack.num_entries == 0
        || pack.min_frag_id > pack.max_frag_id
        || pack.max_frag_id > u64::from(u32::MAX)
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has invalid frag_id range [{}, {}] for {} entries",
                pack.min_frag_id, pack.max_frag_id, pack.num_entries
            ),
        ));
    }
    // Base packs contain no filter. The directory must end exactly at the trailer.
    let trailer = crate::io::manifest_lsm::sst::SST_TRAILER_LEN as u64;
    if pack.dir_len == 0
        || pack.dict_offset.checked_add(u64::from(pack.dict_len)) != Some(pack.dir_offset)
        || pack
            .dir_offset
            .checked_add(u64::from(pack.dir_len) + trailer)
            != Some(obj.file_size_bytes)
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has inconsistent dictionary, directory or trailer bounds"),
        ));
    }
    if !pack.dict_hash.is_empty() && pack.dict_hash.len() != 32 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has invalid dict_hash length"),
        ));
    }
    if !pack.dir_hash.is_empty() && pack.dir_hash.len() != 32 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has invalid dir_hash length"),
        ));
    }
    if pack.sst_format_version == 3 {
        let mut cursor = pack.spine_offset.checked_add(u64::from(pack.spine_length)).ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", format!("{label} spine range overflow"))
        })?;
        if pack.is_supplemental_group_pack && pack.spine_length != 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("{label} supplemental field-group pack must not carry a spine"),
            ));
        }
        for (g_idx, grp) in pack.field_groups.iter().enumerate() {
            if grp.group_offset != cursor {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("{label} field_groups[{g_idx}] has non-contiguous group_offset"),
                ));
            }
            let mut tile_end = grp.group_offset;
            for tile in &grp.tiles {
                if tile.offset != tile_end {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("{label} field_groups[{g_idx}] has non-contiguous tile offset"),
                    ));
                }
                if tile.length > 0 && tile.content_hash.len() != 32 {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("{label} field_groups[{g_idx}] tile has invalid content_hash length"),
                    ));
                }
                tile_end = tile_end.checked_add(u64::from(tile.length)).ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", format!("{label} tile range overflow"))
                })?;
            }
            if grp.group_offset.checked_add(u64::from(grp.group_length)) != Some(tile_end) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("{label} field_groups[{g_idx}] group_length disagrees with tiles"),
                ));
            }
            cursor = tile_end;
        }
        if cursor != pack.dict_offset {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("{label} 2D field_groups do not end at dict_offset"),
            ));
        }
    }
    Ok(())
}

// Point reads use flat leaf pointers. Scans can read whole packs. Validate that both
// routes describe the same ordered inventory before trusting either for pruning.
fn validate_frag_directory(root: &pb::FragDomainRoot) -> Result<()> {
    let known = !root.l2_leaves.iter().any(|l| l.has_unknown_visible_rows);
    let mut prefix = 0u64;
    let mut next = 0;
    let mut previous_max = None;
    for (idx, pack) in root.l2_packs.iter().enumerate() {
        validate_pack_ref(pack, &format!("frag_root.l2_packs[{idx}]"))?;
        if previous_max.is_some_and(|max| max >= pack.min_frag_id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("frag_root.l2_packs[{idx}] overlaps or is out of order with previous pack"),
            ));
        }
        let mut end = 0u64;
        let mut count = 0u64;
        let mut rows = 0u64;
        let mut unknown = false;
        while let Some(leaf) = root.l2_leaves.get(next)
            && leaf.pack_idx as usize == idx
        {
            let corrupt = |message: &str| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("frag_root.l2_leaves[{next}] {message}"),
                )
            };
            if leaf.num_entries == 0
                || leaf.min_frag_id > leaf.max_frag_id
                || leaf.max_frag_id > pack.max_frag_id
                || leaf.max_frag_id - leaf.min_frag_id + 1 < u64::from(leaf.num_entries)
                || (leaf.num_entries == 1 && leaf.min_frag_id != leaf.max_frag_id)
                || (count == 0 && leaf.min_frag_id != pack.min_frag_id)
                || previous_max.is_some_and(|max| max >= leaf.min_frag_id)
            {
                return Err(corrupt("has invalid or overlapping fragment IDs"));
            }
            previous_max = Some(leaf.max_frag_id);
            count = count
                .checked_add(u64::from(leaf.num_entries))
                .ok_or_else(|| corrupt("entry count overflow"))?;
            if leaf.content_hash.len() != 32 {
                return Err(corrupt("has invalid content_hash length"));
            }
            if leaf.length == 0 || leaf.offset != end {
                return Err(corrupt("has a missing or overlapping leaf byte range"));
            }
            end = end
                .checked_add(u64::from(leaf.length))
                .ok_or_else(|| corrupt("byte range overflow"))?;
            if leaf.visible_rows_prefix_sum != prefix {
                return Err(corrupt("has incorrect global visible_rows_prefix_sum"));
            }
            if leaf.has_unknown_visible_rows && leaf.leaf_visible_rows != 0 {
                return Err(corrupt("has a row count despite unknown visibility"));
            }
            unknown |= leaf.has_unknown_visible_rows;
            rows = rows
                .checked_add(leaf.leaf_visible_rows)
                .ok_or_else(|| corrupt("pack visible_rows overflow"))?;
            if known {
                prefix = prefix
                    .checked_add(leaf.leaf_visible_rows)
                    .ok_or_else(|| corrupt("global visible_rows overflow"))?;
            }
            next += 1;
        }
        let expected_leaves_end = if pack.sst_format_version == 3 {
            pack.spine_offset
                .checked_add(u64::from(pack.spine_length))
                .ok_or_else(|| {
                    Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("frag_root.l2_packs[{idx}] spine range overflow"),
                    )
                })?
        } else {
            pack.dict_offset
        };
        if previous_max != Some(pack.max_frag_id)
            || count != pack.num_entries
            || end != expected_leaves_end
            || pack.has_unknown_visible_rows != unknown
            || pack.visible_rows != (!unknown).then_some(rows)
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("frag_root.l2_packs[{idx}] disagrees with its leaf coverage or counts"),
            ));
        }
    }
    for (idx, fg_pack) in root.l2_field_group_packs.iter().enumerate() {
        validate_pack_ref(fg_pack, &format!("frag_root.l2_field_group_packs[{idx}]"))?;
        if !fg_pack.is_supplemental_group_pack || fg_pack.sst_format_version != 3 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("frag_root.l2_field_group_packs[{idx}] must be a v3 supplemental pack"),
            ));
        }
    }
    if next != root.l2_leaves.len() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("frag_root.l2_leaves[{next}] references invalid pack_idx"),
        ));
    }
    Ok(())
}

/// Validate a [`pb::LsmSuperblock`] decoded from inline or external storage.
pub fn validate_superblock(sb: &pb::LsmSuperblock) -> Result<()> {
    if let Some(frag_root) = &sb.frag_root {
        validate_frag_directory(frag_root)?;
        for (run_idx, run) in frag_root.l1_runs.iter().enumerate() {
            if run.min_seq > run.max_seq {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "frag_root.l1_runs[{run_idx}] has inverted seq range [{}, {}]",
                        run.min_seq, run.max_seq
                    ),
                ));
            }
            let mut prev_part_max: Option<u64> = None;
            for (part_idx, part) in run.partitions.iter().enumerate() {
                validate_sst_ref(
                    part,
                    LsmDomain::Frag,
                    &format!("frag_root.l1_runs[{run_idx}].partitions[{part_idx}]"),
                )?;
                if let Some(prev) = prev_part_max
                    && prev >= part.min_frag_id
                {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "frag_root.l1_runs[{run_idx}].partitions[{part_idx}] overlaps previous partition"
                        ),
                    ));
                }
                if part.num_entries > 0 {
                    prev_part_max = Some(part.max_frag_id);
                }
            }
        }
    }
    if let Some(idx_root) = &sb.idx_root {
        let mut prev_max: Option<&[u8]> = None;
        for (idx, sst) in idx_root.l2_base.iter().enumerate() {
            validate_sst_ref(sst, LsmDomain::Idx, &format!("idx_root.l2_base[{idx}]"))?;
            if let Some(prev) = prev_max
                && prev >= sst.min_key.as_slice()
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "idx_root.l2_base[{idx}] overlaps or is out of order with previous SST"
                    ),
                ));
            }
            if sst.num_entries > 0 {
                prev_max = Some(sst.max_key.as_slice());
            }
        }
        for (run_idx, run) in idx_root.l1_runs.iter().enumerate() {
            if run.min_seq > run.max_seq {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "idx_root.l1_runs[{run_idx}] has inverted seq range [{}, {}]",
                        run.min_seq, run.max_seq
                    ),
                ));
            }
            for (part_idx, part) in run.partitions.iter().enumerate() {
                validate_sst_ref(
                    part,
                    LsmDomain::Idx,
                    &format!("idx_root.l1_runs[{run_idx}].partitions[{part_idx}]"),
                )?;
            }
        }
    }
    if let Some(tx_ref) = &sb.recent_tx_index_ref {
        validate_relative_object_ref(tx_ref, "recent_tx_index_ref")?;
    }
    Ok(())
}

fn validate_l0_tail(
    entries: &[pb::L0Entry],
    expected_domain: LsmDomain,
    manifest_version: u64,
    materialized_seq: Option<u64>,
) -> Result<()> {
    let mut prev_seq: Option<u64> = None;
    for (idx, entry) in entries.iter().enumerate() {
        let domain = LsmDomain::try_from(entry.domain)?;
        if domain != expected_domain {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("{expected_domain}_l0_tail[{idx}] has mismatched domain {domain}"),
            ));
        }
        if let Some(prev) = prev_seq
            && entry.seq <= prev
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{expected_domain}_l0_tail[{idx}] seq {} is not strictly greater than previous {}",
                    entry.seq, prev
                ),
            ));
        }
        if let Some(mat_seq) = materialized_seq
            && entry.seq <= mat_seq
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{expected_domain}_l0_tail[{idx}] seq {} is not greater than materialized_seq {}",
                    entry.seq, mat_seq
                ),
            ));
        }
        if manifest_version > 0 && entry.seq > manifest_version {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{expected_domain}_l0_tail[{idx}] seq {} exceeds manifest version {}",
                    entry.seq, manifest_version
                ),
            ));
        }
        match &entry.payload {
            Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                let corrupt = |reason: &str| {
                    Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("{domain}_l0_tail[{idx}] {reason}"),
                    )
                };
                // Uniqueness is per entry. Later commits may touch the same key.
                match domain {
                    LsmDomain::Frag => {
                        if delta.frag_actions.is_empty() || !delta.idx_actions.is_empty() {
                            return Err(corrupt(
                                "must contain only fragment actions and be nonempty",
                            ));
                        }
                        let mut seen = RoaringBitmap::new();
                        for action in &delta.frag_actions {
                            let id = u32::try_from(action.frag_id).map_err(|_| {
                                corrupt("fragment ID exceeds the row address limit")
                            })?;
                            if !seen.insert(id) {
                                return Err(corrupt("has a duplicate fragment ID"));
                            }
                        }
                    }
                    LsmDomain::Idx => {
                        if delta.idx_actions.is_empty() || !delta.frag_actions.is_empty() {
                            return Err(corrupt("must contain only index actions and be nonempty"));
                        }
                        let mut seen = HashSet::new();
                        for action in &delta.idx_actions {
                            if !seen.insert(action.index_key.as_slice()) {
                                return Err(corrupt("has a duplicate index key"));
                            }
                        }
                    }
                }
            }
            Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                if sst.num_entries == 0 || sst.min_seq != entry.seq || sst.max_seq != entry.seq {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("{domain}_l0_tail[{idx}] has an empty or misversioned spilled SST"),
                    ));
                }
                validate_sst_ref(
                    sst,
                    expected_domain,
                    &format!("{expected_domain}_l0_tail[{idx}].spilled_sst"),
                )?;
            }
            None => {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("{expected_domain}_l0_tail[{idx}] is missing payload"),
                ));
            }
        }
        prev_seq = Some(entry.seq);
    }
    Ok(())
}

impl ManifestLsmMetadata {
    /// Validate wire-level invariants against the enclosing `Manifest`.
    pub fn validate(&self, manifest_version: u64, outer_fields_empty: bool) -> Result<()> {
        if self.format_version != MANIFEST_LSM_FORMAT_VERSION {
            return Err(Error::not_supported(format!(
                "Unsupported Manifest LSM format_version {} (supported: {})",
                self.format_version, MANIFEST_LSM_FORMAT_VERSION
            )));
        }
        if let (Some(visible), Some(total)) = (self.visible_rows, self.total_rows)
            && visible > total
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("visible_rows ({visible}) exceeds total_rows ({total})"),
            ));
        }
        if let Some(schema_ref) = &self.schema_ref {
            validate_relative_object_ref(schema_ref, "schema_ref")?;
            if !outer_fields_empty {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "Outer Manifest.fields must be empty when manifest_lsm.schema_ref is set",
                ));
            }
        }
        let (frag_mat_seq, idx_mat_seq) = match &self.superblock {
            LsmSuperblockLocation::Inline(inline) => {
                let mut previous = None;
                for frag in &inline.inline_fragments {
                    if frag.id > u64::from(u32::MAX) || previous.is_some_and(|id| id >= frag.id) {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            format!(
                                "inline_fragments requires strictly increasing 32-bit fragment IDs, found {} after {previous:?}",
                                frag.id
                            ),
                        ));
                    }
                    previous = Some(frag.id);
                }
                if let Some(sb) = &inline.superblock {
                    validate_superblock(sb)?;
                    if !inline.inline_fragments.is_empty()
                        && sb
                            .frag_root
                            .as_ref()
                            .is_some_and(|r| !r.l2_packs.is_empty() || !r.l2_leaves.is_empty())
                    {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            "InlineLsmSuperblock cannot carry both inline_fragments and l2_packs/l2_leaves",
                        ));
                    }
                    (
                        sb.frag_root.as_ref().map(|r| r.materialized_seq),
                        sb.idx_root.as_ref().map(|r| r.materialized_seq),
                    )
                } else {
                    (None, None)
                }
            }
            LsmSuperblockLocation::External(obj_ref) => {
                validate_relative_object_ref(obj_ref, "external_superblock")?;
                (None, None)
            }
        };
        validate_l0_tail(
            &self.frag_l0_tail,
            LsmDomain::Frag,
            manifest_version,
            frag_mat_seq,
        )?;
        validate_l0_tail(
            &self.idx_l0_tail,
            LsmDomain::Idx,
            manifest_version,
            idx_mat_seq,
        )?;
        Ok(())
    }
}

impl TryFrom<pb::ManifestLsmMetadata> for ManifestLsmMetadata {
    type Error = Error;

    fn try_from(p: pb::ManifestLsmMetadata) -> Result<Self> {
        let superblock = match p.superblock {
            Some(pb::manifest_lsm_metadata::Superblock::InlineSuperblock(inline)) => {
                LsmSuperblockLocation::Inline(Box::new(inline))
            }
            Some(pb::manifest_lsm_metadata::Superblock::ExternalSuperblock(ext)) => {
                LsmSuperblockLocation::External(ext)
            }
            None => {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "ManifestLsmMetadata is missing superblock",
                ));
            }
        };
        Ok(Self {
            format_version: p.format_version,
            parent_version: p.parent_version,
            tx_uuid: p.tx_uuid,
            total_fragments: p.total_fragments,
            total_rows: p.total_rows,
            visible_rows: p.visible_rows,
            schema_ref: p.schema_ref,
            superblock,
            frag_l0_tail: p.frag_l0_tail,
            idx_l0_tail: p.idx_l0_tail,
        })
    }
}

impl From<&ManifestLsmMetadata> for pb::ManifestLsmMetadata {
    fn from(m: &ManifestLsmMetadata) -> Self {
        let superblock = match &m.superblock {
            LsmSuperblockLocation::Inline(inline) => {
                pb::manifest_lsm_metadata::Superblock::InlineSuperblock((**inline).clone())
            }
            LsmSuperblockLocation::External(ext) => {
                pb::manifest_lsm_metadata::Superblock::ExternalSuperblock(ext.clone())
            }
        };
        Self {
            format_version: m.format_version,
            parent_version: m.parent_version,
            tx_uuid: m.tx_uuid.clone(),
            total_fragments: m.total_fragments,
            total_rows: m.total_rows,
            visible_rows: m.visible_rows,
            schema_ref: m.schema_ref.clone(),
            superblock: Some(superblock),
            frag_l0_tail: m.frag_l0_tail.clone(),
            idx_l0_tail: m.idx_l0_tail.clone(),
        }
    }
}
