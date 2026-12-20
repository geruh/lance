// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Validated wire types for Disaggregated Metadata LSM manifests (`FLAG_MANIFEST_LSM`).

use std::fmt;

use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use prost::Message;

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
    /// Micro-table fast path (`<= 4 KiB`, zero external `_meta/` SST objects).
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
    /// Monotonic highest `order_key` ever assigned in this lineage.
    pub tail_order_key: Vec<u8>,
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
            + self.tail_order_key.deep_size_of_children(context)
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

/// Validate an [`pb::SstRef`] wire entry.
pub fn validate_sst_ref(sst: &pb::SstRef, label: &str) -> Result<()> {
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
        if sst.min_order_key.is_empty() || sst.max_order_key.is_empty() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} ('{}') has {} entries but empty key bounds",
                    obj.relative_path, sst.num_entries
                ),
            ));
        }
        if sst.min_order_key > sst.max_order_key {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "{label} ('{}') has inverted order_key range",
                    obj.relative_path
                ),
            ));
        }
    }
    Ok(())
}

/// Validate a [`pb::LsmSuperblock`] decoded from inline or external storage.
pub fn validate_superblock(sb: &pb::LsmSuperblock) -> Result<()> {
    if let Some(frag_root) = &sb.frag_root {
        let mut prev_max: Option<&[u8]> = None;
        for (idx, sst) in frag_root.l2_base.iter().enumerate() {
            validate_sst_ref(sst, &format!("frag_root.l2_base[{idx}]"))?;
            if let Some(prev) = prev_max
                && prev >= sst.min_order_key.as_slice()
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "frag_root.l2_base[{idx}] overlaps or is out of order with previous SST"
                    ),
                ));
            }
            if sst.num_entries > 0 {
                prev_max = Some(sst.max_order_key.as_slice());
            }
        }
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
            let mut prev_part_max: Option<&[u8]> = None;
            for (part_idx, part) in run.partitions.iter().enumerate() {
                validate_sst_ref(
                    part,
                    &format!("frag_root.l1_runs[{run_idx}].partitions[{part_idx}]"),
                )?;
                if let Some(prev) = prev_part_max
                    && prev >= part.min_order_key.as_slice()
                {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "frag_root.l1_runs[{run_idx}].partitions[{part_idx}] overlaps previous partition"
                        ),
                    ));
                }
                if part.num_entries > 0 {
                    prev_part_max = Some(part.max_order_key.as_slice());
                }
            }
        }
        for (idx, sst) in frag_root.fidx_ssts.iter().enumerate() {
            validate_sst_ref(sst, &format!("frag_root.fidx_ssts[{idx}]"))?;
        }
    }
    if let Some(idx_root) = &sb.idx_root {
        let mut prev_max: Option<&[u8]> = None;
        for (idx, sst) in idx_root.l2_base.iter().enumerate() {
            validate_sst_ref(sst, &format!("idx_root.l2_base[{idx}]"))?;
            if let Some(prev) = prev_max
                && prev >= sst.min_order_key.as_slice()
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "idx_root.l2_base[{idx}] overlaps or is out of order with previous SST"
                    ),
                ));
            }
            if sst.num_entries > 0 {
                prev_max = Some(sst.max_order_key.as_slice());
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
            Some(pb::l0_entry::Payload::InlineDelta(_)) => {}
            Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                validate_sst_ref(
                    sst,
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
                if inline.inline_fragments.len() != inline.inline_order_keys.len() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "inline_fragments len ({}) does not match inline_order_keys len ({})",
                            inline.inline_fragments.len(),
                            inline.inline_order_keys.len()
                        ),
                    ));
                }
                if let Some(sb) = &inline.superblock {
                    validate_superblock(sb)?;
                    if !inline.inline_fragments.is_empty()
                        && sb.frag_root.as_ref().is_some_and(|r| !r.l2_base.is_empty())
                    {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            "InlineLsmSuperblock cannot carry both inline_fragments and l2_base SSTs",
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
            tail_order_key: p.tail_order_key,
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
            tail_order_key: m.tail_order_key.clone(),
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
