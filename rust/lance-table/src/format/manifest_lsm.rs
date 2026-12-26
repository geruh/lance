// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Validated wire types for Manifest LSM manifests (`FLAG_MANIFEST_LSM`).

use std::fmt;
use std::io::Cursor;

use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use prost::Message;
use prost::encoding::{DecodeContext, decode_key, skip_field};
use roaring::RoaringBitmap;

use crate::format::pb;

mod validate;

pub use validate::{
    validate_fragment_base_pack_ref, validate_fragment_delta_pack_ref,
    validate_fragment_domain_root, validate_fragment_l0_tail, validate_index_domain_root,
    validate_index_l0_tail, validate_index_pack_ref, validate_superblock,
};

/// Current wire format version for [`ManifestLsmMetadata`].
pub const MANIFEST_LSM_FORMAT_VERSION: u32 = 1;

/// Fixed byte length of the packed SSTable trailer.
pub const SST_TRAILER_SIZE_BYTES: u32 = 48;

/// Metadata domain compacted independently under the same atomic manifest commit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, DeepSizeOf)]
pub enum LsmDomain {
    /// Fragment metadata domain (`fragment_root`, `fragment_l0_tail`).
    Frag,
    /// Index metadata domain (`index_root`, `index_l0_tail`).
    Idx,
}

impl fmt::Display for LsmDomain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Frag => write!(f, "fragment"),
            Self::Idx => write!(f, "index"),
        }
    }
}

impl From<LsmDomain> for pb::LsmDomain {
    fn from(domain: LsmDomain) -> Self {
        match domain {
            LsmDomain::Frag => Self::Fragment,
            LsmDomain::Idx => Self::Index,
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
            Ok(pb::LsmDomain::Fragment) => Ok(Self::Frag),
            Ok(pb::LsmDomain::Index) => Ok(Self::Idx),
            _ => Err(Error::invalid_input(format!(
                "Invalid LsmDomain enum value: {value}"
            ))),
        }
    }
}

/// Expected kind of metadata object under `_meta/`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetaObjectKind {
    /// External superblock under `_meta/sb/<id>.sb`.
    Superblock,
    /// Packed SSTable under `_meta/sst/<id>.sst`.
    Sst,
}

/// Strictly scan a protobuf wire payload and reject any tag not in `known_tags`.
///
/// Manifest LSM v1 envelopes (`LsmSuperblock`, `FragmentBaseSstFooter`,
/// `FragmentDeltaSstFooter`, `IndexSstFooter`, `LayoutDictionary`) must fail
/// closed on unknown fields so future format extensions cannot be silently
/// dropped.
pub fn reject_unknown_envelope_fields(bytes: &[u8], known_tags: &[u32], label: &str) -> Result<()> {
    let mut slice = bytes;
    let ctx = DecodeContext::default();
    while !slice.is_empty() {
        let (tag, wire_type) = decode_key(&mut slice).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode protobuf key in {label}: {e}"),
            )
        })?;
        if !known_tags.contains(&tag) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Unknown protobuf field tag {tag} in {label}"),
            ));
        }
        skip_field(wire_type, tag, &mut slice, ctx.clone()).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to skip protobuf field {tag} in {label}: {e}"),
            )
        })?;
    }
    Ok(())
}

/// Decode a protobuf envelope after rejecting any unknown tags.
pub fn decode_strict_envelope<M: Message + Default>(
    bytes: &[u8],
    known_tags: &[u32],
    label: &str,
) -> Result<M> {
    reject_unknown_envelope_fields(bytes, known_tags, label)?;
    M::decode(bytes).map_err(|e| {
        Error::corrupt_file_named("manifest_lsm", format!("Failed to decode {label}: {e}"))
    })
}

/// Strictly decode a non-empty Roaring bitmap with no trailing bytes.
pub fn decode_roaring_bitmap_strict(bytes: &[u8], label: &str) -> Result<RoaringBitmap> {
    if bytes.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has empty Roaring bitmap bytes"),
        ));
    }
    let mut cursor = Cursor::new(bytes);
    let bitmap = RoaringBitmap::deserialize_from(&mut cursor).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode RoaringBitmap for {label}: {e}"),
        )
    })?;
    if cursor.position() as usize != bytes.len() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} RoaringBitmap has {} trailing bytes",
                bytes.len() - cursor.position() as usize
            ),
        ));
    }
    Ok(bitmap)
}

/// Validate an encoded index key (`utf8(name) || 0x00 || uuid(16)` with non-empty valid UTF-8
/// name containing no NUL bytes and a non-nil 16-byte UUID).
pub fn validate_index_key<'a>(key: &'a [u8], label: &str) -> Result<(&'a str, [u8; 16])> {
    if key.len() <= 17 || key[key.len() - 17] != 0 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has malformed index_key (len={})", key.len()),
        ));
    }
    let name_bytes = &key[..key.len() - 17];
    if name_bytes.contains(&0) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} index_key name contains NUL byte"),
        ));
    }
    let name = std::str::from_utf8(name_bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} index_key name is invalid UTF-8: {e}"),
        )
    })?;
    let uuid_slice = &key[key.len() - 16..];
    if uuid_slice.iter().all(|&b| b == 0) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} index_key has nil UUID"),
        ));
    }
    let uuid: [u8; 16] = uuid_slice.try_into().expect("16 bytes");
    Ok((name, uuid))
}

/// Validate an optional `pb::RowIdBounds` against `next_row_id`.
pub fn validate_row_id_bounds_pb(
    bounds: Option<pb::RowIdBounds>,
    next_row_id: Option<u64>,
    label: &str,
) -> Result<()> {
    let Some(b) = bounds else {
        return Ok(());
    };
    match (b.min_row_id, b.max_row_id) {
        (None, None) => Ok(()),
        (Some(min), Some(max)) => {
            if min > max {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("{label} has inverted row_id_bounds [{min}, {max}]"),
                ));
            }
            if let Some(next) = next_row_id
                && max >= next
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "{label} row_id_bounds max_row_id ({max}) must be < Manifest.next_row_id ({next})"
                    ),
                ));
            }
            Ok(())
        }
        _ => Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "{label} has half-set row_id_bounds (min={:?}, max={:?})",
                b.min_row_id, b.max_row_id
            ),
        )),
    }
}

/// Stamp `base_id` onto unset `UpsertIndexMetadata` actions (used by shallow clone).
pub(crate) fn stamp_idx_action_base_id(action: &mut pb::IndexDeltaAction, base_id: u32) {
    if let Some(pb::index_delta_action::Action::UpsertIndexMetadata(proto)) = &mut action.action
        && proto.base_id.is_none()
    {
        proto.base_id = Some(base_id);
    }
}

/// Stamp `base_id` onto unset data/overlay/deletion file references inside a
/// fragment delta action (used by shallow clone).
pub(crate) fn stamp_action_base_id(action: &mut pb::FragmentDeltaAction, base_id: Option<u32>) {
    let Some(base_id) = base_id else {
        return;
    };
    match &mut action.action {
        Some(pb::fragment_delta_action::Action::UpsertFragment(frag)) => {
            for file in &mut frag.files {
                if file.base_id.is_none() {
                    file.base_id = Some(base_id);
                }
            }
            for ov in &mut frag.overlays {
                if let Some(df) = &mut ov.data_file
                    && df.base_id.is_none()
                {
                    df.base_id = Some(base_id);
                }
            }
            if let Some(del) = &mut frag.deletion_file
                && del.base_id.is_none()
            {
                del.base_id = Some(base_id);
            }
        }
        Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(rep)) => {
            if let Some(del) = &mut rep.deletion_file
                && del.base_id.is_none()
            {
                del.base_id = Some(base_id);
            }
        }
        Some(pb::fragment_delta_action::Action::RemoveFragment(_)) | None => {}
    }
}

/// Location of the [`pb::LsmSuperblock`] referenced by [`ManifestLsmMetadata`].
#[derive(Debug, Clone, PartialEq)]
pub enum LsmSuperblockLocation {
    /// Superblock embedded directly inside the commit manifest (typical for small tables).
    Inline(Box<pb::LsmSuperblock>),
    /// Superblock stored externally under `_meta/sb/<id>.sb`.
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

/// Rust counterpart of `pb::ManifestLsmMetadata` (`Manifest.manifest_lsm`, field 22).
#[derive(Debug, Clone, PartialEq)]
pub struct ManifestLsmMetadata {
    /// Wire format version (must equal [`MANIFEST_LSM_FORMAT_VERSION`]).
    pub format_version: u32,
    /// Exact total number of live fragments at this snapshot version.
    pub total_fragments: u64,
    /// Exact sum of `physical_rows` across all live fragments.
    pub total_rows: u64,
    /// Exact sum of visible rows across all live fragments (`<= total_rows`).
    pub visible_rows: u64,
    /// Superblock reference (inline or external `_meta/sb/<id>.sb`).
    pub superblock: LsmSuperblockLocation,
    /// Fragment L0 tail entries ordered strictly ascending by `seq`.
    pub fragment_l0_tail: Vec<pb::FragmentL0Entry>,
    /// Index L0 tail entries ordered strictly ascending by `seq`.
    pub index_l0_tail: Vec<pb::IndexL0Entry>,
}

impl DeepSizeOf for ManifestLsmMetadata {
    fn deep_size_of_children(&self, _context: &mut lance_core::deepsize::Context) -> usize {
        self.superblock.deep_size_of_children(_context)
            + self
                .fragment_l0_tail
                .iter()
                .map(Message::encoded_len)
                .sum::<usize>()
            + self
                .index_l0_tail
                .iter()
                .map(Message::encoded_len)
                .sum::<usize>()
    }
}

/// Validate a [`pb::RelativeObjectRef`] for normalized `_meta/sb/<id>.sb` or
/// `_meta/sst/<id>.sst` path and positive `file_size_bytes`.
pub fn validate_relative_object_ref(
    obj: &pb::RelativeObjectRef,
    expected_kind: Option<MetaObjectKind>,
    label: &str,
) -> Result<()> {
    let path = obj.relative_path.as_str();
    if path.is_empty()
        || path.starts_with('/')
        || path.ends_with('/')
        || path.contains('\\')
        || path.contains('\0')
        || path
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has invalid relative_path '{path}': must be normalized relative path"),
        ));
    }

    let valid_sb = path
        .strip_prefix("_meta/sb/")
        .and_then(|rest| rest.strip_suffix(".sb"))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'));
    let valid_sst = path
        .strip_prefix("_meta/sst/")
        .and_then(|rest| rest.strip_suffix(".sst"))
        .is_some_and(|id| !id.is_empty() && !id.contains('/'));

    let matches_kind = match expected_kind {
        Some(MetaObjectKind::Superblock) => valid_sb,
        Some(MetaObjectKind::Sst) => valid_sst,
        None => valid_sb || valid_sst,
    };
    if !matches_kind {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} has invalid _meta/ path '{path}'"),
        ));
    }
    if obj.file_size_bytes == 0 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("{label} ('{path}') must have positive file_size_bytes"),
        ));
    }
    Ok(())
}

impl ManifestLsmMetadata {
    /// Validate wire-level invariants against the enclosing `Manifest`.
    pub fn validate(
        &self,
        manifest_version: u64,
        max_fragment_id: Option<u32>,
        next_row_id: Option<u64>,
    ) -> Result<()> {
        if self.format_version != MANIFEST_LSM_FORMAT_VERSION {
            return Err(Error::not_supported(format!(
                "Unsupported Manifest LSM format_version {} (supported: {})",
                self.format_version, MANIFEST_LSM_FORMAT_VERSION
            )));
        }
        if self.visible_rows > self.total_rows {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "visible_rows ({}) exceeds total_rows ({})",
                    self.visible_rows, self.total_rows
                ),
            ));
        }
        if max_fragment_id.is_none() && self.total_fragments > 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "total_fragments is {} while Manifest.max_fragment_id is absent",
                    self.total_fragments
                ),
            ));
        }
        let (frag_mat_seq, idx_mat_seq) = match &self.superblock {
            LsmSuperblockLocation::Inline(sb) => {
                validate_superblock(sb, manifest_version, max_fragment_id, next_row_id)?;
                (
                    Some(sb.fragment_root.as_ref().map_or(0, |r| r.materialized_seq)),
                    Some(sb.index_root.as_ref().map_or(0, |r| r.materialized_seq)),
                )
            }
            LsmSuperblockLocation::External(obj_ref) => {
                validate_relative_object_ref(
                    obj_ref,
                    Some(MetaObjectKind::Superblock),
                    "external_superblock",
                )?;
                (None, None)
            }
        };
        validate_fragment_l0_tail(
            &self.fragment_l0_tail,
            manifest_version,
            frag_mat_seq,
            max_fragment_id,
            next_row_id,
        )?;
        validate_index_l0_tail(&self.index_l0_tail, manifest_version, idx_mat_seq)?;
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
            total_fragments: p.total_fragments,
            total_rows: p.total_rows,
            visible_rows: p.visible_rows,
            superblock,
            fragment_l0_tail: p.fragment_l0_tail,
            index_l0_tail: p.index_l0_tail,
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
            total_fragments: m.total_fragments,
            total_rows: m.total_rows,
            visible_rows: m.visible_rows,
            superblock: Some(superblock),
            fragment_l0_tail: m.fragment_l0_tail.clone(),
            index_l0_tail: m.index_l0_tail.clone(),
        }
    }
}
