// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Validated wire types for Manifest LSM manifests (`FLAG_MANIFEST_LSM`).

use std::fmt;
use std::io::Cursor;

use bytes::{Buf, Bytes};
use lance_core::deepsize::DeepSizeOf;
use lance_core::{Error, Result};
use prost::Message;
use prost::encoding::{DecodeContext, WireType, decode_key, decode_varint, skip_field};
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

/// Recursive wire-schema specification for strict protobuf unknown-field checking.
///
/// Manifest LSM wrapper messages in `protos/manifest_lsm.proto` must fail closed
/// on any unknown field tag so future format extensions cannot be silently dropped,
/// while embedded `DataFragment`, `DeletionFile`, `DataOverlayFile`, and
/// `IndexMetadata` payloads remain exempt and follow standard `Manifest`
/// feature-flag rules.
pub struct StrictProtoSpec {
    pub label: &'static str,
    pub known_tags: &'static [u32],
    pub children: &'static [(u32, &'static Self)],
}

macro_rules! strict_specs {
    ($($name:ident => $label:expr, $tags:expr $(, [$($child:expr),* $(,)?])?;)*) => {
        $(pub static $name: StrictProtoSpec = StrictProtoSpec {
            label: $label,
            known_tags: &$tags,
            children: &[$($($child),*)?],
        };)*
    };
}

strict_specs! {
    RELATIVE_OBJECT_REF_SPEC => "RelativeObjectRef", [1, 2, 3];
    FRAGMENT_BASE_PACK_REF_SPEC => "FragmentBasePackRef", [1, 2, 3, 4, 5, 6], [(1, &RELATIVE_OBJECT_REF_SPEC)];
    FRAGMENT_DELTA_PACK_REF_SPEC => "FragmentDeltaPackRef", [1, 2, 3, 4, 5, 6, 7, 8], [(1, &RELATIVE_OBJECT_REF_SPEC)];
    FRAGMENT_LEAF_POINTER_SPEC => "FragmentLeafPointer", [1, 2, 3, 4, 5, 6];
    INDEX_PACK_REF_SPEC => "IndexPackRef", [1, 2, 3, 4, 5], [(1, &RELATIVE_OBJECT_REF_SPEC)];
    FRAGMENT_L1_RUN_SPEC => "FragmentL1Run", [1, 2, 3], [(3, &FRAGMENT_DELTA_PACK_REF_SPEC)];
    INDEX_L1_RUN_SPEC => "IndexL1Run", [1, 2, 3], [(3, &INDEX_PACK_REF_SPEC)];
    // Tag 5 is embedded DataFragment (exempt from unknown-field rejection).
    FRAGMENT_DOMAIN_ROOT_SPEC => "FragmentDomainRoot", [1, 2, 3, 4, 5, 6], [
        (2, &FRAGMENT_L1_RUN_SPEC), (3, &FRAGMENT_BASE_PACK_REF_SPEC), (4, &FRAGMENT_LEAF_POINTER_SPEC),
    ];
    // Tag 4 is embedded IndexMetadata (exempt from unknown-field rejection).
    INDEX_DOMAIN_ROOT_SPEC => "IndexDomainRoot", [1, 2, 3, 4], [
        (2, &INDEX_L1_RUN_SPEC), (3, &INDEX_PACK_REF_SPEC),
    ];
    LSM_SUPERBLOCK_SPEC => "LsmSuperblock", [1, 2], [
        (1, &FRAGMENT_DOMAIN_ROOT_SPEC), (2, &INDEX_DOMAIN_ROOT_SPEC),
    ];
    // Tag 1 is embedded DeletionFile (exempt from unknown-field rejection).
    REPLACE_DELETION_FILE_SPEC => "FragmentDeltaAction.ReplaceDeletionFile", [1];
    REMOVE_FRAGMENT_SPEC => "FragmentDeltaAction.RemoveFragment", [];
    FILE_AT_POSITION_SPEC => "FragmentDeltaAction.FileAtPosition", [1, 2];
    PATCH_DATA_FILES_SPEC => "FragmentDeltaAction.PatchDataFiles", [1, 2, 3, 4], [
        (1, &FILE_AT_POSITION_SPEC), (2, &REPLACE_DELETION_FILE_SPEC),
    ];
    // Tag 3 is embedded DataFragment (exempt from unknown-field rejection).
    FRAGMENT_DELTA_ACTION_SPEC => "FragmentDeltaAction", [1, 2, 3, 4, 5, 6], [
        (4, &REPLACE_DELETION_FILE_SPEC), (5, &REMOVE_FRAGMENT_SPEC), (6, &PATCH_DATA_FILES_SPEC),
    ];
    REMOVE_INDEX_SPEC => "IndexDeltaAction.RemoveIndex", [];
    // Tag 2 is embedded IndexMetadata (exempt from unknown-field rejection).
    INDEX_DELTA_ACTION_SPEC => "IndexDeltaAction", [1, 2, 3], [(3, &REMOVE_INDEX_SPEC)];
    FRAGMENT_L0_INLINE_DELTA_SPEC => "FragmentL0InlineDelta", [1], [(1, &FRAGMENT_DELTA_ACTION_SPEC)];
    FRAGMENT_L0_ENTRY_SPEC => "FragmentL0Entry", [1, 2, 3], [
        (2, &FRAGMENT_L0_INLINE_DELTA_SPEC), (3, &FRAGMENT_DELTA_PACK_REF_SPEC),
    ];
    INDEX_L0_INLINE_DELTA_SPEC => "IndexL0InlineDelta", [1], [(1, &INDEX_DELTA_ACTION_SPEC)];
    INDEX_L0_ENTRY_SPEC => "IndexL0Entry", [1, 2, 3], [
        (2, &INDEX_L0_INLINE_DELTA_SPEC), (3, &INDEX_PACK_REF_SPEC),
    ];
    MANIFEST_LSM_METADATA_SPEC => "ManifestLsmMetadata", [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], [
        (5, &LSM_SUPERBLOCK_SPEC), (6, &RELATIVE_OBJECT_REF_SPEC),
        (7, &FRAGMENT_L0_ENTRY_SPEC), (8, &INDEX_L0_ENTRY_SPEC),
    ];
    LAYOUT_SHAPE_SPEC => "LayoutShape", [1, 2, 3, 4];
    LAYOUT_DICTIONARY_SPEC => "LayoutDictionary", [1], [(1, &LAYOUT_SHAPE_SPEC)];
    FRAGMENT_DELTA_LEAF_ENTRY_SPEC => "FragmentDeltaLeafEntry", [1, 2, 3, 4, 5];
    FRAGMENT_DELTA_LEAF_DIRECTORY_SPEC => "FragmentDeltaLeafDirectory", [1, 2], [(1, &FRAGMENT_DELTA_LEAF_ENTRY_SPEC)];
    INDEX_LEAF_ENTRY_SPEC => "IndexLeafEntry", [1, 2, 3, 4];
    INDEX_LEAF_DIRECTORY_SPEC => "IndexLeafDirectory", [1], [(1, &INDEX_LEAF_ENTRY_SPEC)];
    COMPACT_METADATA_FLUSH_SPEC => "CompactMetadata.Flush", [1, 2];
    COMPACT_METADATA_MERGE_SPEC => "CompactMetadata.Merge", [1, 2];
    COMPACT_METADATA_SPEC => "CompactMetadata", [1, 2, 3], [
        (2, &COMPACT_METADATA_FLUSH_SPEC), (3, &COMPACT_METADATA_MERGE_SPEC),
    ];
}

fn read_length_delimited_field(
    buf: &mut impl Buf,
    wire_type: WireType,
    parent_label: &str,
    child_label: &str,
    tag: u32,
) -> Result<Bytes> {
    if wire_type != WireType::LengthDelimited {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Expected length-delimited wire type for field {tag} ({child_label}) in {parent_label}"
            ),
        ));
    }
    let len = decode_varint(buf).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Failed to decode length for field {tag} ({child_label}) in {parent_label}: {e}"
            ),
        )
    })?;
    let len = usize::try_from(len)
        .ok()
        .filter(|&n| n <= buf.remaining())
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Truncated field {tag} ({child_label}) in {parent_label}"),
            )
        })?;
    Ok(buf.copy_to_bytes(len))
}

/// Recursively scan a protobuf wire payload against `spec` and reject any
/// unknown tag in the message or any strict child wrapper.
pub fn validate_strict_proto(bytes: &[u8], spec: &StrictProtoSpec) -> Result<()> {
    let mut slice = bytes;
    let ctx = DecodeContext::default();
    while !slice.is_empty() {
        let (tag, wire_type) = decode_key(&mut slice).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode protobuf key in {}: {e}", spec.label),
            )
        })?;
        if !spec.known_tags.contains(&tag) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Unknown protobuf field tag {tag} in {}", spec.label),
            ));
        }
        if let Some((_, child_spec)) = spec.children.iter().find(|(t, _)| *t == tag) {
            let child_bytes = read_length_delimited_field(
                &mut slice,
                wire_type,
                spec.label,
                child_spec.label,
                tag,
            )?;
            validate_strict_proto(&child_bytes, child_spec)?;
        } else {
            skip_field(wire_type, tag, &mut slice, ctx.clone()).map_err(|e| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Failed to skip protobuf field {tag} in {}: {e}", spec.label),
                )
            })?;
        }
    }
    Ok(())
}

/// Scan an enclosing protobuf message in `buf` and recursively validate every
/// occurrence of `target_tag` against `spec`, ignoring all other fields.
pub(crate) fn validate_strict_proto_field(
    mut buf: impl Buf,
    parent_label: &str,
    target_tag: u32,
    spec: &StrictProtoSpec,
) -> Result<()> {
    let ctx = DecodeContext::default();
    while buf.has_remaining() {
        let (tag, wire_type) = decode_key(&mut buf).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode protobuf key in {parent_label}: {e}"),
            )
        })?;
        if tag == target_tag {
            let slice =
                read_length_delimited_field(&mut buf, wire_type, parent_label, spec.label, tag)?;
            validate_strict_proto(&slice, spec)?;
        } else {
            skip_field(wire_type, tag, &mut buf, ctx.clone()).map_err(|e| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Failed to skip protobuf field {tag} in {parent_label}: {e}"),
                )
            })?;
        }
    }
    Ok(())
}

/// Decode a protobuf envelope after recursively rejecting any unknown tags in
/// `spec` and its strict wrapper children.
pub fn decode_strict_envelope_spec<M: Message + Default>(
    bytes: &[u8],
    spec: &StrictProtoSpec,
) -> Result<M> {
    validate_strict_proto(bytes, spec)?;
    M::decode(bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode {}: {e}", spec.label),
        )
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
        Some(pb::fragment_delta_action::Action::PatchDataFiles(patch)) => {
            for entry in &mut patch.files {
                if let Some(file) = &mut entry.file {
                    file.base_id.get_or_insert(base_id);
                }
            }
            if let Some(del) = patch
                .deletion
                .as_mut()
                .and_then(|d| d.deletion_file.as_mut())
            {
                del.base_id.get_or_insert(base_id);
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
    /// Exact number of entries in `DataFragment.files` across all live fragments.
    pub total_data_files: u64,
    /// Exact sum of `DataFile.file_size_bytes` across `DataFragment.files`.
    pub total_data_file_bytes: u64,
    /// Exact number of live fragments with an external deletion file (`<= total_fragments`).
    pub total_deletion_files: u64,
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
    pub fn validate(&self, manifest_version: u64, max_fragment_id: Option<u32>) -> Result<()> {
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
        if self.total_deletion_files > self.total_fragments {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "total_deletion_files ({}) exceeds total_fragments ({})",
                    self.total_deletion_files, self.total_fragments
                ),
            ));
        }
        if self.total_fragments == 0
            && (self.total_rows != 0
                || self.visible_rows != 0
                || self.total_data_files != 0
                || self.total_data_file_bytes != 0
                || self.total_deletion_files != 0)
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "empty ManifestLsmMetadata (total_fragments=0) has non-zero counts \
                     (total_rows={}, visible_rows={}, total_data_files={}, \
                     total_data_file_bytes={}, total_deletion_files={})",
                    self.total_rows,
                    self.visible_rows,
                    self.total_data_files,
                    self.total_data_file_bytes,
                    self.total_deletion_files
                ),
            ));
        }
        if self.total_data_files == 0 && self.total_data_file_bytes != 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "total_data_file_bytes is {} while total_data_files is 0",
                    self.total_data_file_bytes
                ),
            ));
        }
        if self.total_data_files > 0 && self.total_data_file_bytes < self.total_data_files {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "total_data_file_bytes ({}) is smaller than total_data_files ({}) \
                     (every data file must have file_size_bytes > 0)",
                    self.total_data_file_bytes, self.total_data_files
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
                validate_superblock(sb, manifest_version, max_fragment_id)?;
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
        )?;
        validate_index_l0_tail(&self.index_l0_tail, manifest_version, idx_mat_seq)?;
        Ok(())
    }
}

impl TryFrom<pb::ManifestLsmMetadata> for ManifestLsmMetadata {
    type Error = Error;

    fn try_from(p: pb::ManifestLsmMetadata) -> Result<Self> {
        if p.format_version != MANIFEST_LSM_FORMAT_VERSION {
            return Err(Error::not_supported(format!(
                "Unsupported Manifest LSM format_version {} (supported: {})",
                p.format_version, MANIFEST_LSM_FORMAT_VERSION
            )));
        }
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
            total_data_files: p.total_data_files,
            total_data_file_bytes: p.total_data_file_bytes,
            total_deletion_files: p.total_deletion_files,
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
            total_data_files: m.total_data_files,
            total_data_file_bytes: m.total_data_file_bytes,
            total_deletion_files: m.total_deletion_files,
            superblock: Some(superblock),
            fragment_l0_tail: m.fragment_l0_tail.clone(),
            index_l0_tail: m.index_l0_tail.clone(),
        }
    }
}
