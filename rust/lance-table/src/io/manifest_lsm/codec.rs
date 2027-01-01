// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Lossless Manifest LSM codecs, pack-local [`LayoutDictionary`],
//! portable Roaring bitmap helpers, and strict delta coalescing.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use lance_core::{Error, Result};
use prost::Message;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::feature_flags::CoveringContract;
pub use crate::format::manifest_lsm::{decode_roaring_bitmap_strict, validate_index_key};
use crate::format::pb::data_fragment::LastUpdatedAtVersionSequence;
use crate::format::pb::fragment_delta_action::patch_data_files::LastUpdatedAtVersionSequence as PatchVersions;
use crate::format::pb::fragment_delta_action::{
    Action, FileAtPosition, PatchDataFiles, ReplaceDeletionFile,
};
use crate::format::{DataFile, DeletionFile, Fragment, IndexMetadata, RowDatasetVersionMeta, pb};

/// Encode a 32-bit portable [`RoaringBitmap`] to uncompressed bytes.
pub fn encode_roaring_bitmap(bitmap: &RoaringBitmap) -> Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(bitmap.serialized_size());
    bitmap
        .serialize_into(&mut buf)
        .map_err(|e| Error::internal(format!("Failed to serialize RoaringBitmap: {e}")))?;
    Ok(buf)
}

/// Deterministic sort key for an index entry in `LSM_DOMAIN_INDEX`: `utf8(name) || 0x00 || uuid(16)`.
pub fn index_sort_key(name: &str, uuid: &Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(name.len() + 1 + 16);
    key.extend_from_slice(name.as_bytes());
    key.push(0);
    key.extend_from_slice(uuid.as_bytes());
    key
}

/// Encode [`IndexMetadata`] into a [`pb::IndexMetadata`] under the manifest's [`CoveringContract`].
pub fn index_metadata_to_pb(
    index: &IndexMetadata,
    contract: CoveringContract,
    track_minor_versions: bool,
) -> Result<pb::IndexMetadata> {
    let mut proto = index.to_manifest_proto(contract)?;
    if !track_minor_versions {
        proto.minor_version = None;
    }
    Ok(proto)
}

/// Encode [`IndexMetadata`] into raw protobuf bytes under the manifest's [`CoveringContract`].
pub fn encode_index_metadata(
    index: &IndexMetadata,
    contract: CoveringContract,
    track_minor_versions: bool,
) -> Result<Vec<u8>> {
    Ok(index_metadata_to_pb(index, contract, track_minor_versions)?.encode_to_vec())
}

/// Decode [`IndexMetadata`] from protobuf bytes under the manifest's [`CoveringContract`].
pub fn decode_index_metadata_bytes(
    bytes: &[u8],
    contract: CoveringContract,
) -> Result<IndexMetadata> {
    let proto = pb::IndexMetadata::decode(bytes).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode IndexMetadata: {e}"),
        )
    })?;
    IndexMetadata::from_manifest_proto(proto, contract)
}

/// Build an [`pb::IndexDeltaAction`] upserting an index segment.
pub fn make_upsert_idx_action(
    index: &IndexMetadata,
    contract: CoveringContract,
    track_minor_versions: bool,
) -> Result<pb::IndexDeltaAction> {
    let key = index_sort_key(&index.name, &index.uuid);
    validate_index_key(&key, "IndexDeltaAction.index_key")?;
    let proto = index_metadata_to_pb(index, contract, track_minor_versions)?;
    Ok(pb::IndexDeltaAction {
        index_key: key,
        action: Some(pb::index_delta_action::Action::UpsertIndexMetadata(proto)),
    })
}

/// Build an [`pb::IndexDeltaAction`] removing an index segment.
pub fn make_remove_idx_action(name: &str, uuid: &Uuid) -> Result<pb::IndexDeltaAction> {
    let key = index_sort_key(name, uuid);
    validate_index_key(&key, "IndexDeltaAction.index_key")?;
    Ok(pb::IndexDeltaAction {
        index_key: key,
        action: Some(pb::index_delta_action::Action::RemoveIndex(
            pb::index_delta_action::RemoveIndex {},
        )),
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct LayoutShapeKey {
    fields: Arc<[i32]>,
    column_indices: Arc<[i32]>,
    file_major_version: u32,
    file_minor_version: u32,
}

impl From<&DataFile> for LayoutShapeKey {
    fn from(file: &DataFile) -> Self {
        Self {
            fields: Arc::clone(&file.fields),
            column_indices: Arc::clone(&file.column_indices),
            file_major_version: file.file_major_version,
            file_minor_version: file.file_minor_version,
        }
    }
}

impl From<&pb::DataFile> for LayoutShapeKey {
    fn from(file: &pb::DataFile) -> Self {
        Self {
            fields: Arc::from(file.fields.as_slice()),
            column_indices: Arc::from(file.column_indices.as_slice()),
            file_major_version: file.file_major_version,
            file_minor_version: file.file_minor_version,
        }
    }
}

/// Builder for a pack-local [`pb::LayoutDictionary`].
#[derive(Debug, Default)]
pub struct LayoutDictBuilder {
    shape_to_id: HashMap<LayoutShapeKey, u32>,
    shapes: Vec<pb::LayoutShape>,
}

impl LayoutDictBuilder {
    pub fn new() -> Self {
        Self::default()
    }

    /// Intern a [`DataFile`]'s layout shape and return its zero-based `layout_shape_id`.
    pub fn intern(&mut self, file: &DataFile) -> u32 {
        if self.matches_first_shape(
            &file.fields,
            &file.column_indices,
            file.file_major_version,
            file.file_minor_version,
        ) {
            return 0;
        }
        self.intern_key(LayoutShapeKey::from(file))
    }

    /// Intern a [`pb::DataFile`]'s layout shape and return its zero-based `layout_shape_id`.
    pub fn intern_pb(&mut self, file: &pb::DataFile) -> u32 {
        if self.matches_first_shape(
            &file.fields,
            &file.column_indices,
            file.file_major_version,
            file.file_minor_version,
        ) {
            return 0;
        }
        self.intern_key(LayoutShapeKey::from(file))
    }

    // A backfill adds a second layout, but most files still use the first.
    // Check that entry by content before allocating a key or hashing wide lists.
    fn matches_first_shape(&self, fields: &[i32], columns: &[i32], major: u32, minor: u32) -> bool {
        matches!(self.shapes.first(), Some(shape)
            if shape.file_major_version == major
                && shape.file_minor_version == minor
                && shape.fields == fields
                && shape.column_indices == columns)
    }

    fn intern_key(&mut self, key: LayoutShapeKey) -> u32 {
        if let Some(&id) = self.shape_to_id.get(&key) {
            return id;
        }
        let id = self.shapes.len() as u32;
        self.shapes.push(pb::LayoutShape {
            fields: key.fields.to_vec(),
            column_indices: key.column_indices.to_vec(),
            file_major_version: key.file_major_version,
            file_minor_version: key.file_minor_version,
        });
        self.shape_to_id.insert(key, id);
        id
    }

    pub fn is_empty(&self) -> bool {
        self.shapes.is_empty()
    }

    pub fn build(self) -> pb::LayoutDictionary {
        pb::LayoutDictionary {
            shapes: self.shapes,
        }
    }
}

/// Pre-decoded pack-local [`pb::LayoutDictionary`] with `Arc<[i32]>` sharing for zero-copy
/// `DataFile` reconstruction across fragments in a pack.
#[derive(Debug, Clone, Default)]
pub struct LayoutDictResolver {
    shapes: Vec<ResolvedLayoutShape>,
}

#[derive(Debug, Clone)]
pub struct ResolvedLayoutShape {
    pub fields: Arc<[i32]>,
    pub column_indices: Arc<[i32]>,
    pub file_major_version: u32,
    pub file_minor_version: u32,
}

impl LayoutDictResolver {
    pub fn from_proto(dict: &pb::LayoutDictionary) -> Self {
        let shapes = dict
            .shapes
            .iter()
            .map(|s| ResolvedLayoutShape {
                fields: Arc::from(s.fields.as_slice()),
                column_indices: Arc::from(s.column_indices.as_slice()),
                file_major_version: s.file_major_version,
                file_minor_version: s.file_minor_version,
            })
            .collect();
        Self { shapes }
    }

    pub fn is_empty(&self) -> bool {
        self.shapes.is_empty()
    }

    pub fn len(&self) -> usize {
        self.shapes.len()
    }

    pub fn get(&self, shape_id: u32) -> Result<&ResolvedLayoutShape> {
        self.shapes.get(shape_id as usize).ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Invalid layout_shape_id {shape_id} (dictionary has {} shapes)",
                    self.shapes.len()
                ),
            )
        })
    }

    pub fn approx_bytes(&self) -> usize {
        self.shapes
            .iter()
            .map(|s| {
                std::mem::size_of::<ResolvedLayoutShape>()
                    + (s.fields.len() + s.column_indices.len()) * std::mem::size_of::<i32>()
            })
            .sum()
    }
}

/// Exact physical row count required by Manifest LSM.
pub fn fragment_physical_rows(fragment: &Fragment) -> Result<u64> {
    let Some(phys) = fragment.physical_rows else {
        return Err(Error::not_supported(format!(
            "Manifest LSM requires known physical_rows on every live fragment (fragment {} has unknown physical_rows)",
            fragment.id
        )));
    };
    Ok(phys as u64)
}

/// Exact visible row count (`physical_rows - num_deleted_rows`) required by Manifest LSM.
pub fn fragment_visible_rows(fragment: &Fragment) -> Result<u64> {
    let phys = fragment_physical_rows(fragment)?;
    let deleted = match &fragment.deletion_file {
        None => 0u64,
        Some(df) => {
            let Some(d) = df.num_deleted_rows else {
                return Err(Error::not_supported(format!(
                    "Manifest LSM requires known num_deleted_rows on every deletion file (fragment {} has unknown num_deleted_rows)",
                    fragment.id
                )));
            };
            d as u64
        }
    };
    phys.checked_sub(deleted).ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Fragment {} has num_deleted_rows ({deleted}) > physical_rows ({phys})",
                fragment.id
            ),
        )
    })
}

/// Exact Manifest LSM counts contributed by one live [`Fragment`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FragmentLsmCounts {
    pub physical_rows: u64,
    pub visible_rows: u64,
    pub data_files: u64,
    pub data_file_bytes: u64,
    pub deletion_files: u64,
}

/// Compute exact Manifest LSM counts contributed by a single live [`Fragment`].
///
/// Requires known `physical_rows`, known `num_deleted_rows` when a deletion file
/// is present, and a recorded `file_size_bytes` on every file in `fragment.files`.
/// Overlay files and inline deletion vectors are excluded from file counts and
/// overlay files are not required to carry a recorded size.
pub fn fragment_lsm_counts(fragment: &Fragment) -> Result<FragmentLsmCounts> {
    let physical_rows = fragment_physical_rows(fragment)?;
    let visible_rows = fragment_visible_rows(fragment)?;
    let mut data_file_bytes = 0u64;
    for file in &fragment.files {
        let Some(size) = file.file_size_bytes.get() else {
            return Err(Error::not_supported(format!(
                "Manifest LSM requires recorded file_size_bytes on every data file (fragment {} file '{}' has unknown file_size_bytes)",
                fragment.id, file.path
            )));
        };
        data_file_bytes = data_file_bytes.checked_add(size.get()).ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Fragment {} total_data_file_bytes overflowed u64",
                    fragment.id
                ),
            )
        })?;
    }
    let data_files = fragment.files.len() as u64;
    let deletion_files = u64::from(
        fragment
            .deletion_file
            .as_ref()
            .is_some_and(|df| !df.is_inline()),
    );
    Ok(FragmentLsmCounts {
        physical_rows,
        visible_rows,
        data_files,
        data_file_bytes,
        deletion_files,
    })
}

/// Exact visible row count from a protobuf [`pb::DataFragment`].
pub fn pb_fragment_visible_rows(frag: &pb::DataFragment) -> Result<u64> {
    let phys = frag.physical_rows;
    let deleted = frag
        .deletion_file
        .as_ref()
        .map_or(0u64, |df| df.num_deleted_rows);
    phys.checked_sub(deleted).ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "DataFragment {} has num_deleted_rows ({deleted}) > physical_rows ({phys})",
                frag.id
            ),
        )
    })
}

fn checked_visible_delta(before: u64, after: u64) -> Result<i64> {
    let delta = i128::from(after) - i128::from(before);
    i64::try_from(delta).map_err(|_| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("visible_rows_delta overflow ({after} - {before})"),
        )
    })
}

/// Build an authoritative [`pb::FragmentDeltaAction`] upserting `next` (with optional `prev`).
pub fn make_upsert_frag_action(
    prev: Option<&Fragment>,
    next: &Fragment,
) -> Result<pb::FragmentDeltaAction> {
    let prev_vis = match prev {
        Some(p) => fragment_lsm_counts(p)?.visible_rows,
        None => 0,
    };
    let next_vis = fragment_lsm_counts(next)?.visible_rows;
    let visible_rows_delta = checked_visible_delta(prev_vis, next_vis)?;
    Ok(pb::FragmentDeltaAction {
        fragment_id: next.id,
        visible_rows_delta,
        action: Some(pb::fragment_delta_action::Action::UpsertFragment(
            pb::DataFragment::from(next),
        )),
    })
}

/// Build an authoritative [`pb::FragmentDeltaAction`] replacing/clearing the deletion file.
pub fn make_replace_deletion_action(
    prev: &Fragment,
    new_deletion: Option<&DeletionFile>,
) -> Result<pb::FragmentDeltaAction> {
    let prev_vis = fragment_visible_rows(prev)?;
    let phys = fragment_physical_rows(prev)?;
    let new_del = match new_deletion {
        None => 0u64,
        Some(df) => df.num_deleted_rows.ok_or_else(|| {
            Error::not_supported(format!(
                "Manifest LSM requires known num_deleted_rows on deletion file (fragment {})",
                prev.id
            ))
        })? as u64,
    };
    let next_vis = phys.checked_sub(new_del).ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Fragment {} replacement deletion count ({new_del}) > physical_rows ({phys})",
                prev.id
            ),
        )
    })?;
    let visible_rows_delta = checked_visible_delta(prev_vis, next_vis)?;
    Ok(pb::FragmentDeltaAction {
        fragment_id: prev.id,
        visible_rows_delta,
        action: Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(
            pb::fragment_delta_action::ReplaceDeletionFile {
                deletion_file: new_deletion.map(pb::DeletionFile::from),
            },
        )),
    })
}

/// Build an authoritative [`pb::FragmentDeltaAction`] removing an existing live fragment.
pub fn make_remove_frag_action(prev: &Fragment) -> Result<pb::FragmentDeltaAction> {
    let prev_vis = fragment_visible_rows(prev)?;
    let visible_rows_delta = checked_visible_delta(prev_vis, 0)?;
    Ok(pb::FragmentDeltaAction {
        fragment_id: prev.id,
        visible_rows_delta,
        action: Some(pb::fragment_delta_action::Action::RemoveFragment(
            pb::fragment_delta_action::RemoveFragment {},
        )),
    })
}

/// Encode a `(prev, next)` fragment transition into the minimal spec-compliant
/// [`pb::FragmentDeltaAction`]:
/// - Deletion-only update -> `ReplaceDeletionFile`
/// - Appends and in-place changes, optionally with new row update versions -> `PatchDataFiles`
/// - Any other change or insertion -> `UpsertFragment`
pub fn encode_fragment_delta(
    prev: Option<&Fragment>,
    next: &Fragment,
) -> Result<pb::FragmentDeltaAction> {
    let Some(p) = prev else {
        return make_upsert_frag_action(None, next);
    };
    if p.id != next.id
        || p.physical_rows != next.physical_rows
        || p.row_id_meta != next.row_id_meta
        || p.created_at_version_meta != next.created_at_version_meta
        || p.overlays != next.overlays
        || p.clustering_id != next.clustering_id
        || p.metadata != next.metadata
        || p.files.len() > next.files.len()
    {
        return make_upsert_frag_action(prev, next);
    }

    let versions_changed = p.last_updated_at_version_meta != next.last_updated_at_version_meta;
    let mut files = Vec::with_capacity(next.files.len() - p.files.len());
    let mut displaced = HashSet::new();
    for (i, file) in next.files.iter().enumerate() {
        if let Some(old) = p.files.get(i) {
            if old == file {
                continue;
            }
            if (old.base_id, &old.path) != (file.base_id, &file.path) {
                displaced.insert((old.base_id, &old.path));
            }
        }
        files.push(FileAtPosition {
            position: u32::try_from(i).map_err(|_| {
                Error::invalid_input(format!(
                    "Fragment {} file position {i} exceeds u32::MAX",
                    p.id
                ))
            })?,
            file: Some(file.into()),
        });
    }
    if files.is_empty() && !versions_changed {
        return make_replace_deletion_action(p, next.deletion_file.as_ref());
    }
    // A removal followed by an append can leave the length unchanged. A displaced
    // file that reappears at a different position is a move, even if its fields changed.
    if files.is_empty()
        || p.deletion_file != next.deletion_file
        || files
            .iter()
            .filter_map(|entry| entry.file.as_ref())
            .any(|file| displaced.contains(&(file.base_id, &file.path)))
    {
        return make_upsert_frag_action(prev, next);
    }
    let last_updated_at_version_sequence = if versions_changed {
        Some(match &next.last_updated_at_version_meta {
            Some(RowDatasetVersionMeta::Inline(data)) => {
                PatchVersions::InlineLastUpdatedAtVersions(data.to_vec())
            }
            Some(RowDatasetVersionMeta::Column) => {
                PatchVersions::ColumnLastUpdatedAtVersions(pb::RowLineageColumn {})
            }
            None => return make_upsert_frag_action(prev, next),
        })
    } else {
        None
    };
    fragment_lsm_counts(p)?;
    fragment_lsm_counts(next)?;
    Ok(pb::FragmentDeltaAction {
        fragment_id: p.id,
        visible_rows_delta: 0,
        action: Some(Action::PatchDataFiles(PatchDataFiles {
            files,
            deletion: None,
            last_updated_at_version_sequence,
        })),
    })
}

/// Exact signed `visible_rows_delta` carried by a [`pb::FragmentDeltaAction`].
pub fn action_visible_rows_delta(action: &pb::FragmentDeltaAction) -> i64 {
    action.visible_rows_delta
}

// Apply the same positional rules to resident fragments and to protobuf upserts
// during compaction, without re-encoding the unchanged part of a wide fragment.
fn apply_file_patch<T>(
    id: u64,
    files: &mut Vec<T>,
    update: Action,
    decode: impl Fn(pb::DataFile) -> Result<T>,
) -> Result<(
    Option<ReplaceDeletionFile>,
    Option<LastUpdatedAtVersionSequence>,
)> {
    let patch = match update {
        Action::ReplaceDeletionFile(rep) => return Ok((Some(rep), None)),
        Action::PatchDataFiles(patch) => patch,
        _ => {
            return Err(Error::internal(format!(
                "Expected partial update for fragment {id}"
            )));
        }
    };
    // The leaf budget charges capacity. One append must not double a wide list.
    let appended = patch
        .files
        .iter()
        .rev()
        .take_while(|f| f.position as usize >= files.len())
        .count();
    files.reserve_exact(appended);
    for change in patch.files {
        let i = change.position as usize;
        let file = decode(change.file.ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Missing file at position {i} in fragment {id}"),
            )
        })?)?;
        if i == files.len() {
            files.push(file);
        } else if let Some(slot) = files.get_mut(i) {
            *slot = file;
        } else {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Fragment {id} file position {i} exceeds file count {}",
                    files.len()
                ),
            ));
        }
    }
    let versions = patch.last_updated_at_version_sequence.map(|seq| match seq {
        PatchVersions::InlineLastUpdatedAtVersions(data) => {
            LastUpdatedAtVersionSequence::InlineLastUpdatedAtVersions(data)
        }
        PatchVersions::ColumnLastUpdatedAtVersions(column) => {
            LastUpdatedAtVersionSequence::ColumnLastUpdatedAtVersions(column)
        }
    });
    Ok((patch.deletion, versions))
}

/// Coalesce two chronological [`pb::FragmentDeltaAction`]s for the same `fragment_id`
/// (`older` followed by `newer`) into one equivalent action (or `Ok(None)` if an
/// insertion and removal in the same interval cancel out when `had_prior_before_interval`
/// is handled by the caller).
///
/// Always returns the net combined action; compaction uses `coalesce_frag_actions_for_interval`
/// to cancel insert+remove pairs when no prior fragment existed.
pub fn coalesce_frag_actions(
    older: pb::FragmentDeltaAction,
    newer: pb::FragmentDeltaAction,
) -> Result<pb::FragmentDeltaAction> {
    if older.fragment_id != newer.fragment_id {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Cannot coalesce actions for different fragment IDs ({} vs {})",
                older.fragment_id, newer.fragment_id
            ),
        ));
    }
    let fragment_id = older.fragment_id;
    let visible_rows_delta = older
        .visible_rows_delta
        .checked_add(newer.visible_rows_delta)
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("visible_rows_delta overflow coalescing fragment {fragment_id}"),
            )
        })?;

    for delta in [&older, &newer] {
        if let Some(Action::PatchDataFiles(patch)) = &delta.action {
            patch.validate(fragment_id, delta.visible_rows_delta)?;
        }
    }
    let action = match (older.action, newer.action) {
        (None, _) | (_, None) => {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("FragmentDeltaAction for fragment {fragment_id} is missing oneof arm"),
            ));
        }
        // Any action followed by UpsertFragment becomes that UpsertFragment.
        (_, Some(Action::UpsertFragment(frag))) => Action::UpsertFragment(frag),
        (
            Some(Action::UpsertFragment(mut frag)),
            Some(update @ (Action::ReplaceDeletionFile(_) | Action::PatchDataFiles(_))),
        ) => {
            let before_vis = pb_fragment_visible_rows(&frag)?;
            let (deletion, versions) = apply_file_patch(fragment_id, &mut frag.files, update, Ok)?;
            if let Some(versions) = versions {
                frag.last_updated_at_version_sequence = Some(versions);
            }
            if let Some(rep) = deletion {
                frag.deletion_file = rep.deletion_file;
            }
            let after_vis = pb_fragment_visible_rows(&frag)?;
            let expected_step = checked_visible_delta(before_vis, after_vis)?;
            if expected_step != newer.visible_rows_delta {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {fragment_id} update visible_rows_delta ({}) disagrees with recomputed ({expected_step})",
                        newer.visible_rows_delta
                    ),
                ));
            }
            Action::UpsertFragment(frag)
        }
        // ReplaceDeletionFile + ReplaceDeletionFile keeps the newer deletion file.
        (Some(Action::ReplaceDeletionFile(_)), Some(Action::ReplaceDeletionFile(rep))) => {
            Action::ReplaceDeletionFile(rep)
        }
        (Some(Action::PatchDataFiles(mut patch)), Some(Action::ReplaceDeletionFile(rep))) => {
            patch.deletion = Some(rep);
            Action::PatchDataFiles(patch)
        }
        (Some(Action::ReplaceDeletionFile(rep)), Some(Action::PatchDataFiles(mut patch))) => {
            patch.deletion.get_or_insert(rep);
            Action::PatchDataFiles(patch)
        }
        (Some(Action::PatchDataFiles(old)), Some(Action::PatchDataFiles(mut patch))) => {
            // Stable sorting keeps the newest descriptor first at each position.
            patch.files.extend(old.files);
            patch.files.sort_by_key(|entry| entry.position);
            patch.files.dedup_by_key(|entry| entry.position);
            patch.deletion = patch.deletion.or(old.deletion);
            patch.last_updated_at_version_sequence = patch
                .last_updated_at_version_sequence
                .or(old.last_updated_at_version_sequence);
            Action::PatchDataFiles(patch)
        }
        (Some(Action::RemoveFragment(_)), _) => {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("Fragment {fragment_id} delta applied after RemoveFragment"),
            ));
        }
        (Some(Action::UpsertFragment(frag)), Some(Action::RemoveFragment(rem))) => {
            let before_vis = pb_fragment_visible_rows(&frag)?;
            let expected_step = checked_visible_delta(before_vis, 0)?;
            if expected_step != newer.visible_rows_delta {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {fragment_id} remove_fragment visible_rows_delta ({}) disagrees with recomputed ({expected_step})",
                        newer.visible_rows_delta
                    ),
                ));
            }
            Action::RemoveFragment(rem)
        }
        (
            Some(Action::PatchDataFiles(_) | Action::ReplaceDeletionFile(_)),
            Some(Action::RemoveFragment(rem)),
        ) => Action::RemoveFragment(rem),
    };

    Ok(pb::FragmentDeltaAction {
        fragment_id,
        visible_rows_delta,
        action: Some(action),
    })
}

/// Apply one [`pb::FragmentDeltaAction`] onto an optional prior [`Fragment`], verifying
/// preconditions and `visible_rows_delta` agreement per spec.
pub fn apply_frag_action_to_state(
    prev: Option<Fragment>,
    action: pb::FragmentDeltaAction,
) -> Result<Option<Fragment>> {
    let fid = action.fragment_id;
    let prev_vis = match &prev {
        Some(p) => fragment_visible_rows(p)?,
        None => 0,
    };

    let next = match action.action {
        Some(Action::UpsertFragment(pb_frag)) => {
            if pb_frag.id != fid {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "UpsertFragment id ({}) does not match action fragment_id ({fid})",
                        pb_frag.id
                    ),
                ));
            }
            if let Some(file) = pb_frag.files.iter().find(|f| f.file_size_bytes == 0) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "UpsertFragment {fid} data file '{}' is missing recorded file_size_bytes",
                        file.path
                    ),
                ));
            }
            let frag = Fragment::try_from(pb_frag)?;
            let next_vis = fragment_visible_rows(&frag)?;
            let expected = checked_visible_delta(prev_vis, next_vis)?;
            if expected != action.visible_rows_delta {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {fid} upsert visible_rows_delta ({}) disagrees with recomputed ({expected})",
                        action.visible_rows_delta
                    ),
                ));
            }
            Some(frag)
        }
        Some(update @ (Action::ReplaceDeletionFile(_) | Action::PatchDataFiles(_))) => {
            let mut frag = prev.filter(|f| f.id == fid).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Update targets absent fragment {fid}"),
                )
            })?;
            if let Action::PatchDataFiles(patch) = &update {
                patch.validate(fid, action.visible_rows_delta)?;
            }
            let (deletion, versions) =
                apply_file_patch(fid, &mut frag.files, update, DataFile::try_from)?;
            if let Some(versions) = versions {
                frag.last_updated_at_version_meta = Some(versions.try_into()?);
            }
            if let Some(rep) = deletion {
                frag.deletion_file = rep.deletion_file.map(DeletionFile::try_from).transpose()?;
            }
            let next_vis = fragment_visible_rows(&frag)?;
            let expected = checked_visible_delta(prev_vis, next_vis)?;
            if expected != action.visible_rows_delta {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {fid} update visible_rows_delta ({}) disagrees with recomputed ({expected})",
                        action.visible_rows_delta
                    ),
                ));
            }
            Some(frag)
        }
        Some(Action::RemoveFragment(_)) => {
            let _prior = prev.ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("RemoveFragment targets absent fragment {fid}"),
                )
            })?;
            let expected = checked_visible_delta(prev_vis, 0)?;
            if expected != action.visible_rows_delta {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {fid} remove_fragment visible_rows_delta ({}) disagrees with recomputed ({expected})",
                        action.visible_rows_delta
                    ),
                ));
            }
            None
        }
        None => {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!("FragmentDeltaAction for fragment {fid} is missing oneof arm"),
            ));
        }
    };
    Ok(next)
}

/// Apply one [`pb::IndexDeltaAction`] onto an optional prior [`IndexMetadata`].
pub fn apply_idx_action_to_state(
    prev: Option<IndexMetadata>,
    action: pb::IndexDeltaAction,
    contract: CoveringContract,
) -> Result<Option<IndexMetadata>> {
    let (expected_name, expected_uuid) =
        validate_index_key(&action.index_key, "IndexDeltaAction.index_key")?;
    match action.action {
        Some(pb::index_delta_action::Action::UpsertIndexMetadata(proto)) => {
            let meta = IndexMetadata::from_manifest_proto(proto, contract)?;
            if meta.name != expected_name || *meta.uuid.as_bytes() != expected_uuid {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "IndexDeltaAction upsert_index_metadata does not match index_key",
                ));
            }
            Ok(Some(meta))
        }
        Some(pb::index_delta_action::Action::RemoveIndex(_)) => {
            if prev.is_none() {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("RemoveIndex targets absent index key '{expected_name}'"),
                ));
            }
            Ok(None)
        }
        None => Err(Error::corrupt_file_named(
            "manifest_lsm",
            "IndexDeltaAction is missing oneof arm",
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZero;

    use bytes::Bytes;
    use lance_file::version::ConcreteFileVersion;

    use super::super::arrow_leaf::{
        LeafSchemaKind, decode_leaf_ipc_batch, encode_frag_base_leaf_ipc,
        materialize_frag_base_batch,
    };
    use super::*;
    use crate::format::overlay::{DataOverlayFile, OverlayCoverage};
    use crate::format::{DeletionFileType, RowIdMeta};

    fn rich_fragment(id: u64) -> Fragment {
        let mut df1 = DataFile::new(
            format!("{id:08x}-a.lance"),
            vec![0, -2, 1, -3],
            vec![0, -1, 1, 2],
            ConcreteFileVersion::V2_2,
            NonZero::new(12345),
            Some(2),
        );
        df1.file_metadata_size_bytes = NonZero::new(512);

        let overlay_df = DataFile::new(
            format!("{id:08x}-ov.lance"),
            vec![1],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(2048),
            None,
        );
        let mut bm = RoaringBitmap::new();
        bm.insert(3);
        bm.insert(7);
        let overlay = DataOverlayFile {
            data_file: overlay_df,
            coverage: OverlayCoverage::Shared(bm.into()),
            committed_version: 9,
        };
        let mut del = DeletionFile {
            read_version: 4,
            id: 99,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(2),
            base_id: Some(1),
            path: Some("_deletions/custom.bin".to_string()),
            inline: None,
        };
        if id % 2 == 1 {
            del.path = None;
            del.inline = Some(Bytes::from_static(b"fake-roaring"));
        }
        let mut metadata = HashMap::new();
        metadata.insert("custom_key".to_string(), "custom_val".to_string());
        Fragment {
            id,
            files: vec![df1],
            deletion_file: Some(del),
            physical_rows: Some(100),
            row_id_meta: Some(RowIdMeta::Column),
            created_at_version_meta: Some(RowDatasetVersionMeta::Inline(vec![1, 2, 3].into())),
            last_updated_at_version_meta: Some(RowDatasetVersionMeta::Column),
            overlays: vec![overlay],
            clustering_id: Some(7),
            metadata,
        }
    }

    #[rstest::rstest]
    #[case::delete(false, -2)]
    #[case::clear(true, 2)]
    fn file_patches_compose_with_deletion_changes(#[case] clear: bool, #[case] delta: i64) {
        let mut base = rich_fragment(4);
        let deletion = if clear {
            None
        } else {
            base.deletion_file.take()
        };
        let mut added = base.clone();
        added.files.push(base.files[0].clone());
        added.files[1].path = "added.lance".into();
        added.last_updated_at_version_meta = base.created_at_version_meta.clone();
        let append = encode_fragment_delta(Some(&base), &added).unwrap();
        let delete = make_replace_deletion_action(&added, deletion.as_ref()).unwrap();
        let mut replaced = added.clone();
        replaced.files[1].path = "replacement.lance".into();
        let replace = encode_fragment_delta(Some(&added), &replaced).unwrap();
        assert!(
            matches!(&replace.action, Some(Action::PatchDataFiles(patch))
            if patch.last_updated_at_version_sequence.is_none())
        );
        replaced.deletion_file = deletion;

        for (first, second) in [(append.clone(), delete.clone()), (delete, append)] {
            let combined = coalesce_frag_actions(first, second).unwrap();
            let action = coalesce_frag_actions(combined, replace.clone()).unwrap();
            let Some(Action::PatchDataFiles(patch)) = &action.action else {
                panic!("expected a patch");
            };
            assert_eq!(patch.files.len(), 1);
            assert_eq!(patch.files[0].position, 1);
            assert_eq!(action.visible_rows_delta, delta);
            assert_eq!(
                apply_frag_action_to_state(Some(base.clone()), action.clone())
                    .unwrap()
                    .as_ref(),
                Some(&replaced)
            );
            let insert = make_upsert_frag_action(None, &base).unwrap();
            let folded = coalesce_frag_actions(insert, action).unwrap();
            assert_eq!(
                apply_frag_action_to_state(None, folded).unwrap().as_ref(),
                Some(&replaced)
            );
        }
    }

    #[test]
    fn file_patches_keep_latest_versions_across_multiple_slots() {
        let base = rich_fragment(4);
        let mut first = base.clone();
        first.files[0].path = "first.lance".into();
        first.last_updated_at_version_meta = first.created_at_version_meta.clone();
        let mut next = first.clone();
        next.files[0].path = "new.lance".into();
        for path in ["second.lance", "third.lance"] {
            let mut file = first.files[0].clone();
            file.path = path.into();
            next.files.push(file);
        }
        next.last_updated_at_version_meta = Some(RowDatasetVersionMeta::Column);
        let older = encode_fragment_delta(Some(&base), &first).unwrap();
        let newer = encode_fragment_delta(Some(&first), &next).unwrap();
        let action = coalesce_frag_actions(older, newer).unwrap();
        let Some(Action::PatchDataFiles(patch)) = &action.action else {
            panic!("expected a patch");
        };
        assert_eq!(patch.files.len(), 3);
        assert!(matches!(
            patch.last_updated_at_version_sequence,
            Some(PatchVersions::ColumnLastUpdatedAtVersions(_))
        ));
        assert_eq!(
            apply_frag_action_to_state(Some(base), action).unwrap(),
            Some(next)
        );
    }

    #[test]
    fn file_patches_reject_gaps_and_fall_back_for_mixed_changes() {
        let base = rich_fragment(4);
        let mut next = base.clone();
        next.files.push(base.files[0].clone());
        let mut patch = encode_fragment_delta(Some(&base), &next).unwrap();
        let Some(Action::PatchDataFiles(update)) = &mut patch.action else {
            panic!("expected a patch");
        };
        update.files[0].position = 2;
        let err = apply_frag_action_to_state(Some(base.clone()), patch).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }));
        assert!(err.to_string().contains("position 2 exceeds file count 1"));
        let mut bad_file = next.clone();
        bad_file.files[1].path.clear();
        let bad = encode_fragment_delta(Some(&base), &bad_file).unwrap();
        let err = super::super::arrow_leaf::encode_frag_delta_leaf_ipc(&[bad], None).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }));
        assert!(err.to_string().contains("nonempty path"));

        next.deletion_file = None;
        assert!(matches!(
            encode_fragment_delta(Some(&base), &next).unwrap().action,
            Some(Action::UpsertFragment(_))
        ));
        next.deletion_file = base.deletion_file.clone();
        next.files[0].path = "changed.lance".into();
        // The old file moved from slot 0 to 1, despite the increase in length.
        assert!(matches!(
            encode_fragment_delta(Some(&base), &next).unwrap().action,
            Some(Action::UpsertFragment(_))
        ));
        assert!(matches!(
            encode_fragment_delta(Some(&next), &base).unwrap().action,
            Some(Action::UpsertFragment(_))
        ));
    }

    #[rstest::rstest]
    #[case::field_ids(true)]
    #[case::physical_positions(false)]
    fn layout_ids_follow_contents_across_reused_allocations(#[case] change_fields: bool) {
        let mut file = rich_fragment(1).files.remove(0);
        let mut dict = LayoutDictBuilder::default();
        let original = dict.intern(&file);

        // A uniquely owned slice can change in place. Temporary fragments in
        // delta encoding can also release both slices between calls.
        if change_fields {
            Arc::make_mut(&mut file.fields)[0] = 12;
        } else {
            Arc::make_mut(&mut file.column_indices).swap(0, 2);
        }
        let replacement = dict.intern(&file);
        assert_ne!(original, replacement);
        // Re-interning the mutated file must deduplicate to `replacement`.
        assert_eq!(dict.intern(&file), replacement);

        let pb_dict = dict.build();
        assert_eq!(pb_dict.shapes.len(), 2);
        let resolver = LayoutDictResolver::from_proto(&pb_dict);
        let orig_shape = resolver.get(original).unwrap();
        let repl_shape = resolver.get(replacement).unwrap();
        if change_fields {
            assert_eq!(orig_shape.fields.as_ref(), &[0, -2, 1, -3]);
            assert_eq!(repl_shape.fields.as_ref(), &[12, -2, 1, -3]);
        } else {
            assert_eq!(orig_shape.column_indices.as_ref(), &[0, -1, 1, 2]);
            assert_eq!(repl_shape.column_indices.as_ref(), &[1, -1, 0, 2]);
        }
        assert!(resolver.approx_bytes() > 0);
    }

    #[test]
    fn first_layout_stays_reusable_after_backfill() {
        let file = rich_fragment(0).files.remove(0);
        let mut dict = LayoutDictBuilder::default();
        assert_eq!(dict.intern(&file), 0);
        let mut other = pb::DataFile::from(&file);
        other.file_minor_version += 1;
        assert_eq!(dict.intern_pb(&other), 1);
        assert_eq!(dict.intern(&file), 0);
        assert_eq!(dict.intern_pb(&pb::DataFile::from(&file)), 0);
        assert_eq!(dict.intern_pb(&other), 1);
        other.file_major_version += 1;
        assert_eq!(dict.intern_pb(&other), 2);
        assert_eq!(dict.build().shapes.len(), 3);
    }

    #[test]
    fn fragment_lsm_counts_enforces_file_sizes_and_excludes_overlays_and_inline_deletions() {
        // External deletion file is counted; overlay file (even with unknown size) is not.
        let mut f0 = rich_fragment(0);
        f0.overlays[0].data_file.file_size_bytes = Default::default();
        let c0 = fragment_lsm_counts(&f0).unwrap();
        assert_eq!(
            c0,
            FragmentLsmCounts {
                physical_rows: 100,
                visible_rows: 98,
                data_files: 1,
                data_file_bytes: 12345,
                deletion_files: 1,
            }
        );

        // Inline deletion vector is not counted as a deletion file.
        let f1 = rich_fragment(1);
        let c1 = fragment_lsm_counts(&f1).unwrap();
        assert_eq!(c1.deletion_files, 0);
        assert_eq!(c1.data_files, 1);
        assert_eq!(c1.data_file_bytes, 12345);

        // Missing file_size_bytes on DataFragment.files must fail, never count as 0.
        let mut bad = f0.clone();
        bad.files[0].file_size_bytes = Default::default();
        let err = fragment_lsm_counts(&bad).unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");
        let err = make_upsert_frag_action(None, &bad).unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");

        // Byte sum overflow must fail closed.
        let mut overflow = f0;
        overflow.files.push(DataFile::new(
            "huge.lance",
            vec![2],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(u64::MAX),
            None,
        ));
        let err = fragment_lsm_counts(&overflow).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");
    }

    #[test]
    fn shallow_clone_stamps_base_id_on_inline_l0_actions() {
        use std::collections::HashMap;
        use std::sync::Arc;

        use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
        use lance_core::datatypes::Schema;

        use crate::feature_flags::{
            FLAG_DELETION_FILE_PATHS, FLAG_DELETION_FILES, FLAG_MANIFEST_LSM,
            FLAG_UNSTABLE_DATA_OVERLAY_FILES,
        };
        use crate::format::manifest_lsm::{LsmSuperblockLocation, ManifestLsmMetadata};
        use crate::format::{DataStorageFormat, DeletionFile, Manifest};

        let make_df = |path: &str, fields: Vec<i32>, base_id: Option<u32>, size: u64| {
            let mut f = DataFile::new(
                path.to_string(),
                fields,
                vec![0],
                ConcreteFileVersion::V2_2,
                NonZero::new(size),
                base_id,
            );
            f.file_metadata_size_bytes = NonZero::new(128);
            f
        };

        let f0 = Fragment {
            id: 0,
            files: vec![make_df("a.lance", vec![0], None, 100)],
            deletion_file: None,
            physical_rows: Some(100),
            row_id_meta: None,
            created_at_version_meta: None,
            last_updated_at_version_meta: None,
            overlays: vec![],
            clustering_id: None,
            metadata: HashMap::new(),
        };
        let mut f0_updated = f0.clone();
        f0_updated
            .files
            .push(make_df("b.lance", vec![1], None, 100));
        let mut bm = RoaringBitmap::new();
        bm.insert(0);
        f0_updated.overlays.push(DataOverlayFile {
            data_file: make_df("ov.lance", vec![0], None, 512),
            coverage: OverlayCoverage::Shared(bm.into()),
            committed_version: 2,
        });
        let upsert_act = encode_fragment_delta(Some(&f0), &f0_updated).unwrap();
        assert!(matches!(
            upsert_act.action,
            Some(pb::fragment_delta_action::Action::UpsertFragment(_))
        ));

        let mut f0_del = f0_updated.clone();
        f0_del.deletion_file = Some(DeletionFile {
            read_version: 2,
            id: 9,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: Some("_deletions/d.bin".to_string()),
            inline: None,
        });
        let del_act = encode_fragment_delta(Some(&f0_updated), &f0_del).unwrap();
        assert!(matches!(
            del_act.action,
            Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
        ));

        let schema = Schema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "a",
            DataType::Int32,
            false,
        )]))
        .unwrap();
        let mut src = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        src.version = 2;
        src.timestamp_nanos = 2_000_000;
        src.reader_feature_flags |= FLAG_MANIFEST_LSM
            | FLAG_DELETION_FILES
            | FLAG_DELETION_FILE_PATHS
            | FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        src.writer_feature_flags |= FLAG_MANIFEST_LSM
            | FLAG_DELETION_FILES
            | FLAG_DELETION_FILE_PATHS
            | FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        src.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
            format_version: 1,
            total_fragments: 1,
            total_rows: 100,
            visible_rows: 99,
            total_data_files: 2,
            total_data_file_bytes: 200,
            total_deletion_files: 1,
            superblock: LsmSuperblockLocation::Inline(Box::new(pb::LsmSuperblock {
                fragment_root: Some(pb::FragmentDomainRoot {
                    materialized_seq: 0,
                    inline_fragments: vec![pb::DataFragment::from(&f0)],
                    ..Default::default()
                }),
                index_root: None,
            })),
            fragment_l0_tail: vec![
                pb::FragmentL0Entry {
                    seq: 1,
                    payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                        pb::FragmentL0InlineDelta {
                            actions: vec![upsert_act],
                        },
                    )),
                },
                pb::FragmentL0Entry {
                    seq: 2,
                    payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                        pb::FragmentL0InlineDelta {
                            actions: vec![del_act],
                        },
                    )),
                },
            ],
            index_l0_tail: vec![],
        }));

        let cloned = src.shallow_clone(
            Some("src".into()),
            "memory:///source".into(),
            7,
            Some("clone".into()),
            "tx-clone.txn".into(),
        );
        let cloned_lsm = cloned.manifest_lsm.as_ref().unwrap();
        if let Some(pb::fragment_l0_entry::Payload::InlineDelta(d)) =
            &cloned_lsm.fragment_l0_tail[0].payload
        {
            if let Some(pb::fragment_delta_action::Action::UpsertFragment(f)) = &d.actions[0].action
            {
                assert!(f.files.iter().all(|df| df.base_id == Some(7)));
                assert!(
                    f.overlays
                        .iter()
                        .all(|ov| ov.data_file.as_ref().unwrap().base_id == Some(7))
                );
            } else {
                panic!("expected UpsertFragment");
            }
        } else {
            panic!("expected InlineDelta");
        }
        if let Some(pb::fragment_l0_entry::Payload::InlineDelta(d)) =
            &cloned_lsm.fragment_l0_tail[1].payload
        {
            if let Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(r)) =
                &d.actions[0].action
            {
                assert_eq!(r.deletion_file.as_ref().unwrap().base_id, Some(7));
            } else {
                panic!("expected ReplaceDeletionFile");
            }
        } else {
            panic!("expected InlineDelta");
        }
    }

    #[test]
    fn test_layout_dict_lossless_round_trip() {
        let f0 = rich_fragment(0);
        let f1 = rich_fragment(1);
        let mut builder = LayoutDictBuilder::default();
        let (ipc, visible_rows) =
            encode_frag_base_leaf_ipc(&[f0.clone(), f1.clone()], &mut builder).unwrap();
        assert_eq!(visible_rows, 196);

        let dict = builder.build();
        assert_eq!(
            dict.shapes.len(),
            2,
            "identical data-file and overlay column shapes across f0 and f1 must deduplicate (4 files -> 2 shapes)"
        );

        let resolver = LayoutDictResolver::from_proto(&dict);
        let batch = decode_leaf_ipc_batch(&ipc, LeafSchemaKind::FragmentBase).unwrap();
        let decoded = materialize_frag_base_batch(&batch, &resolver).unwrap();
        assert_eq!(decoded, vec![f0, f1]);
    }
}
