// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Lossless Metadata LSM codecs, SST-local LayoutDict, deletion digests,
//! strict action coalescing, and deterministic compaction digests.

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;

use lance_core::{Error, Result};
use prost::Message;
use uuid::Uuid;

use crate::feature_flags::CoveringContract;
use crate::format::{
    DataFile, DeletionFile, Fragment, IndexMetadata, LsmDomain, RowDatasetVersionMeta, RowIdMeta,
    overlay::DataOverlayFile, pb,
};
use crate::rowids::version::{created_at_version_meta_to_pb, last_updated_at_version_meta_to_pb};

/// Deterministic 32-byte BLAKE3 digest over the canonical serialized `pb::DeletionFile`.
///
/// Covers all fields of [`DeletionFile`] (`file_type`, `read_version`, `id`,
/// `num_deleted_rows`, `path`, `inline`, and `base_id`), making it safe for
/// previous-state chain verification across inline, derived-path, and explicit-path DVs.
pub fn deletion_file_digest(deletion: Option<&DeletionFile>) -> Option<[u8; 32]> {
    let deletion = deletion?;
    let pb_del = pb::DeletionFile::from(deletion);
    Some(deletion_pb_digest(&pb_del))
}

/// Deterministic 32-byte BLAKE3 digest over a protobuf [`pb::DeletionFile`].
pub fn deletion_pb_digest(pb_del: &pb::DeletionFile) -> [u8; 32] {
    let encoded = pb_del.encode_to_vec();
    *blake3::hash(&encoded).as_bytes()
}

/// Deterministic sort key for an index entry in `LSM_DOMAIN_IDX`: `name\0` + 16-byte UUID.
pub fn index_sort_key(name: &str, uuid: &Uuid) -> Vec<u8> {
    let mut key = Vec::with_capacity(name.len() + 1 + 16);
    key.extend_from_slice(name.as_bytes());
    key.push(0);
    key.extend_from_slice(uuid.as_bytes());
    key
}

/// Exact prefix range for all segments of `index_name`.
pub fn index_name_key_prefix(name: &str) -> Vec<u8> {
    let mut prefix = Vec::with_capacity(name.len() + 1);
    prefix.extend_from_slice(name.as_bytes());
    prefix.push(0);
    prefix
}

/// Encode [`IndexMetadata`] into protobuf bytes under the manifest's [`CoveringContract`].
pub fn encode_index_metadata(
    index: &IndexMetadata,
    contract: CoveringContract,
    track_minor_versions: bool,
) -> Result<Vec<u8>> {
    let mut proto = index.to_manifest_proto(contract)?;
    if !track_minor_versions {
        proto.minor_version = None;
    }
    Ok(proto.encode_to_vec())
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

/// Builder for an SST-local `LsmLayoutDict`. Temporary fragments can be dropped
/// between calls, so allocation addresses cannot identify a layout.
#[derive(Debug, Default)]
pub struct LayoutDictBuilder {
    index: HashMap<LayoutShapeKey, u32>,
    shapes: Vec<pb::LsmLayoutShape>,
}

impl LayoutDictBuilder {
    /// Intern a `DataFile`'s reusable column-layout shape and return its `layout_shape_id`.
    pub fn intern_data_file(&mut self, file: &DataFile) -> Result<u32> {
        let key = LayoutShapeKey::from(file);
        if let Some(&id) = self.index.get(&key) {
            return Ok(id);
        }
        let id = u32::try_from(self.shapes.len()).map_err(|_| {
            Error::internal("LsmLayoutDict shape count exceeded u32::MAX".to_string())
        })?;
        self.shapes.push(pb::LsmLayoutShape {
            fields: key.fields.to_vec(),
            column_indices: key.column_indices.to_vec(),
            file_major_version: key.file_major_version,
            file_minor_version: key.file_minor_version,
        });
        self.index.insert(key, id);
        Ok(id)
    }

    /// Read-only lookup of a previously interned `DataFile`'s `layout_shape_id`
    /// (safe for concurrent parallel leaf encoding after a pre-intern pass).
    pub fn lookup_data_file(&self, file: &DataFile) -> Result<u32> {
        let key = LayoutShapeKey::from(file);
        self.index.get(&key).copied().ok_or_else(|| {
            Error::internal(format!(
                "DataFile '{}' layout shape was not pre-interned in LayoutDictBuilder",
                file.path
            ))
        })
    }

    /// Encode one [`DataFile`] into a lossless [`pb::LsmCompactDataFile`].
    pub fn encode_compact_data_file(&mut self, file: &DataFile) -> Result<pb::LsmCompactDataFile> {
        let layout_shape_id = self.intern_data_file(file)?;
        Ok(pb::LsmCompactDataFile {
            path: file.path.clone(),
            layout_shape_id,
            file_size_bytes: file.file_size_bytes.get().map_or(0, NonZero::get),
            file_metadata_size_bytes: file.file_metadata_size_bytes.map_or(0, NonZero::get),
            base_id: file.base_id,
        })
    }

    /// Convert a [`Fragment`] into a lossless [`pb::LsmCompactFragment`].
    pub fn encode_fragment(&mut self, fragment: &Fragment) -> Result<pb::LsmCompactFragment> {
        let mut files = Vec::with_capacity(fragment.files.len());
        for file in &fragment.files {
            files.push(self.encode_compact_data_file(file)?);
        }
        let overlays = fragment
            .overlays
            .iter()
            .map(pb::DataOverlayFile::from)
            .collect();
        let deletion_file = fragment.deletion_file.as_ref().map(pb::DeletionFile::from);
        let row_id_sequence = fragment.row_id_meta.as_ref().map(|meta| match meta {
            RowIdMeta::Inline(bytes) => {
                pb::lsm_compact_fragment::RowIdSequence::InlineRowIds(bytes.to_vec())
            }
            RowIdMeta::Column => {
                pb::lsm_compact_fragment::RowIdSequence::ColumnRowIds(pb::RowLineageColumn {})
            }
        });
        let last_updated_at_version_sequence =
            last_updated_at_version_meta_to_pb(&fragment.last_updated_at_version_meta).map(|seq| {
                match seq {
            pb::data_fragment::LastUpdatedAtVersionSequence::InlineLastUpdatedAtVersions(bytes) => {
                pb::lsm_compact_fragment::LastUpdatedAtVersionSequence::InlineLastUpdatedAtVersions(
                    bytes,
                )
            }
            pb::data_fragment::LastUpdatedAtVersionSequence::ColumnLastUpdatedAtVersions(col) => {
                pb::lsm_compact_fragment::LastUpdatedAtVersionSequence::ColumnLastUpdatedAtVersions(
                    col,
                )
            }
        }
            });
        let created_at_version_sequence =
            created_at_version_meta_to_pb(&fragment.created_at_version_meta).map(|seq| match seq {
                pb::data_fragment::CreatedAtVersionSequence::InlineCreatedAtVersions(bytes) => {
                    pb::lsm_compact_fragment::CreatedAtVersionSequence::InlineCreatedAtVersions(
                        bytes,
                    )
                }
                pb::data_fragment::CreatedAtVersionSequence::ColumnCreatedAtVersions(col) => {
                    pb::lsm_compact_fragment::CreatedAtVersionSequence::ColumnCreatedAtVersions(col)
                }
            });
        Ok(pb::LsmCompactFragment {
            id: fragment.id,
            files,
            overlays,
            deletion_file,
            row_id_sequence,
            last_updated_at_version_sequence,
            created_at_version_sequence,
            physical_rows: fragment.physical_rows.unwrap_or(0) as u64,
            clustering_id: fragment.clustering_id,
            metadata: fragment.metadata.clone(),
        })
    }

    /// Finalize into protobuf [`pb::LsmLayoutDict`].
    pub fn finish(self) -> pb::LsmLayoutDict {
        pb::LsmLayoutDict {
            shapes: self.shapes,
        }
    }
}

/// Decoded SST-local dictionary sharing `Arc<[i32]>` across fragments.
#[derive(Debug, Clone, Default)]
pub struct LayoutDictResolver {
    shapes: Vec<ResolvedLayoutShape>,
}

#[derive(Debug, Clone)]
pub(crate) struct ResolvedLayoutShape {
    pub(crate) fields: Arc<[i32]>,
    pub(crate) column_indices: Arc<[i32]>,
    pub(crate) file_major_version: u32,
    pub(crate) file_minor_version: u32,
}

impl LayoutDictResolver {
    pub(crate) fn decoded_bytes(&self) -> usize {
        size_of::<Self>()
            + self.shapes.capacity() * size_of::<ResolvedLayoutShape>()
            + self
                .shapes
                .iter()
                .map(|shape| {
                    // Each of the two shared slices owns an Arc header.
                    std::mem::size_of_val(shape.fields.as_ref())
                        + std::mem::size_of_val(shape.column_indices.as_ref())
                        + 4 * size_of::<usize>()
                })
                .sum::<usize>()
    }

    /// Build a resolver from decoded [`pb::LsmLayoutDict`].
    pub fn from_proto(dict: pb::LsmLayoutDict) -> Self {
        let shapes = dict
            .shapes
            .into_iter()
            .map(|s| ResolvedLayoutShape {
                fields: Arc::from(s.fields),
                column_indices: Arc::from(s.column_indices),
                file_major_version: s.file_major_version,
                file_minor_version: s.file_minor_version,
            })
            .collect();
        Self { shapes }
    }

    pub(crate) fn resolve_shape(
        &self,
        layout_shape_id: u32,
        frag_id: u64,
    ) -> Result<&ResolvedLayoutShape> {
        self.shapes.get(layout_shape_id as usize).ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Fragment {frag_id} references unknown layout_shape_id {layout_shape_id} (dict len {})",
                    self.shapes.len()
                ),
            )
        })
    }

    /// Decode a single [`pb::LsmCompactDataFile`] into a full [`DataFile`].
    pub fn decode_compact_data_file(
        &self,
        f: pb::LsmCompactDataFile,
        frag_id: u64,
    ) -> Result<DataFile> {
        let shape = self.resolve_shape(f.layout_shape_id, frag_id)?;
        Ok(DataFile {
            path: f.path,
            fields: Arc::clone(&shape.fields),
            column_indices: Arc::clone(&shape.column_indices),
            file_major_version: shape.file_major_version,
            file_minor_version: shape.file_minor_version,
            file_size_bytes: NonZero::new(f.file_size_bytes).into(),
            file_metadata_size_bytes: NonZero::new(f.file_metadata_size_bytes),
            base_id: f.base_id,
        })
    }

    /// Reconstruct a full [`Fragment`] from [`pb::LsmCompactFragment`], preserving all fields losslessly.
    pub fn decode_fragment(&self, compact: pb::LsmCompactFragment) -> Result<Fragment> {
        let mut files = Vec::with_capacity(compact.files.len());
        for f in compact.files {
            files.push(self.decode_compact_data_file(f, compact.id)?);
        }
        let overlays = compact
            .overlays
            .into_iter()
            .map(DataOverlayFile::try_from)
            .collect::<Result<Vec<_>>>()?;
        let deletion_file = compact
            .deletion_file
            .map(DeletionFile::try_from)
            .transpose()?;
        let row_id_meta = compact.row_id_sequence.map(|seq| match seq {
            pb::lsm_compact_fragment::RowIdSequence::InlineRowIds(bytes) => {
                RowIdMeta::Inline(bytes.into())
            }
            pb::lsm_compact_fragment::RowIdSequence::ColumnRowIds(_) => RowIdMeta::Column,
        });
        let last_updated_at_version_meta = compact.last_updated_at_version_sequence.map(|seq| {
            match seq {
                pb::lsm_compact_fragment::LastUpdatedAtVersionSequence::InlineLastUpdatedAtVersions(
                    bytes,
                ) => RowDatasetVersionMeta::Inline(bytes.into()),
                pb::lsm_compact_fragment::LastUpdatedAtVersionSequence::ColumnLastUpdatedAtVersions(
                    _,
                ) => RowDatasetVersionMeta::Column,
            }
        });
        let created_at_version_meta = compact.created_at_version_sequence.map(|seq| match seq {
            pb::lsm_compact_fragment::CreatedAtVersionSequence::InlineCreatedAtVersions(bytes) => {
                RowDatasetVersionMeta::Inline(bytes.into())
            }
            pb::lsm_compact_fragment::CreatedAtVersionSequence::ColumnCreatedAtVersions(_) => {
                RowDatasetVersionMeta::Column
            }
        });
        let physical_rows = if compact.physical_rows == 0 {
            None
        } else {
            Some(usize::try_from(compact.physical_rows).map_err(|_| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Fragment {} physical_rows {} overflows usize",
                        compact.id, compact.physical_rows
                    ),
                )
            })?)
        };
        Ok(Fragment {
            id: compact.id,
            files,
            deletion_file,
            physical_rows,
            row_id_meta,
            created_at_version_meta,
            last_updated_at_version_meta,
            overlays,
            clustering_id: compact.clustering_id,
            metadata: compact.metadata,
        })
    }
}

/// Compute exact visible rows of a fragment (`None` if physical_rows or deletion count is unknown).
///
/// Rejects corrupt fragments where `num_deleted_rows > physical_rows`.
pub fn fragment_visible_rows(fragment: &Fragment) -> Result<Option<u64>> {
    let Some(physical) = fragment.physical_rows else {
        return Ok(None);
    };
    let physical = physical as u64;
    let Some(deletion) = &fragment.deletion_file else {
        return Ok(Some(physical));
    };
    let Some(deleted) = deletion.num_deleted_rows else {
        return Ok(None);
    };
    let deleted = deleted as u64;
    if deleted > physical {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Fragment {} has num_deleted_rows ({deleted}) > physical_rows ({physical})",
                fragment.id
            ),
        ));
    }
    Ok(Some(physical - deleted))
}

/// Build an authoritative [`pb::LsmFragDeltaAction`] for upserting a fragment.
pub fn make_upsert_frag_action(
    prev: Option<&Fragment>,
    new_frag: &Fragment,
) -> Result<pb::LsmFragDeltaAction> {
    let (prev_visible_rows, prev_had_unknown_rows, prev_deletion_digest) = match prev {
        None => (None, false, None),
        Some(f) => {
            let vis = fragment_visible_rows(f)?;
            (
                vis,
                vis.is_none(),
                deletion_file_digest(f.deletion_file.as_ref()).map(|d| d.to_vec()),
            )
        }
    };
    let new_visible_rows = fragment_visible_rows(new_frag)?;
    let new_deletion_digest =
        deletion_file_digest(new_frag.deletion_file.as_ref()).map(|d| d.to_vec());
    Ok(pb::LsmFragDeltaAction {
        frag_id: new_frag.id,
        prev_visible_rows,
        new_visible_rows,
        prev_had_unknown_rows,
        new_has_unknown_rows: new_visible_rows.is_none(),
        prev_deletion_digest,
        new_deletion_digest,
        action: Some(pb::lsm_frag_delta_action::Action::UpsertFragment(
            pb::DataFragment::from(new_frag),
        )),
    })
}

/// Build an authoritative [`pb::LsmFragDeltaAction`] for replacing or clearing a deletion file.
pub fn make_replace_deletion_action(
    prev: &Fragment,
    new_deletion: Option<&DeletionFile>,
) -> Result<pb::LsmFragDeltaAction> {
    let prev_vis = fragment_visible_rows(prev)?;
    let mut updated = prev.clone();
    updated.deletion_file = new_deletion.cloned();
    let new_vis = fragment_visible_rows(&updated)?;
    Ok(pb::LsmFragDeltaAction {
        frag_id: prev.id,
        prev_visible_rows: prev_vis,
        new_visible_rows: new_vis,
        prev_had_unknown_rows: prev_vis.is_none(),
        new_has_unknown_rows: new_vis.is_none(),
        prev_deletion_digest: deletion_file_digest(prev.deletion_file.as_ref()).map(|d| d.to_vec()),
        new_deletion_digest: deletion_file_digest(new_deletion).map(|d| d.to_vec()),
        action: Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(
            pb::lsm_frag_delta_action::ReplaceDeletionFile {
                deletion_file: new_deletion.map(pb::DeletionFile::from),
            },
        )),
    })
}

/// Build an authoritative [`pb::LsmFragDeltaAction`] for removing an existing fragment.
pub fn make_remove_frag_action(prev: &Fragment) -> Result<pb::LsmFragDeltaAction> {
    let prev_vis = fragment_visible_rows(prev)?;
    Ok(pb::LsmFragDeltaAction {
        frag_id: prev.id,
        prev_visible_rows: prev_vis,
        new_visible_rows: None,
        prev_had_unknown_rows: prev_vis.is_none(),
        new_has_unknown_rows: false,
        prev_deletion_digest: deletion_file_digest(prev.deletion_file.as_ref()).map(|d| d.to_vec()),
        new_deletion_digest: None,
        action: Some(pb::lsm_frag_delta_action::Action::RemoveFragment(
            pb::lsm_frag_delta_action::RemoveFragment {},
        )),
    })
}

/// Build a column-scoped [`pb::LsmFragDeltaAction`] that adds/replaces/removes only the touched
/// [`DataFile`]s on an existing fragment WITHOUT copying untouched columns or modifying RowSpine.
pub fn make_patch_data_files_action(
    prev: &Fragment,
    added_files: &[DataFile],
    replaced_field_ids: &[i32],
    removed_paths: &[String],
) -> Result<pb::LsmFragDeltaAction> {
    let prev_vis = fragment_visible_rows(prev)?;
    let prev_del = deletion_file_digest(prev.deletion_file.as_ref()).map(|d| d.to_vec());
    let mut rep_fields = replaced_field_ids.to_vec();
    rep_fields.sort_unstable();
    rep_fields.dedup();
    Ok(pb::LsmFragDeltaAction {
        frag_id: prev.id,
        prev_visible_rows: prev_vis,
        new_visible_rows: prev_vis,
        prev_had_unknown_rows: prev_vis.is_none(),
        new_has_unknown_rows: prev_vis.is_none(),
        prev_deletion_digest: prev_del.clone(),
        new_deletion_digest: prev_del,
        action: Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(
            pb::lsm_frag_delta_action::PatchDataFiles {
                replaced_field_ids: rep_fields,
                removed_paths: removed_paths.to_vec(),
                added_files: added_files.iter().map(pb::DataFile::from).collect(),
                has_deletion_update: false,
                deletion_file: None,
            },
        )),
    })
}

/// Compute `(touched_field_ids, touches_row_spine)` across a slice of fragment delta actions.
///
/// Pure column-scoped `PatchDataFiles` without deletion updates return `touches_row_spine == false`
/// and the sorted unique union of all added/replaced field IDs, allowing narrow readers projecting
/// disjoint columns to skip the entire L0 entry or L1 delta SST in 0 GETs!
pub fn summarize_actions_touched_fields(actions: &[pb::LsmFragDeltaAction]) -> (Vec<i32>, bool) {
    let mut fields = Vec::new();
    let mut touches_spine = false;
    for act in actions {
        match &act.action {
            Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(p)) => {
                if p.has_deletion_update {
                    touches_spine = true;
                }
                fields.extend_from_slice(&p.replaced_field_ids);
                for f in &p.added_files {
                    fields.extend_from_slice(&f.fields);
                }
            }
            Some(pb::lsm_frag_delta_action::Action::PatchCompactDataFiles(p)) => {
                if p.has_deletion_update {
                    touches_spine = true;
                }
                fields.extend_from_slice(&p.replaced_field_ids);
            }
            _ => {
                touches_spine = true;
            }
        }
    }
    fields.sort_unstable();
    fields.dedup();
    (fields, touches_spine)
}

/// Apply a column-scoped `PatchDataFiles` onto a fragment's `files` list losslessly.
pub fn apply_patch_to_files(
    files: &mut Vec<DataFile>,
    replaced_field_ids: &[i32],
    removed_paths: &[String],
    added_files: Vec<DataFile>,
) {
    if !removed_paths.is_empty() {
        files.retain(|f| !removed_paths.iter().any(|rp| rp == &f.path));
    }
    if !replaced_field_ids.is_empty() {
        // Only drop a file by field-id when ALL of its fields are replaced, never
        // wiping a multi-field DataFile that still owns unreplaced columns.
        files.retain(|f| {
            f.fields.is_empty() || !f.fields.iter().all(|fid| replaced_field_ids.contains(fid))
        });
    }
    for af in added_files {
        if let Some(pos) = files.iter().position(|existing| existing.path == af.path) {
            files[pos] = af;
        } else {
            files.push(af);
        }
    }
}

fn apply_patch_to_pb_files(
    files: &mut Vec<pb::DataFile>,
    replaced_field_ids: &[i32],
    removed_paths: &[String],
    added_files: &[pb::DataFile],
) {
    if !removed_paths.is_empty() {
        files.retain(|f| !removed_paths.iter().any(|rp| rp == &f.path));
    }
    if !replaced_field_ids.is_empty() {
        files.retain(|f| {
            f.fields.is_empty() || !f.fields.iter().all(|fid| replaced_field_ids.contains(fid))
        });
    }
    for af in added_files {
        if let Some(pos) = files.iter().position(|existing| existing.path == af.path) {
            files[pos] = af.clone();
        } else {
            files.push(af.clone());
        }
    }
}

/// Compute signed `visible_rows_delta` for a single fragment delta action.
///
/// Returns `(delta, has_unknown)` where `has_unknown` is true if either before or after
/// state had an unknown visible-row count.
pub fn action_visible_rows_delta(action: &pb::LsmFragDeltaAction) -> Result<(i64, bool)> {
    if action.prev_had_unknown_rows || action.new_has_unknown_rows {
        return Ok((0, true));
    }
    let prev = i64::try_from(action.prev_visible_rows.unwrap_or(0)).map_err(|_| {
        Error::corrupt_file_named("manifest_lsm", "prev_visible_rows exceeds i64::MAX")
    })?;
    let next = i64::try_from(action.new_visible_rows.unwrap_or(0)).map_err(|_| {
        Error::corrupt_file_named("manifest_lsm", "new_visible_rows exceeds i64::MAX")
    })?;
    let delta = next.checked_sub(prev).ok_or_else(|| {
        Error::corrupt_file_named("manifest_lsm", "visible_rows_delta overflowed i64")
    })?;
    Ok((delta, false))
}

/// Resolve any compact delta action (`UpsertCompactFragment` / `PatchCompactDataFiles`) into
/// its self-contained form using `dict`.
pub fn materialize_delta_action(
    mut action: pb::LsmFragDeltaAction,
    dict: Option<&LayoutDictResolver>,
) -> Result<pb::LsmFragDeltaAction> {
    match action.action.take() {
        Some(pb::lsm_frag_delta_action::Action::UpsertCompactFragment(compact)) => {
            let resolver = dict.ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "UpsertCompactFragment encountered without an SST LayoutDict",
                )
            })?;
            let fragment = resolver.decode_fragment(compact)?;
            action.action = Some(pb::lsm_frag_delta_action::Action::UpsertFragment(
                pb::DataFragment::from(&fragment),
            ));
        }
        Some(pb::lsm_frag_delta_action::Action::PatchCompactDataFiles(compact)) => {
            let resolver = dict.ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "PatchCompactDataFiles encountered without an SST LayoutDict",
                )
            })?;
            let mut added_files = Vec::with_capacity(compact.added_files.len());
            for cf in compact.added_files {
                let df = resolver.decode_compact_data_file(cf, action.frag_id)?;
                added_files.push(pb::DataFile::from(&df));
            }
            action.action = Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(
                pb::lsm_frag_delta_action::PatchDataFiles {
                    replaced_field_ids: compact.replaced_field_ids,
                    removed_paths: compact.removed_paths,
                    added_files,
                    has_deletion_update: compact.has_deletion_update,
                    deletion_file: compact.deletion_file,
                },
            ));
        }
        other => {
            action.action = other;
        }
    }
    Ok(action)
}

/// Coalesce two chronological fragment delta actions (`older` followed by `newer`) for the same
/// `frag_id`, verifying the previous-state chain and failing closed on corruption.
///
/// Both actions must already be materialized (i.e. not `UpsertCompactFragment`).
pub fn coalesce_frag_actions(
    older: pb::LsmFragDeltaAction,
    newer: pb::LsmFragDeltaAction,
) -> Result<pb::LsmFragDeltaAction> {
    if older.frag_id != newer.frag_id {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Cannot coalesce actions for different fragments {} and {}",
                older.frag_id, newer.frag_id
            ),
        ));
    }
    // Verify previous-state chain: newer.prev_* MUST match older.new_*.
    if older.new_visible_rows != newer.prev_visible_rows
        || older.new_has_unknown_rows != newer.prev_had_unknown_rows
        || older.new_deletion_digest != newer.prev_deletion_digest
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Broken previous-state chain while coalescing fragment {}: \
                 older new=(vis={:?}, unk={}, del={:?}) != newer prev=(vis={:?}, unk={}, del={:?})",
                older.frag_id,
                older.new_visible_rows,
                older.new_has_unknown_rows,
                older.new_deletion_digest.as_ref().map(|d| d.len()),
                newer.prev_visible_rows,
                newer.prev_had_unknown_rows,
                newer.prev_deletion_digest.as_ref().map(|d| d.len()),
            ),
        ));
    }

    let combined_action = match (older.action, newer.action) {
        (
            Some(pb::lsm_frag_delta_action::Action::UpsertFragment(mut frag)),
            Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(rep)),
        ) => {
            frag.deletion_file = rep.deletion_file;
            pb::lsm_frag_delta_action::Action::UpsertFragment(frag)
        }
        (
            Some(pb::lsm_frag_delta_action::Action::UpsertFragment(mut frag)),
            Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(patch)),
        ) => {
            apply_patch_to_pb_files(
                &mut frag.files,
                &patch.replaced_field_ids,
                &patch.removed_paths,
                &patch.added_files,
            );
            if patch.has_deletion_update {
                frag.deletion_file = patch.deletion_file;
            }
            pb::lsm_frag_delta_action::Action::UpsertFragment(frag)
        }
        (_, Some(pb::lsm_frag_delta_action::Action::UpsertFragment(frag))) => {
            pb::lsm_frag_delta_action::Action::UpsertFragment(frag)
        }
        (_, Some(pb::lsm_frag_delta_action::Action::RemoveFragment(rem))) => {
            pb::lsm_frag_delta_action::Action::RemoveFragment(rem)
        }
        (
            Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(_)),
            Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(rep)),
        ) => pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(rep),
        (
            Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(mut old_patch)),
            Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(rep)),
        ) => {
            old_patch.has_deletion_update = true;
            old_patch.deletion_file = rep.deletion_file;
            pb::lsm_frag_delta_action::Action::PatchDataFiles(old_patch)
        }
        (
            Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(old_rep)),
            Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(mut new_patch)),
        ) => {
            if !new_patch.has_deletion_update {
                new_patch.has_deletion_update = true;
                new_patch.deletion_file = old_rep.deletion_file;
            }
            pb::lsm_frag_delta_action::Action::PatchDataFiles(new_patch)
        }
        (
            Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(mut old_patch)),
            Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(new_patch)),
        ) => {
            apply_patch_to_pb_files(
                &mut old_patch.added_files,
                &new_patch.replaced_field_ids,
                &new_patch.removed_paths,
                &new_patch.added_files,
            );
            old_patch
                .replaced_field_ids
                .extend_from_slice(&new_patch.replaced_field_ids);
            old_patch.replaced_field_ids.sort_unstable();
            old_patch.replaced_field_ids.dedup();
            for rp in new_patch.removed_paths {
                if !old_patch.removed_paths.contains(&rp) {
                    old_patch.removed_paths.push(rp);
                }
            }
            if new_patch.has_deletion_update {
                old_patch.has_deletion_update = true;
                old_patch.deletion_file = new_patch.deletion_file;
            }
            pb::lsm_frag_delta_action::Action::PatchDataFiles(old_patch)
        }
        (
            Some(pb::lsm_frag_delta_action::Action::RemoveFragment(_)),
            Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(_))
            | Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(_)),
        ) => {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Cannot apply ReplaceDeletionFile or PatchDataFiles after RemoveFragment for fragment {}",
                    older.frag_id
                ),
            ));
        }
        _ => {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Missing or unmaterialized action while coalescing fragment {}",
                    older.frag_id
                ),
            ));
        }
    };

    Ok(pb::LsmFragDeltaAction {
        frag_id: older.frag_id,
        prev_visible_rows: older.prev_visible_rows,
        new_visible_rows: newer.new_visible_rows,
        prev_had_unknown_rows: older.prev_had_unknown_rows,
        new_has_unknown_rows: newer.new_has_unknown_rows,
        prev_deletion_digest: older.prev_deletion_digest,
        new_deletion_digest: newer.new_deletion_digest,
        action: Some(combined_action),
    })
}

/// Apply a materialized [`pb::LsmFragDeltaAction`] onto an optional existing [`Fragment`],
/// verifying the previous-state chain and failing closed on corruption.
pub fn apply_frag_action_to_state(
    existing: Option<Fragment>,
    action: pb::LsmFragDeltaAction,
) -> Result<Option<Fragment>> {
    let (actual_vis, actual_unk, actual_del) = match &existing {
        None => (None, false, None),
        Some(frag) => {
            let vis = fragment_visible_rows(frag)?;
            (
                vis,
                vis.is_none(),
                deletion_file_digest(frag.deletion_file.as_ref()).map(|d| d.to_vec()),
            )
        }
    };
    if actual_vis != action.prev_visible_rows
        || actual_unk != action.prev_had_unknown_rows
        || actual_del != action.prev_deletion_digest
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Base mismatch applying delta to fragment {}: base=(vis={:?}, unk={}) != prev=(vis={:?}, unk={})",
                action.frag_id,
                actual_vis,
                actual_unk,
                action.prev_visible_rows,
                action.prev_had_unknown_rows,
            ),
        ));
    }

    match action.action {
        Some(pb::lsm_frag_delta_action::Action::UpsertFragment(pb_frag)) => {
            let frag = Fragment::try_from(pb_frag)?;
            let actual_new_vis = fragment_visible_rows(&frag)?;
            let actual_new_del =
                deletion_file_digest(frag.deletion_file.as_ref()).map(|d| d.to_vec());
            if actual_new_vis != action.new_visible_rows
                || actual_new_vis.is_none() != action.new_has_unknown_rows
                || actual_new_del != action.new_deletion_digest
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "UpsertFragment post-image mismatch for fragment {}",
                        action.frag_id
                    ),
                ));
            }
            Ok(Some(frag))
        }
        Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(rep)) => {
            let mut frag = existing.ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "ReplaceDeletionFile targets non-existent fragment {}",
                        action.frag_id
                    ),
                )
            })?;
            frag.deletion_file = rep.deletion_file.map(DeletionFile::try_from).transpose()?;
            let actual_new_vis = fragment_visible_rows(&frag)?;
            let actual_new_del =
                deletion_file_digest(frag.deletion_file.as_ref()).map(|d| d.to_vec());
            if actual_new_vis != action.new_visible_rows
                || actual_new_vis.is_none() != action.new_has_unknown_rows
                || actual_new_del != action.new_deletion_digest
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "ReplaceDeletionFile post-image mismatch for fragment {}",
                        action.frag_id
                    ),
                ));
            }
            Ok(Some(frag))
        }
        Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(patch)) => {
            let mut frag = existing.ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "PatchDataFiles targets non-existent fragment {}",
                        action.frag_id
                    ),
                )
            })?;
            let added = patch
                .added_files
                .into_iter()
                .map(DataFile::try_from)
                .collect::<Result<Vec<_>>>()?;
            apply_patch_to_files(
                &mut frag.files,
                &patch.replaced_field_ids,
                &patch.removed_paths,
                added,
            );
            if patch.has_deletion_update {
                frag.deletion_file = patch.deletion_file.map(DeletionFile::try_from).transpose()?;
            }
            let actual_new_vis = fragment_visible_rows(&frag)?;
            let actual_new_del =
                deletion_file_digest(frag.deletion_file.as_ref()).map(|d| d.to_vec());
            if actual_new_vis != action.new_visible_rows
                || actual_new_vis.is_none() != action.new_has_unknown_rows
                || actual_new_del != action.new_deletion_digest
            {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "PatchDataFiles post-image mismatch for fragment {}",
                        action.frag_id
                    ),
                ));
            }
            Ok(Some(frag))
        }
        Some(pb::lsm_frag_delta_action::Action::RemoveFragment(_)) => Ok(None),
        Some(pb::lsm_frag_delta_action::Action::UpsertCompactFragment(_))
        | Some(pb::lsm_frag_delta_action::Action::PatchCompactDataFiles(_))
        | None => {
            Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Unmaterialized or missing action for fragment {}",
                    action.frag_id
                ),
            ))
        }
    }
}

/// Deterministic 32-byte BLAKE3 digest over an ordered slice of [`pb::L0Entry`] items.
///
/// Used as the third Compaction parent-state precondition (`expected_l0_digest`).
pub fn compute_l0_prefix_digest(entries: &[pb::L0Entry]) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(&(entries.len() as u64).to_le_bytes());
    for entry in entries {
        let encoded = entry.encode_to_vec();
        hasher.update(&(encoded.len() as u64).to_le_bytes());
        hasher.update(&encoded);
    }
    *hasher.finalize().as_bytes()
}

/// Deterministic 32-byte BLAKE3 hash of one domain's compaction root inside [`pb::LsmSuperblock`].
///
/// Used as the first Compaction parent-state precondition (`expected_domain_root_hash`),
/// enabling `frag` and `idx` compactors to validate and advance independently.
pub fn compute_domain_root_hash(domain: LsmDomain, superblock: &pb::LsmSuperblock) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    match domain {
        LsmDomain::Frag => {
            hasher.update(b"frag:");
            if let Some(root) = &superblock.frag_root {
                hasher.update(&root.encode_to_vec());
            }
        }
        LsmDomain::Idx => {
            hasher.update(b"idx:");
            if let Some(root) = &superblock.idx_root {
                hasher.update(&root.encode_to_vec());
            }
        }
    }
    *hasher.finalize().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::DeletionFileType;
    use crate::format::overlay::OverlayCoverage;
    use bytes::Bytes;
    use lance_file::version::ConcreteFileVersion;
    use roaring::RoaringBitmap;

    #[rstest::rstest]
    #[case::field_ids(true)]
    #[case::physical_positions(false)]
    fn layout_ids_follow_contents_across_reused_allocations(#[case] change_fields: bool) {
        let mut file = rich_fragment(1).files.remove(0);
        let mut dict = LayoutDictBuilder::default();
        let original = dict.intern_data_file(&file).unwrap();

        // A uniquely owned slice can change in place. Temporary fragments in
        // delta encoding can also release both slices between calls.
        if change_fields {
            Arc::make_mut(&mut file.fields)[0] = 12;
        } else {
            Arc::make_mut(&mut file.column_indices).swap(0, 2);
        }
        let lookup = dict.lookup_data_file(&file);
        let replacement = dict.intern_data_file(&file).unwrap();
        assert_ne!(original, replacement);
        assert!(lookup.is_err());
        assert_eq!(dict.lookup_data_file(&file).unwrap(), replacement);
    }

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

    #[test]
    fn test_layout_dict_lossless_round_trip() {
        let f0 = rich_fragment(0);
        let f1 = rich_fragment(1);
        let mut builder = LayoutDictBuilder::default();
        let c0 = builder.encode_fragment(&f0).unwrap();
        let c1 = builder.encode_fragment(&f1).unwrap();
        let dict = builder.finish();
        assert_eq!(
            dict.shapes.len(),
            1,
            "identical column shapes must deduplicate"
        );

        let resolver = LayoutDictResolver::from_proto(dict);
        let d0 = resolver.decode_fragment(c0).unwrap();
        let d1 = resolver.decode_fragment(c1).unwrap();
        assert_eq!(d0, f0);
        assert_eq!(d1, f1);
    }

    #[test]
    fn test_action_coalescing_and_broken_chain_rejection() {
        let mut f = rich_fragment(10);
        f.deletion_file = None;

        // Upsert (vis 100) + ReplaceDeletion (vis 95) -> single Upsert (vis 95, prev None)
        let a1 = make_upsert_frag_action(None, &f).unwrap();
        let del1 = DeletionFile {
            read_version: 2,
            id: 1,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(5),
            base_id: None,
            path: None,
            inline: None,
        };
        let a2 = make_replace_deletion_action(&f, Some(&del1)).unwrap();
        let combined = coalesce_frag_actions(a1, a2).unwrap();
        assert_eq!(combined.prev_visible_rows, None);
        assert_eq!(combined.new_visible_rows, Some(95));

        let applied = apply_frag_action_to_state(None, combined).unwrap().unwrap();
        assert_eq!(applied.deletion_file.as_ref().unwrap().id, 1);

        // Broken chain: applying a second ReplaceDeletion expecting no deletion file must fail.
        let bad = make_replace_deletion_action(&f, Some(&del1)).unwrap();
        assert!(apply_frag_action_to_state(Some(applied), bad).is_err());
    }
}
