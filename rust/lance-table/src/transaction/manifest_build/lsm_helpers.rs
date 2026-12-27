// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM validation, overwrite, restore, and scoped lookup helpers for
//! [`Transaction`].

use std::collections::{BTreeSet, HashMap, HashSet};

use lance_core::datatypes::Schema;
use lance_core::utils::parse::str_is_truthy;
use lance_core::{Error, Result};
use roaring::RoaringBitmap;
use uuid::Uuid;

use super::{
    LogicalIndexSegments, RANGE_SEGMENTS_CONFIG_KEY, changes_auto_cleanup_config,
    check_blob_nesting, range_segments_enabled, reencode_inline_row_ids, writes_config_key,
    writes_zone_write_seeds_version_config,
};
use crate::feature_flags::{
    AUTO_CLEANUP_INTERVAL_KEY, CoveringContract, FLAG_COVERED_INDEX_METADATA,
    FLAG_FRAGMENT_REUSE_INDEX, FLAG_INDEPENDENT_COVERING_FIELDS, FLAG_MANAGED_BLOBS,
    FLAG_NON_REUSABLE_FIELD_IDS, FLAG_STABLE_ROW_IDS, INDEX_MINOR_VERSIONS_KEY,
    ZONE_WRITE_SEEDS_CONFIG_PREFIX, apply_index_minor_versions,
    apply_zone_write_seeds_version_config, ensure_can_read_manifest, ensure_can_write_manifest,
    inherit_sticky_feature_flags, managed_blobs_enabled, settings_with_prefix,
    validate_auto_cleanup_config, validate_non_reusable_field_id_flags,
    validate_written_auto_cleanup_interval, validate_zone_write_seeds_config,
};
use crate::format::clustering::{ChangedReferences, validate_clustering_of};
use crate::format::{Fragment, IndexMetadata, Manifest, ManifestBuildConfig, RowIdMeta};
use crate::io::manifest_lsm::LsmManifestReader;
use crate::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use crate::system_index::frag_reuse::metadata::{is_tagged, validate_flags};
use crate::system_index::mem_wal::{MEM_WAL_INDEX_NAME, load_mem_wal_index_details};
use crate::transaction::logical::ParentHeader;
use crate::transaction::prepare::FragReuseUpdate;
use crate::transaction::row_version::init_fresh_fragment_row_metadata;
use crate::transaction::{Operation, ReadVersionState, Transaction};

const LIVE_PROBE_BATCH_SIZE: usize = 64;

/// Prove whether each segment of a multi-segment index still covers at least
/// one live fragment after deleting `deleted_ids`.
pub(super) async fn resolve_multi_segment_live_coverage(
    parent: &Manifest,
    reader: &LsmManifestReader,
    indices: &[IndexMetadata],
    deleted_ids: &HashSet<u64>,
    known_live: &RoaringBitmap,
) -> Result<HashMap<Uuid, bool>> {
    struct PendingSegment {
        uuid: Uuid,
        remaining: RoaringBitmap,
    }

    let field_ids: HashSet<i32> = parent.schema.fields_pre_order().map(|f| f.id).collect();
    let surviving: Vec<&IndexMetadata> = indices
        .iter()
        .filter(|index| Transaction::index_survives_schema(index, &field_ids))
        .collect();
    if surviving.iter().copied().any(is_tagged) {
        return Ok(HashMap::new());
    }

    let mut by_name: HashMap<&str, Vec<&IndexMetadata>> = HashMap::new();
    for index in surviving {
        if index.name != FRAG_REUSE_INDEX_NAME
            && index.name != MEM_WAL_INDEX_NAME
            && index.fragment_bitmap.is_some()
        {
            by_name.entry(index.name.as_str()).or_default().push(index);
        }
    }

    let deleted_bitmap: RoaringBitmap = deleted_ids
        .iter()
        .filter_map(|&id| u32::try_from(id).ok())
        .collect();
    let mut live = HashMap::new();
    let mut pending = Vec::new();
    for group in by_name.into_values() {
        if group.len() <= 1 {
            continue;
        }
        for index in group {
            let bitmap = index
                .fragment_bitmap
                .as_ref()
                .expect("filtered to indices with fragment_bitmap");
            let remaining = bitmap - &deleted_bitmap;
            if remaining.is_empty() {
                live.insert(index.uuid, false);
            } else if !remaining.is_disjoint(known_live) {
                live.insert(index.uuid, true);
            } else {
                pending.push(PendingSegment {
                    uuid: index.uuid,
                    remaining,
                });
            }
        }
    }

    // Probe each unresolved segment's lowest surviving ID in one batch first,
    // widening to bounded batches only when those IDs are absent.
    let mut round = 0usize;
    while !pending.is_empty() {
        let per_seg = if round == 0 { 1 } else { LIVE_PROBE_BATCH_SIZE };
        let mut probe_set = BTreeSet::new();
        for seg in &pending {
            for id in seg.remaining.iter().take(per_seg) {
                probe_set.insert(u64::from(id));
            }
        }
        let probe_ids: Vec<u64> = probe_set.into_iter().collect();
        let entries = reader.lookup_fragments(parent, &probe_ids).await?;
        if entries.len() != probe_ids.len() {
            return Err(Error::internal(format!(
                "Fragment probe returned {} entries for {} IDs at version {}",
                entries.len(),
                probe_ids.len(),
                parent.version
            )));
        }
        let mut batch_present = RoaringBitmap::new();
        let mut batch_absent = RoaringBitmap::new();
        for (&expected_id, (key, found)) in probe_ids.iter().zip(entries) {
            if key != expected_id || found.as_ref().is_some_and(|f| f.id != expected_id) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Expected fragment {expected_id}, received key {key} and fragment {:?} at version {}",
                        found.as_ref().map(|f| f.id),
                        parent.version
                    ),
                ));
            }
            let id32 = u32::try_from(expected_id).map_err(|_| {
                Error::internal(format!("Fragment probe ID {expected_id} exceeds u32 range"))
            })?;
            if found.is_some() {
                batch_present.insert(id32);
            } else {
                batch_absent.insert(id32);
            }
        }
        pending.retain_mut(|seg| {
            if !seg.remaining.is_disjoint(&batch_present) {
                live.insert(seg.uuid, true);
                return false;
            }
            seg.remaining -= &batch_absent;
            if seg.remaining.is_empty() {
                live.insert(seg.uuid, false);
                return false;
            }
            true
        });
        round += 1;
    }

    Ok(live)
}

/// A missing entry means the lookup was never completed. An explicit `None`
/// proves absence on this exact landing snapshot, including a reserved ID.
pub(super) struct ResolvedFragments<'a> {
    pub(super) parent: &'a Manifest,
    pub(super) entries: Vec<(u64, Option<Fragment>)>,
}

impl<'a> ResolvedFragments<'a> {
    pub(super) async fn resolve(
        reader: &LsmManifestReader,
        parent: &'a Manifest,
        ids: &[u64],
    ) -> Result<Self> {
        let entries = reader.lookup_fragments(parent, ids).await?;
        Ok(Self { parent, entries })
    }

    pub(super) fn into_preimages(
        self,
        parent: &Manifest,
        ids: &[u64],
        operation: &Operation,
        optional_ids: &HashSet<u64>,
    ) -> Result<Vec<Fragment>> {
        if !std::ptr::eq(self.parent, parent) {
            return Err(Error::invalid_input(format!(
                "Resolved fragment inputs belong to another snapshot (resolved version {}, landing version {})",
                self.parent.version, parent.version
            )));
        }
        let mut entries = self.entries.into_iter();
        let mut before = Vec::with_capacity(ids.len());
        for &id in ids {
            let Some((key, found)) = entries.next() else {
                return Err(Error::internal(format!(
                    "Unresolved fragment {id} at version {}",
                    parent.version
                )));
            };
            if key != id || found.as_ref().is_some_and(|fragment| fragment.id != id) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Expected fragment {id}, received key {key} and fragment {:?} at version {}",
                        found.as_ref().map(|fragment| fragment.id),
                        parent.version
                    ),
                ));
            }
            match found {
                Some(fragment) => before.push(fragment),
                None if matches!(
                    operation,
                    Operation::Append { .. } | Operation::Rewrite { .. }
                ) || optional_ids.contains(&id) => {}
                None => {
                    return Err(Error::invalid_input(format!(
                        "Required fragment {id} is absent at version {}",
                        parent.version
                    )));
                }
            }
        }
        if let Some((id, _)) = entries.next() {
            return Err(Error::internal(format!(
                "Unexpected fragment lookup {id} at version {}",
                parent.version
            )));
        }
        Ok(before)
    }
}

fn apply_range_segments_with_parent(
    fragments: &mut [Fragment],
    current_manifest: Option<&Manifest>,
    enabled: bool,
) -> Result<()> {
    if !enabled {
        return Ok(());
    }
    let unchanged: HashMap<u64, *const u8> = current_manifest
        .filter(|current| range_segments_enabled(current))
        .map(|current| {
            current
                .fragments
                .iter()
                .filter_map(|fragment| match &fragment.row_id_meta {
                    Some(RowIdMeta::Inline(data)) => Some((fragment.id, data.as_ptr())),
                    _ => None,
                })
                .collect()
        })
        .unwrap_or_default();
    for fragment in fragments.iter_mut() {
        let Some(RowIdMeta::Inline(data)) = &fragment.row_id_meta else {
            continue;
        };
        if unchanged.get(&fragment.id) == Some(&data.as_ptr()) {
            continue;
        }
        if let Some(encoded) = reencode_inline_row_ids(&data[..])? {
            fragment.row_id_meta = Some(RowIdMeta::Inline(encoded.into()));
        }
    }
    Ok(())
}

/// Extract the [`ParentHeader`] from an immutable Manifest LSM parent in O(1)
/// using the LSM superblock's `total_fragments` count (zero fragment reads).
pub(super) fn parent_header_from_lsm_parent<'a>(
    parent: &'a Manifest,
    total_fragments: u64,
) -> ParentHeader<'a> {
    let field_high_water = parent
        .max_allocated_field_id
        .unwrap_or_else(|| parent.schema.max_field_id().unwrap_or(-1));
    ParentHeader {
        version: parent.version,
        schema: &parent.schema,
        data_storage_format: &parent.data_storage_format,
        fragment_count: usize::try_from(total_fragments).unwrap_or(usize::MAX),
        max_fragment_id: parent.max_fragment_id.map(u64::from),
        next_row_id: parent.next_row_id,
        field_high_water,
        uses_stable_row_ids: parent.uses_stable_row_ids(),
        uses_tagged_frag_reuse: parent.reader_feature_flags & FLAG_FRAGMENT_REUSE_INDEX != 0,
        clustering: &parent.clustering,
        max_clustering_id: parent.max_clustering_id,
        range_segments_enabled: range_segments_enabled(parent),
    }
}

impl Transaction {
    /// Validate that `target_manifest` can safely be restored onto `current_manifest`:
    /// - rejects clustering definitions outside `UpdateConfig`
    /// - verifies feature gates, `table_uuid`, and index flags
    /// - refuses restore when either snapshot holds a MemWAL index
    /// - cannot restore a pre-activation snapshot into a non-reusable-field-ID table
    /// - cannot disable `FLAG_STABLE_ROW_IDS`
    #[doc(hidden)]
    pub fn validate_restore_target(
        target_manifest: &Manifest,
        target_indices: &[IndexMetadata],
        current_manifest: &Manifest,
        current_indices: &[IndexMetadata],
        config: &ManifestBuildConfig,
    ) -> Result<()> {
        let version = target_manifest.version;
        if config.clustering_definitions().is_some() {
            return Err(Error::invalid_input(
                "a complete clustering definitions list can only be committed with UpdateConfig",
            ));
        }
        ensure_can_read_manifest(target_manifest)?;
        ensure_can_write_manifest(target_manifest)?;
        if let Some(target) = target_manifest.table_uuid
            && current_manifest.table_uuid != Some(target)
        {
            return Err(Error::invalid_input(format!(
                "Cannot restore version {version} with table_uuid {target} into a table with table_uuid {:?}",
                current_manifest.table_uuid
            )));
        }
        validate_flags(target_manifest, target_indices)?;

        let has_mem_wal =
            |indices: &[IndexMetadata]| indices.iter().any(|idx| idx.name == MEM_WAL_INDEX_NAME);
        let holder = if has_mem_wal(target_indices) {
            Some("target")
        } else if has_mem_wal(current_indices) {
            Some("current")
        } else {
            None
        };
        if let Some(holder) = holder {
            return Err(Error::not_supported(format!(
                "Cannot restore version {version}: the {holder} version (current is {}) has a \
                 MemWAL, and restore cannot roll back MemWAL shard state",
                current_manifest.version
            )));
        }

        if current_manifest.uses_non_reusable_field_ids()
            && target_manifest.max_allocated_field_id.is_none()
        {
            return Err(Error::invalid_input(format!(
                "Cannot restore version {version}: non-reusable field IDs were activated after that version"
            )));
        }
        if current_manifest.uses_stable_row_ids() && !target_manifest.uses_stable_row_ids() {
            return Err(Error::invalid_input(format!(
                "Cannot restore version {version}: stable row ids were enabled \
                 after it, and turning them back off would let row addresses \
                 collide with ids this table has already used"
            )));
        }
        Ok(())
    }

    /// Apply monotonic counter invariants, `table_uuid`, and sticky writer/paired
    /// feature flags from `current_manifest` onto a restored destination manifest.
    pub fn apply_restore_manifest_invariants(
        dest: &mut Manifest,
        current_manifest: &Manifest,
    ) -> Result<()> {
        dest.max_fragment_id = dest.max_fragment_id.max(current_manifest.max_fragment_id);
        if current_manifest.uses_non_reusable_field_ids() {
            let Some(restored_max_field_id) = dest.max_allocated_field_id else {
                return Err(Error::invalid_input(format!(
                    "Cannot restore version {}: non-reusable field IDs were activated after that version",
                    dest.version
                )));
            };
            dest.max_allocated_field_id =
                Some(restored_max_field_id.max(current_manifest.max_field_id()));
            dest.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
        }
        dest.next_row_id = dest.next_row_id.max(current_manifest.next_row_id);
        dest.max_clustering_id = dest
            .max_clustering_id
            .max(current_manifest.max_clustering_id);
        dest.table_uuid = current_manifest.table_uuid;
        inherit_sticky_feature_flags(dest, current_manifest)?;
        Ok(())
    }

    fn prepare_overwrite_fragments_inner(
        fragments: &[Fragment],
        next_fragment_id: &mut u64,
        next_row_id: Option<&mut u64>,
        new_version: u64,
    ) -> Result<Vec<Fragment>> {
        let mut new_fragments = fragments.to_vec();
        for fragment in new_fragments.iter_mut() {
            Self::set_fragment_id(fragment, *next_fragment_id)?;
            *next_fragment_id += 1;
        }
        if let Some(next_row_id) = next_row_id {
            init_fresh_fragment_row_metadata(
                next_row_id,
                new_fragments.as_mut_slice(),
                new_version,
            )?;
        }
        Ok(new_fragments)
    }

    /// Prepare `Operation::Overwrite` fragments and replacement schema for an
    /// LSM commit using the same row-ID, version-meta, normalization, lineage,
    /// blob v2 promotion, and range-segment rules as Flat `build_manifest`.
    #[doc(hidden)]
    pub fn prepare_lsm_overwrite_fragments(
        &self,
        current_manifest: &Manifest,
        new_version: u64,
        uses_stable_row_ids: bool,
    ) -> Result<(Vec<Fragment>, Schema, u64)> {
        let Operation::Overwrite {
            fragments,
            schema,
            config_upsert_values,
            initial_bases,
        } = &self.operation
        else {
            return Err(Error::internal(
                "prepare_lsm_overwrite_fragments called for non-Overwrite operation",
            ));
        };
        if initial_bases.is_some() {
            return Err(Error::invalid_input(
                "OVERWRITE mode cannot register new bases. This should have been caught by validation.",
            ));
        }
        let mut next_fragment_id = current_manifest
            .max_fragment_id
            .map_or(0u64, |id| u64::from(id) + 1);
        let mut next_row_id = current_manifest.next_row_id;
        let mut new_fragments = Self::prepare_overwrite_fragments_inner(
            fragments,
            &mut next_fragment_id,
            uses_stable_row_ids.then_some(&mut next_row_id),
            new_version,
        )?;
        Self::normalize_fragments(&mut new_fragments)?;
        Self::check_row_lineage_carriers(&new_fragments).map_err(|(_, error)| error)?;

        let mut schema = schema.clone();
        let blob_v2_fields = Self::legacy_blobs_written_as_v2(&schema, &new_fragments)?;
        if !blob_v2_fields.is_empty() {
            Self::promote_blobs_to_v2(
                &mut schema,
                blob_v2_fields,
                current_manifest.max_field_id(),
            )?;
        }
        let range_enabled = config_upsert_values
            .as_ref()
            .and_then(|upserts| upserts.get(RANGE_SEGMENTS_CONFIG_KEY))
            .or_else(|| current_manifest.config.get(RANGE_SEGMENTS_CONFIG_KEY))
            .is_some_and(|value| str_is_truthy(value));
        apply_range_segments_with_parent(
            &mut new_fragments,
            Some(current_manifest),
            range_enabled,
        )?;
        Ok((new_fragments, schema, next_row_id))
    }

    /// Apply config upserts, storage format override, tag, feature flags, blob
    /// nesting validation, and clustering reference validation onto the shell
    /// returned by `build_lsm_overwrite_manifest`.
    #[doc(hidden)]
    pub fn apply_and_validate_lsm_overwrite_manifest(
        &self,
        manifest: &mut Manifest,
        current_manifest: &Manifest,
        config: &ManifestBuildConfig,
        new_fragments: &[Fragment],
        uses_stable_row_ids: bool,
    ) -> Result<()> {
        let Operation::Overwrite {
            config_upsert_values,
            ..
        } = &self.operation
        else {
            return Err(Error::internal(
                "apply_and_validate_lsm_overwrite_manifest called for non-Overwrite operation",
            ));
        };
        if let Some(user_requested_version) = config.storage_format() {
            manifest.data_storage_format = user_requested_version.clone();
        }
        manifest.tag = self.tag.clone();
        manifest.writer_version = Some(Default::default());

        let mut auto_cleanup_interval_written = false;
        if let Some(upserts) = config_upsert_values {
            auto_cleanup_interval_written = upserts.contains_key(AUTO_CLEANUP_INTERVAL_KEY);
            manifest.config_mut().extend(upserts.clone());
        }

        check_blob_nesting(manifest, None)?;
        if changes_auto_cleanup_config(&self.operation) {
            validate_auto_cleanup_config(manifest)?;
        }
        let previous_zone_write_seeds =
            settings_with_prefix(&current_manifest.config, ZONE_WRITE_SEEDS_CONFIG_PREFIX);
        if previous_zone_write_seeds
            != settings_with_prefix(&manifest.config, ZONE_WRITE_SEEDS_CONFIG_PREFIX)
        {
            validate_zone_write_seeds_config(manifest)?;
        }
        validate_written_auto_cleanup_interval(manifest, auto_cleanup_interval_written)?;

        if managed_blobs_enabled(&manifest.schema)? {
            manifest.reader_feature_flags |= FLAG_MANAGED_BLOBS;
            manifest.writer_feature_flags |= FLAG_MANAGED_BLOBS;
        }
        apply_zone_write_seeds_version_config(
            manifest,
            writes_zone_write_seeds_version_config(&self.operation),
        )?;
        apply_index_minor_versions(
            manifest,
            &mut [],
            writes_config_key(&self.operation, INDEX_MINOR_VERSIONS_KEY),
        );
        if uses_stable_row_ids {
            manifest.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
            manifest.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        }
        let mut changed_clustering_references = ChangedReferences::default();
        for fragment in new_fragments {
            changed_clustering_references.fragment(fragment);
        }
        validate_clustering_of(manifest, &changed_clustering_references)?;
        validate_non_reusable_field_id_flags(manifest)?;
        Ok(())
    }

    fn apply_create_index_rules(
        schema: &Schema,
        final_indices: &mut Vec<IndexMetadata>,
        new_indices: &[IndexMetadata],
        removed_indices: &[IndexMetadata],
        changed_clustering_references: &mut ChangedReferences,
    ) -> Result<()> {
        Self::check_mem_wal_create_index(schema, final_indices, new_indices, removed_indices)?;
        let removed_uuids = removed_indices
            .iter()
            .map(|old_index| old_index.uuid)
            .collect::<HashSet<_>>();
        let new_uuids = new_indices
            .iter()
            .map(|new_index| new_index.uuid)
            .collect::<HashSet<_>>();
        final_indices.retain(|existing_index| {
            !removed_uuids.contains(&existing_index.uuid)
                && !new_uuids.contains(&existing_index.uuid)
        });
        for new_index in new_indices {
            new_index.validate_covering_fields()?;
        }
        for segment in new_indices.iter() {
            changed_clustering_references.index_segment(segment);
        }
        final_indices.extend(new_indices.iter().cloned());

        let changed_names = new_indices
            .iter()
            .map(|index| index.name.as_str())
            .collect::<HashSet<_>>();
        Self::validate_index_segment_result_domains(final_indices, |name| {
            changed_names.contains(name)
        })
        .map_err(Error::invalid_input)?;
        Ok(())
    }

    /// Validate an LSM `Operation::CreateIndex` against only the touched logical
    /// indices (plus `MEM_WAL_INDEX_NAME` / `FRAG_REUSE_INDEX_NAME` when needed),
    /// returning `(extra_reader_flags, extra_writer_flags)` to OR onto the commit.
    #[doc(hidden)]
    pub fn validate_lsm_create_index(
        &self,
        parent: &Manifest,
        touched_existing_indices: &[IndexMetadata],
        frag_reuse: FragReuseUpdate,
        migration_next_row_id: Option<u64>,
    ) -> Result<(u64, u64)> {
        let Operation::CreateIndex {
            new_indices,
            removed_indices,
        } = &self.operation
        else {
            return Err(Error::internal(
                "validate_lsm_create_index called for non-CreateIndex operation",
            ));
        };
        crate::system_index::frag_reuse::gate::classify(
            &self.operation,
            Some(parent),
            touched_existing_indices,
            &frag_reuse,
            migration_next_row_id,
        )?;
        let mut final_touched = touched_existing_indices.to_vec();
        let mut changed_clustering_references = ChangedReferences::default();
        Self::apply_create_index_rules(
            &parent.schema,
            &mut final_touched,
            new_indices,
            removed_indices,
            &mut changed_clustering_references,
        )?;
        validate_clustering_of(parent, &changed_clustering_references)?;

        let mut extra_reader_flags = 0u64;
        let mut extra_writer_flags = 0u64;
        if new_indices.iter().any(is_tagged) {
            extra_reader_flags |= FLAG_FRAGMENT_REUSE_INDEX;
            extra_writer_flags |= FLAG_FRAGMENT_REUSE_INDEX;
        }
        if new_indices
            .iter()
            .any(|idx| !idx.covering_fields.is_empty())
        {
            extra_reader_flags |= FLAG_COVERED_INDEX_METADATA;
            extra_writer_flags |= FLAG_COVERED_INDEX_METADATA;
        }
        if new_indices
            .iter()
            .any(IndexMetadata::requires_independent_contract)
        {
            if CoveringContract::of(parent) == CoveringContract::Suffix {
                return Err(Error::not_supported(
                    "A Manifest LSM delta commit cannot upgrade index covering contract from Suffix to Independent",
                ));
            }
            extra_reader_flags |= FLAG_INDEPENDENT_COVERING_FIELDS;
            extra_writer_flags |= FLAG_INDEPENDENT_COVERING_FIELDS;
        }
        Ok((extra_reader_flags, extra_writer_flags))
    }

    /// Resolve `read_version_state`'s live fragment bitmap (only when MemWAL
    /// coverage tracking is active) and apply MemWAL index-coverage derivation
    /// without hydrating fragment payloads.
    #[doc(hidden)]
    pub async fn apply_lsm_mem_wal_index_coverage(
        reader: &LsmManifestReader,
        final_indices: &mut [IndexMetadata],
        segments_before: &LogicalIndexSegments,
        read_version_state: Option<ReadVersionState<'_>>,
        new_version: u64,
    ) -> Result<()> {
        let Some(mem_wal) = final_indices
            .iter()
            .find(|idx| idx.name == MEM_WAL_INDEX_NAME)
        else {
            return Ok(());
        };
        if !load_mem_wal_index_details(mem_wal.clone())?.tracks_coverage() {
            return Ok(());
        }
        let read_fragments = match read_version_state {
            Some(state) if state.manifest.is_lsm() => {
                Some(reader.resolve_live_fragment_ids(state.manifest).await?)
            }
            Some(state) => Some(
                state
                    .manifest
                    .fragments
                    .iter()
                    .map(|fragment| fragment.id as u32)
                    .collect(),
            ),
            None => None,
        };
        Self::apply_mem_wal_index_coverage_with_read_fragments(
            final_indices,
            segments_before,
            read_version_state,
            read_fragments,
            new_version,
        )
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::format::{DataStorageFormat, pb};
    use crate::transaction::TransactionBuilder;
    use prost::Message;

    #[test]
    fn validate_lsm_create_index_first_tagged_fri_trim_sets_flags() {
        let arrow_schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]);
        let schema = Schema::try_from(&arrow_schema).unwrap();
        let parent = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::default(),
            Default::default(),
        );
        let details = pb::FragmentReuseIndexDetails {
            content: Some(pb::fragment_reuse_index_details::Content::Inline(
                Default::default(),
            )),
        };
        let v0_fri = IndexMetadata {
            uuid: Uuid::new_v4(),
            name: FRAG_REUSE_INDEX_NAME.to_string(),
            fields: vec![],
            covering_fields: vec![],
            dataset_version: 1,
            fragment_bitmap: Some(RoaringBitmap::from_iter([0])),
            index_details: Some(Arc::new(prost_types::Any {
                type_url: "/lance.table.FragmentReuseIndexDetails".to_string(),
                value: details.encode_to_vec(),
            })),
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        };
        let mut tagged = v0_fri.clone();
        tagged.uuid = Uuid::new_v4();
        tagged.index_version = 1;
        let tx = TransactionBuilder::new(
            1,
            Operation::CreateIndex {
                new_indices: vec![tagged],
                removed_indices: vec![v0_fri.clone()],
            },
        )
        .build();
        let (r_flags, w_flags) = tx
            .validate_lsm_create_index(&parent, &[v0_fri], FragReuseUpdate::Trim, None)
            .expect("first-ever tagged FRI trim must succeed");
        assert_ne!(r_flags & FLAG_FRAGMENT_REUSE_INDEX, 0);
        assert_ne!(w_flags & FLAG_FRAGMENT_REUSE_INDEX, 0);
    }

    #[test]
    fn prepare_lsm_overwrite_overflow_returns_invalid_input() {
        let arrow_schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]);
        let schema = Schema::try_from(&arrow_schema).unwrap();
        let mut parent = Manifest::new(
            schema.clone(),
            Arc::new(vec![]),
            DataStorageFormat::default(),
            Default::default(),
        );
        parent.next_row_id = u64::MAX - 1;
        let mut frag = Fragment::new(0);
        frag.physical_rows = Some(4);
        let tx = TransactionBuilder::new(
            1,
            Operation::Overwrite {
                fragments: vec![frag],
                schema,
                config_upsert_values: None,
                initial_bases: None,
            },
        )
        .build();
        let err = tx
            .prepare_lsm_overwrite_fragments(&parent, 2, true)
            .expect_err("row id overflow must fail");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[test]
    fn apply_lsm_overwrite_preserves_stable_row_ids_with_default_config() {
        let arrow_schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]);
        let schema = Schema::try_from(&arrow_schema).unwrap();
        let mut parent = Manifest::new(
            schema.clone(),
            Arc::new(vec![]),
            DataStorageFormat::default(),
            Default::default(),
        );
        parent.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        parent.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        let mut shell = Manifest::new_from_previous(&parent, schema.clone(), Arc::new(vec![]));
        assert_eq!(shell.reader_feature_flags & FLAG_STABLE_ROW_IDS, 0);
        let tx = TransactionBuilder::new(
            1,
            Operation::Overwrite {
                fragments: vec![],
                schema,
                config_upsert_values: None,
                initial_bases: None,
            },
        )
        .build();
        tx.apply_and_validate_lsm_overwrite_manifest(
            &mut shell,
            &parent,
            &ManifestBuildConfig::default(),
            &[],
            true,
        )
        .expect("apply overwrite");
        assert_ne!(shell.reader_feature_flags & FLAG_STABLE_ROW_IDS, 0);
        assert_ne!(shell.writer_feature_flags & FLAG_STABLE_ROW_IDS, 0);
    }

    #[test]
    fn validate_restore_target_and_apply_invariants() {
        use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
        let schema = Schema::try_from(&ArrowSchema::new(vec![ArrowField::new(
            "id",
            DataType::Int32,
            false,
        )]))
        .unwrap();
        let mut current = Manifest::new(
            schema.clone(),
            Arc::new(vec![]),
            DataStorageFormat::default(),
            Default::default(),
        );
        current.version = 3;
        current.max_fragment_id = Some(9);
        current.next_row_id = 42;
        current.max_clustering_id = 7;
        current.max_allocated_field_id = Some(5);
        current.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        current.writer_feature_flags |= FLAG_STABLE_ROW_IDS | FLAG_NON_REUSABLE_FIELD_IDS;

        let mut target = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::default(),
            Default::default(),
        );
        target.version = 1;
        target.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        target.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        let err = Transaction::validate_restore_target(
            &target,
            &[],
            &current,
            &[],
            &ManifestBuildConfig::default(),
        )
        .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));

        target.max_allocated_field_id = Some(1);
        target.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
        Transaction::validate_restore_target(
            &target,
            &[],
            &current,
            &[],
            &ManifestBuildConfig::default(),
        )
        .expect("valid restore target");
        Transaction::apply_restore_manifest_invariants(&mut target, &current)
            .expect("apply invariants");
        assert_eq!(target.max_fragment_id, Some(9));
        assert_eq!(target.next_row_id, 42);
        assert_eq!(target.max_clustering_id, 7);
        assert_eq!(target.max_allocated_field_id, Some(5));
        assert_ne!(target.writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS, 0);
    }
}
