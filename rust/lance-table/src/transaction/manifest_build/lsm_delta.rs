// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM sparse delta builder consuming pure logical
//! [`PreparedFragmentChanges`] without constructing a full flat [`Manifest`].

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;

use lance_core::{Error, Result};
use roaring::RoaringBitmap;

use super::lsm_helpers::{
    ResolvedFragments, parent_header_from_lsm_parent, resolve_multi_segment_live_coverage,
};
use crate::feature_flags::{
    CoveringContract, ENABLE_UNSTABLE_DATA_OVERLAY_FILES_ENV, FLAG_BASE_PATHS,
    FLAG_COVERED_INDEX_METADATA, FLAG_DECIMAL32_AND_DECIMAL64, FLAG_DELETION_FILE_PATHS,
    FLAG_DELETION_FILES, FLAG_DISABLE_TRANSACTION_FILE, FLAG_FRAGMENT_REUSE_INDEX,
    FLAG_INDEPENDENT_COVERING_FIELDS, FLAG_INDEX_MINOR_VERSIONS, FLAG_INLINE_DELETIONS,
    FLAG_LOCAL_FRAGMENT_ALIASES, FLAG_MANAGED_BLOBS, FLAG_MANIFEST_LSM,
    FLAG_NON_REUSABLE_FIELD_IDS, FLAG_OBJECT_METADATA, FLAG_ROW_ADDR_INDICES,
    FLAG_SPILLED_ROW_LINEAGE, FLAG_STABLE_ROW_IDS, FLAG_TABLE_CONFIG, FLAG_TABLE_UUID,
    FLAG_UNSTABLE_DATA_OVERLAY_FILES, STICKY_PAIRED_FLAGS, STICKY_WRITER_FLAGS, can_write_dataset,
    managed_blobs_enabled, tracks_index_minor_versions, validate_data_overlay_files,
    validate_non_reusable_field_id_flags, validate_paired_feature_flags,
};
use crate::format::storage_contract::{
    check_fragments_storage_version_for_commit, check_manifest_storage_version_for_commit,
    finalize_fragments_storage_version, finalize_manifest_storage_version,
};
use crate::format::{Fragment, IndexMetadata, Manifest, ManifestBuildConfig, RowIdMeta};
use crate::io::manifest_lsm::{
    LsmCommitDelta, LsmManifestReader, encode_fragment_delta, fragment_physical_rows,
    make_remove_frag_action,
};
use crate::rowids::read_row_ids;
use crate::system_index::frag_reuse::metadata::is_tagged;
use crate::system_index::mem_wal::MEM_WAL_INDEX_NAME;
use crate::transaction::action::{ApplyError, Footprint};
use crate::transaction::logical::{
    FragmentChanges, PreparedFragmentChanges, check_build_preconditions,
    contested_claimed_fragment_ids, resolve_row_id_and_migration,
};
use crate::transaction::prepare::PreparedIndices;
use crate::transaction::rewrite::rewrite_source_fragment_ids;
use crate::transaction::row_version::resolve_created_at_versions_from_fragments;
use crate::transaction::validate::validate_non_reusable_field_id_transition;
use crate::transaction::{Operation, ReadVersionState, Transaction};

impl Transaction {
    /// Compatibility entry point that can only return complete flat manifests.
    /// External commits must consume a delta bound to the landing parent.
    #[doc(hidden)]
    pub fn build_manifest_with_preimages(
        &self,
        current_manifest: Option<&Manifest>,
        preimages: Option<&[Fragment]>,
        prepared: PreparedIndices,
        transaction_file_path: &str,
        config: &ManifestBuildConfig,
        read_version_state: Option<ReadVersionState<'_>>,
    ) -> Result<std::result::Result<(Manifest, Vec<IndexMetadata>), ApplyError>> {
        if preimages.is_some() || current_manifest.is_some_and(Manifest::is_lsm) {
            return Err(Error::not_supported(
                "A flat manifest cannot be built from a partial inventory or Manifest LSM parent",
            ));
        }
        self.build_manifest_prepared_or_apply_error(
            current_manifest,
            prepared,
            transaction_file_path,
            config,
            read_version_state,
        )
    }

    /// Apply against one immutable external parent. Only an LSM delta and
    /// the index list may leave this function.
    #[doc(hidden)]
    #[allow(clippy::too_many_arguments)]
    pub async fn build_lsm_delta<F>(
        &self,
        parent: &Manifest,
        reader: &LsmManifestReader,
        prepared: PreparedIndices,
        transaction_file_path: &str,
        config: &ManifestBuildConfig,
        read_version_state: Option<ReadVersionState<'_>>,
        migrate: impl FnOnce(Arc<Vec<Fragment>>) -> F,
    ) -> Result<(LsmCommitDelta, Vec<IndexMetadata>)>
    where
        F: Future<Output = Result<Arc<Vec<Fragment>>>>,
    {
        let operation = &self.operation;
        if !parent.is_lsm()
            || config.migration_next_row_id().is_some()
            || config.activate_non_reusable_field_ids()
        {
            return Err(Error::not_supported(
                "Sparse apply requires a Manifest LSM parent without an ID migration",
            ));
        }

        match operation {
            Operation::Append { .. }
            | Operation::Delete { .. }
            | Operation::Rewrite { .. }
            | Operation::Update { .. }
            | Operation::DataReplacement { .. }
            | Operation::DataOverlay { .. } => {
                self.build_lsm_fragment_changes_delta(
                    parent,
                    reader,
                    prepared,
                    transaction_file_path,
                    config,
                    read_version_state,
                    migrate,
                )
                .await
            }
            Operation::ReserveFragments { num_fragments } => {
                self.build_lsm_reserve_fragments_delta(
                    parent,
                    reader,
                    prepared,
                    *num_fragments,
                    transaction_file_path,
                    config,
                    read_version_state,
                )
                .await
            }
            _ => Err(Error::not_supported(
                "Operation cannot be applied to sparse Manifest LSM inputs",
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_lsm_reserve_fragments_delta(
        &self,
        parent: &Manifest,
        reader: &LsmManifestReader,
        prepared: PreparedIndices,
        num_fragments: u32,
        transaction_file_path: &str,
        config: &ManifestBuildConfig,
        read_version_state: Option<ReadVersionState<'_>>,
    ) -> Result<(LsmCommitDelta, Vec<IndexMetadata>)> {
        let parent_lsm = parent
            .manifest_lsm
            .as_ref()
            .ok_or_else(|| Error::not_supported("Sparse apply requires a Manifest LSM parent"))?;
        if parent.max_fragment_id.is_none() && parent_lsm.total_fragments != 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "Non-empty snapshot has no fragment ID watermark",
            ));
        }
        check_build_preconditions(
            &self.operation,
            Some(parent.version),
            parent.reader_feature_flags & FLAG_FRAGMENT_REUSE_INDEX != 0,
            &prepared,
            config,
        )?;
        let mem_wal_segments_before = prepared
            .original()
            .iter()
            .any(|idx| idx.name == MEM_WAL_INDEX_NAME)
            .then(|| Self::logical_index_segments(prepared.original()));
        let (original_indices, mut final_indices, _frag_reuse) = prepared.into_parts();
        let next_row_id = resolve_row_id_and_migration(
            Some((parent.uses_stable_row_ids(), parent.next_row_id)),
            &original_indices,
            &mut final_indices,
            config,
        )?;
        let new_version = parent.version + 1;
        if let Some(segments_before) = &mem_wal_segments_before {
            Self::apply_lsm_mem_wal_index_coverage(
                reader,
                &mut final_indices,
                segments_before,
                read_version_state,
                new_version,
            )
            .await?;
        }
        let next_max_fragment_id = if num_fragments == 0 {
            parent.max_fragment_id
        } else {
            let next_start = parent.max_fragment_id.map_or(0u64, |id| u64::from(id) + 1);
            let reserved_max = next_start
                .checked_add(u64::from(num_fragments) - 1)
                .ok_or_else(|| Error::invalid_input("Fragment id overflow"))?;
            Some(u32::try_from(reserved_max).map_err(|_| {
                Error::invalid_input(format!(
                    "Fragment id {reserved_max} exceeds the row address limit"
                ))
            })?)
        };
        let (extra_reader_flags, extra_writer_flags) = Self::derive_lsm_delta_feature_flags(
            parent,
            &[],
            &mut final_indices,
            new_version,
            config,
        )?;
        Ok((
            LsmCommitDelta {
                version: new_version,
                timestamp_nanos: config.timestamp_nanos().unwrap_or(0),
                frag_actions: Vec::new(),
                frag_count_delta: 0,
                total_rows_delta: 0,
                idx_actions: Vec::new(),
                updated_schema: None,
                next_max_fragment_id,
                next_row_id: next_row_id.unwrap_or(parent.next_row_id),
                next_max_allocated_field_id: parent.max_allocated_field_id,
                next_max_clustering_id: parent.max_clustering_id,
                transaction_file: (!transaction_file_path.is_empty())
                    .then(|| transaction_file_path.to_string()),
                extra_reader_flags: extra_reader_flags & !FLAG_MANIFEST_LSM,
                extra_writer_flags: extra_writer_flags & !FLAG_MANIFEST_LSM,
            },
            final_indices,
        ))
    }

    /// Validate a checked logical manifest against its immutable Manifest LSM
    /// parent and diff `checked.fragments` against `before` to produce one
    /// [`LsmCommitDelta`].
    #[doc(hidden)]
    pub fn build_lsm_delta_from_checked(
        &self,
        parent: &Manifest,
        before: &[Fragment],
        mut checked: Manifest,
        _config: &ManifestBuildConfig,
        allow_schema_change: bool,
    ) -> Result<LsmCommitDelta> {
        let operation = &self.operation;
        if allow_schema_change
            && !matches!(
                operation,
                Operation::Project { .. } | Operation::Merge { .. }
            )
        {
            return Err(Error::not_supported(
                "A Manifest LSM schema delta commit supports only Project and Merge",
            ));
        }
        let mut seen_frag_ids = HashSet::with_capacity(checked.fragments.len());
        for fragment in checked.fragments.iter() {
            if !seen_frag_ids.insert(fragment.id) {
                return Err(Error::invalid_input(format!(
                    "Fragment ids must be unique, found duplicate {}",
                    fragment.id
                )));
            }
        }
        if let Some((id, field)) = Self::duplicate_file_field_id(&checked.fragments) {
            return Err(Error::invalid_input(format!(
                "Fragment {id} has multiple providers of field {field}"
            )));
        }
        validate_non_reusable_field_id_transition(parent, &checked, operation)?;
        if allow_schema_change
            && parent.max_allocated_field_id.is_none()
            && matches!(operation, Operation::Merge { .. })
        {
            let parent_schema_ids: HashSet<i32> =
                parent.schema.fields_pre_order().map(|f| f.id).collect();
            let parent_file_ids: HashSet<i32> = before
                .iter()
                .flat_map(|fragment| fragment.referenced_lance_files())
                .flat_map(|file| file.fields.iter().copied())
                .collect();
            if let Some(field) = checked.schema.fields_pre_order().find(|f| {
                f.id >= 0 && !parent_schema_ids.contains(&f.id) && parent_file_ids.contains(&f.id)
            }) {
                return Err(Error::invalid_input(format!(
                    "Merge operation introduces field '{}' with id {}, which is still referenced by existing data or overlay files",
                    field.name, field.id
                )));
            }
        }
        check_manifest_storage_version_for_commit(&mut checked)?;
        finalize_manifest_storage_version(&mut checked)?;
        validate_data_overlay_files(&checked)?;
        if checked.data_storage_format != parent.data_storage_format {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change the storage format",
            ));
        }
        let schema_changed =
            checked.schema != parent.schema || checked.schema.metadata != parent.schema.metadata;
        if !allow_schema_change && schema_changed {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change the schema",
            ));
        }
        if checked.config != parent.config
            || checked.table_metadata != parent.table_metadata
            || checked.base_paths != parent.base_paths
            || checked.clustering != parent.clustering
            || checked.branch != parent.branch
            || checked.table_uuid != parent.table_uuid
        {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change table config, metadata, bases, clustering, or identity",
            ));
        }

        let contract = CoveringContract::of(parent);
        let track_minor = tracks_index_minor_versions(parent);
        if (contract == CoveringContract::Suffix
            && CoveringContract::of(&checked) == CoveringContract::Independent)
            || track_minor != tracks_index_minor_versions(&checked)
        {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change index encoding",
            ));
        }

        let mut frag_actions = Vec::with_capacity(checked.fragments.len().max(before.len()));
        let mut frag_count_delta: i64 = 0;
        let mut total_rows_delta: i64 = 0;
        let mut old = before.iter().map(|f| (f.id, f)).collect::<HashMap<_, _>>();
        for fragment in checked.fragments.iter() {
            let prior = old.remove(&fragment.id);
            if let Some(previous) = prior
                && previous == fragment
            {
                continue;
            }
            let next_phys = fragment_physical_rows(fragment)? as i64;
            match prior {
                Some(p) => {
                    let prev_phys = fragment_physical_rows(p)? as i64;
                    total_rows_delta += next_phys - prev_phys;
                }
                None => {
                    frag_count_delta += 1;
                    total_rows_delta += next_phys;
                }
            }
            frag_actions.push(encode_fragment_delta(prior, fragment)?);
        }
        for removed in old.into_values() {
            frag_count_delta -= 1;
            total_rows_delta -= fragment_physical_rows(removed)? as i64;
            frag_actions.push(make_remove_frag_action(removed)?);
        }
        frag_actions.sort_unstable_by_key(|a| a.fragment_id);

        Ok(LsmCommitDelta {
            version: checked.version,
            timestamp_nanos: checked.timestamp_nanos,
            frag_actions,
            frag_count_delta,
            total_rows_delta,
            idx_actions: Vec::new(),
            updated_schema: (allow_schema_change && schema_changed).then_some(checked.schema),
            next_max_fragment_id: checked.max_fragment_id,
            next_row_id: checked.next_row_id,
            next_max_allocated_field_id: checked.max_allocated_field_id,
            next_max_clustering_id: checked.max_clustering_id,
            transaction_file: checked.transaction_file.clone(),
            extra_reader_flags: checked.reader_feature_flags & !FLAG_MANIFEST_LSM,
            extra_writer_flags: checked.writer_feature_flags & !FLAG_MANIFEST_LSM,
        })
    }

    /// Additive feature-flag & index-policy derivation for pure logical delta
    /// commits operating strictly on `parent` header bits, `written` fragments,
    /// and `final_indices` with zero parent fragment reads.
    fn derive_lsm_delta_feature_flags(
        parent: &Manifest,
        written: &[Fragment],
        final_indices: &mut [IndexMetadata],
        new_version: u64,
        config: &ManifestBuildConfig,
    ) -> Result<(u64, u64)> {
        validate_paired_feature_flags(parent)?;
        validate_non_reusable_field_id_flags(parent)?;

        let mut extra_reader_flags = parent.reader_feature_flags & STICKY_PAIRED_FLAGS;
        let mut extra_writer_flags = parent.writer_feature_flags & STICKY_WRITER_FLAGS;

        let any_new_row_ids = written.iter().any(|f| f.row_id_meta.is_some());
        let all_new_row_ids = written.iter().all(|f| f.row_id_meta.is_some());
        let effective_uses_stable_row_ids = if config.auto_set_feature_flags() {
            parent.uses_stable_row_ids()
                || config.use_stable_row_ids()
                || (!written.is_empty() && any_new_row_ids && all_new_row_ids)
        } else {
            false
        };

        if config.auto_set_feature_flags() {
            for fragment in written {
                if let Some(deletion_file) = &fragment.deletion_file {
                    extra_reader_flags |= FLAG_DELETION_FILES;
                    extra_writer_flags |= FLAG_DELETION_FILES;
                    if deletion_file.is_inline() {
                        extra_reader_flags |= FLAG_INLINE_DELETIONS;
                        extra_writer_flags |= FLAG_INLINE_DELETIONS;
                    }
                    if deletion_file.path.is_some() {
                        extra_reader_flags |= FLAG_DELETION_FILE_PATHS;
                        extra_writer_flags |= FLAG_DELETION_FILE_PATHS;
                    }
                }
                if !fragment.overlays.is_empty() {
                    extra_reader_flags |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
                    extra_writer_flags |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
                }
                if fragment.has_spilled_row_lineage() {
                    extra_reader_flags |= FLAG_SPILLED_ROW_LINEAGE;
                    extra_writer_flags |= FLAG_SPILLED_ROW_LINEAGE;
                }
                if fragment.clustering_id.is_some() || !fragment.metadata.is_empty() {
                    extra_writer_flags |= FLAG_OBJECT_METADATA;
                }
            }
            if effective_uses_stable_row_ids {
                extra_reader_flags |= FLAG_STABLE_ROW_IDS;
                extra_writer_flags |= FLAG_STABLE_ROW_IDS;
            }
            if lance_core::datatypes::first_decimal32_or_decimal64_field(&parent.schema).is_some() {
                extra_reader_flags |= FLAG_DECIMAL32_AND_DECIMAL64;
                extra_writer_flags |= FLAG_DECIMAL32_AND_DECIMAL64;
            }
            if parent.max_clustering_id != 0 || !parent.clustering.is_empty() {
                extra_writer_flags |= FLAG_OBJECT_METADATA;
            }
            if !parent.config.is_empty() {
                extra_writer_flags |= FLAG_TABLE_CONFIG;
            }
            if !parent.base_paths.is_empty() {
                extra_reader_flags |= FLAG_BASE_PATHS;
                extra_writer_flags |= FLAG_BASE_PATHS;
            }
            if config.disable_transaction_file() {
                extra_writer_flags |= FLAG_DISABLE_TRANSACTION_FILE;
            }
            if parent.max_allocated_field_id.is_some() {
                extra_writer_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
            }
            if parent.table_uuid.is_some() {
                extra_writer_flags |= FLAG_TABLE_UUID;
            }
        }

        if managed_blobs_enabled(&parent.schema)? {
            extra_reader_flags |= FLAG_MANAGED_BLOBS;
            extra_writer_flags |= FLAG_MANAGED_BLOBS;
        }

        if !can_write_dataset(FLAG_UNSTABLE_DATA_OVERLAY_FILES)
            && written.iter().any(|f| !f.overlays.is_empty())
        {
            return Err(Error::not_supported(format!(
                "Cannot commit version {new_version}: it carries data overlay files, an unreleased format that \
                 may still change; set {ENABLE_UNSTABLE_DATA_OVERLAY_FILES_ENV} to read and write \
                 them with this build of Lance"
            )));
        }

        let track_minor = tracks_index_minor_versions(parent);
        for index in final_indices.iter_mut() {
            if !index.covering_fields.is_empty() {
                extra_reader_flags |= FLAG_COVERED_INDEX_METADATA;
                extra_writer_flags |= FLAG_COVERED_INDEX_METADATA;
            }
            if index.requires_independent_contract() {
                extra_reader_flags |= FLAG_INDEPENDENT_COVERING_FIELDS;
                extra_writer_flags |= FLAG_INDEPENDENT_COVERING_FIELDS;
            }
            index.validate_local_fragment_aliases_for_manifest(effective_uses_stable_row_ids)?;
            if effective_uses_stable_row_ids && index.results_are_row_addrs() {
                extra_writer_flags |= FLAG_ROW_ADDR_INDICES;
            }
            if !index.local_fragment_aliases.is_empty() {
                extra_reader_flags |= FLAG_LOCAL_FRAGMENT_ALIASES;
                extra_writer_flags |= FLAG_LOCAL_FRAGMENT_ALIASES;
            }
            if is_tagged(index) {
                extra_reader_flags |= FLAG_FRAGMENT_REUSE_INDEX;
                extra_writer_flags |= FLAG_FRAGMENT_REUSE_INDEX;
            }
            if index.clustering_id.is_some()
                || !index.metadata.is_empty()
                || index.stores_fts_fragment_membership()
            {
                extra_writer_flags |= FLAG_OBJECT_METADATA;
            }
            if !track_minor {
                index.minor_version = 0;
            }
        }
        if track_minor {
            extra_writer_flags |= FLAG_INDEX_MINOR_VERSIONS;
        }

        Ok((extra_reader_flags, extra_writer_flags))
    }

    /// Unified Manifest LSM delta builder consuming pure logical
    /// [`PreparedFragmentChanges`] (`prepare_append`, `prepare_delete`,
    /// `prepare_rewrite`, `prepare_update`, `prepare_data_replacement`,
    /// `prepare_data_overlay`) without constructing a scratch `Manifest`.
    #[allow(clippy::too_many_arguments)]
    async fn build_lsm_fragment_changes_delta<F>(
        &self,
        parent: &Manifest,
        reader: &LsmManifestReader,
        prepared: PreparedIndices,
        transaction_file_path: &str,
        config: &ManifestBuildConfig,
        read_version_state: Option<ReadVersionState<'_>>,
        migrate: impl FnOnce(Arc<Vec<Fragment>>) -> F,
    ) -> Result<(LsmCommitDelta, Vec<IndexMetadata>)>
    where
        F: Future<Output = Result<Arc<Vec<Fragment>>>>,
    {
        let parent_lsm = parent
            .manifest_lsm
            .as_ref()
            .ok_or_else(|| Error::not_supported("Sparse apply requires a Manifest LSM parent"))?;

        let mut optional_ids = HashSet::new();
        let (allocates_id, mut lookup_ids) = match &self.operation {
            Operation::Append { fragments } => (
                true,
                fragments
                    .iter()
                    .filter_map(|f| {
                        (f.id != 0 && parent.max_fragment_id().is_some_and(|high| f.id <= high))
                            .then_some(f.id)
                    })
                    .collect::<Vec<_>>(),
            ),
            Operation::Delete { .. } => (false, Footprint::operation_fragment_ids(&self.operation)),
            Operation::Rewrite { groups, .. } => {
                let allocates = groups
                    .iter()
                    .flat_map(|g| g.new_fragments.iter())
                    .any(|f| f.id == 0);
                let mut ids = rewrite_source_fragment_ids(groups);
                ids.extend(
                    groups
                        .iter()
                        .flat_map(|g| g.new_fragments.iter())
                        .filter_map(|f| {
                            (f.id != 0 && parent.max_fragment_id().is_some_and(|high| f.id <= high))
                                .then_some(f.id)
                        }),
                );
                (allocates, ids)
            }
            Operation::Update { new_fragments, .. } => {
                let allocates = new_fragments.iter().any(|f| f.id == 0);
                let mut ids = Footprint::operation_fragment_ids(&self.operation);
                let required: HashSet<u64> = ids.iter().copied().collect();
                for frag in new_fragments {
                    if frag.id != 0 && !required.contains(&frag.id) {
                        optional_ids.insert(frag.id);
                        ids.push(frag.id);
                    }
                }
                for id in contested_claimed_fragment_ids(new_fragments, prepared.original()) {
                    if !required.contains(&id) {
                        optional_ids.insert(id);
                        ids.push(id);
                    }
                }
                (allocates, ids)
            }
            Operation::DataReplacement { .. } => {
                (false, Footprint::operation_fragment_ids(&self.operation))
            }
            Operation::DataOverlay { groups } => {
                let ids: Vec<u64> = groups.iter().map(|g| g.fragment_id).collect();
                optional_ids.extend(ids.iter().copied());
                (false, ids)
            }
            other => {
                return Err(Error::internal(format!(
                    "build_lsm_fragment_changes_delta called for unsupported operation {}",
                    other.name()
                )));
            }
        };
        if allocates_id && parent.max_fragment_id.is_none() && parent_lsm.total_fragments != 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "Non-empty snapshot has no fragment ID watermark",
            ));
        }

        lookup_ids.sort_unstable();
        lookup_ids.dedup();

        let mut before_by_id: HashMap<u64, Fragment> = HashMap::with_capacity(lookup_ids.len());
        let mut existing_claimed_ids = RoaringBitmap::new();
        if !lookup_ids.is_empty() {
            let resolved = ResolvedFragments::resolve(reader, parent, &lookup_ids)
                .await?
                .into_preimages(parent, &lookup_ids, &self.operation, &optional_ids)?;
            for frag in resolved {
                if let Ok(id_u32) = u32::try_from(frag.id) {
                    existing_claimed_ids.insert(id_u32);
                }
                before_by_id.insert(frag.id, frag);
            }
        }

        let mem_wal_segments_before = prepared
            .original()
            .iter()
            .any(|idx| idx.name == MEM_WAL_INDEX_NAME)
            .then(|| Self::logical_index_segments(prepared.original()));
        let header = parent_header_from_lsm_parent(parent, parent_lsm.total_fragments);
        let PreparedFragmentChanges {
            version: new_version,
            promoted_schema,
            fragments:
                FragmentChanges {
                    removed,
                    deletion_updates,
                    replaced,
                    added,
                },
            mut final_indices,
            max_fragment_id,
            next_row_id,
        } = match &self.operation {
            Operation::Append { .. } => {
                self.prepare_append(&header, prepared, &existing_claimed_ids, config)?
            }
            Operation::Delete {
                deleted_fragment_ids,
                ..
            } => {
                let deleted_ids: HashSet<u64> = deleted_fragment_ids.iter().copied().collect();
                let known_live: RoaringBitmap = before_by_id
                    .keys()
                    .copied()
                    .filter(|id| !deleted_ids.contains(id))
                    .filter_map(|id| u32::try_from(id).ok())
                    .collect();
                let live_segments = resolve_multi_segment_live_coverage(
                    parent,
                    reader,
                    prepared.prepared(),
                    &deleted_ids,
                    &known_live,
                )
                .await?;
                self.prepare_delete(
                    &header,
                    prepared,
                    |index| live_segments.get(&index.uuid).copied().unwrap_or(false),
                    config,
                )?
            }
            Operation::Rewrite { .. } => {
                let existing_source_ids: HashSet<u64> = before_by_id.keys().copied().collect();
                self.prepare_rewrite(
                    &header,
                    prepared,
                    &existing_source_ids,
                    &existing_claimed_ids,
                    config,
                )?
            }
            Operation::Update {
                removed_fragment_ids,
                new_fragments,
                ..
            } => {
                let deleted_ids: HashSet<u64> = removed_fragment_ids.iter().copied().collect();
                let known_live: RoaringBitmap = before_by_id
                    .keys()
                    .copied()
                    .filter(|id| !deleted_ids.contains(id))
                    .filter_map(|id| u32::try_from(id).ok())
                    .collect();
                let live_segments = resolve_multi_segment_live_coverage(
                    parent,
                    reader,
                    prepared.prepared(),
                    &deleted_ids,
                    &known_live,
                )
                .await?;

                let mut created_at_fragments: Vec<Fragment> =
                    before_by_id.values().cloned().collect();
                if parent.uses_stable_row_ids() && !new_fragments.is_empty() {
                    let mut remaining = Self::carried_update_row_ids(new_fragments)?;
                    if !remaining.is_empty() {
                        for frag in &created_at_fragments {
                            let seq = match &frag.row_id_meta {
                                Some(RowIdMeta::Inline(data)) => {
                                    Some(std::borrow::Cow::Owned(read_row_ids(data)?))
                                }
                                Some(RowIdMeta::Column) => config
                                    .spilled_row_lineage()
                                    .get(&frag.id)
                                    .and_then(|l| l.row_ids.as_deref())
                                    .map(std::borrow::Cow::Borrowed),
                                None => None,
                            };
                            if let Some(seq) = seq {
                                for rid in seq.iter() {
                                    remaining.remove(&rid);
                                }
                            }
                            if remaining.is_empty() {
                                break;
                            }
                        }
                        if !remaining.is_empty() {
                            created_at_fragments = reader.resolve_all_fragments(parent).await?;
                        }
                    }
                }
                let touched_parents: HashMap<u64, &Fragment> =
                    before_by_id.iter().map(|(&id, f)| (id, f)).collect();
                self.prepare_update(
                    &header,
                    prepared,
                    &touched_parents,
                    |needed| {
                        resolve_created_at_versions_from_fragments(
                            &created_at_fragments,
                            needed,
                            config.spilled_row_lineage(),
                        )
                    },
                    |index| live_segments.get(&index.uuid).copied().unwrap_or(false),
                    config,
                )?
            }
            Operation::DataReplacement { .. } => {
                let touched_parents: HashMap<u64, &Fragment> =
                    before_by_id.iter().map(|(&id, f)| (id, f)).collect();
                self.prepare_data_replacement(&header, prepared, &touched_parents, config)?
            }
            Operation::DataOverlay { .. } => {
                let touched_parents: HashMap<u64, &Fragment> =
                    before_by_id.iter().map(|(&id, f)| (id, f)).collect();
                self.prepare_data_overlay(&header, prepared, &touched_parents, config)?
            }
            _ => unreachable!("operation checked above"),
        };

        let mut removed_preimages = if removed.is_empty() {
            HashMap::new()
        } else {
            let mut map = HashMap::with_capacity(removed.len());
            for removed_id in &removed {
                if let Some(frag) = before_by_id.remove(removed_id) {
                    map.insert(*removed_id, frag);
                }
            }
            map
        };

        let mut updated_preimages: HashMap<u64, Fragment> =
            HashMap::with_capacity(deletion_updates.len() + replaced.len());
        let mut written_fragments: Vec<Fragment> =
            Vec::with_capacity(added.len() + deletion_updates.len() + replaced.len());
        for update in deletion_updates {
            if let Some(prev) = before_by_id.remove(&update.fragment_id) {
                let mut next = prev.clone();
                next.deletion_file = update.deletion_file;
                updated_preimages.insert(update.fragment_id, prev);
                written_fragments.push(next);
            }
        }
        if !written_fragments.is_empty() {
            Self::normalize_fragments(&mut written_fragments)?;
            Self::check_row_lineage_carriers(&written_fragments).map_err(|(_, error)| error)?;
        }
        for replacement in replaced {
            if let Some(prev) = before_by_id.remove(&replacement.id) {
                updated_preimages.insert(replacement.id, prev);
            }
            written_fragments.push(replacement);
        }

        let mut seen_frag_ids = HashSet::with_capacity(added.len() + written_fragments.len());
        for fragment in &written_fragments {
            seen_frag_ids.insert(fragment.id);
        }
        for fragment in &added {
            if fragment.id > u64::from(u32::MAX) {
                return Err(Error::invalid_input(format!(
                    "Fragment id {} exceeds the row address limit",
                    fragment.id
                )));
            }
            if before_by_id.contains_key(&fragment.id) || !seen_frag_ids.insert(fragment.id) {
                return Err(Error::invalid_input(format!(
                    "Fragment ids must be unique, found duplicate {}",
                    fragment.id
                )));
            }
        }
        written_fragments.extend(added);
        written_fragments.sort_unstable_by_key(|f| f.id);

        if let Some((id, field)) = Self::duplicate_file_field_id(&written_fragments) {
            return Err(Error::invalid_input(format!(
                "Fragment {id} has multiple providers of field {field}"
            )));
        }
        if let Some(parent_max_field_id) = parent.max_allocated_field_id {
            let parent_schema_ids: HashSet<i32> = parent
                .schema
                .fields_pre_order()
                .map(|field| field.id)
                .collect();
            for field_id in written_fragments
                .iter()
                .flat_map(|fragment| fragment.referenced_lance_files())
                .flat_map(|file| file.fields.iter().copied())
                .filter(|field_id| *field_id >= 0)
            {
                if field_id > parent_max_field_id && !parent_schema_ids.contains(&field_id) {
                    return Err(Error::invalid_input(format!(
                        "Data file or overlay references new field ID {field_id}, but the canonical successor schema does not contain that identity"
                    )));
                }
            }
        }
        if promoted_schema.is_some() {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change the schema",
            ));
        }

        if let Some(segments_before) = &mem_wal_segments_before {
            Self::apply_lsm_mem_wal_index_coverage(
                reader,
                &mut final_indices,
                segments_before,
                read_version_state,
                new_version,
            )
            .await?;
        }

        let (mut extra_reader_feature_flags, mut extra_writer_feature_flags) =
            Self::derive_lsm_delta_feature_flags(
                parent,
                &written_fragments,
                &mut final_indices,
                new_version,
                config,
            )?;

        let mut storage_format = parent.data_storage_format.clone();
        let mut combined_reader_flags =
            (parent.reader_feature_flags & !FLAG_MANIFEST_LSM) | extra_reader_feature_flags;
        let mut combined_writer_flags =
            (parent.writer_feature_flags & !FLAG_MANIFEST_LSM) | extra_writer_feature_flags;
        check_fragments_storage_version_for_commit(
            &parent.schema,
            &mut storage_format,
            &mut combined_reader_flags,
            &mut combined_writer_flags,
            &written_fragments,
        )?;
        finalize_fragments_storage_version(
            &parent.schema,
            &mut storage_format,
            &mut combined_reader_flags,
            &mut combined_writer_flags,
            &written_fragments,
        )?;
        if storage_format != parent.data_storage_format {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change the storage format",
            ));
        }
        extra_reader_feature_flags |= combined_reader_flags & !FLAG_MANIFEST_LSM;
        extra_writer_feature_flags |= combined_writer_flags & !FLAG_MANIFEST_LSM;

        let parent_contract = CoveringContract::of(parent);
        let next_contract = if combined_reader_flags & FLAG_INDEPENDENT_COVERING_FIELDS != 0
            || combined_writer_flags & FLAG_INDEPENDENT_COVERING_FIELDS != 0
        {
            CoveringContract::Independent
        } else {
            CoveringContract::Suffix
        };
        let parent_track_minor = tracks_index_minor_versions(parent);
        let next_track_minor = combined_writer_flags & FLAG_INDEX_MINOR_VERSIONS != 0;
        if (parent_contract == CoveringContract::Suffix
            && next_contract == CoveringContract::Independent)
            || parent_track_minor != next_track_minor
        {
            return Err(Error::not_supported(
                "A Manifest LSM delta commit cannot change index encoding",
            ));
        }

        let written_arc = Arc::new(written_fragments);
        let migrated = migrate(Arc::clone(&written_arc)).await?;
        if !Arc::ptr_eq(&written_arc, &migrated)
            && !written_arc
                .iter()
                .map(|f| f.id)
                .eq(migrated.iter().map(|f| f.id))
        {
            return Err(Error::internal(
                "Migration changed the sparse fragment write set",
            ));
        }

        let mut frag_actions = Vec::with_capacity(migrated.len() + removed_preimages.len());
        let mut frag_count_delta: i64 = 0;
        let mut total_rows_delta: i64 = 0;
        for fragment in migrated.iter() {
            let prior = updated_preimages
                .remove(&fragment.id)
                .or_else(|| removed_preimages.remove(&fragment.id));
            if prior.as_ref() == Some(fragment) {
                continue;
            }
            let next_phys = fragment_physical_rows(fragment)? as i64;
            match &prior {
                Some(p) => {
                    let prev_phys = fragment_physical_rows(p)? as i64;
                    total_rows_delta += next_phys - prev_phys;
                }
                None => {
                    frag_count_delta += 1;
                    total_rows_delta += next_phys;
                }
            }
            frag_actions.push(encode_fragment_delta(prior.as_ref(), fragment)?);
        }
        for removed_frag in removed_preimages.values() {
            frag_count_delta -= 1;
            total_rows_delta -= fragment_physical_rows(removed_frag)? as i64;
            frag_actions.push(make_remove_frag_action(removed_frag)?);
        }
        frag_actions.sort_unstable_by_key(|a| a.fragment_id);

        let next_max_fragment_id = max_fragment_id
            .map(|id| {
                u32::try_from(id).map_err(|_| {
                    Error::invalid_input(format!("Fragment id {id} exceeds the row address limit"))
                })
            })
            .transpose()?;

        Ok((
            LsmCommitDelta {
                version: new_version,
                timestamp_nanos: config.timestamp_nanos().unwrap_or(0),
                frag_actions,
                frag_count_delta,
                total_rows_delta,
                idx_actions: Vec::new(),
                updated_schema: None,
                next_max_fragment_id,
                next_row_id: next_row_id.unwrap_or(parent.next_row_id),
                next_max_allocated_field_id: parent.max_allocated_field_id,
                next_max_clustering_id: parent.max_clustering_id,
                transaction_file: (!transaction_file_path.is_empty())
                    .then(|| transaction_file_path.to_string()),
                extra_reader_flags: extra_reader_feature_flags & !FLAG_MANIFEST_LSM,
                extra_writer_flags: extra_writer_feature_flags & !FLAG_MANIFEST_LSM,
            },
            final_indices,
        ))
    }
}
