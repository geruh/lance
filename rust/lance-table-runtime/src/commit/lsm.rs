// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM encoding for table commits. The checked path below consumes
//! only finalized fragment and index changes from the ordinary transaction builder.

use std::collections::{HashMap, HashSet};

use lance_core::{Error, Result};
use lance_io::object_store::ObjectStore;
use lance_table::feature_flags::{
    CoveringContract, FLAG_DELETION_FILE_PATHS, FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS,
    FLAG_SPILLED_ROW_LINEAGE, FLAG_UNSTABLE_DATA_OVERLAY_FILES, tracks_index_minor_versions,
};
use lance_table::format::{Fragment, IndexMetadata, Manifest, ManifestBuildConfig, RowIdMeta, pb};
use lance_table::io::commit::CommitHandler;
use lance_table::io::manifest::{read_manifest, read_manifest_indexes};
use lance_table::io::manifest_lsm::{
    LsmCommitDelta, LsmConfig, build_lsm_commit_manifest, build_lsm_overwrite_manifest,
    build_lsm_restore_manifest, encode_index_metadata, index_sort_key,
    make_patch_data_files_action, make_remove_frag_action, make_upsert_frag_action,
};
use lance_table::rowids::version::build_version_meta;
use lance_table::rowids::{RowIdSequence, read_row_ids, write_row_ids};
use lance_table::transaction::{Operation, Transaction, UpdateMap};

use crate::Table;

/// Finalize the index domain after runtime coverage migration, then
/// encode the checked fragment changes against this attempt's parent.
pub(super) async fn encode_changes(
    table: &Table,
    mut delta: LsmCommitDelta,
    indices: &[IndexMetadata],
    tag: Option<String>,
) -> Result<Manifest> {
    if table.manifest.version.checked_add(1) != Some(delta.version) {
        return Err(Error::internal(format!(
            "Delta version {} cannot land on parent {}",
            delta.version, table.manifest.version
        )));
    }
    // Compare the stored list with the final list after coverage withdrawal.
    // Unchanged segments need no index action.
    let original = table.load_index_metadata().await?;
    let mut prior = original
        .iter()
        .map(|idx| ((idx.name.as_str(), idx.uuid), idx))
        .collect::<HashMap<_, _>>();
    let contract = CoveringContract::of(&table.manifest);
    let track_minor = tracks_index_minor_versions(&table.manifest);
    let idx_actions = &mut delta.idx_actions;
    for index in indices {
        if prior.remove(&(index.name.as_str(), index.uuid)) == Some(index) {
            continue;
        }
        idx_actions.push(pb::LsmIdxDeltaAction {
            index_key: index_sort_key(&index.name, &index.uuid),
            index_uuid: index.uuid.as_bytes().to_vec(),
            index_name: index.name.clone(),
            action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(
                encode_index_metadata(index, contract, track_minor)?,
            )),
        });
    }
    for index in prior.into_values() {
        idx_actions.push(pb::LsmIdxDeltaAction {
            index_key: index_sort_key(&index.name, &index.uuid),
            index_uuid: index.uuid.as_bytes().to_vec(),
            index_name: index.name.clone(),
            action: Some(pb::lsm_idx_delta_action::Action::RemoveIndex(true)),
        });
    }
    idx_actions.sort_unstable_by(|a, b| a.index_key.cmp(&b.index_key));

    let config = LsmConfig::from_manifest_config(&table.manifest.config);
    let mut result = build_lsm_commit_manifest(
        &table.state.object_store,
        &table.state.base,
        &table.lsm_reader(),
        &table.manifest,
        delta,
        &config,
    )
    .await?;
    result.tag = tag;
    result.writer_version = Some(Default::default());
    Ok(result)
}

/// Build the next LSM [`Manifest`] for `transaction` landing on an LSM parent `dataset`.
///
/// Returns `(manifest, indices_for_cache)` where `manifest` preserves `FLAG_MANIFEST_LSM`
/// (`manifest.fragments` empty, `manifest.index_section == None`).
#[allow(clippy::too_many_arguments)]
pub(super) async fn build_other_lsm_transaction_manifest(
    dataset: &Table,
    object_store: &ObjectStore,
    commit_handler: &dyn CommitHandler,
    transaction: &Transaction,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    timestamp_nanos: u128,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = dataset.manifest.as_ref();
    if prev.manifest_lsm.is_none() {
        return Err(Error::internal(
            "build_other_lsm_transaction_manifest called on non-LSM manifest",
        ));
    }
    let reader = dataset.lsm_reader();
    let config = LsmConfig::from_manifest_config(&prev.config);
    let tx_file_opt = (!transaction_file.is_empty()).then(|| transaction_file.to_string());
    let mut next_frag_id = prev.max_fragment_id.map_or(0u64, |m| u64::from(m) + 1);
    let mut next_row_id = prev.next_row_id;
    let uses_stable_row_ids = prev.uses_stable_row_ids();

    let mut delta = LsmCommitDelta {
        tx_uuid: transaction.uuid.clone(),
        version: target_version,
        timestamp_nanos,
        frag_actions: vec![],
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id: prev.max_fragment_id,
        next_row_id,
        next_max_allocated_field_id: prev.max_allocated_field_id,
        next_max_clustering_id: prev.max_clustering_id,
        transaction_file: tx_file_opt,
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    };
    match &transaction.operation {
        Operation::Update {
            removed_fragment_ids,
            updated_fragments,
            new_fragments,
            compacted_sstables,
            ..
        } => {
            if !compacted_sstables.is_empty() {
                return Err(Error::not_supported(
                    "Operation Update with MemWAL compacted_sstables is not yet supported on Manifest LSM tables",
                ));
            }
            let mut lookup_ids: Vec<u64> = updated_fragments
                .iter()
                .map(|f| f.id)
                .chain(removed_fragment_ids.iter().copied())
                .collect();
            lookup_ids.sort_unstable();
            lookup_ids.dedup();
            let resolved = lookup_fragments(&reader, prev, &lookup_ids, object_store).await?;

            let mut assigned_new = assign_new_fragment_ids(new_fragments, &mut next_frag_id)?;
            if uses_stable_row_ids {
                assign_stable_row_ids(&mut next_row_id, target_version, &mut assigned_new)?;
            }

            let (mut extra_reader_flags, mut extra_writer_flags) =
                fragment_feature_flags(&assigned_new);
            let (u_rf, u_wf) = fragment_feature_flags(updated_fragments);
            extra_reader_flags |= u_rf;
            extra_writer_flags |= u_wf;

            let mut frag_actions = Vec::with_capacity(
                removed_fragment_ids.len() + updated_fragments.len() + assigned_new.len(),
            );
            let removed_set: HashSet<u64> = removed_fragment_ids.iter().copied().collect();

            for &fid in removed_fragment_ids {
                if let Some(old_frag) = resolved.get(&fid) {
                    frag_actions.push(make_remove_frag_action(old_frag)?);
                }
            }
            for updated in updated_fragments {
                if removed_set.contains(&updated.id) {
                    continue;
                }
                if let Some(old_frag) = resolved.get(&updated.id) {
                    frag_actions.push(make_upsert_frag_action(Some(old_frag), updated)?);
                }
            }
            for frag in &assigned_new {
                frag_actions.push(make_upsert_frag_action(None, frag)?);
            }

            let max_fid = assigned_new
                .iter()
                .map(|f| f.id as u32)
                .max()
                .max(prev.max_fragment_id);

            delta.frag_actions = frag_actions;
            delta.next_max_fragment_id = max_fid;
            delta.extra_reader_flags = extra_reader_flags;
            delta.extra_writer_flags = extra_writer_flags;
        }

        Operation::Rewrite {
            groups,
            rewritten_indices,
            frag_reuse_index,
        } => {
            // Pure O(touched) rewrite: look up only old fragment IDs, remove them, and upsert new ones.
            let mut all_old_ids = Vec::new();
            let mut all_new_frags = Vec::new();
            for group in groups {
                for f in &group.old_fragments {
                    all_old_ids.push(f.id);
                }
                let mut group_new =
                    assign_new_fragment_ids(&group.new_fragments, &mut next_frag_id)?;
                if uses_stable_row_ids {
                    assign_stable_row_ids(&mut next_row_id, target_version, &mut group_new)?;
                }
                all_new_frags.extend(group_new);
            }
            let mut unique_old_ids = all_old_ids.clone();
            unique_old_ids.sort_unstable();
            unique_old_ids.dedup();
            let resolved_old =
                lookup_fragments(&reader, prev, &unique_old_ids, object_store).await?;

            let mut frag_actions = Vec::with_capacity(unique_old_ids.len() + all_new_frags.len());
            for old_id in &unique_old_ids {
                if let Some(old_frag) = resolved_old.get(old_id) {
                    frag_actions.push(make_remove_frag_action(old_frag)?);
                }
            }
            for frag in &all_new_frags {
                frag_actions.push(make_upsert_frag_action(None, frag)?);
            }

            let mut idx_actions = Vec::new();
            if !rewritten_indices.is_empty() || frag_reuse_index.is_some() {
                let contract = CoveringContract::of(prev);
                let track_minor = tracks_index_minor_versions(prev);
                let existing_indices = reader.resolve_all_indices(prev).await?;
                let existing_by_uuid: HashMap<uuid::Uuid, IndexMetadata> = existing_indices
                    .into_iter()
                    .map(|idx| (idx.uuid, idx))
                    .collect();

                for rw in rewritten_indices {
                    if let Some(old_idx) = existing_by_uuid.get(&rw.old_id) {
                        idx_actions.push(pb::LsmIdxDeltaAction {
                            index_key: index_sort_key(&old_idx.name, &old_idx.uuid),
                            index_uuid: old_idx.uuid.as_bytes().to_vec(),
                            index_name: old_idx.name.clone(),
                            action: Some(pb::lsm_idx_delta_action::Action::RemoveIndex(true)),
                        });
                        let mut updated_idx = old_idx.clone();
                        updated_idx.uuid = rw.new_id;
                        updated_idx.dataset_version = target_version;
                        if let Some(new_files) = &rw.new_index_files {
                            updated_idx.files = Some(new_files.clone());
                        }
                        updated_idx.index_details = Some(rw.new_index_details.clone().into());
                        updated_idx.index_version = rw.new_index_version as i32;
                        idx_actions.push(pb::LsmIdxDeltaAction {
                            index_key: index_sort_key(&updated_idx.name, &updated_idx.uuid),
                            index_uuid: updated_idx.uuid.as_bytes().to_vec(),
                            index_name: updated_idx.name.clone(),
                            action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(
                                encode_index_metadata(&updated_idx, contract, track_minor)?,
                            )),
                        });
                    }
                }
                if let Some(fri) = frag_reuse_index {
                    for old_fri in existing_by_uuid
                        .values()
                        .filter(|idx| idx.name == fri.name && idx.uuid != fri.uuid)
                    {
                        idx_actions.push(pb::LsmIdxDeltaAction {
                            index_key: index_sort_key(&old_fri.name, &old_fri.uuid),
                            index_uuid: old_fri.uuid.as_bytes().to_vec(),
                            index_name: old_fri.name.clone(),
                            action: Some(pb::lsm_idx_delta_action::Action::RemoveIndex(true)),
                        });
                    }
                    let mut fri_entry = fri.clone();
                    fri_entry.dataset_version = target_version;
                    idx_actions.push(pb::LsmIdxDeltaAction {
                        index_key: index_sort_key(&fri_entry.name, &fri_entry.uuid),
                        index_uuid: fri_entry.uuid.as_bytes().to_vec(),
                        index_name: fri_entry.name.clone(),
                        action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(
                            encode_index_metadata(&fri_entry, contract, track_minor)?,
                        )),
                    });
                }
            }

            let (extra_reader_flags, extra_writer_flags) = fragment_feature_flags(&all_new_frags);
            let max_fid = all_new_frags
                .iter()
                .map(|f| f.id as u32)
                .max()
                .max(prev.max_fragment_id);

            delta.frag_actions = frag_actions;
            delta.idx_actions = idx_actions;
            delta.next_max_fragment_id = max_fid;
            delta.extra_reader_flags = extra_reader_flags;
            delta.extra_writer_flags = extra_writer_flags;
        }

        Operation::CreateIndex {
            new_indices,
            removed_indices,
        } => {
            let contract = CoveringContract::of(prev);
            let track_minor = tracks_index_minor_versions(prev);
            let mut idx_actions = Vec::with_capacity(removed_indices.len() + new_indices.len());
            for rem in removed_indices {
                idx_actions.push(pb::LsmIdxDeltaAction {
                    index_key: index_sort_key(&rem.name, &rem.uuid),
                    index_uuid: rem.uuid.as_bytes().to_vec(),
                    index_name: rem.name.clone(),
                    action: Some(pb::lsm_idx_delta_action::Action::RemoveIndex(true)),
                });
            }
            for add in new_indices {
                idx_actions.push(pb::LsmIdxDeltaAction {
                    index_key: index_sort_key(&add.name, &add.uuid),
                    index_uuid: add.uuid.as_bytes().to_vec(),
                    index_name: add.name.clone(),
                    action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(
                        encode_index_metadata(add, contract, track_minor)?,
                    )),
                });
            }
            delta.idx_actions = idx_actions;
        }

        Operation::Merge {
            fragments, schema, ..
        } => {
            let mut frag_actions = Vec::with_capacity(fragments.len());
            let mut max_fid = prev.max_fragment_id;
            let mut extra_reader_flags = 0u64;
            let mut extra_writer_flags = 0u64;

            if config.two_dim.use_column_scoped_deltas {
                // Column-scoped Merge / add_columns fast path:
                // Fetch ONLY the authoritative RowSpine (0 field-group blocks read!) and emit
                // lightweight `PatchDataFiles` deltas carrying ONLY the newly added DataFiles!
                let prev_field_ids: HashSet<i32> = prev.schema.field_ids().into_iter().collect();
                let added_field_ids: HashSet<i32> = schema
                    .field_ids()
                    .into_iter()
                    .filter(|fid| !prev_field_ids.contains(fid))
                    .collect();

                let existing_spines = reader
                    .resolve_all_fragments_projected(prev, Some(&[]))
                    .await?;
                let spine_by_id: HashMap<u64, Fragment> =
                    existing_spines.into_iter().map(|f| (f.id, f)).collect();

                for frag in fragments {
                    if let Some(old_spine) = spine_by_id.get(&frag.id) {
                        let (rf, wf) = fragment_feature_flags(std::slice::from_ref(frag));
                        extra_reader_flags |= rf;
                        extra_writer_flags |= wf;

                        let spine_unchanged = old_spine.physical_rows == frag.physical_rows
                            && old_spine.deletion_file == frag.deletion_file
                            && old_spine.overlays == frag.overlays
                            && old_spine.row_id_meta == frag.row_id_meta
                            && old_spine.created_at_version_meta == frag.created_at_version_meta
                            && old_spine.last_updated_at_version_meta
                                == frag.last_updated_at_version_meta
                            && old_spine.clustering_id == frag.clustering_id
                            && old_spine.metadata == frag.metadata;

                        if spine_unchanged && !added_field_ids.is_empty() {
                            let added_files: Vec<lance_table::format::DataFile> = frag
                                .files
                                .iter()
                                .filter(|df| {
                                    df.fields.iter().any(|fid| added_field_ids.contains(fid))
                                })
                                .cloned()
                                .collect();
                            if !added_files.is_empty() {
                                frag_actions.push(make_patch_data_files_action(
                                    old_spine,
                                    &added_files,
                                    &[],
                                    &[],
                                )?);
                            }
                        } else if let Some(full_old) =
                            reader.lookup_fragment(prev, frag.id).await?
                        {
                            frag_actions.push(make_upsert_frag_action(Some(&full_old), frag)?);
                        }
                    } else {
                        let mut new_frag = frag.clone();
                        if new_frag.id == 0 {
                            new_frag.id = next_frag_id;
                            next_frag_id += 1;
                        }
                        if uses_stable_row_ids {
                            assign_stable_row_ids(
                                &mut next_row_id,
                                target_version,
                                std::slice::from_mut(&mut new_frag),
                            )?;
                        }
                        max_fid = max_fid.max(Some(new_frag.id as u32));
                        let (rf, wf) = fragment_feature_flags(std::slice::from_ref(&new_frag));
                        extra_reader_flags |= rf;
                        extra_writer_flags |= wf;
                        frag_actions.push(make_upsert_frag_action(None, &new_frag)?);
                    }
                }
            } else {
                let existing = reader.resolve_all_fragments(prev).await?;
                let existing_by_id: HashMap<u64, Fragment> =
                    existing.into_iter().map(|f| (f.id, f)).collect();

                for frag in fragments {
                    if let Some(old_frag) = existing_by_id.get(&frag.id) {
                        let (rf, wf) = fragment_feature_flags(std::slice::from_ref(frag));
                        extra_reader_flags |= rf;
                        extra_writer_flags |= wf;
                        frag_actions.push(make_upsert_frag_action(Some(old_frag), frag)?);
                    } else {
                        let mut new_frag = frag.clone();
                        if new_frag.id == 0 {
                            new_frag.id = next_frag_id;
                            next_frag_id += 1;
                        }
                        if uses_stable_row_ids {
                            assign_stable_row_ids(
                                &mut next_row_id,
                                target_version,
                                std::slice::from_mut(&mut new_frag),
                            )?;
                        }
                        max_fid = max_fid.max(Some(new_frag.id as u32));
                        let (rf, wf) = fragment_feature_flags(std::slice::from_ref(&new_frag));
                        extra_reader_flags |= rf;
                        extra_writer_flags |= wf;
                        frag_actions.push(make_upsert_frag_action(None, &new_frag)?);
                    }
                }
            }

            delta.frag_actions = frag_actions;
            delta.updated_schema = Some(schema.clone());
            delta.next_max_fragment_id = max_fid;
            delta.extra_reader_flags = extra_reader_flags;
            delta.extra_writer_flags = extra_writer_flags;
        }

        Operation::Project { schema, .. } => {
            delta.updated_schema = Some(schema.clone());
        }

        Operation::UpdateConfig {
            schema_metadata_updates,
            field_metadata_updates,
            ..
        } => {
            let mut updated_schema = None;
            if schema_metadata_updates.is_some() || !field_metadata_updates.is_empty() {
                let mut schema = prev.schema.clone();
                if let Some(updates) = schema_metadata_updates {
                    apply_update_map(&mut schema.metadata, updates);
                }
                for (field_id, updates) in field_metadata_updates {
                    if let Some(field) = schema.mut_field_by_id(*field_id) {
                        apply_update_map(&mut field.metadata, updates);
                    }
                }
                updated_schema = Some(schema);
            }
            delta.updated_schema = updated_schema;
        }

        Operation::ReserveFragments { num_fragments } => {
            let reserved_max = next_frag_id
                .saturating_add(u64::from(*num_fragments))
                .saturating_sub(1);
            let max_fid = u32::try_from(reserved_max)
                .map(Some)
                .map_err(|_| Error::invalid_input("Reserved fragment id exceeds u32::MAX"))?;
            delta.next_max_fragment_id = prev.max_fragment_id.max(max_fid);
        }

        Operation::Overwrite {
            fragments,
            schema,
            config_upsert_values,
            initial_bases,
        } => {
            let mut new_frags = Vec::with_capacity(fragments.len());
            for frag in fragments {
                if frag.deletion_file.is_some() {
                    return Err(Error::invalid_input(
                        "Overwrite fragments cannot carry deletion files",
                    ));
                }
                let mut f = frag.clone();
                f.id = next_frag_id;
                next_frag_id += 1;
                new_frags.push(f);
            }
            if uses_stable_row_ids {
                assign_stable_row_ids(&mut next_row_id, target_version, &mut new_frags)?;
            }
            let mut manifest = build_lsm_overwrite_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                Some(prev),
                schema.clone(),
                &new_frags,
                transaction.uuid.clone(),
                timestamp_nanos,
                &config,
            )
            .await?;
            manifest.version = target_version;
            manifest.next_row_id = manifest.next_row_id.max(next_row_id);
            manifest.transaction_file = delta.transaction_file;
            if let Some(upserts) = config_upsert_values {
                for (k, v) in upserts {
                    manifest.config.insert(k.clone(), v.clone());
                }
            }
            if let Some(bases) = initial_bases {
                for base in bases {
                    manifest.base_paths.insert(base.id, base.clone());
                }
            }
            return Ok((manifest, Vec::new()));
        }

        Operation::Restore { version } => {
            let target_loc = commit_handler
                .resolve_version_location(
                    &dataset.state.base,
                    *version,
                    object_store.inner.as_ref(),
                )
                .await?;
            let mut target_manifest =
                read_manifest(object_store, &target_loc.path, target_loc.size).await?;
            if target_manifest
                .manifest_lsm
                .as_ref()
                .is_some_and(|lsm| lsm.schema_ref.is_some())
            {
                target_manifest.schema = reader.load_schema(&target_manifest).await?;
            }
            let target_indices = if target_manifest.is_lsm() {
                reader.resolve_all_indices(&target_manifest).await?
            } else {
                read_manifest_indexes(object_store, &target_loc, &target_manifest).await?
            };
            let manifest = build_lsm_restore_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                &target_manifest,
                &target_indices,
                build_config,
                transaction.uuid.clone(),
                transaction_file,
                &config,
            )
            .await?;
            return Ok((manifest, target_indices));
        }

        other => {
            return Err(Error::not_supported(format!(
                "Operation '{}' is not yet supported on Manifest LSM tables",
                other.name()
            )));
        }
    }
    delta.next_row_id = next_row_id;
    let mut manifest = build_lsm_commit_manifest(
        object_store,
        &dataset.state.base,
        &reader,
        prev,
        delta,
        &config,
    )
    .await?;
    if let Operation::UpdateConfig {
        config_updates,
        table_metadata_updates,
        ..
    } = &transaction.operation
    {
        if let Some(updates) = config_updates {
            apply_update_map(&mut manifest.config, updates);
        }
        if let Some(updates) = table_metadata_updates {
            apply_update_map(&mut manifest.table_metadata, updates);
        }
    }
    Ok((manifest, Vec::new()))
}

pub(super) async fn lookup_fragments(
    reader: &lance_table::io::manifest_lsm::LsmManifestReader,
    manifest: &Manifest,
    frag_ids: &[u64],
    _object_store: &ObjectStore,
) -> Result<HashMap<u64, Fragment>> {
    let entries = reader.lookup_fragments(manifest, frag_ids).await?;
    let mut map = HashMap::with_capacity(entries.len());
    for (fid, found) in entries {
        if let Some(frag) = found {
            if frag.id != fid {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Expected fragment {fid}, resolved {}", frag.id),
                ));
            }
            map.insert(fid, frag);
        }
    }
    Ok(map)
}

fn assign_new_fragment_ids(
    fragments: &[Fragment],
    next_frag_id: &mut u64,
) -> Result<Vec<Fragment>> {
    let mut out = Vec::with_capacity(fragments.len());
    for frag in fragments {
        let mut f = frag.clone();
        if f.id == 0 {
            if *next_frag_id > u64::from(u32::MAX) {
                return Err(Error::invalid_input("Fragment ID overflowed u32::MAX"));
            }
            f.id = *next_frag_id;
            *next_frag_id += 1;
        }
        out.push(f);
    }
    Ok(out)
}

fn assign_stable_row_ids(
    next_row_id: &mut u64,
    new_version: u64,
    fragments: &mut [Fragment],
) -> Result<()> {
    for fragment in fragments {
        let physical_rows = fragment
            .physical_rows
            .ok_or_else(|| Error::internal("Fragment does not have physical_rows"))?
            as u64;
        if let Some(RowIdMeta::Inline(data)) = &fragment.row_id_meta {
            let existing = read_row_ids(data)?;
            if existing.len() as u64 == physical_rows {
                continue;
            }
        } else if matches!(fragment.row_id_meta, Some(RowIdMeta::Column)) {
            continue;
        }
        let end = next_row_id
            .checked_add(physical_rows)
            .ok_or_else(|| Error::internal("Row ID counter overflowed u64::MAX"))?;
        let seq = RowIdSequence::from(*next_row_id..end);
        *next_row_id = end;
        fragment.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&seq).into()));
        let version_meta = build_version_meta(fragment, new_version);
        fragment.created_at_version_meta = version_meta.clone();
        fragment.last_updated_at_version_meta = version_meta;
    }
    Ok(())
}

fn fragment_feature_flags(fragments: &[Fragment]) -> (u64, u64) {
    let mut r = 0u64;
    let mut w = 0u64;
    for frag in fragments {
        if let Some(df) = &frag.deletion_file {
            r |= FLAG_DELETION_FILES;
            w |= FLAG_DELETION_FILES;
            if df.is_inline() {
                r |= FLAG_INLINE_DELETIONS;
                w |= FLAG_INLINE_DELETIONS;
            }
            if df.path.is_some() {
                r |= FLAG_DELETION_FILE_PATHS;
                w |= FLAG_DELETION_FILE_PATHS;
            }
        }
        if !frag.overlays.is_empty() {
            r |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
            w |= FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        }
        if matches!(frag.row_id_meta, Some(RowIdMeta::Column)) {
            r |= FLAG_SPILLED_ROW_LINEAGE;
            w |= FLAG_SPILLED_ROW_LINEAGE;
        }
    }
    (r, w)
}

fn apply_update_map(target: &mut HashMap<String, String>, update_map: &UpdateMap) {
    if update_map.replace {
        target.clear();
        for entry in &update_map.update_entries {
            if let Some(value) = &entry.value {
                target.insert(entry.key.clone(), value.clone());
            }
        }
    } else {
        for entry in &update_map.update_entries {
            if let Some(value) = &entry.value {
                target.insert(entry.key.clone(), value.clone());
            } else {
                target.remove(&entry.key);
            }
        }
    }
}
