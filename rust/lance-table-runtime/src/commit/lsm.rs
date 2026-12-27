// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM encoding for table commits. The checked path below consumes
//! only finalized fragment and index changes from the ordinary transaction builder.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use lance_core::utils::parse::str_is_truthy;
use lance_core::{Error, Result};
use lance_io::storage::Storage;
use lance_table::feature_flags::{
    CoveringContract, FLAG_MANIFEST_LSM, tracks_index_minor_versions,
};
use lance_table::format::{
    Fragment, IndexMetadata, Manifest, ManifestBuildConfig, is_detached_version, pb,
};
use lance_table::io::commit::CommitHandler;
use lance_table::io::manifest::{read_manifest, read_manifest_indexes};
use lance_table::io::manifest_lsm::{
    LsmCommitDelta, LsmConfig, build_lsm_commit_manifest, build_lsm_overwrite_manifest_at_version,
    build_lsm_restore_manifest_at_version, make_remove_idx_action, make_upsert_idx_action,
};
use lance_table::system_index::mem_wal::{
    MEM_WAL_INDEX_NAME, check_mem_wal_dir_id, update_mem_wal_index_compacted_sstables,
};
use lance_table::transaction::{
    FragReuseUpdate, Operation, RANGE_SEGMENTS_CONFIG_KEY, ReadVersionState, Transaction,
};

use crate::Table;

/// Detach the live inventory for schema validation, action apply and replay.
/// The physical parent stays intact for delta encoding and publication.
pub(super) async fn hydrate_logical_manifest(table: &Table) -> Result<Arc<Manifest>> {
    if !table.manifest.is_lsm() {
        return Ok(Arc::clone(&table.manifest));
    }
    let fragments = table.view().resolve_fragments().await?;
    Ok(Arc::new(logical_manifest(&table.manifest, fragments)))
}

fn logical_manifest(parent: &Manifest, fragments: Arc<Vec<Fragment>>) -> Manifest {
    let mut manifest = parent.clone();
    manifest.fragments = fragments;
    manifest.manifest_lsm = None;
    manifest.reader_feature_flags &= !FLAG_MANIFEST_LSM;
    manifest.writer_feature_flags &= !FLAG_MANIFEST_LSM;
    manifest
}

fn diff_index_actions(
    original: &[IndexMetadata],
    final_indices: &[IndexMetadata],
    contract: CoveringContract,
    track_minor: bool,
) -> Result<Vec<pb::IndexDeltaAction>> {
    let mut prior = original
        .iter()
        .map(|idx| ((idx.name.as_str(), idx.uuid), idx))
        .collect::<HashMap<_, _>>();
    let mut actions = Vec::new();
    for index in final_indices {
        if prior.remove(&(index.name.as_str(), index.uuid)) == Some(index) {
            continue;
        }
        actions.push(make_upsert_idx_action(index, contract, track_minor)?);
    }
    for index in prior.into_values() {
        actions.push(make_remove_idx_action(&index.name, &index.uuid)?);
    }
    actions.sort_unstable_by(|a, b| a.index_key.cmp(&b.index_key));
    Ok(actions)
}

/// Finalize the index domain after runtime coverage migration, then
/// encode the checked fragment changes against this attempt's parent.
///
/// Pass `indices: None` when the operation (such as a plain auto-ID `Append`)
/// neither inspects nor modifies index metadata so no superblock or index SST
/// read is issued.
pub(super) async fn encode_changes(
    table: &Table,
    delta: LsmCommitDelta,
    indices: Option<&[IndexMetadata]>,
    tag: Option<String>,
) -> Result<Manifest> {
    encode_changes_with_version_mode(table, delta, indices, tag, false).await
}

pub(super) async fn encode_changes_detached(
    table: &Table,
    delta: LsmCommitDelta,
    indices: Option<&[IndexMetadata]>,
    tag: Option<String>,
) -> Result<Manifest> {
    encode_changes_with_version_mode(table, delta, indices, tag, true).await
}

async fn encode_changes_with_version_mode(
    table: &Table,
    mut delta: LsmCommitDelta,
    indices: Option<&[IndexMetadata]>,
    tag: Option<String>,
    allow_detached_version: bool,
) -> Result<Manifest> {
    let valid_version = if allow_detached_version {
        is_detached_version(delta.version) && delta.version > table.manifest.version
    } else {
        table.manifest.version.checked_add(1) == Some(delta.version)
    };
    if !valid_version {
        return Err(Error::internal(format!(
            "Delta version {} cannot land on parent {}",
            delta.version, table.manifest.version
        )));
    }
    if let Some(indices) = indices {
        // Compare the stored list with the final list after coverage withdrawal.
        // Unchanged segments need no index action.
        let original = table.load_index_metadata().await?;
        let contract = CoveringContract::of(&table.manifest);
        let track_minor = tracks_index_minor_versions(&table.manifest);
        delta.idx_actions = diff_index_actions(&original, indices, contract, track_minor)?;
    }

    let config = LsmConfig::default();
    let mut result = build_lsm_commit_manifest(
        &table.state.storage,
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

fn ensure_lsm_parent<'a>(dataset: &'a Table, caller: &str) -> Result<&'a Manifest> {
    let prev = dataset.manifest.as_ref();
    if prev.manifest_lsm.is_none() {
        return Err(Error::internal(format!(
            "{caller} called on non-LSM manifest"
        )));
    }
    Ok(prev)
}

fn base_lsm_delta(
    prev: &Manifest,
    target_version: u64,
    transaction_file: &str,
    timestamp_nanos: u128,
) -> LsmCommitDelta {
    LsmCommitDelta {
        version: target_version,
        timestamp_nanos,
        frag_actions: vec![],
        frag_count_delta: 0,
        total_rows_delta: 0,
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id: prev.max_fragment_id,
        next_row_id: prev.next_row_id,
        next_max_allocated_field_id: prev.max_allocated_field_id,
        next_max_clustering_id: prev.max_clustering_id,
        transaction_file: (!transaction_file.is_empty()).then(|| transaction_file.to_string()),
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    }
}

/// Commit a `CreateIndex` / `DropIndex` operation on an LSM parent using narrow
/// name-based validation and a deterministic, deduplicated `idx_actions` delta.
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_lsm_create_index(
    dataset: &Table,
    object_store: &Storage,
    transaction: &Transaction,
    new_indices: &[IndexMetadata],
    removed_indices: &[IndexMetadata],
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    frag_reuse: FragReuseUpdate,
    read_version_state: Option<ReadVersionState<'_>>,
    timestamp_nanos: u128,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "commit_lsm_create_index")?;
    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();

    let mut touched_names = BTreeSet::new();
    for idx in removed_indices.iter().chain(new_indices.iter()) {
        touched_names.insert(idx.name.as_str());
    }
    touched_names.insert(MEM_WAL_INDEX_NAME);
    let mut touched_existing = Vec::new();
    for name in touched_names {
        touched_existing.extend(reader.lookup_indices_by_name(prev, name).await?);
    }
    let (extra_reader_flags, extra_writer_flags) = transaction.validate_lsm_create_index(
        prev,
        &touched_existing,
        frag_reuse,
        build_config.migration_next_row_id(),
    )?;

    let original_indices = dataset.load_index_metadata().await?;
    let mut indices = original_indices.as_ref().clone();
    let removed_uuids: HashSet<_> = removed_indices.iter().map(|i| i.uuid).collect();
    let new_uuids: HashSet<_> = new_indices.iter().map(|i| i.uuid).collect();
    indices.retain(|i| !removed_uuids.contains(&i.uuid) && !new_uuids.contains(&i.uuid));
    indices.extend(new_indices.iter().cloned());

    if original_indices
        .iter()
        .chain(indices.iter())
        .any(|i| i.name == MEM_WAL_INDEX_NAME)
    {
        let segments_before = Transaction::logical_index_segments(&original_indices);
        Transaction::apply_lsm_mem_wal_index_coverage(
            &reader,
            &mut indices,
            &segments_before,
            read_version_state,
            target_version,
        )
        .await?;
    }

    let mut delta = base_lsm_delta(prev, target_version, transaction_file, timestamp_nanos);
    delta.extra_reader_flags |= extra_reader_flags;
    delta.extra_writer_flags |= extra_writer_flags;

    let contract = CoveringContract::of(prev);
    let track_minor = tracks_index_minor_versions(prev);
    delta.idx_actions = diff_index_actions(&original_indices, &indices, contract, track_minor)?;

    let mut manifest = build_lsm_commit_manifest(
        object_store,
        &dataset.state.base,
        &reader,
        prev,
        delta,
        &config,
    )
    .await?;
    manifest.tag = transaction.tag.clone();
    manifest.writer_version = Some(Default::default());
    Ok((manifest, indices))
}

/// Commit an `UpdateMemWalState` operation on an LSM parent without hydrating
/// fragments: updates only the `__lance_mem_wal` index entry and derives
/// MemWAL index coverage against the read version's live fragment bitmap.
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_lsm_update_mem_wal_state(
    dataset: &Table,
    object_store: &Storage,
    transaction: &Transaction,
    target_version: u64,
    transaction_file: &str,
    read_version_state: Option<ReadVersionState<'_>>,
    timestamp_nanos: u128,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "commit_lsm_update_mem_wal_state")?;
    let Operation::UpdateMemWalState {
        compacted_sstables,
        dir_id,
    } = &transaction.operation
    else {
        return Err(Error::internal(
            "commit_lsm_update_mem_wal_state called for non-UpdateMemWalState operation",
        ));
    };

    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();
    let original_indices = dataset.load_index_metadata().await?;
    check_mem_wal_dir_id(&original_indices, dir_id)?;

    let segments_before = Transaction::logical_index_segments(&original_indices);
    let mut final_indices = original_indices.as_ref().clone();
    update_mem_wal_index_compacted_sstables(
        &mut final_indices,
        target_version,
        compacted_sstables.clone(),
    )?;
    Transaction::apply_lsm_mem_wal_index_coverage(
        &reader,
        &mut final_indices,
        &segments_before,
        read_version_state,
        target_version,
    )
    .await?;

    let mut delta = base_lsm_delta(prev, target_version, transaction_file, timestamp_nanos);
    let contract = CoveringContract::of(prev);
    let track_minor = tracks_index_minor_versions(prev);
    delta.idx_actions =
        diff_index_actions(&original_indices, &final_indices, contract, track_minor)?;

    let mut manifest = build_lsm_commit_manifest(
        object_store,
        &dataset.state.base,
        &reader,
        prev,
        delta,
        &config,
    )
    .await?;
    manifest.tag = transaction.tag.clone();
    manifest.writer_version = Some(Default::default());
    Ok((manifest, final_indices))
}

/// Whether an `UpdateConfig` commit requires the full logical fragment/index
/// inventory (enabling `range_segments`, removing clustering definitions, or
/// allocating clustering definitions before non-reusable field IDs are active).
pub(super) fn update_config_requires_full_inventory(
    prev: &Manifest,
    config_updates: Option<&lance_table::transaction::UpdateMap>,
    build_config: &ManifestBuildConfig,
) -> bool {
    let enables_range_segments = config_updates
        .and_then(|updates| {
            updates
                .update_entries
                .iter()
                .rev()
                .find(|entry| entry.key == RANGE_SEGMENTS_CONFIG_KEY)
        })
        .and_then(|entry| entry.value.as_deref())
        .is_some_and(str_is_truthy)
        && !prev
            .config
            .get(RANGE_SEGMENTS_CONFIG_KEY)
            .is_some_and(|value| str_is_truthy(value));
    if enables_range_segments {
        return true;
    }
    if let Some(desired) = build_config.clustering_definitions() {
        let has_removed = prev
            .clustering
            .iter()
            .any(|existing| desired.iter().all(|next| next.id != existing.id));
        if has_removed {
            return true;
        }
        let allocates_new = desired.iter().any(|next| {
            prev.clustering
                .iter()
                .all(|existing| existing.id != next.id)
        });
        if allocates_new && !prev.uses_non_reusable_field_ids() {
            return true;
        }
    }
    false
}

/// Commit an `UpdateConfig` operation on an LSM parent by validating against a
/// detached empty-fragments shell via `lance-table` (zero fragment hydration).
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_lsm_update_config(
    dataset: &Table,
    object_store: &Storage,
    transaction: &Transaction,
    config_updates: Option<&lance_table::transaction::UpdateMap>,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    read_version_state: Option<ReadVersionState<'_>>,
    timestamp_nanos: u128,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "commit_lsm_update_config")?;
    debug_assert!(!update_config_requires_full_inventory(
        prev,
        config_updates,
        build_config,
    ));
    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();

    // Validate and apply all UpdateConfig rules through the authoritative
    // lance-table builder on a detached empty-fragments shell (zero I/O).
    let logical_parent = logical_manifest(prev, Arc::default());
    let logical_read_manifest = if build_config.clustering_definitions().is_some()
        && let Some(state) = read_version_state
        && state.manifest.version != prev.version
    {
        Some(logical_manifest(state.manifest, Arc::default()))
    } else {
        None
    };
    let logical_read_state = if build_config.clustering_definitions().is_some() {
        read_version_state.map(|state| ReadVersionState {
            manifest: logical_read_manifest.as_ref().unwrap_or(&logical_parent),
            indices: state.indices,
        })
    } else {
        None
    };

    let prepared = transaction.prepare_indices(
        Some(&logical_parent),
        Vec::new(),
        build_config,
        None,
        FragReuseUpdate::None,
    )?;
    let (checked, _) = transaction
        .build_manifest_prepared_or_apply_error(
            Some(&logical_parent),
            prepared,
            transaction_file,
            build_config,
            logical_read_state,
        )?
        .map_err(Error::from)?;

    let mut delta = base_lsm_delta(prev, target_version, transaction_file, timestamp_nanos);
    let schema_changed =
        checked.schema != prev.schema || checked.schema.metadata != prev.schema.metadata;
    delta.updated_schema = schema_changed.then(|| checked.schema.clone());
    delta.extra_reader_flags = checked.reader_feature_flags & !FLAG_MANIFEST_LSM;
    delta.extra_writer_flags = checked.writer_feature_flags & !FLAG_MANIFEST_LSM;
    delta.next_max_clustering_id = checked.max_clustering_id;
    delta.next_max_allocated_field_id = checked.max_allocated_field_id;

    let mut manifest = build_lsm_commit_manifest(
        object_store,
        &dataset.state.base,
        &reader,
        prev,
        delta,
        &config,
    )
    .await?;
    manifest.config = checked.config;
    manifest.table_metadata = checked.table_metadata;
    manifest.clustering = checked.clustering;
    manifest.tag = transaction.tag.clone();
    manifest.writer_version = Some(Default::default());

    let indices = dataset.load_index_metadata().await?.as_ref().clone();
    Ok((manifest, indices))
}

/// Commit an `UpdateBases` operation on an LSM parent by validating against a
/// detached empty-fragments shell via `lance-table` (zero fragment hydration).
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_lsm_update_bases(
    dataset: &Table,
    object_store: &Storage,
    transaction: &Transaction,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    timestamp_nanos: u128,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "commit_lsm_update_bases")?;
    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();

    let logical_parent = logical_manifest(prev, Arc::default());
    let prepared = transaction.prepare_indices(
        Some(&logical_parent),
        Vec::new(),
        build_config,
        None,
        FragReuseUpdate::None,
    )?;
    let (checked, _) = transaction
        .build_manifest_prepared_or_apply_error(
            Some(&logical_parent),
            prepared,
            transaction_file,
            build_config,
            None,
        )?
        .map_err(Error::from)?;

    let mut delta = base_lsm_delta(prev, target_version, transaction_file, timestamp_nanos);
    delta.extra_reader_flags = checked.reader_feature_flags & !FLAG_MANIFEST_LSM;
    delta.extra_writer_flags = checked.writer_feature_flags & !FLAG_MANIFEST_LSM;

    let mut manifest = build_lsm_commit_manifest(
        object_store,
        &dataset.state.base,
        &reader,
        prev,
        delta,
        &config,
    )
    .await?;
    manifest.base_paths = checked.base_paths;
    manifest.tag = transaction.tag.clone();
    manifest.writer_version = Some(Default::default());

    let indices = dataset.load_index_metadata().await?.as_ref().clone();
    Ok((manifest, indices))
}

/// Commit an `Overwrite` operation on an LSM parent via shared `lance-table`
/// fragment preparation and manifest validation rules.
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_lsm_overwrite(
    dataset: &Table,
    object_store: &Storage,
    transaction: &Transaction,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    timestamp_nanos: u128,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "commit_lsm_overwrite")?;
    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();
    let uses_stable_row_ids = prev.uses_stable_row_ids();

    let (new_frags, schema, overwrite_next_row_id) =
        transaction.prepare_lsm_overwrite_fragments(prev, target_version, uses_stable_row_ids)?;
    let mut manifest = build_lsm_overwrite_manifest_at_version(
        object_store,
        &dataset.state.base,
        &reader,
        Some(prev),
        schema,
        &new_frags,
        target_version,
        timestamp_nanos,
        &config,
    )
    .await?;
    manifest.version = target_version;
    manifest.next_row_id = manifest.next_row_id.max(overwrite_next_row_id);
    manifest.transaction_file =
        (!transaction_file.is_empty()).then(|| transaction_file.to_string());
    transaction.apply_and_validate_lsm_overwrite_manifest(
        &mut manifest,
        prev,
        build_config,
        &new_frags,
        uses_stable_row_ids,
    )?;
    Ok((manifest, Vec::new()))
}

/// Commit a `Restore` operation on an LSM parent via shared
/// `Transaction::validate_restore_target` and Flat-target pre-checks.
#[allow(clippy::too_many_arguments)]
pub(super) async fn commit_lsm_restore(
    dataset: &Table,
    object_store: &Storage,
    commit_handler: &dyn CommitHandler,
    _transaction: &Transaction,
    version: u64,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
) -> Result<(Manifest, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "commit_lsm_restore")?;
    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();

    let target_loc = commit_handler
        .resolve_version_location(&dataset.state.base, version, object_store)
        .await?;
    let mut target_manifest =
        read_manifest(object_store, &target_loc.path, target_loc.size).await?;
    // On Flat-target restores, run storage-version and duplicate-fragment-ID
    // checks before delegating to `build_lsm_restore_manifest` because
    // `commit/transaction.rs` runs post-build checks on an empty LSM shell.
    if !target_manifest.is_lsm() {
        lance_table::format::storage_contract::check_manifest_storage_version_for_commit(
            &mut target_manifest,
        )?;
        if target_manifest.fragments.is_sorted_by_key(|f| f.id) {
            lance_table::transaction::check_fragment_ids(&target_manifest)?;
        } else {
            let mut sorted = target_manifest.clone();
            let mut frags = (*sorted.fragments).clone();
            frags.sort_by_key(|f| f.id);
            sorted.fragments = Arc::new(frags);
            lance_table::transaction::check_fragment_ids(&sorted)?;
        }
    }
    let target_indices = if target_manifest.is_lsm() {
        reader.resolve_all_indices(&target_manifest).await?
    } else {
        read_manifest_indexes(object_store, &target_loc, &target_manifest).await?
    };
    let current_indices = dataset.load_index_metadata().await?;
    Transaction::validate_restore_target(
        &target_manifest,
        &target_indices,
        prev,
        current_indices.as_ref(),
        build_config,
    )?;
    let manifest = build_lsm_restore_manifest_at_version(
        object_store,
        &dataset.state.base,
        &reader,
        prev,
        &target_manifest,
        &target_indices,
        target_version,
        build_config,
        transaction_file,
        &config,
    )
    .await?;
    Ok((manifest, target_indices))
}

pub(super) async fn lookup_fragments(
    reader: &lance_table::io::manifest_lsm::LsmManifestReader,
    manifest: &Manifest,
    frag_ids: &[u64],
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
