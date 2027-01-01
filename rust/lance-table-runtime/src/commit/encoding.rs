// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM encoding for table commits. The checked path below consumes
//! only finalized fragment and index changes from the ordinary transaction builder.

use std::collections::HashMap;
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
use lance_table::io::manifest_lsm::sst::PreparedFragDeltaPack;
use lance_table::io::manifest_lsm::writer::prepare_lsm_commit_manifest;
use lance_table::io::manifest_lsm::{
    LsmCommitDelta, LsmConfig, make_remove_idx_action, make_upsert_idx_action,
};
use lance_table::system_index::mem_wal::MEM_WAL_INDEX_NAME;
use lance_table::transaction::{
    FragReuseUpdate, RANGE_SEGMENTS_CONFIG_KEY, ReadVersionState, Transaction,
    validate_non_reusable_field_id_transition,
};

use crate::Table;

/// Detach the live inventory for schema validation, action apply and replay.
/// The physical parent stays intact for delta encoding and publication.
pub(super) async fn hydrate_logical_manifest(table: &Table) -> Result<Arc<Manifest>> {
    if !table.manifest.is_lsm() {
        return Ok(Arc::clone(&table.manifest));
    }
    let fragments = table.view().load_all_fragments().await?;
    Ok(Arc::new(logical_manifest(&table.manifest, fragments)))
}

pub(super) fn logical_manifest(parent: &Manifest, fragments: Arc<Vec<Fragment>>) -> Manifest {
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
    storage: &Storage,
    mut delta: LsmCommitDelta,
    indices: Option<&[IndexMetadata]>,
    tag: Option<String>,
    target_version: u64,
) -> Result<(Manifest, Option<PreparedFragDeltaPack>)> {
    let valid_version = if is_detached_version(target_version) {
        is_detached_version(delta.version) && delta.version > table.manifest.version
    } else {
        table.manifest.version.checked_add(1) == Some(delta.version)
    };
    if !valid_version || target_version != delta.version {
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
    let (mut result, pack) = prepare_lsm_commit_manifest(
        storage,
        &table.state.base,
        &table.lsm_reader(),
        &table.manifest,
        delta,
        &config,
    )
    .await?;
    result.tag = tag;
    result.writer_version = Some(Default::default());
    Ok((result, pack))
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
        data_files_delta: 0,
        data_file_bytes_delta: 0,
        deletion_files_delta: 0,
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

/// Apply index or MemWAL changes to the same snapshot used for coverage and delta encoding.
#[allow(clippy::too_many_arguments)]
pub(super) async fn prepare_index_changes(
    dataset: &Table,
    transaction: &Transaction,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    frag_reuse: FragReuseUpdate,
    read_version_state: Option<ReadVersionState<'_>>,
    timestamp_nanos: u128,
) -> Result<(LsmCommitDelta, Vec<IndexMetadata>)> {
    let prev = ensure_lsm_parent(dataset, "prepare_index_changes")?;
    let reader = dataset.lsm_reader();

    let original_indices = dataset.load_index_metadata().await?;
    let (mut indices, extra_reader_flags, extra_writer_flags) = transaction
        .prepare_lsm_index_changes(
            prev,
            &original_indices,
            frag_reuse,
            build_config,
            target_version,
        )?;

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

    Ok((delta, indices))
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

/// Check config and base-path edits using the shared rules. The plan has
/// already excluded changes that affect existing fragments.
pub(super) fn prepare_header(
    dataset: &Table,
    transaction: &Transaction,
    target_version: u64,
    transaction_file: &str,
    build_config: &ManifestBuildConfig,
    read_version_state: Option<ReadVersionState<'_>>,
    timestamp_nanos: u128,
) -> Result<(LsmCommitDelta, Manifest)> {
    let prev = &dataset.manifest;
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

    validate_non_reusable_field_id_transition(prev, &checked, &transaction.operation)?;
    let mut delta = base_lsm_delta(prev, target_version, transaction_file, timestamp_nanos);
    let schema_changed =
        checked.schema != prev.schema || checked.schema.metadata != prev.schema.metadata;
    delta.updated_schema = schema_changed.then(|| checked.schema.clone());
    delta.extra_reader_flags = checked.reader_feature_flags & !FLAG_MANIFEST_LSM;
    delta.extra_writer_flags = checked.writer_feature_flags & !FLAG_MANIFEST_LSM;
    delta.next_max_clustering_id = checked.max_clustering_id;
    delta.next_max_allocated_field_id = checked.max_allocated_field_id;

    Ok((delta, checked))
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

#[cfg(test)]
mod tests {
    use std::num::NonZero;

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use lance_table::io::manifest_lsm::cutover_flat_to_lsm;
    use roaring::RoaringBitmap;
    use uuid::Uuid;

    use super::*;

    fn sample_index(name: &str, byte: u8, frags: &[u32]) -> IndexMetadata {
        IndexMetadata {
            uuid: Uuid::from_bytes([byte; 16]),
            name: name.to_string(),
            fields: vec![0],
            dataset_version: 1,
            fragment_bitmap: Some(RoaringBitmap::from_iter(frags.iter().copied())),
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            covering_fields: vec![],
            clustering_id: None,
            metadata: std::collections::HashMap::new(),
            local_fragment_aliases: std::collections::BTreeMap::new(),
            minor_version: 0,
        }
    }

    async fn build_external_lsm_table(uri: &str, indices: &[IndexMetadata]) -> (Table, Manifest) {
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int32,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![0, 1, 2, 3]))])
                .unwrap();
        let flat_table = crate::InsertBuilder::new(uri)
            .with_params(&crate::WriteParams {
                max_rows_per_file: 2,
                ..Default::default()
            })
            .execute(vec![batch])
            .await
            .unwrap();
        let mut flat = (*flat_table.manifest).clone();
        for frag in Arc::make_mut(&mut flat.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = flat_table.state.base.child("data").child(df.path.as_str());
                    let sz = flat_table.state.storage.size(&path).await.unwrap();
                    df.file_size_bytes = NonZero::new(sz).into();
                }
            }
        }
        let cfg = LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries: 1,
            sst_leaves: 1,
            ..Default::default()
        };
        let lsm = cutover_flat_to_lsm(
            &flat_table.state.storage,
            &flat_table.state.base,
            &flat,
            indices,
            flat.version + 1,
            1_000,
            &cfg,
        )
        .await
        .unwrap();
        let mut cold = crate::TableBuilder::from_uri(uri)
            .with_session(Arc::new(crate::TableSession::default()))
            .load()
            .await
            .unwrap();
        cold.manifest = Arc::new(lsm.clone());
        (cold, lsm)
    }

    #[tokio::test]
    async fn hydrate_logical_manifest_and_diff_index_actions_strip_lsm_and_sort_deltas() {
        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let (cold, _) = build_external_lsm_table(dir.as_str(), &[]).await;
        assert!(cold.is_manifest_lsm());

        let hydrated = hydrate_logical_manifest(&cold).await.unwrap();
        assert!(!hydrated.is_lsm());
        assert!(hydrated.manifest_lsm.is_none());
        assert_eq!(hydrated.reader_feature_flags & FLAG_MANIFEST_LSM, 0);
        assert_eq!(hydrated.writer_feature_flags & FLAG_MANIFEST_LSM, 0);
        assert_eq!(hydrated.fragments.len(), 2);

        let keep = sample_index("a_keep", 1, &[0]);
        let remove = sample_index("b_remove", 2, &[0]);
        let update_old = sample_index("c_update", 3, &[0]);
        let update_new = sample_index("c_update", 3, &[0, 1]);
        let added = sample_index("d_added", 4, &[1]);

        let actions = diff_index_actions(
            &[keep.clone(), remove, update_old],
            &[added, update_new, keep],
            CoveringContract::Suffix,
            false,
        )
        .unwrap();
        assert_eq!(actions.len(), 3);
        assert!(actions.windows(2).all(|w| w[0].index_key < w[1].index_key));
        assert!(matches!(
            actions[0].action,
            Some(pb::index_delta_action::Action::RemoveIndex(_))
        ));
        assert!(matches!(
            actions[1].action,
            Some(pb::index_delta_action::Action::UpsertIndexMetadata(_))
        ));
        assert!(matches!(
            actions[2].action,
            Some(pb::index_delta_action::Action::UpsertIndexMetadata(_))
        ));
    }

    #[tokio::test]
    async fn encode_changes_skips_index_reads_when_indices_none_and_supports_detached_version() {
        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let idx = sample_index("id_idx", 9, &[0, 1]);
        let (cold, _) = build_external_lsm_table(dir.as_str(), &[idx]).await;
        let sb = cold
            .lsm_reader()
            .load_superblock(cold.manifest())
            .await
            .unwrap();
        let idx_pack_path = sb.superblock.index_root.as_ref().unwrap().l2_packs[0]
            .object
            .as_ref()
            .unwrap()
            .relative_path
            .clone();

        // 1. indices: None skips reading external index SSTs.
        let _ = cold.state.storage.io_stats_incremental();
        let target_ver = cold.version_id() + 1;
        let delta = base_lsm_delta(&cold.manifest, target_ver, "tx.txn", 2_000);
        let (next, _pack) =
            encode_changes(&cold, &cold.state.storage, delta, None, None, target_ver)
                .await
                .unwrap();
        assert_eq!(next.version, target_ver);
        assert!(next.is_lsm());
        let io = cold.state.storage.io_stats_incremental();
        assert!(
            !io.requests
                .iter()
                .any(|r| r.path.as_ref().ends_with(&idx_pack_path)),
            "encode_changes(indices=None) must not read index SSTs: {:?}",
            io.requests
        );

        // 2. Mismatched version fails closed.
        let bad_delta = base_lsm_delta(&cold.manifest, target_ver + 5, "tx.txn", 2_000);
        let err = encode_changes(
            &cold,
            &cold.state.storage,
            bad_delta,
            None,
            None,
            target_ver + 5,
        )
        .await
        .err()
        .expect("mismatched version must fail");
        assert!(matches!(err, Error::Internal { .. }), "{err:?}");

        // 3. Detached target_version above parent version succeeds cleanly.
        let detached_ver = (1u64 << 63) | 5;
        assert!(is_detached_version(detached_ver));
        let det_delta = base_lsm_delta(&cold.manifest, detached_ver, "det.txn", 3_000);
        let (det, _pack) = encode_changes(
            &cold,
            &cold.state.storage,
            det_delta,
            None,
            None,
            detached_ver,
        )
        .await
        .unwrap();
        assert_eq!(det.version, detached_ver);
        assert!(det.is_lsm());
    }
}
