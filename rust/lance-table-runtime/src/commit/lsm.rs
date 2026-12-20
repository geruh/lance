// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Native Manifest LSM transaction builder for `Table` / `Dataset` commits.
//!
//! Translates Lance [`Transaction`] operations onto an LSM parent manifest (`FLAG_MANIFEST_LSM`)
//! in `O(touched)` metadata work without ever materializing a Flat manifest or dropping
//! `manifest_lsm`. Unhandled operations fail closed with [`Error::NotSupported`].

use std::collections::{HashMap, HashSet};

use futures::stream::{self, StreamExt, TryStreamExt};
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
    LsmCommitDelta, LsmConfig, RewriteKeyGroup, assign_append_order_key, assign_rewrite_order_keys,
    build_lsm_commit_manifest, build_lsm_overwrite_manifest, build_lsm_restore_manifest,
    encode_index_metadata, index_sort_key, is_default_order_key, make_remove_frag_action,
    make_replace_deletion_action, make_upsert_frag_action,
};
use lance_table::rowids::version::build_version_meta;
use lance_table::rowids::{RowIdSequence, read_row_ids, write_row_ids};
use lance_table::transaction::{Operation, Transaction, UpdateMap};

use crate::Table;

/// Build the next LSM [`Manifest`] for `transaction` landing on an LSM parent `dataset`.
///
/// Returns `(manifest, indices_for_cache)` where `manifest` preserves `FLAG_MANIFEST_LSM`
/// (`manifest.fragments` empty, `manifest.index_section == None`).
#[allow(clippy::too_many_arguments)]
pub(super) async fn build_lsm_transaction_manifest(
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
    let Some(prev_lsm) = prev.manifest_lsm.as_ref() else {
        return Err(Error::internal(
            "build_lsm_transaction_manifest called on non-LSM manifest",
        ));
    };
    let reader = dataset.lsm_reader();
    let config = LsmConfig::default();
    let tx_file_opt = (!transaction_file.is_empty()).then(|| transaction_file.to_string());
    let mut tail_order_key = prev_lsm.tail_order_key.clone();
    let mut next_frag_id = prev.max_fragment_id.map_or(0u64, |m| u64::from(m) + 1);
    let mut next_row_id = prev.next_row_id;
    let uses_stable_row_ids = prev.uses_stable_row_ids();

    match &transaction.operation {
        Operation::Append { fragments } => {
            let mut new_frags = assign_new_fragment_ids(fragments, &mut next_frag_id)?;
            if uses_stable_row_ids {
                assign_stable_row_ids(&mut next_row_id, target_version, &mut new_frags)?;
            }
            let (extra_reader_flags, extra_writer_flags) = fragment_feature_flags(&new_frags);
            let mut frag_actions = Vec::with_capacity(new_frags.len());
            let mut fidx_updates = Vec::new();
            for frag in &new_frags {
                let (order_key, needs_fidx) =
                    assign_append_order_key(frag.id, &mut tail_order_key)?;
                if needs_fidx {
                    fidx_updates.push(pb::FidxEntry {
                        frag_id: frag.id,
                        order_key: Some(order_key.clone()),
                    });
                }
                frag_actions.push(make_upsert_frag_action(order_key, None, frag)?);
            }
            let max_fid = new_frags
                .iter()
                .map(|f| f.id as u32)
                .max()
                .or(prev.max_fragment_id);
            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions,
                    fidx_updates,
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: max_fid,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags,
                    extra_writer_flags,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

        Operation::Delete {
            updated_fragments,
            deleted_fragment_ids,
            ..
        } => {
            let mut lookup_ids: Vec<u64> = updated_fragments
                .iter()
                .map(|f| f.id)
                .chain(deleted_fragment_ids.iter().copied())
                .collect();
            lookup_ids.sort_unstable();
            lookup_ids.dedup();

            let resolved =
                lookup_fragments_with_keys(&reader, prev, &lookup_ids, object_store).await?;
            let deleted_set: HashSet<u64> = deleted_fragment_ids.iter().copied().collect();

            let mut frag_actions = Vec::with_capacity(lookup_ids.len());
            let mut fidx_updates = Vec::new();
            let mut extra_reader_flags = 0u64;
            let mut extra_writer_flags = 0u64;

            for updated in updated_fragments {
                if deleted_set.contains(&updated.id) {
                    continue;
                }
                let Some((order_key, old_frag)) = resolved.get(&updated.id) else {
                    continue;
                };
                let (rf, wf) = fragment_feature_flags(std::slice::from_ref(updated));
                extra_reader_flags |= rf;
                extra_writer_flags |= wf;
                frag_actions.push(make_replace_deletion_action(
                    order_key.clone(),
                    old_frag,
                    updated.deletion_file.as_ref(),
                )?);
            }
            for &fid in deleted_fragment_ids {
                let Some((order_key, old_frag)) = resolved.get(&fid) else {
                    continue;
                };
                if !is_default_order_key(fid, order_key) {
                    fidx_updates.push(pb::FidxEntry {
                        frag_id: fid,
                        order_key: None,
                    });
                }
                frag_actions.push(make_remove_frag_action(order_key.clone(), old_frag)?);
            }

            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions,
                    fidx_updates,
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: prev.max_fragment_id,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags,
                    extra_writer_flags,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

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
            let resolved =
                lookup_fragments_with_keys(&reader, prev, &lookup_ids, object_store).await?;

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
            let mut fidx_updates = Vec::new();
            let removed_set: HashSet<u64> = removed_fragment_ids.iter().copied().collect();

            for &fid in removed_fragment_ids {
                if let Some((order_key, old_frag)) = resolved.get(&fid) {
                    if !is_default_order_key(fid, order_key) {
                        fidx_updates.push(pb::FidxEntry {
                            frag_id: fid,
                            order_key: None,
                        });
                    }
                    frag_actions.push(make_remove_frag_action(order_key.clone(), old_frag)?);
                }
            }
            for updated in updated_fragments {
                if removed_set.contains(&updated.id) {
                    continue;
                }
                if let Some((order_key, old_frag)) = resolved.get(&updated.id) {
                    frag_actions.push(make_upsert_frag_action(
                        order_key.clone(),
                        Some(old_frag),
                        updated,
                    )?);
                }
            }
            for frag in &assigned_new {
                let (order_key, needs_fidx) =
                    assign_append_order_key(frag.id, &mut tail_order_key)?;
                if needs_fidx {
                    fidx_updates.push(pb::FidxEntry {
                        frag_id: frag.id,
                        order_key: Some(order_key.clone()),
                    });
                }
                frag_actions.push(make_upsert_frag_action(order_key, None, frag)?);
            }

            let max_fid = assigned_new
                .iter()
                .map(|f| f.id as u32)
                .max()
                .max(prev.max_fragment_id);

            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions,
                    fidx_updates,
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: max_fid,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags,
                    extra_writer_flags,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

        Operation::Rewrite {
            groups,
            rewritten_indices,
            frag_reuse_index,
        } => {
            let parent_ordered_full = reader.resolve_all_ordered_fragments(prev).await?;
            let parent_by_id: HashMap<u64, (Vec<u8>, Fragment)> = parent_ordered_full
                .iter()
                .map(|(k, f)| (f.id, (k.clone(), f.clone())))
                .collect();
            let parent_ordered_keys: Vec<(Vec<u8>, u64)> = parent_ordered_full
                .iter()
                .map(|(k, f)| (k.clone(), f.id))
                .collect();

            let mut key_groups = Vec::with_capacity(groups.len());
            let mut new_frags_by_id: HashMap<u64, Fragment> = HashMap::new();
            let mut all_new_frags = Vec::new();
            let mut all_old_ids = Vec::new();

            for group in groups {
                let old_ids: Vec<u64> = group.old_fragments.iter().map(|f| f.id).collect();
                all_old_ids.extend_from_slice(&old_ids);
                let mut group_new =
                    assign_new_fragment_ids(&group.new_fragments, &mut next_frag_id)?;
                if uses_stable_row_ids {
                    assign_stable_row_ids(&mut next_row_id, target_version, &mut group_new)?;
                }
                let new_ids: Vec<u64> = group_new.iter().map(|f| f.id).collect();
                for f in group_new {
                    all_new_frags.push(f.clone());
                    new_frags_by_id.insert(f.id, f);
                }
                key_groups.push(RewriteKeyGroup {
                    old_fragment_ids: old_ids,
                    new_fragment_ids: new_ids,
                });
            }

            let assignment =
                assign_rewrite_order_keys(&parent_ordered_keys, &key_groups, &tail_order_key)?;
            let mut frag_actions =
                Vec::with_capacity(all_old_ids.len() + assignment.assigned.len());
            let mut fidx_updates = Vec::new();

            for old_id in &all_old_ids {
                if let Some((old_key, old_frag)) = parent_by_id.get(old_id) {
                    if !is_default_order_key(*old_id, old_key) {
                        fidx_updates.push(pb::FidxEntry {
                            frag_id: *old_id,
                            order_key: None,
                        });
                    }
                    frag_actions.push(make_remove_frag_action(old_key.clone(), old_frag)?);
                }
            }
            for (new_id, order_key, needs_fidx) in assignment.assigned {
                let frag = new_frags_by_id.get(&new_id).ok_or_else(|| {
                    Error::internal(format!("Missing rewritten fragment id={new_id}"))
                })?;
                if needs_fidx {
                    fidx_updates.push(pb::FidxEntry {
                        frag_id: new_id,
                        order_key: Some(order_key.clone()),
                    });
                }
                frag_actions.push(make_upsert_frag_action(order_key, None, frag)?);
            }

            // Remap rewritten_indices + frag_reuse_index into LSM `idx` domain actions.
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

            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions,
                    fidx_updates,
                    idx_actions,
                    new_tail_order_key: assignment.new_tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: max_fid,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags,
                    extra_writer_flags,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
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
            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions: vec![],
                    fidx_updates: vec![],
                    idx_actions,
                    new_tail_order_key: tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: prev.max_fragment_id,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags: 0,
                    extra_writer_flags: 0,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

        Operation::DataReplacement { replacements, .. } => {
            let mut lookup_ids: Vec<u64> = replacements.iter().map(|r| r.0).collect();
            lookup_ids.sort_unstable();
            lookup_ids.dedup();
            let resolved =
                lookup_fragments_with_keys(&reader, prev, &lookup_ids, object_store).await?;

            let mut updated_map: HashMap<u64, (Vec<u8>, Fragment, Fragment)> = HashMap::new();
            for group in replacements {
                let Some((order_key, old_frag)) = resolved.get(&group.0) else {
                    return Err(Error::invalid_input(format!(
                        "DataReplacement references missing fragment {}",
                        group.0
                    )));
                };
                let entry = updated_map
                    .entry(group.0)
                    .or_insert_with(|| (order_key.clone(), old_frag.clone(), old_frag.clone()));
                entry.2.files.push(group.1.clone());
            }
            let mut frag_actions = Vec::with_capacity(updated_map.len());
            for (_, (order_key, old_frag, new_frag)) in updated_map {
                frag_actions.push(make_upsert_frag_action(
                    order_key,
                    Some(&old_frag),
                    &new_frag,
                )?);
            }
            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions,
                    fidx_updates: vec![],
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: prev.max_fragment_id,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags: 0,
                    extra_writer_flags: 0,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

        Operation::Merge {
            fragments, schema, ..
        } => {
            let existing_ordered = reader.resolve_all_ordered_fragments(prev).await?;
            let existing_by_id: HashMap<u64, (Vec<u8>, Fragment)> = existing_ordered
                .into_iter()
                .map(|(k, f)| (f.id, (k, f)))
                .collect();

            let mut frag_actions = Vec::with_capacity(fragments.len());
            let mut fidx_updates = Vec::new();
            let mut max_fid = prev.max_fragment_id;
            let mut extra_reader_flags = 0u64;
            let mut extra_writer_flags = 0u64;

            for frag in fragments {
                if let Some((order_key, old_frag)) = existing_by_id.get(&frag.id) {
                    let (rf, wf) = fragment_feature_flags(std::slice::from_ref(frag));
                    extra_reader_flags |= rf;
                    extra_writer_flags |= wf;
                    frag_actions.push(make_upsert_frag_action(
                        order_key.clone(),
                        Some(old_frag),
                        frag,
                    )?);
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
                    let (order_key, needs_fidx) =
                        assign_append_order_key(new_frag.id, &mut tail_order_key)?;
                    if needs_fidx {
                        fidx_updates.push(pb::FidxEntry {
                            frag_id: new_frag.id,
                            order_key: Some(order_key.clone()),
                        });
                    }
                    frag_actions.push(make_upsert_frag_action(order_key, None, &new_frag)?);
                }
            }

            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions,
                    fidx_updates,
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: Some(schema.clone()),
                    next_max_fragment_id: max_fid,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags,
                    extra_writer_flags,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

        Operation::Project { schema, .. } => {
            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions: vec![],
                    fidx_updates: vec![],
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: Some(schema.clone()),
                    next_max_fragment_id: prev.max_fragment_id,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags: 0,
                    extra_writer_flags: 0,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
        }

        Operation::UpdateConfig {
            config_updates,
            table_metadata_updates,
            schema_metadata_updates,
            field_metadata_updates,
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
            let mut manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions: vec![],
                    fidx_updates: vec![],
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema,
                    next_max_fragment_id: prev.max_fragment_id,
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags: 0,
                    extra_writer_flags: 0,
                },
                &config,
            )
            .await?;
            if let Some(updates) = config_updates {
                apply_update_map(&mut manifest.config, updates);
            }
            if let Some(updates) = table_metadata_updates {
                apply_update_map(&mut manifest.table_metadata, updates);
            }
            Ok((manifest, Vec::new()))
        }

        Operation::ReserveFragments { num_fragments } => {
            let reserved_max = next_frag_id
                .saturating_add(u64::from(*num_fragments))
                .saturating_sub(1);
            let max_fid = u32::try_from(reserved_max)
                .map(Some)
                .map_err(|_| Error::invalid_input("Reserved fragment id exceeds u32::MAX"))?;
            let manifest = build_lsm_commit_manifest(
                object_store,
                &dataset.state.base,
                &reader,
                prev,
                LsmCommitDelta {
                    tx_uuid: transaction.uuid.clone(),
                    version: target_version,
                    timestamp_nanos,
                    frag_actions: vec![],
                    fidx_updates: vec![],
                    idx_actions: vec![],
                    new_tail_order_key: tail_order_key,
                    updated_schema: None,
                    next_max_fragment_id: prev.max_fragment_id.max(max_fid),
                    next_row_id,
                    next_max_allocated_field_id: prev.max_allocated_field_id,
                    next_max_clustering_id: prev.max_clustering_id,
                    transaction_file: tx_file_opt,
                    extra_reader_flags: 0,
                    extra_writer_flags: 0,
                },
                &config,
            )
            .await?;
            Ok((manifest, Vec::new()))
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
            manifest.transaction_file = tx_file_opt;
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
            Ok((manifest, Vec::new()))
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
            Ok((manifest, target_indices))
        }

        other => Err(Error::not_supported(format!(
            "Operation '{}' is not yet supported on Manifest LSM tables",
            other.name()
        ))),
    }
}

type OrderedFragment = (Vec<u8>, Fragment);

async fn lookup_fragments_with_keys(
    reader: &lance_table::io::manifest_lsm::LsmManifestReader,
    manifest: &Manifest,
    frag_ids: &[u64],
    object_store: &ObjectStore,
) -> Result<HashMap<u64, OrderedFragment>> {
    let entries: Vec<(u64, Option<OrderedFragment>)> = stream::iter(frag_ids.iter().copied())
        .map(|fid| async move {
            let found = reader.lookup_fragment_with_order_key(manifest, fid).await?;
            Ok::<_, Error>((fid, found))
        })
        .buffer_unordered(object_store.io_parallelism().max(1))
        .try_collect()
        .await?;
    let mut map = HashMap::with_capacity(entries.len());
    for (fid, found) in entries {
        if let Some(pair) = found {
            map.insert(fid, pair);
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
