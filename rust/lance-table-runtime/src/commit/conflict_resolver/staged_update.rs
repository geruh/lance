// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use super::*;
use crate::commit::transactions::read_rebase_parent_manifest;
use crate::io::deletion::deletion_mask_shrank;
use arrow_schema::DataType;
use lance_core::datatypes::Schema;
use lance_select::RowAddrSelection;
use lance_table::format::DeletionFile;
use lance_table::format::key_existence::{FilterType, KeyExistenceFilter};
use std::collections::hash_map::Entry;

#[derive(Debug)]
pub(super) struct RowHistory {
    read: Table,
    inserted_row_count: Option<u64>,
    latest: HashMap<u64, (u64, Option<DeletionFile>)>,
    // Committed postimages whose last-updated stamp differs from our read snapshot.
    inherited_stamps_to_check: HashMap<u64, Vec<Fragment>>,
    // First mutation of fragments absent at the staged read version.
    first_new_changes: HashMap<u64, u64>,
    superseded: Vec<(u64, u64, Option<DeletionFile>)>,
    // Defer unhydrated LSM fragment checks until check_row_history can batch-resolve them.
    pending_uncached_changes: Vec<(u64, u64, Option<DeletionFile>, bool)>,
    check_intermediate_keys: Option<bool>,
    // Keep the existing precedence of incompatible transaction pairs.
    key_error: Option<Error>,
}

impl RowHistory {
    pub(super) fn new(read: &Table, inserted_row_count: Option<u64>) -> Box<Self> {
        Box::new(Self {
            read: read.clone(),
            inserted_row_count,
            latest: HashMap::new(),
            inherited_stamps_to_check: HashMap::new(),
            first_new_changes: HashMap::new(),
            superseded: Vec::new(),
            pending_uncached_changes: Vec::new(),
            check_intermediate_keys: None,
            key_error: None,
        })
    }

    pub(super) fn require_inherited_stamp(&mut self, version: u64, fragment: &Fragment) {
        self.inherited_stamps_to_check
            .entry(version)
            .or_default()
            .push(fragment.clone());
    }

    #[allow(clippy::too_many_arguments)]
    fn record_fragment_change(
        &mut self,
        id: u64,
        version: u64,
        deletion_file: Option<DeletionFile>,
        touched: bool,
        read_fragment_deletion: Option<bool>,
        keys: Option<&KeyExistenceFilter>,
        affected_rows: Option<&RowAddrTreeMap>,
    ) {
        // A concurrent restore can introduce an inserted key in any fragment.
        // Standalone callers can check the newest version first. A mask
        // equal to the read snapshot may have restored an earlier deletion.
        let may_revive_key = keys.is_some()
            && match read_fragment_deletion {
                Some(has_deletion) => has_deletion,
                None if self.inserted_row_count == Some(0) => false,
                None => {
                    self.first_new_changes
                        .entry(id)
                        .and_modify(|first| *first = (*first).min(version))
                        .or_insert(version);
                    true
                }
            };
        if !touched && !may_revive_key {
            return;
        }
        let next = (version, deletion_file);
        let last = match self.latest.entry(id) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                entry.insert(next);
                return;
            }
        };
        let (earlier_version, earlier_file) = if version > last.0 {
            std::mem::replace(last, next)
        } else {
            next
        };
        if earlier_file == last.1 {
            return;
        }
        let check_keys = may_revive_key
            && keys.is_some_and(|filter| {
                *self.check_intermediate_keys.get_or_insert_with(|| {
                    self.inserted_row_count != Some(0)
                        && !proves_no_inserts(self.read.schema(), filter)
                })
            });
        let may_delete_row = earlier_file.is_some()
            && affected_rows.is_some_and(|rows| rows.get(&(id as u32)).is_some());
        if check_keys || may_delete_row {
            self.superseded.push((id, earlier_version, earlier_file));
        }
    }
}

pub(super) fn needs_row_history(
    transaction: &Transaction,
    affected: Option<&RowAddrTreeMap>,
) -> bool {
    matches!(
        transaction.operation,
        Operation::Update {
            inserted_rows_filter: Some(_),
            ..
        }
    ) || (affected.is_some()
        && matches!(
            transaction.operation,
            Operation::Update { .. } | Operation::Delete { .. }
        ))
}

impl TransactionRebase<'_> {
    pub(super) fn writes_key_fields(&self, fields: &[u32], keys: &KeyExistenceFilter) -> bool {
        !fields.is_empty()
            && self.row_history.as_ref().is_none_or(|history| {
                fields.iter().any(|&field| {
                    field_affects_index(field as i32, &keys.field_ids, history.read.schema())
                })
            })
    }

    /// Physical row addresses describe a row rewrite only while the retained
    /// fragments still refer to the data the writer read.
    pub(super) fn validate_row_rewrite(&mut self, inserted_row_count: Option<u64>) {
        let Operation::Update {
            update_mode: Some(UpdateMode::RewriteRows) | None,
            updated_fragments,
            inserted_rows_filter,
            ..
        } = &self.transaction.operation
        else {
            return;
        };
        // A matched delete plus an insert can have the same physical write set
        // and output size as a pure update. Only a known zero or a key filter
        // makes the matched-row addresses sufficient for a row-level rebase.
        let untracked_inserts = inserted_rows_filter.is_none() && inserted_row_count != Some(0);
        if self.affected_rows.is_some()
            && (untracked_inserts
                || !updated_fragments.iter().all(|written| {
                    self.initial_fragments
                        .get(&written.id)
                        .is_some_and(|(read, _)| is_deletion_only_post_image(written, read))
                }))
        {
            self.affected_rows = None;
        }
    }

    /// Keep only deletion descriptors while the caller still owns the transaction.
    /// Inline bitmaps share their bytes with the manifest until the mask check finishes.
    pub(super) fn record_row_changes(&mut self, concurrent: &Transaction, version: u64) {
        let Some(history) = self.row_history.as_mut() else {
            return;
        };
        if history.key_error.is_some() {
            return;
        }
        let keys = match &self.transaction.operation {
            Operation::Update {
                inserted_rows_filter,
                ..
            } => inserted_rows_filter.as_ref(),
            _ => None,
        };
        if let Some(keys) = keys {
            history.key_error = match changes_key_domain(
                &concurrent.operation,
                keys,
                history.read.schema(),
                history.inserted_row_count,
            ) {
                Ok(false) => None,
                Ok(true) => Some(Error::retryable_commit_conflict_source(
                    version,
                    format!(
                        "Concurrent {} at version {version} may introduce a key inserted by {}",
                        concurrent.operation, self.transaction.uuid
                    )
                    .into(),
                )),
                Err(error) => Some(error),
            };
            if history.key_error.is_some() {
                return;
            }
        }
        let (Operation::Update {
            updated_fragments, ..
        }
        | Operation::Delete {
            updated_fragments, ..
        }) = &concurrent.operation
        else {
            return;
        };
        let uncached_lsm = keys.is_some() && history.read.view().cached_fragments().is_none();
        for fragment in updated_fragments {
            let id = fragment.id;
            let touched = self.affected_rows.is_some() && self.initial_fragments.contains_key(&id);
            if uncached_lsm {
                history.pending_uncached_changes.push((
                    id,
                    version,
                    fragment.deletion_file.clone(),
                    touched,
                ));
                continue;
            }
            let read_fragment_deletion = keys
                .is_some()
                .then(|| {
                    history
                        .read
                        .view()
                        .find_fragment(id)
                        .map(|read| read.deletion_file.is_some())
                })
                .flatten();
            history.record_fragment_change(
                id,
                version,
                fragment.deletion_file.clone(),
                touched,
                read_fragment_deletion,
                keys,
                self.affected_rows,
            );
        }
    }

    /// Check superseded masks as well as the last mask: a restore can hide a
    /// conflicting deletion, or make a key absent at staging present again.
    pub(super) async fn check_row_history(&mut self, dataset: &Table) -> Result<()> {
        let Some(mut history) = self.row_history.take() else {
            return Ok(());
        };
        if let Some(error) = history.key_error.take() {
            return Err(error);
        }
        let pending = std::mem::take(&mut history.pending_uncached_changes);
        if !pending.is_empty() {
            let keys = match &self.transaction.operation {
                Operation::Update {
                    inserted_rows_filter,
                    ..
                } => inserted_rows_filter.as_ref(),
                _ => None,
            };
            let mut pending_ids: Vec<u64> = pending.iter().map(|(id, _, _, _)| *id).collect();
            pending_ids.sort_unstable();
            pending_ids.dedup();
            let resolved = history.read.view().load_fragments(&pending_ids).await?;
            let read_deletions: HashMap<u64, bool> = pending_ids
                .into_iter()
                .zip(resolved)
                .filter_map(|(id, frag)| {
                    frag.map(|fragment| (id, fragment.deletion_file.is_some()))
                })
                .collect();
            for (id, version, deletion_file, touched) in pending {
                let read_fragment_deletion = read_deletions.get(&id).copied();
                history.record_fragment_change(
                    id,
                    version,
                    deletion_file,
                    touched,
                    read_fragment_deletion,
                    keys,
                    self.affected_rows,
                );
            }
        }
        let parallelism = dataset.state.storage.io_parallelism();
        let conflict = |id, version| {
            Error::retryable_commit_conflict_source(
                version,
                format!(
                    "Concurrent changes to fragment {id} at version {version} invalidate staged rows or keys of {}",
                    self.transaction.uuid
                ).into(),
            )
        };
        for (version, fragments) in std::mem::take(&mut history.inherited_stamps_to_check) {
            let parent_version = version.checked_sub(1).ok_or_else(|| {
                Error::invalid_input("A committed fragment change must have a positive version")
            })?;
            if !dataset.manifest.is_lsm() {
                let (parent, _) = read_rebase_parent_manifest(dataset, parent_version)
                    .await
                    .map_err(|error| {
                        Error::retryable_commit_conflict_source(
                            version,
                            format!(
                                "Cannot verify retained row versions at parent {parent_version}: {error}"
                            )
                            .into(),
                        )
                    })?;
                for fragment in fragments {
                    if !parent
                        .find_present_fragment(fragment.id)
                        .is_some_and(|previous| is_deletion_only_post_image(&fragment, previous))
                    {
                        return Err(conflict(fragment.id, version));
                    }
                }
                continue;
            }
            let propagate_or_conflict = |error| match error {
                Error::CorruptFile { .. }
                | Error::InvalidInput { .. }
                | Error::NotFound { .. }
                | Error::IO { .. } => error,
                other => Error::retryable_commit_conflict_source(
                    version,
                    format!(
                        "Cannot verify retained row versions at parent {parent_version}: {other}"
                    )
                    .into(),
                ),
            };
            let (parent, parent_location) = read_rebase_parent_manifest(dataset, parent_version)
                .await
                .map_err(propagate_or_conflict)?;
            let mut ids: Vec<u64> = fragments.iter().map(|fragment| fragment.id).collect();
            ids.sort_unstable();
            ids.dedup();
            let mut parent_table = dataset.clone();
            parent_table.set_manifest(Arc::new(parent), parent_location);
            let resolved = parent_table
                .view()
                .load_fragments(&ids)
                .await
                .map_err(propagate_or_conflict)?;
            let previous_by_id: HashMap<u64, &Fragment> = ids
                .iter()
                .copied()
                .zip(resolved.iter())
                .filter_map(|(id, frag)| frag.as_deref().map(|fragment| (id, fragment)))
                .collect();
            for fragment in fragments {
                if !previous_by_id
                    .get(&fragment.id)
                    .is_some_and(|previous| is_deletion_only_post_image(&fragment, previous))
                {
                    return Err(conflict(fragment.id, version));
                }
            }
        }
        let read = &history.read;
        let rows = self.affected_rows;
        let check_keys = history.check_intermediate_keys.unwrap_or(false);
        let first_changes = &history.first_new_changes;
        let superseded = history
            .superseded
            .into_iter()
            .map(|(id, version, file)| (id, version, file, false));
        let latest = history
            .latest
            .into_iter()
            .map(|(id, (version, file))| (id, version, file, true));
        let check_mask = async |baseline: &Table, change| {
            let (id, version, file, latest): (u64, u64, Option<DeletionFile>, bool) = change;
            if !latest
                && let Some(moved) = rows.and_then(|rows| rows.get(&(id as u32)))
                && let Some(mask) = &file
            {
                let deleted = read_table_deletion_file(dataset, id, mask).await?;
                if overlaps_deletion(moved, &deleted) {
                    return Err(conflict(id, version));
                }
            }
            // A key can reappear and move to another fragment before the
            // final mask hides its original offset again.
            if !latest && !check_keys {
                return Ok(());
            }
            // For a fragment introduced after staging, compare against the
            // actual mask preceding this change. A delete from newly
            // written rows only shrinks the visible key domain.
            let original = baseline
                .view()
                .load_fragment(id)
                .await?
                .ok_or_else(|| conflict(id, version))?;
            if deletion_mask_shrank(
                original.deletion_file.as_ref(),
                file.as_ref(),
                |file| read_table_deletion_file(baseline, id, file),
                |file| read_table_deletion_file(dataset, id, file),
            )
            .await?
            {
                return Err(conflict(id, version));
            }
            Ok(())
        };
        let mut new_changes = HashMap::<_, Vec<_>>::new();
        let read_changes = superseded.chain(latest).filter_map(|change| {
            if let Some(&version) = first_changes.get(&change.0) {
                new_changes.entry(version).or_default().push(change);
                None
            } else {
                Some(Ok(change))
            }
        });
        futures::stream::iter(read_changes)
            .try_for_each_concurrent(parallelism, |change| check_mask(read, change))
            .await?;
        // Check fragments first changed in the same commit together. Release
        // each historical manifest before loading the next one.
        for (version, changes) in new_changes {
            let before = version.checked_sub(1).ok_or_else(|| {
                Error::invalid_input("A committed fragment change must have a positive version")
            })?;
            let previous = dataset.checkout_version(before).await?;
            futures::stream::iter(changes.into_iter().map(Ok))
                .try_for_each_concurrent(parallelism, |change| check_mask(&previous, change))
                .await?;
        }
        Ok(())
    }

    /// A lost publication may have promoted a partial deletion to a whole
    /// fragment removal. Recompute those removals when the fragment changed
    /// again, preserving every removal requested by the original writer.
    pub(in crate::commit) fn recheck_fragment_removals(&mut self, submitted: &Transaction) {
        let ((
            Operation::Update {
                removed_fragment_ids: attempt,
                ..
            },
            Operation::Update {
                removed_fragment_ids: original,
                ..
            },
        )
        | (
            Operation::Delete {
                deleted_fragment_ids: attempt,
                ..
            },
            Operation::Delete {
                deleted_fragment_ids: original,
                ..
            },
        )) = (&mut self.transaction.operation, &submitted.operation)
        else {
            return;
        };
        if attempt.len() > original.len() {
            let original: HashSet<_> = original.iter().copied().collect();
            attempt.retain(|id| {
                original.contains(id) || !matches!(self.initial_fragments.get(id), Some((_, true)))
            });
        }
    }
}

// Inserted-key filters describe new rows. An in-place change can introduce the
// same key without inserting any row, even outside the fragments we rewrote.
fn changes_key_domain(
    operation: &Operation,
    filter: &KeyExistenceFilter,
    read: &Schema,
    inserted_row_count: Option<u64>,
) -> Result<bool> {
    let keys = &filter.field_ids;
    let affects_key = |field: &i32| *field >= 0 && field_affects_index(*field, keys, read);
    match operation {
        Operation::Update {
            fields_modified,
            inserted_rows_filter: Some(other),
            new_fragments,
            ..
        } => Ok(fields_modified
            .iter()
            .any(|&field| affects_key(&(field as i32)))
            || (inserted_row_count != Some(0)
                && !new_fragments.is_empty()
                && !key_filters_cover_inserts(read, filter, other))),
        Operation::DataOverlay { groups } => {
            for overlay in groups.iter().flat_map(|group| &group.overlays) {
                for (pos, field) in overlay.data_file.fields.iter().enumerate() {
                    if affects_key(field) && !overlay.coverage_for_field(pos)?.is_empty() {
                        return Ok(true);
                    }
                }
            }
            Ok(false)
        }
        Operation::DataReplacement {
            data_change: true,
            replacements,
        } => Ok(replacements
            .iter()
            .any(|r| r.1.fields.iter().any(affects_key))),
        Operation::Project { schema, .. } => {
            let key_ids_changed = read
                .unenforced_primary_key()
                .iter()
                .map(|f| f.id)
                .ne(schema.unenforced_primary_key().iter().map(|f| f.id));
            Ok(key_ids_changed
                || keys
                    .iter()
                    .any(|&id| match (read.field_by_id(id), schema.field_by_id(id)) {
                        (Some(before), Some(after)) => before.data_type() != after.data_type(),
                        _ => true,
                    }))
        }
        _ => Ok(false),
    }
}

// Writers silently omitted keys they could not encode. Both filters must
// represent the primary key before a negative intersection proves disjointness.
fn key_filters_cover_inserts(
    schema: &Schema,
    first: &KeyExistenceFilter,
    second: &KeyExistenceFilter,
) -> bool {
    let records_keys = |filter: &KeyExistenceFilter| match &filter.filter {
        FilterType::ExactSet(set) => !set.is_empty(),
        FilterType::Bloom { bitmap, .. } => bitmap.iter().any(|&byte| byte != 0),
    };
    !first.field_ids.is_empty()
        && first.field_ids.iter().all(|id| {
            let Some(field) = schema
                .fields
                .iter()
                .find(|field| field.id == *id && !field.nullable)
            else {
                return false;
            };
            match field.data_type() {
                DataType::Int32
                | DataType::Int64
                | DataType::UInt32
                | DataType::UInt64
                | DataType::LargeUtf8 => true,
                // JSON text and stored JSONB can encode one logical key with
                // different filter hashes. Only plain LargeBinary is bytewise.
                DataType::LargeBinary => field.logical_type.as_str() == "large_binary",
                // View arrays can populate ordinary string/binary columns without
                // being encoded in the filter. Older writers also omitted fixed
                // binary. Each batch in a merge stream has the same key types.
                DataType::Utf8 | DataType::Binary | DataType::FixedSizeBinary(_) => {
                    records_keys(first) && records_keys(second)
                }
                _ => false,
            }
        })
}

// Older protobufs can decode a missing filter payload as an empty exact set.
// Only a complete writer Bloom filter on a fully encodable key proves absence.
fn proves_no_inserts(schema: &Schema, filter: &KeyExistenceFilter) -> bool {
    let FilterType::Bloom {
        bitmap, num_bits, ..
    } = &filter.filter
    else {
        return false;
    };
    bitmap.iter().all(|&byte| byte == 0)
        && u64::from(*num_bits) == bitmap.len() as u64 * 8
        && filter.validate().is_ok()
        && schema
            .unenforced_primary_key()
            .iter()
            .map(|f| f.id)
            .eq(filter.field_ids.iter().copied())
        && key_filters_cover_inserts(schema, filter, filter)
}

fn overlaps_deletion(moved: &RowAddrSelection, deleted: &DeletionVector) -> bool {
    match (moved, deleted) {
        (RowAddrSelection::Full, _) => !deleted.is_empty(),
        (RowAddrSelection::Partial(rows), DeletionVector::Bitmap(mask)) => !rows.is_disjoint(mask),
        (RowAddrSelection::Partial(rows), _) if rows.len() < deleted.len() as u64 => {
            rows.iter().any(|row| deleted.contains(row))
        }
        (RowAddrSelection::Partial(rows), _) => deleted.iter().any(|row| rows.contains(row)),
    }
}

// Manifest assembly carries current overlays, clustering and generic metadata
// forward. Last-updated stamps can advance without changing this layout.
pub(super) fn same_row_layout(read: &Fragment, written: &Fragment) -> bool {
    let Fragment {
        id,
        files,
        overlays: _,
        deletion_file: _,
        row_id_meta,
        physical_rows,
        last_updated_at_version_meta: _,
        created_at_version_meta,
        clustering_id: _,
        metadata: _,
    } = read;
    id == &written.id
        && files == &written.files
        && row_id_meta == &written.row_id_meta
        && physical_rows == &written.physical_rows
        && created_at_version_meta == &written.created_at_version_meta
}

#[cfg(test)]
mod tests {
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema as ArrowSchema};
    use lance_table::io::manifest_lsm::{LsmConfig, cutover_flat_to_lsm};

    use super::*;

    #[tokio::test]
    async fn staged_update_row_history_defers_and_batch_resolves_lsm_fragments() {
        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let schema = Arc::new(ArrowSchema::new(vec![Field::new(
            "id",
            DataType::Int32,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![0, 1, 2, 3]))])
                .unwrap();
        let flat_table = crate::InsertBuilder::new(dir.as_str())
            .with_params(&crate::WriteParams {
                enable_stable_row_ids: true,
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
            &[],
            flat.version + 1,
            1_000,
            &cfg,
        )
        .await
        .unwrap();

        let mut cold = crate::TableBuilder::from_uri(dir.as_str())
            .with_session(Arc::new(crate::TableSession::default()))
            .load()
            .await
            .unwrap();
        cold.manifest = Arc::new(lsm);

        let staged_update = Transaction::new(
            cold.version_id(),
            Operation::Update {
                removed_fragment_ids: vec![],
                updated_fragments: vec![],
                new_fragments: vec![],
                fields_modified: vec![],
                compacted_sstables: vec![],
                mem_wal_dir_id: None,
                fields_for_preserving_frag_bitmap: vec![],
                update_mode: Some(lance_table::transaction::UpdateMode::RewriteRows),
                inserted_rows_filter: Some(KeyExistenceFilter {
                    field_ids: vec![0],
                    filter: FilterType::ExactSet(HashSet::from([99u64])),
                }),
                updated_fragment_offsets: None,
            },
            None,
        );
        let mut rebase = TransactionRebase::try_new(&cold, staged_update, None)
            .await
            .unwrap();

        let concurrent_del = Transaction::new(
            cold.version_id(),
            Operation::Delete {
                updated_fragments: vec![flat.fragments[0].clone()],
                deleted_fragment_ids: vec![],
                predicate: "id = 0".to_string(),
            },
            None,
        );
        rebase.record_row_changes(&concurrent_del, cold.version_id() + 1);
        assert!(
            !rebase
                .row_history
                .as_ref()
                .unwrap()
                .pending_uncached_changes
                .is_empty(),
            "unhydrated LSM fragment change must be deferred for batched resolution"
        );
        rebase.check_row_history(&cold).await.unwrap();
    }
}
