// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM index and scoped lookup helpers for
//! [`Transaction`].

use std::collections::{BTreeSet, HashMap, HashSet};

use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use roaring::RoaringBitmap;
use uuid::Uuid;

use super::LogicalIndexSegments;
use crate::feature_flags::{
    CoveringContract, FLAG_COVERED_INDEX_METADATA, FLAG_FRAGMENT_REUSE_INDEX,
    FLAG_INDEPENDENT_COVERING_FIELDS,
};
use crate::format::clustering::validate_clustering_of;
use crate::format::{Fragment, IndexMetadata, Manifest, ManifestBuildConfig};
use crate::io::manifest_lsm::LsmManifestReader;
use crate::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use crate::system_index::frag_reuse::metadata::is_tagged;
use crate::system_index::mem_wal::{MEM_WAL_INDEX_NAME, load_mem_wal_index_details};
use crate::transaction::logical::{check_clustering_operation, resolve_row_id_and_migration};
use crate::transaction::prepare::FragReuseUpdate;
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
#[doc(hidden)]
pub struct ResolvedFragments<'a> {
    pub(super) parent: &'a Manifest,
    pub(super) entries: Vec<(u64, Option<Fragment>)>,
}

impl<'a> ResolvedFragments<'a> {
    /// Load candidate preimages while checking for intervening commits.
    pub async fn resolve(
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

impl Transaction {
    /// Returns `true` if `operation` writes any Blob v2 column onto a schema that
    /// still declares that column as legacy Blob v1 (requiring a schema promotion).
    #[doc(hidden)]
    pub fn operation_promotes_blob_v2(schema: &Schema, operation: &Operation) -> Result<bool> {
        let check = |frags: &[Fragment]| -> Result<bool> {
            Ok(!Self::legacy_blobs_written_as_v2(schema, frags)?.is_empty())
        };
        match operation {
            Operation::Append { fragments } => check(fragments),
            Operation::Delete {
                updated_fragments, ..
            } => check(updated_fragments),
            Operation::Update {
                updated_fragments,
                new_fragments,
                ..
            } => Ok(check(updated_fragments)? || check(new_fragments)?),
            Operation::Rewrite { groups, .. } => {
                for group in groups {
                    if check(&group.new_fragments)? {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            _ => Ok(false),
        }
    }

    /// Prepare the final index list once for coverage, encoding and commit,
    /// and return the additional LSM reader and writer flags.
    #[doc(hidden)]
    pub fn prepare_lsm_index_changes(
        &self,
        parent: &Manifest,
        original_indices: &[IndexMetadata],
        frag_reuse: FragReuseUpdate,
        config: &ManifestBuildConfig,
        target_version: u64,
    ) -> Result<(Vec<IndexMetadata>, u64, u64)> {
        check_clustering_operation(&self.operation, config)?;
        crate::system_index::frag_reuse::gate::classify(
            &self.operation,
            Some(parent),
            original_indices,
            &frag_reuse,
            config.migration_next_row_id(),
        )?;
        let mut final_indices = original_indices.to_vec();
        resolve_row_id_and_migration(
            Some((parent.uses_stable_row_ids(), parent.next_row_id)),
            original_indices,
            &mut final_indices,
            config,
        )?;
        let (new_indices, removed_indices) = match &self.operation {
            Operation::CreateIndex {
                new_indices,
                removed_indices,
            } => (new_indices, removed_indices),
            Operation::UpdateMemWalState {
                dir_id,
                compacted_sstables,
            } => {
                Self::apply_mem_wal_update(
                    &mut final_indices,
                    dir_id,
                    compacted_sstables,
                    target_version,
                )?;
                return Ok((final_indices, 0, 0));
            }
            _ => return Err(Error::internal("Expected an index-only operation")),
        };
        let (final_indices, references) = Self::prepare_create_index(
            &parent.schema,
            final_indices,
            new_indices,
            removed_indices,
        )?;
        validate_clustering_of(parent, &references)?;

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
        Ok((final_indices, extra_reader_flags, extra_writer_flags))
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
    use crate::feature_flags::FLAG_STABLE_ROW_IDS;
    use crate::format::ManifestBuildConfig;
    use crate::format::{DataStorageFormat, pb};
    use crate::transaction::TransactionBuilder;
    use lance_core::datatypes::Schema;
    use prost::Message;

    #[test]
    fn prepare_lsm_index_changes_first_tagged_fri_trim_sets_flags() {
        let arrow_schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]);
        let schema = Schema::try_from(&arrow_schema).unwrap();
        let mut parent = Manifest::new(
            schema,
            Arc::new(vec![]),
            DataStorageFormat::default(),
            Default::default(),
        );
        // The fragment reuse index below records fragment 0 in this empty shell.
        parent.max_fragment_id = Some(0);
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
        let (_, r_flags, w_flags) = tx
            .prepare_lsm_index_changes(
                &parent,
                &[v0_fri],
                FragReuseUpdate::Trim,
                &ManifestBuildConfig::default(),
                parent.version + 1,
            )
            .expect("first-ever tagged FRI trim must succeed");
        assert_ne!(r_flags & FLAG_FRAGMENT_REUSE_INDEX, 0);
        assert_ne!(w_flags & FLAG_FRAGMENT_REUSE_INDEX, 0);
    }

    #[test]
    fn overwrite_overflow_returns_invalid_input() {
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
            .build_manifest(Some(&parent), vec![], "", &ManifestBuildConfig::default())
            .expect_err("row id overflow must fail");
        assert!(matches!(err, Error::InvalidInput { .. }), "got {err:?}");
    }

    #[test]
    fn empty_overwrite_preserves_stable_row_ids_with_default_config() {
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
        let (shell, _) = tx
            .build_manifest(Some(&parent), vec![], "", &ManifestBuildConfig::default())
            .unwrap();
        assert_ne!(shell.reader_feature_flags & FLAG_STABLE_ROW_IDS, 0);
        assert_ne!(shell.writer_feature_flags & FLAG_STABLE_ROW_IDS, 0);
    }
}
