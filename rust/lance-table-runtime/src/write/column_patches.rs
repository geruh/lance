// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use lance_core::{Error, Result};
use lance_table::format::{DataFile, Fragment};
use lance_table::rowids::version::{
    DEFAULT_ROW_VERSION, refresh_row_latest_update_meta_for_full_frag_rewrite_cols,
    refresh_row_latest_update_meta_for_partial_frag_rewrite_cols,
};
use lance_table::transaction::{FragmentColumnPatch, UpdatedFragmentOffsets};

use crate::TableView;
use crate::commit::load_last_updated_at_lineage;

/// Uncommitted column-patch artifacts before lowering into V1 fragments or V2 actions.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ColumnPatchArtifacts {
    pub patches: Vec<FragmentColumnPatch>,
}

impl ColumnPatchArtifacts {
    /// Construct [`ColumnPatchArtifacts`] from per-fragment patch outputs.
    pub fn new(patches: Vec<FragmentColumnPatch>) -> Self {
        Self { patches }
    }

    pub fn is_empty(&self) -> bool {
        self.patches.is_empty()
    }

    pub fn len(&self) -> usize {
        self.patches.len()
    }

    /// Collect all new data files written across the patched fragments.
    pub fn added_files(&self) -> Vec<DataFile> {
        self.patches
            .iter()
            .flat_map(|patch| patch.added_files.iter().cloned())
            .collect()
    }

    /// Collect physical row offsets patched per fragment for legacy V1 commit restamping.
    pub fn matched_offsets(&self) -> UpdatedFragmentOffsets {
        UpdatedFragmentOffsets(
            self.patches
                .iter()
                .filter(|patch| !patch.updated_row_offsets.is_empty())
                .map(|patch| (patch.fragment_id, patch.updated_row_offsets.clone()))
                .collect(),
        )
    }

    /// Materialize legacy V1 updated [`Fragment`]s by cloning only the patched fragments
    /// from `table`, applying field tombstones and added files, and refreshing row-version
    /// metadata under stable row IDs.
    pub async fn into_updated_fragments(
        self,
        view: TableView<'_>,
        current_version: u64,
    ) -> Result<Vec<Fragment>> {
        if self.patches.is_empty() {
            return Ok(Vec::new());
        }

        let needed_ids: HashSet<u64> = self.patches.iter().map(|p| p.fragment_id).collect();
        let existing_fragments: HashMap<u64, &Fragment> = view
            .manifest
            .fragments
            .iter()
            .filter(|fragment| needed_ids.contains(&fragment.id))
            .map(|fragment| (fragment.id, fragment))
            .collect();

        let stable_row_ids = view.manifest.uses_stable_row_ids();
        let spilled_lineage = if stable_row_ids {
            let partial_ids: HashSet<u64> = self
                .patches
                .iter()
                .filter(|patch| !patch.full_coverage && !patch.updated_row_offsets.is_empty())
                .map(|patch| patch.fragment_id)
                .collect();
            load_last_updated_at_lineage(view, &partial_ids).await?
        } else {
            Default::default()
        };

        let mut updated_fragments = Vec::with_capacity(self.patches.len());
        for patch in self.patches {
            let original = existing_fragments.get(&patch.fragment_id).ok_or_else(|| {
                Error::internal(format!(
                    "Patched fragment {} not found in table manifest version {}",
                    patch.fragment_id, view.manifest.version
                ))
            })?;
            let mut fragment = (*original).clone();

            if !patch.tombstoned_fields.is_empty() {
                for data_file in &mut fragment.files {
                    if !data_file
                        .fields
                        .iter()
                        .any(|field| patch.tombstoned_fields.contains(field))
                    {
                        continue;
                    }
                    let new_fields: Arc<[i32]> = data_file
                        .fields
                        .iter()
                        .map(|field| {
                            if patch.tombstoned_fields.contains(field) {
                                -2 // Tombstone
                            } else {
                                *field
                            }
                        })
                        .collect::<Vec<_>>()
                        .into();
                    data_file.fields = new_fields;
                }
            }
            fragment.files.extend(patch.added_files);

            if stable_row_ids {
                if patch.full_coverage {
                    refresh_row_latest_update_meta_for_full_frag_rewrite_cols(
                        &mut fragment,
                        current_version,
                    )?;
                } else if !patch.updated_row_offsets.is_empty() {
                    let updated_offsets: Vec<usize> = patch
                        .updated_row_offsets
                        .iter()
                        .map(|offset| offset as usize)
                        .collect();
                    refresh_row_latest_update_meta_for_partial_frag_rewrite_cols(
                        &mut fragment,
                        &updated_offsets,
                        current_version,
                        DEFAULT_ROW_VERSION,
                        &spilled_lineage,
                    )?;
                }
            }

            updated_fragments.push(fragment);
        }

        Ok(updated_fragments)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Table;
    use arrow_array::record_batch;
    use lance_file::version::ConcreteFileVersion;
    use lance_table::feature_flags::FLAG_SPILLED_ROW_LINEAGE;
    use lance_table::format::{DataFile, RowDatasetVersionMeta};
    use lance_table::rowids::RowIdSequence;
    use lance_table::rowids::version::{
        RowDatasetVersionSequence, read_dataset_versions, write_dataset_versions,
    };
    use lance_table::transaction::{Operation, Transaction, UpdateMap, UpdateMapEntry};
    use roaring::RoaringBitmap;

    #[tokio::test]
    async fn test_into_updated_fragments_tombstones_only_prior_files_and_preserves_stable_versions()
    {
        let batch = record_batch!(("id", Int32, [1, 2, 3]), ("val", Int32, [10, 20, 30])).unwrap();
        let table = crate::InsertBuilder::new("memory://column-patch-test")
            .with_params(&crate::WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            })
            .execute(vec![batch])
            .await
            .unwrap();
        let frag_id = table.manifest.fragments[0].id;
        let val_field_id = table.schema().field("val").unwrap().id;
        let new_file = DataFile::new(
            "data/patched-val.lance",
            vec![val_field_id],
            vec![0],
            ConcreteFileVersion::V2_1,
            None,
            None,
        );

        let artifacts = ColumnPatchArtifacts::new(vec![FragmentColumnPatch {
            fragment_id: frag_id,
            tombstoned_fields: vec![val_field_id],
            added_files: vec![new_file.clone()],
            updated_row_offsets: RoaringBitmap::from_iter([1u32]),
            full_coverage: false,
        }]);
        assert_eq!(artifacts.added_files(), vec![new_file]);
        assert_eq!(
            artifacts
                .matched_offsets()
                .0
                .get(&frag_id)
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![1]
        );

        let next_version = table.manifest.version + 1;
        let updated = artifacts
            .into_updated_fragments(table.view(), next_version)
            .await
            .unwrap();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].files.len(), 2);
        assert!(updated[0].files[0].fields.contains(&-2));
        assert_eq!(updated[0].files[1].fields.as_ref(), &[val_field_id]);

        let Some(RowDatasetVersionMeta::Inline(bytes)) = &updated[0].last_updated_at_version_meta
        else {
            panic!("expected inline last_updated_at_version_meta");
        };
        let seq = read_dataset_versions(bytes).unwrap();
        let versions: Vec<u64> = seq.versions().collect();
        assert_eq!(versions, vec![1, next_version, 1]);
    }

    #[tokio::test]
    async fn test_into_updated_fragments_loads_spilled_last_updated_at_and_key_only_noop_file() {
        let batch = record_batch!(("id", Int32, [1, 2, 3]), ("val", Int32, [10, 20, 30])).unwrap();
        let table = crate::InsertBuilder::new("memory://column-patch-spilled-test")
            .with_params(&crate::WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            })
            .execute(vec![batch])
            .await
            .unwrap();
        // Enable spilled row lineage on the table and replace fragment 0 with spilled metadata.
        let mut table_for_spill = table.clone();
        Arc::make_mut(&mut table_for_spill.manifest).config.insert(
            crate::rowids::SPILL_ROW_LINEAGE_CONFIG_KEY.into(),
            "true".into(),
        );
        Arc::make_mut(&mut table_for_spill.manifest).config.insert(
            crate::rowids::INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.into(),
            "0".into(),
        );
        let placed = crate::rowids::place_row_lineage(
            &table_for_spill,
            &crate::rowids::RowLineage {
                row_ids: RowIdSequence::from(0..3),
                created_at: RowDatasetVersionSequence::from_versions(&[1, 1, 1]),
                last_updated_at: RowDatasetVersionSequence::from_versions(&[1, 1, 1]),
            },
        )
        .await
        .unwrap();
        let mut spilled_frag = table.manifest.fragments[0].clone();
        spilled_frag.row_id_meta = Some(placed.row_ids);
        spilled_frag.created_at_version_meta = Some(placed.created_at);
        spilled_frag.last_updated_at_version_meta = Some(placed.last_updated_at);
        assert_eq!(
            spilled_frag.last_updated_at_version_meta,
            Some(RowDatasetVersionMeta::Column)
        );
        if let Some(lineage_file) = placed.file {
            spilled_frag.files.push(lineage_file);
        }

        let table: Table = crate::CommitBuilder::new(Arc::new(table))
            .execute(Transaction::new(
                1,
                Operation::UpdateConfig {
                    config_updates: Some(UpdateMap {
                        update_entries: vec![
                            UpdateMapEntry {
                                key: crate::rowids::SPILL_ROW_LINEAGE_CONFIG_KEY.into(),
                                value: Some("true".into()),
                            },
                            UpdateMapEntry {
                                key: crate::rowids::INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.into(),
                                value: Some("0".into()),
                            },
                        ],
                        replace: false,
                    }),
                    table_metadata_updates: None,
                    schema_metadata_updates: None,
                    field_metadata_updates: Default::default(),
                },
                None,
            ))
            .await
            .unwrap();
        let read_version = table.manifest.version;
        let schema = table.schema().clone();
        let table: Table = crate::CommitBuilder::new(Arc::new(table))
            .execute(Transaction::new(
                read_version,
                Operation::Overwrite {
                    fragments: vec![spilled_frag],
                    schema,
                    config_upsert_values: None,
                    initial_bases: None,
                },
                None,
            ))
            .await
            .unwrap();
        assert_ne!(
            table.manifest.reader_feature_flags & FLAG_SPILLED_ROW_LINEAGE,
            0
        );
        let frag_id = table.manifest.fragments[0].id;

        let next_version = table.manifest.version + 1;
        let artifacts = ColumnPatchArtifacts::new(vec![FragmentColumnPatch {
            fragment_id: frag_id,
            tombstoned_fields: vec![],
            added_files: vec![],
            updated_row_offsets: RoaringBitmap::from_iter([0u32, 2]),
            full_coverage: false,
        }]);
        let updated = artifacts
            .into_updated_fragments(table.view(), next_version)
            .await
            .unwrap();
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].files.len(), 2);
        let Some(RowDatasetVersionMeta::Inline(bytes)) = &updated[0].last_updated_at_version_meta
        else {
            panic!("expected refreshed inline last_updated_at_version_meta");
        };
        let seq = read_dataset_versions(bytes).unwrap();
        let versions: Vec<u64> = seq.versions().collect();
        assert_eq!(
            versions,
            vec![next_version, table.manifest.version, next_version]
        );

        let re_encoded = write_dataset_versions(&seq);
        assert_eq!(re_encoded.as_slice(), bytes.as_ref());
    }
}
