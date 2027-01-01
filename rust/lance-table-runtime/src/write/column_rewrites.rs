// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashSet;

use lance_core::{Error, Result};
use lance_table::format::{DataFile, Fragment};
use lance_table::transaction::{FragmentColumnRewrite, UpdatedFragmentOffsets};

use crate::TableView;
use crate::commit::load_last_updated_at_lineage_for_rewrites;

/// Collect all new data files written across the column-rewritten fragments.
pub fn rewritten_column_files(rewrites: &[FragmentColumnRewrite]) -> Vec<DataFile> {
    rewrites
        .iter()
        .flat_map(|rewrite| rewrite.added_files.iter().cloned())
        .collect()
}

/// Collect physical row offsets rewritten per fragment for legacy V1 commit restamping.
pub fn rewritten_column_offsets(rewrites: &[FragmentColumnRewrite]) -> UpdatedFragmentOffsets {
    UpdatedFragmentOffsets(
        rewrites
            .iter()
            .filter(|rewrite| !rewrite.updated_row_offsets.is_empty())
            .map(|rewrite| (rewrite.fragment_id, rewrite.updated_row_offsets.clone()))
            .collect(),
    )
}

/// Materialize legacy V1 updated [`Fragment`]s by cloning only the rewritten fragments
/// from `view`, applying field tombstones and added files, and refreshing row-version
/// metadata under stable row IDs.
pub async fn materialize_column_rewrites(
    view: TableView<'_>,
    rewrites: Vec<FragmentColumnRewrite>,
    current_version: u64,
) -> Result<Vec<Fragment>> {
    if rewrites.is_empty() {
        return Ok(Vec::new());
    }

    let ids: Vec<u64> = rewrites.iter().map(|r| r.fragment_id).collect();
    let originals = view.load_fragments(&ids).await?;

    let stable_row_ids = view.manifest.uses_stable_row_ids();
    let spilled_lineage = if stable_row_ids {
        load_last_updated_at_lineage_for_rewrites(view, &rewrites, &HashSet::new()).await?
    } else {
        Default::default()
    };

    let mut updated_fragments = Vec::with_capacity(rewrites.len());
    for (rewrite, original) in rewrites.into_iter().zip(originals) {
        let mut fragment = original
            .ok_or_else(|| {
                Error::internal(format!(
                    "Rewritten fragment {} not found in table manifest version {}",
                    rewrite.fragment_id, view.manifest.version
                ))
            })?
            .into_owned();
        rewrite.apply_to_fragment(
            &mut fragment,
            current_version,
            &spilled_lineage,
            stable_row_ids,
        )?;
        updated_fragments.push(fragment);
    }

    Ok(updated_fragments)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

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
    async fn test_materialize_column_rewrites_tombstones_only_prior_files_and_preserves_stable_versions()
     {
        let batch = record_batch!(("id", Int32, [1, 2, 3]), ("val", Int32, [10, 20, 30])).unwrap();
        let table = crate::InsertBuilder::new("memory://column-rewrite-test")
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
            "data/rewritten-val.lance",
            vec![val_field_id],
            vec![0],
            ConcreteFileVersion::V2_1,
            None,
            None,
        );

        let rewrites = vec![FragmentColumnRewrite {
            fragment_id: frag_id,
            tombstoned_fields: vec![val_field_id],
            added_files: vec![new_file.clone()],
            updated_row_offsets: RoaringBitmap::from_iter([1u32]),
            full_coverage: false,
        }];
        assert_eq!(rewritten_column_files(&rewrites), vec![new_file]);
        assert_eq!(
            rewritten_column_offsets(&rewrites)
                .0
                .get(&frag_id)
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![1]
        );

        let next_version = table.manifest.version + 1;
        let updated = materialize_column_rewrites(table.view(), rewrites, next_version)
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
    async fn test_materialize_column_rewrites_loads_spilled_last_updated_at_and_key_only_noop_file()
    {
        let batch = record_batch!(("id", Int32, [1, 2, 3]), ("val", Int32, [10, 20, 30])).unwrap();
        let table = crate::InsertBuilder::new("memory://column-rewrite-spilled-test")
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
        let rewrites = vec![FragmentColumnRewrite {
            fragment_id: frag_id,
            tombstoned_fields: vec![],
            added_files: vec![],
            updated_row_offsets: RoaringBitmap::from_iter([0u32, 2]),
            full_coverage: false,
        }];
        let updated = materialize_column_rewrites(table.view(), rewrites, next_version)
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

    async fn cutover_table_manifest(
        table: &Table,
        cfg: &lance_table::io::manifest_lsm::LsmConfig,
    ) -> lance_table::format::Manifest {
        let mut sized = (*table.manifest).clone();
        for frag in Arc::make_mut(&mut sized.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = table.state.base.child("data").child(df.path.as_str());
                    let sz = table.state.storage.size(&path).await.unwrap();
                    df.file_size_bytes = std::num::NonZero::new(sz).into();
                }
            }
        }
        lance_table::io::manifest_lsm::cutover_flat_to_lsm(
            &table.state.storage,
            &table.state.base,
            &sized,
            &[],
            sized.version + 1,
            1_000,
            cfg,
        )
        .await
        .unwrap()
    }

    async fn open_tracked_lsm_table(
        uri: &str,
        lsm_manifest: lance_table::format::Manifest,
    ) -> (Table, Arc<lance_io::utils::tracking_store::IOTracker>) {
        let tracker = Arc::new(lance_io::utils::tracking_store::IOTracker::default());
        let mut table = crate::TableBuilder::from_uri(uri)
            .with_session(Arc::new(crate::TableSession::default()))
            .with_store_params(lance_io::storage::StorageParams {
                backend_wrappers: vec![tracker.clone()],
                ..Default::default()
            })
            .load()
            .await
            .unwrap();
        table.manifest = Arc::new(lsm_manifest);
        (table, tracker)
    }

    #[tokio::test]
    async fn test_materialize_column_rewrites_external_lsm_pack_locality_and_errors() {
        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let total = 64 * 4;
        let ids: Vec<i32> = (0..total).collect();
        let vals: Vec<i32> = (0..total).collect();
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("val", arrow_schema::DataType::Int32, false),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int32Array::from(ids)),
                Arc::new(arrow_array::Int32Array::from(vals)),
            ],
        )
        .unwrap();
        let table = crate::InsertBuilder::new(dir.as_str())
            .with_params(&crate::WriteParams {
                enable_stable_row_ids: true,
                max_rows_per_file: 4,
                ..Default::default()
            })
            .execute(vec![batch])
            .await
            .unwrap();
        let lsm_cfg = lance_table::io::manifest_lsm::LsmConfig {
            leaf_entries: 4,
            sst_leaves: 4,
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            ..Default::default()
        };
        let lsm_manifest = cutover_table_manifest(&table, &lsm_cfg).await;
        let (cold, tracker) = open_tracked_lsm_table(dir.as_str(), lsm_manifest.clone()).await;
        let loaded = cold
            .lsm_reader()
            .load_superblock(cold.manifest())
            .await
            .unwrap();
        let pack_paths: Vec<String> = loaded
            .superblock
            .fragment_root
            .as_ref()
            .unwrap()
            .l2_packs
            .iter()
            .map(|p| p.object.as_ref().unwrap().relative_path.clone())
            .collect();
        assert_eq!(pack_paths.len(), 4);

        let (cold, tracker_read) = open_tracked_lsm_table(dir.as_str(), lsm_manifest.clone()).await;
        let _ = tracker.incremental_stats();
        let _ = tracker_read.incremental_stats();
        let val_field_id = cold.schema().field("val").unwrap().id;
        let new_file = DataFile::new(
            "data/rewritten-val.lance",
            vec![val_field_id],
            vec![0],
            ConcreteFileVersion::V2_1,
            None,
            None,
        );
        let rewrites = vec![FragmentColumnRewrite {
            fragment_id: 0,
            tombstoned_fields: vec![val_field_id],
            added_files: vec![new_file],
            updated_row_offsets: RoaringBitmap::from_iter([1u32]),
            full_coverage: false,
        }];
        let next_version = cold.manifest.version + 1;
        let updated = materialize_column_rewrites(cold.view(), rewrites, next_version)
            .await
            .unwrap();
        let stats = tracker_read.incremental_stats();
        let touched_packs: HashSet<String> = stats
            .requests
            .iter()
            .filter(|r| {
                matches!(
                    r.method,
                    "get" | "get_opts" | "get_range" | "get_ranges" | "head" | "open_file" | "read"
                )
            })
            .filter_map(|r| {
                pack_paths
                    .iter()
                    .find(|pack| r.path.as_ref().ends_with(pack.as_str()))
                    .cloned()
            })
            .collect();
        assert_eq!(touched_packs.len(), 1);
        assert_eq!(updated.len(), 1);
        assert_eq!(updated[0].id, 0);
        assert_eq!(updated[0].files.len(), 2);
        assert!(updated[0].files[0].fields.contains(&-2));
        let Some(RowDatasetVersionMeta::Inline(bytes)) = &updated[0].last_updated_at_version_meta
        else {
            panic!("expected inline last_updated_at_version_meta");
        };
        let versions: Vec<u64> = read_dataset_versions(bytes).unwrap().versions().collect();
        assert_eq!(versions, vec![1, next_version, 1, 1]);

        let missing = materialize_column_rewrites(
            cold.view(),
            vec![FragmentColumnRewrite {
                fragment_id: 9999,
                tombstoned_fields: vec![val_field_id],
                added_files: vec![],
                updated_row_offsets: RoaringBitmap::new(),
                full_coverage: false,
            }],
            next_version,
        )
        .await
        .unwrap_err();
        assert!(matches!(missing, Error::Internal { .. }), "got {missing:?}");
        assert!(
            missing.to_string().contains(&format!(
                "Rewritten fragment 9999 not found in table manifest version {}",
                cold.manifest.version
            )),
            "got {missing}"
        );

        let pack_to_delete = touched_packs.into_iter().next().unwrap();
        std::fs::remove_file(std::path::Path::new(dir.as_str()).join(&pack_to_delete)).unwrap();
        let (broken, _) = open_tracked_lsm_table(dir.as_str(), lsm_manifest).await;
        let read_err = materialize_column_rewrites(
            broken.view(),
            vec![FragmentColumnRewrite {
                fragment_id: 0,
                tombstoned_fields: vec![val_field_id],
                added_files: vec![],
                updated_row_offsets: RoaringBitmap::new(),
                full_coverage: false,
            }],
            next_version,
        )
        .await
        .unwrap_err();
        assert!(
            !read_err
                .to_string()
                .contains("Rewritten fragment 0 not found"),
            "missing SST must propagate read error, got {read_err}"
        );
    }

    #[tokio::test]
    async fn test_materialize_column_rewrites_external_lsm_spilled_last_updated_at() {
        let dir = lance_core::utils::tempfile::TempStrDir::default();
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("val", arrow_schema::DataType::Int32, false),
        ]));
        let batch = arrow_array::RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int32Array::from(vec![0, 1, 2, 3, 4, 5, 6, 7])),
                Arc::new(arrow_array::Int32Array::from(vec![
                    10, 20, 30, 40, 50, 60, 70, 80,
                ])),
            ],
        )
        .unwrap();
        let table = crate::InsertBuilder::new(dir.as_str())
            .with_params(&crate::WriteParams {
                enable_stable_row_ids: true,
                max_rows_per_file: 4,
                ..Default::default()
            })
            .execute(vec![batch])
            .await
            .unwrap();
        let mut table_for_spill = table.clone();
        Arc::make_mut(&mut table_for_spill.manifest).config.insert(
            crate::rowids::SPILL_ROW_LINEAGE_CONFIG_KEY.into(),
            "true".into(),
        );
        Arc::make_mut(&mut table_for_spill.manifest).config.insert(
            crate::rowids::INLINE_ROW_LINEAGE_MAX_BYTES_CONFIG_KEY.into(),
            "0".into(),
        );
        let mut spilled_frags = table.manifest.fragments.as_ref().clone();
        for (idx, frag) in spilled_frags.iter_mut().enumerate() {
            let start = (idx as u64) * 4;
            let placed = crate::rowids::place_row_lineage(
                &table_for_spill,
                &crate::rowids::RowLineage {
                    row_ids: RowIdSequence::from(start..start + 4),
                    created_at: RowDatasetVersionSequence::from_versions(&[1, 1, 1, 1]),
                    last_updated_at: RowDatasetVersionSequence::from_versions(&[1, 2, 1, 2]),
                },
            )
            .await
            .unwrap();
            frag.row_id_meta = Some(placed.row_ids);
            frag.created_at_version_meta = Some(placed.created_at);
            frag.last_updated_at_version_meta = Some(placed.last_updated_at);
            assert_eq!(
                frag.last_updated_at_version_meta,
                Some(RowDatasetVersionMeta::Column)
            );
            if let Some(lineage_file) = placed.file {
                frag.files.push(lineage_file);
            }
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
                    fragments: spilled_frags,
                    schema,
                    config_upsert_values: None,
                    initial_bases: None,
                },
                None,
            ))
            .await
            .unwrap();
        let overwrite_version = table.manifest.version;
        let frag_id = table.manifest.fragments[0].id;
        let lsm_cfg = lance_table::io::manifest_lsm::LsmConfig {
            leaf_entries: 1,
            sst_leaves: 1,
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            ..Default::default()
        };
        let lsm_manifest = cutover_table_manifest(&table, &lsm_cfg).await;
        let (cold, _) = open_tracked_lsm_table(dir.as_str(), lsm_manifest).await;
        let next_version = cold.manifest.version + 1;
        let updated = materialize_column_rewrites(
            cold.view(),
            vec![FragmentColumnRewrite {
                fragment_id: frag_id,
                tombstoned_fields: vec![],
                added_files: vec![],
                updated_row_offsets: RoaringBitmap::from_iter([0u32, 2]),
                full_coverage: false,
            }],
            next_version,
        )
        .await
        .unwrap();
        assert_eq!(updated.len(), 1);
        let Some(RowDatasetVersionMeta::Inline(bytes)) = &updated[0].last_updated_at_version_meta
        else {
            panic!("expected refreshed inline last_updated_at_version_meta");
        };
        let versions: Vec<u64> = read_dataset_versions(bytes).unwrap().versions().collect();
        assert_eq!(
            versions,
            vec![
                next_version,
                overwrite_version,
                next_version,
                overwrite_version
            ]
        );
    }
}
