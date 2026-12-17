// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::{HashMap, HashSet};

use futures::{StreamExt, TryStreamExt, stream};
use lance_core::{Error, Result};
use lance_table::feature_flags::FLAG_SPILLED_ROW_LINEAGE;
use lance_table::format::{DataFile, Fragment, Manifest, RowDatasetVersionMeta};
use lance_table::rowids::version::SpilledRowLineage;
use lance_table::transaction::{FragmentColumnRewrite, UpdatedFragmentOffsets};

use crate::rowids::{RowVersionKind, load_row_version_sequence_from_context};
use crate::{FragmentReadContext, TableView};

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

async fn load_spilled_last_updated_at_for_rewrites(
    ctx: &FragmentReadContext,
    manifest: &Manifest,
    rewrites: &[FragmentColumnRewrite],
) -> Result<SpilledRowLineage> {
    if manifest.reader_feature_flags & FLAG_SPILLED_ROW_LINEAGE == 0
        || !manifest.uses_stable_row_ids()
    {
        return Ok(SpilledRowLineage::new());
    }

    let target_ids: HashSet<u64> = rewrites
        .iter()
        .filter(|rewrite| !rewrite.full_coverage && !rewrite.updated_row_offsets.is_empty())
        .map(|rewrite| rewrite.fragment_id)
        .collect();
    if target_ids.is_empty() {
        return Ok(SpilledRowLineage::new());
    }

    let mut loads = Vec::new();
    for fragment in manifest.fragments.iter().filter(|f| {
        target_ids.contains(&f.id)
            && matches!(
                f.last_updated_at_version_meta,
                Some(RowDatasetVersionMeta::Column)
            )
    }) {
        loads.push(async move {
            Ok::<_, Error>((
                fragment.id,
                load_row_version_sequence_from_context(
                    ctx,
                    fragment,
                    RowVersionKind::LastUpdatedAt,
                )
                .await?,
            ))
        });
    }

    let mut spilled = SpilledRowLineage::new();
    let mut loads =
        stream::iter(loads).buffer_unordered(ctx.storage().object_store.io_parallelism());
    while let Some((id, versions)) = loads.try_next().await? {
        spilled.entry(id).or_default().last_updated_at = versions;
    }
    Ok(spilled)
}

/// Commit-free variant of [`materialize_column_rewrites`] operating on a
/// [`FragmentReadContext`] and [`Manifest`] directly.
pub async fn materialize_column_rewrites_on_context(
    ctx: &FragmentReadContext,
    manifest: &Manifest,
    rewrites: Vec<FragmentColumnRewrite>,
    current_version: u64,
) -> Result<Vec<Fragment>> {
    if rewrites.is_empty() {
        return Ok(Vec::new());
    }

    let needed_ids: HashSet<u64> = rewrites.iter().map(|r| r.fragment_id).collect();
    let existing_fragments: HashMap<u64, &Fragment> = manifest
        .fragments
        .iter()
        .filter(|fragment| needed_ids.contains(&fragment.id))
        .map(|fragment| (fragment.id, fragment))
        .collect();

    let stable_row_ids = manifest.uses_stable_row_ids();
    let spilled_lineage = if stable_row_ids {
        load_spilled_last_updated_at_for_rewrites(ctx, manifest, &rewrites).await?
    } else {
        Default::default()
    };

    let mut updated_fragments = Vec::with_capacity(rewrites.len());
    for rewrite in rewrites {
        let original = existing_fragments
            .get(&rewrite.fragment_id)
            .ok_or_else(|| {
                Error::internal(format!(
                    "Rewritten fragment {} not found in table manifest version {}",
                    rewrite.fragment_id, manifest.version
                ))
            })?;
        let mut fragment = (*original).clone();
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

/// Materialize legacy V1 updated [`Fragment`]s by cloning only the rewritten fragments
/// from `view`, applying field tombstones and added files, and refreshing row-version
/// metadata under stable row IDs.
pub async fn materialize_column_rewrites(
    view: TableView<'_>,
    rewrites: Vec<FragmentColumnRewrite>,
    current_version: u64,
) -> Result<Vec<Fragment>> {
    materialize_column_rewrites_on_context(
        &view.read_context(),
        view.manifest,
        rewrites,
        current_version,
    )
    .await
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
}
