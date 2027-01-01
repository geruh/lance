// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use crate::Dataset;
use crate::dataset::fragment::FileFragment;
use lance_core::utils::address::RowAddress;
use lance_core::{Error, Result};
use lance_file::version::ConcreteFileVersion;
use lance_select::{RowAddrSelection, RowAddrTreeMap};
use lance_table::format::{Fragment, Manifest};
use lance_table_runtime::fragment::trusted_manifest_physical_rows;
use roaring::RoaringBitmap;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

// Per-fragment scan ranges cannot represent different ranges for repeated IDs.
pub fn has_repeated_fragment_ids(fragments: &[Fragment]) -> bool {
    let mut ids = HashSet::with_capacity(fragments.len());
    fragments
        .iter()
        .any(|fragment| !ids.insert(fragment.id as u32))
}

/// A physical row range in a fragment of a particular dataset snapshot.
///
/// Use with [`super::scanner::Scanner::with_fragment_slices`]. For example,
/// `FragmentSlice { fragment_id: 0, row_offset: 10, row_count: 5 }` selects
/// physical offsets 10 through 14, omitting deleted rows during ordinary scans.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragmentSlice {
    /// Fragment identifier in the scanner's dataset snapshot.
    pub fragment_id: u32,
    /// Zero-based physical offset; deletions do not compact this coordinate.
    pub row_offset: u64,
    /// Number of physical slots. Zero selects no rows but still validates the offset.
    pub row_count: u64,
}

pub(super) fn supports_physical_row_selection(manifest: &Manifest) -> bool {
    manifest.data_storage_format.lance_file_format() != ConcreteFileVersion::V1
}

/// Return the trusted manifest physical row count and whether a fragment can
/// be split without reading its data files. Pass a fragment from the given
/// manifest. The row count can be known even when the storage format disallows
/// splitting. Query options and actual slice ranges are checked by the scanner.
///
/// ```
/// # use lance::{Dataset, dataset::fragment_slice_planning_metadata};
/// # fn example(dataset: &Dataset) {
/// for fragment in dataset.iter_fragments() {
///     let (physical_rows, can_split) =
///         fragment_slice_planning_metadata(dataset.manifest(), fragment);
///     // Use the physical count for slice planning only if can_split is true.
/// #   let _ = (physical_rows, can_split);
/// }
/// # }
/// ```
pub fn fragment_slice_planning_metadata(
    manifest: &Manifest,
    fragment: &Fragment,
) -> (Option<usize>, bool) {
    let physical_rows = trusted_manifest_physical_rows(manifest, fragment);
    let can_split = physical_rows.is_some()
        && supports_physical_row_selection(manifest)
        && !fragment.files.is_empty()
        && fragment.files.iter().all(|file| {
            file.file_version()
                .is_ok_and(|version| version != ConcreteFileVersion::V1)
        });
    (physical_rows, can_split)
}

pub(super) async fn physical_rows_from_slices(
    dataset: &Dataset,
    slices: &[FragmentSlice],
) -> Result<RowAddrTreeMap> {
    let mut grouped = BTreeMap::<u32, Vec<&FragmentSlice>>::new();
    for slice in slices {
        grouped.entry(slice.fragment_id).or_default().push(slice);
    }
    if grouped.is_empty() {
        return Ok(RowAddrTreeMap::new());
    }
    let ids: Vec<u64> = grouped.keys().copied().map(u64::from).collect();
    let resolved = dataset.load_fragments(&ids).await?;
    let ds = Arc::new(dataset.clone());
    let mut rows = RowAddrTreeMap::new();
    for ((fragment_id, slices), metadata) in grouped.into_iter().zip(resolved) {
        let metadata = metadata.ok_or_else(|| Error::invalid_input(format!(
            "fragment slice references a fragment that is not present: fragment_id={fragment_id}, row_offset={}, row_count={}, physical_row_count=unknown, dataset_version={}",
            slices[0].row_offset, slices[0].row_count, dataset.version().version
        )))?;
        let fragment = FileFragment::new(Arc::clone(&ds), metadata.into_owned());
        let physical_row_count = fragment.physical_rows().await? as u64;
        let mut offsets = RoaringBitmap::new();
        for slice in slices {
            let FragmentSlice {
                row_offset,
                row_count,
                ..
            } = *slice;
            let end = row_offset.checked_add(row_count).ok_or_else(|| Error::invalid_input(format!(
                "fragment slice end overflow: fragment_id={fragment_id}, row_offset={row_offset}, row_count={row_count}, physical_row_count={physical_row_count}, dataset_version={}", dataset.version().version
            )))?;
            if end > physical_row_count || end > RowAddress::FRAGMENT_SIZE {
                return Err(Error::invalid_input(format!(
                    "fragment slice is outside fragment bounds: fragment_id={fragment_id}, row_offset={row_offset}, row_count={row_count}, physical_row_count={physical_row_count}, dataset_version={}",
                    dataset.version().version
                )));
            }
            if row_count != 0 {
                // Nonempty, validated ranges start strictly below FRAGMENT_SIZE.
                // Bitmap insertion unions overlapping ranges without enumerating rows.
                offsets.insert_range(row_offset as u32..=(end - 1) as u32);
            }
        }
        if !offsets.is_empty() {
            rows.insert_bitmap(fragment_id, offsets);
        }
    }
    Ok(rows)
}

pub async fn validate_physical_rows(dataset: &Dataset, rows: &RowAddrTreeMap) -> Result<()> {
    let ids: Vec<u64> = rows.iter().map(|(id, _)| u64::from(*id)).collect();
    let fragments = dataset.load_fragments(&ids).await?;
    let ds = Arc::new(dataset.clone());
    for ((fragment_id, selection), fragment) in rows.iter().zip(fragments) {
        let fragment = fragment.ok_or_else(|| {
            Error::invalid_input(format!(
                "physical row selection references fragment_id={fragment_id}, which is not present in dataset version={}",
                dataset.version().version
            ))
        })?;
        if let RowAddrSelection::Partial(offsets) = selection
            && let Some(max_offset) = offsets.max()
        {
            let fragment = FileFragment::new(Arc::clone(&ds), fragment.into_owned());
            let physical_row_count = fragment.physical_rows().await? as u64;
            if u64::from(max_offset) >= physical_row_count {
                return Err(Error::invalid_input(format!(
                    "physical row selection for fragment_id={fragment_id} contains row_offset={max_offset}, but the fragment has physical_row_count={physical_row_count} in dataset version={}",
                    dataset.version().version
                )));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance_select::RowSetOps;
    use lance_table::format::Manifest;
    use lance_table::io::manifest_lsm::{LsmConfig, cutover_flat_to_lsm};

    use super::*;
    use crate::dataset::builder::DatasetBuilder;
    use crate::dataset::{WriteMode, WriteParams};
    use crate::session::Session;

    async fn write_external_lsm_manifest(uri: &str) -> (usize, Manifest) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let batch_schema = Arc::clone(&schema);
        let batches = (0..3).map(move |i| {
            Ok(RecordBatch::try_new(
                Arc::clone(&batch_schema),
                vec![Arc::new(Int32Array::from(vec![
                    i * 4,
                    i * 4 + 1,
                    i * 4 + 2,
                    i * 4 + 3,
                ]))],
            )
            .unwrap())
        });
        let ds = Dataset::write(
            RecordBatchIterator::new(batches, schema),
            uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                max_rows_per_file: 4,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let mut flat = (*ds.manifest).clone();
        for frag in Arc::make_mut(&mut flat.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = ds.table_state.base.child("data").child(df.path.as_str());
                    let sz = ds.table_state.storage.size(&path).await.unwrap();
                    df.file_size_bytes = NonZero::new(sz).into();
                }
            }
        }
        let cfg = LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            ..Default::default()
        };
        let lsm = cutover_flat_to_lsm(
            &ds.table_state.storage,
            &ds.table_state.base,
            &flat,
            &[],
            flat.version + 1,
            1_000,
            &cfg,
        )
        .await
        .unwrap();
        (ds.count_fragments(), lsm)
    }

    async fn open_cold_lsm(uri: &str, lsm_manifest: Manifest) -> Dataset {
        let mut ds = DatasetBuilder::from_uri(uri)
            .with_session(Arc::new(Session::default()))
            .load()
            .await
            .unwrap();
        ds.manifest = Arc::new(lsm_manifest);
        ds
    }

    #[tokio::test]
    async fn slice_validation_batches_and_propagates_storage_errors() {
        let tmp = lance_core::utils::tempfile::TempStrDir::default();
        let uri = format!("{tmp}/lsm_slice_validation");
        let (count, lsm_manifest) = write_external_lsm_manifest(&uri).await;
        assert_eq!(count, 3);

        // Cold handle: valid batched lookup succeeds without hydrating full inventory.
        let ds = open_cold_lsm(&uri, lsm_manifest.clone()).await;
        assert!(ds.is_manifest_lsm());
        let slices = [
            FragmentSlice {
                fragment_id: 2,
                row_offset: 1,
                row_count: 2,
            },
            FragmentSlice {
                fragment_id: 0,
                row_offset: 0,
                row_count: 2,
            },
        ];
        let rows = physical_rows_from_slices(&ds, &slices).await.unwrap();
        assert_eq!(rows.len(), Some(4));
        validate_physical_rows(&ds, &rows).await.unwrap();

        // Missing fragment ID returns InvalidInput.
        let missing_slice = [FragmentSlice {
            fragment_id: 99,
            row_offset: 0,
            row_count: 1,
        }];
        let err = physical_rows_from_slices(&ds, &missing_slice)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err}");

        let mut missing_rows = RowAddrTreeMap::new();
        missing_rows.insert_bitmap(99, RoaringBitmap::from_iter([0]));
        let err = validate_physical_rows(&ds, &missing_rows)
            .await
            .unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }), "{err}");

        // Hide _meta/sst on a fresh cold handle: both functions must return Err, not panic.
        std::fs::rename(format!("{uri}/_meta/sst"), format!("{uri}/_meta/hidden")).unwrap();
        let cold = open_cold_lsm(&uri, lsm_manifest).await;
        let err = physical_rows_from_slices(&cold, &slices).await.unwrap_err();
        assert!(!err.to_string().is_empty(), "{err}");
        let err = validate_physical_rows(&cold, &rows).await.unwrap_err();
        assert!(!err.to_string().is_empty(), "{err}");
    }
}
