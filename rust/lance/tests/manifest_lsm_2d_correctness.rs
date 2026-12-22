// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Comprehensive correctness & regression test suite for Manifest LSM Two-Dimensional
//! Metadata Projection (Row Spine + Projected Field-Group Blocks + Column-Scoped Deltas).
//!
//! Covers:
//! - Group 1 (`reg_01`..`reg_06`): All 6 "What We Already Know" architectural regressions.
//! - Group 2 (`edge_07`..`edge_15`): Full correctness edge-case matrix verified against
//!   ground-truth flat-manifest `lance::Dataset`s.
//!
//! Run with:
//! `CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target cargo +1.98.1 test -p lance --features test-util --test manifest_lsm_2d_correctness`

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeListArray, Float32Array, Int32Array, Int64Array,
    RecordBatch, RecordBatchIterator,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use futures::{TryStreamExt, stream};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::fragment::FileFragment;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::transaction::{DataReplacementGroup, Operation};
use lance::dataset::{BatchUDF, NewColumnTransform, WriteMode, WriteParams};
use lance::session::Session;
use lance::{Dataset, Error, Result};
use lance_core::utils::address::RowAddress;
use lance_io::object_store::ObjectStore;
use lance_io::utils::tracking_store::IoStats;
use lance_table::format::{Fragment, LsmDomain, pb};
use lance_table::io::manifest_lsm::arrow_leaf::{
    decode_ipc_leaf_stream, encode_frag_delta_leaf_ipc,
};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, FieldProjectionMode, LsmConfig, LsmIoBreakdown, LsmManifestReader, SstCache,
    TwoDimLayoutConfig,
};
use tempfile::tempdir;

// ============================================================================
// 2D API Adapter (`compat_2d`)
// ============================================================================
// Wired directly to `notes/03_2d_api_contract.md`.
mod compat_2d {
    use super::*;

    /// Build a 2D Adaptive2D `LsmConfig` (Candidate E default) with optional inline-collapse override.
    pub fn lsm_2d_config(leaf_entries: usize, sst_leaves: usize) -> LsmConfig {
        let mut two_dim = TwoDimLayoutConfig::for_mode(FieldProjectionMode::Adaptive2D);
        // Ensure small edge-case tables (with e.g. 2-4 column groups) still exercise 2D `fb2d`
        // packing rather than collapsing to monolithic at <= 4 groups.
        two_dim.adaptive_inline_file_threshold = 1;
        LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries,
            sst_leaves,
            two_dim,
            ..LsmConfig::default()
        }
    }

    /// Build a default `Adaptive2D` `LsmConfig` (keeping the production default adaptive threshold=4
    /// and 16 KiB target group block bytes — used for wide D=32..256 regression benchmarks).
    pub fn lsm_adaptive_2d_default(leaf_entries: usize, sst_leaves: usize) -> LsmConfig {
        LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries,
            sst_leaves,
            two_dim: TwoDimLayoutConfig::for_mode(FieldProjectionMode::Adaptive2D),
            ..LsmConfig::default()
        }
    }

    /// Build a monolithic 1D `LsmConfig` (Candidate A baseline) with identical leaf/pack sizing.
    pub fn lsm_monolithic_config(leaf_entries: usize, sst_leaves: usize) -> LsmConfig {
        LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries,
            sst_leaves,
            two_dim: TwoDimLayoutConfig::for_mode(FieldProjectionMode::Monolithic),
            ..LsmConfig::default()
        }
    }

    /// Run `CompactionPolicy::FullDrain` metadata consolidation on `LsmDomain::Frag`.
    pub async fn consolidate_full_drain(ds: &mut Dataset, base_cfg: &LsmConfig) -> Result<bool> {
        let cfg = LsmConfig {
            max_l1_runs: 0,
            l2_rewrite_ratio: 0.0,
            compaction_policy: CompactionPolicy::FullDrain,
            ..base_cfg.clone()
        };
        ds.compact_metadata(LsmDomain::Frag, Some(cfg)).await
    }

    /// Run `CompactionPolicy::PartialFieldGroup` consolidation on `LsmDomain::Frag`.
    pub async fn consolidate_partial_fg(ds: &mut Dataset, base_cfg: &LsmConfig) -> Result<bool> {
        let cfg = LsmConfig {
            compaction_policy: CompactionPolicy::PartialFieldGroup,
            ..base_cfg.clone()
        };
        ds.compact_metadata(LsmDomain::Frag, Some(cfg)).await
    }

    /// Resolve all fragments with an optional `projected_field_ids` filter via `LsmManifestReader`.
    pub async fn resolve_projected_fragments(
        ds: &Dataset,
        projected_field_ids: Option<&[i32]>,
    ) -> Result<Vec<Fragment>> {
        ds.lsm_reader()
            .resolve_all_fragments_projected(ds.manifest(), projected_field_ids)
            .await
    }

    /// Point-lookup a single fragment with an optional `projected_field_ids` filter.
    #[allow(dead_code)]
    pub async fn lookup_projected_fragment(
        ds: &Dataset,
        frag_id: u64,
        projected_field_ids: Option<&[i32]>,
    ) -> Result<Option<Fragment>> {
        ds.lsm_reader()
            .lookup_fragment_projected(ds.manifest(), frag_id, projected_field_ids)
            .await
    }

    /// Classify exact per-category byte & GET attribution using `LsmIoAttributionMap`.
    pub async fn classify_io(
        ds: &Dataset,
        stats: &IoStats,
        projected_field_ids: Option<&[i32]>,
    ) -> Result<LsmIoBreakdown> {
        let map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        Ok(map.classify_records(
            stats
                .requests
                .iter()
                .map(|r| (r.method, r.path.as_ref(), r.range.clone())),
            projected_field_ids,
            stats.written_bytes,
            stats.write_iops,
            stats.num_stages,
        ))
    }

    /// Total SST-level metadata read bytes (spine + field groups + dict + dir + footer + validation + delta).
    pub fn sst_meta_bytes(b: &LsmIoBreakdown) -> u64 {
        b.row_spine_bytes
            + b.projected_field_group_bytes
            + b.unrelated_field_group_bytes
            + b.dictionary_bytes
            + b.directory_bytes
            + b.footer_bytes
            + b.validation_bytes
            + b.delta_bytes
    }

    /// Total SST-level metadata GETs (computed directly from `IoStats` request log for `_meta/sst/`).
    pub fn sst_get_count(stats: &IoStats) -> u64 {
        stats
            .requests
            .iter()
            .filter(|r| {
                r.method.starts_with("get")
                    && (r.path.as_ref().contains("_meta/sst/")
                        || r.path.as_ref().ends_with(".sst"))
            })
            .count() as u64
    }
}

// ============================================================================
// Shared Dataset Construction, Mutation & Ground-Truth Comparison Helpers
// ============================================================================

const EMB_DIM: i32 = 4;

fn base_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int64, false),
        ArrowField::new("image", DataType::Binary, false),
        ArrowField::new("label", DataType::Int32, false),
    ]))
}

fn emb_field(name: &str, dim: i32, nullable: bool) -> ArrowField {
    ArrowField::new(
        name,
        DataType::FixedSizeList(
            Arc::new(ArrowField::new("item", DataType::Float32, true)),
            dim,
        ),
        nullable,
    )
}

fn make_base_batch(start_id: i64, count: usize) -> Result<RecordBatch> {
    let ids: Vec<i64> = (start_id..start_id + count as i64).collect();
    let images: Vec<Vec<u8>> = ids
        .iter()
        .map(|&id| {
            let mut buf = vec![0u8; 32];
            buf[0..8].copy_from_slice(&id.to_le_bytes());
            buf[8..16].copy_from_slice(&(id.wrapping_mul(31)).to_le_bytes());
            buf[16..24].copy_from_slice(&(id.wrapping_mul(131)).to_le_bytes());
            buf[24..32].copy_from_slice(&(id ^ 0x5a5a_5a5a).to_le_bytes());
            buf
        })
        .collect();
    let image_refs: Vec<&[u8]> = images.iter().map(|v| v.as_slice()).collect();
    let labels: Vec<i32> = ids.iter().map(|&id| (id % 1000) as i32).collect();

    Ok(RecordBatch::try_new(
        base_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(BinaryArray::from_vec(image_refs)),
            Arc::new(Int32Array::from(labels)),
        ],
    )?)
}

fn build_emb_array(ids: &[i64], seed: u32, col_offset: usize, dim: i32) -> Result<ArrayRef> {
    let mut flat_vals = Vec::with_capacity(ids.len() * dim as usize);
    for &id in ids {
        for d in 0..dim {
            let v = (id as f32) * 0.125
                + (seed as f32) * 10.0
                + (col_offset as f32)
                + (d as f32) * 0.01;
            flat_vals.push(v);
        }
    }
    let values = Arc::new(Float32Array::from(flat_vals)) as ArrayRef;
    let item_field = Arc::new(ArrowField::new("item", DataType::Float32, true));
    let fsl = FixedSizeListArray::try_new(item_field, dim, values, None)?;
    Ok(Arc::new(fsl))
}

fn make_emb_udf(col_names: &[String], seed: u32, dim: i32) -> NewColumnTransform {
    let fields: Vec<ArrowField> = col_names
        .iter()
        .map(|name| emb_field(name, dim, true))
        .collect();
    let output_schema = Arc::new(ArrowSchema::new(fields));
    let out_schema_clone = Arc::clone(&output_schema);
    let num_cols = col_names.len();

    NewColumnTransform::BatchUDF(BatchUDF {
        mapper: Box::new(move |input: &RecordBatch| {
            let ids = input
                .column_by_name("id")
                .expect("id column required for BatchUDF")
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id column must be Int64");
            let id_slice = ids.values();
            let mut cols = Vec::with_capacity(num_cols);
            for col_idx in 0..num_cols {
                cols.push(build_emb_array(id_slice, seed, col_idx, dim)?);
            }
            Ok(RecordBatch::try_new(Arc::clone(&out_schema_clone), cols)?)
        }),
        output_schema,
        result_checkpoint: None,
    })
}

async fn add_embedding_group(ds: &mut Dataset, col_names: &[&str], seed: u32) -> Result<()> {
    let owned: Vec<String> = col_names.iter().map(|s| (*s).to_string()).collect();
    let udf = make_emb_udf(&owned, seed, EMB_DIM);
    ds.add_columns(udf, Some(vec!["id".to_string()]), None).await
}

/// Write a brand-new dataset with `num_frags` fragments of `rows_per_frag` rows each.
async fn create_base_dataset(uri: &str, num_frags: usize, rows_per_frag: usize) -> Result<Dataset> {
    let total_rows = num_frags * rows_per_frag;
    let batch = make_base_batch(0, total_rows)?;
    Dataset::write(
        RecordBatchIterator::new([Ok(batch)], base_schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: rows_per_frag,
            mode: WriteMode::Create,
            ..Default::default()
        }),
    )
    .await
}

/// Fast builder for wide datasets with `D` independent single-column embedding files per fragment
/// (plus the base `(id, image, label)` physical file) using real Lance `.lance` files and one
/// atomic `Operation::Merge` commit. Produces a 100% real scannable `Dataset` with `D + 1`
/// physical files per fragment!
async fn create_wide_multi_file_dataset(
    uri: &str,
    num_frags: usize,
    rows_per_frag: usize,
    num_emb_groups: usize,
) -> Result<Dataset> {
    let mut ds = create_base_dataset(uri, num_frags, rows_per_frag).await?;
    if num_emb_groups == 0 {
        return Ok(ds);
    }

    let ds_arc_pre = Arc::new(ds.clone());
    let _ = ds_arc_pre;
    // Declare all `emb_0..emb_{D-1}` columns in the dataset schema first via a single AllNulls commit
    // so `FileFragment::write_columns` accepts their schema field IDs cleanly.
    let all_emb_fields: Vec<ArrowField> = (0..num_emb_groups)
        .map(|g| emb_field(&format!("emb_{g}"), EMB_DIM, true))
        .collect();
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(all_emb_fields))),
        None,
        None,
    )
    .await?;

    let mut base_frags = (*ds.resolve_fragments().await?).clone();
    let final_schema = ds.schema().clone();
    let mut group_schemas = Vec::with_capacity(num_emb_groups);
    for g in 0..num_emb_groups {
        let name = format!("emb_{g}");
        let col_schema = final_schema.project(&[name.as_str()])?;
        group_schemas.push((name, col_schema));
    }

    let ds_arc = Arc::new(ds.clone());
    for (frag_idx, frag) in base_frags.iter_mut().enumerate() {
        let start_id = (frag_idx * rows_per_frag) as i64;
        let ids: Vec<i64> = (start_id..start_id + rows_per_frag as i64).collect();
        let ff = FileFragment::new(Arc::clone(&ds_arc), frag.clone());
        for (g, (col_name, col_schema)) in group_schemas.iter().enumerate() {
            let arr = build_emb_array(&ids, g as u32 + 1, 0, EMB_DIM)?;
            let batch_schema =
                Arc::new(ArrowSchema::new(vec![emb_field(col_name, EMB_DIM, true)]));
            let batch = RecordBatch::try_new(batch_schema, vec![arr])?;
            let DataReplacementGroup(_, df) = ff
                .write_columns(stream::iter([Ok(batch)]), col_schema)
                .await?;
            frag.files.push(df);
        }
    }

    ds = Dataset::commit(
        ds_arc,
        Operation::Merge {
            fragments: base_frags,
            schema: final_schema,
            preserves_nullability: false,
        },
        Some(ds.version_id()),
        None,
        None,
        Arc::new(Default::default()),
        false,
    )
    .await?;

    Ok(ds)
}

/// Open a dataset with a brand-new cold `Session` (empty `SstCache` & empty metadata cache).
async fn open_cold(uri: &str) -> Result<Dataset> {
    let session = Arc::new(Session::default());
    DatasetBuilder::from_uri(uri)
        .with_session(session)
        .load()
        .await
}

/// Open a dataset using an explicit `Session`.
async fn open_with_session(uri: &str, session: Arc<Session>) -> Result<Dataset> {
    DatasetBuilder::from_uri(uri)
        .with_session(session)
        .load()
        .await
}

/// Collect all batches from a projected scan and concatenate them into a single `RecordBatch`
/// (preserving schema even when 0 rows exist).
async fn scan_projected_concat(ds: &Dataset, cols: Option<&[&str]>) -> Result<RecordBatch> {
    let mut scanner = ds.scan();
    if let Some(c) = cols {
        scanner.project(c)?;
    }
    let schema = scanner.schema().await?;
    let batches: Vec<RecordBatch> = scanner.try_into_stream().await?.try_collect().await?;
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    Ok(arrow_select::concat::concat_batches(&schema, &batches)?)
}

/// Assert two `RecordBatch`es are 100% identical in row count, schema, column order, and Arrow values.
fn assert_batches_equal(label: &str, expected: &RecordBatch, actual: &RecordBatch) {
    assert_eq!(
        expected.num_rows(),
        actual.num_rows(),
        "[{label}] row count mismatch: expected {}, got {}",
        expected.num_rows(),
        actual.num_rows()
    );
    assert_eq!(
        expected.num_columns(),
        actual.num_columns(),
        "[{label}] column count mismatch"
    );
    for col_idx in 0..expected.num_columns() {
        let exp_field = expected.schema().field(col_idx).name().clone();
        let act_field = actual.schema().field(col_idx).name().clone();
        assert_eq!(
            exp_field, act_field,
            "[{label}] column name mismatch at index {col_idx}"
        );
        let exp_col = expected.column(col_idx);
        let act_col = actual.column(col_idx);
        assert_eq!(
            exp_col.as_ref(),
            act_col.as_ref(),
            "[{label}] Arrow value mismatch in column `{exp_field}`"
        );
    }
}

/// Compare two datasets across `count_rows`, `SELECT *`, every listed projection, and optional `take`.
async fn assert_dataset_parity(
    label: &str,
    flat: &Dataset,
    lsm: &Dataset,
    projections: &[&[&str]],
    take_indices: Option<&[u64]>,
) -> Result<()> {
    let flat_rows = flat.count_rows(None).await?;
    let lsm_rows = lsm.count_rows(None).await?;
    assert_eq!(
        flat_rows, lsm_rows,
        "[{label}] count_rows mismatch: flat={flat_rows}, lsm={lsm_rows}"
    );

    let flat_all = scan_projected_concat(flat, None).await?;
    let lsm_all = scan_projected_concat(lsm, None).await?;
    assert_batches_equal(&format!("{label}::SELECT *"), &flat_all, &lsm_all);

    for proj in projections {
        let flat_p = scan_projected_concat(flat, Some(proj)).await?;
        let lsm_p = scan_projected_concat(lsm, Some(proj)).await?;
        assert_eq!(
            lsm_p.num_rows(),
            flat_rows,
            "[{label}::proj({proj:?})] projected row count {} != count_rows {}",
            lsm_p.num_rows(),
            flat_rows
        );
        assert_batches_equal(&format!("{label}::proj({proj:?})"), &flat_p, &lsm_p);
    }

    if let Some(indices) = take_indices {
        if !indices.is_empty() && flat_rows > 0 {
            let valid_indices: Vec<u64> = indices
                .iter()
                .copied()
                .filter(|&i| (i as usize) < flat_rows)
                .collect();
            if !valid_indices.is_empty() {
                let flat_take = flat.take(&valid_indices, flat.schema().clone()).await?;
                let lsm_take = lsm.take(&valid_indices, lsm.schema().clone()).await?;
                assert_batches_equal(&format!("{label}::take(*)"), &flat_take, &lsm_take);

                if let Some(first_proj) = projections.first() {
                    let flat_proj_schema = flat.schema().project(first_proj)?;
                    let lsm_proj_schema = lsm.schema().project(first_proj)?;
                    let flat_tp = flat.take(&valid_indices, flat_proj_schema).await?;
                    let lsm_tp = lsm.take(&valid_indices, lsm_proj_schema).await?;
                    assert_batches_equal(
                        &format!("{label}::take({first_proj:?})"),
                        &flat_tp,
                        &lsm_tp,
                    );
                }
            }
        }
    }

    Ok(())
}

/// Extract the `field_id`s for a set of top-level column names from a `Dataset`.
fn field_ids_for(ds: &Dataset, cols: &[&str]) -> Vec<i32> {
    let mut ids = Vec::new();
    for name in cols {
        let field = ds
            .schema()
            .field(name)
            .unwrap_or_else(|| panic!("column `{name}` not found in schema"));
        ids.push(field.id);
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Helper to create paired Flat and 2D LSM datasets at identical starting states.
struct PairedDatasets {
    _tmp: tempfile::TempDir,
    #[allow(dead_code)]
    flat_uri: String,
    lsm_uri: String,
    flat: Dataset,
    lsm: Dataset,
    lsm_cfg: LsmConfig,
}

impl PairedDatasets {
    async fn new(
        num_frags: usize,
        rows_per_frag: usize,
        leaf_entries: usize,
        sst_leaves: usize,
    ) -> Result<Self> {
        let tmp = tempdir()?;
        let flat_uri = tmp.path().join("flat.lance").to_str().unwrap().to_string();
        let lsm_uri = tmp.path().join("lsm.lance").to_str().unwrap().to_string();
        let flat = create_base_dataset(&flat_uri, num_frags, rows_per_frag).await?;
        let mut lsm = create_base_dataset(&lsm_uri, num_frags, rows_per_frag).await?;
        let lsm_cfg = compat_2d::lsm_2d_config(leaf_entries, sst_leaves);
        lsm.upgrade_manifest_to_lsm(Some(lsm_cfg.clone())).await?;
        assert!(lsm.is_manifest_lsm());
        Ok(Self {
            _tmp: tmp,
            flat_uri,
            lsm_uri,
            flat,
            lsm,
            lsm_cfg,
        })
    }

    async fn add_group(&mut self, cols: &[&str], seed: u32) -> Result<()> {
        add_embedding_group(&mut self.flat, cols, seed).await?;
        add_embedding_group(&mut self.lsm, cols, seed).await?;
        Ok(())
    }

    async fn consolidate_lsm(&mut self) -> Result<bool> {
        compat_2d::consolidate_full_drain(&mut self.lsm, &self.lsm_cfg).await
    }

    async fn verify(
        &self,
        label: &str,
        projections: &[&[&str]],
        take_indices: Option<&[u64]>,
    ) -> Result<()> {
        assert_dataset_parity(label, &self.flat, &self.lsm, projections, take_indices).await
    }
}

// ============================================================================
// GROUP 1 — All 6 "What We Already Know" Regression Tests
// ============================================================================

/// Regression #1: Arrow IPC `files: List<Struct>` projection failure avoided.
#[tokio::test]
async fn reg_01_arrow_ipc_files_list_projection_avoided() -> Result<()> {
    let tmp = tempdir()?;
    let uri = tmp.path().join("reg01.lance").to_str().unwrap().to_string();
    let num_frags = 16;
    let rows_per_frag = 4;
    let num_groups = 128;

    let mut ds = create_wide_multi_file_dataset(&uri, num_frags, rows_per_frag, num_groups).await?;
    let expected_narrow = scan_projected_concat(&ds, Some(&["image", "label"])).await?;
    let expected_emb42 = scan_projected_concat(&ds, Some(&["emb_42"])).await?;

    let cfg = compat_2d::lsm_adaptive_2d_default(8, 2);
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
    compat_2d::consolidate_full_drain(&mut ds, &cfg).await?;

    let narrow_fids = field_ids_for(&ds, &["image", "label"]);
    let narrow_fid_set: BTreeSet<i32> = narrow_fids.iter().copied().collect();

    // 1. Cold narrow projection at the storage boundary (`LsmManifestReader`)
    let cold_narrow = open_cold(&uri).await?;
    let store_narrow = cold_narrow.object_store(None).await?;
    let _ = store_narrow.io_stats_incremental();
    let projected_frags =
        compat_2d::resolve_projected_fragments(&cold_narrow, Some(&narrow_fids)).await?;
    let narrow_stats = store_narrow.io_stats_incremental();
    let narrow_io = compat_2d::classify_io(&cold_narrow, &narrow_stats, Some(&narrow_fids)).await?;

    assert_eq!(projected_frags.len(), num_frags);
    for frag in &projected_frags {
        assert!(
            !frag.files.is_empty(),
            "fragment {} must retain the file covering (image, label)",
            frag.id
        );
        for df in &frag.files {
            assert!(
                df.fields.iter().any(|fid| narrow_fid_set.contains(fid)),
                "unrelated DataFile {:?} (fields={:?}) leaked into narrow projection {:?}",
                df.path,
                df.fields,
                narrow_fids
            );
        }
        assert_eq!(
            frag.files.len(),
            1,
            "expected only 1 DataFile per fragment for (image, label), got {}",
            frag.files.len()
        );
    }

    assert_eq!(
        narrow_io.unrelated_field_group_bytes, 0,
        "narrow (image, label) projection must read 0 unrelated field-group bytes, got {}B ({narrow_io:?})",
        narrow_io.unrelated_field_group_bytes
    );

    // 2. Cold full-scan metadata resolution for direct byte comparison
    let cold_full = open_cold(&uri).await?;
    let store_full = cold_full.object_store(None).await?;
    let _ = store_full.io_stats_incremental();
    let full_frags = compat_2d::resolve_projected_fragments(&cold_full, None).await?;
    let full_stats = store_full.io_stats_incremental();
    let full_io = compat_2d::classify_io(&cold_full, &full_stats, None).await?;

    assert_eq!(full_frags.len(), num_frags);
    assert_eq!(full_frags[0].files.len(), num_groups + 1);
    let narrow_sst_bytes = compat_2d::sst_meta_bytes(&narrow_io);
    let full_sst_bytes = compat_2d::sst_meta_bytes(&full_io);
    assert!(
        narrow_sst_bytes * 4 < full_sst_bytes,
        "expected narrow SST metadata bytes ({narrow_sst_bytes}) << full-scan SST metadata bytes ({full_sst_bytes}) at D={}",
        num_groups + 1
    );

    // 3. End-to-end real Dataset scans match exact Arrow ground truth AND avoid unrelated field groups!
    let cold_scan = open_cold(&uri).await?;
    let store_scan = cold_scan.object_store(None).await?;
    let _ = store_scan.io_stats_incremental();
    let got_narrow = scan_projected_concat(&cold_scan, Some(&["image", "label"])).await?;
    let scan_stats = store_scan.io_stats_incremental();
    let scan_io = compat_2d::classify_io(&cold_scan, &scan_stats, Some(&narrow_fids)).await?;
    assert_batches_equal("reg_01::narrow", &expected_narrow, &got_narrow);
    assert_eq!(
        scan_io.unrelated_field_group_bytes, 0,
        "end-to-end Dataset::scan().project([image, label]) read {}B of unrelated field groups! ({scan_io:?})",
        scan_io.unrelated_field_group_bytes
    );

    let got_emb42 = scan_projected_concat(&cold_scan, Some(&["emb_42"])).await?;
    assert_batches_equal("reg_01::emb_42", &expected_emb42, &got_emb42);
    Ok(())
}

/// Regression #2: Narrow read reduction (>5x-10x vs monolithic L2 at D=100..1000) AND
/// full-scan (`SELECT *`) retains 1 contiguous packed GET per pack with bounded size overhead
/// (much lower than the old +17% overhead).
#[tokio::test]
async fn reg_02_narrow_vs_full_scan_overhead_bound() -> Result<()> {
    let tmp = tempdir()?;
    let mono_uri = tmp
        .path()
        .join("reg02_mono.lance")
        .to_str()
        .unwrap()
        .to_string();
    let two_d_uri = tmp
        .path()
        .join("reg02_2d.lance")
        .to_str()
        .unwrap()
        .to_string();
    let num_frags = 16;
    let rows_per_frag = 4;
    let num_groups = 200; // D = 201 physical files/fragment (within D=100..1000)

    let mut mono_ds =
        create_wide_multi_file_dataset(&mono_uri, num_frags, rows_per_frag, num_groups).await?;
    let mut two_d_ds =
        create_wide_multi_file_dataset(&two_d_uri, num_frags, rows_per_frag, num_groups).await?;

    let mono_cfg = compat_2d::lsm_monolithic_config(16, 1);
    let two_d_cfg = compat_2d::lsm_adaptive_2d_default(16, 1);
    mono_ds
        .upgrade_manifest_to_lsm(Some(mono_cfg.clone()))
        .await?;
    compat_2d::consolidate_full_drain(&mut mono_ds, &mono_cfg).await?;

    two_d_ds
        .upgrade_manifest_to_lsm(Some(two_d_cfg.clone()))
        .await?;
    compat_2d::consolidate_full_drain(&mut two_d_ds, &two_d_cfg).await?;

    let narrow_fids = field_ids_for(&two_d_ds, &["image", "label"]);

    // Measure monolithic (Candidate A) narrow read metadata bytes
    let mono_cold = open_cold(&mono_uri).await?;
    let mono_store = mono_cold.object_store(None).await?;
    let _ = mono_store.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&mono_cold, Some(&narrow_fids)).await?;
    let mono_narrow_stats = mono_store.io_stats_incremental();
    let mono_narrow_io =
        compat_2d::classify_io(&mono_cold, &mono_narrow_stats, Some(&narrow_fids)).await?;

    // Measure 2D narrow read metadata bytes
    let two_d_cold_narrow = open_cold(&two_d_uri).await?;
    let two_d_store_narrow = two_d_cold_narrow.object_store(None).await?;
    let _ = two_d_store_narrow.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&two_d_cold_narrow, Some(&narrow_fids)).await?;
    let two_d_narrow_stats = two_d_store_narrow.io_stats_incremental();
    let two_d_narrow_io =
        compat_2d::classify_io(&two_d_cold_narrow, &two_d_narrow_stats, Some(&narrow_fids)).await?;

    // Measure monolithic full-scan metadata bytes
    let mono_cold_full = open_cold(&mono_uri).await?;
    let mono_store_full = mono_cold_full.object_store(None).await?;
    let _ = mono_store_full.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&mono_cold_full, None).await?;
    let mono_full_stats = mono_store_full.io_stats_incremental();
    let mono_full_io = compat_2d::classify_io(&mono_cold_full, &mono_full_stats, None).await?;

    // Measure 2D full-scan metadata bytes & SST GET count
    let two_d_cold_full = open_cold(&two_d_uri).await?;
    let two_d_store_full = two_d_cold_full.object_store(None).await?;
    let _ = two_d_store_full.io_stats_incremental();
    let full_frags = compat_2d::resolve_projected_fragments(&two_d_cold_full, None).await?;
    let two_d_full_stats = two_d_store_full.io_stats_incremental();
    let two_d_full_io = compat_2d::classify_io(&two_d_cold_full, &two_d_full_stats, None).await?;

    assert_eq!(full_frags.len(), num_frags);

    let mono_narrow_bytes = compat_2d::sst_meta_bytes(&mono_narrow_io);
    let two_d_narrow_bytes = compat_2d::sst_meta_bytes(&two_d_narrow_io);
    let mono_full_bytes = compat_2d::sst_meta_bytes(&mono_full_io);
    let two_d_full_bytes = compat_2d::sst_meta_bytes(&two_d_full_io);
    let two_d_full_sst_gets = compat_2d::sst_get_count(&two_d_full_stats);

    // Narrow read reduction >= 5x vs monolithic L2
    let narrow_speedup = mono_narrow_bytes.max(1) as f64 / two_d_narrow_bytes.max(1) as f64;
    assert!(
        narrow_speedup >= 5.0,
        "expected >= 5x narrow SST byte reduction at D={}, got {:.2}x (mono={}B, 2d={}B)",
        num_groups + 1,
        narrow_speedup,
        mono_narrow_bytes,
        two_d_narrow_bytes
    );

    // Full scan size overhead must stay well below the old +17% regression (< 12% bound)
    let overhead_ratio = two_d_full_bytes as f64 / mono_full_bytes.max(1) as f64;
    assert!(
        overhead_ratio <= 1.12,
        "expected 2D full-scan SST bytes within +12% of monolithic (old bug was +17%), got {:.3}x (2d={}B, mono={}B)",
        overhead_ratio,
        two_d_full_bytes,
        mono_full_bytes
    );

    // Full scan retains 1 contiguous packed GET per pack
    assert!(
        two_d_full_sst_gets <= 2,
        "expected O(1) packed SST GET for 1-pack full scan, got {two_d_full_sst_gets} SST GETs"
    );
    Ok(())
}

/// Regression #3: Canonical packing GET count bound.
#[tokio::test]
async fn reg_03_canonical_packing_get_count_bound() -> Result<()> {
    let tmp = tempdir()?;
    let uri = tmp.path().join("reg03.lance").to_str().unwrap().to_string();
    // 32 fragments, leaf_entries=4, sst_leaves=4 -> 8 leaves across 2 packs, × 64 groups = 512 cells
    let num_frags = 32;
    let rows_per_frag = 2;
    let num_groups = 64;

    let mut ds = create_wide_multi_file_dataset(&uri, num_frags, rows_per_frag, num_groups).await?;
    let expected_all = scan_projected_concat(&ds, None).await?;

    let cfg = compat_2d::lsm_adaptive_2d_default(4, 4);
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
    compat_2d::consolidate_full_drain(&mut ds, &cfg).await?;

    let sb = ds
        .lsm_reader()
        .load_superblock(ds.manifest())
        .await?
        .superblock;
    let root = sb.frag_root.as_ref().expect("frag_root present");
    let num_packs = root.l2_packs.len();
    let num_leaves = root.l2_leaves.len();
    assert!(
        num_packs >= 2 && num_leaves >= 8,
        "expected multi-pack (>=2) and multi-leaf (>=8), got packs={num_packs}, leaves={num_leaves}"
    );

    // Cold full scan: SST GETs must be O(packs), NOT O(leaves * groups)
    let cold = open_cold(&uri).await?;
    let store = cold.object_store(None).await?;
    let _ = store.io_stats_incremental();
    let full_frags = compat_2d::resolve_projected_fragments(&cold, None).await?;
    let full_stats = store.io_stats_incremental();
    let sst_gets = compat_2d::sst_get_count(&full_stats);

    assert_eq!(full_frags.len(), num_frags);
    let max_allowed_sst_gets = (num_packs as u64) * 2;
    assert!(
        sst_gets <= max_allowed_sst_gets,
        "canonical packing violated! packs={num_packs}, leaves={num_leaves}, groups={num_groups}, \
         expected <= {max_allowed_sst_gets} SST GETs, got {sst_gets}"
    );

    let got_all = scan_projected_concat(&cold, None).await?;
    assert_batches_equal("reg_03::full_scan", &expected_all, &got_all);
    Ok(())
}

/// Regression #4: No footer-discovery narrow-read regression (90x RTT / GET blowup).
#[tokio::test]
async fn reg_04_no_footer_discovery_narrow_regression() -> Result<()> {
    let tmp = tempdir()?;
    let uri = tmp.path().join("reg04.lance").to_str().unwrap().to_string();
    let num_frags = 24;
    let rows_per_frag = 2;
    let num_groups = 64;

    let mut ds = create_wide_multi_file_dataset(&uri, num_frags, rows_per_frag, num_groups).await?;
    let cfg = compat_2d::lsm_adaptive_2d_default(4, 2); // 6 leaves across 3 packs
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
    compat_2d::consolidate_full_drain(&mut ds, &cfg).await?;

    let sb = ds
        .lsm_reader()
        .load_superblock(ds.manifest())
        .await?
        .superblock;
    let num_packs = sb.frag_root.as_ref().unwrap().l2_packs.len() as u64;
    assert!(num_packs >= 3, "expected >= 3 packs, got {num_packs}");

    let narrow_fids = field_ids_for(&ds, &["image", "label"]);
    let interior_fids = field_ids_for(&ds, &["emb_31"]);

    // 1. Cold narrow read on brand-new Session
    let session = Arc::new(Session::default());
    let cold_ds = open_with_session(&uri, Arc::clone(&session)).await?;
    let store = cold_ds.object_store(None).await?;
    let _ = store.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&cold_ds, Some(&narrow_fids)).await?;
    let cold_stats = store.io_stats_incremental();
    let cold_io = compat_2d::classify_io(&cold_ds, &cold_stats, Some(&narrow_fids)).await?;
    let cold_sst_gets = compat_2d::sst_get_count(&cold_stats);

    assert_eq!(
        cold_io.footer_gets, 0,
        "cold narrow read must trigger 0 footer-discovery GETs, got {}",
        cold_io.footer_gets
    );
    assert_eq!(
        cold_io.validation_bytes, 0,
        "cold narrow read must trigger 0 whole-pack validation bytes (independent dict_hash), got {}",
        cold_io.validation_bytes
    );
    assert!(
        cold_sst_gets <= num_packs * 4 + 2,
        "cold narrow read SST GET blowup: packs={num_packs}, got {cold_sst_gets} SST GETs"
    );
    assert!(
        cold_io.num_stages <= 6,
        "cold narrow read serial stage (RTT) blowup: packs={num_packs}, got {} stages",
        cold_io.num_stages
    );

    // 2. Warm narrow read on SAME Session -> 0 SST GETs (100% SstCache hit!)
    let _ = store.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&cold_ds, Some(&narrow_fids)).await?;
    let warm_stats = store.io_stats_incremental();
    let warm_sst_gets = compat_2d::sst_get_count(&warm_stats);
    assert_eq!(
        warm_sst_gets, 0,
        "warm narrow read should hit SstCache with 0 SST GETs, got {warm_sst_gets}"
    );

    // 3. Cold interior embedding read (`SELECT emb_31`) on brand-new Session -> also bounded!
    let cold_interior = open_cold(&uri).await?;
    let store_int = cold_interior.object_store(None).await?;
    let _ = store_int.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&cold_interior, Some(&interior_fids)).await?;
    let int_stats = store_int.io_stats_incremental();
    let int_io = compat_2d::classify_io(&cold_interior, &int_stats, Some(&interior_fids)).await?;
    let int_sst_gets = compat_2d::sst_get_count(&int_stats);
    assert_eq!(
        int_io.footer_gets, 0,
        "cold interior read must trigger 0 footer-discovery GETs, got {}",
        int_io.footer_gets
    );
    assert!(
        int_sst_gets <= num_packs * 4 + 2,
        "cold interior narrow read SST GET blowup: packs={num_packs}, got {int_sst_gets} SST GETs"
    );
    assert!(
        int_io.num_stages <= 6,
        "cold interior narrow read stage blowup: packs={num_packs}, got {} stages",
        int_io.num_stages
    );
    Ok(())
}

/// Regression #5: `+1` column (and `+64` columns) preserves consolidation!
#[tokio::test]
async fn reg_05_plus_one_column_preserves_consolidation() -> Result<()> {
    let tmp = tempdir()?;
    let uri = tmp.path().join("reg05.lance").to_str().unwrap().to_string();
    let num_frags = 8;
    let rows_per_frag = 4;
    let initial_groups = 32;

    let mut ds =
        create_wide_multi_file_dataset(&uri, num_frags, rows_per_frag, initial_groups).await?;
    let expected_narrow = scan_projected_concat(&ds, Some(&["image", "label"])).await?;

    let cfg = compat_2d::lsm_adaptive_2d_default(4, 2);
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
    compat_2d::consolidate_full_drain(&mut ds, &cfg).await?;

    let narrow_fids = field_ids_for(&ds, &["image", "label"]);

    // Baseline: cold & warm `SELECT image, label` on fully consolidated table
    let warm_session = Arc::new(Session::default());
    let base_warm_ds = open_with_session(&uri, Arc::clone(&warm_session)).await?;
    let base_store = base_warm_ds.object_store(None).await?;
    let _ = base_store.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&base_warm_ds, Some(&narrow_fids)).await?;
    let base_cold_stats = base_store.io_stats_incremental();
    let base_cold_io =
        compat_2d::classify_io(&base_warm_ds, &base_cold_stats, Some(&narrow_fids)).await?;
    let base_cold_gets = compat_2d::sst_get_count(&base_cold_stats);
    let base_cold_bytes = compat_2d::sst_meta_bytes(&base_cold_io);

    // Confirm warm hit before +1
    let _ = base_store.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&base_warm_ds, Some(&narrow_fids)).await?;
    assert_eq!(compat_2d::sst_get_count(&base_store.io_stats_incremental()), 0);

    // --- Stage A: Add EXACTLY 1 more embedding group ---
    add_embedding_group(&mut ds, &["emb_plus_1"], 1001).await?;

    // Warm reader (reopening latest on SAME session) must STILL hit cached RowSpine + (image, label)!
    let after_1_warm_ds = open_with_session(&uri, Arc::clone(&warm_session)).await?;
    let store_1_warm = after_1_warm_ds.object_store(None).await?;
    let _ = store_1_warm.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&after_1_warm_ds, Some(&narrow_fids)).await?;
    let plus1_warm_gets = compat_2d::sst_get_count(&store_1_warm.io_stats_incremental());
    assert_eq!(
        plus1_warm_gets, 0,
        "+1 unrelated column invalidated cached (image, label) SST blocks! warm SST GETs={plus1_warm_gets}"
    );

    // Cold reader after +1 column must NOT read more SST GETs or bytes than consolidated baseline!
    let after_1_cold = open_cold(&uri).await?;
    let store_1_cold = after_1_cold.object_store(None).await?;
    let _ = store_1_cold.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&after_1_cold, Some(&narrow_fids)).await?;
    let plus1_cold_stats = store_1_cold.io_stats_incremental();
    let plus1_cold_io =
        compat_2d::classify_io(&after_1_cold, &plus1_cold_stats, Some(&narrow_fids)).await?;
    let plus1_cold_gets = compat_2d::sst_get_count(&plus1_cold_stats);
    let plus1_cold_bytes = compat_2d::sst_meta_bytes(&plus1_cold_io);
    assert_eq!(
        plus1_cold_gets, base_cold_gets,
        "+1 unrelated column increased cold narrow SST GETs: base={base_cold_gets}, after_+1={plus1_cold_gets}"
    );
    assert_eq!(
        plus1_cold_bytes, base_cold_bytes,
        "+1 unrelated column increased cold narrow SST bytes: base={base_cold_bytes}, after_+1={plus1_cold_bytes}"
    );

    // --- Stage B: Add +64 more embedding groups ---
    for k in 0..64u32 {
        let name = format!("emb_extra_{k}");
        add_embedding_group(&mut ds, &[name.as_str()], 2000 + k).await?;
    }

    // Warm reader on SAME session must STILL hit cache with 0 SST GETs for (image, label)!
    let after_64_warm_ds = open_with_session(&uri, Arc::clone(&warm_session)).await?;
    let store_64_warm = after_64_warm_ds.object_store(None).await?;
    let _ = store_64_warm.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&after_64_warm_ds, Some(&narrow_fids)).await?;
    let plus64_warm_gets = compat_2d::sst_get_count(&store_64_warm.io_stats_incremental());
    assert_eq!(
        plus64_warm_gets, 0,
        "+64 unrelated columns invalidated cached (image, label) SST blocks! warm SST GETs={plus64_warm_gets}"
    );

    // Cold reader after +64 columns must STILL have flat SST GETs & bytes for (image, label)!
    let after_64_cold = open_cold(&uri).await?;
    let store_64_cold = after_64_cold.object_store(None).await?;
    let _ = store_64_cold.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&after_64_cold, Some(&narrow_fids)).await?;
    let plus64_cold_stats = store_64_cold.io_stats_incremental();
    let plus64_cold_io =
        compat_2d::classify_io(&after_64_cold, &plus64_cold_stats, Some(&narrow_fids)).await?;
    let plus64_cold_gets = compat_2d::sst_get_count(&plus64_cold_stats);
    let plus64_cold_bytes = compat_2d::sst_meta_bytes(&plus64_cold_io);
    assert_eq!(
        plus64_cold_gets, base_cold_gets,
        "+64 unrelated columns eroded cold narrow SST GETs: base={base_cold_gets}, after_+64={plus64_cold_gets}"
    );
    assert_eq!(
        plus64_cold_bytes, base_cold_bytes,
        "+64 unrelated columns eroded cold narrow SST bytes: base={base_cold_bytes}, after_+64={plus64_cold_bytes}"
    );

    // --- Stage C: Incremental partial consolidation of the +65 new groups must STILL preserve cached (image, label)! ---
    compat_2d::consolidate_partial_fg(&mut ds, &cfg).await?;
    let after_inc_warm = open_with_session(&uri, Arc::clone(&warm_session)).await?;
    let store_inc_warm = after_inc_warm.object_store(None).await?;
    let _ = store_inc_warm.io_stats_incremental();
    let _ = compat_2d::resolve_projected_fragments(&after_inc_warm, Some(&narrow_fids)).await?;
    let inc_warm_gets = compat_2d::sst_get_count(&store_inc_warm.io_stats_incremental());
    assert_eq!(
        inc_warm_gets, 0,
        "incremental field-group consolidation invalidated cached (image, label) packs! warm SST GETs={inc_warm_gets}"
    );

    // End-to-end values for both original (image, label) and newly added columns are exact!
    let after_inc_cold = open_cold(&uri).await?;
    let got_narrow = scan_projected_concat(&after_inc_cold, Some(&["image", "label"])).await?;
    assert_batches_equal("reg_05::narrow_after_+65", &expected_narrow, &got_narrow);
    let got_new = scan_projected_concat(
        &after_inc_cold,
        Some(&["id", "emb_plus_1", "emb_extra_63"]),
    )
    .await?;
    assert_eq!(got_new.num_rows(), num_frags * rows_per_frag);
    assert_eq!(
        got_new.column_by_name("emb_plus_1").unwrap().null_count(),
        0
    );
    assert_eq!(
        got_new.column_by_name("emb_extra_63").unwrap().null_count(),
        0
    );
    Ok(())
}

/// Regression #6: Projection-independent row counts & exact Arrow parity.
#[tokio::test]
async fn reg_06_projection_independent_row_counts() -> Result<()> {
    let tmp = tempdir()?;
    let flat_uri = tmp
        .path()
        .join("reg06_flat.lance")
        .to_str()
        .unwrap()
        .to_string();
    let lsm_uri = tmp
        .path()
        .join("reg06_lsm.lance")
        .to_str()
        .unwrap()
        .to_string();

    // Start with 100 embedding groups (emb_0..emb_99) across 6 fragments × 5 rows = 30 rows
    let mut flat = create_wide_multi_file_dataset(&flat_uri, 6, 5, 100).await?;
    let mut lsm = create_wide_multi_file_dataset(&lsm_uri, 6, 5, 100).await?;
    let lsm_cfg = compat_2d::lsm_2d_config(2, 2);
    lsm.upgrade_manifest_to_lsm(Some(lsm_cfg.clone())).await?;

    // 1. Delete rows across fragments AND tombstone entire fragment 2 (ids 10..15)
    let del_pred = "id IN (0, 3, 7, 10, 11, 12, 13, 14, 29)";
    flat.delete(del_pred).await?;
    lsm.delete(del_pred).await?;

    // 2. Add an all-null column (zero physical DataFiles)
    let null_schema = Arc::new(ArrowSchema::new(vec![emb_field(
        "all_null_emb",
        EMB_DIM,
        true,
    )]));
    flat.add_columns(
        NewColumnTransform::AllNulls(Arc::clone(&null_schema)),
        None,
        None,
    )
    .await?;
    lsm.add_columns(
        NewColumnTransform::AllNulls(Arc::clone(&null_schema)),
        None,
        None,
    )
    .await?;

    // 3. Add a sparse column (all-null on existing fragments, populated ONLY on newly appended fragments!)
    let sparse_schema = Arc::new(ArrowSchema::new(vec![emb_field(
        "sparse_emb",
        EMB_DIM,
        true,
    )]));
    flat.add_columns(
        NewColumnTransform::AllNulls(Arc::clone(&sparse_schema)),
        None,
        None,
    )
    .await?;
    lsm.add_columns(
        NewColumnTransform::AllNulls(Arc::clone(&sparse_schema)),
        None,
        None,
    )
    .await?;

    // Append 2 new fragments carrying non-null values for `sparse_emb` (and all other columns)
    let append_batch = {
        let base = make_base_batch(30, 10)?;
        let ids: Vec<i64> = (30..40).collect();
        let mut fields: Vec<ArrowField> = base
            .schema()
            .fields()
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let mut cols: Vec<ArrayRef> = base.columns().to_vec();
        for g in 0..100 {
            fields.push(emb_field(&format!("emb_{g}"), EMB_DIM, true));
            cols.push(build_emb_array(&ids, g as u32 + 1, 0, EMB_DIM)?);
        }
        fields.push(emb_field("all_null_emb", EMB_DIM, true));
        cols.push(arrow_array::new_null_array(
            emb_field("all_null_emb", EMB_DIM, true).data_type(),
            10,
        ));
        fields.push(emb_field("sparse_emb", EMB_DIM, true));
        cols.push(build_emb_array(&ids, 777, 0, EMB_DIM)?);
        RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?
    };
    let append_schema = append_batch.schema();
    flat.append(
        RecordBatchIterator::new([Ok(append_batch.clone())], Arc::clone(&append_schema)),
        Some(WriteParams {
            max_rows_per_file: 5,
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await?;
    lsm.append(
        RecordBatchIterator::new([Ok(append_batch)], append_schema),
        Some(WriteParams {
            max_rows_per_file: 5,
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await?;

    // 4. Partial backfill: replace `emb_99` on ONLY fragment 0
    for ds in [&mut flat, &mut lsm] {
        let frag0 = ds
            .resolve_fragments()
            .await?
            .iter()
            .find(|f| f.id == 0)
            .cloned()
            .unwrap();
        let phys_rows = frag0.physical_rows.unwrap();
        let ids: Vec<i64> = (0..phys_rows as i64).collect();
        let arr = build_emb_array(&ids, 9999, 0, EMB_DIM)?;
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![emb_field("emb_99", EMB_DIM, true)])),
            vec![arr],
        )?;
        let grp = FileFragment::new(Arc::new(ds.clone()), frag0)
            .write_columns(
                stream::iter([Ok(batch)]),
                &ds.schema().project(&["emb_99"])?,
            )
            .await?;
        *ds = Dataset::commit(
            Arc::new(ds.clone()),
            Operation::DataReplacement {
                replacements: vec![grp],
                data_change: true,
            },
            Some(ds.version_id()),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await?;
    }

    let projections: &[&[&str]] = &[
        &["image", "label"],
        &["emb_0"],
        &["emb_99"],
        &["all_null_emb"],
        &["sparse_emb"],
        &["image", "label", "sparse_emb"],
    ];

    assert_dataset_parity(
        "reg_06::pre_consolidate",
        &flat,
        &lsm,
        projections,
        Some(&[0, 5, 15, 25, 30]),
    )
    .await?;

    compat_2d::consolidate_full_drain(&mut lsm, &lsm_cfg).await?;
    let lsm_cold = open_cold(&lsm_uri).await?;
    assert_dataset_parity(
        "reg_06::post_consolidate_cold",
        &flat,
        &lsm_cold,
        projections,
        Some(&[0, 5, 15, 25, 30]),
    )
    .await?;
    Ok(())
}

// ============================================================================
// GROUP 2 — Full Correctness Edge-Case Matrix (All Compared Against Flat!)
// ============================================================================

/// Edge Case #7: Dropped and recreated fields (same name, distinct `field_id`).
#[tokio::test]
async fn edge_07_dropped_and_recreated_fields() -> Result<()> {
    let mut pair = PairedDatasets::new(6, 4, 2, 2).await?;
    pair.add_group(&["emb_keep"], 10).await?;
    pair.add_group(&["emb_x"], 100).await?; // old field_id with seed=100
    pair.add_group(&["emb_tail"], 200).await?; // keeps max_field_id strictly above old emb_x
    let old_fid = pair.lsm.schema().field("emb_x").unwrap().id;
    pair.consolidate_lsm().await?;

    pair.flat.drop_columns(&["emb_x"]).await?;
    pair.lsm.drop_columns(&["emb_x"]).await?;
    pair.verify(
        "edge_07::after_drop",
        &[&["image", "label"], &["emb_keep"]],
        Some(&[0, 10, 23]),
    )
    .await?;

    // Recreate `emb_x` with the EXACT SAME NAME (new field_id) and distinct values (seed=555)
    pair.add_group(&["emb_x"], 555).await?;
    let new_fid = pair.lsm.schema().field("emb_x").unwrap().id;
    assert_ne!(
        old_fid, new_fid,
        "recreated column `emb_x` must receive a distinct field_id"
    );

    let projs: &[&[&str]] = &[
        &["emb_x"],
        &["id", "emb_x"],
        &["image", "label"],
        &["emb_keep", "emb_x"],
    ];
    pair.verify(
        "edge_07::recreated_pre_consolidate",
        projs,
        Some(&[0, 7, 15, 23]),
    )
    .await?;

    // Verify projected Fragment.files NEVER includes old_fid's DataFile!
    let lsm_cold = open_cold(&pair.lsm_uri).await?;
    let proj_frags = compat_2d::resolve_projected_fragments(&lsm_cold, Some(&[new_fid])).await?;
    for frag in &proj_frags {
        for df in &frag.files {
            assert!(
                !df.fields.contains(&old_fid),
                "stale dropped field_id {old_fid} leaked into recreated emb_x (new_fid={new_fid})!"
            );
            assert!(
                df.fields.contains(&new_fid),
                "expected only files containing new_fid={new_fid}, got {:?}",
                df.fields
            );
        }
    }

    pair.consolidate_lsm().await?;
    let lsm_cold_post = open_cold(&pair.lsm_uri).await?;
    assert_dataset_parity(
        "edge_07::recreated_post_consolidate",
        &pair.flat,
        &lsm_cold_post,
        projs,
        Some(&[0, 7, 15, 23]),
    )
    .await?;
    Ok(())
}

/// Edge Case #8: Stale backfills (backfill subset -> delete/replace/rewrite -> never resurrected).
#[tokio::test]
async fn edge_08_stale_backfills() -> Result<()> {
    let mut pair = PairedDatasets::new(6, 5, 2, 2).await?;
    pair.add_group(&["emb_0"], 10).await?;
    pair.add_group(&["emb_1"], 20).await?;
    pair.consolidate_lsm().await?;

    // Step 1: Backfill `emb_0` on fragments 0, 1, 2 with seed=111
    for ds in [&mut pair.flat, &mut pair.lsm] {
        let frags = ds.resolve_fragments().await?;
        let mut replacements = Vec::new();
        for fid in [0u64, 1, 2] {
            let frag = frags.iter().find(|f| f.id == fid).cloned().unwrap();
            let start = (fid * 5) as i64;
            let ids: Vec<i64> = (start..start + 5).collect();
            let batch = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![emb_field("emb_0", EMB_DIM, true)])),
                vec![build_emb_array(&ids, 111, 0, EMB_DIM)?],
            )?;
            let grp = FileFragment::new(Arc::new(ds.clone()), frag)
                .write_columns(stream::iter([Ok(batch)]), &ds.schema().project(&["emb_0"])?)
                .await?;
            replacements.push(grp);
        }
        *ds = Dataset::commit(
            Arc::new(ds.clone()),
            Operation::DataReplacement {
                replacements,
                data_change: true,
            },
            Some(ds.version_id()),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await?;
    }

    // Step 2: Delete entire fragment 1 (ids 5..10) and partial rows in fragment 0 (id 0, 2)
    let pred = "id IN (0, 2, 5, 6, 7, 8, 9)";
    pair.flat.delete(pred).await?;
    pair.lsm.delete(pred).await?;

    // Step 3: Replace `emb_0` on fragment 0 AGAIN with seed=222 (superseding seed=111!)
    for ds in [&mut pair.flat, &mut pair.lsm] {
        let frag0 = ds
            .resolve_fragments()
            .await?
            .iter()
            .find(|f| f.id == 0)
            .cloned()
            .unwrap();
        let ids: Vec<i64> = (0..5).collect();
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![emb_field("emb_0", EMB_DIM, true)])),
            vec![build_emb_array(&ids, 222, 0, EMB_DIM)?],
        )?;
        let grp = FileFragment::new(Arc::new(ds.clone()), frag0)
            .write_columns(stream::iter([Ok(batch)]), &ds.schema().project(&["emb_0"])?)
            .await?;
        *ds = Dataset::commit(
            Arc::new(ds.clone()),
            Operation::DataReplacement {
                replacements: vec![grp],
                data_change: true,
            },
            Some(ds.version_id()),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await?;
    }

    let projs: &[&[&str]] = &[
        &["image", "label"],
        &["emb_0"],
        &["emb_1"],
        &["id", "emb_0", "emb_1"],
    ];
    pair.verify(
        "edge_08::after_delete_and_superseding_replace",
        projs,
        Some(&[0, 3, 10, 20]),
    )
    .await?;

    pair.consolidate_lsm().await?;
    let cold = open_cold(&pair.lsm_uri).await?;
    assert_dataset_parity(
        "edge_08::post_consolidate",
        &pair.flat,
        &cold,
        projs,
        Some(&[0, 3, 10, 20]),
    )
    .await?;

    // Step 5: Physical rewrite (compact_files) and re-verify
    let opts = CompactionOptions {
        target_rows_per_fragment: 100,
        materialize_deletions: true,
        ..Default::default()
    };
    compact_files(&mut pair.flat, opts.clone(), None).await?;
    compact_files(&mut pair.lsm, opts, None).await?;
    pair.consolidate_lsm().await?;
    let cold2 = open_cold(&pair.lsm_uri).await?;
    assert_dataset_parity(
        "edge_08::post_rewrite_and_consolidate",
        &pair.flat,
        &cold2,
        projs,
        Some(&[0, 5, 15]),
    )
    .await?;
    Ok(())
}

/// Edge Case #9: Incomplete rewrites (ragged / heterogeneous field coverage across fragments).
#[tokio::test]
async fn edge_09_incomplete_rewrites() -> Result<()> {
    let tmp = tempdir()?;
    let flat_uri = tmp
        .path()
        .join("edge09_flat.lance")
        .to_str()
        .unwrap()
        .to_string();
    let lsm_uri = tmp
        .path()
        .join("edge09_lsm.lance")
        .to_str()
        .unwrap()
        .to_string();

    let make_combined_batch =
        |start: i64, count: usize, seed0: u32, seed1: u32| -> Result<RecordBatch> {
            let base = make_base_batch(start, count)?;
            let ids: Vec<i64> = (start..start + count as i64).collect();
            let mut fields: Vec<ArrowField> = base
                .schema()
                .fields()
                .iter()
                .map(|f| (**f).clone())
                .collect();
            fields.push(emb_field("emb_0", EMB_DIM, true));
            fields.push(emb_field("emb_1", EMB_DIM, true));
            let mut cols = base.columns().to_vec();
            cols.push(build_emb_array(&ids, seed0, 0, EMB_DIM)?);
            cols.push(build_emb_array(&ids, seed1, 1, EMB_DIM)?);
            Ok(RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?)
        };

    let init_batch = make_combined_batch(0, 20, 1, 2)?;
    let init_schema = init_batch.schema();
    let write_params = WriteParams {
        max_rows_per_file: 5, // 4 fragments: 0, 1, 2, 3
        mode: WriteMode::Create,
        ..Default::default()
    };
    let mut flat = Dataset::write(
        RecordBatchIterator::new([Ok(init_batch.clone())], Arc::clone(&init_schema)),
        &flat_uri,
        Some(write_params.clone()),
    )
    .await?;
    let mut lsm = Dataset::write(
        RecordBatchIterator::new([Ok(init_batch)], Arc::clone(&init_schema)),
        &lsm_uri,
        Some(write_params),
    )
    .await?;

    let lsm_cfg = compat_2d::lsm_2d_config(2, 2);
    lsm.upgrade_manifest_to_lsm(Some(lsm_cfg.clone())).await?;

    // Rewrite ONLY fragments 0 and 2 with split `emb_0` files, and fragment 2 with a split `label` file!
    for ds in [&mut flat, &mut lsm] {
        let frags = ds.resolve_fragments().await?;
        let mut replacements = Vec::new();
        for fid in [0u64, 2] {
            let frag = frags.iter().find(|f| f.id == fid).cloned().unwrap();
            let start = (fid * 5) as i64;
            let ids: Vec<i64> = (start..start + 5).collect();
            let b_emb0 = RecordBatch::try_new(
                Arc::new(ArrowSchema::new(vec![emb_field("emb_0", EMB_DIM, true)])),
                vec![build_emb_array(&ids, 88, 0, EMB_DIM)?],
            )?;
            replacements.push(
                FileFragment::new(Arc::new(ds.clone()), frag.clone())
                    .write_columns(
                        stream::iter([Ok(b_emb0)]),
                        &ds.schema().project(&["emb_0"])?,
                    )
                    .await?,
            );
            if fid == 2 {
                let new_labels =
                    Int32Array::from_iter_values(ids.iter().map(|&i| (i + 5000) as i32));
                let b_lbl = RecordBatch::try_new(
                    Arc::new(ArrowSchema::new(vec![ArrowField::new(
                        "label",
                        DataType::Int32,
                        false,
                    )])),
                    vec![Arc::new(new_labels)],
                )?;
                replacements.push(
                    FileFragment::new(Arc::new(ds.clone()), frag)
                        .write_columns(
                            stream::iter([Ok(b_lbl)]),
                            &ds.schema().project(&["label"])?,
                        )
                        .await?,
                );
            }
        }
        *ds = Dataset::commit(
            Arc::new(ds.clone()),
            Operation::DataReplacement {
                replacements,
                data_change: true,
            },
            Some(ds.version_id()),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await?;
    }

    add_embedding_group(&mut flat, &["emb_2"], 300).await?;
    add_embedding_group(&mut lsm, &["emb_2"], 300).await?;

    let projs: &[&[&str]] = &[
        &["id"],
        &["image", "label"],
        &["label"],
        &["emb_0"],
        &["emb_1"],
        &["emb_2"],
        &["label", "emb_0", "emb_1"],
    ];

    assert_dataset_parity(
        "edge_09::ragged_pre_consolidate",
        &flat,
        &lsm,
        projs,
        Some(&[0, 6, 11, 16]),
    )
    .await?;

    compat_2d::consolidate_full_drain(&mut lsm, &lsm_cfg).await?;
    let cold = open_cold(&lsm_uri).await?;
    assert_dataset_parity(
        "edge_09::ragged_post_consolidate",
        &flat,
        &cold,
        projs,
        Some(&[0, 6, 11, 16]),
    )
    .await?;
    Ok(())
}

/// Edge Case #10: Multi-field shared physical files (zero duplicate `DataFile` entries).
#[tokio::test]
async fn edge_10_multi_field_shared_physical_files() -> Result<()> {
    let mut pair = PairedDatasets::new(6, 4, 2, 2).await?;
    pair.add_group(&["emb_a", "emb_b", "emb_c"], 50).await?;
    pair.add_group(&["emb_solo_0"], 60).await?;
    pair.add_group(&["emb_solo_1"], 70).await?;
    pair.consolidate_lsm().await?;

    let cold = open_cold(&pair.lsm_uri).await?;

    for (proj_label, cols, expected_file_count) in [
        ("label_alone", vec!["label"], 1usize),
        ("emb_b_alone", vec!["emb_b"], 1usize),
        ("emb_b_and_emb_c", vec!["emb_b", "emb_c"], 1usize),
        ("label_emb_b_emb_c", vec!["label", "emb_b", "emb_c"], 2usize),
        (
            "label_emb_b_solo0",
            vec!["label", "emb_b", "emb_solo_0"],
            3usize,
        ),
    ] {
        let fids = field_ids_for(&cold, &cols);
        let frags = compat_2d::resolve_projected_fragments(&cold, Some(&fids)).await?;
        assert_eq!(frags.len(), 6);
        for frag in &frags {
            let unique_paths: BTreeSet<&str> = frag.files.iter().map(|f| f.path.as_str()).collect();
            assert_eq!(
                unique_paths.len(),
                frag.files.len(),
                "[{proj_label}] duplicate DataFile entry in fragment {}: {:?}",
                frag.id,
                frag.files
            );
            assert_eq!(
                frag.files.len(),
                expected_file_count,
                "[{proj_label}] expected {expected_file_count} DataFile(s) in fragment {}, got {:?}",
                frag.id,
                frag.files
            );
        }
    }

    let projs: &[&[&str]] = &[
        &["label"],
        &["image", "label"],
        &["emb_b"],
        &["emb_a", "emb_c"],
        &["label", "emb_b", "emb_solo_0"],
    ];
    assert_dataset_parity(
        "edge_10::shared_files",
        &pair.flat,
        &cold,
        projs,
        Some(&[0, 5, 13, 23]),
    )
    .await?;
    Ok(())
}

/// Edge Case #11: All-null fields & sparse fragments (half of fragments have NO DataFile).
#[tokio::test]
async fn edge_11_all_null_fields_and_sparse_fragments() -> Result<()> {
    let mut pair = PairedDatasets::new(4, 5, 2, 2).await?;
    pair.add_group(&["emb_dense"], 10).await?;

    let all_null_schema = Arc::new(ArrowSchema::new(vec![emb_field(
        "col_all_null",
        EMB_DIM,
        true,
    )]));
    pair.flat
        .add_columns(
            NewColumnTransform::AllNulls(Arc::clone(&all_null_schema)),
            None,
            None,
        )
        .await?;
    pair.lsm
        .add_columns(
            NewColumnTransform::AllNulls(Arc::clone(&all_null_schema)),
            None,
            None,
        )
        .await?;

    let sparse_schema = Arc::new(ArrowSchema::new(vec![emb_field(
        "col_sparse",
        EMB_DIM,
        true,
    )]));
    pair.flat
        .add_columns(
            NewColumnTransform::AllNulls(Arc::clone(&sparse_schema)),
            None,
            None,
        )
        .await?;
    pair.lsm
        .add_columns(
            NewColumnTransform::AllNulls(Arc::clone(&sparse_schema)),
            None,
            None,
        )
        .await?;

    // Append 4 fragments (20 rows, ids 20..40) WITH physical values for `col_sparse`
    let base = make_base_batch(20, 20)?;
    let ids: Vec<i64> = (20..40).collect();
    let mut fields: Vec<ArrowField> = base
        .schema()
        .fields()
        .iter()
        .map(|f| (**f).clone())
        .collect();
    fields.push(emb_field("emb_dense", EMB_DIM, true));
    fields.push(emb_field("col_all_null", EMB_DIM, true));
    fields.push(emb_field("col_sparse", EMB_DIM, true));
    let mut cols = base.columns().to_vec();
    cols.push(build_emb_array(&ids, 10, 0, EMB_DIM)?);
    cols.push(arrow_array::new_null_array(
        emb_field("col_all_null", EMB_DIM, true).data_type(),
        20,
    ));
    cols.push(build_emb_array(&ids, 444, 0, EMB_DIM)?);
    let append_batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?;
    let append_schema = append_batch.schema();

    for ds in [&mut pair.flat, &mut pair.lsm] {
        ds.append(
            RecordBatchIterator::new([Ok(append_batch.clone())], Arc::clone(&append_schema)),
            Some(WriteParams {
                max_rows_per_file: 5,
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await?;
    }

    let projs: &[&[&str]] = &[
        &["col_all_null"],
        &["col_sparse"],
        &["image", "label", "col_all_null"],
        &["image", "label", "col_sparse"],
        &["col_all_null", "col_sparse"],
    ];

    pair.verify("edge_11::pre_consolidate", projs, Some(&[0, 10, 20, 39]))
        .await?;
    pair.consolidate_lsm().await?;
    let cold = open_cold(&pair.lsm_uri).await?;
    assert_dataset_parity(
        "edge_11::post_consolidate",
        &pair.flat,
        &cold,
        projs,
        Some(&[0, 10, 20, 39]),
    )
    .await?;

    let null_batch = scan_projected_concat(&cold, Some(&["col_all_null"])).await?;
    assert_eq!(null_batch.num_rows(), 40);
    assert_eq!(null_batch.column(0).null_count(), 40);
    let sparse_batch = scan_projected_concat(&cold, Some(&["col_sparse"])).await?;
    assert_eq!(sparse_batch.num_rows(), 40);
    assert_eq!(sparse_batch.column(0).null_count(), 20);
    Ok(())
}

/// Edge Case #12: Base IDs (shallow clone / multi-base paths).
#[tokio::test]
async fn edge_12_base_ids_shallow_clone_and_multi_base_paths() -> Result<()> {
    let mut pair = PairedDatasets::new(4, 5, 2, 2).await?;
    for g in 0..8u32 {
        pair.add_group(&[&format!("emb_{g}")], 100 + g).await?;
    }
    pair.consolidate_lsm().await?;

    let flat_clone_uri = pair
        ._tmp
        .path()
        .join("flat_clone.lance")
        .to_str()
        .unwrap()
        .to_string();
    let lsm_clone_uri = pair
        ._tmp
        .path()
        .join("lsm_clone.lance")
        .to_str()
        .unwrap()
        .to_string();

    let flat_v = pair.flat.version_id();
    let lsm_v = pair.lsm.version_id();
    let mut flat_clone = pair
        .flat
        .shallow_clone(&flat_clone_uri, flat_v, None)
        .await?;
    let mut lsm_clone = pair.lsm.shallow_clone(&lsm_clone_uri, lsm_v, None).await?;
    assert!(lsm_clone.is_manifest_lsm());
    assert!(
        !lsm_clone.manifest().base_paths.is_empty(),
        "shallow clone must register source base_paths"
    );

    // Verify `RelativeObjectRef.base_id` survives on the cloned LSM metadata before local mutations!
    let loaded_sb = lsm_clone
        .lsm_reader()
        .load_superblock(lsm_clone.manifest())
        .await?;
    let sb_has_base_id = loaded_sb.effective_base_id.is_some()
        || loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .map(|r| {
                r.l2_packs
                    .iter()
                    .any(|p| p.object.as_ref().and_then(|o| o.base_id).is_some())
            })
            .unwrap_or(false);
    assert!(
        sb_has_base_id,
        "shallow clone LSM metadata must preserve RelativeObjectRef.base_id referencing source base_paths"
    );

    // Add new columns on the clone (local files with base_id=None alongside source files with base_id=Some(..))
    for g in 8..12u32 {
        let name = format!("emb_{g}");
        add_embedding_group(&mut flat_clone, &[name.as_str()], 200 + g).await?;
        add_embedding_group(&mut lsm_clone, &[name.as_str()], 200 + g).await?;
    }

    let frags_pre = compat_2d::resolve_projected_fragments(&lsm_clone, None).await?;
    let has_inherited_base_id = frags_pre
        .iter()
        .flat_map(|f| f.files.iter())
        .any(|df| df.base_id.is_some());
    assert!(
        has_inherited_base_id,
        "inherited DataFiles in shallow clone must preserve base_id=Some(_)"
    );

    let projs: &[&[&str]] = &[
        &["image", "label"],
        &["emb_0"],
        &["emb_7"],
        &["emb_8"],
        &["emb_11"],
        &["image", "emb_3", "emb_10"],
    ];
    assert_dataset_parity(
        "edge_12::clone_pre_consolidate",
        &flat_clone,
        &lsm_clone,
        projs,
        Some(&[0, 9, 19]),
    )
    .await?;

    compat_2d::consolidate_full_drain(&mut lsm_clone, &pair.lsm_cfg).await?;
    let lsm_clone_cold = open_cold(&lsm_clone_uri).await?;
    let frags_post = compat_2d::resolve_projected_fragments(&lsm_clone_cold, None).await?;
    let flat_clone_frags = flat_clone.resolve_fragments().await?;

    for (f_exp, f_act) in flat_clone_frags.iter().zip(frags_post.iter()) {
        assert_eq!(f_exp.id, f_act.id);
        let exp_base_ids: BTreeMap<Vec<i32>, Option<u32>> = f_exp
            .files
            .iter()
            .map(|df| (df.fields.to_vec(), df.base_id))
            .collect();
        let act_base_ids: BTreeMap<Vec<i32>, Option<u32>> = f_act
            .files
            .iter()
            .map(|df| (df.fields.to_vec(), df.base_id))
            .collect();
        assert_eq!(
            exp_base_ids, act_base_ids,
            "DataFile.base_id mismatch after 2D clone consolidation on fragment {}",
            f_exp.id
        );
    }

    assert_dataset_parity(
        "edge_12::clone_post_consolidate_cold",
        &flat_clone,
        &lsm_clone_cold,
        projs,
        Some(&[0, 9, 19]),
    )
    .await?;
    Ok(())
}

/// Edge Case #13: Deletion masks, deletes, replacements & physical rewrites.
#[tokio::test]
async fn edge_13_deletion_masks_deletes_replacements_and_rewrites() -> Result<()> {
    let mut pair = PairedDatasets::new(6, 6, 2, 2).await?;
    for g in 0..12u32 {
        pair.add_group(&[&format!("emb_{g}")], 300 + g).await?;
    }
    pair.consolidate_lsm().await?;

    // 1. Delete scattered rows (deletion masks on frags 0, 1, 3, 5) and tombstone frag 2
    let del1 = "id IN (1, 4, 7, 12, 13, 14, 15, 16, 17, 20, 35)";
    pair.flat.delete(del1).await?;
    pair.lsm.delete(del1).await?;

    let projs: &[&[&str]] = &[
        &["image", "label"],
        &["emb_0"],
        &["emb_7"],
        &["emb_11"],
        &["id", "label", "emb_7"],
    ];
    pair.verify("edge_13::after_delete", projs, Some(&[0, 2, 8, 15, 24]))
        .await?;

    // 2. DataReplacement on fragment 0 (which has a live deletion mask!)
    for ds in [&mut pair.flat, &mut pair.lsm] {
        let frag0 = ds
            .resolve_fragments()
            .await?
            .iter()
            .find(|f| f.id == 0)
            .cloned()
            .unwrap();
        assert!(
            frag0.deletion_file.is_some(),
            "fragment 0 should have deletion mask"
        );
        let phys = frag0.physical_rows.unwrap();
        let ids: Vec<i64> = (0..phys as i64).collect();
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![emb_field("emb_7", EMB_DIM, true)])),
            vec![build_emb_array(&ids, 7777, 0, EMB_DIM)?],
        )?;
        let grp = FileFragment::new(Arc::new(ds.clone()), frag0)
            .write_columns(stream::iter([Ok(batch)]), &ds.schema().project(&["emb_7"])?)
            .await?;
        *ds = Dataset::commit(
            Arc::new(ds.clone()),
            Operation::DataReplacement {
                replacements: vec![grp],
                data_change: true,
            },
            Some(ds.version_id()),
            None,
            None,
            Arc::new(Default::default()),
            false,
        )
        .await?;
    }

    // Verify `take_rows` using explicit RowAddress on live row in fragment 0 (local offset 2 -> id 2)
    let row_addr = u64::from(RowAddress::new_from_parts(0, 2));
    let flat_tr = pair
        .flat
        .take_rows(
            &[row_addr],
            pair.flat.schema().project(&["id", "label", "emb_7"])?,
        )
        .await?;
    let lsm_tr = pair
        .lsm
        .take_rows(
            &[row_addr],
            pair.lsm.schema().project(&["id", "label", "emb_7"])?,
        )
        .await?;
    assert_batches_equal("edge_13::take_rows_masked_frag", &flat_tr, &lsm_tr);

    pair.verify(
        "edge_13::after_masked_replacement",
        projs,
        Some(&[0, 1, 5, 12, 24]),
    )
    .await?;

    // Verify `_rowid` parity on narrow projected scan
    let flat_with_rid: Vec<RecordBatch> = {
        let mut s = pair.flat.scan();
        s.project(&["id", "emb_7"])?.with_row_id();
        s.try_into_stream().await?.try_collect().await?
    };
    let lsm_with_rid: Vec<RecordBatch> = {
        let mut s = pair.lsm.scan();
        s.project(&["id", "emb_7"])?.with_row_id();
        s.try_into_stream().await?.try_collect().await?
    };
    let rid_schema = flat_with_rid[0].schema();
    assert_batches_equal(
        "edge_13::narrow_with_rowid",
        &arrow_select::concat::concat_batches(&rid_schema, &flat_with_rid)?,
        &arrow_select::concat::concat_batches(&rid_schema, &lsm_with_rid)?,
    );

    // 3. Physical fragment rewrite / compaction (`compact_files`) + metadata consolidation
    let opts = CompactionOptions {
        target_rows_per_fragment: 12,
        materialize_deletions: true,
        ..Default::default()
    };
    compact_files(&mut pair.flat, opts.clone(), None).await?;
    compact_files(&mut pair.lsm, opts, None).await?;
    pair.consolidate_lsm().await?;

    let cold = open_cold(&pair.lsm_uri).await?;
    assert_dataset_parity(
        "edge_13::after_compact_files_cold",
        &pair.flat,
        &cold,
        projs,
        Some(&[0, 5, 10, 20]),
    )
    .await?;
    Ok(())
}

/// Edge Case #14: Historical snapshots & cold-cache empty-session worker reopens.
#[tokio::test]
async fn edge_14_historical_snapshots_and_cold_cache_reopens() -> Result<()> {
    let mut pair = PairedDatasets::new(6, 4, 2, 2).await?;

    // Milestone 1: pre-backfill
    let v1_flat = pair.flat.version_id();
    let v1_lsm = pair.lsm.version_id();
    let exp_v1 = scan_projected_concat(&pair.flat, None).await?;

    // Milestone 2: mid-backfill (emb_0..emb_5)
    for g in 0..6u32 {
        pair.add_group(&[&format!("emb_{g}")], 10 + g).await?;
    }
    let v2_flat = pair.flat.version_id();
    let v2_lsm = pair.lsm.version_id();
    let exp_v2 = scan_projected_concat(&pair.flat, None).await?;

    // Milestone 3: post-consolidation (emb_6..emb_11 + FullDrain)
    for g in 6..12u32 {
        pair.add_group(&[&format!("emb_{g}")], 10 + g).await?;
    }
    pair.consolidate_lsm().await?;
    let v3_flat = pair.flat.version_id();
    let v3_lsm = pair.lsm.version_id();
    let exp_v3 = scan_projected_concat(&pair.flat, None).await?;

    // Milestone 4: post-+1 column
    pair.add_group(&["emb_12"], 99).await?;
    let v4_flat = pair.flat.version_id();
    let v4_lsm = pair.lsm.version_id();
    let exp_v4 = scan_projected_concat(&pair.flat, None).await?;

    // Milestone 5: post-delete
    pair.flat.delete("id IN (0, 5, 10, 15)").await?;
    pair.lsm.delete("id IN (0, 5, 10, 15)").await?;
    let v5_flat = pair.flat.version_id();
    let v5_lsm = pair.lsm.version_id();
    let exp_v5 = scan_projected_concat(&pair.flat, None).await?;

    let milestones = [
        (
            "v1_pre_backfill",
            v1_flat,
            v1_lsm,
            &exp_v1,
            vec!["image", "label"],
        ),
        (
            "v2_mid_backfill",
            v2_flat,
            v2_lsm,
            &exp_v2,
            vec!["image", "emb_3"],
        ),
        (
            "v3_post_consolidate",
            v3_flat,
            v3_lsm,
            &exp_v3,
            vec!["image", "emb_9"],
        ),
        (
            "v4_post_plus_one",
            v4_flat,
            v4_lsm,
            &exp_v4,
            vec!["image", "emb_12"],
        ),
        (
            "v5_post_delete",
            v5_flat,
            v5_lsm,
            &exp_v5,
            vec!["image", "emb_0", "emb_12"],
        ),
    ];

    // 1. Cold-cache empty-session worker reopen for every historical version
    for (name, _vf, vl, expected, narrow_cols) in &milestones {
        let cold_latest = open_cold(&pair.lsm_uri).await?;
        let snap = cold_latest.checkout_version(*vl).await?;
        let got_all = scan_projected_concat(&snap, None).await?;
        assert_batches_equal(&format!("edge_14::cold::{name}::*"), expected, &got_all);

        let got_narrow = scan_projected_concat(&snap, Some(narrow_cols.as_slice())).await?;
        let exp_narrow = expected.project(
            &narrow_cols
                .iter()
                .map(|c| expected.schema().index_of(c).unwrap())
                .collect::<Vec<_>>(),
        )?;
        assert_batches_equal(
            &format!("edge_14::cold::{name}::narrow"),
            &exp_narrow,
            &got_narrow,
        );
    }

    // 2. Interleaved jumps on ONE shared Session (zero cross-version cache poisoning!)
    let shared_session = Arc::new(Session::default());
    let shared_base = open_with_session(&pair.lsm_uri, Arc::clone(&shared_session)).await?;
    for &idx in &[4usize, 0, 3, 1, 2, 4, 2, 0] {
        let (name, _vf, vl, expected, narrow_cols) = &milestones[idx];
        let snap = shared_base.checkout_version(*vl).await?;
        let got_narrow = scan_projected_concat(&snap, Some(narrow_cols.as_slice())).await?;
        let exp_narrow = expected.project(
            &narrow_cols
                .iter()
                .map(|c| expected.schema().index_of(c).unwrap())
                .collect::<Vec<_>>(),
        )?;
        assert_batches_equal(
            &format!("edge_14::shared_interleaved::{name}"),
            &exp_narrow,
            &got_narrow,
        );
        let got_all = scan_projected_concat(&snap, None).await?;
        assert_batches_equal(
            &format!("edge_14::shared_interleaved::{name}::*"),
            expected,
            &got_all,
        );
    }
    Ok(())
}

/// Edge Case #15: Byte-budgeted `SstCache` & bounded decode size enforcement (`MAX_LEAF_BUFFER_BYTES`).
#[tokio::test]
async fn edge_15_byte_budgeted_cache_and_bounded_decode_enforcement() -> Result<()> {
    // Part A: Byte-budgeted SstCache under wide multi-pack 2D reads
    let tmp = tempdir()?;
    let uri = tmp.path().join("edge15.lance").to_str().unwrap().to_string();
    let mut ds = create_wide_multi_file_dataset(&uri, 24, 4, 64).await?;
    let cfg = compat_2d::lsm_2d_config(4, 2); // 3 packs × 6 leaves × 64 groups
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
    compat_2d::consolidate_full_drain(&mut ds, &cfg).await?;

    // Tightly byte-budgeted SstCache (64 KiB total -> 32 KiB leaf budget)
    let tiny_cache = Arc::new(SstCache::with_capacity(64 * 1024));
    let (store, base) = ObjectStore::from_uri(&uri).await?;
    let reader = LsmManifestReader::with_cache(store, base, Arc::clone(&tiny_cache));

    let all_frags = reader.resolve_all_fragments(ds.manifest()).await?;
    assert_eq!(all_frags.len(), 24);
    for fid in [0u64, 7, 15, 23] {
        let f = reader.lookup_fragment(ds.manifest(), fid).await?.unwrap();
        assert_eq!(f.id, fid);
        assert_eq!(f.files.len(), 65);
    }
    assert!(
        tiny_cache.leaf_page_len() <= 64,
        "expected bounded SstCache eviction under 64 KiB budget, got {} cached leaf pages",
        tiny_cache.leaf_page_len()
    );

    // Part B: Bounded decode size enforcement (`MAX_LEAF_BUFFER_BYTES = 64 MiB`)
    const MAX_LEAF_BUFFER_BYTES: usize = 64 * 1024 * 1024;
    let mut raw = encode_frag_delta_leaf_ipc(&[pb::LsmFragDeltaAction::default()])?;
    let batch_off = 8 + u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
    let body_off = batch_off
        + 8
        + u32::from_le_bytes(raw[batch_off + 4..batch_off + 8].try_into().unwrap()) as usize;
    raw[body_off..body_off + 8]
        .copy_from_slice(&(MAX_LEAF_BUFFER_BYTES as i64 + 1).to_le_bytes());

    let err = decode_ipc_leaf_stream(Bytes::from(raw), "oversized_2d_block").unwrap_err();
    assert!(
        matches!(err, Error::CorruptFile { .. }) || err.to_string().contains("decoded size"),
        "oversized buffer must fail closed before allocation, got: {err}"
    );

    // Truncated / missing EOS / trailing bytes must also fail closed
    let valid = encode_frag_delta_leaf_ipc(&[pb::LsmFragDeltaAction::default()])?;
    let mut with_trailing = valid.clone();
    with_trailing.push(0xAA);
    assert!(
        decode_ipc_leaf_stream(Bytes::from(with_trailing), "trailing_2d_block").is_err(),
        "IPC stream with trailing garbage must fail closed"
    );
    assert!(
        decode_ipc_leaf_stream(
            Bytes::from(valid[..valid.len() - 8].to_vec()),
            "missing_eos"
        )
        .is_err(),
        "IPC stream missing EOS marker must fail closed"
    );
    Ok(())
}
