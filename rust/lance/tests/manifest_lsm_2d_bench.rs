// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Decisive Workload & Benchmark Suite for Manifest LSM Two-Dimensional Metadata Projection.
//!
//! Measures Candidates A (Monolithic 1D baseline), B (ArrowColumnarProjection),
//! C (PackWideFieldGroups), D (Tiled2D), and E (Adaptive2D) across:
//!   - Suite 1: Continuous narrow-read lifecycle trace (initial -> +1,000 embedding groups ->
//!              partial consolidation -> full consolidation -> +1 -> +64 -> deletes/replace/rewrite
//!              -> historical checkout -> cold-cache fresh-Session worker reopen)
//!   - Suite 2: Identical logical schema physical file count sweep (D in {1, 10, 100, 1000})
//!              across all 7 query patterns (cold & warm) on real Lance Datasets
//!   - Suite 3: Independent F x D scaling matrix (F in {4, 32, 256, 1024} x D in {1, 10, 100, 1000})
//!              crossing multi-leaf and multi-pack boundaries + real Dataset cross-check cells
//!   - Suite 4: Controlled ablations on Candidate E (adaptive sizing, independent dict_hash,
//!              range coalescing, incremental FG consolidation / direct worker packing)
//!
//! Run in WSL with warm target dir:
//!   CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target \
//!   LSM_2D_RESULTS_DIR=/mnt/c/Users/Ra1nY/.gemini/antigravity/scratch/lance-2d-meta/results \
//!   cargo +1.98.1 test -p lance --test manifest_lsm_2d_bench -- --ignored --nocapture --test-threads=1

use std::collections::HashSet;
use std::fs::{self, File, OpenOptions};
use std::io::Write;
use std::num::NonZero;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{
    ArrayRef, BinaryArray, FixedSizeListArray, Float32Array, Int64Array, RecordBatch,
    RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use futures::{StreamExt, TryStreamExt, stream};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::fragment::FileFragment;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::transaction::{DataReplacementGroup, Operation};
use lance::dataset::{CommitBuilder, NewColumnTransform, ProjectionRequest, WriteMode, WriteParams};
use lance::session::Session;
use lance_core::Result;
use lance_core::datatypes::Schema as LanceSchema;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_io::utils::tracking_store::IoStats;
use lance_table::format::{DataFile, Fragment, LsmDomain, Manifest};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, FieldProjectionMode, LsmConfig, LsmIoAttributionMap, LsmIoBreakdown,
    LsmManifestReader, SstCache, TwoDimLayoutConfig, cutover_flat_to_lsm,
};
use lance_table::transaction::Transaction;
use rand::{Rng, SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde::Serialize;
use serde_json::{Value, json};
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Constants: Real dataset shapes & transparent S3 latency/cost model
// ---------------------------------------------------------------------------

const IMAGE_BYTES_PER_ROW: usize = 128;
const EMB_DIM: i32 = 4;

// Modeled S3 Standard parameters (explicitly documented, applied to exact IOTracker traces)
const S3_STD_RTT_MS: f64 = 25.0;
const S3_BW_BYTES_PER_SEC: f64 = 80.0 * 1024.0 * 1024.0; // 80 MiB/s
const S3_GET_USD_PER_1M: f64 = 0.40;
const S3_PUT_USD_PER_1M: f64 = 5.00;

// Modeled S3 Express One Zone RTT sensitivity (isolates 3 ms RTT at same 80 MiB/s transfer rate)
const S3_EXPRESS_RTT_MS: f64 = 3.0;

// ---------------------------------------------------------------------------
// Candidate & Ablation Configuration (exact 03_2d_api_contract.md mapping)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
enum CandidateKind {
    /// Candidate A: Hardened Arrow IPC LSM baseline (SST v2, monolithic `files: List<Struct>`).
    ABaseline1d,
    /// Candidate B: Arrow IPC metadata-column projection (`fbcol-*.sst`).
    BArrowIpcColProj,
    /// Candidate C: Authoritative RowSpine + pack-wide field-group blocks (`fb2d-*.sst`).
    CPackScopedGroups,
    /// Candidate D: Authoritative RowSpine + fixed 2D `(frag_tile x field_group)` blocks.
    DFixed2dTiles,
    /// Candidate E: Unified adaptive 2D design from `@proto-impl`.
    EAdaptive2d,
}

impl CandidateKind {
    fn id(self) -> &'static str {
        match self {
            Self::ABaseline1d => "A_baseline_1d",
            Self::BArrowIpcColProj => "B_arrow_ipc_col_proj",
            Self::CPackScopedGroups => "C_pack_scoped_groups",
            Self::DFixed2dTiles => "D_fixed_2d_tiles",
            Self::EAdaptive2d => "E_adaptive_2d",
        }
    }

    fn mode(self) -> FieldProjectionMode {
        match self {
            Self::ABaseline1d => FieldProjectionMode::Monolithic,
            Self::BArrowIpcColProj => FieldProjectionMode::ArrowColumnarProjection,
            Self::CPackScopedGroups => FieldProjectionMode::PackWideFieldGroups,
            Self::DFixed2dTiles => FieldProjectionMode::Tiled2D,
            Self::EAdaptive2d => FieldProjectionMode::Adaptive2D,
        }
    }

    fn all() -> &'static [Self] {
        &[
            Self::ABaseline1d,
            Self::BArrowIpcColProj,
            Self::CPackScopedGroups,
            Self::DFixed2dTiles,
            Self::EAdaptive2d,
        ]
    }
}

#[derive(Debug, Clone, Copy, Serialize)]
struct AblationConfig {
    adaptive_block_sizing: bool,
    authenticate_dict_independently: bool,
    range_coalescing: bool,
    incremental_fg_consolidation: bool,
    column_scoped_deltas: bool,
}

impl Default for AblationConfig {
    fn default() -> Self {
        Self {
            adaptive_block_sizing: true,
            authenticate_dict_independently: true,
            range_coalescing: true,
            incremental_fg_consolidation: true,
            column_scoped_deltas: true,
        }
    }
}

fn lsm_config_for(
    candidate: CandidateKind,
    leaf_entries: usize,
    sst_leaves: usize,
    ablation: Option<&AblationConfig>,
) -> LsmConfig {
    let mut cfg = LsmConfig::with_projection_mode(candidate.mode());
    cfg.inline_micro_table_bytes = 0;
    cfg.inline_schema_bytes = 4 * 1024;
    cfg.inline_l0_bytes = 16 * 1024;
    cfg.max_l0_entries = 16;
    cfg.max_l1_runs = 16;
    cfg.l2_rewrite_ratio = 0.25;
    cfg.compaction_policy = CompactionPolicy::Default;
    cfg.leaf_entries = leaf_entries;
    cfg.sst_leaves = sst_leaves;
    cfg.recent_tx_window = 512;

    if let Some(ab) = ablation {
        let mut td = TwoDimLayoutConfig::for_mode(candidate.mode());
        if !ab.adaptive_block_sizing {
            td.adaptive_inline_file_threshold = 0;
            td.target_group_block_bytes = 0;
        }
        td.authenticate_dict_independently = ab.authenticate_dict_independently;
        td.coalesce_gap_bytes = if ab.range_coalescing { 4096 } else { 0 };
        td.incremental_field_group_consolidation = ab.incremental_fg_consolidation;
        td.use_column_scoped_deltas = ab.column_scoped_deltas;
        cfg.two_dim = td;
    }
    cfg
}

fn parse_selected_candidates() -> Vec<CandidateKind> {
    match std::env::var("LSM_2D_CANDIDATES") {
        Ok(val) if !val.trim().is_empty() => val
            .split(',')
            .filter_map(|tok| match tok.trim().to_ascii_uppercase().as_str() {
                "A" | "A_BASELINE_1D" => Some(CandidateKind::ABaseline1d),
                "B" | "B_ARROW_IPC_COL_PROJ" => Some(CandidateKind::BArrowIpcColProj),
                "C" | "C_PACK_SCOPED_GROUPS" => Some(CandidateKind::CPackScopedGroups),
                "D" | "D_FIXED_2D_TILES" => Some(CandidateKind::DFixed2dTiles),
                "E" | "E_ADAPTIVE_2D" => Some(CandidateKind::EAdaptive2d),
                _ => None,
            })
            .collect(),
        _ => CandidateKind::all().to_vec(),
    }
}

// ---------------------------------------------------------------------------
// Exact 10-Category IO Attribution (via LsmIoAttributionMap) & Modeled S3
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Clone, Serialize)]
struct IoReport {
    manifest_bytes: u64,
    manifest_gets: u64,
    superblock_bytes: u64,
    superblock_gets: u64,
    schema_bytes: u64,
    schema_gets: u64,
    txidx_bytes: u64,
    txidx_gets: u64,
    directory_bytes: u64,
    directory_gets: u64,
    dictionary_bytes: u64,
    dictionary_gets: u64,
    footer_bytes: u64,
    footer_gets: u64,
    validation_bytes: u64,
    validation_gets: u64,
    row_spine_bytes: u64,
    row_spine_gets: u64,
    projected_field_group_bytes: u64,
    projected_field_group_gets: u64,
    unrelated_field_group_bytes: u64,
    unrelated_field_group_gets: u64,
    delta_bytes: u64,
    delta_gets: u64,
    data_file_bytes: u64,
    data_file_gets: u64,
    other_bytes: u64,
    other_gets: u64,

    meta_read_bytes: u64,
    meta_gets: u64,
    meta_puts: u64,
    total_read_bytes: u64,
    total_read_gets: u64,
    total_written_bytes: u64,
    total_write_puts: u64,
    num_stages: u64,
    unattributed_read_bytes: u64,
}

#[derive(Debug, Default, Clone, Serialize)]
struct S3ModelMetrics {
    s3_standard_meta_ms: f64,
    s3_standard_total_ms: f64,
    s3_standard_meta_cost_per_1m_usd: f64,
    s3_standard_total_cost_per_1m_usd: f64,
    s3_express_meta_ms: f64,
    s3_express_total_ms: f64,
}

fn classify_with_map(
    attr_map: &LsmIoAttributionMap,
    stats: &IoStats,
    projected_field_ids: Option<&[i32]>,
) -> IoReport {
    let b: LsmIoBreakdown = attr_map.classify_records(
        stats
            .requests
            .iter()
            .map(|r| (r.method, r.path.as_ref(), r.range.clone())),
        projected_field_ids,
        stats.written_bytes,
        stats.write_iops,
        stats.num_stages,
    );

    let mut meta_puts = 0u64;
    for r in &stats.requests {
        if r.method.starts_with("put") || r.method.starts_with("write") {
            let p = r.path.as_ref();
            if p.contains("_meta/") || p.contains("_versions/") || p.contains("_transactions/") {
                meta_puts += 1;
            }
        }
    }

    let meta_read_bytes = b.manifest_bytes
        + b.superblock_bytes
        + b.schema_bytes
        + b.txidx_bytes
        + b.directory_bytes
        + b.dictionary_bytes
        + b.footer_bytes
        + b.validation_bytes
        + b.row_spine_bytes
        + b.projected_field_group_bytes
        + b.unrelated_field_group_bytes
        + b.delta_bytes;

    // Count distinct metadata GET requests from stats.requests so coalesced ranges count once!
    let mut meta_gets = 0u64;
    for r in &stats.requests {
        if r.method.starts_with("get") || r.method.starts_with("read") {
            let p = r.path.as_ref();
            if p.contains("_meta/") || p.contains("_versions/") || p.contains("_transactions/") {
                meta_gets += 1;
            }
        }
    }

    let attributed = meta_read_bytes + b.data_file_bytes + b.other_bytes;
    let unattributed = stats.read_bytes.saturating_sub(attributed);

    IoReport {
        manifest_bytes: b.manifest_bytes,
        manifest_gets: b.manifest_gets,
        superblock_bytes: b.superblock_bytes,
        superblock_gets: b.superblock_gets,
        schema_bytes: b.schema_bytes,
        schema_gets: b.schema_gets,
        txidx_bytes: b.txidx_bytes,
        txidx_gets: b.txidx_gets,
        directory_bytes: b.directory_bytes,
        directory_gets: b.directory_gets,
        dictionary_bytes: b.dictionary_bytes,
        dictionary_gets: b.dictionary_gets,
        footer_bytes: b.footer_bytes,
        footer_gets: b.footer_gets,
        validation_bytes: b.validation_bytes,
        validation_gets: b.validation_gets,
        row_spine_bytes: b.row_spine_bytes,
        row_spine_gets: b.row_spine_gets,
        projected_field_group_bytes: b.projected_field_group_bytes,
        projected_field_group_gets: b.projected_field_group_gets,
        unrelated_field_group_bytes: b.unrelated_field_group_bytes,
        unrelated_field_group_gets: b.unrelated_field_group_gets,
        delta_bytes: b.delta_bytes,
        delta_gets: b.delta_gets,
        data_file_bytes: b.data_file_bytes,
        data_file_gets: b.data_file_gets,
        other_bytes: b.other_bytes,
        other_gets: b.other_gets,
        meta_read_bytes,
        meta_gets,
        meta_puts,
        total_read_bytes: stats.read_bytes,
        total_read_gets: stats.read_iops,
        total_written_bytes: stats.written_bytes,
        total_write_puts: stats.write_iops,
        num_stages: stats.num_stages,
        unattributed_read_bytes: unattributed,
    }
}

fn compute_s3_model(io: &IoReport, meta_stages: u64) -> S3ModelMetrics {
    let meta_xfer_ms = (io.meta_read_bytes as f64) / S3_BW_BYTES_PER_SEC * 1000.0;
    let total_xfer_ms =
        ((io.total_read_bytes + io.total_written_bytes) as f64) / S3_BW_BYTES_PER_SEC * 1000.0;
    let eff_meta_stages = meta_stages.max(if io.meta_gets > 0 { 1 } else { 0 });
    let eff_total_stages = io
        .num_stages
        .max(if io.total_read_gets + io.total_write_puts > 0 {
            1
        } else {
            0
        });
    S3ModelMetrics {
        s3_standard_meta_ms: (eff_meta_stages as f64) * S3_STD_RTT_MS + meta_xfer_ms,
        s3_standard_total_ms: (eff_total_stages as f64) * S3_STD_RTT_MS + total_xfer_ms,
        s3_standard_meta_cost_per_1m_usd: (io.meta_gets as f64) * S3_GET_USD_PER_1M
            + (io.meta_puts as f64) * S3_PUT_USD_PER_1M,
        s3_standard_total_cost_per_1m_usd: (io.total_read_gets as f64) * S3_GET_USD_PER_1M
            + (io.total_write_puts as f64) * S3_PUT_USD_PER_1M,
        s3_express_meta_ms: (eff_meta_stages as f64) * S3_EXPRESS_RTT_MS + meta_xfer_ms,
        s3_express_total_ms: (eff_total_stages as f64) * S3_EXPRESS_RTT_MS + total_xfer_ms,
    }
}

// ---------------------------------------------------------------------------
// JSONL & CSV Trace Writer
// ---------------------------------------------------------------------------

struct ResultWriter {
    jsonl_path: PathBuf,
    csv_path: PathBuf,
    jsonl: File,
    csv: File,
}

impl ResultWriter {
    fn open(suite_name: &str) -> Result<Self> {
        let dir = std::env::var("LSM_2D_RESULTS_DIR")
            .map(PathBuf::from)
            .unwrap_or_else(|_| PathBuf::from("/tmp/lance_2d_meta_results"));
        fs::create_dir_all(&dir)?;
        let jsonl_path = dir.join(format!("{suite_name}.jsonl"));
        let csv_path = dir.join(format!("{suite_name}.csv"));
        let jsonl = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&jsonl_path)?;
        let mut csv = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&csv_path)?;
        writeln!(
            csv,
            "suite,candidate,stage,query,cache_state,F,D,wall_ms,meta_gets,meta_puts,meta_read_bytes,\
             total_gets,total_puts,total_read_bytes,total_written_bytes,num_stages,\
             manifest_bytes,superblock_bytes,schema_bytes,directory_bytes,dictionary_bytes,\
             footer_bytes,validation_bytes,row_spine_bytes,fg_proj_bytes,fg_unrel_bytes,\
             delta_bytes,data_bytes,unattributed_bytes,\
             s3_std_meta_ms,s3_std_total_ms,s3_std_meta_cost_per_1m_usd,s3_std_total_cost_per_1m_usd,\
             s3_express_meta_ms,s3_express_total_ms,real_s3_status"
        )?;
        Ok(Self {
            jsonl_path,
            csv_path,
            jsonl,
            csv,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn record(
        &mut self,
        suite: &str,
        candidate: &str,
        stage: &str,
        query: &str,
        cache_state: &str,
        f_count: usize,
        d_count: usize,
        wall_ms: f64,
        io: &IoReport,
        s3: &S3ModelMetrics,
        extra: Value,
    ) {
        let row = json!({
            "suite": suite,
            "candidate": candidate,
            "stage": stage,
            "query": query,
            "cache_state": cache_state,
            "F": f_count,
            "D": d_count,
            "local": {
                "wall_ms": wall_ms,
                "io": io,
            },
            "modeled_s3": s3,
            "real_s3": "Not measured (no AWS/S3 credentials or bucket configured in this environment)",
            "extra": extra,
        });
        writeln!(self.jsonl, "{row}").unwrap();
        writeln!(
            self.csv,
            "{suite},{candidate},{stage},{query},{cache_state},{f_count},{d_count},{wall_ms:.3},\
             {},{},{},{},{},{},{},{},\
             {},{},{},{},{},{},{},{},{},{},{},{},{},\
             {:.3},{:.3},{:.4},{:.4},{:.3},{:.3},NOT_AVAILABLE",
            io.meta_gets,
            io.meta_puts,
            io.meta_read_bytes,
            io.total_read_gets,
            io.total_write_puts,
            io.total_read_bytes,
            io.total_written_bytes,
            io.num_stages,
            io.manifest_bytes,
            io.superblock_bytes,
            io.schema_bytes,
            io.directory_bytes,
            io.dictionary_bytes,
            io.footer_bytes,
            io.validation_bytes,
            io.row_spine_bytes,
            io.projected_field_group_bytes,
            io.unrelated_field_group_bytes,
            io.delta_bytes,
            io.data_file_bytes,
            io.unattributed_read_bytes,
            s3.s3_standard_meta_ms,
            s3.s3_standard_total_ms,
            s3.s3_standard_meta_cost_per_1m_usd,
            s3.s3_standard_total_cost_per_1m_usd,
            s3.s3_express_meta_ms,
            s3.s3_express_total_ms,
        )
        .unwrap();
    }
}

// ---------------------------------------------------------------------------
// Real Image + Label + Incremental Embeddings Dataset Generator
// ---------------------------------------------------------------------------

fn emb_col_name(group_idx: usize) -> String {
    format!("emb_g{group_idx:04}")
}

fn emb_arrow_field(group_idx: usize) -> Field {
    let item = Arc::new(Field::new("item", DataType::Float32, false));
    Field::new(
        emb_col_name(group_idx),
        DataType::FixedSizeList(item, EMB_DIM),
        true,
    )
}

fn base_image_label_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("image", DataType::Binary, false),
        Field::new("label", DataType::Utf8, false),
    ]))
}

fn make_base_batch(row_start: usize, row_count: usize) -> Result<RecordBatch> {
    let ids: Vec<i64> = (row_start..row_start + row_count)
        .map(|r| r as i64)
        .collect();
    let images: Vec<Vec<u8>> = (row_start..row_start + row_count)
        .map(|r| {
            let mut buf = vec![0u8; IMAGE_BYTES_PER_ROW];
            for (i, b) in buf.iter_mut().enumerate() {
                *b = ((r.wrapping_mul(31).wrapping_add(i)) & 0xFF) as u8;
            }
            buf
        })
        .collect();
    let img_refs: Vec<&[u8]> = images.iter().map(|v| v.as_slice()).collect();
    let labels: Vec<String> = (row_start..row_start + row_count)
        .map(|r| format!("class_{:04}", r % 100))
        .collect();

    Ok(RecordBatch::try_new(
        base_image_label_schema(),
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(BinaryArray::from(img_refs)),
            Arc::new(StringArray::from(labels)),
        ],
    )?)
}

fn make_embedding_array(
    row_start: usize,
    row_count: usize,
    group_idx: usize,
    version_tag: usize,
) -> ArrayRef {
    let mut flat = Vec::with_capacity(row_count * EMB_DIM as usize);
    for r in row_start..row_start + row_count {
        for d in 0..EMB_DIM as usize {
            let v = ((r * 17 + group_idx * 13 + d + version_tag * 997) % 10_000) as f32 / 1000.0;
            flat.push(v);
        }
    }
    let values = Arc::new(Float32Array::from(flat)) as ArrayRef;
    let item_field = Arc::new(Field::new("item", DataType::Float32, false));
    Arc::new(FixedSizeListArray::try_new(item_field, EMB_DIM, values, None).unwrap())
}

fn make_embedding_group_batch(
    row_start: usize,
    row_count: usize,
    group_range: std::ops::Range<usize>,
    version_tag: usize,
) -> Result<RecordBatch> {
    let fields: Vec<Field> = group_range.clone().map(emb_arrow_field).collect();
    let arrays: Vec<ArrayRef> = group_range
        .map(|g| make_embedding_array(row_start, row_count, g, version_tag))
        .collect();
    Ok(RecordBatch::try_new(
        Arc::new(ArrowSchema::new(fields)),
        arrays,
    )?)
}

/// Add one independent embedding group to a real Lance `Dataset` via `add_columns(AllNulls)` +
/// `FileFragment::write_columns` + `Operation::DataReplacement` (using RowSpine-only projection
/// `Some(&[])` to fetch fragment IDs/row counts without hydrating unrelated columns!).
async fn add_one_embedding_group(
    ds: &mut Dataset,
    group_idx: usize,
    rows_per_frag: usize,
) -> Result<(f64, IoStats)> {
    let store = ds.object_store(None).await?;
    let _ = store.io_stats_incremental();
    let t0 = Instant::now();

    let new_schema = Arc::new(ArrowSchema::new(vec![emb_arrow_field(group_idx)]));
    ds.add_columns(NewColumnTransform::AllNulls(new_schema), None, None)
        .await?;

    let col_name = emb_col_name(group_idx);
    let projected = ds.schema().project(&[col_name.as_str()])?;
    // Resolve ONLY RowSpine (empty field list) so staging does not hydrate unrelated groups!
    let fragments = ds.resolve_fragments_projected(Some(&[])).await?;
    let ds_arc = Arc::new(ds.clone());

    let replacements: Vec<DataReplacementGroup> = stream::iter(fragments.into_iter())
        .map(|frag| {
            let ds_arc = ds_arc.clone();
            let projected = &projected;
            async move {
                let row_start = (frag.id as usize) * rows_per_frag;
                let row_count = frag.physical_rows.unwrap_or(rows_per_frag);
                let batch = make_embedding_group_batch(
                    row_start,
                    row_count,
                    group_idx..group_idx + 1,
                    0,
                )?;
                let ff = FileFragment::new(ds_arc, frag);
                ff.write_columns(stream::iter([Ok(batch)]), projected)
                    .await
            }
        })
        .buffered(8)
        .try_collect()
        .await?;

    let tx = Transaction::new_from_version(
        ds.version_id(),
        Operation::DataReplacement {
            replacements,
            data_change: true,
        },
    );
    *ds = CommitBuilder::new(Arc::new(ds.clone())).execute(tx).await?;

    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    let io = store.io_stats_incremental();
    Ok((wall_ms, io))
}

/// Create a flat template dataset with identical logical schema:
///   `id: Int64, image: Binary, label: Utf8` + `total_emb_cols` embedding columns (`emb_g0000..`),
/// physically distributed into `num_physical_files_d` (`D`) `.lance` files per fragment.
async fn create_identical_schema_d_template(
    uri: &str,
    num_fragments: usize,
    rows_per_frag: usize,
    total_emb_cols: usize,
    num_physical_files_d: usize,
) -> Result<()> {
    assert!(num_physical_files_d >= 1);
    let total_rows = num_fragments * rows_per_frag;

    if num_physical_files_d == 1 {
        let mut fields = vec![
            Field::new("id", DataType::Int64, false),
            Field::new("image", DataType::Binary, false),
            Field::new("label", DataType::Utf8, false),
        ];
        for g in 0..total_emb_cols {
            fields.push(emb_arrow_field(g));
        }
        let base = make_base_batch(0, total_rows)?;
        let mut cols = base.columns().to_vec();
        for g in 0..total_emb_cols {
            cols.push(make_embedding_array(0, total_rows, g, 0));
        }
        let full_batch = RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols)?;
        Dataset::write(
            RecordBatchIterator::new([Ok(full_batch.clone())], full_batch.schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: rows_per_frag,
                mode: WriteMode::Create,
                ..Default::default()
            }),
        )
        .await?;
        return Ok(());
    }

    // D > 1: file 0 holds (id, image, label), remaining (D - 1) files partition `0..total_emb_cols`.
    let base_batch = make_base_batch(0, total_rows)?;
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(base_batch.clone())], base_batch.schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: rows_per_frag,
            mode: WriteMode::Create,
            ..Default::default()
        }),
    )
    .await?;

    let emb_fields: Vec<Field> = (0..total_emb_cols).map(emb_arrow_field).collect();
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(emb_fields))),
        None,
        None,
    )
    .await?;

    let emb_file_slots = num_physical_files_d - 1;
    let mut ranges = Vec::with_capacity(emb_file_slots);
    for slot in 0..emb_file_slots {
        let start = (slot * total_emb_cols) / emb_file_slots;
        let end = ((slot + 1) * total_emb_cols) / emb_file_slots;
        if start < end {
            ranges.push(start..end);
        }
    }

    let mut fragments = ds.resolve_fragments().await?.as_ref().clone();
    let ds_arc = Arc::new(ds.clone());

    for group_range in ranges {
        let col_names: Vec<String> = group_range.clone().map(emb_col_name).collect();
        let col_refs: Vec<&str> = col_names.iter().map(|s| s.as_str()).collect();
        let projected = ds.schema().project(&col_refs)?;

        let staged: Vec<DataReplacementGroup> = stream::iter(fragments.iter().cloned())
            .map(|frag| {
                let ds_arc = ds_arc.clone();
                let projected = &projected;
                let gr = group_range.clone();
                async move {
                    let row_start = (frag.id as usize) * rows_per_frag;
                    let batch = make_embedding_group_batch(row_start, rows_per_frag, gr, 0)?;
                    let ff = FileFragment::new(ds_arc, frag);
                    ff.write_columns(stream::iter([Ok(batch)]), projected)
                        .await
                }
            })
            .buffered(8)
            .try_collect()
            .await?;

        for DataReplacementGroup(fid, df) in staged {
            fragments[fid as usize].files.push(df);
        }
    }

    let tx = Transaction::new_from_version(
        ds.version_id(),
        Operation::Merge {
            fragments,
            schema: ds.schema().clone(),
            preserves_nullability: true,
        },
    );
    let ds = CommitBuilder::new(Arc::new(ds.clone())).execute(tx).await?;
    let frags = ds.resolve_fragments().await?;
    assert_eq!(frags.len(), num_fragments);
    assert_eq!(frags[0].files.len(), num_physical_files_d);
    Ok(())
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let dst_path = dst.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_dir_recursive(&entry.path(), &dst_path)?;
        } else {
            fs::copy(entry.path(), dst_path)?;
        }
    }
    Ok(())
}

async fn open_cold_dataset(uri: &str) -> Result<(Dataset, IoStats)> {
    let session = Arc::new(Session::default());
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(session)
        .load()
        .await?;
    let open_stats = ds.object_store(None).await?.io_stats_incremental();
    Ok((ds, open_stats))
}

fn field_id_vec(ds: &Dataset, cols: &[&str]) -> Vec<i32> {
    let mut ids: Vec<i32> = cols
        .iter()
        .filter_map(|name| ds.schema().field(name).map(|f| f.id))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

// ---------------------------------------------------------------------------
// All 7 Query Pattern Runners (with exact LsmIoAttributionMap & meta-stage proxy)
// ---------------------------------------------------------------------------

struct QueryRunOutput {
    wall_ms: f64,
    io: IoReport,
    s3: S3ModelMetrics,
    rows_returned: usize,
    cols_returned: usize,
}

async fn run_scan_query(
    ds: &Dataset,
    open_stats: IoStats,
    cols: Option<&[&str]>,
    subset_frag_ids: Option<&[u64]>,
    attr_map: &LsmIoAttributionMap,
) -> Result<QueryRunOutput> {
    let store = ds.object_store(None).await?;
    let _ = store.io_stats_incremental();
    let proj_ids = cols.map(|c| field_id_vec(ds, c));

    let start = Instant::now();
    let mut scanner = ds.scan();
    if let Some(c) = cols {
        scanner.project(c)?;
    }
    if let Some(fids) = subset_frag_ids {
        let frags = if ds.is_manifest_lsm() {
            ds.lsm_reader()
                .lookup_fragments_projected(ds.manifest(), fids, proj_ids.as_deref())
                .await?
                .into_iter()
                .map(|(_, f)| f.expect("fragment must exist"))
                .collect::<Vec<_>>()
        } else {
            fids.iter()
                .map(|&fid| ds.manifest().fragment_by_id(fid).unwrap().clone())
                .collect::<Vec<_>>()
        };
        scanner.with_fragments(frags);
    }

    let batches: Vec<RecordBatch> = scanner.try_into_stream().await?.try_collect().await?;
    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_stats = open_stats;
    total_stats += store.io_stats_incremental();

    let rows_returned: usize = batches.iter().map(|b| b.num_rows()).sum();
    let cols_returned = batches.first().map(|b| b.num_columns()).unwrap_or(0);

    let io = classify_with_map(attr_map, &total_stats, proj_ids.as_deref());
    let s3 = compute_s3_model(&io, total_stats.num_stages);

    Ok(QueryRunOutput {
        wall_ms,
        io,
        s3,
        rows_returned,
        cols_returned,
    })
}

/// Measure metadata-only cold resolution for exact metadata stage / GET / byte isolation.
async fn run_meta_only_cold(
    uri: &str,
    cols: Option<&[&str]>,
    subset_frag_ids: Option<&[u64]>,
    attr_map: &LsmIoAttributionMap,
) -> Result<QueryRunOutput> {
    let t0 = Instant::now();
    let (ds, mut total_stats) = open_cold_dataset(uri).await?;
    let store = ds.object_store(None).await?;
    let proj_ids = cols.map(|c| field_id_vec(&ds, c));

    let count = if let Some(fids) = subset_frag_ids {
        ds.lsm_reader()
            .lookup_fragments_projected(ds.manifest(), fids, proj_ids.as_deref())
            .await?
            .len()
    } else {
        ds.resolve_fragments_projected(proj_ids.as_deref())
            .await?
            .len()
    };
    let wall_ms = t0.elapsed().as_secs_f64() * 1000.0;
    total_stats += store.io_stats_incremental();

    let io = classify_with_map(attr_map, &total_stats, proj_ids.as_deref());
    let s3 = compute_s3_model(&io, total_stats.num_stages);
    Ok(QueryRunOutput {
        wall_ms,
        io,
        s3,
        rows_returned: count,
        cols_returned: proj_ids.as_ref().map(|v| v.len()).unwrap_or(ds.schema().fields.len()),
    })
}

async fn run_minibatch_take_query(
    ds: &Dataset,
    open_stats: IoStats,
    offsets: &[u64],
    cols: &[&str],
    attr_map: &LsmIoAttributionMap,
) -> Result<QueryRunOutput> {
    let store = ds.object_store(None).await?;
    let _ = store.io_stats_incremental();

    let start = Instant::now();
    let proj = ProjectionRequest::from_columns(cols, ds.schema());
    let batch = ds.take(offsets, proj).await?;
    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_stats = open_stats;
    total_stats += store.io_stats_incremental();

    let proj_ids = field_id_vec(ds, cols);
    let io = classify_with_map(attr_map, &total_stats, Some(&proj_ids));
    let s3 = compute_s3_model(&io, total_stats.num_stages);

    Ok(QueryRunOutput {
        wall_ms,
        io,
        s3,
        rows_returned: batch.num_rows(),
        cols_returned: batch.num_columns(),
    })
}

async fn run_minibatch_take_rows_query(
    ds: &Dataset,
    open_stats: IoStats,
    row_ids: &[u64],
    cols: &[&str],
    attr_map: &LsmIoAttributionMap,
) -> Result<QueryRunOutput> {
    let store = ds.object_store(None).await?;
    let _ = store.io_stats_incremental();

    let start = Instant::now();
    let proj = ProjectionRequest::from_columns(cols, ds.schema());
    let batch = ds.take_rows(row_ids, proj).await?;
    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;

    let mut total_stats = open_stats;
    total_stats += store.io_stats_incremental();

    let proj_ids = field_id_vec(ds, cols);
    let io = classify_with_map(attr_map, &total_stats, Some(&proj_ids));
    let s3 = compute_s3_model(&io, total_stats.num_stages);

    Ok(QueryRunOutput {
        wall_ms,
        io,
        s3,
        rows_returned: batch.num_rows(),
        cols_returned: batch.num_columns(),
    })
}

async fn run_distributed_worker_shards(
    uri: &str,
    num_workers: usize,
    all_frag_ids: &[u64],
    attr_map: &LsmIoAttributionMap,
) -> Result<QueryRunOutput> {
    let start = Instant::now();
    let mut agg_stats = IoStats::default();
    let mut total_rows = 0usize;
    let mut cols_ret = 0usize;
    let mut proj_ids = Vec::new();
    let num_fragments = all_frag_ids.len();

    for w in 0..num_workers {
        let shard_start = (w * num_fragments) / num_workers;
        let shard_end = ((w + 1) * num_fragments) / num_workers;
        if shard_start >= shard_end {
            continue;
        }
        let fids = &all_frag_ids[shard_start..shard_end];
        let (ds, open_stats) = open_cold_dataset(uri).await?;
        let store = ds.object_store(None).await?;
        let _ = store.io_stats_incremental();

        proj_ids = field_id_vec(&ds, &["image", "label"]);

        let frags = if ds.is_manifest_lsm() {
            ds.lsm_reader()
                .lookup_fragments_projected(ds.manifest(), fids, Some(&proj_ids))
                .await?
                .into_iter()
                .map(|(_, f)| f.expect("shard frag"))
                .collect::<Vec<_>>()
        } else {
            fids.iter()
                .map(|&fid| ds.manifest().fragment_by_id(fid).unwrap().clone())
                .collect::<Vec<_>>()
        };

        let mut scanner = ds.scan();
        scanner.project(&["image", "label"])?.with_fragments(frags);
        let batches: Vec<RecordBatch> = scanner.try_into_stream().await?.try_collect().await?;
        total_rows += batches.iter().map(|b| b.num_rows()).sum::<usize>();
        cols_ret = batches.first().map(|b| b.num_columns()).unwrap_or(cols_ret);

        agg_stats += open_stats;
        agg_stats += store.io_stats_incremental();
    }

    let wall_ms = start.elapsed().as_secs_f64() * 1000.0;
    let io = classify_with_map(attr_map, &agg_stats, Some(&proj_ids));
    let s3 = compute_s3_model(&io, agg_stats.num_stages);
    Ok(QueryRunOutput {
        wall_ms,
        io,
        s3,
        rows_returned: total_rows,
        cols_returned: cols_ret,
    })
}

// ---------------------------------------------------------------------------
// Suite 1: Continuous Narrow-Read Lifecycle Trace (1,000 Incremental Groups)
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn bench_01_lifecycle_trace_1000_groups() -> Result<()> {
    let mut writer = ResultWriter::open("suite1_lifecycle_1000_groups")?;
    let candidates = parse_selected_candidates();
    let num_fragments: usize = std::env::var("LSM_2D_LIFECYCLE_F")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(16);
    let rows_per_frag: usize = 4;
    let total_groups: usize = std::env::var("LSM_2D_LIFECYCLE_GROUPS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1000);
    let checkpoints: HashSet<usize> = [1, 10, 64, 250, 500, 1000]
        .into_iter()
        .filter(|&c| c <= total_groups)
        .collect();

    for &cand in &candidates {
        let tmp = tempfile::tempdir()?;
        let ds_path = tmp.path().join(cand.id());
        let uri = ds_path.to_str().unwrap();

        // Stage 1: Initial dataset (id, image, label) -> upgrade to LSM
        let base_batch = make_base_batch(0, num_fragments * rows_per_frag)?;
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(base_batch.clone())], base_batch.schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: rows_per_frag,
                mode: WriteMode::Create,
                ..Default::default()
            }),
        )
        .await?;
        let cfg = lsm_config_for(cand, 4, 2, None);
        ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
        let v_initial = ds.version_id();

        let (mut warm_reader, _) = open_cold_dataset(uri).await?;

        async fn record_narrow_checkpoint(
            writer: &mut ResultWriter,
            cand: CandidateKind,
            stage_label: &str,
            num_fragments: usize,
            d_count: usize,
            ds_uri: &str,
            warm: &mut Dataset,
        ) -> Result<()> {
            let (cold_ds, cold_open) = open_cold_dataset(ds_uri).await?;
            let attr_map = cold_ds
                .lsm_reader()
                .build_io_attribution_map(cold_ds.manifest())
                .await?;

            // Cold metadata-only resolution (clean metadata stages)
            let meta_res =
                run_meta_only_cold(ds_uri, Some(&["image", "label"]), None, &attr_map).await?;
            writer.record(
                "lifecycle",
                cand.id(),
                stage_label,
                "select_image_label_meta_only",
                "cold",
                num_fragments,
                d_count,
                meta_res.wall_ms,
                &meta_res.io,
                &meta_res.s3,
                json!({"frags": meta_res.rows_returned, "version": cold_ds.version_id()}),
            );

            // Cold full scan of (image, label)
            let cold_res = run_scan_query(
                &cold_ds,
                cold_open,
                Some(&["image", "label"]),
                None,
                &attr_map,
            )
            .await?;
            writer.record(
                "lifecycle",
                cand.id(),
                stage_label,
                "select_image_label",
                "cold",
                num_fragments,
                d_count,
                cold_res.wall_ms,
                &cold_res.io,
                &cold_res.s3,
                json!({"rows": cold_res.rows_returned, "version": cold_ds.version_id()}),
            );

            // Warm session refresh + scan of (image, label)
            let warm_store = warm.object_store(None).await?;
            let _ = warm_store.io_stats_incremental();
            warm.checkout_latest().await?;
            let refresh_stats = warm_store.io_stats_incremental();
            let warm_res = run_scan_query(
                warm,
                refresh_stats,
                Some(&["image", "label"]),
                None,
                &attr_map,
            )
            .await?;
            writer.record(
                "lifecycle",
                cand.id(),
                stage_label,
                "select_image_label",
                "warm",
                num_fragments,
                d_count,
                warm_res.wall_ms,
                &warm_res.io,
                &warm_res.s3,
                json!({"rows": warm_res.rows_returned, "version": warm.version_id()}),
            );
            Ok(())
        }

        record_narrow_checkpoint(
            &mut writer,
            cand,
            "01_initial",
            num_fragments,
            1,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Stage 2: Adding 1,000 independent embedding groups
        // Maintain bounded L1 runs during the 1,000-group ingestion (leaving pending runs at
        // +1,000 for Stages 3 & 4) and track cumulative maintenance write amplification.
        let mut v_mid_backfill = v_initial;
        let mut maint_compactions = 0usize;
        let mut maint_written_bytes = 0u64;
        let mut maint_write_puts = 0u64;
        for g in 0..total_groups {
            let (w_ms, write_io) = add_one_embedding_group(&mut ds, g, rows_per_frag).await?;
            let added = g + 1;
            if added == total_groups / 2 {
                v_mid_backfill = ds.version_id();
            }
            // Check pending L1 run count; if approaching the 8-run hard cap (>= 6 runs),
            // run periodic maintenance (PartialFieldGroup for C/D/E, Default/FullDrain for A/B).
            if added < total_groups && added % 8 == 0 {
                let sb = ds.lsm_reader().load_superblock(ds.manifest()).await?;
                let l1_runs = sb
                    .superblock
                    .frag_root
                    .as_ref()
                    .map(|r| r.l1_runs.len())
                    .unwrap_or(0);
                if l1_runs >= 6 {
                    let maint_policy = match cand {
                        CandidateKind::CPackScopedGroups
                        | CandidateKind::DFixed2dTiles
                        | CandidateKind::EAdaptive2d => CompactionPolicy::PartialFieldGroup,
                        CandidateKind::ABaseline1d | CandidateKind::BArrowIpcColProj => {
                            CompactionPolicy::Default
                        }
                    };
                    let maint_cfg = LsmConfig {
                        max_l1_runs: 4,
                        compaction_policy: maint_policy,
                        ..cfg.clone()
                    };
                    let st = ds.object_store(None).await?;
                    let _ = st.io_stats_incremental();
                    let _ = ds.compact_metadata(LsmDomain::Frag, Some(maint_cfg)).await?;
                    let mio = st.io_stats_incremental();
                    maint_compactions += 1;
                    maint_written_bytes += mio.written_bytes;
                    maint_write_puts += mio.write_iops;
                }
            }
            if checkpoints.contains(&added) {
                eprintln!(
                    "[suite1] cand={} checkpoint=+{added} (maint_compactions={maint_compactions})",
                    cand.id()
                );
                let attr_map = ds
                    .lsm_reader()
                    .build_io_attribution_map(ds.manifest())
                    .await?;
                let w_attr = classify_with_map(&attr_map, &write_io, None);
                let w_s3 = compute_s3_model(&w_attr, write_io.num_stages);
                writer.record(
                    "lifecycle",
                    cand.id(),
                    &format!("02_add_groups_{added:04}"),
                    "write_add_group",
                    "writer",
                    num_fragments,
                    1 + added,
                    w_ms,
                    &w_attr,
                    &w_s3,
                    json!({
                        "groups_added": added,
                        "version": ds.version_id(),
                        "maint_compactions": maint_compactions,
                        "maint_written_bytes": maint_written_bytes,
                        "maint_write_puts": maint_write_puts,
                    }),
                );
                record_narrow_checkpoint(
                    &mut writer,
                    cand,
                    &format!("02_add_groups_{added:04}"),
                    num_fragments,
                    1 + added,
                    uri,
                    &mut warm_reader,
                )
                .await?;
            }
        }

        // Stage 3: Partial consolidation
        let partial_policy = match cand {
            CandidateKind::CPackScopedGroups
            | CandidateKind::DFixed2dTiles
            | CandidateKind::EAdaptive2d => CompactionPolicy::PartialFieldGroup,
            CandidateKind::ABaseline1d | CandidateKind::BArrowIpcColProj => {
                CompactionPolicy::PrefixConsolidation { max_runs: 2 }
            }
        };
        let partial_cfg = LsmConfig {
            compaction_policy: partial_policy,
            ..cfg.clone()
        };
        let store = ds.object_store(None).await?;
        let _ = store.io_stats_incremental();
        let t0 = Instant::now();
        let _ = ds
            .compact_metadata(LsmDomain::Frag, Some(partial_cfg))
            .await?;
        let partial_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let partial_io = store.io_stats_incremental();
        let attr_map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let p_attr = classify_with_map(&attr_map, &partial_io, None);
        let p_s3 = compute_s3_model(&p_attr, partial_io.num_stages);
        writer.record(
            "lifecycle",
            cand.id(),
            "03_partial_consolidation",
            "compact_metadata_partial",
            "writer",
            num_fragments,
            1 + total_groups,
            partial_ms,
            &p_attr,
            &p_s3,
            json!({"version": ds.version_id()}),
        );
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "03_partial_consolidation",
            num_fragments,
            1 + total_groups,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Stage 4: Full consolidation
        let full_cfg = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..cfg.clone()
        };
        let _ = store.io_stats_incremental();
        let t0 = Instant::now();
        let mut drain_passes = 0usize;
        while ds
            .compact_metadata(LsmDomain::Frag, Some(full_cfg.clone()))
            .await?
        {
            drain_passes += 1;
            if drain_passes >= 16 {
                break;
            }
        }
        let full_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let full_io = store.io_stats_incremental();
        let attr_map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let f_attr = classify_with_map(&attr_map, &full_io, None);
        let f_s3 = compute_s3_model(&f_attr, full_io.num_stages);
        writer.record(
            "lifecycle",
            cand.id(),
            "04_full_consolidation",
            "compact_metadata_full",
            "writer",
            num_fragments,
            1 + total_groups,
            full_ms,
            &f_attr,
            &f_s3,
            json!({"version": ds.version_id(), "passes": drain_passes}),
        );
        let v_consolidated = ds.version_id();
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "04_full_consolidation",
            num_fragments,
            1 + total_groups,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Stage 5: Adding exactly +1 group post-consolidation
        let (p1_ms, p1_io) = add_one_embedding_group(&mut ds, total_groups, rows_per_frag).await?;
        let attr_map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let p1_attr = classify_with_map(&attr_map, &p1_io, None);
        let p1_s3 = compute_s3_model(&p1_attr, p1_io.num_stages);
        writer.record(
            "lifecycle",
            cand.id(),
            "05_post_consolidation_plus_1",
            "write_add_group",
            "writer",
            num_fragments,
            1 + total_groups + 1,
            p1_ms,
            &p1_attr,
            &p1_s3,
            json!({"version": ds.version_id()}),
        );
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "05_post_consolidation_plus_1",
            num_fragments,
            1 + total_groups + 1,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Stage 6: Adding +64 groups post-consolidation
        let mut p64_last_io = IoStats::default();
        let mut p64_last_ms = 0.0;
        let mut p64_maint = 0usize;
        for extra in 0..64 {
            let (ms, io) =
                add_one_embedding_group(&mut ds, total_groups + 1 + extra, rows_per_frag).await?;
            p64_last_ms = ms;
            p64_last_io = io;
            if extra < 63 && (extra + 1) % 8 == 0 {
                let sb = ds.lsm_reader().load_superblock(ds.manifest()).await?;
                let l1_runs = sb
                    .superblock
                    .frag_root
                    .as_ref()
                    .map(|r| r.l1_runs.len())
                    .unwrap_or(0);
                if l1_runs >= 7 {
                    let p = match cand {
                        CandidateKind::CPackScopedGroups
                        | CandidateKind::DFixed2dTiles
                        | CandidateKind::EAdaptive2d => CompactionPolicy::PartialFieldGroup,
                        CandidateKind::ABaseline1d | CandidateKind::BArrowIpcColProj => {
                            CompactionPolicy::Default
                        }
                    };
                    let mcfg = LsmConfig {
                        max_l1_runs: 4,
                        compaction_policy: p,
                        ..cfg.clone()
                    };
                    let _ = ds.compact_metadata(LsmDomain::Frag, Some(mcfg)).await?;
                    p64_maint += 1;
                }
            }
        }
        let attr_map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let p64_attr = classify_with_map(&attr_map, &p64_last_io, None);
        let p64_s3 = compute_s3_model(&p64_attr, p64_last_io.num_stages);
        writer.record(
            "lifecycle",
            cand.id(),
            "06_post_consolidation_plus_64",
            "write_add_group_64th",
            "writer",
            num_fragments,
            1 + total_groups + 65,
            p64_last_ms,
            &p64_attr,
            &p64_s3,
            json!({"version": ds.version_id(), "p64_maint_compactions": p64_maint}),
        );
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "06_post_consolidation_plus_64",
            num_fragments,
            1 + total_groups + 65,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Stage 7: Deletes, DataReplacement, and physical rewrite (compact_files)
        ds.delete("id IN (0, 5, 11, 23)").await?;
        let v_after_delete = ds.version_id();
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "07a_after_delete",
            num_fragments,
            1 + total_groups + 65,
            uri,
            &mut warm_reader,
        )
        .await?;

        // DataReplacement on emb_g0000 for fragment 1
        let proj0 = ds.schema().project(&[emb_col_name(0).as_str()])?;
        let frag1 = ds
            .resolve_fragment_projected(1, Some(&[]))
            .await?
            .expect("frag 1");
        let rep_batch = make_embedding_group_batch(
            rows_per_frag,
            frag1.physical_rows.unwrap_or(rows_per_frag),
            0..1,
            42,
        )?;
        let rep_group = FileFragment::new(Arc::new(ds.clone()), frag1)
            .write_columns(stream::iter([Ok(rep_batch)]), &proj0)
            .await?;
        let rep_tx = Transaction::new_from_version(
            ds.version_id(),
            Operation::DataReplacement {
                replacements: vec![rep_group],
                data_change: true,
            },
        );
        ds = CommitBuilder::new(Arc::new(ds.clone())).execute(rep_tx).await?;
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "07b_after_data_replacement",
            num_fragments,
            1 + total_groups + 65,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Physical rewrite via compact_files (materialize deletions & rewrite fragments)
        let _ = compact_files(
            &mut ds,
            CompactionOptions {
                target_rows_per_fragment: rows_per_frag * 2,
                materialize_deletions: true,
                materialize_deletions_threshold: 0.0,
                ..Default::default()
            },
            None,
        )
        .await?;
        let post_rewrite_frags = ds.resolve_fragments_projected(None).await?;
        let post_rewrite_f = post_rewrite_frags.len();
        let post_rewrite_d = post_rewrite_frags
            .first()
            .map(|f| f.files.len())
            .unwrap_or(1);
        let post_rewrite_ids: Vec<u64> = post_rewrite_frags.iter().map(|f| f.id).collect();
        record_narrow_checkpoint(
            &mut writer,
            cand,
            "07c_after_physical_rewrite",
            post_rewrite_f,
            post_rewrite_d,
            uri,
            &mut warm_reader,
        )
        .await?;

        // Stage 8: Reading historical snapshots (checkout_version)
        for (hist_label, hist_ver) in [
            ("08a_history_initial", v_initial),
            ("08b_history_mid_backfill", v_mid_backfill),
            ("08c_history_consolidated", v_consolidated),
            ("08d_history_after_delete", v_after_delete),
        ] {
            let (base_ds, open_st) = open_cold_dataset(uri).await?;
            let store_h = base_ds.object_store(None).await?;
            let hist_ds = base_ds.checkout_version(hist_ver).await?;
            let mut combined_open = open_st;
            combined_open += store_h.io_stats_incremental();
            let am = hist_ds
                .lsm_reader()
                .build_io_attribution_map(hist_ds.manifest())
                .await?;
            let res = run_scan_query(
                &hist_ds,
                combined_open,
                Some(&["image", "label"]),
                None,
                &am,
            )
            .await?;
            writer.record(
                "lifecycle",
                cand.id(),
                hist_label,
                "select_image_label_historical",
                "cold",
                num_fragments,
                1 + total_groups + 65,
                res.wall_ms,
                &res.io,
                &res.s3,
                json!({"checked_out_version": hist_ver, "rows": res.rows_returned}),
            );
        }

        // Stage 9: Reopening with new cold-cache workers (4 fresh Sessions, empty SstCache)
        let am_final = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let w_res =
            run_distributed_worker_shards(uri, 4, &post_rewrite_ids, &am_final).await?;
        writer.record(
            "lifecycle",
            cand.id(),
            "09_cold_workers_reopen",
            "distributed_4_cold_workers",
            "cold",
            post_rewrite_f,
            1 + total_groups + 65,
            w_res.wall_ms,
            &w_res.io,
            &w_res.s3,
            json!({"workers": 4, "rows": w_res.rows_returned}),
        );
    }

    eprintln!(
        "Suite 1 complete -> {} & {}",
        writer.jsonl_path.display(),
        writer.csv_path.display()
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Suite 2: Physical File Count Sweep (D in {1, 10, 100, 1000}) x All 7 Queries
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn bench_02_d_sweep_and_7_queries() -> Result<()> {
    let mut writer = ResultWriter::open("suite2_d_sweep_7_queries")?;
    let candidates = parse_selected_candidates();
    let num_fragments: usize = 16;
    let rows_per_frag: usize = 4;
    let total_emb_cols: usize = 999; // + (id, image, label) = 1,002 logical cols; D=1000 => 1 base + 999 emb files
    let d_values: Vec<usize> = vec![1, 10, 100, 1000];

    let mut rng = StdRng::seed_from_u64(0x2D_5EED);
    let mut random_10_embs: Vec<usize> = (0..total_emb_cols).collect();
    random_10_embs.shuffle(&mut rng);
    random_10_embs.truncate(10);
    random_10_embs.sort_unstable();
    let random_10_names: Vec<String> = random_10_embs.iter().map(|&g| emb_col_name(g)).collect();
    let random_10_refs: Vec<&str> = random_10_names.iter().map(|s| s.as_str()).collect();
    let one_emb_name = emb_col_name(total_emb_cols / 2);

    let total_rows = (num_fragments * rows_per_frag) as u64;
    let minibatch_offsets: Vec<u64> = (0..16)
        .map(|_| rng.random_range(0..total_rows))
        .collect();
    let all_frag_ids: Vec<u64> = (0..num_fragments as u64).collect();

    for &d in &d_values {
        let tmpl_dir = tempfile::tempdir()?;
        let tmpl_path = tmpl_dir.path().join(format!("tmpl_d{d}"));
        create_identical_schema_d_template(
            tmpl_path.to_str().unwrap(),
            num_fragments,
            rows_per_frag,
            total_emb_cols,
            d,
        )
        .await?;

        for &cand in &candidates {
            let work_dir = tempfile::tempdir()?;
            let ds_path = work_dir.path().join(format!("{}_d{d}", cand.id()));
            copy_dir_recursive(&tmpl_path, &ds_path)?;
            let uri = ds_path.to_str().unwrap();

            let mut ds = Dataset::open(uri).await?;
            let cfg = lsm_config_for(cand, 4, 2, None);
            ds.upgrade_manifest_to_lsm(Some(cfg)).await?;
            let attr_map = ds
                .lsm_reader()
                .build_io_attribution_map(ds.manifest())
                .await?;

            // Q1..Q5 (cold meta-only, cold full scan, warm full scan)
            let queries: Vec<(&str, Option<Vec<&str>>, Option<Vec<u64>>)> = vec![
                ("q1_select_image_label", Some(vec!["image", "label"]), None),
                (
                    "q2_select_one_embedding",
                    Some(vec![one_emb_name.as_str()]),
                    None,
                ),
                (
                    "q3_select_10_random_embeddings",
                    Some(random_10_refs.clone()),
                    None,
                ),
                ("q4_select_star_4_frags", None, Some(vec![6, 7, 8, 9])),
                ("q5_select_star_full", None, None),
            ];

            for (qname, proj_cols, frag_subset) in &queries {
                let meta_res = run_meta_only_cold(
                    uri,
                    proj_cols.as_deref(),
                    frag_subset.as_deref(),
                    &attr_map,
                )
                .await?;
                writer.record(
                    "d_sweep",
                    cand.id(),
                    &format!("D_{d}"),
                    &format!("{qname}_meta_only"),
                    "cold",
                    num_fragments,
                    d,
                    meta_res.wall_ms,
                    &meta_res.io,
                    &meta_res.s3,
                    json!({"frags": meta_res.rows_returned, "cols": meta_res.cols_returned}),
                );

                let (cold_ds, cold_open) = open_cold_dataset(uri).await?;
                let cold_res = run_scan_query(
                    &cold_ds,
                    cold_open,
                    proj_cols.as_deref(),
                    frag_subset.as_deref(),
                    &attr_map,
                )
                .await?;
                writer.record(
                    "d_sweep",
                    cand.id(),
                    &format!("D_{d}"),
                    qname,
                    "cold",
                    num_fragments,
                    d,
                    cold_res.wall_ms,
                    &cold_res.io,
                    &cold_res.s3,
                    json!({"rows": cold_res.rows_returned, "cols": cold_res.cols_returned}),
                );

                let warm_res = run_scan_query(
                    &cold_ds,
                    IoStats::default(),
                    proj_cols.as_deref(),
                    frag_subset.as_deref(),
                    &attr_map,
                )
                .await?;
                writer.record(
                    "d_sweep",
                    cand.id(),
                    &format!("D_{d}"),
                    qname,
                    "warm",
                    num_fragments,
                    d,
                    warm_res.wall_ms,
                    &warm_res.io,
                    &warm_res.s3,
                    json!({"rows": warm_res.rows_returned, "cols": warm_res.cols_returned}),
                );
            }

            // Q6a: Random minibatch take (narrow projection)
            let (cold_ds, cold_open) = open_cold_dataset(uri).await?;
            let q6_cold = run_minibatch_take_query(
                &cold_ds,
                cold_open,
                &minibatch_offsets,
                &["image", "label"],
                &attr_map,
            )
            .await?;
            writer.record(
                "d_sweep",
                cand.id(),
                &format!("D_{d}"),
                "q6a_random_minibatch_take",
                "cold",
                num_fragments,
                d,
                q6_cold.wall_ms,
                &q6_cold.io,
                &q6_cold.s3,
                json!({"rows": q6_cold.rows_returned, "cols": q6_cold.cols_returned}),
            );
            let q6_warm = run_minibatch_take_query(
                &cold_ds,
                IoStats::default(),
                &minibatch_offsets,
                &["image", "label"],
                &attr_map,
            )
            .await?;
            writer.record(
                "d_sweep",
                cand.id(),
                &format!("D_{d}"),
                "q6a_random_minibatch_take",
                "warm",
                num_fragments,
                d,
                q6_warm.wall_ms,
                &q6_warm.io,
                &q6_warm.s3,
                json!({"rows": q6_warm.rows_returned, "cols": q6_warm.cols_returned}),
            );

            // Q6b: Random minibatch take_rows (row addresses, narrow projection)
            let row_ids: Vec<u64> = minibatch_offsets
                .iter()
                .map(|&off| {
                    let fid = off / (rows_per_frag as u64);
                    let local = off % (rows_per_frag as u64);
                    (fid << 32) | local
                })
                .collect();
            let (cold_ds_tr, cold_open_tr) = open_cold_dataset(uri).await?;
            let q6b_cold = run_minibatch_take_rows_query(
                &cold_ds_tr,
                cold_open_tr,
                &row_ids,
                &["image", "label"],
                &attr_map,
            )
            .await?;
            writer.record(
                "d_sweep",
                cand.id(),
                &format!("D_{d}"),
                "q6b_random_minibatch_take_rows",
                "cold",
                num_fragments,
                d,
                q6b_cold.wall_ms,
                &q6b_cold.io,
                &q6b_cold.s3,
                json!({"rows": q6b_cold.rows_returned, "cols": q6b_cold.cols_returned}),
            );

            // Q7: Distributed 4 cold-cache worker shard reads
            let q7 =
                run_distributed_worker_shards(uri, 4, &all_frag_ids, &attr_map).await?;
            writer.record(
                "d_sweep",
                cand.id(),
                &format!("D_{d}"),
                "q7_distributed_4_workers",
                "cold",
                num_fragments,
                d,
                q7.wall_ms,
                &q7.io,
                &q7.s3,
                json!({"rows": q7.rows_returned, "cols": q7.cols_returned}),
            );
        }
    }

    eprintln!(
        "Suite 2 complete -> {} & {}",
        writer.jsonl_path.display(),
        writer.csv_path.display()
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Suite 3: Independent F x D Scaling Matrix (Multi-Leaf & Multi-Pack)
// ---------------------------------------------------------------------------

fn build_synthetic_manifest(f_count: usize, d_count: usize) -> Manifest {
    let mut arrow_fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("image", DataType::Binary, false),
        Field::new("label", DataType::Utf8, false),
    ];
    let total_emb = 999usize;
    for g in 0..total_emb {
        arrow_fields.push(emb_arrow_field(g));
    }
    let arrow_schema = ArrowSchema::new(arrow_fields);
    let lance_schema = LanceSchema::try_from(&arrow_schema).unwrap();

    let mut fragments = Vec::with_capacity(f_count);
    for fid in 0..f_count as u64 {
        let mut frag = Fragment::new(fid);
        frag.physical_rows = Some(1024);
        if d_count == 1 {
            let fields: Vec<i32> = (0..(3 + total_emb) as i32).collect();
            let col_idx: Vec<i32> = (0..fields.len() as i32).collect();
            let uuid = Uuid::from_u128((u128::from(fid) << 32) | 1);
            frag.files.push(DataFile::new(
                format!("{fid:013x}-{uuid}.lance"),
                fields,
                col_idx,
                ConcreteFileVersion::V2_2,
                NonZero::new(65536),
                None,
            ));
        } else {
            let uuid0 = Uuid::from_u128((u128::from(fid) << 32) | 1);
            frag.files.push(DataFile::new(
                format!("{fid:013x}-{uuid0}.lance"),
                vec![0, 1, 2],
                vec![0, 1, 2],
                ConcreteFileVersion::V2_2,
                NonZero::new(16384),
                None,
            ));
            let slots = d_count - 1;
            for slot in 0..slots {
                let start = (slot * total_emb) / slots;
                let end = ((slot + 1) * total_emb) / slots;
                if start >= end {
                    continue;
                }
                let fields: Vec<i32> = (start..end).map(|g| 3 + g as i32).collect();
                let col_idx: Vec<i32> = (0..fields.len() as i32).collect();
                let uuid = Uuid::from_u128((u128::from(fid) << 32) | (slot as u128 + 2));
                frag.files.push(DataFile::new(
                    format!("{fid:013x}-{uuid}.lance"),
                    fields,
                    col_idx,
                    ConcreteFileVersion::V2_2,
                    NonZero::new(8192),
                    None,
                ));
            }
        }
        fragments.push(frag);
    }

    Manifest::new(
        lance_schema,
        Arc::new(fragments),
        lance_table::format::DataStorageFormat::default(),
        std::collections::HashMap::new(),
    )
}

#[tokio::test]
#[ignore]
async fn bench_03_f_by_d_scaling_matrix() -> Result<()> {
    let mut writer = ResultWriter::open("suite3_f_by_d_scaling_matrix")?;
    let candidates = parse_selected_candidates();
    let f_values = [4usize, 32, 256, 1024];
    let d_values = [1usize, 10, 100, 1000];

    // Leaf = 64 frags, Pack = 4 leaves = 256 frags => F=1024 crosses 16 leaves & 4 packs!
    let leaf_entries = 64;
    let sst_leaves = 4;

    let mut rng = StdRng::seed_from_u64(0x3D_5EED);
    let mut rand10: Vec<i32> = (3..1002).collect();
    rand10.shuffle(&mut rng);
    rand10.truncate(10);
    rand10.sort_unstable();

    for &f_count in &f_values {
        for &d_count in &d_values {
            let flat_manifest = build_synthetic_manifest(f_count, d_count);

            for &cand in &candidates {
                let uri = format!("memory://matrix-{}-f{f_count}-d{d_count}", cand.id());
                let (store, base) = ObjectStore::from_uri(&uri).await?;
                let cfg = lsm_config_for(cand, leaf_entries, sst_leaves, None);

                let _ = store.io_stats_incremental();
                let t0 = Instant::now();
                let lsm_manifest = cutover_flat_to_lsm(
                    store.as_ref(),
                    &base,
                    &flat_manifest,
                    &[],
                    Uuid::new_v4().to_string(),
                    2,
                    1_700_000_000_000_000_000,
                    &cfg,
                )
                .await?;
                let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
                let build_io = store.io_stats_incremental();

                let inspector = LsmManifestReader::new(store.clone(), base.clone());
                let attr_map = inspector.build_io_attribution_map(&lsm_manifest).await?;
                let _ = store.io_stats_incremental();

                let build_attr = classify_with_map(&attr_map, &build_io, None);
                let build_s3 = compute_s3_model(&build_attr, build_io.num_stages);
                writer.record(
                    "f_by_d_matrix",
                    cand.id(),
                    "cutover_build",
                    "cutover_flat_to_lsm",
                    "writer",
                    f_count,
                    d_count,
                    build_ms,
                    &build_attr,
                    &build_s3,
                    json!({"descriptors": f_count * d_count}),
                );

                // Measure cold metadata resolution across 4 representative projections:
                // (1) image+label [1,2], (2) one emb [502], (3) 10 random embs, (4) SELECT * (None)
                let cases: Vec<(&str, Option<Vec<i32>>)> = vec![
                    ("select_image_label_meta", Some(vec![1, 2])),
                    ("select_one_emb_meta", Some(vec![502])),
                    ("select_10_rand_embs_meta", Some(rand10.clone())),
                    ("select_star_meta", None),
                ];

                for (qname, proj) in &cases {
                    let cold_reader = LsmManifestReader::with_cache(
                        store.clone(),
                        base.clone(),
                        Arc::new(SstCache::default()),
                    );
                    let _ = store.io_stats_incremental();
                    let t0 = Instant::now();
                    let frags = cold_reader
                        .resolve_all_fragments_projected(&lsm_manifest, proj.as_deref())
                        .await?;
                    let ms = t0.elapsed().as_secs_f64() * 1000.0;
                    let io_st = store.io_stats_incremental();
                    assert_eq!(frags.len(), f_count);

                    let attr = classify_with_map(&attr_map, &io_st, proj.as_deref());
                    let s3 = compute_s3_model(&attr, io_st.num_stages);
                    let resolved_files: usize = frags.iter().map(|f| f.files.len()).sum();
                    writer.record(
                        "f_by_d_matrix",
                        cand.id(),
                        "meta_resolve",
                        qname,
                        "cold",
                        f_count,
                        d_count,
                        ms,
                        &attr,
                        &s3,
                        json!({"descriptors": f_count * d_count, "resolved_files": resolved_files}),
                    );
                }

                // Point lookup (4 middle fragments, SELECT *)
                let mid = (f_count / 2) as u64;
                let sub_ids: Vec<u64> = (mid.saturating_sub(2)..(mid + 2).min(f_count as u64)).collect();
                let cold_pt = LsmManifestReader::with_cache(
                    store.clone(),
                    base.clone(),
                    Arc::new(SstCache::default()),
                );
                let _ = store.io_stats_incremental();
                let t0 = Instant::now();
                let got = cold_pt
                    .lookup_fragments_projected(&lsm_manifest, &sub_ids, None)
                    .await?;
                let ms = t0.elapsed().as_secs_f64() * 1000.0;
                let io_st = store.io_stats_incremental();
                assert_eq!(got.len(), sub_ids.len());
                let attr = classify_with_map(&attr_map, &io_st, None);
                let s3 = compute_s3_model(&attr, io_st.num_stages);
                writer.record(
                    "f_by_d_matrix",
                    cand.id(),
                    "meta_resolve",
                    "select_star_4_frags_meta",
                    "cold",
                    f_count,
                    d_count,
                    ms,
                    &attr,
                    &s3,
                    json!({"descriptors": f_count * d_count, "subset_frags": sub_ids.len()}),
                );
            }
        }
    }

    eprintln!(
        "Suite 3 complete -> {} & {}",
        writer.jsonl_path.display(),
        writer.csv_path.display()
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Suite 4: Controlled Ablations on Candidate E
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore]
async fn bench_04_candidate_e_ablations() -> Result<()> {
    let mut writer = ResultWriter::open("suite4_candidate_e_ablations")?;
    let f_count = 256usize;
    let d_values = [1usize, 10, 100, 1000];
    let leaf_entries = 64;
    let sst_leaves = 4;

    let mut rng = StdRng::seed_from_u64(0x4D_5EED);
    let mut rand10: Vec<i32> = (3..1002).collect();
    rand10.shuffle(&mut rng);
    rand10.truncate(10);
    rand10.sort_unstable();

    let ablations: Vec<(&str, AblationConfig)> = vec![
        ("E_full", AblationConfig::default()),
        (
            "E_no_adaptive_sizing",
            AblationConfig {
                adaptive_block_sizing: false,
                ..AblationConfig::default()
            },
        ),
        (
            "E_no_independent_dict_hash",
            AblationConfig {
                authenticate_dict_independently: false,
                ..AblationConfig::default()
            },
        ),
        (
            "E_no_range_coalescing",
            AblationConfig {
                range_coalescing: false,
                ..AblationConfig::default()
            },
        ),
        (
            "E_no_incremental_fg_consolidation",
            AblationConfig {
                incremental_fg_consolidation: false,
                ..AblationConfig::default()
            },
        ),
        (
            "E_no_column_scoped_deltas",
            AblationConfig {
                column_scoped_deltas: false,
                incremental_fg_consolidation: false,
                ..AblationConfig::default()
            },
        ),
    ];

    for &d_count in &d_values {
        let flat_manifest = build_synthetic_manifest(f_count, d_count);

        for (label, ablation) in &ablations {
            let uri = format!("memory://ablation-{label}-d{d_count}");
            let (store, base) = ObjectStore::from_uri(&uri).await?;
            let cfg = lsm_config_for(
                CandidateKind::EAdaptive2d,
                leaf_entries,
                sst_leaves,
                Some(ablation),
            );

            let lsm_manifest = cutover_flat_to_lsm(
                store.as_ref(),
                &base,
                &flat_manifest,
                &[],
                Uuid::new_v4().to_string(),
                2,
                1_700_000_000_000_000_000,
                &cfg,
            )
            .await?;

            let inspector = LsmManifestReader::new(store.clone(), base.clone());
            let attr_map = inspector.build_io_attribution_map(&lsm_manifest).await?;

            let queries: Vec<(&str, Option<Vec<i32>>)> = vec![
                ("select_image_label_meta", Some(vec![1, 2])),
                ("select_adjacent_10_embs_meta", Some((1..13).collect())),
                ("select_10_rand_embs_meta", Some(rand10.clone())),
                ("select_star_meta", None),
            ];

            for (qname, proj) in &queries {
                let reader = LsmManifestReader::with_cache(
                    store.clone(),
                    base.clone(),
                    Arc::new(SstCache::default()),
                );
                let _ = store.io_stats_incremental();
                let t0 = Instant::now();
                let frags = reader
                    .resolve_all_fragments_projected(&lsm_manifest, proj.as_deref())
                    .await?;
                let ms = t0.elapsed().as_secs_f64() * 1000.0;
                let io_stats = store.io_stats_incremental();
                assert_eq!(frags.len(), f_count);

                let attr = classify_with_map(&attr_map, &io_stats, proj.as_deref());
                let s3 = compute_s3_model(&attr, io_stats.num_stages);
                writer.record(
                    "ablation",
                    label,
                    &format!("D_{d_count}"),
                    qname,
                    "cold",
                    f_count,
                    d_count,
                    ms,
                    &attr,
                    &s3,
                    json!({"ablation": ablation}),
                );
            }
        }
    }

    // Also run a real Dataset post-consolidation +1 / +64 ablation comparing
    // E_full vs E_no_incremental_fg_consolidation vs E_no_column_scoped_deltas!
    let post_ablations: Vec<(&str, AblationConfig)> = vec![
        ("E_full", AblationConfig::default()),
        (
            "E_no_incremental_fg_consolidation",
            AblationConfig {
                incremental_fg_consolidation: false,
                ..AblationConfig::default()
            },
        ),
        (
            "E_no_column_scoped_deltas",
            AblationConfig {
                column_scoped_deltas: false,
                incremental_fg_consolidation: false,
                ..AblationConfig::default()
            },
        ),
    ];

    for (label, ablation) in &post_ablations {
        let tmp = tempfile::tempdir()?;
        let ds_path = tmp.path().join(label);
        let uri = ds_path.to_str().unwrap();
        let nf = 16usize;
        let rpf = 4usize;

        let base_batch = make_base_batch(0, nf * rpf)?;
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(base_batch.clone())], base_batch.schema()),
            uri,
            Some(WriteParams {
                max_rows_per_file: rpf,
                mode: WriteMode::Create,
                ..Default::default()
            }),
        )
        .await?;
        let cfg = lsm_config_for(CandidateKind::EAdaptive2d, 4, 2, Some(ablation));
        ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;

        for g in 0..32 {
            let _ = add_one_embedding_group(&mut ds, g, rpf).await?;
        }
        let full_cfg = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..cfg.clone()
        };
        let store_c = ds.object_store(None).await?;
        let _ = store_c.io_stats_incremental();
        let t0_c = Instant::now();
        while ds
            .compact_metadata(LsmDomain::Frag, Some(full_cfg.clone()))
            .await?
        {}
        let drain_ms = t0_c.elapsed().as_secs_f64() * 1000.0;
        let drain_io = store_c.io_stats_incremental();
        let drain_map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let drain_attr = classify_with_map(&drain_map, &drain_io, None);
        let drain_s3 = compute_s3_model(&drain_attr, drain_io.num_stages);
        writer.record(
            "ablation_lifecycle",
            label,
            "full_consolidation",
            "compact_metadata_full",
            "writer",
            nf,
            33,
            drain_ms,
            &drain_attr,
            &drain_s3,
            json!({"ablation": ablation}),
        );

        // Add +1 group and measure cold narrow read & write cost
        let (w_ms, w_io) = add_one_embedding_group(&mut ds, 32, rpf).await?;
        let attr_map = ds
            .lsm_reader()
            .build_io_attribution_map(ds.manifest())
            .await?;
        let w_attr = classify_with_map(&attr_map, &w_io, None);
        let w_s3 = compute_s3_model(&w_attr, w_io.num_stages);
        writer.record(
            "ablation_lifecycle",
            label,
            "post_consolidation_plus_1",
            "write_add_group",
            "writer",
            nf,
            34,
            w_ms,
            &w_attr,
            &w_s3,
            json!({"ablation": ablation}),
        );

        let meta_res =
            run_meta_only_cold(uri, Some(&["image", "label"]), None, &attr_map).await?;
        writer.record(
            "ablation_lifecycle",
            label,
            "post_consolidation_plus_1",
            "select_image_label_meta_only",
            "cold",
            nf,
            34,
            meta_res.wall_ms,
            &meta_res.io,
            &meta_res.s3,
            json!({"ablation": ablation}),
        );
    }

    eprintln!(
        "Suite 4 complete -> {} & {}",
        writer.jsonl_path.display(),
        writer.csv_path.display()
    );
    Ok(())
}
