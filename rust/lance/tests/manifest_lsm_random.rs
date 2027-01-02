// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Randomized Flat-vs-LSM differential check exercising normal public Dataset
//! operations (backfills, replacements, repacks, appends, deletes, updates,
//! merge-inserts, schema evolution, indexes, restores, branches, shallow clones,
//! cleanup, stale-handle rebases, concurrent writers, metadata compaction, and
//! interrupted commits).
//!
//! Build once and run any seed via env vars:
//! - `LSM_RANDOM_SEED` (u64, default 42)
//! - `LSM_RANDOM_COMMITS` (usize, default 120; 0 = run until `LSM_RANDOM_STOP_EPOCH`)
//! - `LSM_RANDOM_STOP_EPOCH` (u64 unix seconds; optional stop deadline)
//! - `LSM_RANDOM_PROFILE` (`small` [default] or `large`)
//! - `LSM_RANDOM_NO_COMPACT` (`1` to never call `compact_metadata` and use default limits)
//! - `LSM_RANDOM_VERBOSE` (`1` to log every step)

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{
    Array, Int32Array, LargeBinaryArray, RecordBatch, RecordBatchIterator, StringArray, StructArray,
};
use arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use chrono::TimeDelta;
use futures::stream::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::{CleanupPolicyBuilder, cleanup_old_versions};
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::write::merge_insert::{MergeInsertBuilder, WhenMatched, WhenNotMatched};
use lance::dataset::write::update::UpdateBuilder;
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::{ROW_ADDR, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{InvertedIndexParams, ScalarIndexParams};
use lance_io::storage::{Path, Storage};
use lance_table::format::{
    ColumnAlteration, Fragment, IndexMetadata, LsmDomain, Manifest,
    Transaction as TableTransaction, pb,
};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmConfig, LsmManifestReader, is_maintenance_required_error,
};

struct SplitMix64(u64);

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9e37_79b9_7f4a_7c15)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn gen_range(&mut self, upper: usize) -> usize {
        if upper <= 1 {
            return 0;
        }
        (self.next_u64() as usize) % upper
    }

    fn gen_bool(&mut self, numerator: usize, denominator: usize) -> bool {
        self.gen_range(denominator) < numerator
    }
}

#[derive(Debug, Default)]
struct Stats {
    op_counts: BTreeMap<&'static str, usize>,
    patch_data_files_notes: usize,
    replace_deletion_notes: usize,
    full_upsert_records: usize,
    remove_fragment_notes: usize,
    flushes: usize,
    merges: usize,
    normal_flushes: usize,
    normal_merges: usize,
    l2_promotions: usize,
    inline_base_rewrites: usize,
    external_l2_versions: usize,
    external_sb_versions: usize,
    lsm_versions_inspected: usize,
    stale_backfills: usize,
    stale_appends: usize,
    commits_executed: usize,
    interrupted_aborts: usize,
    history_checks: usize,
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
struct L2State {
    frag_l2_packs: Vec<(Option<u32>, String)>,
    idx_l2_packs: Vec<(Option<u32>, String)>,
    frag_inline_sig: (usize, u64),
    idx_inline_sig: (usize, u64),
    frag_mat_seq: u64,
    idx_mat_seq: u64,
    external_sb: bool,
}

fn hash_debug<T: std::fmt::Debug>(v: &T) -> u64 {
    let mut h = DefaultHasher::new();
    format!("{v:?}").hash(&mut h);
    h.finish()
}

async fn read_l2_state(reader: &LsmManifestReader, manifest: &Manifest) -> L2State {
    let Some(lsm) = manifest.manifest_lsm.as_deref() else {
        return L2State::default();
    };
    let external_sb = matches!(
        lsm.superblock,
        lance_table::format::LsmSuperblockLocation::External(_)
    );
    let loaded = reader.load_superblock(manifest).await.unwrap();
    let sb = &loaded.superblock;
    let mut state = L2State {
        external_sb,
        ..Default::default()
    };
    if let Some(fr) = &sb.fragment_root {
        state.frag_mat_seq = fr.materialized_seq;
        state.frag_l2_packs = fr
            .l2_packs
            .iter()
            .filter_map(|p| {
                p.object
                    .as_ref()
                    .map(|o| (o.base_id, o.relative_path.clone()))
            })
            .collect();
        state.frag_inline_sig = (
            fr.inline_fragments.len(),
            if fr.inline_fragments.is_empty() {
                0
            } else {
                hash_debug(&fr.inline_fragments)
            },
        );
    }
    if let Some(ir) = &sb.index_root {
        state.idx_mat_seq = ir.materialized_seq;
        state.idx_l2_packs = ir
            .l2_packs
            .iter()
            .filter_map(|p| {
                p.object
                    .as_ref()
                    .map(|o| (o.base_id, o.relative_path.clone()))
            })
            .collect();
        state.idx_inline_sig = (
            ir.inline_index_metadata.len(),
            if ir.inline_index_metadata.is_empty() {
                0
            } else {
                hash_debug(&ir.inline_index_metadata)
            },
        );
    }
    state
}

fn expect_lsm_commit<T>(res: Result<T, lance_core::Error>, ctx: &str) -> T {
    match res {
        Ok(v) => v,
        Err(err) if is_maintenance_required_error(&err) => {
            panic!("MAINTENANCE_REQUIRED_BUG at {ctx}: {err}");
        }
        Err(err) => panic!("LSM commit failed at {ctx}: {err}"),
    }
}

impl Stats {
    fn bump(&mut self, name: &'static str) {
        *self.op_counts.entry(name).or_insert(0) += 1;
    }

    async fn inspect_new_lsm_versions(
        &mut self,
        lsm: &Dataset,
        reader: &LsmManifestReader,
        last_inspected_ver: &mut u64,
        prev_l2: &mut L2State,
        no_compact: bool,
        seed: u64,
    ) {
        let head = lsm.version_id();
        if head <= *last_inspected_ver {
            return;
        }
        for v in (*last_inspected_ver + 1)..=head {
            let ds_v = if v == head {
                lsm.clone()
            } else {
                lsm.checkout_version(v).await.unwrap()
            };
            let manifest = ds_v.manifest();
            let Some(lsm_meta) = manifest.manifest_lsm.as_deref() else {
                *last_inspected_ver = v;
                continue;
            };
            let tx = ds_v.read_transaction().await.unwrap();
            let op = tx.as_ref().map(|t| &t.operation);
            if no_compact {
                assert!(
                    !matches!(op, Some(Operation::CompactMetadata { .. })),
                    "seed={seed} v={v}: NO_COMPACT mode unexpectedly saw CompactMetadata"
                );
            }
            for entry in &lsm_meta.fragment_l0_tail {
                if entry.seq != v {
                    continue;
                }
                if let Some(pb::fragment_l0_entry::Payload::InlineDelta(delta)) = &entry.payload {
                    for act in &delta.actions {
                        match &act.action {
                            Some(pb::fragment_delta_action::Action::PatchDataFiles(_)) => {
                                self.patch_data_files_notes += 1;
                            }
                            Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_)) => {
                                self.replace_deletion_notes += 1;
                            }
                            Some(pb::fragment_delta_action::Action::UpsertFragment(_)) => {
                                self.full_upsert_records += 1;
                            }
                            Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
                                self.remove_fragment_notes += 1;
                            }
                            None => {}
                        }
                    }
                }
            }

            let curr_l2 = read_l2_state(reader, manifest).await;
            self.lsm_versions_inspected += 1;
            if curr_l2.external_sb {
                self.external_sb_versions += 1;
            }
            if !curr_l2.frag_l2_packs.is_empty() {
                self.external_l2_versions += 1;
            }

            match op {
                Some(Operation::CompactMetadata { flush, merge, .. }) => {
                    if flush.is_some() {
                        self.flushes += 1;
                    }
                    if merge.is_some() {
                        self.merges += 1;
                    }
                }
                Some(Operation::Restore { .. }) => {
                    // Restore switches back to a historical superblock; not a merge.
                }
                _ => {
                    if curr_l2.frag_mat_seq > prev_l2.frag_mat_seq
                        || curr_l2.idx_mat_seq > prev_l2.idx_mat_seq
                    {
                        self.normal_flushes += 1;
                    }
                    let l2_packs_changed = curr_l2.frag_l2_packs != prev_l2.frag_l2_packs
                        || curr_l2.idx_l2_packs != prev_l2.idx_l2_packs;
                    if l2_packs_changed {
                        if !prev_l2.frag_l2_packs.is_empty() || !prev_l2.idx_l2_packs.is_empty() {
                            self.normal_merges += 1;
                        } else {
                            self.l2_promotions += 1;
                        }
                    } else if curr_l2.frag_l2_packs.is_empty()
                        && prev_l2.frag_l2_packs.is_empty()
                        && (curr_l2.frag_inline_sig != prev_l2.frag_inline_sig
                            || curr_l2.idx_inline_sig != prev_l2.idx_inline_sig)
                    {
                        self.inline_base_rewrites += 1;
                    }
                }
            }

            *prev_l2 = curr_l2;
            *last_inspected_ver = v;
        }
    }
}

#[derive(Debug)]
struct AbortOnceCommitHandler {
    inner: Arc<dyn CommitHandler>,
    armed: AtomicBool,
}

#[async_trait::async_trait]
impl CommitHandler for AbortOnceCommitHandler {
    async fn resolve_latest_location(
        &self,
        base_path: &Path,
        storage: &Storage,
    ) -> std::result::Result<ManifestLocation, lance_core::Error> {
        self.inner.resolve_latest_location(base_path, storage).await
    }

    async fn resolve_version_location(
        &self,
        base_path: &Path,
        version: u64,
        storage: &Storage,
    ) -> std::result::Result<ManifestLocation, lance_core::Error> {
        self.inner
            .resolve_version_location(base_path, version, storage)
            .await
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        storage: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<TableTransaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        if self.armed.swap(false, Ordering::SeqCst) {
            return Err(CommitError::OtherError(lance_core::Error::io(
                "injected mid-commit abort before manifest publication",
            )));
        }
        self.inner
            .commit(
                manifest,
                indices,
                base_path,
                storage,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
    }
}

#[derive(Clone, Debug)]
struct TableConfig {
    stable_row_ids: bool,
    allow_racing_writers: bool,
    has_nested: bool,
    has_blob: bool,
    has_initial_index: bool,
    large_profile: bool,
    initial_frags: usize,
    rows_per_frag: usize,
}

impl TableConfig {
    fn from_seed(seed: u64, large_profile: bool) -> Self {
        let mut rng = SplitMix64::new(seed ^ 0x55aa_1234_9876_fedc);
        let stable_row_ids = (seed & 1) == 1;
        let allow_racing_writers = (seed & 2) != 0;
        let has_nested = rng.gen_bool(1, 2);
        let has_blob = rng.gen_bool(2, 5);
        let has_initial_index = rng.gen_bool(3, 5);
        let (initial_frags, rows_per_frag) = if large_profile {
            (1500 + rng.gen_range(500), 2)
        } else {
            (120 + rng.gen_range(160), 2 + rng.gen_range(3))
        };
        Self {
            stable_row_ids,
            allow_racing_writers,
            has_nested,
            has_blob,
            has_initial_index,
            large_profile,
            initial_frags,
            rows_per_frag,
        }
    }

    fn base_schema(&self) -> Arc<ArrowSchema> {
        let mut fields = vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("val", DataType::Int32, false),
            ArrowField::new("text", DataType::Utf8, false),
        ];
        if self.has_nested {
            let nested_fields = Fields::from(vec![
                ArrowField::new("code", DataType::Int32, false),
                ArrowField::new("note", DataType::Utf8, false),
            ]);
            fields.push(ArrowField::new(
                "meta",
                DataType::Struct(nested_fields),
                false,
            ));
        }
        if self.has_blob {
            let mut meta = HashMap::new();
            meta.insert("lance-encoding:blob".to_string(), "true".to_string());
            fields.push(ArrowField::new("blob", DataType::LargeBinary, true).with_metadata(meta));
        }
        Arc::new(ArrowSchema::new(fields))
    }

    fn make_batch(
        &self,
        start_id: i32,
        count: usize,
        extra_int_cols: &[String],
        extra_val_bias: i32,
    ) -> RecordBatch {
        let ids: Vec<i32> = (start_id..start_id + count as i32).collect();
        let vals: Vec<i32> = ids.iter().map(|&id| id * 3 + extra_val_bias).collect();
        let texts: Vec<String> = ids
            .iter()
            .map(|&id| format!("doc token_{} row_{}", id % 11, id))
            .collect();
        let mut fields: Vec<ArrowField> = self
            .base_schema()
            .fields()
            .iter()
            .map(|f| (**f).clone())
            .collect();
        let mut cols: Vec<Arc<dyn Array>> = vec![
            Arc::new(Int32Array::from(ids.clone())),
            Arc::new(Int32Array::from(vals)),
            Arc::new(StringArray::from(texts)),
        ];
        if self.has_nested {
            let nested_fields = Fields::from(vec![
                ArrowField::new("code", DataType::Int32, false),
                ArrowField::new("note", DataType::Utf8, false),
            ]);
            let codes = Int32Array::from(ids.iter().map(|&id| id % 97).collect::<Vec<_>>());
            let notes = StringArray::from(
                ids.iter()
                    .map(|&id| format!("n{}", id % 17))
                    .collect::<Vec<_>>(),
            );
            cols.push(Arc::new(StructArray::new(
                nested_fields,
                vec![Arc::new(codes), Arc::new(notes)],
                None,
            )));
        }
        if self.has_blob {
            let blobs: Vec<Option<Vec<u8>>> = ids
                .iter()
                .map(|&id| {
                    if id % 7 == 0 {
                        None
                    } else {
                        Some(format!("blob-payload-{id:06}").into_bytes())
                    }
                })
                .collect();
            let blob_refs: Vec<Option<&[u8]>> = blobs.iter().map(|b| b.as_deref()).collect();
            cols.push(Arc::new(LargeBinaryArray::from(blob_refs)));
        }
        for (idx, col_name) in extra_int_cols.iter().enumerate() {
            fields.push(ArrowField::new(col_name, DataType::Int32, true));
            let arr = Int32Array::from(
                ids.iter()
                    .map(|&id| Some(id * 10 + idx as i32 + extra_val_bias))
                    .collect::<Vec<_>>(),
            );
            cols.push(Arc::new(arr));
        }
        RecordBatch::try_new(Arc::new(ArrowSchema::new(fields)), cols).unwrap()
    }

    fn lsm_config(&self, policy: CompactionPolicy) -> LsmConfig {
        if self.large_profile {
            LsmConfig {
                compaction_policy: policy,
                ..Default::default()
            }
        } else {
            LsmConfig {
                inline_micro_table_bytes: 0,
                inline_superblock_bytes: 0,
                inline_l0_bytes: 512,
                max_l0_entries: 4,
                max_l1_runs: 3,
                l2_rewrite_ratio: 0.25,
                min_l2_pack_fill_ratio: 0.4,
                leaf_entries: 4,
                sst_leaves: 2,
                compaction_policy: policy,
                ..Default::default()
            }
        }
    }
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("cold open should succeed")
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CanonicalRow {
    id: i32,
    cols: Vec<String>,
    row_id: Option<u64>,
    last_updated_step: Option<usize>,
}

async fn read_canonical_rows(
    ds: &Dataset,
    check_row_id: bool,
    version_to_step: Option<&HashMap<u64, usize>>,
) -> Vec<CanonicalRow> {
    let schema = ds.schema();
    let mut data_cols: Vec<String> = schema
        .fields
        .iter()
        .filter(|f| f.name != "blob")
        .map(|f| f.name.clone())
        .collect();
    data_cols.sort();
    let has_blob = schema.field("blob").is_some();

    let mut proj: Vec<String> = data_cols.clone();
    if check_row_id {
        proj.push(ROW_ID.to_string());
    }
    if version_to_step.is_some() {
        proj.push(ROW_LAST_UPDATED_AT_VERSION.to_string());
    }

    let proj_refs: Vec<&str> = proj.iter().map(|s| s.as_str()).collect();
    let batches: Vec<RecordBatch> = ds
        .scan()
        .project(&proj_refs)
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();

    // If blob column exists, read raw blob bytes via take_blobs or blob scan.
    let mut blob_by_id: HashMap<i32, Option<Vec<u8>>> = HashMap::new();
    if has_blob {
        let blob_batches: Vec<RecordBatch> = ds
            .scan()
            .project(&["id", "blob"])
            .unwrap()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        for b in &blob_batches {
            let ids = b.column(0).as_primitive::<Int32Type>();
            let col1 = b.column(1);
            for r in 0..b.num_rows() {
                let id = ids.value(r);
                let val = if col1.is_null(r) {
                    None
                } else if let Some(bin) = col1.as_binary_opt::<i64>() {
                    Some(bin.value(r).to_vec())
                } else if let Some(st) = col1.as_struct_opt() {
                    // Blob descriptors (position, size) are physical; record nullness + size only.
                    let size_col = st
                        .column_by_name("size")
                        .and_then(|c| c.as_primitive_opt::<UInt64Type>());
                    let sz = size_col.map(|c| c.value(r)).unwrap_or(0);
                    Some(format!("blob_size={sz}").into_bytes())
                } else {
                    Some(format!("{:?}", col1.data_type()).into_bytes())
                };
                blob_by_id.insert(id, val);
            }
        }
    }

    let mut rows = Vec::new();
    for b in &batches {
        let id_idx = b.schema().index_of("id").unwrap();
        let ids = b.column(id_idx).as_primitive::<Int32Type>();
        let row_id_col = if check_row_id {
            Some(
                b.column(b.schema().index_of(ROW_ID).unwrap())
                    .as_primitive::<UInt64Type>(),
            )
        } else {
            None
        };
        let last_upd_col = if version_to_step.is_some() {
            Some(
                b.column(b.schema().index_of(ROW_LAST_UPDATED_AT_VERSION).unwrap())
                    .as_primitive::<UInt64Type>(),
            )
        } else {
            None
        };
        for r in 0..b.num_rows() {
            let id = ids.value(r);
            let mut vals = Vec::with_capacity(data_cols.len() + usize::from(has_blob));
            for cname in &data_cols {
                let ci = b.schema().index_of(cname).unwrap();
                let arr = b.column(ci);
                let cell = format_cell(arr.as_ref(), r);
                vals.push(format!("{cname}={cell}"));
            }
            if has_blob {
                let bval = match blob_by_id.get(&id).and_then(|v| v.as_ref()) {
                    Some(bytes) => format!("blob={}", String::from_utf8_lossy(bytes)),
                    None => "blob=NULL".to_string(),
                };
                vals.push(bval);
            }
            let row_id = row_id_col.map(|c| c.value(r));
            let last_updated_step = match (last_upd_col, version_to_step) {
                (Some(c), Some(map)) => {
                    let v = c.value(r);
                    Some(*map.get(&v).unwrap_or(&(v as usize)))
                }
                _ => None,
            };
            rows.push(CanonicalRow {
                id,
                cols: vals,
                row_id,
                last_updated_step,
            });
        }
    }
    rows.sort();
    rows
}

fn format_cell(arr: &dyn Array, row: usize) -> String {
    if arr.is_null(row) {
        return "NULL".to_string();
    }
    if let Some(a) = arr.as_primitive_opt::<Int32Type>() {
        return a.value(row).to_string();
    }
    if let Some(a) = arr.as_string_opt::<i32>() {
        return a.value(row).to_string();
    }
    if let Some(st) = arr.as_struct_opt() {
        let mut parts = Vec::with_capacity(st.num_columns());
        for (f, c) in st.fields().iter().zip(st.columns().iter()) {
            parts.push(format!("{}:{}", f.name(), format_cell(c.as_ref(), row)));
        }
        return format!("{{{}}}", parts.join(","));
    }
    format!("({:?})", arr.data_type())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct CanonicalFragment {
    physical_rows: Option<usize>,
    num_deleted_rows: usize,
    has_deletion_file: bool,
    file_field_sets: Vec<Vec<i32>>,
}

fn canonical_fragments(frags: &[Fragment]) -> Vec<CanonicalFragment> {
    let mut out: Vec<CanonicalFragment> = frags
        .iter()
        .map(|f| {
            let mut file_field_sets: Vec<Vec<i32>> =
                f.files.iter().map(|df| df.fields.to_vec()).collect();
            file_field_sets.sort();
            let num_deleted_rows = f
                .deletion_file
                .as_ref()
                .and_then(|d| d.num_deleted_rows)
                .unwrap_or(0);
            CanonicalFragment {
                physical_rows: f.physical_rows,
                num_deleted_rows,
                has_deletion_file: f.deletion_file.is_some(),
                file_field_sets,
            }
        })
        .collect();
    out.sort();
    out
}

async fn compare_flat_and_lsm(
    flat_uri: &str,
    lsm_uri: &str,
    check_row_id: bool,
    flat_ver_step: Option<&HashMap<u64, usize>>,
    lsm_ver_step: Option<&HashMap<u64, usize>>,
    strict_fragment_layout: bool,
    context: &str,
) {
    let flat = open_cold(flat_uri).await;
    let lsm = open_cold(lsm_uri).await;
    assert!(!flat.is_manifest_lsm(), "{context}: flat became LSM");
    assert!(lsm.is_manifest_lsm(), "{context}: lsm stopped being LSM");

    // 1. Schema fields (names + types + nullability)
    let flat_fields: Vec<(&str, DataType, bool)> = flat
        .schema()
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.data_type(), f.nullable))
        .collect();
    let lsm_fields: Vec<(&str, DataType, bool)> = lsm
        .schema()
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.data_type(), f.nullable))
        .collect();
    assert_eq!(flat_fields, lsm_fields, "{context}: schema mismatch");

    // 2. Rows, row IDs, and last_updated_at_version (mapped to logical step)
    let flat_rows = read_canonical_rows(&flat, check_row_id, flat_ver_step).await;
    let lsm_rows = read_canonical_rows(&lsm, check_row_id, lsm_ver_step).await;
    assert_eq!(
        flat_rows.len(),
        lsm_rows.len(),
        "{context}: row count mismatch (flat={}, lsm={})",
        flat_rows.len(),
        lsm_rows.len()
    );
    if flat_rows != lsm_rows {
        for (i, (fr, lr)) in flat_rows.iter().zip(lsm_rows.iter()).enumerate() {
            if fr != lr {
                panic!(
                    "{context}: row mismatch at sorted index {i}:\n  flat={fr:?}\n  lsm ={lr:?}"
                );
            }
        }
    }

    // 3. Counts (unfiltered + filtered)
    let flat_cnt = flat.count_rows(None).await.unwrap();
    let lsm_cnt = lsm.count_rows(None).await.unwrap();
    assert_eq!(flat_cnt, lsm_cnt, "{context}: count_rows(None) mismatch");
    assert_eq!(
        flat_cnt,
        flat_rows.len(),
        "{context}: count_rows != scan len"
    );

    let flat_fcnt = flat
        .count_rows(Some("id % 3 = 0".to_string()))
        .await
        .unwrap();
    let lsm_fcnt = lsm
        .count_rows(Some("id % 3 = 0".to_string()))
        .await
        .unwrap();
    assert_eq!(
        flat_fcnt, lsm_fcnt,
        "{context}: filtered count_rows mismatch"
    );

    // 4. Fragment descriptors (files, columns, physical_rows, deletions)
    let flat_frags = flat.load_all_fragments().await.unwrap();
    let lsm_frags = lsm.load_all_fragments().await.unwrap();
    if strict_fragment_layout {
        assert_eq!(
            canonical_fragments(flat_frags.as_ref()),
            canonical_fragments(lsm_frags.as_ref()),
            "{context}: fragment layout mismatch"
        );
    } else {
        let flat_live: usize = flat_frags.iter().map(|f| f.num_rows().unwrap_or(0)).sum();
        let lsm_live: usize = lsm_frags.iter().map(|f| f.num_rows().unwrap_or(0)).sum();
        assert_eq!(
            flat_live, lsm_live,
            "{context}: total live fragment rows mismatch"
        );
    }

    // 5. LSM manifest exact file/row/byte/deletion counters & version list summary
    let lsm_meta = lsm.manifest().manifest_lsm.as_ref().unwrap();
    let expected_data_files: u64 = lsm_frags.iter().map(|f| f.files.len() as u64).sum();
    let expected_data_bytes: u64 = lsm_frags
        .iter()
        .flat_map(|f| f.files.iter())
        .map(|df| {
            df.file_size_bytes
                .get()
                .expect("LSM requires file size")
                .get()
        })
        .sum();
    let expected_del_files: u64 = lsm_frags
        .iter()
        .filter(|f| f.deletion_file.as_ref().is_some_and(|d| !d.is_inline()))
        .count() as u64;
    assert_eq!(
        lsm_meta.total_fragments,
        lsm_frags.len() as u64,
        "{context}: total_fragments mismatch"
    );
    assert_eq!(
        lsm_meta.total_data_files, expected_data_files,
        "{context}: total_data_files mismatch"
    );
    assert_eq!(
        lsm_meta.total_data_file_bytes, expected_data_bytes,
        "{context}: total_data_file_bytes mismatch"
    );
    assert_eq!(
        lsm_meta.total_deletion_files, expected_del_files,
        "{context}: total_deletion_files mismatch"
    );

    let flat_versions = flat.versions().await.unwrap();
    let lsm_versions = lsm.versions().await.unwrap();
    assert!(!flat_versions.is_empty() && !lsm_versions.is_empty());
    let fv = flat_versions.last().unwrap();
    let lv = lsm_versions.last().unwrap();
    if strict_fragment_layout {
        for key in [
            "total_fragments",
            "total_rows",
            "total_deleted_rows",
            "total_data_files",
            "total_deletion_files",
        ] {
            assert_eq!(
                fv.metadata.get(key),
                lv.metadata.get(key),
                "{context}: latest version summary mismatch for {key}: flat={:?} lsm={:?}",
                fv.metadata,
                lv.metadata
            );
        }
    } else {
        assert_eq!(
            lv.metadata.get("total_fragments").map(|s| s.as_str()),
            Some(lsm_meta.total_fragments.to_string().as_str()),
            "{context}: lsm version summary total_fragments mismatch"
        );
        assert_eq!(
            lv.metadata.get("total_data_files").map(|s| s.as_str()),
            Some(lsm_meta.total_data_files.to_string().as_str()),
            "{context}: lsm version summary total_data_files mismatch"
        );
        assert_eq!(
            lv.metadata.get("total_deletion_files").map(|s| s.as_str()),
            Some(lsm_meta.total_deletion_files.to_string().as_str()),
            "{context}: lsm version summary total_deletion_files mismatch"
        );
    }

    // 6. Index list and coverage parity
    let flat_indices = flat.load_indices().await.unwrap();
    let lsm_indices = lsm.load_indices().await.unwrap();
    let summarize_idx = |indices: &[IndexMetadata]| -> BTreeMap<String, (Vec<i32>, usize)> {
        let mut map: BTreeMap<String, (Vec<i32>, BTreeSet<u32>)> = BTreeMap::new();
        for idx in indices {
            let entry = map
                .entry(idx.name.clone())
                .or_insert_with(|| (idx.fields.clone(), BTreeSet::new()));
            if let Some(bm) = &idx.fragment_bitmap {
                entry.1.extend(bm.iter());
            }
        }
        map.into_iter()
            .map(|(k, (f, bm))| (k, (f, bm.len())))
            .collect()
    };
    if strict_fragment_layout {
        assert_eq!(
            summarize_idx(flat_indices.as_ref()),
            summarize_idx(lsm_indices.as_ref()),
            "{context}: index coverage mismatch"
        );
    } else {
        let flat_names: BTreeMap<String, Vec<i32>> = summarize_idx(flat_indices.as_ref())
            .into_iter()
            .map(|(k, (f, _))| (k, f))
            .collect();
        let lsm_names: BTreeMap<String, Vec<i32>> = summarize_idx(lsm_indices.as_ref())
            .into_iter()
            .map(|(k, (f, _))| (k, f))
            .collect();
        assert_eq!(
            flat_names, lsm_names,
            "{context}: index definitions mismatch"
        );
    }
}

async fn compare_historical_version(
    flat_uri: &str,
    lsm_uri: &str,
    flat_v: u64,
    lsm_v: u64,
    check_row_id: bool,
    context: &str,
) {
    let flat = open_cold(flat_uri)
        .await
        .checkout_version(flat_v)
        .await
        .unwrap();
    let lsm = open_cold(lsm_uri)
        .await
        .checkout_version(lsm_v)
        .await
        .unwrap();
    let flat_rows = read_canonical_rows(&flat, check_row_id, None).await;
    let lsm_rows = read_canonical_rows(&lsm, check_row_id, None).await;
    assert_eq!(
        flat_rows, lsm_rows,
        "{context}: historical snapshot mismatch (flat v{flat_v} vs lsm v{lsm_v})"
    );
}

async fn fragments_ordered_by_min_id(ds: &Dataset) -> Vec<(i32, u64)> {
    let frags = ds.load_all_fragments().await.unwrap();
    if frags.is_empty() {
        return Vec::new();
    }
    let mut min_by_frag: HashMap<u64, i32> = HashMap::with_capacity(frags.len());
    let mut scan = ds.scan();
    scan.include_deleted_rows();
    scan.with_row_id();
    scan.with_row_address();
    scan.project(&["id"]).unwrap();
    let batches: Vec<RecordBatch> = scan
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    for b in &batches {
        let ids = b
            .column(b.schema().index_of("id").unwrap())
            .as_primitive::<Int32Type>();
        let addrs = b
            .column(b.schema().index_of(ROW_ADDR).unwrap())
            .as_primitive::<UInt64Type>();
        for r in 0..b.num_rows() {
            let fid = addrs.value(r) >> 32;
            let id = ids.value(r);
            min_by_frag
                .entry(fid)
                .and_modify(|m| {
                    if id < *m {
                        *m = id;
                    }
                })
                .or_insert(id);
        }
    }
    let mut out: Vec<(i32, u64)> = frags
        .iter()
        .map(|f| (*min_by_frag.get(&f.id).unwrap_or(&i32::MAX), f.id))
        .collect();
    out.sort();
    out
}

async fn backfill_column_subset(
    ds: &mut Dataset,
    col_name: &str,
    frag_ids: &[u64],
    multiplier: i32,
    bias: i32,
) -> Result<(), lance_core::Error> {
    let proj = ds.schema().project(&[col_name])?;
    let mut target_file_frags = Vec::with_capacity(frag_ids.len());
    let mut target_meta = Vec::with_capacity(frag_ids.len());
    for &fid in frag_ids {
        let Some(frag) = ds.load_file_fragment(fid as usize).await? else {
            continue;
        };
        let phys = frag.physical_rows().await?;
        if phys == 0 {
            continue;
        }
        target_meta.push(frag.metadata().clone());
        target_file_frags.push((fid, phys, frag));
    }
    if target_file_frags.is_empty() {
        return Ok(());
    }

    let mut rows_by_frag: HashMap<u64, Vec<(u32, i32)>> =
        HashMap::with_capacity(target_file_frags.len());
    let mut scan = ds.scan();
    scan.with_fragments(target_meta);
    scan.include_deleted_rows();
    scan.with_row_id();
    scan.with_row_address();
    scan.project(&["id"])?;
    let id_batches: Vec<RecordBatch> = scan.try_into_stream().await?.try_collect().await?;
    for b in &id_batches {
        let ids = b
            .column(b.schema().index_of("id").unwrap())
            .as_primitive::<Int32Type>();
        let addrs = b
            .column(b.schema().index_of(ROW_ADDR).unwrap())
            .as_primitive::<UInt64Type>();
        for r in 0..b.num_rows() {
            let addr = addrs.value(r);
            let fid = addr >> 32;
            let off = addr as u32;
            rows_by_frag
                .entry(fid)
                .or_default()
                .push((off, ids.value(r)));
        }
    }

    let mut replacements = Vec::with_capacity(target_file_frags.len());
    for (fid, phys, frag) in target_file_frags {
        let vals: Vec<i32> = if let Some(mut pairs) = rows_by_frag.remove(&fid) {
            pairs.sort_by_key(|&(off, _)| off);
            if pairs.len() == phys {
                pairs
                    .into_iter()
                    .map(|(_, id)| id.wrapping_mul(multiplier).wrapping_add(bias))
                    .collect()
            } else {
                (0..phys as i32)
                    .map(|r| r.wrapping_mul(multiplier).wrapping_add(bias))
                    .collect()
            }
        } else {
            (0..phys as i32)
                .map(|r| r.wrapping_mul(multiplier).wrapping_add(bias))
                .collect()
        };
        let batch = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                col_name,
                DataType::Int32,
                true,
            )])),
            vec![Arc::new(Int32Array::from(vals))],
        )
        .unwrap();
        let rep = frag
            .write_columns(futures::stream::iter([Ok(batch)]), &proj)
            .await?;
        replacements.push(rep);
    }
    if replacements.is_empty() {
        return Ok(());
    }
    let op = Operation::DataReplacement {
        replacements,
        data_change: true,
    };
    let tx = Transaction::new(ds.version_id(), op, None);
    let updated = CommitBuilder::new(Arc::new(ds.clone())).execute(tx).await?;
    *ds = updated;
    Ok(())
}

fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn record_ver_range(map: &mut HashMap<u64, usize>, prev_ver: u64, new_ver: u64, tag: usize) {
    for v in (prev_ver + 1)..=new_ver {
        map.entry(v).or_insert(tag);
    }
}

async fn run_random_seed(
    seed: u64,
    max_commits: usize,
    stop_epoch: Option<u64>,
    large_profile: bool,
    no_compact: bool,
    verbose: bool,
) -> Stats {
    let cfg = TableConfig::from_seed(seed, large_profile);
    let mut rng = SplitMix64::new(seed);
    let dir = tempfile::tempdir().expect("tempdir");
    let flat_uri = dir.path().join("flat.lance").to_str().unwrap().to_string();
    let lsm_uri = dir.path().join("lsm.lance").to_str().unwrap().to_string();

    let init_rows = cfg.initial_frags * cfg.rows_per_frag;
    let init_batch = cfg.make_batch(0, init_rows, &[], 0);
    let write_params = WriteParams {
        max_rows_per_file: cfg.rows_per_frag,
        enable_stable_row_ids: cfg.stable_row_ids,
        enable_v2_manifest_paths: true,
        ..Default::default()
    };

    let mut flat = Dataset::write(
        RecordBatchIterator::new(vec![Ok(init_batch.clone())], cfg.base_schema()),
        &flat_uri,
        Some(write_params.clone()),
    )
    .await
    .unwrap();
    let mut lsm = Dataset::write(
        RecordBatchIterator::new(vec![Ok(init_batch)], cfg.base_schema()),
        &lsm_uri,
        Some(write_params.clone()),
    )
    .await
    .unwrap();

    if no_compact {
        lsm.upgrade_manifest_to_lsm(None).await.unwrap();
    } else {
        lsm.upgrade_manifest_to_lsm(Some(cfg.lsm_config(CompactionPolicy::Default)))
            .await
            .unwrap();
    }

    let (lsm_store, lsm_base) = Storage::from_uri(&lsm_uri).await.unwrap();
    let lsm_reader = LsmManifestReader::new(lsm_store, lsm_base);
    let mut last_inspected_ver = lsm.version_id();
    let mut prev_l2 = read_l2_state(&lsm_reader, lsm.manifest()).await;

    let mut stats = Stats::default();
    let mut next_id = init_rows as i32;
    let mut extra_cols: Vec<String> = Vec::new();
    let mut next_col_idx = 0usize;
    let mut flat_ver_step: HashMap<u64, usize> = HashMap::new();
    let mut lsm_ver_step: HashMap<u64, usize> = HashMap::new();
    let mut saved_pairs: Vec<(u64, u64, bool)> = Vec::new();
    let mut row_id_order_deterministic = true;
    let mut strict_layout = true;

    flat_ver_step.insert(flat.version_id(), 0);
    lsm_ver_step.insert(1, 0);
    lsm_ver_step.insert(lsm.version_id(), 0);
    saved_pairs.push((flat.version_id(), lsm.version_id(), true));

    if cfg.has_initial_index {
        flat.create_index(
            &["id"],
            IndexType::Scalar,
            Some("id_btree".to_string()),
            &ScalarIndexParams::default(),
            true,
        )
        .await
        .unwrap();
        expect_lsm_commit(
            lsm.create_index(
                &["id"],
                IndexType::Scalar,
                Some("id_btree".to_string()),
                &ScalarIndexParams::default(),
                true,
            )
            .await,
            &format!("seed={seed} init create_index"),
        );
        flat_ver_step.insert(flat.version_id(), 1);
        lsm_ver_step.insert(lsm.version_id(), 1);
        stats
            .inspect_new_lsm_versions(
                &lsm,
                &lsm_reader,
                &mut last_inspected_ver,
                &mut prev_l2,
                no_compact,
                seed,
            )
            .await;
    }

    compare_flat_and_lsm(
        &flat_uri,
        &lsm_uri,
        cfg.stable_row_ids,
        if cfg.stable_row_ids {
            Some(&flat_ver_step)
        } else {
            None
        },
        if cfg.stable_row_ids {
            Some(&lsm_ver_step)
        } else {
            None
        },
        true,
        &format!("seed={seed} init"),
    )
    .await;

    let mut step = 2usize;
    loop {
        if max_commits > 0 && stats.commits_executed >= max_commits {
            break;
        }
        if let Some(deadline) = stop_epoch {
            if unix_now() >= deadline {
                break;
            }
        }

        // Weighted operation selection leaning heavily on backfills, replaces,
        // repacks, appends, deletes, and stale-handle commits.
        let mut roll = rng.gen_range(136);
        if !cfg.allow_racing_writers && roll >= 132 {
            roll = rng.gen_range(22);
        }
        let step_label: &'static str;
        let f_prev_ver = flat.version_id();
        let l_prev_ver = lsm.version_id();

        if roll < 22 {
            // 1. Add empty column + backfill over 3-4 DataReplacement commits
            // Keep column count bounded so wide tables stay realistic and scans stay fast.
            step_label = "backfill_new_col";
            if extra_cols.len() >= 10 {
                let drop_name = extra_cols.remove(0);
                flat.drop_columns(&[drop_name.as_str()]).await.unwrap();
                expect_lsm_commit(
                    lsm.drop_columns(&[drop_name.as_str()]).await,
                    &format!("seed={seed} step={step} op={step_label} drop_oldest_col"),
                );
            }
            let cname = format!("bf_{next_col_idx}");
            next_col_idx += 1;
            let new_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
                &cname,
                DataType::Int32,
                true,
            )]));
            flat.add_columns(NewColumnTransform::AllNulls(new_schema.clone()), None, None)
                .await
                .unwrap();
            expect_lsm_commit(
                lsm.add_columns(NewColumnTransform::AllNulls(new_schema), None, None)
                    .await,
                &format!("seed={seed} step={step} op={step_label} add_columns"),
            );
            extra_cols.push(cname.clone());
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);

            let flat_ids: Vec<u64> = fragments_ordered_by_min_id(&flat)
                .await
                .into_iter()
                .map(|(_, id)| id)
                .collect();
            let lsm_ids: Vec<u64> = fragments_ordered_by_min_id(&lsm)
                .await
                .into_iter()
                .map(|(_, id)| id)
                .collect();
            let (f_targets, l_targets): (Vec<u64>, Vec<u64>) = if large_profile
                && flat_ids.len() > 180
                && strict_layout
                && flat_ids.len() == lsm_ids.len()
            {
                let n = flat_ids.len();
                let take_n = 120;
                let start = rng.gen_range(n);
                (
                    (0..take_n).map(|k| flat_ids[(start + k) % n]).collect(),
                    (0..take_n).map(|k| lsm_ids[(start + k) % n]).collect(),
                )
            } else if large_profile && flat_ids.len() > 250 {
                // When racing writers already diverged fragment layout on a large table,
                // still exercise multi-commit DataReplacement over all fragments in 4 chunks
                // only when small enough, otherwise append 3 small fragments to keep L0 busy.
                (Vec::new(), Vec::new())
            } else {
                (flat_ids, lsm_ids)
            };
            if !f_targets.is_empty() && !l_targets.is_empty() {
                let chunks = 3 + rng.gen_range(2); // 3-4 DataReplacement commits
                let f_chunk_size = (f_targets.len() / chunks).max(1);
                let l_chunk_size = (l_targets.len() / chunks).max(1);
                let mult = 7 + (step as i32 % 13);
                let bias = (step as i32) * 3;
                for (ci, f_chunk) in f_targets.chunks(f_chunk_size).enumerate() {
                    let fp = flat.version_id();
                    backfill_column_subset(&mut flat, &cname, f_chunk, mult, bias)
                        .await
                        .unwrap();
                    record_ver_range(
                        &mut flat_ver_step,
                        fp,
                        flat.version_id(),
                        step * 100 + ci + 1,
                    );
                }
                for (ci, l_chunk) in l_targets.chunks(l_chunk_size).enumerate() {
                    let lp = lsm.version_id();
                    expect_lsm_commit(
                        backfill_column_subset(&mut lsm, &cname, l_chunk, mult, bias).await,
                        &format!("seed={seed} step={step} op={step_label} chunk={ci}"),
                    );
                    record_ver_range(&mut lsm_ver_step, lp, lsm.version_id(), step * 100 + ci + 1);
                }
            } else {
                // Keep L0 moving with 3 small appends when large non-strict backfill is skipped.
                for ci in 0..3 {
                    let b =
                        cfg.make_batch(next_id, cfg.rows_per_frag, &extra_cols, (step + ci) as i32);
                    next_id += cfg.rows_per_frag as i32;
                    let sch = b.schema();
                    let p = WriteParams {
                        mode: WriteMode::Append,
                        max_rows_per_file: cfg.rows_per_frag,
                        enable_stable_row_ids: cfg.stable_row_ids,
                        enable_v2_manifest_paths: true,
                        ..Default::default()
                    };
                    let fp = flat.version_id();
                    let lp = lsm.version_id();
                    flat = Dataset::write(
                        RecordBatchIterator::new(vec![Ok(b.clone())], sch.clone()),
                        &flat_uri,
                        Some(p.clone()),
                    )
                    .await
                    .unwrap();
                    lsm = expect_lsm_commit(
                        Dataset::write(
                            RecordBatchIterator::new(vec![Ok(b)], sch),
                            &lsm_uri,
                            Some(p),
                        )
                        .await,
                        &format!("seed={seed} step={step} op={step_label} fallback_append={ci}"),
                    );
                    record_ver_range(
                        &mut flat_ver_step,
                        fp,
                        flat.version_id(),
                        step * 100 + ci + 1,
                    );
                    record_ver_range(&mut lsm_ver_step, lp, lsm.version_id(), step * 100 + ci + 1);
                }
            }
        } else if roll < 38 && !extra_cols.is_empty() {
            // 2. Re-backfill an existing column over 2 commits (replaces files in place OR splits wide files)
            step_label = "rebackfill_replace";
            let cname = extra_cols[rng.gen_range(extra_cols.len())].clone();
            let flat_ord = fragments_ordered_by_min_id(&flat).await;
            let lsm_ord = fragments_ordered_by_min_id(&lsm).await;
            if !flat_ord.is_empty() && !lsm_ord.is_empty() {
                let mult = 11 + (step as i32 % 19);
                let bias = (step as i32) * 5;
                let (f_sub, l_sub): (Vec<u64>, Vec<u64>) =
                    if strict_layout && flat_ord.len() == lsm_ord.len() {
                        let n = flat_ord.len();
                        let take_n = (n / 3).clamp(2, 32).min(n);
                        let start = rng.gen_range(n);
                        (
                            (0..take_n).map(|k| flat_ord[(start + k) % n].1).collect(),
                            (0..take_n).map(|k| lsm_ord[(start + k) % n].1).collect(),
                        )
                    } else if large_profile && flat_ord.len() > 250 {
                        (Vec::new(), Vec::new())
                    } else {
                        (
                            flat_ord.iter().map(|&(_, id)| id).collect(),
                            lsm_ord.iter().map(|&(_, id)| id).collect(),
                        )
                    };
                if !f_sub.is_empty() && !l_sub.is_empty() {
                    let f_mid = (f_sub.len() / 2).max(1);
                    let l_mid = (l_sub.len() / 2).max(1);
                    for (ci, f_chunk) in f_sub.chunks(f_mid).enumerate() {
                        let fp = flat.version_id();
                        backfill_column_subset(&mut flat, &cname, f_chunk, mult, bias)
                            .await
                            .unwrap();
                        record_ver_range(
                            &mut flat_ver_step,
                            fp,
                            flat.version_id(),
                            step * 100 + ci + 1,
                        );
                    }
                    for (ci, l_chunk) in l_sub.chunks(l_mid).enumerate() {
                        let lp = lsm.version_id();
                        expect_lsm_commit(
                            backfill_column_subset(&mut lsm, &cname, l_chunk, mult, bias).await,
                            &format!("seed={seed} step={step} op={step_label} chunk={ci}"),
                        );
                        record_ver_range(
                            &mut lsm_ver_step,
                            lp,
                            lsm.version_id(),
                            step * 100 + ci + 1,
                        );
                    }
                }
            }
        } else if roll < 48 {
            // 3. Re-backfill base column `val` (which shares a wide multi-column file!)
            step_label = "rebackfill_wide_col";
            let flat_ord = fragments_ordered_by_min_id(&flat).await;
            let lsm_ord = fragments_ordered_by_min_id(&lsm).await;
            if !flat_ord.is_empty() && !lsm_ord.is_empty() {
                let (f_sub, l_sub): (Vec<u64>, Vec<u64>) =
                    if strict_layout && flat_ord.len() == lsm_ord.len() {
                        let n = flat_ord.len();
                        let take_n = (n / 4).clamp(1, 16);
                        (
                            flat_ord.iter().take(take_n).map(|&(_, id)| id).collect(),
                            lsm_ord.iter().take(take_n).map(|&(_, id)| id).collect(),
                        )
                    } else if large_profile && flat_ord.len() > 250 {
                        (Vec::new(), Vec::new())
                    } else {
                        (
                            flat_ord.iter().map(|&(_, id)| id).collect(),
                            lsm_ord.iter().map(|&(_, id)| id).collect(),
                        )
                    };
                if !f_sub.is_empty() && !l_sub.is_empty() {
                    backfill_column_subset(&mut flat, "val", &f_sub, 17, step as i32)
                        .await
                        .unwrap();
                    expect_lsm_commit(
                        backfill_column_subset(&mut lsm, "val", &l_sub, 17, step as i32).await,
                        &format!("seed={seed} step={step} op={step_label}"),
                    );
                    record_ver_range(
                        &mut flat_ver_step,
                        f_prev_ver,
                        flat.version_id(),
                        step * 100,
                    );
                    record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
                }
            }
        } else if roll < 61 {
            // 4. Append new rows
            step_label = "append";
            let add_rows = cfg.rows_per_frag * (1 + rng.gen_range(3));
            let batch = cfg.make_batch(next_id, add_rows, &extra_cols, step as i32);
            let schema = batch.schema();
            next_id += add_rows as i32;
            let params = WriteParams {
                mode: WriteMode::Append,
                max_rows_per_file: cfg.rows_per_frag,
                enable_stable_row_ids: cfg.stable_row_ids,
                enable_v2_manifest_paths: true,
                ..Default::default()
            };
            flat = Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()),
                &flat_uri,
                Some(params.clone()),
            )
            .await
            .unwrap();
            lsm = expect_lsm_commit(
                Dataset::write(
                    RecordBatchIterator::new(vec![Ok(batch)], schema),
                    &lsm_uri,
                    Some(params),
                )
                .await,
                &format!("seed={seed} step={step} op={step_label}"),
            );
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 71 {
            // 5. Delete subset of rows (keep table non-empty and large tables large)
            step_label = "delete";
            let cur_rows = flat.count_rows(None).await.unwrap();
            if cur_rows > 12 {
                let modulo = if large_profile {
                    37 + rng.gen_range(29) as i32
                } else {
                    13 + rng.gen_range(15) as i32
                };
                let rem = rng.gen_range(modulo as usize) as i32;
                let pred = format!("id % {modulo} = {rem} AND id > 4");
                flat.delete(&pred).await.unwrap();
                expect_lsm_commit(
                    lsm.delete(&pred).await,
                    &format!("seed={seed} step={step} op={step_label}"),
                );
                record_ver_range(
                    &mut flat_ver_step,
                    f_prev_ver,
                    flat.version_id(),
                    step * 100,
                );
                record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
            }
        } else if roll < 78 {
            // 6. Update subset of rows
            step_label = "update";
            let modulo = 9 + rng.gen_range(9) as i32;
            let rem = rng.gen_range(modulo as usize) as i32;
            let pred = format!("id % {modulo} = {rem}");
            let expr = format!("val + {}", 1 + (step % 7));
            let res_f = UpdateBuilder::new(Arc::new(flat.clone()))
                .update_where(&pred)
                .unwrap()
                .set("val", &expr)
                .unwrap()
                .build()
                .unwrap()
                .execute()
                .await
                .unwrap();
            flat = (*res_f.new_dataset).clone();
            let res_l = expect_lsm_commit(
                UpdateBuilder::new(Arc::new(lsm.clone()))
                    .update_where(&pred)
                    .unwrap()
                    .set("val", &expr)
                    .unwrap()
                    .build()
                    .unwrap()
                    .execute()
                    .await,
                &format!("seed={seed} step={step} op={step_label}"),
            );
            lsm = (*res_l.new_dataset).clone();
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 85 {
            // 7. Merge insert (update a few matched rows + insert 2 new rows)
            step_label = "merge_insert";
            let update_start = (next_id / 2).max(0);
            let b_upd = cfg.make_batch(update_start, 2, &extra_cols, (step as i32) + 100);
            let b_ins = cfg.make_batch(next_id, 2, &extra_cols, (step as i32) + 200);
            next_id += 2;
            let schema = b_upd.schema();
            {
                let reader = RecordBatchIterator::new(
                    vec![Ok(b_upd.clone()), Ok(b_ins.clone())],
                    schema.clone(),
                );
                let mut builder =
                    MergeInsertBuilder::try_new(Arc::new(flat.clone()), vec!["id".into()]).unwrap();
                builder
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::InsertAll);
                let job = builder.try_build().unwrap();
                let (new_ds, _) = job.execute_reader(Box::new(reader)).await.unwrap();
                flat = (*new_ds).clone();
            }
            {
                let reader = RecordBatchIterator::new(vec![Ok(b_upd), Ok(b_ins)], schema);
                let mut builder =
                    MergeInsertBuilder::try_new(Arc::new(lsm.clone()), vec!["id".into()]).unwrap();
                builder
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::InsertAll);
                let job = builder.try_build().unwrap();
                let (new_ds, _) = expect_lsm_commit(
                    job.execute_reader(Box::new(reader)).await,
                    &format!("seed={seed} step={step} op={step_label}"),
                );
                lsm = (*new_ds).clone();
            }
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 90 {
            // 8. Add column with SQL values
            step_label = "add_col_values";
            if extra_cols.len() >= 10 {
                let drop_name = extra_cols.remove(0);
                flat.drop_columns(&[drop_name.as_str()]).await.unwrap();
                expect_lsm_commit(
                    lsm.drop_columns(&[drop_name.as_str()]).await,
                    &format!("seed={seed} step={step} op={step_label} drop_oldest_col"),
                );
            }
            let cname = format!("calc_{next_col_idx}");
            next_col_idx += 1;
            let expr = format!("CAST(id + {} AS INT)", step % 17);
            flat.add_columns(
                NewColumnTransform::SqlExpressions(vec![(cname.clone(), expr.clone())]),
                None,
                None,
            )
            .await
            .unwrap();
            expect_lsm_commit(
                lsm.add_columns(
                    NewColumnTransform::SqlExpressions(vec![(cname.clone(), expr)]),
                    None,
                    None,
                )
                .await,
                &format!("seed={seed} step={step} op={step_label}"),
            );
            extra_cols.push(cname);
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 95 && !extra_cols.is_empty() {
            // 9. Rename or drop an extra column
            if extra_cols.len() >= 3 && rng.gen_bool(1, 2) {
                step_label = "drop_col";
                let idx = rng.gen_range(extra_cols.len());
                let cname = extra_cols.remove(idx);
                flat.drop_columns(&[cname.as_str()]).await.unwrap();
                expect_lsm_commit(
                    lsm.drop_columns(&[cname.as_str()]).await,
                    &format!("seed={seed} step={step} op={step_label}"),
                );
            } else {
                step_label = "rename_col";
                let idx = rng.gen_range(extra_cols.len());
                let old_name = extra_cols[idx].clone();
                let new_name = format!("ren_{next_col_idx}");
                next_col_idx += 1;
                let alt_f = ColumnAlteration::new(old_name.clone()).rename(new_name.clone());
                flat.alter_columns(&[alt_f]).await.unwrap();
                let alt_l = ColumnAlteration::new(old_name).rename(new_name.clone());
                expect_lsm_commit(
                    lsm.alter_columns(&[alt_l]).await,
                    &format!("seed={seed} step={step} op={step_label}"),
                );
                extra_cols[idx] = new_name;
            }
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 100 {
            // 10. Compact fragments
            step_label = "compact_fragments";
            let target_rows = if large_profile {
                cfg.rows_per_frag
            } else {
                cfg.rows_per_frag * 2
            };
            let opts = CompactionOptions {
                target_rows_per_fragment: target_rows,
                materialize_deletions: true,
                materialize_deletions_threshold: 0.0,
                num_threads: Some(1),
                ..Default::default()
            };
            compact_files(&mut flat, opts.clone(), None).await.unwrap();
            expect_lsm_commit(
                compact_files(&mut lsm, opts, None).await,
                &format!("seed={seed} step={step} op={step_label}"),
            );
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 109 {
            // 11. Repack columns with max_data_files_per_fragment
            step_label = "repack_columns";
            let opts = CompactionOptions {
                target_rows_per_fragment: cfg.rows_per_frag,
                max_data_files_per_fragment: Some(1),
                materialize_deletions: false,
                num_threads: Some(1),
                ..Default::default()
            };
            compact_files(&mut flat, opts.clone(), None).await.unwrap();
            expect_lsm_commit(
                compact_files(&mut lsm, opts, None).await,
                &format!("seed={seed} step={step} op={step_label}"),
            );
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 114 {
            // 12. Index create / optimize / drop
            step_label = "index_op";
            let existing = flat.load_indices().await.unwrap();
            let has_fts = existing.iter().any(|i| i.name == "text_fts");
            let has_val_idx = existing.iter().any(|i| i.name == "val_btree");
            if !has_fts && rng.gen_bool(1, 2) {
                let params = InvertedIndexParams::default().with_position(false);
                flat.create_index(
                    &["text"],
                    IndexType::Inverted,
                    Some("text_fts".to_string()),
                    &params,
                    true,
                )
                .await
                .unwrap();
                expect_lsm_commit(
                    lsm.create_index(
                        &["text"],
                        IndexType::Inverted,
                        Some("text_fts".to_string()),
                        &params,
                        true,
                    )
                    .await,
                    &format!("seed={seed} step={step} op={step_label} create_fts"),
                );
            } else if !has_val_idx {
                flat.create_index(
                    &["val"],
                    IndexType::Scalar,
                    Some("val_btree".to_string()),
                    &ScalarIndexParams::default(),
                    true,
                )
                .await
                .unwrap();
                expect_lsm_commit(
                    lsm.create_index(
                        &["val"],
                        IndexType::Scalar,
                        Some("val_btree".to_string()),
                        &ScalarIndexParams::default(),
                        true,
                    )
                    .await,
                    &format!("seed={seed} step={step} op={step_label} create_btree"),
                );
            } else if rng.gen_bool(2, 3) {
                flat.optimize_indices(&OptimizeOptions::new())
                    .await
                    .unwrap();
                expect_lsm_commit(
                    lsm.optimize_indices(&OptimizeOptions::new()).await,
                    &format!("seed={seed} step={step} op={step_label} optimize"),
                );
            } else {
                flat.drop_index("val_btree").await.unwrap();
                expect_lsm_commit(
                    lsm.drop_index("val_btree").await,
                    &format!("seed={seed} step={step} op={step_label} drop_index"),
                );
            }
            record_ver_range(
                &mut flat_ver_step,
                f_prev_ver,
                flat.version_id(),
                step * 100,
            );
            record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
        } else if roll < 116 && saved_pairs.len() >= 2 {
            // 13. Restore an older version
            step_label = "restore_older";
            let pick = rng.gen_range(saved_pairs.len() - 1);
            let (fv, lv, _) = saved_pairs[pick];
            // Check both versions still exist (in case cleanup removed old ones)
            let flat_has = flat
                .versions()
                .await
                .unwrap()
                .iter()
                .any(|v| v.version == fv);
            let lsm_has = lsm
                .versions()
                .await
                .unwrap()
                .iter()
                .any(|v| v.version == lv);
            if flat_has && lsm_has {
                flat = flat.checkout_version(fv).await.unwrap();
                flat.restore().await.unwrap();
                lsm = lsm.checkout_version(lv).await.unwrap();
                expect_lsm_commit(
                    lsm.restore().await,
                    &format!("seed={seed} step={step} op={step_label}"),
                );
                // Resync extra_cols from restored schema
                extra_cols = flat
                    .schema()
                    .fields
                    .iter()
                    .map(|f| f.name.clone())
                    .filter(|n| !matches!(n.as_str(), "id" | "val" | "text" | "meta" | "blob"))
                    .collect();
                record_ver_range(
                    &mut flat_ver_step,
                    f_prev_ver,
                    flat.version_id(),
                    step * 100,
                );
                record_ver_range(&mut lsm_ver_step, l_prev_ver, lsm.version_id(), step * 100);
            }
        } else if roll < 120 {
            // 14. Branch or shallow clone + keep writing on it
            step_label = "branch_or_clone";
            let b_batch = cfg.make_batch(next_id + 10_000, 2, &extra_cols, 77);
            let b_schema = b_batch.schema();
            let b_params = WriteParams {
                mode: WriteMode::Append,
                max_rows_per_file: 2,
                enable_stable_row_ids: cfg.stable_row_ids,
                enable_v2_manifest_paths: true,
                ..Default::default()
            };
            if rng.gen_bool(1, 2) {
                let clone_flat = dir
                    .path()
                    .join(format!("clone_flat_{step}.lance"))
                    .to_str()
                    .unwrap()
                    .to_string();
                let clone_lsm = dir
                    .path()
                    .join(format!("clone_lsm_{step}.lance"))
                    .to_str()
                    .unwrap()
                    .to_string();
                let fv = flat.version_id();
                let lv = lsm.version_id();
                let _ = flat.shallow_clone(&clone_flat, fv, None).await.unwrap();
                let _ = lsm.shallow_clone(&clone_lsm, lv, None).await.unwrap();
                let _ = Dataset::write(
                    RecordBatchIterator::new(vec![Ok(b_batch.clone())], b_schema.clone()),
                    &clone_flat,
                    Some(b_params.clone()),
                )
                .await
                .unwrap();
                let _ = Dataset::write(
                    RecordBatchIterator::new(vec![Ok(b_batch)], b_schema),
                    &clone_lsm,
                    Some(b_params),
                )
                .await
                .unwrap();
                compare_flat_and_lsm(
                    &clone_flat,
                    &clone_lsm,
                    cfg.stable_row_ids && row_id_order_deterministic,
                    None,
                    None,
                    strict_layout,
                    &format!("seed={seed} step={step} shallow_clone"),
                )
                .await;
                let _ = std::fs::remove_dir_all(&clone_flat);
                let _ = std::fs::remove_dir_all(&clone_lsm);
            } else {
                let bname = format!("br_{step}");
                let fv = flat.version_id();
                let lv = lsm.version_id();
                let mut bf = flat.create_branch(&bname, fv, None).await.unwrap();
                let mut bl = lsm.create_branch(&bname, lv, None).await.unwrap();
                bf.append(
                    RecordBatchIterator::new(vec![Ok(b_batch.clone())], b_schema.clone()),
                    Some(b_params.clone()),
                )
                .await
                .unwrap();
                bl.append(
                    RecordBatchIterator::new(vec![Ok(b_batch)], b_schema),
                    Some(b_params),
                )
                .await
                .unwrap();
                let bf_rows = read_canonical_rows(&bf, false, None).await;
                let bl_rows = read_canonical_rows(&bl, false, None).await;
                assert_eq!(
                    bf_rows, bl_rows,
                    "seed={seed} step={step} branch rows mismatch"
                );
            }
        } else if roll < 122 {
            // 15. Cleanup old versions (safe: retain recent versions)
            step_label = "cleanup_old_versions";
            let policy = CleanupPolicyBuilder::default()
                .before_timestamp(chrono::Utc::now() - TimeDelta::seconds(0))
                .delete_unverified(false)
                .build();
            let _ = cleanup_old_versions(&flat, policy.clone()).await.unwrap();
            let _ = cleanup_old_versions(&lsm, policy).await.unwrap();
            // Refresh saved_pairs to only those still present
            let fvers: BTreeSet<u64> = flat
                .versions()
                .await
                .unwrap()
                .into_iter()
                .map(|v| v.version)
                .collect();
            let lvers: BTreeSet<u64> = lsm
                .versions()
                .await
                .unwrap()
                .into_iter()
                .map(|v| v.version)
                .collect();
            saved_pairs.retain(|(fv, lv, _)| fvers.contains(fv) && lvers.contains(lv));
        } else if roll < 132 {
            // 16. Stale-handle commit (3 to 20 versions behind; backfill half the time, append half)
            step_label = "stale_handle_commit";
            let mut sf = open_cold(&flat_uri).await;
            let mut sl = open_cold(&lsm_uri).await;
            let lag = 3 + rng.gen_range(18); // 3..=20 versions behind
            let mut do_stale_backfill = rng.gen_bool(1, 2);

            let (stale_col, stale_f_ids, stale_l_ids, disjoint_f_id, disjoint_l_id) =
                if do_stale_backfill {
                    let stale_f_ord = fragments_ordered_by_min_id(&sf).await;
                    let stale_l_ord = fragments_ordered_by_min_id(&sl).await;
                    let col = if !extra_cols.is_empty() {
                        extra_cols[rng.gen_range(extra_cols.len())].clone()
                    } else {
                        "val".to_string()
                    };
                    if strict_layout
                        && !stale_f_ord.is_empty()
                        && stale_f_ord.len() == stale_l_ord.len()
                    {
                        let take_n = (1 + rng.gen_range(4)).min(stale_f_ord.len().max(1));
                        let f_ids: Vec<u64> =
                            stale_f_ord[..take_n].iter().map(|&(_, id)| id).collect();
                        let l_ids: Vec<u64> =
                            stale_l_ord[..take_n].iter().map(|&(_, id)| id).collect();
                        let (df, dl) = if stale_f_ord.len() > take_n {
                            (
                                Some(stale_f_ord.last().unwrap().1),
                                Some(stale_l_ord.last().unwrap().1),
                            )
                        } else {
                            (None, None)
                        };
                        (col, f_ids, l_ids, df, dl)
                    } else if !stale_f_ord.is_empty()
                        && !stale_l_ord.is_empty()
                        && (!large_profile || stale_f_ord.len() <= 128)
                    {
                        let f_ids: Vec<u64> = stale_f_ord.iter().map(|&(_, id)| id).collect();
                        let l_ids: Vec<u64> = stale_l_ord.iter().map(|&(_, id)| id).collect();
                        (col, f_ids, l_ids, None, None)
                    } else {
                        do_stale_backfill = false;
                        (String::new(), Vec::new(), Vec::new(), None, None)
                    }
                } else {
                    (String::new(), Vec::new(), Vec::new(), None, None)
                };

            // Advance main by `lag` commits (appends + optional disjoint backfill so stale handle
            // must rebase across appends, backfills, flushes, and merges).
            for k in 0..lag {
                if k == lag / 2
                    && let (Some(df), Some(dl)) = (disjoint_f_id, disjoint_l_id)
                {
                    let fp = flat.version_id();
                    let lp = lsm.version_id();
                    backfill_column_subset(&mut flat, &stale_col, &[df], 13, (step + k) as i32)
                        .await
                        .unwrap();
                    expect_lsm_commit(
                        backfill_column_subset(&mut lsm, &stale_col, &[dl], 13, (step + k) as i32)
                            .await,
                        &format!("seed={seed} step={step} op={step_label} advance_backfill k={k}"),
                    );
                    record_ver_range(
                        &mut flat_ver_step,
                        fp,
                        flat.version_id(),
                        step * 100 + k + 1,
                    );
                    record_ver_range(&mut lsm_ver_step, lp, lsm.version_id(), step * 100 + k + 1);
                    continue;
                }
                let b = cfg.make_batch(next_id, cfg.rows_per_frag, &extra_cols, (step + k) as i32);
                next_id += cfg.rows_per_frag as i32;
                let sch = b.schema();
                let p = WriteParams {
                    mode: WriteMode::Append,
                    max_rows_per_file: cfg.rows_per_frag,
                    enable_stable_row_ids: cfg.stable_row_ids,
                    enable_v2_manifest_paths: true,
                    ..Default::default()
                };
                let fp = flat.version_id();
                let lp = lsm.version_id();
                flat = Dataset::write(
                    RecordBatchIterator::new(vec![Ok(b.clone())], sch.clone()),
                    &flat_uri,
                    Some(p.clone()),
                )
                .await
                .unwrap();
                lsm = expect_lsm_commit(
                    Dataset::write(
                        RecordBatchIterator::new(vec![Ok(b)], sch),
                        &lsm_uri,
                        Some(p),
                    )
                    .await,
                    &format!("seed={seed} step={step} op={step_label} advance_append k={k}"),
                );
                record_ver_range(
                    &mut flat_ver_step,
                    fp,
                    flat.version_id(),
                    step * 100 + k + 1,
                );
                record_ver_range(&mut lsm_ver_step, lp, lsm.version_id(), step * 100 + k + 1);
            }
            if !no_compact {
                let _ = lsm
                    .compact_metadata(
                        LsmDomain::Frag,
                        Some(cfg.lsm_config(CompactionPolicy::Default)),
                    )
                    .await
                    .unwrap();
            }
            // Now commit via the stale handles (backfill half of the time, append half of the time)!
            let fp = flat.version_id();
            let lp = lsm.version_id();
            if do_stale_backfill {
                backfill_column_subset(&mut sf, &stale_col, &stale_f_ids, 31, step as i32 + 50)
                    .await
                    .unwrap();
                expect_lsm_commit(
                    backfill_column_subset(&mut sl, &stale_col, &stale_l_ids, 31, step as i32 + 50)
                        .await,
                    &format!("seed={seed} step={step} op={step_label} stale_backfill lag={lag}"),
                );
                stats.stale_backfills += 1;
            } else {
                let b = cfg.make_batch(next_id, cfg.rows_per_frag, &extra_cols, step as i32 + 50);
                next_id += cfg.rows_per_frag as i32;
                let sch = b.schema();
                let p = WriteParams {
                    mode: WriteMode::Append,
                    max_rows_per_file: cfg.rows_per_frag,
                    enable_stable_row_ids: cfg.stable_row_ids,
                    enable_v2_manifest_paths: true,
                    ..Default::default()
                };
                sf.append(
                    RecordBatchIterator::new(vec![Ok(b.clone())], sch.clone()),
                    Some(p.clone()),
                )
                .await
                .unwrap();
                expect_lsm_commit(
                    sl.append(RecordBatchIterator::new(vec![Ok(b)], sch), Some(p))
                        .await,
                    &format!("seed={seed} step={step} op={step_label} stale_append lag={lag}"),
                );
                stats.stale_appends += 1;
            }
            flat = open_cold(&flat_uri).await;
            lsm = open_cold(&lsm_uri).await;
            record_ver_range(&mut flat_ver_step, fp, flat.version_id(), step * 100 + 50);
            record_ver_range(&mut lsm_ver_step, lp, lsm.version_id(), step * 100 + 50);
        } else {
            // 17. Concurrent writers (disjoint fragments) + optional metadata compaction races
            step_label = "concurrent_and_compact_meta";
            let flat_ord = fragments_ordered_by_min_id(&flat).await;
            let lsm_ord = fragments_ordered_by_min_id(&lsm).await;
            if strict_layout
                && flat_ord.len() >= 4
                && flat_ord.len() == lsm_ord.len()
                && !extra_cols.is_empty()
                && rng.gen_bool(1, 2)
            {
                let cname = extra_cols[rng.gen_range(extra_cols.len())].clone();
                let f_id_a = flat_ord[0].1;
                let f_id_b = flat_ord[flat_ord.len() - 1].1;
                let l_id_a = lsm_ord[0].1;
                let l_id_b = lsm_ord[lsm_ord.len() - 1].1;
                let mut f1 = open_cold(&flat_uri).await;
                let mut f2 = open_cold(&flat_uri).await;
                let mut l1 = open_cold(&lsm_uri).await;
                let mut l2 = open_cold(&lsm_uri).await;
                let c_a = cname.clone();
                let c_b = cname.clone();
                let f_ids_a = [f_id_a];
                let f_ids_b = [f_id_b];
                let l_ids_a = [l_id_a];
                let l_ids_b = [l_id_b];
                let (rf1, rf2) = tokio::join!(
                    backfill_column_subset(&mut f1, &c_a, &f_ids_a, 23, step as i32),
                    backfill_column_subset(&mut f2, &c_b, &f_ids_b, 29, step as i32),
                );
                rf1.unwrap();
                rf2.unwrap();
                if no_compact {
                    let (rl1, rl2) = tokio::join!(
                        backfill_column_subset(&mut l1, &cname, &l_ids_a, 23, step as i32),
                        backfill_column_subset(&mut l2, &cname, &l_ids_b, 29, step as i32),
                    );
                    expect_lsm_commit(
                        rl1,
                        &format!("seed={seed} step={step} op={step_label} concurrent_bf_1"),
                    );
                    expect_lsm_commit(
                        rl2,
                        &format!("seed={seed} step={step} op={step_label} concurrent_bf_2"),
                    );
                } else {
                    let mut lc = open_cold(&lsm_uri).await;
                    let compact_cfg = cfg.lsm_config(if rng.gen_bool(1, 2) {
                        CompactionPolicy::Default
                    } else {
                        CompactionPolicy::MergeL1
                    });
                    let (rl1, rl2, rlc) = tokio::join!(
                        backfill_column_subset(&mut l1, &cname, &l_ids_a, 23, step as i32),
                        backfill_column_subset(&mut l2, &cname, &l_ids_b, 29, step as i32),
                        lc.compact_metadata(LsmDomain::Frag, Some(compact_cfg)),
                    );
                    expect_lsm_commit(
                        rl1,
                        &format!("seed={seed} step={step} op={step_label} concurrent_bf_1"),
                    );
                    expect_lsm_commit(
                        rl2,
                        &format!("seed={seed} step={step} op={step_label} concurrent_bf_2"),
                    );
                    let _ = rlc.unwrap();
                }
                flat = open_cold(&flat_uri).await;
                lsm = open_cold(&lsm_uri).await;
                // Concurrent commits can land in either order -> last_updated_at_version order may differ
                row_id_order_deterministic = false;
            } else {
                // Concurrent appends on disjoint handles
                let b1 = cfg.make_batch(next_id, cfg.rows_per_frag, &extra_cols, step as i32);
                next_id += cfg.rows_per_frag as i32;
                let b2 = cfg.make_batch(next_id, cfg.rows_per_frag, &extra_cols, step as i32 + 1);
                next_id += cfg.rows_per_frag as i32;
                let sch = b1.schema();
                let p = WriteParams {
                    mode: WriteMode::Append,
                    max_rows_per_file: cfg.rows_per_frag,
                    enable_stable_row_ids: cfg.stable_row_ids,
                    enable_v2_manifest_paths: true,
                    ..Default::default()
                };
                let mut f1 = open_cold(&flat_uri).await;
                let mut f2 = open_cold(&flat_uri).await;
                let mut l1 = open_cold(&lsm_uri).await;
                let mut l2 = open_cold(&lsm_uri).await;
                let (rf1, rf2) = tokio::join!(
                    f1.append(
                        RecordBatchIterator::new(vec![Ok(b1.clone())], sch.clone()),
                        Some(p.clone())
                    ),
                    f2.append(
                        RecordBatchIterator::new(vec![Ok(b2.clone())], sch.clone()),
                        Some(p.clone())
                    ),
                );
                rf1.unwrap();
                rf2.unwrap();
                let (rl1, rl2) = tokio::join!(
                    l1.append(
                        RecordBatchIterator::new(vec![Ok(b1)], sch.clone()),
                        Some(p.clone())
                    ),
                    l2.append(RecordBatchIterator::new(vec![Ok(b2)], sch), Some(p)),
                );
                expect_lsm_commit(
                    rl1,
                    &format!("seed={seed} step={step} op={step_label} concurrent_append_1"),
                );
                expect_lsm_commit(
                    rl2,
                    &format!("seed={seed} step={step} op={step_label} concurrent_append_2"),
                );
                flat = open_cold(&flat_uri).await;
                lsm = open_cold(&lsm_uri).await;
                row_id_order_deterministic = false;
                strict_layout = false;
            }
        }

        stats.bump(step_label);
        stats.commits_executed += 1;

        // Periodically run compact_metadata on LSM unless NO_COMPACT mode is enabled.
        if !no_compact && step % 3 == 0 {
            let policy = match rng.gen_range(3) {
                0 => CompactionPolicy::Default,
                1 => CompactionPolicy::MergeL1,
                _ => CompactionPolicy::FullDrain,
            };
            let _ = lsm
                .compact_metadata(LsmDomain::Frag, Some(cfg.lsm_config(policy)))
                .await
                .unwrap();
            if step % 9 == 0 {
                let _ = lsm
                    .compact_metadata(LsmDomain::Idx, Some(cfg.lsm_config(policy)))
                    .await
                    .unwrap();
            }
        }

        // Inspect EVERY LSM version committed during this step (including multi-commit
        // backfills, stale-handle advance loops, and concurrent commits).
        stats
            .inspect_new_lsm_versions(
                &lsm,
                &lsm_reader,
                &mut last_inspected_ver,
                &mut prev_l2,
                no_compact,
                seed,
            )
            .await;

        // About 1 in 50 steps: abort a writer partway through its commit and verify recovery.
        if step % 47 == 0 {
            let abort_handler = Arc::new(AbortOnceCommitHandler {
                inner: lsm.commit_handler().clone(),
                armed: AtomicBool::new(true),
            });
            let before_v = lsm.version_id();
            let abort_ds = DatasetBuilder::from_uri(&lsm_uri)
                .with_session(Arc::new(Session::default()))
                .with_commit_handler(abort_handler)
                .load()
                .await
                .unwrap();
            let frags = abort_ds.load_all_fragments().await.unwrap();
            let res = if let Some(first_frag) = frags.first() {
                if let Some(ff) = abort_ds
                    .load_file_fragment(first_frag.id as usize)
                    .await
                    .unwrap()
                {
                    let phys = ff.physical_rows().await.unwrap();
                    let vals = vec![777_777i32; phys];
                    let batch = RecordBatch::try_new(
                        Arc::new(ArrowSchema::new(vec![ArrowField::new(
                            "val",
                            DataType::Int32,
                            false,
                        )])),
                        vec![Arc::new(Int32Array::from(vals))],
                    )
                    .unwrap();
                    let proj = abort_ds.schema().project(&["val"]).unwrap();
                    let rep = ff
                        .write_columns(futures::stream::iter([Ok(batch)]), &proj)
                        .await
                        .unwrap();
                    let tx = Transaction::new(
                        abort_ds.version_id(),
                        Operation::DataReplacement {
                            replacements: vec![rep],
                            data_change: true,
                        },
                        None,
                    );
                    CommitBuilder::new(Arc::new(abort_ds)).execute(tx).await
                } else {
                    Err(lance_core::Error::io("no fragment"))
                }
            } else {
                Err(lance_core::Error::io("empty table"))
            };
            assert!(
                res.is_err(),
                "seed={seed} step={step}: injected abort should fail"
            );
            let reopened = open_cold(&lsm_uri).await;
            assert_eq!(
                reopened.version_id(),
                before_v,
                "seed={seed} step={step}: aborted commit changed version"
            );
            lsm = reopened;
            stats.interrupted_aborts += 1;
        }

        // Compare after EVERY step!
        let check_row_id = cfg.stable_row_ids && row_id_order_deterministic;
        let check_versions = cfg.stable_row_ids && row_id_order_deterministic;
        compare_flat_and_lsm(
            &flat_uri,
            &lsm_uri,
            check_row_id,
            if check_versions {
                Some(&flat_ver_step)
            } else {
                None
            },
            if check_versions {
                Some(&lsm_ver_step)
            } else {
                None
            },
            strict_layout,
            &format!("seed={seed} step={step} op={step_label}"),
        )
        .await;

        saved_pairs.push((flat.version_id(), lsm.version_id(), check_row_id));
        if saved_pairs.len() > 24 {
            saved_pairs.remove(0);
        }

        // Every 50 commits, open a few older versions and compare them!
        if stats.commits_executed % 50 == 0 && saved_pairs.len() >= 2 {
            let fvers: BTreeSet<u64> = flat
                .versions()
                .await
                .unwrap()
                .into_iter()
                .map(|v| v.version)
                .collect();
            let lvers: BTreeSet<u64> = lsm
                .versions()
                .await
                .unwrap()
                .into_iter()
                .map(|v| v.version)
                .collect();
            for &(fv, lv, det_rid) in saved_pairs.iter().step_by((saved_pairs.len() / 3).max(1)) {
                if fvers.contains(&fv) && lvers.contains(&lv) {
                    compare_historical_version(
                        &flat_uri,
                        &lsm_uri,
                        fv,
                        lv,
                        det_rid,
                        &format!("seed={seed} step={step} history"),
                    )
                    .await;
                    stats.history_checks += 1;
                }
            }
        }

        if verbose {
            eprintln!(
                "[seed={seed} step={step} op={step_label}] flat_v={} lsm_v={} rows={} patches={} upserts={} normal_flushes={} normal_merges={} flushes={} merges={}",
                flat.version_id(),
                lsm.version_id(),
                flat.count_rows(None).await.unwrap(),
                stats.patch_data_files_notes,
                stats.full_upsert_records,
                stats.normal_flushes,
                stats.normal_merges,
                stats.flushes,
                stats.merges,
            );
        }

        step += 1;
    }

    if !cfg.allow_racing_writers {
        assert!(
            strict_layout && row_id_order_deterministic,
            "seed={seed}: non-racing seed unexpectedly relaxed strict checks"
        );
    }

    println!(
        "SEED_SUMMARY seed={seed} profile={} no_compact={no_compact} racing={} stable_row_ids={} nested={} blob={} init_frags={} steps={} lsm_versions={} normal_merges={} normal_flushes={} l2_promotions={} inline_base_rewrites={} ext_l2_vers={} ext_sb_vers={} history_checks={} aborts={} patch_notes={} del_notes={} full_upserts={} removes={} flushes={} merges={} stale_backfills={} stale_appends={} ops={:?}",
        if large_profile { "large" } else { "small" },
        cfg.allow_racing_writers,
        cfg.stable_row_ids,
        cfg.has_nested,
        cfg.has_blob,
        cfg.initial_frags,
        stats.commits_executed,
        stats.lsm_versions_inspected,
        stats.normal_merges,
        stats.normal_flushes,
        stats.l2_promotions,
        stats.inline_base_rewrites,
        stats.external_l2_versions,
        stats.external_sb_versions,
        stats.history_checks,
        stats.interrupted_aborts,
        stats.patch_data_files_notes,
        stats.replace_deletion_notes,
        stats.full_upsert_records,
        stats.remove_fragment_notes,
        stats.flushes,
        stats.merges,
        stats.stale_backfills,
        stats.stale_appends,
        stats.op_counts,
    );
    stats
}

/// Fast (< 1s) regression seed hitting backfill, replace, repack, and merge.
#[tokio::test]
async fn manifest_lsm_random_fast_smoke() {
    let cfg = TableConfig {
        stable_row_ids: true,
        allow_racing_writers: false,
        has_nested: true,
        has_blob: false,
        has_initial_index: false,
        large_profile: false,
        initial_frags: 6,
        rows_per_frag: 2,
    };
    let dir = tempfile::tempdir().unwrap();
    let flat_uri = dir.path().join("flat.lance").to_str().unwrap().to_string();
    let lsm_uri = dir.path().join("lsm.lance").to_str().unwrap().to_string();
    let init_batch = cfg.make_batch(0, 12, &[], 0);
    let params = WriteParams {
        max_rows_per_file: 2,
        enable_stable_row_ids: true,
        enable_v2_manifest_paths: true,
        ..Default::default()
    };
    let mut flat = Dataset::write(
        RecordBatchIterator::new(vec![Ok(init_batch.clone())], cfg.base_schema()),
        &flat_uri,
        Some(params.clone()),
    )
    .await
    .unwrap();
    let mut lsm = Dataset::write(
        RecordBatchIterator::new(vec![Ok(init_batch)], cfg.base_schema()),
        &lsm_uri,
        Some(params),
    )
    .await
    .unwrap();
    lsm.upgrade_manifest_to_lsm(Some(cfg.lsm_config(CompactionPolicy::Default)))
        .await
        .unwrap();

    // 1. Add empty column + backfill (PatchDataFiles append)
    let new_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "score",
        DataType::Int32,
        true,
    )]));
    for ds in [&mut flat, &mut lsm] {
        ds.add_columns(NewColumnTransform::AllNulls(new_schema.clone()), None, None)
            .await
            .unwrap();
    }
    let all_ids: Vec<u64> = (0..6).collect();
    backfill_column_subset(&mut flat, "score", &all_ids, 5, 1)
        .await
        .unwrap();
    backfill_column_subset(&mut lsm, "score", &all_ids, 5, 1)
        .await
        .unwrap();

    // 2. Replace same column twice before merge (forces two PatchDataFiles on same slot to coalesce!)
    backfill_column_subset(&mut flat, "score", &all_ids, 9, 100)
        .await
        .unwrap();
    backfill_column_subset(&mut lsm, "score", &all_ids, 9, 100)
        .await
        .unwrap();
    backfill_column_subset(&mut flat, "score", &[0, 2, 4], 13, 500)
        .await
        .unwrap();
    backfill_column_subset(&mut lsm, "score", &[0, 2, 4], 13, 500)
        .await
        .unwrap();

    // 3. Flush + Merge (coalesces PatchDataFiles in L0/L1 into L2!)
    assert!(
        lsm.compact_metadata(
            LsmDomain::Frag,
            Some(cfg.lsm_config(CompactionPolicy::FullDrain))
        )
        .await
        .unwrap()
    );
    compare_flat_and_lsm(
        &flat_uri,
        &lsm_uri,
        true,
        None,
        None,
        true,
        "smoke after merge",
    )
    .await;

    // 4. Repack columns with max_data_files_per_fragment = 1
    let repack_opts = CompactionOptions {
        target_rows_per_fragment: 2,
        max_data_files_per_fragment: Some(1),
        materialize_deletions: false,
        ..Default::default()
    };
    compact_files(&mut flat, repack_opts.clone(), None)
        .await
        .unwrap();
    compact_files(&mut lsm, repack_opts, None).await.unwrap();

    // 5. Re-backfill column that now shares the repacked file + FullDrain merge
    backfill_column_subset(&mut flat, "score", &[0, 1, 2], 19, 900)
        .await
        .unwrap();
    backfill_column_subset(&mut lsm, "score", &[0, 1, 2], 19, 900)
        .await
        .unwrap();
    let _ = lsm
        .compact_metadata(
            LsmDomain::Frag,
            Some(cfg.lsm_config(CompactionPolicy::FullDrain)),
        )
        .await
        .unwrap();

    compare_flat_and_lsm(&flat_uri, &lsm_uri, true, None, None, true, "smoke final").await;
}

/// Env-driven long randomized differential runner.
#[tokio::test]
#[ignore]
async fn manifest_lsm_random_env() {
    let seed: u64 = std::env::var("LSM_RANDOM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(42);
    let commits: usize = std::env::var("LSM_RANDOM_COMMITS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(120);
    let stop_epoch: Option<u64> = std::env::var("LSM_RANDOM_STOP_EPOCH")
        .ok()
        .and_then(|s| s.parse().ok());
    let large_profile = std::env::var("LSM_RANDOM_PROFILE")
        .map(|s| s.eq_ignore_ascii_case("large"))
        .unwrap_or(false);
    let no_compact = std::env::var("LSM_RANDOM_NO_COMPACT")
        .map(|s| s == "1")
        .unwrap_or(false);
    let verbose = std::env::var("LSM_RANDOM_VERBOSE")
        .map(|s| s == "1")
        .unwrap_or(false);

    let _stats = run_random_seed(
        seed,
        commits,
        stop_epoch,
        large_profile,
        no_compact,
        verbose,
    )
    .await;
}
