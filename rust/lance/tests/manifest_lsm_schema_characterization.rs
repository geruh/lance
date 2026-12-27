// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Executable schema-evolution and mutation characterization tests (`PC-API.md` §3).
//!
//! Compares Flat and external Manifest LSM behavior against **independent expected values**
//! (never inferring correctness from Flat alone) with structured first-divergence diagnostics:
//! - CHAR-1a: Flat drop -> upgrade to external LSM -> `AllNulls` nullable string replacement.
//! - CHAR-1b: Drop after upgrade (with pre-existing `label` and `id` indices) -> `AllNulls`.
//! - CHAR-2a: Disjoint numeric replacement (`SqlExpressions`) for drop-before and drop-after.
//! - CHAR-2b: Non-reused control field (`tag_num`, plus `AllNulls` control) without prior drop.
//! - CHAR-2c: Concurrent field-ID allocation retry / conflict characterization.
//! - CHAR-3: Staged read visibility, isolation, atomic `CompositeOperation` commit, historical
//!   reads, cold reopen, and single-op live delete, plus cold `IOTracker` measurement of
//!   `staged_parent_manifest` (`staged.rs:499-512`).
//! - CHAR-4: Flat restore eligibility before/after unactivated LSM cutover vs explicit
//!   `FLAG_NON_REUSABLE_FIELD_IDS` activation.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::StreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::Operation;
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::Error;
use lance_core::datatypes::Schema as LanceSchema;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::IOTracker;
use lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
use lance_table::format::{Fragment, LsmDomain};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::transaction::Transaction;
use rstest::rstest;

fn lsm_config_external() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
}

fn id_label_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("label", DataType::Utf8, false),
    ]))
}

fn label_for_id(id: i32) -> String {
    let ch = (b'a' + (id.rem_euclid(26) as u8)) as char;
    ch.to_string()
}

fn make_id_label_batch(start: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count).collect();
    let labels: Vec<String> = ids.iter().copied().map(label_for_id).collect();
    RecordBatch::try_new(
        id_label_schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .expect("valid id/label batch")
}

async fn write_base_dataset(uri: &str, batches: Vec<RecordBatch>, lsm: bool) -> Dataset {
    let schema = batches[0].schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .expect("create base dataset");
    if lsm {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade base dataset to external LSM");
    }
    ds
}

fn cold_session() -> Arc<Session> {
    Arc::new(Session::new(0, 0, Default::default()))
}

async fn open_cold_dataset(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(cold_session())
        .with_index_cache_size_bytes(0)
        .with_metadata_cache_size_bytes(0)
        .load()
        .await
        .expect("open cold dataset")
}

async fn open_cold_tracked_dataset(uri: &str) -> (Dataset, Arc<IOTracker>) {
    let io = Arc::new(IOTracker::default());
    let params = StorageParams {
        backend_wrappers: vec![io.clone()],
        ..Default::default()
    };
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(cold_session())
        .with_index_cache_size_bytes(0)
        .with_metadata_cache_size_bytes(0)
        .with_store_params(params)
        .load()
        .await
        .expect("open cold tracked dataset");
    // Reset stats so subsequent measurements reflect only the operation under test.
    io.incremental_stats();
    (ds, io)
}

#[derive(Debug)]
struct IoSummary {
    get_requests: usize,
    distinct_paths: usize,
    read_bytes: u64,
    sample_paths: Vec<String>,
}

fn drain_get_io(io: &IOTracker) -> IoSummary {
    let stats = io.incremental_stats();
    let mut distinct = BTreeSet::new();
    let mut get_requests = 0usize;
    for req in &stats.requests {
        if matches!(req.method, "get" | "get_opts" | "get_range" | "get_ranges") {
            get_requests += 1;
            distinct.insert(req.path.as_ref().to_string());
        }
    }
    let sample_paths: Vec<String> = distinct.iter().take(6).cloned().collect();
    IoSummary {
        get_requests,
        distinct_paths: distinct.len(),
        read_bytes: stats.read_bytes,
        sample_paths,
    }
}

#[derive(Debug)]
struct CheckRecord {
    name: String,
    passed: bool,
    expected: String,
    observed: String,
}

#[derive(Default)]
struct CheckSuite {
    checks: Vec<CheckRecord>,
}

impl CheckSuite {
    fn record(
        &mut self,
        name: impl Into<String>,
        passed: bool,
        expected: impl Into<String>,
        observed: impl Into<String>,
    ) {
        self.checks.push(CheckRecord {
            name: name.into(),
            passed,
            expected: expected.into(),
            observed: observed.into(),
        });
    }

    fn record_eq<T: PartialEq + std::fmt::Debug>(
        &mut self,
        name: impl Into<String>,
        expected: &T,
        observed: &T,
    ) {
        self.record(
            name,
            expected == observed,
            format!("{expected:?}"),
            format!("{observed:?}"),
        );
    }

    fn emit_and_assert(&self, case_id: &str, variant: &str, versions: &str) {
        let first_div = self.checks.iter().find(|c| !c.passed);
        if let Some(div) = first_div {
            let total_failed = self.checks.iter().filter(|c| !c.passed).count();
            panic!(
                "{case_id} ({variant}) failed {total_failed}/{} checks; first divergence `{}`: expected={}, observed={} (versions={versions})",
                self.checks.len(),
                div.name,
                div.expected,
                div.observed
            );
        }
    }
}

fn find_duplicate_file_field_ids(fragments: &[Fragment]) -> Vec<(u64, i32, Vec<String>)> {
    let mut dupes = Vec::new();
    for frag in fragments {
        let mut by_field: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        for file in &frag.files {
            for &fid in file.fields.iter() {
                by_field.entry(fid).or_default().push(file.path.clone());
            }
        }
        for (fid, paths) in by_field {
            if paths.len() > 1 {
                dupes.push((frag.id, fid, paths));
            }
        }
    }
    dupes
}

async fn collect_id_utf8_col(
    ds: &Dataset,
    col: &str,
    filter: Option<&str>,
    use_scalar_index: bool,
) -> lance::Result<BTreeMap<i32, Option<String>>> {
    let mut scan = ds.scan();
    scan.project(&["id", col])?;
    if let Some(expr) = filter {
        scan.filter(expr)?;
    }
    scan.use_scalar_index(use_scalar_index);
    let mut stream = scan.try_into_stream().await?;
    let mut out = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let vals = batch.column(1).as_string::<i32>();
        for i in 0..batch.num_rows() {
            let v = if vals.is_null(i) {
                None
            } else {
                Some(vals.value(i).to_string())
            };
            out.insert(ids.value(i), v);
        }
    }
    Ok(out)
}

async fn collect_id_i32_col(
    ds: &Dataset,
    col: &str,
    filter: Option<&str>,
    use_scalar_index: bool,
) -> lance::Result<BTreeMap<i32, Option<i32>>> {
    let mut scan = ds.scan();
    scan.project(&["id", col])?;
    if let Some(expr) = filter {
        scan.filter(expr)?;
    }
    scan.use_scalar_index(use_scalar_index);
    let mut stream = scan.try_into_stream().await?;
    let mut out = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let ids = batch.column(0).as_primitive::<Int32Type>();
        let col_arr = batch.column(1);
        let vals = col_arr.as_primitive_opt::<Int32Type>().ok_or_else(|| {
            Error::internal(format!(
                "expected Int32 column '{col}', got {:?}",
                col_arr.data_type()
            ))
        })?;
        for i in 0..batch.num_rows() {
            let v = if vals.is_null(i) {
                None
            } else {
                Some(vals.value(i))
            };
            out.insert(ids.value(i), v);
        }
    }
    Ok(out)
}

async fn collect_sorted_ids(
    ds: &Dataset,
    filter: Option<&str>,
    use_scalar_index: bool,
) -> lance::Result<Vec<i32>> {
    let mut scan = ds.scan();
    scan.project(&["id"])?;
    if let Some(expr) = filter {
        scan.filter(expr)?;
    }
    scan.use_scalar_index(use_scalar_index);
    let mut stream = scan.try_into_stream().await?;
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let col = batch.column(0).as_primitive::<Int32Type>();
        for i in 0..batch.num_rows() {
            ids.push(col.value(i));
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn expected_null_strings(ids: &[i32]) -> BTreeMap<i32, Option<String>> {
    ids.iter().map(|&id| (id, None)).collect()
}

fn expected_base_labels(ids: &[i32]) -> BTreeMap<i32, Option<String>> {
    ids.iter().map(|&id| (id, Some(label_for_id(id)))).collect()
}

fn expected_scores(ids: &[i32]) -> BTreeMap<i32, Option<i32>> {
    ids.iter().map(|&id| (id, Some(id * 10 + 100))).collect()
}

fn expected_tag_nums(ids: &[i32]) -> BTreeMap<i32, Option<i32>> {
    ids.iter().map(|&id| (id, Some(id + 10))).collect()
}

async fn record_all_nulls_phase(
    suite: &mut CheckSuite,
    phase: &str,
    ds: &Dataset,
    col: &str,
    expected_ids: &[i32],
) {
    let proj_expected = expected_null_strings(expected_ids);
    match collect_id_utf8_col(ds, col, None, false).await {
        Ok(obs) => suite.record_eq(format!("{phase}.projected"), &proj_expected, &obs),
        Err(e) => suite.record(
            format!("{phase}.projected"),
            false,
            format!("{proj_expected:?}"),
            format!("Err({e})"),
        ),
    }

    let is_null_pred = format!("{col} IS NULL");
    let eq_a_pred = format!("{col} = 'a'");
    for (mode, use_idx) in [("unindexed", false), ("indexed", true)] {
        match collect_sorted_ids(ds, Some(&is_null_pred), use_idx).await {
            Ok(obs) => suite.record_eq(
                format!("{phase}.{mode}_is_null"),
                &expected_ids.to_vec(),
                &obs,
            ),
            Err(e) => suite.record(
                format!("{phase}.{mode}_is_null"),
                false,
                format!("{expected_ids:?}"),
                format!("Err({e})"),
            ),
        }
        match collect_sorted_ids(ds, Some(&eq_a_pred), use_idx).await {
            Ok(obs) => suite.record_eq(format!("{phase}.{mode}_eq_a"), &Vec::<i32>::new(), &obs),
            Err(e) => suite.record(
                format!("{phase}.{mode}_eq_a"),
                false,
                "[]",
                format!("Err({e})"),
            ),
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn record_numeric_phase(
    suite: &mut CheckSuite,
    phase: &str,
    ds: &Dataset,
    col: &str,
    expected_map: &BTreeMap<i32, Option<i32>>,
    ge_pred: &str,
    eq_pred: &str,
    expected_eq_ids: &[i32],
) {
    let expected_all_ids: Vec<i32> = expected_map.keys().copied().collect();
    match collect_id_i32_col(ds, col, None, false).await {
        Ok(obs) => suite.record_eq(format!("{phase}.projected"), expected_map, &obs),
        Err(e) => suite.record(
            format!("{phase}.projected"),
            false,
            format!("{expected_map:?}"),
            format!("Err({e})"),
        ),
    }

    let is_null_pred = format!("{col} IS NULL");
    for (mode, use_idx) in [("unindexed", false), ("indexed", true)] {
        match collect_sorted_ids(ds, Some(ge_pred), use_idx).await {
            Ok(obs) => suite.record_eq(format!("{phase}.{mode}_ge"), &expected_all_ids, &obs),
            Err(e) => suite.record(
                format!("{phase}.{mode}_ge"),
                false,
                format!("{expected_all_ids:?}"),
                format!("Err({e})"),
            ),
        }
        match collect_sorted_ids(ds, Some(eq_pred), use_idx).await {
            Ok(obs) => suite.record_eq(
                format!("{phase}.{mode}_eq"),
                &expected_eq_ids.to_vec(),
                &obs,
            ),
            Err(e) => suite.record(
                format!("{phase}.{mode}_eq"),
                false,
                format!("{expected_eq_ids:?}"),
                format!("Err({e})"),
            ),
        }
        match collect_sorted_ids(ds, Some(&is_null_pred), use_idx).await {
            Ok(obs) => suite.record_eq(format!("{phase}.{mode}_is_null"), &Vec::<i32>::new(), &obs),
            Err(e) => suite.record(
                format!("{phase}.{mode}_is_null"),
                false,
                "[]",
                format!("Err({e})"),
            ),
        }
    }
}

/// CHAR-1a (Case 1, drop-before-upgrade, `AllNulls` nullable string replacement).
#[rstest]
#[case::flat("flat", false)]
#[case::lsm_drop_before("external_lsm_drop_before", true)]
#[tokio::test]
async fn char_1a_drop_before_upgrade_all_nulls(#[case] variant: &str, #[case] upgrade: bool) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/char-1a-{variant}");
    let expected_ids = [0, 1, 2, 3];

    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], false).await;
    let v_base = ds.version_id();
    let base_label_id = ds.schema().field("label").expect("label field").id;
    assert_eq!(base_label_id, 1, "expected initial label field ID 1");

    ds.drop_columns(&["label"]).await.expect("drop label");
    let v_drop = ds.version_id();

    let v_upgrade = if upgrade {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
        Some(ds.version_id())
    } else {
        None
    };

    let new_label_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "new_label",
        DataType::Utf8,
        true,
    )]));
    ds.add_columns(NewColumnTransform::AllNulls(new_label_schema), None, None)
        .await
        .expect("add AllNulls new_label");
    let v_add = ds.version_id();

    ds.create_index(
        &["new_label"],
        IndexType::BTree,
        Some("new_label_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create BTree index on new_label");
    let v_idx = ds.version_id();

    let mut suite = CheckSuite::default();
    let new_label_id = ds.schema().field("new_label").expect("new_label field").id;
    suite.record(
        "schema.new_label_field_id_not_reused",
        new_label_id > base_label_id,
        format!("> {base_label_id}"),
        format!("{new_label_id}"),
    );

    let frags = ds.resolve_fragments().await.expect("resolve fragments");
    let dupes = find_duplicate_file_field_ids(&frags);
    suite.record(
        "fragments.no_duplicate_file_field_ids",
        dupes.is_empty(),
        "[]",
        format!("{dupes:?}"),
    );

    record_all_nulls_phase(&mut suite, "live", &ds, "new_label", &expected_ids).await;

    let reopened = open_cold_dataset(&uri).await;
    record_all_nulls_phase(&mut suite, "reopen", &reopened, "new_label", &expected_ids).await;

    let mut compact_note = String::from("n/a");
    if upgrade {
        let mut comp = open_cold_dataset(&uri).await;
        let frag_c = comp
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact Frag metadata");
        let idx_c = comp
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact Idx metadata");
        compact_note = format!("frag={frag_c},idx={idx_c},v={}", comp.version_id());
        record_all_nulls_phase(
            &mut suite,
            "after_compact_metadata",
            &comp,
            "new_label",
            &expected_ids,
        )
        .await;
    }

    let old_base = ds.checkout_version(v_base).await.expect("checkout v_base");
    let exp_base = expected_base_labels(&expected_ids);
    match collect_id_utf8_col(&old_base, "label", None, false).await {
        Ok(obs) => suite.record_eq("history.v_base_label", &exp_base, &obs),
        Err(e) => suite.record(
            "history.v_base_label",
            false,
            format!("{exp_base:?}"),
            format!("Err({e})"),
        ),
    }

    let old_drop = ds.checkout_version(v_drop).await.expect("checkout v_drop");
    let drop_cols: Vec<String> = old_drop
        .schema()
        .fields
        .iter()
        .map(|f| f.name.clone())
        .collect();
    suite.record_eq("history.v_drop_schema", &vec!["id".to_string()], &drop_cols);

    let versions = format!(
        "base={v_base},drop={v_drop},upgrade={v_upgrade:?},add={v_add},idx={v_idx},compact={compact_note}"
    );
    suite.emit_and_assert("CHAR-1a", variant, &versions);
}

/// CHAR-1b (drop-after-upgrade with pre-existing `id` and `label` indices -> `AllNulls`).
#[rstest]
#[case::flat("flat", false)]
#[case::lsm_drop_after("external_lsm_drop_after", true)]
#[tokio::test]
async fn char_1b_drop_after_upgrade_all_nulls(#[case] variant: &str, #[case] upgrade: bool) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/char-1b-{variant}");
    let expected_ids = [0, 1, 2, 3];

    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], false).await;
    let v_base = ds.version_id();
    let base_label_id = ds.schema().field("label").expect("label field").id;

    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create BTree index on id");
    ds.create_index(
        &["label"],
        IndexType::BTree,
        Some("label_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create BTree index on label");
    let v_idx_pre = ds.version_id();

    let v_upgrade = if upgrade {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
        Some(ds.version_id())
    } else {
        None
    };

    ds.drop_columns(&["label"]).await.expect("drop label");
    let v_drop = ds.version_id();

    let mut suite = CheckSuite::default();
    let post_drop_indices = ds
        .load_indices()
        .await
        .expect("load indices after drop")
        .iter()
        .map(|i| i.name.clone())
        .collect::<BTreeSet<_>>();
    suite.record(
        "post_drop.label_index_pruned",
        !post_drop_indices.contains("label_btree"),
        "not containing \"label_btree\"",
        format!("{post_drop_indices:?}"),
    );
    suite.record(
        "post_drop.id_index_preserved",
        post_drop_indices.contains("id_btree"),
        "containing \"id_btree\"",
        format!("{post_drop_indices:?}"),
    );
    match collect_sorted_ids(&ds, Some("id >= 0"), true).await {
        Ok(obs) => suite.record_eq("post_drop.indexed_id_scan", &expected_ids.to_vec(), &obs),
        Err(e) => suite.record(
            "post_drop.indexed_id_scan",
            false,
            format!("{expected_ids:?}"),
            format!("Err({e})"),
        ),
    }

    let new_label_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "new_label",
        DataType::Utf8,
        true,
    )]));
    ds.add_columns(NewColumnTransform::AllNulls(new_label_schema), None, None)
        .await
        .expect("add AllNulls new_label");
    let v_add = ds.version_id();

    ds.create_index(
        &["new_label"],
        IndexType::BTree,
        Some("new_label_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create BTree index on new_label");
    let v_idx_post = ds.version_id();

    let new_label_id = ds.schema().field("new_label").expect("new_label field").id;
    suite.record(
        "schema.new_label_field_id_not_reused",
        new_label_id > base_label_id,
        format!("> {base_label_id}"),
        format!("{new_label_id}"),
    );

    let frags = ds.resolve_fragments().await.expect("resolve fragments");
    let dupes = find_duplicate_file_field_ids(&frags);
    suite.record(
        "fragments.no_duplicate_file_field_ids",
        dupes.is_empty(),
        "[]",
        format!("{dupes:?}"),
    );

    record_all_nulls_phase(&mut suite, "live", &ds, "new_label", &expected_ids).await;

    let reopened = open_cold_dataset(&uri).await;
    record_all_nulls_phase(&mut suite, "reopen", &reopened, "new_label", &expected_ids).await;

    let mut compact_note = String::from("n/a");
    if upgrade {
        let mut comp = open_cold_dataset(&uri).await;
        let frag_c = comp
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact Frag metadata");
        let idx_c = comp
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact Idx metadata");
        compact_note = format!("frag={frag_c},idx={idx_c},v={}", comp.version_id());
        record_all_nulls_phase(
            &mut suite,
            "after_compact_metadata",
            &comp,
            "new_label",
            &expected_ids,
        )
        .await;
    }

    let old_idx_pre = ds
        .checkout_version(v_idx_pre)
        .await
        .expect("checkout v_idx_pre");
    let exp_base = expected_base_labels(&expected_ids);
    match collect_id_utf8_col(&old_idx_pre, "label", None, false).await {
        Ok(obs) => suite.record_eq("history.v_idx_pre_label", &exp_base, &obs),
        Err(e) => suite.record(
            "history.v_idx_pre_label",
            false,
            format!("{exp_base:?}"),
            format!("Err({e})"),
        ),
    }
    let old_indices = old_idx_pre
        .load_indices()
        .await
        .expect("load indices at v_idx_pre")
        .iter()
        .map(|i| i.name.clone())
        .collect::<BTreeSet<_>>();
    suite.record(
        "history.v_idx_pre_has_label_index",
        old_indices.contains("label_btree"),
        "containing \"label_btree\"",
        format!("{old_indices:?}"),
    );

    let versions = format!(
        "base={v_base},idx_pre={v_idx_pre},upgrade={v_upgrade:?},drop={v_drop},add={v_add},idx_post={v_idx_post},compact={compact_note}"
    );
    suite.emit_and_assert("CHAR-1b", variant, &versions);
}

/// CHAR-2a (Case 2, disjoint numeric replacement field `score` after dropping `label`).
#[rstest]
#[case::flat("flat", "none")]
#[case::lsm_drop_before("external_lsm_drop_before", "before")]
#[case::lsm_drop_after("external_lsm_drop_after", "after")]
#[tokio::test]
async fn char_2a_disjoint_numeric_replacement(#[case] variant: &str, #[case] upgrade_when: &str) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/char-2a-{variant}");
    let expected_ids = [0, 1, 2, 3];
    let expected_map = expected_scores(&expected_ids);

    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], false).await;
    let v_base = ds.version_id();
    let base_label_id = ds.schema().field("label").expect("label field").id;

    let mut v_upgrade = None;
    if upgrade_when == "after" {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade before drop");
        v_upgrade = Some(ds.version_id());
    }

    ds.drop_columns(&["label"]).await.expect("drop label");
    let v_drop = ds.version_id();

    if upgrade_when == "before" {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade after drop");
        v_upgrade = Some(ds.version_id());
    }

    let mut suite = CheckSuite::default();
    let add_res = ds
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![(
                "score".to_string(),
                "CAST(id * 10 + 100 AS INT)".to_string(),
            )]),
            None,
            None,
        )
        .await;
    if let Err(e) = add_res {
        suite.record("add_columns.score", false, "Ok(())", format!("Err({e})"));
        let versions = format!("base={v_base},drop={v_drop},upgrade={v_upgrade:?}");
        suite.emit_and_assert("CHAR-2a", variant, &versions);
        return;
    }
    let v_add = ds.version_id();

    let score_field_id = ds.schema().field("score").expect("score field").id;
    suite.record(
        "schema.score_field_id_not_reused",
        score_field_id > base_label_id,
        format!("> {base_label_id}"),
        format!("{score_field_id}"),
    );

    let frags = ds.resolve_fragments().await.expect("resolve fragments");
    let dupes = find_duplicate_file_field_ids(&frags);
    suite.record(
        "fragments.no_duplicate_file_field_ids",
        dupes.is_empty(),
        "[]",
        format!("{dupes:?}"),
    );

    let idx_res = ds
        .create_index(
            &["score"],
            IndexType::ZoneMap,
            Some("score_zonemap".to_string()),
            &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
            true,
        )
        .await;
    let v_idx = ds.version_id();
    match &idx_res {
        Ok(meta) => suite.record(
            "create_index.score_zonemap",
            true,
            "Ok(IndexMetadata)",
            format!("Ok(uuid={})", meta.uuid),
        ),
        Err(e) => suite.record(
            "create_index.score_zonemap",
            false,
            "Ok(IndexMetadata)",
            format!("Err({e})"),
        ),
    }

    record_numeric_phase(
        &mut suite,
        "live",
        &ds,
        "score",
        &expected_map,
        "score >= 100",
        "score = 110",
        &[1],
    )
    .await;

    let reopened = open_cold_dataset(&uri).await;
    record_numeric_phase(
        &mut suite,
        "reopen",
        &reopened,
        "score",
        &expected_map,
        "score >= 100",
        "score = 110",
        &[1],
    )
    .await;

    let mut compact_note = String::from("n/a");
    if upgrade_when != "none" {
        let mut comp = open_cold_dataset(&uri).await;
        let frag_c = comp
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact Frag metadata");
        let idx_c = comp
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact Idx metadata");
        compact_note = format!("frag={frag_c},idx={idx_c},v={}", comp.version_id());
        record_numeric_phase(
            &mut suite,
            "after_compact_metadata",
            &comp,
            "score",
            &expected_map,
            "score >= 100",
            "score = 110",
            &[1],
        )
        .await;
    }

    let old_base = ds.checkout_version(v_base).await.expect("checkout v_base");
    let exp_base = expected_base_labels(&expected_ids);
    match collect_id_utf8_col(&old_base, "label", None, false).await {
        Ok(obs) => suite.record_eq("history.v_base_label", &exp_base, &obs),
        Err(e) => suite.record(
            "history.v_base_label",
            false,
            format!("{exp_base:?}"),
            format!("Err({e})"),
        ),
    }

    let versions = format!(
        "base={v_base},drop={v_drop},upgrade={v_upgrade:?},add={v_add},idx={v_idx},compact={compact_note}"
    );
    suite.emit_and_assert("CHAR-2a", variant, &versions);
}

/// CHAR-2b (control test: non-reused new field ID predicate, indexed vs unindexed).
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn char_2b_control_non_reused_field_id(#[case] variant: &str, #[case] lsm: bool) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/char-2b-{variant}");
    let expected_ids = [0, 1, 2, 3];
    let expected_map = expected_tag_nums(&expected_ids);

    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], lsm).await;
    let v_base = ds.version_id();
    let base_label_id = ds.schema().field("label").expect("label field").id;

    ds.add_columns(
        NewColumnTransform::SqlExpressions(vec![("tag_num".to_string(), "id + 10".to_string())]),
        None,
        None,
    )
    .await
    .expect("add non-reused tag_num");
    let v_add_num = ds.version_id();

    ds.create_index(
        &["tag_num"],
        IndexType::ZoneMap,
        Some("tag_num_zonemap".to_string()),
        &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
        true,
    )
    .await
    .expect("create ZoneMap index on tag_num");
    let v_idx_zm = ds.version_id();

    let extra_null_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "extra_null",
        DataType::Utf8,
        true,
    )]));
    ds.add_columns(NewColumnTransform::AllNulls(extra_null_schema), None, None)
        .await
        .expect("add non-reused AllNulls extra_null");
    ds.create_index(
        &["extra_null"],
        IndexType::BTree,
        Some("extra_null_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create BTree index on extra_null");
    let v_idx_null = ds.version_id();

    let mut suite = CheckSuite::default();
    let tag_num_id = ds.schema().field("tag_num").expect("tag_num field").id;
    let extra_null_id = ds
        .schema()
        .field("extra_null")
        .expect("extra_null field")
        .id;
    suite.record(
        "schema.tag_num_field_id_fresh",
        tag_num_id > base_label_id,
        format!("> {base_label_id}"),
        format!("{tag_num_id}"),
    );
    suite.record(
        "schema.extra_null_field_id_fresh",
        extra_null_id > tag_num_id,
        format!("> {tag_num_id}"),
        format!("{extra_null_id}"),
    );

    let frags = ds.resolve_fragments().await.expect("resolve fragments");
    let dupes = find_duplicate_file_field_ids(&frags);
    suite.record(
        "fragments.no_duplicate_file_field_ids",
        dupes.is_empty(),
        "[]",
        format!("{dupes:?}"),
    );

    record_numeric_phase(
        &mut suite,
        "live.tag_num",
        &ds,
        "tag_num",
        &expected_map,
        "tag_num >= 10",
        "tag_num = 11",
        &[1],
    )
    .await;
    record_all_nulls_phase(
        &mut suite,
        "live.extra_null",
        &ds,
        "extra_null",
        &expected_ids,
    )
    .await;

    let reopened = open_cold_dataset(&uri).await;
    record_numeric_phase(
        &mut suite,
        "reopen.tag_num",
        &reopened,
        "tag_num",
        &expected_map,
        "tag_num >= 10",
        "tag_num = 11",
        &[1],
    )
    .await;
    record_all_nulls_phase(
        &mut suite,
        "reopen.extra_null",
        &reopened,
        "extra_null",
        &expected_ids,
    )
    .await;

    let mut compact_note = String::from("n/a");
    if lsm {
        let mut comp = open_cold_dataset(&uri).await;
        let frag_c = comp
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact Frag metadata");
        let idx_c = comp
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact Idx metadata");
        compact_note = format!("frag={frag_c},idx={idx_c},v={}", comp.version_id());
        record_numeric_phase(
            &mut suite,
            "after_compact.tag_num",
            &comp,
            "tag_num",
            &expected_map,
            "tag_num >= 10",
            "tag_num = 11",
            &[1],
        )
        .await;
        record_all_nulls_phase(
            &mut suite,
            "after_compact.extra_null",
            &comp,
            "extra_null",
            &expected_ids,
        )
        .await;
    }

    let versions = format!(
        "base={v_base},add_num={v_add_num},idx_zm={v_idx_zm},idx_null={v_idx_null},compact={compact_note}"
    );
    suite.emit_and_assert("CHAR-2b", variant, &versions);
}

/// CHAR-2c (concurrent field-ID allocation retry characterization via public `CommitBuilder`).
#[rstest]
#[case::flat_legacy("flat_legacy", false, false)]
#[case::flat_non_reusable("flat_non_reusable", false, true)]
#[case::external_lsm("external_lsm", true, false)]
#[tokio::test]
async fn char_2c_concurrent_id_allocation_retry(
    #[case] variant: &str,
    #[case] lsm: bool,
    #[case] non_reusable: bool,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/char-2c-{variant}");
    let mut base = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], false).await;
    if non_reusable {
        base.migrate_to_non_reusable_field_ids()
            .await
            .expect("activate non-reusable field IDs");
    }
    if lsm {
        base.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
    }
    let v_base = base.version_id();

    let writer_a = open_cold_dataset(&uri).await;
    let mut writer_b = open_cold_dataset(&uri).await;

    // Winner B adds `col_b` first, advancing table to v_base + 1 and claiming candidate ID.
    let col_b_schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "col_b",
        DataType::Utf8,
        true,
    )]));
    writer_b
        .add_columns(NewColumnTransform::AllNulls(col_b_schema), None, None)
        .await
        .expect("writer B add col_b");
    let v_b = writer_b.version_id();
    let col_b_id = writer_b.schema().field("col_b").expect("col_b field").id;

    // Writer A builds a stale `Operation::Merge` from v_base whose new column `col_a`
    // deliberately carries the SAME candidate field ID as winner B's `col_b`.
    let a_arrow_schema = ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("label", DataType::Utf8, false),
        ArrowField::new("col_a", DataType::Utf8, true),
    ]);
    let mut a_schema = LanceSchema::try_from(&a_arrow_schema).expect("convert schema");
    for field in &mut a_schema.fields {
        field.parent_id = -1;
        field.id = match field.name.as_str() {
            "id" => 0,
            "label" => 1,
            "col_a" => col_b_id,
            other => panic!("unexpected field {other}"),
        };
    }
    let a_frags = writer_a
        .resolve_fragments()
        .await
        .expect("resolve writer A fragments");
    let tx_a = Transaction::new(
        v_base,
        Operation::Merge {
            fragments: a_frags.as_ref().clone(),
            schema: a_schema,
            preserves_nullability: true,
        },
        None,
    );
    let commit_a_res = CommitBuilder::new(Arc::new(writer_a.clone()))
        .with_max_retries(2)
        .execute(tx_a)
        .await;

    let mut suite = CheckSuite::default();
    let (a_outcome, a_rejected_cleanly) = match &commit_a_res {
        Ok(ds) => (
            format!(
                "Ok(v={}, fields={:?})",
                ds.version_id(),
                ds.schema()
                    .fields
                    .iter()
                    .map(|f| (f.name.as_str(), f.id))
                    .collect::<Vec<_>>()
            ),
            false,
        ),
        Err(e) => (format!("Err({e})"), true),
    };
    let _ = (v_base, v_b, col_b_id, &a_outcome);
    // Invariant: stale Merge with colliding candidate ID MUST NOT silently overwrite col_b.
    suite.record(
        "stale_merge.rejected_without_overwriting_winner",
        a_rejected_cleanly,
        "Err(conflict)",
        a_outcome,
    );

    let after = open_cold_dataset(&uri).await;
    suite.record_eq("after_stale_merge.version", &v_b, &after.version_id());
    suite.record(
        "after_stale_merge.col_b_preserved",
        after.schema().field("col_b").map(|f| f.id) == Some(col_b_id),
        format!("Some({col_b_id})"),
        format!("{:?}", after.schema().field("col_b").map(|f| f.id)),
    );

    // Also probe two concurrent high-level `add_columns(AllNulls)` racing from the same snapshot.
    let mut r1 = open_cold_dataset(&uri).await;
    let mut r2 = open_cold_dataset(&uri).await;
    let s1 = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "race_1",
        DataType::Utf8,
        true,
    )]));
    let s2 = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "race_2",
        DataType::Utf8,
        true,
    )]));
    let (res1, res2) = tokio::join!(
        r1.add_columns(NewColumnTransform::AllNulls(s1), None, None),
        r2.add_columns(NewColumnTransform::AllNulls(s2), None, None),
    );
    let race_after = open_cold_dataset(&uri).await;
    let race_fields: Vec<(String, i32)> = race_after
        .schema()
        .fields
        .iter()
        .map(|f| (f.name.clone(), f.id))
        .collect();
    let distinct_ids: BTreeSet<i32> = race_fields.iter().map(|(_, id)| *id).collect();
    let _ = race_after.version_id();
    suite.record(
        "concurrent_add.at_least_one_succeeded",
        res1.is_ok() || res2.is_ok(),
        "at least one Ok",
        format!("r1={}, r2={}", res1.is_ok(), res2.is_ok()),
    );
    suite.record_eq(
        "concurrent_add.all_live_field_ids_distinct",
        &race_fields.len(),
        &distinct_ids.len(),
    );

    let versions = format!(
        "base={v_base},b={v_b},race_after={}",
        race_after.version_id()
    );
    suite.emit_and_assert("CHAR-2c", variant, &versions);
}

/// CHAR-3 (staged read visibility, isolation, atomic `CompositeOperation` commit, historical
/// reads, cold reopen, and single-op live delete, plus cold `IOTracker` measurement of
/// `staged_parent_manifest` full inventory load).
#[rstest]
#[case::flat("flat", false)]
#[case::external_lsm("external_lsm", true)]
#[tokio::test]
async fn char_3_staged_view_refusal_single_op_and_io(#[case] variant: &str, #[case] lsm: bool) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/char-3-{variant}");
    let _base = write_base_dataset(
        &uri,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        lsm,
    )
    .await;
    let base = open_cold_dataset(&uri).await;
    let v_base = base.version_id();

    let mut suite = CheckSuite::default();

    // (i) Empty staged transaction sees committed base rows 0..8.
    let mut tx = base
        .begin_experimental_transaction()
        .await
        .expect("begin staged tx");
    let empty_scan_ids = {
        let s = tx.scan().expect("empty staged scan");
        let mut stream = s.try_into_stream().await.expect("empty staged stream");
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let b = batch.expect("batch");
            let col = b.column(0).as_primitive::<Int32Type>();
            ids.extend(col.values().iter().copied());
        }
        ids.sort_unstable();
        ids
    };
    suite.record_eq(
        "staged.empty_scan_ids",
        &(0..8).collect::<Vec<_>>(),
        &empty_scan_ids,
    );

    // (ii) delete("id = 1") + append(8..12) visible inside staged view.
    let deleted = tx.delete("id = 1").await.expect("staged delete");
    suite.record_eq("staged.delete_count", &1u64, &deleted);
    tx.append(vec![make_id_label_batch(8, 4)])
        .await
        .expect("staged append");
    let staged_ids = {
        let s = tx.scan().expect("staged scan");
        let mut stream = s.try_into_stream().await.expect("staged stream");
        let mut ids = Vec::new();
        while let Some(batch) = stream.next().await {
            let b = batch.expect("batch");
            let col = b.column(0).as_primitive::<Int32Type>();
            ids.extend(col.values().iter().copied());
        }
        ids.sort_unstable();
        ids
    };
    let expected_staged: Vec<i32> = (0..12).filter(|&id| id != 1).collect();
    suite.record_eq("staged.mutated_scan_ids", &expected_staged, &staged_ids);

    // Uncommitted staged edits must remain invisible to an independent reader.
    let isolated = open_cold_dataset(&uri).await;
    suite.record_eq("staged.isolated_version", &v_base, &isolated.version_id());
    let isolated_ids = collect_sorted_ids(&isolated, None, false)
        .await
        .expect("scan isolated snapshot");
    suite.record_eq(
        "staged.isolated_rows",
        &(0..8).collect::<Vec<_>>(),
        &isolated_ids,
    );

    // (iii) Nonempty staged transaction commits atomically on both Flat and external LSM.
    match tx.commit().await {
        Ok(committed) => {
            suite.record_eq(
                "staged.atomic_commit_version",
                &(v_base + 1),
                &committed.version_id(),
            );
            let c_ids = collect_sorted_ids(&committed, None, false)
                .await
                .expect("scan committed");
            suite.record_eq("staged.atomic_commit_rows", &expected_staged, &c_ids);
        }
        Err(e) => {
            suite.record(
                "staged.atomic_commit",
                false,
                "Ok(v+1)",
                format!("Err({e})"),
            );
        }
    }
    let reopened = open_cold_dataset(&uri).await;
    suite.record_eq(
        "staged.reopen_version",
        &(v_base + 1),
        &reopened.version_id(),
    );
    let reopened_ids = collect_sorted_ids(&reopened, None, false)
        .await
        .expect("scan reopened");
    suite.record_eq("staged.reopen_rows", &expected_staged, &reopened_ids);

    let historical = reopened
        .checkout_version(v_base)
        .await
        .expect("checkout pre-commit version");
    let historical_ids = collect_sorted_ids(&historical, None, false)
        .await
        .expect("scan historical");
    suite.record_eq(
        "staged.historical_rows",
        &(0..8).collect::<Vec<_>>(),
        &historical_ids,
    );

    // (iv) Separate empty staged commit returns Ok(base) without version bump.
    let empty_base = open_cold_dataset(&uri).await;
    let empty_base_v = empty_base.version_id();
    let empty_tx = empty_base
        .begin_experimental_transaction()
        .await
        .expect("begin empty staged tx");
    let empty_committed = empty_tx.commit().await.expect("empty staged commit");
    suite.record_eq(
        "staged.empty_commit_version",
        &empty_base_v,
        &empty_committed.version_id(),
    );

    // (v) Single-op delete targets a live row (`id = 2`, since `id = 1` was deleted in step (iii)).
    let mut single_op = open_cold_dataset(&uri).await;
    let single_base_v = single_op.version_id();
    single_op.delete("id = 2").await.expect("single-op delete");
    let single_after = open_cold_dataset(&uri).await;
    suite.record_eq(
        "single_op.delete_version",
        &(single_base_v + 1),
        &single_after.version_id(),
    );
    let single_ids = collect_sorted_ids(&single_after, None, false)
        .await
        .expect("scan after single-op delete");
    let expected_single: Vec<i32> = (0..12).filter(|&id| id != 1 && id != 2).collect();
    suite.record_eq("single_op.delete_rows", &expected_single, &single_ids);

    // (vi) Cold IOTracker measurement of `staged_parent_manifest` (`staged.rs:499-512`)
    // on a 64-fragment x 4-row (256-row) dataset.
    let io_uri = format!("{tmp}/char-3-io-{variant}");
    let io_batches: Vec<RecordBatch> = (0..64).map(|i| make_id_label_batch(i * 4, 4)).collect();
    let _io_ds = write_base_dataset(&io_uri, io_batches, lsm).await;
    let (tracked, io) = open_cold_tracked_dataset(&io_uri).await;
    let tx_cold = tracked
        .begin_experimental_transaction()
        .await
        .expect("cold begin staged tx");
    let cold_io = drain_get_io(&io);
    tx_cold.abort();

    let tx_warm = tracked
        .begin_experimental_transaction()
        .await
        .expect("warm begin staged tx");
    let warm_io = drain_get_io(&io);
    tx_warm.abort();
    let _ = (
        cold_io.get_requests,
        cold_io.distinct_paths,
        cold_io.read_bytes,
        &cold_io.sample_paths,
        warm_io.get_requests,
        warm_io.distinct_paths,
        warm_io.read_bytes,
    );
    if lsm {
        suite.record(
            "io.external_lsm_cold_begin_loads_metadata",
            cold_io.get_requests > 0,
            "> 0 GET requests",
            format!("{}", cold_io.get_requests),
        );
    }
    suite.record_eq("io.warm_begin_get_requests", &0, &warm_io.get_requests);

    let versions = format!("base={v_base},single_after={}", single_after.version_id());
    suite.emit_and_assert("CHAR-3", variant, &versions);
}

/// CHAR-4 (Flat restore eligibility before/after unactivated LSM cutover vs explicit
/// `FLAG_NON_REUSABLE_FIELD_IDS` activation).
#[tokio::test]
async fn char_4_flat_restore_eligibility() {
    let tmp = TempStrDir::default();
    let expected_ids: Vec<i32> = (0..8).collect();
    let expected_labels = expected_base_labels(&expected_ids);
    let mut suite = CheckSuite::default();

    // (a) Unactivated cutover preserves restore eligibility of pre-upgrade Flat v1.
    let uri_unact = format!("{tmp}/char-4-unactivated");
    let mut ds = write_base_dataset(
        &uri_unact,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        false,
    )
    .await;
    let v1 = ds.version_id();
    suite.record(
        "unactivated.v1_max_allocated_none",
        ds.manifest().max_allocated_field_id.is_none(),
        "None",
        format!("{:?}", ds.manifest().max_allocated_field_id),
    );
    ds.drop_columns(&["label"]).await.expect("drop label");
    let v2 = ds.version_id();
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");
    let v3 = ds.version_id();
    suite.record(
        "unactivated.v3_max_allocated_none",
        ds.manifest().max_allocated_field_id.is_none(),
        "None",
        format!("{:?}", ds.manifest().max_allocated_field_id),
    );
    suite.record(
        "unactivated.v3_non_reusable_flag_unset",
        ds.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS == 0,
        "0",
        format!(
            "{}",
            ds.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS
        ),
    );

    let mut checked_out = ds.checkout_version(v1).await.expect("checkout v1");
    let restore_res = checked_out.restore().await;
    match restore_res {
        Ok(()) => {
            let v4 = checked_out.version_id();
            suite.record(
                "unactivated.restore_v1_succeeds",
                true,
                "Ok(())",
                format!(
                    "Ok(v={v4}, is_lsm={}, max_allocated={:?})",
                    checked_out.is_manifest_lsm(),
                    checked_out.manifest().max_allocated_field_id
                ),
            );
            let obs_labels = collect_id_utf8_col(&checked_out, "label", None, false)
                .await
                .expect("read restored label");
            suite.record_eq("unactivated.v4_labels", &expected_labels, &obs_labels);
        }
        Err(e) => {
            suite.record(
                "unactivated.restore_v1_succeeds",
                false,
                "Ok(())",
                format!("Err({e})"),
            );
        }
    }

    // (b) Contrast control: explicit FLAG_NON_REUSABLE_FIELD_IDS activation blocks restoring v1.
    let uri_act = format!("{tmp}/char-4-activated");
    let mut act = write_base_dataset(
        &uri_act,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        false,
    )
    .await;
    let act_v1 = act.version_id();
    act.drop_columns(&["label"]).await.expect("drop label");
    let act_v2 = act.version_id();
    act.migrate_to_non_reusable_field_ids()
        .await
        .expect("activate non-reusable field IDs");
    let act_v3 = act.version_id();
    suite.record(
        "activated.v3_max_allocated_some",
        act.manifest().max_allocated_field_id.is_some(),
        "Some(_)",
        format!("{:?}", act.manifest().max_allocated_field_id),
    );
    suite.record(
        "activated.v3_non_reusable_flag_set",
        act.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS != 0,
        "!= 0",
        format!(
            "{}",
            act.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS
        ),
    );

    let mut act_old = act.checkout_version(act_v1).await.expect("checkout act v1");
    let act_restore_err = act_old.restore().await;
    match act_restore_err {
        Err(e)
            if e.to_string()
                .contains("non-reusable field IDs were activated after that version") =>
        {
            suite.record(
                "activated.restore_v1_rejected",
                true,
                "Err containing \"non-reusable field IDs were activated after that version\"",
                format!("Err({e})"),
            );
        }
        other => {
            suite.record(
                "activated.restore_v1_rejected",
                false,
                "Err containing \"non-reusable field IDs were activated after that version\"",
                format!("{other:?}"),
            );
        }
    }
    let act_cold = open_cold_dataset(&uri_act).await;
    suite.record_eq(
        "activated.after_refusal_version",
        &act_v3,
        &act_cold.version_id(),
    );

    let versions =
        format!("unact=(v1={v1},v2={v2},v3={v3}) act=(v1={act_v1},v2={act_v2},v3={act_v3})");
    suite.emit_and_assert(
        "CHAR-4",
        "flat_vs_unactivated_lsm_vs_activated_flat",
        &versions,
    );
}
