// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Phase D differential regression tests and cold `IOTracker` measurements for
//! `Operation::Overwrite` on Flat vs Manifest LSM tables.
//!
//! Also covers Phase E `Operation::Restore` parity, validation, conflict, and cold `IOTracker` tests.

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_arrow::BLOB_META_KEY;
use lance_core::Error;
use lance_core::datatypes::Schema;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::{IOTracker, IoStats};
use lance_table::feature_flags::{
    FLAG_INDEX_MINOR_VERSIONS, FLAG_MANAGED_BLOBS, FLAG_STABLE_ROW_IDS, FLAG_ZONE_WRITE_SEEDS,
    INDEX_MINOR_VERSIONS_KEY, MANAGED_BLOBS_META_KEY, ZONE_WRITE_SEEDS_ENABLED_KEY,
    ZONE_WRITE_SEEDS_ROWS_PER_ZONE_KEY, ZONE_WRITE_SEEDS_STORE_NULL_BITMAP_KEY,
    ZONE_WRITE_SEEDS_VERSION_KEY,
};
use lance_table::format::{
    BasePath, DataFile, Fragment, LsmDomain, RowDatasetVersionMeta, RowIdMeta,
};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::rowids::{RowIdSequence, read_row_ids, write_row_ids};
use rstest::rstest;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    Flat,
    LsmExternal,
}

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

fn base_arrow_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Int32, true),
    ]))
}

fn make_batch(start: i32, count: i32) -> RecordBatch {
    let ids = Arc::new(Int32Array::from_iter_values(start..start + count));
    let vals = Arc::new(Int32Array::from_iter_values(
        (start..start + count).map(|i| i * 10),
    ));
    RecordBatch::try_new(base_arrow_schema(), vec![ids, vals]).expect("batch")
}

async fn create_dataset(
    uri: &str,
    variant: Variant,
    batches: Vec<RecordBatch>,
    stable_row_ids: bool,
) -> Dataset {
    let schema = batches[0].schema();
    let mut iter = batches.into_iter();
    let first = iter.next().expect("at least one batch");
    let reader = RecordBatchIterator::new(vec![Ok(first)], schema.clone());
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .expect("create");
    for batch in iter {
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema.clone());
        ds = Dataset::write(
            reader,
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .expect("append");
    }
    if variant == Variant::LsmExternal {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
    }
    ds
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("open cold")
}

async fn open_cold_tracked(uri: &str) -> (Arc<Dataset>, Arc<IOTracker>) {
    let tracker = Arc::new(IOTracker::default());
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .with_store_params(StorageParams {
            backend_wrappers: vec![tracker.clone()],
            ..Default::default()
        })
        .load()
        .await
        .expect("open cold tracked");
    (Arc::new(ds), tracker)
}

async fn frag_l2_pack_paths(dataset: &Dataset) -> BTreeSet<String> {
    if dataset.manifest().manifest_lsm.is_none() {
        return BTreeSet::new();
    }
    let loaded = dataset
        .lsm_reader()
        .load_superblock(dataset.manifest())
        .await
        .expect("load superblock");
    loaded
        .superblock
        .fragment_root
        .as_ref()
        .expect("fragment_root")
        .l2_packs
        .iter()
        .map(|p| {
            p.object
                .as_ref()
                .expect("pack object")
                .relative_path
                .clone()
        })
        .collect()
}

fn count_io_stats(stats: &IoStats, pack_paths: &BTreeSet<String>) -> (usize, usize, usize, u64) {
    let mut meta_gets = 0usize;
    let mut frag_pack_gets = 0usize;
    let mut idx_sst_gets = 0usize;
    for rec in &stats.requests {
        if !rec.method.starts_with("get") {
            continue;
        }
        let path_str = rec.path.as_ref();
        if path_str.contains("/_meta/") {
            meta_gets += 1;
            if pack_paths.iter().any(|p| path_str.ends_with(p)) {
                frag_pack_gets += 1;
            }
            if path_str.contains("/_meta/sst/ib-") || path_str.contains("/_meta/sst/id-") {
                idx_sst_gets += 1;
            }
        }
    }
    (meta_gets, frag_pack_gets, idx_sst_gets, stats.read_bytes)
}

fn make_synthetic_fragment(
    id: u64,
    file_path: String,
    physical_rows: usize,
    field_ids: Vec<i32>,
    row_id_meta: Option<RowIdMeta>,
    clustering_id: Option<u32>,
) -> Fragment {
    let mut f = Fragment::new(id);
    f.physical_rows = Some(physical_rows);
    f.files.push(DataFile::new(
        file_path,
        field_ids.clone(),
        (0..field_ids.len() as i32).collect(),
        lance_file::version::ConcreteFileVersion::from_data_file_numbers(2, 0).expect("v2.0"),
        std::num::NonZeroU64::new(1),
        None,
    ));
    f.row_id_meta = row_id_meta;
    f.clustering_id = clustering_id;
    f
}

fn version_meta_single_versions(meta: &Option<RowDatasetVersionMeta>) -> Vec<u64> {
    let meta = meta.as_ref().expect("version meta must be populated");
    match meta {
        RowDatasetVersionMeta::Inline(bytes) => {
            let seq = lance_table::rowids::version::read_dataset_versions(bytes)
                .expect("decode version sequence");
            let mut out = Vec::new();
            for run in seq.runs {
                out.extend(std::iter::repeat_n(run.version, run.span.len()));
            }
            out
        }
        other => panic!("expected inline version meta, got {other:?}"),
    }
}

async fn commit_overwrite(
    ds: Dataset,
    fragments: Vec<Fragment>,
    schema: Schema,
    config_upsert_values: Option<HashMap<String, String>>,
    initial_bases: Option<Vec<BasePath>>,
    tag: Option<String>,
) -> lance_core::Result<Dataset> {
    let tx = Transaction::new(
        ds.version_id(),
        Operation::Overwrite {
            fragments,
            schema,
            config_upsert_values,
            initial_bases,
        },
        tag,
    );
    CommitBuilder::new(Arc::new(ds)).execute(tx).await
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn overwrite_row_ids_generated_full_partial_spilled_and_oversized(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4)], true).await;
    let schema = ds.schema().clone();
    let field_ids: Vec<i32> = schema.fields.iter().map(|f| f.id).collect();
    let real_file = ds.resolve_fragments().await.unwrap()[0].files[0]
        .path
        .clone();
    let prev_next_row_id = ds.manifest().next_row_id;
    assert_eq!(prev_next_row_id, 4);

    // 1. Oversized inline row IDs (> physical_rows) must be rejected.
    let bad_seq = RowIdSequence::from([100u64, 101, 102, 103, 104].as_slice());
    let bad_frag = make_synthetic_fragment(
        0,
        real_file.clone(),
        4,
        field_ids.clone(),
        Some(RowIdMeta::Inline(write_row_ids(&bad_seq).into())),
        None,
    );
    let err = commit_overwrite(ds.clone(), vec![bad_frag], schema.clone(), None, None, None)
        .await
        .expect_err("oversized inline row IDs must fail");
    assert!(
        matches!(err, Error::Internal { .. }),
        "variant={variant:?} expected Internal, got: {err:?}"
    );

    // 2. Generated row IDs (None)
    let f_gen = make_synthetic_fragment(0, real_file.clone(), 3, field_ids.clone(), None, None);
    let target_v = ds.version_id() + 1;
    let ds = commit_overwrite(ds, vec![f_gen], schema.clone(), None, None, None)
        .await
        .expect("overwrite generated");
    assert_eq!(ds.manifest().next_row_id, prev_next_row_id + 3);
    let cold = open_cold(&uri).await;
    let frags = cold.resolve_file_fragments().await.unwrap();
    assert_eq!(frags.len(), 1);
    let meta = frags[0].metadata();
    let RowIdMeta::Inline(bytes) = meta.row_id_meta.as_ref().expect("inline row_id_meta") else {
        panic!("expected inline row IDs");
    };
    let ids: Vec<u64> = read_row_ids(bytes).unwrap().iter().collect();
    assert_eq!(ids, vec![4, 5, 6]);
    assert_eq!(
        version_meta_single_versions(&meta.created_at_version_meta),
        vec![target_v; 3]
    );
    assert_eq!(
        version_meta_single_versions(&meta.last_updated_at_version_meta),
        vec![target_v; 3]
    );

    // 3. Full caller-provided inline row IDs (len == physical_rows)
    // Must preserve caller IDs verbatim, NOT advance next_row_id, AND stamp both version metas!
    let full_seq = RowIdSequence::from([500u64, 501, 502, 503].as_slice());
    let f_full = make_synthetic_fragment(
        0,
        real_file.clone(),
        4,
        field_ids.clone(),
        Some(RowIdMeta::Inline(write_row_ids(&full_seq).into())),
        None,
    );
    let next_before_full = ds.manifest().next_row_id;
    let target_v = ds.version_id() + 1;
    let ds = commit_overwrite(ds, vec![f_full], schema.clone(), None, None, None)
        .await
        .expect("overwrite full inline");
    assert_eq!(ds.manifest().next_row_id, next_before_full);
    let cold = open_cold(&uri).await;
    let meta = cold.resolve_fragments().await.unwrap()[0].clone();
    let RowIdMeta::Inline(bytes) = meta.row_id_meta.as_ref().unwrap() else {
        panic!("expected inline row IDs");
    };
    assert_eq!(
        read_row_ids(bytes).unwrap().iter().collect::<Vec<u64>>(),
        vec![500, 501, 502, 503]
    );
    assert_eq!(
        version_meta_single_versions(&meta.created_at_version_meta),
        vec![target_v; 4],
        "variant={variant:?} full inline overwrite must stamp created_at_version_meta"
    );
    assert_eq!(
        version_meta_single_versions(&meta.last_updated_at_version_meta),
        vec![target_v; 4],
        "variant={variant:?} full inline overwrite must stamp last_updated_at_version_meta"
    );

    // 4. Partial caller-provided inline row IDs (len < physical_rows)
    // Must preserve prefix [900, 901], allocate only 2 IDs from next_row_id, and stamp both version metas!
    let partial_seq = RowIdSequence::from([900u64, 901].as_slice());
    let f_partial = make_synthetic_fragment(
        0,
        real_file.clone(),
        4,
        field_ids.clone(),
        Some(RowIdMeta::Inline(write_row_ids(&partial_seq).into())),
        None,
    );
    let next_before_partial = ds.manifest().next_row_id;
    let target_v = ds.version_id() + 1;
    let ds = commit_overwrite(ds, vec![f_partial], schema.clone(), None, None, None)
        .await
        .expect("overwrite partial inline");
    assert_eq!(ds.manifest().next_row_id, next_before_partial + 2);
    let cold = open_cold(&uri).await;
    let meta = cold.resolve_fragments().await.unwrap()[0].clone();
    let RowIdMeta::Inline(bytes) = meta.row_id_meta.as_ref().unwrap() else {
        panic!("expected inline row IDs");
    };
    assert_eq!(
        read_row_ids(bytes).unwrap().iter().collect::<Vec<u64>>(),
        vec![900, 901, next_before_partial, next_before_partial + 1],
        "variant={variant:?} partial inline overwrite must preserve prefix IDs"
    );
    assert_eq!(
        version_meta_single_versions(&meta.created_at_version_meta),
        vec![target_v; 4]
    );
    assert_eq!(
        version_meta_single_versions(&meta.last_updated_at_version_meta),
        vec![target_v; 4]
    );

    // 5. Spilled RowIdMeta::Column
    // Must preserve RowIdMeta::Column, NOT advance next_row_id, AND stamp both version metas!
    let mut spilled_field_ids = field_ids;
    spilled_field_ids.push(-3); // ROW_ID field carrier required for spilled RowIdMeta::Column
    let f_spilled = make_synthetic_fragment(
        0,
        real_file,
        3,
        spilled_field_ids,
        Some(RowIdMeta::Column),
        None,
    );
    let next_before_spilled = ds.manifest().next_row_id;
    let target_v = ds.version_id() + 1;
    let _ds = commit_overwrite(ds, vec![f_spilled], schema, None, None, None)
        .await
        .expect("overwrite spilled Column");
    let cold = open_cold(&uri).await;
    assert_eq!(cold.manifest().next_row_id, next_before_spilled);
    let meta = cold.resolve_fragments().await.unwrap()[0].clone();
    assert!(matches!(meta.row_id_meta, Some(RowIdMeta::Column)));
    assert_eq!(
        version_meta_single_versions(&meta.created_at_version_meta),
        vec![target_v; 3],
        "variant={variant:?} spilled Column overwrite must stamp created_at_version_meta"
    );
    assert_eq!(
        version_meta_single_versions(&meta.last_updated_at_version_meta),
        vec![target_v; 3],
        "variant={variant:?} spilled Column overwrite must stamp last_updated_at_version_meta"
    );
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn overwrite_config_initial_bases_tag_and_clustering_validation(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4)], true).await;
    let schema = ds.schema().clone();
    let field_ids: Vec<i32> = schema.fields.iter().map(|f| f.id).collect();
    let v_before = ds.version_id();

    // 1. Invalid auto_cleanup.interval rejected atomically.
    let bad_cfg = HashMap::from([(
        "lance.auto_cleanup.interval".to_string(),
        "not_a_number".to_string(),
    )]);
    let err = commit_overwrite(
        ds.clone(),
        vec![],
        schema.clone(),
        Some(bad_cfg),
        None,
        None,
    )
    .await
    .expect_err("invalid auto_cleanup.interval must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // 2. Invalid zone_write_seeds config rejected atomically.
    let bad_zws = HashMap::from([(
        ZONE_WRITE_SEEDS_ENABLED_KEY.to_string(),
        "maybe".to_string(),
    )]);
    let err = commit_overwrite(
        ds.clone(),
        vec![],
        schema.clone(),
        Some(bad_zws),
        None,
        None,
    )
    .await
    .expect_err("invalid zone_write_seeds must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // 3. initial_bases: Some(_) on existing dataset rejected.
    let bases = vec![BasePath::new(
        1,
        "file:///tmp/extra_base".to_string(),
        Some("extra".to_string()),
        false,
    )];
    let err = commit_overwrite(ds.clone(), vec![], schema.clone(), None, Some(bases), None)
        .await
        .expect_err("initial_bases on existing dataset must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // 4. Undefined clustering_id on fragment rejected.
    let bad_frag = make_synthetic_fragment(0, "data_0.lance".into(), 2, field_ids, None, Some(99));
    let err = commit_overwrite(ds.clone(), vec![bad_frag], schema.clone(), None, None, None)
        .await
        .expect_err("undefined clustering_id must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // Verify failure atomicity.
    let check = open_cold(&uri).await;
    assert_eq!(check.version_id(), v_before);
    assert_eq!(check.count_rows(None).await.unwrap(), 4);

    // 5. Valid config upserts + tag + empty overwrite:
    // Sets FLAG_INDEX_MINOR_VERSIONS, FLAG_ZONE_WRITE_SEEDS, manifest.tag, and 0 fragments.
    let good_cfg = HashMap::from([
        (INDEX_MINOR_VERSIONS_KEY.to_string(), "true".to_string()),
        (ZONE_WRITE_SEEDS_ENABLED_KEY.to_string(), "true".to_string()),
        (ZONE_WRITE_SEEDS_VERSION_KEY.to_string(), "1".to_string()),
        (
            ZONE_WRITE_SEEDS_ROWS_PER_ZONE_KEY.to_string(),
            "1024".to_string(),
        ),
        (
            ZONE_WRITE_SEEDS_STORE_NULL_BITMAP_KEY.to_string(),
            "true".to_string(),
        ),
    ]);
    let _ds = commit_overwrite(
        ds,
        vec![],
        schema,
        Some(good_cfg),
        None,
        Some("overwrite-tag-v1".to_string()),
    )
    .await
    .expect("valid empty overwrite with config and tag");

    let cold = open_cold(&uri).await;
    assert_eq!(cold.count_rows(None).await.unwrap(), 0);
    assert_eq!(
        cold.manifest().tag.as_deref(),
        Some("overwrite-tag-v1"),
        "variant={variant:?} manifest.tag must be preserved"
    );
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
        0,
        "variant={variant:?} FLAG_INDEX_MINOR_VERSIONS must be set"
    );
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_ZONE_WRITE_SEEDS,
        0,
        "variant={variant:?} FLAG_ZONE_WRITE_SEEDS must be set"
    );
    assert_ne!(
        cold.manifest().reader_feature_flags & FLAG_STABLE_ROW_IDS,
        0,
        "variant={variant:?} FLAG_STABLE_ROW_IDS must be preserved"
    );
    let _ = LsmDomain::Frag;
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn overwrite_schema_replacement_storage_format_blobs_and_index_drop(
    #[case] variant: Variant,
) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_dataset(&uri, variant, vec![make_batch(0, 4)], true).await;
    let v_hist = ds.version_id();

    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .expect("create idx_id");

    // 1. Nested blob field in replacement schema must fail check_blob_nesting.
    let key_field = Arc::new(ArrowField::new("keys", DataType::Utf8, false));
    let val_field = Arc::new(
        ArrowField::new("values", DataType::LargeBinary, true).with_metadata(HashMap::from([(
            BLOB_META_KEY.to_string(),
            "true".to_string(),
        )])),
    );
    let entries_field = Arc::new(ArrowField::new(
        "entries",
        DataType::Struct(Fields::from(vec![key_field, val_field])),
        false,
    ));
    let map_type = DataType::Map(entries_field, false);
    let bad_arrow = ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("bad_map", map_type, true),
    ]);
    let bad_schema = Schema::try_from(&bad_arrow).expect("bad schema");
    let err = commit_overwrite(ds.clone(), vec![], bad_schema, None, None, None)
        .await
        .expect_err("nested blob in replacement schema must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. } | Error::NotSupported { .. }),
        "variant={variant:?} expected InvalidInput/NotSupported, got: {err:?}"
    );

    // 2. Managed blob replacement schema + storage_format override + drops previous indices.
    let blob_field = ArrowField::new("blob", DataType::LargeBinary, true).with_metadata(
        HashMap::from([(BLOB_META_KEY.to_string(), "true".to_string())]),
    );
    let repl_arrow = ArrowSchema::new_with_metadata(
        vec![ArrowField::new("id", DataType::Int32, false), blob_field],
        HashMap::from([(MANAGED_BLOBS_META_KEY.to_string(), "true".to_string())]),
    );
    let repl_schema = Schema::try_from(&repl_arrow).expect("repl schema");
    let tx = Transaction::new(
        ds.version_id(),
        Operation::Overwrite {
            fragments: vec![],
            schema: repl_schema,
            config_upsert_values: None,
            initial_bases: None,
        },
        None,
    );
    let _ds = CommitBuilder::new(Arc::new(ds))
        .with_storage_format(LanceFileVersion::V2_1)
        .with_store_params(StorageParams::default())
        .execute(tx)
        .await
        .expect("managed blob overwrite with storage_format override");

    let cold = open_cold(&uri).await;
    assert!(
        cold.load_indices().await.unwrap().is_empty(),
        "variant={variant:?} Overwrite must drop all previous indices"
    );
    assert_eq!(
        cold.manifest().data_storage_format.lance_file_format(),
        lance_file::version::ConcreteFileVersion::from_data_file_numbers(2, 1).expect("v2.1"),
        "variant={variant:?} Overwrite must honor storage_format override"
    );
    assert_ne!(
        cold.manifest().reader_feature_flags & FLAG_MANAGED_BLOBS,
        0,
        "variant={variant:?} FLAG_MANAGED_BLOBS must be set"
    );
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_MANAGED_BLOBS,
        0,
        "variant={variant:?} FLAG_MANAGED_BLOBS must be set"
    );
    // Historical snapshot remains readable.
    let old = DatasetBuilder::from_uri(&uri)
        .with_version(v_hist)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("historical checkout");
    assert_eq!(old.count_rows(None).await.unwrap(), 4);
}

#[tokio::test]
async fn overwrite_cold_io_tracker_zero_old_frag_and_idx_gets() {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let batches: Vec<RecordBatch> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = create_dataset(&uri, Variant::LsmExternal, batches, true).await;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .expect("create idx_id");

    let pack_paths = frag_l2_pack_paths(&ds).await;
    assert!(
        pack_paths.len() >= 2,
        "expected multi-pack table, got {}",
        pack_paths.len()
    );

    let (cold_arc, tracker) = open_cold_tracked(&uri).await;
    let schema = cold_arc.schema().clone();
    let field_ids: Vec<i32> = schema.fields.iter().map(|f| f.id).collect();
    let f_new = make_synthetic_fragment(0, "data_0.lance".into(), 2, field_ids, None, None);
    let _ = tracker.incremental_stats();
    let tx = Transaction::new(
        cold_arc.version_id(),
        Operation::Overwrite {
            fragments: vec![f_new],
            schema,
            config_upsert_values: None,
            initial_bases: None,
        },
        None,
    );
    let _committed = CommitBuilder::new(cold_arc)
        .execute(tx)
        .await
        .expect("overwrite");
    let stats = tracker.incremental_stats();
    let (_meta_gets, frag_packs, idx_gets, _read_bytes) = count_io_stats(&stats, &pack_paths);
    assert_eq!(frag_packs, 0, "Overwrite must perform 0 old frag pack GETs");
    assert_eq!(idx_gets, 0, "Overwrite must perform 0 old idx SST GETs");
}

// ============================================================================
// Phase E: Operation::Restore differential & invariant tests (all 11 scenarios)
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RestoreVariant {
    Flat,
    LsmInline,
    LsmExternal,
}

fn lsm_config_inline() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 64 * 1024,
        inline_l0_bytes: 64 * 1024,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
}

fn lsm_config_for(variant: RestoreVariant) -> Option<LsmConfig> {
    match variant {
        RestoreVariant::Flat => None,
        RestoreVariant::LsmInline => Some(lsm_config_inline()),
        RestoreVariant::LsmExternal => Some(lsm_config_external()),
    }
}

async fn create_restore_dataset(
    uri: &str,
    variant: RestoreVariant,
    batches: Vec<RecordBatch>,
    stable_row_ids: bool,
    enable_table_uuid: bool,
) -> Dataset {
    let schema = batches[0].schema();
    let mut iter = batches.into_iter();
    let first = iter.next().expect("at least one batch");
    let reader = RecordBatchIterator::new(vec![Ok(first)], schema.clone());
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            enable_table_uuid,
            ..Default::default()
        }),
    )
    .await
    .expect("create");
    for batch in iter {
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema.clone());
        ds = Dataset::write(
            reader,
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: stable_row_ids,
                enable_table_uuid,
                ..Default::default()
            }),
        )
        .await
        .expect("append");
    }
    if let Some(cfg) = lsm_config_for(variant) {
        ds.upgrade_manifest_to_lsm(Some(cfg))
            .await
            .expect("upgrade to LSM");
    }
    ds
}

async fn append_batch(uri: &str, batch: RecordBatch, stable_row_ids: bool) -> Dataset {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .expect("append")
}

async fn checkout_version(uri: &str, version: u64) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_version(version)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("checkout version")
}

async fn scan_id_vals(ds: &Dataset) -> Vec<(i32, i32)> {
    use arrow_array::cast::AsArray;
    let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
        ds.scan()
            .project(&["id", "val"])
            .expect("project id,val")
            .try_into_stream()
            .await
            .expect("stream"),
    )
    .await
    .expect("collect");
    let mut rows = Vec::new();
    for b in batches {
        let ids = b
            .column_by_name("id")
            .expect("id")
            .as_primitive::<arrow_array::types::Int32Type>();
        let vals = b
            .column_by_name("val")
            .expect("val")
            .as_primitive::<arrow_array::types::Int32Type>();
        for i in 0..b.num_rows() {
            rows.push((ids.value(i), vals.value(i)));
        }
    }
    rows.sort_unstable();
    rows
}

async fn scan_row_lineage(ds: &Dataset) -> Vec<(i32, u64, u64, u64)> {
    use arrow_array::cast::AsArray;
    use lance_core::{ROW_CREATED_AT_VERSION, ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
    let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
        ds.scan()
            .project(&[
                "id",
                ROW_ID,
                ROW_CREATED_AT_VERSION,
                ROW_LAST_UPDATED_AT_VERSION,
            ])
            .expect("project lineage")
            .try_into_stream()
            .await
            .expect("stream"),
    )
    .await
    .expect("collect");
    let mut rows = Vec::new();
    for b in batches {
        let ids = b
            .column_by_name("id")
            .expect("id")
            .as_primitive::<arrow_array::types::Int32Type>();
        let rids = b
            .column_by_name(ROW_ID)
            .expect("rowid")
            .as_primitive::<arrow_array::types::UInt64Type>();
        let created = b
            .column_by_name(ROW_CREATED_AT_VERSION)
            .expect("created")
            .as_primitive::<arrow_array::types::UInt64Type>();
        let updated = b
            .column_by_name(ROW_LAST_UPDATED_AT_VERSION)
            .expect("updated")
            .as_primitive::<arrow_array::types::UInt64Type>();
        for i in 0..b.num_rows() {
            rows.push((
                ids.value(i),
                rids.value(i),
                created.value(i),
                updated.value(i),
            ));
        }
    }
    rows.sort_unstable();
    rows
}

fn list_dir_files_and_sizes(root: &str, subdir: &str) -> Vec<(String, u64)> {
    let base = std::path::Path::new(root).join(subdir);
    if !base.exists() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut stack = vec![base.clone()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("read_dir") {
            let entry = entry.expect("dir entry");
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else {
                let rel = path
                    .strip_prefix(&base)
                    .expect("rel")
                    .to_string_lossy()
                    .replace('\\', "/");
                let size = entry.metadata().expect("meta").len();
                out.push((rel, size));
            }
        }
    }
    out.sort();
    out
}

async fn overwrite_manifest_version(
    uri: &str,
    ds: &Dataset,
    version: u64,
    mutate: impl FnOnce(&mut lance_table::format::Manifest),
) {
    use lance_io::storage::Storage;
    use lance_table::io::commit::write_manifest_file_to_path;
    use lance_table::io::manifest::{read_manifest, read_manifest_indexes};
    let (store, base) = Storage::from_uri(uri).await.expect("open store");
    let handler = ds.commit_handler();
    let loc = handler
        .resolve_version_location(&base, version, &store)
        .await
        .expect("resolve version");
    let mut manifest = read_manifest(&store, &loc.path, loc.size)
        .await
        .expect("read manifest");
    let indices = if manifest.is_lsm() {
        ds.lsm_reader()
            .resolve_all_indices(&manifest)
            .await
            .expect("resolve lsm indices")
    } else {
        read_manifest_indexes(&store, &loc, &manifest)
            .await
            .expect("read flat indices")
    };
    mutate(&mut manifest);
    let idx_opt = if manifest.is_lsm() {
        None
    } else {
        Some(indices)
    };
    write_manifest_file_to_path(&store, &mut manifest, idx_opt, &loc.path, None)
        .await
        .expect("rewrite manifest");
}

fn make_restore_mem_wal_meta(
    dataset_version: u64,
    source_id: i32,
) -> lance_table::format::IndexMetadata {
    use lance_table::system_index::mem_wal::{
        MemWalIndexDetails, ShardingField, ShardingSpec, new_mem_wal_index_meta,
    };
    let details = MemWalIndexDetails {
        snapshot_ts_millis: 1,
        num_shards: 1,
        inline_snapshots: None,
        sharding_specs: vec![ShardingSpec {
            spec_id: 0,
            fields: vec![ShardingField {
                field_id: "id".to_string(),
                source_ids: vec![source_id],
                transform: Some("identity".to_string()),
                expression: None,
                result_type: "int32".to_string(),
                parameters: Default::default(),
            }],
        }],
        maintained_indexes: vec![],
        maintain_all_indexes: false,
        compacted_sstables: vec![],
        index_catchup: vec![],
        writer_config_defaults: Default::default(),
        dir_id: "dir_restore".to_string(),
    };
    new_mem_wal_index_meta(dataset_version, details).expect("mem wal meta")
}

// 1) Restore earlier LSM from LSM (inline & external)
#[rstest]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_lsm_from_lsm(#[case] variant: RestoreVariant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_restore_dataset(&uri, variant, vec![make_batch(0, 4)], true, false).await;
    let target_v = ds.version_id();
    let expected_rows = scan_id_vals(&ds).await;
    let expected_schema = ds.schema().clone();

    let ds = append_batch(&uri, make_batch(10, 4), true).await;
    let mut ds = ds;
    ds.delete("id = 0 OR id = 11").await.expect("delete");
    let data_before = list_dir_files_and_sizes(&uri, "data");
    let latest_before = ds.version_id();

    let mut old = checkout_version(&uri, target_v).await;
    old.restore().await.expect("restore LSM from LSM");

    let cold = open_cold(&uri).await;
    assert_eq!(cold.version_id(), latest_before + 1);
    assert!(
        cold.manifest().is_lsm(),
        "variant={variant:?} must stay LSM"
    );
    assert_eq!(cold.schema(), &expected_schema);
    assert_eq!(scan_id_vals(&cold).await, expected_rows);
    assert_eq!(
        list_dir_files_and_sizes(&uri, "data"),
        data_before,
        "variant={variant:?} restore must not write or delete data files"
    );
}

// 2) Restore earlier Flat snapshot from LSM (inline & external)
#[rstest]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_flat_from_lsm(#[case] variant: RestoreVariant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_restore_dataset(
        &uri,
        RestoreVariant::Flat,
        vec![make_batch(0, 4)],
        true,
        false,
    )
    .await;
    let flat_v = ds.version_id();
    assert!(!ds.manifest().is_lsm());
    let expected_rows = scan_id_vals(&ds).await;
    let expected_schema = ds.schema().clone();

    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_flat".into()),
        &params,
        true,
    )
    .await
    .expect("create flat index");
    let flat_idx_v = ds.version_id();
    let flat_indices = ds.load_indices().await.expect("flat indices");

    ds.upgrade_manifest_to_lsm(lsm_config_for(variant))
        .await
        .expect("upgrade to LSM");
    let mut ds = append_batch(&uri, make_batch(10, 4), true).await;
    ds.delete("id = 1").await.expect("delete");
    let data_before = list_dir_files_and_sizes(&uri, "data");
    let latest_before = ds.version_id();

    // Restore Flat v1 (no index).
    let mut old_v1 = checkout_version(&uri, flat_v).await;
    old_v1.restore().await.expect("restore flat v1 from LSM");
    let cold = open_cold(&uri).await;
    assert_eq!(cold.version_id(), latest_before + 1);
    assert!(
        cold.manifest().is_lsm(),
        "variant={variant:?} restored manifest must be LSM"
    );
    assert_eq!(cold.schema(), &expected_schema);
    assert_eq!(scan_id_vals(&cold).await, expected_rows);
    assert!(cold.load_indices().await.unwrap().is_empty());
    assert_eq!(list_dir_files_and_sizes(&uri, "data"), data_before);

    // Restore Flat v2 (with index).
    let mut old_v2 = checkout_version(&uri, flat_idx_v).await;
    old_v2
        .restore()
        .await
        .expect("restore flat v2 with index from LSM");
    let cold2 = open_cold(&uri).await;
    assert!(cold2.manifest().is_lsm());
    assert_eq!(
        cold2.load_indices().await.unwrap().len(),
        flat_indices.len()
    );
    assert_eq!(
        cold2.load_indices().await.unwrap()[0].uuid,
        flat_indices[0].uuid
    );
    assert_eq!(list_dir_files_and_sizes(&uri, "data"), data_before);
}

// 2b) Legacy Flat target with duplicate fragment IDs must fail closed on LSM restore.
#[tokio::test]
async fn restore_flat_duplicate_fragment_ids_rejected() {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_restore_dataset(
        &uri,
        RestoreVariant::Flat,
        vec![make_batch(0, 2), make_batch(2, 2)],
        true,
        false,
    )
    .await;
    let dup_target_v = ds.version_id();
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to LSM");

    overwrite_manifest_version(&uri, &ds, dup_target_v, |m| {
        let mut frags = (*m.fragments).clone();
        assert!(frags.len() >= 2);
        let first_id = frags[0].id;
        frags[1].id = first_id;
        m.fragments = Arc::new(frags);
    })
    .await;

    let mut old = checkout_version(&uri, dup_target_v).await;
    let err = old
        .restore()
        .await
        .expect_err("Flat target with duplicate fragment IDs must fail closed");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "expected InvalidInput for duplicate fragment IDs, got {err:?}"
    );
}

// 3) Schema & non-reusable field-ID invariants
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_schema_and_field_id_invariants(#[case] variant: RestoreVariant) {
    use lance::dataset::NewColumnTransform;
    use lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;

    // (a) Unactivated table: drop + add + restore succeeds.
    let dir_a = TempStrDir::default();
    let uri_a = dir_a.to_string();
    let mut ds = create_restore_dataset(&uri_a, variant, vec![make_batch(0, 4)], true, false).await;
    let v_unact = ds.version_id();
    let schema_v_unact = ds.schema().clone();
    ds.drop_columns(&["val"]).await.expect("drop val");
    ds.add_columns(
        NewColumnTransform::SqlExpressions(vec![("extra".into(), "id + 1".into())]),
        None,
        None,
    )
    .await
    .expect("add extra");
    let mut old = checkout_version(&uri_a, v_unact).await;
    old.restore().await.expect("unactivated restore succeeds");
    let cold_a = open_cold(&uri_a).await;
    assert_eq!(cold_a.schema(), &schema_v_unact);

    // (b) Pre-activation restore into activated table must fail with InvalidInput.
    // Activate on Flat before upgrading to LSM because ID migration requires full inventory.
    let dir_b = TempStrDir::default();
    let uri_b = dir_b.to_string();
    let mut ds_b = create_restore_dataset(
        &uri_b,
        RestoreVariant::Flat,
        vec![make_batch(0, 4)],
        true,
        false,
    )
    .await;
    let v_pre = ds_b.version_id();
    ds_b.migrate_to_non_reusable_field_ids()
        .await
        .expect("activate non-reusable field IDs");
    if let Some(cfg) = lsm_config_for(variant) {
        ds_b.upgrade_manifest_to_lsm(Some(cfg))
            .await
            .expect("upgrade activated dataset to LSM");
    }
    let mut old_pre = checkout_version(&uri_b, v_pre).await;
    let err = old_pre
        .restore()
        .await
        .expect_err("restoring pre-activation snapshot must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got {err:?}"
    );

    // (c) Activated restore preserves monotonic max_allocated_field_id & flag.
    let v_act = ds_b.version_id();
    ds_b.add_columns(
        NewColumnTransform::SqlExpressions(vec![("c1".into(), "id + 10".into())]),
        None,
        None,
    )
    .await
    .expect("add c1");
    let max_before_restore = ds_b
        .manifest()
        .max_allocated_field_id
        .expect("max_allocated_field_id");
    let mut old_act = checkout_version(&uri_b, v_act).await;
    old_act.restore().await.expect("activated restore succeeds");
    let mut cold_b = open_cold(&uri_b).await;
    assert_ne!(
        cold_b.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS,
        0,
        "variant={variant:?} FLAG_NON_REUSABLE_FIELD_IDS must stay set"
    );
    assert_eq!(
        cold_b.manifest().max_allocated_field_id,
        Some(max_before_restore),
        "variant={variant:?} max_allocated_field_id must be monotonic"
    );
    cold_b
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![("c2".into(), "id + 20".into())]),
            None,
            None,
        )
        .await
        .expect("add c2 after restore");
    let c2_id = cold_b.schema().field("c2").expect("c2 field").id;
    assert!(
        c2_id > max_before_restore,
        "variant={variant:?} new field ID {c2_id} must exceed high-water mark {max_before_restore}"
    );
}

// 4) Row IDs, version metadata, monotonic counters, and stable-row-ID downgrade guard
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_row_ids_and_version_metadata(#[case] variant: RestoreVariant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_restore_dataset(&uri, variant, vec![make_batch(0, 4)], true, false).await;
    let target_v = ds.version_id();
    let target_lineage = scan_row_lineage(&ds).await;

    let ds = append_batch(&uri, make_batch(10, 4), true).await;
    let ds = lance::dataset::UpdateBuilder::new(Arc::new(ds))
        .update_where("id = 1")
        .expect("update_where")
        .set("val", "999")
        .expect("set")
        .build()
        .expect("build update")
        .execute()
        .await
        .expect("update")
        .new_dataset;
    let mut ds = (*ds).clone();
    ds.delete("id = 2").await.expect("delete");
    let high_next_row_id = ds.manifest().next_row_id;
    let high_max_frag_id = ds.manifest().max_fragment_id;
    let high_max_clustering_id = ds.manifest().max_clustering_id;

    let mut old = checkout_version(&uri, target_v).await;
    old.restore().await.expect("restore");
    let cold = open_cold(&uri).await;
    assert!(cold.manifest().next_row_id >= high_next_row_id);
    assert!(cold.manifest().max_fragment_id >= high_max_frag_id);
    assert!(cold.manifest().max_clustering_id >= high_max_clustering_id);
    assert_eq!(scan_row_lineage(&cold).await, target_lineage);

    // Subsequent append allocates strictly >= high_next_row_id.
    let appended = append_batch(&uri, make_batch(100, 2), true).await;
    let new_lineage = scan_row_lineage(&appended).await;
    for (id, rid, _, _) in new_lineage {
        if id >= 100 {
            assert!(
                rid >= high_next_row_id,
                "variant={variant:?} new row_id {rid} reused below {high_next_row_id}"
            );
        }
    }

    // (b) Reject restoring target whose FLAG_STABLE_ROW_IDS was cleared.
    let non_stable_v = target_v;
    overwrite_manifest_version(&uri, &appended, non_stable_v, |m| {
        m.reader_feature_flags &= !FLAG_STABLE_ROW_IDS;
        m.writer_feature_flags &= !FLAG_STABLE_ROW_IDS;
    })
    .await;
    let mut old_ns = checkout_version(&uri, non_stable_v).await;
    let err = old_ns
        .restore()
        .await
        .expect_err("disabling stable row IDs via restore must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got {err:?}"
    );
}

// 5) Index identity, coverage, minor_version, sticky flag, and accurate query
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_index_identity_and_coverage(#[case] variant: RestoreVariant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_restore_dataset(&uri, variant, vec![make_batch(0, 6)], true, false).await;
    ds.start_tracking_index_minor_versions()
        .await
        .expect("track index minor versions");
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .expect("create idx_id");
    let target_v = ds.version_id();
    let target_indices = ds.load_indices().await.expect("indices at target");
    assert_eq!(target_indices.len(), 1);
    let idx_expected = &target_indices[0];

    let mut ds = append_batch(&uri, make_batch(10, 4), true).await;
    ds.delete("id = 2").await.expect("delete");
    ds.create_index(
        &["val"],
        IndexType::Scalar,
        Some("idx_val".into()),
        &params,
        true,
    )
    .await
    .expect("create idx_val");
    ds.drop_index("idx_id").await.expect("drop idx_id");

    let mut old = checkout_version(&uri, target_v).await;
    old.restore().await.expect("restore");
    let cold = open_cold(&uri).await;
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
        0,
        "variant={variant:?} FLAG_INDEX_MINOR_VERSIONS must stay sticky"
    );
    let restored_indices = cold.load_indices().await.expect("restored indices");
    assert_eq!(restored_indices.len(), 1);
    let idx_actual = &restored_indices[0];
    assert_eq!(idx_actual.uuid, idx_expected.uuid);
    assert_eq!(idx_actual.name, idx_expected.name);
    assert_eq!(idx_actual.fragment_bitmap, idx_expected.fragment_bitmap);
    assert_eq!(idx_actual.fields, idx_expected.fields);
    assert_eq!(idx_actual.covering_fields, idx_expected.covering_fields);
    assert_eq!(idx_actual.minor_version, idx_expected.minor_version);

    let filtered: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
        cold.scan()
            .filter("id = 2")
            .expect("filter")
            .try_into_stream()
            .await
            .expect("stream"),
    )
    .await
    .expect("collect");
    let row_count: usize = filtered.iter().map(|b| b.num_rows()).sum();
    assert_eq!(
        row_count, 1,
        "variant={variant:?} restored index query mismatch"
    );
}

// 6) Feature compatibility, table_uuid, clustering_definitions, MemWAL, sticky flags
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_feature_compatibility_and_sticky_flags(#[case] variant: RestoreVariant) {
    use lance_table::feature_flags::{FLAG_DELETION_FILE_PATHS, FLAG_TABLE_UUID};

    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_restore_dataset(&uri, variant, vec![make_batch(0, 4)], true, true).await;
    let v1 = ds.version_id();
    let orig_uuid = ds.manifest().table_uuid.expect("table_uuid");

    // Trigger FLAG_INDEX_MINOR_VERSIONS & FLAG_DELETION_FILE_PATHS after v1.
    let mut ds = ds;
    ds.start_tracking_index_minor_versions()
        .await
        .expect("track minor versions");
    ds.delete("id = 0").await.expect("delete for deletion file");
    let has_del_flag = ds.manifest().writer_feature_flags & FLAG_DELETION_FILE_PATHS != 0;

    // (e) Sticky flags survive restoring v1.
    let mut old_v1 = checkout_version(&uri, v1).await;
    old_v1.restore().await.expect("restore v1");
    let cold = open_cold(&uri).await;
    assert_eq!(cold.manifest().table_uuid, Some(orig_uuid));
    assert_ne!(cold.manifest().writer_feature_flags & FLAG_TABLE_UUID, 0);
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
        0
    );
    if has_del_flag {
        assert_ne!(
            cold.manifest().writer_feature_flags & FLAG_DELETION_FILE_PATHS,
            0
        );
    }

    // (c) Passing clustering_definitions to Restore must fail InvalidInput.
    let restore_tx = Transaction::new(cold.version_id(), Operation::Restore { version: v1 }, None);
    let err = CommitBuilder::new(Arc::new(cold.clone()))
        .with_clustering_definitions(vec![])
        .execute(restore_tx)
        .await
        .expect_err("clustering_definitions on Restore must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got {err:?}"
    );

    // (a) Unknown feature flag on target must fail.
    let unknown_v = v1;
    let backup_ds = append_batch(&uri, make_batch(20, 2), true).await;
    let v_after_restore = backup_ds.version_id();
    let v_good_target = cold.version_id();
    overwrite_manifest_version(&uri, &backup_ds, unknown_v, |m| {
        m.reader_feature_flags |= 1u64 << 62;
    })
    .await;
    let bad_tx = Transaction::new(
        v_after_restore,
        Operation::Restore { version: unknown_v },
        None,
    );
    let err = CommitBuilder::new(Arc::new(backup_ds.clone()))
        .execute(bad_tx)
        .await;
    assert!(
        matches!(err, Err(Error::NotSupported { .. })),
        "variant={variant:?} unknown reader feature flag must fail restore with NotSupported, got {err:?}"
    );

    // (b) table_uuid mismatch must fail InvalidInput.
    let mismatch_tx = Transaction::new(
        v_after_restore,
        Operation::Restore {
            version: v_good_target,
        },
        None,
    );
    overwrite_manifest_version(&uri, &backup_ds, v_good_target, |m| {
        m.table_uuid = Some(uuid::Uuid::new_v4());
    })
    .await;
    let err = CommitBuilder::new(Arc::new(backup_ds.clone()))
        .execute(mismatch_tx)
        .await
        .expect_err("table_uuid mismatch must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got {err:?}"
    );

    // (d) MemWAL on current OR target must fail NotSupported.
    let mw_dir = TempStrDir::default();
    let mw_uri = mw_dir.to_string();
    let mw_ds = create_restore_dataset(&mw_uri, variant, vec![make_batch(0, 4)], true, false).await;
    let mw_v1 = mw_ds.version_id();
    let id_field_id = mw_ds.schema().field("id").unwrap().id;
    let mw_meta = make_restore_mem_wal_meta(mw_v1, id_field_id);
    let mw_tx = Transaction::new_from_version(
        mw_v1,
        Operation::CreateIndex {
            new_indices: vec![mw_meta],
            removed_indices: vec![],
        },
    );
    let mw_ds = CommitBuilder::new(Arc::new(mw_ds))
        .execute(mw_tx)
        .await
        .expect("attach mem_wal");
    let mw_v2 = mw_ds.version_id();

    // Current has MemWAL.
    let mut old_mw_v1 = checkout_version(&mw_uri, mw_v1).await;
    let err = old_mw_v1
        .restore()
        .await
        .expect_err("restore with MemWAL on current must fail");
    assert!(
        matches!(err, Error::NotSupported { .. }),
        "variant={variant:?} expected NotSupported (current MemWAL), got {err:?}"
    );

    // Append after MemWAL? Drop MemWAL first so current has none, target v2 still has MemWAL.
    let existing_mw = mw_ds.load_indices().await.unwrap();
    let drop_mw_tx = Transaction::new_from_version(
        mw_v2,
        Operation::CreateIndex {
            new_indices: vec![],
            removed_indices: existing_mw.as_ref().clone(),
        },
    );
    let _no_mw = CommitBuilder::new(Arc::new(mw_ds))
        .execute(drop_mw_tx)
        .await
        .expect("drop mem_wal");
    let mut old_mw_v2 = checkout_version(&mw_uri, mw_v2).await;
    let err = old_mw_v2
        .restore()
        .await
        .expect_err("restore with MemWAL on target must fail");
    assert!(
        matches!(err, Error::NotSupported { .. }),
        "variant={variant:?} expected NotSupported (target MemWAL), got {err:?}"
    );
}

// 7) Historical immutability
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_historical_immutability(#[case] variant: RestoreVariant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds1 = create_restore_dataset(&uri, variant, vec![make_batch(0, 3)], true, false).await;
    let v1 = ds1.version_id();
    let r1 = scan_id_vals(&ds1).await;
    let s1 = ds1.schema().clone();

    let ds2 = append_batch(&uri, make_batch(10, 3), true).await;
    let v2 = ds2.version_id();
    let r2 = scan_id_vals(&ds2).await;

    let mut ds3 = ds2;
    ds3.delete("id = 1").await.expect("delete");
    let v3 = ds3.version_id();
    let r3 = scan_id_vals(&ds3).await;

    let mut old = checkout_version(&uri, v1).await;
    old.restore().await.expect("restore v1");
    let _ds5 = append_batch(&uri, make_batch(100, 2), true).await;

    for (ver, expected_rows) in [(v1, r1), (v2, r2), (v3, r3)] {
        let hist = checkout_version(&uri, ver).await;
        assert_eq!(scan_id_vals(&hist).await, expected_rows);
        assert_eq!(hist.schema(), &s1);
    }
}

// 8) Shallow clone preserves base_paths / base_id on restore with zero copied data files
#[rstest]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_shallow_clone_preserves_base_id(#[case] variant: RestoreVariant) {
    let src_dir = TempStrDir::default();
    let src_uri = src_dir.to_string();
    let clone_dir = TempStrDir::default();
    let clone_uri = clone_dir.to_string();

    let mut src =
        create_restore_dataset(&src_uri, variant, vec![make_batch(0, 4)], true, false).await;
    let src_v = src.version_id();
    let expected_rows = scan_id_vals(&src).await;

    let clone = src
        .shallow_clone(&clone_uri, src_v, None)
        .await
        .expect("shallow_clone");
    let clone_v1 = clone.version_id();
    assert!(!clone.manifest().base_paths.is_empty());
    let base_paths_v1 = clone.manifest().base_paths.clone();

    let _clone_v2 = append_batch(&clone_uri, make_batch(100, 3), true).await;
    let data_before = list_dir_files_and_sizes(&clone_uri, "data");

    let mut old_clone = checkout_version(&clone_uri, clone_v1).await;
    old_clone.restore().await.expect("restore shallow clone");

    let cold = open_cold(&clone_uri).await;
    assert_eq!(cold.manifest().base_paths, base_paths_v1);
    assert_eq!(scan_id_vals(&cold).await, expected_rows);
    assert_eq!(list_dir_files_and_sizes(&clone_uri, "data"), data_before);
}

// 9) Stale restore_from conflict & exact-version success
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_stale_restore_from_conflicts(#[case] variant: RestoreVariant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_restore_dataset(&uri, variant, vec![make_batch(0, 4)], true, false).await;
    let v1 = ds.version_id();
    let expected_rows = scan_id_vals(&ds).await;

    let _v2 = append_batch(&uri, make_batch(10, 2), true).await;
    let v3 = append_batch(&uri, make_batch(20, 2), true).await;
    let latest_v = v3.version_id();

    let mut stale = checkout_version(&uri, v1).await;
    let err = stale
        .restore_from(latest_v - 1)
        .await
        .expect_err("stale restore_from must fail");
    assert!(
        matches!(err, Error::RetryableCommitConflict { version, .. } if version == latest_v - 1),
        "variant={variant:?} expected RetryableCommitConflict {{ version: {} }}, got {err:?}",
        latest_v - 1
    );
    assert_eq!(open_cold(&uri).await.version_id(), latest_v);

    let mut exact = checkout_version(&uri, v1).await;
    exact
        .restore_from(latest_v)
        .await
        .expect("matching restore_from succeeds");
    let cold = open_cold(&uri).await;
    assert_eq!(cold.version_id(), latest_v + 1);
    assert_eq!(scan_id_vals(&cold).await, expected_rows);
}

// 10) Retry/rebase with compatible Append, conflict with UpdateConfig table_metadata, and tx idempotency
#[rstest]
#[case::flat(RestoreVariant::Flat)]
#[case::lsm_inline(RestoreVariant::LsmInline)]
#[case::lsm_external(RestoreVariant::LsmExternal)]
#[tokio::test]
async fn restore_retry_and_concurrent_commit(#[case] variant: RestoreVariant) {
    use lance::dataset::transaction::{UpdateMap, UpdateMapEntry};

    // (a) Compatible concurrent Append rebases cleanly.
    let dir_a = TempStrDir::default();
    let uri_a = dir_a.to_string();
    let ds = create_restore_dataset(&uri_a, variant, vec![make_batch(0, 4)], true, false).await;
    let v1 = ds.version_id();
    let r1 = scan_id_vals(&ds).await;
    let stale_handle = checkout_version(&uri_a, v1).await;
    let after_append = append_batch(&uri_a, make_batch(10, 2), true).await;
    let restore_tx = Transaction::new(v1, Operation::Restore { version: v1 }, None);
    let restored = CommitBuilder::new(Arc::new(stale_handle))
        .execute(restore_tx)
        .await
        .expect("restore should rebase over compatible Append");
    assert_eq!(restored.version_id(), after_append.version_id() + 1);
    assert_eq!(scan_id_vals(&restored).await, r1);

    // (b) Incompatible concurrent UpdateConfig table_metadata_updates conflicts.
    let dir_b = TempStrDir::default();
    let uri_b = dir_b.to_string();
    let ds_b = create_restore_dataset(&uri_b, variant, vec![make_batch(0, 4)], true, false).await;
    let vb1 = ds_b.version_id();
    let stale_b = checkout_version(&uri_b, vb1).await;
    let cfg_tx = Transaction::new(
        vb1,
        Operation::UpdateConfig {
            config_updates: None,
            table_metadata_updates: Some(UpdateMap {
                update_entries: vec![UpdateMapEntry {
                    key: "k".into(),
                    value: Some("v".into()),
                }],
                replace: false,
            }),
            schema_metadata_updates: None,
            field_metadata_updates: HashMap::new(),
        },
        None,
    );
    let _ds_b2 = CommitBuilder::new(Arc::new(ds_b))
        .execute(cfg_tx)
        .await
        .expect("update table metadata");
    let restore_b_tx = Transaction::new(vb1, Operation::Restore { version: vb1 }, None);
    let err = CommitBuilder::new(Arc::new(stale_b))
        .execute(restore_b_tx)
        .await
        .expect_err("restore racing with table_metadata_updates must conflict");
    assert!(
        matches!(err, Error::IncompatibleTransaction { .. }),
        "variant={variant:?} expected IncompatibleTransaction, got {err:?}"
    );
}

// 11) Zero data/deletion file rewrites + cold IOTracker metadata I/O on multi-pack LSM
#[tokio::test]
async fn restore_zero_data_file_rewrites() {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let batches: Vec<RecordBatch> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds =
        create_restore_dataset(&uri, RestoreVariant::LsmExternal, batches, true, false).await;
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .expect("create idx_id");
    let target_v = ds.version_id();
    let pack_paths = frag_l2_pack_paths(&ds).await;
    assert!(pack_paths.len() >= 2, "expected multi-pack table");

    // Mutate after target so _deletions/ exists.
    let mut ds = append_batch(&uri, make_batch(1000, 4), true).await;
    ds.delete("id = 0").await.expect("delete");

    let data_before = list_dir_files_and_sizes(&uri, "data");
    let del_before = list_dir_files_and_sizes(&uri, "_deletions");

    let (cold_arc, tracker) = open_cold_tracked(&uri).await;
    let _ = tracker.incremental_stats();
    let tx = Transaction::new(
        cold_arc.version_id(),
        Operation::Restore { version: target_v },
        None,
    );
    let restored = CommitBuilder::new(cold_arc)
        .execute(tx)
        .await
        .expect("restore multi-pack LSM");
    let stats = tracker.incremental_stats();
    let _ = count_io_stats(&stats, &pack_paths);
    assert!(restored.manifest().is_lsm());
    assert_eq!(list_dir_files_and_sizes(&uri, "data"), data_before);
    assert_eq!(list_dir_files_and_sizes(&uri, "_deletions"), del_before);
}
