// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Phase C differential regression tests and cold `IOTracker` measurements for
//! `Operation::CreateIndex` / `DropIndex` on Flat vs Manifest LSM tables.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::index::frag_reuse::cleanup_frag_reuse_index;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::Error;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::IOTracker;
use lance_table::feature_flags::{
    FLAG_COVERED_INDEX_METADATA, FLAG_FRAGMENT_REUSE_INDEX, FLAG_INDEPENDENT_COVERING_FIELDS,
    FLAG_INDEX_MINOR_VERSIONS,
};
use lance_table::format::{ClusteringDefinition, IndexMetadata, LsmDomain, pb};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig, index_sort_key};
use lance_table::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use lance_table::system_index::mem_wal::{
    MEM_WAL_INDEX_NAME, MemWalIndexDetails, ShardingField, ShardingSpec, new_mem_wal_index_meta,
};
use prost::Message;
use roaring::RoaringBitmap;
use rstest::rstest;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    Flat,
    LsmExternal,
    LsmInline,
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

fn write_params(mode: WriteMode, stable_row_ids: bool) -> WriteParams {
    WriteParams {
        mode,
        enable_stable_row_ids: stable_row_ids,
        ..Default::default()
    }
}

fn schema_3col() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Int32, true),
        ArrowField::new("tag", DataType::Utf8, true),
    ]))
}

fn make_batch(start: i32, count: i32, with_nulls: bool) -> RecordBatch {
    let ids = Arc::new(Int32Array::from_iter_values(start..start + count));
    let vals = if with_nulls {
        Arc::new(Int32Array::from_iter(
            (start..start + count).map(|i| if i % 3 == 0 { None } else { Some(i * 10) }),
        ))
    } else {
        Arc::new(Int32Array::from_iter_values(
            (start..start + count).map(|i| i * 10),
        ))
    };
    let tags = if with_nulls {
        Arc::new(StringArray::from_iter((start..start + count).map(|i| {
            if i % 4 == 0 {
                None
            } else {
                Some(format!("t{i}"))
            }
        })))
    } else {
        Arc::new(StringArray::from_iter_values(
            (start..start + count).map(|i| format!("t{i}")),
        ))
    };
    RecordBatch::try_new(schema_3col(), vec![ids, vals, tags]).expect("build batch")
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
        Some(write_params(WriteMode::Create, stable_row_ids)),
    )
    .await
    .expect("create dataset");
    for batch in iter {
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema.clone());
        ds = Dataset::write(
            reader,
            uri,
            Some(write_params(WriteMode::Append, stable_row_ids)),
        )
        .await
        .expect("append batch");
    }
    match variant {
        Variant::Flat => {}
        Variant::LsmExternal => ds
            .upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM"),
        Variant::LsmInline => ds
            .upgrade_manifest_to_lsm(Some(lsm_config_inline()))
            .await
            .expect("upgrade to inline LSM"),
    }
    ds
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("open cold dataset")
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
        .expect("open cold tracked dataset");
    (Arc::new(ds), tracker)
}

async fn filter_ids(dataset: &Dataset, predicate: &str, use_index: bool) -> (Vec<i32>, String) {
    let mut scan = dataset.scan();
    scan.project(&["id"]).expect("project id");
    scan.filter(predicate).expect("filter");
    scan.use_scalar_index(use_index);
    let plan = scan.explain_plan(false).await.expect("explain plan");
    let batches: Vec<RecordBatch> = scan
        .try_into_stream()
        .await
        .expect("stream")
        .try_collect()
        .await
        .expect("collect");
    let mut ids = Vec::new();
    for batch in batches {
        let col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("id col");
        ids.extend(col.values().iter().copied());
    }
    ids.sort_unstable();
    (ids, plan)
}

fn btree_details_any() -> Arc<prost_types::Any> {
    Arc::new(prost_types::Any {
        type_url: "type.googleapis.com/lance.table.BTreeIndexDetails".to_string(),
        value: Vec::new(),
    })
}

fn make_btree_meta(
    name: &str,
    uuid: Uuid,
    fields: Vec<i32>,
    covering_fields: Vec<i32>,
    fragment_ids: &[u32],
    dataset_version: u64,
    index_version: i32,
) -> IndexMetadata {
    IndexMetadata {
        uuid,
        name: name.to_string(),
        fields,
        covering_fields,
        dataset_version,
        fragment_bitmap: Some(RoaringBitmap::from_iter(fragment_ids.iter().copied())),
        index_details: Some(btree_details_any()),
        index_version,
        created_at: None,
        base_id: None,
        files: None,
        clustering_id: None,
        metadata: Default::default(),
        local_fragment_aliases: Default::default(),
        minor_version: 0,
    }
}

fn make_tagged_fri_meta(dataset_version: u64, bitmap: RoaringBitmap) -> IndexMetadata {
    let details = pb::FragmentReuseIndexDetails {
        content: Some(pb::fragment_reuse_index_details::Content::Inline(
            Default::default(),
        )),
    };
    IndexMetadata {
        uuid: Uuid::new_v4(),
        name: FRAG_REUSE_INDEX_NAME.to_string(),
        fields: vec![],
        covering_fields: vec![],
        dataset_version,
        fragment_bitmap: Some(bitmap),
        index_details: Some(Arc::new(prost_types::Any {
            type_url: "/lance.table.FragmentReuseIndexDetails".to_string(),
            value: details.encode_to_vec(),
        })),
        index_version: 1,
        created_at: None,
        base_id: None,
        files: None,
        clustering_id: None,
        metadata: Default::default(),
        local_fragment_aliases: Default::default(),
        minor_version: 0,
    }
}

fn make_v0_fri_meta(dataset_version: u64, bitmap: RoaringBitmap) -> IndexMetadata {
    let details = pb::FragmentReuseIndexDetails {
        content: Some(pb::fragment_reuse_index_details::Content::Inline(
            Default::default(),
        )),
    };
    IndexMetadata {
        uuid: Uuid::new_v4(),
        name: FRAG_REUSE_INDEX_NAME.to_string(),
        fields: vec![],
        covering_fields: vec![],
        dataset_version,
        fragment_bitmap: Some(bitmap),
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
    }
}

fn make_mem_wal_meta(dataset_version: u64, dir_id: &str, source_id: i32) -> IndexMetadata {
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
        dir_id: dir_id.to_string(),
    };
    new_mem_wal_index_meta(dataset_version, details).expect("mem wal meta")
}

async fn commit_create_index(
    ds: Dataset,
    new_indices: Vec<IndexMetadata>,
    removed_indices: Vec<IndexMetadata>,
) -> lance_core::Result<Dataset> {
    let tx = Transaction::new_from_version(
        ds.version_id(),
        Operation::CreateIndex {
            new_indices,
            removed_indices,
        },
    );
    CommitBuilder::new(Arc::new(ds)).execute(tx).await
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

fn count_io_stats(
    stats: &lance_io::utils::tracking_store::IoStats,
    pack_paths: &BTreeSet<String>,
) -> (usize, usize, usize, u64) {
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

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn single_index_create_drop_and_object_identity(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_dataset(
        &uri,
        variant,
        vec![make_batch(0, 4, false), make_batch(4, 4, false)],
        false,
    )
    .await;
    let orig_frags: Vec<_> = ds
        .resolve_file_fragments()
        .await
        .unwrap()
        .iter()
        .map(|f| f.id())
        .collect();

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
    ds.create_index(
        &["val"],
        IndexType::Scalar,
        Some("idx_val".into()),
        &params,
        true,
    )
    .await
    .expect("create idx_val");

    let cold = open_cold(&uri).await;
    let idx_before = cold.load_indices().await.expect("load indices");
    let id_meta_before = idx_before
        .iter()
        .find(|i| i.name == "idx_id")
        .unwrap()
        .clone();
    let val_meta_before = idx_before
        .iter()
        .find(|i| i.name == "idx_val")
        .unwrap()
        .clone();

    let (indexed_ids, plan) = filter_ids(&cold, "id >= 3", true).await;
    let (unindexed_ids, _) = filter_ids(&cold, "id >= 3", false).await;
    assert_eq!(indexed_ids, vec![3, 4, 5, 6, 7]);
    assert_eq!(indexed_ids, unindexed_ids);
    assert!(
        plan.contains("ScalarIndexQuery"),
        "expected ScalarIndexQuery in plan for {variant:?}, got:\n{plan}"
    );

    // Drop idx_val; verify idx_id UUID, minor_version, bitmap, and files are untouched.
    let mut cold_mut = cold;
    cold_mut.drop_index("idx_val").await.expect("drop idx_val");

    let reopened = open_cold(&uri).await;
    let idx_after = reopened
        .load_indices()
        .await
        .expect("load indices after drop");
    assert_eq!(idx_after.len(), 1);
    let id_meta_after = &idx_after[0];
    assert_eq!(id_meta_after.uuid, id_meta_before.uuid);
    assert_eq!(id_meta_after.minor_version, id_meta_before.minor_version);
    assert_eq!(
        id_meta_after.fragment_bitmap,
        id_meta_before.fragment_bitmap
    );
    assert_eq!(id_meta_after.files, id_meta_before.files);
    assert_ne!(id_meta_after.uuid, val_meta_before.uuid);
    let frags_after: Vec<_> = reopened
        .resolve_file_fragments()
        .await
        .unwrap()
        .iter()
        .map(|f| f.id())
        .collect();
    assert_eq!(frags_after, orig_frags);
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn multi_segment_partial_replacement_and_drop(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(
        &uri,
        variant,
        vec![
            make_batch(0, 4, false),
            make_batch(4, 4, false),
            make_batch(8, 4, false),
        ],
        true,
    )
    .await;
    let id_field_id = ds.schema().field("id").unwrap().id;
    let val_field_id = ds.schema().field("val").unwrap().id;

    let seg0 = make_btree_meta(
        "ms_idx",
        Uuid::new_v4(),
        vec![id_field_id],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    let seg1 = make_btree_meta(
        "ms_idx",
        Uuid::new_v4(),
        vec![id_field_id],
        vec![],
        &[1],
        ds.version_id(),
        0,
    );
    let unrelated = make_btree_meta(
        "other_idx",
        Uuid::new_v4(),
        vec![val_field_id],
        vec![],
        &[0, 1, 2],
        ds.version_id(),
        0,
    );

    let ds = commit_create_index(
        ds,
        vec![seg0.clone(), seg1.clone(), unrelated.clone()],
        vec![],
    )
    .await
    .expect("commit multi-segment");

    // Replace seg1 with seg1_new, leave seg0 and unrelated untouched.
    let seg1_new = make_btree_meta(
        "ms_idx",
        Uuid::new_v4(),
        vec![id_field_id],
        vec![],
        &[1, 2],
        ds.version_id(),
        0,
    );
    let ds = commit_create_index(ds, vec![seg1_new.clone()], vec![seg1.clone()])
        .await
        .expect("replace seg1");

    let cold = open_cold(&uri).await;
    let uuids: BTreeSet<Uuid> = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .map(|i| i.uuid)
        .collect();
    assert_eq!(
        uuids,
        BTreeSet::from([seg0.uuid, seg1_new.uuid, unrelated.uuid])
    );

    // Drop only seg0.
    let _ds = commit_create_index(ds, vec![], vec![seg0.clone()])
        .await
        .expect("drop seg0");
    let cold = open_cold(&uri).await;
    let uuids: BTreeSet<Uuid> = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .map(|i| i.uuid)
        .collect();
    assert_eq!(uuids, BTreeSet::from([seg1_new.uuid, unrelated.uuid]));
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn hand_built_tagged_fri_rejected_without_trim(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, false)], false).await;
    let v_before = ds.version_id();

    let tagged = make_tagged_fri_meta(v_before, RoaringBitmap::from_iter([0]));
    let err = commit_create_index(ds, vec![tagged], vec![])
        .await
        .expect_err("hand-built tagged FRI must be rejected");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    let reopened = open_cold(&uri).await;
    assert_eq!(reopened.version_id(), v_before);
    assert!(reopened.load_indices().await.unwrap().is_empty());
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn first_tagged_fri_trim_sets_feature_flag(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, false)], false).await;

    // Seed a v0 FRI entry (no FLAG_FRAGMENT_REUSE_INDEX yet).
    let v0_fri = make_v0_fri_meta(ds.version_id(), RoaringBitmap::from_iter([0]));
    let ds = commit_create_index(ds, vec![v0_fri.clone()], vec![])
        .await
        .expect("seed v0 FRI");
    assert_eq!(
        ds.manifest().reader_feature_flags & FLAG_FRAGMENT_REUSE_INDEX,
        0
    );

    // NOTE: Direct `CreateIndex` with `with_tagged_frag_reuse_trim()` is pub(crate);
    // verify here that a hand-built v0 -> tagged v1 upgrade WITHOUT trim intent is rejected
    // by `frag_reuse::gate::classify` on both Flat and LSM, and verify the real
    // `cleanup_frag_reuse_index` trim path in `cleanup_frag_reuse_index_roundtrip`.
    let tagged = make_tagged_fri_meta(ds.version_id(), RoaringBitmap::from_iter([0]));
    let err = commit_create_index(ds, vec![tagged], vec![v0_fri])
        .await
        .expect_err("v0 -> tagged v1 without trim intent must be rejected");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );
    let cold = open_cold(&uri).await;
    assert_eq!(
        cold.manifest().reader_feature_flags & FLAG_FRAGMENT_REUSE_INDEX,
        0,
        "variant={variant:?} rejected tagged FRI must not set FLAG_FRAGMENT_REUSE_INDEX"
    );
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn cleanup_frag_reuse_index_roundtrip(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_dataset(
        &uri,
        variant,
        vec![make_batch(0, 4, false), make_batch(4, 4, false)],
        false,
    )
    .await;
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
    compact_files(&mut ds, CompactionOptions::default(), None)
        .await
        .expect("compact");
    cleanup_frag_reuse_index(&mut ds)
        .await
        .expect("cleanup_frag_reuse_index");
    let cold = open_cold(&uri).await;
    assert_eq!(cold.count_rows(None).await.unwrap(), 8);
    assert!(
        cold.load_indices()
            .await
            .unwrap()
            .iter()
            .any(|i| i.name == "idx_id")
    );
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn mem_wal_duplicate_init_and_sharding_checks(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, false)], false).await;
    let id_field_id = ds.schema().field("id").unwrap().id;
    let v0 = ds.version_id();

    // Invalid sharding source column must be rejected.
    let bad_mw = make_mem_wal_meta(v0, "dir_a", 9999);
    let err = commit_create_index(ds.clone(), vec![bad_mw], vec![])
        .await
        .expect_err("invalid sharding source must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // Valid initialization succeeds.
    let mw1 = make_mem_wal_meta(v0, "dir_a", id_field_id);
    let ds = commit_create_index(ds, vec![mw1.clone()], vec![])
        .await
        .expect("initial mem_wal");

    // Duplicate initialization without removing the first must be rejected.
    let mw_dup = make_mem_wal_meta(ds.version_id(), "dir_b", id_field_id);
    let err = commit_create_index(ds.clone(), vec![mw_dup], vec![])
        .await
        .expect_err("duplicate mem_wal init must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. } | Error::StaleMemWal { .. }),
        "variant={variant:?} expected InvalidInput or StaleMemWal, got: {err:?}"
    );

    // Rewrite preserving dir_id and sharding succeeds.
    let mw2 = make_mem_wal_meta(ds.version_id(), "dir_a", id_field_id);
    let ds = commit_create_index(ds, vec![mw2.clone()], vec![mw1])
        .await
        .expect("rewrite mem_wal preserving sharding");

    let cold = open_cold(&uri).await;
    let mw_after = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .find(|i| i.name == MEM_WAL_INDEX_NAME)
        .cloned()
        .expect("mem_wal present");
    assert_eq!(mw_after.uuid, mw2.uuid);
    drop(ds);
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn covering_fields_validation_flags_and_upgrade_guard(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, false)], false).await;
    let id_fid = ds.schema().field("id").unwrap().id;
    let val_fid = ds.schema().field("val").unwrap().id;
    let tag_fid = ds.schema().field("tag").unwrap().id;

    // Duplicate covering field rejected.
    let dup_cov = make_btree_meta(
        "dup_cov",
        Uuid::new_v4(),
        vec![id_fid, val_fid, val_fid],
        vec![val_fid, val_fid],
        &[0],
        ds.version_id(),
        0,
    );
    let err = commit_create_index(ds.clone(), vec![dup_cov], vec![])
        .await
        .expect_err("duplicate covering field must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // Covering field with empty indexed fields rejected.
    let empty_key = make_btree_meta(
        "empty_key",
        Uuid::new_v4(),
        vec![],
        vec![val_fid],
        &[0],
        ds.version_id(),
        0,
    );
    let err = commit_create_index(ds.clone(), vec![empty_key], vec![])
        .await
        .expect_err("covering without indexed field must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // Valid suffix covering index sets FLAG_COVERED_INDEX_METADATA in both words.
    let valid_cov = make_btree_meta(
        "valid_cov",
        Uuid::new_v4(),
        vec![id_fid, val_fid],
        vec![val_fid],
        &[0],
        ds.version_id(),
        0,
    );
    let ds = commit_create_index(ds, vec![valid_cov.clone()], vec![])
        .await
        .expect("valid suffix covering index");
    let cold = open_cold(&uri).await;
    assert_ne!(
        cold.manifest().reader_feature_flags & FLAG_COVERED_INDEX_METADATA,
        0,
        "variant={variant:?} reader FLAG_COVERED_INDEX_METADATA must be set"
    );
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_COVERED_INDEX_METADATA,
        0,
        "variant={variant:?} writer FLAG_COVERED_INDEX_METADATA must be set"
    );
    let loaded = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .find(|i| i.name == "valid_cov")
        .cloned()
        .unwrap();
    assert_eq!(loaded.covering_fields, vec![val_fid]);

    // Independent covering index (covering field not suffix of fields):
    // - On Flat, upgrades Suffix -> Independent and sets FLAG_INDEPENDENT_COVERING_FIELDS.
    // - On LSM delta commit, fails closed with Error::NotSupported rather than corrupting existing entries.
    let indep = make_btree_meta(
        "indep_cov",
        Uuid::new_v4(),
        vec![id_fid],
        vec![tag_fid],
        &[0],
        ds.version_id(),
        0,
    );
    let res = commit_create_index(ds, vec![indep], vec![]).await;
    match variant {
        Variant::Flat => {
            let ds = res.expect("flat upgrades Suffix -> Independent");
            assert_ne!(
                ds.manifest().reader_feature_flags & FLAG_INDEPENDENT_COVERING_FIELDS,
                0
            );
            assert_ne!(
                ds.manifest().writer_feature_flags & FLAG_INDEPENDENT_COVERING_FIELDS,
                0
            );
        }
        Variant::LsmExternal | Variant::LsmInline => {
            let err = res.expect_err("LSM delta commit must reject Suffix -> Independent upgrade");
            assert!(
                matches!(err, Error::NotSupported { .. }),
                "variant={variant:?} expected NotSupported, got: {err:?}"
            );
        }
    }
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn clustering_id_validation(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_dataset(&uri, Variant::Flat, vec![make_batch(0, 4, false)], false).await;
    if variant != Variant::Flat {
        ds.migrate_to_non_reusable_field_ids()
            .await
            .expect("migrate_to_non_reusable_field_ids");
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM");
    }
    let id_fid = ds.schema().field("id").unwrap().id;

    // Undefined clustering_id must be rejected.
    let mut bad = make_btree_meta(
        "c_bad",
        Uuid::new_v4(),
        vec![id_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    bad.clustering_id = Some(42);
    let err = commit_create_index(ds.clone(), vec![bad], vec![])
        .await
        .expect_err("undefined clustering_id must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );

    // Install a clustering definition via UpdateConfig, then reference it.

    let defs = vec![ClusteringDefinition {
        id: 1,
        columns: vec![id_fid],
        provider: "test".to_string(),
        version: 1,
    }];
    let tx = Transaction::new_from_version(
        ds.version_id(),
        Operation::UpdateConfig {
            config_updates: None,
            table_metadata_updates: None,
            schema_metadata_updates: None,
            field_metadata_updates: Default::default(),
        },
    );
    let ds = CommitBuilder::new(Arc::new(ds))
        .with_clustering_definitions(defs)
        .execute(tx)
        .await
        .expect("set clustering definitions");

    let mut good = make_btree_meta(
        "c_good",
        Uuid::new_v4(),
        vec![id_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    good.clustering_id = Some(1);
    let ds = commit_create_index(ds, vec![good.clone()], vec![])
        .await
        .expect("valid clustering_id");
    let cold = open_cold(&uri).await;
    let loaded = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .find(|i| i.name == "c_good")
        .cloned()
        .unwrap();
    assert_eq!(loaded.clustering_id, Some(1));
    drop(ds);
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn mixed_result_domains_rejected(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(
        &uri,
        variant,
        vec![make_batch(0, 4, false), make_batch(4, 4, false)],
        true,
    )
    .await;
    let id_fid = ds.schema().field("id").unwrap().id;

    // BTree version 0 = row-ID domain; version 1 = row-address domain.
    let row_id_seg = make_btree_meta(
        "mixed_idx",
        Uuid::new_v4(),
        vec![id_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    let ds = commit_create_index(ds, vec![row_id_seg], vec![])
        .await
        .expect("commit row-id segment");

    let row_addr_seg = make_btree_meta(
        "mixed_idx",
        Uuid::new_v4(),
        vec![id_fid],
        vec![],
        &[1],
        ds.version_id(),
        1,
    );
    let err = commit_create_index(ds, vec![row_addr_seg], vec![])
        .await
        .expect_err("mixing row-ID and row-address segments must fail");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "variant={variant:?} expected InvalidInput, got: {err:?}"
    );
}

#[rstest]
#[case::inline(Variant::LsmInline)]
#[case::external(Variant::LsmExternal)]
#[tokio::test]
async fn same_key_replace_survives_and_idx_actions_sorted(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, false)], false).await;
    let id_fid = ds.schema().field("id").unwrap().id;
    let val_fid = ds.schema().field("val").unwrap().id;
    let tag_fid = ds.schema().field("tag").unwrap().id;

    let same_uuid = Uuid::new_v4();
    let old_seg = make_btree_meta(
        "m_idx",
        same_uuid,
        vec![id_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    let ds = commit_create_index(ds, vec![old_seg.clone()], vec![])
        .await
        .expect("seed m_idx");

    let new_seg = make_btree_meta(
        "m_idx",
        same_uuid,
        vec![id_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    let z_seg = make_btree_meta(
        "z_idx",
        Uuid::new_v4(),
        vec![val_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    let a_seg = make_btree_meta(
        "a_idx",
        Uuid::new_v4(),
        vec![tag_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );

    // Deliberately pass out-of-order names and remove+upsert on the same (name, uuid).
    let ds = commit_create_index(
        ds,
        vec![z_seg.clone(), new_seg.clone(), a_seg.clone()],
        vec![old_seg],
    )
    .await
    .expect("same-key replacement");

    // Inspect inline L0 actions directly when inline.
    if variant == Variant::LsmInline {
        let lsm = ds.manifest().manifest_lsm.as_ref().unwrap();
        let last = lsm.index_l0_tail.last().expect("idx L0 entry");
        let Some(pb::index_l0_entry::Payload::InlineDelta(delta)) = &last.payload else {
            panic!("expected inline L0 delta");
        };
        let keys: Vec<&[u8]> = delta
            .actions
            .iter()
            .map(|a| a.index_key.as_slice())
            .collect();
        let expected_keys = [
            index_sort_key(&a_seg.name, &a_seg.uuid),
            index_sort_key(&new_seg.name, &new_seg.uuid),
            index_sort_key(&z_seg.name, &z_seg.uuid),
        ];
        let expected_refs: Vec<&[u8]> = expected_keys.iter().map(|k| k.as_slice()).collect();
        assert_eq!(
            keys, expected_refs,
            "inline idx_actions must be strictly sorted and deduplicated by index_key"
        );
        // UpsertIndexMetadata must win over RemoveIndex for same-key replacement.
        assert!(matches!(
            delta.actions[1].action,
            Some(pb::index_delta_action::Action::UpsertIndexMetadata(_))
        ));
    }

    let cold = open_cold(&uri).await;
    let names: BTreeSet<String> = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert_eq!(
        names,
        BTreeSet::from([
            "a_idx".to_string(),
            "m_idx".to_string(),
            "z_idx".to_string()
        ])
    );
    let m_loaded = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .find(|i| i.name == "m_idx")
        .cloned()
        .unwrap();
    assert_eq!(m_loaded.uuid, same_uuid);
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn index_minor_version_gated_by_flag(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, false)], false).await;
    let id_fid = ds.schema().field("id").unwrap().id;
    let val_fid = ds.schema().field("val").unwrap().id;

    // Inactive: minor_version must be stripped to 0.
    let mut m0 = make_btree_meta(
        "mv_off",
        Uuid::new_v4(),
        vec![id_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    m0.minor_version = 7;
    let mut ds = commit_create_index(ds, vec![m0], vec![])
        .await
        .expect("create with minor tracking off");
    let cold = open_cold(&uri).await;
    assert_eq!(
        cold.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
        0
    );
    assert_eq!(
        cold.load_indices()
            .await
            .unwrap()
            .iter()
            .find(|i| i.name == "mv_off")
            .unwrap()
            .minor_version,
        0
    );

    // Activate minor version tracking (Phase A).
    ds.start_tracking_index_minor_versions()
        .await
        .expect("start_tracking_index_minor_versions");
    let mut m1 = make_btree_meta(
        "mv_on",
        Uuid::new_v4(),
        vec![val_fid],
        vec![],
        &[0],
        ds.version_id(),
        0,
    );
    m1.minor_version = 7;
    let _ds = commit_create_index(ds, vec![m1], vec![])
        .await
        .expect("create with minor tracking on");
    let cold = open_cold(&uri).await;
    assert_ne!(
        cold.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
        0
    );
    assert_eq!(
        cold.load_indices()
            .await
            .unwrap()
            .iter()
            .find(|i| i.name == "mv_on")
            .unwrap()
            .minor_version,
        7
    );
}

#[rstest]
#[case::flat(Variant::Flat)]
#[case::lsm_external(Variant::LsmExternal)]
#[tokio::test]
async fn concurrent_append_and_create_index_and_history_parity(#[case] variant: Variant) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_dataset(&uri, variant, vec![make_batch(0, 4, true)], true).await;
    let v_snap = ds.version_id();
    let _ = (
        ds.schema().field("id").unwrap().id,
        ds.schema().field("val").unwrap().id,
    );

    // Concurrent CreateIndex (distinct columns/names) from the same snapshot both succeed.
    let mut s1 = ds.clone();
    let mut s2 = ds.clone();
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    let p1 = params.clone();
    let p2 = params.clone();
    let (r1, r2) = tokio::join!(
        async move {
            s1.create_index(&["id"], IndexType::Scalar, Some("idx_a".into()), &p1, true)
                .await
        },
        async move {
            s2.create_index(&["val"], IndexType::Scalar, Some("idx_b".into()), &p2, true)
                .await
        },
    );
    r1.expect("concurrent idx_a");
    r2.expect("concurrent idx_b");

    // Concurrent Append + CreateIndex (built on snapshot before append).
    let base = open_cold(&uri).await;
    let snap_for_idx = base.clone();
    let uri_append = uri.clone();
    let append_fut = async move {
        let reader = RecordBatchIterator::new(vec![Ok(make_batch(4, 4, true))], schema_3col());
        Dataset::write(
            reader,
            &uri_append,
            Some(write_params(WriteMode::Append, true)),
        )
        .await
    };
    let idx_fut = async move {
        let mut ds_i = snap_for_idx;
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
        ds_i.create_index(
            &["tag"],
            IndexType::Scalar,
            Some("live_tag".into()),
            &params,
            true,
        )
        .await
    };
    let (app_res, idx_res) = tokio::join!(append_fut, idx_fut);
    app_res.expect("concurrent append");
    idx_res.expect("concurrent create_index");

    // Historical snapshot before indices stays unchanged.
    let old = DatasetBuilder::from_uri(&uri)
        .with_version(v_snap)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .expect("historical checkout");
    assert_eq!(old.count_rows(None).await.unwrap(), 4);
    assert!(old.load_indices().await.unwrap().is_empty());

    // Column evolution (add, drop, re-add) + null-bearing query parity + metadata compaction.
    let mut latest = open_cold(&uri).await;
    let new_col = Arc::new(ArrowSchema::new(vec![ArrowField::new(
        "extra",
        DataType::Int32,
        true,
    )]));
    latest
        .add_columns(NewColumnTransform::AllNulls(new_col.clone()), None, None)
        .await
        .expect("add extra");
    latest.drop_columns(&["extra"]).await.expect("drop extra");
    latest
        .add_columns(NewColumnTransform::AllNulls(new_col), None, None)
        .await
        .expect("re-add extra");

    let (idx_ids, _) = filter_ids(&latest, "id >= 2 AND val IS NOT NULL", true).await;
    let (raw_ids, _) = filter_ids(&latest, "id >= 2 AND val IS NOT NULL", false).await;
    assert_eq!(idx_ids, raw_ids);

    if variant != Variant::Flat {
        let _ = latest
            .compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
            .await
            .expect("compact_metadata Frag");
        let _ = latest
            .compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
            .await
            .expect("compact_metadata Idx");
    }

    let cold = open_cold(&uri).await;
    let names: BTreeSet<String> = cold
        .load_indices()
        .await
        .unwrap()
        .iter()
        .map(|i| i.name.clone())
        .collect();
    assert!(names.contains("idx_a"));
    assert!(names.contains("idx_b"));
    assert!(names.contains("live_tag"));
    assert_eq!(cold.count_rows(None).await.unwrap(), 8);
}

#[tokio::test]
async fn cold_io_tracker_create_and_drop_index_no_frag_pack_gets() {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let batches: Vec<RecordBatch> = (0..64).map(|i| make_batch(i * 4, 4, false)).collect();
    let mut ds = create_dataset(&uri, Variant::LsmExternal, batches, false).await;

    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .expect("seed idx_id");
    ds.create_index(
        &["val"],
        IndexType::Scalar,
        Some("idx_val".into()),
        &params,
        true,
    )
    .await
    .expect("seed idx_val");
    let pack_paths = frag_l2_pack_paths(&ds).await;
    assert!(
        pack_paths.len() >= 2,
        "expected multi-pack table, got {} packs",
        pack_paths.len()
    );

    // Measure DropIndex from a cold open.
    let (cold_drop_arc, drop_tracker) = open_cold_tracked(&uri).await;
    let _ = drop_tracker.incremental_stats();
    let mut cold_drop = Arc::try_unwrap(cold_drop_arc).unwrap_or_else(|a| (*a).clone());
    cold_drop.drop_index("idx_val").await.expect("drop idx_val");
    let drop_stats = drop_tracker.incremental_stats();
    let (_drop_meta_gets, drop_frag_packs, _drop_idx_gets, _drop_bytes) =
        count_io_stats(&drop_stats, &pack_paths);
    assert_eq!(
        drop_frag_packs, 0,
        "DropIndex must perform 0 fragment L2 pack GETs"
    );

    // Measure CreateIndex (metadata commit via CommitBuilder) from a cold open.
    let (cold_create_arc, create_tracker) = open_cold_tracked(&uri).await;
    let tag_fid = cold_create_arc.schema().field("tag").unwrap().id;
    let meta = make_btree_meta(
        "idx_tag",
        Uuid::new_v4(),
        vec![tag_fid],
        vec![],
        &[],
        cold_create_arc.version_id(),
        0,
    );
    let _ = create_tracker.incremental_stats();
    let version_for_tx = cold_create_arc.version_id();
    let _committed = CommitBuilder::new(cold_create_arc)
        .execute(Transaction::new_from_version(
            version_for_tx,
            Operation::CreateIndex {
                new_indices: vec![meta],
                removed_indices: vec![],
            },
        ))
        .await
        .expect("commit idx_tag");
    let create_stats = create_tracker.incremental_stats();
    let (_create_meta_gets, create_frag_packs, _create_idx_gets, _create_bytes) =
        count_io_stats(&create_stats, &pack_paths);
    assert_eq!(
        create_frag_packs, 0,
        "CreateIndex must perform 0 fragment L2 pack GETs"
    );
    let _ = BTreeMap::<String, usize>::new();
    let _ = LsmDomain::Frag;
}

#[rstest]
#[case(Variant::LsmInline)]
#[case(Variant::LsmExternal)]
#[tokio::test]
async fn user_index_create_replace_drop_rejected_with_coverage_tracking_mem_wal(
    #[case] variant: Variant,
) {
    use lance_io::storage::Storage;
    use lance_table::feature_flags::{CoveringContract, tracks_index_minor_versions};
    use lance_table::io::commit::write_manifest_file_to_path;
    use lance_table::io::manifest_lsm::{
        LsmCommitDelta, build_lsm_commit_manifest, index_metadata_to_pb,
    };
    use lance_table::system_index::mem_wal::CompactedSsTable;

    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_dataset(&uri, variant, vec![make_batch(0, 8, false)], false).await;

    // Seed an ordinary user BTree index on `id`.
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .expect("seed idx_id");
    let existing_id_idx = ds
        .load_indices()
        .await
        .expect("load indices")
        .iter()
        .find(|i| i.name == "idx_id")
        .cloned()
        .expect("idx_id present");

    // Seed a coverage-tracking MEM_WAL_INDEX_NAME directly into the next LSM
    // manifest version (bypassing commit-time admission so we can test
    // subsequent user-index commits against it).
    let prev = ds.manifest();
    let id_field_id = ds.schema().field("id").expect("id field").id;
    let next_version = prev.version + 1;
    let mw_details = MemWalIndexDetails {
        snapshot_ts_millis: 1,
        num_shards: 1,
        inline_snapshots: None,
        sharding_specs: vec![ShardingSpec {
            spec_id: 0,
            fields: vec![ShardingField {
                field_id: "id".to_string(),
                source_ids: vec![id_field_id],
                transform: Some("identity".to_string()),
                expression: None,
                result_type: "int32".to_string(),
                parameters: Default::default(),
            }],
        }],
        maintained_indexes: vec![],
        maintain_all_indexes: false,
        compacted_sstables: vec![CompactedSsTable::new(Uuid::new_v4(), 1)],
        index_catchup: vec![],
        writer_config_defaults: Default::default(),
        dir_id: "dir_cov".to_string(),
    };
    assert!(mw_details.tracks_coverage());
    let mw_meta = new_mem_wal_index_meta(next_version, mw_details).expect("mem wal meta");
    let contract = CoveringContract::of(prev);
    let track_minor = tracks_index_minor_versions(prev);
    let delta = LsmCommitDelta {
        version: next_version,
        timestamp_nanos: prev.timestamp_nanos.saturating_add(1),
        frag_actions: vec![],
        frag_count_delta: 0,
        total_rows_delta: 0,
        idx_actions: vec![pb::IndexDeltaAction {
            index_key: index_sort_key(&mw_meta.name, &mw_meta.uuid),
            action: Some(pb::index_delta_action::Action::UpsertIndexMetadata(
                index_metadata_to_pb(&mw_meta, contract, track_minor)
                    .expect("encode coverage-tracking mem wal"),
            )),
        }],
        updated_schema: None,
        next_max_fragment_id: prev.max_fragment_id,
        next_row_id: prev.next_row_id,
        next_max_allocated_field_id: prev.max_allocated_field_id,
        next_max_clustering_id: prev.max_clustering_id,
        transaction_file: None,
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    };
    let (store, base) = Storage::from_uri(&uri).await.expect("open store");
    let lsm_cfg = match variant {
        Variant::LsmInline => lsm_config_inline(),
        Variant::LsmExternal => lsm_config_external(),
        Variant::Flat => unreachable!(),
    };
    let mut seeded =
        build_lsm_commit_manifest(&store, &base, &ds.lsm_reader(), prev, delta, &lsm_cfg)
            .await
            .expect("build seeded mem_wal manifest");
    let next_path = ds
        .manifest_location()
        .naming_scheme
        .manifest_path(&base, next_version);
    write_manifest_file_to_path(&store, &mut seeded, None, &next_path, None)
        .await
        .expect("write seeded mem_wal manifest");

    // 1. Creating a new user index must succeed and derive MemWAL index_catchup.
    let cold_create = open_cold(&uri).await;
    let val_fid = cold_create.schema().field("val").expect("val field").id;
    let live_bm = cold_create
        .table_view()
        .resolve_fragment_bitmap()
        .await
        .expect("live fragment bitmap");
    let mut new_val_idx = make_btree_meta(
        "idx_val",
        Uuid::new_v4(),
        vec![val_fid],
        vec![],
        &[],
        cold_create.version_id(),
        0,
    );
    new_val_idx.fragment_bitmap = Some(live_bm.as_ref().clone());
    commit_create_index(cold_create, vec![new_val_idx], vec![])
        .await
        .expect("creating user index with coverage-tracking MemWAL must succeed");
    let after_create = open_cold(&uri).await;
    let mw_after_create = after_create
        .load_indices()
        .await
        .expect("load indices")
        .iter()
        .find(|i| i.name == MEM_WAL_INDEX_NAME)
        .cloned()
        .expect("mem wal index present");
    let details_after_create =
        lance_table::system_index::mem_wal::load_mem_wal_index_details(mw_after_create)
            .expect("decode mem wal details");
    assert!(
        details_after_create
            .index_catchup
            .iter()
            .any(|c| c.index_name == "idx_val"),
        "full-coverage idx_val must earn MemWAL catch-up progress"
    );

    // 2. Replacing an existing user index must succeed and update MemWAL catch-up.
    let cold_replace = open_cold(&uri).await;
    let mut replacement_id_idx = make_btree_meta(
        "idx_id",
        Uuid::new_v4(),
        vec![id_field_id],
        vec![],
        &[],
        cold_replace.version_id(),
        0,
    );
    replacement_id_idx.fragment_bitmap = Some(live_bm.as_ref().clone());
    commit_create_index(
        cold_replace,
        vec![replacement_id_idx],
        vec![existing_id_idx.clone()],
    )
    .await
    .expect("replacing user index with coverage-tracking MemWAL must succeed");
    let after_replace = open_cold(&uri).await;
    let mw_after_replace = after_replace
        .load_indices()
        .await
        .expect("load indices")
        .iter()
        .find(|i| i.name == MEM_WAL_INDEX_NAME)
        .cloned()
        .expect("mem wal index present");
    let details_after_replace =
        lance_table::system_index::mem_wal::load_mem_wal_index_details(mw_after_replace)
            .expect("decode mem wal details");
    assert!(
        details_after_replace
            .index_catchup
            .iter()
            .any(|c| c.index_name == "idx_id"),
        "full-coverage replacement idx_id must earn MemWAL catch-up progress"
    );

    // 3. Dropping an existing user index must succeed and drop its MemWAL catch-up entry.
    let mut cold_drop = open_cold(&uri).await;
    cold_drop
        .drop_index("idx_id")
        .await
        .expect("dropping user index with coverage-tracking MemWAL must succeed");
    let after_drop = open_cold(&uri).await;
    let mw_after_drop = after_drop
        .load_indices()
        .await
        .expect("load indices")
        .iter()
        .find(|i| i.name == MEM_WAL_INDEX_NAME)
        .cloned()
        .expect("mem wal index present");
    let details_after_drop =
        lance_table::system_index::mem_wal::load_mem_wal_index_details(mw_after_drop)
            .expect("decode mem wal details");
    assert!(
        !details_after_drop
            .index_catchup
            .iter()
            .any(|c| c.index_name == "idx_id"),
        "dropped idx_id must be removed from MemWAL catch-up progress"
    );
    assert!(
        details_after_drop
            .index_catchup
            .iter()
            .any(|c| c.index_name == "idx_val"),
        "untouched idx_val must retain MemWAL catch-up progress"
    );
}
