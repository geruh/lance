// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Focused regression tests and cold `IOTracker` metadata-read measurements
//! for dropped columns on Manifest LSM tables.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, Int32Array, ListArray, MapArray, RecordBatch, RecordBatchIterator,
    StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use futures::StreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::{DataOverlayGroup, Operation};
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::Error;
use lance_core::datatypes::Schema as LanceSchema;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::writer::FileWriterOptions;
use lance_index::IndexType;
use lance_index::scalar::ScalarIndexParams;
use lance_io::storage::{Storage, StorageParams};
use lance_io::utils::CachedFileSize;
use lance_io::utils::tracking_store::IOTracker;
use lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
use lance_table::format::{DataFile, Fragment, LsmDomain};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::transaction::Transaction;
use roaring::RoaringBitmap;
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
    ((b'a' + (id.rem_euclid(26) as u8)) as char).to_string()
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
    // Reset stats immediately after load() so only the operation under test is counted.
    io.incremental_stats();
    (ds, io)
}

#[allow(dead_code)]
#[derive(Debug)]
struct MetaIoStats {
    meta_gets: usize,
    distinct_meta: usize,
    read_bytes: u64,
    non_meta_gets: usize,
    sample_meta: Vec<String>,
}

fn drain_meta_io(io: &IOTracker) -> MetaIoStats {
    let stats = io.incremental_stats();
    let mut distinct_meta = BTreeSet::new();
    let mut meta_gets = 0usize;
    let mut non_meta_gets = 0usize;
    for req in &stats.requests {
        if matches!(req.method, "get" | "get_opts" | "get_range" | "get_ranges") {
            let path = req.path.as_ref();
            if path.contains("/_meta/") || path.contains("/_versions/") {
                meta_gets += 1;
                distinct_meta.insert(path.to_string());
            } else {
                non_meta_gets += 1;
            }
        }
    }
    let sample_meta = distinct_meta.iter().take(4).cloned().collect();
    MetaIoStats {
        meta_gets,
        distinct_meta: distinct_meta.len(),
        read_bytes: stats.read_bytes,
        non_meta_gets,
        sample_meta,
    }
}

fn max_field_id_in_schema_and_fragments(schema: &LanceSchema, fragments: &[Fragment]) -> i32 {
    let schema_max = schema.max_field_id().unwrap_or(-1);
    let frag_max = fragments
        .iter()
        .flat_map(|f| f.referenced_lance_files())
        .flat_map(|file| file.fields.iter().copied())
        .max()
        .unwrap_or(-1);
    schema_max.max(frag_max)
}

fn all_field_ids_in_subtree(field: &lance_core::datatypes::Field) -> Vec<i32> {
    let mut ids = vec![field.id];
    for child in &field.children {
        ids.extend(all_field_ids_in_subtree(child));
    }
    ids
}

fn assert_no_duplicate_file_field_ids(fragments: &[Fragment]) {
    for frag in fragments {
        let mut seen: BTreeMap<i32, Vec<String>> = BTreeMap::new();
        for file in &frag.files {
            for &fid in file.fields.iter() {
                seen.entry(fid).or_default().push(file.path.clone());
            }
        }
        for (fid, paths) in seen {
            assert_eq!(
                paths.len(),
                1,
                "fragment {} has duplicate providers of field {}: {:?}",
                frag.id,
                fid,
                paths
            );
        }
    }
}

async fn collect_id_utf8(ds: &Dataset, col: &str) -> BTreeMap<i32, Option<String>> {
    let mut scanner = ds.scan();
    scanner.project(&["id", col]).expect("project");
    let mut stream = scanner.try_into_stream().await.expect("scan");
    let mut out = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let b = batch.expect("batch");
        let ids = b.column(0).as_primitive::<Int32Type>();
        let vals = b.column(1).as_string::<i32>();
        for i in 0..b.num_rows() {
            let v = (!vals.is_null(i)).then(|| vals.value(i).to_string());
            out.insert(ids.value(i), v);
        }
    }
    out
}

async fn collect_id_i32(ds: &Dataset, col: &str) -> BTreeMap<i32, Option<i32>> {
    let mut scanner = ds.scan();
    scanner.project(&["id", col]).expect("project");
    let mut stream = scanner.try_into_stream().await.expect("scan");
    let mut out = BTreeMap::new();
    while let Some(batch) = stream.next().await {
        let b = batch.expect("batch");
        let ids = b.column(0).as_primitive::<Int32Type>();
        let vals = b.column(1).as_primitive::<Int32Type>();
        for i in 0..b.num_rows() {
            let v = (!vals.is_null(i)).then(|| vals.value(i));
            out.insert(ids.value(i), v);
        }
    }
    out
}

async fn collect_sorted_ids(ds: &Dataset, filter: &str, use_index: bool) -> Vec<i32> {
    let mut scanner = ds.scan();
    scanner
        .project(&["id"])
        .expect("project id")
        .filter(filter)
        .expect("filter")
        .use_scalar_index(use_index);
    let mut stream = scanner.try_into_stream().await.expect("scan");
    let mut ids = Vec::new();
    while let Some(batch) = stream.next().await {
        let b = batch.expect("batch");
        ids.extend(
            b.column(0)
                .as_primitive::<Int32Type>()
                .values()
                .iter()
                .copied(),
        );
    }
    ids.sort_unstable();
    ids
}

async fn compact_meta(ds: &mut Dataset) {
    ds.compact_metadata(LsmDomain::Frag, Some(lsm_config_external()))
        .await
        .expect("compact Frag");
    ds.compact_metadata(LsmDomain::Idx, Some(lsm_config_external()))
        .await
        .expect("compact Idx");
}

async fn commit_overlay_on_frag0(
    ds: Dataset,
    name: &str,
    fields: &[i32],
    coverage: OverlayCoverage,
    columns: Vec<ArrayRef>,
) -> Dataset {
    commit_overlay_on_fragment(ds, 0, name, fields, coverage, columns).await
}

async fn commit_overlay_on_fragment(
    ds: Dataset,
    fragment_id: u64,
    name: &str,
    fields: &[i32],
    coverage: OverlayCoverage,
    columns: Vec<ArrayRef>,
) -> Dataset {
    let read_version = ds.version_id();
    let overlay_schema = ds.schema().project_by_ids(fields, true);
    let filename = format!("{name}.lance");
    let (object_store, base) = Storage::from_uri(ds.uri())
        .await
        .expect("open object store");
    let path = base.join("data").join(filename.as_str());
    let obj_writer = object_store
        .create(&path)
        .await
        .expect("create overlay file");
    let file_version = ds.manifest().data_storage_format.lance_file_format();
    let mut writer = lance_file::versions::create_writer(
        file_version,
        obj_writer,
        overlay_schema,
        FileWriterOptions::default(),
    )
    .expect("create overlay writer");
    for (i, array) in columns.into_iter().enumerate() {
        writer
            .write_column(i, array)
            .await
            .expect("write overlay col");
    }
    let summary = writer.finish().await.expect("finish overlay writer");

    let mut data_file = DataFile::new_unstarted(filename, file_version);
    data_file.fields = writer
        .field_id_to_column_indices()
        .iter()
        .map(|(field_id, _)| *field_id as i32)
        .collect::<Vec<_>>()
        .into();
    data_file.column_indices = writer
        .field_id_to_column_indices()
        .iter()
        .map(|(_, column_index)| *column_index as i32)
        .collect::<Vec<_>>()
        .into();
    data_file.file_size_bytes = CachedFileSize::new(summary.size_bytes);

    let overlay = DataOverlayFile {
        data_file,
        coverage,
        committed_version: 0,
    };
    let tx = Transaction::new(
        read_version,
        Operation::DataOverlay {
            groups: vec![DataOverlayGroup {
                fragment_id,
                overlays: vec![overlay],
            }],
        },
        None,
    );
    CommitBuilder::new(Arc::new(ds))
        .execute(tx)
        .await
        .expect("commit DataOverlay")
}

#[tokio::test]
async fn indexed_drop_preserves_healthy_index_identity_and_history() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/indexed-drop");
    let mut ds = write_base_dataset(
        &uri,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        false,
    )
    .await;
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id index");
    ds.create_index(
        &["label"],
        IndexType::BTree,
        Some("label_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create label index");
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");
    let v_pre_drop = ds.version_id();

    let pre_indices = ds.load_indices().await.expect("pre-drop indices");
    let pre_id_idx = pre_indices
        .iter()
        .find(|i| i.name == "id_btree")
        .expect("pre id_btree")
        .clone();
    assert!(pre_indices.iter().any(|i| i.name == "label_btree"));

    ds.drop_columns(&["label"]).await.expect("drop label");
    let v_drop = ds.version_id();
    assert!(v_drop > v_pre_drop);

    let pre_id_idx_ref = &pre_id_idx;
    let check_post_drop = |d: Dataset| async move {
        assert!(d.schema().field("label").is_none());
        let indices = d.load_indices().await.expect("load indices");
        assert!(
            !indices.iter().any(|i| i.name == "label_btree"),
            "label_btree must be pruned: {indices:?}"
        );
        let id_idx = indices
            .iter()
            .find(|i| i.name == "id_btree")
            .expect("id_btree preserved");
        assert_eq!(id_idx.uuid, pre_id_idx_ref.uuid, "id_btree UUID unchanged");
        assert_eq!(
            id_idx.base_id, pre_id_idx_ref.base_id,
            "id_btree base_id unchanged"
        );
        assert_eq!(
            id_idx.fragment_bitmap, pre_id_idx_ref.fragment_bitmap,
            "id_btree fragment_bitmap unchanged"
        );
        let indexed_ge = collect_sorted_ids(&d, "id >= 3", true).await;
        let unindexed_ge = collect_sorted_ids(&d, "id >= 3", false).await;
        assert_eq!(indexed_ge, vec![3, 4, 5, 6, 7]);
        assert_eq!(indexed_ge, unindexed_ge);

        let indexed_eq = collect_sorted_ids(&d, "id = 5", true).await;
        let unindexed_eq = collect_sorted_ids(&d, "id = 5", false).await;
        assert_eq!(indexed_eq, vec![5]);
        assert_eq!(indexed_eq, unindexed_eq);
    };

    check_post_drop(ds.clone()).await;

    // Historical snapshot retains pre-drop schema, data, and label_btree index.
    let hist = open_cold_dataset(&uri)
        .await
        .checkout_version(v_pre_drop)
        .await
        .expect("checkout pre-drop");
    assert!(hist.schema().field("label").is_some());
    let hist_indices = hist.load_indices().await.expect("hist indices");
    assert!(hist_indices.iter().any(|i| i.name == "label_btree"));
    assert!(hist_indices.iter().any(|i| i.name == "id_btree"));
    let hist_labels = collect_id_utf8(&hist, "label").await;
    assert_eq!(hist_labels.get(&0), Some(&Some("a".to_string())));
    assert_eq!(hist_labels.get(&7), Some(&Some("h".to_string())));

    // Compaction + cold reopen agree.
    compact_meta(&mut ds).await;
    let reopened = open_cold_dataset(&uri).await;
    check_post_drop(reopened).await;
}

#[rstest]
#[case::drop_before_upgrade(true)]
#[case::drop_after_upgrade(false)]
#[tokio::test]
async fn nested_struct_list_map_drop_and_add_merge(#[case] drop_before: bool) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/nested-{drop_before}");

    let struct_fields = Fields::from(vec![
        ArrowField::new("a", DataType::Int32, true),
        ArrowField::new("b", DataType::Utf8, true),
    ]);
    let list_item = Arc::new(ArrowField::new(
        "item",
        DataType::Struct(Fields::from(vec![
            ArrowField::new("x", DataType::Int32, true),
            ArrowField::new("y", DataType::Utf8, true),
        ])),
        true,
    ));
    let map_entries = Arc::new(ArrowField::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            ArrowField::new("keys", DataType::Utf8, false),
            ArrowField::new("values", DataType::Int32, true),
        ])),
        false,
    ));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("s", DataType::Struct(struct_fields.clone()), true),
        ArrowField::new("lst", DataType::List(list_item.clone()), true),
        ArrowField::new("mp", DataType::Map(map_entries.clone(), false), true),
    ]));

    let ids = Arc::new(Int32Array::from(vec![0, 1, 2, 3]));
    let s_col = Arc::new(StructArray::new(
        struct_fields,
        vec![
            Arc::new(Int32Array::from(vec![10, 20, 30, 40])),
            Arc::new(StringArray::from(vec!["s0", "s1", "s2", "s3"])),
        ],
        None,
    ));
    let list_struct = StructArray::new(
        Fields::from(vec![
            ArrowField::new("x", DataType::Int32, true),
            ArrowField::new("y", DataType::Utf8, true),
        ]),
        vec![
            Arc::new(Int32Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec!["x1", "x2", "x3", "x4"])),
        ],
        None,
    );
    let lst_col = Arc::new(ListArray::new(
        list_item,
        OffsetBuffer::new(vec![0i32, 1, 2, 3, 4].into()),
        Arc::new(list_struct),
        None,
    ));
    let map_struct = StructArray::new(
        Fields::from(vec![
            ArrowField::new("keys", DataType::Utf8, false),
            ArrowField::new("values", DataType::Int32, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec!["k0", "k1", "k2", "k3"])),
            Arc::new(Int32Array::from(vec![100, 101, 102, 103])),
        ],
        None,
    );
    let mp_col = Arc::new(MapArray::new(
        map_entries,
        OffsetBuffer::new(vec![0i32, 1, 2, 3, 4].into()),
        map_struct,
        None,
        false,
    ));

    let batch = RecordBatch::try_new(schema, vec![ids, s_col, lst_col, mp_col]).expect("batch");
    let mut ds = write_base_dataset(&uri, vec![batch], !drop_before).await;

    let frags_pre = ds.resolve_fragments().await.expect("resolve pre");
    let max_pre_drop = max_field_id_in_schema_and_fragments(ds.schema(), frags_pre.as_slice());

    // Drop a nested struct child plus top-level List<Struct> and Map<Utf8, Int32>.
    ds.drop_columns(&["s.b", "lst", "mp"])
        .await
        .expect("drop nested/list/map");
    if drop_before {
        ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade after drop");
    }
    assert!(ds.is_manifest_lsm());
    assert!(ds.manifest().fragments.is_empty());

    // Add replacement nested struct (AllNulls), list (AllNulls), and merge map (file-backed).
    let new_struct_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new(
            "new_s",
            DataType::Struct(Fields::from(vec![
                ArrowField::new("c", DataType::Int32, true),
                ArrowField::new("d", DataType::Utf8, true),
            ])),
            true,
        ),
        ArrowField::new(
            "new_lst",
            DataType::List(Arc::new(ArrowField::new("item", DataType::Int32, true))),
            true,
        ),
    ]));
    ds.add_columns(NewColumnTransform::AllNulls(new_struct_schema), None, None)
        .await
        .expect("add nested AllNulls");

    let new_map_entries = Arc::new(ArrowField::new(
        "entries",
        DataType::Struct(Fields::from(vec![
            ArrowField::new("keys", DataType::Utf8, false),
            ArrowField::new("values", DataType::Int32, true),
        ])),
        false,
    ));
    let rhs_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new(
            "new_mp",
            DataType::Map(new_map_entries.clone(), false),
            true,
        ),
    ]));
    let rhs_map_struct = StructArray::new(
        Fields::from(vec![
            ArrowField::new("keys", DataType::Utf8, false),
            ArrowField::new("values", DataType::Int32, true),
        ]),
        vec![
            Arc::new(StringArray::from(vec!["m0", "m2"])),
            Arc::new(Int32Array::from(vec![500, 502])),
        ],
        None,
    );
    let rhs_map = Arc::new(MapArray::new(
        new_map_entries,
        OffsetBuffer::new(vec![0i32, 1, 2].into()),
        rhs_map_struct,
        None,
        false,
    ));
    let rhs_batch = RecordBatch::try_new(
        rhs_schema.clone(),
        vec![Arc::new(Int32Array::from(vec![0, 2])), rhs_map],
    )
    .expect("rhs batch");
    ds.merge(
        RecordBatchIterator::new(vec![Ok(rhs_batch)], rhs_schema),
        "id",
        "id",
    )
    .await
    .expect("merge new_mp");

    // Also test adding a new child inside surviving struct `s`!
    let frags_post = ds.resolve_fragments().await.expect("resolve post");
    assert_no_duplicate_file_field_ids(frags_post.as_slice());

    for col in ["new_s", "new_lst", "new_mp"] {
        let field = ds.schema().field(col).expect("new col exists");
        for fid in all_field_ids_in_subtree(field) {
            assert!(
                fid > max_pre_drop,
                "field id {fid} in {col} reused dropped/existing id (max_pre_drop={max_pre_drop})"
            );
        }
    }

    // Verify exact values & nulls across cold reopen and metadata compaction.
    compact_meta(&mut ds).await;
    let reopened = open_cold_dataset(&uri).await;
    let mut scanner = reopened.scan();
    scanner
        .project(&["id", "s", "new_s", "new_lst", "new_mp"])
        .expect("project");
    let batch = scanner.try_into_batch().await.expect("scan batch");
    assert_eq!(batch.num_rows(), 4);
    assert_eq!(batch.column_by_name("new_s").unwrap().null_count(), 4);
    assert_eq!(batch.column_by_name("new_lst").unwrap().null_count(), 4);
    let new_mp = batch.column_by_name("new_mp").unwrap().as_map();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<Int32Type>();
    for row in 0..4 {
        let id = ids.value(row);
        if id == 0 || id == 2 {
            assert!(!new_mp.is_null(row), "id={id} should have map entry");
        } else {
            assert!(new_mp.is_null(row), "id={id} should be null");
        }
    }
    let s_col = batch.column_by_name("s").unwrap().as_struct();
    assert_eq!(s_col.num_columns(), 1);
    assert_eq!(
        s_col
            .column(0)
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[10, 20, 30, 40]
    );
}

#[tokio::test]
async fn retained_shared_file_and_overlay_field_id_protection() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/overlay-and-shared");
    // Write base table and commit overlays while Flat (DataOverlay commits are not yet
    // supported directly on Manifest LSM), then upgrade to external LSM so the retained
    // overlay and shared base file live behind an empty inline fragment inventory.
    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], false).await;

    // Part A: Add column `extra` (id = 2) in a separate data file, then commit a DataOverlay
    // on fragment 0 covering [id:0, extra:2].
    ds.add_columns(
        NewColumnTransform::SqlExpressions(vec![("extra".to_string(), "id + 100".to_string())]),
        None,
        None,
    )
    .await
    .expect("add extra");
    let extra_id = ds.schema().field("extra").expect("extra").id;
    let id_fid = ds.schema().field("id").expect("id").id;
    let label_fid = ds.schema().field("label").expect("label").id;
    assert!(extra_id > label_fid);

    let mut bitmap = RoaringBitmap::new();
    bitmap.insert(0);
    bitmap.insert(1);
    let cov = OverlayCoverage::Shared(Arc::new(bitmap.clone()));
    ds = commit_overlay_on_frag0(
        ds,
        "ov_shared_extra",
        &[id_fid, extra_id],
        cov,
        vec![
            Arc::new(Int32Array::from(vec![0, 1])),
            Arc::new(Int32Array::from(vec![900, 901])),
        ],
    )
    .await;

    // Also commit an overlay covering ONLY `label` so we verify drop prunes dead overlays.
    let dead_cov = OverlayCoverage::Shared(Arc::new(bitmap));
    ds = commit_overlay_on_frag0(
        ds,
        "ov_label_only",
        &[label_fid],
        dead_cov,
        vec![Arc::new(StringArray::from(vec!["z0", "z1"]))],
    )
    .await;

    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");
    assert!(ds.manifest().fragments.is_empty());

    // Drop both `label` (shared in base file f0) and `extra` (exclusive file f1 + shared overlay).
    ds.drop_columns(&["label", "extra"])
        .await
        .expect("drop label and extra");
    assert!(ds.manifest().fragments.is_empty());

    // Verify `extra_id` is gone from schema and base files, yet still present in retained overlay!
    let frags = ds.resolve_fragments().await.expect("resolve frags");
    let frag0 = frags.iter().find(|f| f.id == 0).expect("frag 0");
    assert!(
        !frag0.files.iter().any(|f| f.fields.contains(&extra_id)),
        "exclusive file for dropped extra should be pruned"
    );
    assert_eq!(
        frag0.overlays.len(),
        1,
        "label-only overlay should be pruned while [id, extra] overlay stays retained: {:?}",
        frag0.overlays
    );
    assert!(
        frag0.overlays[0].data_file.fields.contains(&extra_id),
        "retained overlay still references dropped extra_id={extra_id}"
    );
    assert!(
        frag0.files.iter().any(|f| f.fields.contains(&label_fid)),
        "shared base file still references dropped label_fid={label_fid}"
    );

    let max_ref = max_field_id_in_schema_and_fragments(ds.schema(), frags.as_slice());
    assert_eq!(max_ref, extra_id);

    // Now test AllNulls, SqlExpressions, and merge — none may reuse label_fid or extra_id.
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "a_null",
            DataType::Utf8,
            true,
        )]))),
        None,
        None,
    )
    .await
    .expect("add a_null");
    let a_null_id = ds.schema().field("a_null").unwrap().id;
    assert!(a_null_id > extra_id, "a_null_id={a_null_id} <= {extra_id}");

    ds.add_columns(
        NewColumnTransform::SqlExpressions(vec![("b_expr".to_string(), "id * 10".to_string())]),
        None,
        None,
    )
    .await
    .expect("add b_expr");
    let b_expr_id = ds.schema().field("b_expr").unwrap().id;
    assert!(
        b_expr_id > a_null_id,
        "b_expr_id={b_expr_id} <= {a_null_id}"
    );

    let rhs_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("c_merge", DataType::Int32, true),
    ]));
    let rhs = RecordBatch::try_new(
        rhs_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 3])),
            Arc::new(Int32Array::from(vec![70, 73])),
        ],
    )
    .unwrap();
    ds.merge(
        RecordBatchIterator::new(vec![Ok(rhs)], rhs_schema),
        "id",
        "id",
    )
    .await
    .expect("merge c_merge");
    let c_merge_id = ds.schema().field("c_merge").unwrap().id;
    assert!(
        c_merge_id > b_expr_id,
        "c_merge_id={c_merge_id} <= {b_expr_id}"
    );

    assert_no_duplicate_file_field_ids(ds.resolve_fragments().await.expect("resolve").as_slice());

    compact_meta(&mut ds).await;
    let reopened = open_cold_dataset(&uri).await;
    let a_vals = collect_id_utf8(&reopened, "a_null").await;
    assert_eq!(a_vals.get(&0), Some(&None));
    assert_eq!(a_vals.get(&3), Some(&None));
    let b_vals = collect_id_i32(&reopened, "b_expr").await;
    assert_eq!(b_vals.get(&0), Some(&Some(0)));
    assert_eq!(b_vals.get(&3), Some(&Some(30)));
    let c_vals = collect_id_i32(&reopened, "c_merge").await;
    assert_eq!(c_vals.get(&0), Some(&Some(70)));
    assert_eq!(c_vals.get(&1), Some(&None));
    assert_eq!(c_vals.get(&3), Some(&Some(73)));
}

#[rstest]
#[case::flat(false)]
#[case::external_lsm(true)]
#[tokio::test]
async fn merge_cannot_omit_a_live_fragment(#[case] lsm: bool) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/incomplete-merge");
    let ds = write_base_dataset(
        &uri,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        lsm,
    )
    .await;
    let version = ds.version_id();
    let fragments = ds.resolve_fragments().await.unwrap();
    assert_eq!(fragments.len(), 2);
    let tx = Transaction::new_from_version(
        version,
        Operation::Merge {
            fragments: vec![fragments[0].clone()],
            schema: ds.schema().clone(),
            preserves_nullability: true,
        },
    );
    let result = CommitBuilder::new(Arc::new(ds)).execute(tx).await;
    let err = result.expect_err("merge must preserve both fragments");
    assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    assert!(
        err.to_string()
            .contains("reduced fragment count from 2 to 1"),
        "{err}"
    );

    let reopened = open_cold_dataset(&uri).await;
    assert_eq!(reopened.version_id(), version);
    assert_eq!(reopened.resolve_fragments().await.unwrap(), fragments);
    assert_eq!(reopened.count_rows(None).await.unwrap(), 8);
}

#[tokio::test]
async fn raw_all_nulls_merge_reusing_dropped_field_id_fails_closed() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/raw-merge-reuse");
    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], true).await;
    let dropped_id = ds.schema().field("label").unwrap().id;
    ds.drop_columns(&["label"]).await.expect("drop label");
    let v_drop = ds.version_id();
    assert!(ds.manifest().max_allocated_field_id.is_none());

    // Craft a raw AllNulls Merge reusing `dropped_id` (no new files written).
    let mut bad_schema = ds.schema().clone();
    let mut new_field =
        lance_core::datatypes::Field::try_from(&ArrowField::new("new_label", DataType::Utf8, true))
            .unwrap();
    new_field.id = dropped_id;
    bad_schema.fields.push(new_field);

    let frags = ds
        .resolve_fragments()
        .await
        .expect("resolve")
        .as_ref()
        .clone();
    let tx = Transaction::new(
        v_drop,
        Operation::Merge {
            fragments: frags,
            schema: bad_schema,
            preserves_nullability: true,
        },
        None,
    );
    let err = CommitBuilder::new(Arc::new(ds.clone()))
        .execute(tx)
        .await
        .expect_err("raw AllNulls Merge reusing dropped field ID must fail closed");
    assert!(
        matches!(err, Error::InvalidInput { .. }),
        "expected InvalidInput, got {err:?}"
    );
    let reopened = open_cold_dataset(&uri).await;
    assert_eq!(reopened.version_id(), v_drop);
    assert!(reopened.schema().field("new_label").is_none());
}

#[tokio::test]
async fn exact_replacement_values_compaction_and_cold_reopen() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/exact-values");
    let mut ds = write_base_dataset(
        &uri,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        true,
    )
    .await;
    let dropped_id = ds.schema().field("label").unwrap().id;
    ds.drop_columns(&["label"]).await.expect("drop label");

    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "new_label",
            DataType::Utf8,
            true,
        )]))),
        None,
        None,
    )
    .await
    .expect("add AllNulls");
    ds.add_columns(
        NewColumnTransform::SqlExpressions(vec![(
            "score".to_string(),
            "CAST(id * 10 + 1 AS INT)".to_string(),
        )]),
        None,
        None,
    )
    .await
    .expect("add SqlExpressions");

    let rhs_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("joined", DataType::Int32, true),
    ]));
    let rhs = RecordBatch::try_new(
        rhs_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1, 4, 7])),
            Arc::new(Int32Array::from(vec![101, 104, 107])),
        ],
    )
    .unwrap();
    ds.merge(
        RecordBatchIterator::new(vec![Ok(rhs)], rhs_schema),
        "id",
        "id",
    )
    .await
    .expect("merge");

    assert!(ds.schema().field("new_label").unwrap().id > dropped_id);
    assert!(ds.schema().field("score").unwrap().id > dropped_id);
    assert!(ds.schema().field("joined").unwrap().id > dropped_id);

    let verify = |d: Dataset| async move {
        let frags = d.resolve_fragments().await.expect("resolve");
        assert_no_duplicate_file_field_ids(frags.as_slice());
        let expected_nulls: BTreeMap<i32, Option<String>> = (0..8).map(|i| (i, None)).collect();
        let expected_scores: BTreeMap<i32, Option<i32>> =
            (0..8).map(|i| (i, Some(i * 10 + 1))).collect();
        let expected_joined: BTreeMap<i32, Option<i32>> = (0..8)
            .map(|i| (i, matches!(i, 1 | 4 | 7).then_some(100 + i)))
            .collect();
        assert_eq!(collect_id_utf8(&d, "new_label").await, expected_nulls);
        assert_eq!(collect_id_i32(&d, "score").await, expected_scores);
        assert_eq!(collect_id_i32(&d, "joined").await, expected_joined);
    };

    verify(ds.clone()).await;
    verify(open_cold_dataset(&uri).await).await;
    compact_meta(&mut ds).await;
    verify(open_cold_dataset(&uri).await).await;
}

#[tokio::test]
async fn concurrent_retry_against_newer_parent() {
    let tmp = TempStrDir::default();

    // (a) Unactivated external LSM: winner commits file-backed col_b; stale AllNulls & file-backed
    // writes conflict and preserve winner; fresh retries allocate distinct IDs above winner.
    let uri = format!("{tmp}/retry-unactivated");
    let mut base = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], true).await;
    base.drop_columns(&["label"]).await.expect("drop label");
    let v_base = base.version_id();

    let mut winner = open_cold_dataset(&uri).await;
    winner
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![("col_b".to_string(), "id + 20".to_string())]),
            None,
            None,
        )
        .await
        .expect("winner add col_b");
    let v_winner = winner.version_id();
    let col_b_id = winner.schema().field("col_b").unwrap().id;

    // Stale AllNulls prepared against v_base.
    let mut stale_schema = base.schema().clone();
    let mut f_null = lance_core::datatypes::Field::try_from(&ArrowField::new(
        "col_a_null",
        DataType::Utf8,
        true,
    ))
    .unwrap();
    f_null.id = col_b_id; // simulates ID chosen against v_base
    stale_schema.fields.push(f_null);
    let stale_frags = base
        .resolve_fragments()
        .await
        .expect("resolve base")
        .as_ref()
        .clone();
    let stale_tx = Transaction::new(
        v_base,
        Operation::Merge {
            fragments: stale_frags,
            schema: stale_schema,
            preserves_nullability: true,
        },
        None,
    );
    let stale_err = CommitBuilder::new(Arc::new(base.clone()))
        .execute(stale_tx)
        .await
        .expect_err("stale AllNulls Merge must fail against newer parent");
    assert!(
        matches!(
            stale_err,
            Error::RetryableCommitConflict { .. } | Error::CommitConflict { .. }
        ),
        "unexpected error: {stale_err:?}"
    );
    let check = open_cold_dataset(&uri).await;
    assert_eq!(check.version_id(), v_winner);
    assert_eq!(check.schema().field("col_b").unwrap().id, col_b_id);

    // Retry AllNulls & file-backed add_columns against newer parent.
    let mut retry_ds = open_cold_dataset(&uri).await;
    retry_ds
        .add_columns(
            NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "col_a_null",
                DataType::Utf8,
                true,
            )]))),
            None,
            None,
        )
        .await
        .expect("retry AllNulls");
    let null_id = retry_ds.schema().field("col_a_null").unwrap().id;
    assert!(null_id > col_b_id);

    retry_ds
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![(
                "col_a_expr".to_string(),
                "id + 50".to_string(),
            )]),
            None,
            None,
        )
        .await
        .expect("retry file-backed");
    let expr_id = retry_ds.schema().field("col_a_expr").unwrap().id;
    assert!(expr_id > null_id);

    assert_no_duplicate_file_field_ids(
        retry_ds
            .resolve_fragments()
            .await
            .expect("resolve")
            .as_slice(),
    );
    assert_eq!(
        collect_id_i32(&retry_ds, "col_b").await,
        (0..4).map(|i| (i, Some(i + 20))).collect()
    );
    assert_eq!(
        collect_id_i32(&retry_ds, "col_a_expr").await,
        (0..4).map(|i| (i, Some(i + 50))).collect()
    );
    assert_eq!(
        collect_id_utf8(&retry_ds, "col_a_null").await,
        (0..4).map(|i| (i, None)).collect()
    );

    // (b) Activated external LSM (non-reusable field IDs enabled before upgrade):
    // verifies hydrated `logical_manifest` protects retained files on Merge retry/commit.
    let uri_act = format!("{tmp}/retry-activated");
    let mut act = write_base_dataset(&uri_act, vec![make_id_label_batch(0, 4)], false).await;
    act.migrate_to_non_reusable_field_ids()
        .await
        .expect("activate non-reusable field ids");
    act.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade activated table to external LSM");
    assert!(act.manifest().uses_non_reusable_field_ids());
    assert!(act.manifest().fragments.is_empty());

    let dropped_id = act.schema().field("label").unwrap().id;
    act.drop_columns(&["label"]).await.expect("drop label");
    let v_after_drop = act.version_id();

    let mut act_winner = open_cold_dataset(&uri_act).await;
    act_winner
        .add_columns(
            NewColumnTransform::SqlExpressions(vec![("col_b".to_string(), "id + 2".to_string())]),
            None,
            None,
        )
        .await
        .expect("activated winner");
    let b_id = act_winner.schema().field("col_b").unwrap().id;
    assert!(b_id > dropped_id);

    // Stale commit on activated LSM reusing `dropped_id` (simulating stale read before drop)
    // must be rejected or canonicalized safely without corrupting `col_b` or reusing `dropped_id`.
    let mut bad_schema = act.schema().clone();
    let mut f_new =
        lance_core::datatypes::Field::try_from(&ArrowField::new("col_stale", DataType::Utf8, true))
            .unwrap();
    f_new.id = dropped_id;
    bad_schema.fields.push(f_new);
    let act_frags = act
        .resolve_fragments()
        .await
        .expect("resolve act")
        .as_ref()
        .clone();
    let tx_stale = Transaction::new(
        v_after_drop,
        Operation::Merge {
            fragments: act_frags,
            schema: bad_schema,
            preserves_nullability: true,
        },
        None,
    );
    let res = CommitBuilder::new(Arc::new(act.clone()))
        .execute(tx_stale)
        .await;
    assert!(
        res.is_err(),
        "stale Merge on activated LSM should fail conflict check, got Ok"
    );

    // Fresh AllNulls commit with provisional colliding ID on current parent must canonicalize
    // strictly above `b_id` instead of reusing `dropped_id` or `b_id`.
    let latest = open_cold_dataset(&uri_act).await;
    let mut latest_schema = latest.schema().clone();
    let mut f_canon =
        lance_core::datatypes::Field::try_from(&ArrowField::new("col_canon", DataType::Utf8, true))
            .unwrap();
    f_canon.id = dropped_id; // collides with retained base file field
    latest_schema.fields.push(f_canon);
    let latest_frags = latest
        .resolve_fragments()
        .await
        .expect("resolve latest")
        .as_ref()
        .clone();
    let tx_canon = Transaction::new(
        latest.version_id(),
        Operation::Merge {
            fragments: latest_frags,
            schema: latest_schema,
            preserves_nullability: true,
        },
        None,
    );
    let committed = CommitBuilder::new(Arc::new(latest))
        .execute(tx_canon)
        .await
        .expect("canonicalized Merge on activated LSM succeeds");
    let canon_id = committed.schema().field("col_canon").unwrap().id;
    assert!(
        canon_id > b_id,
        "canonicalized id={canon_id} must exceed winner b_id={b_id}"
    );
    assert_eq!(
        collect_id_utf8(&committed, "col_canon").await,
        (0..4).map(|i| (i, None)).collect()
    );
}

#[tokio::test]
async fn flat_restore_eligibility_preserved() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/flat-restore");
    let mut ds = write_base_dataset(
        &uri,
        vec![make_id_label_batch(0, 4), make_id_label_batch(4, 4)],
        false,
    )
    .await;
    let v1 = ds.version_id();
    ds.drop_columns(&["label"]).await.expect("drop label");
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");
    ds.add_columns(
        NewColumnTransform::AllNulls(Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "new_label",
            DataType::Utf8,
            true,
        )]))),
        None,
        None,
    )
    .await
    .expect("add AllNulls");

    let rhs_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("m", DataType::Int32, true),
    ]));
    let rhs = RecordBatch::try_new(
        rhs_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![0, 5])),
            Arc::new(Int32Array::from(vec![10, 15])),
        ],
    )
    .unwrap();
    ds.merge(
        RecordBatchIterator::new(vec![Ok(rhs)], rhs_schema),
        "id",
        "id",
    )
    .await
    .expect("merge");

    assert!(ds.manifest().max_allocated_field_id.is_none());
    assert_eq!(
        ds.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS,
        0
    );

    let mut old = ds.checkout_version(v1).await.expect("checkout v1");
    old.restore().await.expect("restore v1");
    assert!(old.is_manifest_lsm());
    assert!(old.manifest().max_allocated_field_id.is_none());
    let expected_labels: BTreeMap<i32, Option<String>> =
        (0..8).map(|i| (i, Some(label_for_id(i)))).collect();
    assert_eq!(collect_id_utf8(&old, "label").await, expected_labels);
}

#[tokio::test]
async fn measure_metadata_reads_external_lsm() {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/meta-reads-external-lsm");
    let batches: Vec<RecordBatch> = (0..64).map(|i| make_id_label_batch(i * 4, 4)).collect();
    let mut ds = write_base_dataset(&uri, batches, false).await;
    ds.create_index(
        &["id"],
        IndexType::BTree,
        Some("id_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create id index");
    ds.create_index(
        &["label"],
        IndexType::BTree,
        Some("label_btree".to_string()),
        &ScalarIndexParams::default(),
        true,
    )
    .await
    .expect("create label index");
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");
    assert!(ds.manifest().fragments.is_empty());

    // 1. drop_columns (indexed column, shared file)
    {
        let (mut d, io) = open_cold_tracked_dataset(&uri).await;
        d.drop_columns(&["label"]).await.expect("drop label");
        let _s = drain_meta_io(&io);
    }

    // 2. add_columns(AllNulls)
    {
        let (mut d, io) = open_cold_tracked_dataset(&uri).await;
        let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
            "all_null_col",
            DataType::Utf8,
            true,
        )]));
        d.add_columns(NewColumnTransform::AllNulls(schema), None, None)
            .await
            .expect("add AllNulls");
        let _s = drain_meta_io(&io);
    }

    // 3. add_columns(SqlExpressions)
    {
        let (mut d, io) = open_cold_tracked_dataset(&uri).await;
        d.add_columns(
            NewColumnTransform::SqlExpressions(vec![(
                "expr_col".to_string(),
                "id + 7".to_string(),
            )]),
            None,
            None,
        )
        .await
        .expect("add SqlExpressions");
        let _s = drain_meta_io(&io);
    }

    // 4. merge (left join)
    {
        let (mut d, io) = open_cold_tracked_dataset(&uri).await;
        let rhs_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("merged_col", DataType::Int32, true),
        ]));
        let rhs_ids: Vec<i32> = (0..256).step_by(2).collect();
        let rhs_vals: Vec<i32> = rhs_ids.iter().map(|i| i * 3).collect();
        let rhs = RecordBatch::try_new(
            rhs_schema.clone(),
            vec![
                Arc::new(Int32Array::from(rhs_ids)),
                Arc::new(Int32Array::from(rhs_vals)),
            ],
        )
        .unwrap();
        d.merge(
            RecordBatchIterator::new(vec![Ok(rhs)], rhs_schema),
            "id",
            "id",
        )
        .await
        .expect("merge");
        let _s = drain_meta_io(&io);
    }
}

#[rstest]
#[case::base_file_add_columns(false, "add_columns")]
#[case::base_file_merge_columns(false, "merge_columns")]
#[case::overlay_add_columns(true, "add_columns")]
#[case::overlay_merge_columns(true, "merge_columns")]
#[tokio::test]
async fn fragment_level_allocation_avoids_other_fragment_dropped_field_id(
    #[case] use_overlay: bool,
    #[case] op: &str,
) {
    let tmp = TempStrDir::default();
    let uri = format!("{tmp}/heterogeneous-frag-alloc-{use_overlay}-{op}");
    // Build a 2-fragment Flat dataset where `dropped_other` survives ONLY on fragment 1
    // (either inside fragment 1's shared base data file or inside fragment 1's retained
    // DataOverlay), then drop it and upgrade to unactivated external Manifest LSM.
    let mut ds = write_base_dataset(&uri, vec![make_id_label_batch(0, 4)], false).await;
    let id_fid = ds.schema().field("id").expect("id").id;
    let label_fid = ds.schema().field("label").expect("label").id;

    let extra_id = if use_overlay {
        let frag1_batch = make_id_label_batch(4, 4);
        let frag1_schema = frag1_batch.schema();
        ds.append(
            RecordBatchIterator::new(vec![Ok(frag1_batch)], frag1_schema),
            None,
        )
        .await
        .expect("append frag1 base");
        ds.add_columns(
            NewColumnTransform::SqlExpressions(vec![(
                "dropped_other".to_string(),
                "id + 100".to_string(),
            )]),
            None,
            None,
        )
        .await
        .expect("add dropped_other");
        let extra_id = ds
            .schema()
            .field("dropped_other")
            .expect("dropped_other")
            .id;
        assert!(extra_id > label_fid);

        let mut bitmap = RoaringBitmap::new();
        bitmap.insert(0);
        bitmap.insert(1);
        ds = commit_overlay_on_fragment(
            ds,
            1,
            "ov_frag1_dropped",
            &[id_fid, extra_id],
            OverlayCoverage::Shared(Arc::new(bitmap)),
            vec![
                Arc::new(Int32Array::from(vec![4, 5])),
                Arc::new(Int32Array::from(vec![904, 905])),
            ],
        )
        .await;
        extra_id
    } else {
        ds.add_columns(
            NewColumnTransform::SqlExpressions(vec![(
                "dropped_other".to_string(),
                "id + 100".to_string(),
            )]),
            None,
            None,
        )
        .await
        .expect("add dropped_other");
        let extra_id = ds
            .schema()
            .field("dropped_other")
            .expect("dropped_other")
            .id;
        assert!(extra_id > label_fid);

        let dropped_nullable = ds
            .schema()
            .field("dropped_other")
            .expect("dropped_other")
            .nullable;
        let frag1_schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new("label", DataType::Utf8, false),
            ArrowField::new("dropped_other", DataType::Int32, dropped_nullable),
        ]));
        let frag1_batch = RecordBatch::try_new(
            frag1_schema.clone(),
            vec![
                Arc::new(Int32Array::from((4..8).collect::<Vec<i32>>())),
                Arc::new(StringArray::from(
                    (4..8).map(|i| format!("row_{i}")).collect::<Vec<_>>(),
                )),
                Arc::new(Int32Array::from((104..108).collect::<Vec<i32>>())),
            ],
        )
        .expect("build frag1 batch");
        ds.append(
            RecordBatchIterator::new(vec![Ok(frag1_batch)], frag1_schema),
            None,
        )
        .await
        .expect("append frag1 with shared dropped_other");
        extra_id
    };

    ds.drop_columns(&["dropped_other"])
        .await
        .expect("drop dropped_other");
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .expect("upgrade to external LSM");

    let ds = open_cold_dataset(&uri).await;
    assert!(ds.manifest().fragments.is_empty());
    assert!(!ds.manifest().uses_non_reusable_field_ids());
    assert!(ds.schema().field("dropped_other").is_none());
    assert!(
        ds.schema().max_field_id().unwrap_or(-1) < extra_id,
        "schema max field id must be below dropped_other id {extra_id}"
    );

    let file_frags = ds
        .resolve_file_fragments()
        .await
        .expect("resolve file fragments");
    assert_eq!(file_frags.len(), 2);
    let frag0 = file_frags
        .iter()
        .find(|f| f.id() == 0)
        .expect("frag0")
        .clone();
    let frag1 = file_frags
        .iter()
        .find(|f| f.id() == 1)
        .expect("frag1")
        .clone();
    let frag0_max = frag0
        .metadata()
        .referenced_lance_files()
        .flat_map(|f| f.fields.iter().copied())
        .max()
        .unwrap_or(-1);
    let frag1_fields: BTreeSet<i32> = frag1
        .metadata()
        .referenced_lance_files()
        .flat_map(|f| f.fields.iter().copied())
        .collect();
    assert!(
        frag0_max < extra_id,
        "precondition: frag0 max {frag0_max} must be < dropped_other id {extra_id}"
    );
    assert!(
        frag1_fields.contains(&extra_id),
        "precondition: frag1 must retain dropped_other id {extra_id}, got {frag1_fields:?}"
    );

    let (updated_frag0, new_schema, new_col_name, expected_vals) = match op {
        "add_columns" => {
            let staged = frag0
                .add_columns_with_cleanup(
                    NewColumnTransform::SqlExpressions(vec![(
                        "frag_added".to_string(),
                        "CASE WHEN id % 2 = 0 THEN CAST(id + 10 AS INT) ELSE NULL END".to_string(),
                    )]),
                    None,
                    None,
                )
                .await
                .expect("frag0 add_columns_with_cleanup");
            let mut expected = BTreeMap::new();
            for id in 0..8 {
                let val = if id < 4 && id % 2 == 0 {
                    Some(id + 10)
                } else {
                    None
                };
                expected.insert(id, val);
            }
            (staged.fragment, staged.schema, "frag_added", expected)
        }
        "merge_columns" => {
            let mut frag0 = frag0;
            let rhs_schema = Arc::new(ArrowSchema::new(vec![
                ArrowField::new("id", DataType::Int32, false),
                ArrowField::new("frag_merged", DataType::Int32, true),
            ]));
            let rhs_batch = RecordBatch::try_new(
                rhs_schema.clone(),
                vec![
                    Arc::new(Int32Array::from(vec![0, 2])),
                    Arc::new(Int32Array::from(vec![Some(500), Some(502)])),
                ],
            )
            .expect("build rhs batch");
            let (new_frag0, new_schema) = frag0
                .merge_columns(
                    RecordBatchIterator::new(vec![Ok(rhs_batch)], rhs_schema),
                    "id",
                    "id",
                )
                .await
                .expect("frag0 merge_columns");
            let mut expected = BTreeMap::new();
            for id in 0..8 {
                let val = match id {
                    0 => Some(500),
                    2 => Some(502),
                    _ => None,
                };
                expected.insert(id, val);
            }
            (new_frag0, new_schema, "frag_merged", expected)
        }
        other => panic!("unexpected op: {other}"),
    };

    let allocated_id = new_schema.field(new_col_name).expect("new col").id;
    assert!(
        allocated_id > extra_id,
        "staged field {new_col_name} must allocate id > {extra_id}, got {allocated_id}"
    );
    let staged_fields: BTreeSet<i32> = updated_frag0
        .files
        .iter()
        .flat_map(|f| f.fields.iter().copied())
        .collect();
    assert!(staged_fields.contains(&allocated_id));
    assert!(!staged_fields.contains(&extra_id));

    let tx = Transaction::new(
        ds.version_id(),
        Operation::Merge {
            fragments: vec![updated_frag0, frag1.metadata().clone()],
            schema: new_schema,
            preserves_nullability: true,
        },
        None,
    );
    CommitBuilder::new(Arc::new(ds))
        .execute(tx)
        .await
        .expect("commit fragment-level merge");

    let reopened = open_cold_dataset(&uri).await;
    assert_eq!(
        reopened.schema().field(new_col_name).expect("new col").id,
        allocated_id
    );
    assert_eq!(collect_id_i32(&reopened, new_col_name).await, expected_vals);
    let reopened_frags = reopened
        .resolve_fragments()
        .await
        .expect("resolve reopened");
    assert_no_duplicate_file_field_ids(reopened_frags.as_slice());
}
