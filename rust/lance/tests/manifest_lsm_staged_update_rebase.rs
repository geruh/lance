// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Regression and parity tests for `staged_update` rebase on Flat, inline
//! Manifest LSM, and external Manifest LSM tables:
//!
//! 1. Inherited row-version stamp verification against the exact historical
//!    parent snapshot (`staged_update.rs:231-246`, batched via
//!    `Table::set_manifest` + `resolve_fragments_by_ids`).
//! 2. Unhydrated `history.read` fragment lookup for `inserted_rows_filter`
//!    key-revival conflict detection (`staged_update.rs:160`).
//! 3. Missing/corrupt parent metadata error handling.
//! 4. Cold multi-pack `IOTracker` locality (zero full-inventory hydration).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{ArrayRef, Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::fragment::write::FragmentCreateBuilder;
use lance::dataset::transaction::{DataOverlayGroup, Operation, Transaction, UpdateMode};
use lance::dataset::{CommitBuilder, WriteMode, WriteParams};
use lance::io::StorageParams;
use lance::session::Session;
use lance_core::Error;
use lance_core::utils::address::RowAddress;
use lance_core::utils::deletion::DeletionVector;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::writer::FileWriterOptions;
use lance_io::storage::Storage;
use lance_io::utils::CachedFileSize;
use lance_io::utils::tracking_store::{IOTracker, IoRequestRecord};
use lance_select::RowAddrTreeMap;
use lance_table::format::key_existence::{KeyExistenceFilter, KeyExistenceFilterBuilder, KeyValue};
use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
use lance_table::format::{DataFile, Fragment, pb};
use lance_table::io::deletion::{read_deletion_file, write_deletion_file};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::rowids::version::{RowDatasetVersionMeta, RowDatasetVersionSequence};
use roaring::RoaringBitmap;
use rstest::rstest;

fn lsm_config_inline() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 32 * 1024,
        inline_l0_bytes: 32 * 1024,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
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

fn lsm_config_multipack() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }
}

fn lsm_config_for_mode(mode: &str) -> Option<LsmConfig> {
    match mode {
        "flat" => None,
        "inline" => Some(lsm_config_inline()),
        "external" => Some(lsm_config_external()),
        "multipack" => Some(lsm_config_multipack()),
        other => panic!("unexpected mode: {other}"),
    }
}

fn table_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Int32, false),
        ArrowField::new("note", DataType::Utf8, false),
    ]))
}

fn make_batch(rows: &[(i32, i32, &str)]) -> RecordBatch {
    let ids: Vec<i32> = rows.iter().map(|(id, _, _)| *id).collect();
    let vals: Vec<i32> = rows.iter().map(|(_, v, _)| *v).collect();
    let notes: Vec<&str> = rows.iter().map(|(_, _, n)| *n).collect();
    RecordBatch::try_new(
        table_schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int32Array::from(vals)),
            Arc::new(StringArray::from(notes)),
        ],
    )
    .expect("valid batch")
}

async fn write_flat_dataset(
    uri: &str,
    batches: Vec<RecordBatch>,
    max_rows_per_file: usize,
) -> (Dataset, u64) {
    let schema = batches[0].schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file,
            ..Default::default()
        }),
    )
    .await
    .expect("create flat dataset");
    let version = ds.version_id();
    (ds, version)
}

async fn maybe_upgrade_to_lsm(uri: &str, mode: &str) -> Dataset {
    let mut ds = open_cold(uri).await;
    if let Some(cfg) = lsm_config_for_mode(mode) {
        ds.upgrade_manifest_to_lsm(Some(cfg))
            .await
            .expect("upgrade manifest to LSM");
        assert!(ds.is_manifest_lsm());
    }
    ds
}

async fn write_base_dataset(
    uri: &str,
    batches: Vec<RecordBatch>,
    max_rows_per_file: usize,
    mode: &str,
) -> (Dataset, u64) {
    let (mut ds, _) = write_flat_dataset(uri, batches, max_rows_per_file).await;
    if let Some(cfg) = lsm_config_for_mode(mode) {
        ds.upgrade_manifest_to_lsm(Some(cfg))
            .await
            .expect("upgrade manifest to LSM");
        assert!(ds.is_manifest_lsm());
    }
    let version = ds.version_id();
    (ds, version)
}

fn cold_session() -> Arc<Session> {
    Arc::new(Session::new(0, 0, Default::default()))
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(cold_session())
        .with_index_cache_size_bytes(0)
        .with_metadata_cache_size_bytes(0)
        .load()
        .await
        .expect("open cold dataset")
}

async fn open_cold_tracked(uri: &str) -> (Dataset, Arc<IOTracker>) {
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
    io.incremental_stats();
    (ds, io)
}

fn is_read_method(method: &str) -> bool {
    matches!(
        method,
        "get" | "get_opts" | "get_range" | "get_ranges" | "head" | "open_file" | "read"
    )
}

async fn frag_l2_pack_paths(dataset: &Dataset) -> Vec<String> {
    let loaded = dataset
        .lsm_reader()
        .load_superblock(dataset.manifest())
        .await
        .expect("load superblock");
    loaded
        .superblock
        .fragment_root
        .as_ref()
        .expect("frag_root")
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

#[allow(dead_code)]
#[derive(Debug)]
struct MetaIoSummary {
    meta_gets: usize,
    frag_sst_gets: usize,
    touched_l2_packs: BTreeSet<String>,
    read_bytes: u64,
    sample_paths: Vec<String>,
}

fn summarize_meta_io(
    requests: &[IoRequestRecord],
    read_bytes: u64,
    pack_paths: &[String],
) -> MetaIoSummary {
    let mut meta_gets = 0usize;
    let mut frag_sst_gets = 0usize;
    let mut touched_l2_packs = BTreeSet::new();
    let mut distinct_meta = BTreeSet::new();
    for r in requests {
        if !is_read_method(r.method) {
            continue;
        }
        let path = r.path.as_ref();
        if path.contains("_meta/") || path.contains("_versions/") {
            meta_gets += 1;
            distinct_meta.insert(path.to_string());
            if path.contains("_meta/sst/fb-") || path.contains("_meta/sst/fd-") {
                frag_sst_gets += 1;
            }
        }
        if let Some(pack) = pack_paths.iter().find(|pack| path.ends_with(pack.as_str())) {
            touched_l2_packs.insert(pack.clone());
        }
    }
    MetaIoSummary {
        meta_gets,
        frag_sst_gets,
        touched_l2_packs,
        read_bytes,
        sample_paths: distinct_meta.into_iter().take(12).collect(),
    }
}

async fn make_deletion_only_post_image(
    ds: &Dataset,
    base_fragment: &Fragment,
    delete_offsets: &[u32],
    version: u64,
) -> Fragment {
    let store = ds.storage(None).await.expect("object store");
    let base_path = lance_io::storage::Path::from_filesystem_path(ds.uri()).expect("base path");
    let mut dv = if let Some(existing) = &base_fragment.deletion_file {
        read_deletion_file(base_fragment.id, existing, &base_path, store.as_ref())
            .await
            .expect("read existing deletion file")
    } else {
        DeletionVector::default()
    };
    dv.extend(delete_offsets.iter().copied());
    let deletion_file = write_deletion_file(
        &base_path,
        base_fragment.id,
        version,
        &dv,
        store.as_ref(),
        0,
    )
    .await
    .expect("write deletion file");
    let mut updated = base_fragment.clone();
    updated.deletion_file = deletion_file;
    updated
}

async fn write_new_fragment(ds: &Dataset, batch: RecordBatch) -> Fragment {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new([Ok(batch)], schema);
    let params = WriteParams {
        mode: WriteMode::Append,
        enable_stable_row_ids: true,
        ..Default::default()
    };
    let mut frags = FragmentCreateBuilder::new(ds.uri())
        .write_params(&params)
        .write_fragments(reader)
        .await
        .expect("write replacement fragment");
    assert_eq!(frags.len(), 1);
    frags.pop().expect("one fragment")
}

/// Write a `DataOverlay` updating `note` (field_id = 2) on specific physical
/// row offsets inside `fragments`. This keeps `same_row_layout` true while
/// bumping `last_updated_at_version_meta`, matching the exact production flow
/// that triggers `require_inherited_stamp`.
async fn commit_note_overlays(
    uri: &str,
    name_prefix: &str,
    targets: &[(u64, u32, &str)],
) -> Dataset {
    let ds = Arc::new(open_cold(uri).await);
    let read_version = ds.version_id();
    let note_field_id = ds.schema().field("note").expect("note field").id;
    let overlay_schema = ds.schema().project_by_ids(&[note_field_id], true);
    let (object_store, base) = Storage::from_uri(uri).await.expect("open store");
    let file_version = ds.manifest().data_storage_format.lance_file_format();

    let mut groups = Vec::with_capacity(targets.len());
    for (idx, (frag_id, row_offset, new_note)) in targets.iter().enumerate() {
        let filename = format!("{name_prefix}_{idx}.lance");
        let path = base.clone().join("data").join(filename.as_str());
        let obj_writer = object_store.create(&path).await.expect("create overlay");
        let mut writer = lance_file::versions::create_writer(
            file_version,
            obj_writer,
            overlay_schema.clone(),
            FileWriterOptions::default(),
        )
        .expect("create overlay writer");
        let col: ArrayRef = Arc::new(StringArray::from(vec![*new_note]));
        writer
            .write_column(0, col)
            .await
            .expect("write overlay col");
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
            coverage: OverlayCoverage::dense(RoaringBitmap::from_iter([*row_offset])),
            committed_version: 0,
        };
        groups.push(DataOverlayGroup {
            fragment_id: *frag_id,
            overlays: vec![overlay],
        });
    }

    let tx = Transaction::new_from_version(read_version, Operation::DataOverlay { groups });
    CommitBuilder::new(ds)
        .with_max_retries(0)
        .execute(tx)
        .await
        .expect("commit DataOverlay")
}

async fn stage_row_rewrite_tx(
    ds: &Dataset,
    frag_id: u64,
    row_offset: u32,
    replacement: (i32, i32, &str),
) -> (Transaction, RowAddrTreeMap) {
    let base_frag = ds
        .table_view()
        .resolve_fragment(frag_id)
        .await
        .expect("resolve fragment")
        .expect("fragment present");
    let updated_frag =
        make_deletion_only_post_image(ds, &base_frag, &[row_offset], ds.version_id()).await;
    let new_frag = write_new_fragment(ds, make_batch(&[replacement])).await;
    let op = Operation::Update {
        removed_fragment_ids: vec![],
        updated_fragments: vec![updated_frag],
        new_fragments: vec![new_frag],
        fields_modified: vec![],
        mem_wal_dir_id: None,
        compacted_sstables: vec![],
        fields_for_preserving_frag_bitmap: vec![],
        update_mode: Some(UpdateMode::RewriteRows),
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    let tx = Transaction::new_from_version(ds.version_id(), op);
    let affected = RowAddrTreeMap::from_iter([u64::from(RowAddress::new_from_parts(
        frag_id as u32,
        row_offset,
    ))]);
    (tx, affected)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RowView {
    id: i32,
    val: i32,
    note: String,
    rowid: u64,
    created: u64,
    updated: u64,
}

async fn scan_all_rows_sorted(uri: &str) -> BTreeMap<i32, RowView> {
    let ds = open_cold(uri).await;
    let batches: Vec<RecordBatch> = ds
        .scan()
        .project(&[
            "id",
            "val",
            "note",
            "_rowid",
            "_row_created_at_version",
            "_row_last_updated_at_version",
        ])
        .expect("project lineage columns")
        .try_into_stream()
        .await
        .expect("scan stream")
        .try_collect()
        .await
        .expect("collect scan");
    let mut map = BTreeMap::new();
    for batch in batches {
        let ids = batch["id"].as_primitive::<Int32Type>();
        let vals = batch["val"].as_primitive::<Int32Type>();
        let notes = batch["note"].as_string::<i32>();
        let rowids = batch["_rowid"].as_primitive::<UInt64Type>();
        let created = batch["_row_created_at_version"].as_primitive::<UInt64Type>();
        let updated = batch["_row_last_updated_at_version"].as_primitive::<UInt64Type>();
        for i in 0..batch.num_rows() {
            let id = ids.value(i);
            let prev = map.insert(
                id,
                RowView {
                    id,
                    val: vals.value(i),
                    note: notes.value(i).to_string(),
                    rowid: rowids.value(i),
                    created: created.value(i),
                    updated: updated.value(i),
                },
            );
            assert!(prev.is_none(), "duplicate id {id}");
        }
    }
    map
}

fn build_key_filter_for_id(id: i32) -> KeyExistenceFilter {
    let mut builder = KeyExistenceFilterBuilder::new(vec![0]);
    builder
        .insert(KeyValue::Int64(i64::from(id)))
        .expect("insert key");
    builder.build()
}

/// Helper setting up the exact inherited-stamp scenario across Flat, inline LSM,
/// and external LSM:
/// - v1: Flat base table (stable row IDs)
/// - Writer A opens at v1 and stages `RewriteRows` on (frag=0, off=0)
/// - v2: `DataOverlay` on (frag=0, off=3) bumps `last_updated_at_version_meta`
///   while preserving `same_row_layout`
/// - v3 (inline/external/multipack only): `upgrade_manifest_to_lsm` turns the
///   parent snapshot of Writer B into an LSM manifest!
/// - Writer B opens cold at latest (`v_parent`) and commits `RewriteRows` on
///   (frag=0, off=1), inheriting `v_parent`'s `last_updated_at_version_meta`.
async fn setup_inherited_stamp_scenario(
    uri: &str,
    mode: &str,
    rows: Vec<(i32, i32, &str)>,
    b_row_offset: u32,
    b_replacement: (i32, i32, &str),
) -> (
    Transaction,
    RowAddrTreeMap,
    u64,
    u64,
    u64,
    BTreeMap<i32, RowView>,
) {
    let (_ds, v_base) = write_flat_dataset(uri, vec![make_batch(&rows)], 4).await;
    let initial_rows = scan_all_rows_sorted(uri).await;

    let writer_a = Arc::new(open_cold(uri).await);
    let (tx_a, affected_a) = stage_row_rewrite_tx(&writer_a, 0, 0, (0, 100, "from_a")).await;

    let v_overlay = commit_note_overlays(uri, "ov_a", &[(0, 3, "overlay_c")])
        .await
        .version_id();
    assert_eq!(v_overlay, v_base + 1);

    let ds_parent = maybe_upgrade_to_lsm(uri, mode).await;
    let v_parent = ds_parent.version_id();

    let writer_b = Arc::new(open_cold(uri).await);
    let (tx_b, affected_b) = stage_row_rewrite_tx(&writer_b, 0, b_row_offset, b_replacement).await;
    let v_b = CommitBuilder::new(writer_b)
        .with_affected_rows(affected_b)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_b)
        .await
        .expect("writer B commits")
        .version_id();
    assert_eq!(v_b, v_parent + 1);

    (tx_a, affected_a, v_overlay, v_parent, v_b, initial_rows)
}

#[rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn disjoint_inherited_stamp_rebases_and_preserves_lineage(#[case] mode: &str) {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
        (4, 50, "init4"),
        (5, 60, "init5"),
        (6, 70, "init6"),
        (7, 80, "init7"),
    ];
    let (tx_a, affected_a, v_overlay, _v_parent, v_b, initial_rows) =
        setup_inherited_stamp_scenario(uri, mode, rows, 1, (1, 200, "from_b")).await;

    // Writer A rebases over DataOverlay (+ LSM upgrade) + Writer B's inherited stamp.
    // On external LSM (and unhydrated inline LSM), staged_update.rs:241 previously
    // called parent.find_present_fragment(0) -> None -> spurious RetryableCommitConflict!
    let latest_a = Arc::new(open_cold(uri).await);
    let ds_after_a = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect("writer A rebases cleanly over inherited stamp");
    let v_a = ds_after_a.version_id();
    assert_eq!(v_a, v_b + 1);

    let after = scan_all_rows_sorted(uri).await;
    assert_eq!(after.len(), 8);
    assert_eq!(after[&0].val, 100);
    assert_eq!(after[&0].note, "from_a");
    assert_eq!(after[&0].created, v_a);
    assert_eq!(after[&0].updated, v_a);

    assert_eq!(after[&1].val, 200);
    assert_eq!(after[&1].note, "from_b");
    assert_eq!(after[&1].created, v_b);
    assert_eq!(after[&1].updated, v_b);

    assert_eq!(after[&2], initial_rows[&2]);
    assert_eq!(after[&3].rowid, initial_rows[&3].rowid);
    assert_eq!(after[&3].val, 40);
    assert_eq!(after[&3].note, "overlay_c");
    assert_eq!(after[&3].created, 1);
    assert_eq!(after[&3].updated, v_overlay);
    for id in 4..8 {
        assert_eq!(after[&id], initial_rows[&id]);
    }
}

#[rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn overlapping_row_update_with_inherited_stamp_conflicts(#[case] mode: &str) {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
    ];
    let (tx_a, affected_a, _v_overlay, _v_parent, _v_b, _initial_rows) =
        setup_inherited_stamp_scenario(uri, mode, rows, 0, (0, 999, "from_b")).await;

    let latest_a = Arc::new(open_cold(uri).await);
    let err = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect_err("overlapping update must conflict");
    assert!(
        matches!(err, Error::RetryableCommitConflict { .. }),
        "expected RetryableCommitConflict, got {err:?}"
    );

    let after = scan_all_rows_sorted(uri).await;
    assert_eq!(after[&0].val, 999);
    assert_eq!(after[&0].note, "from_b");
}

#[rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn concurrent_append_and_inherited_stamp_rebase(#[case] mode: &str) {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
    ];
    let (tx_a, affected_a, v_overlay, _v_parent, v_b, _initial_rows) =
        setup_inherited_stamp_scenario(uri, mode, rows, 1, (1, 200, "from_b")).await;

    // Concurrent append after Writer B.
    let mut writer_d = open_cold(uri).await;
    let appended = make_batch(&[(10, 1000, "append10"), (11, 1100, "append11")]);
    writer_d
        .append(
            RecordBatchIterator::new([Ok(appended)], table_schema()),
            None,
        )
        .await
        .expect("concurrent append");
    let v_append = writer_d.version_id();

    let latest_a = Arc::new(open_cold(uri).await);
    let v_a = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect("writer A rebases over overlay + upgrade + inherited stamp + append")
        .version_id();

    let after = scan_all_rows_sorted(uri).await;
    assert_eq!(after.len(), 6);
    assert_eq!((after[&0].val, after[&0].updated), (100, v_a));
    assert_eq!((after[&1].val, after[&1].updated), (200, v_b));
    assert_eq!(
        (after[&3].note.as_str(), after[&3].updated),
        ("overlay_c", v_overlay)
    );
    assert_eq!(
        (after[&10].val, after[&10].created, after[&10].updated),
        (1000, v_append, v_append)
    );
    assert_eq!(
        (after[&11].val, after[&11].created, after[&11].updated),
        (1100, v_append, v_append)
    );
}

#[rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn historical_parent_lookup_across_multiple_intervening_versions(#[case] mode: &str) {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
    ];
    let (tx_a, affected_a, v_overlay, _v_parent, v_b1, _initial_rows) =
        setup_inherited_stamp_scenario(uri, mode, rows, 1, (1, 200, "from_b1")).await;

    // A second intervening RewriteRows on disjoint row 2 advances fragment 0's deletion file again.
    let writer_b2 = Arc::new(open_cold(uri).await);
    let (tx_b2, affected_b2) = stage_row_rewrite_tx(&writer_b2, 0, 2, (2, 300, "from_b2")).await;
    let v_b2 = CommitBuilder::new(writer_b2)
        .with_affected_rows(affected_b2)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_b2)
        .await
        .expect("writer B2 commits")
        .version_id();

    // On Flat, also add a second overlay on row 2? Row 2 was moved, so use row 3 again
    // to prove the latest manifest's last_updated_at_version_meta differs from v_b1's parent!
    if mode == "flat" {
        let _ = commit_note_overlays(uri, "ov_late", &[(0, 3, "overlay_late")]).await;
    }

    let latest_a = Arc::new(open_cold(uri).await);
    let v_a = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect("writer A verifies each inherited stamp against its exact historical parent")
        .version_id();

    let after = scan_all_rows_sorted(uri).await;
    assert_eq!((after[&0].val, after[&0].updated), (100, v_a));
    assert_eq!((after[&1].val, after[&1].updated), (200, v_b1));
    assert_eq!((after[&2].val, after[&2].updated), (300, v_b2));
    if mode == "flat" {
        assert_eq!(after[&3].note, "overlay_late");
    } else {
        assert_eq!(
            (after[&3].note.as_str(), after[&3].updated),
            ("overlay_c", v_overlay)
        );
    }
}

#[rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn tampered_post_image_stamp_conflicts(#[case] mode: &str) {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
    ];
    let (_ds, _v_base) = write_flat_dataset(uri, vec![make_batch(&rows)], 4).await;

    let writer_a = Arc::new(open_cold(uri).await);
    let (tx_a, affected_a) = stage_row_rewrite_tx(&writer_a, 0, 0, (0, 100, "from_a")).await;

    let _v_overlay = commit_note_overlays(uri, "ov_tamp", &[(0, 3, "overlay_c")])
        .await
        .version_id();
    let ds_parent = maybe_upgrade_to_lsm(uri, mode).await;
    let v_parent = ds_parent.version_id();

    // Commit a post-image whose last_updated_at_version_meta does not match v_parent.
    let writer_b = Arc::new(open_cold(uri).await);
    let (mut tx_b, affected_b) = stage_row_rewrite_tx(&writer_b, 0, 1, (1, 200, "from_b")).await;
    let bogus_meta = RowDatasetVersionMeta::from_sequence(
        &RowDatasetVersionSequence::from_uniform_row_count(4, v_parent + 50),
    )
    .expect("valid version meta");
    if let Operation::Update {
        updated_fragments,
        update_mode,
        ..
    } = &mut tx_b.operation
    {
        updated_fragments[0].last_updated_at_version_meta = Some(bogus_meta);
        // Use update_mode = None so finish.rs:119 does not overwrite the
        // tampered stamp before writing v_b's transaction file.
        *update_mode = None;
    }
    CommitBuilder::new(writer_b)
        .with_affected_rows(affected_b)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_b)
        .await
        .expect("writer B commits tampered post-image");

    let latest_a = Arc::new(open_cold(uri).await);
    let err = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect_err("tampered post-image stamp must conflict");
    assert!(
        matches!(err, Error::RetryableCommitConflict { .. }),
        "expected RetryableCommitConflict, got {err:?}"
    );
}

#[rstest]
#[case::flat("flat")]
#[case::inline("inline")]
#[case::external("external")]
#[tokio::test]
async fn key_revival_conflict_detected_on_unhydrated_read_snapshot(#[case] mode: &str) {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let base_batch = make_batch(&[
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
        (4, 50, "init4"),
        (5, 60, "init5"),
        (6, 70, "init6"),
        (7, 80, "init7"),
    ]);
    let (mut ds, _v_base) = write_base_dataset(uri, vec![base_batch], 4, mode).await;

    // Delete row id=1 so fragment 0 has deletion_file = Some(...) at read version.
    ds.delete("id = 1").await.expect("delete id=1");
    let v_deleted = ds.version_id();
    let frag0_before_restore = ds
        .table_view()
        .resolve_fragment(0)
        .await
        .expect("resolve frag 0")
        .expect("frag 0");
    assert!(
        frag0_before_restore.deletion_file.is_some(),
        "frag 0 must have a deletion file before reader A opens"
    );

    // Writer A opens cold at v_deleted (unhydrated LSM handle!) and stages a
    // merge-insert-like Update with inserted_rows_filter = Some(...) and
    // inserted_row_count = Some(0). This hits staged_update.rs:160!
    let writer_a = Arc::new(open_cold(uri).await);
    let new_frag_a = write_new_fragment(&writer_a, make_batch(&[(100, 1000, "a")])).await;
    let tx_a = Transaction::new_from_version(
        v_deleted,
        Operation::Update {
            removed_fragment_ids: vec![],
            updated_fragments: vec![],
            new_fragments: vec![new_frag_a],
            fields_modified: vec![],
            mem_wal_dir_id: None,
            compacted_sstables: vec![],
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: Some(UpdateMode::RewriteRows),
            inserted_rows_filter: Some(build_key_filter_for_id(1)),
            updated_fragment_offsets: None,
        },
    );

    // Concurrent Writer B clears fragment 0's deletion file (reviving id=1!).
    let writer_b = Arc::new(open_cold(uri).await);
    let mut restored_frag0 = frag0_before_restore.clone();
    restored_frag0.deletion_file = None;
    let tx_b = Transaction::new_from_version(
        v_deleted,
        Operation::Delete {
            updated_fragments: vec![restored_frag0],
            deleted_fragment_ids: vec![],
            predicate: "false".to_string(),
        },
    );
    CommitBuilder::new(writer_b)
        .with_max_retries(0)
        .execute(tx_b)
        .await
        .expect("writer B restores fragment 0 deletion mask");

    // On Flat, inline LSM, and external LSM alike, Writer A MUST detect the
    // key-revival conflict (previously external & unhydrated inline LSM hit
    // staged_update.rs:160 `find_fragment(0) == None` and silently succeeded!).
    let err = CommitBuilder::new(writer_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect_err("key revival on unhydrated snapshot must conflict");
    assert!(
        matches!(err, Error::RetryableCommitConflict { .. }),
        "expected RetryableCommitConflict on {mode}, got {err:?}"
    );
}

#[tokio::test]
async fn missing_parent_manifest_returns_retryable_conflict() {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
    ];
    let (tx_a, affected_a, _v_overlay, v_parent, _v_b, _initial_rows) =
        setup_inherited_stamp_scenario(uri, "external", rows, 1, (1, 200, "from_b")).await;

    let ds_parent = open_cold(uri)
        .await
        .checkout_version(v_parent)
        .await
        .expect("checkout parent");
    let parent_manifest_path = ds_parent.manifest_location().path.clone();
    ds_parent
        .storage(None)
        .await
        .expect("object store")
        .delete(&parent_manifest_path)
        .await
        .expect("delete parent manifest");

    let latest_a = Arc::new(open_cold(uri).await);
    let err = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect_err("missing parent manifest must fail");
    assert!(
        matches!(err, Error::RetryableCommitConflict { .. }),
        "expected RetryableCommitConflict for cleaned-up parent manifest, got {err:?}"
    );
}

#[derive(Debug)]
struct FailGetWrapper {
    target_substr: String,
}

impl lance_io::storage::BackendWrapper for FailGetWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn lance_io::storage::StorageBackend>,
    ) -> Arc<dyn lance_io::storage::StorageBackend> {
        let target_substr = self.target_substr.clone();
        let mut policy = lance_io::utils::testing::ProxyBackendPolicy::new();
        policy.set_before_policy(
            "fail_get",
            Arc::new(move |method, location| {
                if matches!(method, "get_opts" | "get_ranges")
                    && location.as_ref().contains(&target_substr)
                {
                    return Err(lance_core::Error::io(format!(
                        "injected GET failure on {location}"
                    )));
                }
                Ok(())
            }),
        );
        Arc::new(lance_io::utils::testing::ProxyBackend::new(
            original,
            Arc::new(std::sync::Mutex::new(policy)),
        ))
    }
}

async fn find_parent_frag_sst_or_pack(ds_parent: &Dataset) -> String {
    let parent_lsm = ds_parent
        .manifest()
        .manifest_lsm
        .as_ref()
        .expect("parent is LSM");
    match parent_lsm
        .fragment_l0_tail
        .iter()
        .find_map(|entry| match entry.payload.as_ref() {
            Some(pb::fragment_l0_entry::Payload::SpilledPack(sst)) => {
                sst.object.as_ref().map(|o| o.relative_path.clone())
            }
            _ => None,
        }) {
        Some(rel) => rel,
        None => frag_l2_pack_paths(ds_parent)
            .await
            .into_iter()
            .next()
            .expect("at least one external frag SST or L2 pack"),
    }
}

#[tokio::test]
async fn missing_parent_sst_and_storage_io_error_propagate_hard_errors() {
    // Case 1: Injected storage IO error when reading the parent manifest.
    {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let rows = vec![
            (0, 10, "init0"),
            (1, 20, "init1"),
            (2, 30, "init2"),
            (3, 40, "init3"),
        ];
        let (tx_a, affected_a, _v_overlay, v_parent, _v_b, _initial_rows) =
            setup_inherited_stamp_scenario(uri, "external", rows, 1, (1, 200, "from_b")).await;
        let ds_parent = open_cold(uri)
            .await
            .checkout_version(v_parent)
            .await
            .expect("checkout parent");
        let parent_manifest_substr = ds_parent
            .manifest_location()
            .path
            .filename()
            .expect("parent manifest filename")
            .to_string();

        let params = StorageParams {
            backend_wrappers: vec![Arc::new(FailGetWrapper {
                target_substr: parent_manifest_substr,
            })],
            ..Default::default()
        };
        let latest_a = Arc::new(
            DatasetBuilder::from_uri(uri)
                .with_session(cold_session())
                .with_index_cache_size_bytes(0)
                .with_metadata_cache_size_bytes(0)
                .with_store_params(params)
                .load()
                .await
                .expect("open latest with FailGetWrapper"),
        );
        let err = CommitBuilder::new(latest_a)
            .with_affected_rows(affected_a)
            .with_inserted_row_count(0)
            .with_max_retries(0)
            .execute(tx_a)
            .await
            .expect_err("injected parent manifest IO failure must fail");
        assert!(
            matches!(err, Error::IO { .. }) && err.to_string().contains("injected GET failure"),
            "expected injected Error::IO for parent manifest read failure, got {err:?}"
        );
    }

    // Case 2: Injected storage IO error when reading the parent fragment SST/pack.
    {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let rows = vec![
            (0, 10, "init0"),
            (1, 20, "init1"),
            (2, 30, "init2"),
            (3, 40, "init3"),
            (4, 50, "init4"),
            (5, 60, "init5"),
            (6, 70, "init6"),
            (7, 80, "init7"),
        ];
        let (tx_a, affected_a, _v_overlay, v_parent, _v_b, _initial_rows) =
            setup_inherited_stamp_scenario(uri, "external", rows, 1, (1, 200, "from_b")).await;
        let ds_parent = open_cold(uri)
            .await
            .checkout_version(v_parent)
            .await
            .expect("checkout parent");
        let target_rel = find_parent_frag_sst_or_pack(&ds_parent).await;

        let params = StorageParams {
            backend_wrappers: vec![Arc::new(FailGetWrapper {
                target_substr: target_rel,
            })],
            ..Default::default()
        };
        let latest_a = Arc::new(
            DatasetBuilder::from_uri(uri)
                .with_session(cold_session())
                .with_index_cache_size_bytes(0)
                .with_metadata_cache_size_bytes(0)
                .with_store_params(params)
                .load()
                .await
                .expect("open latest with FailGetWrapper"),
        );
        let err = CommitBuilder::new(latest_a)
            .with_affected_rows(affected_a)
            .with_inserted_row_count(0)
            .with_max_retries(0)
            .execute(tx_a)
            .await
            .expect_err("injected parent SST IO failure must fail");
        assert!(
            matches!(err, Error::IO { .. }) && err.to_string().contains("injected GET failure"),
            "expected injected Error::IO for parent SST read failure, got {err:?}"
        );
    }

    // Case 3: Missing (deleted) parent fragment SST/pack propagates NotFound.
    {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let rows = vec![
            (0, 10, "init0"),
            (1, 20, "init1"),
            (2, 30, "init2"),
            (3, 40, "init3"),
            (4, 50, "init4"),
            (5, 60, "init5"),
            (6, 70, "init6"),
            (7, 80, "init7"),
        ];
        let (tx_a, affected_a, _v_overlay, v_parent, _v_b, _initial_rows) =
            setup_inherited_stamp_scenario(uri, "external", rows, 1, (1, 200, "from_b")).await;
        let ds_parent = open_cold(uri)
            .await
            .checkout_version(v_parent)
            .await
            .expect("checkout parent");
        let target_rel = find_parent_frag_sst_or_pack(&ds_parent).await;
        let sst_disk_path = std::path::Path::new(uri).join(&target_rel);
        std::fs::remove_file(&sst_disk_path)
            .unwrap_or_else(|e| panic!("remove SST at {}: {e}", sst_disk_path.display()));

        let latest_a = Arc::new(open_cold(uri).await);
        let err = CommitBuilder::new(latest_a)
            .with_affected_rows(affected_a)
            .with_inserted_row_count(0)
            .with_max_retries(0)
            .execute(tx_a)
            .await
            .expect_err("missing parent SST must fail");
        assert!(
            matches!(err, Error::NotFound { .. }),
            "expected Error::NotFound for missing parent SST, got {err:?}"
        );
    }
}

#[tokio::test]
async fn corrupt_parent_sst_propagates_corrupt_error() {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let rows = vec![
        (0, 10, "init0"),
        (1, 20, "init1"),
        (2, 30, "init2"),
        (3, 40, "init3"),
        (4, 50, "init4"),
        (5, 60, "init5"),
        (6, 70, "init6"),
        (7, 80, "init7"),
    ];
    let (tx_a, affected_a, _v_overlay, v_parent, _v_b, _initial_rows) =
        setup_inherited_stamp_scenario(uri, "external", rows, 1, (1, 200, "from_b")).await;

    let ds_parent = open_cold(uri)
        .await
        .checkout_version(v_parent)
        .await
        .expect("checkout parent");
    let parent_lsm = ds_parent
        .manifest()
        .manifest_lsm
        .as_ref()
        .expect("parent is LSM");
    let target_rel =
        parent_lsm
            .fragment_l0_tail
            .iter()
            .find_map(|entry| match entry.payload.as_ref() {
                Some(pb::fragment_l0_entry::Payload::SpilledPack(sst)) => {
                    sst.object.as_ref().map(|o| o.relative_path.clone())
                }
                _ => None,
            });
    let target_rel = match target_rel {
        Some(rel) => rel,
        None => frag_l2_pack_paths(&ds_parent)
            .await
            .into_iter()
            .next()
            .expect("at least one external frag SST or L2 pack"),
    };

    let sst_disk_path = std::path::Path::new(uri).join(&target_rel);
    let mut bytes = std::fs::read(&sst_disk_path)
        .unwrap_or_else(|e| panic!("read SST at {}: {e}", sst_disk_path.display()));
    assert!(!bytes.is_empty());
    for b in bytes.iter_mut().take(16) {
        *b ^= 0xFF;
    }
    std::fs::write(&sst_disk_path, bytes).expect("corrupt SST");

    let latest_a = Arc::new(open_cold(uri).await);
    let err = CommitBuilder::new(latest_a)
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect_err("corrupt parent SST must fail");
    assert!(
        matches!(err, Error::CorruptFile { .. } | Error::InvalidInput { .. }),
        "expected CorruptFile/InvalidInput for corrupt parent SST, got {err:?}"
    );
}

#[tokio::test]
async fn multipack_read_locality_and_parent_batching() {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    // 64 fragments (4 rows each = 256 rows) with leaf_entries=2, sst_leaves=2 -> many L2 packs.
    let mut rows = Vec::with_capacity(256);
    for i in 0..256i32 {
        rows.push((i, i * 10, "init"));
    }
    let (_ds_flat, _v_base) = write_flat_dataset(uri, vec![make_batch(&rows)], 4).await;

    // Writer A opens cold at v_base and stages row-rewrites touching fragments 0 and 1
    // (same first L2 pack).
    let writer_a = Arc::new(open_cold(uri).await);
    let f0 = writer_a
        .table_view()
        .resolve_fragment(0)
        .await
        .expect("resolve f0")
        .expect("f0");
    let f1 = writer_a
        .table_view()
        .resolve_fragment(1)
        .await
        .expect("resolve f1")
        .expect("f1");
    let u0 = make_deletion_only_post_image(&writer_a, &f0, &[0], writer_a.version_id()).await;
    let u1 = make_deletion_only_post_image(&writer_a, &f1, &[0], writer_a.version_id()).await;
    let n0 = write_new_fragment(&writer_a, make_batch(&[(0, 9000, "a0"), (4, 9004, "a1")])).await;
    let tx_a = Transaction::new_from_version(
        writer_a.version_id(),
        Operation::Update {
            removed_fragment_ids: vec![],
            updated_fragments: vec![u0, u1],
            new_fragments: vec![n0],
            fields_modified: vec![],
            mem_wal_dir_id: None,
            compacted_sstables: vec![],
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: Some(UpdateMode::RewriteRows),
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        },
    );
    let affected_a = RowAddrTreeMap::from_iter([
        u64::from(RowAddress::new_from_parts(0, 0)),
        u64::from(RowAddress::new_from_parts(1, 0)),
    ]);

    // Overlay on both fragment 0 and fragment 1, then upgrade to multipack external LSM.
    let _ = commit_note_overlays(uri, "ov_mp", &[(0, 3, "ov0"), (1, 3, "ov1")]).await;
    let ds_parent = maybe_upgrade_to_lsm(uri, "multipack").await;
    let pack_paths = frag_l2_pack_paths(&ds_parent).await;
    let total_l2_packs = pack_paths.len();
    assert!(
        total_l2_packs >= 4,
        "expected >= 4 external L2 packs, got {total_l2_packs}"
    );

    // Writer B updates row 1 of both fragment 0 and fragment 1 in a single commit
    // so check_row_history batches [0, 1] into one resolve_fragments_by_ids call!
    let writer_b = Arc::new(open_cold(uri).await);
    let fb0 = writer_b
        .table_view()
        .resolve_fragment(0)
        .await
        .expect("resolve fb0")
        .expect("fb0");
    let fb1 = writer_b
        .table_view()
        .resolve_fragment(1)
        .await
        .expect("resolve fb1")
        .expect("fb1");
    let ub0 = make_deletion_only_post_image(&writer_b, &fb0, &[1], writer_b.version_id()).await;
    let ub1 = make_deletion_only_post_image(&writer_b, &fb1, &[1], writer_b.version_id()).await;
    let nb = write_new_fragment(&writer_b, make_batch(&[(1, 8001, "b0"), (5, 8005, "b1")])).await;
    let tx_b = Transaction::new_from_version(
        writer_b.version_id(),
        Operation::Update {
            removed_fragment_ids: vec![],
            updated_fragments: vec![ub0, ub1],
            new_fragments: vec![nb],
            fields_modified: vec![],
            mem_wal_dir_id: None,
            compacted_sstables: vec![],
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: Some(UpdateMode::RewriteRows),
            inserted_rows_filter: None,
            updated_fragment_offsets: None,
        },
    );
    let affected_b = RowAddrTreeMap::from_iter([
        u64::from(RowAddress::new_from_parts(0, 1)),
        u64::from(RowAddress::new_from_parts(1, 1)),
    ]);
    CommitBuilder::new(writer_b)
        .with_affected_rows(affected_b)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_b)
        .await
        .expect("writer B commits batched update");

    // Rebase Writer A on a fresh cold tracked handle to measure IOTracker GETs!
    let (tracked_a, io) = open_cold_tracked(uri).await;
    let _ = CommitBuilder::new(Arc::new(tracked_a))
        .with_affected_rows(affected_a)
        .with_inserted_row_count(0)
        .with_max_retries(0)
        .execute(tx_a)
        .await
        .expect("writer A rebases cleanly with multipack locality");
    let stats = io.incremental_stats();
    let summary = summarize_meta_io(&stats.requests, stats.read_bytes, &pack_paths);
    assert!(
        summary.touched_l2_packs.len() < total_l2_packs,
        "expected narrow multipack reads (< {total_l2_packs} packs), got {} packs ({:?})",
        summary.touched_l2_packs.len(),
        summary.touched_l2_packs
    );
}
