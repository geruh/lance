// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end proof combining real `#9726` `FragmentTree`, `FragmentSource`,
//! sparse `WorkingManifest` staging/rebase/commit, production
//! `TableView::take_fragment_groups_from_source`, and real instrumented
//! allocation and object-store counters.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::num::NonZero;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use arrow_array::{Int32Array, UInt64Array, record_batch};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use lance_core::datatypes::Schema;
use lance_core::utils::address::RowAddress;
use lance_core::{Error, Result};
use lance_file::version::ConcreteFileVersion;
use lance_file::versions;
use lance_io::object_store::{ObjectStore, WrappingObjectStore};
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_table::feature_flags::{
    FLAG_FRAGMENT_TREE, FLAG_NON_REUSABLE_FIELD_IDS, apply_feature_flags, ensure_can_read_manifest,
};
use lance_table::format::{
    DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest,
    ManifestBuildConfig,
};
use lance_table::fragment_metadata::{
    CommitMode, FragmentChanges, FragmentTree, FragmentTreeConfig, InventoryRetention,
    PublicationPolicy, TreeContext, action,
};
use lance_table::fragment_source::FragmentSource;
use lance_table::io::commit::{ManifestNamingScheme, write_manifest_file_to_path};
use lance_table::io::manifest::read_manifest;
use lance_table::transaction::action::{
    Action, AddDataFile, AddFragment, AddFragmentParts, CompositeOperation, DropField, FieldRef,
    Footprint, Ref, SetDeletionFile, UserStep, Verdict, Window, WorkingManifest,
};
use lance_table_runtime::{FragReadConfig, TableBuilder, TableView};
use object_store::list::PaginatedListStore;
use object_store::path::Path as ObjectPath;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore as OSObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
    Result as OSResult,
};
use roaring::RoaringBitmap;

struct CountingAllocator;

static ALLOC_ENABLED: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

// SAFETY: delegates directly to `std::alloc::System` and updates lock-free atomics.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if ALLOC_ENABLED.load(Ordering::Relaxed) {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(layout.size(), Ordering::Relaxed);
        }
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        if ALLOC_ENABLED.load(Ordering::Relaxed) {
            ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(new_size, Ordering::Relaxed);
        }
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

#[derive(Debug, Clone, Copy)]
struct AllocDelta {
    allocs: usize,
    bytes: usize,
}

fn measure_allocs<R>(f: impl FnOnce() -> R) -> (R, AllocDelta) {
    ALLOC_COUNT.store(0, Ordering::SeqCst);
    ALLOC_BYTES.store(0, Ordering::SeqCst);
    ALLOC_ENABLED.store(true, Ordering::SeqCst);
    let result = f();
    ALLOC_ENABLED.store(false, Ordering::SeqCst);
    let delta = AllocDelta {
        allocs: ALLOC_COUNT.load(Ordering::SeqCst),
        bytes: ALLOC_BYTES.load(Ordering::SeqCst),
    };
    (result, delta)
}

#[derive(Debug, Default)]
struct IoCounters {
    gets: AtomicU64,
    puts: AtomicU64,
    bytes_read: AtomicU64,
    bytes_written: AtomicU64,
    get_paths: Mutex<Vec<String>>,
}

impl IoCounters {
    fn reset(&self) {
        self.gets.store(0, Ordering::SeqCst);
        self.puts.store(0, Ordering::SeqCst);
        self.bytes_read.store(0, Ordering::SeqCst);
        self.bytes_written.store(0, Ordering::SeqCst);
        self.get_paths.lock().unwrap().clear();
    }

    fn snapshot(&self) -> IoSnapshot {
        IoSnapshot {
            gets: self.gets.load(Ordering::SeqCst),
            puts: self.puts.load(Ordering::SeqCst),
            bytes_read: self.bytes_read.load(Ordering::SeqCst),
            bytes_written: self.bytes_written.load(Ordering::SeqCst),
            get_paths: self.get_paths.lock().unwrap().clone(),
        }
    }
}

#[derive(Debug, Clone)]
struct IoSnapshot {
    gets: u64,
    puts: u64,
    bytes_read: u64,
    bytes_written: u64,
    get_paths: Vec<String>,
}

impl IoSnapshot {
    fn leaf_gets(&self) -> usize {
        self.get_paths
            .iter()
            .filter(|p| p.contains("_bt/leaf/"))
            .count()
    }
}

#[derive(Debug)]
struct CountingWrapper(Arc<IoCounters>);

impl WrappingObjectStore for CountingWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn OSObjectStore>,
    ) -> Arc<dyn OSObjectStore> {
        Arc::new(CountingStore {
            inner: original,
            counters: Arc::clone(&self.0),
        })
    }

    fn wrap_paginated(
        &self,
        _store_prefix: &str,
        original: Arc<dyn PaginatedListStore>,
    ) -> Option<Arc<dyn PaginatedListStore>> {
        Some(original)
    }
}

#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn OSObjectStore>,
    counters: Arc<IoCounters>,
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CountingStore({})", self.inner)
    }
}

#[async_trait::async_trait]
impl OSObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &ObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        let len = payload.content_length() as u64;
        self.counters.puts.fetch_add(1, Ordering::Relaxed);
        self.counters
            .bytes_written
            .fetch_add(len, Ordering::Relaxed);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjectPath,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        self.counters.puts.fetch_add(1, Ordering::Relaxed);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjectPath, options: GetOptions) -> OSResult<GetResult> {
        self.counters.gets.fetch_add(1, Ordering::Relaxed);
        self.counters
            .get_paths
            .lock()
            .unwrap()
            .push(location.to_string());
        let result = self.inner.get_opts(location, options).await?;
        let len = result.range.end.saturating_sub(result.range.start);
        self.counters.bytes_read.fetch_add(len, Ordering::Relaxed);
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, OSResult<ObjectPath>>,
    ) -> BoxStream<'static, OSResult<ObjectPath>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&ObjectPath>) -> BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjectPath>) -> OSResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
        options: CopyOptions,
    ) -> OSResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

fn small_tree_config() -> FragmentTreeConfig {
    let mut cfg = FragmentTreeConfig::default();
    // Force multiple real .lance leaves across 256 fragments.
    cfg.max_leaf_bytes = 2_048;
    cfg.max_node_bytes = 2_048;
    cfg.flush_threshold_bytes = 256;
    cfg
}

async fn write_fragment_data_file(
    store: &ObjectStore,
    root: &ObjectPath,
    frag_id: u64,
    value_offset: i32,
) -> Result<(Schema, DataFile)> {
    let file_name = format!("frag_{frag_id:04}.lance");
    let full_path = root.clone().join("data").join(file_name.as_str());
    let batch = record_batch!(
        ("id", Int32, vec![value_offset, value_offset + 1]),
        ("payload", UInt64, vec![frag_id * 10, frag_id * 10 + 1])
    )?;
    let schema = Schema::try_from(batch.schema_ref().as_ref())?;
    let writer = store.create(&full_path).await?;
    let mut file_writer = versions::create_writer(
        ConcreteFileVersion::V2_0,
        writer,
        schema.clone(),
        Default::default(),
    )?;
    file_writer.write_batch(&batch).await?;
    let size = file_writer.finish().await?.size_bytes;
    let data_file = DataFile::new(
        file_name,
        vec![0, 1],
        vec![0, 1],
        ConcreteFileVersion::V2_0,
        NonZero::new(size),
        None,
    );
    Ok((schema, data_file))
}

fn tree_manifest_from_prepared(
    mut header: Manifest,
    descriptor: Arc<lance_table::format::pb::FragmentTree>,
    next_fragment_id: u64,
) -> Manifest {
    header.set_fragments(Arc::new(Vec::new()));
    header.fragment_tree = Some(descriptor);
    header.reader_feature_flags |= FLAG_FRAGMENT_TREE;
    header.writer_feature_flags |= FLAG_FRAGMENT_TREE;
    if next_fragment_id > 0 {
        header.max_fragment_id = Some(u32::try_from(next_fragment_id - 1).expect("fits u32"));
    }
    header
}

fn bitmap_deletion_file(read_version: u64, id: u64, deleted_row: u32) -> DeletionFile {
    let mut bm = RoaringBitmap::new();
    bm.insert(deleted_row);
    let mut bytes = Vec::new();
    bm.serialize_into(&mut bytes).unwrap();
    DeletionFile {
        read_version,
        id,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        path: None,
        inline: Some(bytes.into()),
        base_id: None,
    }
}

#[tokio::test(flavor = "current_thread")]
async fn end_to_end_tree_sparse_staging_rebase_commit_and_take_consumer() -> Result<()> {
    const NUM_FRAGMENTS: u64 = 256;
    const TARGET_FRAG: u64 = 123;

    let tmp = tempfile::tempdir()?;
    let uri = tmp.path().to_str().unwrap();
    let (raw_store, root) = ObjectStore::from_uri(uri).await?;

    // Write 256 real Lance data files so TableView::take_fragment_groups reads real bytes.
    let mut schema = None;
    let mut fragments = Vec::with_capacity(NUM_FRAGMENTS as usize);
    for id in 0..NUM_FRAGMENTS {
        let (frag_schema, data_file) =
            write_fragment_data_file(&raw_store, &root, id, (id * 100) as i32).await?;
        if schema.is_none() {
            schema = Some(frag_schema);
        }
        let mut frag = Fragment::new(id);
        frag.physical_rows = Some(2);
        frag.files.push(data_file);
        fragments.push(frag);
    }
    let schema = schema.unwrap();

    // Build and persist v1 FLAT manifest (used by TableBuilder & flat baseline comparison).
    let mut flat_v1 = Manifest::new(
        schema.clone(),
        Arc::new(fragments.clone()),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    flat_v1.activate_non_reusable_field_ids();
    flat_v1.update_max_fragment_id();
    apply_feature_flags(&mut flat_v1, false, false)?;
    flat_v1.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
    let flat_v1_path = ManifestNamingScheme::V2.manifest_path(&root, 1);
    write_manifest_file_to_path(&raw_store, &mut flat_v1, None, &flat_v1_path, None).await?;

    // Build real #9726 FragmentTree across multiple .lance leaves under a separate prefix.
    let tree_root = root.clone().join("tree_table");
    let counters = Arc::new(IoCounters::default());
    let mut counted_store = raw_store.as_ref().clone();
    counted_store.apply_wrapper(&CountingWrapper(Arc::clone(&counters)));
    let counted_store = Arc::new(counted_store);
    let scheduler = ScanScheduler::new(
        counted_store.clone(),
        SchedulerConfig::default_for_testing(),
    );
    let ctx = TreeContext::new(counted_store.clone(), tree_root.clone(), scheduler.clone());
    let tree_cfg = small_tree_config();
    let policy = PublicationPolicy::default();

    let built_tree = FragmentTree::build(
        ctx.clone(),
        tree_cfg.clone(),
        fragments.clone(),
        1,
        policy,
        InventoryRetention::Discard,
    )
    .await?;
    assert!(built_tree.retained_inventory().is_none());
    let total_v1_leaves = raw_store
        .list(Some(tree_root.clone().join("_bt").join("leaf")))
        .try_collect::<Vec<_>>()
        .await?
        .len();
    assert!(
        total_v1_leaves >= 4,
        "expected multi-leaf FragmentTree, got {total_v1_leaves} leaves"
    );
    let v1_tree_manifest_path = ManifestNamingScheme::V2.manifest_path(&tree_root, 1);
    let mut v1_tree_header = tree_manifest_from_prepared(
        flat_v1.clone(),
        built_tree.descriptor().clone(),
        built_tree.next_fragment_id(),
    );
    v1_tree_header.version = 1;
    write_manifest_file_to_path(
        &counted_store,
        &mut v1_tree_header,
        None,
        &v1_tree_manifest_path,
        None,
    )
    .await?;

    // Normal manifest reader MUST still reject FLAG_FRAGMENT_TREE.
    let read_back_v1 = read_manifest(&counted_store, &v1_tree_manifest_path, None).await?;
    let gate_err = ensure_can_read_manifest(&read_back_v1).unwrap_err();
    assert!(
        matches!(gate_err, Error::NotSupported { .. }),
        "expected NotSupported for FLAG_FRAGMENT_TREE, got {gate_err:?}"
    );

    // 1. Cold open v1 from descriptor with InventoryRetention::Discard.
    counters.reset();
    let v1_tree = Arc::new(FragmentTree::open(ctx.clone(), &read_back_v1, tree_cfg.clone()).await?);
    assert!(v1_tree.retained_inventory().is_none());
    let cold_open_io = counters.snapshot();
    assert_eq!(cold_open_io.leaf_gets(), 0, "cold open must read 0 leaves");

    // 2. Resolve ONLY the touched fragment via TreeCommit::resolve_touched.
    counters.reset();
    let mut v1_commit = v1_tree.begin_commit(CommitMode::Incremental);
    let touched_v1 = Arc::new(v1_commit.resolve_touched(&[TARGET_FRAG]).await?.clone());
    let resolve_io = counters.snapshot();
    assert_eq!(
        resolve_io.leaf_gets(),
        1,
        "expected 1 leaf GET for single touched fragment, got paths: {:?}",
        resolve_io.get_paths
    );

    // 3. Stage mutation via WorkingManifest::at_read_version_sparse + measure real allocs.
    let build_cfg = ManifestBuildConfig::default();
    let v1_header_arc = Arc::new(read_back_v1.clone());
    let v1_source = FragmentSource::from_tree(v1_tree.clone());

    let working_sparse = WorkingManifest::at_read_version_sparse(
        v1_header_arc.clone(),
        touched_v1,
        Vec::new(),
        &build_cfg,
    )?;
    let set_del_step = UserStep::new(
        "delete_row_0_in_123",
        vec![Action::SetDeletionFile(SetDeletionFile::try_new_unchecked(
            Ref::Committed(TARGET_FRAG),
            bitmap_deletion_file(1, 1, 0),
            None,
            true,
        )?)],
    );
    let working_sparse = working_sparse.apply_step_checked(&set_del_step)?;

    let (staged_tree_source, staged_view_allocs) =
        measure_allocs(|| working_sparse.fragment_source(v1_source.clone()));
    assert!(staged_tree_source.try_as_flat_slice().is_none());

    // Compare against full flat build_manifest allocation cost on the same 256-fragment table.
    let working_flat =
        WorkingManifest::at_read_version(Arc::new(flat_v1.clone()), Vec::new(), &build_cfg)?;
    let working_flat = working_flat.apply_step_checked(&set_del_step)?;
    let (_flat_staged_manifest, flat_build_allocs) =
        measure_allocs(|| working_flat.build_manifest().unwrap());

    // Read touched fragment through staged view & verify held committed snapshot isolation.
    counters.reset();
    let staged_hit = staged_tree_source
        .get_many(&RoaringBitmap::from_iter([TARGET_FRAG as u32]))
        .await?;
    assert_eq!(staged_hit.len(), 1);
    assert!(staged_hit[0].deletion_file.is_some());
    let staged_hit_io = counters.snapshot();
    assert_eq!(
        staged_hit_io.leaf_gets(),
        0,
        "reading patched fragment from staged overlay must issue 0 leaf GETs"
    );

    let committed_hit = v1_source
        .get_many(&RoaringBitmap::from_iter([TARGET_FRAG as u32]))
        .await?;
    assert!(
        committed_hit[0].deletion_file.is_none(),
        "held committed snapshot must remain isolated from staged mutation"
    );

    // Also verify DropField is rejected at step-validation time on sparse commits,
    // while read-time lazy masking still works through FragmentSource::Staged over FragmentTree.
    let working_drop_sparse = WorkingManifest::at_read_version_sparse(
        v1_header_arc.clone(),
        Arc::new(Default::default()),
        Vec::new(),
        &build_cfg,
    )?;
    let drop_step = UserStep::new(
        "drop_payload",
        vec![Action::DropField(DropField::new(FieldRef::Committed(1)))],
    );
    assert!(working_drop_sparse.apply_step_checked(&drop_step).is_err());
    let working_drop =
        WorkingManifest::at_read_version(Arc::new(flat_v1.clone()), Vec::new(), &build_cfg)?
            .apply_step_checked(&drop_step)?;
    let drop_staged = working_drop.fragment_source(v1_source.clone());
    let masked = drop_staged
        .get_many(&RoaringBitmap::from_iter([TARGET_FRAG as u32]))
        .await?;
    assert_eq!(masked[0].files[0].fields.as_ref(), &[0, -2]);
    let unmasked = v1_source
        .get_many(&RoaringBitmap::from_iter([TARGET_FRAG as u32]))
        .await?;
    assert_eq!(unmasked[0].files[0].fields.as_ref(), &[0, 1]);

    // 4. Concurrent non-conflicting commit (v1 -> v2 appends fragment 256).
    let (v2_schema, v2_data_file) =
        write_fragment_data_file(&raw_store, &root, NUM_FRAGMENTS, 25_600).await?;
    let _ = v2_schema;
    let mut appended = Fragment::new(NUM_FRAGMENTS);
    appended.physical_rows = Some(2);
    appended.files.push(v2_data_file.clone());
    let concurrent_step = UserStep::new(
        "concurrent_append",
        vec![
            Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
                id: Ref::Local(0),
                physical_rows: 2,
                row_id_meta: None,
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                clustering_id: None,
                metadata: Arc::new(HashMap::new()),
                data_change: true,
            })),
            Action::AddDataFile(AddDataFile::try_new_unchecked(
                Ref::Local(0),
                DataFile::new(
                    v2_data_file.path,
                    vec![],
                    vec![0, 1],
                    ConcreteFileVersion::V2_0,
                    v2_data_file.file_size_bytes.get(),
                    None,
                ),
                vec![FieldRef::Committed(0), FieldRef::Committed(1)],
                None,
                true,
            )?),
        ],
    );
    let concurrent_op = CompositeOperation::new(vec![concurrent_step.clone()]);
    let concurrent_fp = Footprint::from(&concurrent_op);
    let prepared_v2 = v1_commit
        .prepare(
            FragmentChanges::new(vec![action::upsert_fragment(&appended)?])
                .with_next_fragment_id(NUM_FRAGMENTS + 1),
            policy,
        )
        .await?;
    let mut v2_tree_manifest = tree_manifest_from_prepared(
        Manifest::new_from_previous(&read_back_v1, schema.clone(), Arc::new(Vec::new())),
        prepared_v2.descriptor().clone(),
        prepared_v2.next_fragment_id(),
    );
    v2_tree_manifest.reader_feature_flags |= read_back_v1.reader_feature_flags;
    v2_tree_manifest.writer_feature_flags |= read_back_v1.writer_feature_flags;
    let v2_path = ManifestNamingScheme::V2.manifest_path(&tree_root, 2);
    write_manifest_file_to_path(&counted_store, &mut v2_tree_manifest, None, &v2_path, None)
        .await?;
    let v2_tree =
        Arc::new(FragmentTree::open(ctx.clone(), &v2_tree_manifest, tree_cfg.clone()).await?);

    // 5. Rebase using real Footprint::check(&Window) + WorkingManifest::for_rebase_sparse.
    let writer_op = CompositeOperation::new(vec![set_del_step.clone()]);
    let writer_fp = Footprint::from(&writer_op);
    let window = Window::new(&read_back_v1, &v2_tree_manifest, vec![concurrent_fp]);
    let verdict = writer_fp.check(&window);
    assert!(
        matches!(verdict, Verdict::Compatible(_)),
        "expected Verdict::Compatible for disjoint append vs deletion, got {verdict:?}"
    );

    // 6. Resolve touched on v2, finish_sparse -> TreeCommit::prepare -> publish v3.
    counters.reset();
    let mut v2_commit = v2_tree
        .begin_commit(CommitMode::Incremental)
        .with_inventory_retention(InventoryRetention::Discard);
    let touched_v2 = Arc::new(v2_commit.resolve_touched(&[TARGET_FRAG]).await?.clone());
    let (sparse_result, sparse_finish_allocs) = measure_allocs(|| {
        let rebased = WorkingManifest::for_rebase_sparse(
            Arc::new(v2_tree_manifest.clone()),
            touched_v2,
            Vec::new(),
            &build_cfg,
            &read_back_v1,
        )
        .unwrap();
        let rebased = rebased.apply_step_checked(&set_del_step).unwrap();
        rebased
            .finish_sparse(Some("v3-sparse"), Some("v3.txn"))
            .unwrap()
    });
    let prepared_v3 = v2_commit
        .prepare(sparse_result.fragment_changes, policy)
        .await?;
    let mut v3_tree_manifest = tree_manifest_from_prepared(
        sparse_result.manifest,
        prepared_v3.descriptor().clone(),
        prepared_v3.next_fragment_id(),
    );
    let v3_path = ManifestNamingScheme::V2.manifest_path(&tree_root, 3);
    write_manifest_file_to_path(&counted_store, &mut v3_tree_manifest, None, &v3_path, None)
        .await?;
    let commit_v3_io = counters.snapshot();

    // 7. Cold reopen v3 from descriptor (discarding inventory) & read via production take helper.
    counters.reset();
    let read_back_v3 = read_manifest(&counted_store, &v3_path, None).await?;
    let v3_tree = Arc::new(FragmentTree::open(ctx.clone(), &read_back_v3, tree_cfg).await?);
    assert!(v3_tree.retained_inventory().is_none());
    let v3_source = FragmentSource::from_tree(v3_tree.clone());

    let table = TableBuilder::from_uri(uri).load().await?;
    let view = TableView::from(&table);
    let target_addrs = vec![
        u64::from(RowAddress::new_from_parts(TARGET_FRAG as u32, 0)),
        u64::from(RowAddress::new_from_parts(TARGET_FRAG as u32, 1)),
    ];
    let tree_batch = view
        .take_fragment_groups_from_source(
            &v3_source,
            &target_addrs,
            Arc::new(schema.clone()),
            FragReadConfig::default(),
            4,
            false,
            None,
        )
        .await?;
    let reopen_and_take_io = counters.snapshot();
    assert_eq!(
        reopen_and_take_io.leaf_gets(),
        1,
        "reopen v3 + take 1 fragment must read exactly 1 leaf, got {:?}",
        reopen_and_take_io.get_paths
    );

    // Same production helper over TableView::fragment_source() (v1 FLAT) matches
    // v1 TREE identically (both rows present before the v3 deletion).
    let flat_source = view.fragment_source();
    let v1_tree_batch = view
        .take_fragment_groups_from_source(
            &v1_source,
            &target_addrs,
            Arc::new(schema.clone()),
            FragReadConfig::default(),
            4,
            false,
            None,
        )
        .await?;
    let flat_batch = view
        .take_fragment_groups_from_source(
            &flat_source,
            &target_addrs,
            Arc::new(schema),
            FragReadConfig::default(),
            4,
            false,
            None,
        )
        .await?;
    assert_eq!(v1_tree_batch, flat_batch);
    assert_eq!(
        v1_tree_batch["id"]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[(TARGET_FRAG * 100) as i32, (TARGET_FRAG * 100 + 1) as i32]
    );
    // And v3 TREE reflects the committed inline deletion of row 0 in fragment 123.
    assert_eq!(
        tree_batch["id"]
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[(TARGET_FRAG * 100 + 1) as i32]
    );
    assert_eq!(
        tree_batch["payload"]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .as_ref(),
        &[TARGET_FRAG * 10 + 1]
    );

    // Verify deletion file from v3 is persisted and concurrent fragment 256 survived.
    let v3_pair = v3_source
        .get_many(&RoaringBitmap::from_iter([
            TARGET_FRAG as u32,
            NUM_FRAGMENTS as u32,
        ]))
        .await?;
    assert_eq!(v3_pair.len(), 2);
    assert_eq!(v3_pair[0].id, TARGET_FRAG);
    assert!(v3_pair[0].deletion_file.is_some());
    assert_eq!(v3_pair[1].id, NUM_FRAGMENTS);
    assert_eq!(v3_tree.count_fragments(), NUM_FRAGMENTS + 1);

    assert!(total_v1_leaves > 1);
    assert!(v1_tree.height() > 1);
    assert_eq!(cold_open_io.gets, 0);
    assert_eq!(cold_open_io.puts, 0);
    assert_eq!(cold_open_io.bytes_read, 0);
    assert_eq!(resolve_io.leaf_gets(), 1);
    assert!(resolve_io.bytes_read > 0);
    assert_eq!(staged_hit_io.leaf_gets(), 0);
    assert_eq!(commit_v3_io.leaf_gets(), 1);
    assert!(commit_v3_io.puts >= 1);
    assert!(commit_v3_io.bytes_written > 0);
    assert_eq!(reopen_and_take_io.leaf_gets(), 1);
    assert!(
        staged_view_allocs.allocs < flat_build_allocs.allocs
            && staged_view_allocs.bytes < flat_build_allocs.bytes,
        "staged view ({staged_view_allocs:?}) must allocate far less than flat build_manifest ({flat_build_allocs:?})"
    );
    assert!(
        sparse_finish_allocs.allocs < flat_build_allocs.allocs
            && sparse_finish_allocs.bytes < flat_build_allocs.bytes,
        "finish_sparse ({sparse_finish_allocs:?}) must allocate far less than flat build_manifest ({flat_build_allocs:?})"
    );

    Ok(())
}
