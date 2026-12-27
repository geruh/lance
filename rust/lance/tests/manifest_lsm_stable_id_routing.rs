// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Regression tests for Manifest LSM cold stable-row-ID routing locality.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::rowids::{get_row_id_index, load_row_id_sequence, row_ids_to_row_addrs};
use lance::dataset::transaction::{Operation, Transaction, UpdateMode};
use lance::dataset::{CommitBuilder, UpdateBuilder, WriteMode, WriteParams};
use lance_core::Error;
use lance_io::storage::{
    BackendWrapper, CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    PaginatedListOptions, PaginatedListResult, Path, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, Result as OSResult, Storage as LanceObjectStore,
    StorageBackend as OSObjectStore, StorageParams,
};
use lance_table::format::manifest_lsm::LsmSuperblockLocation;
use lance_table::format::{Fragment, LsmDomain, RowIdMeta, pb};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmCommitDelta, LsmConfig, META_SB_DIR, build_lsm_commit_manifest,
    cutover_flat_to_lsm, make_remove_frag_action, make_replace_deletion_action,
    make_upsert_frag_action,
};
use lance_table::rowids::{RowIdSequence, write_row_ids};
use lance_table_runtime::{MissingRowPolicy, Table, TableView};
use prost::Message;
use uuid::Uuid;

#[derive(Debug, Default)]
struct CountingState {
    meta_gets: AtomicUsize,
    meta_get_ranges: AtomicUsize,
    meta_get_bytes: AtomicUsize,
    meta_get_paths: std::sync::Mutex<BTreeMap<String, usize>>,
}

impl CountingState {
    fn reset(&self) {
        self.meta_gets.store(0, Ordering::SeqCst);
        self.meta_get_ranges.store(0, Ordering::SeqCst);
        self.meta_get_bytes.store(0, Ordering::SeqCst);
        self.meta_get_paths.lock().unwrap().clear();
    }

    fn distinct_sst_paths(&self) -> usize {
        self.meta_get_paths
            .lock()
            .unwrap()
            .keys()
            .filter(|p| p.contains("/_meta/sst/"))
            .count()
    }

    fn total_sst_reads(&self) -> usize {
        self.meta_get_paths
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _)| p.contains("/_meta/sst/"))
            .map(|(_, c)| *c)
            .sum()
    }

    fn meta_get_bytes(&self) -> usize {
        self.meta_get_bytes.load(Ordering::SeqCst)
    }
}

#[derive(Debug)]
struct CountingStore {
    inner: Arc<dyn OSObjectStore>,
    state: Arc<CountingState>,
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
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OSResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> OSResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> OSResult<GetResult> {
        let s = location.as_ref();
        let has_range = options.range.is_some();
        let result = self.inner.get_opts(location, options).await?;
        if s.contains("/_meta/") {
            let bytes = if has_range {
                self.state.meta_get_ranges.fetch_add(1, Ordering::SeqCst);
                result.range.end.saturating_sub(result.range.start) as usize
            } else {
                self.state.meta_gets.fetch_add(1, Ordering::SeqCst);
                result.meta.size as usize
            };
            self.state.meta_get_bytes.fetch_add(bytes, Ordering::SeqCst);
            *self
                .state
                .meta_get_paths
                .lock()
                .unwrap()
                .entry(s.to_string())
                .or_default() += 1;
        }
        Ok(result)
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> OSResult<Vec<bytes::Bytes>> {
        let s = location.as_ref();
        let result = self.inner.get_ranges(location, ranges).await?;
        if s.contains("/_meta/") {
            self.state
                .meta_get_ranges
                .fetch_add(ranges.len(), Ordering::SeqCst);
            let bytes: usize = result.iter().map(|b| b.len()).sum();
            self.state.meta_get_bytes.fetch_add(bytes, Ordering::SeqCst);
            *self
                .state
                .meta_get_paths
                .lock()
                .unwrap()
                .entry(s.to_string())
                .or_default() += 1;
        }
        Ok(result)
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, OSResult<Path>>,
    ) -> futures::stream::BoxStream<'static, OSResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> futures::stream::BoxStream<'static, OSResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> OSResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> OSResult<PaginatedListResult> {
        self.inner.list_paginated(prefix, options).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, opts: CopyOptions) -> OSResult<()> {
        self.inner.copy_opts(from, to, opts).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, opts: RenameOptions) -> OSResult<()> {
        self.inner.rename_opts(from, to, opts).await
    }
}

#[derive(Debug)]
struct CountingWrapper {
    state: Arc<CountingState>,
}

impl BackendWrapper for CountingWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn OSObjectStore>,
    ) -> Arc<dyn OSObjectStore> {
        Arc::new(CountingStore {
            inner: original,
            state: Arc::clone(&self.state),
        })
    }
}

fn test_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
        Field::new("score", DataType::Int32, false),
    ]))
}

fn make_batch(start: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count).collect();
    let labels: Vec<String> = ids.iter().map(|i| format!("r-{i}")).collect();
    let scores: Vec<i32> = ids.iter().map(|i| i * 10).collect();
    RecordBatch::try_new(
        test_schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(labels)),
            Arc::new(Int32Array::from(scores)),
        ],
    )
    .unwrap()
}

fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos()
}

fn inline_row_ids(ids: impl IntoIterator<Item = u64>) -> RowIdMeta {
    let seq = RowIdSequence::try_from_iter(ids).unwrap();
    RowIdMeta::Inline(write_row_ids(&seq).into())
}

fn exact_row_id_bounds(min_row_id: u64, max_row_id: u64) -> pb::RowIdBounds {
    pb::RowIdBounds {
        min_row_id: Some(min_row_id),
        max_row_id: Some(max_row_id),
    }
}

fn exact_bounds_pair(bounds: Option<&pb::RowIdBounds>) -> Option<(u64, u64)> {
    let b = bounds?;
    Some((b.min_row_id?, b.max_row_id?))
}

fn is_empty_bounds(bounds: Option<&pb::RowIdBounds>) -> bool {
    matches!(
        bounds,
        Some(pb::RowIdBounds {
            min_row_id: None,
            max_row_id: None
        })
    )
}

fn is_unknown_bounds(bounds: Option<&pb::RowIdBounds>) -> bool {
    bounds.is_none()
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
        inline_micro_table_bytes: 1024 * 1024,
        inline_l0_bytes: 1024 * 1024,
        max_l0_entries: 64,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
}

fn full_drain_cfg() -> LsmConfig {
    LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..lsm_config_external()
    }
}

async fn write_dataset_with_cfg(
    uri: &str,
    batches: Vec<RecordBatch>,
    lsm_cfg: Option<LsmConfig>,
) -> Dataset {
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
    .unwrap();
    if let Some(cfg) = lsm_cfg {
        ds.upgrade_manifest_to_lsm(Some(cfg)).await.unwrap();
    }
    ds
}

async fn open_counted_dataset(uri: &str, state: &Arc<CountingState>) -> Dataset {
    let wrapper: Arc<dyn BackendWrapper> = Arc::new(CountingWrapper {
        state: Arc::clone(state),
    });
    let params = StorageParams {
        backend_wrappers: vec![wrapper],
        ..Default::default()
    };
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(lance::session::Session::default()))
        .with_store_params(params)
        .load()
        .await
        .unwrap()
}

async fn open_counted_table(uri: &str, state: &Arc<CountingState>) -> Table {
    let wrapper: Arc<dyn BackendWrapper> = Arc::new(CountingWrapper {
        state: Arc::clone(state),
    });
    lance_table_runtime::TableBuilder::from_uri(uri)
        .with_session(Arc::new(lance_table_runtime::TableSession::default()))
        .load()
        .await
        .unwrap()
        .with_backend_wrappers([wrapper])
}

async fn resolve_frag_by_id(ds: &Dataset, frag_id: u64) -> Fragment {
    TableView::from(ds)
        .resolve_fragments_by_ids(&[frag_id])
        .await
        .unwrap()[0]
        .clone()
        .unwrap()
}

async fn compact_frag_and_idx(ds: &mut Dataset) {
    let cfg = full_drain_cfg();
    let _ = ds
        .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
        .await
        .unwrap();
    let _ = ds
        .compact_metadata(LsmDomain::Idx, Some(cfg))
        .await
        .unwrap();
}

/// Produce a real spilled fragment delta `FragmentDeltaPackRef` via `build_lsm_commit_manifest`
/// with `inline_l0_bytes = 0` so tests reuse the production SST writer directly.
async fn build_spilled_frag_sst(
    ds: &Dataset,
    store: &Arc<LanceObjectStore>,
    base_path: &Path,
    actions: Vec<pb::FragmentDeltaAction>,
    next_row_id: u64,
    next_max_fragment_id: Option<u32>,
) -> pb::FragmentDeltaPackRef {
    let cfg = LsmConfig {
        inline_l0_bytes: 0,
        max_l0_entries: 64,
        ..lsm_config_external()
    };
    let mut frag_count_delta = 0i64;
    let mut total_rows_delta = 0i64;
    for act in &actions {
        match &act.action {
            Some(pb::fragment_delta_action::Action::UpsertFragment(f)) => {
                frag_count_delta += 1;
                total_rows_delta += f.physical_rows as i64;
            }
            Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
                frag_count_delta -= 1;
                total_rows_delta += act.visible_rows_delta;
            }
            _ => {}
        }
    }
    let delta = LsmCommitDelta {
        version: ds.manifest.version + 1,
        timestamp_nanos: now_nanos(),
        frag_actions: actions,
        frag_count_delta,
        total_rows_delta,
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id,
        next_row_id,
        next_max_allocated_field_id: ds.manifest.max_allocated_field_id,
        next_max_clustering_id: ds.manifest.max_clustering_id,
        transaction_file: None,
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    };
    let committed = build_lsm_commit_manifest(
        store,
        base_path,
        &ds.lsm_reader(),
        &ds.manifest,
        delta,
        &cfg,
    )
    .await
    .unwrap();
    match committed
        .manifest_lsm
        .unwrap()
        .fragment_l0_tail
        .pop()
        .unwrap()
        .payload
        .unwrap()
    {
        pb::fragment_l0_entry::Payload::SpilledPack(sst) => sst,
        other => panic!("expected SpilledPack, got {other:?}"),
    }
}

async fn expected_candidate_packs_and_leaves(ds: &Dataset, query: &[u64]) -> (usize, usize) {
    let loaded = ds.lsm_reader().load_superblock(&ds.manifest).await.unwrap();
    let frag_root = loaded.superblock.fragment_root.as_ref().unwrap();
    let frags = ds.resolve_fragments().await.unwrap();
    let next_row_id = ds.manifest.next_row_id;
    let mut q: Vec<u64> = query
        .iter()
        .copied()
        .filter(|&id| id < next_row_id)
        .collect();
    q.sort_unstable();
    q.dedup();
    if q.is_empty() {
        return (0, 0);
    }
    let mut frag_bounds = Vec::with_capacity(frags.len());
    for frag in frags.iter() {
        let seq = load_row_id_sequence(ds, frag).await.unwrap();
        let mut lo: Option<u64> = None;
        let mut hi: Option<u64> = None;
        for id in seq.iter() {
            lo = Some(lo.map_or(id, |m| m.min(id)));
            hi = Some(hi.map_or(id, |m| m.max(id)));
        }
        frag_bounds.push((frag.id, lo.zip(hi)));
    }
    let mut packs = BTreeSet::new();
    let mut leaves = 0usize;
    for leaf in &frag_root.l2_leaves {
        let mut leaf_lo: Option<u64> = None;
        let mut leaf_hi: Option<u64> = None;
        for &(fid, bounds) in &frag_bounds {
            if fid < leaf.min_fragment_id || fid > leaf.max_fragment_id {
                continue;
            }
            if let Some((lo, hi)) = bounds {
                leaf_lo = Some(leaf_lo.map_or(lo, |m| m.min(lo)));
                leaf_hi = Some(leaf_hi.map_or(hi, |m| m.max(hi)));
            }
        }
        if let (Some(lo), Some(hi)) = (leaf_lo, leaf_hi)
            && q.iter().any(|&id| id >= lo && id <= hi)
        {
            packs.insert(leaf.pack_index);
            leaves += 1;
        }
    }
    (packs.len(), leaves)
}

async fn write_raw_superblock(
    store: &Arc<LanceObjectStore>,
    base_path: &Path,
    sb: &pb::LsmSuperblock,
) -> pb::RelativeObjectRef {
    let bytes = sb.encode_to_vec();
    let file_size = bytes.len() as u64;
    let name = format!("{}.sb", Uuid::new_v4());
    let rel_path = format!("{META_SB_DIR}/{name}");
    let mut full_path = base_path.clone();
    full_path.extend(Path::parse(rel_path.as_str()).unwrap().parts());
    store.put(&full_path, &bytes).await.unwrap();
    pb::RelativeObjectRef {
        base_id: None,
        relative_path: rel_path,
        file_size_bytes: file_size,
    }
}

fn dataset_with_superblock(ds: &Dataset, sb_ref: pb::RelativeObjectRef) -> Dataset {
    let mut manifest = ds.manifest.as_ref().clone();
    let lsm = manifest.manifest_lsm.as_mut().unwrap();
    lsm.superblock = LsmSuperblockLocation::External(sb_ref);
    let mut out = ds.clone();
    out.manifest = Arc::new(manifest);
    out
}

fn assert_corrupt_manifest_lsm<T: std::fmt::Debug>(res: lance::Result<T>, context: &str) {
    match res {
        Err(Error::CorruptFile { path, source, .. }) => {
            assert!(
                path.as_ref().contains("manifest_lsm"),
                "{context}: expected manifest_lsm path, got {path} ({source})"
            );
        }
        other => panic!("{context}: expected CorruptFile(manifest_lsm), got {other:?}"),
    }
}

// Scenario 1: 4, 8, and 16 external SST packs — cold and warm, single-ID and batch.
#[rstest::rstest]
#[case::packs_4(64, 4)]
#[case::packs_8(128, 8)]
#[case::packs_16(256, 16)]
#[tokio::test]
async fn scenario_01_packs_4_8_16_cold_warm_single_and_batch(
    #[case] num_frags: i32,
    #[case] expected_total_packs: usize,
) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/packs-{num_frags}");
    let batches: Vec<_> = (0..num_frags).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;
    let loaded = ds.lsm_reader().load_superblock(&ds.manifest).await.unwrap();
    let frag_root = loaded.superblock.fragment_root.as_ref().unwrap();
    assert_eq!(frag_root.l2_packs.len(), expected_total_packs);
    drop(ds);

    let first_id = 0u64;
    let mid_id = (num_frags / 2 * 4) as u64;
    let last_id = (num_frags * 4 - 1) as u64;

    // Single-ID cold take_rows and row_ids_to_row_addrs for first, middle, and last pack.
    for target in [first_id, mid_id, last_id] {
        let state = Arc::new(CountingState::default());
        let cold = open_counted_dataset(&uri, &state).await;
        assert_eq!(state.distinct_sst_paths(), 0, "open must read 0 SSTs");
        let proj = cold.schema().project(&["id"]).unwrap();

        state.reset();
        let batch = cold.take_rows(&[target], proj).await.unwrap();
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[target as i32]
        );
        assert_eq!(state.distinct_sst_paths(), 1, "single take_rows pack count");
        assert_eq!(
            state.total_sst_reads(),
            1,
            "single take_rows leaf read count"
        );
        assert!(state.meta_get_bytes() > 0);
        drop(cold);

        let state = Arc::new(CountingState::default());
        let cold = open_counted_dataset(&uri, &state).await;
        state.reset();
        let addrs = row_ids_to_row_addrs(&cold, &[target]).await.unwrap();
        assert!(addrs[0].is_some());
        assert_eq!(
            state.distinct_sst_paths(),
            1,
            "single row_ids_to_row_addrs pack count"
        );
        assert_eq!(
            state.total_sst_reads(),
            1,
            "single row_ids_to_row_addrs leaf read count"
        );
        assert!(state.meta_get_bytes() > 0);
    }

    // Batch cold take_rows and row_ids_to_row_addrs touching 2 and 3 packs.
    let meta_ds = DatasetBuilder::from_uri(&uri)
        .with_session(Arc::new(lance::session::Session::default()))
        .load()
        .await
        .unwrap();
    for query in [vec![first_id, last_id], vec![first_id, mid_id, last_id]] {
        let (exp_packs, exp_leaves) = expected_candidate_packs_and_leaves(&meta_ds, &query).await;
        assert_eq!(exp_packs, query.len());
        assert_eq!(exp_leaves, query.len());

        let state = Arc::new(CountingState::default());
        let cold = open_counted_dataset(&uri, &state).await;
        let proj = cold.schema().project(&["id"]).unwrap();
        state.reset();
        let batch = cold.take_rows(&query, proj.clone()).await.unwrap();
        let got: Vec<i32> = batch["id"].as_primitive::<Int32Type>().values().to_vec();
        let exp: Vec<i32> = query.iter().map(|&id| id as i32).collect();
        assert_eq!(got, exp);
        assert_eq!(state.distinct_sst_paths(), exp_packs);
        assert_eq!(state.total_sst_reads(), exp_leaves);
        assert!(state.distinct_sst_paths() < expected_total_packs);

        // Cold batch row_ids_to_row_addrs on a separate cold handle.
        let state_a = Arc::new(CountingState::default());
        let cold_a = open_counted_dataset(&uri, &state_a).await;
        state_a.reset();
        let addrs = row_ids_to_row_addrs(&cold_a, &query).await.unwrap();
        assert!(addrs.iter().all(Option::is_some));
        assert_eq!(state_a.distinct_sst_paths(), exp_packs);
        assert_eq!(state_a.total_sst_reads(), exp_leaves);

        // Warm via full RowIdIndex -> 0 SST reads.
        let _ = get_row_id_index(&cold).await.unwrap().unwrap();
        state.reset();
        let warm_batch = cold.take_rows(&query, proj).await.unwrap();
        let warm_got: Vec<i32> = warm_batch["id"]
            .as_primitive::<Int32Type>()
            .values()
            .to_vec();
        assert_eq!(warm_got, exp);
        assert_eq!(state.distinct_sst_paths(), 0);
        let warm_addrs = row_ids_to_row_addrs(&cold, &query).await.unwrap();
        assert!(warm_addrs.iter().all(Option::is_some));
        assert_eq!(state.distinct_sst_paths(), 0);
    }
}

// Scenario 2: Deletions, holes (RangeWithHoles / RangeWithBitmap / non-monotonic / empty frag),
// missing IDs (< next_row_id and >= next_row_id), duplicate requested IDs preserving order.
#[tokio::test]
async fn scenario_02_deletions_holes_missing_and_duplicates() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let flat_uri = format!("{tmp}/flat-holes");
    let lsm_uri = format!("{tmp}/lsm-holes");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut flat = write_dataset_with_cfg(&flat_uri, batches.clone(), None).await;
    let mut lsm = write_dataset_with_cfg(&lsm_uri, batches, None).await;

    // - frag 0: RangeWithHoles (row IDs 0, 2, 3, 4; gap at 1 < next_row_id)
    // - frag 1: RangeWithBitmap (row IDs 10, 12, 13, 15)
    // - frag 2: Non-monotonic Array (row IDs 300, 18, 299, 19)
    let apply_crafted = |manifest: &mut lance_table::format::Manifest| {
        let frags = Arc::make_mut(&mut manifest.fragments);
        frags[0].row_id_meta = Some(inline_row_ids([0, 2, 3, 4]));
        frags[1].row_id_meta = Some(inline_row_ids([10, 12, 13, 15]));
        frags[2].row_id_meta = Some(inline_row_ids([300, 18, 299, 19]));
        for (idx, start) in [(3usize, 400u64), (4, 410), (5, 420)] {
            frags[idx].row_id_meta = Some(inline_row_ids(start..start + 4));
        }
        manifest.next_row_id = 500;
    };
    let mut flat_m = flat.manifest.as_ref().clone();
    apply_crafted(&mut flat_m);
    flat.manifest = Arc::new(flat_m);

    let mut lsm_m = lsm.manifest.as_ref().clone();
    apply_crafted(&mut lsm_m);
    let store = lsm.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&lsm_uri).await.unwrap();
    let lsm_cutover = cutover_flat_to_lsm(
        &store,
        &base_path,
        &lsm_m,
        &[],
        lsm_m.version + 1,
        2,
        &lsm_config_external(),
    )
    .await
    .unwrap();
    lsm.manifest = Arc::new(lsm_cutover);

    // Empty fragment inline row_id_meta produces absent row_id_bounds.
    let mut empty_frag = resolve_frag_by_id(&lsm, 6).await;
    empty_frag.physical_rows = Some(0);
    empty_frag.row_id_meta = Some(inline_row_ids(std::iter::empty()));
    let empty_action = make_upsert_frag_action(None, &empty_frag).unwrap();
    let empty_sst =
        build_spilled_frag_sst(&lsm, &store, &base_path, vec![empty_action], 500, None).await;
    assert!(is_empty_bounds(empty_sst.row_id_bounds.as_ref()));

    // Query includes hits across all 3 segment variants, gaps < next_row_id (1, 11, 14, 200),
    // missing >= next_row_id (999_999), and duplicates preserving order & multiplicity.
    let query = vec![
        300u64, 0, 1, 10, 300, 11, 15, 0, 18, 299, 200, 999_999, 19, 10,
    ];
    let proj = lsm.schema().project(&["id"]).unwrap();
    let flat_ids = flat.take_rows(&query, proj.clone()).await.unwrap()["id"]
        .as_primitive::<Int32Type>()
        .values()
        .to_vec();
    let lsm_ids = lsm.take_rows(&query, proj.clone()).await.unwrap()["id"]
        .as_primitive::<Int32Type>()
        .values()
        .to_vec();
    assert_eq!(lsm_ids, flat_ids);
    assert_eq!(
        row_ids_to_row_addrs(&lsm, &query).await.unwrap(),
        row_ids_to_row_addrs(&flat, &query).await.unwrap()
    );

    // MissingRowPolicy::Error rejects gap < next_row_id and >= next_row_id.
    for missing in [1u64, 14, 999_999] {
        let err = Arc::new(lsm.clone())
            .take_builder(&[0, missing], proj.clone())
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Error)
            .execute()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("deleted or unknown"),
            "{missing}: {err}"
        );
    }
}

// Scenario 3: Updates, RewriteColumns, row rewrites, data compaction, L0->L1 and L1->L2 compaction.
#[tokio::test]
async fn scenario_03_updates_rewrite_columns_and_compaction() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let flat_uri = format!("{tmp}/flat-s3");
    let lsm_uri = format!("{tmp}/lsm-s3");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let flat_base = write_dataset_with_cfg(&flat_uri, batches.clone(), None).await;
    let lsm_base = write_dataset_with_cfg(&lsm_uri, batches, None).await;

    // Row rewrite via UpdateBuilder (moves IDs 0, 1, 4, 5 into newly appended high frag_id).
    let flat = UpdateBuilder::new(Arc::new(flat_base))
        .update_where("id IN (0, 1, 4, 5)")
        .unwrap()
        .set("label", "'rewritten'")
        .unwrap()
        .build()
        .unwrap()
        .execute()
        .await
        .unwrap()
        .new_dataset;
    let lsm = UpdateBuilder::new(Arc::new(lsm_base))
        .update_where("id IN (0, 1, 4, 5)")
        .unwrap()
        .set("label", "'rewritten'")
        .unwrap()
        .build()
        .unwrap()
        .execute()
        .await
        .unwrap()
        .new_dataset;

    let mut flat = Arc::try_unwrap(flat).unwrap_or_else(|a| (*a).clone());
    let mut lsm = Arc::try_unwrap(lsm).unwrap_or_else(|a| (*a).clone());
    let small_l0_cfg = LsmConfig {
        max_l0_entries: 2,
        max_l1_runs: 4,
        ..lsm_config_external()
    };
    lsm.upgrade_manifest_to_lsm(Some(small_l0_cfg.clone()))
        .await
        .unwrap();

    // Direct RewriteColumns transaction on frag 2 (ids 8..12) on both Flat and LSM.
    let rewrite_op = |frag: Fragment| Operation::Update {
        removed_fragment_ids: vec![],
        updated_fragments: vec![frag],
        new_fragments: vec![],
        fields_modified: vec![2],
        mem_wal_dir_id: None,
        compacted_sstables: vec![],
        fields_for_preserving_frag_bitmap: vec![],
        update_mode: Some(UpdateMode::RewriteColumns),
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    let flat_frag2 = resolve_frag_by_id(&flat, 2).await;
    let lsm_frag2 = resolve_frag_by_id(&lsm, 2).await;
    let tx_flat = Transaction::new(flat.manifest.version, rewrite_op(flat_frag2), None);
    let tx_lsm = Transaction::new(lsm.manifest.version, rewrite_op(lsm_frag2), None);
    flat = CommitBuilder::new(Arc::new(flat))
        .execute(tx_flat)
        .await
        .unwrap();
    lsm = CommitBuilder::new(Arc::new(lsm))
        .execute(tx_lsm)
        .await
        .unwrap();

    // Trigger L0 -> L1 compaction (CompactionPolicy::Default with small max_l0_entries).
    lsm.delete("id IN (12, 13)").await.unwrap();
    flat.delete("id IN (12, 13)").await.unwrap();
    lsm.delete("id IN (14, 15)").await.unwrap();
    flat.delete("id IN (14, 15)").await.unwrap();
    let _ = lsm
        .compact_metadata(LsmDomain::Frag, Some(small_l0_cfg))
        .await
        .unwrap();

    let query = vec![0u64, 1, 2, 4, 8, 12, 14, 255, 999_999];
    let proj = lsm.schema().project(&["id", "label", "score"]).unwrap();
    let state = Arc::new(CountingState::default());
    let cold_l1 = open_counted_dataset(&lsm_uri, &state).await;
    state.reset();
    let got_l1 = cold_l1.take_rows(&query, proj.clone()).await.unwrap();
    let exp_l1 = flat.take_rows(&query, proj.clone()).await.unwrap();
    assert_eq!(got_l1, exp_l1);
    assert_eq!(
        row_ids_to_row_addrs(&cold_l1, &query).await.unwrap(),
        row_ids_to_row_addrs(&flat, &query).await.unwrap()
    );
    drop(cold_l1);

    // Data compaction + L1 -> L2 FullDrain metadata compaction.
    let opts = CompactionOptions {
        target_rows_per_fragment: 16,
        ..Default::default()
    };
    compact_files(&mut flat, opts.clone(), None).await.unwrap();
    compact_files(&mut lsm, opts, None).await.unwrap();
    compact_frag_and_idx(&mut lsm).await;

    let state = Arc::new(CountingState::default());
    let cold_l2 = open_counted_dataset(&lsm_uri, &state).await;
    state.reset();
    let got_l2 = cold_l2.take_rows(&query, proj.clone()).await.unwrap();
    let exp_l2 = flat.take_rows(&query, proj).await.unwrap();
    assert_eq!(got_l2, exp_l2);
    let (exp_packs, _) = expected_candidate_packs_and_leaves(&cold_l2, &query).await;
    assert_eq!(state.distinct_sst_paths(), exp_packs);
}

// Scenario 4: Dirty L0 tail (inline + spilled) and L1 delta runs overlaying L2 base packs,
// covering ReplaceDeletionFile, RemoveFragment, AddDataFiles, PatchFragment, and Upsert*.
#[tokio::test]
async fn scenario_04_dirty_l0_inline_spilled_and_l1_delta_overlays() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/overlay");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;

    let store = ds.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&uri).await.unwrap();
    let orig_frags = ds.resolve_fragments().await.unwrap();
    let f0 = orig_frags[0].clone(); // ids 0..4
    let f1 = orig_frags[1].clone(); // ids 4..8
    let f2 = orig_frags[2].clone(); // ids 8..12
    let f63 = orig_frags[63].clone(); // ids 252..256

    // Write a real deletion file on f0 deleting local row 0 (stable row_id 0).
    let mut del_ds = ds.clone();
    del_ds.delete("id = 0").await.unwrap();
    let f0_deleted = resolve_frag_by_id(&del_ds, 0).await;
    let del_file = f0_deleted.deletion_file.clone().unwrap();

    // L1 delta run:
    // - RemoveFragment on f1 (ids 4..8 vanish)
    // - UpsertFragment on new frag 200 carrying row_ids [500, 501, 502, 503] reusing f0's file
    let mut f200 = f0.clone();
    f200.id = 200;
    f200.row_id_meta = Some(inline_row_ids(500..504));
    let l1_actions = vec![
        make_remove_frag_action(&f1).unwrap(),
        make_upsert_frag_action(None, &f200).unwrap(),
    ];
    let l1_sst = build_spilled_frag_sst(&ds, &store, &base_path, l1_actions, 700, Some(201)).await;

    // Spilled L0 SST:
    // - ReplaceDeletionFile on f0 (no row-ID bounds on this action!)
    let l0_spilled_actions = vec![make_replace_deletion_action(&f0, Some(&del_file)).unwrap()];
    let l0_sst =
        build_spilled_frag_sst(&ds, &store, &base_path, l0_spilled_actions, 700, Some(201)).await;
    assert!(is_empty_bounds(l0_sst.row_id_bounds.as_ref()));

    // Inline L0 delta:
    // - ReplaceDeletionFile on f2 (clearing deletion file)
    // - UpsertFragment on new frag 201 carrying row_id 600..604 reusing f63's file
    let mut f201 = f63.clone();
    f201.id = 201;
    f201.row_id_meta = Some(inline_row_ids(600..604));
    let inline_delta = pb::FragmentL0InlineDelta {
        actions: vec![
            make_replace_deletion_action(&f2, None).unwrap(),
            make_upsert_frag_action(None, &f201).unwrap(),
        ],
    };

    // Assemble superblock with L1 run and manifest with spilled + inline L0 tail.
    let mut sb = ds
        .lsm_reader()
        .load_superblock(&ds.manifest)
        .await
        .unwrap()
        .superblock;
    let frag_root = sb.fragment_root.as_mut().unwrap();
    frag_root.materialized_seq = ds.manifest.version + 1;
    frag_root.l1_runs.push(pb::FragmentL1Run {
        min_seq: ds.manifest.version + 1,
        max_seq: ds.manifest.version + 1,
        partitions: vec![l1_sst],
    });
    let sb_ref = write_raw_superblock(&store, &base_path, &sb).await;
    let mut manifest = ds.manifest.as_ref().clone();
    manifest.version += 3;
    manifest.max_fragment_id = Some(201);
    manifest.next_row_id = 700;
    let lsm = manifest.manifest_lsm.as_mut().unwrap();
    lsm.superblock = LsmSuperblockLocation::External(sb_ref);
    lsm.fragment_l0_tail.push(pb::FragmentL0Entry {
        seq: manifest.version - 1,
        payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(l0_sst)),
    });
    lsm.fragment_l0_tail.push(pb::FragmentL0Entry {
        seq: manifest.version,
        payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(inline_delta)),
    });

    let state = Arc::new(CountingState::default());
    let mut overlaid = open_counted_dataset(&uri, &state).await;
    overlaid.manifest = Arc::new(manifest);

    // Row 0 deleted by spilled L0 ReplaceDeletionFile; rows 4..8 removed by L1 RemoveFragment;
    // row 1 still live in L2 f0; row 8 still live in L2 f2; row 500 live in L1 f200; row 600 live in inline L0 f201.
    let query = vec![0u64, 1, 4, 8, 500, 600];
    state.reset();
    let addrs = row_ids_to_row_addrs(&overlaid, &query).await.unwrap();
    assert!(
        addrs[0].is_none(),
        "row 0 must be deleted via spilled L0 ReplaceDeletionFile"
    );
    assert_eq!(addrs[1].map(|a| a >> 32), Some(0));
    assert!(
        addrs[2].is_none(),
        "row 4 must be removed via L1 RemoveFragment"
    );
    assert_eq!(addrs[3].map(|a| a >> 32), Some(2));
    assert_eq!(addrs[4].map(|a| a >> 32), Some(200));
    assert_eq!(addrs[5].map(|a| a >> 32), Some(201));

    let proj = overlaid.schema().project(&["id"]).unwrap();
    let batch = overlaid.take_rows(&[1, 8, 500, 600], proj).await.unwrap();
    assert_eq!(batch.num_rows(), 4);

    // Untouched L2 packs (packs 1, 2, 3) must be skipped when querying only row 1 (pack 0).
    state.reset();
    let addrs_p0 = row_ids_to_row_addrs(&overlaid, &[1]).await.unwrap();
    assert_eq!(addrs_p0[0].map(|a| a >> 32), Some(0));
    let sst_hits = state.distinct_sst_paths();
    assert!(
        sst_hits < 4,
        "expected untouched L2 packs skipped, got {sst_hits}"
    );
}

// Scenario 5: Duplicate live row IDs across distinct SST packs (L2+L2, L2+L1, L2+L0).
#[tokio::test]
async fn scenario_05_duplicate_live_row_ids_across_sst_packs_rejected() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/dup-cross-level");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, None).await;

    // 5a: L2 + L2 duplicate (frag 0 in pack 0 and frag 48 in pack 3 both claim row IDs 0..4).
    let mut dup_m = ds.manifest.as_ref().clone();
    let meta0 = dup_m.fragments[0].row_id_meta.clone();
    Arc::make_mut(&mut dup_m.fragments)[48].row_id_meta = meta0.clone();
    let store = ds.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&uri).await.unwrap();
    let dup_l2_manifest = cutover_flat_to_lsm(
        &store,
        &base_path,
        &dup_m,
        &[],
        dup_m.version + 1,
        2,
        &lsm_config_external(),
    )
    .await
    .unwrap();
    let mut dup_l2 = ds.clone();
    dup_l2.manifest = Arc::new(dup_l2_manifest);
    let proj = dup_l2.schema().project(&["id"]).unwrap();
    assert!(
        dup_l2
            .take_rows(&[0], proj.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("live in multiple fragments")
    );
    assert!(
        row_ids_to_row_addrs(&dup_l2, &[0])
            .await
            .unwrap_err()
            .to_string()
            .contains("live in multiple fragments")
    );
    assert!(
        dup_l2
            .validate()
            .await
            .unwrap_err()
            .to_string()
            .contains("live in both")
    );

    // Clean external LSM base for L2+L1 and L2+L0 tests.
    ds.upgrade_manifest_to_lsm(Some(lsm_config_external()))
        .await
        .unwrap();
    compact_frag_and_idx(&mut ds).await;
    let f0 = resolve_frag_by_id(&ds, 0).await;
    let mut dup_frag = f0.clone();
    dup_frag.id = 200;
    dup_frag.row_id_meta = meta0;
    let dup_sst = build_spilled_frag_sst(
        &ds,
        &store,
        &base_path,
        vec![make_upsert_frag_action(None, &dup_frag).unwrap()],
        ds.manifest.next_row_id,
        Some(201),
    )
    .await;

    // 5b: L2 + L1 duplicate.
    let mut sb = ds
        .lsm_reader()
        .load_superblock(&ds.manifest)
        .await
        .unwrap()
        .superblock;
    let l1_seq = ds.manifest.version + 1;
    let frag_root = sb.fragment_root.as_mut().unwrap();
    frag_root.materialized_seq = l1_seq;
    frag_root.l1_runs.push(pb::FragmentL1Run {
        min_seq: l1_seq,
        max_seq: l1_seq,
        partitions: vec![dup_sst.clone()],
    });
    let mut live_bm = lance_table::io::manifest_lsm::decode_roaring_bitmap_strict(
        &frag_root.live_fragment_ids,
        "live_fragment_ids",
    )
    .unwrap();
    live_bm.insert(200);
    frag_root.live_fragment_ids =
        lance_table::io::manifest_lsm::encode_roaring_bitmap(&live_bm).unwrap();
    let sb_ref = write_raw_superblock(&store, &base_path, &sb).await;
    let mut dup_l1 = dataset_with_superblock(&ds, sb_ref);
    {
        let m = Arc::make_mut(&mut dup_l1.manifest);
        m.version = l1_seq;
        m.max_fragment_id = Some(200);
        let lsm = m.manifest_lsm.as_mut().unwrap();
        lsm.total_fragments += 1;
        lsm.total_rows += 4;
        lsm.visible_rows += 4;
    }
    assert!(
        dup_l1
            .take_rows(&[0], proj.clone())
            .await
            .unwrap_err()
            .to_string()
            .contains("live in multiple fragments")
    );
    assert!(
        row_ids_to_row_addrs(&dup_l1, &[0])
            .await
            .unwrap_err()
            .to_string()
            .contains("live in multiple fragments")
    );
    assert!(
        dup_l1
            .validate()
            .await
            .unwrap_err()
            .to_string()
            .contains("live in both")
    );

    // 5c: L2 + spilled L0 duplicate.
    let mut m_l0 = ds.manifest.as_ref().clone();
    m_l0.version += 1;
    m_l0.max_fragment_id = Some(200);
    {
        let lsm = m_l0.manifest_lsm.as_mut().unwrap();
        lsm.total_fragments += 1;
        lsm.total_rows += 4;
        lsm.visible_rows += 4;
        lsm.fragment_l0_tail.push(pb::FragmentL0Entry {
            seq: m_l0.version,
            payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(dup_sst)),
        });
    }
    let mut dup_l0 = ds.clone();
    dup_l0.manifest = Arc::new(m_l0);
    assert!(
        dup_l0
            .take_rows(&[0], proj)
            .await
            .unwrap_err()
            .to_string()
            .contains("live in multiple fragments")
    );
    assert!(
        row_ids_to_row_addrs(&dup_l0, &[0])
            .await
            .unwrap_err()
            .to_string()
            .contains("live in multiple fragments")
    );
    assert!(
        dup_l0
            .validate()
            .await
            .unwrap_err()
            .to_string()
            .contains("live in both")
    );
}

// Scenario 6: Spilled RowIdMeta::Column and row_id_meta = None conservative fallback.
#[tokio::test]
async fn scenario_06_spilled_column_and_none_row_id_meta_fallback() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri_col = format!("{tmp}/col-meta");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri_col, batches.clone(), None).await;
    let store = ds.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&uri_col).await.unwrap();

    // Mark frag 48 (pack 3) as spilled RowIdMeta::Column -> bounds must become Unknown.
    let mut col_manifest = ds.manifest.as_ref().clone();
    Arc::make_mut(&mut col_manifest.fragments)[48].row_id_meta = Some(RowIdMeta::Column);
    let col_lsm_m = cutover_flat_to_lsm(
        &store,
        &base_path,
        &col_manifest,
        &[],
        col_manifest.version + 1,
        2,
        &lsm_config_external(),
    )
    .await
    .unwrap();
    ds.manifest = Arc::new(col_lsm_m);
    let sb = ds
        .lsm_reader()
        .load_superblock(&ds.manifest)
        .await
        .unwrap()
        .superblock;
    let p3_unknown = sb
        .fragment_root
        .as_ref()
        .unwrap()
        .l2_leaves
        .iter()
        .filter(|l| l.pack_index == 3)
        .any(|l| is_unknown_bounds(l.row_id_bounds.as_ref()));
    assert!(p3_unknown);
    // Lookup must conservatively include unknown pack 3 (and fail reading missing _rowid column
    // rather than silently skipping pack 3).
    let err = row_ids_to_row_addrs(&ds, &[0, 193]).await;
    assert!(
        err.is_err(),
        "unknown RowIdMeta::Column pack must not be skipped"
    );

    // row_id_meta = None marks pack/leaf unknown and triggers conservative fallback.
    let uri_none = format!("{tmp}/none-meta");
    let mut ds_none = write_dataset_with_cfg(&uri_none, batches, None).await;
    let store_none = ds_none.storage(None).await.unwrap();
    let (_, base_none) = LanceObjectStore::from_uri(&uri_none).await.unwrap();
    let mut none_manifest = ds_none.manifest.as_ref().clone();
    Arc::make_mut(&mut none_manifest.fragments)[32].row_id_meta = None;
    let none_lsm_m = cutover_flat_to_lsm(
        &store_none,
        &base_none,
        &none_manifest,
        &[],
        none_manifest.version + 1,
        2,
        &lsm_config_external(),
    )
    .await
    .unwrap();
    ds_none.manifest = Arc::new(none_lsm_m);
    let sb_none = ds_none
        .lsm_reader()
        .load_superblock(&ds_none.manifest)
        .await
        .unwrap()
        .superblock;
    let p2_unknown = sb_none
        .fragment_root
        .as_ref()
        .unwrap()
        .l2_leaves
        .iter()
        .filter(|l| l.pack_index == 2)
        .any(|l| is_unknown_bounds(l.row_id_bounds.as_ref()));
    assert!(p2_unknown);
    let err = row_ids_to_row_addrs(&ds_none, &[0, 128]).await;
    assert!(
        err.is_err(),
        "fragment with row_id_meta=None must not silently drop"
    );
}

struct CorruptBoundsFixture {
    _tmp: lance_core::utils::tempfile::TempStrDir,
    uri: String,
    ds: Dataset,
    store: Arc<LanceObjectStore>,
    base_path: Path,
    valid_sb: pb::LsmSuperblock,
    proj: lance_core::datatypes::Schema,
}

async fn setup_corrupt_bounds_fixture(tag: &str) -> CorruptBoundsFixture {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/{tag}");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;
    let store = ds.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&uri).await.unwrap();
    let valid_sb = ds
        .lsm_reader()
        .load_superblock(&ds.manifest)
        .await
        .unwrap()
        .superblock;
    let proj = ds.schema().project(&["id"]).unwrap();
    CorruptBoundsFixture {
        _tmp: tmp,
        uri,
        ds,
        store,
        base_path,
        valid_sb,
        proj,
    }
}

fn stale_l2_leaf0_superblock(valid_sb: &pb::LsmSuperblock) -> pb::LsmSuperblock {
    let mut stale_sb = valid_sb.clone();
    let root = stale_sb.fragment_root.as_mut().unwrap();
    assert_eq!(
        exact_bounds_pair(root.l2_leaves[0].row_id_bounds.as_ref()),
        Some((0, 15))
    );
    root.l2_leaves[0].row_id_bounds = Some(exact_row_id_bounds(0, 10));
    stale_sb
}

async fn build_spilled_f200_sst(
    ds: &Dataset,
    store: &Arc<LanceObjectStore>,
    base_path: &Path,
) -> pb::FragmentDeltaPackRef {
    let f0 = resolve_frag_by_id(ds, 0).await;
    let mut f200 = f0.clone();
    f200.id = 200;
    f200.row_id_meta = Some(inline_row_ids(500..504));
    let sst = build_spilled_frag_sst(
        ds,
        store,
        base_path,
        vec![make_upsert_frag_action(None, &f200).unwrap()],
        600,
        Some(201),
    )
    .await;
    assert_eq!(
        exact_bounds_pair(sst.row_id_bounds.as_ref()),
        Some((500, 503))
    );
    sst
}

fn dataset_with_spilled_l0(ds: &Dataset, sst: pb::FragmentDeltaPackRef) -> Dataset {
    let mut m = ds.manifest.as_ref().clone();
    m.version += 1;
    m.next_row_id = 600;
    m.manifest_lsm
        .as_mut()
        .unwrap()
        .fragment_l0_tail
        .push(pb::FragmentL0Entry {
            seq: m.version,
            payload: Some(pb::fragment_l0_entry::Payload::SpilledPack(sst)),
        });
    let mut out = ds.clone();
    out.manifest = Arc::new(m);
    out
}

async fn dataset_with_l1_sst(
    ds: &Dataset,
    store: &Arc<LanceObjectStore>,
    base_path: &Path,
    valid_sb: &pb::LsmSuperblock,
    sst: pb::FragmentDeltaPackRef,
) -> Dataset {
    let mut sb = valid_sb.clone();
    let l1_seq = ds.manifest.version + 1;
    let root = sb.fragment_root.as_mut().unwrap();
    root.materialized_seq = l1_seq;
    root.l1_runs.push(pb::FragmentL1Run {
        min_seq: l1_seq,
        max_seq: l1_seq,
        partitions: vec![sst],
    });
    let sb_ref = write_raw_superblock(store, base_path, &sb).await;
    let mut out = dataset_with_superblock(ds, sb_ref);
    let mut m = out.manifest.as_ref().clone();
    m.version = l1_seq;
    m.next_row_id = 600;
    out.manifest = Arc::new(m);
    out
}

// Scenario 7: Corrupted, stale, inverted, and half-populated row-ID bounds fail closed.
#[tokio::test]
async fn scenario_07_corrupted_bounds_fail_closed() {
    let fx = setup_corrupt_bounds_fixture("corrupt-bounds").await;

    // 7a: Superblock validation errors on leaf RowIdBounds.
    type SuperblockMutator = Box<dyn FnOnce(&mut pb::LsmSuperblock)>;
    let cases: Vec<(&str, SuperblockMutator)> = vec![
        (
            "leaf_min_only",
            Box::new(|sb| {
                let l = &mut sb.fragment_root.as_mut().unwrap().l2_leaves[0];
                l.row_id_bounds = Some(pb::RowIdBounds {
                    min_row_id: Some(0),
                    max_row_id: None,
                });
            }),
        ),
        (
            "leaf_max_only",
            Box::new(|sb| {
                let l = &mut sb.fragment_root.as_mut().unwrap().l2_leaves[0];
                l.row_id_bounds = Some(pb::RowIdBounds {
                    min_row_id: None,
                    max_row_id: Some(10),
                });
            }),
        ),
        (
            "leaf_inverted",
            Box::new(|sb| {
                let l = &mut sb.fragment_root.as_mut().unwrap().l2_leaves[0];
                l.row_id_bounds = Some(exact_row_id_bounds(50, 5));
            }),
        ),
    ];
    for (name, mutate) in cases {
        let mut bad_sb = fx.valid_sb.clone();
        mutate(&mut bad_sb);
        let sb_ref = write_raw_superblock(&fx.store, &fx.base_path, &bad_sb).await;
        let bad_ds = dataset_with_superblock(&fx.ds, sb_ref);
        assert_corrupt_manifest_lsm(bad_ds.take_rows(&[0], fx.proj.clone()).await, name);
    }

    // 7b: Consistent pack+leaf superblock bounds narrower than on-disk L2 leaf fragment bounds.
    let stale_sb = stale_l2_leaf0_superblock(&fx.valid_sb);
    let stale_ref = write_raw_superblock(&fx.store, &fx.base_path, &stale_sb).await;
    let stale_ds = dataset_with_superblock(&fx.ds, stale_ref);
    assert_corrupt_manifest_lsm(
        stale_ds.take_rows(&[0], fx.proj.clone()).await,
        "stale_l2_leaf_bounds",
    );

    // 7c: Delta SST bounds narrower than actual UpsertFragment bounds.
    let mut bad_sst = build_spilled_f200_sst(&fx.ds, &fx.store, &fx.base_path).await;
    bad_sst.row_id_bounds = Some(exact_row_id_bounds(500, 501));
    let bad_delta_ds = dataset_with_spilled_l0(&fx.ds, bad_sst);
    assert_corrupt_manifest_lsm(
        bad_delta_ds.take_rows(&[500], fx.proj).await,
        "stale_delta_sst_bounds",
    );
}

#[tokio::test]
async fn genuine_intra_pack_gap_returns_empty() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/genuine-intra-pack-gap");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let ds = write_dataset_with_cfg(&uri, batches, None).await;
    let store = ds.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&uri).await.unwrap();

    // Shift fragments 4..64 row IDs up by +100 so pack 0 spans [0, 163] with a genuine
    // intra-pack hole between leaf 0 ([0, 15]) and leaf 1 ([116, 131]).
    let mut manifest = ds.manifest.as_ref().clone();
    for frag in Arc::make_mut(&mut manifest.fragments).iter_mut().skip(4) {
        let start = frag.id * 4 + 100;
        frag.row_id_meta = Some(inline_row_ids(start..start + 4));
    }
    manifest.next_row_id += 100;
    let lsm_m = cutover_flat_to_lsm(
        &store,
        &base_path,
        &manifest,
        &[],
        manifest.version + 1,
        2,
        &lsm_config_external(),
    )
    .await
    .unwrap();
    let lsm_m = Arc::new(lsm_m);
    let sb = ds
        .lsm_reader()
        .load_superblock(&lsm_m)
        .await
        .unwrap()
        .superblock;
    let root = sb.fragment_root.as_ref().unwrap();
    assert_eq!(
        exact_bounds_pair(root.l2_leaves[0].row_id_bounds.as_ref()),
        Some((0, 15))
    );
    assert_eq!(
        exact_bounds_pair(root.l2_leaves[1].row_id_bounds.as_ref()),
        Some((116, 131))
    );

    let state = Arc::new(CountingState::default());
    let mut gap_ds = open_counted_dataset(&uri, &state).await;
    gap_ds.manifest = lsm_m;
    let proj = gap_ds.schema().project(&["id"]).unwrap();

    state.reset();
    let batch = gap_ds.take_rows(&[50], proj.clone()).await.unwrap();
    assert_eq!(batch.num_rows(), 0);
    assert_eq!(state.distinct_sst_paths(), 0);

    state.reset();
    let addrs = row_ids_to_row_addrs(&gap_ds, &[50]).await.unwrap();
    assert_eq!(addrs, vec![None]);
    assert_eq!(state.total_sst_reads(), 0);
}

// Scenario 8: Historical pinned reads, restore, shallow_clone (base_id inheritance), concurrent writers.
#[tokio::test]
async fn scenario_08_history_restore_shallow_clone_and_concurrent_writers() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/hist-src");
    let clone_uri = format!("{tmp}/hist-clone");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;
    let v1 = ds.version().version;

    ds.delete("id IN (0, 128, 255)").await.unwrap();
    compact_frag_and_idx(&mut ds).await;
    let v2 = ds.version().version;

    // Historical pinned read at v1 still sees deleted rows with 1-pack locality.
    let state = Arc::new(CountingState::default());
    let wrapper: Arc<dyn BackendWrapper> = Arc::new(CountingWrapper {
        state: Arc::clone(&state),
    });
    let hist = DatasetBuilder::from_uri(&uri)
        .with_version(v1)
        .with_session(Arc::new(lance::session::Session::default()))
        .with_store_params(StorageParams {
            backend_wrappers: vec![wrapper],
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    let proj = hist.schema().project(&["id"]).unwrap();
    state.reset();
    let b1 = hist.take_rows(&[0], proj.clone()).await.unwrap();
    assert_eq!(b1["id"].as_primitive::<Int32Type>().values().as_ref(), &[0]);
    assert_eq!(state.distinct_sst_paths(), 1);
    let b2 = hist.take_rows(&[128, 255], proj.clone()).await.unwrap();
    assert_eq!(
        b2["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[128, 255]
    );

    // Shallow clone inherits base_id; clone writes + deletes preserve routing & values.
    let mut cloned = ds.shallow_clone(&clone_uri, v2, None).await.unwrap();
    cloned.delete("id = 1").await.unwrap();
    let reader = RecordBatchIterator::new(vec![Ok(make_batch(256, 4))], test_schema());
    cloned.append(reader, None).await.unwrap();
    drop(cloned);
    let state_c = Arc::new(CountingState::default());
    let cold_clone = open_counted_dataset(&clone_uri, &state_c).await;
    state_c.reset();
    let c_batch = cold_clone
        .take_rows(&[0, 1, 2, 128, 258], proj.clone())
        .await
        .unwrap();
    assert_eq!(
        c_batch["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[2, 258]
    );
    assert_eq!(
        row_ids_to_row_addrs(&cold_clone, &[0, 1, 2, 128, 258])
            .await
            .unwrap()
            .iter()
            .filter(|a| a.is_some())
            .count(),
        2
    );

    // Restore source back to v1 -> rows 0, 128, 255 live again!
    let mut restorable = ds.checkout_version(v1).await.unwrap();
    restorable.restore().await.unwrap();
    drop(restorable);
    let state_r = Arc::new(CountingState::default());
    let restored = open_counted_dataset(&uri, &state_r).await;
    state_r.reset();
    let r_batch = restored.take_rows(&[0], proj.clone()).await.unwrap();
    assert_eq!(
        r_batch["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[0]
    );
    let restored_is_external = restored
        .manifest
        .manifest_lsm
        .as_ref()
        .is_some_and(|lsm| matches!(lsm.superblock, LsmSuperblockLocation::External(_)));
    if restored_is_external {
        assert_eq!(state_r.distinct_sst_paths(), 1);
    } else {
        assert_eq!(state_r.distinct_sst_paths(), 0);
    }
    let r_all = restored
        .take_rows(&[0, 128, 255], proj.clone())
        .await
        .unwrap();
    assert_eq!(
        r_all["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[0, 128, 255]
    );

    // Concurrent writers committing appends on external LSM.
    let uri_a = uri.clone();
    let uri_b = uri.clone();
    let (res_a, res_b) = tokio::join!(
        async move {
            let mut d = DatasetBuilder::from_uri(&uri_a).load().await.unwrap();
            let r = RecordBatchIterator::new(vec![Ok(make_batch(300, 4))], test_schema());
            d.append(r, None).await
        },
        async move {
            let mut d = DatasetBuilder::from_uri(&uri_b).load().await.unwrap();
            let r = RecordBatchIterator::new(vec![Ok(make_batch(304, 4))], test_schema());
            d.append(r, None).await
        }
    );
    res_a.unwrap();
    res_b.unwrap();
    let latest = DatasetBuilder::from_uri(&uri).load().await.unwrap();
    let got = latest
        .take_rows(&[0, 256, 259, 260, 263], proj)
        .await
        .unwrap();
    assert_eq!(got.num_rows(), 5);
}

// Scenario 9: Differential oracle comparing Flat vs inline LSM vs external LSM across all APIs.
#[tokio::test]
async fn scenario_09_differential_oracle_flat_vs_inline_vs_external() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let flat_uri = format!("{tmp}/ora-flat");
    let inline_uri = format!("{tmp}/ora-inline");
    let ext_uri = format!("{tmp}/ora-ext");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();

    let mut flat = write_dataset_with_cfg(&flat_uri, batches.clone(), None).await;
    let mut inline =
        write_dataset_with_cfg(&inline_uri, batches.clone(), Some(lsm_config_inline())).await;
    let mut ext = write_dataset_with_cfg(&ext_uri, batches, Some(lsm_config_external())).await;

    for ds in [&mut flat, &mut inline, &mut ext] {
        ds.delete("id IN (1, 17, 128, 250)").await.unwrap();
        let r = RecordBatchIterator::new(vec![Ok(make_batch(256, 8))], test_schema());
        ds.append(r, None).await.unwrap();
    }
    compact_frag_and_idx(&mut ext).await;
    drop((flat, inline, ext));

    let flat_ds = DatasetBuilder::from_uri(&flat_uri).load().await.unwrap();
    let inline_ds = DatasetBuilder::from_uri(&inline_uri).load().await.unwrap();
    let ext_ds = DatasetBuilder::from_uri(&ext_uri).load().await.unwrap();
    let flat_tbl = Table::open(&flat_uri).await.unwrap();
    let inline_tbl = Table::open(&inline_uri).await.unwrap();
    let ext_tbl = Table::open(&ext_uri).await.unwrap();

    let proj = flat_ds.schema().project(&["id", "label", "score"]).unwrap();
    let queries = vec![
        vec![0u64],
        vec![128u64],
        vec![0u64, 1, 17, 0, 128, 129, 250, 260, 999_999],
        (0u64..264).rev().collect(),
    ];
    for q in &queries {
        let fb = flat_ds.take_rows(q, proj.clone()).await.unwrap();
        let ib = inline_ds.take_rows(q, proj.clone()).await.unwrap();
        let eb = ext_ds.take_rows(q, proj.clone()).await.unwrap();
        assert_eq!(ib, fb, "inline Dataset::take_rows mismatch");
        assert_eq!(eb, fb, "external Dataset::take_rows mismatch");

        let ft = flat_tbl.take_rows(q, &proj).await.unwrap();
        let it = inline_tbl.take_rows(q, &proj).await.unwrap();
        let et = ext_tbl.take_rows(q, &proj).await.unwrap();
        assert_eq!(it, ft, "inline Table::take_rows mismatch");
        assert_eq!(et, ft, "external Table::take_rows mismatch");
        assert_eq!(eb, ft, "Dataset vs Table mismatch");

        let fa = row_ids_to_row_addrs(&flat_ds, q).await.unwrap();
        let ia = row_ids_to_row_addrs(&inline_ds, q).await.unwrap();
        let ea = row_ids_to_row_addrs(&ext_ds, q).await.unwrap();
        assert_eq!(ia, fa, "inline row_ids_to_row_addrs mismatch");
        assert_eq!(ea, fa, "external row_ids_to_row_addrs mismatch");

        let fb_b = Arc::new(flat_ds.clone())
            .take_builder(q, proj.clone())
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Ignore)
            .execute()
            .await
            .unwrap();
        let ib_b = Arc::new(inline_ds.clone())
            .take_builder(q, proj.clone())
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Ignore)
            .execute()
            .await
            .unwrap();
        let eb_b = Arc::new(ext_ds.clone())
            .take_builder(q, proj.clone())
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Ignore)
            .execute()
            .await
            .unwrap();
        assert_eq!(ib_b, fb_b);
        assert_eq!(eb_b, fb_b);
    }

    // MissingRowPolicy::Error agrees across all 3 modes.
    for ds in [&flat_ds, &inline_ds, &ext_ds] {
        let err = Arc::new(ds.clone())
            .take_builder(&[0, 1], proj.clone())
            .unwrap()
            .with_missing_row_policy(MissingRowPolicy::Error)
            .execute()
            .await
            .unwrap_err();
        assert!(err.to_string().contains("deleted or unknown"), "{err}");
    }
}

// Scenario 10: Zero hidden full-inventory reads during open, take_rows([id]),
// Table::take_rows([id]), and row_ids_to_row_addrs([id]) on cold external LSM.
#[rstest::rstest]
#[case::packs_4(64)]
#[case::packs_8(128)]
#[case::packs_16(256)]
#[tokio::test]
async fn scenario_10_zero_hidden_full_inventory_reads(#[case] num_frags: i32) {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/no-inv-{num_frags}");
    let batches: Vec<_> = (0..num_frags).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;
    drop(ds);

    let target = (num_frags / 2 * 4) as u64;

    // 1. open + Dataset::take_rows([id])
    let s1 = Arc::new(CountingState::default());
    let d1 = open_counted_dataset(&uri, &s1).await;
    assert_eq!(s1.distinct_sst_paths(), 0, "open read SSTs");
    {
        let paths = s1.meta_get_paths.lock().unwrap();
        assert!(
            paths.keys().all(|p| p.contains("/_meta/sb/")),
            "open read non-header _meta objects: {paths:?}"
        );
    }
    let proj = d1.schema().project(&["id"]).unwrap();
    let _ = d1.take_rows(&[target], proj.clone()).await.unwrap();
    assert_eq!(
        s1.distinct_sst_paths(),
        1,
        "Dataset::take_rows hydrated > 1 pack"
    );

    // 2. open + row_ids_to_row_addrs([id])
    let s2 = Arc::new(CountingState::default());
    let d2 = open_counted_dataset(&uri, &s2).await;
    assert_eq!(s2.distinct_sst_paths(), 0);
    let _ = row_ids_to_row_addrs(&d2, &[target]).await.unwrap();
    assert_eq!(
        s2.distinct_sst_paths(),
        1,
        "row_ids_to_row_addrs hydrated > 1 pack"
    );

    // 3. Table::take_rows([id])
    let s3 = Arc::new(CountingState::default());
    let t3 = open_counted_table(&uri, &s3).await;
    s3.reset();
    let tb = t3.take_rows(&[target], &proj).await.unwrap();
    assert_eq!(
        tb["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[target as i32]
    );
    assert_eq!(
        s3.distinct_sst_paths(),
        1,
        "Table::take_rows hydrated > 1 pack"
    );
}

#[tokio::test]
#[ignore = "benchmark evidence collector; run with --ignored --nocapture"]
async fn bench_stable_id_routing_metrics() {
    use std::time::Instant;

    fn stripped_sb_len(sb: &pb::LsmSuperblock) -> usize {
        let mut s = sb.clone();
        if let Some(root) = s.fragment_root.as_mut() {
            for l in &mut root.l2_leaves {
                l.row_id_bounds = None;
            }
            for r in &mut root.l1_runs {
                for p in &mut r.partitions {
                    p.row_id_bounds = None;
                }
            }
        }
        s.encoded_len()
    }

    async fn measure_lookup(
        uri: &str,
        label: &str,
        workload: &str,
        packs: usize,
        op: &str,
        query: &[u64],
        warm: bool,
    ) {
        let state = Arc::new(CountingState::default());
        let ds = open_counted_dataset(uri, &state).await;
        let proj = ds.schema().project(&["id"]).unwrap();
        if warm {
            let _ = get_row_id_index(&ds).await.unwrap();
        }
        state.reset();
        let t0 = Instant::now();
        match op {
            "take_rows" => {
                let _ = ds.take_rows(query, proj).await.unwrap();
            }
            "row_ids_to_row_addrs" => {
                let _ = row_ids_to_row_addrs(&ds, query).await.unwrap();
            }
            _ => unreachable!(),
        }
        let _elapsed_us = t0.elapsed().as_micros();
        let _ = (
            label,
            workload,
            packs,
            warm,
            op,
            query.len(),
            state.distinct_sst_paths(),
            state.total_sst_reads(),
            state.meta_get_bytes(),
        );
    }

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    for (num_frags, packs) in [(64i32, 4usize), (128, 8), (256, 16)] {
        // Dense workload + metadata byte overhead + write/compact metrics.
        let dense_uri = format!("{tmp}/bench-dense-{packs}");
        let batches: Vec<_> = (0..num_frags).map(|i| make_batch(i * 4, 4)).collect();
        let mut ds =
            write_dataset_with_cfg(&dense_uri, batches.clone(), Some(lsm_config_external())).await;
        compact_frag_and_idx(&mut ds).await;
        let sb = ds
            .lsm_reader()
            .load_superblock(&ds.manifest)
            .await
            .unwrap()
            .superblock;
        let root = sb.fragment_root.as_ref().unwrap();
        let sb_with = sb.encoded_len();
        let sb_without = stripped_sb_len(&sb);
        let pack_with: usize = root.l2_packs.iter().map(|p| p.encoded_len()).sum();
        let pack_without = pack_with;
        let leaf_with: usize = root.l2_leaves.iter().map(|l| l.encoded_len()).sum();
        let leaf_without: usize = root
            .l2_leaves
            .iter()
            .map(|l| {
                let mut c = *l;
                c.row_id_bounds = None;
                c.encoded_len()
            })
            .sum();
        let _ = (
            root.l2_leaves.len(),
            sb_with,
            sb_without,
            pack_with,
            pack_without,
            leaf_with,
            leaf_without,
        );
        // Sample delta SstRef delta bytes on a real UpsertFragment spilled SST.
        let store = ds.storage(None).await.unwrap();
        let (_, base_path) = LanceObjectStore::from_uri(&dense_uri).await.unwrap();
        let f0 = resolve_frag_by_id(&ds, 0).await;
        let mut f_new = f0.clone();
        f_new.id = 999;
        f_new.row_id_meta = Some(inline_row_ids(9000..9004));
        let sst = build_spilled_frag_sst(
            &ds,
            &store,
            &base_path,
            vec![make_upsert_frag_action(None, &f_new).unwrap()],
            9004,
            Some(1000),
        )
        .await;
        let mut sst_stripped = sst.clone();
        sst_stripped.row_id_bounds = None;
        let _ = (sst.encoded_len(), sst_stripped.encoded_len());
        drop(ds);

        let first = 0u64;
        let mid = (num_frags / 2 * 4) as u64;
        let last = (num_frags * 4 - 1) as u64;
        for warm in [false, true] {
            for (name, q) in [
                ("single_first", vec![first]),
                ("single_mid", vec![mid]),
                ("single_last", vec![last]),
                ("batch_2", vec![first, last]),
                ("batch_3", vec![first, mid, last]),
            ] {
                measure_lookup(&dense_uri, name, "dense", packs, "take_rows", &q, warm).await;
                measure_lookup(
                    &dense_uri,
                    name,
                    "dense",
                    packs,
                    "row_ids_to_row_addrs",
                    &q,
                    warm,
                )
                .await;
            }
        }

        // Sparse/holes workload.
        let holes_uri = format!("{tmp}/bench-holes-{packs}");
        let mut ds_h =
            write_dataset_with_cfg(&holes_uri, batches.clone(), Some(lsm_config_external())).await;
        let del_expr = format!("id IN (1, {mid}) OR (id >= 8 AND id < 12)");
        ds_h.delete(&del_expr).await.unwrap();
        compact_frag_and_idx(&mut ds_h).await;
        drop(ds_h);
        let q_h = vec![0u64, 1, 8, 10, 0, mid, last, 999_999];
        for warm in [false, true] {
            measure_lookup(
                &holes_uri,
                "holes_batch",
                "holes",
                packs,
                "take_rows",
                &q_h,
                warm,
            )
            .await;
            measure_lookup(
                &holes_uri,
                "holes_batch",
                "holes",
                packs,
                "row_ids_to_row_addrs",
                &q_h,
                warm,
            )
            .await;
        }

        // Rewritten/compacted workload.
        let rw_uri = format!("{tmp}/bench-rw-{packs}");
        let rw_base = write_dataset_with_cfg(&rw_uri, batches.clone(), None).await;
        let rw = UpdateBuilder::new(Arc::new(rw_base))
            .update_where("id IN (0, 1, 4, 5)")
            .unwrap()
            .set("label", "'rewritten'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap()
            .new_dataset;
        let mut rw = Arc::try_unwrap(rw).unwrap_or_else(|a| (*a).clone());
        rw.upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .unwrap();
        compact_frag_and_idx(&mut rw).await;
        let rw_packs = rw
            .lsm_reader()
            .load_superblock(&rw.manifest)
            .await
            .unwrap()
            .superblock
            .fragment_root
            .unwrap()
            .l2_packs
            .len();
        drop(rw);
        let q_rw = vec![0u64, 0, 1, 2, 4, 6, last, 999_999];
        for warm in [false, true] {
            measure_lookup(
                &rw_uri,
                "rewrite_batch",
                "rewritten",
                rw_packs,
                "take_rows",
                &q_rw,
                warm,
            )
            .await;
            measure_lookup(
                &rw_uri,
                "rewrite_batch",
                "rewritten",
                rw_packs,
                "row_ids_to_row_addrs",
                &q_rw,
                warm,
            )
            .await;
        }

        // Unknown/spilled RowIdMeta::Column fallback workload (only measure via error-checked lookup).
        let unk_uri = format!("{tmp}/bench-unk-{packs}");
        let ds_u = write_dataset_with_cfg(&unk_uri, batches, None).await;
        let store_u = ds_u.storage(None).await.unwrap();
        let (_, base_u) = LanceObjectStore::from_uri(&unk_uri).await.unwrap();
        let mut m_u = ds_u.manifest.as_ref().clone();
        Arc::make_mut(&mut m_u.fragments)[(num_frags - 1) as usize].row_id_meta =
            Some(RowIdMeta::Column);
        let lsm_m_u = cutover_flat_to_lsm(
            &store_u,
            &base_u,
            &m_u,
            &[],
            m_u.version + 1,
            2,
            &lsm_config_external(),
        )
        .await
        .unwrap();
        let mut ds_u_lsm = ds_u.clone();
        ds_u_lsm.manifest = Arc::new(lsm_m_u);
        let st_u = Arc::new(CountingState::default());
        let wrapper_u: Arc<dyn BackendWrapper> = Arc::new(CountingWrapper {
            state: Arc::clone(&st_u),
        });
        let ds_u_counted = DatasetBuilder::from_uri(&unk_uri)
            .with_session(Arc::new(lance::session::Session::default()))
            .with_store_params(StorageParams {
                backend_wrappers: vec![wrapper_u],
                ..Default::default()
            })
            .load()
            .await
            .unwrap();
        let mut ds_u_counted = ds_u_counted;
        ds_u_counted.manifest = ds_u_lsm.manifest.clone();
        st_u.reset();
        let t0 = Instant::now();
        let _ = row_ids_to_row_addrs(&ds_u_counted, &[first, last]).await;
        let _ = (
            st_u.distinct_sst_paths(),
            st_u.total_sst_reads(),
            st_u.meta_get_bytes(),
            t0.elapsed().as_micros(),
        );
    }
}

#[tokio::test]
#[ignore = "extra Commit 1 I/O evidence collector; run with --ignored --nocapture"]
async fn bench_routing_review_extra_io() {
    async fn run_case(uri: &str, label: &str, query: &[u64], expect_rows: usize) {
        let state = Arc::new(CountingState::default());
        let ds = open_counted_dataset(uri, &state).await;
        let open_ssts = state.distinct_sst_paths();
        let open_gets =
            state.meta_gets.load(Ordering::SeqCst) + state.meta_get_ranges.load(Ordering::SeqCst);
        let open_bytes = state.meta_get_bytes();
        let proj = ds.schema().project(&["id"]).unwrap();
        let batch = ds.take_rows(query, proj).await.unwrap();
        assert_eq!(batch.num_rows(), expect_rows, "{label}");
        let total_ssts = state.distinct_sst_paths();
        let total_gets =
            state.meta_gets.load(Ordering::SeqCst) + state.meta_get_ranges.load(Ordering::SeqCst);
        let total_bytes = state.meta_get_bytes();
        let _ = (
            open_ssts,
            open_gets,
            open_bytes,
            total_ssts,
            total_gets,
            total_bytes,
        );
    }

    let fx = setup_corrupt_bounds_fixture("extra-io-clean").await;
    run_case(&fx.uri, "cold_hit_pack0", &[11], 1).await;
    run_case(&fx.uri, "cold_miss_out_of_pack", &[999_999], 0).await;
    run_case(&fx.uri, "cold_mixed_hit_miss", &[11, 999_999], 1).await;

    // Intra-pack gap fixture.
    let gap_tmp = lance_core::utils::tempfile::TempStrDir::default();
    let gap_uri = format!("{gap_tmp}/extra-io-gap");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let gap_base = write_dataset_with_cfg(&gap_uri, batches, None).await;
    let gap_store = gap_base.storage(None).await.unwrap();
    let (_, gap_path) = LanceObjectStore::from_uri(&gap_uri).await.unwrap();
    let mut gap_m = gap_base.manifest.as_ref().clone();
    for frag in Arc::make_mut(&mut gap_m.fragments).iter_mut().skip(4) {
        let start = frag.id * 4 + 100;
        frag.row_id_meta = Some(inline_row_ids(start..start + 4));
    }
    let gap_lsm = Arc::new(
        cutover_flat_to_lsm(
            &gap_store,
            &gap_path,
            &gap_m,
            &[],
            gap_m.version + 1,
            2,
            &lsm_config_external(),
        )
        .await
        .unwrap(),
    );
    let gap_state = Arc::new(CountingState::default());
    let mut gap_ds = open_counted_dataset(&gap_uri, &gap_state).await;
    gap_ds.manifest = gap_lsm;
    let gap_proj = gap_ds.schema().project(&["id"]).unwrap();
    gap_state.reset();
    let gap_batch = gap_ds.take_rows(&[50], gap_proj).await.unwrap();
    assert_eq!(gap_batch.num_rows(), 0);
    let _ = (
        gap_state.distinct_sst_paths(),
        gap_state.meta_gets.load(Ordering::SeqCst),
        gap_state.meta_get_ranges.load(Ordering::SeqCst),
        gap_state.meta_get_bytes(),
    );

    // Spilled L0 & L1 fixtures (querying ID 11 skips the [500, 503] delta SST, verifying its dir).
    let delta_sst = build_spilled_f200_sst(&fx.ds, &fx.store, &fx.base_path).await;

    let spilled_ds = dataset_with_spilled_l0(&fx.ds, delta_sst.clone());
    let sp_state = Arc::new(CountingState::default());
    let mut sp_counted = open_counted_dataset(&fx.uri, &sp_state).await;
    let sp_open_ssts = sp_state.distinct_sst_paths();
    let sp_open_gets =
        sp_state.meta_gets.load(Ordering::SeqCst) + sp_state.meta_get_ranges.load(Ordering::SeqCst);
    let sp_open_bytes = sp_state.meta_get_bytes();
    sp_counted.manifest = spilled_ds.manifest.clone();
    let sp_batch = sp_counted.take_rows(&[11], fx.proj.clone()).await.unwrap();
    assert_eq!(sp_batch.num_rows(), 1);
    let _ = (
        sp_open_ssts,
        sp_open_gets,
        sp_open_bytes,
        sp_state.distinct_sst_paths(),
        sp_state.meta_gets.load(Ordering::SeqCst),
        sp_state.meta_get_ranges.load(Ordering::SeqCst),
        sp_state.meta_get_bytes(),
    );

    let l1_ds =
        dataset_with_l1_sst(&fx.ds, &fx.store, &fx.base_path, &fx.valid_sb, delta_sst).await;
    let l1_state = Arc::new(CountingState::default());
    let mut l1_counted = open_counted_dataset(&fx.uri, &l1_state).await;
    let l1_open_ssts = l1_state.distinct_sst_paths();
    let l1_open_gets =
        l1_state.meta_gets.load(Ordering::SeqCst) + l1_state.meta_get_ranges.load(Ordering::SeqCst);
    let l1_open_bytes = l1_state.meta_get_bytes();
    l1_counted.manifest = l1_ds.manifest.clone();
    let l1_batch = l1_counted.take_rows(&[11], fx.proj.clone()).await.unwrap();
    assert_eq!(l1_batch.num_rows(), 1);
    let _ = (
        l1_open_ssts,
        l1_open_gets,
        l1_open_bytes,
        l1_state.distinct_sst_paths(),
        l1_state.meta_gets.load(Ordering::SeqCst),
        l1_state.meta_get_ranges.load(Ordering::SeqCst),
        l1_state.meta_get_bytes(),
    );
}

#[tokio::test]
async fn cross_feature_overwrite_preserves_one_pack_routing_and_history() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/overwrite-routing");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;
    let pre_overwrite_version = ds.version().version;
    let old_next_row_id = ds.manifest.next_row_id;

    // Overwrite via Dataset::write(Overwrite) and verify head + pre-overwrite history.
    let new_batches: Vec<_> = (0..64).map(|i| make_batch(10_000 + i * 4, 4)).collect();
    let new_reader = RecordBatchIterator::new(new_batches.into_iter().map(Ok), test_schema());
    let mut overwritten = Dataset::write(
        new_reader,
        &uri,
        Some(WriteParams {
            mode: WriteMode::Overwrite,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    compact_frag_and_idx(&mut overwritten).await;
    // Note: commit_lsm_overwrite uses LsmConfig::default(), so 64 tiny fragments
    // fit inline; also re-materialize them with external 4-pack config via the
    // production overwrite writer to verify 4-pack cold stable-ID routing.
    let ow_frags = overwritten.resolve_fragments().await.unwrap();
    let store = overwritten.storage(None).await.unwrap();
    let (_, base_path) = LanceObjectStore::from_uri(&uri).await.unwrap();
    let mut ext_ow_manifest = lance_table::io::manifest_lsm::build_lsm_overwrite_manifest(
        &store,
        &base_path,
        &overwritten.lsm_reader(),
        Some(&overwritten.manifest),
        lance_core::datatypes::Schema::try_from(test_schema().as_ref()).unwrap(),
        ow_frags.as_ref(),
        now_nanos(),
        &lsm_config_external(),
    )
    .await
    .unwrap();
    // Mirror commit_lsm_overwrite's apply_and_validate_lsm_overwrite_manifest flag preservation.
    assert!(overwritten.manifest.uses_stable_row_ids());
    ext_ow_manifest.reader_feature_flags = overwritten.manifest.reader_feature_flags;
    ext_ow_manifest.writer_feature_flags = overwritten.manifest.writer_feature_flags;
    ext_ow_manifest.next_row_id = overwritten.manifest.next_row_id;
    assert_eq!(
        overwritten
            .take_rows(&[0], overwritten.schema().project(&["id"]).unwrap())
            .await
            .unwrap()
            .num_rows(),
        0
    );
    assert_eq!(
        overwritten
            .take_rows(
                &[old_next_row_id + 1],
                overwritten.schema().project(&["id"]).unwrap()
            )
            .await
            .unwrap()["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[10_001]
    );
    assert_eq!(
        overwritten
            .lsm_reader()
            .load_superblock(&ext_ow_manifest)
            .await
            .unwrap()
            .superblock
            .fragment_root
            .unwrap()
            .l2_packs
            .len(),
        4
    );

    // Cold read on 4-pack overwritten manifest: old row ID absent, new row ID hits 1 pack.
    let state = Arc::new(CountingState::default());
    let mut cold = open_counted_dataset(&uri, &state).await;
    cold.manifest = Arc::new(ext_ow_manifest);
    let proj = cold.schema().project(&["id"]).unwrap();
    state.reset();
    let old_batch = cold.take_rows(&[0], proj.clone()).await.unwrap();
    assert_eq!(old_batch.num_rows(), 0);
    assert_eq!(state.distinct_sst_paths(), 0);

    state.reset();
    let new_batch = cold
        .take_rows(&[old_next_row_id + 1], proj.clone())
        .await
        .unwrap();
    assert_eq!(
        new_batch["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[10_001]
    );
    assert_eq!(state.distinct_sst_paths(), 1);

    // Cold historical read at pre-overwrite version still resolves old row ID in 1 pack.
    let hist_state = Arc::new(CountingState::default());
    let hist_wrapper: Arc<dyn BackendWrapper> = Arc::new(CountingWrapper {
        state: Arc::clone(&hist_state),
    });
    let hist = DatasetBuilder::from_uri(&uri)
        .with_version(pre_overwrite_version)
        .with_session(Arc::new(lance::session::Session::default()))
        .with_store_params(StorageParams {
            backend_wrappers: vec![hist_wrapper],
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    hist_state.reset();
    let hist_batch = hist.take_rows(&[12], proj).await.unwrap();
    assert_eq!(
        hist_batch["id"]
            .as_primitive::<Int32Type>()
            .values()
            .as_ref(),
        &[12]
    );
    assert_eq!(hist_state.distinct_sst_paths(), 1);
}

#[tokio::test]
async fn cross_feature_update_config_index_maintenance_and_routing() {
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::ScalarIndexParams;
    use lance_index::{IndexType, scalar::BuiltinIndexType};

    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/config-index-routing");
    let batches: Vec<_> = (0..64).map(|i| make_batch(i * 4, 4)).collect();
    let mut ds = write_dataset_with_cfg(&uri, batches, Some(lsm_config_external())).await;
    compact_frag_and_idx(&mut ds).await;

    // Activate index minor-version tracking (UpdateConfig), then create and maintain an index.
    ds.start_tracking_index_minor_versions().await.unwrap();
    assert_ne!(
        ds.manifest.writer_feature_flags & lance_table::feature_flags::FLAG_INDEX_MINOR_VERSIONS,
        0
    );
    let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    ds.create_index(
        &["id"],
        IndexType::Scalar,
        Some("idx_id".into()),
        &params,
        true,
    )
    .await
    .unwrap();
    ds.update_config([("user.note", "kept")]).await.unwrap();
    ds.delete("id = 0").await.unwrap();
    compact_frag_and_idx(&mut ds).await;

    // Cold reopen preserves sticky minor-version flag, config, index, and 1-pack stable-ID routing.
    let state = Arc::new(CountingState::default());
    let cold = open_counted_dataset(&uri, &state).await;
    assert_ne!(
        cold.manifest.writer_feature_flags & lance_table::feature_flags::FLAG_INDEX_MINOR_VERSIONS,
        0
    );
    assert_eq!(
        cold.manifest.config.get("user.note").map(String::as_str),
        Some("kept")
    );
    assert!(
        cold.load_indices()
            .await
            .unwrap()
            .iter()
            .any(|idx| idx.name == "idx_id")
    );
    let proj = cold.schema().project(&["id"]).unwrap();
    state.reset();
    let deleted = cold.take_rows(&[0], proj.clone()).await.unwrap();
    assert_eq!(deleted.num_rows(), 0);
    assert_eq!(state.distinct_sst_paths(), 1);
    state.reset();
    let live = cold.take_rows(&[200], proj).await.unwrap();
    assert_eq!(
        live["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[200]
    );
    assert_eq!(state.distinct_sst_paths(), 1);
}

#[derive(Debug, Default)]
struct RandomizedBoundsStats {
    l2_leaves_checked: usize,
    l1_packs_checked: usize,
    l1_leaves_checked: usize,
    spilled_l0_packs_checked: usize,
    spilled_l0_leaves_checked: usize,
    inline_l0_seen: usize,
    empty_delta_bounds_checked: usize,
    bitmap_checks: usize,
    updates_executed: usize,
    deletes_executed: usize,
    rewrites_executed: usize,
    appends_executed: usize,
    flushes_executed: usize,
    drains_executed: usize,
}

/// Compare the leaf-free `fragment_bitmap()` (computed from `FragmentDomainRoot.live_fragment_ids`
/// and `fragment_l0_tail`) against the exact set of live fragment IDs materialized from all
/// fragment leaves (`resolve_fragments()`). Must be called on an unhydrated dataset handle so
/// `fragment_bitmap()` is genuinely derived from `live_fragment_ids` rather than cached leaves.
async fn check_fragment_bitmap_matches_leaves(ds: &Dataset) -> std::result::Result<(), String> {
    let bitmap = ds
        .table_view()
        .resolve_fragment_bitmap()
        .await
        .map_err(|e| format!("resolve_fragment_bitmap failed: {e}"))?;
    let sync_bitmap = ds.fragment_bitmap();
    if sync_bitmap.as_ref() != bitmap.as_ref() {
        return Err(format!(
            "sync fragment_bitmap() (len={}) disagreed with async resolve_fragment_bitmap() (len={})",
            sync_bitmap.len(),
            bitmap.len()
        ));
    }
    let leaf_frags = ds
        .resolve_fragments()
        .await
        .map_err(|e| format!("resolve_fragments failed: {e}"))?;
    let leaf_ids: roaring::RoaringBitmap = leaf_frags.iter().map(|f| f.id as u32).collect();
    if bitmap.as_ref() != &leaf_ids {
        let only_in_bitmap: Vec<u32> = (bitmap.as_ref() - &leaf_ids).iter().collect();
        let only_in_leaves: Vec<u32> = (&leaf_ids - bitmap.as_ref()).iter().collect();
        return Err(format!(
            "fragment_bitmap() disagrees with leaf fragment IDs (bitmap_len={}, leaf_len={}, only_in_bitmap={only_in_bitmap:?}, only_in_leaves={only_in_leaves:?})",
            bitmap.len(),
            leaf_ids.len()
        ));
    }
    Ok(())
}

async fn audit_delta_pack_bounds(
    ds: &Dataset,
    parent_base_id: Option<u32>,
    pack: &pb::FragmentDeltaPackRef,
    require_filter: bool,
    label: &str,
    stats: &mut RandomizedBoundsStats,
    is_l1: bool,
) {
    use lance_table::io::manifest_lsm::RowIdBounds;

    let next_row_id = ds.manifest.next_row_id;
    let pack_bounds = RowIdBounds::from_pb(
        pack.row_id_bounds,
        Some(next_row_id),
        &format!("{label}.pack.row_id_bounds"),
    )
    .unwrap_or_else(|e| panic!("{label}: invalid pack RowIdBounds: {e}"));

    let leaves = ds
        .lsm_reader()
        .inspect_frag_delta_pack_leaves(&ds.manifest, parent_base_id, pack, require_filter)
        .await
        .unwrap_or_else(|e| panic!("{label}: inspect_frag_delta_pack_leaves failed: {e}"));
    assert!(
        !leaves.is_empty(),
        "{label}: delta pack must have >= 1 leaf"
    );

    if is_l1 {
        stats.l1_packs_checked += 1;
        stats.l1_leaves_checked += leaves.len();
    } else {
        stats.spilled_l0_packs_checked += 1;
        stats.spilled_l0_leaves_checked += leaves.len();
    }

    let mut union_of_leaves = RowIdBounds::Empty;
    let mut any_leaf_unknown = false;
    for (leaf_idx, (leaf_entry, actions)) in leaves.iter().enumerate() {
        let leaf_label = format!("{label}.leaf[{leaf_idx}]");
        let stored_leaf_bounds =
            RowIdBounds::from_pb(leaf_entry.row_id_bounds, Some(next_row_id), &leaf_label)
                .unwrap_or_else(|e| panic!("{leaf_label}: invalid leaf RowIdBounds: {e}"));

        // Independently recompute exact bounds over ONLY `UpsertFragment` actions in this leaf
        // (covering their full row ID sequence, including soft-deleted rows).
        let mut expected_leaf = RowIdBounds::Empty;
        let mut saw_upsert = false;
        for act in actions {
            if matches!(
                act.action,
                Some(pb::fragment_delta_action::Action::UpsertFragment(_))
            ) {
                saw_upsert = true;
            }
            let act_bounds = RowIdBounds::from_frag_delta_action(act, true);
            expected_leaf = expected_leaf.merge(act_bounds);
        }

        if !saw_upsert {
            assert_eq!(
                leaf_entry.row_id_bounds,
                Some(pb::RowIdBounds {
                    min_row_id: None,
                    max_row_id: None,
                }),
                "{leaf_label}: delete/remove-only leaf must store present empty RowIdBounds"
            );
            stats.empty_delta_bounds_checked += 1;
        }
        assert_eq!(
            stored_leaf_bounds, expected_leaf,
            "{leaf_label}: stored RowIdBounds disagrees with decoded actions"
        );
        if let RowIdBounds::Range { min, max } = stored_leaf_bounds {
            assert!(
                min <= max && max < next_row_id,
                "{leaf_label}: [{min}, {max}] violates min <= max < next_row_id ({next_row_id})"
            );
        }
        if stored_leaf_bounds == RowIdBounds::Unknown {
            any_leaf_unknown = true;
        }
        union_of_leaves = union_of_leaves.merge(stored_leaf_bounds);
    }

    if any_leaf_unknown {
        assert_eq!(
            pack.row_id_bounds, None,
            "{label}: pack bounds must be absent when any leaf bounds are absent"
        );
    } else {
        assert_eq!(
            pack_bounds, union_of_leaves,
            "{label}: pack RowIdBounds must equal exact union of leaf RowIdBounds"
        );
        if pack_bounds == RowIdBounds::Empty {
            assert_eq!(
                pack.row_id_bounds,
                Some(pb::RowIdBounds {
                    min_row_id: None,
                    max_row_id: None,
                }),
                "{label}: delete/remove-only delta pack must store present empty RowIdBounds"
            );
            stats.empty_delta_bounds_checked += 1;
        } else if let RowIdBounds::Range { min, max } = pack_bounds {
            assert!(
                min <= max && max < next_row_id,
                "{label}: pack [{min}, {max}] violates min <= max < next_row_id ({next_row_id})"
            );
        }
    }
}

async fn verify_cold_row_id_bounds_and_model(
    uri: &str,
    step: usize,
    live: &BTreeMap<u64, (i32, String)>,
    deleted: &BTreeSet<u64>,
    rng: &mut impl rand::Rng,
    stats: &mut RandomizedBoundsStats,
) {
    use lance_table::io::manifest_lsm::RowIdBounds;
    use rand::seq::SliceRandom;

    // Fresh cold reopen with 0-capacity Session + SstCache on every single step.
    let cold = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(lance::session::Session::new(
            0,
            0,
            Default::default(),
        )))
        .load()
        .await
        .unwrap_or_else(|e| panic!("step {step}: cold reopen failed: {e}"));
    assert!(cold.is_manifest_lsm(), "step {step}: expected LSM manifest");
    assert_eq!(
        cold.count_rows(None).await.unwrap(),
        live.len(),
        "step {step}: count_rows mismatch"
    );

    // Invariant 1: Every live row in the reference model is found with exact value by `_rowid`,
    // and deleted / out-of-range row IDs are NOT returned.
    let mut live_ids: Vec<u64> = live.keys().copied().collect();
    live_ids.shuffle(rng);
    let mut query = live_ids.clone();
    if let Some(&first) = live_ids.first() {
        query.push(first); // exercise duplicate query IDs too
    }
    let deleted_sample: Vec<u64> = deleted.iter().copied().take(24).collect();
    query.extend_from_slice(&deleted_sample);
    let oob_id = cold.manifest.next_row_id + 7;
    query.push(cold.manifest.next_row_id);
    query.push(oob_id);

    let proj = cold.schema().project(&["id", "label"]).unwrap();
    let taken = cold
        .take_rows(&query, proj)
        .await
        .unwrap_or_else(|e| panic!("step {step}: take_rows failed: {e}"));
    let expected_rows: Vec<(i32, String)> = query
        .iter()
        .filter_map(|rid| live.get(rid).cloned())
        .collect();
    let actual_ids = taken["id"].as_primitive::<Int32Type>();
    let actual_labels = taken["label"].as_string::<i32>();
    assert_eq!(
        taken.num_rows(),
        expected_rows.len(),
        "step {step}: take_rows row count mismatch"
    );
    for (idx, (exp_id, exp_label)) in expected_rows.iter().enumerate() {
        assert_eq!(
            actual_ids.value(idx),
            *exp_id,
            "step {step}: row {idx} id mismatch"
        );
        assert_eq!(
            actual_labels.value(idx),
            exp_label.as_str(),
            "step {step}: row {idx} label mismatch"
        );
    }

    let addrs = row_ids_to_row_addrs(&cold, &query)
        .await
        .unwrap_or_else(|e| panic!("step {step}: row_ids_to_row_addrs failed: {e}"));
    assert_eq!(addrs.len(), query.len());
    for (&rid, addr) in query.iter().zip(addrs.iter()) {
        if live.contains_key(&rid) {
            assert!(
                addr.is_some(),
                "step {step}: live row_id {rid} resolved to None"
            );
        } else {
            assert!(
                addr.is_none(),
                "step {step}: deleted/missing row_id {rid} unexpectedly resolved to {addr:?}"
            );
        }
    }

    // Invariant 2: Exhaustive spec RowIdBounds audit across L2 leaves, L1 runs, and spilled L0s.
    let next_row_id = cold.manifest.next_row_id;
    let lsm = cold
        .manifest
        .manifest_lsm
        .as_ref()
        .expect("manifest_lsm present");
    let loaded = cold
        .lsm_reader()
        .load_superblock(&cold.manifest)
        .await
        .unwrap_or_else(|e| panic!("step {step}: load_superblock failed: {e}"));
    let frag_root = loaded
        .superblock
        .fragment_root
        .as_ref()
        .expect("fragment_root present");

    // 2a. Audit EVERY L2 `FragmentLeafPointer.row_id_bounds` against full RowIdSequences
    //     (including soft-deleted rows!) of every fragment stored in that leaf.
    for (pack_idx, pack) in frag_root.l2_packs.iter().enumerate() {
        let pack_leaves: Vec<&pb::FragmentLeafPointer> = frag_root
            .l2_leaves
            .iter()
            .filter(|l| l.pack_index as usize == pack_idx)
            .collect();
        let pack_frags = cold
            .lsm_reader()
            .read_all_frag_base_pack(&cold.manifest, loaded.effective_base_id, pack, &pack_leaves)
            .await
            .unwrap_or_else(|e| panic!("step {step}: read_all_frag_base_pack[{pack_idx}]: {e}"));

        for (leaf_i, leaf) in pack_leaves.iter().enumerate() {
            let label = format!("step{step}.l2_pack[{pack_idx}].leaf[{leaf_i}]");
            let stored = RowIdBounds::from_pb(leaf.row_id_bounds, Some(next_row_id), &label)
                .unwrap_or_else(|e| panic!("{label}: invalid RowIdBounds: {e}"));
            let mut expected = RowIdBounds::Empty;
            let mut count_in_leaf = 0usize;
            for frag in &pack_frags {
                if frag.id < leaf.min_fragment_id || frag.id > leaf.max_fragment_id {
                    continue;
                }
                count_in_leaf += 1;
                let seq = load_row_id_sequence(&cold, frag)
                    .await
                    .unwrap_or_else(|e| panic!("{label}: load_row_id_sequence({}): {e}", frag.id));
                let mut f_lo: Option<u64> = None;
                let mut f_hi: Option<u64> = None;
                for rid in seq.iter() {
                    f_lo = Some(f_lo.map_or(rid, |m| m.min(rid)));
                    f_hi = Some(f_hi.map_or(rid, |m| m.max(rid)));
                }
                let seq_bounds = match (f_lo, f_hi) {
                    (Some(min), Some(max)) => RowIdBounds::Range { min, max },
                    _ => RowIdBounds::Empty,
                };
                assert_eq!(
                    RowIdBounds::from_fragment(frag, true),
                    seq_bounds,
                    "{label}: inline RowIdBounds disagrees with full RowIdSequence for frag {}",
                    frag.id
                );
                expected = expected.merge(seq_bounds);
            }
            assert!(count_in_leaf > 0, "{label}: empty L2 leaf");
            assert_eq!(
                stored, expected,
                "{label}: stored L2 leaf RowIdBounds disagrees with full fragment sequences"
            );
            if let RowIdBounds::Range { min, max } = stored {
                assert!(
                    min <= max && max < next_row_id,
                    "{label}: [{min}, {max}] violates min <= max < next_row_id ({next_row_id})"
                );
            }
            stats.l2_leaves_checked += 1;
        }
    }

    // 2b. Audit EVERY L1 run partition (`FragmentDeltaPackRef` + every `FragmentDeltaLeafEntry`).
    for (run_idx, run) in frag_root.l1_runs.iter().enumerate() {
        for (part_idx, part) in run.partitions.iter().enumerate() {
            audit_delta_pack_bounds(
                &cold,
                loaded.effective_base_id,
                part,
                false,
                &format!("step{step}.l1_run[{run_idx}].part[{part_idx}]"),
                stats,
                true,
            )
            .await;
        }
    }

    // 2c. Audit EVERY L0 tail entry (inline seen + spilled `FragmentDeltaPackRef` & every leaf).
    for (l0_idx, entry) in lsm.fragment_l0_tail.iter().enumerate() {
        match entry.payload.as_ref().expect("L0 payload") {
            pb::fragment_l0_entry::Payload::InlineDelta(_) => {
                stats.inline_l0_seen += 1;
            }
            pb::fragment_l0_entry::Payload::SpilledPack(pack) => {
                audit_delta_pack_bounds(
                    &cold,
                    None,
                    pack,
                    true,
                    &format!("step{step}.l0_spilled[{l0_idx}]"),
                    stats,
                    false,
                )
                .await;
            }
        }
    }

    // Invariant 3: On a fresh unhydrated handle, leaf-free `fragment_bitmap()` (derived from
    // `FragmentDomainRoot.live_fragment_ids` + `fragment_l0_tail`) must exactly equal the set
    // of fragment IDs materialized by reading every fragment leaf.
    let cold_bm = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(lance::session::Session::new(
            0,
            0,
            Default::default(),
        )))
        .load()
        .await
        .unwrap_or_else(|e| panic!("step {step}: cold reopen for bitmap check failed: {e}"));
    check_fragment_bitmap_matches_leaves(&cold_bm)
        .await
        .unwrap_or_else(|err| panic!("step {step}: {err}"));
    stats.bitmap_checks += 1;
}

#[rstest::rstest]
#[case::seed_1(0x5EED_0001_u64)]
#[case::seed_2(0x5EED_0002_u64)]
#[case::seed_3(0x5EED_0003_u64)]
#[tokio::test]
async fn randomized_row_id_bounds_and_lookup_invariants(#[case] seed: u64) {
    use rand::Rng;
    use rand::SeedableRng;
    use rand::rngs::StdRng;

    let mut rng = StdRng::seed_from_u64(seed);
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let uri = format!("{tmp}/rand-bounds-{seed:x}");

    // Seed initial 12 fragments x 4 rows = 48 rows, upgraded to external multi-pack/multi-leaf LSM.
    let initial_batches: Vec<RecordBatch> = (0..12).map(|i| make_batch(i * 4, 4)).collect();
    let initial_cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 3,
        max_l1_runs: 2,
        l2_rewrite_ratio: 0.25,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    };
    let mut ds = write_dataset_with_cfg(&uri, initial_batches, Some(initial_cfg)).await;

    let mut live: BTreeMap<u64, (i32, String)> = BTreeMap::new();
    let mut deleted: BTreeSet<u64> = BTreeSet::new();
    for i in 0..48i32 {
        live.insert(i as u64, (i, format!("r-{i}")));
    }
    let mut next_id: i32 = 48;
    let mut stats = RandomizedBoundsStats::default();

    // Flush config: flushes pending L0 into multi-leaf L1 runs WITHOUT draining L1 into L2.
    let l0_to_l1_cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 1,
        max_l1_runs: 16,
        l2_rewrite_ratio: 10.0,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    };
    // FullDrain config: merges L0 + L1 into multi-pack/multi-leaf L2.
    let full_drain = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.25,
        compaction_policy: CompactionPolicy::FullDrain,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    };

    verify_cold_row_id_bounds_and_model(&uri, 0, &live, &deleted, &mut rng, &mut stats).await;

    const STEPS: usize = 28;
    for step in 1..=STEPS {
        // Guarantee every seed hits all 5 op classes + spilled L0 + L0->L1 flush + delete-only L1 + L2 drain,
        // while keeping the bulk of the walk genuinely randomized.
        let op = match step {
            3 => 5,  // spilled-L0 multi-fragment append (naturally exceeds 16 KiB inline L0 cap)
            6 => 1,  // update moving rows to new fragment with soft-deleted old copy
            7 => 4,  // flush L0 -> L1 so step 8 starts with a clean L0 tail
            8 => 2,  // delete (partial/whole)
            9 => 4,  // flush delete-only L0 -> L1 (verifies present empty RowIdBounds)
            14 => 3, // fragment compaction (compact_files Rewrite)
            18 => 6, // metadata compaction (L1 -> L2 FullDrain)
            _ => rng.random_range(0..7),
        };

        match op {
            // 0: Small append (1..=2 fragments of 4 rows -> inline L0)
            0 => {
                let n_frags = rng.random_range(1..=2i32);
                let batches: Vec<RecordBatch> = (0..n_frags)
                    .map(|k| make_batch(next_id + k * 4, 4))
                    .collect();
                let rid_base = ds.manifest.next_row_id;
                let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), test_schema());
                ds.append(
                    reader,
                    Some(WriteParams {
                        max_rows_per_file: 4,
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
                for offset in 0..(n_frags * 4) {
                    let id = next_id + offset;
                    live.insert(rid_base + offset as u64, (id, format!("r-{id}")));
                }
                next_id += n_frags * 4;
                stats.appends_executed += 1;
            }
            // 1: Update (RewriteRows -> preserves _rowid, soft-deletes old copy, writes live copy in new frag)
            1 if !live.is_empty() => {
                let keys: Vec<u64> = live.keys().copied().collect();
                let pick_n = rng.random_range(1..=3usize).min(keys.len());
                let mut picked_ids = Vec::with_capacity(pick_n);
                let mut picked_rids = Vec::with_capacity(pick_n);
                for _ in 0..pick_n {
                    let rid = keys[rng.random_range(0..keys.len())];
                    if !picked_rids.contains(&rid) {
                        picked_rids.push(rid);
                        picked_ids.push(live[&rid].0);
                    }
                }
                let pred = picked_ids
                    .iter()
                    .map(|id| id.to_string())
                    .collect::<Vec<_>>()
                    .join(", ");
                let new_label = format!("upd_s{step}");
                let res = UpdateBuilder::new(Arc::new(ds))
                    .update_where(&format!("id IN ({pred})"))
                    .unwrap()
                    .set("label", &format!("'{new_label}'"))
                    .unwrap()
                    .build()
                    .unwrap()
                    .execute()
                    .await
                    .unwrap();
                ds = Arc::try_unwrap(res.new_dataset).unwrap_or_else(|a| (*a).clone());
                for rid in picked_rids {
                    if let Some(entry) = live.get_mut(&rid) {
                        entry.1 = new_label.clone();
                    }
                }
                stats.updates_executed += 1;
            }
            // 2: Delete (partial single/multi-row OR whole-fragment delete)
            2 if live.len() > 8 => {
                let whole_frag = rng.random_bool(0.4);
                let to_delete_rids: Vec<u64> = if whole_frag {
                    let frags = ds.resolve_fragments().await.unwrap();
                    let mut chosen = Vec::new();
                    for _ in 0..frags.len() {
                        let frag = &frags[rng.random_range(0..frags.len())];
                        let seq = load_row_id_sequence(&ds, frag).await.unwrap();
                        let frag_live: Vec<u64> =
                            seq.iter().filter(|r| live.contains_key(r)).collect();
                        if !frag_live.is_empty() && live.len() - frag_live.len() >= 8 {
                            chosen = frag_live;
                            break;
                        }
                    }
                    chosen
                } else {
                    let keys: Vec<u64> = live.keys().copied().collect();
                    let pick_n = rng.random_range(1..=2usize).min(live.len() - 8);
                    let mut picked = Vec::with_capacity(pick_n);
                    for _ in 0..pick_n {
                        let rid = keys[rng.random_range(0..keys.len())];
                        if !picked.contains(&rid) {
                            picked.push(rid);
                        }
                    }
                    picked
                };
                if !to_delete_rids.is_empty() {
                    let pred = to_delete_rids
                        .iter()
                        .map(|rid| live[rid].0.to_string())
                        .collect::<Vec<_>>()
                        .join(", ");
                    ds.delete(&format!("id IN ({pred})")).await.unwrap();
                    for rid in to_delete_rids {
                        live.remove(&rid);
                        deleted.insert(rid);
                    }
                    stats.deletes_executed += 1;
                }
            }
            // 3: Fragment compaction (compact_files Rewrite)
            3 => {
                let opts = CompactionOptions {
                    target_rows_per_fragment: 8,
                    ..Default::default()
                };
                let _ = compact_files(&mut ds, opts, None).await.unwrap();
                stats.rewrites_executed += 1;
            }
            // 4: Flush L0 -> L1 without draining L1 to L2
            4 => {
                let _ = ds
                    .compact_metadata(LsmDomain::Frag, Some(l0_to_l1_cfg.clone()))
                    .await
                    .unwrap();
                stats.flushes_executed += 1;
            }
            // 5: Spilled-L0 append (180 single-row fragments naturally exceeds 16 KiB inline_l0_bytes)
            5 => {
                const SPILL_FRAGS: i32 = 180;
                let batch = make_batch(next_id, SPILL_FRAGS);
                let rid_base = ds.manifest.next_row_id;
                let reader = RecordBatchIterator::new(vec![Ok(batch)], test_schema());
                ds.append(
                    reader,
                    Some(WriteParams {
                        max_rows_per_file: 1,
                        ..Default::default()
                    }),
                )
                .await
                .unwrap();
                for offset in 0..SPILL_FRAGS {
                    let id = next_id + offset;
                    live.insert(rid_base + offset as u64, (id, format!("r-{id}")));
                }
                next_id += SPILL_FRAGS;
                stats.appends_executed += 1;
            }
            // 6: Full L1 -> L2 metadata drain
            _ => {
                while ds
                    .compact_metadata(LsmDomain::Frag, Some(full_drain.clone()))
                    .await
                    .unwrap()
                {}
                stats.drains_executed += 1;
            }
        }

        verify_cold_row_id_bounds_and_model(&uri, step, &live, &deleted, &mut rng, &mut stats)
            .await;
    }

    assert!(stats.l2_leaves_checked > 0, "seed {seed:x}: {stats:?}");
    assert!(
        stats.l1_packs_checked > 0 && stats.l1_leaves_checked > 0,
        "seed {seed:x}: {stats:?}"
    );
    assert!(
        stats.spilled_l0_packs_checked > 0 && stats.spilled_l0_leaves_checked > 0,
        "seed {seed:x}: {stats:?}"
    );
    assert!(stats.inline_l0_seen > 0, "seed {seed:x}: {stats:?}");
    assert!(
        stats.empty_delta_bounds_checked > 0,
        "seed {seed:x}: expected delete/remove-only delta bounds check: {stats:?}"
    );
    assert!(
        stats.updates_executed > 0 && stats.deletes_executed > 0 && stats.rewrites_executed > 0,
        "seed {seed:x}: {stats:?}"
    );
    assert_eq!(
        stats.bitmap_checks,
        STEPS + 1,
        "seed {seed:x}: expected fragment_bitmap vs leaf IDs check on initial + every step: {stats:?}"
    );
}

#[tokio::test]
async fn live_fragment_ids_swapped_id_same_count_detected() {
    use lance_table::io::manifest_lsm::{decode_roaring_bitmap_strict, encode_roaring_bitmap};

    let mut fx = setup_corrupt_bounds_fixture("live-bitmap-swap").await;
    // Delete whole fragment 10 (rows 40..44) and compact into L2 so `10` is a retired hole
    // strictly below `max_fragment_id` (63), with `total_fragments == 63`.
    fx.ds.delete("id IN (40, 41, 42, 43)").await.unwrap();
    compact_frag_and_idx(&mut fx.ds).await;
    let valid_sb = fx
        .ds
        .lsm_reader()
        .load_superblock(&fx.ds.manifest)
        .await
        .unwrap()
        .superblock;

    // Baseline: untouched superblock passes the leaf-free bitmap vs leaf-scan check.
    let clean_cold = DatasetBuilder::from_uri(&fx.uri)
        .with_session(Arc::new(lance::session::Session::new(
            0,
            0,
            Default::default(),
        )))
        .load()
        .await
        .unwrap();
    check_fragment_bitmap_matches_leaves(&clean_cold)
        .await
        .expect("untouched superblock must pass fragment_bitmap vs leaf IDs check");

    // Mutate FragmentDomainRoot.live_fragment_ids by swapping live ID 7 -> retired ID 10
    // (<= max_fragment_id = 63) while keeping cardinality identical to `total_fragments` (63 == 63).
    let mut swapped_sb = valid_sb.clone();
    let frag_root = swapped_sb.fragment_root.as_mut().unwrap();
    let mut live_bm = decode_roaring_bitmap_strict(
        &frag_root.live_fragment_ids,
        "fragment_root.live_fragment_ids",
    )
    .unwrap();
    let orig_len = live_bm.len();
    assert_eq!(orig_len, 63);
    assert!(
        live_bm.remove(7),
        "expected fragment 7 in live_fragment_ids"
    );
    assert!(
        live_bm.insert(10),
        "expected retired fragment 10 absent before swap"
    );
    assert_eq!(
        live_bm.len(),
        orig_len,
        "swapped bitmap must preserve exact total_fragments cardinality"
    );
    frag_root.live_fragment_ids = encode_roaring_bitmap(&live_bm).unwrap();

    let sb_ref = write_raw_superblock(&fx.store, &fx.base_path, &swapped_sb).await;
    let swapped_ds = dataset_with_superblock(&clean_cold, sb_ref);

    // Leaf-free `fragment_bitmap()` succeeds because len == total_fragments AND max <= max_fragment_id,
    // returning the swapped ID set — proving count/watermark checks alone cannot catch this swap.
    let bm = swapped_ds
        .table_view()
        .resolve_fragment_bitmap()
        .await
        .expect("cardinality- and max_fragment_id-preserving swap passes header checks");
    assert_eq!(bm.len(), orig_len);
    assert!(bm.contains(10) && !bm.contains(7));

    // Comparing `fragment_bitmap()` against the fragment IDs read from all leaves MUST fail
    // and report the exact swapped IDs.
    let err = check_fragment_bitmap_matches_leaves(&swapped_ds)
        .await
        .expect_err("swapped live_fragment_ids must fail fragment_bitmap vs leaf IDs comparison");
    assert!(
        err.contains("bitmap_len=63, leaf_len=63")
            && err.contains("only_in_bitmap=[10]")
            && err.contains("only_in_leaves=[7]"),
        "unexpected mismatch error: {err}"
    );
}
