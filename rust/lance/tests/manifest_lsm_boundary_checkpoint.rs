// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM Boundary Checkpoint proof suite for R1 (Read boundary),
//! W1 (Write boundary — Append + shared fresh-row init), W2 (Write
//! boundary — Rewrite logical preparation), and W3 (Write boundary — Delete
//! logical preparation with narrow deletion-file mutations).
//!
//! Proves with BOTH caching enabled (`Session::default()`) and caching disabled
//! (`Session::new(0, 0, Default::default()).with_lsm_sst_cache(SstCache::with_capacity(0))`):
//! 1. Ordinary automatic-ID LSM `Append` commits perform ZERO parent fragment
//!    SST reads, ZERO index SST reads, and ZERO parent inventory hydration;
//!    pre-reserved duplicate-ID and stale-indexed-ID collisions are rejected
//!    cleanly with dataset version unchanged.
//! 2. Scoped LSM `take` reads (contiguous, single-fragment non-contiguous,
//!    sorted multi-fragment, reordered with duplicates, positional `Indices`,
//!    and stable `RowIds` through both `Dataset::take_rows` and `TableView`)
//!    touch ONLY the necessary L2 SST pack(s), perform a SINGLE logical LSM
//!    fragment lookup (never 2) even with all caches disabled, and preserve
//!    exact missing-fragment errors.
//! 3. LSM `Operation::Rewrite` commits (plain auto-ID, with deletions, with
//!    recalculated BTree index via `commit_compaction`, with deferred v0 FRI,
//!    and with tagged v1 FRI) touch ONLY the touched L2 pack(s) when no
//!    disjoint-bitmap probe or planning-layer hydration runs — and candidly
//!    measures remaining broad-read/hydration triggers (`plan_groups` full
//!    hydration, tagged v1 FRI disjoint-index probing, cold multi-lookup
//!    amplification on 0-cap `SstCache`, and monotonic non-sticky feature flags).
//! 4. LSM `Operation::Delete` commits (partial delete emitting compact
//!    `ReplaceDeletionFile`, inline deletions setting `FLAG_INLINE_DELETIONS`,
//!    whole-fragment delete emitting `RemoveFragment` with `affected_rows`,
//!    single-segment BTree index with 0 coverage probes, multi-segment BTree
//!    index with bounded `resolve_multi_segment_live_coverage` probing, and
//!    narrow-mutation concurrent rebase over `DataReplacement` + `Append`)
//!    route through the exact same pure `Transaction::prepare_delete` as Flat
//!    and candidly separate predicate scan cost (e.g. `DeleteBuilder` calling
//!    `get_row_id_index` -> 4/4 full hydration on stable-row-ID tables) from
//!    scoped commit preparation (1/4 pack).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::index::DatasetIndexRemapperOptions;
use lance::dataset::optimize::{
    CompactionGroup, CompactionOptions, CompactionTask, DefaultCompactionPlanner, TaskData,
    commit_compaction,
};
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::{CommitBuilder, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::session::Session;
use lance_core::Error;
use lance_core::utils::address::RowAddress;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::{IOTracker, IoStats};
use lance_table::feature_flags::{
    FLAG_DELETION_FILES, FLAG_FRAGMENT_REUSE_INDEX, FLAG_INLINE_DELETIONS,
};
use lance_table::format::{Fragment, IndexMetadata, pb};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmConfig, LsmReadDiagnosticsSnapshot, SstCache,
};
use lance_table::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;
use lance_table::transaction::{RewriteGroup, UpdateMap};
use lance_table_runtime::io::deletion::INLINE_DELETIONS_MAX_BYTES_CONFIG_KEY;
use lance_table_runtime::write::apply_deletions;
use lance_table_runtime::{TableView, TakeOptions, TakeProjection, TakeSelection};
use prost::Message;
use roaring::{RoaringBitmap, RoaringTreemap};
use rstest::rstest;

fn lsm_config_multipack() -> LsmConfig {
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

async fn create_multipack_lsm_dataset(
    uri: &str,
    num_fragments: i32,
    rows_per_fragment: i32,
    stable_row_ids: bool,
) -> Dataset {
    let schema = base_arrow_schema();
    let first = make_batch(0, rows_per_fragment);
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(first)], schema.clone()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .expect("create");
    for i in 1..num_fragments {
        let batch = make_batch(i * rows_per_fragment, rows_per_fragment);
        ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema.clone()),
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
    ds.upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
        .await
        .expect("upgrade to external LSM");
    assert!(ds.is_manifest_lsm());
    ds
}

async fn open_cold_tracked(uri: &str, cache_enabled: bool) -> (Arc<Dataset>, Arc<IOTracker>) {
    let tracker = Arc::new(IOTracker::default());
    let session = if cache_enabled {
        Session::default()
    } else {
        Session::new(0, 0, Default::default())
            .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)))
    };
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(session))
        .with_store_params(StorageParams {
            backend_wrappers: vec![tracker.clone()],
            ..Default::default()
        })
        .load()
        .await
        .expect("open cold tracked");
    (Arc::new(ds), tracker)
}

async fn frag_l2_pack_info(dataset: &Dataset) -> Vec<(String, u64, u64)> {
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
            (
                p.object
                    .as_ref()
                    .expect("pack object")
                    .relative_path
                    .clone(),
                p.min_fragment_id,
                p.max_fragment_id,
            )
        })
        .collect()
}

#[derive(Debug, Default)]
struct MetaGetSummary {
    total_meta_gets: usize,
    frag_l2_pack_gets: usize,
    distinct_frag_l2_packs: BTreeSet<String>,
    frag_sst_gets: usize,
    idx_sst_gets: usize,
    total_read_bytes: u64,
}

fn summarize_meta_gets(stats: &IoStats, l2_packs: &[(String, u64, u64)]) -> MetaGetSummary {
    let mut out = MetaGetSummary {
        total_read_bytes: stats.read_bytes,
        ..Default::default()
    };
    for rec in &stats.requests {
        if !rec.method.starts_with("get") {
            continue;
        }
        let path = rec.path.as_ref();
        if !path.contains("/_meta/") {
            continue;
        }
        out.total_meta_gets += 1;
        if let Some((pack_rel, _, _)) = l2_packs.iter().find(|(rel, _, _)| path.ends_with(rel)) {
            out.frag_l2_pack_gets += 1;
            out.distinct_frag_l2_packs.insert(pack_rel.clone());
        }
        let is_idx_sst = path.contains("/_meta/sst/ib-") || path.contains("/_meta/sst/id-");
        if path.contains("/_meta/sst/") && !is_idx_sst {
            out.frag_sst_gets += 1;
        }
        if is_idx_sst {
            out.idx_sst_gets += 1;
        }
    }
    out
}

#[derive(Debug, Clone, Copy)]
struct DiagDelta {
    superblock_gets: u64,
    superblock_bytes: u64,
    superblock_hits: u64,
    superblock_misses: u64,
    leaf_hits: u64,
    leaf_misses: u64,
    pack_dict_hits: u64,
    pack_dict_misses: u64,
    pack_whole_gets: u64,
    pack_whole_bytes: u64,
    leaf_range_gets: u64,
    leaf_range_bytes: u64,
    dict_range_bytes: u64,
    ipc_decodes: u64,
    ipc_decode_bytes: u64,
}

impl DiagDelta {
    fn between(before: LsmReadDiagnosticsSnapshot, after: LsmReadDiagnosticsSnapshot) -> Self {
        Self {
            superblock_gets: after.superblock_misses - before.superblock_misses,
            superblock_bytes: 0,
            superblock_hits: after.superblock_hits - before.superblock_hits,
            superblock_misses: after.superblock_misses - before.superblock_misses,
            leaf_hits: after.leaf_hits - before.leaf_hits,
            leaf_misses: after.leaf_misses - before.leaf_misses,
            pack_dict_hits: after.pack_dict_hits - before.pack_dict_hits,
            pack_dict_misses: after.pack_dict_misses - before.pack_dict_misses,
            pack_whole_gets: after.whole_pack_reads - before.whole_pack_reads,
            pack_whole_bytes: after.whole_pack_bytes - before.whole_pack_bytes,
            leaf_range_gets: after.range_reads - before.range_reads,
            leaf_range_bytes: after.range_bytes - before.range_bytes,
            dict_range_bytes: 0,
            ipc_decodes: after.ipc_decodes - before.ipc_decodes,
            ipc_decode_bytes: 0,
        }
    }

    /// Logical `load_superblock` invocations:
    /// each cold miss performs 1 object-store GET (with double-checked cache lookup),
    /// while each warm cache hit increments `superblock_hits` once with 0 GETs.
    fn logical_superblock_calls(&self) -> u64 {
        self.superblock_hits + self.superblock_gets
    }

    fn leaf_lookups(&self) -> u64 {
        self.leaf_hits + self.leaf_misses
    }

    fn meta_read_bytes(&self) -> u64 {
        self.superblock_bytes
            + self.pack_whole_bytes
            + self.leaf_range_bytes
            + self.dict_range_bytes
    }
}

fn record_metric(label: &str, cache_enabled: bool, io: &MetaGetSummary, diag: &DiagDelta) {
    if let Ok(path) = std::env::var("LANCE_CHECKPOINT_METRICS_OUT") {
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
        {
            let _ = writeln!(
                f,
                "{label} | cache={cache_enabled} | meta_gets={} | pack_gets={} ({}/4 distinct) | sb_calls={} (hits={}, gets={}) | leaf_lookups={} (hits={}, misses={}) | ipc_decodes={} ({}B) | meta_bytes={} | total_read_bytes={}",
                io.total_meta_gets,
                io.frag_l2_pack_gets,
                io.distinct_frag_l2_packs.len(),
                diag.logical_superblock_calls(),
                diag.superblock_hits,
                diag.superblock_gets,
                diag.leaf_lookups(),
                diag.leaf_hits,
                diag.leaf_misses,
                diag.ipc_decodes,
                diag.ipc_decode_bytes,
                diag.meta_read_bytes(),
                io.total_read_bytes,
            );
        }
    }
}

fn diag_snapshot(ds: &Dataset) -> LsmReadDiagnosticsSnapshot {
    ds.lsm_reader().cache().diagnostics().snapshot()
}

#[rstest]
#[case::cache_enabled(true)]
#[case::cache_disabled(false)]
#[tokio::test]
async fn checkpoint_auto_id_append_zero_parent_fragment_reads(#[case] cache_enabled: bool) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let mut ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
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

    let l2_packs = frag_l2_pack_info(&ds).await;
    assert_eq!(
        l2_packs.len(),
        4,
        "expected 4 L2 fragment packs, got {}",
        l2_packs.len()
    );
    let prev_version = ds.version_id();
    let prev_max_frag = ds.manifest().max_fragment_id.expect("max_fragment_id");
    let prev_next_row_id = ds.manifest().next_row_id;

    // 1. Cold ordinary automatic-ID Append (id == 0) on a multi-pack indexed Manifest LSM table.
    let (cold_arc, tracker) = open_cold_tracked(&uri, cache_enabled).await;
    let _ = tracker.incremental_stats();

    let appended_batch = make_batch(10_000, 4);
    let new_frag_files = lance::dataset::fragment::FileFragment::create(
        &uri,
        0,
        RecordBatchIterator::new(vec![Ok(appended_batch.clone())], appended_batch.schema()),
        Some(WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        }),
    )
    .await
    .expect("write fragment file");
    assert_eq!(new_frag_files.id, 0);

    // Isolate the commit path from FileFragment::create I/O.
    let _ = tracker.incremental_stats();
    let diag_before = diag_snapshot(&cold_arc);

    let tx = Transaction::new(
        cold_arc.version_id(),
        Operation::Append {
            fragments: vec![new_frag_files],
        },
        None,
    );
    let committed = CommitBuilder::new(Arc::clone(&cold_arc))
        .execute(tx)
        .await
        .expect("auto-ID LSM append");
    let stats = tracker.incremental_stats();
    let diag = DiagDelta::between(diag_before, diag_snapshot(&cold_arc));
    let io = summarize_meta_gets(&stats, &l2_packs);
    record_metric("append_auto_id", cache_enabled, &io, &diag);
    assert_eq!(
        io.frag_l2_pack_gets, 0,
        "auto-ID LSM Append must perform 0 parent L2 fragment pack GETs (cache_enabled={cache_enabled})"
    );
    assert_eq!(diag.meta_read_bytes(), 0);
    assert_eq!(
        io.frag_sst_gets, 0,
        "auto-ID LSM Append must perform 0 fragment SST GETs"
    );
    assert_eq!(
        io.idx_sst_gets, 0,
        "auto-ID LSM Append must perform 0 index SST GETs"
    );
    assert_eq!(
        diag.logical_superblock_calls(),
        0,
        "auto-ID LSM Append must perform 0 superblock lookups"
    );
    assert_eq!(
        diag.leaf_lookups(),
        0,
        "auto-ID LSM Append must perform 0 logical leaf lookups"
    );
    assert_eq!(
        diag.pack_dict_hits + diag.pack_dict_misses,
        0,
        "auto-ID LSM Append must perform 0 pack dict lookups"
    );
    assert_eq!(
        diag.ipc_decodes, 0,
        "auto-ID LSM Append must perform 0 fragment IPC decodes"
    );
    assert_eq!(committed.version_id(), prev_version + 1);
    assert_eq!(
        committed.manifest().max_fragment_id,
        Some(prev_max_frag + 1)
    );
    assert_eq!(committed.manifest().next_row_id, prev_next_row_id + 4);

    // Verify the appended fragment carries fresh row IDs + version metadata and reads cleanly.
    let added = TableView::from(&committed)
        .resolve_fragment(u64::from(prev_max_frag + 1))
        .await
        .expect("resolve new frag")
        .expect("new frag present");
    assert!(added.row_id_meta.is_some());
    assert!(added.created_at_version_meta.is_some());
    assert!(added.last_updated_at_version_meta.is_some());
    let taken = committed
        .take_rows(
            &[prev_next_row_id, prev_next_row_id + 3],
            committed.schema().project(&["id"]).unwrap(),
        )
        .await
        .expect("take appended rows");
    assert_eq!(
        taken["id"].as_primitive::<Int32Type>().values().as_ref(),
        &[10_000, 10_003]
    );

    // 2. Pre-reserved existing ID collision is rejected cleanly with 1/4 scoped lookup
    //    and leaves the committed dataset version unchanged.
    let (cold_dup, dup_tracker) = open_cold_tracked(&uri, cache_enabled).await;
    let _ = dup_tracker.incremental_stats();
    let dup_d0 = diag_snapshot(&cold_dup);
    let mut dup_frag = Fragment::new(0).with_physical_rows(4);
    dup_frag.files = added.files.clone();
    dup_frag.id = 5; // exists in pack 0
    let dup_err = CommitBuilder::new(Arc::clone(&cold_dup))
        .execute(Transaction::new(
            committed.version_id(),
            Operation::Append {
                fragments: vec![dup_frag],
            },
            None,
        ))
        .await
        .expect_err("duplicate pre-reserved ID must fail");
    assert!(matches!(dup_err, Error::InvalidInput { .. }), "{dup_err:?}");
    assert!(
        dup_err
            .to_string()
            .contains("Fragment ids must be unique, found duplicate 5"),
        "{dup_err}"
    );
    let dup_io = summarize_meta_gets(&dup_tracker.incremental_stats(), &l2_packs);
    let dup_diag = DiagDelta::between(dup_d0, diag_snapshot(&cold_dup));
    record_metric(
        "append_prereserved_dup_collision",
        cache_enabled,
        &dup_io,
        &dup_diag,
    );
    assert_eq!(
        dup_io.distinct_frag_l2_packs.len(),
        1,
        "pre-reserved ID check must touch only 1/4 scoped L2 pack, got {:?}",
        dup_io.distinct_frag_l2_packs
    );
    let reopened_after_dup = DatasetBuilder::from_uri(&uri).load().await.expect("reopen");
    assert_eq!(
        reopened_after_dup.version_id(),
        committed.version_id(),
        "rejected duplicate-ID append must leave dataset version unchanged"
    );

    // 3. Delete fragment 10 (leaving stale coverage in idx_id bitmap), then try
    //    claiming pre-reserved ID 10 -> rejected cleanly, dataset version unchanged.
    let mut del_ds = reopened_after_dup;
    del_ds
        .delete("id >= 40 AND id < 44")
        .await
        .expect("delete frag 10");
    let version_after_delete = del_ds.version_id();
    let (cold_claim, claim_tracker) = open_cold_tracked(&uri, cache_enabled).await;
    let _ = claim_tracker.incremental_stats();
    let mut stale_claim = Fragment::new(10).with_physical_rows(4);
    stale_claim.files = added.files.clone();
    let claim_err = CommitBuilder::new(cold_claim)
        .execute(Transaction::new(
            version_after_delete,
            Operation::Append {
                fragments: vec![stale_claim],
            },
            None,
        ))
        .await
        .expect_err("stale-indexed pre-reserved ID must fail");
    assert!(
        matches!(claim_err, Error::InvalidInput { .. }),
        "{claim_err:?}"
    );
    assert!(
        claim_err
            .to_string()
            .contains("Cannot claim fragment id 10: index idx_id"),
        "{claim_err}"
    );
    let reopened_after_claim = DatasetBuilder::from_uri(&uri).load().await.expect("reopen");
    assert_eq!(
        reopened_after_claim.version_id(),
        version_after_delete,
        "rejected stale-index claim must leave dataset version unchanged"
    );
}

#[rstest]
#[case::cache_enabled(true)]
#[case::cache_disabled(false)]
#[tokio::test]
async fn checkpoint_scoped_take_locality_and_single_lookup_reuse(#[case] cache_enabled: bool) {
    let dir = TempStrDir::default();
    let uri = dir.to_string();
    let ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
    let l2_packs = frag_l2_pack_info(&ds).await;
    assert_eq!(
        l2_packs.len(),
        4,
        "expected 4 L2 fragment packs, got {}",
        l2_packs.len()
    );

    let pack0 = &l2_packs[0];
    let pack2 = &l2_packs[2];
    let pack3 = &l2_packs[l2_packs.len() - 1];
    let f_pack0 = pack0.1 as u32;
    let f_pack2 = pack2.1 as u32;
    let f_pack3 = pack3.1 as u32;

    // (a) Contiguous single-fragment RowAddresses in pack 2: cold + warm repeat.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let proj = TakeProjection::try_new(
            Arc::new(cold.manifest().clone()),
            &cold.schema().project(&["id"]).unwrap(),
        )
        .unwrap();
        let addrs = [
            u64::from(RowAddress::new_from_parts(f_pack2, 0)),
            u64::from(RowAddress::new_from_parts(f_pack2, 1)),
            u64::from(RowAddress::new_from_parts(f_pack2, 2)),
        ];
        let base_id = (f_pack2 * 4) as i32;

        // Cold run
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let batch = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&addrs),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .expect("contiguous take");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_contiguous_cold", cache_enabled, &io, &diag);
        assert!(diag.meta_read_bytes() > 0);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[base_id, base_id + 1, base_id + 2]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert_eq!(io.frag_l2_pack_gets, 1);
        assert_eq!(io.total_meta_gets, 2);
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.superblock_gets, 1);
        assert_eq!(diag.superblock_hits, 0);
        assert_eq!(diag.superblock_misses, 1);
        assert_eq!(diag.leaf_lookups(), 1);
        assert_eq!(diag.leaf_hits, 0);
        assert_eq!(diag.pack_whole_gets + diag.leaf_range_gets, 1);

        // Warm repeat on the same handle
        let _ = tracker.incremental_stats();
        let d1 = diag_snapshot(&cold);
        let batch2 = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&addrs),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .expect("warm contiguous take");
        let io2 = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag2 = DiagDelta::between(d1, diag_snapshot(&cold));
        record_metric("take_contiguous_warm", cache_enabled, &io2, &diag2);
        assert_eq!(
            batch2["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[base_id, base_id + 1, base_id + 2]
        );
        // Snapshot-scoped deduplication guarantees 0 duplicate storage GETs on repeat reads
        // on the same opened handle, even with 0-capacity session SstCache.
        assert_eq!(io2.frag_l2_pack_gets, 0);
        assert_eq!(io2.total_meta_gets, 0);
        assert_eq!(diag2.meta_read_bytes(), 0);
        assert_eq!(diag2.superblock_gets, 0);
        assert_eq!(diag2.leaf_misses, 0);
        assert_eq!(diag2.ipc_decodes, 0);
    }

    // (b) Single-fragment non-contiguous RowAddresses (pack 2) — single-fragment grouped fast path.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let proj = TakeProjection::try_new(
            Arc::new(cold.manifest().clone()),
            &cold.schema().project(&["id"]).unwrap(),
        )
        .unwrap();
        let addrs = [
            u64::from(RowAddress::new_from_parts(f_pack2, 0)),
            u64::from(RowAddress::new_from_parts(f_pack2, 3)),
        ];
        let batch = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&addrs),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .expect("single-fragment non-contiguous take");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_single_frag_grouped_cold", cache_enabled, &io, &diag);
        let base_id = (f_pack2 * 4) as i32;
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[base_id, base_id + 3]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert_eq!(io.frag_l2_pack_gets, 1);
        assert_eq!(io.total_meta_gets, 2);
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 1);
    }

    // (c) Sorted multi-fragment RowAddresses across pack 0 & pack 3 -> exactly 2/4 L2 packs.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let proj = TakeProjection::try_new(
            Arc::new(cold.manifest().clone()),
            &cold.schema().project(&["id"]).unwrap(),
        )
        .unwrap();
        let addrs = [
            u64::from(RowAddress::new_from_parts(f_pack0, 1)),
            u64::from(RowAddress::new_from_parts(f_pack3, 2)),
        ];
        let batch = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&addrs),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .expect("sorted multi-frag take");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_sorted_2pack_cold", cache_enabled, &io, &diag);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(f_pack0 * 4 + 1) as i32, (f_pack3 * 4 + 2) as i32]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 2);
        assert_eq!(io.frag_l2_pack_gets, 2);
        assert_eq!(io.total_meta_gets, 3);
        assert!(io.distinct_frag_l2_packs.contains(&pack0.0));
        assert!(io.distinct_frag_l2_packs.contains(&pack3.0));
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 2);
    }

    // (d) Unsorted/reordered RowAddresses with duplicates across pack 3 & pack 0 -> 2/4 L2 packs.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let proj = TakeProjection::try_new(
            Arc::new(cold.manifest().clone()),
            &cold.schema().project(&["id"]).unwrap(),
        )
        .unwrap();
        let addrs = [
            u64::from(RowAddress::new_from_parts(f_pack3, 3)),
            u64::from(RowAddress::new_from_parts(f_pack0, 0)),
            u64::from(RowAddress::new_from_parts(f_pack3, 3)),
        ];
        let batch = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&addrs),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .expect("reordered take");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_reordered_2pack_cold", cache_enabled, &io, &diag);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[
                (f_pack3 * 4 + 3) as i32,
                (f_pack0 * 4) as i32,
                (f_pack3 * 4 + 3) as i32
            ]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 2);
        assert_eq!(io.frag_l2_pack_gets, 2);
        assert_eq!(io.total_meta_gets, 3);
        assert!(io.distinct_frag_l2_packs.contains(&pack0.0));
        assert!(io.distinct_frag_l2_packs.contains(&pack3.0));
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 2);
    }

    // (e1) Positional offsets (`TakeSelection::Indices`) targeting 1 pack (pack 2):
    //      proves SINGLE logical fragment lookup (NOT 2), both cold and warm,
    //      even when all caches are disabled!
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let off = u64::from(f_pack2) * 4;
        let proj = cold.schema().project(&["id"]).unwrap();

        // Cold run
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let batch = cold
            .take(&[off + 2, off], proj.clone())
            .await
            .expect("positional offset take (1 pack)");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_indices_1pack_cold", cache_enabled, &io, &diag);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(off + 2) as i32, off as i32]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert_eq!(
            io.frag_l2_pack_gets, 1,
            "positional take must fetch the pack ONCE, not twice (cache_enabled={cache_enabled})"
        );
        assert_eq!(
            io.total_meta_gets, 2,
            "positional take must do 1 superblock + 1 pack GET (cache_enabled={cache_enabled})"
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(
            diag.logical_superblock_calls(),
            1,
            "positional take must do 1 logical superblock lookup, not 2"
        );
        assert_eq!(
            diag.leaf_lookups(),
            1,
            "positional take must do 1 logical leaf lookup, not 2"
        );
        assert_eq!(diag.superblock_hits, 0);
        assert_eq!(diag.leaf_hits, 0);

        // Warm repeat on the same handle
        let _ = tracker.incremental_stats();
        let d1 = diag_snapshot(&cold);
        let batch2 = cold
            .take(&[off + 2, off], proj)
            .await
            .expect("warm positional offset take (1 pack)");
        let io2 = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag2 = DiagDelta::between(d1, diag_snapshot(&cold));
        record_metric("take_indices_1pack_warm", cache_enabled, &io2, &diag2);
        assert_eq!(
            batch2["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(off + 2) as i32, off as i32]
        );
        // Snapshot-scoped deduplication guarantees 0 duplicate storage GETs on repeat reads
        // on the same opened handle, even with 0-capacity session SstCache.
        assert_eq!(io2.frag_l2_pack_gets, 0);
        assert_eq!(io2.total_meta_gets, 0);
        assert_eq!(diag2.meta_read_bytes(), 0);
        assert_eq!(diag2.superblock_gets, 0);
        assert_eq!(diag2.leaf_misses, 0);
        assert_eq!(diag2.ipc_decodes, 0);
    }

    // (e2) Positional offsets (`TakeSelection::Indices`) targeting 2 packs (pack 3 & pack 0, unsorted):
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let off0 = u64::from(f_pack0) * 4;
        let off3 = u64::from(f_pack3) * 4;
        let batch = cold
            .take(
                &[off3 + 3, off0 + 1, off3 + 3],
                cold.schema().project(&["id"]).unwrap(),
            )
            .await
            .expect("positional offset take (2 packs)");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_indices_2pack_cold", cache_enabled, &io, &diag);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(off3 + 3) as i32, (off0 + 1) as i32, (off3 + 3) as i32]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 2);
        assert_eq!(io.frag_l2_pack_gets, 2);
        assert_eq!(io.total_meta_gets, 3);
        assert!(io.distinct_frag_l2_packs.contains(&pack0.0));
        assert!(io.distinct_frag_l2_packs.contains(&pack3.0));
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 2);
    }

    // (f1) Stable row IDs via `Dataset::take_rows` (1 pack cold + warm & 2 packs cold):
    //      proves SINGLE logical fragment lookup (NOT 2), even with caching disabled!
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let rid = u64::from(f_pack2) * 4;
        let proj = cold.schema().project(&["id"]).unwrap();

        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let batch = cold
            .take_rows(&[rid + 3, rid + 1], proj.clone())
            .await
            .expect("stable row-id take_rows (1 pack)");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_rows_1pack_cold", cache_enabled, &io, &diag);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(rid + 3) as i32, (rid + 1) as i32]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert_eq!(
            io.frag_l2_pack_gets, 1,
            "Dataset::take_rows must fetch pack ONCE, not twice (cache_enabled={cache_enabled})"
        );
        assert_eq!(io.total_meta_gets, 2);
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 1);

        // Warm repeat on the same handle
        let _ = tracker.incremental_stats();
        let d1 = diag_snapshot(&cold);
        let batch2 = cold
            .take_rows(&[rid + 3, rid + 1], proj)
            .await
            .expect("warm stable row-id take_rows (1 pack)");
        let io2 = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag2 = DiagDelta::between(d1, diag_snapshot(&cold));
        record_metric("take_rows_1pack_warm", cache_enabled, &io2, &diag2);
        assert_eq!(
            batch2["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(rid + 3) as i32, (rid + 1) as i32]
        );
        // Snapshot-scoped deduplication guarantees 0 duplicate storage GETs on repeat reads
        // on the same opened handle, even with 0-capacity session SstCache.
        assert_eq!(io2.frag_l2_pack_gets, 0);
        assert_eq!(io2.total_meta_gets, 0);
        assert_eq!(diag2.meta_read_bytes(), 0);
        assert_eq!(diag2.superblock_gets, 0);
        assert_eq!(diag2.leaf_misses, 0);
    }

    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let rid0 = u64::from(f_pack0) * 4;
        let rid3 = u64::from(f_pack3) * 4;
        let batch = cold
            .take_rows(
                &[rid3 + 2, rid0 + 1],
                cold.schema().project(&["id"]).unwrap(),
            )
            .await
            .expect("stable row-id take_rows (2 packs)");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_rows_2pack_cold", cache_enabled, &io, &diag);
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(rid3 + 2) as i32, (rid0 + 1) as i32]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 2);
        assert_eq!(io.frag_l2_pack_gets, 2);
        assert_eq!(io.total_meta_gets, 3);
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 2);
    }

    // (f2) Stable row IDs directly via `TableView` (`TakeSelection::RowIds`, 1 pack):
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let proj = TakeProjection::try_new(
            Arc::new(cold.manifest().clone()),
            &cold.schema().project(&["id"]).unwrap(),
        )
        .unwrap();
        let rid = u64::from(f_pack2) * 4;
        let batch = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowIds(&[rid + 3, rid + 1]),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .expect("TableView TakeSelection::RowIds");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric(
            "take_tableview_rowids_1pack_cold",
            cache_enabled,
            &io,
            &diag,
        );
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(rid + 3) as i32, (rid + 1) as i32]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert_eq!(io.frag_l2_pack_gets, 1);
        assert_eq!(io.total_meta_gets, 2);
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 1);
    }

    // (f3) Hydrated LSM handle with caching disabled borrows directly from
    //      `cached_lsm_fragments()` with 0 `_meta/` GETs and 0 `SstCache` lookups.
    {
        let (hydrated, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = TableView::from(hydrated.as_ref())
            .resolve_fragments()
            .await
            .expect("hydrate LSM handle");
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&hydrated);
        let off = u64::from(f_pack2) * 4;
        let batch = hydrated
            .take(
                &[off + 1, off + 3],
                hydrated.schema().project(&["id"]).unwrap(),
            )
            .await
            .expect("hydrated positional take");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&hydrated));
        record_metric(
            "take_indices_hydrated_zero_meta_io",
            cache_enabled,
            &io,
            &diag,
        );
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[(off + 1) as i32, (off + 3) as i32]
        );
        assert_eq!(io.total_meta_gets, 0);
        assert_eq!(io.frag_l2_pack_gets, 0);
        assert_eq!(diag.logical_superblock_calls(), 0);
        assert_eq!(diag.leaf_lookups(), 0);
        assert_eq!(diag.ipc_decodes, 0);
    }

    // (f4) Positional `TakeSelection::Indices` with a live deletion vector in pack 2:
    //      proves single-lookup reuse + borrowed DV loading on external LSM.
    {
        let mut del_ds = DatasetBuilder::from_uri(&uri).load().await.expect("reopen");
        let deleted_id = (f_pack2 * 4 + 1) as i32;
        del_ds
            .delete(&format!("id = {deleted_id}"))
            .await
            .expect("delete 1 row in pack 2");
        let del_l2_packs = frag_l2_pack_info(&del_ds).await;
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let off = u64::from(f_pack2) * 4;
        // Row at physical offset 1 in f_pack2 is deleted, so visible offsets [off, off+1, off+2]
        // must map to physical ids [base, base+2, base+3].
        let batch = cold
            .take(
                &[off, off + 1, off + 2],
                cold.schema().project(&["id"]).unwrap(),
            )
            .await
            .expect("positional take with deletion vector");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &del_l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("take_indices_with_dv_1pack_cold", cache_enabled, &io, &diag);
        let base_id = (f_pack2 * 4) as i32;
        assert_eq!(
            batch["id"].as_primitive::<Int32Type>().values().as_ref(),
            &[base_id, base_id + 2, base_id + 3]
        );
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert_eq!(io.frag_l2_pack_gets, 1);
        assert_eq!(diag.logical_superblock_calls(), 1);
        assert_eq!(diag.leaf_lookups(), 1);
    }

    // (g) Missing-fragment exact error parity across contiguous, sorted, and reordered paths on LSM.
    {
        let (cold, _tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let proj = TakeProjection::try_new(
            Arc::new(cold.manifest().clone()),
            &cold.schema().project(&["id"]).unwrap(),
        )
        .unwrap();

        let contig_err = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&[u64::from(RowAddress::new_from_parts(999, 0))]),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            contig_err.contains("rowaddr start: ")
                && contig_err.contains("belongs to non-existent fragment: 999"),
            "{contig_err}"
        );

        let sorted_err = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&[
                    u64::from(RowAddress::new_from_parts(0, 0)),
                    u64::from(RowAddress::new_from_parts(999, 0)),
                ]),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            sorted_err.contains("rowaddr ")
                && !sorted_err.contains("rowaddr start:")
                && sorted_err.contains("belongs to non-existent fragment: 999"),
            "{sorted_err}"
        );

        let reorder_err = TableView::from(cold.as_ref())
            .take_with_options_with_io_stats(
                TakeSelection::RowAddresses(&[
                    u64::from(RowAddress::new_from_parts(999, 0)),
                    u64::from(RowAddress::new_from_parts(0, 0)),
                ]),
                &proj,
                TakeOptions::default(),
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            reorder_err.contains(
                "Unknown fragment id 999 in fragment filter; not part of the current dataset version"
            ),
            "{reorder_err}"
        );
    }
}

async fn execute_two_fragment_rewrite_task(
    ds: &Dataset,
    id0: u64,
    id1: u64,
    defer_index_remap: bool,
) -> lance::dataset::optimize::RewriteResult {
    let view = TableView::from(ds);
    let f0 = view
        .resolve_fragment(id0)
        .await
        .expect("resolve f0")
        .expect("f0 exists");
    let f1 = view
        .resolve_fragment(id1)
        .await
        .expect("resolve f1")
        .expect("f1 exists");
    let task = CompactionTask {
        task: TaskData::rewrite_fragments(vec![f0, f1]),
        read_version: ds.version_id(),
        options: CompactionOptions {
            target_rows_per_fragment: 64,
            defer_index_remap,
            ..Default::default()
        },
    };
    task.execute(ds).await.expect("execute 2-fragment task")
}

async fn build_tagged_v1_fri_intent(
    ds: &Dataset,
    old_fragments: &[Fragment],
    new_fragments: &[Fragment],
    changed_row_addrs: Vec<u8>,
) -> IndexMetadata {
    let _decoded = RoaringTreemap::deserialize_from(std::io::Cursor::new(&changed_row_addrs))
        .expect("valid changed_row_addrs");
    let to_digest = |f: &Fragment| pb::fragment_reuse_index_details::FragmentDigest {
        id: f.id,
        physical_rows: f.physical_rows.expect("physical_rows") as u64,
        num_deleted_rows: f
            .deletion_file
            .as_ref()
            .and_then(|d| d.num_deleted_rows)
            .unwrap_or(0) as u64,
    };
    let transition = pb::fragment_reuse_index_details::Transition {
        sources: old_fragments.iter().map(to_digest).collect(),
        destinations: new_fragments.iter().map(to_digest).collect(),
        mapping: Some(
            pb::fragment_reuse_index_details::transition::Mapping::OrderedCompaction(
                pb::fragment_reuse_index_details::OrderedCompaction { changed_row_addrs },
            ),
        ),
    };
    let existing_indices = ds.load_indices().await.expect("load indices");
    let existing_fri = existing_indices
        .iter()
        .find(|idx| idx.name == FRAG_REUSE_INDEX_NAME);
    let mut content = existing_fri
        .and_then(|entry| entry.index_details.as_ref())
        .map(|details| {
            pb::FragmentReuseIndexDetails::decode(details.value.as_slice())
                .expect("decode existing FRI details")
                .content
                .and_then(|c| match c {
                    pb::fragment_reuse_index_details::Content::Inline(inline) => Some(inline),
                    _ => None,
                })
                .unwrap_or_default()
        })
        .unwrap_or_default();
    let mut bitmap = existing_fri
        .and_then(|entry| entry.fragment_bitmap.clone())
        .unwrap_or_default();
    for digest in transition
        .sources
        .iter()
        .chain(transition.destinations.iter())
    {
        bitmap.insert(digest.id as u32);
    }
    content.transitions.push(transition);
    let details = pb::FragmentReuseIndexDetails {
        content: Some(pb::fragment_reuse_index_details::Content::Inline(content)),
    };
    IndexMetadata {
        uuid: uuid::Uuid::new_v4(),
        name: FRAG_REUSE_INDEX_NAME.to_string(),
        fields: vec![],
        dataset_version: ds.version_id(),
        fragment_bitmap: Some(bitmap),
        index_details: Some(Arc::new(prost_types::Any {
            type_url: "/lance.table.FragmentReuseIndexDetails".to_string(),
            value: details.encode_to_vec(),
        })),
        index_version: 1,
        created_at: None,
        base_id: None,
        files: None,
        covering_fields: vec![],
        minor_version: 0,
        clustering_id: None,
        local_fragment_aliases: Default::default(),
        metadata: Default::default(),
    }
}

#[rstest]
#[case::cache_enabled(true)]
#[case::cache_disabled(false)]
#[tokio::test]
async fn checkpoint_rewrite_scoped_locality_plain_and_deletions(#[case] cache_enabled: bool) {
    // Part 1: Plain Rewrite (no deletions, no overlays, no indices) compacting 2 fragments in pack 2.
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack0 = &l2_packs[0];
        let pack2 = &l2_packs[2];
        let f0 = pack2.1;
        let f1 = pack2.1 + 1;
        assert!(f1 <= pack2.2, "both source fragments must lie in pack 2");

        // Execute compaction task on an untracked handle to isolate commit-path I/O.
        let res = execute_two_fragment_rewrite_task(&ds, f0, f1, false).await;
        assert_eq!(res.new_fragments.len(), 1);
        assert_eq!(res.new_fragments[0].id, 0);

        let prev_version = ds.version_id();
        let prev_max_frag = ds.manifest().max_fragment_id.expect("max_fragment_id");
        let prev_next_row_id = ds.manifest().next_row_id;

        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);

        let committed = CommitBuilder::new(Arc::clone(&cold))
            .execute(Transaction::new(
                cold.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res.original_fragments.clone(),
                        new_fragments: res.new_fragments.clone(),
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: None,
                },
                None,
            ))
            .await
            .expect("plain LSM rewrite");

        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("rewrite_plain_auto_id_1pack", cache_enabled, &io, &diag);

        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            1,
            "plain Rewrite must touch only 1/4 L2 pack, got {:?}",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        // Snapshot-scoped deduplication reuses pack 2 between `initial_fragments_for_rebase`
        // and `build_lsm_rewrite_delta` with 0 duplicate storage GETs, even with 0-cap SstCache.
        assert_eq!(io.frag_l2_pack_gets, 1);
        assert_eq!(diag.leaf_misses, 1);
        assert_eq!(diag.leaf_lookups(), 1);

        let lsm_meta = committed
            .manifest()
            .manifest_lsm
            .as_ref()
            .expect("LSM metadata");
        assert_eq!(committed.version_id(), prev_version + 1);
        assert_eq!(lsm_meta.total_fragments, 63);
        assert_eq!(lsm_meta.visible_rows, 256);
        assert_eq!(
            committed.manifest().max_fragment_id,
            Some(prev_max_frag + 1)
        );
        assert_eq!(committed.manifest().next_row_id, prev_next_row_id);

        // Old fragments are retired and new compacted fragment serves all 8 rows by stable row ID.
        let view = TableView::from(&committed);
        assert!(view.resolve_fragment(f0).await.unwrap().is_none());
        assert!(view.resolve_fragment(f1).await.unwrap().is_none());
        let added = view
            .resolve_fragment(u64::from(prev_max_frag + 1))
            .await
            .unwrap()
            .expect("compacted fragment present");
        assert_eq!(added.physical_rows, Some(8));
        let start_rid = f0 * 4;
        let expected_ids: Vec<i32> = (start_rid as i32..start_rid as i32 + 8).collect();
        let rids: Vec<u64> = (start_rid..start_rid + 8).collect();
        let taken = committed
            .take_rows(&rids, committed.schema().project(&["id"]).unwrap())
            .await
            .expect("take rewritten rows");
        assert_eq!(
            taken["id"].as_primitive::<Int32Type>().values().as_ref(),
            expected_ids.as_slice()
        );

        // Error parity 1: empty `old_fragments` fails with InvalidInput (PR #9650 fix) & 0 pack GETs.
        let (cold_empty, empty_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = empty_tracker.incremental_stats();
        let empty_err = CommitBuilder::new(Arc::clone(&cold_empty))
            .execute(Transaction::new(
                committed.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: vec![],
                        new_fragments: vec![],
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: None,
                },
                None,
            ))
            .await
            .expect_err("empty old_fragments must fail");
        assert!(
            matches!(empty_err, Error::InvalidInput { .. }),
            "{empty_err:?}"
        );
        assert!(
            empty_err
                .to_string()
                .contains("Rewrite groups must contain at least one old fragment"),
            "{empty_err}"
        );
        let empty_io = summarize_meta_gets(&empty_tracker.incremental_stats(), &l2_packs);
        assert_eq!(empty_io.frag_l2_pack_gets, 0);

        // Error parity 2: missing source fragment fails with CommitConflict, version unchanged.
        let (cold_miss, _miss_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let miss_err = CommitBuilder::new(cold_miss)
            .execute(Transaction::new(
                committed.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: vec![Fragment::new(999)],
                        new_fragments: vec![],
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: None,
                },
                None,
            ))
            .await
            .expect_err("missing source must fail");
        assert!(
            matches!(miss_err, Error::CommitConflict { .. }),
            "{miss_err:?}"
        );
        assert!(
            miss_err.to_string().contains(
                "dataset does not contain a fragment a rewrite operation wants to replace: id=999"
            ),
            "{miss_err}"
        );

        // Error parity 3: pre-reserved output ID colliding with an untouched live fragment in pack 0
        // fails cleanly, touching only pack 0 + pack 2 (2/4 packs), leaving version unchanged.
        let f2 = pack2.1 + 2;
        let f3 = pack2.1 + 3;
        let res_dup = execute_two_fragment_rewrite_task(&committed, f2, f3, false).await;
        let mut bad_new = res_dup.new_fragments[0].clone();
        bad_new.id = pack0.1 + 5; // untouched non-zero live fragment in pack 0
        let (cold_dup, dup_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = dup_tracker.incremental_stats();
        let dup_d0 = diag_snapshot(&cold_dup);
        let dup_err = CommitBuilder::new(Arc::clone(&cold_dup))
            .execute(Transaction::new(
                committed.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res_dup.original_fragments,
                        new_fragments: vec![bad_new],
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: None,
                },
                None,
            ))
            .await
            .expect_err("colliding pre-reserved output ID must fail");
        assert!(matches!(dup_err, Error::InvalidInput { .. }), "{dup_err:?}");
        assert!(
            dup_err.to_string().contains(&format!(
                "Fragment ids must be unique, found duplicate {}",
                pack0.1 + 5
            )),
            "{dup_err}"
        );
        let dup_io = summarize_meta_gets(&dup_tracker.incremental_stats(), &l2_packs);
        let dup_diag = DiagDelta::between(dup_d0, diag_snapshot(&cold_dup));
        record_metric(
            "rewrite_prereserved_dup_collision_2pack",
            cache_enabled,
            &dup_io,
            &dup_diag,
        );
        assert_eq!(
            dup_io.distinct_frag_l2_packs.len(),
            2,
            "duplicate output ID check must touch only pack 0 + pack 2 (2/4), got {:?}",
            dup_io.distinct_frag_l2_packs
        );
        let reopened = DatasetBuilder::from_uri(&uri).load().await.expect("reopen");
        assert_eq!(reopened.version_id(), committed.version_id());
    }

    // Part 2: Rewrite compacting away the ONLY deletion file in the table.
    // Proves scoped 1/4-pack locality, accurate visible_rows delta accounting,
    // and candidly verifies monotonic non-sticky feature-flag preservation on LSM.
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let mut ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack2 = &l2_packs[2];
        let f0 = pack2.1;
        let f1 = pack2.1 + 1;
        let deleted_id = (f0 * 4 + 1) as i32;
        ds.delete(&format!("id = {deleted_id}"))
            .await
            .expect("delete 1 row in f0");
        assert_ne!(
            ds.manifest().reader_feature_flags & FLAG_DELETION_FILES,
            0,
            "delete must set FLAG_DELETION_FILES"
        );
        assert_eq!(
            ds.manifest().manifest_lsm.as_ref().unwrap().visible_rows,
            255
        );

        let res = execute_two_fragment_rewrite_task(&ds, f0, f1, false).await;
        assert_eq!(res.new_fragments.len(), 1);
        assert_eq!(res.new_fragments[0].physical_rows, Some(7));
        assert!(res.new_fragments[0].deletion_file.is_none());

        let del_l2_packs = frag_l2_pack_info(&ds).await;
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);

        let committed = CommitBuilder::new(Arc::clone(&cold))
            .execute(Transaction::new(
                cold.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res.original_fragments,
                        new_fragments: res.new_fragments,
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: None,
                },
                None,
            ))
            .await
            .expect("LSM rewrite compacting deletions");

        let io = summarize_meta_gets(&tracker.incremental_stats(), &del_l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("rewrite_with_deletions_1pack", cache_enabled, &io, &diag);

        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            1,
            "Rewrite with deletions must touch only 1/4 L2 pack, got {:?}",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        let lsm_meta = committed.manifest().manifest_lsm.as_ref().unwrap();
        assert_eq!(lsm_meta.total_fragments, 63);
        assert_eq!(lsm_meta.visible_rows, 255);
        // Honest monotonic-flag check: LSM delta commits OR extra_*_flags into parent,
        // so removing the table's last deletion file does NOT clear FLAG_DELETION_FILES.
        assert_ne!(
            committed.manifest().reader_feature_flags & FLAG_DELETION_FILES,
            0,
            "LSM delta commits preserve FLAG_DELETION_FILES monotonically"
        );
        assert_ne!(
            committed.manifest().writer_feature_flags & FLAG_DELETION_FILES,
            0,
            "LSM delta commits preserve FLAG_DELETION_FILES monotonically"
        );
        let total_rows = committed.count_rows(None).await.expect("count_rows");
        assert_eq!(total_rows, 255);
    }
}

#[rstest]
#[case::cache_enabled(true)]
#[case::cache_disabled(false)]
#[tokio::test]
async fn checkpoint_rewrite_indexed_and_broad_read_triggers(#[case] cache_enabled: bool) {
    // Part 1: Stable-row-ID indexed table (BTree idx_id across all 64 fragments, 4 L2 packs):
    //   (a) commit_compaction eager BTree remap (candidly proves 2/4 packs: pack 0 probed by
    //       `remap_deletes_all_indexed_rows` at lowest covered frag 0 + pack 2 for `Operation::Rewrite`)
    //   (b) commit_compaction with defer_index_remap=true (v0 FRI: strictly 1/4 pack!)
    //   (c) DefaultCompactionPlanner::plan_groups (candidly proves caller-side 4/4 full hydration!)
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let mut ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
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
        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack0 = &l2_packs[0];
        let pack2 = &l2_packs[2];

        // (a) Eager BTree remap via commit_compaction (f0, f1 in pack 2).
        //     BTree stores physical row addresses and eagerly remaps via `remap_index`,
        //     whose `remap_deletes_all_indexed_rows` calls `dataset.get_fragment(0)` (pack 0)
        //     before committing `Operation::Rewrite` (pack 2) -> 2/4 L2 packs, never 4/4.
        let f0 = pack2.1;
        let f1 = pack2.1 + 1;
        let res_recalc = execute_two_fragment_rewrite_task(&ds, f0, f1, false).await;
        let (cold_arc, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let mut cold = (*cold_arc).clone();
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);

        let opts_recalc = CompactionOptions {
            target_rows_per_fragment: 64,
            defer_index_remap: false,
            ..Default::default()
        };
        let metrics = commit_compaction(
            &mut cold,
            vec![res_recalc],
            Arc::new(DatasetIndexRemapperOptions::default()),
            &opts_recalc,
        )
        .await
        .expect("indexed eager BTree commit_compaction");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric(
            "rewrite_indexed_eager_btree_remap_2pack",
            cache_enabled,
            &io,
            &diag,
        );
        assert_eq!(metrics.fragments_removed, 2);
        assert_eq!(metrics.fragments_added, 1);
        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            2,
            "eager BTree commit_compaction touches pack 0 (remap_deletes_all_indexed_rows) + pack 2 (Rewrite), got {:?}",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack0.0));
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        if cache_enabled {
            assert_eq!(io.frag_l2_pack_gets, 2);
        } else {
            assert_eq!(io.frag_l2_pack_gets, 3);
        }

        // Verify idx_id bitmap was updated to drop f0/f1 and include the newly reserved fragment.
        let new_frag_id = cold.manifest().max_fragment_id.expect("max_fragment_id");
        let indices = cold.load_indices().await.expect("load indices");
        let idx = indices
            .iter()
            .find(|i| i.name == "idx_id")
            .expect("idx_id present");
        let bmp = idx.fragment_bitmap.as_ref().expect("idx_id bitmap");
        assert!(!bmp.contains(f0 as u32));
        assert!(!bmp.contains(f1 as u32));
        assert!(bmp.contains(new_frag_id));

        // Indexed filter query over compacted rows returns exact values.
        let min_id = (f0 * 4) as i32;
        let max_id = (f0 * 4 + 7) as i32;
        let batches: Vec<RecordBatch> = cold
            .scan()
            .project(&["id"])
            .unwrap()
            .filter(&format!("id >= {min_id} AND id <= {max_id}"))
            .unwrap()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let mut got_ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
            .collect();
        got_ids.sort_unstable();
        assert_eq!(got_ids, (min_id..=max_id).collect::<Vec<_>>());

        // (a2) Direct `Operation::Rewrite` commit on the SAME indexed table (dropping rewritten
        //      fragments from `idx_id` without invoking `remap_index`): proves the Rewrite commit
        //      path itself reads ONLY 1/4 L2 pack (`pack 2`) even when user indices are maintained!
        let f6 = pack2.1 + 6;
        let f7 = pack2.1 + 7;
        let res_direct = execute_two_fragment_rewrite_task(&cold, f6, f7, false).await;
        let (cold_direct, direct_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = direct_tracker.incremental_stats();
        let d0_direct = diag_snapshot(&cold_direct);
        let committed_direct = CommitBuilder::new(Arc::clone(&cold_direct))
            .execute(Transaction::new(
                cold_direct.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res_direct.original_fragments,
                        new_fragments: res_direct.new_fragments,
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: None,
                },
                None,
            ))
            .await
            .expect("direct indexed LSM rewrite");
        let direct_io = summarize_meta_gets(&direct_tracker.incremental_stats(), &l2_packs);
        let direct_diag = DiagDelta::between(d0_direct, diag_snapshot(&cold_direct));
        record_metric(
            "rewrite_indexed_direct_commit_1pack",
            cache_enabled,
            &direct_io,
            &direct_diag,
        );
        assert_eq!(
            direct_io.distinct_frag_l2_packs.len(),
            1,
            "direct indexed Operation::Rewrite commit must touch only 1/4 L2 pack, got {:?}",
            direct_io.distinct_frag_l2_packs
        );
        assert!(direct_io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(direct_io.frag_l2_pack_gets, 1);
        let direct_indices = committed_direct.load_indices().await.expect("load indices");
        let direct_bmp = direct_indices
            .iter()
            .find(|i| i.name == "idx_id")
            .expect("idx_id")
            .fragment_bitmap
            .as_ref()
            .expect("bitmap");
        assert!(!direct_bmp.contains(f6 as u32));
        assert!(!direct_bmp.contains(f7 as u32));
        let cold = committed_direct;

        // (b) Deferred v0 FRI Rewrite (`defer_index_remap = true`) on f2, f3 in pack 2.
        let f2 = pack2.1 + 2;
        let f3 = pack2.1 + 3;
        let res_fri = execute_two_fragment_rewrite_task(&cold, f2, f3, true).await;
        let l2_packs_v = frag_l2_pack_info(&cold).await;
        let (cold_fri_arc, fri_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let mut cold_fri = (*cold_fri_arc).clone();
        let _ = fri_tracker.incremental_stats();
        let d0_fri = diag_snapshot(&cold_fri);

        let opts_fri = CompactionOptions {
            target_rows_per_fragment: 64,
            defer_index_remap: true,
            ..Default::default()
        };
        let fri_metrics = commit_compaction(
            &mut cold_fri,
            vec![res_fri],
            Arc::new(DatasetIndexRemapperOptions::default()),
            &opts_fri,
        )
        .await
        .expect("v0 FRI commit_compaction");
        let fri_io = summarize_meta_gets(&fri_tracker.incremental_stats(), &l2_packs_v);
        let fri_diag = DiagDelta::between(d0_fri, diag_snapshot(&cold_fri));
        record_metric(
            "rewrite_indexed_v0_fri_1pack",
            cache_enabled,
            &fri_io,
            &fri_diag,
        );
        assert_eq!(fri_metrics.fragments_removed, 2);
        assert_eq!(fri_metrics.fragments_added, 1);
        assert_eq!(
            fri_io.distinct_frag_l2_packs.len(),
            1,
            "v0 FRI commit_compaction must touch only 1/4 L2 pack, got {:?}",
            fri_io.distinct_frag_l2_packs
        );
        assert!(fri_io.distinct_frag_l2_packs.contains(&pack2.0));
        if cache_enabled {
            assert_eq!(fri_io.frag_l2_pack_gets, 1);
        } else {
            // Snapshot-scoped dedup coalesces `initial_fragments_for_rebase` +
            // `build_lsm_rewrite_delta` into 1 GET (+ 1 GET on the post-commit validation).
            assert_eq!(fri_io.frag_l2_pack_gets, 2);
        }
        let fri_indices = cold_fri.load_indices().await.expect("load indices");
        assert!(
            fri_indices
                .iter()
                .any(|i| i.name == FRAG_REUSE_INDEX_NAME && i.index_version == 0),
            "expected v0 FRI entry after deferred stable-row-id compaction"
        );

        // (c) Honest caller-side hydration measurement: `DefaultCompactionPlanner::plan_groups`
        //     hydrates ALL 4/4 L2 packs via `resolve_file_fragments()` even when passed 2 fragment IDs.
        let f4 = pack2.1 + 4;
        let f5 = pack2.1 + 5;
        let view = TableView::from(&cold_fri);
        let frag4 = view.resolve_fragment(f4).await.unwrap().unwrap();
        let frag5 = view.resolve_fragment(f5).await.unwrap().unwrap();
        let (cold_plan, plan_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = plan_tracker.incremental_stats();
        let d0_plan = diag_snapshot(&cold_plan);
        let planner = DefaultCompactionPlanner::new(CompactionOptions {
            defer_index_remap: true,
            ..Default::default()
        })
        .unwrap();
        let plan = planner
            .plan_groups(
                &cold_plan,
                vec![CompactionGroup {
                    fragments: vec![frag4, frag5],
                    output_clustering_id: None,
                    output_metadata: HashMap::new(),
                }],
            )
            .await
            .expect("plan_groups");
        assert_eq!(plan.num_tasks(), 1);
        let plan_io = summarize_meta_gets(&plan_tracker.incremental_stats(), &l2_packs_v);
        let plan_diag = DiagDelta::between(d0_plan, diag_snapshot(&cold_plan));
        record_metric(
            "rewrite_plan_groups_2frags_full_hydration",
            cache_enabled,
            &plan_io,
            &plan_diag,
        );
        assert_eq!(
            plan_io.distinct_frag_l2_packs.len(),
            4,
            "candid check: plan_groups currently hydrates all 4/4 L2 packs via resolve_file_fragments()"
        );
    }

    // Part 2: Tagged v1 FRI on physical-row-ID (`stable_row_ids = false`) LSM table.
    // Proves:
    //   (a) Overlapping user index (`idx_id` covers all 64 frags -> NOT disjoint from pack 2):
    //       tagged v1 FRI Rewrite stays strictly scoped to 1/4 L2 pack (`pack 2`)!
    //   (b) Disjoint user index (`idx_val` covers packs 0..2 = frags 0..48, disjoint from pack 3):
    //       `undeferrable_rewrite_segments` probes all 48 IDs of `idx_val`, touching 4/4 packs!
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let schema = base_arrow_schema();
        let mut ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_batch(0, 4))], schema.clone()),
            &uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                enable_stable_row_ids: false,
                ..Default::default()
            }),
        )
        .await
        .expect("create");
        for i in 1..48 {
            ds = Dataset::write(
                RecordBatchIterator::new(vec![Ok(make_batch(i * 4, 4))], schema.clone()),
                &uri,
                Some(WriteParams {
                    mode: WriteMode::Append,
                    enable_stable_row_ids: false,
                    ..Default::default()
                }),
            )
            .await
            .expect("append 0..48");
        }
        let params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
        // idx_val covers ONLY fragments 0..48 (packs 0, 1, 2) -> disjoint from pack 3 (48..64)!
        ds.create_index(
            &["val"],
            IndexType::Scalar,
            Some("idx_val".into()),
            &params,
            true,
        )
        .await
        .expect("create partial idx_val");
        for i in 48..64 {
            ds = Dataset::write(
                RecordBatchIterator::new(vec![Ok(make_batch(i * 4, 4))], schema.clone()),
                &uri,
                Some(WriteParams {
                    mode: WriteMode::Append,
                    enable_stable_row_ids: false,
                    ..Default::default()
                }),
            )
            .await
            .expect("append 48..64");
        }
        // idx_id covers all 64 fragments (packs 0..3).
        ds.create_index(
            &["id"],
            IndexType::Scalar,
            Some("idx_id".into()),
            &params,
            true,
        )
        .await
        .expect("create full idx_id");
        ds.upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
            .await
            .expect("upgrade to LSM");

        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack2 = &l2_packs[2];
        let pack3 = &l2_packs[3];

        // (a) Tagged v1 FRI Rewrite in pack 2 (both idx_id and idx_val overlap {f0, f1} -> 1/4 pack!).
        let f0 = pack2.1;
        let f1 = pack2.1 + 1;
        let mut res_p2 = execute_two_fragment_rewrite_task(&ds, f0, f1, true).await;
        let reserved_p2 = CommitBuilder::new(Arc::new(ds.clone()))
            .execute(Transaction::new(
                ds.version_id(),
                Operation::ReserveFragments { num_fragments: 1 },
                None,
            ))
            .await
            .expect("reserve 1 frag for p2");
        res_p2.new_fragments[0].id =
            u64::from(reserved_p2.manifest().max_fragment_id.expect("max_frag"));
        let intent_p2 = build_tagged_v1_fri_intent(
            &reserved_p2,
            &res_p2.original_fragments,
            &res_p2.new_fragments,
            res_p2.row_addrs.expect("row_addrs"),
        )
        .await;

        let (cold_p2, tracker_p2) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker_p2.incremental_stats();
        let d0_p2 = diag_snapshot(&cold_p2);
        let committed_p2 = CommitBuilder::new(Arc::clone(&cold_p2))
            .execute(Transaction::new(
                cold_p2.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res_p2.original_fragments,
                        new_fragments: res_p2.new_fragments,
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: Some(intent_p2),
                },
                None,
            ))
            .await
            .expect("tagged v1 FRI rewrite (overlapping indices)");
        let io_p2 = summarize_meta_gets(&tracker_p2.incremental_stats(), &l2_packs);
        let diag_p2 = DiagDelta::between(d0_p2, diag_snapshot(&cold_p2));
        record_metric(
            "rewrite_tagged_v1_fri_overlapping_idx_1pack",
            cache_enabled,
            &io_p2,
            &diag_p2,
        );
        assert_ne!(
            committed_p2.manifest().reader_feature_flags & FLAG_FRAGMENT_REUSE_INDEX,
            0
        );
        assert_eq!(
            io_p2.distinct_frag_l2_packs.len(),
            1,
            "tagged v1 FRI Rewrite with overlapping user indices touches only 1/4 pack, got {:?}",
            io_p2.distinct_frag_l2_packs
        );
        assert!(io_p2.distinct_frag_l2_packs.contains(&pack2.0));

        // (b) Tagged v1 FRI Rewrite in pack 3: `idx_val` covers packs 0..2 (DISJOINT from pack 3),
        //     so `undeferrable_rewrite_segments` probes all 48 IDs of `idx_val` -> 4/4 L2 packs!
        let f3_0 = pack3.1;
        let f3_1 = pack3.1 + 1;
        let mut res_p3 = execute_two_fragment_rewrite_task(&committed_p2, f3_0, f3_1, true).await;
        let reserved_p3 = CommitBuilder::new(Arc::new(committed_p2.clone()))
            .execute(Transaction::new(
                committed_p2.version_id(),
                Operation::ReserveFragments { num_fragments: 1 },
                None,
            ))
            .await
            .expect("reserve 1 frag for p3");
        res_p3.new_fragments[0].id =
            u64::from(reserved_p3.manifest().max_fragment_id.expect("max_frag"));
        let intent_p3 = build_tagged_v1_fri_intent(
            &reserved_p3,
            &res_p3.original_fragments,
            &res_p3.new_fragments,
            res_p3.row_addrs.expect("row_addrs"),
        )
        .await;

        let (cold_p3, tracker_p3) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker_p3.incremental_stats();
        let d0_p3 = diag_snapshot(&cold_p3);
        let _committed_p3 = CommitBuilder::new(Arc::clone(&cold_p3))
            .execute(Transaction::new(
                cold_p3.version_id(),
                Operation::Rewrite {
                    groups: vec![RewriteGroup {
                        old_fragments: res_p3.original_fragments,
                        new_fragments: res_p3.new_fragments,
                    }],
                    rewritten_indices: vec![],
                    frag_reuse_index: Some(intent_p3),
                },
                None,
            ))
            .await
            .expect("tagged v1 FRI rewrite (disjoint user index broad probe)");
        let io_p3 = summarize_meta_gets(&tracker_p3.incremental_stats(), &l2_packs);
        let diag_p3 = DiagDelta::between(d0_p3, diag_snapshot(&cold_p3));
        record_metric(
            "rewrite_tagged_v1_fri_disjoint_idx_broad_probe",
            cache_enabled,
            &io_p3,
            &diag_p3,
        );
        assert_eq!(
            io_p3.distinct_frag_l2_packs.len(),
            4,
            "candid check: tagged v1 FRI with a disjoint user index spanning packs 0..2 probes all 4/4 packs"
        );
    }
}

async fn last_l0_frag_actions(ds: &Dataset) -> Vec<pb::FragmentDeltaAction> {
    let lsm = ds
        .manifest()
        .manifest_lsm
        .as_ref()
        .expect("manifest_lsm present");
    let entry = lsm
        .fragment_l0_tail
        .last()
        .expect("expected non-empty fragment_l0_tail");
    match entry.payload.as_ref().expect("L0 payload") {
        pb::fragment_l0_entry::Payload::InlineDelta(delta) => delta.actions.clone(),
        pb::fragment_l0_entry::Payload::SpilledPack(sst) => ds
            .lsm_reader()
            .read_all_frag_delta_sst(ds.manifest(), None, sst, false)
            .await
            .expect("read spilled L0 delta SST"),
    }
}

#[rstest]
#[case::cache_enabled(true)]
#[case::cache_disabled(false)]
#[tokio::test]
async fn checkpoint_delete_scoped_commit_vs_predicate_scan_locality(#[case] cache_enabled: bool) {
    // Part 1: Partial delete, inline delete, and whole-fragment delete on a 64-frag 4-L2-pack
    //         stable-row-ID table (commit path isolated from staging via `apply_deletions` +
    //         `CommitBuilder::execute`).
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack2 = &l2_packs[2];
        let f_partial = pack2.1;
        let f_inline = pack2.1 + 1;
        let f_whole = pack2.1 + 2;

        // (a) Partial delete in pack 2 (1 row of f_partial):
        //     stage deletions on untracked handle, then measure commit on cold tracked handle.
        let mut partial_addrs = RoaringTreemap::new();
        partial_addrs.insert(u64::from(RowAddress::new_from_parts(f_partial as u32, 1)));
        let staged_partial = apply_deletions(TableView::from(&ds), &partial_addrs)
            .await
            .expect("stage partial deletion");
        assert_eq!(staged_partial.updated_fragments.len(), 1);
        assert!(staged_partial.removed_fragment_ids.is_empty());

        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let committed_partial = CommitBuilder::new(Arc::clone(&cold))
            .with_affected_rows(partial_addrs.into())
            .execute(Transaction::new(
                cold.version_id(),
                Operation::Delete {
                    updated_fragments: staged_partial.updated_fragments,
                    deleted_fragment_ids: vec![],
                    predicate: format!("id = {}", f_partial * 4 + 1),
                },
                None,
            ))
            .await
            .expect("commit partial LSM delete");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("delete_partial_commit_1pack", cache_enabled, &io, &diag);

        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            1,
            "partial Delete commit must touch only 1/4 L2 pack, got {:?}",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(io.frag_l2_pack_gets, 1);
        assert_ne!(
            committed_partial.manifest().reader_feature_flags & FLAG_DELETION_FILES,
            0
        );
        assert_eq!(
            committed_partial.manifest().reader_feature_flags & FLAG_INLINE_DELETIONS,
            0
        );
        let lsm_meta = committed_partial.manifest().manifest_lsm.as_ref().unwrap();
        assert_eq!(lsm_meta.total_fragments, 64);
        assert_eq!(lsm_meta.total_rows, 256);
        assert_eq!(lsm_meta.visible_rows, 255);

        // Verify compact `ReplaceDeletionFile` action was emitted (not full `UpsertFragment`).
        let actions = last_l0_frag_actions(&committed_partial).await;
        assert_eq!(actions.len(), 1);
        assert_eq!(actions[0].fragment_id, f_partial);
        assert!(
            matches!(
                actions[0].action,
                Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
            ),
            "expected compact ReplaceDeletionFile action, got {:?}",
            actions[0].action
        );

        // (b) Inline deletion partial delete in pack 2 (f_inline):
        //     enable `lance.deletions.inline_max_bytes` and verify `FLAG_INLINE_DELETIONS` +
        //     `ReplaceDeletionFile` + 1/4-pack locality.
        let cfg_version = committed_partial.version_id();
        let updates = UpdateMap {
            update_entries: vec![
                (
                    INLINE_DELETIONS_MAX_BYTES_CONFIG_KEY.to_string(),
                    Some("4096".to_string()),
                )
                    .into(),
            ],
            replace: false,
        };
        let cfg_ds = CommitBuilder::new(Arc::new(committed_partial))
            .execute(Transaction::new(
                cfg_version,
                Operation::UpdateConfig {
                    config_updates: Some(updates),
                    table_metadata_updates: None,
                    schema_metadata_updates: None,
                    field_metadata_updates: HashMap::new(),
                },
                None,
            ))
            .await
            .expect("enable inline deletions");

        let mut inline_addrs = RoaringTreemap::new();
        inline_addrs.insert(u64::from(RowAddress::new_from_parts(f_inline as u32, 2)));
        let staged_inline = apply_deletions(TableView::from(&cfg_ds), &inline_addrs)
            .await
            .expect("stage inline deletion");
        assert_eq!(staged_inline.updated_fragments.len(), 1);
        assert!(
            staged_inline.updated_fragments[0]
                .deletion_file
                .as_ref()
                .expect("deletion_file")
                .is_inline()
        );

        let (cold_inl, inl_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = inl_tracker.incremental_stats();
        let d0_inl = diag_snapshot(&cold_inl);
        let committed_inl = CommitBuilder::new(Arc::clone(&cold_inl))
            .with_affected_rows(inline_addrs.into())
            .execute(Transaction::new(
                cold_inl.version_id(),
                Operation::Delete {
                    updated_fragments: staged_inline.updated_fragments,
                    deleted_fragment_ids: vec![],
                    predicate: format!("id = {}", f_inline * 4 + 2),
                },
                None,
            ))
            .await
            .expect("commit inline LSM delete");
        let inl_io = summarize_meta_gets(&inl_tracker.incremental_stats(), &l2_packs);
        let inl_diag = DiagDelta::between(d0_inl, diag_snapshot(&cold_inl));
        record_metric(
            "delete_inline_partial_commit_1pack",
            cache_enabled,
            &inl_io,
            &inl_diag,
        );
        assert_eq!(inl_io.distinct_frag_l2_packs.len(), 1);
        assert!(inl_io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_ne!(
            committed_inl.manifest().reader_feature_flags & FLAG_INLINE_DELETIONS,
            0,
            "inline deletion commit must set FLAG_INLINE_DELETIONS"
        );
        assert_ne!(
            committed_inl.manifest().writer_feature_flags & FLAG_INLINE_DELETIONS,
            0
        );
        let inl_meta = committed_inl.manifest().manifest_lsm.as_ref().unwrap();
        assert_eq!(inl_meta.total_fragments, 64);
        assert_eq!(inl_meta.total_rows, 256);
        assert_eq!(inl_meta.visible_rows, 254);
        let inl_actions = last_l0_frag_actions(&committed_inl).await;
        assert_eq!(inl_actions.len(), 1);
        assert!(
            matches!(
                inl_actions[0].action,
                Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
            ),
            "expected ReplaceDeletionFile for inline delete, got {:?}",
            inl_actions[0].action
        );

        // (c) Whole-fragment delete in pack 2 (f_whole) with `affected_rows`:
        //     `initial_fragments_for_rebase` skips lookup completely when
        //     `updated_fragments.is_empty() && affected_rows.is_some()`, so even with
        //     `cache_enabled = false` only 1 L2 pack GET occurs (solely inside
        //     `build_lsm_fragment_changes_delta`)!
        let mut whole_addrs = RoaringTreemap::new();
        for off in 0..4u32 {
            whole_addrs.insert(u64::from(RowAddress::new_from_parts(f_whole as u32, off)));
        }
        let prev_max_frag = committed_inl.manifest().max_fragment_id;
        let (cold_whole, whole_tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = whole_tracker.incremental_stats();
        let d0_whole = diag_snapshot(&cold_whole);
        let committed_whole = CommitBuilder::new(Arc::clone(&cold_whole))
            .with_affected_rows(whole_addrs.into())
            .execute(Transaction::new(
                cold_whole.version_id(),
                Operation::Delete {
                    updated_fragments: vec![],
                    deleted_fragment_ids: vec![f_whole],
                    predicate: format!("id >= {} AND id < {}", f_whole * 4, f_whole * 4 + 4),
                },
                None,
            ))
            .await
            .expect("commit whole-fragment LSM delete");
        let whole_io = summarize_meta_gets(&whole_tracker.incremental_stats(), &l2_packs);
        let whole_diag = DiagDelta::between(d0_whole, diag_snapshot(&cold_whole));
        record_metric(
            "delete_whole_frag_commit_1pack",
            cache_enabled,
            &whole_io,
            &whole_diag,
        );
        assert_eq!(whole_io.distinct_frag_l2_packs.len(), 1);
        assert!(whole_io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(
            whole_io.frag_l2_pack_gets, 1,
            "whole-fragment delete with affected_rows must do ONLY 1 pack GET even when cache=false"
        );
        let whole_meta = committed_whole.manifest().manifest_lsm.as_ref().unwrap();
        assert_eq!(whole_meta.total_fragments, 63);
        assert_eq!(whole_meta.total_rows, 252);
        assert_eq!(whole_meta.visible_rows, 250);
        assert_eq!(committed_whole.manifest().max_fragment_id, prev_max_frag);
        let whole_actions = last_l0_frag_actions(&committed_whole).await;
        assert_eq!(whole_actions.len(), 1);
        assert_eq!(whole_actions[0].fragment_id, f_whole);
        assert!(
            matches!(
                whole_actions[0].action,
                Some(pb::fragment_delta_action::Action::RemoveFragment(_))
            ),
            "expected RemoveFragment action, got {:?}",
            whole_actions[0].action
        );
        assert_eq!(committed_whole.count_rows(None).await.unwrap(), 250);
    }

    // Part 2: Candid scan-vs-commit separation on an indexed table (both stable_row_ids=true
    //         and stable_row_ids=false).
    //   - Single-segment BTree `idx_id` on `id`:
    //     * `DeleteBuilder` (`Dataset::delete("id = ...")`) on `stable_row_ids = true` calls
    //       `get_row_id_index` -> `resolve_fragments()` -> **4/4 packs** (full scan-side hydration!)
    //     * `DeleteBuilder` (`Dataset::delete("id = ...")`) on `stable_row_ids = false` skips
    //       `get_row_id_index` (`Ok(None)`) -> indexed point scan + scoped staging + scoped commit
    //       stays strictly **1/4 pack**!
    //     * Isolated `CommitBuilder::execute(Operation::Delete)` on the `stable_row_ids = true`
    //       indexed table stays strictly **1/4 pack** (0 coverage probes for single-segment index).
    {
        // (a) stable_row_ids = true with BTree `idx_id`
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let mut ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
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
        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack2 = &l2_packs[2];

        // Commit-only on indexed stable-row-ID table: 1/4 pack (0 probes for single-segment index)
        let f_commit = pack2.1;
        let mut addrs = RoaringTreemap::new();
        addrs.insert(u64::from(RowAddress::new_from_parts(f_commit as u32, 0)));
        let staged = apply_deletions(TableView::from(&ds), &addrs)
            .await
            .expect("stage indexed delete");
        let (cold_c, tracker_c) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker_c.incremental_stats();
        let d0_c = diag_snapshot(&cold_c);
        let committed_c = CommitBuilder::new(Arc::clone(&cold_c))
            .with_affected_rows(addrs.into())
            .execute(Transaction::new(
                cold_c.version_id(),
                Operation::Delete {
                    updated_fragments: staged.updated_fragments,
                    deleted_fragment_ids: vec![],
                    predicate: format!("id = {}", f_commit * 4),
                },
                None,
            ))
            .await
            .expect("indexed single-segment delete commit");
        let io_c = summarize_meta_gets(&tracker_c.incremental_stats(), &l2_packs);
        let diag_c = DiagDelta::between(d0_c, diag_snapshot(&cold_c));
        record_metric(
            "delete_indexed_single_seg_commit_1pack",
            cache_enabled,
            &io_c,
            &diag_c,
        );
        assert_eq!(io_c.distinct_frag_l2_packs.len(), 1);
        assert!(io_c.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(committed_c.count_rows(None).await.unwrap(), 255);

        // Full `Dataset::delete("id = ...")` via `DeleteBuilder` on the SAME stable-row-ID table:
        // candidly hydrates all 4/4 L2 packs during predicate scan because `DeleteBuilder` calls
        // `get_row_id_index` -> `resolve_fragments()`!
        let f_scan = pack2.1 + 1;
        let (cold_s_arc, tracker_s) = open_cold_tracked(&uri, cache_enabled).await;
        let mut cold_s = (*cold_s_arc).clone();
        let _ = tracker_s.incremental_stats();
        let d0_s = diag_snapshot(&cold_s);
        let del_res = cold_s
            .delete(&format!("id = {}", f_scan * 4 + 1))
            .await
            .expect("DeleteBuilder point predicate on stable-row-ID table");
        assert_eq!(del_res.num_deleted_rows, 1);
        let io_s = summarize_meta_gets(&tracker_s.incremental_stats(), &l2_packs);
        let diag_s = DiagDelta::between(d0_s, diag_snapshot(&cold_s));
        record_metric(
            "delete_builder_stable_ids_point_pred_4pack_scan",
            cache_enabled,
            &io_s,
            &diag_s,
        );
        assert_eq!(
            io_s.distinct_frag_l2_packs.len(),
            4,
            "candid check: DeleteBuilder on stable-row-ID table hydrates 4/4 packs via get_row_id_index"
        );

        // (b) Physical-row-ID (`stable_row_ids = false`) table with BTree `idx_id`:
        //     `DeleteBuilder` skips `get_row_id_index` (`Ok(None)`), BUT `Scanner::create_plan_inner`
        //     (`scanner/plan.rs:1532`) STILL hydrates all 4/4 packs via `resolve_fragments()` during
        //     filter-scan planning even for an indexed point predicate! Candidly assert & measure
        //     this scan-side hydration (4/4 packs) vs the scoped commit (1/4 pack)!
        let dir_phys = TempStrDir::default();
        let uri_phys = dir_phys.to_string();
        let mut ds_phys = create_multipack_lsm_dataset(&uri_phys, 64, 4, false).await;
        ds_phys
            .create_index(
                &["id"],
                IndexType::Scalar,
                Some("idx_id".into()),
                &params,
                true,
            )
            .await
            .expect("create physical idx_id");
        let phys_packs = frag_l2_pack_info(&ds_phys).await;
        assert_eq!(phys_packs.len(), 4);
        let phys_pack2 = &phys_packs[2];
        let (cold_p_arc, tracker_p) = open_cold_tracked(&uri_phys, cache_enabled).await;
        let mut cold_p = (*cold_p_arc).clone();
        let _ = tracker_p.incremental_stats();
        let d0_p = diag_snapshot(&cold_p);
        let del_p = cold_p
            .delete(&format!("id = {}", phys_pack2.1 * 4 + 2))
            .await
            .expect("DeleteBuilder point predicate on physical-row-ID table");
        assert_eq!(del_p.num_deleted_rows, 1);
        let io_p = summarize_meta_gets(&tracker_p.incremental_stats(), &phys_packs);
        let diag_p = DiagDelta::between(d0_p, diag_snapshot(&cold_p));
        record_metric(
            "delete_builder_physical_ids_point_pred_1pack_scan",
            cache_enabled,
            &io_p,
            &diag_p,
        );
        assert_eq!(
            io_p.distinct_frag_l2_packs.len(),
            1,
            "lazy Scanner::create_plan_inner now touches only 1/4 L2 packs on BTree-indexed DeleteBuilder point predicate"
        );
        assert!(io_p.distinct_frag_l2_packs.contains(&phys_pack2.0));
        assert_eq!(cold_p.count_rows(None).await.unwrap(), 255);
    }
}

#[rstest]
#[case::cache_enabled(true)]
#[case::cache_disabled(false)]
#[tokio::test]
async fn checkpoint_delete_multi_segment_probe_and_concurrent_rebase(#[case] cache_enabled: bool) {
    // Part 1: Multi-segment untagged index pruning on LSM Delete.
    //         Index `idx_multi` has 2 segments:
    //           - seg_live covers pack 0 (frags 0..16) + pack 1 (frags 16..32)
    //           - seg_dead covers ONLY frag `pack2.1` (in pack 2)
    //         Deleting whole fragment `pack2.1`:
    //           - `seg_dead` becomes empty (0 probes needed, remaining bitmap is empty!)
    //           - `seg_live` probes ONLY its lowest surviving ID (frag 0 in pack 0), NOT pack 1/3!
    //         Total L2 packs touched: strictly 2/4 (pack 2 for delete + pack 0 for 1-ID probe),
    //         `seg_dead` is pruned, `seg_live` is kept!
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let ds = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
        let l2_packs = frag_l2_pack_info(&ds).await;
        assert_eq!(l2_packs.len(), 4);
        let pack0 = &l2_packs[0];
        let pack2 = &l2_packs[2];
        let f_dead = pack2.1;

        let make_seg = |bitmap: RoaringBitmap| IndexMetadata {
            uuid: uuid::Uuid::new_v4(),
            name: "idx_multi".to_string(),
            fields: vec![0],
            dataset_version: ds.version_id(),
            fragment_bitmap: Some(bitmap),
            index_details: Some(Arc::new(prost_types::Any {
                type_url: "type.googleapis.com/lance.table.BTreeIndexDetails".to_string(),
                value: Vec::new(),
            })),
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            covering_fields: vec![],
            minor_version: 0,
            clustering_id: None,
            local_fragment_aliases: Default::default(),
            metadata: Default::default(),
        };
        let seg_live = make_seg(RoaringBitmap::from_iter(0u32..32));
        let seg_dead = make_seg(RoaringBitmap::from_iter([f_dead as u32]));
        let ds_version = ds.version_id();
        let _ds_with_multi = CommitBuilder::new(Arc::new(ds))
            .execute(Transaction::new(
                ds_version,
                Operation::CreateIndex {
                    new_indices: vec![seg_live.clone(), seg_dead.clone()],
                    removed_indices: vec![],
                },
                None,
            ))
            .await
            .expect("register multi-segment index");

        let mut dead_addrs = RoaringTreemap::new();
        for off in 0..4u32 {
            dead_addrs.insert(u64::from(RowAddress::new_from_parts(f_dead as u32, off)));
        }
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let committed = CommitBuilder::new(Arc::clone(&cold))
            .with_affected_rows(dead_addrs.into())
            .execute(Transaction::new(
                cold.version_id(),
                Operation::Delete {
                    updated_fragments: vec![],
                    deleted_fragment_ids: vec![f_dead],
                    predicate: format!("id >= {} AND id < {}", f_dead * 4, f_dead * 4 + 4),
                },
                None,
            ))
            .await
            .expect("multi-segment LSM delete");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric(
            "delete_multi_segment_bounded_probe_2pack",
            cache_enabled,
            &io,
            &diag,
        );

        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            2,
            "multi-segment Delete must touch only pack 2 (deleted frag) + pack 0 (1-ID probe), got {:?}",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack0.0));
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));

        let remaining_indices = committed.load_indices().await.expect("load indices");
        assert_eq!(remaining_indices.len(), 1);
        assert_eq!(
            remaining_indices[0].uuid, seg_live.uuid,
            "dead segment must be pruned and live segment retained"
        );
    }

    // Part 2: Concurrent rebase on LSM Delete (proving narrow `(fragment_id, deletion_file)`
    //         mutation preserves concurrent `Project` schema drop + concurrent `Append` while
    //         staying strictly scoped to 1/4 L2 pack!).
    {
        let dir = TempStrDir::default();
        let uri = dir.to_string();
        let ds_v1 = create_multipack_lsm_dataset(&uri, 64, 4, true).await;
        let l2_packs = frag_l2_pack_info(&ds_v1).await;
        assert_eq!(l2_packs.len(), 4);
        let pack2 = &l2_packs[2];
        let f_target = pack2.1;

        // Stage a Delete at v1 targeting 1 row in `f_target` (carrying v1's full fragment state).
        let mut del_addrs = RoaringTreemap::new();
        del_addrs.insert(u64::from(RowAddress::new_from_parts(f_target as u32, 1)));
        let mut staged_v1 = apply_deletions(TableView::from(&ds_v1), &del_addrs)
            .await
            .expect("stage delete at v1");
        let orig_frag = TableView::from(&ds_v1)
            .resolve_fragment(f_target)
            .await
            .unwrap()
            .unwrap();
        // Deliberately perturb stale read-version fields on the staged `updated_fragments[0]`
        // (extra bogus file + different metadata + cleared row_id_meta) to prove LSM Delete
        // applies ONLY `deletion_file` onto the current surviving fragment!
        staged_v1.updated_fragments[0].metadata =
            HashMap::from([("stale_from_v1".to_string(), "must_not_land".to_string())]);
        staged_v1.updated_fragments[0].row_id_meta = None;

        // Concurrently at v2: `Append` a fresh fragment (v2) while v1 Delete is in flight.
        let appended_batch = make_batch(90_000, 4);
        let appended_frag = lance::dataset::fragment::FileFragment::create(
            &uri,
            0,
            RecordBatchIterator::new(vec![Ok(appended_batch.clone())], appended_batch.schema()),
            Some(WriteParams {
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        )
        .await
        .expect("write appended file");
        let ds_v2 = CommitBuilder::new(Arc::new(ds_v1.clone()))
            .execute(Transaction::new(
                ds_v1.version_id(),
                Operation::Append {
                    fragments: vec![appended_frag],
                },
                None,
            ))
            .await
            .expect("concurrent Append at v2");
        let appended_id = u64::from(ds_v2.manifest().max_fragment_id.expect("appended id"));

        // Commit the v1-staged Delete through a cold handle opened at v1: it must rebase cleanly
        // over v2 (`Append`), preserve `orig_frag`'s current `files`, `row_id_meta`, and empty
        // `metadata` (NOT the stale read-version fields!), emit `ReplaceDeletionFile`, preserve
        // `appended_id`, and touch ONLY pack 2 (1/4)!
        let (cold_head, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let cold_at_v1 = Arc::new(
            cold_head
                .checkout_version(ds_v1.version_id())
                .await
                .expect("checkout v1"),
        );
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold_at_v1);
        let rebased = CommitBuilder::new(Arc::clone(&cold_at_v1))
            .with_affected_rows(del_addrs.into())
            .execute(Transaction::new(
                ds_v1.version_id(),
                Operation::Delete {
                    updated_fragments: staged_v1.updated_fragments,
                    deleted_fragment_ids: vec![],
                    predicate: format!("id = {}", f_target * 4 + 1),
                },
                None,
            ))
            .await
            .expect("rebase v1 delete over v2 Append");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold_at_v1));
        record_metric(
            "delete_rebase_over_concurrent_append_1pack",
            cache_enabled,
            &io,
            &diag,
        );

        assert_eq!(rebased.version_id(), ds_v2.version_id() + 1);
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));

        // Verify `f_target` kept its current files, row_id_meta, and clean metadata while
        // receiving ONLY `deletion_file` via compact `ReplaceDeletionFile`, and `appended_id`
        // survived!
        let final_view = TableView::from(&rebased);
        let final_target = final_view
            .resolve_fragment(f_target)
            .await
            .unwrap()
            .expect("f_target exists");
        assert_eq!(final_target.files, orig_frag.files);
        assert_eq!(final_target.row_id_meta, orig_frag.row_id_meta);
        assert!(
            final_target.metadata.is_empty(),
            "stale read-version metadata must never overwrite current fragment"
        );
        assert!(final_target.deletion_file.is_some());
        assert!(
            final_view
                .resolve_fragment(appended_id)
                .await
                .unwrap()
                .is_some()
        );
        let rebase_actions = last_l0_frag_actions(&rebased).await;
        assert_eq!(rebase_actions.len(), 1);
        assert!(matches!(
            rebase_actions[0].action,
            Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
        ));
        assert_eq!(rebased.count_rows(None).await.unwrap(), 259);
    }
}

/// Proves that on a multi-pack Manifest LSM table (64 fragments across 4 L2 packs × 4 leaves =
/// 16 leaves), `Scanner::create_plan_inner` does NOT eagerly hydrate all fragments before the
/// index runs:
/// 1. Cold filtered scalar search (`filter("tag = 42")`) reads ONLY the 1 matched pack / 1 leaf
///    (and 0 packs / 0 leaves for an empty match `tag = 999999`).
/// 2. Cold filtered count (`count_rows(Some("tag = 42"))`) reads ONLY the 1 matched pack / 1 leaf
///    (and 0 packs / 0 leaves for an empty match), and remains strictly leaf-scoped after a
///    deletion sets `FLAG_DELETION_FILES`.
/// 3. Cold filtered vector search (`filter("tag = 42").nearest("vec", ..., 4).prefilter(true)`)
///    reads ONLY the 1 matched pack / 1 leaf (NOT all 4 packs / 16 leaves).
#[rstest]
#[case::cache_disabled(false)]
#[case::cache_enabled(true)]
#[tokio::test]
async fn lsm_cold_filtered_search_and_count_skip_unrelated_fragment_leaves(
    #[case] cache_enabled: bool,
) {
    use arrow_array::{FixedSizeListArray, Float32Array};
    use lance::index::vector::VectorIndexParams;
    use lance_arrow::FixedSizeListArrayExt;
    use lance_linalg::distance::MetricType;

    let tmp_dir = TempStrDir::default();
    let uri = tmp_dir.as_str().to_string();

    let vec_field = Arc::new(ArrowField::new("item", DataType::Float32, true));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("tag", DataType::Int32, false),
        ArrowField::new("vec", DataType::FixedSizeList(vec_field, 4), false),
    ]));

    let num_fragments = 64i32;
    let rows_per_fragment = 4i32;
    let target_frag_idx = 34i32; // lands cleanly inside L2 pack 2 (fragments 32..48)

    let make_vec_batch = |frag_idx: i32| {
        let start = frag_idx * rows_per_fragment;
        let ids: Vec<i32> = (start..start + rows_per_fragment).collect();
        let tags: Vec<i32> = if frag_idx == target_frag_idx {
            vec![42; rows_per_fragment as usize]
        } else {
            vec![1000 + frag_idx; rows_per_fragment as usize]
        };
        let mut flat_vecs = Vec::with_capacity((rows_per_fragment * 4) as usize);
        for row in 0..rows_per_fragment {
            if frag_idx == target_frag_idx {
                flat_vecs.extend_from_slice(&[10.0, row as f32 * 0.1, 0.0, 0.0]);
            } else {
                flat_vecs.extend_from_slice(&[
                    (frag_idx % 16) as f32 * 0.1,
                    (frag_idx / 16) as f32 * 0.1,
                    row as f32 * 0.05,
                    1.0,
                ]);
            }
        }
        let values = Float32Array::from(flat_vecs);
        let vec_col =
            Arc::new(FixedSizeListArray::try_new_from_values(values, 4).expect("fixed size list"));
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(tags)),
                vec_col,
            ],
        )
        .expect("record batch")
    };

    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_vec_batch(0))], schema.clone()),
        &uri,
        Some(WriteParams {
            enable_stable_row_ids: true,
            ..Default::default()
        }),
    )
    .await
    .expect("write initial fragment");
    for frag_idx in 1..num_fragments {
        ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_vec_batch(frag_idx))], schema.clone()),
            &uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        )
        .await
        .expect("append fragment");
    }

    ds.create_index(
        &["tag"],
        IndexType::Scalar,
        Some("tag_idx".to_string()),
        &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
        false,
    )
    .await
    .expect("create BTree index");

    let vec_params = VectorIndexParams::ivf_flat(4, MetricType::L2);
    ds.create_index(
        &["vec"],
        IndexType::Vector,
        Some("vec_idx".to_string()),
        &vec_params,
        false,
    )
    .await
    .expect("create IVF_FLAT index");

    ds.upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
        .await
        .expect("upgrade to multi-pack LSM");
    let l2_packs = frag_l2_pack_info(&ds).await;
    assert_eq!(l2_packs.len(), 4, "expected 4 L2 packs (16 leaves total)");
    let pack2 = &l2_packs[2];
    let target_frag_id = target_frag_idx as u64;
    assert!(
        (pack2.1..=pack2.2).contains(&target_frag_id),
        "target fragment {target_frag_id} must fall in pack 2 ({}..={})",
        pack2.1,
        pack2.2
    );
    let expected_ids: Vec<i32> =
        (target_frag_idx * rows_per_fragment..(target_frag_idx + 1) * rows_per_fragment).collect();

    // (1) Cold filtered scalar search (`tag = 42`): must read ONLY pack 2 (1 leaf of 16).
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let mut scanner = cold.scan();
        scanner.project(&["id", "tag"]).unwrap();
        scanner.filter("tag = 42").unwrap();
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .expect("filtered scalar stream")
            .try_collect()
            .await
            .expect("collect filtered scalar");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("filtered_scalar_search_cold", cache_enabled, &io, &diag);

        let mut got_ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
            .collect();
        got_ids.sort_unstable();
        assert_eq!(got_ids, expected_ids);
        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            1,
            "cold filtered scalar search must touch only 1 of 4 L2 packs (touched={:?})",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(
            diag.leaf_lookups(),
            1,
            "cold filtered scalar search must read only 1 fragment leaf out of 16 (diag={diag:?})"
        );
    }

    // (1b) Cold filtered scalar search with 0 hits (`tag = 999999`): 0 L2 packs, 0 fragment leaves.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let mut scanner = cold.scan();
        scanner.project(&["id"]).unwrap();
        scanner.filter("tag = 999999").unwrap();
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .expect("empty filtered scalar stream")
            .try_collect()
            .await
            .expect("collect empty filtered scalar");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("filtered_scalar_empty_cold", cache_enabled, &io, &diag);

        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 0);
        assert_eq!(io.distinct_frag_l2_packs.len(), 0);
        assert_eq!(diag.leaf_lookups(), 0);
    }

    // (2) Cold filtered count (`count_rows(Some("tag = 42"))`): must read ONLY pack 2 (1 leaf of 16).
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let count = cold
            .count_rows(Some("tag = 42".to_string()))
            .await
            .expect("filtered count");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("filtered_count_cold", cache_enabled, &io, &diag);

        assert_eq!(count, rows_per_fragment as usize);
        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            1,
            "cold filtered count must touch only 1 of 4 L2 packs (touched={:?})",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(
            diag.leaf_lookups(),
            1,
            "cold filtered count must read only 1 fragment leaf out of 16 (diag={diag:?})"
        );
    }

    // (2b) Cold empty filtered count (`tag = 999999`): 0 L2 packs, 0 fragment leaves.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let count = cold
            .count_rows(Some("tag = 999999".to_string()))
            .await
            .expect("empty filtered count");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("filtered_count_empty_cold", cache_enabled, &io, &diag);

        assert_eq!(count, 0);
        assert_eq!(io.distinct_frag_l2_packs.len(), 0);
        assert_eq!(diag.leaf_lookups(), 0);
    }

    // (3) Cold filtered vector search (`filter("tag = 42").nearest("vec", q, 4).prefilter(true)`):
    //     must read ONLY pack 2 (1 leaf of 16), NOT all 4 packs.
    {
        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let query_vec = Float32Array::from(vec![10.0f32, 0.0, 0.0, 0.0]);
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let mut scanner = cold.scan();
        scanner.project(&["id", "tag"]).unwrap();
        scanner.filter("tag = 42").unwrap();
        scanner.nearest("vec", &query_vec, 4).unwrap();
        scanner.prefilter(true);
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .expect("filtered vector stream")
            .try_collect()
            .await
            .expect("collect filtered vector");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric("filtered_vector_search_cold", cache_enabled, &io, &diag);

        let mut got_ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
            .collect();
        got_ids.sort_unstable();
        assert_eq!(got_ids, expected_ids);
        assert_eq!(
            io.distinct_frag_l2_packs.len(),
            1,
            "cold filtered vector search must touch only 1 of 4 L2 packs (touched={:?})",
            io.distinct_frag_l2_packs
        );
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert_eq!(
            diag.superblock_gets, 1,
            "cold filtered vector search must fetch superblock exactly once (diag={diag:?})"
        );
        assert_eq!(
            diag.leaf_lookups(),
            1,
            "cold filtered vector search must do only 1 scoped leaf lookup out of 16 frag leaves (diag={diag:?})"
        );
        assert_eq!(
            diag.leaf_misses, 1,
            "cold filtered vector search must miss only 1 leaf (diag={diag:?})"
        );
        assert!(
            diag.ipc_decodes <= 2,
            "cold filtered vector search must decode at most 2 leaves (at most 1 index + 1 frag), diag={diag:?}"
        );
    }

    // (4) Delete 1 row inside target fragment (sets FLAG_DELETION_FILES) and verify cold filtered
    //     count & cold filtered scalar search still skip unrelated L2 packs/leaves.
    {
        let mut ds_del = DatasetBuilder::from_uri(&uri)
            .load()
            .await
            .expect("open for delete");
        let deleted_id = expected_ids[0];
        ds_del
            .delete(&format!("id = {deleted_id}"))
            .await
            .expect("delete 1 target row");
        assert_ne!(
            ds_del.manifest().reader_feature_flags & FLAG_DELETION_FILES,
            0
        );

        let (cold, tracker) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker.incremental_stats();
        let d0 = diag_snapshot(&cold);
        let count = cold
            .count_rows(Some("tag = 42".to_string()))
            .await
            .expect("filtered count after delete");
        let io = summarize_meta_gets(&tracker.incremental_stats(), &l2_packs);
        let diag = DiagDelta::between(d0, diag_snapshot(&cold));
        record_metric(
            "filtered_count_after_delete_cold",
            cache_enabled,
            &io,
            &diag,
        );

        assert_eq!(count, (rows_per_fragment - 1) as usize);
        assert_eq!(io.distinct_frag_l2_packs.len(), 1);
        assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
        assert!(
            diag.leaf_lookups() <= 2,
            "filtered count with deletions must remain strictly leaf-scoped (diag={diag:?})"
        );

        let (cold2, tracker2) = open_cold_tracked(&uri, cache_enabled).await;
        let _ = tracker2.incremental_stats();
        let d1 = diag_snapshot(&cold2);
        let mut scanner = cold2.scan();
        scanner.project(&["id"]).unwrap();
        scanner.filter("tag = 42").unwrap();
        let batches: Vec<RecordBatch> = scanner
            .try_into_stream()
            .await
            .expect("filtered scalar stream after delete")
            .try_collect()
            .await
            .expect("collect filtered scalar after delete");
        let io2 = summarize_meta_gets(&tracker2.incremental_stats(), &l2_packs);
        let diag2 = DiagDelta::between(d1, diag_snapshot(&cold2));
        record_metric(
            "filtered_scalar_after_delete_cold",
            cache_enabled,
            &io2,
            &diag2,
        );
        let mut got_ids: Vec<i32> = batches
            .iter()
            .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
            .collect();
        got_ids.sort_unstable();
        assert_eq!(got_ids, expected_ids[1..]);
        assert_eq!(io2.distinct_frag_l2_packs.len(), 1);
        assert!(io2.distinct_frag_l2_packs.contains(&pack2.0));
        assert!(diag2.leaf_lookups() <= 2);
    }
}

/// Explicitly caps cold metadata GET requests and proves `fragment_leaves_read < total_leaves`
/// on cold filtered vector search (`prefilter = true`) with `SstCache::with_capacity(0)`, BOTH
/// with `enable_stable_row_ids = true` and `false`, AND with retired leading fragment IDs
/// (`max_fragment_id + 1 != live_bitmap.len()`, which triggers `DatasetPreFilter`'s fragment
/// ownership restriction — the exact condition that previously caused 2 full-table leaf scans).
#[rstest]
#[case::stable_row_ids(true)]
#[case::physical_row_ids(false)]
#[tokio::test]
async fn lsm_cold_filtered_vector_search_request_cap_and_leaf_skip(
    #[case] enable_stable_row_ids: bool,
) {
    use arrow_array::{FixedSizeListArray, Float32Array};
    use lance::index::vector::VectorIndexParams;
    use lance_arrow::FixedSizeListArrayExt;
    use lance_linalg::distance::MetricType;

    let tmp_dir = TempStrDir::default();
    let uri = tmp_dir.as_str().to_string();

    let vec_field = Arc::new(ArrowField::new("item", DataType::Float32, true));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("tag", DataType::Int32, false),
        ArrowField::new("vec", DataType::FixedSizeList(vec_field, 4), false),
    ]));

    let num_fragments = 64i32;
    let rows_per_fragment = 4i32;
    let target_frag_idx = 34i32; // lands cleanly inside L2 pack 2

    let make_vec_batch = |frag_idx: i32| {
        let start = frag_idx * rows_per_fragment;
        let ids: Vec<i32> = (start..start + rows_per_fragment).collect();
        let tags: Vec<i32> = if frag_idx == target_frag_idx {
            vec![42; rows_per_fragment as usize]
        } else {
            vec![1000 + frag_idx; rows_per_fragment as usize]
        };
        let mut flat_vecs = Vec::with_capacity((rows_per_fragment * 4) as usize);
        for row in 0..rows_per_fragment {
            if frag_idx == target_frag_idx {
                flat_vecs.extend_from_slice(&[10.0, row as f32 * 0.1, 0.0, 0.0]);
            } else {
                flat_vecs.extend_from_slice(&[
                    (frag_idx % 16) as f32 * 0.1,
                    (frag_idx / 16) as f32 * 0.1,
                    row as f32 * 0.05,
                    1.0,
                ]);
            }
        }
        let values = Float32Array::from(flat_vecs);
        let vec_col =
            Arc::new(FixedSizeListArray::try_new_from_values(values, 4).expect("fixed size list"));
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int32Array::from(ids)),
                Arc::new(Int32Array::from(tags)),
                vec_col,
            ],
        )
        .expect("record batch")
    };

    // Write 65 fragments (0..65) then delete whole fragment 0 so `max_fragment_id + 1 != live_count`
    // (`max_fragment_id = 64`, `live = 1..65` = 64 fragments across 4 L2 packs × 4 leaves = 16 leaves).
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_vec_batch(0))], schema.clone()),
        &uri,
        Some(WriteParams {
            enable_stable_row_ids,
            ..Default::default()
        }),
    )
    .await
    .expect("write initial fragment");
    for frag_idx in 1..=num_fragments {
        ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_vec_batch(frag_idx))], schema.clone()),
            &uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                enable_stable_row_ids,
                ..Default::default()
            }),
        )
        .await
        .expect("append fragment");
    }
    ds.delete("id IN (0, 1, 2, 3)")
        .await
        .expect("retire fragment 0 to create max_fragment_id gap");

    ds.create_index(
        &["tag"],
        IndexType::Scalar,
        Some("tag_idx".to_string()),
        &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
        false,
    )
    .await
    .expect("create BTree index");

    let vec_params = VectorIndexParams::ivf_flat(4, MetricType::L2);
    ds.create_index(
        &["vec"],
        IndexType::Vector,
        Some("vec_idx".to_string()),
        &vec_params,
        false,
    )
    .await
    .expect("create IVF_FLAT index");

    ds.upgrade_manifest_to_lsm(Some(lsm_config_multipack()))
        .await
        .expect("upgrade to multi-pack LSM");

    let max_fid = ds.manifest().max_fragment_id.expect("max_fragment_id");
    assert_eq!(ds.count_fragments(), num_fragments as usize);
    assert!(
        u64::from(max_fid) + 1 > ds.count_fragments() as u64,
        "test must exercise retired leading fragment gap (max_fid={max_fid}, live={})",
        ds.count_fragments()
    );

    let l2_packs = frag_l2_pack_info(&ds).await;
    assert_eq!(l2_packs.len(), 4, "expected 4 L2 packs (16 leaves total)");
    let total_leaves = 16u64;
    let pack2 = &l2_packs[2];
    let target_frag_id = target_frag_idx as u64;
    assert!(
        (pack2.1..=pack2.2).contains(&target_frag_id),
        "target fragment {target_frag_id} must fall in pack 2 ({}..={})",
        pack2.1,
        pack2.2
    );
    let expected_ids: Vec<i32> =
        (target_frag_idx * rows_per_fragment..(target_frag_idx + 1) * rows_per_fragment).collect();

    // Cold open with 0-capacity Session + 0-capacity SstCache; count EVERY metadata GET
    // (including cold open) to explicitly cap total metadata GET requests.
    let (cold, tracker) = open_cold_tracked(&uri, false).await;
    let open_stats = tracker.incremental_stats();
    let open_meta_gets = summarize_meta_gets(&open_stats, &l2_packs).total_meta_gets;
    let d0 = diag_snapshot(&cold);

    let query_vec = Float32Array::from(vec![10.0f32, 0.0, 0.0, 0.0]);
    let mut scanner = cold.scan();
    scanner.project(&["id", "tag"]).unwrap();
    scanner.filter("tag = 42").unwrap();
    scanner.nearest("vec", &query_vec, 4).unwrap();
    scanner.prefilter(true);
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .expect("filtered vector stream")
        .try_collect()
        .await
        .expect("collect filtered vector");
    let query_stats = tracker.incremental_stats();
    let io = summarize_meta_gets(&query_stats, &l2_packs);
    let diag = DiagDelta::between(d0, diag_snapshot(&cold));
    let total_cold_meta_gets = open_meta_gets + io.total_meta_gets;
    record_metric(
        if enable_stable_row_ids {
            "filtered_vector_retired_gap_srid_cold"
        } else {
            "filtered_vector_retired_gap_phys_cold"
        },
        false,
        &io,
        &diag,
    );

    let mut got_ids: Vec<i32> = batches
        .iter()
        .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
        .collect();
    got_ids.sort_unstable();
    assert_eq!(got_ids, expected_ids);

    // Must touch ONLY pack 2 (1/4 L2 packs) and strictly fewer than total_leaves (<= 2 of 16).
    assert_eq!(
        io.distinct_frag_l2_packs.len(),
        1,
        "cold filtered vector search (srid={enable_stable_row_ids}) must touch only 1/4 L2 packs, touched={:?}",
        io.distinct_frag_l2_packs
    );
    assert!(io.distinct_frag_l2_packs.contains(&pack2.0));
    assert!(
        diag.leaf_lookups() < total_leaves && diag.leaf_lookups() <= 2,
        "cold filtered vector search (srid={enable_stable_row_ids}) must skip unrelated leaves (leaf_lookups={}, total_leaves={total_leaves}, diag={diag:?})",
        diag.leaf_lookups()
    );

    // Explicit metadata GET request cap (cold open + query, 0-cap SstCache):
    // query metadata GETs <= 8 (down from 36+ across 4 packs / 80 at 65K frags) and
    // total cold open + query metadata GETs <= 12.
    assert!(
        io.total_meta_gets <= 8,
        "query metadata GETs must stay <= 8 (got {}, srid={enable_stable_row_ids}, io={io:?}, diag={diag:?})",
        io.total_meta_gets
    );
    assert!(
        total_cold_meta_gets <= 12,
        "total cold metadata GETs (open + query) must stay <= 12 (got {total_cold_meta_gets} = {open_meta_gets} open + {} query, srid={enable_stable_row_ids})",
        io.total_meta_gets
    );
}
