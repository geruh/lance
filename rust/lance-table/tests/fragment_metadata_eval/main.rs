// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Experimental fragment metadata layout prototypes, `FragmentSource`
//! independence test, and reproducible local benchmark harness.
//!
//! Layouts evaluated on shared fixtures:
//! - Flat v3: current monolithic protobuf `Manifest`.
//! - `FragmentTree`: `#9726` buffered fragment metadata tree (default 1 MiB config).
//! - `lsm_model`: local spec-based model of the proposed Manifest LSM design
//!   (not Xuanwo's actual implementation).
//! - `packed_tree`: `#9726`-style bounded-depth buffered tree using packed Zstd
//!   binary-row slabs, per-slab layout dictionaries, cached directories, and a
//!   separate `idx` domain.
//! - `flat_leaf_dir`: 1-level packed leaf directory with a bounded delta tail.

mod fixture;
mod flat_leaf_dir;
mod lsm_model;
mod packed;
mod packed_tree;
mod store;

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use bytes::Bytes;
use futures::TryStreamExt;
use lance_core::cache::LanceCache;
use lance_io::object_store::ObjectStore as LanceObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_table::format::{Fragment, ManifestBuildConfig};
use lance_table::fragment_metadata::{
    CommitMode, FragmentChanges, FragmentTree, FragmentTreeConfig, InventoryRetention,
    PublicationPolicy, TouchedFragments, TreeContext, action,
};
use lance_table::fragment_source::FragmentSource;
use lance_table::transaction::action::{
    Action, AddDataFile, AddFragment, AddFragmentParts, FieldRef, Ref, UserStep, WorkingManifest,
};
use object_store::path::Path;
use roaring::RoaringBitmap;

use crate::fixture::{
    decode_manifest_proto, encode_manifest_proto, make_backfill_file, make_fragment_shared,
    make_fragments, make_indices, make_manifest, make_replacement_fragment, make_schema,
};
use crate::flat_leaf_dir::{FlatLeafDir, FlatMutation};
use crate::lsm_model::{FragMutation, ManifestLsm};
use crate::packed_tree::{PackedBufferedTree, TreeAction};
use crate::store::CountingStore;

// Modeled S3 Standard request pricing and RPC RTT assumptions used solely for
// clearly labeled `[MODELED]` output lines.
const S3_PUT_COST_PER_MILLION: f64 = 5.00;
const S3_GET_COST_PER_MILLION: f64 = 0.40;
const S3_RPC_RTT_MS: f64 = 25.0;
const S3_SINGLE_STREAM_MIB_PER_SEC: f64 = 80.0;

struct CountingAllocator;

static ALLOC_LIVE: AtomicU64 = AtomicU64::new(0);
static ALLOC_PEAK: AtomicU64 = AtomicU64::new(0);

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            let cur = ALLOC_LIVE.fetch_add(layout.size() as u64, Ordering::Relaxed)
                + layout.size() as u64;
            let mut peak = ALLOC_PEAK.load(Ordering::Relaxed);
            while cur > peak {
                match ALLOC_PEAK.compare_exchange_weak(
                    peak,
                    cur,
                    Ordering::Relaxed,
                    Ordering::Relaxed,
                ) {
                    Ok(_) => break,
                    Err(x) => peak = x,
                }
            }
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        ALLOC_LIVE.fetch_sub(layout.size() as u64, Ordering::Relaxed);
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn peak_rss_mb() -> f64 {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    if rc == 0 {
        #[cfg(target_os = "macos")]
        {
            ru.ru_maxrss as f64 / (1024.0 * 1024.0)
        }
        #[cfg(not(target_os = "macos"))]
        {
            ru.ru_maxrss as f64 / 1024.0
        }
    } else {
        0.0
    }
}

fn alloc_peak_mb() -> f64 {
    ALLOC_PEAK.load(Ordering::Relaxed) as f64 / (1024.0 * 1024.0)
}

fn pct(samples: &mut [f64], p: f64) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let idx = ((samples.len() - 1) as f64 * p).round() as usize;
    samples[idx.min(samples.len() - 1)]
}

fn fmt_bytes(b: u64) -> String {
    if b >= 1024 * 1024 {
        format!("{:.2} MiB", b as f64 / (1024.0 * 1024.0))
    } else if b >= 1024 {
        format!("{:.1} KiB", b as f64 / 1024.0)
    } else {
        format!("{b} B")
    }
}

/// Build a `TreeContext` backed directly by a `CountingStore`.
fn make_tree_ctx(store: &Arc<CountingStore>, cache_mb: Option<usize>) -> TreeContext {
    let os: Arc<dyn object_store::ObjectStore> =
        Arc::clone(store) as Arc<dyn object_store::ObjectStore>;
    let lance_store = Arc::new(LanceObjectStore::new(
        os,
        url::Url::parse("memory:///").unwrap(),
        None,
        None,
        false,
        false,
        16,
        0,
        None,
    ));
    let scheduler = ScanScheduler::new(
        Arc::clone(&lance_store),
        SchedulerConfig::default_for_testing(),
    );
    let mut ctx = TreeContext::new(lance_store, Path::from("eval"), scheduler);
    if let Some(mb) = cache_mb {
        ctx = ctx.with_cache(LanceCache::with_capacity(mb * 1024 * 1024));
    }
    ctx
}

/// Verify that flat manifests, `#9726` `FragmentTree`, the spec-based LSM
/// model, the packed buffered tree, and the 1-level flat leaf directory all
/// plug behind `FragmentSource` and run the same `WorkingManifest` sparse
/// apply and finalization flow without requiring a second transaction engine.
#[tokio::test]
async fn fragment_source_layout_independence() {
    let num_frags = 1000usize;
    let num_cols = 20usize;
    let schema = make_schema(num_cols);
    let frags = make_fragments(num_frags, num_cols);
    let indices = make_indices(num_frags, num_cols);
    let query_ids: RoaringBitmap = [0u32, 7, 42, 500, 999].into_iter().collect();

    let flat_src = FragmentSource::from_flat(Arc::new(frags.clone()), Some(999));

    let store_a = CountingStore::new_memory();
    let ctx_a = make_tree_ctx(&store_a, Some(16));
    let tree_a = Arc::new(
        FragmentTree::build(
            ctx_a,
            FragmentTreeConfig::default(),
            frags.clone(),
            1,
            PublicationPolicy::default(),
            InventoryRetention::Discard,
        )
        .await
        .expect("build FragmentTree"),
    );
    let src_tree = FragmentSource::from_tree(tree_a);

    let store_lsm = CountingStore::new_memory();
    let lsm = Arc::new(
        ManifestLsm::build(
            store_lsm,
            &schema,
            frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await,
    );
    let src_lsm = FragmentSource::from_external(lsm.clone());

    let store_packed = CountingStore::new_memory();
    let packed_tree = Arc::new(
        PackedBufferedTree::build(
            store_packed,
            &schema,
            frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await,
    );
    let src_packed = FragmentSource::from_external(packed_tree);

    let store_dir = CountingStore::new_memory();
    let leaf_dir =
        Arc::new(FlatLeafDir::build(store_dir, &schema, frags.clone(), indices.clone(), 1).await);
    let src_dir = FragmentSource::from_external(leaf_dir);

    let sources = [
        ("Flat", flat_src),
        ("FragmentTree", src_tree),
        ("LsmModel", src_lsm),
        ("PackedTree", src_packed),
        ("FlatLeafDir", src_dir),
    ];

    let mut expected_ids = None;
    let mut expected_summary = None;

    for (name, src) in &sources {
        let sum = src.summary();
        let got = src.get_many(&query_ids).await.expect("get_many");
        let got_ids: Vec<u64> = got.iter().map(|f| f.id).collect();
        assert_eq!(got_ids, vec![0, 7, 42, 500, 999], "{name} get_many order");

        let scanned: Vec<Vec<Fragment>> = src
            .scan_batches(Some(500), 128)
            .try_collect()
            .await
            .expect("scan_batches");
        let scan_ids: Vec<u64> = scanned.into_iter().flatten().map(|f| f.id).collect();
        assert_eq!(scan_ids.len(), 500, "{name} scan_batches count");
        assert_eq!(scan_ids[0], 500, "{name} scan_batches start");
        assert_eq!(scan_ids[499], 999, "{name} scan_batches end");
        assert!(
            scan_ids.windows(2).all(|w| w[0] < w[1]),
            "{name} scan_batches strictly ascending"
        );

        if let Some(es) = expected_summary {
            assert_eq!(sum, es, "{name} summary mismatch");
        } else {
            expected_summary = Some(sum);
        }
        if let Some(ref ei) = expected_ids {
            assert_eq!(&scan_ids, ei, "{name} scan_ids mismatch");
        } else {
            expected_ids = Some(scan_ids);
        }

        let mut base_manifest = make_manifest(&schema, vec![], 1);
        base_manifest.max_fragment_id = sum.next_fragment_id.and_then(|n| n.checked_sub(1));
        base_manifest.max_allocated_field_id = Some((num_cols - 1) as i32);
        base_manifest.writer_feature_flags |=
            lance_table::feature_flags::FLAG_NON_REUSABLE_FIELD_IDS;
        let mut touched = TouchedFragments::default();
        let existing_0 = src
            .get_many(&[0u32].into_iter().collect())
            .await
            .unwrap()
            .pop()
            .unwrap();
        touched.ids.insert(0);
        touched.fragments.insert(0, existing_0);
        let cfg = ManifestBuildConfig::default();
        let wm = WorkingManifest::at_read_version_sparse(
            Arc::new(base_manifest),
            Arc::new(touched),
            vec![],
            &cfg,
        )
        .expect("at_read_version_sparse");
        let add = AddFragment::new_unchecked(AddFragmentParts {
            id: Ref::Local(0),
            physical_rows: 1000,
            row_id_meta: None,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            clustering_id: None,
            metadata: Arc::new(HashMap::new()),
            data_change: true,
        });
        let mut df = make_replacement_fragment(1000, num_cols, 999)
            .files
            .remove(0);
        df.fields = Arc::from(vec![]);
        df.base_id = None;
        let field_refs: Vec<FieldRef> = (0..num_cols as i32).map(FieldRef::Committed).collect();
        let add_file = AddDataFile::try_new_unchecked(Ref::Local(0), df, field_refs, None, true)
            .expect("add_data_file");
        let step = UserStep::new(
            "append",
            vec![Action::AddFragment(add), Action::AddDataFile(add_file)],
        );
        let wm = wm.apply_step_checked(&step).expect("apply append");
        let staged = wm.fragment_source(src.clone());
        let with_new = staged
            .get_many(&[0u32, 1000u32].into_iter().collect())
            .await
            .expect("staged get_many");
        let ids: Vec<u64> = with_new.iter().map(|f| f.id).collect();
        assert_eq!(ids, vec![0, 1000], "{name} staged overlay failed");
        let sparse_res = wm.finish_sparse(None, None).expect("finish_sparse");
        assert_eq!(
            sparse_res.manifest.max_fragment_id,
            Some(1000),
            "{name} max_fragment_id"
        );
        let _ = sparse_res.fragment_changes;
    }

    // Track fractional `order_key` redirection separately from `frag_id` lookup.
    let mut relocated = (*lsm).clone();
    relocated.relocate_fragment_order_key(500, 0, 1);
    assert_eq!(relocated.fidx_len(), 1);
}

struct MeasuredCommitProfile {
    label: &'static str,
    avg_puts: f64,
    avg_gets: f64,
    avg_bytes: f64,
}

#[tokio::test]
#[ignore]
#[allow(clippy::print_stdout)]
async fn benchmark_metadata_layouts() {
    println!("================================================================================");
    println!("FRAGMENT METADATA LAYOUT EVALUATION");
    println!(
        "Labels: [MEASURED] in-memory ObjectStore + CountingStore/Allocator | [MODELED] S3 {S3_RPC_RTT_MS:.0}ms/RPC, ${S3_PUT_COST_PER_MILLION:.2}/1M PUT, ${S3_GET_COST_PER_MILLION:.2}/1M GET"
    );
    println!("Note: lsm_model is a local prototype built from the written Manifest LSM spec,");
    println!("      not Xuanwo's actual Manifest LSM implementation.");
    println!("================================================================================\n");

    // ------------------------------------------------------------------------
    // SUITE 1: Table Shapes
    // ------------------------------------------------------------------------
    println!("### SUITE 1: TABLE SHAPES [MEASURED unless marked MODELED]\n");
    let shapes = [
        ("50x10", 50usize, 10usize),
        ("100Kx100", 100_000usize, 100usize),
        ("100Kx1000", 100_000usize, 1_000usize),
        ("250Kx100", 250_000usize, 100usize),
    ];

    for (label, num_frags, num_cols) in shapes {
        println!(
            "--- Shape: {label} ({num_frags} frags x {num_cols} cols, 56B paths, 10% DeletionFile, 4 IndexMetadata) ---"
        );
        println!(
            "{:<14} {:>10} {:>10} {:>6} {:>10} {:>10} {:>11} {:>11} {:>10} {:>9} {:>9}",
            "Layout",
            "Size",
            "Build ms",
            "PUTs",
            "ColdOpen",
            "1stLkp",
            "WarmLkp",
            "WarmTake",
            "FullScan",
            "ScanGETs",
            "S3$/1MLkp"
        );

        let schema = make_schema(num_cols);
        let frags = make_fragments(num_frags, num_cols);
        let indices = make_indices(num_frags, num_cols);
        let probe_ids: Vec<u64> = (0..50)
            .map(|i| (i as u64 * 1997 + 13) % num_frags as u64)
            .collect();
        let total_vis = frags
            .iter()
            .map(|f| {
                let p = f.physical_rows.unwrap_or(0) as u64;
                let d = f
                    .deletion_file
                    .as_ref()
                    .and_then(|x| x.num_deleted_rows)
                    .unwrap_or(0) as u64;
                p.saturating_sub(d)
            })
            .sum::<u64>();
        let probe_offsets: Vec<u64> = (0..50)
            .map(|i| (i as u64 * 999_983 + 77) % total_vis)
            .collect();

        // Flat v3
        {
            let store = CountingStore::new_memory();
            store.reset();
            let t0 = Instant::now();
            let m = make_manifest(&schema, frags.clone(), 1);
            let enc = encode_manifest_proto(&m);
            let ver_bytes = enc.len() as u64;
            store
                .put_bytes(&Path::from("_versions/1.manifest"), Bytes::from(enc))
                .await
                .unwrap();
            let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let build_io = store.stats();

            store.reset();
            let t0 = Instant::now();
            let raw = store
                .get_bytes(&Path::from("_versions/1.manifest"))
                .await
                .unwrap();
            let decoded = decode_manifest_proto(&raw);
            let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let cold_io = store.stats();

            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                assert!(
                    decoded
                        .fragments
                        .binary_search_by_key(&id, |f| f.id)
                        .is_ok()
                );
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let lkp_p50 = pct(&mut lkp_us, 0.50);

            let mut take_us = Vec::new();
            for &off in &probe_offsets {
                let t = Instant::now();
                let mut cur = 0u64;
                for f in decoded.fragments.iter() {
                    let v = f.physical_rows.unwrap_or(0) as u64
                        - f.deletion_file
                            .as_ref()
                            .and_then(|d| d.num_deleted_rows)
                            .unwrap_or(0) as u64;
                    if off < cur + v {
                        break;
                    }
                    cur += v;
                }
                take_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let take_p50 = pct(&mut take_us, 0.50);

            println!(
                "{:<14} {:>10} {:>10.1} {:>6} {:>7.1}ms/{}G {:>7.1}ms/{}G {:>5.1}us/0G {:>5.1}us/0G {:>7.1}ms {:>9} {:>8.2}*",
                "Flat v3",
                fmt_bytes(ver_bytes),
                build_ms,
                build_io.puts,
                cold_ms,
                cold_io.total_gets(),
                cold_ms,
                cold_io.total_gets(),
                lkp_p50,
                take_p50,
                cold_ms,
                cold_io.total_gets(),
                cold_io.modeled_s3_cost_per_million(),
            );
        }

        // #9726 FragmentTree (default 1 MiB config)
        {
            let store = CountingStore::new_memory();
            let ctx = make_tree_ctx(&store, Some(64));
            store.reset();
            let t0 = Instant::now();
            let tree = FragmentTree::build(
                ctx,
                FragmentTreeConfig::default(),
                frags.clone(),
                1,
                PublicationPolicy::default(),
                InventoryRetention::Discard,
            )
            .await
            .expect("build FragmentTree");
            let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let build_io = store.stats();
            let (_, total_bytes) = store.all_objects_stats().await.unwrap();

            let mut m = make_manifest(&schema, vec![], 1);
            m.max_fragment_id = (num_frags > 0).then_some((num_frags - 1) as u32);
            m.fragment_tree = Some(tree.descriptor().clone());

            let cold_ctx = make_tree_ctx(&store, None);
            store.reset();
            let t0 = Instant::now();
            let cold_tree = FragmentTree::open(cold_ctx, &m, FragmentTreeConfig::default())
                .await
                .expect("cold open FragmentTree");
            let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let cold_io = store.stats();

            store.reset();
            let t0 = Instant::now();
            let _ = cold_tree.resolve_fragment(probe_ids[0]).await.unwrap();
            let first_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let first_io = store.stats();

            let _ = tree.resolve_fragment(probe_ids[0]).await.unwrap();
            store.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                let _ = tree.resolve_fragment(id).await.unwrap();
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_lkp_io = store.stats();
            let warm_lkp_p50 = pct(&mut lkp_us, 0.50);
            let warm_lkp_p99 = pct(&mut lkp_us, 0.99);
            let lkp_rget_avg = warm_lkp_io.total_gets() as f64 / probe_ids.len() as f64;

            let _ = tree
                .fragment_at_visible_row_offset(probe_offsets[0])
                .await
                .unwrap();
            store.reset();
            let mut take_us = Vec::new();
            for &off in &probe_offsets {
                let t = Instant::now();
                let _ = tree.fragment_at_visible_row_offset(off).await.unwrap();
                take_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_take_io = store.stats();
            let warm_take_p50 = pct(&mut take_us, 0.50);
            let take_rget_avg = warm_take_io.total_gets() as f64 / probe_offsets.len() as f64;

            let scan_ctx = make_tree_ctx(&store, None);
            let scan_tree = FragmentTree::open(scan_ctx, &m, FragmentTreeConfig::default())
                .await
                .unwrap();
            store.reset();
            let t0 = Instant::now();
            let all = scan_tree.resolve_all_fragments().await.unwrap();
            let scan_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let scan_io = store.stats();
            assert_eq!(all.len(), num_frags);

            println!(
                "{:<14} {:>10} {:>10.1} {:>6} {:>7.1}ms/{}G {:>7.1}ms/{}G {:>5.1}us/{:.2}G {:>5.1}us/{:.2}G {:>7.1}ms {:>9} {:>8.2}  (lkp_p99={:.0}us, lkp_B={})",
                "FragmentTree",
                fmt_bytes(total_bytes),
                build_ms,
                build_io.puts,
                cold_ms,
                cold_io.total_gets(),
                first_ms,
                first_io.total_gets(),
                warm_lkp_p50,
                lkp_rget_avg,
                warm_take_p50,
                take_rget_avg,
                scan_ms,
                scan_io.total_gets(),
                lkp_rget_avg * S3_GET_COST_PER_MILLION,
                warm_lkp_p99,
                fmt_bytes(warm_lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }

        // LsmModel (spec-based prototype)
        {
            let store = CountingStore::new_memory();
            store.reset();
            let t0 = Instant::now();
            let lsm = ManifestLsm::build(
                Arc::clone(&store),
                &schema,
                frags.clone(),
                indices.clone(),
                1,
                num_cols,
            )
            .await;
            let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let build_io = store.stats();
            let (_, total_bytes) = store.all_objects_stats().await.unwrap();

            store.reset();
            let t0 = Instant::now();
            let cold = ManifestLsm::cold_open(Arc::clone(&store), 1, &lsm).await;
            let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let cold_io = store.stats();

            store.reset();
            let t0 = Instant::now();
            let _ = cold.resolve_fragment(probe_ids[0]).await;
            let first_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let first_io = store.stats();

            lsm.warm_all_dirs().await;
            store.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                let res = lsm.resolve_fragment(id).await;
                if lsm.sb.is_some() {
                    assert!(res.is_some());
                }
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_lkp_io = store.stats();
            let warm_lkp_p50 = pct(&mut lkp_us, 0.50);
            let warm_lkp_p99 = pct(&mut lkp_us, 0.99);
            let lkp_rget_avg = warm_lkp_io.total_gets() as f64 / probe_ids.len() as f64;

            store.reset();
            let mut take_us = Vec::new();
            for &off in &probe_offsets {
                let t = Instant::now();
                let _ = lsm.take_offset(off).await;
                take_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_take_io = store.stats();
            let warm_take_p50 = pct(&mut take_us, 0.50);
            let take_rget_avg = warm_take_io.total_gets() as f64 / probe_offsets.len() as f64;

            cold.clear_sst_cache();
            store.reset();
            let t0 = Instant::now();
            let all = cold.full_scan().await;
            let scan_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let scan_io = store.stats();
            if lsm.sb.is_some() {
                assert_eq!(all.len(), num_frags);
            }

            println!(
                "{:<14} {:>10} {:>10.1} {:>6} {:>7.1}ms/{}G {:>7.1}ms/{}G {:>5.1}us/{:.2}G {:>5.1}us/{:.2}G {:>7.1}ms {:>9} {:>8.2}  (lkp_p99={:.0}us, lkp_B={})",
                "LsmModel",
                fmt_bytes(total_bytes),
                build_ms,
                build_io.puts,
                cold_ms,
                cold_io.total_gets(),
                first_ms,
                first_io.total_gets(),
                warm_lkp_p50,
                lkp_rget_avg,
                warm_take_p50,
                take_rget_avg,
                scan_ms,
                scan_io.total_gets(),
                lkp_rget_avg * S3_GET_COST_PER_MILLION,
                warm_lkp_p99,
                fmt_bytes(warm_lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }

        // PackedBufferedTree
        {
            let store = CountingStore::new_memory();
            store.reset();
            let t0 = Instant::now();
            let tree_c = PackedBufferedTree::build(
                Arc::clone(&store),
                &schema,
                frags.clone(),
                indices.clone(),
                1,
                num_cols,
            )
            .await;
            let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let build_io = store.stats();
            let (_, total_bytes) = store.all_objects_stats().await.unwrap();

            store.reset();
            let t0 = Instant::now();
            let cold = PackedBufferedTree::cold_open(Arc::clone(&store), 1, &tree_c).await;
            let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let cold_io = store.stats();

            store.reset();
            let t0 = Instant::now();
            let _ = cold.resolve_fragment(probe_ids[0]).await;
            let first_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let first_io = store.stats();

            tree_c.warm_all_dirs().await;
            store.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                assert!(tree_c.resolve_fragment(id).await.is_some());
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_lkp_io = store.stats();
            let warm_lkp_p50 = pct(&mut lkp_us, 0.50);
            let warm_lkp_p99 = pct(&mut lkp_us, 0.99);
            let lkp_rget_avg = warm_lkp_io.total_gets() as f64 / probe_ids.len() as f64;

            store.reset();
            let mut take_us = Vec::new();
            for &off in &probe_offsets {
                let t = Instant::now();
                let _ = tree_c.take_offset(off).await;
                take_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_take_io = store.stats();
            let warm_take_p50 = pct(&mut take_us, 0.50);
            let take_rget_avg = warm_take_io.total_gets() as f64 / probe_offsets.len() as f64;

            cold.clear_cache();
            store.reset();
            let t0 = Instant::now();
            let all = cold.full_scan().await;
            let scan_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let scan_io = store.stats();
            assert_eq!(all.len(), num_frags);

            println!(
                "{:<14} {:>10} {:>10.1} {:>6} {:>7.1}ms/{}G {:>7.1}ms/{}G {:>5.1}us/{:.2}G {:>5.1}us/{:.2}G {:>7.1}ms {:>9} {:>8.2}  (lkp_p99={:.0}us, lkp_B={})",
                "PackedTree",
                fmt_bytes(total_bytes),
                build_ms,
                build_io.puts,
                cold_ms,
                cold_io.total_gets(),
                first_ms,
                first_io.total_gets(),
                warm_lkp_p50,
                lkp_rget_avg,
                warm_take_p50,
                take_rget_avg,
                scan_ms,
                scan_io.total_gets(),
                lkp_rget_avg * S3_GET_COST_PER_MILLION,
                warm_lkp_p99,
                fmt_bytes(warm_lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }

        // FlatLeafDir
        {
            let store = CountingStore::new_memory();
            store.reset();
            let t0 = Instant::now();
            let dir_d = FlatLeafDir::build(
                Arc::clone(&store),
                &schema,
                frags.clone(),
                indices.clone(),
                1,
            )
            .await;
            let build_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let build_io = store.stats();
            let (_, total_bytes) = store.all_objects_stats().await.unwrap();

            store.reset();
            let t0 = Instant::now();
            let cold = FlatLeafDir::cold_open(Arc::clone(&store), 1, &dir_d).await;
            let cold_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let cold_io = store.stats();

            store.reset();
            let t0 = Instant::now();
            let _ = cold.resolve_fragment(probe_ids[0]).await;
            let first_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let first_io = store.stats();

            dir_d.warm_all_dicts().await;
            store.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                let res = dir_d.resolve_fragment(id).await;
                if dir_d.sb.is_some() {
                    assert!(res.is_some());
                }
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_lkp_io = store.stats();
            let warm_lkp_p50 = pct(&mut lkp_us, 0.50);
            let warm_lkp_p99 = pct(&mut lkp_us, 0.99);
            let lkp_rget_avg = warm_lkp_io.total_gets() as f64 / probe_ids.len() as f64;

            store.reset();
            let mut take_us = Vec::new();
            for &off in &probe_offsets {
                let t = Instant::now();
                let _ = dir_d.take_offset(off).await;
                take_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let warm_take_io = store.stats();
            let warm_take_p50 = pct(&mut take_us, 0.50);
            let take_rget_avg = warm_take_io.total_gets() as f64 / probe_offsets.len() as f64;

            cold.clear_dict_cache();
            store.reset();
            let t0 = Instant::now();
            let all = cold.full_scan().await;
            let scan_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let scan_io = store.stats();
            if dir_d.sb.is_some() {
                assert_eq!(all.len(), num_frags);
            }

            println!(
                "{:<14} {:>10} {:>10.1} {:>6} {:>7.1}ms/{}G {:>7.1}ms/{}G {:>5.1}us/{:.2}G {:>5.1}us/{:.2}G {:>7.1}ms {:>9} {:>8.2}  (lkp_p99={:.0}us, lkp_B={})",
                "FlatLeafDir",
                fmt_bytes(total_bytes),
                build_ms,
                build_io.puts,
                cold_ms,
                cold_io.total_gets(),
                first_ms,
                first_io.total_gets(),
                warm_lkp_p50,
                lkp_rget_avg,
                warm_take_p50,
                take_rget_avg,
                scan_ms,
                scan_io.total_gets(),
                lkp_rget_avg * S3_GET_COST_PER_MILLION,
                warm_lkp_p99,
                fmt_bytes(warm_lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }
        println!();
    }
    println!(
        "Process RSS peak: {:.1} MiB | Allocator peak: {:.1} MiB\n",
        peak_rss_mb(),
        alloc_peak_mb()
    );

    // ------------------------------------------------------------------------
    // SUITE 2: Sparse Commits on 100Kx100
    // ------------------------------------------------------------------------
    println!("### SUITE 2: SPARSE COMMITS (100Kx100) [MEASURED]\n");
    let num_frags = 100_000usize;
    let num_cols = 100usize;
    let schema = make_schema(num_cols);
    let base_frags = make_fragments(num_frags, num_cols);
    let indices = make_indices(num_frags, num_cols);
    let fids: Arc<[i32]> = (0..num_cols as i32).collect::<Vec<_>>().into();
    let cids: Arc<[i32]> = (0..num_cols as i32).collect::<Vec<_>>().into();
    let new_frag = make_fragment_shared(100_000, &fids, &cids, num_cols);
    let upd_frag = make_replacement_fragment(50_000, num_cols, 777);

    let mut backfill_frags = base_frags.clone();
    for f in &mut backfill_frags {
        f.files.push(make_backfill_file(f.id, 100, 55));
    }

    let mut commit_profiles: Vec<MeasuredCommitProfile> = Vec::new();

    // Flat v3
    {
        let store = CountingStore::new_memory();
        let mut m = make_manifest(&schema, base_frags.clone(), 1);
        store.reset();
        let t0 = Instant::now();
        let mut v = m.fragments.as_ref().clone();
        v.push(new_frag.clone());
        m.fragments = Arc::new(v);
        m.version = 2;
        let enc = encode_manifest_proto(&m);
        store
            .put_bytes(&Path::from("_versions/2.manifest"), Bytes::from(enc))
            .await
            .unwrap();
        let io = store.stats();
        println!(
            "Flat v3      single append : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );
        // Include one manifest read on retry/CAS baseline.
        commit_profiles.push(MeasuredCommitProfile {
            label: "Flat v3",
            avg_puts: io.puts as f64,
            avg_gets: 1.0 + io.total_gets() as f64,
            avg_bytes: io.bytes_written as f64,
        });
    }

    // FragmentTree (#9726)
    {
        let store = CountingStore::new_memory();
        let ctx = make_tree_ctx(&store, Some(64));
        let tree = FragmentTree::build(
            ctx,
            FragmentTreeConfig::default(),
            base_frags.clone(),
            1,
            PublicationPolicy::default(),
            InventoryRetention::Discard,
        )
        .await
        .unwrap();

        store.reset();
        let t0 = Instant::now();
        let p = tree
            .begin_commit(CommitMode::Incremental)
            .prepare(
                FragmentChanges::new(vec![action::upsert_fragment(&new_frag).unwrap()]),
                PublicationPolicy::default(),
            )
            .await
            .unwrap();
        let io = store.stats();
        println!(
            "FragmentTree single append : {:>7.1} ms | {} PUT, {} GET | written {} (excl. manifest PUT)",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );
        commit_profiles.push(MeasuredCommitProfile {
            label: "FragmentTree",
            avg_puts: 1.0 + io.puts as f64,
            avg_gets: 1.0 + io.total_gets() as f64,
            avg_bytes: io.bytes_written as f64,
        });
        drop(p);

        store.reset();
        let t0 = Instant::now();
        let mut att = tree.begin_commit(CommitMode::Incremental);
        let _ = att.resolve_touched(&[50_000]).await.unwrap();
        let _ = att
            .prepare(
                FragmentChanges::new(vec![action::remove_fragment(50_000)]),
                PublicationPolicy::default(),
            )
            .await
            .unwrap();
        let io = store.stats();
        println!(
            "FragmentTree single delete : {:>7.1} ms | {} PUT, {} GET | written {} (excl. manifest PUT)",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        let mut att = tree.begin_commit(CommitMode::Incremental);
        let _ = att.resolve_touched(&[50_000]).await.unwrap();
        let _ = att
            .prepare(
                FragmentChanges::new(vec![action::upsert_fragment(&upd_frag).unwrap()]),
                PublicationPolicy::default(),
            )
            .await
            .unwrap();
        let io = store.stats();
        println!(
            "FragmentTree single update : {:>7.1} ms | {} PUT, {} GET | written {} (excl. manifest PUT)",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        let actions_bf: Vec<_> = backfill_frags
            .iter()
            .map(|f| action::add_data_file(f.id, &f.files[1]))
            .collect();
        let prep_bf = tree
            .begin_commit(CommitMode::Incremental)
            .prepare(
                FragmentChanges::new(actions_bf),
                PublicationPolicy::default(),
            )
            .await
            .unwrap();
        let io = store.stats();
        let mut m_bf = make_manifest(&schema, vec![], 2);
        m_bf.max_fragment_id = Some((num_frags - 1) as u32);
        m_bf.fragment_tree = Some(prep_bf.descriptor().clone());
        let bf_tree = FragmentTree::open(
            make_tree_ctx(&store, Some(64)),
            &m_bf,
            FragmentTreeConfig::default(),
        )
        .await
        .unwrap();
        store.reset();
        let _ = bf_tree
            .fragment_at_visible_row_offset(50_000 * 999)
            .await
            .unwrap();
        let take_io = store.stats();
        println!(
            "FragmentTree 100K backfill : {:>7.1} ms | {} PUT, {} GET | written {} | imm take: {}G / {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written),
            take_io.total_gets(),
            fmt_bytes(take_io.bytes_read)
        );
    }

    // LsmModel
    {
        let store = CountingStore::new_memory();
        let mut lsm = ManifestLsm::build(
            Arc::clone(&store),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await;
        lsm.warm_all_dirs().await;

        store.reset();
        let t0 = Instant::now();
        lsm.commit_frag_mutations(vec![FragMutation::Upsert(new_frag.clone())], 990, 1000, 1)
            .await;
        let io = store.stats();
        println!(
            "LsmModel     single append : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        lsm.commit_frag_mutations(vec![FragMutation::Delete(50_000)], -990, -1000, -1)
            .await;
        let io = store.stats();
        println!(
            "LsmModel     single delete : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        lsm.commit_frag_mutations(vec![FragMutation::Upsert(upd_frag.clone())], 0, 0, 0)
            .await;
        let io = store.stats();
        println!(
            "LsmModel     single update : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        let store_bf = CountingStore::new_memory();
        let mut lsm_bf = ManifestLsm::build(
            Arc::clone(&store_bf),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await;
        lsm_bf.warm_all_dirs().await;
        store_bf.reset();
        let t0 = Instant::now();
        let muts: Vec<FragMutation> = backfill_frags
            .iter()
            .cloned()
            .map(FragMutation::Upsert)
            .collect();
        lsm_bf.commit_frag_mutations(muts, 0, 0, 0).await;
        let io = store_bf.stats();
        store_bf.reset();
        let _ = lsm_bf.take_offset(50_000 * 999).await;
        let take_io = store_bf.stats();
        println!(
            "LsmModel     100K backfill : {:>7.1} ms | {} PUT, {} GET | written {} | imm take: {}G / {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written),
            take_io.total_gets(),
            fmt_bytes(take_io.bytes_read)
        );
    }

    // PackedTree
    {
        let store = CountingStore::new_memory();
        let mut tc = PackedBufferedTree::build(
            Arc::clone(&store),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await;
        tc.warm_all_dirs().await;

        store.reset();
        let t0 = Instant::now();
        tc.commit_actions(vec![TreeAction::Upsert(new_frag.clone())], 990, 1000, 1)
            .await;
        let io = store.stats();
        println!(
            "PackedTree   single append : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        tc.commit_actions(vec![TreeAction::Delete(50_000)], -990, -1000, -1)
            .await;
        let io = store.stats();
        println!(
            "PackedTree   single delete : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        tc.commit_actions(vec![TreeAction::Upsert(upd_frag.clone())], 0, 0, 0)
            .await;
        let io = store.stats();
        println!(
            "PackedTree   single update : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        let store_bf = CountingStore::new_memory();
        let mut tc_bf = PackedBufferedTree::build(
            Arc::clone(&store_bf),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await;
        tc_bf.warm_all_dirs().await;
        store_bf.reset();
        let t0 = Instant::now();
        let acts: Vec<TreeAction> = backfill_frags
            .iter()
            .cloned()
            .map(TreeAction::Upsert)
            .collect();
        tc_bf.commit_actions(acts, 0, 0, 0).await;
        let io = store_bf.stats();
        store_bf.reset();
        let _ = tc_bf.take_offset(50_000 * 999).await;
        let take_io = store_bf.stats();
        println!(
            "PackedTree   100K backfill : {:>7.1} ms | {} PUT, {} GET | written {} | imm take: {}G / {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written),
            take_io.total_gets(),
            fmt_bytes(take_io.bytes_read)
        );
    }

    // FlatLeafDir
    {
        let store = CountingStore::new_memory();
        let mut dd = FlatLeafDir::build(
            Arc::clone(&store),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
        )
        .await;
        dd.warm_all_dicts().await;

        store.reset();
        let t0 = Instant::now();
        dd.commit_frag_mutations(vec![FlatMutation::Upsert(new_frag.clone())], 990, 1000, 1)
            .await;
        let io = store.stats();
        println!(
            "FlatLeafDir  single append : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        dd.commit_frag_mutations(vec![FlatMutation::Delete(50_000)], -990, -1000, -1)
            .await;
        let io = store.stats();
        println!(
            "FlatLeafDir  single delete : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        store.reset();
        let t0 = Instant::now();
        dd.commit_frag_mutations(vec![FlatMutation::Upsert(upd_frag.clone())], 0, 0, 0)
            .await;
        let io = store.stats();
        println!(
            "FlatLeafDir  single update : {:>7.1} ms | {} PUT, {} GET | written {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written)
        );

        let store_bf = CountingStore::new_memory();
        let mut dd_bf = FlatLeafDir::build(
            Arc::clone(&store_bf),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
        )
        .await;
        dd_bf.warm_all_dicts().await;
        store_bf.reset();
        let t0 = Instant::now();
        let muts: Vec<FlatMutation> = backfill_frags
            .iter()
            .cloned()
            .map(FlatMutation::Upsert)
            .collect();
        dd_bf.commit_frag_mutations(muts, 0, 0, 0).await;
        let io = store_bf.stats();
        store_bf.reset();
        let _ = dd_bf.take_offset(50_000 * 999).await;
        let take_io = store_bf.stats();
        println!(
            "FlatLeafDir  100K backfill : {:>7.1} ms | {} PUT, {} GET | written {} | imm take: {}G / {}",
            t0.elapsed().as_secs_f64() * 1000.0,
            io.puts,
            io.total_gets(),
            fmt_bytes(io.bytes_written),
            take_io.total_gets(),
            fmt_bytes(take_io.bytes_read)
        );
    }
    println!();

    // ------------------------------------------------------------------------
    // SUITE 3: Dual-Domain Isolation (100 idx updates on 100Kx100)
    // ------------------------------------------------------------------------
    println!("### SUITE 3: DUAL-DOMAIN ISOLATION (100 idx updates on 100Kx100) [MEASURED]\n");
    {
        let m = make_manifest(&schema, base_frags.clone(), 1);
        let one_bytes = encode_manifest_proto(&m).len() as u64;
        println!(
            "Flat v3 (coupled)  : 100 PUTs | total written ~{} (frag bytes rewritten ~{})",
            fmt_bytes(one_bytes * 100),
            fmt_bytes(one_bytes * 100)
        );
    }
    {
        let store_b = CountingStore::new_memory();
        let mut lsm = ManifestLsm::build(
            Arc::clone(&store_b),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await;
        store_b.reset();
        for i in 0..100u64 {
            let mut idx = indices[0].clone();
            idx.dataset_version = i + 2;
            lsm.commit_idx_update(idx).await;
        }
        let io = store_b.stats();
        println!(
            "LsmModel           : {} PUTs | total written {} (frag bytes rewritten = 0 B)",
            io.puts,
            fmt_bytes(io.bytes_written)
        );
    }
    {
        let store_c = CountingStore::new_memory();
        let mut tc = PackedBufferedTree::build(
            Arc::clone(&store_c),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
            num_cols,
        )
        .await;
        store_c.reset();
        for i in 0..100u64 {
            let mut idxs = indices.clone();
            idxs[0].dataset_version = i + 2;
            tc.commit_idx_update(&idxs).await;
        }
        let io = store_c.stats();
        println!(
            "PackedTree         : {} PUTs | total written {} (frag bytes rewritten = 0 B)",
            io.puts,
            fmt_bytes(io.bytes_written)
        );
    }
    {
        let store_d = CountingStore::new_memory();
        let mut dd = FlatLeafDir::build(
            Arc::clone(&store_d),
            &schema,
            base_frags.clone(),
            indices.clone(),
            1,
        )
        .await;
        store_d.reset();
        for i in 0..100u64 {
            let mut idx = indices[0].clone();
            idx.dataset_version = i + 2;
            dd.commit_idx_update(idx).await;
        }
        let io = store_d.stats();
        println!(
            "FlatLeafDir        : {} PUTs | total written {} (frag bytes rewritten = 0 B)",
            io.puts,
            fmt_bytes(io.bytes_written)
        );
    }
    println!();

    // ------------------------------------------------------------------------
    // SUITE 4: Sustained Writes Without Background Maintenance
    // ------------------------------------------------------------------------
    println!(
        "### SUITE 4: SUSTAINED WRITES WITHOUT BACKGROUND MAINTENANCE (100Kx100) [MEASURED]\n"
    );
    let checkpoints = [0usize, 100, 250, 500];
    let probe_ids: Vec<u64> = (0..50).map(|i| (i as u64 * 1997 + 13) % 100_000).collect();

    let make_op = |step: usize| -> (u8, Fragment, u64) {
        let kind = step % 10;
        if kind < 5 {
            let id = 100_000 + step as u64;
            (0, make_fragment_shared(id, &fids, &cids, num_cols), id)
        } else if kind < 8 {
            let id = ((step * 3989) % 99_000) as u64;
            (
                1,
                make_replacement_fragment(id, num_cols, step as u64 + 10_000),
                id,
            )
        } else {
            let id = ((step * 4001 + 17) % 99_000) as u64;
            (2, make_fragment_shared(id, &fids, &cids, num_cols), id)
        }
    };

    // LsmModel: 2,000 mixed commits
    let store_b500 = CountingStore::new_memory();
    let mut lsm500 = ManifestLsm::build(
        Arc::clone(&store_b500),
        &schema,
        base_frags.clone(),
        indices.clone(),
        1,
        num_cols,
    )
    .await;
    lsm500.warm_all_dirs().await;
    let mut b_commit_us = Vec::new();
    let mut b_cum_written = 0u64;
    let mut b_cum_puts = 0u64;
    let mut b_cum_gets = 0u64;
    for step in 0..=2000usize {
        if checkpoints.contains(&step) || step == 1000 || step == 2000 {
            store_b500.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                let _ = lsm500.resolve_fragment(id).await;
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let lkp_io = store_b500.stats();
            println!(
                "LsmModel    @{:>4} commits | L0={} L1={} L2={} | cumPUT={} cumW={:>9} | cmt p50/p99={:>5.0}/{:>6.0}us | lkp p50/p99={:>5.0}/{:>5.0}us | lkp={:.2}G / {}",
                step,
                lsm500.l0_inline_len(),
                lsm500.l1_run_count(),
                lsm500.l2_sst_count(),
                b_cum_puts,
                fmt_bytes(b_cum_written),
                pct(&mut b_commit_us.clone(), 0.50),
                pct(&mut b_commit_us.clone(), 0.99),
                pct(&mut lkp_us, 0.50),
                pct(&mut lkp_us, 0.99),
                lkp_io.total_gets() as f64 / probe_ids.len() as f64,
                fmt_bytes(lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }
        if step == 2000 {
            break;
        }
        let (k, f, id) = make_op(step);
        let m = if k == 2 {
            (FragMutation::Delete(id), -990, -1000, -1)
        } else if k == 0 {
            (FragMutation::Upsert(f), 990, 1000, 1)
        } else {
            (FragMutation::Upsert(f), 0, 0, 0)
        };
        store_b500.reset();
        let t = Instant::now();
        lsm500.commit_frag_mutations(vec![m.0], m.1, m.2, m.3).await;
        b_commit_us.push(t.elapsed().as_secs_f64() * 1e6);
        let io = store_b500.stats();
        b_cum_written += io.bytes_written;
        b_cum_puts += io.puts;
        b_cum_gets += io.total_gets();
    }
    commit_profiles.push(MeasuredCommitProfile {
        label: "LsmModel",
        avg_puts: b_cum_puts as f64 / 2000.0,
        avg_gets: 1.0 + b_cum_gets as f64 / 2000.0,
        avg_bytes: b_cum_written as f64 / 2000.0,
    });

    // PackedTree: 500 mixed commits
    let store_c500 = CountingStore::new_memory();
    let mut c500 = PackedBufferedTree::build(
        Arc::clone(&store_c500),
        &schema,
        base_frags.clone(),
        indices.clone(),
        1,
        num_cols,
    )
    .await;
    c500.warm_all_dirs().await;
    let mut c_commit_us = Vec::new();
    let mut c_cum_written = 0u64;
    let mut c_cum_puts = 0u64;
    let mut c_cum_gets = 0u64;
    for step in 0..=500usize {
        if checkpoints.contains(&step) {
            store_c500.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                let _ = c500.resolve_fragment(id).await;
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let lkp_io = store_c500.stats();
            println!(
                "PackedTree  @{:>4} commits | buf={} flsh={} slb={} | cumPUT={} cumW={:>9} | cmt p50/p99={:>5.0}/{:>6.0}us | lkp p50/p99={:>5.0}/{:>5.0}us | lkp={:.2}G / {}",
                step,
                c500.root_buffer_len(),
                c500.flush_count,
                c500.slab_count(),
                c_cum_puts,
                fmt_bytes(c_cum_written),
                pct(&mut c_commit_us.clone(), 0.50),
                pct(&mut c_commit_us.clone(), 0.99),
                pct(&mut lkp_us, 0.50),
                pct(&mut lkp_us, 0.99),
                lkp_io.total_gets() as f64 / probe_ids.len() as f64,
                fmt_bytes(lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }
        if step == 500 {
            break;
        }
        let (k, f, id) = make_op(step);
        let a = if k == 2 {
            (TreeAction::Delete(id), -990, -1000, -1)
        } else if k == 0 {
            (TreeAction::Upsert(f), 990, 1000, 1)
        } else {
            (TreeAction::Upsert(f), 0, 0, 0)
        };
        store_c500.reset();
        let t = Instant::now();
        c500.commit_actions(vec![a.0], a.1, a.2, a.3).await;
        c_commit_us.push(t.elapsed().as_secs_f64() * 1e6);
        let io = store_c500.stats();
        c_cum_written += io.bytes_written;
        c_cum_puts += io.puts;
        c_cum_gets += io.total_gets();
    }
    commit_profiles.push(MeasuredCommitProfile {
        label: "PackedTree",
        avg_puts: c_cum_puts as f64 / 500.0,
        avg_gets: 1.0 + c_cum_gets as f64 / 500.0,
        avg_bytes: c_cum_written as f64 / 500.0,
    });

    // FlatLeafDir: 2,000 mixed commits
    let store_d500 = CountingStore::new_memory();
    let mut d500 = FlatLeafDir::build(
        Arc::clone(&store_d500),
        &schema,
        base_frags.clone(),
        indices.clone(),
        1,
    )
    .await;
    d500.warm_all_dicts().await;
    let mut d_commit_us = Vec::new();
    let mut d_cum_written = 0u64;
    let mut d_cum_puts = 0u64;
    let mut d_cum_gets = 0u64;
    for step in 0..=2000usize {
        if checkpoints.contains(&step) || step == 1000 || step == 2000 {
            store_d500.reset();
            let mut lkp_us = Vec::new();
            for &id in &probe_ids {
                let t = Instant::now();
                let _ = d500.resolve_fragment(id).await;
                lkp_us.push(t.elapsed().as_secs_f64() * 1e6);
            }
            let lkp_io = store_d500.stats();
            println!(
                "FlatLeafDir @{:>4} commits | tail={} drn={} lvs={} | cumPUT={} cumW={:>9} | cmt p50/p99={:>5.0}/{:>6.0}us | lkp p50/p99={:>5.0}/{:>5.0}us | lkp={:.2}G / {}",
                step,
                d500.tail_len(),
                d500.drain_count,
                d500.leaf_count(),
                d_cum_puts,
                fmt_bytes(d_cum_written),
                pct(&mut d_commit_us.clone(), 0.50),
                pct(&mut d_commit_us.clone(), 0.99),
                pct(&mut lkp_us, 0.50),
                pct(&mut lkp_us, 0.99),
                lkp_io.total_gets() as f64 / probe_ids.len() as f64,
                fmt_bytes(lkp_io.bytes_read / probe_ids.len() as u64),
            );
        }
        if step == 2000 {
            break;
        }
        let (k, f, id) = make_op(step);
        let m = if k == 2 {
            (FlatMutation::Delete(id), -990, -1000, -1)
        } else if k == 0 {
            (FlatMutation::Upsert(f), 990, 1000, 1)
        } else {
            (FlatMutation::Upsert(f), 0, 0, 0)
        };
        store_d500.reset();
        let t = Instant::now();
        d500.commit_frag_mutations(vec![m.0], m.1, m.2, m.3).await;
        d_commit_us.push(t.elapsed().as_secs_f64() * 1e6);
        let io = store_d500.stats();
        d_cum_written += io.bytes_written;
        d_cum_puts += io.puts;
        d_cum_gets += io.total_gets();
    }
    commit_profiles.push(MeasuredCommitProfile {
        label: "FlatLeafDir",
        avg_puts: d_cum_puts as f64 / 2000.0,
        avg_gets: 1.0 + d_cum_gets as f64 / 2000.0,
        avg_bytes: d_cum_written as f64 / 2000.0,
    });

    // Cold-open check after 2,000 uncompacted commits
    {
        store_b500.reset();
        let cold_b =
            ManifestLsm::cold_open(Arc::clone(&store_b500), lsm500.header.version, &lsm500).await;
        let open_io = store_b500.stats();
        store_b500.reset();
        let t0 = Instant::now();
        let _ = cold_b.resolve_fragment(probe_ids[0]).await;
        let first_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let first_io = store_b500.stats();
        println!(
            "LsmModel    @2000 COLD open: {} GET ({}) | 1st cold lkp: {:.2} ms, {} GET ({}) [L1={}]",
            open_io.total_gets(),
            fmt_bytes(open_io.bytes_read),
            first_ms,
            first_io.total_gets(),
            fmt_bytes(first_io.bytes_read),
            lsm500.l1_run_count(),
        );
        store_d500.reset();
        let cold_d =
            FlatLeafDir::cold_open(Arc::clone(&store_d500), d500.header.version, &d500).await;
        let open_d_io = store_d500.stats();
        store_d500.reset();
        let t0 = Instant::now();
        let _ = cold_d.resolve_fragment(probe_ids[0]).await;
        let first_d_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let first_d_io = store_d500.stats();
        println!(
            "FlatLeafDir @2000 COLD open: {} GET ({}) | 1st cold lkp: {:.2} ms, {} GET ({}) [lvs={}]",
            open_d_io.total_gets(),
            fmt_bytes(open_d_io.bytes_read),
            first_d_ms,
            first_d_io.total_gets(),
            fmt_bytes(first_d_io.bytes_read),
            d500.leaf_count(),
        );
    }
    println!();

    // ------------------------------------------------------------------------
    // SUITE 5: Compaction & GC Reachability (50 retained versions)
    // ------------------------------------------------------------------------
    println!("### SUITE 5: COMPACTION & GC REACHABILITY (50 retained versions) [MEASURED]\n");
    {
        store_b500.reset();
        let t0 = Instant::now();
        lsm500.compact_metadata_frag().await;
        let cmp_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let cmp_io = store_b500.stats();

        let retained: Vec<u64> = ((lsm500.header.version - 49)..=lsm500.header.version).collect();
        store_b500.reset();
        let t0 = Instant::now();
        let live_b = ManifestLsm::gc_reachable_objects(&store_b500, &retained).await;
        let gc_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let gc_io = store_b500.stats();
        println!(
            "LsmModel    compact_metadata : {:>6.1} ms | {} PUT, {} GET | written {} | GC walk: {:.2} ms, {} GET, {} unique _meta/ objs",
            cmp_ms,
            cmp_io.puts,
            cmp_io.total_gets(),
            fmt_bytes(cmp_io.bytes_written),
            gc_ms,
            gc_io.total_gets(),
            live_b.len()
        );
    }
    {
        store_c500.reset();
        let t0 = Instant::now();
        c500.drain_root_buffer().await;
        let cmp_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let cmp_io = store_c500.stats();
        let live_c = c500.gc_unique_objects();
        println!(
            "PackedTree  flush_root       : {:>6.1} ms | {} PUT, {} GET | written {} | single-ver live _bt/ objs: {}",
            cmp_ms,
            cmp_io.puts,
            cmp_io.total_gets(),
            fmt_bytes(cmp_io.bytes_written),
            live_c.len()
        );
    }
    {
        store_d500.reset();
        let t0 = Instant::now();
        d500.compact_packs().await;
        let cmp_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let cmp_io = store_d500.stats();

        let retained: Vec<u64> = ((d500.header.version - 49)..=d500.header.version).collect();
        store_d500.reset();
        let t0 = Instant::now();
        let live_d = FlatLeafDir::gc_reachable_objects(&store_d500, &retained).await;
        let gc_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let gc_io = store_d500.stats();
        println!(
            "FlatLeafDir compact_packs    : {:>6.1} ms | {} PUT, {} GET | written {} | GC walk: {:.2} ms, {} GET, {} unique _meta/ objs",
            cmp_ms,
            cmp_io.puts,
            cmp_io.total_gets(),
            fmt_bytes(cmp_io.bytes_written),
            gc_ms,
            gc_io.total_gets(),
            live_d.len()
        );
    }
    println!();

    // ------------------------------------------------------------------------
    // SUITE 6: Single-Writer Commit Window Model (derived from measured IO)
    // ------------------------------------------------------------------------
    println!(
        "### SUITE 6: MODELED S3 COMMIT WINDOW [MODELED from Suites 2 & 4 measured RPCs/bytes]\n"
    );
    println!(
        "Formula: crit_window_ms = (avg_puts + avg_gets) * {S3_RPC_RTT_MS:.0}ms + (avg_bytes / {S3_SINGLE_STREAM_MIB_PER_SEC:.0} MiB/s)"
    );
    println!(
        "{:<14} {:>10} {:>10} {:>12} {:>14} {:>14}",
        "Layout", "Avg PUTs", "Avg GETs", "Avg Bytes", "CritWin (ms)", "1-Try $/1M"
    );
    for p in &commit_profiles {
        let transfer_ms = (p.avg_bytes / (S3_SINGLE_STREAM_MIB_PER_SEC * 1024.0 * 1024.0)) * 1000.0;
        let win_ms = (p.avg_puts + p.avg_gets) * S3_RPC_RTT_MS + transfer_ms;
        let one_try_cost =
            p.avg_puts * S3_PUT_COST_PER_MILLION + p.avg_gets * S3_GET_COST_PER_MILLION;
        println!(
            "{:<14} {:>10.2} {:>10.2} {:>12} {:>14.1} {:>13.2}",
            p.label,
            p.avg_puts,
            p.avg_gets,
            fmt_bytes(p.avg_bytes as u64),
            win_ms,
            one_try_cost
        );
    }
    println!("\nNOTE: Single-try cost excludes CAS retries and S3 data-transfer charges.");
}
