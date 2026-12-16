// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Microbenchmarks and heap-allocation measurements for `CommitArtifacts` and
//! `CompositeOperation` conflict replay / rebasing in `lance-table-runtime`.
//!
//! Run with:
//! `cargo test -p lance-table-runtime --test validation_benchmarks -- --ignored --nocapture --test-threads=1`

use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Instant;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_table::format::key_existence::{KeyExistenceFilterBuilder, KeyValue};
use lance_table::format::{
    DeletionFile, DeletionFileType, Fragment, Manifest, ManifestBuildConfig,
};
use lance_table::transaction::action::{
    Action, AddDataFile, AddFragment, AddFragmentParts, AssertCellsUnchanged, AssertUniqueKeys,
    CompositeOperation, FieldRef, Ref, RowSelection, SelectedRows, SetDeletionFile, UserStep,
};
use lance_table::transaction::{Operation, ReadVersionState, Transaction, TransactionBuilder};
use lance_table_runtime::commit::CommitArtifacts;
use lance_table_runtime::commit::conflict_resolver::TransactionRebase;
use lance_table_runtime::write::TargetBaseInfo;
use lance_table_runtime::{CommitBuilder, InsertBuilder, Table, WriteMode, WriteParams};
use object_store::path::Path;

struct StatsAllocator;

static TRACK_ALLOCS: AtomicBool = AtomicBool::new(false);
static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn record_alloc(bytes: usize) {
    if TRACK_ALLOCS.load(Ordering::Relaxed) {
        ALLOC_COUNT.fetch_add(1, Ordering::Relaxed);
        ALLOC_BYTES.fetch_add(bytes, Ordering::Relaxed);
    }
}

unsafe impl GlobalAlloc for StatsAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_alloc(layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_alloc(layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_alloc(new_size);
        unsafe { System.realloc(ptr, layout, new_size) }
    }
}

#[global_allocator]
static BENCH_ALLOCATOR: StatsAllocator = StatsAllocator;

const WARMUP_REPS: usize = 3;
const BENCH_REPS: usize = 15;

fn bench_sync<I, R>(name: &str, mut setup: impl FnMut() -> I, mut op: impl FnMut(I) -> R) {
    for _ in 0..WARMUP_REPS {
        let input = setup();
        let out = op(input);
        black_box(out);
    }

    let mut times_ns = Vec::with_capacity(BENCH_REPS);
    let mut alloc_counts = Vec::with_capacity(BENCH_REPS);
    let mut alloc_bytes = Vec::with_capacity(BENCH_REPS);

    for _ in 0..BENCH_REPS {
        let input = setup();
        TRACK_ALLOCS.store(false, Ordering::SeqCst);
        ALLOC_COUNT.store(0, Ordering::SeqCst);
        ALLOC_BYTES.store(0, Ordering::SeqCst);

        TRACK_ALLOCS.store(true, Ordering::SeqCst);
        let t0 = Instant::now();
        let out = op(input);
        let elapsed = t0.elapsed();
        TRACK_ALLOCS.store(false, Ordering::SeqCst);

        let count = ALLOC_COUNT.load(Ordering::SeqCst);
        let bytes = ALLOC_BYTES.load(Ordering::SeqCst);
        black_box(&out);
        drop(out);

        times_ns.push(elapsed.as_nanos() as u64);
        alloc_counts.push(count);
        alloc_bytes.push(bytes);
    }

    println!(
        "BENCH_JSON:{{\"suite\":\"lance-table-runtime\",\"case\":\"{name}\",\"n\":{BENCH_REPS},\"times_ns\":{times_ns:?},\"alloc_counts\":{alloc_counts:?},\"alloc_bytes\":{alloc_bytes:?}}}"
    );
}

async fn bench_async<I, R, F>(
    name: &str,
    mut setup: impl FnMut(usize) -> std::pin::Pin<Box<dyn std::future::Future<Output = I>>>,
    mut op: impl FnMut(I) -> F,
) where
    F: std::future::Future<Output = R>,
{
    for i in 0..WARMUP_REPS {
        let input = setup(i).await;
        let out = op(input).await;
        black_box(out);
    }

    let mut times_ns = Vec::with_capacity(BENCH_REPS);
    let mut alloc_counts = Vec::with_capacity(BENCH_REPS);
    let mut alloc_bytes = Vec::with_capacity(BENCH_REPS);

    for i in 0..BENCH_REPS {
        let input = setup(WARMUP_REPS + i).await;
        TRACK_ALLOCS.store(false, Ordering::SeqCst);
        ALLOC_COUNT.store(0, Ordering::SeqCst);
        ALLOC_BYTES.store(0, Ordering::SeqCst);

        TRACK_ALLOCS.store(true, Ordering::SeqCst);
        let t0 = Instant::now();
        let out = op(input).await;
        let elapsed = t0.elapsed();
        TRACK_ALLOCS.store(false, Ordering::SeqCst);

        let count = ALLOC_COUNT.load(Ordering::SeqCst);
        let bytes = ALLOC_BYTES.load(Ordering::SeqCst);
        black_box(&out);
        drop(out);

        times_ns.push(elapsed.as_nanos() as u64);
        alloc_counts.push(count);
        alloc_bytes.push(bytes);
    }

    println!(
        "BENCH_JSON:{{\"suite\":\"lance-table-runtime\",\"case\":\"{name}\",\"n\":{BENCH_REPS},\"times_ns\":{times_ns:?},\"alloc_counts\":{alloc_counts:?},\"alloc_bytes\":{alloc_bytes:?}}}"
    );
}

fn sample_fragment(idx: usize) -> Fragment {
    let mut frag = Fragment::new(0).with_file(
        format!("data/step_{idx}.lance"),
        vec![0, 1],
        vec![0, 1],
        ConcreteFileVersion::V2_1,
        None,
    );
    frag.physical_rows = Some(10);
    frag
}

#[test]
#[ignore]
fn bench_commit_artifacts_extend() {
    let store = Arc::new(ObjectStore::memory());
    let base_a = TargetBaseInfo {
        base_id: 1,
        object_store: store.clone(),
        base_dir: Path::from("base_a"),
        is_dataset_root: true,
    };
    let base_b = TargetBaseInfo {
        base_id: 2,
        object_store: store,
        base_dir: Path::from("base_b"),
        is_dataset_root: true,
    };

    for &steps in &[1usize, 10, 100] {
        bench_sync(
            &format!("commit_artifacts_extend_{steps}"),
            || {
                (0..steps)
                    .map(|s| {
                        CommitArtifacts::new()
                            .with_data_fragments(vec![
                                sample_fragment(s * 2),
                                sample_fragment(s * 2 + 1),
                            ])
                            .with_deletion_files(vec![
                                format!("_deletions/{s}-0-0.arrow"),
                                format!("_deletions/{s}-1-0.arrow"),
                            ])
                            .with_target_bases(Some(vec![base_a.clone(), base_b.clone()]))
                    })
                    .collect::<Vec<_>>()
            },
            |items| {
                let mut acc = CommitArtifacts::new();
                for item in items {
                    acc.extend(item);
                }
                acc
            },
        );
    }
}

fn kv_batch(start: i32, len: i32) -> RecordBatch {
    let ids = Arc::new(Int32Array::from_iter_values(start..start + len)) as ArrayRef;
    let vals = Arc::new(Int32Array::from_iter_values(
        (start..start + len).map(|x| x * 10),
    )) as ArrayRef;
    RecordBatch::try_from_iter([("id", ids), ("val", vals)]).unwrap()
}

fn composite_append_tx(
    read_version: u64,
    frag: Fragment,
    idx: usize,
    unique_key: Option<i64>,
) -> Transaction {
    let data_file = frag.files[0].clone();
    let mut actions = vec![
        Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
            id: Ref::Local(0),
            physical_rows: frag.physical_rows.unwrap_or(10) as u64,
            row_id_meta: frag.row_id_meta,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            data_change: true,
        })),
        Action::AddDataFile(
            AddDataFile::try_new_unchecked(
                Ref::Local(0),
                lance_table::format::DataFile {
                    fields: Arc::<[i32]>::from([]),
                    base_id: None,
                    ..data_file
                },
                vec![FieldRef::Committed(0), FieldRef::Committed(1)],
                None,
                true,
            )
            .unwrap(),
        ),
    ];
    if let Some(key) = unique_key {
        let mut kf = KeyExistenceFilterBuilder::new(vec![0]);
        kf.insert(KeyValue::Int64(key)).unwrap();
        actions.push(Action::AssertUniqueKeys(
            AssertUniqueKeys::try_new_unchecked(vec![FieldRef::Committed(0)], kf.build()).unwrap(),
        ));
    }
    TransactionBuilder::new(
        read_version,
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
            "append", actions,
        )])),
    )
    .uuid(format!("bench-append-{idx}"))
    .build()
}

fn composite_merge_insert_tx(
    read_version: u64,
    target_frag_id: u64,
    frag: Fragment,
    idx: usize,
) -> Transaction {
    let mut deleted = roaring::RoaringBitmap::new();
    deleted.insert(0);
    let mut inline_bytes = Vec::new();
    deleted.serialize_into(&mut inline_bytes).unwrap();
    let dv = DeletionFile {
        read_version,
        id: 1,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: Some(inline_bytes.into()),
    };

    let mut kf = KeyExistenceFilterBuilder::new(vec![0]);
    kf.insert(KeyValue::Int64(1_000_000 + idx as i64)).unwrap();

    let data_file = frag.files[0].clone();
    let actions = vec![
        Action::AssertCellsUnchanged(
            AssertCellsUnchanged::try_new(
                vec![FieldRef::Committed(0), FieldRef::Committed(1)],
                vec![RowSelection {
                    fragment_id: target_frag_id as u32,
                    rows: SelectedRows::Full,
                }],
            )
            .unwrap(),
        ),
        Action::SetDeletionFile(
            SetDeletionFile::try_new_unchecked(Ref::Committed(target_frag_id), dv, None, true)
                .unwrap(),
        ),
        Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
            id: Ref::Local(0),
            physical_rows: frag.physical_rows.unwrap_or(10) as u64,
            row_id_meta: frag.row_id_meta,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            data_change: true,
        })),
        Action::AddDataFile(
            AddDataFile::try_new_unchecked(
                Ref::Local(0),
                lance_table::format::DataFile {
                    fields: Arc::<[i32]>::from([]),
                    base_id: None,
                    ..data_file
                },
                vec![FieldRef::Committed(0), FieldRef::Committed(1)],
                None,
                true,
            )
            .unwrap(),
        ),
        Action::AssertUniqueKeys(
            AssertUniqueKeys::try_new_unchecked(vec![FieldRef::Committed(0)], kf.build()).unwrap(),
        ),
    ];

    TransactionBuilder::new(
        read_version,
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
            "merge_insert",
            actions,
        )])),
    )
    .uuid(format!("bench-mi-{idx}"))
    .build()
}

async fn setup_concurrent_table(
    uri: &str,
    concurrent_commits: usize,
) -> (Table, Table, Vec<(u64, Transaction)>, Fragment) {
    let base_table = InsertBuilder::new(uri)
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            max_rows_per_file: 10,
            ..Default::default()
        })
        .execute(vec![kv_batch(0, 50)])
        .await
        .unwrap();

    let mut latest = base_table.clone();
    let mut committed = Vec::with_capacity(concurrent_commits);
    let append_params = WriteParams {
        mode: WriteMode::Append,
        ..Default::default()
    };
    for c in 0..concurrent_commits {
        let written = InsertBuilder::new(&latest)
            .with_params(&append_params)
            .write_uncommitted_fragments(vec![kv_batch(100 + (c as i32) * 10, 10)])
            .await
            .unwrap();
        let tx = composite_append_tx(
            latest.manifest.version,
            written.fragments.into_iter().next().unwrap(),
            1000 + c,
            Some(100 + c as i64),
        );
        let ver = latest.manifest.version + 1;
        latest = CommitBuilder::new(&latest)
            .with_experimental_composite_operations(true)
            .execute(tx.clone())
            .await
            .unwrap();
        committed.push((ver, tx));
    }

    let pending_written = InsertBuilder::new(&base_table)
        .with_params(&append_params)
        .write_uncommitted_fragments(vec![kv_batch(10_000, 10)])
        .await
        .unwrap();
    let pending_frag = pending_written.fragments.into_iter().next().unwrap();

    (base_table, latest, committed, pending_frag)
}

#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn bench_conflict_replay_and_rebase() {
    for &concurrent_commits in &[1usize, 10] {
        // 1. In-memory metadata rebase check + manifest re-apply (TransactionRebase + build_manifest)
        let (_dir, base_table, latest, committed, pending_frag) = {
            let dir = TempStrDir::default();
            let uri = format!("{}/table", dir.as_str());
            let (b, l, c, f) = setup_concurrent_table(&uri, concurrent_commits).await;
            (dir, b, l, c, f)
        };
        let since_manifest: Arc<Manifest> = base_table.manifest.clone();
        let latest_manifest: Arc<Manifest> = latest.manifest.clone();

        for kind in ["append", "merge_insert"] {
            let pending_template = if kind == "append" {
                composite_append_tx(
                    base_table.manifest.version,
                    pending_frag.clone(),
                    9001,
                    None,
                )
            } else {
                composite_merge_insert_tx(
                    base_table.manifest.version,
                    0,
                    pending_frag.clone(),
                    9002,
                )
            };

            bench_async(
                &format!("rebase_metadata_{kind}_{concurrent_commits}_concurrent"),
                |_| {
                    let latest_ref = latest.clone();
                    let tx = pending_template.clone();
                    let since = since_manifest.clone();
                    let latest_m = latest_manifest.clone();
                    let committed_txs: Vec<(u64, Transaction)> = committed.clone();
                    Box::pin(async move { (latest_ref, tx, since, latest_m, committed_txs) })
                },
                |(latest_ref, tx, since, latest_m, committed_txs)| async move {
                    let mut rebase = TransactionRebase::try_new(&latest_ref, tx, None)
                        .await
                        .unwrap();
                    let refs: Vec<(u64, &Transaction)> =
                        committed_txs.iter().map(|(v, t)| (*v, t)).collect();
                    rebase.check_txns(&since, &latest_m, &refs).unwrap();
                    let rebased_tx = rebase.finish(&latest_ref).await.unwrap();
                    rebased_tx
                        .build_manifest_with_read_version(
                            Some(&latest_m),
                            vec![],
                            "bench-rebased.txn",
                            &ManifestBuildConfig::default(),
                            Some(ReadVersionState {
                                manifest: &since,
                                indices: &[],
                            }),
                        )
                        .unwrap()
                },
            )
            .await;
        }

        // 2. Full CommitBuilder::execute rebase + commit over 1 and 10 concurrent versions
        for kind in ["append", "merge_insert"] {
            bench_async(
                &format!("commit_builder_rebase_{kind}_{concurrent_commits}_concurrent"),
                |rep| {
                    Box::pin(async move {
                        let dir = TempStrDir::default();
                        let uri = format!("{}/table", dir.as_str());
                        let (base_t, _latest_t, _committed, p_frag) =
                            setup_concurrent_table(&uri, concurrent_commits).await;
                        let tx = if kind == "append" {
                            composite_append_tx(base_t.manifest.version, p_frag, 8000 + rep, None)
                        } else {
                            composite_merge_insert_tx(
                                base_t.manifest.version,
                                0,
                                p_frag,
                                8000 + rep,
                            )
                        };
                        (dir, base_t, tx)
                    })
                },
                |(_dir, base_t, tx)| async move {
                    CommitBuilder::new(&base_t)
                        .with_max_retries(3)
                        .with_experimental_composite_operations(true)
                        .execute(tx)
                        .await
                        .unwrap()
                },
            )
            .await;
        }
    }
}
