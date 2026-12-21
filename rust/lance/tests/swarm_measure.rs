// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Local, opt-in traces. Set LSM_OUT to a fresh JSONL path. Each line is written
//! synchronously after its timer ends, so partial runs survive a failed assertion.

use std::alloc::System;
use std::env;
use std::fs::{self, File};
use std::io::Write;
use std::ops::Range;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{Array, ArrayRef, Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use futures::{StreamExt, TryStreamExt, stream};
use lance::dataset::fragment::FileFragment;
use lance::dataset::transaction::{DataReplacementGroup, Operation};
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteParams};
use lance::{Dataset, Error, Result};
use lance_io::utils::tracking_store::IoStats;
use lance_table::format::{Fragment, LsmDomain, LsmSuperblockLocation, pb};
use lance_table::io::manifest_lsm::LsmConfig;
use lance_table::transaction::Transaction;
use prost::Message;
use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde_json::{Value, json};
use tracking_allocator::{AllocationGroupId, AllocationRegistry, AllocationTracker, Allocator};

#[global_allocator]
static ALLOCATOR: Allocator<System> = Allocator::system();
static ALLOCS: AtomicU64 = AtomicU64::new(0);
static BYTES: AtomicU64 = AtomicU64::new(0);

struct Counts;

impl AllocationTracker for Counts {
    fn allocated(&self, _: usize, _: usize, bytes: usize, _: AllocationGroupId) {
        ALLOCS.fetch_add(1, Ordering::Relaxed);
        BYTES.fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn deallocated(
        &self,
        _: usize,
        _: usize,
        _: usize,
        _: AllocationGroupId,
        _: AllocationGroupId,
    ) {
    }
}

fn start_counting() {
    ALLOCS.store(0, Ordering::Relaxed);
    BYTES.store(0, Ordering::Relaxed);
    AllocationRegistry::enable_tracking();
}

fn allocations() -> Value {
    AllocationRegistry::disable_tracking();
    json!([
        ALLOCS.load(Ordering::Relaxed),
        BYTES.load(Ordering::Relaxed)
    ])
}

fn number(key: &str, default: usize) -> usize {
    env::var(key)
        .map(|v| v.parse::<usize>().unwrap())
        .unwrap_or(default)
}

struct Trace {
    output: File,
    cfg: Value,
    case: String,
    shape: String,
    fragments: usize,
    rows: usize,
    groups: usize,
    width: usize,
    updates: usize,
    writers: usize,
    touch: usize,
    train_every: usize,
    soft: usize,
    hard: usize,
    audit_additions: bool,
}

impl Trace {
    fn log(&self, phase: &str, data: Value) {
        let mut output = &self.output;
        writeln!(
            output,
            "{}",
            json!({"run":self.cfg, "phase":phase, "data":data})
        )
        .unwrap();
    }
}

fn io(stats: &IoStats) -> Value {
    // Only requests with actual ranges support path-level byte attribution.
    let mut meta_ranges = 0;
    let mut meta_gets = 0;
    let mut meta_writes = 0;
    let mut data_ranges = 0;
    let mut full_reads = 0;
    let mut sst_ranges = 0;
    for r in &stats.requests {
        let path = r.path.as_ref();
        let metadata = ["_meta/", "_versions/", "_transactions/"]
            .iter()
            .any(|p| path.contains(p));
        if let Some(range) = &r.range {
            let bytes = range.end - range.start;
            if metadata {
                meta_gets += 1;
                meta_ranges += bytes;
            } else {
                data_ranges += bytes;
            }
            if path.ends_with(".sst") {
                sst_ranges += bytes;
            }
        } else if r.method == "get_all" {
            full_reads += 1;
        } else if metadata && (r.method.starts_with("put") || r.method.starts_with("write")) {
            meta_writes += 1;
        }
    }
    json!({"reads":stats.read_iops,"read_bytes":stats.read_bytes,
        "writes":stats.write_iops,"write_bytes":stats.written_bytes,
        "stages":stats.num_stages,"meta_ranges":meta_ranges,
        "meta_gets":meta_gets,"meta_puts":meta_writes,"sst_ranges":sst_ranges,
        "data_ranges":data_ranges,"get_all_calls":full_reads,
        "unattributed_read_bytes":stats.read_bytes.checked_sub(meta_ranges + data_ranges)})
}

fn field_name(i: usize) -> String {
    match i {
        0 => "image_id".into(),
        1 => "label".into(),
        _ => format!("embedding_{i:04}"),
    }
}

fn fields(cols: Range<usize>) -> Vec<Field> {
    cols.map(|i| Field::new(field_name(i), DataType::Int32, true))
        .collect()
}

// Use a distinct value for every row and column. Hot-key writes have known output
// independent of prior contents, so a CAS retry may safely reuse the staged file.
fn cell(row: usize, col: usize, edit: usize) -> i32 {
    if col == 2 && edit > 0 {
        -i32::try_from(edit * 100_000 + row).unwrap()
    } else {
        i32::try_from(row * 10_000 + col).unwrap()
    }
}

fn batch(rows: Range<usize>, cols: Range<usize>, edit: usize) -> Result<RecordBatch> {
    let schema = Arc::new(Schema::new(fields(cols.clone())));
    let arrays = cols
        .map(|col| {
            Arc::new(Int32Array::from_iter_values(
                rows.clone().map(|row| cell(row, col, edit)),
            )) as ArrayRef
        })
        .collect();
    Ok(RecordBatch::try_new(schema, arrays)?)
}

async fn stage(
    ds: &Dataset,
    ids: &[usize],
    rows: usize,
    cols: Range<usize>,
    edit: usize,
) -> Result<Vec<DataReplacementGroup>> {
    let projected = ds
        .schema()
        .project(&cols.clone().map(field_name).collect::<Vec<_>>())?;
    let fragments = if ds.is_manifest_lsm() {
        let u64_ids: Vec<u64> = ids.iter().map(|&id| id as u64).collect();
        ds.lsm_reader()
            .lookup_fragments(ds.manifest(), &u64_ids)
            .await?
            .into_iter()
            .map(|(fid, found)| {
                let frag = found.expect("staged fragment must exist");
                assert_eq!(frag.id, fid);
                frag
            })
            .collect::<Vec<_>>()
    } else {
        ids.iter()
            .map(|&id| ds.manifest().fragment_by_id(id as u64).unwrap().clone())
            .collect::<Vec<_>>()
    };
    let ds = Arc::new(ds.clone());
    stream::iter(ids.iter().copied().zip(fragments))
        .map(|(id, fragment)| {
            let ds = ds.clone();
            let projected = &projected;
            let cols = cols.clone();
            async move {
                let file = FileFragment::new(ds, fragment);
                let values = batch(id * rows..(id + 1) * rows, cols, edit)?;
                file.write_columns(stream::iter([Ok(values)]), projected)
                    .await
            }
        })
        .buffered(8)
        .try_collect()
        .await
}

async fn seed(t: &Trace, uri: &str) -> Result<()> {
    let (initial, total) = match t.case.as_str() {
        "wide" => (1000 / t.groups, 1000),
        "cycle" => (2, 3),
        "evolution" => (2, 2 + (t.groups + 1) * t.width),
        _ => (3, 3),
    };
    let values = batch(0..t.rows * t.fragments, 0..initial, 0)?;
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(values.clone())], values.schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: t.rows,
            ..Default::default()
        }),
    )
    .await?;
    if initial < total {
        ds.add_columns(
            NewColumnTransform::AllNulls(Arc::new(Schema::new(fields(initial..total)))),
            None,
            None,
        )
        .await?;
    }
    // Build the physical layout once on flat. Both candidates get byte-for-byte
    // copies of this fixture including all data files and historical manifests.
    if t.case == "wide" && initial != total {
        let ids = (0..t.fragments).collect::<Vec<_>>();
        let mut fragments = ds.resolve_fragments().await?.as_ref().clone();
        for col in (initial..total).step_by(initial) {
            for DataReplacementGroup(id, file) in
                stage(&ds, &ids, t.rows, col..col + initial, 0).await?
            {
                fragments[id as usize].files.push(file);
            }
        }
        let op = Operation::Merge {
            fragments,
            schema: ds.schema().clone(),
            preserves_nullability: true,
        };
        ds = CommitBuilder::new(Arc::new(ds.clone()))
            .execute(Transaction::new_from_version(ds.version_id(), op))
            .await?;
    }
    let frags = ds.resolve_fragments().await?;
    assert_eq!(frags.len(), t.fragments);
    for (i, f) in frags.iter().enumerate() {
        assert_eq!(f.id, i as u64);
        assert_eq!(f.physical_rows, Some(t.rows));
        if t.case == "wide" {
            assert_eq!(f.files.len(), t.groups);
        }
    }
    Ok(())
}

fn copy_tree(from: &Path, to: &Path) -> std::io::Result<()> {
    fs::create_dir(to)?;
    for entry in fs::read_dir(from)? {
        let entry = entry?;
        let dst = to.join(entry.file_name());
        if entry.file_type()?.is_dir() {
            copy_tree(&entry.path(), &dst)?;
        } else {
            fs::copy(entry.path(), dst)?;
        }
    }
    Ok(())
}

fn retained(dir: &Path) -> std::io::Result<(u64, u64)> {
    let mut bytes = 0;
    let mut objects = 0;
    for entry in fs::read_dir(dir)? {
        let item = entry?;
        if item.file_type()?.is_dir() {
            let (b, n) = retained(&item.path())?;
            bytes += b;
            objects += n;
        } else {
            bytes += item.metadata()?.len();
            objects += 1;
        }
    }
    Ok((bytes, objects))
}

async fn state(t: &Trace, uri: &str, label: &str) -> Result<Arc<Vec<Fragment>>> {
    let ds = Dataset::open(uri).await?;
    let frags = ds.resolve_fragments().await?;
    let logical: usize = frags
        .iter()
        .map(|f| pb::DataFragment::from(f).encoded_len())
        .sum();
    let files: usize = frags.iter().map(|f| f.files.len()).sum();
    let path = Path::new(uri);
    let (all, n) = retained(path)?;
    let (data, dn) = retained(&path.join("data"))?;
    let mut reachable = 0;
    let mut runs = 0;
    let mut tail = 0;
    let mut oldest_seq = None;
    let mut partitions = 0;
    let mut directory_wire_bytes = 0;
    if let Some(lsm) = &ds.manifest().manifest_lsm {
        let reader = ds.lsm_reader();
        let root = reader
            .load_superblock(ds.manifest())
            .await?
            .superblock
            .frag_root
            .unwrap();
        runs = root.l1_runs.len();
        tail = lsm.frag_l0_tail.len();
        oldest_seq = root
            .l1_runs
            .iter()
            .map(|r| r.min_seq)
            .chain(lsm.frag_l0_tail.iter().map(|d| d.seq))
            .min();
        partitions = root
            .l1_runs
            .iter()
            .map(|r| r.partitions.len())
            .sum::<usize>();
        directory_wire_bytes = root.encoded_len();
        let live = reader.collect_reachable_files(ds.manifest()).await?;
        assert_eq!(live.fragments.as_slice(), frags.as_slice());
        for (base, rel) in live.meta_objects {
            assert!(base.is_none());
            reachable += path.join(rel).metadata()?.len();
        }
        if label == "final" || label == "drained" {
            assert_eq!((runs, tail), (0, 0), "unpaid consolidation work");
        }
    }
    let stats = ds.object_store(None).await?.io_stats_incremental();
    t.log("account",json!({"label":label, "version":ds.version_id(),"fragments":frags.len(),
        "live_descriptors":files,"logical_fragment_pb_bytes":logical,
        "retained_bytes":all,"retained_objects":n,"retained_metadata_bytes":all-data,
        "retained_metadata_objects":n-dn,"reachable_external_meta_bytes":reachable,
        "oldest_seq":oldest_seq,"oldest_age_versions":oldest_seq.map(|seq|ds.version_id().checked_sub(seq).unwrap()),
        "partitions":partitions,"frag_directory_pb_bytes":directory_wire_bytes,
        "manifest_bytes":ds.manifest_location().size,"l0":tail,"l1":runs,"diagnostic_io":io(&stats)}));
    Ok(frags)
}

struct Expected {
    active: usize,
    edits: Vec<usize>,
}

async fn scan(
    t: &Trace,
    uri: &str,
    phase: &str,
    projection: &str,
    warm: Option<Dataset>,
    expected: &Expected,
) -> Result<Dataset> {
    let start = Instant::now();
    let cache = if warm.is_some() { "session" } else { "fresh" };
    let ds = if let Some(mut ds) = warm {
        ds.checkout_latest().await?;
        ds
    } else {
        Dataset::open(uri).await?
    };
    let open_ns = start.elapsed().as_nanos();
    let store = ds.object_store(None).await?;
    let mut scanner = ds.scan();
    scanner.scan_in_order(true).batch_size(t.rows);
    let mut count = expected.edits.len();
    let mut offset = 0;
    if projection == "original" {
        scanner.project(&["image_id", "label"])?;
    } else if projection == "middle4" {
        count = 4;
        offset = (expected.edits.len() - count) / 2;
        let mut selected = Vec::with_capacity(count);
        for id in offset..offset + count {
            let f = if ds.is_manifest_lsm() {
                ds.lsm_reader()
                    .lookup_fragment(ds.manifest(), id as u64)
                    .await?
                    .unwrap()
            } else {
                ds.manifest().fragment_by_id(id as u64).unwrap().clone()
            };
            selected.push(f);
        }
        scanner.with_fragments(selected);
    }
    let width = if projection == "original" {
        2
    } else {
        ds.schema().fields.len()
    };
    let mut batches = scanner.try_into_stream().await?;
    let mut received = None;
    let mut first_stats = IoStats::default();
    let mut rows = 0;
    while let Some(batch) = batches.try_next().await? {
        if batch.num_rows() > 0 && received.is_none() {
            received = Some(start.elapsed().as_nanos());
            first_stats = store.io_stats_incremental();
        }
        assert_eq!(batch.num_columns(), width);
        for (col, array) in batch.columns().iter().enumerate() {
            let ints = array.as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..batch.num_rows() {
                let row = offset * t.rows + rows + i;
                let absent = col >= expected.active
                    || (t.case == "cycle" && col == 2 && expected.edits[row / t.rows] == 0);
                assert_eq!(
                    ints.is_null(i),
                    absent,
                    "unexpected nullability row={row} col={col}"
                );
                if !absent {
                    assert_eq!(
                        ints.value(i),
                        cell(row, col, expected.edits[row / t.rows]),
                        "row={row} col={col}"
                    );
                }
            }
        }
        rows += batch.num_rows();
    }
    let elapsed = start.elapsed();
    assert_eq!(rows, t.rows * count);
    let first_io = io(&first_stats);
    let mut stats = first_stats;
    stats += store.io_stats_incremental();
    let meta = ds.session().cache_diagnostics().metadata;
    let reader = ds.lsm_reader();
    let sst = reader.cache();
    t.log("scan",json!({"label":phase,"projection":projection,"cache":cache,"rows":rows,"width":width,
        "first_batch_io":first_io,"cache_hits":meta.activity.hits,"cache_misses":meta.activity.misses,
        "metadata_capacity":meta.backend.capacity_bytes,"metadata_resident":meta.backend.size_bytes,
        "cached_sst_leaves":sst.leaf_page_len(),"cached_dicts":sst.pack_dict_len(),
        "version":ds.version_id(),"open_ns":open_ns,"first_batch_ns":received.unwrap(),
        "elapsed_ns":elapsed.as_nanos(),"rows_s":rows as f64/elapsed.as_secs_f64(),"io":io(&stats)}));
    Ok(ds)
}

fn config() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: number("LSM_LEAVES", 16),
        sst_leaves: number("LSM_PACK", 4),
        ..Default::default()
    }
}

async fn drain(t: &Trace, ds: &mut Dataset) -> Result<()> {
    let store = ds.object_store(None).await?;
    let mut passes = 0;
    let start = Instant::now();
    if ds.is_manifest_lsm() {
        let cfg = LsmConfig {
            max_l1_runs: 1,
            compaction_policy: lance_table::io::manifest_lsm::CompactionPolicy::FullDrain,
            ..config()
        };
        while ds
            .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
            .await?
        {
            passes += 1;
            assert!(passes <= 8, "final drain failed to converge");
        }
    }
    let elapsed = start.elapsed();
    t.log(
        "drain",
        json!({"elapsed_ns":elapsed.as_nanos(), "passes":passes,
        "version":ds.version_id(),"io":io(&store.io_stats_incremental())}),
    );
    Ok(())
}

// An explicit client policy. Observe each committed wave, reading the root only
// when its immutable pointer changes. No inventory, listings or background work.
#[derive(Default)]
struct Pending {
    root: Option<LsmSuperblockLocation>,
    runs: usize,
    partitions: usize,
    bytes: u64,
    oldest: Option<(u64, u64)>,
    flushes: usize,
}

impl Pending {
    async fn sample(&mut self, t: &Trace, ds: &Dataset, after: &str) -> Result<usize> {
        let start = Instant::now();
        let store = ds.object_store(None).await?;
        let lsm = ds.manifest().manifest_lsm.as_ref().unwrap();
        let changed = self.root.as_ref() != Some(&lsm.superblock);
        if changed {
            let root = ds
                .lsm_reader()
                .load_superblock(ds.manifest())
                .await?
                .superblock
                .frag_root
                .unwrap();
            let runs = &root.l1_runs;
            self.root = Some(lsm.superblock.clone());
            if after == "wave" {
                self.flushes += runs.len().checked_sub(self.runs).unwrap();
            }
            self.runs = runs.len();
            self.oldest = runs.iter().map(|r| (r.min_seq, r.max_seq)).min();
            self.partitions = runs.iter().map(|r| r.partitions.len()).sum();
            self.bytes = runs
                .iter()
                .flat_map(|r| &r.partitions)
                .map(|p| p.object.as_ref().unwrap().file_size_bytes)
                .sum();
        }
        let tail = &lsm.frag_l0_tail;
        let tail_bytes: u64 = tail
            .iter()
            .map(|entry| {
                let spilled = match entry.payload.as_ref().unwrap() {
                    pb::l0_entry::Payload::InlineDelta(_) => 0,
                    pb::l0_entry::Payload::SpilledSst(s) => {
                        s.object.as_ref().unwrap().file_size_bytes
                    }
                };
                entry.encoded_len() as u64 + spilled
            })
            .sum();
        // Coalescing can supersede a hot key. The earliest surviving update in
        // the oldest nonempty run falls in its advertised sequence interval.
        let oldest = self.oldest.or_else(|| tail.first().map(|e| (e.seq, e.seq)));
        let version = ds.version_id();
        let high = oldest.map(|(min, _)| version.checked_sub(min).unwrap());
        let low = if t.case == "cycle" {
            // Each fragment edited once, so no coalesced action can disappear.
            high
        } else {
            oldest.map(|(_, max)| version.checked_sub(max).unwrap())
        };
        let elapsed = start.elapsed();
        t.log(
            "debt",
            json!({"after":after,"version":version,"changed":changed,
            "l0":tail.len(),"l1":self.runs,"partitions":self.partitions,
            "l0_entry_and_spill_bytes":tail_bytes,"l1_bytes":self.bytes,
            "flushes_since_drain":self.flushes,"oldest_seq_interval":oldest,
            "oldest_age_versions_low":low,"oldest_age_versions_high":high,
            "elapsed_ns":elapsed.as_nanos(),"io":io(&store.io_stats_incremental())}),
        );
        Ok(tail.len())
    }

    async fn maintain(&mut self, t: &Trace, ds: &mut Dataset) -> Result<()> {
        let previous = self.runs;
        let tail = self.sample(t, ds, "wave").await?;
        if self.runs == previous {
            return Ok(());
        }
        // Count completed L0 flushes independently of the current number of
        // runs. A soft merge alone must not let the oldest edit age forever.
        if self.flushes >= t.hard || self.runs >= t.hard {
            drain(t, ds).await?;
            self.flushes = 0;
            let tail = self.sample(t, ds, "drain").await?;
            assert_eq!((tail, self.runs), (0, 0));
        } else if t.soft != 0 && self.runs >= t.soft && tail == 0 {
            let old = self.runs;
            let store = ds.object_store(None).await?;
            let start = Instant::now();
            let changed = ds
                .compact_metadata(
                    LsmDomain::Frag,
                    Some(LsmConfig {
                        max_l1_runs: t.soft,
                        compaction_policy:
                            lance_table::io::manifest_lsm::CompactionPolicy::PrefixConsolidation {
                                max_runs: t.soft,
                            },
                        ..config()
                    }),
                )
                .await;
            let elapsed = start.elapsed();
            t.log(
                "coalesce",
                json!({"version":ds.version_id(),"before":old,
                "elapsed_ns":elapsed.as_nanos(),"io":io(&store.io_stats_incremental())}),
            );
            assert!(changed?, "oldest-prefix compaction made no progress");
            let tail = self.sample(t, ds, "coalesce").await?;
            assert_eq!(
                (tail, self.runs),
                (0, old - 1),
                "expected oldest two runs merged into one"
            );
        }
        Ok(())
    }
}

struct Edit {
    ids: Vec<usize>,
    cols: Range<usize>,
    value: usize,
}

#[derive(Default)]
struct Costs {
    waits: Vec<u128>,
    foreground: Duration,
    staging: Duration,
    failed: usize,
    stage_io: IoStats,
    commit_io: IoStats,
    pending: Pending,
}

impl Costs {
    fn report(&mut self, t: &Trace) {
        self.waits.sort_unstable();
        let n = self.waits.len();
        let q = |p: usize| self.waits[(n * p).div_ceil(100) - 1];
        t.log(
            "summary",
            json!({"committed":n,"failed_attempts":self.failed,
            "validated_commits_s":n as f64/self.foreground.as_secs_f64(),
            "commit_wall_ns":self.foreground.as_nanos(),"staging_wall_ns":self.staging.as_nanos(),
            "p50_ns":q(50),"p95_ns":q(95),"p99_ns":q(99),"max_ns":q(100),
            "stage_read_bytes":self.stage_io.read_bytes,"stage_write_bytes":self.stage_io.written_bytes,
            "commit_read_bytes":self.commit_io.read_bytes,"commit_write_bytes":self.commit_io.written_bytes}),
        );
    }
}

// Writers share a landing version. A CAS loser retries after the winning
// publication without implicit retries inside CommitBuilder. The submitted
// values depend only on the operation id and row coordinates.
async fn wave(
    t: &Trace,
    ds: &mut Dataset,
    expected: &mut Expected,
    edits: Vec<Edit>,
    costs: &mut Costs,
) -> Result<()> {
    let store = ds.object_store(None).await?;
    let base = ds.version_id();
    let start = Instant::now();
    let staged = futures::future::try_join_all(
        edits
            .iter()
            .map(|e| stage(ds, &e.ids, t.rows, e.cols.clone(), e.value)),
    )
    .await?;
    let stage_elapsed = start.elapsed();
    let stage_stats = store.io_stats_incremental();
    let mut waiting = staged.into_iter().enumerate().collect::<Vec<_>>();
    let n = waiting.len();
    let mut attempts = Vec::with_capacity(n);
    let mut settled = Vec::with_capacity(n);
    let mut failures = 0;
    let start = Instant::now();
    while !waiting.is_empty() {
        let snapshot = Arc::new(ds.clone());
        let landed = ds.version_id();
        let mut pending = stream::iter(waiting.into_iter().map(|(idx, groups)| {
            let snapshot = snapshot.clone();
            async move {
                let tx = Transaction::new_from_version(
                    landed,
                    Operation::DataReplacement {
                        replacements: groups.clone(),
                        data_change: true,
                    },
                );
                let result = CommitBuilder::new(snapshot)
                    .with_max_retries(0)
                    .execute(tx)
                    .await;
                (idx, groups, result)
            }
        }))
        .buffer_unordered(n);
        let mut retry = Vec::new();
        while let Some((idx, groups, result)) = pending.next().await {
            let elapsed = start.elapsed().as_nanos();
            match result {
                Ok(winner) => {
                    let version = winner.version_id();
                    assert!(version > landed);
                    settled.push((version, idx, elapsed));
                    if version > ds.version_id() {
                        *ds = winner;
                    }
                }
                Err(
                    err @ (Error::CommitConflict { .. } | Error::RetryableCommitConflict { .. }),
                ) => {
                    failures += 1;
                    attempts.push((idx, landed, elapsed, err.to_string()));
                    retry.push((idx, groups));
                }
                Err(err) => {
                    t.log("commit_error",json!({"base":base,"landed":landed,"error":err.to_string(),"io":io(&store.io_stats_incremental())}));
                    return Err(err);
                }
            }
        }
        assert!(
            ds.version_id() > landed,
            "all attempts failed without an advancing head"
        );
        waiting = retry;
    }
    let commit_elapsed = start.elapsed();
    let commit_stats = store.io_stats_incremental();
    assert_eq!(
        ds.object_store(None).await?.io_tracker().counter_id(),
        store.io_tracker().counter_id(),
        "store tracker changed during commit"
    );
    settled.sort_unstable();
    assert_eq!(settled.len(), n);
    for (i, &(version, idx, elapsed)) in settled.iter().enumerate() {
        assert_eq!(version, base + i as u64 + 1);
        costs.waits.push(elapsed);
        let edit = &edits[idx];
        for id in &edit.ids {
            expected.edits[*id] = edit.value;
        }
        expected.active = expected.active.max(edit.cols.end);
    }
    t.log(
        "wave",
        json!({"base":base,"targets":edits.iter().map(|e|&e.ids).collect::<Vec<_>>(),
        "stage_ns":stage_elapsed.as_nanos(),"commit_ns":commit_elapsed.as_nanos(),
        "stage_io":io(&stage_stats),"commit_io":io(&commit_stats),
        "settled_version_writer_wait_ns":settled,"failed_writer_version_wait_ns_reason":attempts}),
    );
    costs.failed += failures;
    costs.foreground += commit_elapsed;
    costs.staging += stage_elapsed;
    // Preserve totals without retaining every per-range diagnostic.
    let mut stage_stats = stage_stats;
    let mut commit_stats = commit_stats;
    stage_stats.requests = Vec::new();
    commit_stats.requests = Vec::new();
    costs.stage_io += stage_stats;
    costs.commit_io += commit_stats;
    Ok(())
}

struct Checkpoint {
    reader: Dataset,
    pending: Option<Arc<Vec<Fragment>>>,
}

async fn checkpoint(
    t: &Trace,
    uri: &str,
    label: &str,
    expected: &Expected,
    previous: Option<Checkpoint>,
) -> Result<Checkpoint> {
    // Reuse the independent accounting read. A changed field map can have
    // identical file counts and serialized length but silently lose a column.
    let current = state(t, uri, label).await?;
    if let Some(before) = previous.as_ref().and_then(|p| p.pending.as_ref()) {
        assert!(matches!(label, "drained" | "final"));
        assert_eq!(before.len(), current.len(), "{label} fragment count");
        let mut checked = 0usize;
        for (old, new) in before.iter().zip(current.iter()) {
            assert_eq!(old.id, new.id, "{label} fragment order");
            assert_eq!(
                old.files.len(),
                new.files.len(),
                "{label} fragment {}",
                old.id
            );
            for (slot, (left, right)) in old.files.iter().zip(&new.files).enumerate() {
                if left != right {
                    t.log(
                        "descriptor_mismatch",
                        json!({"label":label,"fragment":old.id,
                        "slot":slot,"before":format!("{left:?}"),"after":format!("{right:?}")}),
                    );
                    panic!(
                        "descriptor changed during {label}, fragment {} slot {slot}",
                        old.id
                    );
                }
                checked += 1;
            }
        }
        t.log(
            "descriptor_identity",
            json!({"label":label,"checked":checked}),
        );
    }
    let cold = scan(t, uri, label, "original", None, expected).await?;
    let warm = scan(
        t,
        uri,
        label,
        "original",
        Some(previous.map(|p| p.reader).unwrap_or(cold)),
        expected,
    )
    .await?;
    if t.case == "wide" {
        scan(t, uri, label, "middle4", None, expected).await?;
    }
    scan(t, uri, label, "full", None, expected).await?;
    Ok(Checkpoint {
        reader: warm,
        pending: matches!(label, "pending" | "additional").then_some(current),
    })
}

// Optional concurrent reader has its own session and independent request counters.
// Polling starts at the same time as this wave's staging. The original columns
// are immutable across all versions of the fixture.
async fn run_wave(
    t: &Trace,
    ds: &mut Dataset,
    expected: &mut Expected,
    edits: Vec<Edit>,
    costs: &mut Costs,
    wave_number: &mut usize,
) -> Result<()> {
    let train = t.train_every != 0 && (*wave_number).is_multiple_of(t.train_every);
    *wave_number += 1;
    if train {
        let projected = Expected {
            active: 2,
            edits: vec![0; t.fragments],
        };
        let uri = ds.uri().to_owned();
        let (_, ()) = futures::try_join!(
            Box::pin(scan(t, &uri, "concurrent", "original", None, &projected)),
            Box::pin(wave(t, ds, expected, edits, costs)),
        )?;
    } else {
        Box::pin(wave(t, ds, expected, edits, costs)).await?;
    }
    if ds.is_manifest_lsm() {
        Box::pin(costs.pending.maintain(t, ds)).await?;
    }
    Ok(())
}

// Size probe only. No writer consumes this envelope. The surrounding action
// already carries the fragment ID, visibility and deletion preconditions.
#[derive(Clone, Message)]
struct Addition {
    #[prost(uint64, tag = "1")]
    parent: u64,
    #[prost(bytes, tag = "2")]
    digest: Vec<u8>,
    #[prost(message, required, tag = "3")]
    file: pb::DataFile,
}

impl Addition {
    fn replay(&self, version: u64, before: &pb::DataFragment) -> Option<pb::DataFragment> {
        if version != self.parent
            || self.digest.as_slice() != blake3::hash(&before.encode_to_vec()).as_bytes()
            || before.files.iter().any(|f| {
                f.path == self.file.path || f.fields.iter().any(|id| self.file.fields.contains(id))
            })
        {
            return None;
        }
        let mut after = before.clone();
        after.files.push(self.file.clone());
        Some(after)
    }
}

// Audit retained publications after the timed workload. Every nested field we
// resize has a one-byte key (files, post-image, action, inline delta, L0 entry).
async fn audit_additions(t: &Trace, writer: &Dataset, first: u64) -> Result<()> {
    let frame = |n: usize| 1 + prost::length_delimiter_len(n) + n;
    let archive = Dataset::open(writer.uri()).await?;
    let store = archive.object_store(None).await?;
    assert_ne!(
        store.io_tracker().counter_id(),
        writer.object_store(None).await?.io_tracker().counter_id()
    );
    let mut previous = archive
        .checkout_version(first)
        .await?
        .resolve_fragments()
        .await?;
    assert!(
        !archive.manifest().uses_stable_row_ids(),
        "lineage updates require a different action"
    );
    let mut evidence = std::collections::HashMap::new();
    let mut step = 0usize;
    for v in first + 1..=writer.version_id() {
        let ds = archive.checkout_version(v).await?;
        assert_eq!(ds.version_id(), v);
        let lsm = ds.manifest().manifest_lsm.as_ref().unwrap();
        assert_eq!(lsm.parent_version, Some(v - 1));
        let current = ds.resolve_fragments().await?;
        assert_eq!((previous.len(), current.len()), (t.fragments, t.fragments));
        let changed = previous != current;
        if changed {
            step += 1;
            for (old, new) in previous.iter().zip(current.iter()) {
                let before = pb::DataFragment::from(old);
                let after = pb::DataFragment::from(new);
                // Never generalize protobuf byte equality to unordered metadata maps.
                assert!(before.metadata.is_empty() && after.metadata.is_empty());
                let file = after.files.last().unwrap().clone();
                assert_eq!(file.fields, [ds.schema().fields[step + 1].id]);
                let probe = Addition {
                    parent: v - 1,
                    digest: blake3::hash(&before.encode_to_vec()).as_bytes().to_vec(),
                    file,
                }
                .encode_to_vec();
                let action = Addition::decode(probe.as_slice())?;
                assert_eq!(action.replay(v - 1, &before).as_ref(), Some(&after));
                assert!(action.replay(v, &before).is_none());
                assert!(action.replay(v - 1, &after).is_none());
                let mut stale = before.clone();
                stale.files[0].path.push('x');
                assert!(action.replay(v - 1, &stale).is_none());
                let files: usize = before.files.iter().map(Message::encoded_len).sum();
                let framed: usize = before.files.iter().map(|f| frame(f.encoded_len())).sum();
                let hash = blake3::hash(&after.encode_to_vec());
                assert!(
                    evidence
                        .insert((v, old.id), (hash, files, framed, probe.len()))
                        .is_none()
                );
            }
        }
        let (mut actual, mut guarded, mut repeated, mut repeated_framed) =
            (0usize, 0usize, 0usize, 0usize);
        let mut entries = 0usize;
        let (mut inline, mut spills) = (0, 0);
        for entry in &lsm.frag_l0_tail {
            let Some(pb::l0_entry::Payload::InlineDelta(delta)) = &entry.payload else {
                spills += 1;
                continue;
            };
            inline += 1;
            assert_eq!(delta.frag_actions.len(), t.fragments);
            let mut compact = delta.encoded_len();
            for a in &delta.frag_actions {
                let Some(pb::lsm_frag_delta_action::Action::UpsertFragment(image)) = &a.action
                else {
                    panic!("expected full fragment addition");
                };
                let (hash, files, framed, payload) = evidence[&(entry.seq, a.frag_id)];
                assert_eq!(hash, blake3::hash(&image.encode_to_vec()));
                repeated += files;
                repeated_framed += framed;
                let size = a.encoded_len() - frame(image.encoded_len()) + frame(payload);
                compact = compact - frame(a.encoded_len()) + frame(size);
            }
            entries += entry.encoded_len();
            actual += frame(entry.encoded_len());
            guarded += frame(entry.encoded_len() - frame(delta.encoded_len()) + frame(compact));
        }
        t.log("addition_probe", json!({"version":v,"parent":v-1,"step":step,
            "validated":if changed {t.fragments} else {0},"inline":inline,"spills":spills,
            "inline_entry_pb_bytes":entries,"inline_queue_bytes":actual,"guarded_queue_bytes":guarded,
            "previous_file_pb_bytes":repeated,"previous_file_framed_bytes":repeated_framed,
            "diagnostic_io":io(&store.io_stats_incremental())}));
        previous = current;
    }
    assert_eq!(step, t.groups + 1);
    Ok(())
}

async fn exercise(t: &Trace, uri: &str, lsm: bool, trial: usize) -> Result<()> {
    if lsm {
        let start = Instant::now();
        let mut ds = Dataset::open(uri).await?;
        ds.upgrade_manifest_to_lsm(Some(config())).await?;
        let elapsed = start.elapsed();
        let stats = ds.object_store(None).await?.io_stats_incremental();
        t.log(
            "cutover",
            json!({"elapsed_ns":elapsed.as_nanos(),"io":io(&stats)}),
        );
    }
    if t.case == "small" {
        start_counting();
    }
    let start = Instant::now();
    let mut ds = Dataset::open(uri).await?;
    let elapsed = start.elapsed();
    let counts = allocations();
    assert_eq!(ds.is_manifest_lsm(), lsm);
    let first = ds.version_id();
    let store = ds.object_store(None).await?;
    t.log("open",json!({"elapsed_ns":elapsed.as_nanos(),"allocs_bytes":counts,"io":io(&store.io_stats_incremental())}));
    let mut expected = Expected {
        active: if t.case == "evolution" {
            2
        } else {
            ds.schema().fields.len()
        },
        edits: vec![0; t.fragments],
    };
    if t.case == "small" {
        let rows = t.rows * t.fragments;
        let append = batch(rows..rows + t.rows, 0..3, 0)?;
        let schema = append.schema();
        start_counting();
        let start = Instant::now();
        ds.append(RecordBatchIterator::new([Ok(append)], schema), None)
            .await?;
        let elapsed = start.elapsed();
        let counts = allocations();
        t.log("append",json!({"elapsed_ns":elapsed.as_nanos(),"allocs_bytes":counts,"io":io(&store.io_stats_incremental())}));
        expected.edits.push(0);
        drain(t, &mut ds).await?;
        checkpoint(t, uri, "final", &expected, None).await?;
        return Ok(());
    }
    if t.case == "wide" {
        checkpoint(t, uri, "final", &expected, None).await?;
        return Ok(());
    }
    let mut costs = Costs::default();
    let mut wave_number = 0;
    let mut reader = checkpoint(t, uri, "initial", &expected, None).await?;
    let mut rng = StdRng::seed_from_u64(9244 + trial as u64);
    let mut all = (0..t.fragments).collect::<Vec<_>>();
    if t.case == "cycle" {
        if t.shape == "scattered" {
            all.shuffle(&mut rng);
        }
        let mut cursor = 0;
        for step in 0..100 {
            let next = cursor + 1 + step % 10;
            let mut ids = all[cursor..next].to_vec();
            ids.sort_unstable();
            assert!(ids.iter().all(|&id| expected.edits[id] == 0));
            cursor = next;
            let edit = Edit {
                ids,
                cols: 2..3,
                value: step + 1,
            };
            run_wave(
                t,
                &mut ds,
                &mut expected,
                vec![edit],
                &mut costs,
                &mut wave_number,
            )
            .await?;
            if step == 49 {
                // Exercise a mixed snapshot containing both populated and missing files.
                Box::pin(scan(t, uri, "half", "full", None, &expected)).await?;
            }
        }
        assert_eq!(cursor, t.fragments);
        assert!(expected.edits.iter().all(|&edit| edit != 0));
    } else if t.case == "evolution" {
        for _ in 0..t.groups {
            let edit = Edit {
                ids: all.clone(),
                cols: expected.active..expected.active + t.width,
                value: 0,
            };
            run_wave(
                t,
                &mut ds,
                &mut expected,
                vec![edit],
                &mut costs,
                &mut wave_number,
            )
            .await?;
        }
    } else {
        for i in (0..t.updates).step_by(t.writers) {
            let edits = (i..(i + t.writers).min(t.updates))
                .map(|op| {
                    let ids = match t.shape.as_str() {
                        "contiguous" => {
                            let left = op * t.touch % (t.fragments - t.touch + 1);
                            (left..left + t.touch).collect()
                        }
                        "scattered" => {
                            let mut ids = all.clone();
                            ids.shuffle(&mut rng);
                            ids.truncate(t.touch);
                            ids.sort_unstable();
                            ids
                        }
                        "hot" => (0..t.touch).collect(),
                        _ => panic!("invalid LSM_SHAPE"),
                    };
                    Edit {
                        ids,
                        cols: 2..3,
                        value: op + 1,
                    }
                })
                .collect();
            run_wave(
                t,
                &mut ds,
                &mut expected,
                edits,
                &mut costs,
                &mut wave_number,
            )
            .await?;
        }
    }
    reader = checkpoint(t, uri, "pending", &expected, Some(reader)).await?;
    drain(t, &mut ds).await?;
    if t.case == "evolution" {
        costs.pending = Pending::default();
        reader = checkpoint(t, uri, "drained", &expected, Some(reader)).await?;
        let edit = Edit {
            ids: all,
            cols: expected.active..expected.active + t.width,
            value: 0,
        };
        run_wave(
            t,
            &mut ds,
            &mut expected,
            vec![edit],
            &mut costs,
            &mut wave_number,
        )
        .await?;
        reader = checkpoint(t, uri, "additional", &expected, Some(reader)).await?;
        drain(t, &mut ds).await?;
    }
    checkpoint(t, uri, "final", &expected, Some(reader)).await?;
    costs.report(t);
    if lsm && t.audit_additions {
        Box::pin(audit_additions(t, &ds, first)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paired_local_dataset_traces() -> Result<()> {
    let Some(out) = env::var_os("LSM_OUT") else {
        return Ok(());
    };
    AllocationRegistry::set_global_tracker(Counts).unwrap();
    let case = env::var("LSM_CASE").unwrap_or_else(|_| "small".into());
    let mode = env::var("LSM_MODE").unwrap_or_else(|_| "paired".into());
    let trials = number("LSM_TRIALS", 3);
    let fragments = match case.as_str() {
        "small" => 4,
        "wide" | "evolution" => 8,
        "cycle" => 550,
        "trickle" | "sustained" => 128,
        _ => panic!("invalid LSM_CASE"),
    };
    let mut t = Trace {
        output: File::create_new(out)?,
        cfg: Value::Null,
        shape: env::var("LSM_SHAPE").unwrap_or_else(|_| "scattered".into()),
        fragments: number("LSM_F", fragments),
        rows: number("LSM_ROWS", 4),
        groups: number("LSM_GROUPS", if case == "wide" { 100 } else { 16 }),
        width: number("LSM_GROUP_WIDTH", 1),
        updates: number("LSM_UPDATES", if case == "cycle" { 100 } else { 20 }),
        writers: number("LSM_WRITERS", 1),
        touch: number(
            "LSM_TOUCH",
            if matches!(case.as_str(), "trickle" | "cycle") {
                10
            } else {
                1
            },
        ),
        train_every: number("LSM_TRAIN_EVERY", 0),
        soft: number("LSM_SOFT", 0),
        hard: number("LSM_HARD", 8),
        audit_additions: number("LSM_AUDIT_ADDITIONS", 0) == 1,
        case,
    };
    assert!(trials > 0 && t.fragments > 0 && t.rows > 0 && t.groups > 0 && t.width > 0);
    assert!(t.updates > 0 && t.touch > 0 && t.touch <= t.fragments && t.writers > 0);
    assert!(t.case != "wide" || t.fragments >= 4 && 1000_usize.is_multiple_of(t.groups));
    assert!(t.hard > 0 && (t.soft == 0 || (2..t.hard).contains(&t.soft)));
    if t.case == "cycle" {
        assert_eq!(
            (t.fragments, t.updates, t.writers, t.touch),
            (550, 100, 1, 10)
        );
        assert!(matches!(t.shape.as_str(), "contiguous" | "scattered"));
    }
    if t.audit_additions {
        assert!(t.case == "evolution" && t.width == 1 && mode != "flat");
    }
    let fixture = tempfile::tempdir()?;
    Box::pin(seed(&t, fixture.path().to_str().unwrap())).await?;
    let mut rng = StdRng::seed_from_u64(91260);
    for trial in 0..trials {
        let mut variants = match mode.as_str() {
            "paired" => vec![false, true],
            "flat" => vec![false],
            "lsm" => vec![true],
            _ => panic!("invalid LSM_MODE"),
        };
        variants.shuffle(&mut rng);
        for (order, lsm) in variants.into_iter().enumerate() {
            let dir = tempfile::tempdir()?;
            let table = dir.path().join("table");
            copy_tree(fixture.path(), &table)?;
            t.cfg = json!({"case":t.case,"f":t.fragments,"rows_per_fragment":t.rows,"groups":t.groups,
                "group_width":t.width,"updates":t.updates,"touch":t.touch,"shape":t.shape,
                "writers":t.writers,"train_every":t.train_every,"soft":t.soft,"hard":t.hard,"trial":trial,"order":order,"lsm":lsm,
                "leaf_entries":config().leaf_entries,"pack_leaves":config().sst_leaves});
            t.log(
                "start",
                json!({"seed":9244+trial,"audit_additions":t.audit_additions}),
            );
            let result = Box::pin(exercise(&t, table.to_str().unwrap(), lsm, trial)).await;
            if let Err(ref error) = result {
                t.log("error",json!({"message":error.to_string(),"refused":matches!(error,Error::NotSupported{..})}));
            }
            result?;
            t.log("verified", Value::Bool(true));
        }
    }
    Ok(())
}
