// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Microbenchmarks and heap-allocation measurements for Transaction V2 staged metadata.
//!
//! Run with:
//! `cargo test -p lance-table --lib transaction::validation_benchmarks -- --ignored --nocapture --test-threads=1`

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;

use crate::feature_flags::FLAG_STABLE_ROW_IDS;
use crate::format::key_existence::{KeyExistenceFilter, KeyExistenceFilterBuilder, KeyValue};
use crate::format::{
    DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest,
    ManifestBuildConfig, RowDatasetVersionMeta, RowDatasetVersionSequence, RowIdMeta,
};
use crate::rowids::version::SpilledRowLineage;
use crate::rowids::{RowIdSequence, write_row_ids};
use crate::transaction::StagedChanges;
use crate::transaction::action::{
    Action, RefreshRowVersionMetadata, RowSelection, SelectedRows, WorkingManifest,
};
use crate::transaction::row_version::resolve_rewritten_created_at_versions;

struct StatsAllocator;

thread_local! {
    static TRACK_ALLOCS: Cell<bool> = const { Cell::new(false) };
}

static ALLOC_COUNT: AtomicUsize = AtomicUsize::new(0);
static ALLOC_BYTES: AtomicUsize = AtomicUsize::new(0);

#[inline]
fn record_alloc(bytes: usize) {
    if TRACK_ALLOCS.try_with(Cell::get).unwrap_or(false) {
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
const BENCH_REPS: usize = 20;

fn bench_case<I, R>(name: &str, mut setup: impl FnMut() -> I, mut op: impl FnMut(I) -> R) {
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
        TRACK_ALLOCS.with(|c| c.set(false));
        ALLOC_COUNT.store(0, Ordering::SeqCst);
        ALLOC_BYTES.store(0, Ordering::SeqCst);

        TRACK_ALLOCS.with(|c| c.set(true));
        let t0 = Instant::now();
        let out = op(input);
        let elapsed = t0.elapsed();
        TRACK_ALLOCS.with(|c| c.set(false));

        let count = ALLOC_COUNT.load(Ordering::SeqCst);
        let bytes = ALLOC_BYTES.load(Ordering::SeqCst);
        black_box(&out);
        drop(out);

        times_ns.push(elapsed.as_nanos() as u64);
        alloc_counts.push(count);
        alloc_bytes.push(bytes);
    }

    println!(
        "BENCH_JSON:{{\"suite\":\"lance-table\",\"case\":\"{name}\",\"n\":{BENCH_REPS},\"times_ns\":{times_ns:?},\"alloc_counts\":{alloc_counts:?},\"alloc_bytes\":{alloc_bytes:?}}}"
    );
}

fn sample_manifest(stable_row_ids: bool, num_frags: u64, rows_per_frag: u64) -> Arc<Manifest> {
    let arrow_schema = arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
        arrow_schema::Field::new("val", arrow_schema::DataType::Int32, false),
    ]);
    let mut schema = Schema::try_from(&arrow_schema).unwrap();
    schema.fields[0].id = 0;
    schema.fields[1].id = 1;

    let mut fragments = Vec::with_capacity(num_frags as usize);
    let mut next_row_id = 0u64;
    for frag_id in 0..num_frags {
        let mut frag = Fragment::new(frag_id).with_file(
            format!("data/base_{frag_id}.lance"),
            vec![0, 1],
            vec![0, 1],
            ConcreteFileVersion::V2_1,
            None,
        );
        frag.physical_rows = Some(rows_per_frag as usize);
        if stable_row_ids {
            frag.row_id_meta = Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(
                    next_row_id..next_row_id + rows_per_frag,
                ))
                .into(),
            ));
            let versions = vec![1u64; rows_per_frag as usize];
            let seq = RowDatasetVersionSequence::from_versions(&versions);
            frag.created_at_version_meta =
                Some(RowDatasetVersionMeta::from_sequence(&seq).unwrap());
            frag.last_updated_at_version_meta = frag.created_at_version_meta.clone();
            next_row_id += rows_per_frag;
        }
        fragments.push(frag);
    }

    let mut manifest = Manifest::new(
        schema,
        Arc::new(fragments),
        DataStorageFormat::new(ConcreteFileVersion::V2_1),
        HashMap::new(),
    );
    manifest.version = 3;
    manifest.max_fragment_id = num_frags.checked_sub(1).map(|id| id as u32);
    if stable_row_ids {
        manifest.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        manifest.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        manifest.next_row_id = next_row_id;
    }
    Arc::new(manifest)
}

fn new_fragment(idx: usize, rows: usize) -> Fragment {
    let mut frag = Fragment::new(0).with_file(
        format!("data/staged_{idx}.lance"),
        vec![0, 1],
        vec![0, 1],
        ConcreteFileVersion::V2_1,
        None,
    );
    frag.physical_rows = Some(rows);
    frag
}

fn inline_deletion_file(read_version: u64, id: u64) -> DeletionFile {
    let mut deleted = roaring::RoaringBitmap::new();
    deleted.insert(0);
    let mut inline_bytes = Vec::new();
    deleted.serialize_into(&mut inline_bytes).unwrap();
    DeletionFile {
        read_version,
        id,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: Some(inline_bytes.into()),
    }
}

fn sample_key_filter(num_keys: usize) -> KeyExistenceFilter {
    let mut builder = KeyExistenceFilterBuilder::new(vec![0]);
    for i in 0..num_keys {
        builder.insert(KeyValue::Int64(i as i64)).unwrap();
    }
    builder.build()
}

#[test]
#[ignore]
fn bench_action_lowering_and_accumulation() {
    let base_stable = sample_manifest(true, 10, 10);
    for &count in &[1usize, 10, 100, 1000] {
        bench_case(
            &format!("action_lowering_append_{count}"),
            || {
                let changes = StagedChanges::new(
                    base_stable.clone(),
                    vec![],
                    &ManifestBuildConfig::default(),
                )
                .unwrap();
                let frags: Vec<Fragment> = (0..count).map(|i| new_fragment(i, 10)).collect();
                (changes, frags)
            },
            |(mut changes, frags)| {
                let mut step = changes.step("append");
                let refs = step.add_fragments(frags).unwrap();
                step.commit().unwrap();
                (changes, refs)
            },
        );
    }

    // Row rewrite lowering (stable_row_ids = false to isolate lowering from lineage resolution)
    for &count in &[10usize, 100] {
        let base_unstable = sample_manifest(false, (count * 2) as u64, 10);
        bench_case(
            &format!("action_lowering_row_rewrite_{count}"),
            || {
                let changes = StagedChanges::new(
                    base_unstable.clone(),
                    vec![],
                    &ManifestBuildConfig::default(),
                )
                .unwrap();
                let half = count / 2;
                let removed: Vec<u64> = (0..half as u64).collect();
                let deletions: Vec<(u64, DeletionFile)> = (half as u64..count as u64)
                    .map(|id| (id, inline_deletion_file(3, id)))
                    .collect();
                let updated: Vec<Fragment> = (0..half).map(|i| new_fragment(i, 5)).collect();
                let inserted: Vec<Fragment> = (half..count).map(|i| new_fragment(i, 5)).collect();
                let kf = sample_key_filter(count);
                (changes, removed, deletions, updated, inserted, kf)
            },
            |(mut changes, removed, deletions, updated, inserted, kf)| {
                let mut step = changes.step("merge_insert");
                let fence_selections: Vec<RowSelection> = removed
                    .iter()
                    .copied()
                    .chain(deletions.iter().map(|(id, _)| *id))
                    .filter(|&id| step.fragment_ref(id).committed().is_some())
                    .map(|id| RowSelection {
                        fragment_id: id as u32,
                        rows: SelectedRows::Full,
                    })
                    .collect();
                step.assert_cells_unchanged([0, 1], fence_selections)
                    .unwrap();
                for id in removed {
                    step.remove_fragment(id);
                }
                for (id, df) in deletions {
                    step.set_deletion_file(id, df).unwrap();
                }
                let mut refs = step.add_fragments(updated).unwrap();
                refs.extend(step.add_fragments(inserted).unwrap());
                step.assert_unique_keys(kf).unwrap();
                step.commit().unwrap();
                (changes, refs)
            },
        );
    }

    // Column rewrite lowering
    for &count in &[10usize, 100] {
        let base_stable = sample_manifest(true, count as u64, 10);
        bench_case(
            &format!("action_lowering_col_rewrite_{count}"),
            || {
                let changes = StagedChanges::new(
                    base_stable.clone(),
                    vec![],
                    &ManifestBuildConfig::default(),
                )
                .unwrap();
                let added_files: Vec<(u64, DataFile)> = (0..count as u64)
                    .map(|frag_id| {
                        (
                            frag_id,
                            DataFile::new(
                                format!("data/col_{frag_id}.lance"),
                                vec![1],
                                vec![0],
                                ConcreteFileVersion::V2_1,
                                None,
                                None,
                            ),
                        )
                    })
                    .collect();
                let inserted: Vec<Fragment> = (0..count / 2).map(|i| new_fragment(i, 5)).collect();
                let kf = sample_key_filter(count);
                (changes, added_files, inserted, kf)
            },
            |(mut changes, added_files, inserted, kf)| {
                let mut step = changes.step("merge_insert");
                let mut refresh = Vec::with_capacity(added_files.len());
                let mut fence = Vec::with_capacity(added_files.len());
                for (frag_id, file) in added_files {
                    step.tombstone_field_data(frag_id, vec![1]);
                    step.add_data_file(frag_id, file).unwrap();
                    if step.fragment_ref(frag_id).committed().is_some() {
                        let sel = RowSelection {
                            fragment_id: frag_id as u32,
                            rows: SelectedRows::Full,
                        };
                        refresh.push(sel.clone());
                        fence.push(sel);
                    }
                }
                step.push_action(Action::RefreshRowVersionMetadata(
                    RefreshRowVersionMetadata::try_new(refresh).unwrap(),
                ))
                .unwrap();
                step.assert_cells_unchanged([0], fence).unwrap();
                let refs = step.add_fragments(inserted).unwrap();
                step.assert_unique_keys(kf).unwrap();
                step.commit().unwrap();
                (changes, refs)
            },
        );
    }
}

#[test]
#[ignore]
fn bench_local_fragment_lookup() {
    let base = sample_manifest(true, 100, 10);
    for &local_count in &[10usize, 100, 1000] {
        let mut changes =
            StagedChanges::new(base.clone(), vec![], &ManifestBuildConfig::default()).unwrap();
        let frags: Vec<Fragment> = (0..local_count).map(|i| new_fragment(i, 10)).collect();
        let mut step = changes.step("seed");
        step.add_fragments(frags).unwrap();
        step.commit().unwrap();
        let query_ids: Vec<u64> = (100..100 + local_count as u64).collect();

        bench_case(
            &format!("local_fragment_lookup_step_{local_count}"),
            || (changes.clone(), query_ids.clone()),
            |(mut changes, ids)| {
                let step = changes.step("lookup");
                let mut out = Vec::with_capacity(ids.len());
                for id in ids {
                    out.push(step.fragment_ref(id));
                }
                out
            },
        );

        bench_case(
            &format!("local_fragment_ids_only_{local_count}"),
            || (),
            |_| changes.local_fragment_ids(),
        );
    }
}

#[test]
#[ignore]
fn bench_working_manifest_clone() {
    for &num_frags in &[10u64, 500, 2000] {
        let base = sample_manifest(true, num_frags, 10);
        let working =
            WorkingManifest::at_read_version(base, vec![], &ManifestBuildConfig::default())
                .unwrap();
        bench_case(
            &format!("working_manifest_clone_{num_frags}"),
            || (),
            |_| working.clone(),
        );
    }

    // Also measure WorkingManifest::clone() after patching 100 fragments (BTreeMap<u64, Option<Arc<Fragment>>>)
    let base_2000 = sample_manifest(true, 2000, 10);
    let mut changes =
        StagedChanges::new(base_2000, vec![], &ManifestBuildConfig::default()).unwrap();
    let mut step = changes.step("patch_100");
    for id in 0..100u64 {
        step.set_deletion_file(id, inline_deletion_file(3, id))
            .unwrap();
    }
    step.commit().unwrap();
    let working_patched = changes.working_manifest().clone();
    bench_case(
        "working_manifest_clone_2000_patched_100",
        || (),
        |_| working_patched.clone(),
    );
}

#[test]
#[ignore]
fn bench_resolve_created_at_versions() {
    // 20 committed fragments * 25 rows = 500 committed rows (ids 0..500)
    // + 10 local fragments * 50 rows = 500 local rows (ids 500..1000)
    let base = sample_manifest(true, 20, 25);
    let mut changes = StagedChanges::new(base, vec![], &ManifestBuildConfig::default()).unwrap();
    let local_frags: Vec<Fragment> = (0..10).map(|i| new_fragment(i, 50)).collect();
    let mut step = changes.step("seed_local");
    step.add_fragments(local_frags).unwrap();
    step.commit().unwrap();
    let live_fragments = changes.working_manifest().live_fragments().unwrap();
    let empty_spilled = SpilledRowLineage::default();

    for &rewritten_rows in &[10usize, 100, 500] {
        let half = rewritten_rows / 2;
        let mut rids = Vec::with_capacity(rewritten_rows);
        for idx in 0..half {
            rids.push((idx as u64 * 2) % 500);
        }
        for idx in 0..(rewritten_rows - half) {
            rids.push(500 + (idx as u64 * 2) % 500);
        }
        let mut template = new_fragment(9999, rewritten_rows);
        template.row_id_meta = Some(RowIdMeta::Inline(
            write_row_ids(&RowIdSequence::try_from_iter(rids).unwrap()).into(),
        ));

        bench_case(
            &format!("resolve_created_at_direct_{rewritten_rows}"),
            || vec![template.clone()],
            |mut frags| {
                resolve_rewritten_created_at_versions(
                    &live_fragments,
                    &mut frags,
                    4,
                    &empty_spilled,
                )
                .unwrap();
                frags
            },
        );

        bench_case(
            &format!("resolve_created_at_via_staged_{rewritten_rows}"),
            || vec![template.clone()],
            |mut frags| {
                changes.resolve_created_at_versions(&mut frags).unwrap();
                frags
            },
        );
    }
}
