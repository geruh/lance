// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end staged transaction benchmarks separating physical I/O write time from
//! staging metadata lowering and manifest/commit publication.
//!
//! Run with:
//! `cargo test -p lance --lib dataset::staged::tests::validation_benchmarks -- --ignored --nocapture --test-threads=1`

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_core::utils::tempfile::TempStrDir;
use lance_table::format::key_existence::KeyExistenceFilterBuilder;
use lance_table_runtime::commit::load_rewrite_row_lineage;

use super::*;
use crate::dataset::UpdateBuilder;
use crate::dataset::write::merge_insert::exec::MergeInsertWriteResult;
use crate::dataset::write::merge_insert::{MergeInsertBuilder, WhenMatched, WhenNotMatched};

const WARMUP_REPS: usize = 2;
const BENCH_REPS: usize = 12;

#[derive(Default)]
struct PhaseTimings {
    begin_tx_ns: u64,
    physical_io_ns: u64,
    staging_meta_ns: u64,
    commit_meta_ns: u64,
    total_ns: u64,
}

fn copy_dir_all(src: &Path, dst: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &dst.join(entry.file_name()))?;
        } else {
            std::fs::copy(entry.path(), dst.join(entry.file_name()))?;
        }
    }
    Ok(())
}

fn bench_kv_batch(start: i32, len: i32) -> RecordBatch {
    let id_field = ArrowField::new("id", DataType::Int32, false).with_metadata(
        std::collections::HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY.to_string(),
            "true".to_string(),
        )]),
    );
    let schema = Arc::new(ArrowSchema::new(vec![
        id_field,
        ArrowField::new("val", DataType::Int32, false),
    ]));
    let ids = Arc::new(Int32Array::from_iter_values(start..start + len)) as ArrayRef;
    let vals = Arc::new(Int32Array::from_iter_values(
        (start..start + len).map(|x| x * 10),
    )) as ArrayRef;
    RecordBatch::try_new(schema, vec![ids, vals]).unwrap()
}

async fn run_append_step_phased(
    tx: &mut StagedTransaction,
    batches: Vec<RecordBatch>,
    timings: &mut PhaseTimings,
) {
    let params = append_params();
    tx.validate_append_params(&params).unwrap();
    let target = tx.append_dataset().unwrap();

    let t_io = Instant::now();
    let written = InsertBuilder::new(target)
        .with_params(&params)
        .write_uncommitted_fragments(batches)
        .await
        .unwrap();
    timings.physical_io_ns += t_io.elapsed().as_nanos() as u64;

    let t_stage = Instant::now();
    tx.stage_append(written).await.unwrap();
    timings.staging_meta_ns += t_stage.elapsed().as_nanos() as u64;
}

async fn run_delete_step_phased(
    tx: &mut StagedTransaction,
    predicate: &str,
    timings: &mut PhaseTimings,
) {
    let target = tx.staged_dataset().unwrap();
    let mut filter_scanner = target.scan();
    filter_scanner.with_row_id();
    filter_scanner.filter(predicate).unwrap();
    let predicate_field_ids: Vec<i32> = filter_scanner
        .get_expr_filter()
        .unwrap()
        .into_iter()
        .flat_map(|expr| {
            expr.column_refs()
                .into_iter()
                .filter_map(|col| {
                    target
                        .schema()
                        .field_case_insensitive(&col.name)
                        .map(|field| field.id)
                })
                .collect::<Vec<_>>()
        })
        .collect();
    let deletion_options = tx.deletion_write_options();

    let t_io = Instant::now();
    let (deletions, num_deleted_rows) = DeleteBuilder::new(target, predicate)
        .with_deletion_options(deletion_options)
        .execute_uncommitted_artifacts()
        .await
        .unwrap();
    timings.physical_io_ns += t_io.elapsed().as_nanos() as u64;

    if deletions.is_empty() {
        return;
    }

    let t_stage = Instant::now();
    let artifacts = CommitArtifacts::new().with_deletion_files(deletions.external_relative_paths());
    let staged = (|| {
        let mut step = tx.state.changes.step("delete");
        let fence_selections = StagedTransaction::committed_deletion_selections(&step, &deletions)?;
        step.assert_cells_unchanged(predicate_field_ids, fence_selections)?;
        StagedTransaction::stage_deletions(&mut step, deletions)?;
        step.commit()?;
        Ok(num_deleted_rows)
    })();
    tx.finalize_step(artifacts, staged).await.unwrap();
    timings.staging_meta_ns += t_stage.elapsed().as_nanos() as u64;
}

async fn run_update_step_phased(
    tx: &mut StagedTransaction,
    filter: &str,
    col: &str,
    expr: &str,
    timings: &mut PhaseTimings,
) {
    let target = tx.staged_dataset().unwrap();
    let deletion_options = tx.deletion_write_options();
    let builder = UpdateBuilder::new(target.clone())
        .update_where(filter)
        .unwrap()
        .set(col, expr)
        .unwrap();

    let t_io = Instant::now();
    let uncommitted = builder
        .build()
        .unwrap()
        .with_deletion_options(deletion_options)
        .execute_uncommitted()
        .await
        .unwrap();
    timings.physical_io_ns += t_io.elapsed().as_nanos() as u64;

    if uncommitted.is_noop() {
        return;
    }

    let t_stage = Instant::now();
    let read_field_ids: Vec<i32> = target.schema().fields.iter().map(|f| f.id).collect();
    let artifacts = CommitArtifacts::new()
        .with_data_fragments(uncommitted.new_fragments.clone())
        .with_deletion_files(uncommitted.deletions.external_relative_paths());
    let rows_updated = uncommitted.rows_updated;
    let staged = (|| {
        let mut step = tx.state.changes.step("update");
        let fence_selections =
            StagedTransaction::committed_deletion_selections(&step, &uncommitted.deletions)?;
        step.assert_cells_unchanged(read_field_ids, fence_selections)?;
        StagedTransaction::stage_deletions(&mut step, uncommitted.deletions)?;
        step.add_fragments(uncommitted.new_fragments)?;
        step.commit()?;
        Ok(rows_updated)
    })();
    tx.finalize_step(artifacts, staged).await.unwrap();
    timings.staging_meta_ns += t_stage.elapsed().as_nanos() as u64;
}

async fn run_merge_insert_step_phased(
    tx: &mut StagedTransaction,
    batches: Vec<RecordBatch>,
    timings: &mut PhaseTimings,
) {
    let target = tx.staged_dataset().unwrap();
    let deletion_options = tx.deletion_write_options();
    let mut builder = MergeInsertBuilder::try_new(target.clone(), vec!["id".to_string()]).unwrap();
    builder
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll);
    let params = builder.params().clone();
    let job = builder
        .try_build()
        .unwrap()
        .with_deletion_write_options(deletion_options)
        .with_separate_update_and_insert_fragments(true);

    let t_io = Instant::now();
    let output = job
        .execute_uncommitted_output_batches(batches)
        .await
        .unwrap();
    timings.physical_io_ns += t_io.elapsed().as_nanos() as u64;

    let t_stage = Instant::now();
    let step_artifacts = output.commit_artifacts();
    let schema = target.schema();
    let key_filter = params.primary_key_field_ids(schema).map(|pk_ids| {
        output
            .inserted_rows_filter
            .unwrap_or_else(|| KeyExistenceFilterBuilder::new(pk_ids).build())
    });
    let read_fields_for_fence: Vec<i32> = params
        .on
        .iter()
        .filter_map(|name| schema.field(name).map(|field| field.id))
        .collect();

    let applied: Result<()> = match output.write_result {
        MergeInsertWriteResult::RewriteRows {
            deletions,
            mut updated_fragments,
            inserted_fragments,
            ..
        } => {
            if tx.state.changes.working_manifest().uses_stable_row_ids()
                && !updated_fragments.is_empty()
            {
                let local_ids: HashSet<u64> =
                    tx.state.changes.local_fragment_ids().into_iter().collect();
                let updated_ids: HashSet<u64> = deletions
                    .updated
                    .iter()
                    .map(|entry| entry.fragment_id)
                    .filter(|id| !local_ids.contains(id))
                    .collect();
                let removed_ids: HashSet<u64> = deletions
                    .removed_fragment_ids
                    .iter()
                    .copied()
                    .filter(|id| !local_ids.contains(id))
                    .collect();
                let loaded = load_rewrite_row_lineage(
                    tx.base.table_view(),
                    &updated_fragments,
                    &updated_ids,
                    &removed_ids,
                )
                .await
                .unwrap();
                if !loaded.is_empty() {
                    tx.state
                        .changes
                        .extend_spilled_row_lineage(&Arc::new(loaded))
                        .unwrap();
                }
                tx.state
                    .changes
                    .resolve_created_at_versions(&mut updated_fragments)
                    .unwrap();
            }

            let fenced_fields = if updated_fragments.is_empty() {
                read_fields_for_fence
            } else {
                schema.fields.iter().map(|field| field.id).collect()
            };

            let mut step = tx.state.changes.step("merge_insert");
            let fence_selections =
                StagedTransaction::committed_deletion_selections(&step, &deletions).unwrap();
            step.assert_cells_unchanged(fenced_fields, fence_selections)
                .unwrap();
            StagedTransaction::stage_deletions(&mut step, deletions).unwrap();
            step.add_fragments(updated_fragments).unwrap();
            step.add_fragments(inserted_fragments).unwrap();
            if let Some(kf) = key_filter {
                step.assert_unique_keys(kf).unwrap();
            }
            step.commit().unwrap();
            Ok(())
        }
        MergeInsertWriteResult::RewriteColumns { .. } => {
            unreachable!("benchmark uses UpdateAll row-rewrite mode")
        }
    };
    tx.finalize_step(step_artifacts, applied).await.unwrap();
    timings.staging_meta_ns += t_stage.elapsed().as_nanos() as u64;
}

async fn bench_e2e<F, Fut>(case: &str, seed_dir: &TempStrDir, mut run: F)
where
    F: FnMut(Dataset) -> Fut,
    Fut: std::future::Future<Output = PhaseTimings>,
{
    for _ in 0..WARMUP_REPS {
        let rep_dir = TempStrDir::default();
        copy_dir_all(Path::new(seed_dir.as_str()), Path::new(rep_dir.as_str())).unwrap();
        let ds = Dataset::open(rep_dir.as_str()).await.unwrap();
        let _ = run(ds).await;
    }

    let mut begin_tx_ns = Vec::with_capacity(BENCH_REPS);
    let mut physical_io_ns = Vec::with_capacity(BENCH_REPS);
    let mut staging_meta_ns = Vec::with_capacity(BENCH_REPS);
    let mut commit_meta_ns = Vec::with_capacity(BENCH_REPS);
    let mut total_ns = Vec::with_capacity(BENCH_REPS);

    for _ in 0..BENCH_REPS {
        let rep_dir = TempStrDir::default();
        copy_dir_all(Path::new(seed_dir.as_str()), Path::new(rep_dir.as_str())).unwrap();
        let ds = Dataset::open(rep_dir.as_str()).await.unwrap();
        let t = run(ds).await;
        begin_tx_ns.push(t.begin_tx_ns);
        physical_io_ns.push(t.physical_io_ns);
        staging_meta_ns.push(t.staging_meta_ns);
        commit_meta_ns.push(t.commit_meta_ns);
        total_ns.push(t.total_ns);
    }

    println!(
        "BENCH_JSON:{{\"suite\":\"lance-e2e\",\"case\":\"{case}\",\"n\":{BENCH_REPS},\"begin_tx_ns\":{begin_tx_ns:?},\"physical_io_ns\":{physical_io_ns:?},\"staging_meta_ns\":{staging_meta_ns:?},\"commit_meta_ns\":{commit_meta_ns:?},\"total_ns\":{total_ns:?}}}"
    );
}

async fn seed_dataset(num_rows: i32, max_rows_per_file: usize) -> TempStrDir {
    let dir = TempStrDir::default();
    InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            mode: WriteMode::Overwrite,
            enable_stable_row_ids: true,
            max_rows_per_file,
            ..Default::default()
        })
        .execute(vec![bench_kv_batch(0, num_rows)])
        .await
        .unwrap();
    dir
}

#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn bench_e2e_small_table_staged_transactions() {
    let small_seed = seed_dataset(20, 10).await;

    // 1. Single-step staged append + commit (base: 2 fragments, 20 rows)
    bench_e2e("e2e_single_append_commit", &small_seed, |ds| async move {
        let mut t = PhaseTimings::default();
        let t_all = Instant::now();
        let t0 = Instant::now();
        let mut tx = ds.begin_experimental_transaction().await.unwrap();
        t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

        run_append_step_phased(&mut tx, vec![bench_kv_batch(100, 10)], &mut t).await;

        let tc = Instant::now();
        let committed = tx.commit().await.unwrap();
        t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
        t.total_ns = t_all.elapsed().as_nanos() as u64;
        assert_eq!(committed.manifest.version, 2);
        t
    })
    .await;

    // 2. Multi-step: 5 chained appends + commit
    bench_e2e(
        "e2e_5_chained_appends_commit",
        &small_seed,
        |ds| async move {
            let mut t = PhaseTimings::default();
            let t_all = Instant::now();
            let t0 = Instant::now();
            let mut tx = ds.begin_experimental_transaction().await.unwrap();
            t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

            for step in 0..5 {
                run_append_step_phased(&mut tx, vec![bench_kv_batch(100 + step * 10, 10)], &mut t)
                    .await;
            }

            let tc = Instant::now();
            let committed = tx.commit().await.unwrap();
            t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
            t.total_ns = t_all.elapsed().as_nanos() as u64;
            assert_eq!(committed.manifest.version, 2);
            t
        },
    )
    .await;

    // 3. Multi-step: append + merge_insert + commit
    bench_e2e(
        "e2e_append_merge_insert_commit",
        &small_seed,
        |ds| async move {
            let mut t = PhaseTimings::default();
            let t_all = Instant::now();
            let t0 = Instant::now();
            let mut tx = ds.begin_experimental_transaction().await.unwrap();
            t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

            run_append_step_phased(&mut tx, vec![bench_kv_batch(20, 10)], &mut t).await;
            // Update 2 committed rows (0, 1), 2 local rows (20, 21), insert 2 new rows (100, 101)
            let mi_batch = RecordBatch::try_new(
                bench_kv_batch(0, 1).schema(),
                vec![
                    Arc::new(Int32Array::from_iter_values([0, 1, 20, 21, 100, 101])),
                    Arc::new(Int32Array::from_iter_values([1, 2, 3, 4, 5, 6])),
                ],
            )
            .unwrap();
            run_merge_insert_step_phased(&mut tx, vec![mi_batch], &mut t).await;

            let tc = Instant::now();
            let committed = tx.commit().await.unwrap();
            t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
            t.total_ns = t_all.elapsed().as_nanos() as u64;
            assert_eq!(committed.manifest.version, 2);
            t
        },
    )
    .await;

    // 4. Staged delete + update + commit
    bench_e2e("e2e_delete_update_commit", &small_seed, |ds| async move {
        let mut t = PhaseTimings::default();
        let t_all = Instant::now();
        let t0 = Instant::now();
        let mut tx = ds.begin_experimental_transaction().await.unwrap();
        t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

        run_delete_step_phased(&mut tx, "id < 5", &mut t).await;
        run_update_step_phased(&mut tx, "id >= 15", "val", "val + 1", &mut t).await;

        let tc = Instant::now();
        let committed = tx.commit().await.unwrap();
        t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
        t.total_ns = t_all.elapsed().as_nanos() as u64;
        assert_eq!(committed.manifest.version, 2);
        t
    })
    .await;
}

#[tokio::test(flavor = "current_thread")]
#[ignore]
async fn bench_e2e_large_fragment_count_150() {
    let large_seed = seed_dataset(300, 2).await;

    // 150 committed fragments (300 rows, 2 rows/fragment)
    // 1. 1 staged append + commit
    bench_e2e("e2e_150frags_append_commit", &large_seed, |ds| async move {
        let mut t = PhaseTimings::default();
        let t_all = Instant::now();
        let t0 = Instant::now();
        let mut tx = ds.begin_experimental_transaction().await.unwrap();
        t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

        run_append_step_phased(&mut tx, vec![bench_kv_batch(1000, 10)], &mut t).await;

        let tc = Instant::now();
        let committed = tx.commit().await.unwrap();
        t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
        t.total_ns = t_all.elapsed().as_nanos() as u64;
        assert_eq!(committed.manifest.version, 2);
        t
    })
    .await;

    // 2. 1 staged merge_insert + commit (update rows across several fragments + insert)
    bench_e2e(
        "e2e_150frags_merge_insert_commit",
        &large_seed,
        |ds| async move {
            let mut t = PhaseTimings::default();
            let t_all = Instant::now();
            let t0 = Instant::now();
            let mut tx = ds.begin_experimental_transaction().await.unwrap();
            t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

            let mi_batch = RecordBatch::try_new(
                bench_kv_batch(0, 1).schema(),
                vec![
                    Arc::new(Int32Array::from_iter_values([
                        0, 50, 100, 150, 250, 1000, 1001,
                    ])),
                    Arc::new(Int32Array::from_iter_values([1, 2, 3, 4, 5, 6, 7])),
                ],
            )
            .unwrap();
            run_merge_insert_step_phased(&mut tx, vec![mi_batch], &mut t).await;

            let tc = Instant::now();
            let committed = tx.commit().await.unwrap();
            t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
            t.total_ns = t_all.elapsed().as_nanos() as u64;
            assert_eq!(committed.manifest.version, 2);
            t
        },
    )
    .await;

    // 3. 1 staged delete + commit
    bench_e2e("e2e_150frags_delete_commit", &large_seed, |ds| async move {
        let mut t = PhaseTimings::default();
        let t_all = Instant::now();
        let t0 = Instant::now();
        let mut tx = ds.begin_experimental_transaction().await.unwrap();
        t.begin_tx_ns = t0.elapsed().as_nanos() as u64;

        run_delete_step_phased(&mut tx, "id IN (0, 50, 100, 150, 250)", &mut t).await;

        let tc = Instant::now();
        let committed = tx.commit().await.unwrap();
        t.commit_meta_ns = tc.elapsed().as_nanos() as u64;
        t.total_ns = t_all.elapsed().as_nanos() as u64;
        assert_eq!(committed.manifest.version, 2);
        t
    })
    .await;
}
