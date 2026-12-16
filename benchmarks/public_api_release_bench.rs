// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Release-mode public-API benchmark comparing V1 and Transaction V2 staged paths.

use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance::Dataset;
use lance::dataset::mem_wal::DatasetMemWalExt;
use lance::dataset::{
    DeleteBuilder, InsertBuilder, MergeInsertBuilder, MergeInsertWriteMode, UpdateBuilder,
    WhenMatched, WhenNotMatched, WriteMode, WriteParams,
};
use lance_core::Result;
use lance_core::datatypes::LANCE_UNENFORCED_PRIMARY_KEY;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::mem_wal::CompactedSsTable;
use uuid::Uuid;

const WARMUP: usize = 3;
const REPS: usize = 15;

fn full_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false).with_metadata(HashMap::from([(
            LANCE_UNENFORCED_PRIMARY_KEY.to_string(),
            "true".to_string(),
        )])),
        ArrowField::new("grp", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
        ArrowField::new("extra", DataType::Int32, true),
    ]))
}

fn partial_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("val", DataType::Utf8, true),
    ]))
}

fn make_full_batch(ids: &[i32], tag: &str) -> RecordBatch {
    let id_arr = Int32Array::from_iter_values(ids.iter().copied());
    let grp_arr = Int32Array::from_iter_values(ids.iter().map(|i| i % 8));
    let val_arr = StringArray::from_iter_values(ids.iter().map(|i| format!("{tag}_{i}")));
    let extra_arr = Int32Array::from_iter_values(ids.iter().map(|i| i * 10));
    RecordBatch::try_new(
        full_schema(),
        vec![
            Arc::new(id_arr),
            Arc::new(grp_arr),
            Arc::new(val_arr),
            Arc::new(extra_arr),
        ],
    )
    .unwrap()
}

fn make_partial_batch(ids: &[i32], tag: &str) -> RecordBatch {
    let id_arr = Int32Array::from_iter_values(ids.iter().copied());
    let val_arr = StringArray::from_iter_values(ids.iter().map(|i| format!("{tag}_{i}")));
    RecordBatch::try_new(partial_schema(), vec![Arc::new(id_arr), Arc::new(val_arr)]).unwrap()
}

fn copy_dir_all(src: &Path, dst: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let ty = entry.file_type()?;
        let dst_path = dst.join(entry.file_name());
        if ty.is_dir() {
            copy_dir_all(&entry.path(), &dst_path)?;
        } else {
            fs::copy(entry.path(), &dst_path)?;
        }
    }
    Ok(())
}

async fn seed_table(num_rows: i32, max_rows_per_file: usize, mem_wal: bool) -> TempStrDir {
    let dir = TempStrDir::default();
    let ids: Vec<i32> = (0..num_rows).collect();
    let ds = InsertBuilder::new(dir.as_str())
        .with_params(&WriteParams {
            enable_stable_row_ids: true,
            max_rows_per_file,
            ..Default::default()
        })
        .execute(vec![make_full_batch(&ids, "init")])
        .await
        .unwrap();
    if mem_wal {
        let mut ds = ds;
        ds.initialize_mem_wal().unsharded().execute().await.unwrap();
    }
    dir
}

struct Stats {
    n: usize,
    median_ms: f64,
    mean_ms: f64,
    min_ms: f64,
    max_ms: f64,
    p95_ms: f64,
    iqr_ms: f64,
}

fn compute_stats(samples_ms: &[f64]) -> Stats {
    let mut sorted = samples_ms.to_vec();
    sorted.sort_by(|a, b| a.total_cmp(b));
    let n = sorted.len();
    let mean_ms = sorted.iter().sum::<f64>() / n as f64;
    let percentile = |p: f64| -> f64 {
        let idx = ((n - 1) as f64 * p).round() as usize;
        sorted[idx.min(n - 1)]
    };
    let median_ms = if n % 2 == 1 {
        sorted[n / 2]
    } else {
        0.5 * (sorted[n / 2 - 1] + sorted[n / 2])
    };
    let q1 = percentile(0.25);
    let q3 = percentile(0.75);
    Stats {
        n,
        median_ms,
        mean_ms,
        min_ms: sorted[0],
        max_ms: sorted[n - 1],
        p95_ms: percentile(0.95),
        iqr_ms: q3 - q1,
    }
}

async fn run_case<F, Fut>(name: &str, template: &TempStrDir, mut op: F) -> Stats
where
    F: FnMut(Dataset) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let mut samples = Vec::with_capacity(REPS);
    for i in 0..(WARMUP + REPS) {
        let rep_dir = TempStrDir::default();
        copy_dir_all(Path::new(template.as_str()), Path::new(rep_dir.as_str())).unwrap();
        let ds = Dataset::open(rep_dir.as_str()).await.unwrap();
        let start = Instant::now();
        op(ds).await.unwrap();
        let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
        if i >= WARMUP {
            samples.push(elapsed_ms);
        }
    }
    let stats = compute_stats(&samples);
    println!(
        "{name:36} | n={:2} | med={:7.3} ms | mean={:7.3} ms | min={:7.3} | max={:7.3} | p95={:7.3} | iqr={:7.3}",
        stats.n, stats.median_ms, stats.mean_ms, stats.min_ms, stats.max_ms, stats.p95_ms, stats.iqr_ms
    );
    stats
}

fn append_write_params() -> WriteParams {
    WriteParams {
        mode: WriteMode::Append,
        enable_stable_row_ids: true,
        ..Default::default()
    }
}

#[tokio::main]
async fn main() {
    let t_2frag = seed_table(1000, 500, false).await;
    let t_150frag = seed_table(1500, 10, false).await;
    let t_2frag_memwal = seed_table(1000, 500, true).await;

    let ds2 = Dataset::open(t_2frag.as_str()).await.unwrap();
    let ds150 = Dataset::open(t_150frag.as_str()).await.unwrap();
    let ds_mw = Dataset::open(t_2frag_memwal.as_str()).await.unwrap();
    assert_eq!(ds2.get_fragments().len(), 2);
    assert_eq!(ds150.get_fragments().len(), 150);
    let mw_dir_id = ds_mw.mem_wal_index_details().await.unwrap().unwrap().dir_id;

    let append_ids_1: Vec<i32> = (10_000..10_050).collect();
    let append_batch_1 = make_full_batch(&append_ids_1, "app");
    let append_batches_5: Vec<RecordBatch> = (0..5)
        .map(|k| {
            let ids: Vec<i32> = ((20_000 + k * 20)..(20_000 + (k + 1) * 20)).collect();
            make_full_batch(&ids, "chain")
        })
        .collect();

    let merge_rows_ids: Vec<i32> = (0..50).chain(30_000..30_020).collect();
    let merge_rows_batch = make_full_batch(&merge_rows_ids, "mr");
    let merge_cols_ids: Vec<i32> = (0..50).collect();
    let merge_cols_batch = make_partial_batch(&merge_cols_ids, "mc");

    let tombstone_ids: Vec<i32> = (10..30).collect();
    let tombstone_batch = make_full_batch(&tombstone_ids, "del");
    let rte_upsert_ids: Vec<i32> = (100..150).chain(40_000..40_025).collect();
    let rte_upsert_batch = make_full_batch(&rte_upsert_ids, "rte");
    let shard_id = Uuid::from_u128(0xA1A2);

    println!("=== 349296f433 Release Public-API Benchmarks (warmup={WARMUP}, reps={REPS}) ===");

    for (label, template) in [("2frag", &t_2frag), ("150frag", &t_150frag)] {
        let ab = append_batch_1.clone();
        run_case(&format!("v1_single_append_{label}"), template, move |ds| {
            let b = ab.clone();
            async move {
                InsertBuilder::new(Arc::new(ds))
                    .with_params(&append_write_params())
                    .execute(vec![b])
                    .await?;
                Ok(())
            }
        })
        .await;

        let ab = append_batch_1.clone();
        run_case(&format!("v2_single_append_{label}"), template, move |ds| {
            let b = ab.clone();
            async move {
                let mut tx = ds.begin_experimental_transaction().await?;
                tx.append(vec![b]).await?;
                tx.commit().await?;
                Ok(())
            }
        })
        .await;

        let bs = append_batches_5.clone();
        run_case(&format!("v1_five_appends_{label}"), template, move |ds| {
            let bs = bs.clone();
            async move {
                let mut cur = ds;
                for b in bs {
                    cur = InsertBuilder::new(Arc::new(cur))
                        .with_params(&append_write_params())
                        .execute(vec![b])
                        .await?;
                }
                Ok(())
            }
        })
        .await;

        let bs = append_batches_5.clone();
        run_case(&format!("v2_five_appends_{label}"), template, move |ds| {
            let bs = bs.clone();
            async move {
                let mut tx = ds.begin_experimental_transaction().await?;
                for b in bs {
                    tx.append(vec![b]).await?;
                }
                tx.commit().await?;
                Ok(())
            }
        })
        .await;

        run_case(&format!("v1_delete_{label}"), template, |ds| async move {
            DeleteBuilder::new(Arc::new(ds), "id % 20 = 0").execute().await?;
            Ok(())
        })
        .await;

        run_case(&format!("v2_delete_{label}"), template, |ds| async move {
            let mut tx = ds.begin_experimental_transaction().await?;
            tx.delete("id % 20 = 0").await?;
            tx.commit().await?;
            Ok(())
        })
        .await;

        run_case(&format!("v1_update_{label}"), template, |ds| async move {
            UpdateBuilder::new(Arc::new(ds))
                .update_where("id % 20 = 1")?
                .set("extra", "extra + 1")?
                .build()?
                .execute()
                .await?;
            Ok(())
        })
        .await;

        run_case(&format!("v2_update_{label}"), template, |ds| async move {
            let mut tx = ds.begin_experimental_transaction().await?;
            tx.update()?
                .update_where("id % 20 = 1")?
                .set("extra", "extra + 1")?
                .execute()
                .await?;
            tx.commit().await?;
            Ok(())
        })
        .await;

        let mrb = merge_rows_batch.clone();
        run_case(&format!("v1_merge_rewrite_rows_{label}"), template, move |ds| {
            let b = mrb.clone();
            async move {
                MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()])?
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::InsertAll)
                    .try_build()?
                    .execute_batches(vec![b])
                    .await?;
                Ok(())
            }
        })
        .await;

        let mrb = merge_rows_batch.clone();
        run_case(&format!("v2_merge_rewrite_rows_{label}"), template, move |ds| {
            let b = mrb.clone();
            async move {
                let mut tx = ds.begin_experimental_transaction().await?;
                tx.merge_insert(["id"])?
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::InsertAll)
                    .execute_batches(vec![b])
                    .await?;
                tx.commit().await?;
                Ok(())
            }
        })
        .await;

        let mcb = merge_cols_batch.clone();
        run_case(&format!("v1_merge_rewrite_cols_{label}"), template, move |ds| {
            let b = mcb.clone();
            async move {
                MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()])?
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::DoNothing)
                    .write_mode(MergeInsertWriteMode::RewriteColumns)
                    .try_build()?
                    .execute_batches(vec![b])
                    .await?;
                Ok(())
            }
        })
        .await;

        let mcb = merge_cols_batch.clone();
        run_case(&format!("v2_merge_rewrite_cols_{label}"), template, move |ds| {
            let b = mcb.clone();
            async move {
                let mut tx = ds.begin_experimental_transaction().await?;
                tx.merge_insert(["id"])?
                    .when_matched(WhenMatched::UpdateAll)
                    .when_not_matched(WhenNotMatched::DoNothing)
                    .write_mode(MergeInsertWriteMode::RewriteColumns)
                    .execute_batches(vec![b])
                    .await?;
                tx.commit().await?;
                Ok(())
            }
        })
        .await;
    }

    let tb = tombstone_batch.clone();
    let rb = rte_upsert_batch.clone();
    let dir_v1 = mw_dir_id.clone();
    run_case("v1_rte_2commit_2frag", &t_2frag_memwal, move |ds| {
        let tb = tb.clone();
        let rb = rb.clone();
        let dir_id = dir_v1.clone();
        async move {
            let mut b1 = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()])?;
            b1.when_matched(WhenMatched::Delete)
                .mark_sstables_as_compacted(dir_id.clone(), Vec::new());
            let (ds_mid, _) = b1.try_build()?.execute_batches(vec![tb]).await?;

            let mut b2 = MergeInsertBuilder::try_new(ds_mid, vec!["id".into()])?;
            b2.when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::InsertAll)
                .mark_sstables_as_compacted(dir_id, vec![CompactedSsTable::new(shard_id, 1)]);
            b2.try_build()?.execute_batches(vec![rb]).await?;
            Ok(())
        }
    })
    .await;

    let tb = tombstone_batch.clone();
    let rb = rte_upsert_batch.clone();
    let dir_v2 = mw_dir_id.clone();
    run_case("v2_rte_1commit_2frag", &t_2frag_memwal, move |ds| {
        let tb = tb.clone();
        let rb = rb.clone();
        let dir_id = dir_v2.clone();
        async move {
            let mut tx = ds.begin_experimental_transaction().await?;
            tx.merge_insert(["id"])?
                .when_matched(WhenMatched::Delete)
                .execute_batches(vec![tb])
                .await?;
            tx.merge_insert(["id"])?
                .when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::InsertAll)
                .execute_batches(vec![rb])
                .await?;
            tx.mark_sstables_as_compacted(dir_id, vec![CompactedSsTable::new(shard_id, 1)])?;
            tx.commit().await?;
            Ok(())
        }
    })
    .await;
}
