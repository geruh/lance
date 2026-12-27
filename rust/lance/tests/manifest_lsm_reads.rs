// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Continuous schema-growth and vector embedding backfill read oracle for Manifest LSM.
//!
//! Exercises incremental nullable vector column additions, sparse fragment updates,
//! point-lookup minibatches, row deletions, column rewrites, cold restarts, metadata
//! drain, and version cleanup while validating every live and pinned row against an
//! in-memory oracle.

use std::collections::{HashMap, HashSet};
use std::env;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{
    Array, FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator,
    UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::cleanup::{CleanupPolicyBuilder, cleanup_old_versions};
use lance::dataset::fragment::FileFragment;
use lance::dataset::transaction::Operation;
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteParams};
use lance::session::Session;
use lance::{Dataset, Result};
use lance_table::format::LsmDomain;
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::transaction::Transaction;
use rand::{Rng, SeedableRng, rngs::StdRng};

const IMAGE_DIM: i32 = 64;
const VEC_DIM: i32 = 32;

fn env_usize(key: &str, default: usize) -> usize {
    env::var(key)
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(default)
}

fn default_lsm_config() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: 16,
        sst_leaves: 4,
        compaction_policy: CompactionPolicy::Default,
        ..Default::default()
    }
}

fn build_base_batch(rows: Range<usize>) -> Result<RecordBatch> {
    let n = rows.len();
    let ids: Vec<i32> = rows.clone().map(|r| r as i32).collect();
    let labels: Vec<i32> = rows.clone().map(|r| (r % 10) as i32).collect();
    let mut img_bytes = Vec::with_capacity(n * IMAGE_DIM as usize);
    for r in rows {
        for b in 0..IMAGE_DIM as usize {
            img_bytes.push(((r * 31 + b * 7) % 256) as u8);
        }
    }
    let image = FixedSizeListArray::try_new(
        Arc::new(Field::new("item", DataType::UInt8, true)),
        IMAGE_DIM,
        Arc::new(UInt8Array::from(img_bytes)),
        None,
    )?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new(
            "image",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::UInt8, true)),
                IMAGE_DIM,
            ),
            false,
        ),
        Field::new("label", DataType::Int32, false),
    ]));
    Ok(RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(image),
            Arc::new(Int32Array::from(labels)),
        ],
    )?)
}

fn expected_vec_val(tag: i32, row_id: usize, dim: usize) -> f32 {
    (tag as f32) * 100.0 + (row_id as f32) + (dim as f32) * 0.01
}

fn make_vec_emb_batch(col_name: &str, rows: Range<usize>, tag: i32) -> Result<RecordBatch> {
    let n = rows.len();
    let mut vals = Vec::with_capacity(n * VEC_DIM as usize);
    for r in rows {
        for d in 0..VEC_DIM as usize {
            vals.push(expected_vec_val(tag, r, d));
        }
    }
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let arr = FixedSizeListArray::try_new(
        item.clone(),
        VEC_DIM,
        Arc::new(Float32Array::from(vals)),
        None,
    )?;
    let schema = Arc::new(Schema::new(vec![Field::new(
        col_name,
        DataType::FixedSizeList(item, VEC_DIM),
        true,
    )]));
    Ok(RecordBatch::try_new(schema, vec![Arc::new(arr)])?)
}

fn make_label_rewrite_batch(rows: Range<usize>, bonus: i32) -> Result<RecordBatch> {
    let vals: Vec<i32> = rows.map(|r| (r % 10) as i32 + bonus).collect();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "label",
        DataType::Int32,
        false,
    )]));
    Ok(RecordBatch::try_new(
        schema,
        vec![Arc::new(Int32Array::from(vals))],
    )?)
}

async fn drain_lsm(ds: &mut Dataset, cfg_base: &LsmConfig) -> Result<usize> {
    let mut passes = 0usize;
    if ds.is_manifest_lsm() {
        let cfg = LsmConfig {
            max_l1_runs: 1,
            compaction_policy: CompactionPolicy::FullDrain,
            ..cfg_base.clone()
        };
        while ds
            .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
            .await?
        {
            passes += 1;
            assert!(passes <= 32, "FullDrain failed to converge");
        }
    }
    Ok(passes)
}

struct ExpectedRow {
    id: i32,
    deleted: bool,
    label: i32,
    image: Vec<u8>,
    embs: HashMap<String, Option<Vec<f32>>>,
}

struct BackfillOracle {
    rows: HashMap<i32, ExpectedRow>,
}

impl BackfillOracle {
    fn new(total_rows: usize) -> Self {
        let mut rows = HashMap::with_capacity(total_rows);
        for r in 0..total_rows {
            let mut image = Vec::with_capacity(IMAGE_DIM as usize);
            for b in 0..IMAGE_DIM as usize {
                image.push(((r * 31 + b * 7) % 256) as u8);
            }
            rows.insert(
                r as i32,
                ExpectedRow {
                    id: r as i32,
                    deleted: false,
                    label: (r % 10) as i32,
                    image,
                    embs: HashMap::new(),
                },
            );
        }
        Self { rows }
    }

    fn snapshot(&self) -> Self {
        let rows = self
            .rows
            .iter()
            .map(|(&k, v)| {
                (
                    k,
                    ExpectedRow {
                        id: v.id,
                        deleted: v.deleted,
                        label: v.label,
                        image: v.image.clone(),
                        embs: v.embs.clone(),
                    },
                )
            })
            .collect();
        Self { rows }
    }

    fn record_col_added(&mut self, col_name: &str) {
        for row in self.rows.values_mut() {
            row.embs.insert(col_name.to_string(), None);
        }
    }

    fn record_emb_rows(&mut self, col_name: &str, rows: Range<usize>, tag: i32) {
        for r in rows {
            let v: Vec<f32> = (0..VEC_DIM as usize)
                .map(|d| expected_vec_val(tag, r, d))
                .collect();
            self.rows
                .get_mut(&(r as i32))
                .unwrap()
                .embs
                .insert(col_name.to_string(), Some(v));
        }
    }

    fn record_delete(&mut self, ids: &[i32]) {
        for &id in ids {
            self.rows.get_mut(&id).unwrap().deleted = true;
        }
    }

    fn record_label_rewrite(&mut self, rows: Range<usize>, bonus: i32) {
        for r in rows {
            self.rows.get_mut(&(r as i32)).unwrap().label = (r % 10) as i32 + bonus;
        }
    }

    async fn verify_full(&self, ds: &Dataset, check_cols: &[String], ctx: &str) -> Result<()> {
        let mut proj: Vec<&str> = vec!["id", "image", "label"];
        for c in check_cols {
            proj.push(c.as_str());
        }
        let batches: Vec<RecordBatch> = ds
            .scan()
            .project(&proj)?
            .try_into_stream()
            .await?
            .try_collect()
            .await?;

        let expected_live: usize = self.rows.values().filter(|r| !r.deleted).count();
        let mut seen = HashSet::new();
        for b in batches {
            let ids = b.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            let imgs = b
                .column(1)
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            let labels = b.column(2).as_any().downcast_ref::<Int32Array>().unwrap();
            for i in 0..b.num_rows() {
                let id = ids.value(i);
                let exp = self
                    .rows
                    .get(&id)
                    .unwrap_or_else(|| panic!("[{ctx}] unexpected id={id}"));
                assert!(!exp.deleted, "[{ctx}] deleted row id={id} reappeared");
                assert!(seen.insert(id), "[{ctx}] duplicate row id={id}");
                assert_eq!(labels.value(i), exp.label, "[{ctx}] label mismatch id={id}");
                let img_slice = imgs.value(i);
                let img_u8 = img_slice.as_any().downcast_ref::<UInt8Array>().unwrap();
                assert_eq!(
                    img_u8.values(),
                    exp.image.as_slice(),
                    "[{ctx}] image mismatch id={id}"
                );
                for (ci, col_name) in check_cols.iter().enumerate() {
                    let col = b
                        .column(3 + ci)
                        .as_any()
                        .downcast_ref::<FixedSizeListArray>()
                        .unwrap();
                    match exp.embs.get(col_name).and_then(|o| o.as_ref()) {
                        None => assert!(
                            col.is_null(i),
                            "[{ctx}] expected NULL for {col_name} id={id}"
                        ),
                        Some(exp_vec) => {
                            assert!(
                                !col.is_null(i),
                                "[{ctx}] unexpected NULL for {col_name} id={id}"
                            );
                            let vals = col.value(i);
                            let f32s = vals.as_any().downcast_ref::<Float32Array>().unwrap();
                            assert_eq!(
                                f32s.values(),
                                exp_vec.as_slice(),
                                "[{ctx}] vector mismatch {col_name} id={id}"
                            );
                        }
                    }
                }
            }
        }
        assert_eq!(seen.len(), expected_live, "[{ctx}] live row count mismatch");
        Ok(())
    }
}

async fn add_vector_column_group(
    ds: &mut Dataset,
    oracle: &mut BackfillOracle,
    col_name: &str,
    rows_per_frag: usize,
    tag: i32,
    sparse_frags: Option<&[u64]>,
) -> Result<()> {
    let item = Arc::new(Field::new("item", DataType::Float32, true));
    let new_schema = Arc::new(Schema::new(vec![Field::new(
        col_name,
        DataType::FixedSizeList(item, VEC_DIM),
        true,
    )]));
    ds.add_columns(NewColumnTransform::AllNulls(new_schema), None, None)
        .await?;
    oracle.record_col_added(col_name);

    let live_frags = ds.resolve_fragments().await?;
    let proj_schema = ds.schema().project(&[col_name])?;
    let mut groups = Vec::new();
    for f in live_frags.iter() {
        if let Some(only) = sparse_frags
            && !only.contains(&f.id)
        {
            continue;
        }
        let fid = f.id as usize;
        let row_start = fid * rows_per_frag;
        let batch = make_vec_emb_batch(col_name, row_start..row_start + rows_per_frag, tag)?;
        let ff = FileFragment::new(Arc::new(ds.clone()), f.clone());
        let group = ff
            .write_columns(futures::stream::iter([Ok(batch)]), &proj_schema)
            .await?;
        groups.push(group);
        oracle.record_emb_rows(col_name, row_start..row_start + rows_per_frag, tag);
    }
    let tx = Transaction::new_from_version(
        ds.version_id(),
        Operation::DataReplacement {
            replacements: groups,
            data_change: true,
        },
    );
    *ds = CommitBuilder::new(Arc::new(ds.clone())).execute(tx).await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_backfill_read_oracle() -> Result<()> {
    let groups = env_usize("AI_REAL_GROUPS", 12);
    let extra_groups = env_usize("AI_REAL_EXTRA", 8);
    let fragments = 8usize;
    let rows_per_frag = 8usize;
    let total_rows = fragments * rows_per_frag;
    let cfg = default_lsm_config();

    let dir = tempfile::tempdir()?;
    let uri = dir.path().join("backfill_oracle");
    let uri_str = uri.to_str().unwrap();

    let seed_batches: Vec<_> = (0..fragments)
        .map(|f| {
            build_base_batch(f * rows_per_frag..(f + 1) * rows_per_frag)
                .map_err(|e| arrow_schema::ArrowError::ExternalError(Box::new(e)))
        })
        .collect::<Vec<_>>();
    let base_schema = seed_batches[0].as_ref().unwrap().schema();
    let _ = Dataset::write(
        RecordBatchIterator::new(seed_batches, base_schema),
        uri_str,
        Some(WriteParams {
            max_rows_per_file: rows_per_frag,
            ..Default::default()
        }),
    )
    .await?;

    let mut oracle = BackfillOracle::new(total_rows);
    let mut writer = Dataset::open(uri_str).await?;
    writer.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;

    let v_pin = writer.version_id();
    writer.tags().create("v_pin", v_pin).await?;
    let pin_oracle = oracle.snapshot();
    let pinned_reader = DatasetBuilder::from_uri(uri_str)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?
        .checkout_version(v_pin)
        .await?;
    pin_oracle
        .verify_full(&pinned_reader, &[], "initial_pin")
        .await?;

    let mut all_cols = Vec::new();
    let mut rng = StdRng::seed_from_u64(424242);
    for g in 0..groups {
        let col = format!("vec_emb_{g}");
        let sparse = if g % 3 == 2 {
            Some(&[1u64, 5u64][..])
        } else {
            None
        };
        add_vector_column_group(
            &mut writer,
            &mut oracle,
            &col,
            rows_per_frag,
            g as i32,
            sparse,
        )
        .await?;
        writer
            .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
            .await?;
        all_cols.push(col);

        if (g + 1) % 4 == 0 || g + 1 == groups {
            let latest = DatasetBuilder::from_uri(uri_str)
                .with_session(Arc::new(Session::default()))
                .load()
                .await?;
            oracle
                .verify_full(
                    &latest,
                    &[all_cols[0].clone(), all_cols.last().unwrap().clone()],
                    "backfill_latest",
                )
                .await?;
            pin_oracle
                .verify_full(&pinned_reader, &[], "backfill_pinned")
                .await?;

            let idx: Vec<u64> = (0..16.min(total_rows))
                .map(|_| rng.random_range(0..total_rows as u64))
                .collect();
            let mut expected_rows = oracle.rows.values().collect::<Vec<_>>();
            expected_rows.sort_by_key(|row| row.id);
            let proj =
                latest
                    .schema()
                    .project(&["id", "label", all_cols.last().unwrap().as_str()])?;
            let mb = latest.take(&idx, proj).await?;
            assert_eq!(mb.num_rows(), idx.len());
            let ids = mb.column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            let labels = mb.column(1).as_any().downcast_ref::<Int32Array>().unwrap();
            let vecs = mb
                .column(2)
                .as_any()
                .downcast_ref::<FixedSizeListArray>()
                .unwrap();
            let last_name = all_cols.last().unwrap();
            for (i, &row_pos) in idx.iter().enumerate() {
                let exp = expected_rows[row_pos as usize];
                assert_eq!(ids.value(i), exp.id, "position {i} row_pos={row_pos}");
                assert_eq!(labels.value(i), exp.label, "position {i} row_pos={row_pos}");
                match exp.embs.get(last_name).and_then(|o| o.as_ref()) {
                    None => assert!(vecs.is_null(i)),
                    Some(v) => {
                        assert!(!vecs.is_null(i));
                        let f32s = vecs.value(i);
                        assert_eq!(
                            f32s.as_any()
                                .downcast_ref::<Float32Array>()
                                .unwrap()
                                .values(),
                            v.as_slice()
                        );
                    }
                }
            }
        }
    }

    writer
        .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
        .await?;
    oracle
        .verify_full(&writer, &all_cols, "post_compact")
        .await?;

    let extra_col = format!("vec_emb_{}", all_cols.len());
    add_vector_column_group(
        &mut writer,
        &mut oracle,
        &extra_col,
        rows_per_frag,
        all_cols.len() as i32,
        None,
    )
    .await?;
    all_cols.push(extra_col);

    for _ in 0..extra_groups {
        let idx = all_cols.len();
        let col = format!("vec_emb_{idx}");
        let sparse = if idx % 4 == 0 {
            Some(&[0u64, 3u64][..])
        } else {
            None
        };
        add_vector_column_group(
            &mut writer,
            &mut oracle,
            &col,
            rows_per_frag,
            idx as i32,
            sparse,
        )
        .await?;
        writer
            .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
            .await?;
        all_cols.push(col);
    }

    let deleted_ids = vec![1i32, (total_rows / 2) as i32];
    let del_pred = format!("id IN ({}, {})", deleted_ids[0], deleted_ids[1]);
    writer.delete(&del_pred).await?;
    oracle.record_delete(&deleted_ids);

    let live_frags = writer.resolve_fragments().await?;
    let f0 = live_frags.iter().find(|f| f.id == 0).unwrap().clone();
    let rw_batch = make_label_rewrite_batch(0..rows_per_frag, 100)?;
    let rw_proj = writer.schema().project(&["label"])?;
    let ff0 = FileFragment::new(Arc::new(writer.clone()), f0);
    let rw_group = ff0
        .write_columns(futures::stream::iter([Ok(rw_batch)]), &rw_proj)
        .await?;
    let rw_tx = Transaction::new_from_version(
        writer.version_id(),
        Operation::DataReplacement {
            replacements: vec![rw_group],
            data_change: true,
        },
    );
    let _ = CommitBuilder::new(Arc::new(writer.clone()))
        .execute(rw_tx)
        .await?;
    oracle.record_label_rewrite(0..rows_per_frag, 100);

    let mut cold_ds = DatasetBuilder::from_uri(uri_str)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?;
    oracle
        .verify_full(&cold_ds, &all_cols, "cold_latest")
        .await?;
    let cold_pin = DatasetBuilder::from_uri(uri_str)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?
        .checkout_version(v_pin)
        .await?;
    pin_oracle
        .verify_full(&cold_pin, &[], "cold_pinned")
        .await?;

    let _passes = drain_lsm(&mut cold_ds, &cfg).await?;
    oracle
        .verify_full(&cold_ds, &all_cols, "post_drain")
        .await?;

    let _gc = cleanup_old_versions(
        &cold_ds,
        CleanupPolicyBuilder::default()
            .before_timestamp(chrono::Utc::now())
            .error_if_tagged_old_versions(false)
            .delete_unverified(false)
            .build(),
    )
    .await?;

    let final_latest = DatasetBuilder::from_uri(uri_str)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?;
    oracle
        .verify_full(&final_latest, &all_cols, "final_latest")
        .await?;
    let final_pin = DatasetBuilder::from_uri(uri_str)
        .with_session(Arc::new(Session::default()))
        .load()
        .await?
        .checkout_version("v_pin")
        .await?;
    pin_oracle
        .verify_full(&final_pin, &[], "final_pinned")
        .await?;

    Ok(())
}
