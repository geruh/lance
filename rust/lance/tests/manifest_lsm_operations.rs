// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors
#![allow(clippy::print_stdout)]

//! Runs the same operations on a Flat and a Manifest LSM copy of one table.
//!
//! Every operation starts from a freshly opened handle, so nothing has loaded the
//! fragment list yet. The answers must be the same on both layouts.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::{Future, TryStreamExt};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::scanner::{FragmentSlice, scan_partial_state};
use lance::dataset::statistics::DatasetStatisticsExt;
use lance::dataset::transaction::{DataOverlayGroup, Operation};
use lance::dataset::write::merge_insert::{MergeInsertBuilder, WhenMatched, WhenNotMatched};
use lance::dataset::write::update::UpdateBuilder;
use lance::dataset::{
    ColumnAlteration, NewColumnTransform, ProjectionRequest, WriteMode, WriteParams,
};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance_arrow::FixedSizeListArrayExt;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{
    BuiltinIndexType, FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams,
};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::IOTracker;
use lance_linalg::distance::MetricType;
use lance_table::io::manifest_lsm::{LsmConfig, SstCache};

const DIM: usize = 8;

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("price", DataType::Int32, true),
        Field::new("note", DataType::Utf8, true),
        Field::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                DIM as i32,
            ),
            true,
        ),
    ]))
}

fn batch(start: i32, n: i32) -> RecordBatch {
    let ids: Vec<i32> = (start..start + n).collect();
    let vecs: Vec<f32> = ids
        .iter()
        .flat_map(|i| (0..DIM).map(move |d| *i as f32 * 0.1 + d as f32))
        .collect();
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(Int32Array::from(ids.clone())),
            Arc::new(Int32Array::from(
                ids.iter().map(|i| i % 10).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                ids.iter()
                    .map(|i| format!("word{} lance", i % 7))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(
                FixedSizeListArray::try_new_from_values(Float32Array::from(vecs), DIM as i32)
                    .unwrap(),
            ),
        ],
    )
    .unwrap()
}

async fn write(uri: &str, start: i32, n: i32, mode: WriteMode, stable: bool) {
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(start, n))], schema()),
        uri,
        Some(WriteParams {
            mode,
            max_rows_per_file: 16,
            max_rows_per_group: 16,
            enable_stable_row_ids: stable,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
}

async fn build_with_lsm_config(uri: &str, stable: bool, lsm: bool, config: Option<LsmConfig>) {
    write(uri, 0, 64, WriteMode::Create, stable).await;
    let mut ds = Dataset::open(uri).await.unwrap();
    for (col, name, kind) in [
        ("id", "id_btree", BuiltinIndexType::BTree),
        ("price", "price_zone", BuiltinIndexType::ZoneMap),
    ] {
        ds.create_index(
            &[col],
            IndexType::Scalar,
            Some(name.into()),
            &ScalarIndexParams::for_builtin(kind),
            true,
        )
        .await
        .unwrap();
    }
    ds.create_index(
        &["note"],
        IndexType::Inverted,
        Some("note_fts".into()),
        &InvertedIndexParams::default(),
        true,
    )
    .await
    .unwrap();
    ds.create_index(
        &["vec"],
        IndexType::Vector,
        Some("vec_idx".into()),
        &VectorIndexParams::ivf_flat(2, MetricType::L2),
        true,
    )
    .await
    .unwrap();
    if lsm {
        ds.upgrade_manifest_to_lsm(config).await.unwrap();
    }
    // One ordinary append after the upgrade.
    write(uri, 64, 16, WriteMode::Append, stable).await;
}

async fn build(uri: &str, stable: bool, lsm: bool) {
    build_with_lsm_config(uri, stable, lsm, None).await;
}

fn copy_dir(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let dst = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &dst)
        } else {
            std::fs::copy(e.path(), dst).unwrap();
        }
    }
}

async fn ids(ds: &Dataset, filter: Option<&str>) -> String {
    let mut scan = ds.scan();
    scan.project(&["id"]).unwrap();
    if let Some(f) = filter {
        scan.filter(f).unwrap();
    }
    let out: Vec<RecordBatch> = match scan.try_into_stream().await {
        Ok(s) => match s.try_collect().await {
            Ok(b) => b,
            Err(e) => return format!("scan ERR {e}"),
        },
        Err(e) => return format!("scan ERR {e}"),
    };
    let set: BTreeSet<i32> = out
        .iter()
        .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
        .collect();
    format!(
        "{} rows sum {}",
        set.len(),
        set.iter().map(|v| *v as i64).sum::<i64>()
    )
}

async fn guarded<F, Fut>(uri: String, f: F) -> String
where
    F: FnOnce(Dataset) -> Fut + Send + 'static,
    Fut: Future<Output = lance::Result<String>> + Send + 'static,
{
    let ds = Dataset::open(&uri).await.unwrap();
    match tokio::spawn(f(ds)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => format!(
            "ERR {}",
            e.to_string().chars().take(140).collect::<String>()
        ),
        Err(e) => {
            let p = e.into_panic();
            let msg = p
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| p.downcast_ref::<&str>().map(|s| s.to_string()))
                .unwrap_or_default();
            format!("PANIC {}", msg.chars().take(90).collect::<String>())
        }
    }
}

macro_rules! op {
    ($out:ident, $flat:ident, $lsm:ident, $label:expr, |$ds:ident| $body:expr) => {{
        let mut got = vec![];
        for src in [&$flat, &$lsm] {
            let tmp = TempStrDir::default();
            let dst = format!("{}/t.lance", tmp.as_str());
            copy_dir(Path::new(src), Path::new(&dst));
            got.push(
                guarded(dst, move |mut $ds: Dataset| async move {
                    let _ = &mut $ds;
                    $body
                })
                .await,
            );
        }
        $out.push(($label.to_string(), got[0].clone(), got[1].clone()));
    }};
}

async fn overlay_price(uri: &str, value: i32) {
    let ds = Dataset::open(uri).await.unwrap();
    let frag = ds.resolve_file_fragment(0).await.unwrap().unwrap();
    let proj = ds.schema().project(&["price"]).unwrap();
    let mut w = frag.write_overlay(&proj).await.unwrap();
    let s = Arc::new(Schema::new(vec![
        Field::new("_rowaddr", DataType::UInt64, true),
        Field::new("price", DataType::Int32, true),
    ]));
    let b = RecordBatch::try_new(
        s,
        vec![
            Arc::new(arrow_array::UInt64Array::from(vec![0u64])),
            Arc::new(Int32Array::from(vec![value])),
        ],
    )
    .unwrap();
    w.write_batch(&b).await.unwrap();
    let group: DataOverlayGroup = w.finish().await.unwrap().unwrap();
    let v = ds.version().version;
    Dataset::commit(
        uri,
        Operation::DataOverlay {
            groups: vec![group],
        },
        Some(v),
        None,
        None,
        Default::default(),
        false,
    )
    .await
    .unwrap();
}

async fn filler(uri: &str, n: i32) {
    // Enough fragments that the metadata no longer fits inline.
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(1000, n))], schema()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Append,
            max_rows_per_file: 1,
            max_rows_per_group: 1,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
}

fn report(stable: bool, out: &[(String, String, String)]) -> usize {
    println!("\n##### stable_row_ids={stable}");
    let mut different = 0;
    for (label, flat, lsm) in out {
        let same = flat == lsm;
        different += usize::from(!same);
        println!(
            "{} | {label:40} | flat: {flat} | lsm: {lsm}",
            if same { "same" } else { "DIFF" }
        );
    }
    different
}

#[tokio::test(flavor = "multi_thread")]
async fn everyday_operations_match_flat() {
    let mut different = 0;
    for stable in [false, true] {
        let dir = TempStrDir::default();
        let flat = format!("{}/flat.lance", dir.as_str());
        let lsm = format!("{}/lsm.lance", dir.as_str());
        build(&flat, stable, false).await;
        build(&lsm, stable, true).await;
        let mut out: Vec<(String, String, String)> = vec![];
        op!(out, flat, lsm, "scan", |ds| Ok(ids(&ds, None).await));
        op!(out, flat, lsm, "filtered scan", |ds| Ok(ids(
            &ds,
            Some("price = 3")
        )
        .await));
        op!(out, flat, lsm, "count_rows(filter)", |ds| Ok(ds
            .count_rows(Some("price = 3".into()))
            .await?
            .to_string()));
        op!(out, flat, lsm, "sample", |ds| Ok(ds
            .sample(5, ds.schema(), None)
            .await?
            .num_rows()
            .to_string()));
        op!(out, flat, lsm, "validate", |ds| {
            ds.validate().await?;
            Ok("ok".into())
        });
        op!(out, flat, lsm, "calculate_data_stats", |ds| {
            let s = Arc::new(ds).calculate_data_stats().await?;
            Ok(format!(
                "{} fields {} bytes",
                s.fields.len(),
                s.fields.iter().map(|f| f.bytes_on_disk).sum::<u64>()
            ))
        });
        for name in ["id_btree", "price_zone", "note_fts", "vec_idx"] {
            op!(out, flat, lsm, format!("index_statistics({name})"), |ds| {
                let s: serde_json::Value =
                    serde_json::from_str(&ds.index_statistics(name).await?).unwrap();
                Ok(format!(
                    "indexed {} unindexed {}",
                    s["num_indexed_rows"], s["num_unindexed_rows"]
                ))
            });
        }
        op!(out, flat, lsm, "column_value_range(price)", |ds| Ok(
            format!("{:?}", ds.statistics().column_value_range("price").await?)
        ));
        op!(out, flat, lsm, "full text search", |ds| {
            let mut s = ds.scan();
            s.full_text_search(FullTextSearchQuery::new("word3".into()))?;
            let b = s.try_into_batch().await?;
            Ok(b.num_rows().to_string())
        });
        op!(out, flat, lsm, "filtered full text search", |ds| {
            let mut s = ds.scan();
            s.full_text_search(FullTextSearchQuery::new("word3".into()))?;
            s.filter("price < 5")?;
            s.prefilter(true);
            let b = s.try_into_batch().await?;
            Ok(b.num_rows().to_string())
        });
        op!(out, flat, lsm, "vector search", |ds| {
            let q = Float32Array::from(vec![1.0; DIM]);
            let mut s = ds.scan();
            s.nearest("vec", &q, 5)?;
            let b = s.try_into_batch().await?;
            Ok(b.num_rows().to_string())
        });
        op!(out, flat, lsm, "filtered vector search", |ds| {
            let q = Float32Array::from(vec![1.0; DIM]);
            let mut s = ds.scan();
            s.nearest("vec", &q, 5)?;
            s.filter("price < 5")?;
            s.prefilter(true);
            let b = s.try_into_batch().await?;
            Ok(b.num_rows().to_string())
        });
        op!(out, flat, lsm, "optimize_indices", |ds| {
            ds.optimize_indices(&OptimizeOptions::default()).await?;
            let s: serde_json::Value =
                serde_json::from_str(&ds.index_statistics("id_btree").await?).unwrap();
            Ok(format!(
                "{} unindexed {}",
                ids(&ds, Some("id >= 60")).await,
                s["num_unindexed_rows"]
            ))
        });
        op!(out, flat, lsm, "optimize_indices(merge all)", |ds| {
            ds.optimize_indices(&OptimizeOptions::merge(10)).await?;
            Ok(ids(&ds, Some("id >= 60")).await)
        });
        op!(out, flat, lsm, "optimize_indices(retrain)", |ds| {
            ds.optimize_indices(&OptimizeOptions::retrain()).await?;
            Ok(ids(&ds, Some("id >= 60")).await)
        });
        op!(out, flat, lsm, "create_index(replace)", |ds| {
            ds.create_index(
                &["id"],
                IndexType::Scalar,
                Some("id_btree".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
                true,
            )
            .await?;
            Ok(ids(&ds, Some("id >= 60")).await)
        });
        op!(out, flat, lsm, "create_index(bitmap)", |ds| {
            ds.create_index(
                &["price"],
                IndexType::Bitmap,
                Some("price_bitmap".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::Bitmap),
                true,
            )
            .await?;
            Ok(ids(&ds, Some("price = 3")).await)
        });
        op!(out, flat, lsm, "create_index(bloom)", |ds| {
            ds.create_index(
                &["price"],
                IndexType::BloomFilter,
                Some("price_bloom".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::BloomFilter),
                true,
            )
            .await?;
            Ok(ids(&ds, Some("price = 3")).await)
        });
        op!(out, flat, lsm, "create_index(ngram)", |ds| {
            ds.create_index(
                &["note"],
                IndexType::NGram,
                Some("note_ngram".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::NGram),
                true,
            )
            .await?;
            Ok(ids(&ds, Some("contains(note, 'word3')")).await)
        });
        op!(out, flat, lsm, "prewarm_index", |ds| {
            ds.prewarm_index("note_fts").await?;
            ds.prewarm_index("id_btree").await?;
            ds.prewarm_index("vec_idx").await?;
            Ok("ok".into())
        });
        op!(out, flat, lsm, "delete", |ds| {
            ds.delete("price = 3").await?;
            Ok(ids(&ds, None).await)
        });
        op!(out, flat, lsm, "update", |ds| {
            let r = UpdateBuilder::new(Arc::new(ds))
                .update_where("price = 3")?
                .set("price", "99")?
                .build()?
                .execute()
                .await?;
            Ok(ids(&r.new_dataset, Some("price = 99")).await)
        });
        op!(out, flat, lsm, "merge_insert(full rows)", |ds| {
            let mut b = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()])?;
            b.when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::InsertAll);
            let (n, _) = b
                .try_build()?
                .execute_reader(Box::new(RecordBatchIterator::new(
                    vec![Ok(batch(70, 20))],
                    schema(),
                )))
                .await?;
            Ok(ids(&n, None).await)
        });
        op!(out, flat, lsm, "merge_insert(some columns)", |ds| {
            let s = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("price", DataType::Int32, true),
            ]));
            let b0 = RecordBatch::try_new(
                s.clone(),
                vec![
                    Arc::new(Int32Array::from_iter_values(0..5)),
                    Arc::new(Int32Array::from(vec![77; 5])),
                ],
            )
            .unwrap();
            let mut b = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()])?;
            b.when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::DoNothing);
            let (n, _) = b
                .try_build()?
                .execute_reader(Box::new(RecordBatchIterator::new(vec![Ok(b0)], s)))
                .await?;
            Ok(ids(&n, Some("price = 77")).await)
        });
        op!(out, flat, lsm, "alter_columns(rename)", |ds| {
            ds.alter_columns(&[ColumnAlteration::new("price".into()).rename("cost".into())])
                .await?;
            Ok(ids(&ds, Some("cost = 3")).await)
        });
        op!(out, flat, lsm, "add_columns(sql)", |ds| {
            ds.add_columns(
                NewColumnTransform::SqlExpressions(vec![("twice".into(), "price * 2".into())]),
                None,
                None,
            )
            .await?;
            Ok(ids(&ds, Some("twice = 6")).await)
        });
        op!(out, flat, lsm, "drop_columns", |ds| {
            ds.drop_columns(&["price"]).await?;
            Ok(ids(&ds, None).await)
        });
        op!(out, flat, lsm, "compact_files", |ds| {
            compact_files(
                &mut ds,
                CompactionOptions {
                    target_rows_per_fragment: 1000,
                    ..Default::default()
                },
                None,
            )
            .await?;
            Ok(format!(
                "{} fragments, {}",
                ds.count_fragments(),
                ids(&ds, None).await
            ))
        });
        op!(out, flat, lsm, "cleanup_old_versions", |ds| {
            ds.cleanup_old_versions(chrono::TimeDelta::zero(), Some(true), None)
                .await?;
            Ok(ids(&ds, None).await)
        });
        op!(out, flat, lsm, "restore", |ds| {
            let v = ds.version().version;
            let mut old = ds.checkout_version(v - 1).await?;
            old.restore().await?;
            Ok(ids(&old, None).await)
        });
        op!(out, flat, lsm, "get_fragments", |ds| Ok(ds
            .get_fragments()
            .len()
            .to_string()));
        op!(out, flat, lsm, "get_fragment", |ds| Ok(ds
            .get_fragment(0)
            .is_some()
            .to_string()));
        op!(out, flat, lsm, "fragments", |ds| Ok(ds
            .fragments()
            .len()
            .to_string()));
        op!(out, flat, lsm, "fragment_bitmap", |ds| Ok(ds
            .fragment_bitmap()
            .len()
            .to_string()));
        op!(out, flat, lsm, "scan(_rowoffset)", |ds| {
            let mut s = ds.scan();
            s.project(&["id", "_rowoffset"])?;
            let batches: Vec<RecordBatch> = s.try_into_stream().await?.try_collect().await?;
            let offsets: Vec<u64> = batches
                .iter()
                .flat_map(|b| {
                    b["_rowoffset"]
                        .as_primitive::<UInt64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            Ok(format!(
                "{} rows sum {}",
                offsets.len(),
                offsets.iter().sum::<u64>()
            ))
        });
        op!(out, flat, lsm, "take", |ds| {
            let b = ds
                .take(
                    &[0, 17, 65],
                    ProjectionRequest::from_columns(["id"], ds.schema()),
                )
                .await?;
            let vals: Vec<i32> = b["id"].as_primitive::<Int32Type>().values().to_vec();
            Ok(format!("{vals:?}"))
        });
        op!(out, flat, lsm, "take_rows", |ds| {
            let row_ids: [u64; 3] = if stable {
                [0, 17, 65]
            } else {
                [0, (1u64 << 32) | 1, (4u64 << 32) | 1]
            };
            let b = ds
                .take_rows(
                    &row_ids,
                    ProjectionRequest::from_columns(["id"], ds.schema()),
                )
                .await?;
            let vals: Vec<i32> = b["id"].as_primitive::<Int32Type>().values().to_vec();
            Ok(format!("{vals:?}"))
        });
        op!(out, flat, lsm, "column_layout_stats", |ds| {
            let sync_stats = ds.column_layout_stats();
            let async_stats = ds.resolve_column_layout_stats().await?;
            Ok(format!(
                "sync {} async {} same {}",
                sync_stats.len(),
                async_stats.len(),
                sync_stats == async_stats
            ))
        });
        op!(out, flat, lsm, "zone_statistics(price_zone)", |ds| {
            let z = ds.statistics().zone_statistics("price_zone").await?;
            let nulls = ds.statistics().zone_null_rows("price_zone").await?;
            Ok(format!(
                "{} zones nulls {}",
                z.num_rows(),
                nulls.map(|a| a.len()).unwrap_or(0)
            ))
        });
        op!(out, flat, lsm, "partial_state scan", |ds| {
            let state = ds.serialize_partial_state(&[
                FragmentSlice {
                    fragment_id: 0,
                    row_offset: 0,
                    row_count: 16,
                },
                FragmentSlice {
                    fragment_id: 4,
                    row_offset: 0,
                    row_count: 16,
                },
            ])?;
            let stream = scan_partial_state(
                DatasetBuilder::from_uri(ds.uri()),
                &state,
                &["id"],
                Some("price = 3"),
            )
            .await?;
            let batches: Vec<RecordBatch> = stream.try_collect().await?;
            let set: BTreeSet<i32> = batches
                .iter()
                .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
                .collect();
            Ok(format!(
                "{} rows sum {}",
                set.len(),
                set.iter().map(|v| *v as i64).sum::<i64>()
            ))
        });
        op!(out, flat, lsm, "staged update", |ds| {
            let mut tx = ds.begin_experimental_transaction().await?;
            let updated = tx
                .update()?
                .update_where("price = 3")?
                .set("price", "88")?
                .execute()
                .await?;
            let committed = tx.commit().await?;
            Ok(format!(
                "updated {updated} {}",
                ids(&committed, Some("price = 88")).await
            ))
        });
        op!(out, flat, lsm, "staged merge_insert", |ds| {
            let mut tx = ds.begin_experimental_transaction().await?;
            tx.merge_insert(["id"])?
                .when_matched(WhenMatched::UpdateAll)
                .when_not_matched(WhenNotMatched::InsertAll)
                .execute_batches(vec![batch(70, 20)])
                .await?;
            let committed = tx.commit().await?;
            Ok(ids(&committed, None).await)
        });
        different += report(stable, &out);
    }
    assert_eq!(different, 0, "operations differ between Flat and LSM");
}

/// Same parity checks when Manifest LSM stores fragments and indices in external `_meta/` SSTs.
#[tokio::test(flavor = "multi_thread")]
async fn external_sst_operations_match_flat() {
    let mut different = 0;
    let external = LsmConfig {
        inline_micro_table_bytes: 0,
        ..LsmConfig::default()
    };
    for stable in [false, true] {
        let dir = TempStrDir::default();
        let flat = format!("{}/flat.lance", dir.as_str());
        let lsm = format!("{}/lsm.lance", dir.as_str());
        build_with_lsm_config(&flat, stable, false, None).await;
        build_with_lsm_config(&lsm, stable, true, Some(external.clone())).await;
        let mut out: Vec<(String, String, String)> = vec![];
        op!(out, flat, lsm, "ext: scan", |ds| Ok(ids(&ds, None).await));
        op!(out, flat, lsm, "ext: scan(_rowoffset)", |ds| {
            let mut s = ds.scan();
            s.project(&["id", "_rowoffset"])?;
            let batches: Vec<RecordBatch> = s.try_into_stream().await?.try_collect().await?;
            let offsets: Vec<u64> = batches
                .iter()
                .flat_map(|b| {
                    b["_rowoffset"]
                        .as_primitive::<UInt64Type>()
                        .values()
                        .to_vec()
                })
                .collect();
            Ok(format!(
                "{} rows sum {}",
                offsets.len(),
                offsets.iter().sum::<u64>()
            ))
        });
        op!(out, flat, lsm, "ext: take", |ds| {
            let b = ds
                .take(
                    &[0, 17, 65],
                    ProjectionRequest::from_columns(["id"], ds.schema()),
                )
                .await?;
            let vals: Vec<i32> = b["id"].as_primitive::<Int32Type>().values().to_vec();
            Ok(format!("{vals:?}"))
        });
        op!(out, flat, lsm, "ext: take_rows", |ds| {
            let row_ids: [u64; 3] = if stable {
                [0, 17, 65]
            } else {
                [0, (1u64 << 32) | 1, (4u64 << 32) | 1]
            };
            let b = ds
                .take_rows(
                    &row_ids,
                    ProjectionRequest::from_columns(["id"], ds.schema()),
                )
                .await?;
            let vals: Vec<i32> = b["id"].as_primitive::<Int32Type>().values().to_vec();
            Ok(format!("{vals:?}"))
        });
        op!(out, flat, lsm, "ext: validate", |ds| {
            ds.validate().await?;
            Ok("ok".into())
        });
        op!(out, flat, lsm, "ext: calculate_data_stats", |ds| {
            let s = Arc::new(ds).calculate_data_stats().await?;
            Ok(format!(
                "{} fields {} bytes",
                s.fields.len(),
                s.fields.iter().map(|f| f.bytes_on_disk).sum::<u64>()
            ))
        });
        op!(out, flat, lsm, "ext: column_layout_stats", |ds| {
            let sync_stats = ds.column_layout_stats();
            let async_stats = ds.resolve_column_layout_stats().await?;
            Ok(format!(
                "sync {} async {} same {}",
                sync_stats.len(),
                async_stats.len(),
                sync_stats == async_stats
            ))
        });
        op!(out, flat, lsm, "ext: index_statistics(id_btree)", |ds| {
            let s: serde_json::Value =
                serde_json::from_str(&ds.index_statistics("id_btree").await?).unwrap();
            Ok(format!(
                "indexed {} unindexed {}",
                s["num_indexed_rows"], s["num_unindexed_rows"]
            ))
        });
        op!(out, flat, lsm, "ext: filtered vector search", |ds| {
            let q = Float32Array::from(vec![1.0; DIM]);
            let mut s = ds.scan();
            s.nearest("vec", &q, 5)?;
            s.filter("price < 5")?;
            s.prefilter(true);
            let b = s.try_into_batch().await?;
            Ok(b.num_rows().to_string())
        });
        op!(out, flat, lsm, "ext: partial_state scan", |ds| {
            let state = ds.serialize_partial_state(&[FragmentSlice {
                fragment_id: 4,
                row_offset: 0,
                row_count: 16,
            }])?;
            let stream =
                scan_partial_state(DatasetBuilder::from_uri(ds.uri()), &state, &["id"], None)
                    .await?;
            let batches: Vec<RecordBatch> = stream.try_collect().await?;
            let set: BTreeSet<i32> = batches
                .iter()
                .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().to_vec())
                .collect();
            Ok(format!(
                "{} rows sum {}",
                set.len(),
                set.iter().map(|v| *v as i64).sum::<i64>()
            ))
        });
        op!(out, flat, lsm, "ext: staged update", |ds| {
            let mut tx = ds.begin_experimental_transaction().await?;
            let updated = tx
                .update()?
                .update_where("price = 3")?
                .set("price", "88")?
                .execute()
                .await?;
            let committed = tx.commit().await?;
            Ok(format!(
                "updated {updated} {}",
                ids(&committed, Some("price = 88")).await
            ))
        });
        op!(out, flat, lsm, "ext: sync fragment APIs", |ds| Ok(format!(
            "{}/{}/{}/{}",
            ds.get_fragments().len(),
            ds.get_fragment(4).is_some(),
            ds.fragments().len(),
            ds.fragment_bitmap().len()
        )));
        different += report(stable, &out);
    }
    assert_eq!(
        different, 0,
        "external SST operations differ between Flat and LSM"
    );
}

/// Overlays written before the upgrade must still hide the old indexed values.
#[tokio::test(flavor = "multi_thread")]
async fn overlays_and_statistics_match_flat() {
    let mut different = 0;
    for stable in [false, true] {
        let dir = TempStrDir::default();
        let mut out: Vec<(String, String, String)> = vec![];
        let flat = format!("{}/a_flat.lance", dir.as_str());
        let lsm = format!("{}/a_lsm.lance", dir.as_str());
        for (uri, upgrade) in [(&flat, false), (&lsm, true)] {
            write(uri, 0, 64, WriteMode::Create, stable).await;
            if upgrade {
                Dataset::open(uri)
                    .await
                    .unwrap()
                    .upgrade_manifest_to_lsm(None)
                    .await
                    .unwrap();
            }
            write(uri, 64, 16, WriteMode::Append, stable).await;
        }
        op!(out, flat, lsm, "alter_columns(change type)", |ds| {
            ds.alter_columns(&[ColumnAlteration::new("price".into()).cast_to(DataType::Int64)])
                .await?;
            Ok(ids(&ds, Some("price = 3")).await)
        });
        // B: indexed table with an overlay written before the upgrade, >32 KB of fragments.
        let flat = format!("{}/b_flat.lance", dir.as_str());
        let lsm = format!("{}/b_lsm.lance", dir.as_str());
        for (uri, up) in [(&flat, false), (&lsm, true)] {
            write(uri, 0, 64, WriteMode::Create, stable).await;
            filler(uri, 300).await;
            let mut ds = Dataset::open(uri).await.unwrap();
            ds.create_index(
                &["price"],
                IndexType::Scalar,
                Some("price_zone".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
                true,
            )
            .await
            .unwrap();
            ds.create_index(
                &["id"],
                IndexType::Scalar,
                Some("id_btree".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
                true,
            )
            .await
            .unwrap();
            ds.create_index(
                &["price"],
                IndexType::Bitmap,
                Some("price_bitmap".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::Bitmap),
                true,
            )
            .await
            .unwrap();
            ds.create_index(
                &["price"],
                IndexType::Scalar,
                Some("price_btree".into()),
                &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
                true,
            )
            .await
            .unwrap();
            overlay_price(uri, 5000).await;
            if up {
                Dataset::open(uri)
                    .await
                    .unwrap()
                    .upgrade_manifest_to_lsm(None)
                    .await
                    .unwrap();
            }
        }
        op!(out, flat, lsm, "overlay: price = 5000", |ds| Ok(ids(
            &ds,
            Some("price = 5000")
        )
        .await));
        op!(out, flat, lsm, "overlay: price = 0", |ds| Ok(ids(
            &ds,
            Some("price = 0")
        )
        .await));
        op!(out, flat, lsm, "overlay: column_value_range", |ds| Ok(
            match ds.statistics().column_value_range("price").await? {
                Some((a, b)) => format!("{a}..{b}"),
                None => "unknown".into(),
            }
        ));
        op!(out, flat, lsm, "overlay: bitmap_value_counts", |ds| Ok(
            match ds
                .statistics()
                .bitmap_value_counts("price_bitmap", None)
                .await
            {
                Ok(v) => format!("{v:?}").chars().take(120).collect::<String>(),
                Err(e) => format!("ERR {}", e.to_string().chars().take(80).collect::<String>()),
            }
        ));
        op!(
            out,
            flat,
            lsm,
            "overlay: optimize merge, price=5000",
            |ds| {
                ds.optimize_indices(&OptimizeOptions::merge(10)).await?;
                let uri = ds.uri().to_string();
                let cold = Dataset::open(&uri).await?;
                Ok(ids(&cold, Some("price = 5000")).await)
            }
        );
        op!(
            out,
            flat,
            lsm,
            "overlay: append+optimize, price=5000",
            |ds| {
                let uri = ds.uri().to_string();
                write(&uri, 5000, 16, WriteMode::Append, false).await;
                let mut d = Dataset::open(&uri).await?;
                d.optimize_indices(&OptimizeOptions::merge(10)).await?;
                let cold = Dataset::open(&uri).await?;
                Ok(format!(
                    "{} / price=0 {}",
                    ids(&cold, Some("price = 5000")).await,
                    ids(&cold, Some("price = 0")).await
                ))
            }
        );
        op!(out, flat, lsm, "overlay: compact", |ds| {
            let uri = ds.uri().to_string();
            compact_files(
                &mut ds,
                CompactionOptions {
                    target_rows_per_fragment: 1000,
                    ..Default::default()
                },
                None,
            )
            .await?;
            let cold = Dataset::open(&uri).await?;
            Ok(format!(
                "{} / price=0 {}",
                ids(&cold, Some("price = 5000")).await,
                ids(&cold, Some("price = 0")).await
            ))
        });
        op!(out, flat, lsm, "overlay: validate", |ds| {
            ds.validate().await?;
            Ok("ok".into())
        });
        different += report(stable, &out);
    }
    assert_eq!(different, 0, "operations differ between Flat and LSM");
}

/// A cold row ID lookup must not need more metadata reads than Flat at any size.
#[tokio::test(flavor = "multi_thread")]
async fn small_tables_need_no_extra_metadata_reads() {
    let mut worse = vec![];
    for n in [10, 100, 250, 300, 350, 400, 600, 1000] {
        let mut reads = vec![];
        for upgrade in [false, true] {
            let dir = TempStrDir::default();
            let uri = format!("{}/t.lance", dir.as_str());
            let one_row = |mode| WriteParams {
                mode,
                max_rows_per_file: 1,
                max_rows_per_group: 1,
                enable_stable_row_ids: true,
                ..Default::default()
            };
            let small = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let rows = |start: i32, n: i32| {
                RecordBatch::try_new(
                    small.clone(),
                    vec![Arc::new(Int32Array::from_iter_values(start..start + n))],
                )
                .unwrap()
            };
            let mut ds = Dataset::write(
                RecordBatchIterator::new(vec![Ok(rows(0, n - 1))], small.clone()),
                &uri,
                Some(one_row(WriteMode::Create)),
            )
            .await
            .unwrap();
            if upgrade {
                ds.upgrade_manifest_to_lsm(None).await.unwrap();
            }
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(rows(n - 1, 1))], small.clone()),
                &uri,
                Some(one_row(WriteMode::Append)),
            )
            .await
            .unwrap();

            let tracker = Arc::new(IOTracker::default());
            let session = Session::new(0, 0, Default::default())
                .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)));
            let ds = DatasetBuilder::from_uri(&uri)
                .with_session(Arc::new(session))
                // S3's block size, so the first manifest read is as large as it is there.
                .with_store_params(StorageParams {
                    block_size: Some(64 * 1024),
                    backend_wrappers: vec![tracker.clone()],
                    ..Default::default()
                })
                .load()
                .await
                .unwrap();
            let got = ds
                .take_rows(&[3], ProjectionRequest::from_schema(ds.schema().clone()))
                .await
                .unwrap();
            assert_eq!(got.num_rows(), 1);
            reads.push(
                tracker
                    .incremental_stats()
                    .requests
                    .iter()
                    .filter(|r| {
                        r.method.starts_with("get")
                            && (r.path.as_ref().contains("_versions/")
                                || r.path.as_ref().contains("/_meta/"))
                    })
                    .count(),
            );
        }
        println!(
            "{n:5} fragments | metadata reads: flat {} lsm {}",
            reads[0], reads[1]
        );
        if reads[1] > reads[0] {
            worse.push(n);
        }
    }
    assert!(
        worse.is_empty(),
        "LSM needs more metadata reads than Flat at {worse:?} fragments"
    );
}

/// Cold open, full scan, and filtered count on small tables must also not need more
/// metadata reads than Flat.
#[tokio::test(flavor = "multi_thread")]
async fn small_tables_cold_open_scan_and_count_match_flat() {
    let mut worse = vec![];
    for n in [10, 100, 250, 300, 350, 400] {
        let mut reads = vec![];
        for upgrade in [false, true] {
            let dir = TempStrDir::default();
            let uri = format!("{}/t.lance", dir.as_str());
            let one_row = |mode| WriteParams {
                mode,
                max_rows_per_file: 1,
                max_rows_per_group: 1,
                enable_stable_row_ids: true,
                ..Default::default()
            };
            let small = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
            let rows = |start: i32, count: i32| {
                RecordBatch::try_new(
                    small.clone(),
                    vec![Arc::new(Int32Array::from_iter_values(start..start + count))],
                )
                .unwrap()
            };
            let mut ds = Dataset::write(
                RecordBatchIterator::new(vec![Ok(rows(0, n - 1))], small.clone()),
                &uri,
                Some(one_row(WriteMode::Create)),
            )
            .await
            .unwrap();
            if upgrade {
                ds.upgrade_manifest_to_lsm(None).await.unwrap();
            }
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(rows(n - 1, 1))], small.clone()),
                &uri,
                Some(one_row(WriteMode::Append)),
            )
            .await
            .unwrap();

            let tracker = Arc::new(IOTracker::default());
            let session = Session::new(0, 0, Default::default())
                .with_lsm_sst_cache(Arc::new(SstCache::with_capacity(0)));
            let ds = DatasetBuilder::from_uri(&uri)
                .with_session(Arc::new(session))
                .with_store_params(StorageParams {
                    block_size: Some(64 * 1024),
                    backend_wrappers: vec![tracker.clone()],
                    ..Default::default()
                })
                .load()
                .await
                .unwrap();
            let batches: Vec<RecordBatch> = ds
                .scan()
                .try_into_stream()
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let scanned_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(scanned_rows, n as usize);
            let filtered = ds.count_rows(Some("id < 5".into())).await.unwrap();
            assert_eq!(filtered, 5);

            reads.push(
                tracker
                    .incremental_stats()
                    .requests
                    .iter()
                    .filter(|r| {
                        r.method.starts_with("get")
                            && (r.path.as_ref().contains("_versions/")
                                || r.path.as_ref().contains("/_meta/"))
                    })
                    .count(),
            );
        }
        println!(
            "{n:5} fragments (open+scan+count) | metadata reads: flat {} lsm {}",
            reads[0], reads[1]
        );
        if reads[1] > reads[0] {
            worse.push(n);
        }
    }
    assert!(
        worse.is_empty(),
        "LSM needs more metadata reads than Flat on open+scan+count at {worse:?} fragments"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn data_overlay_commit_matches_flat() {
    let mut different = 0;
    for stable in [false, true] {
        for external in [false, true] {
            let dir = TempStrDir::default();
            let flat = format!("{}/flat.lance", dir.as_str());
            let lsm = format!("{}/lsm.lance", dir.as_str());
            let lsm_cfg = external.then(|| LsmConfig {
                inline_micro_table_bytes: 0,
                ..Default::default()
            });
            build_with_lsm_config(&flat, stable, false, None).await;
            build_with_lsm_config(&lsm, stable, true, lsm_cfg).await;

            let mut out: Vec<(String, String, String)> = vec![];
            let mode = if external { "external" } else { "inline" };

            op!(
                out,
                flat,
                lsm,
                format!("{mode} commit DataOverlay + scan/take/flags"),
                |ds| {
                    let uri = ds.uri().to_string();
                    overlay_price(&uri, 5000).await;
                    let cold = Dataset::open(&uri).await?;
                    let has_flags = (cold.manifest().reader_feature_flags
                        & lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES)
                        != 0
                        && (cold.manifest().writer_feature_flags
                            & lance_table::feature_flags::FLAG_UNSTABLE_DATA_OVERLAY_FILES)
                            != 0;
                    let taken = cold
                        .take(
                            &[0],
                            ProjectionRequest::from_columns(["price"], cold.schema()),
                        )
                        .await?;
                    let taken_price = taken["price"].as_primitive::<Int32Type>().value(0);
                    cold.validate().await?;
                    Ok(format!(
                        "flags={has_flags} take={taken_price} p5000=[{}] p0=[{}]",
                        ids(&cold, Some("price = 5000")).await,
                        ids(&cold, Some("price = 0")).await,
                    ))
                }
            );

            op!(
                out,
                flat,
                lsm,
                format!("{mode} concurrent Append + DataOverlay rebase"),
                |ds| {
                    let uri = ds.uri().to_string();
                    let read_v = ds.version().version;
                    let frag = ds.resolve_file_fragment(0).await?.unwrap();
                    let proj = ds.schema().project(&["price"])?;
                    let mut w = frag.write_overlay(&proj).await?;
                    let s = Arc::new(Schema::new(vec![
                        Field::new("_rowaddr", DataType::UInt64, true),
                        Field::new("price", DataType::Int32, true),
                    ]));
                    let b = RecordBatch::try_new(
                        s,
                        vec![
                            Arc::new(arrow_array::UInt64Array::from(vec![0u64])),
                            Arc::new(Int32Array::from(vec![7777])),
                        ],
                    )?;
                    w.write_batch(&b).await?;
                    let group: DataOverlayGroup = w.finish().await?.unwrap();

                    // Land a concurrent Append before committing the overlay prepared on `read_v`.
                    write(&uri, 200, 8, WriteMode::Append, stable).await;
                    Dataset::commit(
                        &uri,
                        Operation::DataOverlay {
                            groups: vec![group],
                        },
                        Some(read_v),
                        None,
                        None,
                        Default::default(),
                        false,
                    )
                    .await?;
                    let cold = Dataset::open(&uri).await?;
                    cold.validate().await?;
                    Ok(format!(
                        "total={} p7777=[{}]",
                        cold.count_rows(None).await?,
                        ids(&cold, Some("price = 7777")).await,
                    ))
                }
            );

            op!(
                out,
                flat,
                lsm,
                format!("{mode} DataOverlay missing fragment error"),
                |ds| {
                    let uri = ds.uri().to_string();
                    let v = ds.version().version;
                    let err = Dataset::commit(
                        &uri,
                        Operation::DataOverlay {
                            groups: vec![DataOverlayGroup {
                                fragment_id: 9999,
                                overlays: vec![],
                            }],
                        },
                        Some(v),
                        None,
                        None,
                        Default::default(),
                        false,
                    )
                    .await
                    .unwrap_err();
                    Ok(err.to_string().chars().take(80).collect())
                }
            );

            different += report(stable, &out);
        }
    }
    assert_eq!(different, 0, "DataOverlay differs between Flat and LSM");
}

#[tokio::test(flavor = "multi_thread")]
async fn mem_wal_operations_match_flat() {
    use lance::dataset::CommitBuilder;
    use lance::dataset::transaction::{Transaction, UpdateMode};
    use lance_table::system_index::mem_wal::{
        CompactedSsTable, MEM_WAL_INDEX_NAME, MemWalIndexDetails, ShardingField, ShardingSpec,
        load_mem_wal_index_details, new_mem_wal_index_meta,
    };
    use lance_table::transaction::action::{
        Action, CompositeOperation, UpdateCompactedSsTables, UserStep,
    };

    let shard_a = uuid::Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_0000_0000_0000_0001);
    let shard_b = uuid::Uuid::from_u128(0xAAAA_BBBB_CCCC_DDDD_0000_0000_0000_0002);

    let summarize_mem_wal = |ds: &Dataset| {
        let ds = ds.clone();
        async move {
            let indices = ds.load_indices().await?;
            let mw = indices
                .iter()
                .find(|i| i.name == MEM_WAL_INDEX_NAME)
                .cloned()
                .expect("mem wal index");
            let d = load_mem_wal_index_details(mw)?;
            let mut compacted: Vec<(uuid::Uuid, u64)> = d
                .compacted_sstables
                .iter()
                .map(|c| (c.shard_id, c.generation))
                .collect();
            compacted.sort();
            let mut catchup: Vec<(String, Vec<(uuid::Uuid, u64)>)> = d
                .index_catchup
                .iter()
                .map(|c| {
                    let mut gens: Vec<(uuid::Uuid, u64)> = c
                        .caught_up_generations
                        .iter()
                        .map(|g| (g.shard_id, g.generation))
                        .collect();
                    gens.sort();
                    (c.index_name.clone(), gens)
                })
                .collect();
            catchup.sort();
            Ok::<_, lance::Error>(format!(
                "dir={} compacted={compacted:?} catchup={catchup:?}",
                d.dir_id
            ))
        }
    };

    let mut different = 0;
    for stable in [false, true] {
        for external in [false, true] {
            let dir = TempStrDir::default();
            let flat = format!("{}/flat.lance", dir.as_str());
            let lsm = format!("{}/lsm.lance", dir.as_str());
            let lsm_cfg = external.then(|| LsmConfig {
                inline_micro_table_bytes: 0,
                ..Default::default()
            });
            build_with_lsm_config(&flat, stable, false, None).await;
            build_with_lsm_config(&lsm, stable, true, lsm_cfg).await;

            // Initialize coverage-tracking MemWAL index on both Flat and LSM copies.
            for uri in [&flat, &lsm] {
                let ds = Dataset::open(uri).await.unwrap();
                let id_fid = ds.schema().field("id").unwrap().id;
                let mw_details = MemWalIndexDetails {
                    snapshot_ts_millis: 1,
                    num_shards: 2,
                    inline_snapshots: None,
                    sharding_specs: vec![ShardingSpec {
                        spec_id: 0,
                        fields: vec![ShardingField {
                            field_id: "id".to_string(),
                            source_ids: vec![id_fid],
                            transform: Some("identity".to_string()),
                            expression: None,
                            result_type: "int32".to_string(),
                            parameters: Default::default(),
                        }],
                    }],
                    maintained_indexes: vec![],
                    maintain_all_indexes: false,
                    compacted_sstables: vec![CompactedSsTable::new(shard_a, 1)],
                    index_catchup: vec![],
                    writer_config_defaults: Default::default(),
                    dir_id: "mw_dir_01".to_string(),
                };
                assert!(mw_details.tracks_coverage());
                let mw_meta = new_mem_wal_index_meta(ds.version().version, mw_details).unwrap();
                let tx = Transaction::new(
                    ds.version().version,
                    Operation::CreateIndex {
                        new_indices: vec![mw_meta],
                        removed_indices: vec![],
                    },
                    None,
                );
                CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
            }

            let mut out: Vec<(String, String, String)> = vec![];
            let mode = if external { "external" } else { "inline" };

            op!(
                out,
                flat,
                lsm,
                format!("{mode} UpdateMemWalState fence + advance + errors"),
                |ds| {
                    let uri = ds.uri().to_string();
                    // 1. Empty fence proves MemWAL exists.
                    let fence = Transaction::new(
                        ds.version().version,
                        Operation::UpdateMemWalState {
                            compacted_sstables: vec![],
                            dir_id: "mw_dir_01".to_string(),
                        },
                        None,
                    );
                    let ds = CommitBuilder::new(Arc::new(ds)).execute(fence).await?;

                    // 2. Wrong dir_id must fail identically.
                    let bad_dir = Transaction::new(
                        ds.version().version,
                        Operation::UpdateMemWalState {
                            compacted_sstables: vec![CompactedSsTable::new(shard_a, 2)],
                            dir_id: "wrong_dir".to_string(),
                        },
                        None,
                    );
                    let bad_err = CommitBuilder::new(Arc::new(ds.clone()))
                        .execute(bad_dir)
                        .await
                        .unwrap_err()
                        .to_string()
                        .chars()
                        .take(60)
                        .collect::<String>();

                    // 3. Advance shard_a and add shard_b.
                    let adv = Transaction::new(
                        ds.version().version,
                        Operation::UpdateMemWalState {
                            compacted_sstables: vec![
                                CompactedSsTable::new(shard_a, 3),
                                CompactedSsTable::new(shard_b, 2),
                            ],
                            dir_id: "mw_dir_01".to_string(),
                        },
                        None,
                    );
                    CommitBuilder::new(Arc::new(ds)).execute(adv).await?;
                    let cold = Dataset::open(&uri).await?;
                    cold.validate().await?;
                    Ok(format!(
                        "bad=[{bad_err}] state=[{}]",
                        summarize_mem_wal(&cold).await?
                    ))
                }
            );

            op!(
                out,
                flat,
                lsm,
                format!("{mode} Update with compacted_sstables + CreateIndex catchup"),
                |ds| {
                    let uri = ds.uri().to_string();
                    let tx = Transaction::new(
                        ds.version().version,
                        Operation::Update {
                            removed_fragment_ids: vec![],
                            updated_fragments: vec![],
                            new_fragments: vec![],
                            fields_modified: vec![],
                            updated_fragment_offsets: Default::default(),
                            fields_for_preserving_frag_bitmap: vec![],
                            update_mode: Some(UpdateMode::RewriteRows),
                            inserted_rows_filter: None,
                            compacted_sstables: vec![CompactedSsTable::new(shard_a, 4)],
                            mem_wal_dir_id: Some("mw_dir_01".to_string()),
                        },
                        None,
                    );
                    CommitBuilder::new(Arc::new(ds)).execute(tx).await?;
                    // Rebuild id_btree covering all current fragments so it earns catch-up credit.
                    let mut ds = Dataset::open(&uri).await?;
                    ds.create_index(
                        &["id"],
                        IndexType::Scalar,
                        Some("id_btree".into()),
                        &ScalarIndexParams::for_builtin(BuiltinIndexType::BTree),
                        true,
                    )
                    .await?;
                    let cold = Dataset::open(&uri).await?;
                    cold.validate().await?;
                    summarize_mem_wal(&cold).await
                }
            );

            op!(
                out,
                flat,
                lsm,
                format!("{mode} CompositeOperation UpdateCompactedSsTables"),
                |ds| {
                    let uri = ds.uri().to_string();
                    let tx = Transaction::new(
                        ds.version().version,
                        Operation::CompositeOperation(CompositeOperation::new(vec![
                            UserStep::new(
                                "advance-memwal",
                                vec![Action::UpdateCompactedSsTables(
                                    UpdateCompactedSsTables::try_new_unchecked(vec![
                                        CompactedSsTable::new(shard_a, 5),
                                    ])?,
                                )],
                            ),
                        ])),
                        None,
                    );
                    CommitBuilder::new(Arc::new(ds))
                        .with_experimental_composite_operations(true)
                        .execute(tx)
                        .await?;
                    let cold = Dataset::open(&uri).await?;
                    cold.validate().await?;
                    summarize_mem_wal(&cold).await
                }
            );

            different += report(stable, &out);
        }
    }
    assert_eq!(
        different, 0,
        "MemWAL operations differ between Flat and LSM"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn update_bases_matches_flat() {
    use lance::dataset::CommitBuilder;
    use lance::dataset::transaction::Transaction;
    use lance_table::format::BasePath;

    let mut different = 0;
    for stable in [false, true] {
        for external in [false, true] {
            let dir = TempStrDir::default();
            let flat = format!("{}/flat.lance", dir.as_str());
            let lsm = format!("{}/lsm.lance", dir.as_str());
            let lsm_cfg = external.then(|| LsmConfig {
                inline_micro_table_bytes: 0,
                ..Default::default()
            });
            build_with_lsm_config(&flat, stable, false, None).await;
            build_with_lsm_config(&lsm, stable, true, lsm_cfg).await;

            let mut out: Vec<(String, String, String)> = vec![];
            let mode = if external { "external" } else { "inline" };

            op!(
                out,
                flat,
                lsm,
                format!("{mode} UpdateBases auto-ID + explicit ID + conflicts + append"),
                |ds| {
                    let uri = ds.uri().to_string();
                    // 1. Auto-ID (id=0) + explicit ID (id=42).
                    let ds = Arc::new(ds)
                        .add_bases(
                            vec![
                                BasePath::new(
                                    0,
                                    "/tmp/base_auto".to_string(),
                                    Some("auto_base".to_string()),
                                    false,
                                ),
                                BasePath::new(
                                    42,
                                    "/tmp/base_explicit".to_string(),
                                    Some("explicit_base".to_string()),
                                    true,
                                ),
                            ],
                            None,
                        )
                        .await?;

                    // 2. Duplicate name conflict must fail identically.
                    let dup_name_err = Arc::new(ds.clone())
                        .add_bases(
                            vec![BasePath::new(
                                0,
                                "/tmp/other_path".to_string(),
                                Some("auto_base".to_string()),
                                false,
                            )],
                            None,
                        )
                        .await
                        .unwrap_err()
                        .to_string()
                        .chars()
                        .take(70)
                        .collect::<String>();

                    // 3. Duplicate explicit ID conflict must fail identically.
                    let dup_id_tx = Transaction::new(
                        ds.version().version,
                        Operation::UpdateBases {
                            new_bases: vec![BasePath::new(
                                42,
                                "/tmp/conflict_id".to_string(),
                                Some("conflict_id".to_string()),
                                false,
                            )],
                        },
                        None,
                    );
                    let dup_id_err = CommitBuilder::new(Arc::new(ds))
                        .execute(dup_id_tx)
                        .await
                        .unwrap_err()
                        .to_string()
                        .chars()
                        .take(70)
                        .collect::<String>();

                    // 4. Subsequent append preserves base_paths and FLAG_BASE_PATHS.
                    write(&uri, 300, 4, WriteMode::Append, stable).await;
                    let cold = Dataset::open(&uri).await?;
                    cold.validate().await?;
                    let has_flags = (cold.manifest().reader_feature_flags
                        & lance_table::feature_flags::FLAG_BASE_PATHS)
                        != 0
                        && (cold.manifest().writer_feature_flags
                            & lance_table::feature_flags::FLAG_BASE_PATHS)
                            != 0;
                    let mut bases: Vec<(u32, String, Option<String>, bool)> = cold
                        .manifest()
                        .base_paths
                        .values()
                        .map(|b| (b.id, b.path.clone(), b.name.clone(), b.is_dataset_root))
                        .collect();
                    bases.sort();
                    Ok(format!(
                        "flags={has_flags} rows={} bases={bases:?} dup_name=[{dup_name_err}] dup_id=[{dup_id_err}]",
                        cold.count_rows(None).await?,
                    ))
                }
            );

            different += report(stable, &out);
        }
    }
    assert_eq!(different, 0, "UpdateBases differs between Flat and LSM");
}

#[tokio::test(flavor = "multi_thread")]
async fn clone_operations_match_flat() {
    use lance::dataset::CommitBuilder;
    use lance::dataset::transaction::Transaction;
    use lance_table::system_index::mem_wal::{
        CompactedSsTable, MEM_WAL_INDEX_NAME, MemWalIndexDetails, ShardingField, ShardingSpec,
        load_mem_wal_index_details, new_mem_wal_index_meta,
    };

    let shard_a = uuid::Uuid::from_u128(0x1111_2222_3333_4444_0000_0000_0000_0001);

    let mut different = 0;
    for stable in [false, true] {
        for external in [false, true] {
            let dir = TempStrDir::default();
            let flat = format!("{}/flat.lance", dir.as_str());
            let lsm = format!("{}/lsm.lance", dir.as_str());
            let lsm_cfg = external.then(|| LsmConfig {
                inline_micro_table_bytes: 0,
                ..Default::default()
            });
            build_with_lsm_config(&flat, stable, false, None).await;
            build_with_lsm_config(&lsm, stable, true, lsm_cfg).await;

            // Attach a MemWAL index to both tables so shallow & deep clone must
            // mint a fresh dir_id and persist it cleanly in LSM too.
            for uri in [&flat, &lsm] {
                let ds = Dataset::open(uri).await.unwrap();
                let id_fid = ds.schema().field("id").unwrap().id;
                let mw_details = MemWalIndexDetails {
                    snapshot_ts_millis: 1,
                    num_shards: 1,
                    inline_snapshots: None,
                    sharding_specs: vec![ShardingSpec {
                        spec_id: 0,
                        fields: vec![ShardingField {
                            field_id: "id".to_string(),
                            source_ids: vec![id_fid],
                            transform: Some("identity".to_string()),
                            expression: None,
                            result_type: "int32".to_string(),
                            parameters: Default::default(),
                        }],
                    }],
                    maintained_indexes: vec![],
                    maintain_all_indexes: false,
                    compacted_sstables: vec![CompactedSsTable::new(shard_a, 2)],
                    index_catchup: vec![],
                    writer_config_defaults: Default::default(),
                    dir_id: "src_mw_01".to_string(),
                };
                let mw_meta = new_mem_wal_index_meta(ds.version().version, mw_details).unwrap();
                let tx = Transaction::new(
                    ds.version().version,
                    Operation::CreateIndex {
                        new_indices: vec![mw_meta],
                        removed_indices: vec![],
                    },
                    None,
                );
                CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
            }

            let mut out: Vec<(String, String, String)> = vec![];
            let mode = if external { "external" } else { "inline" };

            op!(
                out,
                flat,
                lsm,
                format!(
                    "{mode} shallow_clone + chained shallow_clone + MemWAL new dir_id + append"
                ),
                |ds| {
                    let clone_dir = TempStrDir::default();
                    let clone1_uri = format!("{}/clone1.lance", clone_dir.as_str());
                    let clone2_uri = format!("{}/clone2.lance", clone_dir.as_str());

                    let clone1 = ds
                        .shallow_clone(&clone1_uri, ds.version().version, None)
                        .await?;
                    assert_eq!(clone1.manifest().is_lsm(), ds.manifest().is_lsm());
                    let cold1 = Dataset::open(&clone1_uri).await?;
                    let mw1 = cold1
                        .load_indices()
                        .await?
                        .iter()
                        .find(|i| i.name == MEM_WAL_INDEX_NAME)
                        .cloned()
                        .expect("clone1 memwal");
                    let d1 = load_mem_wal_index_details(mw1)?;
                    assert_ne!(
                        d1.dir_id, "src_mw_01",
                        "shallow clone must persist newly minted MemWAL dir_id"
                    );

                    // Advance MemWAL state on clone1 with its new dir_id.
                    let adv = Transaction::new(
                        cold1.version().version,
                        Operation::UpdateMemWalState {
                            compacted_sstables: vec![CompactedSsTable::new(shard_a, 3)],
                            dir_id: d1.dir_id.clone(),
                        },
                        None,
                    );
                    let mut clone1_adv = CommitBuilder::new(Arc::new(cold1)).execute(adv).await?;

                    // Chained shallow clone: origin -> clone1 -> clone2.
                    let clone2 = clone1_adv
                        .shallow_clone(&clone2_uri, clone1_adv.version().version, None)
                        .await?;
                    assert_eq!(clone2.manifest().is_lsm(), ds.manifest().is_lsm());
                    let cold2 = Dataset::open(&clone2_uri).await?;
                    let mw2 = cold2
                        .load_indices()
                        .await?
                        .iter()
                        .find(|i| i.name == MEM_WAL_INDEX_NAME)
                        .cloned()
                        .expect("clone2 memwal");
                    let d2 = load_mem_wal_index_details(mw2)?;
                    assert_ne!(d2.dir_id, d1.dir_id);
                    assert_ne!(d2.dir_id, "src_mw_01");

                    // Append independently into clone2 and verify reads & validate().
                    write(&clone2_uri, 400, 8, WriteMode::Append, stable).await;
                    let cold2 = Dataset::open(&clone2_uri).await?;
                    cold2.validate().await?;
                    let idx_names: BTreeSet<String> = cold2
                        .load_indices()
                        .await?
                        .iter()
                        .map(|i| i.name.clone())
                        .collect();
                    Ok(format!(
                        "c1=[{}] c2=[{}] idx={idx_names:?} c2_mw_gen={:?}",
                        ids(&clone1_adv, None).await,
                        ids(&cold2, None).await,
                        d2.compacted_sstables
                            .iter()
                            .map(|c| c.generation)
                            .collect::<Vec<_>>(),
                    ))
                }
            );

            op!(
                out,
                flat,
                lsm,
                format!("{mode} deep_clone + MemWAL new dir_id + append"),
                |ds| {
                    let clone_dir = TempStrDir::default();
                    let deep_uri = format!("{}/deep.lance", clone_dir.as_str());
                    let deep = ds.deep_clone(&deep_uri, ds.version().version, None).await?;
                    assert_eq!(deep.manifest().is_lsm(), ds.manifest().is_lsm());
                    let cold = Dataset::open(&deep_uri).await?;
                    let mw = cold
                        .load_indices()
                        .await?
                        .iter()
                        .find(|i| i.name == MEM_WAL_INDEX_NAME)
                        .cloned()
                        .expect("deep clone memwal");
                    let d = load_mem_wal_index_details(mw)?;
                    assert_ne!(d.dir_id, "src_mw_01");
                    write(&deep_uri, 500, 8, WriteMode::Append, stable).await;
                    let cold = Dataset::open(&deep_uri).await?;
                    cold.validate().await?;
                    let idx_names: BTreeSet<String> = cold
                        .load_indices()
                        .await?
                        .iter()
                        .map(|i| i.name.clone())
                        .collect();
                    Ok(format!(
                        "rows=[{}] idx={idx_names:?}",
                        ids(&cold, None).await
                    ))
                }
            );

            different += report(stable, &out);
        }
    }
    assert_eq!(different, 0, "Clone operations differ between Flat and LSM");
}

#[tokio::test(flavor = "multi_thread")]
async fn detached_commits_match_flat() {
    use lance::dataset::CommitBuilder;
    use lance::dataset::fragment::FileFragment;
    use lance::dataset::transaction::Transaction;
    use lance_table::format::is_detached_version;

    let mut different = 0;
    for stable in [false, true] {
        for external in [false, true] {
            let dir = TempStrDir::default();
            let flat = format!("{}/flat.lance", dir.as_str());
            let lsm = format!("{}/lsm.lance", dir.as_str());
            let lsm_cfg = external.then(|| LsmConfig {
                inline_micro_table_bytes: 0,
                ..Default::default()
            });
            build_with_lsm_config(&flat, stable, false, None).await;
            build_with_lsm_config(&lsm, stable, true, lsm_cfg).await;

            let mut out: Vec<(String, String, String)> = vec![];
            let mode = if external { "external" } else { "inline" };

            op!(
                out,
                flat,
                lsm,
                format!("{mode} detached Append + Delete + Restore + chained D2<D1 & D2>D1"),
                |ds| {
                    let uri = ds.uri().to_string();
                    let attached_v = ds.version().version;
                    let was_lsm = ds.manifest().is_lsm();

                    // 1. Detached Append with d1 in the middle half of detached version space
                    // so chained detached commits reliably exercise both D2 < D1 and D2 > D1.
                    let (detached_append, d1) = loop {
                        let frag = FileFragment::create(
                            &uri,
                            0,
                            RecordBatchIterator::new(vec![Ok(batch(600, 8))], schema()),
                            Some(WriteParams {
                                enable_stable_row_ids: stable,
                                ..Default::default()
                            }),
                        )
                        .await?;
                        let candidate = CommitBuilder::new(Arc::new(ds.clone()))
                            .with_detached(true)
                            .execute(Transaction::new(
                                attached_v,
                                Operation::Append {
                                    fragments: vec![frag],
                                },
                                None,
                            ))
                            .await?;
                        let v = candidate.version().version;
                        assert!(is_detached_version(v));
                        let rel = v & !lance_table::format::DETACHED_VERSION_MASK;
                        if (1u64 << 61..=3u64 << 61).contains(&rel) {
                            break (candidate, v);
                        }
                    };
                    assert_eq!(detached_append.manifest().is_lsm(), was_lsm);

                    // Latest attached version must remain untouched.
                    let cold_latest = Dataset::open(&uri).await?;
                    assert_eq!(cold_latest.version().version, attached_v);

                    // Cold checkout of detached version d1.
                    let cold_d1 = DatasetBuilder::from_uri(&uri)
                        .with_version(d1)
                        .load()
                        .await?;
                    cold_d1.validate().await?;

                    // 2. Detached Restore back to version 1.
                    let detached_restore = CommitBuilder::new(Arc::new(ds.clone()))
                        .with_detached(true)
                        .execute(Transaction::new(
                            attached_v,
                            Operation::Restore { version: 1 },
                            None,
                        ))
                        .await?;
                    let d_restore = detached_restore.version().version;
                    assert!(is_detached_version(d_restore));
                    let cold_restore = DatasetBuilder::from_uri(&uri)
                        .with_version(d_restore)
                        .load()
                        .await?;
                    cold_restore.validate().await?;

                    // 3. Chained detached-on-detached covering BOTH D2 < D1 and D2 > D1.
                    let mut saw_smaller = false;
                    let mut saw_larger = false;
                    let mut chain_counts = Vec::new();
                    for step in 0..64 {
                        let f = FileFragment::create(
                            &uri,
                            0,
                            RecordBatchIterator::new(vec![Ok(batch(700 + step * 4, 4))], schema()),
                            Some(WriteParams {
                                enable_stable_row_ids: stable,
                                ..Default::default()
                            }),
                        )
                        .await?;
                        let d2_ds = CommitBuilder::new(Arc::new(cold_d1.clone()))
                            .with_detached(true)
                            .execute(Transaction::new(
                                d1,
                                Operation::Append { fragments: vec![f] },
                                None,
                            ))
                            .await?;
                        let d2 = d2_ds.version().version;
                        assert!(is_detached_version(d2));
                        if d2 < d1 && !saw_smaller {
                            saw_smaller = true;
                            let cold_d2 = DatasetBuilder::from_uri(&uri)
                                .with_version(d2)
                                .load()
                                .await?;
                            cold_d2.validate().await?;
                            chain_counts.push(("smaller", cold_d2.count_rows(None).await?));
                        } else if d2 > d1 && !saw_larger {
                            saw_larger = true;
                            let cold_d2 = DatasetBuilder::from_uri(&uri)
                                .with_version(d2)
                                .load()
                                .await?;
                            cold_d2.validate().await?;
                            chain_counts.push(("larger", cold_d2.count_rows(None).await?));
                        }
                        if saw_smaller && saw_larger {
                            break;
                        }
                    }
                    assert!(
                        saw_smaller && saw_larger,
                        "expected both D2 < D1 and D2 > D1"
                    );
                    chain_counts.sort_by_key(|(k, _)| *k);

                    Ok(format!(
                        "latest=[{}] d1=[{}] restore=[{}] chain={chain_counts:?}",
                        ids(&cold_latest, None).await,
                        ids(&cold_d1, None).await,
                        ids(&cold_restore, None).await,
                    ))
                }
            );

            different += report(stable, &out);
        }
    }
    assert_eq!(different, 0, "Detached commits differ between Flat and LSM");
}

#[tokio::test(flavor = "multi_thread")]
async fn id_migrations_and_full_inventory_update_config_match_flat() {
    use std::collections::HashMap;

    use lance::dataset::CommitBuilder;
    use lance::dataset::transaction::Transaction;
    use lance_table::format::ClusteringDefinition;
    use lance_table::transaction::RANGE_SEGMENTS_CONFIG_KEY;

    let mut different = 0;
    for external in [false, true] {
        let dir = TempStrDir::default();
        let flat = format!("{}/flat.lance", dir.as_str());
        let lsm = format!("{}/lsm.lance", dir.as_str());
        let lsm_cfg = external.then(|| LsmConfig {
            inline_micro_table_bytes: 0,
            ..Default::default()
        });
        build_with_lsm_config(&flat, false, false, None).await;
        build_with_lsm_config(&lsm, false, true, lsm_cfg).await;

        let mut out: Vec<(String, String, String)> = vec![];
        let mode = if external { "external" } else { "inline" };

        op!(
            out,
            flat,
            lsm,
            format!(
                "{mode} migrate_to_stable_row_ids + range_segments + non_reusable_field_ids + clustering"
            ),
            |ds| {
                let uri = ds.uri().to_string();
                let was_lsm = ds.manifest().is_lsm();

                // 1. Drop indexes (required before stable-row-id migration), then migrate.
                for idx_name in ["id_btree", "price_zone", "note_fts", "vec_idx"] {
                    ds.drop_index(idx_name).await?;
                }
                ds.migrate_to_stable_row_ids().await?;
                assert_eq!(ds.manifest().is_lsm(), was_lsm);
                assert!(ds.manifest().uses_stable_row_ids());

                // 2. Enable lance.row_ids.range_segments.
                ds.update_config([(RANGE_SEGMENTS_CONFIG_KEY, "true")])
                    .await?;
                assert_eq!(ds.manifest().is_lsm(), was_lsm);

                // 3. Allocate clustering definition on unactivated table (auto-activates non-reusable field IDs).
                let id_fid = ds.schema().field("id").unwrap().id;
                let def = ClusteringDefinition {
                    id: 1,
                    columns: vec![id_fid],
                    provider: "org.example.cluster".to_string(),
                    version: 1,
                };
                let v = ds.version().version;
                let ds = CommitBuilder::new(Arc::new(ds))
                    .with_clustering_definitions(vec![def])
                    .execute(Transaction::new(
                        v,
                        Operation::UpdateConfig {
                            config_updates: None,
                            table_metadata_updates: None,
                            schema_metadata_updates: None,
                            field_metadata_updates: HashMap::new(),
                        },
                        None,
                    ))
                    .await?;
                assert_eq!(ds.manifest().is_lsm(), was_lsm);
                assert!(ds.manifest().uses_non_reusable_field_ids());

                // 4. Remove unreferenced clustering definition.
                let v = ds.version().version;
                let ds = CommitBuilder::new(Arc::new(ds))
                    .with_clustering_definitions(Vec::new())
                    .execute(Transaction::new(
                        v,
                        Operation::UpdateConfig {
                            config_updates: None,
                            table_metadata_updates: None,
                            schema_metadata_updates: None,
                            field_metadata_updates: HashMap::new(),
                        },
                        None,
                    ))
                    .await?;
                assert_eq!(ds.manifest().is_lsm(), was_lsm);

                // 5. Append after migrations and validate cold reopen + take_rows.
                write(&uri, 800, 8, WriteMode::Append, true).await;
                let cold = Dataset::open(&uri).await?;
                cold.validate().await?;
                let taken = cold
                    .take_rows(
                        &[0, 5],
                        ProjectionRequest::from_columns(["id"], cold.schema()),
                    )
                    .await?;
                Ok(format!(
                    "srid={} nrfi={} range={:?} clustering={} taken={} rows=[{}]",
                    cold.manifest().uses_stable_row_ids(),
                    cold.manifest().uses_non_reusable_field_ids(),
                    cold.manifest().config.get(RANGE_SEGMENTS_CONFIG_KEY),
                    cold.manifest().clustering.len(),
                    taken.num_rows(),
                    ids(&cold, None).await,
                ))
            }
        );

        op!(
            out,
            flat,
            lsm,
            format!("{mode} migrate_to_non_reusable_field_ids"),
            |ds| {
                let uri = ds.uri().to_string();
                let was_lsm = ds.manifest().is_lsm();
                ds.migrate_to_non_reusable_field_ids().await?;
                assert_eq!(ds.manifest().is_lsm(), was_lsm);
                let cold = Dataset::open(&uri).await?;
                cold.validate().await?;
                Ok(format!(
                    "nrfi={} max_fid={:?} rows=[{}]",
                    cold.manifest().uses_non_reusable_field_ids(),
                    cold.manifest().max_allocated_field_id,
                    ids(&cold, None).await,
                ))
            }
        );

        different += report(false, &out);
    }
    assert_eq!(
        different, 0,
        "ID migrations / full-inventory UpdateConfig differ between Flat and LSM"
    );
}
