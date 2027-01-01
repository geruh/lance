// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end Flat vs Manifest LSM parity suite covering:
//! 1. Queries, filters, ordering, scalar/vector/covering-FTS indexes, stats, mutations,
//!    schema evolution, and compaction (for both default and stable row IDs)
//! 2. `versions()` summary parity across full lifecycle with 0 `_meta/` reads
//! 3. Blob v1 -> v2 migration parity via `CommitPlan::FullRewrite`
//! 4. Missing `file_size_bytes` upgrade and `Operation::Merge` parity
//! 5. Physical `Transaction` replay and conflict-retry parity

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
use arrow_array::{
    FixedSizeListArray, Float32Array, Int32Array, LargeBinaryArray, RecordBatch,
    RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use datafusion::prelude::{col, lit};
use futures::stream::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::fragment::FileFragment;
use lance::dataset::optimize::{CompactionOptions, compact_files};
use lance::dataset::scanner::ColumnOrdering;
use lance::dataset::statistics::DatasetStatisticsExt;
use lance::dataset::transaction::{Operation, Transaction};
use lance::dataset::write::merge_insert::{
    MergeInsertBuilder, WhenMatched, WhenNotMatched, WhenNotMatchedBySource,
};
use lance::dataset::write::update::UpdateBuilder;
use lance::dataset::{CommitBuilder, NewColumnTransform, WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance::session::Session;
use lance_arrow::FixedSizeListArrayExt;
use lance_core::datatypes::BlobHandling;
use lance_core::{ROW_ID, ROW_LAST_UPDATED_AT_VERSION};
use lance_file::version::LanceFileVersion;
use lance_index::IndexType;
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{
    BuiltinIndexType, FullTextSearchQuery, InvertedIndexParams, ScalarIndexParams,
};
use lance_io::storage::{BackendWrapper, Storage, StorageBackend, StorageParams};
use lance_io::utils::testing::{ProxyBackend, ProxyBackendPolicy};
use lance_linalg::distance::MetricType;
use lance_table::format::LsmDomain;
use lance_table::format::overlay::TOMBSTONE_FIELD_ID;
use lance_table::format::pb::{fragment_delta_action::Action, fragment_l0_entry::Payload};
use lance_table::io::commit::{ManifestNamingScheme, write_manifest_file_to_path};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig, cutover_flat_to_lsm};
use rstest::rstest;

const DIM: usize = 4;

fn parity_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("tag", DataType::Utf8, false),
        ArrowField::new("bucket", DataType::Int32, false),
        ArrowField::new("text", DataType::Utf8, false),
        ArrowField::new(
            "vec",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, true)),
                DIM as i32,
            ),
            false,
        ),
    ]))
}

fn make_parity_batch(start: i32, count: usize) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count as i32).collect();
    let tags: Vec<String> = ids.iter().map(|i| format!("tag-{}", i % 5)).collect();
    let buckets: Vec<i32> = ids.iter().map(|i| i % 7).collect();
    let texts: Vec<String> = ids
        .iter()
        .map(|i| {
            if i % 3 == 0 {
                format!("lance photon row {i}")
            } else {
                format!("lance alpha row {i}")
            }
        })
        .collect();
    let mut vec_vals = Vec::with_capacity(count * DIM);
    for &id in &ids {
        for d in 0..DIM {
            vec_vals.push(((id as f32) * 0.1) + (d as f32) * 0.25);
        }
    }
    let vec_arr =
        FixedSizeListArray::try_new_from_values(Float32Array::from(vec_vals), DIM as i32).unwrap();
    RecordBatch::try_new(
        parity_schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(tags)),
            Arc::new(Int32Array::from(buckets)),
            Arc::new(StringArray::from(texts)),
            Arc::new(vec_arr),
        ],
    )
    .unwrap()
}

fn simple_schema() -> Arc<ArrowSchema> {
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("label", DataType::Utf8, false),
    ]))
}

fn make_simple_batch(start: i32, count: usize) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count as i32).collect();
    let labels: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
    RecordBatch::try_new(
        simple_schema(),
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .unwrap()
}

fn external_lsm_config() -> LsmConfig {
    LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }
}

fn full_drain_config() -> LsmConfig {
    LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..external_lsm_config()
    }
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(Session::default()))
        .load()
        .await
        .unwrap()
}

async fn collect_id_tag_rows(ds: &Dataset) -> Vec<(i32, String)> {
    let batches: Vec<RecordBatch> = ds
        .scan()
        .project(&["id", "tag"])
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let ids = b.column(0).as_primitive::<Int32Type>().values();
        let tags = b.column(1).as_string::<i32>();
        for i in 0..b.num_rows() {
            rows.push((ids[i], tags.value(i).to_string()));
        }
    }
    rows.sort();
    rows
}

async fn collect_id_label_rows(ds: &Dataset) -> Vec<(i32, String)> {
    let batches: Vec<RecordBatch> = ds
        .scan()
        .project(&["id", "label"])
        .unwrap()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let mut rows = Vec::new();
    for b in &batches {
        let ids = b.column(0).as_primitive::<Int32Type>().values();
        let labels = b.column(1).as_string::<i32>();
        for i in 0..b.num_rows() {
            rows.push((ids[i], labels.value(i).to_string()));
        }
    }
    rows.sort();
    rows
}

fn collect_ids_from_batch(batch: &RecordBatch) -> Vec<i32> {
    batch
        .column_by_name("id")
        .unwrap()
        .as_primitive::<Int32Type>()
        .values()
        .to_vec()
}

// 1. Core Flat vs LSM parity across queries, scalar/vector/covering-FTS indexes, stats,
//    updates, deletes, merge-insert, schema evolution, and compaction.
#[rstest]
#[case::default_row_ids(false)]
#[case::stable_row_ids(true)]
#[tokio::test]
async fn lsm_matches_flat_across_queries_indexes_and_mutations(#[case] stable_row_ids: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let flat_uri = tmp.path().join("flat").to_string_lossy().to_string();
    let lsm_uri = tmp.path().join("lsm").to_string_lossy().to_string();

    let params = WriteParams {
        max_rows_per_file: 8,
        enable_stable_row_ids: stable_row_ids,
        ..Default::default()
    };
    let init_batch = make_parity_batch(0, 48);
    let mut flat = Dataset::write(
        RecordBatchIterator::new(vec![Ok(init_batch.clone())], parity_schema()),
        &flat_uri,
        Some(params.clone()),
    )
    .await
    .unwrap();
    let mut lsm = Dataset::write(
        RecordBatchIterator::new(vec![Ok(init_batch)], parity_schema()),
        &lsm_uri,
        Some(params.clone()),
    )
    .await
    .unwrap();
    lsm.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await
        .unwrap();
    assert!(lsm.is_manifest_lsm());

    // Build BTree, ZoneMap, Vector IVF_FLAT, and first covering FTS index on both tables.
    let fts_covering_params =
        InvertedIndexParams::default().with_covering_columns(vec!["id".into()]);
    let ivf_params = VectorIndexParams::ivf_flat(2, MetricType::L2);
    for ds in [&mut flat, &mut lsm] {
        ds.create_index(
            &["tag"],
            IndexType::BTree,
            Some("tag_btree".into()),
            &ScalarIndexParams::default(),
            false,
        )
        .await
        .unwrap();
        ds.create_index(
            &["bucket"],
            IndexType::Scalar,
            Some("bucket_zm".into()),
            &ScalarIndexParams::for_builtin(BuiltinIndexType::ZoneMap),
            false,
        )
        .await
        .unwrap();
        ds.create_index(
            &["vec"],
            IndexType::Vector,
            Some("vec_ivf".into()),
            &ivf_params,
            false,
        )
        .await
        .unwrap();
        ds.create_index(
            &["text"],
            IndexType::Inverted,
            Some("text_fts_covered".into()),
            &fts_covering_params,
            false,
        )
        .await
        .unwrap();
    }

    // Verify covering index metadata & cold search parity (scans, filters, ordering, vector, covered FTS).
    let flat_cold = open_cold(&flat_uri).await;
    let lsm_cold = open_cold(&lsm_uri).await;
    assert_eq!(
        lsm_cold.load_indices().await.unwrap().len(),
        flat_cold.load_indices().await.unwrap().len()
    );
    assert_eq!(
        lsm_cold
            .count_rows(Some("bucket = 3".into()))
            .await
            .unwrap(),
        flat_cold
            .count_rows(Some("bucket = 3".into()))
            .await
            .unwrap()
    );

    let flat_ordered = flat_cold
        .scan()
        .project(&["id", "tag"])
        .unwrap()
        .filter("bucket >= 2 AND bucket <= 4")
        .unwrap()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".into())]))
        .unwrap()
        .limit(Some(10), Some(2))
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let lsm_ordered = lsm_cold
        .scan()
        .project(&["id", "tag"])
        .unwrap()
        .filter("bucket >= 2 AND bucket <= 4")
        .unwrap()
        .order_by(Some(vec![ColumnOrdering::asc_nulls_last("id".into())]))
        .unwrap()
        .limit(Some(10), Some(2))
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(lsm_ordered, flat_ordered);

    // Covered FTS search projecting only the covered `id` column.
    let mut flat_fts_ids = collect_ids_from_batch(
        &flat_cold
            .scan()
            .project(&["id"])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("photon".into()))
            .unwrap()
            .try_into_batch()
            .await
            .unwrap(),
    );
    let mut lsm_fts_ids = collect_ids_from_batch(
        &lsm_cold
            .scan()
            .project(&["id"])
            .unwrap()
            .full_text_search(FullTextSearchQuery::new("photon".into()))
            .unwrap()
            .try_into_batch()
            .await
            .unwrap(),
    );
    flat_fts_ids.sort_unstable();
    lsm_fts_ids.sort_unstable();
    assert!(!lsm_fts_ids.is_empty());
    assert_eq!(lsm_fts_ids, flat_fts_ids);

    // Vector search parity.
    let query = Float32Array::from(vec![1.0f32, 1.25, 1.5, 1.75]);
    let flat_vec = flat_cold
        .scan()
        .project(&["id"])
        .unwrap()
        .nearest("vec", &query, 6)
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let lsm_vec = lsm_cold
        .scan()
        .project(&["id"])
        .unwrap()
        .nearest("vec", &query, 6)
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(
        collect_ids_from_batch(&lsm_vec),
        collect_ids_from_batch(&flat_vec)
    );

    // Append -> partial index stats parity -> optimize_indices.
    let extra = make_parity_batch(48, 12);
    for (ds, uri) in [(&mut flat, &flat_uri), (&mut lsm, &lsm_uri)] {
        *ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(extra.clone())], parity_schema()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                ..params.clone()
            }),
        )
        .await
        .unwrap();
    }
    for idx_name in ["tag_btree", "bucket_zm", "vec_ivf", "text_fts_covered"] {
        let flat_stat: serde_json::Value =
            serde_json::from_str(&flat.index_statistics(idx_name).await.unwrap()).unwrap();
        let lsm_stat: serde_json::Value =
            serde_json::from_str(&lsm.index_statistics(idx_name).await.unwrap()).unwrap();
        for key in [
            "num_indexed_rows",
            "num_unindexed_rows",
            "num_indexed_fragments",
            "num_unindexed_fragments",
        ] {
            assert_eq!(
                lsm_stat.get(key),
                flat_stat.get(key),
                "index={idx_name} key={key}"
            );
        }
    }
    for ds in [&mut flat, &mut lsm] {
        ds.optimize_indices(&OptimizeOptions::default())
            .await
            .unwrap();
    }

    // Update, Delete, MergeInsert, Add/Drop column, and Compaction on both tables.
    for ds in [&mut flat, &mut lsm] {
        let updated = UpdateBuilder::new(Arc::new(ds.clone()))
            .update_where("id = 2 OR id = 15")
            .unwrap()
            .set("tag", "'updated'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        *ds = (*updated.new_dataset).clone();

        ds.delete("id IN (5, 6, 7) OR (id >= 40 AND id < 48)")
            .await
            .unwrap();

        let src_batch = make_parity_batch(58, 6);
        let mut builder =
            MergeInsertBuilder::try_new(Arc::new(ds.clone()), vec!["id".into()]).unwrap();
        builder
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .when_not_matched_by_source(WhenNotMatchedBySource::DeleteIf(col("id").eq(lit(0))));
        let job = builder.try_build().unwrap();
        let (merged, _) = job
            .execute_reader(Box::new(RecordBatchIterator::new(
                vec![Ok(src_batch)],
                parity_schema(),
            )))
            .await
            .unwrap();
        *ds = (*merged).clone();

        ds.add_columns(
            NewColumnTransform::SqlExpressions(vec![("double_id".into(), "id * 2".into())]),
            None,
            None,
        )
        .await
        .unwrap();
        ds.drop_columns(&["double_id"]).await.unwrap();

        let opts = CompactionOptions {
            target_rows_per_fragment: 32,
            materialize_deletions: true,
            materialize_deletions_threshold: 0.0,
            ..Default::default()
        };
        compact_files(ds, opts, None).await.unwrap();
    }

    let _ = lsm
        .compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
        .await
        .unwrap();
    let _ = lsm
        .compact_metadata(LsmDomain::Idx, Some(full_drain_config()))
        .await
        .unwrap();

    let flat_final = open_cold(&flat_uri).await;
    let lsm_final = open_cold(&lsm_uri).await;
    assert!(lsm_final.is_manifest_lsm());
    assert_eq!(
        collect_id_tag_rows(&lsm_final).await,
        collect_id_tag_rows(&flat_final).await
    );
    assert_eq!(
        lsm_final.count_rows(None).await.unwrap(),
        flat_final.count_rows(None).await.unwrap()
    );
    assert_eq!(
        lsm_final.count_deleted_rows().await.unwrap(),
        flat_final.count_deleted_rows().await.unwrap()
    );

    let flat_stats = Arc::new(flat_final).calculate_data_stats().await.unwrap();
    let lsm_stats = Arc::new(lsm_final).calculate_data_stats().await.unwrap();
    let flat_fields: Vec<(u32, u64)> = flat_stats
        .fields
        .iter()
        .map(|f| (f.id, f.bytes_on_disk))
        .collect();
    let lsm_fields: Vec<(u32, u64)> = lsm_stats
        .fields
        .iter()
        .map(|f| (f.id, f.bytes_on_disk))
        .collect();
    assert_eq!(lsm_fields, flat_fields);
}

// 2. `versions()` summary parity across create/append/update/delete/compact/restore/overwrite
//    with 0 `_meta/` reads on cold LSM.
#[tokio::test]
async fn lsm_versions_summary_matches_flat_with_zero_meta_reads() {
    #[derive(Debug)]
    struct MetaReadRecorder(Arc<Mutex<Vec<String>>>);

    impl BackendWrapper for MetaReadRecorder {
        fn wrap(
            &self,
            _store_prefix: &str,
            original: Arc<dyn StorageBackend>,
        ) -> Arc<dyn StorageBackend> {
            let reads = Arc::clone(&self.0);
            let mut policy = ProxyBackendPolicy::new();
            policy.set_before_policy(
                "record_meta_reads",
                Arc::new(move |method, location| {
                    if matches!(method, "get_opts" | "get_ranges")
                        && location.as_ref().contains("_meta/")
                    {
                        reads.lock().unwrap().push(location.to_string());
                    }
                    Ok(())
                }),
            );
            Arc::new(ProxyBackend::new(original, Arc::new(Mutex::new(policy))))
        }
    }

    let tmp = tempfile::tempdir().unwrap();
    let flat_uri = tmp.path().join("flat").to_string_lossy().to_string();
    let lsm_uri = tmp.path().join("lsm").to_string_lossy().to_string();

    let base_params = WriteParams {
        enable_stable_row_ids: true,
        max_rows_per_file: 4,
        ..Default::default()
    };
    let mut flat = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_simple_batch(0, 12))], simple_schema()),
        &flat_uri,
        Some(base_params.clone()),
    )
    .await
    .unwrap();
    let mut lsm = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_simple_batch(0, 12))], simple_schema()),
        &lsm_uri,
        Some(base_params.clone()),
    )
    .await
    .unwrap();
    lsm.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await
        .unwrap();

    let mut pairs: Vec<(u64, u64, &str)> = vec![(flat.version_id(), lsm.version_id(), "create")];

    for (ds, uri) in [(&mut flat, &flat_uri), (&mut lsm, &lsm_uri)] {
        *ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_simple_batch(12, 8))], simple_schema()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                ..base_params.clone()
            }),
        )
        .await
        .unwrap();
    }
    pairs.push((flat.version_id(), lsm.version_id(), "append"));

    for ds in [&mut flat, &mut lsm] {
        let res = UpdateBuilder::new(Arc::new(ds.clone()))
            .update_where("id = 1 OR id = 5")
            .unwrap()
            .set("label", "'updated'")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        *ds = (*res.new_dataset).clone();
    }
    pairs.push((flat.version_id(), lsm.version_id(), "update"));

    for ds in [&mut flat, &mut lsm] {
        ds.delete("id = 2 OR (id >= 8 AND id < 12)").await.unwrap();
    }
    pairs.push((flat.version_id(), lsm.version_id(), "delete"));
    let flat_after_delete_v = flat.version_id();
    let lsm_after_delete_v = lsm.version_id();

    for ds in [&mut flat, &mut lsm] {
        let opts = CompactionOptions {
            target_rows_per_fragment: 1024,
            materialize_deletions: true,
            materialize_deletions_threshold: 0.0,
            ..Default::default()
        };
        compact_files(ds, opts, None).await.unwrap();
    }
    let lsm_before_meta_compact_v = lsm.version_id();
    pairs.push((flat.version_id(), lsm_before_meta_compact_v, "data_compact"));

    assert!(
        lsm.compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
            .await
            .unwrap()
    );
    let lsm_after_meta_compact_v = lsm.version_id();
    pairs.push((flat.version_id(), lsm_after_meta_compact_v, "meta_compact"));

    flat = flat.checkout_version(flat_after_delete_v).await.unwrap();
    flat.restore().await.unwrap();
    lsm = lsm.checkout_version(lsm_after_delete_v).await.unwrap();
    lsm.restore().await.unwrap();
    pairs.push((flat.version_id(), lsm.version_id(), "restore"));

    for (ds, uri) in [(&mut flat, &flat_uri), (&mut lsm, &lsm_uri)] {
        *ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_simple_batch(100, 6))], simple_schema()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Overwrite,
                ..base_params.clone()
            }),
        )
        .await
        .unwrap();
    }
    pairs.push((flat.version_id(), lsm.version_id(), "overwrite"));

    let flat_versions: BTreeMap<u64, BTreeMap<String, String>> = flat
        .versions()
        .await
        .unwrap()
        .into_iter()
        .map(|v| (v.version, v.metadata))
        .collect();

    let meta_reads = Arc::new(Mutex::new(Vec::new()));
    let counted_lsm = DatasetBuilder::from_uri(&lsm_uri)
        .with_session(Arc::new(Session::default()))
        .with_store_params(StorageParams {
            backend_wrappers: vec![Arc::new(MetaReadRecorder(Arc::clone(&meta_reads)))],
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    meta_reads.lock().unwrap().clear();

    let lsm_versions_vec = counted_lsm.versions().await.unwrap();
    assert!(
        meta_reads.lock().unwrap().is_empty(),
        "versions() on Manifest LSM must perform 0 _meta/ reads, got {:?}",
        meta_reads.lock().unwrap()
    );
    let lsm_versions: BTreeMap<u64, BTreeMap<String, String>> = lsm_versions_vec
        .into_iter()
        .map(|v| (v.version, v.metadata))
        .collect();

    for (flat_v, lsm_v, stage) in &pairs {
        let flat_meta = &flat_versions[flat_v];
        let lsm_meta = &lsm_versions[lsm_v];
        for key in [
            "total_fragments",
            "total_data_files",
            "total_files_size",
            "total_deletion_files",
            "total_data_file_rows",
            "total_deletion_file_rows",
            "total_rows",
        ] {
            assert_eq!(
                lsm_meta.get(key),
                flat_meta.get(key),
                "stage={stage} key={key} flat={flat_meta:?} lsm={lsm_meta:?}"
            );
        }
        assert!(lsm_meta["total_files_size"].parse::<u64>().unwrap() > 0);
    }
    assert_eq!(
        lsm_versions[&lsm_before_meta_compact_v],
        lsm_versions[&lsm_after_meta_compact_v]
    );
}

// 3. Blob v1 -> v2 migration parity between Flat and Manifest LSM via `CommitPlan::FullRewrite`.
#[tokio::test]
async fn lsm_blob_v1_to_v2_migration_matches_flat() {
    let tmp = tempfile::tempdir().unwrap();
    let flat_uri = tmp.path().join("flat_blob").to_string_lossy().to_string();
    let lsm_uri = tmp.path().join("lsm_blob").to_string_lossy().to_string();

    let mut blob_field = ArrowField::new("blob", DataType::LargeBinary, true);
    blob_field.set_metadata(std::collections::HashMap::from([(
        lance_arrow::BLOB_META_KEY.to_string(),
        "true".to_string(),
    )]));
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        blob_field,
    ]));

    let old_values: Vec<Option<&[u8]>> =
        vec![Some(b"legacy blob zero"), None, Some(b"legacy blob two")];
    let old_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![0, 1, 2])),
            Arc::new(LargeBinaryArray::from(old_values.clone())),
        ],
    )
    .unwrap();
    let new_values: Vec<Option<&[u8]>> = vec![
        Some(b"v2 packed blob"),
        Some(b"v2 dedicated blob bytes"),
        None,
    ];
    let new_batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(Int32Array::from(vec![3, 4, 5])),
            Arc::new(LargeBinaryArray::from(new_values.clone())),
        ],
    )
    .unwrap();

    let v1_params = WriteParams {
        data_storage_version: Some(LanceFileVersion::V2_1),
        ..Default::default()
    };
    let flat_v1 = Dataset::write(
        RecordBatchIterator::new(vec![Ok(old_batch.clone())], Arc::clone(&schema)),
        &flat_uri,
        Some(v1_params.clone()),
    )
    .await
    .unwrap();
    let mut lsm_v1 = Dataset::write(
        RecordBatchIterator::new(vec![Ok(old_batch)], Arc::clone(&schema)),
        &lsm_uri,
        Some(v1_params),
    )
    .await
    .unwrap();
    assert!(!flat_v1.schema().field("blob").unwrap().is_blob_v2());
    assert!(!lsm_v1.schema().field("blob").unwrap().is_blob_v2());
    lsm_v1
        .upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await
        .unwrap();

    let v2_append = WriteParams {
        mode: WriteMode::Append,
        data_storage_version: Some(LanceFileVersion::V2_2),
        ..Default::default()
    };
    let flat_v2 = Dataset::write(
        RecordBatchIterator::new(vec![Ok(new_batch.clone())], Arc::clone(&schema)),
        &flat_uri,
        Some(v2_append.clone()),
    )
    .await
    .unwrap();
    let lsm_v2 = Dataset::write(
        RecordBatchIterator::new(vec![Ok(new_batch)], schema),
        &lsm_uri,
        Some(v2_append),
    )
    .await
    .unwrap();
    assert!(flat_v2.schema().field("blob").unwrap().is_blob_v2());
    assert!(lsm_v2.is_manifest_lsm());
    assert!(lsm_v2.schema().field("blob").unwrap().is_blob_v2());

    let flat_cold = open_cold(&flat_uri).await;
    let lsm_cold = open_cold(&lsm_uri).await;
    flat_cold.validate().await.unwrap();
    lsm_cold.validate().await.unwrap();

    let mut flat_scanner = flat_cold.scan();
    flat_scanner.blob_handling(BlobHandling::AllBinary);
    let flat_out = flat_scanner.try_into_batch().await.unwrap();

    let mut lsm_scanner = lsm_cold.scan();
    lsm_scanner.blob_handling(BlobHandling::AllBinary);
    let lsm_out = lsm_scanner.try_into_batch().await.unwrap();

    assert_eq!(lsm_out, flat_out);
    let expected: Vec<Option<&[u8]>> = old_values.into_iter().chain(new_values).collect();
    let actual: Vec<Option<&[u8]>> = lsm_out["blob"].as_binary::<i64>().iter().collect();
    assert_eq!(actual, expected);
}

// 4. Missing `file_size_bytes` on upgrade (raw cutover rejects, upgrade populates)
//    and `Operation::Merge` (`CommitPlan::Schema` size lookup) matching Flat `versions()`.
#[tokio::test]
async fn lsm_upgrade_and_merge_populate_missing_data_file_sizes() {
    let tmp = tempfile::tempdir().unwrap();

    // Part A: stripped file_size_bytes on flat manifest with known physical_rows.
    let unsized_uri = tmp.path().join("unsized").to_string_lossy().to_string();
    let ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_simple_batch(0, 12))], simple_schema()),
        &unsized_uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let expected_summary = ds.manifest().summary();
    assert!(expected_summary.total_files_size > 0);

    let mut stripped = ds.manifest().clone();
    for frag in Arc::make_mut(&mut stripped.fragments) {
        assert!(frag.physical_rows.is_some());
        for file in &mut frag.files {
            file.file_size_bytes = Default::default();
        }
    }
    let (store, base) = Storage::from_uri(&unsized_uri).await.unwrap();
    let mpath = ManifestNamingScheme::V2.manifest_path(&base, stripped.version);
    write_manifest_file_to_path(&store, &mut stripped, None, &mpath, None)
        .await
        .unwrap();

    // Raw cutover rejects missing file_size_bytes.
    let err = cutover_flat_to_lsm(
        &store,
        &base,
        &stripped,
        &[],
        stripped.version + 1,
        stripped.timestamp_nanos + 1,
        &external_lsm_config(),
    )
    .await
    .unwrap_err();
    assert!(err.to_string().contains("file_size_bytes"), "{err}");

    // upgrade_manifest_to_lsm resolves exact on-disk sizes.
    let mut reopened = open_cold(&unsized_uri).await;
    reopened
        .upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await
        .unwrap();
    assert!(reopened.is_manifest_lsm());
    let lsm_meta = reopened.manifest().manifest_lsm.as_ref().unwrap();
    assert_eq!(
        lsm_meta.total_data_file_bytes,
        expected_summary.total_files_size
    );
    assert!(
        reopened
            .load_all_fragments()
            .await
            .unwrap()
            .iter()
            .all(|f| f.files.iter().all(|df| df.file_size_bytes.get().is_some()))
    );

    // Part B: Operation::Merge with stripped file_size_bytes matches Flat on data and versions().
    let flat_uri = tmp.path().join("flat_merge").to_string_lossy().to_string();
    let lsm_uri = tmp.path().join("lsm_merge").to_string_lossy().to_string();
    let flat = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_simple_batch(0, 8))], simple_schema()),
        &flat_uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let mut lsm = Dataset::write(
        RecordBatchIterator::new(vec![Ok(make_simple_batch(0, 8))], simple_schema()),
        &lsm_uri,
        Some(WriteParams {
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    lsm.upgrade_manifest_to_lsm(Some(external_lsm_config()))
        .await
        .unwrap();

    let extra_schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("score", DataType::Int64, false),
    ]));
    let run_unsized_merge = |ds: Dataset| {
        let extra_schema = Arc::clone(&extra_schema);
        async move {
            let initial_bytes = ds.manifest().summary().total_files_size;
            let frags = ds.load_all_fragments().await.unwrap();
            let mut merged_frags = Vec::with_capacity(frags.len());
            let mut merged_schema = None;
            let mut expected_added_bytes = 0u64;
            for (idx, frag) in frags.iter().enumerate() {
                let start = (idx as i32) * 4;
                let extra = RecordBatch::try_new(
                    Arc::clone(&extra_schema),
                    vec![
                        Arc::new(Int32Array::from((start..start + 4).collect::<Vec<_>>())),
                        Arc::new(arrow_array::Int64Array::from(
                            (start..start + 4)
                                .map(|i| i64::from(i) * 10)
                                .collect::<Vec<_>>(),
                        )),
                    ],
                )
                .unwrap();
                let reader = RecordBatchIterator::new(vec![Ok(extra)], Arc::clone(&extra_schema));
                let mut file_frag = FileFragment::new(Arc::new(ds.clone()), frag.clone());
                let (mut updated_frag, new_schema) =
                    file_frag.merge_columns(reader, "id", "id").await.unwrap();
                let new_file = updated_frag.files.last_mut().unwrap();
                expected_added_bytes += new_file.file_size_bytes.get().unwrap().get();
                new_file.file_size_bytes = Default::default();
                merged_schema = Some(new_schema);
                merged_frags.push(updated_frag);
            }
            let tx = Transaction::new(
                ds.version_id(),
                Operation::Merge {
                    fragments: merged_frags,
                    schema: merged_schema.unwrap(),
                    preserves_nullability: true,
                },
                None,
            );
            let committed = CommitBuilder::new(Arc::new(ds)).execute(tx).await.unwrap();
            assert_eq!(
                committed.manifest().summary().total_files_size,
                initial_bytes + expected_added_bytes
            );
            committed
        }
    };

    let flat_merged = run_unsized_merge(flat).await;
    let lsm_merged = run_unsized_merge(lsm).await;
    let flat_v = flat_merged.versions().await.unwrap().pop().unwrap();
    let lsm_v = lsm_merged.versions().await.unwrap().pop().unwrap();
    assert_eq!(lsm_v.metadata, flat_v.metadata);

    let flat_batch = open_cold(&flat_uri)
        .await
        .scan()
        .try_into_batch()
        .await
        .unwrap();
    let lsm_batch = open_cold(&lsm_uri)
        .await
        .scan()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(
        lsm_batch
            .column_by_name("score")
            .unwrap()
            .as_primitive::<Int64Type>()
            .values(),
        flat_batch
            .column_by_name("score")
            .unwrap()
            .as_primitive::<Int64Type>()
            .values()
    );
}

// 5. Replaying identical physical transactions (Append, Delete, DataReplacement over concurrent
//    append/delete rebase) on Flat and LSM produces identical snapshots.
#[tokio::test]
async fn lsm_transaction_replay_matches_flat() {
    let tmp = tempfile::tempdir().unwrap();
    let flat_uri = tmp.path().join("flat_tx").to_string_lossy().to_string();
    let lsm_uri = tmp.path().join("lsm_tx").to_string_lossy().to_string();

    let run_replay = |uri: String, lsm: bool| async move {
        let mut ds = Dataset::write(
            RecordBatchIterator::new(vec![Ok(make_simple_batch(0, 6))], simple_schema()),
            &uri,
            Some(WriteParams {
                max_rows_per_file: 3,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        if lsm {
            ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
                .await
                .unwrap();
        }
        let base = open_cold(&uri).await;

        // Stage a DataReplacement for fragment 0 against `base`.
        let frag0 = base.load_fragment(0).await.unwrap().unwrap().into_owned();
        let new_labels = RecordBatch::try_new(
            Arc::new(ArrowSchema::new(vec![ArrowField::new(
                "label",
                DataType::Utf8,
                false,
            )])),
            vec![Arc::new(StringArray::from(vec![
                "replaced-0",
                "replaced-1",
                "replaced-2",
            ]))],
        )
        .unwrap();
        let replacement = FileFragment::new(Arc::new(base.clone()), frag0)
            .write_columns(
                futures::stream::iter([Ok(new_labels)]),
                &base.schema().project(&["label"]).unwrap(),
            )
            .await
            .unwrap();

        // Concurrently append fragment 2 and delete row 0 + whole fragment 1.
        let mut concurrent = open_cold(&uri).await;
        let append_frag = FileFragment::create(
            &uri,
            0,
            RecordBatchIterator::new(vec![Ok(make_simple_batch(6, 3))], simple_schema()),
            None,
        )
        .await
        .unwrap();
        let concurrent_read_version = concurrent.version_id();
        concurrent = CommitBuilder::new(Arc::new(concurrent))
            .execute(Transaction::new(
                concurrent_read_version,
                Operation::Append {
                    fragments: vec![append_frag],
                },
                None,
            ))
            .await
            .unwrap();
        concurrent
            .delete("id = 0 OR id >= 3 AND id < 6")
            .await
            .unwrap();

        // Commit the stale DataReplacement on fragment 0: must rebase cleanly over append + delete!
        let _committed = CommitBuilder::new(Arc::new(base.clone()))
            .execute(Transaction::new(
                base.version_id(),
                Operation::DataReplacement {
                    replacements: vec![replacement],
                    data_change: true,
                },
                None,
            ))
            .await
            .unwrap();

        if lsm {
            let mut head = open_cold(&uri).await;
            let _ = head
                .compact_metadata(LsmDomain::Frag, Some(full_drain_config()))
                .await
                .unwrap();
        }
        open_cold(&uri).await
    };

    let flat_head = run_replay(flat_uri, false).await;
    let lsm_head = run_replay(lsm_uri, true).await;

    assert!(lsm_head.is_manifest_lsm());
    assert_eq!(lsm_head.count_fragments(), flat_head.count_fragments());
    assert_eq!(
        lsm_head.count_rows(None).await.unwrap(),
        flat_head.count_rows(None).await.unwrap()
    );
    assert_eq!(
        collect_id_label_rows(&lsm_head).await,
        collect_id_label_rows(&flat_head).await
    );
}

#[rstest]
#[case::standalone(false, "score")]
#[case::stable_standalone(true, "score")]
#[case::stable_shared(true, "id")]
#[tokio::test]
async fn lsm_patches_added_and_replaced_files(
    #[case] stable_row_ids: bool,
    #[case] column: &str,
) -> lance::Result<()> {
    let tmp = tempfile::tempdir().unwrap();
    let uri = tmp.path().to_str().unwrap();
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(make_simple_batch(0, 4))], simple_schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: 2,
            enable_stable_row_ids: stable_row_ids,
            ..Default::default()
        }),
    )
    .await?;
    ds.upgrade_manifest_to_lsm(None).await?;
    ds.add_columns(
        NewColumnTransform::SqlExpressions(vec![("score".into(), "id".into())]),
        None,
        None,
    )
    .await?;

    let added_version = ds.version_id();
    let fragment = ds.load_file_fragment(0).await?.unwrap();
    let values = arrow_array::record_batch!((column, Int32, [100, 101]))?;
    let replacement = fragment
        .write_columns(
            futures::stream::iter([Ok(values)]),
            &ds.schema().project(&[column])?,
        )
        .await?;
    let operation = Operation::DataReplacement {
        replacements: vec![replacement],
        data_change: true,
    };
    let transaction = Transaction::new(ds.version_id(), operation, None);
    CommitBuilder::new(Arc::new(ds))
        .execute(transaction)
        .await?;

    let head = open_cold(uri).await;
    assert_eq!(head.manifest().uses_stable_row_ids(), stable_row_ids);
    let lsm = head.manifest().manifest_lsm.as_ref().unwrap();
    assert_eq!(lsm.fragment_l0_tail.len(), 2);
    for (entry, count) in lsm.fragment_l0_tail.iter().zip([2, 1]) {
        let Some(Payload::InlineDelta(delta)) = &entry.payload else {
            panic!("expected an inline delta");
        };
        assert_eq!(delta.actions.len(), count);
        for action in &delta.actions {
            let Some(Action::PatchDataFiles(patch)) = &action.action else {
                panic!("expected a file patch, got {action:?}");
            };
            assert_eq!(
                patch.last_updated_at_version_sequence.is_some(),
                stable_row_ids
            );
            if column == "id" && entry.seq == head.version_id() {
                // The original file still provides label. Only its id field is masked.
                assert_eq!(patch.files.len(), 2);
                assert_eq!(patch.files[0].position, 0);
                let original = patch.files[0].file.as_ref().unwrap();
                assert_eq!(original.path, fragment.metadata().files[0].path);
                assert_eq!(original.fields, [TOMBSTONE_FIELD_ID, 1]);
                assert_eq!(patch.files[1].position, 2);
                assert_eq!(patch.files[1].file.as_ref().unwrap().fields, [0]);
            } else {
                assert_eq!(patch.files.len(), 1);
                assert_eq!(patch.files[0].position, 1);
            }
        }
    }
    let mut scan = head.scan();
    if stable_row_ids {
        scan.project(&["id", "label", "score", ROW_ID, ROW_LAST_UPDATED_AT_VERSION])?;
    }
    let batch = scan.try_into_batch().await?;
    assert_eq!(
        batch[column].as_primitive::<Int32Type>().values(),
        &[100, 101, 2, 3]
    );
    let unchanged = if column == "id" { "score" } else { "id" };
    assert_eq!(
        batch[unchanged].as_primitive::<Int32Type>().values(),
        &[0, 1, 2, 3]
    );
    assert_eq!(&batch["label"], &make_simple_batch(0, 4)["label"]);
    if stable_row_ids {
        let version = head.version_id();
        assert_eq!(
            batch[ROW_ID].as_primitive::<UInt64Type>().values(),
            &[0, 1, 2, 3]
        );
        assert_eq!(
            batch[ROW_LAST_UPDATED_AT_VERSION]
                .as_primitive::<UInt64Type>()
                .values(),
            &[version, version, added_version, added_version]
        );
    }
    Ok(())
}
