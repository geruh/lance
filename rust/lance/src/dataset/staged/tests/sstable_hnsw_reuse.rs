// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt32Type, UInt64Type};
use arrow_array::{Array, FixedSizeListArray, Float32Array, Int32Array, StringArray};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_core::ROW_ADDR;
use lance_core::utils::address::RowAddress;
use lance_core::utils::row_addr_remap::RowAddrRemap;
use lance_core::utils::tempfile::TempStrDir;
use lance_index::IndexType;
use lance_index::metrics::NoOpMetricsCollector;
use lance_index::scalar::RowAddrTranslator;
use lance_index::vector::VectorIndex;
use lance_index::vector::hnsw::HNSW;
use lance_index::vector::hnsw::builder::HnswBuildParams;
use lance_index::vector::ivf::IvfBuildParams;
use lance_index::vector::sq::ScalarQuantizer;
use lance_index::vector::sq::builder::SQBuildParams;
use lance_io::object_store::ObjectStore;
use lance_linalg::distance::DistanceType;
use lance_table::format::RowIdMeta;
use lance_table::rowids::read_row_ids;
use lance_table::transaction::action::{
    Action, AddIndexSegment, AddIndexSegmentParts, FieldRef, UserStep,
};
use uuid::Uuid;

use super::*;
use crate::DatasetBuilder;
use crate::dataset::ReadParams;
use crate::dataset::mem_wal::ShardManifestStore;
use crate::dataset::mem_wal::index::{IndexStore, MemIndexSpec};
use crate::dataset::mem_wal::memtable::MemTable;
use crate::dataset::mem_wal::memtable::flush::MemTableFlusher;
use crate::index::loading::DatasetIndexInternalExt;
use crate::index::vector::ivf::v2::IVFIndex;
use crate::index::vector::{VectorIndexParams, remap_vector_index_segment};
use crate::session::Session;

type IvfHnswSqIndex = IVFIndex<HNSW, ScalarQuantizer>;

fn pk_vector_schema(dim: usize) -> Arc<ArrowSchema> {
    let mut id_meta = HashMap::new();
    id_meta.insert(
        "lance-schema:unenforced-primary-key".to_string(),
        "true".to_string(),
    );
    Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false).with_metadata(id_meta),
        ArrowField::new("name", DataType::Utf8, true),
        ArrowField::new(
            "vector",
            DataType::FixedSizeList(
                Arc::new(ArrowField::new("item", DataType::Float32, false)),
                dim as i32,
            ),
            false,
        ),
    ]))
}

fn synthetic_vector(seed: i32, dim: usize, variant: f32) -> Vec<f32> {
    (0..dim)
        .map(|d| {
            let phase = seed as f32 * 0.13 + d as f32 * 0.37 + variant;
            (phase.sin() + 0.5 * (phase * 1.7).cos()) * 0.5 + (seed % 17) as f32 * 0.05
        })
        .collect()
}

fn build_rows_batch(
    schema: &Arc<ArrowSchema>,
    rows: &[(i32, &str, Vec<f32>)],
    dim: usize,
) -> RecordBatch {
    let ids = Int32Array::from_iter_values(rows.iter().map(|(id, _, _)| *id));
    let names = StringArray::from_iter_values(rows.iter().map(|(_, name, _)| *name));
    let mut flat = Vec::with_capacity(rows.len() * dim);
    for (_, _, vec) in rows {
        assert_eq!(vec.len(), dim);
        flat.extend_from_slice(vec);
    }
    let item_field = Arc::new(ArrowField::new("item", DataType::Float32, false));
    let fsl = FixedSizeListArray::try_new(
        item_field,
        dim as i32,
        Arc::new(Float32Array::from(flat)),
        None,
    )
    .unwrap();
    RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(ids), Arc::new(names), Arc::new(fsl)],
    )
    .unwrap()
}

async fn create_base_dataset_with_hnsw(
    uri: &str,
    dim: usize,
    num_rows: usize,
    enable_stable_row_ids: bool,
    with_index: bool,
) -> Dataset {
    let schema = pk_vector_schema(dim);
    let rows: Vec<(i32, String, Vec<f32>)> = (0..num_rows as i32)
        .map(|id| (id, format!("base_{id}"), synthetic_vector(id, dim, 0.0)))
        .collect();
    let refs: Vec<(i32, &str, Vec<f32>)> = rows
        .iter()
        .map(|(id, name, v)| (*id, name.as_str(), v.clone()))
        .collect();
    let batch = build_rows_batch(&schema, &refs, dim);

    let mut dataset = InsertBuilder::new(uri)
        .with_params(&WriteParams {
            enable_stable_row_ids,
            enable_v2_manifest_paths: true,
            max_rows_per_file: (num_rows / 2).max(1),
            ..Default::default()
        })
        .execute(vec![batch])
        .await
        .unwrap();

    if with_index {
        let params = VectorIndexParams::with_ivf_hnsw_sq_params(
            DistanceType::L2,
            IvfBuildParams::new(2),
            HnswBuildParams::default(),
            SQBuildParams::default(),
        );
        dataset
            .create_index(
                &["vector"],
                IndexType::IvfHnswSq,
                Some("vec_idx".into()),
                &params,
                true,
            )
            .await
            .unwrap();
    }
    dataset
}

struct FlushedSsTableFixture {
    _wal_dir: TempStrDir,
    sstable_root: std::path::PathBuf,
    sstable_uri: String,
    src_index_uuid: Uuid,
}

async fn flush_sstable_with_hnsw(
    dim: usize,
    batches_rows: Vec<Vec<(i32, String, Vec<f32>)>>,
) -> FlushedSsTableFixture {
    let wal_dir = TempStrDir::default();
    let base_uri = wal_dir.as_str().to_string();
    let (store, base_path) =
        ObjectStore::from_uri_and_params(Default::default(), &base_uri, &Default::default())
            .await
            .unwrap();

    let shard_id = Uuid::new_v4();
    let manifest_store = Arc::new(ShardManifestStore::new(
        store.clone(),
        &base_path,
        "",
        shard_id,
        2,
    ));
    let (epoch, _) = manifest_store.claim_epoch(0).await.unwrap();

    let schema = pk_vector_schema(dim);
    let lance_schema = lance_core::datatypes::Schema::try_from(schema.as_ref()).unwrap();
    let vec_field_id = lance_schema.field("vector").unwrap().id;
    let total_rows: usize = batches_rows.iter().map(Vec::len).sum();
    let specs = vec![MemIndexSpec::hnsw(
        "vec_idx",
        vec_field_id,
        "vector",
        DistanceType::L2,
    )];

    let mut memtable = MemTable::new(schema.clone(), 1, vec![]).unwrap();
    memtable
        .set_indexes(IndexStore::from_specs(&specs, &lance_schema, total_rows + 16, 16).unwrap());
    let mut last_frag_id = 0;
    for group in batches_rows {
        let refs: Vec<(i32, &str, Vec<f32>)> = group
            .iter()
            .map(|(id, name, v)| (*id, name.as_str(), v.clone()))
            .collect();
        let batch = build_rows_batch(&schema, &refs, dim);
        last_frag_id = memtable.insert(batch).await.unwrap();
    }

    let result = MemTableFlusher::new(
        store,
        base_path,
        base_uri.clone(),
        "",
        shard_id,
        manifest_store,
    )
    .flush_with_indexes(&memtable, epoch, &specs, 1, last_frag_id + 1)
    .await
    .unwrap();

    let rel_sstable = format!("_mem_wal/{}/{}", shard_id, result.sstable.path);
    let sstable_uri = format!("{}/{}", base_uri.trim_end_matches('/'), rel_sstable);
    let sstable_root =
        std::path::PathBuf::from(base_uri.trim_start_matches("file://")).join(&rel_sstable);
    let sstable_ds = Dataset::open(&sstable_uri).await.unwrap();
    let indices = sstable_ds.load_indices().await.unwrap();
    assert_eq!(indices.len(), 1);
    assert!(
        sstable_root
            .join("_indices")
            .join(indices[0].uuid.to_string())
            .exists()
    );

    FlushedSsTableFixture {
        _wal_dir: wal_dir,
        sstable_root,
        sstable_uri,
        src_index_uuid: indices[0].uuid,
    }
}

struct PreparedSstableCompaction {
    tx: StagedTransaction,
    merge_stats: crate::dataset::MergeStats,
    src_index_uuid: Uuid,
    remapped_uuid: Uuid,
    src_index: Arc<dyn VectorIndex>,
    row_remap: HashMap<u64, Option<u64>>,
    new_fragment_ids: Vec<u32>,
    remap_index_elapsed: std::time::Duration,
}

async fn read_fragment_dest_row_ids(
    frag: &lance_table::format::Fragment,
    uses_stable_row_ids: bool,
) -> Result<Vec<u64>> {
    let rows = frag.physical_rows.unwrap_or_default();
    if !uses_stable_row_ids {
        return Ok((0..rows)
            .map(|offset| u64::from(RowAddress::new_from_parts(frag.id as u32, offset as u32)))
            .collect());
    }
    match frag.row_id_meta.as_ref() {
        Some(RowIdMeta::Inline(bytes)) => {
            let seq = read_row_ids(bytes)?;
            Ok(seq.iter().collect())
        }
        other => Err(Error::internal(format!(
            "expected inline row_id_meta for staged fragment {}, got {other:?}",
            frag.id
        ))),
    }
}

async fn stage_compaction_reusing_sstable_hnsw(
    base_ds: &Dataset,
    sstable_uri: &str,
) -> Result<PreparedSstableCompaction> {
    let sstable_ds = Dataset::open(sstable_uri).await?;
    assert_eq!(sstable_ds.manifest.fragments.len(), 1);
    let sstable_physical_rows = sstable_ds.manifest.fragments[0]
        .physical_rows
        .expect("SSTable fragment must have physical_rows") as u64;

    // 1. Single scan of the SSTable recording pk -> physical SSTable row position.
    let raw_batches: Vec<RecordBatch> = sstable_ds
        .scan()
        .with_row_address()
        .scan_in_order(true)
        .try_into_stream()
        .await?
        .try_collect()
        .await?;

    let mut pk_to_src_pos = HashMap::new();
    let mut merge_input_batches = Vec::with_capacity(raw_batches.len());
    for batch in raw_batches {
        let pks = batch["id"].as_primitive::<Int32Type>();
        let addrs = batch[ROW_ADDR].as_primitive::<UInt64Type>();
        for row_idx in 0..batch.num_rows() {
            let pos = RowAddress::from(addrs.value(row_idx)).row_offset() as u64;
            pk_to_src_pos.insert(pks.value(row_idx), pos);
        }
        let non_addr_indices: Vec<usize> = batch
            .schema()
            .fields()
            .iter()
            .enumerate()
            .filter_map(|(idx, f)| (f.name() != ROW_ADDR).then_some(idx))
            .collect();
        merge_input_batches.push(batch.project(&non_addr_indices)?);
    }

    // 2. Execute staged MergeInsert with single-pass written-key provenance.
    let mut tx = base_ds.begin_experimental_transaction().await?;
    let merge_stats = tx
        .merge_insert(["id"])?
        .when_matched(WhenMatched::UpdateAll)
        .when_not_matched(WhenNotMatched::InsertAll)
        .capture_written_keys()
        .execute_batches(merge_input_batches)
        .await?;
    tx.changes_mut().pin_base_version();

    let (written_key_batches, new_local_refs) = tx.take_last_merge_provenance();
    let uses_stable_row_ids = tx.changes_mut().working_manifest().uses_stable_row_ids();
    let (manifest, _) = tx.changes_mut().built_manifest()?;

    let written_pks: Vec<i32> = written_key_batches
        .iter()
        .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
        .collect();

    let mut new_fragment_ids = Vec::with_capacity(new_local_refs.len());
    let mut dest_row_ids = Vec::with_capacity(written_pks.len());
    for r in &new_local_refs {
        let token = r
            .local()
            .expect("staged merge output uses local fragment refs");
        let frag_id = tx
            .changes_mut()
            .resolve_local_fragment_id(token)
            .expect("local token must resolve in working manifest");
        new_fragment_ids.push(frag_id as u32);
        let frag = manifest
            .fragments
            .iter()
            .find(|f| f.id == frag_id)
            .expect("materialized fragment must exist in built manifest");
        dest_row_ids.extend(read_fragment_dest_row_ids(frag, uses_stable_row_ids).await?);
    }
    assert_eq!(
        written_pks.len(),
        dest_row_ids.len(),
        "written PK count must match materialized destination row count"
    );

    let mut row_remap: HashMap<u64, Option<u64>> =
        (0..sstable_physical_rows).map(|pos| (pos, None)).collect();
    for (pk, dest_row_id) in written_pks.into_iter().zip(dest_row_ids) {
        let src_pos = *pk_to_src_pos
            .get(&pk)
            .expect("written key must originate from SSTable scan");
        row_remap.insert(src_pos, Some(dest_row_id));
    }

    // 3. Remap the SSTable IVF_HNSW_SQ segment straight into the base dataset index dir.
    let src_indices = sstable_ds.load_indices().await?;
    let src_meta = src_indices
        .iter()
        .find(|idx| idx.name == "vec_idx")
        .expect("SSTable must contain vec_idx")
        .clone();
    let src_index = sstable_ds
        .open_vector_index("vector", &src_meta.uuid, &NoOpMetricsCollector)
        .await?;

    let new_uuid = Uuid::new_v4();
    let t_remap_index = Instant::now();
    tx.record_minted_index_dir(base_ds.indices_dir().join(new_uuid.to_string()));
    let translator = RowAddrTranslator::sync(RowAddrRemap::direct(row_remap.clone()));
    let files =
        remap_vector_index_segment(base_ds, "vector", src_index.clone(), &new_uuid, &translator)
            .await?;

    let dest_vec_field_id = base_ds
        .schema()
        .field("vector")
        .expect("vector column must exist in base schema")
        .id;
    let add_seg = AddIndexSegment::try_new_unchecked(AddIndexSegmentParts {
        uuid: new_uuid,
        name: "vec_idx".to_string(),
        fields: vec![FieldRef::Committed(dest_vec_field_id)],
        covering_fields: Vec::new(),
        index_details: src_meta.index_details.clone(),
        index_version: src_meta.index_version,
        covered_fragments: Some(new_local_refs),
        files,
        base: None,
        created_at: Some(chrono::Utc::now()),
        dataset_version: None,
        data_change: false,
        minor_version: src_meta.minor_version,
    })?;
    tx.changes_mut().apply_step(UserStep::new(
        "add_index_segment",
        vec![Action::AddIndexSegment(add_seg)],
    ))?;
    let remap_index_elapsed = t_remap_index.elapsed();

    Ok(PreparedSstableCompaction {
        tx,
        merge_stats,
        src_index_uuid: src_meta.uuid,
        remapped_uuid: new_uuid,
        src_index,
        row_remap,
        new_fragment_ids,
        remap_index_elapsed,
    })
}

async fn search_ids(dataset: &Dataset, query: &[f32], k: usize, use_index: bool) -> Vec<i32> {
    let q = Float32Array::from(query.to_vec());
    let mut scanner = dataset.scan();
    scanner
        .project(&["id"])
        .unwrap()
        .nearest("vector", &q, k)
        .unwrap()
        .nprobes(8)
        .use_index(use_index);
    let batches: Vec<RecordBatch> = scanner
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    batches
        .iter()
        .flat_map(|b| b["id"].as_primitive::<Int32Type>().values().iter().copied())
        .collect()
}

fn recall_at_k(approx: &[i32], exact: &[i32]) -> f64 {
    let exact_set: HashSet<i32> = exact.iter().copied().collect();
    let hits = approx.iter().filter(|id| exact_set.contains(id)).count();
    hits as f64 / exact.len().max(1) as f64
}

fn extract_node_neighbors(batch: &RecordBatch) -> (Vec<u32>, Vec<Vec<u32>>) {
    let vids = batch["__vector_id"]
        .as_primitive::<UInt32Type>()
        .values()
        .to_vec();
    let lists = batch["__neighbors"].as_list::<i32>();
    let mut neighbors = Vec::with_capacity(lists.len());
    for i in 0..lists.len() {
        let arr = lists.value(i);
        let vals = arr.as_primitive::<UInt32Type>().values().to_vec();
        neighbors.push(vals);
    }
    (vids, neighbors)
}

#[rstest]
#[case::stable_row_ids_no_deletes(true, false)]
#[case::legacy_row_addrs_no_deletes(false, false)]
#[case::stable_row_ids_with_sstable_dedup_repair(true, true)]
#[case::legacy_row_addrs_with_sstable_dedup_repair(false, true)]
#[tokio::test]
async fn test_sstable_hnsw_reuse_coverage_search_and_graph(
    #[case] enable_stable_row_ids: bool,
    #[case] with_sstable_deletes: bool,
) {
    let dim = 32;
    let base_dir = TempStrDir::default();
    let base_ds =
        create_base_dataset_with_hnsw(base_dir.as_str(), dim, 200, enable_stable_row_ids, true)
            .await;

    // 40 updates (ids 0..40) + 160 new inserts (ids 200..360).
    let mut batch1: Vec<(i32, String, Vec<f32>)> = (0..40)
        .map(|id| (id, format!("updated_{id}"), synthetic_vector(id, dim, 3.5)))
        .collect();
    batch1.extend((200..360).map(|id| (id, format!("ins_{id}"), synthetic_vector(id, dim, 0.0))));

    let sstable = if with_sstable_deletes {
        // Duplicate 25 PKs in a second MemTable batch -> MemTableFlusher marks first occurrences
        // deleted in SSTable fragment 0's deletion vector (while HNSW graph holds all rows).
        let batch2: Vec<(i32, String, Vec<f32>)> = (0..25)
            .map(|id| {
                (
                    id,
                    format!("reupdated_{id}"),
                    synthetic_vector(id, dim, 6.2),
                )
            })
            .collect();
        flush_sstable_with_hnsw(dim, vec![batch1, batch2]).await
    } else {
        flush_sstable_with_hnsw(dim, vec![batch1]).await
    };

    let prepared = Box::pin(stage_compaction_reusing_sstable_hnsw(
        &base_ds,
        &sstable.sstable_uri,
    ))
    .await
    .unwrap();
    assert_eq!(prepared.merge_stats.num_updated_rows, 40);
    assert_eq!(prepared.merge_stats.num_inserted_rows, 160);

    let deleted_in_remap = prepared.row_remap.values().filter(|v| v.is_none()).count();
    if with_sstable_deletes {
        assert_eq!(deleted_in_remap, 25);
    } else {
        assert_eq!(deleted_in_remap, 0);
    }

    let remapped_uuid = prepared.remapped_uuid;
    let new_fragment_ids = prepared.new_fragment_ids.clone();
    let src_index = prepared.src_index.clone();
    let committed = prepared.tx.commit().await.unwrap();

    // Criterion 1: Complete index coverage (num_unindexed_rows == 0).
    let stats_json: serde_json::Value =
        serde_json::from_str(&committed.index_statistics("vec_idx").await.unwrap()).unwrap();
    assert_eq!(stats_json["num_unindexed_rows"].as_u64().unwrap(), 0);
    assert_eq!(stats_json["num_indexed_rows"].as_u64().unwrap(), 360);

    let committed_indices = committed.load_indices().await.unwrap();
    let reused_meta = committed_indices
        .iter()
        .find(|idx| idx.uuid == remapped_uuid)
        .expect("reused segment must be registered in manifest");
    let bitmap = reused_meta.fragment_bitmap.as_ref().unwrap();
    for fid in &new_fragment_ids {
        assert!(
            bitmap.contains(*fid),
            "segment bitmap must cover frag {fid}"
        );
    }

    // Criterion 3: Graph reuse proof (no full graph rebuild fallback).
    let src_ivf = src_index.as_any().downcast_ref::<IvfHnswSqIndex>().unwrap();
    let src_graph_batch = src_ivf.read_sub_index_batch(0, None, None).await.unwrap();
    let (src_vids, src_neighbors) = extract_node_neighbors(&src_graph_batch);

    let dst_index = committed
        .open_vector_index("vector", &remapped_uuid, &NoOpMetricsCollector)
        .await
        .unwrap();
    let dst_ivf = dst_index.as_any().downcast_ref::<IvfHnswSqIndex>().unwrap();
    let dst_graph_batch = dst_ivf.read_sub_index_batch(0, None, None).await.unwrap();
    let (dst_vids, dst_neighbors) = extract_node_neighbors(&dst_graph_batch);

    if !with_sstable_deletes {
        // remap_graph_batch preserves the exact node set, order, and edge lists.
        assert_eq!(src_vids, dst_vids);
        assert_eq!(src_neighbors, dst_neighbors);
    } else {
        // remap_graph_repair keeps surviving node count and preserves surviving-to-surviving edges.
        assert_eq!(dst_ivf.num_rows(), 200);
        assert!(
            dst_neighbors
                .iter()
                .all(|nbrs| nbrs.iter().all(|n| (*n as usize) < 200))
        );
        assert!(!dst_neighbors.iter().all(Vec::is_empty));

        let mut old_to_new: HashMap<u32, u32> = HashMap::new();
        let mut next_new = 0u32;
        for pos in 0..prepared.row_remap.len() as u64 {
            if prepared.row_remap[&pos].is_some() {
                old_to_new.insert(pos as u32, next_new);
                next_new += 1;
            }
        }
        assert_eq!(next_new, 200);

        let dst_sets: Vec<HashSet<u32>> = dst_neighbors
            .iter()
            .take(200)
            .map(|nbrs| nbrs.iter().copied().collect())
            .collect();
        let mut surviving_edges = 0usize;
        let mut preserved_edges = 0usize;
        for (old_pos, old_nbrs) in src_neighbors
            .iter()
            .enumerate()
            .take(prepared.row_remap.len())
        {
            let Some(&new_u) = old_to_new.get(&(old_pos as u32)) else {
                continue;
            };
            for old_v in old_nbrs {
                if let Some(&new_v) = old_to_new.get(old_v) {
                    surviving_edges += 1;
                    if dst_sets[new_u as usize].contains(&new_v) {
                        preserved_edges += 1;
                    }
                }
            }
        }
        assert!(surviving_edges > 0);
        let edge_preservation = preserved_edges as f64 / surviving_edges as f64;
        assert!(
            edge_preservation >= 0.90,
            "expected >=90% surviving HNSW edge preservation via remap_graph_repair, got {preserved_edges}/{surviving_edges} ({edge_preservation:.3})"
        );
    }

    // Criterion 2: Search correctness against brute-force and exclusion of superseded rows.
    let updated_variant = if with_sstable_deletes { 6.2 } else { 3.5 };
    for target_id in [0_i32, 10, 35, 220, 310] {
        let variant = if target_id < 25 || (target_id < 40 && !with_sstable_deletes) {
            updated_variant
        } else if target_id < 40 {
            3.5
        } else {
            0.0
        };
        let query = synthetic_vector(target_id, dim, variant);
        let approx = search_ids(&committed, &query, 10, true).await;
        let exact = search_ids(&committed, &query, 10, false).await;
        assert_eq!(approx.len(), 10);
        assert!(
            approx.contains(&target_id),
            "expected updated/inserted id {target_id} in top-10 {:?} (exact {:?})",
            approx,
            exact
        );
        assert!(
            recall_at_k(&approx, &exact) >= 0.8,
            "low recall: approx={approx:?} exact={exact:?}"
        );
    }

    // Query specifically matching the overwritten variant of id 5 must only return updated version
    // (total table rows == 360, unique ids).
    assert_eq!(committed.count_rows(None).await.unwrap(), 360);
    let updated_rows = committed
        .scan()
        .filter("id = 5")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(updated_rows.num_rows(), 1);
    let name_val = updated_rows["name"].as_string::<i32>().value(0);
    let expected_name = if with_sstable_deletes {
        "reupdated_5"
    } else {
        "updated_5"
    };
    assert_eq!(name_val, expected_name);
}

#[tokio::test]
async fn test_sstable_hnsw_reuse_storage_ownership_and_failure_reclamation() {
    let dim = 32;
    let base_dir = TempStrDir::default();
    let base_ds = create_base_dataset_with_hnsw(base_dir.as_str(), dim, 120, true, true).await;

    let sstable_rows: Vec<(i32, String, Vec<f32>)> = (10..30)
        .map(|id| (id, format!("upd_{id}"), synthetic_vector(id, dim, 2.5)))
        .chain((120..220).map(|id| (id, format!("new_{id}"), synthetic_vector(id, dim, 0.0))))
        .collect();
    let sstable = flush_sstable_with_hnsw(dim, vec![sstable_rows]).await;

    // Part A: Failed pinned commit must reclaim destination _indices/<new_uuid> while keeping SSTable intact.
    let prepared_fail = Box::pin(stage_compaction_reusing_sstable_hnsw(
        &base_ds,
        &sstable.sstable_uri,
    ))
    .await
    .unwrap();
    let minted_uuid = prepared_fail.remapped_uuid;
    let minted_dir_fs = std::path::PathBuf::from(base_dir.as_str())
        .join("_indices")
        .join(minted_uuid.to_string());
    assert!(
        minted_dir_fs.exists(),
        "remapped index segment files must exist before commit"
    );

    // Concurrent commit advances base version, forcing pinned transaction to fail as NotPublished.
    let mut concurrent_base = base_ds.clone();
    concurrent_base.delete("id = 119").await.unwrap();
    let err = prepared_fail.tx.commit().await.unwrap_err();
    assert!(
        matches!(
            err,
            Error::CommitConflict { .. } | Error::RetryableCommitConflict { .. }
        ),
        "expected commit conflict after concurrent delete, got: {err:?}"
    );
    assert!(
        !minted_dir_fs.exists(),
        "NotPublished pinned conflict must reclaim minted base index dir"
    );
    assert_eq!(prepared_fail.src_index_uuid, sstable.src_index_uuid);
    assert!(
        sstable
            .sstable_root
            .join("_indices")
            .join(sstable.src_index_uuid.to_string())
            .exists(),
        "source SSTable index dir must remain untouched after conflicted base commit"
    );

    // Part B: Re-run on latest base dataset, commit, delete entire SSTable dir, and cold-reopen.
    let committed = {
        let prepared_ok = Box::pin(stage_compaction_reusing_sstable_hnsw(
            &concurrent_base,
            &sstable.sstable_uri,
        ))
        .await
        .unwrap();
        prepared_ok.tx.commit().await.unwrap()
    };

    std::fs::remove_dir_all(&sstable.sstable_root).unwrap();
    assert!(!sstable.sstable_root.exists());

    let cold_reopened = DatasetBuilder::from_uri(base_dir.as_str())
        .with_read_params(ReadParams {
            session: Some(Arc::new(Session::default())),
            ..Default::default()
        })
        .load()
        .await
        .unwrap();
    assert_eq!(cold_reopened.manifest.version, committed.manifest.version);

    let stats_json: serde_json::Value =
        serde_json::from_str(&cold_reopened.index_statistics("vec_idx").await.unwrap()).unwrap();
    assert_eq!(stats_json["num_unindexed_rows"].as_u64().unwrap(), 0);

    for qid in [15_i32, 180] {
        let variant = if qid < 30 { 2.5 } else { 0.0 };
        let q = synthetic_vector(qid, dim, variant);
        let approx = search_ids(&cold_reopened, &q, 10, true).await;
        assert!(
            approx.contains(&qid),
            "cold search missing id {qid}: {approx:?}"
        );
    }
}

#[ignore]
#[allow(clippy::print_stdout)]
#[tokio::test]
async fn bench_sstable_hnsw_reuse_vs_rebuild_release() {
    let dim = 128;
    let base_rows = 1000;
    let sstable_count = 5000_i32;

    for with_deletes in [false, true] {
        let base_dir_reuse = TempStrDir::default();
        let base_dir_rebuild = TempStrDir::default();
        let base_reuse =
            create_base_dataset_with_hnsw(base_dir_reuse.as_str(), dim, base_rows, true, true)
                .await;
        let base_rebuild =
            create_base_dataset_with_hnsw(base_dir_rebuild.as_str(), dim, base_rows, true, true)
                .await;

        let batch1: Vec<(i32, String, Vec<f32>)> = (0..200)
            .map(|id| (id, format!("u_{id}"), synthetic_vector(id, dim, 2.0)))
            .chain(
                (base_rows as i32..base_rows as i32 + sstable_count - 200)
                    .map(|id| (id, format!("n_{id}"), synthetic_vector(id, dim, 0.0))),
            )
            .collect();
        let sstable = if with_deletes {
            let batch2: Vec<(i32, String, Vec<f32>)> = (base_rows as i32..base_rows as i32 + 500)
                .map(|id| (id, format!("dup_{id}"), synthetic_vector(id, dim, 4.0)))
                .collect();
            flush_sstable_with_hnsw(dim, vec![batch1, batch2]).await
        } else {
            flush_sstable_with_hnsw(dim, vec![batch1]).await
        };

        // Path 1: Remap & reuse existing SSTable HNSW segment.
        let t_reuse = Instant::now();
        let prepared = Box::pin(stage_compaction_reusing_sstable_hnsw(
            &base_reuse,
            &sstable.sstable_uri,
        ))
        .await
        .unwrap();
        let index_reuse_elapsed = prepared.remap_index_elapsed;
        let committed_reuse = prepared.tx.commit().await.unwrap();
        let reuse_elapsed = t_reuse.elapsed();

        // Path 2: Staged MergeInsert compaction + full IVF_HNSW_SQ rebuild of new fragments via IndexSegmentBuilder.
        let sstable_ds = Dataset::open(&sstable.sstable_uri).await.unwrap();
        let sstable_batches: Vec<RecordBatch> = sstable_ds
            .scan()
            .try_into_stream()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        let pre_merge_frag_ids: HashSet<u64> = base_rebuild
            .manifest
            .fragments
            .iter()
            .map(|f| f.id)
            .collect();

        let t_rebuild_total = Instant::now();
        let mut tx = base_rebuild.begin_experimental_transaction().await.unwrap();
        tx.merge_insert(["id"])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::InsertAll)
            .execute_batches(sstable_batches)
            .await
            .unwrap();
        let committed_merge = tx.commit().await.unwrap();
        let rebuild_frags: Vec<u32> = committed_merge
            .manifest
            .fragments
            .iter()
            .filter(|f| !pre_merge_frag_ids.contains(&f.id))
            .map(|f| f.id as u32)
            .collect();
        let build_params = VectorIndexParams::with_ivf_hnsw_sq_params(
            DistanceType::L2,
            IvfBuildParams::new(1),
            HnswBuildParams::default(),
            SQBuildParams::default(),
        );
        let t_rebuild_index = Instant::now();
        let segment = committed_merge
            .index_segment_builder(&["vector"], IndexType::IvfHnswSq, &build_params)
            .fragments(rebuild_frags)
            .execute()
            .await
            .unwrap();
        let add_seg = segment.into_add_index_segment_unchecked("vec_idx").unwrap();
        let mut tx_idx = committed_merge
            .begin_experimental_transaction()
            .await
            .unwrap();
        tx_idx
            .changes_mut()
            .apply_step(UserStep::new(
                "add_index_segment",
                vec![Action::AddIndexSegment(add_seg)],
            ))
            .unwrap();
        let _committed_rebuild = tx_idx.commit().await.unwrap();
        let rebuild_index_elapsed = t_rebuild_index.elapsed();
        let rebuild_total_elapsed = t_rebuild_total.elapsed();

        assert_eq!(committed_reuse.count_rows(None).await.unwrap(), 5800);
        println!(
            "[BENCH with_deletes={with_deletes} rows={sstable_count} dim={dim}] reuse_total_ms={:.2} (index_remap_ms={:.2}) rebuild_total_ms={:.2} (index_rebuild_ms={:.2}) total_speedup={:.2}x index_speedup={:.2}x",
            reuse_elapsed.as_secs_f64() * 1000.0,
            index_reuse_elapsed.as_secs_f64() * 1000.0,
            rebuild_total_elapsed.as_secs_f64() * 1000.0,
            rebuild_index_elapsed.as_secs_f64() * 1000.0,
            rebuild_total_elapsed.as_secs_f64() / reuse_elapsed.as_secs_f64(),
            rebuild_index_elapsed.as_secs_f64() / index_reuse_elapsed.as_secs_f64(),
        );
    }
}
