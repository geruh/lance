// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Regression test for metadata compaction across two runs: a fragment added past an
//! external base, compacted, then fully deleted and compacted again. Membership must be
//! judged at the start of the merged interval (`manifest_lsm.md`), so the second merge
//! must never reduce the add+remove pair to a removal of a fragment absent from the base.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{WriteMode, WriteParams};
use lance::index::DatasetIndexExt;
use lance_index::IndexType;
use lance_index::scalar::{BuiltinIndexType, ScalarIndexParams};
use lance_table::format::LsmDomain;
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
}

fn batch(start: i32, count: i32) -> RecordBatch {
    RecordBatch::try_new(
        schema(),
        vec![Arc::new(Int32Array::from_iter_values(start..start + count))],
    )
    .unwrap()
}

fn config() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 1,
        max_l1_runs: 2,
        leaf_entries: 8,
        max_pending_age_versions: 0,
        min_l2_pack_fill_ratio: 0.0,
        compaction_policy: CompactionPolicy::Default,
        ..Default::default()
    }
}

async fn create(uri: &str, lsm: bool) -> Dataset {
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(0, 8))], schema()),
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    if lsm {
        ds.upgrade_manifest_to_lsm(Some(config())).await.unwrap();
        assert!(ds.is_manifest_lsm());
    }
    ds
}

async fn ids(ds: &Dataset) -> Vec<i32> {
    let mut out = Vec::new();
    let batches: Vec<RecordBatch> = ds
        .scan()
        .try_into_stream()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    for b in batches {
        out.extend(b.column(0).as_primitive::<Int32Type>().values().iter());
    }
    out.sort();
    out
}

/// Everything a reader can observe about one version, for Flat/LSM comparison.
async fn observe(ds: &Dataset) -> (Vec<i32>, Vec<u64>, usize) {
    let mut frag_ids: Vec<u64> = ds
        .resolve_fragments()
        .await
        .unwrap()
        .iter()
        .map(|f| f.id)
        .collect();
    frag_ids.sort();
    // Each resolved fragment must also be reachable by id.
    let view = ds.table_view();
    let loaded = view.load_fragments(&frag_ids).await.unwrap();
    assert!(
        loaded.iter().all(|f| f.is_some()),
        "load_fragments {frag_ids:?}"
    );
    let filtered = ds.count_rows(Some("id >= 8".into())).await.unwrap();
    (ids(ds).await, frag_ids, filtered)
}

#[tokio::test]
async fn add_then_delete_across_two_compactions_matches_flat() {
    let tmp = lance_core::utils::tempfile::TempStrDir::default();
    let (flat_uri, lsm_uri) = (format!("{tmp}/flat"), format!("{tmp}/lsm"));
    let mut flat = create(&flat_uri, false).await;
    let mut lsm = create(&lsm_uri, true).await;

    // Run 1: new fragment past the external base, index it, then compact.
    let idx_params = ScalarIndexParams::for_builtin(BuiltinIndexType::BTree);
    for ds in [&mut flat, &mut lsm] {
        ds.append(
            RecordBatchIterator::new(vec![Ok(batch(8, 4))], schema()),
            None,
        )
        .await
        .unwrap();
        ds.create_index(&["id"], IndexType::Scalar, None, &idx_params, true)
            .await
            .unwrap();
    }
    lsm.compact_metadata(LsmDomain::Frag, Some(config()))
        .await
        .unwrap();

    // Run 2: delete every row of just that fragment, then compact again.
    for ds in [&mut flat, &mut lsm] {
        ds.delete("id >= 8").await.unwrap();
    }
    lsm.compact_metadata(LsmDomain::Frag, Some(config()))
        .await
        .unwrap();

    // Cold reopen of the latest version: rows, fragments, filtered count, and index coverage.
    let reopened = DatasetBuilder::from_uri(&lsm_uri).load().await.unwrap();
    assert_eq!(observe(&reopened).await, observe(&flat).await);
    let flat_indices = flat.load_indices().await.unwrap();
    let lsm_indices = reopened.load_indices().await.unwrap();
    assert_eq!(lsm_indices.len(), flat_indices.len());
    for (li, fi) in lsm_indices.iter().zip(flat_indices.iter()) {
        assert_eq!(li.name, fi.name);
        assert_eq!(li.fragment_bitmap, fi.fragment_bitmap);
    }
    assert_eq!(
        reopened.count_rows(Some("id = 3".into())).await.unwrap(),
        flat.count_rows(Some("id = 3".into())).await.unwrap()
    );
    assert_eq!(
        reopened.count_rows(Some("id = 10".into())).await.unwrap(),
        0
    );

    // Every historical snapshot: LSM versions include extra maintenance commits, so
    // compare the visible rows for each version the LSM table has.
    let latest = reopened.version().version;
    for v in 1..=latest {
        let snap = reopened.checkout_version(v).await.unwrap();
        let (rows, frags, _) = observe(&snap).await;
        assert!(
            rows.iter().all(|r| *r < 12) && frags.len() <= 3,
            "version {v}: rows={rows:?} frags={frags:?}"
        );
    }
}
