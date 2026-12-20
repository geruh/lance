// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use chrono::{TimeDelta, Utc};
use lance_table::format::LsmDomain;
use lance_table::io::manifest_lsm::LsmConfig;
use tempfile::tempdir;

use crate::Dataset;
use crate::dataset::cleanup::CleanupPolicyBuilder;
use crate::dataset::optimize::{CompactionOptions, compact_files};
use crate::dataset::{WriteMode, WriteParams};

fn make_batch(start: i32, count: usize) -> RecordBatch {
    let schema = Arc::new(ArrowSchema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, false),
    ]));
    let ids: Vec<i32> = (start..start + count as i32).collect();
    let labels: Vec<String> = ids.iter().map(|i| format!("row-{i}")).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .unwrap()
}

fn collect_ids(batch: &RecordBatch) -> Vec<i32> {
    batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int32Array>()
        .unwrap()
        .values()
        .to_vec()
}

fn external_lsm_config() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: 4,
        sst_leaves: 2,
        inline_fidx_limit: 4,
        ..LsmConfig::default()
    }
}

#[tokio::test]
async fn test_dataset_flat_to_lsm_full_lifecycle() {
    let tmp = tempdir().unwrap();
    let uri = tmp.path().to_str().unwrap().to_string();

    // 1. Create Flat v3 dataset with 2 fragments (20 rows).
    let b1 = make_batch(0, 10);
    let b2 = make_batch(10, 10);
    let schema = b1.schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(b1), Ok(b2)], schema.clone()),
        uri.as_str(),
        Some(WriteParams {
            max_rows_per_file: 10,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert!(!ds.is_manifest_lsm());
    let v1_version = ds.manifest.version;
    let v1_ids = collect_ids(&ds.scan().try_into_batch().await.unwrap());
    assert_eq!(v1_ids.len(), 20);

    // 2. Append 2 more fragments (20 rows -> 40 total) and delete 2 rows -> 38 live rows.
    let b3 = make_batch(20, 10);
    let b4 = make_batch(30, 10);
    ds.append(
        RecordBatchIterator::new(vec![Ok(b3), Ok(b4)], schema.clone()),
        Some(WriteParams {
            max_rows_per_file: 10,
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    ds.delete("id = 5 OR id = 15").await.unwrap();
    assert_eq!(ds.count_rows(None).await.unwrap(), 38);

    let pre_upgrade_scan = collect_ids(&ds.scan().try_into_batch().await.unwrap());
    let probe_offsets = [0u64, 5, 14, 25, 37];
    let pre_upgrade_take =
        collect_ids(&ds.take(&probe_offsets, ds.schema().clone()).await.unwrap());
    assert_eq!(pre_upgrade_scan.len(), 38);

    // 3. Upgrade in place to Manifest LSM (external Superblock + SSTs).
    let cfg = external_lsm_config();
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await.unwrap();
    assert!(ds.is_manifest_lsm());
    let cutover_version = ds.manifest.version;

    // 4. Fresh Dataset::open -> verify O(1) count_rows, O(log N) take, and full scan match Flat!
    let mut reopened = Dataset::open(uri.as_str()).await.unwrap();
    assert!(reopened.is_manifest_lsm());
    assert_eq!(reopened.count_fragments(), 4);
    assert_eq!(reopened.count_rows(None).await.unwrap(), 38);
    let post_upgrade_take = collect_ids(
        &reopened
            .take(&probe_offsets, reopened.schema().clone())
            .await
            .unwrap(),
    );
    assert_eq!(post_upgrade_take, pre_upgrade_take);
    let post_upgrade_scan = collect_ids(&reopened.scan().try_into_batch().await.unwrap());
    assert_eq!(post_upgrade_scan, pre_upgrade_scan);
    // Verify O(log N) limit/offset range scan fast path matches exact slice of Flat scan!
    let mut lim_scan = reopened.scan();
    lim_scan.limit(Some(15), Some(12)).unwrap();
    let post_upgrade_range = collect_ids(&lim_scan.try_into_batch().await.unwrap());
    assert_eq!(post_upgrade_range, pre_upgrade_scan[12..27].to_vec());

    // 5. Native LSM append (20 rows -> 58 live rows).
    let b5 = make_batch(40, 10);
    let b6 = make_batch(50, 10);
    reopened
        .append(
            RecordBatchIterator::new(vec![Ok(b5), Ok(b6)], schema.clone()),
            Some(WriteParams {
                max_rows_per_file: 10,
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    assert!(
        reopened.is_manifest_lsm(),
        "Dataset::append must preserve Manifest LSM format"
    );
    assert_eq!(reopened.count_rows(None).await.unwrap(), 58);

    // 6. Native LSM delete (delete 10 rows -> 48 live rows).
    reopened.delete("id >= 50").await.unwrap();
    assert!(
        reopened.is_manifest_lsm(),
        "Dataset::delete must preserve Manifest LSM format"
    );
    assert_eq!(reopened.count_rows(None).await.unwrap(), 48);
    let after_delete_ids = collect_ids(&reopened.scan().try_into_batch().await.unwrap());
    assert_eq!(after_delete_ids.len(), 48);
    assert!(!after_delete_ids.contains(&5));
    assert!(!after_delete_ids.contains(&15));
    assert!(after_delete_ids.iter().all(|&id| id < 50));

    // Verify O(log N) take on freshly reopened handle after LSM append + delete.
    let fresh = Dataset::open(uri.as_str()).await.unwrap();
    assert!(fresh.is_manifest_lsm());
    assert_eq!(fresh.count_rows(None).await.unwrap(), 48);
    let take_after_mut = collect_ids(
        &fresh
            .take(&[0, 23, 47], fresh.schema().clone())
            .await
            .unwrap(),
    );
    assert_eq!(
        take_after_mut,
        vec![
            after_delete_ids[0],
            after_delete_ids[23],
            after_delete_ids[47]
        ]
    );

    // 7. Native LSM compact_files (Operation::Rewrite).
    compact_files(&mut reopened, CompactionOptions::default(), None)
        .await
        .unwrap();
    assert!(
        reopened.is_manifest_lsm(),
        "compact_files must preserve Manifest LSM format"
    );
    assert_eq!(reopened.count_rows(None).await.unwrap(), 48);
    let after_compact_ids = collect_ids(&reopened.scan().try_into_batch().await.unwrap());
    assert_eq!(after_compact_ids, after_delete_ids);

    // 8. Metadata compaction (`compact_metadata`) + fresh open verification.
    let compacted = reopened
        .compact_metadata(LsmDomain::Frag, Some(cfg.clone()))
        .await
        .unwrap();
    assert!(compacted);
    let after_meta_compact = Dataset::open(uri.as_str()).await.unwrap();
    assert!(after_meta_compact.is_manifest_lsm());
    assert_eq!(after_meta_compact.count_rows(None).await.unwrap(), 48);
    assert_eq!(
        collect_ids(&after_meta_compact.scan().try_into_batch().await.unwrap()),
        after_delete_ids
    );

    // 9. Time travel across Flat <-> LSM cutover boundary.
    let mut old_flat = after_meta_compact
        .checkout_version(v1_version)
        .await
        .unwrap();
    assert!(!old_flat.is_manifest_lsm());
    assert_eq!(
        collect_ids(&old_flat.scan().try_into_batch().await.unwrap()),
        v1_ids
    );

    let at_cutover = after_meta_compact
        .checkout_version(cutover_version)
        .await
        .unwrap();
    assert!(at_cutover.is_manifest_lsm());
    assert_eq!(
        collect_ids(&at_cutover.scan().try_into_batch().await.unwrap()),
        pre_upgrade_scan
    );

    // 10. Restore pre-cutover Flat v1 -> MUST stay Manifest LSM (never downgrade to Flat!).
    old_flat.restore().await.unwrap();
    let restored = Dataset::open(uri.as_str()).await.unwrap();
    assert!(
        restored.is_manifest_lsm(),
        "Restore of pre-cutover Flat version must remain Manifest LSM"
    );
    assert_eq!(restored.count_rows(None).await.unwrap(), 20);
    assert_eq!(
        collect_ids(&restored.scan().try_into_batch().await.unwrap()),
        v1_ids
    );

    // 11. Cleanup old versions & verify restored LSM snapshot remains completely readable.
    let policy = CleanupPolicyBuilder::default()
        .before_timestamp(Utc::now() + TimeDelta::hours(1))
        .delete_unverified(true)
        .build();
    let stats = restored.cleanup_with_policy(policy).await.unwrap();
    assert!(stats.old_versions > 0);

    let final_ds = Dataset::open(uri.as_str()).await.unwrap();
    assert!(final_ds.is_manifest_lsm());
    assert_eq!(final_ds.count_rows(None).await.unwrap(), 20);
    assert_eq!(
        collect_ids(&final_ds.scan().try_into_batch().await.unwrap()),
        v1_ids
    );
}

#[tokio::test]
async fn test_dataset_lsm_compact_metadata_cas_retry_under_concurrent_append() {
    let tmp = tempdir().unwrap();
    let uri = tmp.path().to_str().unwrap().to_string();

    let b1 = make_batch(0, 10);
    let schema = b1.schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(b1)], schema.clone()),
        uri.as_str(),
        None,
    )
    .await
    .unwrap();

    let cfg = external_lsm_config();
    ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await.unwrap();
    ds.append(
        RecordBatchIterator::new(vec![Ok(make_batch(10, 10))], schema.clone()),
        None,
    )
    .await
    .unwrap();

    // Open two concurrent handles at the exact same version (v3).
    let mut writer_handle = Dataset::open(uri.as_str()).await.unwrap();
    let mut compactor_handle = Dataset::open(uri.as_str()).await.unwrap();
    assert_eq!(
        writer_handle.manifest.version,
        compactor_handle.manifest.version
    );

    // Writer commits v4 first, advancing latest behind compactor_handle's back.
    writer_handle
        .append(
            RecordBatchIterator::new(vec![Ok(make_batch(20, 10))], schema.clone()),
            None,
        )
        .await
        .unwrap();
    assert_eq!(writer_handle.count_rows(None).await.unwrap(), 30);

    // Compactor starts from stale v3, hits CAS conflict at v4, retries on v4 with 0 SST
    // recomputation, and preserves writer_handle's v4 append in post-watermark l0_tail!
    let compacted = compactor_handle
        .compact_metadata(LsmDomain::Frag, Some(cfg))
        .await
        .unwrap();
    assert!(compacted);
    assert_eq!(
        compactor_handle.manifest.version,
        writer_handle.manifest.version + 1
    );

    let final_ds = Dataset::open(uri.as_str()).await.unwrap();
    assert!(final_ds.is_manifest_lsm());
    assert_eq!(final_ds.count_rows(None).await.unwrap(), 30);
    let ids = collect_ids(&final_ds.scan().try_into_batch().await.unwrap());
    assert_eq!(ids, (0..30).collect::<Vec<i32>>());
}

#[tokio::test]
async fn test_manifest_lsm_row_visibility_cache_no_collision_without_etag() {
    use lance_core::cache::LanceCache;
    use lance_table::format::pb;

    let tmp_dir = tempfile::tempdir().unwrap();
    let uri = tmp_dir.path().to_str().unwrap().to_string();
    let batch = make_batch(0, 10);
    let schema = batch.schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        uri.as_str(),
        None,
    )
    .await
    .unwrap();
    ds.upgrade_manifest_to_lsm(None).await.unwrap();

    // Two distinct LSM manifests with identical timestamp_nanos, transaction_file, and empty
    // manifest.fragments (and no ETag) must NOT collide in row_visibility_cache.
    let mut m1 = (*ds.manifest).clone();
    m1.timestamp_nanos = 1_000_000;
    m1.transaction_file = Some("same.txn".to_string());
    let mut m2 = m1.clone();
    m2.manifest_lsm
        .as_mut()
        .unwrap()
        .frag_l0_tail
        .push(pb::L0Entry {
            seq: 99,
            domain: pb::LsmDomain::Frag as i32,
            tx_uuid: "tx-frag-99".to_string(),
            payload: None,
        });

    // An index-only L0 mutation should preserve the row_visibility_cache key.
    let mut m1_idx_only = m1.clone();
    m1_idx_only
        .manifest_lsm
        .as_mut()
        .unwrap()
        .idx_l0_tail
        .push(pb::L0Entry {
            seq: 100,
            domain: pb::LsmDomain::Idx as i32,
            tx_uuid: "tx-idx-100".to_string(),
            payload: None,
        });

    let base_cache = LanceCache::with_capacity(1024 * 1024);
    let (c1, e1) = ds.table_state.row_visibility_cache(&m1, &base_cache);
    let (c2, e2) = ds.table_state.row_visibility_cache(&m2, &base_cache);
    let (c1_idx, e1_idx) = ds
        .table_state
        .row_visibility_cache(&m1_idx_only, &base_cache);
    assert!(e1.is_none() && e2.is_none() && e1_idx.is_none());

    #[derive(Debug, Clone)]
    struct DummyVal(u64);
    impl lance_core::deepsize::DeepSizeOf for DummyVal {
        fn deep_size_of_children(&self, _: &mut lance_core::deepsize::Context) -> usize {
            0
        }
    }
    #[derive(Debug, Clone)]
    struct DummyKey;
    impl lance_core::cache::CacheKey for DummyKey {
        type ValueType = DummyVal;
        fn key(&self) -> std::borrow::Cow<'_, str> {
            std::borrow::Cow::Borrowed("k")
        }
        fn type_name() -> &'static str {
            "DummyKey"
        }
    }

    c1.insert_with_key(&DummyKey, Arc::new(DummyVal(1))).await;
    assert_eq!(c1.get_with_key(&DummyKey).await.unwrap().0, 1);
    assert!(
        c2.get_with_key(&DummyKey).await.is_none(),
        "distinct LSM frag snapshots without ETags must not collide in row_visibility_cache"
    );
    assert_eq!(
        c1_idx.get_with_key(&DummyKey).await.unwrap().0,
        1,
        "index-only LSM L0 updates should reuse row_visibility_cache"
    );
}
