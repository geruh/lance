// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema as ArrowSchema};
use chrono::{TimeDelta, Utc};
use futures::stream;
use lance_core::utils::address::RowAddress;
use lance_table::format::LsmDomain;
use lance_table::io::manifest_lsm::LsmConfig;
use rstest::rstest;
use tempfile::tempdir;

use crate::dataset::cleanup::CleanupPolicyBuilder;
use crate::dataset::fragment::FileFragment;
use crate::dataset::optimize::{CompactionOptions, compact_files};
use crate::dataset::transaction::{DataReplacementGroup, Operation};
use crate::dataset::{CommitBuilder, DeleteBuilder, WriteMode, WriteParams};
use crate::{Dataset, Error, Result};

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
        ..LsmConfig::default()
    }
}

async fn transaction_dataset(uri: &str, lsm: bool) -> Result<Dataset> {
    let batch = make_batch(0, 3);
    let mut ds = Dataset::write(
        RecordBatchIterator::new(
            [Ok(batch.slice(0, 2)), Ok(batch.slice(2, 1))],
            batch.schema(),
        ),
        uri,
        Some(WriteParams {
            max_rows_per_file: 2,
            ..Default::default()
        }),
    )
    .await?;
    if lsm {
        ds.upgrade_manifest_to_lsm(Some(external_lsm_config()))
            .await?;
    }
    let ds = Dataset::open(uri).await?;
    assert_eq!(ds.is_manifest_lsm(), lsm);
    assert_eq!(ds.count_fragments(), 2);
    Ok(ds)
}

async fn stage_labels(ds: &Dataset, id: u64, count: usize) -> Result<DataReplacementGroup> {
    let fragment = ds.table_view().resolve_fragment(id).await?.unwrap();
    let labels = make_batch(20, count).project(&[1])?;
    FileFragment::new(Arc::new(ds.clone()), fragment)
        .write_columns(
            stream::iter([Ok(labels)]),
            &ds.schema().project(&["label"])?,
        )
        .await
}

async fn commit(ds: &Dataset, operation: Operation) -> Result<Dataset> {
    Dataset::commit(
        Arc::new(ds.clone()),
        operation,
        Some(ds.version_id()),
        None,
        None,
        Arc::new(Default::default()),
        false,
    )
    .await
}

#[rstest]
#[case::flat(false)]
#[case::lsm(true)]
#[tokio::test]
async fn checked_replacement_rebases_over_append_and_delete(#[case] lsm: bool) -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let base = transaction_dataset(uri, lsm).await?;
    let replacement = stage_labels(&base, 0, 2).await?;
    let removed_target = stage_labels(&base, 1, 1).await?;

    let mut writer = Dataset::open(uri).await?;
    let batch = make_batch(3, 2);
    let schema = batch.schema();
    writer
        .append(RecordBatchIterator::new([Ok(batch)], schema), None)
        .await?;
    // Fragment 0 keeps a physical slot for the deleted row. Fragment 1 disappears.
    writer.delete("id = 0 OR id = 2").await?;
    assert_eq!(writer.count_fragments(), 2);
    let replace = |group| Operation::DataReplacement {
        replacements: vec![group],
        data_change: true,
    };
    let err = commit(&base, replace(removed_target)).await.unwrap_err();
    assert!(
        matches!(err, Error::IncompatibleTransaction { .. }),
        "{err}"
    );
    assert!(err.to_string().contains("fragment 1"), "{err}");
    assert_eq!(Dataset::open(uri).await?.version_id(), writer.version_id());

    let mut current = commit(&base, replace(replacement)).await?;
    assert_eq!(current.version_id(), writer.version_id() + 1);
    for compact in [false, true] {
        if compact {
            if !lsm {
                break;
            }
            let config = LsmConfig {
                max_l1_runs: 0,
                l2_rewrite_ratio: 0.0,
                ..external_lsm_config()
            };
            assert!(
                current
                    .compact_metadata(LsmDomain::Frag, Some(config))
                    .await?
            );
        }
        let fresh = Dataset::open(uri).await?;
        assert_eq!(fresh.is_manifest_lsm(), lsm);
        assert_eq!(fresh.count_rows(None).await?, 3);
        let all = fresh.scan().try_into_batch().await?;
        assert_eq!(collect_ids(&all), [1, 3, 4]);
        assert_eq!(
            all["label"].as_string::<i32>(),
            &StringArray::from(vec!["row-21", "row-3", "row-4"])
        );
        for field in ["id", "label"] {
            let projected = fresh.scan().project(&[field])?.try_into_batch().await?;
            assert_eq!(&projected[field], &all[field]);
        }
        let take = fresh.take(&[1, 0, 1], fresh.schema().clone()).await?;
        assert_eq!(collect_ids(&take), [3, 1, 3]);
        assert_eq!(take["label"].as_string::<i32>().value(1), "row-21");
        let address = u64::from(RowAddress::new_from_parts(0, 1));
        let point = fresh.take_rows(&[address], fresh.schema().clone()).await?;
        assert_eq!(point["label"].as_string::<i32>().value(0), "row-21");
        let fragment = fresh.table_view().resolve_fragment(0).await?.unwrap();
        FileFragment::new(Arc::new(fresh), fragment)
            .validate()
            .await?;
    }
    let history = current.checkout_version(writer.version_id()).await?;
    let old = history.scan().try_into_batch().await?;
    assert_eq!(collect_ids(&old), [1, 3, 4]);
    assert_eq!(old["label"].as_string::<i32>().value(0), "row-1");
    Ok(())
}

#[rstest]
#[case::flat(false)]
#[case::lsm(true)]
#[tokio::test]
async fn checked_replacement_requires_physical_rows(#[case] lsm: bool) -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let mut ds = transaction_dataset(uri, lsm).await?;
    ds.delete("id = 0").await?;
    // A valid file from the second fragment matches the first fragment's visible
    // count, but has no slot for its deleted row. Check the actual footer at commit.
    let DataReplacementGroup(_, file) = stage_labels(&ds, 1, 1).await?;
    let err = commit(
        &ds,
        Operation::DataReplacement {
            replacements: vec![DataReplacementGroup(0, file)],
            data_change: true,
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    assert!(err.to_string().contains("physical_rows"), "{err}");
    let fresh = Dataset::open(uri).await?;
    assert_eq!(fresh.version_id(), ds.version_id());
    assert_eq!(collect_ids(&fresh.scan().try_into_batch().await?), [1, 2]);
    Ok(())
}

#[rstest]
#[case::flat_disjoint(false, false)]
#[case::lsm_disjoint(true, false)]
#[case::flat_overlap(false, true)]
#[case::lsm_overlap(true, true)]
#[tokio::test]
async fn checked_delete_rebase(#[case] lsm: bool, #[case] overlap: bool) -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let base = Arc::new(transaction_dataset(uri, lsm).await?);
    let pending = DeleteBuilder::new(base.clone(), "id = 0")
        .execute_uncommitted()
        .await?;
    let winner = DeleteBuilder::new(base, if overlap { "id = 0" } else { "id = 1" })
        .execute()
        .await?
        .new_dataset;

    // Commit the original offsets directly so predicate retries cannot hide
    // a lost deletion or a spurious conflict on the shared fragment.
    let result = CommitBuilder::new(uri)
        .with_affected_rows(pending.affected_rows.unwrap())
        .execute(pending.transaction)
        .await;
    let fresh = Dataset::open(uri).await?;
    if overlap {
        // Concurrent deletes on overlapping rows union cleanly without conflict.
        assert_eq!(result?.version_id(), winner.version_id() + 1);
        assert_eq!(fresh.version_id(), winner.version_id() + 1);
        assert_eq!(fresh.count_rows(None).await?, 2);
        assert_eq!(collect_ids(&fresh.scan().try_into_batch().await?), [1, 2]);
    } else {
        assert_eq!(result?.version_id(), winner.version_id() + 1);
        assert_eq!(fresh.version_id(), winner.version_id() + 1);
        assert_eq!(fresh.count_rows(None).await?, 1);
        assert_eq!(fresh.count_fragments(), 1);
        assert_eq!(collect_ids(&fresh.scan().try_into_batch().await?), [2]);
        assert_eq!(collect_ids(&winner.scan().try_into_batch().await?), [0, 2]);
    }
    Ok(())
}

#[rstest]
#[case::flat(false)]
#[case::lsm(true)]
#[tokio::test]
async fn checked_append_rejects_live_id(#[case] lsm: bool) -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let ds = transaction_dataset(uri, lsm).await?;
    let batch = make_batch(90, 1);
    let schema = batch.schema();
    let mut fragment =
        FileFragment::create(uri, 1, RecordBatchIterator::new([Ok(batch)], schema), None).await?;
    fragment.id = 1;
    let err = commit(
        &ds,
        Operation::Append {
            fragments: vec![fragment],
        },
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    assert!(err.to_string().contains("id"), "{err}");
    let fresh = Dataset::open(uri).await?;
    assert_eq!(fresh.version_id(), ds.version_id());
    let address = u64::from(RowAddress::first_row(1));
    let point = fresh.take_rows(&[address], fresh.schema().clone()).await?;
    assert_eq!(collect_ids(&point), [2]);
    assert_eq!(
        collect_ids(&fresh.scan().try_into_batch().await?),
        [0, 1, 2]
    );
    Ok(())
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
        .fragment_l0_tail
        .push(pb::FragmentL0Entry {
            seq: 99,
            payload: None,
        });

    // An index-only L0 mutation should preserve the row_visibility_cache key.
    let mut m1_idx_only = m1.clone();
    m1_idx_only
        .manifest_lsm
        .as_mut()
        .unwrap()
        .index_l0_tail
        .push(pb::IndexL0Entry {
            seq: 100,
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

#[rstest]
#[case::stable_row_ids(true)]
#[case::non_reusable_field_ids(false)]
#[tokio::test]
async fn lsm_migrates_ids_and_persists_flags(#[case] row_ids: bool) -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let mut ds = transaction_dataset(uri, true).await?;
    let before_version = ds.version().version;
    assert!(ds.manifest.is_lsm());
    assert!(!ds.manifest.uses_stable_row_ids());
    assert!(!ds.manifest.uses_non_reusable_field_ids());

    if row_ids {
        ds.migrate_to_stable_row_ids().await?;
    } else {
        ds.migrate_to_non_reusable_field_ids().await?;
    }
    assert!(ds.manifest.is_lsm());
    assert_eq!(ds.version().version, before_version + 1);
    assert_eq!(ds.manifest.uses_stable_row_ids(), row_ids);
    assert_eq!(ds.manifest.uses_non_reusable_field_ids(), !row_ids);

    let fresh = Dataset::open(uri).await?;
    assert!(fresh.manifest.is_lsm());
    assert_eq!(fresh.version().version, before_version + 1);
    assert_eq!(fresh.manifest.uses_stable_row_ids(), row_ids);
    assert_eq!(fresh.manifest.uses_non_reusable_field_ids(), !row_ids);
    fresh.validate().await?;
    assert_eq!(
        collect_ids(&fresh.scan().try_into_batch().await?),
        [0, 1, 2]
    );
    Ok(())
}

#[derive(Debug, Default)]
struct ScopedReadSstTracker {
    sst_paths: std::sync::Mutex<std::collections::BTreeSet<String>>,
}

impl ScopedReadSstTracker {
    fn reset(&self) {
        self.sst_paths.lock().unwrap().clear();
    }

    fn distinct_sst_paths(&self) -> Vec<String> {
        self.sst_paths.lock().unwrap().iter().cloned().collect()
    }
}

#[derive(Debug)]
struct ScopedReadCountingWrapper {
    tracker: Arc<ScopedReadSstTracker>,
}

impl lance_io::storage::BackendWrapper for ScopedReadCountingWrapper {
    fn wrap(
        &self,
        _store_prefix: &str,
        original: Arc<dyn lance_io::storage::StorageBackend>,
    ) -> Arc<dyn lance_io::storage::StorageBackend> {
        let tracker = Arc::clone(&self.tracker);
        let mut policy = lance_io::utils::testing::ProxyBackendPolicy::new();
        policy.set_before_policy(
            "count_sst",
            Arc::new(move |method, location| {
                if matches!(method, "get_opts" | "get_ranges")
                    && location.as_ref().contains("/_meta/sst/")
                {
                    tracker
                        .sst_paths
                        .lock()
                        .unwrap()
                        .insert(location.as_ref().to_string());
                }
                Ok(())
            }),
        );
        Arc::new(lance_io::utils::testing::ProxyBackend::new(
            original,
            Arc::new(std::sync::Mutex::new(policy)),
        ))
    }
}

async fn write_multi_fragment_dataset_for_scoped_reads(uri: &str, lsm: bool) -> Result<Dataset> {
    let mut ds = {
        let batch = make_batch(0, 1);
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        Dataset::write(
            reader,
            uri,
            Some(WriteParams {
                mode: WriteMode::Create,
                ..Default::default()
            }),
        )
        .await?
    };
    let mut start = 1;
    for row_count in 2..=8 {
        let batch = make_batch(start, row_count);
        start += row_count as i32;
        let schema = batch.schema();
        let reader = RecordBatchIterator::new(vec![Ok(batch)].into_iter(), schema);
        ds.append(reader, None).await?;
    }
    if lsm {
        let cfg = LsmConfig {
            inline_micro_table_bytes: 0,
            leaf_entries: 1,
            sst_leaves: 2,
            ..LsmConfig::default()
        };
        ds.upgrade_manifest_to_lsm(Some(cfg.clone())).await?;
        let _ = ds.compact_metadata(LsmDomain::Frag, Some(cfg)).await?;
    }
    Ok(ds)
}

async fn open_fresh_tracked_dataset(
    uri: &str,
    tracker: &Arc<ScopedReadSstTracker>,
) -> Result<Dataset> {
    let wrapper: Arc<dyn lance_io::storage::BackendWrapper> = Arc::new(ScopedReadCountingWrapper {
        tracker: Arc::clone(tracker),
    });
    let params = lance_io::storage::StorageParams {
        backend_wrappers: vec![wrapper],
        ..Default::default()
    };
    crate::dataset::builder::DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(crate::session::Session::default()))
        .with_store_params(params)
        .load()
        .await
}

#[rstest]
#[case::flat(false)]
#[case::external_lsm(true)]
#[tokio::test]
async fn scoped_reads_ordering_duplicates_and_missing_ids(#[case] lsm: bool) -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let _ds = write_multi_fragment_dataset_for_scoped_reads(uri, lsm).await?;
    let ds = crate::dataset::builder::DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(crate::session::Session::default()))
        .load()
        .await?;

    // Empty input.
    assert!(ds.resolve_fragments_from_ids(&[]).await?.is_empty());
    assert_eq!(ds.count_rows_in_fragments(&[]).await?, 0);
    assert_eq!(ds.count_rows_in_existing_fragments(&[]).await?, 0);

    // Unsorted duplicate IDs must resolve in canonical sorted-deduped order
    // and count each fragment once (frag 0 -> 1 row, frag 2 -> 3 rows, frag 6 -> 7 rows).
    let query = [6, 0, 2, 6, 0];
    let resolved = ds.resolve_fragments_from_ids(&query).await?;
    let got_ids: Vec<usize> = resolved.iter().map(|f| f.id()).collect();
    assert_eq!(got_ids, vec![0, 2, 6]);
    assert_eq!(ds.count_rows_in_fragments(&query).await?, 1 + 3 + 7);
    assert_eq!(
        ds.count_rows_in_existing_fragments(&query).await?,
        1 + 3 + 7
    );

    // Missing IDs: rejected by resolve_fragments_from_ids and count_rows_in_fragments,
    // skipped by count_rows_in_existing_fragments (even when unsorted/duplicated).
    let mixed = [5, 999, 1, 5, 1000, 1];
    let err = ds.resolve_fragments_from_ids(&mixed).await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    assert!(err.to_string().contains("Unknown fragment id 999"), "{err}");

    let err = ds.count_rows_in_fragments(&mixed).await.unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    assert!(err.to_string().contains("Unknown fragment id 999"), "{err}");

    // frag 1 -> 2 rows, frag 5 -> 6 rows.
    assert_eq!(ds.count_rows_in_existing_fragments(&mixed).await?, 2 + 6);
    Ok(())
}

#[tokio::test]
async fn scoped_reads_external_lsm_pack_locality_and_storage_error_propagation() -> Result<()> {
    let dir = tempdir()?;
    let uri = dir.path().to_str().unwrap();
    let ds = write_multi_fragment_dataset_for_scoped_reads(uri, true).await?;

    let loaded_sb = ds.lsm_reader().load_superblock(&ds.manifest).await?;
    let l2_packs = &loaded_sb
        .superblock
        .fragment_root
        .as_ref()
        .unwrap()
        .l2_packs;
    assert_eq!(
        l2_packs.len(),
        4,
        "expected 8 fragments across 4 distinct SST packs"
    );

    // 1. Pack locality on cold fresh open: requesting fragments [0, 1] reads only pack 0.
    let tracker = Arc::new(ScopedReadSstTracker::default());
    let cold_resolve = open_fresh_tracked_dataset(uri, &tracker).await?;
    tracker.reset();
    let frags = cold_resolve.resolve_fragments_from_ids(&[1, 0, 1]).await?;
    assert_eq!(frags.iter().map(|f| f.id()).collect::<Vec<_>>(), vec![0, 1]);
    let resolve_ssts = tracker.distinct_sst_paths();
    assert_eq!(
        resolve_ssts.len(),
        1,
        "resolve_fragments_from_ids([1, 0, 1]) should only read 1 SST pack, got {resolve_ssts:?}"
    );

    let cold_count = open_fresh_tracked_dataset(uri, &tracker).await?;
    tracker.reset();
    assert_eq!(cold_count.count_rows_in_fragments(&[1, 0, 1]).await?, 3);
    let count_ssts = tracker.distinct_sst_paths();
    assert_eq!(
        count_ssts.len(),
        1,
        "count_rows_in_fragments([1, 0, 1]) should only read 1 SST pack, got {count_ssts:?}"
    );

    let cold_existing = open_fresh_tracked_dataset(uri, &tracker).await?;
    tracker.reset();
    assert_eq!(
        cold_existing
            .count_rows_in_existing_fragments(&[1, 999, 0])
            .await?,
        3
    );
    let existing_ssts = tracker.distinct_sst_paths();
    assert_eq!(
        existing_ssts.len(),
        1,
        "count_rows_in_existing_fragments([1, 999, 0]) should only read 1 SST pack, got {existing_ssts:?}"
    );

    // 2. Storage-error propagation without panic: remove pack 0 and verify all three
    //    async scoped-read helpers return Err instead of panicking.
    let pack0_rel = l2_packs[0]
        .object
        .as_ref()
        .expect("pack 0 object ref")
        .relative_path
        .clone();
    let pack0_fs_path = dir.path().join(&pack0_rel);
    std::fs::remove_file(&pack0_fs_path)?;

    let broken = crate::dataset::builder::DatasetBuilder::from_uri(uri)
        .with_session(Arc::new(crate::session::Session::default()))
        .load()
        .await?;
    assert!(broken.resolve_fragments_from_ids(&[0]).await.is_err());
    assert!(broken.count_rows_in_fragments(&[0]).await.is_err());
    assert!(broken.count_rows_in_existing_fragments(&[0]).await.is_err());
    // Unrelated pack remains readable.
    assert_eq!(broken.count_rows_in_fragments(&[7]).await?, 8);
    Ok(())
}
