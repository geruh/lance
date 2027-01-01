// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Compaction flush and merge publication race tests for Manifest LSM.

use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::Operation;
use lance::dataset::{WriteMode, WriteParams};
use lance_io::storage::{Path, Storage};
use lance_table::format::manifest_lsm::validate_superblock;
use lance_table::format::{
    IndexMetadata, LsmDomain, Manifest, Transaction as TableTransaction, pb,
};
use lance_table::io::commit::{
    CommitError, CommitHandler, ManifestLocation, ManifestNamingScheme, ManifestWriter,
};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::transaction::{CompactFlush, CompactMerge};

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]))
}

type BeforeFirstCommitFn = Box<
    dyn FnOnce(String) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send,
>;

struct BeforeFirstCommitHook(Mutex<Option<BeforeFirstCommitFn>>);

impl std::fmt::Debug for BeforeFirstCommitHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BeforeFirstCommitHook")
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct RaceCommitHandler {
    inner: Arc<dyn CommitHandler>,
    uri: String,
    attempts: Mutex<Vec<(String, u64, bool)>>,
    before_first_commit: BeforeFirstCommitHook,
}

#[lance_derive::async_trait]
impl CommitHandler for RaceCommitHandler {
    fn is_manifest_write_once(&self) -> bool {
        self.inner.is_manifest_write_once()
    }

    fn is_version_not_found_definitive(&self) -> bool {
        self.inner.is_version_not_found_definitive()
    }

    async fn commit(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<TableTransaction>,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        self.inner
            .commit(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
            )
            .await
    }

    async fn commit_with_transaction_id(
        &self,
        manifest: &mut Manifest,
        indices: Option<Vec<IndexMetadata>>,
        base_path: &Path,
        object_store: &Storage,
        manifest_writer: ManifestWriter,
        naming_scheme: ManifestNamingScheme,
        transaction: Option<TableTransaction>,
        transaction_uuid: &str,
        read_version: u64,
    ) -> std::result::Result<ManifestLocation, CommitError> {
        let first = {
            let mut attempts = self.attempts.lock().unwrap();
            attempts.push((
                transaction_uuid.to_owned(),
                read_version,
                transaction.is_some(),
            ));
            attempts.len() == 1
        };
        if first {
            let hook = self.before_first_commit.0.lock().unwrap().take();
            if let Some(hook) = hook {
                hook(self.uri.clone()).await;
            }
        }
        self.inner
            .commit_with_transaction_id(
                manifest,
                indices,
                base_path,
                object_store,
                manifest_writer,
                naming_scheme,
                transaction,
                transaction_uuid,
                read_version,
            )
            .await
    }
}

async fn open_racing_with_hook<F, Fut>(uri: &str, hook: F) -> (Dataset, Arc<RaceCommitHandler>)
where
    F: FnOnce(String) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let plain = Dataset::open(uri).await.unwrap();
    let handler = Arc::new(RaceCommitHandler {
        inner: plain.commit_handler(),
        uri: uri.to_string(),
        attempts: Mutex::default(),
        before_first_commit: BeforeFirstCommitHook(Mutex::new(Some(Box::new(move |uri| {
            Box::pin(hook(uri))
        })))),
    });
    let ds = DatasetBuilder::from_uri(uri)
        .with_commit_handler(handler.clone())
        .load()
        .await
        .unwrap();
    (ds, handler)
}

fn batch_ids(ids: &[i32]) -> RecordBatch {
    RecordBatch::try_new(schema(), vec![Arc::new(Int32Array::from(ids.to_vec()))]).unwrap()
}

async fn create_fragments(uri: &str, fragment_rows: &[&[i32]]) -> Dataset {
    assert!(!fragment_rows.is_empty());
    let rows_per_file = fragment_rows[0].len();
    let batches: Vec<_> = fragment_rows
        .iter()
        .map(|rows| Ok(batch_ids(rows)))
        .collect();
    let reader = RecordBatchIterator::new(batches, schema());
    let ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            max_rows_per_file: rows_per_file,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        ds.load_all_fragments().await.unwrap().len(),
        fragment_rows.len()
    );
    ds
}

async fn append_ids(ds: &mut Dataset, ids: &[i32]) {
    let reader = RecordBatchIterator::new([Ok(batch_ids(ids))], schema());
    ds.append(
        reader,
        Some(WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
}

/// Pure `L0 -> L1` flush configuration for external-L2 tables: flushes the
/// pending L0 tail without triggering any L1 merge, selective L2 rewrite, or
/// L2 coalescing.
fn pure_flush_config() -> LsmConfig {
    LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l1_runs: 16,
        l2_rewrite_ratio: 100.0,
        max_pending_age_versions: 0,
        min_l2_pack_fill_ratio: 0.0,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 1000,
        sst_leaves: 4,
        ..Default::default()
    }
}

/// Background `MergeL1` configuration that splits an 8-fragment L2 pack into
/// 4-fragment packs (`leaf_entries * sst_leaves = 4`) without coalescing,
/// leaving any active L0 tail untouched.
fn merge_split_l2_config() -> LsmConfig {
    LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        min_l2_pack_fill_ratio: 0.0,
        compaction_policy: CompactionPolicy::MergeL1,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }
}

fn frag_bucket_id(fragment_id: u64, l2_packs: &[pb::FragmentBasePackRef]) -> usize {
    let pos = l2_packs.partition_point(|p| p.max_fragment_id < fragment_id);
    if let Some(pack) = l2_packs.get(pos)
        && fragment_id >= pack.min_fragment_id
    {
        pos * 2 + 1
    } else {
        pos * 2
    }
}

fn assert_l1_partitions_non_crossing(frag_root: &pb::FragmentDomainRoot) {
    for run in &frag_root.l1_runs {
        for part in &run.partitions {
            assert_eq!(
                frag_bucket_id(part.min_fragment_id, &frag_root.l2_packs),
                frag_bucket_id(part.max_fragment_id, &frag_root.l2_packs),
                "L1 partition [{}, {}] crosses an L2 pack boundary in {:?}",
                part.min_fragment_id,
                part.max_fragment_id,
                frag_root
                    .l2_packs
                    .iter()
                    .map(|p| (p.min_fragment_id, p.max_fragment_id))
                    .collect::<Vec<_>>(),
            );
        }
    }
}

async fn load_and_validate_frag_root(ds: &Dataset) -> pb::FragmentDomainRoot {
    let loaded = ds
        .lsm_reader()
        .load_superblock(ds.manifest())
        .await
        .unwrap();
    validate_superblock(
        &loaded.superblock,
        ds.version_id(),
        ds.manifest().max_fragment_id,
    )
    .unwrap();
    let frag_root = loaded
        .superblock
        .fragment_root
        .expect("fragment_root present");
    assert_l1_partitions_non_crossing(&frag_root);
    frag_root
}

async fn read_sorted_ids(ds: &Dataset) -> Vec<i32> {
    let rows = ds.scan().try_into_batch().await.unwrap();
    let mut ids = rows["id"].as_primitive::<Int32Type>().values().to_vec();
    ids.sort_unstable();
    ids
}

async fn assert_rows_and_history(uri: &str, expected_ids: &[i32], check_versions: &[u64]) {
    let head = Dataset::open(uri).await.unwrap();
    assert_eq!(head.count_rows(None).await.unwrap(), expected_ids.len());
    assert_eq!(read_sorted_ids(&head).await, expected_ids);
    for &version in check_versions {
        let hist = head.checkout_version(version).await.unwrap();
        assert_eq!(hist.count_rows(None).await.unwrap(), expected_ids.len());
        assert_eq!(read_sorted_ids(&hist).await, expected_ids);
    }
}

/// Builds a deterministic real-table snapshot at `v7` with:
/// - 1 external L2 pack covering fragments `[0..=7]` (2 rows each)
/// - 1 L1 run `[3, 4]` touching fragment `0` (delete `id = 0`) and fragment `8` (append `[80, 81]`)
/// - 2 pending L0 entries `[6, 7]` deleting `id = 20` (fragment `2`) and `id = 60` (fragment `6`)
///
/// Because fragments `2` and `6` lie inside the single L2 pack `[0..=7]`, a flush
/// planned at `v7` writes one L1 partition spanning `[2, 6]`. A `MergeL1` with
/// `target_pack_entries = 4` splits `[0..=7]` into `[0..=3]` and `[4..=7]` (plus `[8..=8]`),
/// so `[2, 6]` crosses the new pack boundary and must be split on rebase in both directions.
async fn setup_single_pack_with_l1_and_l0(uri: &str) -> Vec<i32> {
    let mut ds = create_fragments(
        uri,
        &[
            &[0, 1],
            &[10, 11],
            &[20, 21],
            &[30, 31],
            &[40, 41],
            &[50, 51],
            &[60, 61],
            &[70, 71],
        ],
    )
    .await;
    assert_eq!(ds.version_id(), 1);

    // v2: 1 external L2 pack covering all 8 fragments `[0..=7]`.
    ds.upgrade_manifest_to_lsm(Some(LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        min_l2_pack_fill_ratio: 0.0,
        leaf_entries: 4,
        sst_leaves: 2,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(ds.version_id(), 2);

    // v3..v4: mutate frag 0 + append frag 8, then v5 pure flush -> L1 run [3, 4].
    assert_eq!(ds.delete("id = 0").await.unwrap().num_deleted_rows, 1);
    assert_eq!(ds.version_id(), 3);
    append_ids(&mut ds, &[80, 81]).await;
    assert_eq!(ds.version_id(), 4);
    assert!(
        ds.compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
            .await
            .unwrap()
    );
    assert_eq!(ds.version_id(), 5);
    let v5_root = load_and_validate_frag_root(&ds).await;
    assert_eq!(v5_root.l2_packs.len(), 1);
    assert_eq!(v5_root.l1_runs.len(), 1);
    assert_eq!(
        (v5_root.l1_runs[0].min_seq, v5_root.l1_runs[0].max_seq),
        (3, 4)
    );
    assert_eq!(v5_root.materialized_seq, 4);

    // v6..v7: L0 entries touching fragments 2 and 6 (opposite halves of `[0..=7]`).
    assert_eq!(ds.delete("id = 20").await.unwrap().num_deleted_rows, 1);
    assert_eq!(ds.delete("id = 60").await.unwrap().num_deleted_rows, 1);
    assert_eq!(ds.version_id(), 7);

    let lsm = ds.manifest().manifest_lsm.as_ref().unwrap();
    assert_eq!(lsm.fragment_l0_tail.len(), 2);

    vec![1, 10, 11, 21, 30, 31, 40, 41, 50, 51, 61, 70, 71, 80, 81]
}

// Test 1: A merge lands after someone else's flush.
#[tokio::test]
async fn compact_metadata_merge_lands_after_concurrent_flush() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let expected_ids = setup_single_pack_with_l1_and_l0(uri).await;

    let (mut merge_ds, handler) = open_racing_with_hook(uri, |uri| async move {
        let mut flush_ds = Dataset::open(&uri).await.unwrap();
        assert!(
            flush_ds
                .compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
                .await
                .unwrap()
        );
    })
    .await;

    assert!(
        merge_ds
            .compact_metadata(LsmDomain::Frag, Some(merge_split_l2_config()))
            .await
            .unwrap()
    );
    assert_eq!(merge_ds.version_id(), 9);
    assert_eq!(
        handler.attempts.lock().unwrap().len(),
        2,
        "merge must rebase onto the concurrent flush in one retry without replanning"
    );

    let head = Dataset::open(uri).await.unwrap();
    assert_eq!(head.version_id(), 9);

    // v8: concurrent pure flush created one crossing L1 partition `[2, 6]` over single pack `[0..=7]`.
    let v8_tx = head.read_transaction_by_version(8).await.unwrap().unwrap();
    assert_eq!(v8_tx.read_version, 7);
    assert_eq!(
        v8_tx.operation,
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: Some(CompactFlush {
                from_seq: 4,
                to_seq: 7,
            }),
            merge: None,
        }
    );
    let v8_ds = head.checkout_version(8).await.unwrap();
    let v8_root = load_and_validate_frag_root(&v8_ds).await;
    assert_eq!(v8_root.l2_packs.len(), 1);
    assert_eq!(v8_root.l1_runs.len(), 2);
    assert_eq!(v8_root.l1_runs[1].partitions.len(), 1);
    assert_eq!(
        (
            v8_root.l1_runs[1].partitions[0].min_fragment_id,
            v8_root.l1_runs[1].partitions[0].max_fragment_id,
        ),
        (2, 6)
    );

    // v9: merge landed on top of v8, split L2 into >= 2 packs, kept v8's flush watermark
    //     and split v8's `[2, 6]` L1 partition into non-crossing `[2, 2]` and `[6, 6]`.
    let v9_tx = head.read_transaction_by_version(9).await.unwrap().unwrap();
    assert_eq!(v9_tx.read_version, 7);
    assert_eq!(
        v9_tx.operation,
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: None,
            merge: Some(CompactMerge {
                min_seq: 3,
                max_seq: 4,
            }),
        }
    );
    let v9_root = load_and_validate_frag_root(&head).await;
    assert_eq!(v9_root.materialized_seq, 7);
    assert!(
        v9_root.l2_packs.len() >= 2,
        "expected merge to split L2 into >= 2 packs, got {}",
        v9_root.l2_packs.len()
    );
    assert_eq!(v9_root.l1_runs.len(), 1);
    assert_eq!(
        (v9_root.l1_runs[0].min_seq, v9_root.l1_runs[0].max_seq),
        (6, 7)
    );
    let part_ranges: Vec<(u64, u64)> = v9_root.l1_runs[0]
        .partitions
        .iter()
        .map(|p| (p.min_fragment_id, p.max_fragment_id))
        .collect();
    assert_eq!(part_ranges, vec![(2, 2), (6, 6)]);
    assert!(
        head.manifest()
            .manifest_lsm
            .as_ref()
            .unwrap()
            .fragment_l0_tail
            .is_empty()
    );

    assert_rows_and_history(uri, &expected_ids, &[7, 8, 9]).await;
}

// Test 2: A flush lands after someone else's merge moved the L2 packs.
#[tokio::test]
async fn compact_metadata_flush_lands_after_concurrent_merge_moved_l2() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();
    let expected_ids = setup_single_pack_with_l1_and_l0(uri).await;

    let (mut flush_ds, handler) = open_racing_with_hook(uri, |uri| async move {
        let mut merge_ds = Dataset::open(&uri).await.unwrap();
        assert!(
            merge_ds
                .compact_metadata(LsmDomain::Frag, Some(merge_split_l2_config()))
                .await
                .unwrap()
        );
    })
    .await;

    assert!(
        flush_ds
            .compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
            .await
            .unwrap()
    );
    assert_eq!(flush_ds.version_id(), 9);
    assert_eq!(
        handler.attempts.lock().unwrap().len(),
        2,
        "flush must rebase onto the concurrent merge in one retry without replanning"
    );

    let head = Dataset::open(uri).await.unwrap();
    assert_eq!(head.version_id(), 9);

    // v8: concurrent merge moved/split L2 packs and drained L1 run `[3, 4]`, preserving L0 tail.
    let v8_tx = head.read_transaction_by_version(8).await.unwrap().unwrap();
    assert_eq!(v8_tx.read_version, 7);
    assert_eq!(
        v8_tx.operation,
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: None,
            merge: Some(CompactMerge {
                min_seq: 3,
                max_seq: 4,
            }),
        }
    );
    let v8_ds = head.checkout_version(8).await.unwrap();
    let v8_root = load_and_validate_frag_root(&v8_ds).await;
    assert!(v8_root.l2_packs.len() >= 2);
    assert!(v8_root.l1_runs.is_empty());
    assert_eq!(v8_root.materialized_seq, 4);

    // v9: flush landed on top of v8, preserved v8's new L2 packs verbatim, and split its
    //     pre-merge `[2, 6]` partition into non-crossing `[2, 2]` and `[6, 6]`.
    let v9_tx = head.read_transaction_by_version(9).await.unwrap().unwrap();
    assert_eq!(v9_tx.read_version, 7);
    assert_eq!(
        v9_tx.operation,
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: Some(CompactFlush {
                from_seq: 4,
                to_seq: 7,
            }),
            merge: None,
        }
    );
    let v9_root = load_and_validate_frag_root(&head).await;
    assert_eq!(v9_root.l2_packs, v8_root.l2_packs);
    assert_eq!(v9_root.materialized_seq, 7);
    assert_eq!(v9_root.l1_runs.len(), 1);
    assert_eq!(
        (v9_root.l1_runs[0].min_seq, v9_root.l1_runs[0].max_seq),
        (6, 7)
    );
    let part_ranges: Vec<(u64, u64)> = v9_root.l1_runs[0]
        .partitions
        .iter()
        .map(|p| (p.min_fragment_id, p.max_fragment_id))
        .collect();
    assert_eq!(part_ranges, vec![(2, 2), (6, 6)]);
    assert!(
        head.manifest()
            .manifest_lsm
            .as_ref()
            .unwrap()
            .fragment_l0_tail
            .is_empty()
    );

    assert_rows_and_history(uri, &expected_ids, &[7, 8, 9]).await;
}

// Test 3: A merge that only combines small L2 packs (`min_seq = 0, max_seq = 0`).
#[tokio::test]
async fn compact_metadata_l2_only_small_pack_combine() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();

    // v1: 8 fragments `[0..=7]`, 2 rows each.
    let mut ds = create_fragments(
        uri,
        &[
            &[0, 1],
            &[10, 11],
            &[20, 21],
            &[30, 31],
            &[40, 41],
            &[50, 51],
            &[60, 61],
            &[70, 71],
        ],
    )
    .await;

    // v2: upgrade into 2 external L2 packs: Pack 0 `[0..=3]` (4 entries), Pack 1 `[4..=7]` (4 entries).
    ds.upgrade_manifest_to_lsm(Some(LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        min_l2_pack_fill_ratio: 0.0,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(load_and_validate_frag_root(&ds).await.l2_packs.len(), 2);

    // v3: remove fragments 2, 3, 6, 7 completely; v4 FullDrain with coalescing disabled leaves
    //     2 adjacent underfilled packs of 2 entries each (`[0..=1]` and `[4..=5]`), empty L1 & L0.
    assert_eq!(
        ds.delete("id IN (20, 21, 30, 31, 60, 61, 70, 71)")
            .await
            .unwrap()
            .num_deleted_rows,
        8
    );
    assert!(
        ds.compact_metadata(
            LsmDomain::Frag,
            Some(LsmConfig {
                inline_superblock_bytes: 0,
                inline_micro_table_bytes: 0,
                inline_l0_bytes: 0,
                min_l2_pack_fill_ratio: 0.0,
                compaction_policy: CompactionPolicy::FullDrain,
                leaf_entries: 2,
                sst_leaves: 2,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    );
    let v_before = ds.version_id();
    let root_before = load_and_validate_frag_root(&ds).await;
    assert_eq!(root_before.l2_packs.len(), 2);
    assert_eq!(root_before.l2_packs[0].num_entries, 2);
    assert_eq!(root_before.l2_packs[1].num_entries, 2);
    assert!(root_before.l1_runs.is_empty());
    assert!(
        ds.manifest()
            .manifest_lsm
            .as_ref()
            .unwrap()
            .fragment_l0_tail
            .is_empty()
    );

    // v_before + 1: L2-only small-pack combine merge (`flush: None, merge: Some(0, 0)`).
    assert!(
        ds.compact_metadata(
            LsmDomain::Frag,
            Some(LsmConfig {
                inline_superblock_bytes: 0,
                inline_micro_table_bytes: 0,
                inline_l0_bytes: 0,
                min_l2_pack_fill_ratio: 0.5,
                compaction_policy: CompactionPolicy::Default,
                leaf_entries: 2,
                sst_leaves: 2,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    );
    let v_after = ds.version_id();
    assert_eq!(v_after, v_before + 1);

    let head = Dataset::open(uri).await.unwrap();
    let tx = head
        .read_transaction_by_version(v_after)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(tx.read_version, v_before);
    assert_eq!(
        tx.operation,
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: None,
            merge: Some(CompactMerge {
                min_seq: 0,
                max_seq: 0,
            }),
        }
    );

    let root_after = load_and_validate_frag_root(&head).await;
    assert_eq!(root_after.l2_packs.len(), 1);
    assert_eq!(root_after.l2_packs[0].min_fragment_id, 0);
    assert_eq!(root_after.l2_packs[0].max_fragment_id, 5);
    assert_eq!(root_after.l2_packs[0].num_entries, 4);
    assert!(root_after.l1_runs.is_empty());
    assert_eq!(root_after.materialized_seq, root_before.materialized_seq);
    assert!(
        head.manifest()
            .manifest_lsm
            .as_ref()
            .unwrap()
            .fragment_l0_tail
            .is_empty()
    );

    let expected_ids = vec![0, 1, 10, 11, 40, 41, 50, 51];
    assert_rows_and_history(uri, &expected_ids, &[v_before, v_after]).await;
}

// Test 4: One `CompactMetadata` that does both flush and merge.
#[tokio::test]
async fn compact_metadata_combined_flush_and_merge() {
    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().to_str().unwrap();

    // v1: 4 fragments `[0..=3]`, 2 rows each.
    let mut ds = create_fragments(uri, &[&[0, 1], &[10, 11], &[20, 21], &[30, 31]]).await;

    // v2: 1 external L2 pack `[0..=3]`, materialized_seq = 2.
    ds.upgrade_manifest_to_lsm(Some(LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        min_l2_pack_fill_ratio: 0.0,
        leaf_entries: 2,
        sst_leaves: 2,
        ..Default::default()
    }))
    .await
    .unwrap();
    assert_eq!(ds.version_id(), 2);

    // v3 delete + v4 pure flush -> L1 run `[3, 3]`, materialized_seq = 3.
    assert_eq!(ds.delete("id = 0").await.unwrap().num_deleted_rows, 1);
    assert!(
        ds.compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
            .await
            .unwrap()
    );
    assert_eq!(ds.version_id(), 4);

    // v5 append + v6 delete -> pending L0 tail `[5, 6]`.
    append_ids(&mut ds, &[40, 41]).await;
    assert_eq!(ds.delete("id = 20").await.unwrap().num_deleted_rows, 1);
    assert_eq!(ds.version_id(), 6);

    // v7: FullDrain flushes L0 `(3, 6]` AND merges existing L1 `[3, 3]` + newly flushed `[5, 6]` into L2.
    assert!(
        ds.compact_metadata(
            LsmDomain::Frag,
            Some(LsmConfig {
                inline_superblock_bytes: 0,
                inline_micro_table_bytes: 0,
                inline_l0_bytes: 0,
                min_l2_pack_fill_ratio: 0.0,
                compaction_policy: CompactionPolicy::FullDrain,
                leaf_entries: 2,
                sst_leaves: 2,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    );
    assert_eq!(ds.version_id(), 7);

    let head = Dataset::open(uri).await.unwrap();
    let tx = head.read_transaction_by_version(7).await.unwrap().unwrap();
    assert_eq!(tx.read_version, 6);
    assert_eq!(
        tx.operation,
        Operation::CompactMetadata {
            domain: LsmDomain::Frag,
            flush: Some(CompactFlush {
                from_seq: 3,
                to_seq: 6,
            }),
            merge: Some(CompactMerge {
                min_seq: 3,
                max_seq: 6,
            }),
        }
    );

    let root = load_and_validate_frag_root(&head).await;
    assert_eq!(root.materialized_seq, 6);
    assert!(root.l1_runs.is_empty());
    assert!(!root.l2_packs.is_empty());
    assert!(
        head.manifest()
            .manifest_lsm
            .as_ref()
            .unwrap()
            .fragment_l0_tail
            .is_empty()
    );

    let expected_ids = vec![1, 10, 11, 21, 30, 31, 40, 41];
    assert_rows_and_history(uri, &expected_ids, &[6, 7]).await;
}

// Test 5: Two competing flushes AND two competing merges, where the second one
//         conflicts (`Ok(false)`) and must start over on a fresh plan.
#[tokio::test]
async fn compact_metadata_two_flushes_and_two_merges_restart() {
    // ---- Subtest 5a: Two competing flushes ----
    {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();

        let mut ds = create_fragments(uri, &[&[0, 1], &[10, 11], &[20, 21], &[30, 31]]).await;
        ds.upgrade_manifest_to_lsm(Some(LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            min_l2_pack_fill_ratio: 0.0,
            leaf_entries: 2,
            sst_leaves: 2,
            ..Default::default()
        }))
        .await
        .unwrap();
        append_ids(&mut ds, &[40, 41]).await; // v3
        assert_eq!(ds.delete("id = 0").await.unwrap().num_deleted_rows, 1); // v4
        assert_eq!(ds.version_id(), 4);

        let (mut flush_loser, handler) = open_racing_with_hook(uri, |uri| async move {
            let mut flush_winner = Dataset::open(&uri).await.unwrap();
            assert!(
                flush_winner
                    .compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
                    .await
                    .unwrap()
            );
        })
        .await;

        // Loser sees conflicting flush at v5 and aborts cleanly with `Ok(false)`.
        assert!(
            !flush_loser
                .compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
                .await
                .unwrap()
        );
        assert_eq!(handler.attempts.lock().unwrap().len(), 1);
        assert_eq!(Dataset::open(uri).await.unwrap().version_id(), 5);

        // New L0 work arrives at v6; loser starts over on a fresh plan and succeeds at v7.
        let mut writer = Dataset::open(uri).await.unwrap();
        append_ids(&mut writer, &[50, 51]).await; // v6
        assert!(
            flush_loser
                .compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
                .await
                .unwrap()
        );
        assert_eq!(flush_loser.version_id(), 7);

        let head = Dataset::open(uri).await.unwrap();
        assert_eq!(head.version_id(), 7);
        assert_eq!(
            head.read_transaction_by_version(5)
                .await
                .unwrap()
                .unwrap()
                .operation,
            Operation::CompactMetadata {
                domain: LsmDomain::Frag,
                flush: Some(CompactFlush {
                    from_seq: 2,
                    to_seq: 4,
                }),
                merge: None,
            }
        );
        let v7_tx = head.read_transaction_by_version(7).await.unwrap().unwrap();
        assert_eq!(v7_tx.read_version, 6);
        assert_eq!(
            v7_tx.operation,
            Operation::CompactMetadata {
                domain: LsmDomain::Frag,
                flush: Some(CompactFlush {
                    from_seq: 4,
                    to_seq: 6,
                }),
                merge: None,
            }
        );

        let v7_root = load_and_validate_frag_root(&head).await;
        assert_eq!(v7_root.materialized_seq, 6);
        assert_eq!(v7_root.l1_runs.len(), 2);
        assert!(
            head.manifest()
                .manifest_lsm
                .as_ref()
                .unwrap()
                .fragment_l0_tail
                .is_empty()
        );
        assert_rows_and_history(uri, &[1, 10, 11, 20, 21, 30, 31, 40, 41, 50, 51], &[6, 7]).await;
    }

    // ---- Subtest 5b: Two competing merges ----
    {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().to_str().unwrap();
        let expected_ids = setup_single_pack_with_l1_and_l0(uri).await;

        let (mut merge_loser, handler) = open_racing_with_hook(uri, |uri| async move {
            let mut merge_winner = Dataset::open(&uri).await.unwrap();
            assert!(
                merge_winner
                    .compact_metadata(LsmDomain::Frag, Some(merge_split_l2_config()))
                    .await
                    .unwrap()
            );
        })
        .await;

        // Loser sees conflicting merge at v8 and aborts cleanly with `Ok(false)`.
        assert!(
            !merge_loser
                .compact_metadata(LsmDomain::Frag, Some(merge_split_l2_config()))
                .await
                .unwrap()
        );
        assert_eq!(handler.attempts.lock().unwrap().len(), 1);
        assert_eq!(Dataset::open(uri).await.unwrap().version_id(), 8);

        // Flush the preserved active L0 tail `[6, 7]` at v9 so there is fresh L1 work,
        // then have `merge_loser` start over on a fresh plan and succeed at v10.
        let mut flusher = Dataset::open(uri).await.unwrap();
        assert!(
            flusher
                .compact_metadata(LsmDomain::Frag, Some(pure_flush_config()))
                .await
                .unwrap()
        );
        assert_eq!(flusher.version_id(), 9);

        assert!(
            merge_loser
                .compact_metadata(LsmDomain::Frag, Some(merge_split_l2_config()))
                .await
                .unwrap()
        );
        assert_eq!(merge_loser.version_id(), 10);

        let head = Dataset::open(uri).await.unwrap();
        assert_eq!(head.version_id(), 10);
        assert_eq!(
            head.read_transaction_by_version(8)
                .await
                .unwrap()
                .unwrap()
                .operation,
            Operation::CompactMetadata {
                domain: LsmDomain::Frag,
                flush: None,
                merge: Some(CompactMerge {
                    min_seq: 3,
                    max_seq: 4,
                }),
            }
        );
        let v10_tx = head.read_transaction_by_version(10).await.unwrap().unwrap();
        assert_eq!(v10_tx.read_version, 9);
        assert_eq!(
            v10_tx.operation,
            Operation::CompactMetadata {
                domain: LsmDomain::Frag,
                flush: None,
                merge: Some(CompactMerge {
                    min_seq: 6,
                    max_seq: 7,
                }),
            }
        );

        let v10_root = load_and_validate_frag_root(&head).await;
        assert_eq!(v10_root.materialized_seq, 7);
        assert!(v10_root.l1_runs.is_empty());
        assert!(
            head.manifest()
                .manifest_lsm
                .as_ref()
                .unwrap()
                .fragment_l0_tail
                .is_empty()
        );

        assert_rows_and_history(uri, &expected_ids, &[7, 8, 9, 10]).await;
    }
}
