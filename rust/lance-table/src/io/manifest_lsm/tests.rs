// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end production acceptance test suite for Manifest LSM.

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::Error;
use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;
use lance_io::storage::{Path, Storage};
use roaring::RoaringBitmap;
use rstest::rstest;
use uuid::Uuid;

use crate::feature_flags::{FLAG_MANIFEST_LSM, ensure_can_read_manifest};
use crate::format::{
    BasePath, DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, IndexMetadata,
    LsmDomain, LsmSuperblockLocation, Manifest, pb,
};
use crate::io::commit::write_manifest_file_to_path;
use crate::io::manifest::read_manifest;
use crate::transaction::test_support::sample_index_metadata;

use super::*;

struct TestMapBaseResolver {
    stores: HashMap<u32, (Arc<Storage>, Path)>,
}

impl TestMapBaseResolver {
    fn single(base_id: u32, store: Arc<Storage>, root: Path) -> Self {
        let mut stores = HashMap::new();
        stores.insert(base_id, (store, root));
        Self { stores }
    }
}

#[async_trait::async_trait]
impl LsmBaseResolver for TestMapBaseResolver {
    async fn resolve_base(
        &self,
        base_id: u32,
        _base_paths: &HashMap<u32, BasePath>,
    ) -> lance_core::Result<(Arc<Storage>, Path)> {
        self.stores.get(&base_id).cloned().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", format!("Unknown test base_id {base_id}"))
        })
    }
}

fn checked_i64_delta(before: u64, after: u64, label: &str) -> lance_core::Result<i64> {
    i64::try_from(i128::from(after) - i128::from(before))
        .map_err(|_| Error::corrupt_file_named("manifest_lsm", format!("{label} overflow")))
}

fn checked_add_i64(acc: i64, delta: i64, label: &str) -> lance_core::Result<i64> {
    acc.checked_add(delta)
        .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", format!("{label} overflow")))
}

fn checked_add_i128(acc: i128, delta: i128, label: &str) -> lance_core::Result<i128> {
    acc.checked_add(delta)
        .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", format!("{label} overflow")))
}

#[allow(dead_code)]
trait LsmCommitDeltaTestExt {
    fn push_upsert(&mut self, prev: Option<&Fragment>, next: &Fragment) -> lance_core::Result<()>;
    fn push_replace_deletion(
        &mut self,
        prev: &Fragment,
        new_deletion: Option<&DeletionFile>,
    ) -> lance_core::Result<()>;
    fn push_remove(&mut self, prev: &Fragment) -> lance_core::Result<()>;
}

impl LsmCommitDeltaTestExt for LsmCommitDelta {
    fn push_upsert(&mut self, prev: Option<&Fragment>, next: &Fragment) -> lance_core::Result<()> {
        let next_counts = codec::fragment_lsm_counts(next)?;
        let action = make_upsert_frag_action(prev, next)?;
        let (frag_delta, rows_delta, files_delta, bytes_delta, del_delta) = match prev {
            Some(p) => {
                let prev_counts = codec::fragment_lsm_counts(p)?;
                (
                    0i64,
                    checked_i64_delta(
                        prev_counts.physical_rows,
                        next_counts.physical_rows,
                        "total_rows_delta",
                    )?,
                    checked_i64_delta(
                        prev_counts.data_files,
                        next_counts.data_files,
                        "data_files_delta",
                    )?,
                    i128::from(next_counts.data_file_bytes)
                        - i128::from(prev_counts.data_file_bytes),
                    checked_i64_delta(
                        prev_counts.deletion_files,
                        next_counts.deletion_files,
                        "deletion_files_delta",
                    )?,
                )
            }
            None => (
                1i64,
                checked_i64_delta(0, next_counts.physical_rows, "total_rows_delta")?,
                checked_i64_delta(0, next_counts.data_files, "data_files_delta")?,
                i128::from(next_counts.data_file_bytes),
                checked_i64_delta(0, next_counts.deletion_files, "deletion_files_delta")?,
            ),
        };
        self.frag_count_delta =
            checked_add_i64(self.frag_count_delta, frag_delta, "frag_count_delta")?;
        self.total_rows_delta =
            checked_add_i64(self.total_rows_delta, rows_delta, "total_rows_delta")?;
        self.data_files_delta =
            checked_add_i64(self.data_files_delta, files_delta, "data_files_delta")?;
        self.data_file_bytes_delta = checked_add_i128(
            self.data_file_bytes_delta,
            bytes_delta,
            "data_file_bytes_delta",
        )?;
        self.deletion_files_delta =
            checked_add_i64(self.deletion_files_delta, del_delta, "deletion_files_delta")?;
        if let Ok(id_u32) = u32::try_from(next.id) {
            self.next_max_fragment_id = self.next_max_fragment_id.max(Some(id_u32));
        }
        self.frag_actions.push(action);
        Ok(())
    }

    fn push_replace_deletion(
        &mut self,
        prev: &Fragment,
        new_deletion: Option<&DeletionFile>,
    ) -> lance_core::Result<()> {
        let action = make_replace_deletion_action(prev, new_deletion)?;
        let prev_del = u64::from(prev.deletion_file.as_ref().is_some_and(|d| !d.is_inline()));
        let next_del = u64::from(new_deletion.is_some_and(|d| !d.is_inline()));
        let del_delta = checked_i64_delta(prev_del, next_del, "deletion_files_delta")?;
        self.deletion_files_delta =
            checked_add_i64(self.deletion_files_delta, del_delta, "deletion_files_delta")?;
        self.frag_actions.push(action);
        Ok(())
    }

    fn push_remove(&mut self, prev: &Fragment) -> lance_core::Result<()> {
        let prev_counts = codec::fragment_lsm_counts(prev)?;
        let action = make_remove_frag_action(prev)?;
        let rows_delta = checked_i64_delta(prev_counts.physical_rows, 0, "total_rows_delta")?;
        let files_delta = checked_i64_delta(prev_counts.data_files, 0, "data_files_delta")?;
        let bytes_delta = -i128::from(prev_counts.data_file_bytes);
        let del_delta = checked_i64_delta(prev_counts.deletion_files, 0, "deletion_files_delta")?;

        self.frag_count_delta = checked_add_i64(self.frag_count_delta, -1, "frag_count_delta")?;
        self.total_rows_delta =
            checked_add_i64(self.total_rows_delta, rows_delta, "total_rows_delta")?;
        self.data_files_delta =
            checked_add_i64(self.data_files_delta, files_delta, "data_files_delta")?;
        self.data_file_bytes_delta = checked_add_i128(
            self.data_file_bytes_delta,
            bytes_delta,
            "data_file_bytes_delta",
        )?;
        self.deletion_files_delta =
            checked_add_i64(self.deletion_files_delta, del_delta, "deletion_files_delta")?;
        self.frag_actions.push(action);
        Ok(())
    }
}

fn test_schema() -> Schema {
    let arrow = ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int64, false),
        ArrowField::new("val", DataType::Utf8, true),
    ]);
    Schema::try_from(&arrow).unwrap()
}

fn make_frag(id: u64, rows: usize, deleted: Option<usize>) -> Fragment {
    let mut df = DataFile::new(
        format!("{id:08x}-data.lance"),
        vec![0, 1],
        vec![0, 1],
        ConcreteFileVersion::V2_2,
        NonZero::new(8192),
        None,
    );
    df.file_metadata_size_bytes = NonZero::new(256);
    let deletion_file = deleted.map(|d| DeletionFile {
        read_version: 1,
        id: id + 100,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(d),
        base_id: None,
        path: None,
        inline: None,
    });
    Fragment {
        id,
        files: vec![df],
        deletion_file,
        physical_rows: Some(rows),
        row_id_meta: None,
        created_at_version_meta: None,
        last_updated_at_version_meta: None,
        overlays: vec![],
        clustering_id: None,
        metadata: HashMap::new(),
    }
}

fn make_flat_manifest(version: u64, frags: Vec<Fragment>) -> Manifest {
    let mut m = Manifest::new(
        test_schema(),
        Arc::new(frags.clone()),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    m.version = version;
    m.timestamp_nanos = version as u128 * 1_000_000_000;
    m.max_fragment_id = frags.iter().map(|f| f.id as u32).max();
    m
}

#[allow(dead_code)]
fn external_lsm_config() -> LsmConfig {
    LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0, // Force external SSTs so L2/L1/L0 paths are exercised.
        inline_l0_bytes: 4 * 1024,
        max_l0_entries: 16,
        max_l1_runs: 2,
        l2_rewrite_ratio: 0.25,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 8,
        sst_leaves: 2, // 16 fragments per SST -> multiple SSTs on small fast tests!
        ..Default::default()
    }
}

fn empty_commit_delta(version: u64) -> LsmCommitDelta {
    LsmCommitDelta {
        version,
        timestamp_nanos: u128::from(version) * 1_000_000_000,
        frag_actions: vec![],
        frag_count_delta: 0,
        total_rows_delta: 0,
        data_files_delta: 0,
        data_file_bytes_delta: 0,
        deletion_files_delta: 0,
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id: None,
        next_row_id: 0,
        next_max_allocated_field_id: None,
        next_max_clustering_id: 0,
        transaction_file: None,
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    }
}

fn append_test_fragment(delta: &mut LsmCommitDelta, parent: &Manifest, id: u64) {
    delta.next_max_fragment_id = parent.max_fragment_id.max(Some(id as u32));
    delta.push_upsert(None, &make_frag(id, 10, None)).unwrap();
}

#[tokio::test]
async fn backfill_larger_than_flush_budget_rebuilds_the_base() -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig {
        max_decoded_compaction_bytes: 4096,
        inline_l0_bytes: 0,
        max_l0_entries: 1,
        ..external_lsm_config()
    };
    let mut fragments: Vec<_> = (0..17).map(|id| make_frag(id, 10, None)).collect();
    for f in &mut fragments {
        f.files[0].fields = Arc::from([0]);
        f.files[0].column_indices = Arc::from([0]);
    }
    let flat = make_flat_manifest(1, fragments.clone());
    let index = sample_index_metadata("before");
    let parent = cutover_flat_to_lsm(&store, &base, &flat, &[index], 2, 2, &cfg).await?;
    let mut delta = empty_commit_delta(3);
    delta.idx_actions.push(add_test_index("after"));
    for f in &mut fragments[..16] {
        let mut file = f.files[0].clone();
        file.path = format!("{}-backfill.lance", f.id);
        file.fields = Arc::from([1]);
        f.files.push(file);
        delta.push_upsert(Some(&flat.fragments[f.id as usize]), f)?;
    }
    let next = build_lsm_commit_manifest(&store, &base, &reader, &parent, delta, &cfg).await?;
    let root = next.manifest_lsm.as_ref().unwrap();
    assert!(root.fragment_l0_tail.is_empty() && root.index_l0_tail.is_empty());
    assert_eq!(reader.resolve_all_indices(&next).await?.len(), 2);
    assert_eq!(reader.resolve_all_indices(&parent).await?.len(), 1);
    assert_eq!(reader.resolve_all_fragments(&next).await?, fragments);
    assert_eq!(
        reader.resolve_all_fragments(&parent).await?,
        *flat.fragments
    );
    Ok(())
}

fn add_test_index(name: &str) -> pb::IndexDeltaAction {
    let idx = sample_index_metadata(name);
    make_upsert_idx_action(&idx, crate::feature_flags::CoveringContract::Suffix, false).unwrap()
}

/// Shallow clone nested `base_id` inheritance & GC reachability (`collect_reachable_files`).
#[tokio::test]
async fn test_shallow_clone_nested_base_id_and_gc_reachability() {
    let (store, root) = Storage::from_uri("memory://lsm-clone-gc").await.unwrap();
    let store = Arc::new(store);
    let src_base = root.clone().join("src_table");
    let dst_base = root.clone().join("dst_clone");
    let cfg = external_lsm_config();

    let flat_v1 = make_flat_manifest(1, (0..10u64).map(|id| make_frag(id, 50, None)).collect());
    let src_lsm = cutover_flat_to_lsm(&store, &src_base, &flat_v1, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();

    // O(1) shallow clone: stamps base_id = Some(0) ONLY on outer Superblock ref; nested SSTs keep None!
    let cloned = src_lsm.shallow_clone(
        Some("main".into()),
        src_base.to_string(),
        0,
        Some("feat".into()),
        "1-clone.txn".into(),
    );
    assert!(cloned.is_lsm());
    assert!(matches!(
        &cloned.manifest_lsm.as_ref().unwrap().superblock,
        LsmSuperblockLocation::External(obj) if obj.base_id == Some(0)
    ));

    // Read cloned table from `dst_base` with ZERO copied SSTs!
    let dst_reader = LsmManifestReader::new(Arc::clone(&store), dst_base).with_base_resolver(
        Arc::new(TestMapBaseResolver::single(0, Arc::clone(&store), src_base)),
    );
    let reachable = dst_reader.collect_reachable_files(&cloned).await.unwrap();
    assert_eq!(reachable.fragments.len(), 10);
    // Every fragment's DataFile must inherit effective base_id = Some(0) (pointing at src_table)!
    assert!(
        reachable
            .fragments
            .iter()
            .all(|f| f.files.iter().all(|df| df.base_id == Some(0)))
    );
    // Every reachable `_meta/` object (Superblock + SST) must be attributed to base_id = Some(0)!
    assert!(!reachable.meta_objects.is_empty());
    assert!(
        reachable
            .meta_objects
            .iter()
            .all(|(bid, path)| *bid == Some(0) && path.starts_with("_meta/"))
    );
}

/// Corrupt input rejection suite (format_version, half-set flags, non-empty fragments,
/// bad hash, deleted > physical, round-trip wire persistence).
#[tokio::test]
async fn test_corrupt_input_rejection_and_wire_roundtrip() {
    let (store, base) = Storage::from_uri("memory://lsm-corrupt").await.unwrap();
    let store = Arc::new(store);
    let cfg = LsmConfig::default();

    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut lsm = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();

    // Full wire round-trip through real Lance manifest framing.
    let mpath = base.clone().join("_versions").join("2.manifest");
    write_manifest_file_to_path(&store, &mut lsm, None, &mpath, None)
        .await
        .unwrap();
    let read_back = read_manifest(&store, &mpath, None).await.unwrap();
    crate::feature_flags::validate_paired_feature_flags(&read_back).unwrap();
    assert!(matches!(
        ensure_can_read_manifest(&read_back),
        Err(Error::NotSupported { .. })
    ));
    assert!(read_back.is_lsm());
    assert_eq!(read_back.summary().total_fragments, 1);
    assert_eq!(read_back.summary().total_rows, 10);

    // 1. Unknown format_version fails closed.
    let mut bad_pb = pb::Manifest::from(&lsm);
    bad_pb.manifest_lsm.as_mut().unwrap().format_version = 99;
    let err = Manifest::try_from(bad_pb).unwrap_err();
    assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");

    // 2. Non-empty flat fragments with FLAG_MANIFEST_LSM fails closed.
    let mut bad_pb = pb::Manifest::from(&lsm);
    bad_pb
        .fragments
        .push(pb::DataFragment::from(&make_frag(0, 10, None)));
    let err = Manifest::try_from(bad_pb).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

    // 3. Flat index_section with FLAG_MANIFEST_LSM fails closed.
    let mut bad_pb = pb::Manifest::from(&lsm);
    bad_pb.index_section = Some(128);
    let err = Manifest::try_from(bad_pb).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

    // 4. Half-set FLAG_MANIFEST_LSM fails closed.
    let mut bad_pb = pb::Manifest::from(&lsm);
    bad_pb.writer_feature_flags &= !FLAG_MANIFEST_LSM;
    let err = Manifest::try_from(bad_pb).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

    // 5. Corrupt deleted > physical fails closed.
    let corrupt_frag = make_frag(0, 10, Some(15));
    let err = fragment_visible_rows(&corrupt_frag).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

    // 6. Unknown base_id fails closed.
    let bad_ref = pb::RelativeObjectRef {
        relative_path: "_meta/sb/test.sb".into(),
        base_id: Some(77),
        file_size_bytes: 10,
    };
    let err = resolve_nested_ref(None, &bad_ref, &HashMap::<u32, BasePath>::new()).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");
}

#[tokio::test]
async fn test_cached_superblock_and_pruned_row_offset_take() {
    let (store, base) = Storage::from_uri("memory://cached_pruned_take")
        .await
        .unwrap();
    let cfg = LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0, // force spilled L0 delta SSTs
        leaf_entries: 8,
        sst_leaves: 2,
        ..LsmConfig::default()
    };

    let frags: Vec<Fragment> = (0..32).map(|id| make_frag(id, 100, None)).collect();
    let flat = make_flat_manifest(1, frags.clone());
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();

    // Commit a single delta touching non-adjacent fragments (5, 20) plus an appended fragment (32).
    let mk_del = |id: u64, num_deleted: usize| DeletionFile {
        read_version: 3,
        id,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(num_deleted),
        base_id: None,
        path: None,
        inline: None,
    };
    let del5 = mk_del(1, 10);
    let del20 = mk_del(3, 15);
    let f32 = make_frag(32, 50, None);

    let delta = LsmCommitDelta {
        version: 3,
        timestamp_nanos: 3_000_000_000,
        frag_actions: vec![
            make_replace_deletion_action(&frags[5], Some(&del5)).unwrap(),
            make_replace_deletion_action(&frags[20], Some(&del20)).unwrap(),
            make_upsert_frag_action(None, &f32).unwrap(),
        ],
        frag_count_delta: 1,
        total_rows_delta: 50,
        data_files_delta: 1,
        data_file_bytes_delta: 8192,
        deletion_files_delta: 2,
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id: Some(32),
        next_row_id: 0,
        next_max_allocated_field_id: None,
        next_max_clustering_id: 0,
        transaction_file: None,
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    };

    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let v3 = build_lsm_commit_manifest(&store, &base, &reader, &v2, delta, &cfg)
        .await
        .unwrap();

    // Verify superblock caching and pruned row-offset lookup across all 3,225 visible rows.
    let expected_all = reader.resolve_all_fragments(&v3).await.unwrap();
    assert_eq!(expected_all.len(), 33);
    assert_eq!(v3.manifest_lsm.as_ref().unwrap().visible_rows, 3225);

    for probe in [0u64, 500, 589, 590, 2000, 2084, 2085, 3174, 3175, 3224] {
        let got = reader
            .lookup_fragments_by_row_offsets(&v3, &[probe])
            .await
            .unwrap()
            .pop()
            .flatten()
            .expect("offset in range");
        let mut cur = 0u64;
        let mut exp = None;
        for f in &expected_all {
            let vis = fragment_visible_rows(f).unwrap();
            if probe < cur + vis {
                exp = Some((f.id, probe - cur));
                break;
            }
            cur += vis;
        }
        assert_eq!(Some((got.0.id, got.1)), exp, "mismatch at offset {probe}");
    }
}

/// Verify Superblock flat `l2_leaves` directory routes clean lookups & `take(offset)` directly
/// across multiple packs and enforces canonical `frag.id` ascending order on cutover & compaction.
#[tokio::test]
async fn test_superblock_flat_leaf_directory_and_canonical_frag_id_order() {
    let (store, base) = Storage::from_uri("memory://lsm-flat-leaf-dir")
        .await
        .unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    // Cutover must preserve the existing canonical fragment order.
    let frags: Vec<Fragment> = (0..24u64).map(|id| make_frag(id, 10, None)).collect();
    let flat = make_flat_manifest(1, frags);
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();
    let sb2 = reader.load_superblock(&v2).await.unwrap();
    let frag_root2 = sb2.superblock.fragment_root.as_ref().unwrap();
    assert_eq!(frag_root2.l2_packs.len(), 2);
    assert_eq!(frag_root2.l2_leaves.len(), 3);
    assert_eq!(frag_root2.l2_leaves[0].leaf_visible_rows, 80);
    assert_eq!(frag_root2.l2_leaves[1].leaf_visible_rows, 80);
    assert_eq!(frag_root2.l2_leaves[2].leaf_visible_rows, 80);

    // Every fragment resolves via Superblock flat leaf directory + 1 parallel RTT.
    for id in 0..24u64 {
        let found = reader.lookup_fragment(&v2, id).await.unwrap();
        assert_eq!(found.as_ref().map(|f| f.id), Some(id));
        let (by_off, local) = reader
            .lookup_fragments_by_row_offsets(&v2, &[id * 10 + 3])
            .await
            .unwrap()
            .pop()
            .flatten()
            .unwrap();
        assert_eq!(by_off.id, id);
        assert_eq!(local, 3);
    }
    let all_ids: Vec<u64> = reader
        .resolve_all_fragments(&v2)
        .await
        .unwrap()
        .into_iter()
        .map(|f| f.id)
        .collect();
    assert_eq!(all_ids, (0..24u64).collect::<Vec<_>>());
}

/// Regression: foreground L0 cap flush in `build_lsm_commit_manifest` MUST be pure O(L0)
/// `L0 -> L1` and MUST NOT trigger L1 merge or L2 base pack rewrites synchronously.
#[tokio::test]
async fn test_foreground_l0_flush_does_not_rewrite_l2() {
    let (store, base) = Storage::from_uri("memory://lsm-fg-l0-only").await.unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let mut cfg = external_lsm_config();
    cfg.max_l0_entries = 2;
    cfg.max_l1_runs = 2;
    cfg.l2_rewrite_ratio = 0.0; // Would rewrite L2 immediately if L2 compaction ran on foreground!

    let frags: Vec<Fragment> = (0..16u64).map(|id| make_frag(id, 10, None)).collect();
    let flat = make_flat_manifest(1, frags);
    let mut cur = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();
    let initial_l2_paths: Vec<String> = reader
        .load_superblock(&cur)
        .await
        .unwrap()
        .superblock
        .fragment_root
        .as_ref()
        .unwrap()
        .l2_packs
        .iter()
        .map(|p| p.object.as_ref().unwrap().relative_path.clone())
        .collect();
    assert!(!initial_l2_paths.is_empty());

    // Push 6 sequential appends (3 foreground L0->L1 flushes -> 3 L1 runs > max_l1_runs=2).
    for i in 0..6u64 {
        let fid = 16 + i;
        let f = make_frag(fid, 10, None);
        cur = build_lsm_commit_manifest(
            &store,
            &base,
            &reader,
            &cur,
            LsmCommitDelta {
                version: cur.version + 1,
                timestamp_nanos: 3_000_000_000 + i as u128 * 1_000_000,
                frag_actions: vec![make_upsert_frag_action(None, &f).unwrap()],
                frag_count_delta: 1,
                total_rows_delta: 10,
                data_files_delta: 1,
                data_file_bytes_delta: 8192,
                deletion_files_delta: 0,
                idx_actions: vec![],
                updated_schema: None,
                next_max_fragment_id: Some(fid as u32),
                next_row_id: 0,
                next_max_allocated_field_id: None,
                next_max_clustering_id: 0,
                transaction_file: None,
                extra_reader_flags: 0,
                extra_writer_flags: 0,
            },
            &cfg,
        )
        .await
        .unwrap();
    }

    let sb_after = reader.load_superblock(&cur).await.unwrap();
    let frag_root = sb_after.superblock.fragment_root.as_ref().unwrap();
    let after_l2_paths: Vec<String> = frag_root
        .l2_packs
        .iter()
        .map(|p| p.object.as_ref().unwrap().relative_path.clone())
        .collect();
    assert_eq!(
        after_l2_paths, initial_l2_paths,
        "foreground L0 flush must never rewrite L2 base packs"
    );
    assert_eq!(
        frag_root.l1_runs.len(),
        3,
        "foreground flush should stack L1 runs without blocking for L1/L2 merge"
    );
    assert_eq!(reader.resolve_all_fragments(&cur).await.unwrap().len(), 22);
}

#[tokio::test]
async fn test_sst_cache_bounded_lru_eviction() -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://lru-evict").await?;
    let cfg = external_lsm_config();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let a = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let b = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let c = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;

    // Size the pool for two equally weighted snapshots, including cache overhead.
    let probe = Arc::new(SstCache::default());
    LsmManifestReader::with_cache(store.clone(), base.clone(), probe.clone())
        .load_superblock(&a)
        .await?;
    let stats = probe.stats();
    let weight = stats.superblocks.used_bytes;
    assert!(weight > 0);
    let capacity = 2
        * weight
        * stats
            .total_budget_bytes
            .div_ceil(stats.superblocks.budget_bytes);
    let cache = Arc::new(SstCache::with_capacity(capacity));
    let reader = LsmManifestReader::with_cache(store.clone(), base, cache.clone());

    // Touch A again so C evicts B, even though A was inserted first.
    for snapshot in [&a, &b, &a, &c] {
        reader.load_superblock(snapshot).await?;
    }
    let pool = cache.stats().superblocks;
    assert_eq!(pool.entries, 2);
    assert_eq!(pool.evictions, 1);
    assert_eq!(pool.bytes_evicted, weight as u64);
    assert_eq!(pool.used_bytes, 2 * weight);
    assert!(pool.used_bytes <= pool.budget_bytes);

    let _ = store.io_stats_incremental();
    reader.load_superblock(&a).await?;
    reader.load_superblock(&c).await?;
    assert_eq!(store.io_stats_incremental().read_iops, 0);
    reader.load_superblock(&b).await?;
    assert_eq!(store.io_stats_incremental().read_iops, 1);
    Ok(())
}

#[rstest]
#[case::fragment_flush(LsmDomain::Frag)]
#[case::index_flush(LsmDomain::Idx)]
#[tokio::test]
async fn foreground_flush_preserves_both_domains(#[case] domain: LsmDomain) {
    let (store, base) = Storage::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig::default();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let idx = sample_index_metadata("initial");
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, std::slice::from_ref(&idx), 2, 2, &cfg)
        .await
        .unwrap();
    assert!(matches!(
        v2.manifest_lsm.as_ref().unwrap().superblock,
        LsmSuperblockLocation::Inline(_)
    ));
    let mut curr = v2.clone();
    for n in 1..=cfg.max_l0_entries as u64 {
        let mut delta = empty_commit_delta(curr.version + 1);
        match domain {
            LsmDomain::Frag => append_test_fragment(&mut delta, &curr, n),
            LsmDomain::Idx => delta.idx_actions.push(add_test_index(&format!("new{n}"))),
        }
        curr = build_lsm_commit_manifest(&store, &base, &reader, &curr, delta, &cfg)
            .await
            .unwrap();
    }
    let path = base
        .clone()
        .join("_versions")
        .join(format!("{}.manifest", curr.version));
    write_manifest_file_to_path(&store, &mut curr, None, &path, None)
        .await
        .unwrap();
    let curr = read_manifest(&store, &path, None).await.unwrap();
    crate::feature_flags::validate_paired_feature_flags(&curr).unwrap();
    assert!(matches!(
        ensure_can_read_manifest(&curr),
        Err(Error::NotSupported { .. })
    ));
    let cold = LsmManifestReader::new(store, base);
    let root = curr.manifest_lsm.as_ref().unwrap();
    assert!(root.fragment_l0_tail.is_empty() && root.index_l0_tail.is_empty());
    let frags = cold.resolve_all_fragments(&curr).await.unwrap();
    let indices = cold.resolve_all_indices(&curr).await.unwrap();
    assert_eq!(frags.len() as u64, root.total_fragments);
    assert_eq!(frags[0], flat.fragments[0]);
    assert_eq!(indices.iter().filter(|x| x.uuid == idx.uuid).count(), 1);
    assert_eq!(
        indices.len(),
        1 + usize::from(domain == LsmDomain::Idx) * cfg.max_l0_entries
    );
    assert_eq!(cold.resolve_all_fragments(&v2).await.unwrap().len(), 1);
    assert_eq!(cold.resolve_all_indices(&v2).await.unwrap().len(), 1);
}

#[tokio::test]
async fn sparse_commit_preserves_watermark_and_distinguishes_physical_rows() {
    let (store, base) = Storage::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig::default();
    let mut flat = make_flat_manifest(1, vec![make_frag(5, 10, None)]);
    flat.max_fragment_id = None;
    let parent = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
        .await
        .unwrap();
    assert_eq!(parent.max_fragment_id(), Some(5));

    let mut delta = empty_commit_delta(3);
    let mut changed = make_frag(5, 10, Some(3));
    changed.files[0].path = "moved.lance".into();
    delta
        .frag_actions
        .push(make_upsert_frag_action(Some(&flat.fragments[0]), &changed).unwrap());
    let snapshot = build_lsm_commit_manifest(&store, &base, &reader, &parent, delta, &cfg)
        .await
        .unwrap();
    let root = snapshot.manifest_lsm.as_ref().unwrap();
    assert_eq!(root.visible_rows, 7);
    assert_eq!(root.total_rows, 10);
    assert_eq!(
        reader.lookup_fragment(&snapshot, 5).await.unwrap(),
        Some(changed)
    );
}

/// Comprehensive table-driven verification of every Manifest LSM spec corrupt rule:
/// - `live_fragment_ids` (missing on external, non-empty on empty/inline, corrupt Roaring, trailing bytes, count mismatch)
/// - Packed SST trailers & per-role forbidden sections (`FragmentBase` dir/filter, `Index` dict/filter, bad magic/version/footer_size/leaf_count)
/// - Single-frame Zstd enforcement (reject concatenated Zstd frames / trailing bytes)
/// - Spilled L0 required Roaring filter, exact filter match, `removed_fragment_ids` empty bytes vs exact bitmap
/// - `RelativeObjectRef` path validation, zero size, non-root `base_id` (`is_dataset_root = false`)
/// - Strict envelope unknown protobuf field rejection & missing `oneof` arms
/// - Leaf schema rules (`file_size_bytes == Some(0)`, populated lifted fields in `file_meta`, populated `data_file` in `overlay_meta`, non-zero `id`/nonempty `files` in `fragment_meta`, uncompressed IPC, trailing bytes, custom metadata)
/// - Action preconditions (`visible_rows_delta` mismatch, remove/replace-deletion on absent fragment, upsert ID mismatch)
#[tokio::test]
async fn test_spec_corrupt_rules_table_driven() {
    use crate::format::manifest_lsm::{
        LSM_SUPERBLOCK_SPEC, MetaObjectKind, decode_strict_envelope_spec,
        validate_fragment_domain_root, validate_relative_object_ref, validate_superblock,
    };
    use prost::Message;

    let (store, base) = Storage::from_uri("memory://spec-corrupt-rules")
        .await
        .unwrap();
    let cfg = external_lsm_config();

    // Seed a valid external LSM snapshot + valid packs for mutation testing.
    let frags: Vec<Fragment> = (0..16u64).map(|id| make_frag(id, 20, None)).collect();
    let flat = make_flat_manifest(1, frags.clone());
    let lsm_m = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
        .await
        .unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let loaded_sb = reader.load_superblock(&lsm_m).await.unwrap();
    let valid_frag_root = loaded_sb.superblock.fragment_root.clone().unwrap();

    // 1. Table-driven live_fragment_ids rules.
    let mut missing_live = valid_frag_root.clone();
    missing_live.live_fragment_ids.clear();
    let mut trailing_live = valid_frag_root.clone();
    trailing_live.live_fragment_ids.push(0xFF);
    let mut junk_live = valid_frag_root.clone();
    junk_live.live_fragment_ids = vec![0xDE, 0xAD, 0xBE, 0xEF];
    let mut extra_live_on_empty = pb::FragmentDomainRoot {
        materialized_seq: 0,
        live_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::new()).unwrap(),
        ..Default::default()
    };
    let live_cases = [
        ("missing_live_when_l2_nonempty", missing_live),
        ("trailing_bytes_in_live_bitmap", trailing_live),
        ("corrupt_roaring_bytes", junk_live),
        (
            "nonempty_live_when_no_l2_or_l1",
            extra_live_on_empty.clone(),
        ),
    ];
    for (name, root) in live_cases {
        let err = validate_fragment_domain_root(&root, 2, Some(15)).unwrap_err();
        assert!(
            matches!(err, Error::CorruptFile { .. }),
            "live_fragment_ids case '{name}' must fail as CorruptFile, got {err:?}"
        );
    }
    extra_live_on_empty.live_fragment_ids.clear();
    validate_fragment_domain_root(&extra_live_on_empty, 2, Some(15)).unwrap();

    // live_fragment_ids count mismatch against total_fragments.
    let mut wrong_count = lsm_m.clone();
    wrong_count.manifest_lsm.as_mut().unwrap().total_fragments = 99;
    let err = reader
        .resolve_live_fragment_ids(&wrong_count)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

    // 3. Table-driven RelativeObjectRef & non-root base_id rules.
    let path_cases = [
        ("empty_path", "", None, 10u64, None),
        ("leading_slash", "/_meta/sb/a.sb", None, 10, None),
        ("trailing_slash", "_meta/sb/a.sb/", None, 10, None),
        ("dotdot_segment", "_meta/sb/../sb/a.sb", None, 10, None),
        ("backslash", "_meta\\sb\\a.sb", None, 10, None),
        ("nul_byte", "_meta/sb/a\0.sb", None, 10, None),
        ("legacy_schema_dir", "_meta/schema/a.pb", None, 10, None),
        ("legacy_txidx_dir", "_meta/txidx/a.pb", None, 10, None),
        ("nested_subdir", "_meta/sst/sub/a.sst", None, 10, None),
        (
            "wrong_kind_sb_vs_sst",
            "_meta/sst/a.sst",
            None,
            10,
            Some(MetaObjectKind::Superblock),
        ),
        (
            "zero_file_size",
            "_meta/sb/a.sb",
            None,
            0,
            Some(MetaObjectKind::Superblock),
        ),
    ];
    for (name, rel, bid, sz, kind) in path_cases {
        let r = pb::RelativeObjectRef {
            relative_path: rel.into(),
            base_id: bid,
            file_size_bytes: sz,
        };
        let err = validate_relative_object_ref(&r, kind, name).unwrap_err();
        assert!(
            matches!(err, Error::CorruptFile { .. }),
            "path case '{name}' must fail as CorruptFile, got {err:?}"
        );
    }
    let non_root_bases = HashMap::from([(
        5u32,
        BasePath::new(5, "memory://ext".into(), Some("ext".into()), false),
    )]);
    let non_root_ref = pb::RelativeObjectRef {
        relative_path: "_meta/sb/a.sb".into(),
        base_id: Some(5),
        file_size_bytes: 32,
    };
    let err = resolve_nested_ref(None, &non_root_ref, &non_root_bases).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");

    // 4. Table-driven SST trailer, per-role forbidden sections, single-frame Zstd, filter/removed_ids.
    let valid_base_pack = &valid_frag_root.l2_packs[0];
    let base_path_full = store::join_relative_path(
        &base,
        &valid_base_pack.object.as_ref().unwrap().relative_path,
    )
    .unwrap();
    let base_bytes = store
        .read_object(&base_path_full)
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap()
        .to_vec();
    let fsize = valid_base_pack.footer_size_bytes as usize;
    let base_footer = base_bytes[base_bytes.len() - fsize..].to_vec();
    let base_leaf_count = valid_frag_root
        .l2_leaves
        .iter()
        .filter(|l| l.pack_index == 0)
        .count();

    // Bad magic, bad pack_version (0 and 2), forbidden dir/filter on FragmentBase, wrong leaf_count.
    let mut bad_magic = base_footer.clone();
    *bad_magic.last_mut().unwrap() ^= 0xFF;
    let mut bad_ver2 = base_footer.clone();
    let flen = bad_ver2.len();
    bad_ver2[flen - 8..flen - 4].copy_from_slice(&2u32.to_le_bytes());
    let mut bad_ver0 = base_footer.clone();
    bad_ver0[flen - 8..flen - 4].copy_from_slice(&0u32.to_le_bytes());
    let mut base_with_dir = base_footer.clone();
    base_with_dir[flen - 28..flen - 24].copy_from_slice(&4u32.to_le_bytes());
    let mut base_with_filter = base_footer.clone();
    base_with_filter[flen - 16..flen - 12].copy_from_slice(&4u32.to_le_bytes());
    for (name, foot) in [
        ("bad_magic", bad_magic),
        ("pack_version_2", bad_ver2),
        ("pack_version_0", bad_ver0),
        ("frag_base_forbidden_dir", base_with_dir),
        ("frag_base_forbidden_filter", base_with_filter),
    ] {
        let err =
            sst::parse_frag_base_footer(&foot, valid_base_pack, base_leaf_count, &base_path_full)
                .unwrap_err();
        assert!(
            matches!(err, Error::CorruptFile { .. } | Error::NotSupported { .. }),
            "sst trailer case '{name}' must fail closed, got {err:?}"
        );
    }
    // Wrong leaf_count on FragmentBase.
    assert!(
        sst::parse_frag_base_footer(
            &base_footer,
            valid_base_pack,
            base_leaf_count + 1,
            &base_path_full,
        )
        .is_err()
    );

    // Concatenated Zstd frames must be rejected!
    let frame1 = sst::zstd_compress_single_frame(b"hello").unwrap();
    let mut concat_frames = frame1.clone();
    concat_frames.extend_from_slice(&frame1);
    assert!(
        sst::zstd_decompress_single_frame(&concat_frames, &base_path_full, "concat").is_err(),
        "concatenated Zstd frames must be rejected"
    );
    let mut trailing_zstd = frame1;
    trailing_zstd.push(0x00);
    assert!(
        sst::zstd_decompress_single_frame(&trailing_zstd, &base_path_full, "trailing").is_err(),
        "trailing bytes after Zstd frame must be rejected"
    );

    // Spilled L0 fragment delta pack missing Roaring filter (filter_length == 0) must fail when require_filter=true.
    let delta_act = make_remove_frag_action(&frags[0]).unwrap();
    let mut prep_delta =
        sst::prepare_frag_delta_pack(std::slice::from_ref(&delta_act), -1, 8).unwrap();
    // Strip filter bytes and zero filter_offset/filter_length in trailer.
    let dlen = prep_delta.bytes.len();
    let orig_trailer = sst::parse_trailer(
        &prep_delta.bytes[dlen - sst::SST_TRAILER_LEN..],
        dlen as u64,
        prep_delta.pack_ref.footer_size_bytes,
        sst::SstPackRole::FragmentDelta {
            require_filter: true,
        },
        &base_path_full,
    )
    .unwrap();
    let mut stripped = Vec::new();
    stripped.extend_from_slice(&prep_delta.bytes[..orig_trailer.filter_offset as usize]);
    let mut new_trailer = prep_delta.bytes[dlen - sst::SST_TRAILER_LEN..].to_vec();
    new_trailer[24..32].copy_from_slice(&0u64.to_le_bytes()); // filter_offset = 0
    new_trailer[32..36].copy_from_slice(&0u32.to_le_bytes()); // filter_length = 0
    stripped.extend_from_slice(&new_trailer);
    prep_delta.pack_ref.footer_size_bytes -= orig_trailer.filter_length;
    prep_delta.pack_ref.object.as_mut().unwrap().file_size_bytes = stripped.len() as u64;
    let stripped_footer =
        &stripped[stripped.len() - prep_delta.pack_ref.footer_size_bytes as usize..];
    assert!(
        sst::parse_frag_delta_footer(stripped_footer, &prep_delta.pack_ref, true, &base_path_full,)
            .is_err(),
        "spilled L0 pack without Roaring filter must be rejected"
    );
    // Non-empty serialized empty Roaring bitmap in removed_fragment_ids when 0 removals must be rejected!
    let mut bad_dir_pb = pb::FragmentDeltaLeafDirectory {
        entries: prep_delta.cached_meta.entries.clone(),
        removed_fragment_ids: encode_roaring_bitmap(&RoaringBitmap::new()).unwrap(),
    };
    let bad_dir_zstd = sst::zstd_compress_single_frame(&bad_dir_pb.encode_to_vec()).unwrap();
    let mut bad_rem_footer = Vec::new();
    let base_off = prep_delta.cached_meta.entries[0].length as u64;
    bad_rem_footer.extend_from_slice(&bad_dir_zstd);
    bad_rem_footer.extend_from_slice(&0u64.to_le_bytes());
    bad_rem_footer.extend_from_slice(&0u32.to_le_bytes());
    bad_rem_footer.extend_from_slice(&base_off.to_le_bytes());
    bad_rem_footer.extend_from_slice(&(bad_dir_zstd.len() as u32).to_le_bytes());
    bad_rem_footer.extend_from_slice(&0u64.to_le_bytes());
    bad_rem_footer.extend_from_slice(&0u32.to_le_bytes());
    bad_rem_footer.extend_from_slice(&1u32.to_le_bytes());
    bad_rem_footer.extend_from_slice(&1u32.to_le_bytes());
    bad_rem_footer.extend_from_slice(b"LSST");
    let mut bad_rem_ref = prep_delta.pack_ref.clone();
    bad_rem_ref.footer_size_bytes = bad_rem_footer.len() as u32;
    bad_rem_ref.object.as_mut().unwrap().file_size_bytes = base_off + bad_rem_footer.len() as u64;
    assert!(
        sst::parse_frag_delta_footer(&bad_rem_footer, &bad_rem_ref, false, &base_path_full)
            .is_err(),
        "serialized empty Roaring bitmap in removed_fragment_ids must be rejected"
    );
    let _ = &mut bad_dir_pb;

    // 5. Unknown protobuf field tag on LSM envelope message rejected.
    let mut sb_bytes = loaded_sb.superblock.encode_to_vec();
    // Append unknown varint field tag 99 ((99 << 3) | 0 = 792 -> varint [0x98, 0x06], value 1).
    sb_bytes.extend_from_slice(&[0x98, 0x06, 0x01]);
    let err = decode_strict_envelope_spec::<pb::LsmSuperblock>(&sb_bytes, &LSM_SUPERBLOCK_SPEC)
        .unwrap_err();
    assert!(
        matches!(err, Error::CorruptFile { .. }),
        "unknown protobuf field on envelope must fail closed, got {err:?}"
    );

    // 6. Missing oneof arms & visible_rows > total_rows & action precondition errors.
    let mut bad_vis = lsm_m.manifest_lsm.as_ref().unwrap().as_ref().clone();
    bad_vis.visible_rows = bad_vis.total_rows + 1;
    assert!(bad_vis.validate(2, Some(15)).is_err());

    let mut wrong_delta = make_remove_frag_action(&frags[0]).unwrap();
    wrong_delta.visible_rows_delta += 1;
    assert!(apply_frag_action_to_state(Some(frags[0].clone()), wrong_delta).is_err());
    assert!(
        apply_frag_action_to_state(None, make_remove_frag_action(&frags[0]).unwrap()).is_err(),
        "RemoveFragment on absent fragment must fail"
    );
    assert!(
        apply_frag_action_to_state(None, make_replace_deletion_action(&frags[0], None).unwrap())
            .is_err(),
        "ReplaceDeletionFile on absent fragment must fail"
    );
    let mut wrong_id = make_upsert_frag_action(None, &frags[0]).unwrap();
    wrong_id.fragment_id = 999;
    assert!(apply_frag_action_to_state(None, wrong_id).is_err());

    // 7. Arrow IPC leaf rules: uncompressed IPC, trailing bytes, custom metadata, non-zero id in fragment_meta.
    let mut dict = LayoutDictBuilder::new();
    let (valid_ipc, _) = arrow_leaf::encode_frag_base_leaf_ipc(&frags[..1], &mut dict).unwrap();
    let mut trailing_ipc = valid_ipc.clone();
    trailing_ipc.push(0x00);
    assert!(
        arrow_leaf::decode_leaf_ipc_batch(&trailing_ipc, arrow_leaf::LeafSchemaKind::FragmentBase)
            .is_err(),
        "trailing bytes in Arrow IPC stream must be rejected"
    );
    let decoded_batch =
        arrow_leaf::decode_leaf_ipc_batch(&valid_ipc, arrow_leaf::LeafSchemaKind::FragmentBase)
            .unwrap();
    // Re-encode the same batch WITHOUT ZSTD compression -> must be rejected!
    let mut uncompressed_buf = Vec::new();
    {
        let mut w = arrow_ipc::writer::StreamWriter::try_new(
            &mut uncompressed_buf,
            &decoded_batch.schema(),
        )
        .unwrap();
        w.write(&decoded_batch).unwrap();
        w.finish().unwrap();
    }
    assert!(
        arrow_leaf::decode_leaf_ipc_batch(
            &uncompressed_buf,
            arrow_leaf::LeafSchemaKind::FragmentBase
        )
        .is_err(),
        "uncompressed Arrow IPC leaf must be rejected"
    );
    // Validate superblock rejects missing oneof / inconsistent leaf pointers.
    let mut bad_sb = loaded_sb.superblock.clone();
    bad_sb.fragment_root.as_mut().unwrap().l2_leaves[0].leaf_visible_rows += 1;
    assert!(validate_superblock(&bad_sb, 2, Some(15)).is_err());
}

#[rstest]
#[case::update(&[0, 1], 0, 0)]
#[case::append(&[2, 3], 2, 0)]
#[case::upper_boundary(&[u32::MAX - 1, u32::MAX], 2, 0)]
#[case::gapped_append(&[2, 4], 2, 1)]
#[case::mixed_upserts(&[1, 2], 1, 1)]
#[tokio::test]
async fn spilled_membership_reads_only_ambiguous_footers(
    #[case] ids: &[u32],
    #[case] added: u64,
    #[case] footer_reads: u64,
) -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://membership").await?;
    let cfg = LsmConfig {
        inline_l0_bytes: 0,
        ..external_lsm_config()
    };
    let initial = vec![make_frag(0, 10, None), make_frag(1, 10, None)];
    let flat = make_flat_manifest(1, initial.clone());
    let parent = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let mut delta = empty_commit_delta(3);
    for &id in ids {
        // Zero visible rows must not be used to infer membership.
        delta.push_upsert(
            initial.get(id as usize),
            &make_frag(u64::from(id), 10, Some(10)),
        )?;
    }
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let mut next = build_lsm_commit_manifest(&store, &base, &reader, &parent, delta, &cfg).await?;
    let cold = LsmManifestReader::new(store.clone(), base);
    let _ = store.io_stats_incremental();
    let live = cold.resolve_live_fragment_ids(&next).await?;
    assert_eq!(
        live,
        RoaringBitmap::from_iter([0, 1].into_iter().chain(ids.iter().copied()))
    );
    assert_eq!(store.io_stats_incremental().read_iops, 1 + footer_reads);
    let entry = &mut next.manifest_lsm.as_mut().unwrap().fragment_l0_tail[0];
    let Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) = &mut entry.payload else {
        panic!("expected spilled delta");
    };
    assert_eq!((pack.added_fragments, pack.removed_fragments), (added, 0));
    pack.added_fragments = u64::MAX;
    assert!(cold.resolve_live_fragment_ids(&next).await.is_err());
    Ok(())
}

/// Proves `cutover_flat_to_lsm` cleanly rejects fragments with unknown `physical_rows`
/// or unknown `deletion_file.num_deleted_rows`.
#[tokio::test]
async fn test_unknown_row_counts_rejected_cleanly_on_cutover() {
    let (store, base) = Storage::from_uri("memory://unknown-counts-cutover")
        .await
        .unwrap();
    let cfg = LsmConfig::default();

    let mut no_phys = make_frag(0, 10, None);
    no_phys.physical_rows = None;
    let err1 = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![no_phys]),
        &[],
        2,
        2,
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err1, Error::NotSupported { .. }), "{err1:?}");

    let mut no_del_cnt = make_frag(0, 10, Some(2));
    no_del_cnt.deletion_file.as_mut().unwrap().num_deleted_rows = None;
    let err2 = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![no_del_cnt]),
        &[],
        2,
        2,
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err2, Error::NotSupported { .. }), "{err2:?}");
}

/// Proves the 64 KiB inline micro-table budget measures the whole encoded manifest
/// (outer manifest fields + framing), keeping tables up to 64 KiB inline and spilling
/// when outer manifest fields push the encoded file over 64 KiB.
#[tokio::test]
async fn test_inline_micro_table_budget_measures_whole_manifest() {
    let (store, base) = Storage::from_uri("memory://inline-64k-budget")
        .await
        .unwrap();
    let cfg = LsmConfig::default();
    assert_eq!(cfg.inline_micro_table_bytes, 64 * 1024);

    // 400 small fragments (~40-50 KiB): previously spilled at 32 KiB, now stays inline <= 64 KiB.
    let frags: Vec<Fragment> = (0..400u64).map(|id| make_frag(id, 1, None)).collect();
    let flat = make_flat_manifest(1, frags);
    let mut inline_lsm = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
        .await
        .unwrap();
    assert!(
        matches!(
            inline_lsm.manifest_lsm.as_ref().unwrap().superblock,
            LsmSuperblockLocation::Inline(_)
        ),
        "400-fragment manifest fitting within 64 KiB must stay inline"
    );
    let inline_path = base.clone().join("_versions").join("2.manifest");
    write_manifest_file_to_path(&store, &mut inline_lsm, None, &inline_path, None)
        .await
        .unwrap();
    let inline_file_size = store.stat(&inline_path).await.unwrap().size as usize;
    assert!(
        inline_file_size <= 64 * 1024,
        "inline manifest file ({inline_file_size} B) must fit in one 64 KiB prefetch"
    );

    // Same fragments, plus large outer manifest config that pushes the whole manifest > 64 KiB.
    let mut wide_flat = flat;
    wide_flat
        .config
        .insert("large_outer_entry".to_string(), "x".repeat(60 * 1024));
    let spilled_lsm = cutover_flat_to_lsm(&store, &base, &wide_flat, &[], 3, 3, &cfg)
        .await
        .unwrap();
    assert!(
        matches!(
            spilled_lsm.manifest_lsm.as_ref().unwrap().superblock,
            LsmSuperblockLocation::External(_)
        ),
        "manifest whose outer fields push total size past 64 KiB must spill to external superblock"
    );
}

/// Regression: `Idx` domain compaction uses incremental L1 runs until `max_l1_runs`,
/// avoiding full L2 rewrite on every small index delta.
#[tokio::test]
async fn test_idx_domain_incremental_l1_runs() {
    let (store, base) = Storage::from_uri("memory://lsm-idx-l1").await.unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let mut cfg = external_lsm_config();
    cfg.max_l1_runs = 3;

    let mk_idx = |name: &str, ver: u64| IndexMetadata {
        uuid: Uuid::new_v4(),
        name: name.to_string(),
        fields: vec![0],
        dataset_version: ver,
        fragment_bitmap: Some(RoaringBitmap::from_iter([0u32])),
        index_details: None,
        index_version: 1,
        created_at: None,
        base_id: None,
        files: None,
        covering_fields: vec![],
        minor_version: 0,
        clustering_id: None,
        metadata: HashMap::new(),
        local_fragment_aliases: std::collections::BTreeMap::new(),
    };
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let idx0 = mk_idx("idx_0", 1);
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        std::slice::from_ref(&idx0),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let sb2 = reader.load_superblock(&v2).await.unwrap();
    let initial_idx_l2 = sb2.superblock.index_root.as_ref().unwrap().l2_packs.clone();
    assert_eq!(initial_idx_l2.len(), 1);

    // Commit idx_1 and compact Idx -> should create 1 L1 run while leaving L2 untouched!
    let idx1 = mk_idx("idx_1", 2);
    let act1 = make_upsert_idx_action(
        &idx1,
        crate::feature_flags::CoveringContract::of(&v2),
        false,
    )
    .unwrap();
    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 0,
            idx_actions: vec![act1],
            updated_schema: None,
            next_max_fragment_id: None,
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await
    .unwrap();

    let plan = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Idx, &cfg)
        .await
        .unwrap()
        .expect("idx compaction plan");
    let sb3 = reader.load_superblock(&v3).await.unwrap();
    let v4 = build_compacted_manifest(&store, &base, &v3, &sb3, &plan, 4_000_000_000)
        .await
        .unwrap()
        .expect("compacted idx manifest");

    let sb4 = reader.load_superblock(&v4).await.unwrap();
    let idx_root4 = sb4.superblock.index_root.as_ref().unwrap();
    assert_eq!(
        idx_root4.l1_runs.len(),
        1,
        "expected 1 incremental idx L1 run"
    );
    assert_eq!(
        idx_root4.l2_packs[0].object.as_ref().unwrap().relative_path,
        initial_idx_l2[0].object.as_ref().unwrap().relative_path,
        "idx L2 base SST should not be rewritten on incremental L1 flush"
    );
    let resolved = reader.resolve_all_indices(&v4).await.unwrap();
    assert_eq!(resolved.len(), 2);
}

#[rstest]
#[case::fragment(LsmDomain::Frag)]
#[case::index(LsmDomain::Idx)]
#[tokio::test]
async fn compaction_rejects_missing_delta_payload(
    #[case] domain: LsmDomain,
) -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = external_lsm_config();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let parent = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let mut delta = empty_commit_delta(3);
    match domain {
        LsmDomain::Frag => append_test_fragment(&mut delta, &parent, 1),
        LsmDomain::Idx => delta.idx_actions.push(add_test_index("new")),
    }
    let mut current =
        build_lsm_commit_manifest(&store, &base, &reader, &parent, delta, &cfg).await?;
    let lsm = current.manifest_lsm.as_mut().unwrap();
    match domain {
        LsmDomain::Frag => lsm.fragment_l0_tail[0].payload = None,
        LsmDomain::Idx => lsm.index_l0_tail[0].payload = None,
    }
    let error = plan_domain_compaction(&store, &base, &reader, &current, domain, &cfg)
        .await
        .unwrap_err();
    assert!(
        error.to_string().to_lowercase().contains("payload"),
        "{error}"
    );
    assert!(reader.collect_reachable_files(&current).await.is_err());
    Ok(())
}

#[tokio::test]
async fn test_grouped_dirty_lookup_fragments_parity_and_single_sst_open() -> lance_core::Result<()>
{
    let (store, base) = Storage::from_uri("memory://grouped-dirty-lookup").await?;
    let cfg = LsmConfig {
        inline_superblock_bytes: 0,
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 16,
        leaf_entries: 8,
        sst_leaves: 2,
        ..LsmConfig::default()
    };

    let frags: Vec<Fragment> = (0..32u64).map(|id| make_frag(id, 100, None)).collect();
    let flat = make_flat_manifest(1, frags.clone());
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2_000_000_000, &cfg).await?;

    let mk_del = |id: u64, num_deleted: usize| DeletionFile {
        read_version: 3,
        id,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(num_deleted),
        base_id: None,
        path: None,
        inline: None,
    };

    let reader = LsmManifestReader::new(store.clone(), base.clone());
    // Spilled L0 #1: delete on frag 5, remove frag 12, upsert new frag 32.
    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![
                make_replace_deletion_action(&frags[5], Some(&mk_del(1, 10)))?,
                make_remove_frag_action(&frags[12])?,
                make_upsert_frag_action(None, &make_frag(32, 50, None))?,
            ],
            frag_count_delta: 0,
            total_rows_delta: -50,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 1,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(32),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await?;

    // Flush v3 into L1 so we exercise L1 + spilled L0 + inline L0 + L2 simultaneously.
    let flush_cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 16,
        ..cfg.clone()
    };
    let l1_plan = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Frag, &flush_cfg)
        .await?
        .expect("L0 flush plan");
    let sb3 = reader.load_superblock(&v3).await?;
    let v4 = build_compacted_manifest(&store, &base, &v3, &sb3, &l1_plan, 4_000_000_000)
        .await?
        .expect("v4 compacted manifest");

    // Spilled L0 #2 touching multiple fragments across packs.
    let v5 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v4,
        LsmCommitDelta {
            version: 5,
            timestamp_nanos: 5_000_000_000,
            frag_actions: vec![
                make_replace_deletion_action(&frags[2], Some(&mk_del(2, 5)))?,
                make_replace_deletion_action(&frags[19], Some(&mk_del(3, 12)))?,
                make_replace_deletion_action(&frags[29], Some(&mk_del(4, 20)))?,
            ],
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 3,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(32),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await?;

    // Inline L0 #3 on top of spilled L0 #2 and L1.
    let inline_cfg = LsmConfig {
        inline_l0_bytes: 64 * 1024,
        ..cfg.clone()
    };
    let mut frags5_updated = frags[5].clone();
    frags5_updated.deletion_file = Some(mk_del(1, 10));
    let v6 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v5,
        LsmCommitDelta {
            version: 6,
            timestamp_nanos: 6_000_000_000,
            frag_actions: vec![make_replace_deletion_action(
                &frags5_updated,
                Some(&mk_del(5, 25)),
            )?],
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(32),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &inline_cfg,
    )
    .await?;

    // Cold reader: unsorted query containing duplicates, absent IDs, L1, spilled L0, inline L0, L2.
    let cold_reader = LsmManifestReader::new(store.clone(), base.clone());
    let query = [32u64, 5, 999, 12, 2, 19, 29, 0, 5, 31, 12, 10];
    let _ = store.io_stats_incremental();
    let got = cold_reader.lookup_fragments(&v6, &query).await?;
    let io = store.io_stats_incremental();
    assert_eq!(got.len(), query.len());
    // Spilled L0 #2 + L1 partition + L2 packs must each be opened at most once.
    // A per-ID fallback would open spilled L0 #2 and L1 many times (>> 8 GETs).
    assert!(
        io.read_iops > 0 && io.read_iops <= 12,
        "expected grouped cold dirty lookup, got {} GETs",
        io.read_iops
    );

    let all_expected: HashMap<u64, Fragment> = cold_reader
        .resolve_all_fragments(&v6)
        .await?
        .into_iter()
        .map(|f| (f.id, f))
        .collect();
    for (&qid, &(rid, ref found)) in query.iter().zip(got.iter()) {
        assert_eq!(qid, rid, "lookup_fragments must preserve input order");
        assert_eq!(
            found.as_ref(),
            all_expected.get(&qid),
            "mismatch for fragment {qid} in grouped dirty lookup"
        );
        let point = cold_reader.lookup_fragment(&v6, qid).await?;
        assert_eq!(found, &point, "point vs grouped mismatch for {qid}");
    }
    Ok(())
}

#[tokio::test]
async fn test_l1_merge_checks_sparse_base_for_zero_row_removals() -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig {
        // Keep both rounds in L1 even though they overlap an L2 pack.
        l2_rewrite_ratio: f64::MAX,
        ..external_lsm_config()
    };
    let initial = vec![
        make_frag(0, 10, None),
        make_frag(1, 10, Some(10)),
        make_frag(3, 10, None),
        make_frag(4, 10, Some(10)),
    ];
    let flat = make_flat_manifest(1, initial.clone());
    let mut current = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;

    // Both IDs have zero visible rows at the start of the interval. Only
    // fragment 1 exists, and both IDs are inside the same sparse leaf.
    let replacement = make_frag(1, 10, None);
    let inserted = make_frag(2, 10, None);
    let mut first = empty_commit_delta(3);
    first.push_upsert(Some(&initial[1]), &replacement)?;
    first.push_upsert(None, &inserted)?;
    let mut second = empty_commit_delta(5);
    second.push_remove(&replacement)?;
    second.push_remove(&inserted)?;
    second.push_remove(&initial[2])?;

    for delta in [first, second] {
        let next = build_lsm_commit_manifest(&store, &base, &reader, &current, delta, &cfg).await?;
        let plan = plan_domain_compaction(&store, &base, &reader, &next, LsmDomain::Frag, &cfg)
            .await?
            .unwrap();
        let root = plan.new_frag_root.as_ref().unwrap();
        assert_eq!(root.l1_runs.len(), 1);
        assert_eq!(root.materialized_seq, next.version);
        let partitions = &root.l1_runs[0].partitions;
        assert_eq!(partitions.len(), 1);
        // ID 2 was inserted and then removed. Only IDs 1 and 3
        // disappeared relative to the base after merging the two runs.
        let pack = &partitions[0];
        assert_eq!(
            (pack.added_fragments, pack.removed_fragments),
            if next.version == 3 { (1, 0) } else { (0, 2) }
        );
        let sb = reader.load_superblock(&next).await?;
        current = build_compacted_manifest(&store, &base, &next, &sb, &plan, next.timestamp_nanos)
            .await?
            .unwrap();
    }

    let cold = LsmManifestReader::new(store, base);
    assert_eq!(
        cold.resolve_all_fragments(&current).await?,
        [initial[0].clone(), initial[3].clone()]
    );
    assert_eq!(
        cold.resolve_live_fragment_ids(&current).await?,
        RoaringBitmap::from_iter([0, 4])
    );
    Ok(())
}

/// Unaligned scatter delete + tail append + repeated updates on the same fragment,
/// verifying exact `lookup_fragment_by_row_offset` (`take(offset)`) & scan equivalence vs Flat,
/// plus `visible_rows == None` fallback refusal.
#[tokio::test]
async fn test_scatter_delete_append_and_take_equivalence() {
    let (store, base) = Storage::from_uri("memory://lsm-take-eq").await.unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    // 40 fragments across 3 L2 SSTs (16 + 16 + 8), 100 rows each = 4,000 rows.
    let mut flat_frags: Vec<Fragment> = (0..40u64).map(|id| make_frag(id, 100, None)).collect();
    let flat_v1 = make_flat_manifest(1, flat_frags.clone());
    let mut curr = cutover_flat_to_lsm(&store, &base, &flat_v1, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();

    // Unaligned scatter delete across SST 0 (id=3,15), SST 1 (id=16,25), SST 2 (id=35),
    // plus repeated delete on id=15 in a second commit, plus tail appends id=40,41!
    let mut actions1 = Vec::new();
    for &(fid, del_cnt) in &[(3u64, 20usize), (15, 10), (16, 40), (25, 30), (35, 50)] {
        let prev = flat_frags[fid as usize].clone();
        let del = DeletionFile {
            read_version: 2,
            id: 500 + fid,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(del_cnt),
            base_id: None,
            path: None,
            inline: None,
        };
        actions1.push(make_replace_deletion_action(&prev, Some(&del)).unwrap());
        flat_frags[fid as usize].deletion_file = Some(del);
    }
    curr = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &curr,
        LsmCommitDelta {
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: actions1,
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 5,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(39),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await
    .unwrap();

    // Flush v3 to L1 so we test L2 + L1 + L0 simultaneously!
    let plan = plan_domain_compaction(&store, &base, &reader, &curr, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .unwrap();
    let sb = reader.load_superblock(&curr).await.unwrap();
    curr = build_compacted_manifest(&store, &base, &curr, &sb, &plan, 4_000_000_000)
        .await
        .unwrap()
        .unwrap();

    // Second update on frag 15 (10 -> 35 deleted) + append frag 40 (50 rows) & 41 (75 rows) in L0!
    let del15_v2 = DeletionFile {
        read_version: 4,
        id: 999,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(35),
        base_id: None,
        path: None,
        inline: None,
    };
    let a15 = make_replace_deletion_action(&flat_frags[15], Some(&del15_v2)).unwrap();
    flat_frags[15].deletion_file = Some(del15_v2);

    let f40 = make_frag(40, 50, None);
    let a40 = make_upsert_frag_action(None, &f40).unwrap();
    flat_frags.push(f40);

    let f41 = make_frag(41, 75, None);
    let a41 = make_upsert_frag_action(None, &f41).unwrap();
    flat_frags.push(f41);

    curr = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &curr,
        LsmCommitDelta {
            version: 5,
            timestamp_nanos: 5_000_000_000,
            frag_actions: vec![a15, a40, a41],
            frag_count_delta: 2,
            total_rows_delta: 125,
            data_files_delta: 2,
            data_file_bytes_delta: 16_384,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(41),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await
    .unwrap();

    // Full scan must match Flat fragment-for-fragment.
    let resolved = reader.resolve_all_fragments(&curr).await.unwrap();
    assert_eq!(resolved, flat_frags);

    // Exhaustive `take(offset)` across boundary offsets of EVERY fragment!
    let mut expected_cursor = 0u64;
    for frag in &flat_frags {
        let vis = fragment_visible_rows(frag).unwrap();
        for probe in [0, vis / 2, vis - 1] {
            let global_offset = expected_cursor + probe;
            let (found_frag, local) = reader
                .lookup_fragments_by_row_offsets(&curr, &[global_offset])
                .await
                .unwrap()
                .pop()
                .flatten()
                .unwrap();
            assert_eq!(found_frag.id, frag.id, "offset {global_offset}");
            assert_eq!(local, probe, "offset {global_offset}");
        }
        expected_cursor += vis;
    }
    assert_eq!(
        curr.manifest_lsm.as_ref().unwrap().visible_rows,
        expected_cursor
    );
    assert!(
        reader
            .lookup_fragments_by_row_offsets(&curr, &[expected_cursor])
            .await
            .unwrap()
            .pop()
            .flatten()
            .is_none()
    );

    // Point lookups across SSTs, L1, and L0.
    assert_eq!(
        reader.lookup_fragment(&curr, 15).await.unwrap().as_ref(),
        Some(&flat_frags[15])
    );
    assert_eq!(
        reader.lookup_fragment(&curr, 41).await.unwrap().as_ref(),
        Some(&flat_frags[41])
    );

    // Unknown physical_rows must be rejected cleanly on flat-to-LSM cutover per spec.
    let mut unknown_frag = make_frag(0, 10, None);
    unknown_frag.physical_rows = None;
    let flat_unknown = make_flat_manifest(1, vec![unknown_frag]);
    let err = cutover_flat_to_lsm(&store, &base, &flat_unknown, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");
}

/// Concurrent `frag` and `idx` compactors + foreground writers + `Overwrite` + `Restore`,
/// verifying independent domain compaction succeeds while stale compactors fail 3-way preconditions.
#[tokio::test]
async fn test_independent_domain_compaction_and_three_way_preconditions() {
    let (store, base) = Storage::from_uri("memory://lsm-compact-precond")
        .await
        .unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    let flat_v1 = make_flat_manifest(1, (0..20u64).map(|id| make_frag(id, 50, None)).collect());
    let v2 = cutover_flat_to_lsm(&store, &base, &flat_v1, &[], 2, 2_000_000_000, &cfg)
        .await
        .unwrap();

    // Commit v3 adding a fragment (frag L0) AND an index (idx L0).
    let f20 = make_frag(20, 50, None);
    let idx_uuid = Uuid::new_v4();
    let idx = IndexMetadata {
        uuid: idx_uuid,
        name: "vec_idx".to_string(),
        fields: vec![0],
        dataset_version: 3,
        fragment_bitmap: Some(RoaringBitmap::from_iter(0..21u32)),
        index_details: None,
        index_version: 1,
        created_at: None,
        base_id: None,
        files: None,
        covering_fields: vec![],
        minor_version: 0,
        clustering_id: None,
        metadata: HashMap::new(),
        local_fragment_aliases: std::collections::BTreeMap::new(),
    };
    let idx_act =
        make_upsert_idx_action(&idx, crate::feature_flags::CoveringContract::Suffix, false)
            .unwrap();
    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f20).unwrap()],
            frag_count_delta: 1,
            total_rows_delta: 50,
            data_files_delta: 1,
            data_file_bytes_delta: 8192,
            deletion_files_delta: 0,
            idx_actions: vec![idx_act],
            updated_schema: None,
            next_max_fragment_id: Some(20),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await
    .unwrap();

    // Two compactors plan concurrently from v3: one for `frag`, one for `idx`, plus a SECOND
    // competing `frag` compactor!
    let frag_plan_a = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .unwrap();
    let frag_plan_b = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .unwrap();
    let idx_plan = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Idx, &cfg)
        .await
        .unwrap()
        .unwrap();

    let sb3 = reader.load_superblock(&v3).await.unwrap();
    for plan in [&frag_plan_a, &idx_plan] {
        let mut incomplete = plan.clone();
        incomplete.new_frag_root = None;
        incomplete.new_idx_root = None;
        assert!(
            build_compacted_manifest(&store, &base, &v3, &sb3, &incomplete, 4)
                .await
                .unwrap()
                .is_none()
        );
        let mut invalid = plan.clone();
        invalid.flush.as_mut().unwrap().from_seq += 1;
        assert!(!validate_compaction_preconditions(
            &v3,
            &sb3.superblock,
            &invalid
        ));
    }

    // Meanwhile, a foreground writer commits v4 appending frag 21!
    let f21 = make_frag(21, 50, None);
    let v4 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v3,
        LsmCommitDelta {
            version: 4,
            timestamp_nanos: 4_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f21).unwrap()],
            frag_count_delta: 1,
            total_rows_delta: 50,
            data_files_delta: 1,
            data_file_bytes_delta: 8192,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(21),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &cfg,
    )
    .await
    .unwrap();

    // 1. `frag_plan_a` rebases cleanly onto v4 (all 3 preconditions still hold for prefix <= 3!),
    //    preserving v4's pending frag 21 in `frag_l0_tail`!
    let sb4 = reader.load_superblock(&v4).await.unwrap();
    let v5 = build_compacted_manifest(&store, &base, &v4, &sb4, &frag_plan_a, 5_000_000_000)
        .await
        .unwrap()
        .expect("frag_plan_a must succeed via watermark rebase over v4");
    assert_eq!(v5.manifest_lsm.as_ref().unwrap().fragment_l0_tail.len(), 1);
    assert_eq!(v5.manifest_lsm.as_ref().unwrap().fragment_l0_tail[0].seq, 4);

    // 2. Competing `frag_plan_b` MUST be rejected (returns None -> discard!) on v5!
    let sb5 = reader.load_superblock(&v5).await.unwrap();
    assert!(
        build_compacted_manifest(&store, &base, &v5, &sb5, &frag_plan_b, 6_000_000_000)
            .await
            .unwrap()
            .is_none(),
        "stale same-domain compactor MUST be discarded"
    );

    // 3. Independent `idx_plan` (planned from v3!) MUST STILL SUCCEED on v5 because `idx_root`
    //    and `idx_l0_tail` were untouched by `frag_plan_a`!
    let v6 = build_compacted_manifest(&store, &base, &v5, &sb5, &idx_plan, 6_000_000_000)
        .await
        .unwrap()
        .expect("independent idx compactor must succeed alongside frag compaction");
    assert!(v6.manifest_lsm.as_ref().unwrap().index_l0_tail.is_empty());
    assert_eq!(reader.resolve_all_fragments(&v6).await.unwrap().len(), 22);
    let idx_lookup: Vec<_> = reader
        .resolve_all_indices(&v6)
        .await
        .unwrap()
        .into_iter()
        .filter(|idx| idx.name == "vec_idx")
        .collect();
    assert_eq!(idx_lookup.len(), 1);
    assert_eq!(idx_lookup[0].uuid, idx_uuid);

    // 4. Plan a compaction from v6, then run a base rewrite -> stale compactor MUST be discarded!
    let plan_before_overwrite =
        plan_domain_compaction(&store, &base, &reader, &v6, LsmDomain::Frag, &cfg)
            .await
            .unwrap()
            .unwrap();
    let v7_overwrite = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(6, vec![make_frag(22, 10, None)]),
        &[],
        7,
        7_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let sb7 = reader.load_superblock(&v7_overwrite).await.unwrap();
    assert!(
        build_compacted_manifest(
            &store,
            &base,
            &v7_overwrite,
            &sb7,
            &plan_before_overwrite,
            8_000_000_000
        )
        .await
        .unwrap()
        .is_none(),
        "compactor planned before Overwrite MUST be discarded"
    );
}

#[tokio::test]
async fn forced_drain_keeps_clean_packs_and_consumes_short_inserts() -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    // Intentionally set a high l2_rewrite_ratio to verify CompactionPolicy::FullDrain
    // drains small overlapping deltas and short gap inserts unconditionally.
    let cfg = LsmConfig {
        max_l1_runs: 8,
        leaf_entries: 8,
        sst_leaves: 1,
        l2_rewrite_ratio: 0.99,
        compaction_policy: CompactionPolicy::FullDrain,
        ..external_lsm_config()
    };
    let frags: Vec<Fragment> = (0..16)
        .map(|n| make_frag(if n < 8 { n } else { n + 1 }, 10, None))
        .collect();
    let flat = make_flat_manifest(1, frags.clone());
    let parent = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let original = reader
        .load_superblock(&parent)
        .await?
        .superblock
        .fragment_root
        .unwrap()
        .l2_packs;
    let mut delta = empty_commit_delta(3);
    append_test_fragment(&mut delta, &parent, 8);
    append_test_fragment(&mut delta, &parent, 17);
    let next = build_lsm_commit_manifest(&store, &base, &reader, &parent, delta, &cfg).await?;
    let plan = plan_domain_compaction(&store, &base, &reader, &next, LsmDomain::Frag, &cfg)
        .await?
        .unwrap();
    let root = plan.new_frag_root.unwrap();
    assert!(root.l1_runs.is_empty());
    assert_eq!(root.l2_packs.len(), 4);
    assert_eq!(original[0], root.l2_packs[0]);
    assert_eq!(original[1], root.l2_packs[2]);
    let mut prefix = 0u64;
    let derived_prefixes: Vec<u64> = root
        .l2_leaves
        .iter()
        .map(|leaf| {
            let p = prefix;
            prefix += leaf.leaf_visible_rows;
            p
        })
        .collect();
    assert_eq!(derived_prefixes, [0, 80, 90, 170]);

    // Also verify a small deletion inside pack 0 (< 0.99 overlap ratio) is drained to L2
    // while untouched pack 1 is preserved verbatim.
    let del = DeletionFile {
        read_version: 3,
        id: 1,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: None,
    };
    let mut del_delta = empty_commit_delta(3);
    del_delta
        .frag_actions
        .push(make_replace_deletion_action(&frags[0], Some(&del))?);
    let with_del =
        build_lsm_commit_manifest(&store, &base, &reader, &parent, del_delta, &cfg).await?;
    let del_plan = plan_domain_compaction(&store, &base, &reader, &with_del, LsmDomain::Frag, &cfg)
        .await?
        .unwrap();
    let del_root = del_plan.new_frag_root.unwrap();
    assert!(
        del_root.l1_runs.is_empty(),
        "FullDrain must drain overlapping delta regardless of l2_rewrite_ratio"
    );
    assert_ne!(original[0], del_root.l2_packs[0]);
    assert_eq!(original[1], del_root.l2_packs[1]);
    Ok(())
}

#[tokio::test]
async fn max_pending_runs_allows_writer_default_and_full_drain() -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let mut cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 4,
        compaction_policy: CompactionPolicy::Default,
        ..external_lsm_config()
    };
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    for id in 1..=8 {
        let mut delta = empty_commit_delta(head.version + 1);
        append_test_fragment(&mut delta, &head, id);
        head = build_lsm_commit_manifest(&store, &base, &reader, &head, delta, &cfg).await?;
    }
    let mut ninth = empty_commit_delta(head.version + 1);
    append_test_fragment(&mut ninth, &head, 9);
    let assisted = build_lsm_commit_manifest(&store, &base, &reader, &head, ninth, &cfg).await?;
    assert_eq!(assisted.version, head.version + 1);
    let sb = reader.load_superblock(&head).await?;
    let before = sb.superblock.fragment_root.as_ref().unwrap();
    assert_eq!(before.l1_runs.len(), 8);
    let plan = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg)
        .await?
        .unwrap();
    let after = plan.new_frag_root.as_ref().unwrap();
    assert!(
        after.l1_runs.len() < before.l1_runs.len(),
        "Default compaction must reduce run count ({} -> {})",
        before.l1_runs.len(),
        after.l1_runs.len()
    );
    let head = build_compacted_manifest(&store, &base, &head, &sb, &plan, 11)
        .await?
        .unwrap();
    cfg.max_l1_runs = 1;
    cfg.compaction_policy = CompactionPolicy::FullDrain;
    let sb = reader.load_superblock(&head).await?;
    let head = if let Some(plan) =
        plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg).await?
    {
        assert!(plan.new_frag_root.as_ref().unwrap().l1_runs.is_empty());
        build_compacted_manifest(&store, &base, &head, &sb, &plan, 12)
            .await?
            .unwrap()
    } else {
        assert!(after.l1_runs.is_empty());
        head
    };
    let mut delta = empty_commit_delta(head.version + 1);
    append_test_fragment(&mut delta, &head, 9);
    let resumed = build_lsm_commit_manifest(&store, &base, &reader, &head, delta, &cfg).await?;
    assert_eq!(
        reader.resolve_all_fragments(&assisted).await?,
        reader.resolve_all_fragments(&resumed).await?
    );
    assert_eq!(
        reader.resolve_all_fragments(&resumed).await?,
        (0..10)
            .map(|id| make_frag(id, 10, None))
            .collect::<Vec<_>>()
    );
    Ok(())
}

#[tokio::test]
async fn inherited_superblock_rebinds_safely_and_rejects_missing_base() -> lance_core::Result<()> {
    let (store, root) = Storage::from_uri("memory://").await?;
    let source = root.clone().join("source");
    let target = root.join("target");
    let source_reader = LsmManifestReader::new(store.clone(), source.clone());
    let cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 2,
        compaction_policy: CompactionPolicy::Default,
        ..external_lsm_config()
    };
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut head = cutover_flat_to_lsm(&store, &source, &flat, &[], 2, 2, &cfg).await?;
    for id in 1..=3 {
        let mut delta = empty_commit_delta(head.version + 1);
        append_test_fragment(&mut delta, &head, id);
        head =
            build_lsm_commit_manifest(&store, &source, &source_reader, &head, delta, &cfg).await?;
    }
    let source_plan = plan_domain_compaction(
        &store,
        &source,
        &source_reader,
        &head,
        LsmDomain::Frag,
        &cfg,
    )
    .await?
    .unwrap();
    let cloned = head.shallow_clone(
        Some("main".into()),
        source.to_string(),
        0,
        Some("branch".into()),
        "1-clone.txn".into(),
    );
    let clone_reader =
        LsmManifestReader::new(store.clone(), target.clone()).with_base_resolver(Arc::new(
            TestMapBaseResolver::single(0, store.clone(), source.clone()),
        ));
    let loaded = clone_reader.load_superblock(&cloned).await?;
    assert_eq!(loaded.effective_base_id, Some(0));
    let saved = clone_reader.resolve_all_fragments(&cloned).await?;
    assert_eq!(saved.len(), 4);

    // 1. A plan prepared against the source root must NOT apply to the shallow clone.
    let _ = store.io_stats_incremental();
    let applied_wrong_origin =
        build_compacted_manifest(&store, &target, &cloned, &loaded, &source_plan, 6).await?;
    assert!(
        applied_wrong_origin.is_none(),
        "source-prepared plan must fail preconditions on shallow clone"
    );
    assert_eq!(store.io_stats_incremental().write_iops, 0);

    // 2. Missing base_id in Manifest.base_paths must fail closed with 0 writes.
    let mut broken = cloned.clone();
    broken.base_paths.clear();
    let mut append_broken = empty_commit_delta(broken.version + 1);
    append_test_fragment(&mut append_broken, &broken, 4);
    let _ = store.io_stats_incremental();
    for err in [
        plan_domain_compaction(
            &store,
            &target,
            &clone_reader,
            &broken,
            LsmDomain::Frag,
            &cfg,
        )
        .await
        .unwrap_err(),
        build_lsm_commit_manifest(&store, &target, &clone_reader, &broken, append_broken, &cfg)
            .await
            .unwrap_err(),
    ] {
        assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
        assert!(err.to_string().contains("unknown base_id 0"), "{err}");
    }
    assert_eq!(store.io_stats_incremental().write_iops, 0);

    // 3. Valid shallow clone accepts incremental append, prefix merge, and full drain with
    //    inherited refs explicitly rebound to Some(0) and local refs at None.
    let mut append = empty_commit_delta(cloned.version + 1);
    append_test_fragment(&mut append, &cloned, 4);
    let after_append =
        build_lsm_commit_manifest(&store, &target, &clone_reader, &cloned, append, &cfg).await?;
    let sb_after_append = clone_reader.load_superblock(&after_append).await?;
    let prefix_plan = plan_domain_compaction(
        &store,
        &target,
        &clone_reader,
        &after_append,
        LsmDomain::Frag,
        &cfg,
    )
    .await?
    .expect("local prefix merge plan");
    let after_prefix = build_compacted_manifest(
        &store,
        &target,
        &after_append,
        &sb_after_append,
        &prefix_plan,
        7,
    )
    .await?
    .expect("after prefix merge");
    let reachable = clone_reader.collect_reachable_files(&after_prefix).await?;
    assert!(
        reachable.meta_objects.iter().any(|(b, _)| *b == Some(0)),
        "inherited objects must remain attributed to base_id Some(0)"
    );
    assert!(
        reachable.meta_objects.iter().any(|(b, _)| b.is_none()),
        "newly written clone objects must remain local (base_id None)"
    );

    let drain_cfg = LsmConfig {
        max_l1_runs: 1,
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg.clone()
    };
    let sb_prefix = clone_reader.load_superblock(&after_prefix).await?;
    let drain_plan = plan_domain_compaction(
        &store,
        &target,
        &clone_reader,
        &after_prefix,
        LsmDomain::Frag,
        &drain_cfg,
    )
    .await?
    .expect("local full drain plan");
    let after_drain =
        build_compacted_manifest(&store, &target, &after_prefix, &sb_prefix, &drain_plan, 8)
            .await?
            .expect("after full drain");

    // Cold reopen of source keeps local base_id None; cold reopen of clone attributes inherited
    // fragments 0..=3 to Some(0) and newly appended fragment 4 to None.
    let cold_source = LsmManifestReader::new(store.clone(), source.clone());
    assert_eq!(
        cold_source.resolve_all_fragments(&head).await?,
        (0..=3)
            .map(|id| make_frag(id, 10, None))
            .collect::<Vec<_>>()
    );
    let cold_clone =
        LsmManifestReader::new(store.clone(), target.clone()).with_base_resolver(Arc::new(
            TestMapBaseResolver::single(0, store.clone(), source.clone()),
        ));
    let mut expected_clone = saved;
    expected_clone.push(make_frag(4, 10, None));
    assert_eq!(
        cold_clone.resolve_all_fragments(&after_drain).await?,
        expected_clone
    );
    Ok(())
}

/// Proves:
/// 1. `resolve_live_fragment_ids` reads ZERO fragment leaves on clean L2, dirty L2+L1,
///    and dirty L2+L1+spilled-L0 (only 1-RTT footer suffix read on spilled L0).
/// 2. Insert+remove cancellation in a flushed L0 interval advances `materialized_seq`
///    without emitting an empty L1 run.
/// 3. Folding removal tombstones into L2 drops them cleanly.
#[tokio::test]
async fn test_live_fragment_ids_leaf_free_and_cancellation() {
    let (store, base) = Storage::from_uri("memory://live-ids-leaf-free")
        .await
        .unwrap();
    let cfg = external_lsm_config();

    let frags: Vec<Fragment> = (0..24u64).map(|id| make_frag(id, 10, None)).collect();
    let flat = make_flat_manifest(1, frags.clone());
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
        .await
        .unwrap();

    // Cold reader on clean L2: ONLY 1 superblock GET, 0 pack/leaf GETs!
    let cold1 = LsmManifestReader::new(store.clone(), base.clone());
    let _ = store.io_stats_incremental();
    let live2 = cold1.resolve_live_fragment_ids(&v2).await.unwrap();
    let io_clean = store.io_stats_incremental();
    assert_eq!(live2, RoaringBitmap::from_iter(0..24u32));
    assert_eq!(
        io_clean.read_iops, 1,
        "clean L2 resolve_live_fragment_ids must only read superblock (0 leaf reads)"
    );
    assert_eq!(cold1.cache().diagnostics().snapshot().leaf_misses, 0);

    // Add a spilled L0 commit (insert 24, remove 5, replace deletion on 3).
    let spill_cfg = LsmConfig {
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        ..cfg.clone()
    };
    let mut d3 = empty_commit_delta(3);
    d3.push_upsert(None, &make_frag(24, 15, None)).unwrap();
    d3.push_remove(&frags[5]).unwrap();
    let del3 = DeletionFile {
        read_version: 3,
        id: 777,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(2),
        base_id: None,
        path: None,
        inline: None,
    };
    d3.push_replace_deletion(&frags[3], Some(&del3)).unwrap();
    let v3 = build_lsm_commit_manifest(&store, &base, &cold1, &v2, d3, &spill_cfg)
        .await
        .unwrap();

    let entry = &v3.manifest_lsm.as_ref().unwrap().fragment_l0_tail[0];
    let Some(pb::fragment_l0_entry::Payload::SpilledPack(pack)) = &entry.payload else {
        panic!("expected spilled delta");
    };
    assert_eq!((pack.added_fragments, pack.removed_fragments), (1, 1));

    // Cold reader on L2 + spilled L0: 1 superblock GET + 1 footer suffix GET, 0 leaf reads!
    let cold2 = LsmManifestReader::new(store.clone(), base.clone());
    let _ = store.io_stats_incremental();
    let live3 = cold2.resolve_live_fragment_ids(&v3).await.unwrap();
    let io_spilled = store.io_stats_incremental();
    let mut expected3 = RoaringBitmap::from_iter(0..25u32);
    expected3.remove(5);
    assert_eq!(live3, expected3);
    assert_eq!(
        io_spilled.read_iops, 2,
        "dirty spilled-L0 resolve_live_fragment_ids must do 1 sb GET + 1 footer GET (0 leaf reads)"
    );
    assert_eq!(cold2.cache().diagnostics().snapshot().leaf_misses, 0);
    assert_eq!(cold2.cache().diagnostics().snapshot().ipc_decodes, 0);

    // Insert + remove cancellation within a flushed L0 interval -> 0 empty L1 runs, materialized_seq advances!
    let full_cfg = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg.clone()
    };
    let plan3 = plan_domain_compaction(&store, &base, &cold2, &v3, LsmDomain::Frag, &full_cfg)
        .await
        .unwrap()
        .unwrap();
    let sb3 = cold2.load_superblock(&v3).await.unwrap();
    let v4 = build_compacted_manifest(&store, &base, &v3, &sb3, &plan3, 4)
        .await
        .unwrap()
        .unwrap();
    // Removal tombstone for frag 5 was folded into L2 and dropped.
    let sb4 = cold2.load_superblock(&v4).await.unwrap();
    assert!(
        sb4.superblock
            .fragment_root
            .as_ref()
            .unwrap()
            .l1_runs
            .is_empty()
    );
    assert_eq!(
        cold2.resolve_live_fragment_ids(&v4).await.unwrap(),
        expected3
    );

    // Insert frag 25 at v5, remove frag 25 at v6, then flush L0 -> cancels out with 0 L1 runs!
    let mut d5 = empty_commit_delta(5);
    let f25 = make_frag(25, 10, None);
    d5.push_upsert(None, &f25).unwrap();
    let v5 = build_lsm_commit_manifest(&store, &base, &cold2, &v4, d5, &cfg)
        .await
        .unwrap();
    let mut d6 = empty_commit_delta(6);
    d6.push_remove(&f25).unwrap();
    let v6 = build_lsm_commit_manifest(&store, &base, &cold2, &v5, d6, &cfg)
        .await
        .unwrap();
    let plan6 = plan_domain_compaction(&store, &base, &cold2, &v6, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .unwrap();
    let sb6 = cold2.load_superblock(&v6).await.unwrap();
    let v7 = build_compacted_manifest(&store, &base, &v6, &sb6, &plan6, 7)
        .await
        .unwrap()
        .unwrap();
    let sb7 = cold2.load_superblock(&v7).await.unwrap();
    let root7 = sb7.superblock.fragment_root.as_ref().unwrap();
    assert_eq!(root7.materialized_seq, 6);
    assert!(
        root7.l1_runs.is_empty(),
        "cancelling insert+remove interval must NOT emit an empty L1 run"
    );
    assert_eq!(
        cold2.resolve_live_fragment_ids(&v7).await.unwrap(),
        expected3
    );
}

#[tokio::test]
async fn stalled_fragment_merge_exceeding_decoded_budget_rebuilds_base() -> lance_core::Result<()> {
    let (store, base) = Storage::from_uri("memory://stalled-merge-rebuild").await?;
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_l0_bytes: 0,
        max_l0_entries: 1,
        max_l1_runs: 8,
        ..external_lsm_config()
    };

    let mut current_frag = make_frag(0, 10, None);
    let flat = make_flat_manifest(1, vec![current_frag.clone()]);
    let mut curr = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;

    // Each L1 run pins both a decoded Arrow page (~9 MiB) and an expanded
    // protobuf action (~9 MiB) during streaming L2 merge, so 5 runs exceed the
    // 64 MiB default decoded budget while remaining tiny compressed.
    let pad = "x".repeat(9 * 1024 * 1024);
    let mut latest_value = String::new();
    for step in 1..=5u64 {
        let mut next_frag = current_frag.clone();
        latest_value = format!("rev-{step:02}-{pad}");
        next_frag
            .metadata
            .insert("blob".to_string(), latest_value.clone());
        let mut delta = empty_commit_delta(2 + step);
        delta.push_upsert(Some(&current_frag), &next_frag)?;
        curr = build_lsm_commit_manifest(&store, &base, &reader, &curr, delta, &cfg).await?;
        current_frag = next_frag;
    }

    let sb_before = reader.load_superblock(&curr).await?;
    assert_eq!(
        sb_before
            .superblock
            .fragment_root
            .as_ref()
            .unwrap()
            .l1_runs
            .len(),
        5
    );

    // An explicit budget below the default must still fail closed rather than
    // triggering the full-snapshot rebuild fallback.
    let tight_cfg = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        max_decoded_compaction_bytes: writer::DEFAULT_MAX_DECODED_COMPACTION_BYTES - 1,
        ..cfg.clone()
    };
    let tight_err =
        plan_domain_compaction(&store, &base, &reader, &curr, LsmDomain::Frag, &tight_cfg)
            .await
            .unwrap_err();
    assert!(is_maintenance_required_error(&tight_err), "{tight_err}");

    let drain_cfg = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg
    };
    let plan = plan_domain_compaction(&store, &base, &reader, &curr, LsmDomain::Frag, &drain_cfg)
        .await?
        .expect("stalled fragment merge must rebuild the base");
    let compacted = build_compacted_manifest(&store, &base, &curr, &sb_before, &plan, 8)
        .await?
        .expect("compaction preconditions must hold");

    let meta = compacted.manifest_lsm.as_ref().unwrap();
    assert!(meta.fragment_l0_tail.is_empty());
    assert_eq!(
        (
            meta.total_fragments,
            meta.total_rows,
            meta.visible_rows,
            meta.total_data_files,
            meta.total_data_file_bytes,
            meta.total_deletion_files,
        ),
        (1, 10, 10, 1, 8192, 0)
    );

    let cold = LsmManifestReader::new(store, base);
    let sb_after = cold.load_superblock(&compacted).await?;
    assert!(
        sb_after
            .superblock
            .fragment_root
            .as_ref()
            .unwrap()
            .l1_runs
            .is_empty()
    );
    let looked_up = cold.lookup_fragments(&compacted, &[0]).await?;
    assert_eq!(looked_up.len(), 1);
    let (frag_id, frag) = &looked_up[0];
    assert_eq!(*frag_id, 0);
    let frag = frag.as_ref().expect("fragment 0 must exist");
    assert_eq!(
        frag.metadata.get("blob").map(String::as_str),
        Some(latest_value.as_str())
    );
    assert_eq!(
        cold.resolve_all_fragments(&compacted).await?,
        vec![current_frag]
    );
    Ok(())
}
