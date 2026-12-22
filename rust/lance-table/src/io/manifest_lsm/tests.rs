// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end production acceptance test suite for Disaggregated Metadata LSM.

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::Error;
use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use roaring::RoaringBitmap;
use rstest::rstest;
use uuid::Uuid;

use crate::feature_flags::{
    FLAG_MANIFEST_LSM, FLAG_NON_REUSABLE_FIELD_IDS, FLAG_STABLE_ROW_IDS, FLAG_TABLE_UUID,
    ensure_can_read_manifest,
};
use crate::format::{
    BasePath, ClusteringDefinition, DataFile, DataStorageFormat, DeletionFile, DeletionFileType,
    Fragment, IndexMetadata, LsmDomain, LsmSuperblockLocation, Manifest, ManifestBuildConfig, pb,
};
use crate::io::commit::{
    CommitHandler, ManifestNamingScheme, RenameCommitHandler, write_manifest_file_to_path,
};
use crate::io::manifest::read_manifest;
use crate::system_index::mem_wal::MEM_WAL_INDEX_NAME;
use crate::transaction::Operation;
use crate::transaction::test_support::sample_index_metadata;

use super::*;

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

fn external_lsm_config() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0, // Force external SSTs so L2/L1/L0 paths are exercised.
        inline_schema_bytes: 4 * 1024,
        inline_l0_bytes: 4 * 1024,
        max_l0_entries: 16,
        max_l1_runs: 2,
        l2_rewrite_ratio: 0.25,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 8,
        sst_leaves: 2, // 16 fragments per SST -> multiple SSTs on small fast tests!
        recent_tx_window: 100,
        two_dim: TwoDimLayoutConfig::default(),
    }
}

/// Matrix #1: Unaligned scatter delete + tail append + repeated updates on the same fragment,
/// verifying exact `lookup_fragment_by_row_offset` (`take(offset)`) & scan equivalence vs Flat,
/// plus `visible_rows == None` fallback refusal.
#[tokio::test]
async fn test_scatter_delete_append_and_take_equivalence() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-take-eq").await.unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    // 40 fragments across 3 L2 SSTs (16 + 16 + 8), 100 rows each = 4,000 rows.
    let mut flat_frags: Vec<Fragment> = (0..40u64).map(|id| make_frag(id, 100, None)).collect();
    let flat_v1 = make_flat_manifest(1, flat_frags.clone());
    let mut curr = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_v1,
        &[],
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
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
            tx_uuid: "tx-del-1".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: actions1,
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
    curr = build_compacted_manifest(
        &store,
        &base,
        &curr,
        &sb,
        &plan,
        "tx-compact-1".into(),
        4_000_000_000,
    )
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
            tx_uuid: "tx-del-append-2".into(),
            version: 5,
            timestamp_nanos: 5_000_000_000,
            frag_actions: vec![a15, a40, a41],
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
        let vis = fragment_visible_rows(frag).unwrap().unwrap();
        for probe in [0, vis / 2, vis - 1] {
            let global_offset = expected_cursor + probe;
            let (found_frag, local) = reader
                .lookup_fragment_by_row_offset(&curr, global_offset)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(found_frag.id, frag.id, "offset {global_offset}");
            assert_eq!(local, probe, "offset {global_offset}");
        }
        expected_cursor += vis;
    }
    assert_eq!(
        curr.manifest_lsm.as_ref().unwrap().visible_rows,
        Some(expected_cursor)
    );
    assert!(
        reader
            .lookup_fragment_by_row_offset(&curr, expected_cursor)
            .await
            .unwrap()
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

    // Unknown visible_rows must refuse approximate take and signal fallback.
    let mut unknown_frag = make_frag(0, 10, None);
    unknown_frag.physical_rows = None;
    let flat_unknown = make_flat_manifest(1, vec![unknown_frag]);
    let lsm_unknown = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_unknown,
        &[],
        "tx-unk".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    assert_eq!(
        lsm_unknown.manifest_lsm.as_ref().unwrap().visible_rows,
        None
    );
    let err = reader
        .lookup_fragment_by_row_offset(&lsm_unknown, 0)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
}

/// Matrix #4: Concurrent `frag` and `idx` compactors + foreground writers + `Overwrite` + `Restore`,
/// verifying independent domain compaction succeeds while stale compactors fail 3-way preconditions.
#[tokio::test]
async fn test_independent_domain_compaction_and_three_way_preconditions() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-compact-precond")
        .await
        .unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    let flat_v1 = make_flat_manifest(1, (0..20u64).map(|id| make_frag(id, 50, None)).collect());
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_v1,
        &[],
        "tx-v2".into(),
        2,
        2_000_000_000,
        &cfg,
    )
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
    let idx_pb =
        encode_index_metadata(&idx, crate::feature_flags::CoveringContract::Suffix, false).unwrap();
    let idx_act = pb::LsmIdxDeltaAction {
        index_key: index_sort_key(&idx.name, &idx.uuid),
        index_uuid: idx.uuid.as_bytes().to_vec(),
        index_name: idx.name.clone(),
        action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(idx_pb)),
    };
    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            tx_uuid: "tx-v3".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f20).unwrap()],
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
            build_compacted_manifest(
                &store,
                &base,
                &v3,
                &sb3,
                &incomplete,
                "incomplete".into(),
                4
            )
            .await
            .unwrap()
            .is_none()
        );
        let mut invalid = plan.clone();
        invalid.from_seq += 1;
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
            tx_uuid: "tx-v4".into(),
            version: 4,
            timestamp_nanos: 4_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f21).unwrap()],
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
    let v5 = build_compacted_manifest(
        &store,
        &base,
        &v4,
        &sb4,
        &frag_plan_a,
        "tx-compact-frag-a".into(),
        5_000_000_000,
    )
    .await
    .unwrap()
    .expect("frag_plan_a must succeed via watermark rebase over v4");
    assert_eq!(v5.manifest_lsm.as_ref().unwrap().frag_l0_tail.len(), 1);
    assert_eq!(v5.manifest_lsm.as_ref().unwrap().frag_l0_tail[0].seq, 4);

    // 2. Competing `frag_plan_b` MUST be rejected (returns None -> discard!) on v5!
    let sb5 = reader.load_superblock(&v5).await.unwrap();
    assert!(
        build_compacted_manifest(
            &store,
            &base,
            &v5,
            &sb5,
            &frag_plan_b,
            "tx-compact-frag-b".into(),
            6_000_000_000,
        )
        .await
        .unwrap()
        .is_none(),
        "stale same-domain compactor MUST be discarded"
    );

    // 3. Independent `idx_plan` (planned from v3!) MUST STILL SUCCEED on v5 because `idx_root`
    //    and `idx_l0_tail` were untouched by `frag_plan_a`!
    let v6 = build_compacted_manifest(
        &store,
        &base,
        &v5,
        &sb5,
        &idx_plan,
        "tx-compact-idx".into(),
        6_000_000_000,
    )
    .await
    .unwrap()
    .expect("independent idx compactor must succeed alongside frag compaction");
    assert!(v6.manifest_lsm.as_ref().unwrap().idx_l0_tail.is_empty());
    assert_eq!(reader.resolve_all_fragments(&v6).await.unwrap().len(), 22);
    let idx_lookup = reader.lookup_indices_by_name(&v6, "vec_idx").await.unwrap();
    assert_eq!(idx_lookup.len(), 1);
    assert_eq!(idx_lookup[0].uuid, idx_uuid);

    // 4. Plan a compaction from v6, then run Overwrite -> stale compactor MUST be discarded!
    let plan_before_overwrite =
        plan_domain_compaction(&store, &base, &reader, &v6, LsmDomain::Frag, &cfg)
            .await
            .unwrap()
            .unwrap();
    let v7_overwrite = build_lsm_overwrite_manifest(
        &store,
        &base,
        &reader,
        Some(&v6),
        test_schema(),
        &[make_frag(22, 10, None)],
        "tx-overwrite".into(),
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
            "tx-stale-after-overwrite".into(),
            8_000_000_000,
        )
        .await
        .unwrap()
        .is_none(),
        "compactor planned before Overwrite MUST be discarded"
    );
}

#[tokio::test]
async fn forced_drain_keeps_clean_packs_and_consumes_short_inserts() -> lance_core::Result<()> {
    let (store, base) = ObjectStore::from_uri("memory://").await?;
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
    let parent =
        cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg).await?;
    let original = reader
        .load_superblock(&parent)
        .await?
        .superblock
        .frag_root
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
    assert_eq!(
        root.l2_leaves
            .iter()
            .map(|leaf| leaf.visible_rows_prefix_sum)
            .collect::<Vec<_>>(),
        [0, 80, 90, 170]
    );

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
async fn bounded_prefix_preserves_newer_runs_and_hard_stop_allows_drain() -> lance_core::Result<()>
{
    let (store, base) = ObjectStore::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let mut cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 4,
        compaction_policy: CompactionPolicy::PrefixConsolidation { max_runs: 2 },
        ..external_lsm_config()
    };
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut head =
        cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg).await?;
    for id in 1..=8 {
        let mut delta = empty_commit_delta(head.version + 1);
        append_test_fragment(&mut delta, &head, id);
        head = build_lsm_commit_manifest(&store, &base, &reader, &head, delta, &cfg).await?;
    }
    let mut blocked = empty_commit_delta(head.version + 1);
    append_test_fragment(&mut blocked, &head, 9);
    let err = build_lsm_commit_manifest(&store, &base, &reader, &head, blocked, &cfg)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Metadata maintenance required"),
        "{err}"
    );
    let sb = reader.load_superblock(&head).await?;
    let before = sb.superblock.frag_root.as_ref().unwrap();
    let plan = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg)
        .await?
        .unwrap();
    let after = plan.new_frag_root.as_ref().unwrap();
    assert_eq!(after.l1_runs.len(), 7);
    assert_eq!(after.l1_runs[1..], before.l1_runs[2..]);
    assert_eq!(after.l1_runs[0].min_seq, before.l1_runs[0].min_seq);
    assert_eq!(after.l1_runs[0].max_seq, before.l1_runs[1].max_seq);
    assert_eq!(after.l2_packs, before.l2_packs);
    let head = build_compacted_manifest(&store, &base, &head, &sb, &plan, "prefix".into(), 11)
        .await?
        .unwrap();
    cfg.max_l1_runs = 1;
    cfg.compaction_policy = CompactionPolicy::FullDrain;
    let sb = reader.load_superblock(&head).await?;
    let plan = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg)
        .await?
        .unwrap();
    assert!(plan.new_frag_root.as_ref().unwrap().l1_runs.is_empty());
    let head = build_compacted_manifest(&store, &base, &head, &sb, &plan, "drain".into(), 12)
        .await?
        .unwrap();
    let mut delta = empty_commit_delta(head.version + 1);
    append_test_fragment(&mut delta, &head, 9);
    let resumed = build_lsm_commit_manifest(&store, &base, &reader, &head, delta, &cfg).await?;
    assert_eq!(
        reader.resolve_all_fragments(&resumed).await?,
        (0..10)
            .map(|id| make_frag(id, 10, None))
            .collect::<Vec<_>>()
    );
    Ok(())
}

/// Matrix #5: Lost-ACK idempotency BEFORE and AFTER compaction (via `_meta/txidx/`),
/// PLUS `GapAmbiguous` when intervening versions were GC'd outside `recent_tx_index`.
#[tokio::test]
async fn test_lost_ack_idempotency_across_compaction_and_gc_gap() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-idempotency")
        .await
        .unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let handler = RenameCommitHandler;
    let cfg = external_lsm_config();

    async fn commit_manifest(
        handler: &RenameCommitHandler,
        store: &ObjectStore,
        base: &object_store::path::Path,
        m: &mut Manifest,
    ) {
        handler
            .commit(
                m,
                None,
                base,
                store,
                write_manifest_file_to_path,
                ManifestNamingScheme::V2,
                None,
            )
            .await
            .unwrap();
    }

    let flat_v1 = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_v1,
        &[],
        "uuid-v2".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    commit_manifest(&handler, &store, &base, &mut v2).await;

    let f1 = make_frag(1, 10, None);
    let mut v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            tx_uuid: "uuid-lost-ack-v3".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f1).unwrap()],
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(1),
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
    commit_manifest(&handler, &store, &base, &mut v3).await;

    // 1. Before compaction: found in L0 tail.
    let status = check_tx_idempotency(&store, &handler, &base, &reader, &v3, 2, "uuid-lost-ack-v3")
        .await
        .unwrap();
    assert_eq!(status, TxIdempotencyCheck::AlreadyCommitted { version: 3 });

    // 2. Run compaction into v4 (flushing v3 out of L0 tail into `_meta/txidx/`!)
    let plan = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .unwrap();
    let sb3 = reader.load_superblock(&v3).await.unwrap();
    let mut v4 = build_compacted_manifest(
        &store,
        &base,
        &v3,
        &sb3,
        &plan,
        "uuid-compact-v4".into(),
        4_000_000_000,
    )
    .await
    .unwrap()
    .unwrap();
    commit_manifest(&handler, &store, &base, &mut v4).await;
    assert!(v4.manifest_lsm.as_ref().unwrap().frag_l0_tail.is_empty());

    // Delete v3's manifest file to simulate GC after compaction — `recent_tx_index` MUST still find it!
    let v3_path = ManifestNamingScheme::V2.manifest_path(&base, 3);
    store.delete(&v3_path).await.unwrap();
    let status_after_compact =
        check_tx_idempotency(&store, &handler, &base, &reader, &v4, 2, "uuid-lost-ack-v3")
            .await
            .unwrap();
    assert_eq!(
        status_after_compact,
        TxIdempotencyCheck::AlreadyCommitted { version: 3 }
    );

    // 3. Delete v2's manifest file (outside recent_tx_index coverage [3..=3]) and query an unknown UUID
    //    starting from initial_read_version = 1 -> MUST return `GapAmbiguous { missing_version: 2 }`!
    let v2_path = ManifestNamingScheme::V2.manifest_path(&base, 2);
    store.delete(&v2_path).await.unwrap();
    let status_gap =
        check_tx_idempotency(&store, &handler, &base, &reader, &v4, 1, "uuid-never-seen")
            .await
            .unwrap();
    assert_eq!(
        status_gap,
        TxIdempotencyCheck::GapAmbiguous { missing_version: 2 }
    );
}

/// Matrix #6: Restore enforcing ALL 6 rejection rules + cross-Cutover Flat->LSM Restore +
/// monotonic high-water mark preservation (`max_fragment_id`, `next_row_id`, `max_allocated_field_id`,
/// `max_clustering_id`, `tail_order_key`, `table_uuid`).
#[tokio::test]
async fn test_restore_all_six_rejection_rules_and_cross_cutover() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-restore").await.unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    let table_uuid = Uuid::new_v4();
    let mut flat_v1 = make_flat_manifest(1, vec![make_frag(0, 100, None)]);
    flat_v1.table_uuid = Some(table_uuid);
    flat_v1.writer_feature_flags |= FLAG_TABLE_UUID;
    flat_v1.max_fragment_id = Some(0);
    flat_v1.next_row_id = 100;
    flat_v1.max_allocated_field_id = Some(5);
    flat_v1.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
    flat_v1.max_clustering_id = 2;

    let mut curr = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_v1,
        &[],
        "tx-v2".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    curr.max_fragment_id = Some(50);
    curr.next_row_id = 5000;
    curr.max_allocated_field_id = Some(20);
    curr.max_clustering_id = 7;

    // Cross-Cutover Restore targeting Flat v1 MUST succeed, stay LSM, and preserve monotonic high-water marks!
    let restored = build_lsm_restore_manifest(
        &store,
        &base,
        &reader,
        &curr,
        &flat_v1,
        &[],
        &ManifestBuildConfig::default(),
        "tx-restore-v3".into(),
        "",
        &cfg,
    )
    .await
    .unwrap();
    assert!(restored.is_lsm(), "Restore MUST NOT downgrade LSM to Flat");
    assert_eq!(restored.max_fragment_id, Some(50));
    assert_eq!(restored.next_row_id, 5000);
    assert_eq!(restored.max_allocated_field_id, Some(20));
    assert_eq!(restored.max_clustering_id, 7);
    assert_eq!(restored.table_uuid, Some(table_uuid));
    assert_eq!(
        reader.resolve_all_fragments(&restored).await.unwrap().len(),
        1
    );

    // Rule 1: reject clustering definitions supplied on build_config.
    let bad_cfg =
        ManifestBuildConfig::default().with_clustering_definitions(vec![ClusteringDefinition {
            id: 1,
            columns: vec![0],
            provider: "zorder".into(),
            version: 1,
        }]);
    let err = build_lsm_restore_manifest(
        &store,
        &base,
        &reader,
        &curr,
        &flat_v1,
        &[],
        &bad_cfg,
        "tx-r1".into(),
        "",
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

    // Rule 3: reject table_uuid mismatch.
    let mut wrong_uuid_target = flat_v1.clone();
    wrong_uuid_target.table_uuid = Some(Uuid::new_v4());
    let err = build_lsm_restore_manifest(
        &store,
        &base,
        &reader,
        &curr,
        &wrong_uuid_target,
        &[],
        &ManifestBuildConfig::default(),
        "tx-r3".into(),
        "",
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

    // Rule 4: reject MemWAL on target version.
    let mem_wal_idx = IndexMetadata {
        uuid: Uuid::new_v4(),
        name: MEM_WAL_INDEX_NAME.to_string(),
        fields: vec![],
        dataset_version: 1,
        fragment_bitmap: None,
        index_details: None,
        index_version: 0,
        created_at: None,
        base_id: None,
        files: None,
        covering_fields: vec![],
        minor_version: 0,
        clustering_id: None,
        metadata: HashMap::new(),
        local_fragment_aliases: std::collections::BTreeMap::new(),
    };
    let err = build_lsm_restore_manifest(
        &store,
        &base,
        &reader,
        &curr,
        &flat_v1,
        &[mem_wal_idx],
        &ManifestBuildConfig::default(),
        "tx-r4".into(),
        "",
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::NotSupported { .. }), "{err:?}");

    // Rule 5: reject Restore to pre-non-reusable-field-ID target.
    let mut pre_nr_target = flat_v1.clone();
    pre_nr_target.max_allocated_field_id = None;
    pre_nr_target.writer_feature_flags &= !FLAG_NON_REUSABLE_FIELD_IDS;
    let err = build_lsm_restore_manifest(
        &store,
        &base,
        &reader,
        &curr,
        &pre_nr_target,
        &[],
        &ManifestBuildConfig::default(),
        "tx-r5".into(),
        "",
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");

    // Rule 6: reject Restore that disables stable_row_ids.
    let mut srid_curr = curr.clone();
    srid_curr.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
    srid_curr.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
    let err = build_lsm_restore_manifest(
        &store,
        &base,
        &reader,
        &srid_curr,
        &flat_v1,
        &[],
        &ManifestBuildConfig::default(),
        "tx-r6".into(),
        "",
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err:?}");
}

/// Matrix #7: Shallow clone nested `base_id` inheritance & GC reachability (`collect_reachable_files`).
#[tokio::test]
async fn test_shallow_clone_nested_base_id_and_gc_reachability() {
    let (store, root) = ObjectStore::from_uri("memory://lsm-clone-gc")
        .await
        .unwrap();
    let store = Arc::new(store);
    let src_base = root.clone().join("src_table");
    let dst_base = root.clone().join("dst_clone");
    let cfg = external_lsm_config();

    let flat_v1 = make_flat_manifest(1, (0..10u64).map(|id| make_frag(id, 50, None)).collect());
    let src_lsm = cutover_flat_to_lsm(
        &store,
        &src_base,
        &flat_v1,
        &[],
        "tx-src".into(),
        2,
        2_000_000_000,
        &cfg,
    )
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
    let dst_reader = LsmManifestReader::new(Arc::clone(&store), dst_base);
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

#[tokio::test]
async fn inherited_superblock_rebinds_safely_and_rejects_missing_base() -> lance_core::Result<()> {
    let (store, root) = ObjectStore::from_uri("memory://").await?;
    let source = root.clone().join("source");
    let target = root.join("target");
    let source_reader = LsmManifestReader::new(store.clone(), source.clone());
    let cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 2,
        compaction_policy: CompactionPolicy::PrefixConsolidation { max_runs: 2 },
        ..external_lsm_config()
    };
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut head =
        cutover_flat_to_lsm(&store, &source, &flat, &[], "cutover".into(), 2, 2, &cfg).await?;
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
    let mut clone_reader = LsmManifestReader::new(store.clone(), target.clone());
    clone_reader.register_base_store(0, store.clone(), source.clone());
    let loaded = clone_reader.load_superblock(&cloned).await?;
    assert_eq!(loaded.effective_base_id, Some(0));
    let saved = clone_reader.resolve_all_fragments(&cloned).await?;
    assert_eq!(saved.len(), 4);

    // 1. A plan prepared against the source root must NOT apply to the shallow clone.
    let _ = store.io_stats_incremental();
    let applied_wrong_origin = build_compacted_manifest(
        &store,
        &target,
        &cloned,
        &loaded,
        &source_plan,
        "merge".into(),
        6,
    )
    .await?;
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
        "clone-prefix".into(),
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
    let after_drain = build_compacted_manifest(
        &store,
        &target,
        &after_prefix,
        &sb_prefix,
        &drain_plan,
        "clone-drain".into(),
        8,
    )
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
    let mut cold_clone = LsmManifestReader::new(store.clone(), target.clone());
    cold_clone.register_base_store(0, store.clone(), source.clone());
    let mut expected_clone = saved;
    expected_clone.push(make_frag(4, 10, None));
    assert_eq!(
        cold_clone.resolve_all_fragments(&after_drain).await?,
        expected_clone
    );
    Ok(())
}

/// Matrix #8: Corrupt input rejection suite (format_version, half-set flags, non-empty fragments,
/// bad hash, deleted > physical, round-trip wire persistence).
#[tokio::test]
async fn test_corrupt_input_rejection_and_wire_roundtrip() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-corrupt").await.unwrap();
    let store = Arc::new(store);
    let cfg = LsmConfig::default();

    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut lsm = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-wire".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();

    // Full wire round-trip through real Lance manifest framing.
    let mpath = base.clone().join("_versions").join("2.manifest");
    write_manifest_file_to_path(&store, &mut lsm, None, &mpath, None)
        .await
        .unwrap();
    let read_back = read_manifest(&store, &mpath, None).await.unwrap();
    ensure_can_read_manifest(&read_back).unwrap();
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
        content_hash: vec![0u8; 32],
        file_size_bytes: 10,
    };
    let err = resolve_nested_ref(None, &bad_ref, &HashMap::<u32, BasePath>::new()).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");
}

/// Matrix #9: Symmetric long-window CDC (skipping unchanged SSTs in 0 GETs, diffing added &
/// removed SSTs symmetrically, plus `is_data_unchanged_operation`).
#[tokio::test]
async fn test_symmetric_long_window_cdc_and_data_unchanged() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-cdc").await.unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    // 48 fragments -> 3 L2 SSTs (16 + 16 + 16).
    let frags: Vec<Fragment> = (0..48u64).map(|id| make_frag(id, 100, None)).collect();
    let flat_v1 = make_flat_manifest(1, frags.clone());
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_v1,
        &[],
        "tx-v2".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();

    // Mutate only 1 fragment in SST #2 (frag 40) + append frag 48 (tail), leaving SST #0 and SST #1 untouched!
    let del40 = DeletionFile {
        read_version: 2,
        id: 777,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(12),
        base_id: None,
        path: None,
        inline: None,
    };
    let a40 = make_replace_deletion_action(&frags[40], Some(&del40)).unwrap();
    let f48 = make_frag(48, 25, None);
    let a48 = make_upsert_frag_action(None, &f48).unwrap();

    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            tx_uuid: "tx-v3".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![a40, a48],
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(48),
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

    let diff = diff_lsm_snapshots(&reader, &v2, &v3).await.unwrap();
    assert_eq!(
        diff.skipped_unchanged_ssts, 2,
        "SST #0 and SST #1 must be skipped in 0 GETs"
    );
    assert_eq!(diff.added_fragments.len(), 1);
    assert_eq!(diff.added_fragments[0].id, 48);
    assert_eq!(diff.modified_fragments.len(), 1);
    assert_eq!(diff.modified_fragments[0].1.id, 40);
    assert!(diff.removed_fragment_ids.is_empty());

    // Symmetric reverse diff (v3 -> v2): frag 48 must appear in `removed_fragment_ids`!
    let rev_diff = diff_lsm_snapshots(&reader, &v3, &v2).await.unwrap();
    assert_eq!(rev_diff.skipped_unchanged_ssts, 2);
    assert_eq!(rev_diff.removed_fragment_ids, vec![48]);
    assert_eq!(rev_diff.modified_fragments.len(), 1);
    assert!(rev_diff.added_fragments.is_empty());

    // Verify `data_unchanged` classification for CompactMetadata.
    assert!(is_data_unchanged_operation(&Operation::CompactMetadata {
        domain: LsmDomain::Frag,
        from_seq: 1,
        to_seq: 2,
        expected_domain_root_hash: [0u8; 32],
        expected_materialized_seq: 1,
        expected_l0_digest: [0u8; 32],
    }));
    assert!(!is_data_unchanged_operation(&Operation::Append {
        fragments: vec![]
    }));
}

#[tokio::test]
async fn test_cached_superblock_and_gb1_pruned_take() {
    let (store, base) = ObjectStore::from_uri("memory://cached_pruned_take")
        .await
        .unwrap();
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0, // force spilled L0 delta SSTs
        leaf_entries: 8,
        sst_leaves: 2,
        ..LsmConfig::default()
    };

    let frags: Vec<Fragment> = (0..32).map(|id| make_frag(id, 100, None)).collect();
    let flat = make_flat_manifest(1, frags.clone());
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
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
        tx_uuid: "tx-v3".into(),
        version: 3,
        timestamp_nanos: 3_000_000_000,
        frag_actions: vec![
            make_replace_deletion_action(&frags[5], Some(&del5)).unwrap(),
            make_replace_deletion_action(&frags[20], Some(&del20)).unwrap(),
            make_upsert_frag_action(None, &f32).unwrap(),
        ],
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

    // Verify Superblock caching + GB1-pruned take(offset) across the entire table (3,225 visible rows).
    let expected_all = reader.resolve_all_fragments(&v3).await.unwrap();
    assert_eq!(expected_all.len(), 33);
    assert_eq!(v3.manifest_lsm.as_ref().unwrap().visible_rows, Some(3225));

    for probe in [0u64, 500, 589, 590, 2000, 2084, 2085, 3174, 3175, 3224] {
        let got = reader
            .lookup_fragment_by_row_offset(&v3, probe)
            .await
            .unwrap()
            .expect("offset in range");
        let mut cur = 0u64;
        let mut exp = None;
        for f in &expected_all {
            let vis = fragment_visible_rows(f).unwrap().unwrap();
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
    let (store, base) = ObjectStore::from_uri("memory://lsm-flat-leaf-dir")
        .await
        .unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    // Cutover must preserve the existing canonical fragment order.
    let frags: Vec<Fragment> = (0..24u64).map(|id| make_frag(id, 10, None)).collect();
    let flat = make_flat_manifest(1, frags);
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let sb2 = reader.load_superblock(&v2).await.unwrap();
    let frag_root2 = sb2.superblock.frag_root.as_ref().unwrap();
    assert_eq!(frag_root2.l2_packs.len(), 2);
    assert_eq!(frag_root2.l2_leaves.len(), 3);
    assert_eq!(frag_root2.l2_leaves[0].visible_rows_prefix_sum, 0);
    assert_eq!(frag_root2.l2_leaves[1].visible_rows_prefix_sum, 80);
    assert_eq!(frag_root2.l2_leaves[2].visible_rows_prefix_sum, 160);

    // Every fragment resolves via Superblock flat leaf directory + 1 parallel RTT.
    for id in 0..24u64 {
        let found = reader.lookup_fragment(&v2, id).await.unwrap();
        assert_eq!(found.as_ref().map(|f| f.id), Some(id));
        let (by_off, local) = reader
            .lookup_fragment_by_row_offset(&v2, id * 10 + 3)
            .await
            .unwrap()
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
    let (store, base) = ObjectStore::from_uri("memory://lsm-fg-l0-only")
        .await
        .unwrap();
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let mut cfg = external_lsm_config();
    cfg.max_l0_entries = 2;
    cfg.max_l1_runs = 2;
    cfg.l2_rewrite_ratio = 0.0; // Would rewrite L2 immediately if L2 compaction ran on foreground!

    let frags: Vec<Fragment> = (0..16u64).map(|id| make_frag(id, 10, None)).collect();
    let flat = make_flat_manifest(1, frags);
    let mut cur = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let initial_l2_paths: Vec<String> = reader
        .load_superblock(&cur)
        .await
        .unwrap()
        .superblock
        .frag_root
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
                tx_uuid: format!("tx-append-{i}"),
                version: cur.version + 1,
                timestamp_nanos: 3_000_000_000 + i as u128 * 1_000_000,
                frag_actions: vec![make_upsert_frag_action(None, &f).unwrap()],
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
    let frag_root = sb_after.superblock.frag_root.as_ref().unwrap();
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

/// Regression: `Idx` domain compaction uses incremental L1 runs until `max_l1_runs`,
/// avoiding full L2 rewrite on every small index delta.
#[tokio::test]
async fn test_idx_domain_incremental_l1_runs() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-idx-l1").await.unwrap();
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
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let sb2 = reader.load_superblock(&v2).await.unwrap();
    let initial_idx_l2 = sb2.superblock.idx_root.as_ref().unwrap().l2_base.clone();
    assert_eq!(initial_idx_l2.len(), 1);

    // Commit idx_1 and compact Idx -> should create 1 L1 run while leaving L2 untouched!
    let idx1 = mk_idx("idx_1", 2);
    let act1 = pb::LsmIdxDeltaAction {
        index_key: index_sort_key(&idx1.name, &idx1.uuid),
        index_uuid: idx1.uuid.as_bytes().to_vec(),
        index_name: idx1.name.clone(),
        action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(
            encode_index_metadata(
                &idx1,
                crate::feature_flags::CoveringContract::of(&v2),
                false,
            )
            .unwrap(),
        )),
    };
    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            tx_uuid: "tx-idx-1".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![],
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
    let v4 = build_compacted_manifest(
        &store,
        &base,
        &v3,
        &sb3,
        &plan,
        "tx-idx-compact".into(),
        4_000_000_000,
    )
    .await
    .unwrap()
    .expect("compacted idx manifest");

    let sb4 = reader.load_superblock(&v4).await.unwrap();
    let idx_root4 = sb4.superblock.idx_root.as_ref().unwrap();
    assert_eq!(
        idx_root4.l1_runs.len(),
        1,
        "expected 1 incremental idx L1 run"
    );
    assert_eq!(
        idx_root4.l2_base[0].object.as_ref().unwrap().relative_path,
        initial_idx_l2[0].object.as_ref().unwrap().relative_path,
        "idx L2 base SST should not be rewritten on incremental L1 flush"
    );
    let resolved = reader.resolve_all_indices(&v4).await.unwrap();
    assert_eq!(resolved.len(), 2);
}

/// Regression: `check_tx_idempotency` MUST NOT skip an intervening version (e.g. schema/config
/// commit with no L0 actions) simply because its version falls inside `[min_covered, max_covered]`.
#[tokio::test]
async fn test_tx_idempotency_checks_no_l0_intervening_commit() {
    let (store, base) = ObjectStore::from_uri("memory://lsm-txidx-gap")
        .await
        .unwrap();
    let store = Arc::new(store);
    let commit_handler = RenameCommitHandler;
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = external_lsm_config();

    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-v2".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    commit_handler
        .commit(
            &mut v2,
            None,
            &base,
            &store,
            write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        )
        .await
        .unwrap();

    // v3: frag append ("tx-v3")
    let f1 = make_frag(1, 10, None);
    let mut v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            tx_uuid: "tx-v3".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f1).unwrap()],
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(1),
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
    commit_handler
        .commit(
            &mut v3,
            None,
            &base,
            &store,
            write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        )
        .await
        .unwrap();

    // v4: metadata/config-only commit with NO frag or idx L0 entry ("tx-v4-meta-only")
    let mut v4 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v3,
        LsmCommitDelta {
            tx_uuid: "tx-v4-meta-only".into(),
            version: 4,
            timestamp_nanos: 4_000_000_000,
            frag_actions: vec![],
            idx_actions: vec![],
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
    commit_handler
        .commit(
            &mut v4,
            None,
            &base,
            &store,
            write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        )
        .await
        .unwrap();

    // v5: frag append ("tx-v5")
    let f2 = make_frag(2, 10, None);
    let mut v5 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v4,
        LsmCommitDelta {
            tx_uuid: "tx-v5".into(),
            version: 5,
            timestamp_nanos: 5_000_000_000,
            frag_actions: vec![make_upsert_frag_action(None, &f2).unwrap()],
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(2),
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
    commit_handler
        .commit(
            &mut v5,
            None,
            &base,
            &store,
            write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        )
        .await
        .unwrap();

    // v6: Frag compaction archives v3 and v5 into `recent_tx_index` ([min=3, max=5], missing v4!).
    let plan = plan_domain_compaction(&store, &base, &reader, &v5, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .expect("compaction plan");
    let sb5 = reader.load_superblock(&v5).await.unwrap();
    let mut v6 = build_compacted_manifest(
        &store,
        &base,
        &v5,
        &sb5,
        &plan,
        "tx-v6-compact".into(),
        6_000_000_000,
    )
    .await
    .unwrap()
    .expect("compacted v6");
    commit_handler
        .commit(
            &mut v6,
            None,
            &base,
            &store,
            write_manifest_file_to_path,
            ManifestNamingScheme::V2,
            None,
        )
        .await
        .unwrap();

    // Idempotency check for v4 ("tx-v4-meta-only") MUST still find version 4!
    let res = check_tx_idempotency(
        &store,
        &commit_handler,
        &base,
        &reader,
        &v6,
        2,
        "tx-v4-meta-only",
    )
    .await
    .unwrap();
    assert_eq!(res, TxIdempotencyCheck::AlreadyCommitted { version: 4 });
}

/// Regression: `SstCache` MUST enforce bounded LRU eviction across its metadata caches.
#[test]
fn test_sst_cache_bounded_lru_eviction() {
    let cache = SstCache::with_limits(2, 2, 2, 2);
    let sb_a = Arc::new(pb::LsmSuperblock::default());
    cache.insert_superblock("sb1".into(), [1u8; 32], Arc::clone(&sb_a));
    cache.insert_superblock("sb2".into(), [2u8; 32], Arc::clone(&sb_a));
    // Touch sb1 so sb2 becomes LRU.
    assert!(cache.get_superblock("sb1", [1u8; 32]).is_some());
    cache.insert_superblock("sb3".into(), [3u8; 32], Arc::clone(&sb_a));
    assert_eq!(cache.superblock_len(), 2);
    assert!(cache.get_superblock("sb1", [1u8; 32]).is_some());
    assert!(cache.get_superblock("sb3", [3u8; 32]).is_some());
    assert!(cache.get_superblock("sb2", [2u8; 32]).is_none());
}

fn empty_commit_delta(version: u64) -> LsmCommitDelta {
    LsmCommitDelta {
        tx_uuid: format!("tx-{version}"),
        version,
        timestamp_nanos: u128::from(version) * 1_000_000_000,
        frag_actions: vec![],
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
    delta
        .frag_actions
        .push(make_upsert_frag_action(None, &make_frag(id, 10, None)).unwrap());
}

fn add_test_index(name: &str) -> pb::LsmIdxDeltaAction {
    let idx = sample_index_metadata(name);
    let bytes =
        encode_index_metadata(&idx, crate::feature_flags::CoveringContract::Suffix, false).unwrap();
    pb::LsmIdxDeltaAction {
        index_key: index_sort_key(&idx.name, &idx.uuid),
        index_uuid: idx.uuid.as_bytes().to_vec(),
        index_name: idx.name,
        action: Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(bytes)),
    }
}

#[rstest]
#[case::fragment_flush(LsmDomain::Frag)]
#[case::index_flush(LsmDomain::Idx)]
#[tokio::test]
async fn foreground_flush_preserves_both_domains(#[case] domain: LsmDomain) {
    let (store, base) = ObjectStore::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig::default();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let idx = sample_index_metadata("initial");
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        std::slice::from_ref(&idx),
        "cutover".into(),
        2,
        2,
        &cfg,
    )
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
    ensure_can_read_manifest(&curr).unwrap();
    let cold = LsmManifestReader::new(store, base);
    let root = curr.manifest_lsm.as_ref().unwrap();
    assert!(root.frag_l0_tail.is_empty() && root.idx_l0_tail.is_empty());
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
    let (store, base) = ObjectStore::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig::default();
    let mut flat = make_flat_manifest(1, vec![make_frag(5, 10, None)]);
    flat.max_fragment_id = None;
    let parent = cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg)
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
    assert_eq!(root.visible_rows, Some(7));
    assert!(root.total_rows.is_none_or(|n| n == 10));
    assert_eq!(
        reader.lookup_fragment(&snapshot, 5).await.unwrap(),
        Some(changed)
    );
}

#[rstest]
#[case::fragment_first(LsmDomain::Frag, LsmDomain::Idx)]
#[case::index_first(LsmDomain::Idx, LsmDomain::Frag)]
#[tokio::test]
async fn independent_compactors_do_not_forget_receipts(
    #[case] first: LsmDomain,
    #[case] second: LsmDomain,
) {
    let (store, base) = ObjectStore::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = external_lsm_config();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg)
        .await
        .unwrap();
    let mut both = empty_commit_delta(3);
    append_test_fragment(&mut both, &v2, 1);
    both.idx_actions.push(add_test_index("both"));
    let v3 = build_lsm_commit_manifest(&store, &base, &reader, &v2, both, &cfg)
        .await
        .unwrap();
    let stale = plan_domain_compaction(&store, &base, &reader, &v3, second, &cfg)
        .await
        .unwrap()
        .unwrap();
    let mut delta = empty_commit_delta(4);
    match first {
        LsmDomain::Frag => append_test_fragment(&mut delta, &v3, 2),
        LsmDomain::Idx => delta.idx_actions.push(add_test_index("index-only")),
    }
    let v4 = build_lsm_commit_manifest(&store, &base, &reader, &v3, delta, &cfg)
        .await
        .unwrap();
    let fresh = plan_domain_compaction(&store, &base, &reader, &v4, first, &cfg)
        .await
        .unwrap()
        .unwrap();
    let sb4 = reader.load_superblock(&v4).await.unwrap();
    let v5 = build_compacted_manifest(&store, &base, &v4, &sb4, &fresh, "first".into(), 5)
        .await
        .unwrap()
        .unwrap();
    let sb5 = reader.load_superblock(&v5).await.unwrap();
    let before = reader
        .load_recent_tx_index(&v5, &sb5)
        .await
        .unwrap()
        .unwrap();
    assert!(
        before
            .entries
            .iter()
            .any(|e| e.tx_uuid == "tx-4" && e.version == 4)
    );
    let v6 = build_compacted_manifest(&store, &base, &v5, &sb5, &stale, "second".into(), 6)
        .await
        .unwrap();
    assert!(v6.is_none(), "a stale receipt index must force replanning");
    let retry = plan_domain_compaction(&store, &base, &reader, &v5, second, &cfg)
        .await
        .unwrap()
        .unwrap();
    let v6 = build_compacted_manifest(&store, &base, &v5, &sb5, &retry, "second".into(), 6)
        .await
        .unwrap()
        .unwrap();
    let cold = LsmManifestReader::new(store.clone(), base.clone());
    // No intervening commit objects in this store. This exercises the same lookup as after GC.
    let status = check_tx_idempotency(&store, &RenameCommitHandler, &base, &cold, &v6, 3, "tx-4")
        .await
        .unwrap();
    assert_eq!(status, TxIdempotencyCheck::AlreadyCommitted { version: 4 });
    let sb6 = cold.load_superblock(&v6).await.unwrap();
    let after = cold.load_recent_tx_index(&v6, &sb6).await.unwrap().unwrap();
    assert_eq!(after.entries, before.entries);
}

// L1-only maintenance inherits the existing receipt object. Failed plans may
// discard only objects they created, even if publication definitely failed.
#[tokio::test]
async fn receipt_staging_excludes_parent_objects() {
    let (store, base) = ObjectStore::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 2,
        ..external_lsm_config()
    };
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let mut curr = cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg)
        .await
        .unwrap();
    for id in 1..=2 {
        let mut delta = empty_commit_delta(curr.version + 1);
        append_test_fragment(&mut delta, &curr, id);
        curr = build_lsm_commit_manifest(&store, &base, &reader, &curr, delta, &cfg)
            .await
            .unwrap();
    }
    assert!(curr.manifest_lsm.as_ref().unwrap().frag_l0_tail.is_empty());
    let sb = reader.load_superblock(&curr).await.unwrap();
    let inherited = sb.superblock.recent_tx_index_ref.as_ref().unwrap();
    let live = reader.collect_reachable_files(&curr).await.unwrap();
    assert!(
        live.meta_objects
            .contains(&(None, inherited.relative_path.clone()))
    );
    let plan = plan_domain_compaction(&store, &base, &reader, &curr, LsmDomain::Frag, &cfg)
        .await
        .unwrap()
        .unwrap();
    assert!(!plan.staged_paths.is_empty());
    for path in &plan.staged_paths {
        assert!(
            !live.meta_objects.contains(&(None, path.clone())),
            "staged path already live in v4: {path}"
        );
    }
    let next = build_compacted_manifest(&store, &base, &curr, &sb, &plan, "compact".into(), 5)
        .await
        .unwrap()
        .unwrap();
    let fresh = LsmManifestReader::new(store, base);
    let sb5 = fresh.load_superblock(&next).await.unwrap();
    assert_eq!(sb5.superblock.recent_tx_index_ref.as_ref(), Some(inherited));
    assert_eq!(
        fresh
            .load_recent_tx_index(&next, &sb5)
            .await
            .unwrap()
            .unwrap()
            .entries
            .len(),
        2
    );
}

#[tokio::test]
async fn receipt_overwrite_preserves_pending_versions() {
    let (store, base) = ObjectStore::from_uri("memory://").await.unwrap();
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = external_lsm_config();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let v2 = cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg)
        .await
        .unwrap();
    let mut data = empty_commit_delta(3);
    append_test_fragment(&mut data, &v2, 1);
    let v3 = build_lsm_commit_manifest(&store, &base, &reader, &v2, data, &cfg)
        .await
        .unwrap();
    let mut index = empty_commit_delta(4);
    index.idx_actions.push(add_test_index("before_overwrite"));
    let v4 = build_lsm_commit_manifest(&store, &base, &reader, &v3, index, &cfg)
        .await
        .unwrap();
    let v5 = build_lsm_overwrite_manifest(
        &store,
        &base,
        &reader,
        Some(&v4),
        test_schema(),
        &[make_frag(2, 10, None)],
        "overwrite".into(),
        5,
        &cfg,
    )
    .await
    .unwrap();
    for version in [3, 4] {
        let uuid = format!("tx-{version}");
        let before =
            check_tx_idempotency(&store, &RenameCommitHandler, &base, &reader, &v4, 2, &uuid)
                .await
                .unwrap();
        assert_eq!(before, TxIdempotencyCheck::AlreadyCommitted { version });
        let after =
            check_tx_idempotency(&store, &RenameCommitHandler, &base, &reader, &v5, 2, &uuid)
                .await
                .unwrap();
        assert_eq!(after, before);
    }
}

#[rstest]
#[case::fragment(LsmDomain::Frag)]
#[case::index(LsmDomain::Idx)]
#[tokio::test]
async fn compaction_rejects_missing_delta_payload(
    #[case] domain: LsmDomain,
) -> lance_core::Result<()> {
    let (store, base) = ObjectStore::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let cfg = external_lsm_config();
    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let parent =
        cutover_flat_to_lsm(&store, &base, &flat, &[], "cutover".into(), 2, 2, &cfg).await?;
    let mut delta = empty_commit_delta(3);
    match domain {
        LsmDomain::Frag => append_test_fragment(&mut delta, &parent, 1),
        LsmDomain::Idx => delta.idx_actions.push(add_test_index("new")),
    }
    let mut current =
        build_lsm_commit_manifest(&store, &base, &reader, &parent, delta, &cfg).await?;
    let lsm = current.manifest_lsm.as_mut().unwrap();
    let tail = match domain {
        LsmDomain::Frag => &mut lsm.frag_l0_tail,
        LsmDomain::Idx => &mut lsm.idx_l0_tail,
    };
    tail[0].payload = None;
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
async fn prefix_decode_budget_spans_parallel_leaves_and_successive_ssts() -> lance_core::Result<()>
{
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (store, base) = ObjectStore::from_uri("memory://").await?;
    let reader = LsmManifestReader::new(store.clone(), base.clone());
    let manifest = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let actions = [
        make_remove_frag_action(&make_frag(1, 10, None))?,
        make_remove_frag_action(&make_frag(2, 10, None))?,
    ];
    let first = sst::write_frag_delta_sst(&store, &base, 2, 2, &actions, 1).await?;
    let second = sst::write_frag_delta_sst(&store, &base, 3, 3, &actions, 1).await?;
    let measure = AtomicUsize::new(usize::MAX);
    reader
        .read_all_frag_delta_sst_with_budget(&manifest, None, &first, Some(&measure))
        .await?;
    let bytes = usize::MAX - measure.load(Ordering::Relaxed);
    let retained = actions
        .iter()
        .map(|action| std::mem::size_of_val(action) + prost::Message::encoded_len(action))
        .sum::<usize>();
    assert!(bytes > retained, "must also charge decoded Arrow buffers");
    // Each object fits, but their four leaves together exceed the balance by one byte.
    let balance = AtomicUsize::new(2 * bytes - 1);
    reader
        .read_all_frag_delta_sst_with_budget(&manifest, None, &first, Some(&balance))
        .await?;
    assert_eq!(balance.load(Ordering::Relaxed), bytes - 1);
    let err = reader
        .read_all_frag_delta_sst_with_budget(&manifest, None, &second, Some(&balance))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("decoded prefix"), "{err}");
    assert_eq!(
        reader
            .read_all_frag_delta_sst(&manifest, None, &second)
            .await?,
        actions
    );
    Ok(())
}

#[tokio::test]
async fn test_recent_tx_index_cache_hit_and_store_isolation() -> lance_core::Result<()> {
    use prost::Message;

    let (store_a, base) = ObjectStore::from_uri("memory://txidx-store-a").await?;
    let (store_b, _) = ObjectStore::from_uri("memory://txidx-store-b").await?;
    let shared_cache = Arc::new(SstCache::default());

    let idx_a = pb::LsmRecentTxIndex {
        min_covered_version: 1,
        max_covered_version: 2,
        entries: vec![pb::LsmRecentTxEntry {
            tx_uuid: "tx-store-a".to_string(),
            version: 2,
        }],
    };
    let ref_a = super::store::write_recent_tx_index(&store_a, &base, &idx_a).await?;
    let mut ref_b = ref_a.clone();
    let idx_b = pb::LsmRecentTxIndex {
        min_covered_version: 1,
        max_covered_version: 2,
        entries: vec![pb::LsmRecentTxEntry {
            tx_uuid: "tx-store-b".to_string(),
            version: 2,
        }],
    };
    let raw_b = idx_b.encode_to_vec();
    ref_b.content_hash = blake3::hash(&raw_b).as_bytes().to_vec();
    ref_b.file_size_bytes = raw_b.len() as u64;
    let path_b = super::store::join_relative_path(&base, &ref_b.relative_path)?;
    store_b.put(&path_b, &raw_b).await?;

    let flat = make_flat_manifest(1, vec![make_frag(0, 10, None)]);
    let base_lsm = cutover_flat_to_lsm(
        &store_a,
        &base,
        &flat,
        &[],
        "u1".into(),
        2,
        0,
        &LsmConfig::default(),
    )
    .await?;
    let mk_manifest = |tx_ref: pb::RelativeObjectRef| -> Manifest {
        let mut m = base_lsm.clone();
        if let Some(lsm) = m.manifest_lsm.as_mut() {
            lsm.superblock = LsmSuperblockLocation::Inline(Box::new(pb::InlineLsmSuperblock {
                superblock: Some(pb::LsmSuperblock {
                    frag_root: None,
                    idx_root: None,
                    recent_tx_index_ref: Some(tx_ref),
                }),
                inline_fragments: vec![],
                inline_indices_pb: vec![],
            }));
        }
        m
    };

    let reader_a =
        LsmManifestReader::with_cache(store_a.clone(), base.clone(), shared_cache.clone());
    let reader_b =
        LsmManifestReader::with_cache(store_b.clone(), base.clone(), shared_cache.clone());
    let expected_a_bytes = ref_a.file_size_bytes;
    let expected_b_bytes = ref_b.file_size_bytes;
    assert!(expected_a_bytes > 0 && expected_b_bytes > 0);
    let manifest_a = mk_manifest(ref_a);
    let manifest_b = mk_manifest(ref_b);

    let sb_a = reader_a.load_superblock(&manifest_a).await?;
    let _ = store_a.io_stats_incremental();
    let first_a = reader_a
        .load_recent_tx_index(&manifest_a, &sb_a)
        .await?
        .unwrap();
    let cold_a = store_a.io_stats_incremental();
    assert_eq!(first_a.entries[0].tx_uuid, "tx-store-a");
    assert_eq!(cold_a.read_iops, 1, "cold txidx load must issue 1 GET");
    assert_eq!(
        cold_a.read_bytes, expected_a_bytes,
        "cold txidx load must read exact object bytes"
    );
    let second_a = reader_a
        .load_recent_tx_index(&manifest_a, &sb_a)
        .await?
        .unwrap();
    let warm_a = store_a.io_stats_incremental();
    assert_eq!(second_a.entries[0].tx_uuid, "tx-store-a");
    assert_eq!(warm_a.read_iops, 0, "cached txidx must issue 0 GETs");
    assert_eq!(warm_a.read_bytes, 0, "cached txidx must transfer 0 bytes");

    let sb_b = reader_b.load_superblock(&manifest_b).await?;
    let _ = store_b.io_stats_incremental();
    let got_b = reader_b
        .load_recent_tx_index(&manifest_b, &sb_b)
        .await?
        .unwrap();
    let cold_b = store_b.io_stats_incremental();
    assert_eq!(got_b.entries[0].tx_uuid, "tx-store-b");
    assert_eq!(
        cold_b.read_iops, 1,
        "store_b cold txidx load must miss store_a cache and issue 1 GET"
    );
    assert_eq!(
        cold_b.read_bytes, expected_b_bytes,
        "store_b cold txidx load must miss store_a cache and read exact bytes"
    );
    Ok(())
}

#[tokio::test]
async fn test_delta_sst_write_through_and_large_open_sst_prewarm() -> lance_core::Result<()> {
    let (store, base) = ObjectStore::from_uri("memory://delta-sst-prewarm").await?;
    let cache = Arc::new(SstCache::default());

    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    let mut actions = Vec::new();
    for id in 0u64..16 {
        let mut frag = make_frag(id, 100, None);
        // Use incompressible metadata so the Zstd delta SST exceeds SMALL_SST_WHOLE_FETCH_BYTES (64 KiB).
        for k in 0..80 {
            let mut s = String::with_capacity(140);
            for _ in 0..10 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                s.push_str(&format!("{state:016x}"));
            }
            frag.metadata.insert(format!("k{k:03}_{id}"), s);
        }
        actions.push(make_upsert_frag_action(None, &frag)?);
    }
    let sst_ref =
        super::sst::write_frag_delta_sst_cached(&store, &base, 2, 2, &actions, 16, Some(&cache))
            .await?;
    let obj = sst_ref.object.as_ref().unwrap();
    assert!(
        obj.file_size_bytes > 64 * 1024,
        "fixture must exceed 64 KiB, got {} bytes",
        obj.file_size_bytes
    );
    let full_path = super::store::join_relative_path(&base, &obj.relative_path)?;

    // Write-through: warm open + leaf fetch must take 0 GETs and 0 bytes.
    let _ = store.io_stats_incremental();
    let meta = super::sst::open_sst_meta(
        &store,
        &full_path,
        &sst_ref,
        &obj.content_hash,
        obj.file_size_bytes,
        Some(&cache),
    )
    .await?;
    let _batch = super::sst::fetch_leaf_batch_cached(
        &store,
        &full_path,
        meta.leaf_dir[0].offset,
        meta.leaf_dir[0].length,
        &meta.leaf_dir[0].content_hash,
        Some(&cache),
    )
    .await?;
    let warm = store.io_stats_incremental();
    assert_eq!(
        warm.read_iops, 0,
        "write-through delta SST must issue 0 GETs"
    );
    assert_eq!(
        warm.read_bytes, 0,
        "write-through delta SST must transfer 0 bytes"
    );

    // Cold cache open_sst_meta on > 64 KiB single-leaf SST must pre-warm the leaf (1× bytes, not 2×).
    let cold_cache = Arc::new(SstCache::default());
    let _ = store.io_stats_incremental();
    let cold_meta = super::sst::open_sst_meta(
        &store,
        &full_path,
        &sst_ref,
        &obj.content_hash,
        obj.file_size_bytes,
        Some(&cold_cache),
    )
    .await?;
    let _cold_batch = super::sst::fetch_leaf_batch_cached(
        &store,
        &full_path,
        cold_meta.leaf_dir[0].offset,
        cold_meta.leaf_dir[0].length,
        &cold_meta.leaf_dir[0].content_hash,
        Some(&cold_cache),
    )
    .await?;
    let cold = store.io_stats_incremental();
    assert_eq!(
        cold.read_iops, 1,
        "cold open_sst_meta must pre-warm decoded leaf in 1 GET"
    );
    assert_eq!(
        cold.read_bytes, obj.file_size_bytes,
        "cold open_sst_meta must pre-warm decoded leaf within budget (1× bytes, not 2×)"
    );
    Ok(())
}

#[tokio::test]
async fn test_grouped_dirty_lookup_fragments_parity_and_single_sst_open() -> lance_core::Result<()>
{
    let (store, base) = ObjectStore::from_uri("memory://grouped-dirty-lookup").await?;
    let cfg = LsmConfig {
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
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await?;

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
            tx_uuid: "tx-v3".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![
                make_replace_deletion_action(&frags[5], Some(&mk_del(1, 10)))?,
                make_remove_frag_action(&frags[12])?,
                make_upsert_frag_action(None, &make_frag(32, 50, None))?,
            ],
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
    let v4 = build_compacted_manifest(
        &store,
        &base,
        &v3,
        &sb3,
        &l1_plan,
        "tx-v4-flush".into(),
        4_000_000_000,
    )
    .await?
    .expect("v4 compacted manifest");

    // Spilled L0 #2 touching multiple fragments across packs.
    let v5 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v4,
        LsmCommitDelta {
            tx_uuid: "tx-v5".into(),
            version: 5,
            timestamp_nanos: 5_000_000_000,
            frag_actions: vec![
                make_replace_deletion_action(&frags[2], Some(&mk_del(2, 5)))?,
                make_replace_deletion_action(&frags[19], Some(&mk_del(3, 12)))?,
                make_replace_deletion_action(&frags[29], Some(&mk_del(4, 20)))?,
            ],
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
            tx_uuid: "tx-v6".into(),
            version: 6,
            timestamp_nanos: 6_000_000_000,
            frag_actions: vec![make_replace_deletion_action(
                &frags5_updated,
                Some(&mk_del(5, 25)),
            )?],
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
async fn test_stream_fragment_batches_dirty_gaps_and_count_mismatch() -> lance_core::Result<()> {
    use futures::TryStreamExt;
    let (store, base) = ObjectStore::from_uri("memory://stream-frag-batches").await?;
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 16,
        leaf_entries: 4,
        sst_leaves: 2,
        ..LsmConfig::default()
    };

    // Leave a gap between ids 0..8 and 16..24, plus a trailing gap above 23.
    let mut frags: Vec<Fragment> = (0..8u64).map(|id| make_frag(id, 10, None)).collect();
    frags.extend((16..24u64).map(|id| make_frag(id, 10, None)));
    let flat = make_flat_manifest(1, frags.clone());
    let v2 = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "tx-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await?;

    let reader = LsmManifestReader::new(store.clone(), base.clone());
    // Clean stream parity.
    let clean_batches: Vec<Vec<Fragment>> = reader
        .stream_fragment_batches(Arc::new(v2.clone()))
        .await?
        .try_collect()
        .await?;
    assert!(clean_batches.len() >= 2, "expected multiple L2 packs");
    let clean_flat: Vec<Fragment> = clean_batches.into_iter().flatten().collect();
    assert_eq!(clean_flat, reader.resolve_all_fragments(&v2).await?);

    // Dirty snapshot: insert into middle gap (id 10), trailing gap (id 30), delete in pack 0,
    // and remove from pack 1.
    let del = DeletionFile {
        read_version: 3,
        id: 1,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(3),
        base_id: None,
        path: None,
        inline: None,
    };
    let v3 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v2,
        LsmCommitDelta {
            tx_uuid: "tx-v3".into(),
            version: 3,
            timestamp_nanos: 3_000_000_000,
            frag_actions: vec![
                make_replace_deletion_action(&frags[2], Some(&del))?,
                make_upsert_frag_action(None, &make_frag(10, 20, None))?,
                make_remove_frag_action(&frags[12])?,
                make_upsert_frag_action(None, &make_frag(30, 15, None))?,
            ],
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(30),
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

    // Flush to L1 and add an inline L0 update on frag 10.
    let flush_cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 16,
        ..cfg.clone()
    };
    let l1_plan = plan_domain_compaction(&store, &base, &reader, &v3, LsmDomain::Frag, &flush_cfg)
        .await?
        .expect("L0 flush plan");
    let sb3 = reader.load_superblock(&v3).await?;
    let v4 = build_compacted_manifest(
        &store,
        &base,
        &v3,
        &sb3,
        &l1_plan,
        "tx-v4".into(),
        4_000_000_000,
    )
    .await?
    .expect("v4 manifest");
    let v5 = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &v4,
        LsmCommitDelta {
            tx_uuid: "tx-v5".into(),
            version: 5,
            timestamp_nanos: 5_000_000_000,
            frag_actions: vec![make_replace_deletion_action(
                &make_frag(10, 20, None),
                Some(&del),
            )?],
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(30),
            next_row_id: 0,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        },
        &LsmConfig {
            inline_l0_bytes: 64 * 1024,
            ..cfg.clone()
        },
    )
    .await?;

    let dirty_batches: Vec<Vec<Fragment>> = reader
        .stream_fragment_batches(Arc::new(v5.clone()))
        .await?
        .try_collect()
        .await?;
    let dirty_flat: Vec<Fragment> = dirty_batches.into_iter().flatten().collect();
    assert_eq!(dirty_flat, reader.resolve_all_fragments(&v5).await?);
    assert!(
        dirty_flat.windows(2).all(|w| w[0].id < w[1].id),
        "streamed fragments must be strictly sorted by frag_id"
    );

    // Corrupt total_fragments must fail loudly.
    let mut bad = v5.clone();
    bad.manifest_lsm.as_mut().unwrap().total_fragments += 1;
    let err = reader
        .stream_fragment_batches(Arc::new(bad))
        .await?
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("Fragment count mismatch"),
        "unexpected error: {err}"
    );
    Ok(())
}
