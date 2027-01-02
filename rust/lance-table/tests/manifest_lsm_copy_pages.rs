// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Correctness parity, safety invariants, and A/B I/O + CPU measurements for
//! raw compressed page copying during Manifest LSM L2 compaction.

use std::collections::HashMap;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::time::Instant;

use lance_core::datatypes::Schema;
use lance_io::storage::Storage;
use lance_table::feature_flags::{FLAG_MANIFEST_LSM, FLAG_STABLE_ROW_IDS};
use lance_table::format::manifest_lsm::{LsmDomain, LsmSuperblockLocation};
use lance_table::format::{
    BasePath, DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest,
    RowIdMeta, pb,
};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmCommitDelta, LsmConfig, LsmManifestReader, build_compacted_manifest,
    build_lsm_commit_manifest, cutover_flat_to_lsm, l2_copy_page_stats_snapshot,
    make_remove_frag_action, make_replace_deletion_action, make_upsert_frag_action,
    plan_domain_compaction,
};
use lance_table::rowids::RowIdSequence;

fn test_schema() -> Schema {
    Schema::try_from(&arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("v", arrow_schema::DataType::Utf8, true),
    ]))
    .unwrap()
}

fn make_frag(id: u64, rows: usize, fields: Vec<i32>, deleted: Option<usize>) -> Fragment {
    let mut f = Fragment::new(id);
    f.physical_rows = Some(rows);
    let mut df = DataFile::new_legacy_from_fields(format!("data/f-{id:06}.lance"), fields, None);
    df.file_size_bytes = NonZeroU64::new(4096 + (id % 512)).into();
    f.files.push(df);
    if let Some(d) = deleted {
        f.deletion_file = Some(DeletionFile {
            read_version: id + 1,
            id: 1000 + id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(d),
            base_id: None,
            path: None,
            inline: None,
        });
    }
    f
}

fn make_frag_with_srid(id: u64, rows: usize, row_id_start: u64) -> Fragment {
    let mut f = make_frag(id, rows, vec![0, 1], None);
    let seq = RowIdSequence::from(row_id_start..row_id_start + rows as u64);
    let buf = lance_table::rowids::write_row_ids(&seq);
    f.row_id_meta = Some(RowIdMeta::Inline(buf.into()));
    f
}

fn make_flat_manifest(fragments: Vec<Fragment>, stable_row_ids: bool) -> Manifest {
    let mut m = Manifest::new(
        test_schema(),
        Arc::new(fragments),
        DataStorageFormat::new(lance_file::version::ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    m.version = 1;
    m.timestamp_nanos = 1;
    m.max_fragment_id = m.fragments.iter().map(|f| f.id as u32).max();
    if stable_row_ids {
        m.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        m.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        m.next_row_id = m
            .fragments
            .iter()
            .map(|f| f.physical_rows.unwrap_or(0) as u64)
            .sum();
    }
    m
}

fn make_frag_delta(
    parent: &Manifest,
    actions: Vec<pb::FragmentDeltaAction>,
    frag_count_delta: i64,
    total_rows_delta: i64,
    next_max_fragment_id: Option<u32>,
    next_row_id: u64,
) -> LsmCommitDelta {
    let version = parent.version + 1;
    LsmCommitDelta {
        version,
        timestamp_nanos: version as u128,
        frag_actions: actions,
        frag_count_delta,
        total_rows_delta,
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id,
        next_row_id,
        next_max_allocated_field_id: None,
        next_max_clustering_id: 0,
        transaction_file: None,
        extra_reader_flags: parent.reader_feature_flags | FLAG_MANIFEST_LSM,
        extra_writer_flags: parent.writer_feature_flags | FLAG_MANIFEST_LSM,
    }
}

async fn commit_and_drain(
    store: &Storage,
    base: &lance_io::storage::Path,
    reader: &LsmManifestReader,
    parent: &Manifest,
    delta: LsmCommitDelta,
    config: &LsmConfig,
) -> Manifest {
    let committed = build_lsm_commit_manifest(store, base, reader, parent, delta, config)
        .await
        .unwrap();
    let drain_cfg = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        l2_rewrite_ratio: 0.0,
        ..config.clone()
    };
    let plan = plan_domain_compaction(store, base, reader, &committed, LsmDomain::Frag, &drain_cfg)
        .await
        .unwrap()
        .expect("compaction plan should be produced");
    let sb = reader.load_superblock(&committed).await.unwrap();
    build_compacted_manifest(
        store,
        base,
        &committed,
        &sb,
        &plan,
        (committed.version + 1) as u128,
    )
    .await
    .unwrap()
    .expect("single-writer compaction precondition must hold")
}

#[tokio::test]
async fn test_l2_copy_pages_differential_parity_mutations_splits_and_schema_evolution() {
    let run_workload = |disable_copy: bool| async move {
        let uri = format!("memory://lsm-copy-parity-{disable_copy}");
        let (store, base) = Storage::from_uri(&uri).await.unwrap();
        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let cfg = LsmConfig {
            inline_micro_table_bytes: 0,
            leaf_entries: 16,
            sst_leaves: 8,
            disable_copy_unchanged_pages: disable_copy,
            ..Default::default()
        };

        // Leave even IDs so we can exercise gap insertions between existing leaves,
        // deletes, deletion-file replacements, and schema-evolved shapes (new LayoutShape).
        let frags: Vec<Fragment> = (0..128)
            .map(|i| make_frag_with_srid(i * 2, 100, i * 100))
            .collect();
        let flat = make_flat_manifest(frags.clone(), true);
        let m1 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
            .await
            .unwrap();

        // Mutate leaf 0 (replace deletion), leaf 3 (delete + schema-evolved upsert),
        // insert gap fragments before leaf 5, and append trailing fragments.
        let mut actions = Vec::new();
        let f0_del = DeletionFile {
            read_version: 3,
            id: 999,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(15),
            base_id: None,
            path: None,
            inline: None,
        };
        actions.push(make_replace_deletion_action(&frags[0], Some(&f0_del)).unwrap());
        actions.push(make_remove_frag_action(&frags[50]).unwrap());
        let mut f51_evolved = make_frag(102, 100, vec![0, 1, 2], None);
        f51_evolved.row_id_meta = frags[51].row_id_meta.clone();
        actions.push(make_upsert_frag_action(Some(&frags[51]), &f51_evolved).unwrap());
        // Gap insert between leaf 4 and leaf 5.
        let gap_frag = make_frag_with_srid(159, 50, 200_000);
        actions.push(make_upsert_frag_action(None, &gap_frag).unwrap());
        // Trailing appends pushing past `sst_leaves` to force a pack split.
        for k in 0..20u64 {
            let extra = make_frag_with_srid(260 + k, 40, 300_000 + k * 40);
            actions.push(make_upsert_frag_action(None, &extra).unwrap());
        }

        // Net fragment count: -1 (removed f50) + 1 (gap) + 20 (trailing) = +20.
        // Net physical rows: -100 + 50 + 20*40 = +750.
        let delta = make_frag_delta(&m1, actions, 20, 750, Some(279), 300_800);
        let before = l2_copy_page_stats_snapshot();
        let m_final = commit_and_drain(&store, &base, &reader, &m1, delta, &cfg).await;
        let stats = l2_copy_page_stats_snapshot().saturating_sub(before);

        // Fresh reader (cold cache) to verify wire-level validity of all emitted SSTs.
        let cold_reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let all_frags = cold_reader.resolve_all_fragments(&m_final).await.unwrap();
        let live_ids = cold_reader
            .resolve_live_fragment_ids(&m_final)
            .await
            .unwrap();
        let sb = cold_reader.load_superblock(&m_final).await.unwrap();
        let offset_hit = cold_reader
            .lookup_fragment_by_row_offset(&m_final, 5000)
            .await
            .unwrap();
        let point_hit = cold_reader
            .lookup_fragments(&m_final, &[0, 100, 102, 159, 270])
            .await
            .unwrap();
        (
            m_final, all_frags, live_ids, sb, offset_hit, point_hit, stats,
        )
    };

    let (m_copy, frags_copy, live_copy, sb_copy, off_copy, pts_copy, stats_copy) =
        Box::pin(run_workload(false)).await;
    let (m_full, frags_full, live_full, _sb_full, off_full, pts_full, stats_full) =
        Box::pin(run_workload(true)).await;

    assert_eq!(frags_copy, frags_full);
    assert_eq!(live_copy, live_full);
    assert_eq!(off_copy, off_full);
    assert_eq!(pts_copy, pts_full);
    assert_eq!(
        m_copy.manifest_lsm.as_ref().unwrap().visible_rows,
        m_full.manifest_lsm.as_ref().unwrap().visible_rows
    );
    assert!(
        stats_copy.copied_leaves >= 4,
        "expected untouched leaves to be copied raw, got {stats_copy:?}"
    );
    assert_eq!(stats_full.copied_leaves, 0);
    assert!(stats_full.decoded_leaves > stats_copy.decoded_leaves);
    assert!(
        !sb_copy
            .superblock
            .fragment_root
            .as_ref()
            .unwrap()
            .l2_packs
            .is_empty()
    );
}

#[tokio::test]
async fn test_l2_copy_pages_shallow_clone_materializes_inherited_base_id() {
    let (parent_store, parent_base) = Storage::from_uri("memory://lsm-clone-parent")
        .await
        .unwrap();
    let (child_store, child_base) = Storage::from_uri("memory://lsm-clone-child").await.unwrap();
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: 8,
        sst_leaves: 8,
        disable_copy_unchanged_pages: false,
        ..Default::default()
    };

    let parent_frags: Vec<Fragment> = (0..32)
        .map(|i| make_frag(i, 10, vec![0, 1], None))
        .collect();
    let flat = make_flat_manifest(parent_frags.clone(), false);
    let parent_m = cutover_flat_to_lsm(&parent_store, &parent_base, &flat, &[], 2, 2, &cfg)
        .await
        .unwrap();

    // Build a shallow-cloned child manifest whose superblock lives in parent's base_id = 7.
    let mut child_m = parent_m.clone();
    child_m.base_paths.insert(
        7,
        BasePath {
            id: 7,
            path: "memory://lsm-clone-parent".to_string(),
            name: Some("parent".to_string()),
            is_dataset_root: true,
        },
    );
    if let LsmSuperblockLocation::External(ref mut obj) =
        child_m.manifest_lsm.as_mut().unwrap().superblock
    {
        obj.base_id = Some(7);
    }

    let mut child_reader = LsmManifestReader::new(Arc::clone(&child_store), child_base.clone());
    child_reader.register_base_store(7, Arc::clone(&parent_store), parent_base.clone());

    // Mutate only fragment 0 so leaves 1..3 would be untouched candidates if not for base_id=7.
    let f0_del = DeletionFile {
        read_version: 3,
        id: 77,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(2),
        base_id: None,
        path: None,
        inline: None,
    };
    let actions = vec![make_replace_deletion_action(&parent_frags[0], Some(&f0_del)).unwrap()];
    let delta = make_frag_delta(&child_m, actions, 0, 0, child_m.max_fragment_id, 0);

    let before = l2_copy_page_stats_snapshot();
    let compacted = commit_and_drain(
        &child_store,
        &child_base,
        &child_reader,
        &child_m,
        delta,
        &cfg,
    )
    .await;
    let stats = l2_copy_page_stats_snapshot().saturating_sub(before);

    // Must never raw-copy from an inherited external base_id.
    assert_eq!(
        stats.copied_leaves, 0,
        "shallow-cloned pack with effective_base_id=Some(7) must decode, not raw-copy"
    );

    // Cold read from child_store alone (new pack belongs to child, files carry explicit base_id=7).
    let cold_child = LsmManifestReader::new(Arc::clone(&child_store), child_base.clone());
    let resolved = cold_child.resolve_all_fragments(&compacted).await.unwrap();
    assert_eq!(resolved.len(), 32);
    for frag in &resolved {
        assert_eq!(
            frag.files[0].base_id,
            Some(7),
            "fragment {} must carry materialized parent base_id=7",
            frag.id
        );
    }
}

#[tokio::test]
async fn test_l2_copy_pages_prevents_degenerate_leaf_fragmentation() {
    let (store, base) = Storage::from_uri("memory://lsm-copy-fill-factor")
        .await
        .unwrap();
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: 16,
        sst_leaves: 16,
        disable_copy_unchanged_pages: false,
        ..Default::default()
    };

    // Start with 128 even-ID fragments = 8 full leaves of 16.
    let frags: Vec<Fragment> = (0..128)
        .map(|i| make_frag(i * 2, 10, vec![0, 1], None))
        .collect();
    let flat = make_flat_manifest(frags, false);
    let mut cur = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
        .await
        .unwrap();

    // Perform 8 separate compaction rounds inserting 1 gap fragment before different leaves.
    // Without the 50% fill-factor coalesce rule, each round would emit a 1-fragment leaf
    // (growing from 8 leaves to 16 leaves). With it, leaf count stays <= 10.
    for round in 0..8u64 {
        let gap_id = round * 32 + 1;
        let act = make_upsert_frag_action(None, &make_frag(gap_id, 10, vec![0, 1], None)).unwrap();
        let next_max = Some(cur.max_fragment_id.unwrap_or(0).max(gap_id as u32));
        let delta = make_frag_delta(&cur, vec![act], 1, 10, next_max, 0);
        cur = commit_and_drain(&store, &base, &reader, &cur, delta, &cfg).await;
    }

    let sb = reader.load_superblock(&cur).await.unwrap();
    let leaves = &sb.superblock.fragment_root.as_ref().unwrap().l2_leaves;
    // Every emitted leaf must maintain >= 50% fill (8 of 16 entries) rather than
    // accumulating 1-fragment degenerate leaves across repeated compaction rounds.
    assert!(
        leaves.len() <= 16,
        "fill-factor guard must keep leaf count bounded for 136 frags @ 16/leaf, got {}",
        leaves.len()
    );
    for (idx, leaf) in leaves.iter().enumerate() {
        let leaf_rows = leaf.leaf_visible_rows / 10;
        assert!(
            leaf_rows >= 8,
            "leaf {idx} has only {leaf_rows} fragments (< 50% fill)"
        );
    }
    let live = reader.resolve_live_fragment_ids(&cur).await.unwrap();
    assert_eq!(live.len(), 136);
}

#[tokio::test]
async fn test_l2_copy_pages_ab_benchmark_and_io_accounting() {
    // Realistic 1-pack L2 rewrite: 16,384 fragments (64 leaves x 256 frags/leaf)
    // across 1 dirty leaf (1.6%), 4 dirty leaves (6.25%), and 16 dirty leaves (25%).
    let leaf_entries = 256usize;
    let sst_leaves = 64usize;
    let total_frags = (leaf_entries * sst_leaves) as u64;
    let base_frags: Vec<Fragment> = (0..total_frags)
        .map(|i| make_frag(i, 1024, vec![0, 1], None))
        .collect();
    let flat = make_flat_manifest(base_frags.clone(), false);

    for dirty_leaves in [1usize, 4, 16] {
        let mut actions = Vec::with_capacity(dirty_leaves);
        for d in 0..dirty_leaves {
            let fid = (d * (sst_leaves / dirty_leaves) * leaf_entries + 7) as u64;
            let orig = &base_frags[fid as usize];
            let new_del = DeletionFile {
                read_version: 3,
                id: 50_000 + fid,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(11),
                base_id: None,
                path: None,
                inline: None,
            };
            actions.push(make_replace_deletion_action(orig, Some(&new_del)).unwrap());
        }

        let mut results = Vec::new();
        for disable_copy in [true, false] {
            let uri = format!("memory://lsm-bench-{dirty_leaves}-{disable_copy}");
            let (store, base) = Storage::from_uri(&uri).await.unwrap();

            let cfg = LsmConfig {
                inline_micro_table_bytes: 0,
                leaf_entries,
                sst_leaves,
                disable_copy_unchanged_pages: disable_copy,
                ..Default::default()
            };
            let m1 = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg)
                .await
                .unwrap();

            // Commit the L0 delta outside the timed compaction window.
            let setup_reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
            let delta = make_frag_delta(&m1, actions.clone(), 0, 0, m1.max_fragment_id, 0);
            let m2 = build_lsm_commit_manifest(&store, &base, &setup_reader, &m1, delta, &cfg)
                .await
                .unwrap();

            // Cold reader for compaction so I/O numbers reflect real object-store traffic.
            let cold_reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
            let drain_cfg = LsmConfig {
                compaction_policy: CompactionPolicy::FullDrain,
                l2_rewrite_ratio: 0.0,
                ..cfg.clone()
            };
            let _ = store.io_stats_incremental();
            let stats_before = l2_copy_page_stats_snapshot();
            let t0 = Instant::now();
            let plan = plan_domain_compaction(
                &store,
                &base,
                &cold_reader,
                &m2,
                LsmDomain::Frag,
                &drain_cfg,
            )
            .await
            .unwrap()
            .expect("compaction plan");
            let sb = cold_reader.load_superblock(&m2).await.unwrap();
            let m3 = build_compacted_manifest(&store, &base, &m2, &sb, &plan, 4)
                .await
                .unwrap()
                .expect("compaction applied");
            let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let page_stats = l2_copy_page_stats_snapshot().saturating_sub(stats_before);
            let io = store.io_stats_incremental();

            assert_eq!(
                m3.manifest_lsm.as_ref().unwrap().total_fragments,
                total_frags
            );
            results.push((disable_copy, elapsed_ms, page_stats, io));
        }

        let (_, full_ms, full_pg, full_io) = &results[0];
        let (_, copy_ms, copy_pg, copy_io) = &results[1];
        assert_eq!(full_pg.copied_leaves, 0);
        assert_eq!(full_pg.decoded_leaves, sst_leaves as u64);
        assert_eq!(copy_pg.decoded_leaves, dirty_leaves as u64);
        assert_eq!(copy_pg.copied_leaves, (sst_leaves - dirty_leaves) as u64);
        assert!(
            copy_io.read_iops < full_io.read_iops / 2,
            "coalesced raw page copy must cut read IOPS sharply: copy={} vs full={}",
            copy_io.read_iops,
            full_io.read_iops
        );
        // Byte write amplification is structurally unchanged for immutable packs
        // (same number of output leaves written to a new SST object).
        assert_eq!(copy_io.write_iops, full_io.write_iops);
        assert!(
            *copy_ms < *full_ms,
            "copy_pages ({copy_ms:.2}ms) should beat full decode ({full_ms:.2}ms) at dirty_leaves={dirty_leaves}"
        );
    }
}
