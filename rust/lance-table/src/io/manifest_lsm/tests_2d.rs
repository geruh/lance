// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Unit tests for Two-Dimensional Metadata Projection (Candidates A–E),
//! column-scoped deltas, incremental field-group consolidation, IO attribution,
//! and fail-closed verification.

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;

use crate::format::{
    DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, LsmDomain, Manifest, pb,
};
use super::sst_2d::read_frag_base_pack_projected;

use super::*;

async fn commit_frag_actions(
    store: &ObjectStore,
    base: &object_store::path::Path,
    reader: &LsmManifestReader,
    parent: &Manifest,
    tx_uuid: String,
    actions: Vec<pb::LsmFragDeltaAction>,
    cfg: &LsmConfig,
) -> Manifest {
    let next_ver = parent.version + 1;
    let delta = LsmCommitDelta {
        tx_uuid,
        version: next_ver,
        timestamp_nanos: next_ver as u128 * 1_000_000_000,
        frag_actions: actions,
        idx_actions: Vec::new(),
        updated_schema: None,
        next_max_fragment_id: parent.max_fragment_id,
        next_row_id: parent.next_row_id,
        next_max_allocated_field_id: parent.max_allocated_field_id,
        next_max_clustering_id: parent.max_clustering_id,
        transaction_file: None,
        extra_reader_flags: 0,
        extra_writer_flags: 0,
    };
    build_lsm_commit_manifest(store, base, reader, parent, delta, cfg)
        .await
        .unwrap()
}

fn wide_schema(num_extra_fields: usize) -> Schema {
    let mut fields = vec![
        ArrowField::new("image", DataType::Binary, false),
        ArrowField::new("label", DataType::Int64, false),
    ];
    for i in 0..num_extra_fields {
        fields.push(ArrowField::new(format!("emb_{i}"), DataType::Float32, true));
    }
    Schema::try_from(&ArrowSchema::new(fields)).unwrap()
}

fn make_wide_fragment(
    id: u64,
    rows: usize,
    deleted: Option<usize>,
    num_extra_fields: usize,
    include_sparse: bool,
) -> Fragment {
    // Group 0: multi-field file containing BOTH field 0 (`image`) and field 1 (`label`).
    let mut files = vec![DataFile::new(
        format!("{id:08x}-g0.lance"),
        vec![0, 1],
        vec![0, 1],
        ConcreteFileVersion::V2_2,
        NonZero::new(16_384),
        None,
    )];
    // Extra embedding columns: one DataFile per column, with ragged sparsity on every 7th field.
    for i in 0..num_extra_fields {
        let fid = (i + 2) as i32;
        if include_sparse && i % 7 == 6 && id % 3 == 0 {
            // Sparse/missing DataFile in this fragment -> must resolve as null column with exact row count!
            continue;
        }
        files.push(DataFile::new(
            format!("{id:08x}-f{fid}.lance"),
            vec![fid],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(4096),
            None,
        ));
    }
    let deletion_file = deleted.map(|d| DeletionFile {
        read_version: 1,
        id: id + 10_000,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(d),
        base_id: None,
        path: None,
        inline: None,
    });
    Fragment {
        id,
        files,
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

fn expected_projected(frags: &[Fragment], proj: Option<&[i32]>) -> Vec<Fragment> {
    frags
        .iter()
        .map(|f| {
            let mut c = f.clone();
            if let Some(p) = proj {
                c.files
                    .retain(|df| df.fields.iter().any(|fid| p.contains(fid)));
            }
            c
        })
        .collect()
}

fn base_2d_config(mode: FieldProjectionMode) -> LsmConfig {
    let mut cfg = LsmConfig::with_projection_mode(mode);
    cfg.inline_micro_table_bytes = 0; // Force external L2 packs
    cfg.leaf_entries = 8;
    cfg.sst_leaves = 2; // 16 frags per pack -> multiple packs & tiles
    cfg
}

/// Verify roundtrip and exact projection parity across ALL 5 Candidates (A, B, C, D, E):
/// - Full resolution (`None`)
/// - Multi-field Group 0 (`Some(&[0, 1])`) and single-field hit inside multi-field file (`Some(&[1])`)
/// - Sparse/ragged field (`Some(&[8])`)
/// - All-null missing field (`Some(&[999])`)
/// - RowSpine-only (`Some(&[])`)
/// - Streaming (`stream_fragment_batches_projected`)
/// - Point lookup (`lookup_fragment_projected` & `lookup_fragments_projected`)
/// - Row-offset `O(log N)` lookup (`lookup_fragment_by_row_offset_projected`)
#[tokio::test]
async fn test_all_five_candidates_roundtrip_and_projection_parity() {
    let modes = [
        FieldProjectionMode::Monolithic,
        FieldProjectionMode::ArrowColumnarProjection,
        FieldProjectionMode::PackWideFieldGroups,
        FieldProjectionMode::Tiled2D,
        FieldProjectionMode::Adaptive2D,
    ];

    let num_extra = 24;
    let schema = wide_schema(num_extra);
    let frags: Vec<Fragment> = (0..36u64)
        .map(|id| make_wide_fragment(id, 100 + (id as usize % 5) * 10, (id % 4 == 0).then_some(5), num_extra, true))
        .collect();

    for mode in modes {
        let (store, base) = ObjectStore::from_uri(&format!("memory://2d-cand-{mode:?}"))
            .await
            .unwrap();
        let store = Arc::new(store);
        let cfg = base_2d_config(mode);

        let mut flat = Manifest::new(
            schema.clone(),
            Arc::new(frags.clone()),
            DataStorageFormat::new(ConcreteFileVersion::V2_2),
            HashMap::new(),
        );
        flat.version = 1;
        flat.max_fragment_id = Some(35);

        let lsm = cutover_flat_to_lsm(
            &store,
            &base,
            &flat,
            &[],
            format!("cutover-{mode:?}"),
            2,
            2_000_000_000,
            &cfg,
        )
        .await
        .unwrap();

        // Config persistence roundtrip check.
        let reloaded_cfg = LsmConfig::from_manifest_config(&lsm.config);
        assert_eq!(reloaded_cfg.two_dim.mode, mode);

        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());

        let projections: &[Option<&[i32]>] = &[
            None,
            Some(&[]),
            Some(&[0, 1]),
            Some(&[1]), // Multi-field file [0, 1] MUST be returned when only field 1 is requested!
            Some(&[8]), // Sparse ragged field (missing on id % 3 == 0)
            Some(&[0, 1, 15]),
            Some(&[999]), // All-null nonexistent field -> exact RowSpine with empty files
        ];

        for &proj in projections {
            let expected = expected_projected(&frags, proj);

            // Cold & warm resolve_all_fragments_projected
            let actual_cold = reader
                .resolve_all_fragments_projected(&lsm, proj)
                .await
                .unwrap();
            assert_eq!(actual_cold, expected, "mode={mode:?} proj={proj:?} cold");

            let actual_warm = reader
                .resolve_all_fragments_projected(&lsm, proj)
                .await
                .unwrap();
            assert_eq!(actual_warm, expected, "mode={mode:?} proj={proj:?} warm");

            // Streaming batches projected
            let stream_batches: Vec<Vec<Fragment>> = reader
                .stream_fragment_batches_projected(
                    Arc::new(lsm.clone()),
                    proj.map(Arc::<[i32]>::from),
                )
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let streamed: Vec<Fragment> = stream_batches.into_iter().flatten().collect();
            assert_eq!(streamed, expected, "mode={mode:?} proj={proj:?} stream");

            // Grouped point lookup projected
            let sample_ids = [0u64, 7, 15, 16, 35, 999];
            let looked = reader
                .lookup_fragments_projected(&lsm, &sample_ids, proj)
                .await
                .unwrap();
            assert_eq!(looked.len(), sample_ids.len());
            for (idx, &fid) in sample_ids.iter().enumerate() {
                assert_eq!(looked[idx].0, fid);
                let exp_opt = expected.iter().find(|f| f.id == fid).cloned();
                assert_eq!(
                    looked[idx].1, exp_opt,
                    "mode={mode:?} proj={proj:?} lookup fid={fid}"
                );
            }

            // Row-offset lookup projected (first, middle, last visible rows)
            let total_vis = lsm.manifest_lsm.as_ref().unwrap().visible_rows.unwrap();
            for off in [0u64, 50, total_vis / 2, total_vis - 1] {
                let (got_frag, got_local) = reader
                    .lookup_fragment_by_row_offset_projected(&lsm, off, proj)
                    .await
                    .unwrap()
                    .unwrap();
                // Verify against ground truth prefix sums
                let mut cur = 0u64;
                let mut exp_pair = None;
                for ef in &expected {
                    let vis = fragment_visible_rows(ef).unwrap().unwrap();
                    if off < cur + vis {
                        exp_pair = Some((ef.clone(), off - cur));
                        break;
                    }
                    cur += vis;
                }
                assert_eq!(
                    (got_frag, got_local),
                    exp_pair.unwrap(),
                    "mode={mode:?} proj={proj:?} offset={off}"
                );
            }
        }
    }
}

/// Verify Candidate E (`Adaptive2D`) collapses narrow tables (`D <= 4` canonical groups)
/// into a single field group (zero overhead) while isolating Group 0 on wide tables.
#[tokio::test]
async fn test_adaptive_narrow_table_collapse_and_wide_group_isolation() {
    let (store, base) = ObjectStore::from_uri("memory://2d-adaptive-collapse")
        .await
        .unwrap();
    let store = Arc::new(store);
    let cfg = base_2d_config(FieldProjectionMode::Adaptive2D);

    // Narrow table: 3 distinct groups (<= adaptive_inline_file_threshold = 4)
    let narrow_frags: Vec<Fragment> = (0..16u64)
        .map(|id| make_wide_fragment(id, 100, None, 2, false))
        .collect();
    let mut flat_narrow = Manifest::new(
        wide_schema(2),
        Arc::new(narrow_frags.clone()),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat_narrow.version = 1;
    let lsm_narrow = cutover_flat_to_lsm(
        &store,
        &base,
        &flat_narrow,
        &[],
        "narrow-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let sb_narrow = reader.load_superblock(&lsm_narrow).await.unwrap();
    let root_narrow = sb_narrow.superblock.frag_root.as_ref().unwrap();
    assert!(!root_narrow.l2_packs.is_empty());
    // Collapsed narrow table writes monolithic v2 pack (sst_format_version == 2, field_groups empty)
    // OR single group -> zero narrow-table blowup!
    for pack in &root_narrow.l2_packs {
        assert!(
            pack.sst_format_version == SST_FORMAT_VERSION || pack.field_groups.len() <= 1,
            "narrow table should collapse, got ver={} groups={}",
            pack.sst_format_version,
            pack.field_groups.len()
        );
    }

    // Wide table: 30 extra fields (> 4) -> v3 2D pack with Group 0 isolated as `[0, 1]`!
    let (store_w, base_w) = ObjectStore::from_uri("memory://2d-adaptive-wide")
        .await
        .unwrap();
    let store_w = Arc::new(store_w);
    let wide_frags: Vec<Fragment> = (0..16u64)
        .map(|id| make_wide_fragment(id, 100, None, 30, false))
        .collect();
    let mut flat_wide = Manifest::new(
        wide_schema(30),
        Arc::new(wide_frags),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat_wide.version = 1;
    let lsm_wide = cutover_flat_to_lsm(
        &store_w,
        &base_w,
        &flat_wide,
        &[],
        "wide-cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let reader_w = LsmManifestReader::new(Arc::clone(&store_w), base_w.clone());
    let sb_wide = reader_w.load_superblock(&lsm_wide).await.unwrap();
    let root_wide = sb_wide.superblock.frag_root.as_ref().unwrap();
    for pack in &root_wide.l2_packs {
        assert_eq!(pack.sst_format_version, SST_FORMAT_VERSION_2D);
        assert!(pack.field_groups.len() >= 2);
        assert_eq!(pack.field_groups[0].covered_field_ids, vec![0, 1]);
        assert_eq!(pack.dict_hash.len(), 32);
    }
}

/// Verify the core 2D LSM mutation & consolidation invariants:
/// 1. Adding +1 and +12 unrelated embedding columns emits column-scoped `PatchDataFiles` deltas
///    with `touches_row_spine == false` and exact `touched_field_ids`.
/// 2. Warm `SELECT [0, 1]` skips ALL disjoint L0/L1 deltas (0 delta GETs, 0 cache invalidation!).
/// 3. `CompactionPolicy::PartialFieldGroup` consolidates into `_meta/sst/fg-*.sst` WITHOUT
///    rewriting `l2_packs` (RowSpine + earlier field-group packs stay 100% untouched & cached!).
/// 4. Adding +1 MORE column after consolidation still leaves warm `SELECT [0, 1]` at 0 GETs!
/// 5. `CompactionPolicy::FullRewrite` folds supplemental packs cleanly into unified `l2_packs`.
#[tokio::test]
async fn test_column_scoped_deltas_skip_and_incremental_consolidation() {
    let (store, base) = ObjectStore::from_uri("memory://2d-col-deltas")
        .await
        .unwrap();
    let store = Arc::new(store);
    let mut cfg = base_2d_config(FieldProjectionMode::Adaptive2D);
    cfg.max_l0_entries = 2; // Trigger L0 -> L1 flushes rapidly!
    cfg.max_l1_runs = 3;

    let mut truth_frags: Vec<Fragment> = (0..24u64)
        .map(|id| make_wide_fragment(id, 100, (id % 5 == 0).then_some(4), 12, false))
        .collect();
    let mut flat = Manifest::new(
        wide_schema(12),
        Arc::new(truth_frags.clone()),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat.version = 1;
    flat.max_fragment_id = Some(23);

    let mut manifest = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let initial_sb = reader.load_superblock(&manifest).await.unwrap();
    let initial_l2_pack_paths: Vec<String> = initial_sb
        .superblock
        .frag_root
        .as_ref()
        .unwrap()
        .l2_packs
        .iter()
        .map(|p| p.object.as_ref().unwrap().relative_path.clone())
        .collect();

    // Pre-warm cache for `SELECT [0, 1]`.
    let got0 = reader
        .resolve_all_fragments_projected(&manifest, Some(&[0, 1]))
        .await
        .unwrap();
    assert_eq!(got0, expected_projected(&truth_frags, Some(&[0, 1])));

    // Commit +12 unrelated column-scoped embedding additions (fields 100..112), exceeding MAX_PENDING_RUNS!
    for step in 0..12usize {
        let new_fid = (100 + step) as i32;
        let mut actions = Vec::with_capacity(truth_frags.len());
        for f in &mut truth_frags {
            let df = DataFile::new(
                format!("{:08x}-emb{new_fid}.lance", f.id),
                vec![new_fid],
                vec![0],
                ConcreteFileVersion::V2_2,
                NonZero::new(8192),
                None,
            );
            let act = make_patch_data_files_action(f, &[df.clone()], &[], &[]).unwrap();
            f.files.push(df);
            actions.push(act);
        }
        manifest = commit_frag_actions(
            &store,
            &base,
            &reader,
            &manifest,
            format!("add-col-{new_fid}"),
            actions,
            &cfg,
        )
        .await;
    }

    // Verify Superblock is loaded once, then check warm `SELECT [0, 1]` does 0 GETs!
    let _ = reader.load_superblock(&manifest).await.unwrap();
    let _ = store.io_stats_incremental(); // reset
    let got_after_12 = reader
        .resolve_all_fragments_projected(&manifest, Some(&[0, 1]))
        .await
        .unwrap();
    let stats_warm = store.io_stats_incremental();
    assert_eq!(got_after_12, expected_projected(&truth_frags, Some(&[0, 1])));
    assert_eq!(
        stats_warm.read_iops, 0,
        "warm SELECT [0, 1] must do 0 GETs after +12 unrelated column adds!"
    );

    // Row-offset lookup for `[0, 1]` also does 0 GETs (clean RowSpine O(log N) path!).
    let (off_frag, off_local) = reader
        .lookup_fragment_by_row_offset_projected(&manifest, 500, Some(&[0, 1]))
        .await
        .unwrap()
        .unwrap();
    let stats_off = store.io_stats_incremental();
    assert_eq!(stats_off.read_iops, 0);
    assert_eq!(
        off_frag.files.len(),
        1,
        "projected offset lookup returns only Group 0 file"
    );
    assert_eq!(off_frag.files[0].fields.as_ref(), &[0, 1]);
    let _ = off_local;

    // Verify new column 105 is readable with exact RowSpine & DataFile!
    let got_105 = reader
        .resolve_all_fragments_projected(&manifest, Some(&[105]))
        .await
        .unwrap();
    assert_eq!(got_105, expected_projected(&truth_frags, Some(&[105])));

    // Run incremental PartialFieldGroup consolidation -> MUST preserve l2_packs untouched!
    let mut compact_cfg = cfg.clone();
    compact_cfg.compaction_policy = CompactionPolicy::PartialFieldGroup;
    let plan = plan_domain_compaction(
        &store,
        &base,
        &reader,
        &manifest,
        LsmDomain::Frag,
        &compact_cfg,
    )
    .await
    .unwrap()
    .expect("should plan incremental consolidation");
    let latest_sb = reader.load_superblock(&manifest).await.unwrap();
    manifest = build_compacted_manifest(
        &store,
        &base,
        &manifest,
        &latest_sb,
        &plan,
        "compact-fg".into(),
        (manifest.version + 1) as u128 * 1_000_000_000,
    )
    .await
    .unwrap()
    .expect("compacted manifest");

    let post_sb = reader.load_superblock(&manifest).await.unwrap();
    let post_root = post_sb.superblock.frag_root.as_ref().unwrap();
    let post_l2_pack_paths: Vec<String> = post_root
        .l2_packs
        .iter()
        .map(|p| p.object.as_ref().unwrap().relative_path.clone())
        .collect();
    assert_eq!(
        post_l2_pack_paths, initial_l2_pack_paths,
        "Incremental field-group consolidation must NOT rewrite untouched l2_packs!"
    );
    assert!(
        !post_root.l2_field_group_packs.is_empty(),
        "Expected supplemental fg-*.sst packs after PartialFieldGroup consolidation"
    );
    assert!(
        post_root
            .l2_field_group_packs
            .iter()
            .all(|p| p.is_supplemental_group_pack
                && p.object
                    .as_ref()
                    .unwrap()
                    .relative_path
                    .starts_with("_meta/sst/fg-")),
        "Supplemental packs must have _meta/sst/fg- prefix"
    );

    // Warm SELECT [0, 1] after consolidation MUST still do 0 GETs!
    let _ = store.io_stats_incremental();
    let got_post_compact = reader
        .resolve_all_fragments_projected(&manifest, Some(&[0, 1]))
        .await
        .unwrap();
    let stats_post = store.io_stats_incremental();
    assert_eq!(
        got_post_compact,
        expected_projected(&truth_frags, Some(&[0, 1]))
    );
    assert_eq!(
        stats_post.read_iops, 0,
        "warm SELECT [0, 1] must stay 100% cached after incremental consolidation!"
    );

    // Verify reading consolidated column 105 & full scan match ground truth!
    let got_105_post = reader
        .resolve_all_fragments_projected(&manifest, Some(&[105]))
        .await
        .unwrap();
    assert_eq!(got_105_post, expected_projected(&truth_frags, Some(&[105])));
    let got_all_post = reader
        .resolve_all_fragments_projected(&manifest, None)
        .await
        .unwrap();
    assert_eq!(got_all_post, truth_frags);

    // Add +1 MORE column (field 200) AFTER consolidation -> warm SELECT [0, 1] still 0 GETs!
    let mut actions_200 = Vec::new();
    for f in &mut truth_frags {
        let df = DataFile::new(
            format!("{:08x}-emb200.lance", f.id),
            vec![200],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(4096),
            None,
        );
        let act = make_patch_data_files_action(f, &[df.clone()], &[], &[]).unwrap();
        f.files.push(df);
        actions_200.push(act);
    }
    manifest = commit_frag_actions(
        &store,
        &base,
        &reader,
        &manifest,
        "add-col-200".into(),
        actions_200,
        &cfg,
    )
    .await;
    let _ = reader.load_superblock(&manifest).await.unwrap();
    let _ = store.io_stats_incremental();
    let got_after_200 = reader
        .resolve_all_fragments_projected(&manifest, Some(&[0, 1]))
        .await
        .unwrap();
    assert_eq!(store.io_stats_incremental().read_iops, 0);
    assert_eq!(
        got_after_200,
        expected_projected(&truth_frags, Some(&[0, 1]))
    );
    assert_eq!(
        reader
            .resolve_all_fragments_projected(&manifest, Some(&[200]))
            .await
            .unwrap(),
        expected_projected(&truth_frags, Some(&[200]))
    );

    // FullRewrite folds all supplemental fg-*.sst packs cleanly back into unified l2_packs!
    let mut rewrite_cfg = cfg.clone();
    rewrite_cfg.compaction_policy = CompactionPolicy::FullRewrite;
    let plan_rw = plan_domain_compaction(
        &store,
        &base,
        &reader,
        &manifest,
        LsmDomain::Frag,
        &rewrite_cfg,
    )
    .await
    .unwrap()
    .expect("should plan FullRewrite");
    let sb_before_rw = reader.load_superblock(&manifest).await.unwrap();
    manifest = build_compacted_manifest(
        &store,
        &base,
        &manifest,
        &sb_before_rw,
        &plan_rw,
        "compact-full-rewrite".into(),
        (manifest.version + 1) as u128 * 1_000_000_000,
    )
    .await
    .unwrap()
    .expect("full rewrite manifest");
    let sb_after_rw = reader.load_superblock(&manifest).await.unwrap();
    assert!(
        sb_after_rw
            .superblock
            .frag_root
            .as_ref()
            .unwrap()
            .l2_field_group_packs
            .is_empty(),
        "FullRewrite must fold supplemental packs into l2_packs"
    );
    assert_eq!(
        reader
            .resolve_all_fragments_projected(&manifest, None)
            .await
            .unwrap(),
        truth_frags
    );
}

/// Verify tricky mutations:
/// - PatchDataFiles + ReplaceDeletionFile coalescing on the same fragment
/// - Partial rewrite (only odd fragments update field 5)
/// - Dropped & recreated field (remove field 4, add new field 500)
#[tokio::test]
async fn test_tricky_mutations_patch_deletion_coalescing_and_partial_rewrite() {
    let (store, base) = ObjectStore::from_uri("memory://2d-tricky-mut")
        .await
        .unwrap();
    let store = Arc::new(store);
    let cfg = base_2d_config(FieldProjectionMode::Tiled2D);

    let mut truth: Vec<Fragment> = (0..16u64)
        .map(|id| make_wide_fragment(id, 100, None, 8, false))
        .collect();
    let mut flat = Manifest::new(
        wide_schema(8),
        Arc::new(truth.clone()),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat.version = 1;
    let mut manifest = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();

    // Commit 1: Partial rewrite of field 5 on odd fragments + drop field 4 & add field 500 on all.
    let mut actions1 = Vec::new();
    for f in &mut truth {
        let mut remove_fids = vec![4i32];
        let mut add_files = vec![DataFile::new(
            format!("{:08x}-recreated-500.lance", f.id),
            vec![500],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(2048),
            None,
        )];
        if f.id % 2 == 1 {
            remove_fids.push(5);
            add_files.push(DataFile::new(
                format!("{:08x}-rewritten-5.lance", f.id),
                vec![5],
                vec![0],
                ConcreteFileVersion::V2_2,
                NonZero::new(6144),
                None,
            ));
        }
        let act = make_patch_data_files_action(f, &add_files, &remove_fids, &[]).unwrap();
        f.files
            .retain(|df| !df.fields.iter().any(|fid| remove_fids.contains(fid)));
        f.files.extend(add_files);
        actions1.push(act);
    }
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    manifest = commit_frag_actions(
        &store,
        &base,
        &reader,
        &manifest,
        "tx-patch".into(),
        actions1,
        &cfg,
    )
    .await;

    // Commit 2: ReplaceDeletionFile on fragment 3 (RowSpine-only mutation!) + PatchDataFiles on fragment 3!
    let del3 = DeletionFile {
        read_version: 4,
        id: 777,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(15),
        base_id: None,
        path: None,
        inline: None,
    };
    let del_act = make_replace_deletion_action(&truth[3], Some(&del3)).unwrap();
    truth[3].deletion_file = Some(del3);
    manifest = commit_frag_actions(
        &store,
        &base,
        &reader,
        &manifest,
        "tx-del3".into(),
        vec![del_act],
        &cfg,
    )
    .await;

    // Commit 3: Another PatchDataFiles on fragment 3 adding field 501 (coalesces after ReplaceDeletionFile!).
    let df501 = DataFile::new(
        "00000003-f501.lance",
        vec![501],
        vec![0],
        ConcreteFileVersion::V2_2,
        NonZero::new(1024),
        None,
    );
    let act3 = make_patch_data_files_action(&truth[3], &[df501.clone()], &[], &[]).unwrap();
    truth[3].files.push(df501);
    manifest = commit_frag_actions(
        &store,
        &base,
        &reader,
        &manifest,
        "tx-patch3".into(),
        vec![act3],
        &cfg,
    )
    .await;
    for proj in [
        None,
        Some(&[0, 1][..]),
        Some(&[4][..]),
        Some(&[5][..]),
        Some(&[500][..]),
        Some(&[501][..]),
    ] {
        let got = reader
            .resolve_all_fragments_projected(&manifest, proj)
            .await
            .unwrap();
        assert_eq!(got, expected_projected(&truth, proj), "proj={proj:?}");
        let got3 = reader
            .lookup_fragment_projected(&manifest, 3, proj)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got3, expected_projected(&[truth[3].clone()], proj)[0]);
    }

    // Offset lookup across deletion boundary in fragment 3 (frag 0..2 = 300 rows, frag 3 = 85 rows).
    let (f_at_300, loc_300) = reader
        .lookup_fragment_by_row_offset_projected(&manifest, 300, Some(&[501]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f_at_300.id, 3);
    assert_eq!(loc_300, 0);
    assert_eq!(f_at_300.files.len(), 1);
    assert_eq!(f_at_300.files[0].fields.as_ref(), &[501]);

    let (f_at_385, loc_385) = reader
        .lookup_fragment_by_row_offset_projected(&manifest, 385, Some(&[5]))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(f_at_385.id, 4);
    assert_eq!(loc_385, 0);
}

/// Verify IO attribution map and fail-closed corruption detection on independent `dict_hash`.
#[tokio::test]
async fn test_io_attribution_and_corrupt_dict_hash_fail_closed() {
    let (store, base) = ObjectStore::from_uri("memory://2d-io-attr-sec")
        .await
        .unwrap();
    let store = Arc::new(store);
    let cfg = base_2d_config(FieldProjectionMode::Adaptive2D);

    let frags: Vec<Fragment> = (0..16u64)
        .map(|id| make_wide_fragment(id, 100, None, 16, false))
        .collect();
    let mut flat = Manifest::new(
        wide_schema(16),
        Arc::new(frags),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat.version = 1;
    let lsm = cutover_flat_to_lsm(
        &store,
        &base,
        &flat,
        &[],
        "cutover".into(),
        2,
        2_000_000_000,
        &cfg,
    )
    .await
    .unwrap();
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let attr_map = reader.build_io_attribution_map(&lsm).await.unwrap();
    let sb = reader.load_superblock(&lsm).await.unwrap();
    let pack = &sb.superblock.frag_root.as_ref().unwrap().l2_packs[0];
    let pack_path = pack.object.as_ref().unwrap().relative_path.as_str();
    let g0_tile = &pack.field_groups[0].tiles[0];

    let records = vec![
        ("get", "_versions/2.manifest", Some(0..128)),
        (
            "get",
            pack_path,
            Some(pack.spine_offset..pack.spine_offset + u64::from(pack.spine_length)),
        ),
        (
            "get",
            pack_path,
            Some(g0_tile.offset..g0_tile.offset + u64::from(g0_tile.length)),
        ),
        (
            "get",
            pack_path,
            Some(pack.dict_offset..pack.dict_offset + u64::from(pack.dict_len)),
        ),
    ];
    let bd = attr_map.classify_records(records, Some(&[0, 1]), 0, 0, 1);
    assert_eq!(bd.manifest_bytes, 128);
    assert_eq!(bd.row_spine_bytes, u64::from(pack.spine_length));
    assert_eq!(bd.projected_field_group_bytes, u64::from(g0_tile.length));
    assert_eq!(bd.unrelated_field_group_bytes, 0);
    assert_eq!(bd.dictionary_bytes, u64::from(pack.dict_len));
    assert_eq!(bd.other_bytes, 0);

    // Corrupt dict_hash MUST fail closed!
    let mut bad_pack = pack.clone();
    bad_pack.dict_hash[0] ^= 0xff;
    let pack_leaves: Vec<&pb::LsmFlatLeafPtr> = sb
        .superblock
        .frag_root
        .as_ref()
        .unwrap()
        .l2_leaves
        .iter()
        .filter(|l| l.pack_idx == 0)
        .collect();
    let full_path = base.join(pack_path);
    let err = read_frag_base_pack_projected(
        &store,
        &full_path,
        &pack.object.as_ref().unwrap().content_hash,
        &bad_pack,
        &pack_leaves,
        Some(&[0, 1]),
        4096,
        None,
    )
    .await;
    assert!(err.is_err(), "corrupt dict_hash must fail closed");
}
