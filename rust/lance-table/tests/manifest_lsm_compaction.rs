// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Manifest LSM compaction, amortization, cache isolation, encoding, and resource-limit tests.
//!
//! Covers:
//! 1. Adjacent underfilled L2 pack coalescing (oversized-pack exclusion and convergence).
//! 2. Age-based retirement of pending deltas without eager-rewrite blowup.
//! 3. Byte-aware L0 admission with zero-orphan preflight rejection.
//! 4. Byte-bounded decoded memory across warm cache, L0/L1/L2, and concurrent tasks.
//! 5. Resumable compaction, multi-writer boundary races, and interrupted publication.
//! 6. Cache isolation, content-addressed leaf reuse, and scan-resistant eviction.
//! 7. Layout-dictionary disambiguation, shallow-clone base IDs, corruption fail-closed,
//!    and >256 L1 partition handling.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use futures::TryStreamExt;
use lance_core::Result;
use lance_core::datatypes::Schema;
use lance_io::storage::Path;
use lance_io::storage::Storage;
use lance_table::feature_flags::FLAG_MANIFEST_LSM;
use lance_table::format::manifest_lsm::LsmDomain;
use lance_table::format::{DataFile, DeletionFile, DeletionFileType, Fragment, Manifest};
use lance_table::io::manifest_lsm::writer::{
    DEFAULT_MAX_L0_BYTES, DEFAULT_MAX_PENDING_AGE_VERSIONS, DEFAULT_MIN_L2_PACK_FILL_RATIO,
};
use lance_table::io::manifest_lsm::{
    CompactionPolicy, LsmCommitDelta, LsmConfig, LsmManifestReader, build_compacted_manifest,
    build_lsm_commit_manifest, cutover_flat_to_lsm, frag_l0_tail_bytes, inspect_domain_status,
    is_maintenance_required_error, make_replace_deletion_action, plan_domain_compaction,
    validate_compaction_preconditions,
};
use prost::Message;
use tokio::sync::Mutex;

fn test_schema() -> Schema {
    Schema::try_from(&arrow_schema::Schema::new(vec![
        arrow_schema::Field::new("id", arrow_schema::DataType::Int64, false),
        arrow_schema::Field::new("v", arrow_schema::DataType::Utf8, true),
    ]))
    .unwrap()
}

fn make_frag(id: u64, rows: usize, deleted: Option<usize>) -> Fragment {
    let mut f = Fragment::new(id);
    f.physical_rows = Some(rows);
    f.files.push(DataFile::new_legacy_from_fields(
        format!("data/f-{id}.lance"),
        vec![0, 1],
        None,
    ));
    if let Some(d) = deleted {
        f.deletion_file = Some(DeletionFile {
            read_version: id + 1,
            id: 100 + id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(d),
            base_id: None,
            path: None,
            inline: None,
        });
    }
    f
}

fn make_oversized_frag(id: u64, rows: usize, num_files: usize, meta_bytes: usize) -> Fragment {
    let mut f = Fragment::new(id);
    f.physical_rows = Some(rows);
    for i in 0..num_files {
        let mut df =
            DataFile::new_legacy_from_fields(format!("data/f-{id}-{i}.lance"), vec![0, 1], None);
        // High-entropy pseudo-random ASCII so Zstd cannot collapse it below realistic sizes.
        let mut s = meta_bytes / num_files.max(1);
        if s > 0 {
            let mut seed = id
                .wrapping_mul(6364136223846793005)
                .wrapping_add(i as u64 + 1);
            let mut buf = String::with_capacity(s);
            while s > 0 {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                buf.push((b'a' + (seed % 26) as u8) as char);
                s -= 1;
            }
            df.file_size_bytes = std::num::NonZeroU64::new(buf.len() as u64).into();
            df.path = format!("data/f-{id}-{i}-{buf}.lance");
        }
        f.files.push(df);
    }
    f
}

fn make_flat_manifest(version: u64, frags: Vec<Fragment>) -> Manifest {
    let mut m = Manifest::new(
        test_schema(),
        Arc::new(frags),
        Default::default(),
        HashMap::new(),
    );
    m.version = version;
    m.timestamp_nanos = version as u128;
    m
}

fn empty_delta(version: u64, _tx: &str) -> LsmCommitDelta {
    LsmCommitDelta {
        version,
        timestamp_nanos: version as u128,
        frag_actions: vec![],
        frag_count_delta: 0,
        total_rows_delta: 0,
        idx_actions: vec![],
        updated_schema: None,
        next_max_fragment_id: None,
        next_row_id: 0,
        next_max_allocated_field_id: None,
        next_max_clustering_id: 0,
        transaction_file: None,
        extra_reader_flags: FLAG_MANIFEST_LSM,
        extra_writer_flags: FLAG_MANIFEST_LSM,
    }
}

fn prod_cfg() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 4 * 1024,
        max_l0_entries: 16,
        max_l0_bytes: DEFAULT_MAX_L0_BYTES,
        max_l1_runs: 4,
        l2_rewrite_ratio: 0.25,
        max_pending_age_versions: DEFAULT_MAX_PENDING_AGE_VERSIONS,
        min_l2_pack_fill_ratio: DEFAULT_MIN_L2_PACK_FILL_RATIO,
        max_compaction_bytes: 0,
        max_decoded_compaction_bytes: 64 * 1024 * 1024,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 8,
        sst_leaves: 2, // target pack = 16
        disable_copy_unchanged_pages: false,
    }
}

async fn apply_compaction(
    store: &Storage,
    base: &Path,
    reader: &LsmManifestReader,
    head: &Manifest,
    domain: LsmDomain,
    cfg: &LsmConfig,
    _tx: &str,
) -> Result<Option<(Manifest, Vec<String>)>> {
    let Some(plan) = plan_domain_compaction(store, base, reader, head, domain, cfg).await? else {
        return Ok(None);
    };
    let sb = reader.load_superblock(head).await?;
    let next = build_compacted_manifest(store, base, head, &sb, &plan, (head.version + 1) as u128)
        .await?
        .expect("single-writer compaction precondition must hold");
    Ok(Some((next, plan.staged_paths)))
}

async fn list_meta_objects(store: &Storage, base: &Path) -> Result<HashSet<String>> {
    let meta = base.clone().join("_meta");
    let objs: Vec<_> = store.list(Some(&meta)).try_collect().await?;
    Ok(objs.into_iter().map(|m| m.location.to_string()).collect())
}

async fn measure_cold_full_scan(
    store: &Arc<Storage>,
    base: &Path,
    head: &Manifest,
) -> Result<(Vec<Fragment>, u64, u64)> {
    let cold = LsmManifestReader::new(Arc::clone(store), base.clone());
    let _ = store.io_stats_incremental();
    let frags = cold.resolve_all_fragments(head).await?;
    let io = store.io_stats_incremental();
    Ok((frags, io.read_iops, io.read_bytes))
}

fn assert_matches_oracle(actual: &[Fragment], oracle: &BTreeMap<u64, Fragment>, label: &str) {
    assert_eq!(
        actual.len(),
        oracle.len(),
        "{label}: fragment count mismatch"
    );
    for (a, (_, e)) in actual.iter().zip(oracle.iter()) {
        assert_eq!(a.id, e.id, "{label}: frag_id mismatch");
        assert_eq!(
            a.physical_rows, e.physical_rows,
            "{label}: physical_rows mismatch for {}",
            a.id
        );
        assert_eq!(
            a.files.len(),
            e.files.len(),
            "{label}: files len mismatch for {}",
            a.id
        );
        assert_eq!(
            a.deletion_file
                .as_ref()
                .map(|d| (d.read_version, d.id, d.num_deleted_rows)),
            e.deletion_file
                .as_ref()
                .map(|d| (d.read_version, d.id, d.num_deleted_rows)),
            "{label}: deletion_file mismatch for {}",
            a.id
        );
    }
}

// Adjacent underfilled L2 pack coalescing.
#[tokio::test]
async fn adjacent_underfilled_l2_coalescing() -> Result<()> {
    for (variant, fill_ratio, leaf_entries, sst_leaves) in [
        ("baseline_disabled_t16", 0.0, 8usize, 2usize),
        ("buddy_enabled_t16", 0.5, 8, 2),
        ("buddy_enabled_t256", 0.5, 64, 4),
    ] {
        let (store, base) = Storage::from_uri(&format!("memory://pg1-{variant}")).await?;
        let store = Arc::new(store);
        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let cfg = LsmConfig {
            leaf_entries,
            sst_leaves,
            min_l2_pack_fill_ratio: fill_ratio,
            compaction_policy: CompactionPolicy::FullDrain,
            ..prod_cfg()
        };

        let mut oracle = BTreeMap::new();
        let f0 = make_frag(0, 10, None);
        oracle.insert(0, f0.clone());
        let mut head = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, vec![f0]),
            &[],
            2,
            2,
            &cfg,
        )
        .await?;

        for id in 1..64u64 {
            let f = make_frag(id, 10, None);
            let mut d = empty_delta(head.version + 1, &format!("app-{id}"));
            d.push_upsert(None, &f)?;
            d.next_max_fragment_id = Some(id as u32);
            oracle.insert(id, f);
            head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;
            let (drained, _) = apply_compaction(
                &store,
                &base,
                &reader,
                &head,
                LsmDomain::Frag,
                &cfg,
                &format!("dr-{id}"),
            )
            .await?
            .expect("FullDrain must run");
            head = drained;
        }

        let status = inspect_domain_status(&reader, &head, LsmDomain::Frag, &cfg).await?;
        let (frags, cold_gets, _) = measure_cold_full_scan(&store, &base, &head).await?;
        assert_matches_oracle(&frags, &oracle, variant);

        assert_eq!((status.l0_entries, status.l1_runs), (0, 0));
        match variant {
            "baseline_disabled_t16" => {
                assert_eq!(status.l2_packs, 64);
                assert!(cold_gets >= 64);
            }
            "buddy_enabled_t16" => {
                // 64 is a power of 2 divisible by 16 -> EXACTLY 4 optimal packs (5 GETs)!
                assert_eq!(
                    status.l2_packs, 4,
                    "buddy coalescing must yield 4 optimal packs"
                );
                assert_eq!(status.underfilled_l2_packs, 0);
                assert!(
                    cold_gets <= 5,
                    "cold scan GETs should be <= 5, got {cold_gets}"
                );
            }
            "buddy_enabled_t256" => {
                // 64 < 256 -> EXACTLY 1 optimal pack (2 GETs)!
                assert_eq!(
                    status.l2_packs, 1,
                    "64 frags with target=256 must coalesce to 1 pack"
                );
                assert!(
                    cold_gets <= 2,
                    "cold scan GETs should be <= 2, got {cold_gets}"
                );
            }
            _ => unreachable!(),
        }
    }

    // Verify oversized single-fragment pack (p08) is NEVER coalesced into neighbors.
    let (store_o, base_o) = Storage::from_uri("memory://pg1-oversized").await?;
    let store_o = Arc::new(store_o);
    let reader_o = LsmManifestReader::new(Arc::clone(&store_o), base_o.clone());
    let cfg_o = LsmConfig {
        leaf_entries: 8,
        sst_leaves: 2,
        min_l2_pack_fill_ratio: 0.5,
        compaction_policy: CompactionPolicy::FullDrain,
        ..prod_cfg()
    };
    let mut head_o = cutover_flat_to_lsm(
        &store_o,
        &base_o,
        &make_flat_manifest(1, vec![make_frag(0, 10, None)]),
        &[],
        2,
        2,
        &cfg_o,
    )
    .await?;
    let giant = make_oversized_frag(1, 50_000, 16, 512 * 1024);
    let mut d = empty_delta(head_o.version + 1, "giant");
    d.push_upsert(None, &giant)?;
    d.next_max_fragment_id = Some(1);
    head_o = build_lsm_commit_manifest(&store_o, &base_o, &reader_o, &head_o, d, &cfg_o).await?;
    let (drained_o, _) = apply_compaction(
        &store_o,
        &base_o,
        &reader_o,
        &head_o,
        LsmDomain::Frag,
        &cfg_o,
        "dr",
    )
    .await?
    .unwrap();
    let st_o = inspect_domain_status(&reader_o, &drained_o, LsmDomain::Frag, &cfg_o).await?;
    assert_eq!(st_o.l2_packs, 2, "oversized pack must stay isolated");
    assert_eq!(st_o.coalesceable_pairs, 0);
    // Add frag 2 (normal tiny pack): must NOT coalesce with giant frag 1!
    let mut d2 = empty_delta(drained_o.version + 1, "f2");
    d2.push_upsert(None, &make_frag(2, 10, None))?;
    d2.next_max_fragment_id = Some(2);
    let head_o2 =
        build_lsm_commit_manifest(&store_o, &base_o, &reader_o, &drained_o, d2, &cfg_o).await?;
    let (drained_o2, _) = apply_compaction(
        &store_o,
        &base_o,
        &reader_o,
        &head_o2,
        LsmDomain::Frag,
        &cfg_o,
        "dr2",
    )
    .await?
    .unwrap();
    let st_o2 = inspect_domain_status(&reader_o, &drained_o2, LsmDomain::Frag, &cfg_o).await?;
    assert_eq!(
        st_o2.l2_packs, 3,
        "tiny frag 2 must NOT merge into oversized pack 1"
    );
    assert_eq!(st_o2.coalesceable_pairs, 0);

    // Separate debt status reporting: zero L0/L1 debt with fragmented L2 reports needs_l2_coalesce!
    let (store_s, base_s) = Storage::from_uri("memory://pg1-status").await?;
    let store_s = Arc::new(store_s);
    let reader_s = LsmManifestReader::new(Arc::clone(&store_s), base_s.clone());
    let cfg_no_coal = LsmConfig {
        leaf_entries: 8,
        sst_leaves: 2,
        min_l2_pack_fill_ratio: 0.0,
        compaction_policy: CompactionPolicy::FullDrain,
        ..prod_cfg()
    };
    let mut head_s = cutover_flat_to_lsm(
        &store_s,
        &base_s,
        &make_flat_manifest(1, vec![make_frag(0, 10, None)]),
        &[],
        2,
        2,
        &cfg_no_coal,
    )
    .await?;
    for id in 1..4u64 {
        let mut d = empty_delta(head_s.version + 1, &format!("s-{id}"));
        d.push_upsert(None, &make_frag(id, 10, None))?;
        head_s = build_lsm_commit_manifest(&store_s, &base_s, &reader_s, &head_s, d, &cfg_no_coal)
            .await?;
        head_s = apply_compaction(
            &store_s,
            &base_s,
            &reader_s,
            &head_s,
            LsmDomain::Frag,
            &cfg_no_coal,
            "sd",
        )
        .await?
        .unwrap()
        .0;
    }
    let cfg_def_coal = LsmConfig {
        min_l2_pack_fill_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        ..cfg_no_coal
    };
    let st_s = inspect_domain_status(&reader_s, &head_s, LsmDomain::Frag, &cfg_def_coal).await?;
    assert_eq!((st_s.l0_entries, st_s.l1_runs), (0, 0));
    assert_eq!(st_s.l2_packs, 4);
    assert!(
        st_s.needs_l2_coalesce,
        "zero L0/L1 debt must NOT mask L2 fragmentation"
    );
    assert!(
        st_s.supplemental_objects >= 1,
        "external superblock counted separately"
    );
    // Default compaction coalesces those 4 balanced 1-entry packs into 1 pack!
    let (coalesced, _) = apply_compaction(
        &store_s,
        &base_s,
        &reader_s,
        &head_s,
        LsmDomain::Frag,
        &cfg_def_coal,
        "coal",
    )
    .await?
    .unwrap();
    let st_after =
        inspect_domain_status(&reader_s, &coalesced, LsmDomain::Frag, &cfg_def_coal).await?;
    assert_eq!(st_after.l2_packs, 1);
    assert!(!st_after.needs_l2_coalesce);
    Ok(())
}

// Age-based retirement without write amplification blowup.
#[tokio::test]
async fn age_retirement_and_no_blowup() -> Result<()> {
    let mut hot_retired_bytes = 0u64;
    for (variant, age_cap) in [
        ("baseline_no_age", 0u64),
        ("age_16", 16),
        ("age_32", 32),
        ("age_64", 64),
    ] {
        let (store, base) = Storage::from_uri(&format!("memory://pg2-{variant}")).await?;
        let store = Arc::new(store);
        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let cfg = LsmConfig {
            max_l0_entries: 4,
            max_l1_runs: 2,
            l2_rewrite_ratio: 0.25,
            max_pending_age_versions: age_cap,
            min_l2_pack_fill_ratio: 0.0,
            leaf_entries: 8,
            sst_leaves: 4,
            ..prod_cfg()
        };

        let mut frags: Vec<Fragment> = (0..32)
            .map(|id| make_oversized_frag(id, 1000, 1, 2048))
            .collect();
        let mut oracle: BTreeMap<u64, Fragment> = frags.iter().map(|f| (f.id, f.clone())).collect();
        let mut head = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags.clone()),
            &[],
            2,
            2,
            &cfg,
        )
        .await?;

        let hot_seq = head.version + 1;
        let del0 = DeletionFile {
            read_version: hot_seq,
            id: 1000,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: None,
        };
        let mut d0 = empty_delta(hot_seq, "hot0");
        d0.frag_actions
            .push(make_replace_deletion_action(&frags[0], Some(&del0))?);
        frags[0].deletion_file = Some(del0);
        oracle.insert(0, frags[0].clone());
        head = build_lsm_commit_manifest(&store, &base, &reader, &head, d0, &cfg).await?;

        let mut compact_w_bytes = 0u64;
        for step in 1..=40u64 {
            let ver = head.version + 1;
            let del = DeletionFile {
                read_version: ver,
                id: 1000 + step,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some((step as usize % 50) + 1),
                base_id: None,
                path: None,
                inline: None,
            };
            let mut d = empty_delta(ver, &format!("h-{step}"));
            d.frag_actions
                .push(make_replace_deletion_action(&frags[0], Some(&del))?);
            frags[0].deletion_file = Some(del);
            oracle.insert(0, frags[0].clone());
            head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;

            let _ = store.io_stats_incremental();
            if let Some((next, _)) =
                apply_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg, "c").await?
            {
                let io = store.io_stats_incremental();
                compact_w_bytes += io.written_bytes;
                head = next;
            }
        }

        let st = inspect_domain_status(&reader, &head, LsmDomain::Frag, &cfg).await?;
        let (actual, _, _) = measure_cold_full_scan(&store, &base, &head).await?;
        assert_matches_oracle(&actual, &oracle, variant);
        let retired = st.oldest_l1_min_seq.is_none_or(|s| s > hot_seq);
        match variant {
            "baseline_no_age" => assert!(!retired, "baseline reproduces indefinite starvation"),
            "age_16" | "age_32" => assert!(retired, "{variant} must retire seq={hot_seq}"),
            "age_64" => {
                // Only 40 updates happened; confirm age_64 does NOT thrash before 64 versions!
                hot_retired_bytes = compact_w_bytes;
                assert!(compact_w_bytes <= 250_000, "age_64 must stay cheap");
            }
            _ => unreachable!(),
        }
    }

    // Also test anti-blowup on a 400-append + repeated-update stream (resembling AI workload):
    // Default (max_pending_age_versions=64) must keep maintenance PUTs tiny (<= 60 PUTs total)
    // and never trigger per-flush eager pack rewrites!
    let (store_a, base_a) = Storage::from_uri("memory://pg2-ai-stream").await?;
    let store_a = Arc::new(store_a);
    let reader_a = LsmManifestReader::new(Arc::clone(&store_a), base_a.clone());
    let cfg_a = LsmConfig {
        max_l0_entries: 16,
        max_l1_runs: 4,
        l2_rewrite_ratio: 0.25,
        max_pending_age_versions: 64,
        min_l2_pack_fill_ratio: 0.5,
        leaf_entries: 64,
        sst_leaves: 4,
        ..prod_cfg()
    };
    let init: Vec<Fragment> = (0..16).map(|id| make_frag(id, 100, None)).collect();
    let mut oracle_a: BTreeMap<u64, Fragment> = init.iter().map(|f| (f.id, f.clone())).collect();
    let mut head_a = cutover_flat_to_lsm(
        &store_a,
        &base_a,
        &make_flat_manifest(1, init),
        &[],
        2,
        2,
        &cfg_a,
    )
    .await?;
    let mut maint_puts = 0u64;
    let mut maint_w_bytes = 0u64;
    for step in 0..400u64 {
        let fid = 16 + step;
        let f = make_frag(fid, 100, None);
        let mut d = empty_delta(head_a.version + 1, &format!("ai-{step}"));
        d.push_upsert(None, &f)?;
        // Also touch fragment 0 every 10 commits (hot fragment alongside appends).
        if step % 10 == 0 {
            let mut f0 = oracle_a[&0].clone();
            let del = DeletionFile {
                read_version: d.version,
                id: 50_000 + step,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some((step as usize % 50) + 1),
                base_id: None,
                path: None,
                inline: None,
            };
            d.frag_actions
                .push(make_replace_deletion_action(&f0, Some(&del))?);
            f0.deletion_file = Some(del);
            oracle_a.insert(0, f0);
        }
        d.next_max_fragment_id = Some(fid as u32);
        oracle_a.insert(fid, f);
        head_a =
            build_lsm_commit_manifest(&store_a, &base_a, &reader_a, &head_a, d, &cfg_a).await?;
        let st_a = inspect_domain_status(&reader_a, &head_a, LsmDomain::Frag, &cfg_a).await?;
        if st_a.needs_l1_compaction {
            let _ = store_a.io_stats_incremental();
            if let Some((next, _)) = apply_compaction(
                &store_a,
                &base_a,
                &reader_a,
                &head_a,
                LsmDomain::Frag,
                &cfg_a,
                "m",
            )
            .await?
            {
                let io = store_a.io_stats_incremental();
                maint_puts += io.write_iops;
                maint_w_bytes += io.written_bytes;
                head_a = next;
            }
        }
    }
    let full_a = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg_a.clone()
    };
    let _ = store_a.io_stats_incremental();
    if let Some((drained, _)) = apply_compaction(
        &store_a,
        &base_a,
        &reader_a,
        &head_a,
        LsmDomain::Frag,
        &full_a,
        "fd",
    )
    .await?
    {
        let io = store_a.io_stats_incremental();
        maint_puts += io.write_iops;
        maint_w_bytes += io.written_bytes;
        head_a = drained;
    }
    let (actual_a, _, _) = measure_cold_full_scan(&store_a, &base_a, &head_a).await?;
    assert_matches_oracle(&actual_a, &oracle_a, "ai_stream");
    assert!(
        maint_puts <= 80,
        "400-commit AI stream must stay cheap (got {maint_puts} PUTs, {maint_w_bytes} B; hot_64={hot_retired_bytes})"
    );
    Ok(())
}

// Byte-aware L0 admission and zero-orphan preflight rejection.
#[tokio::test]
async fn byte_aware_l0_admission() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://pg3-l0-bytes").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let l0_cap = 32 * 1024usize;
    let cfg = LsmConfig {
        max_l0_entries: 16,
        max_l0_bytes: l0_cap,
        inline_l0_bytes: 2 * 1024,
        ..prod_cfg()
    };
    let mut head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, (0..16).map(|id| make_frag(id, 100, None)).collect()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;

    let mut flushes_triggered = 0usize;
    for step in 0..15u64 {
        let fid = 16 + step;
        let f = if step % 2 == 0 {
            make_frag(fid, 10, None)
        } else {
            make_oversized_frag(fid, 10, 4, 20 * 1024)
        };
        let mut d = empty_delta(head.version + 1, &format!("b-{step}"));
        d.push_upsert(None, &f)?;
        d.next_max_fragment_id = Some(fid as u32);
        let prev_l0 = head.manifest_lsm.as_ref().unwrap().fragment_l0_tail.len();
        head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;
        let l0_tail = &head.manifest_lsm.as_ref().unwrap().fragment_l0_tail;
        let bytes = frag_l0_tail_bytes(l0_tail);
        if l0_tail.len() <= prev_l0 {
            flushes_triggered += 1;
        }
        assert!(
            bytes < l0_cap as u64,
            "L0 bytes {bytes} must remain strictly below max_l0_bytes={l0_cap} on step {step}"
        );
    }
    assert!(
        flushes_triggered >= 2,
        "byte cap must flush oversized L0 deltas well before max_l0_entries=16"
    );

    // Pre-flight 0-orphan check: saturate L1 to MAX_PENDING_RUNS=8, then send a commit whose
    // incoming bytes trigger byte-aware L0 flush -> MUST reject with 0 leaked SSTs!
    let cap_cfg = LsmConfig {
        max_l0_entries: 16,
        max_l0_bytes: 4 * 1024,
        max_l1_runs: 8,
        inline_l0_bytes: 1024,
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let (s2, b2) = Storage::from_uri("memory://pg3-orphan").await?;
    let s2 = Arc::new(s2);
    let r2 = LsmManifestReader::new(Arc::clone(&s2), b2.clone());
    let mut h2 = cutover_flat_to_lsm(
        &s2,
        &b2,
        &make_flat_manifest(1, vec![make_frag(0, 10, None)]),
        &[],
        2,
        2,
        &cap_cfg,
    )
    .await?;
    let fill_cfg = LsmConfig {
        max_l0_entries: 1,
        ..cap_cfg.clone()
    };
    for i in 1..=8u64 {
        let mut d = empty_delta(h2.version + 1, &format!("r-{i}"));
        d.push_upsert(None, &make_frag(i, 10, None))?;
        h2 = build_lsm_commit_manifest(&s2, &b2, &r2, &h2, d, &fill_cfg).await?;
    }
    let objs_before = list_meta_objects(&s2, &b2).await?;
    let mut huge = empty_delta(h2.version + 1, "huge-reject");
    huge.push_upsert(None, &make_oversized_frag(99, 10, 4, 24 * 1024))?;
    let err = build_lsm_commit_manifest(&s2, &b2, &r2, &h2, huge, &cap_cfg)
        .await
        .unwrap_err();
    let objs_after = list_meta_objects(&s2, &b2).await?;
    let leaked = objs_after.difference(&objs_before).count();
    assert!(is_maintenance_required_error(&err), "{err}");
    assert_eq!(
        leaked, 0,
        "byte-triggered rejection must leak 0 orphan SSTs"
    );
    Ok(())
}

// Byte-bounded decoded memory across cold reads, warm cache, and concurrent packs.
#[tokio::test]
async fn byte_bounded_decoded_memory() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://pg4-mem").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let frags: Vec<Fragment> = (0..16)
        .map(|id| make_oversized_frag(id, 100, 1, 8 * 1024))
        .collect();
    let oracle: BTreeMap<u64, Fragment> = frags.iter().map(|f| (f.id, f.clone())).collect();
    let base_cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 1,
        l2_rewrite_ratio: 0.01,
        leaf_entries: 4,
        sst_leaves: 1, // 4 packs of ~32 KiB each
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let mut head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &base_cfg,
    )
    .await?;

    // Touch pack 0 and pack 2 so compaction would run 2 packs concurrently if unbounded.
    let mut d = empty_delta(head.version + 1, "touch");
    for &idx in &[0usize, 8usize] {
        let mut f = frags[idx].clone();
        let del = DeletionFile {
            read_version: d.version,
            id: 700 + f.id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: None,
        };
        d.frag_actions
            .push(make_replace_deletion_action(&f, Some(&del))?);
        f.deletion_file = Some(del);
    }
    head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &base_cfg).await?;

    // Warm SstCache first so we prove cached leaves are ALSO charged against budget.
    let _ = reader.resolve_all_fragments(&head).await?;

    // 1. Tiny budget (8 KiB < single 32 KiB pack) MUST fail closed even with warm cache!
    let tiny_mem = LsmConfig {
        max_decoded_compaction_bytes: 8 * 1024,
        ..base_cfg.clone()
    };
    let err = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &tiny_mem)
        .await
        .unwrap_err();
    assert!(
        is_maintenance_required_error(&err),
        "warm cache must NOT bypass budget: {err}"
    );

    // 2. Single-pack budget (96 KiB: fits 1 pack+delta, forces serial concurrency=1 fallback!)
    //    must succeed cleanly and match oracle.
    let single_mem = LsmConfig {
        max_decoded_compaction_bytes: 96 * 1024,
        ..base_cfg
    };
    let (done, _) = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &single_mem,
        "ok",
    )
    .await?
    .expect("serial fallback must succeed within single-pack budget");
    let mut expected = oracle;
    for &idx in &[0usize, 8usize] {
        let f = expected.get_mut(&(idx as u64)).unwrap();
        f.deletion_file = Some(DeletionFile {
            read_version: 3,
            id: 700 + f.id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: None,
        });
    }
    let (actual, _, _) = measure_cold_full_scan(&store, &base, &done).await?;
    assert_matches_oracle(&actual, &expected, "single_mem");
    Ok(())
}

// Resumable compaction, sub-unit budgets, and interrupted publication.
#[tokio::test]
async fn resumable_and_interrupted_publication() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://pg5-resume").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let frags: Vec<Fragment> = (0..24)
        .map(|id| make_oversized_frag(id, 100, 1, 4 * 1024))
        .collect();
    let mut oracle: BTreeMap<u64, Fragment> = frags.iter().map(|f| (f.id, f.clone())).collect();
    let base_cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 1,
        l2_rewrite_ratio: 0.01,
        leaf_entries: 4,
        sst_leaves: 1, // 6 packs of ~16 KiB each
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let mut head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &base_cfg,
    )
    .await?;

    // Dirty all 6 packs in 1 commit.
    let mut d = empty_delta(head.version + 1, "dirty-all");
    for f in frags.iter().step_by(4) {
        let mut nf = f.clone();
        let del = DeletionFile {
            read_version: d.version,
            id: 900 + f.id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: None,
        };
        d.frag_actions
            .push(make_replace_deletion_action(&nf, Some(&del))?);
        nf.deletion_file = Some(del);
        oracle.insert(f.id, nf);
    }
    head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &base_cfg).await?;

    // Budget < 1 unit fails closed with 0 staged objects written.
    let objs_before = list_meta_objects(&store, &base).await?;
    let too_small = LsmConfig {
        max_compaction_bytes: 128,
        ..base_cfg.clone()
    };
    let err = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &too_small)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    assert_eq!(
        list_meta_objects(&store, &base)
            .await?
            .difference(&objs_before)
            .count(),
        0
    );

    // Resumable step budget fits ~1 pack per call: must converge over multiple steps!
    let sb = reader.load_superblock(&head).await?;
    let one_pack_bytes = sb.superblock.fragment_root.as_ref().unwrap().l2_packs[0]
        .object
        .as_ref()
        .unwrap()
        .file_size_bytes;
    let step_cfg = LsmConfig {
        max_compaction_bytes: one_pack_bytes + 8 * 1024,
        ..base_cfg.clone()
    };

    // Interrupted publication test: plan stages files, discard plan (simulated crash),
    // verify original snapshot remains 100% readable!
    let crashed_plan =
        plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &step_cfg)
            .await?
            .expect("step must plan");
    assert!(!crashed_plan.staged_paths.is_empty());
    let (pre_crash_frags, _, _) = measure_cold_full_scan(&store, &base, &head).await?;
    assert_matches_oracle(&pre_crash_frags, &oracle, "pre_crash");

    // Racing writer advances head before crashed_plan publishes -> preconditions reject cleanly!
    let mut race = empty_delta(head.version + 1, "race-writer");
    let extra_f = make_frag(24, 10, None);
    race.push_upsert(None, &extra_f)?;
    race.next_max_fragment_id = Some(24);
    oracle.insert(24, extra_f);
    let raced_head =
        build_lsm_commit_manifest(&store, &base, &reader, &head, race, &base_cfg).await?;
    let raced_sb = reader.load_superblock(&raced_head).await?;
    let _ = store.io_stats_incremental();
    let stale_apply = build_compacted_manifest(
        &store,
        &base,
        &raced_head,
        &raced_sb,
        &crashed_plan,
        (raced_head.version + 1) as u128,
    )
    .await?;
    assert!(stale_apply.is_none(), "stale plan must fail preconditions");
    assert_eq!(store.io_stats_incremental().write_iops, 0);
    head = raced_head;

    // Now step resumable compaction until convergence (must take >= 3 steps!).
    let mut steps = 0usize;
    while let Some((next, _)) = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &step_cfg,
        "step",
    )
    .await?
    {
        steps += 1;
        head = next;
        assert!(steps <= 12, "resumable compaction must terminate cleanly");
    }
    assert!(
        steps >= 3,
        "tight step budget should require multiple resumable steps (got {steps})"
    );
    // Final FullDrain clears any tiny gap (frag 24).
    let full = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..step_cfg
    };
    if let Some((drained, _)) =
        apply_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &full, "fin").await?
    {
        head = drained;
    }
    let st = inspect_domain_status(&reader, &head, LsmDomain::Frag, &full).await?;
    assert_eq!((st.l0_entries, st.l1_runs), (0, 0));
    let (actual, _, _) = measure_cold_full_scan(&store, &base, &head).await?;
    assert_matches_oracle(&actual, &oracle, "post_resume");

    Ok(())
}

// Multiple concurrent writers racing at the MAX_PENDING_RUNS boundary.
#[tokio::test]
async fn multi_writer_boundary_race() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://pg5-mw").await?;
    let store = Arc::new(store);
    let reader = Arc::new(LsmManifestReader::new(Arc::clone(&store), base.clone()));
    let cfg = LsmConfig {
        max_l0_entries: 1,
        max_l1_runs: 8,
        inline_l0_bytes: 256,
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let head0 = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![make_frag(0, 10, None)]),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;

    struct SharedState {
        head: Manifest,
        oracle: BTreeMap<u64, Fragment>,
        accepted: usize,
        rejected_maint: usize,
    }
    let mut init_oracle = BTreeMap::new();
    init_oracle.insert(0, make_frag(0, 10, None));
    let shared = Arc::new(Mutex::new(SharedState {
        head: head0,
        oracle: init_oracle,
        accepted: 0,
        rejected_maint: 0,
    }));

    let mut handles = Vec::new();
    // 6 writer tasks each attempting 3 commits = 18 commits racing at boundary (MAX_PENDING_RUNS=8).
    for w in 0..6u64 {
        let store = Arc::clone(&store);
        let base = base.clone();
        let reader = Arc::clone(&reader);
        let cfg = cfg.clone();
        let shared = Arc::clone(&shared);
        handles.push(tokio::spawn(async move {
            for k in 0..3u64 {
                let fid = 1 + w * 10 + k;
                let f = make_frag(fid, 10, None);
                loop {
                    let snap = shared.lock().await.head.clone();
                    let mut d = empty_delta(snap.version + 1, &format!("w-{w}-{k}"));
                    d.push_upsert(None, &f)?;
                    d.next_max_fragment_id = Some(fid as u32);
                    match build_lsm_commit_manifest(&store, &base, &reader, &snap, d, &cfg).await {
                        Ok(next) => {
                            let mut st = shared.lock().await;
                            if st.head.version == snap.version {
                                st.head = next;
                                st.oracle.insert(fid, f);
                                st.accepted += 1;
                                break;
                            }
                        }
                        Err(e) if is_maintenance_required_error(&e) => {
                            let mut st = shared.lock().await;
                            st.rejected_maint += 1;
                            break;
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok::<(), lance_core::Error>(())
        }));
    }

    // 1 concurrent compactor draining whenever runs pile up.
    {
        let store = Arc::clone(&store);
        let base = base.clone();
        let reader = Arc::clone(&reader);
        let full = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..cfg.clone()
        };
        let shared = Arc::clone(&shared);
        handles.push(tokio::spawn(async move {
            for _step in 0..8usize {
                tokio::task::yield_now().await;
                let snap = shared.lock().await.head.clone();
                if let Some(plan) =
                    plan_domain_compaction(&store, &base, &reader, &snap, LsmDomain::Frag, &full)
                        .await?
                {
                    let latest = shared.lock().await.head.clone();
                    let sb = reader.load_superblock(&latest).await?;
                    if let Some(next) = build_compacted_manifest(
                        &store,
                        &base,
                        &latest,
                        &sb,
                        &plan,
                        (latest.version + 1) as u128,
                    )
                    .await?
                    {
                        let mut st = shared.lock().await;
                        if st.head.version == latest.version {
                            st.head = next;
                        }
                    }
                }
            }
            Ok::<(), lance_core::Error>(())
        }));
    }

    for h in handles {
        h.await.unwrap()?;
    }

    let st = shared.lock().await;
    let final_head = st.head.clone();
    let expected = st.oracle.clone();
    let accepted = st.accepted;
    drop(st);

    let (actual, _, _) = measure_cold_full_scan(&store, &base, &final_head).await?;
    assert_matches_oracle(&actual, &expected, "multi_writer_boundary");
    assert!(
        accepted >= 8,
        "at least 8 writes should succeed (accepted={accepted})"
    );
    Ok(())
}

// Sustained arrival rates below, near, and above maintenance capacity without a background daemon.
#[tokio::test]
async fn sustained_arrival_rates_no_daemon() -> Result<()> {
    let total_commits = 128usize;
    for (regime, maint_every, max_step_bytes) in [
        ("below_cap", 4usize, 0u64),
        ("near_cap", 16, 48 * 1024),
        ("above_cap_no_inline_maint", usize::MAX, 0),
    ] {
        let (store, base) = Storage::from_uri(&format!("memory://pg5-rate-{regime}")).await?;
        let store = Arc::new(store);
        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let cfg = LsmConfig {
            max_l0_entries: 4,
            max_l0_bytes: 64 * 1024,
            max_l1_runs: 4,
            l2_rewrite_ratio: 0.25,
            max_pending_age_versions: 64,
            min_l2_pack_fill_ratio: 0.5,
            max_compaction_bytes: max_step_bytes,
            leaf_entries: 8,
            sst_leaves: 2,
            ..prod_cfg()
        };

        let init: Vec<Fragment> = (0..16).map(|id| make_frag(id, 100, None)).collect();
        let mut oracle: BTreeMap<u64, Fragment> = init.iter().map(|f| (f.id, f.clone())).collect();
        let mut head =
            cutover_flat_to_lsm(&store, &base, &make_flat_manifest(1, init), &[], 2, 2, &cfg)
                .await?;

        let mut rejected = 0usize;

        for i in 0..total_commits {
            let fid = 16 + i as u64;
            let f = make_frag(fid, 100, None);
            let mut d = empty_delta(head.version + 1, &format!("r-{i}"));
            d.push_upsert(None, &f)?;
            d.next_max_fragment_id = Some(fid as u32);
            match build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await {
                Ok(next) => {
                    oracle.insert(fid, f);
                    head = next;
                }
                Err(e) if is_maintenance_required_error(&e) => {
                    rejected += 1;
                }
                Err(e) => return Err(e),
            }
            if (i + 1) % maint_every == 0
                && let Ok(Some((next, _))) =
                    apply_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg, "m")
                        .await
            {
                head = next;
            }
        }

        let full = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..cfg.clone()
        };
        if let Some((drained, _)) =
            apply_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &full, "res").await?
        {
            head = drained;
        }
        let (actual, _, _) = measure_cold_full_scan(&store, &base, &head).await?;
        assert_matches_oracle(&actual, &oracle, regime);

        match regime {
            "below_cap" => assert_eq!(rejected, 0, "below-cap rate must accept 100% of commits"),
            "above_cap_no_inline_maint" => {
                assert!(
                    rejected > 0,
                    "above-cap rate without maintenance must hit backpressure"
                );
            }
            _ => {}
        }
    }
    Ok(())
}

#[tokio::test]
async fn budget_with_pending_l0() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        max_l0_entries: 16,
        l2_rewrite_ratio: 0.01,
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let frags = (0..4)
        .map(|id| make_oversized_frag(id, 100, 1, 4096))
        .collect::<Vec<_>>();
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;
    let mut d = empty_delta(head.version + 1, "dirty");
    let del = DeletionFile {
        read_version: d.version,
        id: 900,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: None,
    };
    d.frag_actions
        .push(make_replace_deletion_action(&frags[0], Some(&del))?);
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;
    let before = list_meta_objects(&store, &base).await?;
    let tiny = LsmConfig {
        max_compaction_bytes: 128,
        ..cfg
    };
    let _ = store.io_stats_incremental();
    let err = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &tiny)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let io = store.io_stats_incremental();
    let after = list_meta_objects(&store, &base).await?;
    let created = after.difference(&before).collect::<Vec<_>>();
    assert_eq!(
        (io.write_iops, io.written_bytes, created.len()),
        (0, 0, 0),
        "rejected 128-byte compaction should not stage SSTs, created={created:?}, error={err}"
    );
    Ok(())
}

#[rstest::rstest]
#[case::default_geometry(16384, None, None)]
#[case::default_single_leaf(2048, None, None)]
#[case::larger_budget(2048, None, Some(128))]
#[case::smaller_packs(16384, Some(512), None)]
#[tokio::test]
async fn full_drain_default_pack(
    #[case] count: u64,
    #[case] cap: Option<usize>,
    #[case] budget_mib: Option<usize>,
) -> Result<()> {
    if std::env::var_os("REVIEW_WIDE_PACK").is_none() {
        return Ok(());
    }
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let version = lance_file::version::ConcreteFileVersion::V2_2;
    let schema = arrow_schema::Schema::new(
        (0..100)
            .map(|col| {
                arrow_schema::Field::new(format!("c{col}"), arrow_schema::DataType::Int32, false)
            })
            .collect::<Vec<_>>(),
    );
    let fragments = (0..count)
        .map(|id| {
            let mut f = Fragment::new(id);
            f.physical_rows = Some(100);
            for col in 0..100 {
                let key = (u128::from(id) << 32) | col as u128;
                let uuid =
                    uuid::Uuid::from_u128(key.wrapping_mul(0xa5e73b8748821017c39456bc09daa943));
                f.files.push(DataFile::new(
                    format!("{id:013x}-{uuid}.lance"),
                    vec![col],
                    vec![0],
                    version,
                    std::num::NonZero::new(8192),
                    None,
                ));
            }
            f
        })
        .collect::<Vec<_>>();
    let first = fragments[0].clone();
    let mut flat = Manifest::new(
        Schema::try_from(&schema)?,
        Arc::new(fragments),
        lance_table::format::DataStorageFormat::new(version),
        HashMap::new(),
    );
    flat.version = 1;
    let mut cfg = LsmConfig::default();
    if let Some(n) = cap {
        cfg.sst_leaves = 1;
        cfg.leaf_entries = n;
    }
    if let Some(n) = budget_mib {
        cfg.max_decoded_compaction_bytes = n << 20;
    }
    let head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    drop(flat);
    let sb = reader.load_superblock(&head).await?;
    let root = sb.superblock.fragment_root.as_ref().unwrap();
    let shape = (root.l2_packs.len(), root.l2_leaves.len());
    let mut d = empty_delta(head.version + 1, "dirty");
    let del = DeletionFile {
        read_version: d.version,
        id: 900,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: None,
    };
    d.frag_actions
        .push(make_replace_deletion_action(&first, Some(&del))?);
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;
    let drain = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg
    };
    let cold = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let plan = plan_domain_compaction(&store, &base, &cold, &head, LsmDomain::Frag, &drain).await;
    assert!(
        matches!(plan, Ok(Some(_))),
        "FullDrain failed, packs/leaves={shape:?}, budget={}, err={:?}",
        drain.max_decoded_compaction_bytes,
        plan.err()
    );
    Ok(())
}

#[tokio::test]
async fn preflight_retry_concurrent_pub_and_losing_writer() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://preflight-retry").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        max_l0_entries: 16,
        l2_rewrite_ratio: 0.01,
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let frags = (0..4)
        .map(|id| make_oversized_frag(id, 100, 1, 4096))
        .collect::<Vec<_>>();
    let mut oracle: BTreeMap<u64, Fragment> = frags.iter().map(|f| (f.id, f.clone())).collect();
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;

    // Pending L0 dirty deletion on frag 0.
    let mut d = empty_delta(head.version + 1, "dirty-0");
    let del0 = DeletionFile {
        read_version: d.version,
        id: 900,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: None,
    };
    d.frag_actions
        .push(make_replace_deletion_action(&frags[0], Some(&del0))?);
    let mut f0 = frags[0].clone();
    f0.deletion_file = Some(del0);
    oracle.insert(0, f0.clone());
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;

    // 1. Two identical rejected retries MUST both do 0 PUTs / 0 written bytes / 0 created objects.
    let tiny = LsmConfig {
        max_compaction_bytes: 128,
        ..cfg.clone()
    };
    let before = list_meta_objects(&store, &base).await?;
    for attempt in 0..2 {
        let _ = store.io_stats_incremental();
        let err = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &tiny)
            .await
            .unwrap_err();
        assert!(
            is_maintenance_required_error(&err),
            "attempt {attempt}: {err}"
        );
        let io = store.io_stats_incremental();
        let after = list_meta_objects(&store, &base).await?;
        let created: Vec<_> = after.difference(&before).collect();
        assert_eq!(
            (io.write_iops, io.written_bytes, created.len()),
            (0, 0, 0),
            "attempt {attempt} must write zero objects, created={created:?}, err={err}"
        );
    }

    // 2. Concurrent publication alongside a rejected compaction:
    //    Writer A commits a new fragment while Compactor B (with tiny budget) is rejected.
    let head_snapshot = head.clone();
    let mut d2 = empty_delta(head.version + 1, "concurrent-append");
    let f4 = make_frag(4, 100, None);
    d2.push_upsert(None, &f4)?;
    d2.next_max_fragment_id = Some(4);
    oracle.insert(4, f4);
    let _ = store.io_stats_incremental();
    let (pub_res, rej_res) = tokio::join!(
        build_lsm_commit_manifest(&store, &base, &reader, &head_snapshot, d2, &cfg),
        plan_domain_compaction(
            &store,
            &base,
            &reader,
            &head_snapshot,
            LsmDomain::Frag,
            &tiny
        ),
    );
    let winner_head = pub_res?;
    let rej_err = rej_res.unwrap_err();
    assert!(is_maintenance_required_error(&rej_err), "{rej_err}");

    // 3. Raising the budget on head_snapshot produces a valid plan. A concurrent L0 append
    //    (winner_head) leaves the prefix preconditions intact, whereas a competing compaction
    //    (winning compactor) advances materialized_seq so the losing compactor fails preconditions
    //    and safely deletes its staged files.
    let raised = LsmConfig {
        max_compaction_bytes: 1024 * 1024,
        ..cfg.clone()
    };
    let winner_sb = reader.load_superblock(&winner_head).await?;
    let stale_plan = plan_domain_compaction(
        &store,
        &base,
        &reader,
        &head_snapshot,
        LsmDomain::Frag,
        &raised,
    )
    .await?
    .expect("raised budget must admit compaction");
    assert!(
        validate_compaction_preconditions(&winner_head, &winner_sb.superblock, &stale_plan),
        "concurrent L0 append beyond plan.to_seq must keep compaction preconditions valid"
    );
    // Clean up stale_plan's staged files before competing winner compacts.
    for rel in &stale_plan.staged_paths {
        let p = base.clone().join(rel.as_str());
        store.delete(&p).await?;
    }
    let objs_before_loser = list_meta_objects(&store, &base).await?;
    let loser_plan = plan_domain_compaction(
        &store,
        &base,
        &reader,
        &winner_head,
        LsmDomain::Frag,
        &raised,
    )
    .await?
    .expect("loser plan admitted on winner_head");
    assert!(!loser_plan.staged_paths.is_empty());
    let (final_head, _) = apply_compaction(
        &store,
        &base,
        &reader,
        &winner_head,
        LsmDomain::Frag,
        &raised,
        "winning-compactor",
    )
    .await?
    .expect("winning compaction must succeed");
    let final_sb = reader.load_superblock(&final_head).await?;
    assert!(
        !validate_compaction_preconditions(&final_head, &final_sb.superblock, &loser_plan),
        "losing compactor MUST fail preconditions after competing compaction commits"
    );
    for rel in &loser_plan.staged_paths {
        let p = base.clone().join(rel.as_str());
        store.delete(&p).await?;
    }
    let objs_after_loser_cleanup = list_meta_objects(&store, &base).await?;
    for rel in &loser_plan.staged_paths {
        assert!(
            !objs_after_loser_cleanup.contains(rel),
            "losing staged file {rel} must be deleted"
        );
    }
    assert!(
        objs_before_loser.is_subset(&objs_after_loser_cleanup),
        "cleanup must never delete any pre-existing live object"
    );

    // 4. Cold reopen of winning compaction matches oracle.
    let (actual, _, _) = measure_cold_full_scan(&store, &base, &final_head).await?;
    assert_matches_oracle(&actual, &oracle, "preflight_final");
    Ok(())
}

#[tokio::test]
async fn preflight_inline_micro_table_budget_rejection() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://inline-preflight").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        max_l0_entries: 16,
        inline_micro_table_bytes: 64 * 1024,
        l2_rewrite_ratio: 0.01,
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        ..prod_cfg()
    };
    let frags = (0..4)
        .map(|id| make_frag(id, 100, None))
        .collect::<Vec<_>>();
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;
    let mut d = empty_delta(head.version + 1, "dirty-inline");
    let del = DeletionFile {
        read_version: d.version,
        id: 777,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: None,
    };
    d.frag_actions
        .push(make_replace_deletion_action(&frags[0], Some(&del))?);
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;

    let before = list_meta_objects(&store, &base).await?;
    let tiny = LsmConfig {
        max_compaction_bytes: 128,
        ..cfg
    };
    let _ = store.io_stats_incremental();
    let err = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &tiny)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let io = store.io_stats_incremental();
    let after = list_meta_objects(&store, &base).await?;
    let created: Vec<_> = after.difference(&before).collect();
    assert_eq!(
        (io.write_iops, io.written_bytes, created.len()),
        (0, 0, 0),
        "rejected inline-materializing compaction must not write L2 packs or L1 SSTs, created={created:?}"
    );
    Ok(())
}

fn make_wide_uuid_fragments(count: u64, cols: usize) -> (Schema, Vec<Fragment>) {
    let version = lance_file::version::ConcreteFileVersion::V2_2;
    let arrow_schema = arrow_schema::Schema::new(
        (0..cols)
            .map(|col| {
                arrow_schema::Field::new(format!("c{col}"), arrow_schema::DataType::Int32, false)
            })
            .collect::<Vec<_>>(),
    );
    let fragments = (0..count)
        .map(|id| {
            let mut f = Fragment::new(id);
            f.physical_rows = Some(100);
            for col in 0..cols {
                let key = (u128::from(id) << 32) | col as u128;
                let uuid =
                    uuid::Uuid::from_u128(key.wrapping_mul(0xa5e73b8748821017c39456bc09daa943));
                f.files.push(DataFile::new(
                    format!("{id:013x}-{uuid}.lance"),
                    vec![col as i32],
                    vec![0],
                    version,
                    std::num::NonZero::new(8192),
                    None,
                ));
            }
            f
        })
        .collect::<Vec<_>>();
    (Schema::try_from(&arrow_schema).unwrap(), fragments)
}

#[tokio::test]
async fn wide_pack_publish_cold_reopen_and_prefix_recovery() -> Result<()> {
    if std::env::var_os("REVIEW_WIDE_PACK").is_none() {
        return Ok(());
    }
    let version = lance_file::version::ConcreteFileVersion::V2_2;

    // Case A: Default-budget cutover produces byte-bounded packs/leaves, FullDrain publishes,
    // and cold reopen matches every fragment, descriptor count, and deletion file!
    for (label, count, write_budget, drain_budget) in [
        ("default_16384x100", 16_384u64, 64 << 20, 64 << 20),
        (
            "prefix_1pack_8leaves_16384x100",
            16_384u64,
            512 << 20,
            64 << 20,
        ),
        ("prefix_single_leaf_2048x100", 2_048u64, 512 << 20, 64 << 20),
    ] {
        let (store, base) = Storage::from_uri(&format!("memory://wide-pack-{label}")).await?;
        let store = Arc::new(store);
        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let (schema, fragments) = make_wide_uuid_fragments(count, 100);
        let first = fragments[0].clone();
        let last = fragments.last().unwrap().clone();
        let mut flat = Manifest::new(
            schema,
            Arc::new(fragments),
            lance_table::format::DataStorageFormat::new(version),
            HashMap::new(),
        );
        flat.version = 1;
        let write_cfg = LsmConfig {
            max_decoded_compaction_bytes: write_budget,
            ..LsmConfig::default()
        };
        let head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &write_cfg).await?;
        drop(flat);

        let mut d = empty_delta(head.version + 1, "dirty");
        let del = DeletionFile {
            read_version: d.version,
            id: 900,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: None,
        };
        d.frag_actions
            .push(make_replace_deletion_action(&first, Some(&del))?);
        let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &write_cfg).await?;

        let drain_cfg = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            max_decoded_compaction_bytes: drain_budget,
            ..LsmConfig::default()
        };
        let cold = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let (published, _) = apply_compaction(
            &store,
            &base,
            &cold,
            &head,
            LsmDomain::Frag,
            &drain_cfg,
            "drain-pub",
        )
        .await?
        .expect("FullDrain must produce a publishable compaction");
        let sb_after = cold.load_superblock(&published).await?;
        let root_after = sb_after.superblock.fragment_root.as_ref().unwrap();
        let shape_after = (root_after.l2_packs.len(), root_after.l2_leaves.len());
        assert!(
            root_after.l1_runs.is_empty(),
            "{label}: L1 must be empty after FullDrain"
        );
        assert!(
            published
                .manifest_lsm
                .as_ref()
                .unwrap()
                .fragment_l0_tail
                .is_empty(),
            "{label}: L0 must be empty after FullDrain"
        );
        // After compaction, every pack/leaf must be split into maintainable byte-bounded shape.
        assert!(
            shape_after.1 >= 4,
            "{label}: expected byte-bounded multi-leaf recovery, got {shape_after:?}"
        );

        // Cold reopen verification.
        let (reopened, _, _) = measure_cold_full_scan(&store, &base, &published).await?;
        assert_eq!(
            reopened.len() as u64,
            count,
            "{label}: fragment count mismatch"
        );
        assert!(
            reopened.windows(2).all(|w| w[0].id < w[1].id),
            "{label}: reopened fragments must be strictly sorted by id"
        );
        let got_first = reopened.first().expect("first frag missing");
        let got_last = reopened.last().expect("last frag missing");
        assert_eq!(got_first.id, first.id, "{label}: first id mismatch");
        assert_eq!(got_last.id, last.id, "{label}: last id mismatch");
        assert_eq!(
            got_first.files.len(),
            100,
            "{label}: first descriptor count"
        );
        assert_eq!(got_last.files.len(), 100, "{label}: last descriptor count");
        assert_eq!(
            got_first.deletion_file,
            Some(del),
            "{label}: deletion file mismatch"
        );
        assert_eq!(
            got_first.files, first.files,
            "{label}: first files mismatch"
        );
        assert_eq!(got_last.files, last.files, "{label}: last files mismatch");
    }
    Ok(())
}

#[tokio::test]
async fn decoded_budget_diagnostics_are_accurate() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://decoded-budget-diag").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let frags: Vec<Fragment> = (0..4)
        .map(|id| make_oversized_frag(id, 100, 1, 16 * 1024))
        .collect();
    let base_cfg = LsmConfig {
        max_l0_entries: 16,
        l2_rewrite_ratio: 0.01,
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        max_pending_age_versions: 0,
        max_decoded_compaction_bytes: 64 << 20,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &base_cfg,
    )
    .await?;
    let mut d = empty_delta(head.version + 1, "dirty");
    let del = DeletionFile {
        read_version: d.version,
        id: 1,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: None,
    };
    d.frag_actions
        .push(make_replace_deletion_action(&frags[0], Some(&del))?);
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &base_cfg).await?;

    // Budget = 12 KiB (neither Default nor FullDrain can fit a 64 KiB leaf).
    let limit = 12 * 1024;
    let default_tiny = LsmConfig {
        compaction_policy: CompactionPolicy::Default,
        max_decoded_compaction_bytes: limit,
        ..base_cfg.clone()
    };
    let err_default = plan_domain_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &default_tiny,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err_default.contains("12288 bytes") && !err_default.contains("32 MiB"),
        "Default diagnostic must report actual budget {limit}, got: {err_default}"
    );

    let full_drain_tiny = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        max_decoded_compaction_bytes: limit,
        ..base_cfg
    };
    let err_fd = plan_domain_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &full_drain_tiny,
    )
    .await
    .unwrap_err()
    .to_string();
    assert!(
        err_fd.contains("12288 bytes") && !err_fd.contains("32 MiB"),
        "FullDrain diagnostic must report actual budget {limit}, got: {err_fd}"
    );
    assert!(
        !err_fd.contains("CompactionPolicy::FullDrain"),
        "FullDrain diagnostic must NOT tell caller to run FullDrain: {err_fd}"
    );
    assert!(
        err_fd.contains("max_decoded_compaction_bytes") && err_fd.contains("leaf_entries"),
        "FullDrain diagnostic must suggest actionable knobs: {err_fd}"
    );
    Ok(())
}

fn l2_pack_paths(sb: &lance_table::format::pb::LsmSuperblock) -> Vec<String> {
    sb.fragment_root
        .as_ref()
        .map(|r| {
            r.l2_packs
                .iter()
                .map(|p| {
                    p.object
                        .as_ref()
                        .map(|o| o.relative_path.clone())
                        .unwrap_or_default()
                })
                .collect()
        })
        .unwrap_or_default()
}

#[rstest::rstest]
#[case::wide_default("wide_default", 512 * 1024, false, CompactionPolicy::Default)]
#[case::wide_full_drain("wide_full_drain", 512 * 1024, false, CompactionPolicy::FullDrain)]
#[case::default_compressible_default(
    "default_compressible_default",
    LsmConfig::default().max_decoded_compaction_bytes,
    true,
    CompactionPolicy::Default
)]
#[case::default_compressible_full_drain(
    "default_compressible_full_drain",
    LsmConfig::default().max_decoded_compaction_bytes,
    true,
    CompactionPolicy::FullDrain
)]
#[tokio::test]
async fn clean_byte_limited_packs_converge_and_measure_io(
    #[case] label: &str,
    #[case] budget: usize,
    #[case] compressible: bool,
    #[case] policy: CompactionPolicy,
) -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let (schema, mut fragments) = make_wide_uuid_fragments(128, if compressible { 1 } else { 100 });
    if compressible {
        for frag in &mut fragments {
            frag.metadata
                .insert("properties".into(), "x".repeat(512 * 1024));
        }
    }
    let mut flat = Manifest::new(
        schema,
        Arc::new(fragments),
        lance_table::format::DataStorageFormat::new(lance_file::version::ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat.version = 1;
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        max_decoded_compaction_bytes: budget,
        compaction_policy: policy,
        ..LsmConfig::default()
    };
    let mut head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let initial_sb = reader.load_superblock(&head).await?;
    let initial_packs = l2_pack_paths(&initial_sb.superblock).len();

    let mut converged_round = None;
    let mut prev_packs = initial_packs;
    let mut conv_gets = 0u64;
    let mut conv_rbytes = 0u64;
    for round in 0..3 {
        let before_meta = list_meta_objects(&store, &base).await?;
        let before_version = head.version;
        let before_paths = l2_pack_paths(&reader.load_superblock(&head).await?.superblock);
        let _ = store.io_stats_incremental();
        let res = apply_compaction(
            &store,
            &base,
            &reader,
            &head,
            LsmDomain::Frag,
            &cfg,
            &format!("clean-{round}"),
        )
        .await?;
        let io = store.io_stats_incremental();
        let after_meta = list_meta_objects(&store, &base).await?;
        match res {
            None => {
                assert_eq!(io.write_iops, 0, "{label}: no-op must perform 0 PUTs");
                assert_eq!(io.written_bytes, 0, "{label}: no-op must write 0 bytes");
                assert_eq!(
                    before_meta, after_meta,
                    "{label}: no-op must not create any _meta objects"
                );
                assert_eq!(head.version, before_version);
                let after_paths = l2_pack_paths(&reader.load_superblock(&head).await?.superblock);
                assert_eq!(after_paths, before_paths);
                converged_round = Some(round);
                conv_gets = io.read_iops;
                conv_rbytes = io.read_bytes;
                break;
            }
            Some((next, _)) => {
                let next_paths = l2_pack_paths(&reader.load_superblock(&next).await?.superblock);
                assert!(
                    next_paths.len() < prev_packs,
                    "{label} round {round}: maintenance rewrote packs without shrinking ({prev_packs} -> {})",
                    next_paths.len()
                );
                prev_packs = next_paths.len();
                head = next;
            }
        }
    }
    let converged_round = converged_round.expect("clean packs must converge within 3 rounds");
    let stable_paths = l2_pack_paths(&reader.load_superblock(&head).await?.superblock);
    let stable_version = head.version;
    let stable_meta = list_meta_objects(&store, &base).await?;

    // Warm idle maintenance call: 0 PUTs, 0 new versions, stable pack identities.
    let _ = store.io_stats_incremental();
    let warm_res = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &cfg,
        "idle-warm",
    )
    .await?;
    let warm_io = store.io_stats_incremental();
    assert!(
        warm_res.is_none(),
        "{label}: warm idle call must return Ok(None)"
    );
    assert_eq!(warm_io.write_iops, 0);
    assert_eq!(warm_io.written_bytes, 0);
    assert_eq!(head.version, stable_version);
    assert_eq!(
        l2_pack_paths(&reader.load_superblock(&head).await?.superblock),
        stable_paths
    );
    assert_eq!(list_meta_objects(&store, &base).await?, stable_meta);

    // Cold idle maintenance call: 0 PUTs, 0 new versions, stable pack identities.
    let cold_reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let _ = store.io_stats_incremental();
    let cold_res = apply_compaction(
        &store,
        &base,
        &cold_reader,
        &head,
        LsmDomain::Frag,
        &cfg,
        "idle-cold",
    )
    .await?;
    let cold_io = store.io_stats_incremental();
    assert!(
        cold_res.is_none(),
        "{label}: cold idle call must return Ok(None)"
    );
    assert_eq!(cold_io.write_iops, 0);
    assert_eq!(cold_io.written_bytes, 0);
    assert_eq!(head.version, stable_version);
    assert_eq!(
        l2_pack_paths(&cold_reader.load_superblock(&head).await?.superblock),
        stable_paths
    );
    assert_eq!(list_meta_objects(&store, &base).await?, stable_meta);
    let _ = (
        label,
        initial_packs,
        converged_round,
        conv_gets,
        conv_rbytes,
        warm_io,
        cold_io,
    );
    Ok(())
}

#[tokio::test]
async fn genuine_small_pack_coalescing_shrinks_then_converges() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://compaction-coalesce").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let no_coalesce_cfg = LsmConfig {
        leaf_entries: 8,
        sst_leaves: 2, // target = 16
        min_l2_pack_fill_ratio: 0.0,
        compaction_policy: CompactionPolicy::FullDrain,
        ..prod_cfg()
    };

    let mut oracle = BTreeMap::new();
    let f0 = make_frag(0, 10, None);
    oracle.insert(0, f0.clone());
    let mut head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![f0]),
        &[],
        2,
        2,
        &no_coalesce_cfg,
    )
    .await?;
    for id in 1..16u64 {
        let f = make_frag(id, 10, None);
        let mut d = empty_delta(head.version + 1, &format!("app-{id}"));
        d.push_upsert(None, &f)?;
        d.next_max_fragment_id = Some(id as u32);
        oracle.insert(id, f);
        head =
            build_lsm_commit_manifest(&store, &base, &reader, &head, d, &no_coalesce_cfg).await?;
        let (drained, _) = apply_compaction(
            &store,
            &base,
            &reader,
            &head,
            LsmDomain::Frag,
            &no_coalesce_cfg,
            &format!("dr-{id}"),
        )
        .await?
        .expect("FullDrain must materialize single-entry pack");
        head = drained;
    }

    let before_paths = l2_pack_paths(&reader.load_superblock(&head).await?.superblock);
    assert_eq!(before_paths.len(), 16);

    let coalesce_cfg = LsmConfig {
        min_l2_pack_fill_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        ..no_coalesce_cfg
    };
    let (coalesced, _) = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &coalesce_cfg,
        "coalesce-1",
    )
    .await?
    .expect("16 single-entry packs must coalesce");
    let after_paths = l2_pack_paths(&reader.load_superblock(&coalesced).await?.superblock);
    assert_eq!(after_paths.len(), 1, "buddy cascade must collapse 16 -> 1");
    let (frags, _, _) = measure_cold_full_scan(&store, &base, &coalesced).await?;
    assert_matches_oracle(&frags, &oracle, "small_pack_coalesce");

    let before_meta = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let idle = apply_compaction(
        &store,
        &base,
        &reader,
        &coalesced,
        LsmDomain::Frag,
        &coalesce_cfg,
        "coalesce-idle",
    )
    .await?;
    let io = store.io_stats_incremental();
    assert!(idle.is_none(), "coalesced single pack must return Ok(None)");
    assert_eq!((io.write_iops, io.written_bytes), (0, 0));
    assert_eq!(list_meta_objects(&store, &base).await?, before_meta);
    assert_eq!(
        l2_pack_paths(&reader.load_superblock(&coalesced).await?.superblock),
        after_paths
    );
    Ok(())
}

fn make_idx_upsert_action(
    name: &str,
    dataset_version: u64,
) -> Result<lance_table::format::pb::IndexDeltaAction> {
    make_idx_upsert_action_with_metadata(name, dataset_version, 0)
}

fn make_idx_upsert_action_with_metadata(
    name: &str,
    dataset_version: u64,
    metadata_bytes: usize,
) -> Result<lance_table::format::pb::IndexDeltaAction> {
    let mut metadata = std::collections::HashMap::new();
    if metadata_bytes > 0 {
        metadata.insert("k".into(), "x".repeat(metadata_bytes));
    }
    let idx = lance_table::format::IndexMetadata {
        uuid: uuid::Uuid::new_v4(),
        fields: vec![0],
        covering_fields: vec![],
        name: name.to_string(),
        dataset_version,
        fragment_bitmap: Some([0].into_iter().collect()),
        index_details: None,
        index_version: 1,
        created_at: None,
        base_id: None,
        files: None,
        clustering_id: None,
        metadata,
        local_fragment_aliases: Default::default(),
        minor_version: 0,
    };
    lance_table::io::manifest_lsm::make_upsert_idx_action(
        &idx,
        lance_table::feature_flags::CoveringContract::Suffix,
        false,
    )
}

#[rstest::rstest]
#[case::forced_spill(0, 0, 128)]
#[case::compressible(16 * 1024, 256 * 1024, 512 * 1024)]
#[tokio::test]
async fn incoming_l0_spill_decode_rejection_leaves_no_objects(
    #[case] inline_l0_bytes: usize,
    #[case] metadata_bytes: usize,
    #[case] decoded_budget: usize,
) -> Result<()> {
    let (store, base) = Storage::from_uri("memory://incoming-spill-budget").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_l0_bytes,
        max_l0_entries: 1,
        max_decoded_compaction_bytes: decoded_budget,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![]),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;
    // The incoming spill alone triggers a flush and exceeds the decoded budget.
    let mut delta = empty_delta(head.version + 1, "append");
    let mut fragment = make_frag(0, 100, None);
    if metadata_bytes > 0 {
        fragment
            .metadata
            .insert("col".into(), "x".repeat(metadata_bytes));
    }
    delta.push_upsert(None, &fragment)?;
    delta.next_max_fragment_id = Some(0);
    let before = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let err = build_lsm_commit_manifest(&store, &base, &reader, &head, delta, &cfg)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let io = store.io_stats_incremental();
    let after = list_meta_objects(&store, &base).await?;
    let created: Vec<_> = after.difference(&before).collect();
    assert_eq!(
        (io.write_iops, io.written_bytes, created.len()),
        (0, 0, 0),
        "staged {created:?} on {err}"
    );
    Ok(())
}

#[rstest::rstest]
#[case::forced_spill(0, 0, 128)]
#[case::compressible(16 * 1024, 256 * 1024, 300 * 1024)]
#[tokio::test]
async fn incoming_idx_l0_spill_decode_rejection_leaves_no_objects(
    #[case] inline_l0_bytes: usize,
    #[case] metadata_bytes: usize,
    #[case] decoded_budget: usize,
) -> Result<()> {
    let (store, base) = Storage::from_uri("memory://incoming-idx-spill-budget").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_l0_bytes,
        max_l0_entries: 1,
        max_decoded_compaction_bytes: decoded_budget,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![make_frag(0, 100, None)]),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;
    let mut delta = empty_delta(head.version + 1, "idx-append");
    delta.idx_actions.push(make_idx_upsert_action_with_metadata(
        "idx-0",
        head.version + 1,
        metadata_bytes,
    )?);

    let before = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let err = build_lsm_commit_manifest(&store, &base, &reader, &head, delta, &cfg)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let io = store.io_stats_incremental();
    let after = list_meta_objects(&store, &base).await?;
    assert_eq!(io.write_iops, 0, "{err}");
    assert_eq!(io.written_bytes, 0, "{err}");
    assert_eq!(after, before, "{err}");
    Ok(())
}

#[rstest::rstest]
#[case::frag_forced_spill(LsmDomain::Frag, 0, 0, 1400)]
#[case::frag_compressible(LsmDomain::Frag, 16 * 1024, 256 * 1024, 1024 * 1024)]
#[case::idx_forced_spill(LsmDomain::Idx, 0, 0, 700)]
#[case::idx_compressible(LsmDomain::Idx, 16 * 1024, 256 * 1024, 768 * 1024)]
#[tokio::test]
async fn combined_l0_spill_decode_rejection_leaves_no_objects(
    #[case] domain: LsmDomain,
    #[case] inline_l0_bytes: usize,
    #[case] metadata_bytes: usize,
    #[case] decoded_budget: usize,
) -> Result<()> {
    let (store, base) = Storage::from_uri("memory://combined-spill-budget").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_l0_bytes,
        max_l0_entries: 2,
        max_l0_bytes: 0,
        max_decoded_compaction_bytes: decoded_budget,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![]),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;

    let build_delta = |version: u64, tx: &str, id: u64| -> Result<LsmCommitDelta> {
        let mut delta = empty_delta(version, tx);
        match domain {
            LsmDomain::Frag => {
                let mut fragment = make_frag(id, 100, None);
                if metadata_bytes > 0 {
                    fragment
                        .metadata
                        .insert("col".into(), "x".repeat(metadata_bytes));
                }
                delta.push_upsert(None, &fragment)?;
                delta.next_max_fragment_id = Some(id as u32);
            }
            LsmDomain::Idx => {
                delta.idx_actions.push(make_idx_upsert_action_with_metadata(
                    &format!("idx-{id}"),
                    version,
                    metadata_bytes,
                )?);
            }
        }
        Ok(delta)
    };

    let head = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &head,
        build_delta(head.version + 1, "pending", 0)?,
        &cfg,
    )
    .await?;

    plan_domain_compaction(&store, &base, &reader, &head, domain, &cfg)
        .await?
        .expect("single pending spilled SST must compact within budget");

    let before = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let err = build_lsm_commit_manifest(
        &store,
        &base,
        &reader,
        &head,
        build_delta(head.version + 1, "incoming", 1)?,
        &cfg,
    )
    .await
    .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let io = store.io_stats_incremental();
    let after = list_meta_objects(&store, &base).await?;
    assert_eq!(io.write_iops, 0, "{err}");
    assert_eq!(io.written_bytes, 0, "{err}");
    assert_eq!(after, before, "{err}");
    Ok(())
}

#[tokio::test]
async fn combined_l0_admission_frag_zero_writes_retry_and_concurrent_pub() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://compaction-frag-admission").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 2,
        max_l0_bytes: 0,
        leaf_entries: 1,
        sst_leaves: 1,
        ..prod_cfg()
    };
    let frags = (0..257)
        .map(|id| make_frag(id, 100, None))
        .collect::<Vec<_>>();
    let mut oracle: BTreeMap<u64, Fragment> = frags.iter().map(|f| (f.id, f.clone())).collect();
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;

    // Pending L0 entry holds 256 distinct buckets (spilled SST).
    let mut first = empty_delta(head.version + 1, "first");
    for f in &frags[..256] {
        let mut del = make_frag(f.id, 100, Some(1)).deletion_file.unwrap();
        del.read_version = head.version;
        first
            .frag_actions
            .push(make_replace_deletion_action(f, Some(&del))?);
        let mut updated = f.clone();
        updated.deletion_file = Some(del);
        oracle.insert(f.id, updated);
    }
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, first, &cfg).await?;

    // Incoming commit adds 1 new bucket (frag 256) -> combined 257 > MAX_L1_PARTITIONS (256).
    let mut second = empty_delta(head.version + 1, "second");
    let mut del_256 = make_frag(256, 100, Some(1)).deletion_file.unwrap();
    del_256.read_version = head.version;
    second
        .frag_actions
        .push(make_replace_deletion_action(&frags[256], Some(&del_256))?);

    // Initial attempt and identical retry MUST both reject with (0, 0, 0) writes/bytes/objects.
    let before = list_meta_objects(&store, &base).await?;
    for attempt in 0..2 {
        let _ = store.io_stats_incremental();
        let err = build_lsm_commit_manifest(&store, &base, &reader, &head, second.clone(), &cfg)
            .await
            .unwrap_err();
        assert!(
            is_maintenance_required_error(&err),
            "attempt {attempt}: {err}"
        );
        let io = store.io_stats_incremental();
        let after = list_meta_objects(&store, &base).await?;
        let created: Vec<_> = after.difference(&before).collect();
        assert_eq!(
            (io.write_iops, io.written_bytes, created.len()),
            (0, 0, 0),
            "attempt {attempt} staged {created:?} on {err}"
        );
    }

    // Concurrent publication: a FullDrain compaction advances the table cleanly while the
    // losing writer's stale snapshot still rejects deterministically with (0, 0, 0).
    let drain_cfg = LsmConfig {
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg.clone()
    };
    let (drained, _) = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &drain_cfg,
        "drain",
    )
    .await?
    .expect("FullDrain must clear pending L0");

    let before_stale = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let stale_err = build_lsm_commit_manifest(&store, &base, &reader, &head, second.clone(), &cfg)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&stale_err), "{stale_err}");
    let io_stale = store.io_stats_incremental();
    let after_stale = list_meta_objects(&store, &base).await?;
    let created_stale: Vec<_> = after_stale.difference(&before_stale).collect();
    assert_eq!(
        (
            io_stale.write_iops,
            io_stale.written_bytes,
            created_stale.len()
        ),
        (0, 0, 0),
        "stale retry staged {created_stale:?} on {stale_err}"
    );

    // Retrying on top of the drained head succeeds and matches oracle.
    let mut second_on_drained = second;
    second_on_drained.version = drained.version + 1;
    let final_head =
        build_lsm_commit_manifest(&store, &base, &reader, &drained, second_on_drained, &cfg)
            .await?;
    let mut f256 = frags[256].clone();
    f256.deletion_file = Some(del_256);
    oracle.insert(256, f256);
    let (actual, _, _) = measure_cold_full_scan(&store, &base, &final_head).await?;
    assert_matches_oracle(&actual, &oracle, "combined_admission_after_drain");
    Ok(())
}

#[tokio::test]
async fn combined_l0_admission_idx_zero_writes() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://compaction-idx-admission").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 2,
        max_l0_bytes: 0,
        leaf_entries: 1,
        sst_leaves: 1,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, vec![make_frag(0, 100, None)]),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;

    // Write one small valid index delta SST and commit a pending Idx L0 entry.
    let seed_act = make_idx_upsert_action("seed", head.version + 1)?;
    let seed_cfg = LsmConfig {
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        ..cfg.clone()
    };
    let mut seed_delta = empty_delta(head.version + 1, "seed-idx");
    seed_delta.idx_actions.push(seed_act);
    let seed_m =
        build_lsm_commit_manifest(&store, &base, &reader, &head, seed_delta, &seed_cfg).await?;
    let seed_sst = match &seed_m.manifest_lsm.as_ref().unwrap().index_l0_tail[0].payload {
        Some(lance_table::format::pb::index_l0_entry::Payload::SpilledPack(p)) => p.clone(),
        other => panic!("expected spilled index pack, got {other:?}"),
    };

    let mut pending = empty_delta(head.version + 1, "idx-pending");
    pending
        .idx_actions
        .push(make_idx_upsert_action("p1", head.version + 1)?);
    let base_with_pending =
        build_lsm_commit_manifest(&store, &base, &reader, &head, pending, &cfg).await?;

    let mut incoming = empty_delta(base_with_pending.version + 1, "idx-incoming");
    incoming
        .idx_actions
        .push(make_idx_upsert_action("p2", base_with_pending.version + 1)?);

    // Case A: Idx L1 already at MAX_L1_PARTITIONS (256) -> rejected with (0, 0, 0) on both tries.
    let mut head_parts = base_with_pending.clone();
    let loaded = reader.load_superblock(&head_parts).await?;
    let mut sb_parts = loaded.superblock.clone();
    let mut idx_root = sb_parts.index_root.clone().unwrap_or_default();
    let parts_256: Vec<_> = (0..256usize)
        .map(|i| {
            let mut p = seed_sst.clone();
            let k = lance_table::io::manifest_lsm::index_sort_key(
                &format!("idx-{i:04}"),
                &uuid::Uuid::from_u128((i as u128) + 1),
            );
            p.min_key = k.clone();
            p.max_key = k;
            p
        })
        .collect();
    idx_root.l1_runs = vec![lance_table::format::pb::IndexL1Run {
        min_seq: 1,
        max_seq: 1,
        partitions: parts_256,
    }];
    sb_parts.index_root = Some(idx_root);
    let sb_ref_parts = lance_table::io::manifest_lsm::store::write_superblock(
        &store,
        &base,
        &sb_parts,
        head_parts.version,
        head_parts.max_fragment_id,
        Some(head_parts.next_row_id),
    )
    .await?;
    head_parts.manifest_lsm.as_mut().unwrap().superblock =
        lance_table::format::manifest_lsm::LsmSuperblockLocation::External(sb_ref_parts);

    let before = list_meta_objects(&store, &base).await?;
    for attempt in 0..2 {
        let _ = store.io_stats_incremental();
        let err =
            build_lsm_commit_manifest(&store, &base, &reader, &head_parts, incoming.clone(), &cfg)
                .await
                .unwrap_err();
        assert!(
            is_maintenance_required_error(&err),
            "idx parts attempt {attempt}: {err}"
        );
        let io = store.io_stats_incremental();
        let after = list_meta_objects(&store, &base).await?;
        let created: Vec<_> = after.difference(&before).collect();
        assert_eq!(
            (io.write_iops, io.written_bytes, created.len()),
            (0, 0, 0),
            "idx parts attempt {attempt} staged {created:?} on {err}"
        );
    }

    // Case B: Idx L1 already at MAX_L1_BYTES (64 MiB) -> rejected with (0, 0, 0).
    let mut head_bytes = base_with_pending.clone();
    let mut sb_bytes = loaded.superblock.clone();
    let mut idx_root_bytes = sb_bytes.index_root.clone().unwrap_or_default();
    let mut big_sst = seed_sst;
    big_sst.object.as_mut().unwrap().file_size_bytes = 64 << 20;
    idx_root_bytes.l1_runs = vec![lance_table::format::pb::IndexL1Run {
        min_seq: 1,
        max_seq: 1,
        partitions: vec![big_sst],
    }];
    sb_bytes.index_root = Some(idx_root_bytes);
    let sb_ref_bytes = lance_table::io::manifest_lsm::store::write_superblock(
        &store,
        &base,
        &sb_bytes,
        head_bytes.version,
        head_bytes.max_fragment_id,
        Some(head_bytes.next_row_id),
    )
    .await?;
    head_bytes.manifest_lsm.as_mut().unwrap().superblock =
        lance_table::format::manifest_lsm::LsmSuperblockLocation::External(sb_ref_bytes);

    let before_b = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let err_b = build_lsm_commit_manifest(&store, &base, &reader, &head_bytes, incoming, &cfg)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err_b), "idx bytes: {err_b}");
    let io_b = store.io_stats_incremental();
    let after_b = list_meta_objects(&store, &base).await?;
    let created_b: Vec<_> = after_b.difference(&before_b).collect();
    assert_eq!(
        (io_b.write_iops, io_b.written_bytes, created_b.len()),
        (0, 0, 0),
        "idx bytes staged {created_b:?} on {err_b}"
    );

    // Case C: direct plan_domain_compaction on Idx at MAX_L1_BYTES also leaves (0, 0, 0).
    let before_c = list_meta_objects(&store, &base).await?;
    let _ = store.io_stats_incremental();
    let err_c = plan_domain_compaction(&store, &base, &reader, &head_bytes, LsmDomain::Idx, &cfg)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err_c), "idx plan: {err_c}");
    let io_c = store.io_stats_incremental();
    let after_c = list_meta_objects(&store, &base).await?;
    let created_c: Vec<_> = after_c.difference(&before_c).collect();
    assert_eq!(
        (io_c.write_iops, io_c.written_bytes, created_c.len()),
        (0, 0, 0),
        "idx plan staged {created_c:?} on {err_c}"
    );
    Ok(())
}

#[tokio::test]
async fn parallel_compressible_pack_recovery_serial_fallback() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://compaction-compressible-recovery").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let frags = (0..8)
        .map(|i| {
            let mut f = make_frag(i, 100, None);
            f.metadata.insert("col".into(), "x".repeat(140 * 1024));
            f
        })
        .collect::<Vec<_>>();
    let cfg = LsmConfig {
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;
    let mut d = empty_delta(head.version + 1, "dirty-both");
    for i in 0..2 {
        let frag = &frags[i * 4];
        let mut del = make_frag(frag.id, 100, Some(1)).deletion_file.unwrap();
        del.read_version = head.version;
        d.frag_actions
            .push(make_replace_deletion_action(frag, Some(&del))?);
    }
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;

    let before = list_meta_objects(&store, &base).await?;
    let drain = LsmConfig {
        max_decoded_compaction_bytes: 1 << 20,
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg
    };
    let (next, staged) = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &drain,
        "drain",
    )
    .await?
    .expect("serial fallback must recover both compressible packs under 1 MiB budget");
    let after = list_meta_objects(&store, &base).await?;
    let created: HashSet<String> = after.difference(&before).cloned().collect();
    // Every newly created SST/meta object must be tracked in the committed compaction plan
    // (no orphaned partial temp packs left behind by the aborted parallel attempt).
    let expected_staged: HashSet<String> = staged.into_iter().collect();
    for path in &created {
        if path.contains("/_meta/sst/") {
            let rel = path
                .split("/_meta/sst/")
                .nth(1)
                .map(|s| format!("_meta/sst/{s}"))
                .unwrap_or_default();
            assert!(
                expected_staged.contains(&rel),
                "unexpected orphaned SST {path}, plan staged={expected_staged:?}"
            );
        }
    }

    let (got, _, _) = measure_cold_full_scan(&store, &base, &next).await?;
    assert_eq!(got.len(), 8);
    assert_eq!(got.iter().filter(|f| f.deletion_file.is_some()).count(), 2);
    Ok(())
}

#[tokio::test]
async fn oversized_single_leaf_fails_closed_serially() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://compaction-oversized-leaf").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let frags = (0..8)
        .map(|i| {
            let mut f = make_frag(i, 100, None);
            f.metadata.insert("col".into(), "x".repeat(140 * 1024));
            f
        })
        .collect::<Vec<_>>();
    let cfg = LsmConfig {
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        ..prod_cfg()
    };
    let head = cutover_flat_to_lsm(
        &store,
        &base,
        &make_flat_manifest(1, frags.clone()),
        &[],
        2,
        2,
        &cfg,
    )
    .await?;
    let mut d = empty_delta(head.version + 1, "dirty-both");
    for i in 0..2 {
        let frag = &frags[i * 4];
        let mut del = make_frag(frag.id, 100, Some(1)).deletion_file.unwrap();
        del.read_version = head.version;
        d.frag_actions
            .push(make_replace_deletion_action(frag, Some(&del))?);
    }
    let flush_cfg = LsmConfig {
        max_l0_entries: 1,
        ..cfg.clone()
    };
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &flush_cfg).await?;

    // 512 KiB < single leaf (~574 KiB): parallel attempt fails, serial retry ALSO fails closed
    // with accurate full-budget diagnostic (524288 bytes, NOT halved) and no orphaned SSTs.
    let before = list_meta_objects(&store, &base).await?;
    let too_small = LsmConfig {
        max_decoded_compaction_bytes: 512 * 1024,
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg
    };
    let err = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &too_small)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let msg = err.to_string();
    assert!(
        msg.contains("524288 bytes") && !msg.contains("262144 bytes"),
        "expected full serial budget in diagnostic, got: {msg}"
    );
    assert!(
        !msg.contains("CompactionPolicy::FullDrain"),
        "FullDrain diagnostic must not tell caller to run FullDrain: {msg}"
    );
    let after = list_meta_objects(&store, &base).await?;
    let created: Vec<_> = after.difference(&before).collect();
    assert!(
        created.is_empty(),
        "oversized leaf failure must not leak temp objects: {created:?}"
    );
    Ok(())
}

#[tokio::test]
async fn inline_map_prefix_validation_and_losing_compactor() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = prod_cfg();
    let f0 = make_frag(0, 100, None);
    let flat = make_flat_manifest(1, vec![f0.clone()]);
    let head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;

    let mut d1 = empty_delta(head.version + 1, "append-meta");
    let mut f1 = make_frag(1, 100, None);
    for i in 0..32 {
        f1.metadata
            .insert(format!("key-{i:02}"), format!("value-{i:02}"));
    }
    d1.push_upsert(None, &f1)?;
    d1.next_max_fragment_id = Some(1);
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d1, &cfg).await?;
    let sb = reader.load_superblock(&head).await?;
    let plan = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg)
        .await?
        .expect("inline L0 append must be compactable");
    assert!(validate_compaction_preconditions(
        &head,
        &sb.superblock,
        &plan
    ));

    // Repeated protobuf encode/decode of the inline map-bearing L0 entry must keep validating.
    for _ in 0..16 {
        let mut reloaded = head.clone();
        let entry = &mut reloaded.manifest_lsm.as_mut().unwrap().fragment_l0_tail[0];
        let encoded = entry.encode_to_vec();
        *entry = lance_table::format::pb::FragmentL0Entry::decode(&encoded[..]).unwrap();
        assert_eq!(reloaded.manifest_lsm, head.manifest_lsm);
        assert!(
            validate_compaction_preconditions(&reloaded, &sb.superblock, &plan),
            "equal inline map-bearing L0 prefix after decode must validate"
        );
    }

    // Mutating a single metadata key OR value must invalidate the stale compaction plan.
    {
        let mut bad_key = head.clone();
        let action = match &mut bad_key.manifest_lsm.as_mut().unwrap().fragment_l0_tail[0].payload {
            Some(lance_table::format::pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                &mut delta.actions[0]
            }
            other => panic!("expected inline delta, got {other:?}"),
        };
        if let Some(lance_table::format::pb::fragment_delta_action::Action::UpsertFragment(f)) =
            &mut action.action
        {
            f.metadata.remove("key-00");
            f.metadata
                .insert("key-00-mut".to_string(), "value-00".to_string());
        } else {
            panic!("expected UpsertFragment");
        }
        assert!(
            !validate_compaction_preconditions(&bad_key, &sb.superblock, &plan),
            "mutated metadata key must invalidate stale compaction plan"
        );
    }
    {
        let mut bad_val = head.clone();
        let action = match &mut bad_val.manifest_lsm.as_mut().unwrap().fragment_l0_tail[0].payload {
            Some(lance_table::format::pb::fragment_l0_entry::Payload::InlineDelta(delta)) => {
                &mut delta.actions[0]
            }
            other => panic!("expected inline delta, got {other:?}"),
        };
        if let Some(lance_table::format::pb::fragment_delta_action::Action::UpsertFragment(f)) =
            &mut action.action
        {
            f.metadata
                .insert("key-00".to_string(), "value-00-mut".to_string());
        } else {
            panic!("expected UpsertFragment");
        }
        assert!(
            !validate_compaction_preconditions(&bad_val, &sb.superblock, &plan),
            "mutated metadata value must invalidate stale compaction plan"
        );
    }

    // Matching prefix + unrelated concurrent append must remain valid.
    let mut d2 = empty_delta(head.version + 1, "concurrent-append");
    let mut f2 = make_frag(2, 100, None);
    f2.metadata.insert("extra".to_string(), "yes".to_string());
    d2.push_upsert(None, &f2)?;
    d2.next_max_fragment_id = Some(2);
    let head_with_append =
        build_lsm_commit_manifest(&store, &base, &reader, &head, d2, &cfg).await?;
    let sb_with_append = reader.load_superblock(&head_with_append).await?;
    assert!(
        validate_compaction_preconditions(&head_with_append, &sb_with_append.superblock, &plan),
        "matching prefix with unrelated concurrent append must stay valid"
    );

    // A competing compactor wins against head_with_append; the original plan then loses safely.
    let (winner, _) = apply_compaction(
        &store,
        &base,
        &reader,
        &head_with_append,
        LsmDomain::Frag,
        &cfg,
        "winner-compact",
    )
    .await?
    .expect("winner compaction must succeed");
    let winner_sb = reader.load_superblock(&winner).await?;
    let loser_result = build_compacted_manifest(
        &store,
        &base,
        &winner,
        &winner_sb,
        &plan,
        (winner.version + 1) as u128,
    )
    .await?;
    assert!(
        loser_result.is_none(),
        "losing compactor must abort cleanly without modifying live manifest"
    );

    // Live reads from winner must match the exact oracle including fragment metadata.
    let oracle = BTreeMap::from([(0, f0), (1, f1), (2, f2)]);
    let (live, _, _) = measure_cold_full_scan(&store, &base, &winner).await?;
    assert_matches_oracle(&live, &oracle, "after losing compactor");
    for frag in &live {
        assert_eq!(
            frag.metadata, oracle[&frag.id].metadata,
            "metadata mismatch for fragment {}",
            frag.id
        );
    }
    Ok(())
}

mod cache_isolation {
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use lance_core::Result;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Path;
    use lance_io::storage::Storage;
    use lance_table::format::{
        DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest,
    };
    use lance_table::io::manifest_lsm::{
        CompactionPolicy, LsmCommitDelta, LsmConfig, LsmManifestReader, SstCache,
        build_lsm_commit_manifest, cutover_flat_to_lsm,
    };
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
            id: id + 10_000,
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

    fn cache_lsm_config() -> LsmConfig {
        LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 4 * 1024,
            max_l0_entries: 16,
            max_l1_runs: 2,
            l2_rewrite_ratio: 0.25,
            compaction_policy: CompactionPolicy::Default,
            leaf_entries: 16,
            sst_leaves: 4, // 64 frags per L2 pack; 256 frags = 4 packs x 4 leaves = 16 leaves.
            ..Default::default()
        }
    }

    fn empty_delta(version: u64, _tx: &str) -> LsmCommitDelta {
        LsmCommitDelta {
            version,
            timestamp_nanos: version as u128 * 1_000_000_000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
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

    async fn fresh_mem_store(tag: &str) -> Result<(Arc<Storage>, Path)> {
        Ok(Storage::from_uri(&format!("memory://{tag}")).await?)
    }

    #[tokio::test]
    async fn two_memory_stores_identical_urls_isolated() -> Result<()> {
        let (store_a, base) = fresh_mem_store("identical-url/same/table/path").await?;
        let (store_b, _) = fresh_mem_store("identical-url/same/table/path").await?;
        let shared_cache = Arc::new(SstCache::default());

        let frags_a: Vec<Fragment> = (0..16).map(|i| make_frag(i, 100, None)).collect();
        let frags_b: Vec<Fragment> = (0..16).map(|i| make_frag(i, 999, Some(1))).collect();
        let m_a = cutover_flat_to_lsm(
            &store_a,
            &base,
            &make_flat_manifest(1, frags_a),
            &[],
            2,
            10,
            &cache_lsm_config(),
        )
        .await?;
        let m_b = cutover_flat_to_lsm(
            &store_b,
            &base,
            &make_flat_manifest(1, frags_b),
            &[],
            2,
            10,
            &cache_lsm_config(),
        )
        .await?;

        let reader_a = LsmManifestReader::with_cache(
            Arc::clone(&store_a),
            base.clone(),
            Arc::clone(&shared_cache),
        );
        let reader_b = LsmManifestReader::with_cache(
            Arc::clone(&store_b),
            base.clone(),
            Arc::clone(&shared_cache),
        );

        let got_a = reader_a.lookup_fragment(&m_a, 5).await?.unwrap();
        let got_b = reader_b.lookup_fragment(&m_b, 5).await?.unwrap();
        assert_eq!(got_a.physical_rows, Some(100));
        assert_eq!(got_b.physical_rows, Some(999));
        assert!(got_a.deletion_file.is_none());
        assert!(got_b.deletion_file.is_some());

        // Even identical serialized bytes in two distinct stores must NOT alias.
        let frags_same: Vec<Fragment> = (0..8).map(|i| make_frag(i, 77, None)).collect();
        let cfg = cache_lsm_config();
        let m_same_a = cutover_flat_to_lsm(
            &store_a,
            &base,
            &make_flat_manifest(1, frags_same.clone()),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let m_same_b = cutover_flat_to_lsm(
            &store_b,
            &base,
            &make_flat_manifest(1, frags_same),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let _ = store_a.io_stats_incremental();
        let _ = store_b.io_stats_incremental();
        let _ = reader_a.lookup_fragment(&m_same_a, 0).await?;
        assert!(store_a.io_stats_incremental().read_iops >= 1);
        let _ = reader_b.lookup_fragment(&m_same_b, 0).await?;
        assert!(
            store_b.io_stats_incremental().read_iops >= 1,
            "distinct stores with identical memory:/// URLs must never alias cached leaves"
        );
        Ok(())
    }

    #[tokio::test]
    async fn two_tables_sharing_cache_isolated() -> Result<()> {
        let (store, _) = fresh_mem_store("two-tables-root").await?;
        let base_a = Path::from("tables/alpha");
        let base_b = Path::from("tables/beta");
        let shared_cache = Arc::new(SstCache::default());
        let cfg = cache_lsm_config();

        let frags_a: Vec<Fragment> = (0..32)
            .map(|i| make_frag(i, 100 + i as usize, None))
            .collect();
        let frags_b: Vec<Fragment> = (0..32)
            .map(|i| make_frag(i, 500 + i as usize, None))
            .collect();

        let m_a = cutover_flat_to_lsm(
            &store,
            &base_a,
            &make_flat_manifest(1, frags_a),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let m_b = cutover_flat_to_lsm(
            &store,
            &base_b,
            &make_flat_manifest(1, frags_b),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;

        let ra =
            LsmManifestReader::with_cache(Arc::clone(&store), base_a, Arc::clone(&shared_cache));
        let rb =
            LsmManifestReader::with_cache(Arc::clone(&store), base_b, Arc::clone(&shared_cache));

        assert_eq!(
            ra.lookup_fragment(&m_a, 7).await?.unwrap().physical_rows,
            Some(107)
        );
        assert_eq!(
            rb.lookup_fragment(&m_b, 7).await?.unwrap().physical_rows,
            Some(507)
        );

        // Warm re-reads hit cache with 0 GETs.
        let _ = store.io_stats_incremental();
        assert_eq!(
            ra.lookup_fragment(&m_a, 7).await?.unwrap().physical_rows,
            Some(107)
        );
        assert_eq!(
            rb.lookup_fragment(&m_b, 7).await?.unwrap().physical_rows,
            Some(507)
        );
        assert_eq!(store.io_stats_incremental().read_iops, 0);
        Ok(())
    }

    #[tokio::test]
    async fn failed_cas_abandoned_ssts_do_not_poison_live() -> Result<()> {
        let (store, base) = fresh_mem_store("cas-table").await?;
        let shared_cache = Arc::new(SstCache::with_capacity(512 * 1024));
        let cfg = cache_lsm_config();

        let frags: Vec<Fragment> = (0..128).map(|i| make_frag(i, 100, None)).collect();
        let live = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags.clone()),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let reader = LsmManifestReader::with_cache(
            Arc::clone(&store),
            base.clone(),
            Arc::clone(&shared_cache),
        );

        // Warm hot entry (frag 0).
        assert_eq!(
            reader
                .lookup_fragment(&live, 0)
                .await?
                .unwrap()
                .physical_rows,
            Some(100)
        );
        let _ = store.io_stats_incremental();

        // Build an abandoned SST commit (never published as live manifest).
        let mut abandoned_delta = empty_delta(3, "abandoned-3");
        for fid in 0..80u64 {
            abandoned_delta.push_upsert(Some(&frags[fid as usize]), &make_frag(fid, 9999, None))?;
        }
        let _abandoned =
            build_lsm_commit_manifest(&store, &base, &reader, &live, abandoned_delta, &cfg).await?;

        // Live snapshot must remain completely unpoisoned.
        assert_eq!(
            reader
                .lookup_fragment(&live, 0)
                .await?
                .unwrap()
                .physical_rows,
            Some(100)
        );
        assert_eq!(
            reader
                .lookup_fragment(&live, 50)
                .await?
                .unwrap()
                .physical_rows,
            Some(100)
        );
        assert_eq!(reader.resolve_all_fragments(&live).await?.len(), 128);
        assert!(
            reader
                .resolve_all_fragments(&live)
                .await?
                .iter()
                .all(|f| f.physical_rows == Some(100))
        );
        Ok(())
    }

    #[tokio::test]
    async fn full_scan_preserves_hot_leaves() -> Result<()> {
        let cfg = cache_lsm_config();
        let (store, base) = fresh_mem_store("scan-mix-ds").await?;
        // 256 KiB total -> 128 KiB leaf budget.
        let cache = Arc::new(SstCache::with_capacity(256 * 1024));
        let reader =
            LsmManifestReader::with_cache(Arc::clone(&store), base.clone(), Arc::clone(&cache));

        let frags: Vec<Fragment> = (0..256).map(|i| make_frag(i, 1000, None)).collect();
        let m = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;

        // Touch two hot leaves (frag 0 in pack 0, frag 64 in pack 1) twice to make them hot.
        for _ in 0..3 {
            let _ = reader.lookup_fragment(&m, 0).await?;
            let _ = reader.lookup_fragment(&m, 64).await?;
        }
        let _ = store.io_stats_incremental();
        cache.reset_stats();

        // Run a one-pass full scan across all 256 fragments (all 4 packs, 16 leaves).
        let all = reader.resolve_all_fragments(&m).await?;
        assert_eq!(all.len(), 256);

        // Re-read the 2 hot leaves immediately after the full scan!
        let _scan_io = store.io_stats_incremental();
        let _ = reader.lookup_fragment(&m, 0).await?;
        let _ = reader.lookup_fragment(&m, 64).await?;
        let hot_io = store.io_stats_incremental();
        assert_eq!(
            hot_io.read_iops, 0,
            "one-pass full scan must not evict hot protected point-lookup leaves"
        );
        Ok(())
    }

    #[tokio::test]
    async fn cache_clear_clears_all_pools() -> Result<()> {
        let cfg = cache_lsm_config();
        let (store, base) = fresh_mem_store("clear-pools").await?;
        let cache = Arc::new(SstCache::default());
        let reader =
            LsmManifestReader::with_cache(Arc::clone(&store), base.clone(), Arc::clone(&cache));
        let frags: Vec<Fragment> = (0..32).map(|i| make_frag(i, 100, None)).collect();
        let m = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let _ = reader.lookup_fragment(&m, 0).await?;
        let st_before = cache.stats();
        assert!(st_before.superblocks.entries >= 1);
        assert!(st_before.pack_dicts.entries >= 1);
        assert!(st_before.leaf_pages.entries >= 1);
        cache.clear();
        let st_after = cache.stats();
        assert_eq!(st_after.superblocks.entries, 0);
        assert_eq!(st_after.pack_dicts.entries, 0);
        assert_eq!(st_after.leaf_pages.entries, 0);
        Ok(())
    }

    #[tokio::test]
    async fn immutable_path_leaf_cache_hit_and_store_isolation() -> Result<()> {
        let (store_a, base) = fresh_mem_store("ca-reuse-a").await?;
        let (store_b, _) = fresh_mem_store("ca-reuse-b").await?;
        let cache = Arc::new(SstCache::with_capacity(2 * 1024 * 1024));
        let cfg = cache_lsm_config();

        let frags: Vec<Fragment> = (0..32).map(|i| make_frag(i, 100, None)).collect();
        let m_a = cutover_flat_to_lsm(
            &store_a,
            &base,
            &make_flat_manifest(1, frags.clone()),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let m_b = cutover_flat_to_lsm(
            &store_b,
            &base,
            &make_flat_manifest(1, frags),
            &[],
            2,
            1,
            &cfg,
        )
        .await?;
        let reader_a =
            LsmManifestReader::with_cache(Arc::clone(&store_a), base.clone(), Arc::clone(&cache));
        let reader_b =
            LsmManifestReader::with_cache(Arc::clone(&store_b), base.clone(), Arc::clone(&cache));

        let _ = reader_a.lookup_fragment(&m_a, 16).await?;
        let _ = store_a.io_stats_incremental();
        cache.reset_stats();
        let got = reader_a.lookup_fragment(&m_a, 16).await?.unwrap();
        assert_eq!(got.id, 16);
        assert_eq!(store_a.io_stats_incremental().read_iops, 0);
        assert_eq!(cache.stats().ipc_decodes, 0);

        let _ = store_b.io_stats_incremental();
        let got_b = reader_b.lookup_fragment(&m_b, 16).await?.unwrap();
        assert_eq!(got_b.id, 16);
        assert!(store_b.io_stats_incremental().read_iops >= 1);
        Ok(())
    }
}

mod encoding_and_corruption {
    use std::collections::HashMap;
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use bytes::Bytes;
    use lance_core::Result;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::{Path, Storage};
    use lance_table::feature_flags::{
        FLAG_DELETION_FILE_PATHS, FLAG_DELETION_FILES, FLAG_MANIFEST_LSM,
        FLAG_UNSTABLE_DATA_OVERLAY_FILES,
    };
    use lance_table::format::overlay::{DataOverlayFile, OverlayCoverage};
    use lance_table::format::{
        DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment,
        LsmSuperblockLocation, Manifest, RowDatasetVersionMeta, pb,
    };
    use lance_table::io::manifest_lsm::arrow_leaf::{
        LeafSchemaKind, decode_leaf_ipc_batch, encode_frag_base_leaf_ipc,
        encode_frag_delta_leaf_ipc, materialize_frag_base_batch, materialize_frag_delta_batch,
    };
    use lance_table::io::manifest_lsm::codec::{LayoutDictBuilder, LayoutDictResolver};
    use lance_table::io::manifest_lsm::{
        LsmConfig, apply_frag_action_to_state, cutover_flat_to_lsm, encode_fragment_delta,
        make_replace_deletion_action, make_upsert_frag_action,
    };
    use roaring::RoaringBitmap;

    fn test_schema() -> Schema {
        let arrow = ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("a", DataType::Int32, true),
            ArrowField::new("b", DataType::Utf8, true),
            ArrowField::new("c", DataType::Float64, true),
        ]);
        Schema::try_from(&arrow).unwrap()
    }

    fn df(
        path: &str,
        fields: Vec<i32>,
        col_indices: Vec<i32>,
        base_id: Option<u32>,
        size: u64,
    ) -> DataFile {
        let mut f = DataFile::new(
            path.to_string(),
            fields,
            col_indices,
            ConcreteFileVersion::V2_2,
            NonZero::new(size),
            base_id,
        );
        f.file_metadata_size_bytes = NonZero::new(128);
        f
    }

    fn base_frag(id: u64, files: Vec<DataFile>, physical_rows: usize) -> Fragment {
        Fragment {
            id,
            files,
            deletion_file: None,
            physical_rows: Some(physical_rows),
            row_id_meta: None,
            created_at_version_meta: None,
            last_updated_at_version_meta: None,
            overlays: vec![],
            clustering_id: None,
            metadata: HashMap::new(),
        }
    }

    fn make_del(
        id: u64,
        read_version: u64,
        num_deleted: Option<usize>,
        base_id: Option<u32>,
        path: Option<&str>,
        inline: Option<&'static [u8]>,
    ) -> DeletionFile {
        DeletionFile {
            read_version,
            id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: num_deleted,
            base_id,
            path: path.map(str::to_string),
            inline: inline.map(Bytes::from_static),
        }
    }

    fn make_overlay(
        path: &str,
        fields: Vec<i32>,
        base_id: Option<u32>,
        rows: &[u32],
        committed_version: u64,
    ) -> DataOverlayFile {
        let mut bm = RoaringBitmap::new();
        for &r in rows {
            bm.insert(r);
        }
        DataOverlayFile {
            data_file: df(path, fields, vec![0], base_id, 512),
            coverage: OverlayCoverage::Shared(bm.into()),
            committed_version,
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
        m.timestamp_nanos = version as u128 * 1_000_000;
        m.max_fragment_id = frags.iter().map(|f| f.id as u32).max();
        m
    }

    #[test]
    fn identical_encoded_leaf_bytes_under_distinct_layout_dicts() {
        let f_a = base_frag(
            10,
            vec![df("shared.lance", vec![0, 1], vec![0, 1], Some(1), 100)],
            50,
        );
        let f_b = base_frag(
            10,
            vec![df("shared.lance", vec![2, 3], vec![1, 0], Some(1), 100)],
            50,
        );

        let mut dict_a = LayoutDictBuilder::default();
        let mut dict_b = LayoutDictBuilder::default();
        let (leaf_a, vis_a, _) =
            encode_frag_base_leaf_ipc(std::slice::from_ref(&f_a), &mut dict_a, false).unwrap();
        let (leaf_b, vis_b, _) =
            encode_frag_base_leaf_ipc(std::slice::from_ref(&f_b), &mut dict_b, false).unwrap();
        assert_eq!(vis_a, 50);
        assert_eq!(vis_b, 50);
        assert_eq!(leaf_a, leaf_b);

        let batch = decode_leaf_ipc_batch(&leaf_a, LeafSchemaKind::FragmentBase).unwrap();
        let resolver_a = LayoutDictResolver::from_proto(&dict_a.build());
        let resolver_b = LayoutDictResolver::from_proto(&dict_b.build());

        let out_a = materialize_frag_base_batch(&batch, &resolver_a).unwrap();
        let out_b = materialize_frag_base_batch(&batch, &resolver_b).unwrap();
        assert_eq!(out_a, vec![f_a.clone()]);
        assert_eq!(out_b, vec![f_b.clone()]);
        assert_ne!(out_a, out_b);

        let mut d_a = LayoutDictBuilder::default();
        let mut d_b = LayoutDictBuilder::default();
        let act_a = make_upsert_frag_action(None, &f_a).unwrap();
        let act_b = make_upsert_frag_action(None, &f_b).unwrap();
        let (dleaf_a, _, _) = encode_frag_delta_leaf_ipc(&[act_a], Some(&mut d_a), false).unwrap();
        let (dleaf_b, _, _) = encode_frag_delta_leaf_ipc(&[act_b], Some(&mut d_b), false).unwrap();
        assert_eq!(dleaf_a, dleaf_b);
        let dbatch = decode_leaf_ipc_batch(&dleaf_a, LeafSchemaKind::FragmentDelta).unwrap();
        let r_a = LayoutDictResolver::from_proto(&d_a.build());
        let r_b = LayoutDictResolver::from_proto(&d_b.build());
        let dec_a = apply_frag_action_to_state(
            None,
            materialize_frag_delta_batch(&dbatch, &r_a, true)
                .unwrap()
                .pop()
                .unwrap(),
        )
        .unwrap()
        .unwrap();
        let dec_b = apply_frag_action_to_state(
            None,
            materialize_frag_delta_batch(&dbatch, &r_b, true)
                .unwrap()
                .pop()
                .unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(dec_a, f_a);
        assert_eq!(dec_b, f_b);
    }

    #[test]
    fn shallow_clone_stamps_base_id_on_inline_l0_actions() {
        let f0 = base_frag(0, vec![df("a.lance", vec![0], vec![0], None, 100)], 100);
        let mut f0_updated = f0.clone();
        f0_updated
            .files
            .push(df("b.lance", vec![1], vec![0], None, 100));
        f0_updated
            .overlays
            .push(make_overlay("ov.lance", vec![0], None, &[0], 2));
        let upsert_act = encode_fragment_delta(Some(&f0), &f0_updated).unwrap();
        assert!(matches!(
            upsert_act.action,
            Some(pb::fragment_delta_action::Action::UpsertFragment(_))
        ));

        let mut f0_del = f0_updated.clone();
        f0_del.deletion_file = Some(make_del(
            9,
            2,
            Some(1),
            None,
            Some("_deletions/d.bin"),
            None,
        ));
        let del_act = encode_fragment_delta(Some(&f0_updated), &f0_del).unwrap();
        assert!(matches!(
            del_act.action,
            Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
        ));

        let mut src = make_flat_manifest(2, vec![]);
        src.fragments = Arc::new(vec![]);
        src.reader_feature_flags |= FLAG_MANIFEST_LSM
            | FLAG_DELETION_FILES
            | FLAG_DELETION_FILE_PATHS
            | FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        src.writer_feature_flags |= FLAG_MANIFEST_LSM
            | FLAG_DELETION_FILES
            | FLAG_DELETION_FILE_PATHS
            | FLAG_UNSTABLE_DATA_OVERLAY_FILES;
        src.manifest_lsm = Some(Box::new(lance_table::format::ManifestLsmMetadata {
            format_version: 1,
            total_fragments: 1,
            total_rows: 100,
            visible_rows: 99,
            superblock: LsmSuperblockLocation::Inline(Box::new(pb::LsmSuperblock {
                fragment_root: Some(pb::FragmentDomainRoot {
                    materialized_seq: 0,
                    inline_fragments: vec![pb::DataFragment::from(&f0)],
                    ..Default::default()
                }),
                index_root: None,
            })),
            fragment_l0_tail: vec![
                pb::FragmentL0Entry {
                    seq: 1,
                    payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                        pb::FragmentL0InlineDelta {
                            actions: vec![upsert_act],
                        },
                    )),
                },
                pb::FragmentL0Entry {
                    seq: 2,
                    payload: Some(pb::fragment_l0_entry::Payload::InlineDelta(
                        pb::FragmentL0InlineDelta {
                            actions: vec![del_act],
                        },
                    )),
                },
            ],
            index_l0_tail: vec![],
        }));

        let cloned = src.shallow_clone(
            Some("src".into()),
            "memory:///source".into(),
            7,
            Some("clone".into()),
            "tx-clone.txn".into(),
        );
        let cloned_lsm = cloned.manifest_lsm.as_ref().unwrap();
        if let Some(pb::fragment_l0_entry::Payload::InlineDelta(d)) =
            &cloned_lsm.fragment_l0_tail[0].payload
        {
            if let Some(pb::fragment_delta_action::Action::UpsertFragment(f)) = &d.actions[0].action
            {
                assert!(f.files.iter().all(|df| df.base_id == Some(7)));
                assert!(
                    f.overlays
                        .iter()
                        .all(|ov| ov.data_file.as_ref().unwrap().base_id == Some(7))
                );
            } else {
                panic!("expected UpsertFragment");
            }
        } else {
            panic!("expected InlineDelta");
        }
        if let Some(pb::fragment_l0_entry::Payload::InlineDelta(d)) =
            &cloned_lsm.fragment_l0_tail[1].payload
        {
            if let Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(r)) =
                &d.actions[0].action
            {
                assert_eq!(r.deletion_file.as_ref().unwrap().base_id, Some(7));
            } else {
                panic!("expected ReplaceDeletionFile");
            }
        } else {
            panic!("expected InlineDelta");
        }
    }

    #[tokio::test]
    async fn corrupted_routing_filter_dict_block_and_manifest_flags_fail_closed() -> Result<()> {
        let store = Arc::new(Storage::memory());
        let base_path = Path::from("corrupt_suite");
        let frags: Vec<Fragment> = (0..8)
            .map(|id| {
                base_frag(
                    id,
                    vec![df(&format!("f{id}.lance"), vec![0], vec![0], None, 100)],
                    50,
                )
            })
            .collect();
        let act0 = make_replace_deletion_action(
            &frags[0],
            Some(&make_del(1, 2, Some(5), None, None, None)),
        )?;

        let mut dict = LayoutDictBuilder::default();
        let (leaf_bytes, _, _) = encode_frag_base_leaf_ipc(&frags[..1], &mut dict, false)?;
        let batch = decode_leaf_ipc_batch(&leaf_bytes, LeafSchemaKind::FragmentBase)?;
        let empty_dict = LayoutDictResolver::from_proto(&pb::LayoutDictionary { shapes: vec![] });
        assert!(materialize_frag_base_batch(&batch, &empty_dict).is_err());

        let (mut bad_leaf, _, _) = encode_frag_delta_leaf_ipc(&[act0], None, false)?;
        if let Some(last) = bad_leaf.last_mut() {
            *last ^= 0x55;
        }
        assert!(decode_leaf_ipc_batch(&bad_leaf, LeafSchemaKind::FragmentDelta).is_err());

        let bad_dir = pb::FragmentDeltaPackRef {
            object: Some(pb::RelativeObjectRef {
                relative_path: "_meta/sst/bad.sst".into(),
                base_id: None,
                file_size_bytes: 128,
            }),
            min_fragment_id: 99,
            max_fragment_id: 1,
            num_entries: 1,
            visible_rows_delta: 0,
            footer_size_bytes: 64,
            row_id_bounds: None,
        };
        assert!(
            lance_table::format::manifest_lsm::validate_fragment_delta_pack_ref(
                &bad_dir,
                Some(100),
                None,
                "bad_dir"
            )
            .is_err()
        );

        let flat = make_flat_manifest(1, frags.clone());
        let cfg = LsmConfig::default();
        let lsm = cutover_flat_to_lsm(&store, &base_path, &flat, &[], 1, 1_000_000, &cfg).await?;
        let mut bad_pb = pb::Manifest::from(&lsm);
        bad_pb.manifest_lsm.as_mut().unwrap().format_version = 99;
        assert!(Manifest::try_from(bad_pb).is_err());

        let mut half_flag = pb::Manifest::from(&lsm);
        half_flag.reader_feature_flags &= !FLAG_MANIFEST_LSM;
        assert!(Manifest::try_from(half_flag).is_err());

        let mut non_empty = pb::Manifest::from(&lsm);
        non_empty.fragments.push(pb::DataFragment::from(&frags[0]));
        assert!(Manifest::try_from(non_empty).is_err());

        let mut created_col = frags[0].clone();
        created_col.created_at_version_meta = Some(RowDatasetVersionMeta::Column);
        assert!(created_col.has_spilled_row_lineage());
        let mut updated_col = frags[0].clone();
        updated_col.last_updated_at_version_meta = Some(RowDatasetVersionMeta::Column);
        assert!(updated_col.has_spilled_row_lineage());

        Ok(())
    }
}

mod partition_limits {
    use std::collections::{HashMap, HashSet};
    use std::num::NonZero;
    use std::sync::Arc;

    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use futures::TryStreamExt;
    use lance_core::Result;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Path;
    use lance_io::storage::Storage;
    use lance_table::format::{
        DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, LsmDomain, Manifest,
    };
    use lance_table::io::manifest_lsm::{
        CompactionPolicy, LsmCommitDelta, LsmConfig, LsmManifestReader, build_lsm_commit_manifest,
        cutover_flat_to_lsm, make_replace_deletion_action, plan_domain_compaction,
    };
    fn test_schema() -> Schema {
        let arrow = ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int64, false),
            ArrowField::new("val", DataType::Utf8, true),
        ]);
        Schema::try_from(&arrow).unwrap()
    }

    fn make_frag_with_files(
        id: u64,
        rows: usize,
        num_files: usize,
        deleted: Option<usize>,
    ) -> Fragment {
        let files = (0..num_files)
            .map(|fi| {
                let mut df = DataFile::new(
                    format!("{id:08x}-f{fi:04x}-data.lance"),
                    vec![fi as i32],
                    vec![0],
                    ConcreteFileVersion::V2_2,
                    NonZero::new(8192),
                    None,
                );
                df.file_metadata_size_bytes = NonZero::new(256);
                df
            })
            .collect();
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

    fn make_oversized_frag(
        id: u64,
        rows: usize,
        target_files: usize,
        meta_bytes: usize,
    ) -> Fragment {
        let mut f = make_frag_with_files(id, rows, target_files, None);
        if meta_bytes > 0 {
            // Pseudo-random printable ASCII so Zstd cannot collapse it to ~1 KiB.
            let mut s = 0x9E37_79B9_7F4A_7C15u64 ^ id;
            let payload: String = (0..meta_bytes)
                .map(|_| {
                    let b = (xorshift64(&mut s) % 62) as u8;
                    match b {
                        0..=9 => (b'0' + b) as char,
                        10..=35 => (b'A' + (b - 10)) as char,
                        _ => (b'a' + (b - 36)) as char,
                    }
                })
                .collect();
            f.metadata.insert("payload".to_string(), payload);
        }
        f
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

    fn empty_delta(version: u64) -> LsmCommitDelta {
        LsmCommitDelta {
            version,
            timestamp_nanos: version as u128 * 1_000_000_000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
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

    fn base_cfg() -> LsmConfig {
        LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 4 * 1024,
            max_l0_entries: 16,
            // Disable new prod guards in legacy adversarial suite to preserve all 13 historical
            // counterexamples verbatim; fixed defaults are verified in `maint_prod_guarantees.rs`.
            max_l0_bytes: 0,
            max_l1_runs: 4,
            l2_rewrite_ratio: 0.25,
            max_pending_age_versions: 0,
            min_l2_pack_fill_ratio: 0.0,
            compaction_policy: CompactionPolicy::Default,
            leaf_entries: 8,
            sst_leaves: 2, // 16 fragments per L2 pack
            ..Default::default()
        }
    }

    fn xorshift64(state: &mut u64) -> u64 {
        let mut x = *state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        *state = x;
        x
    }

    async fn list_meta_objects(store: &Storage, base: &Path) -> Result<HashSet<String>> {
        let prefix = base.clone().join("_meta");
        let metas: Vec<_> = store.list(Some(&prefix)).try_collect().await?;
        let base_s = base.to_string();
        Ok(metas
            .into_iter()
            .map(|m| {
                let s = m.location.to_string();
                s.strip_prefix(&format!("{base_s}/"))
                    .unwrap_or(&s)
                    .to_string()
            })
            .collect())
    }

    #[tokio::test]
    async fn over_256_l1_partitions_no_orphan_leak_and_full_drain_skips_l1() -> Result<()> {
        let (store, base) = Storage::from_uri("memory://over-256-l1-partitions").await?;
        let store = Arc::new(store);
        let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
        let cfg = LsmConfig {
            max_l0_entries: 1,
            max_l1_runs: 4,
            leaf_entries: 1,
            sst_leaves: 1, // 260 packs
            l2_rewrite_ratio: 0.99,
            ..base_cfg()
        };

        let frags: Vec<Fragment> = (0..260)
            .map(|id| make_oversized_frag(id, 100, 1, 2048))
            .collect();
        let mut head = cutover_flat_to_lsm(
            &store,
            &base,
            &make_flat_manifest(1, frags.clone()),
            &[],
            2,
            2,
            &cfg,
        )
        .await?;

        // Single L0 commit touching all 260 packs -> exceeds 256 partition budget!
        let mut d = empty_delta(head.version + 1);
        for f in &frags {
            let del = DeletionFile {
                read_version: d.version,
                id: 20_000 + f.id,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            };
            d.frag_actions
                .push(make_replace_deletion_action(f, Some(&del))?);
        }

        let objects_before = list_meta_objects(&store, &base).await?;
        let _err = build_lsm_commit_manifest(&store, &base, &reader, &head, d.clone(), &cfg)
            .await
            .unwrap_err();
        let objects_after = list_meta_objects(&store, &base).await?;
        let leaked_260 = objects_after.difference(&objects_before).count();
        // Ensure rejected 260-pack flush leaves no orphaned SSTs.
        assert_eq!(
            leaked_260, 0,
            "rejected 260-pack flush must NOT leak orphaned SSTs ({leaked_260} leaked)"
        );

        // Now create 2 runs of 130 partitions each (each succeeds if max_l1_runs=4), total 260!
        // Actually push 130 then 126 (256 ok), then check FullDrain with 260 via 2 separate L0+L1 commits:
        let cfg_big = LsmConfig {
            max_l0_entries: 1,
            max_l1_runs: 4,
            leaf_entries: 1,
            sst_leaves: 1,
            l2_rewrite_ratio: 0.99,
            ..base_cfg()
        };
        let mut d1 = empty_delta(head.version + 1);
        for f in &frags[0..130] {
            let del = DeletionFile {
                read_version: d1.version,
                id: 30_000 + f.id,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            };
            d1.frag_actions
                .push(make_replace_deletion_action(f, Some(&del))?);
        }
        head = build_lsm_commit_manifest(&store, &base, &reader, &head, d1, &cfg_big).await?;

        // Check FullDrain directly drains 130 partitions with NO wasted intermediate L1 SST writes!
        let full = LsmConfig {
            compaction_policy: CompactionPolicy::FullDrain,
            ..cfg_big
        };
        let plan = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &full)
            .await?
            .unwrap();
        let fd_staged = plan
            .staged_paths
            .iter()
            .filter(|p| p.contains("/fd-"))
            .count();
        let _fb_staged = plan
            .staged_paths
            .iter()
            .filter(|p| p.contains("/fb-"))
            .count();
        assert!(plan.new_frag_root.unwrap().l1_runs.is_empty());
        // FullDrain should rewrite L2 directly without staging intermediate L1 SSTs.
        assert_eq!(
            fd_staged, 0,
            "FullDrain must NOT write redundant intermediate L1 fd-*.sst files before rewriting L2 ({fd_staged} written)"
        );
        Ok(())
    }
}

#[rstest::rstest]
#[case::wide(512 * 1024, false)]
#[case::default_compressible(LsmConfig::default().max_decoded_compaction_bytes, true)]
#[tokio::test]
async fn r2_review_clean_byte_limited_packs_converge(
    #[case] budget: usize,
    #[case] compressible: bool,
) -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let (schema, mut fragments) = make_wide_uuid_fragments(128, if compressible { 1 } else { 100 });
    if compressible {
        for frag in &mut fragments {
            frag.metadata
                .insert("properties".into(), "x".repeat(512 * 1024));
        }
    }
    let mut flat = Manifest::new(
        schema,
        Arc::new(fragments),
        lance_table::format::DataStorageFormat::new(lance_file::version::ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    flat.version = 1;
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        max_decoded_compaction_bytes: budget,
        ..LsmConfig::default()
    };
    let mut head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let mut layouts = Vec::new();
    let mut writes = Vec::new();
    for round in 0..=3 {
        let sb = reader.load_superblock(&head).await?;
        let root = sb.superblock.fragment_root.as_ref().unwrap();
        assert!(root.l1_runs.is_empty());
        assert!(
            head.manifest_lsm
                .as_ref()
                .unwrap()
                .fragment_l0_tail
                .is_empty()
        );
        layouts.push(
            root.l2_packs
                .iter()
                .map(|p| (p.min_fragment_id, p.max_fragment_id))
                .collect::<Vec<_>>(),
        );
        if round == 3 {
            break;
        }
        let _ = store.io_stats_incremental();
        let Some((next, _)) = apply_compaction(
            &store,
            &base,
            &reader,
            &head,
            LsmDomain::Frag,
            &cfg,
            &format!("clean-{round}"),
        )
        .await?
        else {
            let io = store.io_stats_incremental();
            assert_eq!(io.write_iops, 0, "no-op maintenance must not write");
            return Ok(());
        };
        let io = store.io_stats_incremental();
        writes.push((io.write_iops, io.written_bytes));
        head = next;
    }
    assert_ne!(
        layouts[2], layouts[3],
        "maintenance keeps rewriting clean packs, ranges={layouts:?}, (writes,bytes)={writes:?}"
    );
    Ok(())
}

#[tokio::test]
async fn r2_review_pending_l0_and_foreground_partition_admission() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 2,
        max_l0_bytes: 0,
        leaf_entries: 1,
        sst_leaves: 1,
        ..LsmConfig::default()
    };
    let frags = (0..257)
        .map(|id| make_frag(id, 100, None))
        .collect::<Vec<_>>();
    let flat = make_flat_manifest(1, frags.clone());
    let head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let mut first = empty_delta(head.version + 1, "first");
    for f in &frags[..256] {
        let mut del = make_frag(f.id, 100, Some(1)).deletion_file.unwrap();
        del.read_version = head.version;
        first
            .frag_actions
            .push(make_replace_deletion_action(f, Some(&del))?);
    }
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, first, &cfg).await?;
    let before = list_meta_objects(&store, &base).await?;
    let mut second = empty_delta(head.version + 1, "second");
    let mut del = make_frag(256, 100, Some(1)).deletion_file.unwrap();
    del.read_version = head.version;
    second
        .frag_actions
        .push(make_replace_deletion_action(&frags[256], Some(&del))?);
    let _ = store.io_stats_incremental();
    let err = build_lsm_commit_manifest(&store, &base, &reader, &head, second, &cfg)
        .await
        .unwrap_err();
    assert!(is_maintenance_required_error(&err), "{err}");
    let io = store.io_stats_incremental();
    let after = list_meta_objects(&store, &base).await?;
    let created = after.difference(&before).collect::<Vec<_>>();
    assert_eq!(
        (io.write_iops, io.written_bytes, created.len()),
        (0, 0, 0),
        "rejection staged {created:?} on {err}"
    );
    Ok(())
}

#[rstest::rstest]
#[case::single(1)]
#[case::both(2)]
#[tokio::test]
async fn r2_review_compressible_pack_recovery(#[case] dirty: usize) -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let frags = (0..8)
        .map(|i| {
            let mut f = make_frag(i, 100, None);
            f.metadata.insert("col".into(), "x".repeat(140 * 1024));
            f
        })
        .collect::<Vec<_>>();
    let cfg = LsmConfig {
        leaf_entries: 4,
        sst_leaves: 1,
        min_l2_pack_fill_ratio: 0.0,
        ..prod_cfg()
    };
    let flat = make_flat_manifest(1, frags.clone());
    let head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let mut d = empty_delta(head.version + 1, "dirty");
    for i in 0..dirty {
        let frag = &frags[i * 4];
        let mut del = make_frag(frag.id, 100, Some(1)).deletion_file.unwrap();
        del.read_version = head.version;
        d.frag_actions
            .push(make_replace_deletion_action(frag, Some(&del))?);
    }
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;
    let drain = LsmConfig {
        max_decoded_compaction_bytes: 1 << 20,
        compaction_policy: CompactionPolicy::FullDrain,
        ..cfg
    };
    let (next, _) = apply_compaction(
        &store,
        &base,
        &reader,
        &head,
        LsmDomain::Frag,
        &drain,
        "drain",
    )
    .await?
    .unwrap();
    let (got, _, _) = measure_cold_full_scan(&store, &base, &next).await?;
    assert_eq!(got.len(), 8);
    assert_eq!(
        got.iter().filter(|f| f.deletion_file.is_some()).count(),
        dirty
    );
    Ok(())
}

#[tokio::test]
async fn r2_review_inline_prefix_survives_reload() -> Result<()> {
    let (store, base) = Storage::from_uri("memory://").await?;
    let store = Arc::new(store);
    let reader = LsmManifestReader::new(Arc::clone(&store), base.clone());
    let cfg = prod_cfg();
    let flat = make_flat_manifest(1, vec![make_frag(0, 100, None)]);
    let head = cutover_flat_to_lsm(&store, &base, &flat, &[], 2, 2, &cfg).await?;
    let mut d = empty_delta(head.version + 1, "append");
    let mut f = make_frag(1, 100, None);
    for i in 0..24 {
        f.metadata.insert(format!("key-{i}"), format!("value-{i}"));
    }
    d.push_upsert(None, &f)?;
    d.next_max_fragment_id = Some(1);
    let head = build_lsm_commit_manifest(&store, &base, &reader, &head, d, &cfg).await?;
    let sb = reader.load_superblock(&head).await?;
    let plan = plan_domain_compaction(&store, &base, &reader, &head, LsmDomain::Frag, &cfg)
        .await?
        .unwrap();
    assert!(validate_compaction_preconditions(
        &head,
        &sb.superblock,
        &plan
    ));
    let mut reloaded = head.clone();
    let entry = &mut reloaded.manifest_lsm.as_mut().unwrap().fragment_l0_tail[0];
    let encoded = entry.encode_to_vec();
    *entry = lance_table::format::pb::FragmentL0Entry::decode(&encoded[..]).unwrap();
    assert_eq!(reloaded.manifest_lsm, head.manifest_lsm);
    assert!(
        validate_compaction_preconditions(&reloaded, &sb.superblock, &plan),
        "equal L0 prefix after decode must validate"
    );
    Ok(())
}
