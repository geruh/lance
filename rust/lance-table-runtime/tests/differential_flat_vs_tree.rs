// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Adversarial differential suite proving identical logical outcomes between
//! flat manifest commits (`WorkingManifest::finish`) and real `#9726`
//! `FragmentTree` sparse commits (`WorkingManifest::finish_sparse` +
//! `TreeCommit::prepare`).

use std::collections::{BTreeMap, HashMap};
use std::num::NonZero;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use futures::TryStreamExt;
use lance_core::Result;
use lance_core::datatypes::{Field, Schema};
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_table::feature_flags::{
    FLAG_FRAGMENT_TREE, FLAG_NON_REUSABLE_FIELD_IDS, FLAG_STABLE_ROW_IDS, ensure_can_read_manifest,
    validate_non_reusable_field_id_flags, validate_paired_feature_flags,
};
use lance_table::format::{
    DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, IndexMetadata, Manifest,
    ManifestBuildConfig, RowDatasetVersionMeta, RowDatasetVersionSequence, RowIdMeta,
};
use lance_table::fragment_metadata::{
    CommitMode, FragmentTree, FragmentTreeConfig, InventoryRetention, PublicationPolicy,
    TreeContext,
};
use lance_table::fragment_source::FragmentSource;
use lance_table::rowids::{RowIdSequence, write_row_ids};
use lance_table::transaction::StagedChanges;
use lance_table::transaction::action::{
    Action, AddDataFile, AddField, AddFragment, AddFragmentParts, CompositeOperation, FieldRef,
    Footprint, Ref, RemoveFragment, SetDeletionFile, UserStep, Verdict, Window, WorkingManifest,
};
use roaring::RoaringBitmap;
use uuid::Uuid;

fn small_tree_config() -> FragmentTreeConfig {
    let mut cfg = FragmentTreeConfig::default();
    cfg.max_leaf_bytes = 2_048;
    cfg.max_node_bytes = 2_048;
    cfg.flush_threshold_bytes = 256;
    cfg
}

fn tree_policy() -> PublicationPolicy {
    PublicationPolicy::default()
}

fn test_schema() -> Schema {
    let mut schema = Schema::try_from(&ArrowSchema::new(vec![ArrowField::new(
        "id",
        DataType::Int32,
        false,
    )]))
    .unwrap();
    schema.set_field_id(Some(-1));
    schema
}

fn make_fragment(id: u64, stable_row_ids: bool, next_row_id: &mut u64) -> Fragment {
    let mut frag = Fragment::new(id);
    frag.physical_rows = Some(2);
    frag.files.push(DataFile::new(
        format!("data/f-{id}.lance"),
        vec![0],
        vec![0],
        ConcreteFileVersion::V2_0,
        NonZero::new(128),
        None,
    ));
    if stable_row_ids {
        let start = *next_row_id;
        *next_row_id += 2;
        frag.row_id_meta = Some(RowIdMeta::Inline(
            write_row_ids(&RowIdSequence::from(start..start + 2)).into(),
        ));
        frag.created_at_version_meta = Some(
            RowDatasetVersionMeta::from_sequence(&RowDatasetVersionSequence::from_versions(&[
                1, 1,
            ]))
            .unwrap(),
        );
    }
    frag
}

fn make_flat_base(fragment_count: u64, stable_row_ids: bool) -> Arc<Manifest> {
    let schema = test_schema();
    let mut next_row_id = 0u64;
    let fragments: Vec<Fragment> = (0..fragment_count)
        .map(|id| make_fragment(id, stable_row_ids, &mut next_row_id))
        .collect();
    let mut manifest = Manifest::new(
        schema,
        Arc::new(fragments),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    manifest.version = 1;
    manifest.activate_non_reusable_field_ids();
    manifest.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
    if stable_row_ids {
        manifest.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        manifest.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        manifest.next_row_id = next_row_id;
    }
    manifest.update_max_fragment_id();
    manifest.update_max_field_id();
    Arc::new(manifest)
}

async fn make_tree_pair(
    fragment_count: u64,
    stable_row_ids: bool,
) -> Result<(
    Arc<Manifest>,
    Arc<Manifest>,
    Arc<FragmentTree>,
    TreeContext,
    FragmentTreeConfig,
)> {
    let flat_base = make_flat_base(fragment_count, stable_row_ids);
    let (store, root) = ObjectStore::from_uri("memory://").await?;
    let scheduler = ScanScheduler::new(store.clone(), SchedulerConfig::default_for_testing());
    let ctx = TreeContext::new(store, root, scheduler);
    let cfg = small_tree_config();

    let next_frag_id = flat_base.max_fragment_id.map_or(0, |id| u64::from(id) + 1);
    let built = FragmentTree::build(
        ctx.clone(),
        cfg.clone(),
        flat_base.fragments.as_ref().clone(),
        next_frag_id,
        tree_policy(),
        InventoryRetention::Discard,
    )
    .await?;

    let mut tree_header =
        Manifest::new_from_previous(&flat_base, flat_base.schema.clone(), Arc::new(Vec::new()));
    tree_header.version = 1;
    tree_header.reader_feature_flags = flat_base.reader_feature_flags | FLAG_FRAGMENT_TREE;
    tree_header.writer_feature_flags = flat_base.writer_feature_flags | FLAG_FRAGMENT_TREE;
    tree_header.fragment_tree = Some(built.descriptor().clone());
    tree_header.max_fragment_id = flat_base.max_fragment_id;
    let tree_manifest = Arc::new(tree_header);
    let tree = Arc::new(FragmentTree::open(ctx.clone(), &tree_manifest, cfg.clone()).await?);
    Ok((flat_base, tree_manifest, tree, ctx, cfg))
}

async fn read_all_fragments(source: &FragmentSource) -> Result<Vec<Fragment>> {
    let mut all = Vec::new();
    let mut stream = source.scan_batches(None, 8);
    while let Some(batch) = stream.try_next().await? {
        all.extend(batch);
    }
    Ok(all)
}

fn inline_dv(read_version: u64, row: u32) -> DeletionFile {
    let mut bm = RoaringBitmap::new();
    bm.insert(row);
    let mut bytes = Vec::new();
    bm.serialize_into(&mut bytes).unwrap();
    DeletionFile {
        read_version,
        id: 1,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(1),
        base_id: None,
        path: None,
        inline: Some(bytes.into()),
    }
}

fn add_fragment_actions(
    local_id: u32,
    path: &str,
    rows: u64,
    field_refs: Vec<FieldRef>,
) -> Vec<Action> {
    let file_fields: Vec<i32> = (0..field_refs.len() as i32).collect();
    vec![
        Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
            id: Ref::Local(local_id),
            physical_rows: rows,
            row_id_meta: None,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            clustering_id: None,
            metadata: Arc::new(HashMap::new()),
            data_change: true,
        })),
        Action::AddDataFile(
            AddDataFile::try_new_unchecked(
                Ref::Local(local_id),
                DataFile::new(
                    path,
                    vec![],
                    file_fields,
                    ConcreteFileVersion::V2_0,
                    NonZero::new(64),
                    None,
                ),
                field_refs,
                None,
                true,
            )
            .unwrap(),
        ),
    ]
}

fn assert_logical_parity(
    flat_manifest: &Manifest,
    flat_indices: &[IndexMetadata],
    tree_manifest: &Manifest,
    tree_indices: &[IndexMetadata],
    tree_fragments: &[Fragment],
    ignored_sticky_reader_writer_bits: u64,
) {
    assert!(tree_manifest.fragments.is_empty());
    assert_eq!(tree_fragments, flat_manifest.fragments.as_slice());
    assert_eq!(tree_indices, flat_indices);
    assert_eq!(tree_manifest.schema, flat_manifest.schema);
    assert_eq!(tree_manifest.version, flat_manifest.version);
    assert_eq!(tree_manifest.timestamp_nanos, flat_manifest.timestamp_nanos);
    assert_eq!(tree_manifest.max_fragment_id, flat_manifest.max_fragment_id);
    assert_eq!(
        tree_manifest.max_allocated_field_id,
        flat_manifest.max_allocated_field_id
    );
    assert_eq!(tree_manifest.next_row_id, flat_manifest.next_row_id);
    assert_eq!(tree_manifest.tag, flat_manifest.tag);
    assert_eq!(
        tree_manifest.transaction_file,
        flat_manifest.transaction_file
    );
    let mask = !FLAG_FRAGMENT_TREE & !ignored_sticky_reader_writer_bits;
    assert_eq!(
        tree_manifest.reader_feature_flags & mask,
        flat_manifest.reader_feature_flags & mask
    );
    assert_eq!(
        tree_manifest.writer_feature_flags & mask,
        flat_manifest.writer_feature_flags & mask
    );
    validate_paired_feature_flags(flat_manifest).unwrap();
    validate_non_reusable_field_id_flags(flat_manifest).unwrap();
    validate_paired_feature_flags(tree_manifest).unwrap();
    validate_non_reusable_field_id_flags(tree_manifest).unwrap();
}

#[tokio::test]
async fn differential_multi_step_sequence_and_timestamp_parity() -> Result<()> {
    let ts_nanos = 1_734_567_890_987_654_321u128;
    let build_cfg = ManifestBuildConfig::default().with_timestamp_nanos(ts_nanos);
    let (flat_base, tree_base, tree_v1, ctx, tree_cfg) = make_tree_pair(10, true).await?;

    // FLAG_FRAGMENT_TREE remains rejected by ensure_can_read_manifest.
    let err = ensure_can_read_manifest(&tree_base).unwrap_err();
    assert!(
        err.to_string().contains("Flags: 4098")
            || err.to_string().contains("cannot be read by this version"),
        "{err}"
    );

    let extra_field = Field::new_arrow("extra", DataType::Int32, true)?;
    let steps = vec![
        UserStep::new(
            "append_new",
            add_fragment_actions(0, "data/appended.lance", 3, vec![FieldRef::Committed(0)]),
        ),
        UserStep::new(
            "set_deletion_file",
            vec![Action::SetDeletionFile(
                SetDeletionFile::try_new_unchecked(Ref::Committed(2), inline_dv(1, 0), None, true)
                    .unwrap(),
            )],
        ),
        UserStep::new(
            "add_field",
            vec![Action::AddField(AddField::new(0, extra_field))],
        ),
        UserStep::new(
            "add_data_file",
            vec![Action::AddDataFile(
                AddDataFile::try_new_unchecked(
                    Ref::Committed(4),
                    DataFile::new(
                        "data/extra-4.lance",
                        vec![],
                        vec![0],
                        ConcreteFileVersion::V2_0,
                        NonZero::new(32),
                        None,
                    ),
                    vec![FieldRef::Local(0)],
                    None,
                    false,
                )
                .unwrap(),
            )],
        ),
        UserStep::new(
            "remove_fragment",
            vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
                6,
            )))],
        ),
    ];

    let mut full = WorkingManifest::at_read_version(flat_base.clone(), Vec::new(), &build_cfg)?;
    let mut tree_commit = tree_v1
        .begin_commit(CommitMode::Incremental)
        .with_inventory_retention(InventoryRetention::Discard);
    let touched = Arc::new(tree_commit.resolve_touched(&[2, 4, 6]).await?.clone());
    let mut sparse = WorkingManifest::at_read_version_sparse(
        tree_base.clone(),
        touched,
        Vec::new(),
        &build_cfg,
    )?;

    for step in &steps {
        full = full.apply_step_checked(step)?;
        sparse = sparse.apply_step_checked(step)?;
    }

    let (flat_v2, flat_indices) = full.into_manifest()?;
    let sparse_res = sparse.finish_sparse(None, None).unwrap();

    let prepared = tree_commit
        .prepare(sparse_res.fragment_changes, tree_policy())
        .await?;
    let mut tree_v2 = sparse_res.manifest;
    tree_v2.fragment_tree = Some(prepared.descriptor().clone());
    tree_v2.max_fragment_id = prepared
        .next_fragment_id()
        .checked_sub(1)
        .and_then(|v| u32::try_from(v).ok());

    let reopened = Arc::new(FragmentTree::open(ctx, &tree_v2, tree_cfg).await?);
    let tree_frags = read_all_fragments(&FragmentSource::from_tree(reopened)).await?;
    assert_logical_parity(
        &flat_v2,
        &flat_indices,
        &tree_v2,
        &sparse_res.indices,
        &tree_frags,
        0,
    );
    assert_eq!(tree_v2.timestamp_nanos, ts_nanos);
    Ok(())
}

#[tokio::test]
async fn differential_failed_step_and_rollback_leave_base_and_tree_intact() -> Result<()> {
    let build_cfg = ManifestBuildConfig::default();
    let (flat_base, tree_base, tree_v1, _ctx, _tree_cfg) = make_tree_pair(6, true).await?;
    let v1_source = FragmentSource::from_tree(tree_v1.clone());

    let good_step = UserStep::new(
        "delete_in_1",
        vec![Action::SetDeletionFile(
            SetDeletionFile::try_new_unchecked(Ref::Committed(1), inline_dv(1, 0), None, true)
                .unwrap(),
        )],
    );
    let bad_step = UserStep::new(
        "remove_missing",
        vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
            999,
        )))],
    );

    let mut commit = tree_v1
        .begin_commit(CommitMode::Incremental)
        .with_inventory_retention(InventoryRetention::Discard);
    let touched = Arc::new(commit.resolve_touched(&[1, 999]).await?.clone());

    let full = WorkingManifest::at_read_version(flat_base.clone(), Vec::new(), &build_cfg)?
        .apply_step_checked(&good_step)?;
    let sparse = WorkingManifest::at_read_version_sparse(
        tree_base.clone(),
        touched,
        Vec::new(),
        &build_cfg,
    )?
    .apply_step_checked(&good_step)?;

    // Failed step leaves prior working state intact on both FLAT and TREE.
    assert!(full.apply_step_checked(&bad_step).is_err());
    assert!(sparse.apply_step_checked(&bad_step).is_err());

    // Dropping the uncommitted `commit` leaves the base tree completely untouched.
    drop(commit);
    let after = v1_source.get_many(&RoaringBitmap::from_iter([1])).await?;
    assert!(after[0].deletion_file.is_none());
    assert_eq!(tree_v1.count_fragments(), 6);
    assert_eq!(flat_base.fragments.len(), 6);
    Ok(())
}

#[tokio::test]
async fn differential_rebase_conflict_compatible_and_retained_snapshots() -> Result<()> {
    let ts_v2 = 2_000_000u128;
    let ts_v3 = 3_000_000u128;
    let cfg_v2 = ManifestBuildConfig::default().with_timestamp_nanos(ts_v2);
    let cfg_v3 = ManifestBuildConfig::default().with_timestamp_nanos(ts_v3);

    let (flat_v1, tree_v1_manifest, tree_v1, ctx, tree_cfg) = make_tree_pair(8, true).await?;
    // Hold v1 snapshots across v2 and v3 commits.
    let held_v1_flat =
        FragmentSource::from_flat(flat_v1.fragments.clone(), flat_v1.max_fragment_id);
    let held_v1_tree = FragmentSource::from_tree(tree_v1.clone());

    // Concurrent v1 -> v2 mutates fragment 2 (deletion file) and appends fragment 8.
    let v2_step = UserStep::new(
        "concurrent_v2",
        vec![Action::SetDeletionFile(
            SetDeletionFile::try_new_unchecked(Ref::Committed(2), inline_dv(1, 0), None, true)
                .unwrap(),
        )],
    );
    let mut flat_v2_work = WorkingManifest::at_read_version(flat_v1.clone(), Vec::new(), &cfg_v2)?
        .apply_step_checked(&v2_step)?;
    flat_v2_work = flat_v2_work.apply_step_checked(&UserStep::new(
        "append_8",
        add_fragment_actions(0, "data/f-8.lance", 2, vec![FieldRef::Committed(0)]),
    ))?;
    let (flat_v2, _) = flat_v2_work.into_manifest()?;
    let flat_v2 = Arc::new(flat_v2);

    let mut c1 = tree_v1
        .begin_commit(CommitMode::Incremental)
        .with_inventory_retention(InventoryRetention::Discard);
    let t1 = Arc::new(c1.resolve_touched(&[2]).await?.clone());
    let mut tree_v2_work =
        WorkingManifest::at_read_version_sparse(tree_v1_manifest.clone(), t1, Vec::new(), &cfg_v2)?
            .apply_step_checked(&v2_step)?;
    tree_v2_work = tree_v2_work.apply_step_checked(&UserStep::new(
        "append_8",
        add_fragment_actions(0, "data/f-8.lance", 2, vec![FieldRef::Committed(0)]),
    ))?;
    let s2 = tree_v2_work.finish_sparse(None, None).unwrap();
    let p2 = c1.prepare(s2.fragment_changes, tree_policy()).await?;
    let mut tree_v2_manifest = s2.manifest;
    tree_v2_manifest.fragment_tree = Some(p2.descriptor().clone());
    let tree_v2_manifest = Arc::new(tree_v2_manifest);
    let tree_v2 =
        Arc::new(FragmentTree::open(ctx.clone(), &tree_v2_manifest, tree_cfg.clone()).await?);
    let v2_fp = Footprint::from(&CompositeOperation::new(vec![
        v2_step,
        UserStep::new(
            "append_8",
            add_fragment_actions(0, "data/f-8.lance", 2, vec![FieldRef::Committed(0)]),
        ),
    ]));

    // 1. Conflicting operation targeting fragment 2 (same as v2).
    let conflicting_step = UserStep::new(
        "conflict_on_2",
        vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
            2,
        )))],
    );
    let conflict_fp = Footprint::from(&CompositeOperation::new(vec![conflicting_step]));
    let flat_win = Window::new(&flat_v1, &flat_v2, vec![v2_fp.clone()]);
    let tree_win = Window::new(&tree_v1_manifest, &tree_v2_manifest, vec![v2_fp]);
    assert!(matches!(conflict_fp.check(&flat_win), Verdict::Conflict(_)));
    assert!(matches!(conflict_fp.check(&tree_win), Verdict::Conflict(_)));

    // 2. Compatible operation targeting fragment 5 (disjoint from v2).
    let compat_step = UserStep::new(
        "compat_delete_5",
        vec![Action::SetDeletionFile(
            SetDeletionFile::try_new_unchecked(Ref::Committed(5), inline_dv(1, 1), None, true)
                .unwrap(),
        )],
    );
    let compat_fp = Footprint::from(&CompositeOperation::new(vec![compat_step.clone()]));
    assert!(matches!(compat_fp.check(&flat_win), Verdict::Compatible(_)));
    assert!(matches!(compat_fp.check(&tree_win), Verdict::Compatible(_)));

    // Rebase both FLAT and TREE onto v2 -> v3.
    let flat_v3_work = WorkingManifest::at_read_version(flat_v2.clone(), Vec::new(), &cfg_v3)?;
    let (flat_v3, flat_v3_idx) = flat_v3_work
        .apply_step_checked(&compat_step)?
        .into_manifest()?;

    let mut c2 = tree_v2
        .begin_commit(CommitMode::Incremental)
        .with_inventory_retention(InventoryRetention::Discard);
    let t2 = Arc::new(c2.resolve_touched(&[5]).await?.clone());
    let s3 = WorkingManifest::for_rebase_sparse(
        tree_v2_manifest.clone(),
        t2,
        Vec::new(),
        &cfg_v3,
        &tree_v1_manifest,
    )?
    .apply_step_checked(&compat_step)?
    .finish_sparse(None, None)
    .unwrap();
    let p3 = c2.prepare(s3.fragment_changes, tree_policy()).await?;
    let mut tree_v3_manifest = s3.manifest;
    tree_v3_manifest.fragment_tree = Some(p3.descriptor().clone());
    let tree_v3 = Arc::new(FragmentTree::open(ctx, &tree_v3_manifest, tree_cfg).await?);
    let tree_v3_frags = read_all_fragments(&FragmentSource::from_tree(tree_v3)).await?;

    assert_logical_parity(
        &flat_v3,
        &flat_v3_idx,
        &tree_v3_manifest,
        &s3.indices,
        &tree_v3_frags,
        0,
    );

    // Held v1 snapshots still see untouched fragment 2 and fragment 5 (no deletions).
    let target = RoaringBitmap::from_iter([2, 5]);
    assert_eq!(
        held_v1_flat.get_many(&target).await?,
        held_v1_tree.get_many(&target).await?
    );
    assert!(
        held_v1_tree.get_many(&target).await?[0]
            .deletion_file
            .is_none()
    );
    assert!(
        held_v1_tree.get_many(&target).await?[1]
            .deletion_file
            .is_none()
    );
    Ok(())
}

#[tokio::test]
async fn differential_stable_row_id_mixed_missing_rejection() -> Result<()> {
    let build_cfg = ManifestBuildConfig::default();
    let (flat_empty, tree_empty_manifest, tree_empty, _ctx, _tree_cfg) =
        make_tree_pair(0, false).await?;

    let row_id_meta = RowIdMeta::Inline(write_row_ids(&RowIdSequence::from(0..2)).into());
    let mut mixed_actions =
        add_fragment_actions(0, "data/with-ids.lance", 2, vec![FieldRef::Committed(0)]);
    if let Action::AddFragment(ref mut add) = mixed_actions[0] {
        // Construct a fragment with row_id_meta directly.
        let mut parts = add.parts().clone();
        parts.row_id_meta = Some(row_id_meta);
        *add = AddFragment::new_unchecked(parts);
    }
    mixed_actions.extend(add_fragment_actions(
        1,
        "data/without-ids.lance",
        2,
        vec![FieldRef::Committed(0)],
    ));
    let mixed_step = UserStep::new("mixed_ids", mixed_actions);

    let flat_w = WorkingManifest::at_read_version(flat_empty, Vec::new(), &build_cfg)?;
    let mut commit = tree_empty.begin_commit(CommitMode::Incremental);
    let touched = Arc::new(commit.resolve_touched(&[]).await?.clone());
    let tree_w = WorkingManifest::at_read_version_sparse(
        tree_empty_manifest,
        touched,
        Vec::new(),
        &build_cfg,
    )?;
    let flat_err = flat_w.apply_step_checked(&mixed_step).err().unwrap();
    let tree_err = tree_w.apply_step_checked(&mixed_step).err().unwrap();
    assert!(
        flat_err
            .to_string()
            .contains("All fragments must have row ids"),
        "{flat_err}"
    );
    assert!(
        tree_err
            .to_string()
            .contains("All fragments must have row ids"),
        "{tree_err}"
    );
    Ok(())
}

#[tokio::test]
async fn differential_multi_segment_index_retention_including_stale_empty() -> Result<()> {
    let build_cfg = ManifestBuildConfig::default();
    let (flat_base, tree_base, tree_v1, ctx, tree_cfg) = make_tree_pair(5, false).await?;

    let seg_live = IndexMetadata {
        uuid: Uuid::from_u128(100),
        name: "idx".to_string(),
        fields: vec![0],
        dataset_version: 2,
        fragment_bitmap: Some(RoaringBitmap::from_iter([0, 1])),
        index_details: None,
        index_version: 0,
        created_at: chrono::DateTime::from_timestamp(20, 0),
        base_id: None,
        files: None,
        local_fragment_aliases: BTreeMap::new(),
        covering_fields: Vec::new(),
        clustering_id: None,
        metadata: HashMap::new(),
        minor_version: 0,
    };
    let seg_stale_empty = IndexMetadata {
        uuid: Uuid::from_u128(101),
        dataset_version: 1,
        created_at: chrono::DateTime::from_timestamp(10, 0),
        fragment_bitmap: Some(RoaringBitmap::from_iter([77])),
        ..seg_live.clone()
    };
    let indices = vec![seg_live, seg_stale_empty.clone()];
    let remove_step = UserStep::new(
        "remove_0_1",
        vec![
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(0))),
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(1))),
        ],
    );

    // Without resolving stale fragment 77 -> Unsupported.
    let mut c_miss = tree_v1.begin_commit(CommitMode::Incremental);
    let t_miss = Arc::new(c_miss.resolve_touched(&[0, 1]).await?.clone());
    let miss_err = WorkingManifest::at_read_version_sparse(
        tree_base.clone(),
        t_miss,
        indices.clone(),
        &build_cfg,
    )?
    .apply_step_checked(&remove_step)
    .err()
    .unwrap();
    assert!(
        miss_err.to_string().contains("TouchedFragments"),
        "{miss_err}"
    );

    // With 77 resolved (absent in tree) -> exact parity with FLAT.
    let (flat_v2, flat_idx) =
        WorkingManifest::at_read_version(flat_base, indices.clone(), &build_cfg)?
            .apply_step_checked(&remove_step)?
            .into_manifest()?;

    let mut c_ok = tree_v1
        .begin_commit(CommitMode::Incremental)
        .with_inventory_retention(InventoryRetention::Discard);
    let t_ok = Arc::new(c_ok.resolve_touched(&[0, 1, 77]).await?.clone());
    let s2 = WorkingManifest::at_read_version_sparse(tree_base, t_ok, indices, &build_cfg)?
        .apply_step_checked(&remove_step)?
        .finish_sparse(None, None)
        .unwrap();
    let p2 = c_ok.prepare(s2.fragment_changes, tree_policy()).await?;
    let mut tree_v2 = s2.manifest;
    tree_v2.fragment_tree = Some(p2.descriptor().clone());
    let reopened = Arc::new(FragmentTree::open(ctx, &tree_v2, tree_cfg).await?);
    let tree_frags = read_all_fragments(&FragmentSource::from_tree(reopened)).await?;

    assert_logical_parity(&flat_v2, &flat_idx, &tree_v2, &s2.indices, &tree_frags, 0);
    assert_eq!(s2.indices.len(), 1);
    assert_eq!(s2.indices[0].uuid, seg_stale_empty.uuid);
    Ok(())
}

#[tokio::test]
async fn differential_empty_table_watermark_transitions_and_staged_lineage_consumer() -> Result<()>
{
    let build_cfg = ManifestBuildConfig::default();
    let (flat_v1, tree_v1_manifest, tree_v1, ctx, tree_cfg) = make_tree_pair(0, true).await?;
    assert_eq!(flat_v1.max_fragment_id, None);
    assert_eq!(tree_v1_manifest.max_fragment_id, None);
    assert_eq!(
        FragmentSource::from_flat(flat_v1.fragments.clone(), flat_v1.max_fragment_id)
            .summary()
            .next_fragment_id,
        Some(0)
    );
    assert_eq!(
        FragmentSource::from_tree(tree_v1.clone())
            .summary()
            .next_fragment_id,
        Some(0)
    );

    // No-op on empty table leaves max_fragment_id == None and next_fragment_id == Some(0).
    let noop_step = UserStep::new("noop", Vec::new());
    let (flat_noop, flat_noop_idx) =
        WorkingManifest::at_read_version(flat_v1.clone(), Vec::new(), &build_cfg)?
            .apply_step_checked(&noop_step)?
            .into_manifest()?;
    let mut c0 = tree_v1.begin_commit(CommitMode::Incremental);
    let t0 = Arc::new(c0.resolve_touched(&[]).await?.clone());
    let s0 = WorkingManifest::at_read_version_sparse(
        tree_v1_manifest.clone(),
        t0,
        Vec::new(),
        &build_cfg,
    )?
    .apply_step_checked(&noop_step)?
    .finish_sparse(None, None)
    .unwrap();
    let p0 = c0.prepare(s0.fragment_changes, tree_policy()).await?;
    let mut tree_noop_manifest = s0.manifest;
    tree_noop_manifest.fragment_tree = Some(p0.descriptor().clone());
    let tree_noop =
        Arc::new(FragmentTree::open(ctx.clone(), &tree_noop_manifest, tree_cfg.clone()).await?);
    let tree_noop_frags = read_all_fragments(&FragmentSource::from_tree(tree_noop.clone())).await?;
    assert_logical_parity(
        &flat_noop,
        &flat_noop_idx,
        &tree_noop_manifest,
        &s0.indices,
        &tree_noop_frags,
        0,
    );
    assert_eq!(flat_noop.max_fragment_id, None);
    assert_eq!(tree_noop.next_fragment_id(), 0);

    // Insert ID 0.
    let insert_0 = UserStep::new(
        "insert_0",
        add_fragment_actions(0, "data/id0.lance", 2, vec![FieldRef::Committed(0)]),
    );
    let (flat_v2, flat_v2_idx) = WorkingManifest::at_read_version(flat_v1, Vec::new(), &build_cfg)?
        .apply_step_checked(&insert_0)?
        .into_manifest()?;
    let mut c1 = tree_v1.begin_commit(CommitMode::Incremental);
    let t1 = Arc::new(c1.resolve_touched(&[]).await?.clone());
    let s2 = WorkingManifest::at_read_version_sparse(tree_v1_manifest, t1, Vec::new(), &build_cfg)?
        .apply_step_checked(&insert_0)?
        .finish_sparse(None, None)
        .unwrap();
    let p2 = c1.prepare(s2.fragment_changes, tree_policy()).await?;
    let mut tree_v2_manifest = s2.manifest;
    tree_v2_manifest.fragment_tree = Some(p2.descriptor().clone());
    let tree_v2 =
        Arc::new(FragmentTree::open(ctx.clone(), &tree_v2_manifest, tree_cfg.clone()).await?);
    let tree_v2_frags = read_all_fragments(&FragmentSource::from_tree(tree_v2.clone())).await?;
    assert_logical_parity(
        &flat_v2,
        &flat_v2_idx,
        &tree_v2_manifest,
        &s2.indices,
        &tree_v2_frags,
        0,
    );
    assert_eq!(flat_v2.max_fragment_id, Some(0));

    // Real staged consumer over FragmentTree: resolve_created_at_versions_from_source
    // reads only fragment 0 without calling built_manifest().
    let changes = StagedChanges::new(Arc::new(tree_v2_manifest.clone()), Vec::new(), &build_cfg)?;
    let mut rewritten = Fragment::new(0);
    rewritten.physical_rows = Some(1);
    rewritten.row_id_meta = Some(RowIdMeta::Inline(
        write_row_ids(&RowIdSequence::from(&[0u64][..])).into(),
    ));
    let mut rewritten_batch = vec![rewritten];
    changes
        .resolve_created_at_versions_from_source(
            FragmentSource::from_tree(tree_v2.clone()),
            Some(&RoaringBitmap::from_iter([0])),
            &mut rewritten_batch,
        )
        .await?;
    assert!(rewritten_batch[0].created_at_version_meta.is_some());

    // Remove ID 0 -> max_fragment_id remains 0 (next_fragment_id == 1).
    let remove_0 = UserStep::new(
        "remove_0",
        vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
            0,
        )))],
    );
    let (flat_v3, flat_v3_idx) =
        WorkingManifest::at_read_version(Arc::new(flat_v2), Vec::new(), &build_cfg)?
            .apply_step_checked(&remove_0)?
            .into_manifest()?;
    let mut c2 = tree_v2.begin_commit(CommitMode::Incremental);
    let t2 = Arc::new(c2.resolve_touched(&[0]).await?.clone());
    let s3 = WorkingManifest::at_read_version_sparse(
        Arc::new(tree_v2_manifest),
        t2,
        Vec::new(),
        &build_cfg,
    )?
    .apply_step_checked(&remove_0)?
    .finish_sparse(None, None)
    .unwrap();
    let p3 = c2.prepare(s3.fragment_changes, tree_policy()).await?;
    let mut tree_v3_manifest = s3.manifest;
    tree_v3_manifest.fragment_tree = Some(p3.descriptor().clone());
    let tree_v3 =
        Arc::new(FragmentTree::open(ctx.clone(), &tree_v3_manifest, tree_cfg.clone()).await?);
    let tree_v3_frags = read_all_fragments(&FragmentSource::from_tree(tree_v3.clone())).await?;
    assert_logical_parity(
        &flat_v3,
        &flat_v3_idx,
        &tree_v3_manifest,
        &s3.indices,
        &tree_v3_frags,
        0,
    );
    assert_eq!(flat_v3.max_fragment_id, Some(0));

    // Re-insert -> allocates ID 1.
    let insert_1 = UserStep::new(
        "insert_1",
        add_fragment_actions(0, "data/id1.lance", 3, vec![FieldRef::Committed(0)]),
    );
    let (flat_v4, flat_v4_idx) =
        WorkingManifest::at_read_version(Arc::new(flat_v3), Vec::new(), &build_cfg)?
            .apply_step_checked(&insert_1)?
            .into_manifest()?;
    let mut c3 = tree_v3.begin_commit(CommitMode::Incremental);
    let t3 = Arc::new(c3.resolve_touched(&[]).await?.clone());
    let s4 = WorkingManifest::at_read_version_sparse(
        Arc::new(tree_v3_manifest),
        t3,
        Vec::new(),
        &build_cfg,
    )?
    .apply_step_checked(&insert_1)?
    .finish_sparse(None, None)
    .unwrap();
    let p4 = c3.prepare(s4.fragment_changes, tree_policy()).await?;
    let mut tree_v4_manifest = s4.manifest;
    tree_v4_manifest.fragment_tree = Some(p4.descriptor().clone());
    let tree_v4 = Arc::new(FragmentTree::open(ctx, &tree_v4_manifest, tree_cfg).await?);
    let tree_v4_frags = read_all_fragments(&FragmentSource::from_tree(tree_v4)).await?;
    assert_logical_parity(
        &flat_v4,
        &flat_v4_idx,
        &tree_v4_manifest,
        &s4.indices,
        &tree_v4_frags,
        0,
    );
    assert_eq!(flat_v4.fragments[0].id, 1);
    assert_eq!(flat_v4.max_fragment_id, Some(1));
    Ok(())
}
