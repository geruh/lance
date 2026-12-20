// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Differential correctness proof comparing full `WorkingManifest::finish`
//! against sparse `WorkingManifest::finish_sparse`, plus unit coverage for
//! `FragmentSource` and all explicit `ApplyError::Unsupported` refusals.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::DataType;
use futures::TryStreamExt;
use lance_core::datatypes::Field;
use lance_file::version::ConcreteFileVersion;
use roaring::RoaringBitmap;
use uuid::Uuid;

use super::{ApplyError, WorkingManifest};
use crate::feature_flags::{
    FLAG_DELETION_FILE_PATHS, FLAG_DELETION_FILES, FLAG_INLINE_DELETIONS,
    FLAG_NON_REUSABLE_FIELD_IDS, FLAG_OBJECT_METADATA, FLAG_SPILLED_ROW_LINEAGE,
    FLAG_STABLE_ROW_IDS, FLAG_UNSTABLE_DATA_OVERLAY_FILES,
};
use crate::format::{DataFile, DeletionFile, DeletionFileType, Fragment, IndexMetadata, Manifest};
use crate::fragment_metadata::{TouchedFragments, apply_actions};
use crate::fragment_source::FragmentSource;
use crate::transaction::action::test_support::{added_field, any_deletion_file, frag_reuse};
use crate::transaction::action::{
    Action, AddDataFile, AddField, AddFragment, AddFragmentParts, AlterField, DropField, FieldRef,
    Ref, RemoveFragment, ReserveFragmentIds, ReserveRowIds, SetDeletionFile, TrimFragReuse,
    UserStep,
};
use crate::transaction::test_support::default_build_config;

fn sparse_ready_manifest(fragment_count: u64, stable_row_ids: bool) -> Manifest {
    let mut manifest = frag_reuse::table(fragment_count, stable_row_ids);
    manifest.activate_non_reusable_field_ids();
    manifest.writer_feature_flags |= FLAG_NON_REUSABLE_FIELD_IDS;
    manifest
}

fn touched_from(manifest: &Manifest, ids: &[u64]) -> Arc<TouchedFragments> {
    let mut touched = TouchedFragments::default();
    for &id in ids {
        touched.ids.insert(id);
        if let Some(frag) = manifest.fragments.iter().find(|f| f.id == id) {
            touched.fragments.insert(id, frag.clone());
        }
    }
    Arc::new(touched)
}

fn add_fragment_with_file(local_frag: u32, path: &str, physical_rows: u64) -> Vec<Action> {
    vec![
        Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
            id: Ref::Local(local_frag),
            physical_rows,
            row_id_meta: None,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            clustering_id: None,
            metadata: Arc::new(HashMap::new()),
            data_change: true,
        })),
        Action::AddDataFile(
            AddDataFile::try_new_unchecked(
                Ref::Local(local_frag),
                DataFile::new(path, vec![], vec![0], ConcreteFileVersion::V2_0, None, None),
                vec![FieldRef::Committed(0)],
                None,
                true,
            )
            .unwrap(),
        ),
    ]
}

fn apply_full_and_sparse(
    base: Arc<Manifest>,
    indices: Vec<IndexMetadata>,
    touched_ids: &[u64],
    steps: Vec<UserStep>,
) -> (
    Manifest,
    Vec<IndexMetadata>,
    Vec<Fragment>,
    super::SparseCommitResult,
) {
    let config = default_build_config();
    let mut full =
        WorkingManifest::at_read_version(base.clone(), indices.clone(), &config).unwrap();
    let mut sparse = WorkingManifest::at_read_version_sparse(
        base.clone(),
        touched_from(&base, touched_ids),
        indices,
        &config,
    )
    .unwrap();
    for step in &steps {
        full.apply_step(step).unwrap();
        sparse.apply_step(step).unwrap();
    }
    let (full_manifest, full_indices) = full.finish(Some("proof"), Some("tx.txn"), None).unwrap();
    let sparse_result = sparse.finish_sparse(Some("proof"), Some("tx.txn")).unwrap();

    // Replay sparse storage actions onto base fragments and compare exact state.
    let mut map: BTreeMap<u64, Fragment> =
        base.fragments.iter().map(|f| (f.id, f.clone())).collect();
    apply_actions(
        &mut map,
        sparse_result.fragment_changes.fragment_actions_for_test(),
    )
    .unwrap();
    let replayed: Vec<Fragment> = map.into_values().collect();
    (full_manifest, full_indices, replayed, sparse_result)
}

fn assert_header_and_fragments_match(
    full_manifest: &Manifest,
    full_indices: &[IndexMetadata],
    replayed: &[Fragment],
    sparse: &super::SparseCommitResult,
) {
    assert_eq!(replayed, full_manifest.fragments.as_slice());
    assert!(sparse.manifest.fragments.is_empty());
    assert_eq!(sparse.indices, full_indices);
    assert_eq!(sparse.manifest.schema, full_manifest.schema);
    assert_eq!(sparse.manifest.version, full_manifest.version);
    assert_eq!(
        sparse.manifest.max_fragment_id,
        full_manifest.max_fragment_id
    );
    assert_eq!(
        sparse.manifest.max_allocated_field_id,
        full_manifest.max_allocated_field_id
    );
    assert_eq!(sparse.manifest.next_row_id, full_manifest.next_row_id);
    assert_eq!(sparse.manifest.tag, full_manifest.tag);
    assert_eq!(
        sparse.manifest.transaction_file,
        full_manifest.transaction_file
    );
    assert_eq!(
        sparse.manifest.reader_feature_flags & !FLAG_DELETION_FILES,
        full_manifest.reader_feature_flags & !FLAG_DELETION_FILES
    );
    assert_eq!(
        sparse.manifest.writer_feature_flags & !FLAG_DELETION_FILES,
        full_manifest.writer_feature_flags & !FLAG_DELETION_FILES
    );
}

#[test]
fn differential_append_delete_deletion_file_add_file_add_field_and_reservations() {
    let base = Arc::new(sparse_ready_manifest(8, true));
    let extra_field = added_field("extra");
    let steps = vec![
        UserStep::new(
            "add_field",
            vec![Action::AddField(AddField::new(0, extra_field))],
        ),
        UserStep::new(
            "add_data_file",
            vec![Action::AddDataFile(
                AddDataFile::try_new_unchecked(
                    Ref::Committed(2),
                    DataFile::new(
                        "data/extra-2.lance",
                        vec![],
                        vec![0],
                        ConcreteFileVersion::V2_0,
                        None,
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
            "set_deletion",
            vec![Action::SetDeletionFile(
                SetDeletionFile::try_new_unchecked(
                    Ref::Committed(3),
                    any_deletion_file(),
                    None,
                    true,
                )
                .unwrap(),
            )],
        ),
        UserStep::new(
            "remove",
            vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
                4,
            )))],
        ),
        UserStep::new("append", add_fragment_with_file(0, "data/new-8.lance", 5)),
        UserStep::new(
            "reserve",
            vec![
                Action::ReserveFragmentIds(ReserveFragmentIds::new(4)),
                Action::ReserveRowIds(ReserveRowIds::new(10)),
            ],
        ),
    ];

    let (full_manifest, full_indices, replayed, sparse) =
        apply_full_and_sparse(base, Vec::new(), &[2, 3, 4], steps);
    assert_header_and_fragments_match(&full_manifest, &full_indices, &replayed, &sparse);
    assert_eq!(
        sparse.manifest.next_fragment_id(),
        full_manifest.next_fragment_id()
    );
    // Deletion flag was turned ON by the dirty SetDeletionFile fragment.
    assert_ne!(
        sparse.manifest.reader_feature_flags & FLAG_DELETION_FILES,
        0
    );
    assert_ne!(
        sparse.manifest.writer_feature_flags & FLAG_DELETION_FILES,
        0
    );
}

#[test]
fn differential_multi_segment_index_retention_witness_and_emptied() {
    let base = Arc::new(sparse_ready_manifest(6, false));
    let seg_surviving = IndexMetadata {
        uuid: Uuid::from_u128(1),
        name: "idx".to_string(),
        fields: vec![0],
        dataset_version: 1,
        fragment_bitmap: Some(RoaringBitmap::from_iter([0, 1])),
        index_details: None,
        index_version: 0,
        created_at: None,
        base_id: None,
        files: None,
        local_fragment_aliases: BTreeMap::new(),
        covering_fields: Vec::new(),
        clustering_id: None,
        metadata: HashMap::new(),
        minor_version: 0,
    };
    let seg_emptied = IndexMetadata {
        uuid: Uuid::from_u128(2),
        fragment_bitmap: Some(RoaringBitmap::from_iter([2])),
        ..seg_surviving.clone()
    };
    let indices = vec![seg_surviving.clone(), seg_emptied];
    let remove_steps = vec![UserStep::new(
        "remove_0_and_2",
        vec![
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(0))),
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(2))),
        ],
    )];

    // Missing witness for fragment 1 must return Unsupported, never guess.
    let err = WorkingManifest::at_read_version_sparse(
        base.clone(),
        touched_from(&base, &[0, 2]),
        indices.clone(),
        &default_build_config(),
    )
    .unwrap();
    let mut missing_witness = err;
    missing_witness.apply_step(&remove_steps[0]).unwrap();
    let err = missing_witness.finish_sparse(None, None).unwrap_err();
    assert!(matches!(err, ApplyError::Unsupported(_)), "{err:?}");

    // With witness fragment 1 resolved, sparse matches full bit-for-bit.
    let (full_manifest, full_indices, replayed, sparse) =
        apply_full_and_sparse(base.clone(), indices.clone(), &[0, 1, 2], remove_steps);
    assert_header_and_fragments_match(&full_manifest, &full_indices, &replayed, &sparse);
    assert_eq!(sparse.indices.len(), 1);
    assert_eq!(sparse.indices[0].uuid, seg_surviving.uuid);

    // Emptied multi-segment index: remove both 0 and 1 (leaving 2 untouched)
    // and remove 2 as well -> keeps earliest created segment, matching full.
    let remove_all_indexed = vec![UserStep::new(
        "remove_all",
        vec![
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(0))),
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(1))),
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(2))),
        ],
    )];
    let (full_manifest, full_indices, replayed, sparse) =
        apply_full_and_sparse(base, indices, &[0, 1, 2], remove_all_indexed);
    assert_header_and_fragments_match(&full_manifest, &full_indices, &replayed, &sparse);
    assert_eq!(sparse.indices.len(), 1);
}

#[test]
fn differential_rebase_sparse_onto_concurrent_append() {
    let read_manifest = Arc::new(sparse_ready_manifest(4, true));
    let config = default_build_config();

    // Concurrent commit v1 -> v2 appends fragment 4.
    let mut concurrent =
        WorkingManifest::at_read_version(read_manifest.clone(), Vec::new(), &config).unwrap();
    concurrent
        .apply_step(&UserStep::new(
            "concurrent_append",
            add_fragment_with_file(0, "data/concurrent-4.lance", 3),
        ))
        .unwrap();
    let (v2_manifest, v2_indices) = concurrent.finish(None, Some("v2.txn"), None).unwrap();
    let v2 = Arc::new(v2_manifest);

    // Writer read v1, mutates fragment 1 and appends its own fragment.
    let writer_steps = vec![
        UserStep::new(
            "delete_in_1",
            vec![Action::SetDeletionFile(
                SetDeletionFile::try_new_unchecked(
                    Ref::Committed(1),
                    DeletionFile {
                        file_type: DeletionFileType::Bitmap,
                        read_version: 1,
                        id: 99,
                        num_deleted_rows: Some(1),
                        path: None,
                        inline: None,
                        base_id: None,
                    },
                    None,
                    true,
                )
                .unwrap(),
            )],
        ),
        UserStep::new(
            "writer_append",
            add_fragment_with_file(0, "data/writer.lance", 4),
        ),
    ];

    let mut full_rebase = WorkingManifest::new_for_test_rebase(
        v2.clone(),
        v2_indices.clone(),
        &config,
        &read_manifest,
    );
    let mut sparse_rebase = WorkingManifest::for_rebase_sparse(
        v2.clone(),
        touched_from(&v2, &[1]),
        v2_indices,
        &config,
        &read_manifest,
    )
    .unwrap();
    for step in &writer_steps {
        full_rebase.apply_step(step).unwrap();
        sparse_rebase.apply_step(step).unwrap();
    }
    let (full_m, full_i) = full_rebase.finish(None, Some("v3.txn"), None).unwrap();
    let sparse = sparse_rebase.finish_sparse(None, Some("v3.txn")).unwrap();
    let mut map: BTreeMap<u64, Fragment> = v2.fragments.iter().map(|f| (f.id, f.clone())).collect();
    apply_actions(
        &mut map,
        sparse.fragment_changes.fragment_actions_for_test(),
    )
    .unwrap();
    let replayed: Vec<Fragment> = map.into_values().collect();
    assert_header_and_fragments_match(&full_m, &full_i, &replayed, &sparse);
}

#[test]
fn sparse_commit_preserves_existing_fragment_derived_feature_flags() {
    let mut base = sparse_ready_manifest(2, true);
    let preserved = FLAG_DELETION_FILES
        | FLAG_INLINE_DELETIONS
        | FLAG_DELETION_FILE_PATHS
        | FLAG_STABLE_ROW_IDS
        | FLAG_UNSTABLE_DATA_OVERLAY_FILES
        | FLAG_SPILLED_ROW_LINEAGE;
    base.reader_feature_flags |= preserved;
    base.writer_feature_flags |= preserved | FLAG_OBJECT_METADATA;
    // Simulate a cold tree header whose manifest.fragments is empty.
    base.set_fragments(Arc::new(Vec::new()));
    let base = Arc::new(base);

    let mut sparse = WorkingManifest::at_read_version_sparse(
        base,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &default_build_config(),
    )
    .unwrap();
    sparse
        .apply_step(&UserStep::new(
            "append",
            add_fragment_with_file(0, "data/new.lance", 2),
        ))
        .unwrap();
    let result = sparse.finish_sparse(None, None).unwrap();
    assert_eq!(result.manifest.reader_feature_flags & preserved, preserved);
    assert_eq!(
        result.manifest.writer_feature_flags & (preserved | FLAG_OBJECT_METADATA),
        preserved | FLAG_OBJECT_METADATA
    );
}

#[test]
fn sparse_commit_rejects_global_operations_with_unsupported() {
    let config = default_build_config();

    // 1. Legacy reusable field IDs (max_allocated_field_id == None)
    let legacy = Arc::new(frag_reuse::table(2, false));
    let sparse = WorkingManifest::at_read_version_sparse(
        legacy,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    assert!(matches!(
        sparse.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));

    // 2. DropField (eager physical tombstoned-file removal)
    let mut base_with_two = sparse_ready_manifest(2, false);
    let mut second = added_field("b");
    second.id = 1;
    base_with_two.schema.fields.push(second);
    base_with_two.update_max_field_id();
    let base_with_two = Arc::new(base_with_two);
    let mut sparse = WorkingManifest::at_read_version_sparse(
        base_with_two.clone(),
        touched_from(&base_with_two, &[0]),
        Vec::new(),
        &config,
    )
    .unwrap();
    sparse
        .apply_step(&UserStep::new(
            "drop",
            vec![Action::DropField(DropField::new(FieldRef::Committed(1)))],
        ))
        .unwrap();
    assert!(matches!(
        sparse.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));

    // 3. AlterField growing required_field_ids
    let mut sparse = WorkingManifest::at_read_version_sparse(
        base_with_two.clone(),
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    sparse
        .apply_step(&UserStep::new(
            "make_required",
            vec![Action::AlterField(
                AlterField::new(FieldRef::Committed(1)).with_nullable(false),
            )],
        ))
        .unwrap();
    assert!(matches!(
        sparse.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));

    // 4. TrimFragReuse
    let mut sparse = WorkingManifest::at_read_version_sparse(
        base_with_two.clone(),
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    sparse
        .apply_step(&UserStep::new(
            "trim",
            vec![Action::TrimFragReuse(TrimFragReuse {})],
        ))
        .unwrap();
    assert!(matches!(
        sparse.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));

    // 5. range_segments false -> true opt-in
    let mut sparse = WorkingManifest::at_read_version_sparse(
        base_with_two,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    sparse.config_mut().insert(
        crate::transaction::manifest_build::RANGE_SEGMENTS_CONFIG_KEY.to_string(),
        "true".to_string(),
    );
    assert!(matches!(
        sparse.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));
}

#[tokio::test]
async fn fragment_source_flat_and_staged_lazy_drop_mask() {
    let mut base = sparse_ready_manifest(3, false);
    let mut second = Field::new_arrow("b", DataType::Int32, true).unwrap();
    second.id = 1;
    base.schema.fields.push(second);
    let frags: Vec<Fragment> = (0..3)
        .map(|id| {
            let mut f = Fragment::new(id);
            f.physical_rows = Some(10);
            f.files = vec![DataFile::new(
                format!("data/{id}.lance"),
                vec![0, 1],
                vec![0, 1],
                ConcreteFileVersion::V2_0,
                None,
                None,
            )];
            f
        })
        .collect();
    base.set_fragments(Arc::new(frags));
    base.max_fragment_id = Some(2);
    base.update_max_field_id();
    let base = Arc::new(base);

    let flat_source = FragmentSource::from_flat(base.fragments.clone(), base.max_fragment_id);
    assert!(flat_source.try_as_flat_slice().is_some());
    assert_eq!(flat_source.summary().total_fragments, Some(3));
    assert_eq!(flat_source.summary().total_physical_rows, Some(30));

    let mut working =
        WorkingManifest::at_read_version(base.clone(), Vec::new(), &default_build_config())
            .unwrap();
    working
        .apply_step(&UserStep::new(
            "drop_1",
            vec![Action::DropField(DropField::new(FieldRef::Committed(1)))],
        ))
        .unwrap();
    let staged = working.fragment_source(flat_source.clone());
    assert!(staged.try_as_flat_slice().is_none());

    let fetched = staged
        .get_many(&RoaringBitmap::from_iter([0, 2]))
        .await
        .unwrap();
    assert_eq!(fetched.len(), 2);
    assert_eq!(
        fetched[0].files[0].fields.as_ref(),
        &[0, super::TOMBSTONED_FIELD]
    );
    assert_eq!(
        fetched[1].files[0].fields.as_ref(),
        &[0, super::TOMBSTONED_FIELD]
    );
    // Held committed flat snapshot stays completely unmodified.
    let committed = flat_source
        .get_many(&RoaringBitmap::from_iter([0]))
        .await
        .unwrap();
    assert_eq!(committed[0].files[0].fields.as_ref(), &[0, 1]);

    // scan_batches rejects batch_size == 0.
    let err = flat_source
        .scan_batches(None, 0)
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("batch_size >= 1"), "{err}");

    let batches = staged
        .scan_batches(Some(1), 2)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].len(), 2);
    assert_eq!(batches[0][0].id, 1);
    assert_eq!(batches[0][1].id, 2);
}

#[test]
fn sparse_timestamp_matches_full_manifest() {
    let base = Arc::new(sparse_ready_manifest(3, true));
    let ts_nanos: u128 = 1_700_000_000_123_456_789;
    let config = default_build_config().with_timestamp_nanos(ts_nanos);
    let step = UserStep::new("append", add_fragment_with_file(0, "data/new.lance", 4));

    let mut full = WorkingManifest::at_read_version(base.clone(), Vec::new(), &config).unwrap();
    let mut sparse = WorkingManifest::at_read_version_sparse(
        base,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    full.apply_step(&step).unwrap();
    sparse.apply_step(&step).unwrap();

    let (full_m, _) = full.finish(Some("ts"), Some("tx.txn"), None).unwrap();
    let sparse_r = sparse.finish_sparse(Some("ts"), Some("tx.txn")).unwrap();
    assert_eq!(full_m.timestamp_nanos, ts_nanos);
    assert_eq!(sparse_r.manifest.timestamp_nanos, ts_nanos);
}

#[test]
fn sparse_stable_row_id_all_or_nothing_matches_full() {
    let config = default_build_config();
    let row_id_meta = crate::format::RowIdMeta::Inline(
        crate::rowids::write_row_ids(&crate::rowids::RowIdSequence::from(&[0, 1][..])).into(),
    );

    // 1. Empty non-stable base + mixed (one with row_id_meta, one without) -> both reject.
    let mut empty_base = sparse_ready_manifest(0, false);
    empty_base.max_fragment_id = None;
    let empty_base = Arc::new(empty_base);
    let mixed_step = UserStep::new(
        "mixed_row_ids",
        vec![
            Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
                id: Ref::Local(0),
                physical_rows: 2,
                row_id_meta: Some(row_id_meta.clone()),
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                clustering_id: None,
                metadata: Arc::new(HashMap::new()),
                data_change: true,
            })),
            Action::AddDataFile(
                AddDataFile::try_new_unchecked(
                    Ref::Local(0),
                    DataFile::new(
                        "data/a.lance",
                        vec![],
                        vec![0],
                        ConcreteFileVersion::V2_0,
                        None,
                        None,
                    ),
                    vec![FieldRef::Committed(0)],
                    None,
                    true,
                )
                .unwrap(),
            ),
            Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
                id: Ref::Local(1),
                physical_rows: 2,
                row_id_meta: None,
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                clustering_id: None,
                metadata: Arc::new(HashMap::new()),
                data_change: true,
            })),
            Action::AddDataFile(
                AddDataFile::try_new_unchecked(
                    Ref::Local(1),
                    DataFile::new(
                        "data/b.lance",
                        vec![],
                        vec![0],
                        ConcreteFileVersion::V2_0,
                        None,
                        None,
                    ),
                    vec![FieldRef::Committed(0)],
                    None,
                    true,
                )
                .unwrap(),
            ),
        ],
    );

    let mut full =
        WorkingManifest::at_read_version(empty_base.clone(), Vec::new(), &config).unwrap();
    let mut sparse = WorkingManifest::at_read_version_sparse(
        empty_base.clone(),
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    full.apply_step(&mixed_step).unwrap();
    sparse.apply_step(&mixed_step).unwrap();
    let full_err = full.finish(None, None, None).unwrap_err();
    let sparse_err = sparse.finish_sparse(None, None).unwrap_err();
    assert!(
        matches!(
            full_err,
            ApplyError::Rejected { ref error, .. }
                if error.to_string().contains("All fragments must have row ids")
        ),
        "{full_err:?}"
    );
    assert!(
        matches!(
            sparse_err,
            ApplyError::Rejected { ref error, .. }
                if error.to_string().contains("All fragments must have row ids")
        ),
        "{sparse_err:?}"
    );

    // 2. Empty non-stable base + all dirty have row_id_meta -> both enable FLAG_STABLE_ROW_IDS.
    let all_with_row_ids = UserStep::new(
        "all_row_ids",
        vec![
            Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
                id: Ref::Local(0),
                physical_rows: 2,
                row_id_meta: Some(row_id_meta),
                last_updated_at_version_meta: None,
                created_at_version_meta: None,
                clustering_id: None,
                metadata: Arc::new(HashMap::new()),
                data_change: true,
            })),
            Action::AddDataFile(
                AddDataFile::try_new_unchecked(
                    Ref::Local(0),
                    DataFile::new(
                        "data/a.lance",
                        vec![],
                        vec![0],
                        ConcreteFileVersion::V2_0,
                        None,
                        None,
                    ),
                    vec![FieldRef::Committed(0)],
                    None,
                    true,
                )
                .unwrap(),
            ),
        ],
    );
    let mut full =
        WorkingManifest::at_read_version(empty_base.clone(), Vec::new(), &config).unwrap();
    let mut sparse = WorkingManifest::at_read_version_sparse(
        empty_base,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    full.apply_step(&all_with_row_ids).unwrap();
    sparse.apply_step(&all_with_row_ids).unwrap();
    let (full_m, _) = full.finish(None, None, None).unwrap();
    let sparse_r = sparse.finish_sparse(None, None).unwrap();
    assert_ne!(full_m.reader_feature_flags & FLAG_STABLE_ROW_IDS, 0);
    assert_ne!(
        sparse_r.manifest.reader_feature_flags & FLAG_STABLE_ROW_IDS,
        0
    );
    assert_ne!(
        sparse_r.manifest.writer_feature_flags & FLAG_STABLE_ROW_IDS,
        0
    );

    // 3. Non-empty non-stable base + dirty fragment with row_id_meta -> sparse refuses Unsupported.
    let nonempty = Arc::new(sparse_ready_manifest(2, false));
    let mut sparse = WorkingManifest::at_read_version_sparse(
        nonempty,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    sparse.apply_step(&all_with_row_ids).unwrap();
    assert!(matches!(
        sparse.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));
}

#[test]
fn sparse_multi_segment_index_with_stale_empty_segment() {
    let base = Arc::new(sparse_ready_manifest(4, false));
    let seg_live = IndexMetadata {
        uuid: Uuid::from_u128(10),
        name: "idx".to_string(),
        fields: vec![0],
        dataset_version: 2,
        fragment_bitmap: Some(RoaringBitmap::from_iter([0, 1])),
        index_details: None,
        index_version: 0,
        created_at: chrono::DateTime::from_timestamp(200, 0),
        base_id: None,
        files: None,
        local_fragment_aliases: BTreeMap::new(),
        covering_fields: Vec::new(),
        clustering_id: None,
        metadata: HashMap::new(),
        minor_version: 0,
    };
    // Pre-existing stale-empty segment whose bitmap references non-existent fragment 99.
    let seg_stale = IndexMetadata {
        uuid: Uuid::from_u128(11),
        dataset_version: 1,
        created_at: chrono::DateTime::from_timestamp(100, 0),
        fragment_bitmap: Some(RoaringBitmap::from_iter([99])),
        ..seg_live.clone()
    };
    let indices = vec![seg_live, seg_stale.clone()];
    let remove_step = UserStep::new(
        "remove_0_and_1",
        vec![
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(0))),
            Action::RemoveFragment(RemoveFragment::new(Ref::Committed(1))),
        ],
    );

    // Without resolving 99 in TouchedFragments, sparse MUST return Unsupported
    // rather than assuming the non-intersecting stale segment is non-empty.
    let mut missing_stale = WorkingManifest::at_read_version_sparse(
        base.clone(),
        touched_from(&base, &[0, 1]),
        indices.clone(),
        &default_build_config(),
    )
    .unwrap();
    missing_stale.apply_step(&remove_step).unwrap();
    assert!(matches!(
        missing_stale.finish_sparse(None, None).unwrap_err(),
        ApplyError::Unsupported(_)
    ));

    // With 99 resolved (absent) in TouchedFragments, sparse matches full identically.
    let (full_m, full_i, replayed, sparse) =
        apply_full_and_sparse(base, indices, &[0, 1, 99], vec![remove_step]);
    assert_header_and_fragments_match(&full_m, &full_i, &replayed, &sparse);
    assert_eq!(sparse.indices.len(), 1);
    assert_eq!(sparse.indices[0].uuid, seg_stale.uuid);
}

#[test]
fn sparse_validate_step_invariants_does_not_skip_empty_dirty_or_schema() {
    let base = Arc::new(sparse_ready_manifest(3, false));
    let config = default_build_config();

    // Empty dirty fragment set still runs incremental validation (e.g. bad index segment set).
    let mut base_with_two = sparse_ready_manifest(2, false);
    let mut second = added_field("b");
    second.id = 1;
    base_with_two.schema.fields.push(second);
    base_with_two.update_max_field_id();
    let base_with_two = Arc::new(base_with_two);

    let working = WorkingManifest::at_read_version_sparse(
        base_with_two,
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    // Schema change requiring full inventory (DropField) must fail during apply_step_checked.
    let err = working
        .apply_step_checked(&UserStep::new(
            "drop",
            vec![Action::DropField(DropField::new(FieldRef::Committed(1)))],
        ))
        .err()
        .expect("DropField must be rejected by sparse validate_step_invariants");
    assert!(err.to_string().contains("DropField"), "{err}");

    // Empty dirty set with a valid fragment removal still succeeds cleanly.
    let working = WorkingManifest::at_read_version_sparse(
        base.clone(),
        touched_from(&base, &[0]),
        Vec::new(),
        &config,
    )
    .unwrap();
    let next = working
        .apply_step_checked(&UserStep::new(
            "remove_0",
            vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
                0,
            )))],
        ))
        .unwrap();
    assert!(next.finish_sparse(None, None).is_ok());

    // Making a nullable field non-nullable has empty dirty_fragments but must fail in validate_step_invariants.
    let mut base_nullable = sparse_ready_manifest(2, false);
    let mut col = added_field("c");
    col.id = 1;
    col.nullable = true;
    base_nullable.schema.fields.push(col);
    base_nullable.update_max_field_id();
    let working = WorkingManifest::at_read_version_sparse(
        Arc::new(base_nullable),
        Arc::new(TouchedFragments::default()),
        Vec::new(),
        &config,
    )
    .unwrap();
    let err = working
        .apply_step_checked(&UserStep::new(
            "make_required",
            vec![Action::AlterField(
                AlterField::new(FieldRef::Committed(1)).with_nullable(false),
            )],
        ))
        .err()
        .expect("AlterField tightening nullability must fail in sparse validate_step_invariants");
    assert!(err.to_string().contains("required"), "{err}");
}

#[test]
fn empty_table_summary_watermarks_stay_exact() {
    let empty_source = FragmentSource::from_flat(Arc::new(Vec::new()), None);
    assert_eq!(empty_source.summary().total_fragments, Some(0));
    assert_eq!(empty_source.summary().next_fragment_id, Some(0));

    let mut base = sparse_ready_manifest(0, false);
    base.max_fragment_id = None;
    let base = Arc::new(base);
    let config = default_build_config();

    // No-op removal of absent fragment keeps next_fragment_id == Some(0).
    let mut noop_working =
        WorkingManifest::at_read_version(base.clone(), Vec::new(), &config).unwrap();
    noop_working.fragments.remove(0);
    let noop_staged = noop_working.fragment_source(empty_source.clone());
    assert_eq!(noop_staged.summary().total_fragments, Some(0));
    assert_eq!(noop_staged.summary().next_fragment_id, Some(0));

    // Inserting fragment ID 0 advances next_fragment_id to Some(1).
    let insert_0 = UserStep::new("insert_0", add_fragment_with_file(0, "data/0.lance", 2));
    let mut w1 = WorkingManifest::at_read_version(base, Vec::new(), &config).unwrap();
    w1.apply_step(&insert_0).unwrap();
    let staged_1 = w1.fragment_source(empty_source);
    assert_eq!(staged_1.summary().total_fragments, Some(1));
    assert_eq!(staged_1.summary().next_fragment_id, Some(1));

    // After committing ID 0 and removing it, max_fragment_id stays 0 -> next_fragment_id == Some(1).
    let (v2, _) = w1.finish(None, None, None).unwrap();
    assert_eq!(v2.max_fragment_id, Some(0));
    let v2 = Arc::new(v2);
    let v2_source = FragmentSource::from_flat(v2.fragments.clone(), v2.max_fragment_id);
    let mut w2 = WorkingManifest::at_read_version(v2, Vec::new(), &config).unwrap();
    w2.apply_step(&UserStep::new(
        "remove_0",
        vec![Action::RemoveFragment(RemoveFragment::new(Ref::Committed(
            0,
        )))],
    ))
    .unwrap();
    let staged_removed = w2.fragment_source(v2_source);
    assert_eq!(staged_removed.summary().total_fragments, Some(0));
    assert_eq!(staged_removed.summary().next_fragment_id, Some(1));

    // Re-inserting allocates ID 1 -> next_fragment_id == Some(2).
    w2.apply_step(&UserStep::new(
        "insert_1",
        add_fragment_with_file(0, "data/1.lance", 3),
    ))
    .unwrap();
    let (v3, _) = w2.finish(None, None, None).unwrap();
    assert_eq!(v3.fragments.len(), 1);
    assert_eq!(v3.fragments[0].id, 1);
    assert_eq!(v3.max_fragment_id, Some(1));
    assert_eq!(v3.next_fragment_id(), 2);
}

#[tokio::test]
async fn staged_changes_resolve_created_at_versions_from_source_without_built_manifest() {
    let base = Arc::new(sparse_ready_manifest(3, true));
    let base_source = FragmentSource::from_flat(base.fragments.clone(), base.max_fragment_id);
    let changes =
        crate::transaction::StagedChanges::new(base, Vec::new(), &default_build_config()).unwrap();
    assert!(!changes.has_cached_manifest());

    let mut rewritten = Fragment::new(0);
    rewritten.physical_rows = Some(1);
    rewritten.row_id_meta = Some(crate::format::RowIdMeta::Inline(
        crate::rowids::write_row_ids(&crate::rowids::RowIdSequence::from(&[0u64][..])).into(),
    ));
    let candidates = RoaringBitmap::from_iter([0]);
    let mut batch = vec![rewritten];
    changes
        .resolve_created_at_versions_from_source(base_source, Some(&candidates), &mut batch)
        .await
        .unwrap();
    assert!(!changes.has_cached_manifest());
    assert!(batch[0].created_at_version_meta.is_some());
}
