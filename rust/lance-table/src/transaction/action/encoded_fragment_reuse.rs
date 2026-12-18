// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Action commits reuse encoded fragment bytes for fragments the set did not
//! rewrite. Each case warms the cache by encoding the base, applies the
//! actions, then encodes again and checks the carried bytes against a fresh
//! prost encode.

use super::{
    Action, AddBase, AddDataFile, AddField, AddFragment, AddFragmentParts, AddOverlays,
    CompositeOperation, ConfigUpdate, DropField, FieldRef, Ref, RemoveFragment, SetDeletionFile,
    TombstoneFieldData, UserStep, WorkingManifest,
};
use crate::feature_flags::{
    FLAG_DELETION_FILE_PATHS, FLAG_STABLE_ROW_IDS, FLAG_UNSTABLE_DATA_OVERLAY_FILES,
};
use crate::format::overlay::{DataOverlayFile, OverlayCoverage};
use crate::format::{
    BasePath, DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, IndexMetadata,
    Manifest, RowIdMeta, pb,
};
use crate::io::manifest::encode_manifest_for_test;
use crate::rowids::{RowIdSequence, write_row_ids};
use crate::system_index::mem_wal::{
    CompactedSsTable, IndexCatchupProgress, MEM_WAL_INDEX_NAME, MemWalIndexDetails,
    new_mem_wal_index_meta,
};
use crate::transaction::test_support::{default_build_config, sample_index_metadata};
use crate::transaction::{
    Operation, RANGE_SEGMENTS_CONFIG_KEY, ReadVersionState, Transaction, UpdateMap,
};
use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::datatypes::{Field, Schema};
use lance_file::version::ConcreteFileVersion;
use prost::Message;
use roaring::RoaringBitmap;
use std::collections::HashMap;
use std::num::NonZero;
use std::sync::Arc;
use std::time::Instant;
use uuid::Uuid;

fn fragment(id: u64) -> Fragment {
    let mut fragment = Fragment::new(id).with_physical_rows(100);
    fragment.files.push(DataFile::new(
        format!("data/{id}.lance"),
        vec![0],
        vec![0],
        ConcreteFileVersion::V2_0,
        NonZero::new(1000 + id),
        None,
    ));
    fragment
}

fn table(n: u64) -> Manifest {
    let arrow = ArrowSchema::new(vec![ArrowField::new("a", DataType::Int32, true)]);
    let mut manifest = Manifest::new(
        Schema::try_from(&arrow).unwrap(),
        Arc::new((0..n).map(fragment).collect()),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    manifest.update_max_fragment_id();
    manifest
}

fn empty_data_file(path: &str) -> DataFile {
    DataFile::new(
        path,
        vec![],
        vec![0],
        ConcreteFileVersion::V2_0,
        NonZero::new(4096),
        None,
    )
}

fn add_fragment(id: Ref, path: &str) -> Vec<Action> {
    add_fragment_with_row_ids(id, path, None)
}

fn add_fragment_with_row_ids(id: Ref, path: &str, row_id_meta: Option<RowIdMeta>) -> Vec<Action> {
    vec![
        Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
            id,
            physical_rows: 100,
            row_id_meta,
            last_updated_at_version_meta: None,
            created_at_version_meta: None,
            clustering_id: None,
            metadata: Default::default(),
            data_change: true,
        })),
        Action::AddDataFile(
            AddDataFile::try_new_unchecked(
                id,
                empty_data_file(path),
                vec![FieldRef::Committed(0)],
                None,
                true,
            )
            .unwrap(),
        ),
    ]
}

fn inline_range(start: u64, len: u64) -> RowIdMeta {
    RowIdMeta::Inline(write_row_ids(&RowIdSequence::from(start..start + len)).into())
}

/// Stable-row-id table with contiguous inline sequences and range segments on.
fn range_segment_table(n: u64) -> Manifest {
    let arrow = ArrowSchema::new(vec![ArrowField::new("a", DataType::Int32, true)]);
    let fragments: Vec<Fragment> = (0..n)
        .map(|id| {
            let mut fragment = fragment(id);
            fragment.row_id_meta = Some(inline_range(id * 100, 100));
            fragment
        })
        .collect();
    let mut manifest = Manifest::new(
        Schema::try_from(&arrow).unwrap(),
        Arc::new(fragments),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    manifest.reader_feature_flags = FLAG_STABLE_ROW_IDS;
    manifest.writer_feature_flags = FLAG_STABLE_ROW_IDS;
    manifest.next_row_id = n * 100;
    manifest
        .config
        .insert(RANGE_SEGMENTS_CONFIG_KEY.to_string(), "true".to_string());
    manifest.update_max_fragment_id();
    manifest
}

fn deletion(fragment_id: u64) -> Action {
    Action::SetDeletionFile(
        SetDeletionFile::try_new_unchecked(
            Ref::Committed(fragment_id),
            DeletionFile {
                read_version: 1,
                id: fragment_id,
                file_type: DeletionFileType::Array,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            },
            None,
            true,
        )
        .unwrap(),
    )
}

fn config_update() -> Action {
    Action::ConfigUpdate(ConfigUpdate::default().with_config(UpdateMap {
        update_entries: vec![("custom.key", "value").into()],
        replace: false,
    }))
}

fn warm(manifest: &mut Manifest) {
    encode_manifest_for_test(manifest).unwrap();
    assert!(
        manifest.encoded_fragments().is_some(),
        "encoding the base should cache its fragments"
    );
}

fn commit(base: &Manifest, steps: Vec<UserStep>) -> Manifest {
    let (manifest, _) = Transaction::new(
        base.version,
        Operation::CompositeOperation(CompositeOperation::new(steps)),
        None,
    )
    .build_manifest(
        Some(base),
        Vec::new(),
        "tx.txn",
        &default_build_config(),
    )
    .unwrap();
    manifest
}

fn reused_ids(manifest: &Manifest) -> Vec<u64> {
    let encoded = manifest
        .encoded_fragments()
        .expect("unchanged fragments should have been carried");
    assert_eq!(encoded.len(), manifest.fragments.len());
    manifest
        .fragments
        .iter()
        .zip(encoded)
        .filter_map(|(fragment, bytes)| bytes.as_ref().map(|_| fragment.id))
        .collect()
}

/// Carried bytes decode to a fresh encode of that fragment, and the manifest
/// message decodes to the same logical manifest prost would write.
fn prove(manifest: &mut Manifest) {
    let encoded = manifest
        .encoded_fragments()
        .expect("cache")
        .to_vec();
    for (fragment, bytes) in manifest.fragments.iter().zip(encoded) {
        let Some(bytes) = bytes else {
            continue;
        };
        let carried = pb::DataFragment::decode(bytes.as_ref()).unwrap();
        assert_eq!(
            carried,
            pb::DataFragment::from(fragment),
            "fragment {} reused bytes that are not its own",
            fragment.id
        );
    }

    let message = encode_manifest_for_test(manifest).unwrap();
    let len = u32::from_le_bytes(message[..4].try_into().unwrap()) as usize;
    assert_eq!(len, message.len() - 4);
    let decoded = pb::Manifest::decode(&message[4..]).unwrap();
    assert_eq!(decoded, pb::Manifest::from(&*manifest));
}

fn best_encode_us(manifest: &Manifest) -> u128 {
    let mut best = u128::MAX;
    for _ in 0..10 {
        let mut copy = manifest.clone();
        let start = Instant::now();
        encode_manifest_for_test(&mut copy).unwrap();
        best = best.min(start.elapsed().as_micros());
    }
    best
}

#[test]
fn test_append_reencodes_only_the_new_fragment() {
    for n in [8u64, 256] {
        let mut base = table(n);
        warm(&mut base);
        let mut next = commit(
            &base,
            vec![UserStep::new(
                "append",
                add_fragment(Ref::Local(0), "data/new.lance"),
            )],
        );
        let reused = reused_ids(&next);
        assert_eq!(
            reused,
            (0..n).collect::<Vec<_>>(),
            "n={n}: an append re-encodes the new fragment only"
        );
        assert!(next.fragments.iter().any(|fragment| fragment.id == n));
        if n == 256 {
            let warm_manifest = next.clone();
            let mut cold = next.clone();
            cold.set_encoded_fragments(vec![None; cold.fragments.len()], 0);
            let reuse_us = best_encode_us(&warm_manifest);
            let full_us = best_encode_us(&cold);
            println!(
                "af011 composite encode n=256 fragments={} reused={} encoded={} full_us={full_us} reuse_us={reuse_us}",
                next.fragments.len(),
                reused.len(),
                next.fragments.len() - reused.len(),
            );
        }
        prove(&mut next);
    }
}

#[test]
fn test_deletion_file_reencodes_that_fragment_only() {
    let mut base = table(8);
    warm(&mut base);
    let mut next = commit(&base, vec![UserStep::new("delete", vec![deletion(3)])]);
    assert_eq!(reused_ids(&next), vec![0, 1, 2, 4, 5, 6, 7]);
    assert!(next.fragments[3].deletion_file.is_some());
    prove(&mut next);
}

#[test]
fn test_overlay_reencodes_that_fragment_only() {
    let mut base = table(8);
    warm(&mut base);
    let overlay = DataOverlayFile {
        data_file: DataFile::new(
            "overlay.lance",
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_0,
            NonZero::new(128),
            None,
        ),
        coverage: OverlayCoverage::dense(RoaringBitmap::from_iter([0u32])),
        committed_version: 0,
    };
    let mut next = commit(
        &base,
        vec![UserStep::new(
            "overlay",
            vec![Action::AddOverlays(AddOverlays::new_unchecked(
                Ref::Committed(2),
                vec![overlay],
            ))],
        )],
    );
    assert_eq!(reused_ids(&next), vec![0, 1, 3, 4, 5, 6, 7]);
    assert_eq!(next.fragments[2].overlays.len(), 1);
    prove(&mut next);
}

#[test]
fn test_data_file_replacement_reencodes_that_fragment_only() {
    let mut base = table(8);
    warm(&mut base);
    let mut next = commit(
        &base,
        vec![UserStep::new(
            "replace",
            vec![
                Action::TombstoneFieldData(TombstoneFieldData::new_unchecked(
                    Ref::Committed(4),
                    vec![FieldRef::Committed(0)],
                    true,
                )),
                Action::AddDataFile(
                    AddDataFile::try_new_unchecked(
                        Ref::Committed(4),
                        empty_data_file("data/replaced.lance"),
                        vec![FieldRef::Committed(0)],
                        None,
                        true,
                    )
                    .unwrap(),
                ),
            ],
        )],
    );
    assert_eq!(reused_ids(&next), vec![0, 1, 2, 3, 5, 6, 7]);
    assert_eq!(next.fragments[4].files[0].path, "data/replaced.lance");
    prove(&mut next);
}

#[test]
fn test_two_steps_reencode_both_changed_fragments() {
    let mut base = table(8);
    warm(&mut base);
    let mut next = commit(
        &base,
        vec![
            UserStep::new("append", add_fragment(Ref::Local(0), "data/new.lance")),
            UserStep::new("delete", vec![deletion(3)]),
        ],
    );
    assert_eq!(reused_ids(&next), vec![0, 1, 2, 4, 5, 6, 7]);
    assert!(next.fragments.iter().any(|fragment| fragment.id == 8));
    assert!(
        next.fragments
            .iter()
            .find(|fragment| fragment.id == 3)
            .unwrap()
            .deletion_file
            .is_some()
    );
    prove(&mut next);
}

#[test]
fn test_schema_and_config_reuse_every_fragment() {
    let mut base = table(8);
    warm(&mut base);

    let mut config = commit(&base, vec![UserStep::new("config", vec![config_update()])]);
    assert_eq!(config.config.get("custom.key").map(String::as_str), Some("value"));
    assert_eq!(reused_ids(&config), (0..8).collect::<Vec<_>>());
    prove(&mut config);

    let mut schema_meta = commit(
        &base,
        vec![UserStep::new(
            "schema-meta",
            vec![Action::ConfigUpdate(
                ConfigUpdate::default().with_schema_metadata(UpdateMap {
                    update_entries: vec![("comment", "kept").into()],
                    replace: false,
                }),
            )],
        )],
    );
    assert_eq!(
        schema_meta.schema.metadata.get("comment").map(String::as_str),
        Some("kept")
    );
    assert_eq!(reused_ids(&schema_meta), (0..8).collect::<Vec<_>>());
    prove(&mut schema_meta);

    let field = Field::try_from(ArrowField::new("extra", DataType::Int32, true)).unwrap();
    let mut added = commit(
        &base,
        vec![UserStep::new(
            "add-field",
            vec![Action::AddField(AddField::new(0, field))],
        )],
    );
    assert!(added.schema.field("extra").is_some());
    assert_eq!(reused_ids(&added), (0..8).collect::<Vec<_>>());
    prove(&mut added);
}

/// Dropping a field rewrites the field list of every v2 file that stored it.
/// A fragment that never stored the field keeps its bytes.
#[test]
fn test_drop_field_reencodes_only_fragments_whose_files_change() {
    let arrow = ArrowSchema::new(vec![
        ArrowField::new("a", DataType::Int32, true),
        ArrowField::new("b", DataType::Int32, true),
    ]);
    let mut fragments = Vec::new();
    for id in 0..7 {
        let mut fragment = Fragment::new(id).with_physical_rows(100);
        fragment.files.push(DataFile::new(
            format!("data/{id}.lance"),
            vec![0, 1],
            vec![0, 1],
            ConcreteFileVersion::V2_0,
            NonZero::new(2000 + id),
            None,
        ));
        fragments.push(fragment);
    }
    let mut only_b = Fragment::new(7).with_physical_rows(100);
    only_b.files.push(DataFile::new(
        "data/7.lance",
        vec![1],
        vec![0],
        ConcreteFileVersion::V2_0,
        NonZero::new(2007),
        None,
    ));
    fragments.push(only_b);
    let mut base = Manifest::new(
        Schema::try_from(&arrow).unwrap(),
        Arc::new(fragments),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    base.update_max_fragment_id();
    warm(&mut base);

    let mut next = commit(
        &base,
        vec![UserStep::new(
            "drop",
            vec![Action::DropField(DropField::new(FieldRef::Committed(0)))],
        )],
    );
    assert!(next.schema.field_by_id(0).is_none());
    assert_eq!(
        next.fragments[0].files[0].fields.as_ref(),
        &[-2, 1],
        "a v2 file that stored the dropped field is rewritten"
    );
    assert_eq!(next.fragments[7].files[0].fields.as_ref(), &[1]);
    assert_eq!(reused_ids(&next), vec![7]);
    prove(&mut next);
}

#[test]
fn test_tombstoned_data_file_cleanup_reencodes_that_fragment() {
    let mut base = table(8);
    Arc::make_mut(&mut base.fragments)[2].files.push(DataFile::new(
        "data/dead.lance",
        vec![-2],
        vec![0],
        ConcreteFileVersion::V2_0,
        NonZero::new(32),
        None,
    ));
    warm(&mut base);

    let mut next = commit(&base, vec![UserStep::new("config", vec![config_update()])]);
    assert_eq!(next.fragments[2].files.len(), 1);
    assert_eq!(reused_ids(&next), vec![0, 1, 3, 4, 5, 6, 7]);
    prove(&mut next);
}

/// A fragment added at an id the previous manifest already published must not
/// keep that id's old bytes. A reserved id that no fragment holds is encoded
/// on its own, and the old fragments stay on their own ids.
#[test]
fn test_reclaimed_and_reserved_ids_do_not_reuse_another_fragment() {
    let mut base = table(8);
    warm(&mut base);
    let old_path = base.fragments[0].files[0].path.clone();
    let mut reclaimed = commit(
        &base,
        vec![UserStep::new(
            "reclaim-zero",
            vec![
                Action::RemoveFragment(RemoveFragment::new(Ref::Committed(0))),
            ]
            .into_iter()
            .chain(add_fragment(Ref::Committed(0), "data/reclaimed.lance"))
            .collect(),
        )],
    );
    assert_eq!(reused_ids(&reclaimed), (1..8).collect::<Vec<_>>());
    let fragment_zero = reclaimed
        .fragments
        .iter()
        .find(|fragment| fragment.id == 0)
        .unwrap();
    assert_eq!(fragment_zero.files[0].path, "data/reclaimed.lance");
    assert_ne!(fragment_zero.files[0].path, old_path);
    prove(&mut reclaimed);

    let mut reserved = table(8);
    reserved.max_fragment_id = Some(10);
    warm(&mut reserved);
    let mut claimed = commit(
        &reserved,
        vec![UserStep::new(
            "claim-9",
            add_fragment(Ref::Committed(9), "data/reserved.lance"),
        )],
    );
    assert!(claimed.fragments.iter().any(|fragment| fragment.id == 9));
    assert_eq!(reused_ids(&claimed), (0..8).collect::<Vec<_>>());
    prove(&mut claimed);
}

#[test]
fn test_rebase_reuses_untouched_fragments_of_the_landing_manifest() {
    let mut read = table(8);
    warm(&mut read);
    let mut current = commit(
        &read,
        vec![UserStep::new(
            "concurrent",
            add_fragment(Ref::Local(0), "data/concurrent.lance"),
        )],
    );
    warm(&mut current);
    let concurrent_id = current.fragments.last().unwrap().id;
    assert_eq!(concurrent_id, 8);

    let (mut rebased, _) = Transaction::new(
        read.version,
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
            "delete",
            vec![deletion(1)],
        )])),
        None,
    )
    .build_manifest_with_read_version(
        Some(&current),
        Vec::new(),
        "rebased.txn",
        &default_build_config(),
        Some(ReadVersionState {
            manifest: &read,
            indices: &[],
        }),
    )
    .unwrap();

    let reused = reused_ids(&rebased);
    assert!(
        !reused.contains(&1),
        "the fragment this set rewrote is encoded again"
    );
    assert!(
        reused.contains(&concurrent_id),
        "a fragment added by the landing manifest is left untouched"
    );
    assert_eq!(reused, vec![0, 2, 3, 4, 5, 6, 7, 8]);
    prove(&mut rebased);
}

/// With range segments already on, an append whose new inline sequence needs no
/// rewrite must not `Arc::make_mut` the fragment list: the AF-011 cache survives
/// and untouched fragments are copied. Row ids are assigned at finish (no
/// pre-supplied sequence), so they are contiguous and already optimal.
#[test]
fn test_range_segments_append_reuses_untouched_fragments() {
    for n in [8u64, 256] {
        let mut base = range_segment_table(n);
        warm(&mut base);
        let mut next = commit(
            &base,
            vec![UserStep::new(
                "append",
                add_fragment_with_row_ids(Ref::Local(0), "data/new.lance", None),
            )],
        );
        let reused = reused_ids(&next);
        assert_eq!(
            reused,
            (0..n).collect::<Vec<_>>(),
            "n={n}: range-segment append must reuse every existing fragment"
        );
        assert!(next.fragments.iter().any(|fragment| fragment.id == n));
        if n == 256 {
            let warm_manifest = next.clone();
            let mut cold = next.clone();
            cold.set_encoded_fragments(vec![None; cold.fragments.len()], 0);
            let reuse_us = best_encode_us(&warm_manifest);
            let full_us = best_encode_us(&cold);
            println!(
                "af011 range-segment append n=256 fragments={} reused={} encoded={} full_us={full_us} reuse_us={reuse_us}",
                next.fragments.len(),
                reused.len(),
                next.fragments.len() - reused.len(),
            );
        }
        prove(&mut next);
    }
}

/// Enabling range segments rewrites only fragments whose inline bytes change.
/// Reusing a pre-rewrite encoding for a rewritten fragment would publish stale
/// `row_id_meta` (wide `Range` runs a reader folds across a gap).
#[test]
fn test_enabling_range_segments_rebinds_only_rewritten_fragments() {
    let arrow = ArrowSchema::new(vec![ArrowField::new("a", DataType::Int32, true)]);
    let mut contiguous = fragment(0);
    contiguous.row_id_meta = Some(inline_range(0, 100));
    let mut gapped = fragment(1);
    let mut gapped_ids = RowIdSequence::from(0u64..100);
    gapped_ids.extend(RowIdSequence::from(1_000_000u64..1_000_100));
    gapped.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&gapped_ids).into()));
    gapped.physical_rows = Some(200);
    let mut base = Manifest::new(
        Schema::try_from(&arrow).unwrap(),
        Arc::new(vec![contiguous, gapped]),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    base.reader_feature_flags = FLAG_STABLE_ROW_IDS;
    base.writer_feature_flags = FLAG_STABLE_ROW_IDS;
    base.next_row_id = 1_000_100;
    base.update_max_fragment_id();
    warm(&mut base);

    let before_gap = match &base.fragments[1].row_id_meta {
        Some(RowIdMeta::Inline(data)) => data.to_vec(),
        other => panic!("expected inline row ids, got {other:?}"),
    };

    let mut next = commit(
        &base,
        vec![UserStep::new(
            "enable-range-segments",
            vec![Action::ConfigUpdate(ConfigUpdate::default().with_config(
                UpdateMap {
                    update_entries: vec![(RANGE_SEGMENTS_CONFIG_KEY, Some("true")).into()],
                    replace: false,
                },
            ))],
        )],
    );

    assert_eq!(
        next.config.get(RANGE_SEGMENTS_CONFIG_KEY).map(String::as_str),
        Some("true")
    );
    let after_gap = match &next.fragments[1].row_id_meta {
        Some(RowIdMeta::Inline(data)) => data.to_vec(),
        other => panic!("expected inline row ids, got {other:?}"),
    };
    assert_ne!(
        before_gap, after_gap,
        "enabling the key must rewrite the gap-spanning fragment"
    );
    let reused = reused_ids(&next);
    assert_eq!(
        reused,
        vec![0],
        "contiguous fragment bytes are unchanged; gap fragment must be re-encoded"
    );
    prove(&mut next);
}

/// Counterexample if `apply_range_segments` rebound encodings without dropping
/// rewritten ids: the carried `DataFragment` would decode to the old inline
/// bytes while the live fragment holds the post-rewrite sequence.
#[test]
fn test_stale_cache_after_range_rewrite_would_mismatch_fresh_encode() {
    let arrow = ArrowSchema::new(vec![ArrowField::new("a", DataType::Int32, true)]);
    let mut gapped = fragment(0);
    let mut gapped_ids = RowIdSequence::from(0u64..100);
    gapped_ids.extend(RowIdSequence::from(1_000_000u64..1_000_100));
    gapped.row_id_meta = Some(RowIdMeta::Inline(write_row_ids(&gapped_ids).into()));
    gapped.physical_rows = Some(200);
    let mut base = Manifest::new(
        Schema::try_from(&arrow).unwrap(),
        Arc::new(vec![gapped]),
        DataStorageFormat::new(ConcreteFileVersion::V2_0),
        HashMap::new(),
    );
    base.reader_feature_flags = FLAG_STABLE_ROW_IDS;
    base.writer_feature_flags = FLAG_STABLE_ROW_IDS;
    base.next_row_id = 1_000_100;
    base.update_max_fragment_id();
    warm(&mut base);
    let stale = base
        .encoded_fragments()
        .expect("warm cache")
        .to_vec();

    let next = commit(
        &base,
        vec![UserStep::new(
            "enable-range-segments",
            vec![Action::ConfigUpdate(ConfigUpdate::default().with_config(
                UpdateMap {
                    update_entries: vec![(RANGE_SEGMENTS_CONFIG_KEY, Some("true")).into()],
                    replace: false,
                },
            ))],
        )],
    );
    assert!(
        next.encoded_fragments().is_none()
            || next
                .encoded_fragments()
                .unwrap()
                .iter()
                .all(Option::is_none),
        "the rewritten fragment must not keep pre-rewrite encodings"
    );

    let carried = pb::DataFragment::decode(stale[0].as_ref().unwrap().as_ref()).unwrap();
    let fresh = pb::DataFragment::from(&next.fragments[0]);
    assert_ne!(
        carried.row_id_sequence, fresh.row_id_sequence,
        "proof: publishing the pre-rewrite cache would disagree with the live fragment"
    );
}

fn commit_with_indices(
    base: &Manifest,
    steps: Vec<UserStep>,
    indices: Vec<IndexMetadata>,
) -> Manifest {
    let (manifest, _) = Transaction::new(
        base.version,
        Operation::CompositeOperation(CompositeOperation::new(steps)),
        None,
    )
    .build_manifest(
        Some(base),
        indices,
        "tx.txn",
        &default_build_config(),
    )
    .unwrap();
    manifest
}

/// Multi-base: AddBase + AddDataFile with a non-None `base_id` re-encodes only
/// the fragment that gained the file; other fragments keep the warm cache.
#[test]
fn test_multi_base_data_file_reencodes_touched_fragment_only() {
    let mut base = table(8);
    warm(&mut base);
    let mut next = commit(
        &base,
        vec![
            UserStep::new(
                "add_base",
                vec![Action::AddBase(AddBase::new(
                    0,
                    BasePath::new(0, "s3://bucket/ext".into(), Some("ext".into()), false),
                ))],
            ),
            UserStep::new(
                "append_on_base",
                vec![
                    Action::AddFragment(AddFragment::new_unchecked(AddFragmentParts {
                        id: Ref::Local(0),
                        physical_rows: 100,
                        row_id_meta: None,
                        last_updated_at_version_meta: None,
                        created_at_version_meta: None,
                        clustering_id: None,
                        metadata: Default::default(),
                        data_change: true,
                    })),
                    Action::AddDataFile(
                        AddDataFile::try_new_unchecked(
                            Ref::Local(0),
                            empty_data_file("data/ext.lance"),
                            vec![FieldRef::Committed(0)],
                            Some(Ref::Local(0)),
                            true,
                        )
                        .unwrap(),
                    ),
                ],
            ),
        ],
    );
    assert!(next.base_paths.values().any(|bp| bp.path == "s3://bucket/ext"));
    let added = next
        .fragments
        .iter()
        .find(|fragment| fragment.id == 8)
        .expect("new fragment");
    assert_eq!(added.files[0].base_id, Some(1));
    assert_eq!(reused_ids(&next), (0..8).collect::<Vec<_>>());
    prove(&mut next);
}

/// MemWAL: an append against a table that already holds a MemWAL index must
/// still reuse every existing fragment. Coverage rewrite touches indices only.
#[test]
fn test_memwal_append_reuses_every_existing_fragment() {
    let mut base = table(8);
    warm(&mut base);
    let shard = Uuid::from_u128(42);
    let mut user_index = sample_index_metadata("idx");
    user_index.fragment_bitmap = Some(RoaringBitmap::from_iter(0u32..8));
    let indices = vec![
        user_index,
        new_mem_wal_index_meta(
            base.version,
            MemWalIndexDetails {
                compacted_sstables: vec![CompactedSsTable::new(shard, 1)],
                index_catchup: vec![IndexCatchupProgress::new(
                    "idx".to_string(),
                    vec![CompactedSsTable::new(shard, 1)],
                )],
                ..Default::default()
            },
        )
        .unwrap(),
    ];
    assert!(
        indices.iter().any(|index| index.name == MEM_WAL_INDEX_NAME),
        "fixture must include the MemWAL system index"
    );

    let mut next = commit_with_indices(
        &base,
        vec![UserStep::new(
            "append",
            add_fragment(Ref::Local(0), "data/new.lance"),
        )],
        indices,
    );
    assert!(next.fragments.iter().any(|fragment| fragment.id == 8));
    assert_eq!(reused_ids(&next), (0..8).collect::<Vec<_>>());
    prove(&mut next);
}

/// Implicit feature-flag side effects: an explicit deletion-file path sets
/// `FLAG_DELETION_FILE_PATHS`, and an overlay sets the unstable overlay flag.
/// Untouched fragments still match a fresh encode.
#[test]
fn test_feature_flag_side_effects_still_reuse_untouched_fragments() {
    let mut base = table(8);
    warm(&mut base);

    let mut with_path = commit(
        &base,
        vec![UserStep::new(
            "delete-with-path",
            vec![Action::SetDeletionFile(
                SetDeletionFile::try_new_unchecked(
                    Ref::Committed(2),
                    DeletionFile {
                        read_version: 1,
                        id: 2,
                        file_type: DeletionFileType::Array,
                        num_deleted_rows: Some(1),
                        base_id: None,
                        path: Some(
                            "_deletions/ab/0b2f8a3c-6d4e-4f10-9a7b-1c2d3e4f5a6b.arrow"
                                .to_string(),
                        ),
                        inline: None,
                    },
                    None,
                    true,
                )
                .unwrap(),
            )],
        )],
    );
    assert_ne!(
        with_path.reader_feature_flags & FLAG_DELETION_FILE_PATHS,
        0
    );
    assert_ne!(
        with_path.writer_feature_flags & FLAG_DELETION_FILE_PATHS,
        0
    );
    assert_eq!(reused_ids(&with_path), vec![0, 1, 3, 4, 5, 6, 7]);
    prove(&mut with_path);

    let overlay = DataOverlayFile {
        data_file: DataFile::new(
            "overlay.lance",
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_0,
            NonZero::new(128),
            None,
        ),
        coverage: OverlayCoverage::dense(RoaringBitmap::from_iter([0u32])),
        committed_version: 0,
    };
    let mut with_overlay = commit(
        &base,
        vec![UserStep::new(
            "overlay",
            vec![Action::AddOverlays(AddOverlays::new_unchecked(
                Ref::Committed(5),
                vec![overlay],
            ))],
        )],
    );
    assert_ne!(
        with_overlay.reader_feature_flags & FLAG_UNSTABLE_DATA_OVERLAY_FILES,
        0
    );
    assert_ne!(
        with_overlay.writer_feature_flags & FLAG_UNSTABLE_DATA_OVERLAY_FILES,
        0
    );
    assert_eq!(reused_ids(&with_overlay), vec![0, 1, 2, 3, 4, 6, 7]);
    prove(&mut with_overlay);
}

/// Staged WorkingManifest: append → delete → append inside one transaction.
/// Each intermediate finish reuses every fragment the set has not rewritten,
/// and a later rebase onto a concurrent append still carries the landing
/// cache for untouched ids (including the concurrent fragment).
#[test]
fn test_repeated_staged_mutations_and_rebase_keep_cache() {
    let mut base = table(8);
    warm(&mut base);
    let config = default_build_config();
    let mut state =
        WorkingManifest::at_read_version(Arc::new(base.clone()), Vec::new(), &config).unwrap();

    state
        .apply_step(&UserStep::new(
            "append-a",
            add_fragment(Ref::Local(0), "data/a.lance"),
        ))
        .unwrap();
    let (mut after_append, _) = state.build_manifest().unwrap();
    assert_eq!(reused_ids(&after_append), (0..8).collect::<Vec<_>>());
    prove(&mut after_append);

    state
        .apply_step(&UserStep::new("delete", vec![deletion(3)]))
        .unwrap();
    let (mut after_delete, _) = state.build_manifest().unwrap();
    assert_eq!(reused_ids(&after_delete), vec![0, 1, 2, 4, 5, 6, 7]);
    prove(&mut after_delete);

    state
        .apply_step(&UserStep::new(
            "append-b",
            add_fragment(Ref::Local(1), "data/b.lance"),
        ))
        .unwrap();
    let (mut after_second_append, _) = state.build_manifest().unwrap();
    assert_eq!(
        reused_ids(&after_second_append),
        vec![0, 1, 2, 4, 5, 6, 7],
        "both new fragments are encoded; delete target stays dirty; rest reuse"
    );
    prove(&mut after_second_append);

    let mut concurrent = commit(
        &base,
        vec![UserStep::new(
            "concurrent",
            add_fragment(Ref::Local(0), "data/concurrent.lance"),
        )],
    );
    warm(&mut concurrent);
    let concurrent_id = concurrent.fragments.last().unwrap().id;

    let (mut rebased, _) = Transaction::new(
        base.version,
        Operation::CompositeOperation(CompositeOperation::new(vec![
            UserStep::new("append-a", add_fragment(Ref::Local(0), "data/a.lance")),
            UserStep::new("delete", vec![deletion(3)]),
            UserStep::new("append-b", add_fragment(Ref::Local(1), "data/b.lance")),
        ])),
        None,
    )
    .build_manifest_with_read_version(
        Some(&concurrent),
        Vec::new(),
        "rebased.txn",
        &config,
        Some(ReadVersionState {
            manifest: &base,
            indices: &[],
        }),
    )
    .unwrap();

    let reused = reused_ids(&rebased);
    assert!(
        !reused.contains(&3),
        "delete target must be re-encoded after rebase"
    );
    assert!(
        reused.contains(&concurrent_id),
        "landing concurrent fragment must keep its cache"
    );
    assert!(
        reused.iter().all(|&id| id < concurrent_id || id == concurrent_id),
        "only landing / untouched ids are reused"
    );
    prove(&mut rebased);
}

/// Strengthen concurrent rebase: delete on the read version, landing already
/// deleted a different fragment and appended one. Untouched landing fragments
/// (including the concurrent append) reuse; both delete targets re-encode.
#[test]
fn test_concurrent_rebase_two_deletes_and_append() {
    let mut read = table(8);
    warm(&mut read);
    let mut landing = commit(
        &read,
        vec![
            UserStep::new("concurrent-delete", vec![deletion(0)]),
            UserStep::new(
                "concurrent-append",
                add_fragment(Ref::Local(0), "data/concurrent.lance"),
            ),
        ],
    );
    warm(&mut landing);
    let concurrent_id = landing.fragments.iter().map(|f| f.id).max().unwrap();

    let (mut rebased, _) = Transaction::new(
        read.version,
        Operation::CompositeOperation(CompositeOperation::new(vec![UserStep::new(
            "our-delete",
            vec![deletion(4)],
        )])),
        None,
    )
    .build_manifest_with_read_version(
        Some(&landing),
        Vec::new(),
        "rebased.txn",
        &default_build_config(),
        Some(ReadVersionState {
            manifest: &read,
            indices: &[],
        }),
    )
    .unwrap();

    let reused = reused_ids(&rebased);
    assert!(!reused.contains(&4));
    assert!(
        reused.contains(&0),
        "landing already rewrote 0; our set did not touch it, so landing bytes reuse"
    );
    assert!(reused.contains(&concurrent_id));
    assert_eq!(
        reused,
        vec![0, 1, 2, 3, 5, 6, 7, concurrent_id]
    );
    prove(&mut rebased);
}

/// V1 `Operation::Append` with stable row ids and range segments already on:
/// assemble reuses encodings, then `apply_range_segments` must not drop the
/// cache via an empty-plan `make_mut`. Proves Fix A affects V1 independently
/// of V2 action-set dirty-id tracking.
#[test]
fn test_v1_append_with_range_segments_reuses_untouched_fragments() {
    for n in [8u64, 64] {
        let mut base = range_segment_table(n);
        warm(&mut base);
        let mut added = fragment(0);
        added.physical_rows = Some(100);
        let (mut next, _) = Transaction::new(
            base.version,
            Operation::Append {
                fragments: vec![added],
            },
            None,
        )
        .build_manifest(
            Some(&base),
            Vec::new(),
            "v1-append.txn",
            &default_build_config().with_use_stable_row_ids(true),
        )
        .unwrap();
        let reused = reused_ids(&next);
        assert_eq!(
            reused,
            (0..n).collect::<Vec<_>>(),
            "n={n}: V1 append under range segments must reuse every existing fragment"
        );
        assert!(next.fragments.iter().any(|fragment| fragment.id == n));
        prove(&mut next);
    }
}
