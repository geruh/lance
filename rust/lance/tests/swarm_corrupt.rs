// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use lance::dataset::WriteParams;
use lance::{Dataset, Error, Result};
use lance_table::format::{LsmDomain, LsmSuperblockLocation, Manifest, pb};
use lance_table::io::manifest_lsm::{LsmConfig, cutover_flat_to_lsm, make_remove_frag_action};
use rstest::rstest;

async fn six_fragments(uri: &str) -> Result<Dataset> {
    let batch = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int32Array::from_iter_values(0..6)) as arrow_array::ArrayRef,
    )])?;
    Dataset::write(
        RecordBatchIterator::new([Ok(batch.clone())], batch.schema()),
        uri,
        Some(WriteParams {
            max_rows_per_file: 1,
            ..Default::default()
        }),
    )
    .await
}

#[rstest]
#[case::duplicate_id(|r: &mut pb::FragDomainRoot| { r.l2_leaves[1].min_frag_id = 0; r.l2_leaves[1].max_frag_id = 0; }, "fragment IDs")]
#[case::missing_middle(|r: &mut pb::FragDomainRoot| { r.l2_leaves.remove(1); }, "leaf byte range")]
#[case::missing_last(|r: &mut pb::FragDomainRoot| { r.l2_leaves.pop(); }, "leaf coverage")]
#[case::missing_pack(|r: &mut pb::FragDomainRoot| r.l2_leaves.truncate(3), "leaf coverage")]
#[case::pack_count(|r: &mut pb::FragDomainRoot| r.l2_packs[0].num_entries += 1, "leaf coverage")]
#[case::pack_rows(|r: &mut pb::FragDomainRoot| r.l2_packs[0].visible_rows = Some(4), "leaf coverage")]
#[case::pack_local_prefix(|r: &mut pb::FragDomainRoot| r.l2_leaves[3].visible_rows_prefix_sum = 0, "global visible_rows_prefix_sum")]
#[case::one_unknown(|r: &mut pb::FragDomainRoot| { r.l2_leaves[5].has_unknown_visible_rows = true; r.l2_leaves[5].leaf_visible_rows = 0; r.l2_packs[1].visible_rows = None; r.l2_packs[1].has_unknown_visible_rows = true; }, "global visible_rows_prefix_sum")]
#[case::overflow(|r: &mut pb::FragDomainRoot| { r.l2_leaves[0].leaf_visible_rows = u64::MAX; r.l2_leaves[1].visible_rows_prefix_sum = u64::MAX; }, "visible_rows overflow")]
#[case::bounds(|r: &mut pb::FragDomainRoot| r.l2_packs[0].dir_offset = u64::MAX, "directory or trailer bounds")]
#[tokio::test]
async fn corrupt_directory_fails_all_read_paths(
    #[case] corrupt: fn(&mut pb::FragDomainRoot),
    #[case] message: &str,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut ds = six_fragments(dir.path().to_str().unwrap()).await?;
    ds.upgrade_manifest_to_lsm(Some(LsmConfig {
        inline_micro_table_bytes: 0,
        leaf_entries: 1,
        sst_leaves: 3,
        ..Default::default()
    }))
    .await?;
    let reader = ds.lsm_reader();
    let mut manifest = ds.manifest().clone();
    let mut sb = reader.load_superblock(&manifest).await?.superblock;
    let root = sb.frag_root.as_mut().unwrap();
    assert_eq!((root.l2_packs.len(), root.l2_leaves.len()), (2, 6));
    assert_eq!(reader.resolve_all_fragments(&manifest).await?.len(), 6);
    assert_eq!(reader.lookup_fragment(&manifest, 5).await?.unwrap().id, 5);
    assert_eq!(
        reader
            .lookup_fragment_by_row_offset(&manifest, 0)
            .await?
            .unwrap()
            .0
            .id,
        0
    );

    // Keep the real packs (including any cached pages) but change only the decoded
    // directory. Structural corruption must be detected even for unrelated keys.
    corrupt(root);
    manifest.manifest_lsm.as_mut().unwrap().superblock =
        LsmSuperblockLocation::Inline(Box::new(pb::InlineLsmSuperblock {
            superblock: Some(sb),
            ..Default::default()
        }));
    for err in [
        reader.lookup_fragment(&manifest, 5).await.unwrap_err(),
        reader
            .lookup_fragment_by_row_offset(&manifest, 0)
            .await
            .unwrap_err(),
        reader.resolve_all_fragments(&manifest).await.unwrap_err(),
    ] {
        assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
        assert!(err.to_string().contains(message), "{err}");
    }
    Ok(())
}

#[rstest]
#[case::duplicate(0)]
#[case::reordered(3)]
#[tokio::test]
async fn cutover_rejects_noncanonical_ids_before_writing(#[case] replacement: u64) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ds = six_fragments(dir.path().to_str().unwrap()).await?;
    let mut flat = ds.manifest().clone();
    let frags = Arc::make_mut(&mut flat.fragments);
    if replacement == 0 {
        frags[1].id = 0;
    } else {
        frags.swap(1, replacement as usize);
    }
    let store = ds.object_store(None).await?;
    let _ = store.io_stats_incremental();
    let err = cutover_flat_to_lsm(
        &store,
        &Default::default(),
        &flat,
        &[],
        "bad-cutover".into(),
        2,
        2,
        &LsmConfig::default(),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::InvalidInput { .. }), "{err}");
    assert!(
        err.to_string().contains("strictly increasing fragment IDs"),
        "{err}"
    );
    assert_eq!(store.io_stats_incremental().write_iops, 0);
    Ok(())
}

#[tokio::test]
async fn duplicate_ids_in_inline_base_and_delta_fail_on_manifest_decode() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut ds = six_fragments(dir.path().to_str().unwrap()).await?;
    let action = make_remove_frag_action(&ds.manifest().fragments[2])?;
    ds.upgrade_manifest_to_lsm(Some(LsmConfig::default()))
        .await?;
    let mut wire = pb::Manifest::from(ds.manifest());
    Manifest::try_from(wire.clone())?;

    let mut bad_base = wire.clone();
    let Some(pb::manifest_lsm_metadata::Superblock::InlineSuperblock(inline)) =
        &mut bad_base.manifest_lsm.as_mut().unwrap().superblock
    else {
        panic!("small table should be inline");
    };
    inline.inline_fragments[1].id = 0;
    let err = Manifest::try_from(bad_base).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
    assert!(
        err.to_string()
            .contains("strictly increasing 32-bit fragment IDs"),
        "{err}"
    );

    wire.version += 1;
    wire.manifest_lsm
        .as_mut()
        .unwrap()
        .frag_l0_tail
        .push(pb::L0Entry {
            seq: wire.version,
            domain: LsmDomain::Frag.into(),
            tx_uuid: "duplicate".into(),
            payload: Some(pb::l0_entry::Payload::InlineDelta(pb::L0InlineDelta {
                frag_actions: vec![action.clone(), action],
                idx_actions: vec![],
            })),
        });
    let err = Manifest::try_from(wire).unwrap_err();
    assert!(matches!(err, Error::CorruptFile { .. }), "{err}");
    assert!(err.to_string().contains("duplicate fragment ID"), "{err}");
    Ok(())
}
