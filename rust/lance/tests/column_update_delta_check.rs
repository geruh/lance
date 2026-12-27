// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::{
    CommitBuilder, MergeInsertBuilder, MergeInsertWriteMode, WhenMatched, WhenNotMatched,
    WriteParams,
};
use lance_core::utils::tempfile::TempStrDir;
use lance_table::io::manifest_lsm::LsmConfig;
use lance_table::transaction::{Operation, Transaction, UpdateMode, UpdatedFragmentOffsets};
use std::sync::Arc;

fn base(start: i32, count: i32) -> RecordBatch {
    let schema = Arc::new(Schema::new(
        ["i", "j", "keep"]
            .map(|key| Field::new(key, DataType::Int32, false))
            .to_vec(),
    ));
    let v = Arc::new(Int32Array::from_iter_values(start..start + count));
    RecordBatch::try_new(schema, vec![v.clone(), v.clone(), v]).unwrap()
}

#[rstest::rstest]
#[case::flat_merge(false, true, false)]
#[case::lsm_merge(true, true, false)]
#[case::flat_direct(false, false, false)]
#[case::lsm_direct(true, false, false)]
#[case::flat_rebase(false, false, true)]
#[case::lsm_rebase(true, false, true)]
#[tokio::test]
async fn rewrite_column_delta(
    #[case] external: bool,
    #[case] merge: bool,
    #[case] concurrent: bool,
) {
    let tmp = TempStrDir::default();
    let data = base(0, 8);
    let schema = data.schema();
    let mut ds = Dataset::write(
        RecordBatchIterator::new([Ok(data)], schema.clone()),
        tmp.as_str(),
        Some(WriteParams {
            enable_stable_row_ids: true,
            max_rows_per_file: 4,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    if external {
        ds.upgrade_manifest_to_lsm(Some(LsmConfig {
            leaf_entries: 1,
            sst_leaves: 1,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            ..Default::default()
        }))
        .await
        .unwrap();
    }
    let ds = Arc::new(Dataset::open(tmp.as_str()).await.unwrap());
    assert_eq!(ds.is_manifest_lsm(), external);
    let mut begin = ds.version_id();
    let src_schema = Arc::new(schema.project(&[0, 1]).unwrap());
    let src = RecordBatch::try_new(
        src_schema.clone(),
        vec![
            Arc::new(Int32Array::from(vec![1])),
            Arc::new(Int32Array::from(vec![1001])),
        ],
    )
    .unwrap();
    let stream = RecordBatchIterator::new([Ok(src)], src_schema);
    if merge {
        let (_, stats) = MergeInsertBuilder::try_new(ds.clone(), vec!["i".to_owned()])
            .unwrap()
            .when_matched(WhenMatched::UpdateAll)
            .when_not_matched(WhenNotMatched::DoNothing)
            .write_mode(MergeInsertWriteMode::RewriteColumns)
            .try_build()
            .unwrap()
            .execute_reader(stream)
            .await
            .unwrap();
        assert_eq!(stats.num_updated_rows, 1);
    } else {
        let mut fragment = ds
            .resolve_file_fragments()
            .await
            .unwrap()
            .into_iter()
            .find(|f| f.id() == 0)
            .unwrap();
        let out = fragment
            .update_columns_with_offsets(stream, "i", "i")
            .await
            .unwrap();
        assert_eq!(out.matched_offsets.iter().collect::<Vec<_>>(), [1]);
        let op = Operation::Update {
            removed_fragment_ids: vec![],
            updated_fragments: vec![out.fragment],
            new_fragments: vec![],
            fields_modified: out.fields_modified,
            mem_wal_dir_id: None,
            compacted_sstables: vec![],
            fields_for_preserving_frag_bitmap: vec![],
            update_mode: Some(UpdateMode::RewriteColumns),
            inserted_rows_filter: None,
            updated_fragment_offsets: Some(UpdatedFragmentOffsets(
                [(0, out.matched_offsets)].into_iter().collect(),
            )),
        };
        let tx = Transaction::new_from_version(begin, op);
        if concurrent {
            let mut writer = Dataset::open(tmp.as_str()).await.unwrap();
            writer
                .append(RecordBatchIterator::new([Ok(base(8, 1))], schema), None)
                .await
                .unwrap();
            begin = writer.version_id();
        }
        CommitBuilder::new(ds)
            .with_max_retries(3)
            .execute(tx)
            .await
            .unwrap();
    }
    let fresh = Dataset::open(tmp.as_str()).await.unwrap();
    let end = fresh.version_id();
    assert_eq!(end, begin + 1);
    let rows = fresh
        .scan()
        .project(&[
            "i",
            "j",
            "keep",
            "_row_created_at_version",
            "_row_last_updated_at_version",
        ])
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(rows.num_rows(), if concurrent { 9 } else { 8 });
    let mut changed = Vec::new();
    for idx in 0..rows.num_rows() {
        let i = rows["i"].as_primitive::<Int32Type>().value(idx);
        let j = rows["j"].as_primitive::<Int32Type>().value(idx);
        let keep = rows["keep"].as_primitive::<Int32Type>().value(idx);
        let created = rows["_row_created_at_version"]
            .as_primitive::<UInt64Type>()
            .value(idx);
        let updated = rows["_row_last_updated_at_version"]
            .as_primitive::<UInt64Type>()
            .value(idx);
        assert_eq!(keep, i);
        assert_eq!(j, if i == 1 { 1001 } else { i });
        if i == 1 {
            changed.push((i, j, created, updated));
        } else {
            let v = if i == 8 { begin } else { 1 };
            assert_eq!((created, updated), (v, v));
        }
    }
    let mut updated = fresh
        .delta()
        .compared_against_version(begin)
        .build()
        .unwrap()
        .get_updated_rows()
        .await
        .unwrap();
    let mut keys = Vec::new();
    while let Some(batch) = updated.try_next().await.unwrap() {
        keys.extend_from_slice(batch["i"].as_primitive::<Int32Type>().values());
    }
    assert_eq!(
        keys,
        [1],
        "versions {begin}->{end}, scan (i,j,created,updated) = {changed:?}"
    );
    assert_eq!(changed, [(1, 1001, 1, end)]);
}
