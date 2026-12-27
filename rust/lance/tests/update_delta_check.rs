// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::{UpdateBuilder, WriteParams};
use lance_core::utils::tempfile::TempStrDir;
use lance_table::io::manifest_lsm::LsmConfig;

#[tokio::test]
async fn cold_update_delta_matches_committed_rows() {
    let mut observations = Vec::new();
    for external in [false, true] {
        let tmp = TempStrDir::default();
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", DataType::Int32, false),
            Field::new("j", DataType::Int32, false),
        ]));
        let values = Arc::new(Int32Array::from_iter_values(0..256));
        let batch = RecordBatch::try_new(schema.clone(), vec![values.clone(), values]).unwrap();
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(batch)], schema),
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
                leaf_entries: 4,
                sst_leaves: 4,
                inline_micro_table_bytes: 0,
                inline_l0_bytes: 0,
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        let begin = ds.version_id();
        let reader = Dataset::open(tmp.as_str()).await.unwrap();
        assert_eq!(reader.is_manifest_lsm(), external);
        let result = UpdateBuilder::new(Arc::new(reader))
            .update_where("i IN (0, 1, 4, 5)")
            .unwrap()
            .set("j", "i + 1000")
            .unwrap()
            .build()
            .unwrap()
            .execute()
            .await
            .unwrap();
        assert_eq!(result.rows_updated, 4);
        let fresh = Dataset::open(tmp.as_str()).await.unwrap();
        let end = fresh.version_id();
        assert_eq!(end, result.new_dataset.version_id());
        let rows = fresh
            .scan()
            .project(&[
                "i",
                "j",
                "_row_created_at_version",
                "_row_last_updated_at_version",
            ])
            .unwrap()
            .try_into_batch()
            .await
            .unwrap();
        let mut changed = Vec::new();
        for index in 0..rows.num_rows() {
            let i = rows["i"].as_primitive::<Int32Type>().value(index);
            let j = rows["j"].as_primitive::<Int32Type>().value(index);
            if j != i {
                assert_eq!(j, i + 1000);
                changed.push((
                    i,
                    rows["_row_created_at_version"]
                        .as_primitive::<UInt64Type>()
                        .value(index),
                    rows["_row_last_updated_at_version"]
                        .as_primitive::<UInt64Type>()
                        .value(index),
                ));
            }
        }
        changed.sort_unstable();
        assert_eq!(
            changed.iter().map(|r| r.0).collect::<Vec<_>>(),
            [0, 1, 4, 5]
        );
        let delta = fresh
            .delta()
            .compared_against_version(begin)
            .build()
            .unwrap();
        let mut updates = delta.get_updated_rows().await.unwrap();
        let mut keys = Vec::new();
        while let Some(batch) = updates.try_next().await.unwrap() {
            keys.extend_from_slice(batch["i"].as_primitive::<Int32Type>().values());
        }
        keys.sort_unstable();
        observations.push((external, begin, end, changed, keys));
    }
    for (external, begin, end, changed, keys) in observations {
        assert_eq!(
            keys,
            [0, 1, 4, 5],
            "external={external}, versions {begin}->{end}, scan (key, created, updated)={changed:?}"
        );
        for (_, created, updated) in changed {
            assert_eq!((created, updated), (1, end));
        }
    }
}
