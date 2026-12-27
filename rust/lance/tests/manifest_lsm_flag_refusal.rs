// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! End-to-end refusal proof while `FLAG_MANIFEST_LSM` remains gated (`supported = false`).

use std::sync::Arc;

use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
use arrow_schema::{DataType, Field, Schema};
use lance::dataset::WriteParams;
use lance::{Dataset, Error};
use lance_table::feature_flags::{FLAG_MANIFEST_LSM, can_read_dataset, can_write_dataset};
use tempfile::tempdir;

fn sample_batch(values: &[i32]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(values.to_vec()))]).unwrap()
}

#[tokio::test]
async fn dataset_open_and_write_refuse_lsm_while_flag_gated() {
    assert!(
        !can_read_dataset(FLAG_MANIFEST_LSM) && !can_write_dataset(FLAG_MANIFEST_LSM),
        "FLAG_MANIFEST_LSM must remain gated before the final opt-in PR"
    );

    let dir = tempdir().unwrap();
    let uri = dir.path().to_str().unwrap().to_string();

    // Default dataset creation produces a Flat manifest (no FLAG_MANIFEST_LSM).
    let batch = sample_batch(&[1, 2, 3]);
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone());
    let mut ds = Dataset::write(reader, &uri, Some(WriteParams::default()))
        .await
        .unwrap();
    assert!(!ds.is_manifest_lsm());
    assert_eq!(ds.manifest().reader_feature_flags & FLAG_MANIFEST_LSM, 0);
    assert_eq!(ds.manifest().writer_feature_flags & FLAG_MANIFEST_LSM, 0);

    // Committing an LSM manifest stamps FLAG_MANIFEST_LSM in both reader and writer flags.
    ds.upgrade_manifest_to_lsm(None).await.unwrap();
    assert!(ds.is_manifest_lsm());
    assert_ne!(ds.manifest().reader_feature_flags & FLAG_MANIFEST_LSM, 0);
    assert_ne!(ds.manifest().writer_feature_flags & FLAG_MANIFEST_LSM, 0);

    // Opening the LSM dataset through Dataset::open must fail closed with Error::NotSupported
    // citing FLAG_MANIFEST_LSM.
    let open_err = Dataset::open(&uri)
        .await
        .expect_err("Dataset::open must refuse FLAG_MANIFEST_LSM while gated");
    assert!(
        matches!(open_err, Error::NotSupported { .. })
            && open_err.to_string().contains("FLAG_MANIFEST_LSM"),
        "expected NotSupported citing FLAG_MANIFEST_LSM, got: {open_err:?}"
    );

    // Further writes on the LSM handle must also fail closed while writer support is gated.
    let append_reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let write_err = ds
        .append(append_reader, None)
        .await
        .expect_err("Dataset::append must refuse FLAG_MANIFEST_LSM while gated");
    assert!(
        matches!(write_err, Error::NotSupported { .. })
            && write_err.to_string().contains("FLAG_MANIFEST_LSM"),
        "expected NotSupported citing FLAG_MANIFEST_LSM, got: {write_err:?}"
    );

    // Flat version 1 remains readable.
    let v1 = ds.checkout_version(1).await.unwrap();
    assert!(!v1.is_manifest_lsm());
    assert_eq!(v1.count_rows(None).await.unwrap(), 3);
}
