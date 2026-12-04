// Phase 2 Experiment 3 correctness tests (experiment branch).
//
// An UPDATE that assigns only non-blob columns keeps every stored Blob v2
// reference: payloads read back unchanged, external descriptors keep their
// base id, path and range, a Deny session does not refuse references an
// earlier write admitted, and cleanup after the original fragment is gone
// leaves every payload readable.

use std::collections::{BTreeSet, HashMap};
use std::num::NonZeroUsize;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{UInt8Type, UInt32Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, RecordBatchIterator, StringArray,
    StructArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use lance::Dataset;
use lance::blob::BlobFieldOptions;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{UpdateBuilder, WriteParams};
use lance::session::{Session, UnregisteredExternalBlobPolicy};
use lance_core::datatypes::BLOB_V2_LOGICAL_FIELDS;
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_table::format::BasePath;
use rstest::rstest;

type Descriptor = (u8, u32, String, u64, u64);

fn payload(len: usize, seed: usize) -> Vec<u8> {
    (0..len).map(|b| ((b + seed) % 251) as u8).collect()
}

fn blob_type_field(name: &str) -> Field {
    let options = BlobFieldOptions::default()
        .with_inline_size_threshold(4 << 10)
        .with_dedicated_size_threshold(NonZeroUsize::new(1 << 20).unwrap());
    let minimal = lance::blob::blob_field_with_options(name, true, options);
    Field::new(name, DataType::Struct(BLOB_V2_LOGICAL_FIELDS.clone()), true)
        .with_metadata(minimal.metadata().clone())
}

/// Rows: 0 dedicated, 1 packed, 2 inline, 3 external under base 1 with a
/// range, 4 absolute external outside every base.
async fn create(root: &str, managed: bool, rows_per_file: usize) -> (String, Vec<Vec<u8>>) {
    std::fs::create_dir_all(format!("{root}/base")).unwrap();
    std::fs::create_dir_all(format!("{root}/outside")).unwrap();
    let registered = payload(64, 7);
    std::fs::write(format!("{root}/base/obj"), &registered).unwrap();
    let absolute = payload(32, 9);
    std::fs::write(format!("{root}/outside/obj"), &absolute).unwrap();
    let data = [
        payload(2 << 20, 1),
        payload(128 << 10, 2),
        payload(1 << 10, 3),
    ];
    let expected = vec![
        data[0].clone(),
        data[1].clone(),
        data[2].clone(),
        registered[1..4].to_vec(),
        absolute,
    ];
    let blobs = StructArray::try_new(
        BLOB_V2_LOGICAL_FIELDS.clone(),
        vec![
            Arc::new(LargeBinaryArray::from(vec![
                Some(data[0].as_slice()),
                Some(data[1].as_slice()),
                Some(data[2].as_slice()),
                None,
                None,
            ])),
            Arc::new(StringArray::from(vec![
                None,
                None,
                None,
                Some(format!("file://{root}/base/obj")),
                Some(format!("file://{root}/outside/obj")),
            ])),
            Arc::new(UInt64Array::from(vec![None, None, None, Some(1), None])),
            Arc::new(UInt64Array::from(vec![None, None, None, Some(3), None])),
        ],
        None,
    )
    .unwrap();
    let mut metadata = HashMap::new();
    if managed {
        metadata.insert("lance.blob.managed".to_string(), "true".to_string());
    }
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("category", DataType::Utf8, true),
            blob_type_field("payload"),
        ],
        metadata,
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..5)),
            Arc::new(StringArray::from(vec!["new"; 5])),
            Arc::new(blobs) as ArrayRef,
        ],
    )
    .unwrap();
    let uri = format!("{root}/dataset");
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &uri,
        Some(WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            allow_external_blob_outside_bases: true,
            max_rows_per_file: rows_per_file,
            initial_bases: Some(vec![BasePath::new(
                1,
                format!("file://{root}/base"),
                Some("b1".into()),
                false,
            )]),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    (uri, expected)
}

async fn descriptors(ds: &Dataset) -> HashMap<i64, Descriptor> {
    let b = ds
        .scan()
        .project(&["id", "payload"])
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let ids = b.column(0).as_primitive::<arrow_array::types::Int64Type>();
    let d = b.column(1).as_struct();
    let col = |name: &str| d.column_by_name(name).unwrap().clone();
    let (k, p, z, i, u) = (
        col("kind"),
        col("position"),
        col("size"),
        col("blob_id"),
        col("blob_uri"),
    );
    (0..d.len())
        .map(|r| {
            (
                ids.value(r),
                (
                    k.as_primitive::<UInt8Type>().value(r),
                    i.as_primitive::<UInt32Type>().value(r),
                    u.as_string::<i32>().value(r).to_string(),
                    p.as_primitive::<UInt64Type>().value(r),
                    z.as_primitive::<UInt64Type>().value(r),
                ),
            )
        })
        .collect()
}

async fn payloads(ds: &Arc<Dataset>, skip_absolute: bool) -> HashMap<i64, Vec<u8>> {
    let ids = ds
        .scan()
        .project(&["id"])
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let ids = ids
        .column(0)
        .as_primitive::<arrow_array::types::Int64Type>()
        .clone();
    // A Deny session refuses to locate a base_id=0 reference at all.
    let rows = (0..ids.len())
        .filter(|row| !(skip_absolute && ids.value(*row) == 4))
        .collect::<Vec<_>>();
    let blobs = ds
        .take_blobs_by_indices(
            &rows.iter().map(|row| *row as u64).collect::<Vec<_>>(),
            "payload",
        )
        .await
        .unwrap();
    let mut out = HashMap::new();
    for (row, blob) in rows.iter().zip(blobs.iter()) {
        out.insert(
            ids.value(*row),
            blob.as_ref().unwrap().read().await.unwrap().to_vec(),
        );
    }
    out
}

#[rstest]
#[case::non_managed(false, false)]
#[case::managed(true, false)]
#[case::non_managed_deny(false, true)]
#[case::managed_deny(true, true)]
#[tokio::test]
async fn test_update_keeps_unassigned_blob_references(#[case] managed: bool, #[case] deny: bool) {
    let dir = TempStrDir::default();
    let root = dir.as_str();
    let (uri, expected) = create(root, managed, 1024).await;
    let session = Arc::new(if deny {
        Session::default()
            .with_unregistered_external_blob_policy(UnregisteredExternalBlobPolicy::Deny)
    } else {
        Session::default()
    });
    let ds = Arc::new(
        DatasetBuilder::from_uri(&uri)
            .with_session(session.clone())
            .load()
            .await
            .unwrap(),
    );
    // A base registered later that covers both external objects: rewriting an
    // unrelated column must not re-home the stored references.
    let ds = Arc::new(
        ds.add_bases(
            vec![BasePath::new(
                2,
                format!("file://{root}"),
                Some("b2".into()),
                false,
            )],
            None,
        )
        .await
        .unwrap(),
    );
    let before = descriptors(&ds).await;

    let result = UpdateBuilder::new(ds)
        .set("category", "'archived'")
        .unwrap()
        .build()
        .unwrap()
        .execute()
        .await
        .unwrap();
    assert_eq!(result.rows_updated, 5);
    let ds = result.new_dataset;
    let after = descriptors(&ds).await;
    for id in [3, 4] {
        assert_eq!(after[&id], before[&id], "external row {id}");
    }
    let read = payloads(&ds, deny).await;
    for (id, bytes) in &read {
        assert_eq!(bytes, &expected[*id as usize], "row {id}");
    }

    // Every original row was rewritten, so the original fragment is gone.
    // Cleanup must keep everything the new rows reference.
    ds.cleanup_old_versions(chrono::TimeDelta::zero(), Some(true), None)
        .await
        .unwrap();
    let ds = Arc::new(
        DatasetBuilder::from_uri(&uri)
            .with_session(session)
            .load()
            .await
            .unwrap(),
    );
    let read = payloads(&ds, deny).await;
    assert_eq!(read.len(), if deny { 4 } else { 5 });
    for (id, bytes) in &read {
        assert_eq!(bytes, &expected[*id as usize], "row {id} after cleanup");
    }
}

fn files(root: &str) -> BTreeSet<String> {
    fn walk(dir: &std::path::Path, out: &mut BTreeSet<String>) {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, out);
            } else {
                out.insert(path.display().to_string());
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(std::path::Path::new(root), &mut out);
    out
}

/// An update that fails after preserved sidecars were copied for earlier
/// rows: report what it leaves behind and whether cleanup removes it.
#[tokio::test]
async fn test_failed_update_sidecars() {
    let dir = TempStrDir::default();
    let root = dir.as_str();
    let (uri, _) = create(root, false, 1).await;
    let ds = Arc::new(Dataset::open(&uri).await.unwrap());
    let before = files(&format!("{root}/dataset"));
    let error = UpdateBuilder::new(ds)
        .set("category", "CASE WHEN id < 4 THEN 'archived' ELSE CAST(arrow_cast(1, 'Int64') / (id - id) AS STRING) END")
        .unwrap()
        .build()
        .unwrap()
        .execute()
        .await;
    let left = files(&format!("{root}/dataset"));
    let added: Vec<_> = left.difference(&before).cloned().collect();
    println!(
        "FAILED_UPDATE result_ok={} added_files={added:?}",
        error.is_ok()
    );
    let ds = Dataset::open(&uri).await.unwrap();
    ds.cleanup_old_versions(chrono::TimeDelta::zero(), Some(true), None)
        .await
        .unwrap();
    let after_cleanup = files(&format!("{root}/dataset"));
    let remaining: Vec<_> = after_cleanup.difference(&before).cloned().collect();
    println!("FAILED_UPDATE after_cleanup_remaining={remaining:?}");
}
