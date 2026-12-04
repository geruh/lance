// Phase 1 diagnosis probes (test-only, not for merge).
//
// Each probe prints a `PROBE <name>: ...` line describing what Lance did. The
// probes assert nothing about the desired behavior: they record current main.

use std::sync::{Arc, atomic::Ordering::SeqCst};

use arrow_array::Array;
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt8Type, UInt32Type};
use arrow_array::{
    ArrayRef, Int64Array, LargeBinaryArray, RecordBatch, RecordBatchIterator, StringArray,
    StructArray, UInt8Array, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{MergeInsertBuilder, UpdateBuilder, WhenMatched, WhenNotMatched, WriteParams};
use lance::session::{Session, UnregisteredExternalBlobPolicy};
use lance::{BlobArrayBuilder, Dataset, blob_field};
use lance_core::datatypes::{BLOB_V2_LOGICAL_MINIMAL_FIELDS, BLOB_V2_PREPARED_FIELDS, BlobKind};
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_table::format::BasePath;
use lance_table_runtime::blob::{AUDIT_OP_VALIDATE, AUDIT_RESOLUTIONS, AUDIT_VALIDATE_BATCH};

struct Fixture {
    _dir: TempStrDir,
    root: String,
    uri: String,
}

impl Fixture {
    fn new() -> Self {
        let dir = TempStrDir::default();
        let root = dir.as_str().to_string();
        std::fs::create_dir_all(format!("{root}/base")).unwrap();
        std::fs::create_dir_all(format!("{root}/outside")).unwrap();
        std::fs::write(format!("{root}/base/obj"), b"inside").unwrap();
        std::fs::write(format!("{root}/outside/obj"), b"outside").unwrap();
        let uri = format!("{root}/dataset");
        Self { _dir: dir, root, uri }
    }
    fn inside(&self) -> String {
        format!("file://{}/base/obj", self.root)
    }
    fn outside(&self) -> String {
        format!("file://{}/outside/obj", self.root)
    }
    fn params(&self) -> WriteParams {
        WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            initial_bases: Some(vec![BasePath::new(
                1,
                format!("file://{}/base", self.root),
                Some("b1".into()),
                false,
            )]),
            ..Default::default()
        }
    }
}

fn schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        blob_field("payload", true),
    ]))
}

fn batch(ids: &[i64], blobs: ArrayRef, schema: Arc<Schema>) -> RecordBatch {
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec())), blobs]).unwrap()
}

fn uris(values: &[String]) -> ArrayRef {
    let mut b = BlobArrayBuilder::new(values.len());
    for v in values {
        b.push_uri(v.clone()).unwrap();
    }
    b.finish().unwrap()
}

fn bytes(n: usize) -> ArrayRef {
    let mut b = BlobArrayBuilder::new(n);
    for _ in 0..n {
        b.push_bytes(b"old").unwrap();
    }
    b.finish().unwrap()
}

async fn create(f: &Fixture, blobs: ArrayRef, n: usize, allow_outside: bool) -> Dataset {
    let ids: Vec<i64> = (0..n as i64).collect();
    let s = schema();
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(&ids, blobs, s.clone()))], s),
        &f.uri,
        Some(WriteParams {
            allow_external_blob_outside_bases: allow_outside,
            ..f.params()
        }),
    )
    .await
    .unwrap()
}

/// `(kind, base_id, uri)` of every stored payload descriptor.
async fn descriptors(ds: &Dataset) -> Vec<(u8, u32, String)> {
    let b = ds.scan().project(&["payload"]).unwrap().try_into_batch().await.unwrap();
    let d = b.column(0).as_struct();
    let k = d.column_by_name("kind").unwrap().as_primitive::<UInt8Type>();
    let id = d.column_by_name("blob_id").unwrap().as_primitive::<UInt32Type>();
    let u = d.column_by_name("blob_uri").unwrap().as_string::<i32>();
    (0..d.len()).map(|i| (k.value(i), id.value(i), u.value(i).to_string())).collect()
}

fn prepared_external(base_id: u32, uri: &str) -> ArrayRef {
    Arc::new(
        StructArray::try_new(
            BLOB_V2_PREPARED_FIELDS.clone(),
            vec![
                Arc::new(UInt8Array::from(vec![BlobKind::External as u8])),
                Arc::new(LargeBinaryArray::new_null(1)),
                Arc::new(StringArray::from(vec![uri])),
                Arc::new(UInt32Array::from(vec![base_id])),
                Arc::new(UInt64Array::from(vec![0])),
                Arc::new(UInt64Array::from(vec![0])),
            ],
            None,
        )
        .unwrap(),
    )
}

/// A caller appends the prepared layout with a resolved `(base_id, uri)`.
#[tokio::test]
async fn probe_prepared_append() {
    for (label, base_id, which) in [("absolute_outside", 0u32, "outside"), ("unregistered_base_99", 99, "rel")] {
        let f = Fixture::new();
        let mut ds = create(&f, bytes(1), 1, false).await;
        let uri = match which {
            "outside" => f.outside(),
            _ => "obj".to_string(),
        };
        let prepared_field = Field::new("payload", DataType::Struct(BLOB_V2_PREPARED_FIELDS.clone()), true)
            .with_metadata(blob_field("payload", true).metadata().clone());
        let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), prepared_field]));
        let b = batch(&[1], prepared_external(base_id, &uri), s.clone());
        let result = ds
            .append(RecordBatchIterator::new(vec![Ok(b)], s), None)
            .await;
        match result {
            Ok(()) => println!("PROBE prepared_append_{label}: ACCEPTED, stored={:?}", descriptors(&ds).await),
            Err(e) => println!("PROBE prepared_append_{label}: refused: {e}"),
        }
    }
}

/// Merge-insert source whose blob column is a plain logical struct without the
/// blob v2 extension name, referencing an object outside every base.
#[tokio::test]
async fn probe_merge_insert_extensionless_source() {
    let f = Fixture::new();
    let ds = create(&f, bytes(2), 2, false).await;
    let plain = Field::new("payload", DataType::Struct(BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone()), true);
    let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), plain]));
    let blobs = Arc::new(
        StructArray::try_new(
            BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone(),
            vec![Arc::new(LargeBinaryArray::new_null(1)), Arc::new(StringArray::from(vec![f.outside()]))],
            None,
        )
        .unwrap(),
    ) as ArrayRef;
    let source = RecordBatchIterator::new(vec![Ok(batch(&[0], blobs, s.clone()))], s);
    let mut b = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()]).unwrap();
    b.when_matched(WhenMatched::UpdateAll).when_not_matched(WhenNotMatched::InsertAll);
    match b.try_build().unwrap().execute_reader(source).await {
        Ok((ds, _)) => println!("PROBE merge_insert_extensionless_outside: ACCEPTED, stored={:?}", descriptors(&ds).await),
        Err(e) => println!("PROBE merge_insert_extensionless_outside: refused: {e}"),
    }
}

/// Control: the same merge with the extension present.
#[tokio::test]
async fn probe_merge_insert_extension_control() {
    let f = Fixture::new();
    let ds = create(&f, bytes(2), 2, false).await;
    let s = schema();
    let source = RecordBatchIterator::new(vec![Ok(batch(&[0], uris(&[f.outside()]), s.clone()))], s);
    let mut b = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()]).unwrap();
    b.when_matched(WhenMatched::UpdateAll).when_not_matched(WhenNotMatched::InsertAll);
    match b.try_build().unwrap().execute_reader(source).await {
        Ok((ds, _)) => println!("PROBE merge_insert_extension_outside: ACCEPTED, stored={:?}", descriptors(&ds).await),
        Err(e) => println!("PROBE merge_insert_extension_outside: refused: {e}"),
    }
}

/// Public `FileFragment::write_columns` with a new outside-base URI.
#[tokio::test]
async fn probe_write_columns_outside() {
    let f = Fixture::new();
    let ds = create(&f, bytes(1), 1, false).await;
    let projection = ds.schema().project(&["payload"]).unwrap();
    let s = Arc::new(Schema::new(vec![blob_field("payload", true)]));
    let b = RecordBatch::try_new(s, vec![uris(&[f.outside()])]).unwrap();
    let frag = ds.get_fragments().remove(0);
    match frag.write_columns(futures::stream::iter([Ok(b)]), &projection).await {
        Ok(group) => println!("PROBE write_columns_outside: ACCEPTED at staging: {group:?}"),
        Err(e) => println!("PROBE write_columns_outside: refused: {e}"),
    }
}

/// An absolute reference admitted under Allow, then an UPDATE of an unrelated
/// column in a Deny session.
#[tokio::test]
async fn probe_deny_update_untouched_absolute() {
    let f = Fixture::new();
    let ds = create(&f, uris(&[f.outside(), f.inside()]), 2, true).await;
    println!("PROBE deny_update stored before={:?}", descriptors(&ds).await);
    let session = Arc::new(Session::default().with_unregistered_external_blob_policy(UnregisteredExternalBlobPolicy::Deny));
    let ds = DatasetBuilder::from_uri(&f.uri).with_session(session).load().await.unwrap();
    let result = UpdateBuilder::new(Arc::new(ds)).update_where("id = 0").unwrap().set("id", "id + 10").unwrap().build().unwrap().execute().await;
    match result {
        Ok(r) => println!("PROBE deny_update_untouched_absolute: ok, stored after={:?}", descriptors(&r.new_dataset).await),
        Err(e) => println!("PROBE deny_update_untouched_absolute: FAILED: {e}"),
    }
}

/// A reference stored under base 1, then a narrower base 2 is registered: does
/// rewriting an untouched row re-home it?
#[tokio::test]
async fn probe_rehome_on_rewrite() {
    let f = Fixture::new();
    std::fs::create_dir_all(format!("{}/base/sub", f.root)).unwrap();
    std::fs::write(format!("{}/base/sub/obj", f.root), b"sub").unwrap();
    let sub = format!("file://{}/base/sub/obj", f.root);
    let ds = create(&f, uris(&[sub.clone(), f.outside()]), 2, true).await;
    let before = descriptors(&ds).await;
    let ds = Arc::new(ds);
    let added = ds
        .add_bases(vec![BasePath::new(2, format!("file://{}/base/sub", f.root), Some("b2".into()), false)], None)
        .await;
    let ds = match added {
        Ok(ds) => Arc::new(ds),
        Err(e) => {
            println!("PROBE rehome: could not add base: {e}");
            return;
        }
    };
    // Register the outside directory too, so the absolute reference falls under a base.
    let ds = ds
        .add_bases(vec![BasePath::new(3, format!("file://{}/outside", f.root), Some("b3".into()), false)], None)
        .await
        .unwrap();
    let r = UpdateBuilder::new(Arc::new(ds)).set("id", "id + 10").unwrap().build().unwrap().execute().await.unwrap();
    println!("PROBE rehome_on_rewrite: before={before:?} after={:?}", descriptors(&r.new_dataset).await);
}

/// Resolver and validation calls per operation, for N rows that each carry a
/// new in-base URI (one shared URI, or N distinct).
#[tokio::test]
async fn probe_operation_counts() {
    let n = 256;
    for distinct in [false, true] {
        for op in ["append", "update", "merge_insert", "update_unassigned"] {
            let f = Fixture::new();
            for i in 0..n {
                std::fs::write(format!("{}/base/obj{i}", f.root), b"x").unwrap();
            }
            let new_uris: Vec<String> = (0..n).map(|i| if distinct { format!("file://{}/base/obj{i}", f.root) } else { f.inside() }).collect();
            let initial = if op == "update_unassigned" { uris(&new_uris) } else { bytes(n) };
            let ds = create(&f, initial, n, false).await;
            let ids: Vec<i64> = (0..n as i64).collect();
            AUDIT_RESOLUTIONS.store(0, SeqCst);
            AUDIT_VALIDATE_BATCH.store(0, SeqCst);
            AUDIT_OP_VALIDATE.store(0, SeqCst);
            match op {
                "append" => {
                    let mut ds = ds;
                    let s = schema();
                    ds.append(RecordBatchIterator::new(vec![Ok(batch(&ids, uris(&new_uris), s.clone()))], s), None).await.unwrap();
                }
                "update" => {
                    // SQL assignment needs a string column; build the URI from the id.
                    let base = format!("file://{}/base/obj", f.root);
                    let expr = if distinct {
                        format!("named_struct('uri', concat('{base}', CAST(id AS VARCHAR)))")
                    } else {
                        format!("named_struct('uri', '{}')", f.inside())
                    };
                    UpdateBuilder::new(Arc::new(ds)).set("payload", &expr).unwrap().build().unwrap().execute().await.unwrap();
                }
                "update_unassigned" => {
                    UpdateBuilder::new(Arc::new(ds)).set("id", "id + 1").unwrap().build().unwrap().execute().await.unwrap();
                }
                _ => {
                    let s = schema();
                    let source = RecordBatchIterator::new(vec![Ok(batch(&ids, uris(&new_uris), s.clone()))], s);
                    let mut b = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()]).unwrap();
                    b.when_matched(WhenMatched::UpdateAll).when_not_matched(WhenNotMatched::InsertAll);
                    b.try_build().unwrap().execute_reader(source).await.unwrap();
                }
            }
            println!(
                "PROBE counts op={op} rows={n} distinct_uris={} resolve_external_uri={} validate_batch={} op_level_validate={}",
                if distinct { n } else { 1 },
                AUDIT_RESOLUTIONS.load(SeqCst),
                AUDIT_VALIDATE_BATCH.load(SeqCst),
                AUDIT_OP_VALIDATE.load(SeqCst),
            );
        }
    }
}

fn ranged(uri: &str, position: u64, size: u64) -> ArrayRef {
    use lance_core::datatypes::BLOB_V2_LOGICAL_FIELDS;
    let f = blob_field("payload", true);
    let _ = f;
    Arc::new(
        StructArray::try_new(
            BLOB_V2_LOGICAL_FIELDS.clone(),
            vec![
                Arc::new(LargeBinaryArray::new_null(1)),
                Arc::new(StringArray::from(vec![uri])),
                Arc::new(UInt64Array::from(vec![position])),
                Arc::new(UInt64Array::from(vec![size])),
            ],
            None,
        )
        .unwrap(),
    )
}

/// A ranged reference supplied through each write path: is the range kept?
#[tokio::test]
async fn probe_ranged_reference_paths() {
    use lance_core::datatypes::BLOB_V2_LOGICAL_FIELDS;
    let full = Field::new("payload", DataType::Struct(BLOB_V2_LOGICAL_FIELDS.clone()), true)
        .with_metadata(blob_field("payload", true).metadata().clone());
    let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), full]));
    let ranges = |ds: &Dataset| {
        let ds = ds.clone();
        async move {
            let b = ds.scan().project(&["payload"]).unwrap().try_into_batch().await.unwrap();
            let d = b.column(0).as_struct().clone();
            let p = d.column_by_name("position").unwrap().as_primitive::<arrow_array::types::UInt64Type>().clone();
            let z = d.column_by_name("size").unwrap().as_primitive::<arrow_array::types::UInt64Type>().clone();
            (0..d.len()).map(|i| (p.value(i), z.value(i))).collect::<Vec<_>>()
        }
    };
    // append
    {
        let f = Fixture::new();
        let mut ds = create(&f, bytes(1), 1, false).await;
        let b = batch(&[1], ranged(&f.inside(), 1, 3), s.clone());
        match ds.append(RecordBatchIterator::new(vec![Ok(b)], s.clone()), None).await {
            Ok(()) => println!("PROBE ranged_append: (position,size)={:?}", ranges(&ds).await),
            Err(e) => println!("PROBE ranged_append: refused: {e}"),
        }
    }
    // merge insert, matched update and not-matched insert
    {
        let f = Fixture::new();
        let ds = create(&f, bytes(1), 1, false).await;
        let src = RecordBatch::try_new(
            s.clone(),
            vec![
                Arc::new(Int64Array::from(vec![0, 5])),
                arrow_select::concat::concat(&[ranged(&f.inside(), 1, 3).as_ref(), ranged(&f.inside(), 2, 2).as_ref()]).unwrap(),
            ],
        )
        .unwrap();
        let mut b = MergeInsertBuilder::try_new(Arc::new(ds), vec!["id".into()]).unwrap();
        b.when_matched(WhenMatched::UpdateAll).when_not_matched(WhenNotMatched::InsertAll);
        match b.try_build().unwrap().execute_reader(RecordBatchIterator::new(vec![Ok(src)], s.clone())).await {
            Ok((ds, _)) => {
                println!("PROBE ranged_merge_insert: (position,size)={:?} expect (1,3),(2,2); descriptors={:?}", ranges(&ds).await, descriptors(&ds).await);
                let ids = ds.scan().project(&["id"]).unwrap().try_into_batch().await.unwrap();
                println!("PROBE ranged_merge_insert ids={:?}", ids.column(0));
                let blobs = ds.take_blobs_by_indices(&[0, 1], "payload").await.unwrap();
                for (i, b) in blobs.iter().enumerate() {
                    let bytes = match b { Some(b) => b.read().await.map(|v| String::from_utf8_lossy(&v).to_string()), None => Ok("<null>".into()) };
                    println!("PROBE ranged_merge_insert row {i} bytes={bytes:?} (object holds \"inside\"; expect \"nsi\" / \"si\")");
                }
            }
            Err(e) => println!("PROBE ranged_merge_insert: refused: {e}"),
        }
    }
}

fn extensionless_outside(f: &Fixture) -> (Arc<Schema>, ArrayRef) {
    let plain = Field::new("payload", DataType::Struct(BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone()), true);
    let s = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false), plain]));
    let blobs = Arc::new(
        StructArray::try_new(
            BLOB_V2_LOGICAL_MINIMAL_FIELDS.clone(),
            vec![Arc::new(LargeBinaryArray::new_null(1)), Arc::new(StringArray::from(vec![f.outside()]))],
            None,
        )
        .unwrap(),
    ) as ArrayRef;
    (s, blobs)
}

#[tokio::test]
async fn probe_extensionless_other_paths() {
    // append
    {
        let f = Fixture::new();
        let mut ds = create(&f, bytes(1), 1, false).await;
        let (s, blobs) = extensionless_outside(&f);
        let b = batch(&[1], blobs, s.clone());
        match ds.append(RecordBatchIterator::new(vec![Ok(b)], s), None).await {
            Ok(()) => println!("PROBE extensionless_append: ACCEPTED stored={:?}", descriptors(&ds).await),
            Err(e) => println!("PROBE extensionless_append: refused: {e}"),
        }
    }
    // update_columns (UpdateJoin)
    {
        let f = Fixture::new();
        let ds = create(&f, bytes(1), 1, false).await;
        let (s, blobs) = extensionless_outside(&f);
        let b = batch(&[0], blobs, s.clone());
        let mut frag = ds.get_fragments().remove(0);
        match frag.update_columns(RecordBatchIterator::new(vec![Ok(b)], s), "id", "id").await {
            Ok((fragment, fields)) => println!("PROBE extensionless_update_columns: ACCEPTED fields={fields:?} files={}", fragment.files.len()),
            Err(e) => println!("PROBE extensionless_update_columns: refused: {e}"),
        }
    }
    // control: update_columns with the extension
    {
        let f = Fixture::new();
        let ds = create(&f, bytes(1), 1, false).await;
        let s = schema();
        let b = batch(&[0], uris(&[f.outside()]), s.clone());
        let mut frag = ds.get_fragments().remove(0);
        match frag.update_columns(RecordBatchIterator::new(vec![Ok(b)], s), "id", "id").await {
            Ok((_, fields)) => println!("PROBE extension_update_columns: ACCEPTED fields={fields:?}"),
            Err(e) => println!("PROBE extension_update_columns: refused: {e}"),
        }
    }
}
