// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Phase 1 diagnosis probes (test-only, not for merge).
//!
//! Each probe runs the same batch through the logical validator
//! (`BlobPreprocessor::validate_batch`, i.e. `collect_external_blob_uris`) and
//! through the full conversion (`preprocess_batch`) on a fresh preprocessor, and
//! reports whether they agree on which values are live and admissible.

use std::sync::{Arc, atomic::Ordering};

use arrow_array::cast::AsArray;
use arrow_array::types::{UInt8Type, UInt32Type};
use arrow_array::{
    Array, ArrayRef, GenericListArray, Int32Array, LargeBinaryArray, OffsetSizeTrait,
    RecordBatch, StringArray, StructArray, UInt8Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Fields, Schema};
use lance_core::datatypes::{BLOB_V2_LOGICAL_FIELDS, BLOB_V2_PREPARED_FIELDS, BlobKind};
use lance_core::Result;
use lance_io::object_store::{ObjectStore, ObjectStoreParams, ObjectStoreRegistry};
use object_store::path::Path;

use super::external::{ExternalBaseCandidate, ExternalBaseResolver};
use super::{AUDIT_RESOLUTIONS, AUDIT_VALIDATE_BATCH, BlobPreprocessor, blob_field};
use crate::session::UnregisteredExternalBlobPolicy;
use crate::write::ExternalBlobMode;

const IN_BASE: &str = "file:///registered/base/obj";
const OUTSIDE: &str = "file:///elsewhere/obj";

fn resolver(policy: UnregisteredExternalBlobPolicy) -> Arc<ExternalBaseResolver> {
    let registry = Arc::new(ObjectStoreRegistry::default());
    let base = ObjectStore::extract_path_from_uri(registry.clone(), "file:///registered/base")
        .unwrap();
    let mut resolver = ExternalBaseResolver::new(
        vec![ExternalBaseCandidate {
            base_id: 1,
            store_prefix: "file".to_string(),
            base_path: base,
            store_params: ObjectStoreParams::default(),
        }],
        registry,
    );
    resolver.unregistered_external_blob_policy = policy;
    Arc::new(resolver)
}

fn preprocessor(schema: &Schema, policy: UnregisteredExternalBlobPolicy) -> BlobPreprocessor {
    let schema = lance_core::datatypes::Schema::try_from(schema).unwrap();
    BlobPreprocessor::new(
        ObjectStore::memory(),
        Path::from("data"),
        "probe".into(),
        &schema,
        Some(resolver(policy)),
        false,
        ExternalBlobMode::Reference,
        Arc::new(ObjectStoreRegistry::default()),
        ObjectStoreParams::default(),
        None,
    )
    .unwrap()
}

/// A logical value: `Ok(bytes)`, `Err(uri)`, `Both` (invalid), or null.
#[derive(Clone, Copy)]
enum V {
    Data(&'static [u8]),
    Uri(&'static str),
    Both,
    Null,
}

fn logical(values: &[V]) -> ArrayRef {
    let data = LargeBinaryArray::from(
        values
            .iter()
            .map(|v| match v {
                V::Data(d) => Some(*d),
                V::Both => Some(&b"x"[..]),
                _ => None,
            })
            .collect::<Vec<_>>(),
    );
    let uri = StringArray::from(
        values
            .iter()
            .map(|v| match v {
                V::Uri(u) => Some(*u),
                V::Both => Some(IN_BASE),
                _ => None,
            })
            .collect::<Vec<_>>(),
    );
    let nulls = NullBuffer::from(values.iter().map(|v| !matches!(v, V::Null)).collect::<Vec<_>>());
    Arc::new(
        StructArray::try_new(
            BLOB_V2_LOGICAL_FIELDS.clone(),
            vec![
                Arc::new(data),
                Arc::new(uri),
                Arc::new(UInt64Array::new_null(values.len())),
                Arc::new(UInt64Array::new_null(values.len())),
            ],
            Some(nulls),
        )
        .unwrap(),
    )
}

fn blob_type() -> DataType {
    DataType::Struct(BLOB_V2_LOGICAL_FIELDS.clone())
}

fn logical_blob_field(name: &str) -> Field {
    Field::new(name, blob_type(), true).with_metadata(blob_field(name, true).metadata().clone())
}

struct Outcome {
    validate: Result<()>,
    convert: Result<RecordBatch>,
    resolutions_validate: usize,
    resolutions_convert: usize,
}

async fn run(writer_schema: &Schema, batch: &RecordBatch) -> Outcome {
    run_with(writer_schema, batch, UnregisteredExternalBlobPolicy::Allow).await
}

async fn run_with(
    writer_schema: &Schema,
    batch: &RecordBatch,
    policy: UnregisteredExternalBlobPolicy,
) -> Outcome {
    AUDIT_RESOLUTIONS.store(0, Ordering::SeqCst);
    let validate = preprocessor(writer_schema, policy).validate_batch(batch).await;
    let resolutions_validate = AUDIT_RESOLUTIONS.swap(0, Ordering::SeqCst);
    let convert = preprocessor(writer_schema, policy)
        .preprocess_batch(batch)
        .await;
    let resolutions_convert = AUDIT_RESOLUTIONS.swap(0, Ordering::SeqCst);
    Outcome {
        validate,
        convert,
        resolutions_validate,
        resolutions_convert,
    }
}

fn report(name: &str, o: &Outcome) {
    println!(
        "PROBE {name}: validate={} convert={} resolutions(validate={}, convert_incl_validate={})",
        match &o.validate {
            Ok(()) => "ok".to_string(),
            Err(e) => format!("ERR({e})"),
        },
        match &o.convert {
            Ok(b) => format!("ok({} rows)", b.num_rows()),
            Err(e) => format!("ERR({e})"),
        },
        o.resolutions_validate,
        o.resolutions_convert,
    );
}

fn single(field: Field, array: ArrayRef) -> (Schema, RecordBatch) {
    let schema = Schema::new(vec![field]);
    let batch = RecordBatch::try_new(Arc::new(schema.clone()), vec![array]).unwrap();
    (schema, batch)
}

/// Sliced at a non-byte-aligned offset: the invalid and out-of-base values lie
/// only in rows the slice excludes.
#[tokio::test]
async fn probe_sliced_top_level_unaligned() {
    let mut values = vec![V::Both, V::Uri(OUTSIDE), V::Both];
    values.extend([V::Uri(IN_BASE), V::Data(b"ok"), V::Null, V::Uri(IN_BASE)]);
    values.extend([V::Both, V::Uri(OUTSIDE)]);
    let array = logical(&values).slice(3, 4);
    let (schema, batch) = single(logical_blob_field("blob"), array);
    let o = run(&schema, &batch).await;
    report("sliced_top_level_unaligned", &o);
    assert!(o.validate.is_ok());
    let out = o.convert.unwrap();
    let kinds = out.column(0).as_struct().column_by_name("kind").unwrap().as_primitive::<UInt8Type>().clone();
    let ids = out.column(0).as_struct().column_by_name("blob_id").unwrap().as_primitive::<UInt32Type>().clone();
    assert_eq!(kinds.value(0), BlobKind::External as u8);
    assert_eq!(ids.value(0), 1);
    assert!(out.column(0).is_null(2));
}

/// A live invalid row at a non-byte-aligned slice offset must be refused, with
/// the same row number from both walkers.
#[tokio::test]
async fn probe_sliced_top_level_live_invalid() {
    let values = [V::Data(b"a"), V::Data(b"a"), V::Data(b"a"), V::Data(b"a"), V::Data(b"a"), V::Both, V::Data(b"a")];
    let array = logical(&values).slice(3, 4);
    let (schema, batch) = single(logical_blob_field("blob"), array);
    let o = run(&schema, &batch).await;
    report("sliced_top_level_live_invalid", &o);
    assert!(o.validate.is_err());
    assert!(o.convert.is_err());
}

/// Invalid values under a null struct parent whose validity bitmap starts at a
/// non-byte-aligned offset.
#[tokio::test]
async fn probe_null_parent_unaligned() {
    let blob = logical(&[V::Data(b"a"), V::Both, V::Uri(IN_BASE), V::Uri(OUTSIDE), V::Both, V::Data(b"b"), V::Both, V::Data(b"c"), V::Uri(OUTSIDE), V::Data(b"d")]);
    let label = Arc::new(Int32Array::from_iter_values(0..10)) as ArrayRef;
    let fields = Fields::from(vec![Field::new("label", DataType::Int32, true), logical_blob_field("blob")]);
    let parent_valid = vec![true, false, true, false, false, true, false, true, false, true];
    let parent = StructArray::try_new(fields.clone(), vec![label, blob], Some(NullBuffer::from(parent_valid))).unwrap();
    let array: ArrayRef = Arc::new(parent.slice(1, 8));
    let (schema, batch) = single(Field::new("s", DataType::Struct(fields), true), array);
    let o = run(&schema, &batch).await;
    report("null_parent_unaligned", &o);
    assert!(o.validate.is_ok());
    assert!(o.convert.is_ok());
}

/// The input struct orders its children differently from the writer schema.
#[tokio::test]
async fn probe_reordered_struct_children() {
    let writer_fields = Fields::from(vec![logical_blob_field("blob"), Field::new("label", DataType::Int32, true)]);
    let writer_schema = Schema::new(vec![Field::new("s", DataType::Struct(writer_fields), true)]);
    let input_fields = Fields::from(vec![Field::new("label", DataType::Int32, true), logical_blob_field("blob")]);
    let input = StructArray::try_new(
        input_fields.clone(),
        vec![Arc::new(Int32Array::from(vec![1, 2])), logical(&[V::Uri(IN_BASE), V::Data(b"x")])],
        None,
    )
    .unwrap();
    let input_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Struct(input_fields), true)]));
    let batch = RecordBatch::try_new(input_schema, vec![Arc::new(input)]).unwrap();
    let o = run(&writer_schema, &batch).await;
    report("reordered_struct_children", &o);
}

fn list_of<O: OffsetSizeTrait>(item: Field, values: ArrayRef, offsets: Vec<usize>, valid: Vec<bool>) -> (Field, ArrayRef) {
    let item = Arc::new(item);
    let list = GenericListArray::<O>::try_new(
        item.clone(),
        OffsetBuffer::new(ScalarBuffer::from(offsets.into_iter().map(O::usize_as).collect::<Vec<_>>())),
        values,
        Some(NullBuffer::from(valid)),
    )
    .unwrap();
    let dt = if O::IS_LARGE { DataType::LargeList(item) } else { DataType::List(item) };
    (Field::new("l", dt, true), Arc::new(list))
}

/// Invalid items under null list rows with non-empty ranges, and before the
/// first / after the last offset of a sliced list.
async fn probe_list_dead_items<O: OffsetSizeTrait>(name: &str) {
    // items:      0     1        2          3       4     5         6     7       8
    let items = logical(&[V::Both, V::Uri(IN_BASE), V::Both, V::Uri(OUTSIDE), V::Data(b"a"), V::Both, V::Data(b"b"), V::Uri(IN_BASE), V::Both]);
    // rows: [0,1) [1,2) [2,4)=null [4,5) [5,6)=null [6,8) [8,9)
    let (field, list) = list_of::<O>(logical_blob_field("item"), items, vec![0, 1, 2, 4, 5, 6, 8, 9], vec![true, true, false, true, false, true, true]);
    // keep rows 1..=5: items 0 and 8 are outside the offsets.
    let array = list.slice(1, 5);
    let (schema, batch) = single(field, array);
    let o = run(&schema, &batch).await;
    report(name, &o);
    assert!(o.validate.is_ok());
    assert!(o.convert.is_ok());
}

#[tokio::test]
async fn probe_list_dead_items_i32() {
    probe_list_dead_items::<i32>("list_dead_items").await;
}

#[tokio::test]
async fn probe_list_dead_items_i64() {
    probe_list_dead_items::<i64>("large_list_dead_items").await;
}

/// list<struct<blob>> with a null struct inside a live list row.
#[tokio::test]
async fn probe_list_of_struct_null_inner() {
    let fields = Fields::from(vec![logical_blob_field("blob")]);
    let inner = StructArray::try_new(fields.clone(), vec![logical(&[V::Data(b"a"), V::Both, V::Uri(IN_BASE)])], Some(NullBuffer::from(vec![true, false, true]))).unwrap();
    let (field, list) = list_of::<i32>(Field::new("item", DataType::Struct(fields), true), Arc::new(inner), vec![0, 3], vec![true]);
    let (schema, batch) = single(field, list);
    let o = run(&schema, &batch).await;
    report("list_of_struct_null_inner", &o);
    assert!(o.validate.is_ok());
    assert!(o.convert.is_ok());
}

#[tokio::test]
async fn probe_empty_batch() {
    let (schema, batch) = single(logical_blob_field("blob"), logical(&[]));
    let o = run(&schema, &batch).await;
    report("empty_batch", &o);
    assert!(o.validate.is_ok());
    assert_eq!(o.convert.unwrap().num_rows(), 0);
}

/// Resolver calls for N rows sharing one URI, and for N distinct URIs.
#[tokio::test]
async fn probe_resolution_counts() {
    for (name, distinct) in [("same_uri", false), ("distinct_uris", true)] {
        let uris: Vec<String> = (0..64).map(|i| if distinct { format!("{IN_BASE}{i}") } else { IN_BASE.to_string() }).collect();
        let n = uris.len();
        let blob = StructArray::try_new(
            BLOB_V2_LOGICAL_FIELDS.clone(),
            vec![
                Arc::new(LargeBinaryArray::new_null(n)),
                Arc::new(StringArray::from(uris)),
                Arc::new(UInt64Array::new_null(n)),
                Arc::new(UInt64Array::new_null(n)),
            ],
            None,
        )
        .unwrap();
        let (schema, batch) = single(logical_blob_field("blob"), Arc::new(blob));
        AUDIT_VALIDATE_BATCH.store(0, Ordering::SeqCst);
        let o = run(&schema, &batch).await;
        report(&format!("resolution_counts_{name}_64_rows"), &o);
        println!("PROBE resolution_counts_{name}: validate_batch calls={}", AUDIT_VALIDATE_BATCH.load(Ordering::SeqCst));
        assert!(o.convert.is_ok());
    }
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

/// Prepared input carries a resolved `(base_id, uri)` pair. Logical input with
/// the same target is refused under both policies; does prepared input pass?
#[tokio::test]
async fn probe_prepared_external_admission() {
    let prepared_field = |name: &str| {
        Field::new(name, DataType::Struct(BLOB_V2_PREPARED_FIELDS.clone()), true)
            .with_metadata(blob_field(name, true).metadata().clone())
    };
    for policy in [UnregisteredExternalBlobPolicy::Allow, UnregisteredExternalBlobPolicy::Deny] {
        let (schema, batch) = single(logical_blob_field("blob"), logical(&[V::Uri(OUTSIDE)]));
        let o = run_with(&schema, &batch, policy).await;
        report(&format!("logical_outside_base_{policy:?}"), &o);
        for (label, base_id, uri) in [
            ("absolute_outside", 0, OUTSIDE),
            ("unregistered_base_99", 99, "obj"),
            ("registered_base_dotdot", 1, "../../elsewhere/obj"),
        ] {
            let (schema, batch) = single(prepared_field("blob"), prepared_external(base_id, uri));
            let o = run_with(&schema, &batch, policy).await;
            report(&format!("prepared_{label}_{policy:?}"), &o);
        }
    }
}
