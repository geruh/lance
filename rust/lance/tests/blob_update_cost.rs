// Phase 2 Experiment 3 cost harness (test-only, not for merge).
//
// Measures an UPDATE that assigns only a non-blob column on a table whose
// rows carry inline, packed, dedicated and external Blob v2 payloads:
// object-store bytes read and written, peak heap growth, and wall time.
// Also checks every payload still reads back byte for byte.

use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicIsize, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance::blob::BlobFieldOptions;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::{UpdateBuilder, WriteParams};
use lance::{BlobArrayBuilder, Dataset};
use lance_core::utils::tempfile::TempStrDir;
use lance_file::version::LanceFileVersion;
use lance_io::object_store::ObjectStoreParams;
use lance_io::utils::tracking_store::IOTracker;
use lance_table::format::BasePath;

struct Peak;
static ON: AtomicBool = AtomicBool::new(false);
static CUR: AtomicIsize = AtomicIsize::new(0);
static MAX: AtomicIsize = AtomicIsize::new(0);
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
fn grow(n: usize) {
    if ON.load(Relaxed) {
        ALLOCS.fetch_add(1, Relaxed);
        let now = CUR.fetch_add(n as isize, Relaxed) + n as isize;
        MAX.fetch_max(now, Relaxed);
    }
}
fn shrink(n: usize) {
    if ON.load(Relaxed) {
        CUR.fetch_sub(n as isize, Relaxed);
    }
}
// SAFETY: forwards every call to System unchanged.
unsafe impl GlobalAlloc for Peak {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        grow(l.size());
        unsafe { System.alloc(l) }
    }
    unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
        grow(l.size());
        unsafe { System.alloc_zeroed(l) }
    }
    unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
        shrink(l.size());
        unsafe { System.dealloc(p, l) }
    }
    unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
        if n >= l.size() {
            grow(n - l.size());
        } else {
            shrink(l.size() - n);
        }
        unsafe { System.realloc(p, l, n) }
    }
}
#[global_allocator]
static A: Peak = Peak;

const ROWS: usize = 32;

fn payload(i: usize) -> Vec<u8> {
    let len = match i % 4 {
        0 => 2 << 20,   // dedicated (> 1 MiB threshold)
        1 => 128 << 10, // packed
        _ => 1 << 10,   // inline
    };
    (0..len).map(|b| ((b + i) % 251) as u8).collect()
}

async fn fixture(root: &str, managed: bool) -> (String, Vec<Vec<u8>>) {
    std::fs::create_dir_all(format!("{root}/base")).unwrap();
    let mut expected = Vec::new();
    let mut blobs = BlobArrayBuilder::new(ROWS);
    for i in 0..ROWS {
        if i % 4 == 3 {
            let bytes = payload(i + 1000);
            std::fs::write(format!("{root}/base/obj{i}"), &bytes).unwrap();
            blobs
                .push_uri(format!("file://{root}/base/obj{i}"))
                .unwrap();
            expected.push(bytes);
        } else {
            let bytes = payload(i);
            blobs.push_bytes(&bytes).unwrap();
            expected.push(bytes);
        }
    }
    let options = BlobFieldOptions::default()
        .with_inline_size_threshold(4 << 10)
        .with_dedicated_size_threshold(NonZeroUsize::new(1 << 20).unwrap());
    let mut metadata = HashMap::new();
    if managed {
        metadata.insert("lance.blob.managed".to_string(), "true".to_string());
    }
    let schema = Arc::new(Schema::new_with_metadata(
        vec![
            Field::new("id", DataType::Int64, false),
            Field::new("category", DataType::Utf8, true),
            lance::blob::blob_field_with_options("payload", true, options),
        ],
        metadata,
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS as i64)),
            Arc::new(StringArray::from(vec!["new"; ROWS])),
            blobs.finish().unwrap(),
        ],
    )
    .unwrap();
    let uri = format!("{root}/dataset");
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &uri,
        Some(WriteParams {
            data_storage_version: Some(LanceFileVersion::V2_2),
            initial_bases: Some(vec![BasePath::new(
                1,
                format!("file://{root}/base"),
                Some("b".into()),
                false,
            )]),
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    (uri, expected)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn update_cost() {
    for managed in [false, true] {
        for (label, filter) in [("one_row", Some("id = 5")), ("all_rows", None)] {
            for trial in 0..5 {
                let dir = TempStrDir::default();
                let (uri, expected) = fixture(dir.as_str(), managed).await;
                let tracker = Arc::new(IOTracker::default());
                let ds = DatasetBuilder::from_uri(&uri)
                    .with_store_params(ObjectStoreParams {
                        object_store_wrapper: Some(tracker.clone()),
                        ..Default::default()
                    })
                    .load()
                    .await
                    .unwrap();
                let mut builder = UpdateBuilder::new(Arc::new(ds));
                if let Some(filter) = filter {
                    builder = builder.update_where(filter).unwrap();
                }
                let job = builder
                    .set("category", "'archived'")
                    .unwrap()
                    .build()
                    .unwrap();
                tracker.incremental_stats();
                CUR.store(0, Relaxed);
                MAX.store(0, Relaxed);
                ALLOCS.store(0, Relaxed);
                ON.store(true, Relaxed);
                let start = Instant::now();
                let result = job.execute().await.unwrap();
                let micros = start.elapsed().as_micros();
                ON.store(false, Relaxed);
                let io = tracker.incremental_stats();
                let updated = result.rows_updated;
                let ds = Arc::new(result.new_dataset);
                let ids = ds
                    .scan()
                    .project(&["id"])
                    .unwrap()
                    .try_into_batch()
                    .await
                    .unwrap();
                let ids = ids
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .clone();
                let blobs = ds
                    .take_blobs_by_indices(&(0..ROWS as u64).collect::<Vec<_>>(), "payload")
                    .await
                    .unwrap();
                for (row, blob) in blobs.iter().enumerate() {
                    let bytes = blob.as_ref().unwrap().read().await.unwrap();
                    assert_eq!(
                        bytes.as_ref(),
                        expected[ids.value(row) as usize].as_slice(),
                        "row id {}",
                        ids.value(row)
                    );
                }
                println!(
                    "COST managed={managed} op={label} trial={trial} rows_updated={updated} read_bytes={} written_bytes={} read_iops={} peak_heap={} allocs={} micros={micros}",
                    io.read_bytes,
                    io.written_bytes,
                    io.read_iops,
                    MAX.load(Relaxed),
                    ALLOCS.load(Relaxed),
                );
            }
        }
    }
}
