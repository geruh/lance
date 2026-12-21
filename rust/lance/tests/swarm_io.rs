// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Opt-in one-object experiment. Set LSM_SPAN_OUT to a fresh JSONL file.
//! Both variants use the same Arrow IPC codec, uncompressed per-span layout
//! dictionary and authenticated directory. Neither changes the durable reader.

use std::io::Write;
use std::num::NonZero;
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use lance_core::Result;
use lance_file::version::ConcreteFileVersion;
use lance_io::object_store::ObjectStore;
use lance_io::scheduler::{ScanScheduler, SchedulerConfig};
use lance_table::format::{DataFile, Fragment, pb};
use lance_table::io::manifest_lsm::{
    LayoutDictBuilder, LayoutDictResolver,
    arrow_leaf::{decode_ipc_leaf_stream, encode_frag_base_leaf_ipc, materialize_frag_base_batch},
};
use object_store::path::Path;
use prost::Message;
use rand::{SeedableRng, rngs::StdRng, seq::SliceRandom};
use serde_json::json;
use uuid::Uuid;

#[derive(Clone, Message)]
struct Directory {
    #[prost(message, repeated, tag = "1")]
    spans: Vec<Span>,
}

#[derive(Clone, Message)]
struct Span {
    #[prost(int32, tag = "1")]
    first_field: i32,
    #[prost(int32, tag = "2")]
    last_field: i32,
    #[prost(uint64, tag = "3")]
    offset: u64,
    #[prost(uint64, tag = "4")]
    end: u64,
    #[prost(bytes, tag = "5")]
    digest: Vec<u8>,
}

fn fixture(files: usize) -> Vec<Fragment> {
    let width = 1000 / files as i32;
    (0..8)
        .map(|id| {
            let mut fragment = Fragment::new(id);
            fragment.physical_rows = Some(4);
            for start in (0..1000).step_by(width as usize) {
                let key = (u128::from(id) << 32) | start as u128;
                let uuid = Uuid::from_u128(key.wrapping_mul(0xa5e73b8748821017c39456bc09daa943));
                fragment.files.push(DataFile::new(
                    format!("{id:013x}-{uuid}.lance"),
                    (start..start + width).collect(),
                    (0..width).collect(),
                    ConcreteFileVersion::V2_2,
                    NonZero::new(8192),
                    None,
                ));
            }
            fragment
        })
        .collect()
}

// One physical copy per file. The first span owns the row metadata. The
// others repeat only the join key and the IPC schema. This fixture has
// aligned, contiguous field coverage on all fragments.
fn encode(input: &[Fragment], files_per_span: usize) -> Result<(Vec<u8>, usize)> {
    let mut body = Vec::new();
    let mut spans = Vec::new();
    for start in (0..input[0].files.len()).step_by(files_per_span) {
        let end = input[0].files.len().min(start + files_per_span);
        let mut dict = LayoutDictBuilder::default();
        let mut rows = Vec::new();
        for source in input {
            let mut part = Fragment::new(source.id);
            if start == 0 {
                part.physical_rows = source.physical_rows;
            }
            for file in &source.files[start..end] {
                dict.intern_data_file(file)?;
                part.files.push(file.clone());
            }
            rows.push(part);
        }
        let offset = body.len();
        let ipc = encode_frag_base_leaf_ipc(&rows, &dict)?;
        dict.finish().encode_length_delimited(&mut body).unwrap();
        body.extend(ipc);
        spans.push(Span {
            first_field: input[0].files[start].fields[0],
            last_field: *input[0].files[end - 1].fields.last().unwrap(),
            offset: offset as u64,
            end: body.len() as u64,
            digest: blake3::hash(&body[offset..]).as_bytes().to_vec(),
        });
    }
    let dir_start = body.len();
    body.extend(Directory { spans }.encode_to_vec());
    Ok((body, dir_start))
}

fn decode(spans: &[&Span], buffers: Vec<Bytes>) -> Result<Vec<Fragment>> {
    assert_eq!(buffers.len(), spans.len());
    let mut fragments: Vec<Fragment> = Vec::new();
    for (span, mut bytes) in spans.iter().zip(buffers) {
        assert_eq!(blake3::hash(&bytes).as_bytes().as_slice(), span.digest);
        let dict = pb::LsmLayoutDict::decode_length_delimited(&mut bytes).unwrap();
        let batch = decode_ipc_leaf_stream(bytes, "span")?;
        let rows = materialize_frag_base_batch(&batch, &LayoutDictResolver::from_proto(dict))?;
        if fragments.is_empty() {
            fragments = rows;
        } else {
            assert_eq!(rows.len(), fragments.len());
            for (base, row) in fragments.iter_mut().zip(rows) {
                assert_eq!(base.id, row.id);
                base.files.extend(row.files);
            }
        }
    }
    Ok(fragments)
}

#[tokio::test]
async fn field_span_probe() -> Result<()> {
    let Ok(out) = std::env::var("LSM_SPAN_OUT") else {
        return Ok(());
    };
    let mut log = std::fs::File::create_new(out)?;
    let mut rng = StdRng::seed_from_u64(8834);
    for files in [1usize, 100, 1000] {
        let input = fixture(files);
        for trial in 0..3 {
            let mut layouts = vec![files, files.div_ceil(10)];
            layouts.dedup();
            layouts.shuffle(&mut rng);
            for (order, per_span) in layouts.into_iter().enumerate() {
                let (store, _) = ObjectStore::from_uri("memory://span-probe").await?;
                let path = Path::from("one.sst");
                let (body, dir_offset) = encode(&input, per_span)?;
                let expected_dir = blake3::hash(&body[dir_offset..]);
                let expected_pack = blake3::hash(&body);
                store.put(&path, &body).await?;
                let written = store.io_stats_incremental();
                for (label, fields) in [
                    ("original", 0..2),
                    ("interior", 499..501),
                    ("full", 0..1000),
                ] {
                    let start = Instant::now();
                    let whole = label == "full" || per_span == files;
                    let (dir_bytes, pack) = if whole {
                        let raw = store.read_range(&path, 0..body.len() as u64).await?;
                        assert_eq!(blake3::hash(&raw), expected_pack);
                        (raw.slice(dir_offset..), Some(raw))
                    } else {
                        let dir = store
                            .read_range(&path, dir_offset as u64..body.len() as u64)
                            .await?;
                        (dir, None)
                    };
                    assert_eq!(blake3::hash(&dir_bytes), expected_dir);
                    let directory = Directory::decode(dir_bytes).unwrap();
                    let selected = directory
                        .spans
                        .iter()
                        .filter(|span| {
                            span.offset == 0
                                || (span.first_field < fields.end
                                    && span.last_field >= fields.start)
                        })
                        .collect::<Vec<_>>();
                    let parts = if let Some(bytes) = pack {
                        selected
                            .iter()
                            .map(|s| bytes.slice(s.offset as usize..s.end as usize))
                            .collect()
                    } else {
                        let scheduler =
                            ScanScheduler::new(Arc::clone(&store), SchedulerConfig::new(8 << 20));
                        let reader = scheduler.open_file_for_ranges(&path).await?;
                        reader
                            .submit_request(selected.iter().map(|s| s.offset..s.end).collect(), 0)
                            .await?
                    };
                    let mut decoded = decode(&selected, parts)?;
                    let decoded_files = decoded.iter().map(|r| r.files.len()).sum::<usize>();
                    let project = |rows: &mut Vec<Fragment>| {
                        for row in rows {
                            row.files
                                .retain(|file| file.fields.iter().any(|f| fields.contains(f)));
                        }
                    };
                    project(&mut decoded);
                    let elapsed = start.elapsed();
                    let stats = store.io_stats_incremental();
                    let mut expected = input.clone();
                    project(&mut expected);
                    assert_eq!(decoded, expected);
                    assert!(stats.read_iops > 0);
                    if whole {
                        assert_eq!(stats.read_iops, 1);
                        assert_eq!(stats.read_bytes, body.len() as u64);
                    }
                    writeln!(
                        log,
                        "{}",
                        json!({
                            "files_per_fragment":files, "trial":trial, "order":order, "projection":label,
                            "spans":directory.spans.len(), "selected":selected.len(), "pack_bytes":body.len(),
                            "put_bytes":written.written_bytes, "directory_bytes":body.len() - dir_offset,
                            "decoded_files":decoded_files, "get_count":stats.read_iops,
                            "read_bytes":stats.read_bytes,"observed_stages":stats.num_stages,
                            "serial_submissions":if whole {1} else {2}, "elapsed_ns":elapsed.as_nanos()
                        })
                    )?;
                }
            }
        }
    }
    Ok(())
}
