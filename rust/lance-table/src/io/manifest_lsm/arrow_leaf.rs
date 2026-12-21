// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Unified Arrow IPC (`CompressionType::ZSTD`) leaf codecs for Metadata LSM SSTables.
//!
//! Every leaf page across all four Metadata LSM SST domains (fragment base, fragment delta,
//! index base, index delta) is stored as a standard, self-contained Arrow IPC Stream with
//! built-in per-buffer Zstd compression:
//! - Any Arrow-compatible reader (DataFusion, DuckDB, PyArrow, Java Arrow) can read leaf
//!   bytes directly with zero custom framing or outer compression wrappers.
//! - Decoded leaves are cached in [`super::sst::SstCache`] as zero-copy `Arc<RecordBatch>`s
//!   backed by `arrow_buffer::Buffer`, enabling `O(log N)` binary search on `frag_id` /
//!   `index_key` and lazy single-row materialization (~1 us warm lookup).

use std::collections::HashMap;
use std::num::NonZero;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arrow_array::builder::{
    BinaryBuilder, ListBuilder, StringBuilder, StructBuilder, UInt8Builder, UInt32Builder,
    UInt64Builder,
};
use arrow_array::{
    Array, BinaryArray, ListArray, RecordBatch, StringArray, StructArray, UInt8Array, UInt32Array,
    UInt64Array,
};
use arrow_buffer::Buffer;
use arrow_ipc::reader::FileDecoder;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_ipc::{Block, CompressionType, MessageHeader, root_as_message};
use arrow_schema::{DataType, Field, Fields, Schema};
use bytes::Bytes;
use lance_core::{Error, Result};
use lance_io::utils::CachedFileSize;
use prost::Message;

use crate::format::overlay::DataOverlayFile;
use crate::format::{DataFile, DeletionFile, Fragment, RowIdMeta, pb};
use crate::rowids::version::{
    RowDatasetVersionMeta, created_at_version_meta_to_pb, last_updated_at_version_meta_to_pb,
};

use super::codec::{
    LayoutDictBuilder, LayoutDictResolver, fragment_visible_rows, materialize_delta_action,
};

const IPC_CONTINUATION: [u8; 4] = [0xFF, 0xFF, 0xFF, 0xFF];

fn data_file_fields() -> Fields {
    Fields::from(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("layout_shape_id", DataType::UInt32, false),
        Field::new("file_size_bytes", DataType::UInt64, false),
        Field::new("file_metadata_size_bytes", DataType::UInt64, true),
        Field::new("base_id", DataType::UInt32, true),
    ])
}

/// Canonical Arrow schema for L2 fragment base leaves (`LSM_DOMAIN_FRAG`).
pub fn frag_base_leaf_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        let df_struct = DataType::Struct(data_file_fields());
        Arc::new(Schema::new(vec![
            Field::new("frag_id", DataType::UInt64, false),
            Field::new("visible_rows", DataType::UInt64, true),
            Field::new("physical_rows", DataType::UInt64, true),
            Field::new(
                "files",
                DataType::List(Arc::new(Field::new("item", df_struct, false))),
                false,
            ),
            Field::new("deletion_file_pb", DataType::Binary, true),
            Field::new(
                "overlays_pb",
                DataType::List(Arc::new(Field::new("item", DataType::Binary, false))),
                true,
            ),
            Field::new("row_id_kind", DataType::UInt8, true),
            Field::new("row_id_inline", DataType::Binary, true),
            Field::new("created_at_kind", DataType::UInt8, true),
            Field::new("created_at_inline", DataType::Binary, true),
            Field::new("updated_at_kind", DataType::UInt8, true),
            Field::new("updated_at_inline", DataType::Binary, true),
            Field::new("clustering_id", DataType::UInt32, true),
            Field::new(
                "meta_keys",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
                true,
            ),
            Field::new(
                "meta_vals",
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, false))),
                true,
            ),
        ]))
    }))
}

/// Canonical Arrow schema for L0/L1 fragment delta leaves (`LSM_DOMAIN_FRAG`).
pub fn frag_delta_leaf_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("frag_id", DataType::UInt64, false),
            Field::new("action_pb", DataType::Binary, false),
        ]))
    }))
}

/// Canonical Arrow schema for L2 index base leaves (`LSM_DOMAIN_IDX`).
pub fn idx_base_leaf_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("index_key", DataType::Binary, false),
            Field::new("index_pb", DataType::Binary, false),
        ]))
    }))
}

/// Canonical Arrow schema for L0/L1 index delta leaves (`LSM_DOMAIN_IDX`).
pub fn idx_delta_leaf_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("index_key", DataType::Binary, false),
            Field::new("action_pb", DataType::Binary, false),
        ]))
    }))
}

fn ipc_zstd_write_options() -> Result<IpcWriteOptions> {
    IpcWriteOptions::default()
        .try_with_compression(Some(CompressionType::ZSTD))
        .map_err(|e| Error::internal(format!("Failed to configure Arrow IPC Zstd options: {e}")))
}

// Experimental per-leaf decoded buffer budget. The writer must refuse a leaf
// that the reader cannot safely decode, before publishing its parent manifest.
const MAX_LEAF_BUFFER_BYTES: usize = 64 * 1024 * 1024;

fn write_batch_to_ipc_stream(batch: &RecordBatch) -> Result<Vec<u8>> {
    if batch.get_array_memory_size() > MAX_LEAF_BUFFER_BYTES {
        return Err(Error::invalid_input(format!(
            "Metadata leaf exceeds {MAX_LEAF_BUFFER_BYTES} decoded bytes, use a smaller leaf size"
        )));
    }
    let options = ipc_zstd_write_options()?;
    let mut out = Vec::with_capacity(batch.num_rows() * 64 + 1024);
    let mut writer = StreamWriter::try_new_with_options(&mut out, &batch.schema(), options)
        .map_err(|e| Error::internal(format!("Failed to init Arrow IPC StreamWriter: {e}")))?;
    writer
        .write(batch)
        .map_err(|e| Error::internal(format!("Failed to write Arrow IPC RecordBatch: {e}")))?;
    writer
        .finish()
        .map_err(|e| Error::internal(format!("Failed to finish Arrow IPC StreamWriter: {e}")))?;
    Ok(out)
}

/// Zero-copy decode of a single-batch Arrow IPC Stream (uncompressed or native Zstd)
/// from owned `Bytes` using `arrow_ipc::reader::FileDecoder`.
pub fn decode_ipc_leaf_stream(data: Bytes, label: &str) -> Result<Arc<RecordBatch>> {
    decode_ipc_leaf_stream_with_budget(data, label, None)
}

// Prefix SSTs may decode leaves in parallel. Reserve each page's declared
// buffer bytes before allocation, sharing the same balance across all SSTs.
fn charge_prefix_bytes(remaining: &AtomicUsize, bytes: usize) -> Result<()> {
    if remaining
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
            left.checked_sub(bytes)
        })
        .is_err()
    {
        return Err(Error::not_supported(
            "Metadata maintenance required, decoded prefix exceeds 32 MiB. Drain with compact_metadata (max_l1_runs=1, l2_rewrite_ratio=0).",
        ));
    }
    Ok(())
}

pub(super) fn decode_ipc_leaf_stream_with_budget(
    data: Bytes,
    label: &str,
    prefix_budget: Option<&AtomicUsize>,
) -> Result<Arc<RecordBatch>> {
    let bytes = data.as_ref();
    if bytes.len() < 8 || bytes[..4] != IPC_CONTINUATION {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) missing continuation header"),
        ));
    }
    let schema_meta_len = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    let schema_meta_end = 8usize
        .checked_add(schema_meta_len)
        .filter(|&e| e <= bytes.len())
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) truncated schema metadata"),
            )
        })?;
    let schema_msg = root_as_message(&bytes[8..schema_meta_end]).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) invalid schema message: {e}"),
        )
    })?;
    let ipc_schema = schema_msg.header_as_schema().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) first message is not Schema"),
        )
    })?;
    let schema = Arc::new(arrow_ipc::convert::fb_to_schema(ipc_schema));
    let schema_body_len = usize::try_from(schema_msg.bodyLength()).map_err(|_| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) negative schema body length"),
        )
    })?;
    let batch_off = schema_meta_end
        .checked_add(schema_body_len)
        .filter(|&e| e <= bytes.len())
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) truncated after schema"),
            )
        })?;

    if batch_off + 8 > bytes.len() || bytes[batch_off..batch_off + 4] != IPC_CONTINUATION {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) missing RecordBatch header"),
        ));
    }
    let batch_meta_len =
        u32::from_le_bytes(bytes[batch_off + 4..batch_off + 8].try_into().unwrap()) as usize;
    if batch_meta_len == 0 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) contains no batch"),
        ));
    }
    let batch_meta_end = batch_off
        .checked_add(8)
        .and_then(|v| v.checked_add(batch_meta_len))
        .filter(|&e| e <= bytes.len())
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) truncated RecordBatch metadata"),
            )
        })?;
    let batch_msg = root_as_message(&bytes[batch_off + 8..batch_meta_end]).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) invalid RecordBatch message: {e}"),
        )
    })?;
    if batch_msg.header_type() != MessageHeader::RecordBatch {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Arrow IPC leaf ({label}) expected RecordBatch, got {:?}",
                batch_msg.header_type()
            ),
        ));
    }
    let batch_body_len = usize::try_from(batch_msg.bodyLength()).map_err(|_| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) negative RecordBatch body length"),
        )
    })?;
    let total_len = 8usize
        .checked_add(batch_meta_len)
        .and_then(|v| v.checked_add(batch_body_len))
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) RecordBatch length overflow"),
            )
        })?;
    let batch_end = batch_off
        .checked_add(total_len)
        .filter(|&e| e <= bytes.len())
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) truncated RecordBatch body"),
            )
        })?;

    // Arrow allocates from each compressed buffer's signed size prefix. Check
    // the aggregate before handing the batch to FileDecoder.
    let invalid = || {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) contains an invalid buffer range or decoded size"),
        )
    };
    let record = batch_msg.header_as_record_batch().ok_or_else(invalid)?;
    if record.length() <= 0 || bytes[batch_end..] != [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0] {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf ({label}) requires one nonempty batch followed by EOS"),
        ));
    }
    let body = &bytes[batch_meta_end..batch_end];
    let mut remaining = MAX_LEAF_BUFFER_BYTES;
    for buffer in record.buffers().ok_or_else(invalid)? {
        let start = usize::try_from(buffer.offset()).map_err(|_| invalid())?;
        let len = usize::try_from(buffer.length()).map_err(|_| invalid())?;
        let end = start.checked_add(len).ok_or_else(invalid)?;
        let encoded = body.get(start..end).ok_or_else(invalid)?;
        let decoded = if record.compression().is_some() && !encoded.is_empty() {
            let prefix = encoded.first_chunk::<8>().ok_or_else(invalid)?;
            match i64::from_le_bytes(*prefix) {
                -1 => encoded.len() - 8,
                n => usize::try_from(n).map_err(|_| invalid())?,
            }
        } else {
            encoded.len()
        };
        remaining = remaining.checked_sub(decoded).ok_or_else(invalid)?;
    }
    if let Some(budget) = prefix_budget {
        charge_prefix_bytes(budget, MAX_LEAF_BUFFER_BYTES - remaining)?;
    }
    let slice = data.slice(batch_off..batch_end);
    let buffer = Buffer::from(slice);
    let block = Block::new(0, (8 + batch_meta_len) as i32, batch_body_len as i64);
    let decoder = FileDecoder::new(schema, batch_msg.version());
    let batch = decoder
        .read_record_batch(&block, &buffer)
        .map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) decode failed: {e}"),
            )
        })?
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow IPC leaf ({label}) produced no RecordBatch"),
            )
        })?;
    Ok(Arc::new(batch))
}

// ============================================================================
// 1. Fragment Base Leaf Codec (L2)
// ============================================================================

/// Encode a slice of `frag.id`-sorted [`Fragment`]s into a Zstd-compressed Arrow IPC Stream,
/// resolving `layout_shape_id` from an already-populated [`LayoutDictBuilder`].
pub fn encode_frag_base_leaf_ipc(frags: &[Fragment], dict: &LayoutDictBuilder) -> Result<Vec<u8>> {
    let n = frags.len();
    let mut frag_ids = UInt64Builder::with_capacity(n);
    let mut visible_rows = UInt64Builder::with_capacity(n);
    let mut physical_rows = UInt64Builder::with_capacity(n);

    let df_struct_builder = StructBuilder::new(
        data_file_fields(),
        vec![
            Box::new(StringBuilder::with_capacity(n, n * 48)),
            Box::new(UInt32Builder::with_capacity(n)),
            Box::new(UInt64Builder::with_capacity(n)),
            Box::new(UInt64Builder::with_capacity(n)),
            Box::new(UInt32Builder::with_capacity(n)),
        ],
    );
    let mut files_list = ListBuilder::new(df_struct_builder).with_field(Field::new(
        "item",
        DataType::Struct(data_file_fields()),
        false,
    ));

    let mut deletion_pb = BinaryBuilder::with_capacity(n, 0);
    let mut overlays_list = ListBuilder::new(BinaryBuilder::with_capacity(0, 0))
        .with_field(Field::new("item", DataType::Binary, false));

    let mut row_id_kind = UInt8Builder::with_capacity(n);
    let mut row_id_inline = BinaryBuilder::with_capacity(n, 0);
    let mut created_at_kind = UInt8Builder::with_capacity(n);
    let mut created_at_inline = BinaryBuilder::with_capacity(n, 0);
    let mut updated_at_kind = UInt8Builder::with_capacity(n);
    let mut updated_at_inline = BinaryBuilder::with_capacity(n, 0);
    let mut clustering_id = UInt32Builder::with_capacity(n);
    let mut meta_keys = ListBuilder::new(StringBuilder::with_capacity(0, 0))
        .with_field(Field::new("item", DataType::Utf8, false));
    let mut meta_vals = ListBuilder::new(StringBuilder::with_capacity(0, 0))
        .with_field(Field::new("item", DataType::Utf8, false));

    let mut tmp_pb = Vec::with_capacity(128);

    for f in frags {
        frag_ids.append_value(f.id);
        visible_rows.append_option(fragment_visible_rows(f)?);
        physical_rows.append_option(f.physical_rows.map(|v| v as u64));

        {
            let sb = files_list.values();
            for df in &f.files {
                let shape_id = dict.lookup_data_file(df)?;
                sb.field_builder::<StringBuilder>(0)
                    .expect("path builder")
                    .append_value(&df.path);
                sb.field_builder::<UInt32Builder>(1)
                    .expect("layout_shape_id builder")
                    .append_value(shape_id);
                sb.field_builder::<UInt64Builder>(2)
                    .expect("file_size_bytes builder")
                    .append_value(df.file_size_bytes.get().map_or(0, NonZero::get));
                sb.field_builder::<UInt64Builder>(3)
                    .expect("file_metadata_size_bytes builder")
                    .append_option(df.file_metadata_size_bytes.map(NonZero::get));
                sb.field_builder::<UInt32Builder>(4)
                    .expect("base_id builder")
                    .append_option(df.base_id);
                sb.append(true);
            }
            files_list.append(true);
        }

        if let Some(del) = &f.deletion_file {
            tmp_pb.clear();
            pb::DeletionFile::from(del)
                .encode(&mut tmp_pb)
                .map_err(|e| {
                    Error::internal(format!("Failed to encode DeletionFile protobuf: {e}"))
                })?;
            deletion_pb.append_value(&tmp_pb);
        } else {
            deletion_pb.append_null();
        }

        if f.overlays.is_empty() {
            overlays_list.append(false);
        } else {
            for ov in &f.overlays {
                tmp_pb.clear();
                pb::DataOverlayFile::from(ov)
                    .encode(&mut tmp_pb)
                    .map_err(|e| {
                        Error::internal(format!("Failed to encode DataOverlayFile protobuf: {e}"))
                    })?;
                overlays_list.values().append_value(&tmp_pb);
            }
            overlays_list.append(true);
        }

        match &f.row_id_meta {
            None => {
                row_id_kind.append_null();
                row_id_inline.append_null();
            }
            Some(RowIdMeta::Column) => {
                row_id_kind.append_value(0);
                row_id_inline.append_null();
            }
            Some(RowIdMeta::Inline(b)) => {
                row_id_kind.append_value(1);
                row_id_inline.append_value(&b[..]);
            }
        }

        match created_at_version_meta_to_pb(&f.created_at_version_meta) {
            None => {
                created_at_kind.append_null();
                created_at_inline.append_null();
            }
            Some(pb::data_fragment::CreatedAtVersionSequence::ColumnCreatedAtVersions(_)) => {
                created_at_kind.append_value(0);
                created_at_inline.append_null();
            }
            Some(pb::data_fragment::CreatedAtVersionSequence::InlineCreatedAtVersions(b)) => {
                created_at_kind.append_value(1);
                created_at_inline.append_value(&b);
            }
        }

        match last_updated_at_version_meta_to_pb(&f.last_updated_at_version_meta) {
            None => {
                updated_at_kind.append_null();
                updated_at_inline.append_null();
            }
            Some(pb::data_fragment::LastUpdatedAtVersionSequence::ColumnLastUpdatedAtVersions(
                _,
            )) => {
                updated_at_kind.append_value(0);
                updated_at_inline.append_null();
            }
            Some(pb::data_fragment::LastUpdatedAtVersionSequence::InlineLastUpdatedAtVersions(
                b,
            )) => {
                updated_at_kind.append_value(1);
                updated_at_inline.append_value(&b);
            }
        }

        clustering_id.append_option(f.clustering_id);

        if f.metadata.is_empty() {
            meta_keys.append(false);
            meta_vals.append(false);
        } else {
            for (k, v) in &f.metadata {
                meta_keys.values().append_value(k);
                meta_vals.values().append_value(v);
            }
            meta_keys.append(true);
            meta_vals.append(true);
        }
    }

    let batch = RecordBatch::try_new(
        frag_base_leaf_schema(),
        vec![
            Arc::new(frag_ids.finish()),
            Arc::new(visible_rows.finish()),
            Arc::new(physical_rows.finish()),
            Arc::new(files_list.finish()),
            Arc::new(deletion_pb.finish()),
            Arc::new(overlays_list.finish()),
            Arc::new(row_id_kind.finish()),
            Arc::new(row_id_inline.finish()),
            Arc::new(created_at_kind.finish()),
            Arc::new(created_at_inline.finish()),
            Arc::new(updated_at_kind.finish()),
            Arc::new(updated_at_inline.finish()),
            Arc::new(clustering_id.finish()),
            Arc::new(meta_keys.finish()),
            Arc::new(meta_vals.finish()),
        ],
    )
    .map_err(|e| Error::internal(format!("Failed to build frag base RecordBatch: {e}")))?;

    write_batch_to_ipc_stream(&batch)
}

struct FragBaseCols<'a> {
    frag_id: &'a UInt64Array,
    physical_rows: &'a UInt64Array,
    files_list: &'a ListArray,
    df_path: &'a StringArray,
    df_shape_id: &'a UInt32Array,
    df_size: &'a UInt64Array,
    df_meta_size: &'a UInt64Array,
    df_base_id: &'a UInt32Array,
    deletion_pb: &'a BinaryArray,
    overlays_list: &'a ListArray,
    overlays_vals: &'a BinaryArray,
    row_id_kind: &'a UInt8Array,
    row_id_inline: &'a BinaryArray,
    created_at_kind: &'a UInt8Array,
    created_at_inline: &'a BinaryArray,
    updated_at_kind: &'a UInt8Array,
    updated_at_inline: &'a BinaryArray,
    clustering_id: &'a UInt32Array,
    meta_keys_list: &'a ListArray,
    meta_keys_vals: &'a StringArray,
    meta_vals_list: &'a ListArray,
    meta_vals_vals: &'a StringArray,
}

fn downcast_col<'a, T: 'static>(batch: &'a RecordBatch, idx: usize, name: &str) -> Result<&'a T> {
    batch
        .columns()
        .get(idx)
        .and_then(|c| c.as_any().downcast_ref::<T>())
        .ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Arrow leaf missing or mistyped column '{name}' at index {idx}"),
            )
        })
}

impl<'a> FragBaseCols<'a> {
    fn from_batch(batch: &'a RecordBatch) -> Result<Self> {
        let files_list = downcast_col::<ListArray>(batch, 3, "files")?;
        let df_struct = files_list
            .values()
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "Arrow leaf 'files' values not Struct")
            })?;
        let df_col = |i: usize, name: &str| {
            df_struct.columns().get(i).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Arrow leaf files struct missing '{name}'"),
                )
            })
        };
        let df_path = df_col(0, "path")?
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "files.path not Utf8"))?;
        let df_shape_id = df_col(1, "layout_shape_id")?
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "files.layout_shape_id not UInt32")
            })?;
        let df_size = df_col(2, "file_size_bytes")?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "files.file_size_bytes not UInt64")
            })?;
        let df_meta_size = df_col(3, "file_metadata_size_bytes")?
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "files.file_metadata_size_bytes not UInt64",
                )
            })?;
        let df_base_id = df_col(4, "base_id")?
            .as_any()
            .downcast_ref::<UInt32Array>()
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "files.base_id not UInt32"))?;

        let overlays_list = downcast_col::<ListArray>(batch, 5, "overlays_pb")?;
        let overlays_vals = overlays_list
            .values()
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "overlays_pb values not Binary")
            })?;
        let meta_keys_list = downcast_col::<ListArray>(batch, 13, "meta_keys")?;
        let meta_keys_vals = meta_keys_list
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "meta_keys values not Utf8")
            })?;
        let meta_vals_list = downcast_col::<ListArray>(batch, 14, "meta_vals")?;
        let meta_vals_vals = meta_vals_list
            .values()
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "meta_vals values not Utf8")
            })?;

        Ok(Self {
            frag_id: downcast_col(batch, 0, "frag_id")?,
            physical_rows: downcast_col(batch, 2, "physical_rows")?,
            files_list,
            df_path,
            df_shape_id,
            df_size,
            df_meta_size,
            df_base_id,
            deletion_pb: downcast_col(batch, 4, "deletion_file_pb")?,
            overlays_list,
            overlays_vals,
            row_id_kind: downcast_col(batch, 6, "row_id_kind")?,
            row_id_inline: downcast_col(batch, 7, "row_id_inline")?,
            created_at_kind: downcast_col(batch, 8, "created_at_kind")?,
            created_at_inline: downcast_col(batch, 9, "created_at_inline")?,
            updated_at_kind: downcast_col(batch, 10, "updated_at_kind")?,
            updated_at_inline: downcast_col(batch, 11, "updated_at_inline")?,
            clustering_id: downcast_col(batch, 12, "clustering_id")?,
            meta_keys_list,
            meta_keys_vals,
            meta_vals_list,
            meta_vals_vals,
        })
    }

    fn materialize_row(&self, i: usize, dict: &LayoutDictResolver) -> Result<Fragment> {
        let id = self.frag_id.value(i);
        let physical_rows = if self.physical_rows.is_null(i) {
            None
        } else {
            let v = self.physical_rows.value(i);
            Some(usize::try_from(v).map_err(|_| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Fragment {id} physical_rows {v} overflows usize"),
                )
            })?)
        };

        let f_offsets = self.files_list.value_offsets();
        let f_start = f_offsets[i] as usize;
        let f_end = f_offsets[i + 1] as usize;
        let mut files = Vec::with_capacity(f_end - f_start);
        for fi in f_start..f_end {
            let shape = dict.resolve_shape(self.df_shape_id.value(fi), id)?;
            files.push(DataFile {
                path: self.df_path.value(fi).to_string(),
                fields: Arc::clone(&shape.fields),
                column_indices: Arc::clone(&shape.column_indices),
                file_major_version: shape.file_major_version,
                file_minor_version: shape.file_minor_version,
                file_size_bytes: CachedFileSize::new(self.df_size.value(fi)),
                file_metadata_size_bytes: if self.df_meta_size.is_null(fi) {
                    None
                } else {
                    NonZero::new(self.df_meta_size.value(fi))
                },
                base_id: if self.df_base_id.is_null(fi) {
                    None
                } else {
                    Some(self.df_base_id.value(fi))
                },
            });
        }

        let deletion_file = if self.deletion_pb.is_null(i) {
            None
        } else {
            let pb_del = pb::DeletionFile::decode(self.deletion_pb.value(i)).map_err(|e| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Failed to decode DeletionFile for fragment {id}: {e}"),
                )
            })?;
            Some(DeletionFile::try_from(pb_del)?)
        };

        let overlays = if self.overlays_list.is_null(i) {
            Vec::new()
        } else {
            let ov_off = self.overlays_list.value_offsets();
            let s = ov_off[i] as usize;
            let e = ov_off[i + 1] as usize;
            let mut ovs = Vec::with_capacity(e - s);
            for oi in s..e {
                let pb_ov =
                    pb::DataOverlayFile::decode(self.overlays_vals.value(oi)).map_err(|err| {
                        Error::corrupt_file_named(
                            "manifest_lsm",
                            format!("Failed to decode DataOverlayFile for fragment {id}: {err}"),
                        )
                    })?;
                ovs.push(DataOverlayFile::try_from(pb_ov)?);
            }
            ovs
        };

        let row_id_meta = if self.row_id_kind.is_null(i) {
            None
        } else if self.row_id_kind.value(i) == 0 {
            Some(RowIdMeta::Column)
        } else {
            Some(RowIdMeta::Inline(
                self.row_id_inline.value(i).to_vec().into(),
            ))
        };

        let created_at_version_meta = if self.created_at_kind.is_null(i) {
            None
        } else if self.created_at_kind.value(i) == 0 {
            Some(RowDatasetVersionMeta::Column)
        } else {
            Some(RowDatasetVersionMeta::Inline(Arc::from(
                self.created_at_inline.value(i),
            )))
        };

        let last_updated_at_version_meta = if self.updated_at_kind.is_null(i) {
            None
        } else if self.updated_at_kind.value(i) == 0 {
            Some(RowDatasetVersionMeta::Column)
        } else {
            Some(RowDatasetVersionMeta::Inline(Arc::from(
                self.updated_at_inline.value(i),
            )))
        };

        let clustering_id = if self.clustering_id.is_null(i) {
            None
        } else {
            Some(self.clustering_id.value(i))
        };

        let mut metadata = HashMap::new();
        if !self.meta_keys_list.is_null(i) {
            let ko = self.meta_keys_list.value_offsets();
            let vo = self.meta_vals_list.value_offsets();
            let ks = ko[i] as usize;
            let ke = ko[i + 1] as usize;
            let vs = vo[i] as usize;
            let ve = vo[i + 1] as usize;
            if ke - ks != ve - vs {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Fragment {id} meta_keys/meta_vals length mismatch"),
                ));
            }
            metadata.reserve(ke - ks);
            for off in 0..(ke - ks) {
                metadata.insert(
                    self.meta_keys_vals.value(ks + off).to_string(),
                    self.meta_vals_vals.value(vs + off).to_string(),
                );
            }
        }

        Ok(Fragment {
            id,
            files,
            deletion_file,
            physical_rows,
            row_id_meta,
            created_at_version_meta,
            last_updated_at_version_meta,
            overlays,
            clustering_id,
            metadata,
        })
    }
}

pub(crate) fn validate_frag_base_leaf(
    batch: &RecordBatch,
    leaf: &pb::LsmFlatLeafPtr,
) -> Result<()> {
    let ids = downcast_col::<UInt64Array>(batch, 0, "frag_id")?;
    let visible = downcast_col::<UInt64Array>(batch, 1, "visible_rows")?;
    let rows = if visible.null_count() != 0 {
        None
    } else {
        Some(
            visible
                .values()
                .iter()
                .copied()
                .try_fold(0u64, u64::checked_add)
                .ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "L2 visible rows overflow")
                })?,
        )
    };
    if ids.null_count() != 0
        || ids.len() != leaf.num_entries as usize
        || ids.values().first() != Some(&leaf.min_frag_id)
        || ids.values().last() != Some(&leaf.max_frag_id)
        || ids.values().windows(2).any(|pair| pair[0] >= pair[1])
        || rows.is_none() != leaf.has_unknown_visible_rows
        || rows.unwrap_or_default() != leaf.leaf_visible_rows
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "L2 leaf at offset {} has out-of-order IDs or disagrees with its directory",
                leaf.offset
            ),
        ));
    }
    Ok(())
}

/// Materialize all [`Fragment`]s in a decoded L2 base leaf `RecordBatch`.
pub fn materialize_frag_base_batch(
    batch: &RecordBatch,
    dict: &LayoutDictResolver,
) -> Result<Vec<Fragment>> {
    let cols = FragBaseCols::from_batch(batch)?;
    let n = batch.num_rows();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        out.push(cols.materialize_row(i, dict)?);
    }
    Ok(out)
}

/// `O(log N)` binary search on `frag_id` followed by lazy single-row materialization.
pub fn lookup_frag_base_batch_by_id(
    batch: &RecordBatch,
    target_id: u64,
    dict: &LayoutDictResolver,
) -> Result<Option<Fragment>> {
    let frag_ids = downcast_col::<UInt64Array>(batch, 0, "frag_id")?;
    let Ok(idx) = frag_ids.values().binary_search(&target_id) else {
        return Ok(None);
    };
    let cols = FragBaseCols::from_batch(batch)?;
    Ok(Some(cols.materialize_row(idx, dict)?))
}

/// Scan `visible_rows` column in memory and lazily materialize only the single fragment
/// containing `local_offset`, returning `(fragment, offset_within_fragment)`.
pub fn lookup_frag_base_batch_by_offset(
    batch: &RecordBatch,
    local_offset: u64,
    dict: &LayoutDictResolver,
) -> Result<Option<(Fragment, u64)>> {
    let vis = downcast_col::<UInt64Array>(batch, 1, "visible_rows")?;
    let mut acc = 0u64;
    if vis.null_count() == 0 {
        for (i, &rows) in vis.values().iter().enumerate() {
            if local_offset < acc.saturating_add(rows) {
                let cols = FragBaseCols::from_batch(batch)?;
                return Ok(Some((cols.materialize_row(i, dict)?, local_offset - acc)));
            }
            acc = acc.saturating_add(rows);
        }
    } else {
        for i in 0..vis.len() {
            let rows = if vis.is_null(i) { 0 } else { vis.value(i) };
            if local_offset < acc.saturating_add(rows) {
                let cols = FragBaseCols::from_batch(batch)?;
                return Ok(Some((cols.materialize_row(i, dict)?, local_offset - acc)));
            }
            acc = acc.saturating_add(rows);
        }
    }
    Ok(None)
}

// ============================================================================
// 2. Fragment Delta Leaf Codec (L0 / L1)
// ============================================================================

/// Encode a slice of compact [`pb::LsmFragDeltaAction`]s (sorted by `frag_id`) into
/// a Zstd-compressed Arrow IPC Stream.
pub fn encode_frag_delta_leaf_ipc(actions: &[pb::LsmFragDeltaAction]) -> Result<Vec<u8>> {
    let n = actions.len();
    let mut frag_ids = UInt64Builder::with_capacity(n);
    let mut action_pbs = BinaryBuilder::with_capacity(n, n * 96);
    let mut tmp = Vec::with_capacity(128);
    for act in actions {
        frag_ids.append_value(act.frag_id);
        tmp.clear();
        act.encode(&mut tmp).map_err(|e| {
            Error::internal(format!("Failed to encode LsmFragDeltaAction protobuf: {e}"))
        })?;
        action_pbs.append_value(&tmp);
    }
    let batch = RecordBatch::try_new(
        frag_delta_leaf_schema(),
        vec![Arc::new(frag_ids.finish()), Arc::new(action_pbs.finish())],
    )
    .map_err(|e| Error::internal(format!("Failed to build frag delta RecordBatch: {e}")))?;
    write_batch_to_ipc_stream(&batch)
}

/// Materialize all delta actions in a decoded fragment delta leaf `RecordBatch`.
pub fn materialize_frag_delta_batch(
    batch: &RecordBatch,
    dict: &LayoutDictResolver,
) -> Result<Vec<pb::LsmFragDeltaAction>> {
    materialize_frag_delta_batch_with_budget(batch, dict, None)
}

pub(super) fn materialize_frag_delta_batch_with_budget(
    batch: &RecordBatch,
    dict: &LayoutDictResolver,
    prefix_budget: Option<&AtomicUsize>,
) -> Result<Vec<pb::LsmFragDeltaAction>> {
    if let Some(budget) = prefix_budget {
        charge_prefix_bytes(
            budget,
            batch
                .num_rows()
                .saturating_mul(std::mem::size_of::<pb::LsmFragDeltaAction>()),
        )?;
    }
    let frag_ids = downcast_col::<UInt64Array>(batch, 0, "frag_id")?;
    let action_pbs = downcast_col::<BinaryArray>(batch, 1, "action_pb")?;
    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let raw = pb::LsmFragDeltaAction::decode(action_pbs.value(i)).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode LsmFragDeltaAction from Arrow leaf: {e}"),
            )
        })?;
        if raw.frag_id != frag_ids.value(i) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "Delta action ID disagrees with Arrow key",
            ));
        }
        let action = materialize_delta_action(raw, Some(dict))?;
        if let Some(budget) = prefix_budget {
            // Account for expanded layouts before retaining the next action.
            charge_prefix_bytes(budget, action.encoded_len())?;
            if let Some(pb::lsm_frag_delta_action::Action::UpsertFragment(f)) = &action.action {
                use lance_core::deepsize::DeepSizeOf;
                charge_prefix_bytes(budget, Fragment::try_from(f.clone())?.deep_size_of())?;
            }
        }
        out.push(action);
    }
    Ok(out)
}

/// `O(log N)` lookup of all delta actions matching `target_frag_id` inside a sorted delta leaf.
pub fn lookup_frag_delta_batch_by_id(
    batch: &RecordBatch,
    target_frag_id: u64,
    dict: &LayoutDictResolver,
) -> Result<Vec<pb::LsmFragDeltaAction>> {
    let frag_ids = downcast_col::<UInt64Array>(batch, 0, "frag_id")?;
    let action_pbs = downcast_col::<BinaryArray>(batch, 1, "action_pb")?;
    let vals = frag_ids.values();
    let start = vals.partition_point(|&id| id < target_frag_id);
    let mut out = Vec::new();
    let mut i = start;
    while i < vals.len() && vals[i] == target_frag_id {
        let raw = pb::LsmFragDeltaAction::decode(action_pbs.value(i)).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode LsmFragDeltaAction from Arrow leaf: {e}"),
            )
        })?;
        if raw.frag_id != frag_ids.value(i) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "Delta action ID disagrees with Arrow key",
            ));
        }
        out.push(materialize_delta_action(raw, Some(dict))?);
        i += 1;
    }
    Ok(out)
}

// ============================================================================
// 3. Index Base & Delta Leaf Codecs (`LSM_DOMAIN_IDX`)
// ============================================================================

/// Encode sorted `(index_key, pb_index_bytes)` pairs into a Zstd-compressed Arrow IPC Stream.
pub fn encode_idx_base_leaf_ipc(entries: &[(Vec<u8>, Vec<u8>)]) -> Result<Vec<u8>> {
    let n = entries.len();
    let mut keys = BinaryBuilder::with_capacity(n, n * 32);
    let mut vals = BinaryBuilder::with_capacity(n, n * 128);
    for (k, v) in entries {
        keys.append_value(k);
        vals.append_value(v);
    }
    let batch = RecordBatch::try_new(
        idx_base_leaf_schema(),
        vec![Arc::new(keys.finish()), Arc::new(vals.finish())],
    )
    .map_err(|e| Error::internal(format!("Failed to build idx base RecordBatch: {e}")))?;
    write_batch_to_ipc_stream(&batch)
}

/// Materialize all `(index_key, pb_index_bytes)` pairs from a decoded index base leaf.
pub fn materialize_idx_base_batch(batch: &RecordBatch) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let keys = downcast_col::<BinaryArray>(batch, 0, "index_key")?;
    let vals = downcast_col::<BinaryArray>(batch, 1, "index_pb")?;
    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        out.push((keys.value(i).to_vec(), vals.value(i).to_vec()));
    }
    Ok(out)
}

/// `O(log N)` prefix lookup on a sorted index base leaf.
pub fn lookup_idx_base_batch_by_prefix(
    batch: &RecordBatch,
    prefix: &[u8],
) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let keys = downcast_col::<BinaryArray>(batch, 0, "index_key")?;
    let vals = downcast_col::<BinaryArray>(batch, 1, "index_pb")?;
    let n = batch.num_rows();
    // Binary search for first key >= prefix.
    let mut lo = 0usize;
    let mut hi = n;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if keys.value(mid) < prefix {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    let mut out = Vec::new();
    let mut i = lo;
    while i < n && keys.value(i).starts_with(prefix) {
        out.push((keys.value(i).to_vec(), vals.value(i).to_vec()));
        i += 1;
    }
    Ok(out)
}

/// Encode sorted [`pb::LsmIdxDeltaAction`]s into a Zstd-compressed Arrow IPC Stream.
pub fn encode_idx_delta_leaf_ipc(actions: &[pb::LsmIdxDeltaAction]) -> Result<Vec<u8>> {
    let n = actions.len();
    let mut keys = BinaryBuilder::with_capacity(n, n * 32);
    let mut action_pbs = BinaryBuilder::with_capacity(n, n * 128);
    let mut tmp = Vec::with_capacity(128);
    for act in actions {
        keys.append_value(&act.index_key);
        tmp.clear();
        act.encode(&mut tmp).map_err(|e| {
            Error::internal(format!("Failed to encode LsmIdxDeltaAction protobuf: {e}"))
        })?;
        action_pbs.append_value(&tmp);
    }
    let batch = RecordBatch::try_new(
        idx_delta_leaf_schema(),
        vec![Arc::new(keys.finish()), Arc::new(action_pbs.finish())],
    )
    .map_err(|e| Error::internal(format!("Failed to build idx delta RecordBatch: {e}")))?;
    write_batch_to_ipc_stream(&batch)
}

/// Materialize all [`pb::LsmIdxDeltaAction`]s from a decoded index delta leaf.
pub fn materialize_idx_delta_batch(batch: &RecordBatch) -> Result<Vec<pb::LsmIdxDeltaAction>> {
    let action_pbs = downcast_col::<BinaryArray>(batch, 1, "action_pb")?;
    let mut out = Vec::with_capacity(batch.num_rows());
    for i in 0..batch.num_rows() {
        let act = pb::LsmIdxDeltaAction::decode(action_pbs.value(i)).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode LsmIdxDeltaAction from Arrow leaf: {e}"),
            )
        })?;
        out.push(act);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn require_one_batch_and_exact_eos() {
        let raw = encode_frag_delta_leaf_ipc(&[pb::LsmFragDeltaAction::default()]).unwrap();
        let eos = raw.len() - 8;
        let batch = 8 + u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
        let mut two_batches = raw[..eos].to_vec();
        two_batches.extend_from_slice(&raw[batch..]);
        let mut trailing = raw.clone();
        trailing.push(0);
        let mut no_batch = raw[..batch].to_vec();
        no_batch.extend_from_slice(&raw[eos..]);
        for invalid in [raw[..eos].to_vec(), two_batches, trailing, no_batch] {
            assert!(decode_ipc_leaf_stream(Bytes::from(invalid), "delta").is_err());
        }
    }

    #[test]
    fn reject_oversized_buffer_before_ipc_decode() {
        let mut raw = encode_frag_delta_leaf_ipc(&[pb::LsmFragDeltaAction::default()]).unwrap();
        let batch = 8 + u32::from_le_bytes(raw[4..8].try_into().unwrap()) as usize;
        let body =
            batch + 8 + u32::from_le_bytes(raw[batch + 4..batch + 8].try_into().unwrap()) as usize;
        raw[body..body + 8].copy_from_slice(&(MAX_LEAF_BUFFER_BYTES as i64 + 1).to_le_bytes());
        let error = decode_ipc_leaf_stream(Bytes::from(raw), "delta").unwrap_err();
        assert!(error.to_string().contains("decoded size"), "{error}");
    }
}
