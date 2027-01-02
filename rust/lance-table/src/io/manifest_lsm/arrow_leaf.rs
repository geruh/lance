// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Spec-compliant Arrow IPC Stream (Metadata V5, `CompressionType::ZSTD`) leaf codecs
//! for Manifest LSM packed sorted tables (`fragment_base`, `fragment_delta`, `index_base`,
//! `index_delta`).

use std::io::Cursor;
use std::num::NonZero;
use std::sync::{Arc, OnceLock};

use arrow_array::builder::{
    BinaryBuilder, ListBuilder, StringBuilder, StructBuilder, UInt32Builder, UInt64Builder,
};
use arrow_array::cast::AsArray;
use arrow_array::{
    Array, BinaryArray, ListArray, RecordBatch, StringArray, StructArray, UInt32Array, UInt64Array,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow_ipc::{
    BodyCompressionMethod, CompressionType, MessageHeader, MetadataVersion, root_as_message,
};
use arrow_schema::{DataType, Field, Fields, Schema};
use lance_core::{Error, Result};
use lance_io::utils::CachedFileSize;
use prost::Message;

use crate::format::manifest_lsm::{
    FRAGMENT_DELTA_ACTION_SPEC, INDEX_DELTA_ACTION_SPEC, decode_strict_envelope_spec,
};
use crate::format::{DataFile, Fragment, pb};

use super::codec::{
    LayoutDictBuilder, LayoutDictResolver, ResolvedLayoutShape, fragment_visible_rows,
    validate_index_key,
};

/// Distinguish a merge that cannot fit from other maintenance refusals.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("{message}"))]
pub(super) struct DecodedBudgetExceeded {
    message: String,
}

/// Shared decoded-byte budget for bounded-memory compaction tasks.
#[derive(Debug, Clone)]
pub struct PrefixBudget {
    remaining: Arc<std::sync::atomic::AtomicUsize>,
    limit: usize,
    peak: Arc<std::sync::atomic::AtomicUsize>,
    in_full_drain: bool,
}

impl PrefixBudget {
    pub fn tracked(limit: usize, in_full_drain: bool) -> Self {
        let limit = limit.max(1);
        Self {
            remaining: Arc::new(std::sync::atomic::AtomicUsize::new(limit)),
            limit,
            peak: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            in_full_drain,
        }
    }

    pub fn charge(&self, bytes: usize) -> Result<()> {
        use std::sync::atomic::Ordering;
        if bytes == 0 {
            return Ok(());
        }
        let mut cur = self.remaining.load(Ordering::Acquire);
        loop {
            if bytes > cur {
                let advice = if self.in_full_drain {
                    "Increase max_decoded_compaction_bytes or lower leaf_entries."
                } else {
                    "Increase max_decoded_compaction_bytes, lower leaf_entries, or drain with CompactionPolicy::FullDrain."
                };
                let message = format!(
                    "{}: decoded compaction buffer budget exceeded (need {bytes} bytes, remaining {cur}, max_decoded_compaction_bytes={} bytes). {advice}",
                    super::MAINTENANCE_REQUIRED_PREFIX,
                    self.limit
                );
                return Err(Error::not_supported_source(Box::new(
                    DecodedBudgetExceeded { message },
                )));
            }
            let next = cur - bytes;
            match self.remaining.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    let used = self.limit.saturating_sub(next);
                    self.peak.fetch_max(used, Ordering::AcqRel);
                    return Ok(());
                }
                Err(actual) => cur = actual,
            }
        }
    }

    pub fn release(&self, bytes: usize) {
        use std::sync::atomic::Ordering;
        if bytes == 0 {
            return;
        }
        let mut cur = self.remaining.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_add(bytes).min(self.limit);
            match self.remaining.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }
}

/// Exact logical byte length of decoded Arrow buffers inside `batch` (excluding unused Vec capacity).
pub fn batch_decoded_bytes(batch: &RecordBatch) -> usize {
    fn array_data_bytes(data: &arrow::array::ArrayData) -> usize {
        let mut total: usize = data.buffers().iter().map(|b| b.len()).sum();
        if let Some(nulls) = data.nulls() {
            total += nulls.buffer().len();
        }
        for child in data.child_data() {
            total += array_data_bytes(child);
        }
        total
    }
    batch
        .columns()
        .iter()
        .map(|col| array_data_bytes(&col.to_data()))
        .sum()
}

/// Which Arrow IPC leaf schema a packed SST leaf stream must match.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LeafSchemaKind {
    FragmentBase,
    FragmentDelta,
    IndexBase,
    IndexDelta,
}

fn file_descriptor_fields() -> Fields {
    Fields::from(vec![
        Field::new("path", DataType::Utf8, false),
        Field::new("layout_shape_id", DataType::UInt32, false),
        Field::new("file_size_bytes", DataType::UInt64, true),
        Field::new("file_metadata_size_bytes", DataType::UInt64, true),
        Field::new("base_id", DataType::UInt32, true),
        Field::new("file_meta", DataType::Binary, true),
    ])
}

fn overlay_descriptor_fields() -> Fields {
    Fields::from(vec![
        Field::new(
            "data_file",
            DataType::Struct(file_descriptor_fields()),
            false,
        ),
        Field::new("overlay_meta", DataType::Binary, false),
    ])
}

fn file_list_data_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(file_descriptor_fields()),
        false,
    )))
}

fn overlay_list_data_type() -> DataType {
    DataType::List(Arc::new(Field::new(
        "item",
        DataType::Struct(overlay_descriptor_fields()),
        false,
    )))
}

pub fn fragment_base_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("fragment_id", DataType::UInt64, false),
            Field::new("visible_rows", DataType::UInt64, false),
            Field::new("files", file_list_data_type(), false),
            Field::new("overlays", overlay_list_data_type(), false),
            Field::new("fragment_meta", DataType::Binary, false),
        ]))
    }))
}

pub fn fragment_delta_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("fragment_id", DataType::UInt64, false),
            Field::new("action_pb", DataType::Binary, false),
            Field::new("upsert_files", file_list_data_type(), true),
            Field::new("upsert_overlays", overlay_list_data_type(), true),
        ]))
    }))
}

pub fn index_base_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("index_key", DataType::Binary, false),
            Field::new("index_metadata_pb", DataType::Binary, false),
        ]))
    }))
}

pub fn index_delta_schema() -> Arc<Schema> {
    static SCHEMA: OnceLock<Arc<Schema>> = OnceLock::new();
    Arc::clone(SCHEMA.get_or_init(|| {
        Arc::new(Schema::new(vec![
            Field::new("index_key", DataType::Binary, false),
            Field::new("action_pb", DataType::Binary, false),
        ]))
    }))
}

pub fn expected_leaf_schema(kind: LeafSchemaKind) -> Arc<Schema> {
    match kind {
        LeafSchemaKind::FragmentBase => fragment_base_schema(),
        LeafSchemaKind::FragmentDelta => fragment_delta_schema(),
        LeafSchemaKind::IndexBase => index_base_schema(),
        LeafSchemaKind::IndexDelta => index_delta_schema(),
    }
}

fn zstd_ipc_options() -> Result<IpcWriteOptions> {
    IpcWriteOptions::default()
        .try_with_compression(Some(CompressionType::ZSTD))
        .map_err(|e| Error::internal(format!("Failed to configure Zstd IPC writer: {e}")))
}

fn encode_batch_ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    if batch.num_rows() == 0 {
        return Err(Error::invalid_input(
            "Manifest LSM Arrow IPC leaf must be nonempty",
        ));
    }
    let options = zstd_ipc_options()?;
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new_with_options(&mut buf, batch.schema_ref(), options)
        .map_err(|e| {
            Error::internal(format!("Failed to initialize Arrow IPC StreamWriter: {e}"))
        })?;
    writer
        .write(batch)
        .map_err(|e| Error::internal(format!("Failed to write Arrow IPC leaf batch: {e}")))?;
    writer
        .finish()
        .map_err(|e| Error::internal(format!("Failed to finish Arrow IPC leaf stream: {e}")))?;
    Ok(buf)
}

const IPC_CONTINUATION_MARKER: [u8; 4] = [0xFF, 0xFF, 0xFF, 0xFF];

fn verify_ipc_wire_framing(bytes: &[u8]) -> Result<()> {
    type IpcMessageInfo = (
        MessageHeader,
        MetadataVersion,
        usize,
        Option<(CompressionType, BodyCompressionMethod)>,
    );

    let corrupt = |msg: &str| Error::corrupt_file_named("manifest_lsm", msg.to_string());
    let mut pos = 0usize;

    let read_msg = |pos: &mut usize| -> Result<IpcMessageInfo> {
        if *pos + 8 > bytes.len() {
            return Err(corrupt("Truncated Arrow IPC stream message header"));
        }
        if bytes[*pos..*pos + 4] != IPC_CONTINUATION_MARKER {
            return Err(corrupt("Arrow IPC stream missing V5 continuation marker"));
        }
        let meta_len = u32::from_le_bytes(bytes[*pos + 4..*pos + 8].try_into().unwrap()) as usize;
        *pos += 8;
        if meta_len == 0 {
            return Ok((MessageHeader::NONE, MetadataVersion::V5, 0, None));
        }
        if *pos + meta_len > bytes.len() {
            return Err(corrupt("Truncated Arrow IPC message metadata"));
        }
        let msg = root_as_message(&bytes[*pos..*pos + meta_len]).map_err(|e| {
            Error::corrupt_file_named("manifest_lsm", format!("Invalid Arrow IPC Flatbuffer: {e}"))
        })?;
        *pos += meta_len;
        let body_len = usize::try_from(msg.bodyLength())
            .map_err(|_| corrupt("Negative Arrow IPC body length"))?;
        if *pos + body_len > bytes.len() {
            return Err(corrupt("Truncated Arrow IPC message body"));
        }
        let compression = msg
            .header_as_record_batch()
            .and_then(|rb| rb.compression().map(|c| (c.codec(), c.method())));
        *pos += body_len;
        Ok((msg.header_type(), msg.version(), body_len, compression))
    };

    // 1. Schema message (V5, zero body).
    let (h1, v1, b1, _) = read_msg(&mut pos)?;
    if h1 != MessageHeader::Schema || v1 != MetadataVersion::V5 || b1 != 0 {
        return Err(corrupt(
            "Arrow IPC leaf must begin with a V5 Schema message",
        ));
    }

    // 2. Single RecordBatch message (V5, ZSTD BUFFER compression).
    let (h2, v2, _, comp2) = read_msg(&mut pos)?;
    if h2 != MessageHeader::RecordBatch || v2 != MetadataVersion::V5 {
        return Err(corrupt(
            "Arrow IPC leaf must contain exactly one V5 RecordBatch and zero dictionary batches",
        ));
    }
    if comp2 != Some((CompressionType::ZSTD, BodyCompressionMethod::BUFFER)) {
        return Err(corrupt(
            "Arrow IPC leaf RecordBatch must use ZSTD BUFFER body compression",
        ));
    }

    // 3. EOS marker with zero trailing bytes.
    let (h3, _, _, _) = read_msg(&mut pos)?;
    if h3 != MessageHeader::NONE || pos != bytes.len() {
        return Err(corrupt(
            "Arrow IPC leaf must terminate with EOS and zero trailing bytes",
        ));
    }
    Ok(())
}

fn field_has_no_metadata(field: &Field) -> bool {
    if !field.metadata().is_empty() {
        return false;
    }
    match field.data_type() {
        DataType::List(child) | DataType::LargeList(child) | DataType::FixedSizeList(child, _) => {
            field_has_no_metadata(child)
        }
        DataType::Struct(children) => children.iter().all(|c| field_has_no_metadata(c)),
        _ => true,
    }
}

fn schemas_match_strict(actual: &Schema, expected: &Schema) -> bool {
    if !actual.metadata().is_empty() || actual.fields().len() != expected.fields().len() {
        return false;
    }
    actual
        .fields()
        .iter()
        .zip(expected.fields().iter())
        .all(|(a, e)| a == e && field_has_no_metadata(a))
}

/// Strictly decode one Arrow IPC leaf stream, verifying V5 framing, ZSTD compression,
/// single nonempty batch, exact schema match, empty custom metadata, and zero trailing bytes.
pub fn decode_leaf_ipc_batch(bytes: &[u8], kind: LeafSchemaKind) -> Result<RecordBatch> {
    verify_ipc_wire_framing(bytes)?;
    let expected = expected_leaf_schema(kind);
    let mut reader = StreamReader::try_new(Cursor::new(bytes), None).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to open Arrow IPC leaf stream: {e}"),
        )
    })?;
    if !schemas_match_strict(reader.schema().as_ref(), expected.as_ref()) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "Arrow IPC leaf schema mismatch for {kind:?}: got {:?}",
                reader.schema()
            ),
        ));
    }
    let batch = reader
        .next()
        .ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "Arrow IPC leaf has zero batches")
        })?
        .map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode Arrow IPC leaf batch: {e}"),
            )
        })?;
    if batch.num_rows() == 0 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "Arrow IPC leaf RecordBatch must be nonempty",
        ));
    }
    if reader.next().is_some() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "Arrow IPC leaf must contain exactly one RecordBatch",
        ));
    }
    Ok(batch)
}

fn new_file_struct_builder() -> StructBuilder {
    StructBuilder::new(
        file_descriptor_fields(),
        vec![
            Box::new(StringBuilder::new()),
            Box::new(UInt32Builder::new()),
            Box::new(UInt64Builder::new()),
            Box::new(UInt64Builder::new()),
            Box::new(UInt32Builder::new()),
            Box::new(BinaryBuilder::new()),
        ],
    )
}

fn new_overlay_struct_builder() -> StructBuilder {
    StructBuilder::new(
        overlay_descriptor_fields(),
        vec![
            Box::new(new_file_struct_builder()),
            Box::new(BinaryBuilder::new()),
        ],
    )
}

fn append_pb_data_file(
    sb: &mut StructBuilder,
    file: &pb::DataFile,
    dict: &mut LayoutDictBuilder,
    require_file_size: bool,
) -> Result<()> {
    append_file_descriptor(
        sb,
        &file.path,
        || dict.intern_pb(file),
        NonZero::new(file.file_size_bytes),
        NonZero::new(file.file_metadata_size_bytes),
        file.base_id,
        require_file_size,
    )
}

fn append_file_descriptor(
    sb: &mut StructBuilder,
    path: &str,
    intern: impl FnOnce() -> u32,
    size: Option<NonZero<u64>>,
    metadata_size: Option<NonZero<u64>>,
    base_id: Option<u32>,
    require_file_size: bool,
) -> Result<()> {
    if path.is_empty() {
        return Err(Error::invalid_input(
            "Manifest LSM DataFile.path must be non-empty",
        ));
    }
    if require_file_size && size.is_none() {
        return Err(Error::invalid_input(format!(
            "Manifest LSM DataFile '{path}' is missing recorded file_size_bytes"
        )));
    }
    sb.field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value(path);
    sb.field_builder::<UInt32Builder>(1)
        .unwrap()
        .append_value(intern());
    sb.field_builder::<UInt64Builder>(2)
        .unwrap()
        .append_option(size.map(NonZero::get));
    sb.field_builder::<UInt64Builder>(3)
        .unwrap()
        .append_option(metadata_size.map(NonZero::get));
    sb.field_builder::<UInt32Builder>(4)
        .unwrap()
        .append_option(base_id);
    sb.field_builder::<BinaryBuilder>(5).unwrap().append_null();
    sb.append(true);
    Ok(())
}

fn append_pb_overlay(
    sb: &mut StructBuilder,
    overlay: &pb::DataOverlayFile,
    dict: &mut LayoutDictBuilder,
) -> Result<()> {
    let df = overlay.data_file.as_ref().ok_or_else(|| {
        Error::corrupt_file_named(
            "manifest_lsm",
            "DataOverlayFile is missing required data_file",
        )
    })?;
    append_pb_data_file(
        sb.field_builder::<StructBuilder>(0).unwrap(),
        df,
        dict,
        false,
    )?;
    let mut stripped = overlay.clone();
    stripped.data_file = None;
    sb.field_builder::<BinaryBuilder>(1)
        .unwrap()
        .append_value(stripped.encode_to_vec());
    sb.append(true);
    Ok(())
}

fn decode_file_descriptor(
    arr: &StructArray,
    row: usize,
    dict: &LayoutDictResolver,
    require_file_size: bool,
) -> Result<pb::DataFile> {
    let (mut file, shape) = decode_file_parts(arr, row, dict, require_file_size)?;
    file.fields = shape.fields.to_vec();
    file.column_indices = shape.column_indices.to_vec();
    Ok(file)
}

fn decode_file_parts<'a>(
    arr: &StructArray,
    row: usize,
    dict: &'a LayoutDictResolver,
    require_file_size: bool,
) -> Result<(pb::DataFile, &'a ResolvedLayoutShape)> {
    if arr.is_null(row) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "file_descriptor list item must be non-null",
        ));
    }
    let paths = arr
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let shape_ids = arr
        .column(1)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let file_sizes = arr
        .column(2)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let meta_sizes = arr
        .column(3)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let base_ids = arr
        .column(4)
        .as_any()
        .downcast_ref::<UInt32Array>()
        .unwrap();
    let file_metas = arr
        .column(5)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();

    let path = paths.value(row);
    if path.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "file_descriptor.path must be non-empty",
        ));
    }
    let shape = dict.get(shape_ids.value(row))?;
    let file_size_bytes = if file_sizes.is_null(row) {
        if require_file_size {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "file_descriptor.file_size_bytes is required for fragment data file '{path}'"
                ),
            ));
        }
        0
    } else {
        let v = file_sizes.value(row);
        if v == 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "file_descriptor.file_size_bytes must be null or > 0",
            ));
        }
        v
    };
    let file_metadata_size_bytes = if meta_sizes.is_null(row) {
        0
    } else {
        let v = meta_sizes.value(row);
        if v == 0 {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "file_descriptor.file_metadata_size_bytes must be null or > 0",
            ));
        }
        v
    };
    let base_id = if base_ids.is_null(row) {
        None
    } else {
        Some(base_ids.value(row))
    };

    let mut pb_file = if file_metas.is_null(row) {
        pb::DataFile::default()
    } else {
        let raw = file_metas.value(row);
        if raw.is_empty() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "file_descriptor.file_meta must be null or non-empty bytes",
            ));
        }
        let decoded = pb::DataFile::decode(raw).map_err(|e| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Failed to decode file_descriptor.file_meta: {e}"),
            )
        })?;
        if !decoded.path.is_empty()
            || !decoded.fields.is_empty()
            || !decoded.column_indices.is_empty()
            || decoded.file_major_version != 0
            || decoded.file_minor_version != 0
            || decoded.file_size_bytes != 0
            || decoded.base_id.is_some()
            || decoded.file_metadata_size_bytes != 0
        {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "file_descriptor.file_meta must not populate lifted DataFile fields",
            ));
        }
        decoded
    };
    pb_file.path = path.to_string();
    pb_file.file_major_version = shape.file_major_version;
    pb_file.file_minor_version = shape.file_minor_version;
    pb_file.file_size_bytes = file_size_bytes;
    pb_file.base_id = base_id;
    pb_file.file_metadata_size_bytes = file_metadata_size_bytes;
    Ok((pb_file, shape))
}

fn decode_overlay_descriptor(
    arr: &StructArray,
    row: usize,
    dict: &LayoutDictResolver,
) -> Result<pb::DataOverlayFile> {
    if arr.is_null(row) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "overlay_descriptor list item must be non-null",
        ));
    }
    let data_files = arr
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let overlay_metas = arr
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();

    let mut pb_ov = pb::DataOverlayFile::decode(overlay_metas.value(row)).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode overlay_descriptor.overlay_meta: {e}"),
        )
    })?;
    if pb_ov.data_file.is_some() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "overlay_descriptor.overlay_meta must omit data_file",
        ));
    }
    pb_ov.data_file = Some(decode_file_descriptor(data_files, row, dict, false)?);
    Ok(pb_ov)
}

fn decode_files_list(
    list: &ListArray,
    row: usize,
    dict: &LayoutDictResolver,
) -> Result<Vec<pb::DataFile>> {
    let offsets = list.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    let values = list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let mut out = Vec::with_capacity(end - start);
    for idx in start..end {
        out.push(decode_file_descriptor(values, idx, dict, true)?);
    }
    Ok(out)
}

fn decode_base_files(
    list: &ListArray,
    row: usize,
    dict: &LayoutDictResolver,
) -> Result<Vec<DataFile>> {
    // Compaction charges each fragment separately. Sharing a repeated layout
    // within a multi-file fragment would change its decoded-byte charge.
    if list.value_length(row) != 1 {
        return decode_files_list(list, row, dict)?
            .into_iter()
            .map(DataFile::try_from)
            .collect();
    }

    let values = list
        .values()
        .as_struct_opt()
        .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "expected file descriptors"))?;
    let (file, shape) = decode_file_parts(values, list.value_offsets()[row] as usize, dict, true)?;
    Ok(vec![DataFile {
        path: file.path,
        fields: Arc::clone(&shape.fields),
        column_indices: Arc::clone(&shape.column_indices),
        file_major_version: file.file_major_version,
        file_minor_version: file.file_minor_version,
        file_size_bytes: CachedFileSize::new(file.file_size_bytes),
        file_metadata_size_bytes: NonZero::new(file.file_metadata_size_bytes),
        base_id: file.base_id,
    }])
}

fn decode_overlays_list(
    list: &ListArray,
    row: usize,
    dict: &LayoutDictResolver,
) -> Result<Vec<pb::DataOverlayFile>> {
    let offsets = list.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    let values = list
        .values()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let mut out = Vec::with_capacity(end - start);
    for idx in start..end {
        out.push(decode_overlay_descriptor(values, idx, dict)?);
    }
    Ok(out)
}

/// Encode a slice of sorted [`Fragment`]s into a `fragment_base` Arrow IPC Zstd leaf.
///
/// Returns `(ipc_bytes, leaf_visible_rows)`.
pub fn encode_frag_base_leaf_ipc(
    fragments: &[Fragment],
    dict: &mut LayoutDictBuilder,
) -> Result<(Vec<u8>, u64)> {
    if fragments.is_empty() {
        return Err(Error::invalid_input(
            "Cannot encode empty fragment_base leaf",
        ));
    }
    let mut frag_ids = UInt64Builder::with_capacity(fragments.len());
    let mut vis_rows_col = UInt64Builder::with_capacity(fragments.len());
    let mut files_col = ListBuilder::new(new_file_struct_builder()).with_field(Field::new(
        "item",
        DataType::Struct(file_descriptor_fields()),
        false,
    ));
    let mut overlays_col = ListBuilder::new(new_overlay_struct_builder()).with_field(Field::new(
        "item",
        DataType::Struct(overlay_descriptor_fields()),
        false,
    ));
    let mut meta_col = BinaryBuilder::with_capacity(fragments.len(), fragments.len() * 32);

    let mut total_visible = 0u64;
    let mut prev_id: Option<u64> = None;

    for frag in fragments {
        if prev_id.is_some_and(|p| p >= frag.id) {
            return Err(Error::invalid_input(format!(
                "fragment_base leaf fragments must be strictly increasing, found {} after {prev_id:?}",
                frag.id
            )));
        }
        prev_id = Some(frag.id);
        let vis = fragment_visible_rows(frag)?;
        total_visible = total_visible.checked_add(vis).ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "leaf_visible_rows overflow")
        })?;

        let mut pb_frag = pb::DataFragment::without_data_files(frag);
        let overlays = std::mem::take(&mut pb_frag.overlays);
        pb_frag.id = 0;

        frag_ids.append_value(frag.id);
        vis_rows_col.append_value(vis);
        for file in &frag.files {
            append_file_descriptor(
                files_col.values(),
                &file.path,
                || dict.intern(file),
                file.file_size_bytes.get(),
                file.file_metadata_size_bytes,
                file.base_id,
                true,
            )?;
        }
        files_col.append(true);
        for ov in &overlays {
            append_pb_overlay(overlays_col.values(), ov, dict)?;
        }
        overlays_col.append(true);
        meta_col.append_value(pb_frag.encode_to_vec());
    }

    let batch = RecordBatch::try_new(
        fragment_base_schema(),
        vec![
            Arc::new(frag_ids.finish()),
            Arc::new(vis_rows_col.finish()),
            Arc::new(files_col.finish()),
            Arc::new(overlays_col.finish()),
            Arc::new(meta_col.finish()),
        ],
    )
    .map_err(|e| Error::internal(format!("Failed to build fragment_base RecordBatch: {e}")))?;

    Ok((encode_batch_ipc(&batch)?, total_visible))
}

fn decode_frag_base_row(
    batch: &RecordBatch,
    row: usize,
    dict: &LayoutDictResolver,
) -> Result<Fragment> {
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let vis_rows = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let files_col = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let overlays_col = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let meta_col = batch
        .column(4)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();

    let id = frag_ids.value(row);
    let expected_vis = vis_rows.value(row);
    let mut pb_frag = pb::DataFragment::decode(meta_col.value(row)).map_err(|e| {
        Error::corrupt_file_named(
            "manifest_lsm",
            format!("Failed to decode fragment_base.fragment_meta: {e}"),
        )
    })?;
    if pb_frag.id != 0 || !pb_frag.files.is_empty() || !pb_frag.overlays.is_empty() {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "fragment_base.fragment_meta must have id == 0 and empty files/overlays",
        ));
    }
    pb_frag.id = id;
    let files = decode_base_files(files_col, row, dict)?;
    pb_frag.overlays = decode_overlays_list(overlays_col, row, dict)?;

    let mut frag = Fragment::try_from(pb_frag)?;
    frag.files = files;
    let actual_vis = fragment_visible_rows(&frag)?;
    if actual_vis != expected_vis {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "fragment_base row for fragment {id} has visible_rows {expected_vis} != recomputed {actual_vis}"
            ),
        ));
    }
    Ok(frag)
}

/// Validate a decoded `fragment_base` batch against its [`pb::FragmentLeafPointer`]:
/// strict ascending `fragment_id`, matching `[min_fragment_id, max_fragment_id]`,
/// and exact `leaf_visible_rows` sum.
pub fn validate_frag_base_batch_against_ptr(
    batch: &RecordBatch,
    ptr: &pb::FragmentLeafPointer,
) -> Result<()> {
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let vis_rows = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let n = batch.num_rows();
    if n == 0 {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            "fragment_base leaf is empty",
        ));
    }
    let mut prev: Option<u64> = None;
    let mut sum_vis = 0u64;
    for i in 0..n {
        let id = frag_ids.value(i);
        if prev.is_some_and(|p| p >= id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "fragment_base leaf fragment_id column is not strictly increasing",
            ));
        }
        prev = Some(id);
        sum_vis = sum_vis.checked_add(vis_rows.value(i)).ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "leaf visible_rows overflow")
        })?;
    }
    if frag_ids.value(0) != ptr.min_fragment_id
        || frag_ids.value(n - 1) != ptr.max_fragment_id
        || sum_vis != ptr.leaf_visible_rows
    {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "fragment_base leaf disagrees with FragmentLeafPointer (ids=[{}, {}] vs [{}, {}], vis={sum_vis} vs {})",
                frag_ids.value(0),
                frag_ids.value(n - 1),
                ptr.min_fragment_id,
                ptr.max_fragment_id,
                ptr.leaf_visible_rows
            ),
        ));
    }
    Ok(())
}

/// Materialize all [`Fragment`]s from a `fragment_base` batch.
pub fn materialize_frag_base_batch(
    batch: &RecordBatch,
    dict: &LayoutDictResolver,
) -> Result<Vec<Fragment>> {
    let n = batch.num_rows();
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let mut prev: Option<u64> = None;
    let mut out = Vec::with_capacity(n);
    for row in 0..n {
        let id = frag_ids.value(row);
        if prev.is_some_and(|p| p >= id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "fragment_base leaf fragment_id column is not strictly increasing",
            ));
        }
        prev = Some(id);
        out.push(decode_frag_base_row(batch, row, dict)?);
    }
    Ok(out)
}

/// Binary-search a `fragment_base` batch by `fragment_id` and materialize only the matching row.
pub fn lookup_frag_base_batch_by_id(
    batch: &RecordBatch,
    target_id: u64,
    dict: &LayoutDictResolver,
) -> Result<Option<Fragment>> {
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let values = frag_ids.values();
    match values.binary_search(&target_id) {
        Ok(row) => Ok(Some(decode_frag_base_row(batch, row, dict)?)),
        Err(_) => Ok(None),
    }
}

/// Walk `visible_rows` in a `fragment_base` batch to locate the fragment owning `leaf_local_offset`,
/// returning `(Fragment, fragment_local_visible_offset)`.
pub fn lookup_frag_base_batch_by_offset(
    batch: &RecordBatch,
    leaf_local_offset: u64,
    dict: &LayoutDictResolver,
) -> Result<Option<(Fragment, u64)>> {
    let vis_rows = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let mut cursor = 0u64;
    for row in 0..batch.num_rows() {
        let vis = vis_rows.value(row);
        let next = cursor
            .checked_add(vis)
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "visible_rows overflow"))?;
        if leaf_local_offset < next {
            let frag = decode_frag_base_row(batch, row, dict)?;
            return Ok(Some((frag, leaf_local_offset - cursor)));
        }
        cursor = next;
    }
    Ok(None)
}

/// Encode a slice of sorted [`pb::FragmentDeltaAction`]s into a `fragment_delta` Arrow IPC leaf.
///
/// When `dict` is `Some`, `UpsertFragment` rows lift `files` & `overlays` into the Arrow
/// `upsert_files` / `upsert_overlays` columns referencing the pack's [`LayoutDictionary`].
/// When `dict` is `None`, `upsert_files` and `upsert_overlays` are null on every row.
///
/// Returns `(ipc_bytes, visible_rows_delta_sum)`.
/// Encode a sorted slice of [`pb::FragmentDeltaAction`] into an Arrow IPC Stream leaf,
/// returning `(ipc_bytes, visible_rows_delta, record_batch)`.
pub(super) fn encode_frag_delta_leaf_ipc_with_batch(
    actions: &[pb::FragmentDeltaAction],
    mut dict: Option<&mut LayoutDictBuilder>,
) -> Result<(Vec<u8>, i64, RecordBatch)> {
    if actions.is_empty() {
        return Err(Error::invalid_input(
            "Cannot encode empty fragment_delta leaf",
        ));
    }
    let mut frag_ids = UInt64Builder::with_capacity(actions.len());
    let mut action_pbs = BinaryBuilder::with_capacity(actions.len(), actions.len() * 64);
    let mut upsert_files = ListBuilder::new(new_file_struct_builder()).with_field(Field::new(
        "item",
        DataType::Struct(file_descriptor_fields()),
        false,
    ));
    let mut upsert_overlays = ListBuilder::new(new_overlay_struct_builder()).with_field(
        Field::new("item", DataType::Struct(overlay_descriptor_fields()), false),
    );

    let mut sum_delta = 0i64;
    let mut prev_id: Option<u64> = None;

    for action in actions {
        if prev_id.is_some_and(|p| p >= action.fragment_id) {
            return Err(Error::invalid_input(format!(
                "fragment_delta leaf actions must be strictly increasing, found {} after {prev_id:?}",
                action.fragment_id
            )));
        }
        prev_id = Some(action.fragment_id);
        sum_delta = sum_delta
            .checked_add(action.visible_rows_delta)
            .ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "fragment_delta visible_rows_delta overflow",
                )
            })?;

        frag_ids.append_value(action.fragment_id);
        match (&action.action, dict.as_deref_mut()) {
            (Some(pb::fragment_delta_action::Action::UpsertFragment(frag)), Some(dict_builder)) => {
                let mut stripped = action.clone();
                if let Some(pb::fragment_delta_action::Action::UpsertFragment(sf)) =
                    &mut stripped.action
                {
                    sf.files.clear();
                    sf.overlays.clear();
                }
                action_pbs.append_value(stripped.encode_to_vec());
                for f in &frag.files {
                    append_pb_data_file(upsert_files.values(), f, dict_builder, true)?;
                }
                upsert_files.append(true);
                for ov in &frag.overlays {
                    append_pb_overlay(upsert_overlays.values(), ov, dict_builder)?;
                }
                upsert_overlays.append(true);
            }
            (Some(pb::fragment_delta_action::Action::UpsertFragment(frag)), None) => {
                if let Some(f) = frag.files.iter().find(|f| f.file_size_bytes == 0) {
                    return Err(Error::invalid_input(format!(
                        "Manifest LSM DataFile '{}' is missing recorded file_size_bytes",
                        f.path
                    )));
                }
                action_pbs.append_value(action.encode_to_vec());
                upsert_files.append_null();
                upsert_overlays.append_null();
            }
            (Some(_), _) => {
                if let Some(pb::fragment_delta_action::Action::PatchDataFiles(patch)) =
                    &action.action
                {
                    patch.validate(action.fragment_id, action.visible_rows_delta)?;
                }
                action_pbs.append_value(action.encode_to_vec());
                upsert_files.append_null();
                upsert_overlays.append_null();
            }
            (None, _) => {
                return Err(Error::invalid_input(
                    "FragmentDeltaAction is missing action oneof arm",
                ));
            }
        }
    }

    let batch = RecordBatch::try_new(
        fragment_delta_schema(),
        vec![
            Arc::new(frag_ids.finish()),
            Arc::new(action_pbs.finish()),
            Arc::new(upsert_files.finish()),
            Arc::new(upsert_overlays.finish()),
        ],
    )
    .map_err(|e| Error::internal(format!("Failed to build fragment_delta RecordBatch: {e}")))?;

    let ipc = encode_batch_ipc(&batch)?;
    Ok((ipc, sum_delta, batch))
}

pub fn encode_frag_delta_leaf_ipc(
    actions: &[pb::FragmentDeltaAction],
    dict: Option<&mut LayoutDictBuilder>,
) -> Result<(Vec<u8>, i64)> {
    let (ipc, sum_delta, _) = encode_frag_delta_leaf_ipc_with_batch(actions, dict)?;
    Ok((ipc, sum_delta))
}

pub(crate) fn decode_frag_delta_row(
    batch: &RecordBatch,
    row: usize,
    dict: &LayoutDictResolver,
    has_dictionary: bool,
) -> Result<pb::FragmentDeltaAction> {
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let action_pbs = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let upsert_files = batch
        .column(2)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let upsert_overlays = batch
        .column(3)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();

    let row_fid = frag_ids.value(row);
    let mut action: pb::FragmentDeltaAction =
        decode_strict_envelope_spec(action_pbs.value(row), &FRAGMENT_DELTA_ACTION_SPEC)?;
    if action.fragment_id != row_fid {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!(
                "fragment_delta action_pb.fragment_id ({}) != Arrow fragment_id ({row_fid})",
                action.fragment_id
            ),
        ));
    }
    let files_null = upsert_files.is_null(row);
    let overlays_null = upsert_overlays.is_null(row);

    match &mut action.action {
        Some(pb::fragment_delta_action::Action::UpsertFragment(frag)) => {
            if frag.id != row_fid {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "fragment_delta upsert_fragment.id ({}) != fragment_id ({row_fid})",
                        frag.id
                    ),
                ));
            }
            if has_dictionary {
                if files_null || overlays_null {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "fragment_delta with dictionary_length > 0 must have non-null upsert_files and upsert_overlays on upsert_fragment",
                    ));
                }
                if !frag.files.is_empty() || !frag.overlays.is_empty() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "fragment_delta with dictionary_length > 0 must omit inline files/overlays in action_pb",
                    ));
                }
                frag.files = decode_files_list(upsert_files, row, dict)?;
                frag.overlays = decode_overlays_list(upsert_overlays, row, dict)?;
            } else if !files_null || !overlays_null {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "fragment_delta with dictionary_length == 0 must have null upsert_files and upsert_overlays",
                ));
            } else if let Some(file) = frag.files.iter().find(|f| f.file_size_bytes == 0) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "fragment_delta upsert_fragment {} data file '{}' is missing recorded file_size_bytes",
                        frag.id, file.path
                    ),
                ));
            }
        }
        Some(pb::fragment_delta_action::Action::PatchDataFiles(_))
        | Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
        | Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
            if !files_null || !overlays_null {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "fragment_delta non-upsert rows must have null upsert_files and upsert_overlays",
                ));
            }
        }
        None => {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "fragment_delta action_pb is missing action oneof arm",
            ));
        }
    }
    if let Some(pb::fragment_delta_action::Action::PatchDataFiles(patch)) = &action.action {
        patch.validate(row_fid, action.visible_rows_delta)?;
    }
    Ok(action)
}

/// Materialize all [`pb::FragmentDeltaAction`]s from a `fragment_delta` batch.
pub fn materialize_frag_delta_batch(
    batch: &RecordBatch,
    dict: &LayoutDictResolver,
    has_dictionary: bool,
) -> Result<Vec<pb::FragmentDeltaAction>> {
    let n = batch.num_rows();
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    let mut prev: Option<u64> = None;
    let mut out = Vec::with_capacity(n);
    for row in 0..n {
        let id = frag_ids.value(row);
        if prev.is_some_and(|p| p >= id) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "fragment_delta leaf fragment_id column is not strictly increasing",
            ));
        }
        prev = Some(id);
        out.push(decode_frag_delta_row(batch, row, dict, has_dictionary)?);
    }
    Ok(out)
}

/// Binary-search a `fragment_delta` batch for `target_id`.
pub fn lookup_frag_delta_batch_by_id(
    batch: &RecordBatch,
    target_id: u64,
    dict: &LayoutDictResolver,
    has_dictionary: bool,
) -> Result<Option<pb::FragmentDeltaAction>> {
    let frag_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    match frag_ids.values().binary_search(&target_id) {
        Ok(row) => Ok(Some(decode_frag_delta_row(
            batch,
            row,
            dict,
            has_dictionary,
        )?)),
        Err(_) => Ok(None),
    }
}

/// Encode sorted `(index_key, index_metadata_pb)` pairs into an `index_base` Arrow IPC leaf.
pub fn encode_idx_base_leaf_ipc(entries: &[(Vec<u8>, Vec<u8>)]) -> Result<Vec<u8>> {
    if entries.is_empty() {
        return Err(Error::invalid_input("Cannot encode empty index_base leaf"));
    }
    let mut keys = BinaryBuilder::with_capacity(entries.len(), entries.len() * 32);
    let mut vals = BinaryBuilder::with_capacity(entries.len(), entries.len() * 128);
    let mut prev: Option<&[u8]> = None;
    for (k, v) in entries {
        validate_index_key(k, "index_base.index_key")?;
        if prev.is_some_and(|p| p >= k.as_slice()) {
            return Err(Error::invalid_input(
                "index_base leaf keys must be strictly increasing",
            ));
        }
        prev = Some(k.as_slice());
        keys.append_value(k);
        vals.append_value(v);
    }
    let batch = RecordBatch::try_new(
        index_base_schema(),
        vec![Arc::new(keys.finish()), Arc::new(vals.finish())],
    )
    .map_err(|e| Error::internal(format!("Failed to build index_base RecordBatch: {e}")))?;
    encode_batch_ipc(&batch)
}

/// Decode all `(index_key, index_metadata_pb)` entries from an `index_base` batch.
pub fn materialize_idx_base_batch(batch: &RecordBatch) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let vals = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let mut prev: Option<&[u8]> = None;
    let mut out = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let k = keys.value(row);
        validate_index_key(k, "index_base.index_key")?;
        if prev.is_some_and(|p| p >= k) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "index_base leaf keys are not strictly increasing",
            ));
        }
        prev = Some(k);
        out.push((k.to_vec(), vals.value(row).to_vec()));
    }
    Ok(out)
}

/// Encode sorted [`pb::IndexDeltaAction`]s into an `index_delta` Arrow IPC leaf.
pub(super) fn encode_idx_delta_leaf_ipc_with_batch(
    actions: &[pb::IndexDeltaAction],
) -> Result<(Vec<u8>, RecordBatch)> {
    if actions.is_empty() {
        return Err(Error::invalid_input("Cannot encode empty index_delta leaf"));
    }
    let mut keys = BinaryBuilder::with_capacity(actions.len(), actions.len() * 32);
    let mut vals = BinaryBuilder::with_capacity(actions.len(), actions.len() * 128);
    let mut prev: Option<&[u8]> = None;
    for action in actions {
        validate_index_key(&action.index_key, "index_delta.index_key")?;
        if prev.is_some_and(|p| p >= action.index_key.as_slice()) {
            return Err(Error::invalid_input(
                "index_delta leaf keys must be strictly increasing",
            ));
        }
        prev = Some(action.index_key.as_slice());
        keys.append_value(&action.index_key);
        vals.append_value(action.encode_to_vec());
    }
    let batch = RecordBatch::try_new(
        index_delta_schema(),
        vec![Arc::new(keys.finish()), Arc::new(vals.finish())],
    )
    .map_err(|e| Error::internal(format!("Failed to build index_delta RecordBatch: {e}")))?;
    let ipc = encode_batch_ipc(&batch)?;
    Ok((ipc, batch))
}

pub fn encode_idx_delta_leaf_ipc(actions: &[pb::IndexDeltaAction]) -> Result<Vec<u8>> {
    let (ipc, _) = encode_idx_delta_leaf_ipc_with_batch(actions)?;
    Ok(ipc)
}

/// Decode all [`pb::IndexDeltaAction`]s from an `index_delta` batch.
pub fn materialize_idx_delta_batch(batch: &RecordBatch) -> Result<Vec<pb::IndexDeltaAction>> {
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let vals = batch
        .column(1)
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let mut prev: Option<&[u8]> = None;
    let mut out = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let k = keys.value(row);
        validate_index_key(k, "index_delta.index_key")?;
        if prev.is_some_and(|p| p >= k) {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "index_delta leaf keys are not strictly increasing",
            ));
        }
        prev = Some(k);
        let action: pb::IndexDeltaAction =
            decode_strict_envelope_spec(vals.value(row), &INDEX_DELTA_ACTION_SPEC)?;
        if action.index_key != k {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "index_delta action_pb.index_key != Arrow index_key",
            ));
        }
        if action.action.is_none() {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                "index_delta action_pb is missing oneof arm",
            ));
        }
        out.push(action);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::manifest_lsm::codec::index_sort_key;
    use lance_core::deepsize::DeepSizeOf;
    use lance_file::version::ConcreteFileVersion;
    use uuid::Uuid;

    #[rstest::rstest]
    #[case::fields(|f: &mut DataFile| Arc::make_mut(&mut f.fields)[1] = 7)]
    #[case::columns(|f: &mut DataFile| Arc::make_mut(&mut f.column_indices).swap(0, 1))]
    #[case::major_version(|f: &mut DataFile| f.file_major_version += 1)]
    #[case::minor_version(|f: &mut DataFile| f.file_minor_version += 1)]
    fn mixed_layouts_preserve_descriptors_and_fragment_charges(#[case] change: fn(&mut DataFile)) {
        let file = |path: &str| {
            DataFile::new(
                path,
                vec![0, 1],
                vec![0, 1],
                ConcreteFileVersion::V2_2,
                NonZero::new(1024),
                None,
            )
        };
        let fragment = |id, files| Fragment {
            files,
            ..Fragment::new(id).with_physical_rows(8)
        };
        let mut sized = file("a.lance");
        sized.file_size_bytes = NonZero::new(4096).into();
        sized.file_metadata_size_bytes = NonZero::new(512);
        sized.base_id = Some(3);
        let mut different = file("d.lance");
        change(&mut different);
        let input = [
            fragment(0, vec![sized]),
            fragment(1, vec![file("b.lance")]),
            fragment(2, vec![file("c.lance"), different, file("e.lance")]),
        ];

        let mut builder = LayoutDictBuilder::new();
        let (ipc, visible) = encode_frag_base_leaf_ipc(&input, &mut builder).unwrap();
        assert_eq!(visible, 24);
        let dict = builder.build();
        assert_eq!(dict.shapes.len(), 2);

        let mut from_proto = LayoutDictBuilder::new();
        for f in input.iter().flat_map(|fragment| &fragment.files) {
            from_proto.intern_pb(&pb::DataFile::from(f));
        }
        assert_eq!(dict, from_proto.build());

        let resolver = LayoutDictResolver::from_proto(&dict);
        let batch = decode_leaf_ipc_batch(&ipc, LeafSchemaKind::FragmentBase).unwrap();
        let decoded = materialize_frag_base_batch(&batch, &resolver).unwrap();
        assert_eq!(decoded, input);
        let shape = resolver.get(0).unwrap();
        for file in [&decoded[0].files[0], &decoded[1].files[0]] {
            assert!(Arc::ptr_eq(&file.fields, &shape.fields));
            assert!(Arc::ptr_eq(&file.column_indices, &shape.column_indices));
        }

        // Compaction charges each fragment separately. Repeated shapes within one
        // fragment must still cost as much as independently decoded descriptors.
        for (original, actual) in input.iter().zip(&decoded) {
            let independent = Fragment::try_from(pb::DataFragment::from(original)).unwrap();
            assert_eq!(actual.deep_size_of(), independent.deep_size_of());
        }
    }

    #[test]
    fn base_file_requires_a_known_layout_and_nonempty_path() {
        let mut frag = Fragment::new(1).with_physical_rows(8);
        frag.files.push(DataFile::new(
            "a.lance",
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(1024),
            None,
        ));
        let (ipc, _) =
            encode_frag_base_leaf_ipc(std::slice::from_ref(&frag), &mut LayoutDictBuilder::new())
                .unwrap();
        let batch = decode_leaf_ipc_batch(&ipc, LeafSchemaKind::FragmentBase).unwrap();
        let err = materialize_frag_base_batch(&batch, &LayoutDictResolver::default()).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }));
        assert!(err.to_string().contains("layout_shape_id"), "{err}");

        frag.files[0].path.clear();
        let mut dict = LayoutDictBuilder::new();
        let err = encode_frag_base_leaf_ipc(&[frag], &mut dict).unwrap_err();
        assert!(matches!(err, Error::InvalidInput { .. }));
        assert!(err.to_string().contains("DataFile.path"), "{err}");
        assert!(dict.is_empty());
    }

    #[test]
    fn arrow_leaf_index_roundtrip_and_strict_framing() {
        let key = index_sort_key("idx_a", &Uuid::from_u128(1));
        let entries = vec![(key, vec![1u8, 2, 3])];
        let ipc = encode_idx_base_leaf_ipc(&entries).unwrap();
        let batch = decode_leaf_ipc_batch(&ipc, LeafSchemaKind::IndexBase).unwrap();
        assert!(batch_decoded_bytes(&batch) > 0);
        assert_eq!(materialize_idx_base_batch(&batch).unwrap(), entries);

        // Wrong schema kind or trailing garbage must fail closed.
        assert!(decode_leaf_ipc_batch(&ipc, LeafSchemaKind::FragmentBase).is_err());
        let mut trailing = ipc;
        trailing.push(0xFF);
        assert!(decode_leaf_ipc_batch(&trailing, LeafSchemaKind::IndexBase).is_err());

        // PrefixBudget enforces decoded byte cap and reports maintenance_required.
        let budget = PrefixBudget::tracked(64, false);
        budget.charge(32).unwrap();
        let err = budget.charge(40).unwrap_err();
        assert!(super::super::is_maintenance_required_error(&err), "{err}");
        budget.release(32);
        budget.charge(64).unwrap();
    }

    #[test]
    fn data_file_sizes_required_on_encode_and_decode_but_optional_on_overlays() {
        use crate::format::overlay::{DataOverlayFile, OverlayCoverage};
        use roaring::RoaringBitmap;

        // 1. Missing file_size_bytes on DataFragment.files fails on base & delta encode.
        let mut unsized_frag = Fragment::new(1).with_physical_rows(8);
        unsized_frag.files.push(DataFile::new(
            "unsized.lance",
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_2,
            None,
            None,
        ));
        let mut dict = LayoutDictBuilder::new();
        let err = encode_frag_base_leaf_ipc(&[unsized_frag.clone()], &mut dict).unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");

        let unsized_action = pb::FragmentDeltaAction {
            fragment_id: 1,
            visible_rows_delta: 8,
            action: Some(pb::fragment_delta_action::Action::UpsertFragment(
                pb::DataFragment::from(&unsized_frag),
            )),
        };
        let err = encode_frag_delta_leaf_ipc(
            std::slice::from_ref(&unsized_action),
            Some(&mut LayoutDictBuilder::new()),
        )
        .unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");
        let err = encode_frag_delta_leaf_ipc(&[unsized_action], None).unwrap_err();
        assert!(err.to_string().contains("file_size_bytes"), "{err}");

        // 2. Overlay file without file_size_bytes encodes and decodes cleanly.
        let mut frag_with_overlay = Fragment::new(2).with_physical_rows(8);
        frag_with_overlay.files.push(DataFile::new(
            "sized.lance",
            vec![0],
            vec![0],
            ConcreteFileVersion::V2_2,
            NonZero::new(2048),
            None,
        ));
        frag_with_overlay.overlays.push(DataOverlayFile {
            data_file: DataFile::new(
                "overlay_unsized.lance",
                vec![0],
                vec![0],
                ConcreteFileVersion::V2_2,
                None,
                None,
            ),
            coverage: OverlayCoverage::Shared(RoaringBitmap::from_iter([0]).into()),
            committed_version: 3,
        });
        let mut dict = LayoutDictBuilder::new();
        let (ipc, vis) =
            encode_frag_base_leaf_ipc(std::slice::from_ref(&frag_with_overlay), &mut dict).unwrap();
        assert_eq!(vis, 8);
        let resolver = LayoutDictResolver::from_proto(&dict.build());
        let batch = decode_leaf_ipc_batch(&ipc, LeafSchemaKind::FragmentBase).unwrap();
        let decoded = materialize_frag_base_batch(&batch, &resolver).unwrap();
        assert_eq!(decoded, vec![frag_with_overlay]);

        // 3. Hand-crafted fragment_base leaf with null file_size_bytes in files fails closed on decode.
        let mut frag_ids = UInt64Builder::new();
        let mut vis_rows = UInt64Builder::new();
        let mut files_col = ListBuilder::new(new_file_struct_builder()).with_field(Field::new(
            "item",
            DataType::Struct(file_descriptor_fields()),
            false,
        ));
        let mut overlays_col = ListBuilder::new(new_overlay_struct_builder()).with_field(
            Field::new("item", DataType::Struct(overlay_descriptor_fields()), false),
        );
        let mut meta_col = BinaryBuilder::new();
        let mut corrupt_dict = LayoutDictBuilder::new();
        let shape_id = corrupt_dict.intern(&unsized_frag.files[0]);
        frag_ids.append_value(1);
        vis_rows.append_value(8);
        append_file_descriptor(
            files_col.values(),
            "unsized.lance",
            || shape_id,
            None,
            None,
            None,
            false,
        )
        .unwrap();
        files_col.append(true);
        overlays_col.append(true);
        let mut pb_meta = pb::DataFragment::without_data_files(&unsized_frag);
        pb_meta.id = 0;
        meta_col.append_value(pb_meta.encode_to_vec());
        let corrupt_batch = RecordBatch::try_new(
            fragment_base_schema(),
            vec![
                Arc::new(frag_ids.finish()),
                Arc::new(vis_rows.finish()),
                Arc::new(files_col.finish()),
                Arc::new(overlays_col.finish()),
                Arc::new(meta_col.finish()),
            ],
        )
        .unwrap();
        let corrupt_ipc = encode_batch_ipc(&corrupt_batch).unwrap();
        let corrupt_decoded =
            decode_leaf_ipc_batch(&corrupt_ipc, LeafSchemaKind::FragmentBase).unwrap();
        let corrupt_resolver = LayoutDictResolver::from_proto(&corrupt_dict.build());
        let err = materialize_frag_base_batch(&corrupt_decoded, &corrupt_resolver).unwrap_err();
        assert!(matches!(err, Error::CorruptFile { .. }), "{err:?}");
        assert!(err.to_string().contains("file_size_bytes"), "{err}");
    }

    #[test]
    fn identical_encoded_leaf_bytes_under_distinct_layout_dicts() {
        use crate::io::manifest_lsm::codec::{apply_frag_action_to_state, make_upsert_frag_action};

        let make_df = |fields: Vec<i32>, col_indices: Vec<i32>| {
            let mut f = DataFile::new(
                "shared.lance".to_string(),
                fields,
                col_indices,
                ConcreteFileVersion::V2_2,
                NonZero::new(100),
                Some(1),
            );
            f.file_metadata_size_bytes = NonZero::new(128);
            f
        };
        let f_a = Fragment {
            files: vec![make_df(vec![0, 1], vec![0, 1])],
            ..Fragment::new(10).with_physical_rows(50)
        };
        let f_b = Fragment {
            files: vec![make_df(vec![2, 3], vec![1, 0])],
            ..Fragment::new(10).with_physical_rows(50)
        };

        let mut dict_a = LayoutDictBuilder::default();
        let mut dict_b = LayoutDictBuilder::default();
        let (leaf_a, vis_a) =
            encode_frag_base_leaf_ipc(std::slice::from_ref(&f_a), &mut dict_a).unwrap();
        let (leaf_b, vis_b) =
            encode_frag_base_leaf_ipc(std::slice::from_ref(&f_b), &mut dict_b).unwrap();
        assert_eq!(vis_a, 50);
        assert_eq!(vis_b, 50);
        assert_eq!(leaf_a, leaf_b);

        let batch = decode_leaf_ipc_batch(&leaf_a, LeafSchemaKind::FragmentBase).unwrap();
        let resolver_a = LayoutDictResolver::from_proto(&dict_a.build());
        let resolver_b = LayoutDictResolver::from_proto(&dict_b.build());

        let out_a = materialize_frag_base_batch(&batch, &resolver_a).unwrap();
        let out_b = materialize_frag_base_batch(&batch, &resolver_b).unwrap();
        assert_eq!(out_a, vec![f_a.clone()]);
        assert_eq!(out_b, vec![f_b.clone()]);
        assert_ne!(out_a, out_b);

        let mut d_a = LayoutDictBuilder::default();
        let mut d_b = LayoutDictBuilder::default();
        let act_a = make_upsert_frag_action(None, &f_a).unwrap();
        let act_b = make_upsert_frag_action(None, &f_b).unwrap();
        let (dleaf_a, _) = encode_frag_delta_leaf_ipc(&[act_a], Some(&mut d_a)).unwrap();
        let (dleaf_b, _) = encode_frag_delta_leaf_ipc(&[act_b], Some(&mut d_b)).unwrap();
        assert_eq!(dleaf_a, dleaf_b);
        let dbatch = decode_leaf_ipc_batch(&dleaf_a, LeafSchemaKind::FragmentDelta).unwrap();
        let r_a = LayoutDictResolver::from_proto(&d_a.build());
        let r_b = LayoutDictResolver::from_proto(&d_b.build());
        let dec_a = apply_frag_action_to_state(
            None,
            materialize_frag_delta_batch(&dbatch, &r_a, true)
                .unwrap()
                .pop()
                .unwrap(),
        )
        .unwrap()
        .unwrap();
        let dec_b = apply_frag_action_to_state(
            None,
            materialize_frag_delta_batch(&dbatch, &r_b, true)
                .unwrap()
                .pop()
                .unwrap(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(dec_a, f_a);
        assert_eq!(dec_b, f_b);
    }
}
