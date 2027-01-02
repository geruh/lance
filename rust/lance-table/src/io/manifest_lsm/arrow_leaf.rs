// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Spec-compliant Arrow IPC Stream (Metadata V5, `CompressionType::ZSTD`) leaf codecs
//! for Manifest LSM packed sorted tables (`fragment_base`, `fragment_delta`, `index_base`,
//! `index_delta`).

use std::io::Cursor;
use std::sync::{Arc, OnceLock};

use arrow_array::builder::{
    BinaryBuilder, ListBuilder, StringBuilder, StructBuilder, UInt32Builder, UInt64Builder,
};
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
use prost::Message;

use crate::format::manifest_lsm::decode_strict_envelope;
use crate::format::{Fragment, pb};

use super::codec::{
    LayoutDictBuilder, LayoutDictResolver, RowIdBounds, fragment_visible_rows, validate_index_key,
};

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
                return Err(super::maintenance_required_error(format!(
                    "{}: decoded compaction buffer budget exceeded (need {bytes} bytes, remaining {cur}, max_decoded_compaction_bytes={} bytes). {advice}",
                    super::MAINTENANCE_REQUIRED_PREFIX,
                    self.limit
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

    pub fn remaining(&self) -> usize {
        self.remaining.load(std::sync::atomic::Ordering::Acquire)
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

fn verify_ipc_wire_framing_and_rows(bytes: &[u8]) -> Result<(usize, usize, u64)> {
    struct IpcMessageInfo {
        header: MessageHeader,
        version: MetadataVersion,
        meta_start: usize,
        meta_len: usize,
        body_len: usize,
        compression: Option<(CompressionType, BodyCompressionMethod)>,
        batch_rows: Option<i64>,
    }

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
            return Ok(IpcMessageInfo {
                header: MessageHeader::NONE,
                version: MetadataVersion::V5,
                meta_start: *pos,
                meta_len: 0,
                body_len: 0,
                compression: None,
                batch_rows: None,
            });
        }
        let meta_start = *pos;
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
        let (compression, batch_rows) = match msg.header_as_record_batch() {
            Some(rb) => (
                rb.compression().map(|c| (c.codec(), c.method())),
                Some(rb.length()),
            ),
            None => (None, None),
        };
        *pos += body_len;
        Ok(IpcMessageInfo {
            header: msg.header_type(),
            version: msg.version(),
            meta_start,
            meta_len,
            body_len,
            compression,
            batch_rows,
        })
    };

    // 1. Schema message (V5, zero body).
    let m1 = read_msg(&mut pos)?;
    if m1.header != MessageHeader::Schema || m1.version != MetadataVersion::V5 || m1.body_len != 0 {
        return Err(corrupt(
            "Arrow IPC leaf must begin with a V5 Schema message",
        ));
    }

    // 2. Single RecordBatch message (V5, ZSTD BUFFER compression).
    let m2 = read_msg(&mut pos)?;
    if m2.header != MessageHeader::RecordBatch || m2.version != MetadataVersion::V5 {
        return Err(corrupt(
            "Arrow IPC leaf must contain exactly one V5 RecordBatch and zero dictionary batches",
        ));
    }
    if m2.compression != Some((CompressionType::ZSTD, BodyCompressionMethod::BUFFER)) {
        return Err(corrupt(
            "Arrow IPC leaf RecordBatch must use ZSTD BUFFER body compression",
        ));
    }
    let rows = m2
        .batch_rows
        .and_then(|n| u64::try_from(n).ok())
        .filter(|&n| n > 0)
        .ok_or_else(|| corrupt("Arrow IPC leaf RecordBatch must be nonempty"))?;

    // 3. EOS marker with zero trailing bytes.
    let m3 = read_msg(&mut pos)?;
    if m3.header != MessageHeader::NONE || pos != bytes.len() {
        return Err(corrupt(
            "Arrow IPC leaf must terminate with EOS and zero trailing bytes",
        ));
    }
    Ok((m1.meta_start, m1.meta_len, rows))
}

fn verify_ipc_wire_framing(bytes: &[u8]) -> Result<()> {
    verify_ipc_wire_framing_and_rows(bytes).map(|_| ())
}

/// Validate an Arrow IPC leaf's wire framing, ZSTD compression header, and exact schema,
/// and return its RecordBatch row count without decompressing any ZSTD body buffers.
pub fn inspect_raw_leaf_ipc_rows(bytes: &[u8], kind: LeafSchemaKind) -> Result<u64> {
    let (schema_start, schema_len, rows) = verify_ipc_wire_framing_and_rows(bytes)?;
    let msg = root_as_message(&bytes[schema_start..schema_start + schema_len]).map_err(|e| {
        Error::corrupt_file_named("manifest_lsm", format!("Invalid Arrow IPC Flatbuffer: {e}"))
    })?;
    let fb_schema = msg.header_as_schema().ok_or_else(|| {
        Error::corrupt_file_named("manifest_lsm", "Arrow IPC leaf missing Schema header")
    })?;
    let actual_schema = arrow_ipc::convert::fb_to_schema(fb_schema);
    let expected = expected_leaf_schema(kind);
    if !schemas_match_strict(&actual_schema, expected.as_ref()) {
        return Err(Error::corrupt_file_named(
            "manifest_lsm",
            format!("Arrow IPC leaf schema mismatch for {kind:?}: got {actual_schema:?}"),
        ));
    }
    Ok(rows)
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
) -> Result<()> {
    if file.path.is_empty() {
        return Err(Error::invalid_input(
            "Manifest LSM DataFile.path must be non-empty",
        ));
    }
    let shape_id = dict.intern_pb(file);
    sb.field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value(&file.path);
    sb.field_builder::<UInt32Builder>(1)
        .unwrap()
        .append_value(shape_id);
    sb.field_builder::<UInt64Builder>(2)
        .unwrap()
        .append_option((file.file_size_bytes > 0).then_some(file.file_size_bytes));
    sb.field_builder::<UInt64Builder>(3).unwrap().append_option(
        (file.file_metadata_size_bytes > 0).then_some(file.file_metadata_size_bytes),
    );
    sb.field_builder::<UInt32Builder>(4)
        .unwrap()
        .append_option(file.base_id);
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
    append_pb_data_file(sb.field_builder::<StructBuilder>(0).unwrap(), df, dict)?;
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
) -> Result<pb::DataFile> {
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
    pb_file.fields = shape.fields.to_vec();
    pb_file.column_indices = shape.column_indices.to_vec();
    pb_file.file_major_version = shape.file_major_version;
    pb_file.file_minor_version = shape.file_minor_version;
    pb_file.file_size_bytes = file_size_bytes;
    pb_file.base_id = base_id;
    pb_file.file_metadata_size_bytes = file_metadata_size_bytes;
    Ok(pb_file)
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
    pb_ov.data_file = Some(decode_file_descriptor(data_files, row, dict)?);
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
        out.push(decode_file_descriptor(values, idx, dict)?);
    }
    Ok(out)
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
/// Returns `(ipc_bytes, leaf_visible_rows, row_id_bounds)`.
pub fn encode_frag_base_leaf_ipc(
    fragments: &[Fragment],
    dict: &mut LayoutDictBuilder,
    uses_stable_row_ids: bool,
) -> Result<(Vec<u8>, u64, RowIdBounds)> {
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
    let mut bounds = if uses_stable_row_ids {
        RowIdBounds::Empty
    } else {
        RowIdBounds::Unknown
    };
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
        bounds = bounds.merge(RowIdBounds::from_fragment(frag, uses_stable_row_ids));

        let mut pb_frag = pb::DataFragment::from(frag);
        let files = std::mem::take(&mut pb_frag.files);
        let overlays = std::mem::take(&mut pb_frag.overlays);
        pb_frag.id = 0;

        frag_ids.append_value(frag.id);
        vis_rows_col.append_value(vis);
        for f in &files {
            append_pb_data_file(files_col.values(), f, dict)?;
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

    Ok((encode_batch_ipc(&batch)?, total_visible, bounds))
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
    pb_frag.files = decode_files_list(files_col, row, dict)?;
    pb_frag.overlays = decode_overlays_list(overlays_col, row, dict)?;

    let frag = Fragment::try_from(pb_frag)?;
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
    if ptr.row_id_bounds.is_some() {
        let claimed = super::codec::RowIdBounds::from_pb(
            ptr.row_id_bounds,
            None,
            "FragmentLeafPointer.row_id_bounds",
        )?;
        let meta_col = batch
            .column(4)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        for row in 0..n {
            let pb_frag = pb::DataFragment::decode(meta_col.value(row)).map_err(|e| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Failed to decode fragment_base.fragment_meta: {e}"),
                )
            })?;
            let actual = match &pb_frag.row_id_sequence {
                Some(pb::data_fragment::RowIdSequence::InlineRowIds(bytes)) => {
                    super::codec::RowIdBounds::from_inline_bytes(bytes)
                }
                Some(pb::data_fragment::RowIdSequence::ColumnRowIds(_)) | None => {
                    super::codec::RowIdBounds::Unknown
                }
            };
            if !claimed.contains_bounds(actual) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "fragment_base leaf row {} actual row_id_bounds {:?} exceeds claimed {:?}",
                        frag_ids.value(row),
                        actual,
                        claimed
                    ),
                ));
            }
        }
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
/// Returns `(ipc_bytes, visible_rows_delta_sum, row_id_bounds)`.
pub fn encode_frag_delta_leaf_ipc(
    actions: &[pb::FragmentDeltaAction],
    mut dict: Option<&mut LayoutDictBuilder>,
    uses_stable_row_ids: bool,
) -> Result<(Vec<u8>, i64, RowIdBounds)> {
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
    let mut bounds = if uses_stable_row_ids {
        RowIdBounds::Empty
    } else {
        RowIdBounds::Unknown
    };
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
        bounds = bounds.merge(RowIdBounds::from_frag_delta_action(
            action,
            uses_stable_row_ids,
        ));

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
                    append_pb_data_file(upsert_files.values(), f, dict_builder)?;
                }
                upsert_files.append(true);
                for ov in &frag.overlays {
                    append_pb_overlay(upsert_overlays.values(), ov, dict_builder)?;
                }
                upsert_overlays.append(true);
            }
            (Some(_), _) => {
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

    Ok((encode_batch_ipc(&batch)?, sum_delta, bounds))
}

fn decode_frag_delta_row(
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
    let mut action: pb::FragmentDeltaAction = decode_strict_envelope(
        action_pbs.value(row),
        &[1, 2, 3, 4, 5],
        "FragmentDeltaAction",
    )?;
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
            }
        }
        Some(pb::fragment_delta_action::Action::ReplaceDeletionFile(_))
        | Some(pb::fragment_delta_action::Action::RemoveFragment(_)) => {
            if !files_null || !overlays_null {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "fragment_delta replace_deletion_file/remove_fragment rows must have null upsert_files and upsert_overlays",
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
pub fn encode_idx_delta_leaf_ipc(actions: &[pb::IndexDeltaAction]) -> Result<Vec<u8>> {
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
    encode_batch_ipc(&batch)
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
            decode_strict_envelope(vals.value(row), &[1, 2, 3], "IndexDeltaAction")?;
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
    use uuid::Uuid;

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
}
