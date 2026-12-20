// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::{BTreeMap, HashMap};
use std::num::NonZero;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use bytes::Bytes;
use lance_core::datatypes::Schema;
use lance_file::version::ConcreteFileVersion;
use lance_table::format::{
    DataFile, DeletionFile, DeletionFileType, Fragment, IndexMetadata, Manifest, pb,
};
use object_store::path::Path;
use prost::Message;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::store::CountingStore;

pub const PHYSICAL_ROWS_PER_FRAG: usize = 1000;
pub const DELETED_ROWS_WHEN_PRESENT: usize = 10;
pub const INLINE_BYPASS_BYTES: usize = 32 * 1024;
pub const MAX_TXIDX_ENTRIES: usize = 10_000;

/// Exact 56-byte Lance-style data-file path: `data/` (5) + 45 hex/bin chars + `.lance` (6) = 56 bytes.
pub fn path_56(id: u64, salt: u64) -> String {
    let mut bytes = [0u8; 16];
    let mut state = id
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(salt.wrapping_mul(0xD1B5_4A32_D192_ED03));
    for chunk in bytes.chunks_mut(8) {
        state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let n = chunk.len();
        chunk.copy_from_slice(&z.to_le_bytes()[..n]);
    }
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut full = String::with_capacity(56);
    full.push_str("data/");
    for &b in &bytes {
        full.push(HEX[(b >> 4) as usize] as char);
        full.push(HEX[(b & 0xf) as usize] as char);
    }
    let extra =
        (id.wrapping_mul(0x517cc1b727220a95) ^ salt.wrapping_mul(0x9e3779b97f4a7c15)).to_be_bytes();
    for i in 0..13 {
        let b = extra[i % 8] ^ bytes[i];
        let nibble = if i % 2 == 0 { b >> 4 } else { b & 0xf };
        full.push(HEX[nibble as usize] as char);
    }
    full.push_str(".lance");
    debug_assert_eq!(full.len(), 56);
    full
}

pub fn make_schema(num_cols: usize) -> Schema {
    let mut fields = Vec::with_capacity(num_cols);
    for i in 0..num_cols {
        let dt = match i % 4 {
            0 => DataType::Int64,
            1 => DataType::Float64,
            2 => DataType::Utf8,
            _ => DataType::Boolean,
        };
        fields.push(ArrowField::new(format!("c_{i}"), dt, i % 3 == 0));
    }
    let arrow_schema = ArrowSchema::new(fields);
    Schema::try_from(&arrow_schema).expect("valid schema")
}

pub fn make_indices(num_frags: usize, num_cols: usize) -> Vec<IndexMetadata> {
    let mut full_bitmap = RoaringBitmap::new();
    full_bitmap.insert_range(0..num_frags as u32);
    let specs = [
        ("idx_scalar_0", vec![0], 1),
        (
            "idx_scalar_1",
            vec![1.min(num_cols.saturating_sub(1) as i32)],
            1,
        ),
        (
            "idx_vector_0",
            vec![2.min(num_cols.saturating_sub(1) as i32)],
            2,
        ),
        (
            "idx_fts_0",
            vec![3.min(num_cols.saturating_sub(1) as i32)],
            1,
        ),
    ];
    specs
        .into_iter()
        .enumerate()
        .map(|(i, (name, fields, version))| IndexMetadata {
            uuid: Uuid::from_u128(0x1000_0000 + i as u128),
            fields,
            covering_fields: vec![],
            name: name.to_string(),
            dataset_version: 1,
            fragment_bitmap: Some(full_bitmap.clone()),
            index_details: None,
            index_version: version,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: HashMap::new(),
            local_fragment_aliases: BTreeMap::new(),
            minor_version: 0,
        })
        .collect()
}

pub fn make_fragment_shared(
    id: u64,
    field_ids: &Arc<[i32]>,
    col_indices: &Arc<[i32]>,
    num_cols: usize,
) -> Fragment {
    let (file_major_version, file_minor_version) = ConcreteFileVersion::V2_0.to_data_file_numbers();
    let file = DataFile {
        path: path_56(id, 0),
        fields: Arc::clone(field_ids),
        column_indices: Arc::clone(col_indices),
        file_major_version,
        file_minor_version,
        file_size_bytes: NonZero::new(1024 * num_cols.max(1) as u64).into(),
        file_metadata_size_bytes: None,
        base_id: None,
    };
    let deletion_file = if id.is_multiple_of(10) {
        Some(DeletionFile {
            read_version: 1,
            id,
            file_type: DeletionFileType::Bitmap,
            num_deleted_rows: Some(DELETED_ROWS_WHEN_PRESENT),
            path: None,
            inline: None,
            base_id: None,
        })
    } else {
        None
    };
    Fragment {
        id,
        files: vec![file],
        deletion_file,
        row_id_meta: None,
        physical_rows: Some(PHYSICAL_ROWS_PER_FRAG),
        last_updated_at_version_meta: None,
        created_at_version_meta: None,
        overlays: vec![],
        clustering_id: None,
        metadata: HashMap::new(),
    }
}

pub fn make_fragments(num_frags: usize, num_cols: usize) -> Vec<Fragment> {
    let field_ids: Arc<[i32]> = (0..num_cols as i32).collect::<Vec<_>>().into();
    let col_indices: Arc<[i32]> = (0..num_cols as i32).collect::<Vec<_>>().into();
    (0..num_frags as u64)
        .map(|id| make_fragment_shared(id, &field_ids, &col_indices, num_cols))
        .collect()
}

pub fn make_replacement_fragment(id: u64, num_cols: usize, salt: u64) -> Fragment {
    let field_ids: Arc<[i32]> = (0..num_cols as i32).collect::<Vec<_>>().into();
    let col_indices: Arc<[i32]> = (0..num_cols as i32).collect::<Vec<_>>().into();
    let mut frag = make_fragment_shared(id, &field_ids, &col_indices, num_cols);
    frag.files[0].path = path_56(id, salt);
    frag
}

pub fn make_backfill_file(id: u64, new_field_id: i32, salt: u64) -> DataFile {
    DataFile::new(
        path_56(id, salt),
        vec![new_field_id],
        vec![0],
        ConcreteFileVersion::V2_0,
        NonZero::new(4096),
        None,
    )
}

pub fn make_manifest(schema: &Schema, fragments: Vec<Fragment>, version: u64) -> Manifest {
    let mut manifest = Manifest::new(
        schema.clone(),
        Arc::new(fragments),
        lance_table::format::DataStorageFormat::default(),
        HashMap::new(),
    );
    manifest.version = version;
    manifest.config = HashMap::new();
    manifest
}

pub fn encode_manifest_proto(manifest: &Manifest) -> Vec<u8> {
    pb::Manifest::from(manifest).encode_to_vec()
}

pub fn decode_manifest_proto(bytes: &[u8]) -> Manifest {
    let proto = pb::Manifest::decode(bytes).expect("decode manifest proto");
    Manifest::try_from(proto).expect("manifest try_from")
}

/// Rolling transaction receipt index (`_meta/txidx/{uuid}.txidx`), capped at 10,000 entries.
#[derive(Clone, Default)]
pub struct TxIdx {
    pub entries: Vec<(Uuid, u64)>,
}

impl TxIdx {
    pub fn record(&mut self, tx_uuid: Uuid, version: u64) {
        self.entries.push((tx_uuid, version));
        if self.entries.len() > MAX_TXIDX_ENTRIES {
            let drain = self.entries.len() - MAX_TXIDX_ENTRIES;
            self.entries.drain(0..drain);
        }
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(4 + self.entries.len() * 24);
        buf.extend_from_slice(&(self.entries.len() as u32).to_le_bytes());
        for (u, v) in &self.entries {
            buf.extend_from_slice(u.as_bytes());
            buf.extend_from_slice(&v.to_le_bytes());
        }
        buf
    }

    pub async fn put(&self, store: &CountingStore) -> (String, [u8; 32], u64) {
        let raw = self.encode();
        let hash = *blake3::hash(&raw).as_bytes();
        let path_str = format!("_meta/txidx/{}.txidx", Uuid::new_v4());
        let path = Path::from(path_str.as_str());
        let len = raw.len() as u64;
        store
            .put_bytes(&path, Bytes::from(raw))
            .await
            .expect("put txidx");
        (path_str, hash, len)
    }
}

/// Simple binary schema serializer (used by `spill_schema_fast` so we don't depend on internal Field proto details).
pub async fn spill_schema_bin(store: &CountingStore, schema: &Schema) -> (String, [u8; 32], u64) {
    let mut raw = Vec::new();
    let fields: Vec<_> = schema.fields.iter().collect();
    raw.extend_from_slice(&(fields.len() as u32).to_le_bytes());
    for f in fields {
        raw.extend_from_slice(&f.id.to_le_bytes());
        raw.push(if f.nullable { 1 } else { 0 });
        let nb = f.name.as_bytes();
        raw.extend_from_slice(&(nb.len() as u16).to_le_bytes());
        raw.extend_from_slice(nb);
        let dt = f.logical_type.to_string();
        let db = dt.as_bytes();
        raw.extend_from_slice(&(db.len() as u16).to_le_bytes());
        raw.extend_from_slice(db);
    }
    let compressed = zstd::bulk::compress(&raw, 3).expect("zstd schema");
    let hash = *blake3::hash(&compressed).as_bytes();
    let path_str = format!("_meta/schema/{}.schema", hex::encode(hash));
    let len = compressed.len() as u64;
    store
        .put_bytes(&Path::from(path_str.as_str()), Bytes::from(compressed))
        .await
        .expect("put schema");
    (path_str, hash, len)
}
