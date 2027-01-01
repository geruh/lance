// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Raw SST and superblock test fixtures built purely on `14a`..`14e` primitives,
//! allowing `15a` and `15b` reader tests to exercise external SSTs without depending
//! on the production SST writer introduced in `16a`.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::num::NonZero;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
use lance_core::datatypes::Schema as LanceSchema;
use lance_file::version::ConcreteFileVersion;
use lance_io::storage::{Path, Storage};
use prost::Message as ProstMessage;
use roaring::RoaringBitmap;
use uuid::Uuid;

use crate::feature_flags::{CoveringContract, FLAG_MANIFEST_LSM};
use crate::format::manifest_lsm::{
    LsmSuperblockLocation, MANIFEST_LSM_FORMAT_VERSION, ManifestLsmMetadata,
};
use crate::format::{
    DataFile, DataStorageFormat, DeletionFile, DeletionFileType, Fragment, IndexMetadata, Manifest,
    pb,
};

use super::super::arrow_leaf::{
    encode_frag_base_leaf_ipc, encode_frag_delta_leaf_ipc, encode_idx_base_leaf_ipc,
    encode_idx_delta_leaf_ipc,
};
use super::super::codec::{
    LayoutDictBuilder, encode_index_metadata, encode_roaring_bitmap, index_sort_key,
};
use super::super::store::join_relative_path;
use super::{SST_FORMAT_VERSION, SST_MAGIC, SST_TRAILER_LEN, zstd_compress_single_frame};

pub fn append_trailer(
    buf: &mut Vec<u8>,
    dict: (u64, u32),
    dir: (u64, u32),
    filter: (u64, u32),
    leaf_count: u32,
    pack_version: u32,
) {
    buf.extend_from_slice(&dict.0.to_le_bytes());
    buf.extend_from_slice(&dict.1.to_le_bytes());
    buf.extend_from_slice(&dir.0.to_le_bytes());
    buf.extend_from_slice(&dir.1.to_le_bytes());
    buf.extend_from_slice(&filter.0.to_le_bytes());
    buf.extend_from_slice(&filter.1.to_le_bytes());
    buf.extend_from_slice(&leaf_count.to_le_bytes());
    buf.extend_from_slice(&pack_version.to_le_bytes());
    buf.extend_from_slice(&SST_MAGIC);
}

pub fn sample_fragment(id: u64, physical_rows: usize, deleted: Option<usize>) -> Fragment {
    let mut df = DataFile::new(
        format!("{id:08x}.lance"),
        vec![0, 1],
        vec![0, 1],
        ConcreteFileVersion::V2_2,
        NonZero::new(4096),
        None,
    );
    df.file_metadata_size_bytes = NonZero::new(128);
    let deletion_file = deleted.map(|num_deleted_rows| DeletionFile {
        read_version: 1,
        id: id + 1,
        file_type: DeletionFileType::Bitmap,
        num_deleted_rows: Some(num_deleted_rows),
        base_id: None,
        path: None,
        inline: None,
    });
    Fragment {
        id,
        files: vec![df],
        deletion_file,
        physical_rows: Some(physical_rows),
        row_id_meta: None,
        created_at_version_meta: None,
        last_updated_at_version_meta: None,
        overlays: vec![],
        clustering_id: None,
        metadata: HashMap::new(),
    }
}

pub fn sample_index(name: &str, uuid_byte: u8, frag_ids: &[u32]) -> IndexMetadata {
    let mut bm = RoaringBitmap::new();
    for &id in frag_ids {
        bm.insert(id);
    }
    IndexMetadata {
        uuid: Uuid::from_bytes([uuid_byte; 16]),
        name: name.to_string(),
        fields: vec![0],
        dataset_version: 1,
        fragment_bitmap: Some(bm),
        index_details: None,
        index_version: 0,
        created_at: None,
        base_id: None,
        files: None,
        covering_fields: vec![],
        clustering_id: None,
        metadata: HashMap::new(),
        local_fragment_aliases: BTreeMap::new(),
        minor_version: 0,
    }
}

pub async fn write_raw_frag_base_pack(
    store: &Storage,
    base: &Path,
    rel_path: &str,
    pack_index: u32,
    frags: &[Fragment],
    leaf_entries: usize,
) -> (pb::FragmentBasePackRef, Vec<pb::FragmentLeafPointer>) {
    assert!(!frags.is_empty());
    let mut dict_builder = LayoutDictBuilder::default();
    let mut bytes = Vec::new();
    let mut leaves = Vec::new();
    let mut total_visible = 0u64;
    for chunk in frags.chunks(leaf_entries.max(1)) {
        let offset = bytes.len() as u64;
        let (ipc, vis) = encode_frag_base_leaf_ipc(chunk, &mut dict_builder).unwrap();
        bytes.extend_from_slice(&ipc);
        total_visible += vis;
        leaves.push(pb::FragmentLeafPointer {
            pack_index,
            offset,
            length: ipc.len() as u32,
            min_fragment_id: chunk.first().unwrap().id,
            max_fragment_id: chunk.last().unwrap().id,
            leaf_visible_rows: vis,
        });
    }
    let (dict_off, dict_len) = if dict_builder.is_empty() {
        (0u64, 0u32)
    } else {
        let off = bytes.len() as u64;
        let zstd = zstd_compress_single_frame(&dict_builder.build().encode_to_vec()).unwrap();
        let len = zstd.len() as u32;
        bytes.extend_from_slice(&zstd);
        (off, len)
    };
    let footer_size = dict_len + SST_TRAILER_LEN as u32;
    append_trailer(
        &mut bytes,
        (dict_off, dict_len),
        (0, 0),
        (0, 0),
        leaves.len() as u32,
        SST_FORMAT_VERSION,
    );
    let full = join_relative_path(base, rel_path).unwrap();
    store.put(&full, &bytes).await.unwrap();
    let pack_ref = pb::FragmentBasePackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path.to_string(),
            file_size_bytes: bytes.len() as u64,
            base_id: None,
        }),
        min_fragment_id: frags.first().unwrap().id,
        max_fragment_id: frags.last().unwrap().id,
        num_entries: frags.len() as u64,
        visible_rows: total_visible,
        footer_size_bytes: footer_size,
    };
    (pack_ref, leaves)
}

pub async fn write_raw_frag_delta_pack(
    store: &Storage,
    base: &Path,
    rel_path: &str,
    actions: &[pb::FragmentDeltaAction],
    added_fragments: u64,
    leaf_entries: usize,
) -> pb::FragmentDeltaPackRef {
    assert!(!actions.is_empty());
    let mut dict_builder = LayoutDictBuilder::default();
    let mut bytes = Vec::new();
    let mut dir_entries = Vec::new();
    let mut touched = RoaringBitmap::new();
    let mut removed = RoaringBitmap::new();
    let mut total_vis_delta = 0i64;
    for chunk in actions.chunks(leaf_entries.max(1)) {
        let offset = bytes.len() as u64;
        let (ipc, vis_delta) = encode_frag_delta_leaf_ipc(chunk, Some(&mut dict_builder)).unwrap();
        bytes.extend_from_slice(&ipc);
        total_vis_delta += vis_delta;
        for act in chunk {
            touched.insert(act.fragment_id as u32);
            if matches!(
                act.action,
                Some(pb::fragment_delta_action::Action::RemoveFragment(_))
            ) {
                removed.insert(act.fragment_id as u32);
            }
        }
        dir_entries.push(pb::FragmentDeltaLeafEntry {
            offset,
            length: ipc.len() as u32,
            min_fragment_id: chunk.first().unwrap().fragment_id,
            max_fragment_id: chunk.last().unwrap().fragment_id,
            visible_rows_delta: vis_delta,
        });
    }
    let (dict_off, dict_len) = if dict_builder.is_empty() {
        (0u64, 0u32)
    } else {
        let off = bytes.len() as u64;
        let zstd = zstd_compress_single_frame(&dict_builder.build().encode_to_vec()).unwrap();
        let len = zstd.len() as u32;
        bytes.extend_from_slice(&zstd);
        (off, len)
    };
    let removed_bytes = if removed.is_empty() {
        Vec::new()
    } else {
        encode_roaring_bitmap(&removed).unwrap()
    };
    let dir_off = bytes.len() as u64;
    let dir_pb = pb::FragmentDeltaLeafDirectory {
        entries: dir_entries,
        removed_fragment_ids: removed_bytes,
    };
    let dir_zstd = zstd_compress_single_frame(&dir_pb.encode_to_vec()).unwrap();
    let dir_len = dir_zstd.len() as u32;
    bytes.extend_from_slice(&dir_zstd);
    let filter_off = bytes.len() as u64;
    let filter_bytes = encode_roaring_bitmap(&touched).unwrap();
    let filter_len = filter_bytes.len() as u32;
    bytes.extend_from_slice(&filter_bytes);
    let footer_size = dict_len + dir_len + filter_len + SST_TRAILER_LEN as u32;
    append_trailer(
        &mut bytes,
        (dict_off, dict_len),
        (dir_off, dir_len),
        (filter_off, filter_len),
        dir_pb.entries.len() as u32,
        SST_FORMAT_VERSION,
    );
    let full = join_relative_path(base, rel_path).unwrap();
    store.put(&full, &bytes).await.unwrap();
    pb::FragmentDeltaPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path.to_string(),
            file_size_bytes: bytes.len() as u64,
            base_id: None,
        }),
        min_fragment_id: actions.first().unwrap().fragment_id,
        max_fragment_id: actions.last().unwrap().fragment_id,
        num_entries: actions.len() as u64,
        visible_rows_delta: total_vis_delta,
        footer_size_bytes: footer_size,
        added_fragments,
        removed_fragments: removed.len(),
    }
}

pub async fn write_raw_idx_base_pack(
    store: &Storage,
    base: &Path,
    rel_path: &str,
    indices: &[IndexMetadata],
    leaf_entries: usize,
) -> pb::IndexPackRef {
    assert!(!indices.is_empty());
    let mut entries: Vec<(Vec<u8>, Vec<u8>)> = indices
        .iter()
        .map(|idx| {
            let key = index_sort_key(&idx.name, &idx.uuid);
            let val = encode_index_metadata(idx, CoveringContract::Suffix, false).unwrap();
            (key, val)
        })
        .collect();
    entries.sort_by(|a, b| a.0.cmp(&b.0));

    let mut bytes = Vec::new();
    let mut dir_entries = Vec::new();
    for chunk in entries.chunks(leaf_entries.max(1)) {
        let offset = bytes.len() as u64;
        let ipc = encode_idx_base_leaf_ipc(chunk).unwrap();
        bytes.extend_from_slice(&ipc);
        dir_entries.push(pb::IndexLeafEntry {
            offset,
            length: ipc.len() as u32,
            min_key: chunk.first().unwrap().0.clone(),
            max_key: chunk.last().unwrap().0.clone(),
        });
    }
    let dir_off = bytes.len() as u64;
    let dir_pb = pb::IndexLeafDirectory {
        entries: dir_entries,
    };
    let dir_zstd = zstd_compress_single_frame(&dir_pb.encode_to_vec()).unwrap();
    let dir_len = dir_zstd.len() as u32;
    bytes.extend_from_slice(&dir_zstd);
    let footer_size = dir_len + SST_TRAILER_LEN as u32;
    append_trailer(
        &mut bytes,
        (0, 0),
        (dir_off, dir_len),
        (0, 0),
        dir_pb.entries.len() as u32,
        SST_FORMAT_VERSION,
    );
    let full = join_relative_path(base, rel_path).unwrap();
    store.put(&full, &bytes).await.unwrap();
    pb::IndexPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path.to_string(),
            file_size_bytes: bytes.len() as u64,
            base_id: None,
        }),
        min_key: entries.first().unwrap().0.clone(),
        max_key: entries.last().unwrap().0.clone(),
        num_entries: entries.len() as u64,
        footer_size_bytes: footer_size,
    }
}

pub async fn write_raw_idx_delta_pack(
    store: &Storage,
    base: &Path,
    rel_path: &str,
    actions: &[pb::IndexDeltaAction],
) -> pb::IndexPackRef {
    assert!(!actions.is_empty());
    let mut sorted = actions.to_vec();
    sorted.sort_by(|a, b| a.index_key.cmp(&b.index_key));
    let mut bytes = Vec::new();
    let ipc = encode_idx_delta_leaf_ipc(&sorted).unwrap();
    bytes.extend_from_slice(&ipc);
    let dir_pb = pb::IndexLeafDirectory {
        entries: vec![pb::IndexLeafEntry {
            offset: 0,
            length: ipc.len() as u32,
            min_key: sorted.first().unwrap().index_key.clone(),
            max_key: sorted.last().unwrap().index_key.clone(),
        }],
    };
    let dir_off = bytes.len() as u64;
    let dir_zstd = zstd_compress_single_frame(&dir_pb.encode_to_vec()).unwrap();
    let dir_len = dir_zstd.len() as u32;
    bytes.extend_from_slice(&dir_zstd);
    let footer_size = dir_len + SST_TRAILER_LEN as u32;
    append_trailer(
        &mut bytes,
        (0, 0),
        (dir_off, dir_len),
        (0, 0),
        1,
        SST_FORMAT_VERSION,
    );
    let full = join_relative_path(base, rel_path).unwrap();
    store.put(&full, &bytes).await.unwrap();
    pb::IndexPackRef {
        object: Some(pb::RelativeObjectRef {
            relative_path: rel_path.to_string(),
            file_size_bytes: bytes.len() as u64,
            base_id: None,
        }),
        min_key: sorted.first().unwrap().index_key.clone(),
        max_key: sorted.last().unwrap().index_key.clone(),
        num_entries: sorted.len() as u64,
        footer_size_bytes: footer_size,
    }
}

pub async fn write_raw_external_superblock(
    store: &Storage,
    base: &Path,
    rel_path: &str,
    sb: &pb::LsmSuperblock,
) -> pb::RelativeObjectRef {
    let bytes = sb.encode_to_vec();
    let full = join_relative_path(base, rel_path).unwrap();
    store.put(&full, &bytes).await.unwrap();
    pb::RelativeObjectRef {
        relative_path: rel_path.to_string(),
        file_size_bytes: bytes.len() as u64,
        base_id: None,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_lsm_manifest(
    version: u64,
    max_fragment_id: Option<u32>,
    superblock: LsmSuperblockLocation,
    total_fragments: u64,
    total_rows: u64,
    visible_rows: u64,
    total_data_files: u64,
    total_data_file_bytes: u64,
    total_deletion_files: u64,
    fragment_l0_tail: Vec<pb::FragmentL0Entry>,
    index_l0_tail: Vec<pb::IndexL0Entry>,
) -> Manifest {
    let schema = LanceSchema::try_from(&ArrowSchema::new(vec![ArrowField::new(
        "id",
        DataType::Int32,
        false,
    )]))
    .unwrap();
    let mut m = Manifest::new(
        schema,
        Arc::new(vec![]),
        DataStorageFormat::new(ConcreteFileVersion::V2_2),
        HashMap::new(),
    );
    m.version = version;
    m.max_fragment_id = max_fragment_id;
    m.reader_feature_flags = FLAG_MANIFEST_LSM;
    m.writer_feature_flags = FLAG_MANIFEST_LSM;
    m.manifest_lsm = Some(Box::new(ManifestLsmMetadata {
        format_version: MANIFEST_LSM_FORMAT_VERSION,
        total_fragments,
        total_rows,
        visible_rows,
        total_data_files,
        total_data_file_bytes,
        total_deletion_files,
        superblock,
        fragment_l0_tail,
        index_l0_tail,
    }));
    m
}
