// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Object path resolution, nested `base_id` inheritance, and immutable superblock I/O
//! for Manifest LSM manifests.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use prost::Message;
use uuid::Uuid;

use crate::format::manifest_lsm::{
    LSM_SUPERBLOCK_SPEC, MetaObjectKind, decode_strict_envelope_spec, validate_relative_object_ref,
    validate_superblock,
};
use crate::format::{BasePath, Fragment, IndexMetadata, pb};

use super::super::codec::coalesce_frag_actions;

/// Top-level directory under a dataset root holding all Manifest LSM objects.
pub const META_DIR: &str = "_meta";
pub const META_SB_DIR: &str = "_meta/sb";
pub const META_SST_DIR: &str = "_meta/sst";

/// Maximum concurrent object-store reads issued across L0/L1/L2 SSTs on a single operation.
pub const LSM_READ_CONCURRENCY: usize = 32;

/// Resolved dataset root and effective `base_id` for a nested `_meta/` object reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResolvedMetaObject {
    /// Effective `base_id` in the outer `Manifest.base_paths` (`None` = current dataset root).
    pub effective_base_id: Option<u32>,
    /// Normalized relative path under that base root (`_meta/sb/<id>.sb` or `_meta/sst/<id>.sst`).
    pub relative_path: String,
    /// Exact stored file size in bytes.
    pub file_size_bytes: u64,
}

/// Resolve a [`pb::RelativeObjectRef`] using nested `base_id` inheritance:
/// - If `obj.base_id` is `None`, inherit `parent_base_id`.
/// - If `obj.base_id` is `Some(id)`, validate `id` exists in `manifest_base_paths` AND has
///   `is_dataset_root == true` (rejecting non-root entries per spec).
pub fn resolve_nested_ref(
    parent_base_id: Option<u32>,
    obj: &pb::RelativeObjectRef,
    manifest_base_paths: &HashMap<u32, BasePath>,
) -> Result<ResolvedMetaObject> {
    validate_relative_object_ref(obj, None, "RelativeObjectRef")?;
    let effective_base_id = match obj.base_id {
        None => parent_base_id,
        Some(id) => {
            let base = manifest_base_paths.get(&id).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Object '{}' references unknown base_id {id} not in Manifest.base_paths",
                        obj.relative_path
                    ),
                )
            })?;
            if !base.is_dataset_root {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Object '{}' references non-root base_id {id} (is_dataset_root=false)",
                        obj.relative_path
                    ),
                ));
            }
            Some(id)
        }
    };
    Ok(ResolvedMetaObject {
        effective_base_id,
        relative_path: obj.relative_path.clone(),
        file_size_bytes: obj.file_size_bytes,
    })
}

/// Join a slash-delimited relative path (such as `_meta/sst/foo.sst`) onto `base`
/// without percent-encoding `/` separators into a single path segment.
pub fn join_relative_path(base: &Path, relative_path: &str) -> Result<Path> {
    let parsed = Path::parse(relative_path).map_err(|e| {
        Error::invalid_input(format!(
            "Invalid relative metadata path '{relative_path}': {e}"
        ))
    })?;
    let mut out = base.clone();
    out.extend(parsed.parts());
    Ok(out)
}

/// Resolves the authorized [`Storage`] and dataset root [`Path`] for an
/// external `base_id` referenced by a Manifest LSM object.
#[async_trait::async_trait]
pub trait LsmBaseResolver: Send + Sync {
    async fn resolve_base(
        &self,
        base_id: u32,
        base_paths: &HashMap<u32, BasePath>,
    ) -> Result<(Arc<Storage>, Path)>;
}

/// Standalone [`LsmBaseResolver`] backed by a [`lance_io::storage::StorageRegistry`]
/// and [`lance_io::storage::StorageParams`]. Used by standalone tools and
/// `lance-table` tests; runtime callers use `TableStorage` instead so authority
/// and credential checks match data/deletion/index reads.
#[derive(Debug, Default)]
pub struct UriBaseResolver {
    registry: Arc<lance_io::storage::StorageRegistry>,
    params: lance_io::storage::StorageParams,
}

impl UriBaseResolver {
    pub fn new(
        registry: Arc<lance_io::storage::StorageRegistry>,
        params: lance_io::storage::StorageParams,
    ) -> Self {
        Self { registry, params }
    }
}

#[async_trait::async_trait]
impl LsmBaseResolver for UriBaseResolver {
    async fn resolve_base(
        &self,
        base_id: u32,
        base_paths: &HashMap<u32, BasePath>,
    ) -> Result<(Arc<Storage>, Path)> {
        let base = base_paths.get(&base_id).ok_or_else(|| {
            Error::corrupt_file_named(
                "manifest_lsm",
                format!("Unknown base_id {base_id} not in Manifest.base_paths"),
            )
        })?;
        let root = base.extract_path(Arc::clone(&self.registry))?;
        let (store, _) =
            Storage::from_uri_and_params(Arc::clone(&self.registry), &base.path, &self.params)
                .await?;
        Ok((store, root))
    }
}

/// Resolve the full object-store [`Path`] for a [`ResolvedMetaObject`].
pub async fn resolve_object_store_and_path(
    primary_store: &Arc<Storage>,
    primary_base: &Path,
    manifest_base_paths: &HashMap<u32, BasePath>,
    base_resolver: Option<&dyn LsmBaseResolver>,
    resolved: &ResolvedMetaObject,
) -> Result<(Arc<Storage>, Path)> {
    match resolved.effective_base_id {
        None => Ok((
            Arc::clone(primary_store),
            join_relative_path(primary_base, resolved.relative_path.as_str())?,
        )),
        Some(base_id) => {
            let resolver = base_resolver.ok_or_else(|| {
                Error::invalid_input(format!(
                    "Cannot resolve Manifest LSM external base_id {base_id} for '{}' without a base resolver",
                    resolved.relative_path
                ))
            })?;
            let (store, root) = resolver.resolve_base(base_id, manifest_base_paths).await?;
            Ok((
                store,
                join_relative_path(&root, resolved.relative_path.as_str())?,
            ))
        }
    }
}

/// Stamp inherited `parent_base_id` onto any nested `DataFile`, `DataOverlayFile`, or
/// `DeletionFile` whose `base_id` is `None`.
pub fn inherit_fragment_base_id(fragment: &mut Fragment, parent_base_id: Option<u32>) {
    let Some(base_id) = parent_base_id else {
        return;
    };
    for file in fragment.referenced_lance_files_mut() {
        if file.base_id.is_none() {
            file.base_id = Some(base_id);
        }
    }
    if let Some(deletion) = &mut fragment.deletion_file
        && deletion.base_id.is_none()
    {
        deletion.base_id = Some(base_id);
    }
}

/// Stamp inherited `parent_base_id` onto an [`IndexMetadata`] if its `base_id` is `None`.
pub fn inherit_index_base_id(index: &mut IndexMetadata, parent_base_id: Option<u32>) {
    if index.base_id.is_none() {
        index.base_id = parent_base_id;
    }
}

/// Write an external [`pb::LsmSuperblock`] to `_meta/sb/<uuid>.sb`.
/// Prepared immutable external superblock ready to upload to `_meta/sb/<id>.sb`.
pub struct PreparedSuperblock {
    pub bytes: Vec<u8>,
    pub obj_ref: pb::RelativeObjectRef,
    pub superblock: Arc<pb::LsmSuperblock>,
}

impl PreparedSuperblock {
    pub async fn put(
        self,
        object_store: &Storage,
        base_path: &Path,
        cache: Option<&super::super::sst::SstCache>,
    ) -> Result<pb::RelativeObjectRef> {
        let full_path = join_relative_path(base_path, self.obj_ref.relative_path.as_str())?;
        object_store.put(&full_path, &self.bytes).await?;
        if let Some(cache) = cache {
            let key = cache.scope_key(object_store, &full_path);
            cache.insert_superblock(key, self.superblock);
        }
        Ok(self.obj_ref)
    }
}

/// Validate and serialize an external [`pb::LsmSuperblock`] without uploading it yet.
pub fn prepare_superblock(
    superblock: pb::LsmSuperblock,
    manifest_version: u64,
    max_fragment_id: Option<u32>,
) -> Result<PreparedSuperblock> {
    validate_superblock(&superblock, manifest_version, max_fragment_id)?;
    let bytes = superblock.encode_to_vec();
    let file_size_bytes = bytes.len() as u64;
    if file_size_bytes == 0 {
        return Err(Error::invalid_input(
            "External LsmSuperblock must have positive serialized size",
        ));
    }
    let relative_path = format!("{META_SB_DIR}/{}.sb", Uuid::new_v4());
    let obj_ref = pb::RelativeObjectRef {
        relative_path,
        base_id: None,
        file_size_bytes,
    };
    validate_relative_object_ref(&obj_ref, Some(MetaObjectKind::Superblock), "superblock")?;
    Ok(PreparedSuperblock {
        bytes,
        obj_ref,
        superblock: Arc::new(superblock),
    })
}

pub async fn write_superblock(
    object_store: &Storage,
    base_path: &Path,
    superblock: &pb::LsmSuperblock,
    manifest_version: u64,
    max_fragment_id: Option<u32>,
) -> Result<pb::RelativeObjectRef> {
    let prepared = prepare_superblock(superblock.clone(), manifest_version, max_fragment_id)?;
    prepared.put(object_store, base_path, None).await
}

/// Read and strictly decode an external [`pb::LsmSuperblock`] object.
pub async fn read_superblock_bytes(
    object_store: &Storage,
    full_path: &Path,
    expected_size: u64,
) -> Result<pb::LsmSuperblock> {
    let bytes = object_store.read_object(full_path).await?.bytes().await?;
    if bytes.len() as u64 != expected_size {
        return Err(Error::corrupt_file(
            full_path.clone(),
            format!(
                "External superblock size mismatch: got {} bytes, expected {expected_size}",
                bytes.len()
            ),
        ));
    }
    decode_strict_envelope_spec(&bytes, &LSM_SUPERBLOCK_SPEC)
}

/// Loaded Superblock with its effective base ID.
#[derive(Debug, Clone)]
pub struct LoadedSuperblock {
    pub superblock: pb::LsmSuperblock,
    pub effective_base_id: Option<u32>,
}

/// Reachable metadata and external dataset objects discovered from one LSM manifest for GC.
#[derive(Debug, Clone, Default)]
pub struct LsmReachableFiles {
    /// All reachable `_meta/` objects (`sb`, `sst`) keyed by `(effective_base_id, relative_path)`.
    pub meta_objects: HashSet<(Option<u32>, String)>,
    /// All live fragments with nested `base_id` inheritance already resolved.
    pub fragments: Vec<Fragment>,
    /// All live indices with nested `base_id` inheritance already resolved.
    pub indices: Vec<IndexMetadata>,
}

/// Coalesce a chronological list of fragment delta actions into at most one action per `fragment_id`,
/// sorted ascending by `fragment_id`.
pub fn coalesce_action_list(
    actions: Vec<pb::FragmentDeltaAction>,
) -> Result<Vec<pb::FragmentDeltaAction>> {
    let mut by_id: HashMap<u64, pb::FragmentDeltaAction> = HashMap::new();
    for act in actions {
        let fid = act.fragment_id;
        if let Some(prev) = by_id.remove(&fid) {
            by_id.insert(fid, coalesce_frag_actions(prev, act)?);
        } else {
            by_id.insert(fid, act);
        }
    }
    let mut out: Vec<pb::FragmentDeltaAction> = by_id.into_values().collect();
    out.sort_by_key(|a| a.fragment_id);
    Ok(out)
}
