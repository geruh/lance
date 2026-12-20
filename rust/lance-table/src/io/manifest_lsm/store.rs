// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Reader, nested `base_id` resolution, `O(log N)` lookups, and GC reachability
//! for Disaggregated Metadata LSM manifests.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use futures::stream::{self, StreamExt, TryStreamExt};
use lance_core::datatypes::Schema;
use lance_core::{Error, Result};
use lance_file::datatypes::{Fields, FieldsWithMeta};
use lance_io::object_store::ObjectStore;
use object_store::path::Path;
use prost::Message;
use uuid::Uuid;

use crate::feature_flags::CoveringContract;
use crate::format::manifest_lsm::{
    LsmSuperblockLocation, validate_relative_object_ref, validate_superblock,
};
use crate::format::{BasePath, Fragment, IndexMetadata, Manifest, pb};

use super::codec::{
    apply_frag_action_to_state, coalesce_frag_actions, decode_index_metadata_bytes,
    fragment_visible_rows, index_name_key_prefix,
};
use super::order_key::default_order_key;
use super::sst::{
    SstCache, decode_fidx_leaf, decode_frag_base_leaf, decode_frag_delta_leaf,
    decode_idx_base_leaf, decode_idx_delta_leaf, open_sst_reader, read_all_sst_leaf_bytes,
    read_sst_leaf_bytes_cached, verify_content_hash,
};

/// Top-level directory under a dataset root holding all Metadata LSM objects.
pub const META_DIR: &str = "_meta";
pub const META_SB_DIR: &str = "_meta/sb";
pub const META_SST_DIR: &str = "_meta/sst";
pub const META_SCHEMA_DIR: &str = "_meta/schema";
pub const META_TXIDX_DIR: &str = "_meta/txidx";

/// Maximum concurrent object-store reads issued across L0/L1/L2 SSTs on a single operation.
pub(crate) const LSM_READ_CONCURRENCY: usize = 32;

/// Resolved dataset root and effective `base_id` for a nested object reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResolvedMetaObject {
    /// Effective `base_id` in the outer `Manifest.base_paths` (`None` = current dataset root).
    pub effective_base_id: Option<u32>,
    /// Normalized relative path under that base root (e.g. `_meta/sst/fb-...lance`).
    pub relative_path: String,
    /// 32-byte BLAKE3 content hash.
    pub content_hash: [u8; 32],
    /// Exact file size in bytes.
    pub file_size_bytes: u64,
}

/// Resolve a [`pb::RelativeObjectRef`] using nested `base_id` inheritance:
/// - If `obj.base_id` is `None`, inherit `parent_base_id`.
/// - If `obj.base_id` is `Some(id)`, validate `id` exists in `manifest_base_paths` and use `Some(id)`.
pub fn resolve_nested_ref(
    parent_base_id: Option<u32>,
    obj: &pb::RelativeObjectRef,
    manifest_base_paths: &HashMap<u32, BasePath>,
) -> Result<ResolvedMetaObject> {
    validate_relative_object_ref(obj, "RelativeObjectRef")?;
    let effective_base_id = match obj.base_id {
        None => parent_base_id,
        Some(id) => {
            if !manifest_base_paths.contains_key(&id) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Object '{}' references unknown base_id {id} not in Manifest.base_paths",
                        obj.relative_path
                    ),
                ));
            }
            Some(id)
        }
    };
    let content_hash: [u8; 32] = obj.content_hash.as_slice().try_into().map_err(|_| {
        Error::corrupt_file_named("manifest_lsm", "Invalid 32-byte BLAKE3 content_hash")
    })?;
    Ok(ResolvedMetaObject {
        effective_base_id,
        relative_path: obj.relative_path.clone(),
        content_hash,
        file_size_bytes: obj.file_size_bytes,
    })
}

/// Resolve the full object-store [`Path`] for a [`ResolvedMetaObject`].
///
/// For local or same-store bases (`effective_base_id == None` or a base path parseable on
/// `object_store`), returns `(store, full_path)`. External-store bases can be supplied via
/// `base_stores`.
/// Join a slash-delimited relative path (such as `_meta/sst/foo.lance`) onto `base`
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

pub fn resolve_object_store_and_path(
    primary_store: &Arc<ObjectStore>,
    primary_base: &Path,
    manifest_base_paths: &HashMap<u32, BasePath>,
    base_stores: &HashMap<u32, (Arc<ObjectStore>, Path)>,
    resolved: &ResolvedMetaObject,
) -> Result<(Arc<ObjectStore>, Path)> {
    match resolved.effective_base_id {
        None => Ok((
            Arc::clone(primary_store),
            join_relative_path(primary_base, resolved.relative_path.as_str())?,
        )),
        Some(base_id) => {
            if let Some((store, root)) = base_stores.get(&base_id) {
                return Ok((
                    Arc::clone(store),
                    join_relative_path(root, resolved.relative_path.as_str())?,
                ));
            }
            let base = manifest_base_paths.get(&base_id).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Unknown base_id {base_id} while resolving {}",
                        resolved.relative_path
                    ),
                )
            })?;
            let root = Path::parse(&base.path).map_err(|e| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Invalid base path '{}': {e}", base.path),
                )
            })?;
            Ok((
                Arc::clone(primary_store),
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

/// Write an immutable protobuf object under `_meta/` and return its [`pb::RelativeObjectRef`].
pub async fn write_meta_proto<M: Message>(
    object_store: &ObjectStore,
    base_path: &Path,
    subdir: &str,
    ext: &str,
    msg: &M,
) -> Result<pb::RelativeObjectRef> {
    let bytes = msg.encode_to_vec();
    let content_hash = blake3::hash(&bytes).as_bytes().to_vec();
    let file_size_bytes = bytes.len() as u64;
    let relative_path = format!("{subdir}/{}.{ext}", Uuid::new_v4());
    let full_path = join_relative_path(base_path, relative_path.as_str())?;
    object_store.put(&full_path, &bytes).await?;
    Ok(pb::RelativeObjectRef {
        relative_path,
        base_id: None,
        content_hash,
        file_size_bytes,
    })
}

/// Read and BLAKE3-verify an immutable protobuf object under `_meta/`.
pub async fn read_meta_proto<M: Message + Default>(
    object_store: &ObjectStore,
    full_path: &Path,
    expected_hash: &[u8],
) -> Result<M> {
    let bytes = object_store.read_object(full_path).await?.bytes().await?;
    verify_content_hash(&bytes, expected_hash, full_path)?;
    M::decode(bytes).map_err(|e| {
        Error::corrupt_file(
            full_path.clone(),
            format!("Failed to decode Metadata LSM protobuf object: {e}"),
        )
    })
}

/// Write an external [`pb::LsmSuperblock`] to `_meta/sb/{uuid}.sb`.
pub async fn write_superblock(
    object_store: &ObjectStore,
    base_path: &Path,
    superblock: &pb::LsmSuperblock,
) -> Result<pb::RelativeObjectRef> {
    validate_superblock(superblock)?;
    write_meta_proto(object_store, base_path, META_SB_DIR, "sb", superblock).await
}

/// Write an external [`pb::LsmSchemaSnapshot`] to `_meta/schema/{uuid}.pb`.
pub async fn write_schema_snapshot(
    object_store: &ObjectStore,
    base_path: &Path,
    schema: &Schema,
) -> Result<pb::RelativeObjectRef> {
    let fields_with_meta: FieldsWithMeta = schema.into();
    let snap = pb::LsmSchemaSnapshot {
        fields: fields_with_meta.fields.0,
        schema_metadata: schema
            .metadata
            .iter()
            .map(|(k, v)| (k.clone(), v.as_bytes().to_vec()))
            .collect(),
    };
    write_meta_proto(object_store, base_path, META_SCHEMA_DIR, "pb", &snap).await
}

/// Write an immutable [`pb::LsmRecentTxIndex`] to `_meta/txidx/{uuid}.pb`.
pub async fn write_recent_tx_index(
    object_store: &ObjectStore,
    base_path: &Path,
    index: &pb::LsmRecentTxIndex,
) -> Result<pb::RelativeObjectRef> {
    write_meta_proto(object_store, base_path, META_TXIDX_DIR, "pb", index).await
}

/// Loaded Superblock with its effective base ID and optional inline micro-table payload.
#[derive(Debug, Clone)]
pub struct LoadedSuperblock {
    pub superblock: pb::LsmSuperblock,
    pub effective_base_id: Option<u32>,
    pub inline_fragments: Vec<(Vec<u8>, Fragment)>,
    pub inline_indices_pb: Vec<Vec<u8>>,
}

/// Reachable metadata and external dataset objects discovered from one LSM manifest for GC.
#[derive(Debug, Clone, Default)]
pub struct LsmReachableFiles {
    /// All reachable `_meta/` objects (`sb`, `sst`, `schema`, `txidx`) keyed by `(effective_base_id, relative_path)`.
    pub meta_objects: HashSet<(Option<u32>, String)>,
    /// All live fragments with nested `base_id` inheritance already resolved.
    pub fragments: Vec<Fragment>,
    /// All live indices with nested `base_id` inheritance already resolved.
    pub indices: Vec<IndexMetadata>,
}

/// Reader for Disaggregated Metadata LSM manifests with `SstCache` + `LanceCache`.
pub struct LsmManifestReader {
    primary_store: Arc<ObjectStore>,
    primary_base: Path,
    base_stores: HashMap<u32, (Arc<ObjectStore>, Path)>,
    sst_cache: Arc<SstCache>,
}

impl LsmManifestReader {
    /// Create a reader with a fresh 64 MiB [`SstCache`].
    pub fn new(primary_store: Arc<ObjectStore>, primary_base: Path) -> Self {
        Self {
            primary_store,
            primary_base,
            base_stores: HashMap::new(),
            sst_cache: Arc::new(SstCache::default()),
        }
    }

    /// Create a reader sharing an existing [`SstCache`].
    pub fn with_cache(
        primary_store: Arc<ObjectStore>,
        primary_base: Path,
        sst_cache: Arc<SstCache>,
    ) -> Self {
        Self {
            primary_store,
            primary_base,
            base_stores: HashMap::new(),
            sst_cache,
        }
    }

    /// Register an external object store for a `Manifest.base_paths` entry.
    pub fn register_base_store(&mut self, base_id: u32, store: Arc<ObjectStore>, root: Path) {
        self.base_stores.insert(base_id, (store, root));
    }

    /// Access the shared [`SstCache`].
    pub fn cache(&self) -> &Arc<SstCache> {
        &self.sst_cache
    }

    /// Load the authoritative [`Schema`] for an LSM manifest (inline or external `_meta/schema/`).
    pub async fn load_schema(&self, manifest: &Manifest) -> Result<Schema> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(manifest.schema.clone());
        };
        let Some(schema_ref) = &lsm.schema_ref else {
            return Ok(manifest.schema.clone());
        };
        let resolved = resolve_nested_ref(None, schema_ref, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        if let Some(cached) = self
            .sst_cache
            .get_schema(full_path.as_ref(), resolved.content_hash)
        {
            return Ok((*cached).clone());
        }
        let snap: pb::LsmSchemaSnapshot =
            read_meta_proto(&store, &full_path, &resolved.content_hash).await?;
        let schema = Schema::try_from(FieldsWithMeta {
            fields: Fields(snap.fields),
            metadata: snap.schema_metadata,
        })?;
        self.sst_cache.insert_schema(
            full_path.as_ref().to_string(),
            resolved.content_hash,
            Arc::new(schema.clone()),
        );
        Ok(schema)
    }

    /// Load and validate the [`LoadedSuperblock`] for an LSM manifest (0 GETs if inline or cached, 1 GET if cold external).
    pub async fn load_superblock(&self, manifest: &Manifest) -> Result<LoadedSuperblock> {
        let lsm = manifest.manifest_lsm.as_ref().ok_or_else(|| {
            Error::invalid_input("Manifest is not an LSM manifest (missing manifest_lsm)")
        })?;
        match &lsm.superblock {
            LsmSuperblockLocation::Inline(inline) => {
                let sb = inline.superblock.clone().unwrap_or_default();
                validate_superblock(&sb)?;
                let mut frags = Vec::with_capacity(inline.inline_fragments.len());
                for (pb_frag, key) in inline
                    .inline_fragments
                    .iter()
                    .zip(inline.inline_order_keys.iter())
                {
                    frags.push((key.clone(), Fragment::try_from(pb_frag.clone())?));
                }
                Ok(LoadedSuperblock {
                    superblock: sb,
                    effective_base_id: None,
                    inline_fragments: frags,
                    inline_indices_pb: inline.inline_indices_pb.clone(),
                })
            }
            LsmSuperblockLocation::External(sb_ref) => {
                let resolved = resolve_nested_ref(None, sb_ref, &manifest.base_paths)?;
                let (store, full_path) = resolve_object_store_and_path(
                    &self.primary_store,
                    &self.primary_base,
                    &manifest.base_paths,
                    &self.base_stores,
                    &resolved,
                )?;
                if let Some(cached) = self
                    .sst_cache
                    .get_superblock(full_path.as_ref(), resolved.content_hash)
                {
                    return Ok(LoadedSuperblock {
                        superblock: (*cached).clone(),
                        effective_base_id: resolved.effective_base_id,
                        inline_fragments: Vec::new(),
                        inline_indices_pb: Vec::new(),
                    });
                }
                let sb_lock = self
                    .sst_cache
                    .sb_load_lock(full_path.as_ref(), resolved.content_hash);
                let _sb_guard = sb_lock.lock().await;
                if let Some(cached) = self
                    .sst_cache
                    .get_superblock(full_path.as_ref(), resolved.content_hash)
                {
                    return Ok(LoadedSuperblock {
                        superblock: (*cached).clone(),
                        effective_base_id: resolved.effective_base_id,
                        inline_fragments: Vec::new(),
                        inline_indices_pb: Vec::new(),
                    });
                }
                let sb: pb::LsmSuperblock =
                    read_meta_proto(&store, &full_path, &resolved.content_hash).await?;
                validate_superblock(&sb)?;
                self.sst_cache.insert_superblock(
                    full_path.as_ref().to_string(),
                    resolved.content_hash,
                    Arc::new(sb.clone()),
                );
                Ok(LoadedSuperblock {
                    superblock: sb,
                    effective_base_id: resolved.effective_base_id,
                    inline_fragments: Vec::new(),
                    inline_indices_pb: Vec::new(),
                })
            }
        }
    }

    /// Lazy-load the optional [`pb::LsmRecentTxIndex`] referenced from the Superblock.
    pub async fn load_recent_tx_index(
        &self,
        manifest: &Manifest,
        loaded_sb: &LoadedSuperblock,
    ) -> Result<Option<pb::LsmRecentTxIndex>> {
        let Some(tx_ref) = &loaded_sb.superblock.recent_tx_index_ref else {
            return Ok(None);
        };
        let resolved =
            resolve_nested_ref(loaded_sb.effective_base_id, tx_ref, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let idx: pb::LsmRecentTxIndex =
            read_meta_proto(&store, &full_path, &resolved.content_hash).await?;
        Ok(Some(idx))
    }

    /// Read all actions from a single fragment delta SST, resolving nested `base_id` inheritance.
    pub async fn read_all_frag_delta_sst(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
    ) -> Result<Vec<pb::LsmFragDeltaAction>> {
        let obj = sst_ref.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "Delta SstRef missing object")
        })?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let (reader, meta) = open_sst_reader(
            store,
            &full_path,
            resolved.file_size_bytes,
            true,
            Some(&self.sst_cache),
        )
        .await?;
        let pages = read_all_sst_leaf_bytes(&reader).await?;
        let mut actions = Vec::new();
        for page in pages {
            for mut act in decode_frag_delta_leaf(&page, &meta.layout_dict)? {
                stamp_action_base_id(&mut act, resolved.effective_base_id);
                actions.push(act);
            }
        }
        Ok(actions)
    }

    /// Read all fragments from a single L2 fragment base SST with nested `base_id` inheritance.
    pub async fn read_all_frag_base_sst(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
    ) -> Result<Vec<(Vec<u8>, Fragment)>> {
        let obj = sst_ref.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "Base SstRef missing object")
        })?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let (reader, meta) = open_sst_reader(
            store,
            &full_path,
            resolved.file_size_bytes,
            false,
            Some(&self.sst_cache),
        )
        .await?;
        let pages = read_all_sst_leaf_bytes(&reader).await?;
        let mut out = Vec::new();
        for page in pages {
            for (ok, mut frag) in decode_frag_base_leaf(&page, &meta.layout_dict)? {
                inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                out.push((ok, frag));
            }
        }
        Ok(out)
    }

    /// Read all ordered `(order_key, Fragment)` records for a snapshot by merging L2 + L1 + L0.
    pub async fn resolve_all_ordered_fragments(
        &self,
        manifest: &Manifest,
    ) -> Result<Vec<(Vec<u8>, Fragment)>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return manifest
                .fragments
                .iter()
                .map(|f| Ok((default_order_key(f.id)?, f.clone())))
                .collect();
        };
        let loaded_sb = self.load_superblock(manifest).await?;
        let frag_root = loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        // 1. Load base state keyed by frag_id (preserving order_key) concurrently across L2 SSTs.
        let mut by_id: HashMap<u64, (Vec<u8>, Fragment)> = HashMap::new();
        if !loaded_sb.inline_fragments.is_empty() {
            for (ok, frag) in loaded_sb.inline_fragments {
                if by_id.insert(frag.id, (ok, frag)).is_some() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "Duplicate frag_id in inline_fragments",
                    ));
                }
            }
        } else if !frag_root.l2_base.is_empty() {
            let base_futs: Vec<_> = frag_root
                .l2_base
                .iter()
                .map(|sst_ref| {
                    self.read_all_frag_base_sst(manifest, loaded_sb.effective_base_id, sst_ref)
                })
                .collect();
            let base_batches: Vec<Vec<(Vec<u8>, Fragment)>> = stream::iter(base_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            for batch in base_batches {
                for (ok, frag) in batch {
                    if by_id.insert(frag.id, (ok, frag)).is_some() {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            "Duplicate frag_id in L2 base SSTs",
                        ));
                    }
                }
            }
        }

        // 2. Fetch all L1 delta partitions and spilled L0 delta SSTs concurrently while preserving
        //    strict chronological application order (L1 oldest -> newest, then L0 oldest -> newest).
        enum ScanDeltaStep<'a> {
            Inline(&'a [pb::LsmFragDeltaAction]),
            Sst(Option<u32>, &'a pb::SstRef),
        }
        let mut steps = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                steps.push(ScanDeltaStep::Sst(loaded_sb.effective_base_id, part));
            }
        }
        for entry in &lsm.frag_l0_tail {
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    steps.push(ScanDeltaStep::Inline(&delta.frag_actions));
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    steps.push(ScanDeltaStep::Sst(None, sst));
                }
                None => {}
            }
        }

        let delta_futs: Vec<_> = steps
            .into_iter()
            .map(|step| async move {
                match step {
                    ScanDeltaStep::Inline(acts) => Ok(acts.to_vec()),
                    ScanDeltaStep::Sst(base_id, sst) => {
                        self.read_all_frag_delta_sst(manifest, base_id, sst).await
                    }
                }
            })
            .collect();
        let delta_batches: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(delta_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;

        for actions in delta_batches {
            for action in actions {
                let fid = action.frag_id;
                let prev = by_id.remove(&fid);
                if let Some(next) = apply_frag_action_to_state(prev, action)? {
                    by_id.insert(fid, next);
                }
            }
        }

        // 3. Sort live fragments strictly by unsigned lexicographic order_key and reject duplicates.
        let mut ordered: Vec<(Vec<u8>, Fragment)> = by_id.into_values().collect();
        ordered.sort_by(|a, b| a.0.cmp(&b.0));
        for w in ordered.windows(2) {
            if w[0].0 == w[1].0 {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!(
                        "Duplicate order_key between fragments {} and {}",
                        w[0].1.id, w[1].1.id
                    ),
                ));
            }
        }
        Ok(ordered)
    }

    /// Resolve all live [`Fragment`]s in exact scan order.
    pub async fn resolve_all_fragments(&self, manifest: &Manifest) -> Result<Vec<Fragment>> {
        Ok(self
            .resolve_all_ordered_fragments(manifest)
            .await?
            .into_iter()
            .map(|(_, f)| f)
            .collect())
    }

    /// Load the full materialized `fidx` redirect map (`frag_id -> Option<order_key>`) from
    /// both `frag_root.inline_fidx` and all external `frag_root.fidx_ssts`.
    pub async fn load_fidx_map(
        &self,
        manifest: &Manifest,
        loaded_sb: &LoadedSuperblock,
    ) -> Result<BTreeMap<u64, Option<Vec<u8>>>> {
        let mut fidx_map = BTreeMap::new();
        let Some(frag_root) = &loaded_sb.superblock.frag_root else {
            return Ok(fidx_map);
        };
        for entry in &frag_root.inline_fidx {
            fidx_map.insert(entry.frag_id, entry.order_key.clone());
        }
        for sst_ref in &frag_root.fidx_ssts {
            let obj = sst_ref.object.as_ref().ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "fidx SstRef missing object")
            })?;
            let resolved =
                resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
            let (store, full_path) = resolve_object_store_and_path(
                &self.primary_store,
                &self.primary_base,
                &manifest.base_paths,
                &self.base_stores,
                &resolved,
            )?;
            if let Some(cached_map) = self
                .sst_cache
                .get_fidx_map(full_path.as_ref(), resolved.content_hash)
            {
                for (&fid, ok) in cached_map.iter() {
                    fidx_map.insert(fid, ok.clone());
                }
                continue;
            }
            let (reader, _meta) = open_sst_reader(
                store,
                &full_path,
                resolved.file_size_bytes,
                false,
                Some(&self.sst_cache),
            )
            .await?;
            let mut decoded = HashMap::new();
            for page in read_all_sst_leaf_bytes(&reader).await? {
                for fe in decode_fidx_leaf(&page)? {
                    fidx_map.insert(fe.frag_id, fe.order_key.clone());
                    decoded.insert(fe.frag_id, fe.order_key);
                }
            }
            self.sst_cache.insert_fidx_map(
                full_path.as_ref().to_string(),
                resolved.content_hash,
                Arc::new(decoded),
            );
        }
        Ok(fidx_map)
    }

    /// Resolve the current `order_key` for `frag_id` using `fidx` redirects (inline + external SSTs + L0).
    async fn resolve_frag_order_key(
        &self,
        manifest: &Manifest,
        loaded_sb: &LoadedSuperblock,
        frag_id: u64,
    ) -> Result<Vec<u8>> {
        let mut resolved_key: Option<Vec<u8>> = None;
        if let Some(frag_root) = &loaded_sb.superblock.frag_root {
            for entry in &frag_root.inline_fidx {
                if entry.frag_id == frag_id {
                    resolved_key = entry.order_key.clone();
                }
            }
            let fid_key = frag_id.to_be_bytes();
            for sst_ref in &frag_root.fidx_ssts {
                if fid_key.as_slice() < sst_ref.min_order_key.as_slice()
                    || fid_key.as_slice() > sst_ref.max_order_key.as_slice()
                {
                    continue;
                }
                let obj = sst_ref.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "fidx SstRef missing object")
                })?;
                let resolved =
                    resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
                let (store, full_path) = resolve_object_store_and_path(
                    &self.primary_store,
                    &self.primary_base,
                    &manifest.base_paths,
                    &self.base_stores,
                    &resolved,
                )?;
                if let Some(cached_map) = self
                    .sst_cache
                    .get_fidx_map(full_path.as_ref(), resolved.content_hash)
                {
                    if let Some(found) = cached_map.get(&frag_id) {
                        resolved_key = found.clone();
                    }
                    continue;
                }
                let (reader, _meta) = open_sst_reader(
                    store,
                    &full_path,
                    resolved.file_size_bytes,
                    false,
                    Some(&self.sst_cache),
                )
                .await?;
                let mut fidx_map = HashMap::new();
                for page in read_all_sst_leaf_bytes(&reader).await? {
                    for fe in decode_fidx_leaf(&page)? {
                        fidx_map.insert(fe.frag_id, fe.order_key);
                    }
                }
                if let Some(found) = fidx_map.get(&frag_id) {
                    resolved_key = found.clone();
                }
                self.sst_cache.insert_fidx_map(
                    full_path.as_ref().to_string(),
                    resolved.content_hash,
                    Arc::new(fidx_map),
                );
            }
        }
        if let Some(lsm) = &manifest.manifest_lsm {
            for entry in &lsm.frag_l0_tail {
                if let Some(pb::l0_entry::Payload::InlineDelta(delta)) = &entry.payload {
                    for fe in &delta.fidx_updates {
                        if fe.frag_id == frag_id {
                            resolved_key = fe.order_key.clone();
                        }
                    }
                    for act in &delta.frag_actions {
                        if act.frag_id == frag_id {
                            resolved_key = Some(act.order_key.clone());
                        }
                    }
                }
            }
        }
        match resolved_key {
            Some(k) => Ok(k),
            None => default_order_key(frag_id),
        }
    }

    /// Point lookup for one fragment by `frag_id` using `fidx` + GB3 RoaringBitmap filter +
    /// 1-Range-GET cached leaf read.
    pub async fn lookup_fragment(
        &self,
        manifest: &Manifest,
        frag_id: u64,
    ) -> Result<Option<Fragment>> {
        Ok(self
            .lookup_fragment_with_order_key(manifest, frag_id)
            .await?
            .map(|(_, f)| f))
    }

    /// Point lookup for one fragment by `frag_id`, returning both its active `order_key`
    /// and resolved [`Fragment`].
    pub async fn lookup_fragment_with_order_key(
        &self,
        manifest: &Manifest,
        frag_id: u64,
    ) -> Result<Option<(Vec<u8>, Fragment)>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(manifest
                .fragments
                .iter()
                .find(|f| f.id == frag_id)
                .map(|f| (default_order_key(f.id).unwrap_or_default(), f.clone())));
        };
        let loaded_sb = self.load_superblock(manifest).await?;
        let frag_root = loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        // 1. Collect chronological delta actions matching `frag_id` from L1 and L0 concurrently,
        //    skipping delta SSTs whose GB3 RoaringBitmap does not contain `frag_id`.
        let fid32 = u32::try_from(frag_id).ok();

        enum LookupDeltaSource<'a> {
            Inline(&'a [pb::LsmFragDeltaAction]),
            Sst {
                parent_base_id: Option<u32>,
                sst_ref: &'a pb::SstRef,
                label: &'static str,
            },
        }

        let mut sources = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                sources.push(LookupDeltaSource::Sst {
                    parent_base_id: loaded_sb.effective_base_id,
                    sst_ref: part,
                    label: "L1 SstRef missing object",
                });
            }
        }
        for entry in &lsm.frag_l0_tail {
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    sources.push(LookupDeltaSource::Inline(&delta.frag_actions));
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    sources.push(LookupDeltaSource::Sst {
                        parent_base_id: None,
                        sst_ref: sst,
                        label: "Spilled L0 SstRef missing object",
                    });
                }
                None => {}
            }
        }

        let source_futs: Vec<_> = sources
            .into_iter()
            .map(|src| async move {
                let mut matched = Vec::new();
                match src {
                    LookupDeltaSource::Inline(acts) => {
                        for act in acts {
                            if act.frag_id == frag_id {
                                matched.push(act.clone());
                            }
                        }
                    }
                    LookupDeltaSource::Sst {
                        parent_base_id,
                        sst_ref,
                        label,
                    } => {
                        let obj = sst_ref
                            .object
                            .as_ref()
                            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", label))?;
                        let resolved =
                            resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
                        let (store, full_path) = resolve_object_store_and_path(
                            &self.primary_store,
                            &self.primary_base,
                            &manifest.base_paths,
                            &self.base_stores,
                            &resolved,
                        )?;
                        let (reader, meta) = open_sst_reader(
                            store,
                            &full_path,
                            resolved.file_size_bytes,
                            true,
                            Some(&self.sst_cache),
                        )
                        .await?;
                        if let (Some(id32), Some(bm)) = (fid32, &meta.frag_filter)
                            && !bm.contains(id32)
                        {
                            return Ok(matched);
                        }
                        let leaf_futs: Vec<_> = meta
                            .leaf_dir
                            .iter()
                            .filter(|d| frag_id >= d.min_frag_id && frag_id <= d.max_frag_id)
                            .map(|d| {
                                read_sst_leaf_bytes_cached(
                                    &reader,
                                    &meta,
                                    d.row_idx,
                                    Some(&self.sst_cache),
                                )
                            })
                            .collect();
                        let pages: Vec<bytes::Bytes> = stream::iter(leaf_futs)
                            .buffered(LSM_READ_CONCURRENCY)
                            .try_collect()
                            .await?;
                        for page in pages {
                            for mut act in decode_frag_delta_leaf(&page, &meta.layout_dict)? {
                                if act.frag_id == frag_id {
                                    stamp_action_base_id(&mut act, resolved.effective_base_id);
                                    matched.push(act);
                                }
                            }
                        }
                    }
                }
                Ok::<Vec<pb::LsmFragDeltaAction>, Error>(matched)
            })
            .collect();
        let per_source_actions: Vec<Vec<pb::LsmFragDeltaAction>> = stream::iter(source_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;

        let mut actions_for_id: Vec<pb::LsmFragDeltaAction> = Vec::new();
        for batch in per_source_actions {
            actions_for_id.extend(batch);
        }

        // Coalesce deltas chronologically first; if the coalesced action is a fresh Upsert
        // with `prev_visible_rows == None && !prev_had_unknown_rows` or a Remove, we still
        // check base if needed to verify chains on ReplaceDeletion/Remove.
        let coalesced = if actions_for_id.is_empty() {
            None
        } else {
            let mut iter = actions_for_id.into_iter();
            let mut acc = iter.next().expect("non-empty actions_for_id");
            for next in iter {
                acc = coalesce_frag_actions(acc, next)?;
            }
            Some(acc)
        };

        // Fast path: brand-new Upsert created after L2 base needs 0 L2 base GETs!
        if let Some(ref act) = coalesced
            && act.prev_visible_rows.is_none()
            && !act.prev_had_unknown_rows
            && act.prev_deletion_digest.is_none()
        {
            return apply_frag_action_to_state(None, act.clone());
        }

        // 2. Locate base record in inline_fragments or L2 base SST using resolved order_key.
        let mut base_record: Option<(Vec<u8>, Fragment)> = None;
        if !loaded_sb.inline_fragments.is_empty() {
            base_record = loaded_sb
                .inline_fragments
                .into_iter()
                .find(|(_, f)| f.id == frag_id);
        } else if !frag_root.l2_base.is_empty() {
            let order_key = match &coalesced {
                Some(act) => act.order_key.clone(),
                None => {
                    self.resolve_frag_order_key(manifest, &loaded_sb, frag_id)
                        .await?
                }
            };
            let idx = frag_root
                .l2_base
                .partition_point(|s| s.max_order_key.as_slice() < order_key.as_slice());
            if let Some(sst_ref) = frag_root.l2_base.get(idx)
                && order_key.as_slice() >= sst_ref.min_order_key.as_slice()
                && order_key.as_slice() <= sst_ref.max_order_key.as_slice()
            {
                let obj = sst_ref.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "L2 SstRef missing object")
                })?;
                let resolved =
                    resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
                let (store, full_path) = resolve_object_store_and_path(
                    &self.primary_store,
                    &self.primary_base,
                    &manifest.base_paths,
                    &self.base_stores,
                    &resolved,
                )?;
                let (reader, meta) = open_sst_reader(
                    store,
                    &full_path,
                    resolved.file_size_bytes,
                    false,
                    Some(&self.sst_cache),
                )
                .await?;
                let leaf_idx = meta
                    .leaf_dir
                    .partition_point(|e| e.max_order_key.as_slice() < order_key.as_slice());
                if let Some(leaf_entry) = meta.leaf_dir.get(leaf_idx)
                    && order_key.as_slice() >= leaf_entry.min_order_key.as_slice()
                    && order_key.as_slice() <= leaf_entry.max_order_key.as_slice()
                {
                    let page = read_sst_leaf_bytes_cached(
                        &reader,
                        &meta,
                        leaf_entry.row_idx,
                        Some(&self.sst_cache),
                    )
                    .await?;
                    for (ok, mut frag) in decode_frag_base_leaf(&page, &meta.layout_dict)? {
                        if frag.id == frag_id {
                            inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                            base_record = Some((ok, frag));
                            break;
                        }
                    }
                }
            }
        }

        match coalesced {
            Some(act) => apply_frag_action_to_state(base_record, act),
            None => Ok(base_record),
        }
    }

    /// Straddle-free `O(log N)` lookup of the fragment containing `visible_row_offset`.
    ///
    /// Returns `Ok(Some((fragment, local_visible_row_offset)))` or `Ok(None)` if out of bounds.
    ///
    /// Safety invariants:
    /// - If `manifest_lsm.visible_rows` is `None` (any fragment has unknown visible-row count),
    ///   returns an `InvalidInput` error signaling callers to use Lance's exact fallback row-count
    ///   resolution (never returns an approximate offset).
    /// - L1 runs are partitioned along active L2 boundaries so no L1 partition straddles two L2
    ///   SSTs. Any L0 delta (inline or spilled) is routed strictly by exact `order_key` containment
    ///   into its owning partition/leaf, never double-counted across regions.
    pub async fn lookup_fragment_by_row_offset(
        &self,
        manifest: &Manifest,
        target_offset: u64,
    ) -> Result<Option<(Fragment, u64)>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            let mut cursor = 0u64;
            for frag in manifest.fragments.iter() {
                let Some(vis) = fragment_visible_rows(frag)? else {
                    return Err(Error::invalid_input(
                        "Cannot resolve row offset via visible_rows when a fragment has unknown row count",
                    ));
                };
                if target_offset < cursor + vis {
                    return Ok(Some((frag.clone(), target_offset - cursor)));
                }
                cursor += vis;
            }
            return Ok(None);
        };
        let Some(total_visible) = lsm.visible_rows else {
            return Err(Error::invalid_input(
                "LSM manifest has unknown visible_rows; caller must fall back to exact fragment row counting",
            ));
        };
        if target_offset >= total_visible {
            return Ok(None);
        }

        let loaded_sb = self.load_superblock(manifest).await?;
        let frag_root = loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        // Micro-table inline fast path (0 SST GETs).
        if !loaded_sb.inline_fragments.is_empty() && frag_root.l2_base.is_empty() {
            let all = self.resolve_all_ordered_fragments(manifest).await?;
            let mut cursor = 0u64;
            for (_, frag) in all {
                let vis = fragment_visible_rows(&frag)?.ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "Unexpected unknown visible_rows")
                })?;
                if target_offset < cursor + vis {
                    return Ok(Some((frag, target_offset - cursor)));
                }
                cursor += vis;
            }
            return Ok(None);
        }

        // Partition space into disjoint key intervals defined by L2 base SSTs plus any
        // strictly-between/after gaps where brand-new L1/L0 fragments may live:
        //   Region 2*i     : keys strictly before L2[i].min_order_key (and > L2[i-1].max_order_key)
        //   Region 2*i + 1 : L2[i] interval [L2[i].min_order_key, L2[i].max_order_key]
        //   Region 2*M     : keys strictly after L2[M-1].max_order_key
        #[derive(Clone)]
        enum RegionKind {
            Gap {
                lower_excl: Option<Vec<u8>>,
                upper_excl: Option<Vec<u8>>,
            },
            L2Sst(usize),
        }

        let mut regions = Vec::with_capacity(frag_root.l2_base.len() * 2 + 1);
        for i in 0..frag_root.l2_base.len() {
            let lower_excl = if i == 0 {
                None
            } else {
                Some(frag_root.l2_base[i - 1].max_order_key.clone())
            };
            let upper_excl = Some(frag_root.l2_base[i].min_order_key.clone());
            regions.push(RegionKind::Gap {
                lower_excl,
                upper_excl,
            });
            regions.push(RegionKind::L2Sst(i));
        }
        let tail_lower = frag_root.l2_base.last().map(|s| s.max_order_key.clone());
        regions.push(RegionKind::Gap {
            lower_excl: tail_lower,
            upper_excl: None,
        });

        let key_in_region = |key: &[u8], region: &RegionKind| -> bool {
            match region {
                RegionKind::Gap {
                    lower_excl,
                    upper_excl,
                } => {
                    lower_excl.as_ref().is_none_or(|lo| key > lo.as_slice())
                        && upper_excl.as_ref().is_none_or(|hi| key < hi.as_slice())
                }
                RegionKind::L2Sst(i) => {
                    let s = &frag_root.l2_base[*i];
                    key >= s.min_order_key.as_slice() && key <= s.max_order_key.as_slice()
                }
            }
        };

        let range_overlaps_region = |min_k: &[u8], max_k: &[u8], region: &RegionKind| -> bool {
            match region {
                RegionKind::Gap {
                    lower_excl,
                    upper_excl,
                } => {
                    lower_excl.as_ref().is_none_or(|lo| max_k > lo.as_slice())
                        && upper_excl.as_ref().is_none_or(|hi| min_k < hi.as_slice())
                }
                RegionKind::L2Sst(i) => {
                    let s = &frag_root.l2_base[*i];
                    min_k <= s.max_order_key.as_slice() && max_k >= s.min_order_key.as_slice()
                }
            }
        };

        // Route L1 partitions to their unique owning region (defensive guard against straddling).
        let mut l1_parts_by_region: Vec<Vec<(usize, &pb::SstRef)>> =
            vec![Vec::new(); regions.len()];
        let mut chrono_seq = 0usize;
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                let mut matched = Vec::new();
                for (r_idx, region) in regions.iter().enumerate() {
                    if range_overlaps_region(&part.min_order_key, &part.max_order_key, region) {
                        matched.push(r_idx);
                    }
                }
                if matched.len() != 1 {
                    let all = self.resolve_all_ordered_fragments(manifest).await?;
                    let mut cursor = 0u64;
                    for (_, frag) in all {
                        let vis = fragment_visible_rows(&frag)?.ok_or_else(|| {
                            Error::invalid_input("Unknown visible_rows during fallback take")
                        })?;
                        if target_offset < cursor + vis {
                            return Ok(Some((frag, target_offset - cursor)));
                        }
                        cursor += vis;
                    }
                    return Ok(None);
                }
                l1_parts_by_region[matched[0]].push((chrono_seq, part));
                chrono_seq += 1;
            }
        }

        // Open spilled L0 delta SST headers concurrently (0 GETs when SstCache is warm) and route
        // non-straddling delta leaves using their GB1 `visible_rows_delta` without fetching leaves.
        struct OpenedDeltaSst {
            chrono_seq: usize,
            effective_base_id: Option<u32>,
            reader: lance_file::reader::FileReader,
            meta: super::sst::CachedSstMeta,
        }

        let mut l0_inline_by_region: Vec<Vec<(usize, pb::LsmFragDeltaAction)>> =
            vec![Vec::new(); regions.len()];
        let mut spilled_l0_specs: Vec<(usize, &pb::SstRef)> = Vec::new();
        for entry in &lsm.frag_l0_tail {
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.frag_actions {
                        for (r_idx, region) in regions.iter().enumerate() {
                            if key_in_region(&act.order_key, region) {
                                l0_inline_by_region[r_idx].push((chrono_seq, act.clone()));
                                break;
                            }
                        }
                    }
                    chrono_seq += 1;
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    spilled_l0_specs.push((chrono_seq, sst));
                    chrono_seq += 1;
                }
                None => {}
            }
        }

        let open_l0_futs: Vec<_> = spilled_l0_specs
            .into_iter()
            .map(|(cseq, sst)| async move {
                let obj = sst.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "Spilled L0 SstRef missing object")
                })?;
                let resolved = resolve_nested_ref(None, obj, &manifest.base_paths)?;
                let (store, full_path) = resolve_object_store_and_path(
                    &self.primary_store,
                    &self.primary_base,
                    &manifest.base_paths,
                    &self.base_stores,
                    &resolved,
                )?;
                let (reader, meta) = open_sst_reader(
                    store,
                    &full_path,
                    resolved.file_size_bytes,
                    true,
                    Some(&self.sst_cache),
                )
                .await?;
                Ok::<OpenedDeltaSst, Error>(OpenedDeltaSst {
                    chrono_seq: cseq,
                    effective_base_id: resolved.effective_base_id,
                    reader,
                    meta,
                })
            })
            .collect();
        let opened_spilled_l0: Vec<OpenedDeltaSst> = stream::iter(open_l0_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;

        // Partition each spilled L0 delta leaf: non-straddling leaves contribute `visible_rows_delta`
        // directly from GB1 (0 leaf GETs); only boundary-straddling leaves are read concurrently.
        let mut region_l0_spilled_leaves: Vec<Vec<(usize, u32)>> = vec![Vec::new(); regions.len()];
        let mut region_l0_delta_vis = vec![0i128; regions.len()];
        let mut region_boundary_reads: Vec<(usize, u32)> = Vec::new();

        for (sst_i, opened) in opened_spilled_l0.iter().enumerate() {
            for dl in opened.meta.leaf_dir.iter() {
                if dl.has_unknown_visible_rows {
                    return Err(Error::invalid_input(
                        "Spilled L0 delta leaf has unknown visible_rows; fallback required",
                    ));
                }
                let mut matched = Vec::new();
                for (r_idx, region) in regions.iter().enumerate() {
                    if range_overlaps_region(&dl.min_order_key, &dl.max_order_key, region) {
                        matched.push(r_idx);
                    }
                }
                if matched.len() == 1 {
                    region_l0_delta_vis[matched[0]] += i128::from(dl.visible_rows_delta);
                    region_l0_spilled_leaves[matched[0]].push((sst_i, dl.row_idx));
                } else if !matched.is_empty() {
                    region_boundary_reads.push((sst_i, dl.row_idx));
                }
            }
        }

        if !region_boundary_reads.is_empty() {
            let boundary_futs: Vec<_> = region_boundary_reads
                .into_iter()
                .map(|(sst_i, row_idx)| {
                    let opened = &opened_spilled_l0[sst_i];
                    async move {
                        let page = read_sst_leaf_bytes_cached(
                            &opened.reader,
                            &opened.meta,
                            row_idx,
                            Some(&self.sst_cache),
                        )
                        .await?;
                        let mut acts = decode_frag_delta_leaf(&page, &opened.meta.layout_dict)?;
                        for act in &mut acts {
                            stamp_action_base_id(act, opened.effective_base_id);
                        }
                        Ok::<(usize, Vec<pb::LsmFragDeltaAction>), Error>((opened.chrono_seq, acts))
                    }
                })
                .collect();
            let boundary_batches: Vec<(usize, Vec<pb::LsmFragDeltaAction>)> =
                stream::iter(boundary_futs)
                    .buffered(LSM_READ_CONCURRENCY)
                    .try_collect()
                    .await?;
            for (cseq, acts) in boundary_batches {
                for act in acts {
                    for (r_idx, region) in regions.iter().enumerate() {
                        if key_in_region(&act.order_key, region) {
                            l0_inline_by_region[r_idx].push((cseq, act));
                            break;
                        }
                    }
                }
            }
        }

        // Add inline/boundary L0 action deltas to their exact owning region.
        for (r_idx, acts) in l0_inline_by_region.iter().enumerate() {
            for (_, act) in acts {
                let (d, unk) = super::codec::action_visible_rows_delta(act)?;
                if unk {
                    return Err(Error::invalid_input(
                        "L0 delta action has unknown visible_rows; fallback required",
                    ));
                }
                region_l0_delta_vis[r_idx] += i128::from(d);
            }
        }

        // Find the unique region containing `target_offset` in O(num_SSTs) CPU!
        let mut cursor = 0u64;
        for (r_idx, region) in regions.iter().enumerate() {
            let base_vis: i128 = match region {
                RegionKind::Gap { .. } => 0,
                RegionKind::L2Sst(i) => {
                    let sst = &frag_root.l2_base[*i];
                    if sst.has_unknown_visible_rows {
                        return Err(Error::invalid_input(
                            "L2 SST has unknown visible_rows; fallback required",
                        ));
                    }
                    i128::from(sst.visible_rows.unwrap_or(0))
                }
            };
            let mut region_vis = base_vis + region_l0_delta_vis[r_idx];
            for (_, part) in &l1_parts_by_region[r_idx] {
                if part.has_unknown_visible_rows {
                    return Err(Error::invalid_input(
                        "L1 delta SST has unknown visible_rows; fallback required",
                    ));
                }
                region_vis += i128::from(part.visible_rows_delta);
            }
            if region_vis < 0 {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Region {r_idx} computed negative visible_rows ({region_vis})"),
                ));
            }
            let region_vis_u64 = region_vis as u64;
            if target_offset >= cursor + region_vis_u64 {
                cursor += region_vis_u64;
                continue;
            }

            let local_in_region = target_offset - cursor;
            match region {
                RegionKind::Gap { .. } => {
                    // Fetch all L1 partitions + spilled L0 leaves in this gap concurrently.
                    let l1_futs: Vec<_> = l1_parts_by_region[r_idx]
                        .iter()
                        .map(|&(cseq, part)| async move {
                            let acts = self
                                .read_all_frag_delta_sst(
                                    manifest,
                                    loaded_sb.effective_base_id,
                                    part,
                                )
                                .await?;
                            Ok::<(usize, Vec<pb::LsmFragDeltaAction>), Error>((cseq, acts))
                        })
                        .collect();
                    let l1_batches: Vec<(usize, Vec<pb::LsmFragDeltaAction>)> =
                        stream::iter(l1_futs)
                            .buffered(LSM_READ_CONCURRENCY)
                            .try_collect()
                            .await?;
                    let l0_futs: Vec<_> = region_l0_spilled_leaves[r_idx]
                        .iter()
                        .map(|&(sst_i, row_idx)| {
                            let opened = &opened_spilled_l0[sst_i];
                            async move {
                                let page = read_sst_leaf_bytes_cached(
                                    &opened.reader,
                                    &opened.meta,
                                    row_idx,
                                    Some(&self.sst_cache),
                                )
                                .await?;
                                let mut acts =
                                    decode_frag_delta_leaf(&page, &opened.meta.layout_dict)?;
                                for act in &mut acts {
                                    stamp_action_base_id(act, opened.effective_base_id);
                                }
                                Ok::<(usize, Vec<pb::LsmFragDeltaAction>), Error>((
                                    opened.chrono_seq,
                                    acts,
                                ))
                            }
                        })
                        .collect();
                    let l0_batches: Vec<(usize, Vec<pb::LsmFragDeltaAction>)> =
                        stream::iter(l0_futs)
                            .buffered(LSM_READ_CONCURRENCY)
                            .try_collect()
                            .await?;
                    let mut tagged: Vec<(usize, pb::LsmFragDeltaAction)> = Vec::new();
                    for (cseq, acts) in l1_batches.into_iter().chain(l0_batches) {
                        for act in acts {
                            tagged.push((cseq, act));
                        }
                    }
                    tagged.extend(l0_inline_by_region[r_idx].iter().cloned());
                    tagged.sort_by_key(|(cseq, _)| *cseq);

                    let mut by_id: HashMap<u64, (Vec<u8>, Fragment)> = HashMap::new();
                    for (_, act) in tagged {
                        let fid = act.frag_id;
                        let prev = by_id.remove(&fid);
                        if let Some(next) = apply_frag_action_to_state(prev, act)? {
                            by_id.insert(fid, next);
                        }
                    }
                    let mut ordered: Vec<(Vec<u8>, Fragment)> = by_id.into_values().collect();
                    ordered.sort_by(|a, b| a.0.cmp(&b.0));
                    let mut c = 0u64;
                    for (_, frag) in ordered {
                        let vis = fragment_visible_rows(&frag)?.unwrap_or(0);
                        if local_in_region < c + vis {
                            return Ok(Some((frag, local_in_region - c)));
                        }
                        c += vis;
                    }
                    return Ok(None);
                }
                RegionKind::L2Sst(sst_idx) => {
                    let sst_ref = &frag_root.l2_base[*sst_idx];
                    let obj = sst_ref.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "L2 SstRef missing object")
                    })?;
                    let resolved =
                        resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
                    let (store, full_path) = resolve_object_store_and_path(
                        &self.primary_store,
                        &self.primary_base,
                        &manifest.base_paths,
                        &self.base_stores,
                        &resolved,
                    )?;
                    let (reader, meta) = open_sst_reader(
                        store,
                        &full_path,
                        resolved.file_size_bytes,
                        false,
                        Some(&self.sst_cache),
                    )
                    .await?;

                    // Fast path: 0 overlapping L1/L0 deltas -> binary search GB2 directly (1.00 rGET)!
                    if l1_parts_by_region[r_idx].is_empty()
                        && l0_inline_by_region[r_idx].is_empty()
                        && region_l0_spilled_leaves[r_idx].is_empty()
                    {
                        let leaf_pos = meta.leaf_dir.partition_point(|e| {
                            e.visible_rows_prefix_sum + e.leaf_visible_rows <= local_in_region
                        });
                        let leaf_entry = meta.leaf_dir.get(leaf_pos).ok_or_else(|| {
                            Error::corrupt_file_named(
                                "manifest_lsm",
                                "L2 SST LeafDirectory offset out of bounds",
                            )
                        })?;
                        let page = read_sst_leaf_bytes_cached(
                            &reader,
                            &meta,
                            leaf_entry.row_idx,
                            Some(&self.sst_cache),
                        )
                        .await?;
                        let mut c = leaf_entry.visible_rows_prefix_sum;
                        for (_, mut frag) in decode_frag_base_leaf(&page, &meta.layout_dict)? {
                            let vis = fragment_visible_rows(&frag)?.unwrap_or(0);
                            if local_in_region < c + vis {
                                inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                                return Ok(Some((frag, local_in_region - c)));
                            }
                            c += vis;
                        }
                        return Ok(None);
                    }

                    // Delta-overlaid L2 SST: open overlapping L1 delta SST headers concurrently,
                    // then prune delta leaves against L2 leaf boundaries using GB1 `visible_rows_delta`
                    // so aligned delta leaves (e.g. giant 100K scatter delete) need 0 non-target GETs!
                    let open_l1_futs: Vec<_> = l1_parts_by_region[r_idx]
                        .iter()
                        .map(|&(cseq, part)| async move {
                            let pobj = part.object.as_ref().ok_or_else(|| {
                                Error::corrupt_file_named(
                                    "manifest_lsm",
                                    "L1 SstRef missing object",
                                )
                            })?;
                            let pres = resolve_nested_ref(
                                loaded_sb.effective_base_id,
                                pobj,
                                &manifest.base_paths,
                            )?;
                            let (pstore, ppath) = resolve_object_store_and_path(
                                &self.primary_store,
                                &self.primary_base,
                                &manifest.base_paths,
                                &self.base_stores,
                                &pres,
                            )?;
                            let (preader, pmeta) = open_sst_reader(
                                pstore,
                                &ppath,
                                pres.file_size_bytes,
                                true,
                                Some(&self.sst_cache),
                            )
                            .await?;
                            Ok::<OpenedDeltaSst, Error>(OpenedDeltaSst {
                                chrono_seq: cseq,
                                effective_base_id: pres.effective_base_id,
                                reader: preader,
                                meta: pmeta,
                            })
                        })
                        .collect();
                    let opened_l1: Vec<OpenedDeltaSst> = stream::iter(open_l1_futs)
                        .buffered(LSM_READ_CONCURRENCY)
                        .try_collect()
                        .await?;

                    // Sub-intervals of this L2 SST:
                    //   sub 2*i     = gap strictly before L2 leaf i
                    //   sub 2*i + 1 = L2 leaf i [leaf[i].min_order_key, leaf[i].max_order_key]
                    //   sub 2*N     = gap strictly after last L2 leaf
                    let num_leaves = meta.leaf_dir.len();
                    let num_subs = num_leaves * 2 + 1;
                    let sub_for_key = |k: &[u8]| -> usize {
                        let pos = meta
                            .leaf_dir
                            .partition_point(|e| e.max_order_key.as_slice() < k);
                        if pos < num_leaves && k >= meta.leaf_dir[pos].min_order_key.as_slice() {
                            pos * 2 + 1
                        } else {
                            pos * 2
                        }
                    };

                    // Identify source delta leaves: `(is_l1, sst_vec_idx, row_idx)`.
                    let mut sub_delta_vis = vec![0i128; num_subs];
                    let mut sub_unfetched_leaves: Vec<Vec<(bool, usize, u32)>> =
                        vec![Vec::new(); num_subs];
                    let mut sub_fetched_actions: Vec<Vec<(usize, pb::LsmFragDeltaAction)>> =
                        vec![Vec::new(); num_subs];
                    let mut straddling_reads: Vec<(bool, usize, u32)> = Vec::new();

                    // Route inline/boundary L0 actions directly to their sub-interval.
                    for (cseq, act) in &l0_inline_by_region[r_idx] {
                        let sid = sub_for_key(&act.order_key);
                        let (d, unk) = super::codec::action_visible_rows_delta(act)?;
                        if unk {
                            return Err(Error::invalid_input(
                                "L0 delta action has unknown visible_rows; fallback required",
                            ));
                        }
                        sub_delta_vis[sid] += i128::from(d);
                        sub_fetched_actions[sid].push((*cseq, act.clone()));
                    }

                    // Route L1 delta leaves via GB1 boundaries.
                    for (l1_i, opened) in opened_l1.iter().enumerate() {
                        for dl in opened.meta.leaf_dir.iter() {
                            if dl.has_unknown_visible_rows {
                                return Err(Error::invalid_input(
                                    "L1 delta leaf has unknown visible_rows; fallback required",
                                ));
                            }
                            let s_lo = sub_for_key(&dl.min_order_key);
                            let s_hi = sub_for_key(&dl.max_order_key);
                            if s_lo == s_hi {
                                sub_delta_vis[s_lo] += i128::from(dl.visible_rows_delta);
                                sub_unfetched_leaves[s_lo].push((true, l1_i, dl.row_idx));
                            } else {
                                straddling_reads.push((true, l1_i, dl.row_idx));
                            }
                        }
                    }

                    // Route non-region-straddling spilled L0 leaves via GB1 boundaries.
                    for &(l0_i, row_idx) in &region_l0_spilled_leaves[r_idx] {
                        let dl = &opened_spilled_l0[l0_i].meta.leaf_dir[row_idx as usize];
                        let s_lo = sub_for_key(&dl.min_order_key);
                        let s_hi = sub_for_key(&dl.max_order_key);
                        if s_lo == s_hi {
                            sub_delta_vis[s_lo] += i128::from(dl.visible_rows_delta);
                            sub_unfetched_leaves[s_lo].push((false, l0_i, row_idx));
                        } else {
                            straddling_reads.push((false, l0_i, row_idx));
                        }
                    }

                    // Fetch any leaf-boundary-straddling delta leaves concurrently in 1 parallel RTT.
                    if !straddling_reads.is_empty() {
                        let straddle_futs: Vec<_> = straddling_reads
                            .into_iter()
                            .map(|(is_l1, idx, row_idx)| {
                                let opened = if is_l1 {
                                    &opened_l1[idx]
                                } else {
                                    &opened_spilled_l0[idx]
                                };
                                async move {
                                    let page = read_sst_leaf_bytes_cached(
                                        &opened.reader,
                                        &opened.meta,
                                        row_idx,
                                        Some(&self.sst_cache),
                                    )
                                    .await?;
                                    let mut acts =
                                        decode_frag_delta_leaf(&page, &opened.meta.layout_dict)?;
                                    for act in &mut acts {
                                        stamp_action_base_id(act, opened.effective_base_id);
                                    }
                                    Ok::<(usize, Vec<pb::LsmFragDeltaAction>), Error>((
                                        opened.chrono_seq,
                                        acts,
                                    ))
                                }
                            })
                            .collect();
                        let straddle_batches: Vec<(usize, Vec<pb::LsmFragDeltaAction>)> =
                            stream::iter(straddle_futs)
                                .buffered(LSM_READ_CONCURRENCY)
                                .try_collect()
                                .await?;
                        for (cseq, acts) in straddle_batches {
                            for act in acts {
                                let sid = sub_for_key(&act.order_key);
                                let (d, unk) = super::codec::action_visible_rows_delta(&act)?;
                                if unk {
                                    return Err(Error::invalid_input(
                                        "Delta action has unknown visible_rows; fallback required",
                                    ));
                                }
                                sub_delta_vis[sid] += i128::from(d);
                                sub_fetched_actions[sid].push((cseq, act));
                            }
                        }
                    }

                    // Locate the unique sub-interval containing `local_in_region`!
                    let mut c = 0u64;
                    for sid in 0..num_subs {
                        let base_sub_vis = if sid % 2 == 1 {
                            i128::from(meta.leaf_dir[sid / 2].leaf_visible_rows)
                        } else {
                            0
                        };
                        let eff_sub_vis = (base_sub_vis + sub_delta_vis[sid]).max(0) as u64;
                        if local_in_region >= c + eff_sub_vis {
                            c += eff_sub_vis;
                            continue;
                        }

                        // Fetch ONLY this single target L2 leaf (if odd sid) + its unfetched delta
                        // leaves concurrently in 1 parallel RTT!
                        let target_delta_futs: Vec<_> = sub_unfetched_leaves[sid]
                            .iter()
                            .map(|&(is_l1, idx, row_idx)| {
                                let opened = if is_l1 {
                                    &opened_l1[idx]
                                } else {
                                    &opened_spilled_l0[idx]
                                };
                                async move {
                                    let page = read_sst_leaf_bytes_cached(
                                        &opened.reader,
                                        &opened.meta,
                                        row_idx,
                                        Some(&self.sst_cache),
                                    )
                                    .await?;
                                    let mut acts =
                                        decode_frag_delta_leaf(&page, &opened.meta.layout_dict)?;
                                    for act in &mut acts {
                                        stamp_action_base_id(act, opened.effective_base_id);
                                    }
                                    Ok::<(usize, Vec<pb::LsmFragDeltaAction>), Error>((
                                        opened.chrono_seq,
                                        acts,
                                    ))
                                }
                            })
                            .collect();
                        let delta_fetch_fut = stream::iter(target_delta_futs)
                            .buffered(LSM_READ_CONCURRENCY)
                            .try_collect::<Vec<_>>();

                        let mut by_id: HashMap<u64, (Vec<u8>, Fragment)> = HashMap::new();
                        let delta_batches = if sid % 2 == 1 {
                            let leaf_row = meta.leaf_dir[sid / 2].row_idx;
                            let (page, batches) = tokio::try_join!(
                                read_sst_leaf_bytes_cached(
                                    &reader,
                                    &meta,
                                    leaf_row,
                                    Some(&self.sst_cache)
                                ),
                                delta_fetch_fut
                            )?;
                            for (ok, mut frag) in decode_frag_base_leaf(&page, &meta.layout_dict)? {
                                inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                                by_id.insert(frag.id, (ok, frag));
                            }
                            batches
                        } else {
                            delta_fetch_fut.await?
                        };

                        let mut tagged: Vec<(usize, pb::LsmFragDeltaAction)> =
                            std::mem::take(&mut sub_fetched_actions[sid]);
                        for (cseq, acts) in delta_batches {
                            for act in acts {
                                tagged.push((cseq, act));
                            }
                        }
                        tagged.sort_by_key(|(cseq, _)| *cseq);

                        for (_, act) in tagged {
                            let fid = act.frag_id;
                            let prev = by_id.remove(&fid);
                            if let Some(next) = apply_frag_action_to_state(prev, act)? {
                                by_id.insert(fid, next);
                            }
                        }

                        let mut ordered: Vec<(Vec<u8>, Fragment)> = by_id.into_values().collect();
                        ordered.sort_by(|a, b| a.0.cmp(&b.0));
                        for (_, frag) in ordered {
                            let vis = fragment_visible_rows(&frag)?.unwrap_or(0);
                            if local_in_region < c + vis {
                                return Ok(Some((frag, local_in_region - c)));
                            }
                            c += vis;
                        }
                        return Ok(None);
                    }
                    return Ok(None);
                }
            }
        }
        Ok(None)
    }

    /// Resolve all live [`IndexMetadata`] entries from the `idx` domain (0 `frag` GETs).
    pub async fn resolve_all_indices(&self, manifest: &Manifest) -> Result<Vec<IndexMetadata>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(Vec::new());
        };
        let contract = CoveringContract::of(manifest);
        let loaded_sb = self.load_superblock(manifest).await?;
        let idx_root = loaded_sb
            .superblock
            .idx_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let mut by_key: BTreeMap<Vec<u8>, IndexMetadata> = BTreeMap::new();
        for pb_bytes in &loaded_sb.inline_indices_pb {
            let mut idx = decode_index_metadata_bytes(pb_bytes, contract)?;
            inherit_index_base_id(&mut idx, loaded_sb.effective_base_id);
            let key = super::codec::index_sort_key(&idx.name, &idx.uuid);
            by_key.insert(key, idx);
        }

        for sst_ref in &idx_root.l2_base {
            let obj = sst_ref.object.as_ref().ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "Index L2 SstRef missing object")
            })?;
            let resolved =
                resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
            let (store, full_path) = resolve_object_store_and_path(
                &self.primary_store,
                &self.primary_base,
                &manifest.base_paths,
                &self.base_stores,
                &resolved,
            )?;
            let (reader, _) = open_sst_reader(
                store,
                &full_path,
                resolved.file_size_bytes,
                false,
                Some(&self.sst_cache),
            )
            .await?;
            for page in read_all_sst_leaf_bytes(&reader).await? {
                for (key, pb_bytes) in decode_idx_base_leaf(&page)? {
                    let mut idx = decode_index_metadata_bytes(&pb_bytes, contract)?;
                    inherit_index_base_id(&mut idx, resolved.effective_base_id);
                    by_key.insert(key, idx);
                }
            }
        }

        for run in &idx_root.l1_runs {
            for part in &run.partitions {
                self.apply_idx_delta_sst_into(
                    manifest,
                    loaded_sb.effective_base_id,
                    part,
                    contract,
                    None,
                    &mut by_key,
                )
                .await?;
            }
        }

        for entry in &lsm.idx_l0_tail {
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    apply_idx_actions_into(&delta.idx_actions, contract, None, None, &mut by_key)?;
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    self.apply_idx_delta_sst_into(manifest, None, sst, contract, None, &mut by_key)
                        .await?;
                }
                None => {}
            }
        }

        Ok(by_key.into_values().collect())
    }

    /// Look up all segments for a single logical index `index_name` (0 `frag` GETs, prefix-pruned).
    pub async fn lookup_indices_by_name(
        &self,
        manifest: &Manifest,
        index_name: &str,
    ) -> Result<Vec<IndexMetadata>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(Vec::new());
        };
        let contract = CoveringContract::of(manifest);
        let prefix = index_name_key_prefix(index_name);
        let loaded_sb = self.load_superblock(manifest).await?;
        let idx_root = loaded_sb
            .superblock
            .idx_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let mut by_key: BTreeMap<Vec<u8>, IndexMetadata> = BTreeMap::new();
        for pb_bytes in &loaded_sb.inline_indices_pb {
            let mut idx = decode_index_metadata_bytes(pb_bytes, contract)?;
            if idx.name == index_name {
                inherit_index_base_id(&mut idx, loaded_sb.effective_base_id);
                let key = super::codec::index_sort_key(&idx.name, &idx.uuid);
                by_key.insert(key, idx);
            }
        }

        for sst_ref in &idx_root.l2_base {
            if !key_range_overlaps_prefix(&sst_ref.min_order_key, &sst_ref.max_order_key, &prefix) {
                continue;
            }
            let obj = sst_ref.object.as_ref().ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "Index L2 SstRef missing object")
            })?;
            let resolved =
                resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
            let (store, full_path) = resolve_object_store_and_path(
                &self.primary_store,
                &self.primary_base,
                &manifest.base_paths,
                &self.base_stores,
                &resolved,
            )?;
            let (reader, meta) = open_sst_reader(
                store,
                &full_path,
                resolved.file_size_bytes,
                false,
                Some(&self.sst_cache),
            )
            .await?;
            for leaf in meta.leaf_dir.iter() {
                if !key_range_overlaps_prefix(&leaf.min_order_key, &leaf.max_order_key, &prefix) {
                    continue;
                }
                let page =
                    read_sst_leaf_bytes_cached(&reader, &meta, leaf.row_idx, Some(&self.sst_cache))
                        .await?;
                for (key, pb_bytes) in decode_idx_base_leaf(&page)? {
                    if key.starts_with(&prefix) {
                        let mut idx = decode_index_metadata_bytes(&pb_bytes, contract)?;
                        inherit_index_base_id(&mut idx, resolved.effective_base_id);
                        by_key.insert(key, idx);
                    }
                }
            }
        }

        for run in &idx_root.l1_runs {
            for part in &run.partitions {
                if !key_range_overlaps_prefix(&part.min_order_key, &part.max_order_key, &prefix) {
                    continue;
                }
                self.apply_idx_delta_sst_into(
                    manifest,
                    loaded_sb.effective_base_id,
                    part,
                    contract,
                    Some(&prefix),
                    &mut by_key,
                )
                .await?;
            }
        }

        for entry in &lsm.idx_l0_tail {
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    apply_idx_actions_into(
                        &delta.idx_actions,
                        contract,
                        None,
                        Some(&prefix),
                        &mut by_key,
                    )?;
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst))
                    if key_range_overlaps_prefix(
                        &sst.min_order_key,
                        &sst.max_order_key,
                        &prefix,
                    ) =>
                {
                    self.apply_idx_delta_sst_into(
                        manifest,
                        None,
                        sst,
                        contract,
                        Some(&prefix),
                        &mut by_key,
                    )
                    .await?;
                }
                Some(pb::l0_entry::Payload::SpilledSst(_)) | None => {}
            }
        }

        Ok(by_key.into_values().collect())
    }

    /// Read all index delta actions from an immutable index delta SSTable.
    pub async fn read_all_idx_delta_sst(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
    ) -> Result<Vec<pb::LsmIdxDeltaAction>> {
        let obj = sst_ref.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "Index delta SstRef missing object")
        })?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let (reader, _meta) = open_sst_reader(
            store,
            &full_path,
            resolved.file_size_bytes,
            false,
            Some(&self.sst_cache),
        )
        .await?;
        let mut actions = Vec::new();
        for page in read_all_sst_leaf_bytes(&reader).await? {
            actions.extend(decode_idx_delta_leaf(&page)?);
        }
        Ok(actions)
    }

    async fn apply_idx_delta_sst_into(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
        contract: CoveringContract,
        prefix_filter: Option<&[u8]>,
        by_key: &mut BTreeMap<Vec<u8>, IndexMetadata>,
    ) -> Result<()> {
        let obj = sst_ref.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "Index delta SstRef missing object")
        })?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let (reader, meta) = open_sst_reader(
            store,
            &full_path,
            resolved.file_size_bytes,
            false,
            Some(&self.sst_cache),
        )
        .await?;
        for leaf in meta.leaf_dir.iter() {
            if let Some(prefix) = prefix_filter
                && !key_range_overlaps_prefix(&leaf.min_order_key, &leaf.max_order_key, prefix)
            {
                continue;
            }
            let page =
                read_sst_leaf_bytes_cached(&reader, &meta, leaf.row_idx, Some(&self.sst_cache))
                    .await?;
            let actions = decode_idx_delta_leaf(&page)?;
            apply_idx_actions_into(
                &actions,
                contract,
                resolved.effective_base_id,
                prefix_filter,
                by_key,
            )?;
        }
        Ok(())
    }

    /// Collect all reachable `_meta/` objects (by `(effective_base_id, relative_path)`) plus
    /// all live [`Fragment`]s and [`IndexMetadata`] for multi-branch/tag/shallow-clone GC.
    pub async fn collect_reachable_files(&self, manifest: &Manifest) -> Result<LsmReachableFiles> {
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(LsmReachableFiles::default());
        };
        let mut out = LsmReachableFiles::default();

        if let Some(schema_ref) = &lsm.schema_ref {
            let r = resolve_nested_ref(None, schema_ref, &manifest.base_paths)?;
            out.meta_objects
                .insert((r.effective_base_id, r.relative_path));
        }

        if let LsmSuperblockLocation::External(sb_ref) = &lsm.superblock {
            let r = resolve_nested_ref(None, sb_ref, &manifest.base_paths)?;
            out.meta_objects
                .insert((r.effective_base_id, r.relative_path));
        }

        let loaded_sb = self.load_superblock(manifest).await?;
        let sb_base = loaded_sb.effective_base_id;
        if let Some(tx_ref) = &loaded_sb.superblock.recent_tx_index_ref {
            let r = resolve_nested_ref(sb_base, tx_ref, &manifest.base_paths)?;
            out.meta_objects
                .insert((r.effective_base_id, r.relative_path));
        }

        let record_sst = |meta_objects: &mut HashSet<(Option<u32>, String)>,
                          parent_base: Option<u32>,
                          sst: &pb::SstRef|
         -> Result<()> {
            if let Some(obj) = &sst.object {
                let r = resolve_nested_ref(parent_base, obj, &manifest.base_paths)?;
                meta_objects.insert((r.effective_base_id, r.relative_path));
            }
            Ok(())
        };

        if let Some(frag_root) = &loaded_sb.superblock.frag_root {
            for sst in &frag_root.l2_base {
                record_sst(&mut out.meta_objects, sb_base, sst)?;
            }
            for run in &frag_root.l1_runs {
                for sst in &run.partitions {
                    record_sst(&mut out.meta_objects, sb_base, sst)?;
                }
            }
            for sst in &frag_root.fidx_ssts {
                record_sst(&mut out.meta_objects, sb_base, sst)?;
            }
        }
        if let Some(idx_root) = &loaded_sb.superblock.idx_root {
            for sst in &idx_root.l2_base {
                record_sst(&mut out.meta_objects, sb_base, sst)?;
            }
            for run in &idx_root.l1_runs {
                for sst in &run.partitions {
                    record_sst(&mut out.meta_objects, sb_base, sst)?;
                }
            }
        }
        for entry in lsm.frag_l0_tail.iter().chain(lsm.idx_l0_tail.iter()) {
            if let Some(pb::l0_entry::Payload::SpilledSst(sst)) = &entry.payload {
                record_sst(&mut out.meta_objects, None, sst)?;
            }
        }

        // Also parse retained SSTs to return all live fragments and indices so GC protects
        // `data/`, `_deletions/`, `_indices/`, overlays, FRI row maps, and managed blobs.
        out.fragments = self.resolve_all_fragments(manifest).await?;
        out.indices = self.resolve_all_indices(manifest).await?;
        Ok(out)
    }
}

fn stamp_action_base_id(action: &mut pb::LsmFragDeltaAction, base_id: Option<u32>) {
    let Some(base_id) = base_id else {
        return;
    };
    match &mut action.action {
        Some(pb::lsm_frag_delta_action::Action::UpsertFragment(frag)) => {
            for file in &mut frag.files {
                if file.base_id.is_none() {
                    file.base_id = Some(base_id);
                }
            }
            for ov in &mut frag.overlays {
                if let Some(df) = &mut ov.data_file
                    && df.base_id.is_none()
                {
                    df.base_id = Some(base_id);
                }
            }
            if let Some(del) = &mut frag.deletion_file
                && del.base_id.is_none()
            {
                del.base_id = Some(base_id);
            }
        }
        Some(pb::lsm_frag_delta_action::Action::ReplaceDeletionFile(rep)) => {
            if let Some(del) = &mut rep.deletion_file
                && del.base_id.is_none()
            {
                del.base_id = Some(base_id);
            }
        }
        _ => {}
    }
}

fn apply_idx_actions_into(
    actions: &[pb::LsmIdxDeltaAction],
    contract: CoveringContract,
    parent_base_id: Option<u32>,
    prefix_filter: Option<&[u8]>,
    by_key: &mut BTreeMap<Vec<u8>, IndexMetadata>,
) -> Result<()> {
    for act in actions {
        if let Some(prefix) = prefix_filter
            && !act.index_key.starts_with(prefix)
        {
            continue;
        }
        match &act.action {
            Some(pb::lsm_idx_delta_action::Action::UpsertIndexPb(pb_bytes)) => {
                let mut idx = decode_index_metadata_bytes(pb_bytes, contract)?;
                inherit_index_base_id(&mut idx, parent_base_id);
                by_key.insert(act.index_key.clone(), idx);
            }
            Some(pb::lsm_idx_delta_action::Action::RemoveIndex(true)) => {
                by_key.remove(&act.index_key);
            }
            _ => {}
        }
    }
    Ok(())
}

/// Coalesce a chronological list of fragment delta actions into at most one action per `frag_id`,
/// sorted ascending by `order_key`.
pub fn coalesce_action_list(
    actions: Vec<pb::LsmFragDeltaAction>,
) -> Result<Vec<pb::LsmFragDeltaAction>> {
    let mut by_id: HashMap<u64, pb::LsmFragDeltaAction> = HashMap::new();
    for act in actions {
        let fid = act.frag_id;
        if let Some(prev) = by_id.remove(&fid) {
            by_id.insert(fid, coalesce_frag_actions(prev, act)?);
        } else {
            by_id.insert(fid, act);
        }
    }
    let mut out: Vec<pb::LsmFragDeltaAction> = by_id.into_values().collect();
    out.sort_by(|a, b| a.order_key.cmp(&b.order_key));
    Ok(out)
}

fn key_range_overlaps_prefix(min_key: &[u8], max_key: &[u8], prefix: &[u8]) -> bool {
    if max_key < prefix {
        return false;
    }
    // Check if min_key is strictly past all keys starting with `prefix`.
    if min_key.len() >= prefix.len() && &min_key[..prefix.len()] > prefix {
        return false;
    }
    true
}
