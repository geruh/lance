// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Reader, nested `base_id` resolution, `O(log N)` lookups, and GC reachability
//! for Disaggregated Metadata LSM manifests.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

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

use super::arrow_leaf::{
    lookup_frag_delta_batch_by_id, lookup_idx_base_batch_by_prefix, materialize_frag_delta_batch,
    materialize_frag_delta_batch_with_budget, materialize_idx_base_batch,
    materialize_idx_delta_batch,
};
use super::codec::{
    apply_frag_action_to_state, coalesce_frag_actions, decode_index_metadata_bytes,
    fragment_visible_rows, index_name_key_prefix,
};
use super::sst::{
    CachedSstMeta, SstCache, fetch_leaf_batch_cached, open_sst_meta, read_whole_sst_leaves,
    read_whole_sst_leaves_with_budget, verify_content_hash,
};
use super::sst_2d::{
    filter_fragment_files, group_intersects_projection, lookup_pack_ids_projected,
    lookup_pack_leaf_by_offset_projected, lookup_supplemental_pack_ids_projected,
    read_frag_base_pack_projected, read_supplemental_field_group_pack_projected,
};
use super::writer::LsmConfig;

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
    /// Normalized relative path under that base root (e.g. `_meta/sst/fb-...sst`).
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

/// Resolve the full object-store [`Path`] for a [`ResolvedMetaObject`].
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
    pub inline_fragments: Vec<Fragment>,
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

/// Reader for Disaggregated Metadata LSM manifests with bounded [`SstCache`].
#[derive(Clone)]
pub struct LsmManifestReader {
    primary_store: Arc<ObjectStore>,
    primary_base: Path,
    base_stores: HashMap<u32, (Arc<ObjectStore>, Path)>,
    sst_cache: Arc<SstCache>,
}

impl LsmManifestReader {
    /// Create a reader with a fresh bounded [`SstCache`].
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
        let key = self.sst_cache.object_key(&store, &full_path);
        if let Some(cached) = self.sst_cache.get_schema(&key, resolved.content_hash) {
            return Ok((*cached).clone());
        }
        let snap: pb::LsmSchemaSnapshot =
            read_meta_proto(&store, &full_path, &resolved.content_hash).await?;
        let schema = Schema::try_from(FieldsWithMeta {
            fields: Fields(snap.fields),
            metadata: snap.schema_metadata,
        })?;
        self.sst_cache
            .insert_schema(key, resolved.content_hash, Arc::new(schema.clone()));
        Ok(schema)
    }

    /// Load and validate the [`LoadedSuperblock`] for an LSM manifest (0 GETs if inline or cached, 1 GET if cold external).
    pub async fn load_superblock(&self, manifest: &Manifest) -> Result<LoadedSuperblock> {
        let lsm = manifest.manifest_lsm.as_ref().ok_or_else(|| {
            Error::invalid_input("Manifest is not an LSM manifest (missing manifest_lsm)")
        })?;
        // A valid cached external superblock does not authenticate the caller's L0 tail.
        lsm.validate(manifest.version, lsm.schema_ref.is_some())?;
        match &lsm.superblock {
            LsmSuperblockLocation::Inline(inline) => {
                let sb = inline.superblock.clone().unwrap_or_default();
                let mut frags = Vec::with_capacity(inline.inline_fragments.len());
                for pb_frag in &inline.inline_fragments {
                    frags.push(Fragment::try_from(pb_frag.clone())?);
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
                let key = self.sst_cache.object_key(&store, &full_path);
                if let Some(cached) = self.sst_cache.get_superblock(&key, resolved.content_hash) {
                    return Ok(LoadedSuperblock {
                        superblock: (*cached).clone(),
                        effective_base_id: resolved.effective_base_id,
                        inline_fragments: Vec::new(),
                        inline_indices_pb: Vec::new(),
                    });
                }
                let sb_lock = self.sst_cache.sb_load_lock(&key, resolved.content_hash);
                let _sb_guard = sb_lock.lock().await;
                if let Some(cached) = self.sst_cache.get_superblock(&key, resolved.content_hash) {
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
                self.sst_cache
                    .insert_superblock(key, resolved.content_hash, Arc::new(sb.clone()));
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
        let key = self.sst_cache.object_key(&store, &full_path);
        if let Some(cached) = self
            .sst_cache
            .get_recent_tx_index(&key, resolved.content_hash)
        {
            return Ok(Some((*cached).clone()));
        }
        let tx_lock = self.sst_cache.txidx_load_lock(&key, resolved.content_hash);
        let _tx_guard = tx_lock.lock().await;
        if let Some(cached) = self
            .sst_cache
            .get_recent_tx_index(&key, resolved.content_hash)
        {
            return Ok(Some((*cached).clone()));
        }
        let idx: pb::LsmRecentTxIndex =
            read_meta_proto(&store, &full_path, &resolved.content_hash).await?;
        self.sst_cache
            .insert_recent_tx_index(key, resolved.content_hash, Arc::new(idx.clone()));
        Ok(Some(idx))
    }

    /// Read all actions from a single fragment delta SST in 1 whole-object GET, resolving nested `base_id`.
    pub async fn read_all_frag_delta_sst(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
    ) -> Result<Vec<pb::LsmFragDeltaAction>> {
        self.read_all_frag_delta_sst_with_budget(manifest, parent_base_id, sst_ref, None)
            .await
    }

    pub(super) async fn read_all_frag_delta_sst_with_budget(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
        prefix_budget: Option<&AtomicUsize>,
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
        let (meta, batches) = read_whole_sst_leaves_with_budget(
            &store,
            &full_path,
            sst_ref,
            &resolved.content_hash,
            Some(&self.sst_cache),
            prefix_budget,
        )
        .await?;
        let mut actions = Vec::new();
        for batch in batches {
            for mut act in
                materialize_frag_delta_batch_with_budget(&batch, &meta.layout_dict, prefix_budget)?
            {
                stamp_action_base_id(&mut act, resolved.effective_base_id);
                actions.push(act);
            }
        }
        Ok(actions)
    }

    /// Read all fragments from a single L2 fragment base pack with optional field projection and nested `base_id`.
    pub async fn read_all_frag_base_pack(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::LsmSstPackRef,
        pack_leaves: &[&pb::LsmFlatLeafPtr],
    ) -> Result<Vec<Fragment>> {
        self.read_frag_base_pack_projected_inner(manifest, parent_base_id, pack, pack_leaves, None)
            .await
    }

    pub(crate) async fn read_all_supplemental_fg_pack(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        fg_pack: &pb::LsmSstPackRef,
    ) -> Result<Vec<(u64, crate::format::DataFile)>> {
        let obj = fg_pack.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "Missing supplemental fg pack object")
        })?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
            .two_dim
            .coalesce_gap_bytes;
        let mut rows = read_supplemental_field_group_pack_projected(
            &store,
            &full_path,
            &resolved.content_hash,
            fg_pack,
            None,
            coalesce_gap,
            Some(&self.sst_cache),
        )
        .await?;
        if let Some(bid) = resolved.effective_base_id {
            for (_, df) in &mut rows {
                if df.base_id.is_none() {
                    df.base_id = Some(bid);
                }
            }
        }
        Ok(rows)
    }

    pub(crate) async fn read_frag_base_pack_projected_inner(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        pack: &pb::LsmSstPackRef,
        pack_leaves: &[&pb::LsmFlatLeafPtr],
        projected_field_ids: Option<&[i32]>,
    ) -> Result<Vec<Fragment>> {
        let obj = pack
            .object
            .as_ref()
            .ok_or_else(|| Error::corrupt_file_named("manifest_lsm", "L2 pack missing object"))?;
        let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
        let (store, full_path) = resolve_object_store_and_path(
            &self.primary_store,
            &self.primary_base,
            &manifest.base_paths,
            &self.base_stores,
            &resolved,
        )?;
        let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
            .two_dim
            .coalesce_gap_bytes;
        let mut frags = read_frag_base_pack_projected(
            &store,
            &full_path,
            &resolved.content_hash,
            pack,
            pack_leaves,
            projected_field_ids,
            coalesce_gap,
            Some(&self.sst_cache),
        )
        .await?;
        for frag in &mut frags {
            inherit_fragment_base_id(frag, resolved.effective_base_id);
        }
        Ok(frags)
    }

    /// Join matching supplemental consolidated field-group packs (`l2_field_group_packs`) onto
    /// already-loaded authoritative RowSpine fragments within `[min_id..=max_id]`.
    #[allow(clippy::too_many_arguments)]
    async fn join_supplemental_fg_packs_into_slice(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        fg_packs: &[pb::LsmSstPackRef],
        min_id: u64,
        max_id: u64,
        projected_field_ids: Option<&[i32]>,
        frags: &mut [Fragment],
    ) -> Result<()> {
        if fg_packs.is_empty() || frags.is_empty() || projected_field_ids == Some(&[]) {
            return Ok(());
        }
        let matching: Vec<&pb::LsmSstPackRef> = fg_packs
            .iter()
            .filter(|p| {
                p.min_frag_id <= max_id
                    && p.max_frag_id >= min_id
                    && p.field_groups
                        .iter()
                        .any(|g| group_intersects_projection(g, projected_field_ids))
            })
            .collect();
        if matching.is_empty() {
            return Ok(());
        }
        let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
            .two_dim
            .coalesce_gap_bytes;
        let futs: Vec<_> = matching
            .into_iter()
            .map(|pack| async move {
                let obj = pack.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "Supplemental pack missing object")
                })?;
                let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
                let (store, full_path) = resolve_object_store_and_path(
                    &self.primary_store,
                    &self.primary_base,
                    &manifest.base_paths,
                    &self.base_stores,
                    &resolved,
                )?;
                let mut rows = read_supplemental_field_group_pack_projected(
                    &store,
                    &full_path,
                    &resolved.content_hash,
                    pack,
                    projected_field_ids,
                    coalesce_gap,
                    Some(&self.sst_cache),
                )
                .await?;
                if let Some(bid) = resolved.effective_base_id {
                    for (_, df) in &mut rows {
                        if df.base_id.is_none() {
                            df.base_id = Some(bid);
                        }
                    }
                }
                Ok::<Vec<(u64, crate::format::DataFile)>, Error>(rows)
            })
            .collect();
        let batches: Vec<Vec<(u64, crate::format::DataFile)>> = stream::iter(futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;

        let mut idx_by_id: HashMap<u64, usize> = HashMap::with_capacity(frags.len());
        for (pos, f) in frags.iter().enumerate() {
            idx_by_id.insert(f.id, pos);
        }
        for batch in batches {
            for (fid, df) in batch {
                if let Some(&pos) = idx_by_id.get(&fid) {
                    merge_supplemental_file_into_fragment(&mut frags[pos], df);
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn join_supplemental_fg_packs_for_ids(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        fg_packs: &[pb::LsmSstPackRef],
        all_l2_leaves: &[pb::LsmFlatLeafPtr],
        ids: &[u64],
        projected_field_ids: Option<&[i32]>,
        by_id: &mut HashMap<u64, Fragment>,
    ) -> Result<()> {
        if fg_packs.is_empty() || ids.is_empty() || projected_field_ids == Some(&[]) {
            return Ok(());
        }
        let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
            .two_dim
            .coalesce_gap_bytes;
        let futs: Vec<_> = fg_packs
            .iter()
            .filter_map(|pack| {
                if !pack
                    .field_groups
                    .iter()
                    .any(|g| group_intersects_projection(g, projected_field_ids))
                {
                    return None;
                }
                let matched_ids: Vec<u64> = ids
                    .iter()
                    .copied()
                    .filter(|&id| id >= pack.min_frag_id && id <= pack.max_frag_id)
                    .collect();
                if matched_ids.is_empty() {
                    return None;
                }
                let tile_bounds: Vec<(u64, u64)> = all_l2_leaves
                    .iter()
                    .filter(|l| {
                        l.min_frag_id >= pack.min_frag_id && l.max_frag_id <= pack.max_frag_id
                    })
                    .map(|l| (l.min_frag_id, l.max_frag_id))
                    .collect();
                Some(async move {
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Supplemental pack missing object")
                    })?;
                    let resolved = resolve_nested_ref(parent_base_id, obj, &manifest.base_paths)?;
                    let (store, full_path) = resolve_object_store_and_path(
                        &self.primary_store,
                        &self.primary_base,
                        &manifest.base_paths,
                        &self.base_stores,
                        &resolved,
                    )?;
                    let mut map = lookup_supplemental_pack_ids_projected(
                        &store,
                        &full_path,
                        pack,
                        &tile_bounds,
                        &matched_ids,
                        projected_field_ids,
                        coalesce_gap,
                        &self.sst_cache,
                    )
                    .await?;
                    if let Some(bid) = resolved.effective_base_id {
                        for files in map.values_mut() {
                            for df in files {
                                if df.base_id.is_none() {
                                    df.base_id = Some(bid);
                                }
                            }
                        }
                    }
                    Ok::<HashMap<u64, Vec<crate::format::DataFile>>, Error>(map)
                })
            })
            .collect();
        if futs.is_empty() {
            return Ok(());
        }
        let results: Vec<HashMap<u64, Vec<crate::format::DataFile>>> = stream::iter(futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;
        for map in results {
            for (fid, files) in map {
                if let Some(frag) = by_id.get_mut(&fid) {
                    for df in files {
                        merge_supplemental_file_into_fragment(frag, df);
                    }
                }
            }
        }
        Ok(())
    }

    /// Read all live [`Fragment`]s in exact `frag.id` ascending order by merging L2 + L1 + L0.
    ///
    /// Issues 1 parallel whole-object GET per L2 pack and per delta SST (zero footer round-trips).
    pub async fn resolve_all_fragments(&self, manifest: &Manifest) -> Result<Vec<Fragment>> {
        self.resolve_all_fragments_projected(manifest, None).await
    }

    /// Read all live [`Fragment`]s in exact `frag.id` ascending order, projecting ONLY
    /// `RowSpine` + field-group blocks and deltas intersecting `projected_field_ids`.
    ///
    /// - `None`: all fields (`SELECT *`).
    /// - `Some(&[])`: `RowSpine` only (0 field-group blocks fetched).
    /// - `Some(fields)`: `RowSpine` + only field groups & deltas intersecting `fields`.
    pub async fn resolve_all_fragments_projected(
        &self,
        manifest: &Manifest,
        projected_field_ids: Option<&[i32]>,
    ) -> Result<Vec<Fragment>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            let mut frags = manifest.fragments.as_ref().clone();
            if projected_field_ids.is_some() {
                for f in &mut frags {
                    filter_fragment_files(f, projected_field_ids);
                }
            }
            return Ok(frags);
        };
        let loaded_sb = self.load_superblock(manifest).await?;
        let frag_root = loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        let any_relevant_delta = frag_root.l1_runs.iter().any(|run| {
            run.partitions
                .iter()
                .any(|p| sst_delta_is_relevant(p, projected_field_ids))
        }) || lsm
            .frag_l0_tail
            .iter()
            .any(|e| l0_entry_is_relevant(e, projected_field_ids));

        // Fast path: clean L2 base (or all pending deltas disjoint from projection!)
        if loaded_sb.inline_fragments.is_empty()
            && !frag_root.l2_packs.is_empty()
            && !any_relevant_delta
        {
            let mut leaves_by_pack: Vec<Vec<&pb::LsmFlatLeafPtr>> =
                vec![Vec::new(); frag_root.l2_packs.len()];
            for leaf in &frag_root.l2_leaves {
                leaves_by_pack[leaf.pack_idx as usize].push(leaf);
            }
            let fg_packs = &frag_root.l2_field_group_packs;
            let base_futs: Vec<_> = frag_root
                .l2_packs
                .iter()
                .zip(leaves_by_pack)
                .map(|(pack, pack_leaves)| async move {
                    let mut frags = self
                        .read_frag_base_pack_projected_inner(
                            manifest,
                            loaded_sb.effective_base_id,
                            pack,
                            &pack_leaves,
                            projected_field_ids,
                        )
                        .await?;
                    self.join_supplemental_fg_packs_into_slice(
                        manifest,
                        loaded_sb.effective_base_id,
                        fg_packs,
                        pack.min_frag_id,
                        pack.max_frag_id,
                        projected_field_ids,
                        &mut frags,
                    )
                    .await?;
                    Ok::<Vec<Fragment>, Error>(frags)
                })
                .collect();
            let base_batches: Vec<Vec<Fragment>> = stream::iter(base_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            let total: usize = base_batches.iter().map(Vec::len).sum();
            let mut ordered = Vec::with_capacity(total);
            let mut prev_id: Option<u64> = None;
            let mut strictly_sorted = true;
            for batch in base_batches {
                for mut frag in batch {
                    filter_fragment_files(&mut frag, projected_field_ids);
                    if let Some(prev) = prev_id {
                        if frag.id == prev {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                "Duplicate frag_id in L2 base packs",
                            ));
                        }
                        if frag.id < prev {
                            strictly_sorted = false;
                        }
                    }
                    prev_id = Some(frag.id);
                    ordered.push(frag);
                }
            }
            if !strictly_sorted {
                ordered.sort_by_key(|f| f.id);
                if ordered.windows(2).any(|w| w[0].id == w[1].id) {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "Duplicate frag_id in L2 base packs",
                    ));
                }
            }
            return Ok(ordered);
        }

        // 1. Load L2 base packs concurrently (projected) + matching supplemental fg packs.
        let mut by_id: HashMap<u64, Fragment> = HashMap::new();
        if !loaded_sb.inline_fragments.is_empty() {
            for mut frag in loaded_sb.inline_fragments {
                filter_fragment_files(&mut frag, projected_field_ids);
                if by_id.insert(frag.id, frag).is_some() {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "Duplicate frag_id in inline_fragments",
                    ));
                }
            }
        } else if !frag_root.l2_packs.is_empty() {
            let mut leaves_by_pack: Vec<Vec<&pb::LsmFlatLeafPtr>> =
                vec![Vec::new(); frag_root.l2_packs.len()];
            for leaf in &frag_root.l2_leaves {
                leaves_by_pack[leaf.pack_idx as usize].push(leaf);
            }
            let fg_packs = &frag_root.l2_field_group_packs;
            let base_futs: Vec<_> = frag_root
                .l2_packs
                .iter()
                .zip(leaves_by_pack)
                .map(|(pack, pack_leaves)| async move {
                    let mut frags = self
                        .read_frag_base_pack_projected_inner(
                            manifest,
                            loaded_sb.effective_base_id,
                            pack,
                            &pack_leaves,
                            projected_field_ids,
                        )
                        .await?;
                    self.join_supplemental_fg_packs_into_slice(
                        manifest,
                        loaded_sb.effective_base_id,
                        fg_packs,
                        pack.min_frag_id,
                        pack.max_frag_id,
                        projected_field_ids,
                        &mut frags,
                    )
                    .await?;
                    Ok::<Vec<Fragment>, Error>(frags)
                })
                .collect();
            let base_batches: Vec<Vec<Fragment>> = stream::iter(base_futs)
                .buffered(LSM_READ_CONCURRENCY)
                .try_collect()
                .await?;
            for batch in base_batches {
                for frag in batch {
                    if by_id.insert(frag.id, frag).is_some() {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            "Duplicate frag_id in L2 base packs",
                        ));
                    }
                }
            }
        }

        // 2. Fetch ONLY relevant L1 delta partitions and L0 delta entries concurrently!
        enum ScanDeltaStep<'a> {
            Inline(&'a [pb::LsmFragDeltaAction]),
            Sst(Option<u32>, &'a pb::SstRef),
        }
        let mut steps = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                if !sst_delta_is_relevant(part, projected_field_ids) {
                    continue;
                }
                steps.push(ScanDeltaStep::Sst(loaded_sb.effective_base_id, part));
            }
        }
        for entry in &lsm.frag_l0_tail {
            if !l0_entry_is_relevant(entry, projected_field_ids) {
                continue;
            }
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
                if let Some(mut next) = apply_frag_action_to_state(prev, action)? {
                    filter_fragment_files(&mut next, projected_field_ids);
                    by_id.insert(fid, next);
                }
            }
        }

        // 3. Return fragments in canonical `frag.id` ascending order.
        let mut ordered: Vec<Fragment> = by_id.into_values().collect();
        for f in &mut ordered {
            filter_fragment_files(f, projected_field_ids);
        }
        ordered.sort_by_key(|f| f.id);
        Ok(ordered)
    }

    async fn read_frag_delta_sst_range(
        &self,
        manifest: &Manifest,
        parent_base_id: Option<u32>,
        sst_ref: &pb::SstRef,
        min_id: u64,
        max_id: u64,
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
        let meta = open_sst_meta(
            &store,
            &full_path,
            sst_ref,
            &resolved.content_hash,
            resolved.file_size_bytes,
            Some(&self.sst_cache),
        )
        .await?;
        let leaf_futs = meta
            .leaf_dir
            .iter()
            .filter(|d| d.max_frag_id >= min_id && d.min_frag_id <= max_id)
            .map(|d| {
                fetch_leaf_batch_cached(
                    &store,
                    &full_path,
                    d.offset,
                    d.length,
                    &d.content_hash,
                    Some(&self.sst_cache),
                )
            })
            .collect::<Vec<_>>();
        let batches = stream::iter(leaf_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect::<Vec<_>>()
            .await?;
        let mut matched = Vec::new();
        for batch in batches {
            for mut act in materialize_frag_delta_batch(&batch, &meta.layout_dict)? {
                if act.frag_id >= min_id && act.frag_id <= max_id {
                    stamp_action_base_id(&mut act, resolved.effective_base_id);
                    matched.push(act);
                }
            }
        }
        Ok(matched)
    }

    /// Stream live fragments in canonical `frag_id` ascending order in bounded-memory region
    /// batches (`Gap_0, Pack_0, Gap_1, ..., Gap_M`) for both clean and dirty snapshots.
    ///
    /// Peak memory is `O(1 L2 pack + overlapping region deltas)` rather than full-table hydration.
    /// Verifies that the total number of yielded fragments matches `manifest_lsm.total_fragments`.
    pub async fn stream_fragment_batches(
        &self,
        manifest: Arc<Manifest>,
    ) -> Result<futures::stream::BoxStream<'static, Result<Vec<Fragment>>>> {
        self.stream_fragment_batches_projected(manifest, None).await
    }

    /// Stream live fragments in canonical `frag_id` ascending order, projecting ONLY
    /// `RowSpine` + field-group blocks and deltas intersecting `projected_field_ids`.
    pub async fn stream_fragment_batches_projected(
        &self,
        manifest: Arc<Manifest>,
        projected_field_ids: Option<Arc<[i32]>>,
    ) -> Result<futures::stream::BoxStream<'static, Result<Vec<Fragment>>>> {
        let Some(lsm) = manifest.manifest_lsm.clone() else {
            let mut frags = manifest.fragments.to_vec();
            if let Some(proj) = projected_field_ids.as_deref() {
                for f in &mut frags {
                    filter_fragment_files(f, Some(proj));
                }
            }
            let s = if frags.is_empty() {
                stream::empty().boxed()
            } else {
                stream::once(async move { Ok(frags) }).boxed()
            };
            return Ok(s);
        };
        let loaded_sb = self.load_superblock(&manifest).await?;
        let frag_root = loaded_sb.superblock.frag_root.clone().unwrap_or_default();
        let expected_total = lsm.total_fragments;
        let reader = self.clone();

        if !loaded_sb.inline_fragments.is_empty() || frag_root.l2_packs.is_empty() {
            return Ok(stream::once(async move {
                let ordered = reader
                    .resolve_all_fragments_projected(&manifest, projected_field_ids.as_deref())
                    .await?;
                if ordered.len() as u64 != expected_total {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        format!(
                            "Fragment count mismatch: streamed {}, manifest expects {expected_total}",
                            ordered.len()
                        ),
                    ));
                }
                Ok(ordered)
            })
            .filter(|res| {
                let keep = !matches!(res, Ok(v) if v.is_empty());
                async move { keep }
            })
            .boxed());
        }

        // Validate L2 packs are strictly ascending and non-overlapping.
        let mut prev_max: Option<u64> = None;
        for pack in &frag_root.l2_packs {
            if pack.num_entries > 0 {
                if pack.min_frag_id > pack.max_frag_id {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "L2 pack has min_frag_id > max_frag_id",
                    ));
                }
                if let Some(pm) = prev_max
                    && pack.min_frag_id <= pm
                {
                    return Err(Error::corrupt_file_named(
                        "manifest_lsm",
                        "L2 packs overlap or are out of order",
                    ));
                }
                prev_max = Some(pack.max_frag_id);
            }
        }

        let any_relevant_delta = frag_root.l1_runs.iter().any(|run| {
            run.partitions
                .iter()
                .any(|p| sst_delta_is_relevant(p, projected_field_ids.as_deref()))
        }) || lsm
            .frag_l0_tail
            .iter()
            .any(|e| l0_entry_is_relevant(e, projected_field_ids.as_deref()));

        // Clean fast path: zero relevant deltas -> verify pack sum up front and stream each pack directly!
        if !any_relevant_delta {
            let sum = frag_root
                .l2_packs
                .iter()
                .try_fold(0u64, |acc, p| acc.checked_add(p.num_entries));
            if sum != Some(expected_total) {
                return Err(Error::corrupt_file_named(
                    "manifest_lsm",
                    "L2 pack counts disagree with the snapshot",
                ));
            }
            let parent = loaded_sb.effective_base_id;
            let leaves = Arc::new(frag_root.l2_leaves);
            let fg_packs = Arc::new(frag_root.l2_field_group_packs);
            let s = stream::iter(frag_root.l2_packs.into_iter().enumerate()).then(
                move |(index, pack)| {
                    let reader = reader.clone();
                    let manifest = Arc::clone(&manifest);
                    let leaves = Arc::clone(&leaves);
                    let fg_packs = Arc::clone(&fg_packs);
                    let proj = projected_field_ids.clone();
                    async move {
                        let start = leaves.partition_point(|l| (l.pack_idx as usize) < index);
                        let end = leaves.partition_point(|l| (l.pack_idx as usize) <= index);
                        let selected: Vec<&pb::LsmFlatLeafPtr> =
                            leaves[start..end].iter().collect();
                        let mut frags = reader
                            .read_frag_base_pack_projected_inner(
                                &manifest,
                                parent,
                                &pack,
                                &selected,
                                proj.as_deref(),
                            )
                            .await?;
                        reader
                            .join_supplemental_fg_packs_into_slice(
                                &manifest,
                                parent,
                                &fg_packs,
                                pack.min_frag_id,
                                pack.max_frag_id,
                                proj.as_deref(),
                                &mut frags,
                            )
                            .await?;
                        for f in &mut frags {
                            filter_fragment_files(f, proj.as_deref());
                        }
                        Ok::<Vec<Fragment>, Error>(frags)
                    }
                },
            );
            return Ok(s
                .filter(|res| {
                    let keep = !matches!(res, Ok(v) if v.is_empty());
                    async move { keep }
                })
                .boxed());
        }

        // Dirty path: build disjoint sorted regions covering [0, u64::MAX] around L2 packs.
        enum StreamRegion {
            Gap {
                min_id: u64,
                max_id: u64,
            },
            Pack {
                pack_idx: usize,
                min_id: u64,
                max_id: u64,
            },
        }
        let mut regions = Vec::with_capacity(frag_root.l2_packs.len() * 2 + 1);
        let mut cursor: Option<u64> = Some(0);
        for (idx, pack) in frag_root.l2_packs.iter().enumerate() {
            if pack.num_entries == 0 {
                continue;
            }
            if let Some(c) = cursor
                && c < pack.min_frag_id
            {
                regions.push(StreamRegion::Gap {
                    min_id: c,
                    max_id: pack.min_frag_id - 1,
                });
            }
            regions.push(StreamRegion::Pack {
                pack_idx: idx,
                min_id: pack.min_frag_id,
                max_id: pack.max_frag_id,
            });
            cursor = pack.max_frag_id.checked_add(1);
        }
        if let Some(c) = cursor {
            regions.push(StreamRegion::Gap {
                min_id: c,
                max_id: u64::MAX,
            });
        }

        // Capture ONLY relevant chronological delta source descriptors!
        enum OwnedDeltaStep {
            Inline(Vec<pb::LsmFragDeltaAction>),
            Sst {
                parent_base_id: Option<u32>,
                sst_ref: Box<pb::SstRef>,
            },
        }
        let mut delta_steps = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                if !sst_delta_is_relevant(part, projected_field_ids.as_deref()) {
                    continue;
                }
                delta_steps.push(OwnedDeltaStep::Sst {
                    parent_base_id: loaded_sb.effective_base_id,
                    sst_ref: Box::new(part.clone()),
                });
            }
        }
        for entry in &lsm.frag_l0_tail {
            if !l0_entry_is_relevant(entry, projected_field_ids.as_deref()) {
                continue;
            }
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    delta_steps.push(OwnedDeltaStep::Inline(delta.frag_actions.clone()));
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    delta_steps.push(OwnedDeltaStep::Sst {
                        parent_base_id: None,
                        sst_ref: Box::new(sst.clone()),
                    });
                }
                None => {}
            }
        }

        let parent = loaded_sb.effective_base_id;
        let packs = Arc::new(frag_root.l2_packs);
        let leaves = Arc::new(frag_root.l2_leaves);
        let fg_packs = Arc::new(frag_root.l2_field_group_packs);
        let delta_steps = Arc::new(delta_steps);

        struct RegionStreamState {
            reader: LsmManifestReader,
            manifest: Arc<Manifest>,
            parent: Option<u32>,
            packs: Arc<Vec<pb::LsmSstPackRef>>,
            leaves: Arc<Vec<pb::LsmFlatLeafPtr>>,
            fg_packs: Arc<Vec<pb::LsmSstPackRef>>,
            delta_steps: Arc<Vec<OwnedDeltaStep>>,
            projected_field_ids: Option<Arc<[i32]>>,
            regions: std::vec::IntoIter<StreamRegion>,
            yielded: u64,
            expected_total: u64,
            done: bool,
        }

        let state = RegionStreamState {
            reader,
            manifest,
            parent,
            packs,
            leaves,
            fg_packs,
            delta_steps,
            projected_field_ids,
            regions: regions.into_iter(),
            yielded: 0,
            expected_total,
            done: false,
        };

        let s = stream::unfold(state, |mut st| async move {
            if st.done {
                return None;
            }
            loop {
                let Some(region) = st.regions.next() else {
                    st.done = true;
                    if st.yielded != st.expected_total {
                        return Some((
                            Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!(
                                    "Fragment count mismatch: streamed {}, manifest expects {}",
                                    st.yielded, st.expected_total
                                ),
                            )),
                            st,
                        ));
                    }
                    return None;
                };
                let (pack_idx, min_id, max_id) = match region {
                    StreamRegion::Gap { min_id, max_id } => (None, min_id, max_id),
                    StreamRegion::Pack {
                        pack_idx,
                        min_id,
                        max_id,
                    } => (Some(pack_idx), min_id, max_id),
                };

                let mut step_futs = Vec::new();
                let mut inline_hits: Vec<(usize, Vec<pb::LsmFragDeltaAction>)> = Vec::new();
                for (step_idx, step) in st.delta_steps.iter().enumerate() {
                    match step {
                        OwnedDeltaStep::Inline(acts) => {
                            let matched: Vec<pb::LsmFragDeltaAction> = acts
                                .iter()
                                .filter(|a| a.frag_id >= min_id && a.frag_id <= max_id)
                                .cloned()
                                .collect();
                            if !matched.is_empty() {
                                inline_hits.push((step_idx, matched));
                            }
                        }
                        OwnedDeltaStep::Sst {
                            parent_base_id,
                            sst_ref,
                        } => {
                            let overlaps = sst_ref.num_entries == 0
                                || (sst_ref.max_frag_id >= min_id && sst_ref.min_frag_id <= max_id);
                            if overlaps {
                                step_futs.push((step_idx, *parent_base_id, sst_ref.clone()));
                            }
                        }
                    }
                }

                if pack_idx.is_none() && inline_hits.is_empty() && step_futs.is_empty() {
                    continue;
                }

                let mut by_id: HashMap<u64, Fragment> = HashMap::new();
                if let Some(pidx) = pack_idx {
                    let pack = &st.packs[pidx];
                    let start = st.leaves.partition_point(|l| (l.pack_idx as usize) < pidx);
                    let end = st.leaves.partition_point(|l| (l.pack_idx as usize) <= pidx);
                    let selected: Vec<&pb::LsmFlatLeafPtr> = st.leaves[start..end].iter().collect();
                    let mut base_frags = match st
                        .reader
                        .read_frag_base_pack_projected_inner(
                            &st.manifest,
                            st.parent,
                            pack,
                            &selected,
                            st.projected_field_ids.as_deref(),
                        )
                        .await
                    {
                        Ok(f) => f,
                        Err(e) => {
                            st.done = true;
                            return Some((Err(e), st));
                        }
                    };
                    if let Err(e) = st
                        .reader
                        .join_supplemental_fg_packs_into_slice(
                            &st.manifest,
                            st.parent,
                            &st.fg_packs,
                            pack.min_frag_id,
                            pack.max_frag_id,
                            st.projected_field_ids.as_deref(),
                            &mut base_frags,
                        )
                        .await
                    {
                        st.done = true;
                        return Some((Err(e), st));
                    }
                    for frag in base_frags {
                        if by_id.insert(frag.id, frag).is_some() {
                            st.done = true;
                            return Some((
                                Err(Error::corrupt_file_named(
                                    "manifest_lsm",
                                    "Duplicate frag_id in L2 base pack",
                                )),
                                st,
                            ));
                        }
                    }
                }

                let sst_futs = step_futs
                    .into_iter()
                    .map(|(step_idx, pbase, sst_ref)| {
                        let reader = st.reader.clone();
                        let manifest = Arc::clone(&st.manifest);
                        async move {
                            let acts = reader
                                .read_frag_delta_sst_range(
                                    &manifest, pbase, &sst_ref, min_id, max_id,
                                )
                                .await?;
                            Ok::<_, Error>((step_idx, acts))
                        }
                    })
                    .collect::<Vec<_>>();
                let sst_hits: Vec<(usize, Vec<pb::LsmFragDeltaAction>)> =
                    match stream::iter(sst_futs)
                        .buffered(LSM_READ_CONCURRENCY)
                        .try_collect()
                        .await
                    {
                        Ok(v) => v,
                        Err(e) => {
                            st.done = true;
                            return Some((Err(e), st));
                        }
                    };

                let mut chronological = inline_hits;
                chronological.extend(sst_hits);
                chronological.sort_by_key(|(idx, _)| *idx);
                for (_, acts) in chronological {
                    for act in acts {
                        let fid = act.frag_id;
                        let prev = by_id.remove(&fid);
                        match apply_frag_action_to_state(prev, act) {
                            Ok(Some(mut next)) => {
                                filter_fragment_files(&mut next, st.projected_field_ids.as_deref());
                                by_id.insert(fid, next);
                            }
                            Ok(None) => {}
                            Err(e) => {
                                st.done = true;
                                return Some((Err(e), st));
                            }
                        }
                    }
                }

                if by_id.is_empty() {
                    continue;
                }
                let mut batch: Vec<Fragment> = by_id.into_values().collect();
                for f in &mut batch {
                    filter_fragment_files(f, st.projected_field_ids.as_deref());
                }
                batch.sort_by_key(|f| f.id);
                st.yielded = match st.yielded.checked_add(batch.len() as u64) {
                    Some(v) => v,
                    None => {
                        st.done = true;
                        return Some((
                            Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                "Fragment count overflow while streaming",
                            )),
                            st,
                        ));
                    }
                };
                return Some((Ok(batch), st));
            }
        });

        Ok(s.boxed())
    }

    /// Batch lookup for an arbitrary slice of fragment IDs across both clean and dirty snapshots
    /// (`L0` + `L1` + `L2` + inline).
    ///
    /// Loads the Superblock once, opens each overlapping delta SST at most once, applies the
    /// `RoaringBitmap` filter against the whole batch, fetches each overlapping delta leaf at most
    /// once, and groups remaining base lookups by immutable L2 pack. Preserves the caller's input
    /// order with an explicit `None` for each absent fragment ID.
    pub async fn lookup_fragments(
        &self,
        manifest: &Manifest,
        ids: &[u64],
    ) -> Result<Vec<(u64, Option<Fragment>)>> {
        self.lookup_fragments_projected(manifest, ids, None).await
    }

    /// Projected batch lookup for an arbitrary slice of fragment IDs across L0 + L1 + L2 +
    /// supplemental field-group packs, skipping irrelevant deltas and unrelated field groups!
    pub async fn lookup_fragments_projected(
        &self,
        manifest: &Manifest,
        ids: &[u64],
        projected_field_ids: Option<&[i32]>,
    ) -> Result<Vec<(u64, Option<Fragment>)>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        if ids.len() == 1 {
            let id = ids[0];
            return Ok(vec![(
                id,
                self.lookup_fragment_projected(manifest, id, projected_field_ids)
                    .await?,
            )]);
        }
        let Some(lsm) = &manifest.manifest_lsm else {
            return Ok(ids
                .iter()
                .copied()
                .map(|id| {
                    let mut frag = manifest.fragments.iter().find(|f| f.id == id).cloned();
                    if let Some(f) = frag.as_mut() {
                        filter_fragment_files(f, projected_field_ids);
                    }
                    (id, frag)
                })
                .collect());
        };

        let mut unique_ids = ids.to_vec();
        unique_ids.sort_unstable();
        unique_ids.dedup();

        let loaded_sb = self.load_superblock(manifest).await?;
        let frag_root = loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

        enum BatchDeltaSource<'a> {
            PreFiltered(Vec<pb::LsmFragDeltaAction>),
            Sst {
                parent_base_id: Option<u32>,
                sst_ref: &'a pb::SstRef,
                label: &'static str,
                matched_ids: Vec<u64>,
            },
        }

        let ids_in_range = |min_id: u64, max_id: u64| -> Vec<u64> {
            let start = unique_ids.partition_point(|&id| id < min_id);
            let end = unique_ids.partition_point(|&id| id <= max_id);
            unique_ids[start..end].to_vec()
        };

        let mut sources = Vec::new();
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                if !sst_delta_is_relevant(part, projected_field_ids) {
                    continue;
                }
                let matched_ids = if part.num_entries > 0 {
                    let slice = ids_in_range(part.min_frag_id, part.max_frag_id);
                    if slice.is_empty() {
                        continue;
                    }
                    slice
                } else {
                    unique_ids.clone()
                };
                sources.push(BatchDeltaSource::Sst {
                    parent_base_id: loaded_sb.effective_base_id,
                    sst_ref: part,
                    label: "L1 SstRef missing object",
                    matched_ids,
                });
            }
        }
        for entry in &lsm.frag_l0_tail {
            if !l0_entry_is_relevant(entry, projected_field_ids) {
                continue;
            }
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    let matched = delta
                        .frag_actions
                        .iter()
                        .filter(|act| unique_ids.binary_search(&act.frag_id).is_ok())
                        .cloned()
                        .collect();
                    sources.push(BatchDeltaSource::PreFiltered(matched));
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    let matched_ids = if sst.num_entries > 0 {
                        let slice = ids_in_range(sst.min_frag_id, sst.max_frag_id);
                        if slice.is_empty() {
                            continue;
                        }
                        slice
                    } else {
                        unique_ids.clone()
                    };
                    sources.push(BatchDeltaSource::Sst {
                        parent_base_id: None,
                        sst_ref: sst,
                        label: "Spilled L0 SstRef missing object",
                        matched_ids,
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
                    BatchDeltaSource::PreFiltered(acts) => {
                        matched = acts;
                    }
                    BatchDeltaSource::Sst {
                        parent_base_id,
                        sst_ref,
                        label,
                        matched_ids,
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
                        let meta = open_sst_meta(
                            &store,
                            &full_path,
                            sst_ref,
                            &resolved.content_hash,
                            resolved.file_size_bytes,
                            Some(&self.sst_cache),
                        )
                        .await?;
                        let candidate_ids: Vec<u64> = if let Some(bm) = &meta.frag_filter {
                            matched_ids
                                .into_iter()
                                .filter(|&id| {
                                    u32::try_from(id).map_or(true, |id32| bm.contains(id32))
                                })
                                .collect()
                        } else {
                            matched_ids
                        };
                        if candidate_ids.is_empty() {
                            return Ok(matched);
                        }
                        let mut leaf_ids_per_leaf = Vec::new();
                        let mut leaf_futs = Vec::new();
                        for d in meta.leaf_dir.iter() {
                            let start = candidate_ids.partition_point(|&id| id < d.min_frag_id);
                            let end = candidate_ids.partition_point(|&id| id <= d.max_frag_id);
                            if start < end {
                                leaf_ids_per_leaf.push(candidate_ids[start..end].to_vec());
                                leaf_futs.push(fetch_leaf_batch_cached(
                                    &store,
                                    &full_path,
                                    d.offset,
                                    d.length,
                                    &d.content_hash,
                                    Some(&self.sst_cache),
                                ));
                            }
                        }
                        let batches = stream::iter(leaf_futs)
                            .buffered(LSM_READ_CONCURRENCY)
                            .try_collect::<Vec<_>>()
                            .await?;
                        for (batch, leaf_ids) in batches.into_iter().zip(leaf_ids_per_leaf) {
                            for fid in leaf_ids {
                                for mut act in
                                    lookup_frag_delta_batch_by_id(&batch, fid, &meta.layout_dict)?
                                {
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

        let mut actions_by_id: BTreeMap<u64, Vec<pb::LsmFragDeltaAction>> = BTreeMap::new();
        for actions in per_source_actions {
            for act in actions {
                actions_by_id.entry(act.frag_id).or_default().push(act);
            }
        }

        // 2. Coalesce per-ID chains and satisfy complete post-images without L2 reads.
        let mut resolved_map: HashMap<u64, Option<Fragment>> =
            HashMap::with_capacity(unique_ids.len());
        let mut pending_deltas: HashMap<u64, pb::LsmFragDeltaAction> = HashMap::new();
        let mut need_base: Vec<u64> = Vec::new();
        for &id in &unique_ids {
            let coalesced = match actions_by_id.remove(&id) {
                Some(list) => {
                    let mut iter = list.into_iter();
                    let mut acc = iter.next().expect("non-empty per-ID actions");
                    for next in iter {
                        acc = coalesce_frag_actions(acc, next)?;
                    }
                    Some(acc)
                }
                None => None,
            };
            if let Some(ref act) = coalesced {
                match &act.action {
                    Some(pb::lsm_frag_delta_action::Action::UpsertFragment(pb_frag)) => {
                        let mut frag = Fragment::try_from(pb_frag.clone())?;
                        let actual_new_vis = fragment_visible_rows(&frag)?;
                        let actual_new_del =
                            super::codec::deletion_file_digest(frag.deletion_file.as_ref())
                                .map(|d| d.to_vec());
                        if actual_new_vis != act.new_visible_rows
                            || actual_new_vis.is_none() != act.new_has_unknown_rows
                            || actual_new_del != act.new_deletion_digest
                        {
                            return Err(Error::corrupt_file_named(
                                "manifest_lsm",
                                format!(
                                    "UpsertFragment post-image mismatch for fragment {}",
                                    act.frag_id
                                ),
                            ));
                        }
                        filter_fragment_files(&mut frag, projected_field_ids);
                        resolved_map.insert(id, Some(frag));
                        continue;
                    }
                    Some(pb::lsm_frag_delta_action::Action::RemoveFragment(_)) => {
                        resolved_map.insert(id, None);
                        continue;
                    }
                    _ => {}
                }
            }
            if let Some(act) = coalesced {
                pending_deltas.insert(id, act);
            }
            need_base.push(id);
        }

        // 3. Resolve remaining base records (projected) + supplemental field-group packs.
        if !need_base.is_empty() {
            let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
                .two_dim
                .coalesce_gap_bytes;
            let mut base_by_id: HashMap<u64, Fragment> = HashMap::new();
            if !loaded_sb.inline_fragments.is_empty() {
                for mut frag in loaded_sb.inline_fragments {
                    if need_base.binary_search(&frag.id).is_ok() {
                        filter_fragment_files(&mut frag, projected_field_ids);
                        base_by_id.insert(frag.id, frag);
                    }
                }
            } else if !frag_root.l2_leaves.is_empty() {
                let mut packs = BTreeMap::<u32, BTreeMap<usize, Vec<u64>>>::new();
                for &id in &need_base {
                    let idx = frag_root
                        .l2_leaves
                        .partition_point(|leaf| leaf.max_frag_id < id);
                    if let Some(leaf) = frag_root
                        .l2_leaves
                        .get(idx)
                        .filter(|leaf| leaf.min_frag_id <= id)
                    {
                        packs
                            .entry(leaf.pack_idx)
                            .or_default()
                            .entry(idx)
                            .or_default()
                            .push(id);
                    }
                }
                let mut requests = Vec::with_capacity(packs.len());
                for (pidx, group) in packs {
                    let pack = frag_root.l2_packs.get(pidx as usize).ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Invalid pack index")
                    })?;
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "Missing L2 pack")
                    })?;
                    let resolved =
                        resolve_nested_ref(loaded_sb.effective_base_id, obj, &manifest.base_paths)?;
                    let (store, path) = resolve_object_store_and_path(
                        &self.primary_store,
                        &self.primary_base,
                        &manifest.base_paths,
                        &self.base_stores,
                        &resolved,
                    )?;
                    let pack_leaf_start = frag_root
                        .l2_leaves
                        .partition_point(|l| l.pack_idx < pidx);
                    let pack_leaf_end = frag_root
                        .l2_leaves
                        .partition_point(|l| l.pack_idx <= pidx);
                    let all_pack_leaves: Vec<&pb::LsmFlatLeafPtr> = frag_root.l2_leaves
                        [pack_leaf_start..pack_leaf_end]
                        .iter()
                        .collect();
                    let groups = group
                        .into_iter()
                        .map(|(index, ids)| {
                            (
                                index.saturating_sub(pack_leaf_start),
                                &frag_root.l2_leaves[index],
                                ids,
                            )
                        })
                        .collect::<Vec<_>>();
                    requests.push(async move {
                        let mut rows = lookup_pack_ids_projected(
                            &store,
                            &path,
                            pack,
                            &all_pack_leaves,
                            &groups,
                            projected_field_ids,
                            coalesce_gap,
                            &self.sst_cache,
                        )
                        .await?;
                        for (_, fragment) in &mut rows {
                            if let Some(fragment) = fragment {
                                inherit_fragment_base_id(fragment, resolved.effective_base_id);
                            }
                        }
                        Ok::<_, Error>(rows)
                    });
                }
                let mut batches = stream::iter(requests).buffered(LSM_READ_CONCURRENCY);
                while let Some(rows) = batches.try_next().await? {
                    for (id, frag) in rows {
                        if let Some(frag) = frag {
                            base_by_id.insert(id, frag);
                        }
                    }
                }
                self.join_supplemental_fg_packs_for_ids(
                    manifest,
                    loaded_sb.effective_base_id,
                    &frag_root.l2_field_group_packs,
                    &frag_root.l2_leaves,
                    &need_base,
                    projected_field_ids,
                    &mut base_by_id,
                )
                .await?;
            }

            for id in need_base {
                let base_record = base_by_id.remove(&id);
                let mut final_record = match pending_deltas.remove(&id) {
                    Some(act) => apply_frag_action_to_state(base_record, act)?,
                    None => base_record,
                };
                if let Some(f) = final_record.as_mut() {
                    filter_fragment_files(f, projected_field_ids);
                }
                resolved_map.insert(id, final_record);
            }
        }

        Ok(ids
            .iter()
            .copied()
            .map(|id| (id, resolved_map.get(&id).cloned().flatten()))
            .collect())
    }

    pub async fn lookup_fragment(
        &self,
        manifest: &Manifest,
        frag_id: u64,
    ) -> Result<Option<Fragment>> {
        self.lookup_fragment_projected(manifest, frag_id, None)
            .await
    }

    /// Projected point lookup for one fragment by `frag_id`, skipping disjoint deltas &
    /// unrelated field groups (1 coalesced RTT cold, 0 GETs warm).
    pub async fn lookup_fragment_projected(
        &self,
        manifest: &Manifest,
        frag_id: u64,
        projected_field_ids: Option<&[i32]>,
    ) -> Result<Option<Fragment>> {
        let Some(lsm) = &manifest.manifest_lsm else {
            let mut frag = manifest.fragments.iter().find(|f| f.id == frag_id).cloned();
            if let Some(f) = frag.as_mut() {
                filter_fragment_files(f, projected_field_ids);
            }
            return Ok(frag);
        };
        let loaded_sb = self.load_superblock(manifest).await?;
        let frag_root = loaded_sb
            .superblock
            .frag_root
            .as_ref()
            .cloned()
            .unwrap_or_default();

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
                if !sst_delta_is_relevant(part, projected_field_ids) {
                    continue;
                }
                if part.num_entries > 0
                    && (frag_id < part.min_frag_id || frag_id > part.max_frag_id)
                {
                    continue;
                }
                sources.push(LookupDeltaSource::Sst {
                    parent_base_id: loaded_sb.effective_base_id,
                    sst_ref: part,
                    label: "L1 SstRef missing object",
                });
            }
        }
        for entry in &lsm.frag_l0_tail {
            if !l0_entry_is_relevant(entry, projected_field_ids) {
                continue;
            }
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    sources.push(LookupDeltaSource::Inline(&delta.frag_actions));
                }
                Some(pb::l0_entry::Payload::SpilledSst(sst)) => {
                    if sst.num_entries > 0
                        && (frag_id < sst.min_frag_id || frag_id > sst.max_frag_id)
                    {
                        continue;
                    }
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
                        let meta = open_sst_meta(
                            &store,
                            &full_path,
                            sst_ref,
                            &resolved.content_hash,
                            resolved.file_size_bytes,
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
                                fetch_leaf_batch_cached(
                                    &store,
                                    &full_path,
                                    d.offset,
                                    d.length,
                                    &d.content_hash,
                                    Some(&self.sst_cache),
                                )
                            })
                            .collect();
                        let batches = stream::iter(leaf_futs)
                            .buffered(LSM_READ_CONCURRENCY)
                            .try_collect::<Vec<_>>()
                            .await?;
                        for batch in batches {
                            for mut act in
                                lookup_frag_delta_batch_by_id(&batch, frag_id, &meta.layout_dict)?
                            {
                                stamp_action_base_id(&mut act, resolved.effective_base_id);
                                matched.push(act);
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

        if let Some(ref act) = coalesced {
            match &act.action {
                Some(pb::lsm_frag_delta_action::Action::UpsertFragment(pb_frag)) => {
                    let mut frag = Fragment::try_from(pb_frag.clone())?;
                    let actual_new_vis = fragment_visible_rows(&frag)?;
                    let actual_new_del =
                        super::codec::deletion_file_digest(frag.deletion_file.as_ref())
                            .map(|d| d.to_vec());
                    if actual_new_vis != act.new_visible_rows
                        || actual_new_vis.is_none() != act.new_has_unknown_rows
                        || actual_new_del != act.new_deletion_digest
                    {
                        return Err(Error::corrupt_file_named(
                            "manifest_lsm",
                            format!(
                                "UpsertFragment post-image mismatch for fragment {}",
                                act.frag_id
                            ),
                        ));
                    }
                    filter_fragment_files(&mut frag, projected_field_ids);
                    return Ok(Some(frag));
                }
                Some(pb::lsm_frag_delta_action::Action::RemoveFragment(_)) => {
                    return Ok(None);
                }
                _ => {}
            }
        }

        let mut base_record: Option<Fragment> = None;
        if !loaded_sb.inline_fragments.is_empty() {
            base_record = loaded_sb
                .inline_fragments
                .into_iter()
                .find(|f| f.id == frag_id);
        } else if !frag_root.l2_leaves.is_empty() {
            let leaf_idx = frag_root
                .l2_leaves
                .partition_point(|l| l.max_frag_id < frag_id);
            if let Some(leaf) = frag_root.l2_leaves.get(leaf_idx)
                && frag_id >= leaf.min_frag_id
                && frag_id <= leaf.max_frag_id
            {
                let pack = frag_root
                    .l2_packs
                    .get(leaf.pack_idx as usize)
                    .ok_or_else(|| {
                        Error::corrupt_file_named(
                            "manifest_lsm",
                            format!("L2 leaf references invalid pack_idx {}", leaf.pack_idx),
                        )
                    })?;
                let obj = pack.object.as_ref().ok_or_else(|| {
                    Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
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
                let pack_leaf_start = frag_root
                    .l2_leaves
                    .partition_point(|l| l.pack_idx < leaf.pack_idx);
                let pack_leaf_end = frag_root
                    .l2_leaves
                    .partition_point(|l| l.pack_idx <= leaf.pack_idx);
                let all_pack_leaves: Vec<&pb::LsmFlatLeafPtr> = frag_root.l2_leaves
                    [pack_leaf_start..pack_leaf_end]
                    .iter()
                    .collect();
                let local_tile_idx = leaf_idx.saturating_sub(pack_leaf_start);
                let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
                    .two_dim
                    .coalesce_gap_bytes;
                let mut rows = lookup_pack_ids_projected(
                    &store,
                    &full_path,
                    pack,
                    &all_pack_leaves,
                    &[(local_tile_idx, leaf, vec![frag_id])],
                    projected_field_ids,
                    coalesce_gap,
                    &self.sst_cache,
                )
                .await?;
                if let Some((_, Some(mut frag))) = rows.pop() {
                    inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                    let mut map = HashMap::with_capacity(1);
                    map.insert(frag.id, frag);
                    self.join_supplemental_fg_packs_for_ids(
                        manifest,
                        loaded_sb.effective_base_id,
                        &frag_root.l2_field_group_packs,
                        &frag_root.l2_leaves,
                        &[frag_id],
                        projected_field_ids,
                        &mut map,
                    )
                    .await?;
                    base_record = map.remove(&frag_id);
                }
            }
        }

        let mut res = match coalesced {
            Some(act) => apply_frag_action_to_state(base_record, act)?,
            None => base_record,
        };
        if let Some(f) = res.as_mut() {
            filter_fragment_files(f, projected_field_ids);
        }
        Ok(res)
    }

    /// Straddle-free `O(log N)` lookup of the fragment containing `visible_row_offset`.
    ///
    /// Returns `Ok(Some((fragment, local_visible_row_offset)))` or `Ok(None)` if out of bounds.
    ///
    /// Safety invariants:
    /// - If `manifest_lsm.visible_rows` is `None` (any fragment has unknown visible-row count),
    ///   returns an `InvalidInput` error signaling callers to use Lance's exact fallback row-count
    ///   resolution (never returns an approximate offset).
    /// - Clean L2 path binary-searches Superblock `l2_leaves` directly (1 parallel RTT cold, 1 rGET warm).
    /// - Delta-overlaid path partitions along `l2_packs` and `l2_leaves` directly from the Superblock
    ///   (zero extra L2 footer reads).
    pub async fn lookup_fragment_by_row_offset(
        &self,
        manifest: &Manifest,
        target_offset: u64,
    ) -> Result<Option<(Fragment, u64)>> {
        self.lookup_fragment_by_row_offset_projected(manifest, target_offset, None)
            .await
    }

    /// Projected `O(log N)` lookup of the fragment containing `target_offset`.
    ///
    /// Pure column-scoped deltas (`touches_row_spine == false`) preserve exact `l2_leaves`
    /// prefix sums, so narrow `take` / `limit` / `offset` stays `O(log N)` with 0 delta scans
    /// even when hundreds of unrelated embedding groups sit uncompacted in L0/L1!
    pub async fn lookup_fragment_by_row_offset_projected(
        &self,
        manifest: &Manifest,
        target_offset: u64,
        projected_field_ids: Option<&[i32]>,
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
                    let mut f = frag.clone();
                    filter_fragment_files(&mut f, projected_field_ids);
                    return Ok(Some((f, target_offset - cursor)));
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
        if !loaded_sb.inline_fragments.is_empty() && frag_root.l2_packs.is_empty() {
            let all = self
                .resolve_all_fragments_projected(manifest, projected_field_ids)
                .await?;
            let mut cursor = 0u64;
            for frag in all {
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

        // Check if any L1/L0 delta mutates RowSpine (row counts / deletions / fragment existence).
        let any_spine_delta = frag_root.l1_runs.iter().any(|run| {
            run.partitions
                .iter()
                .any(|p| p.touches_row_spine || p.touched_field_ids.is_empty())
        }) || lsm.frag_l0_tail.iter().any(|e| {
            e.touches_row_spine || e.touched_field_ids.is_empty()
        });
        let any_relevant_delta = frag_root.l1_runs.iter().any(|run| {
            run.partitions
                .iter()
                .any(|p| sst_delta_is_relevant(p, projected_field_ids))
        }) || lsm
            .frag_l0_tail
            .iter()
            .any(|e| l0_entry_is_relevant(e, projected_field_ids));

        // Clean RowSpine O(log N) super-fast path:
        // Zero row-spine deltas -> `l2_leaves` prefix sums are 100% authoritative!
        if !any_spine_delta && !frag_root.l2_leaves.is_empty() {
            if frag_root
                .l2_leaves
                .iter()
                .any(|l| l.has_unknown_visible_rows)
            {
                return Err(Error::invalid_input(
                    "L2 leaf has unknown visible_rows; fallback required",
                ));
            }
            let leaf_pos = frag_root.l2_leaves.partition_point(|l| {
                l.visible_rows_prefix_sum + l.leaf_visible_rows <= target_offset
            });
            let leaf = frag_root.l2_leaves.get(leaf_pos).ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "Superblock l2_leaves offset out of bounds",
                )
            })?;
            let pack = frag_root
                .l2_packs
                .get(leaf.pack_idx as usize)
                .ok_or_else(|| {
                    Error::corrupt_file_named(
                        "manifest_lsm",
                        format!("L2 leaf references invalid pack_idx {}", leaf.pack_idx),
                    )
                })?;
            let obj = pack.object.as_ref().ok_or_else(|| {
                Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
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
            let pack_leaf_start = frag_root
                .l2_leaves
                .partition_point(|l| l.pack_idx < leaf.pack_idx);
            let local_tile_idx = leaf_pos.saturating_sub(pack_leaf_start);
            let local_in_leaf = target_offset.saturating_sub(leaf.visible_rows_prefix_sum);
            let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
                .two_dim
                .coalesce_gap_bytes;

            // If there are relevant column-scoped deltas for this projection, resolve the frag_id
            // from RowSpine first and delegate to `lookup_fragment_projected` for exact delta merge.
            if any_relevant_delta {
                let Some((spine_frag, local_off)) = lookup_pack_leaf_by_offset_projected(
                    &store,
                    &full_path,
                    pack,
                    local_tile_idx,
                    leaf,
                    local_in_leaf,
                    Some(&[]),
                    coalesce_gap,
                    &self.sst_cache,
                )
                .await?
                else {
                    return Ok(None);
                };
                let full_proj = self
                    .lookup_fragment_projected(manifest, spine_frag.id, projected_field_ids)
                    .await?;
                return Ok(full_proj.map(|f| (f, local_off)));
            }

            if let Some((mut frag, local_off)) = lookup_pack_leaf_by_offset_projected(
                &store,
                &full_path,
                pack,
                local_tile_idx,
                leaf,
                local_in_leaf,
                projected_field_ids,
                coalesce_gap,
                &self.sst_cache,
            )
            .await?
            {
                inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                if !frag_root.l2_field_group_packs.is_empty() {
                    let fid = frag.id;
                    let mut map = HashMap::with_capacity(1);
                    map.insert(fid, frag);
                    self.join_supplemental_fg_packs_for_ids(
                        manifest,
                        loaded_sb.effective_base_id,
                        &frag_root.l2_field_group_packs,
                        &frag_root.l2_leaves,
                        &[fid],
                        projected_field_ids,
                        &mut map,
                    )
                    .await?;
                    frag = map.remove(&fid).expect("inserted");
                }
                filter_fragment_files(&mut frag, projected_field_ids);
                return Ok(Some((frag, local_off)));
            }
            return Ok(None);
        }

        // Partition frag_id space into disjoint intervals defined by `l2_packs` plus gaps:
        //   Region 2*i     : frag_ids strictly before pack[i].min_frag_id (and > pack[i-1].max_frag_id)
        //   Region 2*i + 1 : pack[i] interval [pack[i].min_frag_id, pack[i].max_frag_id]
        //   Region 2*M     : frag_ids strictly after pack[M-1].max_frag_id
        #[derive(Clone, Copy)]
        enum RegionKind {
            Gap {
                lower_excl: Option<u64>,
                upper_excl: Option<u64>,
            },
            L2Pack(usize),
        }

        let mut regions = Vec::with_capacity(frag_root.l2_packs.len() * 2 + 1);
        for i in 0..frag_root.l2_packs.len() {
            let lower_excl = if i == 0 {
                None
            } else {
                Some(frag_root.l2_packs[i - 1].max_frag_id)
            };
            let upper_excl = Some(frag_root.l2_packs[i].min_frag_id);
            regions.push(RegionKind::Gap {
                lower_excl,
                upper_excl,
            });
            regions.push(RegionKind::L2Pack(i));
        }
        let tail_lower = frag_root.l2_packs.last().map(|p| p.max_frag_id);
        regions.push(RegionKind::Gap {
            lower_excl: tail_lower,
            upper_excl: None,
        });

        let id_in_region = |fid: u64, region: RegionKind| -> bool {
            match region {
                RegionKind::Gap {
                    lower_excl,
                    upper_excl,
                } => lower_excl.is_none_or(|lo| fid > lo) && upper_excl.is_none_or(|hi| fid < hi),
                RegionKind::L2Pack(i) => {
                    let p = &frag_root.l2_packs[i];
                    fid >= p.min_frag_id && fid <= p.max_frag_id
                }
            }
        };

        let range_overlaps_region = |min_id: u64, max_id: u64, region: RegionKind| -> bool {
            match region {
                RegionKind::Gap {
                    lower_excl,
                    upper_excl,
                } => {
                    lower_excl.is_none_or(|lo| max_id > lo)
                        && upper_excl.is_none_or(|hi| min_id < hi)
                }
                RegionKind::L2Pack(i) => {
                    let p = &frag_root.l2_packs[i];
                    min_id <= p.max_frag_id && max_id >= p.min_frag_id
                }
            }
        };

        // Route L1 partitions to their unique owning region.
        let mut l1_parts_by_region: Vec<Vec<(usize, &pb::SstRef)>> =
            vec![Vec::new(); regions.len()];
        let mut chrono_seq = 0usize;
        for run in &frag_root.l1_runs {
            for part in &run.partitions {
                let mut matched = Vec::new();
                for (r_idx, &region) in regions.iter().enumerate() {
                    if range_overlaps_region(part.min_frag_id, part.max_frag_id, region) {
                        matched.push(r_idx);
                    }
                }
                if matched.len() != 1 {
                    let all = self
                        .resolve_all_fragments_projected(manifest, projected_field_ids)
                        .await?;
                    let mut cursor = 0u64;
                    for frag in all {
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

        // Open spilled L0 delta SST metadata concurrently (0 GETs when SstCache is warm).
        struct OpenedDeltaSst {
            chrono_seq: usize,
            effective_base_id: Option<u32>,
            store: Arc<ObjectStore>,
            full_path: Path,
            meta: CachedSstMeta,
        }

        let mut l0_inline_by_region: Vec<Vec<(usize, pb::LsmFragDeltaAction)>> =
            vec![Vec::new(); regions.len()];
        let mut spilled_l0_specs: Vec<(usize, &pb::SstRef)> = Vec::new();
        for entry in &lsm.frag_l0_tail {
            match &entry.payload {
                Some(pb::l0_entry::Payload::InlineDelta(delta)) => {
                    for act in &delta.frag_actions {
                        for (r_idx, &region) in regions.iter().enumerate() {
                            if id_in_region(act.frag_id, region) {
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
                let meta = open_sst_meta(
                    &store,
                    &full_path,
                    sst,
                    &resolved.content_hash,
                    resolved.file_size_bytes,
                    Some(&self.sst_cache),
                )
                .await?;
                Ok::<OpenedDeltaSst, Error>(OpenedDeltaSst {
                    chrono_seq: cseq,
                    effective_base_id: resolved.effective_base_id,
                    store,
                    full_path,
                    meta,
                })
            })
            .collect();
        let opened_spilled_l0: Vec<OpenedDeltaSst> = stream::iter(open_l0_futs)
            .buffered(LSM_READ_CONCURRENCY)
            .try_collect()
            .await?;

        // Partition each spilled L0 delta leaf across regions without fetching non-straddling leaves.
        let mut region_l0_spilled_leaves: Vec<Vec<(usize, usize)>> =
            vec![Vec::new(); regions.len()];
        let mut region_l0_delta_vis = vec![0i128; regions.len()];
        let mut region_boundary_reads: Vec<(usize, usize)> = Vec::new();

        for (sst_i, opened) in opened_spilled_l0.iter().enumerate() {
            for (leaf_i, dl) in opened.meta.leaf_dir.iter().enumerate() {
                if dl.has_unknown_visible_rows {
                    return Err(Error::invalid_input(
                        "Spilled L0 delta leaf has unknown visible_rows; fallback required",
                    ));
                }
                let mut matched = Vec::new();
                for (r_idx, &region) in regions.iter().enumerate() {
                    if range_overlaps_region(dl.min_frag_id, dl.max_frag_id, region) {
                        matched.push(r_idx);
                    }
                }
                if matched.len() == 1 {
                    region_l0_delta_vis[matched[0]] += i128::from(dl.visible_rows_delta);
                    region_l0_spilled_leaves[matched[0]].push((sst_i, leaf_i));
                } else if !matched.is_empty() {
                    region_boundary_reads.push((sst_i, leaf_i));
                }
            }
        }

        if !region_boundary_reads.is_empty() {
            let boundary_futs: Vec<_> = region_boundary_reads
                .into_iter()
                .map(|(sst_i, leaf_i)| {
                    let opened = &opened_spilled_l0[sst_i];
                    let dl = &opened.meta.leaf_dir[leaf_i];
                    async move {
                        let batch = fetch_leaf_batch_cached(
                            &opened.store,
                            &opened.full_path,
                            dl.offset,
                            dl.length,
                            &dl.content_hash,
                            Some(&self.sst_cache),
                        )
                        .await?;
                        let mut acts =
                            materialize_frag_delta_batch(&batch, &opened.meta.layout_dict)?;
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
                    for (r_idx, &region) in regions.iter().enumerate() {
                        if id_in_region(act.frag_id, region) {
                            l0_inline_by_region[r_idx].push((cseq, act));
                            break;
                        }
                    }
                }
            }
        }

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

        // Find the unique region containing `target_offset` in O(num_packs) CPU!
        let mut cursor = 0u64;
        for (r_idx, &region) in regions.iter().enumerate() {
            let base_vis: i128 = match region {
                RegionKind::Gap { .. } => 0,
                RegionKind::L2Pack(i) => {
                    let pack = &frag_root.l2_packs[i];
                    if pack.has_unknown_visible_rows {
                        return Err(Error::invalid_input(
                            "L2 pack has unknown visible_rows; fallback required",
                        ));
                    }
                    i128::from(pack.visible_rows.unwrap_or(0))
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
                        .map(|&(sst_i, leaf_i)| {
                            let opened = &opened_spilled_l0[sst_i];
                            let dl = &opened.meta.leaf_dir[leaf_i];
                            async move {
                                let batch = fetch_leaf_batch_cached(
                                    &opened.store,
                                    &opened.full_path,
                                    dl.offset,
                                    dl.length,
                                    &dl.content_hash,
                                    Some(&self.sst_cache),
                                )
                                .await?;
                                let mut acts =
                                    materialize_frag_delta_batch(&batch, &opened.meta.layout_dict)?;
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

                    let mut by_id: HashMap<u64, Fragment> = HashMap::new();
                    for (_, act) in tagged {
                        let fid = act.frag_id;
                        let prev = by_id.remove(&fid);
                        if let Some(next) = apply_frag_action_to_state(prev, act)? {
                            by_id.insert(fid, next);
                        }
                    }
                    let mut ordered: Vec<Fragment> = by_id.into_values().collect();
                    ordered.sort_by_key(|f| f.id);
                    let mut c = 0u64;
                    for mut frag in ordered {
                        let vis = fragment_visible_rows(&frag)?.unwrap_or(0);
                        if local_in_region < c + vis {
                            filter_fragment_files(&mut frag, projected_field_ids);
                            return Ok(Some((frag, local_in_region - c)));
                        }
                        c += vis;
                    }
                    return Ok(None);
                }
                RegionKind::L2Pack(pack_idx) => {
                    let pack = &frag_root.l2_packs[pack_idx];
                    let pack_leaves: Vec<&pb::LsmFlatLeafPtr> = frag_root
                        .l2_leaves
                        .iter()
                        .filter(|l| l.pack_idx as usize == pack_idx)
                        .collect();
                    let obj = pack.object.as_ref().ok_or_else(|| {
                        Error::corrupt_file_named("manifest_lsm", "L2 pack missing object")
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

                    // Fast path: 0 overlapping L1/L0 deltas in this pack -> binary search Superblock
                    // `pack_leaves` directly with 1 parallel RTT (`dict + leaf`)!
                    if l1_parts_by_region[r_idx].is_empty()
                        && l0_inline_by_region[r_idx].is_empty()
                        && region_l0_spilled_leaves[r_idx].is_empty()
                    {
                        let mut c = 0u64;
                        let mut target_leaf = None;
                        for leaf in &pack_leaves {
                            if local_in_region < c + leaf.leaf_visible_rows {
                                target_leaf = Some((*leaf, c));
                                break;
                            }
                            c += leaf.leaf_visible_rows;
                        }
                        let Some((leaf, leaf_start_vis)) = target_leaf else {
                            return Ok(None);
                        };
                        let local_tile_idx = pack_leaves
                            .iter()
                            .position(|l| l.offset == leaf.offset)
                            .unwrap_or(0);
                        let local_in_leaf = local_in_region.saturating_sub(leaf_start_vis);
                        let coalesce_gap = LsmConfig::from_manifest_config(&manifest.config)
                            .two_dim
                            .coalesce_gap_bytes;
                        if let Some((mut frag, local_off)) = lookup_pack_leaf_by_offset_projected(
                            &store,
                            &full_path,
                            pack,
                            local_tile_idx,
                            leaf,
                            local_in_leaf,
                            projected_field_ids,
                            coalesce_gap,
                            &self.sst_cache,
                        )
                        .await?
                        {
                            inherit_fragment_base_id(&mut frag, resolved.effective_base_id);
                            if !frag_root.l2_field_group_packs.is_empty() {
                                let fid = frag.id;
                                let mut map = HashMap::with_capacity(1);
                                map.insert(fid, frag);
                                self.join_supplemental_fg_packs_for_ids(
                                    manifest,
                                    loaded_sb.effective_base_id,
                                    &frag_root.l2_field_group_packs,
                                    &frag_root.l2_leaves,
                                    &[fid],
                                    projected_field_ids,
                                    &mut map,
                                )
                                .await?;
                                frag = map.remove(&fid).expect("inserted");
                            }
                            filter_fragment_files(&mut frag, projected_field_ids);
                            return Ok(Some((frag, local_off)));
                        }
                        return Ok(None);
                    }

                    // Delta-overlaid L2 pack: open overlapping L1 delta SST headers concurrently,
                    // then prune delta leaves against Superblock `pack_leaves` boundaries!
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
                            let pmeta = open_sst_meta(
                                &pstore,
                                &ppath,
                                part,
                                &pres.content_hash,
                                pres.file_size_bytes,
                                Some(&self.sst_cache),
                            )
                            .await?;
                            Ok::<OpenedDeltaSst, Error>(OpenedDeltaSst {
                                chrono_seq: cseq,
                                effective_base_id: pres.effective_base_id,
                                store: pstore,
                                full_path: ppath,
                                meta: pmeta,
                            })
                        })
                        .collect();
                    let opened_l1: Vec<OpenedDeltaSst> = stream::iter(open_l1_futs)
                        .buffered(LSM_READ_CONCURRENCY)
                        .try_collect()
                        .await?;

                    // Sub-intervals of this L2 pack:
                    //   sub 2*i     = gap strictly before pack_leaves[i]
                    //   sub 2*i + 1 = pack_leaves[i] [min_frag_id, max_frag_id]
                    //   sub 2*N     = gap strictly after last leaf
                    let num_leaves = pack_leaves.len();
                    let num_subs = num_leaves * 2 + 1;
                    let sub_for_id = |fid: u64| -> usize {
                        let pos = pack_leaves.partition_point(|l| l.max_frag_id < fid);
                        if pos < num_leaves && fid >= pack_leaves[pos].min_frag_id {
                            pos * 2 + 1
                        } else {
                            pos * 2
                        }
                    };

                    let mut sub_delta_vis = vec![0i128; num_subs];
                    let mut sub_unfetched_leaves: Vec<Vec<(bool, usize, usize)>> =
                        vec![Vec::new(); num_subs];
                    let mut sub_fetched_actions: Vec<Vec<(usize, pb::LsmFragDeltaAction)>> =
                        vec![Vec::new(); num_subs];
                    let mut straddling_reads: Vec<(bool, usize, usize)> = Vec::new();

                    for (cseq, act) in &l0_inline_by_region[r_idx] {
                        let sid = sub_for_id(act.frag_id);
                        let (d, unk) = super::codec::action_visible_rows_delta(act)?;
                        if unk {
                            return Err(Error::invalid_input(
                                "L0 delta action has unknown visible_rows; fallback required",
                            ));
                        }
                        sub_delta_vis[sid] += i128::from(d);
                        sub_fetched_actions[sid].push((*cseq, act.clone()));
                    }

                    for (l1_i, opened) in opened_l1.iter().enumerate() {
                        for (leaf_i, dl) in opened.meta.leaf_dir.iter().enumerate() {
                            if dl.has_unknown_visible_rows {
                                return Err(Error::invalid_input(
                                    "L1 delta leaf has unknown visible_rows; fallback required",
                                ));
                            }
                            let s_lo = sub_for_id(dl.min_frag_id);
                            let s_hi = sub_for_id(dl.max_frag_id);
                            if s_lo == s_hi {
                                sub_delta_vis[s_lo] += i128::from(dl.visible_rows_delta);
                                sub_unfetched_leaves[s_lo].push((true, l1_i, leaf_i));
                            } else {
                                straddling_reads.push((true, l1_i, leaf_i));
                            }
                        }
                    }

                    for &(l0_i, leaf_i) in &region_l0_spilled_leaves[r_idx] {
                        let dl = &opened_spilled_l0[l0_i].meta.leaf_dir[leaf_i];
                        let s_lo = sub_for_id(dl.min_frag_id);
                        let s_hi = sub_for_id(dl.max_frag_id);
                        if s_lo == s_hi {
                            sub_delta_vis[s_lo] += i128::from(dl.visible_rows_delta);
                            sub_unfetched_leaves[s_lo].push((false, l0_i, leaf_i));
                        } else {
                            straddling_reads.push((false, l0_i, leaf_i));
                        }
                    }

                    if !straddling_reads.is_empty() {
                        let straddle_futs: Vec<_> = straddling_reads
                            .into_iter()
                            .map(|(is_l1, idx, leaf_i)| {
                                let opened = if is_l1 {
                                    &opened_l1[idx]
                                } else {
                                    &opened_spilled_l0[idx]
                                };
                                let dl = &opened.meta.leaf_dir[leaf_i];
                                async move {
                                    let batch = fetch_leaf_batch_cached(
                                        &opened.store,
                                        &opened.full_path,
                                        dl.offset,
                                        dl.length,
                                        &dl.content_hash,
                                        Some(&self.sst_cache),
                                    )
                                    .await?;
                                    let mut acts = materialize_frag_delta_batch(
                                        &batch,
                                        &opened.meta.layout_dict,
                                    )?;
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
                                let sid = sub_for_id(act.frag_id);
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

                    let mut c = 0u64;
                    for sid in 0..num_subs {
                        let base_sub_vis = if sid % 2 == 1 {
                            i128::from(pack_leaves[sid / 2].leaf_visible_rows)
                        } else {
                            0
                        };
                        let eff_sub_vis = (base_sub_vis + sub_delta_vis[sid]).max(0) as u64;
                        if local_in_region >= c + eff_sub_vis {
                            c += eff_sub_vis;
                            continue;
                        }

                        // Fetch ONLY this single target L2 leaf + pack dict + unfetched delta leaves concurrently!
                        let target_delta_futs: Vec<_> = sub_unfetched_leaves[sid]
                            .iter()
                            .map(|&(is_l1, idx, leaf_i)| {
                                let opened = if is_l1 {
                                    &opened_l1[idx]
                                } else {
                                    &opened_spilled_l0[idx]
                                };
                                let dl = &opened.meta.leaf_dir[leaf_i];
                                async move {
                                    let batch = fetch_leaf_batch_cached(
                                        &opened.store,
                                        &opened.full_path,
                                        dl.offset,
                                        dl.length,
                                        &dl.content_hash,
                                        Some(&self.sst_cache),
                                    )
                                    .await?;
                                    let mut acts = materialize_frag_delta_batch(
                                        &batch,
                                        &opened.meta.layout_dict,
                                    )?;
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

                        let mut by_id: HashMap<u64, Fragment> = HashMap::new();
                        let delta_batches = if sid % 2 == 1 {
                            let target_leaf = pack_leaves[sid / 2];
                            let leaf_slice = [target_leaf];
                            let (mut base_frags, batches) = tokio::try_join!(
                                self.read_frag_base_pack_projected_inner(
                                    manifest,
                                    loaded_sb.effective_base_id,
                                    pack,
                                    &leaf_slice,
                                    projected_field_ids,
                                ),
                                delta_fetch_fut
                            )?;
                            self.join_supplemental_fg_packs_into_slice(
                                manifest,
                                loaded_sb.effective_base_id,
                                &frag_root.l2_field_group_packs,
                                target_leaf.min_frag_id,
                                target_leaf.max_frag_id,
                                projected_field_ids,
                                &mut base_frags,
                            )
                            .await?;
                            for frag in base_frags {
                                by_id.insert(frag.id, frag);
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

                        let mut ordered: Vec<Fragment> = by_id.into_values().collect();
                        ordered.sort_by_key(|f| f.id);
                        for mut frag in ordered {
                            let vis = fragment_visible_rows(&frag)?.unwrap_or(0);
                            if local_in_region < c + vis {
                                filter_fragment_files(&mut frag, projected_field_ids);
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
            let (_meta, batches) = read_whole_sst_leaves(
                &store,
                &full_path,
                sst_ref,
                &resolved.content_hash,
                Some(&self.sst_cache),
            )
            .await?;
            for batch in batches {
                for (key, pb_bytes) in materialize_idx_base_batch(&batch)? {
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
            if !key_range_overlaps_prefix(&sst_ref.min_key, &sst_ref.max_key, &prefix) {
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
            let meta = open_sst_meta(
                &store,
                &full_path,
                sst_ref,
                &resolved.content_hash,
                resolved.file_size_bytes,
                Some(&self.sst_cache),
            )
            .await?;
            for leaf in meta.leaf_dir.iter() {
                if !key_range_overlaps_prefix(&leaf.min_key, &leaf.max_key, &prefix) {
                    continue;
                }
                let batch = fetch_leaf_batch_cached(
                    &store,
                    &full_path,
                    leaf.offset,
                    leaf.length,
                    &leaf.content_hash,
                    Some(&self.sst_cache),
                )
                .await?;
                for (key, pb_bytes) in lookup_idx_base_batch_by_prefix(&batch, &prefix)? {
                    let mut idx = decode_index_metadata_bytes(&pb_bytes, contract)?;
                    inherit_index_base_id(&mut idx, resolved.effective_base_id);
                    by_key.insert(key, idx);
                }
            }
        }

        for run in &idx_root.l1_runs {
            for part in &run.partitions {
                if !key_range_overlaps_prefix(&part.min_key, &part.max_key, &prefix) {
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
                    if key_range_overlaps_prefix(&sst.min_key, &sst.max_key, &prefix) =>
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
        let (_meta, batches) = read_whole_sst_leaves(
            &store,
            &full_path,
            sst_ref,
            &resolved.content_hash,
            Some(&self.sst_cache),
        )
        .await?;
        let mut actions = Vec::new();
        for batch in batches {
            actions.extend(materialize_idx_delta_batch(&batch)?);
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
        let meta = open_sst_meta(
            &store,
            &full_path,
            sst_ref,
            &resolved.content_hash,
            resolved.file_size_bytes,
            Some(&self.sst_cache),
        )
        .await?;
        for leaf in meta.leaf_dir.iter() {
            if let Some(prefix) = prefix_filter
                && !key_range_overlaps_prefix(&leaf.min_key, &leaf.max_key, prefix)
            {
                continue;
            }
            let batch = fetch_leaf_batch_cached(
                &store,
                &full_path,
                leaf.offset,
                leaf.length,
                &leaf.content_hash,
                Some(&self.sst_cache),
            )
            .await?;
            let actions = materialize_idx_delta_batch(&batch)?;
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
            self.load_schema(manifest).await?;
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
            self.load_recent_tx_index(manifest, &loaded_sb).await?;
            let r = resolve_nested_ref(sb_base, tx_ref, &manifest.base_paths)?;
            out.meta_objects
                .insert((r.effective_base_id, r.relative_path));
        }

        let record_obj = |meta_objects: &mut HashSet<(Option<u32>, String)>,
                          parent_base: Option<u32>,
                          obj: Option<&pb::RelativeObjectRef>|
         -> Result<()> {
            let obj = obj.ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    "Missing metadata object in reachable file graph",
                )
            })?;
            let r = resolve_nested_ref(parent_base, obj, &manifest.base_paths)?;
            meta_objects.insert((r.effective_base_id, r.relative_path));
            Ok(())
        };

        if let Some(frag_root) = &loaded_sb.superblock.frag_root {
            for pack in &frag_root.l2_packs {
                record_obj(&mut out.meta_objects, sb_base, pack.object.as_ref())?;
            }
            for fg_pack in &frag_root.l2_field_group_packs {
                record_obj(&mut out.meta_objects, sb_base, fg_pack.object.as_ref())?;
            }
            for run in &frag_root.l1_runs {
                for sst in &run.partitions {
                    record_obj(&mut out.meta_objects, sb_base, sst.object.as_ref())?;
                }
            }
        }
        if let Some(idx_root) = &loaded_sb.superblock.idx_root {
            for sst in &idx_root.l2_base {
                record_obj(&mut out.meta_objects, sb_base, sst.object.as_ref())?;
            }
            for run in &idx_root.l1_runs {
                for sst in &run.partitions {
                    record_obj(&mut out.meta_objects, sb_base, sst.object.as_ref())?;
                }
            }
        }
        for entry in lsm.frag_l0_tail.iter().chain(lsm.idx_l0_tail.iter()) {
            let payload = entry.payload.as_ref().ok_or_else(|| {
                Error::corrupt_file_named(
                    "manifest_lsm",
                    format!("Missing payload for L0 sequence {}", entry.seq),
                )
            })?;
            if let pb::l0_entry::Payload::SpilledSst(sst) = payload {
                record_obj(&mut out.meta_objects, None, sst.object.as_ref())?;
            }
        }

        out.fragments = self.resolve_all_fragments(manifest).await?;
        if out.fragments.len() as u64 != lsm.total_fragments {
            return Err(Error::corrupt_file_named(
                "manifest_lsm",
                format!(
                    "Incomplete reachability at version {}: expected {} fragments, found {}",
                    manifest.version,
                    lsm.total_fragments,
                    out.fragments.len()
                ),
            ));
        }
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
        Some(pb::lsm_frag_delta_action::Action::PatchDataFiles(patch)) => {
            for file in &mut patch.added_files {
                if file.base_id.is_none() {
                    file.base_id = Some(base_id);
                }
            }
            if let Some(del) = &mut patch.deletion_file
                && del.base_id.is_none()
            {
                del.base_id = Some(base_id);
            }
        }
        _ => {}
    }
}

pub(crate) fn delta_is_relevant(
    touched_field_ids: &[i32],
    touches_row_spine: bool,
    projected_field_ids: Option<&[i32]>,
) -> bool {
    let Some(proj) = projected_field_ids else {
        return true;
    };
    if touches_row_spine {
        return true;
    }
    if touched_field_ids.is_empty() {
        return true;
    }
    if proj.is_empty() {
        return false;
    }
    touched_field_ids.iter().any(|f| proj.contains(f))
}

fn sst_delta_is_relevant(sst: &pb::SstRef, projected_field_ids: Option<&[i32]>) -> bool {
    delta_is_relevant(
        &sst.touched_field_ids,
        sst.touches_row_spine,
        projected_field_ids,
    )
}

fn l0_entry_is_relevant(entry: &pb::L0Entry, projected_field_ids: Option<&[i32]>) -> bool {
    delta_is_relevant(
        &entry.touched_field_ids,
        entry.touches_row_spine,
        projected_field_ids,
    )
}

fn merge_supplemental_file_into_fragment(frag: &mut Fragment, df: crate::format::DataFile) {
    if frag.files.iter().any(|existing| existing.path == df.path) {
        return;
    }
    if let Some(pos) = frag
        .files
        .iter()
        .position(|existing| existing.fields == df.fields)
    {
        frag.files[pos] = df;
    } else {
        frag.files.push(df);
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
/// sorted ascending by `frag_id`.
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
    out.sort_by_key(|a| a.frag_id);
    Ok(out)
}

fn key_range_overlaps_prefix(min_key: &[u8], max_key: &[u8], prefix: &[u8]) -> bool {
    if max_key < prefix {
        return false;
    }
    if min_key.len() >= prefix.len() && &min_key[..prefix.len()] > prefix {
        return false;
    }
    true
}
