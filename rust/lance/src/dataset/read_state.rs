// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Cohesive, commit-free readable table state shared across committed and
//! uncommitted (staged) operations.
//!
//! [`ReadState`] bundles the four narrow read primitives —
//! [`FragmentReadContext`], [`IndexCatalog`], [`IndexCaches`], and optional
//! read-only [`CommitHistory`] — together with the cached [`TableFilterSchema`].
//! It holds no [`Dataset`] backdoor, no publication authority, and no sentinel
//! manifest versions.

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use futures::{FutureExt, StreamExt, TryStreamExt, stream};
use itertools::Itertools;
use lance_core::cache::LanceCache;
use lance_core::datatypes::{Projectable, Projection, Schema};
use lance_core::utils::address::RowAddress;
use lance_core::utils::deletion::DeletionVector;
use lance_core::{Error, Result};
use lance_file::reader::FileReaderOptions;
use lance_io::object_store::ObjectStore;
use lance_table::format::{BasePath, DeletionFile, Fragment, IndexMetadata, Manifest};
use lance_table_runtime::caches::{CacheScope, DSMetadataCache};
use lance_table_runtime::{CommitHistory, FragmentReadContext, TableStorage};
use object_store::path::Path;
use roaring::RoaringBitmap;

use super::scanner::{Scanner, TableFilterSchema};
use crate::Dataset;
use crate::index::loading::{IndexCaches, IndexCatalog, OpenedVectorIndexCache};
use crate::session::Session;
use crate::session::index_caches::DSIndexCache;

/// Immutable, commit-free readable state of a Lance table.
///
/// Represents either a committed table version or a private uncommitted state
/// inside a [`super::StagedTransaction`]. Ordinary and staged operations share
/// constructors and implementations over `ReadState` / [`IntoReadState`].
///
/// Carries no publication authority, no synthetic manifest versions, and no
/// backdoor handle to [`Dataset`].
#[derive(Clone)]
pub struct ReadState {
    pub(crate) read_ctx: Arc<FragmentReadContext>,
    pub(crate) catalog: IndexCatalog,
    pub(crate) caches: IndexCaches,
    pub(crate) history: Option<CommitHistory>,
    pub(crate) filter_schema: Arc<TableFilterSchema>,
}

impl fmt::Debug for ReadState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("ReadState");
        s.field("uri", &self.read_ctx.storage().uri)
            .field("base", &self.read_ctx.storage().base)
            .field("base_version", &self.base_version())
            .field("committed", &self.is_committed());
        if let CacheScope::Uncommitted(id) = self.read_ctx.cache_scope() {
            s.field("private_scope_id", id);
        }
        s.finish()
    }
}

impl Projectable for ReadState {
    fn schema(&self) -> &Schema {
        self.read_ctx.schema()
    }
}

impl From<&Dataset> for ReadState {
    fn from(dataset: &Dataset) -> Self {
        dataset.read_state()
    }
}

impl From<Dataset> for ReadState {
    fn from(dataset: Dataset) -> Self {
        Self::from_committed(&dataset)
    }
}

/// Conversion into a shared [`ReadState`] so ordinary ([`Dataset`]) and staged
/// ([`ReadState`]) callers share a single constructor and implementation.
pub trait IntoReadState {
    fn into_read_state(self) -> Arc<ReadState>;
}

impl IntoReadState for Arc<ReadState> {
    fn into_read_state(self) -> Arc<ReadState> {
        self
    }
}

impl IntoReadState for &Arc<ReadState> {
    fn into_read_state(self) -> Arc<ReadState> {
        self.clone()
    }
}

impl IntoReadState for ReadState {
    fn into_read_state(self) -> Arc<ReadState> {
        Arc::new(self)
    }
}

impl IntoReadState for Arc<Dataset> {
    fn into_read_state(self) -> Arc<ReadState> {
        self.read_state_arc()
    }
}

impl IntoReadState for &Arc<Dataset> {
    fn into_read_state(self) -> Arc<ReadState> {
        self.read_state_arc()
    }
}

impl IntoReadState for Dataset {
    fn into_read_state(self) -> Arc<ReadState> {
        Arc::new(ReadState::from_committed(&self))
    }
}

impl IntoReadState for &Dataset {
    fn into_read_state(self) -> Arc<ReadState> {
        Arc::new(ReadState::from_committed(self))
    }
}

impl ReadState {
    /// Wrap a committed [`Dataset`] as a commit-free [`ReadState`] without
    /// retaining `Dataset` or publication authority.
    pub(crate) fn from_committed(dataset: &Dataset) -> Self {
        let read_ctx = Arc::new(dataset.table_view().read_context());
        Self {
            read_ctx,
            catalog: dataset.index_catalog(),
            caches: dataset.index_caches(),
            history: Some(dataset.commit_history()),
            filter_schema: dataset.filter_schema.clone(),
        }
    }

    /// Construct a private uncommitted [`ReadState`] from a committed base
    /// dataset and an in-memory `(Manifest, Vec<IndexMetadata>)` pair.
    pub(crate) fn from_uncommitted(
        base: &Dataset,
        manifest: Arc<Manifest>,
        indices: Arc<Vec<IndexMetadata>>,
    ) -> Self {
        let storage = Arc::new(base.table_state.to_storage());
        let read_budget = base.table_view().read_context().read_budget().cloned();
        let read_ctx = Arc::new(FragmentReadContext::from_uncommitted(
            storage,
            manifest,
            base.table_state.file_reader_options.clone(),
            read_budget,
        ));
        Self {
            read_ctx,
            catalog: IndexCatalog::InMemory(indices),
            caches: IndexCaches {
                session: base.session.clone(),
                index_cache: base.index_cache.clone(),
                opened_vector_indices: Arc::default(),
                fts_coverage_withdrawals: Arc::default(),
            },
            history: Some(base.commit_history()),
            filter_schema: Default::default(),
        }
    }

    /// Underlying commit-free [`FragmentReadContext`].
    pub fn read_context(&self) -> &FragmentReadContext {
        &self.read_ctx
    }

    /// Shared handle to the underlying [`FragmentReadContext`].
    pub fn read_context_arc(&self) -> &Arc<FragmentReadContext> {
        &self.read_ctx
    }

    /// Read-only index metadata catalog for this state.
    pub(crate) fn index_catalog(&self) -> &IndexCatalog {
        &self.catalog
    }

    /// Shared/isolated session and index caches for this state.
    pub(crate) fn index_caches(&self) -> &IndexCaches {
        &self.caches
    }

    /// Optional read-only committed history up to [`Self::base_version`], used
    /// only by historical provenance and committed-table serialization checks.
    pub(crate) fn commit_history(&self) -> Option<&CommitHistory> {
        self.history.as_ref()
    }

    /// Whether this read state represents a published, committed table version.
    pub fn is_committed(&self) -> bool {
        self.read_ctx.is_committed()
    }

    /// Committed version number, or `None` for a private uncommitted state.
    pub fn committed_version(&self) -> Option<u64> {
        self.read_ctx
            .is_committed()
            .then(|| self.read_ctx.version())
    }

    /// Committed version this read state either is or was derived from.
    pub fn base_version(&self) -> u64 {
        self.history
            .as_ref()
            .map(|h| h.base_version)
            .unwrap_or_else(|| self.read_ctx.version())
    }

    /// Version and cache-isolation tag for snapshot-keyed caches (e.g., `RowIdIndexKey`).
    pub(crate) fn cache_version_and_etag(&self) -> (u64, Option<Cow<'_, str>>) {
        match self.read_ctx.cache_scope() {
            CacheScope::Committed { version, e_tag } => {
                (*version, e_tag.as_deref().map(Cow::Borrowed))
            }
            CacheScope::Uncommitted(scope_id) => (
                self.base_version(),
                Some(Cow::Owned(format!("uncommitted:{scope_id}"))),
            ),
        }
    }

    /// Table URI.
    pub fn uri(&self) -> &str {
        self.read_ctx.storage().uri.as_str()
    }

    /// Table schema.
    pub fn schema(&self) -> &Schema {
        self.read_ctx.schema()
    }

    /// Table manifest.
    pub fn manifest(&self) -> &Manifest {
        self.read_ctx
            .manifest()
            .expect("ReadState is always manifest-backed")
    }

    /// Shared table manifest handle.
    pub(crate) fn manifest_arc(&self) -> &Arc<Manifest> {
        self.read_ctx
            .manifest()
            .expect("ReadState is always manifest-backed")
    }

    /// All live fragments in this read state.
    pub fn fragments(&self) -> &Arc<Vec<Fragment>> {
        &self.manifest().fragments
    }

    /// Find a fragment by ID in this read state.
    pub fn find_fragment(&self, fragment_id: u64) -> Option<&Fragment> {
        self.manifest()
            .fragments
            .iter()
            .find(|fragment| fragment.id == fragment_id)
    }

    /// Look up fragments matching sorted, deduplicated fragment IDs in this read state.
    pub(crate) fn fragments_from_ordered_ids(&self, ids: &[u32]) -> Vec<Option<&Fragment>> {
        let mut results = Vec::with_capacity(ids.len());
        let mut frag_iter = self.manifest().fragments.iter().peekable();
        for &id in ids {
            let id = u64::from(id);
            while let Some(frag) = frag_iter.peek() {
                if frag.id < id {
                    frag_iter.next();
                } else {
                    break;
                }
            }
            if let Some(frag) = frag_iter.peek()
                && frag.id == id
            {
                results.push(Some(*frag));
            } else {
                results.push(None);
            }
        }
        results
    }

    pub(crate) fn get_fragment_metadata_from_ids(
        &self,
        fragment_ids: &[u32],
    ) -> Result<Vec<Fragment>> {
        let mut normalized = fragment_ids.to_vec();
        normalized.sort_unstable();
        normalized.dedup();
        normalized
            .iter()
            .zip(self.fragments_from_ordered_ids(&normalized))
            .map(|(id, fragment)| {
                fragment.cloned().ok_or_else(|| {
                    Error::invalid_input(format!("Fragment id {} does not exist", id))
                })
            })
            .collect()
    }

    pub(crate) fn get_existing_fragment_metadata_from_ids(
        &self,
        fragment_ids: &[u32],
    ) -> Vec<Fragment> {
        let mut normalized = fragment_ids.to_vec();
        normalized.sort_unstable();
        normalized.dedup();
        self.fragments_from_ordered_ids(&normalized)
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    /// Iterate over all live fragments in manifest order.
    pub fn iter_fragments(&self) -> impl Iterator<Item = &Fragment> {
        self.manifest().fragments.iter()
    }

    pub(crate) async fn count_rows_in_fragments(&self, fragment_ids: &[u32]) -> Result<usize> {
        let fragments = self.get_fragment_metadata_from_ids(fragment_ids)?;
        self.count_rows_in_fragment_list(&fragments).await
    }

    pub(crate) async fn count_rows_in_existing_fragments(
        &self,
        fragment_ids: &[u32],
    ) -> Result<usize> {
        let fragments = self.get_existing_fragment_metadata_from_ids(fragment_ids);
        self.count_rows_in_fragment_list(&fragments).await
    }

    async fn count_rows_in_fragment_list(&self, fragments: &[Fragment]) -> Result<usize> {
        let counts = futures::future::try_join_all(
            fragments.iter().map(|frag| self.read_ctx.live_rows(frag)),
        )
        .await?;
        Ok(counts.into_iter().sum())
    }

    /// Resolve the object store and full path for a data file in this read state.
    pub(crate) async fn resolve_data_file_location(
        &self,
        data_file: &lance_table::format::DataFile,
    ) -> Result<(Arc<ObjectStore>, Path)> {
        self.storage()
            .resolve_data_file_location(data_file, self.base_paths())
            .await
    }

    /// Bitmap of live fragment IDs in this read state.
    pub fn fragment_bitmap(&self) -> &Arc<RoaringBitmap> {
        self.read_ctx.fragment_bitmap()
    }

    /// Number of live fragments in this read state.
    pub fn count_fragments(&self) -> usize {
        self.manifest().fragments.len()
    }

    /// Registered base paths in this read state.
    pub fn base_paths(&self) -> &HashMap<u32, BasePath> {
        self.read_ctx.base_paths()
    }

    /// Table configuration map in this read state.
    pub fn config(&self) -> &HashMap<String, String> {
        &self.manifest().config
    }

    /// Commit-free storage bindings for this table.
    pub fn storage(&self) -> &Arc<TableStorage> {
        self.read_ctx.storage()
    }

    /// Primary object store for this table.
    pub fn object_store(&self) -> &ObjectStore {
        &self.read_ctx.storage().object_store
    }

    /// Metadata cache for this table.
    pub(crate) fn metadata_cache(&self) -> &DSMetadataCache {
        &self.read_ctx.storage().metadata_cache
    }

    /// Optional file reader options attached to this read state.
    pub(crate) fn file_reader_options(&self) -> Option<&Arc<FileReaderOptions>> {
        self.read_ctx.file_reader_options()
    }

    /// Return a shallow clone of this read state with updated file reader options.
    pub(crate) fn with_file_reader_options(&self, options: Option<Arc<FileReaderOptions>>) -> Self {
        Self {
            read_ctx: Arc::new((*self.read_ctx).clone().with_file_reader_options(options)),
            catalog: self.catalog.clone(),
            caches: self.caches.clone(),
            history: self.history.clone(),
            filter_schema: self.filter_schema.clone(),
        }
    }

    /// Primary data directory path.
    pub fn data_dir(&self) -> Path {
        self.storage().data_dir()
    }

    /// Primary indices directory path.
    pub fn indices_dir(&self) -> Path {
        self.storage().indices_dir()
    }

    /// Primary deletions directory path.
    pub fn deletions_dir(&self) -> Path {
        self.storage()
            .base
            .clone()
            .join(lance_table::io::deletion::DELETIONS_DIR)
    }

    /// Resolve the object store for a specific base path (or the primary store when `None`).
    pub(crate) async fn object_store_for_base(
        &self,
        base_id: Option<u32>,
    ) -> Result<Arc<ObjectStore>> {
        self.storage().object_store(base_id, self.base_paths()).await
    }

    /// Resolve the object store holding an index segment's files.
    pub(crate) async fn object_store_for_index(
        &self,
        index: &IndexMetadata,
    ) -> Result<Arc<ObjectStore>> {
        self.object_store_for_base(index.base_id).await
    }

    /// Resolve the indices directory for an index segment (primary or shallow-cloned base).
    pub(crate) fn indice_files_dir(&self, index: &IndexMetadata) -> Result<Path> {
        self.storage().indice_files_dir(index, self.base_paths())
    }

    /// Dataset-scoped index cache.
    pub(crate) fn index_cache(&self) -> &Arc<DSIndexCache> {
        &self.caches.index_cache
    }

    /// Opened vector index cache (shared for committed, isolated for uncommitted).
    pub(crate) fn opened_vector_indices(&self) -> &OpenedVectorIndexCache {
        &self.caches.opened_vector_indices
    }

    /// Index listing cache scoped to this read state.
    pub(crate) fn index_listing_cache(&self) -> Option<LanceCache> {
        match (&self.catalog, self.read_ctx.cache_scope()) {
            (IndexCatalog::Committed(catalog), CacheScope::Committed { .. }) => catalog
                .index_listing_cache_for_manifest(self.manifest_arc(), &self.caches.index_cache)
                .map(|cache| cache.with_key_prefix(self.read_ctx.manifest_path().as_ref())),
            (_, CacheScope::Uncommitted(scope_id)) => Some(
                self.caches
                    .index_cache
                    .with_key_prefix(&format!("uncommitted:{scope_id}")),
            ),
            _ => None,
        }
    }

    /// Create a read-only [`crate::index::IndexSegmentBuilder`] over this read state.
    pub fn index_segment_builder<'a>(
        &self,
        columns: &[&str],
        index_type: lance_index::IndexType,
        params: &'a dyn crate::index::IndexParams,
    ) -> crate::index::IndexSegmentBuilder<'a> {
        crate::index::IndexSegmentBuilder::for_read_state(
            self.clone(),
            columns,
            index_type,
            params,
        )
    }

    /// Shared session.
    pub fn session(&self) -> Arc<Session> {
        self.caches.session.clone()
    }

    /// Empty projection into this read state's schema.
    pub fn empty_projection(self: &Arc<Self>) -> Projection {
        Projection::empty(self.clone())
    }

    /// Full projection into this read state's schema.
    pub fn full_projection(self: &Arc<Self>) -> Projection {
        Projection::full(self.clone())
    }

    /// Scope row-visibility and stable row-ID caches in `cache` to this read state.
    pub(crate) fn row_visibility_cache_in<'a>(
        &'a self,
        cache: &'a LanceCache,
    ) -> (Cow<'a, LanceCache>, u64, Option<Cow<'a, str>>) {
        let (scoped, e_tag) = self.read_ctx.row_visibility_cache(cache);
        let version = match self.read_ctx.cache_scope() {
            CacheScope::Committed { version, .. } => *version,
            CacheScope::Uncommitted(_) => self.base_version(),
        };
        (scoped, version, e_tag.map(Cow::Borrowed))
    }

    /// Scope row-visibility and stable row-ID caches in `index_cache` to this read state.
    pub(crate) fn row_visibility_cache(&self) -> (Cow<'_, LanceCache>, u64, Option<Cow<'_, str>>) {
        self.row_visibility_cache_in(&self.caches.index_cache)
    }

    /// Read and cache the deletion vector referenced by `deletion_file` on this read state.
    pub(crate) async fn read_deletion_file(
        &self,
        fragment_id: u64,
        deletion_file: &DeletionFile,
    ) -> Result<Arc<DeletionVector>> {
        lance_table_runtime::io::deletion::read_deletion_file_from_storage(
            self.storage(),
            fragment_id,
            deletion_file,
            self.base_paths(),
        )
        .await
    }

    /// Count rows matching an optional SQL filter on this read state.
    pub async fn count_rows(&self, filter: Option<String>) -> Result<usize> {
        if let Some(filter) = filter {
            let mut scanner = self.scan_ref();
            scanner.filter(&filter)?;
            Ok(scanner.count_rows().await? as usize)
        } else {
            self.count_all_rows().await
        }
    }

    /// Count all live rows in this read state without running a scan plan.
    pub async fn count_all_rows(&self) -> Result<usize> {
        self.read_ctx.count_rows().await
    }

    /// Take rows by logical offset from this read state.
    pub async fn take(
        &self,
        row_indices: &[u64],
        projection: impl Into<super::ProjectionRequest>,
    ) -> Result<arrow_array::RecordBatch> {
        super::take::take_on_snapshot(self, row_indices, projection.into(), None, None).await
    }

    /// Stream rows in logical offset ranges from this read state.
    pub(crate) fn take_scan(
        &self,
        row_ranges: std::pin::Pin<
            Box<dyn futures::Stream<Item = Result<std::ops::Range<u64>>> + Send>,
        >,
        projection: Arc<Schema>,
        batch_readahead: usize,
    ) -> super::scanner::DatasetRecordBatchStream {
        super::take::take_scan_on_snapshot(self, row_ranges, projection, batch_readahead)
    }

    /// Sample `n` random rows from this read state (or from `fragment_ids` when provided).
    pub async fn sample(
        &self,
        n: usize,
        projection: &Schema,
        fragment_ids: Option<&[u32]>,
    ) -> Result<arrow_array::RecordBatch> {
        match fragment_ids {
            None => {
                let num_rows = self.count_all_rows().await?;
                let offsets = super::sample_row_offsets(&mut rand::rng(), num_rows, n);
                self.take(&offsets, projection.clone()).await
            }
            Some(fragment_ids) => {
                if fragment_ids.is_empty() {
                    return Err(Error::invalid_input(
                        "Dataset::sample does not accept an empty fragment_ids list".to_string(),
                    ));
                }
                let selected_fragments = self.get_fragment_metadata_from_ids(fragment_ids)?;
                let num_rows = self.count_rows_in_fragment_list(&selected_fragments).await?;
                let offsets = super::sample_row_offsets(&mut rand::rng(), num_rows, n);
                self.take_offsets_in_fragments(&selected_fragments, &offsets, projection)
                    .await
            }
        }
    }

    /// The rows at `offsets`, counted over the live rows of `fragment_ids`, or
    /// of the whole read state when `None`.
    pub(crate) async fn take_offsets(
        &self,
        offsets: &[u64],
        projection: &Schema,
        fragment_ids: Option<&[u32]>,
    ) -> Result<arrow_array::RecordBatch> {
        match fragment_ids {
            None => self.take(offsets, projection.clone()).await,
            Some(fragment_ids) => {
                let fragments = self.get_fragment_metadata_from_ids(fragment_ids)?;
                self.take_offsets_in_fragments(&fragments, offsets, projection)
                    .await
            }
        }
    }

    async fn take_offsets_in_fragments(
        &self,
        fragments: &[Fragment],
        offsets: &[u64],
        projection: &Schema,
    ) -> Result<arrow_array::RecordBatch> {
        let row_addrs = self
            .row_offsets_to_row_addresses_in_fragments(fragments, offsets)
            .await?;
        let read_state = Arc::new(self.clone());
        let projection = Arc::new(
            super::ProjectionRequest::from(projection.clone())
                .into_projection_plan_for(read_state.clone())?,
        );
        super::take::TakeBuilder::try_new_from_snapshot_addresses(
            read_state, row_addrs, projection,
        )?
        .execute()
        .await
    }

    pub(crate) async fn row_offsets_to_row_addresses_in_fragments(
        &self,
        fragments: &[Fragment],
        offsets: &[u64],
    ) -> Result<Vec<u64>> {
        lance_table_runtime::take::row_offsets_to_row_addresses_in_fragments_with_context(
            &self.read_ctx,
            fragments,
            offsets,
        )
        .await
    }

    /// Take rows by stable row ID (or row address when stable row IDs are disabled).
    pub async fn take_rows(
        &self,
        row_ids: &[u64],
        projection: impl Into<super::ProjectionRequest>,
    ) -> Result<arrow_array::RecordBatch> {
        super::take::take_rows_on_snapshot(self, row_ids, projection.into()).await
    }

    /// Create a [`super::take::TakeBuilder`] reading this read state by row ID.
    pub fn take_builder(
        self: &Arc<Self>,
        row_ids: &[u64],
        projection: impl Into<super::ProjectionRequest>,
    ) -> Result<super::take::TakeBuilder> {
        super::take::TakeBuilder::try_new_from_snapshot_ids(
            self.clone(),
            row_ids.to_vec(),
            projection.into(),
        )
    }

    async fn filter_addr_or_ids(&self, addr_or_ids: &[u64], addrs: &[u64]) -> Result<Vec<u64>> {
        if addr_or_ids.len() != addrs.len() {
            return Err(Error::internal(format!(
                "filter_addr_or_ids: addr_or_ids has {} entries but addrs has {}",
                addr_or_ids.len(),
                addrs.len()
            )));
        }
        if addrs.is_empty() {
            return Ok(Vec::new());
        }

        let mut perm = permutation::sort(addrs);
        let sorted_addrs = perm.apply_slice(addrs);
        let referenced_frag_ids = sorted_addrs
            .iter()
            .map(|addr| RowAddress::from(*addr).fragment_id())
            .dedup()
            .collect::<Vec<_>>();
        let frags = self.fragments_from_ordered_ids(&referenced_frag_ids);
        let dv_futs = frags
            .iter()
            .map(|frag| match frag {
                Some(frag) => match &frag.deletion_file {
                    Some(del_file) => {
                        let frag_id = frag.id;
                        async move {
                            Result::Ok(Some(self.read_deletion_file(frag_id, del_file).await?))
                        }
                        .boxed()
                    }
                    None => std::future::ready(Result::Ok(None)).boxed(),
                },
                None => std::future::ready(Result::Ok(None)).boxed(),
            })
            .collect::<Vec<_>>();
        let dvs = stream::iter(dv_futs)
            .buffered(self.object_store().io_parallelism())
            .try_collect::<Vec<_>>()
            .await?;

        let mut filtered_sorted_addrs = Vec::with_capacity(sorted_addrs.len());
        let mut sorted_addr_iter = sorted_addrs.into_iter().map(RowAddress::from);
        let mut next_addr = sorted_addr_iter.next().unwrap();
        let mut exhausted = false;

        for ((frag, dv), frag_id) in frags.iter().zip(dvs).zip(referenced_frag_ids.iter()) {
            if frag.is_some() {
                if let Some(dv) = dv.as_ref() {
                    for deleted in dv.to_sorted_iter() {
                        while next_addr.fragment_id() == *frag_id
                            && next_addr.row_offset() < deleted
                        {
                            filtered_sorted_addrs.push(Some(u64::from(next_addr)));
                            if let Some(next) = sorted_addr_iter.next() {
                                next_addr = next;
                            } else {
                                exhausted = true;
                                break;
                            }
                        }
                        if exhausted {
                            break;
                        }
                        if next_addr.fragment_id() != *frag_id {
                            break;
                        }
                        if next_addr.row_offset() == deleted {
                            filtered_sorted_addrs.push(None);
                            if let Some(next) = sorted_addr_iter.next() {
                                next_addr = next;
                            } else {
                                exhausted = true;
                                break;
                            }
                        }
                    }
                }
                if exhausted {
                    break;
                }
                while next_addr.fragment_id() == *frag_id {
                    filtered_sorted_addrs.push(Some(u64::from(next_addr)));
                    if let Some(next) = sorted_addr_iter.next() {
                        next_addr = next;
                    } else {
                        break;
                    }
                }
            } else {
                while next_addr.fragment_id() == *frag_id {
                    filtered_sorted_addrs.push(None);
                    if let Some(next) = sorted_addr_iter.next() {
                        next_addr = next;
                    } else {
                        break;
                    }
                }
            }
        }

        perm.apply_inv_slice_in_place(&mut filtered_sorted_addrs);
        Ok(addr_or_ids
            .iter()
            .zip(filtered_sorted_addrs)
            .filter_map(|(addr_or_id, maybe_addr)| maybe_addr.map(|_| *addr_or_id))
            .collect())
    }

    pub(crate) async fn filter_deleted_ids(&self, ids: &[u64]) -> Result<Vec<u64>> {
        let (ids, addresses) =
            if let Some(row_id_index) = super::rowids::get_row_id_index_on_snapshot(self).await? {
                let mut live_ids = Vec::with_capacity(ids.len());
                let mut addresses = Vec::with_capacity(ids.len());
                for id in ids {
                    if let Some(address) = row_id_index.get(*id)? {
                        live_ids.push(*id);
                        addresses.push(u64::from(address));
                    }
                }
                (Cow::Owned(live_ids), Cow::Owned(addresses))
            } else {
                (Cow::Borrowed(ids), Cow::Borrowed(ids))
            };

        self.filter_addr_or_ids(&ids, &addresses).await
    }

    /// Whether physical row selection is supported by this read state's manifest.
    pub fn supports_physical_row_selection(&self) -> bool {
        super::fragment_slice::supports_physical_row_selection(self.manifest())
    }

    /// Committed [`super::SnapshotIdentity`], or `None` for uncommitted read states.
    pub fn snapshot_identity(&self) -> Option<super::SnapshotIdentity> {
        super::SnapshotIdentity::for_read_context(self.read_context())
    }

    /// MemWAL index details if MemWAL is initialized on this read state.
    pub(crate) async fn mem_wal_index_details(
        &self,
    ) -> Result<Option<lance_index::mem_wal::MemWalIndexDetails>> {
        let Some(index_meta) = crate::index::loading::load_all_indices_on_snapshot(self)
            .await?
            .iter()
            .find(|idx| idx.name == lance_index::mem_wal::MEM_WAL_INDEX_NAME)
            .cloned()
        else {
            return Ok(None);
        };
        lance_index::mem_wal::load_mem_wal_index_details(index_meta).map(Some)
    }

    /// Create a [`Scanner`] reading this read state.
    pub fn scan(&self) -> Scanner {
        Scanner::from_read_state(Arc::new(self.clone()))
    }

    /// Create a [`Scanner`] reading this read state (convenience when borrowing `&ReadState`).
    pub fn scan_ref(&self) -> Scanner {
        Scanner::from_read_state(Arc::new(self.clone()))
    }
}
