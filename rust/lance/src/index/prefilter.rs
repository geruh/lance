// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Secondary Index pre-filter
//!
//! Based on the query, we might have information about which fragment ids and
//! row ids can be excluded from the search.

use std::cell::OnceCell;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use futures::FutureExt;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::future::{BoxFuture, Shared};
use futures::stream;
use lance_core::utils::tokio::spawn_cpu;
use lance_derive::async_trait;
use lance_select::{PreparedRowAddrMask, RowAddrMask, RowAddrSelection, RowAddrTreeMap, RowSetOps};
use lance_table::format::{Fragment, IndexMetadata};
use roaring::RoaringBitmap;
use tokio::join;
use tracing::Instrument;
use tracing::instrument;

use crate::Dataset;
use crate::Result;
use crate::dataset::fragment::FileFragment;
use crate::dataset::rowids::load_row_id_sequence;
use crate::utils::future::SharedPrerequisite;
use lookup::PreparedRowAddrMask as LookupMask;

pub use lance_index::prefilter::{FilterLoader, PreFilter};

pub(crate) mod lookup;
/// Query-owned completion and a lock-free result for synchronous scoring.
/// Neither the task nor its result retains the DatasetPreFilter owner.
pub(super) struct MembershipPreparation {
    result: Arc<OnceLock<Option<Arc<PreparedRowAddrMask>>>>,
    completion: Option<Shared<BoxFuture<'static, ()>>>,
}

impl MembershipPreparation {
    fn start(proof: Option<impl FnOnce() -> Option<PreparedRowAddrMask> + Send + 'static>) -> Self {
        let result = Arc::new(OnceLock::new());
        let Some(proof) = proof else {
            let _ = result.set(None);
            return Self {
                result,
                completion: None,
            };
        };
        let destination = result.clone();
        let task = tokio::spawn(async move {
            let prepared = spawn_cpu(move || Ok::<_, crate::Error>(proof())).await?;
            let _ = destination.set(prepared.map(Arc::new));
            Ok::<_, crate::Error>(())
        });
        let destination = result.clone();
        let completion = async move {
            match task.await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%error, "optional membership preparation failed"),
                Err(error) => tracing::warn!(%error, "optional membership preparation task failed"),
            }
            // Publish fallback before notifying any waiter, including on panic.
            if destination.get().is_none() {
                let _ = destination.set(None);
            }
        }
        .boxed()
        .shared();
        Self {
            result,
            completion: Some(completion),
        }
    }

    async fn wait_ready(&self) {
        if let Some(completion) = &self.completion {
            completion.clone().await;
        }
    }
}

/// Prepares the exact interval view of `inner`'s final mask once per query.
///
/// When `inner` is the query's dataset filter itself, the preparation lives in
/// that filter's query-level cell and is shared by every index segment that
/// searches with it. A mask-equivalent wrapper with a final mask of its own,
/// such as a segment ownership filter, keeps a cell of its own; the parallel
/// probes of that segment share the wrapper and so share its preparation.
struct QueryMembershipPreFilter {
    inner: Arc<dyn PreFilter>,
    dataset: Option<Arc<DatasetPreFilter>>,
    own: tokio::sync::OnceCell<MembershipPreparation>,
    partition_row_counts: Box<dyn Fn() -> Vec<usize> + Send + Sync>,
}

impl QueryMembershipPreFilter {
    fn preparation(&self) -> &tokio::sync::OnceCell<MembershipPreparation> {
        self.dataset
            .as_ref()
            .map_or(&self.own, |dataset| &dataset.query_membership)
    }
}

#[async_trait]
impl PreFilter for QueryMembershipPreFilter {
    async fn wait_for_ready(&self) -> Result<()> {
        let preparation = self
            .preparation()
            .get_or_try_init(|| async {
                // The cell belongs to this exact final-mask owner. Probes
                // share its readiness, even when preparation is declined.
                self.inner.wait_for_ready().await?;
                // No await between starting and publishing the shared task: a
                // cancelled first waiter must not start another CPU proof.
                let proof = PreparedRowAddrMask::prepare(
                    self.inner.mask(),
                    std::iter::once_with(|| (self.partition_row_counts)()).flatten(),
                );
                Ok::<_, crate::Error>(MembershipPreparation::start(proof))
            })
            .await?;
        preparation.wait_ready().await;
        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    fn selects_nothing(&self) -> bool {
        self.inner.selects_nothing()
    }

    fn needs_partition_row_ids(&self) -> bool {
        self.inner.needs_partition_row_ids()
    }

    fn is_empty_for(&self, rows: &RowAddrTreeMap) -> bool {
        self.inner.is_empty_for(rows)
    }

    fn deletions_only(&self) -> bool {
        self.inner.deletions_only()
    }

    fn mask(&self) -> Arc<RowAddrMask> {
        self.inner.mask()
    }

    fn prepared_mask(&self) -> Option<Arc<PreparedRowAddrMask>> {
        self.preparation()
            .get()
            .and_then(|preparation| preparation.result.get())
            .and_then(Clone::clone)
    }

    fn is_mask_equivalent(&self) -> bool {
        self.inner.is_mask_equivalent()
    }

    fn filter_row_ids<'a>(&self, row_ids: Box<dyn Iterator<Item = &'a u64> + 'a>) -> Vec<u64> {
        self.inner.filter_row_ids(row_ids)
    }

    fn filter_row_offsets_into(&self, row_ids: &[u64], out: &mut Vec<u32>) {
        self.inner.filter_row_offsets_into(row_ids, out);
    }
}

/// Hash of a fragment set for mask cache keys, so masks restricted to different
/// fragment sets do not share an entry. `RoaringBitmap` doesn't implement `Hash`,
/// so the sorted ids are hashed.
fn fragment_set_hash(fragments: &RoaringBitmap) -> u64 {
    let mut hasher = DefaultHasher::new();
    for fragment_id in fragments.iter() {
        fragment_id.hash(&mut hasher);
    }
    hasher.finish()
}

/// Maximum number of candidate stable row IDs for which `DatasetPreFilter` and
/// `SegmentFilter` resolve liveness/ownership directly via `resolve_row_ids`
/// instead of materializing a full-table deletion/ownership mask.
const SCOPED_ROW_ID_PREFILTER_LIMIT: u64 = 16_384;

/// Deferred deletion/ownership parameters evaluated lazily inside `wait_for_ready()`
/// once `filtered_ids` has resolved. When `filtered_ids` is a selective `AllowList`,
/// this validates only the matched rows/fragments instead of scanning every fragment
/// in the dataset.
pub(super) struct DeferredDeletionMask {
    dataset: Arc<Dataset>,
    fragments: RoaringBitmap,
    restrict_to_fragments: bool,
    force_address_domain: bool,
}

/// Filter out row ids that we know are not relevant to the query.
///
/// This could be both rows that are deleted or a prefilter
/// that should be applied to the search
///
/// This struct is for internal use only and has no stability guarantees.
pub struct DatasetPreFilter {
    // Expressing these as tasks allows us to start calculating the block list
    // and allow list at the same time we start searching the query.  We will await
    // these tasks only when we've done as much work as we can without them.
    pub(super) deleted_ids: Option<Arc<SharedPrerequisite<Arc<RowAddrMask>>>>,
    pub(super) deferred_deletion: Option<DeferredDeletionMask>,
    pub(super) deferred_init: tokio::sync::Mutex<()>,
    pub(super) restricted_fragments: Option<RoaringBitmap>,
    pub(super) domain_is_address: bool,
    pub(super) filtered_ids: Option<Arc<SharedPrerequisite<Arc<RowAddrMask>>>>,
    // Fragment IDs whose data is still in the index but has been removed from the dataset.
    // Used by FTS merge-on-read to prune stale fragments at search time.
    pub(super) deleted_fragments: Option<RoaringBitmap>,
    // Row addresses whose index entries are stale due to a newer data overlay committed after
    // the index was built. Computed synchronously at plan time and ANDead into the final mask
    // so the index never returns those rows.
    pub(super) overlay_block: Option<Arc<RowAddrMask>>,
    // When the tasks are finished this is the combined filter
    pub(super) final_mask: Mutex<OnceCell<Arc<RowAddrMask>>>,
    pub(super) lookup_mask: OnceLock<LookupMask>,
    pub(super) probed_rows: AtomicUsize,
    // The first guaranteed-work budget, including a rejected None, is query-local.
    // A later delta retains fallback rather than repeating the proof.
    pub(super) query_membership: tokio::sync::OnceCell<MembershipPreparation>,
    // True only when the query prefilter mask was proven exact (no residual
    // recheck needed and not an upper-bound overestimate from e.g. ZoneMap/Bloom).
    pub(super) is_exact_mask: Arc<AtomicBool>,
    // True when `filtered_ids` already filtered out deleted rows and fragments outside
    // `restricted_fragments` during domain translation (e.g. RowAddress AllowList -> RowId).
    pub(super) filter_already_validated: Arc<AtomicBool>,
}

impl DatasetPreFilter {
    /// Attach lazy, query-local preparation only to this exact final-mask owner.
    /// Partition loading still precedes the existing async ready boundary.
    pub(crate) fn with_query_membership(
        self: &Arc<Self>,
        candidate: Arc<dyn PreFilter>,
        partition_row_counts: impl Fn() -> Vec<usize> + Send + Sync + 'static,
    ) -> Arc<dyn PreFilter> {
        let base: Arc<dyn PreFilter> = self.clone();
        if candidate.is_empty()
            || !candidate.is_mask_equivalent()
            || !Arc::ptr_eq(&base, &candidate)
            || self
                .query_membership
                .get()
                .is_some_and(|state| state.result.get().is_some())
        {
            return candidate;
        }
        Arc::new(QueryMembershipPreFilter {
            inner: candidate,
            dataset: Some(self.clone()),
            own: tokio::sync::OnceCell::new(),
            partition_row_counts: Box::new(partition_row_counts),
        })
    }

    /// Attach the same lazy preparation to a mask-equivalent restriction of
    /// this query's filter whose final mask differs from it, such as a segment
    /// ownership filter. The caller must have derived `restricted` from this
    /// query's filter. The wrapper prepares its own final mask once; the
    /// parallel probes of that segment share it.
    pub(crate) fn with_restricted_membership(
        restricted: Arc<dyn PreFilter>,
        partition_row_counts: impl Fn() -> Vec<usize> + Send + Sync + 'static,
    ) -> Arc<dyn PreFilter> {
        if restricted.is_empty() || !restricted.is_mask_equivalent() {
            return restricted;
        }
        Arc::new(QueryMembershipPreFilter {
            inner: restricted,
            dataset: None,
            own: tokio::sync::OnceCell::new(),
            partition_row_counts: Box::new(partition_row_counts),
        })
    }

    pub fn new(
        dataset: Arc<Dataset>,
        indices: &[IndexMetadata],
        filter: Option<Box<dyn FilterLoader>>,
    ) -> Self {
        let filter = filter.map(|filter| filter.load().in_current_span().boxed());
        Self::new_with_filter_future(dataset, indices, filter, false)
    }

    /// Create a prefilter carrying only a query predicate (and optional overlay block),
    /// with no dataset-wide deletion mask. Used when every segment carries its own
    /// cached ownership+deletion mask that will be intersected per segment.
    pub(crate) fn new_filter_only(
        filter: Option<BoxFuture<'static, Result<Arc<RowAddrMask>>>>,
    ) -> Self {
        Self {
            deleted_ids: None,
            deferred_deletion: None,
            deferred_init: tokio::sync::Mutex::new(()),
            restricted_fragments: None,
            domain_is_address: false,
            filtered_ids: filter.map(SharedPrerequisite::spawn),
            deleted_fragments: None,
            overlay_block: None,
            final_mask: Mutex::new(OnceCell::new()),
            lookup_mask: OnceLock::new(),
            probed_rows: AtomicUsize::new(0),
            query_membership: tokio::sync::OnceCell::new(),
            is_exact_mask: Arc::new(AtomicBool::new(false)),
            filter_already_validated: Arc::new(AtomicBool::new(false)),
        }
    }

    /// `force_address_domain` lets the caller request a deletion mask keyed by
    /// physical row address even on a stable-row-id dataset, instead of the
    /// stable-row-id allow list this otherwise builds.
    ///
    /// Most consumers want the stable-row-id mask: it is what
    /// `ScalarIndexExec` et al. translate an address-domain index's own
    /// result into before intersecting (see `row_addr_result_to_row_ids`),
    /// so the two agree. FTS and vector searches instead push this mask
    /// straight into the index's own search as a live [`PreFilter`],
    /// consulted against a physical posting or a partition's stored rows
    /// before any row-id translation happens -- so for an address-domain
    /// segment (the only kind a fresh build produces; see
    /// `INVERTED_ROW_ADDR_DOMAIN_VERSION` and
    /// `VECTOR_ROW_ADDR_DOMAIN_VERSION`) they need the mask in that same
    /// domain, or a row whose stable id coincidentally collides with another
    /// row's physical address (or vice versa) is wrongly admitted or
    /// excluded. A legacy row-id-domain segment still wants the stable-row-id
    /// mask, which is exactly what its own stored values already are.
    pub(crate) fn new_with_filter_future(
        dataset: Arc<Dataset>,
        indices: &[IndexMetadata],
        filter: Option<BoxFuture<'static, Result<Arc<RowAddrMask>>>>,
        force_address_domain: bool,
    ) -> Self {
        let (fragments, all_have_bitmaps) = Self::fragment_coverage_for_indices(&dataset, indices);
        let domain_is_address = force_address_domain || !dataset.manifest.uses_stable_row_ids();
        let restricted_fragments = all_have_bitmaps.then(|| fragments.clone());
        let (deleted_ids, deferred_deletion) = if filter.is_some() {
            match Self::try_classify_deletion_and_ownership_state_sync(
                &dataset,
                &fragments,
                all_have_bitmaps,
            ) {
                Some((missing, dels, needs_restriction))
                    if !missing.is_empty() || !dels.is_empty() || needs_restriction =>
                {
                    if dataset.table_view().cached_fragments().is_some()
                        && dataset.manifest.uses_stable_row_ids()
                        && !force_address_domain
                        && dels.is_empty()
                    {
                        // Resident manifest with stable row IDs and no deletion-file I/O:
                        // build the visibility mask concurrently with scalar/vector I/O and
                        // warm `row_visibility_cache` on the first query.
                        (
                            Self::create_deletion_mask_impl(
                                dataset,
                                fragments,
                                all_have_bitmaps,
                                force_address_domain,
                            )
                            .map(SharedPrerequisite::spawn),
                            None,
                        )
                    } else {
                        (
                            None,
                            Some(DeferredDeletionMask {
                                dataset,
                                fragments,
                                restrict_to_fragments: all_have_bitmaps,
                                force_address_domain,
                            }),
                        )
                    }
                }
                Some(_) => (None, None),
                None => (
                    None,
                    Some(DeferredDeletionMask {
                        dataset,
                        fragments,
                        restrict_to_fragments: all_have_bitmaps,
                        force_address_domain,
                    }),
                ),
            }
        } else {
            (
                Self::create_deletion_mask_impl(
                    dataset,
                    fragments,
                    all_have_bitmaps,
                    force_address_domain,
                )
                .map(SharedPrerequisite::spawn),
                None,
            )
        };
        let filtered_ids = filter.map(SharedPrerequisite::spawn);
        Self {
            deleted_ids,
            deferred_deletion,
            deferred_init: tokio::sync::Mutex::new(()),
            restricted_fragments,
            domain_is_address,
            filtered_ids,
            deleted_fragments: None,
            overlay_block: None,
            final_mask: Mutex::new(OnceCell::new()),
            lookup_mask: OnceLock::new(),
            probed_rows: AtomicUsize::new(0),
            query_membership: tokio::sync::OnceCell::new(),
            is_exact_mask: Arc::new(AtomicBool::new(false)),
            filter_already_validated: Arc::new(AtomicBool::new(false)),
        }
    }

    pub(crate) fn fragment_coverage_for_indices(
        dataset: &Dataset,
        indices: &[IndexMetadata],
    ) -> (RoaringBitmap, bool) {
        let mut fragments = RoaringBitmap::new();
        let all_have_bitmaps = indices.iter().all(|idx| idx.fragment_bitmap.is_some());
        if !all_have_bitmaps {
            if let Some(max_fragment_id) = dataset.manifest.max_fragment_id() {
                fragments.insert_range(0..=max_fragment_id as u32);
            }
        } else {
            indices.iter().for_each(|idx| {
                fragments |= idx.fragment_bitmap.as_ref().unwrap();
            });
        }
        (fragments, all_have_bitmaps)
    }

    /// Synchronously determine whether the manifest and index fragment coverage
    /// require a deletion or fragment-ownership restriction mask without spawning
    /// any background I/O.
    ///
    /// Matches the exact condition under which [`Self::new`] (with `filter = None`)
    /// produces a non-empty prefilter (`!prefilter.is_empty()`).
    pub fn has_deletion_or_ownership_mask(dataset: &Dataset, indices: &[IndexMetadata]) -> bool {
        let (fragments, restrict_to_fragments) =
            Self::fragment_coverage_for_indices(dataset, indices);
        match Self::try_classify_deletion_and_ownership_state_sync(
            dataset,
            &fragments,
            restrict_to_fragments,
        ) {
            Some((missing_frags, frags_with_deletion_files, needs_restriction)) => {
                !missing_frags.is_empty()
                    || !frags_with_deletion_files.is_empty()
                    || needs_restriction
            }
            None => true,
        }
    }

    fn classify_from_bitmap(
        dataset: &Dataset,
        live_bitmap: &RoaringBitmap,
        fragments: &RoaringBitmap,
        restrict_to_fragments: bool,
    ) -> (Vec<u32>, Vec<u32>, bool) {
        let mut missing_frags = Vec::new();
        let mut frags_with_deletion_files = Vec::new();
        let has_deletion_files = dataset.table_view().may_have_deletion_files();
        let needs_restriction = restrict_to_fragments
            && (dataset
                .manifest
                .max_fragment_id
                .is_none_or(|max_id| u64::from(max_id) + 1 != live_bitmap.len())
                || !(live_bitmap - fragments).is_empty());
        for frag_id in fragments.iter() {
            if !live_bitmap.contains(frag_id) {
                missing_frags.push(frag_id);
            } else if has_deletion_files {
                frags_with_deletion_files.push(frag_id);
            }
        }
        (missing_frags, frags_with_deletion_files, needs_restriction)
    }

    fn try_classify_deletion_and_ownership_state_sync(
        dataset: &Dataset,
        fragments: &RoaringBitmap,
        restrict_to_fragments: bool,
    ) -> Option<(Vec<u32>, Vec<u32>, bool)> {
        if let Some(resident) = dataset.table_view().cached_fragments()
            && let Some(live_bitmap) = dataset.table_view().cached_fragment_bitmap()
        {
            // A retired fragment can be absent from both the current manifest and
            // the index bitmap after coverage pruning. The no-mask fast path is
            // safe only if every allocated fragment is still present and covered.
            // Compare cardinalities instead of enumerating historical/reserved IDs.
            // Without a stored high water mark, retired trailing IDs are unknown.
            let live_bitmap = live_bitmap.as_ref();
            let missing_frags: Vec<u32> = (fragments - live_bitmap).iter().collect();
            let needs_restriction = restrict_to_fragments
                && (dataset
                    .manifest
                    .max_fragment_id
                    .is_none_or(|max_id| u64::from(max_id) + 1 != live_bitmap.len())
                    || !live_bitmap.is_subset(fragments));
            let frags_with_deletion_files: Vec<u32> = if resident
                .iter()
                .any(|frag| frag.deletion_file.is_some())
            {
                let mut seen = RoaringBitmap::new();
                resident
                    .iter()
                    .filter_map(|frag| {
                        let id = frag.id as u32;
                        (frag.deletion_file.is_some() && fragments.contains(id) && seen.insert(id))
                            .then_some(id)
                    })
                    .collect()
            } else {
                Vec::new()
            };
            return Some((missing_frags, frags_with_deletion_files, needs_restriction));
        }
        let live_bitmap = dataset.table_view().cached_fragment_bitmap()?;
        Some(Self::classify_from_bitmap(
            dataset,
            live_bitmap,
            fragments,
            restrict_to_fragments,
        ))
    }

    async fn classify_deletion_and_ownership_state_async(
        dataset: &Dataset,
        fragments: &RoaringBitmap,
        restrict_to_fragments: bool,
    ) -> Result<(Vec<u32>, Vec<u32>, bool)> {
        if let Some(state) = Self::try_classify_deletion_and_ownership_state_sync(
            dataset,
            fragments,
            restrict_to_fragments,
        ) {
            return Ok(state);
        }
        let live_bitmap = dataset.resolve_fragment_bitmap().await?;
        Ok(Self::classify_from_bitmap(
            dataset,
            live_bitmap.as_ref(),
            fragments,
            restrict_to_fragments,
        ))
    }

    /// Like [`Self::new_with_filter_future`], but restricted to an explicit
    /// fragment set instead of the union of the indices' fragment bitmaps.
    ///
    /// `combined_fields` needs the intersection of its target columns' coverage: a
    /// cross-field BM25F score is only complete when every column's index holds the
    /// row, so the union [`Self::new`] derives would admit rows that only some
    /// columns cover. Routing through [`Self::create_restricted_deletion_mask`]
    /// keeps the restriction in whichever id space the indices actually store,
    /// stable row ids or row addresses, which a fragment-address block list cannot
    /// do.
    ///
    /// `force_address_domain` has the same meaning as in
    /// [`Self::new_with_filter_future`].
    pub(crate) fn new_restricted_to_fragments(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
        filter: Option<BoxFuture<'static, Result<Arc<RowAddrMask>>>>,
        force_address_domain: bool,
    ) -> Self {
        let domain_is_address = force_address_domain || !dataset.manifest.uses_stable_row_ids();
        let restricted_fragments = Some(fragments.clone());
        let (deleted_ids, deferred_deletion) = if filter.is_some() {
            match Self::try_classify_deletion_and_ownership_state_sync(&dataset, &fragments, true) {
                Some((missing, dels, needs_restriction))
                    if !missing.is_empty() || !dels.is_empty() || needs_restriction =>
                {
                    if dataset.table_view().cached_fragments().is_some()
                        && dataset.manifest.uses_stable_row_ids()
                        && !force_address_domain
                        && dels.is_empty()
                    {
                        (
                            Self::create_deletion_mask_impl(
                                dataset,
                                fragments,
                                true,
                                force_address_domain,
                            )
                            .map(SharedPrerequisite::spawn),
                            None,
                        )
                    } else {
                        (
                            None,
                            Some(DeferredDeletionMask {
                                dataset,
                                fragments,
                                restrict_to_fragments: true,
                                force_address_domain,
                            }),
                        )
                    }
                }
                Some(_) => (None, None),
                None => (
                    None,
                    Some(DeferredDeletionMask {
                        dataset,
                        fragments,
                        restrict_to_fragments: true,
                        force_address_domain,
                    }),
                ),
            }
        } else {
            (
                Self::create_deletion_mask_impl(dataset, fragments, true, force_address_domain)
                    .map(SharedPrerequisite::spawn),
                None,
            )
        };
        let filtered_ids = filter.map(SharedPrerequisite::spawn);
        Self {
            deleted_ids,
            deferred_deletion,
            deferred_init: tokio::sync::Mutex::new(()),
            restricted_fragments,
            domain_is_address,
            filtered_ids,
            deleted_fragments: None,
            overlay_block: None,
            final_mask: Mutex::new(OnceCell::new()),
            lookup_mask: OnceLock::new(),
            probed_rows: AtomicUsize::new(0),
            query_membership: tokio::sync::OnceCell::new(),
            is_exact_mask: Arc::new(AtomicBool::new(false)),
            filter_already_validated: Arc::new(AtomicBool::new(false)),
        }
    }

    #[instrument(level = "debug", skip_all)]
    async fn do_create_deletion_mask(
        dataset: Arc<Dataset>,
        missing_frags: Vec<u32>,
        frags_with_deletion_files: Vec<u32>,
    ) -> Result<Arc<RowAddrMask>> {
        let mut deleted_ids = RowAddrTreeMap::new();
        if !frags_with_deletion_files.is_empty() {
            let ids: Vec<u64> = frags_with_deletion_files
                .iter()
                .copied()
                .map(u64::from)
                .collect();
            let loaded = dataset.table_view().load_fragments(&ids).await?;
            let table = Arc::new(dataset.table_view().to_table());
            let frags_with_dels: Vec<FileFragment> = loaded
                .into_iter()
                .flatten()
                .map(std::borrow::Cow::into_owned)
                .filter(|frag| frag.deletion_file.is_some())
                .map(|frag| FileFragment::from_table(dataset.clone(), table.clone(), frag))
                .collect();
            let mut frag_id_deletion_vectors = stream::iter(frags_with_dels)
                .map(|frag| async move {
                    let frag_id = frag.id() as u32;
                    let dv = frag.get_deletion_vector().await?;
                    Ok::<_, crate::Error>(dv.map(|dv| (frag_id, RoaringBitmap::from(dv.as_ref()))))
                })
                .buffer_unordered(dataset.table_state.storage.io_parallelism());
            while let Some(item) = frag_id_deletion_vectors.try_next().await? {
                if let Some((id, deletion_vector)) = item {
                    deleted_ids.insert_bitmap(id, deletion_vector);
                }
            }
        }

        for frag_id in missing_frags.into_iter() {
            deleted_ids.insert_fragment(frag_id);
        }
        Ok(Arc::new(RowAddrMask::from_block(deleted_ids)))
    }

    /// Keep the live address domain explicit: a staged index can physically
    /// retain rows whose fragments were pruned from its committed coverage.
    async fn do_create_restricted_deletion_mask(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
    ) -> Result<Arc<RowAddrMask>> {
        let ids: Vec<u64> = fragments.iter().map(u64::from).collect();
        let loaded = dataset.table_view().load_fragments(&ids).await?;
        let table = Arc::new(dataset.table_view().to_table());
        let target_frags: Vec<FileFragment> = loaded
            .into_iter()
            .flatten()
            .map(|f| FileFragment::from_table(dataset.clone(), table.clone(), f.into_owned()))
            .collect();
        let mut fragment_rows = stream::iter(target_frags)
            .map(|fragment| async move {
                let id = fragment.id() as u32;
                // Bound every fragment by its physical row count. Even undeleted
                // fragments can later intersect with a block filter or overlay;
                // Full - Partial would expand the entire u32 offset domain.
                let num_rows = fragment.physical_rows().await?;
                let mut live_rows = RoaringBitmap::new();
                live_rows.insert_range(0..num_rows as u32);
                if let Some(deletions) = fragment.get_deletion_vector().await? {
                    live_rows -= &RoaringBitmap::from(deletions.as_ref());
                }
                Ok::<_, crate::Error>((id, live_rows))
            })
            .buffer_unordered(dataset.table_state.storage.io_parallelism());
        let mut allowed = RowAddrTreeMap::new();
        while let Some((id, rows)) = fragment_rows.try_next().await? {
            allowed.insert_bitmap(id, rows);
        }
        Ok(Arc::new(RowAddrMask::from_allowed(allowed)))
    }

    #[instrument(level = "debug", skip_all)]
    pub(crate) async fn do_create_deletion_mask_row_id(
        dataset: Arc<Dataset>,
        restrict_to: Option<RoaringBitmap>,
    ) -> Result<Arc<RowAddrMask>> {
        // The mask is an allow-list of stable row ids. When `restrict_to` is
        // set the iteration is limited to the listed fragments, so the
        // resulting list excludes stable row ids whose *current* physical home
        // is outside the restriction. This is the missing piece for the
        // stable-row-id branch of #6563: without it, the merge_insert UNION
        // (indexed scan ∪ unindexed-fragments scan) sees the same logical row
        // twice — once via the BTREE (which holds the row's stable_row_id) and
        // once via the unindexed scan (which holds the fragment the row now
        // lives in). See issue #6877.
        let restrict_hash = restrict_to.as_ref().map(fragment_set_hash);

        let dataset_clone = dataset.clone();
        let restrict_for_load = restrict_to.clone();
        let load_mask = move || async move {
            // Process fragments in bounded waves so large spilled `RowIdSequence`s
            // from earlier fragments are dropped before subsequent waves load.
            const MAX_VISIBILITY_BATCH_FRAGMENTS: usize = 32;
            let batch_limit = dataset_clone
                .table_state
                .storage
                .as_ref()
                .io_parallelism()
                .clamp(1, MAX_VISIBILITY_BATCH_FRAGMENTS);

            let table = Arc::new(dataset_clone.table_view().to_table());
            let loaded_frags: Vec<FileFragment> = if let Some(allow) = &restrict_for_load {
                let ids: Vec<u64> = allow.iter().map(u64::from).collect();
                dataset_clone
                    .table_view()
                    .load_fragments(&ids)
                    .await?
                    .into_iter()
                    .flatten()
                    .map(|f| {
                        FileFragment::from_table(
                            dataset_clone.clone(),
                            table.clone(),
                            f.into_owned(),
                        )
                    })
                    .collect()
            } else {
                dataset_clone
                    .resolve_fragments()
                    .await?
                    .iter()
                    .map(|f| {
                        FileFragment::from_table(dataset_clone.clone(), table.clone(), f.clone())
                    })
                    .collect()
            };
            let mut frags = loaded_frags.into_iter();

            let mut builder = crate::dataset::rowids::bitmap_builder::RowIdMapBuilder::new();
            let mut scratch = Vec::new();
            loop {
                let wave: Vec<_> = frags.by_ref().take(batch_limit).collect();
                if wave.is_empty() {
                    break;
                }
                let dataset_ref = &dataset_clone;
                let batch = stream::iter(wave)
                    .map(|frag| async move {
                        let row_ids = load_row_id_sequence(dataset_ref, frag.metadata());
                        let deletion_vector = frag.get_deletion_vector();
                        let (row_ids, deletion_vector) = join!(row_ids, deletion_vector);
                        Ok::<_, crate::Error>((row_ids?, deletion_vector?))
                    })
                    .buffer_unordered(batch_limit)
                    .try_collect::<Vec<_>>()
                    .await?;

                // Accumulating the visibility mask is CPU-bound, so run each
                // bounded batch on a blocking thread and drop its `Arc<RowIdSequence>`s
                // before starting the next wave.
                let (next_builder, next_scratch) = spawn_cpu(move || {
                    for (row_ids, deletion_vector) in batch {
                        builder.add_full_sequence_excluding_deletions(
                            row_ids.as_ref(),
                            deletion_vector.as_deref(),
                            &mut scratch,
                        );
                    }
                    Result::Ok((builder, scratch))
                })
                .await?;
                builder = next_builder;
                scratch = next_scratch;
            }

            let allow_list = spawn_cpu(move || Result::Ok(builder.finish(&mut scratch))).await?;

            Ok(RowAddrMask::from_allowed(allow_list))
        };
        let (cache, e_tag) = dataset
            .table_state
            .row_visibility_cache(dataset.manifest(), &dataset.table_state.metadata_cache);
        let key = crate::session::caches::RowAddrMaskKey {
            version: dataset.manifest().version,
            e_tag,
            restrict_hash,
        };
        cache.get_or_insert_with_key(key, load_mask).await
    }

    /// True when the only rows this prefilter removes are deleted rows and rows
    /// outside the indexed fragments: no query filter, no FTS fragment pruning and
    /// no overlay block. `self` is destructured so that a new filter field fails to
    /// compile here until it is accounted for.
    pub(crate) fn only_deletions(&self) -> bool {
        let Self {
            deleted_ids: _,
            deferred_deletion: _,
            deferred_init: _,
            restricted_fragments: _,
            domain_is_address: _,
            filtered_ids,
            deleted_fragments,
            overlay_block,
            final_mask: _,
            lookup_mask: _,
            probed_rows: _,
            query_membership: _,
            is_exact_mask: _,
            filter_already_validated: _,
        } = self;
        filtered_ids.is_none() && deleted_fragments.is_none() && overlay_block.is_none()
    }

    /// Attach an exactness flag written by the filter loader before resolving.
    pub(crate) fn with_exact_mask(mut self, is_exact_mask: Arc<AtomicBool>) -> Self {
        self.is_exact_mask = is_exact_mask;
        self
    }

    /// Attach a flag indicating that `filtered_ids` already enforced live-row
    /// deletion filtering and `restricted_fragments` ownership during translation.
    pub(crate) fn with_validated_filter_flag(mut self, validated: Arc<AtomicBool>) -> Self {
        self.filter_already_validated = validated;
        self
    }

    /// Whether the loaded prefilter mask is proven exact (not an upper-bound
    /// overestimate). Must only be trusted after `wait_for_ready().await`.
    pub(crate) fn is_exact_mask(&self) -> bool {
        self.is_exact_mask.load(Ordering::Acquire)
    }

    /// Non-blocking check for whether all async prerequisites of this prefilter
    /// have already completed.
    pub(crate) fn is_ready(&self) -> bool {
        if self.final_mask.lock().unwrap().get().is_some() {
            return true;
        }
        if self.deferred_deletion.is_some() {
            return false;
        }
        self.filtered_ids
            .as_ref()
            .is_none_or(|prereq| prereq.is_ready())
            && self
                .deleted_ids
                .as_ref()
                .is_none_or(|prereq| prereq.is_ready())
    }

    /// Restrict this already-ready filtered prefilter to one segment's `owned_fragments`
    /// without building a full-segment ownership mask over the entire table.
    ///
    /// Returns `Ok(Some(mask))` when the restriction can be computed cleanly from
    /// `self.mask()` (e.g. empty mask, single-segment/superset base, or selective
    /// `AllowList`), or `Ok(None)` when the caller should fall back to
    /// `segment_ownership_mask`.
    pub(crate) async fn restrict_to_segment(
        &self,
        dataset: &Dataset,
        owned_fragments: &RoaringBitmap,
        address_domain: bool,
    ) -> Result<Option<Arc<RowAddrMask>>> {
        let base_mask = self.mask();
        if mask_selects_nothing(&base_mask) {
            return Ok(Some(base_mask));
        }
        let target_is_address = address_domain || !dataset.manifest.uses_stable_row_ids();
        if self.domain_is_address != target_is_address {
            return Ok(None);
        }
        // Single-segment (or subset-restricted) base already enforced ownership to
        // `restricted ⊆ owned_fragments` and deletions in the same domain.
        if self
            .restricted_fragments
            .as_ref()
            .is_some_and(|restricted| restricted.is_subset(owned_fragments))
        {
            return Ok(Some(base_mask));
        }
        let RowAddrMask::AllowList(rows) = base_mask.as_ref() else {
            return Ok(None);
        };
        if target_is_address {
            let mut filtered = RowAddrTreeMap::new();
            for (&frag_id, selection) in rows.iter() {
                if !owned_fragments.contains(frag_id) {
                    continue;
                }
                match selection {
                    RowAddrSelection::Full => filtered.insert_fragment(frag_id),
                    RowAddrSelection::Partial(bm) if !bm.is_empty() => {
                        filtered.insert_bitmap(frag_id, bm.clone());
                    }
                    RowAddrSelection::Partial(_) => {}
                }
            }
            return Ok(Some(Arc::new(RowAddrMask::from_allowed(filtered))));
        }
        if rows
            .len()
            .is_some_and(|n| n <= SCOPED_ROW_ID_PREFILTER_LIMIT)
            && let Some(id_iter) = rows.row_addrs()
        {
            let ids: Vec<u64> = id_iter.map(u64::from).collect();
            let addrs = crate::dataset::rowids::resolve_row_ids(dataset, &ids, true)
                .await?
                .unwrap_or_default();
            let mut surviving = RowAddrTreeMap::new();
            for (rid, addr) in ids.into_iter().zip(addrs) {
                if let Some(addr) = addr
                    && owned_fragments.contains(addr.fragment_id())
                {
                    surviving.insert(rid);
                }
            }
            return Ok(Some(Arc::new(RowAddrMask::from_allowed(surviving))));
        }
        Ok(None)
    }

    async fn apply_deferred_deletion_mask(
        spec: &DeferredDeletionMask,
        query_mask: Arc<RowAddrMask>,
    ) -> Result<Arc<RowAddrMask>> {
        if mask_selects_nothing(&query_mask) {
            return Ok(query_mask);
        }
        if let RowAddrMask::AllowList(rows) = query_mask.as_ref() {
            if spec.dataset.manifest.uses_stable_row_ids() && !spec.force_address_domain {
                // On a warm handle where the full visibility mask is already cached,
                // intersect in memory instead of re-resolving large candidate lists.
                if rows.len().is_none_or(|n| n > 256) {
                    let (cache, e_tag) = spec.dataset.table_state.row_visibility_cache(
                        spec.dataset.manifest(),
                        &spec.dataset.table_state.metadata_cache,
                    );
                    let key = crate::session::caches::RowAddrMaskKey {
                        version: spec.dataset.manifest().version,
                        e_tag,
                        restrict_hash: spec
                            .restrict_to_fragments
                            .then(|| fragment_set_hash(&spec.fragments)),
                    };
                    if let Some(cached) = cache.get_with_key(&key).await {
                        return Ok(Arc::new(query_mask.intersect_ref(&cached)));
                    }
                }
                if rows
                    .len()
                    .is_some_and(|n| n <= SCOPED_ROW_ID_PREFILTER_LIMIT)
                    && let Some(id_iter) = rows.row_addrs()
                {
                    let ids: Vec<u64> = id_iter.map(u64::from).collect();
                    let addrs = crate::dataset::rowids::resolve_row_ids(&spec.dataset, &ids, true)
                        .await?
                        .unwrap_or_default();
                    let mut surviving = RowAddrTreeMap::new();
                    for (rid, addr) in ids.into_iter().zip(addrs) {
                        if let Some(addr) = addr
                            && (!spec.restrict_to_fragments
                                || spec.fragments.contains(addr.fragment_id()))
                        {
                            surviving.insert(rid);
                        }
                    }
                    return Ok(Arc::new(RowAddrMask::from_allowed(surviving)));
                }
            } else {
                // On a warm handle, reuse the cached address-domain visibility mask
                // instead of rebuilding per-fragment bitmaps on broad filters.
                {
                    let (cache, e_tag) = spec.dataset.table_state.row_visibility_cache(
                        spec.dataset.manifest(),
                        &spec.dataset.table_state.metadata_cache,
                    );
                    let key = crate::session::caches::RowAddrMaskKey {
                        version: spec.dataset.manifest().version,
                        e_tag,
                        restrict_hash: Some(
                            (fragment_set_hash(&spec.fragments) << 1)
                                | spec.restrict_to_fragments as u64,
                        ),
                    };
                    if let Some(cached) = cache.get_with_key(&key).await {
                        return Ok(Arc::new(query_mask.intersect_ref(&cached)));
                    }
                }
                let live_bitmap = spec.dataset.resolve_fragment_bitmap().await?;
                let target_ids: Vec<u64> = rows
                    .iter()
                    .filter_map(|(&frag_id, sel)| {
                        if !live_bitmap.contains(frag_id) {
                            return None;
                        }
                        if spec.restrict_to_fragments && !spec.fragments.contains(frag_id) {
                            return None;
                        }
                        if matches!(sel, RowAddrSelection::Partial(bm) if bm.is_empty()) {
                            return None;
                        }
                        Some(u64::from(frag_id))
                    })
                    .collect();
                if target_ids.is_empty() {
                    return Ok(Arc::new(RowAddrMask::allow_nothing()));
                }
                let loaded = spec
                    .dataset
                    .table_view()
                    .load_fragments(&target_ids)
                    .await?;
                let has_writer_version = spec.dataset.manifest.writer_version.is_some();
                let mut allowed = RowAddrTreeMap::new();
                let mut io_frags: Vec<Fragment> = Vec::new();
                for frag in loaded.into_iter().flatten() {
                    let frag_id = frag.id as u32;
                    let Some(sel) = rows.get(&frag_id) else {
                        continue;
                    };
                    if frag.deletion_file.is_none()
                        && has_writer_version
                        && let Some(num_rows) = frag.physical_rows
                    {
                        let num_rows = num_rows as u64;
                        let live = match sel {
                            RowAddrSelection::Full => {
                                let mut bm = RoaringBitmap::new();
                                bm.insert_range(0..num_rows as u32);
                                bm
                            }
                            RowAddrSelection::Partial(bm) => {
                                let mut bm = bm.clone();
                                if let Ok(end) = u32::try_from(num_rows)
                                    && bm.max().is_some_and(|m| m >= end)
                                {
                                    bm.remove_range(end..);
                                }
                                bm
                            }
                        };
                        if !live.is_empty() {
                            allowed.insert_bitmap(frag_id, live);
                        }
                    } else {
                        io_frags.push(frag.into_owned());
                    }
                }
                if !io_frags.is_empty() {
                    let table = Arc::new(spec.dataset.table_view().to_table());
                    let mut fragment_rows = stream::iter(io_frags.into_iter().map(|frag| {
                        let frag_id = frag.id as u32;
                        let sel = rows.get(&frag_id).cloned();
                        let dataset = spec.dataset.clone();
                        let table = table.clone();
                        async move {
                            let Some(sel) = sel else {
                                return Ok::<_, crate::Error>((frag_id, RoaringBitmap::new()));
                            };
                            let file_frag = FileFragment::from_table(dataset, table, frag.clone());
                            let num_rows = match (has_writer_version, frag.physical_rows) {
                                (true, Some(n)) => n as u64,
                                _ => file_frag.physical_rows().await? as u64,
                            };
                            let mut live = match sel {
                                RowAddrSelection::Full => {
                                    let mut bm = RoaringBitmap::new();
                                    bm.insert_range(0..num_rows as u32);
                                    bm
                                }
                                RowAddrSelection::Partial(mut bm) => {
                                    if let Ok(end) = u32::try_from(num_rows)
                                        && bm.max().is_some_and(|m| m >= end)
                                    {
                                        bm.remove_range(end..);
                                    }
                                    bm
                                }
                            };
                            if !live.is_empty()
                                && frag.deletion_file.is_some()
                                && let Some(deletions) = file_frag.get_deletion_vector().await?
                            {
                                live -= &RoaringBitmap::from(deletions.as_ref());
                            }
                            Ok((frag_id, live))
                        }
                    }))
                    .buffer_unordered(spec.dataset.table_state.storage.io_parallelism());
                    while let Some((frag_id, live)) = fragment_rows.try_next().await? {
                        if !live.is_empty() {
                            allowed.insert_bitmap(frag_id, live);
                        }
                    }
                }
                return Ok(Arc::new(RowAddrMask::from_allowed(allowed)));
            }
        }

        // Fallback for block-lists or very large row-ID allow-lists: build the standard
        // deletion/ownership mask and intersect identically to the eager path.
        if let Some(del_fut) = Self::create_deletion_mask_impl(
            spec.dataset.clone(),
            spec.fragments.clone(),
            spec.restrict_to_fragments,
            spec.force_address_domain,
        ) {
            let del_mask = del_fut.await?;
            return Ok(Arc::new(query_mask.intersect_ref(&del_mask)));
        }
        Ok(query_mask)
    }

    /// Sets the deleted fragment IDs to block during search.
    ///
    /// Used by FTS indices which track fragments that have been removed from the
    /// dataset but whose data is still present in the index (merge-on-read).
    pub fn set_deleted_fragments(&mut self, fragments: RoaringBitmap) {
        self.deleted_fragments = Some(fragments);
    }

    /// Block specific row addresses from index results because their index entries are stale
    /// due to a data overlay committed after the index was built.
    pub fn with_overlay_block(mut self, block: RowAddrMask) -> Self {
        self.overlay_block = Some(Arc::new(block));
        self
    }

    /// Creates a task to load a mask that filters out deleted rows and,
    /// when `restrict_to_fragments` is true, also restricts results to only
    /// the given `fragments`.
    ///
    /// The fragment restriction blocks stale index entries from fragments
    /// whose data changed but whose index was not rewritten. It should be
    /// enabled when `fragments` represents a real index fragment bitmap. It
    /// should be disabled when `fragments` is a conservative fallback (e.g.
    /// when the index has no fragment bitmap).
    ///
    /// The deletion mask is built as a block list (from deletion files) or
    /// an allow list (when stable row ids are in use and fragments have
    /// been removed).
    ///
    /// Returns `None` if it can be synchronously determined that no
    /// filtering is needed.
    pub fn create_deletion_mask(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
    ) -> Option<BoxFuture<'static, Result<Arc<RowAddrMask>>>> {
        Self::create_deletion_mask_impl(dataset, fragments, false, false)
    }

    /// Like [`Self::create_deletion_mask`] but also restricts results to the given
    /// `fragments`, blocking any row from a fragment not in the set.
    ///
    /// `force_address_domain` has the same meaning as in
    /// `Self::new_with_filter_future`.
    pub fn create_restricted_deletion_mask(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
        force_address_domain: bool,
    ) -> Option<BoxFuture<'static, Result<Arc<RowAddrMask>>>> {
        Self::create_deletion_mask_impl(dataset, fragments, true, force_address_domain)
    }

    /// `force_address_domain`: see [`Self::new_with_filter_future`].
    fn create_deletion_mask_impl(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
        restrict_to_fragments: bool,
        force_address_domain: bool,
    ) -> Option<BoxFuture<'static, Result<Arc<RowAddrMask>>>> {
        if let Some((missing_frags, frags_with_deletion_files, needs_restriction)) =
            Self::try_classify_deletion_and_ownership_state_sync(
                &dataset,
                &fragments,
                restrict_to_fragments,
            )
        {
            if missing_frags.is_empty()
                && frags_with_deletion_files.is_empty()
                && !needs_restriction
            {
                return None;
            }
            return Some(Self::build_deletion_mask_future(
                dataset,
                fragments,
                restrict_to_fragments,
                force_address_domain,
                missing_frags,
                frags_with_deletion_files,
            ));
        }

        Some(
            async move {
                let (missing_frags, frags_with_deletion_files, needs_restriction) =
                    Self::classify_deletion_and_ownership_state_async(
                        &dataset,
                        &fragments,
                        restrict_to_fragments,
                    )
                    .await?;
                if missing_frags.is_empty()
                    && frags_with_deletion_files.is_empty()
                    && !needs_restriction
                {
                    return Ok(Arc::new(RowAddrMask::all_rows()));
                }
                Self::build_deletion_mask_future(
                    dataset,
                    fragments,
                    restrict_to_fragments,
                    force_address_domain,
                    missing_frags,
                    frags_with_deletion_files,
                )
                .await
            }
            .boxed(),
        )
    }

    fn build_deletion_mask_future(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
        restrict_to_fragments: bool,
        force_address_domain: bool,
        missing_frags: Vec<u32>,
        frags_with_deletion_files: Vec<u32>,
    ) -> BoxFuture<'static, Result<Arc<RowAddrMask>>> {
        if dataset.manifest.uses_stable_row_ids() && !force_address_domain {
            let restrict_to = if restrict_to_fragments {
                Some(fragments)
            } else {
                None
            };
            Self::do_create_deletion_mask_row_id(dataset, restrict_to).boxed()
        } else {
            // The deletion files, snapshot identity, and fragment scope are immutable.
            async move {
                let (cache, e_tag) = dataset
                    .table_state
                    .row_visibility_cache(dataset.manifest(), &dataset.table_state.metadata_cache);
                let key = crate::session::caches::RowAddrMaskKey {
                    version: dataset.manifest().version,
                    e_tag,
                    // Bit 0 separates the restricted allow list from the unrestricted
                    // block list over the same fragments. A version either uses stable
                    // row ids or not, so these never meet the row-id path's entries.
                    restrict_hash: Some(
                        (fragment_set_hash(&fragments) << 1) | restrict_to_fragments as u64,
                    ),
                };
                let loader_dataset = dataset.clone();
                cache
                    .get_or_insert_with_key(key, move || async move {
                        let mask = Self::load_address_mask(
                            loader_dataset,
                            fragments,
                            restrict_to_fragments,
                            missing_frags,
                            frags_with_deletion_files,
                        )
                        .await?;
                        Ok(Arc::try_unwrap(mask).unwrap_or_else(|mask| (*mask).clone()))
                    })
                    .await
            }
            .boxed()
        }
    }

    fn load_address_mask(
        dataset: Arc<Dataset>,
        fragments: RoaringBitmap,
        restrict_to_fragments: bool,
        missing_frags: Vec<u32>,
        frags_with_deletion_files: Vec<u32>,
    ) -> BoxFuture<'static, Result<Arc<RowAddrMask>>> {
        if restrict_to_fragments {
            Self::do_create_restricted_deletion_mask(dataset, fragments).boxed()
        } else {
            Self::do_create_deletion_mask(dataset, missing_frags, frags_with_deletion_files).boxed()
        }
    }

    fn prepared_lookup(&self, num_rows_lower_bound: usize) -> Option<&LookupMask> {
        if let Some(lookup) = self.lookup_mask.get() {
            return Some(lookup);
        }
        let total = self
            .probed_rows
            .fetch_add(num_rows_lower_bound, Ordering::Relaxed)
            .saturating_add(num_rows_lower_bound);
        (total >= 65536).then(|| {
            self.lookup_mask
                .get_or_init(|| LookupMask::for_probe_rows(self.mask(), total))
        })
    }
}

/// Whether `mask` is known to pass no row: an empty allow list. Block lists
/// never prove this, whatever they hold.
pub(crate) fn mask_selects_nothing(mask: &RowAddrMask) -> bool {
    matches!(mask, RowAddrMask::AllowList(rows) if rows.is_empty())
}

/// Whether a prefilter `mask` can select any row of one index segment.
///
/// `segment_rows`, when it is an allow list of the rows the segment may
/// answer for (the live rows of its covered fragments, in the mask's own
/// domain), decides alone. Otherwise, for address-domain masks, the
/// segment's fragment `coverage` decides by fragment key. With neither (a
/// row-id mask of a segment whose rows are unknown, or unknown coverage)
/// only a globally empty allow list proves emptiness. Emptiness is never
/// claimed where it cannot be proven, so a segment that is kept may still
/// turn out to hold no selectable row; one that is dropped never does.
pub fn prefilter_may_match_segment(
    mask: &RowAddrMask,
    segment_rows: Option<&RowAddrMask>,
    coverage: Option<&RoaringBitmap>,
    address_domain: bool,
) -> bool {
    if let Some(RowAddrMask::AllowList(rows)) = segment_rows {
        return mask.may_select_any(rows);
    }
    if address_domain && let Some(coverage) = coverage {
        return mask.may_select_fragments(coverage);
    }
    !matches!(mask, RowAddrMask::AllowList(rows) if rows.is_empty())
}

#[async_trait]
impl PreFilter for DatasetPreFilter {
    /// Waits for the prefilter to be fully loaded
    ///
    /// The prefilter loads in the background while the rest of the index
    /// search is running.  When you are ready to use the prefilter you
    /// must first call this method to ensure it is fully loaded.  This
    /// allows `filter_row_ids` to be a synchronous method.
    #[instrument(level = "debug", skip(self))]
    async fn wait_for_ready(&self) -> Result<()> {
        if self.final_mask.lock().unwrap().get().is_some() {
            return Ok(());
        }
        if let Some(filtered_ids) = &self.filtered_ids {
            filtered_ids.wait_ready().await?;
        }
        if let Some(spec) = &self.deferred_deletion {
            let _guard = self.deferred_init.lock().await;
            if self.final_mask.lock().unwrap().get().is_some() {
                return Ok(());
            }
            let deleted_fragments = self.deleted_fragments.as_ref().map(|deleted| {
                let mut block_list = RowAddrTreeMap::new();
                for frag_id in deleted.iter() {
                    block_list.insert_fragment(frag_id);
                }
                Arc::new(RowAddrMask::from_block(block_list))
            });
            let mut masks = [
                self.filtered_ids.as_ref().map(|ids| ids.get_ready()),
                deleted_fragments,
                self.overlay_block.clone(),
            ]
            .into_iter()
            .flatten();
            let query_mask = match masks.next() {
                None => Arc::new(RowAddrMask::default()),
                Some(first) => match masks.next() {
                    None => first,
                    Some(second) => {
                        let combined = masks.fold(first.intersect_ref(&second), |acc, mask| {
                            acc.intersect_with(&mask)
                        });
                        Arc::new(combined)
                    }
                },
            };
            let resolved = if self.filter_already_validated.load(Ordering::Acquire)
                && self.deleted_fragments.is_none()
                && self.overlay_block.is_none()
            {
                query_mask
            } else {
                Self::apply_deferred_deletion_mask(spec, query_mask).await?
            };
            let final_mask = self.final_mask.lock().unwrap();
            let _ = final_mask.set(resolved);
            return Ok(());
        }
        let filter_validated = self.filter_already_validated.load(Ordering::Acquire);
        if !filter_validated && let Some(deleted_ids) = &self.deleted_ids {
            deleted_ids.wait_ready().await?;
        }
        let final_mask = self.final_mask.lock().unwrap();
        final_mask.get_or_init(|| {
            // Every mask is shared (with its cache or with this prefilter), so
            // they are intersected by reference and only the result is
            // allocated; a lone mask is handed out as is.
            let deleted_fragments = self.deleted_fragments.as_ref().map(|deleted| {
                let mut block_list = RowAddrTreeMap::new();
                for frag_id in deleted.iter() {
                    block_list.insert_fragment(frag_id);
                }
                Arc::new(RowAddrMask::from_block(block_list))
            });
            let mut masks = [
                self.filtered_ids.as_ref().map(|ids| ids.get_ready()),
                (!filter_validated)
                    .then(|| self.deleted_ids.as_ref().map(|ids| ids.get_ready()))
                    .flatten(),
                deleted_fragments,
                self.overlay_block.clone(),
            ]
            .into_iter()
            .flatten();
            let Some(first) = masks.next() else {
                return Arc::new(RowAddrMask::default());
            };
            let Some(second) = masks.next() else {
                return first;
            };
            let combined = masks.fold(first.intersect_ref(&second), |combined, mask| {
                combined.intersect_with(&mask)
            });
            Arc::new(combined)
        });

        Ok(())
    }

    fn is_empty(&self) -> bool {
        self.deleted_ids.is_none()
            && self.deferred_deletion.is_none()
            && self.filtered_ids.is_none()
            && self.deleted_fragments.is_none()
            && self.overlay_block.is_none()
    }

    fn deletions_only(&self) -> bool {
        self.only_deletions()
    }

    /// Get the row id mask for this prefilter
    fn mask(&self) -> Arc<RowAddrMask> {
        self.final_mask
            .lock()
            .unwrap()
            .get()
            .expect("mask called without call to wait_for_ready")
            .clone()
    }

    fn selects_nothing(&self) -> bool {
        self.final_mask
            .lock()
            .unwrap()
            .get()
            .is_some_and(|mask| mask_selects_nothing(mask))
    }

    fn is_mask_equivalent(&self) -> bool {
        true
    }

    fn prepared_mask(&self) -> Option<Arc<PreparedRowAddrMask>> {
        self.query_membership
            .get()
            .and_then(|preparation| preparation.result.get())
            .and_then(Clone::clone)
    }

    /// Check whether a slice of row ids should be included in a query.
    ///
    /// Returns a vector of indices into the input slice that should be included,
    /// also known as a selection vector.
    ///
    /// This method must be called after `wait_for_ready`
    #[instrument(level = "debug", skip_all)]
    fn filter_row_ids<'a>(&self, row_ids: Box<dyn Iterator<Item = &'a u64> + 'a>) -> Vec<u64> {
        match self.prepared_lookup(row_ids.size_hint().0) {
            Some(mask) => mask.selected_indices(row_ids),
            None => self.mask().selected_indices(row_ids),
        }
    }

    fn filter_row_offsets_into(&self, row_ids: &[u64], out: &mut Vec<u32>) {
        match self.prepared_lookup(row_ids.len()) {
            Some(mask) => mask.selected_offsets_into(row_ids, out),
            None => self.mask().selected_offsets_into(row_ids.iter(), out),
        }
    }
}

#[cfg(test)]
mod test {
    use lance_core::utils::address::RowAddress;
    use lance_select::RowSetOps;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Only an empty allow list selects nothing; a block list, even of
    /// every row the caller knows about, never proves it.
    fn query_mask() -> RowAddrMask {
        RowAddrMask::from_allowed(
            (0..32)
                .flat_map(|key| {
                    (0..32).map(move |offset| u64::from(RowAddress::new_from_parts(key, offset)))
                })
                .collect(),
        )
    }

    fn query_filter(mask: Option<RowAddrMask>) -> Arc<DatasetPreFilter> {
        Arc::new(DatasetPreFilter {
            deleted_ids: None,
            deferred_deletion: None,
            deferred_init: tokio::sync::Mutex::new(()),
            restricted_fragments: None,
            domain_is_address: false,
            filtered_ids: mask
                .map(|mask| SharedPrerequisite::spawn(async move { Ok(Arc::new(mask)) })),
            deleted_fragments: None,
            overlay_block: None,
            final_mask: Mutex::new(OnceCell::new()),
            lookup_mask: OnceLock::new(),
            probed_rows: AtomicUsize::new(0),
            query_membership: tokio::sync::OnceCell::new(),
            is_exact_mask: Arc::new(AtomicBool::new(false)),
            filter_already_validated: Arc::new(AtomicBool::new(false)),
        })
    }

    #[tokio::test]
    async fn query_membership_concurrent_waiters_share_one_proof() {
        let base = query_filter(Some(query_mask()));
        let calls = Arc::new(AtomicUsize::new(0));
        let count_calls = calls.clone();
        let filter = base.with_query_membership(base.clone(), move || {
            count_calls.fetch_add(1, Ordering::SeqCst);
            vec![4096]
        });
        futures::future::join_all((0..32).map(|_| filter.wait_for_ready()))
            .await
            .into_iter()
            .for_each(|result| result.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let prepared = filter.prepared_mask().unwrap();
        assert!(base.query_membership.get().unwrap().completion.is_some());
        for _ in 0..32 {
            assert!(Arc::ptr_eq(&prepared, &filter.prepared_mask().unwrap()));
        }
        let rows = [0, 1, 31, 32, u64::from(RowAddress::new_from_parts(31, 31))];
        assert_eq!(
            prepared.selected_indices(rows.iter()),
            filter.filter_row_ids(Box::new(rows.iter()))
        );
        let owner = Arc::downgrade(&base);
        drop(filter);
        drop(base);
        assert!(
            owner.upgrade().is_none(),
            "the query task must not retain its Dataset owner"
        );
    }

    #[tokio::test]
    async fn query_membership_concurrent_waiters_share_declined_readiness() {
        struct CountingFilter {
            ready_calls: AtomicUsize,
            mask: Arc<RowAddrMask>,
        }

        #[async_trait]
        impl PreFilter for CountingFilter {
            async fn wait_for_ready(&self) -> Result<()> {
                self.ready_calls.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                Ok(())
            }

            fn is_empty(&self) -> bool {
                false
            }

            fn mask(&self) -> Arc<RowAddrMask> {
                self.mask.clone()
            }

            fn is_mask_equivalent(&self) -> bool {
                true
            }

            fn filter_row_ids<'a>(&self, rows: Box<dyn Iterator<Item = &'a u64> + 'a>) -> Vec<u64> {
                self.mask.selected_indices(rows)
            }
        }

        let inner = Arc::new(CountingFilter {
            ready_calls: AtomicUsize::new(0),
            mask: Arc::new(query_mask().also_block([1].into_iter().collect())),
        });
        let filter = DatasetPreFilter::with_restricted_membership(inner.clone(), || {
            panic!("a gap must decline preparation before reading partition counts")
        });
        let results = futures::future::join_all((0..32).map(|_| filter.wait_for_ready())).await;
        for result in results {
            result.unwrap();
        }
        assert_eq!(inner.ready_calls.load(Ordering::SeqCst), 1);
        assert!(filter.prepared_mask().is_none());
        let rows = [0, 1, 2];
        assert_eq!(filter.filter_row_ids(Box::new(rows.iter())), [0, 2]);
    }

    #[tokio::test]
    async fn query_membership_cancelled_first_waiter_keeps_shared_task() {
        let base = query_filter(Some(query_mask()));
        base.wait_for_ready().await.unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let count_calls = calls.clone();
        let filter = base.with_query_membership(base.clone(), move || {
            count_calls.fetch_add(1, Ordering::SeqCst);
            vec![4096]
        });
        {
            let wait = filter.wait_for_ready();
            futures::pin_mut!(wait);
            assert!(futures::poll!(wait.as_mut()).is_pending());
        }
        tokio::time::timeout(Duration::from_secs(2), filter.wait_for_ready())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(filter.prepared_mask().is_some());
    }

    #[tokio::test]
    async fn query_membership_failed_task_publishes_fallback() {
        let preparation = MembershipPreparation::start(Some(|| -> Option<PreparedRowAddrMask> {
            panic!("injected optional proof failure")
        }));
        tokio::time::timeout(
            Duration::from_secs(2),
            futures::future::join_all((0..16).map(|_| preparation.wait_ready())),
        )
        .await
        .unwrap();
        assert!(preparation.result.get().unwrap().is_none());
    }

    #[tokio::test]
    async fn query_membership_low_budget_is_sticky_without_dispatch() {
        let base = query_filter(Some(query_mask()));
        let filter = base.with_query_membership(base.clone(), || vec![1]);
        filter.wait_for_ready().await.unwrap();
        assert!(filter.prepared_mask().is_none());
        let state = base.query_membership.get().unwrap();
        assert!(state.completion.is_none());
        let result = state.result.clone();
        let later = base.with_query_membership(base.clone(), || {
            panic!("a later budget must not be consumed")
        });
        later.wait_for_ready().await.unwrap();
        assert!(Arc::ptr_eq(
            &result,
            &base.query_membership.get().unwrap().result
        ));
        assert!(later.prepared_mask().is_none());
    }

    #[rstest]
    #[case::all(RowAddrMask::all_rows())]
    #[case::empty(RowAddrMask::allow_nothing())]
    #[case::block(RowAddrMask::from_block([0].into_iter().collect()))]
    #[tokio::test]
    async fn query_membership_unsupported_shape_does_not_consume_counts(#[case] mask: RowAddrMask) {
        let base = query_filter(Some(mask));
        let filter = base.with_query_membership(base.clone(), || {
            panic!("unsupported shapes must reject before metadata")
        });
        filter.wait_for_ready().await.unwrap();
        assert!(filter.prepared_mask().is_none());
        assert!(base.query_membership.get().unwrap().completion.is_none());
        assert_eq!(filter.selects_nothing(), base.selects_nothing());
    }

    #[tokio::test]
    async fn query_membership_holes_keep_exact_fallback() {
        let excluded = u64::from(RowAddress::new_from_parts(3, 7));
        let mask = query_mask().also_block([excluded].into_iter().collect());
        let base = query_filter(Some(mask));
        let filter = base.with_query_membership(base.clone(), || vec![4096]);
        filter.wait_for_ready().await.unwrap();
        assert!(filter.prepared_mask().is_none());
        assert!(base.query_membership.get().unwrap().completion.is_some());
        let rows = [excluded - 1, excluded, excluded + 1];
        assert_eq!(filter.filter_row_ids(Box::new(rows.iter())), [0, 2]);
    }

    #[tokio::test]
    async fn query_membership_no_filter_or_different_owner_retains_arc() {
        let no_filter = query_filter(None);
        let original: Arc<dyn PreFilter> = no_filter.clone();
        let returned =
            no_filter.with_query_membership(original.clone(), || panic!("no-filter metadata"));
        assert!(Arc::ptr_eq(&original, &returned));
        assert!(no_filter.query_membership.get().is_none());
        let base = query_filter(Some(query_mask()));
        let other: Arc<dyn PreFilter> = query_filter(Some(query_mask()));
        let returned =
            base.with_query_membership(other.clone(), || panic!("different-owner metadata"));
        assert!(Arc::ptr_eq(&other, &returned));
        assert!(base.query_membership.get().is_none());
    }

    struct AdditionalHook;

    #[async_trait]
    impl PreFilter for AdditionalHook {
        async fn wait_for_ready(&self) -> Result<()> {
            Ok(())
        }
        fn is_empty(&self) -> bool {
            false
        }
        fn mask(&self) -> Arc<RowAddrMask> {
            Arc::new(RowAddrMask::all_rows())
        }
        fn filter_row_ids<'a>(&self, rows: Box<dyn Iterator<Item = &'a u64> + 'a>) -> Vec<u64> {
            rows.enumerate()
                .filter_map(|(position, row)| (row % 2 == 0).then_some(position as u64))
                .collect()
        }
    }

    #[tokio::test]
    async fn query_membership_custom_hook_retains_original_arc() {
        let base = query_filter(Some(query_mask()));
        let custom: Arc<dyn PreFilter> = Arc::new(AdditionalHook);
        let returned = base.with_query_membership(custom.clone(), || panic!("custom metadata"));
        assert!(Arc::ptr_eq(&custom, &returned));
        returned.wait_for_ready().await.unwrap();
        let rows = [2, 3, 4];
        assert_eq!(returned.filter_row_ids(Box::new(rows.iter())), [0, 2]);
        assert!(base.query_membership.get().is_none());
    }

    #[test]
    fn selects_nothing_needs_an_empty_allow_list() {
        use super::mask_selects_nothing;
        use lance_select::{RowAddrMask, RowAddrTreeMap};
        let mut rows = RowAddrTreeMap::new();
        rows.insert_fragment(0);
        assert!(mask_selects_nothing(&RowAddrMask::allow_nothing()));
        assert!(!mask_selects_nothing(&RowAddrMask::from_allowed(
            rows.clone()
        )));
        assert!(!mask_selects_nothing(&RowAddrMask::from_block(rows)));
        assert!(!mask_selects_nothing(&RowAddrMask::all_rows()));
    }

    /// Emptiness is proven only from the mask and a known row set or, in
    /// the address domain, known coverage; unknown coverage, a row-id mask
    /// without a row set, or a block list keep the segment.
    #[test]
    fn segment_match_proof_is_conservative() {
        use super::prefilter_may_match_segment;
        use lance_select::{RowAddrMask, RowAddrTreeMap};
        use roaring::RoaringBitmap;
        let mut allow = RowAddrTreeMap::new();
        allow.insert((3u64 << 32) | 4);
        let allow = RowAddrMask::from_allowed(allow);
        let others = RoaringBitmap::from_iter([0u32, 1]);
        let here = RoaringBitmap::from_iter([1u32, 3]);
        assert!(!prefilter_may_match_segment(
            &allow,
            None,
            Some(&others),
            true
        ));
        assert!(prefilter_may_match_segment(&allow, None, Some(&here), true));
        assert!(prefilter_may_match_segment(&allow, None, None, true));
        assert!(prefilter_may_match_segment(
            &allow,
            None,
            Some(&others),
            false
        ));
        let mut rows = RowAddrTreeMap::new();
        rows.insert((3u64 << 32) | 9);
        let rows = RowAddrMask::from_allowed(rows);
        assert!(!prefilter_may_match_segment(
            &allow,
            Some(&rows),
            Some(&here),
            false
        ));
        let mut rows = RowAddrTreeMap::new();
        rows.insert((3u64 << 32) | 4);
        let rows = RowAddrMask::from_allowed(rows);
        assert!(prefilter_may_match_segment(
            &allow,
            Some(&rows),
            Some(&others),
            false
        ));
        let block = RowAddrMask::all_rows();
        assert!(prefilter_may_match_segment(
            &block,
            None,
            Some(&others),
            true
        ));
        assert!(!prefilter_may_match_segment(
            &RowAddrMask::allow_nothing(),
            None,
            None,
            false
        ));
    }
    use lance_testing::datagen::{BatchGenerator, IncrementingInt32};
    use rstest::rstest;

    use crate::dataset::WriteParams;
    use crate::session::Session;

    use super::*;

    struct TestDatasets {
        no_deletions: Arc<Dataset>,
        deletions_no_missing_frags: Arc<Dataset>,
        deletions_missing_frags: Arc<Dataset>,
        only_missing_frags: Arc<Dataset>,
    }

    #[rstest]
    #[case::allow(true)]
    #[case::block(false)]
    #[test]
    fn test_dataset_prepared_mask_reuses_offsets(#[case] allow: bool) {
        let rows = (0..70000_u64).rev().collect::<Vec<_>>();
        let selected = rows.iter().copied().filter(|row| row % 3 == 0).collect();
        let mask = Arc::new(if allow {
            RowAddrMask::from_allowed(selected)
        } else {
            RowAddrMask::from_block(selected)
        });
        let filter = DatasetPreFilter {
            deleted_ids: None,
            deferred_deletion: None,
            deferred_init: tokio::sync::Mutex::new(()),
            restricted_fragments: None,
            domain_is_address: false,
            filtered_ids: None,
            deleted_fragments: None,
            overlay_block: Some(mask.clone()),
            final_mask: Mutex::new(OnceCell::from(mask.clone())),
            lookup_mask: OnceLock::new(),
            probed_rows: AtomicUsize::new(0),
            query_membership: tokio::sync::OnceCell::new(),
            is_exact_mask: Arc::new(AtomicBool::new(false)),
            filter_already_validated: Arc::new(AtomicBool::new(false)),
        };
        let mut offsets = vec![u32::MAX];
        filter.filter_row_offsets_into(&rows[..8], &mut offsets);
        assert!(filter.lookup_mask.get().is_none());
        assert_eq!(
            offsets
                .iter()
                .map(|&offset| u64::from(offset))
                .collect::<Vec<_>>(),
            mask.selected_indices(rows[..8].iter())
        );
        filter.filter_row_offsets_into(&rows, &mut offsets);
        let prepared = filter.lookup_mask.get().unwrap();
        assert_eq!(
            offsets
                .iter()
                .map(|&offset| u64::from(offset))
                .collect::<Vec<_>>(),
            mask.selected_indices(rows.iter())
        );
        assert_eq!(
            filter.filter_row_ids(Box::new(rows.iter())),
            mask.selected_indices(rows.iter())
        );
        filter.filter_row_offsets_into(&rows[..8], &mut offsets);
        assert_eq!(
            offsets
                .iter()
                .map(|&offset| u64::from(offset))
                .collect::<Vec<_>>(),
            mask.selected_indices(rows[..8].iter())
        );
        assert!(std::ptr::eq(prepared, filter.lookup_mask.get().unwrap()));
        filter.filter_row_offsets_into(&[], &mut offsets);
        assert!(offsets.is_empty());
    }

    #[test]
    fn test_dataset_prepared_mask_skips_large_domain() {
        let (mask, probes) = lookup::tests::broad_mask_and_probes();
        let filter = DatasetPreFilter {
            deleted_ids: None,
            deferred_deletion: None,
            deferred_init: tokio::sync::Mutex::new(()),
            restricted_fragments: None,
            domain_is_address: false,
            filtered_ids: None,
            deleted_fragments: None,
            overlay_block: Some(mask.clone()),
            final_mask: Mutex::new(OnceCell::from(mask.clone())),
            lookup_mask: OnceLock::new(),
            probed_rows: AtomicUsize::new(0),
            query_membership: tokio::sync::OnceCell::new(),
            is_exact_mask: Arc::new(AtomicBool::new(false)),
            filter_already_validated: Arc::new(AtomicBool::new(false)),
        };
        let mut offsets = Vec::new();
        for probe in &probes {
            filter.filter_row_offsets_into(probe, &mut offsets);
            assert_eq!(
                offsets
                    .iter()
                    .map(|&row| u64::from(row))
                    .collect::<Vec<_>>(),
                mask.selected_indices(probe.iter())
            );
            assert_eq!(
                filter.filter_row_ids(Box::new(probe.iter())),
                mask.selected_indices(probe.iter())
            );
        }
        assert!(Arc::ptr_eq(
            filter.lookup_mask.get().unwrap().original_mask().unwrap(),
            &mask
        ));
    }

    async fn test_datasets(use_stable_row_id: bool) -> TestDatasets {
        let test_data = BatchGenerator::new()
            .col(Box::new(IncrementingInt32::new().named("x")))
            .batch(9);
        let mut dataset = Dataset::write(
            test_data,
            "memory://test",
            Some(WriteParams {
                max_rows_per_file: 3,
                enable_stable_row_ids: use_stable_row_id,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let no_deletions = Arc::new(dataset.clone());

        // This will add a deletion file.
        dataset.delete("x = 8").await.unwrap();
        let deletions_no_missing_frags = Arc::new(dataset.clone());

        dataset.delete("x >= 3 and x <= 5").await.unwrap();
        assert_eq!(dataset.get_fragments().len(), 2);
        let deletions_missing_frags = Arc::new(dataset.clone());

        dataset.delete("x >= 3").await.unwrap();
        assert_eq!(dataset.get_fragments().len(), 1);
        assert!(
            dataset.get_fragments()[0]
                .metadata()
                .deletion_file
                .is_none()
        );
        let only_missing_frags = Arc::new(dataset.clone());

        TestDatasets {
            no_deletions,
            deletions_no_missing_frags,
            deletions_missing_frags,
            only_missing_frags,
        }
    }

    #[tokio::test]
    async fn test_deletion_mask() {
        let datasets = test_datasets(false).await;

        // If there are no deletions, we should get None
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.no_deletions.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_none());

        // If there are deletions, we should get a mask
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.deletions_no_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        assert_eq!(mask.block_list().and_then(|x| x.len()), Some(1)); // There was just one row deleted.

        // If there are deletions and missing fragments, we should get a mask
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.deletions_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        let mut expected = RowAddrTreeMap::from_iter(vec![(2 << 32) + 2]);
        expected.insert_fragment(1);
        assert_eq!(mask.block_list(), Some(&expected));

        // If we don't pass the missing fragment id, we should get a smaller mask.
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.deletions_missing_frags.clone(),
            RoaringBitmap::from_iter(2..3),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        assert_eq!(mask.block_list().and_then(|x| x.len()), Some(1));

        // If there are only missing fragments, we should still get a mask
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.only_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        let mut expected = RowAddrTreeMap::new();
        expected.insert_fragment(1);
        expected.insert_fragment(2);
        assert_eq!(mask.block_list(), Some(&expected));
    }

    #[rstest]
    #[case::stored_high_water_mark(false)]
    #[case::computed_high_water_mark(true)]
    #[tokio::test]
    async fn test_legacy_index_mask_includes_max_fragment(#[case] unset_max_fragment_id: bool) {
        let datasets = test_datasets(false).await;
        let mut dataset = (*datasets.deletions_missing_frags).clone();
        if unset_max_fragment_id {
            Arc::make_mut(&mut dataset.manifest).max_fragment_id = None;
        }
        let index = IndexMetadata {
            uuid: uuid::Uuid::new_v4(),
            fields: Vec::new(),
            covering_fields: vec![],
            name: "legacy".to_string(),
            dataset_version: dataset.manifest.version,
            fragment_bitmap: None,
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        };
        let prefilter = DatasetPreFilter::new(Arc::new(dataset), &[index], None);

        prefilter.wait_for_ready().await.unwrap();

        let mut expected = RowAddrTreeMap::from_iter(vec![(2 << 32) + 2]);
        expected.insert_fragment(1);
        assert_eq!(prefilter.mask().block_list(), Some(&expected));
    }

    #[rstest]
    #[tokio::test]
    async fn test_restricted_deletion_mask_pruned_fragments(
        #[values(false, true)] stable_row_ids: bool,
        #[values(false, true)] partial_deletion: bool,
        #[values(false, true)] unset_high_water_mark: bool,
    ) {
        let datasets = test_datasets(stable_row_ids).await;
        assert!(
            DatasetPreFilter::create_restricted_deletion_mask(
                datasets.no_deletions.clone(),
                RoaringBitmap::from_iter(0..3),
                false,
            )
            .is_none()
        );
        let (dataset, coverage, expected) = if partial_deletion {
            (
                datasets.deletions_missing_frags,
                vec![0, 2],
                vec![0, 1, 2, 6, 7],
            )
        } else {
            (datasets.only_missing_frags, vec![0], vec![0, 1, 2])
        };
        let mut dataset = (*dataset).clone();
        if unset_high_water_mark {
            Arc::make_mut(&mut dataset.manifest).max_fragment_id = None;
        }
        // A staged segment can still contain entries from retired fragments
        // even after publication has pruned those fragments from its bitmap.
        let mask = DatasetPreFilter::create_restricted_deletion_mask(
            Arc::new(dataset),
            RoaringBitmap::from_iter(coverage),
            false,
        )
        .expect("retired fragments still need filtering")
        .await
        .unwrap();
        let selected: Vec<_> = (0..9)
            .filter(|id| {
                let row_id = if stable_row_ids {
                    *id as u64
                } else {
                    u64::from(lance_core::utils::address::RowAddress::new_from_parts(
                        id / 3,
                        id % 3,
                    ))
                };
                mask.selected(row_id)
            })
            .collect();
        assert_eq!(selected, expected);
    }

    #[rstest]
    #[case::filter(false)]
    #[case::overlay(true)]
    #[tokio::test]
    async fn test_restricted_mask_composes_with_block_filter(#[case] overlay: bool) {
        let datasets = test_datasets(false).await;
        // Only fragment 2 has a deletion; exclusions in fragments 0 and 1
        // must not expand their allow entries to the full u32 offset domain.
        let blocked = RowAddrTreeMap::from_iter([0_u64, 1_u64 << 32]);
        let block_mask = RowAddrMask::from_block(blocked);
        let filter = if overlay {
            None
        } else {
            let block_mask = block_mask.clone();
            Some(async move { Ok(Arc::new(block_mask)) }.boxed())
        };
        let mut prefilter = DatasetPreFilter::new_restricted_to_fragments(
            datasets.deletions_no_missing_frags,
            RoaringBitmap::from_iter(0..3),
            filter,
            /*force_address_domain=*/ false,
        );
        if overlay {
            prefilter = prefilter.with_overlay_block(block_mask);
        }
        prefilter.wait_for_ready().await.unwrap();
        let mask = prefilter.mask();
        let allowed = mask.allow_list().unwrap();
        let bytes = allowed.serialized_size();
        assert!(bytes < 1024, "nine-row prefilter expanded to {bytes} bytes");
        let expected = RowAddrTreeMap::from_iter([
            1,
            2,
            (1_u64 << 32) + 1,
            (1_u64 << 32) + 2,
            2_u64 << 32,
            (2_u64 << 32) + 1,
        ]);
        assert_eq!(allowed, &expected);
    }

    #[tokio::test]
    async fn test_deletion_mask_stable_row_id() {
        // Here, behavior is different.
        let datasets = test_datasets(true).await;

        // If there are no deletions, we should get None
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.no_deletions.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_none());

        // If there are deletions but no missing files, we should get a block list
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.deletions_no_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        let expected = RowAddrTreeMap::from_iter(0..8);
        assert_eq!(mask.allow_list(), Some(&expected)); // There was just one row deleted.

        // If there are deletions and missing fragments, we should get an allow list
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.deletions_missing_frags.clone(),
            RoaringBitmap::from_iter(0..2),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        assert_eq!(mask.allow_list().and_then(|x| x.len()), Some(5)); // There were five rows left over;

        // If there are only missing fragments, we should get an allow list
        let mask = DatasetPreFilter::create_deletion_mask(
            datasets.only_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
        );
        assert!(mask.is_some());
        let mask = mask.unwrap().await.unwrap();
        assert_eq!(mask.allow_list().and_then(|x| x.len()), Some(3)); // There were three rows left over;
    }

    #[rstest]
    #[tokio::test]
    async fn test_deletion_mask_recreated_at_same_uri(
        #[values(false, true)] use_stable_row_id: bool,
        #[values(false, true)] has_e_tag: bool,
    ) {
        let temp_dir = lance_core::utils::tempfile::TempStrDir::default();
        let tmp_path = &temp_dir;
        let session = Arc::new(Session::default());
        let write = |num_rows| {
            let test_data = BatchGenerator::new()
                .col(Box::new(IncrementingInt32::new().named("x")))
                .batch(num_rows);
            let params = WriteParams {
                enable_stable_row_ids: use_stable_row_id,
                session: Some(session.clone()),
                ..Default::default()
            };
            async move {
                Dataset::write(test_data, tmp_path, Some(params))
                    .await
                    .unwrap()
            }
        };

        let mut dataset = write(10).await;
        dataset.delete("x = 9").await.unwrap();
        assert_eq!(dataset.manifest().version, 2);
        if !has_e_tag {
            dataset.table_state.manifest_location.e_tag = None;
        }
        let mask = DatasetPreFilter::create_deletion_mask(
            Arc::new(dataset.clone()),
            RoaringBitmap::from_iter(0..1),
        )
        .expect("deletion mask")
        .await
        .unwrap();
        if use_stable_row_id {
            assert_eq!(mask.allow_list(), Some(&RowAddrTreeMap::from_iter(0..9)));
        } else {
            assert_eq!(mask.block_list(), Some(&RowAddrTreeMap::from_iter([9])));
        }

        drop(dataset);
        std::fs::remove_dir_all(tmp_path.as_str()).unwrap();

        let mut dataset = write(20).await;
        dataset.delete("x = 19").await.unwrap();
        assert_eq!(dataset.manifest().version, 2);
        if !has_e_tag {
            dataset.table_state.manifest_location.e_tag = None;
        }
        let mask = DatasetPreFilter::create_deletion_mask(
            Arc::new(dataset),
            RoaringBitmap::from_iter(0..1),
        )
        .expect("deletion mask")
        .await
        .unwrap();
        if use_stable_row_id {
            assert_eq!(mask.allow_list(), Some(&RowAddrTreeMap::from_iter(0..19)));
        } else {
            assert_eq!(mask.block_list(), Some(&RowAddrTreeMap::from_iter([19])));
        }
    }

    #[rstest]
    #[tokio::test]
    async fn test_deletion_mask_without_e_tag_is_cached(
        #[values(false, true)] use_stable_row_id: bool,
    ) {
        let datasets = test_datasets(use_stable_row_id).await;
        let mut dataset = (*datasets.deletions_no_missing_frags).clone();
        dataset.table_state.manifest_location.e_tag = None;
        let dataset = Arc::new(dataset);

        let load_mask = || {
            let dataset = dataset.clone();
            async move {
                DatasetPreFilter::create_deletion_mask(dataset, RoaringBitmap::from_iter(0..3))
                    .expect("deletion mask")
                    .await
                    .unwrap()
            }
        };
        let first = load_mask().await;
        let second = load_mask().await;

        assert!(Arc::ptr_eq(&first, &second));
        if use_stable_row_id {
            assert_eq!(second.allow_list(), Some(&RowAddrTreeMap::from_iter(0..8)));
        } else {
            assert_eq!(
                second.block_list(),
                Some(&RowAddrTreeMap::from_iter([(2 << 32) + 2]))
            );
        }
    }

    #[tokio::test]
    async fn test_address_deletion_mask_cached_per_version() {
        let datasets = test_datasets(false).await;
        let dataset = datasets.deletions_no_missing_frags.clone();
        assert!(dataset.manifest_location().e_tag.is_some());

        // Fragment 0 is outside this set. An unrestricted mask may select its
        // rows; a restricted mask must not.
        let covered = RoaringBitmap::from_iter(1..3);
        let mut cached = Vec::new();
        for restrict_to_fragments in [false, true] {
            let load_mask = || {
                DatasetPreFilter::create_deletion_mask_impl(
                    dataset.clone(),
                    covered.clone(),
                    restrict_to_fragments,
                    false,
                )
                .expect("deletion mask")
            };
            let first = load_mask().await.unwrap();
            let second = load_mask().await.unwrap();
            assert!(Arc::ptr_eq(&first, &second));
            assert_eq!(
                first.selected(0),
                !restrict_to_fragments,
                "restricted={restrict_to_fragments} shared the other mode's mask"
            );
            assert!(!first.selected((2 << 32) + 2));
            cached.push(first);
        }
        assert!(!Arc::ptr_eq(&cached[0], &cached[1]));

        // The same restriction over every fragment is another entry, and both
        // modes still block the one deleted row.
        let all_fragments = RoaringBitmap::from_iter(0..3);
        let full_unrestricted =
            DatasetPreFilter::create_deletion_mask(dataset.clone(), all_fragments.clone())
                .expect("deletion mask")
                .await
                .unwrap();
        let full_restricted = DatasetPreFilter::create_restricted_deletion_mask(
            dataset.clone(),
            all_fragments,
            false,
        )
        .expect("deletion mask")
        .await
        .unwrap();
        assert!(!Arc::ptr_eq(&full_unrestricted, &cached[0]));
        assert!(!Arc::ptr_eq(&full_restricted, &cached[1]));
        assert!(full_unrestricted.selected(0));
        assert!(full_restricted.selected(0));
        assert!(full_unrestricted.selected((2 << 32) + 1));
        assert!(full_restricted.selected((2 << 32) + 1));
        assert!(!full_unrestricted.selected((2 << 32) + 2));
        assert!(!full_restricted.selected((2 << 32) + 2));

        // A recreated dataset restarts its version history, so an entry from
        // the same version under a different e-tag must not be reused.
        let mut other_generation = (*dataset).clone();
        other_generation.table_state.manifest_location.e_tag =
            Some("second-generation".to_string());
        let other_generation_mask = DatasetPreFilter::create_deletion_mask_impl(
            Arc::new(other_generation),
            covered,
            false,
            false,
        )
        .expect("deletion mask")
        .await
        .unwrap();
        assert!(!Arc::ptr_eq(&other_generation_mask, &cached[0]));
        assert!(other_generation_mask.selected(0));

        // A newer version, which removed fragment 1, does not reuse the old entry.
        let newer = DatasetPreFilter::create_deletion_mask(
            datasets.deletions_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
        )
        .expect("deletion mask")
        .await
        .unwrap();
        assert!(!newer.selected(1 << 32));
    }

    #[tokio::test]
    async fn test_deletions_only_prefilter_shares_mask() {
        let datasets = test_datasets(false).await;
        let prefilter = DatasetPreFilter::new_restricted_to_fragments(
            datasets.deletions_no_missing_frags.clone(),
            RoaringBitmap::from_iter(0..3),
            None,
            /*force_address_domain=*/ false,
        );
        assert!(prefilter.only_deletions());
        prefilter.wait_for_ready().await.unwrap();
        let deleted = prefilter.deleted_ids.as_ref().unwrap().get_ready();
        assert!(Arc::ptr_eq(&prefilter.mask(), &deleted));
        assert!(!prefilter.mask().selected((2 << 32) + 2));
    }

    // Regression test for issue #6877.
    //
    // `create_restricted_deletion_mask` on a stable-row-id dataset must honor
    // the bitmap restriction by excluding stable row ids whose *current*
    // physical home is outside the bitmap. Without this, the merge_insert
    // UNION (indexed-scan ∪ unindexed-fragments scan) emits the same logical
    // row twice — once via the BTREE (which holds the row's stable_row_id)
    // and once via the unindexed scan.
    #[tokio::test]
    async fn test_restricted_deletion_mask_stable_row_id_honors_bitmap() {
        // Dataset with three fragments, 3 rows each, stable_row_ids = {0..9}.
        // Row x=8 is deleted, so the live stable_row_ids are {0..7}.
        let datasets = test_datasets(true).await;
        let ds = datasets.deletions_no_missing_frags.clone();

        // Full bitmap: allow-list covers all currently-live stable row ids.
        let mask = DatasetPreFilter::create_restricted_deletion_mask(
            ds.clone(),
            RoaringBitmap::from_iter(0..3),
            false,
        )
        .expect("full-bitmap mask present on stable-row-id dataset with deletions")
        .await
        .unwrap();
        let expected_all = RowAddrTreeMap::from_iter(0..8);
        assert_eq!(mask.allow_list(), Some(&expected_all));

        // Restricted to fragments {0, 1}: allow-list must exclude stable row
        // ids whose current home is in fragment 2 (rows 6, 7 — 8 was deleted).
        let mask = DatasetPreFilter::create_restricted_deletion_mask(
            ds.clone(),
            RoaringBitmap::from_iter(0..2),
            false,
        )
        .expect("restricted mask present")
        .await
        .unwrap();
        let expected_restricted = RowAddrTreeMap::from_iter(0..6);
        assert_eq!(mask.allow_list(), Some(&expected_restricted));

        // Restricted to empty bitmap: every BTREE-returned address is filtered
        // out. Empty allow-list is the correct semantic ("no row's current home
        // is in the restriction").
        let mask = DatasetPreFilter::create_restricted_deletion_mask(
            ds.clone(),
            RoaringBitmap::new(),
            false,
        )
        .expect("empty-restriction mask present")
        .await
        .unwrap();
        assert_eq!(mask.allow_list().and_then(|x| x.len()), Some(0));
    }

    #[tokio::test]
    async fn test_dataset_prefilter_cumulative_probe_triggers_lookup_mask() {
        // 4 partitions of 20,000 rows each (< 65,536 individually, 80,000 cumulatively).
        let mut allow = RowAddrTreeMap::new();
        allow.insert_bitmap(0, (0..200_000u32).filter(|x| x % 5 < 3).collect());
        let mask = RowAddrMask::from_allowed(allow);
        let filter = query_filter(Some(mask.clone()));
        filter.wait_for_ready().await.unwrap();

        let mut offsets = Vec::new();
        for part in 0..4u64 {
            let chunk: Vec<u64> = (part * 20_000..(part + 1) * 20_000).collect();
            filter.filter_row_offsets_into(&chunk, &mut offsets);
            assert_eq!(
                offsets.iter().map(|&o| u64::from(o)).collect::<Vec<_>>(),
                mask.selected_indices(chunk.iter())
            );
            if part < 3 {
                // 20K, 40K, 60K < 65,536 -> not yet initialized.
                assert!(filter.lookup_mask.get().is_none());
            } else {
                // 80K >= 65,536 -> dense LookupMask initialized and reused.
                let lookup = filter.lookup_mask.get().expect("lookup mask initialized");
                assert!(lookup.original_mask().is_none());
            }
        }
    }

    #[tokio::test]
    async fn test_has_deletion_or_ownership_mask_matches_new_is_empty() {
        let datasets = test_datasets(false).await;
        let make_idx = |frags: Option<RoaringBitmap>| IndexMetadata {
            uuid: uuid::Uuid::new_v4(),
            name: "vec_idx".to_string(),
            fields: vec![0],
            covering_fields: vec![],
            dataset_version: 1,
            fragment_bitmap: frags,
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        };

        let cases = [
            (
                "clean_full_coverage",
                datasets.no_deletions.clone(),
                vec![make_idx(Some(RoaringBitmap::from_iter(0..3)))],
                false,
            ),
            (
                "clean_partial_coverage",
                datasets.no_deletions.clone(),
                vec![make_idx(Some(RoaringBitmap::from_iter(0..2)))],
                true,
            ),
            (
                "clean_no_bitmap",
                datasets.no_deletions.clone(),
                vec![make_idx(None)],
                false,
            ),
            (
                "deletions_full_coverage",
                datasets.deletions_no_missing_frags.clone(),
                vec![make_idx(Some(RoaringBitmap::from_iter(0..3)))],
                true,
            ),
            (
                "missing_frag_coverage",
                datasets.only_missing_frags.clone(),
                vec![make_idx(Some(RoaringBitmap::from_iter(0..3)))],
                true,
            ),
        ];

        for (label, ds, indices, expected) in cases {
            let sync_flag = DatasetPreFilter::has_deletion_or_ownership_mask(&ds, &indices);
            let pf = DatasetPreFilter::new(ds, &indices, None);
            assert_eq!(sync_flag, expected, "unexpected sync flag for {label}");
            assert_eq!(
                sync_flag,
                !pf.is_empty(),
                "sync helper diverged from DatasetPreFilter::new().is_empty() for {label}"
            );
        }
    }

    #[tokio::test]
    async fn test_has_deletion_or_ownership_mask_after_manifest_replacement() {
        let initial = BatchGenerator::new()
            .col(Box::new(IncrementingInt32::new().named("x")))
            .batch(9);
        let mut old_ds = Dataset::write(
            initial,
            "memory://",
            Some(WriteParams {
                max_rows_per_file: 3,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        assert_eq!(old_ds.fragments().len(), 3);

        let mut new_ds = old_ds.clone();
        let schema = Arc::new(old_ds.schema().into());
        let extra = arrow_array::RecordBatch::try_new(
            schema,
            vec![Arc::new(arrow_array::Int32Array::from_iter_values(
                100..104,
            ))],
        )
        .unwrap();
        new_ds
            .append(
                arrow_array::RecordBatchIterator::new([Ok(extra.clone())], extra.schema()),
                None,
            )
            .await
            .unwrap();
        assert_eq!(new_ds.fragments().len(), 4);

        let make_idx = |frags: RoaringBitmap| IndexMetadata {
            uuid: uuid::Uuid::new_v4(),
            name: "vec_idx".to_string(),
            fields: vec![0],
            covering_fields: vec![],
            dataset_version: 1,
            fragment_bitmap: Some(frags),
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        };

        // Replacing the manifest directly leaves old_ds.table_state.fragment_bitmap stale ({0,1,2}).
        old_ds.manifest = new_ds.manifest.clone();
        let old_coverage = vec![make_idx(RoaringBitmap::from_iter(0..3))];
        assert!(DatasetPreFilter::has_deletion_or_ownership_mask(
            &old_ds,
            &old_coverage
        ));
        assert!(!DatasetPreFilter::new(Arc::new(old_ds.clone()), &old_coverage, None).is_empty());

        let full_coverage = vec![make_idx(RoaringBitmap::from_iter(0..4))];
        assert!(!DatasetPreFilter::has_deletion_or_ownership_mask(
            &old_ds,
            &full_coverage
        ));

        // Deleting a row in the appended fragment must also be seen through TableView::find_fragment.
        new_ds.delete("x = 100").await.unwrap();
        old_ds.manifest = new_ds.manifest.clone();
        assert!(DatasetPreFilter::has_deletion_or_ownership_mask(
            &old_ds,
            &full_coverage
        ));
    }

    #[tokio::test]
    async fn test_restrict_to_segment_rejects_domain_mismatch() {
        let initial = BatchGenerator::new()
            .col(Box::new(IncrementingInt32::new().named("x")))
            .batch(12);
        let mut ds = Dataset::write(
            initial,
            "memory://",
            Some(WriteParams {
                max_rows_per_file: 3,
                enable_stable_row_ids: true,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        // Retire leading fragment 0 and partially delete fragment 2.
        ds.delete("x < 3 OR x = 7").await.unwrap();
        let ds = Arc::new(ds);
        let all_idx = vec![IndexMetadata {
            uuid: uuid::Uuid::new_v4(),
            name: "vec_idx".to_string(),
            fields: vec![0],
            covering_fields: vec![],
            dataset_version: ds.manifest.version,
            fragment_bitmap: Some(RoaringBitmap::from_iter(1..4)),
            index_details: None,
            index_version: 0,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        }];
        // Candidate RowIds across fragments 0 (retired), 1 (live), 2 (x=7 deleted, x=8 live), 3 (live).
        let candidates = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([0_u64, 3, 7, 8, 9]));
        let prefilter = DatasetPreFilter::new_with_filter_future(
            ds.clone(),
            &all_idx,
            Some(futures::future::ready(Ok(Arc::new(candidates))).boxed()),
            false,
        );
        prefilter.wait_for_ready().await.unwrap();

        let seg_frags = RoaringBitmap::from_iter([1, 2]);
        // Mismatched target domain (address_domain = true vs RowId base) must decline to restrict.
        assert!(
            prefilter
                .restrict_to_segment(ds.as_ref(), &seg_frags, true)
                .await
                .unwrap()
                .is_none()
        );
        // Matching RowId domain restricts to surviving live rows in fragments {1, 2}: {3, 8}.
        let scoped = prefilter
            .restrict_to_segment(ds.as_ref(), &seg_frags, false)
            .await
            .unwrap()
            .expect("matching domain should restrict selective RowId allow list");
        assert_eq!(
            *scoped,
            RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([3_u64, 8]))
        );
    }

    #[rstest]
    #[case::addr_domain(false)]
    #[case::stable_row_ids(true)]
    #[tokio::test]
    async fn test_deferred_vector_prefilter_randomized_parity(#[case] enable_stable_row_ids: bool) {
        use crate::index::{DatasetIndexExt, vector::VectorIndexParams};
        use arrow_array::{
            FixedSizeListArray, Float32Array, Int32Array, RecordBatch, RecordBatchIterator,
            UInt64Array,
        };
        use arrow_schema::{DataType, Field, Schema};
        use lance_arrow::FixedSizeListArrayExt;
        use lance_index::{IndexType, optimize::OptimizeOptions, scalar::ScalarIndexParams};
        use lance_linalg::distance::MetricType;
        use rand::{Rng, SeedableRng, rngs::StdRng};

        let dim = 4_i32;
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("tag", DataType::Int32, false),
            Field::new("grp", DataType::Int32, false),
            Field::new(
                "vec",
                DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
                false,
            ),
        ]));
        let mut rng = StdRng::seed_from_u64(0xD3F3_22ED_0001 + u64::from(enable_stable_row_ids));

        let make_batch = |start: i32, count: i32, rng: &mut StdRng| {
            let ids: Vec<i32> = (start..start + count).collect();
            let tags: Vec<i32> = ids.iter().map(|i| (i * 7 + 3) % 16).collect();
            let grps: Vec<i32> = ids.iter().map(|i| i % 5).collect();
            let mut vals = Vec::with_capacity((count * dim) as usize);
            for id in &ids {
                // Distinct deterministic coordinates prevent exact distance ties.
                for d in 0..dim {
                    let jitter: f32 = rng.random_range(-0.4..0.4);
                    vals.push((*id as f32) * 0.031 + (d as f32) * 0.17 + jitter);
                }
            }
            let vec_col =
                FixedSizeListArray::try_new_from_values(Float32Array::from(vals), dim).unwrap();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int32Array::from(ids)),
                    Arc::new(Int32Array::from(tags)),
                    Arc::new(Int32Array::from(grps)),
                    Arc::new(vec_col),
                ],
            )
            .unwrap()
        };

        let write_params = WriteParams {
            max_rows_per_file: 6,
            enable_stable_row_ids,
            ..Default::default()
        };
        let b1 = make_batch(0, 48, &mut rng);
        let mut ds = Dataset::write(
            RecordBatchIterator::new([Ok(b1)], schema.clone()),
            "memory://",
            Some(write_params.clone()),
        )
        .await
        .unwrap();
        ds.create_index(
            &["tag"],
            IndexType::Scalar,
            None,
            &ScalarIndexParams::default(),
            true,
        )
        .await
        .unwrap();
        let vec_params = VectorIndexParams::ivf_flat(2, MetricType::L2);
        ds.create_index(&["vec"], IndexType::Vector, None, &vec_params, true)
            .await
            .unwrap();

        // Append two more indexed vector segments (3 vector segments total).
        for start in [48_i32, 84_i32] {
            let b = make_batch(start, 36, &mut rng);
            ds.append(
                RecordBatchIterator::new([Ok(b)], schema.clone()),
                Some(write_params.clone()),
            )
            .await
            .unwrap();
            ds.optimize_indices(&OptimizeOptions::append())
                .await
                .unwrap();
        }
        assert!(
            ds.load_indices_by_name("vec_idx").await.unwrap().len() >= 3,
            "expected multi-segment vector index"
        );

        // Retire leading fragment 0, delete a whole middle fragment, and scatter partial deletions.
        let mut partial_deletes = Vec::new();
        for id in 6..120 {
            if !(54..60).contains(&id) && rng.random_bool(0.25) {
                partial_deletes.push(id.to_string());
            }
        }
        let delete_pred = format!(
            "id < 6 OR (id >= 54 AND id < 60) OR id IN ({})",
            partial_deletes.join(",")
        );
        ds.delete(&delete_pred).await.unwrap();

        let verify_queries = |ds: &Dataset, rng: &mut StdRng| {
            let filters: Vec<Option<String>> = vec![
                Some("tag = 3".into()),
                Some("tag = 11".into()),
                Some("tag IN (2, 9)".into()),
                Some("tag < 9".into()),
                Some("tag = 999999".into()),
                Some("tag != 0".into()),
                Some("tag != 1 AND tag != 2".into()),
                Some("grp = 2".into()),
                Some("grp != 0".into()),
                Some("tag IN (1, 4, 7, 10) AND grp != 3".into()),
                None,
            ];
            let queries: Vec<(Option<String>, Vec<f32>, usize)> = filters
                .into_iter()
                .map(|f| {
                    let q: Vec<f32> = (0..dim).map(|_| rng.random_range(-1.0..4.0)).collect();
                    let k = rng.random_range(1..=12);
                    (f, q, k)
                })
                .collect();
            let ds = ds.clone();
            async move {
                for (filter, q_vals, k) in queries {
                    let q = Float32Array::from(q_vals);
                    let run = |use_index: bool| {
                        let ds = ds.clone();
                        let filter = filter.clone();
                        let q = q.clone();
                        async move {
                            let mut scan = ds.scan();
                            scan.project(&["id", "tag", "grp"]).unwrap().with_row_id();
                            if let Some(f) = &filter {
                                scan.filter(f).unwrap();
                            }
                            scan.use_index(use_index);
                            scan.nearest("vec", &q, k).unwrap();
                            if use_index {
                                scan.nprobes(100);
                            }
                            scan.prefilter(true);
                            let batch = scan.try_into_batch().await.unwrap();
                            let ids = batch["id"].as_any().downcast_ref::<Int32Array>().unwrap();
                            let rids = batch["_rowid"]
                                .as_any()
                                .downcast_ref::<UInt64Array>()
                                .unwrap();
                            let dists = batch["_distance"]
                                .as_any()
                                .downcast_ref::<Float32Array>()
                                .unwrap();
                            (0..batch.num_rows())
                                .map(|i| (ids.value(i), rids.value(i), dists.value(i)))
                                .collect::<Vec<_>>()
                        }
                    };
                    let got = run(true).await;
                    let expected = run(false).await;
                    assert_eq!(
                        got.len(),
                        expected.len(),
                        "row count mismatch for filter={filter:?}, srid={enable_stable_row_ids}"
                    );
                    for (idx, ((g_id, g_rid, g_d), (e_id, e_rid, e_d))) in
                        got.iter().zip(expected.iter()).enumerate()
                    {
                        assert_eq!(
                            (g_id, g_rid),
                            (e_id, e_rid),
                            "row {idx} mismatch for filter={filter:?}, srid={enable_stable_row_ids}: got={got:?} expected={expected:?}"
                        );
                        assert!(
                            (g_d - e_d).abs() < 1e-4,
                            "distance mismatch at {idx} for filter={filter:?}: {g_d} vs {e_d}"
                        );
                    }
                }
            }
        };

        // Pass 1: all live fragments covered by scalar + 3 vector segments (with retired leading frag).
        verify_queries(&ds, &mut rng).await;

        // Pass 2: append unindexed fragments + delete one row in them so mixed indexed + flat tail is verified too.
        let tail = make_batch(120, 12, &mut rng);
        ds.append(
            RecordBatchIterator::new([Ok(tail)], schema.clone()),
            Some(write_params),
        )
        .await
        .unwrap();
        ds.delete("id = 123").await.unwrap();
        verify_queries(&ds, &mut rng).await;
    }
}
