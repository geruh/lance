// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Unified read abstraction over flat manifests and uncommitted staged overlays.

use std::collections::HashSet;
use std::sync::Arc;

use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use lance_core::{Error, Result};
use roaring::RoaringBitmap;

use crate::format::Fragment;
use crate::fragment_metadata::FragmentTree;
use crate::transaction::action::FragmentOverlay;

/// Header-known fragment counts that require no object-store IO.
///
/// Fields are `Option` when the source cannot establish an exact count without
/// scanning untouched fragments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FragmentSummary {
    /// Total number of live fragments, if known without scanning.
    pub total_fragments: Option<u64>,
    /// Total physical rows across live fragments, if known without scanning.
    pub total_physical_rows: Option<u64>,
    /// Total visible rows (physical minus deleted), if known without scanning.
    pub total_visible_rows: Option<u64>,
    /// Next fragment ID to allocate (`max_fragment_id + 1`), if representable
    /// in `u32` and known without scanning.
    pub next_fragment_id: Option<u32>,
}

/// Flat fragment list with cached ascending-ID sortedness and an optional
/// precomputed coverage bitmap for O(1) membership and rank lookup.
#[derive(Clone)]
pub(crate) struct FlatFragments {
    fragments: Arc<Vec<Fragment>>,
    bitmap: Option<Arc<RoaringBitmap>>,
    is_sorted: bool,
    max_fragment_id: Option<u32>,
}

impl FlatFragments {
    pub(crate) fn new(fragments: Arc<Vec<Fragment>>, max_fragment_id: Option<u32>) -> Self {
        let is_sorted = fragments.windows(2).all(|pair| pair[0].id < pair[1].id);
        Self {
            fragments,
            bitmap: None,
            is_sorted,
            max_fragment_id,
        }
    }

    pub(crate) fn new_indexed(
        fragments: Arc<Vec<Fragment>>,
        max_fragment_id: Option<u32>,
        bitmap: Arc<RoaringBitmap>,
        is_sorted: bool,
    ) -> Self {
        Self {
            fragments,
            bitmap: Some(bitmap),
            is_sorted,
            max_fragment_id,
        }
    }

    fn effective_max_fragment_id(&self) -> Option<u32> {
        self.max_fragment_id.or_else(|| {
            self.fragments
                .iter()
                .map(|fragment| fragment.id)
                .max()
                .and_then(|id| u32::try_from(id).ok())
        })
    }

    fn summary(&self) -> FragmentSummary {
        let mut physical = Some(0u64);
        let mut visible = Some(0u64);
        for fragment in self.fragments.iter() {
            match (physical, fragment.physical_rows) {
                (Some(total), Some(rows)) => physical = total.checked_add(rows as u64),
                _ => physical = None,
            }
            match (visible, fragment.num_rows()) {
                (Some(total), Some(rows)) => visible = total.checked_add(rows as u64),
                _ => visible = None,
            }
        }
        let next_fragment_id = self
            .effective_max_fragment_id()
            .map_or(Some(0), |max_id| max_id.checked_add(1));
        FragmentSummary {
            total_fragments: Some(self.fragments.len() as u64),
            total_physical_rows: physical,
            total_visible_rows: visible,
            next_fragment_id,
        }
    }

    fn find(&self, id: u32) -> Option<&Fragment> {
        let target = u64::from(id);
        if let Some(bitmap) = &self.bitmap {
            if !bitmap.contains(id) {
                return None;
            }
            if self.is_sorted {
                let index = bitmap.rank(id) as usize - 1;
                if let Some(fragment) = self.fragments.get(index)
                    && fragment.id == target
                {
                    return Some(fragment);
                }
            }
        }
        if self.is_sorted {
            let idx = self
                .fragments
                .binary_search_by_key(&target, |fragment| fragment.id)
                .ok()?;
            self.fragments.get(idx)
        } else {
            self.fragments.iter().find(|fragment| fragment.id == target)
        }
    }

    fn get_many(&self, ids: &RoaringBitmap) -> Vec<Fragment> {
        let mut out = Vec::with_capacity(ids.len() as usize);
        for id in ids.iter() {
            if let Some(fragment) = self.find(id) {
                out.push(fragment.clone());
            }
        }
        out
    }

    fn slice_sorted_from(&self, start_id: u32) -> Vec<Fragment> {
        let lower = u64::from(start_id);
        if self.is_sorted {
            let idx = self
                .fragments
                .partition_point(|fragment| fragment.id < lower);
            self.fragments[idx..].to_vec()
        } else {
            let mut filtered: Vec<Fragment> = self
                .fragments
                .iter()
                .filter(|fragment| fragment.id >= lower)
                .cloned()
                .collect();
            filtered.sort_by_key(|fragment| fragment.id);
            filtered
        }
    }
}

/// Opaque read handle over flat fragments, a [`FragmentTree`], or an immutable
/// staged overlay layered onto another [`FragmentSource`].
///
/// Fragment IDs are bounded to `u32` (`u32::MAX`) to match the manifest
/// high-water mark and [`RoaringBitmap`] coverage bitmaps.
#[derive(Clone)]
pub struct FragmentSource(FragmentSourceInner);

/// Read backend contract for alternative fragment metadata layouts (used in
/// tests and layout-independence checks).
#[cfg(any(test, feature = "test-util"))]
#[async_trait::async_trait]
pub trait ExternalFragmentSource: Send + Sync {
    /// Root- or header-known counts requiring no object-store IO.
    fn summary(&self) -> FragmentSummary;

    /// Resolve the requested fragment IDs in strictly ascending ID order.
    async fn get_many(&self, ids: &RoaringBitmap) -> Result<Vec<Fragment>>;

    /// Stream fragments in strictly ascending ID order starting at `start_id`
    /// (inclusive, or 0 when `None`), grouped into batches of up to `batch_size`.
    fn scan_batches(
        &self,
        start_id: Option<u32>,
        batch_size: usize,
    ) -> BoxStream<'_, Result<Vec<Fragment>>>;
}

#[derive(Clone)]
pub(crate) enum FragmentSourceInner {
    Flat(FlatFragments),
    Tree(Arc<FragmentTree>),
    #[cfg(any(test, feature = "test-util"))]
    External(Arc<dyn ExternalFragmentSource>),
    Staged {
        base: Arc<FragmentSource>,
        overlay: FragmentOverlay,
        live_schema_fields: Option<Arc<HashSet<i32>>>,
    },
}

impl FragmentSource {
    /// Wrap a flat fragment list, computing sortedness once at construction.
    pub fn from_flat(fragments: Arc<Vec<Fragment>>, max_fragment_id: Option<u32>) -> Self {
        Self(FragmentSourceInner::Flat(FlatFragments::new(
            fragments,
            max_fragment_id,
        )))
    }

    /// Wrap a flat fragment list with a precomputed coverage bitmap and
    /// sortedness flag in O(1), avoiding an extra scan.
    pub fn from_flat_indexed(
        fragments: Arc<Vec<Fragment>>,
        max_fragment_id: Option<u32>,
        bitmap: Arc<RoaringBitmap>,
        is_sorted: bool,
    ) -> Self {
        Self(FragmentSourceInner::Flat(FlatFragments::new_indexed(
            fragments,
            max_fragment_id,
            bitmap,
            is_sorted,
        )))
    }

    /// Wrap an opened [`FragmentTree`] snapshot.
    pub fn from_tree(tree: Arc<FragmentTree>) -> Self {
        Self(FragmentSourceInner::Tree(tree))
    }

    /// Wrap an alternative backend implementing [`ExternalFragmentSource`].
    #[cfg(any(test, feature = "test-util"))]
    pub fn from_external(backend: Arc<dyn ExternalFragmentSource>) -> Self {
        Self(FragmentSourceInner::External(backend))
    }

    pub(crate) fn staged(
        base: Arc<Self>,
        overlay: FragmentOverlay,
        live_schema_fields: Option<Arc<HashSet<i32>>>,
    ) -> Self {
        if overlay.is_empty() {
            return Arc::unwrap_or_clone(base);
        }
        Self(FragmentSourceInner::Staged {
            base,
            overlay,
            live_schema_fields,
        })
    }

    /// Return the backing flat slice when this source is un-staged flat storage.
    pub fn try_as_flat_slice(&self) -> Option<&[Fragment]> {
        match &self.0 {
            FragmentSourceInner::Flat(flat) => Some(flat.fragments.as_slice()),
            FragmentSourceInner::Tree(_) | FragmentSourceInner::Staged { .. } => None,
            #[cfg(any(test, feature = "test-util"))]
            FragmentSourceInner::External(_) => None,
        }
    }

    /// Return a reference to fragment `id` when this source is un-staged flat storage.
    ///
    /// Uses the precomputed coverage bitmap for O(1) miss rejection and rank
    /// lookup when available, falling back to binary or linear search.
    pub fn find_flat(&self, id: u32) -> Option<&Fragment> {
        match &self.0 {
            FragmentSourceInner::Flat(flat) => flat.find(id),
            FragmentSourceInner::Tree(_) | FragmentSourceInner::Staged { .. } => None,
            #[cfg(any(test, feature = "test-util"))]
            FragmentSourceInner::External(_) => None,
        }
    }

    /// Return header-known counts without performing object-store IO.
    pub fn summary(&self) -> FragmentSummary {
        match &self.0 {
            FragmentSourceInner::Flat(flat) => flat.summary(),
            FragmentSourceInner::Tree(tree) => FragmentSummary {
                total_fragments: Some(tree.count_fragments()),
                total_physical_rows: Some(tree.count_physical_rows()),
                total_visible_rows: Some(tree.count_visible_rows()),
                next_fragment_id: u32::try_from(tree.next_fragment_id()).ok(),
            },
            #[cfg(any(test, feature = "test-util"))]
            FragmentSourceInner::External(ext) => ext.summary(),
            FragmentSourceInner::Staged { base, overlay, .. } => {
                if !overlay.has_patches() {
                    return base.summary();
                }
                if let FragmentSourceInner::Flat(flat) = &base.0 {
                    let mut count = flat.fragments.len() as i64;
                    let mut max_id = flat.effective_max_fragment_id();
                    for (&id, patch) in overlay.patched_entries() {
                        let existed = u32::try_from(id)
                            .ok()
                            .is_some_and(|id| flat.find(id).is_some());
                        match (existed, patch.is_some()) {
                            (false, true) => {
                                count += 1;
                                if let Ok(id32) = u32::try_from(id) {
                                    max_id = Some(max_id.map_or(id32, |m| m.max(id32)));
                                }
                            }
                            (true, false) => count -= 1,
                            _ => {}
                        }
                    }
                    let next_fragment_id = max_id.map_or(Some(0), |m| m.checked_add(1));
                    return FragmentSummary {
                        total_fragments: u64::try_from(count).ok(),
                        total_physical_rows: None,
                        total_visible_rows: None,
                        next_fragment_id,
                    };
                }
                FragmentSummary {
                    total_fragments: None,
                    total_physical_rows: None,
                    total_visible_rows: None,
                    next_fragment_id: None,
                }
            }
        }
    }

    /// Resolve the requested fragment IDs in strictly ascending ID order,
    /// omitting IDs that do not exist in this snapshot.
    pub async fn get_many(&self, ids: &RoaringBitmap) -> Result<Vec<Fragment>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        match &self.0 {
            FragmentSourceInner::Flat(flat) => Ok(flat.get_many(ids)),
            FragmentSourceInner::Tree(tree) => tree.resolve_fragments(ids).await,
            #[cfg(any(test, feature = "test-util"))]
            FragmentSourceInner::External(ext) => ext.get_many(ids).await,
            FragmentSourceInner::Staged {
                base,
                overlay,
                live_schema_fields,
            } => {
                let mut unpatched = RoaringBitmap::new();
                let mut patched_hits = Vec::new();
                for id in ids.iter() {
                    let key = u64::from(id);
                    match overlay.patch(key) {
                        Some(Some(fragment)) => patched_hits.push(fragment.as_ref().clone()),
                        Some(None) => {}
                        None => {
                            unpatched.insert(id);
                        }
                    }
                }
                let base_hits = if unpatched.is_empty() {
                    Vec::new()
                } else {
                    let live = live_schema_fields.as_deref();
                    let fetched = Box::pin(base.get_many(&unpatched)).await?;
                    let mut masked = Vec::with_capacity(fetched.len());
                    for fragment in fetched {
                        masked.push(overlay.mask_owned(fragment, live).map_err(Error::from)?);
                    }
                    masked
                };
                if patched_hits.is_empty() {
                    return Ok(base_hits);
                }
                if base_hits.is_empty() {
                    return Ok(patched_hits);
                }
                let mut merged = Vec::with_capacity(base_hits.len() + patched_hits.len());
                let mut base_iter = base_hits.into_iter().peekable();
                let mut patch_iter = patched_hits.into_iter().peekable();
                loop {
                    match (base_iter.peek(), patch_iter.peek()) {
                        (Some(b), Some(p)) if b.id <= p.id => {
                            merged.push(base_iter.next().expect("checked peek"));
                        }
                        (Some(_), Some(_)) => {
                            merged.push(patch_iter.next().expect("checked peek"));
                        }
                        (Some(_), None) => {
                            merged.extend(base_iter);
                            break;
                        }
                        (None, Some(_)) => {
                            merged.extend(patch_iter);
                            break;
                        }
                        (None, None) => break,
                    }
                }
                Ok(merged)
            }
        }
    }

    /// Stream fragments in ascending ID order starting at `start_id`
    /// (inclusive, or 0 when `None`), grouped into batches of up to
    /// `batch_size`.
    pub fn scan_batches(
        &self,
        start_id: Option<u32>,
        batch_size: usize,
    ) -> BoxStream<'_, Result<Vec<Fragment>>> {
        if batch_size == 0 {
            return stream::once(std::future::ready(Err(Error::invalid_input(
                "scan_batches requires batch_size >= 1",
            ))))
            .boxed();
        }
        let lower = start_id.unwrap_or(0);
        match &self.0 {
            FragmentSourceInner::Flat(flat) => {
                let items = flat.slice_sorted_from(lower);
                if items.is_empty() {
                    return stream::empty().boxed();
                }
                let mut batches = Vec::with_capacity(items.len().div_ceil(batch_size));
                let mut iter = items.into_iter();
                loop {
                    let chunk: Vec<Fragment> = iter.by_ref().take(batch_size).collect();
                    if chunk.is_empty() {
                        break;
                    }
                    batches.push(Ok(chunk));
                }
                stream::iter(batches).boxed()
            }
            FragmentSourceInner::Tree(tree) => tree
                .clone()
                .scan(u64::from(lower))
                .try_chunks(batch_size)
                .map(|result| result.map_err(|err| err.1))
                .boxed(),
            #[cfg(any(test, feature = "test-util"))]
            FragmentSourceInner::External(ext) => ext.scan_batches(start_id, batch_size),
            FragmentSourceInner::Staged {
                base,
                overlay,
                live_schema_fields,
            } => {
                let lower_u64 = u64::from(lower);
                let base_stream = base.scan_batches(start_id, batch_size);
                let overlay = overlay.clone();
                let live_schema_fields = live_schema_fields.clone();
                let patches: Vec<(u64, Option<Arc<Fragment>>)> = overlay
                    .patched_entries()
                    .filter(|(id, _)| **id >= lower_u64)
                    .map(|(id, patch)| (*id, patch.clone()))
                    .collect();
                futures::stream::try_unfold(
                    (
                        base_stream,
                        patches.into_iter().peekable(),
                        Vec::new(),
                        false,
                    ),
                    move |(mut base_stream, mut patch_iter, mut pending, mut base_done)| {
                        let overlay = overlay.clone();
                        let live_schema_fields = live_schema_fields.clone();
                        async move {
                            while pending.len() < batch_size {
                                if !base_done {
                                    match base_stream.next().await {
                                        Some(Ok(chunk)) => {
                                            for base_frag in chunk {
                                                while let Some((_, patch)) =
                                                    patch_iter.next_if(|(id, _)| *id < base_frag.id)
                                                {
                                                    if let Some(frag) = patch {
                                                        pending.push(frag.as_ref().clone());
                                                    }
                                                }
                                                if let Some((_, patch)) = patch_iter
                                                    .next_if(|(id, _)| *id == base_frag.id)
                                                {
                                                    if let Some(frag) = patch {
                                                        pending.push(frag.as_ref().clone());
                                                    }
                                                } else {
                                                    pending.push(
                                                        overlay
                                                            .mask_owned(
                                                                base_frag,
                                                                live_schema_fields.as_deref(),
                                                            )
                                                            .map_err(Error::from)?,
                                                    );
                                                }
                                            }
                                            continue;
                                        }
                                        Some(Err(err)) => return Err(err),
                                        None => base_done = true,
                                    }
                                }
                                let Some((_, patch)) = patch_iter.next() else {
                                    break;
                                };
                                if let Some(frag) = patch {
                                    pending.push(frag.as_ref().clone());
                                }
                            }
                            if pending.is_empty() {
                                return Ok(None);
                            }
                            let take_len = pending.len().min(batch_size);
                            let batch: Vec<Fragment> = pending.drain(..take_len).collect();
                            Ok(Some((batch, (base_stream, patch_iter, pending, base_done))))
                        }
                    },
                )
                .boxed()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::{DataFile, DataStorageFormat, Manifest};
    use crate::transaction::StagedChanges;
    use crate::transaction::action::{Action, DropField, FieldRef, UserStep};
    use crate::transaction::test_support::default_build_config;
    use arrow_schema::{DataType, Field as ArrowField, Schema as ArrowSchema};
    use futures::TryStreamExt;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;

    fn frag_with_files(id: u64, rows: usize, files: Vec<DataFile>) -> Fragment {
        Fragment {
            files,
            physical_rows: Some(rows),
            ..Fragment::new(id)
        }
    }

    fn v2_file(path: &str, fields: Vec<i32>) -> DataFile {
        let column_indices = (0..fields.len() as i32).collect();
        DataFile::new(
            path,
            fields,
            column_indices,
            ConcreteFileVersion::V2_1,
            None,
            None,
        )
    }

    #[tokio::test]
    async fn flat_and_indexed_lookup_handle_sorted_unsorted_and_missing() {
        let sorted = Arc::new(vec![
            frag_with_files(2, 10, vec![v2_file("f2.lance", vec![0])]),
            frag_with_files(7, 20, vec![v2_file("f7.lance", vec![0])]),
        ]);
        let sorted_bitmap = Arc::new(RoaringBitmap::from_iter([2u32, 7]));
        let plain = FragmentSource::from_flat(sorted.clone(), Some(7));
        let indexed = FragmentSource::from_flat_indexed(sorted, Some(7), sorted_bitmap, true);

        for src in [&plain, &indexed] {
            assert_eq!(src.find_flat(2).map(|f| f.id), Some(2));
            assert_eq!(src.find_flat(7).map(|f| f.id), Some(7));
            assert!(src.find_flat(99).is_none());
            let got = src
                .get_many(&RoaringBitmap::from_iter([99u32, 7, 2, 7]))
                .await
                .unwrap();
            assert_eq!(got.iter().map(|f| f.id).collect::<Vec<_>>(), vec![2, 7]);
        }

        let unsorted = Arc::new(vec![
            frag_with_files(7, 20, vec![v2_file("f7.lance", vec![0])]),
            frag_with_files(2, 10, vec![v2_file("f2.lance", vec![0])]),
        ]);
        let unsorted_bitmap = Arc::new(RoaringBitmap::from_iter([7u32, 2]));
        let unsorted_src =
            FragmentSource::from_flat_indexed(unsorted, Some(7), unsorted_bitmap, false);
        assert_eq!(unsorted_src.find_flat(2).map(|f| f.id), Some(2));
        assert_eq!(unsorted_src.find_flat(7).map(|f| f.id), Some(7));
        assert!(unsorted_src.find_flat(3).is_none());
        let got = unsorted_src
            .get_many(&RoaringBitmap::from_iter([7u32, 2]))
            .await
            .unwrap();
        assert_eq!(got.iter().map(|f| f.id).collect::<Vec<_>>(), vec![2, 7]);
    }

    #[test]
    fn empty_table_summary_preserves_max_fragment_watermark() {
        let empty = FragmentSource::from_flat(Arc::new(Vec::new()), Some(41));
        assert_eq!(
            empty.summary(),
            FragmentSummary {
                total_fragments: Some(0),
                total_physical_rows: Some(0),
                total_visible_rows: Some(0),
                next_fragment_id: Some(42),
            }
        );

        let never_allocated = FragmentSource::from_flat(Arc::new(Vec::new()), None);
        assert_eq!(never_allocated.summary().next_fragment_id, Some(0));

        let with_frag = Arc::new(vec![frag_with_files(
            5,
            3,
            vec![v2_file("f5.lance", vec![0])],
        )]);
        let mut overlay = FragmentOverlay::default();
        overlay.remove(5);
        let staged = FragmentSource::staged(
            Arc::new(FragmentSource::from_flat(with_frag, Some(5))),
            overlay,
            None,
        );
        assert_eq!(staged.summary().total_fragments, Some(0));
        assert_eq!(staged.summary().next_fragment_id, Some(6));
    }

    #[tokio::test]
    async fn staged_source_overlays_isolates_snapshots_and_prunes_dropped_files() {
        let arrow_schema = ArrowSchema::new(vec![
            ArrowField::new("a", DataType::Int32, true),
            ArrowField::new("b", DataType::Int32, true),
        ]);
        let schema = Schema::try_from(&arrow_schema).unwrap();
        let f0 = frag_with_files(
            0,
            4,
            vec![
                v2_file("f0-a.lance", vec![0]),
                v2_file("f0-b.lance", vec![1]),
            ],
        );
        let f1 = frag_with_files(1, 4, vec![v2_file("f1.lance", vec![0, 1])]);
        let mut manifest = Manifest::new(
            schema,
            Arc::new(vec![f0, f1]),
            DataStorageFormat::new(ConcreteFileVersion::V2_1),
            Default::default(),
        );
        manifest.max_fragment_id = Some(1);
        let base_manifest = Arc::new(manifest);
        let base_src = FragmentSource::from_flat(Arc::clone(&base_manifest.fragments), Some(1));

        let mut changes =
            StagedChanges::new(base_manifest, Vec::new(), &default_build_config()).unwrap();
        changes
            .apply_step(UserStep::new(
                "drop_b",
                vec![Action::DropField(DropField::new(FieldRef::Committed(1)))],
            ))
            .unwrap();
        let snap_after_drop = changes.fragment_source(base_src.clone());

        let mut step = changes.step("append_and_remove");
        step.remove_fragment(1);
        step.add_fragments(vec![frag_with_files(
            0,
            2,
            vec![v2_file("f2.lance", vec![0])],
        )])
        .unwrap();
        step.commit().unwrap();
        let snap_after_step2 = changes.fragment_source(base_src);

        // First snapshot still sees fragment 1 and does not see fragment 2.
        let s1 = snap_after_drop
            .get_many(&RoaringBitmap::from_iter([0u32, 1, 2]))
            .await
            .unwrap();
        assert_eq!(s1.iter().map(|f| f.id).collect::<Vec<_>>(), vec![0, 1]);
        // File carrying only dropped field 1 is pruned on lazy read (PROP-04).
        assert_eq!(s1[0].files.len(), 1);
        assert_eq!(s1[0].files[0].fields.as_ref(), &[0]);
        assert_eq!(s1[1].files.len(), 1);
        assert_eq!(s1[1].files[0].fields.as_ref(), &[0, -2]);

        let s2 = snap_after_step2
            .get_many(&RoaringBitmap::from_iter([0u32, 1, 2]))
            .await
            .unwrap();
        assert_eq!(s2.iter().map(|f| f.id).collect::<Vec<_>>(), vec![0, 2]);
        assert_eq!(s2[0].files.len(), 1);
        assert_eq!(s2[0].files[0].path.as_str(), "f0-a.lance");
    }

    #[tokio::test]
    async fn scan_batches_paginates_filters_and_rejects_zero_batch_size() {
        let base_frags = Arc::new(vec![
            frag_with_files(1, 1, vec![v2_file("f1.lance", vec![0])]),
            frag_with_files(3, 1, vec![v2_file("f3.lance", vec![0])]),
            frag_with_files(5, 1, vec![v2_file("f5.lance", vec![0])]),
        ]);
        let base = FragmentSource::from_flat(base_frags, Some(5));
        assert!(base.scan_batches(None, 0).try_next().await.is_err());

        let mut overlay = FragmentOverlay::default();
        overlay.remove(3);
        overlay.insert(frag_with_files(2, 1, vec![v2_file("f2.lance", vec![0])]));
        overlay.insert(frag_with_files(6, 1, vec![v2_file("f6.lance", vec![0])]));
        let staged = FragmentSource::staged(Arc::new(base), overlay, None);

        let batches: Vec<Vec<u64>> = staged
            .scan_batches(Some(2), 2)
            .map_ok(|chunk| chunk.into_iter().map(|f| f.id).collect())
            .try_collect()
            .await
            .unwrap();
        assert_eq!(batches, vec![vec![2, 5], vec![6]]);
    }
}
