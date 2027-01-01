// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::borrow::Cow;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use lance_core::cache::{CacheKey, CacheKeySchema, KeyBuilder};
use lance_core::deepsize::DeepSizeOf;
use lance_core::utils::address::RowAddress;
use lance_core::{Error, Result};
use lance_table::format::RowIdMeta;
use lance_table::rowids::prepared::duplicate_live_row_id;
use lance_table::rowids::{
    InlineRowIdSpan, inspect_inline_row_id_span, read_row_ids, segment::U64Segment,
};

use crate::TableView;
use crate::caches::RowIdIndexKey;

/// Maximum number of span-overlapping candidate fragments handled by direct
/// inline wire lookup before falling back to the general index / group path.
pub(super) const INLINE_WIRE_MAX_CANDIDATE_FRAGMENTS: usize = 16;

/// A dense fragment maps an ID to a physical offset by subtraction. Cache only
/// its endpoints and manifest slot. Prefix maxima let a point lookup skip
/// disjoint ranges and still find old and new copies after an update.
#[derive(DeepSizeOf)]
struct InlineRowIdRange {
    start: u64,
    end: u64,
    prefix_end: u64,
    slot: usize,
}

struct InlineRowIdRangesKey<'a> {
    version: u64,
    e_tag: Option<&'a str>,
}

impl CacheKey for InlineRowIdRangesKey<'_> {
    type ValueType = Option<Vec<InlineRowIdRange>>;

    fn key(&self) -> Cow<'_, str> {
        format!(
            "inline_row_id_ranges/{}/{}",
            self.version,
            self.e_tag.unwrap_or_default()
        )
        .into()
    }

    fn type_name() -> &'static str {
        "InlineRowIdRanges"
    }

    fn schema() -> CacheKeySchema {
        CacheKeySchema::new("lance.dataset.inline-row-id-ranges", 1)
    }

    fn write_key(&self, builder: &mut KeyBuilder) {
        builder.write_u64(self.version);
        builder.write_str(self.e_tag.unwrap_or_default());
    }
}

fn inline_row_id_ranges(view: TableView<'_>) -> Result<Option<Vec<InlineRowIdRange>>> {
    if !view.has_inline_manifest_fragments() {
        return Ok(None);
    }
    let mut ranges = Vec::new();
    for (slot, fragment) in view.manifest.fragments.iter().enumerate() {
        let Some(RowIdMeta::Inline(data)) = &fragment.row_id_meta else {
            return Ok(None);
        };
        // A protobuf sequence with one Range (two u64 varints) fits in 32
        // bytes. Avoid decoding an arbitrarily large inline array to reject it.
        if data.len() > 32 {
            return Ok(None);
        }
        let sequence = read_row_ids(data)?;
        let [U64Segment::Range(range)] = sequence.segments() else {
            return Ok(None);
        };
        // Leave legacy or unrepresentable physical addresses to the existing index.
        if u32::try_from(fragment.id).is_err()
            || range.end.saturating_sub(range.start) > u64::from(u32::MAX) + 1
            || slot > 0 && view.manifest.fragments[slot - 1].id >= fragment.id
        {
            return Ok(None);
        }
        if range.is_empty() {
            continue;
        }
        ranges.push(InlineRowIdRange {
            start: range.start,
            end: range.end,
            prefix_end: 0,
            slot,
        });
    }
    ranges.sort_unstable_by_key(|range| range.start);
    let mut prefix_end = 0;
    for range in &mut ranges {
        prefix_end = prefix_end.max(range.end);
        range.prefix_end = prefix_end;
    }
    Ok(Some(ranges))
}

/// Declared inclusive ID span of one validated inline fragment in a snapshot,
/// used by the bounded direct wire lookup path (`with_deletions=true`).
///
/// Prefix maxima let a lookup skip disjoint spans in O(log F) and still find
/// old and new copies after an update.
#[derive(Debug, Clone, Copy, DeepSizeOf)]
pub(super) struct InlineRowIdSpanEntry {
    /// Declared inclusive minimum row ID in this fragment.
    pub start: u64,
    /// Declared inclusive maximum row ID in this fragment.
    pub end: u64,
    /// Maximum `end` across `0..=idx` in sorted-by-`start` order.
    pub prefix_end: u64,
    /// Index into `view.manifest.fragments`.
    pub slot: usize,
    /// `Some(start)` when the entire fragment sequence is a single non-empty
    /// `U64Segment::Range(start..end)`, enabling O(1) subtraction lookup.
    pub single_range_start: Option<u64>,
    /// `true` when non-empty segments appear in strictly increasing order.
    pub is_monotonic: bool,
}

struct InlineRowIdSpansKey<'a> {
    version: u64,
    e_tag: Option<&'a str>,
}

impl CacheKey for InlineRowIdSpansKey<'_> {
    type ValueType = Option<Vec<InlineRowIdSpanEntry>>;

    fn key(&self) -> Cow<'_, str> {
        format!(
            "inline_row_id_spans/{}/{}",
            self.version,
            self.e_tag.unwrap_or_default()
        )
        .into()
    }

    fn type_name() -> &'static str {
        "InlineRowIdSpans"
    }

    fn schema() -> CacheKeySchema {
        CacheKeySchema::new("lance.dataset.inline-row-id-spans", 1)
    }

    fn write_key(&self, builder: &mut KeyBuilder) {
        builder.write_u64(self.version);
        builder.write_str(self.e_tag.unwrap_or_default());
    }
}

fn inline_row_id_spans(view: TableView<'_>) -> Result<Option<Vec<InlineRowIdSpanEntry>>> {
    if !view.has_inline_manifest_fragments() {
        return Ok(None);
    }
    let mut spans = Vec::new();
    for (slot, fragment) in view.manifest.fragments.iter().enumerate() {
        let Some(RowIdMeta::Inline(data)) = &fragment.row_id_meta else {
            return Ok(None);
        };
        // Leave legacy or unrepresentable fragment IDs to the existing index.
        if u32::try_from(fragment.id).is_err()
            || slot > 0 && view.manifest.fragments[slot - 1].id >= fragment.id
        {
            return Ok(None);
        }
        let Some(span) = inspect_inline_row_id_span(data) else {
            return Ok(None);
        };
        match span {
            InlineRowIdSpan::Empty => continue,
            InlineRowIdSpan::NonEmpty {
                min,
                max,
                single_range_start,
                is_monotonic,
            } => {
                spans.push(InlineRowIdSpanEntry {
                    start: min,
                    end: max,
                    prefix_end: 0,
                    slot,
                    single_range_start,
                    is_monotonic,
                });
            }
        }
    }
    spans.sort_unstable_by_key(|span| span.start);
    let mut prefix_end = 0;
    for span in &mut spans {
        prefix_end = prefix_end.max(span.end);
        span.prefix_end = prefix_end;
    }
    Ok(Some(spans))
}

/// Load or compute the cached declared-bound spans for a snapshot whose
/// fragments are all eligible for bounded direct inline wire lookup.
pub(super) async fn cached_inline_row_id_spans(
    view: TableView<'_>,
) -> Result<Arc<Option<Vec<InlineRowIdSpanEntry>>>> {
    let (cache, e_tag) = view
        .state
        .row_visibility_cache(view.manifest, &view.state.index_cache);
    let key = InlineRowIdSpansKey {
        version: view.manifest.version,
        e_tag,
    };
    cache
        .get_or_insert_with_key(key, || async { inline_row_id_spans(view) })
        .await
}

/// Resolve one stable ID using only a dense inline snapshot and its candidate
/// deletion files. The outer None means the snapshot needs the general index;
/// the inner None means the ID is missing or deleted.
async fn lookup_inline_row_id(
    view: TableView<'_>,
    row_id: u64,
    with_deletions: bool,
) -> Result<Option<Option<RowAddress>>> {
    let (cache, e_tag) = view
        .state
        .row_visibility_cache(view.manifest, &view.state.index_cache);
    let key = InlineRowIdRangesKey {
        version: view.manifest.version,
        e_tag,
    };
    let ranges = cache
        .get_or_insert_with_key(key, || async { inline_row_id_ranges(view) })
        .await?;
    let Some(ranges) = ranges.as_ref() else {
        return Ok(None);
    };
    let lower = ranges.partition_point(|range| range.prefix_end <= row_id);
    let upper = ranges.partition_point(|range| range.start <= row_id);
    let mut lookups = Vec::new();
    for idx in lower..upper {
        let range = &ranges[idx];
        if range.end <= row_id {
            continue;
        }
        let fragment = &view.manifest.fragments[range.slot];
        let address = RowAddress::new_from_parts(fragment.id as u32, (row_id - range.start) as u32);
        // The general ignore-deletions index also applies tombstones to a
        // fragment whose span overlaps another, even for its unique IDs.
        let overlaps = idx > 0 && ranges[idx - 1].prefix_end > range.start
            || ranges
                .get(idx + 1)
                .is_some_and(|next| next.start < range.end);
        lookups.push(async move {
            if (with_deletions || overlaps)
                && let Some(file) = &fragment.deletion_file
                && view
                    .read_deletion_file(fragment.id, file)
                    .await?
                    .contains(address.row_offset())
            {
                return Ok(None);
            }
            Ok::<_, Error>(Some(address))
        });
    }
    let mut live = None;
    let mut candidates =
        futures::stream::iter(lookups).buffer_unordered(view.state.storage.io_parallelism());
    while let Some(candidate) = candidates.try_next().await? {
        if let Some(address) = candidate
            && live.replace(address).is_some()
        {
            return Err(duplicate_live_row_id(row_id));
        }
    }
    Ok(Some(live))
}

/// Resolve one stable ID from a resident complete index or a snapshot of dense
/// inline ranges. The outer None means that neither can answer; the inner None
/// means the ID is missing or deleted.
pub(super) async fn try_resolve_point_take_row_id(
    view: TableView<'_>,
    row_id: u64,
    with_deletions: bool,
) -> Result<Option<Option<RowAddress>>> {
    let (scoped_cache, e_tag) = view
        .state
        .row_visibility_cache(view.manifest, &view.state.index_cache);
    if let Some(index) = scoped_cache
        .get_with_key(&RowIdIndexKey {
            version: view.manifest.version,
            with_deletions,
            e_tag,
        })
        .await
    {
        return Ok(Some(index.get(row_id)?));
    }
    lookup_inline_row_id(view, row_id, with_deletions).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TableBuilder;
    use crate::rowids::get_row_id_index_with_cache;
    use crate::rowids::resolve::{RowIdLookup, resolve_take_row_ids};
    use crate::test_util::{publish_manifest, write_file};
    use arrow_array::record_batch;
    use lance_core::datatypes::Schema;
    use lance_core::utils::deletion::DeletionVector;
    use lance_file::version::ConcreteFileVersion;
    use lance_io::storage::Path;
    use lance_io::storage::Storage;
    use lance_table::format::{
        DataStorageFormat, DeletionFile, DeletionFileType, Fragment, Manifest, RowIdMeta,
    };
    use lance_table::io::deletion::write_deletion_file;
    use lance_table::rowids::{RowIdSequence, write_row_ids};

    #[tokio::test]
    async fn table_ignore_deletions_uses_declared_bitmap_bounds_for_overlap() {
        // Fragment 0 declares RangeWithBitmap 10..13 with bit 0 cleared (holds 11, 12);
        // row 11 (offset 0) is deleted. Fragment 1 holds Range 10..11 (row 10).
        // Declared bounds (10..=12 and 10..=10) overlap at 10, so `with_deletions = false`
        // must still apply fragment 0's deletion vector and return None for 11,
        // matching `get_row_id_index_with_cache(..., false)`.
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let f0_file = write_file(
            &store,
            &base,
            "0.lance",
            &record_batch!(("i", Int32, [11, 12])).unwrap(),
            version,
        )
        .await;
        let f1_file = write_file(
            &store,
            &base,
            "1.lance",
            &record_batch!(("i", Int32, [10])).unwrap(),
            version,
        )
        .await;

        use prost::Message;
        let seq0_bytes = lance_table::format::pb::RowIdSequence {
            segments: vec![lance_table::format::pb::U64Segment {
                segment: Some(
                    lance_table::format::pb::u64_segment::Segment::RangeWithBitmap(
                        lance_table::format::pb::u64_segment::RangeWithBitmap {
                            start: 10,
                            end: 13,
                            bitmap: vec![0b0000_0110], // bits 1 and 2 set -> IDs 11, 12; endpoint hole at 10
                        },
                    ),
                ),
            }],
        }
        .encode_to_vec();
        // Verify we are testing the bitmap/holed declared-bounds case with endpoint hole.
        assert_eq!(
            inspect_inline_row_id_span(&seq0_bytes),
            Some(InlineRowIdSpan::NonEmpty {
                min: 10,
                max: 12,
                single_range_start: None,
                is_monotonic: true,
            })
        );

        let del0 = write_deletion_file(&base, 0, 1, &DeletionVector::from_iter([0u32]), &store, 0)
            .await
            .unwrap();
        let frag0 = Fragment {
            files: vec![f0_file],
            physical_rows: Some(2),
            row_id_meta: Some(RowIdMeta::Inline(seq0_bytes.into())),
            deletion_file: del0,
            ..Fragment::new(0)
        };
        let frag1 = Fragment {
            files: vec![f1_file],
            physical_rows: Some(1),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(10..11)).into(),
            )),
            ..Fragment::new(1)
        };

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![frag0, frag1]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 100;
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        let spans = cached_inline_row_id_spans(table.view()).await.unwrap();
        let spans = spans.as_ref().as_ref().expect("inline spans computed");
        assert_eq!(spans.len(), 2);
        assert_eq!((spans[0].start, spans[0].end), (10, 12));
        assert_eq!((spans[1].start, spans[1].end), (10, 10));
        // The point lookup leaves non-range bitmap fragments to the complete index.
        assert_eq!(
            try_resolve_point_take_row_id(table.view(), 11, false)
                .await
                .unwrap(),
            None
        );
        let resolved = resolve_take_row_ids(table.view(), &[11], false, RowIdLookup::CompleteIndex)
            .await
            .unwrap()
            .unwrap();
        let fresh = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        let cache = fresh
            .state
            .session
            .index_cache()
            .with_key_prefix(fresh.uri());
        let oracle = get_row_id_index_with_cache(&fresh, false, &cache)
            .await
            .unwrap()
            .unwrap()
            .get(11)
            .unwrap();
        assert_eq!(resolved, vec![None]);
        assert_eq!(resolved[0], oracle);
    }

    #[tokio::test]
    async fn multi_id_take_skips_an_unreadable_deletion_file_outside_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let f0_file = write_file(
            &store,
            &base,
            "0.lance",
            &record_batch!(("i", Int32, [0, 1, 2, 3])).unwrap(),
            version,
        )
        .await;
        let f1_file = write_file(
            &store,
            &base,
            "1.lance",
            &record_batch!(("i", Int32, [4, 5, 6, 7])).unwrap(),
            version,
        )
        .await;

        let frag0 = Fragment {
            files: vec![f0_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(0..4)).into(),
            )),
            ..Fragment::new(0)
        };
        let frag1 = Fragment {
            files: vec![f1_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(100..104)).into(),
            )),
            deletion_file: Some(DeletionFile {
                read_version: 1,
                id: 999,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            }),
            ..Fragment::new(1)
        };

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![frag0, frag1]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 200;
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        // Only fragment 0 can hold these IDs, so fragment 1's file is not read.
        assert_eq!(
            resolve_take_row_ids(table.view(), &[0, 1], true, RowIdLookup::CompleteIndex)
                .await
                .unwrap(),
            Some(vec![
                Some(RowAddress::new_from_parts(0, 0)),
                Some(RowAddress::new_from_parts(0, 1))
            ])
        );
        // An ID in its span needs the file, and reports that it is missing.
        assert!(
            resolve_take_row_ids(table.view(), &[0, 100], true, RowIdLookup::CompleteIndex)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn single_id_bitmap_take_skips_an_unreadable_deletion_file_outside_candidates() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let f0_file = write_file(
            &store,
            &base,
            "0.lance",
            &record_batch!(("i", Int32, [0, 2, 3])).unwrap(),
            version,
        )
        .await;
        let f1_file = write_file(
            &store,
            &base,
            "1.lance",
            &record_batch!(("i", Int32, [100, 101, 102, 103])).unwrap(),
            version,
        )
        .await;

        use prost::Message;
        let seq0_bytes = lance_table::format::pb::RowIdSequence {
            segments: vec![lance_table::format::pb::U64Segment {
                segment: Some(
                    lance_table::format::pb::u64_segment::Segment::RangeWithBitmap(
                        lance_table::format::pb::u64_segment::RangeWithBitmap {
                            start: 0,
                            end: 4,
                            bitmap: vec![0b0000_1101], // IDs 0, 2, 3
                        },
                    ),
                ),
            }],
        }
        .encode_to_vec();

        let frag0 = Fragment {
            files: vec![f0_file],
            physical_rows: Some(3),
            row_id_meta: Some(RowIdMeta::Inline(seq0_bytes.into())),
            ..Fragment::new(0)
        };
        let frag1 = Fragment {
            files: vec![f1_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(100..104)).into(),
            )),
            deletion_file: Some(DeletionFile {
                read_version: 1,
                id: 999,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            }),
            ..Fragment::new(1)
        };

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![frag0, frag1]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 200;
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        assert_eq!(
            resolve_take_row_ids(table.view(), &[0], true, RowIdLookup::CompleteIndex)
                .await
                .unwrap(),
            Some(vec![Some(RowAddress::new_from_parts(0, 0))])
        );
        assert!(
            resolve_take_row_ids(table.view(), &[100], true, RowIdLookup::CompleteIndex)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn table_single_id_adjacent_wire_ranges_keep_fast_path_past_unrelated_missing_deletion() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let f0_file = write_file(
            &store,
            &base,
            "0.lance",
            &record_batch!(("i", Int32, [0, 1, 2, 3])).unwrap(),
            version,
        )
        .await;
        let f1_file = write_file(
            &store,
            &base,
            "1.lance",
            &record_batch!(("i", Int32, [100, 101, 102, 103])).unwrap(),
            version,
        )
        .await;

        // Encode two contiguous wire ranges `0..2` and `2..4` that `read_row_ids`
        // folds into a single `Range(0..4)`.
        use prost::Message;
        let seq0_bytes = lance_table::format::pb::RowIdSequence {
            segments: vec![
                lance_table::format::pb::U64Segment {
                    segment: Some(lance_table::format::pb::u64_segment::Segment::Range(
                        lance_table::format::pb::u64_segment::Range { start: 0, end: 2 },
                    )),
                },
                lance_table::format::pb::U64Segment {
                    segment: Some(lance_table::format::pb::u64_segment::Segment::Range(
                        lance_table::format::pb::u64_segment::Range { start: 2, end: 4 },
                    )),
                },
            ],
        }
        .encode_to_vec();

        let frag0 = Fragment {
            files: vec![f0_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(seq0_bytes.into())),
            ..Fragment::new(0)
        };
        let frag1 = Fragment {
            files: vec![f1_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(100..104)).into(),
            )),
            deletion_file: Some(DeletionFile {
                read_version: 1,
                id: 999,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            }),
            ..Fragment::new(1)
        };

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![frag0, frag1]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 200;
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        // Only fragment 0 can hold these IDs, so frag1's missing deletion file
        // is not read.
        assert_eq!(
            resolve_take_row_ids(table.view(), &[0], true, RowIdLookup::CompleteIndex)
                .await
                .unwrap()
                .unwrap(),
            vec![Some(RowAddress::new_from_parts(0, 0))]
        );
        assert_eq!(
            resolve_take_row_ids(table.view(), &[3], true, RowIdLookup::CompleteIndex)
                .await
                .unwrap()
                .unwrap(),
            vec![Some(RowAddress::new_from_parts(0, 3))]
        );
    }

    #[tokio::test]
    async fn single_id_five_adjacent_wire_ranges_skip_an_unrelated_unreadable_deletion_file() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let f0_file = write_file(
            &store,
            &base,
            "0.lance",
            &record_batch!(("i", Int32, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9])).unwrap(),
            version,
        )
        .await;
        let f1_file = write_file(
            &store,
            &base,
            "1.lance",
            &record_batch!(("i", Int32, [100, 101, 102, 103])).unwrap(),
            version,
        )
        .await;

        // Five contiguous wire ranges `0..2`..`8..10` encode to > 32 bytes, too
        // long for the single-range decoder; frag1's file still is not needed.
        use prost::Message;
        let seq0_bytes = lance_table::format::pb::RowIdSequence {
            segments: [(0, 2), (2, 4), (4, 6), (6, 8), (8, 10)]
                .into_iter()
                .map(|(start, end)| lance_table::format::pb::U64Segment {
                    segment: Some(lance_table::format::pb::u64_segment::Segment::Range(
                        lance_table::format::pb::u64_segment::Range { start, end },
                    )),
                })
                .collect(),
        }
        .encode_to_vec();
        assert!(seq0_bytes.len() > 32, "encoded len={}", seq0_bytes.len());

        let frag0 = Fragment {
            files: vec![f0_file],
            physical_rows: Some(10),
            row_id_meta: Some(RowIdMeta::Inline(seq0_bytes.into())),
            ..Fragment::new(0)
        };
        let frag1 = Fragment {
            files: vec![f1_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(100..104)).into(),
            )),
            deletion_file: Some(DeletionFile {
                read_version: 1,
                id: 999,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            }),
            ..Fragment::new(1)
        };

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![frag0, frag1]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 200;
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        assert_eq!(
            resolve_take_row_ids(table.view(), &[0], true, RowIdLookup::CompleteIndex)
                .await
                .unwrap(),
            Some(vec![Some(RowAddress::new_from_parts(0, 0))])
        );
    }

    #[tokio::test]
    async fn table_single_id_seventeen_overlapping_ranges_keeps_fast_path_past_unrelated_missing_deletion()
     {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let mut fragments = Vec::new();
        for frag_id in 0..17u64 {
            let file = write_file(
                &store,
                &base,
                &format!("{frag_id}.lance"),
                &record_batch!(("i", Int32, [0, 1, 2, 3])).unwrap(),
                version,
            )
            .await;
            let deletion_file = if frag_id < 16 {
                write_deletion_file(
                    &base,
                    frag_id,
                    1,
                    &DeletionVector::from_iter([0u32]),
                    &store,
                    0,
                )
                .await
                .unwrap()
            } else {
                None
            };
            fragments.push(Fragment {
                files: vec![file],
                physical_rows: Some(4),
                row_id_meta: Some(RowIdMeta::Inline(
                    write_row_ids(&RowIdSequence::from(0..4)).into(),
                )),
                deletion_file,
                ..Fragment::new(frag_id)
            });
        }
        // Unrelated 18th fragment with missing deletion file must not be read.
        let extra_file = write_file(
            &store,
            &base,
            "17.lance",
            &record_batch!(("i", Int32, [100, 101, 102, 103])).unwrap(),
            version,
        )
        .await;
        fragments.push(Fragment {
            files: vec![extra_file],
            physical_rows: Some(4),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(100..104)).into(),
            )),
            deletion_file: Some(DeletionFile {
                read_version: 1,
                id: 999,
                file_type: DeletionFileType::Bitmap,
                num_deleted_rows: Some(1),
                base_id: None,
                path: None,
                inline: None,
            }),
            ..Fragment::new(17)
        });

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(fragments),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 200;
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        assert_eq!(
            resolve_take_row_ids(table.view(), &[0], true, RowIdLookup::CompleteIndex)
                .await
                .unwrap()
                .unwrap(),
            vec![Some(RowAddress::new_from_parts(16, 0))]
        );
    }

    async fn load_cold_lsm_table(uri: &str, lsm_manifest: Manifest) -> crate::Table {
        let mut table = TableBuilder::from_uri(uri)
            .with_session(Arc::new(crate::TableSession::default()))
            .load()
            .await
            .unwrap();
        table.manifest = Arc::new(lsm_manifest);
        table
    }

    async fn ensure_fragment_file_sizes(
        store: &Storage,
        base: &Path,
        manifest: &Manifest,
    ) -> Manifest {
        let mut out = manifest.clone();
        for frag in Arc::make_mut(&mut out.fragments).iter_mut() {
            for df in &mut frag.files {
                if df.file_size_bytes.get().is_none() {
                    let path = base.child("data").child(df.path.as_str());
                    let sz = store.size(&path).await.unwrap();
                    df.file_size_bytes = std::num::NonZero::new(sz).into();
                }
            }
        }
        out
    }

    #[tokio::test]
    async fn lsm_manifest_skips_inline_range_and_span_caches() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut flat = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        flat.next_row_id = 100;
        flat.max_fragment_id = Some(3);
        publish_manifest(&store, &base, &mut flat).await;

        let mut lsm = flat.clone();
        lsm.version = 2;
        lsm.writer_feature_flags |= lance_table::feature_flags::FLAG_MANIFEST_LSM;
        lsm.reader_feature_flags |= lance_table::feature_flags::FLAG_MANIFEST_LSM;
        lsm.manifest_lsm = Some(Box::new(lance_table::format::ManifestLsmMetadata {
            format_version: lance_table::format::MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: 4,
            total_rows: 16,
            visible_rows: 16,
            total_data_files: 0,
            total_data_file_bytes: 0,
            total_deletion_files: 0,
            superblock: lance_table::format::LsmSuperblockLocation::Inline(Box::default()),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        }));

        let table = load_cold_lsm_table(dir.path().to_str().unwrap(), lsm).await;

        assert!(table.is_manifest_lsm());
        assert!(inline_row_id_ranges(table.view()).unwrap().is_none());
        assert!(inline_row_id_spans(table.view()).unwrap().is_none());
        assert!(
            cached_inline_row_id_spans(table.view())
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            try_resolve_point_take_row_id(table.view(), 0, true)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn lsm_fragment_bitmap_reads_zero_fragment_leaves() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut fragments = Vec::new();
        for fid in 0..24u64 {
            let b = record_batch!(("i", Int32, [fid as i32, (fid + 100) as i32])).unwrap();
            let df = write_file(&store, &base, &format!("f-{fid}.lance"), &b, version).await;
            let frag = Fragment {
                files: vec![df],
                physical_rows: Some(2),
                row_id_meta: Some(RowIdMeta::Inline(
                    write_row_ids(&RowIdSequence::from((fid * 2)..(fid * 2 + 2))).into(),
                )),
                ..Fragment::new(fid)
            };
            fragments.push(frag);
        }

        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(fragments),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 100;
        manifest.max_fragment_id = Some(23);
        manifest.reader_feature_flags |= lance_table::feature_flags::FLAG_STABLE_ROW_IDS;
        manifest.writer_feature_flags |= lance_table::feature_flags::FLAG_STABLE_ROW_IDS;
        publish_manifest(&store, &base, &mut manifest).await;

        let uri = dir.path().to_str().unwrap();
        let lsm_cfg = lance_table::io::manifest_lsm::LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries: 4,
            sst_leaves: 2,
            ..Default::default()
        };
        let sized_flat = ensure_fragment_file_sizes(&store, &base, &manifest).await;
        let lsm_v2 = lance_table::io::manifest_lsm::cutover_flat_to_lsm(
            &store,
            &base,
            &sized_flat,
            &[],
            sized_flat.version + 1,
            1_000,
            &lsm_cfg,
        )
        .await
        .unwrap();

        let cold_clean = load_cold_lsm_table(uri, lsm_v2.clone()).await;
        cold_clean.lsm_reader().cache().reset_stats();
        let bm_clean = cold_clean.view().load_fragment_bitmap().await.unwrap();
        assert_eq!(
            bm_clean.as_ref(),
            &roaring::RoaringBitmap::from_iter(0..24u32)
        );
        assert_eq!(
            cold_clean.view().fragment_bitmap().as_ref(),
            bm_clean.as_ref()
        );
        let diag_clean = cold_clean.lsm_reader().cache().diagnostics().snapshot();
        assert_eq!(
            diag_clean.leaf_misses, 0,
            "clean L2 resolve_fragment_bitmap() must read 0 fragment leaves"
        );
        assert_eq!(diag_clean.ipc_decodes, 0);

        let b24 = record_batch!(("i", Int32, [24, 124])).unwrap();
        let mut df24 = write_file(&store, &base, "f-24.lance", &b24, version).await;
        if df24.file_size_bytes.get().is_none() {
            let sz = store
                .size(&base.child("data").child("f-24.lance"))
                .await
                .unwrap();
            df24.file_size_bytes = std::num::NonZero::new(sz).into();
        }
        let f24 = Fragment {
            files: vec![df24],
            physical_rows: Some(2),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(48u64..50u64)).into(),
            )),
            ..Fragment::new(24)
        };
        let f5 = cold_clean.view().load_fragment(5).await.unwrap().unwrap();
        let mut delta = lance_table::io::manifest_lsm::LsmCommitDelta {
            version: lsm_v2.version + 1,
            timestamp_nanos: 2_000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(24),
            next_row_id: 100,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: 0,
            extra_writer_flags: 0,
        };
        lsm_delta_push_remove(&mut delta, &f5);
        lsm_delta_push_upsert(&mut delta, None, &f24);
        let dirty_manifest = lance_table::io::manifest_lsm::build_lsm_commit_manifest(
            &store,
            &base,
            &cold_clean.lsm_reader(),
            &lsm_v2,
            delta,
            &lsm_cfg,
        )
        .await
        .unwrap();

        let cold_dirty = load_cold_lsm_table(uri, dirty_manifest.clone()).await;
        cold_dirty.lsm_reader().cache().reset_stats();
        let bm_dirty = cold_dirty.view().load_fragment_bitmap().await.unwrap();
        let mut expected = roaring::RoaringBitmap::from_iter(0..25u32);
        expected.remove(5);
        assert_eq!(bm_dirty.as_ref(), &expected);
        assert_eq!(cold_dirty.view().fragment_bitmap().as_ref(), &expected);
        let diag_dirty = cold_dirty.lsm_reader().cache().diagnostics().snapshot();
        assert_eq!(
            diag_dirty.leaf_misses, 0,
            "spilled-L0 resolve_fragment_bitmap() must read 0 fragment leaves"
        );
        assert_eq!(diag_dirty.ipc_decodes, 0);

        let cold_async = load_cold_lsm_table(uri, dirty_manifest).await;
        cold_async.lsm_reader().cache().reset_stats();
        let bm_async = cold_async.view().load_fragment_bitmap().await.unwrap();
        assert_eq!(bm_async.as_ref(), &expected);
        assert_eq!(
            cold_async
                .lsm_reader()
                .cache()
                .diagnostics()
                .snapshot()
                .leaf_misses,
            0
        );
    }

    #[tokio::test]
    async fn lsm_row_id_take_returns_live_updated_copy_over_older_soft_deleted_copy() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut fragments = Vec::new();
        for fid in 0..24u64 {
            let start = (fid * 4) as i32;
            let b = record_batch!(("i", Int32, [start, start + 1, start + 2, start + 3])).unwrap();
            let df = write_file(&store, &base, &format!("u-{fid}.lance"), &b, version).await;
            let r0 = fid * 4;
            let frag = Fragment {
                files: vec![df],
                physical_rows: Some(4),
                row_id_meta: Some(RowIdMeta::Inline(
                    write_row_ids(&RowIdSequence::from(r0..(r0 + 4))).into(),
                )),
                ..Fragment::new(fid)
            };
            fragments.push(frag);
        }

        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(fragments),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 200;
        manifest.max_fragment_id = Some(23);
        manifest.reader_feature_flags |= lance_table::feature_flags::FLAG_STABLE_ROW_IDS;
        manifest.writer_feature_flags |= lance_table::feature_flags::FLAG_STABLE_ROW_IDS;
        publish_manifest(&store, &base, &mut manifest).await;

        let uri = dir.path().to_str().unwrap();
        let lsm_cfg = lance_table::io::manifest_lsm::LsmConfig {
            inline_superblock_bytes: 0,
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries: 4,
            sst_leaves: 2,
            ..Default::default()
        };
        let sized_flat = ensure_fragment_file_sizes(&store, &base, &manifest).await;
        let lsm_v2 = lance_table::io::manifest_lsm::cutover_flat_to_lsm(
            &store,
            &base,
            &sized_flat,
            &[],
            sized_flat.version + 1,
            1_000,
            &lsm_cfg,
        )
        .await
        .unwrap();
        let table = load_cold_lsm_table(uri, lsm_v2.clone()).await;

        let del_vec = DeletionVector::from_iter([1u32]);
        let next_ver = lsm_v2.version + 1;
        let del_file = write_deletion_file(&base, 1, next_ver, &del_vec, &store, 0)
            .await
            .unwrap()
            .expect("deletion file");
        let f1_old = table.view().load_fragment(1).await.unwrap().unwrap();

        let b24 = record_batch!(("i", Int32, [9999])).unwrap();
        let mut df24 = write_file(&store, &base, "u-24.lance", &b24, version).await;
        if df24.file_size_bytes.get().is_none() {
            let sz = store
                .size(&base.child("data").child("u-24.lance"))
                .await
                .unwrap();
            df24.file_size_bytes = std::num::NonZero::new(sz).into();
        }
        let f24 = Fragment {
            files: vec![df24],
            physical_rows: Some(1),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(5u64..6u64)).into(),
            )),
            ..Fragment::new(24)
        };

        let mut delta = lance_table::io::manifest_lsm::LsmCommitDelta {
            version: next_ver,
            timestamp_nanos: 2_000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
            data_files_delta: 0,
            data_file_bytes_delta: 0,
            deletion_files_delta: 0,
            idx_actions: vec![],
            updated_schema: None,
            next_max_fragment_id: Some(24),
            next_row_id: 200,
            next_max_allocated_field_id: None,
            next_max_clustering_id: 0,
            transaction_file: None,
            extra_reader_flags: lance_table::feature_flags::FLAG_DELETION_FILES,
            extra_writer_flags: lance_table::feature_flags::FLAG_DELETION_FILES,
        };
        lsm_delta_push_replace_deletion(&mut delta, &f1_old, Some(&del_file));
        lsm_delta_push_upsert(&mut delta, None, &f24);
        let updated_manifest = lance_table::io::manifest_lsm::build_lsm_commit_manifest(
            &store,
            &base,
            &table.lsm_reader(),
            &lsm_v2,
            delta,
            &lsm_cfg,
        )
        .await
        .unwrap();

        let drain_cfg = lance_table::io::manifest_lsm::LsmConfig {
            compaction_policy: lance_table::io::manifest_lsm::CompactionPolicy::FullDrain,
            ..lsm_cfg.clone()
        };
        let drain_plan = lance_table::io::manifest_lsm::plan_domain_compaction(
            &store,
            &base,
            &table.lsm_reader(),
            &updated_manifest,
            lance_table::format::LsmDomain::Frag,
            &drain_cfg,
        )
        .await
        .unwrap()
        .expect("full drain plan");
        let sb_updated = table
            .lsm_reader()
            .load_superblock(&updated_manifest)
            .await
            .unwrap();
        let drained_manifest = lance_table::io::manifest_lsm::build_compacted_manifest(
            &store,
            &base,
            &updated_manifest,
            &sb_updated,
            &drain_plan,
            3_000,
        )
        .await
        .unwrap()
        .expect("drained manifest");

        for (phase, candidate_manifest) in [
            ("spilled_l0", updated_manifest),
            ("full_drain_l2", drained_manifest),
        ] {
            let cold = load_cold_lsm_table(uri, candidate_manifest).await;
            cold.lsm_reader().cache().reset_stats();
            let addrs = crate::rowids::resolve::resolve_take_row_ids(
                cold.view(),
                &[5],
                true,
                RowIdLookup::CompleteIndex,
            )
            .await
            .unwrap()
            .expect("stable row ids enabled");
            assert_eq!(
                addrs,
                vec![Some(RowAddress::new_from_parts(24, 0))],
                "[{phase}] must return live updated copy in frag 24, NOT soft-deleted copy in frag 1"
            );
        }
    }

    fn lsm_delta_push_upsert(
        delta: &mut lance_table::io::manifest_lsm::LsmCommitDelta,
        prev: Option<&Fragment>,
        next: &Fragment,
    ) {
        use lance_table::io::manifest_lsm::{fragment_lsm_counts, make_upsert_frag_action};
        let next_counts = fragment_lsm_counts(next).unwrap();
        let action = make_upsert_frag_action(prev, next).unwrap();
        match prev {
            Some(p) => {
                let prev_counts = fragment_lsm_counts(p).unwrap();
                delta.total_rows_delta +=
                    next_counts.physical_rows as i64 - prev_counts.physical_rows as i64;
                delta.data_files_delta +=
                    next_counts.data_files as i64 - prev_counts.data_files as i64;
                delta.data_file_bytes_delta += i128::from(next_counts.data_file_bytes)
                    - i128::from(prev_counts.data_file_bytes);
                delta.deletion_files_delta +=
                    next_counts.deletion_files as i64 - prev_counts.deletion_files as i64;
            }
            None => {
                delta.frag_count_delta += 1;
                delta.total_rows_delta += next_counts.physical_rows as i64;
                delta.data_files_delta += next_counts.data_files as i64;
                delta.data_file_bytes_delta += i128::from(next_counts.data_file_bytes);
                delta.deletion_files_delta += next_counts.deletion_files as i64;
            }
        }
        delta.frag_actions.push(action);
    }

    fn lsm_delta_push_replace_deletion(
        delta: &mut lance_table::io::manifest_lsm::LsmCommitDelta,
        prev: &Fragment,
        new_deletion: Option<&DeletionFile>,
    ) {
        use lance_table::io::manifest_lsm::make_replace_deletion_action;
        let action = make_replace_deletion_action(prev, new_deletion).unwrap();
        let prev_del = i64::from(prev.deletion_file.as_ref().is_some_and(|d| !d.is_inline()));
        let next_del = i64::from(new_deletion.is_some_and(|d| !d.is_inline()));
        delta.deletion_files_delta += next_del - prev_del;
        delta.frag_actions.push(action);
    }

    fn lsm_delta_push_remove(
        delta: &mut lance_table::io::manifest_lsm::LsmCommitDelta,
        prev: &Fragment,
    ) {
        use lance_table::io::manifest_lsm::{fragment_lsm_counts, make_remove_frag_action};
        let prev_counts = fragment_lsm_counts(prev).unwrap();
        let action = make_remove_frag_action(prev).unwrap();
        delta.frag_count_delta -= 1;
        delta.total_rows_delta -= prev_counts.physical_rows as i64;
        delta.data_files_delta -= prev_counts.data_files as i64;
        delta.data_file_bytes_delta -= i128::from(prev_counts.data_file_bytes);
        delta.deletion_files_delta -= prev_counts.deletion_files as i64;
        delta.frag_actions.push(action);
    }
}
