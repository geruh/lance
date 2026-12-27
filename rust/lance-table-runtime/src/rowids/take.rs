// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use futures::{StreamExt, TryStreamExt};
use lance_core::cache::{CacheKey, CacheKeySchema, KeyBuilder, LanceCache};
use lance_core::deepsize::DeepSizeOf;
use lance_core::utils::address::RowAddress;
use lance_core::{Error, Result};
use lance_table::format::{Fragment, RowIdMeta};
use lance_table::rowids::{
    InlineRowIdSpan, inspect_inline_row_id_span, read_row_ids, segment::U64Segment,
};
use roaring::RoaringBitmap;

use super::{get_row_id_index_with_cache, load_row_id_index_for_fragments};
use crate::Table;
use crate::caches::RowIdIndexKey;
use crate::io::deletion::read_table_deletion_file;

/// Maximum number of span-overlapping candidate fragments handled by direct
/// inline wire lookup in `Dataset` before falling back to the general index /
/// group path.
#[doc(hidden)]
pub const INLINE_WIRE_MAX_CANDIDATE_FRAGMENTS: usize = 16;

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

fn inline_row_id_ranges(table: &Table) -> Result<Option<Vec<InlineRowIdRange>>> {
    if !table.view().has_inline_manifest_fragments() {
        return Ok(None);
    }
    let mut ranges = Vec::new();
    for (slot, fragment) in table.manifest.fragments.iter().enumerate() {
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
            || slot > 0 && table.manifest.fragments[slot - 1].id >= fragment.id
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
/// used by `Dataset`'s bounded direct wire lookup path (`with_deletions=true`).
///
/// Prefix maxima let a lookup skip disjoint spans in O(log F) and still find
/// old and new copies after an update.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, DeepSizeOf)]
pub struct InlineRowIdSpanEntry {
    /// Declared inclusive minimum row ID in this fragment.
    pub start: u64,
    /// Declared inclusive maximum row ID in this fragment.
    pub end: u64,
    /// Maximum `end` across `0..=idx` in sorted-by-`start` order.
    pub prefix_end: u64,
    /// Index into `table.manifest.fragments`.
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

fn inline_row_id_spans(table: &Table) -> Result<Option<Vec<InlineRowIdSpanEntry>>> {
    if !table.view().has_inline_manifest_fragments() {
        return Ok(None);
    }
    let mut spans = Vec::new();
    for (slot, fragment) in table.manifest.fragments.iter().enumerate() {
        let Some(RowIdMeta::Inline(data)) = &fragment.row_id_meta else {
            return Ok(None);
        };
        // Leave legacy or unrepresentable fragment IDs to the existing index.
        if u32::try_from(fragment.id).is_err()
            || slot > 0 && table.manifest.fragments[slot - 1].id >= fragment.id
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
///
/// Workspace-internal helper shared by `lance-table-runtime` and `lance`.
#[doc(hidden)]
pub async fn cached_inline_row_id_spans(
    table: &Table,
    cache: &LanceCache,
) -> Result<Arc<Option<Vec<InlineRowIdSpanEntry>>>> {
    let (cache, e_tag) = table.state.row_visibility_cache(&table.manifest, cache);
    let key = InlineRowIdSpansKey {
        version: table.manifest.version,
        e_tag,
    };
    cache
        .get_or_insert_with_key(key, || async { inline_row_id_spans(table) })
        .await
}

/// Resolve one stable ID using only a dense inline snapshot and its candidate
/// deletion files. The outer None means the snapshot needs the general index;
/// the inner None means the ID is missing or deleted.
async fn lookup_inline_row_id(
    table: &Table,
    row_id: u64,
    with_deletions: bool,
    cache: &LanceCache,
) -> Result<Option<Option<RowAddress>>> {
    let (cache, e_tag) = table.state.row_visibility_cache(&table.manifest, cache);
    let key = InlineRowIdRangesKey {
        version: table.manifest.version,
        e_tag,
    };
    let ranges = cache
        .get_or_insert_with_key(key, || async { inline_row_id_ranges(table) })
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
        let fragment = &table.manifest.fragments[range.slot];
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
                && read_table_deletion_file(table, fragment.id, file)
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
        futures::stream::iter(lookups).buffer_unordered(table.state.storage.io_parallelism());
    while let Some(candidate) = candidates.try_next().await? {
        if let Some(address) = candidate
            && live.replace(address).is_some()
        {
            return Err(Error::internal(format!(
                "row id index corrupt: stable row id {row_id} is live in multiple fragments"
            )));
        }
    }
    Ok(Some(live))
}

#[doc(hidden)]
pub async fn try_resolve_point_take_row_id(
    table: &Table,
    row_id: u64,
    with_deletions: bool,
) -> Result<Option<Option<RowAddress>>> {
    let cache = table
        .state
        .session
        .index_cache()
        .with_key_prefix(table.uri());
    let (scoped_cache, e_tag) = table.state.row_visibility_cache(&table.manifest, &cache);
    if let Some(index) = scoped_cache
        .get_with_key(&RowIdIndexKey {
            version: table.manifest.version,
            with_deletions,
            e_tag,
        })
        .await
    {
        return Ok(Some(index.get(row_id)?));
    }
    lookup_inline_row_id(table, row_id, with_deletions, &cache).await
}

async fn resolve_external_lsm_take_row_ids_with_fragments(
    table: &Table,
    row_ids: &[u64],
    cache: &LanceCache,
) -> Result<(Vec<Option<RowAddress>>, Option<HashMap<u32, Fragment>>)> {
    if row_ids.is_empty() {
        return Ok((Vec::new(), None));
    }
    let next_row_id = table.manifest.next_row_id;
    if row_ids.iter().all(|id| *id >= next_row_id) {
        return Ok((vec![None; row_ids.len()], None));
    }
    let (scoped_cache, e_tag) = table.state.row_visibility_cache(&table.manifest, cache);
    if let Some(index) = scoped_cache
        .get_with_key(&RowIdIndexKey {
            version: table.manifest.version,
            with_deletions: true,
            e_tag,
        })
        .await
    {
        return Ok((index.get_many(row_ids)?, None));
    }
    let mut unique_ids: Vec<u64> = row_ids
        .iter()
        .copied()
        .filter(|&id| id < next_row_id)
        .collect();
    unique_ids.sort_unstable();
    unique_ids.dedup();
    let candidates = table
        .view()
        .resolve_fragments_for_row_id_lookup(&unique_ids)
        .await?;
    if candidates.is_empty() {
        return Ok((vec![None; row_ids.len()], None));
    }
    let index = load_row_id_index_for_fragments(table, &candidates, true).await?;
    let addresses = index.get_many(row_ids)?;
    let needed: RoaringBitmap = addresses
        .iter()
        .flatten()
        .map(|addr| addr.fragment_id())
        .collect();
    if needed.is_empty() {
        return Ok((addresses, None));
    }
    let candidate_vec = Arc::try_unwrap(candidates).unwrap_or_else(|arc| (*arc).clone());
    let mut preloaded = HashMap::with_capacity(needed.len() as usize);
    for fragment in candidate_vec {
        let fid = fragment.id as u32;
        if needed.contains(fid) {
            preloaded.insert(fid, fragment);
        }
    }
    Ok((addresses, Some(preloaded)))
}

pub async fn resolve_take_row_ids_with_fragments(
    table: &Table,
    row_ids: &[u64],
    with_deletions: bool,
) -> Result<Option<(Vec<Option<RowAddress>>, Option<HashMap<u32, Fragment>>)>> {
    if !table.manifest.uses_stable_row_ids() {
        return Ok(None);
    }
    let cache = table
        .state
        .session
        .index_cache()
        .with_key_prefix(table.uri());
    if with_deletions && table.view().cached_fragments().is_none() {
        return resolve_external_lsm_take_row_ids_with_fragments(table, row_ids, &cache)
            .await
            .map(Some);
    }
    if let [id] = row_ids
        && let Some(address) = try_resolve_point_take_row_id(table, *id, with_deletions).await?
    {
        return Ok(Some((vec![address], None)));
    }
    get_row_id_index_with_cache(table, with_deletions, &cache)
        .await?
        .map(|index| index.get_many(row_ids).map(|addrs| (addrs, None)))
        .transpose()
}

#[cfg(test)]
async fn resolve_take_row_ids(
    table: &Table,
    row_ids: &[u64],
    with_deletions: bool,
) -> Result<Option<Vec<Option<RowAddress>>>> {
    Ok(
        resolve_take_row_ids_with_fragments(table, row_ids, with_deletions)
            .await?
            .map(|(addrs, _)| addrs),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TableBuilder;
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
        let table_cache = table
            .state
            .session
            .index_cache()
            .with_key_prefix(table.uri());
        let spans = cached_inline_row_id_spans(&table, &table_cache)
            .await
            .unwrap();
        let spans = spans.as_ref().as_ref().expect("inline spans computed");
        assert_eq!(spans.len(), 2);
        assert_eq!((spans[0].start, spans[0].end), (10, 12));
        assert_eq!((spans[1].start, spans[1].end), (10, 10));
        // Table's point-take fast path falls back on non-range bitmap fragments
        // to preserve Table's missing-deletion-file error boundary.
        assert_eq!(
            try_resolve_point_take_row_id(&table, 11, false)
                .await
                .unwrap(),
            None
        );
        let resolved = resolve_take_row_ids(&table, &[11], false)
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
    async fn table_multi_id_take_preserves_missing_deletion_file_error_outside_candidates() {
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
        // Multi-ID `Table::resolve_take_row_ids` with `with_deletions = true`
        // must still load all deletion files and fail on frag1's missing file.
        assert!(resolve_take_row_ids(&table, &[0, 1], true).await.is_err());
    }

    #[tokio::test]
    async fn table_single_id_bitmap_take_preserves_missing_deletion_file_error_outside_candidates()
    {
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
        // Single-ID `Table::resolve_take_row_ids` over a bitmap fragment must
        // fall back to full index load and surface frag1's missing deletion file.
        assert!(resolve_take_row_ids(&table, &[0], true).await.is_err());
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
        // Matches baseline single-range folding: querying id 0 succeeds without
        // touching unrelated frag1's missing deletion file.
        assert_eq!(
            resolve_take_row_ids(&table, &[0], true)
                .await
                .unwrap()
                .unwrap(),
            vec![Some(RowAddress::new_from_parts(0, 0))]
        );
        assert_eq!(
            resolve_take_row_ids(&table, &[3], true)
                .await
                .unwrap()
                .unwrap(),
            vec![Some(RowAddress::new_from_parts(0, 3))]
        );
    }

    #[tokio::test]
    async fn table_single_id_five_adjacent_wire_ranges_over_32_bytes_surfaces_unrelated_missing_deletion()
     {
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

        // Five contiguous wire ranges `0..2`..`8..10` encode to > 32 bytes, so
        // Table's 32-byte eligibility gate falls back to full index load and
        // surfaces frag1's missing deletion file.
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
        assert!(resolve_take_row_ids(&table, &[0], true).await.is_err());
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
            resolve_take_row_ids(&table, &[0], true)
                .await
                .unwrap()
                .unwrap(),
            vec![Some(RowAddress::new_from_parts(16, 0))]
        );
    }

    #[tokio::test]
    async fn lsm_manifest_skips_inline_range_and_span_caches() {
        let dir = tempfile::tempdir().unwrap();
        let base = Path::from_absolute_path(dir.path()).unwrap();
        let store = Storage::local();
        let version = ConcreteFileVersion::V2_1;

        let schema_batch = record_batch!(("i", Int32, [0])).unwrap();
        let mut manifest = Manifest::new(
            Schema::try_from(schema_batch.schema_ref().as_ref()).unwrap(),
            Arc::new(vec![]),
            DataStorageFormat::new(version),
            Default::default(),
        );
        manifest.next_row_id = 100;
        manifest.max_fragment_id = Some(3);
        manifest.writer_feature_flags |= lance_table::feature_flags::FLAG_MANIFEST_LSM;
        manifest.reader_feature_flags |= lance_table::feature_flags::FLAG_MANIFEST_LSM;
        manifest.manifest_lsm = Some(Box::new(lance_table::format::ManifestLsmMetadata {
            format_version: lance_table::format::MANIFEST_LSM_FORMAT_VERSION,
            total_fragments: 4,
            total_rows: 16,
            visible_rows: 16,
            superblock: lance_table::format::LsmSuperblockLocation::Inline(Box::default()),
            fragment_l0_tail: vec![],
            index_l0_tail: vec![],
        }));
        publish_manifest(&store, &base, &mut manifest).await;

        let table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        assert!(table.is_manifest_lsm());
        assert!(inline_row_id_ranges(&table).unwrap().is_none());
        assert!(inline_row_id_spans(&table).unwrap().is_none());
        let cache = table
            .state
            .session
            .index_cache()
            .with_key_prefix(table.uri());
        assert!(
            cached_inline_row_id_spans(&table, &cache)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            try_resolve_point_take_row_id(&table, 0, true)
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

        let mut table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        let lsm_cfg = lance_table::io::manifest_lsm::LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0, // force spilled L0
            leaf_entries: 4,
            sst_leaves: 2, // 24 frags -> 3 packs x 2 leaves = 6 leaves
            ..Default::default()
        };
        table
            .upgrade_manifest_to_lsm(Some(lsm_cfg.clone()))
            .await
            .unwrap();

        // 1. Clean external L2: cold TableView::resolve_fragment_bitmap() must read 0 fragment leaves,
        //    and subsequent sync fragment_bitmap() must reuse the cached bitmap with 0 I/O!
        let cold_clean = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        cold_clean.lsm_reader().cache().reset_stats();
        let bm_clean = cold_clean.view().resolve_fragment_bitmap().await.unwrap();
        assert_eq!(bm_clean.as_ref(), &RoaringBitmap::from_iter(0..24u32));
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

        // 2. Dirty L2 + spilled L0 (remove frag 5, add frag 24): cold fragment_bitmap() must read
        //    ONLY superblock + spilled L0 footer suffix, 0 fragment leaves!
        let b24 = record_batch!(("i", Int32, [24, 124])).unwrap();
        let df24 = write_file(&store, &base, "f-24.lance", &b24, version).await;
        let f24 = Fragment {
            files: vec![df24],
            physical_rows: Some(2),
            row_id_meta: Some(RowIdMeta::Inline(
                write_row_ids(&RowIdSequence::from(48u64..50u64)).into(),
            )),
            ..Fragment::new(24)
        };
        let f5 = table.view().resolve_fragment(5).await.unwrap().unwrap();
        let mut delta = lance_table::io::manifest_lsm::LsmCommitDelta {
            version: table.manifest().version + 1,
            timestamp_nanos: 1000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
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
        delta.push_remove(&f5).unwrap();
        delta.push_upsert(None, &f24).unwrap();
        let mut dirty_manifest = lance_table::io::manifest_lsm::build_lsm_commit_manifest(
            &store,
            &base,
            &table.lsm_reader(),
            table.manifest(),
            delta,
            &lsm_cfg,
        )
        .await
        .unwrap();
        publish_manifest(&store, &base, &mut dirty_manifest).await;

        let cold_dirty = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        cold_dirty.lsm_reader().cache().reset_stats();
        let bm_dirty = cold_dirty.view().resolve_fragment_bitmap().await.unwrap();
        let mut expected = RoaringBitmap::from_iter(0..25u32);
        expected.remove(5);
        assert_eq!(bm_dirty.as_ref(), &expected);
        assert_eq!(cold_dirty.view().fragment_bitmap().as_ref(), &expected);
        let diag_dirty = cold_dirty.lsm_reader().cache().diagnostics().snapshot();
        assert_eq!(
            diag_dirty.leaf_misses, 0,
            "spilled-L0 resolve_fragment_bitmap() must read 0 fragment leaves"
        );
        assert_eq!(diag_dirty.ipc_decodes, 0);

        // Also check async resolve_fragment_bitmap on a fresh cold handle.
        let cold_async = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        cold_async.lsm_reader().cache().reset_stats();
        let bm_async = cold_async.view().resolve_fragment_bitmap().await.unwrap();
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

        // 24 fragments x 4 rows = 96 rows (row_ids 0..96) across 3 L2 packs (6 leaves of 4 frags).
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

        let mut table = TableBuilder::from_uri(dir.path().to_str().unwrap())
            .load()
            .await
            .unwrap();
        let lsm_cfg = lance_table::io::manifest_lsm::LsmConfig {
            inline_micro_table_bytes: 0,
            inline_l0_bytes: 0,
            leaf_entries: 4,
            sst_leaves: 2, // 6 leaves total
            ..Default::default()
        };
        table
            .upgrade_manifest_to_lsm(Some(lsm_cfg.clone()))
            .await
            .unwrap();

        // Update row_id 5 (which originally lives at frag 1, local offset 1):
        // 1. Soft-delete local offset 1 in fragment 1 with a real deletion file.
        // 2. Write fragment 24 carrying the updated live copy of row_id 5 at local offset 0.
        let del_vec = DeletionVector::from_iter([1u32]);
        let next_ver = table.manifest().version + 1;
        let del_file = write_deletion_file(&base, 1, next_ver, &del_vec, &store, 0)
            .await
            .unwrap()
            .expect("deletion file");
        let f1_old = table.view().resolve_fragment(1).await.unwrap().unwrap();

        let b24 = record_batch!(("i", Int32, [9999])).unwrap();
        let df24 = write_file(&store, &base, "u-24.lance", &b24, version).await;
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
            timestamp_nanos: 2000,
            frag_actions: vec![],
            frag_count_delta: 0,
            total_rows_delta: 0,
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
        delta
            .push_replace_deletion(&f1_old, Some(&del_file))
            .unwrap();
        delta.push_upsert(None, &f24).unwrap();
        let mut updated_manifest = lance_table::io::manifest_lsm::build_lsm_commit_manifest(
            &store,
            &base,
            &table.lsm_reader(),
            table.manifest(),
            delta,
            &lsm_cfg,
        )
        .await
        .unwrap();
        publish_manifest(&store, &base, &mut updated_manifest).await;

        // Verify both BEFORE compaction (spilled L0) and AFTER FullDrain (L2 only)!
        for phase in ["spilled_l0", "full_drain_l2"] {
            let cold = TableBuilder::from_uri(dir.path().to_str().unwrap())
                .load()
                .await
                .unwrap();
            cold.lsm_reader().cache().reset_stats();
            let (addrs, preloaded) = resolve_take_row_ids_with_fragments(&cold, &[5], true)
                .await
                .unwrap()
                .expect("stable row ids enabled");
            assert_eq!(
                addrs,
                vec![Some(RowAddress::new_from_parts(24, 0))],
                "[{phase}] must return live updated copy in frag 24, NOT soft-deleted copy in frag 1"
            );
            assert!(
                preloaded.as_ref().is_some_and(|m| m.contains_key(&24)),
                "[{phase}] preloaded fragments must contain live fragment 24"
            );
            let diag = cold.lsm_reader().cache().diagnostics().snapshot();
            // 6+ total L2 leaves exist; RowIdBounds must skip unrelated leaves!
            assert!(
                diag.leaf_misses <= 3,
                "[{phase}] RowIdBounds must skip unrelated L2 leaves (got {} leaf reads)",
                diag.leaf_misses
            );

            if phase == "spilled_l0" {
                let mut t = cold;
                let drain_cfg = lance_table::io::manifest_lsm::LsmConfig {
                    compaction_policy: lance_table::io::manifest_lsm::CompactionPolicy::FullDrain,
                    ..lsm_cfg.clone()
                };
                assert!(
                    t.compact_metadata(lance_table::format::LsmDomain::Frag, Some(drain_cfg))
                        .await
                        .unwrap()
                );
            }
        }
    }
}
