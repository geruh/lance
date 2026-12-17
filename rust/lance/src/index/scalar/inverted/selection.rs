// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::sync::Arc;

use lance_index::IndexCriteria;
use lance_index::pbold::InvertedIndexDetails;
use lance_index::scalar::inverted::{
    DocumentGranularity, InvertedIndexParams, is_inverted_details_type,
};
use lance_table::format::IndexMetadata;
use lance_table::system_index::frag_reuse::FRAG_REUSE_INDEX_NAME;

use super::{
    ResolvedFtsField, load_segment_details_on_snapshot, load_segments_on_snapshot,
    resolve_fts_field, resolve_fts_field_by_id,
};
use crate::dataset::ReadState;
use crate::index::field_dependencies::input_field_ids;
use crate::index::loading::load_all_indices_on_snapshot;
use crate::index::scalar::{fetch_index_details_on_snapshot, index_matches_criteria};
use crate::index::segment::{index_is_usable, segment_has_inverted_details};
use crate::{Dataset, Error, Result};

/// The logical index remains bound even when execution searches no indexed segments.
#[derive(Debug)]
pub(crate) struct ResolvedFtsIndex {
    pub field: ResolvedFtsField,
    pub segments: Arc<[IndexMetadata]>,
    pub details: InvertedIndexDetails,
}

impl ResolvedFtsIndex {
    pub fn validate_target(
        &self,
        dataset: &Dataset,
        column: &str,
        document_granularity: DocumentGranularity,
    ) -> Result<()> {
        self.validate_target_on_snapshot(&dataset.read_state(), column, document_granularity)
    }

    pub fn validate_target_on_snapshot(
        &self,
        snapshot: &ReadState,
        column: &str,
        document_granularity: DocumentGranularity,
    ) -> Result<()> {
        let field = resolve_fts_field(snapshot.schema(), column, DocumentGranularity::Row)?;
        if field.final_field_id != self.field.final_field_id
            || document_granularity != self.field.document_granularity
        {
            return Err(Error::invalid_input(format!(
                "FTS index '{}' at dataset version {} indexes column '{}' with {:?} document \
                 granularity, but the query requests column '{column}' with {document_granularity:?}",
                self.segments[0].name,
                snapshot.base_version(),
                self.field.canonical_path,
                self.field.document_granularity,
            )));
        }
        Ok(())
    }
}

pub(crate) async fn resolve_named_fts_index(
    dataset: &Dataset,
    index_name: &str,
) -> Result<ResolvedFtsIndex> {
    resolve_named_fts_index_on_snapshot(&dataset.read_state(), index_name).await
}

pub(crate) async fn resolve_named_fts_index_on_snapshot(
    snapshot: &ReadState,
    index_name: &str,
) -> Result<ResolvedFtsIndex> {
    if index_name.is_empty() {
        return Err(Error::invalid_input("FTS index_name must not be empty"));
    }
    let segments = snapshot.load_indices_by_name(index_name).await?;
    let first = segments.first().ok_or_else(|| {
        Error::invalid_input(format!(
            "FTS index '{index_name}' does not exist at dataset version {}",
            snapshot.base_version()
        ))
    })?;
    for segment in &segments {
        if let Some(details) = &segment.index_details
            && !is_inverted_details_type(&details.type_url)
        {
            return Err(Error::invalid_input(format!(
                "Index '{index_name}' segment {} is not an FTS index (details type {})",
                segment.uuid, details.type_url
            )));
        }
        if !segment.declares_same_fields(first) {
            return Err(Error::invalid_input(format!(
                "FTS index '{index_name}' has inconsistent fields across segments {} and {}",
                first.uuid, segment.uuid
            )));
        }
    }
    let inputs = input_field_ids(first)?;
    let [field_id] = inputs.as_ref() else {
        return Err(Error::invalid_input(format!(
            "FTS index '{index_name}' must have one input field, got {inputs:?}"
        )));
    };
    let field = resolve_fts_field_by_id(snapshot.schema(), *field_id, DocumentGranularity::Row)?;
    for segment in &segments {
        let details =
            fetch_index_details_on_snapshot(snapshot, &field.canonical_path, segment).await?;
        if !is_inverted_details_type(&details.type_url) {
            return Err(Error::invalid_input(format!(
                "Index '{index_name}' segment {} is not an FTS index (details type {})",
                segment.uuid, details.type_url
            )));
        }
    }
    let details =
        load_segment_details_on_snapshot(snapshot, &field.canonical_path, &segments).await?;
    let granularity = DocumentGranularity::try_from(details.document_granularity)?;
    let field = resolve_fts_field_by_id(snapshot.schema(), *field_id, granularity)?;
    let selected = snapshot
        .load_scalar_index(
            IndexCriteria::default()
                .with_name(index_name)
                .for_column(&field.canonical_path)
                .supports_fts()
                .with_fts_document_granularity(granularity),
        )
        .await?;
    if selected.is_none() {
        return Err(Error::invalid_input(format!(
            "FTS index '{index_name}' is incompatible with column '{}' and {granularity:?} \
             document granularity at dataset version {}",
            field.canonical_path,
            snapshot.base_version()
        )));
    }
    Ok(ResolvedFtsIndex {
        field,
        segments: segments.into(),
        details,
    })
}

pub async fn load_segments_with_index_name(
    dataset: &Dataset,
    column: &str,
    document_granularity: DocumentGranularity,
    index_name: Option<&str>,
) -> Result<Option<Vec<IndexMetadata>>> {
    load_segments_with_index_name_on_snapshot(
        &dataset.read_state(),
        column,
        document_granularity,
        index_name,
    )
    .await
}

pub(crate) async fn load_segments_with_index_name_on_snapshot(
    snapshot: &ReadState,
    column: &str,
    document_granularity: DocumentGranularity,
    index_name: Option<&str>,
) -> Result<Option<Vec<IndexMetadata>>> {
    match index_name {
        None => load_segments_on_snapshot(snapshot, column, document_granularity).await,
        Some(index_name) => {
            let selected = resolve_named_fts_index_on_snapshot(snapshot, index_name).await?;
            selected.validate_target_on_snapshot(snapshot, column, document_granularity)?;
            Ok(Some(selected.segments.to_vec()))
        }
    }
}

/// Select withdrawn definitions for FTS discovery and analyzer lookup.
///
/// Only supported inverted definitions in tagged histories provide this
/// configuration fallback. Their postings remain excluded from query planning.
pub(crate) fn withdrawn_fts_definitions(
    stored: &[IndexMetadata],
) -> impl Iterator<Item = &IndexMetadata> {
    let has_tagged_history = stored
        .iter()
        .any(|index| index.name == FRAG_REUSE_INDEX_NAME && index.index_version == 1);
    stored.iter().filter(move |index| {
        has_tagged_history
            && index_is_usable(index)
            && segment_has_inverted_details(index)
            && index
                .fragment_bitmap
                .as_ref()
                .is_some_and(|bitmap| bitmap.is_empty())
    })
}

/// Read the selected analyzer without making withdrawn postings queryable.
/// Tagged column replacement withdraws coverage but preserves the analyzer
/// contract for flat searches over the replacement values.
pub(crate) async fn load_fts_tokenizer_params_on_snapshot(
    snapshot: &ReadState,
    column: &str,
    document_granularity: DocumentGranularity,
    index_name: Option<&str>,
) -> Result<Option<InvertedIndexParams>> {
    if let Some(segments) =
        load_segments_with_index_name_on_snapshot(snapshot, column, document_granularity, index_name)
            .await?
    {
        let segment = segments
            .first()
            .ok_or_else(|| Error::internal("FTS tokenizer metadata has no segment"))?;
        return super::load_segment_params_on_snapshot(snapshot, segment)
            .await
            .map(Some);
    }

    let stored = load_all_indices_on_snapshot(snapshot).await?;
    let criteria = IndexCriteria::default()
        .for_column(column)
        .supports_fts()
        .with_fts_document_granularity(document_granularity);
    for index in withdrawn_fts_definitions(&stored) {
        let Some(field) = index
            .keyed_field()
            .and_then(|id| snapshot.schema().field_by_id(id))
        else {
            continue;
        };
        if index_matches_criteria(index, &criteria, &[field], true, snapshot.schema())? {
            return super::load_segment_params_on_snapshot(snapshot, index)
                .await
                .map(Some);
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use lance_index::pbold::BTreeIndexDetails;
    use lance_index::scalar::inverted::INVERTED_ROW_ADDR_DOMAIN_VERSION;
    use roaring::RoaringBitmap;
    use uuid::Uuid;

    #[rstest::rstest]
    #[case::without_history(None, &[])]
    #[case::untagged_history(Some(0), &[])]
    #[case::tagged_history(Some(1), &["withdrawn_fts", "other_withdrawn_fts"])]
    #[case::unsupported_history(Some(2), &[])]
    fn withdrawn_fts_definitions_require_supported_tagged_history(
        #[case] history_version: Option<i32>,
        #[case] expected: &[&str],
    ) {
        let inverted = IndexMetadata {
            uuid: Uuid::nil(),
            fields: vec![0],
            covering_fields: vec![],
            name: "withdrawn_fts".into(),
            dataset_version: 1,
            fragment_bitmap: Some(RoaringBitmap::new()),
            index_details: Some(Arc::new(
                prost_types::Any::from_msg(&InvertedIndexDetails::default()).unwrap(),
            )),
            index_version: INVERTED_ROW_ADDR_DOMAIN_VERSION as i32,
            created_at: None,
            base_id: None,
            files: None,
            clustering_id: None,
            metadata: Default::default(),
            local_fragment_aliases: Default::default(),
            minor_version: 0,
        };
        let mut stored = vec![
            inverted.clone(),
            IndexMetadata {
                name: "covered_fts".into(),
                fragment_bitmap: Some([5].into_iter().collect()),
                ..inverted.clone()
            },
            IndexMetadata {
                name: "unknown_coverage_fts".into(),
                fragment_bitmap: None,
                ..inverted.clone()
            },
            IndexMetadata {
                name: "unsupported_version_fts".into(),
                index_version: i32::MAX,
                ..inverted.clone()
            },
            IndexMetadata {
                name: "unsupported_field_fts".into(),
                fields: vec![-1],
                ..inverted.clone()
            },
            IndexMetadata {
                name: "unknown_type".into(),
                index_details: Some(Arc::new(prost_types::Any {
                    type_url: "/example.UnknownIndexDetails".into(),
                    value: vec![],
                })),
                ..inverted.clone()
            },
            IndexMetadata {
                name: "missing_details".into(),
                index_details: None,
                ..inverted.clone()
            },
            IndexMetadata {
                name: "btree".into(),
                index_details: Some(Arc::new(
                    prost_types::Any::from_msg(&BTreeIndexDetails::default()).unwrap(),
                )),
                index_version: 0,
                ..inverted.clone()
            },
        ];
        if let Some(index_version) = history_version {
            stored.push(IndexMetadata {
                name: FRAG_REUSE_INDEX_NAME.into(),
                fields: vec![],
                index_details: Some(Arc::new(prost_types::Any {
                    type_url: "/lance.table.FragmentReuseIndexDetails".into(),
                    value: vec![],
                })),
                index_version,
                ..inverted.clone()
            });
        }
        stored.push(IndexMetadata {
            name: "other_withdrawn_fts".into(),
            fields: vec![1],
            ..inverted
        });

        let selected = withdrawn_fts_definitions(&stored)
            .map(|index| index.name.as_str())
            .collect::<Vec<_>>();
        assert_eq!(selected, expected);
    }
}
