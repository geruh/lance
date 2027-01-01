// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Ordered L1 inputs to a streaming L2 rewrite.
use super::LsmManifestReader;
use crate::format::manifest_lsm::stamp_action_base_id;
use crate::format::{Manifest, pb};
use crate::io::manifest_lsm::arrow_leaf::{
    LeafSchemaKind, PrefixBudget, batch_decoded_bytes, decode_frag_delta_row,
};
use crate::io::manifest_lsm::sst::{
    CachedFragmentDeltaMeta, DeltaValidation, check_cached_delta, decode_delta_leaf,
    fetch_frag_delta_meta_cached, fetch_leaf_batch_cached, load_delta_pack,
};
use arrow_array::RecordBatch;
use lance_core::{Error, Result};
use lance_io::storage::{Path, Storage};
use prost::Message;
use std::sync::Arc;

/// One decoded Arrow page and at most one expanded action per input.
pub struct DeltaCursor {
    store: Arc<Storage>,
    path: Path,
    raw: Option<bytes::Bytes>,
    transient: bool,
    size: u64,
    base_id: Option<u32>,
    entries: u64,
    meta: Arc<CachedFragmentDeltaMeta>,
    validation: DeltaValidation,
    page: usize,
    batch: Option<Arc<RecordBatch>>,
    row: usize,
    next: Option<pb::FragmentDeltaAction>,
    charged: usize,
}

impl DeltaCursor {
    pub async fn open(
        reader: &LsmManifestReader,
        manifest: &Manifest,
        parent: Option<u32>,
        part: &pb::FragmentDeltaPackRef,
        budget: &PrefixBudget,
        prefetch: bool,
        transient: Option<bytes::Bytes>,
    ) -> Result<Self> {
        let obj = part.object.as_ref().ok_or_else(|| {
            Error::corrupt_file_named("manifest_lsm", "L1 partition missing object")
        })?;
        let (resolved, store, path) = reader
            .resolve_meta_store_and_path(manifest, parent, obj)
            .await?;
        let caches = reader.read_caches();
        let warm = prefetch
            && caches.get_frag_delta_meta(&store, &path).is_some_and(|m| {
                m.entries
                    .iter()
                    .any(|e| caches.get_leaf(&store, &path, e.offset, e.length).is_some())
            });
        let is_transient = transient.is_some();
        let (raw, meta) = if let Some(raw) = transient {
            let start = raw
                .len()
                .checked_sub(part.footer_size_bytes as usize)
                .ok_or_else(|| Error::internal("invalid prepared delta footer"))?;
            let (_, meta) = crate::io::manifest_lsm::sst::parse_frag_delta_footer(
                &raw[start..],
                part,
                false,
                &path,
            )?;
            (Some(raw), meta)
        } else if prefetch && !warm {
            let (raw, meta) = load_delta_pack(&store, &path, part, false, caches).await?;
            (Some(raw), meta)
        } else {
            let meta = fetch_frag_delta_meta_cached(&store, &path, part, false, caches).await?;
            check_cached_delta(&path, part, &meta)?;
            (None, meta)
        };
        let mut cursor = Self {
            store,
            path,
            raw,
            transient: is_transient,
            size: resolved.file_size_bytes,
            base_id: resolved.effective_base_id,
            entries: part.num_entries,
            meta,
            validation: DeltaValidation::default(),
            page: 0,
            batch: None,
            row: 0,
            next: None,
            charged: 0,
        };
        cursor.advance(reader, budget).await?;
        Ok(cursor)
    }

    pub fn id(&self) -> Option<u64> {
        self.next.as_ref().map(|a| a.fragment_id)
    }

    pub fn take(&mut self) -> Result<pb::FragmentDeltaAction> {
        self.next
            .take()
            .ok_or_else(|| Error::internal("exhausted L1 cursor"))
    }

    pub async fn advance(
        &mut self,
        reader: &LsmManifestReader,
        budget: &PrefixBudget,
    ) -> Result<()> {
        budget.release(std::mem::take(&mut self.charged));
        if let Some(batch) = &self.batch
            && self.row == batch.num_rows()
        {
            budget.release(batch_decoded_bytes(batch));
            self.batch = None;
            self.page += 1;
            self.row = 0;
        }
        let Some(entry) = self.meta.entries.get(self.page) else {
            self.raw = None;
            return self.validation.finish(&self.path, self.entries, &self.meta);
        };
        if self.batch.is_none() {
            let caches = reader.read_caches();
            let batch = if let Some(raw) = &self.raw {
                decode_delta_leaf(raw, &self.store, &self.path, entry, caches, !self.transient)?
            } else {
                fetch_leaf_batch_cached(
                    &self.store,
                    &self.path,
                    entry.offset,
                    entry.length,
                    Some(self.size),
                    LeafSchemaKind::FragmentDelta,
                    caches,
                )
                .await?
            };
            if batch.num_rows() == 0 {
                return Err(Error::corrupt_file(self.path.clone(), "empty delta leaf"));
            }
            budget.charge(batch_decoded_bytes(&batch))?;
            self.batch = Some(batch);
        }
        let batch = self
            .batch
            .as_ref()
            .ok_or_else(|| Error::internal("missing L1 page"))?;
        let mut action = decode_frag_delta_row(
            batch,
            self.row,
            &self.meta.layout_dict,
            self.meta.has_dictionary,
        )?;
        self.validation.row(
            &self.path,
            entry,
            &self.meta,
            &action,
            self.row,
            batch.num_rows(),
        )?;
        stamp_action_base_id(&mut action, self.base_id);
        self.charged = std::mem::size_of_val(&action) + action.encoded_len();
        budget.charge(self.charged)?;
        self.next = Some(action);
        self.row += 1;
        Ok(())
    }
}
