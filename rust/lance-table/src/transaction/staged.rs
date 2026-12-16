// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Staged change tracking and action lowering for composite transactions.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use lance_core::{Error, Result};

use super::action::{
    Action, AddDataFile, AddFragment, AddFragmentParts, AssertCellsUnchanged, AssertUniqueKeys,
    CompositeOperation, FieldRef, Ref, RefreshRowVersionMetadata, RemoveFragment, RowSelection,
    SelectedRows, SetDeletionFile, StepOutcome, TombstoneFieldData, UpdateCompactedSsTables,
    UserStep, WorkingManifest,
};
use super::row_version::resolve_rewritten_created_at_versions;
use super::{FragmentColumnPatch, Operation, Transaction, TransactionBuilder};
use crate::format::key_existence::KeyExistenceFilter;
use crate::format::{
    DataFile, DeletionFile, Fragment, IndexMetadata, Manifest, ManifestBuildConfig,
};
use crate::rowids::version::SpilledRowLineage;
use crate::system_index::mem_wal::CompactedSsTable;

/// Deletion update targeting an existing fragment (committed or staged locally).
#[derive(Debug, Clone)]
pub struct StagedDeletionUpdate {
    pub fragment_id: u64,
    pub deletion_file: DeletionFile,
    pub data_change: bool,
}

/// Row-rewrite mutation inputs lowered into Transaction V2 actions by [`StagedChanges`].
#[derive(Debug, Clone, Default)]
pub struct StagedRowRewrite {
    pub removed_fragment_ids: Vec<u64>,
    pub deletion_updates: Vec<StagedDeletionUpdate>,
    pub updated_fragments: Vec<Fragment>,
    pub inserted_fragments: Vec<Fragment>,
    pub key_fields: Vec<i32>,
    pub key_filter: Option<KeyExistenceFilter>,
    pub mem_wal_compaction: Option<(String, Vec<CompactedSsTable>)>,
    pub data_change: bool,
}

/// Column-patch mutation inputs lowered into Transaction V2 actions by [`StagedChanges`].
#[derive(Debug, Clone, Default)]
pub struct StagedColumnPatch {
    pub patched_fragments: Vec<FragmentColumnPatch>,
    pub inserted_fragments: Vec<Fragment>,
    pub key_fields_for_fence: Vec<i32>,
    pub key_fields: Vec<i32>,
    pub key_filter: Option<KeyExistenceFilter>,
    pub mem_wal_compaction: Option<(String, Vec<CompactedSsTable>)>,
    pub data_change: bool,
}

/// Staged steps and working manifest state for a [`CompositeOperation`] transaction.
#[derive(Clone)]
pub struct StagedChanges {
    working: WorkingManifest,
    steps: Vec<UserStep>,
    next_local_fragment_id: u32,
    requires_original_version: bool,
    write_schema_dirty: bool,
    cached_manifest: Option<(Manifest, Vec<IndexMetadata>)>,
}

impl StagedChanges {
    /// Start from committed `base` and `indices`.
    pub fn new(
        base: Arc<Manifest>,
        indices: Vec<IndexMetadata>,
        config: &ManifestBuildConfig,
    ) -> Result<Self> {
        let working = WorkingManifest::at_read_version(base, indices, config)?;
        Ok(Self {
            working,
            steps: Vec::new(),
            next_local_fragment_id: 0,
            requires_original_version: false,
            write_schema_dirty: false,
            cached_manifest: None,
        })
    }

    pub fn base_version(&self) -> u64 {
        self.working.base_version()
    }

    pub fn working_manifest(&self) -> &WorkingManifest {
        &self.working
    }

    /// Fragment IDs currently allocated to local tokens in this staged working manifest.
    pub fn local_fragment_ids(&self) -> Vec<u64> {
        self.working.local_fragment_ids().into_keys().collect()
    }

    /// Resolve a `Ref::Local(token)` assigned during this staged transaction to its
    /// materialized fragment ID.
    pub fn resolve_local_fragment_id(&self, token: u32) -> Option<u64> {
        self.working
            .local_fragment_ids()
            .into_iter()
            .find_map(|(frag_id, frag_token)| (frag_token == token).then_some(frag_id))
    }

    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    pub fn steps(&self) -> &[UserStep] {
        &self.steps
    }

    pub fn next_local_fragment_id(&self) -> u32 {
        self.next_local_fragment_id
    }

    pub fn requires_original_version(&self) -> bool {
        self.requires_original_version
    }

    /// Pin publication to [`Self::base_version`] after exposing row addresses or reading the staged view.
    pub fn pin_base_version(&mut self) {
        self.requires_original_version = true;
    }

    /// Whether an earlier step changed the effective write schema (for example, legacy blob promotion).
    pub fn write_schema_dirty(&self) -> bool {
        self.write_schema_dirty
    }

    pub fn clear_write_schema_dirty(&mut self) {
        self.write_schema_dirty = false;
    }

    /// Build or return the cached uncommitted `(Manifest, Vec<IndexMetadata>)` for all staged steps.
    pub fn built_manifest(&mut self) -> Result<(Manifest, Vec<IndexMetadata>)> {
        if let Some(cached) = self.cached_manifest.as_ref() {
            return Ok(cached.clone());
        }
        let built = self.working.build_manifest()?;
        self.cached_manifest = Some(built.clone());
        Ok(built)
    }

    /// Validate and append a pre-built [`UserStep`], leaving state unchanged on error.
    pub fn apply_step(&mut self, step: UserStep) -> Result<StepOutcome> {
        let mut next_local_id = self.next_local_fragment_id;
        for action in &step.actions {
            if let Action::AddFragment(add) = action
                && let Some(token) = add.parts().id.local()
            {
                let candidate = token.checked_add(1).ok_or_else(|| {
                    Error::invalid_input(format!(
                        "Staged step local fragment token {token} overflows u32"
                    ))
                })?;
                next_local_id = next_local_id.max(candidate);
            }
        }
        let (next_working, outcome) = self.working.apply_step_checked_with_outcome(&step)?;
        self.working = next_working;
        self.steps.push(step);
        self.next_local_fragment_id = next_local_id;
        self.requires_original_version |= outcome.pins_base_version;
        self.write_schema_dirty |= outcome.schema_changed;
        self.cached_manifest = outcome.built_manifest.clone();
        Ok(outcome)
    }

    /// Extend spilled row lineage loaded ahead of commit for rewritten fragments.
    pub fn extend_spilled_row_lineage(&mut self, lineage: &Arc<SpilledRowLineage>) -> Result<()> {
        self.working.extend_spilled_row_lineage(lineage)
    }

    /// Lower and stage newly written fragments as an `"append"` step.
    pub fn stage_appended_fragments(&mut self, fragments: Vec<Fragment>) -> Result<Vec<Ref>> {
        if fragments.is_empty() {
            return Ok(Vec::new());
        }
        let start = self.next_local_fragment_id;
        let _ = allocate_local_fragment_id(start, fragments.len())?;
        let mut refs = Vec::with_capacity(fragments.len());
        let mut actions = Vec::new();
        for (offset, fragment) in fragments.into_iter().enumerate() {
            let frag_ref = Ref::Local(start + offset as u32);
            refs.push(frag_ref);
            actions.extend(actions_for_new_fragment(
                frag_ref,
                fragment,
                true,
                &self.working,
            )?);
        }
        self.apply_step(UserStep::new("append", actions))?;
        Ok(refs)
    }

    /// Stage a MemWAL compaction progress update (or empty-progress dir fence).
    pub fn stage_compacted_sstables(
        &mut self,
        mem_wal_dir_id: String,
        compacted_sstables: Vec<CompactedSsTable>,
    ) -> Result<()> {
        self.apply_step(UserStep::new(
            "update_compacted_sstables",
            vec![Action::UpdateCompactedSsTables(
                UpdateCompactedSsTables::try_new_for_mem_wal(mem_wal_dir_id, compacted_sstables),
            )],
        ))?;
        Ok(())
    }

    /// Lower and stage a row-rewrite mutation step.
    pub fn stage_row_rewrite(
        &mut self,
        label: impl Into<String>,
        mut rewrite: StagedRowRewrite,
    ) -> Result<Vec<Ref>> {
        if rewrite.removed_fragment_ids.is_empty()
            && rewrite.deletion_updates.is_empty()
            && rewrite.updated_fragments.is_empty()
            && rewrite.inserted_fragments.is_empty()
            && rewrite.key_filter.is_none()
            && rewrite.mem_wal_compaction.is_none()
        {
            return Ok(Vec::new());
        }
        let start = self.next_local_fragment_id;
        let total_new = rewrite.updated_fragments.len() + rewrite.inserted_fragments.len();
        let _ = allocate_local_fragment_id(start, total_new)?;

        if self.working.uses_stable_row_ids() && !rewrite.updated_fragments.is_empty() {
            let live_fragments = self.working.live_fragments()?;
            resolve_rewritten_created_at_versions(
                &live_fragments,
                &mut rewrite.updated_fragments,
                self.working.base_version() + 1,
                self.working.spilled_row_lineage_ref(),
            )?;
        }

        let local_frags = self.working.local_fragment_ids();
        let mut actions = Vec::new();
        for frag_id in rewrite.removed_fragment_ids {
            actions.push(Action::RemoveFragment(RemoveFragment::new_unchecked(
                ref_for_fragment(frag_id, &local_frags),
                rewrite.data_change,
            )));
        }
        for StagedDeletionUpdate {
            fragment_id,
            deletion_file,
            data_change,
        } in rewrite.deletion_updates
        {
            let frag_ref = ref_for_fragment(fragment_id, &local_frags);
            let base = deletion_file
                .base_id
                .map(|base_id| self.working.base_ref_for_id(base_id));
            let deletion_file = DeletionFile {
                base_id: None,
                ..deletion_file
            };
            actions.push(Action::SetDeletionFile(SetDeletionFile::try_new_unchecked(
                frag_ref,
                deletion_file,
                base,
                data_change,
            )?));
        }

        let mut refs = Vec::with_capacity(total_new);
        for (offset, fragment) in rewrite
            .updated_fragments
            .into_iter()
            .chain(rewrite.inserted_fragments)
            .enumerate()
        {
            let frag_ref = Ref::Local(start + offset as u32);
            refs.push(frag_ref);
            actions.extend(actions_for_new_fragment(
                frag_ref,
                fragment,
                rewrite.data_change,
                &self.working,
            )?);
        }
        push_key_assertion(&mut actions, rewrite.key_fields, rewrite.key_filter)?;
        push_mem_wal_compaction(&mut actions, rewrite.mem_wal_compaction);

        self.apply_step(UserStep::new(label, actions))?;
        Ok(refs)
    }

    /// Lower and stage a column-patch mutation step.
    pub fn stage_column_patch(
        &mut self,
        label: impl Into<String>,
        patch: StagedColumnPatch,
    ) -> Result<Vec<Ref>> {
        if patch.patched_fragments.is_empty()
            && patch.inserted_fragments.is_empty()
            && patch.key_filter.is_none()
            && patch.mem_wal_compaction.is_none()
        {
            return Ok(Vec::new());
        }
        let start = self.next_local_fragment_id;
        let _ = allocate_local_fragment_id(start, patch.inserted_fragments.len())?;

        let local_frags = self.working.local_fragment_ids();
        let schema = self.working.schema();
        let assertable_fence_fields: Vec<FieldRef> = patch
            .key_fields_for_fence
            .iter()
            .filter_map(|&id| {
                let field = schema.field_by_id(id)?;
                let is_assertable =
                    field.parent_id < 0 && (field.children.is_empty() || field.is_packed_struct());
                is_assertable.then_some(FieldRef::Committed(id))
            })
            .collect();

        let mut actions = Vec::new();
        let mut refresh_selections = Vec::new();
        let mut fence_selections = Vec::new();

        for frag in patch.patched_fragments {
            let frag_ref = ref_for_fragment(frag.fragment_id, &local_frags);
            let has_tombstones = !frag.tombstoned_fields.is_empty();
            let has_added_files = !frag.added_files.is_empty();

            if has_tombstones {
                let fields = frag
                    .tombstoned_fields
                    .into_iter()
                    .map(FieldRef::Committed)
                    .collect();
                actions.push(Action::TombstoneFieldData(
                    TombstoneFieldData::new_unchecked(frag_ref, fields, patch.data_change),
                ));
            }
            for file in frag.added_files {
                actions.push(Action::AddDataFile(data_file_action(
                    frag_ref,
                    file,
                    patch.data_change,
                    &self.working,
                )?));
            }

            if frag_ref.committed().is_some() {
                let committed_frag_id = u32::try_from(frag.fragment_id).map_err(|_| {
                    Error::invalid_input(format!(
                        "Committed fragment id {} exceeds u32 selection range",
                        frag.fragment_id
                    ))
                })?;
                let has_offsets = !frag.updated_row_offsets.is_empty();
                let selected_rows = if frag.full_coverage || !has_offsets {
                    SelectedRows::Full
                } else {
                    SelectedRows::Offsets(frag.updated_row_offsets)
                };
                if patch.data_change
                    && self.working.uses_stable_row_ids()
                    && (has_tombstones || has_added_files || has_offsets)
                {
                    refresh_selections.push(RowSelection {
                        fragment_id: committed_frag_id,
                        rows: selected_rows.clone(),
                    });
                }
                if !has_tombstones && !has_added_files && !assertable_fence_fields.is_empty() {
                    fence_selections.push(RowSelection {
                        fragment_id: committed_frag_id,
                        rows: selected_rows,
                    });
                }
            }
        }

        if !refresh_selections.is_empty() {
            actions.push(Action::RefreshRowVersionMetadata(
                RefreshRowVersionMetadata::try_new(refresh_selections)?,
            ));
        }
        if !fence_selections.is_empty() {
            actions.push(Action::AssertCellsUnchanged(AssertCellsUnchanged::try_new(
                assertable_fence_fields,
                fence_selections,
            )?));
        }

        let mut refs = Vec::with_capacity(patch.inserted_fragments.len());
        for (offset, fragment) in patch.inserted_fragments.into_iter().enumerate() {
            let frag_ref = Ref::Local(start + offset as u32);
            refs.push(frag_ref);
            actions.extend(actions_for_new_fragment(
                frag_ref,
                fragment,
                patch.data_change,
                &self.working,
            )?);
        }
        push_key_assertion(&mut actions, patch.key_fields, patch.key_filter)?;
        push_mem_wal_compaction(&mut actions, patch.mem_wal_compaction);

        self.apply_step(UserStep::new(label, actions))?;
        Ok(refs)
    }

    /// Build a [`Transaction`] carrying [`Operation::CompositeOperation`], or `None` if empty.
    pub fn into_transaction(
        self,
        uuid: impl Into<String>,
        tag: Option<String>,
        transaction_properties: Option<Arc<HashMap<String, String>>>,
    ) -> Option<Transaction> {
        if self.steps.is_empty() {
            return None;
        }
        Some(
            TransactionBuilder::new(
                self.working.base_version(),
                Operation::CompositeOperation(CompositeOperation::new(self.steps)),
            )
            .uuid(uuid.into())
            .tag(tag)
            .transaction_properties(transaction_properties)
            .build(),
        )
    }
}

fn allocate_local_fragment_id(start: u32, added_fragments: usize) -> Result<u32> {
    let added = u32::try_from(added_fragments).map_err(|_| {
        Error::invalid_input(format!(
            "Staged step adds {added_fragments} fragments, which does not fit in a local fragment id"
        ))
    })?;
    start.checked_add(added).ok_or_else(|| {
        Error::invalid_input(format!(
            "Staged changes already hold {start} local fragment ids and this step adds {added_fragments}"
        ))
    })
}

fn ref_for_fragment(fragment_id: u64, local_frags: &HashMap<u64, u32>) -> Ref {
    local_frags
        .get(&fragment_id)
        .copied()
        .map_or(Ref::Committed(fragment_id), Ref::Local)
}

fn push_key_assertion(
    actions: &mut Vec<Action>,
    key_fields: Vec<i32>,
    key_filter: Option<KeyExistenceFilter>,
) -> Result<()> {
    let Some(filter) = key_filter else {
        return Ok(());
    };
    let unique_fields: HashSet<i32> = key_fields.iter().copied().collect();
    let ordered_fields = if unique_fields.len() == key_fields.len() {
        key_fields
    } else {
        let mut seen = HashSet::new();
        key_fields
            .into_iter()
            .filter(|id| seen.insert(*id))
            .collect()
    };
    let refs = ordered_fields
        .into_iter()
        .map(FieldRef::Committed)
        .collect();
    actions.push(Action::AssertUniqueKeys(
        AssertUniqueKeys::try_new_unchecked(refs, filter)?,
    ));
    Ok(())
}

fn push_mem_wal_compaction(
    actions: &mut Vec<Action>,
    mem_wal_compaction: Option<(String, Vec<CompactedSsTable>)>,
) {
    if let Some((dir_id, compacted_sstables)) = mem_wal_compaction {
        actions.push(Action::UpdateCompactedSsTables(
            UpdateCompactedSsTables::try_new_for_mem_wal(dir_id, compacted_sstables),
        ));
    }
}

/// Lower one newly written fragment into [`AddFragment`] and [`AddDataFile`]
/// actions.
///
/// The fragment is taken apart field by field so any new field on [`Fragment`]
/// fails to compile until explicitly handled or rejected.
fn actions_for_new_fragment(
    id: Ref,
    fragment: Fragment,
    data_change: bool,
    working: &WorkingManifest,
) -> Result<Vec<Action>> {
    let Fragment {
        id: _,
        files,
        overlays,
        deletion_file,
        row_id_meta,
        physical_rows,
        last_updated_at_version_meta,
        created_at_version_meta,
        clustering_id,
        metadata,
    } = fragment;
    let first_path = files.first().map_or("<none>", |file| file.path.as_str());
    if !overlays.is_empty() {
        return Err(unstageable_fragment("overlays", first_path));
    }
    if deletion_file.is_some() {
        return Err(unstageable_fragment("deletion_file", first_path));
    }
    if clustering_id.is_some() {
        return Err(unstageable_fragment("clustering_id", first_path));
    }
    if !metadata.is_empty() {
        return Err(unstageable_fragment("metadata", first_path));
    }
    let physical_rows = physical_rows.ok_or_else(|| {
        Error::invalid_input(format!(
            "Fragment written for append must record physical rows. Its first data file is {first_path}"
        ))
    })?;
    let physical_rows = u64::try_from(physical_rows).map_err(|_| {
        Error::invalid_input(format!(
            "Fragment written for append has {physical_rows} physical rows, which does not fit in u64. Its first data file is {first_path}"
        ))
    })?;
    let mut actions = vec![Action::AddFragment(AddFragment::new_unchecked(
        AddFragmentParts {
            id,
            physical_rows,
            row_id_meta,
            last_updated_at_version_meta,
            created_at_version_meta,
            data_change,
        },
    ))];
    for file in files {
        actions.push(Action::AddDataFile(data_file_action(
            id,
            file,
            data_change,
            working,
        )?));
    }
    Ok(actions)
}

fn unstageable_fragment(part: &str, first_path: &str) -> Error {
    Error::not_supported(format!(
        "Staged transaction cannot stage a new fragment that carries {part}. Its first data file is {first_path}"
    ))
}

fn data_file_action(
    fragment: Ref,
    file: DataFile,
    data_change: bool,
    working: &WorkingManifest,
) -> Result<AddDataFile> {
    let field_ids = file
        .fields
        .iter()
        .copied()
        .map(FieldRef::Committed)
        .collect();
    let base = file.base_id.map(|base_id| working.base_ref_for_id(base_id));
    let file = DataFile {
        fields: Arc::<[i32]>::from([]),
        base_id: None,
        ..file
    };
    AddDataFile::try_new_unchecked(fragment, file, field_ids, base, data_change)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::feature_flags::FLAG_STABLE_ROW_IDS;
    use crate::format::{DataStorageFormat, RowDatasetVersionSequence, RowIdMeta};
    use crate::rowids::{RowIdSequence, read_row_ids, write_row_ids};
    use lance_arrow::BLOB_META_KEY;
    use lance_core::datatypes::Schema;
    use lance_file::version::ConcreteFileVersion;

    fn sample_manifest(stable_row_ids: bool, num_base_frags: u64) -> Arc<Manifest> {
        let arrow_schema = arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int32,
            false,
        )]);
        let mut schema = Schema::try_from(&arrow_schema).unwrap();
        schema.fields[0].id = 0;

        let mut fragments = Vec::new();
        let mut next_row_id = 0u64;
        for frag_id in 0..num_base_frags {
            let mut frag = Fragment::new(frag_id).with_file(
                format!("data/base_{frag_id}.lance"),
                vec![0],
                vec![0],
                ConcreteFileVersion::V2_1,
                None,
            );
            frag.physical_rows = Some(2);
            if stable_row_ids {
                frag.row_id_meta = Some(RowIdMeta::Inline(
                    write_row_ids(&RowIdSequence::from(next_row_id..next_row_id + 2)).into(),
                ));
                let seq = RowDatasetVersionSequence::from_versions(&[1, 1]);
                frag.created_at_version_meta =
                    Some(crate::format::RowDatasetVersionMeta::from_sequence(&seq).unwrap());
                frag.last_updated_at_version_meta = frag.created_at_version_meta.clone();
                next_row_id += 2;
            }
            fragments.push(frag);
        }

        let mut manifest = Manifest::new(
            schema,
            Arc::new(fragments),
            DataStorageFormat::new(ConcreteFileVersion::V2_1),
            HashMap::new(),
        );
        manifest.version = 3;
        manifest.max_fragment_id = num_base_frags.checked_sub(1).map(|id| id as u32);
        if stable_row_ids {
            manifest.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
            manifest.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
            manifest.next_row_id = next_row_id;
        }
        Arc::new(manifest)
    }

    fn legacy_blob_manifest() -> Arc<Manifest> {
        let mut metadata = HashMap::new();
        metadata.insert(BLOB_META_KEY.to_string(), "true".to_string());
        let arrow_schema = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("blob", arrow_schema::DataType::LargeBinary, true)
                .with_metadata(metadata),
        ]);
        let mut schema = Schema::try_from(&arrow_schema).unwrap();
        schema.fields[0].id = 0;
        let mut manifest = Manifest::new(
            schema,
            Arc::new(Vec::new()),
            DataStorageFormat::new(ConcreteFileVersion::V2_1),
            HashMap::new(),
        );
        manifest.version = 2;
        Arc::new(manifest)
    }

    fn new_fragment(path: &str, rows: usize, version: ConcreteFileVersion) -> Fragment {
        let mut frag = Fragment::new(0).with_file(path, vec![0], vec![0], version, None);
        frag.physical_rows = Some(rows);
        frag
    }

    #[test]
    fn test_staged_changes_appends_fragments_and_assembles_transaction() {
        let base = sample_manifest(true, 1);
        let mut changes =
            StagedChanges::new(base.clone(), Vec::new(), &ManifestBuildConfig::default()).unwrap();

        let refs1 = changes
            .stage_appended_fragments(vec![new_fragment(
                "data/staged_1.lance",
                3,
                ConcreteFileVersion::V2_1,
            )])
            .unwrap();
        assert_eq!(refs1, vec![Ref::Local(0)]);
        assert_eq!(changes.next_local_fragment_id(), 1);
        assert!(!changes.requires_original_version());
        assert!(!changes.write_schema_dirty());

        let (built1, _) = changes.built_manifest().unwrap();
        assert_eq!(built1.fragments.len(), 2);
        assert_eq!(built1.fragments[1].id, 1);
        let staged_row_ids = match &built1.fragments[1].row_id_meta {
            Some(RowIdMeta::Inline(bytes)) => {
                read_row_ids(bytes).unwrap().iter().collect::<Vec<_>>()
            }
            other => panic!("unexpected row_id_meta: {other:?}"),
        };
        assert_eq!(staged_row_ids, vec![2, 3, 4]);

        let refs2 = changes
            .stage_appended_fragments(vec![new_fragment(
                "data/staged_2.lance",
                2,
                ConcreteFileVersion::V2_1,
            )])
            .unwrap();
        assert_eq!(refs2, vec![Ref::Local(1)]);
        assert_eq!(changes.next_local_fragment_id(), 2);

        let (final_manifest, final_indices) = changes.built_manifest().unwrap();
        assert_eq!(final_manifest.fragments.len(), 3);
        assert_eq!(changes.base_version(), base.version);
        assert_eq!(changes.working_manifest().base_version(), base.version);

        let tx = changes
            .into_transaction("tx-1", None, None)
            .expect("non-empty transaction");
        let (built_from_tx, built_indices) = tx
            .build_manifest(
                Some(&base),
                Vec::new(),
                "tx-1.txn",
                &ManifestBuildConfig::default(),
            )
            .unwrap();
        assert_eq!(built_from_tx.fragments, final_manifest.fragments);
        assert_eq!(built_indices, final_indices);
    }

    #[test]
    fn test_staged_changes_tracks_legacy_blob_promotion_and_caches_built_manifest() {
        let base = legacy_blob_manifest();
        let mut changes =
            StagedChanges::new(base, Vec::new(), &ManifestBuildConfig::default()).unwrap();

        changes
            .stage_appended_fragments(vec![new_fragment(
                "data/v20.lance",
                1,
                ConcreteFileVersion::V2_0,
            )])
            .unwrap();
        assert!(!changes.write_schema_dirty());
        assert!(changes.cached_manifest.is_none());

        changes
            .stage_appended_fragments(vec![new_fragment(
                "data/v22_first.lance",
                1,
                ConcreteFileVersion::V2_2,
            )])
            .unwrap();
        assert!(changes.write_schema_dirty());
        assert!(changes.cached_manifest.is_some());

        let (built, _) = changes.built_manifest().unwrap();
        assert!(built.schema.fields[0].is_blob_v2());
        changes.clear_write_schema_dirty();

        changes
            .stage_appended_fragments(vec![new_fragment(
                "data/v22_second.lance",
                1,
                ConcreteFileVersion::V2_2,
            )])
            .unwrap();
        assert!(!changes.write_schema_dirty());
    }

    #[test]
    fn test_staged_changes_pins_base_version_for_spilled_row_ids() {
        let base = sample_manifest(true, 1);
        let mut changes =
            StagedChanges::new(base, Vec::new(), &ManifestBuildConfig::default()).unwrap();
        assert!(!changes.requires_original_version());

        let mut reserved_inline = new_fragment("data/reserved.lance", 2, ConcreteFileVersion::V2_1);
        reserved_inline.row_id_meta = Some(RowIdMeta::Inline(
            write_row_ids(&RowIdSequence::from(0..2)).into(),
        ));
        changes
            .stage_appended_fragments(vec![reserved_inline])
            .unwrap();
        assert!(!changes.requires_original_version());

        let mut spilled = new_fragment("data/spilled.lance", 2, ConcreteFileVersion::V2_1);
        spilled.files.push(DataFile::new(
            "data/spilled_ids.lance",
            vec![lance_core::ROW_ID_FIELD_ID],
            vec![1],
            ConcreteFileVersion::V2_1,
            None,
            None,
        ));
        spilled.row_id_meta = Some(RowIdMeta::Column);
        changes.stage_appended_fragments(vec![spilled]).unwrap();
        assert!(changes.requires_original_version());
    }

    #[test]
    fn test_staged_changes_rejects_unstageable_fragment_parts_without_mutating_state() {
        let base = sample_manifest(false, 1);
        let mut changes =
            StagedChanges::new(base, Vec::new(), &ManifestBuildConfig::default()).unwrap();
        let mut bad = new_fragment("data/bad.lance", 1, ConcreteFileVersion::V2_1);
        bad.clustering_id = Some(7);

        let err = changes.stage_appended_fragments(vec![bad]).unwrap_err();
        assert!(matches!(err, Error::NotSupported { .. }), "{err}");
        assert!(changes.is_empty());
        assert_eq!(changes.next_local_fragment_id(), 0);
    }

    #[test]
    fn test_staged_changes_empty_returns_none_transaction() {
        let base = sample_manifest(false, 1);
        let changes =
            StagedChanges::new(base, Vec::new(), &ManifestBuildConfig::default()).unwrap();
        assert!(changes.is_empty());
        assert!(changes.into_transaction("id", None, None).is_none());
    }

    #[test]
    fn test_staged_row_rewrite_preserves_created_at_across_rebase() {
        let read_base = sample_manifest(true, 1);
        let mut concurrent_base = read_base.as_ref().clone();
        concurrent_base.version = 3;
        concurrent_base.next_row_id = 10;

        let mut changes = StagedChanges::new(
            read_base.clone(),
            Vec::new(),
            &ManifestBuildConfig::default(),
        )
        .unwrap();

        let mut deleted = roaring::RoaringBitmap::new();
        deleted.insert(0);
        let mut inline_bytes = Vec::new();
        deleted.serialize_into(&mut inline_bytes).unwrap();
        let dv = DeletionFile {
            read_version: read_base.version,
            id: 1,
            file_type: crate::format::DeletionFileType::Bitmap,
            num_deleted_rows: Some(1),
            base_id: None,
            path: None,
            inline: Some(inline_bytes.into()),
        };

        let mut updated = new_fragment("data/updated.lance", 1, ConcreteFileVersion::V2_1);
        updated.row_id_meta = Some(RowIdMeta::Inline(
            write_row_ids(&RowIdSequence::from(0..1)).into(),
        ));
        let inserted = new_fragment("data/inserted.lance", 1, ConcreteFileVersion::V2_1);

        changes
            .stage_row_rewrite(
                "merge_insert",
                StagedRowRewrite {
                    deletion_updates: vec![StagedDeletionUpdate {
                        fragment_id: 0,
                        deletion_file: dv,
                        data_change: true,
                    }],
                    updated_fragments: vec![updated],
                    inserted_fragments: vec![inserted],
                    data_change: true,
                    ..Default::default()
                },
            )
            .unwrap();
        assert!(!changes.requires_original_version());

        let tx = changes.into_transaction("id", None, None).unwrap();
        let (rebased, _) = tx
            .build_manifest(
                Some(&concurrent_base),
                Vec::new(),
                "tx.txn",
                &ManifestBuildConfig::default(),
            )
            .unwrap();

        let upd_frag = rebased
            .fragments
            .iter()
            .find(|f| f.files[0].path == "data/updated.lance")
            .unwrap();
        let upd_created = upd_frag
            .created_at_version_meta
            .as_ref()
            .unwrap()
            .load_sequence()
            .unwrap();
        let upd_updated = upd_frag
            .last_updated_at_version_meta
            .as_ref()
            .unwrap()
            .load_sequence()
            .unwrap();
        assert_eq!(upd_created.version_at(0), Some(1));
        assert_eq!(upd_updated.version_at(0), Some(4));

        let ins_frag = rebased
            .fragments
            .iter()
            .find(|f| f.files[0].path == "data/inserted.lance")
            .unwrap();
        let ins_created = ins_frag
            .created_at_version_meta
            .as_ref()
            .unwrap()
            .load_sequence()
            .unwrap();
        assert_eq!(ins_created.version_at(0), Some(4));
    }

    #[test]
    fn test_staged_column_patch_committed_and_local_fragments() {
        let arrow_schema = arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("id", arrow_schema::DataType::Int32, false),
            arrow_schema::Field::new("v", arrow_schema::DataType::Int32, true),
        ]);
        let mut schema = Schema::try_from(&arrow_schema).unwrap();
        schema.fields[0].id = 0;
        schema.fields[1].id = 1;

        let mut base_frag = Fragment::new(0);
        base_frag.physical_rows = Some(2);
        base_frag.files = vec![
            DataFile::new(
                "data/c_id.lance",
                vec![0],
                vec![0],
                ConcreteFileVersion::V2_1,
                None,
                None,
            ),
            DataFile::new(
                "data/c_v.lance",
                vec![1],
                vec![0],
                ConcreteFileVersion::V2_1,
                None,
                None,
            ),
        ];
        base_frag.row_id_meta = Some(RowIdMeta::Inline(
            write_row_ids(&RowIdSequence::from(0..2)).into(),
        ));
        let seq = RowDatasetVersionSequence::from_versions(&[1, 1]);
        base_frag.created_at_version_meta =
            Some(crate::format::RowDatasetVersionMeta::from_sequence(&seq).unwrap());
        base_frag.last_updated_at_version_meta = base_frag.created_at_version_meta.clone();

        let mut base = Manifest::new(
            schema,
            Arc::new(vec![base_frag]),
            DataStorageFormat::new(ConcreteFileVersion::V2_1),
            HashMap::new(),
        );
        base.version = 1;
        base.next_row_id = 2;
        base.reader_feature_flags |= FLAG_STABLE_ROW_IDS;
        base.writer_feature_flags |= FLAG_STABLE_ROW_IDS;
        let base = Arc::new(base);

        let mut changes =
            StagedChanges::new(base.clone(), Vec::new(), &ManifestBuildConfig::default()).unwrap();

        let mut local_frag = Fragment::new(0);
        local_frag.physical_rows = Some(2);
        local_frag.files = vec![
            DataFile::new(
                "data/l_id.lance",
                vec![0],
                vec![0],
                ConcreteFileVersion::V2_1,
                None,
                None,
            ),
            DataFile::new(
                "data/l_v.lance",
                vec![1],
                vec![0],
                ConcreteFileVersion::V2_1,
                None,
                None,
            ),
        ];
        changes.stage_appended_fragments(vec![local_frag]).unwrap();

        changes
            .stage_column_patch(
                "patch_both",
                StagedColumnPatch {
                    patched_fragments: vec![
                        FragmentColumnPatch {
                            fragment_id: 0,
                            tombstoned_fields: vec![1],
                            added_files: vec![DataFile::new(
                                "data/c_v_patched.lance",
                                vec![1],
                                vec![0],
                                ConcreteFileVersion::V2_1,
                                None,
                                None,
                            )],
                            updated_row_offsets: roaring::RoaringBitmap::from_iter([1u32]),
                            full_coverage: false,
                        },
                        FragmentColumnPatch {
                            fragment_id: 1,
                            tombstoned_fields: vec![1],
                            added_files: vec![DataFile::new(
                                "data/l_v_patched.lance",
                                vec![1],
                                vec![0],
                                ConcreteFileVersion::V2_1,
                                None,
                                None,
                            )],
                            updated_row_offsets: roaring::RoaringBitmap::from_iter([0u32]),
                            full_coverage: false,
                        },
                    ],
                    data_change: true,
                    ..Default::default()
                },
            )
            .unwrap();

        let tx = changes.into_transaction("id", None, None).unwrap();
        let (built, _) = tx
            .build_manifest(
                Some(&base),
                Vec::new(),
                "tx.txn",
                &ManifestBuildConfig::default(),
            )
            .unwrap();
        let c_updated = built.fragments[0]
            .last_updated_at_version_meta
            .as_ref()
            .unwrap()
            .load_sequence()
            .unwrap();
        assert_eq!(c_updated.version_at(0), Some(1));
        assert_eq!(c_updated.version_at(1), Some(2));
        assert!(
            built.fragments[0]
                .files
                .iter()
                .any(|f| f.path == "data/c_v_patched.lance")
        );
        assert!(
            built.fragments[1]
                .files
                .iter()
                .any(|f| f.path == "data/l_v_patched.lance")
        );
    }
}
