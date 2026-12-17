// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{RecordBatch, RecordBatchIterator};
use humantime::format_duration;
use lance_core::datatypes::{NullabilityComparison, Schema};
use lance_core::memory::{ObservedOperation, OperationScope, StageReporter};
use lance_core::utils::tracing::{DATASET_WRITING_EVENT, TRACE_DATASET_EVENTS};
use lance_core::{Error, Result};
use lance_file::version::{ConcreteFileVersion, LanceFileVersion};
use lance_io::object_store::ObjectStore;
use lance_io::stream::{SendableRecordBatchStream, StreamingWriteSource};
use lance_table::feature_flags::can_write_dataset;
use lance_table::format::{BasePath, DataStorageFormat, Fragment};
use lance_table::io::commit::{CommitHandler, commit_handler_from_url_and_store};
use lance_table::transaction::{Operation, Transaction, TransactionBuilder};
use object_store::path::Path;
use tracing::info;

use crate::blob::{BlobPayloadInventory, prepared_to_logical_blob_schema};
use crate::commit::{
    CommitArtifacts, CommitDestination, CommitIndexHook, CommitLifecycleHook,
    validate_commit_handler_override,
};
use crate::{CommitBuilder, Table, TableBuilder, TableSession, TableStorage};

use super::schema::{
    check_write_schema_compatible, convert_stream_to_table_representation,
    resolve_effective_write_version, schema_compare_options, validate_v1_v2_append_compatibility,
    validate_write_input_schema,
};
use super::{
    FragmentWriteOptions, SeedCollector, TargetBaseInfo, WriteMode, WriteParams, WriteProgressFn,
    WriteSeedHook, WriteStats,
};
use super::{validate_and_resolve_target_bases_with_primary, write_fragments};

/// Physical fragments and schema written by [`InsertBuilder`] without
/// wrapping them in a [`Transaction`].
#[derive(Clone)]
pub struct WrittenFragments {
    /// Newly written data fragments.
    pub fragments: Vec<Fragment>,
    /// Resolved write schema (including assigned field IDs and any blob promotion).
    pub schema: Schema,
    /// Effective file format version used to write the fragments.
    pub storage_version: ConcreteFileVersion,
    /// Effective write mode resolved against the destination.
    pub mode: WriteMode,
    /// Resolved target bases for fragments routed outside primary storage.
    pub(crate) target_bases: Option<Vec<TargetBaseInfo>>,
    /// Managed Blob v2 payload objects created while writing these fragments.
    pub(crate) created_blob_payloads: Option<BlobPayloadInventory>,
}

impl std::fmt::Debug for WrittenFragments {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WrittenFragments")
            .field("fragments", &self.fragments)
            .field("schema", &self.schema)
            .field("storage_version", &self.storage_version)
            .field("mode", &self.mode)
            .field(
                "target_bases_count",
                &self.target_bases.as_ref().map(Vec::len),
            )
            .field(
                "has_created_blob_payloads",
                &self
                    .created_blob_payloads
                    .as_ref()
                    .is_some_and(|p| !p.is_empty()),
            )
            .finish()
    }
}

impl WrittenFragments {
    /// Uncommitted storage artifacts produced by this write, for cleanup on a
    /// failed staging step or a confirmed `NotPublished` commit conflict.
    #[doc(hidden)]
    pub fn commit_artifacts(&self) -> CommitArtifacts {
        let mut artifacts = CommitArtifacts::new()
            .with_data_fragments(self.fragments.clone())
            .with_target_bases(self.target_bases.clone());
        if let Some(payloads) = self
            .created_blob_payloads
            .as_ref()
            .filter(|payloads| !payloads.is_empty())
        {
            artifacts = artifacts.with_blob_payloads(Some(payloads.clone()));
        }
        artifacts
    }
}

/// Commit-free metadata and storage bindings needed to write uncommitted
/// append fragments without fabricating a [`Table`] or [`Manifest`].
pub struct AppendTarget<'a> {
    pub storage: &'a TableStorage,
    pub schema: &'a Schema,
    pub base_paths: &'a HashMap<u32, BasePath>,
    pub data_storage_format: &'a DataStorageFormat,
    pub uses_stable_row_ids: bool,
    pub writer_feature_flags: u64,
    /// Optional committed base table used only when resolving seeds via `seed_hook`.
    pub seed_table: Option<&'a Table>,
    pub seed_hook: Option<&'a dyn WriteSeedHook>,
    /// Optional pre-resolved seed collector so callers can embed write seeds
    /// without constructing a [`Table`].
    pub seed_collector: Option<SeedCollector>,
}

struct AppendStreamOptions {
    storage_version: ConcreteFileVersion,
    preassigned_data_file_name: Option<Arc<String>>,
    inherited_field_ids: bool,
    disable_dictionary_split: bool,
}

async fn execute_append_stream_on_target(
    target: AppendTarget<'_>,
    stream: SendableRecordBatchStream,
    input_schema: Schema,
    mut params: WriteParams,
    options: AppendStreamOptions,
) -> Result<WrittenFragments> {
    let AppendStreamOptions {
        storage_version,
        preassigned_data_file_name,
        inherited_field_ids,
        disable_dictionary_split,
    } = options;
    params.mode = WriteMode::Append;

    info!(
        target: TRACE_DATASET_EVENTS,
        event=DATASET_WRITING_EVENT,
        uri=target.storage.uri,
        mode=?params.mode
    );

    let (stream, converted_schema) =
        convert_stream_to_table_representation(stream, target.schema, storage_version)?;
    let schema = converted_schema.unwrap_or(input_schema);

    // If the dataset is already using (or not using) stable row ids, we need to match
    // and ignore whatever the user provided as input
    if params.enable_stable_row_ids != target.uses_stable_row_ids {
        log::info!(
            "Ignoring user provided stable row ids setting of {}, dataset already has it set to {}",
            params.enable_stable_row_ids,
            target.uses_stable_row_ids
        );
        params.enable_stable_row_ids = target.uses_stable_row_ids;
    }

    let table_version = target.data_storage_format.lance_file_format();
    validate_v1_v2_append_compatibility(table_version, storage_version)?;
    let mut schema_cmp_opts = schema_compare_options(table_version);
    schema_cmp_opts.compare_nullability = NullabilityComparison::Ignore;
    schema_cmp_opts.allow_missing_if_nullable = true;
    schema_cmp_opts.ignore_field_order = true;

    let normalized_data_schema = prepared_to_logical_blob_schema(&schema)?;
    check_write_schema_compatible(
        &normalized_data_schema,
        target.schema,
        storage_version,
        &schema_cmp_opts,
        false,
    )?;
    validate_write_input_schema(&schema, true)?;

    if !can_write_dataset(target.writer_feature_flags) {
        let message = format!(
            "This dataset cannot be written by this version of Lance. \
            Please upgrade Lance to write to this dataset.\n Flags: {}",
            target.writer_feature_flags
        );
        return Err(Error::not_supported_source(message.into()));
    }

    let target_base_info = validate_and_resolve_target_bases_with_primary(
        &mut params,
        Some(target.base_paths),
        &target.storage.object_store,
        &target.storage.base,
        &target.storage.uri,
    )
    .await?;

    if preassigned_data_file_name.is_some() && target_base_info.is_some() {
        return Err(Error::invalid_input(
            "a fixed data file name cannot be combined with target bases",
        ));
    }

    let created_blob_payloads = if preassigned_data_file_name.is_some() {
        None
    } else {
        Some(BlobPayloadInventory::default())
    };
    let (written_fragments, written_schema) = Box::pin(write_fragments(
        storage_version,
        target.seed_table,
        target.storage.object_store.clone(),
        &target.storage.base,
        schema,
        stream,
        params,
        FragmentWriteOptions {
            target_bases_info: target_base_info.clone(),
            preassigned_data_file_name,
            inherited_field_ids,
            disable_dictionary_split,
            created_blob_payloads: created_blob_payloads.clone(),
            seed_hook: target.seed_hook,
            seed_collector: target.seed_collector,
            existing_schema: Some(target.schema),
            existing_storage: Some((target.storage, target.base_paths)),
            ..Default::default()
        },
    ))
    .await?;

    Ok(WrittenFragments {
        fragments: written_fragments,
        schema: written_schema,
        storage_version,
        mode: WriteMode::Append,
        target_bases: target_base_info,
        created_blob_payloads,
    })
}

/// Write uncommitted append fragments for `data` against a commit-free [`AppendTarget`].
pub async fn write_uncommitted_append_fragments(
    target: AppendTarget<'_>,
    data: Vec<RecordBatch>,
    params: &WriteParams,
) -> Result<WrittenFragments> {
    let Some(schema) = data.first().map(RecordBatch::schema) else {
        let storage_version = params
            .data_storage_version
            .map(LanceFileVersion::resolve)
            .unwrap_or_else(|| target.data_storage_format.lance_file_format());
        return Ok(WrittenFragments {
            fragments: Vec::new(),
            schema: target.schema.clone(),
            storage_version,
            mode: WriteMode::Append,
            target_bases: None,
            created_blob_payloads: None,
        });
    };
    for batch in data.iter().skip(1) {
        if batch.schema() != schema {
            return Err(Error::invalid_input_source(
                "All record batches must have the same schema".into(),
            ));
        }
    }
    let reader = RecordBatchIterator::new(data.into_iter().map(Ok), schema);
    write_uncommitted_append_stream(target, reader, params).await
}

/// Write uncommitted append fragments from a stream against a commit-free [`AppendTarget`].
pub async fn write_uncommitted_append_stream(
    target: AppendTarget<'_>,
    source: impl StreamingWriteSource,
    params: &WriteParams,
) -> Result<WrittenFragments> {
    let scope = OperationScope::start(ObservedOperation::Write, || None)?;
    let write_stage = scope.stages().start("write_fragments");
    let (stream, input_schema) = source.into_stream_and_schema().await?;

    let storage_version = params
        .data_storage_version
        .map(LanceFileVersion::resolve)
        .unwrap_or_else(|| target.data_storage_format.lance_file_format());

    let written = execute_append_stream_on_target(
        target,
        stream,
        input_schema,
        params.clone(),
        AppendStreamOptions {
            storage_version,
            preassigned_data_file_name: None,
            inherited_field_ids: false,
            disable_dictionary_split: false,
        },
    )
    .await?;

    write_stage.complete();
    scope.finish();
    Ok(written)
}

/// Insert or create a new dataset.
///
/// There are different variants of `execute()` methods. Those with the `_stream`
/// suffix take an iterator of data so that larger than memory data can be written
/// out. However, this eliminates optimizations that can be made when the full
/// data is known up-front.
///
/// Those with the `_uncommitted` suffix write the data files but do not commit
/// the transactions. These changes to the dataset will not be visible until
/// they are passed to the [`CommitBuilder`].
#[derive(Clone)]
pub struct InsertBuilder<'a> {
    dest: CommitDestination<'a>,
    // TODO: make these parameters a part of the builder, and add specific methods.
    params: Option<&'a WriteParams>,
    write_progress: Option<WriteProgressFn>,
    preassigned_data_file_name: Option<Arc<String>>,
    inherited_field_ids: bool,
    disable_dictionary_split: bool,
    observed: bool,
    default_session: Option<Arc<TableSession>>,
    seed_hook: Option<Arc<dyn WriteSeedHook>>,
    index_hook: Option<Arc<dyn CommitIndexHook>>,
    lifecycle_hook: Option<Arc<dyn CommitLifecycleHook>>,
}

impl<'a> InsertBuilder<'a> {
    /// Insert into an existing snapshot or open a destination by URI.
    pub fn new(dest: impl Into<CommitDestination<'a>>) -> Self {
        Self {
            dest: dest.into(),
            params: None,
            write_progress: None,
            preassigned_data_file_name: None,
            inherited_field_ids: false,
            disable_dictionary_split: false,
            observed: true,
            default_session: None,
            seed_hook: None,
            index_hook: None,
            lifecycle_hook: None,
        }
    }

    /// Set the options for fragment writing and publication.
    pub fn with_params(mut self, params: &'a WriteParams) -> Self {
        self.params = Some(params);
        self
    }

    #[doc(hidden)]
    pub fn with_preassigned_data_file_name(
        mut self,
        preassigned_data_file_name: impl Into<String>,
    ) -> Self {
        self.preassigned_data_file_name = Some(Arc::new(preassigned_data_file_name.into()));
        self
    }

    /// The input's field IDs are an existing table's, so a new table keeps them
    /// even past the limit for caller-supplied IDs. For a MemWAL generation.
    #[doc(hidden)]
    pub fn with_inherited_field_ids(mut self) -> Self {
        self.inherited_field_ids = true;
        self
    }

    /// Never starts another data file because a dictionary column outgrows its key
    /// type; the encoder's own key-type check applies instead. For a MemWAL generation,
    /// whose deletion vector and indexes address a single fragment.
    #[doc(hidden)]
    pub fn with_dictionary_split_disabled(mut self) -> Self {
        self.disable_dictionary_split = true;
        self
    }

    /// Use this session when the write options and destination supply none.
    #[doc(hidden)]
    pub fn with_default_session(mut self, session: Arc<TableSession>) -> Self {
        self.default_session = Some(session);
        self
    }

    /// Use the host's registry to collect write seeds when appending.
    pub fn with_seed_hook(mut self, hook: Arc<dyn WriteSeedHook>) -> Self {
        self.seed_hook = Some(hook);
        self
    }

    /// Use index support during manifest publication.
    pub fn with_index_hook(mut self, hook: Arc<dyn CommitIndexHook>) -> Self {
        self.index_hook = Some(hook);
        self
    }

    /// Register publication callbacks supplied by the host.
    pub fn with_lifecycle_hook(mut self, hook: Arc<dyn CommitLifecycleHook>) -> Self {
        self.lifecycle_hook = Some(hook);
        self
    }

    /// Observes no write of its own, for a write that is only one step of
    /// another operation, which reports it in a stage of its own.
    #[doc(hidden)]
    pub fn without_memory_observation(mut self) -> Self {
        self.observed = false;
        self
    }

    /// Observes the memory of the write, unless the caller opted out.
    fn observe(&self) -> Result<OperationScope> {
        if self.observed {
            OperationScope::start(ObservedOperation::Write, || None)
        } else {
            Ok(OperationScope::unobserved())
        }
    }

    /// Register a callback that is invoked after each batch of rows is written.
    ///
    /// The callback receives cumulative [`WriteStats`] and can be used to drive
    /// a progress bar or compute throughput. It must be cheap and non-blocking;
    /// spawn a task if you need async work.
    ///
    /// This overrides any `write_progress` set in [`WriteParams`].
    pub fn progress(mut self, callback: impl Fn(WriteStats) + Send + Sync + 'static) -> Self {
        self.write_progress = Some(WriteProgressFn::new(callback));
        self
    }

    /// Execute the insert operation with the given data.
    ///
    /// This writes the data fragments and commits them into the dataset.
    pub async fn execute(&self, data: Vec<RecordBatch>) -> Result<Table> {
        let scope = self.observe()?;
        let stages = scope.stages();
        let write_stage = stages.start("write_fragments");
        let (written, context) = self.write_uncommitted_fragments_impl(data, false).await?;
        let artifacts = self
            .preassigned_data_file_name
            .is_none()
            .then(|| written.commit_artifacts());
        let transaction = Self::build_transaction(written, &context)?;
        write_stage.complete();
        let table = self
            .do_commit(&context, transaction, artifacts, &stages)
            .await?;
        scope.finish();
        Ok(table)
    }

    /// Execute the insert operation with the given stream.
    ///
    /// This writes the data fragments and commits them into the dataset.
    pub async fn execute_stream(&self, source: impl StreamingWriteSource) -> Result<Table> {
        let scope = self.observe()?;
        let stages = scope.stages();
        // Started before the source is read: reading its schema reads its
        // first batch.
        let write_stage = stages.start("write_fragments");
        let (stream, schema) = source.into_stream_and_schema().await?;
        let (written, context) = self
            .write_uncommitted_fragments_stream_impl(stream, schema, false)
            .await?;
        let artifacts = self
            .preassigned_data_file_name
            .is_none()
            .then(|| written.commit_artifacts());
        let transaction = Self::build_transaction(written, &context)?;
        write_stage.complete();
        let table = self
            .do_commit(&context, transaction, artifacts, &stages)
            .await?;
        scope.finish();
        Ok(table)
    }

    /// Write data files and return the physical [`WrittenFragments`] without
    /// wrapping them in a [`Transaction`].
    pub async fn write_uncommitted_fragments(
        &self,
        data: Vec<RecordBatch>,
    ) -> Result<WrittenFragments> {
        let scope = self.observe()?;
        let write_stage = scope.stages().start("write_fragments");
        let (written, _) = self.write_uncommitted_fragments_impl(data, true).await?;
        write_stage.complete();
        scope.finish();
        Ok(written)
    }

    /// Write data files from a stream and return the physical
    /// [`WrittenFragments`] without wrapping them in a [`Transaction`].
    pub async fn write_uncommitted_fragments_stream(
        &self,
        source: impl StreamingWriteSource,
    ) -> Result<WrittenFragments> {
        let scope = self.observe()?;
        let write_stage = scope.stages().start("write_fragments");
        let (stream, schema) = source.into_stream_and_schema().await?;
        let (written, _) = self
            .write_uncommitted_fragments_stream_impl(stream, schema, true)
            .await?;
        write_stage.complete();
        scope.finish();
        Ok(written)
    }

    /// Write data files, but don't commit the transaction yet.
    ///
    /// Use [`CommitBuilder`] to commit the transaction.
    ///
    /// # Example: Append data to a dataset
    ///
    /// ```rust
    /// use lance_table_runtime::{CommitBuilder, InsertBuilder, WriteMode, WriteParams};
    ///
    /// # use std::sync::Arc;
    /// # use arrow_array::RecordBatch;
    /// # use lance_core::Result;
    /// # use lance_table_runtime::Table;
    /// # async fn example(dataset: Arc<Table>, data: Vec<RecordBatch>) -> Result<()> {
    /// let transaction = InsertBuilder::new(dataset.clone())
    ///     .with_params(&WriteParams { mode: WriteMode::Append, ..Default::default() })
    ///     .execute_uncommitted(data)
    ///     .await?;
    /// CommitBuilder::new(dataset)
    ///     .execute(transaction)
    ///     .await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn execute_uncommitted(&self, data: Vec<RecordBatch>) -> Result<Transaction> {
        let scope = self.observe()?;
        let write_stage = scope.stages().start("write_fragments");
        let (written, context) = self.write_uncommitted_fragments_impl(data, true).await?;
        let transaction = Self::build_transaction(written, &context)?;
        write_stage.complete();
        scope.finish();
        Ok(transaction)
    }

    async fn do_commit(
        &self,
        context: &WriteContext<'_>,
        transaction: Transaction,
        artifacts: Option<CommitArtifacts>,
        stages: &StageReporter,
    ) -> Result<Table> {
        let mut commit_builder = CommitBuilder::new(context.dest.clone())
            .use_stable_row_ids(context.params.enable_stable_row_ids)
            .with_exact_storage_format(context.storage_version)
            .enable_v2_manifest_paths(context.params.enable_v2_manifest_paths)
            .with_commit_handler(context.commit_handler.clone())
            .with_object_store(context.object_store.clone())
            .with_skip_auto_cleanup(context.params.skip_auto_cleanup)
            .with_disable_transaction_file(context.params.disable_transaction_file)
            .use_non_reusable_field_ids(context.params.enable_non_reusable_field_ids);

        if context.dest.table().is_none()
            && context
                .object_store
                .native_initial_manifest_fsync()
                .is_some()
        {
            let original_mode = self.params.map_or(WriteMode::Create, |params| params.mode);
            commit_builder = commit_builder.with_initial_insert_mode(original_mode);
        }

        if let Some(params) = context.params.store_params.as_ref() {
            commit_builder = commit_builder.with_store_params(params.clone());
        }
        if let Some(base_store_params) = context.params.base_store_params.as_ref() {
            commit_builder = commit_builder.with_base_store_params(Some(base_store_params.clone()));
        }

        if let Some(session) = context.params.session.as_ref() {
            commit_builder = commit_builder.with_session(session.clone());
        } else if context.dest.table().is_none()
            && let Some(session) = &self.default_session
        {
            commit_builder = commit_builder.with_session(session.clone());
        }
        if self.inherited_field_ids {
            commit_builder = commit_builder.with_inherited_field_ids();
        }

        if let Some(hook) = &self.index_hook {
            commit_builder = commit_builder.with_index_hook(hook.clone());
        }

        // A MemWAL retry may promote or reuse the same fixed name. Either
        // attempt's manifest can reference that file and its blob payloads.
        if let Some(artifacts) = artifacts {
            commit_builder = commit_builder.with_artifacts(artifacts);
        }

        let stage = stages.start("commit");
        let table = Box::pin(
            commit_builder.execute_with_lifecycle(transaction, self.lifecycle_hook.as_deref()),
        )
        .await?;
        stage.complete();
        Ok(table)
    }

    async fn write_uncommitted_fragments_impl(
        &self,
        data: Vec<RecordBatch>,
        staged: bool,
    ) -> Result<(WrittenFragments, WriteContext<'_>)> {
        // TODO: This should be able to split the data up based on max_rows_per_file
        // and write in parallel. https://github.com/lance-format/lance/issues/1980
        if data.is_empty() {
            return Err(Error::invalid_input_source("No data to write".into()));
        }
        let schema = data[0].schema();
        for batch in data.iter().skip(1) {
            if batch.schema() != schema {
                return Err(Error::invalid_input_source(
                    "All record batches must have the same schema".into(),
                ));
            }
        }
        let reader = RecordBatchIterator::new(data.into_iter().map(Ok), schema);
        let (stream, schema) = StreamingWriteSource::into_stream_and_schema(reader).await?;
        self.write_uncommitted_fragments_stream_impl(stream, schema, staged)
            .await
    }

    /// Write data files, but don't commit the transaction yet.
    ///
    /// Use [`CommitBuilder`] to commit the transaction.
    pub async fn execute_uncommitted_stream(
        &self,
        source: impl StreamingWriteSource,
    ) -> Result<Transaction> {
        let scope = self.observe()?;
        let write_stage = scope.stages().start("write_fragments");
        let (stream, schema) = source.into_stream_and_schema().await?;
        let (written, context) = self
            .write_uncommitted_fragments_stream_impl(stream, schema, true)
            .await?;
        let transaction = Self::build_transaction(written, &context)?;
        write_stage.complete();
        scope.finish();
        Ok(transaction)
    }

    async fn write_uncommitted_fragments_stream_impl(
        &self,
        stream: SendableRecordBatchStream,
        schema: Schema,
        staged: bool,
    ) -> Result<(WrittenFragments, WriteContext<'_>)> {
        let mut context = Box::pin(self.resolve_context()).await?;

        if matches!(context.params.mode, WriteMode::Append)
            && let CommitDestination::Table(table) = &context.dest
        {
            let storage = table.state.to_storage();
            let uses_stable_row_ids = table.manifest.uses_stable_row_ids();
            let target = AppendTarget {
                storage: &storage,
                schema: table.schema(),
                base_paths: &table.manifest.base_paths,
                data_storage_format: &table.manifest.data_storage_format,
                uses_stable_row_ids,
                writer_feature_flags: table.manifest.writer_feature_flags,
                seed_table: Some(table.as_ref()),
                seed_hook: self.seed_hook.as_deref(),
                seed_collector: None,
            };
            let written = execute_append_stream_on_target(
                target,
                stream,
                schema,
                context.params.clone(),
                AppendStreamOptions {
                    storage_version: context.storage_version,
                    preassigned_data_file_name: self.preassigned_data_file_name.clone(),
                    inherited_field_ids: self.inherited_field_ids,
                    disable_dictionary_split: self.disable_dictionary_split,
                },
            )
            .await?;
            context.params.enable_stable_row_ids = uses_stable_row_ids;
            return Ok((written, context));
        }

        info!(
            target: TRACE_DATASET_EVENTS,
            event=DATASET_WRITING_EVENT,
            uri=context.dest.uri(),
            mode=?context.params.mode
        );

        self.validate_write(&mut context, &schema)?;
        if staged {
            // Before any data file is written.
            reject_staged_non_reusable_create(&context)?;
        }

        let existing_base_paths = context.dest.table().map(|ds| &ds.manifest.base_paths);
        let target_base_info = validate_and_resolve_target_bases_with_primary(
            &mut context.params,
            existing_base_paths,
            &context.object_store,
            &context.base_path,
            &context.dest.uri(),
        )
        .await?;

        if self.preassigned_data_file_name.is_some() && target_base_info.is_some() {
            return Err(Error::invalid_input(
                "a fixed data file name cannot be combined with target bases",
            ));
        }
        // Reclaimed if the commit in this call fails conclusively. A staged
        // write hands its transaction, and the files it references, to a
        // caller that commits them itself.
        let created_blob_payloads = if self.preassigned_data_file_name.is_some() {
            None
        } else {
            Some(BlobPayloadInventory::default())
        };
        let (written_fragments, written_schema) = Box::pin(write_fragments(
            context.storage_version,
            context.dest.table(),
            context.object_store.clone(),
            &context.base_path,
            schema.clone(),
            stream,
            context.params.clone(),
            FragmentWriteOptions {
                target_bases_info: target_base_info.clone(),
                preassigned_data_file_name: self.preassigned_data_file_name.clone(),
                inherited_field_ids: self.inherited_field_ids,
                disable_dictionary_split: self.disable_dictionary_split,
                created_blob_payloads: created_blob_payloads.clone(),
                seed_hook: self.seed_hook.as_deref(),
                ..Default::default()
            },
        ))
        .await?;

        let written = WrittenFragments {
            fragments: written_fragments,
            schema: written_schema,
            storage_version: context.storage_version,
            mode: context.params.mode,
            target_bases: target_base_info,
            created_blob_payloads,
        };

        Ok((written, context))
    }

    fn build_transaction(
        written: WrittenFragments,
        context: &WriteContext<'_>,
    ) -> Result<Transaction> {
        let WrittenFragments {
            fragments,
            schema,
            mode,
            ..
        } = written;
        let operation = match mode {
            WriteMode::Create => {
                let mut upsert_values = HashMap::new();
                if let Some(auto_cleanup_params) = context.params.auto_cleanup.as_ref() {
                    upsert_values.insert(
                        String::from("lance.auto_cleanup.interval"),
                        auto_cleanup_params.interval.to_string(),
                    );

                    let duration = auto_cleanup_params
                        .older_than
                        .to_std()
                        .map_err(|e| Error::invalid_input_source(e.into()))?;
                    upsert_values.insert(
                        String::from("lance.auto_cleanup.older_than"),
                        format_duration(duration).to_string(),
                    );
                }
                let config_upsert_values = if upsert_values.is_empty() {
                    None
                } else {
                    Some(upsert_values)
                };
                Operation::Overwrite {
                    // Use the full schema, not the written schema
                    schema,
                    fragments,
                    config_upsert_values,
                    initial_bases: context.params.initial_bases.clone(),
                }
            }
            WriteMode::Overwrite => Operation::Overwrite {
                schema,
                fragments,
                config_upsert_values: None,
                initial_bases: context.params.initial_bases.clone(),
            },
            WriteMode::Append => Operation::Append { fragments },
        };

        let transaction = TransactionBuilder::new(
            context
                .dest
                .table()
                .map(|ds| ds.manifest.version)
                .unwrap_or(0),
            operation,
        )
        .transaction_properties(context.params.transaction_properties.clone())
        .build();

        Ok(transaction)
    }

    fn validate_write(&self, context: &mut WriteContext, data_schema: &Schema) -> Result<()> {
        // Write mode
        match (&context.params.mode, &context.dest) {
            (WriteMode::Create, CommitDestination::Table(ds)) => {
                return Err(Error::dataset_already_exists(ds.uri().to_string()));
            }
            (WriteMode::Append | WriteMode::Overwrite, CommitDestination::Uri(uri)) => {
                log::warn!("No existing dataset at {uri}, it will be created");
                context.params.mode = WriteMode::Create;
            }
            _ => {}
        }

        validate_write_input_schema(data_schema, true)?;

        // Feature flags
        if let CommitDestination::Table(dataset) = &context.dest
            && !can_write_dataset(dataset.manifest.writer_feature_flags)
        {
            let message = format!(
                "This dataset cannot be written by this version of Lance. \
                Please upgrade Lance to write to this dataset.\n Flags: {}",
                dataset.manifest.writer_feature_flags
            );
            return Err(Error::not_supported_source(message.into()));
        }

        Ok(())
    }

    async fn resolve_context(&self) -> Result<WriteContext<'a>> {
        let mut params = self.params.cloned().unwrap_or_default();
        if let Some(cb) = self.write_progress.clone() {
            params.write_progress = Some(cb);
        }
        let (object_store, base_path, commit_handler) = match &self.dest {
            CommitDestination::Table(dataset) => (
                dataset.state.object_store.clone(),
                dataset.state.base.clone(),
                dataset
                    .state
                    .resolve_commit_handler(params.commit_handler.as_ref())?,
            ),
            CommitDestination::Uri(uri) => {
                let registry = params
                    .session
                    .as_ref()
                    .map(|s| s.store_registry())
                    .unwrap_or_else(|| Arc::new(Default::default()));
                let (object_store, base_path) = ObjectStore::from_uri_and_params(
                    registry,
                    uri,
                    &params.store_params.clone().unwrap_or_default(),
                )
                .await?;
                let commit_handler = match validate_commit_handler_override(
                    uri,
                    params.commit_handler.clone(),
                    &params.store_params,
                )? {
                    Some(handler) => handler,
                    None => {
                        commit_handler_from_url_and_store(uri, &params.store_params, &object_store)
                            .await?
                    }
                };
                (object_store, base_path, commit_handler)
            }
        };
        let dest = match &self.dest {
            CommitDestination::Table(dataset) => CommitDestination::Table(dataset.clone()),
            CommitDestination::Uri(uri) => {
                // Check if it already exists.
                let mut builder = TableBuilder::from_uri(uri);
                if let Some(store_params) = &params.store_params {
                    builder = builder.with_store_params(store_params.clone());
                }
                if let Some(commit_handler) = &params.commit_handler {
                    builder = builder.with_commit_handler(commit_handler.clone());
                }
                if let Some(session) = &params.session {
                    builder = builder.with_session(session.clone());
                }
                if let Some(base_store_params) = &params.base_store_params {
                    for (base_path, store_params) in base_store_params {
                        builder = builder.with_base_store_params(base_path, store_params.clone());
                    }
                }
                let table_session = params
                    .session
                    .clone()
                    .or_else(|| self.default_session.clone())
                    .unwrap_or_default();
                match builder.load_with_session(table_session).await {
                    Ok(dataset) => CommitDestination::Table(Arc::new(dataset)),
                    Err(Error::DatasetNotFound { .. } | Error::NotFound { .. }) => {
                        CommitDestination::Uri(uri)
                    }
                    Err(e) => return Err(e),
                }
            }
        };

        let storage_version = resolve_effective_write_version(dest.table(), &params);

        Ok(WriteContext {
            params,
            dest,
            object_store,
            base_path,
            commit_handler,
            storage_version,
        })
    }
}

struct WriteContext<'a> {
    params: WriteParams,
    dest: CommitDestination<'a>,
    object_store: Arc<ObjectStore>,
    base_path: Path,
    commit_handler: Arc<dyn CommitHandler>,
    storage_version: ConcreteFileVersion,
}

/// A staged create returns a transaction, which cannot carry the
/// `enable_non_reusable_field_ids` opt-in to the commit that creates the
/// dataset. Rather than create it with reusable field IDs, ask for the opt-in
/// on the commit, where it applies.
fn reject_staged_non_reusable_create(context: &WriteContext<'_>) -> Result<()> {
    if context.params.enable_non_reusable_field_ids && context.dest.table().is_none() {
        return Err(Error::invalid_input(
            "enable_non_reusable_field_ids is not carried by an uncommitted create; set it \
             with CommitBuilder::use_non_reusable_field_ids when committing the transaction",
        ));
    }
    Ok(())
}
