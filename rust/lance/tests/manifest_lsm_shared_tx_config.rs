// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Phase A differential regression tests and cold `IOTracker` measurements for
//! `Operation::UpdateConfig` and feature flags on Flat vs Manifest LSM tables.
//!
//! Uses a process-global `ScalarIndexPlugin` minor version, so it lives in its
//! own integration test binary.

use std::any::Any;
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, LazyLock};

use arrow_array::{
    ArrayRef, Int32Array, Int64Array, LargeBinaryArray, MapArray, RecordBatch, RecordBatchIterator,
    StringArray, StructArray,
};
use arrow_buffer::OffsetBuffer;
use arrow_schema::{DataType, Field as ArrowField, Fields, Schema as ArrowSchema};
use async_trait::async_trait;
use datafusion::execution::SendableRecordBatchStream;
use lance::Dataset;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::transaction::{Operation, Transaction, UpdateMap, UpdateMapEntry};
use lance::dataset::{CommitBuilder, WriteMode, WriteParams};
use lance::index::{DatasetIndexExt, register_scalar_index_plugin};
use lance::session::Session;
use lance_arrow::BLOB_META_KEY;
use lance_core::cache::LanceCache;
use lance_core::datatypes::{
    LANCE_UNENFORCED_CLUSTERING_KEY_POSITION, LANCE_UNENFORCED_PRIMARY_KEY,
    LANCE_UNENFORCED_PRIMARY_KEY_POSITION,
};
use lance_core::deepsize::{Context, DeepSizeOf};
use lance_core::utils::row_addr_remap::RowAddrRemap;
use lance_core::utils::tempfile::TempStrDir;
use lance_core::{Error, Result};
use lance_index::metrics::MetricsCollector;
use lance_index::optimize::OptimizeOptions;
use lance_index::progress::IndexBuildProgress;
use lance_index::scalar::expression::{SargableQueryParser, ScalarQueryParser};
use lance_index::scalar::registry::{
    BasicTrainer, ScalarIndexPlugin, TrainingRequest, VALUE_COLUMN_NAME,
};
use lance_index::scalar::zonemap::ZoneMapIndexPlugin;
use lance_index::scalar::{
    AnyQuery, CreatedIndex, IndexStore, OldIndexDataFilter, RowIdRemapper, ScalarIndex,
    ScalarIndexParams, SearchResult, UpdateCriteria,
};
use lance_index::{Index, IndexType};
use lance_io::storage::StorageParams;
use lance_io::utils::tracking_store::IOTracker;
use lance_table::feature_flags::{
    FLAG_DELETION_FILES, FLAG_INDEX_MINOR_VERSIONS, FLAG_MANAGED_BLOBS, FLAG_MANIFEST_LSM,
    FLAG_NON_REUSABLE_FIELD_IDS, FLAG_STABLE_ROW_IDS, FLAG_ZONE_WRITE_SEEDS,
    INDEX_MINOR_VERSIONS_KEY, MANAGED_BLOBS_META_KEY, ZONE_WRITE_SEEDS_ENABLED_KEY,
    ZONE_WRITE_SEEDS_ROWS_PER_ZONE_KEY, ZONE_WRITE_SEEDS_STORE_NULL_BITMAP_KEY,
    ZONE_WRITE_SEEDS_VERSION_KEY,
};
use lance_table::format::{ClusteringDefinition, IndexMetadata, LsmDomain};
use lance_table::io::manifest_lsm::{CompactionPolicy, LsmConfig};
use lance_table::transaction::RANGE_SEGMENTS_CONFIG_KEY;
use prost::Name;
use roaring::RoaringBitmap;

#[derive(Clone, PartialEq, prost::Message)]
struct PhaseALayoutIndexDetails {}

impl Name for PhaseALayoutIndexDetails {
    const NAME: &'static str = "PhaseALayoutIndexDetails";
    const PACKAGE: &'static str = "example.phase_a.index";
}

static MINOR: AtomicU32 = AtomicU32::new(0);
const MARKER: &str = "phase_a_minor_1.lance";
static PLUGIN_STATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

static REGISTRATION: LazyLock<()> = LazyLock::new(|| {
    register_scalar_index_plugin::<PhaseALayoutIndexDetails, PhaseALayoutPlugin>().unwrap();
});

#[derive(Debug, Default)]
struct PhaseALayoutPlugin;

#[async_trait]
impl BasicTrainer for PhaseALayoutPlugin {
    fn new_training_request(
        &self,
        params: &str,
        field: &ArrowField,
    ) -> Result<Box<dyn TrainingRequest>> {
        ZoneMapIndexPlugin.new_training_request(params, field)
    }

    async fn train_index(
        &self,
        data: SendableRecordBatchStream,
        index_store: &dyn IndexStore,
        request: Box<dyn TrainingRequest>,
        fragment_ids: Option<Vec<u32>>,
        progress: Arc<dyn IndexBuildProgress>,
    ) -> Result<CreatedIndex> {
        let mut created = ZoneMapIndexPlugin
            .train_index(data, index_store, request, fragment_ids, progress)
            .await?;
        if MINOR.load(Ordering::SeqCst) == 1 {
            let schema = Arc::new(ArrowSchema::new(vec![ArrowField::new(
                VALUE_COLUMN_NAME,
                DataType::Int32,
                true,
            )]));
            let mut writer = index_store.new_index_file(MARKER, schema).await?;
            let file = writer.finish().await?;
            created.files.push(file);
        }
        created.index_details = prost_types::Any::from_msg(&PhaseALayoutIndexDetails {})?;
        created.index_version = self.version();
        Ok(created)
    }
}

#[async_trait]
impl ScalarIndexPlugin for PhaseALayoutPlugin {
    fn basic_trainer(&self) -> Option<&dyn BasicTrainer> {
        Some(self)
    }

    fn name(&self) -> &str {
        "PhaseALayout"
    }

    fn current_minor_version(
        &self,
        index_version: u32,
        _index_details: &prost_types::Any,
    ) -> Option<u32> {
        (index_version == self.version()).then(|| MINOR.load(Ordering::SeqCst))
    }

    fn provides_exact_answer(&self) -> bool {
        false
    }

    fn version(&self) -> u32 {
        ZoneMapIndexPlugin.version()
    }

    fn new_query_parser(
        &self,
        index_name: String,
        _index_details: &prost_types::Any,
    ) -> Option<Box<dyn ScalarQueryParser>> {
        Some(Box::new(SargableQueryParser::new(
            index_name,
            self.name().to_string(),
            true,
        )))
    }

    async fn load_index(
        &self,
        index_store: Arc<dyn IndexStore>,
        index_details: &prost_types::Any,
        index_version: u32,
        frag_reuse_index: Option<Arc<dyn RowIdRemapper>>,
        cache: &LanceCache,
    ) -> Result<Arc<dyn ScalarIndex>> {
        let inner = ZoneMapIndexPlugin
            .load_index(
                index_store,
                index_details,
                index_version,
                frag_reuse_index,
                cache,
            )
            .await?;
        Ok(Arc::new(PhaseALayoutIndex(inner)))
    }
}

#[derive(Debug)]
struct PhaseALayoutIndex(Arc<dyn ScalarIndex>);

impl DeepSizeOf for PhaseALayoutIndex {
    fn deep_size_of_children(&self, context: &mut Context) -> usize {
        self.0.deep_size_of_children(context)
    }
}

#[async_trait]
impl Index for PhaseALayoutIndex {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn as_index(self: Arc<Self>) -> Arc<dyn Index> {
        self
    }
    fn statistics(&self) -> Result<serde_json::Value> {
        self.0.statistics()
    }
    async fn prewarm(&self) -> Result<()> {
        self.0.prewarm().await
    }
    fn index_type(&self) -> IndexType {
        self.0.index_type()
    }
    async fn calculate_included_frags(&self) -> Result<RoaringBitmap> {
        self.0.calculate_included_frags().await
    }
}

#[async_trait]
impl ScalarIndex for PhaseALayoutIndex {
    async fn search(
        &self,
        query: &dyn AnyQuery,
        metrics: &dyn MetricsCollector,
    ) -> Result<SearchResult> {
        self.0.search(query, metrics).await
    }
    fn results_are_row_addresses(&self) -> bool {
        self.0.results_are_row_addresses()
    }
    async fn remap(
        &self,
        mapping: &RowAddrRemap,
        dest_store: &dyn IndexStore,
    ) -> Result<CreatedIndex> {
        self.0.remap(mapping, dest_store).await
    }
    async fn update(
        &self,
        new_data: SendableRecordBatchStream,
        dest_store: &dyn IndexStore,
        old_data_filter: Option<OldIndexDataFilter>,
    ) -> Result<CreatedIndex> {
        self.0.update(new_data, dest_store, old_data_filter).await
    }
    fn update_criteria(&self) -> UpdateCriteria {
        self.0.update_criteria()
    }
    fn derive_index_params(&self) -> Result<ScalarIndexParams> {
        Ok(ScalarIndexParams::new("phasealayout".to_string()))
    }
}

fn has_marker(segment: &IndexMetadata) -> bool {
    segment
        .files
        .as_ref()
        .is_some_and(|files| files.iter().any(|file| file.path == MARKER))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableMode {
    Flat,
    LsmExternal,
    LsmInline,
}

fn lsm_config_external() -> LsmConfig {
    LsmConfig {
        inline_micro_table_bytes: 0,
        inline_l0_bytes: 0,
        max_l0_entries: 16,
        max_l1_runs: 8,
        l2_rewrite_ratio: 0.5,
        compaction_policy: CompactionPolicy::Default,
        leaf_entries: 4,
        sst_leaves: 4,
        ..Default::default()
    }
}

fn lsm_config_inline() -> LsmConfig {
    LsmConfig::default()
}

fn cold_session() -> Arc<Session> {
    Arc::new(Session::new(0, 0, Default::default()))
}

async fn open_cold(uri: &str) -> Dataset {
    DatasetBuilder::from_uri(uri)
        .with_session(cold_session())
        .with_index_cache_size_bytes(0)
        .with_metadata_cache_size_bytes(0)
        .load()
        .await
        .expect("open cold dataset")
}

async fn open_cold_tracked(uri: &str) -> (Dataset, Arc<IOTracker>) {
    let io = Arc::new(IOTracker::default());
    let params = StorageParams {
        backend_wrappers: vec![io.clone()],
        ..Default::default()
    };
    let ds = DatasetBuilder::from_uri(uri)
        .with_session(cold_session())
        .with_index_cache_size_bytes(0)
        .with_metadata_cache_size_bytes(0)
        .with_store_params(params)
        .load()
        .await
        .expect("open cold tracked dataset");
    io.incremental_stats();
    (ds, io)
}

#[allow(dead_code)]
#[derive(Debug)]
struct MetaIoStats {
    meta_gets: usize,
    meta_puts: usize,
    schema_puts: usize,
    frag_pack_gets: usize,
    non_meta_gets: usize,
    read_bytes: u64,
    sample_gets: Vec<String>,
    sample_puts: Vec<String>,
}

fn drain_meta_io(io: &IOTracker) -> MetaIoStats {
    let stats = io.incremental_stats();
    let mut distinct_gets = BTreeSet::new();
    let mut distinct_puts = BTreeSet::new();
    let mut meta_gets = 0usize;
    let mut meta_puts = 0usize;
    let mut schema_puts = 0usize;
    let mut frag_pack_gets = 0usize;
    let mut non_meta_gets = 0usize;
    for req in &stats.requests {
        let path = req.path.as_ref();
        if matches!(req.method, "get" | "get_opts" | "get_range" | "get_ranges") {
            if path.contains("/_meta/") || path.contains("/_versions/") {
                meta_gets += 1;
                distinct_gets.insert(path.to_string());
                if path.contains("/_meta/frag/") && path.ends_with(".sst") {
                    frag_pack_gets += 1;
                }
            } else {
                non_meta_gets += 1;
            }
        } else if matches!(req.method, "put" | "put_opts" | "put_if_not_exists")
            && (path.contains("/_meta/") || path.contains("/_versions/"))
        {
            meta_puts += 1;
            distinct_puts.insert(path.to_string());
            if path.contains("/schema/") || path.contains("schema") {
                schema_puts += 1;
            }
        }
    }
    MetaIoStats {
        meta_gets,
        meta_puts,
        schema_puts,
        frag_pack_gets,
        non_meta_gets,
        read_bytes: stats.read_bytes,
        sample_gets: distinct_gets.into_iter().take(6).collect(),
        sample_puts: distinct_puts.into_iter().take(6).collect(),
    }
}

fn make_simple_batch(start: i32, count: i32) -> RecordBatch {
    let ids: Vec<i32> = (start..start + count).collect();
    let values: Vec<i64> = ids.iter().map(|&id| i64::from(id) * 10).collect();
    let labels: Vec<String> = ids.iter().map(|id| format!("row-{id}")).collect();
    let schema = Arc::new(ArrowSchema::new(vec![
        ArrowField::new("id", DataType::Int32, false),
        ArrowField::new("value", DataType::Int64, false),
        ArrowField::new("label", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int32Array::from(ids)),
            Arc::new(Int64Array::from(values)),
            Arc::new(StringArray::from(labels)),
        ],
    )
    .expect("simple batch")
}

async fn create_dataset(
    uri: &str,
    batches: Vec<RecordBatch>,
    mode: TableMode,
    max_rows_per_file: usize,
    enable_stable_row_ids: bool,
) -> Dataset {
    let schema = batches[0].schema();
    let reader = RecordBatchIterator::new(batches.into_iter().map(Ok), schema);
    let mut ds = Dataset::write(
        reader,
        uri,
        Some(WriteParams {
            mode: WriteMode::Create,
            enable_stable_row_ids,
            max_rows_per_file,
            ..Default::default()
        }),
    )
    .await
    .expect("create dataset");
    match mode {
        TableMode::Flat => {}
        TableMode::LsmExternal => ds
            .upgrade_manifest_to_lsm(Some(lsm_config_external()))
            .await
            .expect("upgrade to external LSM"),
        TableMode::LsmInline => ds
            .upgrade_manifest_to_lsm(Some(lsm_config_inline()))
            .await
            .expect("upgrade to inline LSM"),
    }
    ds
}

async fn snapshot_state(
    ds: &Dataset,
) -> (
    u64,
    HashMap<String, String>,
    HashMap<String, String>,
    HashMap<String, String>,
    u64,
    u64,
) {
    (
        ds.manifest().version,
        ds.manifest().config.clone(),
        ds.manifest().table_metadata.clone(),
        ds.manifest().schema.metadata.clone(),
        ds.manifest().reader_feature_flags,
        ds.manifest().writer_feature_flags,
    )
}

#[tokio::test]
async fn index_minor_versions_lifecycle_and_sticky() {
    let _state = PLUGIN_STATE.lock().await;
    LazyLock::force(&REGISTRATION);

    for mode in [
        TableMode::Flat,
        TableMode::LsmExternal,
        TableMode::LsmInline,
    ] {
        MINOR.store(0, Ordering::SeqCst);
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let mut ds = create_dataset(uri, vec![make_simple_batch(0, 4)], mode, 2, true).await;
        let pre_opt_in_version = ds.manifest().version;
        assert_eq!(
            ds.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: pre-opt-in flag should be 0"
        );

        // Opt in to minor-version tracking.
        ds.start_tracking_index_minor_versions().await.unwrap();
        assert_eq!(
            ds.manifest()
                .config
                .get(INDEX_MINOR_VERSIONS_KEY)
                .map(String::as_str),
            Some("true"),
            "{mode:?}: config key should be persisted"
        );
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: FLAG_INDEX_MINOR_VERSIONS writer flag must be set"
        );
        assert_eq!(
            ds.manifest().reader_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: FLAG_INDEX_MINOR_VERSIONS is writer-only"
        );

        // Cold reopen verifies publication & persistence.
        let mut ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: FLAG_INDEX_MINOR_VERSIONS must survive cold reopen"
        );
        assert_eq!(
            ds.manifest()
                .config
                .get(INDEX_MINOR_VERSIONS_KEY)
                .map(String::as_str),
            Some("true")
        );

        // Build segment 0 at MINOR=0 and segment 1 at MINOR=1.
        let params = ScalarIndexParams::new("phasealayout".to_string());
        let seg0 = ds
            .create_index_builder(&["value"], IndexType::Scalar, &params)
            .name("layout".to_string())
            .fragments(vec![0])
            .execute_uncommitted()
            .await
            .unwrap();
        MINOR.store(1, Ordering::SeqCst);
        let seg1 = ds
            .create_index_builder(&["value"], IndexType::Scalar, &params)
            .name("layout".to_string())
            .fragments(vec![1])
            .execute_uncommitted()
            .await
            .unwrap();
        ds.commit_existing_index_segments("layout", "value", vec![seg0, seg1])
            .await
            .unwrap();

        let mut ds = open_cold(uri).await;
        let indices = ds.load_indices_by_name("layout").await.unwrap();
        assert_eq!(indices.len(), 2, "{mode:?}: expected 2 segments");
        let minor1_count = indices.iter().filter(|s| s.minor_version == 1).count();
        let minor0_count = indices.iter().filter(|s| s.minor_version == 0).count();
        assert_eq!(
            minor1_count, 1,
            "{mode:?}: segment built at MINOR=1 must record 1"
        );
        assert_eq!(
            minor0_count, 1,
            "{mode:?}: segment built at MINOR=0 must record 0"
        );

        // On LSM, compact_metadata(Idx) must preserve minor_version=1.
        if mode != TableMode::Flat {
            let cfg = match mode {
                TableMode::LsmExternal => lsm_config_external(),
                TableMode::LsmInline => lsm_config_inline(),
                TableMode::Flat => unreachable!(),
            };
            let _ = ds
                .compact_metadata(LsmDomain::Idx, Some(cfg))
                .await
                .unwrap();
            let ds = open_cold(uri).await;
            let after_compact = ds.load_indices_by_name("layout").await.unwrap();
            assert_eq!(
                after_compact
                    .iter()
                    .filter(|s| s.minor_version == 1)
                    .count(),
                1,
                "{mode:?}: compact_metadata(Idx) must preserve minor_version"
            );
        }

        // Subsequent index maintenance: verify `segment_is_behind` detects the stale
        // minor=0 segment on all modes; `optimize_indices(upgrade)` currently reads
        // raw `dataset.table_state.fragment_bitmap` (`index/optimize/consolidate.rs:151`)
        // and raw `manifest.fragments` (`index/optimize/consolidate.rs:716-731`), which
        // fail on unhydrated external/inline LSM tables (reported separately from Phase A).
        let mut ds = open_cold(uri).await;
        let before_upgrade = ds.load_indices_by_name("layout").await.unwrap();
        let behind_count = before_upgrade
            .iter()
            .filter(|s| lance::index::segment_is_behind(ds.manifest(), s))
            .count();
        assert_eq!(
            behind_count, 1,
            "{mode:?}: expected exactly 1 behind segment before upgrade"
        );
        if mode == TableMode::Flat {
            ds.optimize_indices(&OptimizeOptions::upgrade(4))
                .await
                .unwrap();
            let upgraded = open_cold(uri)
                .await
                .load_indices_by_name("layout")
                .await
                .unwrap();
            assert!(
                upgraded
                    .iter()
                    .all(|s| s.minor_version == 1 && has_marker(s)),
                "{mode:?}: optimize_indices should upgrade stale segment to minor_version=1, got {upgraded:?}"
            );
        }

        // Sticky behavior: setting false, removing key, and restoring pre-opt-in all keep flag.
        let mut ds = open_cold(uri).await;
        ds.update_config([(INDEX_MINOR_VERSIONS_KEY, "false")])
            .await
            .unwrap();
        let mut ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: flag must stay sticky after setting false"
        );
        ds.update_config([(INDEX_MINOR_VERSIONS_KEY, None::<&str>)])
            .await
            .unwrap();
        let ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: flag must stay sticky after removing key"
        );
        let mut old = ds.checkout_version(pre_opt_in_version).await.unwrap();
        old.restore().await.unwrap();
        let restored = open_cold(uri).await;
        assert_ne!(
            restored.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
            0,
            "{mode:?}: flag must stay sticky after restoring pre-opt-in version"
        );
    }
}

#[tokio::test]
async fn noop_unrelated_and_replace_delete_config_updates() {
    let flat_tmp = TempStrDir::default();
    let lsm_tmp = TempStrDir::default();
    let mut flat = create_dataset(
        flat_tmp.as_str(),
        vec![make_simple_batch(0, 8)],
        TableMode::Flat,
        4,
        true,
    )
    .await;
    let mut lsm = create_dataset(
        lsm_tmp.as_str(),
        vec![make_simple_batch(0, 8)],
        TableMode::LsmExternal,
        4,
        true,
    )
    .await;

    // Seed config, table metadata, and schema metadata.
    flat.update_config([("a", "1"), ("b", "2")]).await.unwrap();
    lsm.update_config([("a", "1"), ("b", "2")]).await.unwrap();
    flat.update_metadata([("t1", "v1"), ("t2", "v2")])
        .await
        .unwrap();
    lsm.update_metadata([("t1", "v1"), ("t2", "v2")])
        .await
        .unwrap();
    flat.update_schema_metadata([("s1", "sv1"), ("s2", "sv2")])
        .await
        .unwrap();
    lsm.update_schema_metadata([("s1", "sv1"), ("s2", "sv2")])
        .await
        .unwrap();

    let lsm_schema_meta_before = lsm.schema().metadata.clone();
    let (mut tracked, io) = open_cold_tracked(lsm_tmp.as_str()).await;

    // No-op schema metadata update (setting existing identical value) must not read frag packs or write external schema snapshots.
    tracked
        .update_schema_metadata([("s1", "sv1")])
        .await
        .unwrap();
    let io_noop = drain_meta_io(&io);
    assert_eq!(
        tracked.schema().metadata,
        lsm_schema_meta_before,
        "no-op schema metadata edit must preserve schema metadata"
    );
    assert_eq!(
        io_noop.schema_puts, 0,
        "no-op schema metadata edit must not PUT a schema snapshot: {io_noop:?}"
    );
    assert_eq!(
        io_noop.frag_pack_gets, 0,
        "no-op UpdateConfig must not read frag packs"
    );

    // Unrelated config change must not touch schema metadata or FLAG_INDEX_MINOR_VERSIONS.
    tracked.update_config([("unrelated", "ok")]).await.unwrap();
    let io_unrel = drain_meta_io(&io);
    assert_eq!(tracked.schema().metadata, lsm_schema_meta_before);
    assert_eq!(
        io_unrel.schema_puts, 0,
        "unrelated config edit must not PUT schema snapshot"
    );
    assert_eq!(
        tracked.manifest().writer_feature_flags & FLAG_INDEX_MINOR_VERSIONS,
        0
    );

    // Mirror on flat and test None deletion + replace=true.
    flat.update_schema_metadata([("s1", "sv1")]).await.unwrap();
    flat.update_config([("unrelated", "ok")]).await.unwrap();

    flat.update_config([("a", None::<&str>), ("c", Some("3"))])
        .await
        .unwrap();
    tracked
        .update_config([("a", None::<&str>), ("c", Some("3"))])
        .await
        .unwrap();

    flat.update_metadata([("t_only", "new")])
        .replace()
        .await
        .unwrap();
    tracked
        .update_metadata([("t_only", "new")])
        .replace()
        .await
        .unwrap();

    flat.update_schema_metadata([("s_only", "snew")])
        .replace()
        .await
        .unwrap();
    tracked
        .update_schema_metadata([("s_only", "snew")])
        .replace()
        .await
        .unwrap();

    let flat_reopened = open_cold(flat_tmp.as_str()).await;
    let lsm_reopened = open_cold(lsm_tmp.as_str()).await;
    assert_eq!(
        lsm_reopened.manifest().config,
        flat_reopened.manifest().config
    );
    assert_eq!(
        lsm_reopened.manifest().table_metadata,
        flat_reopened.manifest().table_metadata
    );
    assert_eq!(
        lsm_reopened.manifest().schema.metadata,
        flat_reopened.manifest().schema.metadata
    );
    assert_eq!(
        lsm_reopened.manifest().writer_feature_flags & !FLAG_MANIFEST_LSM,
        flat_reopened.manifest().writer_feature_flags
    );
    assert_eq!(
        lsm_reopened.manifest().reader_feature_flags & !FLAG_MANIFEST_LSM,
        flat_reopened.manifest().reader_feature_flags
    );
}

#[tokio::test]
async fn invalid_config_and_unknown_field_id_are_atomic() {
    for mode in [TableMode::Flat, TableMode::LsmExternal] {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let mut ds = create_dataset(uri, vec![make_simple_batch(0, 4)], mode, 2, true).await;
        ds.update_config([("keep", "yes")]).await.unwrap();
        let before = snapshot_state(&ds).await;
        let versions_before = ds.versions().await.unwrap().len();

        // Invalid managed blob value.
        let err = ds
            .update_schema_metadata([(MANAGED_BLOBS_META_KEY, "maybe")])
            .await
            .expect_err(&format!("{mode:?}: invalid managed blob value must fail"));
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "{mode:?}: {err:?}"
        );

        // Invalid zone write seeds values.
        for (k, v) in [
            (ZONE_WRITE_SEEDS_ENABLED_KEY, "yes"),
            (ZONE_WRITE_SEEDS_ROWS_PER_ZONE_KEY, "0"),
            (ZONE_WRITE_SEEDS_VERSION_KEY, "2"),
        ] {
            let err = ds
                .update_config([(k, v)])
                .await
                .expect_err("invalid zone write seeds config must fail");
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "{mode:?} ({k}={v}): {err:?}"
            );
        }

        // Invalid auto-cleanup configurations.
        let bad_cleanup_cases: Vec<Vec<(&str, &str)>> = vec![
            vec![
                ("lance.auto_cleanup.policy", "all"),
                ("lance.auto_cleanup.older_than", "1d"),
            ],
            vec![("lance.auto_cleanup.keep_one.bogus", "1d")],
            vec![("lance.auto_cleanup.policy_interval", "10")],
            vec![("lance.auto_cleanup.interval", "abc")],
        ];
        for entries in bad_cleanup_cases {
            let err = ds
                .update_config(entries.clone())
                .await
                .expect_err("invalid auto_cleanup config must fail");
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "{mode:?} ({entries:?}): {err:?}"
            );
        }

        // Unknown field_id in field_metadata_updates.
        let mut field_updates = HashMap::new();
        field_updates.insert(
            9999,
            UpdateMap {
                update_entries: vec![UpdateMapEntry {
                    key: "k".to_string(),
                    value: Some("v".to_string()),
                }],
                replace: false,
            },
        );
        let tx = Transaction::new(
            ds.manifest().version,
            Operation::UpdateConfig {
                config_updates: None,
                table_metadata_updates: None,
                schema_metadata_updates: None,
                field_metadata_updates: field_updates,
            },
            None,
        );
        let err = CommitBuilder::new(Arc::new(ds.clone()))
            .execute(tx)
            .await
            .expect_err("unknown field_id must fail");
        assert!(
            matches!(err, Error::InvalidInput { .. }) && err.to_string().contains("9999"),
            "{mode:?}: expected InvalidInput mentioning 9999, got {err:?}"
        );

        // State and history must remain unchanged after every refused update.
        let reopened = open_cold(uri).await;
        assert_eq!(
            snapshot_state(&reopened).await,
            before,
            "{mode:?}: state mutated on failure"
        );
        assert_eq!(
            reopened.versions().await.unwrap().len(),
            versions_before,
            "{mode:?}: history grew on refused updates"
        );
    }
}

#[tokio::test]
async fn managed_blobs_flag_and_blob_nesting() {
    for mode in [TableMode::Flat, TableMode::LsmExternal] {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let key_field = Arc::new(ArrowField::new("key", DataType::Utf8, false));
        let value_field = Arc::new(ArrowField::new("value", DataType::LargeBinary, true));
        let entries_field = Arc::new(ArrowField::new(
            "entries",
            DataType::Struct(Fields::from(vec![key_field.clone(), value_field.clone()])),
            false,
        ));
        let schema = Arc::new(ArrowSchema::new(vec![
            ArrowField::new("id", DataType::Int32, false),
            ArrowField::new(
                "nested_blobs",
                DataType::Map(entries_field.clone(), false),
                true,
            ),
        ]));
        let keys: ArrayRef = Arc::new(StringArray::from(vec!["k1", "k2"]));
        let values: ArrayRef = Arc::new(LargeBinaryArray::from(vec![
            Some(b"abc".as_slice()),
            Some(b"def".as_slice()),
        ]));
        let entries = StructArray::new(
            Fields::from(vec![key_field, value_field]),
            vec![keys, values],
            None,
        );
        let map = MapArray::new(
            entries_field,
            OffsetBuffer::new(vec![0i32, 1, 2].into()),
            entries,
            None,
            false,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![1, 2])), Arc::new(map)],
        )
        .unwrap();

        let mut ds = create_dataset(uri, vec![batch], mode, 2, true).await;

        // Turning a nested Map value child into a blob must fail with blob-nesting error.
        let version_before = ds.manifest().version;
        let err = ds
            .update_field_metadata()
            .update("nested_blobs.entries.value", [(BLOB_META_KEY, "true")])
            .unwrap()
            .await
            .expect_err(&format!("{mode:?}: blob nesting must be rejected"));
        let msg = err.to_string().to_lowercase();
        assert!(
            matches!(err, Error::InvalidInput { .. } | Error::NotSupported { .. })
                && msg.contains("blob"),
            "{mode:?}: expected blob-nesting error, got {err:?}"
        );
        assert_eq!(open_cold(uri).await.manifest().version, version_before);

        // Enabling managed blobs sets both reader and writer FLAG_MANAGED_BLOBS (sticky).
        ds.update_schema_metadata([(MANAGED_BLOBS_META_KEY, "true")])
            .await
            .unwrap();
        let mut ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().reader_feature_flags & FLAG_MANAGED_BLOBS,
            0,
            "{mode:?}: reader FLAG_MANAGED_BLOBS must be set"
        );
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_MANAGED_BLOBS,
            0,
            "{mode:?}: writer FLAG_MANAGED_BLOBS must be set"
        );

        ds.update_schema_metadata([(MANAGED_BLOBS_META_KEY, "false")])
            .await
            .unwrap();
        let ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().reader_feature_flags & FLAG_MANAGED_BLOBS,
            0,
            "{mode:?}: reader FLAG_MANAGED_BLOBS must stay sticky"
        );
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_MANAGED_BLOBS,
            0,
            "{mode:?}: writer FLAG_MANAGED_BLOBS must stay sticky"
        );
    }
}

#[tokio::test]
async fn zone_write_seeds_flag_and_auto_cleanup_valid() {
    for mode in [TableMode::Flat, TableMode::LsmExternal] {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let mut ds = create_dataset(uri, vec![make_simple_batch(0, 4)], mode, 2, true).await;

        ds.update_config([
            (ZONE_WRITE_SEEDS_ENABLED_KEY, "true"),
            (ZONE_WRITE_SEEDS_ROWS_PER_ZONE_KEY, "1024"),
            (ZONE_WRITE_SEEDS_STORE_NULL_BITMAP_KEY, "false"),
            (ZONE_WRITE_SEEDS_VERSION_KEY, "1"),
            ("lance.auto_cleanup.older_than", "1d"),
            ("lance.auto_cleanup.interval", "20"),
        ])
        .await
        .unwrap();

        let mut ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().reader_feature_flags & FLAG_ZONE_WRITE_SEEDS,
            0,
            "{mode:?}: reader FLAG_ZONE_WRITE_SEEDS must be set"
        );
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_ZONE_WRITE_SEEDS,
            0,
            "{mode:?}: writer FLAG_ZONE_WRITE_SEEDS must be set"
        );
        assert_eq!(
            ds.manifest()
                .config
                .get("lance.auto_cleanup.interval")
                .map(String::as_str),
            Some("20")
        );

        // Sticky after resetting version to "0" and removing it.
        ds.update_config([(ZONE_WRITE_SEEDS_VERSION_KEY, "0")])
            .await
            .unwrap();
        ds.update_config([(ZONE_WRITE_SEEDS_VERSION_KEY, None::<&str>)])
            .await
            .unwrap();
        let mut ds = open_cold(uri).await;
        assert_ne!(
            ds.manifest().reader_feature_flags & FLAG_ZONE_WRITE_SEEDS,
            0
        );
        assert_ne!(
            ds.manifest().writer_feature_flags & FLAG_ZONE_WRITE_SEEDS,
            0
        );

        // Auto-cleanup interval can be updated to another valid u64 or deleted.
        ds.update_config([("lance.auto_cleanup.interval", "50")])
            .await
            .unwrap();
        let ds = open_cold(uri).await;
        assert_eq!(
            ds.manifest()
                .config
                .get("lance.auto_cleanup.interval")
                .map(String::as_str),
            Some("50")
        );
    }
}

#[tokio::test]
async fn clustering_definitions_validation_and_range_segments_gate() {
    // 1) Unactivated LSM table (no FLAG_NON_REUSABLE_FIELD_IDS): allocating fails closed.
    let unact_tmp = TempStrDir::default();
    let unact_ds = create_dataset(
        unact_tmp.as_str(),
        vec![make_simple_batch(0, 4)],
        TableMode::LsmExternal,
        2,
        true,
    )
    .await;
    assert_eq!(
        unact_ds.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS,
        0
    );
    let col_id = unact_ds.schema().field("id").unwrap().id;
    let def1 = ClusteringDefinition {
        id: 1,
        columns: vec![col_id],
        provider: "org.example.cluster".to_string(),
        version: 1,
    };
    let tx = Transaction::new(
        unact_ds.manifest().version,
        Operation::UpdateConfig {
            config_updates: None,
            table_metadata_updates: None,
            schema_metadata_updates: None,
            field_metadata_updates: HashMap::new(),
        },
        None,
    );
    let lsm_alloc = CommitBuilder::new(Arc::new(unact_ds.clone()))
        .with_clustering_definitions(vec![def1.clone()])
        .execute(tx)
        .await
        .expect("allocating clustering def on unactivated LSM must succeed via full rewrite");
    assert_eq!(lsm_alloc.manifest().clustering, vec![def1.clone()]);
    assert!(lsm_alloc.manifest().uses_non_reusable_field_ids());
    assert_eq!(
        open_cold(unact_tmp.as_str()).await.manifest().clustering,
        vec![def1]
    );

    // 2) Range segments: both Flat and LSM accept "true" and "false".
    let flat_tmp = TempStrDir::default();
    let lsm_tmp = TempStrDir::default();
    let mut flat = create_dataset(
        flat_tmp.as_str(),
        vec![make_simple_batch(0, 4)],
        TableMode::Flat,
        2,
        true,
    )
    .await;
    let mut lsm = create_dataset(
        lsm_tmp.as_str(),
        vec![make_simple_batch(0, 4)],
        TableMode::LsmExternal,
        2,
        true,
    )
    .await;

    flat.update_config([(RANGE_SEGMENTS_CONFIG_KEY, "true")])
        .await
        .expect("flat enables range_segments");
    lsm.update_config([(RANGE_SEGMENTS_CONFIG_KEY, "true")])
        .await
        .expect("LSM enables range_segments via full rewrite");
    let cold_lsm = open_cold(lsm_tmp.as_str()).await;
    assert_eq!(
        cold_lsm.manifest().config.get(RANGE_SEGMENTS_CONFIG_KEY),
        Some(&"true".to_string())
    );
    assert!(cold_lsm.manifest().is_lsm());
    // Explicitly setting "false" stays allowed.
    lsm.update_config([(RANGE_SEGMENTS_CONFIG_KEY, "false")])
        .await
        .expect("LSM allows range_segments=false");

    // 3) Activated tables: add AND removal succeed on both Flat and LSM.
    let act_flat_tmp = TempStrDir::default();
    let act_lsm_tmp = TempStrDir::default();
    let mut flat = create_dataset(
        act_flat_tmp.as_str(),
        vec![make_simple_batch(0, 4)],
        TableMode::Flat,
        2,
        true,
    )
    .await;
    flat.migrate_to_non_reusable_field_ids().await.unwrap();
    let mut lsm = create_dataset(
        act_lsm_tmp.as_str(),
        vec![make_simple_batch(0, 4)],
        TableMode::LsmExternal,
        2,
        true,
    )
    .await;
    lsm.migrate_to_non_reusable_field_ids().await.unwrap();
    assert!(lsm.manifest().is_lsm());
    assert_ne!(
        lsm.manifest().writer_feature_flags & FLAG_NON_REUSABLE_FIELD_IDS,
        0
    );

    let flat_def = ClusteringDefinition {
        id: 1,
        columns: vec![flat.schema().field("id").unwrap().id],
        provider: "org.example.cluster".to_string(),
        version: 1,
    };
    let lsm_def = ClusteringDefinition {
        id: 1,
        columns: vec![lsm.schema().field("id").unwrap().id],
        provider: "org.example.cluster".to_string(),
        version: 1,
    };

    let flat = CommitBuilder::new(Arc::new(flat.clone()))
        .with_clustering_definitions(vec![flat_def])
        .execute(Transaction::new(
            flat.manifest().version,
            Operation::UpdateConfig {
                config_updates: None,
                table_metadata_updates: None,
                schema_metadata_updates: None,
                field_metadata_updates: HashMap::new(),
            },
            None,
        ))
        .await
        .unwrap();
    let lsm = CommitBuilder::new(Arc::new(lsm.clone()))
        .with_clustering_definitions(vec![lsm_def])
        .execute(Transaction::new(
            lsm.manifest().version,
            Operation::UpdateConfig {
                config_updates: None,
                table_metadata_updates: None,
                schema_metadata_updates: None,
                field_metadata_updates: HashMap::new(),
            },
            None,
        ))
        .await
        .unwrap();

    let flat_reopened = open_cold(act_flat_tmp.as_str()).await;
    let lsm_reopened = open_cold(act_lsm_tmp.as_str()).await;
    assert_eq!(
        lsm_reopened.manifest().clustering,
        flat_reopened.manifest().clustering
    );
    assert_eq!(
        lsm_reopened.manifest().max_clustering_id,
        flat_reopened.manifest().max_clustering_id
    );
    assert_eq!(lsm_reopened.manifest().max_clustering_id, 1);

    // Removing unreferenced clustering definitions succeeds on both Flat and LSM.
    let flat_removed = CommitBuilder::new(Arc::new(flat.clone()))
        .with_clustering_definitions(Vec::new())
        .execute(Transaction::new(
            flat.manifest().version,
            Operation::UpdateConfig {
                config_updates: None,
                table_metadata_updates: None,
                schema_metadata_updates: None,
                field_metadata_updates: HashMap::new(),
            },
            None,
        ))
        .await
        .expect("removing clustering definitions on Flat");
    let lsm_removed = CommitBuilder::new(Arc::new(lsm.clone()))
        .with_clustering_definitions(Vec::new())
        .execute(Transaction::new(
            lsm.manifest().version,
            Operation::UpdateConfig {
                config_updates: None,
                table_metadata_updates: None,
                schema_metadata_updates: None,
                field_metadata_updates: HashMap::new(),
            },
            None,
        ))
        .await
        .expect("removing clustering definitions on LSM must succeed via full rewrite");
    assert_eq!(
        lsm_removed.manifest().clustering,
        flat_removed.manifest().clustering
    );
    assert!(
        open_cold(act_lsm_tmp.as_str())
            .await
            .manifest()
            .clustering
            .is_empty()
    );
    assert!(open_cold(act_lsm_tmp.as_str()).await.manifest().is_lsm());
}

#[tokio::test]
async fn primary_key_clustering_key_immutability_and_decoding_check() {
    for mode in [TableMode::Flat, TableMode::LsmExternal] {
        let tmp = TempStrDir::default();
        let uri = tmp.as_str();
        let mut ds = create_dataset(uri, vec![make_simple_batch(0, 4)], mode, 2, true).await;

        // Invalid initial PK value rejected.
        let err = ds
            .update_field_metadata()
            .update("id", [(LANCE_UNENFORCED_PRIMARY_KEY, "not-a-bool")])
            .unwrap()
            .await
            .expect_err(&format!("{mode:?}: invalid PK metadata must fail"));
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "{mode:?}: {err:?}"
        );

        // Valid initial PK and CK succeed.
        ds.update_field_metadata()
            .update(
                "id",
                [
                    (LANCE_UNENFORCED_PRIMARY_KEY, "true"),
                    (LANCE_UNENFORCED_PRIMARY_KEY_POSITION, "1"),
                ],
            )
            .unwrap()
            .await
            .unwrap();
        ds.update_field_metadata()
            .update("value", [(LANCE_UNENFORCED_CLUSTERING_KEY_POSITION, "1")])
            .unwrap()
            .await
            .unwrap();

        let mut ds = open_cold(uri).await;
        // Mutating or clearing PK/CK once set must fail with InvalidInput.
        for (col, key, val) in [
            ("id", LANCE_UNENFORCED_PRIMARY_KEY, Some("false")),
            ("id", LANCE_UNENFORCED_PRIMARY_KEY, None),
            ("id", LANCE_UNENFORCED_PRIMARY_KEY_POSITION, Some("2")),
            ("value", LANCE_UNENFORCED_CLUSTERING_KEY_POSITION, Some("2")),
            ("value", LANCE_UNENFORCED_CLUSTERING_KEY_POSITION, None),
        ] {
            let err = ds
                .update_field_metadata()
                .update(col, [(key, val)])
                .unwrap()
                .await
                .expect_err("PK/CK mutation must fail");
            assert!(
                matches!(err, Error::InvalidInput { .. }),
                "{mode:?} ({col}.{key}={val:?}): {err:?}"
            );
        }

        // Changing decoding metadata on an existing field must fail with InvalidInput.
        let err = ds
            .update_field_metadata()
            .update("label", [(BLOB_META_KEY, "true")])
            .unwrap()
            .await
            .expect_err("changing decoding metadata must fail");
        assert!(
            matches!(err, Error::InvalidInput { .. }),
            "{mode:?}: {err:?}"
        );
    }
}

#[tokio::test]
async fn preserves_capabilities_historical_snapshots_and_retries_over_commit() {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    let mut ds = create_dataset(
        uri,
        vec![make_simple_batch(0, 8)],
        TableMode::LsmExternal,
        2,
        true,
    )
    .await;
    // Trigger FLAG_DELETION_FILES and keep FLAG_STABLE_ROW_IDS + FLAG_MANIFEST_LSM.
    ds.delete("id = 0").await.unwrap();
    ds.update_config([("initial", "yes")]).await.unwrap();

    let v_before = ds.manifest().version;
    let reader_before = ds.manifest().reader_feature_flags;
    let writer_before = ds.manifest().writer_feature_flags;
    assert_ne!(reader_before & FLAG_DELETION_FILES, 0);
    assert_ne!(writer_before & FLAG_DELETION_FILES, 0);
    assert_ne!(reader_before & FLAG_STABLE_ROW_IDS, 0);
    assert_ne!(writer_before & FLAG_STABLE_ROW_IDS, 0);
    assert_ne!(reader_before & FLAG_MANIFEST_LSM, 0);
    assert_ne!(writer_before & FLAG_MANIFEST_LSM, 0);

    // Hold a stale handle at v_before while another writer appends.
    let stale = open_cold(uri).await;
    let batch2 = make_simple_batch(100, 4);
    let schema2 = batch2.schema();
    ds.append(RecordBatchIterator::new([Ok(batch2)], schema2), None)
        .await
        .unwrap();

    // Commit UpdateConfig from stale handle -> retries cleanly over intervening Append.
    let tx = Transaction::new(
        v_before,
        Operation::UpdateConfig {
            config_updates: Some(UpdateMap {
                update_entries: vec![UpdateMapEntry {
                    key: "after_retry".to_string(),
                    value: Some("ok".to_string()),
                }],
                replace: false,
            }),
            table_metadata_updates: None,
            schema_metadata_updates: None,
            field_metadata_updates: HashMap::new(),
        },
        None,
    );
    let retried = CommitBuilder::new(Arc::new(stale))
        .execute(tx)
        .await
        .unwrap();
    assert!(retried.manifest().version > ds.manifest().version);

    let latest = open_cold(uri).await;
    assert_eq!(latest.count_rows(None).await.unwrap(), 11);
    assert_eq!(
        latest.manifest().config.get("initial").map(String::as_str),
        Some("yes")
    );
    assert_eq!(
        latest
            .manifest()
            .config
            .get("after_retry")
            .map(String::as_str),
        Some("ok")
    );
    assert_eq!(
        latest.manifest().reader_feature_flags & reader_before,
        reader_before,
        "UpdateConfig must preserve all prior reader capability flags"
    );
    assert_eq!(
        latest.manifest().writer_feature_flags & writer_before,
        writer_before,
        "UpdateConfig must preserve all prior writer capability flags"
    );

    // Historical snapshot stays completely intact.
    let hist = latest.checkout_version(v_before).await.unwrap();
    assert_eq!(hist.count_rows(None).await.unwrap(), 7);
    assert!(!hist.manifest().config.contains_key("after_retry"));
    assert_eq!(hist.manifest().reader_feature_flags, reader_before);
    assert_eq!(hist.manifest().writer_feature_flags, writer_before);
}

#[tokio::test]
async fn cold_io_tracker_metadata_only_update_config() {
    let tmp = TempStrDir::default();
    let uri = tmp.as_str();
    // 64 fragments (4 rows/file * 64 = 256 rows) across multiple external LSM packs.
    let batches: Vec<RecordBatch> = (0..64).map(|i| make_simple_batch(i * 4, 4)).collect();
    let _ds = create_dataset(uri, batches, TableMode::LsmExternal, 4, true).await;

    let (mut ds, io) = open_cold_tracked(uri).await;
    ds.start_tracking_index_minor_versions().await.unwrap();
    let opt_in_io = drain_meta_io(&io);
    assert_eq!(
        opt_in_io.frag_pack_gets, 0,
        "start_tracking_index_minor_versions must not read fragment pack SSTs: {opt_in_io:?}"
    );
    assert_eq!(
        opt_in_io.non_meta_gets, 0,
        "start_tracking_index_minor_versions must not read data files: {opt_in_io:?}"
    );

    ds.update_config([("k", "v")]).await.unwrap();
    let update_io = drain_meta_io(&io);
    assert_eq!(
        update_io.frag_pack_gets, 0,
        "update_config must not read fragment pack SSTs: {update_io:?}"
    );
    assert_eq!(
        update_io.non_meta_gets, 0,
        "update_config must not read data files: {update_io:?}"
    );
}
