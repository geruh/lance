# 2D Manifest LSM Projection — API Contract (`proto-impl`)

- **Editable Repo:** `C:\Users\Ra1nY\.gemini\antigravity\scratch\lance-2d-meta\repo` (branch `exp/2d-meta-projection`)
- **Warm WSL Target Dir:** `CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target`
- **Experimental Namespace:** Strictly opt-in inside `ManifestLsmMetadata` / `LSST` v3 & v4 / `manifest.config["lance.exp.manifest_lsm.*"]`. Zero changes to `feature_flags.rs` or `protos/table.proto`. `LsmConfig::default()` remains 100% Candidate A (`Monolithic`, backwards-compatible with all 30 existing tests).

---

## 1. Layout Modes & Config (`lance_table::io::manifest_lsm`)

```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FieldProjectionMode {
    /// Candidate A: Hardened Arrow IPC LSM baseline (SST v2, monolithic `files: List<Struct>`).
    #[default]
    Monolithic,
    /// Candidate B: Single Arrow IPC stream per leaf with separate top-level `fg_k: List<Struct>`
    /// columns decoded via `FileDecoder::with_projection`.
    ArrowColumnarProjection,
    /// Candidate C: Authoritative RowSpine + pack-wide field-group blocks (1 block/group/pack)
    /// + independent `dict_hash` + column-scoped deltas.
    PackWideFieldGroups,
    /// Candidate D: Authoritative RowSpine + 2D `(frag_tile x field_group)` blocks packed
    /// group-major (`[Spine tiles][G0 tiles][G1 tiles]...`) + independent `dict_hash` +
    /// column-scoped deltas (no narrow-table collapse or adaptive binning).
    Tiled2D,
    /// Candidate E: Unified adaptive 2D layout:
    /// - Collapses to monolithic when distinct groups <= `adaptive_inline_file_threshold` (default 4)
    /// - Isolates Group 0 & adaptively bins remaining groups to `target_group_block_bytes` (default 64 KiB)
    /// - Group-major 2D packing with range coalescing (`coalesce_gap_bytes = 4 KiB`)
    /// - Shared pack `LsmLayoutDict` with independent 32B BLAKE3 `dict_hash`
    /// - Column-scoped deltas + incremental supplemental field-group packs (`_meta/sst/fg-*.sst`)
    Adaptive2D,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TwoDimLayoutConfig {
    pub mode: FieldProjectionMode,
    /// Collapse to monolithic when distinct canonical groups <= threshold (Adaptive2D; default 4).
    pub adaptive_inline_file_threshold: usize,
    /// Target uncompressed DataFile bytes per adaptive group block (Adaptive2D; default 64 KiB; 0 = 1 group/block).
    pub target_group_block_bytes: usize,
    /// Fixed groups/block for C/D (0 = 1 canonical group per block).
    pub fixed_groups_per_block: usize,
    /// Emit column-scoped `PatchDataFiles` deltas on `Merge`/`DataReplacement` & skip disjoint deltas.
    /// Default: false for Monolithic, true for C/D/E (and optional ablation toggle).
    pub use_column_scoped_deltas: bool,
    /// Authenticate pack `LsmLayoutDict` via independent 32B BLAKE3 `dict_hash` (0 whole-pack cold validation).
    /// Default: false for Monolithic, true for B/C/D/E.
    pub authenticate_dict_independently: bool,
    /// Coalesce adjacent/nearby pack Range GETs separated by <= this many bytes (default 4096; 0 = off).
    pub coalesce_gap_bytes: u64,
    /// Consolidate column-scoped deltas into immutable supplemental `_meta/sst/fg-*.sst` packs
    /// without rewriting RowSpine or untouched earlier field-group packs.
    /// Default: true for C/D/E, false for A/B.
    pub incremental_field_group_consolidation: bool,
}
```

Added to `LsmConfig`:
- `pub two_dim: TwoDimLayoutConfig` (defaults to `TwoDimLayoutConfig::for_mode(FieldProjectionMode::Monolithic)`).
- `LsmConfig::with_projection_mode(mode: FieldProjectionMode) -> Self`
- `LsmConfig::adaptive_2d() -> Self`
- `TwoDimLayoutConfig::for_mode(mode: FieldProjectionMode) -> Self`
- `LsmConfig::from_manifest_config(config: &HashMap<String, String>) -> Self`
- `LsmConfig::write_to_manifest_config(&self, config: &mut HashMap<String, String>)`
  - Persisted automatically during `Dataset::upgrade_manifest_to_lsm(Some(cfg))` into `manifest.config` under `lance.exp.manifest_lsm.*` so subsequent `add_columns`, `merge`, `append`, `delete`, `DataReplacement`, `Rewrite`, and `compact_metadata(domain, None)` inherit the exact 2D mode even across fresh `Session`s / cold worker reopens.

`CompactionPolicy` additions (`lance_table::io::manifest_lsm::CompactionPolicy`):
- Existing: `Default`, `PrefixConsolidation { max_runs }`, `FullDrain`
- New: `PartialFieldGroup` — drains pending L0/L1 column-scoped deltas into immutable supplemental `_meta/sst/fg-*.sst` packs (or compacts oldest prefix) without rewriting unchanged L2 base packs / `RowSpine`.
- `FullDrain` — drains all pending L0 + L1 runs into clean L2 packs; when `incremental_field_group_consolidation == true` and pending deltas are pure column-scoped additions/replacements that do not mutate `RowSpine`, writes clean supplemental `_meta/sst/fg-*.sst` packs while keeping existing `RowSpine` & earlier consolidated packs 100% untouched & cached!
- New: `FullRewrite` — forces full rewrite of all L2 base packs + merges all supplemental `fg-*.sst` packs into unified `fb2d-*.sst` packs.

---

## 2. Projected Reader & Dataset/Table/Scanner/Take API

### `LsmManifestReader` (`lance_table::io::manifest_lsm`)
All existing unprojected methods remain intact and delegate to `projected_field_ids = None`.
New projected methods (`None` = all fields / `SELECT *`, `Some(&[])` = RowSpine only, `Some(&[f1, f2])` = RowSpine + intersecting field groups):
- `pub async fn resolve_all_fragments_projected(&self, manifest: &Manifest, projected_field_ids: Option<&[i32]>) -> Result<Vec<Fragment>>`
- `pub async fn stream_fragment_batches_projected(&self, manifest: Arc<Manifest>, projected_field_ids: Option<Arc<[i32]>>) -> Result<BoxStream<'static, Result<Vec<Fragment>>>>`
- `pub async fn lookup_fragments_projected(&self, manifest: &Manifest, ids: &[u64], projected_field_ids: Option<&[i32]>) -> Result<Vec<(u64, Option<Fragment>)>>`
- `pub async fn lookup_fragment_projected(&self, manifest: &Manifest, frag_id: u64, projected_field_ids: Option<&[i32]>) -> Result<Option<Fragment>>`
- `pub async fn lookup_fragment_by_row_offset_projected(&self, manifest: &Manifest, target_offset: u64, projected_field_ids: Option<&[i32]>) -> Result<Option<(Fragment, u64)>>`
- Standalone Candidate B helper (`lance_table::io::manifest_lsm::arrow_leaf`):
  - `pub fn decode_ipc_leaf_stream_projected(data: Bytes, label: &str, col_indices: &[usize]) -> Result<Arc<RecordBatch>>`

### `TableView` / `Table` / `Dataset`
- `resolve_fragments_projected(&self, projected_field_ids: Option<&[i32]>) -> Result<Vec<Fragment>>`
- `resolve_fragment_projected(&self, id: u64, projected_field_ids: Option<&[i32]>) -> Result<Option<Fragment>>`
- `resolve_file_fragments_projected(&self, projected_field_ids: Option<&[i32]>) -> Result<Vec<FileFragment>>`
- `Scanner` (`stream_lsm_packs`, `create_plan_impl` range fast-path & fallback) and `Take` (`take_rows`, `take`, `take_physical_impl`) automatically extract projected field IDs from `Projection` (including filter columns and spilled lineage field IDs) and call the projected LSM APIs.
- `Dataset::add_columns` and `Dataset::merge` are fixed for Manifest LSM: resolve projected `FileFragment`s (only `read_columns` / `left_on` under 2D mode) and commit column-scoped `PatchDataFiles` deltas in `Operation::Merge` without hydrating unrelated columns.

---

## 3. Object Path Taxonomy & Exact `IOTracker` Attribution Helper

### `_meta/` Object Path Prefixes
- `_versions/*.manifest` -> `manifest`
- `_meta/sb/*.sb` -> `superblock`
- `_meta/schema/*.pb` -> `schema`
- `_meta/txidx/*.pb` -> `txidx`
- `_meta/sst/fb-*.sst` -> Monolithic L2 base pack (Candidate A or collapsed narrow pack in E)
- `_meta/sst/fbcol-*.sst` -> Candidate B columnar-IPC L2 base pack
- `_meta/sst/fb2d-*.sst` -> Candidates C/D/E 2D RowSpine + FieldGroup L2 base pack
- `_meta/sst/fg-*.sst` -> Supplemental consolidated Field-Group-only pack (no RowSpine)
- `_meta/sst/fd-*.sst` -> L0/L1 fragment delta SST
- `_meta/sst/ib-*.sst`, `_meta/sst/id-*.sst` -> Index base/delta SST
- `data/*.lance` -> `data_files`

### Exact Byte-Range Attribution Helper (`lance_table::io::manifest_lsm`)
Because `ScanScheduler` coalesces adjacent ranges inside a pack, `LsmManifestReader` exposes a range-exact classifier:

```rust
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LsmIoBreakdown {
    pub manifest_bytes: u64,              pub manifest_gets: u64,
    pub superblock_bytes: u64,            pub superblock_gets: u64,
    pub schema_bytes: u64,                pub schema_gets: u64,
    pub txidx_bytes: u64,                 pub txidx_gets: u64,
    pub directory_bytes: u64,             pub directory_gets: u64,
    pub dictionary_bytes: u64,            pub dictionary_gets: u64,
    pub footer_bytes: u64,                pub footer_gets: u64,
    pub validation_bytes: u64,            pub validation_gets: u64,
    pub row_spine_bytes: u64,             pub row_spine_gets: u64,
    pub projected_field_group_bytes: u64, pub projected_field_group_gets: u64,
    pub unrelated_field_group_bytes: u64, pub unrelated_field_group_gets: u64,
    pub delta_bytes: u64,                 pub delta_gets: u64,
    pub data_file_bytes: u64,             pub data_file_gets: u64,
    pub other_bytes: u64,                 pub other_gets: u64,
    pub total_read_bytes: u64,            pub total_read_gets: u64,
    pub total_written_bytes: u64,         pub total_write_puts: u64,
    pub num_stages: u64,
}

pub struct LsmIoAttributionMap { /* opaque map built from Superblock + packs */ }

impl LsmManifestReader {
    pub async fn build_io_attribution_map(&self, manifest: &Manifest) -> Result<LsmIoAttributionMap>;
}

impl LsmIoAttributionMap {
    /// Classify recorded `(method, path_str, range)` entries (e.g. from `IoStats::requests` under `test-util`).
    /// Pass `stats.read_bytes`, `stats.read_iops`, `stats.written_bytes`, `stats.write_iops`, `stats.num_stages`
    /// via `classify_io_stats` or individual records via `classify_records`.
    pub fn classify_records<'a>(
        &self,
        records: impl IntoIterator<Item = (&'a str, &'a str, Option<std::ops::Range<u64>>)>,
        projected_field_ids: Option<&[i32]>,
        total_written_bytes: u64,
        total_write_puts: u64,
        num_stages: u64,
    ) -> LsmIoBreakdown;
}
```
Note: In `bench-harness` (built with `--features test-util`), iterate `stats.requests.iter().map(|r| (r.method, r.path.as_ref(), r.range.clone()))` directly into `classify_records(...)`. For whole-object GETs (`range == None`) on an SST where `file_size_bytes` is known from the map, every internal byte is attributed to its exact section (`row_spine`, `projected_field_group`, `unrelated_field_group`, `dictionary`, `directory`, `footer`, and any cold whole-pack validation overhead on Candidate A is also surfaced in `validation_bytes`/`validation_gets`!).
