# Minimal Read Contract & Crate Boundary Architecture

- **Audited Checkouts (read-only):**
  - `repos/lance`: `8a258ddbc05a4945ca83a018f7062a1143c7b1f0` (workspace `version = "17.0.0-beta.2"`, `edition = "2024"`, `rust-version = "1.98.0"`)
  - `repos/lance-spark`: `1caacd2a8b7cbad84cc770facc5818f136dbda22` (targets `lance.version = 8.0.0-beta.9`)
  - `lance-trino`: not present locally; analyzed via shared JVM/JNI contract (`AsyncScanner` / `LanceScanner` / `Dataset`)
- **Evidence Base:** Synthesizes the verified `cargo +1.98.1 metadata --no-deps` dependency graph and programmatic 1,385-hit Rust / Python / Java / Spark census (`notes/00_callsite_census.md`) together with all five domain audits (`notes/01_core_lifecycle.md`, `notes/02_transactions_staged.md`, `notes/03_scan_fragment_rowids.md`, `notes/04_index_optimize.md`, `notes/05_bindings_spark_trino.md`).
- **Scope Guardrail:** This document defines the **minimal, storage-engine-agnostic internal contract** required to decouple upstream Lance from an eagerly materialized `Manifest.fragments: Arc<Vec<Fragment>>`. It intentionally does **not** design Manifest LSM or introduce premature public storage-engine trait hierarchies.

---

## 1. Executive Architectural Verdict

Across **377 pre-deduplication production metadata call sites** audited across the five domain notes spanning all 11 areas (before cross-area deduplication and gap reconciliation in `CALLER_INVENTORY.md`, anchored by **305 direct `Manifest.fragments` / `.fragments()` hits across 109 distinct Rust production files**), the empirical findings are stark:

1. **Almost nobody needs all $N$ fragments in memory.** Excluding legacy V1 transaction rebuilds and explicit debug/wire dumps (`format_manifest`, `lance manifest`, `serialized_manifest`), **<5% of production callers** truly require a complete materialized `Vec<Fragment>`, yet **~50% of callers** currently materialize, clone, hash, or linearly scan all $N$ fragments.
2. **Seven narrow internal operations on existing `TableStorage` / `TableState` / `TableView` / `WorkingFragments` cover 100% of all 8 caller classes across all 11 areas** — without adding a parallel `MetadataClient` facade or a public `FragmentStore` trait.
3. **`lance-table-runtime` is the unambiguous home for stateful fragment resolution**, backed by the verified `cargo metadata` proof that `lance-table-runtime` has **only one direct dependent in the entire repository (`lance`)**, while `lance-index` has **0** `Manifest.fragments` accesses and all language bindings (`pylance`, `lance-jni`), CLI (`lance-tools`), and catalogs (`lance-namespace-impls`) depend on `lance` + `lance-table`.
4. **Staged transaction semantics (`StagedChanges`, `UserStep`, `WorkingFragments`, `staged_update`, `detached`) are already logically delta-and-ID-based.** Their current $O(N)$ coupling is purely adapter glue (`StagedChanges::built_manifest()`, `Dataset::with_staged_manifest()`, missing `exclude_ids` on `Scanner`, and `RowHistory` checking out full historical manifests).
5. **Never represent unloaded fragments as `Manifest.fragments == vec![]`.** Over **200 production call sites** interpret an empty or partial `manifest.fragments` as a valid empty table — silently returning 0 rows, stripping deletion/overlay feature flags, wiping all user indices, missing rebase conflicts, or garbage-collecting live data files. Unloaded metadata MUST be statically unrepresentable as an empty slice via a sealed `ManifestFragments` enum.

---

## 2. Smallest Set of Internal Operations (Derived Strictly From the 8 Caller Classes)

Every production caller across Areas 1–11 maps onto **7 minimal internal operations** (6 read operations + 1 delta-mutation/overlay operation). No operation leaks whether fragments are stored inline in protobuf or externally in a tree/catalog.

### 2.1 The 7 Minimal Internal Operations

#### Op 1 — Header-Only & Snapshot Summary Read (`O(1)`, zero fragment decode)
- **Types (`lance-table::format`)**:
  - **`ManifestHeader`**: lightweight manifest header (version, branch, timestamp, schema, `base_paths`, `config`, `table_metadata`, `data_storage_format`, `writer_version`, reader/writer feature flags, `index_section`, `transaction_file`, `transaction_section`, watermarks `max_fragment_id` / `next_row_id` / `max_allocated_field_id` / `max_clustering_id`, `summary: SnapshotSummary`, `snapshot_digest: Option<[u8; 32]>`).
  - **`SnapshotSummary`** (extends existing `ManifestSummary` in `rust/lance-table/src/format/manifest.rs:164`):
    - Aggregates: `total_fragments`, `total_physical_rows: Option<u64>`, `total_live_rows: Option<u64>` (`None` when `writer_version.is_none()` or any fragment lacks trusted counts), `total_data_files`, `total_files_size` (including overlays — fixing `Manifest::summary()` Bug 6), `total_deletion_files`, `total_deletion_file_rows`, `total_data_file_rows`.
    - Planner & validation gates: `has_unique_fragment_ids: bool`, `all_fragments_have_physical_rows: bool`.
    - Bitmaps (lazy/cached on `TableState`, persisted or summary-backed): `fragment_bitmap`, `deleted_fragment_bitmap`, `overlaid_fragment_bitmap`.
    - Commit flag/contract refcounts: `fragments_with_deletions`, `fragments_with_inline_deletions`, `fragments_with_deletion_paths`, `fragments_with_overlays`, `fragments_with_spilled_lineage`, `fragments_with_object_metadata`, `fragments_missing_file_sizes`, `v1_file_count`, `v2_file_count`, `non_default_version_file_count`.
- **Operations**:
  - `lance_table::io::manifest::read_manifest_header(store, path, known_size) -> Result<ManifestHeader>` (generalizes `read_admitted_manifest`'s hand-rolled protobuf wire skip in `admitted_index_section.rs:23-100`).
  - `TableStorage::read_manifest_header(&self, location: &ManifestLocation) -> Result<ManifestHeader>` (cached in `DSMetadataCache`).
  - `TableView::version_id(&self) -> u64` *(existing)*, `TableView::summary(&self) -> &SnapshotSummary` *(O(1))*.
  - `TableView::fragment_bitmap(&self) -> Result<Arc<RoaringBitmap>>` *(lazy on `TableState`, NOT eager in `TableState::new`)*, `TableView::deleted_fragment_bitmap(&self) -> Result<Arc<RoaringBitmap>>`, `TableView::overlaid_fragment_bitmap(&self) -> Result<Arc<RoaringBitmap>>`.

#### Op 2 — Single & Batch Fragment Lookup by ID (`O(log N)` / coalesced `O(K log N)`)
- **Type (`lance-table::format`)**:
  - **`FragmentProjection`**:
    ```rust
    pub enum FragmentProjection {
        /// id, physical_rows, deletion_file counts, has_overlays, row_id_meta locator/span — no DataFile decode
        Header,
        /// Only DataFiles & DataOverlayFiles intersecting `field_ids`, plus optional deletion_file & lineage carriers
        Files {
            field_ids: Option<HashSet<i32>>,
            include_overlays: bool,
            lineage: RowLineageMask,
        },
        /// Full Fragment struct
        Full,
    }
    ```
- **Operations (on `TableView`, generalizing existing `find_fragment` / `find_fragments`)**:
  - `TableView::load_fragment(&self, id: u64, proj: FragmentProjection) -> Result<Option<Arc<Fragment>>>`
  - `TableView::load_fragments(&self, ids: &[u64], proj: FragmentProjection) -> Result<Vec<Arc<Fragment>>>` (coalesced sorted lookup, preserving caller/manifest order; eliminates `Dataset::get_fragment_metadata_from_ids` double-clone and `prefilter.rs` / `scalar_index.rs` / `index_join.rs` / `count_from_mask.rs` full-table `HashMap`s).

#### Op 3 — Historical Point & Batch Lookup by `(version, fragment_ids)`
- **Operation (on `TableState`)**:
  - `TableState::load_fragments_at(&self, version: u64, ids: &[u64], proj: FragmentProjection) -> Result<Vec<Arc<Fragment>>>`
- **Why distinct from Op 2**: Eliminates full historical `checkout_version` + `Table` + `fragment_bitmap` construction in `RowHistory` (`staged_update.rs:231,313`), `verify_coverage_history` (`commit/index.rs:748`), `provenance.rs:History::at`, and `planning.rs:index_fragment_coverage`. On inline manifests it hits `DSMetadataCache`; on external fragment trees it reads only the $O(K \log N)$ path at `version`.

#### Op 4 — Row-Offset & Cumulative Position Resolution (`O(K log N)`)
- **Operations (on `TableView`)**:
  - `TableView::resolve_row_offsets(&self, offsets: &[u64]) -> Result<Vec<FragmentRowSlice>>` — maps sorted logical offsets `[0..total_live_rows)` to `(fragment_id, fragment_start_live_offset, local_logical_offsets)`.
  - `TableView::fragment_start_offsets(&self, ids: &RoaringBitmap) -> Result<HashMap<u32, u64>>` — returns cumulative live rows preceding only the requested `ids` (replaces full-$N$ `RowOffsetLookup` / `fragment_row_offsets_for` in `AddRowOffsetExec`).
  - `TableView::resolve_physical_positions(&self, positions: &[u64]) -> Result<Vec<(u32, u32)>>` — maps global physical row positions for MemWAL `sstable_lookup.rs`.
- **Fallback invariant**: Uses persisted cumulative row-count checkpoints when `writer_version.is_some()` and all counts are trusted; falls back gracefully to async deletion/file reads only for legacy fragments without forcing upfront `get_fragments()` clones.

#### Op 5 — Row-ID Span Lookup (`O(K log N)` — replaces full-table `RowIdIndex`)
- **Operation (on `TableView`)**:
  - `TableView::find_fragments_for_row_ids(&self, row_ids: &[u64]) -> Result<Vec<FragmentRowIdSource>>`
- **Why required**: Persisting per-fragment `(min_row_id, max_row_id, fragment_id, is_single_range)` metadata lets `row_ids_to_row_addrs`, `Table::take_rows` (>=2 IDs), `TakeExec`, `AddRowAddrExec`, `RowStreamRead`, legacy FTS, and `row_version.rs` resolve row IDs to candidate fragments without building a whole-dataset `RowIdIndex` or running the uncached $O(N)$ validation scan in `resolve.rs:264-267`.

#### Op 6 — Seekable, Filtered, Projected Ordered Fragment Stream (`O(window)` RAM)
- **Types (`lance-table::format`)**:
  - `FragmentCursorStart`: `Beginning | Ordinal(usize) | AfterFragmentId(u64)`
  - `FragmentStreamOptions`: `{ projection: FragmentProjection, start: FragmentCursorStart, include_ids: Option<RoaringBitmap>, exclude_ids: Option<RoaringBitmap>, only_with_deletions: bool, only_with_overlays: bool }`
- **Operation (on `TableView`)**:
  - `TableView::stream_fragments(&self, opts: FragmentStreamOptions) -> BoxStream<'_, Result<Arc<Fragment>>>`
- **Why each option earns its keep**:
  - `start: Ordinal(usize)` turns keyset pagination (`pagination_exec.rs:1944-2045`) from $\Theta(F^2)$ into $O(1)$ metadata per page.
  - `exclude_ids` eliminates cloning all $N - K_{\text{local}}$ committed fragments in `staged/update.rs:223-289` (`build_update_passes`).
  - `projection: Files { ... }` enables streaming wide-schema scans, `tracked_files`, `statistics`, `collect_paths`, `cleanup/inspection.rs`, and `managed_blobs.rs` without cloning or decoding irrelevant fields.
  - `only_with_deletions` / `only_with_overlays` short-circuits via `deleted_fragment_bitmap` / `overlaid_fragment_bitmap` (0 I/O when empty!).

#### Op 7 — Delta Mutation & Read-Your-Own-Writes Overlay (`O(K)` Commit, Seal & Staging)
- **Type (`lance-table::transaction`)**:
  - **`FragmentDelta`** (emitted directly by `WorkingFragments::into_delta()`):
    ```rust
    pub struct FragmentDelta {
        pub reset: bool,                                 // ResetTable / Overwrite
        pub added: BTreeMap<u64, Arc<Fragment>>,         // newly minted / claimed
        pub updated: BTreeMap<u64, FragmentPatch>,       // old/new image for O(K) summary & flag delta
        pub removed: BTreeSet<u64>,                      // deleted / rewritten-away IDs
        pub dropped_fields: BTreeSet<i32>,               // lazy DropField / Project tombstones
    }
    ```
- **Operations**:
  - `TableView::with_working_overlay<'w>(&self, working: &'w WorkingFragments) -> TableView<'_>` (or lightweight overlay view backed by `WorkingFragments`) — lets `StagedChanges`, `Scanner`, `UpdateBuilder`, and `DeleteBuilder` read uncommitted mutations over the base snapshot **without** calling `StagedChanges::built_manifest()` or cloning $N$ fragments.
  - `seal_manifest_after_migration` / `publish_manifest` / `apply_feature_flags` / `retain_relevant_indices` / `check_manifest_storage_version_for_commit` / `encode_manifest_with_cached_fragments` consume `(&ManifestHeader, &FragmentDelta)` instead of re-scanning all $N$ fragments 15+ times per commit.

---

### 2.2 Explicit Traceability Matrix (8 Caller Classes × 11 Areas -> 7 Minimal Operations)

| Caller Class | Audited Prod Callers (All 11 Areas) | Minimal Operation(s) Required | Existing Upstream Coverage Today | Exact Minimal Internal Extension Needed |
|---|---|---|---|---|
| **1. Snapshot-level summary only** | **88** (A1/2/9: 20, A3/4: 8, A5/6/8: 18, A7: 19, A10/11: 23) | **Op 1** (`ManifestHeader`, `SnapshotSummary`, `version_id`, lazy bitmaps) | `TableView::version_id()`, `Manifest::max_fragment_id()`, `TableState::fragment_bitmap`, `read_admitted_manifest` (FTS-only prototype), `ManifestSummary` (computed O(N) on demand) | Persist `SnapshotSummary` (incl. `deleted_fragment_bitmap`, `overlaid_fragment_bitmap`, `total_live_rows`, `total_physical_rows`, `has_unique_fragment_ids`, `all_fragments_have_physical_rows`, flag/file refcounts); add `read_manifest_header`; make bitmaps lazy on `TableState`; bind `nativeVersionId()` in Java JNI. |
| **2. One fragment by ID** | **40** (A1/2/9: 5, A3/4: 5, A5/6/8: 10, A7: 4, A10/11: 16) | **Op 2** (`load_fragment(id, proj)`) & **Op 3** (`load_fragments_at`) | `TableView::find_fragment(id)`, `Dataset::get_fragment(id)`, `WorkingFragments::get(id)`, `Manifest::find_present_fragment(id)` | Async-capable `load_fragment(id, proj)` on `TableView` (sync fast path for `Inline`), `FragmentProjection::Header` to avoid full `Fragment` clones, and `TableState::load_fragments_at` for historical single-ID reads. |
| **3. Multiple fragments by ID** | **68** (A1/2/9: 6, A3/4: 14, A5/6/8: 18, A7: 21, A10/11: 9) | **Op 2** (`load_fragments(ids, proj)`) & **Op 3** (`load_fragments_at`) | `TableView::find_fragments(ids)`, `Dataset::get_fragments_from_ids`, `Dataset::candidate_fragment_ids`, Java `ScanOptions.fragmentIds` | Async batch `load_fragments(ids, proj)` returning `Vec<Arc<Fragment>>` without `FileFragment` double-cloning; replace O(N) `HashMap` builders (`prefilter`, `scalar_index`, `index_join`, `count_from_mask`, `lineage`, `conflict_resolver`, `frag_reuse`, `plan_explicit_groups`, `python/src/dataset.rs:3570`); add `fragment_ids` to Python `scanner()`. |
| **4. Fragment lookup by row offset** | **14** (A1/2/9: 2, A3/4: 0, A5/6/8: 10, A7: 1, A10/11: 1) | **Op 4** (`resolve_row_offsets`, `fragment_start_offsets`, `resolve_physical_positions`) | `TableView::row_offset_lookup()` (`take/offsets.rs`), `Scanner::plan_metadata_scan_range`, `Manifest::fragments_by_offset_range` (0 prod callers, buggy!) | Delete/deprecate `fragments_by_offset_range` + eager `compute_fragment_offsets`; replace linear prefix-sum scans with cumulative row-count checkpoints backing Op 4 (eliminating `get_fragments()` in `source.rs:861`, `selection.rs:84`, `sstable_lookup.rs:246`). |
| **5. Projected data file metadata** | **35** (A1/2/9: 6, A3/4: 3, A5/6/8: 10, A7: 3, A10/11: 13) | **Op 2 / Op 6** with `FragmentProjection::Files` + **Op 1** (`SnapshotSummary`) | Java `getFragmentStatistics()` / `getFragmentPlanningStatistics()`, `TableStorage` base resolution, `DataFile::fields` | Add `FragmentProjection::Files { field_ids, include_overlays, lineage }` so `FragmentReader::open`, `tracked_files`, `statistics`, `collect_paths`, `managed_blobs`, `validate.rs`, and Java planning stats never decode or clone unprojected `DataFile`s, `RowIdMeta`, or `VersionMeta`. |
| **6. Ordered streaming enumeration** | **46** (A1/2/9: 13, A3/4: 7, A5/6/8: 20, A7: 4, A10/11: 2) | **Op 6** (`stream_fragments(opts)`) & **Op 5** (`find_fragments_for_row_ids`) | `TableView::iter_fragments()` (sync, inline-only); `FilteredReadExec` & `pagination_exec` currently eager-clone | Add `stream_fragments(FragmentStreamOptions)` with cursor seek (`Ordinal`/`AfterFragmentId`), `include_ids`/`exclude_ids`, and `projection`; make `FilteredReadExec` planning windowed; route row-ID scans through Op 5. |
| **7. Complete materialized inventory** | **36** (A1/2/9: 8, A3/4: 13, A5/6/8: 1, A7: 1, A10/11: 13) | **Eliminated for ~90%** by Ops 1–7; remaining ~4 debug/wire-export/legacy-API callers use explicit opt-in materialization | `Manifest::fragments`, `TableView::fragments()`, `Dataset::get_fragments()`, `serialized_manifest()` | Replace `TableState::row_visibility_cache` fallback hash with `snapshot_digest`; replace `WorkingFragments::from_manifest` / `materialize` with Op 7; remove `serialized_manifest()` from Python `__getstate__`; keep explicit `materialize_all_fragments()` ONLY for debug dumps (`format_manifest`, `lance manifest`), wire proto export, and legacy `get_fragments()` deprecation path. |
| **8. Transaction mutation or validation** | **50** (A1/2/9: 5, A3/4: 22, A5/6/8: 2, A7: 8, A10/11: 13) | **Op 7** (`FragmentDelta`, `WorkingFragments`, `with_working_overlay`) + **Op 1–3** | `WorkingFragments` CoW overlay (`working_fragments.rs`), V2 `Footprint`/`Window` (targeted by ID), `EncodedFragmentCache` | Carry `FragmentDelta` from `WorkingFragments::into_delta()` through `seal`/`publish`/`apply_feature_flags`/`retain_relevant_indices`/`encoded_fragments`; remove `WorkingManifest::finish` full-$N$ collapse; expose partial-fragment V2 `AddDataFile` / `Update` in Python & Java to retire full-$N$ V1 `Operation::Merge` backfills. |

---

## 3. Anchoring the Contract on Existing `Table`, `TableState`, `TableView` & `TableStorage`

Rather than introducing a new parallel abstraction layer (e.g., `MetadataProvider`, `TableCatalog`, or `FragmentRepository`), every one of the 7 operations fits naturally onto the **four types that already exist in `lance-table-runtime`**:

| Existing Type & Location | Existing Role Today | Minimal Extension Under This Contract | What to STOP Doing on It |
|---|---|---|---|
| **`TableStorage`** (`rust/lance-table-runtime/src/base.rs:36`) | Clean, commit-free & ref-free holder of `(object_store, base_path, base_paths, metadata_cache: DSMetadataCache)`. Already used by `files.rs:440` & `statistics.rs:62`. | Add `read_manifest_header(&self, location) -> Result<ManifestHeader>` and internal cached fragment-page / tree-node I/O helpers (bounded by `PayloadReadBudget` + `DSMetadataCache`). | Stop calling `TableView::with_manifest_view` in `cleanup/locations.rs:224` and `cleanup/branches.rs:311` when only `TableStorage` base resolution is needed. |
| **`TableState`** (`rust/lance-table-runtime/src/table.rs:97`) | Owns `TableStorage` (`object_store`, `base_paths`, `metadata_cache`), `session`, `commit_handler`, `manifest_location`, `branch_identifier`, `tagged_manifest`, `snapshot_manifest: Weak<Manifest>`, and caches. | Make `fragment_bitmap`, `deleted_fragment_bitmap`, `overlaid_fragment_bitmap`, and `RowId` span index **lazily populated `OnceCell`s** (or directly sourced from `SnapshotSummary`). Add `load_fragments_at(version, ids, proj)`. Replace `row_visibility_cache` fragment-hashing fallback (`table.rs:337-342`) with `header.snapshot_digest`. | Stop eagerly building `fragment_bitmap` in `TableState::new` (`table.rs:173`) and `update_fragment_and_base_state` (`table.rs:265`). Stop exposing `pub fragment_bitmap: Arc<RoaringBitmap>` as a raw struct field (accessed directly in `statistics.rs:252`, `count_pushdown.rs:209`). |
| **`TableView<'a>`** (`rust/lance-table-runtime/src/table.rs:361`) | Borrowed `(state: &'a TableState, manifest: &'a Manifest)` unifying `Table` and `Dataset` operations without cloning. | Primary home of **Ops 1, 2, 4, 5, 6** (`summary`, `load_fragment`, `load_fragments`, `resolve_row_offsets`, `fragment_start_offsets`, `resolve_physical_positions`, `find_fragments_for_row_ids`, `stream_fragments`) + `with_working_overlay(&WorkingFragments)` (**Op 7**). | Stop assuming `self.manifest.fragments` is inline-populated inside `find_fragment`, `find_fragments`, `count_fragments`, `count_rows`, `iter_fragments`, and `version()`. |
| **`Table`** (`rust/lance-table-runtime/src/table.rs:46`) | Standalone owned table handle (`state: TableState`, `pub manifest: Arc<Manifest>`, `refs: Refs`). | Seal `manifest` behind accessor methods (deprecate direct `pub manifest` field access/mutation). Keep `Table` as the single owned handle that `Dataset` embeds or delegates to cleanly. | Stop maintaining ~30 hand-written 1-line delegator methods duplicated identically across `TableView`, `Table`, and `Dataset`. |
| **`TaggedManifest`** (`rust/lance-table-runtime/src/manifest/tagged_manifest.rs:27`) & **`DSMetadataCache`** (`caches.rs`) | Crate-private tag consistency guard + typed session cache for `Manifest`, `IndexMetadata`, `Transaction`, `DeletionFile`. | Keep `TaggedManifest` crate-private; extend `DSMetadataCache` with typed keys for `ManifestHeader` and bounded fragment-catalog pages (honoring `cold_open_tests.rs` `clear_epoch()` and `if_match` ETag invariants!). | Do not expose `TaggedManifest` publicly; do not bypass `DSMetadataCache` with ad-hoc per-operator `HashMap<u32, Fragment>` caches. |
| **`AdmittedIndexSection`** (`rust/lance-table-runtime/src/manifest/admitted_index_section.rs:105`) | Budgeted raw index-section reader (1 consumer: `lance/src/index/scalar.rs:1447,1488`). | Keep `AdmittedIndexSection` for budgeted index-section slicing, but **replace `read_admitted_manifest`'s hand-rolled protobuf tag skipper** with `ManifestHeader` + `SnapshotSummary` (`deleted_fragment_bitmap.is_empty() && overlaid_fragment_bitmap.is_empty()`), lifting the tag-22 rejection (`L65-69`) cleanly! | Stop maintaining a bespoke FTS-only protobuf manifest parser separate from the standard manifest header reader. |

### Sealing `pub manifest: Arc<Manifest>` and Direct Field Access on `Dataset`

Today, **`Dataset` (`rust/lance/src/dataset.rs:282`) and `Table` (`rust/lance-table-runtime/src/table.rs:49`) both expose `pub manifest: Arc<Manifest>`**, and `Dataset`'s rustdoc (`dataset.rs:276`) explicitly demonstrates `Arc::make_mut(&mut dataset.manifest)`. This single design choice causes four compounding problems:

1. **Silent state desynchronization (Upstream Bug 5)**: Direct replacement of `dataset.manifest` (done in production at `rust/lance/src/dataset/fragment.rs:636` and `rust/lance-table-runtime/src/blob/clone.rs:319`) leaves `TableState::fragment_bitmap` stale and forces `row_visibility_cache` (`table.rs:295-342`) to maintain a `Weak<Manifest>` + O(N) protobuf-hashing fallback.
2. **Broken `Dataset`/`Table` encapsulation**: Because `Dataset` preserves `pub manifest` and `pub refs` as direct struct fields, `Dataset` cannot simply wrap `Table`; instead it calls `Table::into_parts()` and embeds `table_state: TableState` separately, forcing `TableState` and `TableView` to be exported `#[doc(hidden)] pub` across crates.
3. **197 direct `Manifest.fragments` field accesses across 73 production files** (`00_callsite_census.md` §3.2): `lance` (82/39), `lance-table` (67/12), `lance-table-runtime` (42/18), `lance-jni` (2/2), `lance-namespace-impls` (2/1), `lance-tools` (2/1).
4. **Impossible lazy-loading boundary**: As long as external/internal callers can mutate or slice `dataset.manifest.fragments` directly, no invariant on `TableState`/`TableView` can guard unloaded fragments.

**Contract rule**: Deprecate direct field access to `Dataset::manifest`, `Table::manifest`, `TableState::fragment_bitmap`, and `Manifest::fragments`. Migrate the two production mutators (`fragment.rs:636` -> explicit `TableView` single-fragment physical reader helper; `blob/clone.rs:314-319` -> proper `Table` constructor that refreshes `TableState` and `metadata_cache` prefix), then seal the fields.

---

## 4. Challenging Unnecessary Abstractions, Duplicate APIs & Consumerless Interfaces

A core goal of this audit is **subtracting** dead weight and blocking premature over-abstraction, not adding layers.

### 4.1 Concrete Dead Code, Duplicate APIs & Consumerless Public Interfaces to Prune or Collapse

| Item & Exact Location | Evidence from Repo Audit | Recommendation |
|---|---|---|
| **`Manifest::fragments_by_offset_range` + eager `compute_fragment_offsets`** (`rust/lance-table/src/format/manifest.rs:97,150,224,260,357,681-701,1413`) | **0 production callers** across the entire repo (`rust/`, `python/`, `java/`, `lance-spark`). Yet `compute_fragment_offsets` allocates a `Vec<usize>` of length $N+1$ on **every single `Manifest` load, clone, and commit**, AND `fragments_by_offset_range` is broken on 0-row fragments (Upstream Bug 1) and goes stale on `pub fragments` mutation (`schema_evolution.rs:256`)! | **Deprecate & remove `fragment_offsets` field immediately.** If backward compatibility requires keeping the method signature temporarily, compute on demand (fixing Bug 1) — never eagerly on `Manifest` load. |
| **`Manifest::fragments_since`** (`rust/lance-table/src/format/manifest.rs:650-665`) | **0 production callers** across the entire repo; performs unindexed linear filter + full `Vec<Fragment>` clone. | **Deprecate / remove.** |
| **`Table::with_manifest_view`** (`rust/lance-table-runtime/src/table.rs:1342`, `#[doc(hidden)]`) | **Only 1 production caller** (`rust/lance-table-runtime/src/frag_reuse/history.rs:284`), trivially replaced by `base.view().with_manifest_view(...)`; `lance` already uses `TableView::with_manifest_view` (`table.rs:389`). | **Collapse onto `TableView::with_manifest_view` and remove**; also replace cleanup's `TableView::with_manifest_view` calls (`locations.rs:224`, `branches.rs:311`) with `TableStorage`. |
| **Deprecated `Manifest` config/metadata mutators** (`manifest.rs`: `update_config`, `delete_config_keys`, `replace_schema_metadata`, `replace_field_metadata`) | Already deprecated in favor of `Operation::UpdateConfig`. | **Remove** on next breaking minor. |
| **Triplicated delegators across `TableView` -> `Table` -> `Dataset`** (`table.rs:1268-1817` vs `dataset.rs`) | ~30 methods (`count_fragments`, `fragments`, `iter_fragments`, `get_fragments`, `get_fragment`, `fragment_bitmap`, `version`, `version_id`, `count_rows`, `count_deleted_rows`, `latest_version_id`, etc.) are wrapped 3 times, with subtle behavioral drift (e.g., `Dataset` has `get_fragment_metadata_from_ids` doing double-clones while `TableView::find_fragments` avoids clones; `Dataset::load_manifest` is `#[cfg(test)]` while `Table::load_manifest` is prod). | Keep the **canonical implementation on `TableView`**; expose `table_view()` internally and avoid inventing new methods on `Dataset` that bypass `TableView`. Once `pub manifest` is sealed, `Dataset` can embed `Table` directly instead of `Table::into_parts()` + `#[doc(hidden)] TableState`. |
| **Four redundant/split manifest identity mechanisms** | `TableState::snapshot_manifest: Weak<Manifest>` (`table.rs:103`), `TableState::tagged_manifest: Option<Arc<TaggedManifest>>` (`table.rs:106`), `TableState::manifest_location` (`table.rs:102`, dropped on `checkout_by_ref` via `&mut manifest_location.clone()` — Bug 2!), `Dataset::manifest` (`dataset.rs:282`), and `TableState::fragment_bitmap` (`table.rs:115`). | Fix Bug 2 (`&mut manifest_location`), seal `pub manifest` so `snapshot_manifest: Weak<Manifest>` can be deleted entirely, and replace the O(N) `row_visibility_cache` fragment-hashing fallback with `ManifestHeader::snapshot_digest`. |
| **Bespoke `read_admitted_manifest` wire parser** (`lance-table-runtime/src/manifest/admitted_index_section.rs:23-100`) | **1 production consumer** (`lance/src/index/scalar.rs:1447,1488`). Duplicates protobuf manifest parsing in `lance-table-runtime` instead of `lance-table`, and explicitly rejects tag 22 (`fragment_tree`). | Fold header skipping into `lance_table::io::manifest::read_manifest_header` + `SnapshotSummary`, keeping only `AdmittedIndexSection` for budgeted index-section slicing. |
| **Binding API drift & full-`Vec<Fragment>` leaks (`pylance`, `lance-jni`, `lance-spark`)** | (1) Java lacks O(1) `nativeVersionId()`, so `Dataset.version()` runs O(N) `Manifest::summary()`. (2) Java `17.0.0-beta.2` added 3 parallel stats APIs (`FragmentStatistics`, `FragmentPlanningStatistics`, `ColumnLayoutStatistics`) + `planSplits()` + `candidateFragmentIds()`, while `lance-spark` (`8.0.0-beta.9`) still calls `Dataset.getFragments()` on every query and `Dataset.getZonemapStats()` (causing silent data-loss Bug B1). (3) Python lacks `fragment_ids` on `scanner()` and `Optional` IDs on `transform_vectors()`, forcing O(N) PyO3 round-trips; Python `__getstate__` calls `serialized_manifest()` causing O(K·N) pickle amplification. (4) V1 `Operation::Merge` forces Python & Spark backfills to round-trip all $N$ untouched fragments across FFI. | Bind `nativeVersionId()` in Java; add `fragment_ids` to Python `scanner()` & `transform_vectors()`; remove eager `serialized_manifest()` from Python `__getstate__`; expose partial-fragment V2 `AddDataFile` / `Update` in Python & Java; upgrade `lance-spark` off `getFragments()` & `getZonemapStats()` onto `candidateFragmentIds()` + `planSplits()` + `getFragmentPlanningStatistics()`. |

### 4.2 Over-Abstractions We Explicitly REJECT

1. **NO premature public `trait FragmentStore` / `trait MetadataCatalog` in `lance-table`.**
   - Today there is **only one** concrete metadata backend in-tree (inline `pb::Manifest`), and `lance-table-runtime` is the **only** crate that performs runtime manifest I/O and caching. Introducing a public async trait with boxed streams in `lance-table` right now creates viral generics/dynamic-dispatch boilerplate across `lance-table`, `lance-index`, `pylance`, and `lance-jni` before a second engine exists.
   - Instead, keep the concrete internal enum `ManifestFragments` in `lance-table` and concrete methods on `TableView` / `TableState` / `TableStorage` in `lance-table-runtime`. When a second backend (e.g., Manifest LSM) actually lands, it plugs into one single match site inside `lance-table-runtime` without breaking a single caller.
2. **NO separate `MetadataClient` or `FragmentCatalog` wrapper struct parallel to `TableView` / `TableStorage`.**
   - `TableStorage` already owns `(object_store, base_path, base_paths, metadata_cache)`, `TableState` already owns session/location/budget/refs, and `TableView` already owns snapshot-scoped queries. Adding a fifth struct alongside `Table`/`TableState`/`TableView`/`TableStorage` would compound the existing triplication.
3. **NO `async` infection into pure format helpers in `lance-table`.**
   - Pure per-fragment operations (`Fragment::num_rows`, `overlay_exclusion_offsets`, `DataFile`, `IndexMetadata::effective_fragment_bitmap`, V2 `Action::apply` on already-fetched `WorkingFragments`) stay synchronous and pure in `lance-table`. All I/O & cache resolution stays in `lance-table-runtime`.

---

## 5. Crate Placement Verdict (`lance-table` vs `lance-table-runtime` vs `lance`)

### 5.1 Verified Dependency Graph Proof (`cargo +1.98.1 metadata --no-deps`)

From `notes/00_callsite_census.md` §1.2–1.3 (exact offline `cargo metadata` across all 31 root workspace packages + `python/Cargo.toml` + `java/lance-jni/Cargo.toml`):

```text
                    lance-core, lance-io, lance-file, lance-arrow, lance-select
                                             │
                                             ▼
                                        lance-table
                    ┌────────────────────────┼─────────────────────────┐
                    │                        │                         │
                    ▼                        ▼                         │
              lance-index           lance-table-runtime                │
         (0 Manifest.fragments      (SOLE normal dependent             │
           accesses anywhere!)            is `lance`!)                 │
                    │                        │                         │
                    └───────────┬────────────┘                         │
                                ▼                                      │
                              lance ◄──────────────────────────────────┘
        ┌───────────────┬───────┴────────┬──────────────────┐
        ▼               ▼                ▼                  ▼
  lance-tools   lance-namespace-impls  pylance          lance-jni
  (+lance-table)    (+lance-table)   (+lance-table)   (+lance-table)
```

**Three hard architectural facts proven by this graph:**
1. Neither `lance-table` nor `lance-table-runtime` depends on `lance`, `lance-index`, `lance-datafusion`, or `lance-datafusion-exec` (not even in `dev-dependencies`).
2. **`lance-table-runtime` has ONLY ONE direct dependent in the entire repository: `lance`.** Neither `lance-index`, `lance-tools`, `lance-namespace-impls`, `lance-namespace-datafusion`, `pylance`, nor `lance-jni` depends directly on `lance-table-runtime`.
3. **`lance-index` has ZERO production accesses to `Manifest` or `Manifest.fragments`.** It depends on `lance-table` solely for `IndexMetadata`, `IndexFile`, `FragDigest`, `SelfDescribingFileReader`, `ManifestDescribing`, and `system_index::frag_reuse`.

### 5.2 Defensible Split of Responsibilities Across the Three Crates

| Crate | What BELONGS Here | What MUST NOT Live Here | Why This Boundary Is Optimal |
|---|---|---|---|
| **`lance-table`** *(Pure format, wire codecs, delta & transaction math)* | • `pb::Manifest` (`fragment_tree = 22`), `ManifestHeader`, `SnapshotSummary`, sealed `ManifestFragments` enum<br>• `Fragment`, `DataFile`, `DeletionFile`, `DataOverlayFile`, `IndexMetadata`, `FragmentProjection`, `FragmentStreamOptions`, `FragmentRowSlice`, `FragmentRowIdSource`<br>• Low-level stateless I/O codecs: `read_manifest_header`, `read_manifest_index_section`, `read_manifest_suffix`, `CommitHandler` trait, future fragment-tree node/key/root wire codecs<br>• Pure V2 `Action`, `WorkingManifest`, `WorkingFragments`, `FragmentDelta`, `Footprint`/`Window`, `apply_feature_flags` (delta-aware), `retain_relevant_indices` (delta-aware), `storage_contract` (delta-aware) | • `DSMetadataCache`, `TableSession`, `PayloadReadBudget`, `Refs`, multi-base `TableStorage` resolution<br>• Stateful fragment-tree traversal/caching<br>• `DataFusion` or index algorithms | Keeps `lance-table` lean and cache-free for all 7 of its direct downstream dependents (`lance-index`, `lance-table-runtime`, `lance`, `lance-tools`, `lance-namespace-impls`, `pylance`, `lance-jni`) while giving every crate shared wire types, projection enums, and `FragmentDelta`. |
| **`lance-table-runtime`** *(Stateful I/O, caching, fragment resolution & commit runtime)* | • **Stateful fragment resolution (Ops 1–6)** on `TableStorage`, `TableState`, and `TableView` backed by `ObjectStore` + `DSMetadataCache` + `PayloadReadBudget`<br>• `Table`, `TableBuilder`, `TableSession`, `Refs`, `TaggedManifest`, `AdmittedIndexSection`<br>• Commit/conflict runtime (`CommitBuilder`, `TransactionRebase`, `RowHistory` via Op 3, `commit/lineage.rs`, `commit/detached.rs`, `commit/index.rs`)<br>• Single-fragment & row-level I/O (`FragmentReader`, `FileFragment`, `Take`, `RowOffsetLookup`, `RowId` span resolver, `blob`, `overlay`, `optimize` core planning/execution) | • DataFusion logical/physical plans (`Scanner`, `FilteredReadExec`, `CountPushdown`)<br>• Scalar/vector/FTS index training & query execution (`lance-index`)<br>• Arrow UDF schema evolution | Every stateful consumer (`Table`, `CommitBuilder`, `TransactionRebase`, `FragmentReader`, `Take`, `optimize`, and `Dataset` via `TableView`) shares **one** cached, budget-enforced, cold-open-verified fragment resolver — **without** pulling `DataFusion` or `lance-index`, and with zero impact on `lance-index` / `pylance` / `lance-jni` dependency trees! |
| **`lance`** *(Query, index, maintenance & staged orchestration facade)* | • `Dataset` public API delegating to `TableView` / `Table`<br>• `Scanner`, DataFusion exec nodes (`FilteredReadExec`, `LanceScanExec`, `TakeExec`, `CountPushdown`, `MapIndexExec`, `pagination_exec`, `IndexJoin`)<br>• Index lifecycle, prefilter, visibility, provenance, stats, optimize (`src/index/*`)<br>• Cleanup, delta, schema evolution, statistics, `tracked_files`, MemWAL, staged orchestration (`StagedTransaction`, `StagedUpdateBuilder`) | • Direct `manifest.fragments` slicing or `table_state.fragment_bitmap` field reads<br>• Raw protobuf manifest wire parsing<br>• Ad-hoc `HashMap<u32, Fragment>` full-table caches inside query operators | Turns `lance` into a pure consumer of `TableView` Ops 1–7, shrinking the 175 `lance` `.fragments`/`.fragments()` hits across 71 files to zero direct field dependencies. |

---

## 6. Separating Staged Transaction Semantics From Physical Metadata Organization

Synthesizing `notes/02_transactions_staged.md` §5, staged transactions have **zero inherent dependence** on how committed fragments are physically laid out.

### 6.1 Clean Boundary: Logical Staging vs. Physical Metadata Storage

| Responsibility | Logical Staged Layer (`StagedChanges`, `WorkingFragments`, `staged.rs`, `staged/update.rs`, `detached.rs`, `conflict_resolver/staged_update.rs`) | Physical Metadata Layer (`ManifestFragments`, `TableStorage`, `TableState`, `TableView`, `publish_manifest`) |
|---|---|---|
| **Owns** | 1. Pinned `base_version` + ordered `Vec<UserStep>` V2 action log (`Ref::Local` / `Ref::Committed`)<br>2. In-memory CoW overlay (`WorkingFragments`: `patched: BTreeMap<u64, Option<Arc<Fragment>>>`, `dropped_fields`, `local_frags`)<br>3. Provisional (`>= base.next_row_id`) vs. committed (`< base.next_row_id`) row-lineage partitioning<br>4. Uncommitted physical file tracking (`CommitArtifacts`) & rollback-on-drop<br>5. Step-level conflict `Footprint`s & detached version masking (`DETACHED_VERSION_MASK`) | 1. Persistent snapshot storage of base fragments (inline protobuf today; external tree/catalog tomorrow)<br>2. Serving Ops 1–6 against immutable committed snapshots<br>3. Applying a `FragmentDelta` (Op 7) to produce the next committed or detached physical snapshot (`O(K)` seal, flags, index maintenance, and persistence) |
| **Must NEVER Know** | Whether committed base fragments live inline in `pb::Manifest`, in a Fragment Tree, or in an LSM; byte layout or caching of base fragments. | Multi-step rollback semantics, `Ref::Local` tokens, provisional row IDs, or uncommitted step logs. |

### 6.2 Eliminating the 6 Accidental Coupling Points in Staged Transactions

1. **`StagedChanges::built_manifest()` (`staged.rs:97-104`) & `Dataset::with_staged_manifest()` (`lance/src/dataset/staged.rs:175-205`)** -> Replace with **`TableView::with_working_overlay(&WorkingFragments)` (Op 7)**. Point lookups check `WorkingFragments::patched` first, then fall through to `TableView::load_fragment` (Op 2); scans stream `TableView::stream_fragments` (Op 6) merged/filtered with `WorkingFragments` and masked by `dropped_fields` — **zero cloning of untouched base fragments**.
2. **`build_update_passes()` (`lance/src/dataset/staged/update.rs:223-289`)** -> Inspect only `local_ids` ($O(K_{\text{local}})$) to separate `local_committed_ids` from `uncommitted_local_ids`; pass `exclude_ids: Some(uncommitted_local_ids)` to `Scanner` / `FragmentStreamOptions` (Op 6) for Pass 1 instead of cloning all $N - K_{\text{local}}$ committed fragments into an allowlist!
3. **`StagedChanges::resolve_created_at_versions()` (`staged.rs:141-152`)** -> Require staging writers to carry `created_at_version_meta` (as `UpdateJob::execute_uncommitted` already does with `carry_created_at = true`) or resolve touched rows via Op 5 (`find_fragments_for_row_ids`) instead of `working.live_fragments()`.
4. **`RowHistory` (`conflict_resolver/staged_update.rs:231,313`)** -> Route `(version, fragment_id)` lookups through **`TableState::load_fragments_at` (Op 3)** instead of checking out full historical `Table` snapshots.
5. **`commit_detached_transaction` (`commit/detached.rs:95-210`)** -> Commit via **`FragmentDelta` (Op 7)** over `base_version` rather than materializing and rewriting all $N$ fragments.
6. **`staged_v0.rs:268-273, 726-731`** -> Query `load_fragments(candidate_ids, FragmentProjection::Header)` (Op 2) to detect `num_rows() == Some(0)` only on candidate provenance IDs instead of scanning all $N$ fragments for `empty_live`.

---

## 7. Unloaded-Metadata Safety Contract & Cold-Open Invariants

### 7.1 Eliminating the Empty-`Vec` Silent-Corruption Footgun

`protos/table.proto:48-51, 146-147` already reserves `FragmentTreeMetadata fragment_tree = 22` with feature flag bit `1 << 12` (*"Tree tables set this, leave fragments empty, and set bit 12 on both flag fields"*). Our audit proves that **allowing `Manifest.fragments` to be an accessible empty `Arc<Vec<Fragment>>` when fragments are external/unloaded is catastrophically unsafe**:

- **Reads silently return 0 rows / wrong bounds**: `FilteredReadExec::statistics_from_inputs` reports `Precision::Exact(0)` (DataFusion prunes joins/aggregates to empty); `Scanner::create_knn_plan` returns `EmptyExec`; `plan_metadata_scan_range` truncates to `0..0`; `RowStreamRead` / `MapIndexExec` / `IndexJoin` / `PrefilterUnionExec` silently drop every matched row; `overlaid_fragments` returns empty, serving stale index values.
- **Commits & GC silently destroy data**: `manifest_build.rs` overwrites the table with only newly added fragments; `apply_feature_flags` resets `FLAG_DELETION_FILES` and `FLAG_UNSTABLE_DATA_OVERLAY_FILES` to `0` (exposing deleted/stale rows!); `retain_relevant_indices` wipes all user indices; `Window::changed` compares `None == None` and misses all rebase conflicts; `cleanup/inspection.rs`, `cleanup/branches.rs`, and `cleanup/managed_blobs.rs` fail to record live files and **delete live table data**.
- **Cache poisoning**: `TableState::row_visibility_cache` hashes `manifest.fragments == []` to the same digest for distinct snapshots.

**Mandatory Type-Level Safety Contract (`lance-table`):**
1. Replace `pub fragments: Arc<Vec<Fragment>>` on `Manifest` with a private/sealed enum:
   ```rust
   pub enum ManifestFragments {
       Inline(Arc<Vec<Fragment>>),
       External(FragmentCatalogRef), // opaque locator + summary; NEVER masquerades as vec![]
   }
   ```
2. Any legacy synchronous accessor (`Manifest::inline_fragments(&self) -> Result<&Arc<Vec<Fragment>>>`) MUST return `Err(Error::NotSupported(...))` on `ManifestFragments::External`, **never** an empty slice.
3. No caller in `lance`, `lance-table-runtime`, `pylance`, `lance-jni`, `lance-tools`, or `lance-namespace-impls` may interpret `Inline([])` as anything other than a genuinely 0-fragment snapshot.
4. `WorkingFragments` holds an explicit base backing (`Inline(Arc<Vec<Fragment>>)` vs external resolver handle) so `WorkingManifest` never mistakes unloaded base fragments for deleted/non-existent IDs.

### 7.2 Preserving `cold_open_tests.rs` & `PayloadReadBudget` Invariants

Every operation in this contract MUST preserve the existing I/O invariants verified in `rust/lance-table-runtime/src/cold_open_tests.rs`:
1. **Explicit-version cold open (private session)**: **0 `HEAD`s, 1 suffix `GET`**, **0 external fragment fetches** — `ManifestHeader`, `SnapshotSummary`, and any `FragmentCatalogRef` root pointer MUST reside inside the manifest tail so cold open, `version_id()`, `schema()`, and `summary()` finish in 1 RTT.
2. **Warm reopen**: **1 `HEAD`, 0 `GET`s, 0 body bytes** (ETag cache hit in `DSMetadataCache`, requiring Bug 2 fixed so `checkout_by_ref` retains `e_tag` and `size`).
3. **`latest_version_id()`**: **0 manifest `GET`s, 0 manifest bytes**.
4. **Generation-pinned deferred reads**: Every deferred fragment or index-section fetch MUST carry content-addressed keys or `if_match` ETag checks (failing with `Error::RefConflict` on concurrent replacement), respect `PayloadReadBudget`, and honor `DSMetadataCache::clear_epoch()` invalidation.
5. **External manifest size verification**: Finalized external manifests keep **0 `HEAD`s, 1 suffix `GET`**, returning `Error::CorruptFile` on size mismatch.
