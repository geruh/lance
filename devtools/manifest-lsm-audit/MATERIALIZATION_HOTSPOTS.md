# Upstream Lance Metadata Materialization Hotspots

**Audited Repositories (Read-Only):**
- `lance` @ `8a258ddbc05a4945ca83a018f7062a1143c7b1f0` (`17.0.0-beta.2`)
- `lance-spark` @ `1caacd2a8b7cbad84cc770facc5818f136dbda22` (pinned to `lance.version = 8.0.0-beta.9`)
- `lance-trino`: not present locally (shared `org.lance` JNI contract surface covered via `java/lance-jni` & `AsyncScanner`).

**Notation:**
- $N$ = total live fragments in the current snapshot
- $F$ = data files / overlays per fragment
- $V$ = historical manifest versions inspected
- $K$ = target / modified / matched fragment IDs in a point or incremental operation ($K \ll N$)
- $I$ = committed indices; $S$ = index segments (deltas)
- $R$ = requested rows / IDs / offsets; $W$ = distributed worker ranks

---

## 1. Reproducible Census Baseline & Cold-Open Contracts

### 1.1 Programmatic Callsite Census (`notes/00_callsite_census.md`)

Static census across all production source files in `lance @ 8a258ddbc` and `lance-spark @ 1caacd2a8` (excluding `#[cfg(test)]`, `tests/`, `benches/`, `examples/`):

| Metric | Production Hits | Distinct Files | Significance |
|---|---:|---:|---|
| Total Rust prod metadata pattern hits (vs. 5,064 test hits) | 1,385 | — | High coupling concentrated in `lance`, `lance-table`, `lance-table-runtime` |
| **Cat A** — Direct `Manifest.fragments` field accesses | **197** | **73** | Hardwired to eager in-memory `Arc<Vec<Fragment>>` |
| **Cat B** — Thin `.fragments()` getter calls | **108** | **46** | Direct slice borrow `&[Fragment]` assuming full materialization |
| **Cat A ∪ Cat B** (direct + thin-getter `Manifest.fragments`) | **305** | **109** | `lance`: 175/71 · `lance-table`: 67/12 · `lance-table-runtime`: 57/22 · `lance-jni`: 2/2 · `lance-namespace-impls`: 2/1 · `lance-tools`: 2/1 · `pylance`: 0 · `lance-index`: 0 |
| `get_fragments(` (clones `Vec<FileFragment>` = $N \times (\text{Arc} + \text{Fragment})$) | 35 | — | Gratuitous full-table cloning across Rust prod callers |
| `get_fragment(` (point lookup by ID) | 36 | — | Mostly clean, except JNI double-clone / NPE / sign-extension hazards |
| `fragments_iter(` (streaming fragment cursor) | **0** | **0** | Zero production adoption of streaming enumeration |
| `ManifestSummary` references | **5** | **1** | Confined entirely to `lance-table/src/format/manifest.rs`; computed on-the-fly in $O(N)$ |
| Python prod `get_fragments(` / `FragmentMetadata` | 11 / 72 | — | Pickling & PyTorch sampler round-trips dominate |
| Java prod `Dataset.getFragments` / `FragmentMetadata` | 1 / 124 | — | Multi-stage JNI serialization explosion |
| `lance-spark` prod `Dataset.getFragments` / `FragmentMetadata` | 6 / 70 | — | 5 Java + 1 Scala (`AddIndexExec.scala:97`); fires on **every** Spark query |

### 1.2 Existing Cold-Open & Read-Budget Contracts

Upstream `lance` already codifies strict I/O invariants on the manifest path, which lazy/externalized fragment metadata must preserve and extend:

- **Cold-open I/O budget** (`rust/lance-table-runtime/src/cold_open_tests.rs`):
  - Explicit cold open (`read_manifest_bytes` suffix read): **0 `HEAD`, 1 suffix `GET`**.
  - Warm reopen (`Table::checkout_latest` / cached ETag): **1 `HEAD`, 0 `GET`**.
  - `latest_version_id()` (version discovery without manifest payload): **0 `GET`**.
  - Shared metadata cache open: uses `HEAD` to validate ETag before serving cached manifest.
- **Byte-level read budget** (`rust/lance-table-runtime/src/read_budget.rs`): `PayloadReadBudget` tracks/bounds manifest bytes read from object storage.
- **Selective wire-tag prototype** (`rust/lance-table-runtime/src/manifest/admitted_index_section.rs:65-69`): `read_admitted_manifest` already hand-skips protobuf tag `2` (`fragments`) for 1 caller (`lance/src/index/scalar.rs:1447,1488`), **but explicitly hard-rejects tag `22` (`fragment_tree`)** and does not serve general header-only reads (`versions()`, tags, branches, cleanup).

---

## 2. Executive Summary — Ranked Hotspot Inventory

**Total Consolidated Hotspots: 27** (**10 Tier 1 Critical**, **10 Tier 2 High**, **7 Tier 3 Medium**).

| ID | Tier | Subsystem | Hotspot Title | Worst-Case Complexity | Unloaded Failure Mode |
|---|---|---|---|---|---|
| `T1-01` | **Tier 1** | Core (`lance-table`) | Dead `compute_fragment_offsets` on every Manifest open/commit (0 prod callers) | $O(N)$ CPU + $O(N)$ alloc on every open/commit | Silent wrong offsets / stale cache |
| `T1-02` | **Tier 1** | Core (`lance-table-runtime`) | Per-open `check_manifest_storage_version` + eager `TableState::fragment_bitmap` rebuilds | $O(N \cdot F)$ scan + $O(N)$ bitmap on every open/view | Silent storage-check skip + empty `fragment_bitmap` -> broken queries/indices |
| `T1-03` | **Tier 1** | Core (`lance-table-runtime`) | `row_visibility_cache` full-manifest protobuf re-encode + Blake3 hash (worsened by dropped `e_tag`) | $O(N \cdot F)$ encode + hash per visibility lookup | Silent cache collision across distinct versions with empty `fragments` |
| `T1-04` | **Tier 1** | Scanner / Exec (`lance`) | `FilteredReadExec::get_or_create_plan_impl` eager all-$N$ clone & all-$N$ DV await | $O(N)$ clones + $O(N)$ DV I/O before row 1 | Silent 0 rows returned |
| `T1-05` | **Tier 1** | Index / Query (`lance`) | `DatasetPreFilter` per-query `HashMap<u32, &Fragment>` + `get_fragments()` clones | $O(N)$ map + $O(N)$ `FileFragment` clones per query | Silent missed deletions -> **resurrects deleted rows** |
| `T1-06` | **Tier 1** | Query / Index (`lance`) | Per-query `overlaid_fragments` & deletion-file scans across 9+ hot query sites | $O(N)$ to $O(F \cdot S \cdot N)$ per query | Silent stale pre-overlay values & missed deletions |
| `T1-07` | **Tier 1** | RowIDs / Take (`lance`, `lance-table-runtime`) | Whole-table `RowIdIndex` / `RowIdSequence` builds for point/small takes + uncached validation | $O(N)$ I/O + $O(\text{total\_rows})$ index build for $R \ge 2$ IDs | Silent 0 rows / dropped IDs / empty take |
| `T1-08` | **Tier 1** | Commits (`lance-table-runtime`, `lance-table`) | Per-commit $>15\times$ full-$N$ fan-out + V2 `WorkingManifest::finish` breaking `encoded_fragments` reuse | $>15 \times O(N)$ scans + full protobuf re-encode per commit | **Catastrophic data wipe**, cleared feature flags, dropped indices |
| `T1-09` | **Tier 1** | Java JNI & `lance-spark` | `Dataset.getFragments()` double-clone + JSON explosion & `Dataset.version()` $O(N)$ summary on every Spark plan | $O(N \cdot F)$ JNI objects + $3.5\times$ JSON bloat per query | Silent dropped Spark splits -> incomplete query results; `COUNT(*) == 0` |
| `T1-10` | **Tier 1** | Python (`pylance`) | `LanceDataset.__getstate__` / `LanceFragment.__reduce__` manifest pickling + PyTorch sampler round-trips | $O(K \cdot N)$ pickle bytes; $O(W \cdot N)$ PyO3 allocs | Truncated serialized snapshot / empty fragments on workers |
| `T2-01` | **Tier 2** | Scanner / Pagination (`lance`) | Keyset pagination rescans all $N$ fragments per page | $\Theta(N^2)$ across full pagination traversal | Silent premature EOF / skipped pages |
| `T2-02` | **Tier 2** | Take / Offsets (`lance-table-runtime`, `lance`) | Row-offset $O(N)$ linear walks & size-$N$ `HashMap` materializations | $O(N)$ per `take` / scan / read-context | Silent empty take / out-of-bounds offset error |
| `T2-03` | **Tier 2** | Conflict Resolution (`lance-table-runtime`) | Rebase $O(N \cdot K)$ nested loops + full-$N$ diff & known-ID scans | $O(N \cdot K)$ CPU + $O(N)$ map per concurrent commit | **Silent missed write-write conflicts** -> lost updates / corrupted commit |
| `T2-04` | **Tier 2** | FRI (`lance-table-runtime`, `lance`) | Fragment Reuse Index quadratic validation & $2\times O(N)$ rewrite maps | $O(K \cdot N)$ validation + $O(N)$ maps/bitmaps | Silent missed stale remaps / corrupt FRI history |
| `T2-05` | **Tier 2** | Index Stats / Load (`lance`) | `describe_indices` $O(I \cdot N)$ + `indexed_fragments` $O(S \cdot N)$ & vector dedup scans | $O(I \cdot N)$ and $O(S \cdot N)$ per stats/load call | Silent 0% coverage / wrong `rows_indexed` / skipped unindexed tail |
| `T2-06` | **Tier 2** | Index Optimize / Provenance (`lance`, `lance-table-runtime`) | `pack_split_index`, `append`, `remapping`, `provenance` & `commit/index` full-table / history scans | $O(V \cdot N)$ manifest loads + $O(S \cdot N)$ scans | Silent missed stale segments / corrupted coverage / skipped index optimize |
| `T2-07` | **Tier 2** | History / Cleanup (`lance-table-runtime`, `lance`) | Full-manifest decodes for version history, tags, branches, transactions & cleanup | $O(V \cdot N)$ protobuf decodes | **Catastrophic GC deletion of live data/index/blob files** |
| `T2-08` | **Tier 2** | Cleanup / Delta / Debug (`lance`, `pylance`) | `.version().version` & `Manifest::summary()` hidden $O(N)$ traps | $O(N)$ per call (up to $O(V \cdot N)$ in loops) | Silent 0-row / 0-fragment summary reports |
| `T2-09` | **Tier 2** | `lance-spark` Backfills & Executor Scan | `UpdateColumnsBackfill` (buggy!) & `AddColumnsBackfill` double JNI crossing + per-fragment dataset reopens | $2\times O(N)$ JNI crossings + $O(M)$ manifest opens/task | **Permanent data loss** on `Merge`; false conflicts & index invalidation on `Update` |
| `T2-10` | **Tier 2** | Namespace (`lance-namespace-impls`) | `DirectoryNamespace::get_table_stats` $O(N)$ clone + unbounded `try_join_all` | $O(N)$ clones + $N$ simultaneous object-store I/Os | Silent 0 rows / 0 fragments stats |
| `T3-01` | **Tier 3** | Query / Read / Retrieval (`lance`) | Gratuitous `get_fragments()` & full-table `HashMap` clones in 9 read/exec operators | $O(N)$ clones/maps for $K \ll N$ matched fragments | Silent 0 rows / wrong counts / dropped filtered matches |
| `T3-02` | **Tier 3** | Compaction / Schema / Blobs (`lance`, `lance-table-runtime`) | Full-table clones in `plan_explicit_groups`, `schema_evolution` (`AllNulls`), `dataset.rs` helpers & $O(F^2)$ `blob/clone` | $O(N)$ clones; $O(F^2)$ blob file replacement | Silent skipped compaction / unmigrated schema / orphaned blobs |
| `T3-03` | **Tier 3** | Write / Merge-Insert (`lance`, `lance-table-runtime`) | `merge_insert`, `column_rewrites`, `write/deletions` & `merge_join` full-$N$ scans despite known $K$ IDs | $O(N)$ scans/maps per write/delete batch | Silent dropped deletions (`write/deletions`) or `Error::Internal` (`column_rewrites`) |
| `T3-04` | **Tier 3** | Staged Transactions (`lance-table-runtime`, `lance`) | `StagedChanges`, `build_update_passes`, `same_read_snapshot` & `staged_v0` eager $O(N)$ clones | $O(N)$ clones per staged pass/rebase | Silent wiped staged fragments / skipped update passes |
| `T3-05` | **Tier 3** | Python (`pylance`) | Filtered `get_fragments(filter=...)` $O(N)$ scan + `fragments_of_row_ids` & `transform_vectors` round-trips | $O(N)$ scan/clones for $K$ filtered IDs | Silent empty fragment list / missed row-ID owners |
| `T3-06` | **Tier 3** | `lance-spark` Compaction | `OptimizeExec` JNI -> Java Serialization -> Base64 -> JNI round-trip of `FragmentMetadata` | $O(N \cdot F)$ serialized bytes across Spark driver/executors | Depends on core `plan_compaction` |
| `T3-07` | **Tier 3** | CLI (`lance-tools`) | Duplicate `iter_fragments()` pass in `repair_manifest` | $2 \times O(N)$ scans | Silent failure to detect/remove damaged fragments |

---

## 3. Tier 1 — Critical Hotspots (Every Open, Query, Commit & Spark Plan)

### `T1-01`: Dead $O(N)$ `compute_fragment_offsets` on Every Manifest Parse, Construct & Commit
- **Exact locations:**
  - `rust/lance-table/src/format/manifest.rs:150` (`compute_fragment_offsets`)
  - `rust/lance-table/src/format/manifest.rs:224` (`Manifest::new`)
  - `rust/lance-table/src/format/manifest.rs:260` (`Manifest::new_from_previous`)
  - `rust/lance-table/src/format/manifest.rs:357` (`Manifest::clone`)
  - `rust/lance-table/src/format/manifest.rs:1408-1413` (`TryFrom<pb::Manifest>`)
  - `rust/lance-table/src/format/manifest.rs:681` (sole consumer: `Manifest::fragments_by_offset_range`)
- **Call chain:** Every `read_manifest` / `Manifest::try_from` (every dataset open, checkout, version history read) and every `Manifest::new*` (every commit) -> `compute_fragment_offsets(&fragments)`.
- **Current complexity & memory/I/O cost:** $O(N)$ CPU + heap allocation of `Vec<usize>` of length $N+1$ ($8(N+1)$ bytes) on **every single manifest decode and construction**. At $N = 100{,}000$, every open/commit allocates ~800 KB and walks all $N$ fragments solely to populate a field with **zero production callers** (`00_callsite_census.md`: 0 prod callers of `fragments_by_offset_range`).
- **Why complete materialization is unnecessary:** `fragments_by_offset_range` has zero production callers, is already buggy on deletions/legacy `physical_rows: None`, and silently desyncs whenever `manifest.fragments` is mutated (`Arc::make_mut`).
- **Unloaded-metadata failure mode:** Silent corruption — `fragment_offsets` holds `[0]` for unloaded fragments (or stale offsets after mutation), causing `fragments_by_offset_range` to silently return empty/wrong slices.
- **Exact minimal fix:** Delete `fragment_offsets` from `Manifest` (and remove `compute_fragment_offsets` from all 4 constructors / `TryFrom`), computing prefix sums lazily only if `fragments_by_offset_range` is retained for backwards compatibility (or replace with the row-offset lookup read-contract primitive).

---

### `T1-02`: Per-Open $O(N \cdot F)$ `check_manifest_storage_version` + Eager $O(N)$ `TableState::fragment_bitmap` Rebuilds
- **Exact locations:**
  - `rust/lance-table/src/format/storage_contract.rs:56-89` (`check_manifest_storage_version`)
  - `rust/lance-table-runtime/src/manifest.rs:926` (called during manifest load)
  - `rust/lance-table-runtime/src/builder.rs:630, 952` (called on open & checkout)
  - `rust/lance-table-runtime/src/table.rs:173, 265` (`TableState::new` / `with_manifest_view` eagerly building `fragment_bitmap: Arc<RoaringBitmap>` from `manifest.fragments`)
  - `rust/lance/src/dataset/cleanup/locations.rs:224` & `rust/lance/src/dataset/cleanup/branches.rs:311` (repeatedly calling `with_manifest_view` per historical manifest during cleanup!)
- **Call chain:** `Dataset::open` / `TableBuilder::load` / `checkout_version` -> `check_manifest_storage_version(manifest)` (nested loop over all $N$ fragments $\times$ all $F$ files) -> `TableState::new` (iterates all $N$ fragments to construct `RoaringBitmap`). Cleanup calls `with_manifest_view` per historical version $V$, multiplying bitmap rebuilds to $O(V \cdot N)$.
- **Current complexity & memory/I/O cost:** $O(N \cdot F)$ CPU scan + $O(N)$ `RoaringBitmap` construction on **every** dataset open, checkout, and view construction — even when the caller only checks `version_id()`, `schema()`, or reads 1 fragment. In cleanup, $O(V \cdot N)$ bitmap rebuilds that are immediately discarded.
- **Why complete materialization is unnecessary:** Storage-format version homogeneity is a snapshot-level invariant verifiable incrementally at commit time ($O(K)$) and stored in the manifest header (`data_storage_format`). `fragment_bitmap` is only needed by index coverage/visibility queries, never by `open()`, `schema()`, `count_fragments()`, point `take`, or `locations.rs` base-path resolution.
- **Unloaded-metadata failure mode:** **Silent wrong results** — if `manifest.fragments` is empty/unloaded, `check_manifest_storage_version` silently passes invalid legacy files, and `TableState::fragment_bitmap` is silently cached as an **empty `RoaringBitmap`**, causing `DatasetPreFilter`, `IndexVisibility`, and `unindexed_fragments` to treat all fragments as non-existent/deleted! (Note also existing upstream desync bug: mutating `Dataset.manifest` directly leaves `TableState.fragment_bitmap` stale.)
- **Exact minimal fix:**
  1. Skip per-open $O(N \cdot F)$ file-version re-validation on modern manifests whose header already records `data_storage_format` (validate only touched files at commit time in $O(K)$).
  2. Make `TableState::fragment_bitmap()` lazy (`OnceCell` / async contract method backed by tree metadata) instead of eager in `TableState::new` / `with_manifest_view`.
  3. Switch `cleanup/locations.rs:224` and `cleanup/branches.rs:311` to `TableStorage` (`lance-table-runtime/src/base.rs:36`) instead of `with_manifest_view`.

---

### `T1-03`: $O(N \cdot F)$ Full-Manifest Protobuf Re-Encode + Blake3 Hash in `TableState::row_visibility_cache`
- **Exact locations:**
  - `rust/lance-table-runtime/src/table.rs:337-342` (`TableState::row_visibility_cache` / `manifest_cache_fingerprint`)
  - `rust/lance-table-runtime/src/table.rs:499-507` (`checkout_by_ref` bug: passes `&mut manifest_location.clone()` so refreshed `e_tag` is silently dropped!)
- **Call chain:** Any query or take checking row visibility cache (`TableView::row_visibility_cache`) when `manifest_location.e_tag` is `None` (local filesystem, memory store, or **every** `checkout_by_ref` due to the L499-507 bug!) -> converts entire `Manifest` to `pb::Manifest` -> `encode_to_vec()` -> `blake3::hash(...)`.
- **Current complexity & memory/I/O cost:** $O(N \cdot F)$ CPU + multi-MB temporary `Vec<u8>` protobuf allocation (cloning every `Fragment`, `DataFile`, `DeletionFile`, `RowIdMeta`, `Overlay` into protobuf structs and serializing them) just to compute a 32-byte cache key!
- **Why complete materialization is unnecessary:** A snapshot identity fingerprint only needs `(base_uri, version, branch, tag, e_tag_or_manifest_digest)` recorded once at manifest-byte read time — never re-encoding the decoded `Manifest` struct!
- **Unloaded-metadata failure mode:** **Silent cache poisoning / stale deletions** — if two snapshots share the same header metadata with unloaded `fragments = []`, re-encoding `Manifest` produces identical hashes and serves wrong deletion/visibility bitmaps from cache.
- **Exact minimal fix:** Fix the 1-line `checkout_by_ref` bug (`table.rs:499-507`) to preserve `e_tag`, and cache the blake3 digest of the raw manifest header/bytes once at load time (`ManifestLocation` / `TableState`) instead of re-encoding `pb::Manifest`.

---

### `T1-04`: `FilteredReadExec::get_or_create_plan_impl` Eager All-$N$ Cloning & All-$N$ Deletion-Vector Awaiting
- **Exact locations:**
  - `rust/lance/src/io/exec/filtered_read.rs:3038-3081` (`FilteredReadExec::get_or_create_plan_impl`)
  - `rust/lance/src/io/exec/filtered_read.rs:1202-1231` (`plan_to_scoped_fragments`)
- **Call chain:** `Scanner::create_plan` -> `FilteredReadExec::execute` -> `get_or_create_plan_impl()` -> clones all $N$ `Arc<Fragment>` into `Vec<FileFragment>` -> awaits deletion vectors across all $N$ fragments -> plans -> drops `Vec<FileFragment>` -> `plan_to_scoped_fragments` rebuilds `FileFragment`s again!
- **Current complexity & memory/I/O cost:** $O(N)$ `Fragment` + `Arc<Dataset>` clones (twice!) AND $O(N)$ concurrent deletion-vector object-store reads **before emitting a single output row** — even for `SELECT ... LIMIT 10` or selective filter pushdowns that finish on fragment 0.
- **Why complete materialization is unnecessary:** Unordered/ordered filtered reads only need a streaming fragment cursor (Class 6) yielding batches of fragments on demand, fetching deletion vectors lazily per scheduled fragment (and only for fragments with `deletion_file.is_some()`).
- **Unloaded-metadata failure mode:** **Silent 0 rows returned** — `self.dataset.get_fragments()` returns `[]`, so the scan produces an empty `RecordBatchStream` with no error.
- **Exact minimal fix:** Replace eager `get_fragments()` + upfront DV await with the minimal read contract's `TableView::stream_fragments(FragmentStreamOptions)` (Class 6) + lazy per-fragment DV loading driven by the `FilteredReadExec` demand/readahead window (and skip DV I/O using `TableView::deleted_fragment_bitmap()`).

---

### `T1-05`: `DatasetPreFilter` Per-Query $O(N)$ `HashMap` Construction & `get_fragments()` Clones
- **Exact locations:**
  - `rust/lance/src/index/prefilter.rs:383-411` (`DatasetPreFilter::classify_deletion_and_ownership_state` — builds `HashMap<u32, &Fragment>` of all $N$ fragments!)
  - `rust/lance/src/index/prefilter.rs:456-474` (iterates all $N$ fragments to find unindexed fragments)
  - `rust/lance/src/index/prefilter.rs:496-500, 551-556` (`do_create_deletion_mask_row_id` / `do_create_deletion_mask` — calls `dataset.get_fragments()`, cloning all $N$ `FileFragment`s!)
- **Call chain:** Every vector search, FTS query, or scalar-indexed query -> `DatasetPreFilter::create` -> `wait_for_ready` -> builds full-$N$ `HashMap<u32, &Fragment>` + scans all $N$ fragments for deletions/unindexed status + clones all $N$ `FileFragment`s when any deletion exists.
- **Current complexity & memory/I/O cost:** $O(N)$ `HashMap` allocation & hashing + $O(N)$ `Fragment` cloning on **every indexed query**, even when the index covers 100% of fragments, only $K$ fragments have deletions, or a fragment-scoped query targets $K \ll N$ fragments.
- **Why complete materialization is unnecessary:**
  1. Checking which fragments are deleted or unindexed is pure `RoaringBitmap` algebra against snapshot-level `fragment_bitmap` and `deleted_fragment_bitmap` — zero fragment metadata loads!
  2. Loading deletion vectors only needs point/batch lookup (`TableView::load_fragments(ids, proj)`) for `deleted_fragment_bitmap ∩ candidate_fragments` ($K \ll N$).
- **Unloaded-metadata failure mode:** **CRITICAL — Silent resurrection of deleted rows!** If `manifest.fragments` is empty/unloaded, `DatasetPreFilter` sees 0 fragments with deletion files, constructs an empty deletion mask, and returns **deleted rows** from vector/FTS/scalar index results!
- **Exact minimal fix:** Persist `deleted_fragment_bitmap` in `SnapshotSummary`; compute `deleted_ids = candidate_bitmap & deleted_fragment_bitmap` and `unindexed_ids = fragment_bitmap - covered_bitmap` in $O(\text{bitmap})$ time; fetch only `deleted_ids` via `TableView::load_fragments` (or stream via `TableView::stream_fragments(FragmentStreamOptions { only_with_deletions: true, .. })` for unrestricted full-table masks).

---

### `T1-06`: Per-Query $O(N)$ and $O(F \cdot S \cdot N)$ `overlaid_fragments` & Deletion Scans Across 9+ Hot Sites
- **Exact locations:**
  - `rust/lance/src/index/fts_covering.rs:1017-1027` (**worst: $O(F \cdot S \cdot N)$** — scans all $N$ fragments *inside* segment/field loop!)
  - `rust/lance/src/index/visibility.rs:53, 118` (`IndexVisibility::from_dataset` — scans all $N$ fragments on every indexed query)
  - `rust/lance/src/index/scalar.rs:1468-1471` (`AdmittedFtsSnapshot::open` — scans all $N$ fragments after explicitly skipping tag 2!)
  - `rust/lance/src/dataset/fragment_pruning.rs:204` (scans all $N$ fragments for overlays during pruning)
  - `rust/lance/src/io/exec/ordered_index_scan.rs:691` (scans all $N$ fragments on ordered index scan)
  - `rust/lance/src/dataset/scanner/source.rs:1031` (scans all $N$ fragments for overlay/deletion presence)
  - `rust/lance/src/dataset/scanner/fts.rs:3135` & `rust/lance/src/dataset/scanner/minhash.rs:152` (scans all $N$ fragments on every FTS / MinHash query)
  - `rust/lance/src/dataset/statistics.rs:246` (scans all $N$ fragments without even checking `FLAG_UNSTABLE_DATA_OVERLAY_FILES`!)
- **Call chain:** Nearly every SQL/DataFusion/vector/FTS/MinHash scan and index-visibility check iterates `dataset.iter_fragments().filter(|f| !f.overlays.is_empty())` (or `deletion_file.is_some()`).
- **Current complexity & memory/I/O cost:** $O(N)$ per query on every single table — even though **>99% of tables have zero overlays** (`!manifest.has_feature_flag(FLAG_UNSTABLE_DATA_OVERLAY_FILES)`!). In `fts_covering.rs:1017-1027`, nested inside per-field / per-segment loops, cost escalates to **$O(F \cdot S \cdot N)$**.
- **Why complete materialization is unnecessary:**
  1. When `FLAG_UNSTABLE_DATA_OVERLAY_FILES` is unset (or `overlaid_fragment_bitmap` is empty), the answer is immediately empty in **$O(1)$** with zero fragment reads.
  2. When overlays exist, only `overlaid_fragment_bitmap` ($K \ll N$ fragments) needs point lookup.
- **Unloaded-metadata failure mode:** **Silent stale/corrupt query answers** — if `manifest.fragments` is empty/unloaded, `overlaid_fragments` returns empty, so index-covering scans return **pre-overlay stale column values** and ignore overlay overrides/deletions without error!
- **Exact minimal fix:** Immediate zero-risk fix: short-circuit on `!manifest.has_feature_flag(FLAG_UNSTABLE_DATA_OVERLAY_FILES)` at all 9 sites. Minimal read contract fix: store `overlaid_fragment_bitmap: RoaringBitmap` (and `deleted_fragment_bitmap`) in `SnapshotSummary` so all 9+ sites become $O(1)$ when empty and $O(K)$ point lookups when non-empty.

---

### `T1-07`: Whole-Table $O(N)$ `RowIdIndex` / `RowIdSequence` Builds for Point & Small-Batch Takes + Uncached Validation
- **Exact locations:**
  - `rust/lance-table-runtime/src/rowids.rs:298-397` (`load_row_id_sequences` / `get_row_id_index` — loads/decodes `RowIdSequence` across **all $N$ fragments**!)
  - `rust/lance-table-runtime/src/rowids/take.rs:323-336` (triggers full-table `get_row_id_index` whenever **`row_ids.len() >= 2`**!)
  - `rust/lance/src/dataset/rowids.rs:884` (`row_ids_to_row_addrs`)
  - `rust/lance/src/io/exec/take.rs:224` (`TakeExec`)
  - `rust/lance/src/io/exec/rowids.rs:187` (`AddRowAddrExec`)
  - `rust/lance/src/io/exec/fts/segments.rs:240` & `search_after.rs:287`
  - `rust/lance/src/io/exec/filtered_read.rs:861-890, 3443-3466` (`RowStreamRead` eagerly loads all-$N$ `RowIdIndex` / `RowIdSequence`)
  - `rust/lance/src/dataset/rowids/resolve.rs:264-267, 490` (uncached $O(N)$ validation loop over all fragments on every resolve call!)
- **Call chain:** `dataset.take_rows(&[id1, id2], proj)` (just **2 row IDs!**) -> `take_rows` -> `get_row_id_index()` -> `load_row_id_sequences(all N fragments)` -> reads external `RowIdMeta` files for up to $N$ fragments -> builds whole-table `RowIdIndex` over all rows in the dataset.
- **Current complexity & memory/I/O cost:** $O(N)$ fragment scans + up to $O(N)$ external `RowIdMeta` object-store GETs + $O(\text{total\_rows})$ memory to construct `RowIdIndex` for a 2-row lookup! Plus `resolve.rs:264-267,490` performs an uncached $O(N)$ scan over every fragment's `row_id_meta` even when `RowIdIndex` is already cached.
- **Why complete materialization is unnecessary:** Most fragments carry contiguous monotonic `RowIdSequence::Range` spans (or min/max row-ID bounds). Even a lightweight per-fragment `(min_row_id, max_row_id)` range index or fragment-tree key/summary prunes a 2-row `take_rows` to $O(R \log N)$ fragments instead of loading all $N$ sequences!
- **Unloaded-metadata failure mode:** **Silent 0 rows / dropped rows** — if `manifest.fragments` is empty/unloaded, `load_row_id_sequences` yields an empty `RowIdIndex`, so `take_rows` and `row_ids_to_row_addrs` silently return 0 rows (`None` for every requested ID) with no error!
- **Exact minimal fix:**
  1. Remove the uncached $O(N)$ loop in `resolve.rs:264-267,490` (use snapshot feature flag `FLAG_STABLE_ROW_IDS` / cached `RowIdIndex` state).
  2. Add the minimal read-contract primitive `TableView::find_fragments_for_row_ids(row_ids)` backed by per-fragment row-ID min/max span routing (loaded on demand for only the $O(R)$ candidate fragments), keeping whole-table `RowIdIndex` only for large full-table joins.

---

### `T1-08`: Per-Commit $>15\times$ Full-$N$ Fan-Out + V2 `WorkingManifest::finish` Breaking `encoded_fragments` Reuse
- **Exact locations:**
  - `rust/lance-table/src/transaction/action/apply.rs:840-1035, 2183-2203` (`WorkingManifest::finish` constructs a fresh `Vec<Fragment>` and calls `publish_manifest` with **`changed_fragment_ids: None`**, completely defeating `encoded_fragments` byte-range reuse!)
  - `rust/lance-table/src/transaction/action/apply/working_fragments.rs:172-254` (`into_manifest_fragments` materializes full $N$-element `Vec<Fragment>`)
  - `rust/lance-table-runtime/src/commit/migration.rs:48-130` (`migrate_manifest` — 2× full-$N$ scans)
  - `rust/lance-table/src/transaction/manifest_seal.rs:27-176` (`prepare_manifest_for_commit` — `normalize_fragments`, `check_row_lineage_carriers`, `check_required_fields_are_stored`, `validate_non_reusable_field_id_*` — 4+ full-$N$ scans)
  - `rust/lance-table-runtime/src/commit/publish.rs:480-640` (`publish_manifest` + `Manifest::summary` / encoding)
  - `rust/lance-table/src/feature_flags.rs:609-745` (`apply_feature_flags` — **6 separate full-$N$ scans** for deletion files, stable row IDs, base paths, overlays, lineage, etc.!) & `947-967` (`validate_data_overlay_files`)
  - `rust/lance-table/src/format/storage_contract.rs:18-120` (called **2× per commit** — $2 \times O(N \cdot F)$)
  - `rust/lance-table/src/format/manifest.rs:534-562, 612-646` (`update_max_fragment_id`, `update_max_field_id`)
  - `rust/lance-table/src/transaction/manifest_build.rs:1959-1984` (reserved-ID / index-overlap check + V1 full-$N$ clone even on metadata-only `UpdateConfig` / `CreateIndex` commits!)
  - `rust/lance-table/src/transaction/index_maintenance.rs:830` (`retain_relevant_indices` rebuilds full-$N$ `existing_fragments` bitmap)
- **Call chain:** Every single commit (including a 1-row `Append`, 1-row `Delete`, `CreateIndex`, or `UpdateConfig`) -> `apply_commit` -> `build_manifest` / `WorkingManifest::finish` -> `prepare_manifest_for_commit` -> `migrate_manifest` + `apply_feature_flags` (6×) + `storage_contract` (2×) + `update_max_*` (2×) + `retain_relevant_indices` + `compute_fragment_offsets` (`T1-01`) + full protobuf re-encode (because V2 passes `changed_fragment_ids: None`).
- **Current complexity & memory/I/O cost:** **$>15$ full passes over all $N$ fragments** (several $O(N \cdot F)$) + full $N$-fragment `Vec<Fragment>` clone + full $O(N \cdot F)$ protobuf serialization on **every single commit**, even when $K = 0$ (config/index commit) or $K = 1$ (single-fragment append/delete)!
- **Why complete materialization is unnecessary:** Every commit already knows the exact `FragmentDelta` (`added`, `updated`, `removed`, `dropped_fields`, `reset`) of size $K \ll N$. Validation, storage-contract checks, feature-flag refcounts, `max_fragment_id`/`max_field_id` watermarks, index bitmap trimming, and `encoded_fragments` reuse all depend **only on the $K$ changed fragments** (except `ResetTable`/`Overwrite`).
- **Unloaded-metadata failure mode:** **CATASTROPHIC DATA LOSS & CORRUPTION** — if `manifest.fragments` is empty/unloaded on commit:
  1. V1 `build_manifest` / V2 `WorkingFragments` commits a manifest containing **only the $K$ new fragments, permanently wiping all $N$ existing fragments**!
  2. `apply_feature_flags` clears `FLAG_DELETION_FILES`, `FLAG_UNSTABLE_DATA_OVERLAY_FILES`, `FLAG_STABLE_ROW_IDS`, `FLAG_BASE_PATHS`, corrupting reader compatibility!
  3. `retain_relevant_indices` sees an empty `existing_fragments` bitmap and **drops every index segment**!
  4. `update_max_fragment_id` resets `max_fragment_id` to `0`, causing **fragment ID collisions** on the next write!
- **Exact minimal fix:**
  1. Immediate inline-manifest win: propagate `changed_fragment_ids = Some(delta_ids)` out of `WorkingManifest::finish` (`action/apply.rs:2183-2203`) so V2 commits immediately unlock `encoded_fragments` byte-range reuse; skip full-$N$ cloning on metadata-only ops (`CreateIndex`, `UpdateConfig`, `UpdateMemWalState`).
  2. Minimal contract fix: thread `FragmentDelta` (`added`, `updated`, `removed`) through `prepare_manifest_for_commit`, `apply_feature_flags` (using snapshot refcounts/bitmaps), `storage_contract`, `retain_relevant_indices`, and `publish_manifest` so commit cost drops from $15 \times O(N)$ to $O(K)$.

---

### `T1-09`: Java JNI `Dataset.getFragments()` Serialization Explosion & `Dataset.version()` $O(N)$ Summary Driving Every Spark Plan
- **Exact locations:**
  - `java/lance-jni/src/blocking_dataset/read.rs:56-97` (`nativeGetVersion` -> O(N) `Dataset::version()`; `getFragmentsNative` -> **double clone** of all $N$ `Fragment`s!)
  - `java/lance-jni/src/fragment.rs:855-1017` (`export_vec` / `Fragment::into_java`: **duplicate `DataFile` export** [`self.files` + `referenced_lance_files()` at L962-968] + **`serde_json::to_string` of binary `RowIdMeta` & both `RowDatasetVersionMeta` at L936-958**, inflating inline byte arrays ~3.5× as JSON decimal arrays `[12,34,56,...]`!)
  - `java/src/main/java/org/lance/Dataset.java:1498-1514` (`Dataset.version()` calls `getVersion().getId()` — no `nativeVersionId()`!) & `L2187-2196` (`getFragments()` wraps all $N$ `FragmentMetadata` into Java `Fragment`s)
  - `repos/lance-spark` (`8.0.0-beta.9`):
    - `lance-spark-base_2.12/.../read/LanceSplit.java:91-102` (calls `dataset.getFragments()` + `dataset.getVersion().getId()` on **every single Spark scan**, even after `ZonemapFragmentPruner` pruned to 1 fragment!)
    - `lance-spark-base_2.12/.../read/LanceScanBuilder.java:332-347` (`pushOffset` calls `getFragments().stream().map(Fragment::getId).collect(toList()).size() == 1`!)
    - `lance-spark-base_2.12/.../join/FragmentAwareJoinUtils.java:193-197` (calls `getFragments()` just to extract `Fragment::getId`)
    - `lance-spark-base_2.12/.../datasources/v2/AddIndexExec.scala:97, 249` (calls `ds.getFragments` just for `int` IDs — even when `train=false` discards them — plus `dataset.version()`)
- **Call chain:** Every Spark SQL query (`LanceScanBuilder.build` -> `LanceSplit.planScan`) -> `Dataset.getFragments()` -> Rust `get_fragments()` (clone #1) -> `.map(|f| f.metadata().clone())` (clone #2) -> JNI allocates $N$ `FragmentMetadata`, $2 \cdot N \cdot F$ `DataFile` objects (each with `String`, `2x int[]`, 3 boxed numbers), $3 \cdot N$ JSON UTF-8 `String`s, and $N$ `Fragment` wrappers — ONLY to read `fragment.getId()` and `fragment.metadata().getNumRows()` and throw the entire object graph away! Followed immediately by `dataset.getVersion().getId()` scanning all $N$ fragments again in Rust `Manifest::summary()`, building a `TreeMap<String, String>`, and parsing RFC3339 timestamps!
- **Current complexity & memory/I/O cost:** $O(N \cdot F)$ double-cloned Rust allocations + $O(N \cdot F)$ JNI object allocations + ~3.5× JSON string inflation on **every Spark query, every `OFFSET`, every `CREATE INDEX`, and every `dataset.version()` call** (causes severe JVM GC pauses on tables with $10^4$–$10^5$ fragments).
- **Why complete materialization is unnecessary:**
  - `LanceSplit.planScan`, `FragmentAwareJoinUtils`, and `AddIndexExec` need only `(id, num_rows)` or `id` — **already solved in `lance 17.0.0-beta.2`** by primitive-array `Dataset.getFragmentStatistics()` (`Dataset.java:2227`) / `LanceScanner.planSplits()` (`LanceScanner.java:337`)!
  - `LanceScanBuilder.pushOffset` only needs `totalFragments == 1` (Class 1 summary).
  - `Dataset.version()` only needs `u64` version ID (`Dataset::version_id()`, O(1) in Rust).
- **Unloaded-metadata failure mode:** **Silent incomplete query results / wrong `COUNT(*)`** — unloaded fragments vanish from `LanceSplit.planScan` (silently dropping data from Spark queries), `pushOffset` misclassifies table size, `AddIndexExec` silently leaves unloaded fragments unindexed, and `ManifestSummary.fromMetadata` silently defaults missing `total_rows` to `0` (`ManifestSummary.java:91`), causing `SELECT COUNT(*)` to return `0`!
- **Exact minimal fix:**
  1. In `lance`: add `nativeVersionId()` to `Dataset.java` (routing to O(1) `Dataset::version_id()`); eliminate double-clone in `read.rs:90-95` (iterate `iter_fragments()` directly without `get_fragments()`).
  2. In `lance-spark` (upgrading to `17.0.0-beta.2+`): replace `dataset.getFragments()` in `LanceSplit.java:92`, `FragmentAwareJoinUtils.java:195`, and `AddIndexExec.scala:97` with `dataset.getFragmentStatistics()` / `LanceScanner.planSplits()`; replace `LanceScanBuilder.java:338` with `ManifestSummary.getTotalFragments() == 1`; replace `ZonemapFragmentPruner` with `Dataset.candidateFragmentIds(filter)`.

---

### `T1-10`: Python `LanceDataset.__getstate__()` / `LanceFragment.__reduce__()` $O(K \cdot N)$ Pickling & PyTorch Sampler Round-Trips
- **Exact locations:**
  - `python/python/lance/dataset.py:371-390` (`LanceDataset.__getstate__` calls `self._ds.serialized_manifest()`)
  - `python/python/lance/dataset.py:2125-2135` (`LanceDataset.get_fragment(id)` creates a fresh shallow copy `snapshot = copy.copy(self)` on every call!)
  - `python/python/lance/fragment.py:391-416` (`LanceFragment.__reduce__` pickles `(self._ds, self.fragment_id)`)
  - `python/src/dataset.rs:1377-1380` (`serialized_manifest` encodes the entire $N$-fragment `Manifest` protobuf)
  - `python/src/dataset.rs:1646-1655` (`scanner(fragments=...)` converts all $N$ Python `LanceFragment`s back to `Vec<Fragment>`)
  - `python/python/lance/torch/data.py` & `sampler.py:512-544, 589-596` (`FullScanSampler`, `ShardedFragmentSampler`)
  - `python/python/lance/_dataset/sharded_batch_iterator.py:114-124` (`_iter_over_fragments`)
- **Call chain:**
  - *Pickling:* Distributed frameworks (Ray / Dask / PyTorch DataLoader workers) call `ds.get_fragment(id)` for $K$ fragments and pickle them -> because `get_fragment` returns a new `copy.copy(self)` wrapper each time, Python `pickle` memoization is **defeated**, serializing the entire $N$-fragment manifest protobuf **$K$ separate times**!
  - *PyTorch samplers:* `FullScanSampler` calls `ds.get_fragments()` -> allocates $N$ Python `LanceFragment` objects -> immediately passes `fragments=list(fragments)` back into `ds.scanner(fragments=...)`! `ShardedFragmentSampler` / `ShardedBatchIterator` materialize all $N$ fragments on **every worker rank $W$** just to scan $N/W$ fragments.
- **Current complexity & memory/I/O cost:** **$O(K \cdot N \cdot F)$ serialized manifest bytes** during distributed fragment dispatch (e.g., 1,000 tasks $\times$ 5 MB manifest = **5 GB** of redundant pickle traffic!); **$O(W \cdot N)$ PyO3 object allocations** across $W$ PyTorch training ranks.
- **Why complete materialization is unnecessary:** Workers only need `(uri, version, storage_options, target_fragment_ids)` (hundreds of bytes) — not a full copy of the $N$-fragment manifest protobuf! PyTorch samplers only need fragment IDs (or `fragment_slices`) passed directly into Rust `scanner(fragment_ids=...)`.
- **Unloaded-metadata failure mode:** If `serialized_manifest()` encodes an unloaded `Manifest` (`fragments = []`), deserialized worker datasets silently open with 0 fragments (failing `get_fragment` or silently yielding 0 rows).
- **Exact minimal fix:**
  1. Stop `copy.copy(self)` inside `LanceDataset.get_fragment` (or memoize/omit `serialized_manifest` in `LanceFragment.__reduce__`, serializing `(uri, version, read_options, fragment_id)` by default with opt-in manifest inlining only for small/in-memory stores).
  2. Add `fragment_ids: Optional[Iterable[int]]` to Python `LanceDataset.scanner()` (mirroring Java `ScanOptions.fragmentIds`) and migrate `FullScanSampler` / `ShardedFragmentSampler` / `ShardedBatchIterator` to pass IDs instead of `LanceFragment` lists.

---

## 4. Tier 2 — High Hotspots (Pagination, Offsets, Rebase, FRI, Index Maintenance, History & Backfills)

### `T2-01`: Keyset Pagination $\Theta(N^2)$ Cumulative Fragment Scan Across Pages
- **Exact locations:**
  - `rust/lance/src/dataset/scanner/pagination_exec.rs:1944-2045`
  - `rust/lance/src/dataset/fragment_slice.rs:117-125`
- **Call chain:** Each page request in keyset/cursor pagination -> `pagination_exec.rs` -> iterates all $N$ fragments via `fragment_slice.rs` from fragment 0 to resolve cursor position and slice remaining fragments.
- **Current complexity & memory/I/O cost:** $O(N)$ per page $\implies$ **$\Theta(N^2)$ total fragment metadata work** when paginating sequentially through an $N$-fragment dataset (e.g., $10{,}000$ pages over $10{,}000$ fragments = $10^8$ fragment inspections).
- **Why complete materialization is unnecessary:** Once a cursor identifies `(last_fragment_id, last_row_offset)`, resuming the next page only requires an ordered fragment cursor starting at `fragment_id >= last_fragment_id` (Class 6 seekable stream) — never re-scanning earlier fragments $0 \dots k-1$.
- **Unloaded-metadata failure mode:** **Silent premature EOF / skipped pages** — unloaded fragments yield an empty slice, terminating pagination early with no error.
- **Exact minimal fix:** Seek directly via the minimal read contract's ordered streaming cursor `TableView::stream_fragments(FragmentStreamOptions { start: FragmentCursorStart::AfterFragmentId(last_fragment_id), .. })` (Class 6), stopping as soon as the page's row limit is satisfied.

---

### `T2-02`: Row-Offset $O(N)$ Linear Walks & Size-$N$ `HashMap` Materializations in `take` & Scan Planning
- **Exact locations:**
  - `rust/lance-table-runtime/src/take/offsets.rs:42-77, 150-160` (`row_offsets_to_row_addresses`, `chunk_offsets_by_fragment`)
  - `rust/lance-table-runtime/src/fragment/read_context.rs:345-392` (`ReadContext` builds full-$N$ `HashMap<u64, ...>` / scans all $N$ fragments)
  - `rust/lance/src/dataset/scanner/plan.rs:1085-1119` (linear walk over all $N$ fragments for offset/limit planning)
  - `rust/lance/src/io/exec/scan.rs:444-480` (builds `HashMap` / linear scan over all fragments)
- **Call chain:** `dataset.take(&[offset], proj)` / `dataset.take_blobs_by_indices` / `Scanner` with `OFFSET`/`LIMIT` -> linearly walks all $N$ fragments summing logical row counts (`physical_rows - deleted_rows`) and materializing size-$N$ fragment maps.
- **Current complexity & memory/I/O cost:** $O(N)$ CPU + $O(N)$ `HashMap` allocations on every offset-based `take` — even for taking **1 row** (`dataset.take(&[42], ...)`). For legacy manifests with `num_rows() == None`, triggers $O(N)$ storage metadata reads.
- **Why complete materialization is unnecessary:** Mapping $R$ logical row offsets to `(fragment_id, local_offset)` only requires cumulative row-count routing (Class 4 — e.g., $O(R \log N)$ binary search over tree-node subtree row-count aggregates), fetching fragment metadata only for the $\le R$ hit fragments.
- **Unloaded-metadata failure mode:** **Silent empty take or spurious out-of-bounds error** — `row_offsets_to_row_addresses` walks `[]`, silently drops all offsets (returning 0 rows) or errors as out-of-range.
- **Exact minimal fix:** Introduce the Class 4 minimal read contract primitives `TableView::resolve_row_offsets(offsets)` / `TableView::fragment_start_offsets()` (binary search / tree subtree row-count descent, fetching only the hit fragments); replace `ReadContext`'s full-$N$ map with `TableView::load_fragments(ids, proj)`.

---

### `T2-03`: Conflict Resolution & Rebase $O(N \cdot K)$ Nested Loops + Full-$N$ Diff Scans
- **Exact locations:**
  - `rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:139-150` (`finish_delete_update`: nested loop `for updated in ... { fragments.iter().position(|f| f.id == ...) }` = **$O(N \cdot K)$**!)
  - `rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:323-328` (`finish_data_overlay`: **$O(N \cdot K)$** linear lookup per overlaid fragment!)
  - `rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:466-542` (full-$N$ `HashMap` diff across base and target manifests)
  - `rust/lance-table-runtime/src/commit/conflict_resolver/init.rs:654-662` (`initial_fragments_for_rebase` scans all $N$ fragments even though it already holds the exact $K$ affected fragment IDs!)
  - `rust/lance-table-runtime/src/commit/lineage.rs:134-144, 183-189` (`load_attempt_lineage` / `load_touched_fragment_lineage` scan all $N$ fragments for known $K$ IDs!)
- **Call chain:** Concurrent OCC commit retries -> `ConflictResolver::init` -> `resolve` -> `finish_*` / `load_*_lineage`.
- **Current complexity & memory/I/O cost:** **$O(N \cdot K)$ CPU** during delete/update/overlay rebase (e.g., $N = 100{,}000, K = 5{,}000 \implies 5 \times 10^8$ comparisons per retry!) plus multiple $O(N)$ `HashMap` builds and linear scans for known $K$ IDs.
- **Why complete materialization is unnecessary:** Every rebase step already has the exact set of $K$ fragment IDs touched by the competing transaction(s); it needs only batch point lookup `TableView::load_fragments(ids, proj)` (Class 3), never an $O(N)$ scan or nested linear search.
- **Unloaded-metadata failure mode:** **CRITICAL — Silent missed write-write conflicts & lost updates!** If `manifest.fragments` is empty/unloaded during conflict resolution, rebase finds 0 overlapping fragments and commits conflicting updates/deletes/overlays on top of modified or compacted fragments!
- **Exact minimal fix:** Immediate zero-risk fix: replace `.iter().position(...)` in `finish.rs:139-150, 323-328` and linear scans in `init.rs:654-662`, `lineage.rs:134, 183` with `TableView::find_fragment(id)` / sorted lookup ($O(K \log N)$). Contract fix: use batch point lookup `TableView::load_fragments(ids, proj)`.

---

### `T2-04`: Fragment Reuse Index (FRI) $O(K \cdot N)$ Quadratic Validation & $2\times O(N)$ Rewrite Maps
- **Exact locations:**
  - `rust/lance-table-runtime/src/frag_reuse/history.rs:913-916, 941-944` (nested linear search over `manifest.fragments` for each of $K$ rewritten fragments = **$O(K \cdot N)$**!)
  - `rust/lance-table-runtime/src/frag_reuse/history.rs:604-608` & `rust/lance-table-runtime/src/frag_reuse/coverage.rs:59-64` (eagerly rebuilds full-$N$ `RoaringBitmap` from `manifest.fragments`)
  - `rust/lance-table-runtime/src/frag_reuse/rewrite.rs:277-282` (builds **two** full-$N$ `HashMap`s over all fragments just to look up $K$ rewritten fragments)
- **Call chain:** Compaction commit (`Operation::Rewrite`) and index maintenance (`TrimFragReuse`) on tables with Fragment Reuse Index enabled.
- **Current complexity & memory/I/O cost:** **$O(K \cdot N)$ CPU** in `history.rs` validation + $2 \times O(N)$ `HashMap` allocations in `rewrite.rs` + $O(N)$ bitmap rebuilds per compaction/FRI trim commit.
- **Why complete materialization is unnecessary:** FRI only tracks the $K$ source/destination fragments in a compaction transition and checks whether destination IDs are still live (`contains(id)` or `fragment_bitmap`).
- **Unloaded-metadata failure mode:** **Silent FRI corruption** — `TrimFragReuse` sees an empty live fragment set and prematurely prunes active fragment-reuse mappings, breaking index-to-row-address remapping for un-remapped indices!
- **Exact minimal fix:** Immediate zero-risk fix: replace nested `.iter().any(...)` in `history.rs:913,941` and dual full-$N$ `HashMap`s in `rewrite.rs:277-282` with `find_fragment(id)` / cached `fragment_bitmap`. Contract fix: `TableView::fragment_bitmap()` / `TableView::load_fragments(ids, proj)` (Class 3).

---

### `T2-05`: Index Statistics & Loading $O(I \cdot N)$ `describe_indices` + $O(S \cdot N)$ `indexed_fragments` & Vector Dedup Scans
- **Exact locations:**
  - `rust/lance/src/index/statistics.rs:244-320` (`IndexDescriptionImpl::try_new` — called inside per-index loop at `rust/lance/src/index/lifecycle.rs:2099-2103`!)
  - `rust/lance/src/index/loading.rs:2752-2789` (`indexed_fragments` / `unindexed_fragments` — scans all $N$ fragments per segment $S$!)
  - `rust/lance/src/index/vector/dedup.rs:295, 325-340` (scans all $N$ fragments during vector dedup / flat-tail planning)
- **Call chain:** `dataset.describe_indices()` / `index_statistics()` -> loops over all $I$ indices -> each iteration scans all $N$ fragments to build `fragment_rows` map (`statistics.rs:245-250`) -> **$O(I \cdot N)$**! (Also triggers an independent upstream bug: double-counts `rows_indexed` on overlapping segments AND fails on unrelated unindexed legacy fragments.) `load_index` / `indexed_fragments` scans all $N$ fragments per segment ($O(S \cdot N)$).
- **Current complexity & memory/I/O cost:** **$O(I \cdot N)$ CPU + $I \times O(N)$ `HashMap` allocations** for `describe_indices()` (e.g., 20 indices $\times$ 100k fragments = 2M iterations!); **$O(S \cdot N)$** for multi-segment index loading.
- **Why complete materialization is unnecessary:** `describe_indices` only needs `fragment_bitmap` (for coverage counts) and `(id, num_rows)` for fragments inside `indexed_bitmap` (or `live_row_count` from snapshot summary); `unindexed_fragments` is simply `fragment_bitmap - covered_bitmap` followed by point lookup of only the $K$ unindexed IDs!
- **Unloaded-metadata failure mode:** **Silent wrong coverage / skipped unindexed tail** — reports `0` unindexed rows (preventing background index optimization from ever running!) and causes vector/FTS queries to **silently skip scanning unindexed fragments**!
- **Exact minimal fix:** Compute/share snapshot `fragment_bitmap` and `SnapshotSummary::total_live_rows` once outside the `for index` loop in `lifecycle.rs:2099`, look up only needed IDs via `TableView::load_fragments(ids, FragmentProjection::Header)` (Class 5), and compute `unindexed_ids = fragment_bitmap - covered_bitmap` in `loading.rs:2752` before fetching only those $K$ fragments.

---

### `T2-06`: Index Optimize, Append, Remapping & Provenance $O(V \cdot N)$ / $O(S \cdot N)$ Full Scans
- **Exact locations:**
  - `rust/lance/src/index/optimize.rs:1434-1440` (`pack_split_index` — sequentially sums row counts across all $N$ fragments)
  - `rust/lance/src/index/append.rs:115-136` (`build_stable_row_id_filter` — 2× $O(N)$ scans)
  - `rust/lance/src/dataset/optimize/remapping.rs:757, 921` ($O(S \cdot N)$ scans across segments)
  - `rust/lance/src/index/provenance.rs:488-497, 2318-2369` (`History::at`, `prune_stale_segment_coverage` — **$O(V \cdot N)$** full historical manifest loads + size-$N$ `HashMap` per intervening version!)
  - `rust/lance-table-runtime/src/commit/index.rs:645-755` (`verify_coverage_history` — **$O(V \cdot N)$** historical manifest loads + full-$N$ `HashMap`s)
- **Call chain:** `dataset.optimize_indices(...)`, incremental index append/merge, compaction index remapping, and staged index commit validation (`verify_coverage_history`).
- **Current complexity & memory/I/O cost:** **$O(V \cdot N)$ full historical manifest downloads, protobuf decodes, and size-$N$ `HashMap` builds** when verifying coverage across $V$ intervening commits, plus $O(S \cdot N)$ scans during remapping and optimize.
- **Why complete materialization is unnecessary:** Coverage verification and provenance pruning only inspect the $K$ fragment IDs covered by the segment being committed/pruned (or `max_fragment_id` / `fragment_bitmap` at version $v$), never all $N$ fragments of every intervening version.
- **Unloaded-metadata failure mode:** **Silent corrupted index coverage / missed stale segments** — `prune_stale_segment_coverage` and `verify_coverage_history` fail to detect modified/deleted fragments across versions, admitting stale index postings!
- **Exact minimal fix:** Immediate fix: replace full-$N$ `HashMap` builds in `Snapshot::new` / `prune_stale_segment_coverage` / `remapping.rs` with `find_fragment(id)`. Contract fix: add historical point lookup `TableState::load_fragments_at(version, ids, proj)` and `TableStorage::read_manifest_header(loc)`.

---

### `T2-07`: History, Tag, Branch & Cleanup $O(V \cdot N)$ Full-Manifest Decodes
- **Exact locations:**
  - `rust/lance-table-runtime/src/table.rs:986, 1145` (`versions()`, `version_as_of_matching()`)
  - `rust/lance-table-runtime/src/manifest.rs:1305, 1379` (`read_version_transaction()`, `get_transactions()`)
  - `rust/lance-table-runtime/src/builder.rs:761` (`load_tag()`)
  - `rust/lance-table-runtime/src/refs/target.rs:122` (`verify_tag_target()`)
  - `rust/lance/src/dataset/cleanup/inspection.rs:430` & `cleanup/branches.rs:110, 126` (reads full manifest for every retained/expired version $V$)
  - `rust/lance/src/dataset.rs:1298` (`latest_manifest()` called solely to read version number!) & `L4590` (`holds_readable_manifest()`)
  - `rust/lance-table-runtime/src/commit/conflict_resolver/staged_update.rs:231, 313` (`RowHistory` loads full historical manifests!)
- **Call chain:** `dataset.versions()`, `dataset.tags()`, `dataset.get_transactions()`, `dataset.cleanup_old_versions()`, and `RowHistory` scans loop over $V$ historical manifest files and call full `read_manifest` -> protobuf decodes all $N$ fragments + runs `compute_fragment_offsets` (`T1-01`) for every version $v \in 1 \dots V$!
- **Current complexity & memory/I/O cost:** **$O(V \cdot N \cdot F)$ bytes downloaded + decoded** (e.g., 1,000 versions $\times$ 5 MB manifest = **5 GB** downloaded and protobuf-decoded just to list `(version, timestamp, metadata)` or `transaction_file`!).
- **Why complete materialization is unnecessary:** `versions()`, `version_as_of_matching()`, `load_tag()`, `verify_tag_target()`, `read_version_transaction()`, `get_transactions()`, and cleanup anchor resolution need **zero fragment metadata** — only manifest header fields (`version`, `timestamp`, `transaction_file`, `branch`, `summary`). `RowHistory` only needs point lookup of $K$ fragment IDs at version $v$. Cleanup file-liveness tracking needs streaming file paths (`Class 5/6`) and can exploit structural sharing across tree nodes to avoid re-scanning unchanged subtrees across $V$ versions!
- **Unloaded-metadata failure mode:** **CATASTROPHIC DATA LOSS (Cleanup GC)** — if `cleanup/inspection.rs` or `cleanup/branches.rs` reads historical manifests whose `fragments` are unloaded (`[]`), cleanup marks **all live data files, deletion files, overlays, and managed blobs as unreferenced orphans and permanently deletes them from object storage!**
- **Exact minimal fix:**
  1. Immediate fix: replace `latest_manifest()` with `latest_version_id()` at `dataset.rs:1298`.
  2. Header-only reader in `lance-table` + `lance-table-runtime`: `io::manifest::read_manifest_header` / `TableStorage::read_manifest_header(loc)` skipping tag `2` (`fragments`) and tag `22` (`fragment_tree`) — converts `versions()`, tags, `get_transactions()`, and cleanup anchor discovery from $O(V \cdot N)$ to $O(V)$.
  3. For cleanup GC (`tracked_files`): stream projected file references (`TableView::stream_fragments` with `FragmentProjection::Files`, Class 5/6) with fail-loud check (never GC on unloaded fragments); deduplicate shared fragment-tree node IDs across versions $V$.

---

### `T2-08`: `.version().version` & `Manifest::summary()` Hidden $O(N)$ Traps
- **Exact locations:**
  - `rust/lance-table/src/format/manifest.rs:725-762` (`Manifest::summary()` scans all $N$ fragments on every call; also note upstream bug: omits overlay files from `total_files_size` and drops fragments with `num_rows() == None`)
  - `rust/lance/src/dataset/cleanup.rs:897` (`dataset.version().version`)
  - `rust/lance/src/dataset/expire.rs:220` (`dataset.version().version`)
  - `rust/lance/src/dataset/delta.rs:230, 754, 760` (`dataset.version().version`)
  - `python/src/debug.rs:131` (`dataset.version().version - 1` inside a per-version loop = $O(V \cdot N)$ + underflow bug on version 0!)
  - *(Plus Java `Dataset.version()` at `Dataset.java:1498`, tracked in `T1-09`.)*
- **Call chain:** Callers wanting only `u64` version ID invoke `dataset.version().version`, which calls `Dataset::version()` -> `Manifest::summary()` -> walks all $N$ fragments and all $F$ files per fragment to sum 7 counters, then immediately discards the `Version` struct!
- **Current complexity & memory/I/O cost:** $O(N \cdot F)$ CPU + `BTreeMap<String, String>` string allocations per call ($O(V \cdot N \cdot F)$ in `python/src/debug.rs:131`).
- **Why complete materialization is unnecessary:** `Dataset::version_id()` (`table.rs:1465`) ALREADY exists and is $O(1)$! And for callers genuinely needing `ManifestSummary`, persisting the 7 summary counters in the manifest header makes `summary()` $O(1)$ as well.
- **Unloaded-metadata failure mode:** **Silent wrong summary (`0` rows / `0` fragments / `0` bytes)** — `Manifest::summary()` computes zeros from empty `fragments`, misleading Spark Catalyst `JoinSelection` (triggering OOM broadcast joins) and `SELECT COUNT(*)`.
- **Exact minimal fix:** Immediate 1-line fix at all 6 Rust/Python sites: replace `.version().version` with `.version_id()` (and guard `saturating_sub(1)` / `== 0` in `debug.rs:131`). Persist `ManifestSummary` in the manifest header so `Dataset::version()` is $O(1)$.

---

### `T2-09`: Spark Backfill Writers $O(N)$ Double JNI Round-Trips & Executor Per-Fragment Manifest Reopens
- **Exact locations (`repos/lance-spark`):**
  - `lance-spark-base_2.12/.../write/UpdateColumnsBackfillBatchWrite.java:141-154` (**BUGGY copy-paste** — fetches ALL unmodified fragments via `dataset.getFragments()` and passes all $N$ fragments into `Operation.Update`!)
  - `lance-spark-base_2.12/.../write/AddColumnsBackfillBatchWrite.java:144-160` (fetches ALL unmodified fragments via `dataset.getFragments()` because V1 `Operation.Merge` requires full fragment list!)
  - `lance-spark-base_2.12/.../write/AbstractBackfillWriter.java:125-131` (opens a **brand-new `Dataset` manifest** inside the executor loop for *every* buffered fragment $M$, plus calls `new Fragment(dataset, fragmentId)` pulling full `FragmentMetadata` across JNI!)
  - `lance-spark-base_2.12/.../internal/LanceFragmentScanner.java:92-142` (executor calls `dataset.getFragment(fragmentId)` — pulling full `FragmentMetadata` + JSON `RowIdMeta`/`VersionMeta` across JNI — solely so `fragment.newScan()` can pass `fragmentId` back into Rust!)
- **Call chain:**
  - *Backfill commit:* Driver opens dataset -> `getFragments()` exports all $N$ full `FragmentMetadata` Rust -> Java (double clone + JSON bloat, `T1-09`) -> appends untouched fragments -> `CommitBuilder.execute` re-imports all $N$ `FragmentMetadata` Java -> Rust (JSON-decoding `RowIdMeta` & `VersionMeta`!) -> writes all $N$ fragments into the transaction file!
  - *Executor flush / scan:* Per-fragment `openDataset` + `getFragment(id)` JNI round-trip.
- **Current complexity & memory/I/O cost:** **$2 \times O(N \cdot F)$ JNI serialization crossings** + $O(N \cdot F)$ transaction file bloat on every column backfill; $O(M)$ redundant manifest opens per Spark backfill task; $O(1)$ redundant full-`FragmentMetadata` JNI crossing per scanned split on every executor.
- **Why complete materialization is unnecessary:**
  - `UpdateColumnsBackfillBatchWrite` uses `Operation.Update`, which **automatically preserves unmodified fragments** — fetching all $N$ fragments is an outright upstream bug causing false OCC conflicts and full-table index invalidation!
  - `LanceFragmentScanner` only needs `dataset.newScan(scanOptions.fragmentIds(singletonList(fragmentId)))` — zero `getFragment()` JNI crossing!
  - `AddColumnsBackfillBatchWrite` only needs a V2 partial-fragment column-merge (`AddDataFile`) JNI operation instead of V1 `Operation.Merge`.
- **Unloaded-metadata failure mode:** **CRITICAL DATA LOSS** in `AddColumnsBackfillBatchWrite`: if `getFragments()` omits unloaded fragments, V1 `Operation.Merge` **permanently deletes all untouched table data**! In `LanceFragmentScanner` and `AbstractBackfillWriter`, missing fragments throw raw `NullPointerException` (due to `Dataset.getFragment` NPE bug).
- **Exact minimal fix:**
  1. Delete lines 143–146 in `UpdateColumnsBackfillBatchWrite.java` immediately (fixes both O(N) JNI blast and conflict/index-invalidation bug).
  2. Switch `LanceFragmentScanner.java:92-142` from `dataset.getFragment(id).newScan(opts)` to `dataset.newScan(opts.fragmentIds(singletonList(id)))`; hoist `openDataset` outside the per-fragment loop in `AbstractBackfillWriter.java:125`.
  3. Expose V2 partial-fragment `AddDataFile` / column-merge commit in Java JNI so `AddColumnsBackfillBatchWrite` no longer exports untouched fragments.

---

### `T2-10`: `DirectoryNamespace::get_table_stats` $O(N)$ Clone + Unbounded `try_join_all` Concurrency
- **Exact locations:**
  - `rust/lance-namespace-impls/src/dir/namespace.rs:1825-1867` (`DirectoryNamespace::get_table_stats`)
- **Call chain:** `GetTableStats` API call -> `dataset.get_fragments()` (clones all $N$ `FileFragment`s) -> maps every fragment to `f.count_rows(None)` -> `futures::future::try_join_all(...)` with **no concurrency cap**!
- **Current complexity & memory/I/O cost:** $O(N)$ `Fragment` + `Arc<Dataset>` clones AND up to **$N$ simultaneous object-store I/O futures** (risking FD exhaustion and S3 503 throttling on legacy tables), right next to `data_file_sizes::total` (`data_file_sizes.rs:11-41`) which properly uses `iter_fragments()` + `buffer_unordered(io_parallelism)`.
- **Why complete materialization is unnecessary:** Computing row-count percentiles only needs `(id, num_rows)` via streaming projected metadata (Class 5/6) — reading `fragment.num_rows()` directly in $O(1)$ without cloning `FileFragment` or spawning futures when metadata is trusted, and bounding legacy fallbacks with `buffer_unordered(io_parallelism)`.
- **Unloaded-metadata failure mode:** **Silent wrong stats** — reports `0` fragments and `0` rows if `manifest.fragments` is unloaded.
- **Exact minimal fix:** Replace `get_fragments()` + `try_join_all` with `iter_fragments()` (later `TableView::stream_fragments(FragmentStreamOptions { projection: FragmentProjection::Header, .. })`), read `fragment.num_rows()` synchronously when present, and cap legacy `count_rows` fallback with `buffer_unordered(io_parallelism)`.

---

## 5. Tier 3 — Medium Hotspots (Targeted Materializations, Accidental Clones & Glue)

### `T3-01`: Gratuitous `get_fragments()` & Full-Table `HashMap` Clones in 9 Query/Read/Retrieval Operators
- **Exact locations:**
  - `rust/lance/src/io/exec/scalar_index.rs:958` (`MapIndexExec` -> `AddressFilterState::new` builds full-$N$ map)
  - `rust/lance/src/io/exec/filtered_read/budgeted.rs:394` (`RowStreamRead::initial_fragment_estimate` scans/clones all $N$ fragments)
  - `rust/lance-table-runtime/src/blob/read/selection.rs:84` (`Table::take_blobs_by_indices` clones all $N$ `FileFragment`s)
  - `rust/lance/src/dataset/scanner/source.rs:861` (`Scanner::take_source` clones all $N$ fragments)
  - `rust/lance/src/io/exec/count_from_mask.rs:292, 439` (`CountFromMaskExec` builds full-$N$ map / scans all $N$ fragments)
  - `rust/lance/src/io/exec/index_join.rs:384` (`FragmentStates::new` clones/maps all $N$ fragments)
  - `rust/lance/src/dataset/scanner/split.rs:213, 237` (`Scanner::plan_fragment_slices` clones all $N$ fragments)
  - `rust/lance/src/io/exec/count_pushdown.rs:194, 365` (`CountPushdown` scans all $N$ fragments)
  - `rust/lance/src/dataset/retrieval/snapshot.rs:371-378` (`resolve_vector_target` scans all $N$ `self.fragments()` to filter `requested_fragments: RoaringBitmap` instead of point lookup!)
- **Call chain:** Various targeted query execution paths (`MapIndexExec`, `CountFromMaskExec`, `IndexJoin`, `take_blobs_by_indices`, `plan_fragment_slices`, `resolve_vector_target`) eagerly call `get_fragments()` or iterate all $N$ fragments even when a `RoaringBitmap` / `RowAddrMask` / slice already restricts execution to $K \ll N$ fragments.
- **Current complexity & memory/I/O cost:** $O(N)$ `Fragment` clones and `HashMap` allocations per operator execution even when $K = 1$.
- **Why complete materialization is unnecessary:** Every operator either already has the exact $K$ target fragment IDs (Class 3: `MapIndexExec`, `CountFromMaskExec`, `IndexJoin`, `resolve_vector_target`, `take_blobs_by_indices`) or only needs projected `(id, num_rows, file_sizes)` via streaming (Class 5/6: `plan_fragment_slices`, `CountPushdown`, `initial_fragment_estimate`).
- **Unloaded-metadata failure mode:** **Silent 0 rows / wrong counts / dropped matches** — all 9 sites silently treat empty `fragments` as an empty table.
- **Exact minimal fix:** Switch ID-scoped operators to `TableView::load_fragment(id, proj)` / `TableView::load_fragments(ids, proj)` (Class 3); switch slice/count planners to projected streaming `TableView::stream_fragments` (Class 5/6) and `SnapshotSummary::total_live_rows` (Class 1) for unfiltered `CountPushdown`.

---

### `T3-02`: Compaction, Schema Evolution, Dataset Utilities & $O(F^2)$ Blob Clone
- **Exact locations:**
  - `rust/lance-table-runtime/src/optimize/planning.rs:1266-1270` (`plan_explicit_groups` builds full-$N$ `HashMap` for explicit $K$ group IDs) & `L1793` (`plan_rewrites` clones all $N$ fragments)
  - `rust/lance/src/dataset.rs:3087-3106` (`get_fragment_metadata_from_ids` calls `get_fragments()` — cloning all $N$ `FileFragment`s — then filters and clones the $K$ hits a **second time**!)
  - `rust/lance/src/dataset.rs:3307, 3355` (`num_small_files` clones all $N$ via `get_fragments()`; `validate` clones all $N$)
  - `rust/lance/src/dataset.rs:3933` (`collect_paths` allocates a per-file `Schema` across all $N \cdot F$ files)
  - `rust/lance/src/dataset/statistics.rs:136` & `rust/lance/src/dataset/delta.rs:520-521` (full-$N$ clones/scans)
  - `rust/lance/src/dataset/schema_evolution.rs:680` (calls `get_fragments()` cloning all $N$ fragments **even for `AllNulls` schema additions**, which don't touch any data files!)
  - `rust/lance/src/dataset/cleanup/managed_blobs.rs:767` & `rust/lance-table-runtime/src/blob/evacuation.rs:644, 1340` (full-$N$ fragment scans/clones)
  - `rust/lance-table-runtime/src/blob/clone.rs:150, 351-358` (clones all $N$ fragments + **$O(F^2)$** inner file-replacement loop per fragment!)
- **Call chain:** Targeted utilities (`get_fragment_metadata_from_ids`, `plan_explicit_groups`, `add_columns(AllNulls)`, `num_small_files`, `validate`, `blob::clone`, `blob::evacuation`).
- **Current complexity & memory/I/O cost:** $O(N)$ redundant clones (double-clone in `dataset.rs:3087-3106`; completely wasted $O(N)$ clone for `AllNulls` at `schema_evolution.rs:680`); **$O(F^2)$** per fragment in `blob/clone.rs:351-358`.
- **Why complete materialization is unnecessary:** `get_fragment_metadata_from_ids` and `plan_explicit_groups` already hold the $K$ target IDs (Class 3); `AllNulls` schema evolution needs zero fragments (Class 1/8); `num_small_files`, `validate`, `statistics`, `collect_paths` only need streaming projected metadata (Class 5/6).
- **Unloaded-metadata failure mode:** Silent empty results (`get_fragment_metadata_from_ids`, `num_small_files`, `plan_explicit_groups`), false-clean `validate()`, or orphaned/missed blobs (`managed_blobs`, `blob/evacuation`).
- **Exact minimal fix:** Use `TableView::load_fragments(ids, proj)` in `dataset.rs:3087` and `planning.rs:1266`; skip `get_fragments()` for `AllNulls` in `schema_evolution.rs:680`; use `iter_fragments()` / `TableView::stream_fragments` for `num_small_files`, `validate`, `statistics`; index files by path/field in `blob/clone.rs:351-358` to eliminate $O(F^2)$.

---

### `T3-03`: Merge-Insert, Column-Rewrite & Deletion Write-Path $O(N)$ Scans Despite Known $K$ IDs
- **Exact locations:**
  - `rust/lance/src/dataset/write/merge_insert/job.rs:1561, 1923, 3408` (**3× $O(N)$** row/byte-size scans across all fragments during a single merge-insert job!)
  - `rust/lance-table-runtime/src/write/column_rewrites.rs:45-51` (`materialize_column_rewrites` scans all $N$ `view.manifest.fragments` to filter `needed_ids: HashSet<u64>` of size $K$)
  - `rust/lance-table-runtime/src/write/deletions.rs:153, 324-343` (`write_deletions_raw` iterates `0..view.fragments().len()` over all $N$ fragments even though `by_fragment` already holds the exact $K$ affected fragment IDs!)
  - `rust/lance/src/dataset/merge_join/mod.rs:370` (`merge_dataset_with_options_and_properties` calls `dataset.get_fragments()` cloning all $N$ `FileFragment`s for V1 `Operation::Merge`)
- **Call chain:** `MergeInsertJob::execute`, `update_columns` / `delete` / `apply_deletions` -> scans all $N$ fragments to look up $K$ affected fragments or recompute table row/byte totals.
- **Current complexity & memory/I/O cost:** $3 \times O(N)$ scans in `merge_insert/job.rs`; $O(N)$ scan per deletion/column-rewrite batch regardless of $K$.
- **Why complete materialization is unnecessary:** `column_rewrites.rs` and `deletions.rs` already have exact $K$ fragment IDs (Class 3); `merge_insert/job.rs` only needs snapshot `ManifestSummary` row/byte totals (Class 1).
- **Unloaded-metadata failure mode:** **Silent dropped deletions!** In `write/deletions.rs:326-328`, any fragment ID absent from `view.fragments()` is silently skipped (`by_fragment.get(&fragment.id)?` — explicitly documented as *"Addresses for absent fragments are ignored"* at L399!), silently failing to delete rows if fragments are unloaded! (`column_rewrites.rs:64` fails loudly with `Error::Internal`.)
- **Exact minimal fix:** Look up the $K$ IDs directly via `TableView::load_fragments(ids, proj)` in `column_rewrites.rs:45` and `deletions.rs:324`; read `SnapshotSummary` in `merge_insert/job.rs:1561,1923,3408`.

---

### `T3-04`: Staged Transactions & Updates Eagerly Cloning All $N$ Fragments
- **Exact locations:**
  - `rust/lance-table/src/transaction/staged.rs:97-104` (`StagedChanges::built_manifest()` eagerly clones/materializes full $N$-fragment `Manifest`)
  - `rust/lance/src/dataset/staged.rs:175-205` (`with_staged_manifest` clones/builds full-$N$ manifest view)
  - `rust/lance/src/dataset/staged/update.rs:223-289` (`build_update_passes` clones all $N$ fragments to exclude a small set of already-processed IDs!)
  - `rust/lance-table-runtime/src/commit/transactions.rs:450-488` (`same_read_snapshot` compares full manifests)
  - `rust/lance/src/index/provenance/staged_v0.rs:268, 726` (full-$N$ fragment inspection)
- **Call chain:** Staged / multi-step detached writes and updates -> materialize full `Manifest` + full `Vec<Fragment>` clones between stages.
- **Current complexity & memory/I/O cost:** $O(N)$ `Fragment` cloning per staged pass/checkpoint.
- **Why complete materialization is unnecessary:** Staged changes only mutate $K$ fragments (`FragmentDelta`); `build_update_passes` only needs a streaming cursor with `exclude_ids: &HashSet<u64>` (Class 6).
- **Unloaded-metadata failure mode:** **Silent data loss / skipped update passes** — `build_update_passes` silently updates 0 rows; `built_manifest()` produces a manifest missing unloaded fragments.
- **Exact minimal fix:** Keep `StagedChanges` delta-only (`FragmentDelta` via `TableView::with_working_overlay(&WorkingFragments)`) until physical commit; drive `build_update_passes` via `TableView::stream_fragments(FragmentStreamOptions { exclude_ids, .. })` (Class 6).

---

### `T3-05`: Filtered Python `Dataset.get_fragments(filter=...)`, `fragments_of_row_ids` & `transform_vectors` Round-Trips
- **Exact locations:**
  - `python/src/dataset.rs:3570-3586` (`get_fragments(filter=...)` prunes 100k fragments to $K = 2$ IDs via `self.fragment_ids(Some(filter))`, then **scans all $N$ `self.ds.iter_fragments()`** to filter them!)
  - `python/src/indices.rs:593` (`fragments_of_row_ids` clones all $N$ fragments!)
  - `python/python/lance/indices/builder.py:408` (`IndexBuilder.transform_vectors(fragments=None)` calls `ds.get_fragments()` -> sends all $N$ Python `LanceFragment`s right back into Rust!)
- **Call chain:** Filtered Python fragment inspection, distributed index building, and row-ID ownership lookups.
- **Current complexity & memory/I/O cost:** $O(N)$ scan/clones for $K$ matched fragments; $O(N)$ Rust -> Python -> Rust round-trip in `transform_vectors`.
- **Why complete materialization is unnecessary:** `get_fragments(filter=...)` already computed the exact $K$-element `RoaringBitmap` (`ids`); `transform_vectors(fragments=None)` can default to `None` inside Rust without exporting $N$ `LanceFragment`s to Python.
- **Unloaded-metadata failure mode:** Silent empty fragment list or missed row-ID owners.
- **Exact minimal fix:** Iterate `ids.0.iter()` calling `self.ds.get_fragment(id as usize)` in `python/src/dataset.rs:3570-3586`; accept `Option<Vec<u64>>` fragment IDs in `transform_vectors` and `fragments_of_row_ids`.

---

### `T3-06`: Spark `OptimizeExec` JNI -> Java-Serialization -> Base64 -> JNI Round-Trip of `FragmentMetadata`
- **Exact locations:**
  - `repos/lance-spark`: `lance-spark-base_2.12/.../datasources/v2/OptimizeExec.scala:85-155`
  - `repos/lance`: `java/lance-jni/src/optimize.rs:39, 200, 311` (`Compaction.planCompaction`, `CompactionTask.execute`, `Compaction.commitCompaction`)
- **Call chain:** SQL `OPTIMIZE` -> driver `planCompaction` exports all target `FragmentMetadata` graphs across JNI (`T1-09` JSON bloat) -> `LanceSerializeUtil.encode` Java-serializes + Base64-encodes each `CompactionTask` -> broadcasts via Spark RDD -> executor decodes and sends `FragmentMetadata` back into JNI -> returns `RewriteResult` containing old + new `FragmentMetadata` -> driver re-imports across JNI for `commitCompaction`.
- **Current complexity & memory/I/O cost:** $4 \times O(K \cdot F)$ serialization crossings (JNI + Java `ObjectOutputStream` + Base64 ~1.33× + JSON `RowIdMeta` ~3.5×) across driver and executors (where $K$ approaches $N$ on full-table compaction).
- **Why complete materialization is unnecessary:** `lance 17.0.0-beta.2` already introduces ID-only `CompactionGroup` in `optimize.rs`; executors only need `(version, task_fragment_ids, compaction_options)` and return only newly written `FragmentMetadata`.
- **Unloaded-metadata failure mode:** Depends on core `plan_compaction` / `commit_compaction` (silent no-op compaction if unloaded).
- **Exact minimal fix:** Migrate `OptimizeExec.scala` to ID-only `CompactionGroup` / compact binary protobuf encoding (eliminating Java `ObjectOutputStream` + Base64 + `original_fragments` round-trip).

---

### `T3-07`: Duplicate `iter_fragments()` Pass in `lance-tools` `repair_manifest`
- **Exact locations:**
  - `rust/lance-tools/src/dataset.rs:148-193` (`repair_manifest` scans all $N$ `dataset.iter_fragments()` at L148 to collect damaged `fragment_ids`, then scans all $N$ `dataset.iter_fragments()` a second time at L170 just to print those $K$ affected fragments!)
- **Call chain:** `lance dataset repair` CLI.
- **Current complexity & memory/I/O cost:** $2 \times O(N)$ fragment scans instead of $O(N) + O(K)$.
- **Why complete materialization is unnecessary:** The first pass already identifies the exact $K$ affected fragments (or can retain their summary info / look up via `get_fragment(id)`).
- **Unloaded-metadata failure mode:** Silent failure to detect or remove damaged fragments, leaving corrupted data files live in the manifest.
- **Exact minimal fix:** Collect affected `(id, num_rows, damaged_paths)` during the first pass at L148 (or call `dataset.get_fragment(id)` at L170).

---

## 6. Consolidated Silent Wrong-Result Risk Matrix

If a future Manifest LSM / external-fragment backend ever represents an unloaded snapshot with an empty `Manifest.fragments: Arc<Vec<Fragment>>` (`vec![]`) while legacy callers remain unmigrated, the following sites **DO NOT CRASH** — they silently produce catastrophic data loss, metadata corruption, missed conflicts, or wrong query answers.

### 6.1 Severity Class A — Catastrophic Data Loss, Permanent File Deletion & Overwrite Wipe

| Site (`path:line`) | Hotspot | Silent Failure Mechanism with Unloaded `manifest.fragments` | Mandatory Guardrail |
|---|---|---|---|
| `lance-table/src/transaction/manifest_build.rs` & `lance-table/src/transaction/action/apply/working_fragments.rs:172-254` | `T1-08` | Any V1/V2 incremental commit (`Append`/`Update`/`Delete`) reads `base.fragments == []` and publishes a new manifest containing only the $K$ new fragments, **permanently wiping all $N$ existing table fragments**. | Never build committed manifests from legacy `manifest.fragments` slice; require `FragmentDelta` or explicit hydrated state. |
| `lance/src/dataset/cleanup/inspection.rs:430`, `cleanup/branches.rs:110,126`, `cleanup/managed_blobs.rs:767`, `dataset/files.rs` (`tracked_files`) | `T2-07`, `T3-02` | Cleanup/VACUUM sees 0 fragments in retained versions, classifies **all live data files, deletion files, overlays, and managed blobs as unreferenced orphans, and permanently deletes them**! | Fail-loud error if fragment catalog is unloaded; cleanup must stream via `TableView::stream_fragments(FragmentProjection::Files)`. |
| `lance-spark`: `AddColumnsBackfillBatchWrite.java:144-160` (via `Dataset.getFragments()`) & `lance/src/dataset/merge_join/mod.rs:370` | `T2-09`, `T3-03` | V1 `Operation::Merge` replaces the entire fragment list; omitted unloaded fragments are **permanently deleted** on commit. | Fail-loud on legacy `getFragments()` unless materialized; migrate to V2 partial `AddDataFile` commit. |
| `lance-namespace-impls/src/dir/manifest.rs:2158-2173` (`manifest_commit_landed`) | — | Ambiguous commit recovery checks `committed.manifest().fragments.iter().any(...)`; returns `false`, causing **orphan cleanup to delete live catalog data files**. | Route through `TableView::stream_fragments`; fail-loud if unloaded. |

### 6.2 Severity Class B — Silent Commit, Feature-Flag, Watermark & Index Corruption

| Site (`path:line`) | Hotspot | Silent Failure Mechanism with Unloaded `manifest.fragments` | Mandatory Guardrail |
|---|---|---|---|
| `lance-table/src/feature_flags.rs:609-745` (`apply_feature_flags`) | `T1-08` | Scans `[]` and **strips `FLAG_DELETION_FILES`, `FLAG_UNSTABLE_DATA_OVERLAY_FILES`, `FLAG_STABLE_ROW_IDS`, `FLAG_BASE_PATHS`** from the committed manifest, breaking readers and resurrecting deletions! | Maintain flag refcounts/bitmaps incrementally from `FragmentDelta`, never by rescanning `manifest.fragments`. |
| `lance-table/src/transaction/index_maintenance.rs:830` (`retain_relevant_indices`) & `lance-table-runtime/src/frag_reuse/history.rs:604` (`TrimFragReuse`) | `T1-08`, `T2-04` | Sees empty `existing_fragments` bitmap; **drops every committed index segment** and prematurely trims live FRI transition mappings! | Subtract `delta.removed` from index bitmaps / check `TableView::fragment_bitmap()`. |
| `lance-table/src/format/manifest.rs:534-562` (`update_max_fragment_id`) | `T1-08` | Resets `max_fragment_id` to `0` (or `max(added)`), causing **fragment ID collisions** on subsequent writes. | Monotonic watermark update from `max(prev_max_fragment_id, delta.added_max)`. |
| `lance-table/src/format/storage_contract.rs:56-89` | `T1-02`, `T1-08` | Silently skips storage-version compatibility verification on all unloaded fragments. | Verify `data_storage_format` header + `delta.added/updated` only. |

### 6.3 Severity Class C — Silent Missed Rebase Conflicts & Lost Updates

| Site (`path:line`) | Hotspot | Silent Failure Mechanism with Unloaded `manifest.fragments` | Mandatory Guardrail |
|---|---|---|---|
| `lance-table-runtime/src/commit/conflict_resolver/{init.rs:654, finish.rs:139,323,466}` | `T2-03` | Rebase finds 0 existing/modified fragments, **silently approving conflicting concurrent deletes/updates/compactions** -> lost updates and corrupted row lineage. | Fetch competing/base fragments via `TableView::load_fragments(ids, proj)` with fail-loud check. |
| `lance-table-runtime/src/write/deletions.rs:324-343` (`write_deletions_raw`) | `T3-03` | Intentionally ignores row addresses for fragments not in `view.fragments()`; unloaded fragments cause **`DELETE` / `MERGE` to silently drop deletions** while committing successfully! | Resolve target fragment IDs via `TableView::load_fragments(ids, proj)` (fail-loud if unloaded). |
| `lance/src/index/provenance.rs:488,2318` & `lance-table-runtime/src/commit/index.rs:645-755` | `T2-06` | Coverage history verification misses mutated fragments across intervening commits, admitting **stale index segments**. | Use historical point lookup `TableState::load_fragments_at(version, ids, proj)`. |

### 6.4 Severity Class D — Silent Resurrected Deletions, Stale Overlays, 0-Row & Wrong-Count Queries

| Site (`path:line`) | Hotspot | Silent Failure Mechanism with Unloaded `manifest.fragments` | Mandatory Guardrail |
|---|---|---|---|
| `lance/src/index/prefilter.rs:383-411,456-474,496-556` (`DatasetPreFilter`) | `T1-05` | Sees 0 deletion files and 0 unindexed fragments -> **returns deleted rows** from vector/FTS/scalar searches and **silently omits unindexed fragments**! | Back by persisted `deleted_fragment_bitmap` & `fragment_bitmap` in snapshot header. |
| `lance/src/index/{visibility.rs:53,118, fts_covering.rs:1017, scalar.rs:1468}`, `dataset/{fragment_pruning.rs:204, scanner/source.rs:1031, scanner/fts.rs:3135, scanner/minhash.rs:152}`, `io/exec/ordered_index_scan.rs:691` | `T1-06` | `overlaid_fragments` returns empty -> index-covering queries silently return **pre-overlay stale column values** and ignore overlay overrides! | Back by persisted `overlaid_fragment_bitmap` in `SnapshotSummary`. |
| `lance-table-runtime/src/table.rs:173,265` (`fragment_bitmap`) & `L337-342` (`row_visibility_cache`) | `T1-02`, `T1-03` | Caches empty `fragment_bitmap` and collides cache fingerprints across distinct unloaded versions, serving **stale deletion masks across snapshots**. | Lazy `fragment_bitmap()` backed by catalog; fingerprint raw manifest header/ETag bytes. |
| `lance/src/io/exec/filtered_read.rs:3038`, `io/exec/scan.rs:444`, `scanner/{plan.rs:1085, split.rs:213, pagination_exec.rs:1944}`, `io/exec/{count_from_mask.rs:292, count_pushdown.rs:194, scalar_index.rs:958, index_join.rs:384}` | `T1-04`, `T2-01`, `T3-01` | Scanner and DataFusion execution operators iterate `[]` and **silently return 0 rows / `COUNT(*) == 0` / premature pagination EOF** with HTTP 200 / `Ok(...)`! | Migrate all scan operators to `TableView::{stream_fragments, load_fragments, summary}`; forbid silent empty slice. |
| `lance-table-runtime/src/rowids.rs:298`, `rowids/take.rs:323`, `take/offsets.rs:42`, `lance/src/dataset/rowids.rs:884`, `io/exec/take.rs:224` | `T1-07`, `T2-02` | `take_rows` / `take` / `row_ids_to_row_addrs` build empty `RowIdIndex` or walk `[]` and **silently return 0 rows** for valid row IDs/offsets. | Route through `TableView::find_fragments_for_row_ids` and `TableView::resolve_row_offsets`. |
| `lance-table/src/format/manifest.rs:725-762` (`Manifest::summary()`) & `lance-namespace-impls/src/dir/namespace.rs:1825` | `T2-08`, `T2-10` | Reports `total_rows = 0, total_fragments = 0, total_files_size = 0`; misleads Catalyst cost estimation (OOM broadcast joins) and metadata `COUNT(*)`. | Persist `SnapshotSummary` in manifest header; fail-loud if absent on unloaded manifest. |

### 6.5 Severity Class E — FFI, Spark & Python Silent Truncation

| Site (`path:line`) | Hotspot | Silent Failure Mechanism with Unloaded `manifest.fragments` | Mandatory Guardrail |
|---|---|---|---|
| `lance-spark`: `LanceSplit.java:91-102`, `LanceScanBuilder.java:332-415`, `AddIndexExec.scala:97` | `T1-09` | Spark schedules 0 splits (silently returning **0 rows** for `SELECT *`), answers `SELECT COUNT(*)` with **`0`** (via `ManifestSummary.java:91` silent-0 default!), and builds empty indices omitting unloaded fragments. | Adopt `getFragmentStatistics()` / `planSplits()` / `candidateFragmentIds()` backed by `TableView`; make `ManifestSummary.fromMetadata` fail-loud on missing keys. |
| `pylance`: `dataset.py:376` (`__getstate__`), `python/src/dataset.rs:1377,3570` (`serialized_manifest`, `get_fragments`), `sampler.py:512` | `T1-10`, `T3-05` | Pickling an unloaded manifest ships `fragments = []` to distributed Python/PyTorch workers, which **silently train on 0 rows**! | Serialize snapshot reference `(uri, version, read_options)` instead of raw manifest bytes; fail-loud if `serialized_manifest()` is called on an externalized/unloaded manifest without explicit materialization. |

### Core Architectural Invariant
> **Type-Level Safety Rule:** Before any Manifest LSM / external fragment storage (`pb::Manifest.fragment_tree = 22`) is enabled in production, `Manifest.fragments` **MUST NOT** degrade to an empty `Vec<Fragment>` readable by existing slice consumers. Represent fragment backing as an explicit enum (`ManifestFragments::{Inline(Arc<Vec<Fragment>>), External(FragmentCatalogRef)}`), seal direct `pub manifest.fragments` access behind `TableState`/`TableView`, and make any unmigrated legacy `Manifest::inline_fragments()` call **fail loudly** (`Err(Error::not_supported(...))` or explicit tracked hydration) rather than returning `&[]`.
