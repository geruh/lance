# Incremental Refactoring & Migration Sequence for External Fragment Metadata Readiness

- **Audited Repositories (read-only baseline):**
  - `repos/lance`: `8a258ddbc05a4945ca83a018f7062a1143c7b1f0` (workspace `17.0.0-beta.2`, Rust `1.98.0`)
  - `repos/lance-spark`: `1caacd2a8b7cbad84cc770facc5818f136dbda22` (targets `lance.version = 8.0.0-beta.9`)
  - `lance-trino`: Not present locally; shares the `org.lance:lance-core` Java JNI contract (`AsyncScanner`, `LanceScanner`, `Dataset`) with `lance-spark`.
- **Contract Alignment:** All internal operation names, types, and crate boundaries in this sequence match `MINIMAL_READ_CONTRACT.md` 100%, grounded in the programmatic census in `notes/00_callsite_census.md` (**1,385** Rust production pattern hits; **305** direct `Manifest.fragments` / `.fragments()` hits across **109** Rust files; **35** `get_fragments(` hits; **6** `Dataset.getFragments` hits in `lance-spark`).
- **Scope Discipline:** Every phase below lands cleanly on **current inline-manifest upstream Lance without implementing Manifest LSM or any new storage engine**. Each phase is decomposed into PR-sized units that deliver immediate standalone value (bug fixes, $O(N) \to O(1)/O(K \log N)$ latency and RAM reductions, or structural cleanup) while progressively eliminating all 305 direct manifest-fragment accesses and sealing the external-storage seam.

---

## 1. Migration Dependency Graph & Rollout Overview

```mermaid
flowchart TD
    P0["Phase 0: Independent Upstream Correctness Prerequisites<br/>(lance core bugs + invariant fixes)"]
    P1["Phase 1: Zero-Risk Materialization Eliminations & Dead Code<br/>(O(N*K) -> O(K log N), .version_id(), header-only reads)"]
    P2["Phase 2: SnapshotSummary Enrichment & Internal Read Contract<br/>(TableStorage / TableState / TableView on inline manifests)"]
    P3["Phase 3: Decouple Read, Query, Index, RowID & Binding Hot Paths<br/>(Scanner, FilteredRead, prefilter, RowId spans, PyO3/JNI)"]
    P4["Phase 4: Decouple Commit, Seal, Conflict & Staged Transactions<br/>(FragmentDelta, O(K) seal/flags, WorkingFragments overlay)"]
    P5["Phase 5: External Fragment Storage Seam & Verification Gates<br/>(ManifestFragments enum, fail-loud guard, cold_open/budget gates)"]
    SP["Separate Track: lance-spark Catch-Up<br/>(8.0.0-beta.9 -> 17.0.0-beta.2+ JNI adoption & Spark fixes)"]

    P0 --> P1
    P1 --> P2
    P2 --> P3
    P2 --> P4
    P3 --> P5
    P4 --> P5
    P0 -.->|"JNI bug fixes + nativeVersionId()"| SP
    P1 -.->|"nativeVersionId() / getFragmentsNative"| SP
```

> **Parallelism Note:** Once **Phase 2** lands the narrow internal contract on `TableStorage`/`TableState`/`TableView` (backed by existing inline manifests), **Phase 3 (Read/Query/Index/RowID/Bindings)** and **Phase 4 (Commit/Seal/Conflict/Staged)** can proceed largely in parallel across independent crates and modules, converging at **Phase 5** to flip the type-level `ManifestFragments` seam and enforce zero-materialization gates. The **`lance-spark` Catch-Up Track** is completely independent of Phases 2–5 and can ship immediately after Phase 0/1 JNI fixes (most target APIs already exist in `lance 17.0.0-beta.2`).

### High-Level Phase Summary

| Phase | Track | PRs | Primary Crates Touched | Census Footprint Retired | Public API Impact | Standalone Value Today (Inline Manifests) |
|---|---|---:|---|---|---|---|
| **Phase 0** | `lance` core | 4–5 | `lance-table`, `lance-table-runtime`, `lance`, `lance-jni`, `pylance` | Fixes 23 verified `lance` bugs (`BUG-LANCE-01`–`15`, `17`–`24`; `BUG-LANCE-16` deleted in PR 1A) | None (bug fixes only) | Stops silent data loss, panics, cache/bitmap desyncs, missed conflicts, and JNI sign-extension crashes |
| **Phase 1** | `lance` core | 6–7 | `lance-table`, `lance-table-runtime`, `lance`, `pylance`, `lance-jni`, `lance-namespace-impls` | Retires ~55 accidental $O(N)$ / $O(N \cdot K)$ callsites + dead code | Additive (`nativeVersionId()` in Java); deprecate 0-caller methods | Eliminates $O(N)$ `compute_fragment_offsets` on every open/commit, $O(N \cdot K)$ rebase/FRI loops, $O(V \cdot N)$ version/tag/tx reads, and gratuitous `get_fragments()` clones |
| **Phase 2** | `lance` core | 5–6 | `lance-table`, `lance-table-runtime`, `lance` | Establishes `SnapshotSummary` + `TableView`/`TableState` contract; removes direct `pub manifest` mutations | Internal-only (`pub(crate)` / `#[doc(hidden)]`); deprecates direct `pub manifest` mutation | Eliminates `row_visibility_cache` $O(N)$ proto-hashing, eager `fragment_bitmap` rebuilds, and $O(N)$ overlay/deletion checks on every query |
| **Phase 3** | `lance` core | 6–8 | `lance-table-runtime`, `lance`, `pylance`, `lance-jni` | Migrates ~140 read/query/index/RowID/binding callsites (Areas 5–8, 10) | Additive opt-ins (e.g., Python `without_serialized_manifest` / ID-based APIs); zero removals | Eliminates `FilteredReadExec` eager DV barrier, $\Theta(F^2)$ pagination, whole-table `RowIdIndex` on small takes, per-query `prefilter` clones, and $O(K \cdot N)$ Python pickling |
| **Phase 4** | `lance` core | 5–6 | `lance-table`, `lance-table-runtime`, `lance` | Migrates ~80 commit/seal/conflict/staged callsites (Areas 3–4) | Internal-only (`WorkingFragments::into_delta`, `FragmentDelta`, `with_working_overlay`) | Cuts per-commit >15× full-$N$ fan-out to $O(K)$, unlocks `encoded_fragments` protobuf reuse on V2 commits, removes $O(N)$ staged clones |
| **Phase 5** | `lance` core | 2–3 | `lance-table`, `lance-table-runtime`, `lance` | Seals remaining Cat A∪B direct accesses behind `ManifestFragments` | Deprecates/guards raw `Manifest::fragments` field access; fails loud on `External` | Compile-time & test-time guarantee against silent empty-`Vec` corruption; Manifest LSM plugs in with zero caller churn |
| **Spark Track** | `lance-spark` | 3–4 | `lance-spark-base`, `lance-spark-3.{4,5}` | Retires all 6 `Dataset.getFragments` calls in `lance-spark` | Internal connector refactor | Fixes critical `ZonemapFragmentPruner` silent data loss, removes buggy `UpdateColumnsBackfill` $O(N)$ JNI round-trip, cuts Spark planning JNI cost by >100× |

---

## 2. Crate Boundary & Contract Anchor (Aligned with `MINIMAL_READ_CONTRACT.md`)

Verified via `cargo +1.98.1 metadata --no-deps --format-version 1` (`notes/00_callsite_census.md` §1):
- **`lance-table`** *(depended on by `lance-table-runtime`, `lance`, `lance-index`, `pylance`, `lance-jni`, `lance-tools`, `lance-namespace-impls`)*:
  - Owns pure wire codecs, `ManifestHeader`, `io::manifest::read_manifest_header`, `SnapshotSummary`, `ManifestFragments::{Inline(Arc<Vec<Fragment>>), External(FragmentCatalogRef)}`, fail-loud `Manifest::inline_fragments() -> Result`, `FragmentProjection`, `FragmentStreamOptions`, `FragmentCursorStart`, `FragmentRowSlice`, `FragmentRowIdSource`, and `WorkingFragments::into_delta() -> FragmentDelta`.
  - Must **NOT** depend on `DSMetadataCache`, `TableSession`, or runtime I/O state.
- **`lance-table-runtime`** *(sole direct normal dependent in the entire repo: **`lance`**)*:
  - Owns stateful, cached fragment resolution directly on existing **`TableStorage`**, **`TableState`**, and **`TableView`** (NO premature public `FragmentStore` trait or parallel `MetadataClient` facade!):
    - Header/summary: `TableStorage::read_manifest_header(loc)`, `TableView::{version_id, summary, fragment_bitmap, deleted_fragment_bitmap, overlaid_fragment_bitmap}`.
    - Point/batch/historical: `TableView::{load_fragment(id, proj), load_fragments(ids, proj)}`, `TableState::load_fragments_at(version, ids, proj)`.
    - Offsets/RowIDs/Streaming: `TableView::{resolve_row_offsets, fragment_start_offsets, resolve_physical_positions, find_fragments_for_row_ids, stream_fragments(opts)}`.
    - Staged overlay & delta commits: `TableView::with_working_overlay(&WorkingFragments)`, delta-based commit/seal/publish/flag/index-maintenance accepting `(&ManifestHeader, &FragmentDelta)`.
- **`lance`** *(and bindings `pylance`, `lance-jni`, `lance-tools`, `lance-namespace-impls`)*:
  - Thin DataFusion/Index/Cleanup/Staged facade consuming ONLY `TableView`/`TableState`/`TableStorage` methods — zero direct reads or mutations of `manifest.fragments` or `table_state.fragment_bitmap`.

---

## 3. Detailed Phase-by-Phase Migration Plan (`repos/lance`)

### Phase 0: Independent Upstream Correctness Prerequisites

**Goal:** Fix verified correctness bugs in upstream `lance @ 8a258ddbc` that break metadata invariants, cause silent data corruption/wrong results, poison caches/bitmaps, or break JNI fragment IDs — **before** relying on those invariants for `SnapshotSummary`, `FragmentDelta`, or external fragment resolution.

#### PR Breakdown
- **PR 0A — Manifest, Checkout & Summary Invariants (`lance-table`, `lance-table-runtime`)**:
  1. **`TableView::checkout_by_ref` discarded `ManifestLocation` refresh (`BUG-LANCE-17`)** (`rust/lance-table-runtime/src/table.rs:499-507, 540`): Pass `&mut manifest_location` instead of `&mut manifest_location.clone()` so `size` and `e_tag` are preserved on non-tagged checkouts (prerequisite for Phase 2 `row_visibility_cache` and `already_checked_out` ETag fast paths).
  2. **`Manifest::summary()` overlay & uncounted-deletion bugs (`BUG-LANCE-15`)** (`rust/lance-table/src/format/manifest.rs:725-762`): Iterate `f.referenced_lance_files()` (including overlays) and accumulate `total_data_file_rows` directly from `f.physical_rows` instead of `total_rows + total_deletion_file_rows` (prerequisite for Phase 2 `SnapshotSummary` correctness).
  3. **`TableState::fragment_bitmap` desync guard & `blob/clone.rs` stale cache (`BUG-LANCE-03`)** (`rust/lance-table-runtime/src/table.rs:736-761, 921`; `rust/lance-table-runtime/src/blob/clone.rs:314-319`; `rust/lance/src/dataset/fragment.rs:633-637`): Guard `find_fragment`/`find_fragments`/`fragment_bitmap` with `is_same_manifest` (or stop mutating `pub manifest` directly in `fragment.rs:636` and `blob/clone.rs:319`, also fixing `blob/clone.rs` leaving `metadata_cache` prefixed by `source.uri`).
  4. **`TableView::get_transactions` off-by-one & external-store error variant (`BUG-LANCE-18`)** (`rust/lance-table-runtime/src/manifest.rs:1365-1388`): Return empty `Vec` on `recent_transactions == 0`, handle `version_id == 0` without underflow, and terminate cleanly on both `Error::DatasetNotFound` and `Error::NotFound`.
  5. **`FileFragment::validate()` dead ascending field-ID check (`BUG-LANCE-09`)** (`rust/lance-table-runtime/src/fragment.rs:253-273`): Make `let mut last = -1;` and update `last = *field_id;`.

- **PR 0B — Transaction & Conflict Resolution Correctness (`lance-table`, `lance-table-runtime`)**:
  1. **V1 `Operation::ReserveFragments` unchecked `u32` overflow & empty-table off-by-one (`BUG-LANCE-01`)** (`rust/lance-table/src/transaction/manifest_build.rs:2265-2267`, aligned with `rust/lance-table-runtime/src/optimize/commit.rs:140-146` and V2 `apply.rs:2128-2134`): Use `checked_add`, return error on overflow, leave `max_fragment_id` unchanged on `num_fragments == 0`, and handle `None => Some(num_fragments - 1)` consistently with V2 `ReserveFragmentIds`.
  2. **V2 Footprint `Window::live` stripping spilled row-lineage files (`BUG-LANCE-02`)** (`rust/lance-table/src/transaction/action/footprint/window.rs:210-236, 280-303`): Preserve negative row-lineage field IDs (`ROW_ID_FIELD_ID = -3`, `ROW_CREATED_AT_VERSION_FIELD_ID = -4`, `ROW_LAST_UPDATED_AT_VERSION_FIELD_ID = -5`) in `is_live` so `Part::DataFiles` and `Part::RowVersions` detect concurrent mutations to spilled lineage `DataFile`s.
  3. **`TransactionRebase::finish_delete_update` duplicate fragment in `updated_fragments` + `removed_fragment_ids` (`BUG-LANCE-10`)** (`rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:211-214, 257-263`): Filter `new_deleted_frag_ids` out of `updated_fragments` when appending them to `removed_fragment_ids`/`deleted_fragment_ids`.

- **PR 0C — Query, Count, Index Stats, Blobs & Tracked-Files Correctness (`lance`, `lance-table-runtime`)**:
  1. **Legacy `writer_version == None` / untrusted `physical_rows` guards**:
     - `rust/lance/src/io/exec/count_pushdown.rs:107-285` & `rust/lance/src/io/exec/count_from_mask.rs:303-327, 439-475` (**`BUG-LANCE-04`**, **`BUG-LANCE-19`**): `safe_metadata` at L444 skips `num_deleted_rows` at L312, but L456-462 still hard-errors on `physical_rows.is_none()` and L310/L326 still trust untrusted `physical_rows` when `writer_version.is_none()`; also add `find_present_fragment` fallback for unsorted manifests at `count_pushdown.rs:205-214`.
     - `rust/lance/src/dataset/scanner/metadata.rs:506-528` (**`BUG-LANCE-20`**): `scalar_hit_counter` checking `writer_version.is_some()`.
     - `rust/lance/src/io/exec/filtered_read.rs:4127-4144` & `rust/lance/src/io/exec/scan.rs:1185-1235` (**`BUG-LANCE-21`**): return `Precision::Absent` rather than hard-erroring on missing `num_rows()`, and do not mark untrusted legacy counts `Precision::Exact`.
     - `rust/lance/src/index/statistics.rs:32-48, 678-684` (**`BUG-LANCE-12`**): prevent `total_rows - num_indexed_rows` integer underflow on legacy manifests.
  2. **Index statistics, vector sampling & unsorted-manifest lookups**:
     - `rust/lance/src/index/statistics.rs:244-297` (**`BUG-LANCE-11`**): `IndexDescriptionImpl::try_new` sums `rows_indexed` over deduplicated `indexed_fragments` and inspects only covered fragments so unrelated unindexed legacy fragments cannot break `describe_indices()`.
     - `rust/lance/src/index/vector/hamming.rs:514-539` (**`BUG-LANCE-06`**): use `dataset.count_rows(None)` instead of summing `physical_rows` ignoring deletions.
     - `rust/lance/src/index/vector/ivf/builder.rs:91-130` (**`BUG-LANCE-05`**): `load_precomputed_partitions` keyed by `HashMap<u32, Vec<i32>>` instead of indexing `Vec` by `addr.fragment_id() as usize`.
     - `rust/lance/src/index/provenance/{fts.rs:142-153, receipt.rs:120-140}`, `rust/lance/src/index/optimize/zonemap.rs:62`, `rust/lance-table-runtime/src/optimize/planning.rs:1795-1798` (**`BUG-LANCE-19`**): route through `find_fragment()` / handle unsorted legacy manifests.
  3. **`Dataset::tracked_files` inherited index `base_id` (`BUG-LANCE-08`)** (`rust/lance/src/dataset/files.rs:704-711, 736-762`): Pass `manifest.base_paths` into `IndexLister` and resolve `IndexMetadata::base_id`.
  4. **`take_blobs_by_indices` tombstone leak (`BUG-LANCE-23`)** (`rust/lance-table-runtime/src/blob/read/selection.rs:84`, `rust/lance-table-runtime/src/take/offsets.rs:111`): Reject or filter `TOMBSTONE_ROW` addresses instead of surfacing internal tombstone row addresses.

- **PR 0D — JNI & Binding Safety Bugs (`java/lance-jni`, `java/src/main/java`, `python/src`)**:
  1. **Java/JNI `u32` fragment ID sign-extension (`BUG-LANCE-07`)** (`java/lance-jni/src/blocking_dataset/read.rs:358`, `java/lance-jni/src/fragment.rs:91, 429, 502, 567, 772`, `java/src/main/java/org/lance/Fragment.java:144, 186, 244, 303`): Cast `fragment_id as u32 as usize` consistently (matching `blocking_scanner.rs:411` and `overlay_writer.rs:56`).
  2. **Java `Dataset.getFragment(int)` locking & null safety (`BUG-LANCE-14`)** (`java/src/main/java/org/lance/Dataset.java:3014-3017`, `Fragment.java:64`) and **`FragmentMetadata` primitive `long physicalRows` unboxing NPE (`BUG-LANCE-13`)** (`FragmentMetadata.java:38, 152, 164`).
  3. **Java `ManifestSummary.fromMetadata` silent `"0"` default (`BUG-LANCE-22`)** (`ManifestSummary.java:83-91`): Distinguish missing metadata keys (`OptionalLong` or validation error) so missing `total_rows` cannot silently produce `COUNT(*) == 0` (also compounding with `Manifest::summary()` / `BUG-LANCE-15` fixed in PR 0A).
  4. **Python `debug.list_transactions` version-loop defects (`BUG-LANCE-18`)** (`python/src/debug.rs:117-143`, same 3 defects as `get_transactions` in PR 0A: `limit == 0` off-by-one, `version == 0` underflow, unhandled `Error::NotFound`) and **`PyRewriteResult::__repr__` duplicate `original_fragments` (`BUG-LANCE-24`)** (`python/src/dataset/optimize.rs:510-511`).

- **Prerequisites / Dependencies:** None (can begin immediately).
- **Public API Impact:** None (bug fixes only; Java `ManifestSummary` keeps compatible accessors while adding explicit presence check or safe fallback).
- **Verification Gates:** Unit & regression tests for every bug (specifically: empty-table & `u32::MAX` `ReserveFragments`, spilled-lineage `Window::live` conflict test, full-fragment concurrent delete rebase test, `checkout_by_ref` ETag preservation assertion in `cold_open_tests.rs`, JNI fragment ID `u32::MAX - 1` round-trip test, `load_precomputed_partitions` post-compaction test).
- **Rollback / Blast Radius:** Low; each PR is isolated to narrow local logic with zero format changes.

---

### Phase 1: Zero-Risk Materialization Eliminations & Dead Code Removal

**Goal:** Eliminate every accidental $O(N)$ / $O(N \cdot K)$ loop, dead O(N) computation, gratuitous `get_fragments()` clone, and O(V·N) full-manifest decode that can be fixed **today** using existing APIs or a single minimal header-only reader — delivering immediate, dramatic wins on current inline manifests.

#### PR Breakdown
- **PR 1A — Delete Dead `compute_fragment_offsets` & Zero-Caller Public Methods (`lance-table`, `lance-table-runtime`)**:
  - Remove eager `compute_fragment_offsets` (`rust/lance-table/src/format/manifest.rs:150, 224, 260, 1413`), eliminating an $O(N)$ pass + `Vec<usize>` allocation on **every** manifest open and commit.
  - Deprecate/remove 0-production-caller methods (`notes/01_core_lifecycle.md` §6.2): `Manifest::fragments_by_offset_range` (`manifest.rs:681` — **`BUG-LANCE-16`**, returns `[]` / underflows `idx - 1` on empty or `idx == 0`) and `Manifest::fragments_since` (`manifest.rs:650`). Collapse `Table::with_manifest_view` (`table.rs:1342`, 1 production caller at `rust/lance-table-runtime/src/frag_reuse/history.rs:284`) into `base.view().with_manifest_view(...)` (`table.rs:389`).
  - Remove dead `target_ids` allocation in `rust/lance-table/src/transaction/manifest_build.rs:1389-1391`.

- **PR 1B — Eliminate O(N) `.version().version` & `latest_manifest()` Traps + Add Java `nativeVersionId()` (`lance`, `pylance`, `lance-jni`, `java`)**:
  - Replace `.version().version` (which triggers O(N) `Manifest::summary()`) with O(1) `.version_id()` at:
    - `rust/lance/src/dataset/cleanup.rs:897`
    - `rust/lance/src/dataset/expire.rs:220`
    - `rust/lance/src/dataset/delta.rs:230, 754, 760`
    - `python/src/debug.rs:131`
  - Replace `self.latest_manifest().await?.version` with `self.latest_version_id().await?` in `Dataset::restore_with_transaction_properties` (`rust/lance/src/dataset.rs:1298`).
  - Bind `Dataset::version_id()` as `nativeVersionId()` in `java/lance-jni/src/blocking_dataset/read.rs` and route `Dataset.version()` (`java/src/main/java/org/lance/Dataset.java:1498`) and `checkoutVersion` (`L2736`) through it — eliminating an $O(N)$ `ManifestSummary` + `TreeMap` JNI round-trip on every `dataset.version()` call in Java & Spark!

- **PR 1C — Eliminate Accidental $O(N \cdot K)$ and Known-ID $O(N)$ Scans in Commit, Rebase, FRI, Write & Compaction (`lance-table`, `lance-table-runtime`, `lance`)**:
  - `rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:139-150` (`finish_delete_update`, $O(N \cdot K) \to O(K \log N)$ via `find_present_fragment`) and `L323-328` (`finish_data_overlay`, $O(N \cdot K) \to O(K \log N)$) and `L466-542` (`finish_create_index`: diff only fragments in `new_index.fragment_bitmap`).
  - `rust/lance-table-runtime/src/commit/conflict_resolver/init.rs:654-662` (`initial_fragments_for_rebase`: iterate `modified_fragment_ids` + `find_present_fragment`).
  - `rust/lance-table-runtime/src/commit/lineage.rs:134-144, 183-189` (`load_attempt_lineage`, `load_last_updated_at_lineage`: use `find_fragments` instead of linear filter; L214,227 guard with `FLAG_SPILLED_ROW_LINEAGE` & `FLAG_DELETION_FILES`).
  - `rust/lance-table-runtime/src/write/column_rewrites.rs:45-51` & `rust/lance-table-runtime/src/write/deletions.rs:326` (look up `needed_ids` / `by_fragment` keys via `view.find_fragment(id)` instead of scanning all $N$ fragments).
  - `rust/lance-table-runtime/src/frag_reuse/history.rs:913, 941` ($O(K \cdot N) \to O(K \log N)$ via `find_fragment`/`find_present_fragment`), `L604-608` (reuse `base.fragment_bitmap()`), `frag_reuse/coverage.rs:59-64` (use `dataset.fragment_bitmap()`), `frag_reuse/rewrite.rs:277-282` (use `dataset.fragment_bitmap()` + `find_fragment` instead of building both $O(N)$ `HashSet` + `HashMap`).
  - `rust/lance-table-runtime/src/optimize/planning.rs:1266-1270` (`plan_explicit_groups`: look up only explicit group IDs via `view.find_fragment(id)` instead of cloning all $N$ `FileFragment`s into a `HashMap`).
  - `rust/lance-table-runtime/src/blob/clone.rs:351-358` ($O(F^2) \to O(F)$ via `HashMap` of `rewritten`).
  - `rust/lance-table/src/transaction/manifest_build.rs:1874-1875` (`DataOverlay`: targeted `find_present_fragment` instead of $O(N)$ `HashSet`) and `L1959-1984` (check only newly added fragment IDs against `original_indices`, $O(K)$ instead of $O(N)$ on every commit).

- **PR 1D — Eliminate Accidental $O(N)$ Clones & Scans in Query, Index, Schema Evolution, Namespace & Bindings (`lance`, `pylance`, `lance-jni`, `lance-tools`, `lance-namespace-impls`)**:
  - **Query & Index hot paths:**
    - `rust/lance/src/index/prefilter.rs:383-411, 456-474, 496-500, 551-556`: replace `HashMap<u32, &Fragment>` with `fragment_bitmap()` + `find_fragment`, and replace all 3 `dataset.get_fragments()` calls with `get_fragments_from_ids` / `get_existing_fragments_from_ids`.
    - `rust/lance/src/io/exec/scalar_index.rs:958-962` (`AddressFilterState::new`), `index_join.rs:384-392`, `count_from_mask.rs:292, 439-443`, `count_pushdown.rs:194, 365`, `filtered_read/budgeted.rs:394` (`initial_fragment_estimate`), `prefilter_union.rs:175-199`, `knn.rs:2256-2290`, `scanner.rs:963-971`, `scanner/source.rs:861`, `scanner/vector.rs:1957-1987`, `blob/read/selection.rs:84`: replace `get_fragments()` / full-table `HashMap`s with `find_fragment(id)` / `find_fragments` / `table_view().row_offsets_to_row_addresses()`.
    - `rust/lance/src/index/loading.rs:2752-2789` (`unindexed_fragments`, `indexed_fragments`: compute bitmap difference / iterate bitmap + `find_fragments`, eliminating $O(S \cdot N)$), `index/append.rs:115-136, 572, 2706`, `index/optimize.rs:339, 550, 1434-1440` (`pack_split_index`), `index/create.rs:1443` (`fragment_bitmap().contains`), `index/fts_covering.rs:1017-1027` (hoist `overlaid_fragments` out of $F \times S$ loop), `index/vector/dedup.rs:295, 325`, `index/scalar/zonemap.rs:307`, `dataset/optimize/remapping.rs:757, 921`, `index/provenance/staged_v0.rs:268, 726`.
  - **Lifecycle, maintenance & namespace:**
    - `rust/lance/src/dataset.rs:3087-3106` (remove double clone in `get_fragment_metadata_from_ids`), `L3307, 3355` (`num_small_files`, `validate`), `L3933-3935` (`collect_paths`: precompute blob field IDs once), `dataset/statistics.rs:136, 246` (drop `fragments.as_ref().clone()`; guard `overlaid_fragments` with `FLAG_UNSTABLE_DATA_OVERLAY_FILES`), `dataset/delta.rs:520-525` (`iter_fragments`), `dataset/schema_evolution.rs:680` (skip `get_fragments()` on `AllNulls`), `dataset/cleanup/managed_blobs.rs:767`, `cleanup/locations.rs:224` & `cleanup/branches.rs:311` (use `TableStorage` instead of `with_manifest_view`), `lance-tools/src/dataset.rs:170`.
    - `rust/lance-namespace-impls/src/dir/namespace.rs:1825-1831` (`DirectoryNamespace::get_table_stats` unbounded `try_join_all` materialization hotspot): fast-path `fragment.num_rows()` via `iter_fragments()` and bound legacy fallback with `buffer_unordered(io_parallelism)`.
  - **Bindings (`pylance`, `lance-jni`):**
    - `java/lance-jni/src/blocking_dataset/read.rs:90-95`: use `iter_fragments()` instead of `get_fragments()` + double-clone in `getFragmentsNative`.
    - `python/src/dataset.rs:3570-3586`: iterate `candidates` bitmap + `get_fragment(id)` for filtered `get_fragments(filter=...)`.
    - `python/python/lance/dataset.py:5106-5114`: use `count_fragments() != 1` instead of calling `get_fragments()` twice.
    - `python/python/lance/sampler.py:512-544, 589-596`, `_dataset/sharded_batch_iterator.py:115`, `indices/builder.py:408`: use unscoped `scanner()`, `fragment_ids()` sharding, and pass `None` to Rust `do_transform_vectors`.

- **PR 1E — Header-Only Manifest Reader (`lance-table::io::manifest::read_manifest_header` & `TableStorage::read_manifest_header`)**:
  - Generalize the protobuf wire-tag skipper currently trapped in `admitted_index_section.rs` into **`lance_table::io::manifest::read_manifest_header`** returning **`ManifestHeader`** (skipping tag `2` `fragments` completely!).
  - Expose **`TableStorage::read_manifest_header(location)`** in `lance-table-runtime` and migrate all $O(V \cdot N)$ / header-only callers:
    - `rust/lance-table-runtime/src/table.rs:986, 1145` (`version_as_of_matching`, `versions_with_options` when summary is persisted / header fields only)
    - `rust/lance-table-runtime/src/manifest.rs:1305, 1379` (`read_version_transaction`, `get_transactions`)
    - `rust/lance-table-runtime/src/builder.rs:761` (`load_tag`)
    - `rust/lance-table-runtime/src/refs/target.rs:122` (`verify_tag_target`)
    - `rust/lance-table-runtime/src/optimize/planning.rs:2667` (`index_fragment_coverage` reading `max_fragment_id`)
    - `rust/lance/src/dataset.rs:4590` (`holds_readable_manifest`)
    - `rust/lance/src/dataset/cleanup/inspection.rs:430` (`resolve_thinning_anchor`) & `cleanup/branches.rs:110, 126` (`expiring_branch_sources`)

- **Prerequisites:** Phase 0 (especially PR 0A `checkout_by_ref` & `Manifest::summary`).
- **Public API Impact:** Minimal/additive: deprecates 0-caller `Manifest::fragments_by_offset_range` and `fragments_since`; adds `nativeVersionId()` in Java JNI.
- **Verification Gates:** Benchmark/unit assertions on `cold_open_tests.rs` (verify `versions()`, `get_transactions()`, `load_tag()`, and `restore()` decode 0 fragment protos and preserve 1-RTT suffix-GET bounds); existing `lance` + `lance-table-runtime` + `pylance` + `lance-jni` suites pass.
- **Rollback / Blast Radius:** Very low; every PR is self-contained and directly revertible.

---

### Phase 2: `SnapshotSummary` Enrichment & Sealing `Manifest.fragments` Behind `TableState`/`TableView`

**Goal:** Persist/maintain compact snapshot-level summaries so Class 1 callers never scan fragments, introduce the full minimal internal read contract on existing `TableStorage`/`TableState`/`TableView` (initially backed by inline `Manifest.fragments`), and eliminate direct `pub manifest` mutations.

#### PR Breakdown
- **PR 2A — `SnapshotSummary` & `snapshot_digest` (`lance-table`, `lance-table-runtime`)**:
  - Extend `ManifestSummary` into **`SnapshotSummary`** in `lance-table` carrying:
    - Existing totals (`total_fragments`, `total_rows`, `total_data_files`, `total_files_size`, `total_deletion_files`, `total_deletion_file_rows`, `total_data_file_rows`), plus `total_physical_rows: Option<u64>`, `total_live_rows: Option<u64>`, `has_unique_fragment_ids: bool`, `all_fragments_have_physical_rows: bool`.
    - Compact presence bitmaps / refcounts: `deleted_fragment_bitmap`, `overlaid_fragment_bitmap`, feature-flag & file-version refcounts (`v1_file_count`, `v2_file_count`, `non_default_version_file_count`, `fragments_missing_file_sizes`), and `snapshot_digest` (replaces `TableState::row_visibility_cache`'s $O(N)$ `pb::DataFragment::encode_to_vec()` hashing at `table.rs:337-342` and `same_read_snapshot`'s $O(N)$ fragment compare at `commit/transactions.rs:450-488`).
  - Initially compute `SnapshotSummary` once on `Manifest` decode (or incrementally on commit in Phase 4) and expose **`TableView::summary(&self) -> &SnapshotSummary`**; add optional protobuf persistence in `ManifestHeader` (forward/backward compatible; derived fallback for older manifests).

- **PR 2B — Lazy Bitmaps on `TableState` & Narrow `TableView` Read Contract (`lance-table`, `lance-table-runtime`)**:
  - Make `fragment_bitmap`, `deleted_fragment_bitmap`, and `overlaid_fragment_bitmap` **lazy (`OnceLock` / async lazy)** on `TableState` instead of eagerly rebuilding `fragment_bitmap` in `TableState::new` (`table.rs:173`) and `update_fragment_and_base_state` (`table.rs:265`).
  - Define pure contract types in `lance-table`:
    - `FragmentProjection::{Header, Files { field_ids, include_overlays, lineage }, Full}`
    - `FragmentStreamOptions` (`projection`, `start: FragmentCursorStart::{Beginning, Ordinal, AfterFragmentId}`, `include_ids`/`exclude_ids`, `only_with_deletions`/`only_with_overlays`)
    - `FragmentRowSlice`, `FragmentRowIdSource`
  - Implement the narrow internal read operations directly on existing **`TableView`** and **`TableState`** (backed by inline `Manifest.fragments` in this phase; **zero new public `FragmentStore` trait**):
    - `TableView::{version_id, summary, fragment_bitmap, deleted_fragment_bitmap, overlaid_fragment_bitmap}`
    - `TableView::{load_fragment(id, proj), load_fragments(ids, proj)}` (generalizing `find_fragment`/`find_fragments`)
    - `TableState::load_fragments_at(version, ids, proj)`
    - `TableView::{resolve_row_offsets, fragment_start_offsets, resolve_physical_positions}`
    - `TableView::find_fragments_for_row_ids(row_ids)`
    - `TableView::stream_fragments(opts)`

- **PR 2C — Migrate Class 1 Snapshot-Summary Callers & Eliminate Direct `pub manifest` Mutations (`lance`, `lance-table-runtime`)**:
  - Route all Class 1 callers (scanner empty/deletion/row-count gates in `plan.rs:1007,1142,1310`, `source.rs:1006`, `ordered.rs:888`, `vector.rs:343,362,433`, `filtered_read.rs:4011,4125`, `scan.rs:1184`, `topk_late_materialization.rs:617`, `fts/segments.rs:422`, `merge_insert/job.rs:1550,1923,3408`, `index/scalar.rs:1468`, `index/create.rs:1139,1450`, `TableView::{count_fragments, count_rows, count_deleted_rows}`) to **`TableView::summary()`** and **`deleted_fragment_bitmap` / `overlaid_fragment_bitmap`**.
  - Replace direct `pub manifest` mutation sites (`rust/lance/src/dataset/fragment.rs:635`, `rust/lance-table-runtime/src/blob/clone.rs:319`, `rust/lance/src/dataset/mem_wal/memtable/flush.rs:636`, `flush/recovery.rs:130`, `schema_evolution.rs:256`) with safe constructor/overlay methods so `TableState` and `Manifest` can never desync.
  - Retire `rust/lance/src/dataset/retrieval/*`, `merge_join/mod.rs:370`, `mem_wal/nested_btree.rs:134,186` direct `manifest.fragments` reads onto `TableView` methods (closing all 14 census gap files flagged in `#26`).

- **Prerequisites:** Phase 1 (PRs 1A, 1B, 1E).
- **Public API Impact:** Zero breaking changes to public Rust/Python/Java APIs (all new methods on `TableState`/`TableView`/`TableStorage` are internal/crate-scoped; `Dataset::manifest` field remains readable until Phase 5 deprecation).
- **Verification Gates:** Unit tests verifying `SnapshotSummary` exact parity against full-fragment fold (with deletions, overlays, legacy `writer_version == None`, and missing `physical_rows`); `cold_open_tests.rs` verifies `TableState::new` does 0 eager `fragment_bitmap` builds; `row_visibility_cache` tests verify 0 `pb::DataFragment` encodes when `e_tag` is absent.
- **Rollback / Blast Radius:** Medium-low; inline `Manifest.fragments` remains the source of truth underneath every new `TableView` method.

---

### Phase 3: Decoupling Read, Query, Index, RowID & Binding Hot Paths

**Goal:** Migrate Areas 5, 6, 7, 8, and 10 (read/query/index/compaction/RowID/bindings) off eager `Vec<Fragment>` materialization onto the Phase 2 `TableView` / `TableState` contract — eliminating the remaining read-path $O(N)$ and $\Theta(F^2)$ hotspots.

#### PR Breakdown
- **PR 3A — Windowed Streaming `FilteredReadExec`, Seekable Keyset Pagination & Projected `FragmentReader` (`lance`, `lance-table-runtime`)**:
  - Refactor `FilteredReadExec::get_or_create_plan_impl` (`rust/lance/src/io/exec/filtered_read.rs:3038-3081`) to consume `TableView::stream_fragments(FragmentStreamOptions)` in bounded `fragment_readahead` windows instead of eagerly loading all $F$ deletion vectors and cloning all $F$ `FileFragment`s before batch 1.
  - Refactor `Scanner::execute_scan_keyset_page` (`rust/lance/src/dataset/scanner/pagination_exec.rs:1944-2045`) to seek via `FragmentCursorStart::Ordinal(pt.frag_ord)` and stop once `page_limit + 1` rows are emitted (eliminating $\Theta(F^2)$ pagination clones and `validate_physical_rows` storms!).
  - Route `Scanner::plan_fragment_slices` (`scanner/split.rs:208-285`), `FragmentReader::open`, `BlobV2Locator::data_file`, `Dataset::collect_paths`, `Dataset::tracked_files` (`files.rs`), `Dataset::calculate_data_stats`, `cleanup/{inspection,locations,branches,managed_blobs}.rs`, and `DatasetDelta` through `FragmentProjection::Files { field_ids, include_overlays, lineage }` and `stream_fragments`.
  - Decouple `FragmentReadContext` / `FragmentOpenCache` (`read_context.rs:673`, `open_cache.rs:98`) from pinning full `Arc<Manifest>` (anchor on `Arc<ManifestHeader>` / `ReadMetadata::Standalone` so open readers don't pin $N$ fragments in RAM!).

- **PR 3B — Query Prefilter, Overlay Visibility, Index Stats/Optimize/Provenance & Compaction Planning (`lance`, `lance-table-runtime`)**:
  - Migrate `DatasetPreFilter::classify_deletion_and_ownership_state` (`prefilter.rs:368-412`), `IndexVisibility` (`visibility.rs:48-154`), `fragment_pruning.rs:204`, `ordered_index_scan.rs:691`, `scanner/{source,fts,minhash,ordered}.rs`, `fts_covering.rs:1017`, `index/scalar.rs:1468`, and `index/optimize.rs:870` onto `deleted_fragment_bitmap` & `overlaid_fragment_bitmap` (0 fragment loads on the 99% non-overlaid path!).
  - Migrate `IndexDescriptionImpl::try_new` (`index/statistics.rs:244`), `gather_fragment_statistics` (`L649`), `pack_split_index` (`index/optimize.rs:1434`), `consolidate.rs:718`, `zonemap.rs:698`, `index/append.rs`, and `dataset/optimize/remapping.rs` onto `TableView::load_fragments(ids, FragmentProjection::Header)` and `stream_fragments`.
  - Migrate `CompactionPlanner::plan_rewrites` (`optimize/planning.rs:1786-1845`) and `column_layout_stats` (`column_layout.rs:130`, `compaction_stats.rs:41`) onto `stream_fragments(FragmentStreamOptions { exclude_ids, .. })` with early stop on `source_budget`.
  - Migrate historical provenance checks (`commit/index.rs:645, 749`, `index/provenance.rs:488, 2318`) onto `TableState::load_fragments_at(version, ids, proj)` instead of `checkout_version` + full-table `HashMap`s.

- **PR 3C — Unified Span-Indexed Row-ID & Row-Offset Resolution (`lance-table`, `lance-table-runtime`, `lance`)**:
  - Route **all** whole-table `get_row_id_index` callers (`row_ids_to_row_addrs` at `dataset/rowids.rs:880`, `TakeExec` at `io/exec/take.rs:224`, `AddRowAddrExec` at `io/exec/rowids.rs:187`, `Table::take_rows` for $\ge 2$ IDs at `rowids/take.rs:323`, legacy FTS at `fts/segments.rs:196,223,240` & `search_after.rs:287`, and `RowStreamRead::load_stable_row_id_fragments` at `filtered_read.rs:861,3443`) through **`TableView::find_fragments_for_row_ids(row_ids)`** backed by persisted/cached `(min_row_id, max_row_id, fragment_id)` spans.
  - Eliminate the uncached per-call $O(F)$ validation scan in `try_resolve_inline_take_row_ids` (`dataset/rowids/resolve.rs:264-267`) by validating once when caching snapshot spans.
  - Route all Class 4 offset callers (`plan_metadata_scan_range` at `scanner/plan.rs:1078`, `load_offset_groups` at `take/offsets.rs:42`, `fragment_row_offsets_for` at `read_context.rs:339`, `LanceStream::try_new_v2` at `scan.rs:444`, `sstable_lookup.rs:246,312`, `vector/utils.rs:1175`) through **`TableView::{resolve_row_offsets, fragment_start_offsets, resolve_physical_positions}`**.
  - Stream `validate_stable_row_ids` (`rowids/validate.rs:27-138`) in bounded memory instead of collecting all `FragmentRowIds` simultaneously.

- **PR 3D — Python & Java Binding De-Materialization (`pylance`, `python/python/lance`, `lance-jni`, `java`)**:
  - **Python pickle fix (`dataset.py:376, 2129`, `fragment.py:414`, `python/src/dataset.rs:1377`)**: Stop embedding full `serialized_manifest()` in `LanceDataset.__getstate__()` by default (open workers by `(uri, version, storage_options)` with optional opt-in for small manifests) and stop `copy.copy(self)` per `get_fragment(id)` so pickling $K$ `LanceFragment`s is $O(K)$ instead of $O(K \cdot N)$!
  - **Python `fragments_of_row_ids` (`python/src/indices.rs:585-623`)**: Extract touched fragment IDs from `row_ids` / `find_fragments_for_row_ids` instead of `get_fragments()` + serial per-fragment takes across all $N$ fragments.
  - **Java JNI (`java/lance-jni/src/blocking_dataset/read.rs:156-158`)**: Route `nativeGetFragmentStatistics` / `nativeGetFragmentPlanningStatistics` through `TableView::stream_fragments(FragmentProjection::Header)` instead of direct `manifest.fragments.as_slice()`.
  - **Partial-fragment column-merge commit binding (Python & Java)**: Expose V2 `AddDataFile` / partial-fragment column-add commit helper in Python & Java so distributed engines (like Spark `AddColumnsBackfillBatchWrite`) can stop round-tripping all $N$ unmodified fragments through V1 `Operation::Merge`.

- **Prerequisites:** Phase 2 (`TableView` / `TableState` contract).
- **Public API Impact:** Zero breaking removals. Existing `Dataset::get_fragments()` / Python `get_fragments()` / Java `getFragments()` continue to work identically on inline manifests (and delegate to `stream_fragments(Full)`). Python pickle change is wire-compatible via `__setstate__` accepting `serialized_manifest = None`.
- **Verification Gates:** Memory/I/O regression tests proving: (a) `LIMIT 5` on `FilteredReadExec` loads $\le$ `fragment_readahead` deletion vectors (not $F$); (b) keyset pagination over 1k fragments does $O(1)$ fragment lookups per page; (c) `take_rows(&[id1, id2])` and `TakeExec` load only overlapping fragments, never building whole-table `RowIdIndex`; (d) Python pickling 100 `LanceFragment`s produces $O(1)$ manifest bytes.
- **Rollback / Blast Radius:** Medium; each PR (3A–3D) targets an independent subsystem and can ship/revert independently.

---

### Phase 4: Decoupling Commit, Seal, Conflict Resolution & Staged Transactions

**Goal:** Keep V2 `WorkingManifest`/`WorkingFragments`, post-build commit/seal/publish, V1 conflict resolution, and `StagedTransaction` strictly **$O(K)$ delta-based**, completely separating staged transaction semantics from physical fragment storage layout.

#### PR Breakdown
- **PR 4A — `WorkingFragments::into_delta() -> FragmentDelta` & V2 `encoded_fragments` Reuse (`lance-table`)**:
  - Add **`WorkingFragments::into_delta() -> FragmentDelta`** (`reset`, `added`, `updated`, `removed`, `dropped_fields`) in `rust/lance-table/src/transaction/action/apply/working_fragments.rs`.
  - In `WorkingManifest::finish` (`rust/lance-table/src/transaction/action/apply.rs:840-1035`), compute `changed_fragment_ids` directly from `FragmentDelta` and pass `Some(changed_fragment_ids)` (instead of `None` at L970!) into `Transaction::assemble_manifest` — **immediately unlocking protobuf `encoded_fragments` byte-range reuse for all V2 commits**!
  - Fix `check_required_fields_are_stored` (`apply.rs:2183-2203`) to iterate ONLY `delta.added ∪ delta.updated` (eliminating the $O(N)$ `HashMap` rebuild), and fix `frag_reuse_history.rs:209, 351` (`TrimFragReuse` / withdrawal) to check `has_live_fragment(dest_id)` only on FRI transition destination IDs instead of calling `live_ids()` over all $N$ fragments.
  - Eliminate `WorkingManifest::validate_step_invariants` (`apply.rs:724-810`) falling back to full `self.build_manifest()` on schema/config/clustering/FRI steps.

- **PR 4B — Delta-Driven Seal, Migrate, Feature Flags, Storage Contract & Index Maintenance (`lance-table`, `lance-table-runtime`)**:
  - Refactor the post-build commit pipeline to accept **`(&ManifestHeader, &FragmentDelta)`** (updating `SnapshotSummary` refcounts & watermarks incrementally in $O(K)$ instead of running >15 full-$N$ scans on every commit!):
    - `migrate_manifest` (`commit/migration.rs:48-130`): check only `delta.added ∪ delta.updated` once `summary.fragments_missing_file_sizes == 0`.
    - `seal_manifest_after_migration` (`manifest_seal.rs:27-176`) & `validate_non_reusable_field_id_*` (`validate.rs:474, 525-545, 572`): validate only `delta.added ∪ delta.updated` against `ManifestHeader` watermarks.
    - `apply_feature_flags` & `validate_data_overlay_files` (`feature_flags.rs:609-745, 947-967`): update reader/writer flags from `SnapshotSummary` refcounts + delta pre/post-image diff (eliminating 7× full-$N$ scans!).
    - `check_manifest_storage_version_for_commit` & `finalize_manifest_storage_version` (`storage_contract.rs:18-120`): validate only `delta.added ∪ delta.updated` files once (eliminating 2× full-$N$ file scans!).
    - `update_max_fragment_id` & `update_max_field_id` (`manifest.rs:534, 641`): advance watermarks from `delta.added ∪ delta.updated` in $O(K)$.
    - `Transaction::retain_relevant_indices` (`index_maintenance.rs:830-895`): subtract `delta.removed` from index bitmaps in $O(K)$ instead of building a full-$N$ `RoaringBitmap` (and short-circuit when `indices.is_empty()` or `delta.removed.is_empty()`).
    - `rederive_mem_wal_coverage` (`manifest_build.rs:591-597`): consume `TableView::fragment_bitmap()` instead of scanning all $N$ fragments.
    - `apply_range_segments` (`manifest_build.rs:179-208`): update byte-range cache directly from `delta` without hashing all $N$ pointers.

- **PR 4C — V1 Targeted Commit & V2 `Footprint::Window` Over `TableView` (`lance-table`, `lance-table-runtime`)**:
  - Have `WorkingFragments` and `Footprint::Window` (`footprint/window.rs:94-112`) resolve base fragments through a lightweight lookup closure / `TableView::load_fragment(id, Full)` instead of `Arc<Vec<Fragment>>` binary search (eliminating `WorkingFragments::from_manifest`'s $O(N)$ startup sort-check at `working_fragments.rs:226-254`!).
  - Replace legacy `Operation::Merge`'s `Part::Fragments` (`window.rs:180-183`) with targeted `FragmentExists`/`DataFiles` parts over the merge's touched fragment IDs (or retain full-compare only when `Merge` alters all fragments), and make `canonicalize_operation`/`canonicalize_non_reusable_field_ids` (`validate.rs:80, 129`) collect `retained_files` only for the fragments touched by `Merge`.
  - Produce `FragmentDelta` from V1 `Operation::{Append, Delete, Update, Rewrite, DataOverlay, DataReplacement, ReserveFragments, UpdateConfig, CreateIndex, UpdateBases, UpdateMemWalState}` so metadata-only V1 commits never clone all $N$ fragments.

- **PR 4D — Decouple Staged Transaction Semantics from Physical `Manifest.fragments` (`lance-table`, `lance-table-runtime`, `lance`)**:
  - Implement **`TableView::with_working_overlay(&WorkingFragments)`** so `StagedTransaction` (`rust/lance/src/dataset/staged.rs:175-205`) reads/scans/deletes/updates over `base_view + WorkingFragments` **without** calling `StagedChanges::built_manifest()` (`staged.rs:97-104`) or cloning untouched base fragments!
  - Refactor `build_update_passes` (`rust/lance/src/dataset/staged/update.rs:223-289`): inspect ONLY `local_ids` via `load_fragments(local_ids, Header)` to separate `local_committed_ids` vs `uncommitted_local_ids`, and configure Pass 1 via `FragmentStreamOptions::exclude_ids(uncommitted_local_ids)` (eliminating cloning all $N$ committed fragments into `committed_frags`!).
  - Deprecate/eliminate `StagedChanges::resolve_created_at_versions` (`staged.rs:141-152`) calling `working.live_fragments()` (rely on writer-carried `created_at_version_meta`, already set by `UpdateJob::execute_uncommitted` via `carry_created_at = true`, or resolve via `find_fragments_for_row_ids`).
  - Migrate `RowHistory` (`rust/lance-table-runtime/src/commit/conflict_resolver/staged_update.rs:155-340`) to **`TableState::load_fragments_at(version, ids, Header)`** instead of calling `checkout_version(before)` / `read_rebase_parent_manifest` to load full historical flat manifests.
  - Route `commit_detached_transaction` (`rust/lance-table-runtime/src/commit/detached.rs:95-210`) through the same `(&ManifestHeader, &FragmentDelta)` pipeline so detached commits share untouched metadata with `base_version` rather than rebuilding all $N$ fragments.

- **Prerequisites:** Phase 2 (especially PRs 2A & 2B). Can run in parallel with Phase 3!
- **Public API Impact:** None! `StagedTransaction`, `StagedCommitBuilder`, `StagedUpdateBuilder`, `CommitBuilder`, and `TransactionRebase` preserve their exact public signatures.
- **Verification Gates:** Commit benchmarks/assertions verifying (a) V2 1-fragment append/update/delete reuses $N - 1$ cached `encoded_fragments` byte ranges and touches $O(1)$ fragments during seal/publish; (b) multi-step `StagedTransaction` (insert + update + delete) performs 0 full-$N$ clones of committed fragments; (c) parity test asserting incremental `SnapshotSummary` + `apply_feature_flags` matches full-scan recomputation bit-for-bit across all V1/V2 operations and conflict retries (`conflict_matrix`).
- **Rollback / Blast Radius:** Medium; guarded by a debug-mode assertion comparing incremental `SnapshotSummary`/feature flags against full-scan computation across the entire existing commit & conflict-matrix test suite before removing the full-scan fallback.

---

### Phase 5: External Fragment Storage Seam & Executable Verification Gates

**Goal:** Replace the silent empty-`Vec` footgun (`pub fragments: Arc<Vec<Fragment>>`) with a type-safe inline-vs-external representation and lock in executable I/O & zero-materialization gates — leaving upstream `lance` 100% ready for Manifest LSM (or any external fragment tree backend) to plug into `lance-table-runtime` with zero caller changes.

#### PR Breakdown
- **PR 5A — `ManifestFragments::{Inline, External}` & Fail-Loud Encapsulation (`lance-table`, `lance-table-runtime`, `lance`)**:
  - Replace `pub fragments: Arc<Vec<Fragment>>` on `Manifest` (`rust/lance-table/src/format/manifest.rs:61`) with:
    ```rust
    pub enum ManifestFragments {
        Inline(Arc<Vec<Fragment>>),
        External(FragmentCatalogRef), // mirrors protos/table.proto tag 22 + bit 12
    }
    ```
    paired with fail-loud **`Manifest::inline_fragments(&self) -> Result<&Arc<Vec<Fragment>>>`** (returns `Err(Error::not_supported(...))` on `External` instead of silently returning `&[]`!).
  - Seal `pub manifest: Arc<Manifest>` on `Table` (`table.rs:49`) and deprecate direct field access on `Dataset` (`dataset.rs:282`) in favor of `Dataset::manifest_header()` / `TableView` contract methods.
  - Retire the bespoke tag-skipping parser in `read_admitted_manifest` (`admitted_index_section.rs:23-100`) by delegating to `read_manifest_header` + `SnapshotSummary` (`deleted_fragment_bitmap.is_empty() && overlaid_fragment_bitmap.is_empty()`), cleanly lifting the hard-coded tag-22 `Error::backpressure` rejection once a catalog backend is wired in.
  - Audit the remaining intentional Class 7 callers (`table_identifier_from_dataset_with_manifest`, `debug.rs:format_manifest`, `lance-tools/src/manifest.rs`, V1 flat `Operation::Overwrite`/`Merge` serializers) so each explicitly requests materialization or fails clearly on `External`.

- **PR 5B — Cold-Open, Read-Budget & Zero-Materialization Verification Gates (`lance-table-runtime`, `lance`)**:
  - Introduce a test-only `ExternalTestCatalog` (in `#[cfg(test)]`) implementing `ManifestFragments::External` over an in-memory/object-store page map that counts exact fragment-metadata reads, and extend `rust/lance-table-runtime/src/cold_open_tests.rs` and `read_budget.rs` with CI-enforced assertions:
    1. **Cold open**: Preserve all existing `cold_open_tests.rs` invariants (`test_a1_explicit_cold_open_single_suffix_get_and_warm_zero_body_bytes`: 0 `HEAD`, 1 suffix `GET`, **0 external fragment fetches**; warm reopen: 1 `HEAD`, 0 `GET`s, 0 body bytes).
    2. **Snapshot summaries & history**: `count_fragments()`, `count_rows(None)`, `version()`, `versions()`, `get_transactions()`, `load_tag()`, `restore()` -> **0 fragment reads**.
    3. **Point/batch takes**: `take_rows(&[id1, id2])`, `get_fragment(id)`, `TakeExec`, `AddRowAddrExec` -> **$O(K)$ fragment reads** (strictly bounded by touched fragments, never $N$).
    4. **Selective & windowed scans**: Indexed scalar/vector/FTS query with `LIMIT`, `FilteredReadExec` first batch, keyset pagination page -> **$O(\text{window})$ / $O(K)$ fragment reads**, bounded by `PayloadReadBudget`.
    5. **Incremental V2 & staged commits**: 1-fragment V2 `Append`/`Update`/`Delete`, `StagedTransaction` (insert + update + delete), and `RowHistory` rebase -> **$O(K)$ fragment reads and writes**.
    6. **Fail-loud guardrail test**: Calling legacy `Manifest::inline_fragments()` on an `External` snapshot returns `Err` (never `Ok(&[])`), guaranteeing zero silent data loss, flag stripping, index wiping, or missed conflicts!

- **Prerequisites:** Phases 3 & 4 complete (zero remaining unmigrated production callers of `manifest.fragments` in the 109-file census).
- **Public API Impact:** `Manifest::fragments` field becomes private/enum-backed (breaking only for external Rust callers reaching directly into `lance_table::format::Manifest.fragments`; mitigated by `Manifest::inline_fragments()` + deprecation cycle on `Dataset::manifest` field). Python & Java public APIs remain 100% source-compatible.
- **Verification Gates:** Full workspace `cargo test` + programmatic census check (mirroring `notes/00_callsite_census.md` Cat A/B patterns) verifying **0** direct unguarded `Manifest.fragments` accesses outside `lance-table/src/format/` + all 6 new `ExternalTestCatalog` gates green in CI.
- **Rollback / Blast Radius:** High compile-time touchpoint if done early, **very low risk if done last** (Phase 5A is a mechanical compiler-verified seal once Phases 1–4 have already migrated every caller).

---

## 4. Separate Track: Downstream `lance-spark` Catch-Up (`8.0.0-beta.9` → `17.0.0-beta.2+`)

`repos/lance-spark` (`1caacd2a8b7cbad84cc770facc5818f136dbda22`) is pinned to `lance.version = 8.0.0-beta.9` (`pom.xml:54`), lagging 9 major versions behind `repos/lance` (`17.0.0-beta.2`). Because `lance 17.0.0-beta.2` **already ships** primitive-array planning APIs (`getFragmentStatistics`, `getFragmentPlanningStatistics`, `candidateFragmentIds`, `LanceScanner.planSplits`), `lance-spark` can eliminate **all 6** of its `Dataset.getFragments()` calls and fix its critical correctness bugs on its own release cadence without waiting for Phases 2–5 of `lance` core:

| PR | Target `lance-spark` Files | Dependency on `lance` Core | Standalone Benefit & Correctness Fix |
|---|---|---|---|
| **SP-1 (Critical Bug Fixes — Can Land Even on `8.0.0-beta.9`!)** | `UpdateColumnsBackfillBatchWrite.java:141-154`, `LanceScanBuilder.java:332-347, 379-415`, `LanceFragmentScanner.java:92-142`, `AbstractBackfillWriter.java:125-131`, `SparkPositionDeltaWrite.java:186/207`, `FragmentAwareJoinUtils.java:76` | None (or Phase 0D `BUG-LANCE-07`/`15`/`22` JNI fixes) | **(1)** Delete buggy `dataset.getFragments()` copy-paste from `UpdateColumnsBackfillBatchWrite.java:143-146` (**`BUG-SPARK-02`**: stops false OCC conflicts, whole-table index invalidation, and $O(N)$ JNI round-trip); **(2)** Replace `pushOffset`'s `getFragments().size() == 1` with `ManifestSummary.getTotalFragments() == 1` and guard `getCountFromMetadata` against silent `0`/undercount (**`BUG-SPARK-04`**); **(3)** Route `LanceFragmentScanner` directly to `dataset.newScan(fragmentIds)` (eliminating per-task `getFragment()` JNI metadata dump); **(4)** Open `Dataset` once per task in `AbstractBackfillWriter` instead of once per fragment; **(5)** Use `Integer.toUnsignedLong` and Catalyst `ShiftRightUnsigned` for fragment IDs >= $2^{31}$ (**`BUG-SPARK-03`**). |
| **SP-2 (Bump `lance.version` to `17.0.0-beta.2+` & Adopt Primitive JNI Planning)** | `pom.xml:54`, `ZonemapFragmentPruner.java`, `LanceScanBuilder.java:219-223`, `LanceScan.java:363-392`, `LanceSplit.java:91-102`, `AddIndexExec.scala:89-107`, `FragmentAwareJoinUtils.java:193-197`, `LanceDataWriter.java:195` | `lance >= 17.0.0-beta.2` + PR 1B (`nativeVersionId()`) | **(1)** Replace `ZonemapFragmentPruner` with `Dataset.candidateFragmentIds(whereSql)` — **fixes `BUG-SPARK-01` Critical Silent Data Loss on partially indexed / overlaid tables!** **(2)** Replace `LanceSplit.planScan` -> `dataset.getFragments()` with `dataset.getFragmentStatistics()` (or `LanceScanner.planSplits(SplitOptions)` + `FragmentSlice`), cutting every Spark query's driver JNI overhead from $O(N)$ object graphs + JSON strings to 2 primitive arrays! **(3)** Replace `AddIndexExec.scala:97` and `FragmentAwareJoinUtils.java:195` `getFragments()` with `getFragmentStatistics().getIds()`. **(4)** Switch `Dataset.version()` callers to `nativeVersionId()` (0 Rust fragment scans). |
| **SP-3 (Adopt Partial-Fragment Column-Add Commit)** | `AddColumnsBackfillBatchWrite.java:144-160` | Phase 3D (Java partial-fragment `AddDataFile` / column-merge commit binding) | Retires the **final** `Dataset.getFragments()` call in `lance-spark`, eliminating $O(N)$ double JNI serialization of untouched fragments on `ADD COLUMNS` backfills and enabling full compatibility with external fragment metadata. |

### Shared JVM Contract Note (Trino / Presto / Flink)
Because `lance-trino` and other JVM connectors consume the same `org.lance:lance-core` JNI artifact:
- **PR 0D + PR 1B** (`nativeVersionId()`, `u32` fragment ID fixes, `Dataset.getFragment` locking/nullability, `ManifestSummary` missing-key safety) benefit Trino/Presto/Flink immediately with zero connector code changes.
- **PR 3D** (`stream_fragments`-backed `getFragmentStatistics` / `getFragmentPlanningStatistics` + `AsyncScanner` / `LanceScanner.planSplits` + partial-fragment commit API) guarantees that JVM coordinators and workers never trigger full-manifest materialization once external fragment storage lands.
