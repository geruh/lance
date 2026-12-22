# Independent Upstream Bugs Discovered in `lance` and `lance-spark`

This report catalogs every **directly source-verified, independent correctness bug** discovered during the metadata access & dependency audit across upstream `lance` and `lance-spark`. Every bug listed here exists in upstream production code **today**, completely independent of Manifest LSM or externally stored fragment metadata.

## Audited Repository Snapshots

| Repository | Staged Audit Checkout | Exact HEAD SHA | Version / Target | Status |
|---|---|---|---|---|
| `lance` | `C:\Users\Ra1nY\.gemini\antigravity\scratch\lance-metadata-audit\repos\lance` | `8a258ddbc05a4945ca83a018f7062a1143c7b1f0` | Workspace `17.0.0-beta.2` | Clean, read-only |
| `lance-spark` | `C:\Users\Ra1nY\.gemini\antigravity\scratch\lance-metadata-audit\repos\lance-spark` | `1caacd2a8b7cbad84cc770facc5818f136dbda22` | Targets `lance 8.0.0-beta.9` (version skew noted per bug) | Clean, read-only |
| `lance-trino` | *(not present locally)* | N/A | Shares `org.lance` Java JNI contract | Out of local checkout scope |

---

## Executive Summary

After cross-checking all **30 candidate bugs** reported across the five domain audits against the exact source files and performing 3 deduplications, 2 cross-repo splits, and 1 downgrade to operational hotspot (`30 - 3 + 2 - 1 = 28`; see [Appendix A](#appendix-a-reconciliation-deduplication-ledger--downgraded-candidates)), **28 distinct confirmed upstream bugs** remain with **zero false positives**:

| Repository | Critical | High | Medium | Low | Total Confirmed | Blockers / Prerequisites for Metadata Externalization |
|---|---:|---:|---:|---:|---:|---:|
| **`lance` (`8a258ddbc`)** | 0 | 8 | 14 | 2 | **24** | **7** (`BUG-LANCE-01`, `02`, `03`, `04`, `10`, `15`, `17`) |
| **`lance-spark` (`1caacd2a8`)** | 1 | 2 | 1 | 0 | **4** | **2** (`BUG-SPARK-01`, `02` — require adopting `lance 17.x` APIs) |
| **Total** | **1** | **10** | **15** | **2** | **28** | **9** |

### Quick Index

| Bug ID | Repo | Severity | Crate / Module | Summary | Externalization Prerequisite? |
|---|---|---|---|---|---|
| `BUG-LANCE-01` | `lance` | **High** | `lance-table` | V1 `ReserveFragments` unchecked `u32` overflow & empty-table off-by-one | **Yes** (ID watermark integrity) |
| `BUG-LANCE-02` | `lance` | **High** | `lance-table` | V2 Footprint `Window::live` strips spilled row-lineage `DataFile`s (`-3/-4/-5`) | **Yes** (V2 conflict safety) |
| `BUG-LANCE-03` | `lance` | **High** | `lance-table-runtime`, `lance` | Direct `pub manifest` mutation desyncs `TableState::fragment_bitmap` & `blob/clone.rs` cache URI | **Yes** (cache/bitmap invariant) |
| `BUG-LANCE-04` | `lance` | **High** | `lance` | `CountPushdown` + `CountFromMaskExec` crashes on missing `physical_rows` or miscounts untrusted legacy fragments | **Yes** (summary/count contract) |
| `BUG-LANCE-05` | `lance` | **High** | `lance` | `load_precomputed_partitions` indexes `Vec` by `fragment_id` (panics/corrupts after compaction/delete) | No (independent) |
| `BUG-LANCE-06` | `lance` | **High** | `lance` | `hamming_clustering_for_sample` sums `physical_rows` (ignoring deletions) as logical `take()` offset range | No (independent) |
| `BUG-LANCE-07` | `lance` | **High** | `lance-jni`, `org.lance` | Signed `int`/`long` sign-extension breaks all single-fragment JNI ops for fragment IDs `>= 2^31` | No (independent) |
| `BUG-LANCE-08` | `lance` | **High** | `lance` | `Dataset::tracked_files` ignores `IndexMetadata::base_id`, omitting inherited/cloned index files | No (independent) |
| `BUG-LANCE-09` | `lance` | **Medium** | `lance-table-runtime` | `FileFragment::validate()` ascending field-ID check is statically dead (`let last = -1;`) | No (independent) |
| `BUG-LANCE-10` | `lance` | **Medium** | `lance-table-runtime` | `finish_delete_update` leaves fully-deleted fragments in `updated_fragments` alongside `removed_fragment_ids` | **Yes** (delta/rebase consistency) |
| `BUG-LANCE-11` | `lance` | **Medium** | `lance` | `IndexDescriptionImpl::try_new` double-counts overlapping `rows_indexed` & fails on unrelated legacy fragments | No (independent) |
| `BUG-LANCE-12` | `lance` | **Medium** | `lance` | `gather_fragment_statistics` unchecked `total_rows - num_indexed_rows` underflow on legacy manifests | No (independent) |
| `BUG-LANCE-13` | `lance` | **Medium** | `lance-jni`, `org.lance` | `FragmentMetadata` unboxes `null` `Long physicalRows` into primitive `long` (NPE on legacy manifests) | No (independent) |
| `BUG-LANCE-14` | `lance` | **Medium** | `org.lance` | `Dataset.getFragment(int)` skips read lock/closed check and throws raw NPE on missing fragment | No (independent) |
| `BUG-LANCE-15` | `lance` | **Medium** | `lance-table` | `Manifest::summary()` omits overlay files & drops `physical_rows` when `num_deleted_rows` is `None` | **Yes** (`SnapshotSummary` accuracy) |
| `BUG-LANCE-16` | `lance` | **Medium** | `lance-table` | `Manifest::fragments_by_offset_range` returns `[]` when 0-row/unknown-row fragments precede target | No (dead code; slated for removal) |
| `BUG-LANCE-17` | `lance` | **Medium** | `lance-table-runtime` | `TableView::checkout_by_ref` mutates temporary `&mut manifest_location.clone()`, dropping `size`/`e_tag` | **Yes** (ETag-pinned lazy loads) |
| `BUG-LANCE-18` | `lance` | **Medium** | `lance-table-runtime`, `pylance` | `get_transactions` & `debug.list_transactions` off-by-one on `0`, fail on `ExternalManifestCommitHandler`, underflow at `0` | No (independent) |
| `BUG-LANCE-19` | `lance` | **Medium** | `lance`, `lance-table-runtime` | Raw `binary_search_by_key` / `fragment_by_id` / `rank - 1` / `debug_assert!` break on unsorted legacy manifests (`<= 0.10`) | No (independent) |
| `BUG-LANCE-20` | `lance` | **Medium** | `lance` | `Scanner::scalar_hit_counter` trusts untrusted legacy `fragment.num_rows()` (`writer_version == None`) | No (independent) |
| `BUG-LANCE-21` | `lance` | **Medium** | `lance` | `FilteredReadExec::statistics_from_inputs` hard-errors on missing `num_rows()`; both scan nodes advertise untrusted `Precision::Exact` | No (independent) |
| `BUG-LANCE-22` | `lance` | **Medium** | `org.lance` | `ManifestSummary.fromMetadata` silently defaults missing keys (incl. `total_rows`) to `"0"` | No (independent; compounds `BUG-SPARK-04`) |
| `BUG-LANCE-23` | `lance` | **Low** | `lance-table-runtime` | `Table::take_blobs_by_indices` leaks `TOMBSTONE_ROW` (`u64::MAX`) on OOB indices into `take_blobs_by_addresses` | No (independent) |
| `BUG-LANCE-24` | `lance` | **Low** | `pylance` | `PyRewriteResult::__repr__` prints `original_fragments` twice instead of `new_fragments` | No (independent) |
| `BUG-SPARK-01` | `lance-spark` | **Critical** | `lance-spark-base` | `ZonemapFragmentPruner` + `LanceScan.pruneByZonemapStats` silently drop all unindexed/newly-appended fragments | **Yes** (adopt `candidateFragmentIds`) |
| `BUG-SPARK-02` | `lance-spark` | **High** | `lance-spark-base` | `UpdateColumnsBackfillBatchWrite` appends all unmodified fragments to `Operation.Update.updatedFragments` | **Yes** (eliminates O(N) JNI & conflicts) |
| `BUG-SPARK-03` | `lance-spark` | **High** | `lance-spark-{base,3.4,3.5}` | Signed `Long.valueOf(int)` and Catalyst `ShiftRight` (`>>`) corrupt fragment IDs `>= 2^31` | No (independent) |
| `BUG-SPARK-04` | `lance-spark` | **Medium** | `lance-spark-base` | `LanceScanBuilder.getCountFromMetadata` serves `SELECT COUNT(*)` from `ManifestSummary`, silently returning `0`/undercounts | No (independent; compounds `BUG-LANCE-15`/`22`) |

---

## Part 1: Confirmed Upstream Bugs in `lance` (`HEAD 8a258ddbc`)

### `BUG-LANCE-01`: Unchecked `u32` Overflow and Empty-Table Off-by-One in V1 `Operation::ReserveFragments`
- **Severity**: High
- **Component / Crate**: `lance-table` (`transaction/manifest_build.rs`), interacting with `lance-table-runtime` (`optimize/commit.rs`)
- **Source Location**:
  - [`rust/lance-table/src/transaction/manifest_build.rs:2265-2267`](../../rust/lance-table/src/transaction/manifest_build.rs#L2265-L2267)
  - [`rust/lance-table-runtime/src/optimize/commit.rs:140-146`](../../rust/lance-table-runtime/src/optimize/commit.rs#L140-L146)
- **Verbatim Code**:
  ```rust
  // rust/lance-table/src/transaction/manifest_build.rs:2265-2267
  if let Operation::ReserveFragments { num_fragments } = self.operation {
      manifest.max_fragment_id = Some(manifest.max_fragment_id.unwrap_or(0) + num_fragments);
  }
  ```
- **Root Cause & Trigger Condition**:
  1. `manifest.max_fragment_id` is `Option<u32>` and `num_fragments` is `u32`. When `current + num_fragments > u32::MAX`, the addition overflows without checking (unlike V2 `ReserveFragmentIds` at `transaction/action/apply.rs:2128-2133`, which uses `checked_add` and returns `ApplyError::rejected`).
  2. When committed on an empty table (`manifest.max_fragment_id == None`): `num_fragments == 0` sets `max_fragment_id = Some(0)` (consuming ID 0 despite reserving nothing), and `num_fragments == k` (`k >= 1`) sets `max_fragment_id = Some(k)` instead of `Some(k - 1)` (disagreeing with V2 `apply.rs:2131`: `None => Some(reserved - 1)`).
- **User-Visible Impact**: Debug panic or release-mode `u32` wraparound rewinding `max_fragment_id` to a low value so subsequent commits allocate **colliding fragment IDs** (corrupting the manifest); on empty tables, skips fragment ID `0` and leaves inconsistent ID allocation between V1 and V2 transactions.
- **Executable / Reproducible Evidence**: Call `CommitBuilder::new(empty_dataset).execute(Transaction::new(v, Operation::ReserveFragments { num_fragments: 2 }, None))` — resulting `manifest.max_fragment_id` is `Some(2)` and `optimize/commit.rs:141-142` yields `1..3` instead of `0..2`. Passing `num_fragments: u32::MAX` after any single fragment (`max_fragment_id == Some(0)`) panics in debug or wraps to `Some(u32::MAX)` / `Some(0)` in release.
- **Interaction with Metadata Externalization**: **Prerequisite** — monotonic fragment-ID watermarks are part of `SnapshotSummary` and must never wrap or diverge between V1 and V2 commits.
- **Minimal Recommended Fix**: Match V2 `apply.rs:2128-2133`: return an error on `num_fragments == 0` (or leave `max_fragment_id` unchanged), use `None => Some(num_fragments - 1)` for empty tables, and use `checked_add` returning `Error::invalid_input` on overflow.

---

### `BUG-LANCE-02`: V2 Footprint `Window::live` Strips Spilled Row-Lineage `DataFile`s (`-3/-4/-5`), Causing Missed Rebase Conflicts
- **Severity**: High
- **Component / Crate**: `lance-table` (`transaction/action/footprint/window.rs`)
- **Source Location**:
  - [`rust/lance-table/src/transaction/action/footprint/window.rs:210-236`](../../rust/lance-table/src/transaction/action/footprint/window.rs#L210-L236)
  - [`rust/lance-table/src/transaction/action/footprint/window.rs:263-304`](../../rust/lance-table/src/transaction/action/footprint/window.rs#L263-L304)
- **Verbatim Code**:
  ```rust
  // rust/lance-table/src/transaction/action/footprint/window.rs:210-230
  fn live(&self, fragment: &Fragment) -> Fragment {
      let schema = &self.latest.schema;
      let is_live = |field: &i32| *field >= 0 && schema.field_by_id(*field).is_some();
      ...
      for file in &mut live.files {
          file.fields = tombstone_dead(&file.fields).into();
      }
      live.files.retain(|file| file.fields.iter().any(is_live));
  ```
- **Root Cause & Trigger Condition**: Spilled row lineage stores `_rowid` (`ROW_ID_FIELD_ID = -3`), `_row_created_at_version` (`-4`), and `_row_last_updated_at_version` (`-5`) in `Fragment.files`, while `Fragment::{row_id_meta, created_at_version_meta, last_updated_at_version_meta}` hold only the unit variant `Column` (carrying no path or `base_id`). Because `is_live` requires `*field >= 0`, `Window::live` overwrites `-3`/`-4`/`-5` with `TOMBSTONED_FIELD (-2)` and deletes dedicated spilled-lineage `DataFile`s via `.retain(...)`.
- **User-Visible Impact**: Any concurrent commit that replaces, moves (`base_id`), or drops a fragment's spilled row-lineage `DataFile` while `RowIdMeta::Column` / `RowDatasetVersionMeta::Column` remains `Column` is **completely invisible** to both `Part::DataFiles(id)` and `Part::RowVersions(id)`, causing missed conflicts during V2 rebase and potential silent row-lineage corruption or dangling lineage file references.
- **Executable / Reproducible Evidence**: Construct a manifest with a fragment containing a dedicated `DataFile` with `fields: [-3]` (spilled row IDs) and `row_id_meta: Some(RowIdMeta::Column)`. Replace or drop that `DataFile` in `latest` while keeping `row_id_meta: Some(RowIdMeta::Column)`; `Window::piece_changed(id, &Part::DataFiles(id))` and `Window::piece_changed(id, &Part::RowVersions(id))` both return `false`.
- **Interaction with Metadata Externalization**: **Prerequisite** — V2 `Footprint`/`Window` is the conflict-detection foundation for targeted fragment-delta commits.
- **Minimal Recommended Fix**: Preserve reserved spilled-lineage field IDs (`ROW_ID_FIELD_ID`, `ROW_CREATED_AT_VERSION_FIELD_ID`, `ROW_LAST_UPDATED_AT_VERSION_FIELD_ID`) in `is_live` (or keep them intact without tombstoning and retain carrier files containing them).

---

### `BUG-LANCE-03`: Direct `pub manifest` Mutation Silently Desyncs `TableState::fragment_bitmap` & `TableView::find_fragment` (and `blob/clone.rs` Leaves Stale Cache Prefix)
- **Severity**: High
- **Component / Crate**: `lance-table-runtime` (`table.rs`, `blob/clone.rs`) & `lance` (`dataset/fragment.rs`)
- **Source Locations**:
  - [`rust/lance-table-runtime/src/table.rs:736-761, 921`](../../rust/lance-table-runtime/src/table.rs#L736-L761)
  - [`rust/lance/src/dataset/fragment.rs:633-637`](../../rust/lance/src/dataset/fragment.rs#L633-L637)
  - [`rust/lance-table-runtime/src/blob/clone.rs:314-319`](../../rust/lance-table-runtime/src/blob/clone.rs#L314-L319)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/dataset/fragment.rs:633-637 (read_physical_slice)
  let mut physical_dataset = self.dataset.as_ref().clone();
  let mut physical_manifest = self.dataset.manifest.as_ref().clone();
  physical_manifest.fragments = Arc::new(vec![physical_metadata.clone()]);
  physical_dataset.manifest = Arc::new(physical_manifest);

  // rust/lance-table-runtime/src/blob/clone.rs:314-319
  let mut target = source.clone();
  target.state.object_store = store;
  target.state.base = base;
  target.state.uri = uri.to_string();
  target.state.clear_base_object_stores();
  target.manifest = Arc::new(manifest.clone());

  // rust/lance-table-runtime/src/table.rs:736-741
  pub fn find_fragment(&self, id: u64) -> Option<&'a Fragment> {
      if !u32::try_from(id).is_ok_and(|id| self.state.fragment_bitmap.contains(id)) {
          return None;
      }
      self.manifest.find_present_fragment(id)
  }
  ```
- **Root Cause & Trigger Condition**: `Table` and `Dataset` expose `pub manifest: Arc<Manifest>`. While `TableState::row_visibility_cache` (`table.rs:295-301`) guards against direct `manifest` replacement via `is_same_manifest(manifest)`, `TableView::{find_fragment, find_fragments, fragment_bitmap}` unconditionally trust `self.state.fragment_bitmap`. Both `FileFragment::read_physical_slice` (`dataset/fragment.rs:636`) and `blob/clone.rs:319` replace `manifest` directly without updating `fragment_bitmap` (and `blob/clone.rs:317` mutates `target.state.uri` without re-prefixing `target.state.metadata_cache` or `index_cache`, leaving them prefixed by `source.uri`).
- **User-Visible Impact**: Newly added fragment IDs return `None` from `find_fragment()`, removed fragment IDs appear live in `fragment_bitmap()` and cause `find_fragments()` rank lookups to miss and fall back to O(N) scan, `CountFromMaskExec`/`filtered_read` see mismatched `fragment_bitmap().len() != fragments().len()`, and blob clone reads/writes pollute `source`'s cache namespace.
- **Executable / Reproducible Evidence**: Call `FileFragment::read_physical_slice` on fragment `k` of a multi-fragment dataset: `physical_dataset.fragments().len() == 1` while `physical_dataset.fragment_bitmap().len() == N`. Calling `blob/clone.rs` with modified `manifest` fragments leaves `target.fragment_bitmap()` pointing to `source`'s fragments and `target.state.metadata_cache` keyed under `source.uri`.
- **Interaction with Metadata Externalization**: **Prerequisite** — sealing `pub manifest: Arc<Manifest>` and keeping `TableState` derived metadata coherent is mandatory before external fragment catalogs can be introduced.
- **Minimal Recommended Fix**: Route `read_physical_slice` and `blob/clone.rs` through `Table::with_manifest_view` / `TableState::set_manifest` (re-keying `metadata_cache`/`index_cache` when `uri` changes), and seal `pub manifest` or guard `find_fragment`/`fragment_bitmap` with `is_same_manifest`.

---

### `BUG-LANCE-04`: `CountPushdown` + `CountFromMaskExec` Crashes on Missing `physical_rows` or Miscounts Untrusted Legacy Fragments (`writer_version == None`)
- **Severity**: High
- **Component / Crate**: `lance` (`io/exec/count_pushdown.rs`, `io/exec/count_from_mask.rs`)
- **Source Locations**:
  - [`rust/lance/src/io/exec/count_pushdown.rs:107-225`](../../rust/lance/src/io/exec/count_pushdown.rs#L107-L225)
  - [`rust/lance/src/io/exec/count_from_mask.rs:303-327, 430-464`](../../rust/lance/src/io/exec/count_from_mask.rs#L430-L464)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/io/exec/count_from_mask.rs:444-462
  let safe_metadata = dataset.manifest.writer_version.is_some()
      && dataset.fragment_bitmap().len() == dataset.fragments().len() as u64;
  ...
  let physical = frag.physical_rows.ok_or_else(|| {
      Error::internal(format!(
          "CountFromMaskExec: physical_rows missing for fragment {}",
          frag_id
      ))
  })? as u64;

  // rust/lance/src/io/exec/count_from_mask.rs:309-312
  let Some(deletion_file) = frag.deletion_file.as_ref() else {
      return Ok(physical);
  };
  if safe_metadata && let Some(deleted) = deletion_file.num_deleted_rows { ... }
  ```
- **Root Cause & Trigger Condition**:
  1. `CountPushdown::try_rewrite` rewrites `COUNT(*)` over `FilteredReadExec` into `CountFromMaskExec` without checking `writer_version.is_some()` or whether all fragments have `physical_rows.is_some()`.
  2. For non-SRID datasets (or any dataset with a scalar-index `prefilter`), `count_in_fragments` skips `count_live_rows` (`L430`):
     - **Crash**: If any target fragment has `physical_rows == None` (legacy manifest), L456 immediately returns `Error::Internal("CountFromMaskExec: physical_rows missing ...")` instead of reading row counts from the file.
     - **Silent wrong `COUNT(*)`**: If `writer_version == None` and `frag.physical_rows` holds an inaccurate legacy count (issue #1531), `safe_metadata` is `false` (skipping cached `num_deleted_rows` at L312), **but `count_fragment_live_rows` (`L310, L326`) still blindly trusts `physical = frag.physical_rows`** without reading true physical row counts from storage!
- **User-Visible Impact**: `SELECT COUNT(*)` either crashes with `Error::Internal` or silently returns an incorrect row count on legacy datasets.
- **Executable / Reproducible Evidence**: Run DataFusion `SELECT COUNT(*)` against a non-SRID dataset with `manifest.writer_version = None` and either `physical_rows = None` (fails with `CountFromMaskExec: physical_rows missing`) or stale `physical_rows` (returns the stale cached count rather than actual live rows).
- **Interaction with Metadata Externalization**: **Prerequisite** — `CountPushdown` must honor a unified `trust_physical_rows` / `SnapshotSummary` contract rather than bypassing metadata-trust checks.
- **Minimal Recommended Fix**: Gate `CountPushdown` on `writer_version.is_some()` and `physical_rows.is_some()` (or have `CountFromMaskExec` fall back to `FileFragment::physical_rows()` when `!safe_metadata || frag.physical_rows.is_none()`).

---

### `BUG-LANCE-05`: `load_precomputed_partitions` Indexes `Vec<Vec<i32>>` Directly by `addr.fragment_id() as usize`
- **Severity**: High
- **Component / Crate**: `lance` (`index/vector/ivf/builder.rs`)
- **Source Location**: [`rust/lance/src/index/vector/ivf/builder.rs:91-130`](../../rust/lance/src/index/vector/ivf/builder.rs#L91-L130)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/index/vector/ivf/builder.rs:98-127
  let lookup = src_dataset
      .fragments()
      .iter()
      .map(|frag| vec![-1; frag.physical_rows.expect(...)])
      .collect::<Vec<_>>();
  ...
  let addr = RowAddress::from(*row_id);
  lookup[addr.fragment_id() as usize][addr.row_offset() as usize] = *partition as i32;
  ```
- **Root Cause & Trigger Condition**: Assumes `src_dataset.fragments()` is densely indexed `0..fragments.len()` such that `fragments[i].id == i`. After any compaction, whole-fragment deletion, or fragment-ID reservation gap, `fragment_id` is sparse (e.g., fragments `[2, 3]` produce `lookup.len() == 2`).
- **User-Visible Impact**: **Runtime panic** (`index out of bounds: the len is 2 but the index is 2`) or **silent corruption** (writing partition assignments into the wrong fragment's slot when an earlier fragment was deleted and `addr.fragment_id() < lookup.len()`).
- **Executable / Reproducible Evidence**: Create a 3-fragment dataset `[0, 1, 2]`, delete all rows in fragment `0` (leaving `[1, 2]`), and invoke `build_ivf_pq_index_from_precomputed_partitions`: `addr.fragment_id() == 2` panics on `lookup[2]`, and `addr.fragment_id() == 1` writes into fragment `2`'s vector (`lookup[1]`).
- **Interaction with Metadata Externalization**: Independent (also an unnecessary full-fragment materialization).
- **Minimal Recommended Fix**: Key `lookup` as `HashMap<u32, Vec<i32>>` by `frag.id as u32` (populated lazily via `find_fragment` or from `(frag.id as u32, vec![-1; physical_rows])`).

---

### `BUG-LANCE-06`: `hamming_clustering_for_sample` Sums `physical_rows` (Ignoring Deletions) as Logical Row Range for `dataset.take()`
- **Severity**: High
- **Component / Crate**: `lance` (`index/vector/hamming.rs`)
- **Source Location**: [`rust/lance/src/index/vector/hamming.rs:500-539`](../../rust/lance/src/index/vector/hamming.rs#L500-L539)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/index/vector/hamming.rs:514-539
  let total_rows: usize = dataset
      .get_fragments()
      .iter()
      .filter_map(|f| f.metadata().physical_rows)
      .sum();
  ...
  let indices: Vec<u64> = sample(&mut rng(), total_rows, effective_sample)
      .iter()
      .map(|i| i as u64)
      .collect();
  let batch = dataset.take(&indices, ...).await?;
  ```
- **Root Cause & Trigger Condition**: `total_rows` sums `physical_rows` without subtracting deleted rows (and silently skips fragments where `physical_rows == None`). `sample(&mut rng(), total_rows, effective_sample)` then draws logical row offsets in `0..total_rows` and passes them to `dataset.take(&indices, ...)`, which operates over logical live offsets `0..dataset.count_rows(None)`.
- **User-Visible Impact**: On any dataset with deleted rows and `sample_size < total_rows`, sampled indices `>= live_rows` are out of bounds for `dataset.take()`, causing the call to fail with an out-of-bounds error (or sample/skip incorrectly).
- **Executable / Reproducible Evidence**: Insert 100 rows into a dataset with a binary hash column, delete 50 rows (`physical_rows = 100`, `live_rows = 50`), and call `hamming_clustering_for_sample(&ds, "hash", Some(60), 4)`: `sample(100, 60)` guaranteedly picks indices in `50..100`, which fail `dataset.take()`.
- **Interaction with Metadata Externalization**: Independent (also eliminates an O(N) `dataset.get_fragments()` call).
- **Minimal Recommended Fix**: Replace lines 514–518 with `let total_rows = dataset.count_rows(None).await?;`.

---

### `BUG-LANCE-07`: Java JNI Signed `int` / `long` Sign-Extension Breaks All Single-Fragment Operations for Fragment IDs `>= 2^31`
- **Severity**: High
- **Component / Crate**: `lance-jni` (`blocking_dataset/read.rs`, `fragment.rs`) & Java API (`org.lance.Fragment`)
- **Source Locations**:
  - [`java/lance-jni/src/blocking_dataset/read.rs:350-359`](../../java/lance-jni/src/blocking_dataset/read.rs#L350-L359)
  - [`java/lance-jni/src/fragment.rs:85-95, 423-436, 502, 567, 772`](../../java/lance-jni/src/fragment.rs#L85-L95)
  - [`java/src/main/java/org/lance/Fragment.java:144, 186, 244, 303`](../../java/src/main/java/org/lance/Fragment.java#L142-L192)
- **Verbatim Code**:
  ```rust
  // java/lance-jni/src/blocking_dataset/read.rs:353-358
  fn inner_get_fragment(..., fragment_id: jint) -> Result<JObject<'local>> {
      ...
      dataset.inner.get_fragment(fragment_id as usize)
  }

  // java/lance-jni/src/fragment.rs:88-91 & 426-433
  fn inner_count_rows_native(..., fragment_id: jlong) -> Result<usize> {
      let Some(fragment) = dataset.inner.get_fragment(fragment_id as usize) else { ... }
  }
  fn inner_delete_rows(..., fragment_id: jint, ...) -> Result<JObject<'local>> {
      let fragment_id = fragment_id as usize;
  ```
  ```java
  // java/src/main/java/org/lance/Fragment.java:133, 144 (same widening at L186, L244, L303)
  private native int countRowsNative(Dataset dataset, long fragmentId);
  return countRowsNative(dataset, fragmentMetadata.getId()); // signed int -> signed long!
  ```
- **Root Cause & Trigger Condition**: Java `int` carries unsigned `u32` fragment IDs by bit pattern (as explicitly documented in `Dataset.candidateFragmentIds` at `Dataset.java:2020-2022` and handled via `id as u32` in `blocking_scanner.rs:411-413`, `overlay_writer.rs:56`, and `optimize.rs:189`). On 64-bit platforms, casting negative `jint` (`i32`) directly `as usize` sign-extends to `0xFFFF_FFFF_8000_0000+` (`read.rs:358`, `fragment.rs:429`). Similarly, Java widens `int fragmentMetadata.getId()` to `long` with sign extension before `fragment.rs:91, 502, 567, 772` cast `jlong as usize`.
- **User-Visible Impact**: Every single-fragment Java operation (`Dataset.getFragment`, `Fragment.countRows`, `deleteRows`, `mergeColumns`, `updateColumns`, `addColumns`) fails with `"Fragment not found"` (or NPE via `BUG-LANCE-14`) on tables whose `max_fragment_id >= 2^31`.
- **Executable / Reproducible Evidence**: Reserve or commit a fragment with `id = 0x8000_0000u32` (`-2147483648` in Java `int`). Calling `dataset.getFragment(id)` passes `0xFFFF_FFFF_8000_0000usize` to Rust `Dataset::get_fragment` -> `None`; calling `fragment.countRows()` passes `-2147483648L` -> `"Fragment not found: -2147483648"`.
- **Interaction with Metadata Externalization**: Independent (paired with `BUG-SPARK-03` in `lance-spark`).
- **Minimal Recommended Fix**: Cast `(fragment_id as u32) as usize` in Rust JNI for `jint` parameters, and pass `Integer.toUnsignedLong(fragmentMetadata.getId())` in Java (plus mask `fragment_id as u32 as usize` in Rust for `jlong` fragment IDs).

---

### `BUG-LANCE-08`: `Dataset::tracked_files` Ignores `IndexMetadata::base_id`, Silently Omitting Inherited / Shallow-Cloned Index Files
- **Severity**: High
- **Component / Crate**: `lance` (`dataset/files.rs`)
- **Source Location**: [`rust/lance/src/dataset/files.rs:703-711, 736-762`](../../rust/lance/src/dataset/files.rs#L703-L762)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/dataset/files.rs:703-711, 736-738
  let version = scanned.manifest.version;
  let indexes = std::mem::take(&mut scanned.indexes);
  ...
  if !indexes.is_empty() && tx_indexes.send((version, indexes)).await.is_err() { return; }
  ...
  let uuids: Vec<Uuid> = indexes.iter().map(|idx| idx.uuid).collect();
  match get_index_files(uuids, &base_idx, &os_idx, &mut uuid_cache).await { ... }
  ```
- **Root Cause & Trigger Condition**: Data, deletion, and blob collectors in `files.rs` resolve each file's base path and `ObjectStore` using `manifest.base_paths` and `file.base_id`. By contrast, `IndexLister` receives only `(version, indexes)` (dropping `manifest.base_paths`) and lists `_indices/<uuid>` exclusively against the child dataset's own root path `base_idx` and `os_idx`. Whenever an `IndexMetadata` has `base_id: Some(id)` (e.g., shallow clones or branches inheriting indices from a parent base), its files live under the parent base path/store.
- **User-Visible Impact**: `Dataset::tracked_files()` silently omits all inherited/base-referenced index files on shallow-cloned and branched datasets, producing incomplete file inventories for auditing, replication, or external GC tools.
- **Executable / Reproducible Evidence**: Create a dataset with an index, shallow-clone it into a new URI (producing `IndexMetadata { base_id: Some(parent_id), .. }`), and run `cloned_dataset.tracked_files()`: `_indices/<uuid>/*` files are missing from the output stream because `get_index_files` looks under `cloned_base/_indices/<uuid>`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Pass `manifest.base_paths` (or resolved `(base_id, uuid)` pairs) to `IndexLister` and resolve each index's `(base_path, object_store)` via `idx.base_id` before listing `_indices/<uuid>`.

---

### `BUG-LANCE-09`: `FileFragment::validate()` Ascending Field-ID Check Is Statically Dead Code
- **Severity**: Medium
- **Component / Crate**: `lance-table-runtime` (`fragment.rs`)
- **Source Location**: [`rust/lance-table-runtime/src/fragment.rs:251-273`](../../rust/lance-table-runtime/src/fragment.rs#L251-L273)
- **Verbatim Code**:
  ```rust
  // rust/lance-table-runtime/src/fragment.rs:253-273
  for data_file in &self.metadata.files {
      let last = -1;
      for field_id in data_file.fields.iter() {
          if *field_id < 0 {
              continue;
          }
          if *field_id <= last {
              return Err(Error::corrupt_file(..., format!("Field id {} is not in increasing order ...")));
          }
  ```
- **Root Cause & Trigger Condition**: `last` is declared immutable (`let last = -1;`) and is **never assigned `*field_id`** inside the loop. Because negative field IDs hit `continue`, `*field_id` is always `>= 0`, making `*field_id <= -1` statically unreachable (`false`).
- **User-Visible Impact**: Corrupted fragments whose `DataFile.fields` are out of ascending order (e.g., `[5, 2, 1]`) silently pass `FileFragment::validate()`, violating its documented invariant (`fragment.rs:219`).
- **Executable / Reproducible Evidence**: Construct a `Fragment` with a `DataFile` having `fields: vec![2, 0]` and call `file_fragment.validate().await`: the check at L263 passes without returning `Error::CorruptFile`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Change `let last = -1;` to `let mut last = -1;` and add `last = *field_id;` after the check at L273.

---

### `BUG-LANCE-10`: `TransactionRebase::finish_delete_update` Leaves Fully-Deleted Fragments in `updated_fragments` Alongside `removed_fragment_ids`
- **Severity**: Medium
- **Component / Crate**: `lance-table-runtime` (`commit/conflict_resolver/finish.rs`)
- **Source Location**: [`rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:211-214, 257-263`](../../rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs#L211-L214)
- **Verbatim Code**:
  ```rust
  // rust/lance-table-runtime/src/commit/conflict_resolver/finish.rs:211-214, 257-263
  if offsets.len() == physical_rows as u64 {
      new_deleted_frag_ids.push(*fragment_id);
      continue;
  }
  ...
  for updated in updated_fragments {
      if let Some(new_deletion_file) = new_deletion_files.get(&updated.id) {
          updated.deletion_file = new_deletion_file.clone();
      }
  }
  removed_fragment_ids.extend(new_deleted_frag_ids);
  ```
- **Root Cause & Trigger Condition**: When a `Delete` or `Update` transaction rebases over a concurrent `Delete`/`Update` touching the same fragment `F`, and the merged deletion offsets cover all `physical_rows` of `F`, `F` is pushed to `new_deleted_frag_ids` and no entry is added to `new_deletion_files`. Lines 257–262 append `F` to `removed_fragment_ids`/`deleted_fragment_ids`, **but never remove `F` from `updated_fragments`**.
- **User-Visible Impact**: The persisted `Transaction` is self-contradictory: `F` appears in both `removed_fragment_ids`/`deleted_fragment_ids` AND `updated_fragments` (carrying its stale, unmerged read-time `deletion_file`). Downstream consumers inspecting `updated_fragments` (concurrent conflict checkers, CDC/delta readers, audit tools) see a deleted fragment reported as updated with an obsolete deletion vector.
- **Executable / Reproducible Evidence**: Start two concurrent `Delete` transactions on fragment `0` (2 rows): T1 deletes row `0`, T2 deletes row `1`. T1 commits first; T2 rebases through `finish_delete_update`. The committed transaction for T2 has `deleted_fragment_ids == [0]` AND `updated_fragments == [Fragment { id: 0, deletion_file: Some(only_row_1), .. }]`.
- **Interaction with Metadata Externalization**: **Prerequisite** — delta-based fragment updates (`FragmentDelta`) require disjoint `updated` vs `removed` fragment ID sets.
- **Minimal Recommended Fix**: Filter `updated_fragments.retain(|f| !new_deleted_frag_ids.contains(&f.id));` before extending `removed_fragment_ids`.

---

### `BUG-LANCE-11`: `IndexDescriptionImpl::try_new` Double-Counts `rows_indexed` on Overlapping Segments & Fails `describe_indices()` on Unrelated Legacy Fragments
- **Severity**: Medium
- **Component / Crate**: `lance` (`index/statistics.rs`)
- **Source Location**: [`rust/lance/src/index/statistics.rs:244-297`](../../rust/lance/src/index/statistics.rs#L244-L297)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/index/statistics.rs:244-250, 279, 290-296
  let mut fragment_rows = HashMap::with_capacity(dataset.manifest.fragments.len());
  for fragment in dataset.iter_fragments() {
      fragment_rows.insert(fragment.id as u32, fragment_logical_rows_from_metadata(fragment)?);
  }
  ...
  for shard in &segments {
      ...
      indexed_fragments |= fragment_bitmap;
      ...
      for fragment_id in fragment_bitmap.iter() {
          if let Some(fragment_rows) = fragment_rows.get(&fragment_id) {
              rows_indexed += *fragment_rows;
          }
  ```
- **Root Cause & Trigger Condition**:
  1. Line 279 unions segment bitmaps into `indexed_fragments` so `IndexFragmentCoverage` does not double-count overlapping segments (documented at `lance-index/src/traits.rs:321-323`). Yet lines 290–296 sum `rows_indexed` per shard over each shard's raw `fragment_bitmap` instead of summing once over `indexed_fragments`.
  2. Lines 245–250 eagerly call `fragment_logical_rows_from_metadata(fragment)?` on *every* fragment in the dataset before checking `segments` or `is_system_index`.
- **User-Visible Impact**: (a) Whenever two segments share any fragment ID (e.g., overlapping legacy segments or multiple segments translating to a shared destination fragment under tagged FRI), `rows_indexed()` is inflated and can exceed total dataset rows; (b) a single unrelated unindexed fragment missing `physical_rows` or `deletion_file.num_deleted_rows` causes `describe_indices()` to fail with `Error::Internal` even for system indices (`__mem_wal`, `__frag_reuse`) or indices that do not cover that fragment.
- **Executable / Reproducible Evidence**: Call `dataset.describe_indices(None)` on a dataset with either (a) two segments whose `fragment_bitmap` both contain fragment `0` (`rows_indexed == 2 * frag0.num_rows()` while `covered_fragment_count == 1`), or (b) one unindexed fragment with `physical_rows: None` and one `__mem_wal` index (fails with `Error::Internal`).
- **Interaction with Metadata Externalization**: Independent (fixing it also removes the O(I · N) full-manifest scan in `describe_indices`).
- **Minimal Recommended Fix**: Union `indexed_fragments` across shards first, then look up and sum `fragment_logical_rows_from_metadata` *only* for live IDs in `indexed_fragments & dataset.fragment_bitmap()` (skipping lookups altogether for system indices).

---

### `BUG-LANCE-12`: Integer Underflow Panic (`total_rows - num_indexed_rows`) in `gather_fragment_statistics` on Legacy Datasets
- **Severity**: Medium
- **Component / Crate**: `lance` (`index/statistics.rs`)
- **Source Locations**:
  - [`rust/lance/src/index/statistics.rs:32-48`](../../rust/lance/src/index/statistics.rs#L32-L48)
  - [`rust/lance/src/index/statistics.rs:678-684`](../../rust/lance/src/index/statistics.rs#L678-L684)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/index/statistics.rs:37, 678-683
  sum += frag.num_rows().ok_or_else(|| Error::internal(...))?;
  ...
  let num_indexed_rows: usize = num_indexed_rows_per_delta.iter().sum();
  let total_rows = ds.count_rows(None).await?;
  let num_unindexed_rows = total_rows - num_indexed_rows;
  ```
- **Root Cause & Trigger Condition**: `sum_indexed_rows_per_delta` (`L37`) unconditionally trusts `frag.num_rows()`, ignoring `ds.manifest.writer_version`. Four lines later, `ds.count_rows(None)` (`TableView::count_rows` at `table.rs:765`) sets `trust_metadata = self.manifest.writer_version.is_some()` and reads true row counts from storage when `writer_version.is_none()`. On any legacy dataset (`writer_version == None`) where an indexed fragment carries an inflated `physical_rows` value (issue #1531), `num_indexed_rows > total_rows`.
- **User-Visible Impact**: Unchecked subtraction `total_rows - num_indexed_rows` **panics on integer underflow in debug builds** and wraps to `~usize::MAX` in release builds when calling `Dataset::index_statistics(name)`.
- **Executable / Reproducible Evidence**: Open a legacy dataset with `writer_version: None` whose indexed fragment has actual 10 rows but cached `physical_rows: Some(20)` and call `ds.index_statistics(index_name)`: `num_indexed_rows == 20`, `total_rows == 10`, `10usize - 20usize` panics/wraps.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Respect `ds.manifest.writer_version.is_some()` when summing indexed fragment rows (falling back to `count_rows_in_fragments` when untrusted) and use `saturating_sub` defensively.

---

### `BUG-LANCE-13`: `FragmentMetadata` Unboxes `null` `Long physicalRows` into Primitive `long` (NPE on Legacy Manifests)
- **Severity**: Medium
- **Component / Crate**: `lance-jni` (`fragment.rs`, `traits.rs`) & Java API (`org.lance.FragmentMetadata`)
- **Source Locations**:
  - [`java/lance-jni/src/fragment.rs:973`](../../java/lance-jni/src/fragment.rs#L973)
  - [`java/lance-jni/src/traits.rs:263-270`](../../java/lance-jni/src/traits.rs#L263-L270)
  - [`java/src/main/java/org/lance/FragmentMetadata.java:38, 152, 164`](../../java/src/main/java/org/lance/FragmentMetadata.java#L149-L165)
- **Verbatim Code**:
  ```rust
  // java/lance-jni/src/fragment.rs:973 & traits.rs:265-268
  let physical_rows = &JLance(self.physical_rows).into_java(env)?; // returns JObject::null() when None
  ```
  ```java
  // java/src/main/java/org/lance/FragmentMetadata.java:38, 152, 164
  private final long physicalRows;
  public FragmentMetadata(..., Long physicalRows, ...) {
    this.physicalRows = physicalRows; // auto-unboxes null -> NullPointerException!
  }
  ```
- **Root Cause & Trigger Condition**: When a legacy manifest fragment has `physical_rows: None`, JNI exports `JObject::null()` as the boxed `Long` argument to `FragmentMetadata`'s constructor, which immediately unboxes it into primitive `private final long physicalRows;`.
- **User-Visible Impact**: `NullPointerException` thrown inside JNI on `Dataset.getFragments()` or `Dataset.getFragment(id)` for any dataset containing a legacy fragment without `physical_rows`.
- **Executable / Reproducible Evidence**: Open any legacy dataset with `Fragment { physical_rows: None, .. }` from Java and call `dataset.getFragments()` -> JNI invokes `FragmentMetadata.<init>(..., null, ...)` -> `java.lang.NullPointerException`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Store `private final Long physicalRows;` (nullable) or guard `physicalRows != null` in `FragmentMetadata` with an explicit accessor contract (e.g., `OptionalLong` or documented sentinel).

---

### `BUG-LANCE-14`: `Dataset.getFragment(int)` Skips Read Lock / Closed-Handle Check and Throws Raw NPE on Missing Fragment
- **Severity**: Medium
- **Component / Crate**: Java API (`org.lance.Dataset`, `org.lance.Fragment`)
- **Source Locations**:
  - [`java/src/main/java/org/lance/Dataset.java:3014-3017`](../../java/src/main/java/org/lance/Dataset.java#L3014-L3017)
  - [`java/src/main/java/org/lance/Fragment.java:56-67`](../../java/src/main/java/org/lance/Fragment.java#L56-L67)
  - [`java/lance-jni/src/blocking_dataset/read.rs:360-363`](../../java/lance-jni/src/blocking_dataset/read.rs#L360-L363)
- **Verbatim Code**:
  ```java
  // java/src/main/java/org/lance/Dataset.java:3014-3017
  public Fragment getFragment(int fragmentId) {
    FragmentMetadata metadata = getFragmentNative(fragmentId);
    return new Fragment(this, metadata);
  }
  // java/src/main/java/org/lance/Fragment.java:62-65
  public Fragment(Dataset dataset, FragmentMetadata fragmentMetadata) {
    Preconditions.checkNotNull(dataset);
    Preconditions.checkNotNull(fragmentMetadata);
  ```
- **Root Cause & Trigger Condition**: Unlike `getFragments()` (`Dataset.java:2188-2190`), `getFragment(int)` invokes `getFragmentNative` without acquiring `lockManager.acquireReadLock()` or checking `nativeDatasetHandle != 0`. In addition, when the fragment ID does not exist, `inner_get_fragment` returns `JObject::default()` (`null`), which `Dataset.getFragment` passes straight into `new Fragment(this, null)`, hitting `Preconditions.checkNotNull(fragmentMetadata)`.
- **User-Visible Impact**: (1) Use-after-close race with concurrent `Dataset.close()`; (2) throws raw `NullPointerException` instead of returning `null` or a descriptive exception, breaking downstream null-check contracts (such as `LanceFragmentScanner.java:98` in `lance-spark`: `if (fragment == null)`).
- **Executable / Reproducible Evidence**: Call `dataset.getFragment(999999)` on any valid dataset -> throws `NullPointerException` at `Fragment.java:64`. Call `dataset.getFragment(0)` concurrently with `dataset.close()` -> native handle read without `ReadLock`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Wrap `getFragmentNative` in `try (LockManager.ReadLock readLock = lockManager.acquireReadLock()) { Preconditions.checkArgument(nativeDatasetHandle != 0, ...); ... }` and handle `metadata == null` explicitly (returning `null` or throwing `IllegalArgumentException` consistently with callers).

---

### `BUG-LANCE-15`: `Manifest::summary()` Omits Overlay Files & Silently Drops `physical_rows` When `deletion_file.num_deleted_rows` Is `None`
- **Severity**: Medium
- **Component / Crate**: `lance-table` (`format/manifest.rs`)
- **Source Location**: [`rust/lance-table/src/format/manifest.rs:725-762`](../../rust/lance-table/src/format/manifest.rs#L725-L762)
- **Verbatim Code**:
  ```rust
  // rust/lance-table/src/format/manifest.rs:731-760
  summary.total_data_files += f.files.len() as u64;
  if let Some(num_rows) = f.num_rows() {
      summary.total_rows += num_rows as u64;
  }
  for data_file in &f.files {
      if let Some(size_bytes) = data_file.file_size_bytes.get() {
          summary.total_files_size += size_bytes.get();
      }
  }
  ...
  summary.total_data_file_rows = summary.total_rows + summary.total_deletion_file_rows;
  ```
- **Root Cause & Trigger Condition**:
  1. Iterates `&f.files` instead of `f.referenced_lance_files()`, omitting all `DataOverlayFile`s (`f.overlays`) from `total_data_files` and `total_files_size`.
  2. Derives `total_data_file_rows` as `total_rows + total_deletion_file_rows`. Whenever a fragment has `physical_rows: Some(P)` and a deletion file with `num_deleted_rows: None`, `f.num_rows()` returns `None` (adding `0` to `total_rows`) and `num_deleted_rows` adds `0`, so all `P` physical rows vanish from `total_data_file_rows` and `total_rows` (without indicating the summary is partial!).
- **User-Visible Impact**: `ManifestSummary` and `Dataset::version().metadata` silently under-report file counts, byte sizes (with overlays), and both live and physical row counts (with uncounted deletion files), directly feeding wrong `COUNT(*)` answers into Spark (`BUG-SPARK-04`).
- **Executable / Reproducible Evidence**: Create a fragment with `physical_rows = Some(100)` and `deletion_file = Some(DeletionFile { num_deleted_rows: None, .. })` plus 1 overlay file. `manifest.summary()` reports `total_rows == 0`, `total_data_file_rows == 0`, and excludes the overlay's file count and size.
- **Interaction with Metadata Externalization**: **Prerequisite** — `SnapshotSummary` builds directly on `ManifestSummary` and must accurately reflect overlays and unknown/partial row counts (`Option<u64>`).
- **Minimal Recommended Fix**: Iterate `f.referenced_lance_files()` for file counts/sizes (or track overlay counts/sizes separately), sum `f.physical_rows` directly for `total_data_file_rows`, and propagate `Option<u64>` (or an explicit completeness flag) when any fragment lacks exact counts.

---

### `BUG-LANCE-16`: `Manifest::fragments_by_offset_range` Silently Returns Empty `Vec` on Preceding 0-Row / Unknown-Row Fragments
- **Severity**: Medium
- **Component / Crate**: `lance-table` (`format/manifest.rs`)
- **Source Location**: [`rust/lance-table/src/format/manifest.rs:681-701`](../../rust/lance-table/src/format/manifest.rs#L681-L701)
- **Verbatim Code**:
  ```rust
  // rust/lance-table/src/format/manifest.rs:681-700
  pub fn fragments_by_offset_range(&self, range: Range<usize>) -> Vec<(usize, &Fragment)> {
      let start = range.start;
      let end = range.end;
      let idx = self.fragment_offsets.binary_search(&start).unwrap_or_else(|idx| idx - 1);
      let mut fragments = vec![];
      for i in idx..self.fragments.len() {
          if self.fragment_offsets[i] >= end
              || self.fragment_offsets[i] + self.fragments[i].num_rows().unwrap_or_default() <= start
          {
              break;
          }
          fragments.push((self.fragment_offsets[i], &self.fragments[i]));
      }
      fragments
  }
  ```
- **Root Cause & Trigger Condition**: `compute_fragment_offsets` produces duplicate equal offsets for 0-row or unknown-row fragments (e.g., row counts `[0, 0, 0, 10]` -> `fragment_offsets = [0, 0, 0, 0, 10]`). `binary_search(&start)` can land on any duplicate index (e.g., `idx = 2`), where `fragment_offsets[2] + 0 <= start` is immediately `true`, triggering `break` on iteration 0 and returning `vec![]`! Additionally, `unwrap_or_else(|idx| idx - 1)` panics if `fragment_offsets` is ever empty or `binary_search` returns `Err(0)`.
- **User-Visible Impact**: Public `Manifest::fragments_by_offset_range` silently drops all subsequent non-empty fragments (returning `[]`). *(Note: 0 production callers currently invoke this method inside `repos/lance`, and `MINIMAL_READ_CONTRACT.md` recommends removing it along with eager `compute_fragment_offsets`.)*
- **Executable / Reproducible Evidence**: Build a `Manifest` with fragments having row counts `[10, 0, 0, 10]` (`fragment_offsets = [0, 10, 10, 10, 20]`). Call `manifest.fragments_by_offset_range(10..15)`: `binary_search(&10)` lands on index `2` (a 0-row fragment), evaluates `10 + 0 <= 10`, breaks immediately, and returns `[]` instead of fragment `3`.
- **Interaction with Metadata Externalization**: Independent (best fixed by deprecating/removing the dead method and `compute_fragment_offsets`).
- **Minimal Recommended Fix**: Remove this unused method (and `compute_fragment_offsets`), or if retained for semver compatibility, use `partition_point(|&o| o <= start).saturating_sub(1)` and `continue` (not `break`) on 0-row fragments.

---

### `BUG-LANCE-17`: `TableView::checkout_by_ref` Discards Refreshed `ManifestLocation` (`size` and `e_tag`)
- **Severity**: Medium
- **Component / Crate**: `lance-table-runtime` (`table.rs`)
- **Source Location**: [`rust/lance-table-runtime/src/table.rs:499-507, 540`](../../rust/lance-table-runtime/src/table.rs#L499-L509)
- **Verbatim Code**:
  ```rust
  // rust/lance-table-runtime/src/table.rs:499-508, 540
  let (manifest, _) = Table::get_manifest_with_tail(
      &self.state.object_store,
      &mut manifest_location.clone(), // <-- mutates temporary clone and drops it!
      &new_location.uri,
      &self.state.session,
      None,
      on_manifest_open,
  )
  .await?;
  ...
  self.open_manifest_at(manifest, manifest_location).await?
  ```
- **Root Cause & Trigger Condition**: `get_manifest_with_tail` populates `manifest_location.size` and `manifest_location.e_tag` whenever the commit handler returned `None` (all V1 manifests, all detached versions, and stale-size retries). Passing `&mut manifest_location.clone()` mutates and immediately drops the clone, so L540 binds the stale `manifest_location` (`size: None, e_tag: None`) into the returned `Table`.
- **User-Visible Impact**: (1) `Version::manifest_size` returns `None`; (2) `already_checked_out` always returns `false` (redundant reloads); (3) `TableState::row_visibility_cache` (`table.rs:304-342`) falls off the ETag fast path into **O(N) protobuf-encoding + blake3-hashing of every fragment**; (4) `index_listing_cache` (`commit/index.rs:250`) refuses to cache index listings when `e_tag` is `None`.
- **Executable / Reproducible Evidence**: Call `table.checkout_version(v)` on a V1-named or detached manifest where `resolve_version_location` returns `size: None, e_tag: None`: `checked_out.manifest_location().e_tag` remains `None` despite `get_manifest_with_tail` having fetched the object metadata (contrast L493 in the `tagged_branch` arm directly above it, which correctly passes `&mut manifest_location`).
- **Interaction with Metadata Externalization**: **Prerequisite** — ETag-pinned conditional reads (`AdmittedIndexSection`, lazy catalog pages, index listing caches) depend on `manifest_location.e_tag` and `size` surviving checkout.
- **Minimal Recommended Fix**: Pass `&mut manifest_location` instead of `&mut manifest_location.clone()` at `table.rs:501`.

---

### `BUG-LANCE-18`: `TableView::get_transactions` & Python `debug.list_transactions` Have Off-by-One for `0`, Fail on `ExternalManifestCommitHandler`, and Underflow at Version `0`
- **Severity**: Medium
- **Component / Crate**: `lance-table-runtime` (`manifest.rs`), `lance-table` (`io/commit/external_manifest.rs`), `pylance` (`python/src/debug.rs`)
- **Source Locations**:
  - [`rust/lance-table-runtime/src/manifest.rs:1365-1388`](../../rust/lance-table-runtime/src/manifest.rs#L1365-L1388)
  - [`rust/lance-table/src/io/commit/external_manifest.rs:799, 826, 999-1002`](../../rust/lance-table/src/io/commit/external_manifest.rs#L791-L829)
  - [`python/src/debug.rs:117-140`](../../python/src/debug.rs#L117-L140)
- **Verbatim Code**:
  ```rust
  // rust/lance-table-runtime/src/manifest.rs:1372-1385 (same loop in python/src/debug.rs:117-136)
  loop {
      let transaction = table.read_transaction().await?;
      transactions.push(transaction);
      if transactions.len() >= recent_transactions {
          break;
      } else {
          match table.checkout_version(table.version_id() - 1).await {
              Ok(checked_out) => table = checked_out,
              Err(Error::DatasetNotFound { .. }) => break,
              Err(err) => return Err(err),
          }
      }
  }
  ```
- **Root Cause & Trigger Condition**:
  1. **Off-by-one for `0`**: Both loops read and push the current transaction *before* checking `len >= limit`, so passing `0` returns 1 transaction instead of `[]`.
  2. **Unhandled `Error::NotFound` on `ExternalManifestCommitHandler`**: When walking past version `1` (requesting version `0`) or hitting an expired version, `ExternalManifestCommitHandler::resolve_version_location` delegates to `fallback_unboarded_version`, which returns `Error::NotFound` (`external_manifest.rs:799, 826`) — passed straight through `checkout_by_ref` (`table.rs:462`). Both loops only catch `Error::DatasetNotFound`, so they abort with an error instead of breaking cleanly.
  3. **Underflow at version `0`**: `version_id() - 1` (and `dataset.version().version - 1` in `debug.rs:131`, which also runs O(N) `Manifest::summary()` per step!) panics/wraps if ever called on version `0`.
- **User-Visible Impact**: `Dataset::get_transactions(n)` and `lance.debug.list_transactions(ds, n)` fail with `NotFound` on external-manifest tables whenever `n` exceeds retained version history, and return 1 entry when asked for `0`.
- **Executable / Reproducible Evidence**: On a 2-version dataset backed by `ExternalManifestCommitHandler`, call `dataset.get_transactions(10)`: walking from version `1` to `0` hits `fallback_unboarded_version` -> `Err(Error::NotFound)` -> `get_transactions` returns `Err` instead of the 2 transactions. Calling `get_transactions(0)` returns `vec![tx_v2]`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Return `Ok(vec![])` immediately when `limit == 0`, break when `version_id <= 1` (or `checked_sub(1)` is `None`), treat `Error::DatasetNotFound | Error::NotFound | Error::VersionNotFound` as history boundary, and use `dataset.version_id()` in `python/src/debug.rs:131`.

---

### `BUG-LANCE-19`: Direct `binary_search_by_key` / `fragment_by_id` / `rank - 1` / Sortedness `debug_assert!` Break on Legacy Unsorted Manifests (`Lance <= 0.10`)
- **Severity**: Medium
- **Component / Crate**: `lance` (`index/provenance/{fts.rs,receipt.rs}`, `index/optimize/zonemap.rs`, `io/exec/count_pushdown.rs`) & `lance-table-runtime` (`optimize/planning.rs`)
- **Source Locations**:
  - [`rust/lance/src/index/provenance/fts.rs:142-153`](../../rust/lance/src/index/provenance/fts.rs#L142-L153)
  - [`rust/lance/src/index/provenance/receipt.rs:120-140`](../../rust/lance/src/index/provenance/receipt.rs#L120-L140)
  - [`rust/lance/src/index/optimize/zonemap.rs:62`](../../rust/lance/src/index/optimize/zonemap.rs#L58-L70)
  - [`rust/lance-table-runtime/src/optimize/planning.rs:1795-1798`](../../rust/lance-table-runtime/src/optimize/planning.rs#L1791-L1798)
  - [`rust/lance/src/io/exec/count_pushdown.rs:205-214`](../../rust/lance/src/io/exec/count_pushdown.rs#L205-L214) *(fail-safe degradation)*
- **Verbatim Code**:
  ```rust
  // rust/lance/src/index/provenance/fts.rs:147-151
  fragments
      .binary_search_by_key(&u64::from(id), |fragment| fragment.id)
      .is_ok_and(|position| !can_rule_out_late_row_rewrite(&fragments[position], build_version))

  // rust/lance-table-runtime/src/optimize/planning.rs:1795-1798
  debug_assert!(fragments.windows(2).all(|w| w[0].id() < w[1].id()), "fragments in manifest are not sorted");
  ```
- **Root Cause & Trigger Condition**: `Manifest::find_present_fragment` (`manifest.rs:587-600`) and `TableView::find_fragment`/`find_fragments` (`table.rs:736-761`) explicitly support legacy manifests (`Lance <= 0.10`) whose `manifest.fragments` are not sorted by `fragment.id`, using a linear fallback. The five call sites above bypass `find_fragment()` and assume strict ascending ID order.
- **User-Visible Impact**: On unsorted legacy manifests: `fts.rs:148` silently drops present fragments from late-row-rewrite verification (`Err` -> `false`); `receipt.rs:125` returns `Ok(None)` rejecting valid staged receipts; `zonemap.rs:62` silently skips valid fragments from ZoneMap maintenance; `planning.rs:1795` **panics in debug builds** and plans non-ascending compaction groups in release builds; `count_pushdown.rs:212-213` fails safe by disabling `COUNT(*)` pushdown.
- **Executable / Reproducible Evidence**: Load a legacy manifest with `fragments` ordered `[id=2, id=0, id=1]`: `binary_search_by_key(&0, ...)` returns `Err`, `planning.rs:1795` panics in debug mode, and `count_pushdown.rs:213` returns `false`.
- **Interaction with Metadata Externalization**: Independent (automatically eliminated once all callers route through `TableView::load_fragment` / `stream_fragments`).
- **Minimal Recommended Fix**: Route `fts.rs:148`, `receipt.rs:125`, `zonemap.rs:62`, and `count_pushdown.rs:212` through `dataset.find_fragment(u64::from(id))`, and sort fragments by ID in `planning.rs:1793` if not already sorted.

---

### `BUG-LANCE-20`: `Scanner::scalar_hit_counter` Blindly Trusts Untrusted Legacy `fragment.num_rows()` (`writer_version == None`)
- **Severity**: Medium
- **Component / Crate**: `lance` (`dataset/scanner/metadata.rs`)
- **Source Location**: [`rust/lance/src/dataset/scanner/metadata.rs:506-528`](../../rust/lance/src/dataset/scanner/metadata.rs#L506-L528)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/dataset/scanner/metadata.rs:512-521
  for fragment in fragments {
      count += match fragment.num_rows() {
          Some(rows) => rows,
          None => scope.dataset.count_rows_in_fragments(&[fragment.id as u32]).await?,
      } as u64;
  }
  ```
- **Root Cause & Trigger Condition**: Unfiltered scans requesting `TrackTotalHits` trust `fragment.num_rows()` directly without checking `scope.dataset.manifest().writer_version.is_some()` (unlike `TableView::count_rows` at `table.rs:765` and `plan_metadata_scan_range` at `plan.rs:1079`).
- **User-Visible Impact**: On legacy manifests (`writer_version == None`) with inaccurate cached `physical_rows` (issue #1531), `QueryResult::total_hits` silently returns an incorrect exact total hit count.
- **Executable / Reproducible Evidence**: Run an unfiltered paginated/FTS/scalar scan with `TrackTotalHits::Exact` on a legacy dataset (`writer_version == None`) carrying a stale `physical_rows` value: `total_hits` reports the stale metadata number while actual returned rows differ.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Check `let trust_metadata = scope.dataset.manifest().writer_version.is_some();` and match `if trust_metadata { fragment.num_rows() } else { None }` before falling back to `count_rows_in_fragments`.

---

### `BUG-LANCE-21`: `FilteredReadExec::statistics_from_inputs` Hard-Errors on Missing `num_rows()` & Both Scan Nodes Advertise Untrusted Legacy Counts as `Precision::Exact`
- **Severity**: Medium
- **Component / Crate**: `lance` (`io/exec/filtered_read.rs`, `io/exec/scan.rs`)
- **Source Locations**:
  - [`rust/lance/src/io/exec/filtered_read.rs:4127-4144`](../../rust/lance/src/io/exec/filtered_read.rs#L4127-L4144)
  - [`rust/lance/src/io/exec/scan.rs:1185-1238`](../../rust/lance/src/io/exec/scan.rs#L1185-L1238)
- **Verbatim Code**:
  ```rust
  // rust/lance/src/io/exec/filtered_read.rs:4137-4144
  } else {
      if fragments.iter().any(|f| f.num_rows().is_none()) {
          return Err(DataFusionError::Internal(
              "Fragments are missing row count stats".to_string(),
          ));
      }
      fragments.iter().map(|f| f.num_rows().unwrap() as u64).sum()
  };
  ```
- **Root Cause & Trigger Condition**:
  1. When `with_deleted_rows == false`, `FilteredReadExec::statistics_from_inputs` returns `Err(DataFusionError::Internal)` whenever *any* fragment has `f.num_rows().is_none()` (e.g., any deletion file with `num_deleted_rows: None` or legacy fragment with `physical_rows: None`), whereas the `with_deleted_rows == true` branch directly above (`L4133-4135`) properly returns `Statistics::new_unknown` (`Precision::Absent`).
  2. Neither `FilteredReadExec` (`with_deleted_rows == false`) nor `LanceScanExec::partition_statistics` (`scan.rs:1206-1238`, `with_make_deletions_null == false`) checks `manifest().writer_version.is_some()`, advertising untrusted legacy counts as `Precision::Exact(row_count)` (even though `scan.rs:1187` explicitly checks `writer_version.is_none()` on the `with_make_deletions_null == true` branch directly above!).
- **User-Visible Impact**: DataFusion optimizer passes that request `partition_statistics` fail with `Internal("Fragments are missing row count stats")` on tables with uncounted deletion files, or optimize queries (e.g., `AggregateStatistics` exact count elimination) using wrong `Precision::Exact` statistics on legacy manifests.
- **Executable / Reproducible Evidence**: Call `filtered_read_exec.partition_statistics(None)` on a dataset where a fragment has `deletion_file: Some(DeletionFile { num_deleted_rows: None, .. })` -> returns `Err(DataFusionError::Internal)`. On a dataset with `writer_version: None`, both scan nodes emit `Precision::Exact(untrusted_count)`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Return `Statistics::new_unknown(self.schema().as_ref())` (`Precision::Absent`) whenever `manifest().writer_version.is_none()` or any fragment has `num_rows().is_none()`.

---

### `BUG-LANCE-22`: Java `ManifestSummary.fromMetadata` Silently Defaults Missing Keys (Including `total_rows`) to `"0"`
- **Severity**: Medium
- **Component / Crate**: Java API (`org.lance.ManifestSummary`)
- **Source Location**: [`java/src/main/java/org/lance/ManifestSummary.java:83-101`](../../java/src/main/java/org/lance/ManifestSummary.java#L83-L101)
- **Verbatim Code**:
  ```java
  // java/src/main/java/org/lance/ManifestSummary.java:83-92
  public static ManifestSummary fromMetadata(Map<String, String> map) {
    long totalFragments = Long.parseLong(map.getOrDefault(TOTAL_FRAGMENTS_KEY, "0"));
    ...
    long totalRows = Long.parseLong(map.getOrDefault(TOTAL_ROWS_KEY, "0"));
  ```
- **Root Cause & Trigger Condition**: Uses `map.getOrDefault(key, "0")` for every summary metric. If a version metadata map omits `total_rows` (e.g., older JNI, partial metadata, or custom metadata maps), `fromMetadata` silently fabricates `totalRows = 0L` instead of failing or returning an absent/optional state.
- **User-Visible Impact**: Downstream engines relying on exception-based fallback (specifically `lance-spark` `LanceScanBuilder.getCountFromMetadata` — see `BUG-SPARK-04`) silently serve `SELECT COUNT(*) = 0` on non-empty tables.
- **Executable / Reproducible Evidence**: Call `ManifestSummary.fromMetadata(Collections.emptyMap()).getTotalRows()` -> returns `0L` with no exception.
- **Interaction with Metadata Externalization**: Independent (directly compounds `BUG-LANCE-15` and `BUG-SPARK-04`).
- **Minimal Recommended Fix**: Validate required keys are present in `fromMetadata` (throwing `IllegalArgumentException` or returning `Optional<ManifestSummary>` / `OptionalLong` fields when absent).

---

### `BUG-LANCE-23`: `Table::take_blobs_by_indices` Leaks `RowAddress::TOMBSTONE_ROW` (`u64::MAX`) on Out-of-Bounds Indices
- **Severity**: Low
- **Component / Crate**: `lance-table-runtime` (`blob/read/selection.rs`)
- **Source Location**: [`rust/lance-table-runtime/src/blob/read/selection.rs:79-86`](../../rust/lance-table-runtime/src/blob/read/selection.rs#L79-L86)
- **Verbatim Code**:
  ```rust
  // rust/lance-table-runtime/src/blob/read/selection.rs:79-86
  pub async fn take_blobs_by_indices(&self, indices: &[u64], column: impl AsRef<str>) -> Result<Vec<Option<BlobFile>>> {
      let addresses = row_offsets_to_row_addresses(&self.get_fragments(), indices).await?;
      self.take_blobs_by_addresses(&addresses, column).await
  }
  ```
- **Root Cause & Trigger Condition**: `row_offsets_to_row_addresses` maps out-of-bounds logical row indices to `RowAddress::TOMBSTONE_ROW` (`u64::MAX`). Unlike `Table::take` (which validates index bounds and reports `"take index X is out of bounds for a table with Y rows"`), `take_blobs_by_indices` forwards `u64::MAX` directly to `take_blobs_by_addresses`.
- **User-Visible Impact**: Out-of-bounds blob take indices fail with the confusing internal-looking error `"rowaddr 18446744073709551615 belongs to non-existent fragment: 4294967295"` (while also eagerly cloning all fragments via `self.get_fragments()`).
- **Executable / Reproducible Evidence**: Call `table.take_blobs_by_indices(&[999_999], "blob_col")` on a 10-row table -> `row_offsets_to_row_addresses` produces `[u64::MAX]` -> `take_blobs_by_addresses` rejects fragment `4294967295`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Check for `RowAddress::TOMBSTONE_ROW` (or validate `indices` against table row count before calling `take_blobs_by_addresses`) and return a clear `Error::invalid_input` out-of-bounds message.

---

### `BUG-LANCE-24`: `PyRewriteResult::__repr__` Prints `original_fragments` Twice Instead of `new_fragments`
- **Severity**: Low
- **Component / Crate**: `pylance` (`python/src/dataset/optimize.rs`)
- **Source Location**: [`python/src/dataset/optimize.rs:503-521`](../../python/src/dataset/optimize.rs#L503-L521)
- **Verbatim Code**:
  ```rust
  // python/src/dataset/optimize.rs:504-520
  let orig_fragment_reprs: String = self.original_fragments(py)?...;
  let new_fragment_reprs: String = self.original_fragments(py)?...; // <-- copy-paste bug!
  Ok(format!("RewriteResult(read_version={}, new_fragments=[{}], old_fragments=[{}])", ...))
  ```
- **Root Cause & Trigger Condition**: Line 511 calls `self.original_fragments(py)?` a second time instead of `self.new_fragments(py)?`.
- **User-Visible Impact**: `repr(rewrite_result)` in Python displays the old fragments under `new_fragments=[...]`, misleading operators debugging distributed compaction tasks.
- **Executable / Reproducible Evidence**: Run `repr(task.execute(ds))` on any Python compaction task -> `new_fragments=[...]` prints the exact same fragment IDs as `old_fragments=[...]`.
- **Interaction with Metadata Externalization**: Independent.
- **Minimal Recommended Fix**: Change line 511 from `self.original_fragments(py)?` to `self.new_fragments(py)?`.

---

## Part 2: Confirmed Upstream Bugs in `lance-spark` (`HEAD 1caacd2a8`)

> **Version-skew context**: `repos/lance-spark` (`1caacd2a8`, June 2026) targets `lance 8.0.0-beta.9`, whereas `repos/lance` (`8a258ddbc`, Dec 2026) is `17.0.0-beta.2`. Notes below explicitly flag where `lance 17.0.0-beta.2` already provides the server-side API needed to fix a Spark bug.

### `BUG-SPARK-01`: `ZonemapFragmentPruner` + `LanceScan.pruneByZonemapStats` Silently Drop Unindexed / Newly-Appended Fragments
- **Severity**: Critical
- **Component / Crate**: `lance-spark-base` (`read/ZonemapFragmentPruner.java`, `read/LanceScan.java`)
- **Source Locations**:
  - [`lance-spark-base_2.12/src/main/java/org/lance/spark/read/ZonemapFragmentPruner.java:164-172, 231-255`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-base_2.12/src/main/java/org/lance/spark/read/ZonemapFragmentPruner.java#L164-L172)
  - [`lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScan.java:363-392`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScan.java#L363-L392)
- **Verbatim Code**:
  ```java
  // ZonemapFragmentPruner.java:164-171
  Set<Integer> matchingFragments = new HashSet<>();
  for (ZoneStats zone : stats) {
    if (zoneMatchesComparison(zone, target, type)) {
      matchingFragments.add(zone.getFragmentId());
    }
  }
  return Optional.of(matchingFragments);

  // LanceScan.java:378-381
  List<LanceSplit> pruned = allSplits.stream()
      .filter(split -> split.getFragments().stream().anyMatch(allowedIds::contains))
      .collect(Collectors.toList());
  ```
- **Root Cause & Trigger Condition**: `dataset.getZonemapStats(col)` returns `ZoneStats` *only* for fragments covered by committed zonemap index segments. `ZonemapFragmentPruner` builds an allow-list containing exclusively fragment IDs present in `stats`, and `LanceScan.pruneByZonemapStats` discards every split whose fragment IDs are not in `allowedIds`. Any fragment appended after `CREATE INDEX` (not yet indexed into the zonemap) is absent from `stats`, so it is **never added to `matchingFragments`** and is unconditionally pruned! The same bug also mishandles data overlays and fragment-reuse translated fragments.
- **User-Visible Impact**: **Silent data loss on Spark `SELECT ... WHERE` queries** against any partially indexed table — all newly appended rows vanish from filtered query results until `OPTIMIZE INDEX` runs.
- **Executable / Reproducible Evidence**: Create a Lance table with column `id`, build a ZoneMap index on `id`, append a new fragment containing `id = 42` without optimizing the index, and run `SELECT * FROM tbl WHERE id = 42` in Spark: `ZoneStats` lacks the new fragment ID, `allowedIds` excludes it, and Spark silently returns 0 rows.
- **Interaction with Metadata Externalization**: **Prerequisite for Spark** — `lance 17.0.0-beta.2` already provides `Dataset.candidateFragmentIds(filter)` (which evaluates zonemaps + coverage bitmaps + overlays + FRI safely inside Rust without exporting raw `ZoneStats` or all `FragmentMetadata`s).
- **Minimal Recommended Fix**: Replace client-side `ZonemapFragmentPruner` with `Dataset.candidateFragmentIds(filter)` when upgrading `lance-spark` to `lance 17.x` (or on `8.0.0-beta.9`, explicitly union all fragments not covered by `stats` into `allowedIds`, i.e., `unindexedIds = allFragmentIds - coveredByStats`, and fall back when overlays/FRI are present).

---

### `BUG-SPARK-02`: `UpdateColumnsBackfillBatchWrite` Marks Every Unmodified Fragment as Modified in `Operation.Update`
- **Severity**: High
- **Component / Crate**: `lance-spark-base` (`write/UpdateColumnsBackfillBatchWrite.java`)
- **Source Location**: [`lance-spark-base_2.12/src/main/java/org/lance/spark/write/UpdateColumnsBackfillBatchWrite.java:137-155`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-base_2.12/src/main/java/org/lance/spark/write/UpdateColumnsBackfillBatchWrite.java#L137-L155)
- **Verbatim Code**:
  ```java
  // UpdateColumnsBackfillBatchWrite.java:141-154
  try (Dataset dataset = Utils.openDatasetBuilder(writeOptions).build()) {
    // Add unmodified fragments back
    dataset.getFragments().stream()
        .filter(f -> !updatedFragmentIds.contains(f.getId()))
        .map(Fragment::metadata)
        .forEach(updatedFragments::add);

    Update update = Update.builder()
        .updatedFragments(updatedFragments)
        .fieldsModified(fieldsModified)
        .updateMode(Optional.of(Update.UpdateMode.RewriteColumns))
        .build();
  ```
- **Root Cause & Trigger Condition**: Lines 143–146 copy-pasted `AddColumnsBackfillBatchWrite`'s `Operation.Merge` logic (which replaces the entire fragment list) into `Operation.Update` (which retains unmodified fragments automatically and treats `updatedFragments` as the set of fragments actually mutated by the operation).
- **User-Visible Impact**: Updating 1 fragment via Spark `UPDATE COLUMNS FROM` marks **all N fragments** in the table as modified on `fieldsModified`, causing: (1) **false OCC commit conflicts** against concurrent writers touching completely disjoint fragments; (2) **whole-table index invalidation** on all indices covering `fieldsModified` (forcing full re-indexing of untouched fragments); (3) **O(N) double JNI serialization** and bloated transaction files.
- **Executable / Reproducible Evidence**: Run `UpdateColumnsBackfillBatchWrite` touching only fragment `0` of a 100-fragment indexed table while another writer concurrently updates fragment `99`: the transaction lists all 100 fragments in `updatedFragments`, triggering conflict against fragment `99` and pruning fragments `1..99` from indices on `fieldsModified`.
- **Interaction with Metadata Externalization**: **Prerequisite for Spark** — eliminates an accidental Class 7 full-table JNI round-trip on Spark column updates.
- **Minimal Recommended Fix**: Delete lines 142–146 so `Operation.Update.updatedFragments` contains only the fragments actually rewritten by the Spark tasks.

---

### `BUG-SPARK-03`: Signed `int` Widening (`Long.valueOf(int)`) and Catalyst `ShiftRight` (`>>`) Corrupt Fragment IDs `>= 2^31`
- **Severity**: High
- **Component / Crate**: `lance-spark-base`, `lance-spark-3.4`, `lance-spark-3.5`
- **Source Locations**:
  - [`lance-spark-base_2.12/src/main/java/org/lance/spark/join/FragmentAwareJoinUtils.java:74-77`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-base_2.12/src/main/java/org/lance/spark/join/FragmentAwareJoinUtils.java#L74-L77)
  - [`lance-spark-3.5_2.12/src/main/java/org/lance/spark/write/SparkPositionDeltaWrite.java:207`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-3.5_2.12/src/main/java/org/lance/spark/write/SparkPositionDeltaWrite.java#L201-L210)
  - [`lance-spark-3.4_2.12/src/main/java/org/lance/spark/write/SparkPositionDeltaWrite.java:186`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-3.4_2.12/src/main/java/org/lance/spark/write/SparkPositionDeltaWrite.java#L180-L189)
- **Verbatim Code**:
  ```java
  // FragmentAwareJoinUtils.java:74-77
  public static Expression createFragmentIdExtractor(Expression rowAddrExpr) {
    // rowaddr >>> 32 (logical right shift)
    return new ShiftRight(rowAddrExpr, Literal.create(32, DataTypes.IntegerType));
  }

  // SparkPositionDeltaWrite.java:207 (3.5) / 186 (3.4)
  removedFragmentIds.add(Long.valueOf(deletionResult.getKey()));
  ```
- **Root Cause & Trigger Condition**:
  1. `FragmentAwareJoinUtils.createFragmentIdExtractor` comments `// rowaddr >>> 32 (logical right shift)` yet constructs Catalyst `ShiftRight` (signed arithmetic `>>`) instead of `ShiftRightUnsigned` (`>>>`), producing negative 64-bit longs for `rowaddr` with fragment ID `>= 2^31` (mismatching `extractFragmentId` at L51 which uses `>>> 32`).
  2. `SparkPositionDeltaWrite` converts `Integer` fragment IDs to `Long` via `Long.valueOf(int)` (sign-extending negative `int`s representing unsigned `u32` IDs `>= 2^31`) instead of `Integer.toUnsignedLong(...)`, passing negative fragment IDs into `Update.removedFragmentIds`.
- **User-Visible Impact**: Position-delta `DELETE`/`MERGE` commits fail or silently fail to remove fully-deleted fragments with ID `>= 2^31`, and fragment-aware joins mis-partition or fail to match rows for fragments with ID `>= 2^31`.
- **Executable / Reproducible Evidence**: For `rowaddr = (0x8000_0000L << 32) | 5L`, `ShiftRight(rowaddr, 32)` evaluates to `-2147483648L` (`0xFFFF_FFFF_8000_0000L`) whereas `>>> 32` evaluates to `2147483648L`; `Long.valueOf(-2147483648)` puts `-2147483648L` into `removedFragmentIds` instead of `2147483648L`.
- **Interaction with Metadata Externalization**: Independent (paired with `BUG-LANCE-07` in `lance-jni`).
- **Minimal Recommended Fix**: Use `new ShiftRightUnsigned(...)` in `FragmentAwareJoinUtils.java:76` and `Integer.toUnsignedLong(deletionResult.getKey())` in `SparkPositionDeltaWrite.java:207` (and `3.4:186`).

---

### `BUG-SPARK-04`: `LanceScanBuilder.getCountFromMetadata` Silently Serves `0` or Undercounted `SELECT COUNT(*)` from `ManifestSummary`
- **Severity**: Medium
- **Component / Crate**: `lance-spark-base` (`read/LanceScanBuilder.java`)
- **Source Location**: [`lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScanBuilder.java:387-415`](https://github.com/lance-format/lance-spark/blob/1caacd2a8b7cbad84cc770facc5818f136dbda22/lance-spark-base_2.12/src/main/java/org/lance/spark/read/LanceScanBuilder.java#L387-L415)
- **Verbatim Code**:
  ```java
  // LanceScanBuilder.java:389-415
  if (pushedPredicates.length == 0) {
    Optional<Long> metadataCount = getCountFromMetadata(getOrOpenDataset());
    if (metadataCount.isPresent()) {
      ...
      this.localScan = new LanceLocalScan(countSchema, rows, readOptions.getDatasetUri());
      return true;
    }
  }
  ...
  private static Optional<Long> getCountFromMetadata(Dataset dataset) {
    try {
      ManifestSummary summary = dataset.getVersion().getManifestSummary();
      return Optional.of(summary.getTotalRows());
    } catch (Exception e) {
      return Optional.empty();
    }
  }
  ```
- **Root Cause & Trigger Condition**: `getCountFromMetadata` unconditionally trusts `ManifestSummary.getTotalRows()` as an exact `SELECT COUNT(*)` answer via `LanceLocalScan`, relying solely on catching an `Exception` to fall back to a scan. This compounds directly with:
  - `BUG-LANCE-22` (`ManifestSummary.fromMetadata` silently defaults missing `total_rows` to `"0"` without throwing), AND
  - `BUG-LANCE-15` (`Manifest::summary()` silently skips fragments where `f.num_rows()` is `None`, e.g., legacy `physical_rows: None` or `deletion_file.num_deleted_rows: None`, and does not check `writer_version.is_some()`).
- **User-Visible Impact**: Spark `SELECT COUNT(*)` silently returns `0` or an undercounted integer without scanning the table or raising any error.
- **Executable / Reproducible Evidence**: Run `SELECT COUNT(*)` in Spark on a table containing a fragment with `deletion_file.num_deleted_rows == None` (or a version metadata map lacking `total_rows`): `getCountFromMetadata` returns `Optional.of(partial_or_zero)` and `LanceLocalScan` returns the wrong count directly to Spark.
- **Interaction with Metadata Externalization**: Independent (directly depends on fixing `BUG-LANCE-15` and `BUG-LANCE-22`, or calling `dataset.countRows()` when summary completeness is not guaranteed).
- **Minimal Recommended Fix**: Fall back to `dataset.countRows()` (or scan) whenever `total_rows` is absent or the snapshot summary cannot prove exactness for all fragments (`writer_version.is_some()` and all fragments have exact `num_rows()`).

---

## Appendix A: Reconciliation, Deduplication Ledger & Downgraded Candidates

All **30 candidate bugs** reported across the five domain notes (`01`..`05`) were individually source-verified against `repos/lance @ 8a258ddbc` and `repos/lance-spark @ 1caacd2a8`. Below is the complete 1-to-1 accounting:

### 1. Deduplications & Cross-Repo Splits
| Original Candidates | Resolution in This Report | Rationale |
|---|---|---|
| `core-lifecycle` Bug 5 + `scan-read` Bug 6 | Merged into **`BUG-LANCE-03`** | Same root cause: direct `pub manifest` mutation (`dataset/fragment.rs:636`, `blob/clone.rs:319`) desyncing `TableState::fragment_bitmap` & `TableView::find_fragment`. |
| `core-lifecycle` Bug 4 + `bindings-ext` B7 | Merged into **`BUG-LANCE-18`** | Exact same version-walking loop defects (`get_transactions` in `lance-table-runtime/src/manifest.rs:1365-1388` and copy-pasted `list_transactions` in `python/src/debug.rs:117-140`). |
| `index-audit` Bug 5 + `scan-read` Bug 5 | Merged into **`BUG-LANCE-19`** | Same root cause: assuming `manifest.fragments` is sorted by `id` instead of calling `find_present_fragment` (noting `count_pushdown.rs:205-214` fails safe while the other 4 sites drop fragments or panic in debug). |
| `bindings-ext` B3 | Split into **`BUG-LANCE-07`** + **`BUG-SPARK-03`** | Separate repositories (`lance` JNI vs `lance-spark` Java/Catalyst) with distinct root-cause sites sharing the unsigned `u32` fragment-ID contract. |
| `bindings-ext` B8 | Split into **`BUG-LANCE-22`** + **`BUG-SPARK-04`** | Separate repositories (`org.lance.ManifestSummary` vs `lance-spark` `LanceScanBuilder`) that compound with `BUG-LANCE-15`. |

### 2. Downgraded / Non-Bug Operational Caveats (Excluded from Bug Count)
1. **Downgraded (`bindings-ext` B9) — `rust/lance-namespace-impls/src/dir/namespace.rs:1825-1831` (`DirectoryNamespace::get_table_stats`)**:
   - **Finding**: Spawns `futures::future::try_join_all` across all N `dataset.get_fragments()` calling `f.count_rows(None)` without `buffer_unordered` concurrency throttling.
   - **Why excluded from correctness bugs**: This is a **scalability / resource-exhaustion hotspot** (FD exhaustion / S3 503 throttling on tables with thousands of legacy fragments), not a logic correctness bug. Tracked in `MATERIALIZATION_HOTSPOTS.md`.
2. **Hygiene Note (`tx-audit`) — `rust/lance-table/src/transaction/manifest_build.rs:1389-1391`**:
   - Dead `let mut target_ids: HashSet<u64>` populated on every `Operation::Update` commit and never read (wasted O(K) allocation, no correctness impact).
3. **Invariant Caveat (`tx-audit`) — `rust/lance-table/src/transaction/staged.rs:141-152`**:
   - `StagedChanges::resolve_created_at_versions` falls back to `self.working.base_version() + 1` for rows absent from `live_fragments`. Safe under current staged-update invariants (rows come from `live_fragments`), though fragile if newly-inserted rows ever enter that path.
