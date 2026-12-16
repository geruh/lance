# Completing Transaction V2 and Staged Transactions: Architecture & PR Roadmap

**Integrated Branch:** `exp/txnv2-integrated` at `5bac5511bf5cdd8b336182f00acf512704cd3895`  
**Worktree:** `/Users/viltrum/workspace/worktrees/txnv2-integrated`  
**Baseline (`BASE_SHA`):** `12cd73b96792eee3b226a5dbb47adb499f8d6712` (`upstream/main` after PRs 1, 2, 3, 5 + PR 4 stacked locally from `339b00980f`)

---

## 1. Executive Summary & Commit Lineage

Building directly on the landed horizontal PRs (`#12628`, `#12639`, `#12642`, `#12644`) and PR 4 (`#12676` / `38514a005c`), this effort completes **Transaction V2 & Staged Transactions** as a unified, composable, high-performance facility across `lance-table`, `lance-table-runtime`, `lance-index`, and `lance`.

### Commit History on `exp/txnv2-integrated`
1. `77c3cc94ed` — `lance-table`: `StagedChanges` multi-op lowering (`stage_appended_fragments`, `stage_deletions`, `stage_update`, `stage_rewrite_step`, `stage_index_segments`, `stage_drop_index`, `stage_add_bases`, `stage_alter_columns`, `stage_drop_columns`), `WorkingManifest::set_initial_indices`, `row_version.rs` strict decode error propagation, and safe provisional row-ID reclamation (never reclaiming unknown external deletion files).
2. `5cbcc44640` — `lance-table-runtime`: multi-base `CommitArtifacts` reclamation (`with_fragment_in_base`, `with_blob_in_base`), `InsertBuilder::*_with_artifacts`, `TableStorage::apply_defaults_to_write_params`, `FragmentCreateBuilder::{storage, base_paths}`, and `CommitBuilder::with_expected_absent_indices`.
3. `20938af6b9` (`FOUNDATION_SHA`) — `lance`: physical uncommitted execution seams (`DeleteBuilder::{with_deletion_options, execute_staged_data}`, `UpdateBuilder` `execute_staged` with `BlobPayloadInventory`, `MergeInsertJob::{with_deletion_options, disallow_in_place, execute_staged*}`, and `IndexSegmentBuilder` helpers from `#11382`).
4. `5c3935c76d` — `lance`: unified `StagedTransaction` (`Dataset::begin_transaction(&self)` sync entry with lazy index loading, `add_bases`, `append*`, `append_fragments`, `delete`, `delete_expr`, `stage_deletions`, `update()`, `merge_insert()`, `create_index`, `extend_index`, `optimize_indices`, `drop_index`, `stage_index_segments`, `alter_columns`, `drop_columns`, `scan`, `scan_async`, `commit`/`commit_with`, multi-base `abort().await`).
5. `ad646911e4` — Cross-crate staged-local inline deletion support (`DeletionWriteOptions::with_inline_for` + `StagedTransaction::deletion_write_options`), plus all 6 Phase 3 workloads, schema-evolution probes, and the stress matrix.
6. `5bac5511bf` (final `HEAD`) — Phase 6 fixes surfaced by Blind DX Pairs 2B and 3B: preserved modified `append_base` / dirty flags across lazy `ensure_indices_loaded()` and removed the `self.storage.is_some()` gate from `FragmentCreateBuilder::resolve_destination`'s `base_paths` bypass.

---

## 2. Final 4-Crate Architecture & Verified Dependency DAG

Verified via `cargo tree --depth 1` on `txnv2-integrated` (zero upward dependencies introduced):

| Crate | Verified Owns | Must NOT Depend On |
| --- | --- | --- |
| **`lance-table`** | Actions (`CompositeOperation`, `AddFragment`, `SetDeletionFile`, `RemoveFragment`, `AddIndexSegment`, `DropIndex`, `AddBase`, `AlterField`, `DropField`), `WorkingManifest`, `StagedChanges`, `StepOutcome`, `ManifestBuildConfig`, row-ID/version rules, `Footprint`/`Window` rebase & conflict checks | `lance-table-runtime`, `lance-index`, `lance`, object-store I/O |
| **`lance-table-runtime`** | Physical fragment/deletion/blob writes (`FragmentCreateBuilder`, `InsertBuilder::write_uncommitted_fragments*`, `write_deletions`, `DeletionWriteOptions::with_inline_for`), `TableStorage` & `FragmentReadContext`, `CommitArtifacts` reclamation, `CommitBuilder` publication & `ManifestPublication` retry loop | `lance-index`, `lance`, `Dataset` |
| **`lance-index`** | Index algorithms, scalar plugin registry & capabilities (`ScalarIndexPlugin`), vector/scalar training & search primitives | `lance-table-runtime`, `lance` |
| **`lance`** | Public `Dataset`, `Dataset::begin_transaction()`, `StagedTransaction` + `StagedUpdateBuilder` / `StagedMergeInsertBuilder` / `StagedCommitBuilder`, DataFusion planning, `DeleteBuilder` / `UpdateJob` / `MergeInsertJob` / `IndexSegmentBuilder` physical seams | Duplicate action/conflict/manifest rules |

---

## 3. Public `StagedTransaction` Surface

```rust
let mut tx = dataset.begin_transaction()?; // Synchronous; zero I/O until indices/scan needed

tx.add_bases(bases)?;
tx.append(batches).await?;
tx.append_with_params(batches, &params).await?;
tx.append_stream_with_params(stream, &params).await?;
tx.append_fragments(worker_fragments)?;

tx.delete("id = 1").await?;
tx.stage_deletions(deletion_artifacts).await?;

tx.update().update_where("id = 2")?.set("val", "'v2'")?.execute().await?;
tx.merge_insert(&["id"]).when_matched(WhenMatched::UpdateAll).execute(source).await?;

tx.create_index(&["id"], IndexType::BTree, Some("id_idx".into()), &params).await?;
tx.extend_index("id_idx").await?;
tx.optimize_indices(&opts).await?;
tx.stage_index_segments("dist_idx", segments).await?;
tx.drop_index("old_idx").await?;

tx.alter_columns(&alterations).await?;
tx.drop_columns(&["obsolete"]).await?;

let scanner = tx.scan_async().await?; // observes staged writes + indices
let dataset = tx.commit().await?;      // or tx.commit_with().with_properties(...).execute().await
// Or explicit destructive cancellation across all bases:
// tx.abort().await?;
```

### Consumer Mapping
- **In-process Rust / Python / Java bindings**: Hold `StagedTransaction`; `begin_transaction()` is cheap/sync, failed steps preserve prior staged state cleanly (`rollback` per-step), `drop(tx)` keeps open `tx.scan()` handles valid, and `tx.abort().await` explicitly reclaims all uncommitted multi-base artifacts written through `tx`.
- **Distributed Engines (Spark, Ray, Trino, Sophon)**:
  - **Workers** construct `FragmentCreateBuilder::new(uri).storage(&storage).base_paths(&bases).schema(&schema).write_params(&params).write_fragments(stream)` (or `base_paths` + explicit `data_storage_version` without `TableStorage`) — verified via `ProxyObjectStore` never to touch `_versions` or `_latest.manifest`.
  - **Index builders** construct `dataset.index_segment_builder(&cols, index_type, &params).fragments(frag_ids).execute().await` without `&mut Dataset`.
  - **Coordinator** opens `dataset.begin_transaction()?`, calls `tx.append_fragments(...)` + `tx.stage_index_segments(...)` + `tx.extend_index(...)`, and publishes atomically via `tx.commit().await`.

---

## 4. Key Correctness, Benchmark, and Blind DX Findings

Detailed evidence is recorded in the sibling phase reports:
- **Workloads & Correctness** ([`txnv2_correctness_and_probes.md`](file:///Users/viltrum/.gemini/antigravity/brain/efd085b9-7f75-45a0-bd6a-c5229410c4fd/txnv2_correctness_and_probes.md)): All 6 workloads, schema-evolution probes, and the stress matrix pass. The stress matrix caught a real cross-crate edge case where partially updating a local staged fragment in a `enable_stable_row_ids: true` table failed under `lance.inline_deletions_max_bytes = 0` because external deletion files cannot prove deleted offsets inside I/O-free `lance-table`. `DeletionWriteOptions::with_inline_for(local_ids)` resolves this cleanly while keeping external-deletion safety strict.
- **Blind Fresh-Agent DX Evaluations** ([`txnv2_dx_evaluation.md`](file:///Users/viltrum/.gemini/antigravity/brain/efd085b9-7f75-45a0-bd6a-c5229410c4fd/txnv2_dx_evaluation.md)):
  - **Pair 1 (`staged delete`)**: Dropped from 2 crates / 5 files (`+274/-54`) on `BASE_SHA` to **1 crate / 3 files (`+62/-3`)** on `FOUNDATION_SHA`.
  - **Pair 3 (Distributed worker + index publish)**: Dropped from 2 crates / 7 files (`+530/-167`) on `BASE_SHA` to **`+83/-4`** on `INTEGRATED_SHA`, where the coordinator & index paths needed zero modifications.
  - **Pair 2 (Held-out `update_config`, honest neutral finding)**: Required nearly identical lines on `INTEGRATED_SHA` (`+250/-9`) and `BASE_SHA` (`+248/-14`) because `StepOutcome` exposes per-field booleans rather than a generic writer-view-dirty bit, and surfaced two concrete bugs (`ensure_indices_loaded()` reset — **fixed in `5bac5511bf`** — and `LanceWriteSeedHook` dropping `staged_indices` when rebuilding `append_base`, logged below).
- **Controlled `--release` Benchmarks** ([`txnv2_benchmarks.md`](file:///Users/viltrum/.gemini/antigravity/brain/efd085b9-7f75-45a0-bd6a-c5229410c4fd/txnv2_benchmarks.md)):
  - Staged append scaling preserves O(1) incremental manifest cost across 1 / 10 / 50 batches (`1.342 / 3.525 / 12.078 ms` median vs `1.579 / 3.265 / 12.415 ms` on `BASE_SHA`).
  - Atomic composite `append + delete + update + create_index` commit is **2.04× faster** than 4 sequential commits (`2.721 ms` median vs `5.555 ms` median).

---

## 5. Final Verification on `5bac5511bf5cdd8b336182f00acf512704cd3895`

| Check | Result |
| --- | --- |
| `cargo fmt --check` | Passed (exit 0) |
| 4-crate `cargo clippy -p lance-table -p lance-table-runtime -p lance-index -p lance --lib --tests -- -D warnings` | Passed (0 warnings) |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps -p lance-table -p lance-table-runtime -p lance-index -p lance` | Passed (0 warnings) |
| `cargo test -p lance-table --lib` | **2,129 passed; 0 failed; 0 ignored** |
| `cargo test -p lance-table-runtime --lib` | **881 passed; 0 failed; 0 ignored** (plus doc-tests passing) |
| `cargo test -p lance-index --lib` | **5,501 passed; 0 failed; 5 ignored** |
| `cargo test -p lance --lib -- dataset::staged dataset::write::delete dataset::write::update dataset::write::merge_insert index::create::tests` | **1,384 passed; 0 failed; 0 ignored** (13,998 filtered out) |
| Diff hygiene (`git diff BASE_SHA..HEAD`) | Zero `.proto` or `pb/` changes; zero new `snapshot` symbols/docs/comments; zero production `#[allow(dead_code)]`; `42 GiB` disk free; all reference checkouts untouched |

---

## 6. Sequenced PR Slicing & Follow-Up Backlog

### Recommended PR Slices from `exp/txnv2-integrated`
1. **PR 4 (`#12676`)**: Merge existing `pr/04-index-segment-builder-and-plugin-caps` (`IndexSegmentBuilder`, plugin capability bridge).
2. **PR A (`lance-table` + `lance-table-runtime`)**: `StagedChanges` multi-op lowering, local fragment aliases, provisional row-ID reclamation with `with_inline_for`, strict `row_version.rs` error propagation, multi-base `CommitArtifacts`, `FragmentCreateBuilder::{storage, base_paths}`, and `with_expected_absent_indices`.
3. **PR B (`lance` Physical Seams)**: `DeleteBuilder::execute_staged_data`, `UpdateBuilder::execute_staged` with `BlobPayloadInventory`, `MergeInsertJob::execute_staged*`, and `IndexSegmentBuilder` helpers (`resolve_segment_target`, `ensure_segment_can_rebase_local_fragments`).
4. **PR C (`lance` Unified `StagedTransaction`)**: `Dataset::begin_transaction()`, full staged operation surface (`add_bases`, `append*`, `append_fragments`, `delete*`, `update()`, `merge_insert()`, `create_index`/`extend_index`/`optimize_indices`/`drop_index`/`stage_index_segments`, `alter_columns`/`drop_columns`, `abort()`), and `workloads.rs` suite.

### Explicit Follow-Up Backlog (Cleanly Scoped Out of This Branch)
1. **Forward `staged_indices` through `LanceWriteSeedHook`**: Preserve `Dataset.staged_indices` when rebuilding `append_base` to `STAGED_VERSION` so staged schema/config changes followed by `append` retain seed/zone-map awareness (uncovered by DX Pair 2A).
2. **Simplify `StepOutcome` / `StagedTransaction` dirty tracking + `ConfigUpdate` special-key predicate**: Collapse `write_schema_dirty` / `write_bases_dirty` into a unified `manifest_view_dirty` (or `append_base_dirty`) signal so future staged metadata ops like `update_config` and `overwrite` need minimal `staged.rs` boilerplate (uncovered by DX Pair 2B).
3. **`serde` support on `Schema` & `BasePath` + `From<ConcreteFileVersion> for LanceFileVersion`**: Reduce `prost` boilerplate for external workers (uncovered by DX Pair 3B).
4. **Held-out operations**: `StagedTransaction::update_config` (`ConfigUpdate`) and `StagedTransaction::overwrite` (`ResetTable`).
5. **Unstaged `CreateIndexBuilder` & legacy cleanup**: Deprecate/converge remaining `begin_experimental_transaction()` callers once downstream callers migrate to `Dataset::begin_transaction()`.
