# Lance Transaction V2 & Staged Transactions — Final Validation, Simplification, and Upstream Readiness Report

**Pinned Upstream Base:** `upstream/main` at [`ea8dc6c80adceea00770629f16a1fe0d6bb588ea`](file:///Users/viltrum/workspace/lance)
**Primary Design Audited:** `exp/staged-design-selected` (`02b77f8afa5080b22534f138da4c3c787a077536`)
**Upstream-Ready Tip:** `final-pr/05-memwal-v2-fencing-and-rte` (`349296f43320548af3268c32e8edf909c713e801`)

> **Evidence Classification Tag Legend**
> - **[Measured]**: Direct test counts, clippy/fmt runs, allocator counters, git diffstats, wall-clock benchmark distributions, or blind-agent experiment metrics executed on this machine.
> - **[Static Analysis]**: Code inspection across `lance`, `lance-table-runtime`, `lance-table`, and workspace consumer trees (`lancedb`, `sophon`, `lance-spark`, `python`, `java`).
> - **[Hypothesis]**: Inferred release-mode scaling, future format/tree migration scope, or design trade-offs beyond directly benchmarked cases.
> - **[Unverified]**: Scenarios not executed directly (for example, `--release` benchmarks, full workspace integration suites outside targeted filters, or live cloud object-store latency).

---

## 1. Executive Verdict

**Verdict: Conditional Go (Resolved on `final-pr/01..05` -> Ready for Staged Upstream Review)**

**[Measured] / [Static Analysis]** `exp/staged-design-selected` (`02b77f8afa`) strictly improves on both the frozen 4-PR MergeInsert baseline (`ba25f10f44`) and the alternative swarm prototypes (`b8496abc5f`, `988f6dc6ba`):
1. It replaces the strategy-shaped transaction DTOs (`StagedRowRewrite`, `StagedColumnRewrite`, `StagedDeletionUpdate`) with a single composable [`StagedStep`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-02-staged-step/rust/lance-table/src/transaction/staged.rs) action composer in `lance-table`, enabling staged `delete`, `update`, and `merge_insert` without touching `lance-table` for operation-specific DTOs.
2. It eliminates `b8496abc5f`'s $O(L^2)$ linear scan over `fragment_tokens` (`8.28 ms` -> `345.7 µs` at 1,000 local fragments, **24.0×** faster **[Measured]**), eliminates `b8496abc5f`'s per-operation lowering/cleanup duplication, and avoids `988f6dc6ba`'s 16-method domain-specific `StepRecorder` surface.
3. On controlled fresh-agent feature/bugfix evaluations (Agents E + Blind Reviewer), `02b77f8afa` won on blind code quality for staged `append_fragments` (**43/50 vs 32/50**) and `add_index_segment` (**44/50 vs 34/50**), tied on artifact bugfix (**41/50 vs 41/50**), and revealed an actionable asymmetric cache gap on `update_config` (**39/50 vs 43/50**) that we resolved in the reconstructed stack.

**[Measured]** Independent correctness (`c3d0fc9a77`) and adversarial review identified **7 concrete defects** on `02b77f8afa` plus **4 cleanup/polish items**; **all 7 defects and the cleanup items were fixed, tested, and verified on `final-pr/01..05`** with **0 ignored bug tests**, **0 test failures**, clean `cargo fmt --check`, clean 4-crate `cargo clippy --all-targets -- -D warnings`, and zero `Cargo.toml`/`Cargo.lock` changes.

---

## 2. Frozen Reference & Evidence Preservation

All baseline, prototype, validation, benchmark, evaluation, and final reconstructed branches remain intact locally (zero remote pushes or upstream modifications):

| Role | Branch | Exact Commit SHA | Worktree / Notes |
|---|---|---|---|
| Pinned Upstream Base | `upstream/main` | `ea8dc6c80adceea00770629f16a1fe0d6bb588ea` | [`/Users/viltrum/workspace/lance`](file:///Users/viltrum/workspace/lance) (clean of tracked edits) |
| Frozen 4-PR Baseline Tip | `pr/mi-04-memwal-v2-fencing-and-rte` | `ba25f10f44469c785133a8cfb196b66fcbc524c7` | Frozen baseline for evals & benchmarks |
| Swarm Design A (Minimalist) | `exp/staged-design-a-minimalist` | `b8496abc5fd85de2801ab7da9379bde280927137` | Preserved locally |
| Swarm Design B (`StagedStep`) | `exp/staged-design-b-staged-step` | `9ac86a1cb0cf143de96015dd400f57230339e41d` | Preserved locally |
| Swarm Design C (`StepRecorder`) | `exp/staged-design-c-independent` | `988f6dc6badc41c2869102450c42d9fb8f7efc12` | Preserved locally |
| Selected Audited Candidate | `exp/staged-design-selected` | `02b77f8afa5080b22534f138da4c3c787a077536` | Primary validation target |
| Section 6 Correctness Audit | `exp/validation-correctness` | `c3d0fc9a77df39f14c92a8fbbb34a904d7ba5fa7` | 15 scenarios + 9 bug reproducers |
| Section 10 Benchmark Harness | `exp/validation-benchmarks` | `8e8c4f8fd7b21267fb37018c0018008c2ee28bd9` | `StatsAllocator` + phased E2E benches |
| SSTable HNSW Reuse Prototype | `exp/sstable-hnsw-reuse` | `90cbae7a6e91035a937b8168ca33be1bca2382db` | Preserved locally |
| Fresh-Agent Evals (8 runs) | `eval/task-{a,b,c,d}-{baseline,selected}` | `2a7549f2`, `31f44ffd`, `58ee1b82`, `4741eabb`, `745dc836`, `5b3c908e`, `d8ab50a5`, `a69797ff` | Preserved branches (`eval/task-*-*`) |
| **Final Upstream PR 1** | `final-pr/01-physical-write-artifacts-and-reclamation` | `f10442b43443024acc00aac62f6433f3a67014ba` | [`pr-01-physical-artifacts`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-01-physical-artifacts) |
| **Final Upstream PR 2** | `final-pr/02-table-staged-step-and-invariants` | `c9d2d067fc87a01e75774110f307a11572772efd` | [`pr-02-staged-step`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-02-staged-step) |
| **Final Upstream PR 3** | `final-pr/03-staged-delete-and-update` | `05449389c65040cdc43240a6ae0ad7b2a9a77557` | [`pr-03-staged-delete-update`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-03-staged-delete-update) |
| **Final Upstream PR 4** | `final-pr/04-staged-merge-insert` | `8a5a6a3f009e87369e35a02e36471828d0c557f8` | [`pr-04-staged-merge-insert`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-04-staged-merge-insert) |
| **Final Upstream PR 5** | `final-pr/05-memwal-v2-fencing-and-rte` | `349296f43320548af3268c32e8edf909c713e801` | [`pr-05-memwal-v2-rte`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte) |

---

## 3. Evaluation Against the Five Amplifications

| Amplification Axis | Finding Summary & Evidence Tag |
|---|---|
| **1. Knowledge Amplification** | **[Static Analysis]** Physical writers (`InsertBuilder`, `DeleteBuilder`, `UpdateJob`, `MergeInsertJob`, `IndexSegmentBuilder`) emit physical facts (`WrittenFragments`, `DeletionArtifacts`, `UncommittedUpdate`, `MergeInsertOutput`, `IndexSegment`) and know zero Transaction V2 internals or cleanup protocols. Callers in `lance` only learn `changes.step(label)` -> `StagedStep` (`fragment_ref`, `add_fragments`, `remove_fragment`, `set_deletion_file`, `tombstone_field_data`, `add_data_file`, `assert_cells_unchanged`, `assert_unique_keys`, `push_action`, `commit`) + `finalize_step(artifacts, result)`. |
| **2. Change Amplification** | **[Measured]** On fresh-agent Task A (`update_config`) and Task B (`append_fragments`), `02b77f8afa` reduced modified crates from **2->1** and **3->2**, and cut prod LOC by **-36%** and **-21%**. On `02b77f8afa`, adding `delete` and `update` required **0 changes to `lance-table`** once `StagedStep` existed (vs `ba25f10f44` requiring bespoke strategy DTOs). Exception observed **[Measured]**: Task D (`add_index_segment`) still touched `lance-table` on *both* bases to fix missing `note_pins_base_version()` in `AddIndexSegment::resolve_coverage` (`Ref::Local`), which is now permanently fixed in PR 2 (`c9d2d067fc`). |
| **3. Decision Amplification** | **[Static Analysis]** `StagedStep` removes per-caller guesswork on local token monotonicity, `base_ref_for_id`, stripping `DataFile.fields`/`base_id` and `DeletionFile.base_id`, atomic rollback on error/drop, and `is_assertable_field` fail-safe pinning (`pins_base_version = true` whenever non-assertable columns are fenced, enforced in PR 2). |
| **4. Verification Amplification** | **[Measured]** Metadata/conflict/invariant logic verifies purely in `lance-table` (`1253 passed` in `0.10 s` on PR 5) and `lance-table-runtime` (`85 write + 261 commit` in `0.34 s`), without constructing `Dataset` or DataFusion plans; E2E multi-op tests stay isolated in `lance::dataset::staged::` (`192 passed` in `0.72 s`). |
| **5. Compilation Amplification** | **[Measured — `debug` profile]** Editing `lance-table/staged.rs` costs **2.73 s** median in `lance-table` vs **31.85 s** downstream in `lance` (**11.7×** cross-crate amplification); editing `lance-table-runtime/deletions.rs` costs **2.62 s** vs **29.10 s** in `lance` (**11.1×**); editing `lance/staged/*.rs` costs **27.5–28.0 s** (`--no-run`) + **~6.5 s** per single `--exact` test (`ld: __eh_frame section too large`). Avoiding `lance-table` edits via `StagedStep` saves the cross-crate tax on new `lance`-layer operations, though `lance` itself remains heavy to link. |

---

## 4. Subtraction & API Surface Audit

From Agent A's audit (`scratch/agent_a_subtraction.md`, 24-action matrix verified across all 24 `for_each_action!` variants) and Agent F's cross-check:

### Retained Types That Earn Their Keep
- **[Static Analysis]** **`StagedStep<'a>`** (9 core builders + `push_action` + `commit`; `data_change` kept as 4-line setter for future compaction/re-encode), **`StepOutcome`** (+ `config_changed: bool` added in PR 2), **`DeletionArtifacts` / `DeletionWriteOptions`** (`with_read_version`, `with_inline_for`, `with_explicit_paths_for`), **`UncommittedUpdate`**, **`MergeInsertOutput` / `MergeInsertWriteResult`**, **`FragmentColumnRewrite`**, **`CommitArtifacts`**, and `lance`'s `pub(super)` helpers (`deletion_write_options`, `committed_deletion_selections`, `stage_deletions`, `finalize_step`, plus shared `resolve_top_level_field_id`).
- **[Static Analysis]** **`CommitArtifacts` + `WrittenFragments` convergence**: Fixed Bugs 1A/1B by returning `target_bases` and `created_blob_payloads` on `WrittenFragments` with `WrittenFragments::commit_artifacts()`, and fixed Bug 1C by having `UpdateJob` track `BlobPayloadInventory` and `StagedUpdateBuilder` call `uncommitted.commit_artifacts()`.

### Subtractions, Narrowings, and Boundary Improvements Landed in PRs 1–5
1. Removed strategy-shaped DTOs (`StagedRowRewrite`, `StagedColumnRewrite`, `StagedDeletionUpdate`) in PR 2.
2. Narrowed `load_last_updated_at_lineage` to private in `rust/lance-table-runtime/src/commit/lineage.rs` (PR 1).
3. Narrowed `lance::dataset::write` deletion re-exports (`DeletionArtifacts`, `DeletionWriteOptions`, `UpdatedDeletionFile`, `FragmentDeletion`) out of `lance::dataset::write` public API (using `lance_table_runtime::write::*` directly inside `lance`, PR 1).
4. Narrowed `WorkingManifest::spilled_row_lineage_ref` to `pub(crate)` in `rust/lance-table/src/transaction/action/apply.rs` (PR 2).
5. Kept `is_assertable_field` `pub` inside private module `assert_cells_unchanged` (PR 2, satisfying `clippy::redundant_pub_crate`).
6. Added `WorkingManifest::field_ref_for_id` and `StagedStep::{field_ref, base_ref}` and unified `StagedStep::tombstone_field_data` to `impl IntoIterator<Item = i32>` (PR 2).
7. Added `StepOutcome::config_changed: bool` (PR 2) and routed `StagedTransaction::mark_sstables_as_compacted` through shared `record_committed_step` (PR 5).

*(Kept intentionally with rationale: `StagedChanges::next_local_fragment_id` stays accessible for `append.rs` tests; `WorkingManifest::{apply_step, validate_step_invariants}` stay `pub(crate)`.)*

---

## 5. Correctness, Ownership & Adversarial Findings + Fixes Applied

Agent B audited all 15 Section 6 scenarios (`c3d0fc9a77`), finding 6 Category 1 bugs (**1A–1F**). Agent F audited `02b77f8afa` and Agents A–E (`agent_f_adversarial.md`), identifying additional edge cases (`AddIndexSegment(Ref::Local)` pinning, `TARGET.` case-insensitivity, delete-only `RewriteRows` with non-assertable fields, and `test_validation_15` queryability). **All were fixed and verified passing in PRs 1–5:**

| ID | Defect on `02b77f8afa` | Root Cause & Fix in `final-pr/01..05` | Verification Status |
|---|---|---|---|
| **1A** | Staged append targeting non-primary `target_bases` leaked `.lance` files on `NotPublished` | Carried `target_bases: Vec<TargetBaseInfo>` in `WrittenFragments` and `WrittenFragments::commit_artifacts()` (**PR 1**) | **[Measured]** `test_audit_14a_append_non_primary_target_base_reclaims_on_conflict` (passed) |
| **1B** | Staged `append` / `append_stream` passed `created_blob_payloads = None`, leaking `_blobs/*.blob` on mid-stream error & conflict | Call-scoped `local_blob_payloads` in `fragments.rs` + `BlobPayloadInventory::extend_from` + `WrittenFragments::created_blob_payloads` (**PR 1**) | **[Measured]** `test_audit_11b`, `test_audit_14c`, `stream_error_cleans_up_managed_blob_payloads` (passed) |
| **1C** | `UpdateJob` / `StagedUpdateBuilder` dropped `_blobs/*.blob` on mid-exec error & conflict | Added `BlobPayloadInventory` tracking + cleanup on error in `UpdateJob`, attached via `UncommittedUpdate::commit_artifacts()` (**PR 1 & PR 3**) | **[Measured]** `update_reclaims_managed_blob_payloads_on_confirmed_conflict`, `test_audit_14d`, `test_staged_update_managed_blob_reclaims_payloads_on_conflict` (passed) |
| **1D** | `StagedStep::assert_cells_unchanged` silently dropped non-assertable fields (`List`, unpacked `Struct`, `Map`, `FixedSizeList<Struct>`, `BlobV2`) | Pinned `self.pins_base_version = true` in `StagedStep::{assert_cells_unchanged, assert_unique_keys}` whenever any field is unassertable; filtered copied columns on row-moving `Update` / `RewriteRows` to assertable fields so `Forbid::RelocationFrom` guards non-assertables without blocking append rebases (**PR 2, PR 3, PR 4**) | **[Measured]** `test_audit_15b`, `test_staged_delete_reading_list_conflicts_and_update_rebases_over_append` (passed) |
| **1E** | Nested struct predicates (`delete("s.x = 1")`, `UpdateIf("target.s.x = 99")`) failed to conflict with `RewriteColumns` | Extracted `resolve_top_level_field_id` + case-insensitive `"target"` matching across `Bare`/`Partial`/`Full` `TableReference`; fixed `delete` `col.relation` extraction and `MergeInsert` `on`/`condition` resolution (**PR 3 & PR 4**) *(Note **[Measured]**: Lance `Schema` rejects `.` in top-level column names at write time in `lance-core/src/datatypes/schema.rs:410`, so `resolve_top_level_field_id` is unit-tested directly against synthetic `lance_core::datatypes::Schema`.)* | **[Measured]** `test_audit_16a` (Cases 1, 2, 3), `test_staged_delete_nested_struct_conflicts_unpacked_and_packed`, `test_resolve_top_level_field_id_exact_and_nested` (passed) |
| **1F** | `StagedStep::add_fragments` mutated `self.actions` & `self.next_local_fragment_id` per loop iteration before later validation | Buffered `staged_actions` + `next_local` locally, committing only after all fragments validate (**PR 2**) | **[Measured]** `test_staged_step_add_fragments_failure_is_atomic` (passed) |
| **Adversarial 1** | Public `AddIndexSegment(Ref::Local)` did not pin `base_version`, risking stale row addresses on rebase | Called `state.note_pins_base_version()` on `Ref::Local` inside `AddIndexSegment::resolve_coverage` (**PR 2**) + upgraded `test_validation_15` to use `ReserveFragmentIds` + `Ref::Committed` and assert BTree queryability (**PR 5**) | **[Measured]** `test_validation_13_14_index_segment_ref_local_pins_base_version_and_conflicts_on_concurrent_append`, `test_validation_14`, `test_validation_15` (passed) |

**Non-bug boundary confirmed [Static Analysis]:** No-op `delete` / `update` / `merge_insert` (matching 0 rows) do not emit `AssertCellsUnchanged` predicates, matching V1 snapshot-isolation semantics. `DeletionArtifacts` always writes to the primary base root (non-primary `target_bases` only store data fragments and blobs).

---

## 6. Distributed Execution & Future Evolution Assessment

From Agent C's workspace consumer traces (`lancedb`, `sophon`, `lance-spark`, `python`, `java`, `90cbae7a6e`) and Section 8 change-amplification stress tests (**[Static Analysis]** unless noted):

- **Fragment tree evolution:** `StagedStep` and all 24 `Action` payloads use `Ref::Committed(u64)` / `Ref::Local(u32)`, so action encoding is invariant to flat `Vec<Fragment>` vs hierarchical fragment metadata trees (provided fragment IDs stay `<= u32::MAX` for `RowAddress`/`RowSelection`). However, `staged_dataset()` (`built_manifest()`), `resolve_created_at_versions` (`live_fragments()`), and `Manifest.fragments` still materialize `Arc<Vec<Fragment>>` today.
- **New index / deletion / file formats:** Adding a `ScalarIndexPlugin` requires **0** changes to `lance-table` or `lance-table-runtime`. Adding a new deletion or file layout requires no changes to `StagedStep`, `Footprint`, or `CommitBuilder` conflict replay beyond `DeletionFile` / `ConcreteFileVersion` encoding.
- **New metadata actions:** `for_each_action!` + `StagedStep::push_action` keep new actions isolated to `actions.proto` + `<new_action>.rs` + `action.rs` with zero changes to `lance-table-runtime` or `lance-index`.
- **Remaining distributed-engine gaps (intentional backlog, outside PRs 1–5):**
  1. `FragmentCreateBuilder::resolve_destination` still loads `Table` when `target_bases` is set, `data_storage_version` is `None`, or blob columns exist; `IndexSegmentBuilder::new` still takes `&Dataset`.
  2. `StagedTransaction` lacks high-level `append_fragments`, `add_bases`, and `stage_index_segments` / `add_index_segment` methods (verified straightforward to add without modifying `lance-table` in Tasks B & D **[Measured]**).
  3. SSTable `IVF_HNSW_SQ` index reuse (`exp/sstable-hnsw-reuse` `90cbae7a6e`) remains blocked on public APIs for written-row PK provenance, minted index-dir registration, and `CommitArtifacts.reclaim_minted_index_dirs` exposure.
  4. `StagedTransaction::commit(self)` consumes `self`, so callers facing `ManifestPublication::Unknown` cannot resume submission from the returned error without checking history via `StagedTransaction::id()`.
  5. `Manifest.fragments` / `Schema` / `BasePath` / `IndexSegment` lack direct `serde` implementations for cross-process JSON RPCs (currently handled via protobuf/FFI wrappers).

---

## 7. Performance & Compilation Benchmarks (`debug` Profile)

All benchmarks were executed by Agent D (`8e8c4f8fd7`, Apple M5 Pro, 18 logical cores, 64 GiB RAM, `rustc 1.98.1`, strictly `debug` profile; `--release` was **[Unverified]**).

### Key Metadata & End-to-End Measurements (**[Measured]**)
| Benchmark | Metric | `ba25f10f44` (Baseline) | `b8496abc5f` (Minimalist) | `02b77f8afa` (`StagedStep`) |
|---|---|---:|---:|---:|
| `append_100` (`lance-table`, N=20) | Median / Allocs / Bytes | 895.1 µs / 2,674 / 501,741 B | 997.0 µs / 2,679 / 504,173 B | 992.8 µs / 2,674 / 501,741 B |
| `append_1000` (`lance-table`, N=20) | Median / Allocs / Bytes | 7.39 ms / 26,244 / 4,805,393 B | 7.28 ms / 26,252 / 4,822,097 B | 7.24 ms / 26,244 / 4,805,393 B |
| `row_rewrite_100` (`lance-table`, N=20) | Median / Allocs / Bytes | 951.4 µs / 3,402 / 715,273 B | 952.8 µs / 3,422 / 860,177 B | 946.2 µs / 3,413 / 725,645 B |
| `col_rewrite_100` (`lance-table`, N=20) | Median / Allocs / Bytes | 1,524.3 µs / 5,934 / 856,521 B | 1,503.5 µs / 5,941 / 909,081 B | 1,510.4 µs / 6,032 / 855,933 B |
| `lookup_step_10` (`lance-table`, N=20) | Median / Bytes | 2.96 µs / 440 B | **1.38 µs** / 160 B | 5.62 µs / 446 B |
| `lookup_step_1000` (`lance-table`, N=20) | Median / Bytes | 263.00 µs / 50,824 B | **8,284.56 µs** (O(L²)) / 16,000 B | **345.73 µs** / 50,830 B |
| `WorkingManifest::clone` (2000 base frags, N=20) | Median / Allocs / Bytes | 0.42 µs / 5 / 399 B | 0.38 µs / 5 / 399 B | 0.38 µs / 5 / 399 B |
| `rebase_meta_mi_10` (`lance-table-runtime`, N=15) | Median / Bytes | 863.7 µs / 405,842 B | 876.3 µs / 405,842 B | 825.0 µs / 405,842 B |
| `commit_rebase_mi_10` (`TempStrDir`, N=15) | Median / Bytes | 3.38 ms / 6,323,989 B | 3.56 ms / 6,323,989 B | 3.44 ms / 6,323,989 B |
| E2E `5_chained_appends_commit` (`lance`, N=12) | Total / `staging_meta` | 3.311 ms / 0.104 ms (3.1%) | 3.344 ms / 0.106 ms (3.2%) | 3.206 ms / 0.105 ms (3.3%) |
| E2E `150frags_merge_insert_commit` (`lance`, N=12) | Total / `staging_meta` | 42.191 ms / 0.367 ms (0.9%) | 41.855 ms / 0.361 ms (0.9%) | 41.808 ms / 0.380 ms (0.9%) |

**Caveats from Adversarial Review:** (1) `debug` mode inflates `physical_io` relative to `staging_meta` and `fsync` (`~1.1–2.5 ms`); (2) `lookup_step_10` in `02b77f8afa` is 4.1× slower than `b8496abc5f` at $L=10$ (5.62 µs vs 1.38 µs) due to eager `HashMap` + `label.into()`, before winning by **24.0×** at $L=1000$; (3) E2E phased timings used duplicated helper runners on warm local disk rather than public builder calls directly.

---

## 8. Controlled Fresh-Agent Blind Evaluations

Agent E executed 8 strictly sequential fresh-agent runs comparing `ba25f10f44` (`baseline`) vs `02b77f8afa` (`selected`), followed by an independent path-scrubbed blind review (`fdc0f27c-bed2-4217-aa20-0d1eec792a4b`):

| Task | Variant | Wall Clock (s) | Turns | Files (Crates) Mod | Prod LOC (+ / -) | Test LOC (+ / -) | Non-Zero Cmds | Blind Quality (/50) | Blind Verdict |
|---|---|---:|---:|---|---:|---:|---:|---:|---|
| **A** (`update_config`) | Baseline (`ba25f10f44`) | 1415.0 | 69 | 5 (`lance`, `lance-table`) | +72 / -5 | +398 / -0 | 2 | **43** | Won |
| **A** (`update_config`) | Selected (`02b77f8afa`) | **914.0** (-35.4%) | **60** | **3** (`lance`) | **+43 / -6** (-36%) | +472 / -0 | **0** | 39 | Lost (manual `append_config_dirty` fixed in PR 2) |
| **B** (`append_fragments`) | Baseline (`ba25f10f44`) | 1481.0 | 91 | 7 (3 crates) | +187 / -43 | +548 / -3 | 3 | 32 | Lost |
| **B** (`append_fragments`) | Selected (`02b77f8afa`) | **1410.0** (-4.8%) | 90 | **5** (`lance`, `ltr`) | **+161 / -21** (-21%) | +384 / -0 | **1** | **43** | **Won decisively** |
| **C** (`target_bases` & blob cleanup) | Baseline (`ba25f10f44`) | 2057.0* | 87 | 4 (2 crates) | +98 / -46 | +615 / -0 | 3 | **41** | Tie |
| **C** (`target_bases` & blob cleanup) | Selected (`02b77f8afa`) | **1099.0** | **68** | 4 (2 crates) | **+56 / -6** (-43%) | +425 / -0 | **2** | **41** | Tie |
| **D** (`add_index_segment`) | Baseline (`ba25f10f44`) | 1434.0 | 97 | 6 (2 crates) | +193 / -7 | +774 / -0 | 4 | 34 | Lost |
| **D** (`add_index_segment`) | Selected (`02b77f8afa`) | **964.0** (-32.8%) | **55** | 6 (2 crates; 0 lines in `table/staged.rs`) | **+129 / -5** (-33%) | +809 / -0 | **2** | **44** | **Won decisively** |

*\*Shared `CARGO_TARGET_DIR` confounder (`[Measured]`): switching sequential branches triggered stale `liblance_table` rebuilds in 5 of 8 runs (`task_a(sel)`, `task_b(sel)`, `task_c(base)`, `task_c(sel)`, `task_d(base)`); `task_c(base)` ran `cargo clean -p lance-table` and 19 cargo invocations, inflating its raw wall-clock time.*

---

## 9. Reconstructed 5-PR Upstream Stack (`final-pr/01..05`)

Every PR below builds cleanly on top of the previous PR with **zero `Cargo.toml`/`Cargo.lock` changes** and **clean `git status -s`**:

| PR | Branch / Commit / Worktree | Files & Exact LOC (`prod` / `test` / `proto+doc`) | Post-Final-Edit Verification (`[Measured]`) |
|---|---|---|---|
| **PR 1** | [`final-pr/01-physical-write-artifacts-and-reclamation`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-01-physical-artifacts)<br>`f10442b43443024acc00aac62f6433f3a67014ba` | **30 files** (`+2461 / -1047`):<br>prod `+1315 / -1017`, test `+1146 / -30` | `cargo fmt --check`: ok; 3-crate Clippy (`-D warnings`): ok; `lance-table transaction::`: `1237 pass`; `ltr write::`: `85 pass`; `ltr commit::`: `260 pass`; `lance dataset::staged::`: `115 pass`; `lance dataset::write::merge_insert::`: `817 pass`; `update_reclaims_managed_blob_payloads_on_confirmed_conflict`: `1 pass` |
| **PR 2** | [`final-pr/02-table-staged-step-and-invariants`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-02-staged-step)<br>`c9d2d067fc87a01e75774110f307a11572772efd` | **11 files** (`+1953 / -199`):<br>prod `+795 / -168`, test `+1158 / -31` | `cargo fmt --check`: ok; 3-crate Clippy (`-D warnings`): ok; `lance-table transaction::`: `1250 pass`; `ltr commit::`: `261 pass`; `lance dataset::staged::`: `115 pass` |
| **PR 3** | [`final-pr/03-staged-delete-and-update`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-03-staged-delete-update)<br>`05449389c65040cdc43240a6ae0ad7b2a9a77557` | **7 files** (`+1122 / -6`):<br>prod `+278 / -5`, test `+844 / -1` | `cargo fmt --check`: ok; 3-crate Clippy (`-D warnings`): ok; `lance dataset::staged::`: `132 pass`; `update_reclaims_managed_blob_payloads_on_confirmed_conflict`: `1 pass` |
| **PR 4** | [`final-pr/04-staged-merge-insert`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-04-staged-merge-insert)<br>`8a5a6a3f009e87369e35a02e36471828d0c557f8` | **18 files** (`+5219 / -122`):<br>prod `+725 / -118`, test `+4494 / -4` | `cargo fmt --check`: ok; 3-crate Clippy (`-D warnings`): ok; `lance dataset::staged::`: `185 pass`; `lance dataset::write::merge_insert::`: `817 pass` |
| **PR 5** | [`final-pr/05-memwal-v2-fencing-and-rte`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte)<br>`349296f43320548af3268c32e8edf909c713e801` | **18 files** (`+1212 / -78`):<br>prod `+160 / -31`, test `+1037 / -46`, proto/doc `+15 / -1` | `cargo fmt --check`: ok; **4-crate** Clippy (`lance-table`, `lance-table-runtime`, `lance`, `lance-index`, `--all-targets -- -D warnings`): ok; `lance-table transaction::`: `1253 pass`; `ltr write::`: `85 pass`; `ltr commit::`: `261 pass`; `lance dataset::staged::`: `192 pass`; `lance dataset::write::merge_insert::`: `817 pass` (0 failed, 0 ignored across all 5 suites) |
| **Aggregate (`ea8dc6c80a..PR 5`)** | Cumulative stack delta | **58 files** (`+11901 / -1386`):<br>prod `+3291 / -1281` (**+2,010 net prod LOC**), test `+8595 / -104`, proto/doc `+15 / -1` | Verified cleanly on PR 5 tip; **0** `Cargo.toml`/`Cargo.lock` diffs; `72 GiB` disk free |

---

## 10. Non-Blocking Backlog & Explicit Unverified Scope

1. **[Unverified]** Full-workspace integration test suites beyond the targeted module filters (`transaction::`, `write::`, `commit::`, `dataset::staged::`, `dataset::write::merge_insert::`) and Python/Java binding tests were not executed in this run; only `cargo clippy --all-targets -- -D warnings` checked compilation of all targets across `lance-table`, `lance-table-runtime`, `lance`, and `lance-index`.
2. **[Unverified]** `--release` microbenchmark and E2E latencies were not collected.
3. **[Static Analysis — Non-Blocking Follow-Ups]**
   - Future PRs adding distributed / DDL / index methods onto `StagedTransaction`: `append_fragments`, `add_bases`, `add_index_segment`, `create_index` / `optimize_indices`, `update_config`, `AddField` local token tracking, and `StepOutcome`-driven `append_base` invalidation without mutable `write_schema_dirty` on `StagedChanges`.
   - Future `IndexSegmentBuilder` & `FragmentCreateBuilder` decoupling (`TableStorage` / `IndexBuildStorage` inputs without requiring `&Dataset` / `TableBuilder::load`).
   - Future SSTable HNSW index reuse (`90cbae7a6e`) exposing merge provenance and `reclaim_minted_index_dirs` non-test plumbing.
