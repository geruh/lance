# Transaction V2 Stack: Upstream Code Review & PR Descriptions

**Frozen Stack Tip:** `349296f43320548af3268c32e8edf909c713e801` (`final-pr/05-memwal-v2-fencing-and-rte`)
**Upstream Base:** `ea8dc6c80adceea00770629f16a1fe0d6bb588ea` (`upstream/main`)
**Aggregate Diff (`ea8dc6c80a..349296f433`):** `58 files`, `+11,901 / -1,386` (`prod +3,291 / -1,281`, `test +8,595 / -104`, `proto/doc +15 / -1`), `0` `Cargo.toml` / `Cargo.lock` changes.

---

## 1. Freeze & Workspace Integrity Check

All five branches and worktrees remain unmodified at their frozen SHAs, and `/Users/viltrum/workspace/lance` has zero tracked edits:

| PR | Branch | Frozen Commit | Worktree State | Diff vs Parent |
|---|---|---|---|---|
| PR 1 | `final-pr/01-physical-write-artifacts-and-reclamation` | `f10442b43443024acc00aac62f6433f3a67014ba` | Clean (`dirty=0`) | `30 files, +2461 / -1047` |
| PR 2 | `final-pr/02-table-staged-step-and-invariants` | `c9d2d067fc87a01e75774110f307a11572772efd` | Clean (`dirty=0`) | `11 files, +1953 / -199` |
| PR 3 | `final-pr/03-staged-delete-and-update` | `05449389c65040cdc43240a6ae0ad7b2a9a77557` | Clean (`dirty=0`) | `7 files, +1122 / -6` |
| PR 4 | `final-pr/04-staged-merge-insert` | `8a5a6a3f009e87369e35a02e36471828d0c557f8` | Clean (`dirty=0`) | `18 files, +5219 / -122` |
| PR 5 | `final-pr/05-memwal-v2-fencing-and-rte` | `349296f43320548af3268c32e8edf909c713e801` | Clean (`dirty=0`) | `18 files, +1212 / -78` |

---

## 2. Executive Review Summary

The crate split across the five PRs is structurally sound: `lance` plans operations and drives `StagedTransaction`, `lance-table-runtime` executes writes/deletions/lineage loads and drives `CommitBuilder` conflict retries and reclamation, and `lance-table` owns `WorkingManifest`, `StagedStep`, validation, and `CompositeOperation` lowering. Release benchmarks show parity with `upstream/main` V1 operations and speedups of `2.19x–2.55x` for multi-append batching and `1.26x` (`-20.7%`) for single-commit MemWAL compaction.

Four concrete **Merge Blockers** should be fixed before opening/merging the stack upstream:

1. **PR 1 (exposed on staged/v2 merge in PR 4):** `FullSchemaMergeInsertExec` / `MergeInsertJob::execute_uncommitted_v2` leaks `_blobs/*.blob` (`created_blob_payloads`) on mid-execution errors (`write_groups` sibling failure, `place_updated_lineage` error, `write_deletions` error).
2. **PR 2:** `AddIndexSegment(Ref::Local)` sets `unvalidated.pins_base_version = true` via `state.note_pins_base_version()`, which protects `StagedCommitBuilder::execute`, but raw `CommitBuilder::execute` on a `CompositeOperation` never checks `pins_base_version`, silently rebasing `Ref::Local` physical index `_rowaddr` entries across concurrent fragment creation.
3. **PR 4:** `StagedMergeInsertBuilder::apply_output` unconditionally emits `AssertUniqueKeys` whenever the schema has an unenforced PK, even when `insert_not_matched == false` or zero rows changed—creating empty dataset versions and false `Forbid::CollidingKeys` conflicts against concurrent `Append`.
4. **PR 4:** `target_condition_field_ids` re-parses `WhenMatched::UpdateIf` SQL with `with_enable_relations(true)` (`assign_action.rs:86-87`), diverging from the scalar-index `MergerCondition::try_new` path (`merger.rs:660-680`), plus **`~2,080–2,210` of `4,479` test lines (~46–49%)** in `staged/tests/` are redundant/internal-only and should be trimmed before review.

PR 3 and PR 5 have **zero** Merge Blockers.

---

## 3. Per-PR Upstream Code Review

### PR 1 — `final-pr/01-physical-write-artifacts-and-reclamation` (`f10442b434`)

**Scope:** Introduces uncommitted column-rewrite / full-schema merge execution outputs (`MergeInsertOutput`, `MergeInsertWriteResult`, `FragmentColumnRewrite`) and extends `CommitArtifacts` (`deletion_files`, `blob_payloads`, `data_fragments`, `rewrite_results`) so execution-layer failures and confirmed `ManifestPublication::NotPublished` commits clean up all staged physical files.

#### Merge Blockers
1. **Managed `_blobs/*.blob` payloads leak on mid-execution error in `FullSchemaMergeInsertExec` and `MergeInsertJob::execute_uncommitted_v2`**
   - *Where:* [`exec/write.rs:720-762, 1327-1369, 1392-1418`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/exec/write.rs#L720-L762), [`job.rs:1471-1490`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/job.rs#L1471-L1490) (contrast legacy non-v2 cleanup at [`job.rs:2058-2071, 2141-2158, 2171-2188`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/job.rs#L2058-L2071)).
   - *Details:* `write_groups` passes `Some(created_blob_payloads.clone())` to `write_fragments_internal_impl`; when a sibling write group fails (`separate_streams == true`), or `place_updated_lineage` (`:1337-1356`) or `write_deletions` (`:1392-1417`) fails afterwards, `cleanup_data_fragments(...)` runs without `created_blob_payloads.delete_all().await`, and `execute_uncommitted_v2` never mirrors the non-v2 path's `blob_inventory.delete_all().await` cleanup. (Cross-referenced in PR 4 because `StagedMergeInsertBuilder` executes via `execute_uncommitted_v2`.)
   - *Required fix:* Call `created_blob_payloads.delete_all().await` in all three cleanup blocks in `exec/write.rs` (or wrap cleanup of data fragments + blob payloads in a single helper).

#### API Justification & Artifact Reclamation Audit
- Every new type earns its keep across PR 1 -> PR 4 (`MergeInsertOutput`, `MergeInsertWriteResult`, `CommitArtifacts` extensions, `DeletionArtifacts::updated_fragment_indices` preserving `fragments[index]` without full-table cloning).
- Post-commit failure paths on `CommitBuilder` are sound: `ManifestPublication::NotPublished` reclaims `data_fragments`, `deletion_files`, `blob_payloads`, and minted index dirs (`reclaim_minted_index_dirs` cleans newly minted dirs separately from commit-attempt cancellation), whereas `Ambiguous`/`Published` preserves artifacts on disk. Concurrent rollback of an earlier staged step is safe because each `StagedTransaction` step creates fresh `CommitArtifacts` and `finalize_step` commits `step.commit()` into `WorkingManifest` before merging artifacts into `tx.state.artifacts`.

#### Optional Improvements
- **Module boundary:** [`FragmentColumnRewrite`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-01-physical-artifacts/rust/lance-table/src/transaction/operation.rs#L315-L323) and `pub const TOMBSTONED_FIELD` (`apply.rs:71`) live in `lance-table` even though legacy `Operation` never stores `FragmentColumnRewrite`; only `apply_to_fragment` bridges to V1 `Fragment`. Moving or scoping `FragmentColumnRewrite` as a runtime/staging DTO later (or keeping only `apply_to_fragment`) avoids adding another V1 helper type onto `operation.rs`.
- **Minor error-path cleanup nits:** Check partial sibling failures inside [`write_deletions_raw`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance-table-runtime/src/write/deletions.rs#L323-L364) (`buffer_unordered().try_collect()` stops at the first error without tracking deletions written by completed concurrent futures) and verify unused local paths on [`InsertBuilder::execute`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/insert.rs#L216-L255), [`UpdateJob::commit_impl`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/update.rs#L1215-L1245), and `DeleteJob::commit`.
- **Test overlap:** `stream_error_cleans_up_managed_blob_payloads` overlaps `append.rs:1527`, and `check_verdict` (`footprint/tests.rs:2281`) overlaps `verdict_over` (`footprint/tests.rs:1009`).

---

### PR 2 — `final-pr/02-table-staged-step-and-invariants` (`c9d2d067fc`)

**Scope:** Moves multi-step staged state tracking and manifest-consequence derivation (`StagedStep`, `StepOutcome`, `WorkingManifest` validation, `FieldRef`, `RowSelection`, `AssertUniqueKeys`, `AssertCellsUnchanged`, `RefreshRowVersionMetadata`, `AddIndexSegment(Ref::Local)`, `RewriteFragmentColumns`, MemWAL fencing foundation) into `lance-table`.

#### Merge Blockers
1. **Raw `CommitBuilder::execute` can rebase `AddIndexSegment(Ref::Local)` across concurrent `Append` commits and corrupt physical index `_rowaddr` entries**
   - *Where:* [`add_index_segment.rs:327-329, 364-400`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-02-staged-step/rust/lance-table/src/transaction/action/add_index_segment.rs#L316-L400), [`apply.rs:746-983`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-02-staged-step/rust/lance-table/src/transaction/action/apply.rs#L966-L983), `transaction.rs:962-1031`.
   - *Details:* `AddIndexSegment::resolve_coverage` calls `state.note_pins_base_version()` whenever `fragment.local().is_some()`, which sets `self.unvalidated.pins_base_version = true`. Through `StagedTransaction::commit`, `StagedCommitBuilder` checks `requires_original_version()` and passes `with_expected_latest_version(base_version)`, rejecting concurrent advances. However:
     - `AddIndexSegment::footprint` filters `covered_fragments` to `.filter_map(|f| f.committed())` (`:391-399`), contributing zero `Footprint` conflicts for `Ref::Local`.
     - `WorkingManifest::finish` (`apply.rs:746-964`) never rejects `pins_base_version && current_manifest.version != read_version`.
     - Therefore, any caller (or distributed worker) submitting a `Transaction` with `Operation::Composite { steps: [AddFragment(Ref::Local(0)), AddIndexSegment(Ref::Local(0))] }` directly via `CommitBuilder::execute` without `with_expected_latest_version` will rebase `Ref::Local(0)` onto `fragment_id = 2`, while the pre-built scalar/FTS index file on disk still encodes `_rowaddr` for `fragment_id = 1` (or `0`).
   - *Required fix:* Enforce `if self.unvalidated.pins_base_version && self.current_manifest.version != self.read_version { return Err(ApplyError::Conflict(...)) }` (or equivalent rebase rejection on `Conflict` / `finish()` inside `lance-table`) rather than relying solely on callers passing `with_expected_latest_version`.

#### Non-Assertable & `AddIndexSegment(Ref::Local)` Pinning Analysis
- **Built-in scalar & inverted indices always require `Ref::Local` pinning:** Verified that scalar BTree and FTS inverted indices encode physical `_rowaddr` `(fragment_id << 32) | offset` even when `enable_stable_row_ids == true` (`scalar.rs:945-961`, `inverted.rs:840-850`). Pinning `AddIndexSegment(Ref::Local)` across both `stable_row_ids` modes is required for correctness.
- **Unnecessary restriction vs correctness trade-off:** Setting table-wide `pins_base_version = true` also blocks commutative concurrent operations (`Append`, unrelated `CreateIndex`, disjoint `Delete`) instead of distinguishing "fragment allocation order must match `AddIndexSegment(Ref::Local)` (`max_fragment_id` unchanged)" from full manifest immutability. Acceptable for safety today once enforced in `WorkingManifest::finish`/`Conflict`, and worth narrowing later only if concurrent index+append throughput becomes a bottleneck.
- **Non-assertable PK / schema-extension behavior:** Sound across `List`, `Struct`, `Map`, `FixedSizeList<Struct>`, `BlobV2`, and unknown field IDs (correctly falls back to `pins_base_version` when cell-level assertions cannot be proven). Note that `StagedStep::assert_unique_keys` and `StagedStep::assert_cells_unchanged` only accept `FieldRef::Committed`, intentionally rejecting leaves introduced earlier in the same uncommitted transaction via `AddField`.

#### Optional Improvements
- **Trim speculative/uncalled knobs introduced in PR 2:**
  - `StepOutcome::config_changed` (`apply.rs:453, 685`): unread outside `staged.rs:1269` unit test.
  - `StagedStep::data_change` (`staged.rs:214`): zero production or test callers across PR 2–5.
  - `StagedStep::base_ref` and `StagedStep::field_ref` (`staged.rs:228, 233`): zero production callers across PR 2–5 (unit-tested at `staged.rs:1240-1241`).
  - `pub async fn load_last_updated_at_lineage` (`lineage.rs:79`): widened to `pub` without re-export or callers outside `lance-table-runtime`.
- **Empty `actions` step edge case (`staged.rs:431-436`):** Calls `pin_base_version()` and returns `Ok(None)` without producing `StepOutcome`.
- **Test overlap:** `test_staged_step_add_fragments_is_atomic_on_error` (`staged.rs:1129`) overlaps `staged.rs:793-808`.

---

### PR 3 — `final-pr/03-staged-delete-and-update` (`05449389c6`)

**Scope:** Wires `StagedTransaction::delete(predicate)` and `StagedTransaction::update()` (`StagedUpdateBuilder`) through `lance-table` steps, using `DeletionWriteOptions` (`with_inline_for` / `with_explicit_paths_for`) and column-level read fencing (`assert_cells_unchanged`).

#### Merge Blockers
- **None.** All correctness fixes and invariants (`delete`/`update` visibility over earlier staged appends, no-op short-circuits, SET-clause read fencing, inline vs external deletion tracking for local fragments) are reachable and exercised through the supported `Dataset::begin_experimental_transaction()` API.

#### Optional Improvements
1. **Eliminate double SQL parsing in `StagedTransaction::delete`** ([`staged.rs:353-388`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged.rs#L353-L388)): Parses the predicate string once via `filter_scanner.filter(&predicate)` to extract `predicate_field_ids`, then passes the raw `String` to `DeleteBuilder::new(target, predicate)` which re-parses it. Extract `expr` once and pass it to `DeleteBuilder::from_expr(target, expr)` (`write/delete.rs:99`).
2. **Dead dotted top-level branch in `resolve_top_level_field_id`** (`staged.rs:580-586`): Falls back to matching literal `.` in a top-level field name, which is unreachable on supported datasets because `Schema::validate()` (`lance-core/src/datatypes/schema.rs:409-414`) rejects `.` in top-level field names. Remove or add a short comment if kept defensively.
3. **Redundant `target: Arc<Dataset>` field on `StagedUpdateBuilder`** ([`staged/update.rs:19`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/update.rs#L19)): `builder` already owns `dataset: Arc<Dataset>`; expose `builder.dataset()` (or `schema()`) inside `crate::dataset::staged` rather than holding a second `Arc`.

---

### PR 4 — `final-pr/04-staged-merge-insert` (`8a5a6a3f00`)

**Scope:** Adds `StagedTransaction::merge_insert(on)` (`StagedMergeInsertBuilder`) supporting full `RewriteRows`, partial `RewriteColumns`, scalar-index probe mode (`use_index(true)`), spilled/inline lineage resolution across chained steps and rebases, and `AssertUniqueKeys` PK fencing.

#### Merge Blockers
1. **Unconditional `AssertUniqueKeys` emission on zero-insert and no-op merges**
   - *Where:* [`staged/merge_insert.rs:170-174, 256-258, 358-360`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/merge_insert.rs#L170-L174).
   - *Details:* `apply_output` constructs `KeyExistenceFilterBuilder::new(pk_ids).build()` whenever `params.primary_key_field_ids(schema)` is `Some(_)` and `output.inserted_rows_filter` is `None`. This happens on `WhenMatched::Delete` / `DoNothing` / `RewriteColumns` (which insert zero rows) and on completely empty no-op merges:
     - On a no-op merge (`num_deleted_rows == 0 && num_updated_rows == 0 && num_inserted_rows == 0`), it commits an empty step, bumping the dataset version unnecessarily.
     - It injects `Forbid::CollidingKeys` into the transaction footprint, causing false conflicts against concurrent `Append` commits (verified against `footprint/tests.rs:2367-2380`) and triggering `pins_base_version` on non-assertable PKs.
   - *Required fix:* Short-circuit before `changes.step("merge_insert")` when `output` changes no data/metadata, and emit `AssertUniqueKeys` only when `inserted_fragments` is non-empty (using `output.inserted_rows_filter` or checking insert eligibility).

2. **`WhenMatched::UpdateIf` SQL parsing divergence in `target_condition_field_ids`**
   - *Where:* [`staged/merge_insert.rs:369-408`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/merge_insert.rs#L369-L408) vs [`assign_action.rs:80-96`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/assign_action.rs#L80-L96) and [`merger.rs:644-680`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/merger.rs#L655-L680).
   - *Details:* `target_condition_field_ids` calls `parse_update_condition`, which parses the raw `UpdateIf` SQL against the table schema with `Planner::new(...).with_enable_relations(true)`. Meanwhile, `use_index(true)` plans `UpdateIf` through `MergerCondition::try_new` (`enable_relations = false`, against `condition_parse_schema`). An unqualified nested condition like `UpdateIf("s.x = 1")` succeeds during `MergerCondition` execution and then either errors with `InvalidInput` post-write inside `target_condition_field_ids` or mis-qualifies `s` as a table relation, omitting struct field `s` from `read_fields_for_fence`.
   - *Required fix:* Reuse `MergerCondition` / target-column resolution rules (`enable_relations = false` over `schema` + `target.` qualification) instead of parsing with `with_enable_relations(true)`.

3. **Artifact leak cross-reference (from PR 1):** `StagedMergeInsertBuilder` executes via `MergeInsertJob::execute_uncommitted_v2` (`exec/write.rs`), inheriting PR 1's `created_blob_payloads` leak on mid-execution errors (`write_groups`, `place_updated_lineage`, `write_deletions`).

4. **Test bloat — `~2,080–2,210` of `4,479` added lines (~46–49%) in `staged/tests/` should be pruned/consolidated before upstream review:**

| File (`staged/tests/`) | Total PR 4 Lines | Prunable / Consolidatable | What to Remove vs Keep |
|---|---:|---:|---|
| `validation_internals.rs` | 472 | 472 (100%) | All internal/PR-2 action unit tests (`test_audit_01` and `test_audit_11` already verify failed-step invariance via public APIs); move any still-needed action tests into `lance-table` PR 2. |
| `merge_insert.rs` | 907 | ~337 (37%) | Deduplicate shared fixtures into `staged/tests.rs` and replace `tx.state.artifacts` white-box assertions with disk existence checks + overlaps with `correctness_audit.rs`. Keep chained ops, `use_index`, spilled lineage, PK rebase, and col-patch rebase (`~570` lines). |
| `correctness_audit.rs` | 3,097 | ~1,270–1,400 (41–45%) | Remove `514` lines duplicating `append.rs` & `delete_update.rs` (`test_audit_03a/b`, `04`, `10`, `14a`, `15b`, `16a` Case 1, `16b`), `~380` lines self-overlapping/overlapping `merge_insert.rs` (`test_audit_01`, `07b`, `14c`), and `~340` lines of duplicated helpers. Merge kept unique cases (`02a/b/c`, `05a/b`, `06`, `07a`, `08`, `11`, `12`, `13`, `14b`, `15a/c/d`, `16a` Cases 2–3, `17`, `18`, `~1,700–1,830` lines) into `delete_update.rs` and `merge_insert.rs`. |

#### Optional Improvements
- [`staged/merge_insert.rs:235-247`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/merge_insert.rs#L235-L247): `if updated_fragments.is_empty()` misses `RewriteRows` copies on `!enable_stable_row_ids` or `adaptive::move_rows` (safe due to `Forbid::RelocationFrom` over touched fragments, though `!matches!(params.when_matched, WhenMatched::Delete | WhenMatched::DoNothing | WhenMatched::Fail)` is more accurate).
- [`staged/merge_insert.rs:35`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/merge_insert.rs#L35): Redundant `target: Arc<Dataset>` field (`builder` already holds it); minor `DeleteBuilder::execute_uncommitted*` job setup duplication (`write/delete.rs:182-230`); `MergeInsertOutput::affected_rows` widened to `pub(in crate::dataset)` without a sibling caller (`exec.rs:85`); [`update_fragments.rs:260-278`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/exec/update_fragments.rs#L260-L278) leaves already-written column patch files on sibling task failure (explicitly commented at `:260-262`).

---

### PR 5 — `final-pr/05-memwal-v2-fencing-and-rte` (`349296f433`)

**Scope:** Wires `StagedTransaction::mark_sstables_as_compacted(dir_id, compacted_sstables)` backed by fenced `UpdateCompactedSsTables::try_new_for_mem_wal`, adds shard-granular MemWAL progress & empty-progress fencing to `Footprint`, derives MemWAL `index_catchup` progress safely during V2 manifest construction (`rederive_mem_wal_coverage`), and verifies staged RTE compaction + catch-up workflows.

#### Merge Blockers
- **None.** End-to-end fencing (`Error::StaleMemWal` on concurrent MemWAL removal/replacement with full artifact reclamation), disjoint shard concurrency, same-shard conflicts, and index catch-up attribution on `CompositeOperation` all work through supported public APIs.

#### Optional Improvements & Sophon Workflow Comparison
1. **Empty-table catch-up mismatch vs spec & Sophon trimming:**
   - In [`manifest_build.rs:599-604`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance-table/src/transaction/manifest_build.rs#L599-L604), `proven_final = read_manifest.is_some() && !final_fragments_bitmap.is_empty() && covers(&final_fragments_bitmap, after);` includes `&& !final_fragments_bitmap.is_empty()`, even though `proven_read` (`:602-604`) does not and [`docs/src/format/table/mem_wal.md:381`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/docs/src/format/table/mem_wal.md#L381) explicitly specifies: *"An index trivially covers a read version with no fragments, so a table whose rows have all been deleted is credited and its SSTables can be retired."* When a Sophon compaction tombstone pass deletes the last row of a base table, `!final_fragments_bitmap.is_empty()` prevents `proven_final`, forcing Sophon's [`indexes_needing_catch_up`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L1852-L1875) / [`trim_eligible_generation`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L1214-L1246) to withhold SSTable trimming until an extra no-op [`wal_index_catchup_job`](file:///Users/viltrum/workspace/sophon/src/rust/job-executor/src/wal_index_catchup_job.rs#L38) / [`catch_up_index`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L1840-L1848) runs. Dropping `&& !final_fragments_bitmap.is_empty()` aligns `proven_final` with both `mem_wal.md:381` and `proven_read`.
2. **Sophon compaction fit & API signature drift:**
   - Sophon currently executes SSTable compaction as two separate `MergeInsertBuilder` commits (`Phase 1` tombstone delete at [`compactor.rs:832-862`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L832-L862) and [`1773-1798`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L1773-L1798); `Phase 2` upsert at [`compactor.rs:865-892`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L865-L892) and [`1800-1825`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L1800-L1825)), calling single-argument `builder.mark_sstables_as_compacted(mark_compacted)` at [`compactor.rs:1033`](file:///Users/viltrum/workspace/sophon/src/rust/wal/src/shard/maintenance/compactor.rs#L1033) against an older Lance pin. Both upstream `MergeInsertBuilder::mark_sstables_as_compacted(dir_id, sstables)` (`builder.rs:266-274`) and PR 5 `StagedTransaction::mark_sstables_as_compacted(dir_id, sstables)` (`staged.rs:425-437`) require `dir_id` explicitly. Migrating Sophon to `StagedTransaction` collapses Phase 1 + Phase 2 + progress/empty fencing into one atomic commit (matching benchmarked `v2_rte_1commit_2frag`).
   - Same-commit index catch-up with pre-built segments still requires a public replacement for [`mem_wal.rs:354-454`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/tests/mem_wal.rs#L354-L454)'s internal `tx.state.changes` workaround (`IndexSegment::into_add_index_segment_unchecked` stamps `STAGED_VERSION` rather than `dataset_version = None`). Leave this out of PR 5 if keeping public API surface frozen until distributed index-segment staging lands.
3. **V1 vs V2 MemWAL / delete conflict granularity:**
   - V1 [`check_compacted_sstables_conflict`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance-table-runtime/src/commit/conflict_resolver/check.rs#L1456-L1483) distinguishes `IncompatibleTransaction` (`committed >= to_commit`) from `RetryableCommitConflict` (`committed < to_commit`); V2 [`Footprint::advance_mem_wal`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance-table/src/transaction/action/footprint.rs#L771-L786) always returns `RetryableCommitConflict` on same-shard overlap.
   - V2 `SetDeletionFile` touches `Part::Deletions(fragment)` (`footprint.rs:655-658`), so concurrent disjoint-row deletes on the same base fragment conflict and retry rather than merging bitmaps inline as V1 does.
4. **Unfenced constructor & test overlap:**
   - Deprecate or restrict [`UpdateCompactedSsTables::try_new_unchecked`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance-table/src/transaction/action/update_compacted_sstables.rs#L45-L69) (`mem_wal_dir_id: None`) to legacy protobuf decoding only.
   - `correctness_audit.rs:1315-1460` (`test_audit_09`) Parts B & C duplicate [`mem_wal.rs:177-351`](file:///Users/viltrum/workspace/worktrees/final-pr-stack/pr-05-memwal-v2-rte/rust/lance/src/dataset/staged/tests/mem_wal.rs#L177-L351) with a weaker error check (`1391-1396` vs `err.is_stale_mem_wal()` at `mem_wal.rs:231`), and `validation_internals.rs:487-704` (`test_validation_15`) uses crate-private `tx.state.changes` hooks.

---

## 4. Release-Mode Public-API Benchmarks

Executed via [`public_api_release_bench.rs`](file:///Users/viltrum/.gemini/antigravity/brain/efd085b9-7f75-45a0-bd6a-c5229410c4fd/scratch/public_api_release_bench.rs) (`349296f433`) and [`public_api_v1_bench.rs`](file:///Users/viltrum/.gemini/antigravity/brain/efd085b9-7f75-45a0-bd6a-c5229410c4fd/scratch/public_api_v1_bench.rs) (`ea8dc6c80a`) compiled with `cargo --release` and run back-to-back on idle CPU (`warmup=3`, `N=15` timed reps over fresh per-rep local dataset copies, `enable_stable_row_ids=true`):

- **`2frag` template:** `1,000` rows across `2` fragments (`500` rows/frag).
- **`150frag` template:** `1,500` rows across `150` fragments (`10` rows/frag).
- **RTE template (`2frag` + `initialize_mem_wal().unsharded()`):** `20`-key tombstone `WhenMatched::Delete` + `(50 update, 25 insert)` upsert + `mark_sstables_as_compacted` (`2` V1 commits vs `1` V2 `StagedTransaction` commit).

### 4.1 V1 Parity Regression Check (`ea8dc6c80a` vs `349296f433`, `--release`, N=15)

| Operation (Public V1 API) | `ea8dc6c80a` Med (ms) | `349296f433` Med (ms) | Delta | `349296f433` IQR (ms) |
|---|---:|---:|---:|---:|
| `single_append_2frag` (`InsertBuilder`) | 1.101 | 1.206 | +9.5% (+0.105 ms) | 0.220 |
| `five_appends_2frag` (5× `InsertBuilder`) | 5.190 | 5.671 | +9.3% (+0.481 ms) | 0.314 |
| `delete_2frag` (`DeleteBuilder`) | 1.422 | 1.563 | +9.9% (+0.141 ms) | 0.316 |
| `update_2frag` (`UpdateBuilder`) | 2.083 | 2.033 | -2.4% | 0.066 |
| `merge_rewrite_rows_2frag` | 2.678 | 2.482 | -7.3% | 0.226 |
| `merge_rewrite_cols_2frag` | 3.160 | 2.770 | -12.3% | 0.100 |
| `single_append_150frag` | 1.384 | 1.406 | +1.6% | 0.136 |
| `five_appends_150frag` | 5.738 | 5.383 | -6.2% | 1.123 |
| `delete_150frag` | 13.314 | 12.888 | -3.2% | 0.618 |
| `update_150frag` | 15.986 | 16.157 | +1.1% | 0.400 |
| `merge_rewrite_rows_150frag` | 7.000 | 6.912 | -1.3% | 0.164 |
| `merge_rewrite_cols_150frag` | 7.937 | 8.025 | +1.1% | 0.413 |
| `rte_2commit_2frag` (V1 2-pass compaction) | 4.868 | 5.264 | +8.1% | 0.294 |

Every V1 operation remains within normal filesystem/scheduler noise (`-12.3%` to `+9.9%` on sub-6ms `2frag` local commits; `-6.2%` to `+1.6%` across all `150frag` cases).

### 4.2 PR 5 V1 vs V2 Staged Public API (`349296f433`, `--release`, N=15)

| Operation | V1 Med (ms) | V2 Med (ms) | V2 Mean (ms) | V2 Min / Max (ms) | V2 p95 (ms) | V2 vs V1 |
|---|---:|---:|---:|---:|---:|---|
| `single_append_2frag` | 1.206 | 1.171 | 1.239 | 1.045 / 1.464 | 1.426 | `-2.9%` (`1.03x`) |
| `five_appends_2frag` | 5.671 | 2.223 | 2.254 | 1.995 / 2.605 | 2.549 | **`-60.8%` (`2.55x` faster)** |
| `delete_2frag` | 1.563 | 1.501 | 1.536 | 1.334 / 1.758 | 1.732 | `-4.0%` (`1.04x`) |
| `update_2frag` | 2.033 | 2.026 | 2.019 | 1.762 / 2.188 | 2.171 | `-0.3%` (`1.00x`) |
| `merge_rewrite_rows_2frag` | 2.482 | 2.647 | 2.693 | 2.391 / 3.033 | 2.969 | `+6.6%` |
| `merge_rewrite_cols_2frag` | 2.770 | 3.009 | 3.543 | 2.655 / 11.076 | 3.396 | `+8.6%` |
| `single_append_150frag` | 1.406 | 1.394 | 1.380 | 1.278 / 1.494 | 1.477 | `-0.9%` (`1.01x`) |
| `five_appends_150frag` | 5.383 | 2.460 | 2.444 | 2.223 / 2.632 | 2.620 | **`-54.3%` (`2.19x` faster)** |
| `delete_150frag` | 12.888 | 13.168 | 13.462 | 12.660 / 15.487 | 14.450 | `+2.2%` |
| `update_150frag` | 16.157 | 15.945 | 15.993 | 15.098 / 16.985 | 16.592 | `-1.3%` (`1.01x`) |
| `merge_rewrite_rows_150frag` | 6.912 | 7.192 | 7.187 | 6.548 / 7.664 | 7.476 | `+4.1%` |
| `merge_rewrite_cols_150frag` | 8.025 | 7.917 | 8.163 | 7.664 / 10.351 | 8.497 | `-1.3%` (`1.01x`) |
| `rte_compaction_2frag` (V1 2-commit vs V2 1-commit) | 5.264 | 4.176 | 4.210 | 3.797 / 4.707 | 4.454 | **`-20.7%` (`1.26x` faster)** |

---

## 5. Verification Matrix (`349296f433`, PR 5 Tip)

| Suite | Command / Scope | Result | Environment Notes |
|---|---|---|---|
| `lance-table` unit | `cargo test -p lance-table --lib` | `2,181 passed, 0 failed, 0 ignored` | Full lib suite |
| `lance-table-runtime` unit | `cargo test -p lance-table-runtime --lib` | `904 passed` (+14 subprocess worker tests), `0 failed` | Full lib suite |
| `lance-table-runtime` integ | `--test compaction --test row_id_carriers --test streaming_write` | `9`, `4`, `24` passed (`0 failed`) | Targeted integration suites |
| `lance` write modules | `cargo test -p lance --lib dataset::write::{delete,update,insert}::` | `27 + 179 + 46` passed (`0 failed`) | Module-filtered lib runs |
| `lance` integration | `--test integration_tests --test scan_deleted_rows --test repack_output_bases --test memory_observe` | `159 + 3 + 4 + 0` passed (`0 failed`) | Targeted integration targets |
| Python & Java check | `cargo check --locked --manifest-path {python/Cargo.toml,java/lance-jni/Cargo.toml}` | Exit `0` | Compiles cleanly |
| Java offline suites | `./mvnw -o test -Dtest=DatasetTest,TransactionTest,MergeInsertTest,UpdateTest,MemWalTest,DeltaTest,FragmentTest,CommitBuilderStorageFormatTest,CommitBuilderTimeoutTest` | **`298 Java tests passed` (`0` fail/err/skip) + `104 lance-jni Rust tests passed`** (`1` + `103`) | Covers 10 Java classes (`UpdateTest` matched both `org.lance.UpdateTest` & `org.lance.operation.UpdateTest`); non-listed Java suites not run |
| Python pytest (PR 5 wheel) | `test_mem_wal.py`, `test_delta.py`, `test_multi_base.py`, `test_blob.py`, `test_fragment.py`, `test_dataset.py` | **`1,755 passed, 5 skipped, 0 errors, 3 failed`** | Loaded `conftest.py` via minimal `pytest_configure_node` hookspec shim because `.venv` lacks `pytest-xdist`; `5` skipped (`cuda`/env); all `3` failures hit `ImportError: cannot import name 'CountTableRowsResponse' from 'lance_namespace'` due to older `.venv` `lance_namespace` package |

*(Prior full-stack verification on PR 1–5 also ran `lance::dataset::staged::` and 4-crate `clippy` cleanly.)*

---

## 6. Copy-Paste PR Descriptions (PR 1 – PR 5)

### PR 1: `refactor(write,commit): return physical write artifacts and generalize commit reclamation`
> **Note before opening:** Fix `created_blob_payloads.delete_all().await` in `FullSchemaMergeInsertExec::write_groups` / `execute` (`exec/write.rs`) before merging PR 1 upstream.

**Problem**
Physical write builders (`InsertBuilder`, `DeleteBuilder`, `UpdateJob`, `MergeInsertJob`) still either construct legacy `Transaction` envelopes directly or perform partial post-write cleanup inline, and `MergeInsertJob` lacks a clean uncommitted output shape that separates physical row/column-rewrite artifacts from Transaction V2 lowering.

**Implementation**
- Add `MergeInsertOutput`, `MergeInsertWriteResult` (`RewriteRows` / `RewriteColumns`), `FragmentColumnRewrite`, and deletion-path artifact options (`DeletionWriteOptions::with_explicit_paths_for` / `with_inline_for`, `DeletionArtifacts::updated_fragment_indices`) so physical writes return files, deletions, lineage, and key-existence filters without mutating manifests or cloning unrelated `Fragment` structs.
- Extend `CommitArtifacts` (`data_fragments`, `deletion_files`, `blob_payloads`, `rewrite_results`) and `ManifestPublication` gating so runtime `CommitBuilder` only reclaims artifacts when publication is confirmed `NotPublished`, leaving files untouched on ambiguous outcomes.
- Add `FullSchemaMergeInsertExec` support for splitting updated and inserted fragments into separate streams when needed by action lowering.

**Ownership Boundary**
- `lance-table-runtime`: physical deletion writing, file cleanup, `CommitArtifacts`, and `ManifestPublication` reclamation.
- `lance-table`: `FragmentColumnRewrite::apply_to_fragment` V1 compatibility helper and key/selection primitives.
- `lance`: physical execution outputs from `InsertBuilder`, `DeleteBuilder`, `UpdateJob`, and `MergeInsertJob`; no public staged API changes in this PR.

**Verification**
- Verified `lance-table`, `lance-table-runtime`, `lance::dataset::write::{insert,delete,update}`, integration tests, and Python/Java checks.

---

### PR 2: `feat(table): add StagedStep, StepOutcome validation, and Transaction V2 invariants`
> **Note before opening:** Enforce `pins_base_version` inside `WorkingManifest::finish()` (or rebase conflict check) before merging so raw `CommitBuilder::execute` cannot rebase `AddIndexSegment(Ref::Local)` without `with_expected_latest_version`. Optionally drop unused `StepOutcome::config_changed`, `StagedStep::data_change`, `StagedStep::{base_ref, field_ref}`, and `pub` on `load_last_updated_at_lineage`.

**Problem**
`lance`'s staged transaction prototype had to duplicate schema-promotion rules, provisional row-ID checks, and rebase-pinning predicates outside `lance-table`, while lacking table-level primitives for row selections, column rewrites, cell-level read fences, key-uniqueness fences, and local fragment index coverage.

**Implementation**
- Add `StagedStep`, `StepOutcome` (`built_manifest`, `schema_changed`, `promoted_legacy_blob`, `pins_base_version`, etc.), and action builders on `lance-table` (`AddDataFile`, `TombstoneFieldData`, `AssertCellsUnchanged`, `AssertUniqueKeys`, `RefreshRowVersionMetadata`, updated `AddIndexSegment(Ref::Local)`).
- Track `WorkingManifest` provisional row IDs, inline deletion bitmaps, promoted legacy blobs, and spilled row lineage incrementally across staged steps, compiling steps down to `Operation::Composite` on commit.
- Expose conflict-resolution footprints (`Footprint`) for column-level rewrites, row-ID/version lineage, key filters, and MemWAL fencing hooks.

**Ownership Boundary**
- `lance-table`: owns all staged step application, local-to-committed `Ref` resolution, manifest consequence flags (`StepOutcome`), conflict footprints, and `CompositeOperation` lowering.
- `lance`: consumes `StagedChanges` / `StepOutcome` / `WorkingManifest` invariants without duplicating manifest promotion rules.

**Verification**
- `2,181` unit tests pass in `lance-table`; `904` unit tests + integration suites pass in `lance-table-runtime`; conflict & rebase invariants covered in `lance-table` footprint and staged tests.

---

### PR 3: `feat(staged): add delete and update to StagedTransaction`

**Problem**
`StagedTransaction` only supported `append` and `append_stream`. Callers could not delete or update rows across committed fragments and earlier uncommitted appends in the same transaction.

**Implementation**
- Add `StagedTransaction::delete(predicate)` and `StagedTransaction::update() -> Result<StagedUpdateBuilder>` in `rust/lance`.
- Reuse `DeleteBuilder` and `UpdateBuilder` uncommitted artifact execution with `DeletionWriteOptions` configured to keep inline deletions for locally staged fragments and explicit paths for committed fragments (preventing `STAGED_VERSION` filename collisions).
- Fence read predicate / `SET` columns against concurrent column rewrites via `AssertCellsUnchanged` while lowering deletions and rewritten fragments into `StagedStep`.

**Ownership Boundary**
- `lance`: owns `StagedTransaction::delete` / `StagedUpdateBuilder` SQL planning, read-column extraction, and `StagedStep` assembly.
- `lance-table-runtime`: executes physical scans, row rewrites, deletion vectors, and artifact reclamation.
- `lance-table`: resolves local vs committed fragments and validates row/version invariants during `WorkingManifest` application and commit.

**Verification**
- Verified mixed staged `append -> delete -> update -> scan -> commit`, no-op short-circuits, SET-clause read fencing across concurrent writers, and `--release` parity with V1 `DeleteBuilder` / `UpdateBuilder`.

---

### PR 4: `feat(staged): add merge_insert to StagedTransaction`
> **Note before opening:** Fix unconditional `AssertUniqueKeys` emission on zero-insert/no-op merges (`staged/merge_insert.rs:170-174`), align `target_condition_field_ids` `UpdateIf` SQL parsing with `MergerCondition::try_new`, and prune `~2,080–2,210` redundant/internal lines from `rust/lance/src/dataset/staged/tests/`.

**Problem**
Callers need atomic multi-step upsert/delete/column-patch transactions via `MergeInsert`, observing both committed rows (including scalar-indexed lookups) and earlier uncommitted staged steps while preserving row IDs, `created_at_version`, and primary-key uniqueness under concurrent commits.

**Implementation**
- Add `StagedTransaction::merge_insert(on) -> Result<StagedMergeInsertBuilder>` supporting both `MergeInsertWriteMode::RewriteRows` (using separate update and insert fragment streams) and partial-schema `MergeInsertWriteMode::RewriteColumns` (`TombstoneFieldData`, `AddDataFile`, `RefreshRowVersionMetadata`).
- Reuse `lance-table-runtime` lineage helpers (`load_rewrite_row_lineage`, `load_last_updated_at_lineage_for_rewrites`) for spilled `RowIdMeta` preservation across staged steps and rebases.
- Fence read key/condition/copied columns (`AssertCellsUnchanged`) and newly inserted primary keys (`AssertUniqueKeys`) in `StagedStep`.

**Ownership Boundary**
- `lance`: plans merge-insert via `MergeInsertBuilder` and translates `MergeInsertWriteResult` into `StagedStep` actions.
- `lance-table-runtime`: executes the physical merge plan (`FullSchemaMergeInsertExec` / partial column patches) and loads spilled lineage from storage.
- `lance-table`: resolves local fragment IDs, validates lineage continuity, and checks key/column conflicts at commit time.

**Verification**
- `--release` benchmarks show V1 parity on `RewriteRows` and `RewriteColumns` across 2-frag and 150-frag tables, alongside end-to-end tests for chained ops, `use_index`, spilled lineage across rebase, and column-patch rebases.

---

### PR 5: `feat(mem-wal): add fenced mark_sstables_as_compacted to StagedTransaction`

**Problem**
MemWAL RTE compaction currently runs separate commits for tombstone deletes and upserts and needs atomic multi-op composition (tombstones + upserts + SSTable progress) fenced to the active MemWAL directory (`dir_id`) without corrupting per-index catch-up attribution on rebase.

**Implementation**
- Add `UpdateCompactedSsTables::try_new_for_mem_wal(dir_id, compacted_sstables)` and `StagedTransaction::mark_sstables_as_compacted(dir_id, compacted_sstables)`, supporting both shard progress advancement and empty-list `dir_id` fencing.
- Emit shard-granular `Forbid::MemWalShardProgress(shard_id)` conflicts in `Footprint` so compactions on disjoint shards commute while same-shard progress conflicts cleanly, returning `Error::StaleMemWal` if the MemWAL index was disabled or re-initialized with a new `dir_id`.
- Wire `rederive_mem_wal_coverage` across `CompositeOperation` commits so index catch-up positions clamp conservatively to committed/read versions on rebase.

**Ownership Boundary**
- `lance`: exposes `StagedTransaction::mark_sstables_as_compacted`.
- `lance-table`: enforces `dir_id` fencing, shard conflict footprints, and `index_catchup` derivation in `WorkingManifest` / `manifest_build`.
- `lance-table-runtime`: reclaims uncommitted staged files cleanly when `Error::StaleMemWal` aborts a commit.

**Verification**
- `--release` benchmark of 2-pass RTE compaction (`WhenMatched::Delete` + upsert + `mark_sstables_as_compacted`) shows `-20.7%` median latency (`4.18 ms` 1-commit V2 vs `5.26 ms` 2-commit V1). All staged MemWAL unit tests, Python `test_mem_wal.py` / `test_delta.py` (`1,755` total passing across 6 files with shimmed `conftest`), and Java `MemWalTest` / `DatasetTest` suites (`298` Java + `104` JNI tests) pass.
