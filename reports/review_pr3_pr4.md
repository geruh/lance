# PR 3 & PR 4 Upstream Code Review & Test Bloat Audit (from Subagent 509f8b36)

## Merge Blockers
- **M1 (`exec/write.rs:753-762, 1356-1369, 1402-1418`, `job.rs:1469-1482`):** `FullSchemaMergeInsertExec` leaks `created_blob_payloads` (`_blobs/*.blob`) on mid-execution errors (`write_groups` sibling failure, `lineage_result`, `write_deletions`) — unlike legacy `MergeInsertJob::execute_uncommitted_output_impl` (`job.rs:2058-2069, 2141-2157, 2171-2188`) and `UpdateJob::execute_impl` (`write/update.rs:1332-1347`).
- **M2 (`staged/merge_insert.rs:170-174, 256-258, 358-360`):** `StagedMergeInsertBuilder` emits `AssertUniqueKeys` even when `params.insert_not_matched == false` or the operation is a complete no-op (zero deletes/updates/inserts), creating spurious empty dataset versions and false `Forbid::CollidingKeys` conflicts against concurrent `Append` (or unnecessary `pins_base_version` on non-assertable PKs).
- **M3 (`staged/merge_insert.rs:369-408` vs `merger.rs:660-680`, `assign_action.rs:80-96`):** `target_condition_field_ids` re-parses `WhenMatched::UpdateIf` using `Planner::new(...).with_enable_relations(true)`, diverging from `MergerCondition::try_new` (`enable_relations = false`) when `use_index(true)` hits the scalar-index legacy path (`UpdateIf("s.x = 1")` fails with `InvalidInput` post-write or silently omits `s`).
- **M4 (`staged/tests/` — 4,479 added lines in PR 4):** ~2,080–2,210 lines (~46–49%) are duplicated across `validation_internals.rs` (472 lines, 100% internal/PR-2), `merge_insert.rs` (~337 lines duplicated/internal hooks), and `correctness_audit.rs` (~1,270–1,400 lines duplicating `append.rs`, `delete_update.rs`, `merge_insert.rs`, and shared helpers).

## Optional Improvements
- **O1 (`staged.rs:353-385`):** `StagedTransaction::delete` double-parses SQL `predicate`; reuse parsed `Expr` via `DeleteBuilder::from_expr` (`write/delete.rs:99`).
- **O2 (`staged/merge_insert.rs:235-247`):** `if updated_fragments.is_empty()` misses `RewriteRows` copies on `enable_stable_row_ids == false` or `adaptive::move_rows` (safe due to `Forbid::RelocationFrom`, but `!matches!(params.when_matched, WhenMatched::Delete | WhenMatched::DoNothing | WhenMatched::Fail)` is more accurate).
- **O3 (`staged/update.rs:19`, `staged/merge_insert.rs:35`, `write/delete.rs:182-230`, `exec.rs:85`, `update_fragments.rs:263-278`):** Redundant `target: Arc<Dataset>` field on both staged builders; minor `DeleteBuilder::execute_uncommitted*` job setup duplication; `MergeInsertOutput::affected_rows` widened unnecessarily to `pub(in crate::dataset)`; `update_fragments` leaves patch files on sibling task failure (commented at `260-262`).
- **O4:** Verified `UpdateJob`/`StagedUpdateBuilder` SET read fencing, `StagedTransaction::delete`/`StagedUpdateBuilder` no-op short-circuits, and `resolve_top_level_field_id` dotted `"a.b"` branch note (`Schema::validate` at `lance-core/src/datatypes/schema.rs:409-414` rejects `.` in top-level field names).

## Concrete PR 4 Test Pruning Table (~2,080–2,210 / 4,479 lines)
| File | Total Added | Prunable / Consolidatable | Unique Coverage to Keep |
|---|---:|---:|---|
| `validation_internals.rs` | 472 | 472 (100%) | Move internal/PR-2 tests out of PR 4 (`test_audit_01`/`11` cover failed-step invariance via public API) |
| `merge_insert.rs` | 907 | 337 (37%) | Chained ops, `use_index`, spilled lineage, PK rebase, col-patch rebase (~570 lines); share helpers in `staged/tests.rs`; replace `tx.state.artifacts` assertions with disk checks |
| `correctness_audit.rs` | 3,097 | ~1,270–1,400 (41–45%) | Keep `02a/b/c`, `05a/b`, `06`, `07a`, `08`, `11`, `12`, `13`, `14b`, `15a/c/d`, `16a` (Cases 2–3), `17`, `18` (~1,700–1,830 lines) |
