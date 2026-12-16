# PR 1 & PR 2 Upstream Code Review (from Subagent 298838fd)

## Merge Blockers
1. **PR 2 — Raw `CommitBuilder::execute` with `AddIndexSegment(Ref::Local)` still rebases and corrupts row addresses if `with_expected_latest_version` is not set (`add_index_segment.rs:327-329`, `footprint` at `:391-399`, `apply.rs:746-964,981-983`, `transaction.rs:962-1031`):**
   - `state.note_pins_base_version()` only sets `unvalidated.pins_base_version`, which flows only to `StagedCommitBuilder::execute`. Raw `CommitBuilder::execute` with `AddFragment(Ref::Local)` + `AddIndexSegment(Ref::Local)` never checks `pins_base_version`, `AddIndexSegment::footprint` filters to `.committed()`, and `WorkingManifest::finish()` never rejects `Ref::Local` when `current_manifest.version != read_version` (or `max_fragment_id` changed).
2. **PR 1 — `FullSchemaMergeInsertExec` & `MergeInsertJob::execute_uncommitted_v2` leak `created_blob_payloads` (`_blobs/*.blob`) on mid-execution errors (`exec/write.rs:640,723-748,1335-1369`, `job.rs:1469-1482` vs non-v2 `job.rs:2069-2071,2096-2098`):**
   - `write_groups` passes `self.created_blob_payloads` across groups (e.g. `separate_streams == true`); if group 1 fails after group 0 completed, or `place_updated_lineage` / `write_deletions` fails at `exec/write.rs:1337,1355`, `cleanup_data_fragments` runs without `created_blob_payloads.delete_all()`, and `execute_uncommitted_v2` omits the `created_blob_payloads` cleanup present on the non-v2 path.

## Optional Improvements
- **PR 2 unused/speculative knobs across PR 1–5:**
  - `StepOutcome::config_changed` (`apply.rs:453,685`): unread outside its unit test (`staged.rs:1269`).
  - `StagedStep::data_change` (`staged.rs:214`): zero callers (prod or test) across PR 2–5.
  - `StagedStep::base_ref` & `StagedStep::field_ref` (`staged.rs:228,233`): zero prod callers across PR 2–5 (only unit tests `staged.rs:1240-1241`).
  - `pub async fn load_last_updated_at_lineage` (`lineage.rs:79`): broadened to `pub` without re-export or external callers.
- **PR 1 module-boundary nit:** `FragmentColumnRewrite` (`operation.rs:315`) & `pub const TOMBSTONED_FIELD` (`apply.rs:71`) live in `lance-table` though `Operation` never stores `FragmentColumnRewrite`.
- **Pinning over-restriction & edge cases:** `pins_base_version = true` blocks concurrent `Append`, `CreateIndex`, disjoint `Delete`, etc.; `StagedStep::assert_unique_keys`/`assert_cells_unchanged` use `FieldRef::Committed` (rejecting earlier `AddField` leaves); empty `actions` step (`staged.rs:431-436`) returns `Ok(None)` without returning `StepOutcome` after setting `pin_base_version()`.
- **Pinning index-type necessity verified:** Built-in scalar indices (`scalar.rs:945-961`, `inverted.rs:840-850`) always encode physical `_rowaddr` even under `stable_row_ids = true`, so pinning `Ref::Local` IS necessary for scalar indices on both `stable_row_ids` modes; vector indices use `_rowid` (pinning unnecessary only if `stable_row_ids = true` + pre-reserved `row_id_meta` without provisional watermarks).
- **Cleanup edge cases:** `write_deletions_raw` (`deletions.rs:323-364`) concurrent partial failure, `UpdateJob::commit_impl` (`update.rs:1223-1228`), `DeleteJob::commit` (`delete.rs:1986-1990`), `InsertBuilder::execute` (`insert.rs:237-240`).
- **PR 1/2 test overlap:** `test_staged_step_add_fragments_is_atomic_on_error` (`staged.rs:1129`) overlaps `staged.rs:793-808`; `check_verdict` (`footprint/tests.rs:2281`) duplicates `verdict_over` (`1009`); `stream_error_cleans_up_managed_blob_payloads` overlaps `append.rs:1527`. PR 2 APIs besides `stage_append` lack public `Dataset` callers in PR 2 itself.
