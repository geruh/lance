# MergeInsert V2 & MemWAL RTE Architecture Report

**Pinned baseline:** `upstream/main` at `ea8dc6c80adceea00770629f16a1fe0d6bb588ea` (`fix(lance-table): align V2 index and key checks with V1 (#12735)`)  
**Workspace root:** `/Users/viltrum/workspace/worktrees/merge-insert-v2/` (existing checkouts and prior experiment worktrees untouched; no remote branches modified or pushed)

---

## 1. Executive Summary

We completed a four-PR, independently reviewable stack bringing `MergeInsert` and Sophon Real-Time Engine (RTE) workflows onto Transaction V2 (`Operation::CompositeOperation`) while keeping ordinary `Dataset` / `MergeInsertBuilder` behavior intact and zero-regression:

1. **Separated physical write outputs from transaction assembly (PR 1):** `MergeInsertJob` now produces physical `MergeInsertOutput` artifacts (`DeletionArtifacts`, `PatchedFragment` with `tombstoned_fields`, separated update vs. insert fragments, `BlobPayloadInventory`, and `CommitArtifacts`) independently of V1 `Operation::Update` construction, unifying cleanup through `CommitArtifacts`.
2. **Moved V2 mutation lowering, row lineage resolution, provisional row-ID reclamation, and composite PK conflict intersections into `lance-table` (PR 2):** `StagedChanges` lowers `StagedRowRewrite` and `StagedColumnPatch` directly into `RemoveFragment`, `SetDeletionFile`, `AddFragment`, `TombstoneFieldData`, `AddDataFile`, `RefreshRowVersionMetadata`, `AssertCellsUnchanged`, and `AssertUniqueKeys`, with spilled lineage preloading, `read_row_ids` error propagation, and multi-step `AssertUniqueKeys` key-coverage intersections in `Footprint`.
3. **Delivered `StagedTransaction::merge_insert` & atomic per-step rollback (PR 3):** Callers compose `tx.append(...)`, chained `tx.merge_insert(...)` (`RewriteRows` and `RewriteColumns`), and `tx.scan()` within one transaction, with index probe pruning, inline-deletion support for local staged fragments, step-level `CommitArtifacts` reclamation on failure, and non-pinned rebasing whenever the merge neither reads committed row IDs nor spills `RowIdMeta::Column`.
4. **Completed MemWAL directory fencing, shard-granular conflict footprints, same-commit index catch-up credit, and RTE composition (PR 4):** `UpdateCompactedSsTables` gained optional `mem_wal_dir_id` (enabling empty-progress fencing and deterministic `Error::StaleMemWal` across rebase), `Footprint` switched both V2 `UpdateCompactedSsTables` and V1 `Operation::Update` / `Operation::UpdateMemWalState` to shard-granular progress tracking, `rederive_mem_wal_coverage` now credits indexes covering all live committed fragments in the same commit, and `StagedTransaction` / `StagedMergeInsertBuilder` expose `mark_sstables_as_compacted`.

---

## 2. Stack Inventory (Local Branches & Worktrees)

All 4 worktrees are clean (`git status --short` empty) and stacked linearly from `ea8dc6c80adceea00770629f16a1fe0d6bb588ea`:

| PR | Branch | Commit SHA | Worktree | Scope | Diff Size |
|---|---|---|---|---|---|
| PR 1 | `pr/mi-01-physical-outputs-and-artifacts` | `0f5b64261fcac92658b580a11fc9998f50a0ddd5` | [`pr-01-physical-outputs`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-01-physical-outputs) | Physical `MergeInsertOutput`, `CommitArtifacts::extend`, `BlobPayloadInventory::extend_from` | 17 files, `+1161/-789` |
| PR 2 | `pr/mi-02-table-v2-mutation-lowering-and-conflicts` | `da0d131cdfbbeb2693d9acf01874340ccc3c512c` | [`pr-02-table-v2-lowering`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-02-table-v2-lowering) | `StagedChanges::{stage_row_rewrite, stage_column_patch}`, provisional row-ID reclamation, `Footprint` composite PK intersection, `lineage.rs` preload | 7 files, `+1541/-126` |
| PR 3 | `pr/mi-03-staged-merge-insert` | `0c728125cb2b091d120a9c93e8ea4d20ecdecaad` | [`pr-03-staged-merge-insert`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-03-staged-merge-insert) | `StagedTransaction::merge_insert`, `StagedMergeInsertBuilder`, `MoveRowsTarget`, `large_futures` boxing, 8 integration tests | 18 files, `+1645/-121` |
| PR 4 | `pr/mi-04-memwal-v2-fencing-and-rte` | `7b0dc9d76cb7f792bb935d36556c40622e28b04f` | [`pr-04-memwal-v2-rte`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte) | `UpdateCompactedSsTables.mem_wal_dir_id`, `Error::StaleMemWal` preservation, shard footprints, same-commit catch-up, RTE staged API & tests | 18 files, `+820/-73` |

---

## 3. Architecture & Ownership Summary

### Layer Responsibilities

- **`lance-table` (semantics, actions, validation, conflicts, manifest build):**
  - Lowers physical inputs (`StagedRowRewrite`, `StagedColumnPatch`, `CompactedSsTable` updates) into `UserStep` actions and validates invariants in [`WorkingManifest`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte/rust/lance-table/src/transaction/action/apply.rs).
  - Resolves committed/local fragment references, safe provisional row-ID reclamation (`reclaim_fresh_provisional_ids` bounded to `fresh`, never assuming external deletion files deleted provisional offsets), and `created_at` lineage inheritance (`resolve_rewritten_created_at_versions` propagating `read_row_ids` errors).
  - Computes conflict footprints (`Footprint`): intersects per-step key-coverage filters over `assert_unique_keys` and tracks per-shard MemWAL compaction progress (`Did.mem_wal_shards`, `Forbid::MemWalShardProgress`, `Forbid::MemWalIndexChanged`, `Forbid::MemWalProgress`) uniformly across V2 `UpdateCompactedSsTables`, Legacy `Operation::Update`, and Legacy `Operation::UpdateMemWalState`.
  - Credits MemWAL `index_catchup` in [`rederive_mem_wal_coverage`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte/rust/lance-table/src/transaction/manifest_build.rs) to the committed generation when `read_manifest.is_some()`, `!final_fragments_bitmap.is_empty()`, and the index covers every live fragment at commit; otherwise falls back to `at_read` when covering `read_fragments`.
- **`lance-table-runtime` (commit publication, lineage preload, artifact reclamation):**
  - Preloads spilled `LastUpdatedAt` for `CompositeOperation` `RefreshRowVersionMetadata(Offsets)` and non-empty `AddOverlays` in [`lineage.rs`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte/rust/lance-table-runtime/src/commit/lineage.rs).
  - Preserves `Error::StaleMemWal` in [`transaction.rs`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte/rust/lance-table-runtime/src/commit/transaction.rs) across rebased replay attempts instead of reclassifying it as `RetryableCommitConflict`.
  - Reclaims `CommitArtifacts` strictly on confirmed `ManifestPublication::NotPublished`, leaving artifacts untouched on ambiguous outcomes.
- **`lance` (query planning, execution orchestration, public `StagedTransaction` API):**
  - Orchestrates physical execution in [`MergeInsertJob`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte/rust/lance/src/dataset/write/merge_insert/job.rs) (`execute_uncommitted_output`) and [`StagedMergeInsertBuilder`](file:///Users/viltrum/workspace/worktrees/merge-insert-v2/pr-04-memwal-v2-rte/rust/lance/src/dataset/staged/merge_insert.rs), attaching step artifacts incrementally and rolling back only the failing step's uncommitted files while keeping prior steps intact.

### Verification of Crate Boundaries & Hygiene

- `cargo tree -p lance-table -e normal | grep -E "lance-table-runtime|lance v"` returned empty: `lance-table` retains zero normal dependencies on `lance-table-runtime` or `lance`.
- Full diff scan across `ea8dc6c80a..7b0dc9d76c` (`rust/`) found zero newly introduced `snapshot` identifiers/comments and zero new `#[allow(dead_code)]` attributes.

---

## 4. Verification Results

All checks below ran cleanly after the final edit on each respective PR:

| Check | PR 1 | PR 2 | PR 3 | PR 4 |
|---|---|---|---|---|
| `cargo test -p lance-table --lib transaction::` | — | 1244 passed | 1244 passed | 1247 passed |
| `cargo test -p lance-table-runtime --lib commit::` | 260 passed | 261 passed | 261 passed | 261 passed |
| `cargo test -p lance --lib dataset::staged` | — | — | 120 passed | 125 passed |
| `cargo test -p lance --lib dataset::write::merge_insert` | 817 passed | — | 817 passed | 817 passed |
| `cargo test -p lance --lib dataset::write::delete` | 27 passed | — | 27 passed | — |
| `cargo test -p lance --lib dataset::write::update` | 178 passed | — | 178 passed | — |
| `cargo test -p lance --lib write::deletions` | 17 passed | — | — | — |
| `cargo test -p lance --lib dataset::mem_wal` | — | — | — | 1253 passed (3 ignored) |
| `cargo test -p lance --lib index::mem_wal` | — | — | — | 37 passed |
| `cargo fmt --check` | Pass | Pass | Pass | Pass |
| `cargo clippy ... --lib --tests -- -D warnings` | Pass | Pass (`table`+`runtime`) | Pass (all 3) | Pass (all 3) |
| `RUSTDOCFLAGS="-D warnings" cargo doc --no-deps ...` | Pass | Pass (`table`+`runtime`) | Pass (all 3) | Pass (all 3) |
| `python3 ci/check_proto_comments.py` | — | — | — | Pass |

*(On `pr-04-memwal-v2-rte`, pre-commit hooks verified `fmt`, `typos`, and `Multi-line .proto comments use /* ... */` on commit.)*

---

## 5. Benchmarks & Iteration Speed

### Ordinary `MergeInsert` Before vs. After (`benches/merge_insert`, release profile, `--sample-size 20`)

Measured serially against temporary baseline worktree `ea8dc6c80a` vs. PR 4 (`7b0dc9d76c`), sharing the same hardware and `CARGO_TARGET_DIR`:

| Criterion Case | Baseline `ea8dc6c80a` Mean | PR 4 `7b0dc9d76c` Mean | Delta |
|---|---|---|---|
| `merge_insert/clean` | `5.1363 ms` | `5.1488 ms` | `+0.2%` (noise) |
| `merge_insert/with_new_rows_only` | `5.2509 ms` | `5.1652 ms` | `-1.6%` (noise) |
| `merge_insert/with_deletions_only` | `5.1598 ms` | `5.2796 ms` | `+2.3%` (noise) |
| `merge_insert/with_new_rows_and_deletions` | `5.2906 ms` | `5.2904 ms` | `0.0%` |
| `merge_insert/composite_key_indexed` | `5.0882 ms` | `5.1123 ms` | `+0.5%` (noise) |

### Sophon RTE Single-Commit vs. Sequential V1 Commits (`10,000` rows, MemWAL enabled, release profile, `--sample-size 15`)

Measured on temporary benchmark worktree off PR 4 (`7b0dc9d76c`, cleaned up afterwards):

| Workload (50 tombstone deletes + 200 upserts + `compacted_sstables`) | Versions Published | Mean Latency | Bounds |
|---|---|---|---|
| `rte/v1_sequential_2_commits` (2 separate V1 commits) | 2 | `5.6010 ms` | `[5.5137 ms .. 5.6661 ms]` |
| `rte/staged_single_commit` (1 atomic `StagedTransaction` commit) | 1 | `4.7401 ms` | `[4.6817 ms .. 4.8107 ms]` |

Staged RTE execution cuts version/manifest churn by **50%** (1 commit vs. 2), improves end-to-end latency by **15.4%**, and makes tombstone removal, upserts, and shard watermark advancement atomic.

### Developer Iteration Loop (`CARGO_INCREMENTAL=0`)

- Warm `lance-table` unit test run (`update_compacted_sstables::tests`): **`0.56s`** wall time (`0.03s` test execution).
- `lance-table` incremental recompile + `staged::tests` after touching `rust/lance-table/src/transaction/staged.rs` in `tmp-bench-rte`: **`28.86s`** (`lance-table` crate alone: `10.5s–11.6s` on cached warm builds).
- Full `lance` test rebuild + test execution (`mem_wal`): **`214.75s` (`3m 34s`)**.

Keeping V2 action semantics, row-ID reclamation, conflict footprints, and coverage derivation inside `lance-table` yields a ~6x–19x faster edit-test loop than iterating inside `lance`.

---

## 6. Trade-offs & Upstream Delivery Sequence

1. **Protobuf format vote split (`protos/AGENTS.md`):**
   - Locally, PR 4 bundles the `protos/transaction/actions.proto` addition (`optional string mem_wal_dir_id = 2` on `UpdateCompactedSsTables`), regenerated `rust/lance-table/src/pb/lance.transaction.rs`, and `docs/src/format/table/mem_wal.md` update together with its implementation.
   - Before raising PR 4 upstream, extract the proto change (`protos/transaction/actions.proto`, `rust/lance-table/src/pb/lance.transaction.rs`, stub `From`/`TryFrom` compile glue, and `docs/src/format/table/mem_wal.md`) into a dedicated format-vote PR first, then follow with the runtime/fencing PR once the format vote clears `format-spec-vote`.
2. **Legacy vs. V2 coexistence:**
   - PR 4 preserves backward compatibility for `UpdateCompactedSsTables` without `mem_wal_dir_id` (requires non-empty `compacted_sstables` and falls back to `Forbid::MemWalIndexChanged`) while enabling V1/V2 cross-interoperability so disjoint-shard `Operation::UpdateMemWalState` and `UpdateCompactedSsTables` commits rebase over each other without false conflicts.
3. **Emptied-table catch-up edge case:**
   - Requiring `!final_fragments_bitmap.is_empty()` for same-commit `proven_final` catch-up credit preserves exact existing `Delete("true")` semantics (`an_emptied_table_earns_catch_up`) where the empty-table catch-up transition is earned on the subsequent read/commit over empty `read_fragments`.
4. **Upstream PR order:**
   - `PR 1` (`pr/mi-01-physical-outputs-and-artifacts`) -> `PR 2` (`pr/mi-02-table-v2-mutation-lowering-and-conflicts`) -> `PR 3` (`pr/mi-03-staged-merge-insert`) -> `PR 4a` (proto format vote for `UpdateCompactedSsTables.mem_wal_dir_id` + format doc) -> `PR 4b` (`pr/mi-04-memwal-v2-fencing-and-rte` implementation + tests).
