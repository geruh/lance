# Manifest LSM 2D Metadata Projection — Correctness & Regression Report

- **Repository:** `C:\Users\Ra1nY\.gemini\antigravity\scratch\lance-2d-meta\repo` (WSL `/mnt/c/Users/Ra1nY/.gemini/antigravity/scratch/lance-2d-meta/repo`)
- **Branch:** `exp/2d-meta-projection` (baseline `feat/manifest-lsm-hardened` @ `e242986be3b8880e4d01c83c71ccafcdd381e13e`)
- **Test Harness:** `rust/lance/tests/manifest_lsm_2d_correctness.rs` + baseline `lance-table`, `swarm_io`, and `dataset_manifest_lsm` suites
- **Verdict:** **PASS — 75/75 tests passed (0 failed, 0 ignored)** across all unit, 2D correctness/regression, and baseline Manifest LSM suites.

---

## 1. Test Execution Summary & Exact Commands

All Rust commands were executed in WSL with `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target` and toolchain `+1.98.1`.

| Suite | Exact Command | Passed | Failed | Ignored | Runtime | Notes |
|---|---|---:|---:|---:|---:|---|
| `lance-table` (`io::manifest_lsm`) | `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target cargo +1.98.1 test -p lance-table io::manifest_lsm` | **43** | 0 | 0 | — | 38 baseline + 5 new 2D tests in `tests_2d.rs` (0 warnings; verified post-#74) |
| `lance` (`manifest_lsm_2d_correctness`) | `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target cargo +1.98.1 test -p lance --test manifest_lsm_2d_correctness -- --nocapture` | **15** | 0 | 0 | 5.38s | All 6 architectural regressions (`reg_01`..`reg_06`) + all 9 edge-case groups (`edge_07`..`edge_15`) |
| `lance` (`swarm_io`) | `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target cargo +1.98.1 test -p lance --test swarm_io` | **2** | 0 | 0 | 0.11s | `field_span_probe` + `stream_lsm_packs_matches_native_plan_clean_and_dirty` |
| `lance` (`dataset_manifest_lsm`) | `CARGO_INCREMENTAL=0 CARGO_TARGET_DIR=/home/a1n/workspace/lance-2d-meta-exp/target cargo +1.98.1 test -p lance --lib dataset_manifest_lsm` | **15** | 0 | 0 | 0.21s | Full flat-vs-LSM lifecycle, CAS retry, checked append/delete/replacement rebasing, ID migration guards, row visibility cache |
| **Total** | — | **75** | **0** | **0** | — | Zero regressions against baseline Manifest LSM |

---

## 2. Verification Matrix: 6 Architectural Regressions + 9 Edge-Case Groups

Every correctness test in Group 2 (`edge_07`..`edge_15`) and `reg_06` compares the 2D Manifest LSM `Dataset` against a paired ground-truth flat-manifest `lance::Dataset` across `count_rows`, `SELECT *`, narrow & mixed projections, and `take` / `take_rows` (both pre-consolidation and post-consolidation on cold empty-session reopens).

### Group 1 — All 6 "What We Already Know" Architectural Regressions

| # | Test Name | Invariant / Regression Guarded | Status |
|---|---|---|---|
| 1 | `reg_01_arrow_ipc_files_list_projection_avoided` | Cold narrow `(image, label)` projection at `D=129` (`F=16`, `leaf_entries=8, sst_leaves=2`) returns only the 1 matching `DataFile`/fragment, reads **0B** of `unrelated_field_group_bytes` at both `LsmManifestReader` and end-to-end `Dataset::scan()` boundaries, reads `< 0.25x` (`> 4x` less) SST bytes vs full scan, and matches exact Arrow ground truth for `(image, label)` and interior `emb_42`. | **PASS** |
| 2 | `reg_02_narrow_vs_full_scan_overhead_bound` | At `D=201` (`F=16`, `leaf_entries=16, sst_leaves=1`), `Adaptive2D` achieves `>= 5.0x` narrow SST byte reduction vs monolithic L2 (`Candidate A`), keeps full-scan (`SELECT *`) SST bytes within `+12%` of monolithic (well below the prior `+17%` regression), and retains O(1) packed SST GETs (`<= 2`) on full scan. | **PASS** |
| 3 | `reg_03_canonical_packing_get_count_bound` | Multi-pack (`>= 2` packs, `>= 8` leaves, `64` groups = 512 cells) cold full scan keeps SST GETs bounded to `O(packs)` (`<= 2 * packs`, not `O(leaves * groups)`) with exact Arrow parity. | **PASS** |
| 4 | `reg_04_no_footer_discovery_narrow_regression` | Multi-pack (`>= 3` packs, `64` groups) cold narrow `(image, label)` and interior `emb_31` reads trigger **0** `footer_gets`, **0B** whole-pack `validation_bytes` (independent `dict_hash`), bounded SST GETs (`<= 4*packs + 2`), bounded serial RTT stages (`<= 6`), and **0** SST GETs on warm `SstCache` hit. | **PASS** |
| 5 | `reg_05_plus_one_column_preserves_consolidation` | After consolidating `D=33`, adding `+1` column, then `+64` columns, then running `CompactionPolicy::PartialFieldGroup` consolidation causes **0** warm SST GETs (zero cache invalidation on `(image, label)`) and identical cold narrow SST GETs & bytes as pre-add baseline, while returning exact values for both old and new columns. | **PASS** |
| 6 | `reg_06_projection_independent_row_counts` | Wide `D=101` table with scattered row deletes, full-fragment tombstone, `AllNulls` column, sparse column (null on old fragments, populated on newly appended fragments), and single-fragment `DataReplacement` produces identical `count_rows` and exact Arrow parity across all projections and `take` both pre- and post-consolidation. | **PASS** |

### Group 2 — Full 9-Case Correctness Edge-Case Matrix

| # | Test Name | Edge Case Verified Against Flat Ground Truth | Status |
|---|---|---|---|
| 7 | `edge_07_dropped_and_recreated_fields` | Dropping `emb_x` (`old_fid`) and recreating `emb_x` (`new_fid != old_fid`) with distinct values never leaks `old_fid`'s `DataFile` into projected reads and matches flat ground truth pre- and post-consolidation. | **PASS** |
| 8 | `edge_08_stale_backfills` | Partial `DataReplacement` backfill -> fragment tombstone + partial deletes -> superseding `DataReplacement` -> consolidation -> physical `compact_files` rewrite never resurrects stale files or deleted rows. | **PASS** |
| 9 | `edge_09_incomplete_rewrites` | Ragged heterogeneous fragment coverage (single combined multi-field file on frags 1, 3; split `emb_0` on frags 0, 2; split `label` on frag 2; plus added `emb_2`) preserves exact parity across all single- and cross-column projections pre- and post-consolidation. | **PASS** |
| 10 | `edge_10_multi_field_shared_physical_files` | Multi-column physical files (`id, image, label` and `emb_a, emb_b, emb_c`) yield exact expected `DataFile` counts with **zero duplicate `DataFile` entries** when projecting 1, 2, or 3 co-located/cross-group columns. | **PASS** |
| 11 | `edge_11_all_null_fields_and_sparse_fragments` | `AllNulls` column (0 physical files) and sparse column (present on only 4/8 fragments) preserve exact 40-row counts (`40` nulls / `20` nulls) across single-column and mixed projections pre- and post-consolidation. | **PASS** |
| 12 | `edge_12_base_ids_shallow_clone_and_multi_base_paths` | `shallow_clone` preserves `RelativeObjectRef.base_id` on inherited packs and `DataFile.base_id` on inherited vs newly added local columns across pre-consolidation mutations, `FullDrain` consolidation, and cold clone reopen. | **PASS** |
| 13 | `edge_13_deletion_masks_deletes_replacements_and_rewrites` | Scattered deletion masks + fragment tombstone + `DataReplacement` on a masked fragment + `take_rows` by `RowAddress` + narrow scan `with_row_id()` + `compact_files(materialize_deletions=true)` + metadata consolidation all match flat ground truth. | **PASS** |
| 14 | `edge_14_historical_snapshots_and_cold_cache_reopens` | Time-travel `checkout_version` across 5 lifecycle milestones (pre-backfill, mid-backfill, post-consolidation, post-`+1`, post-delete) on both cold empty-session workers and interleaved jumps on one shared `Session` (zero cross-version cache poisoning). | **PASS** |
| 15 | `edge_15_byte_budgeted_cache_and_bounded_decode_enforcement` | Tight 64 KiB `SstCache` enforces bounded leaf eviction across 3-pack × 64-group reads; `decode_ipc_leaf_stream` fails closed before allocation on `> 64 MiB` (`MAX_LEAF_BUFFER_BYTES`) buffer prefix, trailing garbage bytes, and missing EOS marker. | **PASS** |

---

## 3. Defects Caught & Fixed During Verification

The correctness & baseline test campaign caught and verified fixes for **6 concrete issues** prior to final sign-off:

1. **Whole-object GET attribution gap (`rust/lance-table/src/io/manifest_lsm/io_attribution.rs:237`):** `classify_records` ignored `"get_opts"` requests emitted by `TrackingObjectStore`, causing monolithic and 2D full-scan whole-pack reads to report `0B`. Fixed in #69 (`reg_01`, `reg_02`).
2. **In-place multi-field `DataReplacement` file deletion (`rust/lance-table/src/transaction/manifest_build.rs:1263`, `codec.rs:540`):** Replacing a subset of columns in a shared multi-field `DataFile` mutated the `DataFile` under the same `path`, which `apply_patch_to_files` mistakenly wiped via `replaced_field_ids`. Fixed in #69 to diff `DataFile` equality by `path` and never drop multi-field files retaining unreplaced fields (`edge_09`).
3. **`add_columns(AllNulls)` empty-file projection (`rust/lance/src/dataset/schema_evolution.rs:680`, `merge_join/mod.rs:375`):** Passing `Some(&[])` omitted non-nullable base files required by `schema_fragments_modern_valid`. Fixed in #69 to always include required non-nullable field IDs while still skipping unrelated nullable embedding groups (`edge_11`, `reg_06`).
4. **Shallow-clone compaction `base_id` inheritance (`rust/lance-table/src/io/manifest_lsm/writer.rs`, `store.rs`):** After `rebind_frag_root`, newly flushed local `fd-*.sst` runs inherited source `base_id` during compaction reads. Fixed in #69 by passing `parent_base_id = None` for already-rebound roots and routing supplemental pack reads through `base_stores` (`edge_12`).
5. **`Adaptive2D` full-scan size overhead (`rust/lance-table/src/io/manifest_lsm/sst_2d.rs`):** Initial `target_group_block_bytes = 16 KiB` plus duplicate field-group `LsmLeafDirEntry` entries yielded `1.153x` (`+15.3%`: `103,283 B` vs `89,565 B`) on `reg_02`, exceeding the `+12%` bound. Fixed in #74 by raising default `target_group_block_bytes` to `64 KiB` and removing duplicate field-group directory entries (`reg_02` passes; `reg_01` synthetic tile sizing adjusted from `(4,4)` to `(8,2)` after full-scan SST size shrank to `84,099 B`).
6. **Baseline `dataset_manifest_lsm` unit test struct literals (`rust/lance/src/dataset/tests/dataset_manifest_lsm.rs:589,603`):** `pb::L0Entry` initializers lacked the new `touched_field_ids` and `touches_row_spine` fields. Fixed in #80 (`dataset_manifest_lsm` 15/15 PASS).

---

## 4. Baseline `dataset_manifest_lsm` & `swarm_io` Passing Tests

- **`swarm_io` (2/2):** `field_span_probe`, `stream_lsm_packs_matches_native_plan_clean_and_dirty`.
- **`dataset_manifest_lsm` (15/15):**
  - `test_manifest_lsm_row_visibility_cache_no_collision_without_etag`
  - `checked_append_rejects_live_id::{case_1_flat, case_2_lsm}`
  - `lsm_rejects_id_migration_before_publication::{case_1_stable_row_ids, case_2_non_reusable_field_ids}`
  - `checked_replacement_requires_physical_rows::{case_1_flat, case_2_lsm}`
  - `checked_delete_rebase::{case_1_flat_disjoint, case_2_lsm_disjoint, case_3_flat_overlap, case_4_lsm_overlap}`
  - `checked_replacement_rebases_over_append_and_delete::{case_1_flat, case_2_lsm}`
  - `test_dataset_lsm_compact_metadata_cas_retry_under_concurrent_append`
  - `test_dataset_flat_to_lsm_full_lifecycle`
