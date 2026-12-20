# Fragment Metadata Tree & Packing Evaluation

This branch packages our `#9726` buffered fragment metadata tree work, shared `FragmentSource` / `FragmentOverlay` / `WorkingManifest` finalization changes, and a reproducible local harness comparing flat manifests, `#9726` `FragmentTree`, a packed buffered tree, a 1-level flat leaf directory, and a spec-based Manifest LSM prototype.

## What Is Implemented vs Experimental

| Commit | Area | Status |
|---|---|---|
| 1 | `FragmentSource::{Flat, Staged}`, `FragmentOverlay` (including lazy pruning of all-tombstoned data files), indexed O(1) flat lookup in `TableView::take_fragment_groups_from_source`, and `StagedChanges::resolve_created_at_versions_from_source` | Ready for upstream review |
| 2 | Port of `#9726` buffered fragment metadata tree (`rust/lance-table/src/fragment_metadata/`) and `FragmentSource::Tree` | Experimental (feature flag `FLAG_FRAGMENT_TREE` remains rejected on read) |
| 3 | Shared 3-stage `WorkingManifest::finish_common` for flat and sparse layouts + differential tests (`differential_flat_vs_tree`, `tree_sparse_commit_proof`) | Experimental |
| 4 | Test-only `ExternalFragmentSource` hook + prototypes under `tests/fragment_metadata_eval/` (`packed_tree.rs`, `flat_leaf_dir.rs`, `lsm_model.rs`) + `fragment_source_layout_independence` test | Prototype / evaluation only |
| 5 | `#[ignore]`d benchmark harness (`benchmark_metadata_layouts`) and this README | Benchmark harness |

> **Important distinction:** `lsm_model.rs` is an independent local prototype built from the written Manifest LSM design proposal for side-by-side experimentation. It is **not** Xuanwo's actual Manifest LSM implementation and omits production details such as distributed compaction leases, Lance File v2.2 SST wire framing, and full lifecycle/recovery protocols.

## Baseline & Environment

- **Base commit (`upstream/main`):** `3b0dc8a085fb546350a8eeff086923373c451017`
- **Toolchain:** `rustc 1.98.0` (`cargo +1.98.0`)
- **Fixtures:** deterministic mixed-type `Schema`, 56-byte UUID `DataFile` paths, `DeletionFile` on 10% of fragments, shared `Arc<[i32]>` column mappings, and 4 `IndexMetadata` entries.
- **Storage & configs:** in-memory `object_store::memory::InMemory` wrapped by `CountingStore` (tracks GET, Range GET, PUT, bytes read/written), `zstd` level 3, `blake3`, `roaring::RoaringBitmap`, `CountingAllocator`, and `getrusage(RUSAGE_SELF)`.
- **Unmodified `#9726` defaults:** `max_node_bytes = 1 MiB`, `max_leaf_bytes = 1 MiB`, `flush_threshold_bytes = 256 KiB`, `max_children_per_node = 16`.
- **Prototype slab packing:** `LEAF_TARGET_FRAGS = 2048`, `LEAVES_PER_SLAB = 32`, per-slab layout dictionary, byte-range leaf directory, and BLAKE3 digests.

## Reproducing Checks & Benchmarks

```sh
# Formatting
rustfmt +1.98.0 --edition 2024 --check \
  rust/lance-table/src/fragment_source.rs \
  rust/lance-table/tests/fragment_metadata_eval/*.rs

# Unit & integration tests
cargo +1.98.0 test -p lance-table --lib
cargo +1.98.0 test -p lance-table --features test-util --test fragment_metadata_eval
cargo +1.98.0 test -p lance-table-runtime --lib -- take table::
cargo +1.98.0 test -p lance-table-runtime --test differential_flat_vs_tree --test tree_sparse_commit_proof

# Clippy
cargo +1.98.0 clippy -p lance-table -p lance-table-runtime --tests -- -D warnings
cargo +1.98.0 clippy -p lance-table --features test-util -p lance-table-runtime --tests -- -D warnings

# Release-mode benchmark harness (Suites 1-6)
cargo +1.98.0 test \
  --config 'profile.release-no-lto.inherits="release"' \
  --config 'profile.release-no-lto.lto=false' \
  --profile release-no-lto \
  -p lance-table --features test-util \
  --test fragment_metadata_eval \
  -- --ignored --nocapture
```

## Measured vs Modeled Output

- **`[MEASURED]`:** Every byte count, object count, GET / Range GET / PUT count, local CPU time, allocator peak, and process RSS printed by Suites 1–5 comes directly from executing against `CountingStore` and `CountingAllocator` in this process.
- **`[MODELED]`:** `S3$/1MLkp` in Suite 1 and the commit-window table in Suite 6 apply explicit formulas (`25 ms/RPC`, `80 MiB/s` single-stream transfer, `$5.00/1M PUT`, `$0.40/1M GET`) to the live RPC and byte counts measured in the same run. No live S3 measurements are included in this harness, and single-try modeled costs exclude CAS retries and transfer fees.

## Known Correctness & Performance Limitations

Before enabling any externalized fragment layout (tree, packed tree, flat directory, or LSM) in production:

1. **Conflict detection on empty `Manifest.fragments`:** `Window::changed` / `piece_changed` (`rust/lance-table/src/transaction/action/footprint/window.rs`) still reads `manifest.fragment_by_id` directly and misses `RemoveFragment` / fragment-level conflicts when `Manifest.fragments` is empty.
2. **Row-visibility cache key on empty `Manifest.fragments`:** `TableState::row_visibility_cache` (`rust/lance-table-runtime/src/table.rs`) hashes `manifest.fragments`, which can collide across distinct externalized snapshots that lack ETags.
3. **Sparse empty index segment pruning:** `retain_relevant_indices_sparse` returns early when no committed fragment IDs were removed, leaving pre-existing empty segments unpruned until a removal occurs or a summary tracks segment live counts.
4. **`#9726` encoding & caching gaps:**
   - `fragment_metadata/leaf.rs` stores 9 empty `overlays` child columns per row (`36 B/frag` uncompressed overhead on append-only tables) and leaves `fragment_meta` uncompressed.
   - `write_initial_leaves` (`fragment_metadata/store/upload.rs`) bounds initial leaves by uncompressed protobuf bytes (`3 * max_leaf_bytes`), which splits wide 1,000-column tables into small leaves.
   - `fragment_at_visible_row_offset` (`fragment_metadata/tree.rs`) calls `read_interior_in_range` instead of `read_interior_shared`, bypassing the interior cache.
   - Unique per-fragment `field_ids`/`column_indices` mappings expand significantly without Zstd compression.
5. **Prototype limitations in `tests/fragment_metadata_eval/`:**
   - `packed_tree.rs` buffers mutations inline up to `256 KiB` with no entry-count cap, so many tiny commits re-serialize the inline buffer until the byte threshold fires.
   - `flat_leaf_dir.rs` creates a new trailing leaf on each drain instead of coalescing appends into the last leaf, and its 100K backfill issues uncoalesced per-leaf Range GETs instead of grouping by slab.
   - `lsm_model.rs` auto-flushes L0 → L1 at 16 entries without bounding L1 run count when manual compaction does not run, and does not split L1 leaves at L2 boundaries for `visible_rows_delta` accounting.

## Open Questions to Investigate Together

1. **Running Xuanwo's actual Manifest LSM implementation on the same fixtures:** Comparing the real Lance File v2.2 SST implementation directly against `#9726` and `packed_tree.rs` on both in-memory RPC counts and live S3 (including cold/warm reads, wide-table backfills, `UNIQUE_MAP` layouts, and uncompacted writes).
2. **Packed container format vs LSM levels:** How much of the S3 gain can we capture with packed Zstd Lance File v2.2 slabs + per-slab layout dictionaries + cached directories while keeping bounded-depth writes without requiring background compaction?
3. **`CompactFiles` row ordering contract:** On `3b0dc8a085`, `normalize_fragments` (`rust/lance-table/src/transaction/manifest_build.rs`) unconditionally sorts `manifest.fragments` by `frag.id`, overwriting the in-place splice in `handle_rewrite_fragments` (`rust/lance-table/src/transaction/index_maintenance.rs`). Should we clean up that dead splice logic and keep `frag.id` ordering, or intentionally specify in-place logical order (and its interaction with `fragment_by_id`, `count_pushdown`, and `FragmentSource`)?
4. **Dual-domain `frag`/`idx` atomicity & cross-domain invariants:** How should independent `frag` and `idx` roots handle `retain_relevant_indices`, feature flags, and concurrent compaction racing with `RemoveFragment` or `DropIndex`?
5. **Feature-flag & proto coordination:** `FLAG_FRAGMENT_TREE` (`1 << 12`) and `Manifest.fragment_tree` (field 22) currently exist on `upstream/main`; agree on whether to evolve or replace bit 12 / field 22.
6. **Shallow-clone GC & lost-ACK receipts:** How should cross-table metadata references interact with `base_paths` GC (without a reverse index from source table to clones), and how should branch-scoped idempotency integrate with `BranchIdentifier` and existing `verify_commit_outcome` checks without rewriting large UUID snapshots on every commit?
