# Baseline Map: `feat/manifest-lsm-hardened` (Manifest LSM)

- **Experimental Checkout (WSL):** `/home/a1n/workspace/lance-2d-meta-exp` (cloned via read-only `--reference /home/a1n/workspace/lance` from `https://github.com/geruh/lance.git`; user checkouts untouched)
- **Branch & Verified HEAD SHA:** `exp/2d-meta-projection` at `e242986be3b8880e4d01c83c71ccafcdd381e13e` (`git rev-parse HEAD` verified exact match)
- **Upstream Base & Diff Scope:** `cbd9fa691..e242986be` — **23 commits** (7 foundational commits by Xuanwo `9d6ae102a..1a32662ab`, 16 hardening/perf commits by `geruh` `626f9f59b..e242986be`), **82 files changed (+22,201 / -652 lines)**
- **Baseline Test Run:** `cargo +1.98.1 test -p lance-table --lib io::manifest_lsm::tests -- --test-threads=4`
  - Cold build + test: **2m 06s** (`real 126.37s`, `user 418.40s`, `sys 64.04s`)
  - Result: **30 passed; 0 failed; 0 ignored** in **0.05s**
  - Target footprint: `6.7G` in `/home/a1n/workspace/lance-2d-meta-exp/target` (**Disk warning:** WSL `/` has **17G free** after building `lance-table`; avoid full-workspace debug builds; build targeted crates `-p lance-table`, `-p lance-table-runtime`, `-p lance` as needed; `sccache` 0.15.0 is available at `/home/a1n/.cargo/bin/sccache`)
- **Live S3 / AWS Credentials Availability:** **None configured.**
  - Windows: `%USERPROFILE%\.aws\credentials` absent; `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_PROFILE`, `AWS_REGION`, `LANCE_TEST_S3_BUCKET`, `S3_BUCKET`, `AWS_ENDPOINT_URL` all unset.
  - WSL: `~/.aws/credentials` and `~/.aws/config` absent; login shell has zero `AWS_*`, `LANCE_TEST_S3*`, or `S3_*` variables set.
  - **Implication:** Benchmarks must run on local disk, in-memory `ObjectStore::memory()`, and latency/cost-modeled S3 (using `IOTracker` / `IoStats` per-request GET/PUT/range logs).

---

## 1. Crates, Modules, Protos, Feature Flags & Key Files

### 1.1 Feature Flag & Protobuf Contract
- **Feature Flag (`rust/lance-table/src/feature_flags.rs:99`):**
  - `pub const FLAG_MANIFEST_LSM: u64 = 1 << 12;` (replaces unreleased `FLAG_FRAGMENT_TREE` on bit 12).
  - Must be set in **both** `reader_feature_flags` and `writer_feature_flags`; older clients fail closed.
  - Invariants enforced on decode (`rust/lance-table/src/format/manifest.rs`):
    - `Manifest.fragments` MUST be empty.
    - `Manifest.index_section` MUST be `None`.
    - If `manifest_lsm.schema_ref.is_some()`, outer `Manifest.fields` and `schema_metadata` MUST be empty (schema lives externally in `_meta/schema/{uuid}.pb`).
- **Protobuf Files & Field Tags:**
  - `protos/table.proto`:
    - `Manifest.manifest_lsm = 22` (`ManifestLsmMetadata`, replaces `fragment_tree = 22`).
    - Imports `manifest_lsm.proto`.
  - `protos/transaction/transaction.proto`:
    - `Transaction.CompactMetadata` (`domain=1`, `from_seq=2`, `to_seq=3`, `expected_domain_root_hash=4`, `expected_materialized_seq=5`, `expected_l0_digest=6`).
    - `Transaction.operation` oneof tag **`compact_metadata = 117`**.
  - `protos/manifest_lsm.proto` (505 lines; compiled into `rust/lance-table/src/pb/lance.table.rs` lines 503–1377):
    - `LsmDomain`: `Unspecified = 0`, `Frag = 1`, `Idx = 2`.
    - `RelativeObjectRef`: `relative_path=1`, `base_id=2 (opt)`, `content_hash=3 (32B BLAKE3)`, `file_size_bytes=4`.
    - `ManifestLsmMetadata`: `format_version=1 (=1)`, `parent_version=2 (opt)`, `tx_uuid=3`, `total_fragments=4`, `total_rows=5 (opt)`, `visible_rows=6 (opt)`, `schema_ref=7 (opt)`, `superblock` oneof (`inline_superblock=8`, `external_superblock=9`), `frag_l0_tail=10`, `idx_l0_tail=11`.
    - `LsmSuperblock`: `frag_root=1 (FragDomainRoot)`, `idx_root=2 (IdxDomainRoot)`, `recent_tx_index_ref=3 (opt RelativeObjectRef)`.
    - `InlineLsmSuperblock`: `superblock=1`, `inline_fragments=2 (repeated DataFragment, sorted by id)`, `inline_indices_pb=3 (repeated bytes)`.
    - `FragDomainRoot`: `materialized_seq=1`, `l1_runs=2 (repeated L1Run)`, `l2_packs=3 (repeated LsmSstPackRef)`, `l2_leaves=4 (repeated LsmFlatLeafPtr)`.
    - `IdxDomainRoot`: `materialized_seq=1`, `l1_runs=2 (repeated L1Run)`, `l2_base=3 (repeated SstRef)`.
    - `LsmSstPackRef`: `object=1`, `seq=2`, `min_frag_id=3`, `max_frag_id=4`, `num_entries=5`, `visible_rows=6 (opt)`, `has_unknown_visible_rows=7`, `dict_offset=8`, `dict_len=9`, `dir_offset=10`, `dir_len=11`.
    - `LsmFlatLeafPtr`: `pack_idx=1`, `offset=2`, `length=3`, `min_frag_id=4`, `max_frag_id=5`, `num_entries=6`, `visible_rows_prefix_sum=7`, `leaf_visible_rows=8`, `has_unknown_visible_rows=9`, `content_hash=10`.
    - `SstRef` (delta & idx base SSTs): `object=1`, `min_seq=2`, `max_seq=3`, `min_frag_id=4`, `max_frag_id=5`, `min_key=6`, `max_key=7`, `num_entries=8`, `visible_rows=9 (opt)`, `visible_rows_delta=10 (sint64)`, `has_unknown_visible_rows=11`, `dict_offset=12`, `dict_len=13`, `dir_offset=14`, `dir_len=15`, `filter_offset=16`, `filter_len=17`, `row_id_base=18 (opt)`.
    - `L1Run`: `min_seq=1`, `max_seq=2`, `partitions=3 (repeated SstRef, non-overlapping, aligned to L2 pack boundaries)`.
    - `LsmLayoutDict` (`shapes=1`) & `LsmLayoutShape` (`fields=1`, `column_indices=2`, `file_major_version=3`, `file_minor_version=4`).
    - `LsmCompactFragment` & `LsmCompactDataFile` (used inside delta SSTs for `UpsertCompactFragment=11`).
    - `LsmFragDeltaAction`: `frag_id=1`, `prev_visible_rows=2`, `new_visible_rows=3`, `prev_had_unknown_rows=4`, `new_has_unknown_rows=5`, `prev_deletion_digest=6`, `new_deletion_digest=7`, `action` oneof (`UpsertFragment=8`, `ReplaceDeletionFile=9`, `RemoveFragment=10`, `UpsertCompactFragment=11`).
    - `LsmIdxDeltaAction`: `index_key=1 (name\0 + 16B UUID)`, `index_uuid=2`, `index_name=3`, `action` oneof (`UpsertIndexPb=4`, `RemoveIndex=5`).
    - `LsmLeafDirectory` / `LsmLeafDirEntry` (`leaf_idx=1`, `offset=2`, `length=3`, `content_hash=4`, `min_frag_id=5`, `max_frag_id=6`, `min_key=7`, `max_key=8`, `num_entries=9`, `visible_rows_prefix_sum=10`, `leaf_visible_rows=11`, `visible_rows_delta=12`, `has_unknown_visible_rows=13`).
    - `LsmSchemaSnapshot` (`fields=1`, `schema_metadata=2`) & `LsmRecentTxIndex` (`min_covered_version=1`, `max_covered_version=2`, `entries=3`).
    - Note: `LsmFragLeafPage`, `LsmFragDeltaLeafPage`, `LsmIdxLeafPage`, `LsmIdxDeltaLeafPage` remain in proto definitions from format v1, while SST format v2 stores leaves as Arrow IPC streams.

### 1.2 Crate & Module Inventory

| Crate | File | Lines | Responsibility |
|---|---|---:|---|
| `lance-table` | `src/format/manifest_lsm.rs` | 703 | Domain Rust types (`ManifestLsmMetadata`, `LsmDomain`, `LsmSuperblockLocation`, validation) |
| `lance-table` | `src/format/manifest.rs` | +226 | `Manifest.manifest_lsm`, `Manifest::is_lsm()`, `pb_manifest_without_fragments` external schema omission, decode validation |
| `lance-table` | `src/io/manifest_lsm/mod.rs` | 45 | Public re-exports for LSM engine |
| `lance-table` | `src/io/manifest_lsm/arrow_leaf.rs` | 1,165 | Arrow IPC (`CompressionType::ZSTD`) leaf codecs, schemas, binary-search lookup, decode budget checks (`MAX_LEAF_BUFFER_BYTES`, `prefix_budget`), leaf validation |
| `lance-table` | `src/io/manifest_lsm/sst.rs` | 2,161 | Packed SST v2 (`LSST` trailer) writer/reader, `SstCache` (`BoundedLru` + `InflightLocks`), grouped range fetch via `ScanScheduler`, whole-pack parallel rayon decode, `open_sst_meta` |
| `lance-table` | `src/io/manifest_lsm/codec.rs` | 871 | `LayoutDictBuilder`/`LayoutDictResolver` (content-keyed `(fields, column_indices, major, minor)`), `deletion_file_digest`, `coalesce_frag_actions` (prev-state chain check), `apply_frag_action_to_state`, `compute_domain_root_hash`, `compute_l0_prefix_digest` |
| `lance-table` | `src/io/manifest_lsm/store.rs` | 3,042 | `LsmManifestReader`: `load_schema`, `load_superblock`, `load_recent_tx_index`, `resolve_all_fragments`, `stream_fragment_batches`, `lookup_fragments`, `lookup_fragment`, `lookup_fragment_by_row_offset`, `resolve_all_indices`, `lookup_indices_by_name`, `collect_reachable_files`, shallow-clone nested `base_id` resolution |
| `lance-table` | `src/io/manifest_lsm/writer.rs` | 2,188 | `CompactionPolicy`, `LsmConfig`, `LsmCommitDelta`, `cutover_flat_to_lsm`, `build_lsm_commit_manifest`, `build_lsm_overwrite_manifest`, `build_lsm_restore_manifest`, `plan_domain_compaction`, `selective_l2_frag_compaction`, `build_compacted_manifest`, `check_tx_idempotency` |
| `lance-table` | `src/io/manifest_lsm/cdc.rs` | 342 | `LsmCdcDiff`, `diff_lsm_snapshots` (BLAKE3 pack identity skip), `is_data_unchanged_operation` |
| `lance-table` | `src/io/manifest_lsm/tests.rs` | 2,923 | 30 unit tests covering codecs, caches, compaction, receipts, shallow clones, CDC, corruption, budgets |
| `lance-table` | `src/io/manifest.rs` | +34 | `read_manifest_indexes` / `read_manifest_indexes_selective` dispatch to `LsmManifestReader` |
| `lance-table` | `src/transaction/manifest_build.rs` | +496 | `ResolvedFragments` + `Transaction::build_lsm_delta` (shared checked sparse apply for `Append`, `DataReplacement`, `Delete`) |
| `lance-table` | `src/transaction/operation.rs`, `proto.rs`, `conflicts.rs`, `action/footprint/*` | +430 | `Operation::CompactMetadata`, conflict rules, `Footprint::of_with_fragments` for empty `Manifest.fragments` |
| `lance-table-runtime` | `src/commit/lsm.rs` | 656 | `encode_changes`, `build_other_lsm_transaction_manifest` (`Update`, `Rewrite`, `CreateIndex`, `Merge`, `Project`, `UpdateConfig`, `ReserveFragments`, `Overwrite`, `Restore`), `lookup_fragments` helper |
| `lance-table-runtime` | `src/commit/transaction.rs`, `publish.rs`, `migration.rs`, `conflict_resolver/*` | +560 | LSM commit routing, `check_txns_with_fragments`, guarded publication |
| `lance-table-runtime` | `src/table.rs` | +315 | `TableState.lsm_fragments` (`OnceCell`), `TableView::lsm_reader`, `resolve_fragments`, `resolve_fragment`, `count_rows` O(1) fast path, `Table::upgrade_manifest_to_lsm`, `Table::compact_metadata` |
| `lance-table-runtime` | `src/take.rs`, `src/write/deletions.rs`, `src/session.rs`, `src/manifest.rs` | +325 | O(log N) `lsm_row_offsets_to_row_addresses`, point `resolve_fragment` for row-addr take, `TableSession.lsm_sst_cache`, external schema load in `Table::load_manifest` |
| `lance` | `src/dataset.rs` | +64 | `Dataset::is_manifest_lsm`, `lsm_reader`, `resolve_fragments`, `resolve_file_fragments`, `upgrade_manifest_to_lsm`, `compact_metadata` |
| `lance` | `src/dataset/scanner/plan.rs`, `source.rs` | +219 | `Scanner::stream_lsm_packs` (streaming pack-by-pack scan for clean & dirty LSM), O(log N) `limit`/`offset` range fast path (`<= 64` fragments) |
| `lance` | `src/dataset/cleanup/*` | +450 | Reachability via `collect_reachable_files`, `_meta/` directory verdicts & deletion |
| `lance` | `tests/swarm_{corrupt,io,measure,producer,race,scale}.rs` + `dataset_manifest_lsm.rs` | +3,244 | Hardening, race, corruption, scale, paired measurement harness (`swarm_measure.rs`), and opt-in `field_span_probe` (`swarm_io.rs`) |

---

## 2. On-Disk Storage Architecture & Mechanics

### 2.1 Storage Layout (`_meta/` under dataset root)
- `_versions/{v}.manifest`: Outer Lance `Manifest` (sole commit authority) carrying `Manifest.manifest_lsm` (field 22).
- `_meta/sb/{uuid}.sb`: Immutable `pb::LsmSuperblock` (external when serialized size exceeds `inline_micro_table_bytes = 32 KiB`; micro-tables embed `InlineLsmSuperblock` directly inside `Manifest.manifest_lsm`).
- `_meta/sst/fb-{uuid}.sst`: L2 fragment base packs (`DEFAULT_LEAF_ENTRIES = 2,048` fragments/leaf, `DEFAULT_SST_LEAVES = 32` leaves/pack -> up to 65,536 frags/pack).
- `_meta/sst/fd-{uuid}.sst`: L0 spilled or L1 partitioned fragment delta SSTs (with optional `RoaringBitmap` touched-`frag_id` filter).
- `_meta/sst/ib-{uuid}.sst`, `_meta/sst/id-{uuid}.sst`: L2 index base and L0/L1 index delta SSTs (keyed by `name\0` + 16-byte UUID).
- `_meta/schema/{uuid}.pb`: External `pb::LsmSchemaSnapshot` (used when serialized schema > `inline_schema_bytes = 4 KiB`).
- `_meta/txidx/{uuid}.pb`: Lazy-loaded `pb::LsmRecentTxIndex` (default window `recent_tx_window = 512` versions) for lost-ACK idempotency across compaction/GC.

### 2.2 Packed Arrow IPC SSTable Format (`sst.rs`, `SST_FORMAT_VERSION = 2`)
```text
[ leaf_0 : Arrow IPC Stream (CompressionType::ZSTD)          ]
[ leaf_1 : Arrow IPC Stream (CompressionType::ZSTD)          ]
...
[ dict   : Zstd(pb::LsmLayoutDict)        (0 bytes if empty) ]
[ dir    : Zstd(pb::LsmLeafDirectory)                        ]
[ filter : RoaringBitmap (frag delta SSTs only; 0 otherwise) ]
[ 48-byte fixed trailer (LE):
    dict_off(u64)   dict_len(u32)
    dir_off(u64)    dir_len(u32)
    filter_off(u64) filter_len(u32)
    num_leaves(u32) format_ver(u32 = 2)
    MAGIC("LSST")                                            ]
```
- **Zstd Level:** `ZSTD_LEVEL = 3` for `LsmLayoutDict`, `LsmLeafDirectory`, and Arrow IPC per-buffer compression.
- **Per-pack `LsmLayoutDict` (`codec.rs:82-135`):** Deduplicates `(fields: Arc<[i32]>, column_indices: Arc<[i32]>, file_major_version, file_minor_version)` by value (fixing earlier pointer-identity bugs on reused allocations). Each `DataFile` stores only a `u32 layout_shape_id`.

### 2.3 Arrow IPC Leaf Schemas (`arrow_leaf.rs`)
1. **Fragment Base Leaf (`frag_base_leaf_schema`, 15 columns):**
   - `frag_id: UInt64` (non-null, strictly ascending -> `O(log N)` binary search)
   - `visible_rows: UInt64?`, `physical_rows: UInt64?`
   - **`files: List<Struct{ path: Utf8, layout_shape_id: UInt32, file_size_bytes: UInt64, file_metadata_size_bytes: UInt64?, base_id: UInt32? }>`**  <-- **KEY 2D PROJECTION BOTTLENECK:** All column groups/data files of every fragment are interleaved inside one single `List<Struct>` column! Arrow IPC cannot project a subset of fields/column groups out of `files` without decoding every `DataFile` of every fragment in the leaf.
   - `deletion_file_pb: Binary?`, `overlays_pb: List<Binary>?`
   - `row_id_kind: UInt8?`, `row_id_inline: Binary?`, `created_at_kind: UInt8?`, `created_at_inline: Binary?`, `updated_at_kind: UInt8?`, `updated_at_inline: Binary?`
   - `clustering_id: UInt32?`, `meta_keys: List<Utf8>?`, `meta_vals: List<Utf8>?`
2. **Fragment Delta Leaf (`frag_delta_leaf_schema`):** `frag_id: UInt64`, `action_pb: Binary` (`pb::LsmFragDeltaAction`, where `UpsertFragment` is compacted to `UpsertCompactFragment` using the SST's `LsmLayoutDict`).
3. **Index Base Leaf (`idx_base_leaf_schema`):** `index_key: Binary` (`name\0 + uuid`), `index_pb: Binary`.
4. **Index Delta Leaf (`idx_delta_leaf_schema`):** `index_key: Binary`, `action_pb: Binary` (`pb::LsmIdxDeltaAction`).

### 2.4 Validation & Integrity Hardening
- **Cryptographic Authentication:**
  - Every `RelativeObjectRef` (Superblock, L2 pack, delta SST, schema, txidx) carries a 32-byte **BLAKE3** `content_hash` and exact `file_size_bytes`.
  - Every L2 `LsmFlatLeafPtr` and `LsmLeafDirEntry` carries its own 32-byte BLAKE3 `content_hash`.
  - **Crucial cold-read note (`sst.rs`):** Because `LsmSstPackRef.dict` and delta SST `dir`/`filter` do **not** have independent digests separate from the whole pack's `content_hash`, a cold pack dictionary miss or cold `open_sst_meta` verifies the **entire pack / SST** against `object.content_hash` before trusting `dict`/`dir`/`filter`! Once `dict` is cached in `SstCache`, subsequent L2 leaf reads do authenticated exact Range GETs (`leaf.offset..leaf.offset+leaf.length`) verified against `leaf.content_hash` (grouped via `ScanScheduler::open_file_for_ranges` in `lookup_pack_ids`).
  - Small delta SSTs (`<= 64 KiB`, or `dir.len() <= 8 && raw.len() <= leaf_budget_bytes / 4`) pre-warm all decoded leaves into `SstCache` on the single whole-object GET.
- **Arrow IPC Leaf Validation (`arrow_leaf.rs:142-355`):**
  - Enforces exact single non-empty RecordBatch followed by exact 8-byte IPC EOS (`[0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0]`) with zero trailing bytes.
  - Pre-checks declared compressed/uncompressed buffer sizes against **`MAX_LEAF_BUFFER_BYTES = 64 MiB`** *before* invoking `arrow_ipc::reader::FileDecoder` (prevents OOM/zip-bomb allocation).
  - Enforces shared `prefix_budget: Option<&AtomicUsize>` (**32 MiB**) across parallel leaf decodes during `PrefixConsolidation`.
  - `validate_frag_base_leaf` verifies row count, strictly ascending `frag_id`, min/max bounds, and visible-row sums against `LsmFlatLeafPtr`.
- **Previous-State Chain Verification (`codec.rs:500+`):**
  - Every `LsmFragDeltaAction` records `prev_visible_rows`, `prev_had_unknown_rows`, `prev_deletion_digest` (32B BLAKE3 of canonical `pb::DeletionFile`), and matching `new_*` fields.
  - Coalescing and application fail closed on any broken chain.

### 2.5 Byte-Budgeted Cache (`SstCache`, `sst.rs:190-450`)
- Attached to `TableSession::lsm_sst_cache: Arc<SstCache>` (shared across `Dataset` snapshots/checkouts on the same session).
- Default capacity: `DEFAULT_SST_CACHE_BYTES = 64 MiB`, partitioned into 6 `BoundedLru` maps (enforcing both entry cap and byte budget):
  - `leaf_pages`: `bytes / 2` (32 MiB), max 4,096 entries — stores zero-copy `Arc<RecordBatch>`, weighted by `batch.get_array_memory_size()`.
  - `pack_dicts`: `bytes / 8` (8 MiB), max 4,096 entries — stores `Arc<LayoutDictResolver>`.
  - `ssts`: `bytes / 8` (8 MiB), max 4,096 entries — stores `CachedSstMeta { layout_dict, leaf_dir, frag_filter }`.
  - `superblocks`: `bytes / 12` (~5.3 MiB), max 1,024 entries.
  - `schemas`: `bytes / 12` (~5.3 MiB), max 1,024 entries.
  - `recent_tx_indices`: `bytes / 12` (~5.3 MiB), max 1,024 entries.
- **Namespace Isolation:** `object_key()` assigns a per-`Arc<dyn ObjectStore>` UUID via `Weak::ptr_eq` (prevents aliasing across distinct `ObjectStore::memory()` instances and prevents pointer-reuse aliasing).
- **Singleflight Deduplication:** `InflightLocks` (`Weak<tokio::sync::Mutex<()>>`) deduplicates concurrent cold loads per dict/SST/superblock/txidx/leaf key.
- **Write-Through:** `write_frag_delta_sst_cached` populates `SstCache` immediately on write.

### 2.6 Compaction, L0/L1/L2 Lifecycle & Policies (`writer.rs`)
- **Commit Pointer & L0 Tail (`build_lsm_commit_manifest`):**
  - Small commit deltas (`<= inline_l0_bytes = 16 KiB`) append inline `L0InlineDelta` to `frag_l0_tail` / `idx_l0_tail`; larger deltas spill to `_meta/sst/fd-{uuid}.sst` (or `id-*.sst`).
  - When `l0_tail.len() > max_l0_entries (16)`, foreground flush (`plan_l0_flush_to_l1`) drains L0 into 1 new partitioned `L1Run` aligned strictly to active `l2_packs` boundaries — **without rewriting L2**.
- **Domain Compaction (`plan_domain_compaction` / `CompactMetadata` op 117):**
  - Independent for `Frag` and `Idx` domains; guarded by 3-way preconditions (`expected_materialized_seq`, `expected_domain_root_hash`, `expected_l0_digest`) so concurrent commits landing *after* `to_seq` are preserved across CAS retries without recomputing SSTs!
  - Three explicit policies (`CompactionPolicy`):
    1. `Default`: Flushes L0 -> L1; if `l1_runs.len() >= max_l1_runs (4)`, merges all L1 runs and runs `selective_l2_frag_compaction` — only rewriting L2 packs whose overlapping delta bytes / pack bytes `>= l2_rewrite_ratio (0.25)` (and gap inserts `>= leaf_entries`), preserving clean packs untouched.
    2. `PrefixConsolidation { max_runs }`: When no L0 exists and `l1_runs >= max_runs`, merges only the oldest 2 L1 runs under hard caps (`check_run_budget`: 32 partitions / 4 MiB compressed, 32 MiB decoded `prefix_budget`).
    3. `FullDrain` (also triggered by legacy `l2_rewrite_ratio == 0.0`): Drains all pending L1 runs and short gap inserts into clean L2 packs (bounded memory, `buffered(2)` pack rewrites).
  - Hard backpressure budget (`check_run_budget`): rejects uncompacted L1 exceeding 256 partitions or 64 MiB with guidance to run `compact_metadata(FullDrain)`.

---

## 3. Runtime Integration (`Dataset`, `TableState`/`TableView`, `Scanner`, Writes, History, GC)

### 3.1 `Dataset` / `TableState` / `TableView` / Historical Snapshots
- **`TableState` (`lance-table-runtime/src/table.rs:108`):** Holds `lsm_fragments: Arc<tokio::sync::OnceCell<Arc<Vec<Fragment>>>>` (reset on every `set_manifest`).
- **`TableView` (`table.rs:780-865`):**
  - `lsm_reader()` creates an `LsmManifestReader` bound to `object_store`, `base`, and `session.lsm_sst_cache()`.
  - `count_rows()` returns `manifest_lsm.visible_rows` in **O(1) with 0 I/O** when known.
  - `resolve_fragment(id)` does **O(log N)** point lookup via `lookup_fragment` (unless full `lsm_fragments` was already hydrated).
  - `resolve_fragments()` lazily hydrates all fragments via `resolve_all_fragments` and caches in `OnceCell`.
- **Historical Snapshot Reads (`checkout_version`):**
  - `Table::load_manifest` (`lance-table-runtime/src/manifest.rs:922-946`) reads historical `_versions/{v}.manifest`; if `schema_ref.is_some()`, fetches external schema via `LsmManifestReader::load_schema` using `session.lsm_sst_cache()`.
  - Each checked-out snapshot gets its own `TableState` (own `OnceCell`), shares the session's `SstCache` (immutable content-addressed objects hit cache across versions), and resolves its own `manifest_lsm` pointer cleanly.
- **Public `Dataset` Methods (`lance/src/dataset.rs:1117-1178`):** `is_manifest_lsm()`, `lsm_reader()`, `resolve_fragments()`, `resolve_file_fragments()`, `upgrade_manifest_to_lsm(config)`, `compact_metadata(domain, config)`.

### 3.2 `Scanner` & `Take` (and Current 2D Projection Gap!)
- **`Scanner::stream_lsm_packs` (`lance/src/dataset/scanner/plan.rs:366-520`):**
  - Activated for plain projections (no filter, search, aggregate, limit/offset, ordering, strict batch size, V1 format, or row-offset column).
  - Calls `lsm_reader().stream_fragment_batches(manifest)` which yields regions (`Gap_0, Pack_0, Gap_1, ...`) in bounded memory (`O(1 L2 pack + overlapping region deltas)`), avoiding full-table fragment hydration.
  - **2D Projection Gap:** `stream_fragment_batches` takes **no projected field IDs**. Even for `SELECT image_id` on a 1,000-column wide table with 100 column groups per fragment, it fetches whole L2 packs (all `DataFile`s of all 1,000 columns), decodes the full `files: List<Struct>` Arrow column, and materializes every `DataFile` into `Vec<Fragment>`.
- **`Scanner::create_plan_impl` (`plan.rs:1401-1475`):**
  - For unfiltered, unordered scans with explicit `limit` (and optional `offset`), uses `O(log N)` prefix-sum routing (`lookup_fragment_by_row_offset`) up to `MAX_RANGE_FAST_PATH_FRAGMENTS = 64`.
  - Otherwise falls back to full `self.dataset.resolve_fragments().await?`.
  - **2D Projection Gap:** Neither path passes field projection to `LsmManifestReader`.
- **`Take` (`lance-table-runtime/src/take.rs:298-367, 508-560`):**
  - `TakeSelection::Indices`: Uses `lsm_row_offsets_to_row_addresses` -> concurrent `lookup_fragment_by_row_offset` (falls back to `resolve_fragments()` only if `visible_rows` is `None`).
  - `TakeSelection::RowIds` / `RowAddresses`: Collects distinct fragment IDs via `RoaringBitmap` and calls `resolve_fragment(fid)` concurrently.
  - **2D Projection Gap:** Still materializes all `DataFile`s for every touched fragment regardless of `projection`.

### 3.3 Writes, Backfills, Deletes, Rewrites & Conflict Resolution
- **Checked Sparse LSM Apply (`lance-table-runtime/src/commit/transaction.rs:1361-1435`, `lance-table/src/transaction/manifest_build.rs`):**
  - `Operation::Append`, `Operation::DataReplacement` (column replacement/backfill), and `Operation::Delete` share the checked sparse path (`Transaction::build_lsm_delta`), resolving ONLY touched `frag_id`s via grouped `reader.lookup_fragments(parent, &ids)` (avoiding full-table hydration) and encoding via `commit/lsm.rs::encode_changes`.
  - Note: `lookup_fragment` / `lookup_fragments` skip L2 base leaf fetches entirely when a newer L0/L1 delta carries a full-image `UpsertFragment` or `RemoveFragment`!
- **Other LSM Transactions (`lance-table-runtime/src/commit/lsm.rs:95-535`):**
  - `Operation::Update`, `Operation::Rewrite`: Resolve only targeted fragment IDs via grouped `lookup_fragments`.
  - `Operation::CreateIndex`: Emits sorted `LsmIdxDeltaAction`s without touching fragment domain.
  - **`Operation::Merge` (add-column / backfill, `commit/lsm.rs:338-382`):** Currently calls `reader.resolve_all_fragments(prev)` to look up existing fragments before emitting `UpsertFragment` actions — full-table metadata hydration on column-addition backfill!
  - `Operation::Project`, `Operation::UpdateConfig`, `Operation::ReserveFragments`: Metadata-only delta commits.
  - `Operation::Overwrite`, `Operation::Restore`: Built via `build_lsm_overwrite_manifest` / `build_lsm_restore_manifest` (preserving `recent_tx_index_ref`).
- **Conflict Resolution (`commit/conflict_resolver/check.rs:134`, `commit/transaction.rs:881`):**
  - Uses `check_txns_with_fragments` + `Footprint::of_with_fragments`, preloading only the fragment IDs touched in the conflict window via `lsm::lookup_fragments`.
- **GC / Cleanup (`lance/src/dataset/cleanup/*`):**
  - `inspection.rs`, `branches.rs`, `managed_blobs.rs`, `file_verdict.rs`, `deletion.rs` collect live `_meta/` objects (`sb`, `sst`, `schema`, `txidx`) and fragments via `LsmManifestReader::collect_reachable_files(&manifest)`.

---

## 4. Existing IO Stats, Budgets & Measurement Harnesses

1. **`IOTracker` & `IoStats` (`rust/lance-io/src/utils/tracking_store.rs`):**
   - Exposed directly on `ObjectStore`: `store.io_stats_snapshot()` and `store.io_stats_incremental()` (`rust/lance-io/src/object_store.rs:2054-2065`).
   - Tracks `read_iops`, `read_bytes`, `write_iops`, `written_bytes`, `num_stages` (disjoint in-flight I/O waves / RTT proxy).
   - Under Cargo feature `test-util`, records every request in `stats.requests: Vec<IoRequestRecord { method, path, range: Option<Range<u64>> }>`.
2. **Object Store Prometheus/Metrics Layer (`rust/lance-io/src/object_store/metrics.rs`):**
   - `MeteredObjectStore` + `MeteringHttpConnector` emit `lance_object_store_requests_total`, `lance_object_store_request_bytes_total`, `lance_object_store_request_duration_seconds`, plus HTTP retry/throttle counters.
3. **Memory / Decode Budgets:**
   - **Note:** `PayloadReadBudget` does **not** exist in this checkout.
   - Instead, `lance-io/src/read_budget.rs` provides `ReadMemoryBudget` / `QueryId` (session-level query read-ahead memory budget).
   - Manifest LSM enforces its own decode & maintenance budgets:
     - `MAX_LEAF_BUFFER_BYTES = 64 MiB` per Arrow IPC leaf (`arrow_leaf.rs:142`).
     - `DEFAULT_SST_CACHE_BYTES = 64 MiB` total `SstCache` budget (`sst.rs:74`).
     - `prefix_budget = 32 MiB` shared `AtomicUsize` across parallel leaf decodes during `PrefixConsolidation` (`writer.rs:1344`, `arrow_leaf.rs:170`).
     - `check_run_budget` (`writer.rs:1147`): 32 partitions / 4 MiB for prefix consolidation, 256 partitions / 64 MiB hard cap.
4. **Existing Opt-In Measurement Harnesses in `rust/lance/tests/`:**
   - **`swarm_measure.rs` (1,271 lines):** Paired Flat vs. Manifest LSM local dataset benchmark harness (`LSM_OUT=<jsonl>`) with `tracking_allocator` heap counts/bytes, `IoStats` path-level attribution (`_meta/`, `_versions/`, `_transactions/`, `.sst`, data ranges, `get_all_calls`, `unattributed_read_bytes`), and multi-wave wide-table update/backfill/scan/maintenance drivers.
   - **`swarm_io.rs` (`field_span_probe`, lines 1–230):** Opt-in (`LSM_SPAN_OUT=<jsonl>`) 1-object field-span experiment already using `ObjectStore::memory()`, `ScanScheduler::open_file_for_ranges`, `IoStats`, and `encode_frag_base_leaf_ipc` across `files in [1, 100, 1000]` and projections `original (0..2)`, `interior (499..501)`, `full (0..1000)`. *(Note: prototype only — does not touch the durable reader, uses fixed 8 aligned fragments, and requires 2 serial RTTs for narrow reads because the span directory lives at the end of the SST.)*
