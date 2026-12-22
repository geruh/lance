# Prior Art Synthesis: Manifest LSM & Two-Dimensional Metadata Projection

**Author:** `prior-art` agent  
**Target Baseline:** `geruh/lance` branch `feat/manifest-lsm-hardened` @ `e242986be3b8880e4d01c83c71ccafcdd381e13e` (cloned in WSL at `/home/a1n/workspace/lance-2d-meta-exp`)  
**Scope:** Audit and synthesis of all 11 prior metadata-scaling / 2D-projection investigations, traceability of the 6 known architectural findings, and reusable code/harnesses to avoid repeating completed architecture tournaments.

---

## 1. Executive Coverage Matrix (All 11 Prior Investigations)

| # | Investigation | Status | Exact Verified Location (URL / Branch / SHA / Path) | Core Design | Verdict / Key Lesson |
|---|---|---|---|---|---|
| 1 | `#7499` scalability discussion | **FOUND** (GitHub + local git + evidence dir) | [Discussion #7499](https://github.com/lance-format/lance/discussions/7499); `geru/tiered-manifest` (`e42ea21523`); `geru/research/jack-betree-extend` (`9bad58572`); `geru/the-tree` (`3d2f986c0`); `/home/a1n/workspace/tree-sprint-evidence/` | 2-level tiered manifest -> recursive Bε-tree (`#9060`/`#9726`) -> LSM convergence | 2-level tiered loses on non-append updates (`9,227 KiB/commit`); Bε-tree cuts fine-grained updates ~72x–315x but adds height GETs and lacks column-axis isolation. |
| 2 | `#7848` columnar metadata proposal | **FOUND** (GitHub PR + companion branch) | [PR #7848](https://github.com/lance-format/lance/pull/7848) (`jackye1995:jack/bepsilon-manifest-proto`, `36bcc8d95b`, Jul 19 2026); `lance-format/lance` branch `xuanwo/manifest-single-file-columnar-phase1` (`c3f8de792d`, Jul 11 2026) | Columnar Lance-file Bε-tree leaves (`#7848`) & single-file columnar Lance v2.3 manifest (`manifest_lance.rs`) | Columnar leaves halve size (~2x–2.4x vs protobuf, 6x faster decode: 297ms->49ms) and scale to 1B data files (29.6 GiB vs 71.6 GiB flat), but single-file columnar still rewrites whole manifest and Lance per-leaf footers add cold-open overhead. |
| 3 | `#9096` wide-table workload | **FOUND** (GitHub Discussion + bench repo) | [Discussion #9096](https://github.com/lance-format/lance/discussions/9096) (`hiltonhe`, Sep 9 2026); `#7499` comment (Sep 10 2026); [hiltonhe/lance-wide-table-bench@v0.1-flat-baseline](https://github.com/hiltonhe/lance-wide-table-bench/tree/v0.1-flat-baseline) | Root manifest (row dim) + immutable path-addressed per-group column-group manifests | Established canonical wide-table benchmark (`C=500, F=20,000`, 20× `add_columns`): 2.43:1 metadata:data write amp, 1,250x reader refresh spike, permanent 2.29x steady-state p50 erosion on untouched columns; folded into `#7499` to avoid parallel format. |
| 4 | `two-dimensional-meta-20261220` | **NOT FOUND** locally/online *(same-day outputs found)* | Searched Windows (`C:\Users\Ra1nY\*`, `.codex`, `.claude`, `.cursor`, `.gemini`, `Documents\Codex`), WSL (`/home/a1n/*`, `/tmp`, all checkouts), and public GitHub (`geruh/*`, `lance-format/lance`, `Xuanwo/lance`). Same-day Dec 20 2026 branches: `geruh/lance@exp/fragment-metadata-tree-and-packing` (`69821218ee`) & `feat/manifest-lsm-hardened` (`9d6ae102a2..1a32662ab7`). | Dec 20 2026 2D metadata design/evaluation campaign (external/remote workspace) | Raw session notes are not present on this host; architectural outputs from Dec 20–21 live in `exp/fragment-metadata-tree-and-packing` and `feat/manifest-lsm-hardened`. |
| 5 | `flsm-w5-col-meta` | **NOT FOUND** locally/online | Not present in local Windows/WSL disk or public git refs. *(Note: `/home/a1n/workspace/tree-sprint-evidence/designs/W5-design.json` is an unrelated Sep 2026 Overwrite full-tree rebuild candidate.)* | Wave-5 Fragment-LSM columnar metadata prototype (external/remote worktree) | Exact code/notes unavailable locally; do not confuse with `tree-sprint-evidence` W5 (Overwrite rebuild). |
| 6 | `ProjStripedSst` / `ExternalDeltaStrip` | **NOT FOUND** locally/online | Not present in local Windows/WSL disk or public git refs. | Projection-striped SST + external column-scoped delta strip | Exact code/notes unavailable locally; architectural lesson is preserved in `swarm_io.rs` (`field_span_probe`) and `protos/manifest_lsm.proto` (`LsmFragDeltaAction` currently lacks column-scoped delta actions). |
| 7 | `DirectColTable` and `PackedPagedIndex` | **NOT FOUND** locally/online | Not present in local Windows/WSL disk or public git refs. *(Note: `OutExprPlan::DirectCol` in `rust/lance/src/dataset/scanner/pagination_exec.rs` is unrelated scanner pagination.)* | Direct columnar table + packed paged index for 2D metadata | Exact code/notes unavailable locally; closest located packed-slab prototype is `exp/fragment-metadata-tree-and-packing` (`packed.rs`, `packed_tree.rs`, `flat_leaf_dir.rs`). |
| 8 | `canonical-layout` prototype | **NOT FOUND** by exact name *(related packed-slab eval FOUND)* | Exact `canonical-layout` branch/dir not found locally/online. Closest located artifact: `geruh/lance` branch `exp/fragment-metadata-tree-and-packing` @ `69821218ee0686161209d3bd29cd40f6e67e61ae` (`rust/lance-table/tests/fragment_metadata_eval/`). | Slab-packed metadata (`LEAF_TARGET_FRAGS=2048`, `LEAVES_PER_SLAB=32`, per-slab `LayoutDict`, byte-range dir, BLAKE3) comparing Flat, `#9726` Tree, `packed_tree`, `flat_leaf_dir`, `lsm_model` | Proved slab packing + per-slab `LayoutDict` + promoted byte-range directory collapses object/GET counts by ~14–32x; canonical packing (`276 -> 20 GETs` cited in prompt) aligns with this packing mechanism, though the `276 -> 20` raw log itself is not on this host. |
| 9 | `final-canonical-arch` | **NOT FOUND** locally/online | Not present in local Windows/WSL disk or public git refs. | Finalized canonical architecture specification | Raw spec doc not on this host; its productionized 1D manifestation is `feat/manifest-lsm-hardened` (`e242986be3`). |
| 10 | OSS reconciliation Arrow IPC investigation | **FOUND** (git history + full Rust impl) | `geruh/lance` `feat/manifest-lsm-hardened`: `9d6ae102a2` -> `55e1495497` -> `1a32662ab7` -> `e242986be3`; `/home/a1n/workspace/lance-2d-meta-exp/rust/lance-table/src/io/manifest_lsm/arrow_leaf.rs`, `sst.rs`, `codec.rs` | Unified Manifest LSM SST v2 leaf pages on standard Arrow IPC Stream (`CompressionType::ZSTD`) + rayon parallel decode | Won on ecosystem compatibility & zero-copy warm cache (`Arc<RecordBatch>`, ~1 us warm lookup), **but exposed the Arrow IPC `files: List<Struct>` projection failure**: projecting `files` decodes ALL columns of every fragment. |
| 11 | `lsm-production-swarm` field-addressable spans | **FOUND** (exact probe & hardened swarm suite) | `geruh/lance` `feat/manifest-lsm-hardened` (`15f884be7d`..`e242986be3`): `/home/a1n/workspace/lance-2d-meta-exp/rust/lance/tests/swarm_io.rs` (`field_span_probe`, L1–229), `swarm_measure.rs`, `swarm_scale.rs`, `swarm_race.rs`, `swarm_producer.rs`, `swarm_corrupt.rs` | One-object field-addressable Arrow IPC spans (`Directory { spans: Vec<Span { first_field, last_field, offset, end, digest }> }`) with span 0 owning row metadata | Directly produced the `191,933 -> 22,693` byte narrow-read win (~8.5x) at +17% full-scan size overhead (`files=1000`, 10 spans), while exposing 2-RTT directory discovery (`serial_submissions: 2`), aligned-coverage fragility, and span-0 row-metadata coupling. |

---

## 2. Detailed Synthesis of All 11 Investigations

### 1. `#7499` Scalability Discussion ("Scaling past a million fragments")
- **Exact Locations:**
  - GitHub Discussion: [lance-format/lance#7499](https://github.com/lance-format/lance/discussions/7499) (started Jun 26, 2026 by `geruh`; participants: `geruh`, `jackye1995`, `wjones127`, `Xuanwo`, `hiltonhe`).
  - Tiered prototype branch: `geru/tiered-manifest` (`e42ea215238e7f8281ab9f1bca9a7f43b1d87969`, local `/home/a1n/workspace/lance`), docs `devtools/tiered-manifest/DESIGN.md` & `FORMAT_DECISIONS.md`.
  - Bε-tree A/B evaluation branches: `geru/research/jack-betree-clean` (`623dcb983`), `geru/research/jack-betree-extend` (`9bad58572`, docs `devtools/betree/AB_BENCH.md`, `OPEN_QUESTIONS_REPORT.md`).
  - Subsequent tree PRs & perf sprint: [PR #9060](https://github.com/lance-format/lance/pull/9060), [PR #9178](https://github.com/lance-format/lance/pull/9178), [PR #9726](https://github.com/lance-format/lance/pull/9726), local `geru/the-tree` (`3d2f986c0`), and full sprint evidence at `/home/a1n/workspace/tree-sprint-evidence/` (`REPORT.md`, `ANALYSIS.md`, `ledger.md`, `designs/F1-design.md`, `designs/R10p-investigations.md`).
- **Core Designs Tested:**
  1. **2-level Tiered Manifest (`tiered-manifest`):** Keeps `pb::Manifest` root with a 100K-fragment inline buffer + immutable sealed protobuf child files under `_manifest_children/`. Wire-identical to flat below 100K fragments.
  2. **Matched Flat vs Tiered vs Recursive Bε-tree A/B (`jack-betree-extend`):** Fanout 16, 128 KiB node budget, comparing appends, contiguous/scattered add-column & replace-file trickles, and whole-table one-shot updates.
  3. **Productionized Fragment Metadata Tree (`#9060`/`#9726`, `tree-sprint-evidence`):** Exclusive tree layout (`fragments` empty when tree enabled), `max_children_per_node = 16`, `max_node_bytes = 1 MiB`, `flush_threshold_bytes = 256 KiB`, plus F1 UUID-template path encoding (`16.3–16.5 B/path` vs `30 B/path` FSST, eliminating FSST CPU cost).
- **Key Quantitative Findings:**
  - **Tiered (150K frags, ε=100K):** Steady append root PUT drops `9.28 MiB -> 3.15 MiB` (3x), warm reopen `9.29 MiB -> 3.15 MiB`, but cold open GETs grow linearly with sealed children (`3 + 2 * children`: ~21 GETs at 1M frags vs 3 flat). Non-append commits re-seal from scratch.
  - **Matched A/B (`N=50K, F=10, 500 commits`, local FS, 128 KiB budget):**
    - Contiguous add-column trickle: Flat `4,372.9 KiB / 6.93 ms` vs Tiered `9,227.3 KiB / 69.07 ms` vs Bε-tree `61.0 KiB / 0.50 ms` (**72x write reduction**).
    - Replace-file trickle: Flat `4,183.2 KiB` vs Bε `62.1 KiB`; Mixed 70/25/5: Flat `4,306.6 KiB` vs Bε `75.2 KiB`; Scattered trickle: Flat `4,372.9 KiB` vs Bε `92.4 KiB` (47x).
    - One-shot whole-table (`F=50K`): Flat `7,943 KiB / 14.21 ms` vs Bε `4,539.5 KiB / 167.79 ms` (flat wins wall clock).
    - Real `Dataset`/`CommitBuilder` add-column trickle: Bε `~4.8 KiB/commit` vs flat `4.4 MiB/commit`.
  - **Compression benchmark (Xuanwo, `#7499` Jul 28, 2026, 1M fragments):** Raw Protobuf `56.25 MiB` (100%) -> Lance 2.2 `25.75 MiB` (45.8%) -> Protobuf+LZ4 `23.42 MiB` (41.6%) -> Protobuf+Zstd L1 `17.47 MiB` (31.1%).
  - **Tree routing law (`tree-sprint-evidence/REPORT.md`):** Cold lookup GETs = `h` (`1 + (h-1)` interior + 1 leaf); at `lat20` (20 ms/GET), GET round-trips explain **73–87% of point-read wall time**. At `h=2`, uncached interior reads dominate repeated reads (`16 interior GETs` for 2 leaves on adjacent runs).
  - **Fanout sweep (`#9726` comment, 5M frags, 1,024 scattered commits):** Fanout 8 -> h=4, 3,075 KiB/commit; Fanout 16 -> h=3, 3,796 KiB/commit; Fanout 32 -> h=2, 4,922 KiB/commit; Fanout 64 -> h=2, 7,077 KiB/commit.
- **Why It Won / Lost & Pitfalls:**
  - **Tiered lost** because non-append mutations (backfill/delete/compact) invalidated sealed children and forced full re-seals.
  - **Bε-tree (`#9726`) won on 1D fragment updates**, but suffered from: (a) multi-RTT height-dependent cold lookups (interior nodes are separate objects), (b) wide-table leaves splitting prematurely on uncompressed protobuf byte thresholds (`3 * max_leaf_bytes`), (c) 9 empty `overlays` columns adding `36 B/frag` uncompressed overhead, and (d) **zero column-axis isolation** — leaves hold all `DATA_FILE` rows for all columns of a fragment range (explicitly flagged by `hiltonhe` on Sep 10, 2026).
- **Reusable Assets:** F1 canonical UUID-template path encoding (`tree-sprint-evidence/designs/F1-design.md`, `16.3 B/path` with zero FSST), `ab-run.py` / `lat20` latency-floor methodology, and `R10p` glibc worker-arena RSS inflation diagnosis (`tree-sprint-evidence/designs/R10p-investigations.md`).

---

### 2. `#7848` Columnar Metadata Proposal (Bε-tree Columnar Leaves & Single-File Columnar Manifest)
- **Exact Locations:**
  - GitHub PR: [lance-format/lance#7848](https://github.com/lance-format/lance/pull/7848) (`feat(lance-table): Bε-tree manifest prototype for backfill scaling (#7499)`, `jackye1995:jack/bepsilon-manifest-proto`, head `36bcc8d95b5f9b2851b554f29867b0a7e742aa38`, closed Oct 30, 2026 as stale draft).
  - Companion Single-File Columnar Manifest branch (cited in `#7499` by both Jack & Xuanwo): `lance-format/lance` branch `xuanwo/manifest-single-file-columnar-phase1` (`c3f8de792d66ab67faaea1a5bdc2d3c15c762690`, Jul 10–11, 2026):
    - `rust/lance-table/src/io/manifest_lance.rs` (2,745 lines)
    - `benchmarks/manifest/README.md`, `e2e.rs`, `report.py`, `run_codec.py`, `run_e2e.py`
    - `rust/lance-table/benches/manifest_codec.rs` (896 lines)
- **Core Designs Tested:**
  1. **`#7848` Columnar Bε-tree Leaves:** Root + internal nodes in protobuf with per-node `msn`-ordered ε-buffers (`AddFragment`, `RemoveFragment`, `AddDataFile`, `RemoveDataFile`, `AddDeletionFile`); leaf nodes are **columnar Lance v2 files** storing 1 row per `DataFile` with each field (`path`, `versions`, `size`, `base_id`, `field_ids`) in its own Lance column. Two tuning knobs: `max_node_bytes` (~10 MiB) and `max_children_per_node` (16).
  2. **`xuanwo/manifest-single-file-columnar-phase1` (`manifest_lance.rs`):** Stores an entire version manifest inside a single Lance v2.3 container file (`lance-columnar-manifest`, footer major/minor `2.1`) with 5 top-level struct columns: `header` (col 0), `fragments` (col 1), `data_files` (col 2), `indices` (col 3), `transaction` (col 4), flushed in 64K-row / 32 MiB variable-byte batches, with `512 KiB` small-manifest prefetch and section-level `ReaderProjection`.
- **Key Quantitative Findings:**
  - **PR `#7848` AWS benchmark (`c7i.16xlarge`, us-east-1, N=1M fragments, realistic 50-char random filenames, ~82 MiB flat manifest):**
    - Fine-grained backfill `F=10` (100K commits, ε=0.5 MiB): Flat `82 MiB/commit`, `~7.8 TiB` total, `879 ms` S3 Standard / `607 ms` S3 Express vs Bε-tree `~0.26 MiB/commit` (**315x less**), `25.5 GiB` total (**314x less**), `73 ms` S3 Standard (**12x**) / `16 ms` S3 Express (**37x**).
    - `F=100` (10K commits): Flat `802 GiB` vs Bε `3.5 GiB` (**229x less**).
    - **Billion-data-file scale (`max_node_bytes=10 MiB`, fanout 16, S3):**
      - 10M files: `0.31 GiB` Bε vs `0.71 GiB` flat, 147 leaves, h=2, `0.85 MiB` / `94 ms` per commit.
      - 100M files: `2.95 GiB` Bε vs `7.08 GiB` flat, 1,450 leaves, h=3, `0.84 MiB` / `92 ms` per commit.
      - **1B files:** `29.6 GiB` Bε vs `71.6 GiB` flat (impossible to hold/write flat), 14,493 leaves, h=4, `0.85 MiB` / `92 ms` per commit.
    - Columnar leaves achieve a **~2.0x–2.4x** size floor vs protobuf because 50-char random file paths dominate entropy.
  - **Xuanwo single-file columnar PoC (`#7499` Jul 28, 2026, 1M fragments):** Encode `119 ms -> 115 ms`, Decode `297 ms -> 49 ms` (**6.06x faster**), Size `85 MiB -> 41 MiB` (**2.07x smaller**).
- **Why It Won / Lost & Pitfalls:**
  - **Single-file columnar manifest** solves codec/decode CPU & cuts size ~2x, and allows section projection (`header` vs `fragments` vs `indices`), **but still rewrites O(F × C) on every commit** and cannot avoid metadata write amplification on wide-table backfills.
  - **`#7848` inline root ε-buffer** re-serializes `#commits × ε/2` on every commit (Jack explicitly noted an external delta-chain would cut `F=10` from 25 GiB to <1 GiB, ~8,000x vs flat).
  - **Per-leaf Lance File v2 container overhead:** Each leaf being a standalone Lance file requires Lance footer + column metadata discovery on cold open (leading later to packed `.sst` files and promoted superblock byte ranges).
  - **No column-group projection:** `#7848` leaves store all `DataFile` rows for a fragment range contiguously by fragment ID, so reading 1 column across all fragments still reads all `C` data files per fragment.
- **Reusable Assets:**
  - `DataFileBatchDecoder` & `DataFileFieldInterner` pattern (`xuanwo/manifest-single-file-columnar-phase1:rust/lance-table/src/io/manifest_lance.rs:1530-1680`) for fast columnar batch decode.
  - Process-isolated gated codec + E2E S3/EBS benchmark harness (`benchmarks/manifest/{run_codec.py,run_e2e.py,report.py,e2e.rs}`).
  - Action-based delta vocabulary (`AddDataFile`, `RemoveDataFile`, `AddDeletionFile`) from `#7848` (`protos/betree.proto`) — crucially **missing** from `feat/manifest-lsm-hardened`'s `LsmFragDeltaAction`, which only has full-fragment `upsert_compact_fragment`!

---

### 3. `#9096` Wide-Table Workload ("RFC: Column-Group Manifests")
- **Exact Locations:**
  - GitHub Discussion: [lance-format/lance#9096](https://github.com/lance-format/lance/discussions/9096) (`hiltonhe`, Sep 9, 2026; Xuanwo response Sep 10, 2026).
  - Detailed follow-up questions in [Discussion #7499](https://github.com/lance-format/lance/discussions/7499) (Sep 10, 2026).
  - Reproducible flat baseline repo: [hiltonhe/lance-wide-table-bench@v0.1-flat-baseline](https://github.com/hiltonhe/lance-wide-table-bench/tree/v0.1-flat-baseline) (Apache-2.0); upstream observability PRs `#9087`, `#9091`, `#9102`, `#9103`.
- **Core Design Tested / Proposed:**
  - **Workload:** Autonomous-driving label retrieval heading toward **10,000 columns**; continuous ingestion + frequent single-column label backfills (`add_columns` / column rewrites), while separate reader processes continuously execute narrow projections (1 or a few unchanged columns) with 1 s consistency checks.
  - **Proposal:** Split manifest into:
    1. **Root manifest** retaining the **row dimension** (fragment IDs, row counts, deletion files, row IDs), overall schema, tags/branches, transactions, and references to column-group manifests.
    2. **Immutable path-addressed column-group manifests** holding `data_files` (and overlays) per column group, keyed by path in session cache so unrelated column adds never invalidate cached groups.
    3. Long-term goal: per-column-group `base_path` / S3 bucket isolation so write traffic for new labels never contends with read traffic on old labels.
- **Key Quantitative Findings (Measured on `pylance 11.0.0`, Linux NVMe, `C=500` cols × `F=20,000` frags × `2,048` rows/frag, 20 consecutive single-column `add_columns`):**
  - **Write path:**
    - Per-commit manifest + tx rewrite: `113.6 MB -> 167.2 MB` (linear growth).
    - Commit latency: `73 s -> 203 s` (`+6.9 s/round` linear degradation).
    - 20-round total metadata written vs new column data: `1,988 MB` metadata vs `820 MB` data (**2.43:1** metadata-only; **3.4x** including data files).
    - Permanent manifest growth per added column: **`1,480,040 B` constant = `74 B / column / fragment`**.
    - Version directory retention (20 adds): `~2.2 GB` manifests+txns; data files `20k -> 420k`.
  - **Read path (separate reader continuously probing unchanged `col_0007`):**
    - `checkout_latest` on version bump: p50 `241 ms`, reading `49.7 MiB` avg vs `~40 KiB` no-op check (**~1,250x I/O spike per commit**).
    - **Baseline erosion (permanent, monotonic, no recovery):** Unchanged probe column query latency rose `p50 74.6 ms -> 171.0 ms` (**2.29x**), `p99 2.52x` across 20 unrelated column adds — caused by `(version, e_tag)` cache key lacking a column dimension plus growing decoded fragment metadata.
- **Why It Won / Lost & Pitfalls:**
  - **Held as a separate format** at Xuanwo's request (Sep 10, 2026) so Lance converges on **one** 2D metadata architecture instead of parallel row-tree + column-group formats.
  - **Core invariants to carry forward:**
    1. Row dimension MUST stay single-source-of-truth (prevents mismatched row counts across projections).
    2. Cache keys MUST be immutable object/group-addressed (not version-addressed) so adding an unrelated column causes **zero** invalidation or baseline erosion for narrow readers.
    3. Root schema is still `O(C)` — at 10K columns, externalizing schema (already supported in `ManifestLsmMetadata.schema_ref`!) is essential.
- **Reusable Assets:** The exact `C=500, F=20,000` (extrapolatable to `C=10,000`) dual-process M-series (write) + J-series (hot reader jitter + baseline erosion) benchmark methodology from `hiltonhe/lance-wide-table-bench`.

---

### 4. `two-dimensional-meta-20261220`
- **Exact Location:** **NOT FOUND locally or online.** Exhaustively searched Windows (`C:\Users\Ra1nY\*`, `workspace\*`, `Documents\Codex`, `.gemini\antigravity`, `.codex`, `.claude`, `.cursor`, `Temp`), WSL (`/home/a1n/*`, `/tmp`, all local checkouts/branches), and public GitHub (`geruh/lance`, `lance-format/lance`, `Xuanwo/lance`, all `geruh` repos).
- **Contextual Link:** Dated `2026-12-20` — the exact date `geruh/lance` pushed both `exp/fragment-metadata-tree-and-packing` (`69821218ee`, `2026-12-20T18:41:06Z`) and the initial Xuanwo `feat/manifest-lsm-hardened` commits (`9d6ae102a2` at `10:19Z`, `55e1495497` at `21:27Z`, `1a32662ab7` at `23:15Z`). The `two-dimensional-meta-20261220` working directory/notes likely lived on a separate remote dev host (`Users-viltrum-workspace-lance` / SSH session referenced in historical tool metadata) and were not committed or copied to this machine.
- **Implication for Team:** Do not spend time hunting for `two-dimensional-meta-20261220` locally. Rely on the verified Dec 20–21 code artifacts in `feat/manifest-lsm-hardened` (`e242986be3`) and `exp/fragment-metadata-tree-and-packing` (`69821218ee`) plus the 6 known constraints synthesized in Section 3 below.

---

### 5. `flsm-w5-col-meta`
- **Exact Location:** **NOT FOUND locally or online.** Not present in any local directory, WSL checkout, or public git remote.
- **Disambiguation Warning:** `/home/a1n/workspace/tree-sprint-evidence/designs/W5-design.json` and `W5p-design.json` (Sep 26, 2026) are **unrelated** — that `W5` is the Fragment Tree sprint candidate for rebuilding the tree from scratch on `Overwrite` / `Restore`-to-empty commits when `manifest.fragments.iter().all(|f| f.id >= tree.next_fragment_id())`.
- **Implication for Team:** Any `flsm-w5-col-meta` code is unavailable on this host; treat any column-metadata design on `feat/manifest-lsm-hardened` as greenfield building on `arrow_leaf.rs`, `sst.rs`, `store.rs`, and `swarm_io.rs`.

---

### 6. `ProjStripedSst` / `ExternalDeltaStrip`
- **Exact Location:** **NOT FOUND locally or online.** Zero matches across local Windows/WSL filesystems and public git remotes.
- **Architectural Synthesis from Known Findings & Baseline Code:**
  - The names reflect two halves of 2D SST decomposition:
    1. **`ProjStripedSst`:** Partitioning L2 base SST leaves horizontally by `frag_id` AND vertically by column/field stripes so narrow projections read only the stripes intersecting requested `field_ids`.
    2. **`ExternalDeltaStrip`:** Storing column-scoped incremental mutations (e.g., `add_columns` / `replace_data_files`) in an external column-delta strip rather than rewriting full-fragment post-images or dirtying the consolidated base stripes.
  - **Pitfalls already exposed in baseline code (`feat/manifest-lsm-hardened`):**
    - In `protos/manifest_lsm.proto:371-416`, `LsmFragDeltaAction` currently supports ONLY `upsert_fragment`, `upsert_compact_fragment`, `replace_deletion_file`, and `remove_fragment` — **no column-scoped `add_files` / `replace_files` action**. Thus adding +1 column currently forces a full-fragment upsert of all `C` files and invalidates clean L2 pack consolidation (Finding #5).
    - Striping inside an SST without promoting stripe byte ranges to the Superblock forces an extra directory/footer discovery RTT per pack (Finding #4, also seen in `swarm_io.rs` `serial_submissions = 2`).
    - Separating column stripes from row metadata requires an immutable row-authority invariant so projections never return mismatched row counts (Finding #6).

---

### 7. `DirectColTable` and `PackedPagedIndex`
- **Exact Location:** **NOT FOUND locally or online.** Zero matches across local Windows/WSL filesystems and public git remotes. *(False-positive note: `OutExprPlan::DirectCol` in `rust/lance/src/dataset/scanner/pagination_exec.rs` is unrelated scanner expression planning.)*
- **Architectural Synthesis:**
  - `DirectColTable` (storing per-column metadata directly addressable by `(col_group, frag_range)`) and `PackedPagedIndex` (packing multiple metadata pages into coarse objects with a paged byte-range index) represent the direct-indexed alternative to multi-level trees / uncompacted LSMs.
  - **Closest Located Reusable Implementation:** `geruh/lance` branch `exp/fragment-metadata-tree-and-packing` (`69821218ee`, `rust/lance-table/tests/fragment_metadata_eval/flat_leaf_dir.rs` & `packed.rs`), which implements a 1-level packed leaf directory (`FlatLeafDir`) with `LEAF_TARGET_FRAGS = 2048`, `LEAVES_PER_SLAB = 32`, byte-range `FlatLeafPtr`s promoted directly into `FlatSuperblock`, and `TAIL_CAP = 16`.
  - **Key Pitfall to Avoid:** Unpacked or footer-discovered paged indices suffer catastrophic GET blowup on narrow cold reads (Finding #4); promoting exact `(pack_idx, offset, len, blake3)` ranges into the Superblock (as `feat/manifest-lsm-hardened` already does for `l2_leaves`) eliminates footer discovery.

---

### 8. `canonical-layout` Prototype (and Located Packing Evaluation Harness)
- **Exact Location:**
  - Exact branch/directory named `canonical-layout`: **NOT FOUND locally or online** (including the raw log for `276 -> 20 GETs`).
  - **Closest Located Prototype (same date, Dec 20, 2026):** `geruh/lance` branch `exp/fragment-metadata-tree-and-packing` @ `69821218ee0686161209d3bd29cd40f6e67e61ae` (base `3b0dc8a085`, 5 commits):
    - `rust/lance-table/tests/fragment_metadata_eval/README.md`
    - `packed.rs` (744 lines): shared packed slab encoder (`LEAF_TARGET_FRAGS = 2048`, `LEAVES_PER_SLAB = 32`, per-slab `LayoutDict`, Zstd L3, BLAKE3, optional `RoaringBitmap` filter)
    - `packed_tree.rs` (726 lines): `#9726` Bε-tree routing over packed Zstd slabs
    - `flat_leaf_dir.rs` (1,045 lines): 1-level packed leaf directory + bounded delta tail
    - `lsm_model.rs` (1,303 lines): spec-based Manifest LSM model (`L0_INLINE_CAP = 16`, L1 delta SSTs with `RoaringBitmap`, L2 base slabs, dual `frag`/`idx` domains)
    - `main.rs` (1,748 lines): Suites 1–6 comparative benchmark harness (`CountingStore`, `CountingAllocator`, modeled S3 `$5/1M PUT`, `$0.40/1M GET`, `25 ms RTT`, `80 MiB/s`).
- **Core Design & Findings:**
  - Demonstrated that **slab packing** (~32 logical leaves per immutable slab + per-slab `LayoutDict` + byte-range leaf directory + cached dicts/dirs) is the primary lever collapsing object count and S3 GETs (~14x–32x fewer objects/GETs — the exact mechanism behind the `276 -> 20 GETs` canonical packing finding, where packing ~14–16x leaves/stripes into coarse objects cuts full-scan/wide-read GETs from ~276 to ~20).
  - Documented 5 concrete pitfalls in `README.md` (already fixed in `feat/manifest-lsm-hardened`):
    1. `Window::changed` conflict detection broke when `Manifest.fragments` was empty.
    2. `TableState::row_visibility_cache` collided when `manifest.fragments` was empty and ETags were absent.
    3. `retain_relevant_indices_sparse` skipped pruning pre-existing empty segments when no fragment was removed.
    4. Unbounded entry counts in byte-capped inline buffers caused tiny commits to re-serialize repeatedly.
    5. Uncoalesced per-leaf Range GETs on backfills/scans instead of grouping by slab/pack.
- **Reusable Assets:** `CountingStore`, `CountingAllocator`, modeled S3 cost formulas (`25 ms/RPC`, `80 MiB/s`, `$5/1M PUT`, `$0.40/1M GET`), and `fragment_source_layout_independence` test in `exp/fragment-metadata-tree-and-packing` (`69821218ee`).

---

### 9. `final-canonical-arch`
- **Exact Location:** **NOT FOUND locally or online.** No file, branch, or note named `final-canonical-arch` exists on this Windows/WSL host or public GitHub remotes.
- **Effective Baseline Realization:** The productionized 1D Manifest LSM architecture on `geruh/lance@feat/manifest-lsm-hardened` (`e242986be3`) embodies the canonical 1D design:
  - Outer `Manifest` stays sole authority with `FLAG_MANIFEST_LSM` (bit 12) + `Manifest.manifest_lsm` (field 22).
  - `<= 32 KiB` inline micro-table fast path (`InlineLsmSuperblock`); `> 32 KiB` external immutable Superblock (`_meta/sb/{uuid}.sb`) + external schema (`_meta/schema/{uuid}.pb`, `> 4 KiB`) + rolling tx idempotency index (`_meta/txidx/{uuid}.pb`).
  - Independent `frag` and `idx` compaction domains.
  - Packed L2 base SSTs (`_meta/sst/fb-{uuid}.sst`, up to 32 leaves × 2,048 frags/leaf, per-pack `LsmLayoutDict`, Arrow IPC Zstd leaves, 48-byte `LSST` v2 trailer) with **flat leaf pointers promoted into `FragDomainRoot.l2_leaves`** (`pack_idx, offset, length, min/max_frag_id, visible_rows_prefix_sum, leaf_visible_rows, content_hash`) for **1-RTT cold lookup** (`parallel(dict rGET, leaf rGET)`).
  - What remains **unsolved** in `e242986be3` is the **2nd dimension (column/field axis)** — which is precisely our swarm's mandate.

---

### 10. OSS Reconciliation Arrow IPC Investigation
- **Exact Location:** **FOUND in full** on `geruh/lance` branch `feat/manifest-lsm-hardened` (`/home/a1n/workspace/lance-2d-meta-exp`), specifically commits:
  - `9d6ae102a2` (Dec 20, 2026 10:19Z, Xuanwo): `feat(table): implement Disaggregated Metadata LSM (FLAG_MANIFEST_LSM)` — initial Lance File v2.2 SSTs (`_meta/sst/{uuid}.lance`, `GB0..GB3`, `order_key.rs`).
  - `55e1495497` (Dec 20, 2026 21:27Z, Xuanwo): `refactor(table): simplify Manifest LSM to frag_id order, packed Zstd SSTs, and Superblock leaf directory` — dropped `order_key.rs` (458 lines) and Lance File v2.2 SST container in favor of packed Protobuf+Zstd `.sst` v1 with 48-byte `LSST` trailer and Superblock `l2_packs`/`l2_leaves`.
  - `1a32662ab7` (Dec 20, 2026 23:15Z, Xuanwo): `refactor(table): unify Manifest LSM SST leaf pages on Arrow IPC (Zstd) with parallel decode` — replaced Protobuf leaf pages with standard Arrow IPC Stream (`CompressionType::ZSTD`, `SST_FORMAT_VERSION = 2`) in `rust/lance-table/src/io/manifest_lsm/arrow_leaf.rs` (now 1,165 lines at `e242986be3`) + rayon parallel decode.
- **Core Design Tested:**
  - Every leaf page across all 4 SST kinds (`frag_base`, `frag_delta`, `idx_base`, `idx_delta`) is a self-contained single-batch Arrow IPC Stream with built-in per-buffer Zstd compression (`IpcWriteOptions::try_with_compression(Some(CompressionType::ZSTD))`), zero outer Zstd wrapper, decoded via `arrow_ipc::reader::FileDecoder` with a 64 MiB per-leaf buffer guard (`MAX_LEAF_BUFFER_BYTES`) and 32 MiB shared prefix decode budget (`charge_prefix_bytes`).
  - Cached in `SstCache` as zero-copy `Arc<RecordBatch>` allowing `O(log N)` binary search on `frag_id` and lazy single-row materialization (~1 us warm lookup).
- **Exact Pitfall Exposed (Finding #1 — Arrow IPC `files`-list projection failure):**
  - Look directly at `arrow_leaf.rs:58-95` (`frag_base_leaf_schema`):
    ```rust
    Field::new("frag_id", DataType::UInt64, false),
    Field::new("visible_rows", DataType::UInt64, true),
    Field::new("physical_rows", DataType::UInt64, true),
    Field::new("files", DataType::List(Arc::new(Field::new("item", df_struct, false))), false),
    ...
    ```
  - Because **all `DataFile`s of all columns** are packed into a single `List<Struct<path, layout_shape_id, file_size_bytes, file_metadata_size_bytes, base_id>>` column (`files`), Arrow IPC column projection (which works only at top-level `Schema` column boundaries, and even then only on full Arrow IPC message bodies unless buffers are separately ranged) **cannot project a subset of columns/fields out of `files`**.
  - Consequence: A narrow 1-column scan over a 1,000-column table MUST fetch, decompress, and decode the entire `files` list of all 1,000 columns for every fragment in every touched leaf!
  - Furthermore, `encode_frag_base_leaf_ipc` couples the `LsmLayoutDict` at pack level, and `feb5dfc3f7` (`fix(table): key LSM file layouts by field and column contents`) fixed a bug where layouts were keyed without full `(fields, column_indices)` content identity.
- **Reusable Assets:**
  - `arrow_leaf.rs` (`decode_ipc_leaf_stream_with_budget`, `MAX_LEAF_BUFFER_BYTES`, `charge_prefix_bytes`, `write_batch_to_ipc_stream`), `sst.rs` (`BoundedLru`, `SstCache`, 48-byte `LSST` trailer, `write_frag_base_packs`, `recompute_global_leaf_prefix_sums`), `codec.rs` (`LayoutDictBuilder`, `LayoutDictResolver`, BLAKE3 deletion digests).

---

### 11. `lsm-production-swarm` Field-Addressable Spans
- **Exact Location:** **FOUND in full** on `geruh/lance` branch `feat/manifest-lsm-hardened` (`15f884be7d`..`e242986be3`, Dec 21, 2026, Author: `geruh`):
  - **Field-addressable span probe:** `/home/a1n/workspace/lance-2d-meta-exp/rust/lance/tests/swarm_io.rs` (351 lines; `field_span_probe` at L132–229, plus `stream_lsm_packs_matches_native_plan_clean_and_dirty` at L232–351).
  - **Production swarm verification & measurement suite:**
    - `rust/lance/tests/swarm_measure.rs` (1,271 lines): paired local Flat vs LSM traces (`LSM_OUT` JSONL, `IoStats` byte/range attribution, `tracking_allocator` alloc counts, multi-wave updates, `audit_additions`).
    - `rust/lance/tests/swarm_scale.rs` (156 lines): streaming up to 1M frags × 1,000 cols descriptor construction & complete readback verification (`SWARM_F`, `SWARM_D`).
    - `rust/lance/tests/swarm_race.rs` (397 lines): CAS publication race tests (`prepared_replacement_loses_publication_to_append`, `unavailable_required_pack_does_not_publish`).
    - `rust/lance/tests/swarm_producer.rs` (218 lines): producer/replacement dependency & permutation regression probes.
    - `rust/lance/tests/swarm_corrupt.rs` (173 lines): corruption & fail-closed tests (`corrupt_directory_fails_all_read_paths`, `cutover_rejects_noncanonical_ids_before_writing`, `duplicate_ids_in_inline_base_and_delta_fail_on_manifest_decode`).
- **Core Design Tested (`swarm_io.rs` `field_span_probe`):**
  - One-object experiment testing `files_per_fragment` in `[1, 100, 1000]` across 8 fragments covering fields `0..1000` (`width = 1000 / files`), comparing 1 span (`per_span = files`) vs 10 field-addressable spans (`per_span = files.div_ceil(10)`).
  - Wire layout of the experimental object (`one.sst`):
    - Each span = `[length-delimited uncompressed LsmLayoutDict][Arrow IPC Zstd stream from encode_frag_base_leaf_ipc]`.
    - **Span 0** owns row-level metadata (`physical_rows` — and in production would own `deletion_file`, `row_id_*`, `overlays`, `created_at_*`, `updated_at_*`).
    - **Spans 1..K-1** repeat only the `frag_id` join key, the Arrow IPC schema message, and their slice of `files`.
    - Authenticated trailing `Directory { spans: Vec<Span { first_field, last_field, offset, end, digest: BLAKE3 }> }`.
  - Projections tested: `"original"` (`0..2`, hits span 0 only), `"interior"` (`499..501`, hits span 0 + interior span), `"full"` (`0..1000`, 1 whole GET).
- **Key Quantitative Findings & Pitfalls Exposed:**
  - **Directly produces Finding #2 (`191,933 -> 22,693` byte narrow read with `+17%` full-scan overhead):**
    - At `files = 1000` (8 frags × 1,000 DataFiles = 8,000 files), splitting into 10 field spans reduces narrow projection (`original` 0..2) read bytes by **~8.46x** (`191,933 -> 22,693` bytes), while repeating the Arrow IPC schema header, per-span `LsmLayoutDict`, and `frag_id` join key across 10 spans increases full-scan pack size by **~+17%**.
  - **Pitfall 1 — Extra RTT for directory discovery (`serial_submissions: 2`):** On narrow reads, `field_span_probe` first Range-GETs `[dir_offset..end]` (`Directory`) and then issues a second `ScanScheduler` Range-GET for the selected spans — **2 serial RTTs per pack** unless span metadata is promoted/cached or bundled in the Superblock (directly echoes Finding #4!).
  - **Pitfall 2 — Aligned contiguous field coverage assumption:** As `swarm_io.rs:72-74` warns: *"This fixture has aligned, contiguous field coverage on all fragments."* Real Lance tables after `add_columns`, partial backfills, `rewrite_columns`, or mixed-schema appends have **non-aligned, non-contiguous, or overlapping** field sets per fragment (e.g., fragment 0 has `[0..999]` in 1 file while fragment 1 has `[0..499]` + `[500..999]` in 2 files, or a file spans fields `[0, 500]`). Pure `(first_field, last_field)` range spans either duplicate file references across spans or over-fetch wildly when field coverage is ragged!
  - **Pitfall 3 — Interior projections always double-fetch span 0:** Because span 0 owns row metadata (`physical_rows`, deletions, row IDs), any projection not in span 0 (`499..501`) MUST fetch span 0 (including span 0's `files`!) PLUS the target span — unless row metadata is separated into its own dedicated **Row Spine** span/column!
  - **Pitfall 4 — Uncompressed per-span dict & repeated IPC schema overhead:** Repeating full 15-column `frag_base_leaf_schema()` + uncompressed `LsmLayoutDict` per span drives the `+17%` full-scan bloat (much worse if span count scales from 10 to 100!).
- **Reusable Assets:** `swarm_io.rs` (`field_span_probe` harness & `stream_lsm_packs_matches_native_plan_clean_and_dirty`), `swarm_measure.rs` (paired Flat vs LSM JSONL trace & allocator/IO instrumentation), `swarm_scale.rs` (streaming 1M×1000 scale verifier), `swarm_race.rs`, `swarm_corrupt.rs`, `swarm_producer.rs` — **all already compiling on `feat/manifest-lsm-hardened` (`e242986be3`)**!

---

## 3. Traceability Matrix for the 6 Known Findings

Every candidate 2D Manifest LSM architecture MUST satisfy all 6 constraints derived from prior investigations:

| # | Known Finding | Primary Source / Evidence | Root Cause | Hard Design Constraint for Our 2D Prototype |
|---|---|---|---|---|
| **F1** | **Arrow IPC `files`-list projection failure** | `feat/manifest-lsm-hardened` (`1a32662ab7`..`e242986be3`), `rust/lance-table/src/io/manifest_lsm/arrow_leaf.rs:58-95` | All `DataFile`s of all columns live in one `files: List<Struct<...>>` Arrow column; Arrow IPC cannot project a subset of list items/fields without reading & decoding the entire `List`. | Column-group / field-span payloads MUST be physically separable byte ranges (separate spans, column-group streams, or independent column-domain SSTs) — never a single monolithic `files: List<Struct>` blob. |
| **F2** | **`191,933 -> 22,693` byte narrow read w/ `+17%` full-scan overhead** | `lsm-production-swarm`: `rust/lance/tests/swarm_io.rs:75-229` (`field_span_probe`) | Splitting 1,000 DataFiles/frag into 10 field spans cuts narrow read ~8.5x, but repeating the 15-field Arrow IPC schema + per-span `LsmLayoutDict` + `frag_id` join key 10x inflates full-scan bytes by +17%. | Keep span/column-group headers tiny (e.g., dedicated minimal `files`-only schema for column spans, shared or compact dict, no redundant row columns in non-spine spans) and cap span count (coarse column groups / adaptive span sizing) so full-scan overhead stays <= 5–10%. |
| **F3** | **Canonical packing `276 -> 20` GETs** | Packing mechanism verified in `exp/fragment-metadata-tree-and-packing` (`69821218ee`, `packed.rs`: `LEAVES_PER_SLAB=32`) & `feat/manifest-lsm-hardened` (`sst.rs`: `DEFAULT_SST_LEAVES=32`); exact `276 -> 20` raw log not on host | Issuing 1 object per leaf or per `(frag_chunk, col_group)` explodes GET counts on scans and wide reads; packing ~16–32 leaves/stripes into coarse immutable pack objects with range coalescing collapses GETs by >10x. | Never proliferate tiny per-`(frag_leaf, col_group)` objects. Pack multiple leaves (or co-located column stripes) into coarse immutable `.sst` packs and coalesce adjacent Range GETs per pack. |
| **F4** | **`90x` narrow-read regression from footer discovery** | Mechanism verified in `feat/manifest-lsm-hardened` (`55e1495497`, `protos/manifest_lsm.proto` `LsmFlatLeafPtr` vs `swarm_io.rs` `serial_submissions: 2`); exact `90x` raw log not on host | Discovering byte offsets via per-file Lance footers or per-pack trailing directories adds serial RTTs and amplifies GETs on cold narrow reads across many packs/groups. | **Zero footer/directory discovery RTT on the hot path:** promote exact `(pack_idx, offset, length, blake3)` ranges (or compact fixed-size span offset tables) into the Superblock / cached pack header, OR pre-fetch small directories in 1 RTT and cache immutably by `(path, blake3)`. |
| **F5** | **`+1` column invalidating consolidation** (and `2.29x` baseline erosion) | `#9096` (`hiltonhe`: `1,250x` refresh spike, `2.29x` p50 erosion) + `protos/manifest_lsm.proto:371-416` (`LsmFragDeltaAction` has only full-fragment `upsert_compact_fragment`) | Adding 1 column (`add_columns` / `replace_data_files`) emits full-fragment post-images across all `F` fragments, dirtying every L2 pack, blowing the 32 MiB prefix budget, and invalidating clean-pack streaming & reader caches for untouched columns. | **Decouple column-add/replace writes from untouched column metadata:** support column-scoped delta actions or independent column-group roots/packs so adding/rewriting column `k` writes `O(F)` (only new column's file descriptors), leaves untouched column-group packs **clean & cached**, and never invalidates consolidation of unrelated columns! |
| **F6** | **Mismatched row counts across projections** | `#9096` (row dimension anchored in root) + `swarm_io.rs:84-86,121-125` (span 0 owns `physical_rows`, strict join assertions) + `protos/manifest_lsm.proto:375-393` (`prev_visible_rows` / `prev_deletion_digest` chain) | If column groups/spans independently store or drift on `physical_rows`, `deletion_file`, `visible_rows`, or fragment existence/tombstones, `SELECT a` and `SELECT b` can disagree on live rows or silently corrupt scans/takes. | **Single Authoritative Row Spine:** Exactly ONE domain/spine owns `(frag_id, physical_rows, deletion_file, visible_rows, row_id_meta, created_at_meta, updated_at_meta, overlays, fragment_meta)` and global visible-row prefix sums. Column groups/spans store ONLY `DataFile` placement keyed by `(frag_id, field_ids)` and join strictly against the authoritative Row Spine (missing file for a live fragment = null-filled column per Lance schema-evolution semantics, never dropped rows!). |

---

## 4. Reusable Code, Data Structures, and Harnesses on `feat/manifest-lsm-hardened` (`e242986be3`)

Everything below is already built, tested, and ready to extend directly in `/home/a1n/workspace/lance-2d-meta-exp`:

1. **Wire Format & Validation (`protos/manifest_lsm.proto`, `rust/lance-table/src/format/manifest_lsm.rs`):**
   - `ManifestLsmMetadata` (`Manifest` field 22, `FLAG_MANIFEST_LSM` bit 12) with `format_version` fail-closed check (bump/extend cleanly for 2D!).
   - `RelativeObjectRef` (with `base_id` shallow-clone inheritance + 32-byte BLAKE3 `content_hash` + `file_size_bytes`).
   - Independent domain root pattern (`FragDomainRoot`, `IdxDomainRoot`) — directly generalizes to **Row Spine + Column-Group domains** or **2D pack/stripe directories** under the same atomic Commit Pointer CAS and `LsmSuperblock`.
   - `schema_ref` (`_meta/schema/{uuid}.pb`) already solves `#9096`'s `O(C)` root-schema bloat for 10,000-column tables!
   - `recent_tx_index_ref` (`_meta/txidx/{uuid}.pb`) and `InlineLsmSuperblock` (`<= 32 KiB` micro-table fast path).

2. **Storage & Codec Primitives (`rust/lance-table/src/io/manifest_lsm/`):**
   - `arrow_leaf.rs`: `decode_ipc_leaf_stream_with_budget`, `write_batch_to_ipc_stream`, `MAX_LEAF_BUFFER_BYTES` (64 MiB), `charge_prefix_bytes` (32 MiB prefix guard).
   - `sst.rs`: 48-byte `LSST` trailer framing, `SstCache` (`BoundedLru` keyed by `(path, blake3_hash)` for superblocks, schemas, SST metadata, and decoded `Arc<RecordBatch>` leaves), `write_frag_base_packs`, `recompute_global_leaf_prefix_sums`.
   - `codec.rs`: `LayoutDictBuilder` / `LayoutDictResolver` (content-keyed per `feb5dfc3f7`), `deletion_file_digest`, `fragment_visible_rows`.
   - `store.rs` & `writer.rs`: `LsmManifestReader`, `CompactionPolicy` (`FullDrain`, etc.), `LsmConfig`, `build_lsm_commit_manifest`, `plan_domain_compaction`, streaming pack reads (`1777c0a9f4`).
   - `cdc.rs`: `diff_lsm_snapshots` skipping unchanged immutable SSTs by `(path, content_hash)`.

3. **Benchmark & Verification Harnesses (Ready to Extend for 2D):**
   - `rust/lance/tests/swarm_io.rs` (`field_span_probe` + `stream_lsm_packs_matches_native_plan_clean_and_dirty`) — immediate template for 2D narrow-vs-wide projection byte/GET/RTT A/B testing!
   - `rust/lance/tests/swarm_measure.rs` — full paired Flat vs LSM end-to-end `Dataset` harness with `IoStats` path-attributed range/GET/PUT counters and `tracking_allocator` allocation tracking.
   - `rust/lance/tests/swarm_scale.rs` — streaming `SWARM_F × SWARM_D` (up to `1M × 1000`) metadata scale & exact descriptor verifier.
   - `rust/lance/tests/swarm_race.rs`, `swarm_corrupt.rs`, `swarm_producer.rs` — concurrency, corruption, and producer-guard regression suite.
   - **Optional external ports (if needed):**
     - `exp/fragment-metadata-tree-and-packing` (`69821218ee`): `CountingStore` + S3 latency/cost model (`25 ms/RTT`, `80 MiB/s`, `$5/1M PUT`, `$0.40/1M GET`).
     - `tree-sprint-evidence/designs/F1-design.md`: UUID-template path encoding (`16.3 B/path`, ~2x smaller than 50-char UUID strings with zero FSST CPU cost — orthogonal win for wide-table `DataFile.path` storage!).
     - `#9096` / `hiltonhe/lance-wide-table-bench`: `C=500..10,000 × F=20,000` continuous `add_columns` + concurrent hot untouched-column reader benchmark shape (M-series write amp + J-series reader jitter & baseline erosion).

---

## 5. Do-Not-Repeat Guardrails (Completed Tournaments)

1. **Do NOT re-benchmark 2-level tiered manifests vs Bε-tree vs 1D LSM:** Completed across `#7499`, `#7848`, `jack-betree-extend`, `tree-sprint-evidence`, and `exp/fragment-metadata-tree-and-packing`. Packed Zstd LSM with Superblock flat leaf directory is already the chosen 1D baseline (`e242986be3`).
2. **Do NOT try to project columns inside Arrow IPC `files: List<Struct>`:** Proven impossible by Arrow IPC layout (Finding #1).
3. **Do NOT put unpromoted per-pack or per-column-group footers on the cold narrow-read path:** Causes serial RTT / 90x GET regressions (Finding #4).
4. **Do NOT emit full-fragment `upsert_compact_fragment` deltas for `add_columns` / `replace_data_files`:** Invalidates clean-pack consolidation and causes `O(F × C)` write amp and reader cache churn (Finding #5).
5. **Do NOT duplicate authoritative row-level metadata (`physical_rows`, `deletion_file`, `row_id_*`, `overlays`) across column groups/spans:** Anchor a single authoritative Row Spine to guarantee identical visible row counts across all projections (Finding #6).
6. **Do NOT assume aligned contiguous field coverage across all fragments** (the explicit caveat in `swarm_io.rs:72-74`): Any production 2D design MUST cleanly handle ragged schemas, legacy multi-column files spanning group boundaries, `add_columns`, `replace_data_files`, `drop_columns`, and `rewrite_columns`/compaction.
