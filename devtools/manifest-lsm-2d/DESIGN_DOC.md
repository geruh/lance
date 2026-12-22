# Design Doc: Two-Dimensional Metadata Projection for Lance Manifest LSM

> **Audience & Goal:** This document is a self-contained engineering walkthrough of **Manifest LSM 2D Metadata Projection (`Adaptive2D`)** and how it integrates with upstream Lance. It explains the problem from first principles, walks through the physical layout and read/write/consolidation lifecycles step-by-step, explains why alternative designs were rejected, and links directly to the verified prototype and benchmark evidence.
>
> - **Baseline:** Xuanwo's hardened Manifest LSM (`geruh/lance@feat/manifest-lsm-hardened`, `e242986be3b`)
> - **Prototype:** Local experimental branch `exp/2d-meta-projection` ([repo](../../))
> - **Full Decision & Benchmark Report:** [FIELD_PROJECTION.md](FIELD_PROJECTION.md)
> - **Upstream Caller & Read-Contract Audit:** [MINIMAL_READ_CONTRACT.md](../manifest-lsm-audit/MINIMAL_READ_CONTRACT.md)

---

## 1. The Problem in Plain English

A Lance table's metadata grows along **two independent dimensions**:

- **`F` (Row / Fragment axis):** How many fragments the table has (thousands to millions).
- **`D` (Column / Physical File axis):** How many physical `.lance` data files exist *per fragment* (from `1` up to `1,000+` as new embedding or label columns are continuously backfilled).

Consider a classic ML training table:
- You start with `image` and `label` stored in `F` fragments (`D = 1` file per fragment).
- A training job continuously runs `SELECT image, label` (or random minibatches via `take_rows`).
- Meanwhile, ML teams continuously backfill **1,000 independent embedding columns** (`emb_0`, `emb_1`, ..., `emb_999`), each adding a new physical `.lance` file to every fragment (`D` grows from `1` to `1,001`).

### Why 1D Manifest LSM (`feat/manifest-lsm-hardened`) Still Breaks Here

Xuanwo's hardened Manifest LSM solves the **`F` axis** brilliantly: instead of rewriting one giant flat protobuf manifest on every commit, it stores fragment metadata in packed Arrow IPC SSTables (`_meta/sst/fb-*.sst`) with L0/L1 deltas and an external `LsmSuperblock`.

However, hardened 1D LSM has **three structural bottlenecks** along the **`D` axis**:

1. **Monolithic `files: List<Struct>` column:** Every fragment base leaf stores *all* `DataFile` descriptors of *all* columns inside a single Arrow `List<Struct>` column. Arrow IPC cannot project `image, label` out of that list — reading 2 columns forces downloading and decoding metadata for all 1,000 embedding columns.
2. **Full-fragment delta rewrites:** Every `LsmFragDeltaAction` only knows how to replace an *entire* fragment (`UpsertCompactFragment`). Adding **1 new embedding column** rewrites all `1,000` existing `DataFile` descriptors per fragment into L0/L1 deltas, dirtying every clean L2 pack and invalidating consolidation and reader caches for `image, label`.
3. **Whole-pack cold dictionary verification:** Because `LsmSstPackRef` does not carry an independent hash for its `LsmLayoutDict`, a cold narrow read has to download and BLAKE3-hash the *entire* SST pack just to trust a ~2 KiB dictionary!

**What actually happened in our real-dataset benchmark (Candidate A, hardened 1D LSM):**
By the 500th incremental embedding column, cold `SELECT image, label` metadata reads eroded **104.1×** (`22.7 KiB` → `2,362.7 KiB`), commit latency climbed to **1.86 seconds per column**, and even *after* full consolidation, adding **+1 single column** immediately caused a **2.56×** narrow-read jump (`129.9 KiB` → `333.0 KiB`).

---

## 2. Core Design Principles (The 6 Non-Negotiable Rules)

Before designing anything new, we carried forward six hard-won lessons from prior Lance metadata investigations (`#7499`, `#7848`, `#9096`, `swarm_io`, `exp/fragment-metadata-tree-and-packing`) as automated regression tests (`reg_01`–`reg_06`):

| Rule | Why It Matters | How `Adaptive2D` Enforces It |
|---|---|---|
| **1. Single Authoritative Snapshot** | No split-brain commits, no duplicate GC/CAS machinery. | Outer `_versions/{v}.manifest` → `LsmSuperblock` stays the sole authority. Zero second transaction or compaction engines. |
| **2. Single Authoritative Row Spine** | Separating metadata naively caused `SELECT a` and `SELECT b` to return different row counts. | One dedicated `RowSpine` owns `frag_id`, `physical_rows`, `deletion_file`, `visible_rows`, `row_id_*`, `overlays`, and prefix sums. Field-group blocks store **only** `DataFile` descriptors. |
| **3. Zero `DataFile` Duplication** | Multi-field files (e.g. `(id, image, label)` together) or ragged rewrites break naive column ranges. | Every `DataFile` lives in **one** canonical group (`min(file.fields)`). That group's `covered_field_ids` advertises the exact union of all field IDs inside it. |
| **4. Zero Footer-Discovery RTTs** | Discovering byte offsets via per-pack footers previously caused a **90×** narrow-read regression. | Compact group/tile byte ranges + per-tile BLAKE3 hashes are promoted directly into `LsmSstPackRef` in the Superblock, and `dict_hash` / `suffix_hash` authenticate dictionaries independently. |
| **5. Consolidation Survives `+1` Column** | Adding one embedding must never invalidate prior consolidation or evict `image, label` from cache. | `PatchDataFiles` column-scoped deltas carry `touched_field_ids`; narrow readers skip disjoint deltas (`0 B`), and consolidation writes immutable supplemental `_meta/sst/fg-*.sst` packs without touching `RowSpine` or old packs. |
| **6. Zero Penalty on Narrow Tables & Full Scans** | Narrow tables (`D <= 4`) and `SELECT *` full scans must stay just as fast as 1D LSM. | Tables with `<= 4` groups automatically collapse to standard 1D SST v2 (`+0.006%` overhead); wide tables pack group-major with `64 KiB` adaptive bins so `SELECT *` stays **1 contiguous GET per pack** (`+1.24%` overhead). |

---

## 3. Architecture at a Glance

Here is how all components fit together inside the existing Manifest LSM hierarchy:

```mermaid
flowchart TD
    M["Outer Manifest (_versions/v.manifest)\nCommit Authority + L0 Tail"] --> S["External Schema (_meta/schema/*.pb)\nCached immutably by BLAKE3"]
    M --> SB["LsmSuperblock (_meta/sb/*.sb)\nPromoted 2D Block Routing"]
    M --> L0["frag_l0_tail (Inline <= 16 KiB or fd-*.sst)\ntouched_field_ids + touches_row_spine"]

    SB --> L1["L1 Runs (_meta/sst/fd-*.sst)\nColumn-scoped deltas + suffix_hash"]
    SB --> L2P["Primary L2 Packs (_meta/sst/fb2d-*.sst)\nRowSpine + Base/Binned Field Groups + dict_hash"]
    SB --> L2FG["Supplemental FG Packs (_meta/sst/fg-*.sst)\nNew consolidated Field Groups ONLY (No RowSpine)"]

    L0 -.->|"Skipped if disjoint\nfrom projected fields"| R["LsmManifestReader\n(projected_field_ids)"]
    L1 -.->|"Skipped if disjoint\nfrom projected fields"| R
    L2P -->|"Range GET: dict + RowSpine + matching groups"| R
    L2FG -.->|"Skipped if disjoint\nfrom projected fields"| R

    R <--> C["Existing SstCache (64 MiB BoundedLru)\nKeyed by (object_key, BLAKE3 hash)"]
```

Notice what is **NOT** in that diagram:
- No second manifest file tree.
- No second commit protocol or conflict resolver.
- No second cache or GC reachability engine.
- Every object under `_meta/` is still immutable, content-addressed by 32-byte BLAKE3, cached in the existing `SstCache`, and collected by the existing `collect_reachable_files`.

---

## 4. Physical On-Disk Layout (`Adaptive2D` SST v3)

### 4.1 The Two Modes Inside One Format

When writing an L2 base pack, `Adaptive2D` automatically chooses between two representations using a single threshold (`adaptive_inline_file_threshold = 4`):

- **Small / Narrow Tables (`<= 4` distinct canonical field groups):** Writes the **exact existing 1D SST v2** (`_meta/sst/fb-*.sst`). Zero extra framing, zero splitting overhead (`+0.006%` at `D = 1`).
- **Wide Tables (`> 4` distinct canonical field groups):** Writes a **group-major 2D packed SST v3** (`_meta/sst/fb2d-*.sst`).

### 4.2 Byte Layout of a 2D Packed SST v3 (`fb2d-*.sst`)

```text
Offset 0
+-----------------------------------------------------------------------------+
| SECTION 1: Authoritative RowSpine Tiles  (spine_offset .. +spine_length)    |
|   [ spine_tile_0 ][ spine_tile_1 ] ... [ spine_tile_{T-1} ]                 |
|   Arrow IPC Zstd (frag_spine_leaf_schema):                                  |
|     frag_id, visible_rows, physical_rows, deletion_file_pb, overlays_pb,    |
|     row_id_*, created_at_*, updated_at_*, clustering_id, meta_keys/vals     |
|     (NO DataFiles!)                                                         |
+-----------------------------------------------------------------------------+
| SECTION 2: Group 0 — Isolated Base Group (e.g. id, image, label)            |
|   [ G0_tile_0 ][ G0_tile_1 ] ... [ G0_tile_{T-1} ]                          |
|   Arrow IPC Zstd (minimal 2-col frag_field_group_block_schema):             |
|     frag_id: UInt64,                                                        |
|     files: List<Struct{ path, layout_shape_id, sizes, base_id }>            |
+-----------------------------------------------------------------------------+
| SECTION 3: Adaptive Field-Group Bins 1..K-1 (target ~64 KiB/bin)            |
|   [ G1_tile_0 .. G1_tile_{T-1} ][ G2_tile_0 .. G2_tile_{T-1} ] ... [ G_{K-1}]
+-----------------------------------------------------------------------------+
| SECTION 4: Shared Pack LsmLayoutDict (Zstd)                                 |
|   <-- Independently verified by LsmSstPackRef.dict_hash (32B BLAKE3)!       |
+-----------------------------------------------------------------------------+
| SECTION 5: Compact LsmLeafDirectory (Zstd)                                  |
|   <-- Independently verified by LsmSstPackRef.dir_hash  (32B BLAKE3)!       |
+-----------------------------------------------------------------------------+
| SECTION 6: 48-byte Fixed LSST Trailer (format_ver = 3, MAGIC = "LSST")      |
|   [Never read on narrow cold opens; self-describing for offline tools/GC]   |
+-----------------------------------------------------------------------------+
```

### 4.3 Why Every Layout Choice Matters

1. **Why Group-Major (`[G0_t0..tN][G1_t0..tN]`) instead of Tile-Major (`[t0: G0..Gk][t1: G0..Gk]`)?**
   - **Narrow scan across all fragments (`SELECT image, label`):** `RowSpine` tiles and `Group 0` tiles sit **back-to-back in one contiguous byte range**! One Range GET reads the whole pack's `RowSpine + Group 0`.
   - **Single embedding scan (`SELECT emb_42`):** `RowSpine` (already cached in `SstCache`!) + **one contiguous Range GET** for `emb_42`'s bin across all tiles in the pack.
   - **Full scan (`SELECT *`):** `[0 .. payload_end]` is still **one contiguous whole-pack GET** (identical `1 GET/pack` parity with 1D LSM!).

2. **Why Adaptive `64 KiB` Binning (with Group 0 Isolated)?**
   - Unbinned per-column blocks (`Candidate C` / `Candidate D`) create **1,000–2,000 tiny Arrow IPC streams per pack** at `D = 1,000`. Each Arrow IPC stream pays `~1 KiB` of Flatbuffer schema/header overhead AND adds a block pointer to the Superblock — exploding full scans by **`+573%` to `+1,178%`** and Superblocks by **20×–34×**!
   - By keeping **Group 0 isolated** (so `image, label` never shares a bin with embeddings) and greedily packing remaining embedding groups into **`64 KiB` bins** (~16–32 bins instead of 1,000), Superblocks drop from `211 KiB` → **`6.2 KiB`**, `SELECT 10 random embeddings` drops from `25` GETs → **`9` GETs**, and `SELECT *` overhead drops from `+573%` → **`+1.24%`**!

3. **Why Independent `dict_hash` and `suffix_hash`?**
   - In baseline hardened LSM, `LsmLayoutDict` was authenticated only by the whole pack's `object.content_hash`. On a cold narrow read, verifying the 2 KiB dictionary forced downloading the entire pack!
   - Adding a 32-byte BLAKE3 `dict_hash` to `LsmSstPackRef` (and `suffix_hash` over `[dict][dir][filter]` on delta `SstRef`) allows a cold narrow reader to Range-GET just the dictionary (`2.3 KiB`) and verify it cryptographically in 1 RTT — eliminating a **33.56×** wire-byte regression!

4. **How Multi-Field & Ragged Files Avoid Duplication:**
   - Suppose `DataFile f_abc` stores fields `[0, 1, 2]` (`id, image, label`) or a ragged rewrite stores `[0, 500]`.
   - Rule: `f_abc` is owned by **exactly one** group — the bin containing `min(f_abc.fields)` (`0`).
   - That bin's Superblock descriptor stores `covered_field_ids = union(all DataFile.fields in bin)` — so `{0, 1, 2, 500}`.
   - A query for `SELECT emb_500` checks `covered_field_ids ∩ {500} != ∅`, fetches that bin **once**, and never sees duplicate `DataFile` entries.

---

## 5. Step-by-Step Walkthroughs

### Walkthrough A: Cold `SELECT image, label` on a 1,000-Embedding Table

Suppose a brand-new distributed training worker starts with an **empty `SstCache`** and runs `SELECT image, label` (field IDs `[1, 2]`) on a table with `D = 1,000` embedding files per fragment:

```mermaid
sequenceDiagram
    participant W as Training Worker (Empty Cache)
    participant S as Object Store
    participant C as SstCache (64 MiB LRU)

    Note over W: Stage 1: Open Manifest (1.1 KiB)
    W->>S: GET _versions/{v}.manifest
    S-->>W: Manifest (schema_ref, external_superblock, frag_l0_tail)

    Note over W: Stage 2: Parallel Metadata Root Fetch
    W->>S: GET _meta/sb/{uuid}.sb (6.2 KiB)
    W->>S: GET _meta/schema/{uuid}.pb (54.6 KiB)
    S-->>W: Superblock + Schema (cached in SstCache by BLAKE3)

    Note over W: Local Routing (0 I/O!)
    Note over W: - Skip L0/L1 deltas where !touches_row_spine && touched_field_ids ∩ {1,2} == ∅
    Note over W: - Skip supplemental fg-*.sst packs where covered_field_ids ∩ {1,2} == ∅
    Note over W: - Select ONLY dict + RowSpine + Group 0 from each primary fb2d-*.sst

    Note over W: Stage 3: Coalesced Parallel Range GETs (1 RTT!)
    W->>S: Range GET [dict] + Coalesced Range GET [RowSpine .. Group 0] (23.6 KiB total)
    S-->>W: Verify dict_hash + per-tile BLAKE3 -> cache Arc<RecordBatch> in SstCache
    W->>C: Store verified RowSpine, Group 0, LayoutDict

    Note over W: Result: 85.4 KiB total (23.6 KiB SST) vs 494.5 KiB baseline (18.6x less SST!)
    Note over W: 0 B directory GETs, 0 B footer GETs, 0 B unrelated embeddings!
```

On the **second** query (or after another team adds 64 new embedding columns!), `RowSpine`, `Group 0`, and `LsmLayoutDict` are **already warm in `SstCache`** under their immutable BLAKE3 hashes → **0 SST GETs**!

---

### Walkthrough B: Full Scan `SELECT *`

When a query requests all columns (`projected_field_ids = None`):
1. `LsmManifestReader` sees all groups are needed, so it skips per-group Range GETs and issues **one contiguous whole-pack GET** per `fb2d-*.sst` (and per `fg-*.sst` if supplemental packs exist), verified once against `object.content_hash`.
2. Rayon decodes `RowSpine` and all group bins in parallel directly from the in-memory pack buffer.
3. **Result at `D = 1,000`:** **`500.3 KiB` vs baseline A's `494.2 KiB`** (**`+1.24%`** size overhead, **identical `5` GETs**, `106.1 ms` vs `106.0 ms` Modeled S3 Standard!).

---

### Walkthrough C: Adding `+1` or `+64` Embedding Columns Without Breaking Consolidation

This was one of the hardest historical regressions: in 1D LSM, adding `+1` column to a fully consolidated table dirtied every L2 pack and forced narrow readers to download `206 KiB` of full-fragment deltas.

Here is how `Adaptive2D` handles `add_columns` + `DataReplacement` for a new embedding `emb_1001` (field ID `1003`):

```mermaid
flowchart LR
    A["1. Writer resolves ONLY\nrequired non-nullable fields\n(skips emb_0..emb_1000!)"] --> B["2. Writes new .lance files\ncontaining ONLY emb_1001"]
    B --> C["3. Emits PatchCompactDataFiles\nadded_files=[emb_1001 files]\ntouched_field_ids=[1003]\ntouches_row_spine=false"]
    C --> D["4. Commits tiny L0 delta\n(or L1 fd-*.sst w/ suffix_hash)"]
    D --> E["5. Reader running SELECT image, label\nchecks {1003} ∩ {1,2} == ∅\n-> SKIPS delta completely (0 B!)"]
```

- **Write amplification:** Writes ONLY `O(F × 1)` descriptors instead of `O(F × 1,001)` — **`42.86×` faster** at `+500` groups!
- **Read erosion:** `SELECT image, label` reads **`0 B`** of the new delta and keeps using its cached `RowSpine + Group 0` — **zero consolidation invalidation**!

---

### Walkthrough D: Partial & Full Consolidation (`fg-*.sst`)

As hundreds of embedding backfills accumulate in L0/L1, maintenance consolidates them **without throwing away previous consolidation work**:

1. **`CompactionPolicy::PartialFieldGroup`** (and **incremental `FullDrain`** when pending deltas don't touch `RowSpine`):
   - Drains pending L0/L1 column-scoped deltas into a **new immutable supplemental pack** (`_meta/sst/fg-{uuid}.sst`, `is_supplemental_group_pack = true`, `spine_length = 0`).
   - Appends the new pack reference to `FragDomainRoot.l2_field_group_packs` (ordered oldest → newest).
   - **Existing `fb2d-*.sst` packs (`RowSpine + Group 0 + earlier embeddings`) are 100% untouched** — zero rewrite amplification, zero cache eviction for training workers!
2. **`CompactionPolicy::FullRewrite`** (optional periodic defragmentation):
   - Folds all `l2_field_group_packs` back into unified `fb2d-*.sst` packs if you ever want to bound supplemental pack count after thousands of waves or heavy physical compactions.

---

### Walkthrough E: How Tricky Real-World Mutations Stay 100% Exact

Every subtle Lance semantic works cleanly because `RowSpine` is authoritative and every `PatchDataFiles` carries exact field/path semantics:

- **Dropped & recreated column (same name):** Lance assigns the recreated column a brand-new `field_id` (`new_fid != old_fid`). Projecting the recreated column matches only `new_fid`, so stale `old_fid` files are never returned (`edge_07`).
- **In-place replacement on a multi-field file:** `manifest_build.rs` diffs `DataFile` equality by `path`; replacing `emb_0` inside a shared `[id, image, label, emb_0]` file emits the old path in `removed_paths` + the updated `DataFile` in `added_files`, never dropping unreplaced fields (`edge_09`).
- **All-null & sparse columns:** A fragment present in `RowSpine` with no matching `DataFile` in any field group simply yields a fragment with no file for that column — Lance's `FragmentReader` fills nulls while preserving the exact `RowSpine` row count (`edge_11`, `reg_06`).
- **Deletes & deletion masks:** `ReplaceDeletionFile` sets `touches_row_spine = true`, so *every* projection sees updated deletions immediately and returns identical visible row counts (`edge_13`).
- **Shallow clones & `base_id`:** Inherited packs carry explicit `Some(base_id)` via `rebind_frag_root`; newly flushed local `fd-*.sst` / `fg-*.sst` carry `None` and resolve against the local store while inherited packs resolve through `base_stores` (`edge_12`).
- **Historical snapshots & cold workers:** Every version's `_versions/{v}.manifest` points to its own immutable Superblock and immutable BLAKE3-hashed SSTs — time-travel across versions on shared or empty caches has zero cross-version cache poisoning (`edge_14`).

---

## 6. Why We Rejected Candidates A, B, C, and D

All five candidates were implemented inside the same engine and benchmarked apples-to-apples on real Lance datasets (`F = 16, D = 1..1,000` and `F = 4..1,024 × D = 1..1,000`):

| Candidate | Core Idea | `D=1,000` Cold `image, label` | `D=1,000` `SELECT *` Overhead | `+500` Group Narrow Read | Post-Consol `+1` Col | Verdict |
|---|---|---:|---:|---:|---|---|
| **A (`Monolithic`)** | Hardened 1D LSM (`files: List<Struct>`) | `494.5 KiB` | baseline (`494.2 KiB`) | `2,362.7 KiB` (**104× erosion**) | **FAIL** (`+2.56×`) | Baseline — breaks on wide tables |
| **B (`ArrowColumnarProjection`)** | Separate top-level `fg_k: List<Struct>` Arrow IPC columns | **`5,311.9 KiB`** (**10.7× worse**) | **`+974.9%`** | `1,742.8 KiB` *(at `+250`)* | **FAIL** | **Rejected** — IPC Flatbuffer schema & buffer framing explode |
| **C (`PackWideFieldGroups`)** | 1 block per field group per pack (unbinned) | `189.8 KiB` (`121 KiB` SB bloat) | **`+573.3%`** | `105.5 KiB` | PASS | **Rejected** — Superblock bloat, `+573%` full scan, `25` GETs on 10 random embs |
| **D (`Tiled2D`)** | Fixed `(tile × group)` blocks (unbinned) | `290.2 KiB` (`211 KiB` SB bloat) | **`+1,178.0%`** | `154.4 KiB` | PASS | **Rejected** — even larger Superblock & full-scan bloat |
| **E (`Adaptive2D`)** | **Collapse `D<=4` + isolate G0 + `64 KiB` bins + group-major + `dict_hash` + col-scoped deltas + `fg-*.sst`** | **`85.4 KiB`** (**`23.6 KiB` SST = 18.6× win**) | **`+1.24%`** (`500.3 KiB`, **5 GETs**) | **`69.7 KiB`** (`0 B` deltas, **42.9× faster writes**) | **PASS** (`0 B` deltas, **5 GETs**) | **Winner** — wins on every axis simultaneously |

### Controlled Ablations Prove Every Piece Earns Its Keep
- Turn off **independent `dict_hash`**: cold narrow wire bytes jump **33.56×** (`75.3 KiB` → `2.47 MiB`), S3 Express latency jumps **3.72×**.
- Turn off **adaptive sizing & collapse**: `D = 1` regresses `+10.5%`, `D = 1,000` narrow regresses **2.93×**, full scan regresses **2.87×**.
- Turn off **column-scoped deltas**: even at just `D = 34`, `+1` write bytes jump **5.68×** and narrow reads erode **1.93×**.
- Turn off **incremental `fg-*.sst` consolidation**: compaction write amp rises `+34.3%` at `D = 33` (and **4–6×** at `D = 1,000`).

**Two Honest Engineering Caveats to Keep in Mind:**
1. **Small custom `leaf_entries` bin cap:** In synthetic Suite 3 (`leaf_entries = 64` instead of production `2,048`), evaluating `64 KiB` per tile created 63 bins × 4 tiles = 252 tiny IPC streams/pack (`+160.5%` full-scan size vs `+1.24%` on real UUIDs in Suite 2). Adding a simple `max_bins_per_pack <= 32` cap (or pack-level bin budgeting) fixes this cleanly before productionizing.
2. **Real S3 not yet measured:** Local measurements (`IOTracker`, `0 B` unattributed on all metadata queries) and Modeled S3 (`25 ms` Standard / `3 ms` Express) are complete; live AWS S3 validation awaits bucket credentials.

---

## 7. How This Connects to Upstream Lance (End-to-End Picture)

Putting our **upstream Lance metadata audit** and this **2D Manifest LSM design** together gives one clean architectural stack:

```mermaid
flowchart TD
    APP["Callers (364 audited prod sites)\nScanner, FragmentReader, Take, Index, Cleanup, Staged, PyO3, JNI, Spark"] -->|"7 Minimal Internal Ops\n(No direct Manifest.fragments!)"| RT["lance-table-runtime\nTableStorage / TableState / TableView"]
    RT -->|"Inline Manifests"| INL["ManifestFragments::Inline\n(Existing flat protobuf)"]
    RT -->|"External Metadata"| LSM["lance-table::io::manifest_lsm\nAdaptive2D Manifest LSM (SST v3 + fg-*.sst)"]
    LSM -->|"Op 1: Header/Summary\nOp 2/3: load_fragments(ids, FragmentProjection)\nOp 4/5: offset / row_id lookup\nOp 6: stream_fragments(opts)\nOp 7: FragmentDelta + WorkingFragments overlay"| OBJ["Object Store\n_versions/ + _meta/{sb,schema,sst,txidx}/"]
```

- **Why the two halves fit like puzzle pieces:**
  - Upstream Lance's **Minimal 7-Op Read Contract** (in `lance-table-runtime`) seals `pub manifest.fragments` behind `ManifestFragments::{Inline, External}` and passes `FragmentProjection { field_ids, include_overlays, lineage }` from `Scanner`, `FragmentReader`, `Take`, `add_columns`, and `merge` down to `TableView`.
  - **`Adaptive2D` Manifest LSM** (in `lance-table`) implements that exact projected read & delta-mutation contract at the object-storage boundary — requiring only **~73 lines of protobuf**, **~1,200–1,400 lines of `sst_2d.rs`** (Candidate E alone), **~2,540 net added lines in `lance-table`**, and **~584 lines of plumbing** in `lance-table-runtime`/`lance`.
  - **Staged transactions** stay 100% decoupled from physical metadata layout via `WorkingFragments` overlays and `FragmentDelta`.

---

## 8. Recommended Next Steps (Wednesday Plan)

1. **Green-light `Adaptive2D` (Candidate E)** as the single 2D extension inside Manifest LSM — do not build a parallel column-group manifest format or Candidates B/C/D.
2. **Land in 3 clean, testable increments:**
   - **Step 1:** Independent BLAKE3 `dict_hash` / `dir_hash` / `suffix_hash` (immediate 33.6× cold narrow-read win on hardened LSM).
   - **Step 2:** Column-scoped `PatchDataFiles` deltas + `touched_field_ids` skip + incremental `_meta/sst/fg-*.sst` supplemental packs (immediate 42.9× write speedup & zero `+1` consolidation erosion).
   - **Step 3:** `Adaptive2D` group-major SST v3 with Authoritative `RowSpine`, `D <= 4` collapse, and `max_bins_per_pack <= 32` cap.
3. **Follow-up optimizations once Step 1–3 land:**
   - **External schema compression/projection:** Now that SST reads dropped to `23.6 KiB`, the `54.6–58.2 KiB` external `_meta/schema/*.pb` snapshot is **55–64%** of Candidate E's entire cold narrow-read bytes at 1,000+ columns — compressing/projecting it is the next big lever for 10,000-column tables.
   - **Live S3 Standard & Express One Zone run:** Re-run `manifest_lsm_2d_bench` once AWS credentials are provisioned to validate the Modeled S3 latency numbers on live object storage.
