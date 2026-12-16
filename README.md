# Transaction V2 & Staged Snapshot Handoff Context

This orphan branch packages the upstream review reports, validation findings, architectural roadmap, and public-API `--release` benchmark runners for the frozen five-PR Transaction V2 stack.

## Remote Branches on `origin` (`geruh/lance`)

| Branch | Commit (40-char / short) | Purpose |
|---|---|---|
| `final-pr/base` | `ea8dc6c80adceea00770629f16a1fe0d6bb588ea` | Upstream `main` baseline used by the stack |
| `final-pr/01-physical-write-artifacts-and-reclamation` | `f10442b43443024acc00aac62f6433f3a67014ba` | PR 1: physical write artifacts & commit reclamation |
| `final-pr/02-table-staged-step-and-invariants` | `c9d2d067fc87a01e75774110f307a11572772efd` | PR 2: `StagedStep`, `StepOutcome`, `WorkingManifest` invariants |
| `final-pr/03-staged-delete-and-update` | `05449389c65040cdc43240a6ae0ad7b2a9a77557` | PR 3: staged `delete` and `update` |
| `final-pr/04-staged-merge-insert` | `8a5a6a3f009e87369e35a02e36471828d0c557f8` | PR 4: staged `merge_insert` (`RewriteRows` & `RewriteColumns`) |
| `final-pr/05-memwal-v2-fencing-and-rte` | `349296f43320548af3268c32e8edf909c713e801` | PR 5: fenced MemWAL `mark_sstables_as_compacted` & RTE compaction |
| `exp/staged-design-selected` | `02b77f8afa` | Selected `StagedStep` design checkpoint prior to PR 1–5 reconstruction |
| `exp/validation-benchmarks` | `8e8c4f8fd7` | Metadata/allocation benchmark suite from validation |
| `exp/sstable-hnsw-reuse` | `90cbae7a6e` | SSTable `IVF_HNSW_SQ` segment reuse experiment |
| `pr/mi-04-memwal-v2-fencing-and-rte` | `ba25f10f44` | Pre-`StagedStep` MergeInsert/MemWAL stack tip |
| `handoff/staged-index-pr11382` | `d93360df76` | Staged scalar index build branch (#11382) |
| `handoff/txnv2-review-context` | *(this branch)* | Reports & `--release` public-API benchmark harnesses |

## Included Files

- `reports/upstream_pr_review_and_descriptions.md` — Per-PR upstream review (merge blockers, optional cleanups, PR 4 test-pruning plan, Sophon comparison, `--release` benchmarks, test matrix, and 5 copy-paste PR descriptions).
- `reports/final_validation_and_readiness_report.md` — Pre-review readiness validation report across all 5 PRs.
- `reports/merge_insert_v2_report.md` — MergeInsert first-principles architecture audit & consumer trace.
- `reports/txnv2_architecture_and_roadmap.md` — Overall Transaction V2 architectural notes & roadmap.
- `reports/review_pr1_pr2.md`, `reports/review_pr3_pr4.md`, `reports/review_pr5_sophon.md` — Detailed per-PR and Sophon reviewer scratch notes.
- `benchmarks/public_api_release_bench.rs` — Public-API V1 vs V2 `--release` benchmark harness (place in `rust/lance/examples/`).
- `benchmarks/public_api_v1_bench.rs` — Public-API V1 baseline harness for `ea8dc6c80a` parity checks.

## Bootstrap on Another Machine

```bash
git fetch origin "refs/heads/final-pr/*:refs/remotes/origin/final-pr/*" \
                 "refs/heads/handoff/*:refs/remotes/origin/handoff/*" \
                 "refs/heads/exp/*:refs/remotes/origin/exp/*" \
                 "refs/heads/pr/mi-04-memwal-v2-fencing-and-rte:refs/remotes/origin/pr/mi-04-memwal-v2-fencing-and-rte"

# Extract this context branch into a temporary directory outside the working tree:
git archive origin/handoff/txnv2-review-context | tar -x -C /tmp/txnv2-review-context
```
