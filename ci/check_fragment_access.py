#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
"""Fail on new direct `manifest.fragments` reads or sync fragment calls in shipped code.

Manifest LSM stores fragment metadata outside the manifest protobuf, so shipped
code outside `TableView` must resolve fragments asynchronously rather than
reading `manifest.fragments` directly or calling the synchronous Rust API
wrappers (`get_fragments`, `get_fragment`, `fragments`, `fragment_bitmap`,
`iter_fragments`, `find_fragment`, `find_fragments`).
"""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path

DEFAULT_SCAN_ROOTS = (
    "rust/lance/src",
    "rust/lance-table-runtime/src",
    "rust/lance-tools/src",
    "rust/lance-namespace-impls/src",
    "python/src",
    "java/lance-jni/src",
)

# Files or prefixes intentionally excluded because they are test-only code.
TEST_PATH_SUBSTRINGS = (
    "/tests/",
    "/tests.rs",
    "_tests.rs",
    "_test.rs",
    "/test_util.rs",
    "/test_utils.rs",
    "/test_support.rs",
    "/test_dataset.rs",
    "/utils/test.rs",
    "/utils/test/",
    "/conflict_matrix/",
    "/locate_tests/",
)

# Exact paths included via `#[cfg(test)] mod ...;` from a parent module.
TEST_ONLY_PATHS = {
    "rust/lance/src/dataset/rowids/validate.rs",
    "rust/lance-table-runtime/src/rowids/test_tables.rs",
}

# Tightly scoped allowlist for TableView internals, public sync API facades,
# Flat-only fast paths, and working-manifest commit construction.
ALLOWLIST_MANIFEST_FRAGMENTS = {
    "rust/lance-table-runtime/src/table/layout.rs",
    "rust/lance-table-runtime/src/table.rs",
    "rust/lance-table-runtime/src/commit/create.rs",
    "rust/lance-table-runtime/src/commit/encoding.rs",
    "rust/lance-table-runtime/src/commit/lsm.rs",
    "rust/lance-table-runtime/src/commit/transaction.rs",
    "rust/lance-table-runtime/src/commit/migration.rs",
    "rust/lance-table-runtime/src/blob/clone.rs",
    "rust/lance-table-runtime/src/blob/managed.rs",
    "rust/lance-table-runtime/src/rowids/take.rs",
    "rust/lance-table-runtime/src/fragment/read_context.rs",
    "rust/lance/src/dataset/cleanup/managed_blobs.rs",
    "rust/lance/src/dataset/mem_wal/memtable/flush.rs",
    "rust/lance/src/dataset/mem_wal/scanner/count/generation.rs",
    "rust/lance/src/index/provenance.rs",
    "rust/lance-namespace-impls/src/dir/manifest.rs",
    "rust/lance-tools/src/manifest.rs",
}

ALLOWLIST_SYNC_FRAGMENT_CALLS = {
    "rust/lance-table-runtime/src/table/layout.rs",
    "rust/lance-table-runtime/src/table.rs",
    "rust/lance-table-runtime/src/commit/conflict_resolver/staged_update.rs",
    "rust/lance-table-runtime/src/optimize/column_layout.rs",
    "rust/lance-table-runtime/src/optimize/repack.rs",
    "rust/lance-table-runtime/src/write/deletions.rs",
    "rust/lance/src/dataset.rs",
    "rust/lance/src/dataset/compaction_stats.rs",
    "rust/lance/src/dataset/retrieval/materialize.rs",
    "rust/lance/src/dataset/scanner/builder.rs",
    "rust/lance/src/dataset/scanner/partial_state.rs",
    "rust/lance/src/dataset/scanner/plan.rs",
    "rust/lance/src/dataset/mem_wal/index/plugin.rs",
    "rust/lance/src/dataset/mem_wal/nested_btree.rs",
    "rust/lance/src/index/prefilter.rs",
    "rust/lance/src/io/exec/count_pushdown.rs",
    "rust/lance/src/io/exec/filtered_read.rs",
    "rust/lance/src/io/exec/filtered_read/options.rs",
    "rust/lance/src/io/exec/scalar_index.rs",
    "rust/lance/src/io/exec/scan.rs",
    "rust/lance/src/io/exec/topk_late_materialization.rs",
}

ALLOWLIST_MANIFEST_MAX_FIELD_ID = {
    "rust/lance-table-runtime/src/table.rs",
}

# Match `.manifest.fragments` or `.manifest().fragments` or `manifest.fragments`
MANIFEST_FRAGMENTS_RE = re.compile(r"\bmanifest(?:\(\))?\.fragments\b")

# Match `.manifest.max_field_id()` or `.manifest().max_field_id()` or `manifest.max_field_id()`
MANIFEST_MAX_FIELD_ID_RE = re.compile(r"\bmanifest(?:\(\))?\.max_field_id\s*\(")

# Match synchronous fragment accessors on Dataset / Table / TableView.
# Excludes zero-arg/one-arg methods on non-table types such as `IndexSegment::fragment_bitmap`,
# `IndexMetadata::fragment_bitmap`, `FragmentCache::get_fragment`, and builder `.fragments(vec)`.
SYNC_CALL_RE = re.compile(
    r"(?P<recv>[A-Za-z0-9_)\]]+)\s*\.\s*(?P<method>"
    r"get_fragments|get_fragment|iter_fragments|fragments|fragment_bitmap|"
    r"find_fragment|find_fragments"
    r")\s*\((?P<args>[^)]*)\)"
)

NON_DATASET_RECEIVERS = {
    "segment",
    "coverage",
    "cache",
    "inner",
    "self",  # only skipped when method is on PyCompactionTask or IndexSegment; handled below
}

ZERO_ARG_ONLY_METHODS = {
    "get_fragments",
    "iter_fragments",
    "fragments",
    "fragment_bitmap",
}

TOKEN_RE = re.compile(
    r"""//[^\n]*|"(?:\\.|[^"\\])*"|/\*.*?\*/""",
    re.DOTALL,
)


def strip_comments_and_strings(source: str) -> list[str]:
    """Replace comments and string literals with spaces while preserving line numbers."""

    def repl(match: re.Match[str]) -> str:
        text = match.group()
        return "\n" * text.count("\n")

    return TOKEN_RE.sub(repl, source).split("\n")


def strip_cfg_test_blocks(lines: list[str]) -> list[str]:
    """Blank out `#[cfg(test)]` items (modules/functions) while preserving line numbers."""
    out = list(lines)
    i = 0
    n = len(out)
    while i < n:
        if re.match(r"^\s*#\[cfg\(test\)\]\s*$", out[i]):
            # Skip any stacked attributes immediately following #[cfg(test)].
            j = i + 1
            while j < n and (out[j].strip() == "" or out[j].lstrip().startswith("#[")):
                j += 1
            if j < n:
                # Find the opening brace of the test mod / fn / impl and blank through its matching brace.
                brace_depth = 0
                started = False
                k = j
                while k < n:
                    line = out[k]
                    opens = line.count("{")
                    closes = line.count("}")
                    if opens > 0:
                        started = True
                    brace_depth += opens - closes
                    out[k] = ""
                    if started and brace_depth <= 0:
                        break
                    if not started and ";" in line:
                        break
                    k += 1
                i = k + 1
                continue
        i += 1
    return out


def is_test_path(rel_path: str) -> bool:
    return rel_path in TEST_ONLY_PATHS or any(
        marker in f"/{rel_path}" for marker in TEST_PATH_SUBSTRINGS
    )


def check_source(rel_path: str, source: str) -> list[tuple[int, str, str]]:
    """Return a list of `(line_no, kind, snippet)` violations for one Rust source file."""
    cleaned = strip_cfg_test_blocks(strip_comments_and_strings(source))
    violations: list[tuple[int, str, str]] = []
    raw_lines = source.splitlines()

    allow_manifest = rel_path in ALLOWLIST_MANIFEST_FRAGMENTS
    allow_sync = rel_path in ALLOWLIST_SYNC_FRAGMENT_CALLS
    allow_max_field_id = rel_path in ALLOWLIST_MANIFEST_MAX_FIELD_ID

    # Join lines for multi-line method chains like `dataset\n    .fragments()` while tracking line numbers.
    for idx, line in enumerate(cleaned):
        lineno = idx + 1
        raw = raw_lines[idx].strip() if idx < len(raw_lines) else ""

        if not allow_manifest and MANIFEST_FRAGMENTS_RE.search(line):
            violations.append((lineno, "direct manifest.fragments read", raw))

        if not allow_max_field_id and MANIFEST_MAX_FIELD_ID_RE.search(line):
            violations.append((lineno, "direct manifest.max_field_id() read", raw))

        if not allow_sync:
            # Check single-line calls and simple `.method()` continuations on the current line.
            check_text = line
            if re.match(r"^\s*\.", line) and idx > 0:
                prev = cleaned[idx - 1].rstrip()
                if prev:
                    check_text = prev + " " + line.lstrip()
            for m in SYNC_CALL_RE.finditer(check_text):
                recv = m.group("recv")
                method = m.group("method")
                args = m.group("args").strip()
                # Skip builder setters like `.fragments(vec![...])` and PyCompactionTask `.fragments(py)`.
                if method in ZERO_ARG_ONLY_METHODS and args:
                    continue
                # Skip known non-Dataset receivers (`segment.fragment_bitmap()`, `cache.get_fragment(...)`, etc.).
                if recv in {"segment", "coverage", "cache", "inner"}:
                    continue
                violations.append((lineno, f"sync fragment call `.{method}()`", raw))

    return violations


def scan_repo(
    repo_root: Path, roots: tuple[str, ...] = DEFAULT_SCAN_ROOTS
) -> list[str]:
    errors: list[str] = []
    for root_rel in roots:
        root_path = repo_root / root_rel
        if not root_path.exists():
            continue
        for rs_file in sorted(root_path.rglob("*.rs")):
            rel = rs_file.relative_to(repo_root).as_posix()
            if is_test_path(rel):
                continue
            source = rs_file.read_text(encoding="utf-8")
            for lineno, kind, snippet in check_source(rel, source):
                errors.append(f"{rel}:{lineno}: {kind}: {snippet}")
    return errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--repo-root",
        type=Path,
        default=Path(__file__).resolve().parent.parent,
        help="Repository root to scan (default: parent of ci/)",
    )
    args = parser.parse_args(argv)
    errors = scan_repo(args.repo_root)
    if errors:
        print(
            "Found disallowed direct manifest.fragments reads or synchronous fragment calls in shipped code:",
            file=sys.stderr,
        )
        for err in errors:
            print(f"  {err}", file=sys.stderr)
        print(
            "\nResolve fragments asynchronously through TableView (`load_all_fragments`, "
            "`load_fragment_bitmap`, `load_fragment`, `load_fragments`, `load_file_fragment`, `load_file_fragments`) instead.",
            file=sys.stderr,
        )
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
