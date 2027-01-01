# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
"""Unit tests for ci/check_fragment_access.py."""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_fragment_access as checker


def test_catches_direct_manifest_fragments():
    src = """
    pub async fn bad(dataset: &Dataset) {
        for f in dataset.manifest.fragments.iter() {
            let _ = f;
        }
    }
    """
    violations = checker.check_source("rust/lance/src/example.rs", src)
    assert len(violations) == 1
    assert violations[0][0] == 3
    assert "manifest.fragments" in violations[0][1]


def test_catches_sync_fragment_calls_including_multiline():
    src = """
    pub async fn bad(dataset: &Dataset) {
        let _ = dataset.get_fragments();
        let _ = dataset.get_fragment(0);
        let _ = dataset
            .fragments();
        let _ = dataset.fragment_bitmap();
        let _ = dataset.find_fragment(1);
    }
    """
    violations = checker.check_source("rust/lance/src/example.rs", src)
    methods = [v[1] for v in violations]
    assert len(methods) == 5
    assert any("get_fragments" in m for m in methods)
    assert any("get_fragment" in m for m in methods)
    assert any("fragments" in m for m in methods)
    assert any("fragment_bitmap" in m for m in methods)
    assert any("find_fragment" in m for m in methods)


def test_ignores_cfg_test_and_comments_and_non_dataset_receivers():
    src = """
    // dataset.manifest.fragments and dataset.get_fragments() in comments are fine.
    pub fn ok(segment: &IndexSegment, builder: IndexBuilder) {
        let _ = segment.fragment_bitmap();
        let _ = builder.fragments(vec![0, 1]);
    }

    #[cfg(test)]
    mod tests {
        fn helper(dataset: &Dataset) {
            let _ = dataset.manifest.fragments.len();
            let _ = dataset.get_fragments();
        }
    }
    """
    violations = checker.check_source("rust/lance/src/example.rs", src)
    assert violations == []


def test_catches_direct_manifest_max_field_id():
    src = """
    pub fn bad(dataset: &Dataset) -> i32 {
        let a = dataset.manifest.max_field_id();
        let b = dataset.manifest().max_field_id();
        let c = dataset.schema().max_field_id().unwrap_or(-1);
        a + b + c
    }

    #[cfg(test)]
    mod tests {
        fn ok(dataset: &Dataset) -> i32 {
            dataset.manifest.max_field_id()
        }
    }
    """
    violations = checker.check_source("rust/lance/src/example.rs", src)
    assert len(violations) == 2
    assert [v[0] for v in violations] == [3, 4]
    assert all("manifest.max_field_id()" in v[1] for v in violations)


def test_repo_passes_cleanly():
    repo_root = Path(__file__).resolve().parent.parent
    errors = checker.scan_repo(repo_root)
    assert errors == [], "\n".join(errors)


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_") and callable(fn):
            fn()
