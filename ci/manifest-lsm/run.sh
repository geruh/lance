#!/bin/sh
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
set -eu
cd "$(dirname "$0")/../.."
here="$PWD/ci/manifest-lsm"
out=$(mktemp -d "${TMPDIR:-/tmp}/lance-manifest-lsm.XXXXXXXX")
echo "Evidence directory $out"
export LC_ALL=C CARGO_TERM_COLOR=never
export REVIEW_WIDE_PACK=1 AI_REAL_GROUPS=100 AI_REAL_EXTRA=64
{
    git rev-parse HEAD
    git status --short
    rustc --version
    cargo --version
    echo "REVIEW_WIDE_PACK=$REVIEW_WIDE_PACK AI_REAL_GROUPS=$AI_REAL_GROUPS AI_REAL_EXTRA=$AI_REAL_EXTRA"
} > "$out/revision.txt"
cp "$here/cases.tsv" "$out/baseline.tsv"
: > "$out/observed.tsv"
: > "$out/execution-errors.txt"

run_suite() {
    package=$1
    target=$2
    log="$out/$target.log"
    echo "Running $target"
    code=0
    cargo test --profile ci --locked -p "$package" --test "$target" -- --test-threads=1 --color never > "$log" 2>&1 || code=$?
    # Use only libtest's per-case lines. A failed build or truncated run cannot pass.
    awk -v suite="$target" 'BEGIN {OFS="\t"}
        /^test [^ ]+ \.\.\. / {print suite, $2, $4}
    ' "$log" >> "$out/observed.tsv"
    if ! grep -Eq '^test result: (ok|FAILED)\. .* 0 ignored; 0 measured; 0 filtered out;' "$log" ||
       { [ "$code" -ne 0 ] && ! grep -q '^test result: FAILED\.' "$log"; }; then
        echo "$target exited $code without a complete test run. See $log" >> "$out/execution-errors.txt"
    fi
    grep '^test result: ' "$log" || tail -n 8 "$log"
}

# Keep going after a failing target so the next suite cannot disappear.
run_suite lance manifest_lsm_dataset
run_suite lance-table manifest_lsm_compaction
run_suite lance manifest_lsm_publication
run_suite lance manifest_lsm_reads
status=0
awk -f "$here/check.awk" "$out/baseline.tsv" "$out/observed.tsv" > "$out/summary.txt" || status=$?
if [ -s "$out/execution-errors.txt" ]; then
    cat "$out/execution-errors.txt" >> "$out/summary.txt"
    status=2
fi
cat "$out/summary.txt"
echo "Evidence directory $out"
exit "$status"
