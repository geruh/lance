# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors
# Input files are tab-separated (target, full test name, outcome) with no header.
BEGIN { FS = "\t" }
NF != 3 || ($3 != "ok" && $3 != "FAILED") {
    print "INVALID", FILENAME, FNR, $0
    invalid++
    next
}
{
    key = $1 "/" $2
}
NR == FNR {
    if (key in expected) {
        print "DUPLICATE BASELINE", key
        invalid++
    }
    expected[key] = $3
    total++
    next
}
{
    if ((key in seen) || !(key in expected)) {
        print ((key in seen) ? "DUPLICATE RESULT" : "UNREGISTERED"), key
        invalid++
        next
    }
    seen[key] = 1
    if ($3 == "FAILED") {
        if (expected[key] == "ok") {
            print "REGRESSION", key
            regression++
        } else {
            print "FAILING", key
            failing++
        }
    } else {
        passed++
        if (expected[key] == "FAILED") {
            print "NOW PASSING", key
            fixed++
        }
    }
}
END {
    for (item in expected) {
        if (!(item in seen)) {
            print "MISSING", item
            missing++
        }
    }
    printf "Expected %d | passed %d (newly passing %d) | still failing %d | regressions %d | missing %d | invalid %d\n", total, passed, fixed, failing, regression, missing, invalid
    if (!total || invalid || missing || regression) exit 2
    if (failing) exit 1
}
