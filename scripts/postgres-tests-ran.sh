#!/usr/bin/env bash
#
# postgres-tests-ran.sh — check that every PostgreSQL test passed in a CI run.
#
# Usage:
#   scripts/postgres-tests-ran.sh <log> [<left out>]
#
# <log> is the output of `go test -v`. <left out> names the tests that this run
# leaves out on purpose, separated by |, as go test's -skip takes them.
#
# CI picks the PostgreSQL tests by name (`go test -run`), and a test that the
# pattern misses, or that skips itself, leaves the run green. So this reads the
# names from the source instead: every test in a file with the integration build
# tag must have reported PASS, and none of its cases may have skipped, since a
# test whose cases all skip still passes. It names each one that is missing, and
# exits 1.
#
# It takes any build tag that mentions integration, and any example, though go
# test runs only an example with an Output comment. The repository has neither a
# tag that excludes integration nor an example in those files; either would fail
# here, not pass unseen.

set -euo pipefail

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    printf 'usage: %s <log> [<left out>]\n' "$0" >&2
    exit 2
fi
if [ ! -s "$1" ]; then
    echo "::error::$1 is missing or empty: there is no test output to check."
    exit 1
fi

# One sort order for sort and comm, whatever the machine's language.
export LC_ALL=C

# A test's own line ends its name with a space. A case's name goes on with a /.
passed="$(sed -nE 's/^.*--- PASS: ([A-Za-z0-9_]+) \(.*/\1/p' "$1" | sort)"
skipped="$(sed -nE 's/^.*--- SKIP: ([A-Za-z0-9_]+)(\/.*)? \([0-9.]+s\)$/\1\2/p' "$1" | sort)"

cd "$(dirname "${BASH_SOURCE[0]}")/.."
in_source="$({ git grep -lzE '^//go:build .*integration' -- '*_test.go' || true; } |
    xargs -0 -r sed -nE 's/^func ((Test|Fuzz|Example)[A-Za-z0-9_]*)\(.*/\1/p' |
    { grep -vxE "${2:-TestMain}|TestMain" || true; } | sort)"
if [ -z "${in_source}" ]; then
    echo "::error::No test needs PostgreSQL: no file has the integration build tag, or every test is left out."
    exit 1
fi

failed=0
while read -r name; do
    [ -z "${name}" ] && continue
    echo "::error::${name} needs PostgreSQL and did not report PASS: it failed, skipped itself, or the -run pattern misses it."
    failed=1
done < <(comm -23 <(printf '%s\n' "${in_source}") <(printf '%s\n' "${passed}"))

while read -r path; do
    [[ "${path}" == */* ]] || continue
    grep -qxF "${path%%/*}" <<<"${in_source}" || continue
    echo "::error::${path} was skipped, and its test can still pass without it."
    failed=1
done <<<"${skipped}"

[ "${failed}" -eq 0 ] || exit 1
echo "All $(printf '%s\n' "${in_source}" | wc -l | xargs) PostgreSQL tests passed. Left out on purpose: ${2:-none}."
