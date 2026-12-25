#!/usr/bin/env bash
#
# postgres-tests-ran.sh — check that every PostgreSQL test passed in a CI run.
#
# Usage:
#   scripts/postgres-tests-ran.sh <log> [<left out>]
#
# <log> is the output of `go test -v`. <left out> names the tests that run
# somewhere else, separated by |, as go test's -skip takes them.
#
# CI picks the PostgreSQL tests by name (`go test -run`), and a test that a
# pattern misses, or that skips itself, leaves the run green. So this reads the
# names from the source instead: every test in a file with the integration
# build tag must have reported PASS. It exits 1 and names each one that didn't.

set -euo pipefail

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ]; then
    printf 'usage: %s <log> [<left out>]\n' "$0" >&2
    exit 2
fi

# One sort order for sort and comm, whatever the machine's language.
export LC_ALL=C

passed="$({ grep -oE '^--- PASS: [A-Za-z0-9_]+' "$1" || true; } | sed 's/^--- PASS: //' | sort)"

cd "$(dirname "${BASH_SOURCE[0]}")/.."
in_source="$(git grep -lzE '^//go:build .*integration' -- '*_test.go' |
    xargs -0 grep -hoE '^func Test[A-Za-z0-9_]*\([a-z_]+ \*testing\.T\)' |
    sed -E 's/^func ([A-Za-z0-9_]+).*/\1/' | grep -vxE "${2:-^$}" | sort)"

missing="$(comm -23 <(printf '%s\n' "${in_source}") <(printf '%s\n' "${passed}"))"
if [ -n "${missing}" ]; then
    while read -r name; do
        echo "::error::${name} needs PostgreSQL and did not report PASS: it failed, skipped itself, or the -run pattern misses it."
    done <<<"${missing}"
    exit 1
fi
echo "All $(printf '%s\n' "${in_source}" | wc -l | xargs) tests that need PostgreSQL passed."
