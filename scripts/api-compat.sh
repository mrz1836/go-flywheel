#!/usr/bin/env bash
#
# api-compat.sh — report how the public Go API differs from earlier versions.
#
# Usage:
#   scripts/api-compat.sh <base>...
#
# Each <base> is a git ref (a tag, a branch, a commit, HEAD^1), optionally
# given its own heading as "<title>=<ref>"; the heading is "Since <ref>"
# otherwise. The script compares the exported API of the working tree,
# uncommitted edits included, with each base, and prints a Markdown report on
# stdout: the incompatible changes per package, then the compatible ones.
# docs/COMPATIBILITY.md is the policy the report is read against.
#
#   scripts/api-compat.sh v0.43.0
#   scripts/api-compat.sh "This pull request=HEAD^1" v0.43.0
#
# It reports and never judges: it exits 0 whatever it finds. It exits 1 when
# it cannot produce a report (a ref that does not resolve, a tree that does not
# load, the tool failing to install), so a broken run never reads as "no
# changes", and 2 on a usage error. Under GitHub Actions, a base with
# incompatible changes also gets a warning annotation.
#
# Run it from anywhere; it cd's to the repo root. Each base is extracted with
# `git archive` into a temporary directory, so it needs no worktree and leaves
# nothing behind.

set -euo pipefail

# The comparison is golang.org/x/exp/cmd/apidiff. Dependabot cannot see this
# pin, so bump it by hand. CI builds it with GOTOOLCHAIN=local, so the
# version's go.mod, and those of its dependencies, must not need a newer Go
# than this module's own go line.
readonly APIDIFF_VERSION=v0.0.0-20261210151726-b1bff2ab1152

usage() {
    printf 'usage: %s <base>...   (each <base> a git ref, or <title>=<ref>)\n' "$0" >&2
    exit 2
}

die() {
    printf 'api-compat: %s\n' "$*" >&2
    exit 1
}

[ "$#" -ge 1 ] || usage

cd "$(dirname "$0")/.." || exit 2
root=$(pwd)

# ---------------------------------------------------------------------------
# Resolve every base before doing any work, so a mistyped ref fails in a
# second rather than after the first comparison.
# ---------------------------------------------------------------------------
titles=()
refs=()
shas=()
for arg in "$@"; do
    case $arg in
    *=*)
        title=${arg%%=*}
        ref=${arg#*=}
        ;;
    *)
        title="Since $arg"
        ref=$arg
        ;;
    esac
    if [ -z "$title" ] || [ -z "$ref" ]; then
        usage
    fi
    if ! sha=$(git rev-parse --verify --quiet "$ref^{commit}"); then
        die "'$ref' does not name a commit here. A tag needs the tags fetched: a shallow clone has none, so check out with fetch-depth 0."
    fi
    titles+=("$title")
    refs+=("$ref")
    shas+=("$sha")
done

work=$(mktemp -d "${TMPDIR:-/tmp}/api-compat.XXXXXX")
trap 'rm -rf "$work"' EXIT

GOBIN="$work/bin" go install "golang.org/x/exp/cmd/apidiff@$APIDIFF_VERSION" ||
    die "could not install apidiff $APIDIFF_VERSION"
apidiff="$work/bin/apidiff"

# An older base keeps flywheeltest's PostgreSQL helpers, which are public API,
# behind the integration tag: without it here, they would read as added since.
# Each tree is loaded as the module it is, never through a go.work file above it.
export GOFLAGS="${GOFLAGS:+$GOFLAGS }-tags=integration"
export GOWORK=off

# ---------------------------------------------------------------------------
# list_packages prints the packages the report covers for the tree in the
# current directory, one per line as "<kind> <import path>".
#
# "public" is every importable package: no main packages, nothing under
# internal/, no examples, no load harness.
#
# "internal" is internal/core and internal/node, which the root package
# re-exports through type aliases (DriverOpts = core.DriverOpts). apidiff
# matches a type from another package by its name alone, so a diff of the root
# package cannot see a field removed from core.DriverOpts, a field's type
# changed, or a method's signature changed: they are visible only in a diff of
# the package that declares them.
# Comparing these two is exact rather than noisy, because
# TestFacadeForwardsEveryExportedSymbol (facade_test.go) holds every symbol they
# export reachable through the root package, apart from the names its
# facadeExempt lists, so all of it but those names is public.
# ---------------------------------------------------------------------------
list_packages() {
    local module all pkg
    module=$(go list -m)
    all=$(go list -f '{{if ne .Name "main"}}{{.ImportPath}}{{end}}' ./...)
    printf '%s\n' "$all" | { grep -vE '/internal/|/examples/|/loadtest(/|$)' || true; } | sed 's/^/public /'
    for pkg in "$module/internal/core" "$module/internal/node"; do
        if printf '%s\n' "$all" | grep -qxF "$pkg"; then
            printf 'internal %s\n' "$pkg"
        fi
    done
}

# export_file prints where a package's export data is kept under directory $1.
export_file() {
    printf '%s/%s.x' "$1" "${2//\//_}"
}

# write_exports writes the export data of every package list_packages names,
# for the tree in the current directory, into directory $1, with the list
# itself in $1/packages.
write_exports() {
    local out=$1 kind pkg
    mkdir -p "$out"
    list_packages >"$out/packages"
    while read -r kind pkg; do
        "$apidiff" -w "$(export_file "$out" "$pkg")" "$pkg" ||
            die "could not load $pkg from $(pwd)"
    done <"$out/packages"
}

# render prints the messages in file $1 as a Markdown list, each in a code
# span, since apidiff's messages are Go types that Markdown would mangle.
render() {
    local msg
    while IFS= read -r msg; do
        case $msg in
        *'`'*) printf -- '- `` %s ``\n' "$msg" ;;
        *) printf -- '- `%s`\n' "$msg" ;;
        esac
    done <"$1"
}

# heading prints the line that introduces a package's changes.
heading() {
    if [ "$1" = internal ]; then
        printf '**`%s`**, re-exported by the root package\n\n' "$2"
    else
        printf '**`%s`**\n\n' "$2"
    fi
}

# plural prints "<n> <word>", with an s when n is not 1, and "no" for zero.
plural() {
    if [ "$1" -eq 0 ]; then
        printf 'no %ss' "$2"
    elif [ "$1" -eq 1 ]; then
        printf '%s %s' "$1" "$2"
    else
        printf '%s %ss' "$1" "$2"
    fi
}

# annotation_escape escapes a workflow command's message.
annotation_escape() {
    printf '%s' "$1" | sed -e 's/%/%25/g' | tr '\n\r' '  '
}

policy='the compatibility policy (`docs/COMPATIBILITY.md`)'
if [ -n "${GITHUB_SERVER_URL:-}" ] && [ -n "${GITHUB_REPOSITORY:-}" ] && [ -n "${GITHUB_SHA:-}" ]; then
    policy="[the compatibility policy]($GITHUB_SERVER_URL/$GITHUB_REPOSITORY/blob/$GITHUB_SHA/docs/COMPATIBILITY.md)"
fi

(
    cd "$root"
    write_exports "$work/head"
)

report="$work/report.md"
warnings="$work/warnings"
: >"$warnings"
{
    printf '# API compatibility report\n\n'
    printf 'The exported API of every public package, compared with each base below. '
    printf '`internal/core` and `internal/node` are listed too, because the root package re-exports '
    printf 'their types through aliases, and a diff of the root package cannot see inside an alias.\n'
} >"$report"

i=0
while [ "$i" -lt "${#shas[@]}" ]; do
    title=${titles[$i]}
    ref=${refs[$i]}
    sha=${shas[$i]}
    base="$work/base-$i"
    mkdir -p "$base/src"
    git archive "$sha" | tar -x -C "$base/src"
    (
        cd "$base/src"
        write_exports "$base/exports"
    )

    incompatible="$base/incompatible.md"
    compatible="$base/compatible.md"
    notes="$base/notes.md"
    : >"$incompatible"
    : >"$compatible"
    : >"$notes"
    n_incompatible=0
    n_compatible=0

    sort -u -k2,2 "$base/exports/packages" "$work/head/packages" >"$base/union"
    while read -r kind pkg; do
        old=$(export_file "$base/exports" "$pkg")
        new=$(export_file "$work/head" "$pkg")
        : >"$base/inc.txt"
        : >"$base/com.txt"
        if [ -f "$old" ] && [ -f "$new" ]; then
            "$apidiff" -allow-internal "$old" "$new" >"$base/diff.txt" ||
                die "apidiff failed on $pkg against $ref"
            # apidiff prints "Incompatible changes:" and "Compatible changes:",
            # each followed by "- <message>" lines. Anything else means the
            # format moved under a new version, and the report would be wrong.
            awk -v inc="$base/inc.txt" -v com="$base/com.txt" '
                /^Incompatible changes:$/ { s = "i"; next }
                /^Compatible changes:$/   { s = "c"; next }
                /^- / && s != "" { sub(/^- /, ""); print > (s == "i" ? inc : com); next }
                { bad = 1 }
                END { exit bad ? 3 : 0 }
            ' "$base/diff.txt" || die "unexpected apidiff output for $pkg against $ref"
        elif [ "$kind" = internal ]; then
            # Only one side has it: an older base predates the package, or the
            # package was folded away. The root package is still compared.
            if [ -f "$new" ]; then
                printf -- '- `%s` is not in `%s`, so changes to the types the root package re-exports from it are not shown here.\n' "$pkg" "$ref" >>"$notes"
            else
                printf -- '- `%s` is not in the working tree, so changes to the types the root package re-exported from it are not shown here.\n' "$pkg" >>"$notes"
            fi
        elif [ -f "$old" ]; then
            printf 'package removed\n' >"$base/inc.txt"
        else
            printf 'package added\n' >"$base/com.txt"
        fi

        if [ -s "$base/inc.txt" ]; then
            n_incompatible=$((n_incompatible + $(wc -l <"$base/inc.txt")))
            {
                heading "$kind" "$pkg"
                render "$base/inc.txt"
                printf '\n'
            } >>"$incompatible"
        fi
        if [ -s "$base/com.txt" ]; then
            n_compatible=$((n_compatible + $(wc -l <"$base/com.txt")))
            {
                heading "$kind" "$pkg"
                render "$base/com.txt"
                printf '\n'
            } >>"$compatible"
        fi
    done <"$base/union"

    {
        printf '\n## %s\n\n' "$title"
        printf 'Compared with `%s` (`%s`).\n\n' "$ref" "$(git rev-parse --short "$sha")"
        if [ "$n_incompatible" -eq 0 ]; then
            printf '**No incompatible changes**; %s.\n\n' "$(plural "$n_compatible" 'compatible change')"
        else
            printf '**%s**; %s.\n\n' "$(plural "$n_incompatible" 'incompatible change')" \
                "$(plural "$n_compatible" 'compatible change')"
            printf 'An incompatible change ships only as %s allows: ' "$policy"
            printf 'the removal of something deprecated at least one minor release earlier, '
            printf 'or a change that cannot be staged, with its shim and migration guide. '
            printf 'Either way, the pull request that makes it drafts its release-note line.\n\n'
        fi
        if [ -s "$notes" ]; then
            cat "$notes"
            printf '\n'
        fi
        if [ "$n_incompatible" -gt 0 ]; then
            printf '### Incompatible changes\n\n'
            cat "$incompatible"
        fi
        if [ "$n_compatible" -gt 0 ]; then
            printf '<details>\n<summary>%s</summary>\n\n' "$(plural "$n_compatible" 'compatible change')"
            cat "$compatible"
            printf '</details>\n'
        fi
    } >>"$report"

    if [ "$n_incompatible" -gt 0 ]; then
        printf '::warning title=API compatibility::%s\n' \
            "$(annotation_escape "$title: $(plural "$n_incompatible" 'incompatible change') to the public API. The job summary lists them.")" >>"$warnings"
    fi
    i=$((i + 1))
done

cat "$report"
if [ "${GITHUB_ACTIONS:-}" = true ]; then
    cat "$warnings" >&2
fi
