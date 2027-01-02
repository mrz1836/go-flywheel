<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Conventions

The rules a contributor inherits rather than re-derives. Each is a pattern the codebase already holds
across its whole surface; this file states it once so the next change extends it instead of inventing a
sibling. None of these is a matter of taste — each has a reason, and the reason is what tells you when a
new case belongs under the rule and when it is genuinely different.

<br>

## Error and log prefixes: `jobs:` and `flywheel:`

Every error string and log message, but for one error below, carries one of two prefixes, and which one is not
a coin flip — it names *what kind of operation is speaking*.

- **`jobs:`** is the hot runtime path a job travels: the driver's claim / enqueue / finalize, the
  runner's dispatch and its poll-backoff, limiter-gate, and heartbeat log lines, the scheduler's lease
  sweep and expiry pass, and the sentinels a job's own lifecycle raises (`ErrAlreadyEnqueued`, `ErrUnknownKind`,
  `ErrMissingKind`, the runner/scheduler config-validation errors, the worker-panic error).
- **`flywheel:`** is everything out of band of that path — the library and schema operations a host runs around the
  queue rather than through it, and a `Node`'s own lifecycle and registry: `Migrate` / `InstallIndexes` /
  `InstallStorageParameters`, the audit and health reads, `SeedRun`, `Replay*`, retention, a
  `TokenBucket`'s construction, the rules of limits, driver and pragma construction, and the library-level sentinels (`ErrValidation`,
  `ErrUnsupportedDialect`, `ErrIndexDrift`, `ErrSQLitePragma`, `ErrFollowUpLimit`).

The dividing line is the operation, not the file: a file that does both (`internal/core/errors.go`,
`internal/core/scheduler.go`, `internal/core/driver_sqlite.go`) carries both prefixes, one per operation.
When you add a message, ask which of the
two an operator would `grep` for — a job stuck in the runtime, or a schema/admin task — and match it.

**One error has neither, on purpose.** A write on SQLite that waited too long for another one of its own process
fails with `database is locked (5) (SQLITE_BUSY): …` (`sqliteBusyError`). It reads as SQLite's own error does, text and
code, so that a caller handles one case ([`COMPATIBILITY.md`](COMPATIBILITY.md#what-is-covered)). A call of the
runtime that fails with it still puts its own prefix in front.

**These strings are an observable contract, not decoration.** Tests match on the literal prefix and
operators `grep` production logs by it. Change one deliberately, as you would any observable behavior —
never as a tidy-up. A rename that touches the strings and their matchers is a feature change with its
own release note, not polish.

<br>

## Sentinel errors: `Err` + PascalCase

Every exported error value is a package-level `var` named `Err` followed by PascalCase (`ErrJobTerminal`,
`ErrReplayUnbounded`, `ErrSQLitePragma`), constructed with `errors.New` or a wrapping `fmt.Errorf`, and
documented with a comment that opens with its name and says what condition it reports. Callers match with
`errors.Is`; the message prefix follows the rule above. An unexported sentinel used only within the
package is the same shape with a lowercase `err` lead (`errRunnerNeedsDB`).

<br>

## Optional configuration: `…WithOptions` plus a `…Opts` struct

A call that takes options ships as a pair: a plain constructor with the common signature and a
`…WithOptions` variant that takes a `…Opts` struct — `RetryJob` / `RetryJobWithOptions` + `RetryOpts`,
`Migrate` / `MigrateWithOptions` + `MigrateOpts`, `InstallIndexes` / `InstallIndexesWithOptions` +
`IndexOpts`, `NewSQLiteDriver` / `NewSQLiteDriverWithOptions` + `SQLiteOpts`,
`DeleteFinishedJobs` / `DeleteFinishedJobsWithOptions` + `RetentionOpts`, `Sweep` / `SweepWithOptions` +
`SweepOpts`, `ExpireJobs` / `ExpireJobsWithOptions` + `ExpireOpts`.

**The `…Opts` struct documents its zero value in a sentence.** A reader must be able to tell what
`Opts{}` does without reading the constructor — every field is optional and the zero value is the safe,
common default, stated in the struct's doc comment (`RetentionOpts`, `IndexOpts`, `DriverOpts`,
`MigrateOpts`, `RetryOpts`, `SQLiteOpts` all carry the line). The plain constructor is exactly the
`…WithOptions` call with the zero struct.

<br>

## The Postgres test mirror: `*_pg_test.go`, `Test…Postgres`

A behavior that must be proven against real PostgreSQL — anything depending on row locks and `SKIP LOCKED`,
a partial index's plan, a real concurrent claim, or a server-side count — lives in a `*_pg_test.go` file
in a function suffixed `Postgres` (`TestParentScopedControlsPostgres`,
`TestInstallStorageParametersReachesAHostOwnedSchemaPostgres`). The file has the `integration` build tag, and
its tests run against `FLYWHEEL_TEST_DATABASE_URL`. The SQLite-backed unit test of the same behavior keeps the
plain name, has no tag, and runs everywhere.

**The name decides whether CI runs the test.** CI's PostgreSQL job selects tests by name, because `go test`
can't select them by build tag. So every test, fuzz test and example in a file with the `integration` tag has
`Postgres` or `PG` in its name, and a new one ends in `Postgres`: the job would leave out one that has neither.
`TestIntegrationTestsAreNamedForPostgres`, in `internal/docstest`, fails on such a name. It also fails on a test
file without the tag that reads `FLYWHEEL_TEST_DATABASE_URL`, or that uses a helper of `flywheeltest` or
`internal/testkit` with `Postgres` in its name, so a new helper that needs a server has it. The helpers have no tag, so
that any program's tests can call them. Without this check, a test in such a file would compile, skip itself where there
is no server, and run in the PostgreSQL job only if it happened to have the name.

<br>

## No local index DDL in tests — source it from `IndexSet`

A test that needs the runtime's indexes reads them from `flywheel.IndexSet(dialect)`, never a
hand-copied `CREATE INDEX` string. A literal copy is a second definition that drifts silently from the
one the runtime installs — exactly the failure mode the definition-level reconciliation exists to catch,
reintroduced in the test that is meant to guard against it. Source the DDL from the one place that owns
it, and a re-keyed index updates every test that asserts on it for free.

The exception is an index that the runtime has retired. `IndexSet` has it no more, so the upgrade tests keep its DDL as the
last release that had it wrote it, in `retiredIndexes` (`holds_upgrade_test.go`).

<br>

## Retained public seams

An exported symbol the runtime no longer routes through in production is **kept and justified, or removed;
never silently left to rot**. Removing it from a public interface is a breaking change, so it waits for a
release that makes one ([the compatibility policy](COMPATIBILITY.md#what-a-release-may-change)). Until then it
carries a comment stating that production routes around it and what replaced it, so the decision to keep it
reads as a decision, and the next reader does not have to guess whether it is load-bearing or dead.

The same discipline covers the rest of the seams a change leaves behind. A `//nolint` directive carries
a site-specific reason after the `//` — never a bare suppression — and is removed when the reason no
longer applies. Dead unexported code is deleted, not commented out; the `unused` linter is the gate that
keeps this honest, so nothing dead survives a green lint.

<br>

## Tests speak SQL, through shared helpers

The core's tests read and write rows the way the runtime does: plain SQL on an `Executor`, never a query
builder. A builder decides parts of a statement on its own (which rows it scopes, which columns it fills in),
so a test that seeds or asserts through one can pass while the statement that ran is not the one its reader
sees. The helpers live in `internal/core/rows_test.go`:

- **Read through the shared loaders.** `loadJob`, `loadJobs`, `loadRun`, `loadRuns`, `loadAudits` and
  `loadNode` read with the runtime's own column lists and scanners, so a test cannot read a column differently
  from the runtime. A `find…` form returns `sql.ErrNoRows` for a missing row, which is what a test of the miss
  asserts.
- **Write through the shared inserters.** `createJob`, `createRun` and `createPeriodic`, and the `insert…` forms
  that fail the test on an error, apply the defaults and checks the runtime's own inserts apply and write
  every column of the row.
- **State the soft-delete scope in the statement.** A read or a count of live jobs says
  `deleted_at IS NULL`; nothing adds it for you, as nothing adds it to the runtime's own statements
  (`TestSoftDeleteInventory`).
- **Placeholders are `$n`,** as the runtime writes them; the SQLite adapter rebinds them. An `IN` list binds
  one placeholder per element (`sqlArgs.bindList`).
- **Watch statements with the hook.** Every test database the fixtures open (`*testDB`) carries a statement
  hook (`hookStatements`) that sees each statement as the runtime wrote it, a transaction's `BEGIN`, `COMMIT`
  and `ROLLBACK` included; a session (`testDB.session()`) scopes a hook to the statements sent through it.
  Outside the core, `internal/stmthook` wraps any executor the same way.

<br>

## Changing the public API

[`COMPATIBILITY.md`](COMPATIBILITY.md) is the policy; these are the patterns it leans on in the code.

- **A deprecation is a pair.** The core symbol and its root forwarder each carry a `// Deprecated:`
  paragraph naming the replacement, since godoc shows only the forwarder's. The forwarder's call is itself
  a use of a deprecated symbol, so it carries
  `//nolint:staticcheck // forwards a deprecated function under its own deprecation`. The forwarder stays
  until the removal, which deletes both.
- **An interface never gains a method.** Every exported interface is one a host implements or satisfies,
  so a new method breaks it. Add an optional interface and detect it with a type assertion, as
  `DialectProvider` extends `Executor`.
- **A new insert option can be checked in a test.** `flywheeltest.RequireEnqueued` compares it with the stored job, and
  the table in [Testing your jobs](guides/testing.md#what-is-compared) says how.
  `TestEnqueuedInsertOptionsAreAllCompared` fails on a field that is not compared.
- **A changed default, a deprecation, or a removal drafts its release-note line** in the pull request's
  description, under Impact / Risk, including how to keep the old behavior.

The [API report](COMPATIBILITY.md#the-api-report-on-every-pull-request) lists what a branch changes in
the exported API; run it before opening the pull request (see [Verifying cohesion](#verifying-cohesion)).

<br>

## Crash and outage tests: kill a real process, not a context

Two tools prove crash behavior, and each has its job.

- **The `loadtest` fault gates** (`KillWorker`, `PauseDatabase`) simulate a death or an outage by gating the
  driver in-process. They are cheap enough to run a 100,000-job drain, so they stay the tool for measured
  recovery at scale. They cannot show what only a real death or outage exposes: a goroutine that keeps a
  connection alive, a pool that hands out a dead connection, a renewal that blocks on a TCP timeout.
- **`internal/crashtest`** does the real thing: it runs a scenario in a child process, SIGKILLs the child's
  process group at a marker the child printed or stops it with SIGTERM as a deploy does, drops one process's
  PostgreSQL connections server-side, and restarts or pauses the PostgreSQL container. Use it for any claim about
  what a dead process, a stopped one or a lost connection leaves behind.
- **The soak** (`loadtest`, `-mix soak`) runs the same mechanism for long-lived processes: each worker and
  scheduler process in its own process group, a kill that is a SIGKILL of the group, and a kill that counts
  only once the process has been reaped and seen to die of that signal. It is its own supervisor rather than
  a user of `crashtest`, because its children run for hours, are restarted, log to files, and must die with
  a supervisor that crashed; see [`BENCHMARKS.md`](BENCHMARKS.md#soak-with-real-faults).

**The entry-test pattern.** There is no `TestMain`. A package that uses the harness has one entry test,
`TestCrashChild`, which registers its scenarios and calls `crashtest.RunChild(t)`. In an ordinary run
`RunChild` returns at once. The parent re-runs the test binary with `-test.run=^TestCrashChild$` and
`FLYWHEEL_CRASHTEST_SCENARIO` set, so the child is the same binary and inherits `-race` and build tags.
`crashtest.Start` puts the child in its own process group and kills the group when the test ends, so a
failing test leaves no process behind.

**Give the parent and child one database.** On SQLite, both open one WAL file by its DSN (`newCrashWALFile`, in
`internal/apitest`): an in-memory database is private to its process. On PostgreSQL,
`flywheeltest.NewPostgresIsolatedDSN` returns the DSN of a fresh schema for both to open. Tag a child's
connections with `crashtest.WithAppName` so `crashtest.DropConnections` can cut them without touching the
test's own.

**Environment variables.**

| Variable | Meaning |
|---|---|
| `FLYWHEEL_TEST_DATABASE_URL` | The PostgreSQL server the integration suite uses. |
| `FLYWHEEL_REQUIRE_POSTGRES` | Turns a missing `FLYWHEEL_TEST_DATABASE_URL` from a skip into a failure. |
| `FLYWHEEL_TEST_PG_CONTAINER` | The Docker container running that server. Without it, the restart and pause tests skip. |
| `FLYWHEEL_TEST_POOLER_URL` | A transaction-mode connection pooler (PgBouncer with `pool_mode = transaction`) in front of a PostgreSQL server. Without it, the test of the wake-up listener's probe behind a pooler skips. |
| `FLYWHEEL_CRASHTEST_SCENARIO` | Set by the harness on a child. Never set it by hand. |
| `FLYWHEEL_LOADTEST_DATABASE_URL` | The PostgreSQL server the load harness and the soak use; their database-backed tests skip without it. |
| `FLYWHEEL_SOAK_CHILD` | Set by the soak on its worker and scheduler processes. Never set it by hand. |

Restarting or pausing the server cuts every connection to it, so set `FLYWHEEL_TEST_PG_CONTAINER` only for a
run of those tests alone, not for `go test ./...`, whose packages run in parallel against the same server.

**Never simulate a crash by cancelling a context.** That is a stop in good order: the runner records each attempt that
ends, and hands its job back to the queue. A crash is a process that stops without running any of its own code, and
only a signal the process cannot catch does that.

**Wait on the database, not the clock.** To wait for a lease to run out, poll the sweep or the row, not
`time.Sleep(lease)`. Keep each test's lease short (a couple of seconds) and give `WaitFor` a generous deadline
(about 30 seconds), because a child built with `-race` takes a second or more to start.

<br>

## OpenTelemetry stays in `flywheelotel`

`flywheelotel` is the one package that imports OpenTelemetry, so a host that does not import it compiles none
of OpenTelemetry. Two tests hold the line, and a change that crosses it fails them rather than a review:

- `TestCoreImportsNoOpenTelemetry`, at the root, fails when any other package of the module, or any test,
  under any build tag, comes to depend on OpenTelemetry or on `flywheelotel`.
- `TestPackageImportsOnlyTheOpenTelemetryAPI`, in `flywheelotel`, fails when the package itself comes to
  depend on an OpenTelemetry SDK or exporter. Its tests may use the SDK; the host chooses the one it runs.

Code that needs a span or a metric from outside `flywheelotel` reaches it through a seam the host wires,
as `Observer`, `Middleware` and `InsertHook` are, not through an import.

<br>

## The operator API's document is generated

`opsapi/openapi.json`, the OpenAPI document the operator API serves, is generated, never edited: from the
route table in `opsapi/routes.go`, from the types each route returns and each write takes (the request
types in `opsapi/bodies.go`), and from their godoc in `internal/core` and `opsapi`. A request field with no
comment of its own is described by the core option it fills, through the twin map in
`opsapi/openapi_test.go`, so its meaning is written once. `TestOpenAPIDocumentIsCurrent` holds the
committed file to a fresh generation, so a change to a route, or to a field, a JSON tag or a field's comment
on a type a route returns or takes, fails it until the file is regenerated:

```bash
FLYWHEEL_UPDATE_GOLDEN=1 go test -run TestOpenAPIDocumentIsCurrent ./opsapi/
```

Read the diff, and commit it with the change. A renamed JSON tag shows there as a renamed property, which
is a breaking change to the HTTP API ([`COMPATIBILITY.md`](COMPATIBILITY.md#what-is-covered)).

The package is built only on the standard library and the root package's public API, never `internal/`, so
every route is a public read or control and mounting it adds no dependency. `TestPackageImportsOnlyTheStandardLibrary`,
in `opsapi`, holds that line.

<br>

## No database driver in the library

SQLite is a first-class dialect, but the library imports no SQLite driver: a program that uses only
PostgreSQL should not link a SQLite engine, and a program that uses SQLite already imports the driver it
opens the database with. Only the packages that open a database themselves import one: `flywheeltest`,
the CLI (`cmd/flywheel`) and the examples. A test that needs another driver lives in a test-only package
of its own, as the modernc.org/sqlite tests do in `internal/modernctest`: modernc registers the same
driver name as glebarez, so the two can't share a test binary.

`TestCoreImportsNoSQLiteDriver`, at the root, holds the line. It fails when any other package of the
module comes to depend on a known SQLite driver, directly or through a dependency, and names the import
that brings it in. Code that needs something from a SQLite connection asks the executor itself (its dialect,
`dialectOf`, through `DialectProvider`; a `PRAGMA` query), never a driver's types.

`TestCoreImportsNoPostgresDriver` does the same for PostgreSQL: a program that uses only SQLite links no pgx.
The packages that open or adapt PostgreSQL themselves import it: `pgxexec`, `flywheeltest`, the CLI, the
`dashboard-api` and `fair-customers` examples, and `internal/testkit`, which only tests and `flywheeltest` use.

<br>

## Changing the schema

A schema change is a new numbered file in both `internal/core/migrations/postgres` and
`internal/core/migrations/sqlite`, under the same name, together with the field on the row struct. It is
never an edit to a released file: every database that applied the file would refuse the next `Migrate`
([`DATABASE.md`](DATABASE.md#the-schema-in-sql-files)). Keep it additive, a new table or a column that is
nullable or has a default, so the previous release's binaries keep working on the migrated database. The
expected catalogs generated from the files (below) are what the schema is held to:
`TestExpectedCatalogsMatchTheSchemaFiles` and its PostgreSQL mirror fail when what the files build differs
from them, and `TestMigrationTreesMatchAcrossDialects` holds the two directories to one list of names.
Indexes still go in `IndexSet`.

**One file is not additive: `0004_continuations.sql`.** It converts `jobs.barrier_kind` and `jobs.barrier_spec` into
`on_children_end`, and drops them. An older release can't run beside one that reads the new columns, whether the old ones
stay or not: the jobs it ends enqueue nothing that follows them, and nobody sees an error. A change that needs the same
owes the same: a conversion in the file that can run twice, a BREAKING release note that says to stop every process
first, and the reason in [`COMPATIBILITY.md`](COMPATIBILITY.md#the-schema). It also owes an answer to the older release
that comes back, whose `Migrate` adds the dropped columns again: a startup check that refuses the database, and a `Migrate`
that runs the conversion once more (`internal/core/schema_obsolete.go`).

**The files are published to hosts' own tools, byte for byte** (`Migrations`, `flywheel schema export`), so
write each one to run under any of them:

- **End every statement at a semicolon that ends its line, and keep comments between statements.** goose,
  without annotations, splits a file only at such a semicolon and drops comment lines, and
  `TestSchemaFilesSplitAtLineEnds` fails on a file it would split differently from the runtime.
- **Nothing that refuses a transaction.** goose and golang-migrate run each file in one, so `CREATE INDEX
  CONCURRENTLY`, `VACUUM` and the like stay out; an index goes in `IndexSet`.
- **Clean under squawk.** The contract-checks workflow lints the PostgreSQL files with
  [squawk](https://github.com/sbdchd/squawk) (`magex migrations:lint`), so a statement that would lock a
  live table longer than it must fails the pull request that adds it.

Each schema file has an expected catalog beside it, `internal/core/catalogs/<dialect>/NNNN_slug.json`: what
the database's catalog reads back once the files up to that one are applied, which `InspectSchema` and the
startup check compare a database with. Generate the new file's on both dialects, never by hand:

```bash
FLYWHEEL_UPDATE_GOLDEN=1 go test -run 'TestExpectedCatalogsMatchTheSchemaFiles$' ./internal/core/
FLYWHEEL_UPDATE_GOLDEN=1 FLYWHEEL_REQUIRE_POSTGRES=1 \
  go test -tags=integration -run 'TestExpectedCatalogsMatchTheSchemaFilesPostgres' ./internal/core/
```

Read the diff: the new columns, and nothing else, should appear. An earlier version's catalog never changes,
any more than its file does.

<br>

## Changing the core's SQL

The runtime's SQL is written out by hand and runs on the executor the caller passes; no ORM builds a
statement or begins a transaction. [`DATABASE.md`](DATABASE.md#changing-the-cores-sql) has the rules each
change follows: behavior-preserving, tests unchanged, everything a statement relies on written out in it,
transactions opened through `inTx`, and the statements counted and explained. Two tests hold the line across
every change: `TestSoftDeleteInventory`, which lists every SQL string naming the `jobs` table with its
soft-delete decision, and `TestSQLiteTimestampsGolden`, which pins the stored text of every SQLite time
column.

<br>

## Brand

- **Name:** go-flywheel, in lower case. The command is `flywheel`.
- **Tagline:** *Durable background jobs for Go, in the database you already run.* It is `brand.Tagline`, and a test
  holds the README, the docs index, the package documentation and the CLI to it.
- **Color:** cobalt, `#1D5BFF`. Green, red and yellow mean a job's state, so they are never decoration.
- **Claims** are about flywheel only. Naming another project's limits goes stale with its next release.

The logo, diagrams and icons in `.github/IMAGES/` are drawn by [`internal/brand`](../internal/brand), which holds the
colors for both of GitHub's themes. Change the code, never the files, then:

```bash
FLYWHEEL_UPDATE_GOLDEN=1 go test ./internal/brand/
```

That needs `rsvg-convert`, from librsvg, for the PNG. The share image is the exception: it is artwork in the style of the
author's other projects, and its tagline is shorter so that it fits. After replacing it, upload it under the
repository's Settings, Social preview: GitHub does not read it from the repository.

## Verifying cohesion

Three checks prove that the docs, the godoc and the code agree.

**The fast, doc-focused gate — `scripts/cohesion-check.sh`.** Run it from anywhere; it resolves every
relative link and `#anchor` in the READMEs, `CLAUDE.md` and every page under `docs/` (there is no one-liner
for the anchor half — it computes GitHub heading slugs), re-runs the voice grep over the README, the docs
index and the guides, and the hygiene grep, renders godoc per package, and builds the examples. It encodes
two `go doc` traps, because both look right and neither works:

- `go doc ./...` is invalid — `go doc` rejects the wildcard (*too many periods*). Use a per-package
  loop: `go doc .` (the facade), then `go doc ./internal/core` and `./internal/node` (the implementation
  behind it), then `./config`, `./observers`, `./flywheelotel`, `./flywheeltest`, `./opsapi`, `./pgxexec`,
  `./workers`, `./cmd/flywheel`.
- `go doc` has no build-tag support (no `-tags` flag, and `GOFLAGS=-tags` is ignored), so it cannot
  reach a package that is entirely behind a build tag. The `loadtest` package is proven with
  `go build -tags=loadtest ./loadtest/...` instead.

```bash
./scripts/cohesion-check.sh                        # links + voice/hygiene greps + godoc + examples + lint
COHESION_SKIP_LINT=1 ./scripts/cohesion-check.sh   # skip the slow golangci-lint passes
```

**The doc tests.** `go test ./internal/docstest/` holds [the index](README.md) to the pages that
exist, the README's table to the guides, and every marked Go block to code that compiles. A block after a
`<!-- snippet:NAME -->` line equals the region between `// snippet:NAME` and `// end snippet` in the page's
test file: `runbook_test.go` for the runbook, `guide_some_page_test.go` for `docs/guides/some-page.md`. A guide's
block that shows a file's imports goes in `guide_some_page_imports_test.go` instead, where the formatter can't
merge them with others.
`upgrading_test.go` and `database_test.go` do the same for the upgrade guide and `DATABASE.md`, and
`testing_failures_test.go` holds the failures the testing guide shows to what the helpers print.
`internal/core/docs_counts_test.go` holds the schema guide's tables and indexes to the code, and
`cmd/flywheel/config_test.go` loads every `yaml` block in the docs.

**The full gate — `magex` is the authority.** The doc gate does not replace the build/test gate CI runs:

```bash
magex format:fix && magex lint && magex vet && magex test    # then: magex test:race
# Lint under every build tag (what magex lint covers):
golangci-lint run ./...
golangci-lint run --build-tags=integration ./...
golangci-lint run --build-tags=loadtest ./loadtest/...
# The PostgreSQL tests, against a local server (magex test:race has run the others):
export FLYWHEEL_TEST_DATABASE_URL="postgres://$USER@localhost:5432/flywheel_test?sslmode=disable"
export FLYWHEEL_REQUIRE_POSTGRES=1
go test -tags=integration -race -count=1 -run 'Postgres|PG' ./...
# The secret scan CI runs — gitleaks specifically, not the full `go-pre-commit run lint`,
# which fails on this repo by a known pre-existing rss_*.go GOOS collision, unrelated to any change:
go-pre-commit run gitleaks --all-files
# The public API report CI posts on every pull request, against the latest release tag:
./scripts/api-compat.sh "$(git describe --tags --abbrev=0 --match 'v[0-9]*')"
```

After `magex format:fix`, check `git status` and revert any reformatted committed JSON or snapshot churn
that is not part of your change — it reformats benchmark reports it should not touch.
