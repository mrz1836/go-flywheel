<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Compatibility

What go-flywheel promises across releases: what an upgrade may change, how long a deprecated API stays,
and how a changed default is announced. A host reads it to know what an upgrade can break. A
contributor reads it to know what a change owes before it ships.

The module is on the v0 line. Go's module rules let a v0 release change anything; this module promises more
than that, as set out below.

<br>

## Contents

- [What is covered](#what-is-covered)
- [What is not covered](#what-is-not-covered)
- [What a release may change](#what-a-release-may-change)
- [Deprecating an API](#deprecating-an-api)
- [Changing a default](#changing-a-default)
- [A change that can't be staged](#a-change-that-cant-be-staged)
- [Supported versions](#supported-versions)
- [The schema](#the-schema)
- [Release notes](#release-notes)
- [The API report on every pull request](#the-api-report-on-every-pull-request)

<br>

## What is covered

- **The Go API of every package a host can import:** `flywheel` (the module root), `config`,
  `observers`, `workers`, `flywheeltest`, `flywheeltest/executortest`, `pgxexec`, `flywheelotel`, and
  `opsapi`.
  That is every exported name, its signature, its struct fields and methods, and the behavior its
  documentation states.
- **The columns [the data contract](INTEGRATING.md#tables-and-columns) lists as stable** for direct SQL.
- **The CLI's commands, flags and config keys,** the `${secret:NAME}` form of a reference, which stored jobs hold, and the
  field names of its `--json` output.
- **The operator API's `/v1`:** its routes and their methods, their actions, query parameters and request
  body field names, its error codes, the success status of each write, and the field names of its
  responses, which are the JSON tags of the types it serves. Within `/v1` they change only by addition;
  renaming a served type's JSON tag, or a body field, is a breaking change to it. A body field the server
  does not know is refused, so a client sends a new field only to a server that lists it.
- **Metric names and their labels:** the Prometheus names in `observers`, and the OpenTelemetry instrument
  names and attribute keys in `flywheelotel`.
- **The [`jobs:` and `flywheel:` prefixes](CONVENTIONS.md#error-and-log-prefixes-jobs-and-flywheel)** of
  error and log messages, and the `Err` sentinels callers match with `errors.Is`. Operators `grep` for the
  prefixes, and code branches on the sentinels. One error has neither prefix nor sentinel: on SQLite, a write that waited
  too long for another one of its process reads as SQLite's own, `database is locked`, and its `Code()` method returns
  `SQLITE_BUSY`, so that code handles one case.

<br>

## What is not covered

- **`internal/`.** Go forbids importing it from outside the module. Everything a host can reach of it, it
  reaches through the root package, which is covered.
- **The `loadtest` package and the programs under `examples/`.** They are tools and illustrations, not
  APIs.
- **The CLI's human-readable output:** table layouts, column widths, wording. A script reads `--json`.
- **Message text after the prefix.** The prefix and the sentinel are the contract; the sentence after
  them may be reworded to say something more clearly. So may what a `flywheeltest` check prints when it fails.
- **Index names and shapes, and the columns the data contract does not list.**

**What "compatible" means for Go code.** As with Go's own compatibility promise, a few uses of an API can
break in a release that is compatible by these rules. Avoid them in code that should upgrade cleanly:

- **An unkeyed struct literal,** one that lists values without field names, stops compiling when a field
  is added. Name the fields: `flywheel.RetryOpts{Force: true}`.
- **Embedding one of this module's types** in your own, or **a dot import**, can collide with a field,
  method or name a release adds.
- **Code that depends on a type's exact layout or method set** through reflection or `unsafe`.
- **A list of your own of every job state, outcome or end reason,** or a `switch` over one without a `default`. A release can
  add one, if possible only for a feature that you turn on. `TerminalStates` and `NonTerminalStates` list the states, and
  [the data contract](INTEGRATING.md#tables-and-columns) says how to ask in SQL whether a job has finished.

**Interfaces never gain a method.** Every exported interface in this module is one a host implements, or
satisfies with a value of its own: `Worker` and the optional interfaces a worker may add (`Retryable`,
`Classifier`, `Defaults`, `Timeouter`, and the rest), `Observer`, `observers.MetricsRecorder`, `Limiter`,
`HTTPDoer`, `Driver`, the `Executor` family, `SQLConn`, and `pgxexec.Querier`. A new method would break
every implementation, so a new capability goes in a new optional interface, which
the runtime detects with a type assertion: `DialectProvider` extends `Executor` that way, and `ExpiryObserver` extends
`Observer`. What a method must do can
change, as [a change that can't be staged](#a-change-that-cant-be-staged).

**Types from other modules follow their own promise.** Some signatures carry types this module does not
own: pgx's types, and `FakeHTTPDoer`, which is go-foundation's `testutil/httpfake.FakeHTTPDoer`
(also reachable as `testutil.FakeHTTPDoer`) under this module's name. This promise covers which of those types an
API takes or returns, not the types' own APIs.

**OpenTelemetry's messaging attributes follow upstream.** The span attributes `flywheelotel` takes from
OpenTelemetry's messaging conventions are at Development stability there, so when the pinned conventions
move to a version that renames one, the release follows the rename and lists it under Changed. The
`flywheel.*` attributes and the metric names stay covered as above.
([`flywheelotel`'s README](../flywheelotel/README.md#semantic-conventions) has the pinned version.)

<br>

## What a release may change

- **A patch release** (`v0.43.1`) fixes bugs. It removes nothing, changes no signature, and changes no
  default.
- **A minor release** (`v0.44.0`) may:
  - add to the API;
  - deprecate an API, [as below](#deprecating-an-api);
  - change a default, with a release-note entry that says how to keep the old behavior
    ([below](#changing-a-default));
  - remove an API that was deprecated in an earlier minor release, so a host always gets at least one
    minor release of warning;
  - make [a change that can't be staged](#a-change-that-cant-be-staged), with the extra steps that needs.

A removal is allowed from the next minor release on, never required: a deprecated API that costs
nothing to keep can stay.

<br>

## Deprecating an API

1. **Mark it.** Add a `// Deprecated:` paragraph to its doc comment that says why, and names the
   replacement. `staticcheck` (check SA1019, in golangci-lint's default set) then flags every remaining
   use, in a host's code and in this module's.
2. **Mark the forwarder too.** An API declared in `internal/core` or `internal/node` is exported through a
   forwarder in the root package, and godoc shows the forwarder's comment, not the core one's. Both carry
   the paragraph. The forwarder's call to the deprecated core API is itself a use, so it carries
   `//nolint:staticcheck // forwards a deprecated function under its own deprecation`.
3. **Keep the forwarder until the removal.** `TestFacadeForwardsEveryExportedSymbol` fails while a core
   symbol has no forwarder, so the removal deletes both in one change.
4. **Say so in the release notes,** under Deprecated: what, why, and a one-line migration.

**Example: `ListActiveByKind`.** It was deprecated in v0.26.0, so it could be removed from v0.27.0 on, and it
was removed with the move to the executor ([below](#a-change-that-cant-be-staged)). The
forwarder read, with its parameters left out:

```go
// ListActiveByKind returns the non-terminal jobs of a kind, each with its args.
//
// Deprecated: ListActiveByKind is unbounded by contract and returns args; use
// InsertOpts.UniqueActiveKey, which answers the same question with one index
// probe.
func ListActiveByKind(…) ([]JobArgsView, error) {
	return core.ListActiveByKind(…) //nolint:staticcheck // forwards a deprecated function under its own deprecation
}
```

Its release-note lines, the one that deprecates it and the one that removes it:

> **Deprecated:** `ListActiveByKind`, which loads every in-flight job of a kind with its args to answer
> "is there one already?". Set `InsertOpts.UniqueActiveKey` on the insert instead: it answers the same
> question with one index probe.

> **Removed:** `ListActiveByKind`, deprecated since v0.26.0. Use `InsertOpts.UniqueActiveKey`.

<br>

## Changing a default

A default is what a host gets without asking for it. A minor release may change one when the new
behavior is better for nearly everyone, and the release notes list it under **Changed** with what
changed, why, and how to keep the old behavior. A change no setting can undo is not a changed default:
it is [a change that can't be staged](#a-change-that-cant-be-staged).

**Examples.** v0.43.0 changed two defaults. Written to this rule, their entries read:

> **Changed: the lease sweep waits out a grace before reclaiming.** A lease is reclaimed only once it
> has been expired for `DriverOpts.ReclaimGrace`, 60 seconds by default, so a job whose runner is healthy
> but could not renew through a database outage or failover is not reclaimed, and run twice, when the
> database comes back. A job whose process really died is recovered that much later. To keep the old
> behavior, set `ReclaimGrace` to a negative value (`-1`) in the options of
> `NewPostgresDriverWithOptions` or `NewSQLiteDriverWithOptions`.

> **Changed: a worker's validation error is not retried.** A worker error that wraps `ErrValidation` is
> classified `ErrorValidation` and discards the job, since retrying cannot fix invalid input. To keep
> retrying it, give the worker a `Classifier`, whose class replaces the default:
>
> ```go
> func (w *InvoiceWorker) Classify(err error) flywheel.ErrorClass {
>     if errors.Is(err, flywheel.ErrValidation) {
>         return flywheel.ErrorTransient
>     }
>     return "" // the runtime's default class
> }
> ```

<br>

## A change that can't be staged

Some changes can't keep the old form working beside the new one for a release, such as replacing a type
that nearly every signature takes. Such a change still ships in a minor release, and it brings:

- **an adapter or shim** that keeps existing code working, wherever one can be written;
- **a tool that rewrites calling code,** where the change is mechanical;
- **a migration guide** in `docs/`, linked from the release notes;
- **an announcement in the previous minor release's notes,** so no host meets it unwarned.

**Before v1, such a change may ship without a shim, a rewriting tool or an announcement release when its
migration is a uniform edit that something names at each place: the compiler at a call site, `flywheel doctor`
at a field of the config file, a constructor by refusing the database it is given, or the conformance suite
(`flywheeltest/executortest`) in an adapter's tests. It always ships with a migration guide and a BREAKING release note.**
A breaking release that is already being made may also remove, under this rule, an API the runtime itself no longer uses.

**Example: the executor.** The first release after v0.45.0 made `flywheel.Executor` the database type in every
signature that takes one, and dropped the database library those signatures had named from the module's
dependencies. It shipped under that rule: the compiler names every call site, and each one changes the same way
(wrap the pool or transaction you already hold), so it came with no shim, which would have kept that library in
every host's module graph, no rewriting tool and no announcement release, and with
[the migration guide](https://github.com/mrz1836/go-flywheel/blob/v0.47.0/docs/MIGRATING.md) and a BREAKING
release note.

**Example: the release after v0.47.0.** `Migrate` took a context, `NewSQLiteDriver` returned an error,
`NewScheduler` took its config, and `Driver` lost `InsertChild`. Each is one edit the compiler names at each call
site, and the first three kept their names, so no deprecated form could stand beside the new one. They shipped
together, in one breaking release, with [the upgrade guide](UPGRADING.md) and BREAKING release notes, and without
an announcement release.

**Example: the release after v0.49.0.** `flywheel serve` refused a secret written in a schedule, which the job
database stored. `flywheel doctor` names each field, and moving the text to `secrets:` is the same edit each
time. A release that only warned would have gone on storing it. It shipped with
[the upgrade guide](UPGRADING.md#a-secret-written-in-a-schedule-is-refused) and a BREAKING release note, and
without an announcement release.

**Example: the release after v0.50.0.** It made three such changes, with [the upgrade guide](UPGRADING.md#from-v0500) and
BREAKING release notes, and without an announcement release.

- **Barriers became [continuations](guides/what-runs-next.md).** `Result.Barrier` and every name built on it went, and the
  compiler names each use. It can't name two changes inside the job a barrier enqueued, so the upgrade guide leads with
  them: `job.ParentJobID` is nil there, and nil `Args` pass the parent's. A delete or a purge of a job that a continuation
  still needs came to be refused, with an error of its own that says to do it later. No shim stood in, because the old form
  made the enqueued job a child of the group it followed, which the new one can't be.

  It departed from the rest of this page in three places:
  - [The schema](#the-schema) lost two columns, so every process has to stop for the upgrade.
  - [SQLite's minimum](#supported-versions) rose without notice.
  - The operator API's job, and the CLI's JSON of it, lost the field `barrier`, though within `/v1` fields are only added.
    There was no barrier left to show. `on_children_end` has another name because it is a list.
- **A runner on SQLite ran several jobs at once.** `ErrSQLiteConcurrency` had nothing left to report, and the compiler
  names each use of it. A database in memory came to need a pool of one connection, which `NewSQLiteDriver` says when
  the program starts. An adapter's `Begin` came to need SQLite's write lock, which the conformance suite checks.
  Nothing names a write sent on the pool beside the program's own open transaction: it fails after five seconds, where
  it hung on a pool of one connection. A `Driver` may now be called twice to start or to record one attempt, and must
  have written nothing when it reports a busy file or a conflict. `flywheel serve` got [new
  defaults](#changing-a-default) for the jobs it runs at once and for a schedule's overlap, each with a setting that
  brings the old one back.
- **`flywheeltest` changed for tests alone.** `NewWALFileDB` became `NewDB`, the helpers that only this module's own tests
  needed left, and a job's state came as a `flywheel.JobState`. The helper that returned it as a string got a new name with
  the new type, `StateOf`: under the old one, a comparison with a string would have compiled and checked nothing. The
  compiler names every place, in the files it builds. What it misses fails when it runs: a test that writes beside an open
  transaction on a SQLite database, or writes a row that breaks a foreign key.

**Example: the release after v0.51.1.** It departed from the rule above: nothing names the places to look at. When the context
of a bare `Runner` ends, the attempts it cuts off no longer fail, and their jobs go back to the queue. At its deadline, a
worker's `ctx.Err()` became `context.Canceled`, where it was `context.DeadlineExceeded`. No setting brings either back: a
negative `DriverOpts.MaxInterruptions` makes each interruption spend an attempt, and that is all. It was done in one release
all the same, with [the upgrade guide](UPGRADING.md#from-v0511) and BREAKING release notes. The attempts that failed that way
were lost work, with nothing wrong in the job, and a compatibility switch would have kept that as a choice. A `Node` changed
with it: its [default](#changing-a-default) for `DrainTimeout`, which a negative value undoes.

**Example: the release after v0.53.1.** [Limits](guides/limits-and-admission.md) took the place of `DBLimiter`, `SetLimiterBudget` and
`ListLimiters`. The compiler names each use, [the upgrade guide](UPGRADING.md#from-v0531) has the new form of each, and there was no
announcement release. Three things it doesn't name:

- The operator API's `/v1/limiters` became `/v1/limits`, with other bodies and other actions, though within `/v1` routes are
  only added.
- `flywheel limits` and its `--json` changed with it.
- Jobs have a sixth live state, `held`, as soon as you give one a limit.

The old limiter's two tables stay [in the schema](#the-schema), so that it goes on holding in the processes of the older release
until [you replace them](UPGRADING.md#replace-a-dblimiter).

<br>

## Supported versions

- **Go:** the version on `go.mod`'s `go` line, or later.
- **PostgreSQL:** the major versions the PostgreSQL tests run on in CI, which is 18
  (`.github/workflows/integration-postgres.yml`). PostgreSQL 17 was deprecated in
  v0.46.0 and dropped in v0.47.0.
- **SQLite:** 3.35.5 or later: 3.35 is the first with `RETURNING`, and a `DROP COLUMN` in an earlier 3.35 could corrupt
  the file. An older library is refused with `ErrSQLiteTooOld`.

Raising a minimum, which includes dropping a PostgreSQL major version from that list, is announced in the
notes of the minor release before the one that raises it. When a dependency's security fix forces a newer
Go sooner than that, the raise ships when it must, and its notes say why.

**SQLite's 3.35.5 came without that notice,** in the release after v0.50.0. That release's schema file drops two columns,
and on 3.35.0 to 3.35.4 the statement could have corrupted the file it was sent to. The SQLite drivers this module uses
bring a newer version, so few programs meet it, and one that does is refused before anything is written.

<br>

## The schema

A release that changes the schema only adds to it: a new table, or a column that is nullable or carries
a default, in a new numbered schema file.
[Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database) says how to apply it, and
it is part of this promise: a database migrated for a release keeps working with the previous release's
binaries. So both can run on it during a deploy, on one SQLite file too: no job goes to two of them. Use what the
release adds only once the older one is gone, such as [an
expiry](UPGRADING.md#no-expiry-before-every-process-is-replaced) or [a
limit](UPGRADING.md#no-limit-before-every-process-is-replaced).

Two upgrades are exceptions. Stop every process of the older release before them:

- **From v0.50.0 or older, on both databases.** Schema version 4 converts the columns `barrier_kind` and `barrier_spec`
  of `jobs` and drops them. Keeping them would not have let both releases run: an older one ends jobs without enqueueing
  what follows them, whatever the columns, and nobody would see an error. Its own `Migrate` puts the two back, and nothing of
  a later release starts until `Migrate` has converted them again. There is no way back to it but a backup from before the
  upgrade ([Stop everything, then migrate](UPGRADING.md#stop-everything-then-migrate)).
- **On SQLite, across v0.48.0,** which began storing every time in UTC ([Time](DATABASE.md#time)).

`Migrate` upgrades any database that v0.44.0 or a later release has migrated. An older one goes through v0.47.0
first ([A database without a version table](DATABASE.md#a-database-without-a-version-table)).

<br>

## Release notes

Each release's notes have two parts:

- **A hand-written section at the top,** in this order: **Changed** (defaults and behavior), **Deprecated**,
  **Removed**, and the announcements for the next release. The maintainer who tags the release writes it
  from the lines each pull request drafts: a pull request that changes a default, deprecates, removes, or
  raises a minimum drafts its release-note line in its description, under Impact / Risk.
- **The generated list of commits** below it, which the release tooling writes.

A release with none of these has no hand-written section.

<br>

## The API report on every pull request

Every pull request runs the **API compatibility report** (`.github/workflows/api-compat.yml`). Its job
summary lists the incompatible and compatible changes to the exported Go API in two sections: the pull
request's own changes, and everything since the latest release tag, which is what the next release would
carry. An incompatible change is a warning, not a failure: the reviewer checks it against this policy.
The job fails only when it cannot produce the report, so a broken run never reads as "no changes".

**`internal/core` and `internal/node` appear in it.** The root package re-exports most of its types from
them through aliases (`DriverOpts = core.DriverOpts`), and the comparison tool,
[`apidiff`](https://pkg.go.dev/golang.org/x/exp/cmd/apidiff), matches a type from another package by its
name alone. A field removed from `core.DriverOpts`, or one whose type changed, is invisible in a diff of
the root package; it shows only in a diff of `internal/core`. Every symbol those two packages export is public
through the root package, so their entries count as the root's do. The exceptions are the few that only this module's own
packages use: `facade_test.go` lists each in `facadeExempt`, with the reason, and a change to one breaks nobody.

**Run it locally** against any tag, branch or commit. It compares the working tree, uncommitted edits
included:

```bash
./scripts/api-compat.sh v0.43.0
./scripts/api-compat.sh "This branch=origin/master" v0.43.0
```

**What it can't see** stays with the reviewer: the CLI, metric names, columns, message prefixes, and
behavior, defaults included. A type moved into another package and aliased back under its old name is
reported as changed, though code that uses it still compiles.
