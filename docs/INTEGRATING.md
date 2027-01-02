<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Building dashboards and external platforms on flywheel

This guide is for a dashboard, an admin console, an alerting job, or any other service that reads what a
flywheel deployment is doing from the database the runtime writes. It covers what the runtime records, each
read API with its cost and the index behind it, recipes for common panels, the operator API's routes, the SQL a
consumer outside Go can run, and how to upgrade an existing database.

If your database is behind the release you run, start with
[Upgrading an existing database](#upgrading-an-existing-database): the reads here need the current schema.

<br>

## Contents

- [At a glance](#at-a-glance)
- [Upgrading an existing database](#upgrading-an-existing-database)
- [Turning the stats on](#turning-the-stats-on)
- [The data contract](#the-data-contract)
- [The read APIs](#the-read-apis)
- [Polling intervals and their cost](#polling-intervals-and-their-cost)
- [Recipes](#recipes)
- [The operator HTTP API](#the-operator-http-api)
- [Direct SQL](#direct-sql)
- [Prometheus or database stats?](#prometheus-or-database-stats)
- [Retention and the rollup](#retention-and-the-rollup)
- [What the anomaly detector catches](#what-the-anomaly-detector-catches)
- [Measured cost](#measured-cost)

<br>

## At a glance

| Question | API | Served by | Median at 1M runs |
|---|---|---|---|
| What is running now, for how long, is it stuck? | `ListRunning` | `jobs_running_leased` + `job_runs` PK | 1.9 ms |
| How deep is each queue, how far behind? | `QueueDepths` | `jobs_ready`, `jobs_state`, `jobs_held` | 2.1 ms |
| What is in flight, per kind? | `CountActiveByKind` | `jobs_state` | 1.6 ms |
| Who waits under a [limit](guides/limits-and-admission.md), how many, and by which rule? | `ListLimits`, `ListLimitKeys`, `GetLimitKey` | `job_limits`, `jobs_limit_used`, `jobs_limit_held` | not measured |
| What just finished, and how? | `ListFinished`, `RecentFailures` | `jobs_finished` | 0.6–0.7 ms |
| What finished since the last poll? | `ListRunFinishes` | `job_run_finishes` PK + `job_runs` PK | 9 ms |
| What finished most recently, newest first, paged back? | `RecentRunFinishes` | `job_run_finishes` PK, backwards + `job_runs` PK | as `ListRunFinishes` |
| How did each kind do today? | `Stats` (24 h) | `job_stats_hourly` + the raw tail | 17 ms |
| How did each kind do this month? | `Stats` (30 d) | `job_stats_hourly` + the raw tail | 87 ms |
| How did each queue do today, and did it keep up? | `Stats` (24 h, `GroupBy: StatsByQueue`; `Enqueued` beside `Attempts`) | `job_stats_hourly` group rows + the raw tail | 20 ms |
| What is failing, grouped by cause? | `ErrorGroups` (24 h) | `job_error_groups_hourly` + the raw tail | 20 ms |
| How has a queue's depth moved this month? | `QueueDepthHistory` (30 d) | `job_queue_samples` | 24 ms |
| How is it trending over weeks? | `StatsSeries` (30 d, hourly or daily) | `job_stats_hourly` | 25 ms |
| What is normal for kind X? | `Baselines` | `job_stats_hourly` | sub-ms, memoized |
| Is anything regressing? | `Anomalies` | `job_stats_hourly` | 23 ms |
| What were the slowest runs today? | `SlowRuns` | `job_run_finishes` + `job_runs` PK | 84 ms |
| One job's attempts | `ListRuns` | `job_runs_job_attempt` | sub-ms |
| One attempt, by its run id | `GetRun` | `job_runs` primary key | sub-ms |
| One job's latest attempt and its output | `LatestRun` | `job_runs_job_attempt` | sub-ms |
| One job in full: args (bounded), metadata, keys, what follows it and what it follows, latest run | `GetJob` | `jobs` primary key + `job_runs_job_attempt` | 0.3 ms |
| Which jobs match a filter, a page at a time? | `QueryJobs` | the primary key (newest, oldest, a created window); `jobs_finished`, `jobs_ready`, `jobs_parent_state`; an [explorer index](#the-explorer-index-set-opt-in) for a kind, queue, state, or tag | 1–13 ms; 80 ms for the scheduled sort over a deep queue |
| How many match, honestly? | `CountJobs` | the filter's index; exact to 10,000, then the cap and an estimate | 0.7–8 ms |
| Which jobs' latest attempt failed this way? | `QueryJobs` with `ErrorClasses`, `Fingerprint`, or `ErrorContains` | each candidate's latest run, by `job_runs_job_attempt` | 3–26 ms |
| A fan-out's children, or its whole tree, with what follows each job? | `ListChildren`, `JobTree` | `jobs_parent_state`, `jobs_source` | 45 ms for a 2,000-node tree |
| Has this job finished yet? | `WaitForJob` | `jobs` primary key | sub-ms per poll |

The [measured latencies](#measured-cost) are at the end. Every read above is bounded by a window, a `LIMIT`, or
both.
[The operator HTTP API](#the-operator-http-api) serves them as JSON, behind your own sign-in.

<br>

## Upgrading an existing database

**Coming from v0.50.0 or an older release, stop every process first,** whichever database you run and whoever owns the
schema: `0004_continuations.sql` converts two columns of `jobs` and drops them.
[The upgrade guide](UPGRADING.md#stop-everything-then-migrate) has the steps. What this section says of the previous
release's binaries holds for every other upgrade.

A release that changes the schema only adds to it: a new table, or a column that is nullable or carries a
default. So:

- **a database migrated for a release keeps working with the previous release's binaries**, which never
  read or write what was added — the safe direction of a rolling deploy (on SQLite, a release that stored
  times in the clock's zone is the exception: see [Rolling deploys](#rolling-deploys));
- **a release's binaries need the database migrated first.** A Runner, a Scheduler, and a Node each
  check the tables they use at startup and stop with `ErrSchemaOutdated`, naming every missing column and
  table and the fix — rather than claiming work whose audit row they cannot write, or ticking schedules on
  a column that is not there — and a call that writes a table the database lacks fails naming it. They stop with it too
  when [an older release has migrated the database since](RUNBOOK.md#symptom-an-older-release-has-migrated-the-database-since).

**So the order is always: migrate the database, then deploy the binaries.** [`UPGRADING.md`](UPGRADING.md) has
what each release changes besides.

Each schema change is a numbered SQL file embedded in the module
([The schema in SQL files](DATABASE.md#the-schema-in-sql-files)), and the routine depends on who owns the
schema: `Migrate` applies the files it hasn't recorded, and a host's own migration tool applies the files
it hasn't applied. A database from before the files existed takes one step first: `Migrate`'s own goes
through v0.47.0 ([A database without a version table](DATABASE.md#a-database-without-a-version-table)),
and one your tool owns moves onto the files with `flywheel schema diff`
([below](#moving-an-existing-database-onto-the-files)).

### Library-owned install (`Migrate`, `flywheel migrate`)

If the runtime installs its own schema — `flywheel.Migrate(ctx, db)` at startup, or `flywheel serve` — the
upgrade is the same call. Against a loaded PostgreSQL database, run it once *before* the deploy, with the
live-database options:

```bash
flywheel migrate --concurrently --lock-timeout 5s
```

<!-- snippet:live-migrate -->
```go
err := flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{
    Concurrently: true,            // CREATE INDEX CONCURRENTLY: never blocks the queue's writers
    LockTimeout:  5 * time.Second, // fail fast instead of queueing every query behind a long transaction
})
```

`flywheel migrate` prints each addition (`added: job_runs.progress, …`), and a re-run prints
nothing new — an up-to-date schema issues no DDL at all. Both options are no-ops on SQLite. Each step
commits on its own, so a lock timeout fails only the statement that could not get its lock: everything
before it is applied, and a re-run completes the rest. On PostgreSQL, two migrations of one schema run one after the
other. On SQLite, run one at a time ([The migration lock](DATABASE.md#the-schema-in-sql-files)).

`Migrate` builds a new database from versioned SQL files embedded in the module, and records each file it
applies in `job_schema_migrations`
([The schema in SQL files](DATABASE.md#the-schema-in-sql-files)). Upgrading such a database applies the
files it hasn't recorded, each in its own transaction, and stops before touching the schema if a file it
already applied has changed.

**`Migrate` takes a new database or a versioned one.** A database that has the runtime's tables but no
version recorded in `job_schema_migrations` was last migrated by v0.43 or an older release, or was built by your own migration
tool. `Migrate` returns `ErrSchemaUnversioned` for it and changes nothing. If `Migrate` owns the schema,
open the database once with v0.47.0, then upgrade ([A database without a version
table](DATABASE.md#a-database-without-a-version-table) has the command). If your tool owns it, leave
`Migrate` out and follow [the host-owned install](#host-owned-install-your-migration-tool).

**What `Migrate` repairs, and what it doesn't.** On a versioned database it adds back any table or column
that was dropped by hand. It also converts and drops the two columns of `jobs` that v0.50.0 or an older release puts back
when it migrates the database again. It stops with a `SchemaIncompatibleError` (`errors.Is(err,
flywheel.ErrSchemaIncompatible)`), before it adds any, when a missing column can't be added in place: a
`NOT NULL` column without a default, or part of a primary key. It leaves a column whose type, default or
nullability was changed alone. `flywheel doctor` checks those: it fails with the same error when a
difference would change how the runtime's SQL behaves, such as `json` where the runtime declares `jsonb`,
and lists the ones the runtime works with unchanged, such as a `uuid` id column where it declares `text`,
as information. [The runbook](RUNBOOK.md#symptom-migrate-refuses-an-incompatible-schema) has the statement
that fixes each type.

**If you run `Migrate` at every start, keep doing it.** On an up-to-date database it is a few catalog
reads, with no transaction and, on SQLite, no write lock, so a short-lived command that migrates never
waits behind a long-running process writing to the same file. On SQLite it also reads the tables through
for times to rewrite in UTC, which takes longer as the database grows
([The schema in SQL files](DATABASE.md#the-schema-in-sql-files)). Three failures stop a start, all deliberate
and recoverable: `ErrSchemaUnversioned` or a `SchemaIncompatibleError` (above), and an `IndexDriftError`,
when an installed index's definition differs from the runtime's. Decide on the last deliberately:
`MigrateOpts.Reconcile` is off by default because rebuilding the index takes an `ACCESS EXCLUSIVE` lock on
its table, which a start should not take uninvited. Leave it off and correct a drifted index by hand, or
set it where a brief lock at startup is acceptable. A database that can't be reached fails `Migrate` too;
a Runner started without it rides out the outage on its poll backoff.

`flywheel serve` and `flywheel doctor` (on SQLite, only when the schema is out of date) migrate too, with
concurrent index builds, so either can be the first thing to touch a live database without blocking the
queue's writers; both also repair an index an interrupted `migrate --concurrently` left invalid. They don't convert what
an older release put back: they refuse the database, since that release may still be running. Running
`flywheel migrate --concurrently --lock-timeout 5s` first is still the better order: it is the step you can watch and
retry.

### Host-owned install (your migration tool)

If your migration tool owns the schema, go-flywheel's schema files are migrations you vendor, and every
upgrade is the same four steps.

**1. Vendor the new files.** Export them, from the release you are upgrading to, into a directory of their
own, in your tool's shape:

```bash
flywheel schema export --dialect postgres --format goose --dir db/migrations/flywheel
```

`--format` is `plain` (`NNNN_slug.sql`), `goose` (each file under `-- +goose Up`) or `golang-migrate`
(`NNNN_slug.up.sql`). There are no down files: the schema only moves forward. A file already in the
directory is left alone when it matches and stops the export when it doesn't, since a released file never
changes, so re-exporting on every upgrade adds exactly the new files. In Go, `flywheel.Migrations(dialect)`
returns the same files as an `fs.FS`, byte for byte: the SHA-256 of each is the checksum `Migrate` records
for it.

Keep them in a directory of their own, with a history table of their own, because their versions count
from `0001` and would collide with your application's: goose's `-table`, golang-migrate's
`x-migrations-table`. Any name but `job_schema_migrations`, which is `Migrate`'s record.

**2. Apply them with your tool, before the deploy**, the way you apply your own migrations:

```bash
goose -dir db/migrations/flywheel -table flywheel_goose_db_version postgres "$DATABASE_URL" up
migrate -path db/migrations/flywheel \
  -database "postgres://app@db.internal/app?sslmode=require&x-migrations-table=flywheel_schema_migrations" up
```

Each file creates tables and adds columns, and runs whole in the transaction your tool wraps it in. One does more:
`0004_continuations.sql` also converts and drops two columns of `jobs`, and holds that table for as long as it takes to
read it through a few times, with every process of the runtime stopped.

A file's statements end at a semicolon that ends a line, and none refuses a transaction, so a tool that splits a file
at line ends runs it as written. An `ADD COLUMN` takes a brief `ACCESS EXCLUSIVE` lock on its table, so on
a live database give your tool's connection the lock timeout you give your own migrations. The files
leave the timeout to you on purpose: a `SET` in a file would override yours. The columns that
`0003_periodic_policies.sql` adds to `job_periodics` and `0005_interrupted_attempts.sql` to `job_stats_hourly` carry
constant defaults, which PostgreSQL 11 and later apply from the catalog without rewriting the table, so the lock is held
only while each statement runs, once it has it. So do three of `0007_keyed_limits.sql`: `limit_key` of `jobs`, `held` of
`job_queue_samples` and `runtime_version` of `job_nodes`. What else it adds to `jobs`, and the two columns of
`0006_job_expiry.sql`, are nullable, with no default. Apply
the files before step 3: some indexes, `jobs_source`, `jobs_expiry` and `jobs_held` among them, are on columns that a later
file than the first adds.

**3. Install the storage parameters and the indexes at deploy**, from your install or deploy path:

<!-- snippet:install-indexes -->
```go
if err := flywheel.InstallStorageParameters(ctx, db); err != nil {
    return err
}
err := flywheel.InstallIndexesWithOptions(ctx, db, flywheel.IndexOpts{
    Concurrently: true,            // no lock on the table's writers while an index builds
    LockTimeout:  5 * time.Second, // bounds the plain (non-concurrent) path if you leave Concurrently off
})
```

The files leave both out on purpose. `InstallIndexes` compares each installed index's definition with the
runtime's, where `CREATE INDEX IF NOT EXISTS` matches on the name alone; with `Concurrently` it builds a
missing one with `CREATE INDEX CONCURRENTLY`, which can't run inside a migration's transaction; and it
repairs a build an interruption left invalid. Once all are in place it drops an index that they replaced, with
`Concurrently` by a `DROP INDEX CONCURRENTLY`. A concurrent build waits for the transactions already open when it starts — it
blocks no one, but it cannot finish before a long-running transaction does. If one is interrupted it leaves
an *invalid* index behind; `InspectIndexes` reports it (`IndexDrift.Invalid`), and re-running
`InstallIndexesWithOptions` with `Concurrently` [builds it again](DATABASE.md#an-invalid-index), a unique one in its place,
without freeing a key it holds. Two installs at the same moment can fail one of them with `deadlock detected`, and that
one's next run completes what is missing. Both calls are idempotent, so run them at every deploy, after the files.

**4. Keep the parity check in CI.** For a schema that matches this release, the gaps, the index drift and
the storage drift are empty, and the strict report has no entry with `Compatible` false:

```go
schemaGaps, _ := flywheel.InspectSchema(ctx, db)              // missing tables and columns, and obsolete columns
indexDrift, _ := flywheel.InspectIndexes(ctx, db)             // missing, drifted, invalid, or retired indexes
storageDrift, _ := flywheel.InspectStorageParameters(ctx, db) // the storage parameters of jobs and job_keys
// Also each column whose type, default or nullability differs, and each table whose primary key does,
// with Compatible set where the runtime works with it unchanged (a uuid id column, say).
strict, _ := flywheel.InspectSchemaWithOptions(ctx, db, flywheel.InspectSchemaOpts{Strict: true})
```

A host-owned database has no `job_schema_migrations`, and the runtime needs none: the startup checks and
`InspectSchema` read the catalog. Don't run `Migrate`, `flywheel serve` or `flywheel doctor`, which
migrate, against it: your tool is the schema's one authority, and `Migrate` refuses the database with
`ErrSchemaUnversioned`.

### Moving an existing database onto the files

A database your tool built before the schema files existed has the runtime's tables but none of the files
recorded in your tool. Your tool takes the schema from those files (`Migrations`,
`flywheel schema export`, or `SchemaSQL` for a desired state), so move the database onto them once:

1. **Print what it lacks.** `flywheel schema diff`, with a config that points at the database, prints the
   `CREATE TABLE` and `ALTER TABLE … ADD COLUMN` statements that bring its tables to `0001_baseline.sql`,
   whichever release left them behind, or `nothing to add`; `flywheel.SchemaDiff(ctx, db)` returns the
   same statements: each column with its type, `NOT NULL` and default, and a job or run id column as
   `uuid` when your ids are. A difference no statement fixes, such as `json` where the runtime declares
   `jsonb`, fails the command, listing every column; [the
   runbook](RUNBOOK.md#symptom-migrate-refuses-an-incompatible-schema) has the fix for each type.
2. **Run them** as you run any migration (`psql -f`, or a migration of your own).
3. **Record `0001_baseline.sql` as applied in your tool, without running it:**
   - golang-migrate: `migrate -path db/migrations/flywheel -database "…&x-migrations-table=flywheel_schema_migrations" force 1`;
   - goose has no command for it: create its table with any command (`goose … version`), then insert the
     row, `INSERT INTO flywheel_goose_db_version (version_id, is_applied) VALUES (1, true);`;
   - another tool: whatever records a version as applied without running it, often called a baseline.
4. **Carry on with the routine above:** your tool applies the files after the first, and the deploy step
   installs the storage parameters and indexes.

### Switching modes

- **From host-owned to library-owned**, run v0.47.0's `flywheel migrate` once ([the
  command](DATABASE.md#a-database-without-a-version-table)): `Migrate` refuses a database without
  `job_schema_migrations`, and v0.47.0 creates it, recording every file whose tables the database already
  has, so none runs twice. It knows the files up to `0003_periodic_policies.sql`, so switch before your
  tool applies a later one. From then on `Migrate` applies the files; stop applying them with your tool,
  whose history table can go.
- **From library-owned to host-owned**, export the files, record each version `job_schema_migrations`
  lists as applied in your tool without running it (step 3 above), and stop running `Migrate`, `flywheel
  serve` and `flywheel doctor` against the database. `job_schema_migrations` can stay or go: the runtime's
  checks never read it.

### Comparing with a desired state

`flywheel schema sql --dialect postgres` prints the whole schema as one script, and
`flywheel.SchemaSQL(dialect)` returns it: the files in order, then the storage parameters, then the
indexes, rendered from the declarations `Migrate` applies. Use it where a tool wants a desired state, such
as Atlas's `--to file://…` beside your own schema, a schema comparison in CI, or a scratch database built in
one statement. It is not an upgrade path: keep installing the indexes with `InstallIndexes` at deploy. A
generated migration that creates them runs a plain `CREATE INDEX`, which blocks the table's writers while
it builds and is skipped, not corrected, when an index of that name already exists.

### A schema of its own

On PostgreSQL, the runtime's tables can live in a schema of their own, apart from your application's in
the same database, selected by `search_path`. go-flywheel names its tables unqualified, and `Migrate`'s
lock, its version table and every catalog check (`InspectSchema`, `InspectIndexes`,
`InspectStorageParameters`, the startup checks) use `current_schema()`, the first schema in the path that
exists. Two installs in two schemas of one database never meet: their jobs, unique keys, migrations and
checks stay apart.

1. **Create the schema first**, with a role allowed to: `CREATE SCHEMA flywheel;`. A path that names a
   schema that doesn't exist skips it, and the tables land in the next one, usually `public`.
2. **Select it on every connection** the runtime, the CLI and your migration tool open:
   - in the connection string: `search_path=flywheel` in a URL for pgx (`pgxpool`, pgx's `database/sql`
     driver, and ORMs that open it) or lib/pq; `psql` and other libpq clients reject that parameter and
     take `options=-csearch_path%3Dflywheel` instead;
   - or on the role: `ALTER ROLE flywheel_app SET search_path = flywheel;`, which every new session of the
     role starts with.
3. **Put the runtime's schema first.** With `search_path=flywheel,public`, the runtime's tables are created
   and found in `flywheel`, and names that `flywheel` lacks still resolve in `public`.

A transaction-mode pooler, such as PgBouncer with `pool_mode = transaction`, may not carry a connection
string's startup parameters to the server connection a transaction lands on, and a `SET search_path`
statement doesn't outlast the transaction there; set the path on the role instead. On a host-owned install,
your migration tool applies the files with the same `search_path`, so its history table lands in that
schema too.

### Rolling deploys

During a rolling deploy both releases run against the migrated database, on PostgreSQL or on one SQLite file. A process
of the previous release never reads or writes what the release added, so it keeps working; turn on a feature that writes
something new once the deploy has replaced the previous release's processes. A schedule's overlap and
catch-up policies, for one, take effect once every scheduler runs the release that brings them: a
scheduler of the previous release that leads meanwhile fires every schedule as `allow` and `missed`. The first
[expiry](UPGRADING.md#no-expiry-before-every-process-is-replaced) and the first
[limit](UPGRADING.md#no-limit-before-every-process-is-replaced) wait until then too.

**The upgrade from v0.50.0 or older can't be rolled out this way.** Stop every process of the old release first
([the upgrade guide](UPGRADING.md#stop-everything-then-migrate)).

A deploy that adds a job kind has its own overlap to plan for: a runner of the previous release can claim
a job of the new kind. See
[Rolling deploys and new job kinds](guides/deploys-and-kinds.md#rolling-deploys-and-new-job-kinds).

On SQLite there is another exception. v0.47.0 and older releases stored times in the clock's zone, and misread the ones that
later releases store in UTC ([Time](DATABASE.md#time)). Stop every process of such a release before the first one of a
later release starts.

### Verifying

On a library-owned install:

```bash
flywheel doctor # schema: up to date · version: 7 · differences: none · indexes: in sync · …
```

On a host-owned one, the parity check of step 4 above: empty gaps, index drift and storage drift, and no
incompatible entry in the strict report.

### Rolling back

Deploy the previous release's binaries: they run unchanged against the migrated schema, and never read or
write what the release added. Nothing needs to be dropped. An older binary that runs `Migrate` accepts a
recorded version it doesn't carry, since a later release's schema only adds to its own.

- **Before you go back to a release that doesn't know [expiries](UPGRADING.md#no-expiry-before-every-process-is-replaced),**
  stop giving jobs one, and let those that have one end. Then clear out the jobs that are `expired`, as below.
- **Before you go back to v0.53.1 or older with jobs under [a limit](UPGRADING.md#no-limit-before-every-process-is-replaced),**
  stop every process of the newer release, and let the held jobs go, as below. The older one would never run them.
- **If you have dropped the two tables of the [`DBLimiter`](UPGRADING.md#replace-a-dblimiter),** a runner of v0.53.1 or older
  that has one refuses to start. The `Migrate` of such a release creates them again, empty. On a host-owned schema, take their two
  `CREATE TABLE`s from `0001_baseline.sql`.
- **There is no such way back to v0.50.0 or older.** Those releases would end jobs without enqueueing what follows them.
  Restore the backup you made before that upgrade
  ([how to make one](UPGRADING.md#stop-everything-then-migrate), on SQLite too).
- **On SQLite, a release that stored times in the clock's zone** reads the UTC ones hours off. Let the queue drain before
  you go back to it, or restore the file from before the upgrade.

**Clear out the expired jobs before you go back.** The older release takes `expired` for a state that isn't finished. Its prune
never removes such a job, its `WaitForJob` waits on it for ever, and what follows the children of one is never enqueued. So do
this while the newer release still runs:

```bash
flywheel jobs ls --state expired      # which they are
flywheel jobs retry <job-id> --force  # for each that should run after all
# Delete the rest, and no other job:
flywheel prune --older-than 3650d --rule state=expired,keep=1s --ignore-stats-rollup
flywheel jobs ls --state expired      # none is left
```

- **A job that is still listed is [still needed](guides/job-controls.md#a-job-that-is-still-needed),** by its group or by what
  follows it. Let those finish, and prune again.
- **`--ignore-stats-rollup` deletes them at once.** Without it the ones that expired in the last hour or so stay. With it, the
  runs that they had are missing from the [stats](#turning-the-stats-on) of the hours that aren't counted yet.
- **In Go,** a [replay](guides/expiring-jobs.md#bringing-a-job-back) takes them by their state, and so does a
  [`BulkDelete`](guides/job-controls.md#bulk-controls-by-filter).

**Let the held jobs go before you go back.** With every process of the newer release stopped, and before the older one starts:

```sql
UPDATE jobs SET state = 'available', hold_reason = NULL, hold_until = NULL, held_at = NULL WHERE state = 'held';
```

The older release then runs each at its time, without a limit.

<br>

## Turning the stats on

The live reads — `ListRunning`, `QueueDepths`, `ListFinished`, `SlowRuns` — need nothing turned on. The
history reads need the hourly rollup, which a Scheduler runs when `StatsRollupInterval` is set, and a
queue's depth over time needs the Scheduler to sample it, when `QueueSampleInterval` is set:

<!-- snippet:stats-on -->
```go
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners: runners,
    Scheduler: &flywheel.SchedulerConfig{
        DB: db, Client: client, Driver: driver,
        StatsRollupInterval:  time.Minute, // off when zero, like HealthSampleInterval
        StatsAnomalyLog:      true,        // warn once when a kind regresses or starts failing
        HealthSampleInterval: time.Minute, // the heartbeat gains slow_running
        QueueSampleInterval:  time.Minute, // queue depth over time, for QueueDepthHistory
    },
})
```

| Field | Default | What it does |
|---|---|---|
| `StatsRollupInterval` | 0 (off) | cadence of the rollup, which writes each closed hour's stats rows, enqueue counts, and error groups; a pass with nothing to do is two primary-key reads and an empty range delete of each rollup table, and writes nothing |
| `StatsRollupGrace` | 5m | how long past an hour's end before it is closed, so a finalize that commits late still counts in its hour |
| `StatsMaxHoursPerPass` | 24 | bounds one pass's work during a catch-up |
| `StatsRetention` | 400 days | how long rollup rows are kept |
| `StatsAnomalyLog` | false | log each anomaly's onset once, at warn |
| `QueueSampleInterval` | 0 (off) | cadence of the queue sampler: one `job_queue_samples` row per queue with live jobs, each pass |
| `QueueSampleRetention` | 30 days | how long queue samples are kept; each sampling pass deletes the older ones |

`flywheel serve` turns the rollup on at one minute (`runtime.stats_rollup`; a negative value disables it)
and the anomaly log with it. Schedulers on one database elect a leader, and only the leader rolls up, so
every Scheduler may have the rollup on; with `Election: ElectionOff` a duplicate is harmless (every pass
replaces whole hours, idempotently, serialized per hour) but wasted. A host with its own maintenance loop
can call `Scheduler.RollupStats(ctx)` instead of the activity. One that needs the lease sweep alone, without
building a Scheduler, calls `SweepWithOptions` with its runners' driver, and for the end of expired jobs
`ExpireJobsWithOptions`.

<br>

## The data contract

### Stability tiers

1. **The Go API is stable.** Every function, type, and field this guide names is covered by the module's
   [compatibility promise](COMPATIBILITY.md).
2. **The columns documented below are stable for direct SQL.** Their names, types, and meaning will not
   change without a major version.
3. **Everything else is internal**: other columns, index names and shapes, the histogram encoding beyond
   what `HistogramBounds` documents, and `job_stats_progress` — read the hours the rollups cover through
   `StatsCoverage` (or `RebuildResult`) instead.

### Tables and columns

**`jobs`** — one row per job. Stable for SQL: `id`, `kind`, `queue`, `state`, `attempt`, `max_attempts`,
`priority`, `executor_class`, `parent_job_id`, `source_job_id` (the job this one
[follows](guides/what-runs-next.md), `NULL` for most), `created_at` (enqueue time), `scheduled_at` (claimable at;
moves on retry and snooze), `expires_at` (no attempt starts at or after it; `NULL` for a job that never
[expires](guides/expiring-jobs.md)), `limit_name` (the limit the job is under, `NULL` for none), `limit_key` (the key
the limit counts it by, empty for a job without one), `finalized_at` (set once, on reaching a terminal state),
`updated_at` (moves on every transition, *on every lease renewal*, and on a finished parent when a child ends
and something is to follow — a liveness signal, not a start time), `deleted_at` (set while the job is deleted,
`NULL` otherwise: say `deleted_at IS NULL` to read live jobs).

- **`state` is one of ten.** `available`, `scheduled` and `retryable` wait for a runner, `paused` for a resume, `held` for
  the runtime to let the job go, and `running` is at work. `succeeded`, `cancelled`, `discarded` and `expired` are finished,
  and stay so unless somebody retries the job. In Go, `flywheel.TerminalStates()` and `NonTerminalStates()` have the two lists. In SQL that asks whether a job
  has finished, `finalized_at IS NOT NULL` needs no list.
- **Why a job is `held`** is in `hold_reason`: `due` while it waits for its time, `limit` while its limit has no room.
  `held_at` is since when, and `hold_until` when the runtime looks at it again by itself, if it does. All three are stable
  for SQL, and `NULL` in every other state.
- **A job past its `expires_at` that still reads as waiting** is about to be ended by the scheduler. Nothing starts it any
  more.
- **A row of the kind `flywheel:batch` is no work.** It stands for a [batch](guides/what-runs-next.md#batches), as the
  parent of its items, and is `succeeded` from its insert on, without a run. Leave it out where you count work done.
- **`on_end` and `on_children_end` are internal:** what follows the job, and what follows its children. Read them through
  `GetJob`, as `OnEnd` and `OnChildrenEnd`.

**`job_runs`** — one row per attempt: inserted with `outcome = 'started'` when the attempt begins, updated
once when it ends (by its finalize, or by the lease sweep if its process died).

| Column | Meaning |
|---|---|
| `id`, `job_id`, `attempt` | the attempt; `(job_id, attempt)` is unique |
| `kind`, `queue` | the job's, recorded on the attempt; `''` on a row an older release wrote |
| `outcome` | `started`, `success`, `error`, `timeout`, `snooze`, `cancelled`, `crashed`, `interrupted`. An `interrupted` attempt is one that its process's shutdown stopped before it finished. It is no failure: its job goes back to the queue at once, and [the first ten](guides/workers-and-concurrency.md#how-often-an-interruption-is-free) cost no attempt. One whose worker never started is always free, and has a `duration_ms` of 0 |
| `executor_class`, `executor_id` | which pool and which process ran it |
| `started_at`, `finished_at` | in UTC; `finished_at` is NULL while running and written once |
| `duration_ms` | start to finalize; NULL while running and for `crashed` |
| `queue_wait_ms` | claimable to started; NULL on older rows. A job that a shutdown handed back, or the lease sweep, keeps its due time, so its next attempt's wait includes the time the stopped one ran |
| `job_state` | the state the finalize applied (`succeeded`, `retryable`, `discarded`, `scheduled`, `cancelled`, or `available` when an interruption gave the job back), or, for a crash the lease sweep reclaimed, the state the sweep applied: `available`, or `discarded` when the crashed attempt was the job's last or its `DriverOpts.MaxCrashes`-th crash; NULL while running, when superseded, and on a row an older release or `SeedRun` wrote. The sweep writes it only on the run of the attempt it reclaimed: an older attempt that a retry with `RetryOpts.AllowRunning` left running keeps its run `started`, with no `job_state`, until it returns |
| `superseded` | true when the attempt finished after its claim was gone — its outcome was recorded but never applied, so the work may have run twice. An attempt the lease sweep crashed that then finished late keeps the `job_state` the sweep recorded and its sweep-time `finished_at` beside the late outcome. An older attempt the sweep left `started` records its own finish when it returns, superseded, with no `job_state` |
| `error_class`, `error_message` | for a failed attempt. A `snooze` may carry an `error_message` with no `error_class`: a worker that returned an error alongside its snooze, or a job deferred because the runner that claimed it does not register its kind (`jobs: unknown job kind`). So may a superseded `cancelled` run: a worker that returned an error after its runner's cooperative cancel (`RunnerConfig.CooperativeCancel`) stopped it, recorded as `jobs: job cancelled while running: <its error>`. An `interrupted` run always has one: `jobs: attempt interrupted by a shutdown: <its error>`, or only the first part when its worker never started |
| `cost_micros`, `enqueued_children`, `output` | what the worker reported. An `output` whose JSON was larger than `DriverOpts.MaxOutputBytes` (64 KiB by default) holds the marker `{"$truncated": true, "$bytes": <its marshaled size>, "$head": "<its first 1,024 bytes>"}` instead — exactly those three keys — and `JobRunView.OutputTruncated` is true |
| `error_fingerprint` | for an attempt whose outcome is `error` or `timeout`: its error group, 16 lowercase hex characters (see [error groups](#error-groups-what-is-failing)); NULL for every other outcome, and on a run written before the column existed, for which `JobRunView.ErrorFingerprint` computes it on read |
| `error_payload` | for a failed attempt, `{"message": …}`, the stored message; plus `"truncated": true` and `"message_bytes"` (its length before the cut) when the message was cut at 4,096 bytes (`JobRunView.ErrorTruncated`); plus `"stack"`, at most 16 KiB, when the worker panicked (`JobRunView.ErrorStack`). `JobRunView.ErrorPayload` returns it as stored, nil when the run has none |
| `progress`, `progress_at` | the last `RunProgress` the attempt's heartbeat wrote, as JSON (`{"percent": …, "message": …, "counters": {…}}`, each key optional), and when it wrote it, in UTC; NULL for an attempt that never reported or finished within one heartbeat. Written by an `UPDATE` of these two columns by `id`, at most once a heartbeat and only when the report changed, never after the claim is lost; a finished attempt keeps its last one. `JobRunView.Progress` and `ProgressAt`, and `RunningJob.Progress`, read them; a value that does not decode reads as nil |

**`job_run_finishes`** — the finish log: one `(finished_at, run_id)` per finished run, written in the same
transaction that sets `job_runs.finished_at`. It exists because `job_runs.finished_at` is deliberately not
indexed (an index there would cost the finalize its HOT update; see [Measured cost](#measured-cost)).
Join it to `job_runs` on `run_id = id` to find runs by finish time.

**`job_stats_hourly`** — the hourly rollups, keyed by `bucket_start_unix` (epoch seconds of the UTC hour),
`kind`, and `queue`. Every rolled hour holds three classes of row, each a complete sum of the same runs:

| Rows | `kind` | `queue` | Holds |
|---|---|---|---|
| group | the kind | the queue | one (kind, queue) |
| per-kind total | the kind | `''` | that kind across every queue |
| hour total | `''` | `''` | every kind and queue |

**Read exactly one class**, or you count every run two or three times. A per-kind chart reads
`queue = ''`; an overview reads `kind = '' AND queue = ''`; only a per-queue view needs the groups
(`kind <> '' AND queue <> ''`), which is what `Stats` reads for `StatsByQueue`. An hour with no runs and
no inserts has no rows: within the hours the rollups cover, a missing hour means nothing ran or arrived
(which hours those are, `Stats` reports in its `Coverage`), and an hour that only received inserts has
rows with `attempts` 0. Runs whose kind or queue cannot be resolved — an old row whose job is gone — group
under `(unknown)`.

| Column | Meaning |
|---|---|
| `attempts` | finished, non-superseded attempts |
| `success`, `error`, `timeout`, `snooze`, `cancelled`, `crashed`, `interrupted` | attempts by outcome (superseded excluded) |
| `superseded` | attempts that finished after losing their claim — to a cancel; an attempt the lease sweep reclaimed counts as `crashed`, even if it finished late |
| `discarded` | attempts that discarded their job — job-level failures |
| `dur_count`, `dur_sum_ms`, `dur_max_ms` | exact, over **successful** attempts only |
| `dur_p50_ms`, `dur_p95_ms`, `dur_p99_ms` | estimated within a few percent, never above the max |
| `wait_count`, `wait_sum_ms`, `wait_max_ms`, `wait_p95_ms` | queue wait, over non-superseded attempts |
| `cost_micros_sum` | summed `Result.CostMicros` |
| `enqueued` | jobs inserted in the hour, counted by the insert time in their UUIDv7 ids, soft-deleted ones included, and those that [expired](guides/expiring-jobs.md), which without an attempt are in no other column; 0 in an hour rolled before the column existed, until `RebuildStats` re-rolls it |
| `slowest_run_id` | the slowest successful attempt of the hour |
| `dur_hist`, `wait_hist`, `hist_version` | sparse `[[bucket, count], …]` histograms; `HistogramBounds(hist_version)` gives the bounds |

Derived numbers: jobs **succeeded** = `success`; jobs **failed** = `discarded`; **retries** =
`error + timeout + crashed − discarded`, never below zero (a crash that spent its job's last attempt is a
discard, not a retry); **success rate** = `success / (success + discarded)`. An `interrupted` attempt is neither a
failure nor a retry. One that spent its job's last attempt is in `discarded` as well, which makes the retries one too
low. A failed attempt that does not record the state it applied — one an older release wrote, or one `SeedRun`
imported — counts as the discard when its job is discarded at that attempt, and as a retry otherwise.

**`job_periodics`** — one row per schedule. Stable for SQL: `slug`, `kind`, `queue`, `cron_expr` and
`interval_seconds` (exactly one is set), `next_run_at` (the next fire), `last_enqueued_at`, `is_active`,
`paused_at`, `paused_by_type`, `paused_by_id`, `paused_reason`, `source`, `overlap_policy`,
`catch_up_policy`, and `max_catch_up`. A schedule fires only when
`is_active` is true and `paused_at` is NULL. `is_active` is the declaration's switch, which a host
declaring the schedule in `SchedulerConfig.Periodics` re-applies on every start, and `ReplacePeriodics`
when it is called; `paused_at` is when an operator paused it with `PausePeriodic`, NULL while it is not
paused, and nothing that declares a schedule writes it. `paused_by_type`, `paused_by_id`, and `paused_reason` are the actor who paused it, empty while
it is not paused. A paused schedule's `next_run_at` stays where the pause found it; `ResumePeriodic` moves
one that has passed to the first fire after now. `source` is `declared` when a scheduler's start,
`ReplacePeriodics` or reconcile last wrote the definition, `upserted` when `UpsertPeriodic` did, and empty
on a row no release since the column was added has written. `overlap_policy` (`allow` or `skip`), `catch_up_policy` (`missed`, `latest`,
or `none`), and `max_catch_up` (the cap on `missed`, 0 for the scheduler's `BackfillCap`) are the
schedule's policies ([Overlap and catch-up](guides/periodic-jobs.md#overlap-and-catch-up)), written on every upsert
like `is_active`; each column's default is the behavior every schedule had before it existed. A row your
own SQL writes with a policy the runtime does not know fails that schedule's fires until it is fixed.
`recent_jobs`, the schedule's latest fires, is internal: read it through `PeriodicHistory`.

**`job_audit`** — the control history: one row per change a control made, written in the transaction that
made the change, and never updated. Rows outlive the jobs and schedules they name; only
`DeleteAuditEntries` (or `SchedulerConfig.AuditRetention`) removes them. Stable for SQL:

| Column | Meaning |
|---|---|
| `id` | the entry's id |
| `created_at` | when the control made the change, in UTC; the entries one transaction wrote share it and order by `id` |
| `target_type`, `target_id` | what changed: `job` and the job's id, `periodic` and the schedule's slug, `queue` and the queue's name, `node` and the node's id, or `limiter` and the name of a limit, with the key behind it for the rule of one key (`customer=42`). `target_id` is text whatever type your schema gives `jobs.id`: compare it with bound values, never join it to another table's key |
| `action` | `retried`, `replayed`, `cancelled`, `paused`, `resumed`, `deleted`, `restored`, `purged`, `rescheduled` or `reprioritized` on a job; `paused`, `resumed`, `activated`, `deactivated`, `deleted`, `triggered` or `fires_skipped` on a schedule; `paused`, `resumed` or `limits_set` on a queue; `limits_set` on a limit; or `drain_requested` on a node |
| `actor_type`, `actor_id` | who ran the control: `user`, `agent`, or `system` (a control called with no actor), and the host's id for them |
| `reason`, `source`, `request_id` | why they ran it, the channel they used (`cli` from the CLI), and the request it came from; `''` when absent |
| `details` | a JSON object: `from_state` on every job entry; the retry options (`force`, `allow_running`, `reset_attempts`, `budget`, `delay_ms`) on `retried` and `replayed`; `was_running` on `cancelled`; `kind` and `state` on `deleted`, `restored` and `purged`, with the `unique_key` and `unique_active_key` a `deleted` job had and the `deleted_at` of a `restored` one; `from` and `to`, the old and new time in UTC or priority, on `rescheduled` and `reprioritized`; `cleared_expiry`, the [expiry](guides/expiring-jobs.md#bringing-a-job-back) in UTC that a `retried` or `rescheduled` job had and lost; `via` (`parent`, `replay` or `bulk`) on the entries a batched control wrote, with `parent_job_id` for `parent` and `operation_id` for `bulk`; `job_id`, the job the run enqueued, on `triggered`; `from` and `to`, the next fire before and after in UTC, on `fires_skipped`; `from` and `to`, the cap or the override before and after, on `limits_set`, `null` for none, also where a declared rule was in force; `{}` on every other entry |

**`job_kinds`** — the published kind catalog: one row per kind `PublishKinds` has published, upserted
by each publish and never deleted, so a kind no release registers any more keeps its row with an old
`published_at`. Stable for SQL:

| Column | Meaning |
|---|---|
| `kind` | the kind; the primary key |
| `description`, `args_schema`, `example_args` | what the worker declares: `''` and NULL when it declares nothing |
| `queue`, `priority`, `max_attempts`, `timeout_ms`, `expires_in_ms`, `executor_class` | what an insert of the kind defaults to; `timeout_ms` is NULL when there is no timeout, and `expires_in_ms`, how long after it is due a job may still [start](guides/expiring-jobs.md), when its jobs don't expire |
| `validates_args`, `custom_backoff`, `classifies_errors` | whether the worker implements `ArgsValidator`, `Retryable`, and `Classifier` |
| `on_end` | what follows the kind's jobs ([a kind's own list](guides/what-runs-next.md#a-kinds-own-list)), as the JSON of `KindInfo.OnEnd`; NULL for nothing |
| `published_by` | the last publisher: `PublishKindsOpts.Publisher`, else the process's `host:pid` |
| `first_published_at`, `published_at` | the kind's first publish, which never moves, and its last, in UTC |

**`job_error_groups_hourly`** — the error groups: one row per hour, kind, and fingerprint, holding that
hour's failed attempts of the kind that share the fingerprint. The stats rollup writes an hour's rows in
the same transaction as its `job_stats_hourly` rows, replaces them with them, and prunes them with them
(`StatsRetention`), so the two tables cover the same hours. A failure is an attempt whose outcome is
`error` or `timeout` and that was not superseded. Stable for SQL; `ErrorGroups` reads them merged with the
raw tail:

| Column | Meaning |
|---|---|
| `bucket_start_unix`, `kind`, `fingerprint` | the hour (epoch seconds of the UTC hour), the kind, and the group; the primary key |
| `error_class` | the hour's latest failure's class |
| `failures`, `discarded` | the hour's failures, and those of them that discarded their job |
| `first_run_id`, `last_run_id` | the hour's earliest and latest failing runs, by finish time and then id |
| `sample_message` | the latest failure's stored message, cut at 512 bytes |
| `rolled_at` | when the rollup wrote the row |

**`job_queue_samples`** — each queue's depth over time: one row per queue per pass of the Scheduler's
queue sampler (`QueueSampleInterval`), for every queue holding a live job, kept `QueueSampleRetention`.
Stable for SQL; `QueueDepthHistory` reads them in buckets:

| Column | Meaning |
|---|---|
| `queue`, `sampled_at` | the queue and the instant, in UTC; the primary key |
| `ready`, `scheduled_ahead`, `running`, `paused`, `held` | what `QueueDepths` reported for the queue at that instant |
| `oldest_ready_ms` | how long the queue's oldest ready job had been claimable, in milliseconds; 0 when nothing was ready |

**`job_nodes`** — the node registry: one row per process lifetime of a Node with `RegistryInterval` set,
written by the node when it starts, updated at each heartbeat and at once when `AddRunner` or `RemoveRunner`
changes its runners, stamped when it stops, and deleted once its
heartbeat is older than `SchedulerConfig.NodeRetention` by a registering Node that runs a Scheduler.
Stable for SQL; `ListNodes` reads it:

| Column | Meaning |
|---|---|
| `id` | the node's id, minted when it starts; the primary key |
| `executor_id` | the node's `host:pid`: the `job_runs.executor_id` of its runs |
| `host`, `version`, `commit_hash` | the hostname, and the `Version` and `Commit` the host set; `''` when unset |
| `started_at`, `heartbeat_at`, `stopped_at` | when the node started, last heartbeated, and stopped, in UTC; `stopped_at` is NULL while it runs, and for a node that died |
| `scheduler` | whether the node runs a Scheduler |
| `draining`, `drain_requested_at` | whether the node has stopped its runners' claims, and when `RequestDrain` asked it to; NULL until then |
| `runners` | a JSON array, one object per runner on the node, in the order it joined: its `name` (left out when unset), `queues`, `executor_class`, `concurrency`, and `in_flight` at the last write |
| `kinds` | a JSON array: every kind the node's runners' registries register, sorted |
| `runtime_version` | the release of go-flywheel that the node runs, which the node writes itself; `devel` for a build of none, and `''` for a node of an older release, from before the column |

**`job_queues`** — the queue state: one row per queue an operator has paused or capped, created by
`PauseQueue` or `SetQueueConcurrency` and kept after `ResumeQueue`. Stable for SQL; `ListQueues` reads it:

| Column | Meaning |
|---|---|
| `queue` | the queue; the primary key |
| `paused_at` | when the queue was paused, in UTC; NULL while it is not paused |
| `paused_by_type`, `paused_by_id`, `paused_reason` | the type, id, and reason of the actor who paused it; `''` while it is not paused |
| `max_concurrency` | the most of the queue's jobs a Runner serving it runs at once, set by `SetQueueConcurrency`; NULL with no cap |
| `updated_at` | when a pause, a resume, or a cap last changed the row, in UTC |

**`job_limits`, `job_keys` and `job_key_nudges`** — the rules of the [limits](guides/limits-and-admission.md), the keys in use, and
those of them that the runtime is to look at again. All three are internal: read them through `ListLimits`, `ListLimitKeys` and `GetLimitKey`, and
change a rule with `SetLimit`. To put a job under a limit from SQL, see [Direct SQL](#a-job-from-sql).

**`job_run_logs`** — the lines workers logged, one row per line an attempt captured: written only by a
Runner with `RunnerConfig.CaptureLogs` set, on the attempt's heartbeat and once after its finalize, never
updated, and deleted with the job's runs (retention, `PurgeJob`), before the runs.
Stable for SQL; `ListRunLogs` reads it:

| Column | Meaning |
|---|---|
| `run_id`, `seq` | the attempt (`job_runs.id`) and the line's place in it, counting from 1 in capture order; the primary key. A truncated attempt's last line is `jobs: run log truncated`, at warn, with `{"dropped_lines": n}` |
| `job_id` | the job, which the delete with its runs reads by (`job_run_logs_job`) |
| `logged_at` | when the line was logged, in UTC |
| `level` | slog's level as an integer: -4 debug, 0 info, 4 warn, 8 error, or any value between; `RunLogLine.Level` names it |
| `message` | the line's message |
| `attrs` | the attributes the worker gave the line, as a JSON object nested by group; `{}` with none. The attributes the Runner binds onto `Job.Logger` are never stored |

### Time and zones

Every timestamp is stored in UTC. On PostgreSQL every timestamp column is `timestamptz`, so this is invisible.
On SQLite timestamps are text and compared as text, which is only a time comparison in one zone and one format:
in SQL of your own, write and compare them as `2006-01-02 15:04:05.999999999+00:00` in UTC (the Go API does it
for you, whatever zone a time you pass is in). They read back in UTC too; call `.Local()` to show one in the
host's zone. An earlier release stored most of them in the clock's zone; `Migrate`, and a `Runner`'s, a
`Scheduler`'s or a `Sweep`'s start, convert those ([`NormalizeRunTimestamps`](#maintenance)).

Rollup hours are UTC hours. `StatsSeries` sums them into calendar days in any zone whose offset is a whole
number of hours (a day across a DST change is 23 or 25 hours); a half-hour zone such as `Asia/Kolkata` is
refused for day buckets.

### Metadata keys the runtime reads

A job's metadata object is the producer's: `InsertOpts.Metadata`, a `FollowUp`'s, and an `InsertHook`'s
keys, which a worker reads back as `Job.Metadata` and `GetJob` returns. Four keys are the runtime's:

| Key | Constant | Set by | Read by |
|---|---|---|---|
| `request_id` | `MetadataKeyRequestID` | the insert: `InsertOpts.RequestID`, else the inserting context's. No caller or hook can set it | the Runner, onto the worker's context and `Job.Logger` |
| `traceparent` | `MetadataKeyTraceParent` | the host, usually through an `InsertHook` such as `flywheelotel.NewInsertHook` | the finalize, which copies it forward; a tracing middleware |
| `tracestate` | `MetadataKeyTraceState` | the host, beside `traceparent` | as `traceparent` |
| `flywheel_ended` | none: read it with `Job.Ended` | the end of a job, on each [continuation](guides/what-runs-next.md) it enqueues. An insert drops it from a caller's or a hook's metadata, so a copy of `Job.Metadata` carries none | `Job.Ended`, `JobDetail.Ended` |

What a new job takes from the job that caused it:

| New job | `request_id` | `traceparent` and `tracestate` |
|---|---|---|
| A worker's follow-up (`Result.FollowUps`) | the finishing job's | the finishing job's, unless the follow-up's metadata or the Runner's hook sets either key |
| A continuation, whoever ends the job | that of the job it follows, which for a group is the parent | the same job's, unless the hook of the Runner or the Scheduler sets either key |
| A periodic fire | the Scheduler's context's, usually none | none: it starts a new trace |
| A retry, a snooze, a replay | its own: a job's metadata never changes | its own |

The two trace keys travel together, and each is inherited only as a string of 1 to 512 bytes. They count
toward `MaxMetadataBytes`, but never fail a finalize: a job they would push past the limit is inserted
without them. `flywheel_ended` doesn't count toward it. The finalize decodes the metadata only when it inserts a row.

<br>

## The read APIs

Every read takes a `context.Context` and the `flywheel.Executor` to read through — a pool, or a transaction
of yours; one on a replica is fine, except for `WaitForJob` — and returns JSON-tagged values. None writes.
Wrap the pool once ([`DATABASE.md`](DATABASE.md#the-executor) has the adapters for pgx and `database/sql`)
and pass the same executor to every read.

Every list read returns at most `MaxReadLimit` (200) rows: `QueryJobs`, `ListChildren`, `ListRunFinishes`,
`RecentRunFinishes`, `ListJobs`, `ListFinished`, `ListRunning`, `SlowRuns`, `RecentFailures`, `ListRuns`, `ListAudit`,
`ListLimitKeys`, `ListNodes`, and `ListNodeStarts`. A larger `Limit` is clamped rather than refused, so a handler
can pass a request's limit through; one that asks for a row more than its page, to learn whether another
follows, keeps its page below 200. `ListKinds`, `ListQueues` and `ListLimits` return every row: they list your kinds,
your queues and the names of your limits, which are few, since programs give them, and a cut list would hide one. The keys of
a limit can be as many as your customers, and come in pages.

### Live: what is happening now

**`ListRunning(ctx, db, ListRunningParams{Kind, Queue, Limit, WithBaseline})`** — the jobs running now,
longest-running first, each with its attempt, executor, `Elapsed`, and whether its lease has expired (the
process stopped renewing — usually because it died; the next lease sweep will reclaim it). A job claimed a
moment ago whose attempt row has not landed yet is reported as `Starting` rather than dropped. With
`WithBaseline`, each run is compared to its kind's baseline p99 and flagged `Slow` past
`max(3 × p99, p99 + 1m)` — only for a kind with at least 200 baseline samples. Served by
`jobs_running_leased`, joined to each attempt by the `job_runs_job_attempt` unique index. Each running job
also carries `Progress`, the last report its worker set with `Job.SetProgress` that a heartbeat wrote: a
percent, a message, and up to eight counters, or nil until the first write. It is at most one heartbeat
behind the worker, and a run that ends keeps its last one, which `ListRuns`, `LatestRun`, and `GetJob`
return as `JobRunView.Progress` with `ProgressAt`.

**`QueueDepths(ctx, db)`** — per queue: ready now, scheduled ahead, running, paused, held, and the oldest ready
job's age (the lag). The same access paths as `SampleQueueHealth`, the whole-queue gauge snapshot behind
`/metrics`, which counts every state but `succeeded`: succeeded jobs are most of a retained table, and a
sample that counted them would read it all on every scrape. Both count a job past its [expiry](guides/expiring-jobs.md) as
ready until the scheduler has ended it.

**`CountActiveByKind(ctx, db)`** — in-flight jobs per (kind, queue, state), non-terminal states only, on
`jobs_state`. This, not a `GROUP BY kind` over all of `jobs`, is the per-kind backlog read.

**`SchedulerLeader(ctx, db)`** — which scheduler leads, under which fence, and when its lease expires, or
`ErrNoLeader` when none has led yet ([One leader](guides/scheduler-and-retention.md#one-leader-however-many-schedulers)).

**`ListPeriodics(ctx, db)`** — every schedule, by slug: its kind, queue, cron or interval, `NextRunAt`,
`LastEnqueuedAt`, `Active`, and `Paused` with `PausedAt` and `PausedBy` (the type, id, and reason of the
actor who paused it); `Source`, the path that last wrote it (`PeriodicDeclared` or `PeriodicUpserted`,
empty on a row written before the column existed); `LastJobID`, the job of its newest fire, scheduled or
manual; and `TimeZone`, the zone its cron names with `CRON_TZ=` or `TZ=` (empty for an interval, and for a
cron without one, which runs in the scheduler clock's zone). A schedule fires only when it is `Active` and
not `Paused`; see [`job_periodics`](#tables-and-columns) for which switch is whose.

**`PeriodicHistory(ctx, db, slug)`** — a schedule's latest fires, newest first, at most
`PeriodicHistorySize` (20): each `PeriodicFire`'s job, its fire time (a scheduled fire's bucket, or when
`TriggerPeriodic` ran, with `Manual` set), the job's `State`, and its latest run's `Outcome` and
`FinishedAt`. A job retention removed keeps its id and fire time, with an empty state. Three bounded reads:
the schedule by slug, the fired jobs by primary key, and their latest runs by `job_runs_job_attempt`.

**`NextPeriodicFires(view, after, n)`** — a schedule's next `n` fire times after `after`, at most
`MaxNextFires` (100), computed from a `PeriodicView` without reading the database: a cron in its
`CRON_TZ=` zone, or in `after`'s zone when it names none; an interval, or a cron of `@every`, on its grid from
`NextRunAt`. They are the times the scheduler fires at, also when
[the clocks change](guides/periodic-jobs.md#time-zones-and-clock-changes). A paused or inactive schedule is listed
as if it ran.

**`WaitForJob(ctx, db, id)`** — blocks until one job reaches a terminal state and returns its `JobView`:
one primary-key read at once, then every 500 ms doubling to 5 s. `ctx` is the only bound; at the deadline
it returns the last view and an error naming the state the job was still in. A job that [expired](guides/expiring-jobs.md) ends
the wait once it is ended, which takes a Scheduler or `ExpireJobs`. A missing job returns
`ErrJobNotFound` at once. `WaitForJobWithOptions` takes `WaitOpts{PollInterval, MaxPollInterval, States}`.
Wait on the primary, or the executor the job was written through: a lagging replica reads a job enqueued
(or named by a collision) a moment ago as missing, and the wait returns `ErrJobNotFound` for work that
exists — which breaks enqueue-or-join.

### Recent: what just happened

**`ListFinished(ctx, db, ListFinishedParams{States, Kind, Queue, Since, Before, Limit})`** — the most
recently finished jobs, newest first by `(finalized_at, id)`. One `LIMIT n` range scan per requested
terminal state on `jobs_finished`, merged in Go. Page with `Before: &FinishedCursor{FinalizedAt, ID}` from
the previous page's last job. A state listed twice is read once.

**`RecentFailures(ctx, db, RecentFailuresParams{Since, Limit})`** — discarded jobs with the error of the
attempt that discarded them; also on `jobs_finished`. An expired job is none of them. It reads only the columns it reports,
and only each job's own final attempt — no args, outputs, or error payloads.

**`ListJobs(ctx, db, ListJobsParams{State, Kind, Queue, BeforeID, Limit})`** — jobs newest first *by id*.
Ids are UUIDv7, so id order is insertion order and the primary key serves the page; `BeforeID` pages it.
For several values of a field, a time window, or another order, use [`QueryJobs`](#finding-jobs).

**`ListRuns(ctx, db, jobID, ListRunsParams{BeforeAttempt, Before, Limit})`** — one job's attempts with
every column above, newest attempt first. A zero `Limit` reads the newest 200 attempts. Page with
`BeforeAttempt` set to the previous page's last `Attempt`; `Before` (a `created_at` cursor) also works, and
is zone-proof on SQLite.

**`GetRun(ctx, db, runID)`** — one attempt by its run id, with the same columns: what a link from a log line,
an `Observer` event, or a feed entry opens. A run that doesn't exist, or that retention has deleted, is
`ErrRunNotFound`.

**`LatestRun(ctx, db, jobID)`** — one job's newest attempt and `true`, or `false` when it has none yet:
`ListRuns` with `Limit: 1`. After `WaitForJob` reports a job succeeded, it is the attempt that succeeded,
with the worker's `Output`. A job that `FindJob` reads `cancelled` while its run at the job's `Attempt` still
reads outcome `started` is a cancel still waiting on a running attempt: the worker has not returned yet.

**`GetJob(ctx, db, id)` / `GetJobWithOptions(ctx, db, id, GetJobOpts{MaxArgsBytes})`** — one job in full, the read
behind a page that shows a single job: its `JobView`, plus its args as stored, its metadata, both unique keys, its
timeout and lease, what follows it and its children (`OnEnd`, `OnChildrenEnd`), what it follows (`SourceJobID`, and
`Ended`, how that job ended), `CancelPending`, and `LatestRun`, the run of the attempt the job names. It returns what
is stored, unredacted. Args are measured in SQL and selected in the same statement only within `MaxArgsBytes` (1 MiB
at zero; a negative bound loads any size), so a larger payload never leaves the database: the detail reports its size
(`ArgsBytes`) and `ArgsOmitted`. `CancelPending` is the cancel `LatestRun` shows above, read for you: the job is
cancelled and the run of its current attempt still reads `started`; it stays true if that attempt's process died. Two
keyed reads — the `jobs` primary key, then `job_runs_job_attempt` — with no transaction of their own; a missing or
soft-deleted job returns `ErrJobNotFound`. `JobView`, and every list read here, carries no args or metadata.

**`SlowRuns(ctx, db, SlowRunsParams{Kind, Since, MinDuration, Limit})`** — the slowest finished runs in a
short window (24 hours by default), any outcome — a timeout is a slow run. A range of `job_run_finishes`;
for slow runs further back, read the hourly `SlowestRunID` from `Stats`.

**`ListRunLogs(ctx, db, runID, ListRunLogsParams{AfterSeq, MinLevel, Limit})`** — the lines one attempt's
worker logged, as a Runner with `CaptureLogs` kept them: each `RunLogLine` its `Seq`, `LoggedAt` (UTC),
`Level` (`DEBUG`, `INFO`, `WARN`, `ERROR`, or an offset such as `INFO+2`), `Message`, and `Attrs`, the
worker's attributes as a JSON object (nil when it has none). Ascending by `Seq`, after `AfterSeq`, at or
above `MinLevel` when it is set, at most `Limit` (200 at zero, `MaxReadLimit` at most); a range of the
`job_run_logs` primary key. A running attempt's lines arrive on its heartbeat, so a log viewer polls with
`AfterSeq` set to the last `Seq` it read. A run with no lines, or one that does not exist, reads as an empty
slice; an empty run id or a negative `AfterSeq` is a `*ValidationError`.

### The feed: every finish, once

**`ListRunFinishes(ctx, db, ListRunFinishesParams{After, Since, Settle, Kinds, Queues, Limit})`** — the
finish log read in order, ascending by `(finished_at, run_id)`, a page at a time: the feed an activity view
polls for what just finished. Each `RunFinish` is one finished run: when it finished, its run and job ids,
kind, queue, and attempt, its outcome, the job state its finalize applied, its error class, its duration,
and whether it was superseded. Start with `Since` (a finish at `Since` is included), or with neither
`Since` nor `After` to start at the horizon, then poll with `After` set to the previous page's
`NextCursor`, which is always set: every finish is read once, in order, and a poll with nothing new
returns an empty page and the same cursor. The cursor is opaque, prefixed `rf1.`, and exact to the
nanosecond.

A finalize stamps its finish before it commits, so a commit can land behind a reader that has already read
past its time. A page therefore stops at the horizon, now minus `Settle` (`DefaultFeedSettle`, 5 s, at zero; now is
the database's on PostgreSQL, unless the context carries a clock), and reports it as `Horizon`: a finish younger than
that waits for a later poll, so a finalize that commits within `Settle` of its finish is never passed by the cursor. A host
whose commits can lag longer raises `Settle`, and every finish reaches the feed that much later. The time a
runner's finalize, or the sweep, waits for a busy SQLite file doesn't count: the finish is stamped once it
has the file. A `CompleteTx` stamps the finish when it is called, so commit soon after it.

A page scans at most 1,000 finish-log entries: one range of `job_run_finishes`' primary key, each entry
joined to its run by key. `Kinds` and `Queues` (any of, on the run's kind and queue) filter the entries
scanned, and the cursor moves past every one of them, so a narrow filter returns a short or empty page
rather than a long scan; polled again from its cursor, it catches up 1,000 entries a poll. `Limit` caps the
finishes returned (100 at zero, 200 at most), and a full page's cursor follows its last finish. An entry
whose run retention has deleted is scanned and skipped. A cursor the feed did not issue is refused with a
`*ValidationError` naming `after`, and a negative `Settle` with one naming `settle`.

**`RecentRunFinishes(ctx, db, RecentRunFinishesParams{Before, Kinds, Queues, Limit})`** — the same log,
descending: the first page is the newest finishes, and `Before`, set to the previous page's `NextCursor`,
reads older ones until `NextCursor` is empty. Its rows, filters, `Limit`, and 1,000-entry scan are the
feed's, so a page can be short, or empty, and still have a cursor. It has no settle window: a finalize that
commits after a page was read can land above that page's cursor, and paging back never returns it. So a
view refreshes by reading its first page again, and a consumer that must see every finish polls
`ListRunFinishes`. Its cursor is prefixed `rr1.`; one it did not issue, the feed's included, is refused with
a `*ValidationError` naming `before`.

### Finding jobs

**`QueryJobs(ctx, db, JobQuery{…})`** — the jobs a filter matches, one page at a time: the read behind a
filtered job list. Every field narrows the match, and the values within a field widen it:

| Field | Matches |
|---|---|
| `States`, `Kinds`, `Queues` | any of the values |
| `Tags` | a job carrying any of the tags |
| `LimitNames` | a job under any of the limits with these names, at most 200, whatever its key |
| `LimitKeys` | a job under any of exactly these limits, name and key, at most 200. An empty `Key` matches the jobs that give none, and not those of every key |
| `HoldReasons` | a held job, by why it is held: `limit` waits for its limit to have room, and `due` is under a limit and not due yet |
| `IDs` | these ids, at most 200 |
| `ParentJobID` | the children of one job |
| `SourceJobID` | the jobs that follow one job, or the end of its children: its [continuations](guides/what-runs-next.md), whatever became of them. The index `jobs_source` serves it |
| `PriorityMin`, `PriorityMax`, `AttemptMin`, `AttemptMax` | an inclusive range; a nil end is open |
| `CreatedFrom`, `CreatedTo` | `[from, to)` by insert time, applied to the UUIDv7 id at millisecond precision, so the primary key serves it and a job inserted under a simulated clock is found where its id puts it |
| `ScheduledFrom`, `ScheduledTo`, `FinalizedFrom`, `FinalizedTo` | `[from, to)` on `scheduled_at` or `finalized_at` |
| `ArgsContains`, `MetadataContains` | a job whose args or metadata contain this JSON object (PostgreSQL's `@>`), within a created window of at most `MaxContainmentWindow` (7 days; `CreatedTo` zero means now) |
| `ErrorClasses` | a job whose latest attempt failed with any of these error classes |
| `Fingerprint` | a job whose latest attempt stored this error fingerprint, 16 lowercase hex characters, as [error groups](#error-groups-what-is-failing) name them |
| `ErrorContains` | a job whose latest attempt's error message contains this text, in any case, with `%`, `_`, and `\` matching only themselves; within a created window of at most `MaxContainmentWindow`, on PostgreSQL |

The database compares the ids. Where `parent_job_id` and `source_job_id` are `uuid` columns, an id matches in any form
that PostgreSQL reads, and one that is no uuid is its error (a 400 `invalid_request` in the operator API). Where they are
text, an id matches only as the runtime writes it.

Soft-deleted jobs never match, unless `Deleted` is set, which lists those alone, each with its `DeletedAt`.
Each `JobListItem` is the job's `JobView`, its metadata as stored, and
`LatestRun`, a `RunSummary` of the run of the attempt the job names: its outcome, error class, and the
error's first line, cut at 256 bytes. No list loads args.

The last three are the latest-run filters: they match a job by the run of the attempt it names, so an
earlier attempt's failure never matches, and neither does a job never claimed or one whose current attempt
is still running. A run written before fingerprints were stored never matches `Fingerprint`. Set together,
they are one `EXISTS` over each candidate's latest run, a probe of `job_runs_job_attempt` per job the other
filters let through, and no index serves the error columns themselves, so they cost what the candidates
cost. A filter that matches few jobs, or none, can read every run on PostgreSQL to learn so; beside a
created window, a kind, or a state that narrows the candidates first, it reads a short stretch.
[Measured cost](#reads) has each at a million jobs.

Four sorts, each broken by the id so a page boundary never falls between two rows it cannot tell apart:

| `Sort` | Order | Reads |
|---|---|---|
| `JobSortNewest` (the zero value) | id, descending: insert order | the primary key, or a filter's explorer index |
| `JobSortOldest` | id, ascending | the same, forward |
| `JobSortFinished` | `finalized_at`, then id, descending; `States` terminal only | one `jobs_finished` range per state, merged |
| `JobSortScheduled` | `scheduled_at`, then id, ascending; `States` non-terminal only | the claimable jobs within the filter, sorted |

A page holds `Limit` items: 50 at zero, never more than 200. `NextCursor` is set only when another page
exists; pass it back as `Cursor` with the same sort. It is opaque, prefixed `jq1.`, bound to its sort and
not to the filter: a cursor used with a changed filter reads that filter's rows past the cursor's key.
Before any statement runs, a query is refused with a `*ValidationError` naming its field: an unknown
state or sort, a minimum above its maximum, an empty or inverted window, more than 200 ids, names or limits (`ids`,
`limit_names`, `limit_keys`), a limit's name that is empty or has an `=` in it (the same two), an unknown reason of a hold
(`hold_reasons`), the finished sort without terminal states or the scheduled sort without waiting ones (`states`), a containment filter
that is not an object or searches more than seven days, an unknown error class (`error_classes`), a
fingerprint that is not 16 lowercase hex characters (`fingerprint`), an `ErrorContains` that searches no
created window or one wider than seven days (`error_contains`), and a cursor that is malformed or from
another sort. A containment filter or `ErrorContains` on SQLite returns `ErrUnsupportedDialect`;
[`CONTRACT.md`](CONTRACT.md#what-sqlite-does-differently) lists what else SQLite does differently.

**`CountJobs(ctx, db, q)` / `CountJobsWithOptions(ctx, db, q, CountOpts{Cap})`** — how many jobs `q`
matches, counted honestly and cheaply: exact up to the cap (`DefaultCountCap`, 10,000, at zero; at most
`MaxCountCap`, 100,000), and past it `{N: cap, Capped: true}` with `Estimate`, PostgreSQL's planner estimate
of the full count (at least the cap plus one; 0 on SQLite). It counts a sub-select limited to the cap
plus one, so it never reads further, and it ignores the query's sort, cursor, and limit. Show
`10,000+`, or `≈ 1.2M` from the estimate, rather than a number the read could not afford.

### The explorer index set (opt-in)

`ExplorerIndexSet(dialect)` returns five indexes that make the query's common shapes fast. They are
outside `IndexSet`: `Migrate`, `InstallIndexes`, and `InspectIndexes` never install or report them, and
you choose which to pay for.

| Index | Serves | Size at 1M jobs |
|---|---|---|
| `jobs_explore_kind` `(kind, id)` | a kind filter, newest or oldest first, and its count | 65 MB |
| `jobs_explore_queue` `(queue, id)` | a queue filter, the same | 65 MB |
| `jobs_explore_state` `(state, id)` | one state, newest or oldest first | 65 MB |
| `jobs_explore_tags`, GIN on `tags` (PostgreSQL) | a tag filter; only tagged jobs enter it | 0.8 MB with a tenth of jobs tagged |
| `jobs_explore_limit` `(limit_name, limit_key, id)` | one key of a limit, newest or oldest first; only jobs under a limit enter it. Without it the runtime's own indexes serve a key's jobs that wait for the limit, and those in the states `available`, `running`, `retryable` and `scheduled` | not measured |

**What one buys.** A filter whose matches are common among the newest jobs is served by a short walk of
the primary key, index or not. One whose matches are rare there, or long past, walks far without its
index: at a million jobs, the newest page of a kind that last ran a month ago took 203 ms
without `jobs_explore_kind` and 1.0 ms with it, and a tag a thousandth of the jobs carry
19.7 ms against 12.8 ms.

**What one costs.** Every state transition on `jobs` writes every index on it (see
[`TUNING.md`](TUNING.md#explorer-indexes-and-their-write-cost)): on a zero-work drain each B-tree explorer
index cost about 280 bytes of WAL per job, +11%, with no measurable throughput loss, and the tags index
costs only the tagged jobs. [`BENCHMARKS.md`](BENCHMARKS.md#the-job-query-and-its-opt-in-indexes) has the
reads with and without each, and each one's write cost.

**Library-owned install.** Pass the entries you want; they are created, repaired, and reconciled with
`IndexSet`'s, by the same rules:

```go
set, err := flywheel.ExplorerIndexSet("postgres") // or "sqlite", which has no tags index
if err != nil {
    return err
}
// The first two entries are the kind and queue indexes.
err = flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{ExtraIndexes: set[:2], Concurrently: true})
```

`InstallIndexesWithOptions(ctx, db, IndexOpts{ExtraIndexes: …})` does the same without the tables.

**Host-owned install.** Copy each chosen entry's `DDL` into your migrations, byte for byte, and assert it
in CI with the same entries:

```go
drift, err := flywheel.InspectIndexesWithOptions(ctx, db, flywheel.InspectIndexOpts{ExtraIndexes: chosen})
// empty drift: IndexSet's indexes and your chosen explorer indexes are installed as declared
```

An entry you did not install is never drift until you pass it. An extra index whose name `IndexSet`
declares, or a name given twice, is refused with a `*ValidationError` naming `extra_indexes`.

### Children and trees

**`ListChildren(ctx, db, parentJobID, ListChildrenParams{States, Cursor, Limit})`** — one job's children,
newest first by id, a page at a time, each a `JobListItem` as `QueryJobs` builds it: its view, its
metadata, and its latest run. `States` keeps any of its states; `Limit` is 50 at zero and 200 at most;
`NextCursor`, prefixed `jc1.`, is set while another page exists. Soft-deleted children never appear, and a
parent with none, or one that does not exist, reads an empty page. Each page is one range of
`jobs_parent_state`.

**`JobTree(ctx, db, rootJobID, JobTreeParams{MaxDepth, MaxNodes})`** — a job and what came of it, breadth
first: under each job, the jobs that [follow it](guides/what-runs-next.md) (`Continuations`) and its children
(`Children`), both newest first by id.

- **The bounds.** It lists at most `MaxDepth` levels below the root (`DefaultTreeDepth`, 5, at zero; `MaxTreeDepth`,
  10, at most) and `MaxNodes` nodes in all, the root included (`DefaultTreeNodes`, 500; `MaxTreeNodes`, 2,000).
- **A node** is the job's `JobView`, its `Depth`, its `ChildCount` (every child, listed or not), and what the walk listed
  under it: `Continuations`, the jobs that follow it, and `Children`. `Nodes` counts the nodes listed, and `Truncated`
  says a bound left a job unlisted.
- **What a cut tree shows.** The node budget takes a level's jobs in order, and what follows a job before its
  children, the newest first. So it shows what follows a wide batch, and its newest work.
- **A job that a chain comes back to** is listed once, and an unknown or soft-deleted root returns `ErrJobNotFound`.
- **The cost.** The walk reads one level at a time, the same statements on PostgreSQL and SQLite: a grouped count of
  what is under the level's jobs, then the jobs that fit the budget, at most three statements a level, and one more
  where something follows. `jobs_parent_state` and `jobs_source` serve them, so a fan-out of any width costs what the
  bounds allow.

**`Progress(ctx, db, parentJobID)`** — a batch's children counted by state; `ProgressMany` counts several batches
in two reads, however many ([Progress and controls](guides/what-runs-next.md#progress-and-controls)). Every read here takes the
`BatchID` of an `InsertBatch` as it takes a parent's id.

**`ChildOutputsWithOptions(ctx, db, parentJobID, ChildOutputsOpts{States, Before, Limit})`** —
`ChildOutputs` for any states: each matching child with its latest recorded attempt's number and output,
newest first by `created_at`, `Before` a `created_at` cursor. With `States` set to succeeded, retryable,
and running, a batch's view shows what its children have produced before the batch has finished; a running
child reports its current attempt, whose output is empty until it finishes. Zero `States` reads the
terminal states, as `ChildOutputs` does, and a zero `Limit` reads every match, so a display page passes
one. Children that one transaction inserted, such as the follow-ups of one result, share a `created_at`, so
`Before` can't page among them: use `ListChildren` for that.

### History: how it has been going

**`Stats(ctx, db, StatsParams{From, To, Kind, Queue, MaxRawSpan, GroupBy})`** — per-kind `KindStats` for a
window: attempts by outcome, jobs enqueued, jobs succeeded and discarded, retries, superseded attempts,
success rate, `Duration` (successful attempts) and `QueueWait` as `{Count, Avg, P50, P95, P99, Max}`, cost,
and the slowest run — plus a `Total` and a `Coverage` saying how it was served. `GroupBy` keys the entries
instead by queue (`StatsByQueue`, each with `Queue` set and `Kind` empty) or by kind on each queue
(`StatsByKindQueue`, both set), sorted by their keys; `Total` is the same whatever the grouping. A queue's
throughput, failure rate, and wait need no summing on your side.

`Enqueued` counts the jobs inserted in the window, by the insert time their UUIDv7 ids carry rather than
`created_at` (which a fixed or simulated clock can stamp with another time), soft-deleted jobs included:
the arrivals to set against the attempts that finished. Of a batch, its items count, and its own row doesn't. A
queue whose `Enqueued` outruns its `Attempts`, hour after hour, is falling behind, or its jobs
[expire](guides/expiring-jobs.md). A job inserted with an id of your own counts in the hour its id's leading 48 bits name.

It is a hybrid read. Whole hours the rollups cover — `[Coverage.RolledFrom, Coverage.RolledThrough)`, the
range `job_stats_progress` records — come from `job_stats_hourly`; the rest — the hours past the rollup's
watermark, a partial hour at either edge, and any hours older than the rollups reach (`StatsRetention`)
— is aggregated from raw runs by the same function the rollup runs. Both halves count with the same
histograms, so the answer is identical whether an hour came from a rollup or from raw runs; a randomized
oracle test holds this to equality. With the rollup off the whole window is read raw — correct, only
slower — and a window that would read more than `MaxRawSpan` (7 days by default) of raw runs fails with
`ErrStatsNotRolledUp`, naming the fix. The cap counts raw *activity*, not the clock: each raw part is
measured from the first run that finished or job that was inserted in it, so a "last 90 days" window on a
database with two weeks of history, or one reaching back past the rollups into hours retention has
emptied, is served.

**`StatsSeries(ctx, db, SeriesParams{From, To, Kind, Queue, Interval, Location})`** — one point per hour or
per local day, empty buckets included, each a `KindStats` for the bucket. Served exactly like `Stats`.

**`Baselines(ctx, db, window)`** — each kind's p50/p95/p99 success duration, sample count, and discard
rate over the window of rolled hours ending at the watermark (7 days by default). It is memoized per
database and window until the rollup next writes — in any process — so polling it costs one primary-key
read.

**`Anomalies(ctx, db, AnomalyParams{Hour, BaselineWindow, Thresholds})`** — the kinds behaving unlike
their own baseline at an hour; see [What the anomaly detector catches](#what-the-anomaly-detector-catches).

### Error groups: what is failing

Every attempt that ends in `error` or `timeout` stores a fingerprint (`job_runs.error_fingerprint`): 16
lowercase hex characters over its kind, its error class, and its message as stored, with the values that
differ between two occurrences of one failure masked. `NormalizeErrorMessage` is that masking — UUIDs,
email addresses, URLs, hex runs of eight or more, quoted values, and numbers become `<uuid>`, `<email>`,
`<url>`, `<hex>`, `<q>`, and `<n>`, whitespace collapses, and the result is cut at 512 bytes — and
`ErrorFingerprint(kind, class, message)` computes the fingerprint a message gets, so a host can match a
fingerprint to a message of its own. The rules are `ErrorFingerprintVersion` 1, pinned by golden vectors;
a change to any of them is a new version, after which groups restart.

A worker whose messages vary while its failure is one thing — an upstream's error code — names the
failure itself: an error in its chain that implements `ErrorFingerprinter` with a non-empty `Fingerprint()`
replaces the message in the hash, so every attempt that returns it joins one group. A run written before
fingerprints were stored has none in the column; `JobRunView.ErrorFingerprint` and `ErrorGroups` compute
it from its kind, class, and message.

**`ErrorGroups(ctx, db, ErrorGroupsParams{From, To, Kind, Fingerprint, Limit, WithHourly, MaxRawSpan})`** —
a window's failures grouped by kind and fingerprint, most failures first (then by kind and fingerprint), at
most `Limit` (50 by default, `MaxReadLimit` at most). Each `ErrorGroup` carries `Failures`, `Discarded`
(those that ended their job), and `Retried`; the latest failure's `ErrorClass` and its message as
`SampleMessage` (512 bytes at most) and normalized as `Message`; and `FirstSeen`, `FirstRunID`,
`LastSeen`, and `LastRunID`. `LastSeen` is the window's latest failure; `FirstSeen` reaches back past the
window over every retained rollup hour before `To`, so a group that started yesterday says so. Each time is
the run's finish while the run is kept and the start of its rollup hour once retention has deleted it.
`WithHourly` adds one count per UTC hour the window touches, for a window of at most seven days.

It is served exactly as `Stats` is — rolled hours from `job_error_groups_hourly`, the rest raw, capped by
`MaxRawSpan` — plus one indexed probe of `job_error_groups_fingerprint` per returned group for its first
sighting and one primary-key read of the sighting runs' finish times. Hours the rollup closed before it
wrote error groups hold none until `RebuildStats` re-rolls them.

### Queue depth over time

**`QueueDepthHistory(ctx, db, QueueHistoryParams{Queue, From, To, Step})`** — one queue's depth over
`[From, To)` (`To` zero is now), one `QueueDepthPoint` per bucket, empty buckets included. Each point holds
the bucket's `Start`, how many `Samples` fell in it, and the maximum of each of `Ready`, `ScheduledAhead`,
`Running`, `Paused`, `Held`, and `OldestReadyAge` over them, so a spike shows rather than averaging away. A
bucket with no sample — the sampler was off, or the queue held no live job — has `Samples` 0. `Step` is a
whole number of minutes; zero selects the smallest that keeps the points at or under `MaxHistoryPoints`
(1,440): a day reads one-minute buckets, a month thirty-minute ones. Buckets start on `Step` boundaries of
the Unix epoch, so two reads of overlapping windows agree on them.

It reads `job_queue_samples`, which a Scheduler writes only with `SchedulerConfig.QueueSampleInterval`
set: one primary-key range read of the queue's samples in the window.

### Who changed what: the control history

Every operator control writes one `job_audit` entry for each job, schedule, queue, limit or node it changes,
in the transaction that makes the change, attributed to the
actor on its context (`WithActor`; `system` when there is none). A call that changes nothing writes
nothing. A schedule's entries name its slug, a `triggered` entry's details carry the `job_id` the run
enqueued, and a `fires_skipped` entry's the next fire before and after, as `from` and `to`.

**`ListAudit(ctx, db, ListAuditParams{TargetType, TargetID, Actions, ActorType, ActorID, Since, Until, Order, Cursor, Limit})`**
— one target's history (`TargetType` and `TargetID`; `job_audit_target` serves it), or the whole feed
(`job_audit_created`), filtered by any of `Actions`, the actor, and `[Since, Until)`. `Order` is
`AuditNewest` (the zero value, for a job's history tab) or `AuditOldest` (for a feed a reader follows
forward). It pages behind an opaque `NextCursor` bound to its order, 50 entries by default; no page skips or
repeats an entry. An entry is stamped in the transaction that writes it, so a feed reader that holds back a
few seconds from now (`Until`) never misses a late batch's entries.

**`WithAuditHook(ctx, hook)`** — runs your function on the control's transaction after it writes its
entries, with those entries and an executor on that transaction, so a record of your own (an application
audit log) written through it commits or rolls back with the change; the hook's error rolls the control back
and is returned. A host that already wraps each control in a transaction of its own, and hands the control
that transaction, writes its record there and needs no hook.

**Retention.** Entries outlive the jobs they name: retention, deletes and purges of jobs keep them.
`SchedulerConfig.AuditRetention` prunes entries older than it on the retention cadence, and
`DeleteAuditEntries` / `DeleteAuditEntriesWithOptions` do it on demand, oldest first, in batches.

### The kind catalog and the limits

**`ListKinds(ctx, db)`** — every kind of the published catalog, sorted by kind, as `KindRecord` values:
the `KindInfo` a process's `PublishKinds` wrote (the description, args schema and example, the queue,
priority, attempts, timeout, and expiry an insert of the kind defaults to, the limit its jobs are under, what follows them,
and which optional interfaces its worker implements), its last publisher, and when it was first and last published. It is one ordered read
of `job_kinds`, a table as small as your list of kinds. Against a database without the table it fails,
naming it. A process that holds the registry reads the same catalog, live, from `Registry.Kinds`.

**`ListLimits(ctx, db)`** — every limit, one entry for each name: the rule in force and where it comes from (`declared` or
`override`), the declared rule beneath an override, when it was last changed, and how many keys have a rule of their own
(`KeyOverrides`), which holds over this one. `Unlimited` says that the jobs run without any limit. An entry with no `Source`
and no `KeyOverrides` is a name that jobs or kinds give and no rule has, which is often a misspelling. A name that only jobs
give which are due later, or paused, is not listed. It costs one read of the kinds, a few steps in an index for each name,
however many jobs are held, and the count: 50,000 keys with a rule of their own take about 5 ms, and a million 0.2 s.

**`ListLimitKeys(ctx, db, LimitKeysParams{Name, Overridden, Cursor, Limit})`** — the keys of one limit that are in use, a page at
a time and sorted by key: how many jobs of each run or are ready to (`InUse`), how many wait for the limit (`Held`), the rule
that the key goes by, where that comes from (`key_override` for one of its own), and when its rate lets the next job start
(`NextStart`, nil for at once). With `Overridden` they are the keys that have a rule of their own, in use or not. Each count
stops at `DefaultCountCap`. It goes from one key to the next through an index, so it costs what its page does.

**`GetLimitKey(ctx, db, LimitKey{Name, Key})`** — the same of one key, in use or not: which rule a customer has, say. With an
empty `Key` it is that of the jobs which give none, whose rule is the limit's own.

### Nodes and queue state

**`ListNodes(ctx, db, ListNodesParams{StoppedSince, StaleAfter, Limit})`** — the nodes that register
themselves (`NodeConfig.RegistryInterval`) and have not stopped, then, with a non-zero `StoppedSince`, those
that stopped at or after it; each group newest start first, 100 by default and `MaxReadLimit` at most.
Each `NodeInfo` carries the node's id (one per process lifetime), its executor identity (`host:pid`), host,
`Version`, and `Commit`, when it started, last heartbeated, and stopped, whether it runs a Scheduler, its
drain state, its runners (each one's name, queues, executor class, slots, and jobs in flight at the last
write: a heartbeat, or an `AddRunner` or `RemoveRunner` since), and the kinds its runners' registries
register. `Stale` flags a node that has not stopped and
has not heartbeated within `StaleAfter` (a minute by default), by the database's clock on PostgreSQL unless the context
carries one. A node that died
wrote no stop time, so it stays listed, stale, until node retention (`SchedulerConfig.NodeRetention`, 7
days by default) prunes its row. It is one read of `job_nodes`, which holds a row per registering process
lifetime within the retention.

**Joining runs to nodes.** A run belongs to the node whose `ExecutorID` equals the run's `executor_id`
(`JobRunView.ExecutorID`) and whose span — `[StartedAt, StoppedAt]`, or `[StartedAt, HeartbeatAt]` while
it has not stopped — covers the run's `started_at`. A host and process id repeat across restarts, so the
executor identity alone can match several nodes; the span picks one. The rule holds for one registering
Node per process. To take a node out of service, `RequestDrain(ctx, db, nodeID)` asks it to stop claiming,
recording who asked and why in the control history; the node reports `Draining`, then `Drained`.

**`ListQueues(ctx, db)`** — every queue that holds an unfinished job or has ever been paused or capped,
sorted by name: `QueueDepths`' figures (ready, scheduled ahead, running, paused, held jobs, and the oldest ready
job's age), zero for a queue no job holds, the queue's own pause — `IsPaused`, `PausedAt`, and `PausedBy`,
the type, id, and reason of the actor who paused it — and `MaxConcurrency`, its concurrency cap, nil with
none. It costs what `QueueDepths` costs, plus one read of `job_queues`, a row per queue ever paused or
capped. `PauseQueue` and `ResumeQueue` change the pause and `SetQueueConcurrency` the cap, each recorded in
the control history; every Runner reads both once per `RunnerConfig.QueueStateRefresh`, leaves a paused
queue out of its claims, and runs at most the smallest cap among its queues.

**`ListNodeStarts(ctx, db, NodeStartsParams{Since, Until, After, Limit})`** — every node start in
`[Since, Until)`, live or stopped, oldest first by `(started_at, id)`: each `NodeStart`'s node id,
`Version`, `Commit`, its first runner's `ExecutorClass`, and `StartedAt`. It is the read for deploy markers
over a long window: a process start is a deploy event, and `ListNodes` returns one page of the newest. A
zero `Since` reads from the oldest row kept and a zero `Until` to now; a page holds 100 by default and
`MaxReadLimit` at most, and `NextCursor`, an opaque `ns1.` cursor passed back as `After`, reads the next
until it is empty. A walk sees each row present when it began exactly once, never skipping or repeating
one. It reads `job_nodes` by `started_at`, one row past the page, with no index of its own: the table
holds a row per process lifetime, pruned at `NodeRetention`, which is also how far back a window reaches.

### Maintenance

| Function | Use |
|---|---|
| `RebuildStats(ctx, db, RebuildOpts{From, To, Force})` | recompute closed hours from raw runs — after a `SeedRun` import or a finish that committed after the grace, or to catch up at once; extends the covered range without leaving a gap (it rolls the hours between too); refuses to shrink an hour whose raw runs retention already pruned unless `Force` |
| `BackfillRunFinishes(ctx, db)` | write finish-log entries for runs an older release finalized, and re-roll any covered hour they land in; the rollup runs it for you, and `flywheel stats rebuild` runs it before rebuilding |
| `NormalizeRunTimestamps(ctx, db)` | SQLite only: rewrite in UTC every time, in any runtime table, stored in another zone or format; `Migrate`, the backfill, and a `Runner`, `Scheduler`, `Sweep` or `DeleteFinishedJobs` before its first act run it for you. A host that only reads calls it once after upgrading, with the older release stopped |
| `HistogramBounds(version)` | the bucket bounds behind a stored histogram |
| `InspectSchema`, `InspectSchemaWithOptions`, `InspectIndexes`, `InspectIndexesWithOptions` | the CI parity checks; `InspectSchemaWithOptions` with `Strict` also reports columns whose type, default or nullability differs, and `InspectIndexesWithOptions` also checks the explorer indexes you installed |
| `SchemaVersion(ctx, db)` | the highest schema version `Migrate` recorded in `job_schema_migrations`; 0 for a database without that table |

<br>

## Polling intervals and their cost

| Panel | API | Suggested interval | Database cost per poll |
|---|---|---|---|
| Running now | `ListRunning(WithBaseline)` | 5–10 s | one indexed read of the running set + one rollup read |
| One job, until it finishes | `WaitForJob` | 0.5 s doubling to 5 s (built in) | one primary-key read |
| Queue depth | `QueueDepths` | 10–30 s | four grouped index reads + one ordered read per queue with ready work |
| Recently finished | `ListFinished` | 10–30 s | three `LIMIT n` index range scans |
| An activity feed | `ListRunFinishes`, from its cursor | the view's refresh, 5–60 s | one range of the finish log, at most 1,000 entries, each joined to its run by key |
| The latest finishes | `RecentRunFinishes`, its first page | 5–60 s | one backward range of the finish log, at most 1,000 entries, each joined to its run by key |
| A filtered job list | `QueryJobs` | on demand, or 10–30 s | one page: a `LIMIT 51` read (one per state for the finished sort), each job joined to its run by key |
| A lens's count | `CountJobs` | 30–60 s | at most 10,001 index entries, plus one `EXPLAIN` past the cap |
| A job's children or tree | `ListChildren`, `JobTree` | on demand | one `jobs_parent_state` range a page; a tree, at most three bounded statements a level, and one more where something follows |
| Today's stats | `Stats` (24 h) | 30–60 s | 24 × kinds rollup rows by primary key + the open hour raw |
| Trends | `StatsSeries` (30 d) | 5–15 min | 720 rollup rows (one per hour) + the open hour raw |
| Anomalies | `Anomalies` | hourly, after the rollup | ~190 × kinds rollup rows |
| Error groups | `ErrorGroups` (24 h) | 1–5 min | 24 × groups rollup rows + the open hour raw + one probe per group returned |
| A queue's depth over time | `QueueDepthHistory` (24 h) | 1–5 min | one range of the queue's samples: 1,440 rows a day at one sample a minute |

The rollups only change once an hour closes, so a trend chart polled more often than every few minutes is
re-reading the same rows; cache it. For anything finer than an hour, use Prometheus.

The queue sampler has a cost of its own, paid by the Scheduler whether or not anything reads the history:
each pass is one `QueueDepths` read and one insert of a row per queue with live jobs, then a range delete
of the samples past the retention (`job_queue_samples_time`). At one sample a minute that is 1,440 rows a
day per queue, about 43,000 a month.

<br>

## Recipes

### A "running now" panel

<!-- snippet:running-now -->
```go
running, err := flywheel.ListRunning(ctx, db, flywheel.ListRunningParams{WithBaseline: true, Limit: 100})
if err != nil {
    return err
}
for _, r := range running {
    switch {
    case r.Starting:
        // claimed, attempt not started yet
    case r.LeaseExpired:
        // its process stopped renewing and is probably dead; the sweep reclaims it
    case r.Slow:
        // far past its kind's p99 (r.BaselineP99)
    }
}
```

### A kind's detail page

```go
now := time.Now()
day, _ := flywheel.Stats(ctx, db, flywheel.StatsParams{From: now.Add(-24 * time.Hour), To: now, Kind: kind})
week, _ := flywheel.StatsSeries(ctx, db, flywheel.SeriesParams{From: now.Add(-7 * 24 * time.Hour), To: now, Kind: kind})
slow, _ := flywheel.SlowRuns(ctx, db, flywheel.SlowRunsParams{Kind: kind, Limit: 10})
failed, _ := flywheel.ListFinished(ctx, db, flywheel.ListFinishedParams{
    Kind: kind, States: []flywheel.JobState{flywheel.StateDiscarded}, Limit: 20,
})
// Drill from a failure or a slow run into its attempts:
runs, _ := flywheel.ListRuns(ctx, db, failed[0].ID, flywheel.ListRunsParams{})
```

### Trend charts

```go
ny, _ := time.LoadLocation("America/New_York")
points, err := flywheel.StatsSeries(ctx, db, flywheel.SeriesParams{
    From: now.Add(-90 * 24 * time.Hour), To: now, Interval: flywheel.IntervalDay, Location: ny,
})
for _, p := range points {
    // p.Start, p.Stats.Attempts, p.Stats.SuccessRate, p.Stats.Duration.P95, p.Stats.QueueWait.P95 …
}
```

### Regression alerts

Run once an hour, a few minutes after the hour closes, and alert on onsets only — a sustained regression
is reported every hour it lasts, with `Onset` true only the first time:

<!-- snippet:regression-alerts -->
```go
found, err := flywheel.Anomalies(ctx, db, flywheel.AnomalyParams{})
if err != nil {
    return err
}
for _, a := range found {
    if a.Onset {
        alert(a.Kind, a.Signal, a.Metric, a.Recent, a.Baseline, a.Ratio)
    }
}
```

Or set `StatsAnomalyLog` and alert on the `jobs: stats anomaly` log line, which fires once per onset.

### An error-groups panel

<!-- snippet:error-groups -->
```go
now := time.Now()
res, err := flywheel.ErrorGroups(ctx, db, flywheel.ErrorGroupsParams{
    From: now.Add(-24 * time.Hour), To: now, WithHourly: true,
})
if err != nil {
    return err
}
for _, g := range res.Groups {
    // Also g.Retried, g.Discarded, g.Hourly (a sparkline), g.FirstSeen (new today?), g.LastSeen, g.LastRunID.
    render(g.Kind, g.Message, g.Failures)
}
```

To open the jobs behind a group, filter by its fingerprint: `QueryJobs` with
`JobQuery{Fingerprint: g.Fingerprint, Kinds: []string{g.Kind}, CreatedFrom: from}` lists the jobs whose
latest attempt failed in it, newest first, and `CountJobs` counts them. A job retried since, whose latest
attempt succeeded or failed another way, has left the group. The created window keeps the read short
([the latest-run filters](#finding-jobs) say why).

### Over HTTP

[The operator HTTP API](#the-operator-http-api) serves every recipe above as JSON, behind your own sign-in;
[`examples/dashboard-api`](../examples/dashboard-api/main.go) mounts it behind a bearer token.

<br>

## The operator HTTP API

The `opsapi` package serves the reads above as versioned JSON, and, once you turn them on, the controls, so
an operator UI, a script, or a generated client reads and runs a deployment over HTTP without a layer of its
own. It is an `http.Handler` you mount under your
own mux, behind your own sign-in, and it imports only the standard library and this module's root package.
It has no web UI: the OpenAPI 3.1 document it serves at `/v1/openapi.json`, committed as
[`opsapi/openapi.json`](../opsapi/openapi.json), is how one is built or generated.

### Mounting it

<!-- snippet:mount-opsapi -->
```go
api, err := opsapi.New(opsapi.Config{
    DB:        db,      // the pool the runtime writes
    ReadDB:    replica, // optional: every read goes here instead
    BasePath:  "/ops",
    Authorize: authorize,
    OnError:   func(r *http.Request, err error) { logger.Error("operator api", "path", r.URL.Path, "error", err) },
})
if err != nil {
    return err
}
mux.Handle("/ops/", api) // at BasePath + "/", without http.StripPrefix
```

`New` refuses a config without `DB` or `Authorize` with a `*ValidationError` naming the field, so the
handler is never served open. `BasePath` prefixes every route and is the served document's server URL, so a
client generated from the document calls the right paths. `ReadTimeout` bounds each read: 10 seconds at
zero.

### Authorize

go-flywheel authenticates no one. Every request reaches your `Authorize` first, before any parameter is
checked or any statement runs, so a refused request costs no database work and learns nothing about its
parameters:

```go
func authorize(r *http.Request, act opsapi.Action, t opsapi.Target) (flywheel.Actor, error) {
    user, ok := signedIn(r) // your sign-in
    if !ok {
        return flywheel.Actor{}, opsapi.ErrUnauthenticated // 401
    }
    if !user.may(act, t) {
        return flywheel.Actor{}, errors.New("not allowed") // 403
    }
    return flywheel.Actor{Type: flywheel.ActorUser, ID: user.id}, nil
}
```

- **401 or 403.** `ErrUnauthenticated`, or an error wrapping it, is a 401; any other error is a 403. Neither
  body carries your error's text: a policy's reasons are yours to log.
- **One action per route.** Every read's action ends in `.read` (`Action.IsRead`), and no write's does, so a
  read-only role is that suffix. The write actions are under [Writes](#writes-the-controls):

  | Action | Routes |
  |---|---|
  | `jobs.read` | `/v1/jobs`, `/v1/jobs/count`, `/v1/jobs/active`, `/v1/jobs/{id}`, and its `/children`, `/tree` and `/progress` |
  | `deleted_jobs.read` | `/v1/deleted-jobs`, `/v1/deleted-jobs/count`: the deleted jobs, with `/v1/jobs`' filters |
  | `runs.read` | `/v1/jobs/{id}/runs`, and `/v1/runs/running`, `/finished`, `/failures`, `/slow` and `/finishes` |
  | `logs.read` | `/v1/runs/{id}/logs` |
  | `queues.read` | `/v1/queues`, `/v1/queues/{queue}/history` |
  | `stats.read` | `/v1/stats`, and its `/series`, `/anomalies`, `/error-groups` and `/baselines` |
  | `periodics.read` | `/v1/periodics`, and `/v1/periodics/{slug}/history` and `/next` |
  | `kinds.read`, `limits.read` | `/v1/kinds`; `/v1/limits`, `/v1/limits/{name}/keys`, `/v1/limits/{name}/keys/{key}` |
  | `nodes.read` | `/v1/nodes`, `/v1/nodes/starts`, `/v1/scheduler/leader` |
  | `retention.read`, `audit.read`, `openapi.read` | `/v1/retention`, `/v1/audit`, `/v1/openapi.json` |

- **The target.** `Target` is what the request names: the path's job id, run id, schedule slug, queue, node
  id or limit, and the values of its `kind`, `kinds`, `queue` and `queues` parameters, or the
  kinds and queues a write's body names, as given. Empty `Kinds` or `Queues` means the request is not
  narrowed by kind or queue. A route that names one job names it by id alone, since no statement runs before
  `Authorize`; to scope operators by kind there, read the job in `Authorize`:

  ```go
  if t.JobID != "" && user.kinds != nil {
      job, err := flywheel.FindJob(r.Context(), db, t.JobID)
      if err != nil || !slices.Contains(user.kinds, job.Kind) {
          return flywheel.Actor{}, errors.New("not your job") // 403, whatever the reason
      }
  }
  ```

  The job can change between that read and the control, which locks its row and decides from what it reads
  then; a kind never changes.
- **Finer rules.** `r.Pattern` is the route's pattern, the base path included.
- **The actor** you return is on the read's context (`WithActor`) and on `OnError`'s request. Its `Type`
  must be an `ActorType`; one that is not is your bug, answered with a 500.

### Requests and responses

- **Parameters are the read function's params fields in snake_case:** `JobQuery.CreatedFrom` is
  `created_from`. A list repeats the parameter (`states=running&states=retryable`), a time is RFC 3339, a
  duration is a Go duration (`90s`), and a time zone is an IANA name. A parameter the route does not read,
  one given twice that takes one value, and a value that does not parse are each a 400 naming it, rather
  than ignored: `kind` on `/v1/jobs`, which reads `kinds`, would otherwise list every kind.
- **A missing parameter means what the field's zero value means,** so each read's own defaults apply, and a
  read that needs a value (`from` and `to` on the stats routes) refuses its absence with a 400. The API's
  one default of its own is `after` on `/v1/periodics/{slug}/next`: now.
- **Limits clamp,** as the functions do: `limit=500` reads 200 rows, and a cursor where the read pages.
- **Responses are the functions' JSON-tagged values,** unwrapped; an empty list is `[]`. Durations are
  integer nanoseconds. Every response carries `Cache-Control: no-store` and `X-Content-Type-Options:
  nosniff`, and none carries CORS headers: cross-origin access is your mux's decision.
- **Some reads have no route.** `Overview`, `CountRuns` and `ProgressByKind` are full counts or unindexed
  filters, and a route gets polled: `/v1/jobs/active` and `/v1/stats` are the bounded reads of the same
  numbers. `ChildOutputs` reads every child at a zero limit. `WaitForJob` needs the primary and holds a
  connection: poll `/v1/jobs/{id}` instead. The schema checks belong to CI and `flywheel doctor`.

The reads cost what [Polling intervals and their cost](#polling-intervals-and-their-cost) says they cost; the
API adds a JSON encoding.

### Errors

Every error is `{"error":{"code":"…","message":"…","field":"…"}}`. Branch on `code`; `field` appears when one
input is at fault.

| Status | Code | When |
|---|---|---|
| 400 | `invalid_request` | a parameter is unknown, repeated or malformed, or the read refused a value (`field` names it); or a value its column cannot hold, such as an id that is not a uuid on a uuid-keyed schema, or a NUL character on PostgreSQL |
| 400 | `stats_not_rolled_up` | `ErrStatsNotRolledUp`: narrow the window, or turn the rollup on |
| 400 | `unsupported_dialect` | a filter SQLite cannot serve: `args_contains`, `metadata_contains`, `error_contains` |
| 400 | `bulk_too_large`, `bulk_unbounded`, `replay_unbounded` | `ErrBulkTooLarge` (with `result`), `ErrBulkUnbounded`, `ErrReplayUnbounded` |
| 401 | `unauthenticated` | `Authorize` returned `ErrUnauthenticated` |
| 403 | `forbidden` | `Authorize` returned another error |
| 403 | `not_enabled` | a write the server has not turned on, answered before `Authorize` |
| 404 | `job_not_found`, `periodic_not_found`, `node_not_found`, `no_leader` | the call returned the sentinel of that name |
| 404 | `not_configured` | `/v1/retention`, with no `Config.RetentionMaxAge` |
| 404, 405 | `route_not_found`, `method_not_allowed` | no route serves the path, or the method; `Allow` lists the methods |
| 409 | `job_running`, `job_terminal`, `job_not_terminal` | `ErrJobRunning`, `ErrJobTerminal`, `ErrJobNotTerminal`: the job is not in a state the control acts on |
| 409 | `job_still_needed` | `ErrStillNeeded`: a delete or a purge of a job that its group or what follows it still needs. The same request works once [what needs it](guides/job-controls.md#a-job-that-is-still-needed) has finished; a bulk delete skips the job as `still_needed` |
| 409 | `already_enqueued` | `ErrAlreadyEnqueued`: a live job holds the unique key a forced retry or a trigger needs; the message names it |
| 413, 415 | `body_too_large`, `unsupported_media_type` | a write's body is over 8 MiB, or is not sent as `application/json` |
| 500 | `audit_hook_failed` | `Config.AuditHook` returned an error, so the write rolled back; `OnError` gets it |
| 500 | `internal` | anything else: `OnError` gets the error, and the body never does |
| 504 | `timeout` | the call ran past `ReadTimeout` or `WriteTimeout`, or the database cancelled it (SQLSTATE 57014) |

A write that fails after making progress, a bulk run or a parent-scoped control cut short, adds its result
beside the error: `{"error":{…},"result":{…}}`. A bulk run's `result.resume_after` is where to resume.

### The replica and the deadline

Reads go to `ReadDB` when it is set, and to `DB` otherwise; no read writes, and no route waits on a job, so a
replica's lag shows only as data a little behind. Writes, previews included, always go to `DB`. Each read runs under `ReadTimeout`,
and the bound reaches the database: when the deadline passes, pgx and lib/pq cancel the running statement
there, not only the wait for it. With a driver that does not, set `statement_timeout` on the read pool
(`options=-c statement_timeout=10s` in a PostgreSQL DSN); a statement it cancels is answered as a `timeout`
too. Reads run on the pool rather than in a transaction of the API's, which is what lets `Baselines`, and
`/v1/runs/running?with_baseline=true`, keep their memo between polls.

`/v1/retention` reports against `Config.RetentionMaxAge` and `RetentionRules`, the policy your Scheduler
runs with. It reads each terminal state's range twice: an operator's read, not one to poll. A rule it
refuses is your configuration's fault, so it is a 500, not a 400.

### Writes: the controls

The controls are routes too, one per control, each with an action of its own. They are **off until you turn
them on**: until `Config.Writes` is set, each answers `403 not_enabled` before `Authorize` runs, so upgrading
grants no write to a host whose `Authorize` only authenticates.

```go
api, err := opsapi.New(opsapi.Config{
    DB:        db,
    Authorize: authorize, // now decides each write by its action, too
    Writes:    true,
    Client:    client,    // optional: serves the trigger, which enqueues through it
    AuditHook: mirror,    // optional: your own record, in each control's transaction
})
```

| Route | Action | Calls | Answers |
|---|---|---|---|
| `POST /v1/jobs/{id}/retry` | `jobs.retry` | `RetryJobWithOptions` | 204 |
| `POST /v1/jobs/{id}/retry-running` | `jobs.retry_running` | `RetryJobWithOptions`, `AllowRunning` | 204 |
| `POST /v1/jobs/{id}/cancel`, `/pause`, `/resume` | `jobs.cancel`, `jobs.pause`, `jobs.resume` | `CancelJob`, `PauseJob`, `ResumeJob` | 204 |
| `POST /v1/jobs/{id}/reschedule` | `jobs.reschedule` | `RescheduleJob` | 204 |
| `PUT /v1/jobs/{id}/priority` | `jobs.reprioritize` | `SetJobPriority` | 204 |
| `DELETE /v1/jobs/{id}` | `jobs.delete` | `DeleteJob`, which erases nothing | 204 |
| `POST /v1/jobs/{id}/restore` | `jobs.restore` | `RestoreJob` | 204 |
| `POST /v1/jobs/{id}/purge` | `jobs.purge` | `PurgeJob`, which cannot be undone | 204 |
| `POST /v1/jobs/{id}/children/pause`, `/resume`, `/cancel` | `children.pause`, `children.resume`, `children.cancel` | `PauseByParent`, `ResumeByParent`, `CancelByParent` | 200, `ScopeResult` |
| `POST /v1/jobs/{id}/children/replay` | `children.replay` | `ReplayByParent` | 200, `ScopeResult` |
| `POST /v1/replay` | `replay.apply` | `Replay` | 200, `ScopeResult` |
| `POST /v1/replay/preview`, `/v1/jobs/{id}/children/replay/preview` | `replay.preview` | `BulkJobs`, a dry run | 200, `BulkResult` |
| `POST /v1/bulk/cancel`, `/retry`, `/delete`, `/reschedule`, `/pause`, `/resume` | `bulk.cancel`, `bulk.retry`, … | `BulkJobs` | 200, `BulkResult` |
| `POST /v1/bulk/{action}/preview` | `bulk.preview` | `BulkJobs` with `DryRun` | 200, `BulkResult` |
| `POST /v1/queues/{queue}/pause`, `/resume` | `queues.pause`, `queues.resume` | `PauseQueue`, `ResumeQueue` | 204 |
| `PUT /v1/queues/{queue}/concurrency` | `queues.set_concurrency` | `SetQueueConcurrency` | 204 |
| `POST /v1/periodics/{slug}/pause`, `/resume` | `periodics.pause`, `periodics.resume` | `PausePeriodic`, `ResumePeriodic` | 204 |
| `POST /v1/periodics/{slug}/trigger` | `periodics.trigger` | `TriggerPeriodic` | 200, `{"job_id"}` |
| `POST /v1/periodics/{slug}/skip-missed` | `periodics.skip_missed` | `SkipMissedFires` | 200, `{"next_fire_at"}` |
| `PUT /v1/limits/{name}/override` | `limits.set` | `SetLimit` | 204 |
| `DELETE /v1/limits/{name}/override` | `limits.clear` | `SetLimit` with no rule, so that the declared one holds again | 204 |
| `PUT /v1/limits/{name}/keys/{key}` | `limits.set` | `SetKeyLimit` | 204 |
| `DELETE /v1/limits/{name}/keys/{key}` | `limits.clear` | `SetKeyLimit` with no rule, so that the limit's holds again | 204 |
| `POST /v1/nodes/{node}/drain` | `nodes.drain` | `RequestDrain` | 204 |

- **Two routes have switches of their own.** `/retry-running` re-queues a job whose attempt is still
  running, without stopping it, so its work may run twice at once: it needs `Config.AllowRunningRetry` as
  well, and the `/retry` body refuses `allow_running`, so a role without `jobs.retry_running` can't ask for it.
  The trigger needs `Config.Client`, the client it enqueues through, which must write to `DB`. Without its
  switch, each answers `403 not_enabled`.
- **The body is one JSON object,** sent as `Content-Type: application/json`; an empty body reads as `{}`. Its
  fields are the control's options in snake_case: `force`, `reset_attempts`, `budget` and `delay` on a retry;
  `at` on a reschedule; `priority`; `batch_size` on the children controls; `states`, `kinds`, `failed_since`,
  `stagger` and the retry options on a replay; `max_concurrency` (`null` clears the cap); `max_concurrent`,
  `rate`, `interval_ms` and `burst`, the whole rule of a limit, as `GET /v1/limits` has it. Such a rule has a
  `max_concurrent` or a `rate`, and none of its fields may be `null`. A bulk body is `query` (the filter fields
  of `GET /v1/jobs`, by the same names) or `ids`, with `max_jobs`, `batch_size`, `after`, `max_id`,
  `operation_id`, `reschedule_at`, `retry` and `stagger`. In `query`, `limit_keys` is a list of objects,
  `{"name": "customer", "key": "42"}`, where the URL of a list writes `limit_keys=customer=42`. A cancel by `query` leaves
  [every waiting continuation](guides/job-controls.md#a-bulk-cancel-and-the-undos) alone, unless the query is by
  `source_job_id`. Durations are strings, `"90s"` or `"1h30m"`, but for a field whose name ends in `_ms`; times are
  RFC 3339. A field the route does not read, a value of the wrong type, data
  after the object, and any query parameter are each a 400 naming the field by its path (`query.kind`); a body
  over 8 MiB is a 413. The document lists every body.
- **Percent-encode the name of a limit and its key,** slashes included. A key may hold any character. One that is `.` or `..`
  has to come as `%2E` or `%2E%2E`, which `encodeURIComponent` doesn't do and a browser can't send. Left as it is, your router
  cuts it from the path, and what remains is an error: no other rule changes. Don't call a limit `.`, `..` or `/`.
- **The reason.** Every body takes `reason`, recorded in the history with your actor. A write that changes
  state needs one, the body's or the `Actor.Reason` your `Authorize` returned (a ticket id from a header, say),
  or it is a 400 naming `reason` and nothing runs; set `Config.ReasonOptional` to drop the rule. At most
  `MaxReasonBytes`. A preview needs none. The entry's source is `api` unless your actor names one.
- **`Authorize` can read the body.** It is read before `Authorize` runs and put back on `r.Body`, so a
  signature over it can be checked there. `Target` carries the kinds and queues it names, read leniently; the
  body is checked strictly only after `Authorize` allows the request.
- **The write runs to its end.** It runs on `DB`, never `ReadDB`, on a context your client cannot cancel, so a
  dropped connection does not decide whether an operator's action happens; `WriteTimeout` (30 seconds at
  zero) bounds it instead.

#### The audit hook

`Config.AuditHook` runs in each control's transaction, after the control writes its history entries, with
them (`WithAuditHook`). Write your own record there through `tx`, and it commits or rolls back with the
change. If it returns an error, the change, its entries and your record all roll back, the write answers
`500 audit_hook_failed`, and `OnError` gets your error. A batched control (the children controls, replay,
bulk) runs it once per batch and keeps the batches committed before a failure; the answer carries the result
so far.

#### Previews

Every bulk action has a preview at its path's `/preview`, with the same body: `BulkJobs` with `DryRun`. It
counts and classifies the selection, samples up to 20 of the jobs it would change, and returns the newest id
it matched as `resume_after`. Pass that as `max_id`, and `matched` as `max_jobs`, and the apply acts on at
most the jobs the preview saw. A replay has no dry run of its own, so its preview is a `BulkJobs` dry run of
a forced retry over the same jobs (the states it targets, discarded by default; its kinds; the jobs finalized
at or after `failed_since`; a parent's children), which refuses what the replay refuses. Its `changed` is how
many jobs the replay would return to available. Previews run on `DB`, so they see what the apply will.

#### Repeating a write

Nothing is stored per request: every route is safe to repeat except the trigger, and each says what a repeat
does.

| Route | A repeat |
|---|---|
| retry, retry-running | 204: the job is retried again, its `scheduled_at` now, and another entry is recorded |
| cancel | 409 `job_terminal` |
| delete, purge | 404 `job_not_found` |
| pause, resume, priority, restore; queue pause, resume, concurrency; schedule pause, resume; a limit, set or cleared; drain | 204, and nothing changes or is recorded |
| reschedule | 204: the same time is written again, with another entry |
| children controls, replay | 200, `changed` 0 |
| bulk | 200: whatever the selection still holds in the action's source states is changed again |
| skip-missed | 200, the same `next_fire_at`, nothing recorded |
| trigger | 200, and **another run**: a client unsure whether its trigger landed reads `/v1/periodics/{slug}/history`, which lists manual fires, before it tries again |

A bulk apply takes an `Idempotency-Key` header as its `operation_id` when the body names none, so the
history ties every entry to the request; a key that differs from the body's `operation_id` is a 400.

#### A bulk run cut short

A bulk apply is synchronous and bounded: at most `max_jobs` jobs (10,000 when absent, at most 100,000), in
transactions of `batch_size`. A run the write timeout or a failure stops keeps the batches it committed and
answers with its `result` beside the error. Send the same body again with `after` set to
`result.resume_after`, and it continues without repeating or skipping a job. The handler never retries a bulk run
itself.

#### Cookies and CSRF

A write needs `Content-Type: application/json`, and the handler answers no CORS preflight (`OPTIONS` is a
405), so a page on another origin can't make a browser send one: a plain form, `text/plain` or multipart post
is a 415 before `Authorize`. If your sign-in is a cookie, check the origin as well, by wrapping the handler:

```go
mux.Handle("/ops/", http.NewCrossOriginProtection().Handler(api))
```

or by checking `Origin` against your own in `Authorize`.

#### What is not exposed

- **`UpsertPeriodic`, `DeletePeriodic` and `SetPeriodicActive`.** A schedule's definition belongs to your
  code, which declares it at start or with `ReplacePeriodics`: one changed over HTTP is undone by the next of
  either. Pause and resume are the switch an operator needs.
- **`DeclareLimits`.** The rules that your program ships with are in its code. `PUT /v1/limits/{name}/override` overrides one, and
  outlasts your deploys.
- **Enqueueing.** A job's arguments are typed by your workers, and a new job is your application's business,
  not an operator's control.
- **`RetryJob`.** `/retry` calls `RetryJobWithOptions`, whose zero options are `RetryJob`.

### The document

`/v1/openapi.json` is served under `openapi.read`, like every route; allow that action for anyone in
`Authorize` to publish it. Each operation names its action in `x-flywheel-action`, and lists its parameters
or its request body, its response schema, and the codes it can answer. The document is generated from the
route table and from the godoc of the types the routes take and return, and a test holds the committed file
to that, so it cannot drift from the routes.

<br>

## Direct SQL

A consumer outside Go can read the same tables. Keep to the [stable columns](#tables-and-columns), and
read history from `job_stats_hourly`.

**Daily trend for one kind, PostgreSQL** — its per-kind total rows (`queue = ''`):

```sql
SELECT date_trunc('day', to_timestamp(bucket_start_unix) AT TIME ZONE 'UTC') AS day,
       sum(attempts) AS attempts, sum(success) AS succeeded, sum(discarded) AS failed,
       sum(dur_sum_ms)::float8 / nullif(sum(dur_count), 0) AS avg_ms,
       max(dur_p95_ms) AS worst_hourly_p95_ms
FROM job_stats_hourly
WHERE kind = 'email.send' AND queue = ''
  AND bucket_start_unix >= extract(epoch FROM now() - interval '30 days')
GROUP BY 1 ORDER BY 1;
```

**Hourly throughput across everything, SQLite** — the hour totals (`kind = '' AND queue = ''`):

```sql
SELECT datetime(bucket_start_unix, 'unixepoch') AS hour,
       attempts, success, discarded,
       1.0 * dur_sum_ms / nullif(dur_count, 0) AS avg_ms, dur_p95_ms
FROM job_stats_hourly
WHERE kind = '' AND queue = '' AND bucket_start_unix >= unixepoch('now', '-7 days')
ORDER BY bucket_start_unix;
```

Percentiles do not add: a day's p95 is not the max, sum, or average of its hours' p95s. The `dur_p*_ms`
columns are right for per-hour charts; for a percentile over many hours, merge the histograms (the Go API
does) or show the worst hour.

**Running now, PostgreSQL:**

```sql
SELECT j.id, j.kind, j.queue, j.attempt, r.started_at, now() - r.started_at AS elapsed,
       j.leased_until < now() AS lease_expired
FROM jobs j LEFT JOIN job_runs r ON r.job_id = j.id AND r.attempt = j.attempt
WHERE j.state = 'running' AND j.deleted_at IS NULL
ORDER BY r.started_at NULLS LAST LIMIT 100;
```

**What followed one job, or the end of its children:**

```sql
SELECT id, kind, state, created_at FROM jobs
WHERE source_job_id = $1 AND deleted_at IS NULL ORDER BY id;
```

**Jobs that [expired](guides/expiring-jobs.md) in the last day, PostgreSQL.** The end of one leaves no run to count:

```sql
SELECT kind, queue, count(*) AS expired FROM jobs
WHERE state = 'expired' AND finalized_at >= now() - interval '1 day' AND deleted_at IS NULL
GROUP BY kind, queue ORDER BY expired DESC;
```

**Who waits under a limit, and for how long:** the runbook has it, where
[a customer's jobs take for ever](RUNBOOK.md#symptom-a-customers-jobs-take-for-ever).

**Runs that finished in a window,** through the finish log:

```sql
SELECT r.* FROM job_run_finishes f JOIN job_runs r ON r.id = f.run_id
WHERE f.finished_at >= $1 AND f.finished_at < $2;
```

<a name="a-job-from-sql"></a>**A job from SQL, under a [limit](guides/limits-and-admission.md), PostgreSQL.** For a trigger, say, or a
program in another language. A Go program has `Insert`, which checks what this doesn't:

```sql
INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args,
                  state, limit_name, limit_key, hold_reason, hold_until, held_at)
VALUES (uuidv7(), now(), now(), now(), 'customer_report', 'default', '{"Customer": "ada", "Number": 7}',
        'held', 'customer', 'ada', 'due', now(), now());
```

- **Write the six columns of the second line together,** as they are here. The runtime lets the job in when `hold_until` has
  come and there is room. One that is `available` with a `limit_name` would run at once, whatever the limit says.
- **For a job that is due later,** set `scheduled_at` and `hold_until` to that time.
- **For a job without a limit,** leave all six out. If its kind's worker names a limit, [that holds all the
  same](guides/limits-and-admission.md#every-job-of-a-kind), with no key.
- **Nothing wakes a runner.** A scheduler finds the job within a second.

### Anti-patterns

- **Summing every row of `job_stats_hourly`.** Each hour stores its groups, per-kind totals, and an hour
  total; summing across classes counts every run two or three times. Pick one class.
- **`GROUP BY kind` over `jobs`.** No index serves it; it reads every job ever retained. Per-kind history is
  `job_stats_hourly`; per-kind backlog is `CountActiveByKind`.
- **`ORDER BY created_at` on `jobs`.** No index carries it. Order by `id` (insertion order) or, for
  finished jobs, by `finalized_at` within a terminal `state` (`jobs_finished`).
- **Filtering `job_runs` by `finished_at` directly.** It is not indexed — on purpose. Use
  `job_run_finishes`.
- **Raw `job_runs` windows longer than a day.** Read `job_stats_hourly` for anything past the last few
  hours.
- **Treating `updated_at` as a start time.** Lease renewals move it, and so does a child that ends.
- **Changing `state` with an `UPDATE` of your own.** It ends the job without enqueueing
  [what follows it](guides/what-runs-next.md), and records nobody. Use the controls.

<br>

## Prometheus or database stats?

They answer different questions, and a deployment usually wants both. OpenTelemetry is the third option:
the same metrics as Prometheus, through your OpenTelemetry pipeline, plus traces.

| | Prometheus (`observers.NewMetrics`, `/metrics`) | OpenTelemetry ([`flywheelotel`](../flywheelotel/README.md)) | Database stats (this guide) |
|---|---|---|---|
| Resolution | seconds | seconds (your exporter's interval) | an hour (a partial hour at the edges) |
| History | your Prometheus retention | your backend's retention | 400 days of rollups, past job retention |
| Scope | the processes you scrape | the processes that export | every process that writes the database |
| Survives restarts | counters reset | counters reset | yes |
| Per-job drill-down | no | through traces: each attempt is a span carrying its job id and run id | yes — run ids, errors, outputs |
| Best for | alerting on what is happening this minute | the same, where the rest of your telemetry already goes; following one request into its jobs | dashboards, trends, "what happened to job X" |

Alert on the queue's live health (lag, failure counters) from Prometheus or OpenTelemetry; build trend,
capacity, and regression views from the rollups. Minute-resolution history is deliberately not stored in the
database. The two metric stacks record the same events under names that translate into each other, so a
dashboard moves between them unchanged ([`RUNBOOK.md`](RUNBOOK.md#reading-the-metrics)).

<br>

## Retention and the rollup

Retention deletes old jobs, soft-deleted ones included, with their runs, finish-log entries, and captured log lines; the rollups outlive
them, which is what makes month-over-month trends possible on a database that keeps a week of jobs. The two
are coupled so the rollup never loses data:

- **Retention waits for the rollup.** With the rollup on, the retention cutoff is the earlier of
  `now − RetentionMaxAge` and the rollup watermark, and nothing is pruned until the rollup has run once.
  While the rollup is still working back through history it holds at the oldest hour the rollup keeps, so
  nothing it has yet to count is taken. `flywheel prune` holds the same way whenever its config has the
  rollup on (`--ignore-stats-rollup` prunes past it); any other caller sets
  `RetentionOpts.HoldForStatsRollup`. The hold caps every retention rule's cutoff the same way
  (`RetentionRules`, `RetentionOpts.Rules`), and `RetentionStatus` reports each cutoff after it.
- **A retention window shorter than one hour plus the grace is refused** (`ErrValidation`) when the rollup
  is on, `RetentionMaxAge` or a rule's: no run would live long enough to be counted. `flywheel serve` instead turns its default rollup
  off, with a warning, so a config whose retention is that short still starts.
- **Rebuilding pruned hours is refused** unless forced: `RebuildStats` will not replace a complete rollup
  with a recount of the runs retention left.
- **Rollups have their own retention**, `StatsRetention` (400 days), and the error groups share it: the
  rollup prunes `job_error_groups_hourly` with `job_stats_hourly`, hour for hour. A group's `FirstSeen`
  reaches back as far as these rows do, so it outlives the runs it names; once retention has deleted the
  run, the time is the start of its rollup hour.
- **Queue samples have their own**, `QueueSampleRetention` (30 days), applied by each sampling pass.

<br>

## What the anomaly detector catches

`Anomalies` compares each kind's recent hours to its own baseline over the previous week, and is built to
page a person rarely and rightly:

- **`duration_regression`** — an hour's p50 (or p95, from 100 samples) is at least **2×** the baseline's
  **and** at least **250 ms** above it, with 20 samples in the hour and 200 in the baseline. A low-volume
  kind pools up to 6 hours into each sample, and its samples never overlap.
- **`failure_spike`** — an hour has at least **5** discards at a rate at least **3×** the baseline's and
  **5 percentage points** above it, against a baseline of at least 200 ended jobs.
- Either holds only when **2 of the last 3** hours (samples) breach, and `Onset` marks the first hour it
  holds.

Durations are successful runs only, so a burst of fast failures never reads as a speed-up, and the hours
under evaluation are never part of their own baseline. Every threshold is an `AnomalyThresholds` field.

**The envelope it was tested in.** The noise suite synthesizes a fortnight of hourly history for five
kinds — high, medium, and low volume, a bursty one with 6× volume spikes, and one brand new two days before
the end — with lognormal durations, ±30% hourly jitter, and a 1.5× diurnal swing. Over 60 seeds (50,400
kind-hours evaluated) the defaults raised **zero** false anomalies at a duration spread of σ ≤ 0.7, and
flagged an injected 3× slowdown and an injected failure spike **exactly once each, every seed**. With every
kind's spread raised to σ = 1.0 — individual runs routinely 3× their median — false onsets appeared in
about 2.5% of seed-weeks, all in the pooled low-volume and bursty kinds. A kind like that wants a higher
`DurationRatio`.

The slow-run warning (`slow_running` on the heartbeat, and one `warn` per run) uses the
[`ListRunning`](#live-what-is-happening-now) rule: past `max(3 × p99, p99 + 1m)`, with 200 baseline
samples.

<br>

## Measured cost

### Reads

Measured on PostgreSQL 17 at 1,000,000 runs over 30 days across 20 kinds, plus one hour of 100,000 runs,
with every closed hour rolled up and the open hour read raw. Each figure is the median wall time of the
whole API call; the plans behind them are in
[`benchmarks/stats-plans-1m.txt`](benchmarks/stats-plans-1m.txt).

<!-- measured-reads -->
| Read | Median |
|---|---|
| `Stats`, last 24 h, every kind | 16.6 ms |
| `Stats`, last 24 h, one kind | 12.1 ms |
| `Stats`, last 30 d, every kind | 87 ms |
| `Stats`, last 24 h, by queue | 20.1 ms |
| `Stats`, last 30 d, by queue | 174 ms |
| `StatsSeries`, 30 d hourly | 25.1 ms |
| `StatsSeries`, 30 d daily | 25.3 ms |
| `Baselines`, 7 d (memoized; first call ~20 ms) | 0.05 ms |
| `Anomalies`, latest hour | 22.7 ms |
| `ErrorGroups`, last 24 h | 20.1 ms |
| `ErrorGroups`, last 7 d, with hourly counts | 28.9 ms |
| `ErrorGroups`, last 30 d | 60.3 ms |
| `ListRunning` with baselines | 1.9 ms |
| `ListFinished` | 0.6 ms |
| `RecentFailures` | 0.7 ms |
| `SlowRuns`, 24 h | 84 ms |
| `QueueDepths` | 2.1 ms |
| `QueueDepthHistory`, 30 d of minute samples | 23.9 ms |
| `CountActiveByKind` | 1.6 ms |
| `ListJobs` | 0.2 ms |
| `ListRunFinishes`, a page from mid-history | 8.9 ms |
| `ListRunFinishes`, one kind in twenty (1,000 entries scanned) | 8.9 ms |
| `JobTree`, 2,000 nodes | 45.4 ms |
| `QueryJobs`, a fingerprint; with a kind | 6.2 ms; 8.2 ms |
| `QueryJobs`, an error class; with a state | 4.2 ms; 2.9 ms |
| `QueryJobs`, error text over 7 days; with a kind | 6.2 ms; 26.0 ms |
| A caught-up rollup pass (each `StatsRollupInterval`) | 0.3 ms |
| The backfill check (each Scheduler start, twice) | 43 ms |
| Rolling up one hour of ~1.4k runs | 19.2 ms |
| Rolling up one hour of 100k runs | 203 ms |
| Rolling up all 30 days from scratch (719 closed hours, 58k rollup rows) | 11.4 s |

On SQLite, the same reads over a 100k-run month (`go test -bench SQLite ./internal/core`) are all under
15 ms; `Stats` for the last day is about 1 ms.

Counting each hour's inserts and error groups made the rollup's work per hour larger: on the machine that
measured that release, an hour of ~1.4k runs went from 14.2 to 20.4 ms to roll up, and an hour of 100k runs
from 330 to 434 ms ([BENCHMARKS.md](BENCHMARKS.md#reads-at-1000000-runs)). A fingerprint that matches no job
reads every run to learn so: 137 ms in that run.

The job query, at 1,000,000 jobs over 30 days with every explorer index installed — the plans, and each
shape without its index, are in [`benchmarks/explorer-plans-1m.txt`](benchmarks/explorer-plans-1m.txt):

| Read | Median |
|---|---|
| `QueryJobs`, newest first, a kind, a queue, or a state | 0.9–1.1 ms |
| `QueryJobs`, a kind last run a month ago (203 ms without `jobs_explore_kind`) | 1.0 ms |
| `QueryJobs`, a tag on 0.1% of jobs (20–70 ms without `jobs_explore_tags`) | 12.8 ms |
| `QueryJobs`, the finished sort over three terminal states | 2.6 ms |
| `QueryJobs`, the scheduled sort over ~125,000 claimable jobs in one queue | 80 ms |
| `QueryJobs`, a parent's children | 6.9 ms |
| `QueryJobs`, a one-hour created window | 1.1 ms |
| `CountJobs` at the cap (10,000) and past it | 0.7 ms |
| `CountJobs` below the cap, one kind and one state | 8.4 ms |
| `GetJob`, a running job and its run | 0.3 ms |

### Writes

The analytics add work to every job's finalize: the five `job_runs` columns, the finish-log entry (folded
into the finalize's `job_runs` UPDATE on PostgreSQL, so no extra round trip), and the `jobs_finished`
entry when a job reaches a terminal state. The `job_runs` finalize UPDATE stays HOT-eligible, as before.
Measured against the previous release on the same PostgreSQL 17:

- **About 0.43 KB of WAL per job** in total: roughly 0.27 KB for the finish log, 0.18 KB for `jobs_finished`, and
  0.14 KB for the wider run rows, which overlap slightly. At a 1M-job soak that is **+9.6% WAL per job with no throughput loss**; on a
  100k drain of zero-work jobs, whose per-job WAL is only about 2 KB to begin with, it is +22% WAL and
  −3% throughput (within noise).
- **An index on `job_runs.finished_at` was measured and rejected.** It makes
  every finalize a non-HOT update, which cost about 10% of drain throughput, 21% more WAL per job, and 38%
  more `job_runs` table at 1M jobs.

The full A/B is in [BENCHMARKS.md](BENCHMARKS.md#job-analytics).
