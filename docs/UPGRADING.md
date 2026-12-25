<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Upgrading

What each release asks of a program, a config and a database, newest first. Read every section that names the release
you run, or a later one.

<br>

## Contents

- [From v0.50.0](#from-v0500)
- [From v0.49.0](#from-v0490)
- [From v0.47.0 or earlier](#from-v0470-or-earlier)

<br>

## From v0.50.0

### The test helpers

Only the tests that import `flywheeltest` change. The compiler finds each place in the table, but a file with a build tag
only when you build with that tag: `go vet -tags=<tag> ./...`. It does not find a test that
[wrote beside an open transaction, or a row that breaks a foreign key](#a-tests-sqlite-database-is-a-file).

| Before | After |
|---|---|
| `NewWALFileDB(t)` | `NewDB(t)`: the same file, which now [enforces foreign keys](#a-tests-sqlite-database-is-a-file) |
| `JobState(t, db, id)` | `StateOf(t, db, id)`, and compare it [with a constant](#a-job-state-has-its-type) |
| `WaitForJobState(t, db, id, string(flywheel.StateSucceeded), timeout)` | Without the `string(…)` |
| `InstallPeriodic(…)`, to test that a schedule fires | Declare it in the `SchedulerConfig` you give `flywheeltest.New`, and [`Advance`](guides/testing.md#a-schedule) to its time |
| `InstallPeriodic(…)`, for a scheduler the test runs itself | `flywheel.UpsertPeriodic`, and `flywheel.TriggerPeriodic(ctx, client, slug)` for a job at once, where `client` is a `*flywheel.Client` |
| `WithSearchPath`, for a second connection to the schema of `NewPostgresIsolatedDB` | `NewPostgresIsolatedDSN(t)`, and open it as often as you need |
| `WithSearchPath`, for a schema you create | Add `search_path=<schema>` to the query of the database's URL |
| `FreeAddr(t)` | `nettest.FreeAddr(t)`, from `github.com/mrz1836/go-foundation/testutil/nettest` |
| `RecordingHandler` | `logtest.RecordingHandler`, from `github.com/mrz1836/go-foundation/testutil/logtest` |
| `PGSchemaSeq` | A counter of your own |

#### A job state has its type

`StateOf` returns a `flywheel.JobState`, where `JobState` returned a `string`, and `WaitForJobState` takes one. testify
tells the two types apart, so a state never equals the string `"succeeded"`, and an `assert.NotEqual` with a string always
passes. At each place the compiler names, compare with the constant:

<!-- snippet:job-state -->
```go
flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, 10*time.Second)
assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, id))
```

#### A test's SQLite database is a file

`NewDB`, `NewSQLDB` and `NewBareSQLite` open a file in the test's temp directory, in WAL mode. They used to open a
database in memory. The calls stay the same, and three things differ:

- **One write transaction at a time.** A transaction takes the write lock when it begins, even if it never writes, as a
  runner's claim needs. While one is open, a second one, or a write on the pool, waits five seconds and fails with
  `database is locked (5) (SQLITE_BUSY)`. In memory, both could go through. Pass the open transaction to the code under
  test (`InsertOpts.Exec`), or commit it first. If the open one only reads, begin it on the `*sql.DB` of `NewSQLDB` with
  `&sql.TxOptions{ReadOnly: true}`, which leaves the write lock free.
- **A read on the pool returns while a transaction is open,** and sees only what is committed. It used to wait for the
  transaction.
- **Foreign keys are enforced.** No helper did that before, `NewWALFileDB` included. A test that puts a row in a table of
  your own must now satisfy the keys that table declares.

#### The PostgreSQL helpers need no build tag

`NewPostgresIsolatedDB`, `NewPostgresIsolatedDSN` and `RequirePostgresDSN` were built only with `-tags=integration`. Your
files that call them can keep a tag of their own. If they have `//go:build integration` only for these helpers, remove
that line from each file in the same change that drops `-tags=integration` from your test command: with the line and
without the flag, the tests are not compiled, and the run passes without them.

The helpers take a `testing.TB`, so a benchmark can call them, and they still skip the test when
`FLYWHEEL_TEST_DATABASE_URL` is not set.

<br>

## From v0.49.0

### A secret written in a schedule is refused

The job database stores a schedule's fields, once with the schedule and again with each of its jobs. A password or a
token in one of them was stored too, for anyone who can read a job or a backup. `flywheel.yaml` now has a `secrets:` key,
and `serve` and `doctor` refuse a schedule with a secret in plain text: an `Authorization` or `Cookie` header, a variable
such as `DB_PASSWORD`, or a password in the `url`. [The full list](guides/local-daemon.md#what-is-refused) is in the guide.
Move the text to `secrets:`, and name it where it was:

```diff
+secrets:
+  reports_token: {file: /etc/flywheel/reports_token}
+
 schedules:
   - slug: push-report
     every: 24h
     worker: http
     http:
       method: POST
       url: https://reports.example.com/push
-      headers: {Authorization: "Bearer THE-TOKEN"}
+      headers: {Authorization: "Bearer ${secret:reports_token}"}
```

`{value: "THE-TOKEN"}` works as well, and is enough when the name only looks like a secret's.

**To move a secret:**

1. **Check the file** with the new binary's `flywheel doctor`. It names one schedule and field at a time. Once nothing is
   refused, it notes the places that only seem to hold a secret.
2. **Stop every older `serve` that runs jobs** before a scheduler starts with a file that uses `secrets:`. An older one
   sends the text `${secret:reports_token}` as it is, and the job fails.
3. **Start the new `serve`.** Until a start or a reload with the new file, the database holds the old text. `doctor` doesn't
   say so: it compares no args, and calls the schedule `in sync`.
4. **Change the secret itself,** at the service that gave it to you. The old one is still in the jobs that ran, in the
   schedules that are switched off, and in your backups. `flywheel schedule rm <slug>` removes such a schedule. A job that
   was enqueued before the move and has not finished still sends the old secret: let it finish first, or cancel it.

**`${secret:` means a reference** in the `env`, `stdin`, `url`, `headers` and `body` of every job the daemon runs, and not
only of a schedule. Write `$${secret:` for the text itself.

Go code is not affected: the ready-made workers leave the text alone until you set
[their new `Secrets` field](guides/workers-and-concurrency.md#ready-made-workers).

### SIGHUP reloads `serve`

A SIGHUP used to end `flywheel serve` at once: it did not wait for the running jobs, and left their commands behind. Now
it makes `serve` read its config file again and [apply it](guides/local-daemon.md#reloading). A `serve` that was started
from a terminal still ends when the terminal closes, but drains first, as on SIGTERM.

**Who should look:** anyone whose scripts stop the daemon with SIGHUP. Send SIGTERM.

### Cron schedules when the clocks change

In a zone with daylight saving, a cron used to lose the times the clocks skipped, and to run twice at those they
repeated. Now:

- **A time the clocks skip runs at the first moment after the gap.** `CRON_TZ=America/New_York 0 2 * * *` runs at 03:00
  that night.
- **A time they repeat runs the first time only.**
- **A cron that runs in every hour of the day still runs at every real hour,** such as `0 * * * *` or `*/15 * * * *`,
  and an `Every` keeps its interval.

**Who should look:** anyone with a schedule limited to some hours that must run through a repeated hour.
`*/5 0-6 * * *` now pauses for that hour. Use every hour of the day (`*/5 * * * *`), an interval
(`Every: 5 * time.Minute`), or [the hours converted to UTC](guides/periodic-jobs.md#time-zones-and-clock-changes) instead.

**The first run after the upgrade** is the one the old release had already stored, so near a clock change it can still
be lost or run twice. Upgrade at least a day away from one: a week for a weekly schedule, a month for a monthly one.
If you can't, look at each schedule's next run in `flywheel schedule ls`, which prints it in your shell's zone. One that
passes over the skipped time is lost: run it that night with `flywheel schedule trigger <slug>`. One that repeats a time
already run would run again: pause the schedule until that time has passed, then resume it.

Your code, config and database stay as they are.
[Time zones and clock changes](guides/periodic-jobs.md#time-zones-and-clock-changes) has the rules and their limits.

### An `@every` cron keeps its times when resumed

The scheduler counts the runs of a cron such as `@every 90m` from its next run, as it does for an `Every`. A resume, a
skip and `NextPeriodicFires` counted from now instead once that run had passed. They now keep the schedule on its times
too. There is nothing to do, and an `Every` runs as before.

<br>

## From v0.47.0 or earlier

What the release after v0.47.0 asks of a program, a config and a database that ran on v0.47.0 or earlier.
The compiler finds every Go change; the others are listed because it can't.

### Before you deploy

1. **Check the last release that migrated the database.** One that v0.43 or an older release migrated last goes
   through v0.47.0 first ([below](#a-database-without-a-recorded-version)).
2. **On SQLite, stop every older process** ([below](#sqlite-times-are-in-utc)).
3. **Check the config file** with the new binary's `flywheel doctor`, which refuses what `serve` would
   ([below](#the-config-is-read-strictly)). It also migrates a database that is behind.
4. Then migrate and deploy as for any release
   ([Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database)).

### Go API

#### `Migrate` takes a context

Before:

```go
if err := flywheel.Migrate(db); err != nil {
    return err
}
err := flywheel.MigrateWithOptions(db, flywheel.MigrateOpts{Concurrently: true})
```

After:

<!-- snippet:migrate -->
```go
if err := flywheel.Migrate(ctx, db); err != nil {
    return err
}
err := flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{Concurrently: true})
```

Pass the context your program's signals cancel: a `Migrate` that waits for another migrator, or for a table,
then ends on SIGTERM, and the next one carries on. Only a unique index's concurrent build, once started, is left
to finish, which can wait for a transaction another session holds open
([what cancelling it does](DATABASE.md#the-schema-in-sql-files)). In a test, `t.Context()` works, except in a
`t.Cleanup`, where it is already cancelled.

A cancelled `Migrate` returns the context's error. If your program treats any startup error as a failure, check for
`context.Canceled` first, or a normal stop during startup is reported as one. To keep the earlier behavior, where a
stop waits for the migration, pass `context.WithoutCancel(ctx)`.

#### `NewSQLiteDriver` returns an error

Before:

```go
driver := flywheel.NewSQLiteDriver(db)
```

After:

<!-- snippet:sqlite-driver -->
```go
driver, err := flywheel.NewSQLiteDriver(db)
if err != nil {
    return err
}
```

It used to log a connection the claim can't safely run on, and continue. It now returns `ErrSQLitePragma`, so **a
plain file path, such as `sql.Open("sqlite", "app.db")`, now fails**: it has no WAL. Open the file with the
parameters your SQLite driver reads:

| Driver | DSN |
|---|---|
| `github.com/glebarez/go-sqlite`, `modernc.org/sqlite` | `file:app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate` |
| `github.com/mattn/go-sqlite3` | `file:app.db?_journal_mode=WAL&_busy_timeout=5000&_txlock=immediate` |

[The SQLite checklist](RUNBOOK.md#embedder-sqlite-checklist) has the rest of them. An in-memory database needs no
WAL. `NewSQLiteDriver` also refuses a nil executor, and one on a transaction, with a `*ValidationError` naming
`DB`: build it on the pool. So is a PostgreSQL executor: choose the driver by dialect before you build one.

`Sweep`, and `NewScheduler` with no `Driver`, build the driver themselves and return the same errors. If you set up
the connection by other means, `SQLiteOpts.SkipPragmaCheck` in `NewSQLiteDriverWithOptions` skips the check; pass
that driver to them too, in `SweepOpts.Driver` and `SchedulerConfig.Driver`.

#### `NewScheduler` takes a `SchedulerConfig`

Before:

```go
scheduler, err := flywheel.NewScheduler(db, client)
scheduler, err = flywheel.NewSchedulerWithConfig(flywheel.SchedulerConfig{DB: db, Client: client, Driver: driver})
```

After:

<!-- snippet:scheduler -->
```go
scheduler, err := flywheel.NewScheduler(flywheel.SchedulerConfig{DB: db, Client: client, Driver: driver})
```

`NewSchedulerWithConfig` is gone: rename the call. A nil `Driver`, there and in `NodeConfig.Scheduler`, now
selects the default one for the database. In v0.48.0 a `RunnerConfig` still needs its `Driver`; in later releases
a nil one selects the default there too.

#### `Driver` has no `InsertChild`

Before:

```go
err := driver.InsertChild(ctx, tx, flywheel.FollowUp{Kind: "thumbnail", Args: args, Parent: true}, parentID)
```

After, return the child from the parent's worker:

<!-- snippet:follow-up -->
```go
return flywheel.Result{FollowUps: []flywheel.FollowUp{
    {Kind: "thumbnail", Args: args, Parent: true}, // Args is any value: the runtime encodes it
}}, nil
```

or insert it yourself, on your transaction:

<!-- snippet:insert-child -->
```go
payload, err := json.Marshal(args) // Enqueue takes JSON bytes
if err != nil {
    return "", err
}
id, err := flywheel.Enqueue(ctx, client, "thumbnail", payload, flywheel.InsertOpts{Exec: tx, Parent: &parentID})
```

A `Driver` of your own can drop the method.

#### Deleting a job can be undone

`DeleteJob` and a bulk delete used to remove a job's rows at once. They now mark the job deleted: it leaves every
list and control, and `RestoreJob` brings it back, without its unique keys. The rows, args and output included, stay
in the table until retention or a purge removes them.

If you delete jobs to erase data, call `PurgeJob` instead.

Before:

```go
err := flywheel.DeleteJob(ctx, db, jobID)
```

After:

<!-- snippet:purge-job -->
```go
err := flywheel.PurgeJob(ctx, db, jobID)
```

A purge is recorded as `purged` in the job's history, where a delete is `deleted`. There is no bulk purge: call
`PurgeJob` for each job.

If you delete jobs to free space, turn retention on: without it, deleted jobs are never removed. It counts from when
the job finished, not from when it was deleted.

If you read the tables with SQL of your own, add `deleted_at IS NULL` to queries on `jobs`, and join `job_runs` to
`jobs` to leave out the runs of deleted ones. A foreign key's `ON DELETE` action now runs at the purge.

In the operator API, restoring, purging and listing deleted jobs each have an authorization action of their own, so
an `Authorize` that allows only actions it knows refuses them until you add them.

#### A result that can't be stored discards its job

When a worker returned a result the runtime refuses (too many follow-ups, a barrier that is too wide or has no
children, or an output that can't be encoded), its job was left to the lease sweep and run again. It is now
discarded on that attempt, with the reason on its run.

#### Batch sizes stop at 5,000

A larger `BatchSize` on a retention, replay or parent-scoped call, `SchedulerConfig.RetentionBatchSize`, or
`DriverOpts.SweepBatchSize` now reads as 5,000. A larger one could bind more values than the database accepts,
which failed the pass.

#### Retention keeps a parent whose barrier waits

Retention used to delete a finished parent by its age even while its children ran, and the barrier's continuation was
then never enqueued. It now keeps the parent until its last child finishes. A child left paused, or never run, keeps
its parent too: finish or cancel the child, or remove the parent with `PurgeJob`.

#### An empty bulk preview pins an apply that does nothing

A dry run that runs to its end and matches nothing now returns the nil UUID
(`00000000-0000-0000-0000-000000000000`) as `ResumeAfter`, where it was empty, or the spec's `After` when one was set. As `MaxID` the nil UUID selects no job. Code that tests
`ResumeAfter == ""` for an empty preview should test `Matched == 0`. An interrupted dry run returns the spec's
`After`, or empty: don't pin an apply to it.

#### Wrapping a `Driver`

Give a `Driver` that wraps a built-in one an `Unwrap() flywheel.Driver` method. `CompleteTx` and `NewRunner` use it
to find the built-in driver's limits, which a wrapper hid from them.

### Database

#### A database without a recorded version

`Migrate` returns `ErrSchemaUnversioned`, and changes nothing, for a database that has the runtime's tables but no
version in `job_schema_migrations`. If v0.43 or an older release migrated it last, open it once with v0.47.0,
which records the version:

```bash
go run github.com/mrz1836/go-flywheel/cmd/flywheel@v0.47.0 migrate --config flywheel.yaml
```

A database that v0.44.0 or a later release migrated needs nothing. If your own migration tool owns the schema,
don't call `Migrate`. [A database without a version table](DATABASE.md#a-database-without-a-version-table) covers
both.

#### SQLite times are in UTC

Every time is now stored in UTC on SQLite; earlier releases stored most of them in the machine's zone. The first
`Migrate`, `Runner`, `Scheduler` or prune rewrites the stored ones. **Stop every process of the older release
first:** one that keeps running misreads the rewritten times, and can run a job early or reclaim a job that is
still running. Going back to the older release has the same problem, so keep a copy of the file.
[Time](DATABASE.md#time) has the details. PostgreSQL is not affected.

Times read from SQLite now come back in UTC. If you print them, convert them first, with `.Local()` for example. If
your own SQL compares a stored time with one you bind, bind it in UTC.

### CLI and workers

#### The config is read strictly

`flywheel` now refuses a config with a key it doesn't know, at any level, instead of ignoring it. A top-level key
that starts with `x-`, for YAML anchors, is allowed. It also refuses a `--config` path that doesn't exist, a
negative `runtime.retention`, and an age that is not positive in `prune --older-than` and the retention rules.

In a schedule, it refuses more than one source (`shell.script` with `shell.inline`, or two of `python.script`,
`python.module` and `python.inline`), and a negative `every`, which it ignored beside a `cron`.

#### A cron that never matches is refused

A cron that matches no time within five years, such as 30 February, is an error where the schedule is declared:
`UpsertPeriodic`, `SchedulerConfig.Periodics`, and the config's `schedules`. It used to be stored, and could hang the
scheduler.

#### `runtime.default_timeout`

A new key that bounds every attempt of a job with no timeout of its own. Unset, commands still run as long as they
need. A schedule whose `timeout_seconds` is longer than it is refused.

```yaml
runtime:
  default_timeout: 1h
```

#### `HTTPWorker` gives up after five minutes

An `http` request had no limit of its own. It now ends after five minutes when neither its `timeout_seconds`, the
job's `InsertOpts.Timeout` nor the runner's `DefaultTimeout` sets one. For a slower endpoint, set one of them.

#### Commands that can't run, and what a failed one leaves

- A command given as a path that is missing or not executable is discarded at once, not retried until its attempts
  run out. So is a job whose args no worker can run, such as a `shell` job with both a script and inline code.
- On macOS and Linux, a command that times out, is cancelled or exits non-zero takes its background processes with
  it. One that exits 0 still leaves them running. A command that must outlive its job starts a session of its own
  ([Replacing cron](../cmd/flywheel/README.md#replacing-cron)).

#### A second signal stops `serve`

The first SIGINT or SIGTERM still waits for running jobs. A second one now cancels them; a cancelled job is retried
unless that was its last attempt. `runtime.drain_timeout`, or `serve --drain-timeout`, does the same after a limit;
unset, the wait has none.
