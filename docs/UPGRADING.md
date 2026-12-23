# Upgrading from v0.47.0

What the release after v0.47.0 asks of a program, a config and a database that ran on v0.47.0 or earlier.
The compiler finds every Go change; the others are listed because it can't.

<br>

## Before you deploy

1. **Check the last release that migrated the database.** One that v0.43 or an older release migrated last goes
   through v0.47.0 first ([below](#a-database-without-a-recorded-version)).
2. **On SQLite, stop every older process** ([below](#sqlite-times-are-in-utc)).
3. **Check the config file** with the new binary's `flywheel doctor`, which refuses what `serve` would
   ([below](#the-config-is-read-strictly)). It also migrates a database that is behind.
4. Then migrate and deploy as for any release
   ([Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database)).

<br>

## Go API

### `Migrate` takes a context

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

### `NewSQLiteDriver` returns an error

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

It used to log a connection the claim can't safely run on and carry on. It now returns `ErrSQLitePragma`. Open a
file database with the DSN in [the SQLite checklist](RUNBOOK.md#embedder-sqlite-checklist).

### `NewScheduler` takes a `SchedulerConfig`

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
selects the default one for the database.

### `Driver` has no `InsertChild`

Before:

```go
err := driver.InsertChild(ctx, tx, flywheel.FollowUp{Kind: "thumbnail", Args: args, Parent: true}, parentID)
```

After, return the child from the parent's worker in `Result.FollowUps`, or insert it yourself:

<!-- snippet:insert-child -->
```go
id, err := flywheel.Enqueue(ctx, client, "thumbnail", args, flywheel.InsertOpts{Exec: tx, Parent: &parentID})
```

A `Driver` of your own can drop the method.

<!-- Soft delete: its entry goes here. -->

<br>

## Database

### A database without a recorded version

`Migrate` returns `ErrSchemaUnversioned`, and changes nothing, for a database that has the runtime's tables but no
version in `job_schema_migrations`. If v0.43 or an older release migrated it last, open it once with v0.47.0,
which records the version:

```bash
go run github.com/mrz1836/go-flywheel/cmd/flywheel@v0.47.0 migrate --config flywheel.yaml
```

A database that v0.44.0 or a later release migrated needs nothing. If your own migration tool owns the schema,
don't call `Migrate`. [A database without a version table](DATABASE.md#a-database-without-a-version-table) covers
both.

### SQLite times are in UTC

Every time is now stored in UTC on SQLite; earlier releases stored most of them in the machine's zone. The first
`Migrate`, `Runner`, `Scheduler` or prune rewrites the stored ones. **Stop every process of the older release
first:** one that keeps running misreads the rewritten times, and can run a job early or reclaim a job that is
still running. Going back to the older release has the same problem, so keep a copy of the file.
[Time](DATABASE.md#time) has the details. PostgreSQL is not affected.

<br>

## CLI and workers

### The config is read strictly

`flywheel` now refuses a config with a key it doesn't know, at any level, instead of ignoring it. A top-level key
that starts with `x-`, for YAML anchors, is allowed. It also refuses a `--config` path that doesn't exist, a
negative `runtime.retention`, and an age that is not positive in `prune --older-than` and the retention rules.

### `runtime.default_timeout`

A new key that bounds every attempt of a job with no timeout of its own. Unset, commands still run as long as they
need. A schedule whose `timeout_seconds` is longer than it is refused.

```yaml
runtime:
  default_timeout: 1h
```

### `HTTPWorker` gives up after five minutes

An `http` request had no limit of its own. It now ends after five minutes when neither its `timeout_seconds`, the
job's `InsertOpts.Timeout` nor the runner's `DefaultTimeout` sets one. For a slower endpoint, set one of them.
