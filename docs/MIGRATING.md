# Migrating from `*gorm.DB` to the executor

go-flywheel used to take a `*gorm.DB` wherever it touched the database. It now takes a
`flywheel.Executor`: a small interface over a pgx pool or transaction, a `database/sql` pool or
transaction, or the pool under a GORM handle. The module no longer depends on GORM, its drivers or
`gorm.io/datatypes`, and nothing in it imports them: the runtime, the CLI and the examples run on pgx or
`database/sql`.

This guide is for code written against **v0.45.0**, the last release with the `*gorm.DB` API. The
upgrade is one rule, applied wherever the compiler stops: **wrap the pool or transaction you already
hold, and pass that.** Nothing about what a job is, how it runs or what the schema holds changes.

<br>

## Contents

- [What changed](#what-changed)
- [Getting an executor](#getting-an-executor)
- [Transactions](#transactions)
- [A GORM application](#a-gorm-application)
- [Tests (`flywheeltest`)](#tests-flywheeltest)
- [Schema tools](#schema-tools)
- [Audit hooks](#audit-hooks)
- [The clock and request ids](#the-clock-and-request-ids)
- [Logging](#logging)
- [Errors](#errors)
- [The CLI](#the-cli)
- [Upgrade checklist](#upgrade-checklist)

<br>

## What changed

| In v0.45.0 | Now |
|---|---|
| Every `db *gorm.DB` parameter, and `RunnerConfig.DB`, `SchedulerConfig.DB` | `flywheel.Executor`. Names and behavior are unchanged. |
| `NewClient(writeDB *gorm.DB)`, `NewClientWithOptions` | `NewClient(db Executor)`: a pool, or your transaction to enqueue on it |
| `InsertOpts.Tx`, `BatchOpts.Tx` (`*gorm.DB`) | removed: `InsertOpts.Exec`, `BatchOpts.Exec`, with your transaction wrapped |
| `RunSeed.Tx`, `RunSeed.Exec` | removed: `SeedRun`'s `db` argument says where the seed writes |
| `(*Client).WriteDB()` | removed: keep the executor you built the client on |
| `Models()` | removed: the schema files (`Migrate`, `Migrations`, `SchemaSQL`, `SchemaDiff`) |
| `ListActiveByKind`, `JobArgsView` | removed: `InsertOpts.UniqueActiveKey` |
| `AuditHook func(ctx, tx *gorm.DB, entries)` | `AuditHook func(ctx, tx Executor, entries)` |
| `Driver.InsertChild(ctx, tx *gorm.DB, fu, parentID)` | `Driver.InsertChild(ctx, ex Executor, fu, parentID)` |
| `flywheeltest.NewDB`, `NewBareSQLite`, `NewWALFileDB`, `NewPostgresIsolatedDB` return `*gorm.DB`; `JobState`, `WaitForJobState`, `InstallPeriodic` take one | they return and take `flywheel.Executor`; `NewSQLDB` returns a migrated database's `*sql.DB` |
| `executortest.Binder`, `Handle.Bind` | removed: the runtime's writes go through `Handle.Exec` |
| A runner, scheduler, node or database limiter built on any handle | `NewRunner`, `NewSchedulerWithConfig` and `NewScheduler`, `NewDBLimiter`, `NewNode` and `NewSQLiteDriverWithOptions` refuse an executor that cannot begin a transaction, with a `*ValidationError` naming `DB` |
| `Migrate` held its PostgreSQL lock on the handle | it holds it when the executor is a `ConnPinner`: `WrapSQL` over a `*sql.DB`, `pgxexec.Wrap` over a `*pgxpool.Pool`. Any other executor migrates without the lock. |
| A clock or request id on the GORM handle's context | read from the call's `ctx` only |
| Database errors through go-foundation's `models` sentinels | the driver's error, wrapped; go-flywheel's own sentinels are unchanged |
| The SQLite check warned about a DSN without `_txlock=immediate` | it no longer can; the requirement stands |
| `go.mod` required GORM, its PostgreSQL driver, `gorm.io/datatypes` and a MySQL driver | it requires none of them |

<br>

## Getting an executor

Build one executor per pool, once, at start, and hand it to everything that took the `*gorm.DB`:
`Migrate`, `NewClient`, `RunnerConfig.DB`, `SchedulerConfig.DB`, `NewDBLimiter`, and every read and
control. Each adapter over a pool is a `Beginner` (it opens the transactions the runtime needs) and a
`ConnPinner` (it lends `Migrate` one connection to hold its lock on).

**pgx:**

<!-- snippet:pgx -->
```go
pool, err := pgxpool.New(ctx, dsn)
if err != nil {
    return err
}
defer pool.Close()

db := pgxexec.Wrap(pool) // a Beginner and a ConnPinner: Migrate holds its lock on one connection
if err := flywheel.Migrate(db); err != nil {
    return err
}
client := flywheel.NewClient(db)
```

**`database/sql` on PostgreSQL**, through pgx's `stdlib` driver:

<!-- snippet:database-sql-postgres -->
```go
sqlDB, err := sql.Open("pgx", dsn) // import _ "github.com/jackc/pgx/v5/stdlib"
if err != nil {
    return err
}
db := flywheel.WrapSQL(sqlDB) // the dialect is read from the driver
```

**`database/sql` on SQLite.** The DSN asks for what the runtime needs from SQLite: WAL journaling, a busy
timeout, `NORMAL` or `FULL` sync, and `_txlock=immediate`, so each transaction takes the write lock at its
`BEGIN` and the claim cannot deadlock against another writer. One connection makes writes queue in the
process. `NewSQLiteDriverWithOptions` checks the pragmas and returns an error naming any that is wrong.

<!-- snippet:database-sql-sqlite -->
```go
sqlDB, err := sql.Open("sqlite", "file:"+path+ // import _ "github.com/glebarez/go-sqlite"
    "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)"+
    "&_pragma=foreign_keys(1)&_txlock=immediate")
if err != nil {
    return err
}
sqlDB.SetMaxOpenConns(1) // one writer: writes queue in the process instead of failing as busy
db := flywheel.WrapSQL(sqlDB)
if err := flywheel.Migrate(db); err != nil {
    return err
}
driver, err := flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{}) // checks the pragmas
```

Any SQLite driver works, with any DSN that sets the same pragmas: the runtime formats each time it binds
itself, so a driver's own time format never reaches a table.

**A GORM handle.** GORM's pool is `database/sql` underneath, so a GORM application keeps GORM and wraps
the pool:

```go
sqlDB, err := gdb.DB()
db := flywheel.WrapSQL(sqlDB)
```

Inside a GORM transaction, wrap the transaction's connection, `flywheel.WrapSQL(tx.Statement.ConnPool)`,
adding `flywheel.WithDialect(flywheel.DialectSQLite)` on SQLite: the call joins the transaction, and a call
that needs a transaction of its own opens a savepoint in it. A handle opened with `PrepareStmt` wraps its
pool in a GORM type of its own, so take the pool from `gdb.DB()`, never from `gdb.Statement.ConnPool`, or
begin through that type to keep it ([A GORM application](#a-gorm-application)).
[Using a GORM handle](DATABASE.md#using-a-gorm-handle) has the whole recipe, and what GORM's logger,
callbacks, `TranslateError`, `NowFunc` and plugins no longer see.

<br>

## Transactions

To enqueue atomically with your own writes, pass your transaction, wrapped, as `InsertOpts.Exec` or
`BatchOpts.Exec`, or as the executor of a read or control. Nothing run on it commits on its own: an
executor over a transaction is not a `Beginner`, so a call that needs a transaction of its own opens a
savepoint inside yours (`flywheel_sp_1`, then `flywheel_sp_2` inside that), releases it when the call
succeeds, and rolls back to it when the call fails. GORM's `DisableNestedTransaction` no longer matters.

With pgx:

<!-- snippet:transaction-pgx -->
```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback(ctx) }() // does nothing after Commit

if _, err := tx.Exec(ctx, `UPDATE invoices SET state = 'sent' WHERE id = $1`, invoiceID); err != nil {
    return err
}
ex := pgxexec.Wrap(tx) // not a Beginner: nothing run on it commits on its own
if _, err := flywheel.Enqueue(ctx, client, "send_invoice", args, flywheel.InsertOpts{Exec: ex}); err != nil {
    return err
}
if err := flywheel.CancelJob(ctx, ex, staleID); err != nil { // a savepoint in tx
    return err
}
return tx.Commit(ctx)
```

With `database/sql`, name the dialect: a `*sql.Tx` can't report its driver, and an executor without a
dialect is taken for PostgreSQL.

<!-- snippet:transaction-database-sql -->
```go
tx, err := sqlDB.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback() }()

// ... your own writes on tx ...
ex := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB))) // a *sql.Tx can't name it
if _, err := flywheel.Enqueue(ctx, client, "send_invoice", args, flywheel.InsertOpts{Exec: ex}); err != nil {
    return err
}
return tx.Commit()
```

A runner, a scheduler, a node and the database limiter open and commit transactions of their own for as
long as they run, so they need the pool and refuse a transaction. `NewClient` takes either: a client built
on your transaction enqueues on it. After an `InsertMany` or `SeedRun` that failed on your transaction,
roll it back: on PostgreSQL the failed statement has already aborted it.
[Pools and transactions](DATABASE.md#pools-and-transactions) has the table of what each write opens.

<br>

## A GORM application

An application that keeps GORM for its own models hands go-flywheel both kinds of handle: its pool, and the
transactions its own code opens. Write one helper that turns either into an executor, and call it everywhere a
`*gorm.DB` used to go. Build the pool's executor once, where something long-lived is built (the client, a
runner, the scheduler, the limiter), and wrap a transaction at the call that holds it.

```go
// jobsExecutor returns go-flywheel's executor over gdb: its pool, or the
// transaction gdb is in, in the dialect GORM speaks. A nil gdb is a nil
// executor, as InsertOpts.Tx: nil meant the client's own pool.
func jobsExecutor(gdb *gorm.DB) flywheel.Executor {
    if gdb == nil {
        return nil
    }
    dialect := flywheel.DialectPostgres
    if gdb.Dialector.Name() == "sqlite" {
        dialect = flywheel.DialectSQLite
    }
    switch gdb.Statement.ConnPool.(type) {
    case *sql.DB, gorm.ConnPoolBeginner:
        return &gormPool{gdb: gdb, dialect: dialect}
    default: // a transaction: statements join it, and it never begins one
        return flywheel.WrapSQL(gdb.Statement.ConnPool, flywheel.WithDialect(dialect))
    }
}

// gormPool runs each statement on gdb's pool as it is then, and begins
// through the wrapper GORM may hold the pool behind.
type gormPool struct {
    gdb     *gorm.DB
    dialect flywheel.Dialect
}

func (p *gormPool) conn() flywheel.Executor {
    return flywheel.WrapSQL(p.gdb.Statement.ConnPool, flywheel.WithDialect(p.dialect))
}

func (p *gormPool) Exec(ctx context.Context, q string, args ...any) (int64, error) {
    return p.conn().Exec(ctx, q, args...)
}

func (p *gormPool) Query(ctx context.Context, q string, args ...any) (flywheel.Rows, error) {
    return p.conn().Query(ctx, q, args...)
}

func (p *gormPool) QueryRow(ctx context.Context, q string, args ...any) flywheel.Row {
    return p.conn().QueryRow(ctx, q, args...)
}

func (p *gormPool) Dialect() flywheel.Dialect { return p.dialect }

func (p *gormPool) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
    var (
        conn gorm.ConnPool
        err  error
    )
    switch pool := p.gdb.Statement.ConnPool.(type) {
    case *sql.DB:
        conn, err = pool.BeginTx(ctx, nil)
    case gorm.ConnPoolBeginner: // a PrepareStmt pool, a statement recorder
        conn, err = pool.BeginTx(ctx, nil)
    default:
        return nil, fmt.Errorf("jobs: %T can't begin a transaction", pool)
    }
    if err != nil {
        return nil, err
    }
    tx, ok := conn.(gorm.TxCommitter)
    if !ok {
        return nil, fmt.Errorf("jobs: %T can't commit", conn)
    }
    return &gormTx{Executor: flywheel.WrapSQL(conn, flywheel.WithDialect(p.dialect)), tx: tx, dialect: p.dialect}, nil
}

type gormTx struct {
    flywheel.Executor
    tx      gorm.TxCommitter
    dialect flywheel.Dialect
}

func (t *gormTx) Dialect() flywheel.Dialect      { return t.dialect }
func (t *gormTx) Commit(context.Context) error   { return t.tx.Commit() }
func (t *gormTx) Rollback(context.Context) error { return t.tx.Rollback() }
```

What each part is for:

- **The dialect comes from GORM.** A `*sql.Tx` can't name its driver, and an executor without a dialect is
  taken for PostgreSQL. An application that runs SQLite anywhere, its unit tests included, reads the dialect
  from the handle, for a pool and a transaction alike.
- **A nil handle stays nil.** Code that looked a transaction up on its context and passed it as
  `InsertOpts.Tx` passed nil when there was none, meaning "the client's own pool". `Exec` has to stay nil then:
  wrapping a nil handle would fail, or hand `Exec` an executor over nothing.
- **A pool GORM wraps keeps its wrapper.** With `PrepareStmt`, or behind a statement recorder a test put in
  front of the pool, `gdb.Statement.ConnPool` is a GORM type rather than a `*sql.DB`. `WrapSQL` runs
  statements through it but can't begin a transaction on it, so a runner refuses it. `gdb.DB()` returns the
  `*sql.DB` underneath, which begins, but goes around the wrapper. Beginning through `gorm.ConnPoolBeginner`
  keeps it.
- **The pool is read at each statement.** `WrapSQL` takes its connection once, when it wraps. GORM reads
  `gdb.Statement.ConnPool` at every statement, and so did go-flywheel through a `*gorm.DB`, so a wrapper a test
  put in front of the pool after building its services saw the runtime's statements too. Reading the pool at
  each statement keeps that.
- **Not a `ConnPinner`.** If `Migrate` builds go-flywheel's tables, run it on `flywheel.WrapSQL(sqlDB)`, with
  `sqlDB, _ := gdb.DB()`, so it holds its PostgreSQL lock on one connection.

<br>

## Tests (`flywheeltest`)

`flywheeltest`'s database helpers return the executor the runtime takes, and its job helpers take one:

<!-- snippet:flywheeltest -->
```go
db := flywheeltest.NewDB(t) // a migrated in-memory SQLite database, as an executor
client := flywheel.NewClient(db)

id, err := flywheel.Enqueue(t.Context(), client, "send_invoice", []byte(`{"id":"inv_1"}`), flywheel.InsertOpts{})
require.NoError(t, err)
assert.Equal(t, "available", flywheeltest.JobState(t, db, id))
```

- `NewDB`, `NewBareSQLite` and `NewWALFileDB` open SQLite through `database/sql`; each test gets its own
  database.
- `NewPostgresIsolatedDB` (build tag `integration`) returns a pgx pool on a fresh, migrated schema,
  dropped on cleanup; `NewPostgresIsolatedDSN` returns that schema's DSN, for a second process.
- `NewSQLDB` returns a migrated in-memory database's own `*sql.DB`, for a test that closes or caps the pool.
- `JobState`, `WaitForJobState` and `InstallPeriodic` take the executor.
- `executortest` runs its conformance suite on your adapter through `Handle.Exec` alone: `Binder` and
  `Handle.Bind` are gone.

A test that seeded or asserted through GORM's builder writes the SQL instead, with `$1`, `$2` placeholders
on both dialects: `WrapSQL` rewrites them for SQLite. A slice GORM expanded into a list (`IN ?`) takes one
placeholder per element, or, on a pgx pool, `= ANY($1)` with the slice bound once.

**In a GORM application's own tests,** three things change without a compile error:

- **GORM's callbacks don't see the runtime's statements.** A test that held, failed or counted one of
  go-flywheel's statements through a callback (`gdb.Callback().Query().Register(…)`) stops doing it, and one
  that asserts an upper bound can pass with nothing counted. Put a wrapper in front of the pool instead: a
  `gorm.ConnPool` set as `gdb.Statement.ConnPool`, whose `ExecContext`, `QueryContext` and `QueryRowContext`
  run your hook, and whose `BeginTx` returns a transaction that does the same. An executor built as in
  [A GORM application](#a-gorm-application) sends every statement through it, from services built before the
  wrapper too.
- **Constructors check the executor.** A runner, a scheduler, a node and the database limiter refuse a nil
  executor and one that can't begin, so a test that built one on a handle it never opened (a zero
  `gorm.DB`) needs a pool that connects to nothing until a statement runs: `sql.Open` makes no connection, and
  `gorm.Config{DisableAutomaticPing: true}` keeps `gorm.Open` from making one.
- **`flywheeltest.NewDB` isn't a GORM handle.** A test that used it as its own GORM handle too opens GORM on
  the same database, with `flywheeltest.NewSQLDB(t)` as the dialector's existing connection, or keeps its own
  GORM test database and wraps it.

<br>

## Schema tools

`Models()` is gone, so GORM's `AutoMigrate` can no longer build go-flywheel's tables. The schema is a set
of numbered SQL files per dialect:

- **`Migrate(db)`** applies them and records each, as before.
- **`Migrations(dialect)`** returns the files, byte for byte, for a host whose own migration tool owns the
  database; **`SchemaSQL(dialect)`** returns them as one script.
- **`SchemaDiff(ctx, db)`** returns, without running them, the statements that bring the tables of a
  database your own tool built to what the first schema file builds.
  `flywheel schema export`, `flywheel schema sql` and `flywheel schema diff` do the same from the CLI.

[The schema in SQL files](DATABASE.md#the-schema-in-sql-files) and
[Adopting an existing database](DATABASE.md#adopting-an-existing-database) cover a database `AutoMigrate`
created.

**A schema your own tool owns needs the second file.** The release that takes the executor also adds
`0002_leader_election.sql`, the `job_leaders` table the Schedulers elect their leader through. If your
migration tool owns go-flywheel's tables ([a host-owned install](INTEGRATING.md#host-owned-install-your-migration-tool)),
add the file before the release runs: a Scheduler with the election on refuses to start without the table,
with `ErrSchemaOutdated`, and `ListNodes` reads it even with the election off. `InspectSchema` reports it
missing until then.

<br>

## Audit hooks

The hook receives an executor on the control's transaction, not a GORM handle. Write your own row
through it, and it commits or rolls back with the change:

<!-- snippet:audit-hook -->
```go
ctx = flywheel.WithAuditHook(ctx, func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
    for _, e := range entries {
        _, err := tx.Exec(ctx, `INSERT INTO host_audit (action, job_id) VALUES ($1, $2)`, string(e.Action), e.TargetID)
        if err != nil {
            return err // rolls the control back
        }
    }
    return nil
})
err := flywheel.CancelJob(ctx, db, jobID) // the hook's row commits with the cancel
```

Called inside your own transaction, the control's transaction is a savepoint in yours, so the hook may
also write through the transaction you hold.

**A hook that wrote through GORM.** An executor can't be turned back into a GORM handle, so a hook that
wrote through code bound to the `*gorm.DB` it was handed (a repository, a model's hooks) takes one of two
ways:

- **Run the control inside a GORM transaction of your own**, on that transaction's executor, and let the hook
  write through your transaction, from `ctx` or a closure. The control's transaction is a savepoint in yours,
  so the change, its history entry and your row still commit or roll back together. A control that takes a
  client (`TriggerPeriodic`) takes one built on your transaction's executor.
- **Write the row with `tx.Exec`**, as above. This is the way for a batched control on a pool (`BulkJobs`,
  `CancelByParent` and the other `…ByParent` controls): each batch commits on its own, with whatever its
  hook wrote, and running the control inside your transaction would make every batch wait for yours.

<br>

## The clock and request ids

An executor carries no context of its own, so a clock or a request id set on a GORM handle
(`gdb.WithContext(ctx)`) is no longer read. Put both on the `ctx` you pass each call:

<!-- snippet:context -->
```go
ctx = clock.WithClock(ctx, clock.NewFixedClock(at)) // what every stamp reads; models.WithClock shares its key
ctx = ctxutil.WithRequestID(ctx, requestID)         // stamped into the job's metadata
id, err := flywheel.Enqueue(ctx, client, "send_invoice", args, flywheel.InsertOpts{})
```

`InsertOpts.RequestID`, when set, still wins over the context's. GORM's `NowFunc` stamps nothing:
[Time](DATABASE.md#time) lists the few stamps that read the local wall clock.

<br>

## Logging

go-flywheel's statements no longer pass through GORM, so GORM's logger, callbacks and plugins don't see
them. To log or trace each statement, use the driver:

- **pgx:** a `pgx.QueryTracer` on the pool's `ConnConfig.Tracer` sees every statement on every
  connection, the runtime's included.
- **`database/sql` over pgx:** the same tracer, on a `pgx.ConnConfig` opened with `stdlib.OpenDB`.

For jobs rather than statements, use what already reported them: the runner's `Logger`, an `Observer`
(`observers.NewSlog`, `observers.NewMetrics`), or `flywheelotel` for traces and metrics.

<br>

## Errors

go-flywheel's sentinels are unchanged: match `ErrJobNotFound`, `ErrAlreadyEnqueued`,
`ErrRunAlreadyRecorded` and the rest with `errors.Is`, as before. A database failure is now the driver's
own error, wrapped with `%w` under a `jobs:` or `flywheel:` prefix, so `errors.As` reaches it:

<!-- snippet:errors -->
```go
job, err := flywheel.GetJob(ctx, db, id)
var pgErr *pgconn.PgError
switch {
case errors.Is(err, flywheel.ErrJobNotFound):
    return nil // a domain outcome: go-flywheel's own sentinel, as before
case errors.As(err, &pgErr): // a database failure: the driver's own error, wrapped
    return fmt.Errorf("postgres %s: %w", pgErr.Code, err)
case err != nil:
    return err
}
```

go-foundation's `models` sentinels (`ErrDuplicateKey` and the rest) no longer match, and neither do
GORM's, whether or not `TranslateError` is on. A unique violation is PostgreSQL's SQLSTATE `23505`
(`pgconn.PgError.Code`), or the SQLite driver's constraint code.
[Errors and supported drivers](DATABASE.md#errors-and-supported-drivers) has the details.

<br>

## The CLI

`flywheel` takes the same flags and the same config file.

- **On PostgreSQL** it opens a pgx pool (`pgxpool`) instead of a `database/sql` pool. The pool holds at
  least one connection per worker and one per runner for its claim loop, plus one for the scheduler
  (`runners × (runtime.concurrency + 1) + 1`, with one runner per queue by default); pgx's default, or a `pool_max_conns` in the DSN, wins when it is larger.
- **On SQLite** it opens the same file with the same driver (`github.com/glebarez/go-sqlite`) and the same
  DSN: WAL, a five-second busy timeout, `NORMAL` sync, foreign keys, `_txlock=immediate`, and one
  connection.
- A database it can't reach or write still fails the command at open, naming the database.

<br>

## Upgrade checklist

1. **Move what doesn't need the bump first.** v0.45.0 already has `WrapSQL`, `WithDialect`,
   `InsertOpts.Exec` and `RunSeed.Exec`, so your helper, your transactional inserts on `Exec`, and an audit
   hook reworked off GORM ([Audit hooks](#audit-hooks)) can each land with their tests green before the bump.
   The bump is then only what the compiler names, which matters when a commit hook type-checks every commit.
2. **Bump go-flywheel** and build: the compiler names every call site that took a `*gorm.DB`. `go build` and
   `go vet` check a package only once everything it imports compiles, so a first build shows a fraction of
   them; a type check from source, with `golang.org/x/tools/go/packages` in `LoadAllSyntax` mode, reports
   every package's at once.
3. **Build one executor per pool at start:** `pgxexec.Wrap(pool)`, `flywheel.WrapSQL(sqlDB)`, or, for a GORM
   application, `flywheel.WrapSQL(sqlDB)` with `sqlDB, _ := gdb.DB()`, or [one helper](#a-gorm-application)
   for its pool and its transactions. Pass it wherever the handle went.
4. **Give runners, schedulers, nodes and the database limiter the pool,** never a transaction.
5. **Move transactional writes to `Exec`:** `InsertOpts.Tx` and `BatchOpts.Tx` become `InsertOpts.Exec`
   and `BatchOpts.Exec` with your transaction wrapped; `RunSeed.Tx` and `RunSeed.Exec` become `SeedRun`'s
   `db` argument. A transaction that may be nil, meaning the client's own pool, stays a nil `Exec`.
6. **Replace the removed APIs:** `Client.WriteDB()` with the executor you hold, `Models()` and
   `AutoMigrate` with `Migrate` or the schema files, `ListActiveByKind` with `InsertOpts.UniqueActiveKey`.
7. **Add `0002_leader_election.sql`**, and any later schema file the release you upgrade to carries, to
   your own migrations if your tool owns go-flywheel's tables, before the release runs
   ([Schema tools](#schema-tools)). `Migrate` applies them on its own.
8. **Change the audit hook's** second parameter to `flywheel.Executor`, and a custom `Driver`'s
   `InsertChild` to take one. A hook that wrote through GORM writes through your own transaction or with
   `tx.Exec` instead ([Audit hooks](#audit-hooks)).
9. **Put the clock and request id on `ctx`,** not on a GORM handle.
10. **Match errors** with go-flywheel's sentinels or the driver's codes, not `models.ErrDuplicateKey` or
    GORM's errors.
11. **Move tests onto `flywheeltest`'s executors,** write seeds and assertions as SQL with `$n`
    placeholders, and hook the pool rather than GORM's callbacks ([Tests](#tests-flywheeltest)).
12. **Trace statements at the driver** if you relied on GORM's logger to see go-flywheel's.
13. **Run `go mod tidy`:** GORM leaves your module graph unless your own code imports it.
