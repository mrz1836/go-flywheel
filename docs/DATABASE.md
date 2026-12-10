# Database layers

go-flywheel's runtime talks to the database through GORM. Its **writes on your behalf**, though — an
insert, a batch of inserts, and a seeded run — can join a transaction from any of three data layers, so
a service on pgx or `database/sql` enqueues atomically with its own writes without opening a second,
GORM-shaped handle.

| Your transaction | Single insert | Bulk (`InsertMany`) | Seeded run (`SeedRun`) | Adapter |
|---|---|---|---|---|
| `pgx.Tx`, `*pgx.Conn`, `*pgxpool.Pool` | `InsertOpts.Exec` | `BatchOpts.Exec` | `RunSeed.Exec` | `pgxexec.Wrap(tx)` |
| `*sql.Tx`, `*sql.DB`, `*sql.Conn` | `InsertOpts.Exec` | `BatchOpts.Exec` | `RunSeed.Exec` | `flywheel.WrapSQL(tx)` |
| `*gorm.DB` (a pool or a transaction) | `InsertOpts.Tx` | `BatchOpts.Tx` | `RunSeed.Tx` | none: wrapped internally |

Setting both `Exec` and `Tx` on the same options returns a `*ValidationError`. The `Tx` fields are not
deprecated: GORM stays a first-class way to write, and every existing call works as before. `SeedRun`'s
`db` argument may be nil when the seed sets `Exec` or `Tx`.

In a batch, where the rows go is chosen once, by `BatchOpts`: an item whose own `InsertOpts.Exec` is set is
refused with a `*ValidationError` rather than written outside your transaction, and an item's
`InsertOpts.Tx` is ignored.

## The executor

The `Exec` fields take a `flywheel.Executor`, the three calls these writes need:

```go
type Executor interface {
    Exec(ctx context.Context, sql string, args ...any) (rowsAffected int64, err error)
    Query(ctx context.Context, sql string, args ...any) (Rows, error)
    QueryRow(ctx context.Context, sql string, args ...any) Row
}
```

`Rows` is the common shape of `pgx.Rows` and `*sql.Rows` (`Next`, `Scan`, `Err`, and a `Close` that
returns an error). `Row` has `Scan`, which reports an empty result as `sql.ErrNoRows`.

An executor owns no transaction. You begin, commit and roll back; a statement run through it joins
whatever transaction you wrapped. An executor may also implement `DialectProvider` (`Dialect()`); one that
does not is treated as PostgreSQL.

## Pools and transactions

An executor over a pool, rather than a transaction, may also implement `Beginner`, which opens one:

```go
type Beginner interface {
    Begin(ctx context.Context) (TxExecutor, error)
}

type TxExecutor interface {
    Executor
    Commit(ctx context.Context) error
    Rollback(ctx context.Context) error
}
```

`WrapSQL` over a `*sql.DB` or `*sql.Conn`, and `pgxexec.Wrap` over a `*pgxpool.Pool` or `*pgx.Conn`, are
Beginners; over a `*sql.Tx` or a `pgx.Tx` they are not, so a write handed your transaction can never commit
on its own. What each call opens:

| Handed | Single insert | `InsertMany` | `SeedRun` |
|---|---|---|---|
| Your transaction (`Exec` or `Tx`) | nothing: one statement on it | nothing: every chunk on it | nothing: the run and its finish entry on it |
| A pool that is a `Beginner` | nothing: one statement | one transaction per chunk, committed before the next | one transaction for the run and its finish entry |
| Any other executor | nothing: one statement | nothing: each chunk directly | nothing: two statements directly |
| Neither option | the client's connection | one GORM transaction per chunk on the client's connection | `db`, in one GORM transaction |

Whichever row of that table applies, a chunk lands whole or not at all: in a transaction of its own, on
yours, or, with nothing opened, because a chunk is one statement. On your transaction the batch opens
nothing, so your commit is the only durability boundary for all of it; otherwise a mid-batch failure leaves
the chunks before it committed, and the error names the failing chunk. Roll your transaction back after a
failed `InsertMany` or `SeedRun`: on PostgreSQL the failed statement has aborted it already.

## Examples

pgx:

```go
tx, _ := pool.Begin(ctx)
defer tx.Rollback(ctx)
// ... your own writes on tx ...
_, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"},
    flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)})
if err != nil { return err }
return tx.Commit(ctx) // the job exists if and only if this commits
```

`database/sql`:

```go
tx, _ := db.BeginTx(ctx, nil)
defer tx.Rollback()
_, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"},
    flywheel.InsertOpts{Exec: flywheel.WrapSQL(tx)})
```

A batch and a seeded run take the same executor:

```go
ex := pgxexec.Wrap(tx) // or flywheel.WrapSQL(tx)
res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: ex})
// ...
runID, err := flywheel.SeedRun(ctx, nil, flywheel.RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "import", Exec: ex})
```

On SQLite, `WrapSQL` needs to be told the dialect for a `*sql.Tx` or `*sql.Conn`, which cannot report their
driver: `flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(db)))`. A `*sql.DB` is detected from
its driver, once, when it is wrapped.

## What the insert runs

One statement, on every adapter and with or without a transaction of yours:

```sql
INSERT INTO jobs (...) VALUES (...) ON CONFLICT DO NOTHING RETURNING id
```

A returned id means the row landed; no row means a unique key collided, which comes back as an
`*AlreadyEnqueuedError` naming the holder. A collision is a statement that returns nothing, not an error, so
it does not abort a PostgreSQL transaction: at READ COMMITTED your later writes and your commit still
succeed. Under REPEATABLE READ or SERIALIZABLE, a collision with a holder committed after your snapshot
surfaces as SQLSTATE 40001, which such a caller already retries. The lookup that names the holder is a
separate read that runs only after a collision; a failure there still returns the collision, with an empty
`ExistingID`. It is unscoped, so a soft-deleted job still holds its key.

A chunk of `InsertMany` is the same statement with one `VALUES` tuple per row:

```sql
INSERT INTO jobs (...) VALUES (...), (...), ... ON CONFLICT DO NOTHING RETURNING id
```

The ids it returns are the rows that landed. A row that collides — with an existing job, or with a row
earlier in the same statement — is skipped and returns nothing, so a chunk costs one statement, plus one
read naming the holders only when a row collided and `BatchOpts.SkipDuplicates` is not set. Each row binds
18 values, well inside the 24 the chunk maxima (2,730 rows on PostgreSQL, 1,365 on SQLite) are sized for.

`SeedRun` reads its job's kind and queue, then runs two statements: a plain `INSERT INTO job_runs`, and,
for a finished run, the `job_run_finishes` entry a finalize writes. The run's insert has no conflict clause,
so a duplicate `(job_id, attempt)` is a real error, mapped to `ErrRunAlreadyRecorded`; on PostgreSQL it
aborts your transaction like any failed statement.

These statements are plain SQL on whatever connection or transaction they are handed, through GORM's too:
they bypass GORM's callbacks, hooks and logger, which see none of them.

## Dialect rules

- **Placeholders.** Statements are written with `$1, $2, …`. The SQLite path rewrites them to `?`, leaving
  anything inside a single-quoted string alone.
- **JSON.** `args`, `metadata` and `tags` are bound as text: PostgreSQL parses them as `jsonb`, SQLite
  stores them as written.
- **Timestamps.** They are bound as `time.Time` and encoded by your driver exactly as GORM's would be, so
  rows are identical whichever adapter wrote them. The clock comes from the call's `ctx`
  (`models.WithClock`), then from the `*gorm.DB` handle's own context.
- **`RETURNING`.** SQLite needs 3.35 or later. The adapter checks `sqlite_version()` once per process and
  returns `ErrSQLiteTooOld` below it. The SQLite drivers this module uses bundle a newer version.

## Errors and supported drivers

A unique violation is recognized by interface, with no driver import: PostgreSQL's `SQLState()` equal to
`23505`, or SQLite's `Code()` equal to a unique or primary-key constraint code. pgx (directly, or through its
`database/sql` driver `github.com/jackc/pgx/v5/stdlib`) is the supported PostgreSQL driver. The job inserts
above have a conflict clause and never raise one, so for them the mapping is a safety net. A seeded run's
insert does raise one on a duplicate `(job_id, attempt)`, and that is a real mapping: it returns
`ErrRunAlreadyRecorded`. It needs the `job_runs_job_attempt` unique index (`InstallIndexes`); without it the
duplicate is accepted.

## Writing an adapter

An adapter is any value with the three `Executor` methods, plus `DialectProvider` on SQLite and `Beginner`
over a pool. The [`flywheeltest/executortest`](../flywheeltest/executortest) package is a conformance suite
for one: transactions that commit and roll back, collisions and their holders, every chunk size, JSON,
NULLs, timestamps to the microsecond, error mapping, cancellation, and the statement count. Run it from
your adapter's tests with a factory that opens a fresh database:

```go
func TestMyAdapter(t *testing.T) {
    executortest.Run(t, func(t *testing.T) executortest.DB {
        db := flywheeltest.NewPostgresIsolatedDB(t) // a fresh, migrated schema (-tags=integration)
        require.NoError(t, flywheel.InstallIndexes(context.Background(), db))
        return executortest.DB{
            Dialect: flywheel.DialectPostgres,
            Client:  flywheel.NewClient(db),
            Pool:    executortest.Handle{Exec: myadapter.Wrap(openPoolOn(t, db))}, // a Beginner
        }
    })
}
```

The suite package imports only the standard library, `flywheel` and testify. Your factory still opens the
database with `flywheeltest`, which uses GORM, because a `Client` is built on a GORM handle today; the suite
writes through your adapter and reads back through it.
