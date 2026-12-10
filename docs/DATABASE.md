# Database layers

go-flywheel's runtime talks to the database through GORM. An **insert**, though, can join a transaction
from any of three data layers, so a service on pgx or `database/sql` enqueues atomically with its own
writes without opening a second, GORM-shaped handle.

| Your transaction | Set | Adapter |
|---|---|---|
| `pgx.Tx`, `*pgx.Conn`, `*pgxpool.Pool` | `InsertOpts.Exec` | `pgxexec.Wrap(tx)` |
| `*sql.Tx`, `*sql.DB`, `*sql.Conn` | `InsertOpts.Exec` | `flywheel.WrapSQL(tx)` |
| `*gorm.DB` (a pool or a transaction) | `InsertOpts.Tx` | none: wrapped internally |

Setting both `Exec` and `Tx` returns a `*ValidationError`. `InsertOpts.Tx` is not deprecated: GORM stays a
first-class way to enqueue, and every existing call works as before.

`InsertMany` takes only a GORM transaction (`BatchOpts.Tx`) for now; an item that sets `InsertOpts.Exec` is refused with a `*ValidationError` rather than written outside your transaction.

## The executor

`InsertOpts.Exec` takes a `flywheel.Executor`, the three statements an insert needs:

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
`database/sql` driver `github.com/jackc/pgx/v5/stdlib`) is the supported PostgreSQL driver. The only
statements that can raise such an error are the conflict-free inserts above, which never do, so the mapping
is a safety net.
