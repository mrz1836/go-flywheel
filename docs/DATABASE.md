# Database layers

go-flywheel reaches the database in two ways today. **Its writes on your behalf**, an insert, a batch of
inserts and a seeded run, go through a small executor interface, so they can join a transaction from pgx,
`database/sql` or GORM, and a service on pgx or `database/sql` enqueues atomically with its own writes without
opening a second, GORM-shaped handle. **The rest of the runtime**, the claim, the scheduler, maintenance, the
reads and the controls, still goes through GORM, and is moving onto the same interface one area at a time,
with its SQL written out. When every path is on it, one release changes the remaining `*gorm.DB` parameters to
the executor, and GORM leaves the module's dependencies ([Where this is going](#where-this-is-going)). SQLite
stays a first-class dialect throughout.

## Contents

- [Enqueueing in your transaction](#enqueueing-in-your-transaction)
- [The executor](#the-executor)
- [Pools and transactions](#pools-and-transactions)
- [Examples](#examples)
- [What the insert runs](#what-the-insert-runs)
- [How the core writes SQL](#how-the-core-writes-sql)
- [Dialect rules](#dialect-rules)
- [Soft delete](#soft-delete)
- [Time](#time)
- [Errors and supported drivers](#errors-and-supported-drivers)
- [Using a GORM handle](#using-a-gorm-handle)
- [Writing an adapter](#writing-an-adapter)
- [Changing the core's SQL](#changing-the-cores-sql)
- [The schema in SQL files](#the-schema-in-sql-files)
- [Where this is going](#where-this-is-going)

## Enqueueing in your transaction

| Your transaction | Single insert | Bulk (`InsertMany`) | Seeded run (`SeedRun`) | Adapter |
|---|---|---|---|---|
| `pgx.Tx`, `*pgx.Conn`, `*pgxpool.Pool` | `InsertOpts.Exec` | `BatchOpts.Exec` | `RunSeed.Exec` | `pgxexec.Wrap(tx)` |
| `*sql.Tx`, `*sql.DB`, `*sql.Conn` | `InsertOpts.Exec` | `BatchOpts.Exec` | `RunSeed.Exec` | `flywheel.WrapSQL(tx)` |
| `*gorm.DB` (a pool or a transaction) | `InsertOpts.Tx` | `BatchOpts.Tx` | `RunSeed.Tx` | none: wrapped internally |

Setting both `Exec` and `Tx` on the same options returns a `*ValidationError`. The `Tx` fields work as they
always have; the release that moves the rest of the API onto the executor removes them, since `Exec` covers a
GORM transaction too ([Using a GORM handle](#using-a-gorm-handle)). `SeedRun`'s `db` argument may be nil when
the seed sets `Exec` or `Tx`.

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

A call that needs a transaction of its own, handed your transaction instead, opens a savepoint inside it, so
a failure rolls back only that call and leaves your transaction usable on PostgreSQL. On a GORM handle that
is GORM's nested transaction (unless the handle turned nested transactions off): a retry refused by a unique
index works this way today.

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

## How the core writes SQL

Every statement the runtime runs on the executor is written out by hand, next to the code that runs it: a Go
constant, or a small function that appends the optional parts. There is no ORM between the code and the
database, and no generated query layer. The reasons are the job queue's own:

- **The SQL is the contract.** A claim is correct because of its exact predicates, its lock clause and the
  index its `ORDER BY` can walk; a finalize, because of the lease-token guard in its `WHERE`. Those belong in
  text a reviewer reads and an operator can `EXPLAIN`, not in what a builder decides to emit. A builder that
  quietly adds a soft-delete filter, an `updated_at` or a `RETURNING` clause makes the statement that runs
  differ from the one anyone reviewed.
- **Two dialects, one implementation.** PostgreSQL and SQLite share every statement except where they really
  differ (the claim, and a data-modifying `WITH` that SQLite lacks), and those differences are visible
  branches in one place rather than two generated packages.
- **Measured.** On the claim, run stub and finalize, plain SQL on the executor sent exactly the statements
  GORM sent, took a claim of 32 jobs on PostgreSQL from about 2.5 ms to 1.1–1.3 ms per call, and cut
  allocations per job by half to two thirds; drain throughput, which the database bounds, showed no
  significant change. sqlc, the generated layer measured beside it, binds a list on PostgreSQL only as an
  array, and an array cost the claim its index (below).

The rules every statement follows:

- **Placeholders** are `$1, $2, …`. The SQLite path rewrites them, leaving anything inside a single-quoted
  string alone.
- **A list binds one placeholder per element,** `queue IN ($2, $3)`, never an array (`= ANY($2)`) unless a plan
  shows the array costs nothing. On 100,000 claimable jobs, the claim with its queue list as an array stopped
  using `jobs_ready`: a sequential scan and an on-disk sort of every claimable job, 66–78 ms per claim,
  against 0.7–0.9 ms with one placeholder per queue.
- **`now` is one bound value per statement,** read once from the call's clock ([Time](#time)).
- **Results are read by one scan helper per row shape,** so every statement that reads a job reads its columns
  the same way.
- **What an ORM would do implicitly is written explicitly:** `deleted_at IS NULL` ([Soft delete](#soft-delete)),
  `updated_at`, column defaults, `LIMIT 1`, `FOR UPDATE`, `ON CONFLICT`.

## Dialect rules

- **Locking.** `FOR UPDATE SKIP LOCKED` and `FOR UPDATE` are PostgreSQL's. SQLite serializes writers, and
  the claim takes the write lock up front on a `_txlock=immediate` connection, so it needs neither.
- **JSON.** `args`, `metadata` and `tags` are bound as text: PostgreSQL parses them as `jsonb`, SQLite
  stores them as written.
- **Timestamps on SQLite are text,** compared as text, so their exact bytes decide sort order and range
  reads. The core formats every time it binds on SQLite itself, rather than leaving the text to the
  driver ([Time](#time)).
- **`RETURNING`.** SQLite needs 3.35 or later. The adapter checks `sqlite_version()` once per process and
  returns `ErrSQLiteTooOld` below it. The SQLite drivers this module uses bundle a newer version.

## Soft delete

`jobs` carries a `deleted_at` column, so a host can retire a job without losing its history. The runtime
leaves soft-deleted jobs out of claims, counts, pages and controls. A few statements reach them on purpose:
the lookup of who holds a unique key (the unique indexes don't exclude a soft-deleted row, so it still holds
its key), the stats history (a run of a soft-deleted job still happened), and seeding a run's history.

GORM added `deleted_at IS NULL` to any statement built on the job model by itself; plain SQL adds nothing by
itself. So every SQL string in the core that names the `jobs` table is listed, with its decision, in
`TestSoftDeleteInventory` (`internal/core/soft_delete_inventory_test.go`): either its declaration spells
`deleted_at IS NULL`, or its entry says why it reaches soft-deleted jobs. A new statement fails that test
until it is listed.

## Time

- **The clock comes from the call's `ctx`** (`clock.WithClock`, or `models.WithClock`, which shares its key).
  An insert on a GORM transaction (`InsertOpts.Tx`) also reads it from that handle's own context when `ctx`
  carries none.
- **Each column keeps the zone it has always been written in.** The run history and everything read by time
  range is stamped in UTC: `job_runs`, `job_run_finishes`, `job_run_logs`, `job_audit`, the stats rollups,
  queue samples, nodes, kinds and queue pauses. On SQLite only a single zone makes text order agree with time
  order, and every stats window reads `job_runs` by range (`NormalizeRunTimestamps`, which the stats rollup
  runs once per scheduler, rewrites `job_runs` times an older release wrote in another zone). `jobs`,
  `job_periodics` and the limiter tables carry the clock's zone. `job_schema_migrations` records when each
  schema file was applied in UTC too, from the wall clock, since `Migrate` takes no context.
- **The stored text on SQLite** is `2006-01-02 15:04:05.999999999-07:00`, in the column's zone: the
  format GORM's SQLite driver (`github.com/glebarez/go-sqlite`) has always written. Trailing zeros of the
  fraction are dropped, a whole second has none, and UTC is `+00:00`. The core formats each time it binds
  before the statement reaches the executor, so `WrapSQL` on any driver and DSN, a GORM handle and an
  adapter of your own all receive the same text, and the database holds the same bytes.
  `TestSQLiteTimestampsGolden` (`internal/core/sqlite_timestamps_golden_test.go`) pins the exact text of
  every time column of every table, so a change that writes a different byte fails it.
- **Rows an earlier release wrote through `WrapSQL` over modernc.org/sqlite,** at that driver's default
  settings, hold Go's `Time.String()` text instead (`2006-01-02 15:04:05.999999999 -0700 MST`, sometimes
  followed by ` m=±…`). That text sorts apart from every other row, and in some zones the driver can't read
  it back. Re-insert those rows, or rewrite each value from its date, time and numeric offset into the format
  above.

## Errors and supported drivers

A unique violation is recognized by interface, with no driver import: PostgreSQL's `SQLState()` equal to
`23505`, or SQLite's `Code()` equal to a unique or primary-key constraint code. pgx (directly, or through its
`database/sql` driver `github.com/jackc/pgx/v5/stdlib`) is the supported PostgreSQL driver. The job inserts
above have a conflict clause and never raise one, so for them the mapping is a safety net. A seeded run's
insert does raise one on a duplicate `(job_id, attempt)`, and that is a real mapping: it returns
`ErrRunAlreadyRecorded`. It needs the `job_runs_job_attempt` unique index (`InstallIndexes`); without it the
duplicate is accepted.

An empty result is `sql.ErrNoRows` on every adapter (`pgxexec` maps pgx's own). Match go-flywheel's sentinels
(`ErrJobNotFound`, `ErrAlreadyEnqueued`, `ErrRunAlreadyRecorded`, …) with `errors.Is`, and a driver's own
codes with `errors.As`.

## Using a GORM handle

GORM's connection pool is `database/sql` underneath, so a `*gorm.DB` becomes an executor through `WrapSQL`,
which is how the runtime already bridges a GORM handle internally:

```go
sqlDB, err := gdb.DB() // the pool: a Beginner, its dialect detected from the driver
ex := flywheel.WrapSQL(sqlDB)

err = gdb.Transaction(func(tx *gorm.DB) error {
    // ... your own writes on tx ...
    _, err := flywheel.Insert(ctx, client, SendInvoice{ID: id}, flywheel.InsertOpts{
        // The statements join tx. On SQLite, add flywheel.WithDialect(flywheel.DialectSQLite).
        Exec: flywheel.WrapSQL(tx.Statement.ConnPool),
    })
    return err
})
```

Statements run this way go to the database through GORM's pool, not through GORM itself, so GORM's logger,
callbacks and plugins don't see them. To trace them, use a driver-level tracer (pgx's `QueryTracer` sees every
statement, GORM's PostgreSQL driver included), and go-flywheel's observers or `flywheelotel` for jobs. A
handle opened with `PrepareStmt` wraps its pool in a GORM type of its own: take the pool from `gdb.DB()`.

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

On SQLite, each time a statement binds reaches your adapter as text the runtime already formatted
([Time](#time)), and an unset one as `nil`. Pass the values to your driver as they are: the stored text is
then the same as every other adapter's, whatever the driver's own time format.

## Changing the core's SQL

Moving a path from GORM to the executor follows these rules, so each change is a refactor a reviewer can
verify, not a behavior change hidden in a rewrite:

- **Behavior-preserving.** Same statements, same results, same errors. A bug found on the way is fixed in a
  pull request of its own.
- **The tests are unchanged.** Only test helpers may change. A test that needs editing means the change
  altered behavior: stop and find out why.
- **One area per pull request:** the claim and finalize, the scheduler, maintenance, a family of reads, or the
  controls; never the whole runtime at once.
- **Reproduce what GORM did implicitly, statement by statement:**
  - **soft delete:** a statement on the job model got `deleted_at IS NULL`, `Updates` included; `Unscoped()`,
    `Table("jobs")` and raw SQL didn't. List each new statement in `TestSoftDeleteInventory`;
  - **timestamps:** `Updates` on a model with an `UpdatedAt` field set `updated_at` when the column map left it
    out, and `Create` filled a zero `CreatedAt` or `UpdatedAt`, both from GORM's clock (`NowFunc`), not the
    context's; the row hooks read the context's clock. Keep each value's source and zone;
  - **defaults:** `Create` left a zero field with a `default:` tag out of the `INSERT`, so the column default
    applied;
  - **row limits:** `First` added `ORDER BY` the primary key and `LIMIT 1`; `Take` added only `LIMIT 1`;
  - **lists:** GORM expanded a slice bound to `IN ?` into one placeholder per element, which is the rule above;
  - **locking and conflicts:** `clause.Locking` became `FOR UPDATE` on PostgreSQL only; each `OnConflict`
    becomes the matching `ON CONFLICT` clause;
  - **not found:** a branch on `gorm.ErrRecordNotFound` keeps its meaning through `sql.ErrNoRows`;
  - **transactions:** `Transaction` inside a caller's transaction opened a savepoint, so a failed inner block
    rolled back only itself. Keep that;
  - **SQLite:** keep every statement's SQLite form, and its timestamp text (`TestSQLiteTimestampsGolden`).
    Bind a time as `time.Time` or `*time.Time`, and run the statement on an executor the core received:
    every one passes through a wrapper that formats those two types on SQLite, and only those (a
    `sql.NullTime` would reach the driver unformatted), while PostgreSQL gets the time value its
    `timestamptz` needs.
- **Count and explain.** Compare the statements each call sends before and after (pgx's `QueryTracer` counts
  both), and `EXPLAIN` any statement on the claim, lease or finalize path.

## The schema in SQL files

The runtime's tables are defined by numbered SQL files embedded in the module, one directory per dialect:

```text
internal/core/migrations/
├── postgres/0001_baseline.sql
└── sqlite/0001_baseline.sql
```

`0001_baseline.sql` creates the fifteen tables exactly as `AutoMigrate` did in every earlier release: the
same columns in the same order, with the same types, defaults, nullability and primary keys.
`TestBaselineMatchesAutoMigrate` and its PostgreSQL mirror build one database each way and require their
catalogs to be equal, down to the table text SQLite stores.

**The rules for a schema file:**

- **Numbered, with no gaps.** `NNNN_slug.sql`: four digits counting up from `0001`, and a lower-case slug.
  A misnamed or out-of-sequence file fails every `Migrate`.
- **One change on both dialects.** Both directories hold the same file names, so a version means the same
  change on PostgreSQL and on SQLite (`TestMigrationTreesMatchAcrossDialects`).
- **Forward-only, and never edited once released.** There are no down files. A correction is a new file.
  Every change stays additive ([Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database)),
  so a database migrated for a release keeps working with the previous release's binaries.
- **Plain statements.** The core splits a file at each semicolon outside a string, a quoted identifier, a
  comment or a dollar-quoted body, and runs one statement per call, so any executor can apply it. Comments go
  between statements: SQLite stores a table's `CREATE TABLE` text as written, comments included.
- **No indexes and no storage parameters** (below).

**The version table.** `Migrate` records each file it applies in `job_schema_migrations`:

| Column | Holds |
|---|---|
| `version` | the file's number; the primary key |
| `name` | the file's name, such as `0001_baseline.sql` |
| `checksum` | the SHA-256 of the file's bytes in lowercase hex, which is what `sha256sum` prints for the file |
| `applied_at` | when it was applied, in UTC |

Each file runs in its own transaction, together with its row, so a failure leaves nothing behind and a
retry starts that file over. On a fresh database the first file's transaction also creates the table, so a
database has either the files' tables and the record of them, or neither. Before it applies anything,
`Migrate` compares the checksum of each recorded file it carries with its own copy. If one differs, the
file was edited after it was applied, and `Migrate` fails without changing the database, naming the file
and both checksums. A recorded version it doesn't carry is accepted: a later release migrated the
database, its schema only adds to this release's, and an older binary that runs `Migrate` at start during
a rolling deploy must keep starting.

**What stays declarative.** Indexes stay in `IndexSet` and storage parameters in `StorageParameterSet`,
applied after the files as before. The index step compares each definition with the catalog, reports or
repairs drift, and can build with `CREATE INDEX CONCURRENTLY`, which can't run inside a transaction; a copy
of an index in a schema file would be a second definition to drift from the first. Storage parameters are
set only when they differ, so a `Migrate` doesn't queue behind autovacuum, and they land after the tables
exist and before they hold rows.

**What `Migrate` runs, in order,** on one connection, which holds the migration lock on PostgreSQL:

1. **The schema files.** A fresh database, one with neither `job_schema_migrations` nor any of the fifteen
   tables (tables of your own don't count), gets every file. A versioned one gets the checksum check, then
   the files it hasn't recorded.
2. **The column check.** A table that lacks a column its row struct declares goes through `AutoMigrate`, as
   before. On a database the files built, it finds nothing and sends no DDL.
3. **The storage parameters.**
4. **The indexes.**

**A database an earlier release installed** has the tables but no `job_schema_migrations`. `Migrate`
applies no file to it, and upgrades it in step 2, exactly as earlier releases did. It stays without a
version table.

## Where this is going

When every path runs on the executor, one minor release changes the public API in a single step:

- every function, config field and interface method that takes a `*gorm.DB` takes a `flywheel.Executor`
  instead, so `flywheel.RetryJob(ctx, db, id)` keeps its name and its godoc, with `db` an executor;
- a component that opens transactions of its own (a runner, a scheduler, a node, the database limiter) needs
  an executor that can begin one, a pool rather than a transaction, and says so when it is built;
- `InsertOpts.Tx`, `BatchOpts.Tx`, `RunSeed.Tx`, `Client.WriteDB()` and `Models()` go: `Exec` and
  [a wrapped GORM handle](#using-a-gorm-handle) cover the first four, and host schema tools read SQL migration
  files;
- GORM leaves the module's dependencies.

That release is breaking, and comes with a migration guide.
