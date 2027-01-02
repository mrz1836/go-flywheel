<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Database layers

go-flywheel runs every statement on the executor its caller passes: a small interface over a pgx pool or
transaction, a `database/sql` pool or transaction, the one under an ORM included, or an adapter of your own
([The executor](#the-executor)). Every statement is plain SQL, written by hand
([How the core writes SQL](#how-the-core-writes-sql)), and SQLite is a first-class dialect throughout.

- **Your transaction.** An insert, a batch, a seeded run and every control join your transaction when you hand
  them one, so a service enqueues atomically with its own writes
  ([Enqueueing in your transaction](#enqueueing-in-your-transaction)).
- **The core's own.** Where a call needs a transaction, the core begins one on the pool you passed, or opens a
  savepoint in your transaction ([Pools and transactions](#pools-and-transactions)).
- **What each call sends.** The "What … runs" sections list the statements of each part of the runtime: read them
  to size a pool, review a query, or explain a trace.
- **The schema.** Numbered SQL files, applied by `Migrate` or by your own migration tool
  ([The schema in SQL files](#the-schema-in-sql-files)).

## Contents

- [Enqueueing in your transaction](#enqueueing-in-your-transaction)
- [The executor](#the-executor)
- [Pools and transactions](#pools-and-transactions)
- [Examples](#examples)
- [What the insert runs](#what-the-insert-runs)
- [What a runner runs](#what-a-runner-runs)
- [What the sweep and the limits run](#what-the-sweep-and-the-limits-run)
- [What the scheduler runs](#what-the-scheduler-runs)
- [What the election runs](#what-the-election-runs)
- [What maintenance runs](#what-maintenance-runs)
- [What the job reads run](#what-the-job-reads-run)
- [What the run and stats reads run](#what-the-run-and-stats-reads-run)
- [What the controls run](#what-the-controls-run)
- [What the wake-ups run](#what-the-wake-ups-run)
- [How the core writes SQL](#how-the-core-writes-sql)
- [Dialect rules](#dialect-rules)
- [Soft delete](#soft-delete)
- [Time](#time)
- [Errors and supported drivers](#errors-and-supported-drivers)
- [Using an ORM](#using-an-orm)
- [Writing an adapter](#writing-an-adapter)
- [Changing the core's SQL](#changing-the-cores-sql)
- [The schema in SQL files](#the-schema-in-sql-files)
- [A database without a version table](#a-database-without-a-version-table)
- [Comparing a database with the schema files](#comparing-a-database-with-the-schema-files)
- [How the schema ships](#how-the-schema-ships)

## Enqueueing in your transaction

The job is written by your transaction, so no runner can see it until you commit, and a rollback leaves no trace of
it:

```mermaid
sequenceDiagram
    participant App as Your code
    participant DB as Database
    participant R as Runner
    App->>DB: BEGIN
    App->>DB: INSERT your order
    App->>DB: flywheel.Insert, on the same transaction
    R->>DB: anything to claim?
    DB-->>R: nothing yet
    App->>DB: COMMIT
    R->>DB: anything to claim?
    DB-->>R: the job
```

That is PostgreSQL. On SQLite the first claim gets no answer until your transaction ends, since both need [the file's
write lock](#writers-on-sqlite).

**Begin it on the executor you already have.** This works on PostgreSQL and on SQLite, where it is the way to begin one:

<!-- snippet:begin -->
```go
tx, err := db.(flywheel.Beginner).Begin(ctx) // db is pgxexec.Wrap(pool), or flywheel.WrapSQL(sqlDB)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback(ctx) }() // does nothing once the commit has landed
if _, err := tx.Exec(ctx, "INSERT INTO recipients (email) VALUES ($1)", "a@example.com"); err != nil {
    return err
}
if _, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"}, flywheel.InsertOpts{Exec: tx}); err != nil {
    return err
}
return tx.Commit(ctx) // the job exists if and only if this commits
```

A transaction that something else began, your code or an ORM, is wrapped, and goes in the same places:

| Your transaction | Single insert | Bulk (`InsertMany`) | Batch (`InsertBatch`) | Seeded run (`SeedRun`) | Adapter |
|---|---|---|---|---|---|
| `pgx.Tx`, `*pgx.Conn`, `*pgxpool.Pool` | `InsertOpts.Exec` | `BatchOpts.Exec` | `BatchSpec.Exec` | its `db` argument | `pgxexec.Wrap(tx)` |
| `*sql.Tx`, `*sql.DB`, `*sql.Conn` | `InsertOpts.Exec` | `BatchOpts.Exec` | `BatchSpec.Exec` | its `db` argument | `flywheel.WrapSQL(tx)`; a `*sql.Tx` or a `*sql.Conn` of SQLite needs `flywheel.WithDialect(flywheel.DialectSQLite)` beside it |

Without that, `WrapSQL` takes the transaction for PostgreSQL, and SQLite refuses the insert with `no such function: now`.

An ORM over `database/sql` has a `*sql.Tx` under its own transaction type: take that and wrap it with
`WrapSQL` ([Using an ORM](#using-an-orm)).

`SeedRun`'s `db` argument is the only way to say where a seed writes, and it is required: when `db` can begin
a transaction (a pool), the run and its finish entry are written in a transaction of their own; when `db` is
your transaction, they are two statements on it.

In a batch, where the rows go is chosen once, by `BatchOpts` or `BatchSpec`: an item whose own `InsertOpts.Exec` is set is
refused with a `*ValidationError` rather than written outside your transaction.

A test can prove that your code enqueues on its transaction: [look for the job through the transaction, and through the
pool](guides/testing.md#in-a-transaction).

## The executor

Every call that reaches the database takes a `flywheel.Executor`: as its `db` argument, a config's `DB` field,
or an `Exec` option. It is three calls:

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
on its own. Over a `*sql.DB` or a `*pgxpool.Pool` they are also `ConnPinner`s, which lend `Migrate` one
connection to hold its lock on ([Writing an adapter](#writing-an-adapter)). What each write opens, by what it
is handed (its `Exec` option, or `SeedRun`'s `db`):

| Handed | Single insert | `InsertMany` | `InsertBatch` | `SeedRun` |
|---|---|---|---|---|
| Your transaction | nothing: one statement on it | nothing: every chunk on it | one savepoint for the batch | nothing: the run and its finish entry on it |
| A pool that is a `Beginner` | nothing: one statement | one transaction per chunk, committed before the next | one transaction for the batch | one transaction for the run and its finish entry |
| Any other executor | nothing: one statement | nothing: each chunk directly | one savepoint, so it must be in a transaction | nothing: two statements directly |
| No `Exec`: the client's executor | nothing: one statement on it | on a pool, one transaction per chunk; on a transaction, one savepoint per chunk | on a pool, one transaction; on a transaction, one savepoint | not an option: `db` is required |

One thing adds to that. An insert whose `UniqueActiveKey` is held by a job past its
[expiry](guides/expiring-jobs.md#unique-keys) ends that job first, in a transaction on a pool, and in a savepoint on yours.
An executor that is neither, such as a wrapper of a pool that leaves `Begin` out, can't do that on PostgreSQL: the key then
counts as held until the scheduler has ended the job.

Whichever row of that table applies, a chunk lands whole or not at all: in a transaction or savepoint of its
own, on yours, or, with nothing opened, because a chunk is one statement. On your transaction your commit is
the only durability boundary for all of it; on a pool a mid-batch failure leaves the chunks before it
committed, and the error names the failing chunk. Roll your transaction back after an `InsertMany` or
`SeedRun` that failed on it: on PostgreSQL the failed statement has aborted it already. Two leave it usable: an
`InsertMany` written through savepoints, on a client built on your transaction, and an `InsertBatch`, always.

**Transactions the core opens.** A call that needs a transaction of its own (a chunk, a control, a fire's
history, a retention batch, a schema file) opens it on the executor it was handed:

- **On a pool** (a `Beginner`), it begins a transaction through the executor's `Begin`, and commits it when
  the call succeeds. On SQLite, that transaction takes the write lock as it begins
  ([Writers on SQLite](#writers-on-sqlite)).
- **On your transaction**, it opens a savepoint inside it, `flywheel_sp_1` (and `flywheel_sp_2` for one inside
  that, and so on), released when the call succeeds, rolled back to and released when it fails. A failure
  rolls back only that call and leaves your transaction usable on PostgreSQL: a control a unique index
  refuses, for one, returns its error and your other writes still commit.

Either way the rollback runs without the call's cancellation, so a call cancelled part-way still ends what it
opened.

**Components that open transactions of their own need a pool.** A runner's claim and finalize, a
scheduler's fires and sweeps, and a pass over the limits must commit when they finish, for other processes to see
them; built on a transaction, they would commit only when it did. So `NewRunner`, `NewScheduler`,
`NewNode` (through its runners and its scheduler) and
`NewSQLiteDriver` refuse an executor on a transaction with a `*ValidationError` naming `DB`, and a
runner and a scheduler also refuse a PostgreSQL driver built on one, naming `Driver`. `NewClient` takes either:
a client built on your transaction enqueues on it.

### Writers on SQLite

A SQLite file has one writer at a time. `WrapSQL` over a SQLite `*sql.DB` is built around that, whatever the DSN
says:

- **A transaction takes the write lock as it begins,** with `BEGIN IMMEDIATE`, even one that only reads. A
  transaction that reads first and asks for the lock later is refused when another writer got in between, however
  long the busy timeout is.
- **Writers take turns,** in the order they come. A transaction has its turn until it ends, an `Exec` until it
  returns, and a `Query` or `QueryRow` that begins with `INSERT`, `UPDATE`, `DELETE` or `REPLACE` until its rows are
  closed or its row is scanned. Every `WrapSQL` over one `*sql.DB` shares the turns. **Send your own writes through the
  executor too,** a worker's above all: one sent on the `*sql.DB` itself takes no turn.
- **A write gives up on a transaction that stays open.** It waits as long as the writers before it keep finishing.
  When one of them keeps a transaction, or the rows of a write, open for five seconds while it waits, it fails with
  `database is locked (5) (SQLITE_BUSY)` and says what it waited for. It fails the same way when no connection of the
  pool is free for five seconds.
- **Writers in line share the waits that were in vain.** The one whose turn it is may wait for the file until its busy
  timeout runs out, or for a connection until its five seconds do, and fail. The writers that were in line all that time
  waited as long for the same thing. One such wait may be bad luck, and they stay in line. With the second in a row they
  fail too, so a write hears of a file that nobody releases within three busy timeouts, however many wait before it.
  [The runbook](RUNBOOK.md#symptom-database-is-locked) says what each of these errors means, and what to do.
- **Any other read takes no turn.** It runs beside an open transaction, and sees what was committed before it. It
  needs a connection all the same, and waits for one until its context ends.

**While your transaction is open, run every statement on it,** the runtime's calls too, as
[above](#enqueueing-in-your-transaction). A statement sent on the pool instead doesn't see what the transaction has written. A write also gets in the way of the
transaction, and how depends on what began it:

| Your transaction | The write on the pool |
|---|---|
| begun with `Begin` | fails after five seconds |
| begun with `sqlDB.BeginTx`, and holding the write lock | waits out its connection's busy timeout, then fails |
| begun with `sqlDB.BeginTx`, and it has only read | succeeds, and the transaction's own next write fails with `database is locked (517)` |

On a pool of one connection, the transaction has the only one. A write on the pool then fails after five seconds, and a
read waits until its context ends.

How a transaction ends:

- **With the context you passed to `Begin`.** When that context ends first, the transaction is rolled back, so one that
  is forgotten doesn't hold the file for ever. `Commit` ends the transaction whatever it returns: when it fails, or the
  context you passed to `Commit` has ended, everything is rolled back.
- **At an error SQLite may have ended it for.** SQLite rolls a transaction back by itself when a statement is
  interrupted, the disk is full, or a read or write of the file fails, and the next statement would then commit on its
  own. After such an error, or a context that ended during a statement, the transaction takes no more statements, and
  `Commit` returns that error and rolls back. The errors are known by their `Code()` method. `mattn/go-sqlite3` has a
  field instead, so with that driver only an ended context stops the transaction: roll back after any error.
- **When your own SQL asks for it,** with `RAISE(ROLLBACK)` in a trigger or `INSERT OR ROLLBACK`. The error of that
  statement doesn't say that the transaction is gone, and any statement after it commits on its own. So roll back after
  any error here too. `Commit` or `Rollback` then returns an error that says `no transaction is active`.

**What has no part in the turns:** another process, another `*sql.DB` on the same file, a write sent on the `*sql.DB`
itself, with `sqlDB.ExecContext` or in a transaction from `sqlDB.BeginTx`, your ORM's included, a write that begins
with `WITH`, and `Migrate`. The file's own lock keeps them apart, and each waits for it up to its connection's busy
timeout. That lock has no queue: a connection that finds it taken sleeps and tries again. So the more writers go around
the turns, the longer each waits, and the slower all of them get, the runtime's included.

- **Over a `*sql.Conn`,** all of this holds for the writers of that one executor: they take turns of their own, so a
  write from one goroutine never lands in a transaction another has open there. The same goes for a single goroutine.
  While a transaction from the executor's `Begin` is open, or the rows of an `UPDATE … RETURNING` or another write it
  sent, a write on the executor waits five seconds and fails. Run it on the transaction, or close the rows first. Wrap a
  connection once, since two executors over it don't know of each other. Pass `WithDialect(DialectSQLite)`: without
  it, `WrapSQL` takes the connection for PostgreSQL, and `Begin` takes no lock. The end of a transaction leaves your
  connection open, and `Close` on the connection waits for that end.
- **A transaction begun with `sqlDB.BeginTx`** begins as your DSN says. Put `_txlock=immediate` in the DSN if it reads
  before it writes.
- **To read several things as they were at one moment** without holding up the writers, use `sqlDB.BeginTx` with
  `&sql.TxOptions{ReadOnly: true}`. `mattn/go-sqlite3` ignores that option and needs a DSN without `_txlock=immediate`.
- **A database in memory needs a pool of one connection,** `sqlDB.SetMaxOpenConns(1)`: each connection to `:memory:`
  opens a database of its own, and two connections to a shared cache get in each other's way in ways a busy timeout
  doesn't cover. `NewSQLiteDriver` refuses a larger pool.

## Examples

A pool, wrapped once at start, goes to everything that doesn't join your transaction:

<!-- snippet:pool -->
```go
pool, err := pgxpool.New(ctx, dsn)
if err != nil {
    return err
}
db := pgxexec.Wrap(pool) // a Beginner and a ConnPinner; or flywheel.WrapSQL(sqlDB) for a *sql.DB
if err := flywheel.Migrate(ctx, db); err != nil {
    return err
}
client := flywheel.NewClient(db)
// db is also RunnerConfig.DB, SchedulerConfig.DB, the driver's, and the db of every read and control.
```

pgx:

<!-- snippet:pgx-tx -->
```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback(ctx) }() // does nothing once the commit has landed
// ... your own writes on tx ...
if _, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"},
    flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)}); err != nil {
    return err
}
return tx.Commit(ctx) // the job exists if and only if this commits
```

`database/sql`, for a transaction your code or your ORM already has. On SQLite, begin one with the executor where you
can ([Writers on SQLite](#writers-on-sqlite)):

<!-- snippet:sql-tx -->
```go
tx, err := sqlDB.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback() }()
// A *sql.Tx can't name its driver: WithDialect says which it is, and only SQLite needs it.
ex := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))
if _, err := flywheel.Insert(ctx, client, SendEmail{To: "a@example.com"}, flywheel.InsertOpts{Exec: ex}); err != nil {
    return err
}
return tx.Commit()
```

A batch and a seeded run take the same executor:

<!-- snippet:batch-tx -->
```go
ex := pgxexec.Wrap(tx) // or a *sql.Tx, wrapped as above
res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: ex})
if err != nil {
    return err
}
runID, err := flywheel.SeedRun(ctx, ex, flywheel.RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "import"})
```

A control joins your transaction the same way, as a savepoint in it
([Pools and transactions](#pools-and-transactions)):

```go
err := flywheel.CancelJob(ctx, pgxexec.Wrap(tx), jobID)
```

On SQLite, `WrapSQL` needs to be told the dialect for a `*sql.Tx` or `*sql.Conn`, which cannot report their
driver: `flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))`, or
`flywheel.WithDialect(flywheel.DialectSQLite)`. A `*sql.DB` is detected from its driver, once, when it is
wrapped.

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
separate read that runs only after a collision. For a `UniqueKey`, a failure there still returns the collision, with an
empty `ExistingID`; for a `UniqueActiveKey` it is the insert's error ([below](#a-unique-active-key-that-is-held)). The
lookup is unscoped: `DeleteJob` clears the keys of the job it deletes, but a job you soft-deleted with an `UPDATE` of your
own still holds its key.

A chunk of `InsertMany` is the same statement with one `VALUES` tuple per row:

```sql
INSERT INTO jobs (...) VALUES (...), (...), ... ON CONFLICT DO NOTHING RETURNING id
```

The ids it returns are the rows that landed. A row that collides — with an existing job, or with a row
earlier in the same statement — is skipped and returns nothing, so a chunk costs one statement. When a row with a
`UniqueKey` was skipped, and `BatchOpts.SkipDuplicates` is not set, one read names the holders. When a row with an active key
was skipped, there is the read below, which names its holder too. Each row binds 20 values. When one of them has an
[expiry](guides/expiring-jobs.md), each binds 22 on PostgreSQL and 21 on SQLite, and two more when one of them has a
`Limit`, inside the 24 the chunk maxima (2,730 and 1,365 rows) are sized for.

<a name="a-unique-active-key-that-is-held"></a>**A `UniqueActiveKey` that is held is looked up,** for a chunk as for a single
insert, since a job past its expiry holds nothing:

1. The read asks who holds the key, and whether that job still waits past its expiry. `jobs_active_key` serves it. For a
   row with a `UniqueKey` it asks who holds that as well: nothing is ended for a row that can't land. A holder that may still
   run is named by it, so a single insert that is refused costs two statements, the insert and this read. When the read fails,
   a single insert or an `InsertBatch` fails with it. An `InsertMany`, whose other rows have landed, counts the row as skipped.
2. When the holder has expired, it is ended as [an expiry pass](#what-the-sweep-and-the-limits-run) ends it, and the insert is
   sent once more. A single insert does so up to four times, since another job may take the key in between. In a chunk, several
   rows may want the key. The first of them is sent. If its own expiry has passed too, it is ended in its turn and the next one
   is sent, until one has the key that can still start. A row that lands at once costs none of this.
3. A single insert is also sent once more when nobody holds the key any more. In a chunk that row is skipped, with no holder
   to name: another transaction may have the key already, and waiting for it could deadlock.

**On PostgreSQL a call writes its rows in the order of their keys,** whatever order the items came in: first the items
without a key, then those that have only a `UniqueActiveKey`, by it, and then the rest, by their `UniqueKey`. A transaction
holds each key it inserts until it ends. Two that insert the same keys in different orders each wait for a key of the
other's, and PostgreSQL ends one of them for the deadlock, after a second. In one order, calls that share keys take turns.

- **The first of the items that share a key still lands.** Such items stay together, in the order they came.
- **Chunks are counted in the order of writing.** When a call with keys fails part-way on a pool, `BatchResult.IDs` says which
  items landed. The number of the chunk in the error doesn't.
- **Some inserts take keys in an order of their own,** and can still deadlock, with each other or with an `InsertMany`:
  several inserts in one transaction of yours; an `InsertBatch` with a `UniqueKey` for the batch, which is written before its
  items; the follow-ups of a finalize, which are written in the worker's order; and a replay, which takes active keys back.
  So can calls with items that have a key of each kind, since no one order suits both kinds in every case. That is rare when
  the calls insert the same items. And so can transactions of yours that make several inserts, when those end expired jobs for
  their active keys: each keeps the rows of the jobs it ended, and of their parents, until it ends.
- **Then a chunk on a pool is written again,** up to three times, also after a serialization failure, before the call fails. In
  your transaction the call fails at once, with SQLSTATE 40P01 for a deadlock: roll your transaction back, and run it again.

`InsertBatch` runs, in its one transaction or savepoint, the insert of the batch's own row, which lands finished, and then
the chunks of its items, at the default chunk size. With `BEGIN` and `COMMIT` that is 13 statements for 10,000 items on
PostgreSQL, and 23 on SQLite.

- **The inserts are the check for a held key.** When one row doesn't land, everything is rolled back, and one read per chunk
  of keys names the holders, after the one in the transaction that looks up an active key. When nobody holds that one any more
  by then, the batch is inserted again, up to four times, as a single insert is. A key that another transaction is inserting
  makes the batch wait for that transaction, as any insert would.
- **On PostgreSQL the items are written in the order of their keys,** as those of an `InsertMany` are, after the batch's own
  row. A batch that still deadlocks is inserted again, up to three times, before the call fails. In your transaction that helps
  only when the transaction held none of the keys before.

On PostgreSQL a row's `created_at`, `updated_at` and `scheduled_at` are each written
`COALESCE($n::timestamptz, now())`, and bound `NULL` unless the context carries a clock or
`InsertOpts.ScheduleAt` gives the due time ([Time](#time)): the row is stamped with the `now()` of the
transaction the statement runs in, your transaction's when you pass one.

An insert in which no row has an expiry leaves the column `expires_at` out, and costs nothing for it. In any other the expiry
is two values on PostgreSQL, of which one is bound at most: a time, or the microseconds of an `ExpiresIn` without a due time.
The second counts from the statement, not from the transaction. Otherwise a job inserted late in a long transaction
could have expired before anybody saw it:

```sql
COALESCE($21::timestamptz, statement_timestamp() + $22::bigint * interval '1 microsecond')
```

On SQLite, and for an `ExpiresIn` after a `ScheduleAt`, Go works the time out.

`SeedRun` reads its job's kind and queue (and, on PostgreSQL with no `StartedAt` and no clock on the
context, the database's `now()` for the run's start), then runs two statements: a plain `INSERT INTO job_runs`, and,
for a finished run, the `job_run_finishes` entry a finalize writes. The run's insert has no conflict clause,
so a duplicate `(job_id, attempt)` is a real error, mapped to `ErrRunAlreadyRecorded`; on PostgreSQL it
aborts your transaction like any failed statement.

These statements are plain SQL on whatever connection or transaction they are handed.

## What a runner runs

Each job a runner executes meets the same statements, all plain SQL on the runner's executor
(`RunnerConfig.DB`, and the one its driver was built on), a pool; each transaction below is one the core
begins on it:

| Step | Statement | PostgreSQL | SQLite |
|---|---|---|---|
| Claim | a `WITH … FOR NO KEY UPDATE SKIP LOCKED` CTE and `UPDATE … RETURNING` on PostgreSQL; a `SELECT` then an `UPDATE` of the selected ids in one transaction on SQLite | 1 | 4 (`BEGIN`, `SELECT`, `UPDATE`, `COMMIT`) |
| The kind's own list, for a kind that declares one, at the first attempt of a job whose insert didn't know it | `UPDATE jobs SET on_end` under the claim's token. The claim says whether the job lacks it | 1 | 1 |
| Run stub | `INSERT INTO job_runs … SELECT … FROM jobs WHERE id = …` of the attempt's eleven columns, under the claim's token, so a job purged or taken since its claim gets no run and no worker; `FOR SHARE` on PostgreSQL | 1 | 1 |
| Lease renewal, each heartbeat | `UPDATE jobs SET leased_until, updated_at` under the fence; on SQLite in a transaction, whose `BEGIN` waits for the file before the new expiry is computed | 1 | 3 (`BEGIN`, `UPDATE`, `COMMIT`) |
| Progress, when it changed | `UPDATE job_runs SET progress, progress_at` by id | 1 | 1 |
| Finalize | in one transaction: the stub's start, the job's state under the fence, the run row and its finish entry | 5 | 6 |
| … of an attempt that a shutdown interrupted at its work | in the same transaction, first: the count of the job's earlier interruptions, from its own runs by `job_runs_job_attempt`. None for an attempt whose worker never started, or with `DriverOpts.MaxInterruptions` negative | +1 | +1 |
| … with follow-ups | in the same transaction: one `INSERT … ON CONFLICT DO NOTHING RETURNING id` per chunk of `DriverOpts.FollowUpChunkSize` | +1 per chunk | +1 per chunk |
| … of a job that something follows, or of a child | in the same transaction: [what the end of a job adds](#what-the-end-of-a-job-adds) | | |
| `CompleteTx`, on the worker's transaction | in a savepoint: the job's state under the fence, the run row and its finish entry, with the follow-ups and what runs next as a finalize's | 4 (`SAVEPOINT`, `UPDATE`, `WITH`, `RELEASE`) | 5 (`SAVEPOINT`, `UPDATE`, `UPDATE`, `INSERT`, `RELEASE`) |
| … the runner's confirmation, after the worker's `CompleteTx` | `SELECT outcome, superseded FROM job_runs` by id, in place of the finalize when the worker's commit landed, and on a renewal that finds the claim gone | 1 | 1 |
| State read after a lost claim, with `CooperativeCancel` | `SELECT state FROM jobs` by id, deleted or not | 1 | 1 |
| Captured log lines, with `CaptureLogs` | `INSERT INTO job_run_logs … SELECT … ON CONFLICT DO NOTHING` while the run's row exists, read `FOR KEY SHARE` on PostgreSQL, up to 500 lines each, each committing on its own | 1 per 500 lines | 1 per 500 lines |

The fence is `id = $1 AND state = 'running' AND lease_token = $2 AND deleted_at IS NULL`: the renewal and the
finalize touch a job only while it is running under the attempt's own claim ([the contract](CONTRACT.md)). The statements
write its state as `state || '' = 'running'`, which no index can serve, so that PostgreSQL always finds the job by its primary
key. With statistics from before the jobs started, it read every running job through an index on `state` instead. A
finalize whose claim was lost reads the job's state once more, and writes no follow-up and enqueues nothing. On SQLite it may
send the `UPDATE` of the state twice first ([below](#what-the-end-of-a-job-adds)).

On PostgreSQL the claim compares due times with the database's `now()` and leases from it, and the stub, the renewal and the
fenced finalize, when the runner makes them, stamp it too and return what they stored (`RETURNING`), so the counts are the
same whoever's clock decides. `RunUntilIdle` counts the pending jobs after each claim that comes back empty, makes [an expiry
pass](#what-the-sweep-and-the-limits-run) when there are any, and every `RunnerConfig.QueueStateRefresh` a runner reads its
queues' pauses and caps from `job_queues`, one statement each. `TestHotPathStatementCounts` and
`TestSweepAndChildrenStatementCounts` pin these counts on both dialects, and `TestCompleteTxStatementCounts` pins
`CompleteTx`'s and the confirmation.

### What a claim reads

The claim of one queue walks `jobs_ready` in `priority, scheduled_at` order, locks the first rows it may have, and stops at its
batch. That a job hasn't [expired](guides/expiring-jobs.md) is a filter on the rows it visits:

```sql
AND CASE WHEN expires_at <= now() THEN 1 ELSE 0 END <> 1
```

- **It is a `CASE` so that PostgreSQL has no statistics to judge it by.** Written as
  `expires_at IS NULL OR expires_at > now()`, it is judged by the expiries that the last `ANALYZE` saw. When most jobs have
  one, all of those have passed a while later. So PostgreSQL expects no waiting job to meet the condition, and sorts the
  whole backlog for each claim instead of walking the index. `TestClaimPlanWithExpiryPostgres` holds the plan.
- **No index leaves expired jobs out,** so a claim reads past those at the front of its queue until the expiry pass has ended
  them.

### What the end of a job adds

A finalize, a `CompleteTx`, a cancel, a sweep's discard and the end of an expired job all run these, in the transaction that
ends the job, for [what runs next](guides/what-runs-next.md). A job without a list and without a parent costs nothing:
whether it has a list comes back with the `UPDATE` of its state.

On SQLite, reading that back would cost a finalize about a tenth of its time. So the claim's `SELECT` says whether the job has
a list, and for one without, the finalize and `CompleteTx` send a plain `UPDATE` under the fence and `on_end IS NULL AND
on_children_end IS NULL`. That it matched says that nothing follows. When it matches nothing, the claim was lost, or
the job was given a list since, which only the repair of `Migrate`
([What `Migrate` runs](#the-schema-in-sql-files)) does to a running job. The `UPDATE` that reads it back is then sent as well,
and tells which. For a job from a `Driver` of your own, which doesn't say, that is the one that is sent.

**A job with an `OnEnd`,** the same on both databases:

| Statement | When | Count |
|---|---|---|
| the job's row, with its lists | always | 1 |
| one `INSERT` of the continuations, in a savepoint when an `InsertHook` had a hand in them, so that it can be made again without the hook | when an entry matches the end | 1 |
| an `UPDATE` that adds the list its kind declares, and the row read again | when the job lacks it, because its runner died before it could write it | 2 |

**A job that returns an `OnChildrenEnd`:**

| Statement | When | PostgreSQL | SQLite |
|---|---|---|---|
| before the fence, a probe for a live child the job already has | always | 1 | |
| a lock on all of those, in id order (`FOR NO KEY UPDATE`) | when there is one | 1 | |
| a lock on the job's own row (`FOR UPDATE`) | always | 1 | |
| after the follow-ups, the job's row with its lists, and a probe of `jobs_parent_state` for one child still live | always | 2 | 2 |
| who holds the unique keys that kept children out, and an `UPDATE` that counts the ones outside the group | when a key was held | 1 or 2 | 1 or 2 |
| the end of the group, from the count on (below) | when no child is live | 2 to 4 | 2 to 4 |

**A child:**

| Statement | When | PostgreSQL | SQLite |
|---|---|---|---|
| whether its parent has a list | always | 1 | 1 |
| the same with `FOR KEY SHARE`, which waits for a parent that is writing one | when it has none and is still live. In a transaction stricter than `READ COMMITTED` always, with `FOR SHARE` | 1 | |
| an `UPDATE` of the parent's `updated_at`, which locks its row, and a probe of `jobs_parent_state` for one child still live | when the parent has a list | 2 | 2 |
| the parent's row with the list, the count of its children by state, and the `UPDATE` that counts the group's end | for the last child | 3 | 3 |
| the parent's last run, which a batch's row doesn't have, and the `INSERT` | when an entry matches | 2 | 2 |
| a look for an attempt that may still run | then, when a child didn't succeed | 1 | 1 |

**A child locks its parent by updating it,** not with `FOR UPDATE`. A child that completes in a `REPEATABLE READ` transaction
older than a sibling's end then fails with SQLSTATE 40001, rather than reading that sibling as still running, and its retry
sees the truth. The update stamps `updated_at` as every other write does: the database's `now()` on PostgreSQL, the call's
clock on SQLite ([Time](#time)). [The locks](#the-locks-on-a-job) say what waits for what. A soft-deleted parent is locked and
read like any other.

**The probe costs the same however many children have ended,** once PostgreSQL has cleaned up after them. While an old
transaction is open anywhere in the database it can't, and each probe then reads the row behind an index entry of every child
that ended since.

### When a write has to wait

**A busy SQLite file is waited for.** The run stub, the finalize and the confirmation of a `CompleteTx` that meet a busy
file, one that another program or a transaction left open keeps locked for longer than the connection waits, are sent
again: after 50 ms, then twice as long each time, up to a second. The finalize and the confirmation go on for one
`LeaseDuration` after the first failure, also while the runner stops. A try in line can take three waits for the file:
the rest of the one it came into, and two more. So against a file that is never released, a finalize ends within a lease
and three busy timeouts of its first failure, however many wait beside it. The stub, before which nothing has run, is
not tried again later than a third of the lease after the claim, nor than a short while after the end of the run: a third
of the lease as well, and at most five seconds. The worker is never called again. When a finalize is given up, the lease
sweep recovers the job, which runs again. A renewal has its own retry ([Lease and heartbeat
sizing](TUNING.md#lease-and-heartbeat-sizing)), and `CompleteTx` returns the error to the worker, whose transaction it
is.

**A finalize that lost to another transaction is sent again.** PostgreSQL can fail one with a deadlock (SQLSTATE 40P01),
or, where `default_transaction_isolation` is stricter than `read committed`, with a serialization failure (40001). It has
then rolled back whole, so the runner sends it again as above, for one `LeaseDuration`, with waits a quarter longer or
shorter at random so that the two don't meet again. When the claim was lost meanwhile, the fence makes the next try a
superseded one. The run stub, before which nothing has run, is sent again too, until a third of the lease after the
claim. `CompleteTx` returns these errors too
([Completing a job inside your own transaction](CONTRACT.md#completing-a-job-inside-your-own-transaction)).

`CompleteTx` runs the finalize's own code on the transaction a worker hands it, so a worker's write and its
job's completion commit together; it reads no stub start, because the runner's start reading is at hand. When
its commit has landed the runner skips the finalize: one read in place of five or six statements.

## What the sweep and the limits run

The lease sweep (`Scheduler.Sweep`, through the driver's `Sweep`) reclaims the jobs whose lease expired, in
batches of `DriverOpts.SweepBatchSize`. The jobs held under a limit are let in by a pass over them, which a runner makes
before a claim. Both run plain SQL on a pool, each batch and each pass in one
transaction the core begins on it, which on SQLite holds the write lock from its `BEGIN`:

| Call | PostgreSQL | SQLite |
|---|---|---|
| A sweep batch | `BEGIN`; `WITH expired AS (SELECT … FOR NO KEY UPDATE SKIP LOCKED) UPDATE jobs … RETURNING`, which returns each expired job to available or discards it, counting its earlier crashes when `DriverOpts.MaxCrashes` is set; then, for each state it applied, one `WITH u AS (UPDATE job_runs …) INSERT INTO job_run_finishes …` for the stubs at the jobs' attempts; `COMMIT` | `BEGIN`; the expired leases' `SELECT`; with a crash budget, a grouped count of the jobs' earlier crashes; one `UPDATE jobs` for each state it applied; the stubs' `SELECT`, one `UPDATE job_runs` for each state, and their finish entries' `INSERT`; `COMMIT` |
| … that discards a job | [what the end of a job adds](#what-the-end-of-a-job-adds), the reads once for up to 100 jobs with a list, the parents' first look once for the batch | the same |
| An expiry pass with nothing to end | one `SELECT 1 … ORDER BY expires_at LIMIT 1` on `jobs_expiry`, outside a transaction | the same, so it waits for no writer |
| An expiry batch, after that | `BEGIN`; `WITH due AS (SELECT … ORDER BY expires_at LIMIT … FOR NO KEY UPDATE SKIP LOCKED) UPDATE jobs … RETURNING`; what the end of a job adds, as above; `COMMIT` | `BEGIN`; the batch's `SELECT`; one `UPDATE jobs` of its ids; what the end of a job adds; `COMMIT` |
| A pass over the held jobs, when a job's hold is up or a key is to be looked at | `BEGIN`; the jobs whose time has come, in order of `hold_until`, `FOR NO KEY UPDATE SKIP LOCKED`; the `DELETE` of `job_key_nudges`; the keys of `job_keys` whose `wake_at` has come; the lock on each key's row, in one `INSERT … ON CONFLICT DO UPDATE`; for each key its rule, its jobs in use and its first held jobs; the `UPDATE`s of the jobs let in and of the keys; `COMMIT` | `BEGIN`; the queues with held jobs, and the due jobs of each; the same `DELETE` and keys; each key's rule and jobs in use, and a read of its held jobs for each of their queues when it has room; one `UPDATE jobs` for each start, and one for the jobs that wait on; the keys' `INSERT … ON CONFLICT DO UPDATE`; `COMMIT` |
| The end of a job that had a place under a cap, after its own commit | `BEGIN`; the lock on its key, the key's rule and jobs, and the `UPDATE`s, as above; `COMMIT` | `BEGIN`; the key's rule and jobs, its held jobs, and the `UPDATE`, as above; `COMMIT` |

A sweep or an expiry batch that deadlocks or fails to serialize runs again, at most three times.

**The expiry pass** (`ExpireJobs`, a `Scheduler`'s, or that of a `RunUntilIdle`) runs on the executor it is given, not through
the driver, in batches of 1,000 jobs, the ones that expired first ahead. After a full batch it looks for another. It takes the
waiting states alone, on any queue. A job that a claim or a control holds is passed over, and one that changed since the
statement began is looked at again. It stamps `finalized_at` and `updated_at` with the start of its statement, and writes no
run and no entry in the control history.

- **`jobs_expiry` serves it:** the waiting jobs that have an expiry, by that. A job without one is never in it. One that has
  one leaves the index when it is claimed, and comes back with its next retry.
- **SQLite has to be told that few jobs are past their expiry,** `likelihood(expires_at <= $1, 0.000001)`. It has no statistics
  unless somebody runs `ANALYZE`, and would read every waiting job through `jobs_state` instead.

A sweep that finds nothing expired, the one a scheduler pays on every interval, is `BEGIN`, one statement and
`COMMIT`. Every statement the sweep runs on `jobs` leaves soft-deleted jobs out, and stamps `updated_at` and a
discard's `finalized_at` with the sweep's own instant; the crashed stubs record that instant, in UTC, as their
finish. On PostgreSQL, when the `Scheduler` sweeps, that instant is the database's `now()` and the cutoff is
`now()` less the reclaim grace. The read of a key's rule also selects the time that its rate counts from, at no
extra statement. `TestSweepAndChildrenStatementCounts` pins these statements on both dialects.

## What the scheduler runs

A `Scheduler`'s periodics, the schedule controls, the kind catalog and a `Node`'s row in the node registry run
plain SQL on the executor they were given: `SchedulerConfig.DB` for the scheduler, the `db` passed to each
call, and a node's first runner's `RunnerConfig.DB` for its row. Each schedule control and each fire's history
is one transaction the core begins on the executor, or a savepoint in yours when a control is handed your
transaction:

| Call | PostgreSQL | SQLite |
|---|---|---|
| `Scheduler.Tick` | the `SELECT` of the definitions that are active, not paused and due, in the order they were due, then by slug; for each, one job `INSERT … ON CONFLICT DO NOTHING` per bucket its catch-up policy keeps, through the scheduler's `Client` (with `OverlapSkip` none after the first that lands and hasn't expired by then, and the row also carries the schedule's `unique_active_key`, so a live fire refuses it in the same statement, and one read asks whether that fire [has expired](#what-the-insert-runs), which is then ended, and the bucket inserted); when at least one landed, `BEGIN`, the definition's `SELECT … FOR UPDATE`, one `UPDATE` of its next fire, `last_enqueued_at` and history, `COMMIT`; when every bucket collided or was skipped, one `UPDATE` of the next fire; when an `INSERT` fails after others landed, the same transaction without the next fire, which the next tick takes up. The next fire is written only while the definition's cron and interval are the ones the first `SELECT` read: the transaction compares them with the row it locked, and the lone `UPDATE` in its `WHERE` | the same, without `FOR UPDATE` |
| `UpsertPeriodic`, and a `Scheduler`'s start-up apply | the definition's `SELECT` by slug, then an `INSERT … ON CONFLICT DO NOTHING` for a new slug or an `UPDATE` by id, whose `WHERE` checks that the cron and interval are still the ones read; when another writer got in between, so that either changed no row, it starts again from the `SELECT`, up to 100 times | the same |
| `Scheduler.ReplacePeriodics` | `BEGIN`; for each definition it declares or switches off, in slug order, its `SELECT … FOR UPDATE`, then an upsert's `INSERT` or `UPDATE` as above, or for one to switch off that is still on, its `UPDATE`; for each it switched on or off, the control history's `INSERT`; `COMMIT` | the same, without `FOR UPDATE` |
| `Scheduler.ReconcilePeriodics` | one `SELECT slug … WHERE slug IN (…)` of the declared slugs; one `INSERT … ON CONFLICT DO NOTHING` for each missing one | the same |
| `PausePeriodic`, `ResumePeriodic`, `SetPeriodicActive`, `DeletePeriodic` | `BEGIN`; the definition's `SELECT … FOR UPDATE`; its `UPDATE`, or its `DELETE`; the control history's `INSERT`; `COMMIT`. A pause of a paused definition, or a resume of one that isn't, stops after the `SELECT`, and setting the active flag it already has records no entry | the same, without `FOR UPDATE` |
| `TriggerPeriodic` | the same, on the client's executor, with the job's `INSERT` before the definition's `UPDATE`. With `OverlapSkip`, an insert a live fire refuses is followed by one `SELECT` of the job holding the key, its id and whether it has expired, on the same transaction, which then rolls back | the same, without `FOR UPDATE` |
| `SkipMissedFires` | `BEGIN`; the definition's `SELECT … FOR UPDATE`; one `UPDATE` of its next fire and `updated_at`; the control history's `INSERT`; `COMMIT`. A definition whose next fire is already after now stops after the `SELECT` | the same, without `FOR UPDATE` |
| `PeriodicHistory` | the definition's `SELECT` by slug; its fired jobs' `SELECT` by id, soft-deleted jobs included; their latest runs' `SELECT … WHERE (job_id, attempt) IN (($1,$2), …)` | the same |
| `ListPeriodics`, `ListKinds` | one `SELECT`, ordered by slug, or by kind | the same |
| `PublishKinds` | one `INSERT … ON CONFLICT (kind) DO UPDATE` of every kind the registry registers | the same |
| A node's row | at start, its `INSERT`; each heartbeat, the drain request's `SELECT` until the node drains, and the row's `UPDATE`, or an `INSERT` when the row is gone; with a `Scheduler` that leads, the prune's `DELETE` of up to 1,000 other nodes' rows past `SchedulerConfig.NodeRetention`, repeated while a batch comes back full; at stop, one `UPDATE` | the same |

Every other write commits on its own, one statement each: the upsert's insert or update, the update of a tick whose
buckets all collided, the reconcile's inserts, `PublishKinds`, and the node's writes. Each write to `job_periodics`
stamps `updated_at` with the call's now, and a new definition's `created_at` too; its history starts as the column's
default, `[]`. On PostgreSQL, with no clock on the context, a tick, an upsert, `ReplacePeriodics`, a reconcile that
finds a slug missing, `ResumePeriodic`, `TriggerPeriodic`, `SkipMissedFires`, `PublishKinds`, a node's start and its
prune first read the database's `now()` once, `SELECT now()`, and compute from it; the other controls and a node's
heartbeat and stop stamp `now()` in their own statements. The catalog's and the registry's times are UTC. The reads
name their columns, so on a database whose schema is older than the binary they fail naming the column it lacks; a
`Scheduler` already refuses to start on one (`ErrSchemaOutdated`). `TestSchedulerStatementCounts` and `TestNodeRegistryStatementCounts` pin these
statements on both dialects.

## What the election runs

A `Scheduler` with the election on (`SchedulerConfig.Election`, the default) campaigns for, holds and gives up
a lease, the `scheduler` row of `job_leaders`, on `SchedulerConfig.DB`. Each of these is one statement that
commits on its own, with now written as [Time](#time) describes: the database's `now()` on PostgreSQL unless
the context carries a clock, and the process's clock, in UTC, on SQLite. The first four bind every value once,
in the order it appears:

| Call | PostgreSQL | SQLite |
|---|---|---|
| A campaign: `Run`'s first, before any activity, then one every `LeaderPollInterval` while it stands by | `INSERT INTO job_leaders … VALUES (…, 1, now, now, now + lease) ON CONFLICT (name) DO UPDATE SET name = excluded.name, holder = excluded.holder, …, fence = CASE WHEN job_leaders.holder = excluded.holder THEN job_leaders.fence ELSE job_leaders.fence + 1 END, … WHERE job_leaders.expires_at <= excluded.renewed_at OR job_leaders.holder = excluded.holder RETURNING fence`: the lease, when it has run out or is already the holder's; no row back while another holder's is live. An `ElectionSole` Scheduler's first campaign is the same statement without its `WHERE`: it takes a live lease too | the same |
| A renewal, every `LeaderRenewInterval` while it leads | `UPDATE job_leaders SET renewed_at = now, expires_at = now + lease WHERE name = $3 AND holder = $4 AND fence = $5`; no row changed means the lease is another holder's | the same |
| A resign, as `Run` returns while it leads | `UPDATE job_leaders SET expires_at = now WHERE name = $2 AND holder = $3 AND fence = $4` | the same |
| The fence check: the first statement of every transaction a leader's pass begins | `SELECT fence, set_config('idle_in_transaction_session_timeout', $1, true) FROM job_leaders WHERE name = $2 AND holder = $3 AND fence = $4 AND expires_at > now FOR KEY SHARE`; no row back fails the pass before its first write and ends the term | `SELECT fence FROM job_leaders WHERE name = $1 AND holder = $2 AND fence = $3 AND expires_at > now` |
| `SchedulerLeader` | one `SELECT` of the row by name, with `CASE WHEN expires_at <= now THEN 1 ELSE 0 END` as `Expired` | the same |

**The locks.** On PostgreSQL the fence check holds the lease's row `FOR KEY SHARE` until the pass's transaction
ends. A takeover's `ON CONFLICT DO UPDATE` sets `name = excluded.name`, which changes nothing and puts a key
column in its `SET` list, so PostgreSQL locks the existing row `FOR UPDATE` first: it waits for every
transaction of the old leader still holding the row, and evaluates its `WHERE` against the row as they left
it. A renewal and a resign set no key column and take `FOR NO KEY UPDATE`, which `FOR KEY SHARE` allows, so the
leader's own passes never hold up its renewal. The `set_config` is transaction-local: a pass's transaction may
sit idle for one lease, and a leader frozen inside one has its session ended by the server instead of holding
the row until it wakes. On SQLite, the pass's transaction holds the file's write lock from its `BEGIN`, so a
takeover's write waits for it. `TestTakeoverWaitsForThePassInFlightPostgres` pins the PostgreSQL locks.

**What is fenced.** Every transaction a leader's pass begins: each sweep batch, each expiry batch, each retention and
control-history batch, each rolled hour, a fire's history, and a queue sample, which is one transaction for
that reason ([What maintenance runs](#what-maintenance-runs)). The check is one primary-key read a
transaction; the statement lists in this document's tables leave it out, because they show each call made
directly, outside a leader's term. **What stays unfenced** is each write outside a transaction, and each is
idempotent: a fire's job insert collides on its bucket's unique key (and, with `OverlapSkip`, on the schedule's
active key while a fire is live), a fire's cursor-only advance writes what a
duplicate would, the reconcile's inserts do nothing when the slug exists, and the rollup's range prune and the
node prune delete by predicate.

`ListNodes` reads the lease too: its one statement selects the holder of a lease live at its now as a scalar
subquery, `(SELECT holder FROM job_leaders WHERE name = $1 AND expires_at > $2)`, beside each node's columns,
and marks the node whose id equals it. The two are compared in Go, so a host whose node ids are `uuid` never
compares a `uuid` with the holder's text in SQL.

## What maintenance runs

Retention (`DeleteFinishedJobsWithOptions`, a `Scheduler`'s retention sweep, `flywheel prune`), the control
history's prune (`DeleteAuditEntriesWithOptions`), `RetentionStatus`, the hourly stats rollup (a `Scheduler`
with `StatsRollupInterval` set, `RebuildStats`, `BackfillRunFinishes`, `NormalizeRunTimestamps`) and queue
sampling run plain SQL on the executor they were given. Each retention batch, each prune batch, each rolled
hour and each normalize batch is one transaction the core begins on the executor, or a savepoint in yours when
the call is handed your transaction:

| Call | PostgreSQL | SQLite |
|---|---|---|
| A retention batch | before the first batch, the types of three id columns; then `BEGIN`, a page of jobs, its runs' finish keys, the `DELETE`s, `COMMIT` ([below](#a-retention-batch)) | the same, without the types' read |
| A control-history prune batch | `BEGIN`; up to a batch of ids created before the cutoff, oldest first by `(created_at, id)`; their `DELETE`; `COMMIT` | the same |
| `RetentionStatus` | in one transaction, after a `SET LOCAL jit = off`: the rollup progress read; the types of the three ids, as for a retention batch; for each row, the oldest finished job of each state it decides, `ORDER BY finalized_at LIMIT 1`, and its due jobs, less those that are [still needed](#whether-a-job-is-still-needed), counted in a subquery capped at the cap plus one; past the cap, the planner's estimate from `EXPLAIN (FORMAT JSON)` | the same, with no transaction, types' read or estimate |
| A rolled hour | the window's `SELECT` over `job_run_finishes` and the hour's enqueue counts over the jobs primary key; `BEGIN`; `SELECT pg_advisory_xact_lock($1, $2)`, keyed on the hour; with the guard (`RebuildStats`, a backfill's re-roll), the stored total's `SELECT`; the hour's `DELETE` and, when the recompute has rows, one multi-row `INSERT … ON CONFLICT (key) DO UPDATE` in `job_stats_hourly`, then the same in `job_error_groups_hourly`, more than one only past the rows a statement can bind (2,259 and 6,553; on SQLite 1,129 and 3,276); the progress `UPDATE`; `COMMIT` | the same, without the lock: SQLite has one writer at a time |
| A rollup pass | the progress `SELECT`; on a first pass, the progress row's `INSERT … ON CONFLICT DO NOTHING`; the retention boundary's `UPDATE` when it moved, and the progress `SELECT` after it; for each stretch, an ordered probe of `job_run_finishes` and one of the jobs primary key, then a rolled hour for an hour with activity or the progress `UPDATE` across a quiet stretch; the progress `SELECT`; one `DELETE` per rollup table below the retention | the same |
| `BackfillRunFinishes` | a `LIMIT 1` probe for a run with no finish entry; when there is one, a walk of `job_runs` 1,000 ids at a time, each batch's unlogged runs, and their entries' `INSERT … ON CONFLICT DO NOTHING`; a guarded re-roll of each covered hour it added runs to | the same, after `NormalizeRunTimestamps` |
| `NormalizeRunTimestamps`, also in `Migrate` and before a process's first claim, sweep or tick on a handle | nothing | the tables' columns; one `SELECT` that reads each table once, up to the first time not in the stored form; for each table with one, batches of up to 500 rows in primary-key order, each its `SELECT`, `BEGIN`, one `UPDATE` per row, `COMMIT` |
| A queue sample | `QueueDepths`' reads; `BEGIN`; one `INSERT … ON CONFLICT DO NOTHING` of a row for every queue, more than one only past the rows a statement can bind (8,191 queues; on SQLite 4,095); the `DELETE` of the samples older than `QueueSampleRetention`; `COMMIT` | the same |

<a name="a-retention-batch"></a>**A retention batch,** statement by statement:

1. **Before the first batch,** on PostgreSQL, the types of `id`, `parent_job_id` and `source_job_id` from `pg_attribute`.
2. `BEGIN`, and on PostgreSQL [`SET LOCAL jit = off`](#whether-a-job-is-still-needed).
3. **A page of the batch size:** `SELECT id, … FROM jobs WHERE state IN (…) AND finalized_at IS NOT NULL AND …`, after the
   previous page's last id, `ORDER BY id LIMIT` the batch size, each row with
   [whether it is still needed](#whether-a-job-is-still-needed). With retention rules, the cutoff is a `CASE` over kind and
   state that compares `finalized_at` with the most specific rule's.
   - On PostgreSQL it is read `FOR UPDATE SKIP LOCKED`, so a job a retry holds is passed over. A page that holds a job that is
     kept is rolled back and read again by a `WITH` that locks only the jobs it takes, as every page after it is until one
     holds none.
   - On SQLite the page is cut in a derived table before its rows are tested, and nothing is locked or read again.
4. **The runs' finish keys** of the jobs it took, every run read `FOR UPDATE` on PostgreSQL.
5. **The deletes:** `DELETE FROM job_run_finishes WHERE (finished_at, run_id) IN (($1, $2), …)`, 1,000 keys a statement, and
   then the batch's run-log lines, runs and jobs, each by `IN (…)`.
6. `COMMIT`.

<a name="whether-a-job-is-still-needed"></a>**Whether a job is still needed.** Retention, `RetentionStatus`, `DeleteJob`,
`PurgeJob` and a bulk delete ask one condition of each finished job, made of short searches for a single row:

- once a statement, whether any job follows another, in `jobs_source`, which is empty in a database that uses no
  [continuation](guides/what-runs-next.md);
- if so, what follows the job and hasn't finished, and for a child the same for its parent;
- for a child, its parent's row; and
- only where a list for the end of the children is found, on the job or on its parent, or where the job is the row of a
  batch, a live child of that job, in `jobs_parent_state`.

Retention and `RetentionStatus` ask one thing more, of the row of a batch alone: whether any item of it is there, finished or
not, in `jobs_parent_state`.

On PostgreSQL the ids are cast to the type of the column they are compared with, so `id`, `parent_job_id` and `source_job_id`
may be of different types. `TestNeededJobsAreFoundByIndex` holds each search to its index on both databases, with
statistics that are older than most of the table.

PostgreSQL may take so many small searches over a whole page to be worth compiling, and does it again for each page, which
can take longer than all else. So retention and `RetentionStatus` turn `jit` off in the transactions they begin, never in one
of yours, and a bulk delete asks about at most 500 jobs a statement. If you run a pass in your own transaction with a large
`BatchSize`, set `jit = off` there yourself.

On PostgreSQL, with no clock on the context, a retention pass (one for the pass and its rules), a
control-history prune, `RetentionStatus`, a rollup pass, `RebuildStats` and a queue sample first read the
database's `now()` once, `SELECT now()`, and count their cutoffs and windows from it.

Every write outside those transactions commits on its own, one statement each: the progress row's creation and
its updates across a quiet stretch or to the retention boundary, the rollup's prune of each table, and the
backfill's inserts. A sample's insert and prune share one transaction, so on the leader the fence check guards
both ([What the election runs](#what-the-election-runs)). Every delete is a hard delete, and retention and its
status read reach soft-deleted jobs on purpose ([Soft delete](#soft-delete)). A rolled hour's upsert names
every column it overwrites, every column outside the table's primary key; `TestRollupUpsertColumns` holds
those lists to the migrated tables, so a column added to a table but not to its upsert fails.
`TestMaintenanceStatementCounts` pins these statements on both dialects.

## What the job reads run

The reads behind a job list, a job's page, a batch view and the operator's views run plain SQL on the executor
they are given: a pool, or your transaction, which then holds them (a read-only one with a statement timeout,
for instance). None opens a transaction of its own, and none writes:

| Call | Statements | PostgreSQL | SQLite |
|---|---|---|---|
| `QueryJobs` | the page: the job filter's conditions, the sort's keyset condition, `deleted_at IS NULL` (`IS NOT NULL` with `Deleted`, which `idx_jobs_deleted_at` serves), each job `LEFT JOIN`ed to the run of the attempt it names, `ORDER BY` the sort, `LIMIT` the page plus one; with `Deleted` the page is cut in a subquery before the join, its sort spelled so that no index in page order serves it; the finished sort reads one such page per state and merges them | 1, or 1 per state | the same |
| `CountJobs` | `SELECT count(*) FROM (SELECT 1 FROM jobs WHERE … LIMIT` the cap plus one`) AS capped`; past the cap, `EXPLAIN (FORMAT JSON)` of the same sub-select without its limit, for the estimate | 1, or 2 past the cap | 1 |
| `FindJob`, `WaitForJob` (each poll) | the job's view columns by primary key, `LIMIT 1` | 1 | 1 |
| `GetJob` | the job by primary key, its args measured in SQL and selected only within the bound; the run of its current attempt by `(job_id, attempt)`, when it has one | 1 or 2 | 1 or 2 |
| `ListJobs`, `ListFinished` | one ordered, limited page of view columns; `ListFinished` reads one per terminal state and merges them | 1, or 1 per state | the same |
| `GetRun` | every column of one `job_runs` row by primary key | 1 | 1 |
| `ListRuns`, `LatestRun` | every column of `job_runs` for one job, `ORDER BY attempt desc, id desc` | 1 | 1, its `created_at` cursor compared through `julianday` against a row not stamped in UTC |
| `ListChildren` | the page of `QueryJobs`, by parent | 1 | 1 |
| `JobTree` | the root by primary key; for each level, a grouped count of its children and of the jobs that follow its jobs, in one `UNION ALL`; then the ones the node budget leaves room for: the children in one statement for the parents taken whole and one for a parent taken in part, and where something follows, the same for those | 1 + up to 3 a level, 1 more where something follows | the same |
| `Progress` | the parent's state by primary key; the children's grouped counts; the oldest pending child's `scheduled_at`, when one is pending | 2 or 3 | the same |
| `ProgressMany`, `ProgressByKind`, `ChildOutputs` | the parents' states and the grouped counts; the grouped counts; the children's ids and states, then their runs' attempts and outputs, 5,000 children a statement | 2, 1, 1 + 1 per 5,000 children | the same |
| `ListRunning` | the running jobs, each `LEFT JOIN`ed to its current attempt's run, starting jobs last | 1 | 1 |
| `SlowRuns` | a range of `job_run_finishes` joined to `job_runs` | 1 | 1 |
| `QueueDepths` | the ready and scheduled-ahead counts by queue, the running and paused counts by queue and state with the held ones by queue, in one `UNION ALL`, and the oldest ready job of each queue with one | 3 + 1 a ready queue | the same |
| `Overview`, `CountActiveByKind`, `CountActiveJobs`, `CountRuns` | one grouped count, or one count | 1 | 1 |

Every statement on `jobs` leaves soft-deleted jobs out, but `QueryJobs` and `CountJobs` with `JobQuery.Deleted`, which
read those alone; the reads of `job_runs` alone (`ListRuns`, `SlowRuns`, `CountRuns`) count and list a soft-deleted
job's runs too. A primary-key lookup is `LIMIT 1`. A page's limit, and a count's cap, is bound on PostgreSQL and
written into the text on SQLite: PostgreSQL caches the plan of a prepared statement, and it plans a bound limit
differently from one in the text, which on a small table made a page of a parent's children three times slower. The
reads name their columns (`SlowRuns`, `ListRuns` and `GetJob`'s run every column of `job_runs`), so on a database
whose schema is older than the binary they fail naming the column it lacks. A JSON column reads as the bytes stored,
and a NULL one as nothing. On PostgreSQL, with no clock on the context, `Progress`, `ListRunning`, `QueueDepths` and a
`SlowRuns` with no `Since` first read the database's `now()`, one `SELECT now()`, which their ages and flags are
measured against. `TestJobReadStatementCounts` pins these statements on both dialects.

## What the run and stats reads run

The reads behind a dashboard's history and an operator's incident views run plain SQL on the executor they
are given, a pool or your transaction, in the same way: none opens a transaction of its own, and none writes.

| Call | Statements | PostgreSQL | SQLite |
|---|---|---|---|
| `ListRunFinishes` | one range of `job_run_finishes`' primary key, at most 1,000 entries, each `LEFT JOIN`ed to its run | 1 | 1 |
| `RecentRunFinishes` | the same range read backwards from its cursor, or from the newest entry, at most 1,000 entries, each `LEFT JOIN`ed to its run | 1 | 1 |
| `ListRunLogs` | one range of `job_run_logs`' primary key, `ORDER BY seq` | 1 | 1 |
| `Stats`, `StatsSeries` | the rollup's progress by primary key; one range of `job_stats_hourly` for every rolled hour the window or series covers; for each raw part of it, its runs through `job_run_finishes` and its inserts by id | 2 + 2 a raw part | the same |
| `Baselines`, `Anomalies` | the rollup's progress, unless `Anomalies` is given its hour; one range of `job_stats_hourly`, unless `Baselines` has its answer memoized | 1 or 2 | the same |
| `ErrorGroups` | the rollup's progress; each raw part's runs and inserts; one range of `job_error_groups_hourly`; for each group returned, its earliest stored hour before the window's end, `LIMIT 1`; one primary-key read of the finish times of the runs those name | 3 + 2 a raw part + 1 a group | the same |
| `SampleQueueHealth` | the counts by state, every state but succeeded; the ready and scheduled-ahead counts; when a job is ready, the oldest ready `scheduled_at`, `ORDER BY scheduled_at LIMIT 1` | 3 or 4 | the same |
| `SampleQueueHealthWithOptions` | `SampleQueueHealth`'s statements; with `Queues` set, each also `AND queue IN (…)` | 3 or 4 | the same |
| `RecentFailures` | a page of discarded jobs on `jobs_finished`; the error of each one's final attempt, joined on `(job_id, attempt)` | 1 or 2 | the same |
| `QueueDepthHistory` | one range of `job_queue_samples`' primary key | 1 | 1 |
| `ListAudit` | one page of `job_audit` by `(created_at, id)`, one row past the page | 1 | 1 |
| `ListNodes`, `ListNodeStarts` | one page of `job_nodes`; `ListNodes` with the lease's holder from `job_leaders` as a scalar subquery | 1 | 1 |
| `ListLimits` | the limits that have a rule, each found by one probe of `job_limits`' primary key, with the declared rule, the one in force and a count of the keys that have one of their own; the names that held jobs give, those of the jobs in use, and those of the keys in use, each name found by one probe of an index; the published kinds that name one | 5 | the same |
| `ListLimitKeys`, `GetLimitKey` | the page's keys, each found by one probe of an index, or with `Overridden` one range of `job_limits`' primary key, or the one key; of each its counts, the rule in force by three probes of `job_limits` at most, and its next start | 1 | the same |

A stats read whose raw parts would exceed its `MaxRawSpan` first probes for the first activity in them, two statements
more. The progress read, the raw aggregate and those probes are the rollup's own, and run on the same executor. Every
statement on `jobs` leaves soft-deleted jobs out but one: the read of each failed job's final attempt behind
`RecentFailures`, whose ids come from its page, which already left them out, so a job deleted between the two reads
still gets its error. A page's limit is bound on PostgreSQL and written into the text on SQLite; the feed's scan limit
is bound on both. `ListAudit`'s direction is one of two literals, chosen by the `Order` it accepted. The reads name
their columns, so on a database whose schema is older than the binary they fail naming the column it lacks, and read a
JSON column (an entry's details, a node's runners and kinds, a line's attributes) as the bytes stored. On PostgreSQL,
with no clock on the context, `ListRunFinishes`, `SampleQueueHealth`, `ListNodes` and a
`QueueDepthHistory` with no `To` first read the database's `now()`, one `SELECT now()`; `ListNodeStarts` with no
`Until` compares with `now()` in its statement. `TestRunStatsReadStatementCounts` pins these statements on both
dialects.

## What the controls run

The controls run plain SQL on the executor they were given. Each change is one transaction the core begins on
it (`BEGIN` on a pool), or a savepoint in yours when a control is handed your transaction, so a refused control
leaves that transaction usable on PostgreSQL; a batched control opens one per batch. The counts below leave out the
`BEGIN` and `COMMIT`, or the savepoint's own statements:

| Call | In each transaction | Statements |
|---|---|---|
| `RescheduleJob`, `SetJobPriority`, `PauseJob`, `ResumeJob` | the job's `SELECT … LIMIT 1` (`FOR NO KEY UPDATE` on PostgreSQL); its `UPDATE`, guarded on the state it read; the control history's `INSERT`. A change that is already made (the priority it has, a pause of a paused job) stops after the `SELECT` | 3, or 1 |
| `DeleteJob` | the job's locked `SELECT`; on PostgreSQL, the types of the three ids from `pg_attribute`, and for a child, its parent's row, with a lock when the parent hasn't finished and has no list ([below](#the-locks-on-a-job)); [whether it is still needed](#whether-a-job-is-still-needed), where a job that is stops; the `UPDATE` that sets `deleted_at` and clears both unique keys; the `INSERT` | 4; on PostgreSQL 5, a child's 6 or 7 |
| `RestoreJob` | the job's locked `SELECT`, deleted or not: a job that is not deleted stops there; the `UPDATE` that clears `deleted_at`; the `INSERT` | 3, or 1 |
| `PurgeJob` | the job's locked `SELECT` (`FOR UPDATE` on PostgreSQL), deleted or not; what a `DeleteJob` asks; its runs' finish keys, every run locked (`FOR UPDATE` on PostgreSQL); the finish entries (when there are any), run-log lines, runs and the job's row, each a `DELETE`, the row's hard; the `INSERT` | 7 or more; on PostgreSQL 1 to 3 more |
| `RetryJob`, `RetryJobWithOptions` | the locked `SELECT`, whose state `IfState` is compared with: a mismatch stops there; with `Force` on a cancelled or expired job, unless `AllowRunning`, a count of its attempt's runs still `started`; the guarded `UPDATE`; for a finished job that something follows, a look for a live child, and when there is none, the `UPDATE` that clears its `on_children_end`; the `INSERT`. An `UPDATE` a newer live job's `UniqueActiveKey` refuses rolls the savepoint back, then the job's key and its holder are read on the executor the retry was given | 3 or 4, 1 or 2 more with a list; refused by a key, 2 or 3, then 2 |
| `CancelJob` | the locked `SELECT`; the guarded `UPDATE`; [what the end of a job adds](#what-the-end-of-a-job-adds), with one read more of the job's last run when an entry of its `OnEnd` matches; the `INSERT` | 3, or 4 and up |
| `PauseByParent`, `ResumeByParent`, `CancelByParent` | before the first batch and outside any transaction, the running and the terminal children counted; then each batch: up to `BatchSize` source-state children's ids, `LIMIT` bound on PostgreSQL; their states, `ORDER BY id` (`FOR NO KEY UPDATE` on PostgreSQL); the `UPDATE` guarded on the source states, `RETURNING id`; for a cancel, what follows the jobs and their group; one `INSERT` of an entry per changed child. A batch that deadlocks or fails to serialize runs again, at most three times | 2, then 4 a batch, 5 a cancel's |
| `ReplayByParent`, `Replay` | before the first batch, the running and the untargeted terminal jobs counted; with cancelled or expired jobs targeted, those whose attempt still runs; with `Stagger`, the jobs it can change; then each batch: a read of the next batch past the cursor, cut to the batch in a derived table and read back with whether another live job holds each one's key; the replayable rows locked in id order; the `UPDATE` guarded on the states and the key, `RETURNING id`; for finished jobs that something follows, what a retry runs for them; the entries. A batch that loses a key race, deadlocks or fails to serialize runs again, at most three times | 2 to 4, then 4 a batch |
| `BulkJobs` | the selection counted up to `MaxJobs + 1`; each batch read in id order past the cursor; in each apply batch's transaction, the batch re-read under a lock, the `UPDATE` and the entries ([below](#a-bulk-run)). A dry run opens no transaction and takes no lock: it sends only `SELECT`s | 1, then 1 a batch read and 3 an apply batch; a cancel and a delete send more |
| `PauseQueue` | the queue's row `INSERT … ON CONFLICT (queue) DO NOTHING`; the pause's `UPDATE`, guarded on `paused_at IS NULL`; the `INSERT` | 3, or 2 |
| `ResumeQueue` | the `UPDATE`, guarded on `paused_at IS NOT NULL`; the `INSERT`; the `INSERT` into `job_key_nudges` that has the jobs held on the queue looked at | 3, or 1 |
| `SetQueueConcurrency` | with a cap, the row's `INSERT … ON CONFLICT (queue) DO NOTHING`; the cap's `SELECT … LIMIT 1` (`FOR UPDATE` on PostgreSQL); the `UPDATE`; the `INSERT` | 4, or 3 to clear |
| `SetLimit`, `SetKeyLimit` | the override's `SELECT` (`FOR UPDATE` on PostgreSQL), where a rule that is set already stops; its `INSERT`, `UPDATE` or `DELETE`; the `INSERT`; one statement that has the runtime look at the keys with held jobs | 4, or 1 |
| `RequestDrain` | the drain request's `UPDATE`, guarded on a running node with none; the `INSERT`, or, when it changed nothing, the node's `SELECT … LIMIT 1` | 2 |
| `ListQueues` | `QueueDepths`' four reads, then every `job_queues` row by name, no transaction | 5 |

**A control that moves a held job to another state ends its hold:** the same `UPDATE` sets `hold_reason`, `hold_until` and
`held_at` to `NULL`, as an expiry pass does.

**A control that sets a due time also clears an expiry that this would leave behind,** in the same `UPDATE`: `RescheduleJob`,
the retries, the replays, and a bulk retry or reschedule. `expires_at` becomes `NULL` when it is at or before the new
`scheduled_at`, or has passed by the statement's own start. The others leave the column alone.

<a name="a-bulk-run"></a>**A bulk run** re-reads each apply batch through the selection, in id order, `FOR NO KEY UPDATE` on
PostgreSQL, and guards the `UPDATE`, which returns the ids it changed, through the selection again. Past `MaxJobs` it probes
for one more match, and a dry run reads its sample. A forced dry run reads each batch with its two flags, over a derived
table. Some actions add to that:

- **A cancel** by a query leaves the waiting continuations (`source_job_id` set) out of every one of these, and counts them
  once, before the walk, by state and kind. One by ids, or by the job they follow, does neither. Each batch then runs
  [what the end of a job adds](#what-the-end-of-a-job-adds).
- **A retry** runs for each finished job what a single one does.
- **A delete** asks what a `DeleteJob` asks, after the batch's lock, once for every 500 jobs, and one or more for the parents
  of a batch that holds children. On PostgreSQL it reads the types of the id columns once for the run.

<a name="the-locks-on-a-job"></a>**The locks on a job.** On PostgreSQL whoever changes a job's row takes `FOR NO KEY UPDATE` on
it, or the same lock by its `UPDATE`: a claim, a renewal, a finalize, the sweep, the expiry pass and every control. They wait
for each other, or pass the job over. Five locks differ:

- **A child that ends takes `FOR KEY SHARE` on a parent that has not finished.** The parent might be writing what is to
  follow its children. This lock keeps none of the changes above waiting, nor another child, so a parent whose children
  end all the time still renews its lease and can be cancelled, swept or claimed. A `CompleteTx` in a transaction stricter
  than `READ COMMITTED` takes `FOR SHARE` there instead, which fails when the parent has changed at all since the
  transaction began, and holds the parent's renewals up until your commit.
- **A finalize that writes what follows the job's children takes `FOR UPDATE` on the job first.** It is the one change
  that waits for the children that are just ending, and that they wait for. **It also conflicts with a foreign key of
  yours:** an insert of a row that references `jobs` takes `FOR KEY SHARE` on that job. The finalize waits for your
  transaction, and the two can deadlock when the transaction inserts such a row for a child's parent and then completes
  the child. PostgreSQL rolls one of them back, and it runs again; nothing is lost.
- **An attempt's run stub takes `FOR SHARE` on its job.** It waits for a sweep or a cancel that is taking the claim, and
  then finds it gone, so the worker doesn't start.
- **A delete or a purge of a finished child takes `FOR KEY SHARE` on a parent that has not finished and has no list,** as a
  child that ends does, and `FOR SHARE` in a transaction stricter than `READ COMMITTED`. A parent that is writing what
  follows its children has counted them already, so the two wait for each other: the delete is refused, or the parent counts
  the children that are left. Retention takes no such lock.
- **`PurgeJob` and retention take `FOR UPDATE` on what they are about to delete,** and wait for the same children, or pass
  the job over.

**The lock order is fixed.** SQLite has no row locks: a transaction holds the file's write lock. On PostgreSQL:

- **A batch locks its rows in id order,** every batch of every control. So two operators acting at once on overlapping jobs
  wait for each other rather than deadlock: `TestConcurrentCancelByParentDoesNotDeadlockPostgres` runs two `CancelByParent`
  calls on one parent's children at once.
- **Whatever ends one job goes up from a child to its parent.** A single-job control or a finalize locks its job's row before
  the parent's, and a finalize with an `OnChildrenEnd` locks the live children its job already has before the job's own row.
- **What ends several jobs at once goes on to their parents from the highest id to the lowest,** which is from children up to
  their ancestors too.
- **The expiry pass takes its jobs in the order they expired,** and waits for none of them. An insert that ends the holders of
  its active keys waits, and takes them in id order.

**Two of these can still cross.** A parent's id usually sorts before its children's, so a `BulkJobs` or `Replay` batch that
holds both takes them the other way round, and can deadlock with a job that is just ending. An expiry batch can meet a control
or the end of a job in the same way. Nothing is lost: PostgreSQL rolls one of the two back, and it runs again. A batch does
so at most three times, the sweep's included, the runner's finalize for one lease, and a `CompleteTx` [as a snoozed
job](CONTRACT.md#completing-a-job-inside-your-own-transaction). A `CancelJob` returns the error to its caller.

**The control history** is written in the change's transaction: multi-row `INSERT`s of up to 500 entries,
every column named, so a batch of more is two statements or more in it. The context's `AuditHook` runs after
them, with an executor on that transaction (the control's own, or its savepoint in yours), so a row the hook
writes commits and rolls back with the change, and its error rolls the change back.

**Soft delete, limits and stamps.** Every statement on `jobs` leaves soft-deleted jobs out, the `UPDATE`s included,
with three exceptions: `RestoreJob`'s and `PurgeJob`'s, which act on a deleted job; the reads and the lock of a job
that something follows; and the check whether another job holds a key, since `jobs_active_key` has no
`deleted_at` condition. A batch's limit is bound on PostgreSQL and written into the text on SQLite. Every stamp a
control writes, its history entries' included, is the database's `now()` on PostgreSQL, in the statement, unless the
context carries a clock; the entries' `INSERT` returns it, for the entries handed to the `AuditHook`. A bulk action
and a replay read `now()` once first, `SELECT now()`, and spread their due times from it. On SQLite every stamp is the
call's clock. `TestControlStatementCounts` pins these statements on both dialects.

## What the wake-ups run

A `Wakeups` hub adds no statement to the paths that wake through it. A wake in the process closes a channel the
runners wait on, after the commit: the core collects the wakes a transaction it began notes, on the executor it
hands the transaction's statements, and sends them once the transaction commits; a savepoint's go to the
transaction it sits in, or, when it sits in yours, to your executor's `AfterCommit`. A statement on a pool,
which commits on its own, wakes as soon as it returns.

Three things read or write more:

- **A control called with a hub reads back the queues it woke.** `RescheduleJob`, `ResumeJob`, `RetryJob` and
  `RetryJobWithOptions` append ` RETURNING queue` to the job's guarded `UPDATE`, and `ResumeByParent`, `Replay`,
  `ReplayByParent` and `BulkJobs` read `RETURNING id, queue` where they read `RETURNING id`, only when the call
  wakes: a hub on the context, and work due now (no `Delay`, a reschedule to a time not in the future, a resume of
  a job not deferred). Without a hub every statement is the one in the table above.
- **The notifier, with `WakeupsOpts.Notify`,** keeps one connection it borrows from `WakeupsOpts.DB` with
  `PinConn`, reads its channel and its backend once, `SELECT current_schema(), pg_backend_pid()`, and sends each
  batch of due queues in a transaction of its own on that connection:

  ```sql
  BEGIN;
  SET LOCAL synchronous_commit = off;
  SELECT pg_notify($1, $2), pg_notify($3, $4);  -- channel and queue, up to 500 pairs a statement
  COMMIT;
  ```

  Each send is bounded by five seconds. A send that fails ends the connection, and the next one connects again
  after the backoff ([`RUNBOOK.md`](RUNBOOK.md#symptom-jobs-wake-up-notify-failed)). The notifier never sends on
  a transaction of yours or of the core's.
- **The listener, with `WakeupsOpts.Listen`,** keeps one connection it borrows from `WakeupsOpts.DB` with
  `PinConn` for as long as `Wakeups.Listen` runs, and closes it rather than return it to the pool: `LISTEN`
  belongs to the session, and a pooled connection would go on listening for whoever borrowed it next. Each time
  it connects it runs:

  ```sql
  SELECT current_schema(), pg_backend_pid();  -- on its connection: the channel, and the backend it logs
  LISTEN "flywheel_<schema>";                 -- on its connection; LISTEN "flywheel" in public
  SELECT pg_notify($1, $2);                   -- through DB, not its connection: the probe, a token of its own
  ```

  Then it waits for notifications on that connection, and after a minute without one runs `SELECT 1` on it,
  bounded by five seconds. The channel is quoted, since `pg_notify` takes it case-sensitively. The probe goes
  through the pool on purpose: behind a transaction-mode pooler, a probe sent on the listening connection could
  reach the one server connection that listens, and pass. A notification whose sender is the notifier's backend
  on the same hub is skipped, since its runners were woken in the process.

  It waits through the connection's `NotificationWaiter` capability (below). A `database/sql` connection reaches
  pgx's through `(*sql.Conn).Raw` on every wait, and the core finds `Conn()` and `WaitForNotification` on the
  driver's connection by reflection, since it imports no driver.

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
- **Measured.** Against a query builder sending the same statements, plain SQL cut allocations per job by about
  42 % and bytes by about 64 % on PostgreSQL; drain throughput, which the database bounds, did not drop
  ([BENCHMARKS](BENCHMARKS.md#the-claim-and-finalize-path-as-plain-sql)). A generated layer such as sqlc binds a
  list on PostgreSQL only as an array, and an array cost the claim its index (below).

The rules every statement follows:

- **Placeholders** are `$1, $2, …`. The SQLite path rewrites them, leaving anything inside a single-quoted
  string alone.
- **A list binds one placeholder per element,** `queue IN ($2, $3)`, never an array (`= ANY($2)`) unless a plan
  shows the array costs nothing. On 100,000 claimable jobs, the claim with its queue list as an array stopped
  using `jobs_ready`: a sequential scan and an on-disk sort of every claimable job, 66–78 ms per claim,
  against 0.7–0.9 ms with one placeholder per queue.
- **`now` is written once per statement, and on PostgreSQL the database decides it:**
  `COALESCE($n::timestamptz, now())`, with `$n` bound `NULL` unless the context carries a clock
  ([Time](#time)).
- **Results are read by one scan helper per row shape,** so every statement that reads a job reads its columns
  the same way.
- **What an ORM would do implicitly is written explicitly:** `deleted_at IS NULL` ([Soft delete](#soft-delete)),
  `updated_at`, column defaults, `LIMIT 1`, row locks, `ON CONFLICT`.

The statement assembled from the most parts is the job query's. Its filter is a list of conditions written
from a `JobQuery`, one for each field it sets, each binding its values on the statement's own list as it is
written, so the placeholders stay in text order wherever the statement puts the filter; `QueryJobs`,
`CountJobs`, `ListChildren` and `BulkJobs` select through the same conditions. States are written as literals,
so a partial index can match them, and every other value is bound. The claim writes them so too, on both databases:
SQLite uses `jobs_ready` only for a query that spells the index's own condition.

## Dialect rules

- **Locking.** `SKIP LOCKED`, `FOR NO KEY UPDATE` and the other row locks are PostgreSQL's. On SQLite every transaction the core
  begins takes the file's write lock up front, so it needs neither.
- **JSON.** `args`, `metadata` and `tags` are bound as text: PostgreSQL parses them as `jsonb`, SQLite
  stores them as written.
- **Timestamps on SQLite are text,** compared as text, so their exact bytes decide sort order and range
  reads. The core formats every time it binds on SQLite itself, rather than leaving the text to the
  driver ([Time](#time)).
- **`RETURNING` and `DROP COLUMN`.** SQLite has both from 3.35, and 3.35.5 fixed a `DROP COLUMN` that could corrupt the
  file, so that is the oldest it may be. The adapter checks `sqlite_version()` once per process and
  returns `ErrSQLiteTooOld` below it. The SQLite drivers this module uses bundle a newer version.

## Soft delete

`DeleteJob` and a bulk delete set `jobs.deleted_at` and remove nothing; `RestoreJob` clears it. **The row, with
its args, and the job's runs, outputs and log lines stay in the tables** until retention removes the job by
its `finalized_at`, not its `deleted_at`, or `PurgeJob` removes it at once: to erase data, purge, and
[purge what followed the job](guides/job-controls.md#copies-of-a-purged-job) as well. The runtime
leaves soft-deleted jobs out of claims, counts, pages and controls. Neither unique index excludes a
soft-deleted row, so the delete also clears `unique_key` and `unique_active_key`, which frees them; the
control history's entry keeps their values, and a restored row comes back with both `NULL`.

What each path does with a deleted job:

| Path | A deleted job |
|---|---|
| Lists and counts of jobs, `FindJob`, `GetJob`, `WaitForJob`, `JobTree`, children, `Progress`, `ChildOutputs`, `RecentFailures`, queue depths and health | left out, or `ErrJobNotFound`, as if its row were gone |
| Every control and `BulkJobs` | not found, or not selected; `RestoreJob` and `PurgeJob` act on it, and `BulkJobs` refuses a query for `Deleted` jobs |
| `ListRuns`, `GetRun`, `ListRunLogs`, `SlowRuns`, `CountRuns` | its runs are read as before: they read `job_runs` alone |
| `Stats`, the rollup, error groups, the finish feed, enqueue counts | still counted, so a delete changes no past number (a purge or retention removes what is not yet rolled up) |
| [What follows](guides/what-runs-next.md) its children | enqueued when they have all ended, as if it were there |
| Its parent's group | counts the children that are left: a group that ends again after the delete is judged without it |
| `StillEnded` in what follows it | reads it all the same |
| `PeriodicHistory` | the fire is listed with the job's state |
| `RetentionStatus`, retention, `flywheel prune` | counted as due and removed like any finished job; one that something unfinished follows, and a parent whose group is open, stay all the same |
| The control history | every entry is kept |

**A purge under a running attempt.** A cancel does not wait for its attempt, so a cancelled job can be purged
while its worker still runs. Everything that deletes a job's rows finds them through the job, so a row written
after that would never be deleted. The attempt's writes are therefore tied to the row above them, in the same
statement: its run row to the job's, its log lines and its finish to the run's. On PostgreSQL each takes a
lock that conflicts with the delete (`FOR SHARE` on the job, `FOR KEY SHARE` on the run), and the purge, like a
retention batch, locks the runs before it deletes anything, so whichever comes second waits, and then deletes the write
or finds nothing to write to. The attempt ends superseded.

**Deleted jobs still sit in `jobs_finished`.** That index has no `deleted_at` in it, so a read of recently
finished jobs steps over each deleted one it meets: `RecentFailures`, `ListFinished`, `QueryJobs` with the
finished sort. Without retention, or with a window much longer than your habit of deleting, those reads slow
down as deletes pile up at the recent end. Run retention, which removes deleted jobs with the rest, or purge
the jobs you mean to be rid of rather than deleting them.

`QueryJobs` and `CountJobs` with `JobQuery.Deleted` read the deleted jobs, off `idx_jobs_deleted_at`. Each page sorts
every deleted job the filter matches, so it costs what the deleted jobs do, however many live ones there are: on
PostgreSQL with 400,000 jobs, 3 to 4 ms with the oldest 4,000 deleted, where a walk of the primary key took 46 to 116
ms, and 26 to 36 ms with 100,000 deleted. On SQLite the finished sort of deleted jobs walks `jobs_finished`. The other
statements that reach them do so on purpose: the lookup of who holds a unique key, the stats history (a run of a
soft-deleted job still happened), seeding a run's history, the read of each failed job's final attempt behind
`RecentFailures` (its ids come from a page that already left soft-deleted jobs out), and retention: its batches select
soft-deleted finished jobs too and delete them hard, so their runs don't orphan, and `RetentionStatus` counts them as
due. A row you soft-delete with an `UPDATE` of your own is treated the same, whatever its state, but it keeps its
unique keys, retention never takes it unless it finished, and `RestoreJob` returns it in the state it held.

Nothing adds `deleted_at IS NULL` to a statement by itself, so every SQL string in the core that names the
`jobs` table is listed, with its decision, in `TestSoftDeleteInventory`
(`internal/core/soft_delete_inventory_test.go`): either its declaration spells `deleted_at IS NULL`, or its
entry says why it reaches soft-deleted jobs. A new statement fails that test until it is listed.

## Time

- **On PostgreSQL the database's clock decides.** Every time the runtime writes or compares — a job's
  creation and due time, the claim's check of the due time and the expiry, its lease, a renewal, a finish, a retry's or a
  snooze's due time, the sweep's cutoff, the periodics, the retention cutoffs, the rate of a limit, a node's
  heartbeat, the control history, and the ages and flags the reads report — is the database's `now()`, the start of the
  transaction the statement runs in. A host whose clock is wrong then neither claims early nor reclaims a live lease. A
  statement writes it as `COALESCE($n::timestamptz, now())`, or for a time a delay away (a lease, a backoff)
  `COALESCE($n::timestamptz, now() + $m::bigint * interval '1 microsecond')`, and binds `$n` as `NULL`. The placeholders are
  cast because pgx cannot type an untyped `NULL`. A pass that needs now as a Go value (a cron's next fire, a retention
  cutoff, a read's ages) reads it once, `SELECT now()`, or with a statement it already runs (the read of a limit's keys), and
  the statement tables above say which.
- **`CompleteTx` stamps its statement's time.** It runs in the worker's transaction, which may have begun
  long before it is called, so the job's finish is `statement_timestamp()` rather than `now()`, written
  `COALESCE($n::timestamptz, statement_timestamp())`, and the run row binds the instant the state advance
  stored, so the job and the run carry one finish. Stamping the transaction's start instead could put a
  finish behind what the finish feed and the stats rollup have already read. The follow-ups it inserts keep
  the transaction's `now()`, like any insert on your transaction.
- **So does an expiry, but for the claim.** An `ExpiresIn` is counted, and an expiry judged by the pass, by an insert that
  needs the key and by a control, from the start of the statement: each may run late in a transaction of yours, when the
  claims of other connections have moved on.
- **A clock on the call's `ctx` decides instead** (`clock.WithClock`, or `models.WithClock`, which shares its
  key). Its reading is bound at `$n` with any delay already added, so the statement's text is the same and a
  test that freezes time sees exactly the values it always did; nothing reads the database's clock then.
- **SQLite keeps the process's clock.** It runs on one host, and its timestamps are text: comparing them with
  SQLite's own `datetime('now')`, written in another format, would misorder rows. The clock is the call's
  `ctx`'s, read in Go and bound.
- **The `Driver` methods that take a time** (`InsertRunStub`, `Finalize`, `RenewLease`, `Sweep`) use the
  database's `now()` in its place only when the `Runner` or the `Scheduler` called them, on PostgreSQL, with
  no clock on the context. A direct call keeps the time it passes, so a test that sweeps "as of" a time still
  does. The stub, the renewal and the finalize then return what they stored, so the events and
  `LeaseRenewal` report the rows' times; an attempt's duration is measured on the runner's monotonic clock.
  On SQLite the runner's renewal and finalize, and the sweep, stamp the process's clock as they read it once they have
  the file, which they may have waited for.
- **Every time is stored in UTC.** On SQLite only a single zone makes text order agree with time order, so the core
  converts each time it binds, whatever zone the clock or the caller gave it in, and a time reads back in UTC. An
  earlier release stored `jobs` and `job_periodics` in the clock's zone; `NormalizeRunTimestamps`
  rewrites those, and any time a host's SQL wrote in another format, in every runtime table. `Migrate` runs it, and so
  does the first `Runner`, `Scheduler`, `Sweep` or `DeleteFinishedJobs` a process runs on a database handle, so an
  upgrade needs no step of its own: on SQLite nothing is claimed, fired, reclaimed or pruned by them until it has
  succeeded. It runs once per process and handle; a failure is logged and retried, by a `Runner` as a failed poll and
  by a `Scheduler` up to 30 seconds apart. It writes in batches of 500 rows, so another process that holds SQLite's
  write lock past `busy_timeout` fails it with `SQLITE_BUSY`: `Migrate` returns that, and running it again goes on
  from the batch it reached. **Stop the older binary first.** One that keeps running misreads the rewritten times, and
  can reclaim a lease that is live, and writes more in its own zone, which stay until a process starts next. The reads
  called on their own rewrite nothing: a host that runs only those calls `NormalizeRunTimestamps` first. A process
  remembers a `*sql.DB` it has converted, and an adapter of your own by its value, so reuse one adapter rather than
  building one per call: a new one is read through again. Of the CLI's commands, `serve`, `migrate`, `prune` and
  `stats rebuild` rewrite the times, and `doctor` only when it has a schema to migrate. `job_schema_migrations`
  records when each schema file was applied from the process's clock: it is the schema's bookkeeping, which nothing
  compares with a job's times. A captured run-log line keeps the time the worker logged it, from the worker's process.
  A cron that names no zone is evaluated in the zone of the scheduler's clock, not the stored time's, on both
  dialects: with a clock attached to the context (`clock.WithClock`), that is the attached clock's zone, on every fire
  as on the schedule's creation.
- **The stored text on SQLite** is `2006-01-02 15:04:05.999999999+00:00`: the format its driver
  (`github.com/glebarez/go-sqlite`) has always written. Trailing zeros of the fraction are dropped and a whole
  second has none, which keeps the text in time order: `+` sorts before `.` and before any digit. The core
  formats each time it binds before the statement reaches the executor, so `WrapSQL` on any driver and DSN and
  an adapter of your own all receive the same text, and the database holds the same bytes.
  `TestSQLiteTimestampsGolden` (`internal/core/sqlite_timestamps_golden_test.go`) pins the exact text of
  every time column of every table, so a change that writes a different byte fails it.
- **Rows an earlier release wrote through `WrapSQL` over modernc.org/sqlite,** at that driver's default
  settings, hold Go's `Time.String()` text instead (`2006-01-02 15:04:05.999999999 -0700 MST`, sometimes
  followed by ` m=±…`). `NormalizeRunTimestamps` rewrites those too, by their date, time and numeric offset. A
  value that is no time at all is left as it is.

## Errors and supported drivers

A unique violation is recognized by interface, with no driver import: PostgreSQL's `SQLState()` equal to
`23505`, or SQLite's `Code()` equal to a unique or primary-key constraint code. pgx (directly, or through its
`database/sql` driver `github.com/jackc/pgx/v5/stdlib`) is the supported PostgreSQL driver. The job inserts
above have a conflict clause and never raise one, so for them the mapping is a safety net. A seeded run's
insert does raise one on a duplicate `(job_id, attempt)`, and that is a real mapping: it returns
`ErrRunAlreadyRecorded`. It needs the `job_runs_job_attempt` unique index (`InstallIndexes`); without it the
duplicate is accepted.

A busy SQLite database is recognized by `Code()` too, with 5 (`SQLITE_BUSY`) as its primary code, by the runner that
sends the write again ([What a runner runs](#what-a-runner-runs)). `mattn/go-sqlite3`'s errors have a `Code` field and
no such method, so with that driver each write is tried once: give its connections a long busy timeout. To tell a busy
database in your own code, ask for the same method: `errors.As` with an `interface{ Code() int }`, whose `Code() & 0xff`
is 5.

An empty result is `sql.ErrNoRows` on every adapter (`pgxexec` maps pgx's own). Every other database error is
returned as the driver reported it, wrapped with `%w` under a `jobs:` or `flywheel:` prefix that names the
call, a busy one that was given up included. Apart from the cases above, which become go-flywheel's own sentinels,
nothing translates one, so go-foundation's `models.ErrDuplicateKey` and the other sentinels of its `models.WrapDBError` never
match. Match go-flywheel's own sentinels (`ErrJobNotFound`, `ErrAlreadyEnqueued`, `ErrRunAlreadyRecorded`, …)
with `errors.Is`, and a driver's own error and its code with `errors.As` (`*pgconn.PgError` and its `Code` on
pgx).

## Using an ORM

An ORM over `database/sql` keeps a `*sql.DB` under its own handle and a `*sql.Tx` under each transaction it
opens, and has a way to reach both. Pass those to `WrapSQL`: the pool once, at start, and a transaction
wherever a call should join it.

```go
// sqlDB is the *sql.DB under your ORM's handle, wrapped once at start: a Beginner and a ConnPinner, its
// dialect detected from the driver.
db := flywheel.WrapSQL(sqlDB) // Migrate, NewClient, RunnerConfig.DB, SchedulerConfig.DB, reads, controls

// tx is the *sql.Tx under a transaction your ORM opened, after your own writes on it. It can't name its driver.
ex := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))
if _, err := flywheel.Insert(ctx, client, SendInvoice{ID: id}, flywheel.InsertOpts{Exec: ex}); err != nil {
    return err // your ORM rolls back
}
if err := flywheel.CancelJob(ctx, ex, staleID); err != nil { // a savepoint in tx
    return err
}
return nil // your ORM commits
```

The ORM still commits or rolls back the transaction it opened; the executor never does. On SQLite, the
transactions the core begins take the write lock whatever the DSN says. Those the ORM begins follow the DSN: put
`_txlock=immediate` in it if they read before they write ([Writers on SQLite](#writers-on-sqlite)).

- **Wrap the `*sql.DB`, not a type the ORM puts in front of it.** An ORM may keep its pool behind a type of its
  own, a prepared-statement cache for one. `WrapSQL` runs statements through any value with `ExecContext`,
  `QueryContext` and `QueryRowContext`, but it begins a transaction only on one whose `BeginTx` returns a
  `*sql.Tx`, and lends `Migrate` a connection for its lock only from a `*sql.DB`. A runner refuses an executor
  that can't begin. To keep such a wrapper, begin through it in [an adapter of your own](#writing-an-adapter).
- **No transaction means a nil `Exec`.** Code that looks for a transaction on its context and finds none
  leaves `InsertOpts.Exec` nil, which is the client's own executor, rather than wrapping a nil `*sql.Tx`.

**What the ORM doesn't see or shape.** The runtime's statements go to the database through the pool, not
through the ORM, and the ORM begins none of their transactions. So nothing set on its handle reaches them:

- **The logger, callbacks and plugins** see none of the statements. To trace them, use the driver: a pgx
  `QueryTracer` sees every statement, on a pgx pool as `ConnConfig.Tracer`, or on a `*sql.DB` opened from a
  `pgx.ConnConfig` with `stdlib.OpenDB`. For jobs rather than statements, use go-flywheel's observers or
  `flywheelotel`. A test that holds or counts the runtime's statements puts a wrapper in front of the pool.
- **A plugin that routes reads to a replica routes nothing.** A read goes to the executor you pass it: to read
  from a replica, wrap a pool opened on the replica and pass that. Keep `WaitForJob` and every write on the
  primary.
- **Error translation** doesn't apply: a database error is the driver's ([Errors and supported
  drivers](#errors-and-supported-drivers)). A replay or bulk batch that loses a race for a `UniqueActiveKey`
  and runs out of reruns returns the driver's unique violation, not the ORM's own error for one; a forced
  retry still returns `ErrAlreadyEnqueued`.
- **The ORM's clock** stamps nothing: a time comes from the database's `now()` on PostgreSQL, from the call's
  clock on SQLite or when the context carries one ([Time](#time)).
- **A setting that turns nested transactions off** changes nothing: a call handed your transaction opens a
  savepoint of its own ([Pools and transactions](#pools-and-transactions)).
- **A context set on the ORM's handle** is not read. Put a clock (`clock.WithClock`) and a request id
  (`ctxutil.WithRequestID`) on the `ctx` you pass each call.

**The audit hook** receives an executor on the control's transaction, not an ORM handle: write your own row
with its `Exec`, and it commits and rolls back with the change. A hook that must write through the ORM needs the
control run inside a transaction the ORM opened: hand the control that transaction's executor, and let the hook
write through the ORM's side of it. Its change, its history entry and your row still commit together. A batched
control (`BulkJobs`, `CancelByParent` and the other `…ByParent` controls) commits each batch on its own when it
runs on a pool; inside your transaction every batch waits for your commit.

**In tests,** `flywheeltest.NewSQLDB(t)` returns the `*sql.DB` of a migrated SQLite file: open the ORM on it as an
existing connection and wrap it with `WrapSQL`, and both see one database. [Testing your
jobs](guides/testing.md#choose-a-database) has the other databases a test can open.

## Writing an adapter

An adapter is any value with the three `Executor` methods, plus optional capabilities: `DialectProvider` on
SQLite, `Beginner` over a pool, `ConnPinner` over a pool that can lend one of its connections, and
`NotificationWaiter` on a connection it lends:

```go
type ConnPinner interface {
    PinConn(ctx context.Context) (PinnedConn, error)
}

type PinnedConn interface {
    Executor
    Beginner
    Close(ctx context.Context) error
}
```

**Implement `ConnPinner` if `Migrate` will run on your adapter against PostgreSQL.** `Migrate` takes a
session-level advisory lock on the connection `PinConn` lends and runs the whole migration there, so two
processes migrating one schema run one after the other. Handed an executor without it, `Migrate` runs without
the lock, and two processes migrating at once can race the same `CREATE TABLE`. Every statement run through
the `PinnedConn`, and every transaction it begins, must use that one connection. `Close` must end the
connection rather than return it to the pool, so nothing the migration left on its session (the lock, should
its release fail; a setting; a statement plan cached before a column was added) reaches another caller, and a
second `Close` must do nothing. `WrapSQL` over a `*sql.DB` and `pgxexec.Wrap` over a `*pgxpool.Pool` work this
way. An adapter over a transaction implements neither `Beginner` nor `ConnPinner`.

**On SQLite, `Begin` must take the write lock.** Begin each transaction with `BEGIN IMMEDIATE`, or with whatever your
driver has for it, both on the pool and on a connection it lends. The runtime's transactions read before they write, so
they need it ([Writers on SQLite](#writers-on-sqlite)), and nothing checks it at run time. The conformance suite below
does, on a pool that can open a second connection.

**Implement `NotificationWaiter` on the `PinnedConn` if a `Wakeups` hub will listen through your adapter.** A hub
with `WakeupsOpts.Listen` runs `LISTEN` on the connection `PinConn` lends, then waits on it:

```go
type NotificationWaiter interface {
    WaitForNotification(ctx context.Context) (*Notification, error)
}

type Notification struct {
    PID     uint32 // the backend that sent it
    Channel string
    Payload string
}
```

`WaitForNotification` blocks until the session receives a notification or `ctx` ends, and a wait that ends with
`ctx` must leave the connection usable: the listener waits with a deadline, then checks the connection with
`SELECT 1`. A connection whose driver cannot wait returns an error satisfying
`errors.Is(err, errors.ErrUnsupported)`, and the hub logs once that it cannot listen. `pgxexec.Wrap` over a
`*pgxpool.Pool` implements it, and so does `WrapSQL` over a `*sql.DB` on the pgx driver
(`github.com/jackc/pgx/v5/stdlib`); `WrapSQL` on any other driver returns `errors.ErrUnsupported`.

The [`flywheeltest/executortest`](../flywheeltest/executortest) package is a conformance suite for an adapter:
transactions that commit and roll back, the write lock a SQLite transaction takes as it begins, collisions and their
holders, every chunk size, JSON, NULLs, timestamps to the microsecond, error mapping, cancellation, and the statement
count. Run it from your adapter's tests with a factory that opens a fresh database:

```go
func TestMyAdapter(t *testing.T) {
    executortest.Run(t, func(t *testing.T) executortest.DB {
        pool := openEmptyDatabase(t) // yours: your driver's pool on a fresh database or schema
        ex := myadapter.Wrap(pool)   // a Beginner
        require.NoError(t, flywheel.Migrate(t.Context(), ex))
        return executortest.DB{
            Dialect: flywheel.DialectPostgres,
            Client:  flywheel.NewClient(ex),
            Pool:    executortest.Handle{Exec: ex},
        }
    })
}
```

The suite package imports only the standard library, `flywheel` and testify. Your factory opens the database
with your own driver, migrates it, and builds the `Client` on an executor; the suite writes through your
adapter and reads back through it. [`flywheeltest`](../flywheeltest) can hand the factory a fresh database to
open: `NewSQLDB` the `*sql.DB` of a migrated SQLite file, and `NewPostgresIsolatedDSN` the DSN of a migrated
PostgreSQL schema of its own, on the server `FLYWHEEL_TEST_DATABASE_URL` names.

On SQLite, each time a statement binds reaches your adapter as text the runtime already formatted
([Time](#time)), and an unset one as `nil`. Pass the values to your driver as they are: the stored text is
then the same as every other adapter's, whatever the driver's own time format.

## Changing the core's SQL

Every statement the core runs is written by hand ([How the core writes SQL](#how-the-core-writes-sql)), so a
change to one changes exactly what reaches the database. These rules keep each change one a reviewer can
verify, not a behavior change hidden in a rewrite:

- **Behavior-preserving.** A refactor sends the same statements and returns the same results and errors. A
  bug found on the way is fixed in a change of its own.
- **The tests are unchanged.** Only test helpers may change in a refactor. A test that needs editing means the
  change altered behavior: stop and find out why.
- **Write out everything a statement relies on; nothing adds it for you:**
  - **soft delete:** a statement that names the `jobs` table spells `deleted_at IS NULL`, or reaches
    soft-deleted jobs on purpose. List each new statement in `TestSoftDeleteInventory`
    ([Soft delete](#soft-delete));
  - **timestamps:** a write states every time it stamps, `updated_at` included, and keeps each value's source and
    zone: now through `dbClock`, so PostgreSQL's `now()` decides unless the context carries a clock, and SQLite binds
    the call's clock; always in UTC ([Time](#time)). A time a pass computes in Go is read once (`dbClock.read`,
    `pinNow`);
  - **defaults:** an `INSERT` that relies on a column default leaves the column out;
  - **row limits:** a read of one row writes `LIMIT 1`, and an `ORDER BY` when which row matters;
  - **lists:** one placeholder per element, the rule above;
  - **locking and conflicts:** row locks on PostgreSQL only, and on a job
    `lockToUpdate`, or `lockToDelete` for a row about to be deleted; each `ON CONFLICT` names its target;
  - **not found:** an empty result is `sql.ErrNoRows` on every adapter, and a branch on it keeps its meaning;
  - **transactions:** open one with `inTx`, on the executor the call received. On a pool it begins a
    transaction; inside a caller's transaction it opens a savepoint (`flywheel_sp_1`, then `flywheel_sp_2`
    inside that), so a failed call rolls back only itself and leaves the caller's transaction usable;
  - **SQLite:** keep every statement's SQLite form, and its timestamp text (`TestSQLiteTimestampsGolden`).
    Bind a time as `time.Time` or `*time.Time`, and run the statement on an executor the core received:
    every one passes through a wrapper that formats those two types on SQLite, and only those (a
    `sql.NullTime` would reach the driver unformatted), while PostgreSQL gets the time value its
    `timestamptz` needs.
- **Count and explain.** Compare the statements each call sends before and after. A counting wrapper around
  the database connection sees every statement, `BEGIN`, `COMMIT` and savepoints included, on both dialects
  (`TestHotPathStatementCounts` is one); pgx's `QueryTracer` counts them on PostgreSQL. `EXPLAIN` any statement
  on the claim, lease or finalize path.

## The schema in SQL files

The runtime's tables are defined by numbered SQL files embedded in the module, one directory per dialect:

```text
internal/core/migrations/
├── postgres/
│   ├── 0001_baseline.sql
│   ├── 0002_leader_election.sql
│   ├── 0003_periodic_policies.sql
│   ├── 0004_continuations.sql
│   ├── 0005_interrupted_attempts.sql
│   ├── 0006_job_expiry.sql
│   └── 0007_keyed_limits.sql
└── sqlite/
    ├── 0001_baseline.sql
    ├── 0002_leader_election.sql
    ├── 0003_periodic_policies.sql
    ├── 0004_continuations.sql
    ├── 0005_interrupted_attempts.sql
    ├── 0006_job_expiry.sql
    └── 0007_keyed_limits.sql
```

- **`0001_baseline.sql`** creates the fifteen tables the runtime had when the files began.
- **`0002_leader_election.sql`** adds `job_leaders`, the lease the Schedulers elect their leader through
  ([What the election runs](#what-the-election-runs)).
- **`0003_periodic_policies.sql`** adds three columns to `job_periodics`, a schedule's overlap and catch-up policies
  (`overlap_policy`, `catch_up_policy`, `max_catch_up`), each `NOT NULL` with a default that keeps an existing schedule
  firing as it did.
- **`0004_continuations.sql`** adds to `jobs` what follows a job (`on_end`), what follows its children (`on_children_end`),
  and the job this one follows (`source_job_id`), and to `job_kinds` what a kind declares (`on_end`): see
  [What runs next](guides/what-runs-next.md). It converts what `barrier_kind` and `barrier_spec` of `jobs` held, and drops
  both.
- **`0005_interrupted_attempts.sql`** adds `interrupted` to `job_stats_hourly`, the attempts of the hour that a shutdown
  stopped, `NOT NULL` with a default of zero.
- **`0006_job_expiry.sql`** adds to `jobs` when a job stops being worth starting (`expires_at`), and to `job_kinds` the
  default a kind gives its jobs for it (`expires_in_ms`). Both are nullable, and `NULL` is no expiry. The index
  `jobs_expiry` holds the waiting jobs that have one, so a database whose jobs have none writes nothing to it.
- **`0007_keyed_limits.sql`** adds [limits](guides/limits-and-admission.md):
  - to `jobs`, the limit a job is under and its key (`limit_name`, `limit_key`), and why, until when and since when a job in the
    state `held` is held (`hold_reason`, `hold_until`, `held_at`). `limit_key` is `NOT NULL` and empty by default. The others
    are nullable, and `NULL` for a job that is under no limit and not held;
  - to `job_kinds`, the limit a kind puts its jobs under (`limit_name`, nullable); to `job_queue_samples`, a count of the held jobs
    (`held`, zero by default); and to `job_nodes`, the release of go-flywheel that a node runs (`runtime_version`, empty for a
    node of an older release);
  - the table `job_limits`, the rules, and `job_keys`, a row for each key in use, which the runtime locks to let the key's
    jobs in;
  - the table `job_key_nudges`. A change of a rule, a `ResumeQueue`, and a transaction of yours that has made room under a
    key each leave a row there. After the commit the runtime looks at the key, or at every key of that limit or queue with jobs
    held, and deletes the row.

  `job_keys.used_from` and `job_key_nudges.wake_at` are for PostgreSQL alone, and always `NULL` on SQLite. On PostgreSQL a
  limit's name and key have the collation `C`, the order of their bytes. Four indexes come with it, `jobs_held`,
  `jobs_limit_held`, `jobs_limit_used` and `job_keys_wake`. A job under no limit is in none of them.

**Two tables of the first file are used by nothing any more,** `limiter_buckets` and `limiter_holds`. v0.53.1 and older releases
keep a limiter in them, and one of their processes that still runs would hold nothing back without them. So no file drops them yet.
This release neither reads nor writes them, and no check asks whether they are there or what they look like. Drop both by hand
once [nothing of such a release runs](UPGRADING.md#replace-a-dblimiter). Otherwise a later release does.

What the files build is held to the expected catalogs generated from them (below).

**The rules for a schema file:**

- **Numbered, with no gaps.** `NNNN_slug.sql`: four digits counting up from `0001`, and a lower-case slug.
  A misnamed or out-of-sequence file fails every `Migrate`.
- **One change on both dialects.** Both directories hold the same file names, so a version means the same
  change on PostgreSQL and on SQLite (`TestMigrationTreesMatchAcrossDialects`).
- **Forward-only, and never edited once released.** There are no down files. A correction is a new file.
  Every change stays additive ([Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database)),
  so a database migrated for a release keeps working with the previous release's binaries. `0004_continuations.sql` is the
  one exception ([The schema](COMPATIBILITY.md#the-schema)).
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

The releases up to v0.50.0 accept version 4 too, and must not run on it: their gap check, the second step below, puts
`barrier_kind` and `barrier_spec` back. [Stop them first](UPGRADING.md#stop-everything-then-migrate).

**What stays declarative.** Indexes stay in `IndexSet` and storage parameters in `StorageParameterSet`,
applied after the files. The index step compares each definition with the catalog, reports or
repairs drift, and can build with `CREATE INDEX CONCURRENTLY`, which can't run inside a transaction; a copy
of an index in a schema file would be a second definition to drift from the first. Storage parameters are
set only when they differ, so a `Migrate` doesn't queue behind autovacuum, and they land after the tables
exist and before they hold rows.

<a name="a-retired-index"></a>**An index that a release replaces is dropped,** by `Migrate` and by `InstallIndexes`, once every
index that `IndexSet` declares is in place. So the new one is there before the old one goes, and a unique key is never free
in between. While any index has drifted, or is invalid, the old one stays. Two are retired, since they don't cover the state
`held`: `jobs_active_key` replaced `jobs_unique_active_key`, and `jobs_expiry` replaced `jobs_expiring`. When a release that
declares the old two migrates the database after this one, it builds them again, which does no harm, and the next `Migrate`
of this release drops them. An index of your own is left alone.

<a name="an-invalid-index"></a>**An index whose build was cut short is finished by the next run** of either call. A
`CREATE INDEX CONCURRENTLY` that ends part-way, by a deadlock, a `statement_timeout` or a killed session, leaves an index that
PostgreSQL calls invalid: every write maintains it, and no query uses it.

- **A unique index is built again in its place,** by `REINDEX INDEX CONCURRENTLY` when the run has `Concurrently`, which
  blocks no one. Without it a plain `REINDEX INDEX` holds the table's writers up for as long as it takes, as a plain build
  does, and the queries that are planned meanwhile too. The invalid index is not dropped for it: it may refuse a duplicate
  already, and goes on doing so until the new one is complete. An index that it replaces stays until then as well.
- **A performance index is dropped and built again,** by a run with `Concurrently`. Another run returns an
  `IndexDriftError` that names the command to use, since nothing but speed is lost until then.
- **A unique index that also has another definition has drifted,** and only `Reconcile` replaces it.

A concurrent rebuild that is cut short itself leaves a second index, named for the first with `_ccnew` or `_ccold` at the
end. The next run that rebuilds the first drops it. If the first is complete already, no run does: drop a second one that
PostgreSQL calls invalid by hand, with `DROP INDEX CONCURRENTLY`, once no `REINDEX` is at work.

**Two installs at the same moment need no lock between them.** Each reads the catalog again when it has done its part, drops a
replaced index only then, and returns `nil` only when every index is in place. PostgreSQL may fail one of two concurrent
builds on a table with `deadlock detected`. Run that install again, and it completes what is missing.

**The expected catalogs.** Beside the files, the module embeds what each file leaves in the database's
catalog, one JSON file per schema file under the same name:

```text
internal/core/catalogs/
├── postgres/
│   ├── 0001_baseline.json
│   ├── 0002_leader_election.json
│   ├── 0003_periodic_policies.json
│   ├── 0004_continuations.json
│   ├── 0005_interrupted_attempts.json
│   ├── 0006_job_expiry.json
│   └── 0007_keyed_limits.json
└── sqlite/
    ├── 0001_baseline.json
    ├── 0002_leader_election.json
    ├── 0003_periodic_policies.json
    ├── 0004_continuations.json
    ├── 0005_interrupted_attempts.json
    ├── 0006_job_expiry.json
    └── 0007_keyed_limits.json
```

Each lists the runtime's tables as the catalog reads them back once the files up to that one are applied: every column
in order, with its type as the catalog spells it (`int8`, `timestamptz`, `jsonb` on PostgreSQL; the declared type on
SQLite), whether it is `NOT NULL`, its default as read back (`'{}'::jsonb`), PostgreSQL's length, time precision and
collation, and each table's primary key. `InspectSchema`, `Migrate`'s gap check and the runtime's startup check compare a
database with the last one's; `SchemaDiff` compares it with the first's, and leaves out a column that a later file
drops when the table already has a column a later file adds. The catalogs are generated, never written by hand:
`TestExpectedCatalogsMatchTheSchemaFiles` and its PostgreSQL mirror apply the files to a scratch database, read its
catalog, and require the JSON to match, and with `FLYWHEEL_UPDATE_GOLDEN=1` they write it instead. They sit outside
`migrations/`, so that directory holds SQL alone.

**The migration lock.** On PostgreSQL, handed an executor that is a `ConnPinner` (`WrapSQL` over a `*sql.DB`,
`pgxexec.Wrap` over a `*pgxpool.Pool`), `Migrate` runs on one connection the pool lends, which holds a
session-level advisory lock for the current schema throughout, so two processes migrating one schema run one
after the other and the second finds nothing to do. It then ends that connection rather than return it to the
pool ([Writing an adapter](#writing-an-adapter)). Handed any other executor, a transaction or an adapter
without `ConnPinner`, it migrates without the lock: on your transaction, each file is a savepoint in it, and
serializing the callers is yours. SQLite has no such lock. Of two processes that migrate one file at the same moment, one
can fail on a table or a column that the other just added: run `Migrate` again, and it finds the work done.

**What `Migrate` runs, in order:**

1. **The schema files.** A fresh database, one with neither `job_schema_migrations` nor any of the runtime's
   tables (tables of your own don't count), gets every file. A versioned one gets the checksum check, then
   the files it hasn't recorded. One with the tables but no recorded version is refused with
   `ErrSchemaUnversioned`, before anything changes ([below](#a-database-without-a-version-table)).
2. **The repairs.** One catalog query reads the tables' columns. Two things are put right from it, and an up-to-date
   database needs neither:

   *A gap.* Any table or column the last expected catalog declares and the database lacks is added: a table with a
   `CREATE TABLE`, a column with `ALTER TABLE … ADD COLUMN`, each with its type, `NOT NULL` and default, and each table's
   additions in one transaction, under `SET LOCAL lock_timeout` when `MigrateOpts.LockTimeout` is set. This is the repair
   for a table or column dropped by hand, which `ErrSchemaOutdated` tells an operator to run `Migrate` for.
   A missing column that can't be added in place (a `NOT NULL` column without a default, or a primary-key
   column) stops it with a `SchemaIncompatibleError` before it adds any. A type, default or nullability
   difference is left alone here; `InspectSchemaWithOptions` reports it. `TestCatalogDDLRebuildsTheBaseline`
   proves the generated statements build exactly what the first file builds.

   *What an older release put back.* When `jobs` has `barrier_kind` again, the statements of `0004_continuations.sql`
   that convert the two old columns and drop them run once more, in one transaction. They change what the older release
   wrote and no other job. On PostgreSQL the transaction starts with an `ACCESS EXCLUSIVE` lock on `jobs`, under
   `LockTimeout` when it is set. A runner may be ending the last child of such a barrier at that moment, and the one that
   comes second then sees what the first did. A failure leaves the columns and the jobs as they were
   (`TestMigrateRepairsAfterAnOlderRelease`).
3. **The stored times, on SQLite.** Any time in another zone or format than the stored one is rewritten in UTC
   ([Time](#time)).
4. **The storage parameters.**
5. **The indexes.**

On an up-to-date database every step only reads: the version table, one catalog query for the columns, and
the storage parameters and indexes. No transaction is opened, and on SQLite no write lock is taken, so a
command that migrates on every run never waits on a long-running process writing to the same file. On SQLite
the third step reads every table through to find nothing to rewrite, so its cost grows with the database:
around a third of a second for 100,000 jobs on a busy laptop.

**Cancelling it.** `Migrate` gives up when its context ends, also while it waits for the migration lock, and keeps the
steps it committed; the next `Migrate` with the same options carries on from them. On PostgreSQL the statement in
flight is cancelled, except the concurrent build of a correctness index, which finishes: cut short, it would leave an
[invalid unique index](#an-invalid-index), which may let a duplicate in until the next `Migrate` has built it again. That
build waits for the transactions already open in the database, so a long one delays the stop; a log line names the index,
and ending that transaction lets it finish. `Migrate` then returns the cancellation, and starts no other build. On SQLite the
statement in flight finishes and the next one doesn't start, because cancelling a statement can close its connection, and an
in-memory database goes with it.

## A database without a version table

`Migrate` returns `ErrSchemaUnversioned` when it finds any of the runtime's tables but no `job_schema_migrations`, or
an empty one: it can't tell which files the database already holds. Nothing has changed. What to do depends on who
owns the schema:

- **`Migrate` owns it.** v0.43 or an older release migrated the database last, before the version table
  existed. Open it once with v0.47.0, which compares the tables, adds what they lack and records the files they
  hold, then upgrade. If `job_schema_migrations` is there but empty, drop it first, or v0.47.0 takes the
  database for a new one. On SQLite, stop every older process first ([Time](#time)):

  ```bash
  go run github.com/mrz1836/go-flywheel/cmd/flywheel@v0.47.0 migrate --config flywheel.yaml
  ```

  or, in a program that calls `flywheel.Migrate`, run it once built with v0.47.0. Any release from v0.44.0 on
  has already recorded its files, so a database one of those migrated needs nothing.
- **Your own migration tool owns it.** The database is as it should be, and `Migrate` is the wrong call: apply
  the schema files with your tool ([Host-owned
  install](INTEGRATING.md#host-owned-install-your-migration-tool)). The runtime never needs the version table.
  To hand the schema over to `Migrate`, see [Switching modes](INTEGRATING.md#switching-modes).

If v0.47.0 stops with a `SchemaIncompatibleError`, a column differs in a way it doesn't change in place;
[the runbook](RUNBOOK.md#symptom-migrate-refuses-an-incompatible-schema) has the fix for each type.

## Comparing a database with the schema files

`InspectSchema`, `InspectSchemaWithOptions`, `SchemaDiff`, `flywheel doctor`, `Migrate`'s gap check and the
startup checks compare the tables' columns and primary keys, read from the catalog, with an expected catalog.
The comparison itself changes nothing. A catalog read that fails is an error, never a verdict that the tables
are missing.

**What counts as a difference.** Never: a table, column, index or constraint the runtime doesn't declare, except the
two columns below that an older release can put back;
the order of the columns, since a column a later release added comes last; whether a primary-key column is
declared `NOT NULL`, which PostgreSQL implies and SQLite records either way; and, on SQLite, the case of a
type's name (`json` for `JSON`), which SQLite ignores. Everything else is compared,
and each difference is compatible, when the runtime's SQL works on it unchanged, or incompatible:

| Difference | Verdict | Why |
|---|---|---|
| `varchar` without a length where the runtime declares `text` (PostgreSQL) | compatible | the same type by another name |
| another collation than `C` on a limit's name or key (PostgreSQL) | compatible | the runtime puts them in order itself, and compares them only for equality |
| a nondeterministic collation there, one that ignores case say | incompatible | two keys that it calls equal would share one budget |
| `uuid`, or `varchar(n)` with n ≥ 36, on an id column (PostgreSQL) | compatible | the runtime writes UUIDv7 strings there and compares them only for equality and order, and a UUIDv7's text order matches its byte order |
| `uuid` on some of `jobs.id`, `job_runs.id`, `job_runs.job_id`, `job_run_finishes.run_id` but not all | incompatible | the runtime joins these to one another, and PostgreSQL has no operator between `uuid` and `text` |
| a default on a column the runtime declares `NOT NULL` without one, such as `gen_random_uuid()` on `jobs.id` | compatible | the runtime always writes the column, so the default is never used |
| on SQLite, a declared type with the same affinity (`BOOLEAN` for `numeric`, `TIMESTAMP` for `datetime`, `BIGINT` for `integer`, `VARCHAR(255)` for `text`) | compatible | a declared type sets only the conversion SQLite applies on write |
| on SQLite, TEXT affinity for `datetime` or `JSON`; INTEGER for `numeric`; NUMERIC for `integer`; NUMERIC (`UUID`) on an id column | compatible | none of them changes what the runtime writes: times and JSON as text, booleans as 0 and 1, integers, and ids as text |
| `json` where the runtime declares `jsonb` | incompatible | job queries, counts and bulk actions filter with `@>` and `<>`, which `json` lacks, and the explorer's GIN index needs `jsonb` |
| `timestamp` without a time zone, or a precision below 6 | incompatible | the runtime binds some times in the process's zone, so processes in different zones would order jobs wrongly; a lower precision rounds the times the runtime wrote, so comparing them with the times it binds (a lease's expiry, a cursor's position) can come out differently |
| `integer` or `smallint` where the runtime declares `bigint` | incompatible | the Unix-second columns overflow in 2038, and durations in milliseconds past 24.9 days |
| `varchar(n)` on a column that is not an id, `uuid` on one that is not, or any other type | incompatible | a longer value fails its write, or a non-UUID one does |
| `barrier_kind` and `barrier_spec` on `jobs`, beside a column that `0004_continuations.sql` adds | obsolete, and nothing starts | an older release has migrated the database since, and may still run on it: it ends jobs without enqueueing what follows them. `Migrate` converts and drops both |
| a missing or different default (after the casts PostgreSQL adds, and reading SQLite's `false` as `0`) | incompatible | some inserts leave the column out and rely on the default: `job_periodics.recent_jobs`, `job_runs.enqueued_children` and `superseded`, and every column a previous release's binaries don't know |
| a default on a nullable column the runtime declares without one | incompatible | the runtime's inserts leave such columns out and rely on `NULL`: a default on `deleted_at` would soft-delete every new job |
| `NULL` where the runtime declares `NOT NULL`, or the reverse | incompatible | a read that expects a value fails on `NULL`, and an insert that leaves the column out fails on `NOT NULL` |
| a different primary key | incompatible | the claim, the finish feed and the rollups rely on each key's uniqueness and order |
| on SQLite, any other change of affinity (`TEXT` for `integer`, `REAL`, `BLOB`) | incompatible | SQLite would store the runtime's values in another form |

**The id columns** are `jobs.id`, `jobs.parent_job_id`, `jobs.source_job_id` and `jobs.lease_token`; `job_runs.id` and `job_id`;
`job_periodics.id`; `job_audit.id`; `job_nodes.id`; `job_run_finishes.run_id`;
`job_run_logs.run_id` and `job_id`; `job_stats_hourly.slowest_run_id`; and
`job_error_groups_hourly.first_run_id` and `last_run_id`. `job_audit.target_id` is not one: it also holds
queue names and schedule slugs. Nor is `job_leaders.holder`: it holds a node's id or one a Scheduler mints,
and nothing joins it to another table. When `jobs.id`, `job_runs.id`, `job_runs.job_id` and
`job_run_finishes.run_id` are all `uuid`, `Migrate`'s gap check and `SchemaDiff` add a missing column that holds
a job's or a run's id as `uuid` too. One behavior differs on `uuid`: a read by a malformed id (`flywheel jobs
inspect not-an-id`) fails with the database's error instead of reporting the job not found.

There is no option to accept an incompatible difference. Each one changes how the runtime behaves: a filter
that fails, times that sort wrong, a number that overflows, an insert that fails. The fix is the host's own
DDL, and [the runbook](RUNBOOK.md#symptom-migrate-refuses-an-incompatible-schema) gives it for each type.

**Inspecting without migrating.** `InspectSchema` reports the missing tables and columns, and the ones an older
release has put back (`SchemaDriftObsolete`), from the same catalog query and the last expected catalog.
`InspectSchemaWithOptions` with `Strict` also reports each type, default, nullability and primary-key difference, with
`Compatible` set by the table above. Neither needs `job_schema_migrations`, so both serve a host-owned schema too. The
startup check a Runner, a Scheduler and a Node run is the same comparison, over only the tables each one writes, and
stops with `ErrSchemaOutdated` on a gap or an obsolete column. A Node reads the catalog once as it starts, for its
runners and its Scheduler too, where they share its first runner's database handle and the database lacks nothing.
Each reads it for itself where it lacks something, on any other handle, and when `AddRunner` adds a runner to a
running node. Give every runner and the Scheduler one executor, or `WrapSQL` over one `*sql.DB`: on
a small server, a read for each of a dozen runners at once can take every CPU for seconds. `flywheel serve` and
`flywheel doctor` look for an obsolete column before they migrate, and stop with the same error rather than convert it
under a release that may still run.

## How the schema ships

The schema files are published, for a host whose own migration tool owns the database, in three forms. All
are generated from what `Migrate` applies, so none can drift from it:

| Form | What it holds | For |
|---|---|---|
| `Migrations(dialect)` | the schema files as a flat `fs.FS`, `NNNN_slug.sql` in apply order, byte for byte: each file's SHA-256 is the checksum `Migrate` records | a migration tool that applies versioned files, or a runner of your own |
| `flywheel schema export --format plain\|goose\|golang-migrate --dir <path>` | the same files, named and annotated the way the tool reads them: `-- +goose Up` for goose, `NNNN_slug.up.sql` for golang-migrate, no down files | vendoring them into a migration directory of their own |
| `SchemaSQL(dialect)`, `flywheel schema sql` | one script: every file in order, then `StorageParameterSet`'s statements, then `IndexSet`'s, each ending with a semicolon | a tool that compares a desired state with a database, a check in CI, or a scratch database |

The files hold the tables alone, as they do for `Migrate`. A host-owned install applies them with its tool,
then `InstallStorageParameters` and `InstallIndexes` at every deploy, which bring what the files leave out
([Upgrading an existing database](INTEGRATING.md#host-owned-install-your-migration-tool)).
`TestMigrationsFSMatchesEmbeddedFiles` and `TestSchemaSQLBuildsTheSameDatabase`, on both dialects, require
the files applied by a plain loop, and the script run whole, to build the catalog `Migrate` builds; and
`TestSchemaFilesSplitAtLineEnds` holds every file to goose's rule for splitting a file without annotations:
a statement ends at a semicolon that ends a line, and no comment line sits inside one.

**The version table is `Migrate`'s alone.** A host-owned database has no `job_schema_migrations`: its tool
keeps its history in a table of its own, under another name. Only `Migrate` and `SchemaVersion` read the
version table; the startup checks and `InspectSchema` read the catalog, so
`TestHostOwnedInstallNeverNeedsTheVersionTable` runs a Node, a Runner and a Scheduler end to end on a database
built from the files with no version table at all.

**From before the files.** `SchemaDiff(ctx, db)`, and `flywheel schema diff`, return the statements that
bring a database's tables to the first schema file without running them. A host whose tool owns a database from
before the files runs them, records the first file as applied in its tool and applies the files after it
([Moving an existing database onto the files](INTEGRATING.md#moving-an-existing-database-onto-the-files)).
An incompatible difference ([above](#comparing-a-database-with-the-schema-files)) fails it with a
`SchemaIncompatibleError`, and an obsolete column with `ErrSchemaOutdated`, which says what to do about it.
