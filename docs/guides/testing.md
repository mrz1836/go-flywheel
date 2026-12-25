<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Testing your jobs

How to prove, in an ordinary Go test, that your code enqueued the right job, and that your worker does the right thing
with it. Also how to choose the database those tests run on. The helpers are in the package
`github.com/mrz1836/go-flywheel/flywheeltest`.

<br>

## Contents

- [Check what was enqueued](#check-what-was-enqueued)
- [Run one job](#run-one-job)
- [Choose a database](#choose-a-database)

<br>

## Check what was enqueued

**`RequireEnqueued` fails the test unless exactly one job is the one you describe.** It takes the job's arguments, and
the insert options you care about. This test is complete but for its `package` line:

<!-- snippet:check-enqueued -->
```go
import (
    "context"
    "testing"

    flywheel "github.com/mrz1836/go-flywheel"
    "github.com/mrz1836/go-flywheel/flywheeltest"
)

// EmailInvoice is the job: its arguments, and the kind that names it.
type EmailInvoice struct {
    InvoiceID int `json:"invoice_id"`
}

func (EmailInvoice) Kind() string { return "email_invoice" }

// ApproveInvoice is the code under test. db is the pool, or a transaction.
func ApproveInvoice(ctx context.Context, client *flywheel.Client, db flywheel.Executor, id int) error {
    // ... mark the invoice as approved, on db ...
    _, err := flywheel.Insert(ctx, client, EmailInvoice{InvoiceID: id}, flywheel.InsertOpts{
        Queue: "mail",
        Exec:  db,
    })
    return err
}

func TestApproveInvoiceEmailsTheCustomer(t *testing.T) {
    db := flywheeltest.NewDB(t) // a new, empty SQLite database
    client := flywheel.NewClient(db)

    if err := ApproveInvoice(t.Context(), client, db, 42); err != nil {
        t.Fatal(err)
    }

    flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
}
```

The check reads the `jobs` table, as a runner will, so it proves what was stored, not only that a function was called.
No runner is needed. A job counts whatever became of it, so the check also works after the job has run, but a deleted
job does not count.

Two jobs that match fail the test too, because a job enqueued twice is usually a bug.

### When a check fails

The failure shows what was enqueued instead. Here the code enqueued one email for another invoice, and one on the wrong
queue:

```text
no "email_invoice" job matches
  want  args {"invoice_id":42}   queue mail
  found 2 jobs of this kind, the closest first:
    01a2aef1-6422-781a-b882-2ef5eb983926  available  args {"invoice_id":42}   queue default
        queue: got default, want mail
    01a2aef1-63f2-7bfe-b8a2-ba0eeca2ccd1  available  args {"invoice_id":41}   queue mail
        args.invoice_id: got 41, want 42
  jobs of other kinds: archive_invoice (1)
```

- **`want`** is what the test asked for: the arguments, then each option it set.
- **Each job** of the same kind has its id, its state, its arguments and its queue. Below it is what differs: the first
  difference in the arguments, and every option that is wrong. An argument is named by its path, so `args.items[2].sku`
  is a field of the third item.
- **The closest job comes first:** one with the right arguments, or else the one that differs in the least.
- **Jobs of other kinds,** and deleted jobs, are only counted.

At most ten jobs are shown, and 500 bytes of each one's arguments. When there is no job of the kind at all, the message
says what there is:

```text
no "email_invoice" job was enqueued
  want  args {"invoice_id":42}   queue mail
  the jobs table is empty
  a job enqueued in a transaction that is still open is seen only through it: if yours is, pass the transaction as db
```

The jobs table is empty when the code returned before it enqueued anything, when it enqueued on another database, or
when its transaction is still open. The last one has [its own section](#in-a-transaction).

### What is compared

**The arguments must be equal,** compared as JSON values, because that is how they are stored:

- The order of the keys, the spaces, and the way a number is written make no difference. A large integer is compared
  exactly.
- A nil slice is `null` and an empty one is `[]`, so they differ. The same moment in two time zones is two texts, so those
  differ too: use UTC in both places.
- A field that JSON leaves out is neither stored nor compared: one that isn't exported, or one with the tag `json:"-"`.
  The worker never receives it. If such a field is set and nothing else is stored, the check fails and names it, because
  any job of the kind would match.

**An option is compared only if you set it.** A field you leave zero in `InsertOpts` can have any value on the job:

| Option you set | The job matches when |
|---|---|
| `Queue`, `Priority`, `MaxAttempts`, `ExecutorClass`, `UniqueKey`, `UniqueActiveKey`, `Parent` | it has the same value |
| `Timeout` | it has the same timeout, in whole milliseconds, which is how it is stored |
| `ScheduleAt` | it is due at the same time, to the microsecond |
| `Tags` | it has every tag you name. It may have more |
| `Metadata` | it has every key you name, with an equal value. It may have more |
| `RequestID` | it was enqueued under this request id |
| `Exec` | never: leave it nil. It says where to write a job. To say where to look, pass the transaction as `db` |

- **Build the `Client` in the test as your program does.** What is compared is the stored job. The [worker's
  defaults](deploys-and-kinds.md#worker-defaults) are on it only if the client has `ClientOpts.Registry`, and [an insert
  hook's metadata](enqueueing.md#tags-metadata-and-who-enqueued-a-job) only if it has `ClientOpts.InsertHook`.
- **Check `MaxAttempts`, `Priority` and `ScheduleAt` before the job runs.** The job is compared as it is now, and a retry,
  a snooze or a [job control](job-controls.md) may have changed those three.

**`RequireEnqueued` returns the job,** for everything the options can't say. Code that enqueues a job for tomorrow reads
the clock itself, so a test can't name the exact time. It can check that the time is about right:

<!-- snippet:read-one -->
```go
job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 7}, flywheel.InsertOpts{})
if wait := job.ScheduledAt.Sub(job.EnqueuedAt).Hours(); wait < 23 || wait > 25 {
    t.Errorf("the email is due %.1f hours after it was enqueued, want about 24", wait)
}
```

The returned `EnqueuedJob` has the fields of [`GetJob`](finding-jobs.md#listing-jobs)'s result, and `Args`, the decoded
arguments. The JSON they were stored as is `job.JobDetail.Args`. The state is a string, so compare it with one:
`job.State == string(flywheel.StateAvailable)`.

### In a transaction

Code that enqueues [in your transaction](../DATABASE.md#enqueueing-in-your-transaction) writes a job that nobody else can
see until the commit. The `db` you pass decides whose view you check. Pass the transaction to see the job before the
commit. Pass the pool to prove that nobody else sees it yet:

<!-- snippet:check-transaction -->
```go
func TestApproveInvoiceEmailsNobodyBeforeTheCommit(t *testing.T) {
    ctx := t.Context()
    db := flywheeltest.NewDB(t)
    tx, err := db.(flywheel.Beginner).Begin(ctx)
    if err != nil {
        t.Fatal(err)
    }
    defer func() { _ = tx.Rollback(ctx) }()

    if err := ApproveInvoice(ctx, flywheel.NewClient(db), tx, 42); err != nil {
        t.Fatal(err)
    }
    flywheeltest.RequireEnqueued(t, tx, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{}) // tx sees its own job
    flywheeltest.RequireNotEnqueued[EmailInvoice](t, db)                                    // nobody else does yet

    if err := tx.Commit(ctx); err != nil {
        t.Fatal(err)
    }
    flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{}) // now everybody does
}
```

`RequireNotEnqueued` fails if there is any job of the kind, whatever its arguments, and shows the jobs it found. To rule
out one job and allow others of its kind, look through [`Enqueued`](#several-jobs-or-some-of-the-arguments).

The executor of a pool, such as the one `NewDB` returns, can begin a transaction: that is what `flywheel.Beginner` says.
If your code takes a transaction of your own, wrap it for the check as you do for the insert. On a pgx transaction, that
is `pgxexec.Wrap(tx)`. A `*sql.Tx` can't tell which database it is on, so on SQLite, say it:

<!-- snippet:own-transaction -->
```go
sqlDB := flywheeltest.NewSQLDB(t) // a *sql.DB
tx, err := sqlDB.BeginTx(ctx, nil)
if err != nil {
    t.Fatal(err)
}
defer func() { _ = tx.Rollback() }()
db := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite))
```

### Several jobs, or some of the arguments

**`Enqueued` returns every job of a kind,** oldest first, with its arguments decoded. Use it to count jobs, to check their
order, or to look at some of the arguments and not the rest:

<!-- snippet:read-all -->
```go
jobs := flywheeltest.Enqueued[EmailInvoice](t, db)
if len(jobs) != 2 {
    t.Fatalf("got %d emails, want 2", len(jobs))
}
if first := jobs[0].Args.InvoiceID; first != 7 {
    t.Errorf("the first email is for invoice %d, want 7", first)
}
```

### Limits

- **The kind comes from the type.** `Enqueued` and `RequireNotEnqueued` are given no arguments, so they call `Kind` on a
  zero value of the type you name. Name the type the job is enqueued with, not an interface.
- **A pool of one connection can block.** While a transaction holds the only connection (`SetMaxOpenConns(1)`), a check
  on the pool waits for it, and the test hangs. The databases below allow several connections.
- **Arguments that don't decode fail `Enqueued`,** since the job's worker could not read them either. The message shows
  the arguments and the error.

<br>

## Run one job

**`Work` enqueues a job, runs it once, and returns what happened.** The job runs the way your runner runs it in
production: its arguments are decoded, your middleware wraps the worker, the timeout applies, and a panic is recovered.
When `Work` returns, the attempt is over, so there is nothing to wait for.

Give `New` the config your program builds its runner from, on the test's database. This test proves that an email is
retried when the mail server is down:

<!-- snippet:run-one -->
```go
// EmailInvoiceWorker is the job's worker. Send reaches the mail server, or stands in for it in a test.
type EmailInvoiceWorker struct {
    Send func(ctx context.Context, invoiceID int) error
}

func (EmailInvoiceWorker) Kind() string { return "email_invoice" }

func (w EmailInvoiceWorker) Work(ctx context.Context, job *flywheel.Job[EmailInvoice]) (flywheel.Result, error) {
    return flywheel.Result{}, w.Send(ctx, job.Args.InvoiceID)
}

// RunnerConfig is the config the program builds its runner from.
func RunnerConfig(db flywheel.Executor, worker EmailInvoiceWorker) flywheel.RunnerConfig {
    registry := flywheel.NewRegistry()
    flywheel.Register(registry, worker)
    return flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"mail"}}
}

// serverDown is the error of a mail server that is down.
type serverDown struct{}

func (serverDown) Error() string { return "connection refused" }

func TestEmailInvoiceIsRetriedWhenTheServerIsDown(t *testing.T) {
    db := flywheeltest.NewDB(t)
    worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return serverDown{} }}
    env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})

    got := flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})

    got.Require(t, flywheel.StateRetryable)
}
```

**An attempt that fails doesn't fail the test.** You say how it should end, by the state it should leave the job in:

| The worker | The job is then |
|---|---|
| returned no error | `StateSucceeded` |
| returned an error, panicked, or ran out of time | `StateRetryable` |
| did so on the last attempt, or returned an error that is [not retried](workers-and-concurrency.md#what-an-error-does-to-a-job) | `StateDiscarded` |
| returned `flywheel.Snooze` | `StateScheduled` |
| returned `flywheel.Cancel` | `StateCancelled` |

An `Env` differs from your runner in three ways. It runs one job at a time, whatever `Concurrency` says. It doesn't ask
the `Limiter`. If the config has no `Logger`, the log goes to the test's output, which `go test` shows when the test fails.

### When the job ends in another state

`Require` says what the attempt did, and what that did to the job. This is what the test above prints if it wants
`StateSucceeded`:

```text
job 01a2af05-354b-700f-b4cd-bd215eed8749 (email_invoice) is retryable, want succeeded
  attempt 1 of 25 failed: transient: connection refused
  next due 2026-03-02 09:00:01 UTC, in 1.034s
```

- **The attempt** has its number, how many the job may have, the [class of its
  error](workers-and-concurrency.md#what-an-error-does-to-a-job), and the error.
- **A retry or a snooze** says when the job is due again. The delay of a retry is partly random, so check the state, not
  the exact time.
- **A panic** adds its stack, down to your worker.
- **A discarded job** says why it is not retried: the kind of error, arguments that don't decode, or no attempts left.
- **A kind without a worker** is named. Usually the worker isn't registered in the config you gave `New`.

### What came back

| Field of the attempt | What it holds |
|---|---|
| `Job` | The job after the attempt, with the fields of [`GetJob`](finding-jobs.md#listing-jobs)'s result |
| `Run` | The attempt as stored: its outcome, its error, its output |
| `Result` | What the worker returned, with its follow-ups |
| `Err` | The error the worker returned, so `errors.Is` works on it, or the one made of its panic |

A follow-up is a job like any other, so check it with [`RequireEnqueued`](#check-what-was-enqueued). It stays where it is
until you run it too.

### A job your code enqueued

**`RunJob` runs a job that is there already.** This test goes the whole way, from the approval to the email:

<!-- snippet:run-enqueued -->
```go
func TestApprovedInvoiceIsEmailed(t *testing.T) {
    var emailed int
    worker := EmailInvoiceWorker{Send: func(_ context.Context, invoiceID int) error {
        emailed = invoiceID
        return nil
    }}
    db := flywheeltest.NewDB(t)
    env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})

    if err := ApproveInvoice(env.Context(), flywheel.NewClient(db), db, 42); err != nil {
        t.Fatal(err)
    }
    job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{})
    env.RunJob(job.ID).Require(t, flywheel.StateSucceeded)

    if emailed != 42 {
        t.Errorf("invoice %d was emailed, want 42", emailed)
    }
}
```

Only that job runs, even when others are due before it. The test fails, with the reason, if your runner could not take
the job now: it is finished or paused, it is due later, or it is on a queue the runner doesn't serve.

### The clock

**An `Env` has a clock of its own, which stands still while a job runs.** Every time the runtime stores comes from it. By
default it follows the real time, and you can ignore it.

To choose the time, set `Start`, and pass `env.Context()` to the code that enqueues. The context carries the clock:

<!-- snippet:run-at -->
```go
env := flywheeltest.New(t, flywheeltest.Config{
    Runner: RunnerConfig(db, worker),
    Start:  start, // a time.Time, such as 9:00 on 2 March 2026
})
if err := ApproveInvoice(env.Context(), client, db, 42); err != nil {
    t.Fatal(err)
}
job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{ScheduleAt: &start})
got := env.RunJob(job.ID)
if !got.Run.StartedAt.Equal(start) {
    t.Errorf("the job ran at %s, want %s", got.Run.StartedAt, start)
}
```

Code that enqueues on another context uses the real time. Its job is then due in the `Env`'s future, and the failure
says so:

```text
jobs: job 01a2af05-36d5-7a16-b788-88f1af573298 is due in 24h0m0s, at 2026-03-03 09:00:00 UTC
  it was enqueued by another clock, at 2026-03-03 09:00:00 UTC, after the Env's 2026-03-02 09:00:00 UTC: pass env.Context() to the code that enqueues it
```

`env.Now()` returns the clock's time. `time.Now()` in your own code is still the real time.

### What an `Env` can't do

- **Shorten real time.** A timeout, `time.Sleep` and a network call in a worker take as long as they take. To test a
  timeout, give the job a short one: `flywheel.InsertOpts{Timeout: 20 * time.Millisecond}`. The duration a run records
  is zero, because the clock stands still.
- **Run a job before its transaction commits.** No runner sees it until then. So `Work` refuses `InsertOpts.Exec`: enqueue
  the job in your transaction, commit, and pass its id to `RunJob`.
- **Outlive a failure in the worker.** A worker runs on the test's goroutine, so `t.Fatal` in it ends the test in the
  middle of the attempt. Return an error from the worker instead, and check it in the test.
- **Serve several tests.** It fails the test that `New` was given, so make one for each subtest. It can't be used in
  `t.Cleanup`, or from two goroutines.
- **Find a race.** Jobs run one at a time. To test what happens when several run at once, start a real
  [`Node`](nodes-and-queues.md).

<br>

## Choose a database

**Start with `NewDB`, a new SQLite database for each call.** It needs no server and is ready in a few milliseconds. It is
a file in the test's temp directory, with the runtime's tables in it, and it is removed when the test ends.

| Helper | What it gives the test |
|---|---|
| `NewDB(t)` | A SQLite database, ready to pass to a `Client`, a `Runner` or a `Node` |
| `NewSQLDB(t)` | The same database as a `*sql.DB`, for code that takes one, such as an ORM. Wrap it with `flywheel.WrapSQL` for the checks |
| `NewBareSQLite(t)` | A SQLite database without the runtime's tables, to test your own migrations |
| `NewPostgresIsolatedDB(t)` | A new schema in your PostgreSQL server, with the runtime's tables in it |
| `NewPostgresIsolatedDSN(t)` | The address of such a schema, for code that opens its own connection |

If your tests already open a database of their own, use that one. Every check takes any executor, so all it needs is the
runtime's tables ([Schema setup](schema-setup.md)).

**A SQLite database takes one write transaction at a time.** While a transaction is open, a second one, or a write on the
pool, waits five seconds and then fails with `database is locked`. If a test fails that way, pass the open transaction to
the code under test, or commit it first. Reading on the pool is fine at any time.

**Use PostgreSQL when your production database is PostgreSQL** and the code under test runs SQL of its own, or several
transactions at once. Only the line that opens the database changes:

```go
db := flywheeltest.NewPostgresIsolatedDB(t)
```

It needs a PostgreSQL 18 server on which it can create schemas, such as this one:

```bash
docker run -d --name jobs-test -e POSTGRES_PASSWORD=jobs -p 5432:5432 postgres:18-alpine
export FLYWHEEL_TEST_DATABASE_URL="postgres://postgres:jobs@localhost:5432/postgres?sslmode=disable"
go test ./...
```

Each call creates a schema of its own and drops it when the test ends, so tests can run in parallel and never see each
other's jobs. Two environment variables control it:

| Variable | What it does |
|---|---|
| `FLYWHEEL_TEST_DATABASE_URL` | The address of the server. Without it, a test that needs PostgreSQL is skipped |
| `FLYWHEEL_REQUIRE_POSTGRES` | Set it to `1` in CI, and a missing address fails the test instead of skipping it. Otherwise a mistake in the CI config would skip those tests, and nobody would notice |

`go test` prints `ok` for a package whose tests were all skipped. Run it with `-v` to see which ones were.

A test that runs a [`Node`](nodes-and-queues.md) can wait for a job with `WaitForJobState`, which fails at once if the job
ends in another state. The [package
documentation](https://pkg.go.dev/github.com/mrz1836/go-flywheel/flywheeltest) has an example, and every helper.

<br>

---

**Next: [Observability](observability.md)** · [All documentation](../README.md) · Related: [Enqueueing](enqueueing.md), [Workers and concurrency](workers-and-concurrency.md), [Schema setup](schema-setup.md)
