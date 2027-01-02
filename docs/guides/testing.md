<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Testing your jobs

How an ordinary Go test answers three questions:

- Did my code enqueue the right job?
- Does my worker do the right thing with it?
- Does the retry, or the schedule, happen when it should?

The tests run on a real database, a new SQLite file unless you choose another, and none of them has to sleep. The helpers
are in the package `github.com/mrz1836/go-flywheel/flywheeltest`.

<br>

## Contents

- [Check what was enqueued](#check-what-was-enqueued)
- [Run one job](#run-one-job)
- [Move time](#move-time)
- [What an `Env` can't do](#what-an-env-cant-do)
- [Choose a database](#choose-a-database)
- [Test with a real node](#test-with-a-real-node)

The first two sections each open with a complete test, which is enough to start with. The details come after it.

<br>

## Check what was enqueued

**`RequireEnqueued` fails the test unless exactly one job is the one you describe,** by its arguments and the insert
options you care about. This file is complete but for its `package` line. Run `go mod tidy` once, which adds what the
helpers need to your module, and then `go test`:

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
A job counts whatever became of it, so the check also works after the job has run. A deleted job does not count. Two jobs
that match fail the test too, because a job enqueued twice is usually a bug.

**`RequireNotEnqueued` fails if there is any job of a kind,** whatever its arguments, and shows the jobs it found. Name the
job's type in brackets, as in `RequireNotEnqueued[EmailInvoice]`, and pass `t` and `db`. To rule out one job and allow
others of its kind, look through [`Enqueued`](#several-jobs-or-some-of-the-arguments).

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

Below each job is what differs: the first difference in the arguments, and every option that is wrong. An argument is named
by its path, so `args.items[2].sku` is a field of the third item. The closest job comes first: one with the right
arguments, then the one with the fewest differences, then the newest. At most ten are shown.

When there is no job of the kind, the message says what there is:

```text
no "email_invoice" job was enqueued
  want  args {"invoice_id":42}   queue mail
  the jobs table is empty
  a job enqueued in a transaction that is still open is seen only through it: if yours is, pass the transaction as db
```

The table is empty when the code returned before it enqueued anything, when it enqueued on another database, or when
[its transaction](#in-a-transaction) is still open.

### What is compared

**The arguments must be equal,** compared as JSON values, because that is how they are stored:

- The order of the keys, the spaces, and the way a number is written make no difference.
- A nil slice is `null` and an empty one is `[]`, so they differ. The same moment in two time zones is two texts, so those
  differ too: use UTC in both places.
- A field that JSON leaves out, because it isn't exported or has the tag `json:"-"`, is neither stored nor compared. The
  worker never receives it.

**An option is compared only if you set it.** A field you leave zero in `InsertOpts` can have any value on the job:

| Option you set | The job matches when |
|---|---|
| `Queue`, `Priority`, `MaxAttempts`, `ExecutorClass`, `UniqueKey`, `UniqueActiveKey`, `Parent` | it has the same value |
| `Timeout` | it has the same timeout, in whole milliseconds, which is how it is stored |
| `ScheduleAt`, `ExpiresAt` | it is due, or expires, at the same time, to the microsecond |
| `Limit` | it is under that limit, with the same key. With a `Key` alone, whatever the name of the limit, which its kind can give |
| `ExpiresIn` | it expires that long after it is due, whichever of the two options the insert was given. It may be later by a tenth, or by a second if that is more, since on PostgreSQL a job inserted late in a transaction is due from the start of that. A negative one matches a job that never expires |
| `Tags` | it has every tag you name. It may have more |
| `Metadata` | it has every key you name, with an equal value. It may have more |
| `RequestID` | it was enqueued under this request id |
| `OnEnd` | it has every [continuation](what-runs-next.md) you name, with the same `On`, `Kind` and `Args`. It may have more. `Args` left nil matches one that is passed the job's own, and the other fields count when you set them |
| `Exec` | never: leave it nil. It says where to write a job. To say where to look, pass the transaction as `db` |

- **Build the `Client` in the test as your program does.** What is compared is the stored job. The [worker's
  defaults](deploys-and-kinds.md#worker-defaults) are on it only if the client has `ClientOpts.Registry`, and [an insert
  hook's metadata](enqueueing.md#tags-metadata-and-who-enqueued-a-job) only if it has `ClientOpts.InsertHook`.
- **Check `MaxAttempts`, `Priority`, `ScheduleAt` and the expiry before the job runs.** The job is compared as it is now. A
  retry, a [snooze](workers-and-concurrency.md#what-an-error-does-to-a-job) or a [job control](job-controls.md) may have
  changed them.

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
arguments. Its `State` is a string, so compare it with one: `job.State == string(flywheel.StateAvailable)`.

### In a transaction

Code that enqueues [in your transaction](../DATABASE.md#enqueueing-in-your-transaction) writes a job that nobody else can
see until the commit. The `db` you pass decides whose view you check: the transaction sees the job before the commit, and
the pool proves that nobody else does.

The executor of a pool, such as the one `NewDB` returns, can begin a transaction. `flywheel.Beginner` is the interface with
that one method, so this test asks for it:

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

`Enqueued` and `RequireNotEnqueued` are given no arguments, so they call `Kind` on a zero value of the type you name. Name
the type the job is enqueued with, not an interface.

<br>

## Run one job

**`Work` enqueues a job, runs one attempt of it, and returns what happened.** An attempt is one run of the worker. It goes
as it does in production: the arguments are decoded, your middleware wraps the worker, the timeout applies, and a panic is
recovered. When `Work` returns, the attempt is over, so there is nothing to wait for.

`Work` needs an `Env`, which runs jobs in place of your runner. `New` makes one from the config your program builds that
runner from, on the test's database. If your program runs a [`Node`](nodes-and-queues.md), that is one of its
`NodeConfig.Runners`.

This test proves that an email is retried when the mail server is down. It goes in the same file, which now also imports
`errors`:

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

var errServerDown = errors.New("connection refused")

func TestEmailInvoiceIsRetriedWhenTheServerIsDown(t *testing.T) {
    db := flywheeltest.NewDB(t)
    worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return errServerDown }}
    env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})

    got := flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})

    got.Require(t, flywheel.StateRetryable)
}
```

The job goes on the queue `mail` because this runner serves no other. A worker that [names its own
queue](deploys-and-kinds.md#worker-defaults) needs no option here.

**An attempt that fails doesn't fail the test.** You say how it should end, by the state it should leave the job in:

| The worker | The job is then |
|---|---|
| returned no error | `StateSucceeded` |
| returned an error, that of its timeout included, or panicked | `StateRetryable` |
| did so on the last attempt, or returned an error that is [not retried](workers-and-concurrency.md#what-an-error-does-to-a-job) | `StateDiscarded` |
| returned `flywheel.Snooze` | `StateScheduled` |
| returned `flywheel.Cancel` | `StateCancelled` |
| isn't registered, so nothing ran | `StateScheduled` |

A timeout only ends the worker's context. A worker that ignores it and returns no error succeeds, however long it took.

For what it does when its process stops, see [When the process stops](#when-the-process-stops).

### When the job ends in another state

`Require` says what the attempt did, and what that did to the job. This is what the test above prints if it wants
`StateSucceeded`:

```text
job 01a2af05-354b-700f-b4cd-bd215eed8749 (email_invoice) is retryable, want succeeded
  attempt 1 of 25 failed: transient: connection refused
  next due 2026-03-02 09:00:01.034 UTC, in 1.034s
```

`transient` is the [class of the error](workers-and-concurrency.md#what-an-error-does-to-a-job), which decides whether the
job is retried. A panic adds its stack, down to your worker.

If the config has no `Logger`, the runner logs to the test's output, which `go test` shows when the test fails.

### What came back

| Field of the attempt | What it holds |
|---|---|
| `Job` | The job after the attempt, with the fields of [`GetJob`](finding-jobs.md#listing-jobs)'s result. Its `State` is a string: compare it with `string(flywheel.StateRetryable)`, or use `Require` |
| `Run` | The attempt as stored: its outcome, its error, its output |
| `Result` | What the worker returned, with its follow-ups |
| `Err` | The error the worker returned, or one with the text of its panic |

This checks which error it was, and how long the job waits for its retry. The file now imports `time` too:

<!-- snippet:read-attempt -->
```go
got := flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"})
if !errors.Is(got.Err, errServerDown) {
    t.Errorf("the attempt failed with %v, want %v", got.Err, errServerDown)
}
if wait := got.Job.ScheduledAt.Sub(env.Now()); wait > 5*time.Second {
    t.Errorf("the retry is %s away, want it within 5 seconds", wait)
}
```

A worker that returns `flywheel.Snooze(d)` returns an error too, so the snooze is in `Err`. `Result.Snooze` is only for a
worker that sets it.

A [follow-up](what-runs-next.md), a job that the worker returned to be enqueued with its result, is a job like any
other. Check it with [`RequireEnqueued`](#check-what-was-enqueued). It stays where it is until you run it too, or call
[`Drain`](#move-time).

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
the job now: it is finished or paused, its limit has no room for it, it is due later or has expired, or it is on a queue
the runner doesn't serve.

- **`env.Context()` is the test's context with [the `Env`'s clock](#set-the-clock) on it.** Pass it to the code that
  enqueues.
- **Commit first.** No runner sees a job before its transaction commits, and neither does `RunJob`. For the same reason
  `Work` refuses `InsertOpts.Exec`.
- **A job that is to be retried is not due yet,** so a second `RunJob` fails. [`Drain` or `Advance`](#move-time) moves the
  clock and runs it.
- **A job under a limit that is to run again is `flywheel.StateHeld`,** and not `StateRetryable` or `StateScheduled`, which
  `got.Run.JobState` says all the same.

### What follows a job, such as an undo

**`RequireJob` finds a job by what you know of it, such as the job it follows.** A
[continuation](what-runs-next.md) usually has the arguments of the job it follows and a kind of its own, so
`RequireEnqueued`, which takes the kind from the arguments, looks in the wrong place. This test goes from the failure to the
undo, with the two workers of [Undo a job that failed for good](what-runs-next.md#undo-a-job-that-failed-for-good). It also
imports `slices` and `errors`:

<!-- snippet:test-an-undo -->
```go
func TestStockIsReleasedWhenTheReservationFails(t *testing.T) {
    db := flywheeltest.NewDB(t)
    var released []int
    registry := flywheel.NewRegistry()
    flywheel.Register(registry, ReserveStockWorker{Reserve: func(context.Context, int) error {
        return flywheel.Permanent(errors.New("out of stock"))
    }})
    flywheel.Register(registry, ReleaseStockWorker{DB: db, Release: func(_ context.Context, orderID int) error {
        released = append(released, orderID)
        return nil
    }})
    env := flywheeltest.New(t, flywheeltest.Config{
        Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}},
    })

    reserve := flywheeltest.Work(env, ReserveStock{OrderID: 42}, flywheel.InsertOpts{})
    reserve.Require(t, flywheel.StateDiscarded)

    release := flywheeltest.RequireJob[ReserveStock](t, db, flywheel.JobQuery{
        Kinds: []string{"release_stock"}, SourceJobID: reserve.Job.ID,
    })
    env.RunJob(release.ID).Require(t, flywheel.StateSucceeded)

    if !slices.Equal(released, []int{42}) {
        t.Errorf("stock was released for the orders %v, want 42 alone", released)
    }
}
```

- **`RequireJob` takes the filter of [`QueryJobs`](finding-jobs.md#listing-jobs),** a `JobQuery`, and fails the test unless
  exactly one job matches. The type in brackets is that of the arguments. When there is none, the message says what became
  of the job in `SourceJobID`, and what followed it instead.
- **What follows a batch follows its parent.** Run the children too, with `RunJob` or `Drain`, and look for the parent's id in
  `SourceJobID`.

**Test that it leaves a job alone that was retried.** In the test above, retry the reservation before the undo runs:

<!-- snippet:test-an-undo-too-late -->
```go
if err := flywheel.RetryJobWithOptions(env.Context(), db, reserve.Job.ID, flywheel.RetryOpts{Force: true}); err != nil {
    t.Fatal(err)
}
env.RunJob(release.ID).Require(t, flywheel.StateSucceeded)
if len(released) != 0 {
    t.Errorf("stock was released for the orders %v, but the reservation is live again", released)
}
```

**Test it after a crash by calling the worker yourself.** `WithEnded` returns your job with an `EndedJob`, which its `Ended`
then returns. So a test can say that the reservation's process died, and when:

<!-- snippet:test-an-undo-after-a-crash -->
```go
func TestStockIsReleasedAfterACrash(t *testing.T) {
    var released []int
    worker := ReleaseStockWorker{DB: flywheeltest.NewDB(t), Release: func(_ context.Context, orderID int) error {
        released = append(released, orderID)
        return nil
    }}
    job := &flywheel.Job[ReserveStock]{Args: ReserveStock{OrderID: 42}}
    crashed := flywheel.EndedJob{
        JobID: "reservation-1", Kind: "reserve_stock", Attempt: 1,
        Reason: flywheel.ReasonCrashed, AttemptMayRun: true, EndedAt: time.Now(),
    }

    _, err := worker.Work(t.Context(), flywheeltest.WithEnded(job, crashed))
    if _, waits := errors.AsType[*flywheel.SnoozeError](err); !waits || len(released) != 0 {
        t.Fatalf("got the error %v and released %v, want a snooze first: the old worker may still run", err, released)
    }

    crashed.EndedAt = crashed.EndedAt.Add(-reserveTimeout) // its time is up
    if _, err = worker.Work(t.Context(), flywheeltest.WithEnded(job, crashed)); err != nil {
        t.Fatal(err)
    }
    if !slices.Equal(released, []int{42}) {
        t.Errorf("stock was released for the orders %v, want 42 alone", released)
    }
}
```

- **Use an id that no job has.** `StillEnded` then says yes, since a job that is gone wasn't retried. It would compare a real
  job with the `Attempt` and `EndedAt` you give, and say no when they differ, and the worker would skip its undo without a
  word. For a real job, find the one that follows it with `RequireJob`, and run that, or pass its `Ended` to `WithEnded`.
- **Set `Logger` on the job** if the worker logs.

**To prove that nothing followed,** count: `flywheel.CountJobs` with the same `JobQuery` returns an `N` of 0.

<br>

## Move time

**An `Env` has a clock of its own. Move it, and what comes due on the way runs.** Nothing sleeps, so a week takes as long
as the jobs in it. There are three calls, and each returns the attempts it made, in order:

| Call | The clock | What runs |
|---|---|---|
| `RunDue()` | stays where it is, or keeps up with the real time if you set no `Start` | Every job due now, and every job those make due now |
| `Advance(d)` | moves on by `d`, stopping at each moment something is due or expires | The same at each stop, with the clock at that time |
| `Drain()` | moves from one due job to the next | Every job, until none is left that this runner can run |

`RunDue` and `Advance` also fire your schedules. `Drain` doesn't, because a schedule never ends. The next `RunDue` or
`Advance` then fires those it moved past, all at once, by their [catch-up policy](periodic-jobs.md#overlap-and-catch-up).

### A retry

The mail server is down, then it is back. `Drain` moves the clock to the retry, however long its delay:

<!-- snippet:move-to-a-retry -->
```go
func TestEmailInvoiceIsSentOnceTheServerIsBack(t *testing.T) {
    answer := errServerDown
    worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return answer }}
    db := flywheeltest.NewDB(t)
    env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker)})
    flywheeltest.Work(env, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{Queue: "mail"}).
        Require(t, flywheel.StateRetryable)

    answer = nil // the server is back
    attempts := env.Drain()

    if len(attempts) != 1 {
        t.Fatalf("the email took %d more attempts, want 1", len(attempts))
    }
    attempts[0].Require(t, flywheel.StateSucceeded)
}
```

A snooze, a job scheduled for next week, a follow-up, [what runs after it](what-runs-next.md) and a job that waits for a start
under the rate of its limit are run the same way. A retry's delay is partly random, so check that the retry ran, not when.

**A job that waits past its [expiry](expiring-jobs.md) is ended,** as by a scheduler in production, whether you gave the
`Env` one or not, and each call logs how many it ended. What follows them runs with the other jobs. A paused job
expires too, though `Drain` doesn't move the clock to the expiry of a job that this runner can't run.
[This test](expiring-jobs.md#testing-it) shows a job that comes too late.

**Jobs run in the order a runner claims them:** by priority, then by the time they are due. Two that are alike in both, such
as two jobs enqueued while the clock stands still, may run in either order. If a test needs one of them first, give them
different priorities.

### Set the clock

The clock starts at the real time and keeps up with it, which is enough for a test of what did run. **A test that needs a
certain time, or that checks what has not run yet, sets `Start`.** Without it, `RunDue` runs a retry as soon as its delay has
passed for real, so such a test fails when the machine is slow. With `Start` the clock moves only when you move it, so pass
`env.Context()`, which carries it, to the code that enqueues:

<!-- snippet:run-at -->
```go
start := time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
env := flywheeltest.New(t, flywheeltest.Config{Runner: RunnerConfig(db, worker), Start: start})
if err := ApproveInvoice(env.Context(), client, db, 42); err != nil {
    t.Fatal(err)
}
job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{ScheduleAt: &start})
got := env.RunJob(job.ID)
if !got.Run.StartedAt.Equal(start) {
    t.Errorf("the job ran at %s, want %s", got.Run.StartedAt, start)
}
```

Code that enqueues on another context uses the real time. If that is later than the `Env`'s, its job is not due yet, and
the failure says why:

```text
jobs: job 01a2af05-36d5-7a16-b788-88f1af573298 is due in 24h0m0s, at 2026-03-03 09:00:00 UTC
  it was enqueued by another clock, at 2026-03-03 09:00:00 UTC, after the Env's 2026-03-02 09:00:00 UTC: pass env.Context() to the code that enqueues it, or use one Env if another Env did
```

The clock stands still while a job runs. Every time the runtime stores comes from it, but for [the
two](../CONTRACT.md#what-is-guaranteed) that always come from the process.

`env.Now()` returns the clock's time. `time.Now()` in your own code is still the real time. Code that should follow the
test's clock reads it from its context, with `clock.ClockFrom(ctx).Now(ctx)` from the package
`github.com/mrz1836/go-foundation/clock`. In production, that is the real time.

### A schedule

Give `New` the config your program builds its scheduler from, and `Advance` fires [its schedules](periodic-jobs.md) at
their times:

<!-- snippet:move-over-a-week -->
```go
// SchedulerConfig is the config the program builds its scheduler from.
func SchedulerConfig(db flywheel.Executor) *flywheel.SchedulerConfig {
    return &flywheel.SchedulerConfig{
        DB:     db,
        Client: flywheel.NewClient(db),
        Periodics: []flywheel.PeriodicSpec{{
            Slug: "daily-invoice", Kind: "email_invoice", Queue: "mail", Cron: "0 9 * * *", Active: true,
            ArgsTemplate: []byte(`{"invoice_id": 42}`),
        }},
    }
}

func TestDailyInvoiceIsEmailedAtNine(t *testing.T) {
    db := flywheeltest.NewDB(t)
    env := flywheeltest.New(t, flywheeltest.Config{
        Runner:    RunnerConfig(db, EmailInvoiceWorker{Send: func(context.Context, int) error { return nil }}),
        Scheduler: SchedulerConfig(db),
        Start:     time.Date(2026, 3, 2, 8, 0, 0, 0, time.UTC),
    })

    if sent := env.Advance(59 * time.Minute); len(sent) != 0 {
        t.Errorf("%d emails were sent before 9:00, want none", len(sent))
    }
    if sent := env.Advance(time.Minute); len(sent) != 1 {
        t.Errorf("%d emails were sent at 9:00, want 1", len(sent))
    }
    if sent := env.Advance(7 * 24 * time.Hour); len(sent) != 7 {
        t.Errorf("%d emails were sent in the week after, want 7", len(sent))
    }
}
```

- **Name a queue that your runner serves.** A schedule without a `Queue` enqueues on `periodic`. One without `Active: true`
  never fires.
- **Give each test a database of its own.** A schedule that is in the database already keeps its next time.
- **A cron that names no zone is read in the zone of `Start`.** To see what a schedule does [the night the clocks
  change](periodic-jobs.md#time-zones-and-clock-changes), set `Start` the day before, in the zone your program runs in.
- **The scheduler's other work doesn't run,** such as retention, but for the end of expired jobs.

### When something doesn't run

**`Drain` logs the jobs it leaves,** and why this runner can't run them. `RunDue` and `Advance` do the same when jobs are due
and they ran nothing. `go test -v` shows it, and so does a test that fails:

```text
Drain left 2 unfinished jobs, which this runner can't run:
    email_invoice  jobs: job 01a2af05-36d5-7a16-b788-88f1af573298 is paused
    archive_invoice  jobs: job 01a2af05-354b-700f-b4cd-bd215eed8749 is on queue "archive", which this runner doesn't serve: it serves "mail"
```

`RunDue` and `Advance` also log the jobs they leave because they were enqueued on [another clock](#set-the-clock).

**A job of a kind without a worker is put off, and discarded in the end,** as in production ([Rolling deploys and new job
kinds](deploys-and-kinds.md#rolling-deploys-and-new-job-kinds)). That takes some 20 attempts and 15 minutes of the `Env`'s
clock, and each call logs the kinds it discarded. Usually the worker isn't registered. If the kind is another runner's, set
`UnknownKindGrace: -1` on the config, and the job is discarded at its first attempt.

**A call stops at 1,000 attempts, and fails the test.** Moments when no job ran, though a schedule was due or a job expired,
count too.
The message names the kind or the schedule that took the most. Often a job enqueues itself for ever. A schedule that fires
each minute also gets there within a day, so advance it by hours.

<br>

## What an `Env` can't do

- **Shorten real time.** A timeout, `time.Sleep` and a network call in a worker take as long as they take. To test a
  timeout, give the job a short one: `flywheel.InsertOpts{Timeout: 20 * time.Millisecond}`.
- **Time an attempt.** The duration that its run records is zero, because the clock stands still.
- **Run several jobs at once.** It runs one at a time, whatever `Concurrency` says, and it doesn't ask the `Limiter`. The
  rules of limits that are in the test's database do hold. To find a race, [start a real node](#test-with-a-real-node).
- **Be several runners.** Each `Env` has a clock of its own, so one for each runner would be several clocks. If your runners
  share a registry, copy the config of one, and set `Queues` to all the queues the test needs.
- **Add what surrounds your runner.** The `Observer` and the `Wakeups` that a `Node` fills in aren't there, so set them on
  the runner's config if the test needs them. What your program puts on the context it gives `Run` isn't on the worker's.
  [A middleware](executors-and-middleware.md#worker-middleware) can put it there, in production too.
- **Go on after `t.Fatal` in a worker.** A worker runs on the test's goroutine, so that ends the test in the middle of the
  attempt. Return an error from the worker instead, and check it in the test.
- **Get past a transaction that a worker left open.** When a worker calls
  [`CompleteTx`](../COOKBOOK.md#5b-commit-a-database-write-and-the-jobs-completion-together--completetx) and never commits,
  the call waits for ever on PostgreSQL, as your runner would. `Advance` waits the same way for a transaction that holds a
  schedule's row, after `PausePeriodic` in a transaction for example. On SQLite the test fails after five seconds, and says
  so.
- **Serve several tests.** It fails the test that `New` was given, so make one for each subtest. It can't be used in
  `t.Cleanup`, or from two goroutines.

<br>

## Choose a database

**Start with `NewDB`, a new SQLite database for each call.** It needs no server and is ready in a few milliseconds. It is
a file in the test's temp directory, with the runtime's tables in it, and it is removed when the test ends.

| Helper | What it gives the test |
|---|---|
| `NewDB(t)` | A SQLite database, ready to pass to a `Client`, a `Runner` or a `Node` |
| `NewSQLDB(t)` | The same database as a `*sql.DB`, for code that takes one, such as an ORM. Wrap it with `flywheel.WrapSQL` for the checks |
| `NewBareSQLite(t)` | A SQLite database without the runtime's tables, to run your own migrations on and [check the result](schema-setup.md#index-and-storage-drift) |
| `NewPostgresIsolatedDB(t)` | A new schema in your PostgreSQL server, with the runtime's tables in it |
| `NewPostgresIsolatedDSN(t)` | The address of such a schema, for code that opens its own connection |

If your tests already open a database of their own, use that one. All it needs is the runtime's tables ([Schema
setup](schema-setup.md)), and a pool of more than one connection. With only one (`SetMaxOpenConns(1)`), a check on the
pool waits for a transaction that is still open, and the test hangs.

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
until docker exec jobs-test pg_isready -h localhost; do sleep 1; done # it takes a few seconds to start
export FLYWHEEL_TEST_DATABASE_URL="postgres://postgres:jobs@localhost:5432/postgres?sslmode=disable"
go test ./...
```

Each call creates a schema of its own and drops it when the test ends, so tests can run in parallel and never see each
other's jobs. A test run that is killed leaves its schemas behind, named `t_` and an id. Two environment variables control it:

| Variable | What it does |
|---|---|
| `FLYWHEEL_TEST_DATABASE_URL` | The address of the server. Without it, a test that needs PostgreSQL is skipped |
| `FLYWHEEL_REQUIRE_POSTGRES` | Set it to `1` in CI, and a missing address fails the test instead of skipping it. Otherwise a mistake in the CI config would skip those tests, and nobody would notice |

`go test` prints `ok` for a package whose tests were all skipped. Run it with `-v` to see which ones were.

<br>

## Test with a real node

**Start a [`Node`](nodes-and-queues.md) when the test is about running for real:** several jobs at once, the start and the
stop of your program, or its listeners. Jobs then run in the background, so the test waits for them. `WaitForJobState`
waits until a job is in a state, and fails at once when the job ends in another one.

To run several jobs at once, set `Concurrency` on the runner's config: SQLite does that too. This test needs only one:

<!-- snippet:run-a-node -->
```go
func TestNodeEmailsAnApprovedInvoice(t *testing.T) {
    ctx, stop := context.WithCancel(t.Context())
    defer stop()
    db := flywheeltest.NewDB(t)
    worker := EmailInvoiceWorker{Send: func(context.Context, int) error { return nil }}
    node, err := flywheel.NewNode(flywheel.NodeConfig{
        Runners: []flywheel.RunnerConfig{RunnerConfig(db, worker)},
    })
    if err != nil {
        t.Fatal(err)
    }
    stopped := make(chan error, 1)
    go func() { stopped <- node.Run(ctx) }()

    if err := ApproveInvoice(ctx, flywheel.NewClient(db), db, 42); err != nil {
        t.Fatal(err)
    }
    job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{})
    flywheeltest.WaitForJobState(t, db, job.ID, flywheel.StateSucceeded, 10*time.Second)

    stop()
    if err := <-stopped; err != nil {
        t.Errorf("the node stopped with: %v", err)
    }
}
```

The last argument is how long to wait at most, in real time. Make it generous: it only matters when the test fails. For
everything else, an [`Env`](#run-one-job) is faster, and waits for nothing.

### When the process stops

A worker that is stopped before it is done [must return an
error](leases-and-cancellation.md#what-a-worker-should-return). `Interrupt` stops a node at once, without the wait of a real
stop, and the job goes back to the queue:

<!-- snippet:interrupt-a-node -->
```go
func TestEmailInvoiceGoesBackWhenTheNodeStops(t *testing.T) {
    db := flywheeltest.NewDB(t)
    worker := EmailInvoiceWorker{Send: func(ctx context.Context, _ int) error {
        <-ctx.Done() // the mail server doesn't answer
        return ctx.Err()
    }}
    node, err := flywheel.NewNode(flywheel.NodeConfig{
        Runners: []flywheel.RunnerConfig{RunnerConfig(db, worker)},
    })
    if err != nil {
        t.Fatal(err)
    }
    if err := ApproveInvoice(t.Context(), flywheel.NewClient(db), db, 42); err != nil {
        t.Fatal(err)
    }
    job := flywheeltest.RequireEnqueued(t, db, EmailInvoice{InvoiceID: 42}, flywheel.InsertOpts{})

    stopped := make(chan error, 1)
    go func() { stopped <- node.Run(t.Context()) }()
    flywheeltest.WaitForJobState(t, db, job.ID, flywheel.StateRunning, 10*time.Second)
    node.Interrupt()
    if err := <-stopped; err != nil {
        t.Errorf("the node stopped with: %v", err)
    }
    if got := flywheeltest.StateOf(t, db, job.ID); got != flywheel.StateAvailable {
        t.Errorf("the job is %s, want it available for another process", got)
    }
}
```

To try the worker alone, call it with a context that has ended for that cause:

<!-- snippet:test-a-stop -->
```go
func TestEmailInvoiceReturnsAnErrorWhenItIsStopped(t *testing.T) {
    ctx, stop := context.WithCancelCause(t.Context())
    worker := EmailInvoiceWorker{Send: func(ctx context.Context, _ int) error {
        stop(flywheel.ErrInterrupted) // the process stops while the mail server answers
        return ctx.Err()
    }}

    _, err := worker.Work(ctx, &flywheel.Job[EmailInvoice]{Args: EmailInvoice{InvoiceID: 42}})
    if err == nil {
        t.Error("want an error, so that the job goes back to the queue")
    }
}
```

The [package documentation](https://pkg.go.dev/github.com/mrz1836/go-flywheel/flywheeltest) has every helper, and
[`examples/sqlite-quickstart`](../../examples/sqlite-quickstart) is a small program with a test of its job.

<br>

---

**Next: [Observability](observability.md)** · [All documentation](../README.md) · Related: [Enqueueing](enqueueing.md), [Workers and concurrency](workers-and-concurrency.md), [Schema setup](schema-setup.md)
