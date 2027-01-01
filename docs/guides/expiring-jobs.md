<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Jobs that expire

Some work is worthless late: a sign-in code that arrives two hours after somebody asked for it, a report that the next one
has replaced, a queue full of both after an outage. Give such a job an expiry, and it is dropped instead of run.

<br>

## Contents

- [Give a job an expiry](#give-a-job-an-expiry)
- [What is promised](#what-is-promised)
- [How an expired job ends](#how-an-expired-job-ends)
- [Schedules](#schedules)
- [Unique keys](#unique-keys)
- [Bringing a job back](#bringing-a-job-back)
- [Pausing, and keeping a job](#pausing-and-keeping-a-job)
- [Watching it](#watching-it)
- [Testing it](#testing-it)
- [Without a scheduler](#without-a-scheduler)

<br>

## Give a job an expiry

**For every job of a kind,** name `ExpiresIn` in its worker's `Defaults`. A worker that is registered as a function has none:
make it a type, or name `ExpiresIn` at each insert.

<!-- snippet:sign-in-code -->
```go
// SendSignInCode is the job: which code to send.
type SendSignInCode struct {
    CodeID int `json:"code_id"`
}

func (SendSignInCode) Kind() string { return "send_sign_in_code" }

// SendSignInCodeWorker sends it. Send stands for the call to your mail server.
type SendSignInCodeWorker struct {
    Send func(ctx context.Context, codeID int) error
}

func (SendSignInCodeWorker) Kind() string { return "send_sign_in_code" }

func (SendSignInCodeWorker) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{ExpiresIn: 5 * time.Minute} // the code is good for ten, which leaves five to use it
}

func (w SendSignInCodeWorker) Work(ctx context.Context, job *flywheel.Job[SendSignInCode]) (flywheel.Result, error) {
    return flywheel.Result{}, w.Send(ctx, job.Args.CodeID)
}
```

**Give the client the registry.** One without it doesn't know what the kind declares, and its jobs never expire:

<!-- snippet:insert-by-kind -->
```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
_, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 42}, flywheel.InsertOpts{}) // five minutes to start
```

[Worker defaults](deploys-and-kinds.md#worker-defaults) lists which inserts know the registry. `flywheel enqueue` is not
among them, so say it there with `--expires-in 5m`, or `--expires-at` and a time.

**For one job,** say it where you insert it. `ExpiresAt` is a time, and the kind's `ExpiresIn` then doesn't count:

<!-- snippet:insert-expires-at -->
```go
_, err := flywheel.Insert(ctx, client, BuildReport{Hour: hour}, flywheel.InsertOpts{
    ExpiresAt: &nextReport, // by then the next report replaces this one
})
```

**To turn it off for one job,** pass a negative `ExpiresIn`:

<!-- snippet:insert-never -->
```go
_, err := flywheel.Insert(ctx, client, BuildReport{Hour: hour}, flywheel.InsertOpts{ExpiresIn: -1}) // for the archive
```

- **`ExpiresIn` counts from when the job is due:** from `ScheduleAt`, or from the insert without one. A job due tomorrow has its
  five minutes tomorrow. It is counted once. No retry and no snooze moves it.
- **It doesn't wait for your commit.** A job inserted in [your transaction](../DATABASE.md#enqueueing-in-your-transaction)
  uses up its time while the transaction stays open.
- **Set one of the two.** Both together are refused with a `*ValidationError`, and so is an `ExpiresAt` that is not after
  `ScheduleAt`.
- **A time that has passed is accepted.** The job is stored, and ends without running.
- **A [follow-up or a continuation](what-runs-next.md) can't name an expiry.** It has its kind's, counted from when it is due,
  and never that of the job it comes from.

<br>

## What is promised

**No attempt starts at or after the expiry,** neither the first nor a retry. That holds without a scheduler too, because a
runner doesn't claim such a job.

- **An attempt that is running goes on.** An expiry says how late a job may start, not how long it may take. A
  [timeout](workers-and-concurrency.md#what-an-error-does-to-a-job) bounds that.
- **Every start counts, not only the first.** A job that failed, that a [stopping
  process](workers-and-concurrency.md#stopping-and-draining) handed back, or whose process died, isn't started again once its
  expiry has passed. So give work that takes long an expiry with room for a second start, or none.
- **Waiting doesn't stop the clock.** A job also expires while it is held, while it or its queue is paused, while a
  [limiter](limits-and-admission.md) holds its runner back, and on a queue that no runner serves.
- **The clock is the database's** on PostgreSQL, and the process's on SQLite, as for a job's due time. An `ExpiresAt` that your
  program works out has the error of your program's clock.

[The contract](../CONTRACT.md#what-is-guaranteed) has the guarantee and its limits in full.

<br>

## How an expired job ends

The leading [Scheduler](scheduler-and-retention.md) looks for expired jobs every five seconds, on every queue, and ends them.
Until then such a job reads as waiting, though nothing can start it.

- **Its state is then `expired`,** a finished state like the others. `WaitForJob` returns, and retention removes the job in
  time.
- **What follows its failure is enqueued,** in the same transaction: an [undo](what-runs-next.md#undo-a-job-that-failed-for-good),
  an alert, or what follows its [batch](what-runs-next.md#start-a-batch-from-anywhere).
- **No run is recorded,** since nothing ran. A job that had failed before keeps the runs of those attempts.
- **It is no failure of the worker's.** `RecentFailures` and a replay that names no states leave it out, and the success rate of
  `Stats` doesn't drop.

**To do something only when a job expires,** follow its failure, and look at the reason:

<!-- snippet:only-when-expired -->
```go
flywheel.RegisterKindFunc(registry, "ask_again", func(ctx context.Context, job *flywheel.Job[SendSignInCode]) (flywheel.Result, error) {
    if ended, _ := job.Ended(); ended.Reason != flywheel.ReasonExpired {
        return flywheel.Result{}, nil // the code failed, or somebody cancelled it
    }
    return flywheel.Result{}, askForNewCode(ctx, job.Args.CodeID)
})

_, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 42}, flywheel.InsertOpts{
    OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "ask_again", Queue: "notices"}},
})
```

- **Give it a queue of its own.** Without one it lands on the queue of the job that expired. When that queue is paused, which
  may be why the job expired, nobody is told.
- **For every job of the kind,** name the same `OnEnd` in the `Defaults`, beside `ExpiresIn`.
- **An alert on every failure hears of each expired job too,** which can be thousands after an outage. Look at the reason there
  as well.
- **After a batch, or a job's children, the reason is the parent's,** and says nothing of them.
  `ended.Children[flywheel.StateExpired]` is how many of them expired.

<br>

## Schedules

**Give the kind an `ExpiresIn` near its interval, and an outage leaves one fresh fire instead of a pile.** A report is built
every five minutes, and no runner is up for two hours. With `ExpiresIn: 5 * time.Minute` all the reports of that time have
expired but the newest, and that is the one the runners find.

<!-- snippet:schedule -->
```go
// In SchedulerConfig.Periodics. The Client of that config needs the registry, for the kind's ExpiresIn.
report := flywheel.PeriodicSpec{
    Slug: "report", Kind: "build_report", Queue: "reports", Every: 5 * time.Minute, Active: true,
    CatchUp: flywheel.CatchUpLatest,
}
```

A schedule names no expiry itself, and one in `flywheel.yaml` can't have any: the ready-made workers declare none.

**[`CatchUpLatest`](periodic-jobs.md#overlap-and-catch-up) goes with it,** for the case that it is the
scheduler that was down. `ExpiresIn` counts from the time a fire is for, not from when it is enqueued. After two hours without
a scheduler, this schedule does the following:

| With | What is enqueued |
|---|---|
| `CatchUpLatest` | the newest missed fire, with what is left of its five minutes |
| `CatchUpMissed`, the default | the ten newest, and only the last of them runs. The others have expired already: each is stored and ended, and what follows its failure is enqueued |
| `CatchUpNone` | nothing, unless the newest is less than about a minute late |

With an `ExpiresIn` shorter than the interval, the newest fire may have expired as well. So a daily report with an hour to
start is built after a short outage, and skipped after a long one.

**An expired fire never costs the next one.** Under `OverlapSkip` a schedule leaves a fire out while its last job is live. One
past its expiry is ended by the next fire, which takes its place.

<br>

## Unique keys

- **A `UniqueActiveKey` is free for an insert once its job has expired,** also before the scheduler has ended that job: the
  insert ends it, with what follows it, and lands. When you insert in your own transaction, all of that is part of it. Until
  the job has been ended, a retry that needs the key is refused, and a replay skips the job that does.
- **A `UniqueKey` stays held,** as by any finished job, until that job is [deleted](job-controls.md#changing-one-job), by you
  or by retention. To run the work after all, bring the job back.

<br>

## Bringing a job back

**Whoever retries, replays or reschedules a job by hand means it to run.** Each of these clears an expiry that has passed, or
that is not after the job's new due time. A later one stays. None sets a new one.

- **An expired job is a finished one,** so [a retry](job-controls.md#changing-one-job) of it needs `Force`:
  `flywheel jobs retry <job-id> --force`. `RescheduleJob` moves only a job that still waits.
- **[A replay](replay.md) takes expired jobs when you name their state:**

<!-- snippet:replay-expired -->
```go
// The queue was paused by mistake. Run what has expired since.
res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
    Kinds:       []string{"build_report"},
    States:      []flywheel.JobState{flywheel.StateExpired},
    FailedSince: pausedAt,
})
```

The runtime's own retries and snoozes leave the expiry as it is.

<br>

## Pausing, and keeping a job

**A pause doesn't stop the clock.** What expires while a queue is paused is ended, so the resume doesn't bring back work that
nobody wants any more. `ResumeJob` leaves an expiry as it is too, so a job past it still ends.

**To keep a waiting job, reschedule it to its expiry or later.** That clears the expiry, and a paused job stays paused:

<!-- snippet:keep-a-job -->
```go
job, err := flywheel.GetJob(ctx, db, jobID)
if err != nil || job.ExpiresAt == nil {
    return err // it is gone, or it never expires
}
return flywheel.RescheduleJob(ctx, db, jobID, *job.ExpiresAt) // due then, and no expiry
```

For many, use a [bulk reschedule](job-controls.md#bulk-controls-by-filter), to a time that is no earlier than the last of their
expiries.

<br>

## Watching it

| Where | What it shows |
|---|---|
| `flywheel_jobs_expired_total`, by kind and queue | How many jobs have expired. With OpenTelemetry it is `flywheel.jobs.expired` |
| `flywheel: expired jobs ended` in the log, at info | How many jobs were ended together, up to 1,000, in `expired`. At debug, `flywheel: job expired` names each |
| `flywheel jobs ls --state expired`, or `JobQuery.States` | Which jobs they are. The counts by state of `Progress` and of the queue-health gauges have them too |
| `OnExpire(ctx, flywheel.ExpireEvent)`, on an `Observer` of your own | The jobs that were ended together, once that has committed |

- **The metric and the log lines come from the scheduler's observer:** `observers.NewMetrics` counts, and `observers.NewSlog`
  logs. Set them as `NodeConfig.Observer`, together with `observers.NewMulti`
  ([Observability](observability.md#observers-health-and-metrics)).
- **An `Observer` of your own goes beside them in the same `NewMulti`.** It hears of expired jobs when it has the method
  `OnExpire` (`flywheel.ExpiryObserver`). If it wraps another one instead, call that one's `OnExpire` from yours.
- **None of them hears of a job that a `Client`'s insert ended,** to take its `UniqueActiveKey`. A job that the next fire of its
  schedule ended is reported.
- **Until it is ended, an expired job counts as waiting:** in the ready count, in the lag, and as pending in `Progress`.

A steady rate means that work waits for longer than it is worth. [The runbook](../RUNBOOK.md#symptom-jobs-end-without-running)
says what to look for.

<br>

## Testing it

**An [`Env`](testing.md#move-time) ends expired jobs as a scheduler does,** and `Advance` stops at each expiry. Here a paused
queue stands for the outage:

<!-- snippet:test-a-late-code -->
```go
func TestALateCodeIsNotSent(t *testing.T) {
    db := flywheeltest.NewDB(t)
    registry := flywheel.NewRegistry()
    flywheel.Register(registry, SendSignInCodeWorker{Send: func(context.Context, int) error {
        t.Error("the code was sent, want it dropped")
        return nil
    }})
    client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
    env := flywheeltest.New(t, flywheeltest.Config{
        Runner: flywheel.RunnerConfig{DB: db, Registry: registry, Queues: []string{"default"}},
        Start:  time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC),
    })
    ctx := env.Context()

    id, err := flywheel.Insert(ctx, client, SendSignInCode{CodeID: 42}, flywheel.InsertOpts{})
    if err != nil {
        t.Fatal(err)
    }
    if err := flywheel.PauseQueue(ctx, db, "default"); err != nil {
        t.Fatal(err)
    }
    env.Advance(5 * time.Minute)
    if err := flywheel.ResumeQueue(ctx, db, "default"); err != nil {
        t.Fatal(err)
    }
    env.RunDue()

    if got := flywheeltest.StateOf(t, db, id); got != flywheel.StateExpired {
        t.Errorf("the job is %s, want expired", got)
    }
}
```

To check that your code gives a job its expiry, pass `ExpiresIn` or `ExpiresAt` to
[`RequireEnqueued`](testing.md#what-is-compared).

<br>

## Without a scheduler

**Nothing starts an expired job there either, but nothing ends it.** It reads as waiting for ever, keeps its batch open, and
makes the lag grow. Two calls end such jobs:

- **`RunUntilIdle`** ends them itself, on every queue, before it waits. What follows them runs there only on the queues it
  serves ([a bounded process](executors-and-middleware.md#running-one-registry-across-two-executors)).
- **`ExpireJobs(ctx, db)`** is one pass, for a maintenance command say, and returns how many it ended. It is safe beside a
  scheduler. When your clients have a registry or an `InsertHook`, pass yours, so that what follows the jobs has both:

<!-- snippet:expire-jobs -->
```go
ended, err := flywheel.ExpireJobsWithOptions(ctx, db, flywheel.ExpireOpts{Client: client, Observer: observer})
```

A scheduler's `ExpiryInterval` sets another pace than five seconds, and a negative one turns its pass off.

<br>

---

**Next: [Workers and concurrency](workers-and-concurrency.md)** · [All documentation](../README.md) · Related: [Enqueueing](enqueueing.md), [Periodic jobs](periodic-jobs.md), [What runs next](what-runs-next.md)
