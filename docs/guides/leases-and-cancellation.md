<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Leases and cancellation

How a running job's lease is held and renewed, what happens when a process dies or loses its claim, what
cancelling a job does to an attempt that is already running, and what a worker should do when its context ends.

<br>

## Contents

- [Leases, the heartbeat, and the fence](#leases-the-heartbeat-and-the-fence)
- [Cancelling a running job](#cancelling-a-running-job)
- [When a worker's context ends](#when-a-workers-context-ends)

<br>

## Leases, the heartbeat, and the fence

A claimed job carries a **lease**. If its executor dies, the lease expires and the scheduler's sweep
returns the job to the queue for another runner. A crash spends its attempt, so when that
attempt was the job's last (`attempt >= max_attempts`) the sweep discards the job instead: a job whose worker
takes its process down on every attempt ends after `max_attempts` crashes rather than looping. To bound
crashes on their own, set `DriverOpts.MaxCrashes`: the sweep then also discards a job on its `MaxCrashes`-th
crash, counted over the job's life, however many attempts it has left. A job it discards has failed, so
[what follows a failure](what-runs-next.md), an undo for instance, is enqueued though the process is gone. And a job whose
[expiry](expiring-jobs.md) has passed isn't started again, whatever attempts it has left.

The sweep reports each job it reclaimed in `SweepEvent.Jobs`, the slog observer logs each crashed attempt as it logs
any failed one, and `MetricsObserver` counts the jobs each pass discarded in `flywheel_sweep_discarded_total`.

```mermaid
sequenceDiagram
    participant A as Worker A
    participant DB as Database
    participant S as Scheduler
    participant B as Worker B
    A->>DB: claim the job, with a lease
    loop heartbeat, while A runs
        A->>DB: renew the lease
    end
    Note over A: the process dies
    Note over DB: the lease expires, then the grace passes
    S->>DB: sweep, and return the job to the queue
    B->>DB: claim the job, with a new lease
    B->>DB: finish it
```

**A crashed job is recovered after its lease, a grace, and the next sweep.** `LeaseDuration` is 30 seconds by
default. The sweep reclaims a job only once its lease has been expired for longer than
`DriverOpts.ReclaimGrace` (60 seconds by default), so that a database outage, during which no lease can be
renewed, does not make the first sweep after it reclaim every running job. The scheduler sweeps every
`SchedulerConfig.SweepInterval` (30 seconds by default). At the defaults a crashed job is therefore claimable
again within about two minutes. Shorten the grace to recover sooner; a negative value removes it. Size it to
the longest database outage or failover you want running jobs to survive.

**The lease does not limit how long a worker runs.** A running job's lease is renewed automatically while its
process is alive, on a background goroutine, with no worker code. An execution timeout is what bounds a hung
attempt: see [What an error does to a job](workers-and-concurrency.md#what-an-error-does-to-a-job).

<!-- snippet:lease-config -->
```go
cfg := flywheel.RunnerConfig{
    // DB, Driver, Registry, Queues, ...

    LeaseDuration:  30 * time.Second, // part of how fast a crash is recovered
    DefaultTimeout: 10 * time.Minute, // how long a single attempt may run

    // Optional. Zero renews at LeaseDuration/3, at least a second apart, so two
    // renewals may fail before the lease can expire. Negative disables renewal.
    HeartbeatInterval: 0,

    // Optional. Fires after each successful renewal, so a host holding its own
    // time-bounded resource for the attempt, such as an external reservation or a
    // distributed lock, can extend it on the same cadence.
    OnLeaseRenewed: func(ctx context.Context, r flywheel.LeaseRenewal) error {
        return reservations.ExtendTo(ctx, r.JobID, r.ExpiresAt)
    },
}
```

Renewal stops once the attempt's outcome is recorded, however its worker ended, and it stops if the claim is
lost. A renewal that fails is retried after a quarter of the interval (at least one second), so a
runner takes its leases up again soon after the database returns. On SQLite, where a renewal may wait for another
writer, the new lease counts from when the renewal gets the file.

**The fence keeps a lost claim from changing the job.** Renewal can still fail: the network drops, or the
process pauses for longer than the lease and the grace. So every claim also stamps a token (`jobs.lease_token`),
which the attempt's start, each renewal and the finalize require. An attempt whose job was reclaimed, cancelled, or
retried underneath it therefore **advances nothing**: no state change, no follow-ups, no lease extension. Its
`job_runs` row is still written, marked `superseded`, because the attempt did happen: what is discarded is its effect on
the job, not the record of the work. When the claim is gone before the attempt starts, the worker never runs, and there
is no row.

The runtime reports each superseded attempt:

- `Observer.OnSupersede` fires in place of `OnFinish`, carrying the outcome that was discarded.
- `observers.NewSlog` logs it at **warn**, as it does a failed attempt, rather than at the debug level of
  routine events.
- `observers.NewMetrics` counts `flywheel_jobs_superseded_total`.

Cancelling a running job supersedes its attempt too. Supersedes that no cancel or `AllowRunning` retry explains
mean work is being executed twice: the lease and the grace are too short for the pauses or outages your
processes see, or the heartbeat is disabled or failing.

**What this does not give you.** The fence guarantees that only one attempt's outcome is applied to the job, not
that only one attempt ever executes. A worker killed after its side effect and before its finalize runs again.
Write workers that tolerate a re-run: key each external call on `Job.EffectKey(name)`, which is the same on
every attempt (see the [cookbook](../COOKBOOK.md#5a-make-an-external-call-happen-once--jobeffectkey)).

**A write to go-flywheel's own database can commit with the job.** When a worker's effect is a write to the same
database (a state change, a ledger row, an aggregate), `flywheel.CompleteTx(ctx, tx, job, result)` completes the
job on the worker's own transaction, under the same fence, so the write and the completion commit together or
not at all and no dedup table is needed. Call it last, just before the commit; if the commit lands, the Runner
reports a normal success (no supersede, no `lease claim lost`) and finalizes nothing. Keep the transaction
`READ COMMITTED`, PostgreSQL's default: under a stricter level it loses to any other job of the same
[group](what-runs-next.md#groups) that ends meanwhile. See
[Completing a job inside your own transaction](../CONTRACT.md#completing-a-job-inside-your-own-transaction).

<br>

## Cancelling a running job

`CancelJob` (and `flywheel jobs cancel`) moves a job to `cancelled` at once. A job that was waiting never
runs. A job whose attempt is **running** is fenced: the cancel takes its claim, so the attempt's result is
discarded when its worker returns, and the job is never retried or re-claimed. Whether the worker itself
stops is the runner's choice.

**By default the worker runs on.** The heartbeat notices the lost claim within one interval and stops
renewing, and the worker keeps going until it returns or reaches its timeout. Stopping a worker
mid-side-effect is a failure mode of its own, and the fence discards its result either way, so this is the
right default for a worker that cannot stop cleanly mid-step.

**With `RunnerConfig.CooperativeCancel`, the worker is asked to stop.** The renewal that finds the claim gone
reads the job's state, one primary-key read, and when the job is `cancelled` it cancels the attempt's context
with the cause `flywheel.ErrJobCancelled`, within one heartbeat of the cancel:

```go
cfg := flywheel.RunnerConfig{
    // DB, Driver, Registry, Queues, ...
    CooperativeCancel: true, // needs the heartbeat: a negative HeartbeatInterval is refused
}
```

The worker sees it as it sees [any end of its context](#when-a-workers-context-ends).

A lost claim stops a worker only when it was lost to a cancel. One lost any other way (the lease sweep's reclaim or crash
discard, a claim under another token, a retry with `RetryOpts.AllowRunning`) leaves it running, as it does without the
setting, unless `RunnerConfig.CancelOnLostClaim` is also set: then a claim lost any other way cancels the
worker's context with the cause `flywheel.ErrClaimLost`, for workers written to stop safely mid-step. A state
read that fails is retried at the next heartbeat; renewal never resumes. The read goes through
`RunnerConfig.DB`, so point that at the primary: a lagging replica can read the job as still running and
miss the cancel.

**What the attempt records.** A worker that returns an error after the cancel, `ctx.Err()` or any other, is
recorded as the cancel it was: outcome `cancelled`, `superseded`, its error wrapped in `ErrJobCancelled`
(`jobs: job cancelled while running: context canceled`), and no error class, so it never counts as a failure.
A worker that finishes anyway keeps its `success`, also superseded. Either way nothing is applied to the job,
which is already terminal: no follow-ups. [What follows the job](what-runs-next.md), or the group it was the last job
of, is enqueued at the cancel, never again at the late finalize.

**What it cannot stop.** A worker that ignores its context runs on, exactly as without the setting; the cancel
reaches a worker only through `ctx`. Its latency is the heartbeat interval. A `Driver` that issues no lease
token runs no heartbeat, so under one nothing is cancelled.

**Seeing a cancel that is still waiting.** `GetJob` reports it directly: `JobDetail.CancelPending` is true
from the cancel until the attempt returns. Through the other reads, the job reads `cancelled` while its run
at the job's attempt still reads outcome `started`:

<!-- snippet:cancel-waiting -->
```go
job, err := flywheel.FindJob(ctx, db, id)
if err != nil {
    return err
}
run, ok, err := flywheel.LatestRun(ctx, db, id) // ListRuns reads the same attempt first
if err != nil {
    return err
}
waiting := job.State == string(flywheel.StateCancelled) &&
    ok && run.Attempt == job.Attempt && run.Outcome == string(flywheel.OutcomeStarted)
```

Once the attempt returns, its run is finished and `superseded`. A run that stays `started` long after the
cancel belongs to a worker that ignores its context, or to a process that died before its attempt returned:
the sweep reclaims only running jobs, so nothing will finish that run. The
[runbook](../RUNBOOK.md#symptom-a-cancelled-job-is-still-running) covers both.

<br>

## When a worker's context ends

The runner can end a running worker's context for four reasons. `context.Cause(ctx)` says which it was, and when two of
them meet, the first one counts.

| Cause | What happened | An error the worker then returns |
|---|---|---|
| `flywheel.ErrInterrupted` | The process is stopping, or its time is up. A `Node` ends the context when a job has had [its time to finish](workers-and-concurrency.md#stopping-and-draining), and a runner of your own as soon as the context you gave it ends | is no failure. The attempt is `interrupted`, and the job is `available` again at once, in its old place, with its attempts intact |
| `flywheel.ErrJobCancelled` | Somebody cancelled the job, and the runner has `CooperativeCancel` | is no failure. The attempt is `cancelled`, and so is the job, already |
| `flywheel.ErrClaimLost` | The claim is gone, and the runner has `CancelOnLostClaim` | is recorded on the run and changes nothing else: the job isn't this attempt's any more |
| `context.DeadlineExceeded` | The attempt's own [timeout](workers-and-concurrency.md#what-an-error-does-to-a-job) passed | is a failure: a `timeout`, when it wraps the context's error. The job is retried while it has attempts left |

The context also ends once `Run` returns, and in the [test helpers](testing.md) after each attempt. That matters only to a
goroutine that a worker started and left behind.

**Compare a cause with `errors.Is`, not with `==`.** When the context you gave a runner of your own ended for a cause that you
named (`context.WithCancelCause`), or for a signal (`signal.NotifyContext`), the worker's cause wraps that too, beside
`ErrInterrupted`.

### What a worker should return

**An error, and never `nil`, when it stops early.** `ctx.Err()` will do. A worker that sees its context end and returns
`nil` is recorded as having succeeded, whatever the cause was, and the rest of its work is never done: the runner can't
tell that it stopped halfway.

<!-- snippet:export-worker -->
```go
func (w ExportWorker) Work(ctx context.Context, job *flywheel.Job[ExportArgs]) (flywheel.Result, error) {
    for page := w.savedPage(job.ID); page < job.Args.Pages; page++ {
        if err := ctx.Err(); err != nil {
            if errors.Is(context.Cause(ctx), flywheel.ErrJobCancelled) {
                w.discard(job.ID) // nobody wants the export any more
            }
            return flywheel.Result{}, err // the export isn't finished, so never nil
        }
        if err := w.writeAndSave(ctx, job.ID, page); err != nil {
            return flywheel.Result{}, err
        }
    }
    return flywheel.Result{}, nil
}
```

Most workers don't need to ask for the cause. A worker that passes its context to what it calls, and returns the error
it gets back, is right in all four cases.

**Save what is done.** The next attempt starts from the beginning, unless the worker keeps its place as this one does.
`savedPage`, `writeAndSave` and `discard` are methods of your own, over a table of your own with a row for each `job.ID`. An
interruption then costs one page, and [the first ten](workers-and-concurrency.md#how-often-an-interruption-is-free) of a job
no attempt.

**Once a worker is interrupted, whatever error it returns is recorded as the interruption.** A command that was killed says
`signal: killed`, and a connection that was cut has a text of its own, so the error needn't wrap the context's. What a worker
says about the job itself still counts: a returned `Cancel`, `Snooze`, `Permanent` or `ErrValidation`, and a panic. A worker
that finishes all the same is recorded as succeeded. The contract has [the whole
order](../CONTRACT.md#the-order-of-verdicts).

**Return soon.** A job is handed back only once its worker has returned, and a node waits for that [for a few
seconds](workers-and-concurrency.md#stopping-and-draining).

<br>

---

**Next: [Run output, progress, and logs](run-output-and-logs.md)** · [All documentation](../README.md) · Related: [Workers and concurrency](workers-and-concurrency.md), [Job controls](job-controls.md), [Run output, progress, and logs](run-output-and-logs.md)
