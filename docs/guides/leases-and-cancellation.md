# Leases and cancellation

How a running job's lease is held and renewed, what happens when a process dies or loses its claim, and what
cancelling a job does to an attempt that is already running.

<br>

## Contents

- [Leases, the heartbeat, and the fence](#leases-the-heartbeat-and-the-fence)
- [Cancelling a running job](#cancelling-a-running-job)

<br>

## Leases, the heartbeat, and the fence

A claimed job carries a **lease**. If its executor dies, the lease expires and the scheduler's sweep
returns the job to the queue for another runner — which is what makes a crashed process recoverable
rather than a job lost forever. A crash spends the attempt it interrupted, so when that attempt was the
job's last (`attempt >= max_attempts`) the sweep discards the job instead: a job whose worker takes its
process down on every attempt ends after `max_attempts` crashes rather than looping. To bound crashes on
their own, set `DriverOpts.MaxCrashes`: the sweep then also discards a job on its `MaxCrashes`-th crash,
counted over the job's life, however many attempts it has left — so a kind with a generous retry budget
for ordinary errors still can't take a process down more than a few times. The sweep reports each job it
reclaimed in `SweepEvent.Jobs`, the slog observer logs each crashed attempt as it logs any failed one,
and `MetricsObserver` counts the jobs each pass discarded in `flywheel_sweep_discarded_total`.

**`LeaseDuration` bounds dispatch liveness, not run duration.** It is how long a *crashed* executor's
job stays stranded before it is reclaimed, not a ceiling on how long a worker may take. Size it to how
quickly you want a crash noticed — the default is 30 seconds. `DefaultTimeout` is what bounds a hung
run. It is unset by default, and then only `workers.HTTPWorker` bounds itself: five minutes for a request
that no other timeout covers.

That separation holds because a running job's lease is **renewed automatically** while its worker is
alive, on a background goroutine, with no worker code:

```go
flywheel.RunnerConfig{
    LeaseDuration: 30 * time.Second, // how fast a crash is noticed
    DefaultTimeout: 10 * time.Minute, // how long a single attempt may run

    // Optional. Zero renews at LeaseDuration/3 — two renewals may fail before
    // the lease can expire. Negative disables renewal entirely.
    HeartbeatInterval: 0,

    // Optional. Fires after each successful renewal, so a host holding its own
    // time-bounded resource for the attempt — an external reservation, a
    // distributed lock — can extend it on the same cadence.
    OnLeaseRenewed: func(ctx context.Context, r flywheel.LeaseRenewal) error {
        return reservations.ExtendTo(ctx, r.JobID, r.ExpiresAt)
    },
}
```

Renewal stops when the attempt ends — normal return, panic, or execution timeout alike — and it stops
if the claim is lost.

**The fence is what makes renewal safe.** Renewal can still fail: a network blip, a paused process, a
GC pause longer than the lease. So every claim also stamps a token (`jobs.lease_token`), and both
`Finalize` and renewal require it. An attempt whose job was reclaimed, cancelled, or retried
underneath it therefore **advances nothing**: no state change, no follow-ups, no lease extension. Its
`job_runs` row is still written, because the attempt did happen — what is discarded is its effect on
the job, not the record of the work.

When that happens the runtime says so, loudly and exactly once:

- `Observer.OnSupersede` fires **in place of** `OnFinish`, carrying the outcome that was discarded.
- `observers.NewSlog` logs it at **warn**, as it does a failed attempt, rather than at the debug level of
  routine events.
- `observers.NewMetrics` counts `flywheel_jobs_superseded_total`.

A nonzero supersede rate means work is being executed twice: the lease is too short for the workload,
or the heartbeat is disabled or failing.

**What this does not give you.** The fence closes the *library's* double-dispatch window. It cannot
make a non-idempotent external call safe: a worker killed after its side effect and before its
finalize still re-runs. Write workers that tolerate a re-run — key the external call on `Job.EffectKey(name)`,
which is the same on every attempt (see the [cookbook](../COOKBOOK.md)) — the fence guarantees only one
attempt's outcome is ever recorded, not that only one attempt ever executes.

**A write to go-flywheel's own database can commit with the job.** When a worker's effect is a write to the
same database (a state change, a ledger row, an aggregate), `flywheel.CompleteTx(ctx, tx, job, result)`
completes the job on the worker's own transaction, under the same fence, so the write and the completion
commit together or not at all and no dedup table is needed. Call it last, just before the commit; if the
commit lands, the Runner reports a normal success (no supersede, no `lease claim lost`) and finalizes
nothing. See [Completing a job inside your own transaction](../CONTRACT.md#completing-a-job-inside-your-own-transaction).

<br>

## Cancelling a running job

`CancelJob` (and `flywheel jobs cancel`) moves a job to `cancelled` at once. A job that was waiting never
runs. A job whose attempt is **running** is fenced: the cancel takes its claim, so the attempt's result is
discarded when its worker returns, and the job is never retried or re-claimed. Whether the worker itself
stops is the runner's choice.

**By default the worker runs on.** The heartbeat notices the lost claim within one interval and stops
renewing, and the worker keeps going until it returns or reaches its timeout. Interrupting a worker
mid-side-effect is a failure mode of its own, and the fence discards its result either way, so this is the
right default for a worker that cannot stop cleanly mid-step.

**With `RunnerConfig.CooperativeCancel`, the worker is asked to stop.** The renewal that finds the claim gone
reads the job's state, one primary-key read, and when the job is `cancelled` it cancels the attempt's context
with the cause `flywheel.ErrJobCancelled`, within one heartbeat of the cancel:

```go
flywheel.RunnerConfig{
    // ...
    CooperativeCancel: true, // needs the heartbeat: a negative HeartbeatInterval is refused
}

func (w ExportWorker) Work(ctx context.Context, job *flywheel.Job[ExportArgs]) (flywheel.Result, error) {
    for page := range w.pages(job.Args) {
        if err := ctx.Err(); err != nil {
            if errors.Is(context.Cause(ctx), flywheel.ErrJobCancelled) {
                w.discardPartialExport(ctx, job.Args) // the job was cancelled: clean up and stop
            }
            return flywheel.Result{}, err
        }
        if err := w.write(ctx, page); err != nil {
            return flywheel.Result{}, err
        }
    }
    return flywheel.Result{}, nil
}
```

Only a cancel stops a worker. A claim lost any other way (the lease sweep's reclaim or crash discard, a claim
under another token, a retry with `RetryOpts.AllowRunning`) leaves it running, as it does without the
setting, unless `RunnerConfig.CancelOnLostClaim` is also set: then a claim lost any other way cancels the
worker's context with the cause `flywheel.ErrClaimLost`, for workers written to stop safely mid-step. A state
read that fails is retried at the next heartbeat; renewal never resumes. The read goes through
`RunnerConfig.DB`, so point that at the primary: a lagging replica can read the job as still running and
miss the cancel.

**What the attempt records.** A worker that returns an error after the cancel, `ctx.Err()` or any other, is
recorded as the cancel it was: outcome `cancelled`, `superseded`, its error wrapped in `ErrJobCancelled`
(`jobs: job cancelled while running: context canceled`), and no error class, so it never counts as a failure.
A worker that finishes anyway keeps its `success`, also superseded. Either way nothing is applied to the job,
which is already terminal: no follow-ups, and a parent's barrier fires at the cancel, never again at the late
finalize.

**What it cannot stop.** A worker that ignores its context runs on, exactly as without the setting; the cancel
reaches a worker only through `ctx`. Its latency is the heartbeat interval. A `Driver` that issues no lease
token runs no heartbeat, so under one nothing is cancelled.

**Seeing a cancel that is still waiting.** `GetJob` reports it directly: `JobDetail.CancelPending` is true
from the cancel until the attempt returns. Through the other reads, the job reads `cancelled` while its run
at the job's attempt still reads outcome `started`:

```go
job, err := flywheel.FindJob(ctx, db, id)
// ...
run, ok, err := flywheel.LatestRun(ctx, db, id) // ListRuns reads the same attempt first
// ...
waiting := job.State == string(flywheel.StateCancelled) &&
    ok && run.Attempt == job.Attempt && run.Outcome == string(flywheel.OutcomeStarted)
```

Once the attempt returns, its run is finished and `superseded`. A run that stays `started` long after the
cancel belongs to a worker that ignores its context, or to a process that died before its attempt returned:
the sweep reclaims only running jobs, so nothing will finish that run. The
[runbook](../RUNBOOK.md#symptom-a-cancelled-job-is-still-running) covers both.

<br>

---

[All documentation](../README.md) · Related: [Workers and concurrency](workers-and-concurrency.md), [Job controls](job-controls.md), [Run output, progress, and logs](run-output-and-logs.md)
