# Workers and concurrency

How a runner fills its slots, how it backs off when the database or a job fails, which errors are never
retried, how a worker steers the runner by returning an error, and how to stop a runner without losing work.

<br>

## Contents

- [Concurrency and claim batching](#concurrency-and-claim-batching)
- [Poll and retry backoff](#poll-and-retry-backoff)
- [What an error does to a job](#what-an-error-does-to-a-job)
- [Stopping and draining](#stopping-and-draining)

<br>

## Concurrency and claim batching

**`Concurrency` is the pool size.** A runner keeps up to that many jobs in flight, claims to fill
whatever slots are free, and dispatches each job independently — so a slot becomes claimable the moment
*its own* job finalizes, with no reference to its siblings. One slow job holds one slot, never the loop:
at `Concurrency: 8`, a single 60-second job leaves the other seven slots claiming and running throughout.

At `Concurrency: 1` a runner dispatches inline on its own loop goroutine — one job in flight, strictly
sequential, no goroutine per job. A SQLite driver requires it: `NewRunner` returns
`ErrSQLiteConcurrency` otherwise, because the SQLite claim is a serialized SELECT-then-UPDATE with no
`SKIP LOCKED`.

```go
flywheel.RunnerConfig{
    // Up to eight jobs in flight. Slots refill independently.
    Concurrency: 8,

    // Optional. Caps how many jobs one claim asks for. Zero claims exactly the
    // free-slot count, which is right for almost every deployment; set it lower to
    // smooth claim bursts across a fleet of runners hitting one database. It is
    // never raised *above* the free-slot count — a claimed job the runner has no
    // slot to start is a lease burning in a queue.
    ClaimBatchSize: 2,

    // Optional. Ceiling on the delay between polls after consecutive failures;
    // zero selects 30s. The delay starts at PollInterval, doubles per consecutive
    // failure with jitter, and resets on the first success.
    MaxPollBackoff: 30 * time.Second,

    // Optional. Base and ceiling of the per-job retry ladder; zero selects 1s and
    // 1m. A retry's delay starts at RetryBackoffBase, doubles per attempt with
    // jitter, and holds flat at MaxRetryBackoff. Size the ceiling against
    // MaxAttempts to match the retry cadence to how long the dependency stays down.
    RetryBackoffBase: 30 * time.Second,
    MaxRetryBackoff:  30 * time.Minute,
}
```

<br>

## Poll and retry backoff

**A failing database is not polled at the empty-queue rate.** Consecutive poll failures climb an
exponential ladder from `PollInterval` to `MaxPollBackoff`, and each attempt logs once — so the log rate
follows the backoff rather than the poll interval. Without it, a fleet of runners against a database that
is restarting or failing over polls it ten times a second forever and writes an error line each time:
a retry storm aimed at a recovering database, plus an unbounded log volume.

`Run` never gives up; it backs off at the ceiling until the database returns. `RunUntilIdle` tolerates a
blip and gives up once the ladder saturates — `⌈log₂(MaxPollBackoff / PollInterval)⌉ + 1` attempts, about
51 seconds at the defaults. The bound is the ladder, not the context, so a caller that passes no deadline
still gets an answer.

**A per-job retry has its own ladder, and its ceiling is sized against the attempt budget.** A failed
attempt is rescheduled after a delay that starts at `RetryBackoffBase` (default 1s), doubles per attempt
with jitter, and holds flat at `MaxRetryBackoff` (default 1m) — separate from the poll ladder above, and
overridable per worker via `Retryable.NextRetry`. The default ceiling suits a dependency that recovers in
seconds: at the defaults a 25-attempt budget saturates at a minute after seven rungs and is spent in about
nineteen minutes. It serves a multi-hour outage poorly — the job fails permanently while the dependency is
still down, and most of those attempts ran a minute apart while it could not possibly succeed. Raise the
pair together to stretch the same budget across the outage. With `RetryBackoffBase: 30s` and
`MaxRetryBackoff: 30m` the ladder climbs `30s → 1m → 2m → 4m → 8m → 16m` and then holds at 30m, so
`MaxAttempts: 8` spans about an hour and `MaxAttempts: 20` spans most of a workday (~7h). The cap only
widens the spacing of the later rungs, never the first-attempt delay. Pick the outage length you must ride
out, then choose the ceiling and `MaxAttempts` so their ladder covers it.

<br>

## What an error does to a job

**Args that do not decode are never retried.** When a job's stored args do not fit its worker's args
type, the worker never runs: the attempt fails with `jobs: decode args for kind "…": …`, which matches
`ErrDecodeArgs` and `ErrValidation`, and it is classified `validation` without asking the worker's
`Classifier`, so the job is discarded on that first attempt instead of spending its budget on bytes that
will never change. Fix the producer or the args type, then replay. A worker that must accept a shape its
type cannot decode declares `json.RawMessage` args and decodes inside `Work`, where its `Classifier`
applies.

**A worker can steer the runner by returning an error.** `flywheel.Permanent(err)` discards the job now,
whatever attempts remain; `flywheel.Snooze(d)` reschedules it after `d` without spending an attempt, as
`Result.Snooze` does; `flywheel.Cancel(err)` ends it as `cancelled`, as `Result.Cancel` does, with the
message on the run. Each survives wrapping (`errors.As`), so a helper several calls deep can return one
without the worker translating it. A zero or negative `Snooze` delay makes the job available at once. When
several apply, the order is: a job cancelled under the attempt, `Result.Cancel`, `Result.Snooze`, a returned
`Cancel`, `Snooze`, then `Permanent` (which the worker's `Classifier` and the timeout override do not
change), then `ErrDecodeArgs`, the `Classifier`, and the timeout override. See the
[cookbook](../COOKBOOK.md#8-stop-retrying-snooze-or-cancel-from-deep-inside-a-helper).

**A worker's `ErrValidation` is not retried.** A worker error that wraps `ErrValidation` (or a
`*ValidationError`) is classified `validation`, so the job is discarded instead of retried. A `Classifier`
that returns a class for it wins, and a timeout still reads as `timeout`.

<br>

## Stopping and draining

**Drain is explicit.** `Stop` and `Drain` are safe before `Run`, concurrently with it, and after it
returns:

```go
runner.Stop()                    // claim nothing further; non-blocking, idempotent, final
n := runner.InFlight()           // how many jobs are executing right now

ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()
if err := runner.Drain(ctx); err != nil {
    var timeout *flywheel.DrainTimeoutError
    if errors.As(err, &timeout) {
        log.Warn("drain timed out", "in_flight", timeout.InFlight)
    }
}
```

`Stop` bounds *when the next claim is issued*, not what happens to a claim already in flight: a batch
that came back from `Dequeue` after `Stop` landed is already leased, so it is dispatched rather than
stranded until the sweep, and `Drain` waits for it too.

**A stopped `Runner` is spent — there is no restart.** If your process outlives a single invocation (a
Lambda on a warm container, a bounded drain driven by an external scheduler), build a `Runner` per
invocation rather than stopping a shared one: a stopped `Runner` returns immediately having claimed
nothing, with no error to notice. `NewRunner` does no I/O, and the `Registry`, `Driver`, and database
handle are all safe to share. `Drain` **does not cancel in-flight work** — a
worker that must be interrupted should respect the context it was given, and `DefaultTimeout` already
bounds a hung attempt. Its contract is "no new claims, then wait", which is what makes a rolling deploy
lose no work. On timeout the still-running jobs keep their leases and are recovered by the lease sweep,
exactly as they would be after a process kill. A rolling deploy that adds a job kind has one more thing to
get right; see
[Rolling deploys and new job kinds](deploys-and-kinds.md#rolling-deploys-and-new-job-kinds).

**A `Node` does this for you.** Cancelling a `Node`'s context is a *drain* request, not an abort: every
runner, those added with `AddRunner` included, is told to stop claiming, each is drained against
`NodeConfig.DrainTimeout`, the timeout warning names how many jobs were still in flight, and only then is
the scheduler and health server torn down.
A zero `DrainTimeout` waits for in-flight work however long it takes — genuinely unbounded, since the
heartbeat renews a running job's lease indefinitely. Size it to the longest drain your deployment will
tolerate.

<br>

---

[All documentation](../README.md) · Related: [Leases and cancellation](leases-and-cancellation.md), [Limits and admission](limits-and-admission.md), [Deploys and job kinds](deploys-and-kinds.md)
