<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Executors and middleware

How to run one set of workers in two kinds of process, routed by executor class, and how to run your own code
around every attempt.

<br>

## Contents

- [Running one registry across two executors](#running-one-registry-across-two-executors)
- [Worker middleware](#worker-middleware)

<br>

## Running one registry across two executors

One registry and one database can serve two kinds of process: a long-running pool, and a bounded one that must
finish inside an invocation budget (Lambda, a Kubernetes Job, a CI step). `ExecutorClass`, a label you choose,
routes jobs between them.

```mermaid
flowchart TB
    P[Your producers] -->|"ExecutorClass: worker"| DB[(One database)]
    P -->|"ExecutorClass: burst"| DB
    DB -->|worker jobs| N["Long-running process<br>Node and scheduler"]
    DB -->|burst jobs| R["Bounded process<br>RunUntilIdle, then exit"]
```

```go
// One registry, built once, compiled into both binaries. Both know every kind;
// the class decides who claims what.
func newRegistry() *flywheel.Registry {
    reg := flywheel.NewRegistry()
    flywheel.Register(reg, ReindexWorker{})
    flywheel.Register(reg, ThumbnailWorker{})
    return reg
}
```

**The long-running process** runs a `Node` on its class, and owns the scheduler:

<!-- snippet:worker-process -->
```go
// One driver and one registry, shared by the runners and the scheduler.
driver, reg := flywheel.NewPostgresDriver(db), newRegistry()

// A runner per queue: each claim stays an index probe, and a busy queue holds
// back no other.
runner := func(queue string) flywheel.RunnerConfig {
    return flywheel.RunnerConfig{
        DB: db, Driver: driver, Registry: reg,
        Queues: []string{queue}, ExecutorClass: "worker", Concurrency: 4,
    }
}

node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners: []flywheel.RunnerConfig{runner("default"), runner("periodic")},
    Scheduler: &flywheel.SchedulerConfig{
        DB: db, Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg}), Driver: driver,
    },
})
if err != nil {
    return err
}
return node.Run(ctx)
```

**The bounded process** builds a bare `Runner`, on a driver and registry of its own, and drains under a deadline
that reserves a teardown margin below its own budget. Five seconds are enough: the jobs that the deadline cuts off are
handed back in it, and a claim that the database doesn't answer is given up after two.

<!-- snippet:bounded-process -->
```go
runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
    DB: db, Driver: driver, Registry: reg,
    Queues: []string{"default"}, ExecutorClass: "burst", Concurrency: concurrency,
})
if err != nil {
    return err
}

// Leave time to hand back the jobs still running. With a deadline at the
// platform's limit the process is killed first, and they wait for the sweep.
budget, cancel := context.WithTimeout(ctx, invocationBudget-teardownMargin)
defer cancel()

switch err := runner.RunUntilIdle(budget); {
case err == nil:
    // Every job reached a terminal state.
case errors.Is(err, context.DeadlineExceeded):
    // Budget spent with work outstanding. Normal for a bounded invocation, not a
    // failure: the next one goes on with the jobs that are left.
default:
    return err // a real failure: an outdated schema or a database error
}
```

**What `RunUntilIdle` guarantees.** It returns `nil` only when no job in the database is in a non-terminal
state, on any queue and of any class, not merely when this runner found nothing to claim. A job another pool is
still running, one waiting out a retry backoff, one scheduled for later, and a paused or held one all keep it looping. One that
has [expired](expiring-jobs.md) doesn't: `RunUntilIdle` ends such jobs itself, on every queue. What follows them is a job like
any other: this runner runs it on a queue it serves, and is kept waiting by it on any other.
So in a shared database the deadline is the usual way it ends, and `context.DeadlineExceeded` means the budget
was spent, not that something failed. A short database failure does not end it: it backs off and retries, and
returns the error only once the [poll backoff](workers-and-concurrency.md#poll-and-retry-backoff) reaches its
ceiling. It returns `flywheel.ErrRunnerStopped` if `Stop` ended it before the queue drained. A job of a kind
this runner does not register is not an error: it keeps the loop going until `UnknownKindGrace` has passed since
the job's enqueue, or since its first run when it is under a limit, and is then discarded (see
[Rolling deploys and new job kinds](deploys-and-kinds.md#rolling-deploys-and-new-job-kinds)).

**The deadline interrupts the jobs in flight, and a cancel of the context does the same.** Their workers' contexts end,
for the cause `flywheel.ErrInterrupted`. The deadline is the invocation's and not the job's, so a worker that returns an
error then has not failed: its attempt is recorded as `interrupted`, not as a `timeout`, and its job goes back to the
queue at once, in its old place and with its attempts intact. `RunUntilIdle` returns once that is recorded, and the next
invocation takes the job.

- **A job longer than every invocation still ends:** after [the first ten](workers-and-concurrency.md#how-often-an-interruption-is-free), each
  interruption spends an attempt.
- **A worker that ignores its context holds `RunUntilIdle` past the deadline.** Have it [stop with an
  error](leases-and-cancellation.md#what-a-worker-should-return).
- **To let running jobs finish instead,** call `runner.Stop()` while there is still time for them: the runner claims
  nothing more, and `RunUntilIdle` returns `ErrRunnerStopped` once they are done.

**Routing rules:**

| The job's class | Who can claim it |
|---|---|
| `flywheel.AnyClass` (the empty default) | any runner, whichever polls first |
| `"burst"` | a runner with `ExecutorClass: "burst"`, or any runner with `ClaimAnyClass: true` |

Leave a job unpinned unless it genuinely needs one pool's hardware, credentials, or budget.

**Deploying the two binaries at different times is a rolling deploy across executors.** A job of a kind only the
newer binary registers can be claimed by the older one, so
[Rolling deploys and new job kinds](deploys-and-kinds.md#rolling-deploys-and-new-job-kinds) applies, its
first-rollout caveat included.

> **Run a scheduler in the long-running process only.** The scheduler owns the periodic ticks, the lease
> sweep that reclaims jobs whose executor died, and the end of jobs that expired. Schedulers on one database elect a leader,
> and only the leader does that work, so every long-running process may have one. A bounded process gains nothing from one:
> it would stand by, or lead only until it exits.

**A `Driver` that you wrote yourself decides what a runner claims.** Nothing after the claim looks at a job's
[expiry](expiring-jobs.md), so its `Dequeue` has to leave out the jobs whose `expires_at` has come, by the clock it compares
`scheduled_at` with. For jobs under a [limit](limits-and-admission.md), `Dequeue` fills in `RawJob.Limit`, and `Finalize` stores a
retry and a snooze as `held`; the doc comment of [`Driver`](https://pkg.go.dev/github.com/mrz1836/go-flywheel#Driver) has the
columns. One that wraps a built-in driver has all of that already.

A complete, runnable version, on SQLite so that it needs no setup, is
[`examples/split-executors`](../../examples/split-executors).

<br>

## Worker middleware

**A middleware runs your code around every attempt.** It receives the next function in the chain and
returns one that runs in its place, so it can start a span, attach a tenant or a deadline policy to the
context the worker gets, report a panic with the job's identity, or time the attempt:

<!-- snippet:middleware -->
```go
timing := func(next flywheel.AttemptFunc) flywheel.AttemptFunc {
    return func(ctx context.Context, a flywheel.Attempt) (flywheel.Result, error) {
        start := time.Now()
        res, err := next(ctx, a)
        outcome, class := a.Outcome(ctx, res, err)
        slog.InfoContext(ctx, "attempt finished", "kind", a.Kind, "attempt", a.Attempt,
            "outcome", outcome, "error_class", class, "queue_wait", a.QueueWait, "took", time.Since(start))
        return res, err
    }
}
cfg := flywheel.RunnerConfig{
    // DB, Driver, Registry, Queues, ...
    Middleware: []flywheel.Middleware{timing},
}
```

- **Outermost first.** The first middleware runs first and returns last; the last one calls the worker.
  `NewRunner` builds the chain once, and refuses a nil entry.
- **It runs where the worker runs.** After `OnStart` and the lease heartbeat's start, on the worker's context, so
  a timeout, a cancel or [the end of the run](leases-and-cancellation.md#when-a-workers-context-ends) reaches the
  middleware too, and inside the panic recovery, so a middleware's panic is recorded like a worker's. A worker's own panic, one in its `Timeout`
  included, reaches each middleware as an error returned from `next`.
- **It can steer.** The context it passes to `next` is the worker's; one derived from the context it
  received keeps the request id. The result and error it returns are what the Runner records, and
  `Attempt.Outcome` says what that record will be. One that does not call `next` skips the worker. An
  [`Observer`](observability.md#observers-health-and-metrics) only watches.
- **`Attempt`** is the attempt's identity: id, kind, queue, attempt and budget, run id, parent, tags, metadata,
  enqueue time, and how long it waited. Changing its fields changes nothing the worker sees.
- Only an attempt that starts runs through it: not one of a kind the Runner doesn't register, nor one whose run
  ended before its worker could start. A Runner without middleware calls the worker directly, at no cost per
  attempt.

[`docs/CONTRACT.md`](../CONTRACT.md#what-is-guaranteed) says where the chain sits among the runtime's
guarantees.

<br>

---

**Next: [Testing your jobs](testing.md)** · [All documentation](../README.md) · Related: [Deploys and job kinds](deploys-and-kinds.md), [Workers and concurrency](workers-and-concurrency.md), [Observability](observability.md)
