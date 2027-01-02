<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Workers and concurrency

How to register a worker of your own or a ready-made one, how a runner fills its slots, how it backs off when the
database or a job fails, which errors are retried, how a worker steers the runner by returning an error, and how to
stop a node or a runner without losing work.

<br>

## Contents

- [Registering a worker](#registering-a-worker)
- [Ready-made workers](#ready-made-workers)
- [Concurrency and claim batching](#concurrency-and-claim-batching)
- [Poll and retry backoff](#poll-and-retry-backoff)
- [What an error does to a job](#what-an-error-does-to-a-job)
- [Stopping and draining](#stopping-and-draining)

<br>

## Registering a worker

**A worker can be a function.** `RegisterFunc` registers one under the kind its args type names, with the same
`Kind` method `Insert` reads:

<!-- snippet:register-func -->
```go
flywheel.RegisterFunc(registry, func(ctx context.Context, job *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
    job.Logger.InfoContext(ctx, "summarizing", "doc", job.Args.DocID)
    return flywheel.Result{}, nil
})
```

A named function or a method value works the same way. `Kind` is called once, at registration, on a zero value,
so it must return a constant rather than read the args' fields.

**`RegisterKindFunc` takes the kind as well,** for a function whose args don't name it. A job that [follows another
one](what-runs-next.md) gets that one's args, and an alert that serves many kinds takes `struct{}`:

<!-- snippet:register-kind-func -->
```go
flywheel.RegisterKindFunc(registry, "alert", func(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
    ended, _ := job.Ended()
    job.Logger.ErrorContext(ctx, "a job failed for good", "kind", ended.Kind, "id", ended.JobID)
    return flywheel.Result{}, nil
})
```

**A worker that declares more is a type.** A function's kind has the runtime's defaults. For its own
[queue, attempts or timeout](deploys-and-kinds.md#worker-defaults), a job that
[undoes or follows each of its jobs](what-runs-next.md), a [description, schema or args
check](deploys-and-kinds.md#describing-kinds), a `Timeouter`, a `Retryable` or a `Classifier`, write a type with a
`Kind` and a `Work` method, add the interface's method to it, and pass it to `Register`. The runtime reads those
interfaces from the worker, never from the args type.

All three panic at startup on a kind that is already registered, and on one that begins with `flywheel:`, which the runtime
keeps for its own. The two that take a function also panic on a nil one, an empty kind, and an args type that is an
interface.

**To test a worker, [run a job through it](testing.md#run-one-job).** One call in an ordinary Go test runs it with your own
runner's config, and says what became of the job.

<br>

## Ready-made workers

The [`workers`](https://pkg.go.dev/github.com/mrz1836/go-flywheel/workers) package has five that need no job-specific Go:
`ExecWorker` runs a command, `ShellWorker` and `PythonWorker` a script, `MageWorker` build targets, and `HTTPWorker` calls
a URL. Register the ones you use, and enqueue their args, such as `workers.ShellArgs`.
[examples/local-tasks](../../examples/local-tasks) runs three of them.

**A password or a token goes in as `${secret:NAME}`,** since the database stores a job's args. The worker's `Secrets` says
where each value is, and the worker reads it when an attempt starts:

<!-- snippet:worker-secrets -->
```go
secrets, err := workers.NewSecrets(map[string]workers.SecretSource{
    "api_token":   {Env: "API_TOKEN"},
    "db_password": {File: "/run/secrets/db_password"},
})
if err != nil {
    return nil, err
}
flywheel.Register(registry, workers.ShellWorker{Secrets: secrets})
flywheel.Register(registry, workers.HTTPWorker{Secrets: secrets})

// At the start: reads every value, so that the output of each job is masked.
for _, problem := range secrets.Check() {
    logger.Warn("a declared secret has a problem", "error", problem)
}
```

To declare others while the runners run, hand `Replace` all of them, and check again. Attempts already running keep what
they started with:

<!-- snippet:replace-secrets -->
```go
err := secrets.Replace(map[string]workers.SecretSource{
    "api_token": {File: "/run/secrets/api_token"}, // db_password is left out, so no job can name it
})
```

**If your program also changes its schedules,** declare the old and the new secrets together, change the schedules with
[`ReplacePeriodics`](periodic-jobs.md#replacing-the-declaration), and drop the old secrets once the jobs enqueued before
the change have run, since those still name them. A job whose secret isn't declared fails with `not declared`. It is
retried while it has attempts left, and then discarded.

**A request that holds a secret follows no redirect to another scheme, host or port.** `HTTPWorker` sees to that when its
`Doer`, the HTTP client you give it, is an `*http.Client` or the default one. A `Doer` of any other type is given the
values, and the worker can't see where it sends them, so it must refuse such a redirect itself.

[The daemon's guide](local-daemon.md#secrets) has the fields that take a reference and how to write one.
[Masking secrets](run-output-and-logs.md#masking-secrets) has what is hidden. Only the daemon refuses a secret in plain
text: here, nothing checks a job's args for one.

<br>

## Concurrency and claim batching

**`Concurrency` is the pool size.** A runner keeps up to that many jobs in flight, claims to fill
whatever slots are free, and dispatches each job independently, so a slot can claim again as soon as its own
job finalizes. One slow job holds one slot, never the loop: at `Concurrency: 8`, a single 60-second job leaves
the other seven slots claiming and running throughout. To bound the jobs of one customer, or of all processes together, use
a [limit](limits-and-admission.md). An operator can also [cap a queue](limits-and-admission.md#a-cap-on-a-queue) lower while
the runner runs.

At `Concurrency: 1`, the default on PostgreSQL and on SQLite, a runner runs each job on its own loop goroutine,
strictly one after another. Above 1, workers run beside each other, so whatever they share must be safe for that.

<!-- snippet:pool-config -->
```go
cfg := flywheel.RunnerConfig{
    // DB, Registry, Queues, ...

    // Up to eight jobs in flight. Slots refill independently.
    Concurrency: 8,

    // Optional. Caps how many jobs one claim asks for. Zero claims exactly the
    // free-slot count, which suits almost every deployment. Set it lower to
    // smooth claim bursts across a fleet of runners on one database. It never
    // raises a claim above the free-slot count.
    ClaimBatchSize: 2,

    // Optional. Ceiling on the delay between polls after consecutive failures;
    // zero selects 30s. The delay starts at PollInterval, doubles per consecutive
    // failure with jitter, and resets on the first success.
    MaxPollBackoff: 30 * time.Second,

    // Optional. Base and ceiling of the per-job retry ladder; zero selects 1s and
    // 1m. A retry's delay starts at RetryBackoffBase, doubles per attempt with
    // jitter, and holds flat at MaxRetryBackoff.
    RetryBackoffBase: 30 * time.Second,
    MaxRetryBackoff:  30 * time.Minute,
}
```

### Choosing the number of slots

It depends on what a job spends its time on:

| A job mostly | Slots |
|---|---|
| waits: for a request, a command, another service | many. A waiting job costs this machine little, so what counts is what the other side can take, and a [limit](limits-and-admission.md) keeps the whole fleet to that |
| computes | about as many as the CPUs you want to give to jobs |
| writes to the database its jobs are in | on PostgreSQL, as many as its connections and its disk can take. On SQLite, a few: more bring little |

- **On PostgreSQL, size the connection pool with the slots.** A runner needs a connection for each of them, and one for
  its claims ([Tuning](../TUNING.md#concurrency-pool-size-and-the-connection-pool)).
- **On SQLite, jobs run side by side and writes take turns.** A file takes one write at a time, so the runner's claims,
  renewals and finalizes, and what your workers write to the same file, go one after another. The runner's own are short,
  and one claim fills every free slot, so even quick jobs gain from a few slots. Leave the connection pool uncapped
  ([the SQLite checklist](../RUNBOOK.md#embedder-sqlite-checklist)).
- **On SQLite, send a worker's writes through the executor `WrapSQL` returned:** its `Exec`, or a transaction from its
  `Begin`. Those take their turn. A write on the `*sql.DB` itself takes none. The writers then get in each other's way,
  and more slots can make the jobs slower ([Writers on SQLite](../DATABASE.md#writers-on-sqlite)).
- **Keep a worker's transaction on a SQLite file short.** While it holds the write lock, no job on that file is claimed,
  renewed or recorded, and other writes fail with [`database is locked`](../RUNBOOK.md#symptom-database-is-locked). Do
  the slow part first, then begin, write and commit. If a transaction is held for about as long as the lease and the
  reclaim grace together, 90 seconds at the defaults, the sweep can take jobs that are still running, and they run a
  second time.
- **On SQLite, prefer more slots to more runners.** Each runner's polls take a turn at the file, also when there is
  nothing to claim. Start a second runner for a queue that must have slots of its own.

**A worker that waits for another job takes two slots.** `WaitForJob` on a job in the worker's own queue needs a slot
free to run that job in, and when every slot holds a worker that waits, none of them ever ends. It also needs a runner in
`Run`, as a `Node`'s are. `RunUntilIdle`, once it finds nothing to claim, waits for its running jobs to end before it
looks again. To go on when other jobs are done without holding a slot, name [what runs next](what-runs-next.md).

<br>

## Poll and retry backoff

**A failing database is not polled at the empty-queue rate.** Consecutive poll failures climb an
exponential ladder from `PollInterval` to `MaxPollBackoff`, and each attempt logs once — so the log rate
follows the backoff rather than the poll interval. A fleet of runners therefore does not flood a database that
is restarting or failing over, or its own logs. `PollInterval` is 100 ms by default.

`Run` never gives up: it keeps polling at the ceiling until the database returns. `RunUntilIdle` rides out a
short failure and returns an error once the ladder reaches its ceiling, after
`⌈log₂(MaxPollBackoff / PollInterval)⌉ + 1` consecutive failures: ten at the defaults, about 51 seconds. It does
so whether or not its context has a deadline.

**A per-job retry has its own ladder, and its ceiling is sized against the attempt budget.** A failed
attempt is rescheduled after a delay that starts at `RetryBackoffBase` (default 1s), doubles per attempt
with jitter, and holds flat at `MaxRetryBackoff` (default 1m) — separate from the poll ladder above, and
overridable per worker with `Retryable.NextRetry`. The default ceiling suits a dependency that recovers in
minutes: the delay reaches one minute at the seventh retry, and a 25-attempt budget is spent in about nineteen
minutes. In an outage of several hours the job is discarded while the dependency is still down. Raise the
pair together to stretch the same budget across the outage. With `RetryBackoffBase: 30s` and
`MaxRetryBackoff: 30m` the ladder climbs `30s → 1m → 2m → 4m → 8m → 16m` and then holds at 30m, so
`MaxAttempts: 8` spans about an hour and `MaxAttempts: 20` spans most of a workday (~7h). The cap only
widens the spacing of the later retries, never the first one's delay. Pick the outage length you must ride
out, then choose the ceiling and `MaxAttempts` so their ladder covers it. Where a late retry is worth nothing, give the job
[an expiry](expiring-jobs.md): no attempt starts after that, whatever is left of the budget.

<br>

## What an error does to a job

A job moves between these states. A runner claims it from `available`, `retryable` or `scheduled` once it is due:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> available: Insert
    [*] --> held: Insert, under a limit
    held --> available: let in
    available --> running: claimed
    running --> succeeded: the worker returns
    running --> retryable: an error, attempts left
    retryable --> running: claimed after a backoff
    running --> scheduled: Snooze
    scheduled --> running: claimed when due
    running --> held: an error or Snooze, under a limit
    running --> available: its process stopped or died
    running --> discarded: no attempts left, or a permanent error
    running --> cancelled: Cancel
    available --> expired: not started in time
    retryable --> expired
    scheduled --> expired
    held --> expired
    succeeded --> [*]
    discarded --> [*]
    cancelled --> [*]
    expired --> [*]
```

Only a job under a [limit](limits-and-admission.md#jobs-that-wait) is ever `held`: until it is due, for its retry too, and then
until there is room for it. A job without one that is enqueued for a later time is `available` with a due time in the future,
not `scheduled`. Operators move jobs too: a waiting job can be paused until it is resumed, and any unfinished job can be
cancelled ([Job controls](job-controls.md)). Only a job that was given [an expiry](expiring-jobs.md) can end as `expired`, a
paused or held one too.

**An error is retried unless its class says otherwise.** Every failed attempt is recorded with an error class:

| Class | When | What happens |
|---|---|---|
| `transient` | any error no other rule classifies, a recovered panic included | retried while attempts remain |
| `timeout` | an error wrapping `context.DeadlineExceeded`, which is what an execution timeout leaves on the context | retried while attempts remain |
| `validation` | an error wrapping `ErrValidation`, or args that do not decode | discarded |
| `permanent` | `flywheel.Permanent(err)` | discarded |

A failure on the last attempt discards the job whatever its class. A worker that implements `Classifier`
chooses the class itself.

**A panic costs one attempt, not the process.** One in `Work` fails the attempt as an error does, and [its stack is
kept](run-output-and-logs.md). One in the worker's `Timeout` does the same, and `Work` isn't called without its bound. One in
`Classify` or `NextRetry` changes less: the attempt has the class, or the wait, that it would have without that method. The
runner [logs a warning](observability.md#observers-health-and-metrics) for a panic in any of these three methods. It can't
recover a panic on a goroutine that a worker starts, which ends the process.

**A timeout bounds one attempt.** It comes from the first of these that is set: the job's `InsertOpts.Timeout`
(or its kind's `Defaults`), the worker's `Timeouter`, and `RunnerConfig.DefaultTimeout`. None is set by default,
and `workers.HTTPWorker` then bounds its request at five minutes. The runner cancels the worker's context when
the time is up; a worker that ignores its context runs on. How late an attempt may start is another matter, the job's
[expiry](expiring-jobs.md).

**Args that do not decode are never retried.** When a job's stored args do not fit its worker's args type, the
worker never runs: the attempt fails with `jobs: decode args for kind "…": …`, which matches `ErrDecodeArgs` and
`ErrValidation`, and it is classified `validation` without asking the worker's `Classifier`, so the job is
discarded on that attempt. Fix the producer or the args type, then replay. A worker that must accept a shape its
type cannot decode declares `json.RawMessage` args and decodes inside `Work`, where its `Classifier` applies.

**A worker can steer the runner by returning an error.** `flywheel.Permanent(err)` discards the job now,
whatever attempts remain; `flywheel.Snooze(d)` reschedules it after `d` without spending an attempt, as
`Result.Snooze` does; `flywheel.Cancel(err)` ends it as `cancelled`, as `Result.Cancel` does, with the
message on the run. Each survives wrapping (`errors.As`), so a helper several calls deep can return one
without the worker translating it. A zero or negative `Snooze` delay makes the job available at once. When
several apply, what the `Result` sets wins over a returned error, and `Cancel` wins over `Snooze`, and `Snooze` over
`Permanent`. The contract has [the whole order](../CONTRACT.md#the-order-of-verdicts), and the
[cookbook](../COOKBOOK.md#8-stop-retrying-snooze-or-cancel-from-deep-inside-a-helper) an example.

**A worker's `ErrValidation` is not retried.** A worker error that wraps `ErrValidation` (or a
`*ValidationError`) is classified `validation`, so the job is discarded instead of retried. A `Classifier`
that returns a class for it wins, and a timeout still reads as `timeout`.

<br>

## Stopping and draining

### A node

**End the context you gave `Run`, and the node stops in good order.** Pass it a context that ends on SIGTERM
(`signal.NotifyContext`). The jobs then have 25 seconds in all (`NodeConfig.DrainTimeout`):

1. The node claims nothing more, for any of its runners, and the running jobs may finish. It is gone as soon as they have.
2. About 17 seconds in, it interrupts the jobs still running, which leaves them the last 8 (`InterruptGrace`) to stop. Their
   workers' contexts end, for the cause `flywheel.ErrInterrupted`, and a job whose worker then returns an error goes back to
   the queue at once, with its attempts intact, for another process to run.
3. After the jobs, the rest of the node gets at least one second, so `Run` can end up to a second after `DrainTimeout`. The
   scheduler gives up its [lead](scheduler-and-retention.md#one-leader-however-many-schedulers) in it.

**If your jobs take longer, give them the time:** set `DrainTimeout` to your longest job plus ten seconds, and what your
platform allows a few seconds above that.

<!-- snippet:drain-timeout -->
```go
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners:      runners,
    DrainTimeout: 110 * time.Second, // for jobs of up to 100, where the platform kills the process after 120
    // InterruptGrace, the last part of it, is a third of DrainTimeout, and at most ten seconds.
})
```

The platform's limit is the time between its stop signal and its kill. A process that is killed records nothing: its jobs
wait for the [lease sweep](leases-and-cancellation.md#leases-the-heartbeat-and-the-fence), and each has spent an attempt.
These are common limits, and every one of them can be configured:

| Where the process runs | Killed after, by default | `DrainTimeout` |
|---|---|---|
| Kubernetes | 30 s (`terminationGracePeriodSeconds`) | leave it at zero |
| Amazon ECS | 30 s (`stopTimeout`, up to 120 s on Fargate) | leave it at zero, or 110 s for a `stopTimeout` of 120 |
| systemd | 90 s (`TimeoutStopSec`) | up to 80 s |
| `docker stop` | 10 s | 7 s, or allow it more time |

**On Kubernetes, a `preStop` hook uses the same 30 seconds.** With one that sleeps for 10, only 20 are left when SIGTERM
comes. Set `DrainTimeout` to 15 seconds then, or raise `terminationGracePeriodSeconds` by what the hook takes.

**A worker passes its context to what it calls, and returns the error that comes back.** One that returns no error when it is
stopped has [lost the rest of its work](leases-and-cancellation.md#what-a-worker-should-return).

**A worker that ignores its context can't be handed back.** A second copy of its job would run beside the first. `Run`
returns without it when `DrainTimeout` has passed, and the log says [how many jobs were
left](../RUNBOOK.md#symptom-leases-keep-expiring). Once the process is gone they are recovered as after a crash.

**On a second signal, call `Interrupt`.** It is for a person at a terminal, say, who has waited long enough: the running
jobs are interrupted at once.

<!-- snippet:second-signal -->
```go
ctx, drain := context.WithCancel(context.Background())
defer drain()
signals := make(chan os.Signal, 2)
signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
defer signal.Stop(signals)
go func() {
    <-signals
    drain() // the first signal ends ctx: the running jobs may finish
    <-signals
    signal.Stop(signals) // a third one ends the process
    node.Interrupt()     // the second: the running jobs are handed back now
}()
return node.Run(ctx)
```

`Run` still returns only once they are recorded, inside the same `DrainTimeout`. With a negative one it goes on waiting for a
worker that ignores its context, which is what the third signal is for. `Interrupt` is safe at any time and from any
goroutine, and it stays in force: on a node whose context is live it makes `Run` stop and return, and before `Run` it keeps
the node from starting.

**A component that fails stops the node as `Interrupt` does.** When the health server can't listen, for instance, the
running jobs are interrupted and handed back, and `Run` returns the error. The scheduler and the health server don't
wait for the jobs then: a standby can lead at once, and `/readyz` stops answering. One that fails while the node is
already stopping doesn't cut that short: the jobs keep the time they have, and `Run` returns the error at the end.

**Two settings change when the jobs are interrupted:**

- `DrainTimeout: -1` waits for the running jobs, however long they take. Their leases are renewed meanwhile. Use it where
  nothing kills the process.
- `InterruptGrace` is the last part of `DrainTimeout`, and `NewNode` refuses one that is longer. `-1` interrupts only as
  `DrainTimeout` passes, and `Run` doesn't wait for the jobs after it. It is for workers that must not be asked to stop
  early. A job that is still running then is recovered as after a crash, unless its worker returns, and the attempt is
  recorded, before the process exits.

<a name="a-stop-while-the-database-doesnt-answer"></a>**A stop while the database doesn't answer takes longer, also with
nothing running.** A claim that a runner has sent may have taken a job, so the stop waits for it as for a job. It gives a
claim up two seconds after the jobs are interrupted: 19 seconds into a stop at the defaults, and two after `Interrupt`.
With `DrainTimeout: -1` it waits until the database answers. The attempts that ended meanwhile can't be recorded either,
so their jobs are recovered as after a crash.

[`RemoveRunner`](nodes-and-queues.md#adding-and-removing-runners-while-a-node-runs) and a [requested
drain](nodes-and-queues.md#nodes-and-queue-pause) interrupt nothing, since the process isn't stopping. A rolling deploy
that adds a job kind has one more thing to get right: see
[Rolling deploys and new job kinds](deploys-and-kinds.md#rolling-deploys-and-new-job-kinds).

### How often an interruption is free

**The first ten interruptions of a job cost no attempt.** They are counted over its life. After that each one spends an
attempt, as a failure does, so a job that takes longer than your processes live ends as `discarded`, for the reason
`interrupted`. An attempt that was stopped before its worker started is always free, and doesn't count.

`DriverOpts.MaxInterruptions` is another number, and a negative one lets every interruption spend an attempt. Set it on the
driver that the runner has. On PostgreSQL:

<!-- snippet:max-interruptions -->
```go
driver := flywheel.NewPostgresDriverWithOptions(db, flywheel.DriverOpts{MaxInterruptions: 3})
```

On SQLite:

<!-- snippet:max-interruptions-sqlite -->
```go
driver, err := flywheel.NewSQLiteDriverWithOptions(db, flywheel.SQLiteOpts{
    DriverOpts: flywheel.DriverOpts{MaxInterruptions: 3},
})
```

### A runner of your own

**Ending the runner's context interrupts its jobs at once.** They are handed back as a node's are. To let them finish first,
give the runner a context of its own, drain it when the signal comes, and end that context last. That is what a `Node` does:

<!-- snippet:stop-a-runner -->
```go
runCtx, interruptJobs := context.WithCancel(context.Background())
defer interruptJobs()
ended := make(chan error, 1)
go func() { ended <- runner.Run(runCtx) }()

select {
case err := <-ended:
    return err // it couldn't start: the schema is outdated, say
case <-signalCtx.Done(): // from signal.NotifyContext
}

// Claim nothing more, and give the running jobs 20 seconds to finish.
drainCtx, cancelDrain := context.WithTimeout(context.Background(), 20*time.Second)
defer cancelDrain()
if err := runner.Drain(drainCtx); err != nil {
    slog.Warn("interrupting the jobs still running", "error", err) // the error says how many
}

interruptJobs() // the jobs that are left go back to the queue
if err := <-ended; !errors.Is(err, context.Canceled) {
    return err
}
return nil // every attempt is recorded
```

`Run` returns only then, so wait for it. A worker that ignores its context keeps it waiting, and so does a database that
doesn't answer, for up to two seconds.

**`Drain` claims nothing more, waits, and cancels nothing.** When it times out, its `*DrainTimeoutError` counts the jobs still
running in `InFlight`. `Stop` does only the first part, without waiting. It decides when the last claim is sent, and not what
becomes of one on its way: the jobs that one brings are leased already, so they are run, and `Drain` waits for them too. Both
are safe before `Run`, beside it and after it.

**A runner that was given a deadline** is for a process with a time limit: see [the bounded
process](executors-and-middleware.md#running-one-registry-across-two-executors).

**A stopped `Runner` cannot be restarted.** If your process outlives a single invocation (a Lambda on a warm
container, a bounded drain driven by an external scheduler), build a `Runner` per invocation rather than
stopping a shared one: `Run` on a stopped `Runner` returns `nil` at once, having claimed nothing. (`RunUntilIdle`
returns `ErrRunnerStopped`.) Given a `Driver`, `NewRunner` does no I/O (without one, on SQLite, it reads the
connection's pragmas), and the `Registry`, `Driver`, and database handle are all safe to share.

<br>

---

**Next: [Limits](limits-and-admission.md)** · [All documentation](../README.md) · Related: [Leases and cancellation](leases-and-cancellation.md), [Deploys and job kinds](deploys-and-kinds.md), [Jobs that expire](expiring-jobs.md)
