<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Upgrading

What each release asks of a program, a config and a database, newest first. Read every section that names the release
you run, or a later one.

<br>

## Contents

- [From v0.53.1](#from-v0531)
- [From v0.52.0](#from-v0520)
- [From v0.51.1](#from-v0511)
- [From v0.51.0](#from-v0510)
- [From v0.50.0](#from-v0500)
- [From v0.49.0](#from-v0490)
- [From v0.47.0 or earlier](#from-v0470-or-earlier)

<br>

## From v0.53.1

A job can now be under a [limit](guides/limits-and-admission.md): two at once for each customer, say, or ten starts a second for
each API key, over every process and queue. Limits replace the limiter that processes shared through the database, `DBLimiter`,
which is gone. How you upgrade depends on which of them you use:

| You | Do this |
|---|---|
| have a `DBLimiter` | Migrate the database, and [replace the processes that have one last](#replace-a-dblimiter). Then read [`DBLimiter` is gone](#dblimiter-is-gone) |
| have none, and give no job a limit yet | [Migrate the database](INTEGRATING.md#upgrading-an-existing-database), then deploy, as always. Nobody has to stop: both releases can run on the migrated database |
| want to use limits | The same, and give the first job its limit [in a later deploy](#no-limit-before-every-process-is-replaced). To have them at once, migrate, stop every process of the old release, and start the new one |

The compiler finds the Go names that are gone. It finds none of these:

| You | Read |
|---|---|
| list the live states, in SQL or in code, or have a `switch` over a job's state | [A sixth live state](#a-sixth-live-state) |
| name the indexes `jobs_unique_active_key` or `jobs_expiring` in a check or a migration of your own | [New indexes, and two that replaced others](#new-indexes-and-two-that-replaced-others) |
| call `/v1/limiters` of the operator API, or `flywheel limits` in a script | [`DBLimiter` is gone](#dblimiter-is-gone) |
| have a `Driver` that writes `Dequeue` or `Finalize` itself | [A `Driver` of your own knows limits](#a-driver-of-your-own-knows-limits) |

### No limit before every process is replaced

v0.53.1 runs on the migrated database as before, as long as no job is under a limit. It knows neither limits nor the state
`held`, in which their jobs wait:

- **It takes a held job for a finished one.** When it ends a job of a batch whose others are held, it enqueues what follows the
  batch, though most of it hasn't run.
- **It goes past limits.** A job that it retries, resumes or replays is available at once, whatever room there is.
- **It lets nobody in.** When it ends a job that had a place, the next one of its key waits for the lease sweep.

Operator tools do the same as runners: an old `flywheel jobs retry` passes a limit, and an old `flywheel jobs cancel` can end
a batch too early. So replace the command wherever it is installed, before the first job gets a limit. `flywheel doctor` of the
new release names each registered node that still runs an older one, and fails for it once a job is under a limit. It can't see a
process that registers no node.

A kind's `Defaults` put its jobs under a limit too, so leave `Limit` out of the workers of this deploy as well.

### Replace a `DBLimiter`

**Nobody has to stop for the migration.** The two tables that a `DBLimiter` counts in stay, so the old processes go on holding to it
while you migrate, and while the new release starts beside them. But the new release doesn't know it: a runner of it on the same
queue claims past it. And a limit, which takes its place, needs every old process gone. So replace those processes last:

1. **Migrate,** with `flywheel migrate`, `flywheel.Migrate`, or your own tool and `0007_keyed_limits.sql`, and then the indexes.
   Until then a `Runner`, a `Scheduler` and a `Node` of the new release refuse to start, with `ErrSchemaOutdated`.
2. **Replace every process that has no `DBLimiter`,** and the `flywheel` command, and give no job a limit yet. Leave the queues
   that a `DBLimiter` guards to the old processes.
3. **Stop those as well.** From here on the jobs on their queues wait, and nothing of the old release runs.
4. **Start the new release on these queues too,** with the rules declared and the jobs under their limits.

When all of your processes are one program, steps 2 to 4 are one: stop them all, and start the new release.

**The overrides that `SetLimiterBudget` stored stay in the old table,** where this release doesn't look. Read them before or after
the upgrade, and set those you want to keep with `SetLimit` or `flywheel limits set`:

```sql
SELECT resource, max_concurrent_override, rate_override, burst_override FROM limiter_buckets
WHERE max_concurrent_override IS NOT NULL OR rate_override IS NOT NULL OR burst_override IS NOT NULL;
```

**Drop `limiter_buckets` and `limiter_holds` once the old release is gone for good,** or leave them to a later release, which
will. `flywheel doctor` reminds you while there is something in them. If you drop them and the old release comes back after all, a
runner that has a `DBLimiter` refuses to start until its `Migrate` has made them again.

**When the old release migrates the database again,** two old indexes come back. The next `Migrate` of the new one drops them.
[Rolling back](INTEGRATING.md#rolling-back) says what to do with jobs that are held.

### `DBLimiter` is gone

It guarded a runner, so each thing it protected took a runner and a queue. A limit is on the job. It needs neither, no
`HoldTTL` to guess, and no sweeper, and a job that waits for it takes no slot. `Limiter`, `NewTokenBucket` and the limiter
settings of a `Runner` stay as they are.

Before:

```go
limiter, err := flywheel.NewDBLimiter(db, flywheel.DBLimiterConfig{
    Rate: 10, Interval: time.Second, MaxConcurrent: 5, HoldTTL: 10 * time.Minute,
})
if err != nil {
    return err
}
go limiter.RunSweeper(ctx)
runner := flywheel.RunnerConfig{
    DB: db, Registry: registry, Queues: []string{"mail"},
    Limiter: limiter, Resource: "mail-api",
}
```

After. Declare the rule at every start, before the first insert:

<!-- snippet:declare-the-rule -->
```go
err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
    "mail-api": {MaxConcurrent: 5, Rate: 10, Interval: time.Second, Burst: 10},
})
```

And name it in the `Defaults` of each worker that the runner served:

<!-- snippet:name-the-limit -->
```go
func (MailWorker) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "mail-api"}}
}
```

That covers the jobs which are in the queue already. Look at two of the numbers:

- **`Burst` is 1 unless you say more.** It was `Rate`. Set it, as above, to keep what you had.
- **`MaxConcurrent` is at most 1,000.**

What each name became:

| Before | After |
|---|---|
| `NewDBLimiter`, `DBLimiterConfig`, and the limiter with its `RunSweeper` | `DeclareLimits`, `LimitRule`, and a `Limit` on the jobs or their kind |
| `SetLimiterBudget(ctx, db, resource, LimiterBudget{MaxConcurrent: &two})`, which replaced single numbers | `SetLimit(ctx, db, name, &LimitRule{MaxConcurrent: 2})`. The rule is whole: what it leaves zero is no cap |
| `SetLimiterBudget` with the zero `LimiterBudget` | `SetLimit` with a nil rule. The zero `LimitRule` lifts the limit |
| `ListLimiters`, `LimiterInfo` | `ListLimits`, `ListLimitKeys` for who waits, and `GetLimitKey` for one of them |
| `flywheel limits set <resource> --max-concurrent none` | `flywheel limits set <name> --clear`. The columns of `flywheel limits`, and the fields of its `--json`, are others |
| `GET /v1/limiters`, `PUT /v1/limiters/{resource}/budget` | `GET /v1/limits` and `/v1/limits/{name}/keys`, `PUT` and `DELETE /v1/limits/{name}/override`, and `/v1/limits/{name}/keys/{key}` for one key |
| the actions `limiters.read` and `limiters.set_budget`, and `Target.Resource` | `limits.read`, `limits.set` and `limits.clear`, and `Target.Limit` |

The entries of old overrides stay in the control history, under `AuditTargetLimiter`. New ones have the limit's name there, and
in `from` and `to` the override before and after, a whole rule each, or `null` for none.

### A sixth live state

`held` joins `available`, `running`, `retryable`, `scheduled` and `paused`. No job has it before you give one a limit.

- **In SQL of your own,** add it wherever you list the live states. `finalized_at IS NULL` asks the same without a list.

  ```sql
  -- Before: state IN ('available', 'running', 'retryable', 'scheduled', 'paused')
  SELECT queue, count(*) FROM jobs WHERE finalized_at IS NULL AND deleted_at IS NULL GROUP BY queue;
  ```

- **In Go,** `flywheel.NonTerminalStates()` has it. Give `flywheel.StateHeld` a case in a `switch`.
- **Beside the other counts there is a `Held`,** in `QueueDepth`, `QueueInfo`, `QueueDepthPoint` and `QueueHealth`, and a column
  `held` in `job_queue_samples`. A held job is in none of the others, so a sum of them needs it. One that is due later is held
  too, and not in `ScheduledAhead`.
- **The line `jobs: queue health` has a field `held`.**
- **The operator API** has `held` among the states, and `limit` and `hold` on a job. A client generated from its document, with a
  closed list of states, has to be generated again.

### New indexes, and two that replaced others

`Migrate` builds six indexes, and so does `InstallIndexes` where your own tool migrates. Five are on `jobs`, so on a large
PostgreSQL table build them without blocking your writers: `flywheel migrate --concurrently --lock-timeout 5s`, or
`Concurrently` and `LockTimeout` in `MigrateOpts` or `IndexOpts`. `flywheel serve` does so by itself. Three hold only jobs
under a limit.

`jobs_active_key` replaces `jobs_unique_active_key`, and `jobs_expiry` replaces `jobs_expiring`, since the old two don't cover
`held`. Each old one is dropped once the new ones are in place, so a `UniqueActiveKey` is never free in between. If a check or a
migration of yours names an old index, change the name.

### A `Driver` of your own knows limits

One that wraps a built-in driver, and calls its `Dequeue` and its `Finalize`, has nothing to do. One that writes them itself, and
whose jobs get limits, does two things more:

- **`Dequeue` sets `RawJob.Limit`** from the columns `limit_name` and `limit_key`. Without it the next job of a key waits for
  the lease sweep.
- **`Finalize` stores a retry or a snooze of such a job as `held`,** and returns `FinalizeOutcome.Held`. Set `hold_reason` to `due`,
  `hold_until` to the time it is due, and `held_at` to now. Without it the job keeps its place while it waits.

### What else is different

- **A scheduler looks for held jobs each second, and a runner every five,** with one read of a few index entries. So a
  `Scheduler` refuses to start without `job_queues` as well.
- **An index that a concurrent build left invalid is [built again](DATABASE.md#an-invalid-index)** by the next `Migrate` or
  `InstallIndexes`. A unique one was reported as drift, and needed `Reconcile`.
- **`InstallStorageParameters` also sets those of `job_keys`.**
- **`ExplorerIndexSet` has one more,** `jobs_explore_limit`, at the end of the list.
- **A registering node stores the release of go-flywheel that it runs,** in `job_nodes.runtime_version`. `flywheel nodes` shows it as
  `RUNTIME`.
- **[The Grafana dashboard](dashboards/README.md) shows the held jobs** by queue and reason. Import it again.

<br>

## From v0.52.0

A job can now have [an expiry](guides/expiring-jobs.md), after which it isn't started any more. If you give none, there is
nothing to do but to [migrate the database](INTEGRATING.md#upgrading-an-existing-database) before the deploy, as always. If you
want to use expiries, the order matters:

1. Migrate the database. The old release runs on it as well.
2. Replace every process of the old release.
3. [Give the first job an expiry](#no-expiry-before-every-process-is-replaced) in a later deploy.

The compiler names none of the places that may need a change:

| You | Read |
|---|---|
| list the finished states, in SQL or in code, or have a `switch` over a job's state or the reason it ended for | [A fourth finished state](#a-fourth-finished-state) |
| give a kind an `ExpiresIn` | [A kind's expiry needs the registry](#a-kinds-expiry-needs-the-registry) |
| have a `Driver` that writes `Dequeue` itself | [A `Driver` of your own leaves out expired jobs](#a-driver-of-your-own-leaves-out-expired-jobs) |
| have an `Observer` that wraps another | Give it the method `OnExpire` too, and pass the event on ([Observability](guides/observability.md#observers-health-and-metrics)). Otherwise the inner one doesn't hear of expired jobs |

### No expiry before every process is replaced

Schema version 6, `0006_job_expiry.sql`, adds `expires_at` to `jobs` and `expires_in_ms` to `job_kinds`, both nullable. Until
`jobs` has its column, a `Runner`, a `Scheduler` and a `Node` of the new release refuse to start, with `ErrSchemaOutdated`.
There is also one more index, `jobs_expiring`. `Migrate` builds it, and where your own tool migrates, `InstallIndexes` does.

v0.52.0 runs on the migrated database as before, but it doesn't know what an expiry is:

- **Its runners start a job that has expired,** however late it is.
- **It takes `expired` for a state that isn't finished.** Its `WaitForJob` goes on waiting for such a job, its `Progress`
  counts it as pending, and its retention keeps it.

So leave `ExpiresAt` and `ExpiresIn` out of the deploy that brings this release, in the `Defaults` of your workers too, and add
them in the next one. [Going back](INTEGRATING.md#rolling-back) has the same condition, and the expired jobs have to go first.

### A fourth finished state

`expired` joins `succeeded`, `cancelled` and `discarded`. No job has it before you give one an expiry.

- **In SQL of your own,** add it wherever you list the finished states. `finalized_at IS NOT NULL` asks the same without a
  list.
- **In Go,** use `flywheel.TerminalStates()`, or add `flywheel.StateExpired`. The reason in `job.Ended()` is
  `flywheel.ReasonExpired`.
- **What follows a failure follows an expired job too,** so an alert on every failure hears of each one. Look at the reason to
  [leave them out](guides/expiring-jobs.md#how-an-expired-job-ends).
- **The operator API** has `expired` among the states and the reasons, and `expires_at` on a job. A client generated from its
  document, with a closed list of either, has to be generated again.

### A kind's expiry needs the registry

`ExpiresIn` in a worker's `Defaults` works as its other defaults do: only on an insert that knows the worker's registry, such
as one through a `Client` with `ClientOpts.Registry` ([Worker defaults](guides/deploys-and-kinds.md#worker-defaults)). Jobs
that any other client inserts never expire. A Scheduler's `Client` needs it for the fires of its schedules.

### A `Driver` of your own leaves out expired jobs

One that wraps a built-in driver, and calls its `Dequeue`, has nothing to do. One that claims by itself has to leave out a job
whose `expires_at` has come, since nothing after the claim looks at it. Add this to the claim's conditions, with the time
that you compare `scheduled_at` with:

```sql
AND CASE WHEN expires_at <= now() THEN 1 ELSE 0 END <> 1
```

[Why it is a `CASE`](DATABASE.md#what-a-claim-reads).

### What else is different

- **`DriverOpts.FollowUpChunkSize` stops at 2,978** on PostgreSQL and at 1,560 on SQLite, where it was 3,276 and 1,638. A
  larger value reads as that maximum.
- **A scheduler looks for expired jobs every five seconds.** That is one read of an index, which is empty while no waiting job
  has an expiry. `SchedulerConfig.ExpiryInterval` sets another pace, and a negative one turns it off.
- **An insert whose `UniqueActiveKey` is held asks whether the job that holds it has expired.** The read that names the holder
  says so, so an `Insert`, an `Enqueue` or a `TriggerPeriodic` sends no more statements than before. One read more goes out
  where nobody asked for that name, or for others beside it: when a schedule with `OverlapSkip` leaves a fire out, for a chunk
  of `InsertMany` that skips rows for keys of both kinds, or with `SkipDuplicates`, and when an `InsertBatch` is refused.
- **When that read fails, so does the insert.** An `Insert` with a `UniqueActiveKey`, or an `InsertBatch` with such an item,
  returned `ErrAlreadyEnqueued` with an empty `ExistingID` then. Now it returns the read's error, which isn't
  `ErrAlreadyEnqueued`: the job that holds the key may have expired, and nothing was enqueued. For a `UniqueKey` alone it is as
  it was.
- **`EndedJob.AttemptMayRun` is true in one case more:** for a job that was cancelled while it waited, after the lease sweep or a
  retry with `AllowRunning` had put it back beside its old worker. It was false. An undo that waits when it is true, as
  [the guide's does](guides/what-runs-next.md#undo-a-job-that-failed-for-good), now waits there too.
- **[The Grafana dashboard](dashboards/README.md) shows the expired jobs** by kind. Import it again.

<br>

## From v0.51.1

A process that stops now hands the jobs it can't finish back to the queue, and that spends none of their attempts. If
`flywheel serve` is all you run, you most likely have nothing to do: it migrates the database itself, and
[hands its jobs back too](#serve-puts-the-jobs-it-stops-back). Otherwise, in this order:

1. [Migrate the database](#one-new-column). The old release runs on it as well.
2. Look for [workers that return `nil`](#a-worker-that-stops-early-returns-an-error) when their context ends.
3. Choose a [`DrainTimeout`](#a-node-stops-within-25-seconds).
4. Adjust [your alerts and dashboards](#what-you-see-of-a-stopped-job).
5. Deploy.

The compiler names none of these places, nor these, which fewer programs have:

| You | Read |
|---|---|
| set `MaxAttempts: 1` so that a job never runs twice | [One attempt is no longer one start](#one-attempt-is-no-longer-one-start) |
| run a `Runner` without a `Node` | [A runner of your own](#a-runner-of-your-own) |
| have a `Driver` that writes `Finalize` itself | [A `Driver` of your own records an interruption](#a-driver-of-your-own-records-an-interruption) |

### One new column

Schema version 5, `0005_interrupted_attempts.sql`, adds `interrupted` to `job_stats_hourly`, with a default of zero. [Migrate
the database](INTEGRATING.md#upgrading-an-existing-database) before the deploy, as always. Until then a `Scheduler` with
`StatsRollupInterval` set refuses to start, with `ErrSchemaOutdated`, and `Stats` can't read the rollups.

Both releases can run on the migrated database during the deploy. Two things to know:

- **v0.51.1 stops as it did.** The jobs that its processes can't finish when you replace them spend an attempt one last time.
- **v0.51.1 runs a job that was handed back like any other,** and shows its run as `interrupted`. If its scheduler still
  leads, it counts such an attempt in `attempts` alone. `RebuildStats` from the new release, or `flywheel stats rebuild`,
  corrects those hours.

### A worker that stops early returns an error

A node without a `DrainTimeout` used to stop without ending its workers' contexts. Now it ends those of the jobs that don't
finish in time. A worker that then returns `nil` has succeeded, as it always had, and the rest of its work is never done.

Before:

```go
if ctx.Err() != nil {
    return flywheel.Result{}, nil
}
```

After:

<!-- snippet:stop-early -->
```go
if err := ctx.Err(); err != nil {
    return flywheel.Result{}, err // the work isn't finished
}
```

The job then starts again from the beginning, unless its worker
[keeps its place](guides/leases-and-cancellation.md#what-a-worker-should-return).

### A node stops within 25 seconds

`NodeConfig.DrainTimeout` left at zero used to wait for the running jobs, however long they took. It now means 25 seconds, so
that a node is gone before the kill that platforms commonly send after 30. The jobs have about 17 of them to finish in.

**Who should look:**

- **Your jobs run longer than that, and the process had the time to finish them.** Set `DrainTimeout` a few seconds below
  what your platform allows ([common limits](guides/workers-and-concurrency.md#a-node)). Where nothing kills the process, a
  negative value waits as zero did.
- **A worker of yours ignores its context.** `Run` now returns while it still works. Once the process has exited, its job is
  recovered as after a crash, and has spent an attempt. Have the worker check its context, or wait for it as below.
- **You have set `DrainTimeout`.** The running jobs were cancelled when it had passed. They are now interrupted earlier: a
  third of `DrainTimeout` before its end, or ten seconds if that is less. To keep the old finishing time, raise it by that
  much.
- **You call `RemoveRunner`.** The default doesn't bound it, but a positive `DrainTimeout` does, as before. If you set one
  now, a removal can return a `*DrainTimeoutError`.

Before:

```go
node, err := flywheel.NewNode(flywheel.NodeConfig{Runners: runners})
```

After, to go on waiting for every job:

<!-- snippet:wait-for-every-job -->
```go
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners:      runners,
    DrainTimeout: -1, // or 110 * time.Second, where the platform kills the process after 120
})
```

### What you see of a stopped job

- **An outcome and a reason are new.** `RunOutcome` has `interrupted`, and `EndReason` too, for a job whose last attempt an
  interruption spent. Give both a case in a `switch`.
- **What follows the children of a job that the lease sweep discarded is told `crashed`,** also when its worker returned
  late or had never started. It was told `failed` then.
- **It counts in `flywheel_jobs_finished_total{outcome="interrupted"}`.** It is no longer in `flywheel_jobs_errored_total`, nor,
  while it is free, in `flywheel_jobs_retried_total`. An alert on every outcome but `success` should leave it out.
- **The lag can jump at a deploy.** A job that was handed back keeps its due time. Until it is claimed again,
  `flywheel_queue_oldest_ready_seconds` includes the time it had run, and so does the queue wait of its next attempt. Have the
  alert wait a few minutes.
- **[The Grafana dashboard](dashboards/README.md) shows the interruptions** beside the errors and the retries. Import it again.
- **The operator API** has `interrupted` among the outcomes of its statistics, and among the reasons a job ended for. A client
  generated from its document, with a closed list of reasons, has to be generated again.

| Log line | What changed |
|---|---|
| `flywheel: job attempt interrupted by a shutdown` | New, at info, from `observers.NewSlog`. Such an attempt logged `flywheel: job attempt failed`, or `flywheel: job failed and was discarded` |
| `flywheel: node stopping` | New, at info, when a stop begins, with `in_flight` and `drain_timeout` |
| `flywheel: node interrupting the jobs still running` | New, at info: the jobs' time to finish is over. `in_flight` says how many there are |
| `flywheel: node drain timed out with jobs still in flight` | It came with every drain that ran out of time. Now it is only for what is left at the end: a worker that hasn't returned, or a database that doesn't answer |
| `flywheel: node stopped, with jobs left on their leases` | New, at info: the last line of a node after such a drain, with `in_flight`. It was `flywheel: node drained and stopped`, which now means that no job was left |
| `flywheel: node interrupted before it started; it runs nothing` | New, at info: `Interrupt` was called before `Run` |
| `jobs: dispatch failed` | Also for an attempt that couldn't be recorded as the run ended, which nothing reported |
| `flywheel serve: stopping, waiting for the running jobs; a second SIGINT or SIGTERM interrupts them` | Ended in `cancels them` |
| `flywheel serve: interrupting the running jobs` | Was `flywheel serve: cancelling the running jobs` |

### One attempt is no longer one start

A job with `MaxAttempts: 1` whose worker returned an error when it was stopped was discarded. It now goes back to the queue,
and runs again. One whose worker ignores its context, or whose process is killed, is discarded by the lease sweep, as before.
Where a job must not start twice, say so in the worker, at the place where it returns the error:

<!-- snippet:never-again -->
```go
if errors.Is(context.Cause(ctx), flywheel.ErrInterrupted) {
    return flywheel.Result{}, flywheel.Permanent(err) // discards the job
}
```

To have every interruption spend an attempt, whatever the job, set
[`MaxInterruptions`](guides/workers-and-concurrency.md#how-often-an-interruption-is-free) to a negative value.

### A runner of your own

When the context that you give `Run` or `RunUntilIdle` ends, the jobs still running are interrupted in the same way. Each used
to fail: it spent an attempt, and waited for a retry or was discarded.

- **At the deadline of that context, a worker's `ctx.Err()` is `context.Canceled`,** where it was `context.DeadlineExceeded`.
  Code of yours in a worker or a middleware that asks for it reads `context.Cause(ctx)` instead: `flywheel.ErrInterrupted`
  is the end of the run, and `context.DeadlineExceeded` still the job's own timeout. `ctx.Deadline()` hasn't changed.
- **A cause of your own is wrapped,** if you gave that context one with `context.WithCancelCause`. `errors.Is` still finds it in
  `context.Cause(ctx)`, and a comparison with `==` no longer does. So it is with the signal that `signal.NotifyContext` names.
- **The two calls can return up to two seconds after the context has ended,** when the database doesn't answer. Leave room for
  that before the kill of your platform.
- **A test that ends the context of a runner** finds its job `available` and the run `interrupted`, where it found
  `retryable`, and `error` or `timeout`.

### `serve` puts the jobs it stops back

The jobs that `flywheel serve` stops, when `runtime.drain_timeout` passes or on a second signal, used to fail. They now go
back to the queue, and their commands start again from the beginning. Their runs say `jobs: attempt interrupted by a
shutdown: …`, where they said `flywheel serve stopped before the job finished: …`. Without `runtime.drain_timeout` it still
waits without a limit.

### A `Driver` of your own records an interruption

A `Driver` that wraps a built-in one and calls its `Finalize` has nothing to do. One that writes it itself is given such an
attempt with an error that `errors.Is` matches to `flywheel.ErrInterrupted`. When the result asks for no snooze and no cancel,
record the outcome `interrupted`, make the job `available` with its `scheduled_at` as it is, clear the lease, and raise
`max_attempts` by one, as for a snooze. Bound how often you do that for one job, or one that every deploy stops never ends.

<br>

## From v0.51.0

Four changes ask something of a few programs:

- **A [continuation](guides/what-runs-next.md) whose `Args` are nested more than 900 deep is refused,** counting arrays and
  objects. An insert returns a `*ValidationError` that names `on_end`, `Register` panics for a kind's `Defaults`, and a worker's
  result that holds one discards its job. This is about data you pass on without a look at it, such as the body of a request:
  store it and pass its id, or pass it as a string. SQLite can't read args nested much deeper, and a job that had such a
  continuation stopped its whole queue, or, when it followed a batch, the lease sweep. If v0.51.0 stored one in your SQLite
  file, it still does. These statements free it, and what you named to follow is not enqueued. The job then runs. A batch ends
  once its last job has, which runs again first, or is discarded when it has no attempts left:

  ```sql
  UPDATE jobs SET on_end = NULL WHERE json_valid(on_end) = 0;
  UPDATE jobs SET on_children_end = NULL WHERE json_valid(on_children_end) = 0;
  ```

- **On PostgreSQL, the jobs of one `InsertMany` that have unique keys run in the order of their keys,** after those without one,
  where they have the same priority and due time. They ran in the order of the slice, which nothing promised. Set `Priority`,
  or `ScheduleAt`, where the order matters. A call with keys that fails part-way has written its items in that order too: read
  `BatchResult.IDs` to see which landed. In return, calls that insert the same keys at the same time
  [no longer deadlock](DATABASE.md#what-the-insert-runs), but for a few cases.
- **With `sslmode=verify-ca` and no root certificate, the PostgreSQL server's host name is checked too,** as `verify-full`
  does. That comes with pgx v5.14.1, which this module now requires, for `db.postgres` in the command's config and for every
  connection your program opens with pgx. A server that you reach under a name its certificate doesn't have is refused from now on. Name
  the root certificate, with `sslrootcert=<file>` in the DSN or in `PGSSLROOTCERT`, and `verify-ca` checks what it did before.
  If your program calls pgx itself, read [its changelog](https://github.com/jackc/pgx/blob/v5.14.1/CHANGELOG.md) as well:
  `LoadTypes`, for one, is stricter about names.
- **A panic in a worker's `Timeout`, `Classify` or `NextRetry` no longer ends the process,** nor does one in an `InsertHook` on
  a follow-up, or an error that is a nil pointer. If a process that died was how you noticed, look for the attempts that failed
  with `jobs: worker panicked`, and for two log lines at warn: `jobs: a worker's method panicked` and
  `jobs: a follow-up was enqueued without part of what was asked for`.

<br>

## From v0.50.0

**Stop every process of the old release before this upgrade,** also when you never used a barrier
([in this order](#stop-everything-then-migrate)). SQLite also runs several jobs at once now, as PostgreSQL does. Find what
you do in the table:

| You | Read |
|---|---|
| run anything on v0.50.0 or older | [Stop everything, then migrate](#stop-everything-then-migrate) |
| return a `Result.Barrier` | [Barriers are now continuations](#barriers-are-now-continuations), from its start: the compiler doesn't find two of the changes |
| pass a `[]byte` as the `Args` of a `FollowUp` or a `Barrier` | [Args given as bytes](#args-given-as-bytes): the compiler doesn't find it |
| delete, purge or prune jobs, and had barriers | [A job that something still needs stays](#a-job-that-something-still-needs-stays) |
| run `flywheel serve`, on SQLite or on PostgreSQL | [`serve` runs four jobs at once](#serve-runs-four-jobs-at-once), and [A schedule in the file waits for its last run](#a-schedule-in-the-file-waits-for-its-last-run) |
| run jobs on SQLite from Go | [Jobs on SQLite](#jobs-on-sqlite) |
| give the runtime an executor or a `Driver` of your own | [An executor or a driver of your own](#an-executor-or-a-driver-of-your-own) |
| alert on log lines | [Log lines](#log-lines) |
| import `flywheeltest` | [The test helpers](#the-test-helpers) |

### Barriers are now continuations

A worker that split its work up returned a `Barrier` to run a job after the children. That job is now a
[continuation](guides/what-runs-next.md), and any job can have some: when it succeeds, when it fails, or either way.

#### Two changes the compiler doesn't find

They are in the job that a barrier enqueued:

- **`job.ParentJobID` is nil there.** A continuation isn't a child of the job it follows. Read `job.Ended()`.
- **Nil `Args` now pass the parent's.** They used to arrive as `null`. For a worker that takes none, pass `struct{}{}`.

Before:

```go
// In the parent's worker:
return flywheel.Result{FollowUps: pages, Barrier: &flywheel.Barrier{Kind: "assemble_report"}}, nil

// In assemble_report's:
outputs, err := flywheel.ChildOutputs(ctx, db, *job.ParentJobID, flywheel.ListRunsParams{})
```

After:

<!-- snippet:on-children-end -->
```go
return flywheel.Result{
    FollowUps:     pages,
    OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report", Args: struct{}{}}},
}, nil
```

<!-- snippet:ended -->
```go
ended, _ := job.Ended()
outputs, err := flywheel.ChildOutputs(ctx, db, ended.JobID, flywheel.ListRunsParams{})
```

`EndAny` is what a barrier did: the job runs whatever became of the children. `EndSuccess` and `EndFailure` choose, and
`ended.Children` counts the children by state.

#### What each name became

The compiler finds the Go names that are gone. It doesn't look at SQL, at JSON, or at what a hook sees:

| Before | After |
|---|---|
| `Result{Barrier: &Barrier{Kind: k, Args: a}}` | `Result{OnChildrenEnd: []Continuation{{On: EndAny, Kind: k, Args: a}}}` |
| `errors.Is(err, ErrBarrierNoChildren)` | `errors.Is(err, ErrNoChildren)` |
| `errors.Is(err, ErrBarrierTooWide)` | nothing: a group may have any number of children |
| `BarrierMaxChildren` in a `DriverOpts` or a `SQLiteOpts` | nothing. `FollowUpLimit` still bounds one result |
| `InsertSourceBarrier`, or `"barrier"`, in an `InsertHook` | `InsertSourceContinuation`, or `"continuation"` |
| `InsertInfo.ParentJobID` there, and `SpawnedBy`, the child that ended last | no parent, and `SpawnedBy` is the job it follows |
| `job.Barrier`, a `*BarrierView`, of a `JobDetail` | `job.OnChildrenEnd`, a `[]ContinuationView`. It stays after the continuation was enqueued |
| `barrier` in the operator API's job and in `flywheel jobs inspect --json` | `on_children_end`, a list |
| `barrier_kind` and `barrier_spec` in SQL of your own | gone. Read `on_children_end` with `GetJob` |
| the unique key `barrier:<parent id>` in SQL of your own | the column `source_job_id`, which holds the parent's id |

#### Stop everything, then migrate

Two checks first:

- **SQLite must be 3.35.5 or later.** It was 3.35.0, whose `DROP COLUMN` could corrupt a file. The drivers this module uses
  bring a newer one. An older one is refused with `ErrSQLiteTooOld`.
- **No kind may begin with `flywheel:`,** which the runtime keeps for its own. `Register` panics for one, and an insert or a
  schedule of one is refused. Rename it on the old release, and let its last jobs finish.

Then, in this order:

1. **Stop every process of the old release:** runners, schedulers, whatever enqueues, and the `flywheel` command. Most of
   what it does still works on the new schema, and that is the danger. It ends jobs without a look at what follows them, so
   those jobs never run, and nothing reports it. An old `flywheel jobs cancel` does that too: no undo follows the job. Its
   `Migrate` also puts the two old columns back, and so do its `flywheel serve` and its `flywheel doctor`. Replace the
   command wherever it is installed, and take the old release out of everything that could start it again, such as a deploy
   that rolls back by itself.
2. **Back up the database.** There is no way back to the old release but this. On SQLite, **a copy of the file alone is no
   backup:** in WAL mode, what was written last is in a second file beside it, whose name ends in `-wal`. Write a whole one
   with `sqlite3 flywheel.db "VACUUM INTO 'before-upgrade.db'"`. Or copy both files, once every process has closed the
   database.
3. **Migrate,** with `flywheel migrate`, `flywheel.Migrate`, or your own tool and `0004_continuations.sql`, then the
   indexes. PostgreSQL reads `jobs` through a few times in one transaction, so allow for that on a large table. Some
   things of yours in the same database make it fail, and it then changes nothing. Drop them first, and create them again
   without the two old columns:
   - on PostgreSQL, a view that uses `barrier_kind` or `barrier_spec`, a `SELECT * FROM jobs` view among them, a trigger on
     either column, and a deferred constraint on `jobs`;
   - on SQLite, a view, an index or a trigger that uses either column, and any view in the file that is broken already,
     whatever it reads.
4. **Start the new release.**

**What was under way goes on.** A barrier that waits becomes an `OnChildrenEnd` with `EndAny`, and keeps the args it
was declared with, a `null` for nil ones. A continuation the old release enqueued finds the job it follows in
`job.Ended()`, whatever its state, so a worker written as above handles it too. Three things to know:

- **Some barriers are enqueued by the migration itself.** Their children have all finished and nothing was left to enqueue
  them: the parent was deleted, or two children ended without seeing each other. If you don't want that for a deleted
  parent, purge it first.
- **A continuation that was itself deleted stays a child.** The delete cleared the key it is recognized by. Restored and
  retried, it has no `job.Ended()`.
- **Of a parent that is gone, only the id is left** in `job.Ended()`.

**If the old release comes back,** nothing of the new one starts once the old one has migrated the database. A runner, a
scheduler, `flywheel serve` and `flywheel doctor` stop with `ErrSchemaOutdated`, and say that an older release has migrated
it since. Stop that release, then run `Migrate` or `flywheel migrate`, which converts what it wrote and drops the two columns
again. A program that calls `Migrate` at its own start converts it there and then, and isn't refused.
[The runbook](RUNBOOK.md#symptom-an-older-release-has-migrated-the-database-since) has the steps, and how to find the
jobs whose continuations never ran.

#### What else is different

**The calls that take a parent leave the continuation out:** `Progress`, `ListChildren`, `ChildOutputs`, `CancelByParent`,
`PauseByParent`, `ResumeByParent` and `ReplayByParent`. To cancel, pause or retry it, use its own id, or a bulk action on the
job it follows.

Before:

```go
res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{}) // also a continuation that waits
```

After:

<!-- snippet:cancel-what-follows -->
```go
res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
if err != nil {
    return err
}
_, err = flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{
    Action: flywheel.BulkCancel, Query: flywheel.JobQuery{SourceJobID: parentID},
})
```

The rest asks nothing of most programs:

- **A bulk cancel by a query leaves a waiting continuation alone,** and counts it as `continuation`
  ([why, and how to cancel one](guides/job-controls.md#a-bulk-cancel-and-the-undos)).
- **`JobTree` lists a continuation in a node's `Continuations`,** `continuations` in JSON, where it was among the `Children`.
  `ChildCount` leaves it out.
- **A continuation is enqueued once for each time the children end,** not once for each parent. Replay a failed child, and
  it runs again when that one has ended.
- **It takes its request id and its trace from the job it follows,** also when a sweep or a control ends the last child.
- **A deleted parent's continuation doesn't wait for `RestoreJob`.** It is enqueued when the children have ended.
- **A finished parent's `updated_at` moves** when a child ends, if something follows the children.
- **`DriverOpts.FollowUpChunkSize` stops at 3,276** on PostgreSQL and at 1,638 on SQLite, where it was 3,640 and 1,820. A
  larger value reads as that maximum.

### Args given as bytes

A `[]byte` in the `Args` of a `FollowUp` or a `Continuation` is now taken as JSON that is encoded already, as `Enqueue` and
`BatchItem.Args` have always taken it. It was stored as a string of base64. An empty one is `{}`, and one that isn't valid
JSON discards the job that returns it. If a worker of yours reads such a string, encode it yourself:

Before:

```go
flywheel.FollowUp{Kind: "store_blob", Args: blob} // blob is a []byte
```

After:

```go
flywheel.FollowUp{Kind: "store_blob", Args: base64.StdEncoding.EncodeToString(blob)} // the same string
```

A `[]byte` in a field of your args is still base64, as before.

### A job that something still needs stays

`DeleteJob` and `PurgeJob` now refuse a finished job with `ErrStillNeeded` while a continuation needs it, and a bulk delete
skips it as `still_needed`. They used to delete the parent of a waiting barrier, and children that the barrier's job was
about to read. Retention kept that parent, and deleted the children.

You need to do something in two cases:

- **You purge the parent of a barrier to stop the job that follows.** Cancel the children that are left, then that job, as
  above, and purge then.
- **Your code treats every error of a delete alike.** `ErrStillNeeded` is not a failure: the same call works once what
  follows has finished. In the operator API it is a 409, `job_still_needed`.

Before:

```go
if err := flywheel.DeleteJob(ctx, db, id); err != nil {
    return err
}
```

After:

<!-- snippet:still-needed -->
```go
err := flywheel.DeleteJob(ctx, db, id)
if errors.Is(err, flywheel.ErrStillNeeded) {
    return nil // something that follows it has not finished: delete it later
}
return err
```

Retention passes such jobs over too, so a batch that is held up by a paused job now keeps all of its rows
([What is kept](guides/what-runs-next.md#what-is-kept)).

### `serve` runs four jobs at once

Without `runtime.concurrency`, `flywheel serve` ran one job at a time. It now runs four, and on PostgreSQL four for each
queue. So two commands that never met before can run side by side, such as two scripts that write the same file. To run one
after another, as before:

```yaml
runtime:
  concurrency: 1
```

On PostgreSQL `serve` also opens more connections: with the two default queues it makes room for 11, where it needed 5.
Check that against the server's `max_connections` ([The PostgreSQL pool](../cmd/flywheel/README.md#the-postgresql-pool)).

On SQLite the config may now ask for any number. More than 1 was refused.

### A schedule in the file waits for its last run

An entry of `schedules:` without an `overlap` was stored with `allow`. It is now stored with `skip`, unless it asks for
every missed run, with `catch_up: missed` or a `max_catch_up` above 1. With `skip`:

- **A run that comes due while the last one has not finished is left out.** A job that waits for its next retry has not
  finished either, so one that keeps failing holds its schedule until its attempts are spent, about 20 minutes at the
  defaults.
- **After downtime the schedule does one run.** It did up to ten.
- **`flywheel schedule trigger` is refused meanwhile,** and names the job in the way. If that one waits for a retry,
  `flywheel jobs retry <id>` runs it at once.

If each run is work of its own, keep the old policy on that entry:

```diff
 schedules:
   - slug: hourly-import
     every: 1h
+    overlap: allow
     worker: shell
     shell:
       script: /usr/local/bin/import.sh
```

**Before you upgrade, let the scheduled jobs that are waiting finish, or cancel them.** `flywheel jobs ls` lists them. A
job that the old release enqueued doesn't hold its schedule, so several queued runs of one schedule could start side by
side, and the next run beside them. If you can't wait, start the new release with `concurrency: 1` until they are done.

**The new `serve` changes the stored schedules at its first start.** Until then `flywheel doctor` shows them as
`differs (policy)`, also when you never set a policy. An old `serve` that starts later puts `allow` back.

`flywheel schedule add`, and `PeriodicSpec.Overlap` in Go, still default to `allow`.

### Jobs on SQLite

#### `ErrSQLiteConcurrency` is gone

`NewRunner` accepts any `Concurrency` on SQLite. Zero is still 1. Delete the branch that handled the error.

Before:

```go
runner, err := flywheel.NewRunner(cfg)
if errors.Is(err, flywheel.ErrSQLiteConcurrency) {
    cfg.Concurrency = 1
    runner, err = flywheel.NewRunner(cfg)
}
```

After:

<!-- snippet:sqlite-concurrency -->
```go
runner, err := flywheel.NewRunner(cfg) // cfg.Concurrency jobs at once, on SQLite too
```

If your program went through that branch, its workers now run beside each other, so what they share must be safe for that.
[Choosing the number of slots](guides/workers-and-concurrency.md#choosing-the-number-of-slots) says how many to ask for.

#### A database in memory needs a pool of one connection

`NewSQLiteDriver` returns `ErrSQLitePragma` for a database in memory whose pool may open a second connection, and so do
`NewRunner`, `NewScheduler` and `Sweep` when they build the driver themselves.

Before:

```go
sqlDB, err := sql.Open("sqlite", ":memory:")
if err != nil {
    return nil, err
}
return flywheel.WrapSQL(sqlDB), nil
```

After:

<!-- snippet:in-memory -->
```go
sqlDB, err := sql.Open("sqlite", ":memory:")
if err != nil {
    return nil, err
}
sqlDB.SetMaxOpenConns(1) // each connection to :memory: is a database of its own
return flywheel.WrapSQL(sqlDB), nil
```

The check took a file opened with `journal_mode(MEMORY)` for a database in memory, and let it through. It now refuses it,
as it does any file that is not in WAL: put `_pragma=journal_mode(WAL)` in the DSN.

#### Send every write on the transaction that is open

The writes that a process sends through `WrapSQL` now take turns, and a transaction has its turn until it ends. A write
that waits five seconds for one fails with `database is locked (5) (SQLITE_BUSY): waited 5s for another write transaction
of this process to end`. Often it waits for its own caller:

| A write sent, while your transaction is open, | used to |
|---|---|
| on the pool, with `SetMaxOpenConns(1)` | hang for ever |
| on the executor over a `*sql.Conn` that began the transaction | become part of the transaction |

Before:

```go
tx, err := db.(flywheel.Beginner).Begin(ctx) // db is flywheel.WrapSQL(sqlDB)
if err != nil {
    return err
}
// ... your own writes on tx ...
if _, err := flywheel.Insert(ctx, client, SendEmail{To: to}, flywheel.InsertOpts{}); err != nil { // on db
    return err
}
```

After:

<!-- snippet:insert-on-tx -->
```go
if _, err := flywheel.Insert(ctx, client, SendEmail{To: to}, flywheel.InsertOpts{Exec: tx}); err != nil {
    return err
}
```

Two more things about a transaction from the executor's `Begin`:

- **It takes the write lock at once, whatever the DSN says,** also when it only reads, and holds up every job on the file
  until it ends. To read for longer, use `sqlDB.BeginTx` with `&sql.TxOptions{ReadOnly: true}`, and with
  `github.com/mattn/go-sqlite3` a DSN without `_txlock=immediate`.
- **`Commit` rolls back, and returns an error,** when its own context has ended, or when a statement before it was
  interrupted. Roll back after any error, as before.

[Writers on SQLite](DATABASE.md#writers-on-sqlite) has all the rules.

#### Drop `SetMaxOpenConns(1)` for a file

The guides asked for a pool of one connection. For a database in a file, take that line out:

```diff
 sqlDB, err := sql.Open("sqlite", "file:app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate")
 if err != nil {
     return err
 }
-sqlDB.SetMaxOpenConns(1)
 db := flywheel.WrapSQL(sqlDB)
```

With one connection, a write beside a slow read used to wait for as long as the read took. It now fails after five
seconds, with `database is locked (5) (SQLITE_BUSY): waited 5s for a free connection of the pool`. The runner tries the
result of a finished job again for about a lease, 30 seconds by default. A longer read than that costs the job its result,
and it runs again.

You can drop `_txlock=immediate` too, since the runtime no longer needs it. Keep it if a transaction of yours, or of your
ORM, begins with `BeginTx` and reads before it writes.

When you raise `Concurrency`, send your workers' writes through `db` too, with its `Exec` or its `Begin`. A write on
`sqlDB` takes no turn, and slows all the others down.

### An executor or a driver of your own

#### On SQLite, `Begin` takes the write lock

The runtime's transactions read before they write. In one that didn't take the write lock as it began, the first write
can fail at once with `database is locked (517)`, and a finished job then runs again. `WrapSQL` sees to that over a
`*sql.DB` and a `*sql.Conn`. An executor with a `Begin` of its own must do it too, and nothing checks it at run time.

Before:

```go
func (p *myPool) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
    tx, err := p.sqlDB.BeginTx(ctx, nil) // takes the lock only with _txlock=immediate in the DSN
    if err != nil {
        return nil, err
    }
    return &myTx{tx}, nil
}
```

After, over a `*sql.DB`:

<!-- snippet:adapter-begin -->
```go
func (p *myPool) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
    return flywheel.WrapSQL(p.sqlDB).(flywheel.Beginner).Begin(ctx)
}
```

If your transactions have a type of their own, put it around the one this returns. Or keep the first form, with
`_txlock=immediate` in the DSN. A value of any other type with a `BeginTx`, given to `WrapSQL`, needs that DSN too. Without
`database/sql`, begin with `BEGIN IMMEDIATE`. Then run the conformance suite, [`executortest`](../flywheeltest/executortest),
on a pool that can open a second connection: its case `begin takes the write lock` checks this.

#### The runner may call a `Driver` twice

- **After a busy error or a lost conflict,** the runner calls `InsertRunStub` or `Finalize` again for the same attempt. That
  is an error whose `Code()` method returns `SQLITE_BUSY`, or whose `SQLState()` returns `40P01` or `40001`. Your `Driver`, a
  wrapper included, may return such an error only when nothing was written.
- **`InsertRunStub` returns an error wrapping `ErrClaimLost` for any claim that is gone,** on both databases: the job was
  cancelled, reclaimed or claimed again, where it was only a purged one. The runner then doesn't start the worker. A
  `Driver` that writes the run itself should refuse the same.

#### A `Driver` of your own enqueues what follows

`Finalize` and `Sweep` of the built-in drivers enqueue [what follows the end of a job](guides/what-runs-next.md), in the
transaction that ends it. A `Driver` that wraps one of them and calls it has that for nothing. One that writes the end of a job
itself has to do the same: nothing else enqueues those jobs, and nothing reports that they never ran.

### Log lines

| Line | What changed |
|---|---|
| `jobs: claim lost before the job started; not running it` | Replaces `jobs: claimed job is gone; not running it`, and also covers a job that was cancelled or reclaimed |
| `jobs: database is busy; trying the write again` | New, on SQLite: a job's start or its result waits for a file that something else holds. A finished job used to run again then ([`database is locked`](RUNBOOK.md#symptom-database-is-locked)) |
| `jobs: write lost to another transaction; trying it again` | New, on PostgreSQL: the same after a deadlock or a serialization failure. A finished job used to run again then too |
| `jobs: a continuation was enqueued without part of what was asked for` | New: an `InsertHook` or a kind's `Defaults` failed while a job ended. A hook that failed used to undo the end of the job |
| `jobs: a continuation was left out, since its kind is already in the chain that led to it` | New: kinds whose `Defaults` [name each other](guides/what-runs-next.md#a-kinds-own-list) |

### The test helpers

Only the tests that import `flywheeltest` change. The compiler finds each place in the table, but a file with a build tag
only when you build with that tag: `go vet -tags=<tag> ./...`. It does not find a test that
[wrote beside an open transaction, or a row that breaks a foreign key](#a-tests-sqlite-database-is-a-file).

| Before | After |
|---|---|
| `NewWALFileDB(t)` | `NewDB(t)`: the same file, which now [enforces foreign keys](#a-tests-sqlite-database-is-a-file) |
| `JobState(t, db, id)` | `StateOf(t, db, id)`, and compare it [with a constant](#a-job-state-has-its-type) |
| `WaitForJobState(t, db, id, string(flywheel.StateSucceeded), timeout)` | Without the `string(…)` |
| `InstallPeriodic(…)`, to test that a schedule fires | Declare it in the `SchedulerConfig` you give `flywheeltest.New`, and [`Advance`](guides/testing.md#a-schedule) to its time |
| `InstallPeriodic(…)`, for a scheduler the test runs itself | `flywheel.UpsertPeriodic`, and `flywheel.TriggerPeriodic(ctx, client, slug)` for a job at once, where `client` is a `*flywheel.Client` |
| `WithSearchPath`, for a second connection to the schema of `NewPostgresIsolatedDB` | `NewPostgresIsolatedDSN(t)`, and open it as often as you need |
| `WithSearchPath`, for a schema you create | Add `search_path=<schema>` to the query of the database's URL |
| `FreeAddr(t)` | `nettest.FreeAddr(t)`, from `github.com/mrz1836/go-foundation/testutil/nettest` |
| `RecordingHandler` | `logtest.RecordingHandler`, from `github.com/mrz1836/go-foundation/testutil/logtest` |
| `PGSchemaSeq` | A counter of your own |

#### A job state has its type

`StateOf` returns a `flywheel.JobState`, where `JobState` returned a `string`, and `WaitForJobState` takes one. testify
tells the two types apart, so a state never equals the string `"succeeded"`, and an `assert.NotEqual` with a string always
passes. At each place the compiler names, compare with the constant:

<!-- snippet:job-state -->
```go
flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, 10*time.Second)
assert.Equal(t, flywheel.StateSucceeded, flywheeltest.StateOf(t, db, id))
```

#### A test's SQLite database is a file

`NewDB`, `NewSQLDB` and `NewBareSQLite` open a file in the test's temp directory, in WAL mode. They used to open a
database in memory. The calls stay the same, and three things differ:

- **One write transaction at a time.** A transaction takes the write lock when it begins, even if it never writes, as a
  runner's claim needs. While one is open, a second one, or a write on the pool, waits five seconds and fails with
  `database is locked (5) (SQLITE_BUSY)`. In memory, both could go through. Pass the open transaction to the code under
  test (`InsertOpts.Exec`), or commit it first. If the open one only reads, begin it on the `*sql.DB` of `NewSQLDB` with
  `&sql.TxOptions{ReadOnly: true}`, which leaves the write lock free.
- **A read on the pool returns while a transaction is open,** and sees only what is committed. It used to wait for the
  transaction.
- **Foreign keys are enforced.** No helper did that before, `NewWALFileDB` included. A test that puts a row in a table of
  your own must now satisfy the keys that table declares.

#### The PostgreSQL helpers need no build tag

`NewPostgresIsolatedDB`, `NewPostgresIsolatedDSN` and `RequirePostgresDSN` were built only with `-tags=integration`. Your
files that call them can keep a tag of their own. If they have `//go:build integration` only for these helpers, remove
that line from each file in the same change that drops `-tags=integration` from your test command: with the line and
without the flag, the tests are not compiled, and the run passes without them.

The helpers take a `testing.TB`, so a benchmark can call them, and they still skip the test when
`FLYWHEEL_TEST_DATABASE_URL` is not set.

<br>

## From v0.49.0

### A secret written in a schedule is refused

The job database stores a schedule's fields, once with the schedule and again with each of its jobs. A password or a
token in one of them was stored too, for anyone who can read a job or a backup. `flywheel.yaml` now has a `secrets:` key,
and `serve` and `doctor` refuse a schedule with a secret in plain text: an `Authorization` or `Cookie` header, a variable
such as `DB_PASSWORD`, or a password in the `url`. [The full list](guides/local-daemon.md#what-is-refused) is in the guide.
Move the text to `secrets:`, and name it where it was:

```diff
+secrets:
+  reports_token: {file: /etc/flywheel/reports_token}
+
 schedules:
   - slug: push-report
     every: 24h
     worker: http
     http:
       method: POST
       url: https://reports.example.com/push
-      headers: {Authorization: "Bearer THE-TOKEN"}
+      headers: {Authorization: "Bearer ${secret:reports_token}"}
```

`{value: "THE-TOKEN"}` works as well, and is enough when the name only looks like a secret's.

**To move a secret:**

1. **Check the file** with the new binary's `flywheel doctor`. It names one schedule and field at a time. Once nothing is
   refused, it notes the places that only seem to hold a secret.
2. **Stop every older `serve` that runs jobs** before a scheduler starts with a file that uses `secrets:`. An older one
   sends the text `${secret:reports_token}` as it is, and the job fails.
3. **Start the new `serve`.** Until a start or a reload with the new file, the database holds the old text. `doctor` doesn't
   say so: it compares no args, and calls the schedule `in sync`.
4. **Change the secret itself,** at the service that gave it to you. The old one is still in the jobs that ran, in the
   schedules that are switched off, and in your backups. `flywheel schedule rm <slug>` removes such a schedule. A job that
   was enqueued before the move and has not finished still sends the old secret: let it finish first, or cancel it.

**`${secret:` means a reference** in the `env`, `stdin`, `url`, `headers` and `body` of every job the daemon runs, and not
only of a schedule. Write `$${secret:` for the text itself.

Go code is not affected: the ready-made workers leave the text alone until you set
[their new `Secrets` field](guides/workers-and-concurrency.md#ready-made-workers).

### SIGHUP reloads `serve`

A SIGHUP used to end `flywheel serve` at once: it did not wait for the running jobs, and left their commands behind. Now
it makes `serve` read its config file again and [apply it](guides/local-daemon.md#reloading). A `serve` that was started
from a terminal still ends when the terminal closes, but drains first, as on SIGTERM.

**Who should look:** anyone whose scripts stop the daemon with SIGHUP. Send SIGTERM.

### Cron schedules when the clocks change

In a zone with daylight saving, a cron used to lose the times the clocks skipped, and to run twice at those they
repeated. Now:

- **A time the clocks skip runs at the first moment after the gap.** `CRON_TZ=America/New_York 0 2 * * *` runs at 03:00
  that night.
- **A time they repeat runs the first time only.**
- **A cron that runs in every hour of the day still runs at every real hour,** such as `0 * * * *` or `*/15 * * * *`,
  and an `Every` keeps its interval.

**Who should look:** anyone with a schedule limited to some hours that must run through a repeated hour.
`*/5 0-6 * * *` now pauses for that hour. Use every hour of the day (`*/5 * * * *`), an interval
(`Every: 5 * time.Minute`), or [the hours converted to UTC](guides/periodic-jobs.md#time-zones-and-clock-changes) instead.

**The first run after the upgrade** is the one the old release had already stored, so near a clock change it can still
be lost or run twice. Upgrade at least a day away from one: a week for a weekly schedule, a month for a monthly one.
If you can't, look at each schedule's next run in `flywheel schedule ls`, which prints it in your shell's zone. One that
passes over the skipped time is lost: run it that night with `flywheel schedule trigger <slug>`. One that repeats a time
already run would run again: pause the schedule until that time has passed, then resume it.

Your code, config and database stay as they are.
[Time zones and clock changes](guides/periodic-jobs.md#time-zones-and-clock-changes) has the rules and their limits.

### An `@every` cron keeps its times when resumed

The scheduler counts the runs of a cron such as `@every 90m` from its next run, as it does for an `Every`. A resume, a
skip and `NextPeriodicFires` counted from now instead once that run had passed. They now keep the schedule on its times
too. There is nothing to do, and an `Every` runs as before.

<br>

## From v0.47.0 or earlier

What the release after v0.47.0 asks of a program, a config and a database that ran on v0.47.0 or earlier.
The compiler finds every Go change; the others are listed because it can't.

### Before you deploy

1. **Check the last release that migrated the database.** One that v0.43 or an older release migrated last goes
   through v0.47.0 first ([below](#a-database-without-a-recorded-version)).
2. **On SQLite, stop every older process** ([below](#sqlite-times-are-in-utc)).
3. **Check the config file** with the new binary's `flywheel doctor`, which refuses what `serve` would
   ([below](#the-config-is-read-strictly)). It also migrates a database that is behind.
4. Then migrate and deploy as for any release
   ([Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database)).

### Go API

#### `Migrate` takes a context

Before:

```go
if err := flywheel.Migrate(db); err != nil {
    return err
}
err := flywheel.MigrateWithOptions(db, flywheel.MigrateOpts{Concurrently: true})
```

After:

<!-- snippet:migrate -->
```go
if err := flywheel.Migrate(ctx, db); err != nil {
    return err
}
err := flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{Concurrently: true})
```

Pass the context your program's signals cancel: a `Migrate` that waits for another migrator, or for a table,
then ends on SIGTERM, and the next one carries on. Only a unique index's concurrent build, once started, is left
to finish, which can wait for a transaction another session holds open
([what cancelling it does](DATABASE.md#the-schema-in-sql-files)). In a test, `t.Context()` works, except in a
`t.Cleanup`, where it is already cancelled.

A cancelled `Migrate` returns the context's error. If your program treats any startup error as a failure, check for
`context.Canceled` first, or a normal stop during startup is reported as one. To keep the earlier behavior, where a
stop waits for the migration, pass `context.WithoutCancel(ctx)`.

#### `NewSQLiteDriver` returns an error

Before:

```go
driver := flywheel.NewSQLiteDriver(db)
```

After:

<!-- snippet:sqlite-driver -->
```go
driver, err := flywheel.NewSQLiteDriver(db)
if err != nil {
    return err
}
```

It used to log a connection the claim can't safely run on, and continue. It now returns `ErrSQLitePragma`, so **a
plain file path, such as `sql.Open("sqlite", "app.db")`, now fails**: it has no WAL. Open the file with the
parameters your SQLite driver reads:

| Driver | DSN |
|---|---|
| `github.com/glebarez/go-sqlite`, `modernc.org/sqlite` | `file:app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate` |
| `github.com/mattn/go-sqlite3` | `file:app.db?_journal_mode=WAL&_busy_timeout=5000&_txlock=immediate` |

[The SQLite checklist](RUNBOOK.md#embedder-sqlite-checklist) has the rest of them. An in-memory database needs no
WAL, but [a pool of one connection](#a-database-in-memory-needs-a-pool-of-one-connection). `NewSQLiteDriver` also
refuses a nil executor, and one on a transaction, with a `*ValidationError` naming `DB`: build it on the pool. So is a
PostgreSQL executor: choose the driver by dialect before you build one.

`Sweep`, and `NewScheduler` with no `Driver`, build the driver themselves and return the same errors. If you set up
the connection by other means, `SQLiteOpts.SkipPragmaCheck` in `NewSQLiteDriverWithOptions` skips the check; pass
that driver to them too, in `SweepOpts.Driver` and `SchedulerConfig.Driver`.

#### `NewScheduler` takes a `SchedulerConfig`

Before:

```go
scheduler, err := flywheel.NewScheduler(db, client)
scheduler, err = flywheel.NewSchedulerWithConfig(flywheel.SchedulerConfig{DB: db, Client: client, Driver: driver})
```

After:

<!-- snippet:scheduler -->
```go
scheduler, err := flywheel.NewScheduler(flywheel.SchedulerConfig{DB: db, Client: client, Driver: driver})
```

`NewSchedulerWithConfig` is gone: rename the call. A nil `Driver`, there and in `NodeConfig.Scheduler`, now
selects the default one for the database. In v0.48.0 a `RunnerConfig` still needs its `Driver`; in later releases
a nil one selects the default there too.

#### `Driver` has no `InsertChild`

Before:

```go
err := driver.InsertChild(ctx, tx, flywheel.FollowUp{Kind: "thumbnail", Args: args, Parent: true}, parentID)
```

After, return the child from the parent's worker:

<!-- snippet:follow-up -->
```go
return flywheel.Result{FollowUps: []flywheel.FollowUp{
    {Kind: "thumbnail", Args: args, Parent: true}, // Args is any value: the runtime encodes it
}}, nil
```

or insert it yourself, on your transaction:

<!-- snippet:insert-child -->
```go
payload, err := json.Marshal(args) // Enqueue takes JSON bytes
if err != nil {
    return "", err
}
id, err := flywheel.Enqueue(ctx, client, "thumbnail", payload, flywheel.InsertOpts{Exec: tx, Parent: &parentID})
```

A `Driver` of your own can drop the method.

#### Deleting a job can be undone

`DeleteJob` and a bulk delete used to remove a job's rows at once. They now mark the job deleted: it leaves every
list and control, and `RestoreJob` brings it back, without its unique keys. The rows, args and output included, stay
in the table until retention or a purge removes them.

If you delete jobs to erase data, call `PurgeJob` instead.

Before:

```go
err := flywheel.DeleteJob(ctx, db, jobID)
```

After:

<!-- snippet:purge-job -->
```go
err := flywheel.PurgeJob(ctx, db, jobID)
```

A purge is recorded as `purged` in the job's history, where a delete is `deleted`. There is no bulk purge: call
`PurgeJob` for each job.

If you delete jobs to free space, turn retention on: without it, deleted jobs are never removed. It counts from when
the job finished, not from when it was deleted.

If you read the tables with SQL of your own, add `deleted_at IS NULL` to queries on `jobs`, and join `job_runs` to
`jobs` to leave out the runs of deleted ones. A foreign key's `ON DELETE` action now runs at the purge.

In the operator API, restoring, purging and listing deleted jobs each have an authorization action of their own, so
an `Authorize` that allows only actions it knows refuses them until you add them.

#### A result that can't be stored discards its job

When a worker returned a result the runtime refuses (too many follow-ups, a barrier that is too wide or has no
children, or an output that can't be encoded), its job was left to the lease sweep and run again. It is now
discarded on that attempt, with the reason on its run.

#### Batch sizes stop at 5,000

A larger `BatchSize` on a retention, replay or parent-scoped call, `SchedulerConfig.RetentionBatchSize`, or
`DriverOpts.SweepBatchSize` now reads as 5,000. A larger one could bind more values than the database accepts,
which failed the pass.

#### Retention keeps a parent whose barrier waits

Retention used to delete a finished parent by its age even while its children ran, and the barrier's continuation was
then never enqueued. It now keeps the parent until its last child finishes. A child left paused, or never run, keeps
its parent too: finish or cancel the child.

#### An empty bulk preview pins an apply that does nothing

A dry run that runs to its end and matches nothing now returns the nil UUID
(`00000000-0000-0000-0000-000000000000`) as `ResumeAfter`, where it was empty, or the spec's `After` when one was set. As `MaxID` the nil UUID selects no job. Code that tests
`ResumeAfter == ""` for an empty preview should test `Matched == 0`. An interrupted dry run returns the spec's
`After`, or empty: don't pin an apply to it.

#### Wrapping a `Driver`

Give a `Driver` that wraps a built-in one an `Unwrap() flywheel.Driver` method. Through it, `CompleteTx` finds the
built-in driver's limits, and `NewRunner` one that was built on a transaction. A wrapper hid both.

### Database

#### A database without a recorded version

`Migrate` returns `ErrSchemaUnversioned`, and changes nothing, for a database that has the runtime's tables but no
version in `job_schema_migrations`. If v0.43 or an older release migrated it last, open it once with v0.47.0,
which records the version:

```bash
go run github.com/mrz1836/go-flywheel/cmd/flywheel@v0.47.0 migrate --config flywheel.yaml
```

A database that v0.44.0 or a later release migrated needs nothing. If your own migration tool owns the schema,
don't call `Migrate`. [A database without a version table](DATABASE.md#a-database-without-a-version-table) covers
both.

#### SQLite times are in UTC

Every time is now stored in UTC on SQLite; earlier releases stored most of them in the machine's zone. The first
`Migrate`, `Runner`, `Scheduler` or prune rewrites the stored ones. **Stop every process of the older release
first:** one that keeps running misreads the rewritten times, and can run a job early or reclaim a job that is
still running. Going back to the older release has the same problem, so keep a copy of the file.
[Time](DATABASE.md#time) has the details. PostgreSQL is not affected.

Times read from SQLite now come back in UTC. If you print them, convert them first, with `.Local()` for example. If
your own SQL compares a stored time with one you bind, bind it in UTC.

### CLI and workers

#### The config is read strictly

`flywheel` now refuses a config with a key it doesn't know, at any level, instead of ignoring it. A top-level key
that starts with `x-`, for YAML anchors, is allowed. It also refuses a `--config` path that doesn't exist, a
negative `runtime.retention`, and an age that is not positive in `prune --older-than` and the retention rules.

In a schedule, it refuses more than one source (`shell.script` with `shell.inline`, or two of `python.script`,
`python.module` and `python.inline`), and a negative `every`, which it ignored beside a `cron`.

#### A cron that never matches is refused

A cron that matches no time within five years, such as 30 February, is an error where the schedule is declared:
`UpsertPeriodic`, `SchedulerConfig.Periodics`, and the config's `schedules`. It used to be stored, and could hang the
scheduler.

#### `runtime.default_timeout`

A new key that bounds every attempt of a job with no timeout of its own. Unset, commands still run as long as they
need. A schedule whose `timeout_seconds` is longer than it is refused.

```yaml
runtime:
  default_timeout: 1h
```

#### `HTTPWorker` gives up after five minutes

An `http` request had no limit of its own. It now ends after five minutes when neither its `timeout_seconds`, the
job's `InsertOpts.Timeout` nor the runner's `DefaultTimeout` sets one. For a slower endpoint, set one of them.

#### Commands that can't run, and what a failed one leaves

- A command given as a path that is missing or not executable is discarded at once, not retried until its attempts
  run out. So is a job whose args no worker can run, such as a `shell` job with both a script and inline code.
- On macOS and Linux, a command that times out, is cancelled or exits non-zero takes its background processes with
  it. One that exits 0 still leaves them running. A command that must outlive its job starts a session of its own
  ([Replacing cron](../cmd/flywheel/README.md#replacing-cron)).

#### A second signal stops `serve`

The first SIGINT or SIGTERM still waits for running jobs. A second one now stops them, and [they go back to the
queue](#serve-puts-the-jobs-it-stops-back). `runtime.drain_timeout`, or `serve --drain-timeout`, does the same after a
limit; unset, the wait has none.
