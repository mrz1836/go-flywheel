<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# The scheduler and retention

What the scheduler does in the background, how several schedulers elect one leader, how its work is bounded, how
to turn on retention and choose its windows, and the queue-health line it can log.

<br>

## Contents

- [Maintenance activities](#maintenance-activities)
- [One leader, however many schedulers](#one-leader-however-many-schedulers)
- [Everything is bounded](#everything-is-bounded)
- [Retention](#retention)
- [The queue-health heartbeat](#the-queue-health-heartbeat)

<br>

## Maintenance activities

The `Scheduler` runs up to nine maintenance activities, each on its own goroutine and its own
cadence. Three always run, the expiry pass and the reconcile run unless you turn them off, and the rest run when you turn them
on:

| Activity | Cadence | Turned on by |
|---|---|---|
| The [periodic](periodic-jobs.md) tick | `TickInterval` (1 s) | always |
| The pass that lets [held jobs](job-controls.md#paused-or-held) in when they are due and their limit has room | `TickInterval` (1 s) | always |
| The lease sweep, and then a look at the keys of limits for jobs that were left behind | `SweepInterval` (30 s) | always |
| The expiry pass, which ends [jobs that expired](expiring-jobs.md#how-an-expired-job-ends) | `ExpiryInterval` (5 s) | always, unless `ExpiryInterval` is negative |
| The [retention](#retention) prune | `RetentionInterval` (1 h) | `RetentionMaxAge` or `AuditRetention` |
| The [queue-health heartbeat](#the-queue-health-heartbeat) | `HealthSampleInterval` | `HealthSampleInterval` |
| The hourly [stats rollup](observability.md#stats-by-queue-queue-history-and-error-groups) | `StatsRollupInterval` | `StatsRollupInterval` |
| The queue-depth sampler | `QueueSampleInterval` | `QueueSampleInterval` |
| The reconcile that keeps [declared periodics](periodic-jobs.md#declared-periodics) present | `ReconcileInterval` (1 min) | always, unless `ReconcileInterval` is negative |

A slow retention prune does not delay the lease sweep, which is the only path by which work lost to a crashed process
comes back. An activity never overlaps itself: the next pass starts only once the last has ended. One that takes
longer than its interval is logged at warn, as `jobs: maintenance pass took longer than its interval`, with the time
it took. One is a slow pass; one after another means the interval is too short for your deployment. Each activity's
first pass runs one interval after the scheduler starts, so a scheduler that restarts more often than that never runs
it.

The expiry pass costs a database without such jobs next to nothing: one read of an index that holds only the waiting jobs
with an expiry. So does the pass over the held jobs where there are none. No `Driver` sees either.

<!-- snippet:node-scheduler -->
```go
driver := flywheel.NewPostgresDriver(db)

node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners: []flywheel.RunnerConfig{{DB: db, Driver: driver, Registry: reg, Queues: queues}},
    Scheduler: &flywheel.SchedulerConfig{
        DB:     db,
        Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg}),
        Driver: driver, // the runner's driver, not a second one
    },
})
```

Left nil, `Driver` is a default one for the database's dialect, in a `RunnerConfig` and in a `SchedulerConfig`
alike. When yours has options or a wrapper, pass the **same instance** to both. The lease sweep is a database
operation like any other: if you wrap your driver for metrics or tracing, the wrapper only sees the sweep when it
is the wrapper you passed here. Give a wrapper an `Unwrap() flywheel.Driver`
method that returns the driver inside it. Without one, the runtime can't see that driver: `CompleteTx` applies the default
`DriverOpts` limits instead of yours, and a PostgreSQL driver built on a transaction, which could never commit a claim, isn't
refused.

The runner can call `InsertRunStub` or `Finalize` more than once for an attempt: on SQLite when the file was busy, and on
PostgreSQL when the write lost to another transaction. So a wrapper may return an error whose `Code()` says `SQLITE_BUSY`,
or whose `SQLState()` says `40P01` or `40001`, only when nothing was written.

On SQLite, a scheduler first rewrites in UTC any time an earlier release stored in another zone, and starts no
activity until that has succeeded ([Time](../DATABASE.md#time)).

<br>

## One leader, however many schedulers

```mermaid
sequenceDiagram
    participant A as Scheduler A
    participant DB as Database
    participant B as Scheduler B
    A->>DB: take the lease
    Note over A: leads, and does the maintenance
    B->>DB: take the lease?
    DB-->>B: held by A, so stand by
    loop while A lives
        A->>DB: renew the lease
    end
    Note over A: the process dies
    Note over DB: the lease expires
    B->>DB: take the lease
    Note over B: leads
```

Run a scheduler on every node if you like: two replicas, a rolling deploy's overlap, or a fleet whose
floor is two. Schedulers on one database elect a leader through a lease in `job_leaders`, timed by the
database's clock, and only the leader runs these activities; the others stand by. Every scheduler still applies
its declared periodics when it starts. A killed leader is
replaced within about a lease and a poll (20 s by default), a paused one stands down at its own deadline
before another could take over, and one that stops cleanly gives the lease up at once, for a standby to take at
its next poll. Every transaction a leader's
pass begins first checks the lease's fence, so a deposed leader cannot finish a pass after a takeover.

<!-- snippet:leader -->
```go
cfg := flywheel.SchedulerConfig{
    DB: db, Client: client, Driver: driver,
    LeaderLease:         15 * time.Second, // the defaults
    LeaderRenewInterval: 5 * time.Second,
    LeaderPollInterval:  5 * time.Second,
}
view, err := flywheel.SchedulerLeader(ctx, db) // who leads, under which fence, until when
```

`LeaderLease` must be more than twice `LeaderRenewInterval`, or `NewScheduler` refuses the config.
`SchedulerLeader` returns `ErrNoLeader` on a database no scheduler has led.

`Tick`, `Sweep`, `ExpireJobs`, `PruneRetention`, `RollupStats`, `ReconcilePeriodics`, `ReplacePeriodics` and `SampleHealth`
still act when you call them yourself, leader or not. To sweep without a scheduler at hand, from a maintenance command say,
call `flywheel.Sweep(ctx, db)`, or `SweepWithOptions` with the driver, client and observer your runners and scheduler use. To
end the jobs that expired, call [`flywheel.ExpireJobs`](expiring-jobs.md#without-a-scheduler).

**One scheduler by construction?** `Election: flywheel.ElectionSole` suits a supervised process with a
database of its own: on start it takes the lease even from a live holder, so a restart after a crash leads
at once instead of waiting out the lease its dead predecessor left. Every pass is still fenced, so a
predecessor that turns out to be alive is deposed, not doubled. Don't use it for replicas: each start
would depose the leader.

`Election: flywheel.ElectionOff` makes every scheduler run every activity; use it only to compare the two.
With the election on, a scheduler refuses to start without the `job_leaders` table (`ErrSchemaOutdated`), so
migrate before you deploy. [`docs/CONTRACT.md`](../CONTRACT.md) states the guarantees,
[the runbook](../RUNBOOK.md#the-scheduler-elects-a-leader) the operator's view, and
[`docs/TUNING.md`](../TUNING.md#scheduler-election) the settings.

<br>

## Everything is bounded

The lease sweep, the expiry pass and the retention prune work in bounded batches, one transaction per batch, looping until
the backlog is drained. A batch is 1,000 jobs by default and 5,000 at most: a larger size reads as 5,000, and zero or
less as the default.

<!-- snippet:batch-sizes -->
```go
// Tune the batches when the defaults do not fit your deployment.
driver := flywheel.NewPostgresDriverWithOptions(db, flywheel.DriverOpts{SweepBatchSize: 2000})

cfg := flywheel.SchedulerConfig{
    RetentionBatchSize:  500,
    RetentionMaxBatches: 20, // cap one pass's total work
}
```

`RetentionMaxBatches` bounds how much a single scheduled prune does, which makes its duty cycle
predictable when the backlog is months deep: a pass deletes at most `RetentionMaxBatches` × `RetentionBatchSize`
jobs, not counting the ones it [keeps for a continuation](#retention). The other two have no such ceiling on purpose: an
unpruned row is only storage, while an unreclaimed lease is stalled work, and an expired job holds up what follows it.

A cancelled pass reports the rows it committed alongside the context error — the completed batches are
not rolled back — so treat a non-nil error as "partial progress", not "nothing happened".

The reads are bounded the same way. Every read that takes a `Limit` — `QueryJobs`, `ListJobs`, `ListChildren`,
`ListFinished`, `ListRunning`, `SlowRuns`, `RecentFailures`, `ErrorGroups`, `ListRuns`, `ListRunLogs`, `ListAudit`,
`ListRunFinishes`, `RecentRunFinishes`, `ListLimitKeys`, `ListNodes`, and `ListNodeStarts` — returns at most `flywheel.MaxReadLimit`
(200) rows: a larger `Limit` is clamped, so a handler can pass a request's limit straight through. `ListRuns` with no
`Limit` reads a job's newest 200 attempts; page past them with `BeforeAttempt`. `ChildOutputs` and
`ChildOutputsWithOptions` are the exception: with no `Limit` they read every matching child, the fold a continuation
needs, so pass one where you show children. `JobTree` has bounds of its own: 10 levels and 2,000 nodes at most. The
lists your own code bounds (queues, schedules, kinds, and limits) come back whole.

<br>

## Retention

Retention is **off by default**. `jobs` and `job_runs` otherwise grow forever: one row per job plus one
per attempt, so a daemon at 1,000 jobs/day with 1.1 attempts/job accumulates roughly 800k rows a year.

It is off because the runtime cannot know whether you treat `job_runs` as your record of what ran. Turn it on
deliberately:

<!-- snippet:retention -->
```go
cfg := flywheel.SchedulerConfig{
    RetentionMaxAge:   30 * 24 * time.Hour,
    RetentionInterval: time.Hour,
}
```

**Choosing a window.** Keep jobs for as long as you ask what happened to them. Thirty to ninety days suits most
deployments.

**Before you enable it.** Run one bounded pass by hand and look at what it removes:

<!-- snippet:bounded-prune -->
```go
deleted, err := flywheel.DeleteFinishedJobsWithOptions(ctx, db, cutoff,
    flywheel.RetentionOpts{BatchSize: 100, MaxBatches: 1})
```

`flywheel prune --older-than 720h` does the same from the CLI. With the stats rollup on, both hold for
it — set `HoldForStatsRollup` in `RetentionOpts` for a pass of your own — so no run is deleted before the
rollup has counted it.

**Keeping some jobs longer, or shorter.** One window for every finished job forces the longest need on all
of them. `RetentionRules` keep the jobs a rule matches — a kind, a terminal state, or both — for the rule's
own `MaxAge`, and `RetentionMaxAge` still applies to every job no rule matches:

<!-- snippet:retention-rules -->
```go
cfg := flywheel.SchedulerConfig{
    RetentionMaxAge: 30 * 24 * time.Hour,
    RetentionRules: []flywheel.RetentionRule{
        {State: flywheel.StateDiscarded, MaxAge: 90 * 24 * time.Hour}, // the jobs an operator investigates
        {Kind: "metrics.flush", MaxAge: 7 * 24 * time.Hour},           // a noisy kind nobody reads back
    },
}
```

The most specific rule that matches a job decides its cutoff — one naming its kind and state, then one
naming its kind, then one naming its state — whatever order you list them in, so a discarded
`metrics.flush` job above goes after 7 days. The stats-rollup hold caps every rule's cutoff as it caps the
default's, so a short rule never deletes a run the rollup has yet to count. The Scheduler checks the rules
when it is built and refuses rules without `RetentionMaxAge`, a rule naming a state that is not terminal or
naming neither a kind nor a state, two rules with the same kind and state, and, with the stats rollup on, a
rule shorter than one hour plus `StatsRollupGrace`. `RetentionOpts.Rules` applies rules to a pass of your
own, and `flywheel prune --rule kind=metrics.flush,keep=7d` from the CLI.

**Before you change a window.** `RetentionStatus` reports, for each rule and the default, the cutoff a pass
would use now, the oldest finished job it keeps, and how many jobs are due (exact to 10,000, then capped,
with the planner's estimate on PostgreSQL). Each job counts once, under the rule that decides it.
`flywheel retention --rule …` prints the same. It reads the `jobs_finished` range of every terminal state a
row needs: an operator's read, not one to poll.

**If your schema references `job_runs`.** The library declares no foreign key between `jobs` and
`job_runs`, but your schema may. A row of yours pointing at `job_runs.id` must be `ON DELETE SET NULL`
— or retention has to stay off, because a prune becomes a foreign-key event in a table the runtime
does not own. Within each batch the runs' finish-log entries and captured log lines are deleted before
the runs, and the runs before their jobs, which is contractual rather than incidental: under an
`ON DELETE CASCADE` the reverse order lets the cascade do the work silently.

Only terminal jobs are ever removed — succeeded, cancelled, discarded, expired — and only those finalized before
the cutoff. Pending and running work is never touched, whatever its age. A job deleted with `DeleteJob` goes by
the same window, counted from when it finished, not from when it was deleted: `RestoreJob` works until then, and
without retention a deleted job's row stays for good. A job's runs go with it, and so
do their captured log lines, so a Scheduler with `RetentionMaxAge` set refuses to start without
`job_run_logs` (`ErrSchemaOutdated`).

**Retention frees `UniqueKey`s.** A `UniqueKey` collides only with a job whose row exists, so removing a
job frees its key, and an `Insert` with that key afterwards runs the work again. If a key must keep
refusing duplicates for longer than the window, see [Replaying work](replay.md#retry-or-re-enqueue) for where to hold it.

**Retention keeps what is still needed,** whatever its age: a job whose undo hasn't run, for instance, or the
finished items of a batch that is still at work ([What is kept](what-runs-next.md#what-is-kept)). So a batch whose
continuation is paused stays whole. The first pass after the continuation has finished removes such jobs. Until then
`flywheel retention` leaves them out of DUE, though one can be the OLDEST. A pass still reads each of them, a page at a time,
so finish or cancel a large batch that is held up.

**The row of a batch goes last,** in the pass after the one that removed its last item. Until then it holds the batch's
`UniqueKey`, and what follows the batch also follows a replay of its items. A rule for the kind `flywheel:batch` can keep the
row for longer than that, and never makes it go sooner.

**Keep the window longer than your longest parent runs.** A parent says what follows its children when it ends, and a child
that finished before that is kept by nothing. When it is past its age it goes, and what follows the group doesn't find its
output.

**The control history has a window of its own.** Retention keeps a pruned job's `job_audit` entries, so
the history of who changed what outlives the jobs. Set `AuditRetention` to bound it; zero, the default,
keeps every entry:

<!-- snippet:audit-retention -->
```go
cfg := flywheel.SchedulerConfig{
    RetentionMaxAge: 30 * 24 * time.Hour,
    AuditRetention:  400 * 24 * time.Hour, // the history outlives the jobs it names
}
```

`AuditRetention` alone turns the retention activity on, and each pass prunes finished jobs first, then the
entries older than the window, oldest first, in the same bounded batches (`RetentionBatchSize`,
`RetentionMaxBatches`), logging `jobs: retention sweep pruned audit entries`. A scheduler with it set
refuses to start without the table (`ErrSchemaOutdated`). `DeleteAuditEntries` prunes on demand.

**From configuration.** A host that loads `config.JobsConfig` can keep every window there instead of in
code: its `retention` block holds the default age, the rules, and the windows of the control history, the
queue samples, the node rows, and the stats rollups, and `SchedulerConfig.SetRetention` applies it.

```json
{
  "queues": ["default"],
  "concurrency": 5,
  "lease_duration": 60000000000,
  "retention": {
    "jobs": 2592000000000000,
    "rules": [
      {"state": "discarded", "max_age": 7776000000000000},
      {"kind": "metrics.flush", "state": "succeeded", "max_age": 86400000000000}
    ],
    "audit": 34560000000000000
  }
}
```

<!-- snippet:config-retention -->
```go
cfg := flywheel.SchedulerConfig{DB: db, Client: client}
cfg.SetRetention(jobs.Retention) // jobs is the host's validated config.JobsConfig
```

Ages are nanoseconds in JSON, as every duration in `JobsConfig` is, so the block above keeps finished jobs
30 days, discarded ones 90, `metrics.flush` successes one, and the control history 400.
`JOB_RETENTION_JOBS`, `JOB_RETENTION_AUDIT`, `JOB_RETENTION_QUEUE_SAMPLES`, `JOB_RETENTION_NODES`, and
`JOB_RETENTION_STATS` take Go duration strings (`720h`) for a loader that reads `env` tags; the rules come
from the file alone. `JobsConfig.Validate` refuses a negative age, rules without `jobs`, and each rule the
Scheduler would refuse, naming it (`Retention.Rules[1]`); a rule shorter than the stats rollup's grace is
still the Scheduler's to refuse, as it alone knows the grace. Each zero means what its `SchedulerConfig`
field's zero means, so an empty block leaves retention off.

<br>

## The queue-health heartbeat

The heartbeat is **off by default**. Set `HealthSampleInterval` and the scheduler samples queue health
on that cadence and logs one `jobs: queue health` line: `ready`, `inflight`, `scheduled_ahead`,
`held`, `discarded`, and the lag twice — `oldest_ready` as a duration string for people, and
`oldest_ready_seconds` as a number.

The number is for a deployment that derives metrics from its logs instead of scraping `/metrics`. It
is the same value the `flywheel_queue_oldest_ready_seconds` gauge reports, and it is on every pulse,
zero when nothing is ready, so a log-metric filter gets a datapoint each interval and can alarm on lag
directly.

Set `HealthQueues` to have the pulse read only the queues whose lag matters. A host that runs a
sign-up email queue beside a nightly import it paces on purpose would otherwise see the import's backlog
as lag on every pulse, and an alarm on `oldest_ready_seconds` would fire for a queue that is behind by
design. Every figure on the line then reads only those queues, and so does `Scheduler.SampleHealth`; the
message and the field names stay the same, so a filter on the line keeps working.

With the [stats rollup](observability.md#stats-by-queue-queue-history-and-error-groups) on, the line also
carries `slow_running`: how many running attempts have run longer than both three times their kind's p99 and its
p99 plus a minute. It is counted across every queue, whatever `HealthQueues` names, since a stalled attempt
matters wherever it runs.

<br>

---

**Next: [Operator API](operator-api.md)** · [All documentation](../README.md) · Related: [Periodic jobs](periodic-jobs.md), [Schema setup](schema-setup.md), [Observability](observability.md)
