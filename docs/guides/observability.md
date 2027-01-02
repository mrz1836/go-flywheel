<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Observability

What the runtime reports and where to read it: attempt events, queue health and the metrics endpoint,
OpenTelemetry, stats and error groups from the database, and the feed of finished runs.

<br>

## Contents

- [Observers, health, and metrics](#observers-health-and-metrics)
- [Tracing and metrics with OpenTelemetry](#tracing-and-metrics-with-opentelemetry)
- [Stats by queue, queue history, and error groups](#stats-by-queue-queue-history-and-error-groups)
- [The finish feed, children, and job trees](#the-finish-feed-children-and-job-trees)

<br>

## Observers, health, and metrics

The `Observer` interface ([observer.go](../../internal/core/observer.go)) receives every attempt's lifecycle
(claim, start, finish, retry, supersede) and each lease sweep, with no metrics dependency in the core. One that also has the
method `OnExpire` (`ExpiryObserver`) hears of the [jobs that expired](expiring-jobs.md), a batch at a time. The
[`observers/`](../../observers) package has adapters for it:

- `observers.NewMetrics(rec)` translates events into a `MetricsRecorder` — a small four-method sink you back
  with Prometheus, OpenTelemetry, statsd, or CloudWatch (the core imports none of them). The
  [`flywheelotel`](../../flywheelotel) package has the OpenTelemetry one, and `observers.NewMemRecorder()` is the
  in-memory one behind the Prometheus endpoint below. The runbook lists
  [every metric](../RUNBOOK.md#reading-the-metrics) and the question it answers.
- `observers.NewSlog(logger)` logs routine events at debug level and failures above it: a failed attempt
  at warn and a job a failure discarded at error, each with the worker's error, the attempt against its
  budget, and the job's resulting state ([RUNBOOK](../RUNBOOK.md#symptom-jobs-fail-or-are-discarded)).
  A crashed attempt the lease sweep reclaims logs the same lines, with outcome `crashed`, when the same
  observer is passed to the scheduler. An attempt that a shutdown interrupted logs at info, and so does each batch of
  expired jobs, as `flywheel: expired jobs ended` with their number in `expired`.
  `observers.NewMulti(...)` fans events out to several observers at once.

**While a process stops, an observer is still told of each attempt.** The context of `OnFinish`, `OnRetry` and `OnSupersede`
doesn't end with the run, so what an observer sends with it isn't cut off. A `Node` logs its own stop to `NodeConfig.Logger`,
from `flywheel: node stopping` to its last line, and [the runbook](../RUNBOOK.md#symptom-leases-keep-expiring) says what each
line tells. A runner logs an attempt that couldn't be recorded at error, as `jobs: dispatch failed`: the job waits for the
lease sweep.

The runner logs what no event covers to `RunnerConfig.Logger`. Nine lines to know, each at warn:

| Line | What it says |
|---|---|
| `jobs: database is busy; trying the write again` | On SQLite, another program or a transaction left open holds the file, and a write that records an attempt waits for it: its start, before the worker runs, or its result |
| `jobs: write lost to another transaction; trying it again` | On PostgreSQL, a deadlock or a serialization failure undid such a write |
| `jobs: a continuation was enqueued without part of what was asked for` | An `InsertHook` or a kind's `Defaults` failed while a job ended. What [runs next](what-runs-next.md) was enqueued all the same. Fields `kind` and `reason` |
| `jobs: a continuation was left out, since its kind is already in the chain that led to it` | The lists of some kinds [name each other in a circle](what-runs-next.md#a-kinds-own-list). Fields `kind`, `job_id` and `chain` |
| `jobs: a follow-up was enqueued without part of what was asked for` | An `InsertHook` panicked on a follow-up, which lacks only what the hook adds. Fields `kind`, the follow-up's; `job_id`, the job that returned it; and `reason`, with the panic. Logged once for each try of a finalize, however many follow-ups it concerns |
| `jobs: a worker's method panicked` | The worker's `Timeout`, `Classify` or `NextRetry` [panicked](workers-and-concurrency.md#what-an-error-does-to-a-job), which cost the attempt or less. Fields `method`, `job_id`, `kind`, `attempt` and `panic` |
| `jobs: gate pass failed; the held jobs wait` | The runner could not let in the jobs that wait for their [limit](limits-and-admission.md) or their time. It goes on claiming others, and tries again a second later, or up to five. Field `error`, and one line for each streak of failures |
| `jobs: could not let in the next jobs under a limit yet` | A job has ended, and the one after it could not be let in. The runner tries again in the same way. Field `error`, and one line for each streak |
| `jobs: a limit has no rule, so its jobs run without any; …` | A job gives a limit that no rule has: a misspelling, most often. Field `limit`, and one line an hour for each name |

The first two have the fields `write`, `job_id`, `run_id`, `kind`, `attempt` and `error`, and are logged once for each write
that waits. A finished job runs again only when its result is given up, after about a lease, or when its claim expires and
the lease sweep takes it. With `github.com/mattn/go-sqlite3`, a busy write is tried once. The two about a continuation also
come from the scheduler, when its sweep ends the job, and from `slog.Default()`, when a job control does.
[The runbook](../RUNBOOK.md#symptom-database-is-locked) has the other lines a held file causes, and what to look for, and
what to do when [jobs are held](../RUNBOOK.md#symptom-jobs-are-held-and-nothing-runs) or
[run without their limit](../RUNBOOK.md#symptom-jobs-run-without-their-limit).

Set `NodeConfig.Observer` once and a `Node` gives it to every runner, `AddRunner`'s included, and to its
scheduler. A component that sets its own `Observer` keeps that one and reports to it alone.

`SampleQueueHealth` ([health.go](../../internal/core/health.go)) reads a point-in-time gauge snapshot — depth by state
for every state but `succeeded` (most of a retained table, which each sample would otherwise read in full),
ready / in-flight counts, and the **oldest-ready age (lag)**, the canonical "are the runners falling
behind?" signal — and `RecentFailures` lists what was discarded recently and why. A job past its expiry counts as ready
until the scheduler has ended it, so its queue's lag can stand a few seconds higher than the work that is left.
**Jobs under a [limit](limits-and-admission.md) that wait are counted apart,** in `Held`, by queue and by reason: `limit` for
those that wait for room, and `due` for those whose time has not come. They are no backlog of the runners. On `/metrics` it is
the gauge `flywheel_jobs_held`.
`SampleQueueHealthWithOptions` reads the same snapshot for chosen queues only
(`flywheel.QueueHealthOpts{Queues: []string{"email"}}`), every figure and the lag included, so a host that
runs interactive queues beside bulk queues it paces on purpose reads the interactive ones' lag without the
bulk backlog in it. Give a `Node` a
metrics handler and its health server also serves Prometheus text at `/metrics` (recorder counters
plus the queue-health gauges, sampled fresh per scrape) alongside `/healthz` and `/readyz`:

<!-- snippet:metrics-node -->
```go
mem := observers.NewMemRecorder()
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners: []flywheel.RunnerConfig{{
        DB: db, Driver: driver, Registry: reg,
        Queues: []string{"default"}, ClaimAnyClass: true,
    }},
    Observer: observers.NewMulti(observers.NewSlog(logger), observers.NewMetrics(mem)), // every runner and the scheduler
    Health: flywheel.HealthConfig{
        Addr: ":9090",
        MetricsHandler: observers.MetricsHandler(mem, func(ctx context.Context) (flywheel.QueueHealth, error) {
            return flywheel.SampleQueueHealth(ctx, db)
        }),
    },
})
```

`flywheel serve` always logs through `observers.NewSlog`, and serves the three endpoints when
`runtime.metrics_addr` names an address ([the CLI](../../cmd/flywheel/README.md)). `flywheel status` prints queue
health, schedules, and recent failures.

**Dashboards over the database.** For history rather than this minute, set the scheduler's `StatsRollupInterval` and
read the runtime's own tables: `ListRunning` (what is running now, slow runs flagged), `ListFinished`, `QueryJobs` and
`CountJobs` (any filter, paged, with a capped count), `GetJob` (one job in full, args bounded), `GetRun` (one attempt
by its run id), `QueueDepths` and `QueueDepthHistory` (a queue's depth now and over time), `Stats` and `StatsSeries`
(outcomes, jobs enqueued, success rate, duration and queue-wait percentiles per kind or per queue over any window,
from hourly rollups that outlive retention), `ErrorGroups` (what is failing, grouped by fingerprint), `Baselines` and
`Anomalies` (a kind that got markedly slower, or began to fail more), `ListRunFinishes` (every finish once, in order,
polled from a cursor), `RecentRunFinishes` (the newest finishes first, paged back), and `ListChildren` and `JobTree`
(a fan-out's children and its tree, within bounds). Every one is bounded, and most take milliseconds at a million
runs. [The stats section](#stats-by-queue-queue-history-and-error-groups) covers the queue and failure views.
[`docs/INTEGRATING.md`](../INTEGRATING.md) covers the data contract, each API's cost, recipes, direct SQL, and the
upgrade for an existing database; the [`opsapi`](../../opsapi) package serves all of it as JSON over HTTP ([Operator
API](operator-api.md)).

<br>

## Tracing and metrics with OpenTelemetry

The [`flywheelotel`](../../flywheelotel) package is go-flywheel's OpenTelemetry support. It is the only package that
imports OpenTelemetry, so a program that doesn't import it compiles none of it, and it imports only
OpenTelemetry's API: your application keeps its own SDK and exporters.

```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{InsertHook: flywheelotel.NewInsertHook()})
runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
    // DB, Driver, Registry, Queues, ...
    Client:     client,
    Middleware: []flywheel.Middleware{flywheelotel.NewMiddleware()},
    Observer:   observers.NewMetrics(flywheelotel.NewRecorder()),
})
registration, err := flywheelotel.RegisterQueueGauges(scheduler.SampleHealth)
```

- **One trace from the request into the worker.** The insert hook writes the caller's trace context into
  the job's metadata, the middleware runs each attempt in a `process <kind>` consumer span under it, and the
  worker's own spans nest under that. Follow-ups inherit the trace; retries are sibling spans.
- **The same metrics as the Prometheus endpoint,** recorded through `observers.NewMetrics` under
  OpenTelemetry names a Prometheus exporter translates back, so the two cannot drift.
- **Queue gauges** of depth and lag, sampled at most once per interval however often they are collected.

The [package's README](../../flywheelotel/README.md) has the attribute and metric tables, the cardinality rules, and
the semantic-conventions version it follows.

<br>

## Stats by queue, queue history, and error groups

`Stats` reports a window per kind by default. `StatsParams.GroupBy` reports it per queue
(`StatsByQueue`) or per kind on each queue (`StatsByKindQueue`), from the same hourly rollups and raw
tail, and every entry's `Enqueued` counts the jobs inserted in the window beside the attempts that
finished — a queue whose inserts outrun its finishes, hour after hour, is falling behind, or its jobs
[expire](expiring-jobs.md), since one that never started has no attempt:

<!-- snippet:stats-by-queue -->
```go
res, err := flywheel.Stats(ctx, db, flywheel.StatsParams{
    From: now.Add(-24 * time.Hour), To: now, GroupBy: flywheel.StatsByQueue,
})
if err != nil {
    return err
}
for _, q := range res.Kinds {
    fmt.Println(q.Queue, q.Enqueued, q.Attempts, q.Discarded, q.SuccessRate, q.QueueWait.P95)
}
```

`Enqueued` reads the insert time a job's UUIDv7 id carries, not `created_at`, so a job a fixed clock
stamped with another time counts where its id says, and a job inserted with an id of your own counts in
the hour its leading 48 bits name. Of a [batch](what-runs-next.md#batches) only the items are counted, not the row that
stands for it. An hour the rollup closed before it counted inserts reads zero until
`RebuildStats` re-rolls it. So does `Outcomes.Interrupted` in an hour that a scheduler of an older release rolled up while
it still led during an upgrade: it counted such attempts in `Attempts` alone. `flywheel stats --by queue` prints the same
table.

**A deploy doesn't look like an incident.** An attempt that its process's shutdown stopped before it finished counts in
`Attempts` and `Outcomes.Interrupted`. It is in no error group and raises no anomaly, since the job didn't fail: it goes back
to the queue at once. Once a job has used up [its free interruptions](workers-and-concurrency.md#how-often-an-interruption-is-free), one
spends an attempt. The observer then gets `OnRetry`, so `flywheel_jobs_retried_total` counts it, with an empty `error_class`,
though `Retries` of the stats never does. One that spends the last attempt counts in `Discarded`.

**A queue's depth over time.** `QueueDepths` is this instant. Set `SchedulerConfig.QueueSampleInterval`
(a minute is typical) and the scheduler samples every queue's depth into `job_queue_samples`, keeping
`QueueSampleRetention` (30 days by default). `QueueDepthHistory` reads one queue's buckets, each count the
bucket's maximum so a spike shows, at most `MaxHistoryPoints` (1,440) of them:

<!-- snippet:queue-history -->
```go
points, err := flywheel.QueueDepthHistory(ctx, db, flywheel.QueueHistoryParams{
    Queue: "default", From: now.Add(-7 * 24 * time.Hour), // Step zero: the smallest whole minute that fits
})
```

**Error groups.** Every attempt that ends in `error` or `timeout` stores a fingerprint: 16 hex characters
over its kind, its error class, and its message with the values that differ between occurrences masked —
UUIDs, email addresses, URLs, hex runs, quoted values, numbers (`NormalizeErrorMessage`). The stats rollup
groups each hour's failures by kind and fingerprint, and `ErrorGroups` reads any window, most failures
first, with when each group was first and last seen and a sample of its message:

<!-- snippet:error-groups -->
```go
res, err := flywheel.ErrorGroups(ctx, db, flywheel.ErrorGroupsParams{From: now.Add(-24 * time.Hour), To: now})
if err != nil {
    return err
}
for _, g := range res.Groups {
    fmt.Println(g.Kind, g.Message, g.Failures, g.Retried, g.Discarded, g.FirstSeen, g.LastSeen)
}
```

A worker whose messages vary while its failure is one thing — an upstream's error code — names the
failure by returning an error that implements `ErrorFingerprinter`; every attempt that returns the same
value joins one group. `ErrorFingerprint(kind, class, message)` computes the fingerprint a message gets,
and `JobRunView.ErrorFingerprint` reports a run's. The masking rules are versioned
(`ErrorFingerprintVersion`): a change to any of them is a new version, after which groups restart.

To open a group as its jobs, filter `QueryJobs` by its `Fingerprint` and kind (see
[Finding jobs](finding-jobs.md)), and `flywheel errors` prints the groups of a recent window.

[`docs/INTEGRATING.md`](../INTEGRATING.md#error-groups-what-is-failing) covers each read's cost, the
tables behind them for direct SQL, and the upgrade.

<br>

## The finish feed, children, and job trees

**`ListRunFinishes` is the feed of what just finished.** It reads the finish log in order, a page at a
time, and its `NextCursor` is always set: poll from it, and every finish arrives once, in order, with its
run, job, kind, queue, attempt, outcome, error class, and duration.

<!-- snippet:finish-feed -->
```go
page, err := flywheel.ListRunFinishes(ctx, db, flywheel.ListRunFinishesParams{After: cursor})
if err != nil {
    return "", err
}
for _, f := range page.Finishes {
    fmt.Println(f.FinishedAt, f.Kind, f.Outcome, f.JobID)
}
cursor = page.NextCursor // the next poll starts here
```

A finalize stamps its finish before it commits, so a commit can land behind a reader that has read past
its time. The feed holds back the newest `Settle` of the log (`DefaultFeedSettle`, 5 seconds) and reports
that horizon, so a finalize that commits within it is never skipped. A page scans at most 1,000 entries
and its cursor moves past every one, so a `Kinds` or `Queues` filter returns a short page rather than a
slow one.

**`RecentRunFinishes` is the same log, newest first,** for a view that shows what just finished and pages
back from there. It holds nothing back, so use the feed, not this, to consume every finish: one that
commits late can land above a cursor already issued. Its `NextCursor` is empty at the oldest finish, and
neither read accepts the other's cursor.

<!-- snippet:recent-finishes -->
```go
page, err := flywheel.RecentRunFinishes(ctx, db, flywheel.RecentRunFinishesParams{Limit: 50})
if err != nil || page.NextCursor == "" {
    return err // a failed read, or no older finishes
}
older, err := flywheel.RecentRunFinishes(ctx, db, flywheel.RecentRunFinishesParams{Before: page.NextCursor})
```

**Children and trees.** `ListChildren` pages a job's children newest first, each with its metadata and
latest run, behind a `jc1.` cursor. `JobTree` walks what came of a job breadth first, within
`MaxDepth` levels (5 by default, 10 at most) and `MaxNodes` nodes (500 by default, 2,000 at most). Under each
job it lists the ones that [follow it](what-runs-next.md), and its children beside them. It reports each node's
full child count, and whether a bound cut the walk:

<!-- snippet:job-tree -->
```go
tree, err := flywheel.JobTree(ctx, db, rootID, flywheel.JobTreeParams{})
// tree.Root.Continuations, tree.Root.Children, tree.Root.ChildCount, tree.Nodes, tree.Truncated
```

The walk reads one level at a time with bounded statements, the same on PostgreSQL and SQLite, so a
fan-out of any width costs what the bounds allow. `ChildOutputsWithOptions` reads the children's outputs
in any states, so a batch's view shows what has been produced before the batch has finished.
`flywheel jobs tree <job-id>` prints a tree.

<br>

---

**Next: [Finding jobs](finding-jobs.md)** · [All documentation](../README.md) · Related: [Operator API](operator-api.md), [Finding jobs](finding-jobs.md), [Run output, progress, and logs](run-output-and-logs.md)
