# Operational runbook

How to run the runtime in production and what to do when a signal moves. Every symptom below names the
metric or column that shows it and the specific lever that answers it. For the exactly-once guarantees
these procedures rest on, see [`CONTRACT.md`](CONTRACT.md); for sizing the knobs, [`TUNING.md`](TUNING.md).

Every read this runbook names (what is running, a job and its runs, a queue's depth, stats, error groups,
schedules, nodes, the control history) is also served as JSON over HTTP when your service mounts the
operator API, behind its own sign-in: see [`INTEGRATING.md`](INTEGRATING.md#the-operator-http-api). With its
writes turned on, so is every control it names, recorded in the history under the operator who ran it; the
`curl` lines below assume `$OPS` is the API's base URL and your sign-in is a bearer token in `$TOKEN`.

<br>

## Reading the metrics

Set `observers.NewMetrics(rec)` as `NodeConfig.Observer`, which gives it to every runner and to the
scheduler, so sweep timing lands in the same recorder (without a `Node`, set it on each), then serve `observers.MetricsHandler(rec, sample)`. The scrape exposes:

| Series | OpenTelemetry | Type | The question it answers |
|---|---|---|---|
| `flywheel_claim_duration_seconds` | `flywheel.claim.duration` | histogram | How long does a claim round trip take? (contention) |
| `flywheel_finalize_duration_seconds` | `flywheel.finalize.duration` | histogram | How long does persisting an outcome take? (database) |
| `flywheel_job_duration_seconds` | `flywheel.job.duration` | histogram | How long does a worker body run? (downstream) |
| `flywheel_sweep_duration_seconds` | `flywheel.sweep.duration` | histogram | How long does one lease-reclaim pass take? |
| `flywheel_queue_ready` | `flywheel.queue.ready` | gauge | How many jobs are claimable right now? |
| `flywheel_queue_inflight` | `flywheel.queue.inflight` | gauge | How many jobs are running? |
| `flywheel_queue_oldest_ready_seconds` | `flywheel.queue.oldest_ready` | gauge | How long has the oldest ready job waited? (lag) |
| `flywheel_queue_jobs{state}` | `flywheel.queue.jobs{state}` | gauge | How many jobs sit in each state? Every state but `succeeded`, which is history rather than queue (`Overview` counts it). |
| `flywheel_jobs_claimed_total` | `flywheel.jobs.claimed` | counter | Total jobs claimed. |
| `flywheel_jobs_finished_total{outcome}` | `flywheel.jobs.finished{outcome}` | counter | State-advancing finalizations by outcome. |
| `flywheel_jobs_retried_total` | `flywheel.jobs.retried` | counter | Scheduled retries. |
| `flywheel_jobs_superseded_total` | `flywheel.jobs.superseded` | counter | Attempts executed and discarded — the double-execution signal. |
| `flywheel_sweep_discarded_total` | `flywheel.sweep.discarded` | counter | Jobs the lease sweep discarded: a crash on the job's last attempt, or its `MaxCrashes`-th crash. A steady rate is a job taking its process down. |
| `flywheel_metrics_dropped_series_total` | none | counter | Series dropped to the cardinality ceiling. |

The gauges are sampled fresh on every scrape from `SampleQueueHealth`; the histograms and counters
accumulate over the process lifetime. Percentiles come from the `_bucket` series via
`histogram_quantile`, so their accuracy is bounded by the recorder's buckets (`DefaultLatencyBuckets`).

**With OpenTelemetry.** The [`flywheelotel`](../flywheelotel/README.md) package records the same events
through `observers.NewMetrics(flywheelotel.NewRecorder())`, under the names in the second column, with the
same attribute keys; a Prometheus exporter translates them back to the first column's, so the symptoms
below read the same either way. Its queue gauges come from `flywheelotel.RegisterQueueGauges`, sampled at
most once per interval (thirty seconds by default) rather than on every collection. The dropped-series
counter belongs to `MemRecorder` and has no OpenTelemetry form: an OpenTelemetry SDK applies its own
cardinality limit.

**Without a scrape.** A deployment that ships logs rather than scraping can still watch the lag. With
`SchedulerConfig.HealthSampleInterval` set, every `jobs: queue health` line carries
`oldest_ready_seconds`, the same value as `flywheel_queue_oldest_ready_seconds`, as a number (zero when
nothing is ready). Point a log-metric filter at that field and you have the lag signal the symptoms
below read, ready to alarm on.

A pulse scoped with `SchedulerConfig.HealthQueues` reads only those queues: its `oldest_ready_seconds`,
`ready`, and the rest are theirs alone, so a bulk queue paced on purpose can't raise it, and a backlog
there doesn't show on it. `slow_running` stays counted across every queue. A scrape that samples with
`SampleQueueHealth` still reads every queue, so the gauge and a scoped pulse can disagree; read each
queue's own depth with `QueueDepths` or `flywheel queues` when they do.

<br>

## Symptom: the queue is deep

Two different failures both show as a backlog, and they call for opposite responses. The metrics tell
them apart.

**Rising `flywheel_queue_oldest_ready_seconds` (lag) with claim latency flat → under-capacity.** Work is
arriving faster than the runners drain it. The claim is fast; there simply are not enough workers. The
lever is capacity:

- Raise `Concurrency` (the worker-pool size) on the existing runners, up to what the connection pool
  supports — a runner needs roughly one connection per concurrent worker plus its claim.
- Add runners, or add processes. A runner per queue is the deployment the claim index is built for; see
  the multi-queue note below.

**Rising claim p99 (`flywheel_claim_duration_seconds`) with lag flat → contention.** The runners are
keeping up, but each claim is getting slower — executors are contending for the same rows, or the
database is loaded. Adding workers here makes it *worse*. The lever is to reduce contention:

- Split one runner over many queues into one runner per queue. A claim that names more than one queue
  cannot use an ordered index scan: it scans and sorts every ready job in its queues, about half a second at a
  million, while a single-queue claim is an index probe of a fraction of a millisecond at any depth
  ([BENCHMARKS](BENCHMARKS.md#claims-across-many-queues-and-behind-a-future-dated-backlog)). `flywheel serve`
  runs one runner per queue on PostgreSQL; check that `runtime.runner_per_queue` is not `false`
  (`flywheel doctor` prints the layout). A cap that has to hold across
  the split runners is a shared `DBLimiter` under one `Resource`, not `SetQueueConcurrency`, which caps each
  runner.
- Check `flywheel_sweep_duration_seconds` and any other database load in the same window — a rising
  claim p99 that tracks a rising sweep p99 is the database, not the queue.

**A queue that is deep but `flywheel_queue_ready` is low, with `flywheel_queue_jobs{state="scheduled"}`
high → the work is not due yet.** Scheduled-ahead jobs are not lag. Nothing is wrong; the jobs become
claimable at their `scheduled_at`. On PostgreSQL 17, though, a deep scheduled backlog slows that queue's claims:
each poll with nothing due reads the claim index entry of every job scheduled ahead in the queue, 21–24 ms per
million, and so does a claim whose due jobs have a higher priority number than the scheduled ones. Claim latency
then rises with the scheduled count, not with load. Move scheduled-ahead work to a queue of its own, or move to
PostgreSQL 18, where the claim skips past the backlog
([BENCHMARKS](BENCHMARKS.md#a-future-dated-backlog)).

<br>

## Symptom: leases keep expiring

A lease bounds a claim: if the worker holding it dies, the lease expires and the stuck-lease sweep
returns the job to the pool. This is the runtime's only recovery path for work lost to a crashed
process, and it is working as designed when it runs occasionally. It is a problem when it runs
*constantly*.

**How the sweep works.** The scheduler reclaims jobs in state `running` whose `leased_until` is in the
past, in bounded batches, on its sweep cadence (30 seconds by default). The stale run stub of each
reclaimed attempt — the `job_runs` row committed before the worker body ran — is marked with outcome
`crashed`, so a crash leaves an audit record rather than a hole. A crash spends the attempt it
interrupted: a job whose crashed attempt was its last (`attempt >= max_attempts`), or, with
`DriverOpts.MaxCrashes` set, whose crash was its `MaxCrashes`-th, is discarded rather than returned to
the queue, and its stub records `job_state = 'discarded'` (`available` for a job that runs again).

**A job that keeps killing its worker ends discarded.** A worker that takes its whole process down — out
of memory, a fatal runtime error, a panic on a goroutine it started, `os.Exit` — crashes every attempt.
Each one is reclaimed and claimed again until the job's attempts are spent, and the sweep then discards
it. With `observers.NewSlog` wired into the scheduler, every crashed attempt logs
`flywheel: job attempt failed` at warn, and the last one `flywheel: job failed and was discarded` at
error, each with `outcome` `crashed` (next section). A job with a large `MaxAttempts` takes the process
down that many times first. Bound it with `DriverOpts.MaxCrashes` on the scheduler's driver: the sweep
then also discards a job on its `MaxCrashes`-th crash, counted over the job's life, whatever attempts it
has left. Then fix the worker. `flywheel_sweep_discarded_total` counts every job the sweep discarded.

**`crashed` in `job_runs.outcome`** means the attempt's process died between claiming the job and
finalizing it: the run stub was written, the worker never reported an outcome, and the sweep found the
lease expired. Find jobs whose lease keeps expiring:

```sql
-- jobs reclaimed more than once: their attempts keep dying mid-flight
SELECT job_id, count(*) AS crashes
FROM job_runs
WHERE outcome = 'crashed'
GROUP BY job_id
HAVING count(*) > 1
ORDER BY crashes DESC;
```

**Why a heartbeating worker should never appear here.** While a worker runs, the runtime renews its
lease on a heartbeat, so `leased_until` stays ahead of the sweep's cutoff for as long as the worker is
alive — even for a job that legitimately runs for many minutes. A live, heartbeating worker is therefore
never reclaimed. If a job *is* being reclaimed while its worker is still running, the cause is one of:

- **The lease is too short for the work.** The worker's runtime exceeds the lease and the heartbeat
  interval is not holding it. Lengthen `LeaseDuration` to comfortably exceed the p99 worker duration, or
  confirm the heartbeat is enabled. See the lease/heartbeat sizing section of [`TUNING.md`](TUNING.md).
- **The heartbeat is failing.** The renewal is a database write; if the database is unavailable the
  renewal fails and the lease lapses. The runner logs each failure as `jobs: lease renewal failed` and
  retries within seconds, but nothing else acts on it. The sweep's reclaim grace (next section) is what
  keeps a short outage from reclaiming the job.

Clock skew between the runners and the scheduler is not a cause on PostgreSQL: a lease is set, renewed and
judged expired by the database's `now()`, so a scheduler whose clock runs ahead sees the same expiry the
runners wrote ([CONTRACT](CONTRACT.md#what-is-guaranteed)). A clock attached to the runners' or the
scheduler's context with `clock.WithClock` replaces the database's, and two different ones there can
disagree.

A nonzero `flywheel_jobs_superseded_total` is the same failure seen from the other side: a reclaimed job
is re-dispatched, both attempts run, and the original attempt's finalize is fenced out (its outcome
discarded) when it finally returns. Every increment is work that ran twice. Alert on it.

**A job completed in its worker's transaction is a normal success.** A worker that calls `CompleteTx`
commits the job's completion with its own write, so the job leaves `running` and drops its lease at the
worker's commit, before the worker returns. Its run reads `success` with `superseded = false`, the observer
sees `OnFinish`, and the heartbeat stops without a `lease claim lost` line: there is no phantom supersede to
hunt. Two lines do belong to it:

- `jobs: lease renewal failed`, now and then, from a renewal that waited on the worker's transaction (it
  holds the job's row until it commits) past the renewal's deadline. It is retried. A steady stream of them
  means workers hold their transaction open long after calling `CompleteTx`; it should be the last thing
  before the commit.
- `jobs: worker returned an error after completing its job in its own transaction; the completion stands`
  (warn, with `job_id`, `run_id`, `kind`, `attempt` and `error`): the worker committed its completion and
  then returned an error. The job stays `succeeded` and the error is not recorded on the run; whatever failed
  after the commit is the worker's to handle.

<br>

## The database is down or failing over

A database outage cuts every runner off from its leases at once. No renewal can land, so every lease in
flight lapses even though every worker is healthy and still running. What happens next depends on how
long the outage lasts, compared with the lease (`RunnerConfig.LeaseDuration`, 30 seconds by default) and
the reclaim grace (`DriverOpts.ReclaimGrace`, 60 seconds by default).

**What each part does while the database is away.**

- **Runners keep the work they have.** Each attempt's heartbeat logs `jobs: lease renewal failed` (warn,
  with `job_id`, `run_id` and the error) and tries again every quarter of the heartbeat interval, at least
  once a second, with each try cut off before the next is due. A paused or black-holed database
  therefore fails the renewals quickly instead of hanging them. Workers are not interrupted.
- **Runners stop claiming.** Polls fail and back off (`RunnerConfig.MaxPollBackoff`, 30 seconds by
  default), so a recovering database is not hit ten times a second by every runner.
- **The scheduler's sweep, ticks and maintenance fail** and log. They resume on the next tick.
- **A finalize that cannot be written** returns an error, and the attempt's outcome is not recorded. The job
  stays `running` until its lease is reclaimed, and then runs again. Key a worker's side effects with
  `Job.EffectKey` so that second run repeats none of them (see [`CONTRACT.md`](CONTRACT.md)).

**What happens when it comes back.**

1. Within a retry interval, each runner's next renewal reaches the database. Renewal is fenced on the
   lease token, not on the expiry, so a job that has not been reclaimed yet **holds its claim** and its
   lease is extended again.
2. The sweep reclaims a job only once its lease has been expired for longer than the grace. A job the
   outage left lapsed for less than that is renewed first and never reclaimed.
3. A job whose lease was lapsed longer than the grace by the time a sweep ran is reclaimed as a crash:
   its attempt is recorded `crashed`, it counts toward `DriverOpts.MaxCrashes`, and a runner claims it
   again while the original worker may still be running. Its original result is discarded as superseded.

So an outage is ridden out when `outage - lease < grace`, where `outage - lease` is how long the leases
had lapsed when the database returned. **Size `ReclaimGrace` to the longest failover you expect**, and
remember what it costs: recovery from a *real* crash takes about the lease plus the grace plus the sweep
interval (30 seconds by default), roughly two minutes with the defaults, where it used to take one. A
negative `ReclaimGrace` turns the grace off and restores the old behavior, a reclaim as soon as a lease
expires.

**What to look for in the logs.**

| Log line | Meaning |
|---|---|
| `jobs: lease renewal failed` | One renewal could not reach the database. It is retried within seconds. |
| `jobs: lease claim lost; this attempt's result will be discarded` | A renewal reached the database and the job had already been reclaimed or claimed elsewhere. The worker runs on unless `RunnerConfig.CancelOnLostClaim` is set. A job the worker completed in its own transaction (`CompleteTx`) never logs it. |
| `jobs: lease sweep failed`, `jobs: poll failed` | The scheduler or a runner could not reach the database. Both retry on their own. |

**What to check after recovery.**

- `flywheel_jobs_superseded_total` should not have moved. A rise means the outage outlasted lease plus
  grace, and each job it counts ran twice at once.
- Crashed runs from the outage window:

  ```sql
  SELECT job_id, attempt, started_at FROM job_runs
  WHERE outcome = 'crashed' AND started_at > now() - interval '1 hour'
  ORDER BY started_at;
  ```

  A job with a crashed run in the window was reclaimed. With `MaxCrashes` set, check that none of them
  was discarded for it (`flywheel status` and `flywheel.RecentFailures` list what was discarded and why),
  and replay any that were.

**When to pause queues instead.** If a failover is planned and will outlast lease plus grace, pause the
queues that call external systems first (see [Pausing a queue](#pausing-a-queue)). Running attempts finish,
nothing new is claimed, and nothing is reclaimed while the work is paused. Resume once the database is
back and stable. For an unplanned outage you cannot pause anything: the grace is what you have.

**Workers that must stop when their claim is gone.** `RunnerConfig.CancelOnLostClaim` cancels a worker's
context with the cause `flywheel.ErrClaimLost` as soon as its renewal finds the claim reclaimed. It is off
by default, because a worker interrupted between two side effects is a failure of its own. Turn it on only
for workers written to stop safely, and see [`CONTRACT.md`](CONTRACT.md).

**Rehearse it before production.** Before you trust a new database, a new provider's failover, or a new
retention window, run the soak against a staging copy of it: a mixed workload across several worker
processes and a scheduler process, real process kills and backend terminations, and your provider's own
failover command as `-failover-cmd`, at the lease, grace and retention you mean to run. Its report says, check
by check, whether any job was lost or ran twice at once, whether every failover recovered inside the
outage the grace covers, and whether the tables stop growing. See
[`BENCHMARKS.md`](BENCHMARKS.md#soak-with-real-faults) for the command and how to read the report.

**A scheduler that keeps crashing never does maintenance.** Each of the scheduler's activities first runs one
interval after the scheduler starts: the sweep after `SweepInterval`, retention after `RetentionInterval`.
A scheduler restarted more often than its longest interval therefore never sweeps or prunes, however
healthy each start looks: crashed jobs stay `running` and the tables grow. If the scheduler's process is
restarting in a loop, treat it as an outage of the sweep, not a blip, and fix the loop first. The absence of
`jobs: lease sweep failed` proves nothing here; check that the scheduler stays up for longer than its
longest interval.

<br>

## Symptom: jobs fail or are discarded

A worker that returns an error fails its attempt. A transient or timeout error retries on the backoff
ladder until the job's `MaxAttempts` is spent; a permanent or validation error, or a failure on the
last attempt, discards the job, and its work is lost until it is replayed (`flywheel.Replay`).
`flywheel.RecentFailures` and `flywheel status` list what was discarded recently and why, and
`job_runs.error_message` holds every attempt's error.

**Log lines.** With `observers.NewSlog` wired as the runner's observer, a failure never waits for
debug logging:

| Line | Level | Meaning |
|---|---|---|
| `flywheel: job attempt failed` | warn | an attempt failed and the job will retry — fields `job_id`, `run_id`, `kind`, `queue`, `outcome` (`error`, `timeout`, or `crashed`), `attempt`, `max_attempts`, `job_state` (`retryable`, or `available` for a crash), `error_class`, `error`, `duration` |
| `flywheel: job failed and was discarded` | error | the failure ended the job: its work is lost until it is replayed — the same fields, with `job_state` `discarded` |

**A crash logs the same two lines, from the sweep.** A crashed attempt never returned, so the scheduler's
lease sweep logs it when it reclaims the job, just before its `flywheel: lease sweep completed` line, with
`outcome` `crashed` and no `error_class`, `error`, or `duration`: there was no worker result to report.
The `run_id` is the crashed run, empty when the process died before writing it. These lines need the
slog observer passed to the scheduler as well as the runner: `NodeConfig.Observer` gives it to both.
`GetRun(ctx, db, runID)` reads the run a line names, with its error, output and timings.

**A warn now and then is the retry ladder doing its job.** Repeated warns for one `kind` with the same
`error` mean the downstream keeps refusing, and each of those jobs ends in a discard once its budget is
spent: fix the cause while they are still retrying.

**Every error line is lost work.** Read its `error` and `error_class`, fix the cause, then replay the
job. A job of a kind no runner registers is discarded the same way and also logs the runner's own line
(next section).

**The error text is logged as the worker returned it.** Keep secrets and personal data out of worker
errors, or wrap them before returning.

<br>

## Symptom: jobs discarded as `jobs: decode args`

A job whose stored args do not fit its worker's args type fails before the worker runs, with
`jobs: decode args for kind "<kind>": <decoder error>` and error class `validation`, and it is discarded
on that first attempt: the bytes never change, so a retry could not help, and the worker's `Classifier`
is not consulted. The usual causes are a producer bug, a field whose type changed between releases, or a
hand-written payload passed to `Enqueue`. Fix the producer or the args type, then replay the discarded
jobs (`flywheel.Replay` with the kind). Callers can match the error with `errors.Is(err,
flywheel.ErrDecodeArgs)`.

<br>

## Symptom: a cancelled job is still running

`CancelJob` (and `flywheel jobs cancel`) makes a job `cancelled` at once, but by default a worker already
running keeps going until it returns: the cancel fences the attempt's result and leaves its worker running.
Until it returns, the job reads `cancelled` while its run at the job's attempt still reads outcome `started`
(`flywheel jobs inspect <id>`, or `FindJob` with `LatestRun`), and `GetJob` reports `CancelPending`. That is a
cancel still waiting on its attempt.

- **To have a cancel stop such workers, set `RunnerConfig.CooperativeCancel`** on the runners that run them.
  The first renewal after a cancel then cancels the attempt's context with the cause `ErrJobCancelled`, and
  logs `jobs: job cancelled; cancelling its running attempt` at info. A worker that returns on it is recorded
  as a `cancelled`, superseded attempt with no error class.
- **With the setting on, a run still `started` long after the cancel** belongs to a worker that ignores its
  context: make it return once `ctx` is done. A runner logging `jobs: job state read failed after a lost
  claim; retrying at the next heartbeat` cannot read the job's state, and keeps trying at every heartbeat.
- **A run that never finishes** belongs to a process that died before its attempt returned: the lease sweep
  reclaims only running jobs, so nothing will finish that run. Check the run's `executor_id` against your
  live processes. The job stays cancelled; to run it again, see the next section.

<br>

## Symptom: a retry is refused with `flywheel: job is running`

`RetryJob` (and `flywheel jobs retry`) refuses a job whose attempt is still running, with
`ErrJobRunning`, and leaves it as it is: re-queueing it would start a second copy beside the first. With
`RetryOpts.Force`, the same refusal covers a job cancelled while its attempt was running, because a
cancel fences the attempt without awaiting its worker, and the attempt's run reads `started` until the
worker returns. Wait for the attempt to finish (`flywheel jobs inspect <id>` shows its run). If the process
that ran it is gone — a cancelled job's process died before its attempt returned, so nothing will ever
finish that run — retry it with `RetryOpts{Force: true, AllowRunning: true}`, or
`flywheel jobs retry <id> --force --allow-running`, which re-queues it regardless. If the re-queued job's
new attempt then crashes, the sweep crashes only the run of the attempt it reclaimed: the older
attempt's run stays `started` until it returns, and for good when its process is gone.

<br>

## Symptom: a retry is refused with `flywheel: job state changed`

The retry named the state its caller had read (`RetryOpts.IfState`), and the job had left that state by the
time the retry locked it: a runner claimed it, or someone else retried or cancelled it first. The error
(`ErrJobStateChanged`) names the state found, and nothing was written. Read the job again, and its history
(below) if you need to know who moved it, then decide whether a retry is still wanted.

<br>

## Who changed this job, and why

Every operator control records who ran it, in the job's history: a retry, a cancel, a pause or resume of
its parent's batch, a replay, a reschedule, a priority change, a pause, resume, or delete of the job itself,
and, for a schedule, a deactivate, activate, delete, or skip of its missed fires. Read it with:

```bash
flywheel jobs history <job-id>             # WHEN (UTC), ACTION, ACTOR, SOURCE, REASON — newest first
flywheel jobs history <job-id> --json      # the entries in full, details included
```

or `ListAudit(ctx, db, ListAuditParams{TargetType: AuditTargetJob, TargetID: id})` in code (a schedule's
history is `AuditTargetPeriodic` and its slug). An entry holds when the control ran, what it did, the actor
(`user`, `agent`, or `system` — `system` when the caller set none with `WithActor`), the source (`cli` for
the CLI's own commands, which take `--reason` and record the operating-system user), the reason, the
request id, and details: the state the job changed from, and the options the call used. The history
outlives the job, so a job retention has pruned still has one.

**A control fails with a missing `job_audit` relation.** Every control writes the table, so this release
was deployed before its migration ran. Migrate (`flywheel migrate`, or, on a host-owned schema, the new
schema files applied with your migration tool, as
[`INTEGRATING.md`](INTEGRATING.md#upgrading-an-existing-database) describes), then run the control again:
the failed call changed nothing. A Scheduler with `AuditRetention` set refuses to start
with `ErrSchemaOutdated` naming `job_audit (table)` for the same reason.

**The history grows by one entry per changed job.** Set `SchedulerConfig.AuditRetention` to bound it (see
[Bounded retention](#bounded-retention)).

<br>

## Holding, moving, or deleting one job

Five controls change one job in place, by its id, and keep its id and its history:

```bash
flywheel jobs reschedule <job-id> --at 2026-01-02T09:00:00Z --reason "after the vendor window"
flywheel jobs priority <job-id> 10 --reason "customer waiting"   # at least 1; lower runs first
flywheel jobs pause <job-id> --reason "hold for review"          # no runner claims it
flywheel jobs resume <job-id> --reason "reviewed"                # available again, at its scheduled time
flywheel jobs delete <job-id> --reason "a test job"              # a finished job, with its runs
```

In code they are `RescheduleJob`, `SetJobPriority`, `PauseJob`, `ResumeJob`, and `DeleteJob`. Each one that
changes the job records an entry in its history (`flywheel jobs history <job-id>`). One that finds nothing
to change — pausing a paused job, resuming one that isn't paused, the priority it already has — changes
nothing and records nothing.

- **Refused with `flywheel: job is running` (`ErrJobRunning`).** None of them touches a running job: its row
  belongs to the attempt in flight. Wait for the attempt to finish, or cancel the job
  (`flywheel jobs cancel`), after which it can be retried or deleted.
- **Refused with `flywheel: job has already reached a terminal state` (`ErrJobTerminal`).** The job has
  finished, so there is nothing to move, reprioritize, hold, or release. Retry it with `--force` to run it
  again, or delete it.
- **`delete` refused with `flywheel: job has not reached a terminal state` (`ErrJobNotTerminal`).** Only a
  finished job is deleted. Cancel it first, then delete it.
- **A resumed job isn't claimed yet.** `resume` keeps the job's `scheduled_at`, so a job paused while
  deferred runs at its time, not at once. Reschedule it to the current time to run it now.
- **What a delete removes.** The job, its runs, and their finish-log entries, in the order `flywheel prune`
  deletes them. Its history stays, with the delete in it. Its children keep their `parent_job_id`, and a
  fan-in barrier it declared and had not fired goes with it, so that barrier never fires.

<br>

## A large recovery

When an outage discards thousands of jobs, replay them with a previewed bulk retry: count what the filter
matches, then apply exactly that, spread over a window so the recovered dependency is not hit at once.

**1. Preview.** A dry run changes nothing and reports what the retry would do:

```go
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: "replay the payments outage"})
spec := flywheel.BulkSpec{
    Query: flywheel.JobQuery{
        Kinds:         []string{"charge_card"},
        States:        []flywheel.JobState{flywheel.StateDiscarded},
        FinalizedFrom: outageStart,
        FinalizedTo:   outageEnd,
        ErrorClasses:  []flywheel.ErrorClass{flywheel.ErrorTransient},
    },
    Action: flywheel.BulkRetry,
    Retry:  flywheel.RetryOpts{Force: true, ResetAttempts: true, Budget: 3},
    DryRun: true,
}
preview, err := flywheel.BulkJobs(ctx, db, spec)
```

- **`Matched` and `Changed`** are how many jobs the filter matched and how many the retry would return to
  `available`; `ByState`, `ByKind`, and the `Sample` show what they are. Check them before going on.
- **`Skipped`** names what the retry leaves alone: `running` jobs are still in flight, a cancelled one
  among them while its cancelled attempt still runs; `active_key` jobs share a `UniqueActiveKey` that
  another live job holds, and run once that job finishes.
- **`MatchedCapped`** means more jobs matched than `MaxJobs` (10,000 by default). Narrow the filter, a
  tighter window or one kind, rather than raising `MaxJobs` toward its 100,000 ceiling: a smaller
  operation is easier to check and to undo.
- **Over HTTP** the preview is `POST /v1/bulk/retry/preview`, with the spec as its body and the same
  answer:

  ```bash
  curl -sX POST "$OPS/v1/bulk/retry/preview" -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' -d '{
      "query": {"kinds": ["charge_card"], "states": ["discarded"], "error_classes": ["transient"],
                "finalized_from": "2026-12-21T09:00:00Z", "finalized_to": "2026-12-21T10:30:00Z"},
      "retry": {"force": true, "reset_attempts": true, "budget": 3}}'
  ```
- **A slow preview** is a filter rare along the id order. A dry run reads every match, and without the
  explorer index for its field (`ExplorerIndexSet`; `jobs_explore_kind` for a kind) it walks the primary key
  to find them: at a million jobs, 1.2 s without the kind index and 0.25 s with it for a 1% kind
  ([measured](BENCHMARKS.md#bulk-controls-by-filter-a-dry-run-and-an-apply-at-1000000-jobs)).

**2. Apply, pinned to the preview.**

```go
spec.DryRun = false
spec.MaxJobs = int(preview.Matched) // never more than the preview counted
spec.MaxID = preview.ResumeAfter    // never a job enqueued since
spec.OperationID = incidentID       // on every entry the run writes
spec.Stagger = 15 * time.Minute     // the cohort arrives over fifteen minutes
res, err := flywheel.BulkJobs(ctx, db, spec)
```

Over HTTP it is `POST /v1/bulk/retry` with the preview's body, a reason, and the pins: `max_jobs` is the
preview's `matched` (4,210 here), and `max_id` its `resume_after`. An `Idempotency-Key` header becomes the
operation id:

```bash
curl -sX POST "$OPS/v1/bulk/retry" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -H "Idempotency-Key: $INCIDENT_ID" -d '{
    "reason": "replay the payments outage",
    "query": {"kinds": ["charge_card"], "states": ["discarded"], "error_classes": ["transient"],
              "finalized_from": "2026-12-21T09:00:00Z", "finalized_to": "2026-12-21T10:30:00Z"},
    "retry": {"force": true, "reset_attempts": true, "budget": 3},
    "max_jobs": 4210, "max_id": "<resume_after from the preview>", "stagger": "15m"}'
```

- **`ErrBulkTooLarge`, nothing changed.** The selection grew since the preview: a job at or below the
  ceiling moved into the filter. Preview again, and apply what the new preview counts.
- **`ErrBulkTooLarge`, some changed.** The selection grew past `MaxJobs` while the run walked it. The
  batches it committed stay, and `res.ResumeAfter` is where it stopped: preview again with `After` set to
  it, then apply the rest the same way. Over HTTP both are `400 bulk_too_large`, with the result beside the
  error: `changed` says which.
- **Each retried job records the operation.** Its history holds a `retried` entry with `via: bulk` and the
  `operation_id`, under the operator who ran it (`flywheel jobs history <job-id>`; `ListAudit` with
  `Actions: []AuditAction{AuditRetried}` reads them across jobs).
- **Locks.** Each batch locks its jobs until it commits, 30–70 ms at the default 500, and a finalize of
  one of them waits that long. Lower `BatchSize` if that matters more than the run's length.

Without `Retry.Force` a bulk retry changes only waiting jobs, and every finished job is skipped as
`terminal`. `ReplayByParent` replays one parent's children instead, and `Replay` a kind or a failure
window with no preview.

<br>

## Resuming an interrupted bulk run

A `BulkJobs` call whose context ends between batches, on a deploy, a timeout, or a cancelled request,
returns what it did so far with an error wrapping the context's:

```
flywheel: bulk retry cancelled after 3000 changed: context deadline exceeded
```

Its committed batches stay, each with its entries; the batch in flight rolled back whole, entries and all.
`Done` is false, and `ResumeAfter` is the last job id the run passed.

- **Continue with the same spec and `After` set to `ResumeAfter`.** The run picks up past that id, and no
  job is repeated or skipped. Keep `MaxID` as it was: the resumed run counts only the jobs past `After`.
- **Keep `ResumeAfter` where the next attempt can read it.** The call returns it only when it returns, so
  the process running the operation records it with the operation id before it exits.
- **Any failure returns the same partial result.** A database error or an audit hook's error ends the run
  the same way, `Done` false and `ResumeAfter` the last committed batch's end: fix the cause, then resume.
- **`Done` true** means the walk reached the end of the selection, and nothing is left to do.
- **Over HTTP**, a run the server's write timeout cuts short answers `504 timeout` with its `result` beside
  the error, and a failure answers its own code the same way. Send the same body again with `"after"` set to
  `result.resume_after`. The server never retries a bulk run itself, and a client that dropped its
  connection does not stop one: the run went on, and its entries, under its operation id, say how far.

<br>

## Pausing a queue

Pause a queue when what its jobs call is down — a provider outage, a downstream migration — and its jobs
should wait rather than spend their retries:

```bash
flywheel queues pause mail --reason "provider outage"   # every runner stops claiming it
flywheel queues                                         # PAUSED yes, with BY and REASON
flywheel queues resume mail --reason "provider is back"  # claimed again
```

Over HTTP they are `POST /v1/queues/{queue}/pause` and `/resume`, and `GET /v1/queues`:

```bash
curl -sX POST "$OPS/v1/queues/mail/pause" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"reason": "provider outage"}'   # 204
```

In code they are `PauseQueue`, `ResumeQueue`, and `ListQueues`. Each pause and resume records who ran it
and why in the history (`ListAudit` with `AuditTargetQueue` and the queue's name). Pausing a paused queue,
or resuming one that isn't paused, changes nothing and records nothing. A queue no job has used yet can be
paused, and stays paused for the jobs that arrive.

- **What stops, and when.** Every runner reads the paused set once per `RunnerConfig.QueueStateRefresh`
  (five seconds by default) and leaves a paused queue out of its claims, so a pause holds on every runner
  within one refresh, and a resume takes as long. A runner whose every queue is paused claims nothing and
  holds no slot and no limiter permit.
- **What keeps running.** An attempt already running on the queue finishes: a pause holds the queue, it
  does not drain it. The queue's jobs keep their states, and its depth grows as producers enqueue. To hold
  one job, use `flywheel jobs pause`; to stop a running one, `flywheel jobs cancel`.
- **`RunUntilIdle` waits.** A paused queue's jobs are unfinished work, so `RunUntilIdle` waits for the
  resume while the queue holds jobs. It returns once nothing is pending anywhere.
- **A runner logs `jobs: queue state refresh failed; keeping the last paused set`.** It could not read
  `job_queues`, so it keeps the paused set it last read, and warns once per run of failures; a runner that
  has never read the set claims every queue. The read recovers on its own once the database answers.
- **A runner refuses to start with `ErrSchemaOutdated` naming `job_queues (table)`.** The release was
  deployed before its migration. Migrate (`flywheel migrate`, or, on a host-owned schema, the new schema
  files applied with your migration tool, as
  [`INTEGRATING.md`](INTEGRATING.md#upgrading-an-existing-database) describes). A host that
  cannot migrate first sets `QueueStateRefresh` negative, which turns the check off, and queue pause with
  it.
- **During a rolling deploy** a runner of a release without queue pause still claims a paused queue's
  jobs. Pause a queue once the deploy has replaced those runners.

<br>

## Lowering a limit during an incident

When a vendor throttles you or a downstream is drowning, lower the limit rather than stopping the work. A
shared `DBLimiter`'s budget and a queue's concurrency both change at runtime, with no deploy:

```bash
flywheel limits                                                    # each limiter's tokens, holds, and overrides
flywheel limits set provider:x --max-concurrent 2 --reason "vendor throttling"
flywheel queues concurrency exports 3 --reason "downstream drowning"
```

In code they are `SetLimiterBudget` and `SetQueueConcurrency`; each change records one `limits_set` entry in
the history (`ListAudit` with `AuditTargetLimiter` and the resource, or `AuditTargetQueue` and the queue),
with the limit before and after.

- **Which lever.** The limiter is the fleet-wide gate: an override applies to every process sharing the
  database, on its next `Acquire`. A queue's cap applies to each runner serving the queue on its own, so ten
  runners at a cap of 2 still run twenty jobs; reach for it when one runner's slots are the problem.
- **How fast each lands.** An override binds the next `Acquire` against the resource. A queue cap binds
  each runner within one `RunnerConfig.QueueStateRefresh` (five seconds by default), even while every slot
  is busy. A runner with `QueueStateRefresh` negative never reads a cap.
- **Why nothing running stops.** A lower limit holds back new work only. A `--max-concurrent` below what
  is held grants nothing until enough holds are released or expire; a queue cap below what a runner runs
  claims nothing until its running jobs finish. To stop a job, cancel it; to stop a queue, pause it. An
  override is 1 or more: zero is refused, since in a limiter's config zero means "no cap".
- **What can be overridden.** `--rate` applies only to a limiter configured with an `Interval`, and
  `--max-concurrent` only to one configured with a `HoldTTL`; `--burst` always applies. The resource must
  appear in `flywheel limits`: a limiter creates its row on its first `Acquire`.
- **Clear it when the incident ends.** An override outlives the incident until someone clears it:
  `flywheel limits set provider:x --max-concurrent none` (each flag left out keeps its override), and
  `flywheel queues concurrency exports none`. `flywheel limits` and `flywheel queues --json`
  (`max_concurrency`) show what is still set, and the history shows who set it.

<br>

## Draining a node

Drain a node to retire a host, or to take a bad build out of service, without killing its jobs mid-run.
The node must register itself (`NodeConfig.RegistryInterval`):

```bash
flywheel nodes                                          # its ID, among the nodes that have not stopped
flywheel nodes drain <node-id> --reason "retire host"
flywheel nodes                                          # STATE draining, then drained
```

In code it is `RequestDrain`, recorded in the history (`ListAudit` with `AuditTargetNode` and the node's
id). Within one heartbeat the node stops every runner's claims and reports `draining`; once its jobs in
flight finish it reports `drained`. It keeps running — its health server answers, its Scheduler keeps
ticking, and it keeps heartbeating — until you stop it. A stopped runner cannot restart, so a drained node
takes work again only after a restart; until then its `AddRunner` refuses with `ErrNodeDraining`, and the
runners the host added before the drain are drained with the rest. A drain already requested changes
nothing; a stopped or unknown node is refused with `flywheel: node not found` (`ErrNodeNotFound`).

A node with `RegistryInterval` set refuses to start with `ErrSchemaOutdated` naming `job_nodes (table)`
until the table exists: migrate first, as for `job_queues` above.

<br>

## Symptom: a node is stale

`flywheel nodes` shows `stale` (`NodeInfo.Stale`) for a node that has not stopped and has not heartbeated
within `ListNodesParams.StaleAfter`, a minute by default:

- **The process died.** A killed or crashed process writes no stop time, so its row stays as it last
  heartbeated. The lease sweep reclaims its jobs in flight, as after any crash. Nothing else is needed:
  retention prunes the row, below.
- **The heartbeat stalled.** A node logs `flywheel: node registry heartbeat failed` when a heartbeat
  write fails, and tries again at the next beat; while its database is out of reach it reads stale. Its
  runners keep working meanwhile: the registry never stops a node.
- **The interval is too long.** A `RegistryInterval` at or above `StaleAfter` makes a healthy node read
  stale between beats. Keep it well below; see [TUNING](TUNING.md#queue-pause-and-the-node-registry).
- **The clocks disagree (SQLite, or a clock attached to the context).** On PostgreSQL a node's heartbeat
  and `ListNodes`' judgment both use the database's `now()`, so skew between hosts plays no part. On SQLite,
  or with a clock attached to either side's context (`clock.WithClock`), the heartbeat is stamped by the
  node's clock and judged by the reader's, so a reader whose clock runs ahead of the node's by more than
  `StaleAfter` sees it stale.

**How long node rows are kept.** A registering Node that runs a Scheduler deletes the rows of nodes whose
last heartbeat is older than `SchedulerConfig.NodeRetention` (7 days by default), at start and then
hourly. A Node without a Scheduler prunes nothing, so the setting on the node that runs your Scheduler
governs the fleet. A stale node stays listed until then; `flywheel nodes --stopped-since 24h` also lists
the nodes that stopped in the last day, as far back as retention keeps them.

<br>

## Symptom: `jobs: wake-up notify failed`

A hub with `WakeupsOpts.Notify` could not send the notifications that carry its wakes to other sessions, and
dropped them. Pick-up falls back to polling: every job is still claimed, by a runner in another process at its
next `PollInterval`, and the runners in the process that committed were woken directly anyway. Nothing was lost,
and the commit that woke succeeded.

The line is logged at warn when a failure streak starts, then at most once a minute while it lasts:

| Field | Meaning |
|---|---|
| `dropped_wakes` | the queues whose notification was dropped since the last line |
| `retry_in` | how long until the notifier tries again: a second after the first failure, doubling to thirty, back to none after a send succeeds |
| `error` | the failure; a line logged while the notifier waits to retry has none |

What to check:

- **Its connection.** The notifier keeps one connection it borrowed from `WakeupsOpts.DB`. A pool at its size
  limit cannot lend it: size the pool one connection larger than its other users need. A restart, a failover,
  or a `pg_terminate_backend` ends it, and the notifier connects again by itself; the streak ends with the first
  send that succeeds.
- **The notification queue.** A send fails at its commit when the server's notification queue is full, which
  happens when a session has run `LISTEN` and stopped reading. `SELECT pg_notification_queue_usage()` shows how
  full it is; find the session in `pg_stat_activity` and end it. This is why the notifier never sends from your
  transaction: there, the full queue would fail your commit instead.
- **The database itself.** Each send is bounded by five seconds, from borrowing the connection to the commit;
  a database too slow for that is slow for every other statement too, and the symptoms above apply first.

<br>

## Symptom: `jobs: wake-up listener received no probe`

A hub with `WakeupsOpts.Listen` ran `LISTEN` on its connection, sent itself a probe notification through
`WakeupsOpts.DB`, and did not hear it back within five seconds. A connection that cannot hear its own probe
cannot hear the other processes' wake-ups either, so the hub closed it, and tries again every five minutes. A
Node's `/readyz` adds `wake-up listener: polling only` below its verdict, and stays 200. Pick-up falls back to
polling: a job committed in another process is claimed at the runner's next `PollInterval`, so if you lengthened
the poll for listening, pick-up is now that slow. Nothing is lost.

The line is logged at warn once, when the misses start, and again only after a probe has come back:

| Field | Meaning |
|---|---|
| `channel` | the channel it listened on: `flywheel`, or `flywheel_<schema>` outside `public` |
| `retry_in` | how long until it tries a connection again: five minutes |

What to check:

- **A transaction-mode connection pooler,** such as PgBouncer with `pool_mode = transaction`. It hands each
  transaction whichever server connection is free: `LISTEN` registers on one, the notifications go to that one,
  and your client is on another by then. Give the hub a `DB` that reaches the server directly, or through a
  session-mode pool: it borrows one connection from it to listen on, so a small pool of its own on the server's
  own address is enough, while the rest of the process keeps the pooler. The notifier works either way.
- **A proxy that drops asynchronous messages** between the process and the server: the same fix.

<br>

## Symptom: the listener keeps reconnecting

`jobs: wake-up listener lost its connection; reconnecting`, at warn. The hub's listening connection ended, or it
could not borrow one, read its schema, run `LISTEN`, or get an answer to `SELECT 1` after a minute without a
notification. It waits 100 milliseconds, doubling to 30 seconds, jittered, and tries again. The wait goes back to
100 milliseconds only once a new connection's probe has come back, so a connection that drops as soon as it opens
does not retry in a tight loop. Every connect wakes every runner on the hub once, so a job committed while it was
down waits for no poll; until then, the runners poll. A Node's `/readyz` adds `wake-up listener: reconnecting`
below its verdict, and stays 200.

The line is logged when a streak starts, then at most once a minute while it lasts, and the streak ends with
`jobs: wake-up listener listening`:

| Field | Meaning |
|---|---|
| `error` | the failure: a borrow that timed out, a connection the server ended, a statement that failed |
| `retry_in` | how long until the next attempt |
| `reconnects` | the attempts that failed in this streak |

What to check:

- **One streak around a restart, a failover, or a `pg_terminate_backend`** is the listener doing its job.
- **Its pool.** The listener keeps one connection of `WakeupsOpts.DB` out of the pool while it listens: a pool at
  its size limit cannot lend it, and `error` names a borrow that timed out. Size the pool one connection larger,
  two with `Notify`.
- **A standby.** `LISTEN` cannot run during recovery: a `DB` that can reach a standby fails with
  `cannot execute LISTEN during recovery`. Point it at the primary (`target_session_attrs=read-write`).
- **Something that cuts idle connections.** A connection that hears nothing for a minute is checked with
  `SELECT 1`, and `error` then begins `check the idle connection`. A proxy, NAT gateway or firewall that drops an
  idle TCP connection after a minute or two shows up as one such line every few minutes: raise its idle timeout,
  or turn on TCP keepalives for the listener's pool.

**`jobs: wake-up listener unavailable; polling only`** is logged once, at warn, when `Listen` runs where it
cannot: on SQLite, which has no `LISTEN`, or over a `database/sql` driver other than pgx's (`reason` says which).
The hub does not try again, `/readyz` adds `wake-up listener: unavailable`, and the runners poll as they would
without it. On SQLite, drop `Listen`: one process owns the database, and its hub already wakes its runners. On
PostgreSQL, give the hub a `DB` on pgx: `pgxexec.Wrap`, or `WrapSQL` over a `*sql.DB` opened with
`github.com/jackc/pgx/v5/stdlib`.

<br>

## Symptom: jobs deferred or discarded as `jobs: unknown job kind`

A runner that claims a job of a kind its `Registry` does not register runs nothing. While the job is
younger than `RunnerConfig.UnknownKindGrace` (15 minutes from its enqueue by default) it defers the job,
a snooze that spends none of its retry budget, for a runner that does register the kind; past the window
it discards the job. Each deferral is due again after one second, doubling per claim up to a minute, so a
job no runner registers writes at most 21 `job_runs` rows over the default window. The README's
**Rolling deploys and new job kinds** covers the mechanism and how to ship a new kind.

**Log lines.**

| Line | Level | Meaning |
|---|---|---|
| `jobs: deferring jobs of a kind this runner does not register` | warn | this runner handed a job back, logged once per kind per runner, and again if the kind is still being deferred once the grace has passed since — fields `kind`, `job_id`, `queue`, `grace`, and `discard_at`, when that job is discarded if nothing runs it first |
| `jobs: discarded a job of a kind this runner does not register` | error | a job outlived the window, or the grace is disabled, and was discarded: enqueued work lost — fields `kind`, `job_id`, `queue`, `attempt`, `grace`, `age` |

**The warn during a deploy is expected.** A runner of the old release is handing back work for the new
one. Nothing is needed unless discards follow.

**Deferrals that persist past the deploy, or any discard, mean no runner registers the kind.** Check
that the worker is `Register`ed in the release that should run it; that a runner of that release polls
the job's queue and serves its executor class (or sets `ClaimAnyClass`); and that the release was not
rolled back. A mistyped kind from `flywheel enqueue` lands here too.

**Find the deferrals in a window.** Go through the finish log, since `job_runs.finished_at` is not
indexed:

```sql
SELECT r.kind, r.queue, count(*) AS deferrals, count(DISTINCT r.job_id) AS jobs
FROM job_run_finishes f JOIN job_runs r ON r.id = f.run_id
WHERE f.finished_at >= $1 AND f.finished_at < $2
  AND r.outcome = 'snooze' AND r.error_message = 'jobs: unknown job kind'
GROUP BY r.kind, r.queue
ORDER BY deferrals DESC;
```

A deferral is otherwise an ordinary snooze: it counts in `flywheel_jobs_finished_total{outcome="snooze"}`,
and the deferred job in `flywheel_queue_jobs{state="scheduled"}`, not as ready work. `CountActiveByKind`
shows how many jobs of the kind are still waiting. A discarded job shows in `flywheel status` and
`RecentFailures` with the error `jobs: unknown job kind`.

**Recovery.** Fix the cause, then replay what was discarded. A plain replay is enough: deferrals spend no
attempts, so a discarded job keeps all of its headroom but the one attempt its discard used, and
`ResetAttempts` with no `Budget` would add `max_attempts`, which every deferral raised, on top.

```go
res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
    Kinds:       []string{"the_kind"},
    FailedSince: incidentStart,
})
```

Replay only once a runner that registers the kind polls its queue. A replayed job keeps its enqueue time,
so it is already past its window, and a runner without the kind discards it again at once.

<br>

## Bounded retention

Terminal jobs (and their `job_runs`) accumulate forever unless retention is enabled. Without it the
tables grow without bound.

**Enabling it.** Set `SchedulerConfig.RetentionMaxAge` to the age past which a *finalized* job may be
deleted. Zero (the default) disables retention entirely — no surprise deletes for a consumer that never
asked for them. The prune runs on `RetentionInterval` (one hour by default) in bounded batches.

Retention keeps the control history: a pruned job's `job_audit` entries stay, and
`SchedulerConfig.AuditRetention` gives them a window of their own (zero keeps every entry); set alone, it
turns the retention pass on for the history only.

**Choosing the window.** Retention deletes jobs finalized *longer ago than* the window — not jobs
created that long ago. The window is a function of how long you need the audit trail (`job_runs`) and
the terminal job rows for debugging, replay, or compliance, not of throughput. A 30-day window keeps a
month of history; a 2-minute window (used in load tests) keeps almost nothing. The window also bounds
`UniqueKey`: a key collides only with a job whose row exists, so pruning a job frees its key, and a later
insert with that key runs the work again. A key that must refuse duplicates for longer than the window
has to be held where retention does not prune (see [`COOKBOOK.md`](COOKBOOK.md), recipe 1).

**Keeping some kinds or states longer.** One window for everything keeps every job as long as the longest
need. `SchedulerConfig.RetentionRules` keep the jobs a rule matches — a kind, a terminal state, or both —
for the rule's own `MaxAge`; `RetentionMaxAge` still applies to every job no rule matches, and the most
specific matching rule decides (kind and state, then kind, then state). A common pair: discarded jobs kept
90 days, because they are the ones an operator investigates, and a noisy kind kept a week. Rules need
`RetentionMaxAge` set; the Scheduler refuses them otherwise, and refuses a malformed rule, before it
starts. `flywheel prune --rule kind=<kind>,state=<state>,keep=<duration>` (repeatable) applies the same
rules once from the CLI.

**Before you change a window, look.** `flywheel retention --older-than 30d --rule state=discarded,keep=90d`
prints, for each rule and the default, the cutoff a prune would use now, the oldest finished job it keeps,
and how many jobs are due (`10000+` past ten thousand); `RetentionStatus` returns the same rows. Each job
counts once, under the rule that decides it. It reads a range per terminal state, so run it when you need
it rather than on a timer.

**Captured log lines go with their runs.** A job's run-log lines (`RunnerConfig.CaptureLogs`) are deleted
with its runs, before them, so a Scheduler with `RetentionMaxAge` set refuses to start without
`job_run_logs`, and lines never outlive the attempts they describe.

**Enabling it safely on an old database.** The *first* prune against a long-lived database that has
never had retention deletes its entire backlog of aged terminal jobs. The batching bounds each
transaction, so it will not take a table-wide lock or exhaust the bind-parameter ceiling — but it can
run for a long time and generate significant WAL clearing a large backlog. Enable it during a low-load
window the first time, and consider a tighter `RetentionBatchSize` and a `RetentionMaxBatches` ceiling
to bound the work each pass does. A pass that ends on its `RetentionMaxBatches` ceiling every tick is
logged, so "retention can never keep up with its window" is visible rather than silent.

**The host-FK caveat.** The runtime declares no foreign keys of its own, so retention deleting a
terminal job and its `job_runs` is safe. But if *your* schema declares a foreign key onto `job_runs.id`
(the natural key for correlating a side effect to the attempt that produced it — see
[`COOKBOOK.md`](COOKBOOK.md)), retention deleting that `job_runs` row will violate or cascade through
your constraint. Either exclude those rows from retention by keeping the window longer than your
correlation records live, or make your FK `ON DELETE SET NULL`. On SQLite specifically, a host FK is
enforced only when `foreign_keys` is on — which the pragma check warns about (see below).

<br>

## A truncated output

A run whose `output` reads `{"$truncated": true, "$bytes": …, "$head": "…"}` is an attempt whose worker
returned a `Result.Output` larger than the driver's `DriverOpts.MaxOutputBytes` (64 KiB of JSON by
default). The attempt finalized as it would have; only its record was cut. `$bytes` is the output's
marshaled size, and `$head` its first 1,024 bytes, a preview that usually ends mid-value.
`JobRunView.OutputTruncated` (`output_truncated`) is true for such a run, and `ChildOutputs` hands the
marker to a barrier continuation as that child's output.

- **A reader needs the result whole** (a continuation folds it, a dashboard shows it): raise
  `MaxOutputBytes` on the driver every runner and the scheduler share, or store the result in a table of
  your own and return its id. A raised cap applies to attempts finalized after it; an earlier attempt
  keeps its marker.
- **A command worker's captures.** The bundled command workers capture up to 64 KiB of stdout and of
  stderr, so an `ExecOutput` with both streams near that cap is over the default. Lower the worker's own
  `MaxOutputBytes`, or raise the driver's.

The error side has the same signals. `error_payload.truncated` (`JobRunView.ErrorTruncated`) means the
message was longer than 4,096 bytes, and `error_payload.message_bytes` says how long. A worker panic's
run keeps `error_payload.stack` (`JobRunView.ErrorStack`), the stack at the panic, while its
`error_message` stays `jobs: worker panicked: <value>`.

<br>

## The scheduler elects a leader

Run as many schedulers as your deployment wants: a scheduler on every replica, two `flywheel serve`
processes, a rolling deploy's overlap. Schedulers on one database elect a leader through a lease, a row of
`job_leaders` timed by the database's clock, and only the leader runs the periodic tick, the lease sweep,
retention, the queue-health pulse, the stats rollup, the queue samples, the reconcile of declared
periodics, and the prune of old node rows. The others stand by and do none of it. Every scheduler still
applies its declared periodics when it starts. [`CONTRACT.md`](CONTRACT.md) states the guarantees.

**Who leads.**

- `flywheel status` prints a `leader:` line, the process's host and pid, the fence, and when the lease
  runs out, and the JSON form carries it as `scheduler_leader`. `flywheel serve` registers no node, so
  this is where to look for it.
- `SchedulerLeader(ctx, db)` returns the same lease from code.
- `flywheel nodes`, and `ListNodes`, mark the leading node with `leader` (`NodeInfo.Leader`): a
  registering `Node`'s scheduler campaigns under the node's id.
- The row itself: `SELECT holder, executor_id, fence, renewed_at, expires_at FROM job_leaders WHERE
  name = 'scheduler'`.

**What a takeover looks like in the logs.** Each change of leadership is logged by the scheduler it
concerns, at warn, carrying the fence and the holder:

| Line | Meaning |
|---|---|
| `jobs: scheduler leadership gained` | This scheduler took the lease and leads from its next tick. |
| `jobs: scheduler leader stood down at its deadline` | Its renewals failed, or the process paused, for a lease less one renewal interval: it stopped acting before another could take over. |
| `jobs: scheduler leadership lost to another holder` | A renewal found the lease another scheduler's. |
| `jobs: scheduler leader fence check failed; standing down` | A pass found the lease another scheduler's: it wrote nothing. |
| `jobs: scheduler leadership resigned` (info) | Its `Run` returned, and it gave the lease up. |
| `jobs: scheduler lease renewal failed` / `leader election failed` | One renewal or campaign failed, usually the database; the next one retries. |

A stand-down followed by a gain on another process is a takeover working as designed. A stand-down every
few minutes on a healthy fleet means renewals are slow: check the database's latency, then
`LeaderRenewInterval`.

**How long a takeover takes** (the defaults: a 15 s lease, renewed and polled every 5 s):

- **A clean stop** (SIGTERM, a deploy): the leader resigns as it stops, and a standby takes over at its
  next poll, within 5 s.
- **A crash** (SIGKILL, a lost host): the lease runs out, then the next poll takes it: within about 20 s.
  The new leader's first sweep follows on its own cadence (30 s by default), so a crashed worker's jobs are
  reclaimed up to that much later than with a scheduler that never moved.
- **A frozen leader** (a long pause, a debugger, a starved host): it stands down at its own deadline,
  10 s after its last renewal, before its lease runs out. If it froze inside a transaction, PostgreSQL ends
  that session after one lease idle, and the takeover follows.

**Separating load.** Several `all` processes are safe and cost no more maintenance than one. To keep
scheduling off the nodes that run jobs, run those with `flywheel serve --role runner` (`runtime.role:
runner`) and one or two processes with `--role scheduler`; in code, leave `NodeConfig.Scheduler` nil on
the runner nodes, or give a `Node` a `Scheduler` and no runner. The role separates load; the election
already keeps the work single.

**One scheduler, restarted by a supervisor.** After a crash such a process waits out its own dead
predecessor's lease before it leads. `SchedulerConfig.Election: ElectionSole` removes the wait: its first
campaign takes the lease whatever its expiry and raises the fence, logging the usual `leadership gained`. A
predecessor still alive is deposed at its next pass. Leave it off wherever more than one scheduler runs on
the database: two would depose each other at each start, which reads in the logs as `leadership lost to
another holder` after every deploy or restart.

**Turning it off.** `SchedulerConfig.Election: ElectionOff` makes every scheduler run every activity, as
releases before the election did: two then double the sweep, retention and sampling. It exists to compare
the two, not for production.

**Before upgrading.** A release with the election needs `job_leaders`: run `flywheel migrate` (or
`Migrate`), or apply the new schema file with your migration tool, before you deploy it. A scheduler that
elects refuses to start without the table, with `ErrSchemaOutdated` naming it.

<br>

## Declared periodics come back

A scheduler with `SchedulerConfig.Periodics` set — `flywheel serve` declares its `schedules:` list this
way — re-creates a declared definition whose row goes missing, within `ReconcileInterval`
(`runtime.schedule_reconcile` in the CLI; one minute by default), and says so at warn:

```
jobs: declared periodic was missing and has been re-created slug=nightly-report kind=send_report next_run_at=…
```

That line means something removed a schedule out from under a running node: a restore from an older
snapshot, a database rebuilt under it, or a `DeletePeriodic` (`flywheel schedule rm`) of a slug that is
still declared. The re-created definition fires next at its first fire time after the re-creation; the
runs it missed while gone are not backfilled. To drop the runs a schedule missed for any other reason, an
outage say, see [Skipping fires a schedule missed](#skipping-fires-a-schedule-missed).

**Retiring a declared schedule.** Order matters:

1. Remove it from the declarations — `Periodics`, or the `schedules:` list — and deploy that to every
   node that runs a scheduler. During a rolling deploy, a node still running the old declarations
   re-creates the row.
2. Then delete the row with `DeletePeriodic` or `flywheel schedule rm`. `flywheel serve` also disables a
   schedule its file no longer names on its next start, which keeps the row and its history.

`flywheel schedule rm` warns when the slug is still declared in the config it loaded.

**Stopping a declared schedule.** Pause it, and say why: `PausePeriodic` (`flywheel schedule pause <slug>
--reason "provider outage"`) holds it through every restart, because no start, reconcile, or
`UpsertPeriodic` writes the pause. The pause records who paused it and the reason, which `flywheel
schedule ls` shows beside it, and writes a `paused` entry to the control history. Each start still applies
the declaration's kind, queue, args, and cadence to it, and says it found the schedule paused.
`ResumePeriodic` (`flywheel schedule resume <slug> --reason …`) releases it at its first fire time after
now; the fires it missed while paused are not run. `SetPeriodicActive(false)` (`flywheel schedule
disable`) is the declaration's switch instead: it holds while the scheduler runs — the reconcile only
inserts, and never re-activates — but the next start re-applies the declaration, `Active` included. To
turn a schedule off in code, declare it with `Active: false`, or remove it from the CLI's file. A schedule
fires only when it is active and not paused; `flywheel schedule ls` shows both.

**Running a schedule now.** When a run is needed before its next fire — the one a pause skipped, or a
re-run once a fix is in — trigger it: `TriggerPeriodic` (`flywheel schedule trigger <slug> --reason …`)
enqueues one job of the schedule's kind, args, and queue, due now, and prints its id. It works on a paused
or disabled schedule and leaves its pause and next fire alone, so the schedule stays stopped while the one
run goes through. `flywheel schedule history <slug>` lists the schedule's latest fires, scheduled and
manual, with how each job ended.

**`flywheel doctor`** compares the file with the database and reports, without failing the check:

```
  schedules:    4 declared (1 missing, 1 inactive, 1 differs)
    - nightly              exec  0 2 * * *
    - ping                 http  every 1m0s  [not in database: serve creates it]
    - sync                 shell every 24h0m0s  [inactive: serve re-activates it on start]
    - deps                 mage  every 24h0m0s  [differs (schedule, policy): serve updates it on start]
  undeclared:   1 active (legacy): serve disables it on start
```

`differs` names what the file and the row disagree on: `kind`, `schedule` (the cron or the interval),
`queue`, and `policy`, any of `overlap`, `catch_up`, and `max_catch_up` (a key the file leaves out counts as
its default).

**Log lines.**

| Line | Level | Meaning |
|---|---|---|
| `jobs: declared periodic was missing and has been re-created` | warn | a declared definition's row was gone and this scheduler re-created it — fields `slug`, `kind`, `next_run_at` |
| `jobs: declared periodic apply failed` | error | `Run` could not apply some declarations at start (`pending` says how many); they are retried every `retry_in` until they land — the reconcile cadence, or a minute with the pass off. Meanwhile the reconcile keeps every other declared definition present |
| `jobs: declared periodics applied` | info | the retry landed every declaration |
| `jobs: declared periodic is paused` | info | a start applied a declaration to a schedule an operator paused; it stays paused, and fires nothing, until `ResumePeriodic` — fields `slug`, `paused_at`, and `paused_by_type`, the kind of actor who paused it. Logged once per start for each |
| `jobs: periodic reconcile failed` | error | a reconcile pass hit a database error; the next pass retries |
| `jobs: periodic fire skipped` | debug | a schedule's policy skipped one of its buckets: `reason` `overlap` when its previous fire was still live (`OverlapSkip`), `catch-up` when its newest bucket was later than the grace (`CatchUpNone`) — fields `slug`, `bucket`, `reason`. See [Skipping fires a schedule missed](#skipping-fires-a-schedule-missed) |

**A host-owned schema without `idx_job_periodics_slug`.** The re-creation inserts once because the slug
is unique. Without the index, two schedulers re-creating the same slug at the same moment can both
insert; their fires still collapse on the bucketed unique key, but the extra row stays. `InspectIndexes`
reports the missing index.

<br>

## Skipping fires a schedule missed

After an outage a schedule fires the buckets it missed, as its catch-up policy says: the most recent ones,
up to `MaxCatchUp` (or `BackfillCap`, 10), with `CatchUpMissed`, the default; the newest alone with
`CatchUpLatest`; and with `CatchUpNone`, nothing, unless the newest is barely late. When a schedule's
backlog should not run (the reports it would send are stale, or the service it calls is not ready for a
burst), skip it:

```bash
flywheel schedule skip nightly-report --reason "the outage's reports are stale"
# skipped missed fires of nightly-report; next fire 2026-12-19T02:00:00Z
```

`SkipMissedFires(ctx, db, slug)` does the same in code. It moves the schedule's next fire to its first
fire time after now, on its own schedule, as a resume does, and writes a `fires_skipped` entry to its
history with who skipped it, the reason, and the next fire before and after (`from`, `to`). A paused
schedule stays paused, with its next fire moved. A schedule whose next fire is already ahead is left alone,
and nothing is recorded. Jobs already enqueued are not touched: cancel them to stop them.

**Skip before the scheduler catches up.** A running scheduler fires a due schedule within a tick, so run
the skip while no scheduler runs, or pause the schedule first: a resume, too, moves the next fire past now
without running what was missed. A schedule that should never replay what it missed wants a catch-up
policy instead (`catch_up: none` or `latest` in `flywheel.yaml`, `CatchUp` in code), and one that should
never run twice at once wants `overlap: skip`
([Overlap and catch-up](../README.md#overlap-and-catch-up)).

**Reading the skips.** Each bucket a policy skips is logged at debug as `jobs: periodic fire skipped`, with
`slug`, `bucket`, and `reason`. A steady run of `overlap` for one schedule means its jobs take longer than
its interval: widen the interval, or make the work faster. A `catch-up` after a restart is the policy doing
its job. Under `OverlapSkip` a manual run is refused while a fire is live:
`flywheel schedule trigger` fails with `jobs: already enqueued`, and `TriggerPeriodic`'s
`*AlreadyEnqueuedError` names the live job.

<br>

## Stats and the upgrade that brings them

The analytics surface — the `job_runs` columns, `job_run_finishes`, `job_stats_hourly`, `jobs_finished` —
is documented for consumers in [`INTEGRATING.md`](INTEGRATING.md). Operating it comes down to a handful of
signals.

**Deploying a release that changes the schema.** Migrate first, then deploy: `flywheel migrate
--concurrently --lock-timeout 5s` (library-owned), or the new schema files applied with your migration
tool, then `InstallStorageParameters` and `InstallIndexesWithOptions` with `Concurrently` (host-owned) —
the runbook is [Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database). A binary deployed before
the migration does not run half-working: it stops at startup with

```
jobs: runner schema check: flywheel: database schema is older than this binary: missing job_runs.kind, …;
migrate before deploying this binary: …
```

and claims nothing. Migrate and restart it. A binary of the previous release is fine against the migrated
schema, so the rollback is a redeploy.

**`flywheel doctor` after an upgrade** reports what the migration added, index parity, and the rollup's
lag:

```
  schema:       upgraded (added job_runs.kind, …, job_stats_progress (table))
  indexes:      in sync
  stats:        rolled up through 2026-10-03T14:00:00Z (lag 1h2m)
```

A lag of about an hour is normal — an hour closes, then waits out the grace. A lag growing past a few
hours means the rollup is not running (no Scheduler with `StatsRollupInterval`, or `runtime.stats_rollup`
negative) or is catching up.

**Log lines.**

| Line | Level | Meaning |
|---|---|---|
| `jobs: stats rollup catching up` | info | a pass stopped on `StatsMaxHoursPerPass` with closed hours left — normal on a first pass over history; a long `Stats` window answers `ErrStatsNotRolledUp` until it finishes |
| `jobs: stats rollup failed` | error | the pass hit a database error; the next tick retries it |
| `jobs: stats anomaly` | warn | a kind's duration regressed or its discards spiked, at its onset (`StatsAnomalyLog`) — fields `kind`, `signal`, `metric`, `recent`, `baseline`, `ratio` |
| `jobs: run is far slower than its kind's baseline` | warn | a running attempt passed `max(3 × p99, p99 + 1m)` for its kind, once per attempt; the heartbeat's `slow_running` counts them |

**`ErrStatsNotRolledUp`** from `Stats`/`StatsSeries` means the window would aggregate more than
`MaxRawSpan` (7 days) of raw runs: the rollup is off, or still catching up. Turn it on, wait, or
`flywheel stats rebuild --from … --to …` to catch up at once — a rebuild of only the recent hours also
rolls the ones between the rollup's progress and them, so it never leaves a gap. When the message names
`StatsRetention` instead, the window reaches back past the oldest hour the rollups keep: narrow it, or keep
rollups longer.

**Stats look short after an import or a late finish.** A run that finished in an hour after the rollup
closed it — a `SeedRun` import of history, a finalize that committed more than `StatsRollupGrace` after its
finish, or, on SQLite or with a clock attached to the context, a node whose clock ran more than the grace
behind — is in the raw data but not that hour's rollup. `flywheel stats rebuild` over the affected range recounts
it; it refuses to shrink an hour retention has pruned (`--force` overrides). Runs an older release
finalized during a rolling deploy need nothing: the backfill that logs them re-rolls their hours.

**`flywheel prune` deleted fewer jobs than expected.** With the stats rollup on in its config it holds,
like the daemon's retention, for runs the rollup has not counted yet, and says so (`held for the stats
rollup`). Let the rollup catch up, or pass `--ignore-stats-rollup` if those hours' history does not
matter.

<br>

## Symptom: `Migrate` refuses an incompatible schema

The first `Migrate` on a database an earlier release installed, or one a host's migration tool built,
adopts it: it compares the runtime's tables with what the schema files build and records the files whose
tables it already holds as applied, the first at least
([Adopting an existing database](DATABASE.md#adopting-an-existing-database)). When a column differs in a way
that changes how the runtime behaves, it stops instead, with `flywheel: N difference(s) between the database
schema and the runtime's that Migrate does not change in place:` and one line per column, such as
`jobs.metadata: type json, expected jsonb`. The error is a `SchemaIncompatibleError`; match it with
`errors.Is(err, flywheel.ErrSchemaIncompatible)`. `flywheel doctor` fails the same way when such a column
appears on a database that is already versioned.

**Nothing has changed.** `Migrate` refuses before its first statement, so no column was added and no version
recorded; a `flywheel serve` that runs it at start doesn't start. Fix every listed column, then run
`flywheel migrate` again: it adopts the database and prints `adopted: version N`, the last file it found
applied, then applies the rest. There is no option to
accept the difference, because each one is a real change in behavior. On PostgreSQL, run each fix in a
quiet moment, or with a `lock_timeout`: `ALTER COLUMN … TYPE` rewrites the table under an `ACCESS
EXCLUSIVE` lock.

| Found | Fix (PostgreSQL) |
|---|---|
| `type json, expected jsonb` | `ALTER TABLE jobs ALTER COLUMN metadata DROP DEFAULT; ALTER TABLE jobs ALTER COLUMN metadata TYPE jsonb USING metadata::jsonb; ALTER TABLE jobs ALTER COLUMN metadata SET DEFAULT '{}';` (keep the column's own default, if it has one) |
| `type timestamp, expected timestamptz` | `ALTER TABLE jobs ALTER COLUMN scheduled_at TYPE timestamptz USING scheduled_at AT TIME ZONE 'UTC';`, naming the zone the stored values were written in |
| `type timestamptz(3), expected timestamptz` | `ALTER TABLE … ALTER COLUMN … TYPE timestamptz;` |
| `type int4, expected int8` | `ALTER TABLE … ALTER COLUMN … TYPE bigint;` |
| `type varchar(n), expected text` | `ALTER TABLE … ALTER COLUMN … TYPE text;` |
| `type uuid, expected text` on one of `jobs.id`, `job_runs.id`, `job_runs.job_id`, `job_run_finishes.run_id` | make all four `uuid`, or all four `text` (`ALTER … TYPE text`): the runtime joins them to one another |
| `default …, expected …` | `ALTER TABLE … ALTER COLUMN … SET DEFAULT <expected>;`, or `DROP DEFAULT` where the expected is `none` |
| `nullability NULL, expected NOT NULL` | backfill the `NULL`s, then `ALTER TABLE … ALTER COLUMN … SET NOT NULL;` |
| `nullability NOT NULL, expected NULL` | `ALTER TABLE … ALTER COLUMN … DROP NOT NULL;` |
| `primary key …, expected (…)` | restore the expected primary key; keep yours as a unique index if you need it |
| `jobs.kind: missing (…)` | add the column with a default, fill it, and drop the default only if the expected definition has none |

**On SQLite**, a column's type can't be changed in place. Rebuild the table: create it under a new name with
the expected definition (the first expected catalog, `internal/core/catalogs/sqlite/0001_baseline.json`,
lists it), copy the rows, drop the old table, rename the new one, and re-run `Migrate` to restore its
indexes. Do it with every process stopped.

**What is safe to leave.** A difference the runtime works with unchanged never stops `Migrate`: a `uuid` id
column, `varchar` where the runtime declares `text`, a default on a column the runtime always writes, and on
SQLite a type with the same affinity, such as `BOOLEAN`. `flywheel doctor` lists them under `differences:`
as information, and `InspectSchemaWithOptions` with `Strict` reports them with `Compatible` set. Columns,
indexes and constraints of your own on the runtime's tables are never reported.

<br>

## Embedder SQLite checklist

SQLite is a supported dialect, but the connection must be opened correctly or the serialized claim can
deadlock under load. The library verifies the pragmas at construction (`NewSQLiteDriver` logs a failure;
`NewSQLiteDriverWithOptions` returns `ErrSQLitePragma`), but it cannot set them for you — they are DSN
parameters on the connection you open.

**Import the driver you open the database with.** The library imports no SQLite driver, so a program
that uses it only with PostgreSQL links no SQLite engine. Your program imports the driver it passes to
`sql.Open` (the README's quickstart uses `github.com/glebarez/go-sqlite`), as it already does to open the
database.

**The exact DSN.** Open the connection with every one of these:

```
file:/path/to/app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_txlock=immediate
```

| Pragma | Why it is required |
|---|---|
| `journal_mode(WAL)` | Readers do not block the claim's writer. **Required for a file database.** An in-memory database cannot use WAL and is exempt from this one requirement. |
| `busy_timeout(5000)` | Absorbs the brief claim lock instead of failing immediately with `SQLITE_BUSY`. **Required.** |
| `synchronous(NORMAL)` | A committed outcome survives a crash. `OFF` risks losing committed job state on power loss and is **rejected**; `NORMAL` or `FULL` are safe. |
| `foreign_keys(1)` | A host foreign key onto `job_runs` is unenforced without it. The runtime declares none, so this is **warned about, not required** — set it if your schema has such an FK. |
| `_txlock=immediate` | The claim's write lock is taken up front. Without it the transaction starts deferred and can hit `SQLITE_BUSY` upgrading to a write mid-claim, even against a single writer. **Required.** It is a DSN parameter no `PRAGMA` reports, and the check runs through the executor, which can't read the DSN, so it neither sees the parameter nor warns when it is missing. |

**Confirm `_txlock=immediate` in your DSN yourself:** nothing checks it for you.

**The single-writer constraint.** SQLite serializes writers and has no `SKIP LOCKED`, so the runtime's
SQLite driver is correct only at `Concurrency: 1` — `NewRunner` enforces this with
`ErrSQLiteConcurrency`. Cap the connection pool to a single writer as well
(`sqlDB.SetMaxOpenConns(1)`): a second connection racing the claim is the exact contention `_txlock` and
the busy timeout exist to survive, and one writer removes it entirely. SQLite is for embedded,
single-process deployments; use PostgreSQL when you need concurrent claiming across processes.
