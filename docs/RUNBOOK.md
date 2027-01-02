<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Operational runbook

How to run the runtime in production and what to do when a signal moves. Every symptom below names the
metric or column that shows it and the specific lever that answers it. For the exactly-once guarantees
these procedures rest on, see [`CONTRACT.md`](CONTRACT.md); for sizing the knobs, [`TUNING.md`](TUNING.md).

**In a hurry?** To stop everything now, go to [Emergency stop](#emergency-stop). When a release is
mis-processing jobs, go to [Shipping a hotfix](#shipping-a-hotfix).

Most reads this runbook names (what is running, a job and its runs, a queue's depth, stats, error groups,
schedules, nodes, the control history) are also served as JSON over HTTP when your service mounts the
operator API, behind its own sign-in: see [`INTEGRATING.md`](INTEGRATING.md#the-operator-http-api). With its
writes turned on, so are the controls on jobs, queues, schedules, limits and nodes, recorded in the history
under the operator who ran them. Some calls have no route and need the CLI or Go, among them `GetRun`,
`RecentRunFinishes`, `Sweep`, `ExpireJobs`, `SetPeriodicActive`, `DeletePeriodic`, and the maintenance commands (`prune`,
`migrate`, `stats rebuild`). The `curl` lines below assume `$OPS` is the API's base URL and your sign-in is a
bearer token in `$TOKEN`.

<br>

## Reading the metrics

Set `observers.NewMetrics(rec)` as `NodeConfig.Observer`, which gives it to every runner and to the scheduler, so
sweep timing and the count of expired jobs land in the same recorder (without a `Node`, set it on each), then serve
`observers.MetricsHandler(rec, sample)`. The scrape exposes:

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
| `flywheel_jobs_held{queue,reason}` | `flywheel.jobs.held{queue,reason}` | gauge | How many jobs does the runtime keep back? `limit` waits for its limit to have room, and `due` is under a limit and not due yet. More runners start neither sooner. |
| `flywheel_jobs_claimed_total` | `flywheel.jobs.claimed` | counter | Total jobs claimed. |
| `flywheel_jobs_started_total` | `flywheel.jobs.started` | counter | Attempts started, by kind and queue. |
| `flywheel_jobs_finished_total{outcome}` | `flywheel.jobs.finished{outcome}` | counter | State-advancing finalizations by outcome. `interrupted` counts the attempts that a shutdown stopped: some at each deploy are normal. |
| `flywheel_jobs_errored_total{error_class}` | `flywheel.jobs.errored` | counter | Failed attempts, by kind and error class: is a failure the downstream's (`transient`, `timeout`) or the job's own (`permanent`, `validation`)? |
| `flywheel_jobs_retried_total` | `flywheel.jobs.retried` | counter | Scheduled retries. |
| `flywheel_jobs_superseded_total` | `flywheel.jobs.superseded` | counter | Attempts executed and discarded — the double-execution signal. |
| `flywheel_jobs_expired_total` | `flywheel.jobs.expired` | counter | Jobs that still waited at their [expiry](guides/expiring-jobs.md), by kind and queue: does work wait for longer than it is worth? |
| `flywheel_sweep_reclaimed_total` | `flywheel.sweep.reclaimed` | counter | Expired leases the sweep took, whether the job runs again or was discarded: attempts whose process died. |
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
- On PostgreSQL, add runners, or add processes. A runner per queue is the deployment the claim index is built for;
  see the multi-queue note below. On SQLite, raise `Concurrency` instead: each runner's polls take a turn at the file,
  so another runner adds load where a slot adds none.

**A short spike of the lag right after a deploy is not that.** A job that a stopping process handed back keeps its due
time, so until it is claimed again its age includes the time it had already run.

**Rising claim p99 (`flywheel_claim_duration_seconds`) with lag flat → contention.** The runners are
keeping up, but each claim is getting slower — executors are contending for the same rows, or the
database is loaded. Adding workers here makes it *worse*. The lever is to reduce contention:

- On PostgreSQL, split one runner over many queues into one runner per queue. A claim that names more than one queue
  cannot use an ordered index scan: it scans and sorts every ready job in its queues, about half a second at a
  million, while a single-queue claim is an index probe of a fraction of a millisecond at any depth
  ([BENCHMARKS](BENCHMARKS.md#claims-across-many-queues-and-behind-a-future-dated-backlog)). `flywheel serve`
  runs one runner per queue on PostgreSQL; check that `runtime.runner_per_queue` is not `false`
  (`flywheel doctor` prints the layout). A cap that has to hold across
  the split runners is a [limit](guides/limits-and-admission.md) that the jobs are under, not
  `SetQueueConcurrency`, which caps each runner.
- On SQLite, a claim that gets slower waits for its turn to write. Look for the transaction that stays open
  ([`database is locked`](#symptom-database-is-locked)).
- Check `flywheel_sweep_duration_seconds` and any other database load in the same window — a rising
  claim p99 that tracks a rising sweep p99 is the database, not the queue.

**A queue that is deep but `flywheel_queue_ready` is low, with `flywheel_queue_jobs{state="scheduled"}`
high → the work is not due yet.** Scheduled-ahead jobs are not lag. Nothing is wrong; the jobs become
claimable at their `scheduled_at`.

**With `flywheel_jobs_held` high → the work waits for a limit,** or for its time under one. More runners start none of it sooner.
See [jobs are held and nothing runs](#symptom-jobs-are-held-and-nothing-runs).

**Lag that only climbs while the runners are idle → expired jobs that nothing ends.** See [jobs end without
running](#symptom-jobs-end-without-running), its last part.

<br>

## Symptom: leases keep expiring

A lease bounds a claim: if the worker holding it dies, the lease expires and the stuck-lease sweep
returns the job to the pool. This is the runtime's only recovery path for work lost to a crashed
process, and it is working as designed when it runs occasionally. It is a problem when it runs
*constantly*.

**When they expire at every deploy, read the log of a process that was replaced.** A `Node` hands back what it can't finish
[before its platform kills it](guides/workers-and-concurrency.md#stopping-and-draining). A job that it had to leave waits up to
two minutes for the sweep, and has spent an attempt. The log says why it was left:

| In the log | Why |
|---|---|
| no `flywheel: node stopping` | The signal never reached `Run`, whose context must end on SIGTERM. A shell that starts your program may not pass the signal on |
| `flywheel: node stopping`, and none of the last lines below | The process was killed before the node was done. That line has the `drain_timeout`: set it below what your platform allows, or allow more. `none` waits for as long as the jobs run, as `flywheel serve` does without [`runtime.drain_timeout`](../cmd/flywheel/README.md#stopping-serve) |
| `flywheel: node drain timed out with jobs still in flight` (warn) | The runner `name` still had `in_flight` jobs. Their workers ignore their contexts, or are slow to return, or the database didn't take the record of their attempts. With 0, no job was running: the runner was still at a claim that the database had not answered |
| `jobs: dispatch failed` (error) | An attempt couldn't be recorded, so its job wasn't handed back. Look at the database |

The last line is one of three: `flywheel: node drained and stopped`, `flywheel: node stopped, with jobs left on their leases`
with their number in `in_flight`, or `flywheel: node stopped with error`. Before it, `flywheel: node interrupting the jobs still
running` is normal at a deploy: their time to finish was over. `flywheel jobs running` lists the jobs that were left, until the
sweep takes them.

`flywheel serve` keeps the time by itself, so its node never times out. When a job is still running ten seconds after it was
interrupted, or can't be recorded, `serve` exits 1 with `jobs were still running after they were interrupted`.

**How the sweep works.** The scheduler reclaims jobs in state `running` whose `leased_until` passed
longer ago than the reclaim grace (`DriverOpts.ReclaimGrace`, 60 seconds by default), in bounded batches, on its
sweep cadence (30 seconds by default). The stale run stub of each
reclaimed attempt — the `job_runs` row committed before the worker body ran — is marked with outcome
`crashed`, so a crash leaves an audit record rather than a hole. A crash spends its
attempt: a job whose crashed attempt was its last (`attempt >= max_attempts`), or, with
`DriverOpts.MaxCrashes` set, whose crash was its `MaxCrashes`-th, is discarded rather than returned to
the queue, and its stub records `job_state = 'discarded'` (`available` for a job that runs again).

**Sweeping without a scheduler.** `Sweep(ctx, db)` runs one pass from a host that has no `Scheduler` to hand,
such as a maintenance command, and returns how many jobs it reclaimed. It is safe beside a running scheduler.
When the runners' driver sets `ReclaimGrace` or `MaxCrashes`, call `SweepWithOptions` with that driver: a
default one knows only the defaults.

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

- **The heartbeat is off or too slow.** With `HeartbeatInterval` negative nothing renews the lease, so a job
  that runs longer than the lease plus the grace is reclaimed while it works: turn the heartbeat on, or raise
  `LeaseDuration` above the longest job. A lease of three seconds or less has too little room for the derived
  interval, which is never under a second. See
  [Lease and heartbeat sizing](TUNING.md#lease-and-heartbeat-sizing).
- **The heartbeat is failing.** The renewal is a database write; if the database is unavailable the
  renewal fails and the lease lapses. The runner logs each failure as `jobs: lease renewal failed` and
  retries within seconds, but nothing else acts on it. The sweep's reclaim grace (next section) is what
  keeps a short outage from reclaiming the job.

Clock skew between the runners and the scheduler is not a cause on PostgreSQL: a lease is set, renewed and
judged expired by the database's `now()`, so a scheduler whose clock runs ahead sees the same expiry the
runners wrote ([CONTRACT](CONTRACT.md#what-is-guaranteed)). A clock attached to the runners' or the
scheduler's context with `clock.WithClock` replaces the database's, and two different ones there can
disagree.

`flywheel_jobs_superseded_total` shows the same failure from the other side: a reclaimed job
is re-dispatched, both attempts run, and the original attempt's finalize is fenced out (its outcome
discarded) when it finally returns. Cancelling a running job, or retrying one with `AllowRunning`, adds to it too.
Every other increment is work that ran twice. Alert on it.

**A job completed in its worker's transaction is a normal success.** A worker that calls `CompleteTx`
commits the job's completion with its own write, so the job leaves `running` and drops its lease at the
worker's commit, before the worker returns. Its run reads `success` with `superseded = false`, the observer
sees `OnFinish`, and the heartbeat stops without a `lease claim lost` line: there is no phantom supersede to
hunt. Two lines do belong to it:

- `jobs: lease renewal failed`, now and then, from a renewal that waited too long on the worker's transaction
  (it holds the job's row until it commits, and on SQLite the whole file). It is retried. A steady stream of them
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
  with `job_id`, `run_id` and the error) and tries again after a quarter of the heartbeat interval, or a second
  if that is longer, with each try cut off before the next heartbeat is due. A paused or black-holed database
  therefore fails the renewals quickly instead of hanging them. Workers run on.
- **Runners stop claiming.** Polls fail and back off (`RunnerConfig.MaxPollBackoff`, 30 seconds by
  default), so a recovering database is not hit ten times a second by every runner.
- **The scheduler's sweep, ticks and maintenance fail** and log.
- **The leading scheduler stands down.** It cannot renew its own lease, so 10 seconds after its last renewal
  (at the defaults) it logs `jobs: scheduler leader stood down at its deadline` and stops acting. Once the
  database answers, a scheduler takes the lease at its next poll, within 5 seconds, and logs
  `jobs: scheduler leadership gained`; it need not be the one that led before. Its sweep then runs on its own
  cadence. See [The scheduler elects a leader](#the-scheduler-elects-a-leader).
- **A wake-up listener loses its connection** and reconnects on a backoff of up to 30 seconds. The runners
  poll until then, and are all woken once when it is back.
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
interval (30 seconds by default), roughly two minutes with the defaults. A negative `ReclaimGrace` turns the
grace off: a lease is reclaimed as soon as a sweep finds it expired.

**What to look for in the logs.**

| Log line | Meaning |
|---|---|
| `jobs: lease renewal failed` | One renewal could not reach the database. It is retried within seconds. |
| `jobs: lease claim lost; this attempt's result will be discarded` | A renewal reached the database and the job had already been reclaimed or claimed elsewhere. The worker runs on unless `RunnerConfig.CancelOnLostClaim` is set. An attempt whose worker has returned never logs it: a claim lost that late is reported by the finalize, as superseded, or not at all when that finalize is given up, whose error alone is logged. Nor does a job the worker completed in its own transaction (`CompleteTx`). |
| `jobs: claim lost before the job started; not running it` | The job was purged, cancelled, or reclaimed by the sweep between its claim and its start. No worker ran, and no run is recorded. After a purge or a cancel there is nothing to do. For a job that was reclaimed, something held the runner up for longer than the lease and the grace: on SQLite, look for a file that stays busy. |
| `jobs: database is busy; trying the write again` | SQLite only. An attempt's `write` (`run stub`, `finalize`, `completion check`, or `hand-over to a limit` for a job that gets [its kind's limit](guides/limits-and-admission.md#every-job-of-a-kind)) found the file locked for longer than its connection waits. It is tried again, for up to one lease when the work is done, and the worker doesn't run again. Once in a while, a backup or a long write of another program explains it. Often, look for a transaction that stays open: in the program that shares the file, or in a worker that writes through one and is slow to commit. See [`database is locked`](#symptom-database-is-locked). |
| `jobs: write lost to another transaction; trying it again` | PostgreSQL only. An attempt's `write` (`run stub`, `finalize` or `completion check`) was failed with a deadlock (40P01) or a serialization failure (40001), which its `error` names. It is tried again, for up to one lease, and the worker doesn't run again. Once in a while there is nothing to do. Often, look for a program of your own that locks rows of `jobs` in another order, or for a role whose `default_transaction_isolation` is stricter than `read committed`. |
| `jobs: lease sweep failed`, `jobs: expiry pass failed`, `jobs: gate pass failed`, `jobs: poll failed` | The scheduler or a runner could not reach the database. All of them retry on their own. |

**What to check after recovery.**

- `flywheel_jobs_superseded_total` should not have moved. A rise means the outage outlasted lease plus
  grace, and each job it counts ran twice at once.
- `flywheel_sweep_reclaimed_total` rises by the jobs that did outlast it, and `flywheel_sweep_discarded_total`
  by those the sweep gave up on. Neither moves during the outage, when no sweep can run.
- One scheduler leads again: `flywheel status` prints it on its `leader:` line.
- Schedules fire the runs they missed, as each one's catch-up policy says. To drop them instead, see
  [Skipping fires a schedule missed](#skipping-fires-a-schedule-missed).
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
nothing new is claimed, and nothing is reclaimed while the work is paused. A job that reaches its
[expiry](guides/expiring-jobs.md) is ended all the same. Resume once the database is back and stable. For an
unplanned outage you cannot pause anything: the grace is what you have.

**Workers that must stop when their claim is gone.** `RunnerConfig.CancelOnLostClaim` cancels a worker's
context with the cause `flywheel.ErrClaimLost` as soon as its renewal finds the claim reclaimed. It is off
by default, because a worker stopped between two side effects is a failure of its own. Turn it on only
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
A scheduler restarted more often than an activity's interval therefore never runs that activity, however
healthy each start looks: without the sweep crashed jobs stay `running`, without the expiry pass expired ones never end, and
without retention the tables grow. If the scheduler's process is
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

**Log lines.** With `observers.NewSlog` wired as the runner's observer, neither a failure nor an interruption waits
for debug logging:

| Line | Level | Meaning |
|---|---|---|
| `flywheel: job attempt failed` | warn | an attempt failed and the job will retry — fields `job_id`, `run_id`, `kind`, `queue`, `outcome` (`error`, `timeout`, `crashed`, or `interrupted`), `attempt`, `max_attempts`, `job_state` (`retryable`, or `available` for a crash), `error_class`, `error`, `duration` |
| `flywheel: job failed and was discarded` | error | the failure ended the job: its work is lost until it is replayed — the same fields, with `job_state` `discarded` |
| `flywheel: job attempt interrupted by a shutdown` | info | the attempt's process stopped before it finished, and the job went back to the queue with its attempts intact — the same fields, with `job_state` `available` and no `error_class` |

**`interrupted` on one of the first two** means that the job had used up [its free
interruptions](guides/workers-and-concurrency.md#how-often-an-interruption-is-free), so this one spent an attempt. The job takes longer than
its processes live: split its work up, or give them more time to stop.

**A crash logs the first two lines, from the sweep.** A crashed attempt never returned, so the scheduler's
lease sweep logs it when it reclaims the job, just before its `flywheel: lease sweep completed` line, with
`outcome` `crashed` and no `error_class`, `error`, or `duration`: there was no worker result to report.
The `run_id` is the crashed run, empty when the process died before writing it. These lines need the
slog observer passed to the scheduler as well as the runner: `NodeConfig.Observer` gives it to both.
`GetRun(ctx, db, runID)` reads the run a line names, with its error, output and timings. To see what has
just finished, whatever the outcome, page `RecentRunFinishes`, newest first, by kind or queue.

**A worker's own `Timeout`, `Classify` or `NextRetry` can panic.** The runner recovers it, and logs
`jobs: a worker's method panicked` (warn, with `method`, `job_id`, `kind`, `attempt` and `panic`). After one in `Timeout` the
worker didn't run: the attempt failed with `jobs: worker panicked: <value>`, and its run has the stack. After one in
`Classify` the error has the class it would have without that method, so one that the worker calls permanent is retried.
After one in `NextRetry` the retry waits for the runner's own backoff. Fix the method: every attempt asks it again.

**A result the runtime can't store discards the job.** A worker that returns success with more follow-ups than
`DriverOpts.FollowUpLimit` (`ErrFollowUpLimit`), an `OnChildrenEnd` with no child to follow (`ErrNoChildren`) or an
entry it can't store, or an output that can't be stored as JSON is recorded as a `permanent` error
naming what was refused, on that attempt, since a retry would return the same result. None of its follow-ups is
inserted. The work itself ran, so check what it did before you fix the worker and replay the job. An attempt that
had already failed keeps its own error, with `its result was not stored` added.

**A warn now and then is the retry ladder doing its job.** Repeated warns for one `kind` with the same
`error` mean the downstream keeps refusing, and each of those jobs ends in a discard once its budget is
spent: fix the cause while they are still retrying.

**Every error line is lost work.** Read its `error` and `error_class`, fix the cause, then replay the
job. A job of a kind no runner registers is discarded the same way and also logs the runner's own line
(next section). To have a program of yours act on each one, with an alert or an undo, name that job in the
`Defaults` of the kind's worker ([What runs next](guides/what-runs-next.md#hear-about-any-failure-of-a-kind)).

**The error text is logged as the worker returned it.** Keep secrets and personal data out of worker
errors, or wrap them before returning. The ready-made workers
[mask the secrets they know](guides/run-output-and-logs.md#masking-secrets) themselves.

<br>

## Symptom: jobs end without running

A job has the state `expired`, and nothing ran, or nothing after its last failure. It was given an
[expiry](guides/expiring-jobs.md), at its insert or by its kind's `Defaults`, and still waited when that came.
`flywheel_jobs_expired_total` counts the ones that the scheduler ended, by kind and queue. With `observers.NewSlog` it logs
`flywheel: expired jobs ended` at info, with their number in `expired`. Neither has a job that a `Client`'s insert ended, to
take its `UniqueActiveKey`. It is no failure of a worker's, so `RecentFailures` and the recent failures of `flywheel status`
leave them out.

**1. Look at them:**

```bash
flywheel jobs ls --state expired --kind <kind>
flywheel jobs inspect <job-id>                    # when it was due, its expiry, and the runs it had
```

**2. Ask whether it was meant.** After an outage or a pause, dropping stale work is what an expiry is for. When the count stops
rising once the queue has caught up, there is nothing to do.

**3. Otherwise the jobs wait for too long, and one of these is why:**

- **Too few runners.** The queue's lag climbs to about the time its jobs have to start in, and stays there: the rest is
  dropped. `flywheel stats` shows more `ENQUEUED` than `ATTEMPTS`. Its `SUCCESS%` stays high and its `WAIT P95` below the
  limit, since both leave out the jobs that never started. The answer is [capacity](#symptom-the-queue-is-deep).
- **The queue is paused,** or the jobs are, or no runner serves it. `flywheel queues` shows a pause, and `flywheel nodes` what
  the nodes that register themselves serve.
- **They fail, and expire before the next try.** `inspect` shows the runs. Fix what fails: an expiry only ends the retries
  sooner.
- **The time is too short** for how long such a job usually waits. One with a `ScheduleAt` in the past, or inserted early in a
  long transaction, has less of it than it seems.
- **A schedule caught up after an outage.** Its missed fires count from their own times, so most have expired when they are
  enqueued. `CatchUpLatest` [enqueues the newest alone](guides/expiring-jobs.md#schedules).
- **The clock of the program that enqueues is wrong,** when it works out an `ExpiresAt` itself.

**To bring them back,** look first whether [they have been undone](guides/replay.md#has-it-been-undone). Then retry one with
`flywheel jobs retry <job-id> --force`, or [replay them by their state](guides/expiring-jobs.md#bringing-a-job-back). Either
clears the expiry.

**To stop it,** raise the kind's `ExpiresIn`, and deploy every process that inserts such jobs: a job gets its expiry at the
insert. Those that wait already keep the one they have. [A reschedule to that time or
later](guides/expiring-jobs.md#pausing-and-keeping-a-job) clears it, and a second one can then bring the job forward.

**When nothing ends them,** no [scheduler](#the-scheduler-elects-a-leader) runs, or its `ExpiryInterval` is negative. The jobs
never start, and never finish. They read as waiting, their batches stay open, and the lag climbs though the runners are idle.
This finds them:

```sql
SELECT kind, queue, state, count(*), min(expires_at) AS since FROM jobs
WHERE expires_at <= now() AND state IN ('available', 'retryable', 'scheduled', 'paused', 'held') AND deleted_at IS NULL
GROUP BY kind, queue, state ORDER BY since;
```

A few that expired within the last seconds are normal. Start a scheduler, or call `flywheel.ExpireJobs(ctx, db)` once.
`jobs: expiry pass failed` (error) means that a scheduler tried: its `error` says why, and it tries again.

<br>

## Symptom: a customer's jobs take for ever

Its jobs are under a [limit](guides/limits-and-admission.md), `customer` here, and the customer is 42.

**1. See what it has and by which rule:**

```bash
flywheel jobs count --limit-key customer=42 --state held       # how many wait
flywheel jobs ls --limit-key customer=42 --state running       # which ones run
flywheel limits keys customer --key 42                         # IN-USE, HELD, RULE and NEXT-START
```

The last one says at once how many jobs have a place, how many wait for room, the rule and where that comes from, and when the
rate lets the next one start. In Go it is `GetLimitKey`, and over HTTP:

```bash
curl -s "$OPS/v1/limits/customer/keys/42" -H "Authorization: Bearer $TOKEN"
```

**2. See how long they wait,** beside the other customers. PostgreSQL:

```sql
SELECT limit_key, count(*) AS waiting, now() - min(held_at) AS longest FROM jobs
WHERE limit_name = 'customer' AND hold_reason = 'limit' AND deleted_at IS NULL
GROUP BY limit_key ORDER BY waiting DESC LIMIT 20;
```

**3. Then it is one of these:**

- **Its jobs run, as many as the rule allows, and many wait.** The limit does what it is for. The last of them has about `HELD`
  times the length of a job, divided by the places, to wait: 300 jobs of ten seconds on two places take 25 minutes. To give this
  customer more, [raise its own rule](#changing-a-limit-during-an-incident): `flywheel limits set customer --key 42
  --max-concurrent 10 --reason "…"`.
- **`next_start` is ahead.** It has used up its rate. Raise that in the same way.
- **Its jobs are `available`, and hardly any are held.** The limit has let them in, and they wait for a slot. That is
  [the queue](#symptom-the-queue-is-deep), and no limit.
- **None of its jobs run.** Read on.

<br>

## Symptom: jobs are held and nothing runs

`flywheel_jobs_held` is high, the runners have slots free, and the jobs under a [limit](guides/limits-and-admission.md) don't start.

**1. Is anybody there to let them in?** A new job is held, with the reason `due`, until a scheduler or a runner of its queue has
looked at it. That takes a second or so. With neither up it stays so for ever, and `flywheel limits keys` doesn't list it:

```bash
flywheel status                        # leader: none means that no scheduler runs
flywheel jobs count --hold due
flywheel jobs inspect <job-id>         # held: until a runner or a scheduler looks at it; it was due …
```

Start a process with a [scheduler](#the-scheduler-elects-a-leader). When one is up, the passes that let jobs in may be failing:
look for [their lines in the log](#the-log-lines-about-limits). A job whose time is still to come isn't late, and `inspect`
says when that is.

**2. Is their queue paused?** `flywheel queues` shows it. A pause holds such jobs back too.

**3. What has the places?** With the reason `limit`, jobs wait for others of the same key:

```bash
flywheel limits keys <limit>                      # for each key: IN-USE, HELD, its RULE, and the NEXT-START
flywheel jobs ls --limit-key <limit>=<key> \
  --state running --state available --state retryable --state scheduled   # the jobs that have a place
```

- **Jobs that are `available`.** They have been let in, and no runner takes them. Either every slot is busy, or nobody serves
  their queue or their executor class. Start a runner that does. To let the others of the key go first, pause or cancel the ones
  that are stuck: their places are free at once.
- **Jobs that read `running`, and whose process is gone.** They keep their places until the lease sweep has found them, about two
  minutes at the defaults. A scheduler has to run for that.
- **Jobs that run, and never end.** Cancel them, which frees their places at once, and give their kind a timeout.
- **None, and `NEXT-START` is ahead.** The key has used up its rate. A higher one brings the next start forward.
- **None, and no `NEXT-START`.** For a second that is normal. Longer, it is one of the first two causes above.

<a name="the-log-lines-about-limits"></a>**4. Look for these lines.** Each has an `error`:

| Line | Level | Meaning |
|---|---|---|
| `jobs: gate pass failed; the held jobs wait` | warn | a runner could not let in the jobs of its queues. It goes on with its other jobs, and tries again a second later, or up to five. Logged once for a streak |
| `jobs: could not let in the next jobs under a limit yet` | warn | a job of this runner has ended, and the next of its key could not be let in. Tried again in the same way, and logged once for a streak |
| `jobs: could not let in the next jobs under a limit; the sweep will` | warn | a cancel or another control, the lease sweep or the expiry pass has freed a place, and failed twice to give it away. The next lease sweep does it. A control logs it to `slog.Default()` |
| `jobs: gate pass failed` | error | the scheduler's pass over the held jobs of every queue. It comes again a second later |
| `jobs: lease sweep failed`, with `jobs: key sweep` in its `error` | error | the sweep's look at the keys for jobs that were left behind. It goes on with the next sweep |

One now and then needs nothing: nothing is lost, and the next try makes up for it. A streak is the database, down or failing
over. `canceling statement due to lock timeout` in the `error` means that another process held a key for three seconds. That is one
which stands still in the middle of its transaction: suspended, or cut off from the database. PostgreSQL ends such a
transaction by itself.

**5. Jobs of a busy key start ever more slowly,** though nothing is wrong above. Look for a [transaction that has been open for
long](guides/limits-and-admission.md#old-transactions-slow-a-limit-down), and end it.

**To let everything go at once,** lift the limit: `flywheel limits set <limit> --max-concurrent 0 --reason "…"`, and later
`--clear`.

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

## Symptom: a secret can't be read

A job that names a [declared secret](guides/local-daemon.md#secrets) fails its attempt before its command or its request
starts when the value isn't there. The error has the worker's prefix, the secret's name and the reason, never the path or
the value: `shell: secret "db_password": file not found`. It is `transient`, so the job is retried, and uses the value as
soon as it is back.

`flywheel serve` reads every declared secret when it starts and after each reload, unless its role runs no jobs, and logs
one line for each that has a problem. It runs all the same:

| Message | Level | Meaning |
|---|---|---|
| `flywheel serve: a declared secret has a problem` | warn | `error` names the secret and the reason |

What the usual reasons ask for:

- **`environment variable is not set`:** the variable is missing from the daemon's environment, which is not your shell's.
  Set it where the service is defined and restart `serve`, or use a `file`.
- **`file not found`, `permission denied`, `not a directory` or `not a regular file`:** check the path in the config as
  the user the daemon runs as. `~/` is the daemon's `$HOME`, and `home directory is unknown` means it has none.
- **`value is empty` or `file is larger than 64 KiB`:** the path or the variable is likely the wrong one, or whatever
  writes the file has not finished.
- **`not declared`:** this process's config has no such name. Give each process that runs jobs the same `secrets:`, and
  look for a typo in a job that was enqueued by hand.
- **`value is under 8 bytes, too short to mask`:** jobs work, but a command that prints the value shows it.

Then the retries go through by themselves, or run a discarded job again: `flywheel jobs retry <id> --force`.

**Two related errors are not about reading.** `malformed secret reference` is `permanent`, since no retry changes a job's
args: correct the reference and enqueue the job again. `refused a redirect to <origin>` means the request held a secret and
the server sent it elsewhere: if that address is right, set `url` to it.

**`flywheel doctor`** lists the same problems as its own shell sees them, and still ends with `status: OK`:

```text
  secrets:      2 declared
    - secret "db_password": file not found, seen from this shell; the daemon's environment may differ
```

<br>

## Symptom: a config reload was refused

Each [reload](guides/local-daemon.md#reloading) a SIGHUP asked for ends in one of these lines from `flywheel serve`, at its
level:

| Message | Level | Meaning |
|---|---|---|
| `flywheel serve: config reloaded` | info | the file is applied. `added` and `changed` count its schedules against the ones that ran until then, and `disabled` the active ones it doesn't name; a process whose role is `runner` leaves the three out. `restart_needed` lists the changed keys that wait for a restart, on every reload until then |
| `flywheel serve: config reload refused, still running the previous config` | error | nothing changed. `error` says why |
| `flywheel serve: config reload abandoned, serve is stopping` | info | a stop came first. The next start reads the file |

- **The error names the file, a line or a schedule:** correct it and send the signal again. `flywheel doctor` checks the
  file by the same rules, but for an empty one: a start takes that as the defaults, and a reload refuses it. An error that
  begins `with the settings that wait for a restart as they are now` is about a file that is sound by itself: a new
  `timeout_seconds` is longer than the `runtime.default_timeout` still in force, say. Restart `serve`, or change that part
  later.
- **The error comes from the database,** or says `gave up after 30s`: send the signal again once the database answers.
  That is also the repair in the one case where something may have changed. When the connection was lost during the
  commit, the database can hold the new schedules while the daemon still has the old file's secrets, so jobs fail with
  `not declared` until the next reload, and one that runs out of attempts is discarded.
- **No line at all:** look for `sighup` in the `flywheel serve: started` line. Only `sighup=reload` reloads. With
  `log.level` at `warn` or above, neither that line nor the one of a reload that succeeds is logged.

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

**A control fails with a missing `job_audit` relation.** Every control writes the table, so the binary
was deployed before its migration ran. Migrate (`flywheel migrate`, or, on a host-owned schema, the new
schema files applied with your migration tool, as
[`INTEGRATING.md`](INTEGRATING.md#upgrading-an-existing-database) describes), then run the control again:
the failed call changed nothing. A Scheduler with `AuditRetention` set refuses to start
with `ErrSchemaOutdated` naming `job_audit (table)` for the same reason.

**The history grows by one entry per changed job.** Set `SchedulerConfig.AuditRetention` to bound it (see
[Bounded retention](#bounded-retention)).

<br>

## Finding a job's trace

With [`flywheelotel`](../flywheelotel/README.md) wired in, each attempt runs in a span named `process <kind>`,
in the trace of the request that enqueued the job. The spans are in your tracing backend; the runtime stores
only the trace context a job carries.

**From a log line or a job to its trace.** Every failure line carries `job_id` and `run_id`:

- **Search the backend by attribute.** `flywheel.run.id` is the one attempt; `messaging.message.id` is the job
  id, and finds every attempt of it.
- **Or read the trace id off the job.** `flywheel jobs inspect <job-id>` prints its metadata, and
  `GET /v1/jobs/{id}` returns it. In `"traceparent": "00-<trace id>-<parent span id>-<flags>"`, the 32
  characters after `00-` are the trace id.

**From a span to its job.** Take `messaging.message.id` to `flywheel jobs inspect`, and `flywheel.run.id` to
`flywheel jobs logs <run-id>`, which prints the lines the attempt captured, or to `GetRun`. A failed attempt's
span has status `Error` and the class in `error.type`; `flywheel.run.outcome` is what the run row records.

**A job's retries are siblings.** Each attempt is a span of its own under the same parent, so a job that
failed twice and then succeeded shows three `process` spans in one trace. A follow-up joins the trace of the
job that enqueued it, and a continuation that of the job it follows.

**When the trace is not where you expect it:**

- **The job has no `traceparent`,** so its attempt began a trace of its own; search by `messaging.message.id`.
  Nothing wrote one: the insert went through a `Client` without the insert hook, or on a context with no
  span; or the job came from `flywheel enqueue` or a schedule. Without a `traceparent`, each retry is a
  separate trace, too.
- **The trace was not sampled.** The last two characters of `traceparent` are its flags, and `00` means the
  request was not sampled. A sampler that follows its parent, the usual default, then drops the attempt's
  span as well.
- **The process died.** A span is exported after it ends, so a crashed attempt usually leaves none. Its run
  reads `crashed`, and the sweep's log line names it.
- **The runner has no middleware.** Only runners with `flywheelotel.NewMiddleware` in
  `RunnerConfig.Middleware` make spans; `flywheel serve` sets none.
- **No runner registers the kind.** A deferred or discarded unknown kind never reaches the middleware.

<br>

## Pausing, moving, or deleting one job

Seven controls change one job in place, by its id, and keep its id and its history:

```bash
flywheel jobs reschedule <job-id> --at 2026-01-02T09:00:00Z --reason "after the vendor window"
flywheel jobs priority <job-id> 10 --reason "customer waiting"   # at least 1; lower runs first
flywheel jobs pause <job-id> --reason "needs a review"           # no runner claims it
flywheel jobs resume <job-id> --reason "reviewed"                # available again, at its scheduled time
flywheel jobs delete <job-id> --reason "a test job"              # a finished job; restore undoes it
flywheel jobs restore <job-id> --reason "the wrong job"          # brings a deleted job back
flywheel jobs delete <job-id> --purge --reason "erasure request" # erases it and its runs, for good
```

In code they are `RescheduleJob`, `SetJobPriority`, `PauseJob`, `ResumeJob`, `DeleteJob`, `RestoreJob`, and
`PurgeJob`. Each one that changes the job records an entry in its history (`flywheel jobs history <job-id>`). One that
finds nothing to change — pausing a paused job, resuming one that isn't paused, restoring one that isn't deleted, the
priority it already has — changes nothing and records nothing.

- **Refused with `flywheel: job is running` (`ErrJobRunning`).** None of them touches a running job: its row
  belongs to the attempt in flight. Wait for the attempt to finish, or cancel the job
  (`flywheel jobs cancel`), after which it can be retried or deleted.
- **Refused with `flywheel: job has already reached a terminal state` (`ErrJobTerminal`).** The job has
  finished, so there is nothing to move, reprioritize, pause, or resume. Retry it with `--force` to run it
  again, or delete it.
- **`delete`, with or without `--purge`, refused with `flywheel: job has not reached a terminal state`
  (`ErrJobNotTerminal`).** Only a finished job is deleted or purged. Cancel it first.
- **`delete`, with or without `--purge`, refused with `flywheel: job is still needed by its group or by what
  follows it` (`ErrStillNeeded`).** See [a job can't be deleted](#symptom-a-job-cant-be-deleted).
- **A resumed job isn't claimed yet.** `resume` keeps the job's `scheduled_at`, so a job paused while
  deferred runs at its time, not at once. Reschedule it to the current time to run it now.
- **Deleted to erase personal data? A delete does not.** It hides the job; the args, run outputs, error
  messages, and log lines stay in the tables until retention removes the job, by when it *finished*, or
  forever with no retention. Run `delete --purge` (`PurgeJob`), which also works on a job already deleted. A
  purge keeps the job's history: the reasons typed, and the unique keys an earlier plain delete recorded. If
  the keys themselves are personal data, purge without deleting first, or prune the history
  (`DeleteAuditEntries`). An error group already rolled up keeps its sample message.
  [The jobs that followed it](guides/job-controls.md#copies-of-a-purged-job) keep the start of its error, and may keep its
  args: purge those too.
- **Deleted the wrong job?** `flywheel jobs ls --deleted` lists the deleted jobs, with when each was deleted; after a
  bulk delete, the control history (`ListAudit`, or `GET /v1/audit`, with action `deleted`) names each job with its
  `operation_id`. Run `flywheel jobs restore` for each before retention reaches it: the window runs from the job's
  finish, not from the delete. A bulk delete has no bulk undo.
- **What comes back.** The job as it was, with its runs and history, but without its unique keys: the delete
  freed them, and another job may hold them now. An enqueue with the old key does not collide with the
  restored job. The keys are in the delete's history entry.
- **What still counts a deleted job.** Its runs stay in the stats, the error groups, and the finish feed, so
  no past number moves. Counts and lists of jobs, a parent's progress, and the recent failures leave it out.
- **What a purge removes.** The job, its runs, their log lines, and their finish-log entries, in the order
  `flywheel prune` deletes them. Its history stays, with the purge in it. Its children keep their
  `parent_job_id`. What followed it stays too, with the start of its error, and perhaps its args: `flywheel jobs ls --source
  <job-id>` lists those jobs, and with `--deleted` the deleted ones.

<br>

## Symptom: what should follow a job didn't run

A job has ended, or a batch is done, and the job that [runs next](guides/what-runs-next.md), a refund or a report, isn't
there or hasn't run.

**1. See whether it was enqueued.** The first command lists every job that followed this one, whatever became of it. The
second prints what is to follow it, on the lines `when it ends:` and `when its children end:`:

```bash
flywheel jobs ls --source <job-id>       # for a batch, or a job that split its work up: its id, not a child's
flywheel jobs inspect <job-id>
```

**2. It is there, but hasn't run.** It is a job like any other: its queue is paused, no runner serves the queue or knows the
kind, it waits for a retry, or the runtime [holds](guides/job-controls.md#paused-or-held) it. An undo that is `scheduled` may
be waiting for the first job's worker to run out of time.

**3. It isn't there.** One of these is the reason:

- **The job hasn't ended.** One that is `retryable` has attempts left. One whose process was killed stays `running` until the
  lease sweep finds it, so a [scheduler](#the-scheduler-elects-a-leader) has to run. A batch or a parent isn't done while one child is
  unfinished, a paused one included: `flywheel jobs ls --parent <job-id> --state paused` finds those.
- **It asked for the other end.** `inspect` prints `success`, `failure` or `any` after each kind. A batch fails when one item
  does, and a cancelled job didn't succeed, nor did an expired one.
- **Nothing names it.** The worker's `Defaults` may do so, and the job was cancelled before it had
  [its kind's list](guides/what-runs-next.md#a-kinds-own-list).
- **Its kind had run in the chain already.** `jobs: a continuation was left out, since its kind is already in the chain that
  led to it` (warn, with `kind`, `job_id` and `chain`) means that the workers of some kinds name each other in their
  `Defaults`, in a circle. The runtime ran each of them once and stopped. `chain` lists them in order: look at why the last
  one, `job_id`, ended as it did, and take the circle out of the `Defaults` if it isn't meant.
- **It has been removed since.** Retention and a delete take a continuation that has finished, like any other job.
- **Something else ended the job:** an `UPDATE` of your own on `jobs`, or
  [an older release](#symptom-an-older-release-has-migrated-the-database-since).

<a name="enqueue-it-by-hand"></a>**Enqueue what is missing by hand, with care.** A job that you enqueue follows nothing: its
`job.Ended()` returns false, and it is given only the args you write. A worker that goes on all the same with an empty id
finds nothing, and `ChildOutputs` then returns no children and no error. Make sure that the worker checks the second value
of `Ended`, and do by hand what needs the first job's id.

**It ran, but lacks something.** `jobs: a continuation was enqueued without part of what was asked for` (warn, with `kind` and
`reason`) names what an `InsertHook` or the kind's `Defaults` would have added, and why it couldn't. The end of a job never
waits for either. Fix the hook or the `Defaults`, and look at the jobs of that `kind` if they needed the metadata, the queue
or the attempts that were left out. The line is logged once for a finalize, a sweep batch or a control, however many jobs it
concerns.

A follow-up has a line of its own: `jobs: a follow-up was enqueued without part of what was asked for` (warn, with `kind`,
`reason`, and in `job_id` the job that returned it), once for each try of a finalize. The `InsertHook` panicked on it, and
`reason` has the panic. The line comes before the finalize commits: when its unique key is held, nothing is enqueued for it,
as ever.

<br>

## Symptom: a job can't be deleted

`flywheel jobs delete` is refused with `flywheel: job is still needed by its group or by what follows it`
(`ErrStillNeeded`, or 409 `job_still_needed` from the operator API), a bulk delete counts the job as `still_needed`, or
retention keeps passing a job that is long past its age. The job has finished, but something that hasn't
[needs it](guides/what-runs-next.md#what-is-kept): an undo of it, a job that follows its batch, or a live job in that batch.
Retention also passes the row of a batch, of the kind `flywheel:batch`, while any of its items is there. That one needs no
repair: the row goes after them.

**1. Find what holds it.** For a job of a batch, take the parent: `flywheel jobs inspect <job-id> --json` prints its
`parent_job_id`. Then look at the whole family, down to what follows it:

```bash
flywheel jobs tree <parent-id or job-id>
```

Any line in a state other than `succeeded`, `cancelled`, `discarded` or `expired` holds the others. A line that ends in
`follows <id>` is a continuation, and the rest are children. The tree of a wide batch is cut short, so ask for what hasn't
finished:

```bash
flywheel jobs ls --source <parent-id or job-id> \
  --state available --state running --state retryable --state scheduled --state paused --state held
flywheel jobs ls --parent <parent-id> \
  --state available --state running --state retryable --state scheduled --state paused --state held
```

**2. See why it waits.** Usually it runs by itself within moments, and the delete then works. If it doesn't, it is paused,
its queue is paused, no runner knows its kind, it waits for a retry, or the runtime
[holds](guides/job-controls.md#paused-or-held) it, and `JobView.Hold` says what for. Remove that cause, and let it finish: an
undo that is cancelled undoes nothing.

**3. Or give it up.** When nobody needs the work that follows, cancel that, and delete the job then. A job of a batch takes
the whole batch along, below.

```bash
flywheel jobs cancel <continuation-id> --reason "nobody needs it"
flywheel jobs delete <job-id> --reason "nobody needs it"
```

<br>

## Giving up on a batch

A batch, or a job that split its work up, is given up in up to four steps. The id of the whole is the batch's id, or the
parent's.

**1. Pause the queue of what follows, if that should not run.** The end of the last item enqueues it, and a cancelled item
counts as a failure. `inspect` names it on the line `when its children end:`, with its queue when one was named. Otherwise
that is the queue in its kind's `Defaults`, or the batch's own. A pause holds every other job of the queue as well, and
every runner heeds it within five seconds (`RunnerConfig.QueueStateRefresh`), so wait that long:

```bash
batch=<batch-id>
flywheel jobs inspect "$batch"
flywheel queues pause <queue> --reason "giving up on a batch"
sleep 5
```

**2. Cancel what hasn't finished of the batch.** `flywheel jobs cancel` takes one job at a time, and refuses the id of a
batch, whose own row has finished. So cancel its items, 200 at a time:

```bash
live() {
  flywheel jobs ls "$@" --state available --state scheduled --state retryable --state paused --state held \
    --state running --limit 200 --json | jq -r '.items[].id'
}
while [ -n "$(live --parent "$batch")" ]; do
  live --parent "$batch" | xargs -n 1 flywheel jobs cancel --reason "the batch was given up"
done
```

That starts the command once for each item. In Go one call cancels every item that waits, `CancelByParent`. Those that are
running go on: wait for them, or cancel each with `CancelJob`. Over HTTP it is `POST /v1/jobs/{id}/children/cancel`.

**An item may have an undo of its own,** which its cancel enqueues. It follows the item and not the batch, so
`flywheel jobs tree` shows it under the item. Let it run.

**3. Cancel what follows the batch, if you paused for it,** and let the queue go on:

```bash
live --source "$batch" | xargs -n 1 flywheel jobs cancel --reason "the batch was given up"
flywheel queues resume <queue> --reason "the batch is given up"
```

**4. Delete it, if it should go at once.** Retention removes it otherwise. `DeleteJob` on the batch's id deletes the one row
that stands for it, and none of its items, so that row goes last:

<!-- snippet:delete-batch -->
```go
for _, part := range []flywheel.JobQuery{{SourceJobID: batchID}, {ParentJobID: batchID}} { // what followed it, and its items
    res, err := flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{Action: flywheel.BulkDelete, Query: part})
    if err != nil {
        return err
    }
    if len(res.Skipped) > 0 { // such as map[still_needed:3]: the undos of three items have not finished
        return fmt.Errorf("jobs of the batch %s can't be deleted yet: %v", batchID, res.Skipped)
    }
}
if err := flywheel.DeleteJob(ctx, db, batchID); !errors.Is(err, flywheel.ErrJobNotFound) {
    return err
}
return nil // an earlier run deleted it
```

It stops at what has not finished, or is still needed by an item's undo, and can be run again. The undos themselves stay
until retention takes them. A delete keeps the data for as long: to erase a job, call `PurgeJob`.

<br>

## A large recovery

When an outage discards thousands of jobs, replay them with a previewed bulk retry: count what the filter
matches, then apply exactly that, spread over a window so the recovered dependency is not hit at once.

**Look first whether these jobs have been undone.** The example replays emails, which nothing undoes. A charge that was
refunded must not be replayed: it ends `succeeded`, and nobody has paid.
[Has it been undone?](guides/replay.md#has-it-been-undone) shows how to find such jobs, and what to do instead.

**1. Preview.** A dry run changes nothing and reports what the retry would do:

<!-- snippet:bulk-preview -->
```go
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: "replay the mail outage"})
spec := flywheel.BulkSpec{
    Query: flywheel.JobQuery{
        Kinds:         []string{"send_invoice"},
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
  another live job holds, and stay finished: retry them again once that job has ended.
  A bulk cancel by a filter also has `continuation`, the waiting
  jobs that follow another, undos among them, which it [leaves to run](guides/job-controls.md#a-bulk-cancel-and-the-undos).
  To stop those too, pause their queue, list them by their kind, and cancel them by `IDs`.
- **`MatchedCapped`** means more jobs matched than `MaxJobs` (10,000 by default). Narrow the filter, a
  tighter window or one kind, rather than raising `MaxJobs` toward its 100,000 ceiling: a smaller
  operation is easier to check and to undo.
- **Over HTTP** the preview is `POST /v1/bulk/retry/preview`, with the spec as its body and the same
  answer:

  ```bash
  curl -sX POST "$OPS/v1/bulk/retry/preview" -H "Authorization: Bearer $TOKEN" \
    -H 'Content-Type: application/json' -d '{
      "query": {"kinds": ["send_invoice"], "states": ["discarded"], "error_classes": ["transient"],
                "finalized_from": "2026-12-21T09:00:00Z", "finalized_to": "2026-12-21T10:30:00Z"},
      "retry": {"force": true, "reset_attempts": true, "budget": 3}}'
  ```
- **A slow preview** is a filter rare along the id order. A dry run reads every match, and without the
  explorer index for its field (`ExplorerIndexSet`; `jobs_explore_kind` for a kind) it walks the primary key
  to find them: at a million jobs, 1.2 s without the kind index and 0.25 s with it for a 1% kind
  ([measured](BENCHMARKS.md#bulk-controls-by-filter-a-dry-run-and-an-apply-at-1000000-jobs)).

**2. Apply, pinned to the preview.**

<!-- snippet:bulk-apply -->
```go
if preview.Matched == 0 {
    return nil // nothing to retry, and nothing to pin an apply to
}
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
    "reason": "replay the mail outage",
    "query": {"kinds": ["send_invoice"], "states": ["discarded"], "error_classes": ["transient"],
              "finalized_from": "2026-12-21T09:00:00Z", "finalized_to": "2026-12-21T10:30:00Z"},
    "retry": {"force": true, "reset_attempts": true, "budget": 3},
    "max_jobs": 4210, "max_id": "<resume_after from the preview>", "stagger": "15m"}'
```

- **A preview that matched nothing pins an apply that changes nothing.** Its `ResumeAfter` is the nil UUID
  (`00000000-0000-0000-0000-000000000000`), which as `MaxID` selects no job. Copy both pins as they are, over HTTP
  too. That holds for a preview that finished: one that returned an error pins nothing, so run it again.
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

- **Continue with the same spec and `After` set to `ResumeAfter`.** The run picks up past that id, and no job is repeated or
  skipped. The resumed run counts only the jobs past `After`.
- **Keep `ResumeAfter` where the next attempt can read it.** The call returns it only when it returns, so
  the process running the operation records it with the operation id before it exits.
- **Any failure returns the same partial result.** A database error or an audit hook's error ends the run
  the same way, `Done` false and `ResumeAfter` the last committed batch's end: fix the cause, then resume.
- **`Done` true** means the walk reached the end of the selection, and nothing is left to do.
- **Over HTTP**, a run the server's write timeout cuts short answers `504 timeout` with its `result` beside
  the error, and a failure answers its own code the same way. Send the same body again with `"after"` set to
  `result.resume_after`. The server never retries a bulk run itself, and a client that dropped its connection
  does not stop one: the run went on, and its entries, under its operation id, say how far.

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
- **Jobs under a limit** are not let in. One that was, and waits for a runner, [gives its place
  up](guides/limits-and-admission.md#when-a-place-comes-free) at the next lease sweep.
- **What keeps running.** An attempt already running on the queue finishes: a pause holds the queue, it
  does not drain it. The queue's jobs keep their states, and its depth grows as producers enqueue. To pause
  one job, use `flywheel jobs pause`; to stop a running one, `flywheel jobs cancel`.
- **What expires meanwhile is ended.** A pause doesn't stop the clock of a job with an [expiry](guides/expiring-jobs.md).
  To run such jobs after all, [bring them back](#symptom-jobs-end-without-running) once the queue is resumed.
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

<br>

## Changing a limit during an incident

When a vendor throttles you or a downstream is drowning, lower the limit rather than stopping the work. The
rule of a [limit](guides/limits-and-admission.md) and a queue's concurrency both change at runtime, with no deploy:

```bash
flywheel limits                                                    # each limit, its rule, and where it comes from
flywheel limits set provider-x --max-concurrent 2 --reason "vendor throttling"
flywheel limits set customer --key 42 --max-concurrent 1 --reason "its jobs do harm"   # one customer alone
flywheel queues concurrency exports 3 --reason "downstream drowning"
```

Over HTTP the rule is the body of a `PUT`, and a `DELETE` of the same path clears it. This is customer 42's alone;
the rule of the limit itself is at `/v1/limits/customer/override`:

```bash
curl -sX PUT "$OPS/v1/limits/customer/keys/42" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"max_concurrent": 1, "reason": "its jobs do harm"}'   # 204
curl -sX DELETE "$OPS/v1/limits/customer/keys/42" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"reason": "it is fixed"}'   # 204
```

In code they are `SetLimit`, `SetKeyLimit` and `SetQueueConcurrency`; each change records one `limits_set` entry in
the history (`ListAudit` with `AuditTargetLimiter` and the limit's name, or `AuditTargetQueue` and the queue),
with the override or the cap before and after, `null` for none.

- **Which lever.** A limit counts the jobs that name it, or whose kind does, over every process. A queue's cap needs nothing of
  the jobs. It applies to each runner serving the queue on its own, so ten runners at a cap of 2 still run twenty jobs.
- **How fast each lands.** A rule holds at once. A queue cap binds
  each runner within one `RunnerConfig.QueueStateRefresh` (five seconds by default), even while every slot
  is busy. A runner with `QueueStateRefresh` negative never reads a cap.
- **Why nothing running stops.** A lower limit, or a lower cap, holds back new work only. To stop a job, cancel it; to stop a
  queue, pause it. Jobs that a limit has let in, and that haven't started, can be [held back again](#hold-back-what-was-let-in).
- **What an override replaces.** [The whole rule](guides/limits-and-admission.md#changing-a-rule-while-the-fleet-runs): give `--rate`
  with its `--interval` again if it is to go on beside a new `--max-concurrent`. A key with a rule of its own keeps that, and
  `flywheel limits set` says how many there are.
- **When a `Limiter` fails.** That is the gate of [one runner](guides/limits-and-admission.md#a-limiter-for-one-process). When its
  `Acquire` returns an error, the runner logs `jobs: limiter failed; admitting anyway` and claims without the gate. With
  `RunnerConfig.LimiterFailClosed` it claims nothing and backs off as after a failed poll
  (`jobs: poll failed`): set it where going over the budget costs more than waiting.
- **Clear it when the incident ends.** An override outlives the incident until someone clears it:
  `flywheel limits set provider-x --clear`, and `flywheel queues concurrency exports none`. `flywheel limits` and
  `flywheel queues --json` (`max_concurrency`) show what is still set, and the history shows who set it.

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
flight finish it reports `drained`. It interrupts none of them, and waits however long they take: `DrainTimeout` counts
only once you stop the process. The node keeps running — its health server answers, its Scheduler keeps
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

**How long node rows are kept.** The registering Node whose Scheduler leads deletes the rows of nodes whose last
heartbeat is older than `SchedulerConfig.NodeRetention` (7 days by default), at start and then hourly. A Node without
a Scheduler prunes nothing, and neither does a Scheduler outside a registering Node, so the setting on the node that
leads governs the fleet: give every scheduler the same one. A stale node stays listed until then;
`flywheel nodes --stopped-since 24h` also lists the nodes that stopped in the last day, as far back as retention keeps
them.

<br>

## Shipping a hotfix

A release is failing one kind of job, or worse, mis-processing it. Hold the work, take the bad build out, put
a good one in, and then repair what it did. The times are the defaults.

**1. Pause the queue the kind runs on.** The backlog waits instead of spending its retries on the bad build,
and the pause outlives the deploy.

```bash
flywheel queues pause billing --reason "hotfix: charge_card double-rounds"
flywheel queues                       # PAUSED yes; RUNNING falls as attempts finish
```

In code it is `PauseQueue`; over HTTP, `POST /v1/queues/{queue}/pause`. It holds on every runner within five
seconds (`RunnerConfig.QueueStateRefresh`), and holds every other kind on that queue too: see
[Not yet available](#not-yet-available).

Attempts already running finish, on the bad code. To stop one, cancel its job (`flywheel jobs running`, then
`flywheel jobs cancel <job-id>`): that stops the worker only on a runner with
`RunnerConfig.CooperativeCancel` set, at its next heartbeat. Otherwise the worker runs on and only its result
is discarded. A cancelled job doesn't run again by itself: retry it with `flywheel jobs retry <job-id> --force`
once the fix is in.

**2. Drain the nodes running the bad build.** A pause covers one queue; a drain takes the build off all of
them.

```bash
flywheel nodes                        # the VERSION column, when NodeConfig.Version is set; RUNTIME is go-flywheel's
flywheel nodes drain <node-id> --reason "hotfix: charge_card double-rounds"
flywheel nodes                        # STATE draining, then drained
```

In code it is `RequestDrain`; over HTTP, `POST /v1/nodes/{node}/drain`. The node stops claiming within one
heartbeat (`NodeConfig.RegistryInterval`) and reads `drained` when its last attempt returns. Only a node that
sets `RegistryInterval` can be drained this way. `flywheel serve` registers no node: stop it with SIGTERM,
which finishes the running jobs before the process exits. It waits for them without a limit unless
`runtime.drain_timeout` sets one, after which it interrupts them; a second SIGTERM does so at once. An interrupted
job goes back to the queue with its attempts intact. Set the limit below the supervisor's own kill timeout, because a
killed `serve` can leave its commands running ([Stopping `serve`](../cmd/flywheel/README.md#stopping-serve)).

A drained node's scheduler keeps ticking, on the bad build, until the process stops. If the fault is in a
declared schedule, stop the process rather than leave it drained.

**3. Deploy the fix, or the previous release.** Stop the drained processes and start the good build. Confirm it
with `flywheel nodes`: every live node shows the good version. The previous release runs on the newer schema,
so going back needs no migration ([Stats and the upgrade that brings them](#stats-and-the-upgrade-that-brings-them)).
There are two exceptions. v0.50.0 and older must never run on a database that a later release has migrated
([the upgrade guide](UPGRADING.md#stop-everything-then-migrate)), and neither must a release that stores its times in another
zone on a SQLite file ([Upgrading](UPGRADING.md#sqlite-times-are-in-utc)).

**Rolling back past a new kind discards its jobs.** The previous release doesn't register a kind the bad one
added, and a runner discards a job of an unknown kind once it is older than `RunnerConfig.UnknownKindGrace`,
15 minutes from its enqueue. Jobs held behind a pause are often older than that. Before you resume, pause
that kind's waiting jobs ([Not yet available](#not-yet-available) has the call), or leave the queue paused
until a release that registers the kind is out.

**4. Resume.**

```bash
flywheel queues resume billing --reason "fixed in 1.4.2"
```

In code it is `ResumeQueue`; over HTTP, `POST /v1/queues/{queue}/resume`. Claims start again within five
seconds. Watch `flywheel_jobs_errored_total` for the kind stay flat while `flywheel_jobs_finished_total` with
`outcome="success"` rises. To let the backlog in slowly, cap the queue first (`flywheel queues concurrency
billing 1`) and clear the cap once the first jobs succeed.

**5. Repair what the bad build did.** Jobs still waiting to retry run by themselves. The rest depends on how
they ended:

- **Discarded.** Look first [whether they have been undone](guides/replay.md#has-it-been-undone). Replay the others,
  previewed first, as in [A large recovery](#a-large-recovery), with the bad
  build's window as `FinalizedFrom` and `FinalizedTo`. A bad build's failures are often `permanent` or
  `validation`: drop `ErrorClasses` or name those.
- **Succeeded, but wrong, and safe to run again.** The same, with `States` set to `StateSucceeded`. Only
  `Retry.Force` retries a finished job, and the filter can't tell a wrong success from a right one, so check
  the preview's `Sample` and narrow the window until it holds only the jobs you mean.
- **Expired behind the pause.** The same, with `States` set to `StateExpired`, for those whose work is still worth doing.
- **Succeeded, with a wrong effect outside the database.** A replay does not redo it. It runs the same job, so
  `Job.EffectKey` returns the same keys, and a provider or a ledger that saw them the first time answers with
  what it already did. That is what keeps a replay from repeating an effect, and it is why redoing a wrong
  effect, a charge for the wrong amount say, takes **a new job**, whose keys are new, and usually one that
  reverses the first. See [CONTRACT](CONTRACT.md#what-is-not-guaranteed).

A worker that keys no effect repeats on a replay whatever it did before it failed, and a provider forgets a key
after a time, often a day. Check what such a job had done before you replay it.

<br>

## Emergency stop

Stop all work now, and start it again later, without losing any. Nothing is deleted: jobs wait in their
queues, and producers go on enqueuing. Only a job with an [expiry](guides/expiring-jobs.md) doesn't wait for ever. It ends as
`expired` when that passes, and can be brought back after the restart.

**Stop.** Pause every queue, then every schedule. Queues come first because they are what stops work; a
schedule only adds to it.

<!-- snippet:emergency-stop -->
```go
// reason names this incident, and no other pause uses it: the restart matches on it.
// configured is every queue your runners claim.
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: reason})
queues := slices.Clone(configured)
listed, listErr := flywheel.ListQueues(ctx, db)
for _, q := range listed {
    queues = append(queues, q.Queue)
}
schedules, schedulesErr := flywheel.ListPeriodics(ctx, db)
for _, s := range schedules {
    queues = append(queues, s.Queue)
}

errs := []error{listErr, schedulesErr} // one failure must not leave the rest running
slices.Sort(queues)
for _, q := range slices.Compact(queues) {
    errs = append(errs, flywheel.PauseQueue(ctx, db, q))
}
for _, s := range schedules {
    errs = append(errs, flywheel.PausePeriodic(ctx, db, s.Slug))
}
return errors.Join(errs...) // nil when everything is paused; safe to run again
```

`ListQueues` returns the queues that hold an unfinished job or were paused or capped before, so it misses one
that happens to be empty. That is why the stop also takes the schedules' queues and `configured`, the queues
your runners are set up with. It doesn't include a schedule or a queue created after it ran: run it again if
something may have added one. A second run changes nothing already paused.

From a shell, with the CLI and `jq`. It covers the schedules' queues too; pause any other queue your runners
serve that `flywheel queues` doesn't list by name:

```bash
STOP="emergency stop: incident 42"
{ flywheel queues --json; flywheel schedule ls --json; } | jq -r '.[].queue' | sort -u |
  while read -r q; do flywheel queues pause "$q" --reason "$STOP"; done
flywheel schedule ls --json | jq -r '.[].slug' | while read -r s; do flywheel schedule pause "$s" --reason "$STOP"; done
```

Over HTTP, `GET /v1/queues` and `GET /v1/periodics` list them, and `POST /v1/queues/{queue}/pause` and
`POST /v1/periodics/{slug}/pause` pause each.

**Confirm.** Runners stop claiming within five seconds (`RunnerConfig.QueueStateRefresh`). Then
`flywheel_queue_inflight` falls to zero as the running attempts finish, which takes as long as the longest of
them:

- **`flywheel jobs running`** (`ListRunning`, `GET /v1/runs/running`) lists what is left. Cancel what can't
  wait: the worker is told to stop only with `RunnerConfig.CooperativeCancel`, and the job then runs again only
  when someone retries it with `--force`.
- **An attempt whose process died counts as running until the sweep reclaims it,** about two minutes at the
  defaults: the lease, the reclaim grace, and the sweep interval. A scheduler must be running for that.
- **A count that keeps being replaced by new jobs** is a runner that isn't seeing the pause: one with
  `QueueStateRefresh` negative, or one serving a queue the stop missed.
  `flywheel jobs running --json` names each job's queue and executor.
- **Expect lag alarms.** `flywheel_queue_ready` and `flywheel_queue_oldest_ready_seconds` count the jobs of a
  paused queue, so both climb until the restart.

**Draining is optional.** Drain a node, or stop its process, when its runners ignore the pause or when you are
replacing it anyway. A drained node takes work again only after a restart, and its scheduler keeps ticking, so
draining doesn't replace pausing the schedules.

**Restart.** Resume what this stop paused, and nothing else: a queue someone paused last week for another
reason stays paused. The pause keeps the reason it was made with, so match on it.

<!-- snippet:emergency-restart -->
```go
// reason is the one the stop was given.
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: "restart after " + reason})
queues, queuesErr := flywheel.ListQueues(ctx, db)
schedules, schedulesErr := flywheel.ListPeriodics(ctx, db)

errs := []error{queuesErr, schedulesErr}
for _, q := range queues {
    if q.IsPaused && q.PausedBy.Reason == reason {
        errs = append(errs, flywheel.ResumeQueue(ctx, db, q.Queue))
    }
}
for _, s := range schedules {
    if s.Paused && s.PausedBy.Reason == reason {
        errs = append(errs, flywheel.ResumePeriodic(ctx, db, s.Slug))
    }
}
return errors.Join(errs...)
```

From a shell, with the same `$STOP`:

```bash
flywheel queues --json | jq -r --arg r "$STOP" '.[] | select(.paused_by.reason == $r).queue' |
  while read -r q; do flywheel queues resume "$q" --reason "restart after $STOP"; done
flywheel schedule ls --json | jq -r --arg r "$STOP" '.[] | select(.paused_by.reason == $r).slug' |
  while read -r s; do flywheel schedule resume "$s" --reason "restart after $STOP"; done
```

- **Restart in steps when the backlog is large.** Resume one queue, check that its jobs succeed, then the next.
  A cap (`flywheel queues concurrency <queue> <n>`) or a limit's rule holds the first rush back; see
  [Changing a limit during an incident](#changing-a-limit-during-an-incident).
- **Jobs that expired during the stop stay finished.** Decide by kind which are still worth running, and
  [replay those](guides/expiring-jobs.md#bringing-a-job-back).
- **A resumed schedule drops the fires it missed** and goes on from the next one. Run one you need
  with `flywheel schedule trigger <slug>`. If every missed fire must run, leave the schedules alone and pause
  only the queues: their jobs then wait in the queue. That takes `overlap: allow`. A schedule that skips, as one in
  `flywheel.yaml` does by default, keeps one job waiting and leaves out the rest.
- **Confirm** that `flywheel queues` and `flywheel schedule ls --json` show no pause with the stop's reason, and
  that the lag falls.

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
without it. On SQLite, drop `Listen`: the hub wakes the runners of its own process without it, and those of another
process on the file find work by polling. On PostgreSQL, give the hub a `DB` on pgx: `pgxexec.Wrap`, or `WrapSQL` over a `*sql.DB` opened with
`github.com/jackc/pgx/v5/stdlib`.

<br>

## Symptom: jobs deferred or discarded as `jobs: unknown job kind`

A runner that claims a job of a kind its `Registry` does not register runs nothing. While the job is younger than
`RunnerConfig.UnknownKindGrace` (15 minutes from its enqueue by default, and from its first run for a job under a
limit) it defers the job, a snooze that spends none of its retry budget, for a runner that does register the kind;
past the window it discards the job. Each deferral is due again after one second, doubling per claim up to a minute,
so a job no runner registers writes at most 21 `job_runs` rows over the default window. [Rolling deploys and new job
kinds](guides/deploys-and-kinds.md#rolling-deploys-and-new-job-kinds) covers the mechanism and how to ship a new kind.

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
and the deferred job in `flywheel_queue_jobs{state="scheduled"}`, or `held` under a limit, not as ready work. `CountActiveByKind`
shows how many jobs of the kind are still waiting. A discarded job shows in `flywheel status` and
`RecentFailures` with the error `jobs: unknown job kind`.

**Recovery.** Fix the cause, then replay what was discarded. A plain replay is enough: deferrals spend no
attempts, so a discarded job keeps all of its headroom but the one attempt its discard used, and
`ResetAttempts` with no `Budget` would add `max_attempts`, which every deferral raised, on top.

<!-- snippet:replay-kind -->
```go
res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
    Kinds:       []string{"the_kind"},
    FailedSince: incidentStart,
})
```

Replay only once a runner that registers the kind polls its queue. A replayed job keeps its enqueue time,
so it is already past its window, and a runner without the kind discards it again at once.

<br>

## Symptom: jobs run without their limit

A job whose limit (`InsertOpts.Limit`) has no rule runs without any. One of these is why:

- **The name is misspelt,** in the insert or in the worker's `Defaults`.
- **No program has declared it,** or the one that does hasn't started yet.
- **A program has [taken the limit out](guides/limits-and-admission.md#changing-a-rule-while-the-fleet-runs),** and jobs that were
  inserted before still give its name. That is meant, and ends with the last of them.

**Log line.**

| Line | Level | Meaning |
|---|---|---|
| `jobs: a limit has no rule, so its jobs run without any; correct its name in InsertOpts.Limit, or give it a rule with DeclareLimits` | warn | a runner or a scheduler let in a job under such a limit, logged once per limit and process, and again every hour if that goes on — field `limit` |

**Find the limits.** `flywheel doctor` lists those that are in use without a rule. So does `ListLimits`, as entries whose
`Source` is empty and whose `KeyOverrides` is zero. A limit that an operator lifted has a rule, the zero one, and is not among
them. Nor is a name that only jobs give which are due later, or paused: it comes up once one of them may run.

**Recovery.** Correct the name, or add the limit to the program's `DeclareLimits`. `SetLimit`, or `flywheel limits set`, gives it a
rule at once, without a deploy. From then on no more jobs are let in than it allows.

<a name="hold-back-what-was-let-in"></a>**The jobs that were let in before go on,** and without a rule that can be thousands: `IN-USE`
is far above the new rule. The same goes for a rule that you lower. To hold back those that haven't started yet, pause their
queue until the next lease sweep has taken their places back:

```bash
flywheel queues pause reports --reason "hold back what was let in"
flywheel limits keys customer                 # again, until IN-USE is down to the jobs that run, and the others are HELD
flywheel queues resume reports --reason "the rule is in force"
```

That takes half a minute at most, the sweep's own time aside (`SchedulerConfig.SweepInterval`, 30 seconds by default), and a
scheduler has to run. Nothing starts on the queue meanwhile, the jobs of other limits included.

<br>

## Bounded retention

Terminal jobs (and their `job_runs`) accumulate forever unless retention is enabled. Without it the
tables grow without bound. Deleting jobs (`DeleteJob`, a bulk delete) frees no space: it hides them, and
retention removes them with the rest, by when they finished.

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

**What is still needed stays,** whatever its age, and isn't counted as due
([a job can't be deleted](#symptom-a-job-cant-be-deleted)). Neither is the row of a batch while any of its items is there: it
goes in the pass after them. Keep the window longer than your longest parent runs, or it takes children that finished before
their parent has said what follows them.

**Captured log lines go with their runs.** A job's run-log lines (`RunnerConfig.CaptureLogs`) are deleted
with its runs, before them, so a Scheduler with `RetentionMaxAge` set refuses to start without
`job_run_logs`, and lines never outlive the attempts they describe.

**Enabling it safely on an old database.** The *first* prune against a long-lived database that has
never had retention deletes its entire backlog of aged terminal jobs. The batching bounds each
transaction, so it will not take a table-wide lock or exhaust the bind-parameter ceiling — but it can
run for a long time and generate significant WAL clearing a large backlog. Enable it during a low-load
window the first time, and consider a tighter `RetentionBatchSize` and a `RetentionMaxBatches` ceiling
to bound the work each pass does. A pass that ends on its `RetentionMaxBatches` ceiling every tick is
logged as `jobs: retention sweep stopped on its batch ceiling`: a run of those lines means the window can't be
kept at that ceiling.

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
marker to a continuation as that child's output.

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
`job_leaders` timed by the database's clock, and only the leader runs the periodic tick, the pass that lets
[held jobs](guides/job-controls.md#paused-or-held) in, the lease sweep, the expiry pass, retention, the queue-health pulse, the
stats rollup, the queue samples, the reconcile of declared periodics, and the prune of old node rows. The others stand by and do none of it. Every scheduler still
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
concerns, carrying the fence and the holder. Every line is at warn but the two a normal start and stop log:

| Line | Meaning |
|---|---|
| `jobs: scheduler leadership gained` (info) | This scheduler took the lease and leads from its next tick. |
| `jobs: scheduler leader stood down at its deadline` | Its renewals failed, or the process paused, for a lease less one renewal interval: it stopped acting before another could take over. |
| `jobs: scheduler leadership lost to another holder` | A renewal found the lease another scheduler's. |
| `jobs: scheduler leader fence check failed; standing down` | A pass found the lease another scheduler's: it wrote nothing. |
| `jobs: scheduler leadership resigned` (info) | Its `Run` returned, and it gave the lease up. |
| `jobs: scheduler lease renewal failed`, `jobs: scheduler leader election failed` | One renewal or campaign failed, usually the database; the next one retries. |

A stand-down followed by a gain on another process is a takeover working as designed. A gain with neither a
stand-down nor a resign before it follows a leader that died without a word, or is the first on this database: its
`fence` is then 1. To alert on takeovers, match the gain by its text, whatever its level, and leave out deploys. A stand-down every
few minutes on a healthy fleet means renewals are slow: check the database's latency, then
`LeaderRenewInterval`.

**How long a takeover takes** (the defaults: a 15 s lease, renewed and polled every 5 s):

- **A clean stop** (SIGTERM, a deploy): the leader resigns as it stops, after its node's jobs, and a standby takes over
  at its next poll, within 5 s. It has the time to resign also when a job has used all of the node's `DrainTimeout`. When a
  component of the node has failed, the leader resigns at once and doesn't wait for the jobs.
- **A crash** (SIGKILL, a lost host): the lease runs out, then the next poll takes it: within about 20 s.
  The new leader's first sweep follows on its own cadence (30 s by default), so a crashed worker's jobs are
  reclaimed up to that much later than with a scheduler that never moved.
- **A frozen leader** (a long pause, a debugger, a starved host): it stands down at its own deadline,
  10 s after its last renewal, before its lease runs out. If it froze inside a transaction, PostgreSQL ends
  that session after one lease idle, and the takeover follows. A process that wakes after the takeover logs
  whichever it notices first: its deadline, the lost lease or the failed fence check.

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

**Turning it off.** `SchedulerConfig.Election: ElectionOff` makes every scheduler run every activity: two then
double the sweep, retention and sampling. It exists to compare
the two, not for production.

**It needs a table.** A scheduler that elects refuses to start without `job_leaders`, with `ErrSchemaOutdated`
naming it: run `flywheel migrate` (or `Migrate`), or apply the schema file with your migration tool, before you
deploy.

<br>

## Symptom: `jobs: maintenance pass took longer than its interval`

One of the scheduler's activities took longer than its own interval, so its cadence is not being met. The line is
logged at warn, once per slow pass, with `activity`, `elapsed` and `interval`. The passes it missed are dropped,
not queued behind it, and the other activities run on their own cadence meanwhile. One line is one slow pass. A
run of them for the same `activity` means:

- **`sweep`:** crashed jobs wait longer to come back. Check the database's load, then `flywheel_sweep_reclaimed_total`:
  a deep backlog of expired leases takes several batches to clear.
- **`holds`:** one look at the jobs under [limits](guides/limits-and-admission.md) took a second. A backlog alone doesn't do that,
  since the activity stops halfway and goes on at its next turn. Look for a [transaction that has been open for
  long](guides/limits-and-admission.md#old-transactions-slow-a-limit-down), and check the database's load.
- **`expiry`:** many jobs [expired](guides/expiring-jobs.md) at once, and what follows each is enqueued with its end. It passes
  once they are ended.
- **`retention`:** the backlog is deeper than one interval clears. Cap each pass with `RetentionMaxBatches`, or
  raise `RetentionInterval`.
- **`periodic`:** a tick enqueues more, or slower, than its second allows. Check insert latency, and how many
  schedules share a due time.
- **`stats`, `queue samples`, `health`, `reconcile`:** the database is slow, or the interval is shorter than the
  read needs: raise it.

<br>

## Symptom: a SQLite process claims nothing after an upgrade

Every time is stored in UTC on SQLite, and earlier releases stored most of them in the machine's zone. The first
runner, scheduler, sweep or prune on such a file rewrites them, and claims, fires, reclaims or prunes nothing until
that has succeeded:

| Line | Level | Meaning |
|---|---|---|
| `jobs: rewriting stored times in UTC; nothing is claimed until it is done` | info | the rewrite has started |
| `jobs: rewrote stored times in UTC` | info | it finished, and work goes on |
| `jobs: scheduler waiting: rewriting stored times in UTC failed` | error | the scheduler could not finish it, and tries again within 30 seconds |

A failure is usually `SQLITE_BUSY`: another process holds the file's write lock. **Stop every process of the older
release**, which would also misread the rewritten times. [Time](DATABASE.md#time) has the details, and
[Upgrading](UPGRADING.md#sqlite-times-are-in-utc) the order of the steps.

<br>

## Symptom: `database is locked`

A SQLite file takes one write at a time, and this error, `SQLITE_BUSY`, is a write that could not have it. A call in your
own code returns it, and nothing was written: roll back your transaction, if it was in one, and try again. The runtime
tries its own writes again. A finished job's result is kept for about a lease meanwhile, and the job only runs a second
time when the file stays busy for longer. A file that is held shows in the log as:

- `jobs: database is busy; trying the write again`: a job's start or its result waits;
- `jobs: poll failed`: a claim;
- `jobs: lease renewal failed`: a heartbeat;
- `jobs: lease sweep failed`: the sweep;
- `jobs: expiry pass failed`: the end of expired jobs;
- `jobs: gate pass failed`, or `jobs: could not let in the next jobs under a limit`: the jobs that wait for their limit;
- `jobs: scheduler leader stood down at its deadline`: the scheduler could not renew its own lease, and goes on once it can.

**With `github.com/mattn/go-sqlite3`** a finished job is less safe. The runtime can't recognize that driver's own error, so
it tries each job's result once, and leaves a job whose result was refused to the sweep, which runs it again. Give the
file a longer busy timeout there (`_busy_timeout`). The driver's text is `database is locked` in every case, without the
numbers below.

The text says what the write waited for:

| The error | What happened | What to do |
|---|---|---|
| `… waited 5s for another write transaction of this process to end` | This process kept a transaction, or the rows of an `INSERT … RETURNING` or another write, open for five seconds. Often the write waits for its own caller: it was sent on the pool from inside a transaction. | Run every statement on the transaction while it is open, the runtime's calls too ([Writers on SQLite](DATABASE.md#writers-on-sqlite)). Do slow work before you begin, and commit as soon as you have written. |
| `… waited 5s for a free connection of the pool` | Every connection of a capped pool was in use. | Raise `SetMaxOpenConns`, or leave a file's pool uncapped. Close the rows of each query. |
| `database is locked (5) (SQLITE_BUSY)`, also with `… for the file, as the write before it in this process did` | Something else held the file for longer than the busy timeout: another process, another `*sql.DB` on the file, a transaction begun with `BeginTx`, or, for a write sent on the `*sql.DB` itself, any transaction of this process. | Send this process's writes through the executor `WrapSQL` returned, where they take turns. For another process, find it: `lsof /path/to/app.db` lists the processes that have the file open. A backup tool, a shell left in a transaction and a long import are the usual ones. |
| `database is locked (517)` | A transaction of yours, begun with `BeginTx`, read first, and another writer got in before its own first write. It comes at once, whatever the busy timeout is. | Put `_txlock=immediate` in the DSN, or begin with the executor's `Begin`, which takes the write lock at once. |
| `database is locked`, `table job_schema_migrations already exists` or `duplicate column name: …`, as several processes start on a new file or after an upgrade | They switched the file to WAL, or migrated it, at the same moment, and nothing makes them take turns at that. | Run `Migrate` again: it finds the work done. Or run it from one process before you start the others. |

**When it comes often,** look for the transaction that stays open too long. While it does, no job on the file is claimed,
renewed or recorded, and `flywheel_finalize_duration_seconds` rises. When it goes on for about as long as the lease and
the reclaim grace, the sweep can take jobs that are still running. When no single transaction is to blame, send this
process's writes through the executor. If they are, the file has more writes than it can take: make each job write less,
or move to PostgreSQL.

<br>

## Symptom: a schedule ran an hour late, or paused for an hour

If it began on a night the clocks changed, nothing is wrong. A cron in a zone with daylight saving runs each
wall-clock time it names once, and an interval counts real time:

| What you see | The clocks went | Why |
|---|---|---|
| `0 2 * * *` ran at 03:00 | forward | There was no 02:00 that night, so it ran at the first moment after the gap. |
| `*/5 0-6 * * *` ran nothing for an hour | back | The hour from 01:00 happened twice, and its times ran the first time only. |
| `every: 24h` runs an hour later than it did | forward | A day later is an hour later by the clock, until they go back. |

**Check it:**

```bash
flywheel schedule ls                      # each schedule's cron, with the zone it names
flywheel schedule history nightly-report  # its latest 20 fires, in UTC
```

`FIRED AT` is when a run was due, not when it started. Convert it to the schedule's zone (the scheduler's, when the cron
names none) before you compare: in New York, the run at 03:00 shows as `07:00:00Z`, as 02:00 did the night before.
If it is then a time the cron names, and the job still started late, the clocks are not the cause: it waited for a
scheduler ([The scheduler elects a leader](#the-scheduler-elects-a-leader)) or for a runner
([the queue is deep](#symptom-the-queue-is-deep)).

**If the schedule can't move or pause, write it another way:**

- A nightly job that must keep its time: pick one the clocks never skip. In New York that is any time outside 02:00 to
  03:00, such as `0 4 * * *`.
- A frequent job that must not pause: use every hour of the day (`*/5 * * * *`), an interval (`every: 5m`), or the
  [hours converted to UTC](guides/periodic-jobs.md#time-zones-and-clock-changes).

[Time zones and clock changes](guides/periodic-jobs.md#time-zones-and-clock-changes) has the rules.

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

**To retire, stop or run a declared schedule:**

- **To retire it,** stop declaring it first, on every node that runs a scheduler: take it out of the `schedules:` list
  and [reload](guides/local-daemon.md#reloading) or restart `serve`, or out of `Periodics` or the `ReplacePeriodics`
  call. Then delete its row with `flywheel schedule rm <slug>`. A node that still declares it, during a rolling deploy
  say, re-creates the row.
- **To stop it,** pause it: `flywheel schedule pause <slug> --reason "provider outage"`. The pause holds through every
  restart and reload. `flywheel schedule disable <slug>` holds only until the next start, reload or `ReplacePeriodics`.
- **To start it again,** resume it: `flywheel schedule resume <slug> --reason "provider is back"`. The fires it missed
  while paused are not run.
- **To run it now,** paused or disabled too, trigger it: `flywheel schedule trigger <slug> --reason "the fix is in"`. Its
  pause and next fire stay as they are, and `flywheel schedule history <slug>` shows how the run ended. When its last job
  failed and waits for a retry, run that one instead, with `flywheel jobs retry <id>`: a schedule that skips, as one in
  `flywheel.yaml` does by default, refuses the trigger until the job has finished, and names it.

`flywheel schedule ls` shows whether each schedule is active, and whether it is paused and by whom.
[Periodic jobs](guides/periodic-jobs.md) has the rules behind these, and the calls that do the same in Go.

**`flywheel doctor`** compares the file with the database and reports, without failing the check:

```
  schedules:    4 declared (1 missing, 1 inactive, 1 differs)
    - nightly              exec  0 2 * * *
    - ping                 http  every 1m0s  [not in database: serve creates it]
    - sync                 shell every 24h0m0s  [inactive: serve re-activates it on its next start or reload]
    - deps                 mage  every 24h0m0s  [differs (schedule, policy): serve updates it on its next start or reload]
  undeclared:   1 active (legacy): serve disables it on its next start or reload
```

`differs` names what the file and the row disagree on: `kind`, `schedule` (the cron or the interval),
`queue`, and `policy`, any of `overlap`, `catch_up`, and `max_catch_up`. A key the file leaves out counts as its
default, and for `overlap` that is `skip`, or `allow` beside `catch_up: missed` or a `max_catch_up` above 1. So `policy`
can differ though the entry sets none: after an upgrade from a release whose default was `allow`, or a
`flywheel schedule add` of the same slug. The args are not compared: a schedule whose command, URL or `env` changed reads
`in sync`, and `serve` updates it all the same.

**Log lines.**

| Line | Level | Meaning |
|---|---|---|
| `jobs: declared periodic was missing and has been re-created` | warn | a declared definition's row was gone and this scheduler re-created it — fields `slug`, `kind`, `next_run_at` |
| `jobs: declared periodic apply failed` | error | `Run` could not apply some declarations at start (`pending` says how many); they are retried every `retry_in` until they land — the reconcile cadence, or a minute with the pass off. Meanwhile the reconcile keeps every other declared definition present |
| `jobs: declared periodics applied` | info | after a failed apply, the retry landed every declaration, or `ReplacePeriodics` applied a new one in its place |
| `jobs: declared periodic is paused` | info | a start, or `ReplacePeriodics`, applied a declaration to a schedule an operator paused; it stays paused, and fires nothing, until `ResumePeriodic` — fields `slug`, `paused_at`, and `paused_by_type`, the kind of actor who paused it. Logged once per start or call for each |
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
`CatchUpLatest`; and with `CatchUpNone`, nothing, unless the newest is barely late. With `OverlapSkip`, which a
schedule in `flywheel.yaml` has unless it says otherwise, `CatchUpMissed` fires one bucket, the oldest of those that hasn't
[expired](guides/expiring-jobs.md#schedules). When
a schedule's backlog should not run (the reports it would send are stale, or the service it calls is not ready for a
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
never run twice at once wants `OverlapSkip` ([Overlap and catch-up](guides/periodic-jobs.md#overlap-and-catch-up)).

**Reading the skips.** Each bucket a policy skips is logged at debug as `jobs: periodic fire skipped`, with
`slug`, `bucket`, and `reason`. A steady run of `overlap` for one schedule means its jobs take longer than
its interval: widen the interval, or make the work faster. A `catch-up` after a restart is the policy doing
its job. Under `OverlapSkip` a manual run is refused while a fire is live, and `flywheel schedule trigger` names the
live job, as `TriggerPeriodic`'s `*AlreadyEnqueuedError` does. If that job waits for a retry, run it now with
`flywheel jobs retry <id>`; if it is paused, resume it with `flywheel jobs resume <id>`. Otherwise wait until it has
finished.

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
schema, so the rollback is a redeploy, except to v0.50.0 or older
([the upgrade guide](UPGRADING.md#stop-everything-then-migrate)), and on SQLite across the release that
moved its times to UTC ([Upgrading](UPGRADING.md#sqlite-times-are-in-utc)).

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

## Symptom: `Migrate` refuses an unversioned database

`Migrate`, `flywheel migrate`, `flywheel serve` or `flywheel doctor` fails with `ErrSchemaUnversioned`. The database
has the runtime's tables but no `job_schema_migrations`, or an empty one, and nothing has changed. If `Migrate` owns
the schema, the database was last migrated by v0.43 or an older release: drop the empty table if there is one, run
v0.47.0's `flywheel migrate` once, then this release's. If your own migration tool owns the schema, don't run these
commands against it. [A database without a version table](DATABASE.md#a-database-without-a-version-table) has both
routes.

<br>

## Symptom: an older release has migrated the database since

A runner, a scheduler or a node stops at its start, and so do `flywheel serve` and `flywheel doctor`, with
`ErrSchemaOutdated` and this text:

```
flywheel: database schema is older than this binary: an older release has migrated the database since, and put back
jobs.barrier_kind and jobs.barrier_spec: stop every process of that release, then run Migrate (`flywheel migrate`), …
```

v0.50.0 or an older release has run `Migrate`, `flywheel serve` or `flywheel doctor` on a database that this release had
migrated. It took the two columns that [the upgrade converts and drops](UPGRADING.md#stop-everything-then-migrate) for
missing, and added them. If it is still running, it ends jobs without enqueueing what follows them, and reports nothing.

**1. Stop every process of the older release,** and find what started it: a rollback, a host or a scheduled job that was
left out of the deploy, somebody's own copy of the CLI. What runs of this release may go on.

**2. Convert what it wrote:** `flywheel migrate`, or `flywheel.Migrate`. It changes only what the older release left. Its
waiting barriers become continuations, the two columns go, and any barrier whose children have all ended is enqueued at
once. It prints `converted and dropped: jobs.barrier_kind, jobs.barrier_spec`. If your own migration tool owns the schema,
stop this release too. Then have the tool run, in one transaction, every statement of `0004_continuations.sql` below the
comment that begins `From here on the file converts`.

**3. Start this release again.**

**4. Look for jobs whose continuations never ran.** These have ended, or their children have, and no job follows them:

```sql
SELECT id, kind, state, finalized_at FROM jobs AS ended
WHERE state IN ('succeeded', 'cancelled', 'discarded', 'expired') AND deleted_at IS NULL
  AND (on_end IS NOT NULL OR (on_children_end IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM jobs AS child WHERE CAST(child.parent_job_id AS text) = CAST(ended.id AS text) AND child.deleted_at IS NULL
      AND child.state NOT IN ('succeeded', 'cancelled', 'discarded', 'expired'))))
  AND NOT EXISTS (SELECT 1 FROM jobs AS follower WHERE CAST(follower.source_job_id AS text) = CAST(ended.id AS text))
ORDER BY finalized_at;
```

Only those from while the older release ran matter. Some of them rightly have no follower: a continuation asked for the
other end, or it has been deleted since. Others the conversion left out: it takes a child that
[expired](guides/expiring-jobs.md) for an unfinished one, so where all children had ended, one of them so, it enqueued
nothing. `flywheel jobs inspect <id> --json` shows what each asked for, under `on_end` and
`on_children_end`. Enqueue what should have run by hand, [with care](#enqueue-it-by-hand).

A program that calls `Migrate` at every start isn't refused: its start converts the columns, whether the older release still
runs or not. That one then fails where it reads them, on the jobs of a batch, until it puts them back at a start of its own.

<br>

## Symptom: `Migrate` refuses an incompatible schema

A column of the runtime's tables differs in a way that changes how the runtime behaves, or is missing and
can't be added in place. The message is `flywheel: N difference(s) between the database schema and the
runtime's that Migrate does not change in place:` and one line per column, such as `jobs.metadata: type
json, expected jsonb`. The error is a `SchemaIncompatibleError`; match it with `errors.Is(err,
flywheel.ErrSchemaIncompatible)`. [Comparing a database with the schema
files](DATABASE.md#comparing-a-database-with-the-schema-files) says which differences count. It comes
from:

- **`Migrate`**, only for a missing column it can't add back; it stops before it adds any other, and leaves a
  changed type, default, nullability or key alone.
- **`flywheel doctor`**, for any incompatible difference, after any migration it runs.
- **`flywheel schema diff`** (`SchemaDiff`), for a database your own tool built before the schema files; it
  only reads.
- **v0.47.0's `Migrate`**, on a database an older release installed (above). It stops before its first
  statement.

Fix every listed column, then run the command again. There is no option to accept the difference, because
each one is a real change in behavior. On PostgreSQL, run each fix in a quiet moment, or with a
`lock_timeout`: `ALTER COLUMN … TYPE` rewrites the table under an `ACCESS EXCLUSIVE` lock.

| Found | Fix (PostgreSQL) |
|---|---|
| `type json, expected jsonb` | `ALTER TABLE jobs ALTER COLUMN metadata DROP DEFAULT; ALTER TABLE jobs ALTER COLUMN metadata TYPE jsonb USING metadata::jsonb; ALTER TABLE jobs ALTER COLUMN metadata SET DEFAULT '{}';` (keep the column's own default, if it has one) |
| `type timestamp, expected timestamptz` | `ALTER TABLE jobs ALTER COLUMN scheduled_at TYPE timestamptz USING scheduled_at AT TIME ZONE 'UTC';`, naming the zone the stored values were written in |
| `type timestamptz(3), expected timestamptz` | `ALTER TABLE … ALTER COLUMN … TYPE timestamptz;` |
| `type int4, expected int8` | `ALTER TABLE … ALTER COLUMN … TYPE bigint;` |
| `type varchar(n), expected text` | `ALTER TABLE … ALTER COLUMN … TYPE text;` |
| `type text COLLATE "…", expected text COLLATE "C"` | `ALTER TABLE … ALTER COLUMN … TYPE text COLLATE "C";` |
| `type uuid, expected text` on one of `jobs.id`, `job_runs.id`, `job_runs.job_id`, `job_run_finishes.run_id` | make all four `uuid`, or all four `text` (`ALTER … TYPE text`): the runtime joins them to one another |
| `default …, expected …` | `ALTER TABLE … ALTER COLUMN … SET DEFAULT <expected>;`, or `DROP DEFAULT` where the expected is `none` |
| `nullability NULL, expected NOT NULL` | backfill the `NULL`s, then `ALTER TABLE … ALTER COLUMN … SET NOT NULL;` |
| `nullability NOT NULL, expected NULL` | `ALTER TABLE … ALTER COLUMN … DROP NOT NULL;` |
| `primary key …, expected (…)` | restore the expected primary key; keep yours as a unique index if you need it |
| `jobs.kind: missing (…)` | add the column with a default, fill it, and drop the default only if the expected definition has none |

**On SQLite**, a column's type can't be changed in place. Rebuild the table: create it under a new name with the
expected definition (the last file in `internal/core/catalogs/sqlite` lists every table's columns), copy the rows,
drop the old table, rename the new one, and re-run `Migrate` to restore its indexes. Do it with every process stopped.

**What is safe to leave.** A difference the runtime works with unchanged never stops `Migrate`: a `uuid` id
column, `varchar` where the runtime declares `text`, a default on a column the runtime always writes, and on
SQLite a type with the same affinity, such as `BOOLEAN`. `flywheel doctor` lists them under `differences:`
as information, and `InspectSchemaWithOptions` with `Strict` reports them with `Compatible` set. Columns,
indexes and constraints of your own on the runtime's tables are never reported.

<br>

## Not yet available

Two things an operator may look for don't exist. Each has a workaround.

**Pausing a kind.** A pause is for a queue, a schedule, a parent's children, or one job, never for a kind.

- **Give a kind you may need to stop a queue of its own.** Pausing that queue is then pausing the kind.
- **During an incident, pause the kind's waiting jobs in bulk,** with the call below.

<!-- snippet:hold-kind -->
```go
res, err := flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{
    Query: flywheel.JobQuery{
        Kinds:  []string{"charge_card"},
        States: []flywheel.JobState{flywheel.StateAvailable, flywheel.StateRetryable, flywheel.StateScheduled, flywheel.StateHeld},
    },
    Action: flywheel.BulkPause,
})
```

Over HTTP it is `POST /v1/bulk/pause`. It pauses only the jobs waiting when it runs: one enqueued later is
claimed as usual, and one running then is skipped. Resume them with the same filter, `States` set to
`StatePaused`, and `BulkResume`, which also releases any job of the kind that someone paused on its own.

**Replay and bulk actions from the CLI.** `flywheel jobs retry` takes one job. For more, run the Go in
[A large recovery](#a-large-recovery) from a small program, or call the operator API's `/v1/bulk/…` and
`/v1/replay` routes with `curl`.

<br>

## Embedder SQLite checklist

SQLite is a supported dialect, but the connection must be opened with the right settings, or writes fail as soon as two
meet. The library verifies them at construction (`NewSQLiteDriver` and `NewSQLiteDriverWithOptions` return
`ErrSQLitePragma`, and so do `NewRunner` and `NewScheduler` given no `Driver`), but it cannot set them for you — they are
DSN parameters on the connection you open.

**Import the driver you open the database with.** The library imports no SQLite driver, so a program
that uses it only with PostgreSQL links no SQLite engine. Your program imports the driver it passes to
`sql.Open` (the README's quickstart uses `github.com/glebarez/go-sqlite`), as it already does to open the
database.

**The DSN:**

```
file:/path/to/app.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_txlock=immediate
```

That is the form `github.com/glebarez/go-sqlite` and `modernc.org/sqlite` read. `github.com/mattn/go-sqlite3`
ignores `_pragma` and has a parameter for each:

```
file:/path/to/app.db?_journal_mode=WAL&_busy_timeout=5000&_synchronous=NORMAL&_foreign_keys=1&_txlock=immediate
```

| Setting | Why |
|---|---|
| `journal_mode(WAL)` | Reads and writes don't block each other. **Required for a file.** An in-memory database cannot use WAL and is exempt from this one requirement. |
| `busy_timeout(5000)` | A write waits for another process to let go of the file, instead of failing at once with `SQLITE_BUSY`. **Required.** |
| `synchronous(NORMAL)` | How a commit reaches the disk. With `NORMAL`, a power loss or a crash of the operating system can undo the last commits: the file stays sound, but a job may run again, or an enqueue be gone. `FULL` keeps every commit, for one more sync of the disk each. A crash of your process loses nothing with either. `OFF` can leave the file corrupt after a power loss and is **rejected**. |
| `foreign_keys(1)` | A host foreign key onto `job_runs` is unenforced without it. The runtime declares none, so this is **warned about, not required** — set it if your schema has such an FK. |
| `_txlock=immediate` | For **your own** transactions: one begun with `BeginTx` that reads before it writes, one you pass to `CompleteTx` among them, can fail with `database is locked (517)` without it. The runtime's take the write lock as they begin, whatever the DSN says. Nothing checks this one. |

**The pool.** Leave it uncapped for a file. The writes a process sends through `WrapSQL` take turns, in the order they
come, so more connections don't make them fight over the file, and a slow read holds up no write. Send your own writes
through it too: those on the `*sql.DB` itself take no turn, and slow the others down
([Writers on SQLite](DATABASE.md#writers-on-sqlite)). If you do cap it, a write fails when no connection is free for five
seconds, and a read inside your own open transaction needs a connection of its own, unless it is sent on that
transaction.

**A database in memory needs exactly one connection,** `sqlDB.SetMaxOpenConns(1)`: another one would open a database of
its own. `NewSQLiteDriver` refuses a larger pool.

**The slots.** `RunnerConfig.Concurrency` is how many jobs run at once, as on PostgreSQL
([Choosing the number of slots](guides/workers-and-concurrency.md#choosing-the-number-of-slots)).

**The processes.** Several on one machine can share a file, each with runners of its own: a job goes to one of them. The
file must be on a local disk, since SQLite's locks can't be relied on over a network file system. For workers on several
machines, use PostgreSQL.
