<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Tuning guide

What each setting does, when to move it, and what moving it measured. Every number comes from
[`BENCHMARKS.md`](BENCHMARKS.md), which names the machine and server behind each; a section with no measurement
says so. The machines are developer laptops, so rely on the *relative* effects rather than the absolute
throughput.
Percentiles carry a ±15.5 % relative error from the histogram bucketing; count, min, max, and mean are
exact.

Start from the defaults. They are chosen to be correct, not maximal, and most deployments never need to
move them.

<br>

## Lease and heartbeat sizing

`LeaseDuration` (default 30 s) bounds how long a claim survives without a heartbeat; `HeartbeatInterval`
(default `LeaseDuration / 3`, floored at 1 s) is how often a live worker renews it. A worker whose renewals
succeed is never reclaimed, because each one pushes `leased_until` ahead of the sweep's cutoff.

- **Size `LeaseDuration` to how soon a crash must be noticed, not to how long a job runs.** The heartbeat renews
  the lease for as long as the worker is alive, so a job may outlast it many times over. Too long, and a dead
  worker's job waits that much longer before it runs again; too short, and a heartbeat that stalls leaves less time
  to renew. Only with the heartbeat off must the lease exceed the longest job, whose duration
  `flywheel_job_duration_seconds` shows.
- **`DriverOpts.ReclaimGrace` (default 60 s) is how long a lease must have been expired before the sweep
  reclaims it, and it is what lets running jobs survive a database outage.** While the database is away no
  renewal lands and every lease lapses, so without a grace the first sweep after it returns reclaims every
  job that was in flight while its worker is still running. Within the grace each runner renews first, and
  the job is never reclaimed. Size it to the longest outage or failover you want to ride out, minus the
  lease: an outage of `T` leaves leases lapsed for `T - LeaseDuration`, and the grace must exceed that. A
  negative value turns it off.
- **Recovery from a real crash takes about `LeaseDuration + ReclaimGrace + SweepInterval`.** A runner that
  dies leaves its lease to run out, then the grace, and the next sweep (every 30 s by default) takes the
  job: up to roughly two minutes with the defaults. That is the price of the grace; if you need faster
  crash recovery and can tolerate duplicated work through an outage, shorten the grace, or set it
  negative. See [the runbook](RUNBOOK.md#the-database-is-down-or-failing-over). When the process that
  died also led the schedulers, the takeover comes first: about `LeaderLease + LeaderPollInterval`, then
  the new leader's first sweep ([Scheduler election](#scheduler-election)).
- **A failed renewal is retried after a quarter of `HeartbeatInterval`, or a second if that is longer,** until it
  holds or the claim is gone, so a runner re-asserts its lease within seconds of the database returning.
- **Do not set a lease under three seconds without setting `HeartbeatInterval` explicitly.** The derived
  interval floors at one second, so a lease at or under three seconds gets less renewal headroom than
  the `/3` divisor promises, and one at or under a second gets none. Short-lease deployments should set
  the cadence by hand.
- **Watch `flywheel_jobs_superseded_total`.** A steady supersede rate means work is running twice: the
  heartbeat is disabled (`HeartbeatInterval < 0`) or failing for longer than the lease and the grace. Cancelling a
  running job supersedes its attempt too.
  The mass-lease-expiry load test reclaimed 44 leases and superseded exactly 44 attempts — supersede
  count tracks reclaim count one-for-one.
- **With `RunnerConfig.CooperativeCancel`, `HeartbeatInterval` is also how long a cancel takes to reach a
  running worker.** It adds no statement while nothing is cancelled: the state read runs only after a
  renewal finds its claim gone.
- **A worker that reports progress adds at most one `UPDATE` per interval.** The heartbeat writes an
  attempt's latest `Job.SetProgress` report after each renewal that holds the claim, and only when it
  changed, so the cost is the renewal arithmetic again for the attempts that report, whatever their
  reporting rate. The write sets two unindexed `job_runs` columns, so it stays a heap-only update
  ([`BENCHMARKS.md`](BENCHMARKS.md#progress-on-the-heartbeat)). A shorter interval shows progress sooner at
  one more write per interval per reporting attempt.

<br>

## Run-log capture

`RunnerConfig.CaptureLogs` costs nothing to the workers that log nothing at or above its `MinLevel`; what
it costs is the inserts. Each attempt's lines are written on its heartbeat, in one insert of what was
logged since the last write, and once after its finalize, in one insert of the rest, while the attempt
holds its slot. A line counts its message plus its attributes as JSON against the bounds, and takes about
350 bytes of table and index.

- **The bounds cap one attempt, not the table.** `MaxLines` (1,000) and `MaxBytes` (256 KiB) stop a worker
  in a tight loop from writing millions of rows; past either, the attempt keeps what it had and adds one
  truncation line. Raise them, up to 10,000 lines and 1 MiB, for a job whose whole log you need; the table
  grows by what your jobs log times how long retention keeps them.
- **`MinLevel` is the cheapest lever.** A record below it is neither encoded nor written, so capturing at
  warn keeps the lines an operator reads a failure by and costs a drain almost nothing when jobs succeed
  quietly. The host's own handler still receives every record its level allows.
- **The cost is per attempt, so short jobs pay the most.** On the worst case measured — 25 ms jobs, ten
  lines each, 32 in flight — capture cost 7–10 % of drain throughput: one ten-row insert per attempt
  ([`BENCHMARKS.md`](BENCHMARKS.md#run-log-capture)). A job that runs for seconds pays the same insert over
  a far longer attempt.
- **The heartbeat is the flush cadence.** A running attempt's lines reach the database at most one
  `HeartbeatInterval` after they were logged; a shorter interval shows them sooner at one more insert per
  interval for each attempt that logged since the last one. With renewal off, every line waits for the end
  of its attempt.

<br>

## Concurrency (pool size) and the connection pool

`Concurrency` is the worker-pool size: the runner claims to fill its free slots and dispatches each job
independently, so a slow job occupies one slot rather than stalling the batch behind it.

- **Independent slots matter most when durations vary.** On a workload with 10 % of jobs at 20× the base
  duration, they kept 95.4 % of the slots busy, against 24.4 % when each batch waits for its slowest job, and ran
  1,036 jobs/s against 247. On a *uniform* workload the difference is not measurable.
- **On PostgreSQL, size the connection pool to `runners × (concurrency + 1) + 1`,** as `flywheel serve` does: one
  connection for each worker, one for each runner's claim, and one for the scheduler. Add one for each side of a
  `Wakeups` hub ([Wake-ups](#wake-ups)) and what your own code uses. A smaller pool makes workers and heartbeats
  wait for a connection.
- **`ClaimBatchSize` is almost always best left zero** (claim exactly the free-slot count). Set it below
  `Concurrency` only to smooth claim bursts across a large fleet; it is never raised above the free-slot
  count, because a claimed job the runner cannot immediately start is a job leased and not running.
- **On SQLite, leave the pool uncapped, or cap it no lower than the slots and a few more.** A worker that reads from the
  file, or has a transaction open on it, uses a connection of its own meanwhile, and the runtime needs one to write and a
  few to read. On a pool of one, each read, yours included, holds up the claims, renewals and finalizes behind it, and
  each of those fails when it finds no connection free for five seconds.
- **More slots help jobs that wait or compute.** On SQLite they do little for jobs that mostly write to the file their
  own jobs are in, since those writes take turns too ([Choosing the number of
  slots](guides/workers-and-concurrency.md#choosing-the-number-of-slots)).
- **A queue's cap lowers the pool at runtime, never past `Concurrency`.** `SetQueueConcurrency` caps how
  many of a queue's jobs each runner serving it runs; the runner reads it with the paused set, once per
  `QueueStateRefresh`, and applies the smallest cap among its queues. While every slot is busy the runner
  waits for a free one no longer than the next refresh, so a cap lands within one refresh: one more
  primary-key read per refresh, and only while the pool is full. Size `Concurrency` for the normal case and
  lower it with a cap during an incident, rather than the reverse.

<br>

## Poll interval versus claim cost

`PollInterval` (default 100 ms) is how often an idle runner re-checks for work. The trade-off is latency
to pick up a new job versus the cost of empty polls, and the cost of an empty poll depends entirely on
the claim's shape.

- **On a single-queue runner an empty poll is a cheap index probe** — 0.012–0.019 ms at a million rows
  — so a short poll interval costs almost nothing and buys lower pickup latency. This is the deployment
  the claim index is built for.
- **A runner naming more than one queue cannot use the ordered index scan** once its queues hold work: its claim scans
  and sorts every ready job in them, about 0.5 s at a million (115 ms at 100,000), whether it names 2 queues or 50.
  Its empty poll is still a probe. The fix is not a longer poll interval — it is a runner per queue, whose claim stays
  a 0.2 ms index scan at any depth, and `flywheel serve` runs one on PostgreSQL unless `runtime.runner_per_queue` is
  false. Each runner has its own `Concurrency` and claim loop, so size the pool for `runners × (concurrency + 1) + 1`
  connections, as `serve` does. A claim that kept one runner and walked each queue's index in its place was measured
  and not adopted: it is fast when busy, but slower than today's claim when idle
  ([BENCHMARKS](BENCHMARKS.md#claims-across-many-queues-and-behind-a-future-dated-backlog)).
- **A large future-dated backlog costs a poll nothing on PostgreSQL,** whose index skip scan seeks past it
  ([BENCHMARKS](BENCHMARKS.md#a-future-dated-backlog)). On SQLite each poll reads the index entry of every job scheduled
  ahead in its queue.
- **On SQLite each poll takes a turn at the file's write lock,** an empty one too. It is held for a moment, so it is
  many runners on one file that add up, not many slots: give one runner more `Concurrency` before you add another, or
  poll less often.
- **With wake-ups listening, the poll is a floor, not the pick-up path.** A runner whose hub listens is woken for
  work due now, so an idle poll of seconds costs it nothing in latency ([Wake-ups](#wake-ups)).
- **When the database is unavailable, consecutive poll failures climb an exponential ladder** from
  `PollInterval` to `MaxPollBackoff` (30 s default) with jitter, resetting on the first success. Against
  a 60-second outage this cut refused claims from 42,676 to 56 (762× fewer), and the error lines with
  them. A `MaxPollBackoff` below `2 × PollInterval` is raised to it, so the ladder always has a step to climb.

<br>

## Wake-ups

No benchmark: a wake in the process closes a channel, and a notification is one short transaction per batch of
queues on a connection of its own, at most one per queue every 20 milliseconds. What there is to decide is
whether to wire a hub, whether to turn its notifications on, and whether to listen for them.

- **Wire one hub through the process.** A `NewWakeups()` hub handed to the Clients that enqueue
  (`ClientOpts.Wakeups`) and to the Node (`NodeConfig.Wakeups`, which fills its runners and its Scheduler) lets
  an idle runner claim a job as soon as the commit that made it runnable returns, rather than at its next
  `PollInterval`: an insert, a finalize's follow-ups and continuations, the jobs a sweep returns to
  available, a retry, a replay, a resume, a queue resume, and a periodic fire. A control takes the hub from its
  context (`WithWakeups`). It adds no statement, except that a control called with a hub reads back the queue
  of each job it changed (`RETURNING queue`), and it works the same on SQLite. A job due later wakes nothing:
  polling finds it when it is due.
- **An insert in your own transaction needs your commit.** go-flywheel cannot see it, so it wakes nothing until
  you do: give the transaction's executor an `AfterCommit` method, or call `Wake` once the commit returns
  ([`COOKBOOK.md`](COOKBOOK.md#9-enqueue-inside-your-own-transaction--pgx-databasesql-or-an-orm)). Without
  either, the job waits for the next poll.
- **`WakeupsOpts.Notify` carries the wakes out of the process,** on PostgreSQL. The hub then also sends a
  `NOTIFY` on the channel `flywheel` (`flywheel_<schema>` outside `public`), with the queue as its payload,
  after each commit that wakes, for a session that listens there. It sends it on a connection it borrows from
  `WakeupsOpts.DB` and keeps, so size that pool one connection larger, in a transaction of its own with
  `synchronous_commit` off, never in yours: a transaction that issues `NOTIFY` holds a database-wide
  lock through its commit, the wait for a synchronous standby included, and fails to commit when the
  notification queue is full. Wakes on one queue are coalesced to one notification per 20 milliseconds, the
  first sent at once and the rest at the window's end, so a burst of inserts costs one notification per window
  rather than one per insert. A notification that fails is dropped and logged
  ([`RUNBOOK.md`](RUNBOOK.md#symptom-jobs-wake-up-notify-failed)).
- **`WakeupsOpts.Listen` brings the wakes in from other processes,** on PostgreSQL. While `Listen` runs (the
  Node given the hub runs it; beside runners of your own, `go hub.Listen(ctx)`), the hub listens on the same
  channel and wakes the runners that serve each queue a notification names, so a job committed in any process
  that notifies reaches an idle runner in this one a few milliseconds after its commit. Turn both on in every
  process and every commit reaches every idle runner. It holds one connection of `WakeupsOpts.DB` out of the pool
  for as long as it listens (`LISTEN` belongs to a session), so size that pool one connection larger, two with
  `Notify` too. The connection must keep its session: behind a transaction-mode pooler `LISTEN` succeeds and then
  hears nothing, which the hub finds out with a probe it sends itself, and then it logs a warning and leaves the
  runners polling ([`RUNBOOK.md`](RUNBOOK.md#symptom-jobs-wake-up-listener-received-no-probe)). It needs the pgx
  driver: `pgxexec.Wrap` over a `*pgxpool.Pool`, or `WrapSQL` over a `*sql.DB` opened with
  `github.com/jackc/pgx/v5/stdlib`. On SQLite or another driver it logs once that it cannot listen, and the
  runners poll as before.
- **With listening on, an idle poll of 1–5 seconds is enough.** Work due now reaches an idle runner through a
  wake, from its own process or through the listener, so the poll no longer sets its pick-up latency, and a
  longer one cuts an idle fleet's empty claims tenfold or more against the 100 ms default. The poll still bounds
  what no commit wakes: a job scheduled for later coming due, a retry's or a snooze's backoff running out, an
  insert in your own transaction that nothing woke, and a wake lost to a failed notification. A notification sent
  while the listener was reconnecting is covered without it: the listener wakes all of its runners once on every
  connect. Without listening, leave `PollInterval` where it is: a runner in another process finds that process's
  work only by polling, so the poll interval bounds its pick-up latency. The default stays 100 ms either way.

<br>

## Queue pause and the node registry

Neither has a benchmark: each is one small read or write per interval, against a table that holds a row
per paused queue or per node, so the levers are how fast each takes hold.

- **`RunnerConfig.QueueStateRefresh` (5 s): how fast a pause or a cap holds.** Each runner reads the
  paused set and the concurrency caps once per refresh, before it claims: one primary-key read of
  `job_queues` over its queues. A pause, a resume, or a cap takes hold on every runner within one refresh.
  Lowering it buys a faster pause at one read per runner per refresh — fifty runners at one second are
  fifty reads a second. A negative value turns the check off: the runner reads nothing, claims every
  queue, needs no `job_queues`, and ignores a pause and a cap, an
  [emergency stop](RUNBOOK.md#emergency-stop)'s included.
- **`NodeConfig.RegistryInterval`: the heartbeat.** A registering node writes one update of its row per interval,
  after one read of whether a drain was requested, plus an insert at start, an update at each `AddRunner` and
  `RemoveRunner`, and an update at stop. It bounds how fast a drain takes hold (one heartbeat) and how fresh the
  in-flight counts are. Keep it well below `ListNodesParams.StaleAfter` (a minute by default) or a healthy node reads
  stale between beats: fifteen seconds is a quarter of the default.
- **`SchedulerConfig.NodeRetention` (7 days): how far back node rows reach.** The registering Node whose
  Scheduler leads deletes the rows of nodes silent for longer, at start and hourly, in batches of 1,000
  through `job_nodes_heartbeat`. A row is one process lifetime, so the table holds about your node count
  times your restarts within the retention. Size it to how far back you read stopped nodes
  (`ListNodesParams.StoppedSince`): a stopped node older than it is gone.

<br>

## Scheduler election

No benchmark: the election is one statement per renewal on the leader, one per poll on each standby, and
one primary-key read at the start of each maintenance transaction. The three settings trade how fast a
takeover happens against how often those statements run, and the leader's tolerance for a slow database.

- **`LeaderLease` (15 s): how long a crashed leader holds the schedulers up.** A standby takes the lease
  once it has run out, so a crash pauses the tick and the maintenance for about `LeaderLease +
  LeaderPollInterval`, 20 s by default. A clean stop resigns and costs one poll.
- **`LeaderRenewInterval` (5 s): how slow the database may be before the leader stands down.** The leader
  renews every interval, waits up to one interval for each renewal, and stands down at a lease less one
  interval after its last good renewal: with the defaults, two renewals in a row may fail. The lease must
  be more than twice the interval, or construction refuses it. A database whose round trips spike past
  the interval makes the leader stand down and take the lease straight back, logging both: raise the
  interval with the lease, not the lease alone.
- **`LeaderPollInterval` (5 s): how soon a standby notices.** Each standby tries to take the lease once a
  poll, so ten standbys at the default are two statements a second. Lower it for a faster takeover after
  a clean stop.
- **`Election: ElectionSole`: no wait after a crash, for a host with one Scheduler.** Its first campaign takes
  the lease whoever holds it, so a restarted process leads at once whatever `LeaderLease` is, which a long
  lease otherwise delays. Use it only where one Scheduler runs on the database by construction; several would
  depose each other at every start.
- **Against `SweepInterval` (30 s).** The new leader's sweep runs on its own cadence after a takeover, so
  the worst delay a crashed worker's jobs see from a scheduler's crash is `LeaderLease +
  LeaderPollInterval + SweepInterval` on top of the lease recovery above. Keep the lease and the poll well
  under `SweepInterval`, and size both together if you shorten it.

<br>

## Periodic catch-up

No benchmark: a fire's cost is one insert per bucket it enqueues, and the buckets are found by arithmetic
(a cron by stepping through its matches), never by listing a whole missed history. What there is to tune
is how many missed buckets one fire enqueues after downtime, and how late a `CatchUpNone` bucket may be.

- **`SchedulerConfig.BackfillCap` (10): the fallback for `MaxCatchUp`.** A definition with
  `CatchUpMissed` (the default) and `MaxCatchUp` zero enqueues at most this many of its most recent
  missed buckets in one fire, each due at its own time; the older ones are dropped. It applies to every
  such definition the scheduler fires. Zero or negative selects 10.
- **`PeriodicSpec.MaxCatchUp` (0, up to 1,000): one definition's own cap.** Set it on a definition whose
  missed buckets each matter, to cover the longest outage you expect: an hourly rollup that must survive
  a day down needs 24. Every replayed bucket is a job that runs at once, so a large cap is also a burst on
  the definition's queue. 1,000 is the ceiling, so one fire's work stays bounded whatever a row says.
  `CatchUpLatest` and `CatchUpNone` fire one bucket at most and take no cap. With `OverlapSkip`, `CatchUpMissed` fires
  one too, whatever the cap: the oldest of the buckets it would have fired.
- **The `CatchUpNone` grace (no setting).** A bucket fires only within the longest of one minute, twice
  `TickInterval`, and, with the election on, `LeaderLease + LeaderPollInterval` of its due time: one
  minute at the defaults. The grace grows with the settings that delay a tick, so a restart or a takeover
  does not drop a fire that was on time; raising `LeaderLease` or `TickInterval` raises it with them.
  For a definition whose interval is shorter than the grace, every bucket is within it, so `CatchUpNone`
  fires the newest bucket, as `CatchUpLatest` does.

<br>

## Enqueue batch size

`InsertMany` writes N jobs in bounded, dialect-aware chunks — one multi-row `INSERT` per chunk — where
`Enqueue` writes one row per call.

- **Batch bulk enqueues.** At 100,000 jobs, `InsertMany` at the default chunk of 1,000 hit
  52,230 jobs/s against single-row `Enqueue`'s 9,897 — a 5.3× speedup from cutting 100,000 statements to
  100.
- **The default chunk of 1,000 is where the curve knees.** Doubling to 2,000 buys only 1.4 % (the round
  trips are no longer the bottleneck), and 1,000 × 20 values = 20,000 bind parameters, or 22,000 for jobs with an
  expiry, sit well inside PostgreSQL's 65,535 ceiling — the chunk maxima are sized for 24 values a row — so a future column
  addition cannot push a default-configured caller over it. Leave it at 1,000 unless you have measured a reason not to.

<br>

## Sweep, retention, and scoped batch sizes

The lease sweep and retention work in bounded batches, one transaction per batch, because an unbounded statement
fails at depth: it binds one parameter per row, and PostgreSQL rejects a statement with more than 65,535 of them.

- **Leave `SweepBatchSize` and `RetentionBatchSize` at their defaults** unless you have a specific reason.
  A sweep's transaction holds a row lock on every job it reclaims, for about 26 µs a row. At the default batch a
  sweep drained a million jobs with no client transaction held longer than 76 ms.
- **A smaller batch bounds lock-hold time; a larger one cuts round trips.** Tighten the batch when a
  maintenance pass contends with live traffic; widen it when the database is quiet and you want the
  backlog cleared faster. On SQLite a batch holds the whole file, and every claim, renewal and finalize waits for it.
  Bound the first retention prune against an old database with `RetentionMaxBatches` so it does not run unboundedly
  ([Bounded retention](RUNBOOK.md#bounded-retention)).
- **The sweep, the expiry pass, retention, the parent-scoped controls, replay and `BulkJobs` take at most 5,000 jobs a
  batch.** A larger `BatchSize`, `SweepBatchSize` or `RetentionBatchSize` reads as 5,000, which keeps every
  statement under both databases' bind limits. A retention pass capped by `RetentionMaxBatches` therefore
  deletes at most 5,000 jobs for each batch it is allowed.
- **`DriverOpts.FollowUpChunkSize` defaults to 500** and stops at what one insert can bind: 2,978 jobs
  on PostgreSQL, 1,560 on SQLite, and 2,730 and 1,424 when one of them has a `Limit`. A larger value reads as that
  maximum.
- **`DriverOpts.FollowUpLimit` caps the follow-ups of one result,** 10,000 by default, because they are inserted in the
  finalize's transaction. It doesn't cap a [group](guides/what-runs-next.md#groups), which may have any number of children.

### Wide groups

**The end of a child costs the same at any width.** When something follows the children, each end takes a turn on the
parent's row and looks for one child that is still live. The children are counted once, by the last of them. No setting
bounds the width, and none needs to.

- **The turns bound a wide group's throughput.** Its children commit their ends one after another, so one group ends about
  as many jobs a second as the database makes commits one by one: some 550 empty jobs
  [measured](BENCHMARKS.md#what-follows-a-job), where jobs of no group ran at 3,300. More slots help only as long as the work
  itself takes most of the time. When many children do very little, give each of them more to do. A child whose parent has
  nothing to follow takes no turn.
- **Close old transactions.** While one is open anywhere in a PostgreSQL database, the index entries of the children that
  ended since can't be cleaned up, and every end reads past them.
- **Keep the outputs small.** A continuation that calls `ChildOutputs` reads all of them into memory. For a very wide group,
  have the children write what they made to a table of your own, and read that.

<br>

## Jobs that expire

What there is to set is how soon after its [expiry](guides/expiring-jobs.md) a job is ended. That it never starts late rests on
the claim, whatever you set.

- **`SchedulerConfig.ExpiryInterval` (5 s): how long an expired job can still hold something up.** Until the pass, what follows
  it isn't enqueued, its batch stays open, and it counts as ready. A pass with nothing to end is one read of an index, so a
  shorter interval costs little. A negative value turns the pass off, for a host that calls `ExpireJobs` itself.
- **Many jobs that expire at one moment slow the claims for a few seconds.** A claim reads past the expired ones at the front
  of its queue until the pass has ended them, 1,000 to a transaction. If you enqueue a large batch with one `ExpiresAt`,
  spread it, or give the batch a queue of its own.
- **A job without an expiry costs nothing more** ([measured](BENCHMARKS.md#jobs-that-expire)). One with an expiry has an entry
  in `jobs_expiry` while it waits: one more index write at its insert, and one at each retry.
- **Expiries cap the lag, and can hide a shortage of slots.** The lag climbs to about the time the jobs have to start in, and
  stays there: the rest is dropped. When `flywheel_jobs_expired_total` rises day after day, add slots
  ([the runbook](RUNBOOK.md#symptom-jobs-end-without-running)).

<br>

## Limits

What there is to choose is the size of each [limit](guides/limits-and-admission.md), and whether a job needs one.

- **Keep a customer's `MaxConcurrent` well below the slots that serve its jobs.** With four slots and a cap of four, one customer
  still takes them all. A limit bounds a share and reserves none: when enough customers are busy, the next one waits for a
  slot all the same, which the queue's lag shows.
- **Wire a [hub](#wake-ups), and new jobs start at once.** Without one, a job under a limit waits for the scheduler's next pass, each
  `TickInterval` (1 s). The jobs behind it don't: a runner lets the next one in as soon as one of the key has ended.
- **A job without a limit costs next to nothing more.** While no job has one, a scheduler makes one small read each second, and a runner
  one every five. Nor do held jobs slow a claim: a million of them cost it [no more than a million finished
  ones](BENCHMARKS.md#limits-per-key).
- **A job under a limit is written once or twice more:** when it is let in, and before that when its time came and there was no
  room. At the end of one, the runner lets the next in by a short transaction of its own, for all that ended since the last.
- **Starts of one key take turns.** That shows only where thousands of very short jobs a second share one key: with a cap of 50, one
  key ran 6,300 jobs a second that did nothing. Keys don't hold each other up. One that is in use has a row of its own, which the sweep removes when it has rested, so a customer without work costs
  nothing.
- **Close old transactions.** While one is open anywhere in a PostgreSQL database, a busy key slows down, and the more the longer
  it stays: that same key fell to 217 jobs a second in five minutes ([how to find it](guides/limits-and-admission.md#old-transactions-slow-a-limit-down)).

<br>

## `fillfactor` and autovacuum

The runtime's steady-state storage cost is dominated by *update churn* on `jobs`, not row growth: each
job takes two updates (claim, then finalize), and MVCC makes each a new tuple version. A 100k drain left
the table +45 % larger with roughly one dead tuple per live row, and the default autovacuum settings did
not keep pace (two passes in two minutes).

- **Apply the tuned storage parameters** (`Migrate` and `InstallStorageParameters` set them). At a
  1M working set, the default arm grew +19.3 MB/min over its final third while the tuned arm *shrank*
  4.8 MB/min — autovacuum reclaiming faster than churn added — and ran 29 autovacuum cycles against 5.
  Drain throughput rose from 2,596 to 3,947 jobs/s.
- **The win comes mostly from `autovacuum_vacuum_scale_factor`**, not `fillfactor`. The 5-to-29 cycle
  count points at the scale factor, and it is the setting with a mechanism that plainly applies here.
- **`fillfactor` does not enable HOT updates on this table** — the common belief that it does is false
  here. A HOT update needs no index-relevant column to change, but `state` sits in the *predicate* of
  five partial indexes (`jobs_ready`, `jobs_active_key`, `jobs_running_leased`, `jobs_expiry`, `jobs_limit_used`) and is a
  key of four more (`jobs_state`, `jobs_finished`, `jobs_parent_state`, `jobs_source`), so every state transition is non-HOT
  whatever the fillfactor is. What fillfactor buys is same-page placement for the new tuple version.
- **The cost is real: WAL per job rose 54 %** (7.0 → 10.8 KB) under tuning, because vacuuming more often
  writes more WAL and a sub-100 fillfactor puts fewer tuples per page. A deployment paying for
  replication or backup by the byte should weigh that against the bloat and throughput it buys.
- **Do not tune `job_runs` or `job_periodics`.** `job_runs` takes one update per run, and it writes no
  indexed column, so it is HOT-eligible and pruned on its own page — measured at 94–99% HOT. That is also
  why `job_runs.finished_at` is deliberately not indexed: an index there made every finalize non-HOT and
  cost ~10% of drain throughput (see [`BENCHMARKS.md`](BENCHMARKS.md#job-analytics)). `job_periodics`
  barely changes. A lower fillfactor on either reserves free space for churn that is not there.

<br>

## Retention and table growth

Retention deletes finished jobs in bounded batches, one transaction per batch, in the order
`job_run_finishes`, `job_run_logs`, `job_runs`, `jobs`. Whether that keeps the tables from growing depends
on three things that interact: the retention window (how many finished rows are kept), autovacuum (how fast
the space they leave is made reusable), and the storage parameters above (how often autovacuum runs on
`jobs`). No single setting answers it, so measure it at your settings.

**How to measure it.** Run the soak (see [`BENCHMARKS.md`](BENCHMARKS.md#soak-with-real-faults)) at the
retention window and storage parameters you mean to run, against a database like production's, for at least
nine retention cycles (retention plus its interval) and ideally a day. Its report judges each of the four
tables by its high-water mark: how far the table's largest size in the run's final third rose above its
largest size in the middle third, projected over seven days, must stay within a tenth of the table's size
(16 MiB at least, so a small table's noise is not read as growth).

It compares peaks rather than fitting a line because a table's size is a saw-tooth. It holds while free
space is reused, drops when VACUUM truncates its empty trailing pages, and refills. A line fitted to part of a
tooth tilts with the phase it caught, while a bounded table's peaks stay level. The comparison leaves out the
settling after each failover, and it is inconclusive unless each third spans at least three retention cycles
and autovacuum ran at least three times on `jobs` in the final third.

**The decision, from that report.**

1. **Read each table's verdict and projection** at the chosen retention: `jobs`, `job_runs`,
   `job_run_finishes` and `job_run_logs`.
2. **If every table plateaus, batched deletes are enough** at that window. Keep the default batch sizes,
   and record the run's numbers beside the decision.
3. **If a table keeps growing, check the run before the design.** Was it long enough, did autovacuum run
   (the report counts its runs per table), and were the tuned storage parameters installed (the report
   records `StorageParams` as installed)? A table that grows because autovacuum could not keep up is
   fixed by autovacuum settings, not by a new schema.
4. **If it still grows, partition the history tables by time:** `job_runs`, `job_run_finishes` and
   `job_run_logs`, so retention drops a whole partition instead of deleting rows. All three already order by
   time: run ids are UUIDv7, and `job_run_finishes` is keyed `(finished_at, run_id)`.
5. **`jobs` stays unpartitioned either way.** Live and finished jobs share it, and its partial indexes rely
   on that: `jobs_ready`, `jobs_active_key`, `jobs_running_leased` and `jobs_expiry` select live rows from the
   same table the finished ones sit in, and a unique index on a partitioned table must include the partition
   key, which would split a job's identity across partitions.

Partitioning is not implemented. The [recorded soak](benchmarks/soak-1h-local.md) ran for one hour against a local
database: the pruned tables levelled off within half an hour, but an hour is too short for the report to judge
them. No longer run, and none against a managed database, is recorded, so measure at your own settings.

<br>

## Explorer indexes and their write cost

`ExplorerIndexSet` holds five optional indexes for `QueryJobs`' common shapes: `jobs_explore_kind`,
`jobs_explore_queue`, `jobs_explore_state`, `jobs_explore_limit`, and, on PostgreSQL, `jobs_explore_tags`. None is installed by
default, because an index on `jobs` is paid on every write, not only on the reads it serves.

- **Every transition writes every index.** `state` sits in the predicate or the key of nine runtime
  indexes, so no update of a `jobs` row is HOT (see above): each claim and each finalize writes a new
  tuple version and an entry in every index on the table. A B-tree explorer index adds an entry per
  transition; the GIN tags index adds entries only for the jobs that carry tags.
- **The measured cost is WAL.** On a 100,000-job zero-work drain, four interleaved rounds against no
  explorer index, each B-tree explorer index added about 280 bytes of WAL per job (+11%), and the tags
  index, with every job tagged, about 400 (+16%); drain throughput showed no difference beyond the runs'
  own ±10% spread. `jobs_explore_state` also grew the most, 21 MB on 100,000 jobs against 7–8 MB for kind
  and queue: a transition changes its key, so a job's versions cannot be folded together. Those four at a
  million jobs added 42% WAL per job (9.0 → 12.8 KB) and more than doubled the `jobs` index footprint
  (233 → 549 MB), still with no throughput difference.
- **Install the kind and queue indexes for an explorer.** They make a filtered list fast whatever the
  value, which is what an operator's lens needs: at a million jobs, the newest page of a kind that last
  ran a month ago took 203 ms without `jobs_explore_kind` and about 1 ms with it.
- **Install the state index only when one-state lists dominate.** A common state's newest page is a
  short walk of the primary key with or without it; it pays for a rare state read often.
- **Install the limit index when you list one customer's jobs by its limit.** Its jobs that wait, and those that
  run or are ready to, are found without it. Its finished jobs are not. Only jobs under a limit enter it.
- **Install the tags index only when jobs are tagged.** An untagged job never enters it, so it is cheap
  to keep, and a tag filter without it reads `jobs` from the newest job back until it fills the page.

The numbers, and the reads each index serves, are in
[`BENCHMARKS.md`](BENCHMARKS.md#the-job-query-and-its-opt-in-indexes); how to install and check them is in
[`INTEGRATING.md`](INTEGRATING.md#the-explorer-index-set-opt-in).

<br>

## The stats rollup

`StatsRollupInterval` turns on the hourly rollup the history reads (`Stats`, `StatsSeries`, `Baselines`,
`Anomalies`) are served from; see [`INTEGRATING.md`](INTEGRATING.md#turning-the-stats-on).

- **Interval: a minute is right for almost everyone.** A pass with nothing to roll is two primary-key
  probes; a pass that closes an hour costs one indexed read of that hour's runs — 14–20 ms at 1.4k runs,
  200–430 ms at 100k. A longer interval only delays when a closed hour becomes visible.
- **Grace (`StatsRollupGrace`, 5m): how late a finish may commit.** A run finalized after its hour closed is
  missed until `RebuildStats` covers the hour. On PostgreSQL a run's finish and the rollup's hours are both
  the database's clock, so the grace only has to cover a finalize that commits late, and clock skew between
  your nodes plays no part. On SQLite, one host, the process's clock times both. Lowering it buys nothing
  but fresher hours.
- **`StatsMaxHoursPerPass` (24): the catch-up duty cycle.** Only hours with runs count against it. A first
  pass over a long history, or a catch-up after downtime, spreads across ticks at this many hours each; a
  month at a million runs rolls from scratch in 7 to 24 seconds in one `RebuildStats`, so raise it (or
  rebuild once) if you would rather catch up at once.
- **Retention must outlive the grace.** With the rollup on, `RetentionMaxAge` below one hour plus the
  grace is refused, and retention never prunes a run the rollup has not counted yet (the watermark, or
  the oldest hour it keeps while it works back through history). Keep raw runs as long as you
  want per-run drill-down (`ListRuns`, `SlowRuns`); keep rollups (`StatsRetention`, 400 days) as long as you
  want trends.
- **The write cost is fixed per job, not per read.** The analytics add about 0.4–0.65 KB of WAL per job —
  the finish-log row, the `jobs_finished` entry, and the wider run row — whether or not anything reads
  them. The [benchmarks](BENCHMARKS.md#job-analytics) break it down.

<br>

## Retry-backoff cap arithmetic

`MaxRetryBackoff` (default 1 minute) caps the exponential retry delay. It matters only when a
dependency's outages outlast the cap — then it decides whether a job's attempt budget survives the
outage or is spent partway through it.

- **The default is fine for short failures.** With a budget that fits below the cap, raising the cap
  costs nothing: an 8-attempt cohort against a simulated outage burned exactly 80,000 attempts (8.0 per
  job) whether the cap was 1 minute or 30 minutes. The exponential ladder makes attempt volume nearly
  cap-independent, so a higher cap adds no audit rows.
- **Raise the cap when outages last hours.** A 1-minute cap is reached after seven rungs, so a 25-attempt
  budget spans under 25 minutes, and every job is discarded while a 4-hour outage is still going. A 30-minute
  cap keeps climbing (`1s → 2s → … → 17m → 30m`): the same cohort was still retrying when the outage lifted, and
  drained on attempt 18, 4.5 hours in, with seven attempts left. The full 25 attempts span about seven hours.
- **The cap is not a throughput knob.** It never changes the first-attempt delay (`RetryBackoffBase`),
  only the spacing of the later rungs. Size it, and `MaxAttempts`, against your dependency's worst
  realistic outage.

<br>

## Fair shares of a queue

Equal-priority claims are strict FIFO, so a large batch enqueued first drains entirely before a small
later batch gets a single claim. Two things change that, and neither costs the claim anything:

- **A [limit](#limits) for each customer** bounds how many of its jobs are ready at once, so none can fill the queue.
- **Priority bands** mix batches that may each use every slot. With each parent's *n*-th child in the same band, the longest run of
  one parent dropped from 10,000 to 13, and each parent held at least 43.8 % of every window instead of 0 %.

The claim itself ranks nobody, because that reads every ready job: a round-robin claim took 216 ms with 166,667 ready rows in a
table of a million, against 0.06 ms, and spilled its sort to disk. See
[Fair shares of a queue](guides/enqueueing.md#fair-shares-of-a-queue) for the how-to.
