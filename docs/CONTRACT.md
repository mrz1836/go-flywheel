<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# The exactly-once contract and its limits

This page says what the runtime guarantees and what it leaves to you. A job's **state** advances exactly once.
A worker's **side effects** do not carry that guarantee, and cannot: a worker may run more than once for one job.

The first section lists what you can rely on. The second lists what you must handle yourself.

<br>

## What is guaranteed

**A claim is exclusive.** When a job is claimed, exactly one executor holds it. On PostgreSQL this is
`SELECT … FOR NO KEY UPDATE SKIP LOCKED`: concurrent claimants lock disjoint rows and skip what another already
holds, so N runners polling the same queue never hand the same job to two workers. On SQLite a claim holds the
file's write lock from before it reads, so the next one, of this process or another, finds only what it left. You
do not need your own "is anyone else working this?" check.

**A lease bounds a claim, and a heartbeat holds it while the worker lives.** The claim carries a lease
with an expiry. A live worker renews it on a heartbeat, pushing the expiry ahead for as long as it runs,
so a legitimately long job is never mistaken for a dead one. If the worker's process dies, the lease
expires and the stuck-lease sweep returns the job to the queue — the runtime's recovery path for work
lost to a crash. A crash spends an attempt like a failure does: when the crashed attempt was the job's
last (`attempt >= max_attempts`), the sweep discards the job instead, so a job that kills its process on
every attempt ends after `max_attempts` crashes rather than looping. With `DriverOpts.MaxCrashes` set, it
also discards a job on its `MaxCrashes`-th crash, counted over the job's life, whatever attempts remain.

**One clock decides when a job is due and when a lease expires: on PostgreSQL, the database's.** The
runtime writes and compares these times with the database's `now()`: a job's creation and default due time, the
claim's check that a job is due and has not expired, its lease, a renewal, a retry's or a snooze's due time (its delay added
to `now()`), the sweep's cutoff for leases, a periodic's due check and next fire, the retention cutoffs, the rate of a
limit, a node's heartbeat, and the flags and ages the reads report. A host whose clock is off therefore cannot
claim a job before it is due, nor reclaim a lease another host is still renewing. An attempt's duration and its execution
timeout are measured on the worker's own monotonic clock, since they time the work. Inside your transaction, an insert's
`now()` is your transaction's. Two times are those of their own statement instead, `statement_timestamp()`: the one an
`ExpiresIn` counts from, and the finish that `CompleteTx` stamps. A clock attached to the context with `clock.WithClock`
decides all of these times instead, except the execution timeout. That is how [a test moves
time](guides/testing.md#move-time). SQLite runs on one host and keeps that host's clock. Two consequences for your own code:
an `InsertOpts.ScheduleAt` or `ExpiresAt` you compute from your application's clock carries that clock's error, and your own
SQL that compares go-flywheel's timestamps with your application's clock sees whatever skew your hosts have. Two recorded
times come from the process instead: the insert time inside a job's UUIDv7 id, which `JobQuery.CreatedFrom` and `CreatedTo`
filter on, and a captured log line's `logged_at`.

**A fence bounds a finalize: only the attempt holding the current claim advances the job's state.** Each
claim mints a lease token, and the finalize's state update is scoped to the job and that token:
`id = $1 AND state = 'running' AND lease_token = $2 AND deleted_at IS NULL`. If the job was reclaimed
(by a sweep) or moved (by a cancel) while the attempt ran, the token no longer matches, the update
touches no row, and the attempt's outcome is *discarded* rather than racing the new claim. Whichever
attempt holds the lease wins; the other does not silently overwrite it. The discarded attempt is still
recorded: its `job_runs` row carries its real outcome with `superseded = true`, a durable trace of the
double execution beyond the `SupersedeEvent` an observer sees.

**A retry or a replay never starts a job while its attempt still runs.** `RetryJob` and
`RetryJobWithOptions` refuse a running job with `ErrJobRunning`, and with `Force` they also refuse a
finished job whose attempt still runs, such as one cancelled under it (a cancel fences the attempt without awaiting its
worker, so its run stays `started` until the worker returns). `Replay` and `ReplayByParent` refuse a `States` that names
`running` and leave such a finished job as it is. A single retry with `AllowRunning` is the one way to
re-queue a job whose attempt still runs, and it says so: that attempt keeps running and its result is
discarded, so the work runs twice at once.

**A retry can be conditional on the job's state.** With `RetryOpts.IfState`, the state is compared under the
job's row lock, in the transaction that writes the retry. A job in any other state is left unchanged and the
call returns `ErrJobStateChanged`, so of several callers who read the same state, one retries the job and the
others are told it moved, unless it is back in that state by the time they lock it.

**Every attempt is audited.** Before the worker body runs, the runtime commits a `job_runs` row with
outcome `started` — the run stub. Because it is committed first, a crash mid-attempt leaves a record,
not a gap: the sweep marks that stub `crashed` rather than deleting it, and its `id` is a stable
foreign-key target a side-effect row can reference. You always know an attempt happened, even one that
died. The sweep crashes only the run of the attempt it reclaimed: an older attempt that a retry with
`AllowRunning` left running keeps its stub `started` until it returns, so one crash is recorded once.

**A worker starts only if its attempt still holds the claim.** The stub is written under the finalize's fence. When the
job was purged, cancelled or reclaimed between its claim and its start, there is no stub and the worker doesn't run.

<a name="no-start-after-the-expiry"></a>**No attempt starts at or after a job's [expiry](guides/expiring-jobs.md).** The
statement that claims jobs leaves out one whose `expires_at` has come, so this rests on no scheduler. It holds for the first
attempt and for every later one: a retry, the end of a snooze, a job that a shutdown handed back, one whose process died. A
job that still waits then, paused, held or neither, ends as `expired`. Its state and what follows it are written in one transaction, and
of a claim and that end only one gets the job. Nor does a job past its expiry hold its `UniqueActiveKey` against an insert,
which ends it first. Its limits:

- **What counts is the claim.** A worker begins a moment after it, so one whose job was claimed just before the expiry can
  begin just after it.
- **An attempt that is running goes on,** for as long as it takes.
- **The end is written later than the expiry,** by the leading Scheduler, within about five seconds at the defaults. Until then
  the job reads as waiting, holds its group open, and holds its `UniqueActiveKey` against a retry or a replay. Where no
  Scheduler runs, only `ExpireJobs`, a `RunUntilIdle` and an insert that needs the key end such jobs.
- **A `Driver` that you wrote yourself has to leave such jobs out of its claims.** Nothing after the claim looks at the expiry.

**An outcome survives a shutdown.** The finalize transaction detaches from context cancellation
(`context.WithoutCancel`), so the end of the runner's context mid-finalize does not roll back the outcome the worker
already produced, and `Run` waits for every attempt it started.

<a name="an-attempt-that-a-shutdown-stopped"></a>**An attempt that a shutdown stopped has not failed.** When the context
given to `Run` or `RunUntilIdle` ends, by a cancel or by its deadline, each running worker's context ends with the cause
`flywheel.ErrInterrupted`. A worker that then returns an error leaves its run `interrupted`, and its job `available`: any
runner can claim it at once, its `scheduled_at` has not moved, and no attempt is spent. A job that was claimed as the
context ended goes back in the same way, without its worker being called. A `Node` ends its runners' context itself: once
the running jobs have had [their time to finish](guides/workers-and-concurrency.md#stopping-and-draining), and at once
when a component fails or `Interrupt` is called.

- **No second copy of it is running.** The job is handed back only after its worker has returned, in the transaction that
  records the attempt, and until that commits the heartbeat holds the lease. The update carries the fence above, so when a
  sweep or a cancel got to the job first, nothing is handed back.
- **It is free up to `DriverOpts.MaxInterruptions` times over the job's life,** 10 by default, counted from the job's own
  runs. After that an interruption spends its attempt: the job waits out the usual backoff, or is discarded when the
  attempt was its last, for the reason `interrupted`. So a job that is interrupted at its work every time ends. An attempt
  whose worker never started is always free, and doesn't count.

Its limits: a worker that is still running when its process exits, or when a `Node` has waited out its `DrainTimeout`,
keeps its lease, and its job is recovered by the lease sweep once the process is gone, as after a crash, and
so is every job of a process that is killed without a warning, or that can't reach its database while it stops. Each
spends an attempt. A goroutine that a worker started and did not wait for can still be running when the next attempt
begins, as after any attempt. And a worker that returns no error is recorded as succeeded, whether it finished or not.

**On SQLite, a finished job waits for a busy file.** When another program holds the file for longer than the
connection's busy timeout, the runner tries the finalize again for about one `LeaseDuration`, and doesn't call the
worker again. A finalize that is given up after that, or that fails for any other reason, leaves the job to the sweep,
and it runs again ([What a runner runs](DATABASE.md#what-a-runner-runs)). So it does when the file stays busy until the
claim has expired and the sweep gets to the file first: the late finalize is then superseded. With
`github.com/mattn/go-sqlite3`, whose errors the runner can't tell apart, a finalize that meets a file held by another
program is tried once.

**On PostgreSQL, a finished job outlives a conflict.** A finalize that PostgreSQL fails for the sake of another
transaction, with a deadlock (SQLSTATE 40P01) or a serialization failure (40001), has written nothing. The runner tries it
again for about one `LeaseDuration` too, under the same fence, and doesn't call the worker again.

**A result that cannot be stored does not run the work again.** It is refused the same way every time: a follow-up
fan-out over `DriverOpts.FollowUpLimit`, an `OnChildrenEnd` with no children, a follow-up or a continuation with
invalid tags, metadata or args, or an output JSON cannot encode. So a successful attempt that returns one is
discarded, with the reason on its run, and none of its follow-ups is enqueued. An attempt that failed, snoozed, was
cancelled or was interrupted keeps its own outcome. An output over `DriverOpts.MaxOutputBytes` is not refused: a
marker with its size and first bytes is stored in its place.

<a name="the-order-of-verdicts"></a>**A worker's verdict is explicit, and its order is fixed.** A worker steers its job by what
it returns. In order of precedence: a job cancelled under the attempt; `Result.Cancel`; `Result.Snooze`; a returned
`flywheel.Cancel`, `flywheel.Snooze` or `flywheel.Permanent` error, found with `errors.As` so wrapping
keeps it (Cancel first, then Snooze, then Permanent, when one error wraps several); then the
[end of the run](#an-attempt-that-a-shutdown-stopped), if that is what stopped the attempt, which is an interruption
whatever the error says; then a `CompleteTx` that
[lost to another transaction](#completing-a-job-inside-your-own-transaction), which is a snooze; then `ErrDecodeArgs`; an
execution timeout, which is any error that wraps `context.DeadlineExceeded`; the class the kind's `Classifier` returns;
and `ErrValidation`. Any other error is transient. A panic, `ErrValidation` and `ErrDecodeArgs` are verdicts on the job
itself, so neither an interruption nor a lost transaction takes their place. A zero or negative snooze makes the job
claimable at once. `Permanent` is not overridden by the `Classifier` or by a deadline.

**An attempt is spent by a failure, a timeout or a crash.** It is not spent by a snooze, by a deferral of a kind the
runner doesn't register, by a `CompleteTx` that lost to another transaction, or by an interruption that is still free.
Each of those raises `max_attempts` by one, because `attempt` counts every claim and never goes down.

**Middleware runs where the worker runs, under the same guarantees.** `RunnerConfig.Middleware` wraps each
attempt of a registered kind, outermost first. The chain starts after `OnStart` and after the lease
heartbeat starts, so the claim is held while it runs. It runs on the worker's context, so a cancel or the end
of the run reaches a middleware, and a timeout covers it as well as the worker.
It runs inside the panic recovery, so a middleware's panic costs one attempt and is recorded with its stack,
as a worker's is; a worker's own panic is recovered at the end of the chain first, so every middleware sees
it as an error. What the chain returns is what the verdict above is decided from, and `Attempt.Outcome`
reports that verdict to a middleware before it is recorded. `OnFinish`, `OnRetry` and `OnSupersede` fire
after the whole chain has returned, and report what it returned. A middleware that does not call `next`
skips the worker, and its result is recorded all the same. The context a middleware passes on reaches the
worker only: the finalize, and the follow-ups it inserts, run on the Runner's own context.

**A panic in a worker costs its attempt at most, never the process.** One in `Work`, in a middleware, in the
worker's `Timeout`, or in the `Error` method of what it returned, as of a nil pointer to an error type, fails the attempt as
an error does, and the run keeps its stack. After one in `Timeout` the worker
is not called, since it would run without its bound. One in `Classify` or `NextRetry` decides nothing: the attempt has
the class, or the job the wait, that it would have without that method. One in an `InsertHook`, while a finalize inserts
a follow-up or a continuation, leaves that job without what the hook adds, and the finished work stands. One in the
`MarshalJSON` of a follow-up's metadata discards the job that returned it, as metadata that is refused does. A panic in one of
the worker's three methods, or in the hook, is logged at warn. Other code of yours is not covered: a panic on a goroutine
that you start, in an `Observer`, in the `Is`, `As`, `Unwrap` or `Fingerprint` method of an error, or in the `MarshalJSON` of an
output or of args ends the process.

**Enqueue is idempotent under a unique key, and enqueue-in-transaction is atomic with your state.** An insert
carrying `UniqueKey` collides with any job that bears that key, terminal or not, and returns
`ErrAlreadyEnqueued` instead of creating a duplicate; `UniqueActiveKey` does the same only while a job is still
live and has not expired. A `UniqueKey` holds until its job is deleted: `DeleteJob`, a bulk delete, `PurgeJob`, and retention
each free it, and `RestoreJob` does not take it back, so an "at most once, ever" that must outlive retention needs the key
kept somewhere retention does not prune (see [`COOKBOOK.md`](COOKBOOK.md)). The error is an `*AlreadyEnqueuedError` that
names the job holding the key (`errors.As`), so a caller can join that job instead of dropping the request. Passing
`InsertOpts.Exec`, your transaction wrapped as an executor (a pgx or `database/sql` one, or the `*sql.Tx` under an ORM's),
writes the job row on your transaction, so the job exists **if and only if** your own state change commits — the
transactional-outbox pattern, without a separate outbox table. A collision on your transaction leaves your transaction usable
at READ COMMITTED, PostgreSQL's default: the keyed insert skips the duplicate rather than failing, so your own writes still
commit. Under REPEATABLE READ or SERIALIZABLE, a collision with a holder that committed after your transaction took its
snapshot surfaces as PostgreSQL's serialization failure (SQLSTATE 40001), which such a caller already has to retry; the
retried transaction sees the holder and gets the `*AlreadyEnqueuedError`. See [`COOKBOOK.md`](COOKBOOK.md).

**A batch is inserted whole, or not at all.** [`InsertBatch`](guides/what-runs-next.md#start-a-batch-from-anywhere) writes
the jobs, the row that stands for them and what follows them in one transaction, or in a savepoint of yours. No runner sees
a part of a batch, so no item ends before what follows the batch is known. When a job holds any of its keys, nothing is
written, and the `*AlreadyEnqueuedError` comes with the holder for every item, also when the holder was inserted at the same
moment. In your own transaction the terms are those of an insert, above.

**What follows a job is enqueued in the transaction that ends it.** Whatever ends the job inserts its
[continuations](guides/what-runs-next.md) with the state it writes: a finalize, `CompleteTx`, a cancel, the lease sweep
that gives up on a job whose process died, or whatever ends one that [expired](#no-start-after-the-expiry). So each is
enqueued exactly once for each end, and no end goes without it. The same holds for the end of a parent's children, and of a
batch: the children take turns on the parent's row, so when several end at once, exactly one of them is the last. Its limits:

- **A retry, a snooze, a reclaim and a job that a shutdown handed back are no ends.** A finished job that somebody
  retries by hand can end again, and what follows it is then enqueued again.
- **What is enqueued is a job like any other.** Its worker can run more than once, and it can fail.
- **What a kind declares in its `Defaults`** reaches a job through somebody who knows the worker, which can come too late
  for a cancel ([A kind's own list](guides/what-runs-next.md#a-kinds-own-list)).
- **A statement of your own that changes a job's `state`** enqueues nothing.

**What a continuation needs is kept until it has finished.** Nobody can delete, purge or prune a finished job while
something is still to follow it or its group, or while what follows has not finished ([What is
kept](guides/what-runs-next.md#what-is-kept)). So the end of a group counts every child it had, and the job that
follows finds each one. A removal that meets the last end of a group is refused, or comes first, and is then not
counted. The row of a batch can't be deleted until its items have finished, and retention keeps it until they are gone,
so its `UniqueKey` holds for as long. Two things are not covered: a child that finished before its parent declared
what follows can be removed until it does, and a statement of your own that deletes from `jobs` asks nobody.

<a name="a-limit-holds-across-the-fleet"></a>**No more jobs of one key have a place than their [limit](guides/limits-and-admission.md)
allows, over every process and queue.** With a `MaxConcurrent` of N, at most N jobs with the same name and key are claimed or
ready to be claimed at any moment. One transaction holds the key, counts the jobs that have a place, and lets in what fits, so
two processes can't both give away the last one. A place is the job's own state, and no counter beside it: it comes and goes in
the transaction that writes the state, so no crash loses one or leaves one taken. Under a `Rate`, the jobs of a key become due
one `Interval / Rate` apart, after at most `Burst` together, whichever process lets them in.

**No job that waits for a limit is forgotten.** The end of a job lets in the next one of its key, in a transaction of its own
right after the commit. Where a process dies between the two, the lease sweep does it. It looks at 10,000 of the keys in use
each `SweepInterval`, so it takes half a minute at most at the defaults, and longer only with more keys than that. `Sweep` and
`SweepWithOptions` look at all of them.

Their limits:

- **What counts is the place, and not the worker.** A cancel frees the place at once, and so does the sweep when it discards a
  job, though a worker that ignores its context goes on. Until it returns, more than `MaxConcurrent` can be at work. A
  retry with `AllowRunning` runs two attempts of one job in one place.
- **When the runners are behind, starts bunch up.** Jobs become due at the pace of the rate, and wait for a slot like any other.
  At most `Burst` and two seconds' worth of the rate wait so, and no more than `MaxConcurrent`, and then start together
  ([with numbers](guides/limits-and-admission.md#how-fast-they-start)).
- **Within a key, the order is that of the claim,** by priority and due time. It isn't strict: a job that fails gives its place to
  the next one, and one whose row is locked at that moment is passed over.
- **A name without a rule holds nothing back.**
- **It rests on every process running a release that knows limits,** and on nobody writing a job's `state` by hand.
  [An older one](UPGRADING.md#no-limit-before-every-process-is-replaced) can pass a limit.

**Each wall-clock time a cron names is one fire, even when the clocks change.** In the cron's zone, a time the
clocks skip fires at the first moment after the gap, and a time they repeat fires the first time only. Skipped
times that land on one moment are one fire. A cron that runs in every hour of the day follows real time instead:
it fires whenever the wall clock matches, in a repeated hour too. This is one fire enqueued, not one execution:
the job's worker can run more than once, as any job's can ([below](#what-is-not-guaranteed)). The usual limits
hold: the catch-up policy decides which missed fires still run, a paused schedule fires nothing, `OverlapSkip`
skips a fire while an earlier one is live, and a fire past its kind's expiry isn't run. See
[Time zones and clock changes](guides/periodic-jobs.md#time-zones-and-clock-changes).

**A periodic schedule with `OverlapSkip` has at most one live fire.** Each of its fires carries the unique
active key `flywheel:periodic:` plus its slug, beside the bucket's unique key, so the database's unique index
refuses a second fire while one is available, scheduled, running, retryable, paused or held: across any number of
Schedulers ticking the schedule at once, with or without the election, and against a manual run, since
`TriggerPeriodic` carries the key too. A bucket refused this way is skipped, never queued for later. A fire that has
[expired](#no-start-after-the-expiry) refuses nothing: the next one ends it. What the
key does not cover: fires enqueued before the schedule switched to `OverlapSkip` carry no key, the follow-ups
and continuations of a fire's job carry none, and a job a host enqueues with the reserved key
holds the schedule as a fire would. See [Overlap and catch-up](guides/periodic-jobs.md#overlap-and-catch-up).

<br>

## What is not guaranteed

**Exactly-once execution of side effects is not guaranteed, and cannot be.** A worker that makes an external
call — charges a card, sends an email, writes to another system — and is then killed *after* the call returns
but *before* its finalize commits will run again on recovery (unless that was its last attempt, or its
`MaxCrashes`-th crash, which discards the job), and make the call a second time. So will one that a shutdown
stopped after the call. Every system that recovers work after a crash has this window. The runtime guarantees exactly-once **state advance** (the job moves forward
once), not exactly-once **side effect** (the external call happens once). The window lies between the side
effect's completion and the finalize's commit. One kind of effect can close it outright: a write to the database
go-flywheel's own tables are in, completed in the same transaction (see
[Completing a job inside your own transaction](#completing-a-job-inside-your-own-transaction)).

**A worker performing a non-idempotent external operation must make it idempotent** — and the runtime
hands you the key to do it. `Job.EffectKey(name)` returns `Job.ID + ":" + name`. It is the same on every
attempt of the job: a retry after an error, a snooze, an interruption, a reclaim after a crash, a forced retry and a
replay all run the same job, so they all carry the same key. Use it as the idempotency key on the external
request, the conditional-write predicate, or the dedup check:

- An idempotency key on the outbound request (most payment and messaging APIs accept one) — pass
  `Job.EffectKey("charge")`, with a constant name for each effect, so one job can key several.
- A conditional write — insert a row keyed by `Job.EffectKey(...)`, and let a unique-constraint violation
  tell you a prior attempt already claimed the effect. A claim is not a completion: see "Insert first, then
  call" below for telling an effect that finished from an attempt that died mid-call.
- A dedup check on the effect's own record — look up `Job.EffectKey(...)` in your own ledger for a row marked
  done; a lookup that only finds nothing proves nothing when two attempts can overlap (see below).

**Do not use `Job.RunID` as the key.** `RunID` is the id of this attempt's `job_runs` row, and every attempt
gets a new one. A retry after a crash between the call and the finalize carries a different `RunID`, so the
provider, or your unique constraint, sees a new key and the effect happens again. `RunID` is for linking a
record to the attempt that made it, and for logs. Because the run stub is committed before the worker body,
a row you write during the attempt may set its foreign key to `Job.RunID` safely — the `job_runs` row
already exists.

**Keys follow the job.** A forced retry of a finished job (`RetryJobWithOptions` with `Force`) and a replay
re-run the same job, so they reuse its keys: one job, one effect. To repeat an effect on purpose, enqueue a
new job; a new job has new keys. A provider keeps an idempotency key only for so long (often 24 hours), and a
request after that is a new request. For an effect that must never repeat, keep your own ledger with a unique
constraint on the `EffectKey` and consult it too.

**Insert first, then call.** Two attempts of one job can run at once: a reclaim does not stop the old
worker, and `RetryOpts.AllowRunning` re-queues a job whose attempt is still running. A ledger you check
before the call (look, find nothing, call) lets both attempts through. Insert the ledger row first, under the
unique constraint, and call only if your insert won; then mark the row done after the call. A row inserted
but never marked done is an attempt that died mid-call, and the next attempt decides whether to call again
(safe when the provider honors the key).

**The lease is a liveness mechanism, not a mutual-exclusion primitive.** It answers "is the worker still
alive?", not "is anyone else allowed to touch this?". With the heartbeat disabled or failing, a slow
worker can have its job reclaimed and re-dispatched while it is still running. The fence then protects the
job's state, because the slow attempt's finalize is discarded, but it does not stop the side effects from
happening twice: both attempts ran their external calls. Do not treat holding a lease as holding a lock over
a shared external resource.

**The sweep waits a grace past the lease, and a runner can cancel a worker whose claim is gone.** A sweep
reclaims a job only once its lease has been expired for longer than `DriverOpts.ReclaimGrace` (60 seconds
by default), so a database outage that stops every renewal does not make the next sweep reclaim every
running job; each runner renews first, and a renewal is fenced on the lease token, not the expiry. The grace
narrows the window in which two attempts of one job overlap. It does not remove it: an outage longer than
the lease plus the grace, or a worker stalled that long, still ends in a reclaim while the original runs.
By default that worker runs on and its result is discarded. `RunnerConfig.CancelOnLostClaim` instead
cancels its context with the cause `ErrClaimLost` when the runner finds the claim gone, for workers written
to stop safely mid-step. It shortens the overlap; it does not make the lease a lock.

**A worker that ignores its context runs to completion regardless of timeout.** The runtime cancels the worker's
context when its execution timeout elapses, and when the runner's own context ends
([Stopping and draining](guides/workers-and-concurrency.md#stopping-and-draining)), but it cannot stop a worker that does not check `ctx.Done()`. An
expired lease cancels nothing by itself (see above). A goroutine ignoring cancellation runs until it returns on
its own. Honor the context in any worker whose duration you need bounded.

**A cancel stops a running worker only when its runner opts in, and only a worker that listens.** By
default a cancel fences a running attempt's result and its worker runs on. With
`RunnerConfig.CooperativeCancel`, the first renewal after the cancel cancels the worker's context with the
cause `ErrJobCancelled`, as long as the database answers the state read that follows it; the fence still
discards whatever the worker returns. A claim lost to anything but a cancel (the sweep's reclaim, a retry)
cancels a worker only under `RunnerConfig.CancelOnLostClaim`.

**What follows a job that was cancelled, crashed or expired may run beside its worker.** Neither a cancel nor the lease sweep
waits for the attempt that held the job. And a job that the sweep, or a retry with `AllowRunning`, had put back can be
cancelled or expire before its old worker returns. `EndedJob.AttemptMayRun` says so to the job that follows. A retry of the
first job doesn't stop what follows it already: an undo asks `EndedJob.StillEnded` before it undoes anything.

**A lowered limit holds back new work, and takes nothing back.** The jobs that have a place under a rule go on, and no other
gets in until there is room under the new one. So it is with a `SetQueueConcurrency` cap below what a runner runs. A rule holds
at once, for all processes together. A cap lands within one queue-state refresh, and binds each runner on its own.

**Wake-ups are hints.** With a `Wakeups` hub, go-flywheel wakes runners once it commits work that makes jobs
runnable, so an idle runner claims the work at once rather than at its next poll. No delivery depends on a
wake: a runner polls as it always has, so a wake that is dropped, coalesced, or never sent (an insert on your
transaction whose executor offers no `AfterCommit`, a notification whose connection failed) costs latency,
never a job, and a wake never makes a job claimable before it is due. A wake goes out only after the commit,
since a runner woken before it would find nothing to claim, and a rollback sends none. The PostgreSQL `NOTIFY`
that carries a wake to other sessions never runs in your transaction, nor in one of go-flywheel's: a
transaction that issues `NOTIFY` takes a database-wide lock at its commit and holds it through a synchronous
standby's confirmation, and it fails to commit when the notification queue is full, so a stalled listener
could otherwise fail your own writes. The hub sends it after the commit, on a connection of its own.

A hub that listens (`WakeupsOpts.Listen`) takes the same notifications in and wakes its runners that serve each
queue named; it never sends them on, so two processes cannot echo a wake back and forth. The same holds there: a
notification sent while it was not listening is lost, so it wakes all of its runners once on every connect; a
connection that cannot receive notifications, such as one behind a transaction-mode pooler, is found out by a
probe it sends itself, after which the runners poll; and a wake it receives makes nothing claimable that was not
claimable already.

**The scheduler elects a leader.** Any number of Schedulers may run on one database: two replicas, a
rolling deploy's overlap, or a scheduler on every node. They elect one leader through a lease, a row of
`job_leaders`, and only the leader runs what `Scheduler.Run` drives:

- the periodic tick, the pass that lets held jobs in, the lease sweep, the expiry pass, retention, the queue-health pulse, the
  stats rollup, the queue samples, and the reconcile of declared periodics, and, inside a registering `Node`, the prune of old
  node rows;
- every Scheduler still applies its declared `Periodics` on start, and retries what it could not apply,
  so each deploy lands its declaration whether or not it leads. `ReplacePeriodics` applies a new declaration
  the same way, in one transaction.

The guarantees, and what each rests on:

- **The database's clock times the lease.** The leader renews it every `LeaderRenewInterval` (5 s) for
  `LeaderLease` (15 s) from the database's `now()` on PostgreSQL, the process's clock on SQLite. A
  standby takes a lease that has run out, at its next `LeaderPollInterval` (5 s), so a killed leader is
  replaced within about a lease and a poll.
- **A paused leader stands down before anyone could take over.** The leader measures its own deadline, a
  lease less one renewal interval after the start of its last successful renewal, on its monotonic clock,
  by a timer of its own, whatever the table says. A renewal stuck on a dead connection does not hold it in
  office.
- **Every pass is fenced.** A counter, the fence, grows each time the lease passes to another holder.
  Every transaction a leader's pass begins (a sweep batch, a pass over held jobs, an expiry batch, a retention batch, a rollup
  hour, a fire's history, a queue sample) first checks that the lease is still its holder's, under its fence, and
  unexpired. A pass that finds otherwise writes nothing and ends the leader's term at once. On PostgreSQL
  the check holds the row `FOR KEY SHARE` until the transaction ends, so a takeover waits for a pass in
  flight, and limits the transaction's idle time to one lease, so a leader frozen inside one has its
  session ended by the server rather than blocking the takeover until it wakes. On SQLite, the transaction
  holds the file's write lock from its start, so a takeover waits for it; a leader frozen inside one holds
  that lock until it wakes.
- **What stays unfenced is idempotent.** Writes outside a transaction carry no fence: a fire's job insert
  collides on its bucket's unique key, and, with `OverlapSkip`, on the schedule's active key while a fire is
  live, so a deposed leader's fire can't make a second; a fire's cursor-only advance writes what a duplicate
  would, the reconcile's inserts do nothing when the slug exists, and the rollup's range prune and the node
  prune delete by predicate.
- **A clean shutdown hands over at once.** A Scheduler whose `Run` returns while it leads gives the lease
  up, and a standby takes it at its next poll.

**`Tick`, `Sweep`, `ExpireJobs`, `PruneRetention`, `RollupStats`, `ReconcilePeriodics`, `ReplacePeriodics` and
`SampleHealth` act whether or not the Scheduler leads.** The election gates only the activities `Run`
drives, so a host that drives maintenance by hand keeps doing so. Two sweeps take disjoint batches, two expiry passes do
too, two that let held jobs in take turns at each key, and fires collapse on their bucket.

**`Sweep` and `SweepWithOptions` are the same pass without a Scheduler,** ungated in the same way. The
driver decides the reclaim grace and the crash limit, so pass the runners' driver when it has options. `ExpireJobs` and
`ExpireJobsWithOptions` are the expiry pass in the same way, and need no driver.

**`SchedulerConfig.Election: ElectionSole` changes one thing: who may take a live lease.** The first campaign
of `Run`, and only that one, takes the lease whatever its expiry and raises the fence. Every guarantee above
that rests on the fence holds: a holder deposed this way writes nothing in its next pass. What it gives up is
stability, since any Scheduler that starts in this mode deposes the leader, so it is for a host that runs one
Scheduler by construction.

**`SchedulerConfig.Election: ElectionOff` restores the behavior before the election:** every Scheduler
runs every activity, and two double the sweep, retention and sampling load. Turn it off only to compare.
[`RUNBOOK.md`](RUNBOOK.md#the-scheduler-elects-a-leader) has the operator's side.

<br>

## Completing a job inside your own transaction

The window above has one case the runtime can close outright: a worker whose effect is a write to the same
database go-flywheel's tables live in, such as a state change, a ledger row or an aggregate. A worker that
commits that write and then returns leaves the Runner to record the outcome in a second transaction, and a
crash between the two commits makes the write again on the next attempt. `CompleteTx` puts both in one
transaction, yours. Begin it with the executor the runner has, which works the same on PostgreSQL and on SQLite:

<!-- snippet:complete-tx -->
```go
tx, err := db.(flywheel.Beginner).Begin(ctx) // db is flywheel.WrapSQL(sqlDB), or pgxexec.Wrap(pool)
if err != nil {
    return flywheel.Result{}, err
}
defer func() { _ = tx.Rollback(ctx) }() // does nothing after the commit
if _, err := tx.Exec(ctx, `UPDATE accounts SET balance = balance + $1 WHERE id = $2`,
    job.Args.Amount, job.Args.Account); err != nil {
    return flywheel.Result{}, err
}
if err := flywheel.CompleteTx(ctx, tx, job, flywheel.Result{}); err != nil {
    return flywheel.Result{}, err // ErrClaimLost: another attempt owns the job now
}
return flywheel.Result{}, tx.Commit(ctx)
```

A transaction that your own code began goes in wrapped: a pgx one as `pgxexec.Wrap(tx)`, and a `*sql.Tx` as
`flywheel.WrapSQL(tx)`, which on SQLite needs `flywheel.WithDialect(flywheel.DialectSQLite)` as well
([Cookbook](COOKBOOK.md#5b-commit-a-database-write-and-the-jobs-completion-together--completetx)). There it takes no turn
among the writers ([Writers on SQLite](DATABASE.md#writers-on-sqlite)), so prefer `Begin`.

**The guarantee.** `CompleteTx` writes on your transaction what the Runner's finalize writes for a success,
through the same code: the job's state advance, `Result.FollowUps` and `Result.OnChildrenEnd`, what follows the
job or the group it ends, and the attempt's run row with its finish entry. Your write and the job's completion then
commit together or not at all. A crash before your commit leaves neither, so the sweep reclaims the job and
the next attempt makes the write once. A crash after it leaves both: the job is already `succeeded` and holds
no lease, so the sweep never reclaims it and no runner claims it again.

**The same fence.** The state advance carries the finalize's fence (`id = $1 AND state = 'running' AND
lease_token = $2 AND deleted_at IS NULL`), so only the attempt that holds the claim can complete the job. An
attempt whose job the sweep reclaimed, or an operator cancelled or retried, gets `ErrClaimLost`, wrapped: roll
back and return. `CompleteTx`'s statements run in a savepoint, so a failure undoes only them and leaves your
transaction usable.

**What the Runner does after.** When `Work` returns, the Runner reads the attempt's run row, one read by
primary key. If your commit landed, the job is done: the Runner reports the success to `OnFinish`, never to
`OnSupersede`, and finalizes nothing. If you rolled back, it finalizes what `Work` returned, as it would have
without `CompleteTx`. So `Work` must commit or roll back before it returns. With a `Wakeups` hub, the
follow-ups wake their queues only after your commit: through your transaction's `AfterCommitter` when it has
one, otherwise from the Runner once its read has seen the commit.

**A late error does not undo a commit.** An error `Work` returns after its commit changes nothing: the Runner
logs it at warn (`jobs: worker returned an error after completing its job in its own transaction; the completion
stands`) and ignores the `Result` returned with it. The job and your write are committed.

**Call it last.** From its state advance until your commit, your transaction holds the job's row on
PostgreSQL, and the database's write lock on SQLite. Until then:

- **The attempt's own lease renewal waits.** One that waits too long logs `lease renewal failed` and retries. Once the
  commit lands, the heartbeat stops quietly: a claim the attempt completed is not a lost one.
- **On PostgreSQL, jobs of the same [group](guides/what-runs-next.md#groups) can wait.** When something follows the children
  of a parent, those that end take turns on its row. A result with an `OnChildrenEnd` also holds the live children the job
  already has, and waits for one that is just ending. A running parent waits for a child only when it was retried and still
  has the list of its run before.
- **On SQLite, every other write to the file waits.**

**A conflict costs no attempt.** On PostgreSQL `CompleteTx` can lose to another transaction: with a deadlock (SQLSTATE
40P01), or, in a transaction stricter than `READ COMMITTED`, with a serialization failure (40001). Such a transaction keeps
the view it began with. When something follows the parent's children, and the parent or another child has changed since,
`CompleteTx` can't tell whether this job is the last of its group, and fails.

Roll back and return the error, wrapped or not. The Runner snoozes the job for a random time of up to a second, with the
error on its run, so no attempt is spent, and your write is made again. In a wide group that can happen several times; it
stops as the others finish. What your worker says of the job itself still counts: a returned `Cancel`, `Snooze`,
`Permanent` or `ErrValidation`, and a panic.

**Use `READ COMMITTED`.** It is PostgreSQL's default, and meets none of the 40001s. Under a stricter level:

- **Some of them do cost an attempt:** one on a row of your own, one on the job's row, which a lease renewal changes during a
  long transaction, and one that comes at your own commit, as it can under `SERIALIZABLE`.
- **A child also loses to its parent's lease renewal.** While the parent runs, a transaction that takes longer than the
  parent's renewal interval is snoozed again and again.
- **A parent can miss a child.** One that names what follows its children judges them by the view its transaction began
  with, without an error, so it doesn't see a child that was added, retried or replayed since.

**The finish is your statement's time.** On PostgreSQL the job's and the run's finish are the start of
`CompleteTx`'s own statement (`statement_timestamp()`), not the start of your transaction, which may have
begun long before; follow-ups get your transaction's `now()`, as any insert in it does.

**Successes only.** A snooze, a retry or a cancel decides when the job runs again, not anything about your
data, so those stay with the Runner: return them from `Work`. `CompleteTx` refuses a `Result` that carries
`Snooze` or `Cancel` with a `*ValidationError`, as it does a pool in place of a transaction and a second call
in one attempt. A failure that must undo your write is a rollback and a returned error.

Which tool for which effect:

| The effect | The tool | Why |
|---|---|---|
| A call to another system: a payment API, an email, another service | `Job.EffectKey(name)` as its idempotency key | The call can repeat; the key makes its effect happen once |
| A write to the database go-flywheel's tables are in | `CompleteTx` on the transaction that makes the write | The write and the job's completion commit together, so neither happens without the other |
| More work that must follow the job | `Result.FollowUps`, returned from `Work` or given to `CompleteTx` | It is enqueued in the transaction that completes the job, by either path |
| An effect that must be taken back when the job fails for good | `OnEnd` with `EndFailure`, in the worker's `Defaults` or at the insert ([an undo](guides/what-runs-next.md#undo-a-job-that-failed-for-good)) | It is enqueued in the transaction that ends the job, also when its process was killed |

<br>

## What a host must make idempotent — a checklist

For each non-idempotent effect a worker performs, decide how a re-run is made safe, and use the seam the
runtime provides.

| The effect | Why a re-run is possible | The seam to use |
|---|---|---|
| An external API call with a side effect (charge, send, provision) | The process can die after the call returns and before finalize commits | Pass `Job.EffectKey(name)` as the request's idempotency key |
| Writing a row from an external response | Same window; the write can repeat | Key the row on `Job.EffectKey(name)` (unique) so the second write conflicts; set a foreign key to `Job.RunID` only to record which attempt wrote it |
| Recording that a side effect happened | The ledger write itself can repeat | Insert keyed by `Job.EffectKey(name)` *before* the call; a unique-constraint violation means an attempt already claimed the effect, and the row's done mark says whether it finished |
| A write to the database go-flywheel uses (a state change, a ledger row, an aggregate) | The process can die after your commit and before the finalize commits | Complete the job on the same transaction with `CompleteTx`, so the write and the completion commit together |
| Enqueuing follow-up work | A retried attempt re-enqueues | Give the follow-up a `UniqueKey`, or return it via `Result.FollowUps` so it is enqueued atomically inside the finalize (exactly once with the state advance) |
| A multi-step external workflow | Any step's completion can outlive the finalize | Make each step individually idempotent on its own `Job.EffectKey(step)`, or checkpoint progress in your own table keyed by it |
| Mutating shared external state under a "lock" | The lease is liveness, not mutual exclusion | Do not rely on the lease; use a conditional/compare-and-swap write against the external system |

In short: **the runtime advances the job's own state exactly once; you make each external effect idempotent,
keyed on `Job.EffectKey`.** A worker whose external effects are all idempotent on that key then behaves as
exactly-once from end to end. A write to go-flywheel's own database needs no key at all when the job completes
in the write's transaction (`CompleteTx`).

<br>

## What SQLite does differently

SQLite is a supported dialect, and every guarantee above holds on it. These are the places where it behaves
differently from PostgreSQL.

| Where | PostgreSQL | SQLite |
|---|---|---|
| Writers | side by side: a transaction locks the rows it writes, and a claim skips those (`SKIP LOCKED`) | one at a time: a claim, a renewal, a finalize and each write of yours take turns at the file. The jobs run side by side all the same, as many as `RunnerConfig.Concurrency` says |
| Wake-ups from another process (`WakeupsOpts.Listen`, `WakeupsOpts.Notify`) | through `LISTEN`/`NOTIFY` | not available: a hub wakes the runners of its own process, and others poll |
| A power loss, or a crash of the operating system | keeps every commit, unless you turn `synchronous_commit` off | with `synchronous=NORMAL` it can undo the last commits, so that a job runs again or an enqueue is gone; `FULL` keeps them. A crash of the process undoes none |
| Whose clock stamps and compares times | the database's `now()` | the process's clock: SQLite runs on one host |
| `JobQuery.ArgsContains`, `JobQuery.MetadataContains` | match with `@>` | refused: `QueryJobs` and `CountJobs` return `ErrUnsupportedDialect` (after the same field checks, so a bad filter is a `*ValidationError` on both) |
| `JobQuery.ErrorContains` | matches the latest attempt's error message with `ILIKE`, inside a created window of at most `MaxContainmentWindow` | refused the same way: `ErrUnsupportedDialect`, after the window checks |
| A capped count (`CountJobs` past its cap) | `Estimate` is the planner's estimate of the full count | `Estimate` is 0 |
| `JobQuery.Tags` | served by `jobs_explore_tags`, a GIN index, when installed | read through `json_each` with no index; `ExplorerIndexSet("sqlite")` has no tags entry |
| `ScheduledFrom`/`To`, `FinalizedFrom`/`To`, and the `scheduled` and `finished` sorts and their cursors | compare instants | compare the stored text, as `ListFinished` does, which sorts as the times do: every time is stored in UTC, whatever zone it was given in. Times an earlier release stored in another zone are converted by `Migrate`, and before a process first claims, sweeps or fires |

Times read back in UTC on SQLite. The connection has rules of its own, WAL and a busy timeout among them: see the
[Embedder SQLite checklist](RUNBOOK.md#embedder-sqlite-checklist). [Writers on SQLite](DATABASE.md#writers-on-sqlite)
says how writes take turns.

<br>

The `jobs:` and `flywheel:` prefixes of log messages are stable too, so an alert may match them.
[`COMPATIBILITY.md`](COMPATIBILITY.md) says what a release may change.
