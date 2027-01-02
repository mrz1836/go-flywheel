<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Enqueue cookbook

Recipes for enqueueing a job once, joining one in flight, making side effects safe to repeat, dropping work that comes too
late, sharing a queue between customers, and recording who enqueued a job. Most name the anti-pattern they replace. For the guarantees underneath them, see
[`CONTRACT.md`](CONTRACT.md). To check in a test that your code follows one, see
[Testing your jobs](guides/testing.md).

<br>

## Contents

- [1. Enqueue this exact unit of work at most once](#1-enqueue-this-exact-unit-of-work-at-most-once--uniquekey)
- [2. At most one active job per subject](#2-at-most-one-active-job-per-subject--uniqueactivekey)
- [3. Enqueue or join the in-flight job, then wait](#3-enqueue-or-join-the-in-flight-job-then-wait--alreadyenqueuederror--waitforjob)
- [4. One job per time bucket](#4-one-job-per-time-bucket--the-bucketed-key)
- [5. Correlate a side effect to the attempt that produced it](#5-correlate-a-side-effect-to-the-attempt-that-produced-it--jobrunid)
- [5a. Make an external call happen once](#5a-make-an-external-call-happen-once--jobeffectkey)
- [5b. Commit a database write and the job's completion together](#5b-commit-a-database-write-and-the-jobs-completion-together--completetx)
- [6. Choosing between them](#6-choosing-between-them--the-decision-table)
- [7. Record who enqueued a job](#7-record-who-enqueued-a-job--an-insert-hook-tags-and-metadata)
- [8. Stop retrying, snooze or cancel from deep inside a helper](#8-stop-retrying-snooze-or-cancel-from-deep-inside-a-helper)
- [9. Enqueue inside your own transaction](#9-enqueue-inside-your-own-transaction--pgx-databasesql-or-an-orm)
- [10. Undo a job that failed for good](#10-undo-a-job-that-failed-for-good--insertoptsonend)
- [11. Insert many jobs, and one that runs after them all](#11-insert-many-jobs-and-one-that-runs-after-them-all--insertbatch)
- [12. Drop work that comes too late](#12-drop-work-that-comes-too-late--insertoptsexpiresat)
- [13. Two at a time for each customer](#13-two-at-a-time-for-each-customer--insertoptslimit)
- [14. A rate for each API key](#14-a-rate-for-each-api-key--limitrule)

<br>

## 1. Enqueue this exact unit of work at most once — `UniqueKey`

Deduplicate a webhook delivery, a one-time migration, an idempotent command: the same logical unit must
produce at most one job. `UniqueKey` collides with any job that bears the key, finished or not, and returns
`ErrAlreadyEnqueued`, until that job is deleted by you or by retention (see the end of this recipe).

<!-- snippet:unique-key -->
```go
_, err := flywheel.Insert(ctx, client, ProcessWebhook{DeliveryID: id}, flywheel.InsertOpts{
    UniqueKey: "webhook:" + id,
})
if errors.Is(err, flywheel.ErrAlreadyEnqueued) {
    return nil // already submitted; treat as success, not an error
}
if err != nil {
    return err
}
```

The error also names the original job: `errors.As` into a `*flywheel.AlreadyEnqueuedError` and its
`ExistingID` is the job holding the key, ready to report or inspect.

**The job cannot be enqueued again while it holds the key,** even after it succeeded. To run that unit of work
again, retry or replay the job rather than enqueueing another:

<!-- snippet:rerun -->
```go
// Re-run one job by id. Force re-runs a terminal job (plain RetryJob refuses one
// with ErrJobTerminal), and ResetAttempts restores its attempt budget...
err := flywheel.RetryJobWithOptions(ctx, db, jobID, flywheel.RetryOpts{Force: true, ResetAttempts: true})
if err != nil {
    return err
}
// ...or every failed child of one parent.
_, err = flywheel.ReplayByParent(ctx, db, parentJobID, flywheel.ReplayOpts{})
```

If a later run is expected rather than exceptional, use recipe 2: `UniqueActiveKey` frees when the job
finishes.

**Deleting the job frees the key.** `DeleteJob`, a bulk delete, and `PurgeJob` free it at once, and
`RestoreJob` brings the job back without it.

**Retention frees the key.** `DeleteFinishedJobs` (and the scheduler's retention pass) hard-deletes a
terminal job once it is older than the window, and with the row goes the key: the next `Insert` with it
lands and runs the work again. When "at most once" has to outlive retention, hold the key where retention
cannot reach it. Either keep retention off, or its window longer than the key must hold, or record the key
in a table of your own under a unique constraint, written in the same transaction as the enqueue
(`InsertOpts.Exec`), so your table, not the job row, refuses the second submission.

<br>

## 2. At most one active job per subject — `UniqueActiveKey`

One open order per account, one active investigation per person, one sync in flight per repository.
`UniqueActiveKey` collides only with a
*still-live* job carrying the same key (available, running, retryable, scheduled, paused, or held) and frees
once that job reaches a terminal state, so the next request after the current one finishes enqueues
normally. A job that has [expired](guides/expiring-jobs.md#unique-keys) doesn't hold it either: the insert ends that job and
lands.

<!-- snippet:unique-active-key -->
```go
_, err := flywheel.Insert(ctx, client, SyncRepo{RepoID: repoID}, flywheel.InsertOpts{
    UniqueActiveKey: "sync:" + repoID,
})
if errors.Is(err, flywheel.ErrAlreadyEnqueued) {
    return nil // a sync for this repo is already in flight
}
if err != nil {
    return err
}
```

The unique index makes the check in the insert itself, and the error names the job in flight: `errors.As` into a
`*flywheel.AlreadyEnqueuedError` and read its `ExistingID`. A caller that needs the result can wait on that job,
as recipe 3 shows.

**The second request is refused, and not run later.** When each request is work of its own, and only must not run beside
the others, give the subject a limit of one ([recipe 13](#13-two-at-a-time-for-each-customer--insertoptslimit)).

**The anti-pattern it replaces:** a scan of the kind's live jobs before the insert.

```go
// ANTI-PATTERN: reads and decodes every live job of the kind.
rows, err := db.Query(ctx, `SELECT args FROM jobs WHERE kind = $1 AND deleted_at IS NULL
    AND state IN ('available', 'running', 'retryable', 'scheduled', 'paused', 'held')`, "sync_repo")
if err != nil {
    return err
}
defer rows.Close()
for rows.Next() {
    var raw []byte
    if err := rows.Scan(&raw); err != nil {
        return err
    }
    var args SyncRepo
    if err := json.Unmarshal(raw, &args); err != nil {
        return err
    }
    if args.RepoID == repoID {
        return nil // already active
    }
}
// ...only now enqueue, with a race window between the scan and the insert.
```

The scan costs more with every live job, runs on every enqueue, and has a race: two callers can both scan, both
find nothing, and both enqueue. With `UniqueActiveKey` the database resolves the collision atomically.

**Keys that start with `flywheel:periodic:` are reserved.** A periodic schedule with `OverlapSkip` gives
each fire the key `flywheel:periodic:` plus its slug, so the schedule never has two live fires
([Overlap and catch-up](guides/periodic-jobs.md#overlap-and-catch-up)). Nothing refuses such a key on your own
insert, but a job that carries one holds that schedule's fires back while it is live, as a live fire does. Pick
any other prefix for your own subjects.

**Re-running finished jobs keeps the one-live-job guarantee.** A forced `RetryJobWithOptions` on a
terminal job whose key a newer live job holds returns an `*AlreadyEnqueuedError` naming that job. A
`Replay` or `ReplayByParent` never puts a job live while another job holds its key: of the replayed jobs
in a batch that share a key the first in id order goes live, and the others, like any job whose key is
held when its batch runs, stay terminal. The replay counts them in `ScopeResult.SkippedActiveKey` and
completes.

<br>

## 3. Enqueue or join the in-flight job, then wait — `AlreadyEnqueuedError` + `WaitForJob`

Rebuild a cache unless a rebuild is already running, and return when it is done. Recipe 2 stops a second job from
starting. Here the second caller also waits on the first job: the collision names the job holding the key, and
`WaitForJob` blocks until it reaches a terminal state.

```go
// enqueueOrJoin starts a rebuild for repoID, or joins the one already in
// flight, and returns the id of the job doing the work.
func enqueueOrJoin(ctx context.Context, client *flywheel.Client, repoID string) (string, error) {
    for range 2 {
        id, err := flywheel.Insert(ctx, client, RebuildCache{RepoID: repoID}, flywheel.InsertOpts{
            UniqueActiveKey: "rebuild:" + repoID,
        })
        var dup *flywheel.AlreadyEnqueuedError
        switch {
        case err == nil:
            return id, nil // this caller started the rebuild
        case !errors.As(err, &dup):
            return "", err
        case dup.ExistingID != "":
            return dup.ExistingID, nil // a rebuild is in flight: join it
        }
        // The holder finished between the collision and the read, which freed
        // the key: the next insert lands, or names whoever took the key.
    }
    return "", errors.New("rebuild key kept changing hands")
}
```

Then wait on the job it returned:

<!-- snippet:wait-for-job -->
```go
id, err := enqueueOrJoin(ctx, client, repoID)
if err != nil {
    return summary, err
}
waitCtx, cancel := context.WithTimeout(ctx, 5*time.Minute)
defer cancel()
job, err := flywheel.WaitForJob(waitCtx, db, id) // at the deadline, err names the state the job was still in
if err != nil {
    return summary, err
}
if job.State != string(flywheel.StateSucceeded) {
    return summary, fmt.Errorf("rebuild %s ended %s", id, job.State)
}
run, _, err := flywheel.LatestRun(ctx, db, id) // the attempt that succeeded
if err != nil {
    return summary, err
}
err = json.Unmarshal(run.Output, &summary) // what the worker returned in Result.Output
return summary, err
```

Every caller that arrives while the job is live waits on the same id and
reads the same output, so the work runs once for all of them. A caller that arrives after the job
finished starts the next run: the key freed when the job did.

- **`ctx` is the only bound.** `WaitForJob` waits until the job is terminal, so give it a deadline: a
  paused job, or one whose queue no runner serves, would be waited on forever, unless it
  [expires](guides/expiring-jobs.md). At the deadline it returns the last view it read and an error wrapping
  `ctx.Err()` that says what state the job was still in.
- **Wait after an outbox commit.** A job inserted on `InsertOpts.Exec` is invisible to `db` until your
  transaction commits, and waiting on it before then returns `ErrJobNotFound`.
- **Wait on the primary.** Pass `WaitForJob` the database the job was written through, not a read
  replica: a lagging replica may not have a job that was enqueued, or named by a collision, a moment ago, and
  the wait then returns `ErrJobNotFound` for work that exists.
- **A job that is gone returns `ErrJobNotFound` at once,** including one deleted during the wait. `DeleteJob` frees the job's keys, but a job you soft-deleted with an `UPDATE` of
  your own still holds its key, so a collision can name it, and no read finds it.
- **Polling is cheap and backs off.** One primary-key read at once, then another after 500 ms, doubling to every
  5 s. `WaitForJobWithOptions` takes `WaitOpts` to change the cadence, or to return early on a live
  state: `States: []flywheel.JobState{flywheel.StateRunning}` returns once a runner has claimed the job.

**The anti-pattern it replaces:** recipe 2's scan to find the job already running, then a `FindJob` loop with a
fixed sleep and no deadline. `WaitForJob` is that loop with backoff, your context honored, and a missing job
reported rather than polled forever.

<br>

## 4. One job per time bucket — the bucketed key

Enqueue at most one job per subject per time window: one digest email per user per day, one rollup per
account per hour. This is `UniqueKey` (or `UniqueActiveKey`) with the time bucket in the key. The scheduler
makes a periodic tick idempotent the same way: a tick that fires twice for one bucket computes the same key,
and the second insert adds nothing.

<!-- snippet:time-bucket -->
```go
// One job per user per calendar day. Truncate the timestamp to the bucket,
// then put the bucket in the key.
bucket := time.Now().UTC().Truncate(24 * time.Hour)
_, err := flywheel.Insert(ctx, client, DailyDigest{UserID: userID}, flywheel.InsertOpts{
    UniqueKey: fmt.Sprintf("digest:%s@%d", userID, bucket.Unix()),
})
if errors.Is(err, flywheel.ErrAlreadyEnqueued) {
    return nil // this user's digest for today is already queued
}
if err != nil {
    return err
}
```

The bucket width is yours to choose: `Truncate(time.Hour)` for hourly, a date string for daily. A
retry, a restart, or two producers racing all compute the same key for the same window, so at most one
job per bucket is created no matter how many times the code runs.

<br>

## 5. Correlate a side effect to the attempt that produced it — `Job.RunID`

A worker that writes to another table needs to record *which attempt* produced each write, so you can
trace an effect back to its run. `Job.RunID` is the attempt's `job_runs.id`. The run's row is committed before
the worker starts, so a row you write may carry it as
a foreign key safely. It names one attempt: every retry, reclaim, forced retry and replay gets a new one, so
it is a correlation id, not an idempotency key. To make an effect happen once, see the next recipe.

```go
func (w *EnrichWorker) Work(ctx context.Context, job *flywheel.Job[EnrichArgs]) (flywheel.Result, error) {
    data, err := w.provider.Fetch(ctx, job.Args.SubjectID)
    if err != nil {
        return flywheel.Result{}, err
    }
    // Record which attempt fetched this. A retry writes another row carrying its own run id.
    // w.db is the executor the runner has.
    if _, err := w.db.Exec(ctx,
        `INSERT INTO source_fetches (job_run_id, payload) VALUES ($1, $2)`,
        job.RunID, data, // job_run_id: FK -> job_runs.id
    ); err != nil {
        return flywheel.Result{}, err
    }
    // Structured output is stored on the JobRun, queryable later without a side table.
    return flywheel.Result{Output: EnrichSummary{Count: len(data)}}, nil
}
```

**The anti-pattern it replaces:** a job-lifecycle table of your own, with a status column, an attempt counter,
and started and finished times maintained by hand beside the job. The runtime already keeps `job_runs`: one audit row per attempt, with the outcome, the timing, and
`Result.Output`. Correlate to `Job.RunID` and read `job_runs` instead of rebuilding it.

<br>

## 5a. Make an external call happen once — `Job.EffectKey`

A worker that is killed after its external call returns and before its finalize commits runs again, and calls again. So does
one that a deploy stops between the call and its return. Key the call on something that survives the retry:
`Job.EffectKey(name)`, which is `Job.ID + ":" + name`. It is the same on every attempt of the job, including one after a
crash or an interruption, a forced retry and a replay.

```go
func (w *ChargeWorker) Work(ctx context.Context, job *flywheel.Job[ChargeInvoice]) (flywheel.Result, error) {
    req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.url, body(job.Args))
    if err != nil {
        return flywheel.Result{}, err
    }
    // The provider applies a charge once per key, however many attempts send it.
    req.Header.Set("Idempotency-Key", job.EffectKey("charge"))
    resp, err := w.client.Do(req)
    if err != nil {
        return flywheel.Result{}, err
    }
    defer resp.Body.Close()
    if resp.StatusCode >= 500 {
        return flywheel.Result{}, fmt.Errorf("charge: provider returned %s", resp.Status) // retried with the same key
    }
    if resp.StatusCode >= 400 {
        return flywheel.Result{}, flywheel.Permanent(fmt.Errorf("charge: provider refused: %s", resp.Status))
    }
    return flywheel.Result{}, nil
}
```

- **One name per effect.** A job that charges and then emails keys them `EffectKey("charge")` and
  `EffectKey("welcome-email")`.
- **A new job has new keys.** To repeat an effect on purpose, enqueue a new job. A forced retry and a replay
  re-run the same job and reuse its keys.
- **A provider's window is finite.** Most providers forget a key after about a day. For an effect that must
  never repeat, keep a ledger table with a unique constraint on the `EffectKey`, and **insert first, then
  call**: two attempts can overlap (a reclaim does not stop the old worker), so check-then-call lets both
  through. [`CONTRACT.md`](CONTRACT.md) has the whole rule.

<br>

## 5b. Commit a database write and the job's completion together — `CompleteTx`

When the effect is a write to the database go-flywheel's own tables are in (a state change, a ledger row, an
aggregate), it needs no key: complete the job in the same transaction as the write. `CompleteTx` runs the
success finalize on your transaction, under the claim's fence, so the write and the completion commit
together or not at all. A crash before your commit undoes both, and the next attempt makes the write once; a
crash after it leaves a finished job that no runner runs again.

Begin the transaction with the executor the runner has. The code is the same on both databases, and on SQLite only such
a transaction takes its turn among the other writers ([Writers on SQLite](DATABASE.md#writers-on-sqlite)):

<!-- snippet:complete-tx -->
```go
tx, err := w.db.(flywheel.Beginner).Begin(ctx) // w.db is flywheel.WrapSQL(sqlDB), or pgxexec.Wrap(pool)
if err != nil {
    return flywheel.Result{}, err
}
defer func() { _ = tx.Rollback(ctx) }() // does nothing once committed
if _, err = tx.Exec(ctx, `UPDATE invoices SET status = 'paid' WHERE id = $1`, job.Args.InvoiceID); err != nil {
    return flywheel.Result{}, err
}
// Last, just before the commit: from here on the transaction holds the job's row.
if err = flywheel.CompleteTx(ctx, tx, job, flywheel.Result{}); err != nil {
    return flywheel.Result{}, err // ErrClaimLost: roll back, another attempt owns the job
}
return flywheel.Result{}, tx.Commit(ctx)
```

A pgx transaction of your own, with a follow-up:

```go
func (w *PostWorker) Work(ctx context.Context, job *flywheel.Job[PostArgs]) (flywheel.Result, error) {
    tx, err := w.pool.Begin(ctx)
    if err != nil {
        return flywheel.Result{}, err
    }
    defer tx.Rollback(ctx)
    if _, err := tx.Exec(ctx, `INSERT INTO ledger_entries (account_id, amount) VALUES ($1, $2)`,
        job.Args.AccountID, job.Args.Amount); err != nil {
        return flywheel.Result{}, err
    }
    // Last, just before the commit: from here on the transaction holds the job's row.
    if err := flywheel.CompleteTx(ctx, pgxexec.Wrap(tx), job, flywheel.Result{
        FollowUps: []flywheel.FollowUp{{Kind: "ledger.receipt", Args: ReceiptArgs{AccountID: job.Args.AccountID}}},
    }); err != nil {
        return flywheel.Result{}, err // ErrClaimLost: roll back, another attempt owns the job
    }
    return flywheel.Result{}, tx.Commit(ctx)
}
```

A `*sql.Tx` your code already has, or an ORM's. `WrapSQL` reads the dialect from a `*sql.DB` only, so name it on SQLite:

```go
tx, err := w.sqlDB.BeginTx(ctx, nil)
if err != nil {
    return flywheel.Result{}, err
}
defer tx.Rollback()
if _, err := tx.ExecContext(ctx, `UPDATE invoices SET status = 'paid' WHERE id = $1`, job.Args.InvoiceID); err != nil {
    return flywheel.Result{}, err
}
ex := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectSQLite)) // PostgreSQL: flywheel.WrapSQL(tx)
if err := flywheel.CompleteTx(ctx, ex, job, flywheel.Result{}); err != nil {
    return flywheel.Result{}, err
}
return flywheel.Result{}, tx.Commit()
```

- **Commit or roll back before `Work` returns.** When `Work` returns, the Runner reads the attempt's run row:
  a committed completion is reported to `OnFinish` as a success, and nothing more is written; a rolled-back
  one is finalized from what `Work` returned, as usual.
- **An error after the commit does not undo it.** The Runner logs it at warn and ignores the `Result`
  returned with it.
- **`ErrClaimLost` means roll back.** The sweep reclaimed the job, or an operator cancelled or retried it,
  and the fence refused the completion.
- **Return the error of a conflict.** On PostgreSQL `CompleteTx` can fail with a deadlock (40P01), or, in a transaction
  stricter than `READ COMMITTED`, with SQLSTATE 40001 when another child of the same parent ends at the same time. Roll back
  and return it: the job is snoozed for a moment, and no attempt is spent. Keep the transaction `READ COMMITTED`, the
  default.
- **Successes only.** Return a snooze, a retry or a cancel from `Work`, as always.
- **Call it last.** Until your commit, your transaction holds the job's row (on SQLite, the write lock), and
  the attempt's lease renewal waits for it.
- **In a test, [run a job through the worker](guides/testing.md#run-one-job).** Calling its `Work` method yourself fails,
  because `CompleteTx` refuses a `Job` that no runner built.

**The anti-pattern it replaces:** a dedup table per worker, a row keyed on the job that each attempt checks
before writing, kept only because the write and the job's completion commit apart.
[`CONTRACT.md`](CONTRACT.md#completing-a-job-inside-your-own-transaction) has the whole contract.

<br>

## 6. Choosing between them — the decision table

| You want | Key | Collides with | Frees when | Re-enqueuable? |
|---|---|---|---|---|
| At most once | `UniqueKey` | any job that bears the key, terminal or not | that job is deleted, purged, or removed by retention | No, until then: retry or replay the job |
| At most one active per subject | `UniqueActiveKey` (any prefix but the reserved `flywheel:periodic:`) | a still-live job with the key | the job reaches a terminal state | Yes, once the active one finishes |
| One live fire of a periodic schedule | `PeriodicSpec.Overlap: OverlapSkip`, which sets `UniqueActiveKey` `flywheel:periodic:<slug>` on each fire | a still-live fire of the schedule | the fire reaches a terminal state | the next bucket fires; the buckets in between are skipped |
| Join the in-flight job and wait for its result | `UniqueActiveKey` + `AlreadyEnqueuedError` + `WaitForJob` | a still-live job with the key | the job reaches a terminal state | Yes, once the active one finishes |
| At most one per time window | either, with the bucket in the key | same-bucket job | per the key type above | per the key type above |
| Correlate an effect to an attempt | *(not a unique key)*: use `Job.RunID` | — | — | — |
| Make an external call happen once across attempts | *(not a job key)*: use `Job.EffectKey(name)` as the provider's idempotency key or a ledger's unique key | — | — | a new job has new keys |
| Commit a write to the runtime's database and the job's completion together | *(not a job key)*: `CompleteTx` on the write's transaction | — | — | the job completes iff your transaction commits |
| Insert many jobs together, once, and run another after them all | `BatchSpec.UniqueKey`, and any key on the items | any job that bears one of the keys; nothing of the batch is then inserted | the batch's own row is deleted, purged, or removed by retention; per the key type above for an item's | per the key type above |
| Drop work that comes too late | *(not a key)*: `InsertOpts.ExpiresAt`, or the kind's `ExpiresIn` | — | — | an expired job holds no `UniqueActiveKey`, but still its `UniqueKey` |
| Run every job, but so many at once, or a second, for each subject | *(not a key)*: `InsertOpts.Limit` | nothing: each job waits for its turn | — | yes, always |
| Enqueue atomically with your own write | *(any key)* + `InsertOpts.Exec` (pgx, `database/sql`, or the `*sql.Tx` under an ORM's transaction) | per the key | per the key | the job exists iff your transaction commits; a collision leaves the transaction usable |

**`UniqueKey` collides with a finished job on purpose:** that is what "at most once" means. If the key should
free when the job finishes, use `UniqueActiveKey`. Only deleting the job frees a `UniqueKey`, whether you delete
it or retention does; recipe 1 says what to do when the guarantee must outlast that.

`InsertOpts`' godoc points here; this table is the expanded form of the one-line summaries on the
`UniqueKey` and `UniqueActiveKey` fields.

<br>

## 7. Record who enqueued a job — an insert hook, tags, and metadata

An operator looking at a job wants to know where it came from: which user, which service, which request.
A job already carries the request id of the context it was enqueued under, when there is one. The rest belongs in its
metadata, and one `InsertHook` on the Client puts it there for every job, including the ones no call site of yours creates.

```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
    InsertHook: func(ctx context.Context, in flywheel.InsertInfo) map[string]any {
        meta := map[string]any{"via": string(in.Source)} // client, periodic, follow_up, continuation
        if user, ok := userFrom(ctx); ok {
            meta["enqueued_by"] = user.ID
        }
        if in.SpawnedBy != "" {
            meta["spawned_by"] = in.SpawnedBy // the job that returned this one, or that it follows
        }
        return meta
    },
})

// The same Client on the Runner and the Scheduler carries the hook to the follow-ups,
// continuations, and periodic fires they insert.
runner, err := flywheel.NewRunner(flywheel.RunnerConfig{ /* ... */ Client: client})
scheduler, err := flywheel.NewScheduler(flywheel.SchedulerConfig{ /* ... */ Client: client})
```

Tags and per-call metadata ride on the insert itself, and on a worker's follow-ups:

```go
_, err := flywheel.Insert(ctx, client, Invoice{ID: id}, flywheel.InsertOpts{
    Tags:     []string{"billing", "eu"},
    Metadata: map[string]any{"tenant": tenantID},
})

return flywheel.Result{FollowUps: []flywheel.FollowUp{{
    Kind: "invoice.pdf", Args: PDFArgs{InvoiceID: id}, Parent: true,
    Tags: []string{"billing"},
}}}, nil
```

The stored metadata is the request id, then the call's keys, then the hook's, which win. Neither can
replace `request_id`: the request-to-job trail holds whatever a caller or a hook returns. Read it back with
`GetJob`, which returns the job in full, metadata and args included (args only within
`GetJobOpts.MaxArgsBytes`).

**The anti-pattern it replaces:** passing the same `Metadata` at every enqueue site. It is easy to forget
one, it never reaches the follow-ups a worker returns or the jobs a schedule fires, and every new producer
has to learn the convention. The hook is one place, and it sees every insert path the runtime has.

**What it does not reach, by design:** a [continuation](guides/what-runs-next.md) of a job that a control ends
(`CancelJob`, `CancelByParent` or `BulkJobs`), even one a worker calls inside `Work`. A control has no Client, and a
worker's context does not carry the Runner's. That continuation has the request id and the trace context of the job it
follows, and nothing else.

**Keep the hook small and quick.** It may run inside the transaction of a finalize, or of a batch of jobs that
a scheduler ends, so it must not block on I/O. It cannot refuse an insert, but its keys count toward `MaxMetadataBytes`
(8 KiB): a result that pushes the merged object past it, or that JSON cannot encode, fails the insert. For a
follow-up it fails the finalize that inserts it. A continuation is enqueued without what the hook returned.

Tags follow their own limits, checked before the hook runs: at most `MaxTags` (16), each 1 to `MaxTagBytes`
(64) bytes of valid UTF-8 with no control characters. A refusal writes nothing and names its field (`tags` or
`metadata`) in a `*flywheel.ValidationError`; `InsertMany` and `InsertBatch` name the item.

<br>

## 8. Stop retrying, snooze or cancel from deep inside a helper

A worker usually learns that retrying is pointless, or that it should wait, several calls below `Work`: in
the HTTP client that sees a 404, or the rate limiter that knows the next free slot. Returning one of three
errors says so, and it keeps working however many `%w` wrap it on the way up.

```go
func fetchInvoice(ctx context.Context, id string) (Invoice, error) {
    resp, err := httpGet(ctx, invoiceURL(id))
    switch {
    case err != nil:
        return Invoice{}, err // transient: retried on the usual ladder
    case resp.StatusCode == http.StatusNotFound:
        return Invoice{}, flywheel.Permanent(fmt.Errorf("invoice %s: not found", id)) // discard now
    case resp.StatusCode == http.StatusTooManyRequests:
        return Invoice{}, flywheel.Snooze(retryAfter(resp)) // try again later; spends no attempt
    case resp.StatusCode == http.StatusGone:
        return Invoice{}, flywheel.Cancel(fmt.Errorf("invoice %s: withdrawn", id)) // end as cancelled
    }
    return decodeInvoice(resp)
}

func (InvoiceWorker) Work(ctx context.Context, job *flywheel.Job[InvoiceArgs]) (flywheel.Result, error) {
    inv, err := fetchInvoice(ctx, job.Args.ID)
    if err != nil {
        return flywheel.Result{}, fmt.Errorf("sync invoice: %w", err) // still recognized
    }
    // ...
}
```

- `Permanent(err)` discards the job on this attempt, whatever attempts remain, with the run classified
  `permanent`. The worker's `Classifier` and the execution-timeout override do not apply: you said so
  explicitly.
- `Snooze(d)` reschedules the job `d` from now and raises its `max_attempts` by one, so the attempt is not
  spent. A zero or negative `d` makes it claimable immediately.
- `Cancel(err)` moves the job to `cancelled`, which ends it: what follows it, or the group it was the last job of, is
  enqueued.
- The message of each lands on the run's `error_message`; `errors.Is` still reaches the cause.

**Precedence.** What the `Result` sets wins over a returned error, and `Cancel` wins over `Snooze`, and `Snooze` over
`Permanent`, also when one error wraps several. The contract has [the whole order](CONTRACT.md#the-order-of-verdicts).

**A worker's `ErrValidation`** is classified `validation` and discarded, as a `*ValidationError` is, unless
the worker's `Classifier` returns a class for it.

**The anti-pattern it replaces:** implementing `Classifier` for a whole kind to recognise one error, or
translating the same error into a `Result` at every worker.

<br>

## 9. Enqueue inside your own transaction — pgx, `database/sql` or an ORM

The job must exist if and only if your own write commits. Hand the insert your transaction, whatever layer
it comes from. With pgx:

<!-- snippet:pgx-transaction -->
```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback(ctx) }() // does nothing once committed
if _, err = tx.Exec(ctx, "INSERT INTO orders (id) VALUES ($1)", orderID); err != nil {
    return err
}
opts := flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)}
if _, err = flywheel.Insert(ctx, client, ShipOrder{ID: orderID}, opts); err != nil {
    return err
}
return tx.Commit(ctx)
```

With `database/sql`. In a program that runs jobs on SQLite, begin with the executor's `Begin` instead, so that your
transaction takes its turn among the writers ([Writers on SQLite](DATABASE.md#writers-on-sqlite)):

<!-- snippet:sql-transaction -->
```go
tx, err := sqlDB.BeginTx(ctx, nil)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback() }() // does nothing once committed
if _, err = tx.ExecContext(ctx, "INSERT INTO orders (id) VALUES ($1)", orderID); err != nil {
    return err
}
opts := flywheel.InsertOpts{Exec: flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))}
if _, err = flywheel.Insert(ctx, client, ShipOrder{ID: orderID}, opts); err != nil {
    return err
}
return tx.Commit()
```

`WithDialect` matters on SQLite: a `*sql.Tx` can't name its driver, and is taken for PostgreSQL without it.
With an ORM over `database/sql`, take the `*sql.Tx` under its transaction and wrap that the same way
([Using an ORM](DATABASE.md#using-an-orm)).

Many jobs and a seeded run join it the same way, through `BatchOpts` and `SeedRun`'s `db`, and so does an `InsertBatch`
([recipe 11](#11-insert-many-jobs-and-one-that-runs-after-them-all--insertbatch)), through `BatchSpec.Exec`:

```go
// ex is your transaction, wrapped as above: pgxexec.Wrap(tx), or flywheel.WrapSQL(tx, …) with its dialect.
res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: ex})
runID, err := flywheel.SeedRun(ctx, ex, flywheel.RunSeed{JobID: jobID, Attempt: 1, ExecutorID: "import"})
```

A unique-key collision comes back as an `*AlreadyEnqueuedError` and leaves your transaction usable, so your
other writes still commit; for `InsertMany` it is a skipped row, never an error. [`DATABASE.md`](DATABASE.md) has
the adapters and the dialect rules.

**Wake the runners after you commit.** With a hub wired ([`TUNING.md`](TUNING.md#wake-ups)), go-flywheel wakes
runners after every commit it makes, but it cannot see yours: an insert on your transaction wakes nothing on
its own, because a runner woken before your commit would find nothing to claim. Either let your transaction
run the wake once it has committed, by giving its executor an `AfterCommit` method (`flywheel.AfterCommitter`):

```go
type hookedTx struct{ flywheel.Executor; tx *myTx } // myTx runs its OnCommit funcs after COMMIT
func (h hookedTx) AfterCommit(fn func())            { h.tx.OnCommit(fn) }
func (h hookedTx) Dialect() flywheel.Dialect        { return flywheel.DialectPostgres } // forward the real one
```

```go
_, err := flywheel.Insert(ctx, client, ShipOrder{ID: orderID},
    flywheel.InsertOpts{Exec: hookedTx{pgxexec.Wrap(tx.Tx), tx}})
```

or call `Wake` yourself once the commit has returned:

```go
_, err := flywheel.Insert(ctx, client, ShipOrder{ID: orderID}, flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)})
// … the rest of your writes …
if err := tx.Commit(ctx); err == nil {
    wakeups.Wake(ctx, "default") // the queue the job went to
}
```

A wrapper that adds `AfterCommit` must forward `Dialect` too: an executor without it is treated as PostgreSQL,
so a wrapped SQLite transaction would be sent PostgreSQL's SQL. A rollback must never run the functions. With
an ORM that has no after-commit callback, call `Wake` once its transaction call has returned nil. Either way
the wake is a hint: without one, the runners find the job at their next poll.

<br>

## 10. Undo a job that failed for good — `InsertOpts.OnEnd`

[What runs next](guides/what-runs-next.md#undo-a-job-that-failed-for-good) shows how a job names the one that undoes it, with
an undo that does no harm when there is nothing to undo. A refund has to know more. A charge that is discarded, cancelled,
expired, or lost with its process may have taken the money or not, and a refund that is made twice is paid twice:

<!-- snippet:refund -->
```go
// chargeTimeout is the Timeout in the Defaults of the charge's worker.
const chargeTimeout = time.Minute

// RefundWorker gives back what a failed charge took. Its args are the charge's.
type RefundWorker struct {
    DB   flywheel.Executor
    Bank Bank
}

func (RefundWorker) Kind() string { return "refund_invoice" }

func (RefundWorker) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
        {On: flywheel.EndFailure, Kind: "alert", Args: struct{}{}}, // the money is still gone: tell somebody
    }}
}

func (w RefundWorker) Work(ctx context.Context, job *flywheel.Job[ChargeInvoice]) (flywheel.Result, error) {
    ended, ok := job.Ended()
    if !ok { // somebody enqueued it by hand
        return flywheel.Result{}, flywheel.Permanent(errors.New("this refund follows no charge"))
    }
    if ended.Attempt == 0 {
        return flywheel.Result{}, nil // the charge ended before it ever started: it took nothing
    }
    if still, err := ended.StillEnded(ctx, w.DB); err != nil || !still {
        return flywheel.Result{}, err // the charge was retried since
    }
    if wait := chargeTimeout - time.Since(ended.EndedAt); ended.AttemptMayRun && wait > 0 {
        return flywheel.Result{}, flywheel.Snooze(wait) // its worker may still be charging
    }
    // The charge sent job.EffectKey("charge"), so the bank finds the payment by that key.
    payment, found, err := w.Bank.Payment(ctx, ended.JobID+":charge")
    if err != nil || !found {
        return flywheel.Result{}, err // it took nothing, so send no refund
    }
    return flywheel.Result{}, w.Bank.Refund(ctx, payment, ended.JobID+":refund")
}
```

- **Key the refund by the charge,** `ended.JobID`, not by `job.EffectKey`. A charge that is replayed and fails again has a
  second refund job, whose effect keys are new, and the bank would pay that one too.
- **Look the payment up before you send a refund.** The charge may have failed before it reached the bank. A bank may store
  its answer for each key, "no such payment" too, and would then give that answer to the refund that is needed later, when
  the charge has been replayed. If yours can't find a payment by its key, have the charge write the payment's id to a table
  of your own, under the same key.
- **Tell somebody when the refund fails for good.** An undo has attempts like any job, and an outage of the bank spends all 25
  in about twenty minutes at the defaults. Without an [alert](guides/what-runs-next.md#hear-about-any-failure-of-a-kind)
  nobody hears that the money is still gone. A higher `MaxAttempts` in the same `Defaults` rides out a longer outage.
- **Wait for a charge that may still run.** The `Timeout` is on the job when its client has the registry
  ([Worker defaults](guides/deploys-and-kinds.md#worker-defaults)). A worker that ignores its context can still charge after
  the refund.
- **After a refund, insert a new charge. Don't retry the old one.** It sends the key it sent before, so the bank does nothing,
  and the job succeeds although the money went back. A new job has new keys. Before you replay many,
  [find those that were undone](guides/replay.md#has-it-been-undone).

**The anti-pattern it replaces:** a `defer` in the worker, or a check of `job.Attempt` for the last one. Neither runs when
the process is killed, nor when somebody cancels a job that waits for its next retry.

<br>

## 11. Insert many jobs, and one that runs after them all — `InsertBatch`

A customer uploads a gallery: resize each image, publish the gallery when all of them are done, and tell somebody when one
can't be. [What runs next](guides/what-runs-next.md#start-a-batch-from-anywhere) shows how to build the items and what to do
with the batch. Here the request may come twice, so the batch has a key:

<!-- snippet:insert-batch -->
```go
key := "gallery:" + gallery.ID
batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
    Items: images, UniqueKey: key,
    OnEnd: []flywheel.Continuation{
        {On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
        {On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
    },
})
var held *flywheel.AlreadyEnqueuedError
if errors.As(err, &held) && held.Key == key && held.ExistingID != "" {
    return held.ExistingID, nil // the first request's batch: follow that one
}
return batch.BatchID, err // empty with an error, also when the first batch has just been removed
```

**The key holds until the batch's row is removed,** also after the batch failed or was given up. Replay that one rather than
insert it again ([Batches](guides/what-runs-next.md#batches)).

**The anti-pattern it replaces:** a job that inserts the others and waits until they are done. It holds a slot all the while,
and starts over when its process dies.

<br>

## 12. Drop work that comes too late — `InsertOpts.ExpiresAt`

A discount ends at midnight. The email that announces it must not go out after that, whether the runners were down, the queue
was paused, or the mail server refused it until then. The end is in the data, so give it to the job:

<!-- snippet:expires-at -->
```go
_, err := flywheel.Insert(ctx, client, AnnounceDiscount{ID: discount.ID}, flywheel.InsertOpts{
    ScheduleAt: &discount.StartsAt,
    ExpiresAt:  &discount.EndsAt, // no attempt starts at or after this
})
```

- **When the same limit suits every job of a kind,** name it once, as `ExpiresIn` in its worker's `Defaults`.
- **An attempt that has started goes on.** Give a slow one a `Timeout` too.
- **When the end changes, the job doesn't hear of it.** No control sets another expiry: cancel the job, and enqueue a new one.

[Jobs that expire](guides/expiring-jobs.md) has the rest: what follows such a job, schedules, and how to bring one back.

**The anti-pattern it replaces:** a worker that compares the clock with the time in its args and returns `nil` when it is late.
Each stale job still waits for a slot and writes a run, a paused queue keeps all of them, and the job reads `succeeded` though
nothing was sent.

<br>

## 13. Two at a time for each customer — `InsertOpts.Limit`

One customer asks for a thousand reports and a full export, and the others must not wait behind them. Declare a rule as your
program starts:

<!-- snippet:customer-rule -->
```go
err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
    "customer": {MaxConcurrent: 2}, // for each customer, over every queue and process
})
```

Then name it on each job, with the customer as the key. Reports and exports count together, since they give the same name and
key:

<!-- snippet:customer-limit -->
```go
limit := flywheel.LimitKey{Name: "customer", Key: customerID}
if _, err := flywheel.Insert(ctx, client, BuildStatement{CustomerID: customerID}, flywheel.InsertOpts{
    Queue: "reports", Limit: limit,
}); err != nil {
    return err
}
_, err := flywheel.Insert(ctx, client, ExportData{CustomerID: customerID}, flywheel.InsertOpts{
    Queue: "exports", Limit: limit,
})
```

- **A customer who pays for more** gets a rule of its own, with `SetKeyLimit`, or `flywheel limits set customer --key 42
  --max-concurrent 10`.
- **With a `MaxConcurrent` of 1** the jobs of a customer never run beside each other, but for
  [a cancelled one whose worker goes on](guides/limits-and-admission.md#what-a-limit-does-not-promise). They keep no strict
  order: while one waits for its retry, the next goes first.
- **Runners must serve every queue that gets such jobs.** One that waits on a queue nobody serves keeps its place.

[Limits](guides/limits-and-admission.md) has the rest, and [`examples/fair-customers`](../examples/fair-customers) is a service
that does it.

**The anti-patterns it replaces:** a queue and a runner for each customer, which is a deploy for each new one and idle slots
for most; and a worker that counts the customer's running jobs and snoozes, which claims each waiting job again and again and
writes a run each time.

<br>

## 14. A rate for each API key — `LimitRule`

An API takes ten calls a second for each account, and another sells 1,000 lookups a month. Both are a rule with a `Rate`:

<!-- snippet:api-rules -->
```go
err := flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
    "mail-api": {Rate: 9, Interval: time.Second, MaxConcurrent: 4},
    "geocoder": {Rate: 500, Interval: 31 * 24 * time.Hour, Burst: 500}, // at most 1,000 in any 31 days
})
```

The key is the account whose API key the job uses. Give its id, and not the API key itself, which the database would store:

<!-- snippet:api-limit -->
```go
_, err := flywheel.Insert(ctx, client, SendNewsletter{AccountID: accountID}, flywheel.InsertOpts{
    Limit: flywheel.LimitKey{Name: "mail-api", Key: accountID},
})
```

- **Make one call in a job,** or divide the rate by the calls that one makes. The rule counts starts.
- **Take a rate one below what the API allows, and a cap.** A second can hold one start more than `Rate`, and jobs that had to
  wait for a slot start together. [How fast they start](guides/limits-and-admission.md#how-fast-they-start) has the numbers.
- **Snooze when the API refuses you all the same,** for as long as it asks ([recipe
  8](#8-stop-retrying-snooze-or-cancel-from-deep-inside-a-helper)). The job gives up its place meanwhile, and takes a new start
  when it comes back.
- **A monthly budget is half `Rate` and half `Burst`.** In any stretch as long as the `Interval`, at most the two together start.
  Here an account can use 500 at once, and then one each hour and a half. Such a rule doesn't begin anew on the first of the month.
- **A retry is a start too,** so leave some room in a budget that must not be passed. The second run of a job whose process
  died calls the API again, and is not counted.

**The anti-pattern it replaces:** a sleep in the worker, or a rate limiter in each process. The first takes a slot while it
waits, and the second lets ten processes make ten times the calls.
