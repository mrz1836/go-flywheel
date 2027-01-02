<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Job controls

The controls an operator runs on jobs: changing one job by its id, changing every job a filter matches, and the
history that records who changed what, and why.

<br>

## Contents

- [Changing one job](#changing-one-job)
- [Bulk controls by filter](#bulk-controls-by-filter)
- [Who changed a job, and why](#who-changed-a-job-and-why)

<br>

## Changing one job

**A waiting job can be moved, reprioritized, paused, resumed, or cancelled in place, and a finished one retried, deleted,
restored, or erased.** Each of these controls changes one job by its id and keeps its id, its lineage, and its history,
which a fresh enqueue would lose:

<!-- snippet:reschedule-job -->
```go
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: userID, Reason: "after the vendor window"})

switch err := flywheel.RescheduleJob(ctx, db, jobID, windowCloses); {
case errors.Is(err, flywheel.ErrJobRunning):
    // a runner claimed it first: let it run, or cancel it
case errors.Is(err, flywheel.ErrJobTerminal):
    // it has already finished
case err != nil:
    return err
}
// SetJobPriority(ctx, db, jobID, 10), PauseJob, ResumeJob, CancelJob,
// RetryJob, DeleteJob, RestoreJob, and PurgeJob take the same shape.
```

**Moving and reprioritizing.** `RescheduleJob` sets the `scheduled_at` of a waiting job — `available`,
`retryable`, `scheduled`, `paused`, or `held` — to the time you give, as `InsertOpts.ScheduleAt` does. A time in
the past makes an available job due at once, and a paused job stays paused. An
[expiry](expiring-jobs.md#bringing-a-job-back) that the new time reaches, or that has passed, is cleared.
`SetJobPriority` gives a waiting job another priority, at least 1; runners claim the lowest first. Setting
the priority a job already has changes nothing.

**Pausing and resuming.** `PauseJob` moves an `available`, `retryable`, `scheduled`, or `held` job to `paused`, where
no runner claims it, and `ResumeJob` returns a paused job to `available` with its `scheduled_at` kept, so a job
paused while deferred stays deferred. Pausing a paused job, or resuming one that isn't paused, changes nothing.
A pause doesn't stop a job's expiry: [to keep one that has an expiry](expiring-jobs.md#pausing-and-keeping-a-job), reschedule
it.
`PauseByParent` and `ResumeByParent` do the same for all of a parent's children.

<a name="paused-or-held"></a>**Paused or held.** `paused` is an operator's word, and only an operator resumes the job. `held`
is the runtime's own, for a job under a [limit](limits-and-admission.md#jobs-that-wait): it keeps the job out of the claim until
its time has come and there is room, and lets it go by itself. `JobView.Hold` says why, what the job waits
for, since when, and when the runtime looks at it again. Both are unfinished work, and both still expire. Each control here
takes a held job as it takes one that is `available`. One that moves it to another state ends its hold.

**No control goes round a limit.** A resume, a retry, a replay, a reschedule and a restore make a job under one `held`, where
another would be `available`, until its time has come and its limit has room. A control that takes a job from its place, as a
cancel and a pause do, gives the place to the next job at once, or within about a second of your commit in a transaction of
yours. A new priority changes the order in which the held jobs are let in.

**Cancelling and retrying.** `CancelJob` ends a job that hasn't finished, a running one too ([Cancelling a running
job](leases-and-cancellation.md#cancelling-a-running-job)), and whatever [follows a failure of it](what-runs-next.md)
is enqueued. `RetryJob` returns a waiting job to `available`, due at once. Both leave a finished job as it is and
return `ErrJobTerminal`. To run one again, call `RetryJobWithOptions` with `Force`, or [replay many](replay.md).

- **A retry never starts a job while its attempt still runs.** It refuses a running job with `ErrJobRunning`, and with
  `Force` also one that was cancelled while its attempt ran, because a cancel doesn't wait for the worker. A second attempt
  beside the first would do the job's side effects twice at once. Wait for the attempt to finish.
- **`RetryOpts{AllowRunning: true}` re-queues it anyway.** The running attempt keeps going, its result is discarded, and the
  work runs twice. It is also the way past a cancelled job whose process died before its attempt returned, whose run stays
  `started`. If the new attempt then crashes, the sweep crashes only the run of that one: the older attempt keeps its run
  `started` until it returns, so the crash is counted once.
- **A retry clears an [expiry](expiring-jobs.md#bringing-a-job-back) that has passed,** or that `Delay` would reach, so the job
  can run. One that is later stays.
- **A retry can insist on the state you read.** `RetryOpts{IfState: flywheel.StateDiscarded, Force: true}` applies only if
  the job is still `discarded` when its row is locked. Otherwise the job is left as it is and the call returns
  `ErrJobStateChanged`, so two operators who retry it at the same moment run it once. `IfState` permits nothing by itself: a
  finished job still needs `Force`.

**Deleting, and undoing it.** `DeleteJob` deletes a finished job — `succeeded`, `cancelled`, `discarded`, or `expired` —
by setting its `deleted_at`. The job leaves every read and count of jobs and every control, and `RestoreJob`
brings it back as it was. `QueryJobs` and `CountJobs` with `JobQuery.Deleted` list and count the deleted jobs.
A job that hasn't finished is refused with `ErrJobNotTerminal`: cancel it first. One that something still
[needs](#a-job-that-is-still-needed) is refused with `ErrStillNeeded`.

> **A delete erases nothing.** The job's args, its runs with their outputs and errors, and their log lines
> stay in the database until retention removes the job, by when it *finished*, or a purge does; with no
> retention they stay forever. To erase personal data, call `PurgeJob`.

- **A delete frees the job's unique keys for good.** It clears `UniqueKey` and `UniqueActiveKey`, since the
  indexes include deleted rows, and records them in its history entry. A restored job comes back without
  them, so a later `Insert` with the same key does not collide with it and enqueues the work again.
- **Its runs still count.** Stats, error groups, and the finish feed read runs, not jobs, so no past number
  changes; the counts and lists of jobs leave it out. `ListRuns` still reads its attempts by its id.
- **Its children are not deleted,** and keep its id as their parent's.
- **Restoring a job that isn't deleted** changes nothing and records nothing. One that retention or a purge
  removed is `ErrJobNotFound`.

**Purging.** `PurgeJob` removes a finished job, deleted or not, from the database at once, with its runs,
their finish-log entries, and their log lines, in the order retention deletes them. It cannot be undone. What
stays: the history (with the reasons people typed, and the unique keys an earlier `DeleteJob` recorded, so purge
directly when a key holds data to erase), the rolled-up stats, the sample message of an error group already
rolled up, and the jobs that followed this one.

<a name="copies-of-a-purged-job"></a>**A job that followed a purged one still holds copies of its data:** the first 512 bytes
of its error, and its args when the [continuation](what-runs-next.md) was given none of its own. What followed that job in
turn may have the same args from it. To erase the data, purge those jobs too:

- **Find them by the id of the job they followed,** before its purge or after: `JobQuery.SourceJobID`, or
  `flywheel jobs ls --source <job-id>`. Then look for what followed each of them, by its id.
- **Look among the deleted jobs as well,** which that leaves out: add `JobQuery.Deleted`, or `--deleted`.

Their runs and their history hold no copy, unless a worker of yours wrote one into its output, its error or its log lines.

<a name="a-job-that-is-still-needed"></a>**A job that is still needed.** An undo reads the job it undoes, and what follows a
batch reads what its jobs made. A batch is there for as long as its items run. So `DeleteJob` and `PurgeJob` refuse a finished
job with `ErrStillNeeded` until whatever needs it has finished ([What is kept](what-runs-next.md#what-is-kept)). The runbook shows
[how to find what holds a job](../RUNBOOK.md#symptom-a-job-cant-be-deleted), and
[how to remove a whole batch](../RUNBOOK.md#giving-up-on-a-batch): a delete of the batch's id leaves its items.

**Only a cancel, and a retry with `AllowRunning`, touch a running job.** Its row belongs to the attempt in flight until
that attempt finalizes, so every other control refuses it with `ErrJobRunning` and leaves the job and its lease as they
were (a restore finds nothing to undo). A finished job is refused with `ErrJobTerminal` by all but a forced retry, a
delete, a restore and a purge, and an id no live job has (for a restore or a purge, no job at all) with `ErrJobNotFound`.

Each control reads the job under a row lock in a transaction of its own, a savepoint inside yours, and decides from the
state it read. So a job claimed a moment earlier is refused rather than changed under its attempt.

**Each records who ran it.** A control that changes the job writes one entry to its history in the same
transaction, under the context's actor (see [Who changed a job, and why](#who-changed-a-job-and-why)):
`cancelled`, `retried` with the options it was given, `rescheduled` with the old and new time (`from`, `to`, in
UTC), `reprioritized` with the old and new priority, `paused`, `resumed`, `deleted` with the job's `kind`,
`state`, and the unique keys it had, `restored` with when it had been deleted, or `purged`, each with the state
the job changed from (`from_state`). A retry or a reschedule that cleared the job's expiry names it, as `cleared_expiry`. A
call that changes nothing writes nothing.

**From the CLI.** `flywheel jobs cancel <job-id>`, `jobs retry <job-id>` (with `--force` for a finished one),
`jobs reschedule <job-id> --at <RFC3339>`, `jobs priority <job-id> <priority>`,
`jobs pause <job-id>`, `jobs resume <job-id>`, `jobs delete <job-id>` (with `--purge` to erase it), and
`jobs restore <job-id>`, each with `--reason`; `jobs ls --deleted` lists the deleted jobs.

<br>

## Bulk controls by filter

**`BulkJobs` acts on every job a filter matches: cancel, retry, delete, reschedule, pause, or resume.** The
filter is a `JobQuery`, applied exactly as `QueryJobs` applies it, the latest-run filters included, or a
list of job ids, and each job changes the way its single-job control changes it, from the same states.
Preview first with `DryRun`, then apply what you previewed:

<!-- snippet:bulk-jobs -->
```go
spec := flywheel.BulkSpec{
    Query:  flywheel.JobQuery{Kinds: []string{"fetch_report"}, States: []flywheel.JobState{flywheel.StateDiscarded}},
    Action: flywheel.BulkRetry,
    Retry:  flywheel.RetryOpts{Force: true, ResetAttempts: true},
    DryRun: true,
}
preview, err := flywheel.BulkJobs(ctx, db, spec)
// preview.Matched jobs matched; preview.Changed would change; preview.Skipped by reason;
// preview.ByState and preview.ByKind; preview.Sample, the 20 newest it would change.
if err != nil || preview.Matched == 0 {
    return err // nothing matched, so there is nothing to pin an apply to
}

spec.DryRun = false
spec.MaxJobs = int(preview.Matched) // never more than the preview counted
spec.MaxID = preview.ResumeAfter    // never a job enqueued after the preview
spec.OperationID = operationID      // recorded on every entry
spec.Stagger = 10 * time.Minute     // spread the retried jobs' due times
res, err := flywheel.BulkJobs(ctx, db, spec)
```

**A dry run changes nothing and counts what an apply would.** It walks the selection in the apply's
batches, read-only, and classifies every job. `Changed` is how many the action would change, and `Skipped`
counts the rest by reason:

| Reason | The job |
|---|---|
| `running` | is running, which no action touches |
| `terminal` | has finished, and only a forced retry or a delete acts on it; or it is the row of a [batch](what-runs-next.md#batches), which not even a forced retry runs |
| `not_terminal` | is waiting, and a delete leaves it alone |
| `still_needed` | has finished, and a delete leaves it alone because its group or what follows it [still needs it](#a-job-that-is-still-needed) |
| `state` | is already in the action's target state: a pause of a paused job, a resume of one that isn't paused |
| `active_key` | stays finished under a forced retry, because another live job holds its `UniqueActiveKey`, or an earlier job in the run takes it |
| `continuation` | waits and follows another job, an undo for instance, which [a cancel by a query leaves alone](#a-bulk-cancel-and-the-undos) |

The `Sample` holds up to 20 of the jobs it would change, newest first, as `JobView`s, never their args. Its
`ResumeAfter` is the newest id it matched.

**Pin the apply to the preview with `MaxJobs` and `MaxID`.** An apply first counts its selection up to
`MaxJobs` plus one, and more than `MaxJobs` returns `ErrBulkTooLarge` and changes nothing. `MaxID` leaves
out every job whose id sorts above it, and ids are UUIDv7, so in insert order: a job enqueued after the
preview is never matched. With both set from the preview, the apply acts on at most what the preview saw;
if the selection grew below the ceiling since (a job moved into the filter), it refuses with
`ErrBulkTooLarge` rather than act on a set nobody previewed, and you preview again. `MaxJobs` is 10,000 by
default (`DefaultBulkMaxJobs`) and at most 100,000 (`MaxBulkJobs`). A spec bounded by neither a filter nor
ids is refused with `ErrBulkUnbounded`, a `Query` for `Deleted` jobs with a `*ValidationError`, since no
bulk action changes a deleted job, and an option its action doesn't read with a `*ValidationError`.

**A preview that matched nothing pins an apply that changes nothing.** Its `ResumeAfter` is the nil UUID
(`00000000-0000-0000-0000-000000000000`), and a `MaxID` of that selects no job. If the preview set `After`, its
`ResumeAfter` is that `After`: keep `After` on the apply.

**Batches, locks, and concurrent changes.** The apply walks the matches by id, `BatchSize` jobs (500 by
default, at most 5,000) per transaction. Each batch re-reads its jobs through the filter itself under a row
lock, classifies each by the state it reads then, and changes only the rows still selected and in the action's
source states. A job a concurrent call moved is classified by its new state. One that left the filter, for
example because someone retried it a moment earlier and it succeeded, is left alone and counted nowhere, so a
forced retry never re-runs work that just finished. A batch holds its jobs' locks until it commits, and a
finalize of one of them waits that long. A delete is a `DeleteJob` of each, which `RestoreJob` undoes one at a
time; there is no bulk purge.

**A forced retry never doubles work.** `Retry.Force` also retries finished jobs, the incident recovery,
but never one whose attempt still runs: a running job, or a finished one whose attempt hasn't
returned, counts as `running`, and `Retry.AllowRunning` is ignored. It never puts two live jobs on one
`UniqueActiveKey` either: of the jobs that share a free key, the first by id goes live and the rest stay
finished, as `active_key`. `Stagger`, on a retry or a reschedule, makes job *i* of the *n* matched due at
`base + Stagger*i/n`, where `base` is now plus `Retry.Delay`, or `RescheduleAt`, as `ReplayOpts.Stagger`
places a replay.

**Resuming an interrupted run.** The context is checked between batches. An interrupted run returns what
it did so far, `Done` false and `ResumeAfter` the last id it passed, with an error wrapping the context's;
the batch in flight rolls back whole, and the committed ones stay. To continue, pass `ResumeAfter` as `After`, with the rest
of the spec as it was: no job is repeated or skipped.

<!-- snippet:bulk-resume -->
```go
res, err := flywheel.BulkJobs(ctx, db, spec)
if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
    spec.After = res.ResumeAfter // keep it: a later call with it carries on from here
}
```

**The history, and what runs next.** Each changed job gets one entry in its history, in its batch's transaction,
under the context's actor: `retried`, `cancelled`, `deleted`, `rescheduled`, `paused`, or `resumed`, with
`via: bulk`, the spec's `operation_id`, the state the job changed from, and the details its single-job
control records. A skipped job gets none, and a `WithAuditHook` hook runs once per batch, its error rolling
that batch back. A bulk cancel enqueues what follows each job it ends, and each group it ends the last job of
([What runs next](what-runs-next.md)).

<a name="a-bulk-cancel-and-the-undos"></a>**A bulk cancel by a query leaves every waiting continuation alone.** When you cancel a
queue, the refunds of the charges it cancels often wait on that same queue. So a waiting job that follows another, its
`SourceJobID` set, stays as it is and is counted as `continuation`.

- **What it follows makes no difference,** nor who enqueued it: the undo of a job that failed last week, the next step of one
  that succeeded, the report on a group or a batch, or what this run enqueues itself.
- **Neither does naming its queue or its kind.** A cancel of charges and refunds still leaves the refund of each charge it
  cancels.
- **They are counted once, as the run begins,** and none of them counts in `Matched` or toward `MaxJobs`.

Two things name a continuation, and a cancel by one of them takes it: `IDs`, and the job it follows, `SourceJobID` in the query.

**To stop the undos that a mistaken cancel enqueued,** pause their queue, which every runner heeds within five seconds. Then
list them, and cancel them by their ids:

<!-- snippet:stop-the-undos -->
```go
if err := flywheel.PauseQueue(ctx, db, "refunds"); err != nil {
    return err
}
undos := flywheel.JobQuery{
    Kinds: []string{"refund"}, CreatedFrom: mistake, Limit: flywheel.MaxReadLimit,
    States: []flywheel.JobState{flywheel.StateAvailable, flywheel.StateRetryable, flywheel.StateScheduled, flywheel.StateHeld},
}
page, err := flywheel.QueryJobs(ctx, db, undos) // page.NextCursor, as undos.Cursor, reads the next
if err != nil {
    return err
}
stop := flywheel.BulkSpec{Action: flywheel.BulkCancel}
for _, undo := range page.Items {
    stop.IDs = append(stop.IDs, undo.ID) // GetJob has the job it would undo, as SourceJobID
}
res, err := flywheel.BulkJobs(ctx, db, stop) // then ResumeQueue
```

**A preview walks its whole selection.** A dry run reads every match up to `MaxJobs`, so its cost grows with the selection.
A filter rare along the id order walks far without its explorer index: a dry run over 1% of a million jobs takes 1.2 s
without `jobs_explore_kind` and 0.25 s with it, and an apply of 100,000 takes 7–8 s either way
([measured](../BENCHMARKS.md#bulk-controls-by-filter-a-dry-run-and-an-apply-at-1000000-jobs)). The preview of a cancel also
counts the continuations it leaves alone, however many there are, and reads no finished job for that. `ErrorContains` is PostgreSQL
only, as it is for `QueryJobs`.

<br>

## Who changed a job, and why

**Every operator control records who ran it, and why.** Put the operator on the request's context once,
with `WithActor`, and each control called with that context writes one entry to `job_audit` for every job,
queue, schedule, node or limit it changes:

| Target | Controls |
|---|---|
| One job | the controls of [Changing one job](#changing-one-job) |
| Many jobs | `BulkJobs`, `Replay`, `ReplayByParent`, `PauseByParent`, `ResumeByParent`, `CancelByParent` |
| A schedule | `SetPeriodicActive`, `DeletePeriodic`, `PausePeriodic`, `ResumePeriodic`, `TriggerPeriodic`, `SkipMissedFires`, and `ReplacePeriodics` for each schedule it switches on or off |
| A queue | `PauseQueue`, `ResumeQueue`, `SetQueueConcurrency` |
| A node | `RequestDrain` |
| A limit | `SetLimit`, `SetKeyLimit` |

<!-- snippet:with-actor -->
```go
ctx = flywheel.WithActor(ctx, flywheel.Actor{
    Type:   flywheel.ActorUser,
    ID:     userID,
    Reason: "stuck behind the payments outage",
    Source: "admin-console",
})
err := flywheel.CancelJob(ctx, db, jobID) // one "cancelled" entry, from the state the job was in
```

An entry names its target (a job's id, a schedule's slug, a queue's name, a node's id, or a limit's name),
the action, the actor, and details: the state a job changed from, and what the call was told to do, such as a
retry's options, whether a cancel fenced a running attempt, or the parent a batched call was scoped to. A
control called with no actor is recorded as `system`, with the context's request id. The runtime requires no
reason: whether an action needs one is your policy, so check it before you call. An actor the history can't
record (an unknown `Type`, a `Reason` over 1,024 bytes, or a `Source` over 64) is refused with a
`*ValidationError` before anything is read or written.

Enqueues write no entry: who enqueued a job is its metadata (see
[Tags, metadata, and who enqueued a job](enqueueing.md#tags-metadata-and-who-enqueued-a-job)). Neither does the
lease sweep: its crashes are recorded in `job_runs`. Nor does the end of an expired job, which nobody decided. Nor does
applying a schedule's definition, with `UpsertPeriodic` or at a scheduler's start, even when it switches the schedule on or
off.

**The history agrees with the change.** An entry is written in the transaction that makes its change (each batch's,
for the batched calls), so it exists exactly when the change committed, and a caller's rollback removes both. A
control reads the job under a row lock and records the state it found there, so a concurrent change commits first and
the entry names the state the job changed from. A job that a batched call left as it was gets no entry. A call that
changes nothing writes nothing.

**Your own record, in the same transaction.** `WithAuditHook` runs your function on the control's
transaction after the entries are written, with those entries, so an audit row of your own commits or
rolls back with the change; the hook's error rolls the control back and is returned.

<!-- snippet:audit-hook -->
```go
ctx = flywheel.WithAuditHook(ctx, func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
    for _, e := range entries {
        _, err := tx.Exec(ctx, `INSERT INTO app_audit (target, action, actor, reason) VALUES ($1, $2, $3, $4)`,
            e.TargetID, string(e.Action), e.Actor.ID, e.Actor.Reason)
        if err != nil {
            return err
        }
    }
    return nil
})
```

**Reading it.** `ListAudit` reads one target's history newest first, or the whole feed oldest first
(`AuditOldest`), filtered by action, actor, and time, behind an opaque cursor, 50 entries a page by default and
at most 200:

<!-- snippet:list-audit -->
```go
page, err := flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{
    TargetType: flywheel.AuditTargetJob, TargetID: jobID, Limit: 20,
})
// page.Entries newest first; pass page.NextCursor as Cursor for the next page.
```

**Keeping it.** Entries outlive the jobs they name: retention prunes the job and keeps its history, the record
that it existed and of who acted on it. Entries are kept forever unless you set `SchedulerConfig.AuditRetention`
(see [Retention](scheduler-and-retention.md#retention)).

**From the CLI.** The commands that change something take `--reason`: `flywheel jobs retry`, `cancel`,
`reschedule`, `priority`, `pause`, `resume`, `delete` and `restore`, `flywheel schedule rm`, `enable`,
`disable`, `pause`, `resume`, `trigger` and `skip`, `flywheel queues pause`, `resume` and `concurrency`,
`flywheel limits set`, and `flywheel nodes drain`. They record the operating-system user
with the source `cli`; `flywheel jobs history <job-id>` prints a job's history.

`Migrate` creates the table. A host-owned schema gets it from the schema files, applied as
[Upgrading an existing database](../INTEGRATING.md#upgrading-an-existing-database) describes, before
deploying, because every control writes it.

<br>

---

**Next: [Replaying work](replay.md)** · [All documentation](../README.md) · Related: [Finding jobs](finding-jobs.md), [What runs next](what-runs-next.md), [Operator API](operator-api.md)
