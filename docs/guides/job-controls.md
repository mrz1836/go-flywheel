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

**A waiting job can be moved, reprioritized, held, or released in place, and a finished one deleted, restored,
or erased.** Each of these controls changes one job by its id and keeps its id, its lineage, and its history,
which a cancel and a fresh enqueue would lose:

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
// SetJobPriority(ctx, db, jobID, 10), PauseJob, ResumeJob, DeleteJob,
// RestoreJob, and PurgeJob take the same shape.
```

**Moving and reprioritizing.** `RescheduleJob` sets the `scheduled_at` of a waiting job — `available`,
`retryable`, `scheduled`, or `paused` — to the time you give, as `InsertOpts.ScheduleAt` does, and keeps
its state: a time in the past makes an available job due at once, and a paused job stays paused.
`SetJobPriority` gives a waiting job another priority, at least 1; runners claim the lowest first. Setting
the priority a job already has changes nothing.

**Holding and releasing.** `PauseJob` holds an `available`, `retryable`, or `scheduled` job in `paused`, where
no runner claims it, and `ResumeJob` returns a paused job to `available` with its `scheduled_at` kept, so a job
paused while deferred stays deferred. Pausing a paused job, or resuming one that isn't paused, changes nothing.
`PauseByParent` and `ResumeByParent` do the same for all of a parent's children.

**Deleting, and undoing it.** `DeleteJob` deletes a finished job — `succeeded`, `cancelled`, or `discarded` —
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
directly when a key holds data to erase), the rolled-up stats, and the sample message of an error group already
rolled up.

<a name="a-job-that-is-still-needed"></a>**A job that is still needed.** An undo reads the job it undoes, and a
[continuation](what-runs-next.md) that follows a batch reads what the children made. So `DeleteJob` and `PurgeJob` refuse a
finished job with `ErrStillNeeded` until what needs it has finished:

| A finished job | Is refused until |
|---|---|
| that something follows: an undo, an alert | that has finished |
| that is a parent, when something follows the end of its children | the children have ended, and what follows them has finished |
| that is a child of such a parent, or of any job that something follows | the same |
| that is the row of a [batch](what-runs-next.md#start-a-batch-from-anywhere) | the items have ended, and what follows them has finished |

A cancelled job has finished too. So to remove a batch now, cancel its live children, then what follows them, and delete it
then. [The runbook](../RUNBOOK.md#symptom-a-job-cant-be-deleted) shows how to find what holds a job.

**None of them touches a running job.** A running job's row belongs to the attempt in flight until that
attempt finalizes, so each control refuses it with `ErrJobRunning` and leaves the job and its lease as they
were (a restore finds nothing to undo). A finished job is refused with `ErrJobTerminal` (by all but the last
three), and an id no live job has (for a restore or a purge, no job at all) with `ErrJobNotFound`. Each reads
the job under a row lock (`FOR NO KEY UPDATE` on PostgreSQL) in a transaction of its own, a savepoint inside yours,
and decides from the state it read, so a job claimed a moment earlier is refused rather than changed under its
attempt.

**Each records who ran it.** A control that changes the job writes one entry to its history in the same
transaction, under the context's actor (see [Who changed a job, and why](#who-changed-a-job-and-why)):
`rescheduled` with the old and new time (`from`, `to`, in UTC), `reprioritized` with the old and new priority,
`paused`, `resumed`, `deleted` with the job's `kind`, `state`, and the unique keys it had, `restored` with when
it had been deleted, or `purged`, each with the state the job changed from (`from_state`). A call that changes
nothing writes nothing.

**From the CLI.** `flywheel jobs reschedule <job-id> --at <RFC3339>`, `jobs priority <job-id> <priority>`,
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
counts the rest by reason: `running` (no action touches a running job), `terminal` (a finished job, which
only a forced retry or a delete acts on, or the row of a [batch](what-runs-next.md#start-a-batch-from-anywhere), which not
even a forced retry runs), `not_terminal` (a waiting job a delete leaves alone), `still_needed` (a
finished job a delete leaves alone because a continuation [still needs it](#a-job-that-is-still-needed)), `state`
(already in the action's target state: a pause of a paused job, a resume of one that isn't paused),
`active_key` (a finished job a forced retry leaves finished because another live job holds its
`UniqueActiveKey`, or an earlier job in the run takes it), and `follows_cancel` (a waiting job a cancel leaves alone
because it follows a cancel, unless you name it by id or by the job it follows, or set `IncludeFollowers`,
[below](#bulk-controls-by-filter)). The `Sample` holds up to 20 of the jobs it would
change, newest first, as `JobView`s, never their args. Its `ResumeAfter` is the newest id it matched.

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
lock (`FOR NO KEY UPDATE` on PostgreSQL), classifies each by the state it reads then, and changes only the rows
still selected and in the action's source states. A job a concurrent call moved is classified by its new
state. One that left the filter, for example because someone retried it a moment earlier and it succeeded, is
left alone and counted nowhere, so a forced retry never re-runs work that just finished. A batch holds its
jobs' locks until it commits, and a finalize of one of them waits that long. A delete is a
`DeleteJob` of each, which `RestoreJob` undoes one at a time; there is no bulk purge.

**A forced retry never doubles work.** `Retry.Force` also retries finished jobs, the incident recovery,
but never one whose attempt still runs: a running job, or a cancelled one whose attempt hasn't
returned, counts as `running`, and `Retry.AllowRunning` is ignored. It never puts two live jobs on one
`UniqueActiveKey` either: of the jobs that share a free key, the first by id goes live and the rest stay
finished, as `active_key`. `Stagger`, on a retry or a reschedule, makes job *i* of the *n* matched due at
`base + Stagger*i/n`, where `base` is now plus `Retry.Delay`, or `RescheduleAt`, as `ReplayOpts.Stagger`
places a replay.

**Resuming an interrupted run.** The context is checked between batches. An interrupted run returns what
it did so far, `Done` false and `ResumeAfter` the last id it passed, with an error wrapping the context's;
the batch in flight rolls back whole, and the committed ones stay. Pass `ResumeAfter` as `After` and the result's `MaxID` as
`MaxID`, with the rest of the spec as it was, to continue: no job is repeated or skipped.

<!-- snippet:bulk-resume -->
```go
res, err := flywheel.BulkJobs(ctx, db, spec)
if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
    spec.After = res.ResumeAfter // keep it: a later call with it carries on from here
    spec.MaxID = res.MaxID       // the spec's own, or the one IncludeFollowers set
}
```

**The history, and what runs next.** Each changed job gets one entry in its history, in its batch's transaction,
under the context's actor: `retried`, `cancelled`, `deleted`, `rescheduled`, `paused`, or `resumed`, with
`via: bulk`, the spec's `operation_id`, the state the job changed from, and the details its single-job
control records. A skipped job gets none, and a `WithAuditHook` hook runs once per batch, its error rolling
that batch back. A bulk cancel enqueues what follows each job it ends, and each group it ends the last job of
([What runs next](what-runs-next.md)).

**A bulk cancel leaves the undos of a cancel alone.** When you cancel a queue, the refunds of the charges it cancels often
wait on that same queue. A waiting job that follows a cancelled job, or a group with a cancelled child, is left as it is
and counted as `follows_cancel`, whoever made that cancel, so a run you resume doesn't undo the first part's undos either.
The count is of those there are when the run begins, and none of them counts in `Matched` or toward `MaxJobs`. Naming
their kind changes nothing: a cancel of charges and refunds still leaves the refund of each charge it cancels.

There are three ways to cancel them as well:

- by `IDs`;
- by the job they follow, `SourceJobID` in the query; or
- with `IncludeFollowers`, which takes every one that the rest of the spec selects. It is for a cancel that was a mistake,
  when the undos should stop too. It never takes one that the run itself enqueues: it leaves out what was enqueued since it
  began, and without a `MaxID` of yours it goes no further than the newest job it matched then, and returns that id as
  `MaxID`. A resumed run needs it, and has nothing else to know the first part's undos by. That works as well as the clocks
  of your processes agree, since an id holds the time of the process that inserted the job. If the newest match came from
  one that runs a second ahead, the resumed run can take the undos of the last second.

**A preview walks its whole selection.** A dry run reads every match up to `MaxJobs`, so its cost grows with the
selection. That of a cancel also counts the waiting jobs it leaves alone, however many there are. It looks for those among
the waiting jobs, or among the ones that follow another, and reads none that has finished. A filter rare along the id order
walks far without its explorer index: a dry run over 1% of a million jobs takes 1.2 s without `jobs_explore_kind` and 0.25 s
with it, and an apply of 100,000 takes 7–8 s either way
([measured](../BENCHMARKS.md#bulk-controls-by-filter-a-dry-run-and-an-apply-at-1000000-jobs)). `ErrorContains`
is PostgreSQL only, as it is for `QueryJobs`.

<br>

## Who changed a job, and why

**Every operator control records who ran it, and why.** Put the operator on the request's context once,
with `WithActor`, and each control called with that context writes one entry to `job_audit` for every job,
queue, schedule, node or limiter it changes:

| Target | Controls |
|---|---|
| One job | `RetryJob`, `RetryJobWithOptions`, `CancelJob`, and the controls of [Changing one job](#changing-one-job) |
| Many jobs | `BulkJobs`, `Replay`, `ReplayByParent`, `PauseByParent`, `ResumeByParent`, `CancelByParent` |
| A schedule | `SetPeriodicActive`, `DeletePeriodic`, `PausePeriodic`, `ResumePeriodic`, `TriggerPeriodic`, `SkipMissedFires`, and `ReplacePeriodics` for each schedule it switches on or off |
| A queue | `PauseQueue`, `ResumeQueue`, `SetQueueConcurrency` |
| A node | `RequestDrain` |
| A limiter | `SetLimiterBudget` |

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

An entry names its target (a job's id, a schedule's slug, a queue's name, a node's id, or a limiter's resource),
the action, the actor, and details: the state a job changed from, and what the call was told to do, such as a
retry's options, whether a cancel fenced a running attempt, or the parent a batched call was scoped to. A
control called with no actor is recorded as `system`, with the context's request id. The runtime requires no
reason: whether an action needs one is your policy, so check it before you call. An actor the history can't
record (an unknown `Type`, a `Reason` over 1,024 bytes, or a `Source` over 64) is refused with a
`*ValidationError` before anything is read or written.

Enqueues write no entry: who enqueued a job is its metadata (see
[Tags, metadata, and who enqueued a job](enqueueing.md#tags-metadata-and-who-enqueued-a-job)). Neither does the
lease sweep: its crashes are recorded in `job_runs`. Nor does applying a schedule's definition, with `UpsertPeriodic`
or at a scheduler's start, even when it switches the schedule on or off.

**The history agrees with the change.** An entry is written in the transaction that makes its change (each
batch's, for the batched calls), so it exists exactly when the change committed, and a caller's rollback
removes both. A control reads the job under a row lock (`FOR NO KEY UPDATE` on PostgreSQL) and records
the state it found there, so a concurrent change commits first and the entry names the state the job
changed from. A job that a batched call left as it was gets no entry. A call that changes nothing writes nothing.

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

**Next: [Replaying work](replay.md)** · [All documentation](../README.md) · Related: [Replaying work](replay.md), [What runs next](what-runs-next.md), [Operator API](operator-api.md)
