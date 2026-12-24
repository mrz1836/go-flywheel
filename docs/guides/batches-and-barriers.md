<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Batches and barriers

How to follow, pause, resume and cancel the children of one job, how to run a continuation once they have all
finished, and how to keep one large batch from starving another.

<br>

## Contents

- [Batch progress, controls, and the fan-in barrier](#batch-progress-controls-and-the-fan-in-barrier)
- [Fairness across parents](#fairness-across-parents)

<br>

## Batch progress, controls, and the fan-in barrier

A worker spawns children by returning `FollowUp{Parent: true}`, and the enqueuing caller sets a child's
parent with `InsertOpts.Parent`. The batch reads and controls below work from that parent id.

**`Progress` reports how a batch is doing.** It returns a `BatchProgress`: the per-state child counts, the
totals, the parent's own state, and the age of the oldest pending child. An index serves the counts
(`jobs_parent_state`), so the read stays cheap on a large batch.

<!-- snippet:progress -->
```go
p, err := flywheel.Progress(ctx, db, parentID)
// p.CountsByState["succeeded"], p.Total, p.Terminal, p.Pending
// p.Pending == 0 means the batch is complete.
```

A parent that is unknown, deleted, or already removed by retention is not an error: its `ParentState` is empty,
and any children that remain are still counted. `ProgressMany` rolls up several parents in two reads, whatever
their number, and gives a childless or unknown parent an entry too, so a dashboard can tell "no children" from
"unknown id". `ProgressByKind` rolls up by kind instead of by parent. Neither fills `OldestPendingAge`.

**`paused` is a job state of its own.** No runner claims a paused job, and it stays held until a resume returns
it to `available`. It is unfinished work, so rollups count it as pending and it keeps `RunUntilIdle` polling.

**Pause, resume, and cancel act on all of a parent's children.** Each works in batches of
`ScopeOpts.BatchSize` children (1,000 by default, at most 5,000), one transaction per batch, and counts what it
left alone by reason. None of them interrupts a running child or changes a finished one:

<!-- snippet:cancel-by-parent -->
```go
res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
// res.Changed cancelled; res.SkippedRunning left in flight; res.SkippedTerminal left as they were.
```

`PauseByParent` holds every claimable child; `ResumeByParent` returns the paused ones to `available`, preserving
a deferred child's schedule. The per-id `CancelJob` and `RetryJob` leave a finished job as it is too, and return
`ErrJobTerminal`. To re-run a finished job, call `RetryJobWithOptions` with `Force`; to re-run many failures,
see [Replaying work](replay.md). `CancelJob`, unlike `CancelByParent`, also cancels a running job: see
[Cancelling a running job](leases-and-cancellation.md#cancelling-a-running-job). Moving, reprioritizing,
holding, releasing, or deleting one job is [Changing one job](job-controls.md#changing-one-job). Each of these
controls records who ran it, and why, in the history of every job it changes:
[Who changed a job, and why](job-controls.md#who-changed-a-job-and-why).

**A retry never starts a job while its attempt still runs.** `RetryJob` refuses a running job with
`ErrJobRunning` and leaves it and its lease alone: re-queueing it would let a runner start a second attempt
beside the first, and the job's side effects would happen twice at once. `Force` adds finished jobs to what a
retry accepts; it still refuses a job cancelled while its attempt runs, because a cancel fences that attempt
without awaiting its worker. Wait for the attempt to finish, or pass `RetryOpts{AllowRunning: true}` to re-queue
it anyway: the running attempt keeps going, its result is discarded, and the work runs twice. That is also the
way past a cancelled job whose process died before its attempt returned, whose run stays `started`. If the
re-queued job's new attempt then crashes, the sweep crashes only the run of the attempt it reclaimed: the older
attempt keeps its run `started` until it returns, so the crash is counted once.

**A retry can insist on the state you read.** `RetryOpts{IfState: flywheel.StateDiscarded, Force: true}`
applies only if the job is still `discarded` when its row is locked. A job that moved in the meantime, for
example because someone else retried it first, is left as it is and the call returns `ErrJobStateChanged`, so
two operators who retry it at the same moment re-run it once. `IfState` permits nothing by itself: a
terminal job still needs `Force`.

```mermaid
flowchart LR
    P[Parent job] -->|FollowUps| C1[Child 1]
    P -->|FollowUps| C2[Child 2]
    P -->|FollowUps| C3[Child 3]
    C1 -->|succeeded| B{Barrier: all finished?}
    C2 -->|discarded| B
    C3 -->|succeeded| B
    B -->|once| F[Continuation]
```

**The fan-in barrier runs a continuation once a generation completes.** A worker returns `Result.Barrier`
alongside its children, and the runtime enqueues the continuation once, after the last child reaches
*any* terminal state, so a generation with failures still gets its continuation. The continuation has the unique
key `barrier:<parent id>`, so a retried, discarded, or superseded child cannot enqueue it twice, and it is
enqueued in the transaction that makes the last pending child terminal: its finalize, a cancel, or the sweep's
discard. `CancelByParent` over a generation's last pending children therefore enqueues the continuation, and the
call ends with the batch that did, so it never cancels the continuation it just enqueued. A generation whose
children were replayed after the continuation was enqueued does not enqueue it again. A cancelled running child
counts as terminal at the cancel, so the continuation can start while that child's worker is still running. A
child whose `UniqueKey` another job already holds is not enqueued and not waited for: if every child collides,
the continuation is enqueued at once. On PostgreSQL that can miss one case: a child the job already had finishes
while the finalize that declares the barrier is still uncommitted, and the continuation is not enqueued.

<!-- snippet:barrier -->
```go
return flywheel.Result{
    FollowUps: children,                                  // each with Parent: true
    Barrier:   &flywheel.Barrier{Kind: "finalize_batch"}, // runs once, when they are all terminal
}, nil
```

**Retention keeps the parent while its barrier waits.** The barrier is stored on the parent's row, and the parent
has finished by the time its children run. [Retention](scheduler-and-retention.md#retention) keeps it, whatever its
age, until its last child finishes; a child left paused keeps it for as long as it stays paused. A `PurgeJob` removes
it at once, and the continuation is then never enqueued. Children that finished are still pruned by their own age, and
are then missing from what the continuation reads, so keep the window longer than your slowest batch.

**A parent gets one continuation.** Its unique key names the parent, so a parent retried with `Force` that
declares its barrier again enqueues no second one while the first continuation's row exists.

The continuation's routing is resolved when the barrier is declared and stored with it: an empty
`Queue`, `ExecutorClass`, or `Priority` on the `Barrier` takes the continuation kind's `Defaults` in the
Runner's registry, then the spawning job's, so every path that fires the barrier enqueues the same row
(see [Worker defaults](deploys-and-kinds.md#worker-defaults)).

The continuation is itself a child of the same parent, so `job.ParentJobID` names the generation. It reads what
the generation produced through `ChildOutputs`: one entry per finished child, its final state paired with its
last attempt's recorded output.

A generation with a barrier has at most `DriverOpts.BarrierMaxChildren` children (10,000 by default), because
each child's finalize counts the ones still pending. A job that returns more is discarded with
`ErrBarrierTooWide`: split the work into a tree of smaller generations. A job that returns a barrier and no child
with `Parent: true` is discarded with `ErrBarrierNoChildren`.

**A barrier has no timeout.** If you need a deadline, measure it with `BatchProgress.OldestPendingAge`, the time
since the longest-waiting pending child was due. A deadline measured from when the batch was spawned would also
end a healthy batch that is only behind a deep backlog.

<br>

## Fairness across parents

**The claim is `ORDER BY priority, scheduled_at`, so equal-priority work is strict FIFO.** A lower
priority number is claimed first; ties break by schedule time. That order reads only the front of the queue,
however deep the backlog is, but it means a large batch enqueued first is claimed in full before a small batch
enqueued a minute later gets a single claim. When the two batches belong to different parents, tenants or
customers, the first one starves the second.

**To interleave batches, band their priorities at enqueue time.** Give each parent's *n*-th child the same
priority, and the claim's `(priority, scheduled_at)` order takes one child from each parent in turn. The
runtime does not rank parents in the claim itself, because that would read the whole ready set on every poll:
with 166,667 ready rows in a table of a million, such a claim takes 216 ms where the shipped one takes 0.06 ms
([measured](../BENCHMARKS.md#parent-fairness-the-claim-cost-that-chose-the-mechanism)).

<!-- snippet:banding -->
```go
const priorityBase = 100 // the runtime's default priority; zero would mean "unset"
for _, children := range [][]flywheel.BatchItem{parentA, parentB} {
    for i := range children {
        children[i].Opts.Priority = priorityBase + i
    }
}
```

**Bands use up priority numbers.** A large batch reaches far past its base: child 5,000 at base 100 has priority
5,100 and is claimed after every job at a lower number, unbanded ones included. Cap the offset with a window
(`priorityBase + i%window`) so that a batch stays within a range you reserve, and give work that must run first
a priority below that range, and work that may wait one above it.

<br>

---

**Next: [Periodic jobs](periodic-jobs.md)** · [All documentation](../README.md) · Related: [Replaying work](replay.md), [Job controls](job-controls.md), [Enqueueing](enqueueing.md)
