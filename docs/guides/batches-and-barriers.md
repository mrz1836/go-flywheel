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
parent with `InsertOpts.Parent`. That lineage pointer is what the batch surface reads.

**The rollup answers "how is this batch doing?" from one call.** `Progress` returns a `BatchProgress`:
the per-state child counts, the totals, the parent's own state, and the age of the oldest pending child
— served by a covering index, so it holds at a hundred thousand children.

```go
p, err := flywheel.Progress(ctx, db, parentID)
// p.CountsByState["succeeded"], p.Total, p.Terminal, p.Pending
// p.Pending == 0 means the batch is complete.
```

An unknown or already-pruned parent is a zero rollup with an empty `ParentState`, not an error: children
outlive the parent row, so `Progress` reports them either way. `ProgressMany` rolls up several parents in
a fixed two reads rather than one per parent — a childless or unknown parent still gets an entry, so a
dashboard tells "no children" from "unknown id". `ProgressByKind` is the parentless form, for a host
whose batches are defined by what the work is rather than by who spawned it.

**`paused` is a real, operator-visible state, not a `scheduled_at` trick.** A far-future `scheduled_at`
would be free, but it is indistinguishable from a legitimately deferred job and invisible to every
rollup and health sample — the exact class of "a condition encoded as a side effect of another field"
the runtime avoids. `paused` is the one state that is neither claimable nor terminal: a runner never
picks it up, and it stays held until a resume returns it to `available`. It is unfinished work, so it
keeps `RunUntilIdle` polling and stays counted as non-terminal.

**Pause, resume, and cancel scope to a whole generation.** Each operates in bounded, per-transaction
batches — the lease sweep's shape — and reports what it did by reason, so a running attempt is never
interrupted and a succeeded child is never clobbered:

```go
res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
// res.Changed cancelled; res.SkippedRunning left in flight; res.SkippedTerminal left as they were.
```

`PauseByParent` holds every claimable child; `ResumeByParent` returns the paused ones to `available`,
preserving a deferred child's schedule. The per-id `CancelJob` and `RetryJob` are guarded to the same
standard: a job that has already reached a terminal state is left exactly as it is and `ErrJobTerminal`
is returned, so an operator action can never overwrite a recorded outcome. Re-running a finished job is
deliberate — `RetryJobWithOptions` with `Force` — and replaying a whole cohort of failures, with a
restored retry budget, is its own guide: [Replaying work](replay.md). Moving, reprioritizing, holding,
releasing, or deleting one job is [Changing one job](job-controls.md#changing-one-job). Each of these controls
records who ran it, and why, in the history of every job it changes:
[Who changed a job, and why](job-controls.md#who-changed-a-job-and-why).

**A retry never starts a job while its attempt still runs.** `RetryJob` refuses a running job with
`ErrJobRunning` and leaves it and its lease alone: re-queueing it would let a runner start a second
attempt beside the first, and the job's side effects would happen twice at once. `Force` re-runs
terminal jobs only; it also refuses a job cancelled while its attempt runs, because a cancel fences that
attempt without awaiting its worker. Wait for the attempt to finish, or pass
`RetryOpts{AllowRunning: true}` to re-queue it anyway: the running attempt keeps going, its result is
discarded, and the work runs twice. That is also the way past a cancelled job whose process died before
its attempt returned, whose run stays `started`. If the re-queued job's new attempt then crashes, the
sweep crashes only the run of the attempt it reclaimed: the older attempt keeps its run `started` until
it returns, so the crash is counted once.

**A retry can insist on the state you read.** `RetryOpts{IfState: flywheel.StateDiscarded, Force: true}`
applies only if the job is still `discarded` when its row is locked. A job that moved in the meantime, say
because someone else retried it first, is left as it is and the call returns `ErrJobStateChanged`, so two
operators who press the button at once re-run the job once. `IfState` permits nothing by itself: a
terminal job still needs `Force`.

**The fan-in barrier runs a continuation once a generation completes.** A worker returns `Result.Barrier`
alongside its children, and the runtime enqueues the continuation exactly once, after the last child
reaches *any* terminal state — a half-failed generation still gets its finalizer. It is keyed so a
retried, discarded, or superseded child can never enqueue it twice, and it fires in the transaction
that makes the last pending child terminal: its finalize, a cancel, or the sweep's discard, so no host
writes a retry-unsafe counter. `CancelByParent` over a generation's last pending children therefore
runs the continuation, and the call ends with the batch that fired it, so it never cancels the
continuation it just enqueued. A cancelled running child counts as terminal at the cancel, so the
continuation can start while that child's worker is still running. A child whose `UniqueKey` another job
already holds is not enqueued and not waited for: if every child collides, the continuation is enqueued at
once. On PostgreSQL that can miss one case: a child the job already had finishes while the finalize that
declares the barrier is still uncommitted, and the continuation is not enqueued.

```go
return flywheel.Result{
    FollowUps: children,                                  // each with Parent: true
    Barrier:   &flywheel.Barrier{Kind: "finalize_batch"}, // runs once, when they are all terminal
}, nil
```

The continuation's routing is resolved when the barrier is declared and stored with it: an empty
`Queue`, `ExecutorClass`, or `Priority` on the `Barrier` takes the continuation kind's `Defaults` in the
Runner's registry, then the spawning job's, so every path that fires the barrier enqueues the same row
(see [Worker defaults](deploys-and-kinds.md#worker-defaults)).

The continuation reads what the generation produced through `ChildOutputs` — one entry per terminal
child, its final state paired with its last attempt's recorded output. A barrier-bearing generation is
bounded by `DriverOpts.BarrierMaxChildren` (default 10,000): the barrier costs an index-only completion
count per child finalize, so a wider fan-out is refused with `ErrBarrierTooWide`, directing you to a tree
of bounded generations rather than one that costs `O(children²)`.

**No barrier timeout ships, by design — anchor your own deadline to progress.** A deadline measured from
when a batch was *spawned* kills a healthy batch that is merely behind a deep backlog, which is precisely
when a batch most needs to survive. `BatchProgress.OldestPendingAge` is the signal instead: it measures
from the least-recently-scheduled *pending* child, so a host that wants a deadline anchors it to how long
real work has actually been stalled, not to wall-clock age.

<br>

## Fairness across parents

**The claim is `ORDER BY priority, scheduled_at`, so equal-priority work is strict FIFO.** A lower
priority number is claimed first; ties break by schedule time. That is the right default — it is one
index seek to the front of the queue, `O(batch)` regardless of how deep the backlog is — but it means a
large batch enqueued first fully drains before a small batch enqueued a minute later gets a single
claim. When the two batches belong to different parents (or tenants, or customers), that is
head-of-line blocking, and bulk enqueue makes the starving batch cheap to create.

**Fairness is expressed through the priority column, at enqueue time — not by reordering the claim.** A
runtime policy that interleaved parents in the claim would rank the whole ready set with a window
function before applying the `LIMIT`, which is `O(ready)`: measured against a 166,667-row ready set at
one million rows, that claim runs in **216 ms** where the shipped claim runs in **0.06 ms**, and a
priority-band pre-filter still costs 102 ms because computing the band scans the ready set too (see
[BENCHMARKS](../BENCHMARKS.md)). A runner claims on every poll, so paying that on every claim against
a deep queue is not an option. So the ranking is moved to enqueue time, where it is paid once per job
and the claim stays `O(batch)`: give each parent's *n*-th child the same priority band, so the claim's
existing `(priority, scheduled_at)` order interleaves the parents for free.

```go
// Round-robin two parents by banding their children's priorities. Child i of every
// parent shares band base+i, so the claim takes one child from each parent per band
// instead of draining parent A before parent B is seen.
for i, item := range parentAChildren {
    item.Opts.Priority = priorityBase + i
}
for i, item := range parentBChildren {
    item.Opts.Priority = priorityBase + i
}
```

**Priority still dominates.** Banding interleaves work *of equal urgency*; it does not let a low-priority
parent jump ahead of a high-priority one. Reserve a range of priority numbers for the band offset (say,
`base + (i % window)`) so a genuinely more urgent job at a lower base is still claimed first, and the
banding only decides the order *within* a base.

**A parentless job is its own group of one.** Fairness is keyed on the parent, so a job with no parent
does not share a band with anyone — id 1000 and id 1001, both parentless and both enqueued at the
default priority, are claimed in schedule order exactly as they are today. Banding changes nothing for
work that was never part of a batch; it is a tool for the case where one lineage would otherwise starve
another.

<br>

---

[All documentation](../README.md) · Related: [Replaying work](replay.md), [Job controls](job-controls.md), [Enqueueing](enqueueing.md)
