<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# What runs next

How to run a job when another one ends, or when all of a job's children have ended. How to follow, pause, resume and
cancel those children, and how to keep one large batch from starving another.

<br>

## Contents

- [When a job ends](#when-a-job-ends)
- [When all children have ended](#when-all-children-have-ended)
- [Start a batch from anywhere](#start-a-batch-from-anywhere)
- [What to remember](#what-to-remember)
- [A kind's own list](#a-kinds-own-list)
- [What a continuation takes over](#what-a-continuation-takes-over)
- [Groups in detail](#groups-in-detail)
- [Batch progress and controls](#batch-progress-and-controls)
- [Fairness across parents](#fairness-across-parents)

<br>

## When a job ends

**When a job ends, or when all of a job's children have ended, the runtime can enqueue another job, in the same
transaction.** That other job is called a continuation. It is enqueued even when the first one's process was killed.

**Undo something when a job fails for good.** Declare it on the kind, and every job of the kind has it:

<!-- snippet:kind-list -->
```go
func (ChargeInvoice) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
        {On: flywheel.EndFailure, Kind: "refund_invoice"}, // gets the charge's args
    }}
}
```

<!-- snippet:still-ended -->
```go
func (w RefundInvoice) Work(ctx context.Context, job *flywheel.Job[ChargeArgs]) (flywheel.Result, error) {
    if ended, ok := job.Ended(); ok {
        // Someone may have retried the charge since. Then there is nothing to undo.
        if still, err := ended.StillEnded(ctx, w.DB); err != nil || !still {
            return flywheel.Result{}, err
        }
    }
    return flywheel.Result{}, w.Refund(ctx, job.Args.InvoiceID)
}
```

**Do something more when one job succeeds.** This adds to what the kind declares:

<!-- snippet:on-end -->
```go
id, err := flywheel.Insert(ctx, client, charge, flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
    {On: flywheel.EndSuccess, Kind: "email_receipt"},
}})
```

A job a worker returns takes the same list, in `FollowUp.OnEnd`.

**Hear about any failure of a kind.** One alert worker serves many kinds, so give it args of its own. Nil would pass it
each kind's:

<!-- snippet:alert-list -->
```go
// In the Defaults of each kind:
return flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
    {On: flywheel.EndFailure, Kind: "alert", Args: struct{}{}},
}}
```

<!-- snippet:alert -->
```go
func (w Alert) Work(ctx context.Context, job *flywheel.Job[struct{}]) (flywheel.Result, error) {
    ended, _ := job.Ended()
    text := fmt.Sprintf("%s %s %s: %s", ended.Kind, ended.JobID, ended.Reason, ended.Error)
    if ended.Children != nil { // the end of a parent's children, or of a batch: the parent itself may have succeeded
        text = fmt.Sprintf("%s %s: %d of its jobs failed, %d cancelled", ended.Kind, ended.JobID,
            ended.Children[flywheel.StateDiscarded], ended.Children[flywheel.StateCancelled])
    }
    return flywheel.Result{}, w.Post(ctx, text)
}
```

Both of these workers serve a kind that isn't their args' own. If you'd rather write a function than a type, register it
with [`RegisterKindFunc`](workers-and-concurrency.md#registering-a-worker). To test an undo from start to end, see
[Testing](testing.md#what-follows-a-job-such-as-an-undo).

`job.Ended()` returns an `EndedJob`: the job's id, kind, queue, state, attempt and last run, when it ended, the `Reason`
(`succeeded`, `failed`, `cancelled` or `crashed`), and the error its last attempt recorded. A crash records none.

<br>

## When all children have ended

**A worker splits work up by returning children, and names what follows them all:**

<!-- snippet:children-end -->
```go
return flywheel.Result{
    FollowUps:     pages, // each with Parent: true
    OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report"}},
}, nil
```

The continuation reads what the children produced through the job it follows, their parent:

<!-- snippet:child-outputs -->
```go
ended, _ := job.Ended()
// ended.Children counts them by state, for example 2 succeeded and 1 discarded.
outputs, err := flywheel.ChildOutputs(ctx, w.DB, ended.JobID, flywheel.ListRunsParams{})
```

**Only `ended.Children` says how the children did.** `ended.State`, `ended.Reason` and `ended.Error` are the parent's, which
has usually succeeded: it did its part when it split the work up. A continuation with `EndFailure` therefore often reads
`succeeded` there, and no error. `ChildOutputs` returns one entry per finished child: its final state, and what its last
attempt recorded as output.

```mermaid
flowchart LR
    P[Parent job] -->|FollowUps| C1[Child 1]
    P -->|FollowUps| C2[Child 2]
    P -->|FollowUps| C3[Child 3]
    C1 -->|succeeded| B{All ended?}
    C2 -->|discarded| B
    C3 -->|succeeded| B
    B -->|EndFailure, EndAny| F[Continuation]
```

<br>

## Start a batch from anywhere

**`InsertBatch` inserts jobs and what follows them all,** in one call and one transaction, or in yours. No job of your own
has to split the work up first:

<!-- snippet:insert-batch -->
```go
batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
    Exec:  tx, // your transaction, wrapped: pgxexec.Wrap(tx) or flywheel.WrapSQL(tx)
    Items: resizeJobs,
    OnEnd: []flywheel.Continuation{
        {On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
        {On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
    },
}) // batch.BatchID works with Progress, CancelByParent and ChildOutputs
```

- **It is all or nothing.** If another job holds the batch's `UniqueKey`, or a key of any item, nothing is inserted: a
  batch with an item missing could not say that all of it succeeded, or that nothing failed. The error is an
  `*AlreadyEnqueuedError`, and `batch.ExistingIDs` names the holder for every item. Your transaction stays usable. Two items
  with the same key are a mistake, and are refused with a `*ValidationError`.
- **It takes 1 to 10,000 items** (`MaxBatchItems`), the same `BatchItem`s as [`InsertMany`](enqueueing.md#bulk-enqueue-and-the-follow-up-ceiling).
  Each gets its kind's `Defaults` and its kind's own list. To go over the limit, insert the rest with `InsertMany` in the
  same transaction, with `Opts.Parent` set to `batch.BatchID`. It leaves out a job whose key is held.
- **Give every entry of `OnEnd` its `Args`,** `struct{}{}` for a worker that takes none. A batch has none to pass on.
- **`OnEnd` may be empty.** The id alone lets you follow the batch with `Progress`, and cancel or pause it as a whole.
- **`Queue` is for what follows,** not for the items: it takes an entry that names no queue and whose kind names none.

**The batch is a job itself,** of the kind `flywheel:batch` (`BatchKind`), and the items are its children. It is there as
`succeeded` from the start, and nothing ever runs it:

- **`WaitForJob` on its id returns at once.** To wait for the batch, poll `Progress` until `Pending` is zero, or let `OnEnd`
  enqueue what comes next.
- **Lists and counts of jobs have it,** as one succeeded job with the batch's tags and metadata:
  `flywheel jobs ls --kind flywheel:batch` lists your batches, and `flywheel jobs tree <id>` shows all of one. Nothing that
  measures work has it. It is in no queue's depth, not in the finish feed, and `Stats` doesn't count it as enqueued.
- **It can't be retried,** with `Force` either: `RetryJob` returns `ErrJobTerminal`, and a bulk retry or a `Replay` skips it as
  finished. To run what failed again, replay the items with [`ReplayByParent`](replay.md). When they have ended, `OnEnd` is
  judged again.
- **It stays while one of its items is unfinished,** or [a continuation needs it](#what-is-kept): no delete and no retention
  removes it. After that its age counts from the insert, so [retention](scheduler-and-retention.md#retention) can remove it
  before the items that took longer. A replay of those is then followed by nothing.
- **Items of one priority that are due at once run in no order you can rely on.** On PostgreSQL those with a unique key are
  inserted in the order of their keys, so that two batches with the same keys never wait for each other in a circle. Give
  them priorities if the order matters.

In the worker of a continuation, `ended.JobID` is the batch's id, `ended.Children` counts the items by state, and
`ended.EndedAt` is the time of the insert. `ended.State` is always `succeeded`, whatever became of the items.

<br>

## What to remember

1. **Say when.** `EndSuccess`, `EndFailure` or `EndAny`. For children, success means every one succeeded, and failure
   means at least one didn't. A cancelled job didn't succeed.
2. **Once per end.** The runtime's own retries, snoozes and crash recoveries aren't ends. A finished job that someone
   retries by hand can end again, and its continuations then run again. That is why an undo asks `StillEnded` first.
3. **A cancelled or crashed job's worker may still be running** when its continuation starts. `ended.AttemptMayRun` says
   so.
4. **A continuation isn't a child.** Its worker finds what it follows with `job.Ended()`, not `job.ParentJobID`.
   `Progress`, `ListChildren`, `CancelByParent` and the other calls that take a parent leave it out. To see what followed
   a job, use `JobQuery.SourceJobID`, `JobTree`, or `flywheel jobs tree`.
5. **What a continuation needs is kept.** Until it has finished, the jobs it follows can't be deleted, purged or pruned.
6. **When children fail, replay the failed children, not the parent** ([`ReplayByParent`](replay.md)). A retried parent
   adds new children to the same group, and the old failure still counts, so a second run that goes well would still end
   as a failure.
7. **A kind's own list needs to be known.** Whoever has the worker's registry adds it: a client at the insert, else a
   runner when it starts the job, else a sweep when it ends the job. Only a [job control](job-controls.md) never has the
   registry. So a job inserted without it and cancelled before any runner started it has only the list its insert gave
   it.
8. **A group is the children that are left.** Once retention or a delete has removed a child, or the parent, a later
   replay is judged without it. Replay a group while it is whole.

A continuation has no timeout. If you need a deadline for a batch, measure it with `BatchProgress.OldestPendingAge`, the
time since the longest-waiting pending child was due. A deadline measured from when the batch was spawned would also end
a healthy batch that is only behind a deep backlog.

<br>

## A kind's own list

A worker's `Defaults().OnEnd` is read once, by `Register`. Give the registry to the clients that insert jobs
(`ClientOpts.Registry`) and to the Scheduler's `Client`, and each job has its kind's list from the start. A runner always
knows its own workers, so a job that came without one gets it when a runner first starts it, which costs one more
statement.

- **It is added beside the list the insert gives,** each with at most `MaxContinuations` entries, which is 4. Neither
  replaces the other.
- **It is added once.** A job keeps the list it has over its retries, and over a deploy that changes what the kind
  declares.
- **A chain runs each kind once.** What follows a job has its own kind's list too, so that someone can be told when the
  refund itself fails. An entry of a kind's list is left out, with a warning in the log, when a job of its kind already
  led to this one, or two kinds that name each other would never end. Only the lists of kinds are cut short this way: what
  an insert or a worker's result names always runs. A job that a worker returns or inserts starts a chain of its own, so a
  worker can still close a loop itself.
- **A list that can't work stops the program when it starts.** `Register` panics for an entry without `On` or `Kind`, with
  args that can't be stored, or that names the kind itself.

`KindInfo.OnEnd` shows the list of each kind ([Describing kinds](deploys-and-kinds.md#describing-kinds)), and `GetJob`
that of a job, where `FromKind` marks its kind's entries.

<br>

## What a continuation takes over

| Field | Where it comes from |
|---|---|
| `Args` | the entry; nil passes on the args of the job it follows. For a worker that takes none, pass `struct{}{}` |
| `Queue`, `Priority`, `ExecutorClass` | the entry, then its kind's `Defaults`, then the job it follows. For a batch that is `BatchSpec.Queue` (or `default`), priority 100 and any executor class |
| `Tags` | the entry, then its kind's `Defaults` |
| Max attempts, timeout | its kind's `Defaults`, then the runtime's |
| Request id, trace context | the job it follows |

The `Defaults` are read from the `Registry` of the client that inserts the job, or of the Runner that records the result,
and stored with the list. What is still empty is filled when the job ends, from the `Registry` of the Runner, or of the
Scheduler's `Client` ([Worker defaults](deploys-and-kinds.md#worker-defaults)). A job control has none.

An entry without `On` or `Kind`, with args that can't be stored as JSON or that hold a number PostgreSQL can't store
(over 131,072 digits before the point or 16,383 after it), with tags past the limits, or with a kind, queue or executor
class longer than 512 bytes, is refused: by the insert, with a `*ValidationError` naming `on_end`, or with the worker's
result, which discards the job.

An [`InsertHook`](enqueueing.md#tags-metadata-and-who-enqueued-a-job) sees a continuation as
`InsertSourceContinuation`, spawned by the job it follows. A hook that fails or panics can't stop a job from ending, nor
can metadata of its that the database refuses: the
continuation is enqueued without what the hook adds, and the runtime logs a warning.

<br>

## Groups in detail

**A group is a parent and its children, and it is open while any of them is unfinished,** the parent included. Only the
children decide whether it succeeded. It is judged in the transaction that ends its last job: a finalize, a cancel, or
the sweep's discard. `CancelByParent` over a parent's last pending children therefore enqueues what follows them.

- **A child whose `UniqueKey` another job holds is not enqueued, and not waited for.** If that happens to every child,
  and the job has no other, the group ends with the parent, as a success. `ended.Skipped` counts the ones whose key is
  held by a job outside the group.
- **A job added to a group that has ended opens it again,** and so does a child that is retried or replayed. The group
  then ends once more. A continuation that adds a child to the group it follows would therefore start itself again, for
  ever.
- **A cancelled running child has ended at the cancel,** so what follows can start while that child's worker still runs.
- **A parent that is retried by hand** drops its list when no child is unfinished, since that group has been judged. The
  new run returns its own. With a child still running the list stays, and the group is judged when the parent has ended
  again, by the new run's list if it returns one.
- **A paused child is unfinished,** so its group waits for it.

A result with `OnChildrenEnd` and no child with `Parent: true` is refused with `ErrNoChildren`, and the job is discarded.
`DriverOpts.FollowUpLimit` bounds the children of one result. A group may be larger than that, and the end of a child
does not cost more as its group grows.

<a name="what-is-kept"></a>**What a continuation needs is kept.** The end of a group reads what follows it off the
parent's row, and judges by the children that are there. A continuation then reads what they made. So a finished job can't
be removed while

- it is in a group that has not ended and whose end something follows, as the parent or as a child;
- a job that has not finished follows it, or follows its parent; or
- it is the row of an [`InsertBatch`](#start-a-batch-from-anywhere) of which an item has not finished, whether something
  follows the batch or not.

`DeleteJob` and `PurgeJob` refuse such a job with `ErrStillNeeded`, a bulk delete skips it as `still_needed`, and
[retention](scheduler-and-retention.md#retention) passes it over, whatever its age. A child or a continuation left paused
keeps the others for as long as it stays paused. To remove them now, cancel what is live in the group, then what follows it,
and delete then.

**A parent keeps its children only once it has said what follows them,** which it does when it ends. Until then a child
that has finished can go, and the group is judged by those that are left. So keep the retention window longer than your
longest parent runs.

**In a transaction of your own that ends in [`CompleteTx`](../CONTRACT.md#completing-a-job-inside-your-own-transaction),
use `READ COMMITTED`.** In a stricter one, two children that end together conflict, and one of them has to run again.

<br>

## Batch progress and controls

A worker spawns children by returning `FollowUp{Parent: true}`, `InsertBatch` inserts them under a batch, and any other
insert sets a child's parent with `InsertOpts.Parent`. The batch reads and controls below work from that parent id, which
for an `InsertBatch` is `BatchResult.BatchID`.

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
