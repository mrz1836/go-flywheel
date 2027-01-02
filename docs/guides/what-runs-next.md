<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# What runs next

**When a job ends, or when all the jobs of a batch have ended, the runtime can enqueue another job, in the same
transaction.** That other job is called a continuation. It is enqueued even when the process that ran the first job was
killed.

The first six sections are all most programs need. The rest is for looking things up.

<br>

## Contents

- [Undo a job that failed for good](#undo-a-job-that-failed-for-good)
- [Do something more when one job succeeds](#do-something-more-when-one-job-succeeds)
- [Split work up, then continue when it is all done](#split-work-up-then-continue-when-it-is-all-done)
- [Start a batch from anywhere](#start-a-batch-from-anywhere)
- [Hear about any failure of a kind](#hear-about-any-failure-of-a-kind)
- [What to remember](#what-to-remember)

In detail:

- [A kind's own list](#a-kinds-own-list)
- [What a continuation takes over](#what-a-continuation-takes-over)
- [What a continuation knows](#what-a-continuation-knows)
- [Groups](#groups)
- [Batches](#batches)
- [What is kept](#what-is-kept)
- [Progress and controls](#progress-and-controls)

<br>

## Undo a job that failed for good

A job reserves stock for an order. When it fails for good the stock must go back, also when its process was killed halfway
and can't do that itself.

**The job and its worker.** `Defaults` names the kind that undoes it, and every job of the kind has that. The undo gets the
same args:

<!-- snippet:reserve -->
```go
// ReserveStock is what the job is given, and Kind is what it is called.
type ReserveStock struct {
    OrderID int `json:"order_id"`
}

func (ReserveStock) Kind() string { return "reserve_stock" }

// reserveTimeout is how long one attempt may take.
const reserveTimeout = time.Minute

// ReserveStockWorker runs the kind. Reserve stands for the call to your warehouse.
type ReserveStockWorker struct {
    Reserve func(ctx context.Context, orderID int) error
}

func (ReserveStockWorker) Kind() string { return "reserve_stock" }

func (ReserveStockWorker) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{
        Timeout: reserveTimeout,
        OnEnd:   []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "release_stock"}},
    }
}

func (w ReserveStockWorker) Work(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
    return flywheel.Result{}, w.Reserve(ctx, job.Args.OrderID)
}
```

**The undo** is a worker like any other:

<!-- snippet:release -->
```go
// ReleaseStockWorker undoes a reservation. Release does nothing for an order that has none.
type ReleaseStockWorker struct {
    DB      flywheel.Executor
    Release func(ctx context.Context, orderID int) error
}

func (ReleaseStockWorker) Kind() string { return "release_stock" }

func (w ReleaseStockWorker) Work(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
    if ended, ok := job.Ended(); ok {
        if still, err := ended.StillEnded(ctx, w.DB); err != nil || !still {
            return flywheel.Result{}, err // the reservation was retried since, so leave it alone
        }
        if wait := reserveTimeout - time.Since(ended.EndedAt); ended.AttemptMayRun && wait > 0 {
            return flywheel.Result{}, flywheel.Snooze(wait) // its worker may still be reserving
        }
    }
    return flywheel.Result{}, w.Release(ctx, job.Args.OrderID)
}
```

- **It asks whether the reservation is still a failure.** Somebody may have retried it since, and that attempt may be at work
  or have succeeded.
- **It waits while the other worker may still run.** Neither a cancel nor a lost lease stops a worker. Its timeout does, if it
  heeds its context: one that ignores its context can run for longer, and reserve after the release.
- **It releases without asking whether anything was reserved.** It also follows a job that was cancelled, or
  [expired](expiring-jobs.md), before it started, so releasing must do no harm then. An undo that moves money has to know
  more: see the [cookbook](../COOKBOOK.md#10-undo-a-job-that-failed-for-good--insertoptsonend).

An undo can fail for good too, and nobody hears of it unless its own `Defaults` name
[an alert](#hear-about-any-failure-of-a-kind).

If another job may reserve stock for the same order in the meantime, reserve under `job.ID`, and release `ended.JobID`: the
undo then never touches the other one's.

**Register both, and give the client the registry,** so that each job has its timeout and its undo from the start:

<!-- snippet:stock-wiring -->
```go
registry := flywheel.NewRegistry()
flywheel.Register(registry, ReserveStockWorker{Reserve: warehouse.Reserve})
flywheel.Register(registry, ReleaseStockWorker{DB: db, Release: warehouse.Release})
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
```

**A failure is every end but a success:** the last attempt failed, crashed or was spent by a shutdown, the error was
permanent, somebody cancelled the job, or it [expired](expiring-jobs.md). An attempt that will be retried is no end.

**Keep a Scheduler running,** as the [quick start](../../README.md#quick-start) does. When a process is killed, the
Scheduler's lease sweep finds its jobs, within about two minutes at the defaults. It returns each to the queue while it has
attempts left, and ends it, which enqueues the undo, when it has none.

[Testing](testing.md#what-follows-a-job-such-as-an-undo) shows how to test an undo, and
[`examples/undo-and-batch`](../../examples/undo-and-batch) is a program that runs one.

<br>

## Do something more when one job succeeds

Name it where you insert the job. It is added to what the kind declares, so this reservation has its undo as well:

<!-- snippet:on-end -->
```go
id, err := flywheel.Insert(ctx, client, reservation, flywheel.InsertOpts{OnEnd: []flywheel.Continuation{
    {On: flywheel.EndSuccess, Kind: "confirm_order"},
}})
```

A kind registered as a plain function has no `Defaults`, so name its undo here too, with `EndFailure`. A job that a worker
returns takes the same list, in `FollowUp.OnEnd`.

<br>

## Split work up, then continue when it is all done

A worker returns the parts as its children, and names what follows them all:

<!-- snippet:children-end -->
```go
func (SplitReport) Work(_ context.Context, job *flywheel.Job[ReportArgs]) (flywheel.Result, error) {
    pages := make([]flywheel.FollowUp, job.Args.Pages)
    for i := range pages {
        pages[i] = flywheel.FollowUp{Kind: "render_page", Args: PageArgs{Page: i + 1}, Parent: true}
    }
    return flywheel.Result{
        FollowUps:     pages, // Parent: true makes each a child of this job
        OnChildrenEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble_report"}},
    }, nil
}
```

`OnChildrenEnd` counts only when this worker succeeds. For a failure of its own, name an `OnEnd` as above.

`assemble_report` gets the report's args. It finds the pages through the job it follows, their parent:

<!-- snippet:child-outputs -->
```go
func (w AssembleReport) Work(ctx context.Context, job *flywheel.Job[ReportArgs]) (flywheel.Result, error) {
    ended, ok := job.Ended()
    if !ok { // somebody enqueued it by hand: it has no pages to find
        return flywheel.Result{}, flywheel.Permanent(errors.New("this job follows no report"))
    }
    // One entry for each page: its id, its final state, and the Output its worker returned.
    pages, err := flywheel.ChildOutputs(ctx, w.DB, ended.JobID, flywheel.ListRunsParams{})
    if err != nil {
        return flywheel.Result{}, err
    }
    return flywheel.Result{}, w.Assemble(ctx, job.Args, pages)
}
```

The page that was inserted last comes first, so put the page's number in its `Output` if the order matters. A page that
failed has no `Output`, unless its worker returned one beside the error. `ended.Children` counts the pages by state.

```mermaid
flowchart LR
    P[Report] -->|FollowUps| C1[Page 1]
    P -->|FollowUps| C2[Page 2]
    P -->|FollowUps| C3[Page 3]
    C1 -->|succeeded| B{All ended?}
    C2 -->|discarded| B
    C3 -->|succeeded| B
    B -->|"EndFailure or EndAny"| F[Continuation]
```

<br>

## Start a batch from anywhere

`InsertBatch` does the same from a request or a script. It inserts the jobs, and what follows them all, or nothing:

<!-- snippet:insert-batch -->
```go
items := make([]flywheel.BatchItem, len(images))
for i, image := range images {
    args, err := json.Marshal(ResizeImage{Image: image})
    if err != nil {
        return "", err
    }
    items[i] = flywheel.BatchItem{Kind: "resize_image", Args: args}
}
batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
    Items: items,
    OnEnd: []flywheel.Continuation{
        {On: flywheel.EndSuccess, Kind: "publish_gallery", Args: gallery},
        {On: flywheel.EndFailure, Kind: "alert_gallery", Args: gallery},
    },
    Exec: tx, // your own transaction. Leave it out, and the batch commits by itself
})
```

[Enqueueing in your transaction](../DATABASE.md#enqueueing-in-your-transaction) shows how to begin one that both databases
take.

Both continuations take a `Gallery`, and an args type can name only one kind. `RegisterKindFunc` takes the kind as well:

<!-- snippet:gallery-workers -->
```go
flywheel.RegisterKindFunc(registry, "publish_gallery", publishGallery) // both take a *flywheel.Job[Gallery]
flywheel.RegisterKindFunc(registry, "alert_gallery", alertGallery)
```

`batch.BatchID` stands for the whole batch:

- **See how far it is** with [`Progress(ctx, db, batch.BatchID)`](#progress-and-controls). It is done when `Pending` is zero.
- **Give up on it** with `CancelByParent`. `CancelJob` on this id returns `ErrJobTerminal`: the batch's own row has finished
  from the start. [The runbook](../RUNBOOK.md#giving-up-on-a-batch) has the commands.
- **Run what failed again** with [`ReplayByParent`](replay.md). When the items have ended, `OnEnd` is judged again.

**Leave `UniqueKey` off the items.** When any job holds the key of one, also a job that finished long ago, nothing of the
batch is inserted: with a key on each image, a single one that was resized before keeps out the whole gallery. For a request
that may come twice, give the batch itself a key, in `BatchSpec.UniqueKey`
([cookbook](../COOKBOOK.md#11-insert-many-jobs-and-one-that-runs-after-them-all--insertbatch)).

<br>

## Hear about any failure of a kind

One worker can serve many kinds. Name it in the `Defaults` of each, with args of its own, since nil would pass it each
kind's:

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
    return flywheel.Result{}, w.Post(ctx, text) // export 019a… failed: the disk is full
}
```

It also hears of each job that [expired](expiring-jobs.md#how-an-expired-job-ends), when a kind gives its jobs an expiry. To
leave those out, return when `ended.Reason` is `flywheel.ReasonExpired`.

<br>

## What to remember

1. **Say when.** `EndSuccess`, `EndFailure` or `EndAny`. For children, success means every one succeeded, and failure
   means at least one didn't. A cancelled job didn't succeed, and neither did an expired one.
2. **Once per end.** The runtime's own retries, snoozes and crash recoveries are no ends, and neither is a job handed back
   by a shutdown. A finished job that somebody retries by hand can end again, and its continuations then run again. That is
   why an undo asks `StillEnded` first.
3. **A cancelled or crashed job's worker may still be running** when its continuation starts, and so may that of an expired
   job which the lease sweep had put back. `ended.AttemptMayRun` says so.
4. **A continuation isn't a child.** Its worker finds what it follows with `job.Ended()`, not `job.ParentJobID`, and
   `Progress`, `CancelByParent` and the other calls that take a parent leave it out.
5. **What a continuation needs is kept.** Until it has finished, the jobs it follows
   [can't be deleted, purged or pruned](#what-is-kept).
6. **When children fail, replay the failed children, not the parent.** A retried parent adds new children to the same
   group, and the old failure still counts, so a second run that goes well would still end as a failure.
7. **Give your clients the registry** (`ClientOpts.Registry`). Without it a job has
   [its kind's list](#a-kinds-own-list) only once a runner has started it.
8. **A group is the children that are left.** Once a delete or retention has removed a child, a later replay is judged
   without it. Replay a group while it is whole.

<br>

## A kind's own list

`Register` reads a worker's `Defaults().OnEnd` once. The list is given to a job by the first of these that knows the worker:

1. the client that inserts it, when it has `ClientOpts.Registry`, a Scheduler's `Client` included;
2. the runner that first starts it, at the cost of one more statement; or
3. the lease sweep or the [expiry pass](scheduler-and-retention.md#maintenance-activities) that ends it.

A [job control](job-controls.md) knows no worker. So a job that was inserted without the registry, and is cancelled before a
runner has started it, has only the list of its insert.

- **It is added beside the list of the insert,** each with at most four entries (`MaxContinuations`). Neither replaces the
  other.
- **It is added once.** A job keeps the list it has over its retries, and over a deploy that changes what the kind
  declares.
- **A chain runs each kind once.** What follows a job has its own kind's list too, so that somebody can be told when the
  undo itself fails. Two kinds that name each other would never end, so an entry is left out, with a warning in the log,
  when a job of its kind already led to this one.
- **Only the lists of kinds are cut short this way.** What an insert or a worker's result names always runs, and a job that a
  worker returns or inserts starts a chain of its own. So a worker can still close a circle itself.
- **A list that can't work stops the program when it starts.** `Register` panics for an entry without `On` or `Kind`, with
  args that can't be stored, or that names the kind itself.

`KindInfo.OnEnd` shows the list of each kind ([Describing kinds](deploys-and-kinds.md#describing-kinds)), and `GetJob`
that of a job, where `FromKind` marks its kind's entries.

<br>

## What a continuation takes over

| Field | Where it comes from |
|---|---|
| `Args` | the entry; nil passes on the args of the job it follows. For a worker that takes none, pass `struct{}{}`. A `[]byte` is taken as JSON that is encoded already, and an empty one is `{}` |
| `Queue`, `Priority`, `ExecutorClass` | the entry, then its kind's `Defaults`, then the job it follows. For a batch that is `BatchSpec.Queue` (or `default`), priority 100 and any executor class |
| `Tags` | the entry, then its kind's `Defaults` |
| Max attempts, timeout | its kind's `Defaults`, then the runtime's |
| [`Limit`](limits-and-admission.md) | the entry, then its kind's `Defaults`, which name no key. Never that of the job it follows |
| [Expiry](expiring-jobs.md) | its kind's `ExpiresIn`, counted from when the continuation is enqueued, and never that of the job it follows |
| Request id, trace context | the job it follows |

The `Defaults` are those of the kind that follows, stored with the list where the registry is known and else read when the
job ends ([Worker defaults](deploys-and-kinds.md#worker-defaults)).

**An entry that can't be stored is refused:** by the insert, with a `*ValidationError` naming `on_end`, or with the worker's
result, which discards the job. That is one

- without `On` or `Kind`;
- with args that don't encode as JSON, or that hold a number PostgreSQL can't store (over 131,072 digits before the point or
  16,383 after it);
- with args in which arrays and objects are nested more than 900 deep, on PostgreSQL too: SQLite reads no more than 1,000
  levels;
- with tags past [their limits](enqueueing.md#tags-metadata-and-who-enqueued-a-job); or
- with a kind, queue or executor class longer than 512 bytes.

**An `InsertHook` can't stop a job from ending.** [It](enqueueing.md#tags-metadata-and-who-enqueued-a-job) sees a
continuation as `InsertSourceContinuation`, spawned by the job it follows. When it panics, or returns metadata that can't be
stored, the continuation is enqueued without what the hook adds, and the runtime logs a warning. A panic costs a follow-up
no more than that either.

<br>

## What a continuation knows

`job.Ended()` returns an `EndedJob`, the end as it was at that moment, and false for a job that follows nothing.

| Field | What it says |
|---|---|
| `JobID`, `Kind`, `Queue` | which job it follows. For children it is their parent, and for a batch the batch's own row, of the kind `flywheel:batch` |
| `State`, `Reason`, `EndedAt` | how that job ended, and when. The reason is `succeeded`, `failed`, `cancelled`, `crashed`, `expired`, for a job that still waited at its [expiry](expiring-jobs.md), or `interrupted`: a shutdown stopped its last attempt, and [no interruption was free](workers-and-concurrency.md#how-often-an-interruption-is-free) any more |
| `Attempt`, `RunID`, `ErrorClass`, `Error` | its last attempt, and the first 512 bytes of the error it recorded. A crash records none. `Attempt` is 0 for a job that never started |
| `AttemptMayRun` | that the worker of its last attempt may still be running: a cancel or the lease sweep ended the job under it, or the job was put back beside it and ended while it waited. For a group, that any worker of it may |
| `Children` | how many children ended in each state, when it follows their end, and nil otherwise |
| `Skipped` | how many follow-ups were never in the group, because a job outside it held their `UniqueKey` |

**Only `Children` says how the children did.** `State`, `Reason` and `Error` are the parent's, which has usually succeeded: it
did its part when it split the work up. A worker that follows both jobs and batches asks `ended.Children != nil` first.

**`StillEnded` is one read of the job.** It returns false once that job is live again, or has ended again since, and for a
group also while a child is live again or after the group has ended again. A job that is gone wasn't retried, so for one it
returns true.

To see what followed a job, use `JobQuery.SourceJobID`, `JobTree`, or `flywheel jobs tree <id>`.

<br>

## Groups

**A group is a parent and its children, and it is open while any of them is unfinished,** the parent included. Only the
children decide whether it succeeded. It is judged in the transaction that ends its last job: a finalize, a cancel,
the sweep's discard, or the end of an expired one. `CancelByParent` over the last pending children therefore enqueues what
follows them.

- **A child whose `UniqueKey` another job holds is not enqueued, and not waited for.** If that happens to every child,
  and the job has no other, the group ends with the parent, as a success.
- **A job added to a group that has ended opens it again,** and so does a child that is retried or replayed. The group
  then ends once more. A continuation that adds a child to the group it follows would therefore start itself again, for
  ever.
- **A paused child is unfinished, and so is a [held](limits-and-admission.md#jobs-that-wait) one,** so the group waits for it, or
  for its expiry if it has one. A cancelled one has ended at the cancel, also while its worker still runs.
- **A parent that is retried by hand** drops its list when no child is unfinished, since that group has been judged. The
  new run returns its own. With a child still running the list stays, and the group is judged when the parent has ended
  again, by the new run's list if it returns one.
- **A group may have any number of children,** and the end of a child costs no more as its group grows.
  `DriverOpts.FollowUpLimit`, 10,000 by default, bounds the follow-ups of one result.
- **`OnChildrenEnd` needs a follow-up with `Parent: true`.** Without one the result is refused with `ErrNoChildren`, and the
  job is discarded.

**In a transaction of your own that ends in [`CompleteTx`](../CONTRACT.md#completing-a-job-inside-your-own-transaction),
use `READ COMMITTED`,** PostgreSQL's default. In a stricter one, two children that end together conflict, and one of them
has to run again.

<br>

## Batches

- **A batch is all or nothing.** With an item missing, it could not say that all of it succeeded, or that nothing failed. So
  when another job holds its `UniqueKey`, or a key of any item, nothing is inserted. The error is an
  `*AlreadyEnqueuedError`, and `BatchResult.ExistingIDs` names the holder for every item. Your transaction stays usable. Two
  items with the same key are a mistake, and are refused with a `*ValidationError`.
- **It takes 1 to 10,000 items** (`MaxBatchItems`), the same `BatchItem`s as
  [`InsertMany`](enqueueing.md#bulk-enqueue-and-the-follow-up-ceiling). Each gets its kind's `Defaults` and its kind's
  own list. For more, insert the rest with `InsertMany` in the same transaction, each with `Parent: &batch.BatchID` in
  its `Opts`. That call leaves out a job whose key is held.
- **Give every entry of `OnEnd` its `Args`,** `struct{}{}` for a worker that takes none. A batch has none to pass on.
- **`OnEnd` may be empty.** The id alone lets you follow the batch, and cancel or pause it as a whole.
- **`Queue` is for what follows,** not for the items: it takes an entry that names no queue and whose kind names none.
- **Items of one priority that are due at once run in no order you can rely on.** Give them priorities if the order matters.

**The batch is a job itself,** of the kind `flywheel:batch` (`BatchKind`), and the items are its children. It is there as
`succeeded` from the start, and nothing ever runs it:

- **`WaitForJob` on its id returns at once.** To wait for the batch, poll `Progress` until `Pending` is zero, or let `OnEnd`
  enqueue what comes next.
- **Lists and counts of jobs have it,** as one succeeded job with the batch's tags and metadata:
  `flywheel jobs ls --kind flywheel:batch` lists your batches. Nothing that measures work has the row: no queue's depth, not
  the finish feed, and not the `Enqueued` of `Stats`.
- **`flywheel jobs ls --parent <id>` lists its items,** a page at a time. `flywheel jobs tree <id>` also shows what follows,
  but no more than 500 jobs, or 2,000 with `--nodes`.
- **It can't be retried,** with `Force` either: `RetryJob` returns `ErrJobTerminal`, and a bulk retry or a `Replay` skips it.
- **It can't be deleted while one of its items is unfinished,** or [a continuation needs it](#what-is-kept).
  [Retention](scheduler-and-retention.md#retention) removes it after its items, so a replay of those is followed too.
- **A continuation reads its `EndedAt` as the time of the insert,** and its `State` as `succeeded`, whatever became of the
  items.

**A batch you gave up on keeps its key.** A second `InsertBatch` with the same `UniqueKey` is refused, and the error names
the cancelled one. To run that after all, replay the cancelled items too, which the defaults leave alone:

<!-- snippet:replay-cancelled -->
```go
res, err := flywheel.ReplayByParent(ctx, db, batchID, flywheel.ReplayOpts{
    States: []flywheel.JobState{flywheel.StateCancelled, flywheel.StateDiscarded}, // discarded alone without it
})
```

<br>

## What is kept

The end of a group reads what follows it off the parent's row, and judges by the children that are there. A continuation
then reads what they made. So a finished job can't be removed while

- it is in a group that has not ended and whose end something follows, as the parent or as a child;
- a job that has not finished follows it, or follows its parent; or
- it is the row of a [batch](#batches) of which an item has not finished, whether something follows the batch or not.

`DeleteJob` and `PurgeJob` refuse such a job with `ErrStillNeeded`, a bulk delete skips it as `still_needed`, and
[retention](scheduler-and-retention.md#retention) passes it over, whatever its age. A child or a continuation left paused
keeps the others for as long as it stays paused. To remove them at once, cancel what is live in the group, then what
follows it, and delete then ([the runbook](../RUNBOOK.md#giving-up-on-a-batch)).

**Retention also keeps the row of a batch while any of its items is there,** finished or not. A deleted item keeps nothing.

**A parent keeps its children only once it has said what follows them,** which it does when it ends. Until then a child
that has finished can go, and the group is judged by those that are left. So keep the retention window longer than your
longest parent runs.

<br>

## Progress and controls

These calls take the id of a parent: a job whose worker returned `FollowUp{Parent: true}`, a batch's
`BatchResult.BatchID`, or a job you named in `InsertOpts.Parent`.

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

**A batch has no timeout.** To give up on what has not started by a certain time, give its items
[an expiry](expiring-jobs.md): each that still waits then ends, and once the running ones have, what follows the batch is
enqueued. To notice one that stands still, measure `BatchProgress.OldestPendingAge`, the time since the longest-waiting
pending child was due. The time since the batch was inserted says less: a healthy one may only be behind a deep backlog.

**Pause, resume, and cancel act on all of a parent's children.** Each works in batches of
`ScopeOpts.BatchSize` children (1,000 by default, at most 5,000), one transaction per batch, and counts what it
left alone by reason. None of them interrupts a running child or changes a finished one:

<!-- snippet:cancel-by-parent -->
```go
res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
// res.Changed cancelled; res.SkippedRunning left in flight; res.SkippedTerminal left as they were.
```

`PauseByParent` moves every waiting child to `paused`, where no runner claims it, and `ResumeByParent` returns the paused
ones to `available`, preserving a deferred child's schedule. `paused` is unfinished work, so rollups count it as pending
and it keeps `RunUntilIdle` polling. To cancel a child that runs, use `CancelJob` on its id
([Cancelling a running job](leases-and-cancellation.md#cancelling-a-running-job)).

To run failed children again, see [Replaying work](replay.md), and to change one job, or to see who changed it and why,
[Job controls](job-controls.md).

<br>

---

**Next: [Periodic jobs](periodic-jobs.md)** · [All documentation](../README.md) · Related: [Replaying work](replay.md), [Job controls](job-controls.md), [Enqueueing](enqueueing.md)
