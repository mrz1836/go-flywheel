<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Enqueueing

What a job carries from its producer, how to enqueue many jobs at once, and how a caller waits for a job's
outcome. The [enqueue cookbook](../COOKBOOK.md) has the recipes for deduplication and at-most-one-active jobs.

<br>

## Contents

- [Insert options](#insert-options)
- [Tags, metadata, and who enqueued a job](#tags-metadata-and-who-enqueued-a-job)
- [Bulk enqueue and the follow-up ceiling](#bulk-enqueue-and-the-follow-up-ceiling)
- [Fair shares of a queue](#fair-shares-of-a-queue)
- [Waiting on a job](#waiting-on-a-job)

<br>

## Insert options

`Insert` takes typed args and reads the job's kind from their `Kind() string` method. `Enqueue` takes the kind
and pre-marshaled JSON, for a producer that does not import the worker's types. Both return the job's id and
take an `InsertOpts`:

| Field | What it sets | When left zero |
|---|---|---|
| `Queue` | the queue the job lands on | `default` |
| `Priority` | the claim order; the lowest number is claimed first | 100 |
| `MaxAttempts` | how many attempts the job gets | 25 |
| `Timeout` | how long one attempt may run ([order of precedence](workers-and-concurrency.md#what-an-error-does-to-a-job)) | the worker's `Timeouter`, then the runner's `DefaultTimeout` |
| `ScheduleAt` | when the job becomes claimable | at once |
| `ExpiresAt` or `ExpiresIn` | how late the job may start. One that still waits then is dropped ([jobs that expire](expiring-jobs.md)) | its kind's `ExpiresIn`, else it never expires |
| `Limit` | whose budget the job counts against, such as its customer's: how many run at once, and how fast they start ([limits](limits-and-admission.md)) | its kind's limit, with no key, else none |
| `UniqueKey`, `UniqueActiveKey` | deduplication ([cookbook](../COOKBOOK.md)) | none |
| `Parent` | the job this one is a child of ([progress and controls](what-runs-next.md#progress-and-controls)) | none |
| `OnEnd` | the jobs to enqueue when this one succeeds, when it fails, or either way ([what runs next](what-runs-next.md)) | those its kind declares, which it also has beside yours |
| `ExecutorClass` | which pool may claim it ([executors](executors-and-middleware.md#running-one-registry-across-two-executors)) | any pool |
| `Exec` | your transaction or pool to write through ([database layers](../DATABASE.md#enqueueing-in-your-transaction)) | the Client's database |
| `RequestID` | the request id stored on the job | the context's |
| `Tags`, `Metadata` | labels and context stored with the job, below | none |

On a Client built with `ClientOpts.Registry`, a zero `Queue`, `Priority`, `MaxAttempts`, `Timeout`, `ExpiresIn`,
`ExecutorClass` or `Tags`, and an empty `Name` in `Limit`, takes the kind's own defaults first: see
[Worker defaults](deploys-and-kinds.md#worker-defaults).

To check in a test that your code enqueues the job you expect, with these options, use
[`flywheeltest.RequireEnqueued`](testing.md#check-what-was-enqueued).

<br>

## Tags, metadata, and who enqueued a job

**A job carries tags and metadata from the producer that enqueued it.** Set them on `InsertOpts`, or on
a `FollowUp` a worker returns:

<!-- snippet:insert-tags -->
```go
id, err := flywheel.Insert(ctx, client, Invoice{ID: invoiceID}, flywheel.InsertOpts{
    Tags:     []string{"billing", "eu"},
    Metadata: map[string]any{"tenant": tenantID},
})
```

- **Tags** are stored in order with duplicates dropped: at most `MaxTags` (16), each 1 to `MaxTagBytes`
  (64) bytes of valid UTF-8 with no control characters.
- **Metadata** is one JSON object: the request id the job was enqueued under (`InsertOpts.RequestID`, else
  the context's), then your keys, then an insert hook's, which win. Neither yours nor the hook's can
  replace `request_id`. The merged object is at most `MaxMetadataBytes` (8 KiB).
- **A refusal writes nothing.** A bad tag or an oversized metadata object fails the insert with a
  `*ValidationError` naming `tags` or `metadata`. `InsertMany` checks every item before its first chunk
  and names the item; a follow-up's refusal discards the job that returned it, with the reason on
  its run. If only the insert hook's metadata is at fault, the finalize fails instead and the lease sweep
  recovers the job. A continuation is never refused for its hook: it is enqueued without what the hook added.
- **A hook that panics costs no finished work.** A follow-up or a continuation it panics on is enqueued without what it adds,
  and the runtime logs a warning. On any other insert, a periodic fire included, nothing recovers the panic.

**One hook stamps every insert.** Passing the same metadata at every call site misses the jobs no call
site creates: follow-ups, periodic fires, continuations. An `InsertHook` on the Client covers them:

<!-- snippet:insert-hook -->
```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
    InsertHook: func(ctx context.Context, in flywheel.InsertInfo) map[string]any {
        return map[string]any{"enqueued_by": callerFrom(ctx), "via": string(in.Source)}
    },
})
// Hand the same Client to RunnerConfig.Client and SchedulerConfig.Client.
```

It is called once per row, before the row is built, with an `InsertInfo`: the kind, the queue the job
lands on, the `InsertSource`, and, where they apply, the job that spawned the insert, the parent, and the
periodic schedule.

| Insert | `InsertSource` |
|---|---|
| `Insert`, `Enqueue`, `InsertMany`, `InsertManyTyped` through the Client | `client` |
| `InsertBatch` | `client`, once for the batch itself, whose kind is `flywheel:batch`, and then for each item, whose parent is the batch |
| A Scheduler's periodic fire, through `SchedulerConfig.Client`, and a `TriggerPeriodic` through its Client | `periodic` |
| A worker's `Result.FollowUps`, with `RunnerConfig.Client` | `follow_up`, spawned by the finishing job |
| A [continuation](what-runs-next.md) of a job that a finalize ends, with `RunnerConfig.Client`, or that the lease sweep or its [expiry](expiring-jobs.md) ends, with `SchedulerConfig.Client`, or of an expired job that an insert through a Client ends, to take its `UniqueActiveKey` | `continuation`, spawned by the job it follows, which for a group is the parent |
| A continuation of a job a control ends (`CancelJob`, `CancelByParent`, `BulkJobs`), even from inside a worker | no hook: a control holds no Client |

The Runner and the Scheduler carry the Client on the context they pass to `Driver.Finalize` and
`Driver.Sweep`, never on a worker's, so a `Driver` that wraps a built-in one must pass that context
through.

**The worker reads it back.** `job.Metadata` is the object as the claim returned it, and
`job.MetadataValue(key)` decodes one key, so a key stamped at insert, by the caller or the hook, reaches the
worker:

```go
func (w InvoiceWorker) Work(ctx context.Context, job *flywheel.Job[Invoice]) (flywheel.Result, error) {
    tenant, _ := job.MetadataValue("tenant") // "t1", as encoding/json decodes it
    // ...
}
```

It is read-only: it shares the claimed bytes, and nothing a worker writes to it is stored. `MetadataValue`
decodes on every call, so a worker that reads several keys unmarshals `job.Metadata` once instead.

**Four keys are the runtime's:**

- **`request_id`** (`MetadataKeyRequestID`) is the request id, which no caller or hook can set.
- **`traceparent` and `tracestate`** (`MetadataKeyTraceParent`, `MetadataKeyTraceState`) are the W3C trace context: a host
  sets them, usually through a hook, and the runtime copies them forward.
- **`flywheel_ended`** holds what a continuation follows, which its worker reads with `job.Ended()`. An insert drops the key
  from your metadata and your hook's, so a follow-up that copies `job.Metadata` is not taken for a continuation.

A worker's follow-ups inherit the request id and the trace context of the finishing job, and a continuation those of the
job it follows, unless the follow-up's own metadata or the hook sets either trace key. A periodic fire inherits nothing,
and a retry keeps the metadata its job was inserted with. An inherited value is at most 512 bytes; a longer one is not
inherited. An inherited pair counts toward the 8 KiB limit but never fails a finalize: a job it would push over the limit
is inserted without it.

**Keep the hook small and quick.** It may run inside the transaction of a finalize, or of a batch of jobs that
a scheduler ends, so it must not block. It cannot refuse an insert, but its keys count toward the 8 KiB limit: a result that
pushes the metadata past it, or that JSON cannot encode, fails the insert, and for a follow-up the finalize
that inserts it. `GetJob` reads a job back in full, its metadata included. The
[cookbook](../COOKBOOK.md#7-record-who-enqueued-a-job--an-insert-hook-tags-and-metadata) has the full
recipe.

<br>

## Bulk enqueue and the follow-up ceiling

Enqueuing many jobs with `Insert` or `Enqueue` is one statement per job, so a fan-out of 100,000 is 100,000
statements. `InsertMany` writes them in bounded chunks instead, one multi-row `INSERT` per chunk.

<!-- snippet:insert-many -->
```go
items := make([]flywheel.BatchItem, len(subjects))
for i, subject := range subjects {
    args, err := json.Marshal(reportArgs{Subject: subject})
    if err != nil {
        return err
    }
    items[i] = flywheel.BatchItem{
        Kind: "report",
        Args: args,
        Opts: flywheel.InsertOpts{Queue: "reports", UniqueKey: subject}, // per-row options
    }
}

res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{})
// res.Inserted + res.Skipped == len(items).
// res.IDs is aligned with the input: empty at a row a unique-key collision skipped.
// res.ExistingIDs is aligned too: at a skipped row, the id of the job holding its key.
```

Everything `Enqueue` guarantees for one row holds per row here: the same defaults, the same unique keys, the
same tags and metadata rules, the same `InsertHook`. A collision skips its row and never fails the batch.
`res.Skipped` counts the collisions and `res.ExistingIDs` names the job holding each skipped row's key (an
earlier job, or a sibling in the batch), at the cost of a read or two per chunk that skipped a row.
`BatchOpts.SkipDuplicates` drops collisions without reporting them: `Skipped` stays zero, `ExistingIDs` stays
empty, and nothing is read to name a holder. `InsertManyTyped[A]` is the generic form: it reads each job's kind from the
args value, as `Insert` does, and applies one `InsertOpts` to every row.

**The jobs of one call run in no order to rely on.** They have the same priority and due time, unless you set them. On
PostgreSQL those with a unique key are inserted, and mostly run, in the order of their keys, after those without one, so that
[calls that share keys don't deadlock](../DATABASE.md#what-the-insert-runs), but for a few cases. Set `Priority` where the order matters.

**A batch can join your transaction.** Set `BatchOpts.Exec` to it and every chunk writes on it, so the rows
land with your own writes or not at all. The batch opens no transaction of its own, and an item that sets
`InsertOpts.Exec` is refused. [Enqueueing in your transaction](../DATABASE.md#enqueueing-in-your-transaction) shows both
ways to have one:

<!-- snippet:insert-many-tx -->
```go
// tx is your transaction, from db.(flywheel.Beginner).Begin(ctx), or one of your own that is wrapped.
res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: tx})
```

Leave `Exec` unset, or hand it a pool (`pgxexec.Wrap(pool)`, `flywheel.WrapSQL(db)`), and each chunk commits
in a transaction of its own, so a mid-batch failure leaves the earlier chunks committed and the returned
error names the failing chunk. Each chunk is one `INSERT … ON CONFLICT DO NOTHING RETURNING id`, whose
returned ids are the rows that landed. [`DATABASE.md`](../DATABASE.md) has what each option opens.

`ChunkSize` defaults to a value chosen so a chunk stays well inside the driver's bind-parameter ceiling;
a request above the dialect maximum is clamped down, not rejected.

| Dialect | Bind-parameter ceiling | Rows per statement | Default `ChunkSize` |
|---|---|---|---|
| PostgreSQL | 65,535 | 2,730 | **1,000** |
| SQLite | 32,766 | 1,365 | **500** |

**When the jobs belong together, use [`InsertBatch`](what-runs-next.md#start-a-batch-from-anywhere).** It takes the same
items, and gives you one id to follow, cancel and replay them by, and a job that runs once they have all ended.

| | `InsertMany` | `InsertBatch` |
|---|---|---|
| A key that another job holds | skips that row | refuses the whole batch |
| On a pool | one transaction per chunk | one transaction for everything |
| In your transaction, when it fails | roll your transaction back | your transaction stays usable |
| How many | any number | 1 to 10,000 |
| The jobs | have nothing to do with each other | are the children of `res.BatchID` |
| What follows them | nothing | `OnEnd`, when the last one has ended |

**The follow-up fan-out is bounded the same way.** A worker's `Result.FollowUps` is enqueued inside the
finalize transaction, which holds the job's row lock, so its size is capped. The follow-ups are inserted in
chunks of `DriverOpts.FollowUpChunkSize` (500 by default), and at most `DriverOpts.FollowUpLimit` (10,000 by
default) are allowed. A larger fan-out enqueues nothing and discards the job with `ErrFollowUpLimit`;
`CompleteTx` returns that error to the worker instead. A `FollowUpChunkSize` over what one insert can bind (2,978
jobs on PostgreSQL, 1,560 on SQLite, and fewer when one of them has a `Limit`) reads as that maximum.

**For more children than that,** have the worker return some and insert the rest itself, with `InsertMany` before it returns,
each with `Parent: &job.ID` in its `Opts`. They are its children too, so what `OnChildrenEnd` names waits for them all.
Give them unique keys, or a worker that is retried inserts them twice.

<br>

## Fair shares of a queue

**Runners claim the lowest priority number first, and among equals the job that was due first.** So a large batch that was
enqueued first is claimed in full before a small one, enqueued a minute later, gets a single claim. When the two belong to
different customers, the first customer makes the second wait.

**Between customers, use a [limit](limits-and-admission.md).** Each then has at most so many jobs at once, the others find free
slots, and no producer has to know of the rest. That is right in nearly every case.

**Between batches that must each use every free slot,** band their priorities instead. Give each batch's *n*-th job the same
priority, and the claim takes one job from each in turn:

<!-- snippet:banding -->
```go
const priorityBase = 100 // the runtime's default priority; zero would mean "unset"
for _, children := range [][]flywheel.BatchItem{parentA, parentB} {
    for i := range children {
        children[i].Opts.Priority = priorityBase + i
    }
}
```

A band costs nothing at the claim, but only batches whose producers agree on it are mixed
([measured](../BENCHMARKS.md#parent-fairness-the-claim-cost-that-chose-the-mechanism)).

**Bands use up priority numbers.** A large batch reaches far past its base: child 5,000 at base 100 has priority
5,100 and is claimed after every job at a lower number, unbanded ones included. Cap the offset with a window
(`priorityBase + i%window`) so that a batch stays within a range you reserve, and give work that must run first
a priority below that range, and work that may wait one above it.

<br>

## Waiting on a job

**An enqueue returns at once; `WaitForJob` blocks until the job finishes.** Use it where a caller needs the
outcome: an operator command that reports success only once the job ran, a deploy script waiting on a
backfill, or a request that joins a rebuild already in flight:

<!-- snippet:wait-for-job -->
```go
id, err := flywheel.Insert(ctx, client, RebuildCache{RepoID: repoID}, flywheel.InsertOpts{
    UniqueActiveKey: "rebuild:" + repoID,
})
var dup *flywheel.AlreadyEnqueuedError
if errors.As(err, &dup) && dup.ExistingID != "" {
    id, err = dup.ExistingID, nil // a rebuild is already in flight: join it
}
if err != nil {
    return err
}

ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
defer cancel()
job, err := flywheel.WaitForJob(ctx, db, id) // blocks until it has finished; job.State says how
if err != nil {
    return err // e.g. `flywheel: wait for job "…": still running: context deadline exceeded`
}
run, _, err := flywheel.LatestRun(ctx, db, id) // the final attempt: Outcome, Error, Output
```

- **It polls, cheaply.** The first read is immediate; later reads back off from 500 ms to a 5 s ceiling,
  each one primary-key read. `WaitForJobWithOptions` takes a `WaitOpts` to change the cadence.
- **`WaitOpts.States` ends the wait early** on a live state, such as `StateRunning` to return once a runner has
  claimed the job. A terminal state always ends it.
- **`ctx` is the only bound.** When it ends first, the call returns the last view it read and an error
  wrapping `ctx.Err()` that names the state the job was still in. Without a deadline, a paused job is
  waited on forever, and so is an [expired](expiring-jobs.md) one where no scheduler runs to end it.
- **A job that is gone returns `ErrJobNotFound` at once**, rather than being polled until the deadline.
  A job enqueued on your transaction (`InsertOpts.Exec`) is invisible until it commits, so wait after the
  commit. Wait on the primary, not a replica: a lagging replica reads a job enqueued or named a
  moment ago as missing.
- **`LatestRun`** reads a job's newest attempt. Once the job has succeeded, that is the attempt that did, with
  the worker's `Result.Output`.

Callers that enqueue-or-join the same `UniqueActiveKey` while a job holds it resolve to that job and see
its outcome, so the work runs once for all of them. The [cookbook](../COOKBOOK.md) has the full recipe,
including the rare collision whose holder finished before it could be named.

<br>

---

**Next: [Jobs that expire](expiring-jobs.md)** · [All documentation](../README.md) · Related: [Deploys and job kinds](deploys-and-kinds.md), [What runs next](what-runs-next.md), [Finding jobs](finding-jobs.md)
