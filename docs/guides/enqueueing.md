# Enqueueing

What a job carries from its producer, how to enqueue many jobs at once, and how a caller waits for a job's
outcome. The [enqueue cookbook](../COOKBOOK.md) has the recipes for deduplication and at-most-one-active jobs.

<br>

## Contents

- [Tags, metadata, and who enqueued a job](#tags-metadata-and-who-enqueued-a-job)
- [Bulk enqueue and the follow-up ceiling](#bulk-enqueue-and-the-follow-up-ceiling)
- [Waiting on a job](#waiting-on-a-job)

<br>

## Tags, metadata, and who enqueued a job

**A job carries tags and metadata from the producer that enqueued it.** Set them on `InsertOpts`, or on
a `FollowUp` a worker returns:

```go
_, err := flywheel.Insert(ctx, client, Invoice{ID: id}, flywheel.InsertOpts{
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
  recovers the job.

**One hook stamps every insert.** Passing the same metadata at every call site misses the jobs no call
site creates: follow-ups, periodic fires, barrier continuations. An `InsertHook` on the Client covers them:

```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{
    InsertHook: func(ctx context.Context, in flywheel.InsertInfo) map[string]any {
        return map[string]any{"enqueued_by": callerFrom(ctx), "via": string(in.Source)}
    },
})
// Hand the same Client to RunnerConfig.Client and SchedulerConfig.Client.
```

It is called once per row, before the row is built, with an `InsertInfo`: the kind, the queue the job
lands on, the `InsertSource`, the job that spawned the insert, the parent, and the periodic schedule.

| Insert | `InsertSource` |
|---|---|
| `Insert`, `Enqueue`, `InsertMany`, `InsertManyTyped` through the Client | `client` |
| A Scheduler's periodic fire, with `SchedulerConfig.Client` | `periodic` |
| A worker's `Result.FollowUps`, with `RunnerConfig.Client` | `follow_up`, spawned by the finishing job |
| A barrier continuation a finalize fires, with `RunnerConfig.Client` | `barrier`, spawned by the finishing child |
| A barrier continuation the lease sweep fires, with `SchedulerConfig.Client` | `barrier`, spawned by the last child it discarded |
| A continuation `CancelJob` or `CancelByParent` fires, even from inside a worker | no hook: a control holds no Client |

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

**Three keys are the runtime's.** `request_id` (`MetadataKeyRequestID`) is the request id, which no caller
or hook can set. `traceparent` and `tracestate` (`MetadataKeyTraceParent`, `MetadataKeyTraceState`) are the
W3C trace context: a host sets them, usually through a hook, and the runtime copies them forward. A
worker's follow-ups and the barrier continuation its children fire inherit the finishing job's pair, as
they inherit its request id, unless the follow-up's own metadata or the Runner's hook sets either key. A
periodic fire, a continuation the lease sweep or a control fires, and a retry inherit nothing. An inherited
pair counts toward the 8 KiB limit but never fails a finalize: a follow-up it would push over the limit is
inserted without it.

**Keep the hook small and quick.** It may run inside the transaction of a finalize or a sweep batch, so
it must not block. It cannot refuse an insert, but its keys count toward the 8 KiB limit: a result that
pushes the metadata past it, or that JSON cannot encode, fails the insert, and inside a finalize or a
sweep batch it fails that transaction. `GetJob` reads a job back in full, its metadata included. The
[cookbook](../COOKBOOK.md#7-record-who-enqueued-a-job--an-insert-hook-tags-and-metadata) has the full
recipe.

<br>

## Bulk enqueue and the follow-up ceiling

Enqueuing one job is one `Insert`/`Enqueue` call and one row. Enqueuing many that way is one round trip
per job — a 100k fan-out is 100k statements. `InsertMany` writes them in bounded, dialect-aware chunks
instead: one multi-row `INSERT` per chunk, so the round trips drop by the chunk factor.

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
// res.IDs stays aligned to the input — empty at any row a unique-key collision skipped.
// res.ExistingIDs is aligned too: at a skipped row, the id of the job holding its key.
```

Everything `Enqueue` guarantees for one row holds per row here: the same defaults, the same
`unique_key`/`unique_active_key` idempotency, the same `ErrAlreadyEnqueued` meaning — a collision is a
per-row skip, never a failed batch. `res.Skipped` counts the collisions and `res.ExistingIDs` names the
job holding each skipped row's key (an earlier job, or a sibling earlier in the batch), at the cost of
one read per chunk that skipped a row. Set `BatchOpts.SkipDuplicates` to drop collisions silently
instead, which skips that read. `InsertManyTyped[A]` is the generic form: it reads each job's kind from
the args value, exactly as `Insert` does.

**The outbox guarantee carries over.** Hand the batch your transaction and every chunk writes on it —
the batch opens none of its own, so the rows land with your domain writes or not at all:

```go
res, err := flywheel.InsertMany(ctx, client, items, flywheel.BatchOpts{Exec: pgxexec.Wrap(tx)}) // or flywheel.WrapSQL(tx)
```

Leave both unset, or hand it a pool (`pgxexec.Wrap(pool)`, `flywheel.WrapSQL(db)`), and each chunk commits
in a transaction of its own, so a mid-batch failure leaves the earlier chunks committed and the returned
error names the failing chunk. Each chunk is one `INSERT … ON CONFLICT DO NOTHING RETURNING id`, whose
returned ids are the rows that landed. [`DATABASE.md`](../DATABASE.md) has what each option opens.

`ChunkSize` defaults to a value chosen so a chunk stays well inside the driver's bind-parameter ceiling;
a request above the dialect maximum is clamped down, not rejected.

| Dialect | Bind-parameter ceiling | Rows per statement | Default `ChunkSize` |
|---|---|---|---|
| PostgreSQL | 65,535 | 2,730 | **1,000** |
| SQLite | 32,766 | 1,365 | **500** |

**The follow-up fan-out is bounded the same way.** A worker's `Result.FollowUps` is enqueued inside the
finalize transaction, so an unbounded fan-out is an unbounded, lock-holding transaction. The children
are inserted in chunks, and the total is capped: a fan-out past the limit enqueues nothing and
discards the job with `ErrFollowUpLimit` rather than silently truncating (`CompleteTx` returns it to the
worker as an ordinary error instead). The bounds are `DriverOpts.FollowUpChunkSize`
(default 500) and `DriverOpts.FollowUpLimit` (default 10,000) — a fan-out that large is a signal to
spawn a coordinator job rather than return N children from one attempt.

<br>

## Waiting on a job

**Enqueue returns at once; `WaitForJob` is how a caller that needs the outcome gets it.** An operator
command that should not report success until the job ran, a deploy script waiting on a backfill, a
request that joins a rebuild already in flight — each enqueues (or joins), then waits:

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
job, err := flywheel.WaitForJob(ctx, db, id) // blocks until succeeded, cancelled, or discarded
if err != nil {
    return err // e.g. `flywheel: wait for job "…": still running: context deadline exceeded`
}
run, _, err := flywheel.LatestRun(ctx, db, id) // the final attempt: Outcome, Error, Output
```

- **It polls, cheaply.** The first read is immediate; later reads back off from 500 ms to a 5 s ceiling,
  each one primary-key read. `WaitForJobWithOptions` takes a `WaitOpts` to change the cadence.
- **`WaitOpts.States` ends the wait early** on a live state — `StateRunning`, to return once a runner has
  claimed the job. A terminal state always ends it.
- **`ctx` is the only bound.** When it ends first, the call returns the last view it read and an error
  wrapping `ctx.Err()` that names the state the job was still in. Without a deadline, a paused job is
  waited on forever.
- **A job that is gone returns `ErrJobNotFound` at once**, rather than being polled until the deadline.
  A job enqueued on your transaction (`InsertOpts.Exec`) is invisible until it commits, so wait after the
  commit — and wait on the primary, not a replica: a lagging replica reads a job enqueued or named a
  moment ago as missing.
- **`LatestRun`** reads a job's newest attempt — once the job succeeded, the attempt that did, with the
  worker's `Result.Output`.

Callers that enqueue-or-join the same `UniqueActiveKey` while a job holds it resolve to that job and see
its outcome, so the work runs once for all of them. The [cookbook](../COOKBOOK.md) has the full recipe,
including the rare collision whose holder finished before it could be named.

<br>

---

[All documentation](../README.md) · Related: [Deploys and job kinds](deploys-and-kinds.md), [Batches and barriers](batches-and-barriers.md), [Finding jobs](finding-jobs.md)
