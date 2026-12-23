# Replaying work

How to run failed work again after an incident: replaying a parent's children, a kind or a time window, what a
replay leaves alone, and when to retry a job rather than enqueue it again.

<br>

## Replaying the failures

**Replaying the failures is the common recovery after an incident, and it is a retry, not a re-enqueue.**
`ReplayByParent` returns the failed children of a parent to `available` in bounded, per-transaction
batches; `Replay` does the same for a whole kind or an incident window, unscoped by lineage. Both report
what they did through the same `ScopeResult` the batch controls use:

```go
res, err := flywheel.ReplayByParent(ctx, db, parentID, flywheel.ReplayOpts{
    RetryOpts: flywheel.RetryOpts{ResetAttempts: true}, // restore the retry budget
    Stagger:   5 * time.Minute,                         // spread arrivals over five minutes
})
// res.Changed replayed; res.SkippedTerminal left as they were; res.SkippedRunning left in flight;
// res.SkippedActiveKey left terminal because their UniqueActiveKey was already held.
```

Each replayed job gets an entry in its history, with the options the replay used and who ran it: see
[Who changed a job, and why](job-controls.md#who-changed-a-job-and-why).

**A replay restores the retry budget as headroom, not by rewinding the counter.** A job discarded at
`attempt == max_attempts` has no budget left, so a plain retry gives it exactly one more attempt before
it discards again. `ResetAttempts` raises `max_attempts` — to `attempt + Budget`, or to
`attempt + max_attempts` when `Budget` is zero — so the job gets a real second life. With `Budget` zero
the grant is the job's current `max_attempts`, which is its original budget only if it never snoozed:
every snooze raised it by one. Set `Budget` to grant an exact number. `attempt` is never lowered: it is
the `job_runs(job_id, attempt)` audit key, so the replay's runs continue the sequence rather than
colliding with the recorded failures. It is the same mechanism a snooze uses to stay free.

<br>

## What a replay leaves alone

**A replay is bounded by construction.** Empty `States` replays discarded jobs only — never succeeded
work; naming `StateSucceeded` additionally requires `Force`. An unscoped `Replay` with neither `Kinds`
nor `FailedSince` is refused with `ErrReplayUnbounded` rather than replaying every discarded job in the
database by accident.

**A replay never touches a job whose attempt still runs.** A `States` that names `running` is refused
before any write with a `*ValidationError` on `states`, whatever `AllowRunning` says. With `States`
naming `cancelled`, a job cancelled while its attempt still runs is left cancelled and counted in
`SkippedRunning`, so the replay never starts a second attempt beside the first.

**A replay never puts two live jobs on one `UniqueActiveKey` at a time.** A replayed job whose key
another job holds live when its batch runs stays terminal, is counted in `SkippedActiveKey`, and the
replay carries on past it. Of the jobs in one batch that share a key, the first in id order goes live; a
job in a later batch is skipped while that job is live, and goes live itself if that job has already
finished. With `States` naming a live state, a targeted job that is already live keeps its key. To run a
skipped job, replay or retry it once the job holding its key has finished. With no `FailedSince` window,
`Changed + SkippedTerminal + SkippedRunning + SkippedActiveKey` accounts for every job in scope that was
finished or running when the replay began, unless another operation changed one of them mid-replay.

```go
// The incident-shaped recovery: one kind, bounded to the outage window, budget of three.
res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
    RetryOpts:   flywheel.RetryOpts{ResetAttempts: true, Budget: 3},
    Kinds:       []string{"fetch_report"},
    FailedSince: outageStart,
})
```

<br>

## Spreading the arrivals

**`Stagger` shapes when the cohort arrives; it is not a rate ceiling.** With `Stagger` set, job *i* of
*n* becomes claimable at `now + Stagger*i/n`, so 30,000 replayed jobs do not all hit a just-recovered
dependency at once. The placement is deterministic, so you can predict when the last job lands, and a
job left terminal for its key keeps its slot empty rather than moving the rest. It does not cap how fast
the cohort is claimed once each job is due — an actual claim-rate ceiling is a separate capability.

<br>

## Retry or re-enqueue

**Retry an existing row; do not re-enqueue it under the same key.** Which mechanism recovers a unit of
work depends on the intent:

| Intent | Mechanism | Key |
|---|---|---|
| Re-run *this job row*, keeping its id, history, and audit trail | `RetryJobWithOptions` / `Replay*` | — |
| Enqueue a *new* job for the same logical unit, at most once | new `Insert` | `UniqueKey` — collides with the job that bears it, terminal or not, until that job is deleted |
| Enqueue a *new* job for a subject that may run again later | new `Insert` | `UniqueActiveKey` — frees on a terminal state |

> A job enqueued with `UniqueKey` cannot be re-enqueued while its row exists: the key collides with the
> original row, terminal or not. That is the guarantee `UniqueKey` exists to provide. To run that unit of
> work again, retry the original job — its id, lineage, and audit trail are preserved. If the unit is
> expected to run again later, `UniqueActiveKey` is the key you want.
>
> Retention frees the key: once `DeleteFinishedJobs` (or the scheduler's retention pass) deletes the
> original job, an `Insert` with its key lands and the work runs again. `DeleteJob` and `PurgeJob` free it
> at once, and `RestoreJob` does not take it back. When "at most once, ever" has to
> outlive retention, keep the key where retention cannot reach it — leave retention off or its window
> longer than the key must hold, or record the key in a table of your own under a unique constraint, in
> the same transaction as the enqueue (`InsertOpts.Exec`).

<br>

---

[All documentation](../README.md) · Related: [Job controls](job-controls.md), [Batches and barriers](batches-and-barriers.md), [Deploys and job kinds](deploys-and-kinds.md)
