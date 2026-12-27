<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Replaying work

How to run failed work again after an incident: replaying a parent's children, a kind or a time window, what a
replay leaves alone, and when to retry a job rather than enqueue it again.

<br>

## Contents

- [Replaying the failures](#replaying-the-failures)
- [What a replay leaves alone](#what-a-replay-leaves-alone)
- [Spreading the arrivals](#spreading-the-arrivals)
- [Retry or re-enqueue](#retry-or-re-enqueue)

<br>

## Replaying the failures

**A replay retries failed jobs; it does not enqueue new ones.** `ReplayByParent` returns the failed children
of a parent to `available`; `Replay` does the same for a whole kind or an incident window, whatever the parent.
Both work in batches of `BatchSize` jobs (1,000 by default, at most 5,000), one transaction per batch, and
return the `ScopeResult` the batch controls use:

<!-- snippet:replay-by-parent -->
```go
res, err := flywheel.ReplayByParent(ctx, db, parentID, flywheel.ReplayOpts{
    RetryOpts: flywheel.RetryOpts{ResetAttempts: true}, // restore the retry budget
    Stagger:   5 * time.Minute,                         // spread arrivals over five minutes
})
// res.Changed replayed; res.SkippedTerminal left as they were; res.SkippedRunning left in flight;
// res.SkippedActiveKey left terminal because their UniqueActiveKey was already held.
```

Each replayed job gets an entry in its history, with the options the replay used and who ran it: see
[Who changed a job, and why](job-controls.md#who-changed-a-job-and-why). To preview the cohort first, or to
select it with any other filter, use a [bulk retry](job-controls.md#bulk-controls-by-filter) instead.

**A replay restores the retry budget as headroom, not by rewinding the counter.** A job discarded at
`attempt == max_attempts` has no budget left, so a plain retry gives it exactly one more attempt before it is
discarded again. `ResetAttempts` raises `max_attempts`: to `attempt + Budget`, or to `attempt + max_attempts`
when `Budget` is zero. With `Budget` zero the grant is the job's current `max_attempts`, which is its original
budget only if it never snoozed: every snooze raised it by one. Set `Budget` to grant an exact number. `attempt`
is never lowered: it is the `job_runs(job_id, attempt)` audit key, so the replay's runs continue the sequence
rather than colliding with the recorded failures.

**Replaying a group's children ends the group again.** When the last of them has ended, [what follows
them](what-runs-next.md) is enqueued once more, and it sees how all the children stand then. A replay in several batches
can end the group once per batch, when one batch has finished before the next one starts. To have one end, raise
`BatchSize` until one batch holds them all, or [pause the queue](nodes-and-queues.md#nodes-and-queue-pause) first.

<br>

## What a replay leaves alone

**A replay must be bounded.** Empty `States` replays discarded jobs only. Naming `StateSucceeded` requires
`Force`, and is refused with `ErrJobTerminal` without it. A `Replay` with neither `Kinds` nor `FailedSince` is
refused with `ErrReplayUnbounded`, so no call replays every discarded job in the database by accident. The row of a
[batch](what-runs-next.md#start-a-batch-from-anywhere) has succeeded too, but there is nothing in it to run: a replay leaves
it, counted in `SkippedTerminal`. Replay its items, with `ReplayByParent`.

**A replay never touches a job whose attempt still runs.** A `States` that names `running` is refused before any
write with a `*ValidationError` on `states`, whatever `AllowRunning` says. So is a set `IfState`, on `if_state`:
a replay chooses its jobs with `States`. With `States` naming `cancelled`, a job cancelled while its attempt
still runs is left cancelled and counted in `SkippedRunning`, so the replay never starts a second attempt beside
the first.

**A replay never puts two live jobs on one `UniqueActiveKey` at a time.** A replayed job whose key
another job holds live when its batch runs stays terminal, is counted in `SkippedActiveKey`, and the
replay carries on past it. Of the jobs in one batch that share a key, the first in id order goes live; a
job in a later batch is skipped while that job is live, and goes live itself if that job has already
finished. With `States` naming a live state, a targeted job that is already live keeps its key. To run a
skipped job, replay or retry it once the job holding its key has finished. With no `FailedSince` window,
`Changed + SkippedTerminal + SkippedRunning + SkippedActiveKey` accounts for every job in scope that was
finished or running when the replay began, unless another operation changed one of them mid-replay.

<!-- snippet:replay-window -->
```go
// One kind, bounded to the outage window, with three attempts each.
res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
    RetryOpts:   flywheel.RetryOpts{ResetAttempts: true, Budget: 3},
    Kinds:       []string{"fetch_report"},
    FailedSince: outageStart,
})
```

<br>

## Spreading the arrivals

**`Stagger` spreads out when the replayed jobs become due.** With `Stagger` set, job *i* of
*n* becomes claimable at `now + Stagger*i/n`, so 30,000 replayed jobs do not all hit a just-recovered
dependency at once. The placement is deterministic, so you can predict when the last job lands, and a
job left terminal for its key keeps its slot empty rather than moving the rest. `Stagger` does not cap how fast
the jobs are claimed once they are due: for that, give the runner a limiter (see
[Limits and admission](limits-and-admission.md)).

<br>

## Retry or re-enqueue

**To run failed work again, retry its job.** Which call to use depends on the intent:

| Intent | Mechanism | Key |
|---|---|---|
| Re-run *this job*, keeping its id, history, and audit trail | `RetryJobWithOptions` / `Replay*` | — |
| Enqueue a *new* job for the same logical unit, at most once | new `Insert` | `UniqueKey`: collides with the job that carries it, terminal or not, until that job is deleted |
| Enqueue a *new* job for a subject that may run again later | new `Insert` | `UniqueActiveKey`: frees on a terminal state |

> A job enqueued with `UniqueKey` cannot be re-enqueued while its row exists: the key collides with the original
> row, terminal or not. To run that unit of work again, retry the original job — its id, lineage, and audit
> trail are preserved. If the unit is expected to run again later, `UniqueActiveKey` is the key you want.
> Retention frees the key: once `DeleteFinishedJobs` (or the scheduler's retention pass) deletes the original
> job, an `Insert` with its key lands and the work runs again. `DeleteJob`, a bulk delete and `PurgeJob` free it
> at once, and `RestoreJob` does not take it back. When "at most once, ever" has to outlive retention, keep the
> key where retention cannot reach it: leave retention off or its window longer than the key must hold, or
> record the key in a table of your own under a unique constraint, in the same transaction as the enqueue
> (`InsertOpts.Exec`).

<br>

---

**Next: [Limits and admission](limits-and-admission.md)** · [All documentation](../README.md) · Related: [Job controls](job-controls.md), [What runs next](what-runs-next.md), [Deploys and job kinds](deploys-and-kinds.md)
