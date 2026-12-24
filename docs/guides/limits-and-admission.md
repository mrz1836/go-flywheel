<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Limits and admission

How to keep a runner from claiming work a downstream dependency cannot take yet, and how to change a limit
while the fleet runs.

<br>

## Contents

- [Admission control](#admission-control)
- [Changing limits at runtime](#changing-limits-at-runtime)

<br>

## Admission control

**A `Limiter` is consulted before every claim, so work that cannot run yet is never claimed.** Without
one, the only backpressure is *claim-then-snooze*: a worker is dispatched, discovers the downstream is
at budget, and returns `Result{Snooze}`. A snooze spends no retry attempt, but it does spend a poll, a
claim, a `job_runs` audit row, and a finalize — so under sustained backpressure the queue's dominant
work becomes jobs re-scheduling themselves and `job_runs` grows at the snooze rate. A pre-claim gate
removes all of that: in a drain of 2,000 jobs at 50 a second, it wrote one `job_runs` row a job, and the same
workload under claim-then-snooze wrote 221 ([BENCHMARKS](../BENCHMARKS.md)).

**The gate is keyed on an arbitrary resource string, not on the queue or executor class.** The thing
that needs protecting is a *downstream dependency* — a provider, an API tenant, an external account —
and its budget has nothing to do with which pool runs the job. `Resource` names it:

<!-- snippet:token-bucket -->
```go
limiter := flywheel.NewTokenBucket(flywheel.TokenBucketConfig{
    Rate: 50, Interval: time.Second, // 50 operations/second to this downstream
    Burst:         50, // bucket capacity; defaults to Rate
    MaxConcurrent: 5,  // optional: at most 5 in flight at once
})

runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
    DB: db, Driver: driver, Registry: reg,
    Queues:   []string{"provider-x"},
    Limiter:  limiter,
    Resource: "provider:x", // required when Limiter is set
})
```

**A `Runner` is the unit of resource scoping.** The gate runs *before* the claim, so the resource must be knowable
without inspecting a job — which makes it a property of the runner, not the work. A host protecting several
downstreams runs one runner per downstream, each over its own queue, rather than one runner sorting jobs by
destination after claiming them (`NodeConfig.Runners` is a slice, so N gated runners live in one process). So
limiting per destination takes a queue per destination, and the claim is fastest that way too. A runner's claim over
one queue walks the claim index in order and stops at its batch, while a claim over several queues scans and sorts
every ready job they hold: 0.2 to 1 ms against about half a second at a million ready jobs, whether the runner names
2 queues or 50. So on PostgreSQL a queue is best served by its own runner, which is how `flywheel serve` runs there
([`runtime.runner_per_queue`](../../cmd/flywheel/README.md#runners-and-queues))
([BENCHMARKS](../BENCHMARKS.md#claims-across-many-queues-and-behind-a-future-dated-backlog)).

**Work that spawns work runs ungated, or on a distinct resource.** A coordinator whose only job is to
dispatch children must not consume the capacity those children need: put it on an ungated runner, or
one whose resource differs from the resource its children consume. Because resource is a runner
property, a coordinator on its own runner already has a different resource by construction — the
deadlock is only reachable by placing coordinators and their children on one gated runner sharing a
resource, and a runner in that shape logs a starvation warning after `LimiterStarvationInterval` (30 seconds by default).

**Pick the limiter by process count.** `NewTokenBucket` is in-process and correct for one process — a
deployment running N processes against one downstream gets N times the budget. `NewDBLimiter` shares
one budget across every process on the database; it is a round trip per claim, so it suits budgets in
the tens-to-hundreds per second. Its concurrency reservations carry a `HoldTTL` so a crashed holder's
capacity self-heals — set it **above the longest expected job**, since a TTL shorter than the work
reclaims capacity from a healthy holder and over-admits.

<!-- snippet:db-limiter -->
```go
limiter, err := flywheel.NewDBLimiter(db, flywheel.DBLimiterConfig{
    MaxConcurrent: 10,
    HoldTTL:       5 * time.Minute, // longer than any job this resource runs
})
if err != nil {
    return err
}
// Optional: reclaim expired holds proactively. Acquire also reclaims inline, so
// correctness never depends on the sweeper running.
go limiter.RunSweeper(ctx)
```

A configuration that could never admit work, such as a `Rate` with no `Interval`, makes `NewTokenBucket` panic
and `NewDBLimiter` return an error, as does a `MaxConcurrent` with no `HoldTTL` on a `DBLimiter`. To gate on
something else, implement `Limiter`: `Acquire` and `Release`.

**A limiter outage is not a work outage.** When the limiter returns an error the runner claims anyway
and logs, by default. A host guarding a hard external quota sets `LimiterFailClosed` to defer instead.

<br>

## Changing limits at runtime

Two limits can change while the fleet runs, with no deploy: a shared limiter's budget, and how many jobs
a queue's runners run at once. Lowering one is the first lever in an incident, when a vendor throttles or a
downstream drowns, and neither interrupts work already running.

**A shared limiter's budget.** `SetLimiterBudget` overrides a `DBLimiter`'s configured `MaxConcurrent`,
`Rate`, and `Burst` for one resource, in every process sharing the database, from each limiter's next
`Acquire`:

<!-- snippet:limiter-budget -->
```go
two := 2
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: "alice", Reason: "provider x throttling"})
if err := flywheel.SetLimiterBudget(ctx, db, "provider:x", flywheel.LimiterBudget{MaxConcurrent: &two}); err != nil {
    return err
}
// Later, when the incident is over: the zero budget clears every override.
err := flywheel.SetLimiterBudget(ctx, db, "provider:x", flywheel.LimiterBudget{})
```

- Each field set replaces its configured value; a nil field keeps it, and the call replaces all three, so
  set every override you mean to keep. Values are 1 or more: zero would read as "no cap", the opposite of
  what lowering means, so to stop a resource, pause its queues.
- `Rate` applies only to a limiter configured with a positive `Interval`, and `MaxConcurrent` only to one
  configured with a positive `HoldTTL`; `Burst` always applies. An override can turn a cap on where those
  hold: a limiter built with a `HoldTTL` and no cap starts capping concurrency when you set one. A limiter
  with no cap and neither an `Interval` nor a `HoldTTL` admits without a round trip and reads no override.
- **Nothing is revoked.** A `MaxConcurrent` below what is held grants nothing new until enough holds are
  released or expire. A lower `Burst` clamps the stored tokens at once.
- The resource must be one `ListLimiters` lists: a `DBLimiter` creates its row on its first `Acquire`, and
  a resource no limiter has used is refused, since it is almost always a misspelling.

**A queue's concurrency.** `SetQueueConcurrency` caps how many of a queue's jobs each runner serving it runs
at once; `nil` clears the cap:

<!-- snippet:queue-concurrency -->
```go
three := 3
if err := flywheel.SetQueueConcurrency(ctx, db, "exports", &three); err != nil {
    return err
}
// Later, to clear it:
err := flywheel.SetQueueConcurrency(ctx, db, "exports", nil)
```

- Each runner applies it at its next queue-state refresh (`RunnerConfig.QueueStateRefresh`, 5 seconds by
  default), even with every slot busy. Running jobs finish; a lower cap only holds back claims until fewer
  jobs run than the cap. A runner with `QueueStateRefresh` negative never reads it.
- **The cap is per runner, not fleet-wide.** Ten runners serving a queue capped at 2 run up to twenty of its
  jobs, and a runner serving several queues runs at most the smallest of their caps, in total. A cap above a
  runner's `Concurrency` changes nothing. When a queue needs a cap of its own, give it a runner of its own;
  for one cap across every runner serving a queue, in every process, give each of them the same `DBLimiter`
  configuration under one `Resource`, which is also the gate when the limit is a downstream's.

**Reading them back, and who set them.** `ListLimiters` reports each resource's `Overrides`, and
`ListQueues` each queue's `MaxConcurrency`. Every change is one `limits_set` entry in the control history
(`ListAudit` with `AuditTargetLimiter` or `AuditTargetQueue`), attributed to the context's actor, with the
limit before and after as `from` and `to`; a call that changes nothing records nothing. From the command
line:

```bash
flywheel limits                                              # each limiter's tokens, holds, and overrides
flywheel limits set provider:x --max-concurrent 2 --reason "provider x throttling"
flywheel limits set provider:x --max-concurrent none         # clear one override; the others stay
flywheel queues concurrency exports 3 --reason "downstream drowning"
flywheel queues concurrency exports none
```

Overrides outlive the incident that set them until someone clears them, so check `flywheel limits` and
`flywheel queues --json` when it ends.

<br>

---

**Next: [Nodes and queues](nodes-and-queues.md)** · [All documentation](../README.md) · Related: [Workers and concurrency](workers-and-concurrency.md), [Nodes and queues](nodes-and-queues.md), [Batches and barriers](batches-and-barriers.md)
