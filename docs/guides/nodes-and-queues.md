<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Nodes and queues

How to see the processes running your jobs, drain one, pause a queue across the fleet, add and remove runners
while a node runs, and wake idle runners as soon as work is committed.

<br>

## Contents

- [Nodes and queue pause](#nodes-and-queue-pause)
- [Adding and removing runners while a node runs](#adding-and-removing-runners-while-a-node-runs)
- [Faster pick-up with LISTEN/NOTIFY](#faster-pick-up-with-listennotify)

<br>

## Nodes and queue pause

**The node registry.** Set `NodeConfig.RegistryInterval` and a `Node` registers itself in `job_nodes`.
Before it starts anything it writes a row for this process lifetime — a new id, its `host:pid` (the
`executor_id` its runners stamp on every run), its host, the `Version` and `Commit` you give it, the
release of go-flywheel that it runs, its runners' names, queues, executor classes, and slots, and every kind
their registries register — then heartbeats it with each runner's jobs in flight, rewrites it at once when
`AddRunner` or `RemoveRunner` changes its runners, and stamps its stop time when `Run` returns:

<!-- snippet:register-node -->
```go
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners:          runners,
    Scheduler:        &schedulerCfg, // its NodeRetention prunes old node rows: 7 days by default
    Version:          buildVersion,
    Commit:           buildCommit,
    RegistryInterval: 15 * time.Second,
})
```

`ListNodes` lists the nodes that have not stopped, then, with `StoppedSince`, those that stopped since, each flagged
`Stale` once it has gone `StaleAfter` (a minute by default) without a heartbeat — which is how a process that died
looks, since it never wrote a stop time. `Leader` marks the node whose Scheduler
[leads](scheduler-and-retention.md#one-leader-however-many-schedulers). A run belongs to the node whose `ExecutorID`
matches the run's `executor_id` and whose span covers the run's start. A registering Node whose Scheduler leads
deletes the rows of nodes silent for longer than `SchedulerConfig.NodeRetention`, at start and hourly; a Scheduler
outside a registering Node deletes none. With `RegistryInterval` set, `Run` refuses to start, with
`ErrSchemaOutdated`, until `job_nodes` exists; keep the interval well below `StaleAfter`.

**One read of the catalog.** As it starts, a Node checks that the database has what this release needs, once for all its
runners and its Scheduler, so that a process with many runners doesn't burden the database just when it replaces another.
For that, [give them one database handle](../DATABASE.md#comparing-a-database-with-the-schema-files).

**Node starts, for deploy markers.** Each process start is a node row, so the registry is also a record of
deploys. `ListNodeStarts` pages through every start in a window, live or stopped, oldest first, behind an
opaque `ns1.` cursor that never skips or repeats a row, with each start's version, commit, and first
runner's executor class — as far back as `NodeRetention` keeps rows.

**Draining a node.** `RequestDrain(ctx, db, nodeID)` asks one node to stop taking work, and records the
request, with its actor and reason, in the control history. Within one heartbeat the node stops every
runner's claims and reports `Draining`, then `Drained` once its jobs in flight finish, however long they take: a
requested drain interrupts nothing. It keeps running — its health server and its Scheduler — until its context
ends, refuses `AddRunner` with `ErrNodeDraining`, and takes work again only after a restart. To stop the process as
well, end its context: [Stopping and draining](workers-and-concurrency.md#stopping-and-draining).

**Pausing a queue across the fleet.** `PauseQueue(ctx, db, queue)` holds a queue for every Runner: each
reads the paused set once per `RunnerConfig.QueueStateRefresh` (five seconds by default), before it
reserves a slot or asks its limiter, and leaves a paused queue out of its claims. Attempts already running
finish, the queue's jobs keep their states, and `ResumeQueue` lets them be claimed again. A job that
[expires](expiring-jobs.md#pausing-and-keeping-a-job) meanwhile is ended all the same. Each pause and
resume records who ran it and why:

<!-- snippet:pause-queue -->
```go
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: userID, Reason: "provider outage"})
if err := flywheel.PauseQueue(ctx, db, "mail"); err != nil {
    return err
}
queues, err := flywheel.ListQueues(ctx, db) // every queue: its depth, IsPaused, PausedAt, PausedBy
```

A queue no job has used can be paused, and stays paused for the jobs that arrive. A Runner whose every
queue is paused claims nothing and holds no slot; `RunUntilIdle` waits for a resume while a paused queue
holds jobs, and returns once nothing is pending anywhere. A Runner that cannot read the paused set keeps
the set it last read, with a warning; one that has never read it claims every queue. A Runner refuses to
start, with `ErrSchemaOutdated`, until `job_queues` exists — unless `QueueStateRefresh` is negative, which
turns the check off and claims every queue.

Jobs under a limit on a paused queue [hold up no others of their key](limits-and-admission.md#when-a-place-comes-free) for
long. A queue can also be [capped](limits-and-admission.md#a-cap-on-a-queue) rather than paused.

`flywheel nodes`, `flywheel nodes drain`, `flywheel queues`, and `flywheel queues pause|resume` do the same
from the [CLI](../../cmd/flywheel/README.md). [`docs/INTEGRATING.md`](../INTEGRATING.md#nodes-and-queue-state)
covers the reads, the tables, and the rule that joins a run to its node, and the
[runbook](../RUNBOOK.md) the operations.

<br>

## Adding and removing runners while a node runs

A host whose work comes and goes, such as a provider that is switched on and off, adds runners to a running `Node` and
removes them again, without a restart. A customer needs no runner of its own for a fair share of the work: give each
[a limit](limits-and-admission.md) instead, which takes no more than a key on the job.

<!-- snippet:add-runner -->
```go
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners:          []flywheel.RunnerConfig{baseRunner}, // stays for the node's life
    DrainTimeout:     25 * time.Second,                    // bounds Run's stop and, since it is set, RemoveRunner
    RegistryInterval: 15 * time.Second,
})
if err != nil {
    return err
}
stopped := make(chan error, 1)
go func() { stopped <- node.Run(ctx) }() // returns once ctx ends and the runners have drained

// The resource is switched on: start a runner for its queue.
h, err := node.AddRunner(flywheel.RunnerConfig{
    Name: "provider-x", DB: db, Driver: driver, Registry: reg,
    Queues: []string{"provider-x"}, Concurrency: 4,
})
if err != nil {
    // ErrNodeDraining: the node is draining or has stopped, and takes no new runner.
    // ErrDuplicateRunner: a runner named "provider-x" is still on the node.
    // Anything else: the config itself is invalid.
    return err
}

// Later, the resource is switched off: stop claiming, finish what is in flight, leave.
if err := node.RemoveRunner(ctx, h); err != nil {
    if timeout, ok := errors.AsType[*flywheel.DrainTimeoutError](err); ok {
        // timeout.InFlight jobs are still running; the runner leaves by itself once they finish.
        logger.Warn("provider-x is still draining", "in_flight", timeout.InFlight)
    }
}
```

**An added runner is covered as a configured one is.** `AddRunner` validates its config as `NewNode` does, through
`NewRunner`, gives it the node's `Observer` and `Wakeups` where it sets none, and refuses a `Name` another runner on
the node already has with `ErrDuplicateRunner`; `Name` is optional, and unnamed runners never collide. On a running
node the runner starts claiming at once. Before `Run` it waits and starts with the others, so a host can build its
first set this way. A registering node lists it on its row, with its name and its registry's kinds, before `AddRunner`
returns, and drops it as soon as `RemoveRunner` has removed it, without waiting for the next heartbeat. A requested
drain covers it, and so does [`Run`'s own stop](workers-and-concurrency.md#stopping-and-draining): its jobs are drained
with the rest, and interrupted with the rest, under the one `DrainTimeout`. An error its `Run` returns stops the node, as
a configured runner's does. Once a drain has begun, `Interrupt` was called or `Run` has returned, `AddRunner` refuses
with `ErrNodeDraining`.

**What `RemoveRunner` waits for.** It stops the runner's claims and blocks until the jobs it has in flight finish. It
interrupts none of them, since the process isn't stopping. Its context bounds the wait, and so does a `DrainTimeout`
that you set to a positive value, whichever ends first; the default of 25 seconds doesn't count here. When the wait
ends first it returns a `*DrainTimeoutError` naming the jobs still in flight, and the runner stays on the node,
stopped: it keeps its name and its place on the row, and leaves by itself once its last job finishes. Calling
`RemoveRunner` again waits for that again. When the node stops meanwhile, the runner's jobs are interrupted with the
rest. A handle that names no runner on the node (the zero `RunnerHandle`, one from another node, or one whose runner
has left) is refused with `ErrUnknownRunner`. Only `AddRunner` hands out handles, so the runners in
`NodeConfig.Runners` stay for the node's life. The registry and the default readiness check use the database of the
first of them, or the Scheduler's on a node configured with none. Both calls are safe from any goroutine, during `Run`
and during a drain.

<br>

## Faster pick-up with LISTEN/NOTIFY

A runner finds work by polling, every `PollInterval` once a claim comes back empty. A `Wakeups` hub wakes it as
soon as work is committed instead: in the same process directly, and across processes through PostgreSQL's
`LISTEN`/`NOTIFY`. Give every process a hub that notifies and listens, and hand it to the clients that enqueue
and to the node:

<!-- snippet:wakeups-hub -->
```go
hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, Listen: true, DB: pgxexec.Wrap(pool)})
if err != nil {
    return err
}
defer func() { _ = hub.Close() }()
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Wakeups: hub})
node, err := flywheel.NewNode(flywheel.NodeConfig{Runners: runners, Wakeups: hub}) // runs hub.Listen while it runs
```

**What each side does.** After each commit that makes a job runnable now, the notifier sends the queue on the
channel `flywheel` (`flywheel_<schema>` outside `public`), coalesced to one notification per queue per 20
milliseconds, on a connection of its own, never in your transaction. The listener holds another connection that
`LISTEN`s there and wakes the runners serving each queue named, so a job committed in one process is claimed in
another within milliseconds. Each side keeps one connection of `DB` out of the pool, so size it two larger. With
bare runners rather than a `Node`, run the listener yourself: `go hub.Listen(ctx)`.
[`examples/fair-customers`](../../examples/fair-customers/main.go) is a whole service that is wired this way.

**What needs a line of your own.** A control such as `RetryJob` or `ResumeQueue` takes a database, not a
component, so it finds the hub on its context: `flywheel.WithWakeups(ctx, hub)`. An insert in your own
transaction wakes nothing until you commit, which go-flywheel can't see: call `hub.Wake(ctx, queue)` once your
commit returns, or give the transaction's executor an `AfterCommit` method (`AfterCommitter`).

**Polling stays underneath.** A job scheduled for later and a retry's backoff are found by the poll, and so is
anything a lost notification would have woken. The listener wakes all of its runners once on every connect, so a
notification sent while it was reconnecting costs no poll. With the listener on, an idle `PollInterval` of 1–5
seconds keeps pick-up fast and the empty claims few ([docs/TUNING.md](../TUNING.md#wake-ups)).

**Where it cannot listen, it says so and polls.** It needs a session of its own on the pgx driver: `pgxexec.Wrap`
over a `*pgxpool.Pool`, or `flywheel.WrapSQL` over a `*sql.DB` opened with `github.com/jackc/pgx/v5/stdlib`.
Behind a transaction-mode pooler `LISTEN` succeeds and then hears nothing: the
listener sends itself a probe through `DB` after each connect, and without it back logs `jobs: wake-up listener
received no probe; polling only`. On SQLite there is neither: `NewWakeupsWithOptions` refuses `Notify`, and `Listen`
logs one warning. Use `NewWakeups()` there, which wakes the runners in the process.
A node's `/readyz` adds the listener's state below its verdict, `wake-up listener: listening`, without letting it
change the status ([docs/RUNBOOK.md](../RUNBOOK.md#symptom-jobs-wake-up-listener-received-no-probe)).

<br>

---

**Next: [The scheduler and retention](scheduler-and-retention.md)** · [All documentation](../README.md) · Related: [Limits](limits-and-admission.md), [Workers and concurrency](workers-and-concurrency.md), [The scheduler and retention](scheduler-and-retention.md)
