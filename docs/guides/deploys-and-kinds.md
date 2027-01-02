<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Deploys and job kinds

What a deploy does to the jobs that are running, what happens to a job of a kind only some of your runners know, how to
ship a release that adds one, and how a worker describes its kind and declares the defaults its jobs are enqueued with.

<br>

## Contents

- [Jobs that are running at a deploy](#jobs-that-are-running-at-a-deploy)
- [Rolling deploys and new job kinds](#rolling-deploys-and-new-job-kinds)
- [Describing kinds](#describing-kinds)
- [Worker defaults](#worker-defaults)

<br>

## Jobs that are running at a deploy

**A deploy fails no job whose worker [stops when it is told to](leases-and-cancellation.md#what-a-worker-should-return).** The
old process gives its running jobs a while to finish, and hands the others back with their attempts intact. Any process can
run those at once, the new release's included. [Stopping and draining](workers-and-concurrency.md#stopping-and-draining) says
how long the jobs have, and how to give them more.

- **A longer job starts again on every deploy that meets it,** unless its worker saves what is done. The next attempt may run
  on the other release, so both must be able to read what was saved.
- **The first ten interruptions of a job cost no attempt** ([how to change that](workers-and-concurrency.md#how-often-an-interruption-is-free)).
  One deploy can take more than one of them, when the process that claims the job next is about to be replaced too.
- **A job that is handed back after its [expiry](expiring-jobs.md#what-is-promised) isn't started again.** Give a long job an
  expiry that leaves room for a deploy, or none.

<br>

## Rolling deploys and new job kinds

A runner claims every ready job on its queues, whatever its kind. During a rolling deploy, runners of the
old release and the new one poll the same queues, so a runner of the old release can claim a job of a kind
only the new release registers, whether a new producer, an operator, or a periodic the new release
declares enqueued it. It does not discard that job; it **defers** it.

**How deferral works.** A runner that claims a job of a kind its `Registry` does not register hands the job back as a
snooze while the job is younger than `UnknownKindGrace`, measured from the job's enqueue (15 minutes by default). For
a job under a limit it is measured from its first run, since the limit may have held the job for longer than that
before any runner could look at it. A snooze spends none of the retry budget, so the job reaches a runner of the new
release with the headroom it was enqueued with. Its attempt number still advances, one per claim: the worker's first
run of the job can see an `Attempt` above 1, and a retry backoff keyed on the attempt starts from that rung. Each
deferral waits on a ladder of its own, whatever the retry settings: a second on the first claim, doubling per claim,
capped at a minute and at what is left of the window. Past the window the job is discarded with `ErrUnknownKind`, as
work no runner in the fleet can run.

```go
flywheel.RunnerConfig{
    // Optional. How long a job of a kind this runner does not register is
    // deferred, from its enqueue, or from its first run when it is under a limit,
    // before it is discarded. Zero selects 15m; a negative value discards it on
    // its first claim.
    UnknownKindGrace: 30 * time.Minute,
}
```

**Size the window to the deploy.** It must exceed the span from the moment the new kind can first be
enqueued to the moment the last old runner has drained. A job enqueued in that span is never older than
the span when an old runner claims it, so it is covered, including one inserted with a `ScheduleAt`. The
default suits a rollout that finishes in minutes; raise it for a slow, canaried, or paused rollout.

**The grace is applied by the runner that lacks the kind, which is the old one.** So the first rollout of
a release that carries `UnknownKindGrace` is not protected by it: the runners it replaces predate it, and
they discard a job of a kind they do not register on its first claim. Any runner older than that release
does the same. Until the whole fleet runs a release that has it, and for a producer that ships ahead of
its consumers, use one of the two orders that need no grace:

- **Put the new kind on a new queue** that only the new release's runners poll. An old runner never
  claims a job it cannot run.
- **Roll out in two phases.** Deploy the worker everywhere first, then the code that enqueues the kind,
  a declared periodic of the kind included. This is also the rule for a producer that lives in another
  service.

**The window is measured from enqueue, not from the first claim,** unless the job is under a limit. It covers the work
a deploy creates and nothing older. A job older than the window that reaches a runner without its kind is discarded on
its first claim: a replay of old work onto runners that do not register its kind, or a job of a kind the new release
removed. Before removing a worker, drain its kind; `CountActiveByKind` shows what is left.

**A rollback strands new-kind jobs the same way.** Rolling back to a release without the kind puts every
runner on the old side, so jobs of the new kind are deferred for the window and then discarded, or
discarded at once by a release that predates `UnknownKindGrace`. Roll forward within the window, or
replay them once a release with the worker is back.

**Seeing deferrals.** The runner logs `jobs: deferring jobs of a kind this runner does not register` at warn, once per
kind for each runner (and again if it is still deferring the kind once the grace has passed since), naming the kind,
the job it deferred, its queue, the grace, and when that job will be discarded (`discard_at`). Every discard is logged
at error as `jobs: discarded a job of a kind this runner does not register`, with the job's age. To everything else a
deferral is an ordinary snooze: a `job_runs` row with outcome `snooze`, `error_message` `jobs: unknown job kind`, and
no `error_class`; an increment of `flywheel_jobs_finished_total{outcome="snooze"}`; and a job that counts as
`scheduled`, or as `held` under a limit, and not as ready. A discarded job shows in `RecentFailures` and `flywheel
status` with `jobs: unknown job kind`. A job of a kind no runner registers writes at most 21 `job_runs` rows over the
default window, one per claim and whatever the retry settings, before it is discarded.

**Recovering discarded jobs.** Once every runner registers the kind, replay them:

<!-- snippet:replay-new-kind -->
```go
res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
    Kinds:       []string{"new_kind"},
    FailedSince: deployStart,
})
```

A plain replay is enough: the deferrals spent none of the budget, so a discarded job keeps all of its
headroom but the one attempt its discard used, and `ResetAttempts` with no `Budget` would add
`max_attempts`, which every deferral raised, on top.

A replay keeps each job's enqueue time, so a replayed job is already past its window. Replay only once
the deploy, or the roll-forward, is complete; a runner still without the kind discards it again at once.

**`RunUntilIdle` waits out the window.** A deferred job is not terminal, so `RunUntilIdle` over a queue
holding a job of a kind no runner registers keeps polling until the window has passed and the job is
discarded, 15 minutes at the default. In a test, [run your jobs](testing.md#run-one-job) with
`flywheeltest.New` instead: it waits for nothing, and names a kind that has no worker.

<br>

## Describing kinds

A worker can describe its kind beside the code that runs it, so an operator tool reads one catalog
instead of a hand-kept list that drifts from the code. Four optional interfaces declare it, and
`Register` reads each one once (a function registered with `RegisterFunc` declares none):

| Interface | Declares |
|---|---|
| `Describer` — `Description() string` | a one-line description |
| `ArgsSchemer` — `ArgsSchema() (json.RawMessage, error)` | a JSON Schema for the args, from any generator you use |
| `ArgsExampler` — `ExampleArgs() json.RawMessage` | an example of the args |
| `ArgsValidator[A]` — `ValidateArgs(args A) error` | a check the decoded args must pass before a validated enqueue |

`Register` panics, naming the kind, when the schema fails to build or the schema or the example is not
valid JSON, as it does for a duplicate kind, so a bad declaration fails at startup. It does not check the
example against the schema or the validator; prove that in your own test.

```go
func (WelcomeMailer) Description() string { return "Send the welcome email" }

func (WelcomeMailer) ArgsSchema() (json.RawMessage, error) {
    return json.RawMessage(`{"type":"object","required":["user_id"]}`), nil
}

func (WelcomeMailer) ExampleArgs() json.RawMessage { return json.RawMessage(`{"user_id":"u1"}`) }

func (WelcomeMailer) ValidateArgs(args WelcomeMail) error {
    if args.UserID == "" {
        return errors.New("user_id is required")
    }
    return nil
}
```

**`Registry.Kinds` is the catalog.** It returns one `KindInfo` per registered kind, sorted by kind: what
the worker declares; the queue, priority, attempts, timeout, and expiry an insert of it defaults to (its
`Defaults`, else the runtime's, with a `Timeouter`'s timeout when `Defaults` names none);
[the limit](#worker-defaults) its jobs are under (`LimitName`);
[what follows its jobs](what-runs-next.md#a-kinds-own-list) when they end (`OnEnd`); and whether it
validates its args, sets its own retry backoff, or classifies its errors.

**A validated enqueue refuses a bad request at once.** `Enqueue` writes any kind it is given: it is the
seed seam, so a mistyped kind waits out a runner's unknown-kind grace and is then discarded.
`Registry.Validate` checks a kind and its args first: an unregistered kind is `ErrUnknownKind`, and args
that do not decode into the kind's type (decoded exactly as the worker receives them) or that its
`ArgsValidator` refuses are a `*ValidationError` on `args`, carrying the reason. `Registry.Enqueue`
validates, fills the fields the call leaves zero from the kind's `Defaults`, and enqueues through the
Client you pass, so the Client's own options, its `InsertHook` among them, apply as on any insert. A
refused call writes nothing.

<!-- snippet:validated-enqueue -->
```go
id, err := reg.Enqueue(ctx, client, kind, args, flywheel.InsertOpts{Priority: 5})
switch {
case errors.Is(err, flywheel.ErrUnknownKind):
    return "", fmt.Errorf("no such kind: %w", err)
case errors.Is(err, flywheel.ErrValidation): // the args are refused; the error says why
    return "", err
}
```

**Where a kind's defaults apply, and in what order,** is [Worker defaults](#worker-defaults), below.

**Publish the catalog for a process without the registry.** An API or an operator tool often runs where
no worker is registered. A node calls `PublishKinds` at startup, and any process reads the catalog back
with `ListKinds`, or `flywheel kinds` from a shell:

<!-- snippet:publish-kinds -->
```go
// In the process that registers the workers, after Register:
if err := flywheel.PublishKinds(ctx, db, reg); err != nil {
    return err
}

// Anywhere:
kinds, err := flywheel.ListKinds(ctx, db) // []flywheel.KindRecord, sorted by kind
```

A `KindRecord` is the kind's `KindInfo`, its last publisher (the `PublishKindsOpts.Publisher` given to
`PublishKindsWithOptions`, else the process's `host:pid`), and when it was first and last published. A publish upserts
and never deletes: a kind a release stops registering stays listed with an old `PublishedAt`, and a kind's first
publish time never moves. The catalog is the `job_kinds` table, which nothing else reads, so a Runner, a Scheduler,
and a Node start without it; [the upgrade](../INTEGRATING.md#upgrading-an-existing-database) adds it.

<br>

## Worker defaults

A worker can declare where its jobs run, how often they retry, [how late they may start](expiring-jobs.md), which
limit they are under, and [what follows them](what-runs-next.md), so no producer has to repeat it. Implement
`Defaults`, and `Register` reads nine fields from it, once: `Queue`, `Priority`, `MaxAttempts`, `Timeout`,
`ExpiresIn`, `ExecutorClass`, `Tags`, the `Name` of `Limit`, and `OnEnd`. Every other `InsertOpts` field it returns is
ignored, `ExpiresAt` too: a kind says how long, not until when.

```go
func (WelcomeMailer) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{Queue: "mail", MaxAttempts: 4, Timeout: 30 * time.Second, Tags: []string{"mail"}}
}
```

**All but `OnEnd` apply wherever an insert knows the registry.** Each field the call leaves zero takes the kind's
default, then the runtime's (queue `default`, priority 100, 25 attempts, no timeout, no expiry, any executor class, no
tags, no limit). A field the call sets always wins, and an `ExpiresAt` wins over the kind's `ExpiresIn`. Tags count as
unset when the call names none, and the kind's then stand in whole: they are never merged with the call's.

**A kind's limit covers every job of it, whoever inserts the job.** Return `Limit: flywheel.LimitKey{Name: "mail-api"}`. An
insert that knows the registry puts the job under that limit, and may give the `Key` alone. Any other insert leaves the job
without a limit, and the Runner that claims it makes up for that: it doesn't start the job, but puts it under the limit, with
no key, and the job runs when there is room. That takes one claim more, so the worker sees 2 as the `Attempt` of the first
run, but no attempt is spent and no run is recorded. A job whose insert names another limit keeps that. A kind can't name a
`Key`, which would be that of all its jobs: `Register` panics.

**`OnEnd` is added, not a default.** A job has what its kind declares beside what its insert names
([A kind's own list](what-runs-next.md#a-kinds-own-list)).

| Insert | Takes the kind's `Defaults` |
|---|---|
| `Registry.Enqueue`, through any Client | yes, once the kind and its args pass `Registry.Validate` |
| `Insert`, `Enqueue`, `InsertMany`, `InsertManyTyped`, and each item of an `InsertBatch`, on a Client built with `ClientOpts.Registry` | yes |
| A Scheduler's periodic fires through such a Client | yes, on the periodic's queue |
| A worker's `Result.FollowUps`, inserted by a Runner's finalize | yes, from `RunnerConfig.Registry` |
| A [continuation](what-runs-next.md), of an `OnEnd` or an `OnChildrenEnd` | yes, below |
| A Client built with `NewClient`, and `flywheel enqueue` | no, but for the limit |
| A custom `Driver` that does not finalize through a built-in one | no |

<!-- snippet:client-defaults -->
```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg})

// Lands on "mail" with 4 attempts and a 30-second timeout.
if _, err := flywheel.Insert(ctx, client, WelcomeMail{UserID: id}, flywheel.InsertOpts{}); err != nil {
    return err
}

// The caller's queue wins; the attempts and the timeout still come from Defaults.
_, err := flywheel.Insert(ctx, client, WelcomeMail{UserID: id}, flywheel.InsertOpts{Queue: "urgent"})
```

**Follow-ups take the Runner's registry.** A follow-up's empty queue, priority, executor class, tags, and limit take its
kind's defaults, and so do its attempts, timeout and expiry, which a `FollowUp` does not name. A kind the Runner does not
register takes none.

**A continuation takes the registry of whoever knows its kind.** Its queue, priority and executor class each take the
`Continuation`'s own value, then its kind's default, then the followed job's
([the table](what-runs-next.md#what-a-continuation-takes-over)). The Client or the Runner that stores the list looks the
defaults up in its registry, and stores them with it. What is still empty is looked up again when the job ends, in the
registry of the Runner that ends it, or of the Scheduler's `Client`. A control has none, so for a job that it ends only
what was stored counts.

**A timeout from `Defaults` is stored on the job**, like `InsertOpts.Timeout`, so it overrides the worker's
`Timeouter`. Since a zero field means "unset", a call cannot ask for the any-class wildcard on a kind whose `Defaults`
name an `ExecutorClass`, or for no tags on a kind whose `Defaults` name some. For no timeout or no expiry it passes a negative
`Timeout` or `ExpiresIn`. The kind's tags meet the same limits as
`InsertOpts.Tags` (see [Tags, metadata, and who enqueued a job](enqueueing.md#tags-metadata-and-who-enqueued-a-job)),
checked at each insert, so a tag the limits refuse fails every insert of the kind.

<br>

---

**Next: [Leases and cancellation](leases-and-cancellation.md)** · [All documentation](../README.md) · Related: [Workers and concurrency](workers-and-concurrency.md), [Enqueueing](enqueueing.md), [Executors and middleware](executors-and-middleware.md)
