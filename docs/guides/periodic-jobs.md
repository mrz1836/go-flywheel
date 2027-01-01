<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Periodic jobs

How to declare the jobs that run on a schedule, change them without a restart, pause, trigger or retire one, read its
past and next fires, choose the time zone they follow, and decide what happens when a fire overlaps the last one or
was missed.

<br>

## Contents

- [Declared periodics](#declared-periodics)
- [Replacing the declaration](#replacing-the-declaration)
- [Pausing and resuming](#pausing-and-resuming)
- [Triggering a run](#triggering-a-run)
- [History and next fires](#history-and-next-fires)
- [Retiring a definition](#retiring-a-definition)
- [Time zones and clock changes](#time-zones-and-clock-changes)
- [Overlap and catch-up](#overlap-and-catch-up)

<br>

## Declared periodics

Declare the periodic jobs a host runs in `SchedulerConfig.Periodics`. The scheduler applies them when
it starts and keeps them present while it runs: a definition whose row goes missing — a database
restored from an older snapshot, a development database rebuilt from migrations under a running node,
a `DeletePeriodic` — is re-created by the next reconcile pass and logged once, at warn.

<!-- snippet:declared-periodics -->
```go
node, err := flywheel.NewNode(flywheel.NodeConfig{
    Runners: []flywheel.RunnerConfig{{DB: db, Driver: driver, Registry: reg, Queues: queues}},
    Scheduler: &flywheel.SchedulerConfig{
        DB:     db,
        Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: reg}),
        Driver: driver,
        Periodics: []flywheel.PeriodicSpec{
            {
                Slug: "nightly-report", Kind: "send_report", Cron: "0 2 * * *", Active: true,
                ArgsTemplate: []byte(`{"format": "pdf"}`),
            },
            {Slug: "inventory-sync", Kind: "sync_inventory", Every: 15 * time.Minute, Active: true},
        },
    },
})
```

| Field | Default | What it does |
|---|---|---|
| `Periodics` | none | The definitions this host declares. Each is validated, and slugs must be unique, when the scheduler is constructed; `Run` applies them on start, and `ReplacePeriodics` replaces them later. |
| `ReconcileInterval` | `1m` | How often a declared definition whose row is missing is re-created. A pass with nothing missing is one indexed read that writes nothing. Negative turns the pass off. |

A definition sets exactly one of `Cron`, a standard five-field expression, and `Every`, a fixed interval of a
second or more. **`ArgsTemplate` holds the args of the jobs it enqueues,** as JSON; without one they are `{}`.
**One that names no `Queue` enqueues on `periodic`,** so a runner must serve that queue. A cron runs in the
scheduler's zone unless it names one ([Time zones and clock changes](#time-zones-and-clock-changes)).

**On start, the declaration wins, except over a pause.** Every start applies the whole declaration with
`UpsertPeriodic`'s semantics: a missing definition is inserted, a changed one updated, and an unchanged one
keeps its `next_run_at` cursor, so a restart does not reset a cadence. `Active` is applied too, so a
declared definition an operator deactivated with `SetPeriodicActive(ctx, db, slug, false)` (`flywheel
schedule disable`) is active again after the next start.
A `PeriodicSpec`'s zero `Active` is inactive: a definition meant to fire says `Active: true`. When the
database is unreachable at start, `Run` keeps going — it logs `jobs: declared periodic apply failed`
and retries the declarations that did not land on the reconcile cadence, every minute when the pass is
off, until they do. A declaration that keeps failing holds back only itself: the reconcile keeps every
other declared definition present meanwhile.

**While it runs, the reconcile only inserts.** A definition that exists — deactivated, paused, or edited by
hand — is left exactly as it is until the next start or `ReplacePeriodics`, and one this host does not declare is
never touched. A re-created definition fires next at its first fire time after the re-creation; the runs it
missed while gone are not backfilled. Several schedulers declaring the same definitions is safe: the
insert does nothing when the slug exists, and only the scheduler whose insert landed logs
`jobs: declared periodic was missing and has been re-created` (fields `slug`, `kind`, `next_run_at`).

**To test that a schedule fires when it should, [move time in a test](testing.md#move-time).** A week of a daily schedule
takes milliseconds, and each job runs with the clock at its own time.

<br>

## Replacing the declaration

**To change the declaration without a restart, replace it.** `ReplacePeriodics`, on the node or on its scheduler,
takes every definition the host declares from now on and applies the change in one transaction:

<!-- snippet:replace-periodics -->
```go
// nightly-report is left out, so it is switched off.
err := node.ReplacePeriodics(ctx, []flywheel.PeriodicSpec{
    {Slug: "inventory-sync", Kind: "sync_inventory", Every: 5 * time.Minute, Active: true}, // was 15 minutes
    {Slug: "stock-alert", Kind: "check_stock", Every: time.Hour, Active: true},             // new
})
```

Each definition in the list is applied as a start applies it: a new one is inserted, a changed one updated, and an
unchanged one keeps its next fire. One switched off by hand is on again, and a paused one stays paused. A
definition the scheduler declared before and the list leaves out is switched off: its row stays, with its history
and its pause. `ReplacePeriodicsWithOptions` also switches off the slugs in `ReplacePeriodicsOpts.Disable`, such as
those an earlier release left behind; one that has no row, or is off already, is left alone. Each definition the call
switches on or off gets an `activated` or `deactivated` entry in the control history, under the context's actor; a
start writes none. From then on the reconcile keeps the new list present.

When it returns an error, nothing has changed, in the database or in the scheduler. The one exception is a
connection lost, or a context that ends, during the commit, when the rows may have changed: call it again with the
same arguments. Five more things to know:

- **A changed cadence counts from now.** The next fire is the new cadence's first one after the call. Move a nightly job
  from 02:00 to 01:30 at 01:45 and that night has no run, so make such a change by day.
- **What it switches off is off for every process.** Another process that still declares the definition leaves it off
  while it runs, and switches it on again at its next start. Change the declaration in all of them.
- **A definition that comes back catches up.** It kept its next fire while it was off, so when a later call declares
  it again its `CatchUp` policy decides which missed runs fire ([Overlap and catch-up](#overlap-and-catch-up)).
- **Jobs already enqueued run,** and a fire that has already begun when the change commits completes with the old args.
- **When the new args name other secrets,** a job fails with `not declared` while its secret isn't declared yet, or once it
  is dropped. [Change the two in order](workers-and-concurrency.md#ready-made-workers).

<br>

## Pausing and resuming

**To stop a declared definition at run time, pause it.** `Active` is the declaration's switch; a pause is
the operator's, and nothing that declares a definition writes it — not a start, not the reconcile, not
`UpsertPeriodic`. `PausePeriodic(ctx, db, slug)` (`flywheel schedule pause --reason`) holds a definition
through every restart until `ResumePeriodic` (`flywheel schedule resume`). Each records who ran it and why
— the context's actor (`WithActor`; the system when there is none) — on the row while the definition is
paused, and in one `paused` or `resumed` entry in the control history, in the same transaction. A start
still applies a paused definition's kind, queue, args, and cadence, and logs `jobs: declared periodic is
paused` (fields `slug`, `paused_at`, `paused_by_type`) once, at info. A definition fires only when it is
active and not paused, so a pause holds whatever the declaration says, and `Active: false` in code turns a
definition off whatever the pause says. A resume keeps a `next_run_at` still ahead, and moves a past one to
the first fire after now on the definition's own schedule: the fires the pause skipped are not backfilled,
and an inactive definition stays inactive. Pausing a paused definition, or resuming one that is not paused,
changes nothing and records nothing; an unknown slug is `ErrPeriodicNotFound`. The pause lives on the row, so
`DeletePeriodic` removes it with the row.

<br>

## Triggering a run

**To run a definition now, trigger it.** `TriggerPeriodic(ctx, client, slug)` (`flywheel schedule
trigger`) enqueues one job of the definition's kind, args, and queue, due now, and returns its id — on a
paused or inactive definition too, which is how an operator re-runs a fire the schedule missed. It sets
no unique key, so two triggers enqueue two jobs; it inserts through the client, so the client's
`InsertHook` sees `InsertSourcePeriodic` and the slug, as for a scheduled fire; and it leaves the pause
and the next fire alone. The job, its history entry, and one `triggered` entry in the control history,
naming the job, commit together. A definition with `OverlapSkip` (below) is the exception: its run
carries the schedule's unique active key, so while a fire is live, and has not expired, the trigger is refused with an
`*AlreadyEnqueuedError` naming that fire (`errors.Is(err, flywheel.ErrAlreadyEnqueued)`), and nothing is
written. `flywheel schedule trigger` prints the live job's id.

<br>

## History and next fires

**Every fire is remembered.** Each definition keeps its latest 20 fires (`PeriodicHistorySize`), newest
first, on its row: a scheduled fire at its bucket's time, each bucket of a backfill on its own, and a
trigger marked manual; a bucket that collided with a job already enqueued for it is not remembered again.
`PeriodicHistory(ctx, db, slug)` (`flywheel schedule history`) returns them with each job's state, its
latest run's outcome, and that run's finish time; a job retention removed keeps its id and fire time, with
no state. `ListPeriodics` reports each definition's `Paused`, `PausedAt`, and `PausedBy`; its
`LastJobID`, the newest fire's job; its cron's `TimeZone`; and its `Source`, `declared` when a
scheduler's start, replacement, or reconcile last wrote it and `upserted` when `UpsertPeriodic` (`flywheel
schedule add`) did. `NextPeriodicFires(view, after, n)` lists a definition's next `n` fires, at most
`MaxNextFires` (100), with a cron that names no zone evaluated in `after`'s zone.

The pause, who made it, the source, and the history are columns of `job_periodics`, and a scheduler
refuses to start without them (`ErrSchemaOutdated`): `Migrate` adds them to an existing database, and a
host-owned schema gets them from the schema files
([Upgrading an existing database](../INTEGRATING.md#upgrading-an-existing-database)).

<br>

## Retiring a definition

**Retiring a declared definition** takes two steps, in this order: stop declaring it on every host that does, in
`Periodics` or with `ReplacePeriodics`, then delete its row with `DeletePeriodic(ctx, db, slug)` (`flywheel schedule
rm`). A row deleted while a running scheduler still declares it comes back — including from a host a rolling deploy has
not reached yet. A definition removed from `Periodics` alone keeps firing until its row is deleted or switched off;
`ReplacePeriodics` switches it off itself.

<br>

## Time zones and clock changes

**A cron runs in the zone it is evaluated in, unless it names one.** With no zone, that is the scheduler's
local zone, or the zone of a clock attached to its context. An `UpsertPeriodic`, a resume or a skip computes
the next fire in its caller's zone instead: with the CLI, your shell's. Whether `0 2 * * *` means 02:00 UTC or
02:00 local time, and whether it follows daylight saving, therefore depends on the host. Prefix the expression
with `CRON_TZ=<zone>` to pin it: `CRON_TZ=UTC 0 2 * * *`, or `CRON_TZ=America/New_York 0 2 * * *` for
02:00 New York time across daylight-saving changes. An unknown zone is refused like any malformed
expression, and so is one that matches no time (`0 0 30 2 *`).

**When the clocks change, a daily cron still runs once a day.** In a zone with daylight saving, one night a
year skips an hour and another repeats one. Three rules say what a schedule does then, in the zone its cron names or,
when it names none, in the scheduler's:

- **A cron that runs in every hour of the day follows real time.** It fires whenever the wall clock matches, so an
  hourly or a 15-minute schedule runs straight through.
- **Any other cron names wall-clock times, and each one runs once.** A time that is skipped runs at the first moment
  after the gap. A time that happens twice runs the first time only.
- **An interval counts real time** and never notices: an `Every`, or a cron of `@every 90m`. An `Every` of 24 hours
  that ran at 02:00 runs at 03:00 from the night the clocks go forward until they go back.

Only the set of hours decides, not how it is written: `*` and `0-23` are every hour, and `*/2` is not.

In New York the clocks go forward from 02:00 to 03:00, and back from 02:00 to 01:00:

| Cron | The night they go forward | The night they go back |
|---|---|---|
| `0 2 * * *` | runs at 03:00: there is no 02:00 | runs at 02:00 |
| `30 1 * * *` | runs at 01:30 | runs at the first 01:30, not the second |
| `0 * * * *` | runs every hour: at 01:00, then 03:00 | runs every hour: at 01:00 twice, then 02:00 |
| `*/15 2 * * *` | runs once, at 03:00 | runs at 02:00, 02:15, 02:30 and 02:45 |
| `0 */2 * * *` | runs at 00:00, at 03:00 for 02:00, and at 04:00 | runs at 00:00, and at 02:00, three hours later |

Three limits follow from the rules:

- **Skipped times become one run,** because they all move to the same moment. If the cron names that moment as well,
  it is still one run: `0 2,3 * * *` runs once that night, at 03:00.
- **A frequent schedule limited to some hours pauses while an hour repeats.** `*/5 0-6 * * *` runs at 01:55 and next
  at 02:00, 65 minutes later. To run straight through, use every hour of the day, an `Every`, or the hours converted
  to UTC: `CRON_TZ=UTC */5 4-11 * * *` covers 00:00 to 06:59 in New York all year, plus the hour before in winter
  or after in summer.
- **Where the clocks move by 30 minutes,** as on Lord Howe Island, an hourly schedule keeps its minute, so one wait
  that night is 30 or 90 minutes.

<br>

## Overlap and catch-up

Two policies on each definition decide which of its buckets fire: whether a bucket fires while the
previous fire is still running, and which missed buckets fire after downtime. They are `PeriodicSpec`
fields, set through `UpsertPeriodic` or `SchedulerConfig.Periodics` like the rest of a definition, and
their zero values fire every bucket and catch up on missed ones.

<!-- snippet:policies -->
```go
spec := flywheel.PeriodicSpec{
    Slug: "daily-summary", Kind: "send_report", Cron: "CRON_TZ=UTC 0 9 * * *", Active: true,
    Overlap: flywheel.OverlapSkip, // never two at once
    CatchUp: flywheel.CatchUpNone, // after an outage, wait for tomorrow's 09:00
}
```

| Field | Values | Default | What it does |
|---|---|---|---|
| `Overlap` | `OverlapAllow`, `OverlapSkip` | `OverlapAllow` | `OverlapSkip` skips a bucket that comes due while an earlier fire of the definition is live (available, scheduled, running, retryable, paused, or held), and moves on to the next fire. A fire past its [expiry](expiring-jobs.md) doesn't count: the bucket takes its place. |
| `CatchUp` | `CatchUpMissed`, `CatchUpLatest`, `CatchUpNone` | `CatchUpMissed` | Which missed buckets fire when the definition is next due: the most recent ones, up to `MaxCatchUp`; only the newest; or the newest only while it is barely late. |
| `MaxCatchUp` | 0 to 1,000 | 0: `SchedulerConfig.BackfillCap` (10) | The most missed buckets `CatchUpMissed` fires at once, each due at its own time. Refused with the other catch-up policies, which fire one bucket at most. |

**In the daemon's `flywheel.yaml`, `overlap` defaults to `skip`.** The defaults above are the library's, and
`flywheel schedule add`'s: they leave out nothing you didn't ask them to. An entry of the file that sets no `overlap` is
stored with `skip`, or, when it sets `catch_up: missed` or a `max_catch_up` above 1, with `allow`, since it asks for every
missed fire ([Slow runs and downtime](../../cmd/flywheel/README.md#slow-runs-and-downtime)).

Which to pick:

| A schedule that… | `Overlap` | `CatchUp` | Why |
|---|---|---|---|
| sends a report for a fixed time (a 09:00 summary) | `OverlapSkip` | `CatchUpNone` | A report that arrives at 14:00 after an outage is worse than none; the next one is tomorrow's. |
| sweeps or cleans up (expire sessions every 5 minutes) | `OverlapSkip` | `CatchUpLatest` | Each run does all the work there is, so two at once only contend, and one run makes up for every missed one. |
| syncs with another system (pull inventory every 15 minutes) | `OverlapSkip` | `CatchUpLatest` | The newest run fetches everything since the last; a replayed one fetches the same data again. |
| does per-bucket work (roll up each hour) | `OverlapAllow` | `CatchUpMissed`, `MaxCatchUp` as long as your longest outage | Each bucket is its own unit of work, so every missed one must run, and two may run at once. |

**The policies decide what is enqueued, not how late it runs.** The 09:00 summary is enqueued on time and still sent at 14:00
when it is the runners that were down, or its queue was paused. To drop a fire that comes too late, give its kind an
`ExpiresIn` ([Schedules of jobs that expire](expiring-jobs.md#schedules)). It counts from the bucket's time. With
`CatchUpLatest` it also says how late the newest missed bucket may still run, which `CatchUpNone` fixes at about a minute.

**`OverlapSkip` holds a key, not a lock.** Each fire carries the unique active key `flywheel:periodic:`
plus the slug, beside its bucket key, so the database's unique index refuses a second live fire, across
however many schedulers tick the definition, with no read. A bucket it refuses moves the cursor on like
one that fired, is not remembered in the definition's history, and is logged at debug as
`jobs: periodic fire skipped` (fields `slug`, `bucket`, `reason`: `overlap` or `catch-up`). The prefix is
reserved: a job you enqueue with such a key holds the schedule as a live fire would. Three edges follow
from the key: fires enqueued before a definition switched to `OverlapSkip` carry none, so the first fire
after the switch does not wait for them; the follow-ups and continuations of a fire's job
carry none either; and with `CatchUpMissed` a catch-up enqueues only the oldest bucket it would replay and
skips the later ones, also when that fire has already finished, so pair `OverlapSkip` with `CatchUpLatest`
to fire the newest. Buckets that have expired by then are enqueued and ended on the way to the first with time left.

**`CatchUpNone` fires on time, and only on time.** A tick sees a bucket a moment after it comes due, and
a restart or a leader takeover delays that tick further, so "barely late" is a grace: the longest of one
minute, twice `TickInterval`, and, with the election on, `LeaderLease` plus `LeaderPollInterval`, one
minute at the defaults. A bucket later than that is skipped, and the definition fires next at its
following fire time. A definition whose interval is shorter than the grace never has a bucket that late,
so for it `CatchUpNone` is `CatchUpLatest`.

**The policies are the declaration's.** Every upsert writes all three, as it writes `Active`: a definition
declared in `Periodics` takes its declared policies again on each start, whatever an `UpsertPeriodic` or
`flywheel schedule add` set since. Changing a policy keeps the definition's next fire; only a changed
cadence moves it. `ListPeriodics` reports each definition's `Overlap`, `CatchUp`, and `MaxCatchUp`.

**To skip the fires a definition missed, now:** `SkipMissedFires(ctx, db, slug)` (`flywheel schedule
skip --reason`) moves its next fire to its first fire time after now, on its own schedule, as a resume
does, and returns it. The definition keeps its history and its pause, and one `fires_skipped` entry,
with the next fire before and after (`from`, `to`), records who skipped it. A definition whose next fire
is already ahead is left alone, with nothing recorded, and jobs already enqueued are not touched.

**The policies need schema version 3.** They are three columns of `job_periodics`
(`0003_periodic_policies.sql`), and a scheduler refuses to start without them (`ErrSchemaOutdated`, naming the
columns). `Migrate` adds them; a host-owned schema applies the file with its own tool. A definition written
before the columns existed reads as `OverlapAllow` and `CatchUpMissed`.

<br>

---

**Next: [Executors and middleware](executors-and-middleware.md)** · [All documentation](../README.md) · Related: [The scheduler and retention](scheduler-and-retention.md), [Jobs that expire](expiring-jobs.md), [The local daemon](local-daemon.md)
