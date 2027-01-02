<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Limits

One customer asks for 50,000 reports, and everybody else's wait behind them. An API refuses you above ten calls a second. A
limit says how many jobs of one customer, or of one API key, run at once and how fast they start, over every process and queue
on the database.

<br>

## Contents

- [Two at once for each customer](#two-at-once-for-each-customer)
- [Which tool to use](#which-tool-to-use)
- [How many at once](#how-many-at-once)
- [How fast they start](#how-fast-they-start)
- [Names and keys](#names-and-keys)
- [Two limits for one piece of work](#two-limits-for-one-piece-of-work)
- [Every job of a kind](#every-job-of-a-kind)
- [Changing a rule while the fleet runs](#changing-a-rule-while-the-fleet-runs)
- [Jobs that wait](#jobs-that-wait)
- [When a place comes free](#when-a-place-comes-free)
- [What a limit does not promise](#what-a-limit-does-not-promise)
- [Old transactions slow a limit down](#old-transactions-slow-a-limit-down)
- [Testing it](#testing-it)
- [A limiter for one process](#a-limiter-for-one-process)
- [A cap on a queue](#a-cap-on-a-queue)

<br>

## Two at once for each customer

Ada wants six reports, and then Bo wants one. Four jobs can run at once, and no more than two of them may be the same
customer's. In an empty directory, save this as `main.go`:

```go
package main

import (
	"context"
	"database/sql"
	"log"
	"time"

	_ "github.com/glebarez/go-sqlite" // a pure-Go SQLite driver
	flywheel "github.com/mrz1836/go-flywheel"
)

// CustomerReport is a job's arguments: whose report, and which one.
type CustomerReport struct {
	Customer string
	Number   int
}

func (CustomerReport) Kind() string { return "customer_report" }

// buildReport stands for work that takes a second.
func buildReport(_ context.Context, job *flywheel.Job[CustomerReport]) (flywheel.Result, error) {
	time.Sleep(time.Second)
	log.Printf("%s: report %d is done", job.Args.Customer, job.Args.Number)
	return flywheel.Result{}, nil
}

func main() {
	ctx := context.Background()
	conn, err := sql.Open("sqlite", "file:reports.db?_pragma=journal_mode(WAL)"+
		"&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	check(err)
	db := flywheel.WrapSQL(conn)
	check(flywheel.Migrate(ctx, db))

	// The rule: two jobs at once for each customer, whatever the queue and the process.
	check(flywheel.DeclareLimits(ctx, db, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 2},
	}))

	// Ada wants six reports, and then Bo wants one.
	client := flywheel.NewClient(db)
	for i, customer := range []string{"ada", "ada", "ada", "ada", "ada", "ada", "bo"} {
		_, err := flywheel.Insert(ctx, client, CustomerReport{Customer: customer, Number: i + 1}, flywheel.InsertOpts{
			Limit: flywheel.LimitKey{Name: "customer", Key: customer},
		})
		check(err)
	}

	// Four at once, and never more than two of them Ada's.
	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, buildReport)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Registry: registry, Queues: []string{"default"}, Concurrency: 4, ClaimAnyClass: true,
	})
	check(err)
	check(runner.RunUntilIdle(ctx))
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
```

Run it:

```bash
go mod init example.com/limits
go mod tidy
go run .
```

```text
2026/12/23 23:30:32 bo: report 7 is done
2026/12/23 23:30:32 ada: report 2 is done
2026/12/23 23:30:32 ada: report 1 is done
2026/12/23 23:30:33 ada: report 3 is done
2026/12/23 23:30:33 ada: report 4 is done
2026/12/23 23:30:34 ada: report 6 is done
2026/12/23 23:30:34 ada: report 5 is done
```

Bo's report is done in the first second, though Ada's six were asked for first. Two parts make that happen:

- **The rule** has a name, here `customer`. `DeclareLimits` stores it in the database, for every process. Call it each time
  your program starts, before it inserts a job: when nothing has changed, it is one read.
- **The job's `Limit`** names the rule, and a key. Jobs with the same name and key are counted together, whatever their kind and
  queue, and whichever process runs them. A new customer needs no setup: the first job with a key is enough.

A job that there is no room for waits in the state `held`. No runner claims it, so it takes no slot, spends no attempt and
writes no run.

**In a program that keeps running, have a Scheduler, and give your clients and your node
[a hub](nodes-and-queues.md#faster-pick-up-with-listennotify).** With a hub a job under a limit starts as soon as its insert has
committed and there is room. Without one it takes up to about a second, and without a Scheduler up to five.
[`examples/fair-customers`](../../examples/fair-customers/main.go) has all of that in one file to copy: a service on PostgreSQL
that takes orders over HTTP, and shares its slots and this limit with its other copies.

<br>

## Which tool to use

| You want | Use |
|---|---|
| a number of jobs at once, or of starts a second: for each customer, for each API key, or one for the whole fleet | a limit |
| to guard what each process has for itself, such as memory or a device; or a gate that you write yourself | [a `Limiter`](#a-limiter-for-one-process) on the runner |
| to slow a queue down now, whose jobs name no limit | [a cap on the queue](#a-cap-on-a-queue) |
| to stop the work | [a pause of the queue](nodes-and-queues.md#nodes-and-queue-pause) |
| a second job for the same subject refused, not run later | [`UniqueActiveKey`](../COOKBOOK.md#2-at-most-one-active-job-per-subject--uniqueactivekey) |
| the jobs of one subject strictly one after the other | [a chain](what-runs-next.md#do-something-more-when-one-job-succeeds), where each job names the next. A limit of one runs them one at a time, but [in no strict order](#what-a-limit-does-not-promise) |

**Don't have a worker wait, or snooze, until it is its turn.** A worker that waits takes a slot, and one that snoozes is claimed
again each time it asks. At 50 starts a second, 2,000 jobs that snoozed wrote 221 runs each, and one each behind a gate
([measured](../BENCHMARKS.md#admission-control-the-pre-claim-gate-vs-claim-then-snooze)).

<br>

## How many at once

**`MaxConcurrent` is the most jobs of one key that have a place,** from 1 to 1,000. A job has its place from the moment the limit
lets it in until it ends, fails or snoozes ([the whole list](#when-a-place-comes-free)). So a job that has been let in and
waits for a free runner counts too.

The next job is let in as soon as one of the key has ended. Of those that wait, the one with the lowest `Priority` number goes
first, and among equals the one that was due first.

Zero is no cap. It never means "none": to stop jobs, pause their queue.

<br>

## How fast they start

**`Rate` is how many jobs of one key may start in each `Interval`, spread evenly.** `Burst` is how many may start back to back
after the key has rested, and is 1 unless you say more. Thirty jobs that are inserted together start like this:

| Rule | What happens |
|---|---|
| `{Rate: 10, Interval: time.Second}` | one at once, and then one each 100 ms |
| `{Rate: 10, Interval: time.Second, Burst: 5}` | five at once, and then one each 100 ms |
| `{Rate: 10, Interval: time.Second, MaxConcurrent: 3}` | one each 100 ms, for as long as fewer than three have a place |

- **It counts starts, and not calls.** A job that calls the API three times is one start.
- **A retry and the end of a snooze are starts as well.** What is not one is the second run of a job whose process was
  stopped or killed: that job has kept its place.
- **Unused starts are saved up,** as many as `Burst` allows.
- **A second can hold `Burst` more than `Rate`.** Ten a second are due at 0, 100 and so on up to 1,000 ms, which is eleven
  within one second.
- **When your runners are behind, starts bunch up.** If no slot is free, the jobs that may start pile up, and go together once
  there are slots: at most `Burst` and two seconds' worth of the rate, or `MaxConcurrent` if that is less. At ten a second and
  without a cap, 21 started at once.

**So for an API that refuses the eleventh call of a second, take a rate of nine, and a cap:**
`{Rate: 9, Interval: time.Second, MaxConcurrent: 4}`. That is ten in a second at most, as long as your runners keep up. In the
second after they were behind it can be `Burst`, `Rate` and `MaxConcurrent` together, which is 14. To stay at ten even
then, let `Rate` and `MaxConcurrent` add up to nine, such as 6 and 3. And have the job
[snooze](../COOKBOOK.md#14-a-rate-for-each-api-key--limitrule) when the API refuses it all the same.

An `Interval` is in whole milliseconds, and at most a year. So a budget for each month fits in a rule too
([cookbook](../COOKBOOK.md#14-a-rate-for-each-api-key--limitrule)).

<br>

## Names and keys

- **No key is one budget for the whole name.** For ten calls a second to an API, whoever they are for, give
  `Limit: flywheel.LimitKey{Name: "mail-api"}`.
- **A forgotten key is not refused.** A job whose `Key` is empty by mistake shares the one budget of the jobs without a key.
  `flywheel limits keys customer` lists those as `-`, and `flywheel jobs ls --limit-key customer` finds them.
- **A name without a rule limits nothing,** and neither does a misspelt one. Such jobs run as if they had no limit, and nobody gets
  an error, so that a typing mistake can't stop your work. But the log has a warning for each such name, `flywheel limits` and
  `flywheel doctor` show it, and in Go `ListLimits` has it with `Unlimited` set, no `Source` and no `KeyOverrides`.
  [The runbook](../RUNBOOK.md#symptom-jobs-run-without-their-limit) says what to do.
- **A key is stored and shown as it is.** For a limit per API key, give the id of the account that the key is of, and never the
  secret itself.
- **A limit counts over all queues.** For a budget in each queue, put the queue in the name: `customer-reports`,
  `customer-mail`.
- **A job has one limit,** and keeps it over its retries. [Split the work](#two-limits-for-one-piece-of-work) to keep to two.
- **A [follow-up or a continuation](what-runs-next.md) takes a `Limit` of its own,** and never that of the job it comes from. A
  [schedule](periodic-jobs.md) can't name one: its jobs have [their kind's](#every-job-of-a-kind), with no key.
- **A name and a key are at most 256 bytes each.** A name has no `=` in it, since a limit is written `customer=42` on the
  command line, and doesn't begin or end with a space. The insert refuses others with a `*ValidationError` that names `limit`,
  and so it does a key without a name.

**Never have a worker wait for a job under the same limit and key.** With [`WaitForJob`](enqueueing.md#waiting-on-a-job) it keeps
its place while the other waits for one, and with a cap of 1 neither ever ends. Name
[what runs next](what-runs-next.md) instead.

<br>

## Two limits for one piece of work

**Make it two jobs, each under its own limit.** A newsletter is prepared under the limit of its customer, and sent under that of
the API. The first job returns the second:

<!-- snippet:two-limits -->
```go
func (w PrepareWorker) Work(ctx context.Context, job *flywheel.Job[PrepareNewsletter]) (flywheel.Result, error) {
    draftID, err := w.Prepare(ctx, job.Args.CustomerID) // under the limit that its insert gave it, the customer's
    if err != nil {
        return flywheel.Result{}, err
    }
    return flywheel.Result{FollowUps: []flywheel.FollowUp{{
        Kind: "mail_draft", Args: MailDraft{ID: draftID},
        Limit: flywheel.LimitKey{Name: "mail-api", Key: job.Args.AccountID},
    }}}, nil
}
```

The customer's place is free once the first job has ended. So a newsletter that waits for the API holds up nothing else of that
customer, and doesn't count against it either.

**For two at once for each customer, and twenty for all together, one limit is enough.** The slots of your runners bound the
rest.

<br>

## Every job of a kind

**A worker can name the limit of its jobs, and then no producer has to.** Return it from `Defaults`, without a key:

<!-- snippet:kind-limit -->
```go
// ReportWorker builds reports. Every one of them counts against its customer's limit.
type ReportWorker struct{}

func (ReportWorker) Kind() string { return "customer_report" }

func (ReportWorker) Defaults() flywheel.InsertOpts {
    return flywheel.InsertOpts{Limit: flywheel.LimitKey{Name: "customer"}}
}
```

A client that has the registry fills in the name, so the insert gives the key alone:

<!-- snippet:insert-key -->
```go
client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
_, err := flywheel.Insert(ctx, client, CustomerReport{Customer: id, Number: 8}, flywheel.InsertOpts{
    Limit: flywheel.LimitKey{Key: id},
})
```

**The limit holds whoever inserts the job:** a client without the registry, `flywheel enqueue`, or plain SQL. The runner that
claims such a job knows the worker. It doesn't start the job, but puts it under the limit, with no key, and it runs when
there is room. That is one claim more, so the worker sees 2 as the `Attempt` of the first run. No attempt is spent, and no run
is recorded.

A job whose insert names another limit keeps that one. In the deploy that first gives a kind its limit, the runners of the old
build still start the jobs that came without it, until the last of them has stopped.

<br>

## Changing a rule while the fleet runs

**`SetLimit` overrides a rule for every key, and `SetKeyLimit` for one,** with no deploy. A change holds at once:

<!-- snippet:set-limit -->
```go
ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: "alice", Reason: "the API is struggling"})
if err := flywheel.SetLimit(ctx, db, "mail-api", &flywheel.LimitRule{Rate: 2, Interval: time.Second}); err != nil {
    return err
}
// This customer pays for more.
if err := flywheel.SetKeyLimit(ctx, db, "customer", "42", &flywheel.LimitRule{MaxConcurrent: 10}); err != nil {
    return err
}
// Later: what the program declares holds again.
err := flywheel.SetLimit(ctx, db, "mail-api", nil)
```

**One rule is in force for a key, the first of these that there is:**

1. the key's override, from `SetKeyLimit`;
2. the limit's override, from `SetLimit`;
3. the rule that your program declares.

- **A rule is whole.** The one in force takes nothing from those below it. An override with a `MaxConcurrent` alone has no
  rate, whatever was declared.
- **The zero `LimitRule` lifts the limit.** It stops nothing.
- **A lower limit takes nothing back.** Jobs that have a place go on, and the next one is let in when there is room under the new
  rule. The runbook says [how to hold back those that haven't started](../RUNBOOK.md#hold-back-what-was-let-in).
- **A higher limit lets jobs in** within about a second.
- **An override outlasts deploys,** until somebody removes it with a nil rule. `DeclareLimits` leaves it alone.

From the command line:

```bash
flywheel limits set mail-api --rate 2 --interval 1s --reason "the API is struggling"
flywheel limits set customer --key 42 --max-concurrent 10
flywheel limits                                         # each limit, its rule, and where that comes from
```

```text
LIMIT     RULE               SOURCE    REPLACES            KEY-OVERRIDES  CHANGED
customer  2 at once          declared  -                   1              2026-12-23 23:30:31
mail-api  2 starts every 1s  override  10 starts every 1s  0              2026-12-23 23:41:08
```

```bash
flywheel limits keys customer --overridden              # the customers with a rule of their own
flywheel limits set mail-api --clear                    # as declared again
```

In Go, `ListLimits` has the limits, `ListLimitKeys` with `Overridden` the keys that have a rule of their own, and `GetLimitKey`
the rule that one customer has, and where it comes from.

Each override that is set or removed is one `limits_set` entry in [the history](job-controls.md#who-changed-a-job-and-why):
`ListAudit` with `AuditTargetLimiter`, and the name, or `customer=42` for a key. It has the override before and after, as `from`
and `to`. Null is no override, also where a declared rule was in force. A declaration writes no entry.

**To change what the program declares,** change it in the code. When two releases that declare a name differently run side by
side, the last process to start has its way.

**To take a limit out,** do both in one release: take the name off the jobs, in their inserts and in the `Defaults`, and
declare it as the zero `LimitRule`. Left out of the code alone, the rule would stay, since another program may have declared it. The
jobs that were inserted with the name keep it, and run without a limit. Until the last of them has finished, the log warns now
and then that the limit has no rule, which is right and needs nothing. Clear the overrides too, those of single keys included.

<br>

## Jobs that wait

**A job under a limit that may not run yet is `held`,** for one of two reasons:

| Reason | The job waits for |
|---|---|
| `limit` | room under its limit |
| `due` | its time: it was scheduled for later, or waits for a retry or the end of a snooze. Then the limit decides. A job that was inserted a moment ago has this reason too |

A held job is unfinished. Its `UniqueActiveKey` is taken, its batch stays open, and its [expiry](expiring-jobs.md) still
ends it. You can cancel, pause, reschedule or reprioritize it, and [no control goes round the
limit](job-controls.md#paused-or-held).

**To see who waits for room, and how many,** ask for the keys of the limit, or with `--key 42` for one of them:

```bash
flywheel limits keys customer
```

```text
KEY  IN-USE  HELD  RULE        SOURCE        NEXT-START
42   10      318   10 at once  key_override  -
57   2       4     2 at once   declared      -
```

`IN-USE` are the jobs that have a place, and `HELD` those with the reason `limit`. A job that is `due` is in neither. To look at
the jobs themselves:

```bash
flywheel jobs ls --limit-key customer=42        # one customer's jobs, and --limit-name customer for everybody's
flywheel jobs ls --hold due                     # the jobs under a limit that wait for their time
flywheel jobs inspect <job-id>                  # held: for its limit to have room, since …
```

In Go they are `ListLimitKeys`, or `GetLimitKey` for one customer, and `JobQuery.LimitKeys`, `JobQuery.LimitNames` and
`JobQuery.HoldReasons`. `GetJob` has the limit in `Limit`, and the reason in `Hold`:

<!-- snippet:why-held -->
```go
job, err := flywheel.GetJob(ctx, db, jobID)
if err != nil {
    return err
}
if job.Hold != nil { // nil unless it is held
    fmt.Println(job.Hold.Reason, job.Limit, job.Hold.Since) // limit customer=42 2026-12-23 …
}
```

Held jobs are not in the ready count nor in the lag, because more runners would start none of them sooner. The gauge
`flywheel_jobs_held` has them by queue and reason ([Observability](observability.md#observers-health-and-metrics)).
The runbook says what to do when [a customer's jobs take for ever](../RUNBOOK.md#symptom-a-customers-jobs-take-for-ever), and when
[jobs are held and nothing runs](../RUNBOOK.md#symptom-jobs-are-held-and-nothing-runs).

<br>

## When a place comes free

| What becomes of a job that has a place | The place |
|---|---|
| it succeeds, is discarded or is cancelled | is free at once |
| it fails and will be retried, or it snoozes | is free at once. The job waits for its time, and then for a place like any other |
| it is paused or rescheduled | is free at once |
| its process is stopped in good order | stays the job's. It goes back to the queue, and runs again in the same place |
| its process dies | stays the job's. The [lease sweep](leases-and-cancellation.md#leases-the-heartbeat-and-the-fence) returns the job to the queue, within about two minutes, and it runs again in the same place. If that was its last attempt, the place is free |
| its queue is paused before a runner took it | is free at the next lease sweep, within half a minute, for a job of the key on another queue |
| no runner serves its queue, or its executor class | stays the job's for as long as that lasts, and the other jobs of its key wait |

**Serve every queue that gets jobs under a limit.** The last row is the one that surprises: a single job that nobody will ever
claim can hold up a customer's jobs on every other queue.

There is no time after which a place lapses, and none to choose. It goes by the job's state.

<br>

## What a limit does not promise

- **That a cancelled worker has stopped.** A cancel frees the job's place at once, and its worker runs on until it returns. So for
  that time one job more than `MaxConcurrent` can be at work.
  [`CooperativeCancel`](leases-and-cancellation.md#cancelling-a-running-job) asks the worker to stop; one that ignores its context
  doesn't. The same goes for the old worker of a job that the lease sweep took while it was alive, and for a retry with
  `AllowRunning`.
- **Evenly spaced starts when your runners are behind.** See [How fast they start](#how-fast-they-start).
- **A start without delay,** unless you have [a hub](#two-at-once-for-each-customer).
- **A strict order.** Jobs of one key are let in by priority and due time. But a job that fails gives its place to the next
  and comes back later, and a waiting job that somebody has locked at that moment is passed over.
- **Anything for a name without a rule.** See [Names and keys](#names-and-keys).

[The contract](../CONTRACT.md#a-limit-holds-across-the-fleet) has what is promised.

<br>

## Old transactions slow a limit down

**On PostgreSQL, a transaction that stays open slows a limited key down more than anything else in the queue,** any transaction in
the database, whatever it does. PostgreSQL can't clear away old versions of rows while it is open. A job under a limit is
written once more than another, and each start of a key looks at the others of that key. So a key with many short jobs runs
slower and slower until the transaction ends: one that ran 6,300 jobs a second was down to 217 after [five
minutes](../BENCHMARKS.md#limits-per-key). It goes by how many jobs have run since the transaction began, so with a few jobs
a second it takes far longer to show. Jobs without a limit feel it less.

Look for a forgotten `BEGIN`, a long report or a backup:

```sql
SELECT pid, now() - xact_start AS open_for, state, application_name, left(query, 60) AS last_query
FROM pg_stat_activity WHERE xact_start IS NOT NULL ORDER BY xact_start LIMIT 5;
```

Setting PostgreSQL's `idle_in_transaction_session_timeout` ends the forgotten ones by itself.
[Tuning](../TUNING.md#limits) has the other costs.

<br>

## Testing it

**Check that your code puts the job under the limit you mean,** which no compiler does. `RequestReport` stands for the code that
inserts it:

<!-- snippet:test-the-limit -->
```go
func TestReportsCountAgainstTheirCustomer(t *testing.T) {
    db := flywheeltest.NewDB(t)
    if err := RequestReport(t.Context(), flywheel.NewClient(db), "ada", 7); err != nil {
        t.Fatal(err)
    }
    flywheeltest.RequireEnqueued(t, db, CustomerReport{Customer: "ada", Number: 7}, flywheel.InsertOpts{
        Limit: flywheel.LimitKey{Name: "customer", Key: "ada"},
    })
}
```

An [`Env`](testing.md#move-time) lets held jobs in as your program does, and `Advance` stops at each start of a rate. It
runs one job at a time, so a test of how many run at once needs [a real node](testing.md#test-with-a-real-node).

<br>

## A limiter for one process

**A `Limiter` belongs to a runner, which asks it before every claim.** So it covers every job that the runner claims, whatever
the job says. `TokenBucket`, the one that comes with the library, counts in its own process. It is for what each process has for
itself:

<!-- snippet:token-bucket -->
```go
runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
    DB: db, Registry: reg, Queues: []string{"transcode"}, Concurrency: 16,
    Limiter: flywheel.NewTokenBucket(flywheel.TokenBucketConfig{
        MaxConcurrent: 2, // two at once on this machine's GPU
        Rate:          10, Interval: time.Minute,
    }),
    Resource: "gpu", // names what is counted; runners that share a limiter and a resource share the budget
})
```

- **`Burst` is `Rate` here unless you set it,** and not 1 as for a limit.
- **Ten processes have ten budgets.** For one over all of them, use a limit.
- **The runner can't know which job it will get,** so a limiter can't tell customers apart.
- **When a limiter fails, the runner claims anyway,** and logs `jobs: limiter failed; admitting anyway`. With `LimiterFailClosed` it
  claims nothing until the limiter answers.
- **Jobs that enqueue others and wait for them don't belong behind the same limiter.** They take the permits that the others
  need. A runner that gets none for 30 seconds (`LimiterStarvationInterval`) logs a warning.

To gate on something else, such as the load of the machine, implement `Limiter`: `Acquire` and `Release`.

<br>

## A cap on a queue

**`SetQueueConcurrency` caps how many of a queue's jobs each runner runs at once,** while it runs. It needs nothing of the jobs,
so it is the quick way to slow down a backlog that names no limit:

<!-- snippet:queue-concurrency -->
```go
three := 3
if err := flywheel.SetQueueConcurrency(ctx, db, "exports", &three); err != nil {
    return err
}
// Later, to clear it:
err := flywheel.SetQueueConcurrency(ctx, db, "exports", nil)
```

Or `flywheel queues concurrency exports 3 --reason "downstream drowning"`, and `none` to clear it.

- **It counts for each runner.** Ten runners that serve a queue capped at 2 run up to twenty of its jobs.
- **A runner of several queues runs at most the smallest of their caps, in total.** Give a queue that needs a cap a runner of its
  own.
- **It takes hold within five seconds** (`RunnerConfig.QueueStateRefresh`). Running jobs finish.

It stays until somebody clears it, so look at `flywheel queues --json` (`max_concurrency`) when the incident is over. Each
change is a `limits_set` entry in the history, under `AuditTargetQueue`.

<br>

---

**Next: [Deploys and job kinds](deploys-and-kinds.md)** · [All documentation](../README.md) · Related: [Workers and concurrency](workers-and-concurrency.md), [Job controls](job-controls.md), [Testing your jobs](testing.md)
