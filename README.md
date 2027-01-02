<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/IMAGES/logo-dark.svg">
  <img src=".github/IMAGES/logo-light.svg" alt="go-flywheel" width="380">
</picture>

## Durable background jobs for Go, in the database you already run.

Enqueue in the same transaction as your data. Jobs are retried, recovered after a crash, and recorded.<br>
No Redis, no broker. PostgreSQL or SQLite.

<a href="https://github.com/mrz1836/go-flywheel/releases"><img src="https://img.shields.io/github/v/release/mrz1836/go-flywheel?style=flat-square&color=1D5BFF" alt="Release"></a>
<a href="https://pkg.go.dev/github.com/mrz1836/go-flywheel"><img src="https://img.shields.io/badge/go-reference-1D5BFF?style=flat-square&logo=go&logoColor=white" alt="Go reference"></a>
<a href="https://github.com/mrz1836/go-flywheel/actions"><img src="https://img.shields.io/github/actions/workflow/status/mrz1836/go-flywheel/fortress.yml?branch=master&style=flat-square&label=build" alt="Build"></a>
<a href="https://codecov.io/gh/mrz1836/go-flywheel"><img src="https://img.shields.io/codecov/c/github/mrz1836/go-flywheel?style=flat-square" alt="Coverage"></a>
<a href="https://scorecard.dev/viewer/?uri=github.com/mrz1836/go-flywheel"><img src="https://img.shields.io/ossf-scorecard/github.com/mrz1836/go-flywheel?style=flat-square&label=scorecard" alt="OpenSSF Scorecard"></a>
<a href="LICENSE"><img src="https://img.shields.io/github/license/mrz1836/go-flywheel?style=flat-square" alt="License"></a>

**[Quick start](#quick-start)** · **[Guides](#guides)** · **[Examples](docs/README.md#examples)** · **[API reference](https://pkg.go.dev/github.com/mrz1836/go-flywheel)**

<br>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/IMAGES/how-it-works-dark.svg">
  <img src=".github/IMAGES/how-it-works-light.svg" alt="Your transaction commits an order and a job together. The flywheel turns, and a worker finishes the job on its first attempt." width="830">
</picture>

</div>

<br>

<table>
<tr>
<td width="33%" valign="top">

### One transaction

The job is a row in your database. It commits with the order it belongs to, or it never existed. There is no
second system to fall out of step.

[Enqueue in your transaction](docs/DATABASE.md#enqueueing-in-your-transaction)

</td>
<td width="33%" valign="top">

### Survives a crash

Kill a process halfway through its work. A scheduler returns its jobs to the queue, within two minutes by default,
and another worker finishes them.

[Leases and recovery](docs/guides/leases-and-cancellation.md)

</td>
<td width="33%" valign="top">

### See every attempt

Each try keeps its outcome, timing, cost, output and error. Read them from Go, from the command line, or with SQL.

[Run output and logs](docs/guides/run-output-and-logs.md)

</td>
</tr>
</table>

**All the code is MIT. There is no paid tier.**

<br>

## Quick start

You need Go 1.26 or later, and PostgreSQL 18 or SQLite 3.35.5 or later. This program brings its own SQLite. In an empty
directory, save it as `main.go`:

```go
package main

import (
	"context"
	"database/sql"
	"log"
	"os/signal"
	"syscall"

	_ "github.com/glebarez/go-sqlite" // a pure-Go SQLite driver
	flywheel "github.com/mrz1836/go-flywheel"
)

// SendReceipt is a job's arguments. Kind names the work.
type SendReceipt struct{ Order int }

func (SendReceipt) Kind() string { return "send_receipt" }

// sendReceipt does the work. If it returns an error, the job is retried.
func sendReceipt(ctx context.Context, job *flywheel.Job[SendReceipt]) (flywheel.Result, error) {
	job.Logger.InfoContext(ctx, "receipt sent", "order", job.Args.Order)
	return flywheel.Result{}, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	conn, err := sql.Open("sqlite", "file:flywheel.db?_pragma=journal_mode(WAL)"+
		"&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	check(err)
	db := flywheel.WrapSQL(conn)     // use it for your own writes too
	check(flywheel.Migrate(ctx, db)) // create flywheel's tables

	registry := flywheel.NewRegistry()
	flywheel.RegisterFunc(registry, sendReceipt)

	// Enqueue a job.
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry})
	_, err = flywheel.Insert(ctx, client, SendReceipt{Order: 1042}, flywheel.InsertOpts{})
	check(err)

	// Run jobs until Ctrl+C.
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Registry: registry,
			Queues: []string{"default"}, Concurrency: 4, ClaimAnyClass: true,
		}},
		Scheduler: &flywheel.SchedulerConfig{DB: db, Client: client}, // recovers crashed jobs
	})
	check(err)
	check(node.Run(ctx))
}

func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
```

Run it:

```bash
go mod init example.com/quickstart
go mod tidy
go run .
```

```text
2026/12/23 23:30:31 INFO flywheel: node started runners=1 scheduler=true health_addr=""
2026/12/23 23:30:31 INFO jobs: scheduler leadership gained fence=1 holder=01a2a650-9e70-71fb-bb98-b261efc93229 executor_id=laptop.local:8686
2026/12/23 23:30:31 INFO receipt sent job_id=01a2a650-9e6f-7b00-9b19-405fe596d227 kind=send_receipt queue=default run_id=01a2a650-9e72-72ea-9d1d-7509dda90a06 attempt=1 max_attempts=25 order=1042
```

Stop the program with Ctrl+C. The job and its one attempt are now rows in `flywheel.db`. With the
[`flywheel` command](cmd/flywheel/README.md#install), look at them:

```bash
echo 'db: {sqlite: flywheel.db}' > flywheel.yaml
flywheel jobs ls
```

To check in a Go test that your code enqueues a job, and that its worker does the right thing, see [Testing your
jobs](docs/guides/testing.md).

<details>
<summary><b>Use PostgreSQL</b></summary>
<br>

Wrap a [pgx](https://github.com/jackc/pgx) pool in place of the SQLite handle:

<!-- snippet:postgres -->
```go
pool, err := pgxpool.New(ctx, os.Getenv("DATABASE_URL"))
if err != nil {
    return err
}
db := pgxexec.Wrap(pool)
```

`pgxexec` is `github.com/mrz1836/go-flywheel/pgxexec`. On an ORM,
[wrap the `*sql.DB` under it](docs/DATABASE.md#using-an-orm). [`examples/fair-customers`](examples/fair-customers/main.go) is a
whole service on PostgreSQL to copy from.

If the database also holds your application's tables, install flywheel's with your own migration tool instead of
`Migrate`, which is for a database that is the runtime's alone ([Schema setup](docs/guides/schema-setup.md)).

</details>

<details>
<summary><b>Enqueue in your own transaction</b></summary>
<br>

Pass the transaction to `Insert`. The order and its receipt commit together, or not at all:

<!-- snippet:transaction -->
```go
tx, err := pool.Begin(ctx)
if err != nil {
    return err
}
defer func() { _ = tx.Rollback(ctx) }()

if _, err = tx.Exec(ctx, "INSERT INTO orders (id) VALUES ($1)", 1042); err != nil {
    return err
}
opts := flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)}
if _, err = flywheel.Insert(ctx, client, SendReceipt{Order: 1042}, opts); err != nil {
    return err
}
return tx.Commit(ctx)
```

On SQLite, begin the transaction [on `db`](docs/DATABASE.md#enqueueing-in-your-transaction), which works on PostgreSQL too.

</details>

<details>
<summary><b>Before you go to production</b></summary>
<br>

- **Keep a `Scheduler`** on at least one node, as above. Without one, the jobs of a crashed process stay stuck. It also
  runs your [schedules](docs/guides/periodic-jobs.md), and ends the jobs that [expire](docs/guides/expiring-jobs.md).
- **Turn on retention.** Finished jobs are kept until you set `RetentionMaxAge`
  ([Retention](docs/guides/scheduler-and-retention.md#retention)).
- **Make side effects safe to repeat.** A process can die after the work is done and before that is recorded, so a
  worker can run twice for one job. [The exactly-once contract](docs/CONTRACT.md) says what is guaranteed, and what
  helps.
- **Give a process time to stop.** A node needs about 25 seconds at most, below the 30 that platforms commonly allow. A
  worker that is stopped before it is done must return an error, and its job then goes back to the queue ([Stopping and
  draining](docs/guides/workers-and-concurrency.md#stopping-and-draining)).
- **SQLite suits one machine.** Jobs run side by side, in one process or several, but writes to the file take turns. Use
  PostgreSQL for workers on several machines, or for jobs that mostly write to the database.
  [Compatibility](docs/COMPATIBILITY.md#supported-versions) lists the supported versions.

</details>

### Not writing Go? Replace cron

[Install the `flywheel` command](cmd/flywheel/README.md#install), and give it a `flywheel.yaml`:

```yaml
db:
  sqlite: ~/.local/state/flywheel/flywheel.db

schedules:
  - slug: nightly-backup
    cron: "0 2 * * *"
    catch_up: latest     # after downtime, run the newest missed night
    worker: shell
    shell:
      script: /usr/local/bin/backup.sh
```

While `flywheel serve` is up, the script runs every night, is retried when it fails, and has its output kept. It never runs
beside itself, and up to four jobs run at once, so a long backup doesn't hold up the rest. `flywheel` also runs Python
scripts, build targets, commands and HTTP calls ([The local daemon](docs/guides/local-daemon.md)).

<br>

## Features

<table>
<tr>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-transaction.svg" alt="" width="36" height="36">

**[Transactional enqueue](docs/DATABASE.md#enqueueing-in-your-transaction)**<br>
A job on your transaction exists only if it commits.

</td>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-retry.svg" alt="" width="36" height="36">

**[Retries and timeouts](docs/guides/workers-and-concurrency.md)**<br>
Backoff with jitter, time limits, and an expiry for work that is worthless late.

</td>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-recovery.svg" alt="" width="36" height="36">

**[Crash recovery](docs/guides/leases-and-cancellation.md)**<br>
A dead process's jobs go back in the queue.

</td>
</tr>
<tr>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-schedule.svg" alt="" width="36" height="36">

**[Schedules](docs/guides/periodic-jobs.md)**<br>
Cron or interval, with overlap and catch-up rules.

</td>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-unique.svg" alt="" width="36" height="36">

**[Unique jobs](docs/COOKBOOK.md)**<br>
One job ever, or one live job per customer.

</td>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-limits.svg" alt="" width="36" height="36">

**[Limits per customer](docs/guides/limits-and-admission.md)**<br>
Two at once each, or ten a second per API key, across the fleet.

</td>
</tr>
<tr>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-batches.svg" alt="" width="36" height="36">

**[What runs next](docs/guides/what-runs-next.md)**<br>
Undo a job that failed, or go on when a whole batch is done.

</td>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-controls.svg" alt="" width="36" height="36">

**[Job controls](docs/guides/job-controls.md)**<br>
Pause, cancel, retry or restore, with a record of who and why.

</td>
<td width="33%" valign="top">
<img src=".github/IMAGES/icon-observe.svg" alt="" width="36" height="36">

**[Metrics and tracing](docs/guides/observability.md)**<br>
Prometheus, OpenTelemetry, and stats in SQL.

</td>
</tr>
</table>

<details>
<summary><b>The full list</b></summary>
<br>

**Enqueue**

- **Transactional enqueue** — insert a job on your own pgx, `database/sql` or ORM transaction, and it exists if and only if that transaction commits ([Database layers](docs/DATABASE.md#enqueueing-in-your-transaction))
- **Deduplication** — unique keys allow one job ever, or one live job per subject, and a collision names the job holding the key ([Cookbook](docs/COOKBOOK.md))
- **Bulk enqueue** — `InsertMany` writes many jobs in bounded chunks, with the same keys and transactions ([Enqueueing](docs/guides/enqueueing.md#bulk-enqueue-and-the-follow-up-ceiling))
- **Batches** — `InsertBatch` inserts many jobs, and one that runs after them all, in your transaction, and gives you one id to follow, cancel or replay them by ([Start a batch](docs/guides/what-runs-next.md#start-a-batch-from-anywhere))
- **Waiting on a job** — `WaitForJob` blocks until a job finishes, bounded by your context ([Enqueueing](docs/guides/enqueueing.md#waiting-on-a-job))
- **Priorities, delays, tags and metadata** — set per insert; an insert hook can stamp every job ([Enqueueing](docs/guides/enqueueing.md))
- **Jobs that expire** — a job, or every job of a kind, says how late it may start. After an outage the stale ones are dropped instead of run, and a job of yours can follow each ([Jobs that expire](docs/guides/expiring-jobs.md))

**Run**

- **Typed workers** — a plain function, or a generic `Worker[A]`, receives decoded, typed arguments ([Registering a worker](docs/guides/workers-and-concurrency.md#registering-a-worker))
- **One-call lifecycle** — a `Node` runs the runners, the scheduler, and an optional health and metrics server; runners can join and leave while it runs ([Nodes and queues](docs/guides/nodes-and-queues.md))
- **Clean stops** — a process that stops lets its jobs finish, and hands the ones that can't back to the queue at once, with no attempt spent ([Stopping and draining](docs/guides/workers-and-concurrency.md#stopping-and-draining))
- **Bounded concurrency** — each runner keeps up to `Concurrency` jobs in flight, and one slow job never holds up the others ([Workers and concurrency](docs/guides/workers-and-concurrency.md))
- **Retries and timeouts** — exponential backoff with jitter, per-job and per-kind timeouts, and errors that discard, snooze or cancel a job ([What an error does](docs/guides/workers-and-concurrency.md#what-an-error-does-to-a-job))
- **Crash recovery** — a heartbeat holds each job's lease, and the jobs of a dead process are reclaimed ([Leases and cancellation](docs/guides/leases-and-cancellation.md))
- **Safe side effects** — `CompleteTx` commits a worker's writes and its job's completion together, and `Job.EffectKey` is an idempotency key that survives retries ([Cookbook](docs/COOKBOOK.md#5a-make-an-external-call-happen-once--jobeffectkey))
- **Self-describing kinds** — a worker declares its jobs' default queue, retries, timeout, expiry and limit, and what follows them, documents its arguments, and can refuse bad ones at enqueue; a rolling deploy defers a kind the old release lacks ([Deploys and job kinds](docs/guides/deploys-and-kinds.md))
- **What runs next** — a job names the one that undoes it when it fails for good, or goes on when it succeeds, and a worker can split its work into child jobs and name what follows them all. It is enqueued in the transaction that ends the job, also when its process was killed ([What runs next](docs/guides/what-runs-next.md))
- **Schedules** — cron or interval schedules declared in code and changed without a restart, with overlap and catch-up policies; a daily cron runs once a day through clock changes, and any number of schedulers elect one leader ([Periodic jobs](docs/guides/periodic-jobs.md))
- **Limits** — a rule says how many jobs of one customer, or of one API key, run at once and how fast they start, across every process and queue. Change it while the fleet runs, and see who waits ([Limits](docs/guides/limits-and-admission.md))
- **Routing** — executor classes route jobs to pools of processes ([Executors](docs/guides/executors-and-middleware.md))
- **Fast pick-up** — runners poll, and an optional hub wakes them as soon as work commits, across processes with PostgreSQL's `LISTEN`/`NOTIFY` ([Faster pick-up](docs/guides/nodes-and-queues.md#faster-pick-up-with-listennotify))
- **Ready-made workers** — `ExecWorker`, `ShellWorker`, `PythonWorker`, `MageWorker` and `HTTPWorker` need no job-specific Go ([Ready-made workers](docs/guides/workers-and-concurrency.md#ready-made-workers))
- **Secrets stay out of the database** — a job names a password or a token, the ready-made workers read it when the job runs, and what a command prints is masked ([Secrets](docs/guides/local-daemon.md#secrets))
- **Test helpers** — in an ordinary Go test, check what your code enqueued, run a job the way your runner would, and move time to its retry or its schedule without sleeping ([Testing your jobs](docs/guides/testing.md))

**Operate**

- **A record of every attempt** — outcome, timing, queue wait, cost, output and error, with optional progress reports and captured log lines ([Run output](docs/guides/run-output-and-logs.md))
- **Metrics and tracing** — Prometheus and `slog` observers, worker middleware, and an [OpenTelemetry package](flywheelotel/README.md) that traces a job from the request that enqueued it ([Observability](docs/guides/observability.md))
- **Statistics** — success rates, duration percentiles, error groups and regression alerts from hourly rollups that outlive the jobs ([Building dashboards](docs/INTEGRATING.md))
- **Controls** — retry, cancel, pause, reschedule, reprioritize, delete, restore and purge one job, or most of these for every job a filter matches; pause or cap a queue; change a limit; drain a node. Each change records who made it and why ([Job controls](docs/guides/job-controls.md))
- **Operator API** — the reads and controls as JSON over HTTP, with an OpenAPI document, behind your own sign-in ([Operator API](docs/guides/operator-api.md))
- **CLI** — `flywheel` runs the daemon, which takes a changed config without a restart, and inspects and controls any flywheel database ([CLI](cmd/flywheel/README.md), [Reloading](docs/guides/local-daemon.md#reloading))
- **Retention and schema tools** — bounded cleanup with rules per kind and state, and a schema you install with `Migrate` or export to your own migration tool ([Retention](docs/guides/scheduler-and-retention.md#retention), [Schema setup](docs/guides/schema-setup.md))

</details>

<br>

## See it run

This receipt failed once, was retried, and went through. The `flywheel` command shows both attempts, for any flywheel
database:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/IMAGES/cli-dark.svg">
  <img src=".github/IMAGES/cli-light.svg" alt="The flywheel command lists five jobs with their states, then shows one job whose first attempt failed and whose second succeeded." width="830">
</picture>

When a worker's process dies, the scheduler returns its jobs to the queue:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset=".github/IMAGES/crash-recovery-dark.svg">
  <img src=".github/IMAGES/crash-recovery-light.svg" alt="Worker A runs a job and its process dies. The lease runs out, the scheduler requeues the job, and worker B finishes it on the second attempt." width="830">
</picture>

<br>

## Numbers

<table>
<tr>
<td align="center" valign="top" width="33%">

### 0.96 ms

median time to claim work

</td>
<td align="center" valign="top" width="33%">

### 9,500 jobs/s

through 4 runners of 8 workers

</td>
<td align="center" valign="top" width="33%">

### 95 %

of slots busy, though one job in ten is 20 times slower

</td>
</tr>
</table>

From a developer laptop that also ran the database, PostgreSQL 17. The first two come from draining 100,000 jobs that do no work.
[The benchmarks](docs/BENCHMARKS.md) have the environment and the command behind each number, and
[Tuning](docs/TUNING.md) has how to size your own.

<br>

## Look elsewhere if

- **You need a web UI.** There is a [JSON operator API](docs/guides/operator-api.md) to build one on, and a
  [Grafana dashboard](docs/dashboards/README.md), but no pages to click.
- **You need a workflow engine,** where you draw a graph of steps and watch it run. A job can name
  [what runs when it succeeds, when it fails, or when its children are done](docs/guides/what-runs-next.md), and that is
  as far as it goes.
- **Your workers are in another language.** The daemon runs them as commands, but the runtime is a Go library.
- **You are streaming events,** or need more jobs per second than your database can write.

<br>

## Guides

<table>
<tr>
<td width="33%" valign="top">

**Start**

- [Schema setup](docs/guides/schema-setup.md)
- [The local daemon](docs/guides/local-daemon.md)
- [The exactly-once contract](docs/CONTRACT.md)
- [Database layers and ORMs](docs/DATABASE.md)
- [The `flywheel` command](cmd/flywheel/README.md)
- [Seven example programs](docs/README.md#examples)

</td>
<td width="33%" valign="top">

**Build**

- [Enqueueing](docs/guides/enqueueing.md)
- [Jobs that expire](docs/guides/expiring-jobs.md)
- [Cookbook](docs/COOKBOOK.md)
- [Workers and concurrency](docs/guides/workers-and-concurrency.md)
- [Limits](docs/guides/limits-and-admission.md)
- [Deploys and job kinds](docs/guides/deploys-and-kinds.md)
- [Leases and cancellation](docs/guides/leases-and-cancellation.md)
- [Run output, progress, and logs](docs/guides/run-output-and-logs.md)
- [What runs next](docs/guides/what-runs-next.md)
- <a name="declared-periodics"></a><a name="overlap-and-catch-up"></a>[Periodic jobs](docs/guides/periodic-jobs.md)
- [Executors and middleware](docs/guides/executors-and-middleware.md)
- [Testing your jobs](docs/guides/testing.md)

</td>
<td width="33%" valign="top">

**Operate**

- [Observability](docs/guides/observability.md)
- [OpenTelemetry](flywheelotel/README.md)
- [Finding jobs](docs/guides/finding-jobs.md)
- [Job controls](docs/guides/job-controls.md)
- [Replaying work](docs/guides/replay.md)
- [Nodes and queues](docs/guides/nodes-and-queues.md)
- <a name="one-leader-however-many-schedulers"></a><a name="everything-is-bounded"></a><a name="retention"></a><a name="the-queue-health-heartbeat"></a>[The scheduler and retention](docs/guides/scheduler-and-retention.md)
- [Operator API](docs/guides/operator-api.md)
- [Runbook](docs/RUNBOOK.md)
- [Upgrading](docs/UPGRADING.md)

</td>
</tr>
</table>

**[All documentation](docs/README.md)** lists every page by what you are trying to do.

<br>

## Contributing

Issues and pull requests are welcome: start with the [contributing guide](.github/CONTRIBUTING.md),
[how to work on the repository](docs/DEVELOPING.md) and the [code of conduct](.github/CODE_OF_CONDUCT.md). Report a vulnerability through the
[security policy](.github/SECURITY.md). AI assistants follow [the same rules as everyone](.github/AGENTS.md).

If flywheel saves you a pager alert,
[star the repository](https://github.com/mrz1836/go-flywheel/stargazers). It helps others find it.

<br>

<div align="center">

<a href="https://github.com/mrz1836"><img src="https://images.weserv.nl/?url=github.com/mrz1836.png&w=256&h=256&fit=cover&mask=circle&output=png" alt="Mr. Z" width="128" height="128"></a>

## Built by [Mr. Z](https://github.com/mrz1836)

Software engineer and open-source builder. Go, DevOps and bitcoin.

<a href="https://github.com/mrz1836"><img src="https://img.shields.io/github/followers/mrz1836?style=for-the-badge&logo=github&label=Follow&color=1D5BFF" alt="Follow on GitHub"></a>
<a href="https://github.com/sponsors/mrz1836"><img src="https://img.shields.io/badge/Sponsor-1D5BFF?style=for-the-badge&logo=githubsponsors&logoColor=white" alt="Sponsor"></a>
<a href="https://mrz1818.com/?tab=tips&utm_source=github&utm_medium=sponsor-link&utm_campaign=go-flywheel&utm_term=go-flywheel&utm_content=go-flywheel"><img src="https://img.shields.io/badge/Tip-1D5BFF?style=for-the-badge&logo=bitcoin&logoColor=white" alt="Tip in bitcoin"></a>
<a href="https://x.com/mrz1818"><img src="https://img.shields.io/badge/mrz1818-1D5BFF?style=for-the-badge&logo=x&logoColor=white" alt="Follow on X"></a>
<a href="https://mrz1818.com"><img src="https://img.shields.io/badge/mrz1818.com-1D5BFF?style=for-the-badge&logo=googlechrome&logoColor=white" alt="Website"></a>

<br>

**This project runs on more of Mr. Z's work**

<table>
<tr>
<td align="center" width="33%">
<a href="https://github.com/mrz1836/mage-x"><img src="https://raw.githubusercontent.com/mrz1836/mage-x/master/.github/images/share-image.png" alt="mage-x" width="250"></a><br>
builds it
</td>
<td align="center" width="33%">
<a href="https://github.com/mrz1836/go-fortress"><img src="https://raw.githubusercontent.com/mrz1836/go-fortress/master/.github/IMAGES/share-image.png" alt="go-fortress" width="250"></a><br>
tests and ships it
</td>
<td align="center" width="33%">
<a href="https://github.com/mrz1836/go-pre-commit"><img src="https://raw.githubusercontent.com/mrz1836/go-pre-commit/master/.github/images/share-image.png" alt="go-pre-commit" width="250"></a><br>
checks every commit
</td>
</tr>
</table>

<sub>[MIT licensed](LICENSE). The Go gopher on the social cards was designed by
[Renee French](https://reneefrench.blogspot.com/) and is used under
[CC BY 4.0](https://creativecommons.org/licenses/by/4.0/).<br>
The lettering in the pictures is Inter and JetBrains Mono, under the
[SIL Open Font License](internal/brand/OFL.txt).</sub>

</div>
