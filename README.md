<div align="center">

# 🎡&nbsp;&nbsp;go-flywheel

**Durable background jobs for Go, backed by PostgreSQL or SQLite**

<br/>

<a href="https://github.com/mrz1836/go-flywheel/releases"><img src="https://img.shields.io/github/release-pre/mrz1836/go-flywheel?include_prereleases&style=flat-square&logo=github&color=black" alt="Release"></a>
<a href="https://golang.org/"><img src="https://img.shields.io/github/go-mod/go-version/mrz1836/go-flywheel?style=flat-square&logo=go&color=00ADD8" alt="Go Version"></a>
<a href="https://github.com/mrz1836/go-flywheel/blob/master/LICENSE"><img src="https://img.shields.io/github/license/mrz1836/go-flywheel?style=flat-square&color=blue" alt="License"></a>

<br/>

<table align="center" border="0">
  <tr>
    <td align="right">
       <code>CI / CD</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://github.com/mrz1836/go-flywheel/actions"><img src="https://img.shields.io/github/actions/workflow/status/mrz1836/go-flywheel/fortress.yml?branch=master&label=build&logo=github&style=flat-square" alt="Build"></a>
       <a href="https://github.com/mrz1836/go-flywheel/actions"><img src="https://img.shields.io/github/last-commit/mrz1836/go-flywheel?style=flat-square&logo=git&logoColor=white&label=last%20update" alt="Last Commit"></a>
    </td>
    <td align="right">
       &nbsp;&nbsp;&nbsp;&nbsp; <code>Quality</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://codecov.io/gh/mrz1836/go-flywheel"><img src="https://codecov.io/gh/mrz1836/go-flywheel/branch/master/graph/badge.svg?style=flat-square" alt="Coverage"></a>
    </td>
  </tr>

  <tr>
    <td align="right">
       <code>Security</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://scorecard.dev/viewer/?uri=github.com/mrz1836/go-flywheel"><img src="https://api.scorecard.dev/projects/github.com/mrz1836/go-flywheel/badge?style=flat-square" alt="Scorecard"></a>
       <a href=".github/SECURITY.md"><img src="https://img.shields.io/badge/policy-active-success?style=flat-square&logo=security&logoColor=white" alt="Security"></a>
    </td>
    <td align="right">
       &nbsp;&nbsp;&nbsp;&nbsp; <code>Community</code> &nbsp;&nbsp;
    </td>
    <td align="left">
       <a href="https://github.com/mrz1836/go-flywheel/graphs/contributors"><img src="https://img.shields.io/github/contributors/mrz1836/go-flywheel?style=flat-square&color=orange" alt="Contributors"></a>
       <a href="https://mrz1818.com/"><img src="https://img.shields.io/badge/donate-bitcoin-ff9900?style=flat-square&logo=bitcoin" alt="Bitcoin"></a>
    </td>
  </tr>
</table>

</div>

<br/>
<br/>

<div align="center">

### <code>Project Navigation</code>

</div>

<table align="center">
  <tr>
    <td align="center" width="33%">
       📦&nbsp;<a href="#-installation"><code>Installation</code></a>
    </td>
    <td align="center" width="33%">
       🚀&nbsp;<a href="#-quick-start"><code>Quick&nbsp;start</code></a>
    </td>
    <td align="center" width="33%">
       📖&nbsp;<a href="#-guides"><code>Guides</code></a>
    </td>
  </tr>
  <tr>
    <td align="center">
       🧪&nbsp;<a href="#-examples--tests"><code>Examples&nbsp;&&nbsp;Tests</code></a>
    </td>
    <td align="center">
       📚&nbsp;<a href="#-documentation"><code>Documentation</code></a>
    </td>
    <td align="center">
       ⚡&nbsp;<a href="#-benchmarks"><code>Benchmarks</code></a>
    </td>
  </tr>
  <tr>
    <td align="center">
       🤝&nbsp;<a href="#-contributing"><code>Contributing</code></a>
    </td>
    <td align="center">
      🛠️&nbsp;<a href="#-code-standards"><code>Code&nbsp;Standards</code></a>
    </td>
    <td align="center">
      🤖&nbsp;<a href="#-ai-usage--assistant-guidelines"><code>AI&nbsp;Usage</code></a>
    </td>
  </tr>
  <tr>
    <td align="center">
       👥&nbsp;<a href="#-maintainers"><code>Maintainers</code></a>
    </td>
    <td align="center">
       ⚖️&nbsp;<a href="#-license"><code>License</code></a>
    </td>
    <td align="center">
    </td>
  </tr>
</table>
<br/>

## 🧩 About

**go-flywheel** is a durable **job runtime** for Go. It turns a PostgreSQL or SQLite database into a reliable
work queue with typed workers, a scheduler, automatic retries, and an audit record of every attempt. There is
no Redis, broker, or job server to operate. Jobs live in the same database as your data, so enqueueing one can
be part of the transaction that writes the rest.

There are two ways to use it:

- **Embed it.** Define a worker, wire a `Node`, and your own process runs the jobs
  ([Quick start](#-quick-start)).
- **Run the daemon.** The [`flywheel` CLI](cmd/flywheel/README.md) replaces cron: it runs shell scripts, Python
  scripts, magex/mage targets, commands and HTTP calls from a config file, with no Go of your own
  ([The local daemon](docs/guides/local-daemon.md)).

### When to use it

| A good fit | Look elsewhere |
|---|---|
| Work that is slow, flaky, or costly, and must not be lost: API and model calls, emails, reports, imports | Work that must finish before the caller continues |
| Jobs that must exist if and only if your own database write commits | A database other than PostgreSQL or SQLite |
| Scheduled work that needs retries and a history | Workers written in other languages: the daemon can run them as commands, but the runtime is a Go library |
| Teams that would rather operate one database than a database and a broker | Streaming or fan-out messaging, or more jobs per second than your database can write ([Benchmarks](#-benchmarks)) |

A worker can run more than once for the same job: a process can die after the work is done and before that is
recorded. The runtime moves a job's *state* forward exactly once, and gives a worker what it needs to make its
*side effects* safe to repeat. [The exactly-once contract](docs/CONTRACT.md) says precisely what is guaranteed.

### Features

**Enqueue**

- **Transactional enqueue** — insert a job on your own pgx, `database/sql` or ORM transaction, and it exists if and only if that transaction commits ([Database layers](docs/DATABASE.md#enqueueing-in-your-transaction))
- **Deduplication** — unique keys allow one job ever, or one live job per subject, and a collision names the job holding the key ([Cookbook](docs/COOKBOOK.md))
- **Bulk enqueue** — `InsertMany` writes a batch in bounded chunks, with the same keys and transactions ([Enqueueing](docs/guides/enqueueing.md#bulk-enqueue-and-the-follow-up-ceiling))
- **Waiting on a job** — `WaitForJob` blocks until a job finishes, bounded by your context ([Enqueueing](docs/guides/enqueueing.md#waiting-on-a-job))
- **Priorities, delays, tags and metadata** — set per insert; an insert hook can stamp every job ([Enqueueing](docs/guides/enqueueing.md))

**Run**

- **Typed workers** — a generic `Worker[A]` receives decoded, typed arguments
- **One-call lifecycle** — a `Node` runs the runners, the scheduler, and an optional health and metrics server, and drains on shutdown; runners can join and leave while it runs ([Nodes and queues](docs/guides/nodes-and-queues.md))
- **Bounded concurrency** — each runner keeps up to `Concurrency` jobs in flight, and one slow job never holds up the others ([Workers and concurrency](docs/guides/workers-and-concurrency.md))
- **Retries and timeouts** — exponential backoff with jitter, per-job and per-kind timeouts, and errors that discard, snooze or cancel a job ([What an error does](docs/guides/workers-and-concurrency.md#what-an-error-does-to-a-job))
- **Crash recovery** — a heartbeat holds each job's lease, and the jobs of a dead process are reclaimed ([Leases and cancellation](docs/guides/leases-and-cancellation.md))
- **Safe side effects** — `CompleteTx` commits a worker's writes and its job's completion together, and `Job.EffectKey` is an idempotency key that survives retries ([Cookbook](docs/COOKBOOK.md#5a-make-an-external-call-happen-once--jobeffectkey))
- **Self-describing kinds** — a worker declares its default queue, retries and timeout, documents its arguments, and can refuse bad ones at enqueue; a rolling deploy defers a kind the old release lacks ([Deploys and job kinds](docs/guides/deploys-and-kinds.md))
- **Follow-ups and barriers** — a worker returns child jobs that are enqueued with its result, and a continuation runs once they all finish ([Batches and barriers](docs/guides/batches-and-barriers.md))
- **Schedules** — cron or interval schedules declared in code, with overlap and catch-up policies; any number of schedulers elect one leader ([Periodic jobs](docs/guides/periodic-jobs.md))
- **Routing and limits** — executor classes route jobs to pools of processes, and rate and concurrency limiters, in process or shared through the database, hold work back before it is claimed ([Executors](docs/guides/executors-and-middleware.md), [Limits](docs/guides/limits-and-admission.md))
- **Fast pick-up** — runners poll, and an optional hub wakes them as soon as work commits, across processes with PostgreSQL's `LISTEN`/`NOTIFY` ([Faster pick-up](docs/guides/nodes-and-queues.md#faster-pick-up-with-listennotify))
- **Ready-made workers** — `ExecWorker`, `ShellWorker`, `PythonWorker`, `MageWorker` and `HTTPWorker` need no job-specific Go ([workers/](workers))

**Operate**

- **A record of every attempt** — outcome, timing, queue wait, cost, output and error, with optional progress reports and captured log lines ([Run output](docs/guides/run-output-and-logs.md))
- **Metrics and tracing** — Prometheus and `slog` observers, worker middleware, and an [OpenTelemetry package](flywheelotel/README.md) that traces a job from the request that enqueued it ([Observability](docs/guides/observability.md))
- **Statistics** — success rates, duration percentiles, error groups and regression alerts from hourly rollups that outlive the jobs ([Building dashboards](docs/INTEGRATING.md))
- **Controls** — retry, cancel, pause, reschedule, reprioritize, delete, restore and purge one job, or most of these for every job a filter matches; pause or cap a queue; drain a node. Each change records who made it and why ([Job controls](docs/guides/job-controls.md))
- **Operator API** — the reads and controls as JSON over HTTP, with an OpenAPI document, behind your own sign-in ([Operator API](docs/guides/operator-api.md))
- **CLI** — `flywheel` runs the daemon and inspects and controls any flywheel database ([CLI](cmd/flywheel/README.md))
- **Retention and schema tools** — bounded cleanup with rules per kind and state, and a schema you install with `Migrate` or export to your own migration tool ([Retention](docs/guides/scheduler-and-retention.md#retention), [Schema setup](docs/guides/schema-setup.md))

<br/>

## 📦 Installation

```shell script
go get github.com/mrz1836/go-flywheel@latest
```

**Requirements:**

- **Go** 1.26 or later.
- **A database:** PostgreSQL 18, the version CI tests, or SQLite 3.35 or later. SQLite suits one process that
  runs one job at a time. Use PostgreSQL to run jobs concurrently or in several processes.
- **A driver,** which your program imports: [pgx](https://github.com/jackc/pgx) for PostgreSQL, used directly or
  through `database/sql`, or a `database/sql` driver for SQLite, as in the quick start.

[Compatibility](docs/COMPATIBILITY.md#supported-versions) has the support policy. To install the command-line
daemon instead, see the [CLI's install steps](cmd/flywheel/README.md#install).

<br/>

## 🚀 Quick start

This program enqueues one job and runs it: a call to a language model, which is slow, metered, and sometimes
rate-limited. It has three parts: **① define the work, ② enqueue it, and ③ run a `Node` that processes it.**
Save it as `main.go` in an empty directory:

```go
package main

import (
	"context"
	"database/sql"
	"log"
	"os/signal"
	"syscall"

	_ "github.com/glebarez/go-sqlite" // a pure-Go SQLite driver: no cgo
	flywheel "github.com/mrz1836/go-flywheel"
)

// ① Define the work: typed arguments, and the worker that handles them.

// SummarizeDoc is the job's arguments, stored as JSON.
type SummarizeDoc struct {
	DocID string `json:"doc_id"`
}

// Kind names the worker these arguments are for.
func (SummarizeDoc) Kind() string { return "summarize_doc" }

// Summarizer is the worker. Its fields hold what the work needs, such as a client.
type Summarizer struct{}

// Kind names the jobs this worker handles.
func (Summarizer) Kind() string { return "summarize_doc" }

// Work runs one attempt. An error is retried with backoff.
func (Summarizer) Work(ctx context.Context, job *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
	summary, costMicros, err := callModel(ctx, job.Args.DocID)
	if err != nil {
		return flywheel.Result{}, err
	}
	job.Logger.InfoContext(ctx, "summarized", "doc_id", job.Args.DocID)
	return flywheel.Result{Output: summary, CostMicros: costMicros}, nil // stored with this attempt
}

// callModel stands in for a call to a model provider.
func callModel(_ context.Context, docID string) (summary string, costMicros int64, err error) {
	return "Summary of document " + docID, 1_200, nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sqlDB, err := sql.Open("sqlite", "file:flywheel.db?_pragma=journal_mode(WAL)"+
		"&_pragma=busy_timeout(5000)&_pragma=foreign_keys(1)&_txlock=immediate")
	if err != nil {
		return err
	}
	defer func() { _ = sqlDB.Close() }()
	sqlDB.SetMaxOpenConns(1) // SQLite has one writer

	db := flywheel.WrapSQL(sqlDB) // the executor every call takes
	if err = flywheel.Migrate(ctx, db); err != nil { // create or upgrade flywheel's tables
		return err
	}

	// ② Enqueue the work. Insert returns as soon as the job is stored.
	client := flywheel.NewClient(db)
	if _, err = flywheel.Insert(ctx, client, SummarizeDoc{DocID: "42"}, flywheel.InsertOpts{}); err != nil {
		return err
	}

	// ③ Run a Node. It claims jobs and runs their workers until Ctrl+C, then
	// waits for the jobs in flight.
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, Summarizer{})
	driver, err := flywheel.NewSQLiteDriver(db)
	if err != nil {
		return err
	}
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Driver: driver, Registry: registry,
			Queues: []string{"default"}, Concurrency: 1, ClaimAnyClass: true,
		}},
	})
	if err != nil {
		return err
	}
	return node.Run(ctx)
}
```

Then run it, and stop it with Ctrl+C once it logs `summarized`:

```shell script
go mod init example.com/quickstart
go mod tidy
go run .
```

The job, its one attempt, the summary and the cost are now in `flywheel.db`. With the
[CLI](cmd/flywheel/README.md) installed, look at them:

```shell script
echo 'db: {sqlite: flywheel.db}' > flywheel.yaml
flywheel jobs ls
flywheel jobs inspect <job-id>
```

**Where to go next:**

- **On PostgreSQL,** wrap a pgx pool, `db := pgxexec.Wrap(pool)`, use `flywheel.NewPostgresDriver(db)`, and raise
  `Concurrency`. On an ORM, wrap the `*sql.DB` under it with `flywheel.WrapSQL`
  ([Using an ORM](docs/DATABASE.md#using-an-orm)).
- **Before you share a database** with your application's own tables, read
  [Schema setup](docs/guides/schema-setup.md): `Migrate` is for a database that is the runtime's alone.
- **Before you write a worker with side effects,** read [The exactly-once contract](docs/CONTRACT.md).
- **Set `NodeConfig.Scheduler` in production,** on at least one node. It recovers the jobs of a crashed process,
  and runs your [schedules](docs/guides/periodic-jobs.md) and
  [retention](docs/guides/scheduler-and-retention.md).

<br/>

## 📖 Guides

Each guide covers one topic.

| Guide | What it covers |
|---|---|
| **Start** | |
| [Schema setup](docs/guides/schema-setup.md) | The two ways to install the tables and indexes, and how to pick one |
| [The local daemon](docs/guides/local-daemon.md) | Replacing cron with durable jobs from a config file, no Go needed |
| **Build** | |
| [Enqueueing](docs/guides/enqueueing.md) | Tags and metadata, bulk enqueue, waiting on a job |
| [Workers and concurrency](docs/guides/workers-and-concurrency.md) | Slots and claims, backoff, retries, stopping without losing work |
| [Deploys and job kinds](docs/guides/deploys-and-kinds.md) | Rolling out a new kind, describing kinds, worker defaults |
| [Leases and cancellation](docs/guides/leases-and-cancellation.md) | Crash recovery, the heartbeat and the fence, stopping a running job |
| [Run output, progress, and logs](docs/guides/run-output-and-logs.md) | What each attempt records |
| [Batches and barriers](docs/guides/batches-and-barriers.md) | Fan-out progress and controls, the fan-in continuation, fairness |
| <a name="declared-periodics"></a><a name="overlap-and-catch-up"></a>[Periodic jobs](docs/guides/periodic-jobs.md) | Declared periodics, pause and trigger, overlap and catch-up |
| [Executors and middleware](docs/guides/executors-and-middleware.md) | One registry across two processes, code around every attempt |
| **Operate** | |
| [Observability](docs/guides/observability.md) | Metrics, OpenTelemetry, stats, error groups, the finish feed |
| [Finding jobs](docs/guides/finding-jobs.md) | Filtered queries, capped counts, optional indexes |
| [Job controls](docs/guides/job-controls.md) | Changing one job or many, deleting and purging, the audit history |
| [Replaying work](docs/guides/replay.md) | Recovering failed work, and retry versus re-enqueue |
| [Limits and admission](docs/guides/limits-and-admission.md) | Gating claims on a downstream, changing limits at runtime |
| [Nodes and queues](docs/guides/nodes-and-queues.md) | The fleet, queue pause, runners added at runtime, wake-ups |
| <a name="one-leader-however-many-schedulers"></a><a name="everything-is-bounded"></a><a name="retention"></a><a name="the-queue-health-heartbeat"></a>[The scheduler and retention](docs/guides/scheduler-and-retention.md) | Leader election, bounded maintenance, retention, the queue-health line |
| [Operator API](docs/guides/operator-api.md) | The reads and controls as JSON over HTTP |

<br/>

## 📚 Documentation

- **Index** – Every page, grouped by what you are trying to do, in [`docs/README.md`](docs/README.md)
- **API Reference** – The godoc at [pkg.go.dev/github.com/mrz1836/go-flywheel](https://pkg.go.dev/github.com/mrz1836/go-flywheel)
- **Contract** – What the runtime guarantees, and what it does not, in [`docs/CONTRACT.md`](docs/CONTRACT.md)
- **Database layers** – Executors, enqueueing in your transaction, ORMs, and the schema files in [`docs/DATABASE.md`](docs/DATABASE.md)
- **Cookbook** – Recipes for deduplication, joining a job in flight, and safe side effects in [`docs/COOKBOOK.md`](docs/COOKBOOK.md)
- **Integrating** – Dashboards and platforms on the runtime's data, the operator API's routes, and database upgrades in [`docs/INTEGRATING.md`](docs/INTEGRATING.md)
- **CLI** – Every command and the config file in [`cmd/flywheel/README.md`](cmd/flywheel/README.md)
- **OpenTelemetry** – Traces, attempt metrics and queue gauges in [`flywheelotel/README.md`](flywheelotel/README.md)
- **Runbook** – What to do when a signal moves in [`docs/RUNBOOK.md`](docs/RUNBOOK.md)
- **Tuning** – Sizing each setting from measured numbers in [`docs/TUNING.md`](docs/TUNING.md)
- **Dashboards** – A Grafana dashboard to import in [`docs/dashboards/`](docs/dashboards/README.md)
- **Benchmarks** – The measurements, their environment, and how to repeat them in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)
- **Upgrading** – The code, config and database changes an upgrade needs in [`docs/UPGRADING.md`](docs/UPGRADING.md)
- **Compatibility** – What a release may change, and the supported versions, in [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md)

<br/>

<details>
<summary><strong><code>Repository Features</code></strong></summary>
<br/>

This repository includes 24 built-in features covering CI/CD, security, code quality, developer experience, and community tooling.

**[View the full Repository Features list →](.github/docs/repository-features.md)**

</details>

<details>
<summary><strong><code>Library Deployment</code></strong></summary>
<br/>

This project uses [goreleaser](https://github.com/goreleaser/goreleaser) for streamlined binary and library deployment to GitHub. To get started, install it via:

```bash
brew install goreleaser
```

The release process is defined in the [.goreleaser.yml](.goreleaser.yml) configuration file.

Then create and push a new Git tag using:

```bash
magex version:bump bump=patch branch=master push
```

The tag starts the release workflow, which builds the binaries and publishes them with their checksums.

</details>

<details>
<summary><strong><code>Pre-commit Hooks</code></strong></summary>
<br/>

Set up go-pre-commit to run the same formatting, linting, and tests defined in [AGENTS.md](.github/AGENTS.md) before every commit:

```bash
go install github.com/mrz1836/go-pre-commit/cmd/go-pre-commit@latest
go-pre-commit install
```

The system is configured via modular env files in [`.github/env/`](.github/env/README.md). See the [go-pre-commit documentation](https://github.com/mrz1836/go-pre-commit) for details.

</details>

<details>
<summary><strong><code>GitHub Workflows</code></strong></summary>
<br/>

All workflows are driven by modular configuration in [`.github/env/`](.github/env/README.md) — no YAML editing required.

**[View all workflows and the control center →](.github/docs/workflows.md)**

</details>

<details>
<summary><strong><code>Updating Dependencies</code></strong></summary>
<br/>

To update all dependencies (Go modules, linters, and related tools), run:

```bash
magex deps:update
```

It updates the Go modules and the tools [MAGE-X](https://github.com/mrz1836/mage-x) manages in one step.

</details>

<details>
<summary><strong><code>Build Commands</code></strong></summary>
<br/>

The project builds with [MAGE-X](https://github.com/mrz1836/mage-x). Install it, then list its commands:

```bash script
go install github.com/mrz1836/mage-x/cmd/magex@latest
magex help
```

</details>

<br/>

## 🧪 Examples & Tests

Five complete programs live under [`examples/`](examples). Clone the repository and run one with
`go run ./examples/<name>`:

- **[`sqlite-quickstart`](examples/sqlite-quickstart)** — the smallest one: a worker, one enqueue, and a runner and scheduler over a local SQLite file.
- **[`exec-cron`](examples/exec-cron)** — a cron replacement: `ExecWorker` runs a shell command on an interval, with no job-specific Go.
- **[`local-tasks`](examples/local-tasks)** — a shell script, a Python script, and a magex/mage target run as durable jobs, with their output captured.
- **[`split-executors`](examples/split-executors)** — one registry across a long-running pool and a bounded, invocation-scoped one, routed by `ExecutorClass`.
- **[`dashboard-api`](examples/dashboard-api)** — the read routes of the operator API over an existing database, behind a bearer token.

**Testing your integration.** The [`flywheeltest`](flywheeltest) package opens an in-memory or file-backed SQLite
database, or an isolated PostgreSQL schema, with the runtime's tables installed. `WaitForJobState` waits for a
job, and fails at once when it ends in another state. If you write your own executor adapter,
[`flywheeltest/executortest`](flywheeltest/executortest) checks that it behaves like the built-in ones.

**Testing this repository.** The tests run on [GitHub Actions](https://github.com/mrz1836/go-flywheel/actions) with
[Go 1.26.x](https://go.dev/doc/go1.26) ([configuration](.github/workflows/fortress.yml)), and the integration
suite runs on PostgreSQL 18 ([configuration](.github/workflows/integration-postgres.yml)).

Run all tests (fast):

```bash script
magex test
```

Run all tests with race detector (slower):
```bash script
magex test:race
```

<br/>

## ⚡ Benchmarks

Run the Go benchmarks:

```bash script
magex bench
```

**[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)** has the runtime's measurements on real PostgreSQL, with the
environment and the command behind each number. The reports are committed under
[`docs/benchmarks/`](docs/benchmarks/).

These three size a deployment. Each comes from a 100,000-job run on a developer laptop that also ran the
database, so treat them as floors:

| | |
|---|---|
| **Claim p50 / p99** | 0.96 ms / 1.91 ms, served by an ordered index scan |
| **Drain throughput** | about 9,500 jobs/s with 4 runners of 8 workers, and no simulated work |
| **Slot utilization** | 95 % at `Concurrency: 8`, on a workload where 10 % of jobs run 20 times longer |

The last one matters most for real work: a slow job occupies one slot and does not stall the others, so the work
itself sets the throughput, not the dispatch loop.

A load harness in [`loadtest/`](loadtest/) measures the hot paths. It has its own build tag, so an ordinary
`go test ./...` leaves it out:

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"
go test -tags=loadtest -run='^$' -bench='BenchmarkClaim100k|BenchmarkEnqueue100k' -benchtime=1x ./loadtest/
```

<br/>

## 🛠️ Code Standards
Read the project's [code standards](.github/CODE_STANDARDS.md). [`docs/CONVENTIONS.md`](docs/CONVENTIONS.md) has
the patterns this library holds, such as message prefixes, error names and test layout.

<br/>

## 🤖 AI Usage & Assistant Guidelines
Read the [AI Usage & Assistant Guidelines](.github/tech-conventions/ai-compliance.md) for details on how AI is used in this project and how to interact with the AI assistants.

<br/>

## 👥 Maintainers
| [<img src="https://github.com/mrz1836.png" height="50" width="50" alt="MrZ" />](https://github.com/mrz1836) |
|:-----------------------------------------------------------------------------------------------------------:|
|                                      [MrZ](https://github.com/mrz1836)                                      |

<br/>

## 🤝 Contributing
View the [contributing guidelines](.github/CONTRIBUTING.md) and please follow the [code of conduct](.github/CODE_OF_CONDUCT.md).

### How can I help?
All kinds of contributions are welcome :raised_hands:!
The most basic way to show your support is to star :star2: the project, or to raise issues :speech_balloon:.
You can also support this project by [becoming a sponsor on GitHub](https://github.com/sponsors/mrz1836) :clap:
or by making a [**bitcoin donation**](https://mrz1818.com/?tab=tips&utm_source=github&utm_medium=sponsor-link&utm_campaign=go-flywheel&utm_term=go-flywheel&utm_content=go-flywheel) to ensure this journey continues indefinitely! :rocket:

[![Stars](https://img.shields.io/github/stars/mrz1836/go-flywheel?label=Please%20like%20us&style=social&v=2)](https://github.com/mrz1836/go-flywheel/stargazers)

<br/>

## 📝 License

[![License](https://img.shields.io/github/license/mrz1836/go-flywheel.svg?style=flat&v=1)](LICENSE)
