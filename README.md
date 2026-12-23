<div align="center">

# 🎡&nbsp;&nbsp;go-flywheel

**Durable, Postgres - and SQLite-backed job runtime for Go**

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

**go-flywheel** is a durable, database-backed **job runtime** for Go. It turns an ordinary
PostgreSQL or SQLite database into a reliable work queue with typed workers, a periodic
scheduler, automatic retries, and a complete per-run audit trail — no Redis, no broker, no
external job server to operate. Your jobs live in the same database as your data, so enqueuing
work can be transactional with the rest of your application.

Use it two ways: **embed** it in your app (define `Worker[A]` types, wire a `Node`, and let it
run the runner + scheduler + health server in ~10 lines), or **run it locally** as a daemon with
the [`flywheel` CLI](cmd/flywheel/README.md) — a drop-in cron replacement that runs your shell
scripts, Python scripts, magex/mage build tasks, and HTTP calls durably, with retries, backfill,
and a full audit trail.

The runtime is built from focused, composable pieces:

- **Typed workers** — generic `Worker[A]` interface, registered by `Kind()` ([registry.go](internal/core/registry.go))
- **One-call lifecycle** — `Node` runs N runners + the scheduler + an optional health/metrics server and drains cleanly on shutdown ([node.go](internal/node/node.go))
- **Bounded concurrency** — a runner keeps up to `Concurrency` jobs in flight, each slot refilling independently so one slow job never idles the rest; explicit `Stop`/`Drain` with an in-flight count ([runner.go](internal/core/runner.go))
- **Scheduler** — periodic / cron job enqueuing plus stuck-lease recovery; declare schedules in code with `SchedulerConfig.Periodics` (applied on start, re-created if deleted) or `UpsertPeriodic` ([scheduler.go](internal/core/scheduler.go), [schedule.go](internal/core/schedule.go))
- **Retries with backoff** — exponential backoff with jitter, overridable per worker; consecutive poll failures climb their own ladder so a failing database is not hammered ([runner.go](internal/core/runner.go))
- **Lease-based recovery** — orphaned, crashed jobs reclaimed via `leased_until` sweeps ([scheduler.go](internal/core/scheduler.go))
- **Worker timeouts** — per-job or per-kind execution deadlines that classify as a retryable timeout ([runner.go](internal/core/runner.go))
- **Per-run audit** — the `job_runs` table records every attempt: outcome, timing, queue wait, cost, and whether its claim was lost ([read.go](internal/core/read.go))
- **Job analytics for dashboards** — what is running now, what just finished, per-kind stats over any window, hourly and daily trends from rollups that outlive retention, and low-noise regression alerts ([docs/INTEGRATING.md](docs/INTEGRATING.md))
- **Idempotent enqueue** — `jobs_unique_key` partial unique index dedupes work, and a collision names the job holding the key ([client.go](internal/core/client.go))
- **Waiting on a job** — `WaitForJob` blocks until a job reaches a terminal state, polling with backoff under your deadline; joined with the job a collision names, a unit of work runs once for every caller that asks while it is in flight ([wait.go](internal/core/wait.go))
- **Outbox pattern** — enqueue on the caller's own transaction: pgx, `database/sql` or the `*sql.Tx` under an ORM's, for exactly-once side effects: set `InsertOpts.Exec` to it, wrapped (`pgxexec.Wrap(tx)`, `flywheel.WrapSQL(tx)`) ([docs/DATABASE.md](docs/DATABASE.md))
- **Wake-ups after commit** — a `Wakeups` hub wakes idle runners as soon as an insert, a follow-up, a reclaim, a retry, a resume or a periodic fire commits, instead of at their next poll: in the process on PostgreSQL and SQLite, and optionally through a PostgreSQL `NOTIFY` sent on a connection of its own, never inside your transaction, which a hub in another process that listens turns into a wake of its own runners, with polling underneath ([docs/TUNING.md](docs/TUNING.md#wake-ups))
- **Follow-up jobs (DAG)** — workers return child jobs that are enqueued atomically ([types.go](internal/core/types.go))
- **Bulk enqueue** — `InsertMany` writes N jobs in bounded, dialect-aware chunks, honoring the outbox transaction and per-row idempotency ([batch.go](internal/core/batch.go))
- **Free-form routing** — a `ExecutorClass` label routes jobs to executor pools; empty is the wildcard ([types.go](internal/core/types.go))
- **Pre-claim admission** — an optional `Limiter` gates a runner before it claims, keyed on an arbitrary downstream resource; a job that cannot run yet is never claimed, leased, or audited. Ships an in-process token bucket and a shared database-backed limiter ([limiter.go](internal/core/limiter.go), [limiter_db.go](internal/core/limiter_db.go))
- **Observability built in** — a dependency-free `Observer` seam with ready-made metrics, slog, and Prometheus adapters, queue-health/lag inspection, a `/metrics` endpoint, and `flywheel status` ([observer.go](internal/core/observer.go), [observers/](observers), [health.go](internal/core/health.go))
- **Worker middleware and tracing** — `RunnerConfig.Middleware` wraps every attempt with your own code, a span or a tenant context, and the [`flywheelotel`](flywheelotel) package traces a job from the request that enqueued it into its worker, with OpenTelemetry metrics and queue gauges ([middleware.go](internal/core/middleware.go))
- **Postgres + SQLite** — `FOR UPDATE SKIP LOCKED` and `BEGIN IMMEDIATE` drivers ([driver_postgres.go](internal/core/driver_postgres.go), [driver_sqlite.go](internal/core/driver_sqlite.go))
- **Generic workers** — ready-made `ExecWorker`, `ShellWorker`, `PythonWorker`, `MageWorker` (magex/mage), and `HTTPWorker` so local scripts and build tasks need no custom Go ([workers/](workers))

<br/>

## 📦 Installation

**go-flywheel** requires a [supported release of Go](https://golang.org/doc/devel/release.html#policy).
```shell script
go get -u github.com/mrz1836/go-flywheel
```

Get the [MAGE-X](https://github.com/mrz1836/mage-x) build tool for development:
```shell script
go install github.com/mrz1836/mage-x/cmd/magex@latest
```

<br/>

## 🚀 Quick start

A job runtime earns its keep when work is **slow, flaky, costly, or must-not-be-lost** —
which in 2026 describes almost every LLM and third-party API call your app makes. Blocking
a web request on a 30-second model call that might rate-limit is fragile; *enqueuing* that
call and letting flywheel run it in the background is durable. Each job is **retried** on
failure, **recovered** if the process crashes mid-run, and **audited** down to its
per-attempt cost.

It's three moving parts — **① define the work, ② enqueue it, ③ run a `Node` that processes it:**

```go
package main

import (
	"context"
	"database/sql"
	"os/signal"
	"syscall"

	_ "github.com/glebarez/go-sqlite" // pure-Go SQLite: no cgo, no C compiler
	flywheel "github.com/mrz1836/go-flywheel"
)

// ① Define the work: typed args + a worker that handles them.
//    The job here is "summarize a document with an LLM" — slow, metered, and
//    occasionally rate-limited, so you never want to run it inline or lose it.

type SummarizeDoc struct {
	DocID string `json:"doc_id"`
}

func (SummarizeDoc) Kind() string { return "summarize_doc" } // args name the kind they want

// Summarizer holds whatever the worker needs: a model client, DB handle, etc.
type Summarizer struct{}

func (Summarizer) Kind() string { return "summarize_doc" } // worker names the kind it handles

func (Summarizer) Work(ctx context.Context, job *flywheel.Job[SummarizeDoc]) (flywheel.Result, error) {
	summary, costMicros, err := callLLM(ctx, job.Args.DocID)
	if err != nil {
		return flywheel.Result{}, err // returning an error → automatic retry with backoff
	}
	return flywheel.Result{
		Output:     summary,    // recorded on this attempt's audit row
		CostMicros: costMicros, // track spend per attempt, no extra plumbing
	}, nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	sqlDB, _ := sql.Open("sqlite", "file:flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_txlock=immediate")
	sqlDB.SetMaxOpenConns(1)      // SQLite has one writer
	db := flywheel.WrapSQL(sqlDB) // the executor every call takes
	_ = flywheel.Migrate(ctx, db) // creates flywheel's tables and indexes

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, Summarizer{})

	// ② Enqueue work. Returns instantly — the caller never waits on the LLM.
	//    (Set InsertOpts.Exec to your own transaction, wrapped, to enqueue
	//    inside it.)
	_, _ = flywheel.Insert(ctx, flywheel.NewClient(db),
		SummarizeDoc{DocID: "42"}, flywheel.InsertOpts{})

	// ③ Run a Node: it claims jobs, runs your worker, retries failures, and
	//    drains cleanly on Ctrl+C. (SQLite runs one job at a time; point it at
	//    Postgres and raise Concurrency to run several at once.)
	driver, _ := flywheel.NewSQLiteDriver(db)
	node, _ := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: db, Driver: driver, Registry: reg,
			Queues: []string{"default"}, Concurrency: 1, ClaimAnyClass: true,
		}},
	})

	_ = node.Run(ctx) // blocks until Ctrl+C, then drains in-flight jobs
}

// callLLM stands in for your real model call (Anthropic, OpenAI, a local model…).
func callLLM(ctx context.Context, docID string) (summary string, costMicros int64, err error) {
	return "TL;DR of doc " + docID, 1_200, nil
}
```

That's a durable AI pipeline: enqueue returns instantly, the `Node` summarizes documents
in the background, a failed model call retries itself with backoff, and every attempt —
including what it cost — lands in the `job_runs` audit table. Need periodic or cron-style
runs too? Add a `Scheduler` to the `Node` and declare them in its `Periodics` (see
[Declared periodics](docs/guides/periodic-jobs.md#declared-periodics), and [`examples/`](examples) for the full set).

On PostgreSQL, open a pgx pool and wrap it instead: `db := pgxexec.Wrap(pool)`, with `pool` from
`pgxpool.New` and `NewPostgresDriver(db)` as the runner's driver. Already on an ORM? Keep it, and wrap
the `*sql.DB` under it: `db := flywheel.WrapSQL(sqlDB)` ([docs/DATABASE.md](docs/DATABASE.md#using-an-orm)).

`Migrate` above is the right call when the database is the runtime's alone. If flywheel's tables
will share a database with your own application schema, use the host-owned path instead — see
[Schema setup](docs/guides/schema-setup.md), and pick exactly one of the two.

<br/>

## 📖 Guides

Each guide covers one task. [`docs/README.md`](docs/README.md) indexes all of the documentation, the runbook
and the references included.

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
- **Guides** – One page per task, in the [table above](#-guides)
- **API Reference** – Dive into the godocs at [pkg.go.dev/github.com/mrz1836/go-flywheel](https://pkg.go.dev/github.com/mrz1836/go-flywheel)
- **Contract** – The exactly-once guarantees and their limits in [`docs/CONTRACT.md`](docs/CONTRACT.md)
- **Database layers** – The executor every call takes, enqueueing inside a pgx, `database/sql` or ORM transaction, and how the core writes its SQL, in [`docs/DATABASE.md`](docs/DATABASE.md)
- **Cookbook** – Enqueue recipes for deduplication, joining an in-flight job, side-effect correlation, and recording who enqueued a job in [`docs/COOKBOOK.md`](docs/COOKBOOK.md)
- **Integrating** – Building dashboards and external platforms on the runtime's data, and upgrading an existing database, in [`docs/INTEGRATING.md`](docs/INTEGRATING.md)
- **Runbook** – Operating the runtime and reading its metrics in [`docs/RUNBOOK.md`](docs/RUNBOOK.md)
- **Upgrading** – Before and after code for each changed Go call, and the config and database steps an upgrade needs, in [`docs/UPGRADING.md`](docs/UPGRADING.md)
- **Compatibility** – What a release may change, how deprecations and changed defaults are announced, and the API report every pull request gets, in [`docs/COMPATIBILITY.md`](docs/COMPATIBILITY.md)
- **OpenTelemetry** – Traces from enqueue to worker, the attempt metrics and the queue gauges, in the [`flywheelotel`](flywheelotel/README.md) package
- **Tuning** – Sizing the knobs from measured numbers in [`docs/TUNING.md`](docs/TUNING.md)
- **Dashboards** – An importable Grafana dashboard over the metrics in [`docs/dashboards/`](docs/dashboards/)
- **Benchmarks** – The measured 100k baseline, environment, and index comparison in [`docs/BENCHMARKS.md`](docs/BENCHMARKS.md)
- **Test Suite** – Review the [test suite](internal/core/integration_test.go) (powered by [`testify`](https://github.com/stretchr/testify))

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
magex version:bump push=true bump=patch branch=master
```

This process ensures consistent, repeatable releases with properly versioned artifacts and metadata.

</details>

<details>
<summary><strong><code>Pre-commit Hooks</code></strong></summary>
<br/>

Set up the Go-Pre-commit System to run the same formatting, linting, and tests defined in [AGENTS.md](.github/AGENTS.md) before every commit:

```bash
go install github.com/mrz1836/go-pre-commit/cmd/go-pre-commit@latest
go-pre-commit install
```

The system is configured via modular env files in [`.github/env/`](.github/env/README.md) and provides 17x faster execution than traditional Python-based pre-commit hooks. See the [complete documentation](http://github.com/mrz1836/go-pre-commit) for details.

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

This command ensures all dependencies are brought up to date in a single step, including Go modules and any tools managed by [MAGE-X](https://github.com/mrz1836/mage-x). It is the recommended way to keep your development environment and CI in sync with the latest versions.

</details>

<details>
<summary><strong><code>Build Commands</code></strong></summary>
<br/>

View all build commands

```bash script
magex help
```

</details>

<br/>

## 🧪 Examples & Tests

Four complete, runnable programs live under [`examples/`](examples), smallest first:

- **[`sqlite-quickstart`](examples/sqlite-quickstart)** — the smallest "bolt flywheel onto an app": one worker, one enqueue, a runner + scheduler over a local SQLite file.
- **[`exec-cron`](examples/exec-cron)** — flywheel as a cron replacement, the generic `ExecWorker` running a shell command on an interval with no job-specific Go.
- **[`local-tasks`](examples/local-tasks)** — local developer tasks run durably: a shell script, a Python script, and a magex/mage target, each a typed worker with a captured audit trail.
- **[`split-executors`](examples/split-executors)** — one registry across two executors, a long-running pool and a bounded invocation-scoped burst, routed by `ExecutorClass`.

Testing your own integration? The [`flywheeltest`](flywheeltest) package ships ready-made fixtures — an in-memory or file-backed SQLite database (or an isolated PostgreSQL schema) with the runtime schema migrated in, handed to you as the `flywheel.Executor` the runtime takes, plus `WaitForJobState`, which fails fast on a wrong terminal state or a missing job, and a trivial success worker — so your tests can enqueue and assert without a bespoke harness. Writing your own executor adapter? [`flywheeltest/executortest`](flywheeltest/executortest) is a conformance suite that proves it behaves like the built-in pgx and `database/sql` ones.

All unit tests run via [GitHub Actions](https://github.com/mrz1836/go-flywheel/actions) and use [Go version 1.26.x](https://go.dev/doc/go1.26). View the [configuration file](.github/workflows/fortress.yml).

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

**[`docs/BENCHMARKS.md`](docs/BENCHMARKS.md) publishes the runtime's measured baseline**: enqueue,
claim, finalize, and sweep against real PostgreSQL at 100,000 jobs, with the full environment, the
commands that produced every number, and a full-index versus correctness-index-only comparison. The
JSON reports behind it are committed under [`docs/benchmarks/`](docs/benchmarks/).

Three numbers to size a deployment against, all at 100,000 jobs on a developer laptop sharing its
cores with the database — so treat them as floors:

| | |
|---|---|
| **Claim p50 / p99** | 0.96 ms / 1.91 ms — served by an ordered index scan, not a scan-and-sort |
| **Drain throughput** | ~9,500 jobs/s at `-runners 4 -workers 8` with no simulated work |
| **Slot utilization** | 95 % at `Concurrency: 8` on a workload where 10 % of jobs run 20× longer |

That last one is the property to design against: throughput on a real workload is bounded by the work
itself, not by the dispatch loop, because a slow job occupies one slot instead of stalling its siblings.

The hot paths are measured by a load harness in [`loadtest/`](loadtest/), behind its own build tag so
its runs never join an ordinary `go test ./...`:

```bash
export FLYWHEEL_LOADTEST_DATABASE_URL="postgres://localhost:5432/flywheel_test?sslmode=disable"
go test -tags=loadtest -run='^$' -bench='BenchmarkClaim100k|BenchmarkEnqueue100k' -benchtime=1x ./loadtest/
```

<br/>

## 🛠️ Code Standards
Read more about this Go project's [code standards](.github/CODE_STANDARDS.md). The library-specific
conventions a contributor inherits — the `jobs:`/`flywheel:` prefix rule, sentinel naming, the
`…WithOptions`/`…Opts` pairing, the Postgres test mirror, and the retained-seam pattern — are recorded in
[`docs/CONVENTIONS.md`](docs/CONVENTIONS.md).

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
