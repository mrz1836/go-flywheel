<a href="../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../.github/IMAGES/logo-dark.svg">
  <img src="../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

# Documentation

**Durable background jobs for Go, in the database you already run.**

Every page, grouped by what you are trying to do. New here? Read these three first:

<table>
<tr>
<td width="33%" valign="top">

**1. [Quick start](../README.md#quick-start)**<br>
A complete program that runs a job.

</td>
<td width="33%" valign="top">

**2. [Schema setup](guides/schema-setup.md)**<br>
How the tables get into your database.

</td>
<td width="33%" valign="top">

**3. [The exactly-once contract](CONTRACT.md)**<br>
What is guaranteed, and what is yours to handle.

</td>
</tr>
</table>

<br>

## Start

| Page | What it covers, and when to read it |
|---|---|
| [Overview and quick start](../README.md) | What the runtime is, when to use it, its features, and a complete first program. Read it first. |
| [Schema setup](guides/schema-setup.md) | The two ways to install the tables and indexes. Read it before the first deploy. |
| [The exactly-once contract](CONTRACT.md) | What the runtime guarantees and what a worker must make idempotent. Read it before you write a worker with side effects. |
| [The local daemon](guides/local-daemon.md) | Running scripts, build tasks and HTTP calls from a config file, keeping their secrets out of the database, and reloading the file. Read it if you are replacing cron. |
| [The `flywheel` CLI](../cmd/flywheel/README.md) | Installing the CLI, every command, and every config setting. Read it when you run or script the daemon. |
| [Example programs](#examples) | Seven complete programs, from the smallest to an API server. Read one to start from. |

### Examples

Clone the repository and run one with `go run ./examples/<name>`:

- **[`sqlite-quickstart`](../examples/sqlite-quickstart)**, the smallest: a worker, one enqueue, and a runner and
  scheduler over a local SQLite file. It has a test of its job.
- **[`exec-cron`](../examples/exec-cron)**, a cron replacement: a shell command on an interval, with no job-specific Go.
- **[`local-tasks`](../examples/local-tasks)**: a shell script, a Python script and a build target run as durable jobs,
  with their output captured.
- **[`undo-and-batch`](../examples/undo-and-batch)**: a job that fails for good and the one that undoes it, then a batch and
  what follows it. It ends by itself, and prints what happened.
- **[`split-executors`](../examples/split-executors)**: one registry across a long-running pool and a bounded one,
  routed by `ExecutorClass`.
- **[`fair-customers`](../examples/fair-customers)**: a service on PostgreSQL with all its parts, a node, a scheduler, a hub and
  an HTTP handler that enqueues, and a limit of two jobs at once for each customer, over all of its copies.
- **[`dashboard-api`](../examples/dashboard-api)**: the operator API's read routes over an existing database, behind a
  bearer token.

To test the jobs of your own program, see [Testing your jobs](guides/testing.md).

<br>

## Build

| Page | What it covers, and when to read it |
|---|---|
| [Enqueueing](guides/enqueueing.md) | Insert options, tags and metadata, bulk enqueue, fair shares of a queue, and waiting on a job. Read it when you write a producer. |
| [Jobs that expire](guides/expiring-jobs.md) | Dropping work that comes too late: an expiry for a job or a kind, what follows an expired job, schedules after an outage, and bringing a job back. Read it when a job is worthless late. |
| [Enqueue cookbook](COOKBOOK.md) | Recipes for deduplication, joining a job in flight, side effects that must happen once, an undo, a batch, and a limit per customer. Read it when you choose a unique key. |
| [Database layers](DATABASE.md) | The executor every call takes, enqueueing inside your transaction, how writers share a SQLite file, using an ORM, and the schema files. Read it when you wire the database. |
| [Workers and concurrency](guides/workers-and-concurrency.md) | Registering a worker, the ready-made ones, slots, claims, backoff, errors that are not retried, and stopping a process without losing work. Read it when you write a worker or configure a runner. |
| [Limits](guides/limits-and-admission.md) | How many jobs of one customer or one API key run at once, and how fast they start, across every process. Changing that while the fleet runs, and seeing who waits. Read it when one customer can fill a queue, or a provider rate-limits you. |
| [Deploys and job kinds](guides/deploys-and-kinds.md) | What a deploy does to running jobs, shipping a new kind, describing kinds, and worker defaults. Read it before your first deploy, and before one that adds a worker. |
| [Leases and cancellation](guides/leases-and-cancellation.md) | Crash recovery, the heartbeat, the fence, cancelling a running job, and what a worker does when it is told to stop. Read it when jobs run for longer than a few seconds. |
| [Run output, progress, and logs](guides/run-output-and-logs.md) | What each attempt records, its limits, and how secrets are masked. Read it before you build a run table of your own. |
| [What runs next](guides/what-runs-next.md) | Undoing a job that failed for good, going on when one succeeds or a whole batch is done, and hearing about failures. Read it when one job leads to others. |
| [Periodic jobs](guides/periodic-jobs.md) | Declaring schedules, time zones and clock changes, pausing and triggering, overlap, and missed fires. Read it when work runs on a clock. |
| [Executors and middleware](guides/executors-and-middleware.md) | Splitting work between two kinds of process, and running code around every attempt. Read it when one pool is not enough. |
| [Testing your jobs](guides/testing.md) | Checking in a test that your code enqueued the right job, running a job through its worker, moving time to a retry or a schedule, and the database to test on. Read it when you write the first test of code that enqueues, or of a worker. |

<br>

## Operate

| Page | What it covers, and when to read it |
|---|---|
| [Operational runbook](RUNBOOK.md) | What to do when a signal moves, symptom by symptom, and the emergency stop. Read it before production, and during an incident. |
| [Observability](guides/observability.md) | Events, metrics, tracing, stats, error groups, and the finish feed. Read it when you set up monitoring. |
| [OpenTelemetry](../flywheelotel/README.md) | The `flywheelotel` package's traces, metrics and attributes. Read it when you export to OpenTelemetry. |
| [Example dashboards](dashboards/README.md) | A Grafana dashboard to import and adapt. Read it once Prometheus scrapes the runtime. |
| [Building dashboards and platforms](INTEGRATING.md) | Every read API with its cost, the data contract, direct SQL, and the operator API's routes. Read it when you build on the runtime's data. |
| [Operator API](guides/operator-api.md) | Serving the reads and controls over HTTP. Read it when you want an admin backend. |
| [Finding jobs](guides/finding-jobs.md) | Filtered lists, capped counts, and optional indexes. Read it when you need to search jobs. |
| [Job controls](guides/job-controls.md) | Changing one job or many, deleting, purging, and the audit history. Read it when an operator must act on jobs. |
| [Replaying work](guides/replay.md) | Recovering failed jobs, and retry versus re-enqueue. Read it after an outage. |
| [Nodes and queues](guides/nodes-and-queues.md) | The node registry, draining, queue pause, runners added at runtime, and wake-ups. Read it when you run more than one process. |

<br>

## Tune

| Page | What it covers, and when to read it |
|---|---|
| [Tuning guide](TUNING.md) | Each setting's measured effect and how to size it. Read it when a default does not fit. |
| [The scheduler and retention](guides/scheduler-and-retention.md) | Leader election, bounded maintenance, retention windows, and the queue-health line. Read it before the tables grow large. |
| [Benchmarks](BENCHMARKS.md) | The measured baseline, its environment, and the commands behind every number. Read it when you size a deployment. |
| [One-hour soak report](benchmarks/soak-1h-local.md) | The generated report of one local soak run. Read it to see what the soak harness checks. |
| [Soak report with limits](benchmarks/limits-soak-30m.md) | The same for half an hour with 1,000 keys of a limit. Read it to see how a limit holds while processes die. |

<br>

## Upgrade

| Page | What it covers, and when to read it |
|---|---|
| [Upgrading](UPGRADING.md) | What each release asks of your code, config, workers, schedules and database, newest first. Read it before you upgrade. |
| [Upgrading an existing database](INTEGRATING.md#upgrading-an-existing-database) | The database steps for each install path. Read it with the page above. |
| [Compatibility](COMPATIBILITY.md) | What a release may change, and how changes are announced. Read it to know what an upgrade can break. |

<br>

## Contribute

| Page | What it covers, and when to read it |
|---|---|
| [Contributing](../.github/CONTRIBUTING.md) | How to propose a change. Read it before your first pull request. |
| [Working on the repository](DEVELOPING.md) | Build commands, tests, the load harness, hooks, workflows and releases. Read it when you set up to change the code. |
| [Conventions](CONVENTIONS.md) | The patterns the code holds, and how to verify the docs and the build. Read it before you change the code. |
| [Engineering standards](../.github/AGENTS.md) | The rules every contributor follows, with an index of the technical conventions. Read it with the conventions. |
| [CLAUDE.md](../CLAUDE.md) | Where each kind of documentation lives, and what to update with each kind of change. Read it before you edit the docs. |
