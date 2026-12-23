# Upgrading a database from before versioned migrations

go-flywheel's schema is a set of numbered SQL files
([The schema in SQL files](DATABASE.md#the-schema-in-sql-files)). Before they existed, each release's schema
change was published as hand-written statements, for a host whose own migration tool owns the database. This
page keeps those statements, newest first, for a database that predates the files and is partway through
them.

**You probably don't need them.**

- **If the runtime installs its own schema** (`Migrate`, `flywheel migrate`), skip this page: the first
  `Migrate` adopts a database any earlier release installed and adds what it lacks
  ([Library-owned install](INTEGRATING.md#library-owned-install-migrate-flywheel-migrate)).
- **If your migration tool owns the schema**, `flywheel schema diff` prints exactly the statements your
  database lacks, whichever release left it behind; run them, record the first schema file as applied in
  your tool, and carry on with the files
  ([Moving an existing database onto the files](INTEGRATING.md#moving-an-existing-database-onto-the-files)).
  That replaces every section below.

The sections below are still correct: a test runs each block, exactly as written, against the schema the
release before it installed, and requires the result to have no drift. A database several releases behind
applies each older section first, oldest first. This page will be removed in a later minor release, under
the [compatibility policy](COMPATIBILITY.md).

## Contents

- [From a release before the run logs](#from-a-release-before-the-run-logs)
- [From a release before the progress and limit columns](#from-a-release-before-the-progress-and-limit-columns)
- [From a release before the schedule columns](#from-a-release-before-the-schedule-columns)
- [From a release before the node registry](#from-a-release-before-the-node-registry)
- [From a release before the error groups](#from-a-release-before-the-error-groups)
- [From a release before the kind catalog](#from-a-release-before-the-kind-catalog)
- [From a release before the audit history](#from-a-release-before-the-audit-history)
- [From a release before the schedule pause](#from-a-release-before-the-schedule-pause)
- [From a release before the stats tables](#from-a-release-before-the-stats-tables)

<br>

## From a release before the run logs

A database a release before the run logs installed lacks one table, `job_run_logs`, which holds the lines
a worker logs during each attempt when its Runner captures them, and its one index. A Runner with
`CaptureLogs` set refuses to start without the table, since every attempt's captured lines are written to
it; and a Scheduler with `RetentionMaxAge` set refuses without it, since its retention deletes each job's
lines with its runs. Each refusal is `ErrSchemaOutdated`, naming the table. A Runner without `CaptureLogs`
and a Scheduler without `RetentionMaxAge` start without it. Every call that deletes a job with its runs
deletes its lines too — `DeleteFinishedJobs` and `DeleteFinishedJobsWithOptions` (`flywheel prune`),
`DeleteJob` (`flywheel jobs delete`), and a `BulkJobs` delete — and `ListRunLogs` (`flywheel jobs logs`)
reads the table, so against a database without it each fails naming it.

| Object | Kind | Purpose |
|---|---|---|
| `job_run_logs` | table | the lines a worker logged through `Job.Logger` during one attempt, kept by a Runner with `CaptureLogs` set: one row per line, keyed by the attempt's run id and the line's sequence number, with its job, time, level, message, and attributes |
| `job_run_logs_job` | index on `job_run_logs` | deleting a job's lines with its runs, by `job_id` |

Nothing is backfilled: the table stays empty until a Runner with `CaptureLogs` set runs an attempt whose
worker logs.

A hand-written migration applies the statements below. They are the statements GORM emitted from
`Models()`, and a test runs this page's blocks against the schema the release before them installed, to
prove they produce one with no drift.

PostgreSQL — the table is new, so the statement locks nothing that already holds rows, and needs no lock
timeout:

<!-- upgrade-ddl:postgres -->
```sql
CREATE TABLE IF NOT EXISTS job_run_logs (
  run_id    text        NOT NULL,
  seq       bigint      NOT NULL,
  job_id    text        NOT NULL,
  logged_at timestamptz NOT NULL,
  level     bigint      NOT NULL,
  message   text        NOT NULL,
  attrs     jsonb       NOT NULL DEFAULT '{}',
  PRIMARY KEY (run_id, seq)
);
```

SQLite:

<!-- upgrade-ddl:sqlite -->
```sql
CREATE TABLE IF NOT EXISTS job_run_logs (
  run_id    text     NOT NULL,
  seq       integer  NOT NULL,
  job_id    text     NOT NULL,
  logged_at datetime NOT NULL,
  level     integer  NOT NULL,
  message   text     NOT NULL,
  attrs     JSON     NOT NULL DEFAULT '{}',
  PRIMARY KEY (run_id, seq)
);
```

**Then install the indexes at deploy, the way you already do.** The run logs add one, `job_run_logs_job`,
on the new table: it is empty, so building it takes no time and blocks no writer, and a concurrent build
is optional. Keep running the step as it is, since it is also what installs an older release's indexes.
On a live PostgreSQL database, build any missing one concurrently:

```go
err := flywheel.InstallIndexesWithOptions(ctx, db, flywheel.IndexOpts{
	Concurrently: true,            // no lock on the table's writers while an index builds
	LockTimeout:  5 * time.Second, // bounds the plain (non-concurrent) path if you leave Concurrently off
})
```

A concurrent build waits for the transactions already open when it starts — it blocks no one, but it
cannot finish before a long-running transaction does. If a concurrent build is interrupted it leaves an
*invalid* index behind; `InspectIndexes` reports it (`IndexDrift.Invalid`), and re-running
`InstallIndexesWithOptions` with `Concurrently` replaces it. `InstallStorageParameters` has nothing new to
apply for the run logs.

**After the deploy**, nothing runs differently until you use it. A Runner with `CaptureLogs` set keeps the
lines its workers log through `Job.Logger`, within the capture's bounds, writes them on its lease heartbeat
and once after each attempt's finalize, and `ListRunLogs` (`flywheel jobs logs <run-id>`) reads one
attempt's lines back. Retention, `DeleteJob`, and bulk deletes delete a job's lines with its runs. Retention
rules (`RetentionOpts.Rules`, `SchedulerConfig.RetentionRules`) keep finished jobs by kind and state, and
`RetentionStatus` (`flywheel retention`) shows what each rule keeps and what is due; neither needs anything
the schema did not already have. [The read APIs](INTEGRATING.md#recent-what-just-happened) describe what
`ListRunLogs` reports.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never reads or writes the new table: its Runners capture nothing, and its retention, `DeleteJob`,
and bulk deletes remove a job's runs and leave behind any lines a newer Runner captured for it, which
nothing then reads or deletes. Turn `CaptureLogs` on once the deploy has replaced the older release's
processes.

**To verify:**

```bash
flywheel jobs logs <run-id> # one attempt's captured lines, once a Runner with CaptureLogs has run it
flywheel retention          # what retention keeps and what is due, rule by rule
```

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated schema,
and never read or write the new table, so lines captured under a newer release stay in it, and the older
release's deletes leave them behind. Nothing needs to be dropped. If you want the schema back as it was, drop
`job_run_logs` (its index goes with it) — but only after no Runner with `CaptureLogs` and no Scheduler
with `RetentionMaxAge` of a newer release is running, since each refuses to start without it.

<br>

## From a release before the progress and limit columns

A database a release before the progress and limit columns installed lacks six nullable columns more than
the later releases add, which carry a running attempt's progress, a shared limiter's overrides, and a
queue's concurrency cap. `Migrate` adds all of it in one call. A hand-written migration applies the
statements below first, then [the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_runs.progress` | column, `jsonb`, nullable | the attempt's latest progress, as its worker set it with `Job.SetProgress` and its heartbeat last wrote it: a percentage, a message, and up to eight counters |
| `job_runs.progress_at` | column, `timestamptz`, nullable | when the heartbeat wrote that progress |
| `limiter_buckets.max_concurrent_override`, `rate_override`, `burst_override` | columns, `bigint`, nullable | a `DBLimiter`'s overrides for the resource, set with `SetLimiterBudget`: each one set replaces its configured value on every `Acquire` |
| `job_queues.max_concurrency` | column, `bigint`, nullable | the most jobs a Runner serving the queue runs at once, set with `SetQueueConcurrency` |

Nothing is backfilled, and the columns bring no index. Every new column reads NULL until something writes
it: an attempt has no progress until its worker reports and a heartbeat writes it, and a limiter or a
queue has no override until an operator sets one.

A Runner and a Scheduler refuse to start without the two `job_runs` columns, since each checks every
column of the run tables at startup and a Runner's heartbeat writes them; a Runner whose
`QueueStateRefresh` is not negative refuses without `job_queues.max_concurrency`, which its queue-state
read selects; and a Runner whose `Limiter` is a `DBLimiter` refuses without the three `limiter_buckets`
columns, which every `Acquire` reads. Each refusal is `ErrSchemaOutdated`, naming each missing column.
`SetLimiterBudget`, `SetQueueConcurrency`, `ListLimiters`, `ListQueues`, and the run reads read or write
them too, so against a database without them each fails naming the missing column.

PostgreSQL — each `ADD COLUMN` adds a nullable column with no default, a catalog-only change that rewrites
no rows, but each takes a brief `ACCESS EXCLUSIVE` lock on its table, and `job_runs` is written by every
attempt, so run them with a lock timeout:

<!-- upgrade-ddl:postgres:progress -->
```sql
SET lock_timeout = '5s';
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS progress jsonb;
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS progress_at timestamptz;
ALTER TABLE limiter_buckets ADD COLUMN IF NOT EXISTS max_concurrent_override bigint;
ALTER TABLE limiter_buckets ADD COLUMN IF NOT EXISTS rate_override bigint;
ALTER TABLE limiter_buckets ADD COLUMN IF NOT EXISTS burst_override bigint;
ALTER TABLE job_queues ADD COLUMN IF NOT EXISTS max_concurrency bigint;
```

SQLite — `ADD COLUMN` has no `IF NOT EXISTS` there, so this block is for a migration tool that runs it once:

<!-- upgrade-ddl:sqlite:progress -->
```sql
ALTER TABLE job_runs ADD COLUMN progress JSON;
ALTER TABLE job_runs ADD COLUMN progress_at datetime;
ALTER TABLE limiter_buckets ADD COLUMN max_concurrent_override integer;
ALTER TABLE limiter_buckets ADD COLUMN rate_override integer;
ALTER TABLE limiter_buckets ADD COLUMN burst_override integer;
ALTER TABLE job_queues ADD COLUMN max_concurrency integer;
```

**After the deploy**, nothing needs to run. A worker that calls `Job.SetProgress` has its progress written
by its attempt's next heartbeat, at most once an interval, and read back by `ListRunning`, `ListRuns`,
`LatestRun`, and `GetJob`. A limiter and a queue run on their configured values until an operator sets an
override with `SetLimiterBudget` (`flywheel limits set`) or a cap with `SetQueueConcurrency` (`flywheel
queues concurrency`), each recorded in the control history as `limits_set`. [The read
APIs](INTEGRATING.md#live-what-is-happening-now) describe what each read reports.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never reads or writes the new columns: its workers report no progress, its `DBLimiter` admits on
its configured values whatever override is set, and its Runners ignore a queue's cap. Set overrides and
caps once the deploy has replaced the older release's Runners.

Right after the migration, a process of the older release on PostgreSQL may fail one statement on
`job_runs`, `limiter_buckets`, or `job_queues` with `cached plan must not change result type` (SQLSTATE
`0A000`): its driver cached a `SELECT *` plan before the columns were added. The driver drops the plan and
the retry succeeds; the error is a one-off per connection, not a sign the migration went wrong.

**To verify:**

```bash
flywheel limits        # every shared limiter's tokens, holds, and overrides
flywheel queues --json # every queue, with its pause and its concurrency cap (max_concurrency)
```

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema, and never read or write what the later releases added. An override or a cap set under a newer
release has no effect under them: their limiters and Runners run on their configured values. Nothing needs
to be dropped. If you want the schema back as it was, drop the six columns and what the later releases
added — but only after no Runner or Scheduler of a newer release is running, since each refuses to start
without the columns it checks.

<br>

## From a release before the schedule columns

A database a release before the schedule columns installed lacks five columns on `job_periodics` more
than the later releases add, which record where each schedule was declared, who paused it and why, and
its latest fires. `Migrate` adds all of it in one call. A hand-written migration applies the statements
below first, then [the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns),
then [the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_periodics.source` | column, `text NOT NULL DEFAULT ''` | the path that last wrote the schedule's definition: `declared`, the Scheduler's start-up apply of `SchedulerConfig.Periodics` or its reconcile, or `upserted`, `UpsertPeriodic` (`flywheel schedule add`) |
| `job_periodics.paused_by_type`, `paused_by_id`, `paused_reason` | columns, `text NOT NULL DEFAULT ''` | the type, id, and reason of the actor who paused the schedule with `PausePeriodic`, while it is paused |
| `job_periodics.recent_jobs` | column, `jsonb NOT NULL DEFAULT '[]'` | the schedule's latest fires, newest first, at most 20: each fire's job id and time, and whether it was a manual run |

Nothing is backfilled, and the columns bring no index. A schedule written before the migration reports
no source until its next upsert or declaration and no history until it next fires, and one paused before
it reports no one as having paused it.

A Scheduler refuses to start without them, since its fires write the history and its start-up apply
writes the source; the refusal is `ErrSchemaOutdated`, naming each missing column. `UpsertPeriodic`,
`PausePeriodic`, `ResumePeriodic`, and `TriggerPeriodic` write them too, so against a database without
them each fails naming the missing column. A Runner does not read `job_periodics` and starts either way.

PostgreSQL — each `ADD COLUMN` is a catalog-only change on PostgreSQL 11+ (a constant default rewrites no
rows), but each takes a brief `ACCESS EXCLUSIVE` lock on `job_periodics`, so run them with a lock timeout:

<!-- upgrade-ddl:postgres:schedules -->
```sql
SET lock_timeout = '5s';
ALTER TABLE job_periodics ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN IF NOT EXISTS paused_by_type text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN IF NOT EXISTS paused_by_id text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN IF NOT EXISTS paused_reason text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN IF NOT EXISTS recent_jobs jsonb NOT NULL DEFAULT '[]';
```

SQLite:

<!-- upgrade-ddl:sqlite:schedules -->
```sql
ALTER TABLE job_periodics ADD COLUMN source text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN paused_by_type text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN paused_by_id text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN paused_reason text NOT NULL DEFAULT '';
ALTER TABLE job_periodics ADD COLUMN recent_jobs JSON NOT NULL DEFAULT '[]';
```

**After the deploy**, nothing needs to run. From the first fire after the deploy, each schedule records
its fires in its history, which `PeriodicHistory` (`flywheel schedule history`) reads with each job's
state and outcome; from its next upsert or start, each schedule carries its source; and from then on
every pause records who paused it and why, and every pause, resume, and manual run (`TriggerPeriodic`,
`flywheel schedule trigger`) writes an entry to the control history. [The read
APIs](INTEGRATING.md#live-what-is-happening-now) describe what `ListPeriodics` reports.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never reads or writes the new columns: its Scheduler fires schedules without recording them in
their history, its start-up apply leaves each schedule's source as it was, and its `PausePeriodic` and
`ResumePeriodic` record no actor and no entry. Pause, resume, and trigger schedules through a newer
release once the deploy has replaced the older release's Scheduler; one Scheduler runs per database (see
[`CONTRACT.md`](CONTRACT.md)). Right after the migration, a process of the older release on PostgreSQL
may fail one statement on `job_periodics` with `cached plan must not change result type`, once per
connection, as [the progress and limit columns' rolling deploy](#from-a-release-before-the-progress-and-limit-columns)
describes.

**To verify:**

```bash
flywheel schedule ls             # every schedule, with its source and who paused it
flywheel schedule history <slug> # a schedule's latest fires, once it has fired
```

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema, and never read or write what the later releases added. A pause holds under them as it does under
a newer release, but records no actor. Nothing needs to be dropped. If you want the schema back as it
was, drop the five `job_periodics` columns and what the later releases added — but only after no
Scheduler of a newer release is running, since it refuses to start without them.

<br>

## From a release before the node registry

A database a release before the node registry installed lacks two tables more than the later releases add,
with an index on the first. `Migrate` adds all of it in one call. A hand-written migration applies the
statements below first, then [the schedule columns'](#from-a-release-before-the-schedule-columns), then
[the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns), then
[the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_nodes` | table | the node registry: one row per process lifetime of a Node with `RegistryInterval` set — its executor identity, host, version, commit, runners, and kinds, its heartbeat and drain state, and when it stopped |
| `job_queues` | table | the queue state: one row per queue an operator has paused — when, by whom, and why, while it is paused — kept after a resume |
| `job_nodes_heartbeat` | index on `job_nodes` | the node-row prune and the stale scan |

Nothing is backfilled: no queue is paused until an operator pauses one, and no node is listed until a
Node with `RegistryInterval` set starts.

A Runner refuses to start without `job_queues`, whose paused set it reads before it claims, unless its
`QueueStateRefresh` is negative, which turns the check off; and a Node with `RegistryInterval` set refuses
to start without `job_nodes`, the table it registers in. Each refusal is `ErrSchemaOutdated`, naming what
is missing. A Scheduler, and a Node without `RegistryInterval`, read neither table.

PostgreSQL — both tables are new, so the statements lock nothing that already holds rows, and need no lock
timeout:

<!-- upgrade-ddl:postgres:nodes -->
```sql
CREATE TABLE IF NOT EXISTS job_nodes (
  id                 text        NOT NULL,
  executor_id        text        NOT NULL,
  host               text        NOT NULL DEFAULT '',
  version            text        NOT NULL DEFAULT '',
  commit_hash        text        NOT NULL DEFAULT '',
  started_at         timestamptz NOT NULL,
  heartbeat_at       timestamptz NOT NULL,
  stopped_at         timestamptz,
  scheduler          boolean     NOT NULL DEFAULT false,
  draining           boolean     NOT NULL DEFAULT false,
  drain_requested_at timestamptz,
  runners            jsonb       NOT NULL DEFAULT '[]',
  kinds              jsonb       NOT NULL DEFAULT '[]',
  PRIMARY KEY (id)
);
CREATE TABLE IF NOT EXISTS job_queues (
  queue          text        NOT NULL,
  paused_at      timestamptz,
  paused_by_type text        NOT NULL DEFAULT '',
  paused_by_id   text        NOT NULL DEFAULT '',
  paused_reason  text        NOT NULL DEFAULT '',
  updated_at     timestamptz NOT NULL,
  PRIMARY KEY (queue)
);
```

SQLite:

<!-- upgrade-ddl:sqlite:nodes -->
```sql
CREATE TABLE IF NOT EXISTS job_nodes (
  id                 text     NOT NULL,
  executor_id        text     NOT NULL,
  host               text     NOT NULL DEFAULT '',
  version            text     NOT NULL DEFAULT '',
  commit_hash        text     NOT NULL DEFAULT '',
  started_at         datetime NOT NULL,
  heartbeat_at       datetime NOT NULL,
  stopped_at         datetime,
  scheduler          numeric  NOT NULL DEFAULT false,
  draining           numeric  NOT NULL DEFAULT false,
  drain_requested_at datetime,
  runners            JSON     NOT NULL DEFAULT '[]',
  kinds              JSON     NOT NULL DEFAULT '[]',
  PRIMARY KEY (id)
);
CREATE TABLE IF NOT EXISTS job_queues (
  queue          text     NOT NULL,
  paused_at      datetime,
  paused_by_type text     NOT NULL DEFAULT '',
  paused_by_id   text     NOT NULL DEFAULT '',
  paused_reason  text     NOT NULL DEFAULT '',
  updated_at     datetime NOT NULL,
  PRIMARY KEY (queue)
);
```

The one index, `job_nodes_heartbeat`, is on a new, empty table, so building it takes no time and blocks no
writer; install it at deploy, as step 3 of
[the host-owned install](INTEGRATING.md#host-owned-install-your-migration-tool) does.

**After the deploy**, nothing runs differently until you use it. Every Runner reads the paused set once
per `QueueStateRefresh` (5 seconds by default), one indexed read of `job_queues`, and claims every queue
until an operator pauses one with `PauseQueue` (`flywheel queues pause`). A Node registers once you set
`NodeConfig.RegistryInterval` (with `Version` and `Commit`, if you want them on its row), and a
registering Node that runs a Scheduler prunes the rows of nodes that stopped heartbeating more than
`SchedulerConfig.NodeRetention` ago (7 days by default). [Nodes and queue state](INTEGRATING.md#nodes-and-queue-state)
describes the reads.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never reads or writes the new tables: its Runners do not read the paused set, so they keep
claiming a paused queue's jobs, and its Nodes do not register. Pause a queue only once no Runner of the
older release is running, which is once the deploy has replaced them; until then `ListNodes` lists only
the newer release's registering Nodes.

**To verify:**

```bash
flywheel queues # every queue with a job or a pause, and whether it is paused
flywheel nodes  # every registering Node that has not stopped
```

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema, and never read or write what the later releases added. They do not read the paused set, so a
queue paused under a newer release is claimed again under them. Nothing needs to be dropped. If you want
the schema back as it was, drop `job_nodes` (its index goes with it), `job_queues`, and what the later
releases added — but only after no process of a newer release is running, since its Runners refuse to
start without `job_queues`, and its registering Nodes without `job_nodes`.

<br>

## From a release before the error groups

A database a release before the error groups installed lacks two columns and two tables more than the
later releases add, with an index on each table. `Migrate` adds all of it in one call. A hand-written
migration applies the statements below first, then
[the node registry's](#from-a-release-before-the-node-registry), then
[the schedule columns'](#from-a-release-before-the-schedule-columns), then
[the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns), then
[the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_runs.error_fingerprint` | column, nullable `text` | the failure's group: 16 hex characters over the kind, the error class, and the message with its ids and numbers masked, written for an attempt that ends in `error` or `timeout` |
| `job_stats_hourly.enqueued` | column, `bigint NOT NULL DEFAULT 0` | the jobs inserted in each rolled hour, by the insert time their ids carry |
| `job_error_groups_hourly` | table | the error groups: one row per hour, kind, and fingerprint, written by the stats rollup with the hour's stats |
| `job_queue_samples` | table | each queue's depth over time: one row per queue per sample, written by a Scheduler with `QueueSampleInterval` set |
| `job_error_groups_fingerprint` | index on `job_error_groups_hourly` | one group across hours: its first sighting, and the fingerprint filter |
| `job_queue_samples_time` | index on `job_queue_samples` | the sample prune |

Nothing is backfilled at migration time. Runs finalized before the upgrade carry no stored fingerprint,
and the reads compute one from their stored message; hours rolled before the upgrade carry no enqueue
counts and no error groups until a rebuild re-rolls them, as below.

A Runner refuses to start without `job_runs.error_fingerprint`, which every failed attempt's finalize
writes, and so does a Scheduler, whose lease sweep writes `job_runs` too. A Scheduler with the stats
rollup on also refuses to start without `job_stats_hourly.enqueued` and `job_error_groups_hourly`, which
the rollup writes with each hour, and one with `QueueSampleInterval` set without `job_queue_samples`.
Each refusal is `ErrSchemaOutdated`, naming what is missing.

PostgreSQL — both `ADD COLUMN`s are catalog-only changes on PostgreSQL 11+ (a constant default rewrites
no rows), but each takes a brief `ACCESS EXCLUSIVE` lock on its table, so run them with a lock timeout;
the two tables are new and lock nothing that already holds rows:

<!-- upgrade-ddl:postgres:errors -->
```sql
SET lock_timeout = '5s';
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS error_fingerprint text;
ALTER TABLE job_stats_hourly ADD COLUMN IF NOT EXISTS enqueued bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS job_error_groups_hourly (
  bucket_start_unix bigint      NOT NULL,
  kind              text        NOT NULL,
  fingerprint       text        NOT NULL,
  error_class       text        NOT NULL,
  failures          bigint      NOT NULL,
  discarded         bigint      NOT NULL,
  first_run_id      text,
  last_run_id       text,
  sample_message    text        NOT NULL,
  rolled_at         timestamptz NOT NULL,
  PRIMARY KEY (bucket_start_unix, kind, fingerprint)
);
CREATE TABLE IF NOT EXISTS job_queue_samples (
  queue           text        NOT NULL,
  sampled_at      timestamptz NOT NULL,
  ready           bigint      NOT NULL,
  scheduled_ahead bigint      NOT NULL,
  running         bigint      NOT NULL,
  paused          bigint      NOT NULL,
  oldest_ready_ms bigint      NOT NULL,
  PRIMARY KEY (queue, sampled_at)
);
```

SQLite — `ADD COLUMN` has no `IF NOT EXISTS` there, so this block is for a migration tool that runs it once:

<!-- upgrade-ddl:sqlite:errors -->
```sql
ALTER TABLE job_runs ADD COLUMN error_fingerprint text;
ALTER TABLE job_stats_hourly ADD COLUMN enqueued integer NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS job_error_groups_hourly (
  bucket_start_unix integer  NOT NULL,
  kind              text     NOT NULL,
  fingerprint       text     NOT NULL,
  error_class       text     NOT NULL,
  failures          integer  NOT NULL,
  discarded         integer  NOT NULL,
  first_run_id      text,
  last_run_id       text,
  sample_message    text     NOT NULL,
  rolled_at         datetime NOT NULL,
  PRIMARY KEY (bucket_start_unix, kind, fingerprint)
);
CREATE TABLE IF NOT EXISTS job_queue_samples (
  queue           text     NOT NULL,
  sampled_at      datetime NOT NULL,
  ready           integer  NOT NULL,
  scheduled_ahead integer  NOT NULL,
  running         integer  NOT NULL,
  paused          integer  NOT NULL,
  oldest_ready_ms integer  NOT NULL,
  PRIMARY KEY (queue, sampled_at)
);
```

The two indexes, `job_error_groups_fingerprint` and `job_queue_samples_time`, are each on a new, empty
table, so building them takes no time and blocks no writer; install them at deploy, as step 3 of
[the host-owned install](INTEGRATING.md#host-owned-install-your-migration-tool) does.

**After the deploy**, every attempt that fails from now on stores its fingerprint, and every hour the
rollup closes from now on carries its enqueue counts and its error groups. Hours rolled before the
upgrade carry neither until they are rolled again: rebuild them with `flywheel stats rebuild --from <the
oldest hour whose runs are kept> --to <now>` (or `RebuildStats`). Only hours whose raw runs retention
still keeps can be rebuilt — the last `RetentionMaxAge` — and the rebuild refuses an hour whose runs
retention has already pruned, rather than replace its counts with smaller ones. An hour older than that
keeps its stats and reads with no enqueue counts and no error groups.

Queue history starts once a Scheduler samples: set `SchedulerConfig.QueueSampleInterval` (a minute is
typical) on the Scheduler that runs your maintenance, as [Polling intervals and their
cost](INTEGRATING.md#polling-intervals-and-their-cost) describes. Without it the table stays empty.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never reads or writes the new columns or tables: its runners store failed attempts without a
fingerprint, which every read of them computes from the stored message instead, so their failures still
join the right groups. If the rollup runs on a Scheduler of the older release during the deploy, the
hours it closes carry no enqueue counts and no error groups; rebuild them afterwards, as above.

Right after the migration, an older-release process on PostgreSQL may fail one statement on a table the
migration changed with `cached plan must not change result type` (SQLSTATE `0A000`): its driver cached a
`SELECT *` plan before the column was added. The driver drops the plan and the retry succeeds; the error
is a one-off per connection, not a sign the migration went wrong.

**To verify:**

```bash
flywheel doctor           # schema: up to date · indexes: in sync · stats: rolled up through … (lag …)
flywheel stats --by queue # one line per queue, with ENQUEUED beside ATTEMPTS
```

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema, and never read or write what the later releases added. Nothing needs to be dropped. If you want
the schema back as it was, drop `job_error_groups_hourly` and `job_queue_samples` (their indexes go with
them), `job_stats_hourly.enqueued`, `job_runs.error_fingerprint`, and what the later releases added — but
only after no process of a newer release is running, since its Runners and Schedulers refuse to start
without them.

<br>

## From a release before the kind catalog

A database a release before the kind catalog installed lacks one table more than the later releases add.
`Migrate` adds all of it in one call. A hand-written migration applies the statements below first, then
[the error groups'](#from-a-release-before-the-error-groups), then
[the node registry's](#from-a-release-before-the-node-registry), then
[the schedule columns'](#from-a-release-before-the-schedule-columns), then
[the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns), then
[the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_kinds` | table | the published kind catalog: one row per kind a node publishes — its description, args schema, example, and defaults — and when and by whom it was first and last published |

Nothing is backfilled: the catalog fills the first time a process calls `PublishKinds`. The table has no
index beyond its primary key, so the release adds no index.

`PublishKinds` writes the table and `ListKinds` (and `flywheel kinds`) reads it, so against a database
without it each fails naming the missing relation. No Runner, Scheduler, or Node reads the table, and
all of them start either way.

PostgreSQL — the table is new, so the statement locks nothing that already holds rows, and needs no lock
timeout:

<!-- upgrade-ddl:postgres:kinds -->
```sql
CREATE TABLE IF NOT EXISTS job_kinds (
  kind               text        NOT NULL,
  description        text        NOT NULL DEFAULT '',
  args_schema        jsonb,
  example_args       jsonb,
  queue              text        NOT NULL DEFAULT '',
  priority           bigint      NOT NULL DEFAULT 0,
  max_attempts       bigint      NOT NULL DEFAULT 0,
  timeout_ms         bigint,
  executor_class     text        NOT NULL DEFAULT '',
  validates_args     boolean     NOT NULL DEFAULT false,
  custom_backoff     boolean     NOT NULL DEFAULT false,
  classifies_errors  boolean     NOT NULL DEFAULT false,
  published_by       text        NOT NULL DEFAULT '',
  first_published_at timestamptz NOT NULL,
  published_at       timestamptz NOT NULL,
  PRIMARY KEY (kind)
);
```

SQLite:

<!-- upgrade-ddl:sqlite:kinds -->
```sql
CREATE TABLE IF NOT EXISTS job_kinds (
  kind               text     NOT NULL,
  description        text     NOT NULL DEFAULT '',
  args_schema        JSON,
  example_args       JSON,
  queue              text     NOT NULL DEFAULT '',
  priority           integer  NOT NULL DEFAULT 0,
  max_attempts       integer  NOT NULL DEFAULT 0,
  timeout_ms         integer,
  executor_class     text     NOT NULL DEFAULT '',
  validates_args     numeric  NOT NULL DEFAULT false,
  custom_backoff     numeric  NOT NULL DEFAULT false,
  classifies_errors  numeric  NOT NULL DEFAULT false,
  published_by       text     NOT NULL DEFAULT '',
  first_published_at datetime NOT NULL,
  published_at       datetime NOT NULL,
  PRIMARY KEY (kind)
);
```

**After the deploy**, the catalog stays empty until a process publishes it. Call `PublishKinds` at startup
in the process that holds the registry — a node — and read the catalog anywhere with `ListKinds` or
`flywheel kinds`, as [the catalog's read API](INTEGRATING.md#the-kind-catalog-and-limiter-state) describes. A publish
never deletes a row, so a kind no release registers any more stays listed with an old `published_at`.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never reads or writes `job_kinds`. Two processes of a newer release that publish at once each
upsert their own kinds; for a kind both register, the last publisher's metadata wins, and its first
publish time never moves.

**To verify**, `flywheel kinds` after a publish prints one line per kind, with its queue, priority,
attempts, timeout, and publish time.

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema, and never read or write `job_kinds`. Nothing needs to be dropped. If you want the schema back as
it was, drop `job_kinds` and what the later releases added — but only after no process of a newer release
publishes or reads the catalog, since both fail without the table.

<br>

## From a release before the audit history

A database a release before the audit history installed lacks one table more than the later releases add,
with its two indexes. `Migrate` adds all of it in one call. A hand-written migration applies the
statements below first, then [the kind catalog's](#from-a-release-before-the-kind-catalog), then
[the error groups'](#from-a-release-before-the-error-groups), then
[the node registry's](#from-a-release-before-the-node-registry), then
[the schedule columns'](#from-a-release-before-the-schedule-columns), then
[the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns), then
[the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_audit` | table | the control history: one row per change a control made to a job or a schedule — what it did, who ran it and why, and the state the job changed from |
| `job_audit_target` | index on `job_audit` | one target's history, newest or oldest first |
| `job_audit_created` | index on `job_audit` | the whole feed in either order, and the audit prune's oldest-first batches |

Nothing is backfilled: the history starts with the first control run after the deploy. Both indexes are
on the new, empty table, so building them takes no time and blocks no writer.

The operator controls (`RetryJob`, `CancelJob`, `CancelByParent`, `Replay`, `SetPeriodicActive`, and the
rest) write the table, so against a database without it a control fails naming the missing relation, and
a Scheduler with `AuditRetention` set refuses to start. Runners, and Schedulers without `AuditRetention`,
never touch the table and start either way.

PostgreSQL — the table and both its indexes are new, so the statements lock nothing that already holds
rows, and need no lock timeout:

<!-- upgrade-ddl:postgres:audit -->
```sql
CREATE TABLE IF NOT EXISTS job_audit (
  id          text        NOT NULL,
  created_at  timestamptz NOT NULL,
  target_type text        NOT NULL,
  target_id   text        NOT NULL,
  action      text        NOT NULL,
  actor_type  text        NOT NULL,
  actor_id    text        NOT NULL DEFAULT '',
  reason      text        NOT NULL DEFAULT '',
  source      text        NOT NULL DEFAULT '',
  request_id  text        NOT NULL DEFAULT '',
  details     jsonb       NOT NULL DEFAULT '{}',
  PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS job_audit_target ON job_audit (target_type, target_id, created_at, id);
CREATE INDEX IF NOT EXISTS job_audit_created ON job_audit (created_at, id);
```

SQLite:

<!-- upgrade-ddl:sqlite:audit -->
```sql
CREATE TABLE IF NOT EXISTS job_audit (
  id          text     NOT NULL,
  created_at  datetime NOT NULL,
  target_type text     NOT NULL,
  target_id   text     NOT NULL,
  action      text     NOT NULL,
  actor_type  text     NOT NULL,
  actor_id    text     NOT NULL DEFAULT '',
  reason      text     NOT NULL DEFAULT '',
  source      text     NOT NULL DEFAULT '',
  request_id  text     NOT NULL DEFAULT '',
  details     JSON     NOT NULL DEFAULT '{}',
  PRIMARY KEY (id)
);
CREATE INDEX IF NOT EXISTS job_audit_target ON job_audit (target_type, target_id, created_at, id);
CREATE INDEX IF NOT EXISTS job_audit_created ON job_audit (created_at, id);
```

**After the deploy**, nothing remains to do. The history grows by one entry for each job or schedule a
control changes; to keep it bounded, set `SchedulerConfig.AuditRetention` (zero keeps every entry), as
[the history's read API](INTEGRATING.md#who-changed-what-the-control-history) describes.

**During a rolling deploy** both releases run against the migrated database. A process of the older
release never writes `job_audit`, so a control it runs is not recorded: run controls through a newer
release once the deploy has replaced the older one, and the history is whole from then on.

**To verify**, `flywheel jobs history <id>` after a control prints when it ran, what it did, who ran it,
and why.

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema, and never read or write `job_audit`, so a control they run is not recorded. Nothing needs to be
dropped. If you want the schema back as it was, drop `job_audit` (its indexes go with it) and what the
later releases added — but only after no process of a newer release is running, since its controls write
the table, and only once the history is no longer wanted.

<br>

## From a release before the schedule pause

A database a release before the schedule pause installed lacks one column more than the later releases
add. `Migrate` adds all of it in one call. A hand-written migration applies the statements below
first, then [the audit history's](#from-a-release-before-the-audit-history), then
[the kind catalog's](#from-a-release-before-the-kind-catalog), then
[the error groups'](#from-a-release-before-the-error-groups), then
[the node registry's](#from-a-release-before-the-node-registry), then
[the schedule columns'](#from-a-release-before-the-schedule-columns), then
[the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns), then
[the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_periodics.paused_at` | column, nullable `timestamptz` | when an operator paused the schedule with `PausePeriodic`; NULL while it is not paused |

Nothing is backfilled and no index is added: every existing schedule reads `paused_at` as NULL, so it fires
on its cadence as it did before the migration. A Scheduler refuses to start without the column, since its
tick filters on it; a Runner does not read `job_periodics` and starts either way.

PostgreSQL — adding a nullable column with no default is a catalog-only change, but it takes a brief
`ACCESS EXCLUSIVE` lock on `job_periodics`, so run it with a lock timeout:

<!-- upgrade-ddl:postgres:pause -->
```sql
SET lock_timeout = '5s';
ALTER TABLE job_periodics ADD COLUMN IF NOT EXISTS paused_at timestamptz;
```

SQLite — `ADD COLUMN` has no `IF NOT EXISTS` there, so this block is for a migration tool that runs it once:

<!-- upgrade-ddl:sqlite:pause -->
```sql
ALTER TABLE job_periodics ADD COLUMN paused_at datetime;
```

**After the deploy**, every schedule written before the migration is not paused and keeps firing on its
cadence. Pause one with `PausePeriodic` (`flywheel schedule pause`) once the Scheduler runs a release with
the pause.

**During a rolling deploy** a Scheduler of the older release does not read `paused_at`, so it fires a
paused schedule: pause schedules only once no Scheduler of the older release is running. One Scheduler
runs per database (see [`CONTRACT.md`](CONTRACT.md)), so that is once the deploy has replaced it.

Right after the migration, an older-release process on PostgreSQL may fail one statement on the table the
migration changed with `cached plan must not change result type` (SQLSTATE `0A000`): its driver cached a
`SELECT *` plan before the column was added. The driver drops the plan and the retry succeeds; the error
is a one-off per connection, not a sign the migration went wrong.

**To verify**, `flywheel schedule ls` lists every schedule, with PAUSED "-" until an operator pauses one.

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema. They do not read the pause, so a schedule paused under a newer release fires again under them;
deactivate one that must stay off (`SetPeriodicActive`, or `Active: false` in its declaration) before you
roll back. Nothing needs to be dropped. If you want the schema back as it was, drop
`job_periodics.paused_at` and what the later releases added — but only after no Scheduler of a newer
release is running, since it refuses to start without the column.

<br>

## From a release before the stats tables

A database a release before the stats tables installed lacks more than the later releases add: the
analytics columns on `job_runs`, the three stats tables, and one index. `Migrate` adds all of it, with the
later releases' additions, in one call. A hand-written migration applies the statements below first, then
[the schedule pause's](#from-a-release-before-the-schedule-pause), then
[the audit history's](#from-a-release-before-the-audit-history), then
[the kind catalog's](#from-a-release-before-the-kind-catalog), then
[the error groups'](#from-a-release-before-the-error-groups), then
[the node registry's](#from-a-release-before-the-node-registry), then
[the schedule columns'](#from-a-release-before-the-schedule-columns), then
[the progress and limit columns'](#from-a-release-before-the-progress-and-limit-columns), then
[the run logs'](#from-a-release-before-the-run-logs).

| Object | Kind | Purpose |
|---|---|---|
| `job_runs.kind`, `job_runs.queue` | column, `text NOT NULL DEFAULT ''` | per-kind and per-queue stats without a join |
| `job_runs.queue_wait_ms` | column, nullable | how long each attempt waited for a worker |
| `job_runs.job_state` | column, nullable | the state each attempt's finalize applied — splits a retried failure from a final one |
| `job_runs.superseded` | column, `boolean NOT NULL DEFAULT false` | a durable record that an attempt finished after its claim was gone |
| `job_run_finishes` | table | the finish log: `(finished_at, run_id)`, which makes runs searchable by finish time |
| `job_stats_hourly` | table | the hourly rollups trends and baselines read |
| `job_stats_progress` | table | one row: the hours the rollups cover, so a missing hour is known to be empty |
| `jobs_finished` | index on `jobs` | "recently finished", newest first, per terminal state |

None of it is backfilled at migration time: old rows keep the column defaults, and the read path resolves
what it needs from `jobs`. The finish log is backfilled by the runtime itself, after the deploy, as below.

PostgreSQL — the `ADD COLUMN`s are catalog-only changes on PostgreSQL 11+ (a constant default rewrites no
rows), but each takes a brief `ACCESS EXCLUSIVE` lock on `job_runs`, so run them with a lock timeout:

<!-- upgrade-ddl:postgres:stats -->
```sql
SET lock_timeout = '5s';
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS kind text NOT NULL DEFAULT '';
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS queue text NOT NULL DEFAULT '';
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS queue_wait_ms bigint;
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS job_state text;
ALTER TABLE job_runs ADD COLUMN IF NOT EXISTS superseded boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS job_run_finishes (
  finished_at timestamptz NOT NULL,
  run_id      text        NOT NULL,
  PRIMARY KEY (finished_at, run_id)
);
CREATE TABLE IF NOT EXISTS job_stats_hourly (
  bucket_start_unix bigint      NOT NULL,
  kind              text        NOT NULL,
  queue             text        NOT NULL,
  attempts          bigint      NOT NULL,
  success           bigint      NOT NULL,
  error             bigint      NOT NULL,
  timeout           bigint      NOT NULL,
  snooze            bigint      NOT NULL,
  cancelled         bigint      NOT NULL,
  crashed           bigint      NOT NULL,
  superseded        bigint      NOT NULL,
  discarded         bigint      NOT NULL,
  dur_count         bigint      NOT NULL,
  dur_sum_ms        bigint      NOT NULL,
  dur_max_ms        bigint      NOT NULL,
  dur_p50_ms        bigint      NOT NULL,
  dur_p95_ms        bigint      NOT NULL,
  dur_p99_ms        bigint      NOT NULL,
  dur_hist          jsonb       NOT NULL,
  slowest_run_id    text,
  wait_count        bigint      NOT NULL,
  wait_sum_ms       bigint      NOT NULL,
  wait_max_ms       bigint      NOT NULL,
  wait_p95_ms       bigint      NOT NULL,
  wait_hist         jsonb       NOT NULL,
  cost_micros_sum   bigint      NOT NULL,
  hist_version      bigint      NOT NULL,
  rolled_at         timestamptz NOT NULL,
  PRIMARY KEY (bucket_start_unix, kind, queue)
);
CREATE TABLE IF NOT EXISTS job_stats_progress (
  id                bigint      NOT NULL,
  covered_from_unix bigint      NOT NULL,
  covered_to_unix   bigint      NOT NULL,
  retain_from_unix  bigint      NOT NULL,
  version           bigint      NOT NULL,
  updated_at        timestamptz NOT NULL,
  PRIMARY KEY (id)
);
```

If your schema declares `job_runs.id` as `uuid` rather than `text`, declare `job_run_finishes.run_id` as
`uuid` too: the stats reads join the two.

SQLite:

<!-- upgrade-ddl:sqlite:stats -->
```sql
ALTER TABLE job_runs ADD COLUMN kind text NOT NULL DEFAULT '';
ALTER TABLE job_runs ADD COLUMN queue text NOT NULL DEFAULT '';
ALTER TABLE job_runs ADD COLUMN queue_wait_ms integer;
ALTER TABLE job_runs ADD COLUMN job_state text;
ALTER TABLE job_runs ADD COLUMN superseded numeric NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS job_run_finishes (
  finished_at datetime NOT NULL,
  run_id      text     NOT NULL,
  PRIMARY KEY (finished_at, run_id)
);
CREATE TABLE IF NOT EXISTS job_stats_hourly (
  bucket_start_unix integer  NOT NULL,
  kind              text     NOT NULL,
  queue             text     NOT NULL,
  attempts          integer  NOT NULL,
  success           integer  NOT NULL,
  error             integer  NOT NULL,
  timeout           integer  NOT NULL,
  snooze            integer  NOT NULL,
  cancelled         integer  NOT NULL,
  crashed           integer  NOT NULL,
  superseded        integer  NOT NULL,
  discarded         integer  NOT NULL,
  dur_count         integer  NOT NULL,
  dur_sum_ms        integer  NOT NULL,
  dur_max_ms        integer  NOT NULL,
  dur_p50_ms        integer  NOT NULL,
  dur_p95_ms        integer  NOT NULL,
  dur_p99_ms        integer  NOT NULL,
  dur_hist          JSON     NOT NULL,
  slowest_run_id    text,
  wait_count        integer  NOT NULL,
  wait_sum_ms       integer  NOT NULL,
  wait_max_ms       integer  NOT NULL,
  wait_p95_ms       integer  NOT NULL,
  wait_hist         JSON     NOT NULL,
  cost_micros_sum   integer  NOT NULL,
  hist_version      integer  NOT NULL,
  rolled_at         datetime NOT NULL,
  PRIMARY KEY (bucket_start_unix, kind, queue)
);
CREATE TABLE IF NOT EXISTS job_stats_progress (
  id                integer  NOT NULL,
  covered_from_unix integer  NOT NULL,
  covered_to_unix   integer  NOT NULL,
  retain_from_unix  integer  NOT NULL,
  version           integer  NOT NULL,
  updated_at        datetime NOT NULL,
  PRIMARY KEY (id)
);
```

The one new index, `jobs_finished`, is on `jobs` — the hottest table — so on a live PostgreSQL database
build it concurrently, as step 3 of the host-owned install does.

**After the deploy**, the runtime does the rest on its own once a Scheduler with `StatsRollupInterval` set
(or `flywheel serve`) is running:

1. **Its first rollup pass backfills the finish log** for every run the older release finalized
   (`BackfillRunFinishes`) — one pass over `job_runs` in primary-key batches, writing an entry only for the
   pre-upgrade rows. On SQLite it first makes sure every time is stored in UTC
   (`NormalizeRunTimestamps`, which `Migrate`, a Runner and the Scheduler run before they act too), because the older release
   wrote them in the clock's local zone. Every
   later backfill starts with one statement that asks whether any run still lacks its entry, and stops
   there when none does — so once the upgrade is done, a restart does not walk `job_runs` again.
2. **The rollup then works through history** a bounded number of hours per pass (`StatsMaxHoursPerPass`,
   24 by default), from the oldest finished run — but no further back than `StatsRetention` (400 days).
   While it catches up it logs `jobs: stats rollup catching up`, and a long `Stats` window answers
   `ErrStatsNotRolledUp`. To catch up at once instead, run `flywheel stats rebuild --from <oldest> --to
   <now>` (it backfills, then rebuilds), or `BackfillRunFinishes` followed by `RebuildStats`. A month at
   a million runs rolls up from scratch in under ten seconds. A rebuild of only the recent hours is safe
   too: the rollups never cover a range with a gap in it, so it rolls the hours between the rollup's
   progress and the ones you asked for as well (only those with runs cost a recompute).
3. **Old rows are read through `jobs`.** A run the older release wrote has `kind = ''`; the stats
   resolve its kind, queue, and — for a failed attempt — whether it discarded its job, through the job row.
   Nothing rewrites history.

**During a rolling deploy** the older release's runners write runs without the new columns and without
finish-log entries; the newer release's Scheduler backfills those on its first pass and once more ten minutes
later, which covers a deploy that overlaps for minutes. A backfilled run whose hour the rollup already
closed is counted by re-rolling that hour. If your deploy overlaps for longer, run `flywheel stats rebuild`
over the deploy window afterwards — a rebuild backfills before it recomputes.

**To roll back** to the older release, deploy its binaries: they run unchanged against the migrated
schema. To restore its schema as well, drop `job_stats_progress`, `job_stats_hourly`, `job_run_finishes`,
the `jobs_finished` index, the five `job_runs` columns, `job_periodics.paused_at`, `job_audit`,
`job_kinds`, `job_error_groups_hourly`, `job_queue_samples`, `job_runs.error_fingerprint`, `job_nodes`,
`job_queues`, the five later `job_periodics` columns (`source`, `paused_by_type`, `paused_by_id`,
`paused_reason`, `recent_jobs`), the six progress and limit columns, and `job_run_logs` — but only after no
binary of a newer release is running.
