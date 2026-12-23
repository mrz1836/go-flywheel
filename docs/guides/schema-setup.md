# Schema setup

How the runtime's tables, indexes and storage parameters get into your database: the two install paths,
how to choose between them, and how to check an installed schema for drift. Read it before the first deploy,
and again before you share a database with an application schema.

<br>

## Contents

- [Pick exactly one install path](#pick-exactly-one-install-path)
- [Library-owned](#library-owned)
- [Host-owned](#host-owned)
- [Index and storage drift](#index-and-storage-drift)

<br>

## Pick exactly one install path

`go-flywheel` owns sixteen tables, the ones its schema files create — `jobs`, `job_runs`, and `job_periodics`;
`limiter_buckets` and `limiter_holds` for the shared database-backed limiter (additive: empty unless you
construct a `DBLimiter`); `job_run_finishes`, `job_stats_hourly`, and `job_stats_progress`, the finish
log every finalize writes and the stats rollup's tables; `job_audit`, the history every control
writes; `job_kinds`, the kind catalog `PublishKinds` writes (empty unless you publish one);
`job_error_groups_hourly`, the error groups the stats rollup writes beside its hours;
`job_queue_samples`, each queue's depth over time (empty unless a Scheduler samples queues);
`job_nodes`, one row per process lifetime of a registering Node (empty unless a Node sets
`RegistryInterval`); `job_queues`, the queues an operator paused, by whom, and why;
`job_run_logs`, the lines workers logged during each attempt (empty unless a Runner sets
`CaptureLogs`); and `job_leaders`, the lease the Schedulers elect their leader through — and there are
**two ways to install them. Pick exactly one.** They are not layers;
running both means two migration authorities against one database.

| Question | **Library-owned** | **Host-owned** |
|---|---|---|
| Who creates the tables? | `Migrate(ctx, db)` | your migration tool, from `Migrations()` or `SchemaSQL()` |
| Who creates the indexes? | `Migrate(ctx, db)` | you, with `InstallIndexes` (the set is `IndexSet(dialect)`) |
| Who sets the storage parameters? | `Migrate(ctx, db)` | you, with `InstallStorageParameters` |
| Who owns migration history? | `Migrate`, in `job_schema_migrations` | your migration tool, in a table of its own |
| Does the runtime run DDL at startup? | yes, every start | no |
| Is a co-located host schema safe? | only if the host's tooling excludes all sixteen tables and `job_schema_migrations` | yes — the tables are in your migrations |
| **Pick this when** | the database is the runtime's alone: a dedicated queue database, a CLI, a local SQLite file | the runtime's tables share a database with an application schema |

**The last row is the rule: a shared database means host-owned.** If your app's own tables live in the
same database, your migration tool must know about all sixteen — a tool that cannot see them will happily
propose dropping them. A tool told to leave the runtime's tables alone by name needs every name above. On
PostgreSQL, the tables can also live in a schema of their own, selected with `search_path`
([A schema of its own](../INTEGRATING.md#a-schema-of-its-own)).

<br>

## Library-owned

**Library-owned** — one call, no external tooling:

```go
import "github.com/mrz1836/go-flywheel"

if err := flywheel.Migrate(ctx, db); err != nil { // db is a flywheel.Executor: flywheel.WrapSQL(sqlDB) or pgxexec.Wrap(pool)
    return err
}
```

`Migrate` creates the tables from versioned SQL files embedded in the module, one set for PostgreSQL and
one for SQLite, and records each file it applies in `job_schema_migrations`; then it sets the `jobs`
table's storage parameters and applies the partial and unique indexes, comparing each with the catalog.
It is idempotent against an up-to-date schema — a re-run only reads, and creates and changes nothing — so
it is safe to run on every deploy, and it refuses to run if a file it already applied has changed. It also
refuses a database that has the runtime's tables but no recorded version, with
`ErrSchemaUnversioned` and before any change: [A database without a version
table](../DATABASE.md#a-database-without-a-version-table) says what to do. See [The schema in SQL
files](../DATABASE.md#the-schema-in-sql-files) for the rest.

<br>

## Host-owned

**Host-owned** — your migration tool applies the schema files, you apply the indexes:

```bash
# 1. Vendor the schema files into a directory of their own, in your tool's shape, and apply them
#    with a history table of their own: their versions count from 0001, beside your app's.
flywheel schema export --dialect postgres --format goose --dir db/migrations/flywheel
goose -dir db/migrations/flywheel -table flywheel_goose_db_version postgres "$DATABASE_URL" up
```

```go
// 2. In your install/deploy path, right after you apply your migrations.
if err := flywheel.InstallStorageParameters(ctx, db); err != nil {
    return err
}
if err := flywheel.InstallIndexes(ctx, db); err != nil {
    return err
}
```

`--format` also writes golang-migrate's `NNNN_slug.up.sql` and plain `NNNN_slug.sql`, and
`flywheel.Migrations(dialect)` returns the same files as an `fs.FS`. Re-export on every upgrade: files
already vendored are left alone, and a vendored file that was edited stops the export. A tool that diffs a
desired state against its migration directory, such as Atlas, needs the runtime's tables in that desired
state too, or it proposes dropping them: include the exported files there, which create the tables and
nothing else. `flywheel schema sql` (`flywheel.SchemaSQL`) prints the whole schema as one script, indexes
and storage parameters included, for comparing a live database with everything the runtime expects. A
database your tool built before the schema files existed moves onto them with `flywheel schema diff`;
[Upgrading an existing database](../INTEGRATING.md#upgrading-an-existing-database) has the routine for
each mode.

Step 2 is **not optional and not an optimization.** The schema files give your tool the tables and
columns; they do not create the indexes, because the install compares each one's definition with the
catalog and can build it concurrently, which a migration file cannot. `IndexSet` declares eighteen
indexes, and four of them are correctness-bearing: `jobs_unique_key`, `jobs_unique_active_key`, `job_runs_job_attempt`, and
`idx_job_periodics_slug`. Without `jobs_unique_key` and `jobs_unique_active_key` the database accepts
duplicate enqueues and **`ErrAlreadyEnqueued` is never returned.** Use `flywheel.IndexSet(dialect)` when
you want them classified:

```go
for _, idx := range must(flywheel.IndexSet("postgres")) {
    if idx.Kind == flywheel.IndexCorrectness {
        // omitting this one does not cost throughput — it removes a guarantee
    }
}
```

> **Apply the indexes to a database; do not paste them into a generated migration.** A migration runs
> each one as a plain `CREATE INDEX` inside a transaction, which blocks the table's writers for the whole
> build and is skipped, not corrected, when an index of that name already exists. Run them as an install
> step instead: a versioned diff compares the directory against the desired state and never inspects the
> live database, so indexes created outside the directory are invisible to it. (A declarative `schema
> apply` *does* inspect the database and would drop them, which is one more reason a shared database wants
> versioned mode.)

<br>

## Index and storage drift

**The install compares indexes by definition, not by name.** `CREATE INDEX IF NOT EXISTS` matches on the
name alone, so a database already carrying an index of that name keeps its old definition through an
install that reports success — a re-keyed index or a dropped `WHERE` predicate lands nowhere and the
claim it was meant to serve quietly runs the slow plan. So the install reads each definition back from
the catalog: an absent index is created, a matching one is left alone, and one whose definition has
**drifted** is reported rather than silently kept — `InstallIndexes` and `Migrate` return an error
naming the index, what is installed, and what is expected. Call `InspectIndexes(ctx, db)` to make that a
CI parity check: it reports every index that is absent or drifted and writes nothing, so a host that owns
its schema can assert it matches the runtime without copying a normalizer. To correct drift in place, set
`IndexOpts{Reconcile: true}` (or `MigrateOpts{Reconcile: true}`) — it drops and recreates the drifted
index, which takes an `ACCESS EXCLUSIVE` lock on the table for the rebuild, so it is opt-in and the
default leaves that lock to you. `InspectStorageParameters(ctx, db)` gives the same parity check for the
`jobs` storage parameters, which the unconditional `ALTER TABLE … SET` install converges on its own.

> Only PostgreSQL and SQLite are supported, because both express the partial indexes the runtime relies
> on. Every entry point returns `flywheel.ErrUnsupportedDialect` for anything else rather than silently
> dropping idempotency. The module takes **no** hard dependency on Atlas or any external migration tool.

<br>

---

[All documentation](../README.md) · Related: [Deploys and job kinds](deploys-and-kinds.md), [The scheduler and retention](scheduler-and-retention.md)
