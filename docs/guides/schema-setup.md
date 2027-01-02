<a href="../../README.md"><picture>
  <source media="(prefers-color-scheme: dark)" srcset="../../.github/IMAGES/logo-dark.svg">
  <img src="../../.github/IMAGES/logo-light.svg" alt="go-flywheel" height="32">
</picture></a>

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

`go-flywheel` owns seventeen tables, the ones its schema files create: `jobs`, `job_runs`, and `job_periodics`;
`job_run_finishes`, `job_stats_hourly`, and `job_stats_progress`, the finish
log every finalize writes and the stats rollup's tables; `job_audit`, the history every control
writes; `job_kinds`, the kind catalog `PublishKinds` writes (empty unless you publish one);
`job_error_groups_hourly`, the error groups the stats rollup writes beside its hours;
`job_queue_samples`, each queue's depth over time (empty unless a Scheduler samples queues);
`job_nodes`, one row per process lifetime of a registering Node (empty unless a Node sets
`RegistryInterval`); `job_queues`, the queues an operator paused, by whom, and why;
`job_run_logs`, the lines workers logged during each attempt (empty unless a Runner sets
`CaptureLogs`); `job_leaders`, the lease the Schedulers elect their leader through; and `job_limits`, the
rules of the limits per key, `job_keys`, the keys in use (both empty unless you limit jobs), and `job_key_nudges`, the
keys that the runtime is to look at again, whose rows stay for seconds.

The first file creates two more, `limiter_buckets` and `limiter_holds`, which nothing but an older release uses. Leave them, or
[drop them](../UPGRADING.md#replace-a-dblimiter) once no process of such a release runs.

There are two ways to install them. Pick exactly one: using both puts two migration authorities on one
database.

| Question | **Library-owned** | **Host-owned** |
|---|---|---|
| Who creates the tables? | `Migrate(ctx, db)` | your migration tool, from `Migrations()` or `SchemaSQL()` |
| Who creates the indexes? | `Migrate(ctx, db)` | you, with `InstallIndexes` (the set is `IndexSet(dialect)`) |
| Who sets the storage parameters? | `Migrate(ctx, db)` | you, with `InstallStorageParameters` |
| Who owns migration history? | `Migrate`, in `job_schema_migrations` | your migration tool, in a table of its own |
| Does the runtime run DDL at startup? | yes, every start | no |
| Is a co-located host schema safe? | only if the host's tooling excludes all seventeen tables, the two old ones, and `job_schema_migrations` | yes: the tables are in your migrations |
| **Pick this when** | the database is the runtime's alone: a dedicated queue database, a CLI, a local SQLite file | the runtime's tables share a database with an application schema |

**The last row is the rule: a shared database means host-owned.** If your app's own tables live in the
same database, your migration tool must know about all seventeen: a tool that finds tables it doesn't know may
propose dropping them. A tool told to leave the runtime's tables alone by name needs every name above. On
PostgreSQL, the tables can also live in a schema of their own, selected with `search_path`
([A schema of its own](../INTEGRATING.md#a-schema-of-its-own)).

<br>

## Library-owned

One call, with no other tooling. `db` is your pool as an executor, `pgxexec.Wrap(pool)` or
`flywheel.WrapSQL(sqlDB)`:

<!-- snippet:library-owned -->
```go
if err := flywheel.Migrate(ctx, db); err != nil {
    return err
}
```

On a loaded PostgreSQL database, build the indexes without blocking writers:
`MigrateWithOptions(ctx, db, flywheel.MigrateOpts{Concurrently: true, LockTimeout: 5 * time.Second})`.

`Migrate` creates the tables from versioned SQL files embedded in the module, one set for PostgreSQL and
one for SQLite, and records each file it applies in `job_schema_migrations`; then it sets the storage
parameters of `jobs` and `job_keys` and applies the partial and unique indexes, comparing each with the catalog.
On an up-to-date schema it changes nothing, so it is safe to run on every deploy. On SQLite it also rewrites in
UTC any time an earlier release stored in another zone: stop that release's processes before you upgrade
([Time](../DATABASE.md#time)). It refuses to run if a file it already applied has changed. It also
refuses a database that has the runtime's tables but no recorded version, with
`ErrSchemaUnversioned` and before any change: [A database without a version
table](../DATABASE.md#a-database-without-a-version-table) says what to do. See [The schema in SQL
files](../DATABASE.md#the-schema-in-sql-files) for the rest.

<br>

## Host-owned

Your migration tool applies the schema files, and you apply the indexes:

```bash
# 1. Vendor the schema files into a directory of their own, in your tool's shape, and apply them
#    with a history table of their own: their versions count from 0001, beside your app's.
flywheel schema export --dialect postgres --format goose --dir db/migrations/flywheel
goose -dir db/migrations/flywheel -table flywheel_goose_db_version postgres "$DATABASE_URL" up
```

<!-- snippet:host-owned-install -->
```go
// 2. In your install or deploy path, right after you apply your migrations.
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

Step 2 is required. The schema files give your tool the tables and
columns; they do not create the indexes, because the install compares each one's definition with the
catalog and can build it concurrently, which a migration file cannot. `IndexSet` declares twenty-two
indexes, and four of them are correctness-bearing: `jobs_unique_key`, `jobs_active_key`, `job_runs_job_attempt`,
and `idx_job_periodics_slug`. Without `jobs_unique_key` and `jobs_active_key` the database accepts
duplicate enqueues, and `ErrAlreadyEnqueued` is never returned. Use `flywheel.IndexSet(dialect)` when
you want them classified:

<!-- snippet:index-set -->
```go
indexes, err := flywheel.IndexSet("postgres")
if err != nil {
    return nil, err
}
for _, idx := range indexes {
    if idx.Kind == flywheel.IndexCorrectness {
        required = append(required, idx.Name) // without it, a guarantee is gone, not just speed
    }
}
```

> **Apply the indexes to a database; do not paste them into a generated migration.** A migration runs
> each one as a plain `CREATE INDEX` inside a transaction, which blocks the table's writers for the whole
> build and is skipped, not corrected, when an index of that name already exists. Run them as an install
> step instead: a versioned diff compares the directory against the desired state and never inspects the
> live database, so indexes created outside the directory are invisible to it. (A declarative `schema
> apply` does inspect the database and would drop them, so use versioned mode on a shared database.)

<br>

## Index and storage drift

**The install compares indexes by definition, not by name.** `CREATE INDEX IF NOT EXISTS` matches the name
alone, so an index with an old key or without its `WHERE` clause would stay in place and slow the claim it
serves. `Migrate` and `InstallIndexes` read each definition from the catalog instead. They create an index that
is absent, leave one that matches, and return an error for one that has drifted, naming what is installed and
what is expected.

**To correct a drifted index,** set `IndexOpts{Reconcile: true}` or `MigrateOpts{Reconcile: true}`, which drops
and recreates it. The rebuild takes an `ACCESS EXCLUSIVE` lock on the table, so it is off by default.

**An index that a concurrent build left invalid,** cut short by a timeout or a killed session, is built again by the next
install ([An invalid index](../DATABASE.md#an-invalid-index)).

**An index that a release replaced is dropped** by the same two calls, once every index that the release declares is in
place ([A retired index](../DATABASE.md#a-retired-index)). Until then `InspectIndexes` lists it with `Retired` set.

**A runner that says an older release has migrated the database since** found two columns on `jobs` that the schema files
convert and drop, `barrier_kind` and `barrier_spec`. The `Migrate` of an older release adds them back. Stop every process of
that release. Then run `flywheel migrate`, or on a host-owned install the part of `0004_continuations.sql` that converts
them ([The runbook](../RUNBOOK.md#symptom-an-older-release-has-migrated-the-database-since)).

**To check for drift in CI,** call these. Each writes nothing, and returns an empty list for a database that
matches:

| Call | Reports |
|---|---|
| `InspectSchema(ctx, db)` | Missing tables and columns, and columns that an older release put back |
| `InspectSchemaWithOptions(ctx, db, InspectSchemaOpts{Strict: true})` | Those, and each column whose type, default or nullability differs, and each table whose primary key does |
| `InspectIndexes(ctx, db)` | Absent, drifted, invalid and retired indexes |
| `InspectStorageParameters(ctx, db)` | The storage parameters of `jobs` and `job_keys`, which every install sets again |

> Only PostgreSQL and SQLite are supported, because both express the partial indexes the runtime relies
> on. Any other dialect returns `flywheel.ErrUnsupportedDialect`. The module depends on no migration tool.

<br>

---

**Next: [The local daemon](local-daemon.md)** · [All documentation](../README.md) · Related: [Deploys and job kinds](deploys-and-kinds.md), [The scheduler and retention](scheduler-and-retention.md)
