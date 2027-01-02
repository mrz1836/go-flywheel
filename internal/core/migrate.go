package core

import (
	"context"
	"fmt"
	"time"
)

// Migrate is the library-owned install: it brings up the runtime's tables — the
// three job tables (jobs, job_runs, job_periodics), the two limiter tables
// (limiter_buckets, limiter_holds) the DBLimiter uses, the three stats tables
// (job_run_finishes, the finish log every finalize writes; job_stats_hourly, the
// rollup; and job_stats_progress, the hours the rollup covers), job_audit, the
// history every control writes, job_kinds, the kind catalog PublishKinds
// writes, job_error_groups_hourly, the error groups the stats rollup writes,
// job_queue_samples, the queue depths a Scheduler samples, job_nodes, the rows a
// registering Node heartbeats, job_queues, the queues an operator paused,
// job_run_logs, the lines a Runner with CaptureLogs captures, job_leaders,
// the lease the Schedulers elect their leader through, job_limits, the rules of
// the limits per key, job_keys, the keys in use, and job_key_nudges, those
// that the runtime is to look at again — with their
// NOT-NULL constraints, column defaults, and the jobs soft-delete
// column, plus the partial and unique indexes and the storage parameters. A
// host in this mode calls Migrate(ctx, db) and nothing else. The limiter tables are
// additive: a host that never constructs a DBLimiter simply leaves them empty.
//
// # Choosing an install mode
//
// The runtime owns nineteen tables and there are two ways to install them. They are
// not layers. A host picks exactly one; running both means two migration
// authorities against one database.
//
//	Question                      Library-owned            Host-owned
//	----------------------------  -----------------------  -------------------------------
//	Who creates the tables?       Migrate(ctx, db)         your migration tool, from
//	                                                       Migrations or SchemaSQL
//	Who creates the indexes?      Migrate(ctx, db)         you, with InstallIndexes
//	Who owns migration history?   Migrate, in              your migration tool, in its
//	                              job_schema_migrations    own table
//	Runtime runs DDL at startup?  yes, every start         no
//	Co-located host schema safe?  only if the host's       yes — the tables are in
//	                              tooling excludes the     your migrations
//	                              runtime tables and
//	                              job_schema_migrations
//	Pick this when                the database is the      the runtime's tables share a
//	                              runtime's alone          database with an app schema
//
// The last row is the rule: a shared database means host-owned. A migration tool
// that cannot see the runtime tables will propose dropping them, and a runtime
// that runs its own DDL inside a versioned schema is a second migration
// authority with no coordination. A host-owned database never has
// job_schema_migrations, and nothing in the runtime reads it there: the startup
// checks and InspectSchema read the catalog. Migrate refuses a
// host-owned database with ErrSchemaUnversioned. Moving from one mode to the
// other takes one step, which docs/INTEGRATING.md ("Switching modes") describes.
//
// The half a host most often misses is the indexes. The schema files create
// tables and columns only: the indexes are applied at every deploy by
// [InstallIndexes], because the runtime compares each one's definition with the
// catalog and can build it concurrently. Four are correctness-bearing (see
// [IndexSet]), so a host-owned schema installed without [InstallIndexes] is one
// in which idempotent enqueue silently does not work.
//
// # Using Migrate
//
// Call it against a bare SQLite or PostgreSQL database the runtime is the only
// writer of.
//
// It creates the tables from versioned SQL files embedded in the module, one set
// per dialect (the files Migrations returns), and records each file it applies
// in job_schema_migrations: its version, its name, the SHA-256 of its bytes, and
// when it was applied, in UTC. Each file runs in its own transaction with its
// record. On a database that already has job_schema_migrations, Migrate first
// checks each recorded file this release carries against its own copy: if one
// was edited, it fails naming the file and changes nothing. Then it applies the
// files not yet recorded. A database that has any of the tables but no
// recorded version is refused with ErrSchemaUnversioned: see MigrateWithOptions.
//
// The indexes it applies are IndexSet for db's dialect, in that order, through
// the same apply path [InstallIndexes] uses, and the storage parameters are
// StorageParameterSet for it, through the path [InstallStorageParameters]
// uses. On PostgreSQL those tune jobs and job_keys for their update rate; on
// SQLite there are none to apply.
//
// Migrate is idempotent against an up-to-date schema: every schema file is
// recorded, no table lacks a column, and every index already matches, so
// repeated calls change nothing. Such a call only reads: the version, one
// catalog query for the tables' columns, and the storage parameters and
// indexes. On SQLite it also reads each table once, in one statement, for a
// time stored in another zone than UTC (NormalizeRunTimestamps). It opens no
// transaction and, on SQLite, takes no write lock, so a host that runs Migrate
// at every start or command does not wait on a long-running process writing to
// the same file. Against a database whose index definition has drifted from the
// runtime's it fails loudly by default — with an IndexDriftError naming the
// drift — rather than leaving the stale index in place; set
// MigrateOpts.Reconcile to rebuild it instead. See MigrateOpts.Reconcile for
// the lock that takes.
//
// Migrate is MigrateWithOptions(ctx, db, MigrateOpts{}), which says what
// cancelling ctx does.
func Migrate(ctx context.Context, db Executor) error {
	return MigrateWithOptions(ctx, db, MigrateOpts{})
}

// MigrateOpts configures MigrateWithOptions. The zero value is the library-owned
// install: the runtime brings up its own tables and indexes against a database it
// is the only writer of.
//
// Upgrading a live PostgreSQL database that running workers are writing to wants
// Concurrently and LockTimeout set — see the upgrade runbook in
// docs/INTEGRATING.md. Its fields mirror IndexOpts exactly.
type MigrateOpts struct {
	// Reconcile drops and recreates any index whose installed definition has
	// drifted from the runtime's, rather than failing with an IndexDriftError. It
	// is off by default, uniform with InstallIndexes: the rebuild takes a table-wide
	// ACCESS EXCLUSIVE lock, and a Migrate on every start that could take one
	// uninvited is a stall under load. A drifted database therefore fails Migrate
	// loudly by default — recoverable — until a host either sets this or corrects
	// the index by hand. See IndexOpts.Reconcile for the lock this takes.
	//
	// An absent index is still created and a matching one still left alone; this
	// governs only what happens to a drifted one.
	Reconcile bool

	// Concurrently creates absent indexes with CREATE INDEX CONCURRENTLY on
	// PostgreSQL, so adding an index to a loaded table never blocks its writers.
	// See IndexOpts.Concurrently.
	Concurrently bool

	// LockTimeout, when positive, bounds how long each schema statement waits for
	// its table lock on PostgreSQL. A statement that cannot get its lock fails the
	// Migrate instead of queueing every later query on the table behind it; retry
	// it. Zero waits indefinitely. See IndexOpts.LockTimeout.
	//
	// Each step commits on its own: every schema file, every table whose missing
	// columns are added, every storage parameter statement, and every plain index
	// build or drop runs in its own short transaction under SET LOCAL lock_timeout. That
	// is what keeps the timeout from lengthening the very stall it guards against
	// — a lock is held only for the statement that needed it, so the ACCESS
	// EXCLUSIVE lock an ADD COLUMN takes on job_runs is released the moment
	// job_runs is done, not held while the rest of the schema is migrated. A
	// Migrate that fails part-way therefore leaves the steps before the failure
	// applied; every step can run again, so the retry completes it.
	LockTimeout time.Duration

	// ExtraIndexes are indexes the host chooses to install beside IndexSet's,
	// such as entries of ExplorerIndexSet: installed, repaired, and reconciled by
	// the same rules, after them. A name IndexSet declares, or one given twice, is
	// refused before any statement runs. Nil installs IndexSet's alone. See
	// IndexOpts.ExtraIndexes.
	ExtraIndexes []Index
}

// MigrateWithOptions installs the schema per opts: the schema files (see
// Migrate), then any table or column the runtime declares that a table lacks,
// then, on SQLite, the times stored in another zone than UTC rewritten in it
// (NormalizeRunTimestamps), then StorageParameterSet's statements, then
// IndexSet's statements in order, then opts.ExtraIndexes.
//
// A host whose migration tool applies the schema files (Migrations) wants
// InstallIndexes and InstallStorageParameters instead: together they apply
// everything Migrate does except the tables themselves and their record.
//
// The index step reconciles by definition, not by name: it creates an absent
// index, leaves a matching one alone, and — with opts.Reconcile unset — fails
// with an IndexDriftError on one whose definition has drifted rather than
// silently keeping the stale index. Set opts.Reconcile to rebuild it in place. Once
// every index is in place, it drops those that earlier releases installed and this one
// has replaced.
//
// # Upgrading
//
// Against a database v0.44.0 or a later release migrated, Migrate is the
// upgrade: it applies the schema files job_schema_migrations does not record. It
// then adds back any table or column that was dropped by hand. It never changes a
// column's type or default, and rewrites no row but, on SQLite, one that holds a
// time in another zone than UTC. A missing column it cannot add, one that is NOT
// NULL without a default or part of a primary key, stops it with a
// *SchemaIncompatibleError before it adds any.
//
// A database that has any of the runtime's tables but no recorded version is
// refused with ErrSchemaUnversioned, before anything is written: Migrate cannot
// tell which files it already holds. v0.43 or an older release migrated it last,
// and opening it once with v0.47.0 records the version; or a host's own migration
// tool owns it, and Migrate is the wrong call. docs/DATABASE.md ("A database
// without a version table") has both routes.
//
// The columns and tables a release adds are additive — defaulted or
// nullable — so they land without rewriting a row (on PostgreSQL 11+ a constant
// default is a catalog change only), and binaries still running the older
// release keep working against the result. Migrate, then deploy.
//
// Version 4 of the schema is the exception: it converts jobs.barrier_kind and
// jobs.barrier_spec, which v0.50.0 and older releases read and write, and drops them.
// Stop every process of such a release before Migrate crosses it, and don't start one
// again. Its Migrate would put the two columns back, and then nothing of this release
// starts (ErrSchemaOutdated). Once that release is stopped, Migrate converts what it wrote
// and drops the columns again, in one transaction. docs/UPGRADING.md has the steps.
//
// # Concurrent callers
//
// On PostgreSQL, handed an executor that can lend it a connection (a
// ConnPinner, as WrapSQL over a *sql.DB and pgxexec.Wrap over a *pgxpool.Pool
// are), the whole migration runs on one pinned connection holding a
// session-level advisory lock scoped to the target schema (see
// withMigrationLock), so two processes migrating the same schema at once — two
// `flywheel serve` instances starting together — run one after the other: the
// second finds the schema current and does nothing. Without it both would race
// the same CREATE TABLE and one would fail with a duplicate-object error. Handed
// any other executor, such as a transaction, Migrate runs without the lock, and
// serializing concurrent migrations is the caller's to arrange. SQLite has no such
// lock: two processes installing or upgrading one database at the same moment can
// fail one of them on a table or column the other just added, and its retry finds the
// work done.
//
// # Cancelling
//
// ctx reaches every statement, and the wait for the migration lock. When it
// ends, Migrate gives up with an error that wraps ctx's, and leaves the steps it
// committed: each can run again, so the next Migrate with the same options carries
// on from there.
//
// On PostgreSQL the statement in flight is cancelled too, with one exception: a
// concurrent build of a correctness index (IndexCorrectness) that has started
// runs to its end, and Migrate returns ctx's error after it. Cancelled, it would
// leave an invalid unique index, and the database could accept a duplicate until the next
// Migrate built it again (see IndexOpts.Concurrently).
//
// On SQLite the statement in flight finishes first, and Migrate gives up before
// the next one: cancelling a statement can close its connection, and with it an
// in-memory database. A statement can wait out the connection's busy_timeout
// for another process's write lock.
//
// ctx's clock, if it carries one, is not read: job_schema_migrations records the
// wall-clock time each file was applied.
func MigrateWithOptions(ctx context.Context, db Executor, opts MigrateOpts) error {
	if db == nil {
		return fmt.Errorf("flywheel: Migrate: db is nil")
	}
	// A colliding extra index is refused before the tables are touched, not
	// after, when the index step would find it.
	if err := checkExtraIndexes(runtimeIndexes(), opts.ExtraIndexes); err != nil {
		return fmt.Errorf("flywheel: Migrate: %w", err)
	}
	exclusively := withMigrationLock
	if dialectOf(db) == DialectSQLite {
		exclusively = betweenStatements
	}
	if err := exclusively(ctx, db, func(conn Executor) error {
		return migrateSchema(ctx, conn, opts)
	}); err != nil {
		return fmt.Errorf("flywheel: Migrate: %w", err)
	}
	return nil
}

// migrateSchema applies the schema files (refusing a database whose tables
// have no recorded version), then fills any column gap and converts the columns that an
// older release has put back (repairSchema), then on SQLite rewrites in UTC
// the times an earlier release stored in another zone (NormalizeRunTimestamps),
// then applies the storage parameters, then the indexes. The order is
// load-bearing rather than tidy: fillfactor governs only pages written after it
// is set, so applying it after rows exist leaves every existing page at the old
// target. On SQLite the storage step is a no-op.
//
// The repair compares the tables with the latest expected catalog, which finds both
// things that ErrSchemaOutdated tells an operator to run Migrate for: a table or column
// that was dropped by hand, and a column that is back. On an up-to-date database it is one
// catalog read: no transaction, no DDL and no write. Every statement runs on
// ex, the connection the caller pinned and locked.
func migrateSchema(ctx context.Context, ex Executor, opts MigrateOpts) error {
	if err := applySchemaFiles(ctx, ex, txEach(ex), opts.LockTimeout); err != nil {
		return err
	}
	if err := repairSchema(ctx, ex, txEach(ex), opts.LockTimeout); err != nil {
		return err
	}
	if _, err := NormalizeRunTimestamps(ctx, ex); err != nil {
		return err
	}
	if err := applyStorageParameters(ctx, ex, opts.LockTimeout); err != nil {
		return err
	}
	return applyIndexes(ctx, ex, IndexOpts(opts))
}

// migrationLockClass is the first key of the advisory lock that serializes
// migrations of one schema on PostgreSQL: "flym" as an int32. It is distinct
// from statsLockClass ("flyw"), which serializes writers of one stats rollup
// hour, so the two can never contend; the second key is the target schema's
// name hashed with hashtext, so migrations of different schemas in one database
// do not wait on each other.
const migrationLockClass = 0x666c796d

// migrationLockPoll is how long a migration waiting on another one sleeps between
// attempts to take the lock.
const migrationLockPoll = 100 * time.Millisecond

// withMigrationLock runs fn on one pinned connection while holding the
// migration advisory lock for ex's current schema, on PostgreSQL, when ex is a
// ConnPinner. Any other executor (a transaction, whose caller owns the
// serialization, or one that cannot lend a connection) runs fn against ex
// directly, and so does any dialect but PostgreSQL. SQLite takes no lock:
// MigrateWithOptions runs it through betweenStatements instead.
//
// Three details make it safe:
//
//   - fn receives the pinned connection and must run every statement through it.
//     Taking a second pooled connection while the first is held would deadlock a
//     pool capped at one connection.
//   - The lock is taken with pg_try_advisory_lock in a poll loop, never with the
//     blocking pg_advisory_lock. A blocked pg_advisory_lock is a statement in
//     flight holding a snapshot, and CREATE INDEX CONCURRENTLY in the migration
//     that owns the lock waits for every older snapshot to end — so the waiter
//     and the owner would wait on each other until PostgreSQL broke the deadlock
//     by failing one. Between attempts the waiter holds no snapshot at all.
//   - The lock is session-scoped, so it outlives fn's own transactions. It is
//     released explicitly, and then the connection is closed rather than
//     returned to the pool (PinnedConn.Close), which ends the session — so even
//     a failed release cannot leave a pooled connection holding the lock and
//     blocking every later migration of the schema. Closing it matters for a
//     second reason: the driver caches each statement's plan per connection, and
//     a `SELECT *` this connection prepared before an ALTER TABLE added columns
//     would fail the next time it ran there ("cached plan must not change result
//     type").
func withMigrationLock(ctx context.Context, ex Executor, fn func(conn Executor) error) (err error) {
	pinner, ok := ex.(ConnPinner)
	if !ok || dialectOf(ex) != DialectPostgres {
		return fn(ex)
	}
	conn, err := pinner.PinConn(ctx)
	if err != nil {
		return fmt.Errorf("migration lock: pin connection: %w", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()

	if err := acquireMigrationLock(ctx, conn); err != nil {
		return err
	}
	defer func() {
		// Release before the connection is closed, so the next migration can take
		// the lock at once rather than when the server notices the session ended.
		// A failed release is no leak — closing the connection ends the session —
		// so it fails the migration only when nothing else did.
		_, unlockErr := conn.Exec(context.WithoutCancel(ctx),
			`SELECT pg_advisory_unlock($1, hashtext(COALESCE(current_schema(), '')))`, migrationLockClass)
		if err == nil && unlockErr != nil {
			err = fmt.Errorf("migration lock: release: %w", unlockErr)
		}
	}()
	return fn(conn)
}

// acquireMigrationLock polls pg_try_advisory_lock until it takes the migration
// lock or ctx ends. See withMigrationLock for why it never blocks in the server.
func acquireMigrationLock(ctx context.Context, conn Executor) error {
	for {
		var got bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1, hashtext(COALESCE(current_schema(), '')))`,
			migrationLockClass).Scan(&got); err != nil {
			return fmt.Errorf("migration lock: acquire: %w", err)
		}
		if got {
			return nil
		}
		if err := sleep(ctx, migrationLockPoll); err != nil {
			return fmt.Errorf("migration lock: acquire: %w", err)
		}
	}
}

// withLockTimeout runs fn against ex directly, or — on PostgreSQL with a positive
// timeout — inside a transaction (inTx) that scopes the timeout with SET LOCAL,
// so it can never leak onto a pooled connection another caller reuses.
func withLockTimeout(ctx context.Context, ex Executor, timeout time.Duration, fn func(tx Executor) error) error {
	if timeout <= 0 || dialectOf(ex) != DialectPostgres {
		return fn(ex)
	}
	return inTx(ctx, ex, func(tx Executor) error {
		if err := setLocalLockTimeout(ctx, tx, timeout); err != nil {
			return err
		}
		return fn(tx)
	})
}
