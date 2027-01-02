package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// migrateTables and migrateIndexes are the schema objects Migrate must create on
// a bare database. They are the assertion oracle shared by the SQLite and (under
// the integration build tag) the PostgreSQL halves of the migrate test.
//
//nolint:gochecknoglobals // shared expectation fixtures for the migrate tests
var (
	migrateTables = []string{
		"jobs", "job_runs", "job_periodics", "limiter_buckets", "limiter_holds", "job_run_finishes", "job_stats_hourly",
		"job_audit", "job_kinds", "job_error_groups_hourly", "job_queue_samples", "job_nodes", "job_queues",
		"job_run_logs", "job_limits", "job_keys", "job_key_nudges",
	}
	// migrateJobColumns are jobs columns whose absence is silent rather than
	// loud: the runtime writes them through a map-valued Updates, which a missing
	// column turns into a query error at the first claim rather than a failure at
	// install time. lease_token is the fence, so a schema without it is one in
	// which finalize matches no row and every attempt reads as superseded.
	migrateJobColumns = []string{"lease_token"}
	migrateIndexes    = []string{
		"jobs_unique_key",
		"jobs_active_key",
		"jobs_ready",
		"jobs_parent_state",
		"jobs_source",
		"jobs_running_leased",
		"jobs_expiry",
		"jobs_held",
		"jobs_limit_held",
		"jobs_limit_used",
		"jobs_state",
		"idx_jobs_deleted_at",
		"jobs_finished",
		"job_runs_job_attempt",
		"idx_job_periodics_slug",
		"limiter_holds_resource",
		"limiter_holds_expiry",
		"job_audit_target",
		"job_audit_created",
		"job_error_groups_fingerprint",
		"job_queue_samples_time",
		"job_nodes_heartbeat",
		"job_keys_wake",
		"job_run_logs_job",
	}
)

// sqliteHasIndex reports whether a named index exists in a SQLite database.
func sqliteHasIndex(t *testing.T, db Executor, name string) bool {
	t.Helper()
	var count int64
	if err := db.QueryRow(context.Background(),
		`SELECT count(*) FROM sqlite_master WHERE type = 'index' AND name = $1`, name,
	).Scan(&count); err != nil {
		t.Fatalf("sqliteHasIndex(%s): %v", name, err)
	}
	return count > 0
}

// catalogHasTable reports whether db's database has a table named name, in the
// current schema on PostgreSQL, read from the catalog.
func catalogHasTable(t testing.TB, db Executor, name string) bool {
	t.Helper()
	query := `SELECT count(*) FROM information_schema.tables
		WHERE table_schema = current_schema() AND table_name = $1 AND table_type = 'BASE TABLE'`
	if dialectOf(db) == DialectSQLite {
		query = `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = $1`
	}
	return queryInt(t, db, query, name) > 0
}

// catalogHasColumn reports whether table has a column named column in db's
// database, in the current schema on PostgreSQL, read from the catalog.
func catalogHasColumn(t testing.TB, db Executor, table, column string) bool {
	t.Helper()
	query := `SELECT count(*) FROM information_schema.columns
		WHERE table_schema = current_schema() AND table_name = $1 AND column_name = $2`
	if dialectOf(db) == DialectSQLite {
		query = `SELECT count(*) FROM pragma_table_info($1) WHERE name = $2`
	}
	return queryInt(t, db, query, table, column) > 0
}

// TestMigrateSQLite proves Migrate stands up the full schema on a bare SQLite
// database (standalone mode) and is idempotent on a second call.
func TestMigrateSQLite(t *testing.T) {
	t.Parallel()
	db := newBareSQLite(t)

	if err := Migrate(t.Context(), db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	for _, table := range migrateTables {
		if !catalogHasTable(t, db, table) {
			t.Errorf("expected table %q to exist after Migrate", table)
		}
	}
	for _, col := range migrateJobColumns {
		if !catalogHasColumn(t, db, "jobs", col) {
			t.Errorf("expected column jobs.%s to exist after Migrate", col)
		}
	}
	for _, idx := range migrateIndexes {
		if !sqliteHasIndex(t, db, idx) {
			t.Errorf("expected index %q to exist after Migrate", idx)
		}
	}

	// Idempotent: a second Migrate must not error (every file recorded, every
	// index matching).
	if err := Migrate(t.Context(), db); err != nil {
		t.Fatalf("Migrate (second call): %v", err)
	}
}

// TestMigrateSQLiteIdempotencyEnforced proves the correctness-bearing
// jobs_unique_key partial unique index is actually enforced after Migrate: a
// duplicate non-null unique_key insert is rejected, and the runtime's own
// collision check (isUniqueViolation) reads the error as a unique violation.
func TestMigrateSQLiteIdempotencyEnforced(t *testing.T) {
	t.Parallel()
	migrateIdempotencyEnforcedSuite(t, bareSQLiteOpener)
}

// migrateIdempotencyEnforcedSuite is the body of TestMigrateSQLiteIdempotencyEnforced and its
// PostgreSQL twin.
func migrateIdempotencyEnforcedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	if err := Migrate(t.Context(), db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	ctx := context.Background()
	uk := "idempotency-key-1"
	first := newJobRowWithUniqueKey(ids.NewID(), &uk)
	if err := createJob(ctx, db, &first); err != nil {
		t.Fatalf("first insert: %v", err)
	}

	dupKey := uk
	second := newJobRowWithUniqueKey(ids.NewID(), &dupKey)
	err := createJob(ctx, db, &second)
	if err == nil {
		t.Fatal("expected duplicate unique_key insert to be rejected, got nil error")
	}
	if !isUniqueViolation(err) {
		t.Fatalf("expected a unique violation, got %v", err)
	}

	// The partial index excludes NULL unique_key: two NULL-key jobs must both
	// insert (no false idempotency collision).
	a := newJobRowWithUniqueKey(ids.NewID(), nil)
	b := newJobRowWithUniqueKey(ids.NewID(), nil)
	if err := createJob(ctx, db, &a); err != nil {
		t.Fatalf("null-key insert a: %v", err)
	}
	if err := createJob(ctx, db, &b); err != nil {
		t.Fatalf("null-key insert b: %v", err)
	}
}

// TestMigrateNilDB guards the nil-db precondition.
func TestMigrateNilDB(t *testing.T) {
	t.Parallel()
	if err := Migrate(t.Context(), nil); err == nil {
		t.Fatal("expected an error for a nil db")
	}
}

// TestIndexSetMatchesTheMigrateOracle ties the exported IndexSet back to
// migrateIndexes, the hand-written list this file asserts Migrate creates on a
// real database. migrateIndexes is deliberately an *independent* oracle — it is
// literal names, not derived from the package under test — so this assertion is
// what proves IndexSet describes the same schema Migrate installs. Deriving the
// oracle from IndexSet instead would make both halves agree by construction and
// prove nothing.
func TestIndexSetMatchesTheMigrateOracle(t *testing.T) {
	t.Parallel()
	for _, dialect := range []string{"postgres", "sqlite"} {
		set, err := IndexSet(dialect)
		if err != nil {
			t.Fatalf("IndexSet(%q): %v", dialect, err)
		}
		names := make([]string, len(set))
		for i, idx := range set {
			names[i] = idx.Name
		}
		if len(names) != len(migrateIndexes) {
			t.Fatalf("IndexSet(%q): got %d indexes, want %d", dialect, len(names), len(migrateIndexes))
		}
		for i := range names {
			if names[i] != migrateIndexes[i] {
				t.Errorf("IndexSet(%q)[%d] = %q, want %q", dialect, i, names[i], migrateIndexes[i])
			}
		}
	}
}

// newJobRowWithUniqueKey builds a minimal valid jobs row for migrate tests.
func newJobRowWithUniqueKey(id string, uniqueKey *string) jobRow {
	now := time.Now()
	return jobRow{
		ID:          id,
		CreatedAt:   now,
		UpdatedAt:   now,
		Metadata:    jsonText("{}"),
		Kind:        "test.kind",
		Queue:       "default",
		Args:        jsonText("{}"),
		Priority:    100,
		State:       "available",
		MaxAttempts: 25,
		ScheduledAt: now,
		UniqueKey:   uniqueKey,
		Tags:        jsonText("[]"),
	}
}
