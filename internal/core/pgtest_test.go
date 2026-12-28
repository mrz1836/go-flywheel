//go:build integration

package core

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // the PostgreSQL database/sql driver the fixtures open, registered as "pgx"
)

// NewPostgresIsolatedDB returns a test database bound to a freshly created Postgres
// schema carrying the runtime's full production schema — every table and every
// index, exactly what a host gets from Migrate. Each call mints a unique schema
// and its own connection pool, so callers can use t.Parallel safely even though
// the underlying database is shared with sibling tests. The schema is dropped on
// test cleanup.
//
// # Why the whole schema, not a reduced one
//
// The schema comes from Migrate rather than from a local DDL list so it cannot
// drift: there is one installer and every real caller uses it. An index-reduced
// fixture makes a passing test prove something other than what it says — and on
// Postgres that is sharper than on SQLite, because this is the only dialect that
// runs the SKIP LOCKED claim. Without jobs_ready that claim is a
// sequential scan under a row lock, so a concurrency test on a reduced schema
// exercises a plan production never uses.
//
// The standing rule that follows: no test file in this package carries local
// index DDL. A test that wants a deliberately reduced schema builds it from
// IndexSet through applyIndexKinds and says at the call site why.
//
// It is for this package's own tests. Those of other packages have an equivalent
// fixture in flywheeltest, which this package can't use: flywheeltest imports it,
// so that would be an import cycle.
func NewPostgresIsolatedDB(t testing.TB) *testDB {
	t.Helper()
	db := newPostgresSchema(t, "t")
	if err := Migrate(t.Context(), db); err != nil {
		t.Fatalf("migrate the isolated schema: %v", err)
	}
	return db
}

// newPostgresSchema mints a fresh, empty PostgreSQL schema, its name prefix
// followed by a unique suffix, drops it on cleanup, and returns the test
// database whose every connection resolves unqualified names in it. The name is
// quoted wherever it is written, so prefix can hold any character.
func newPostgresSchema(t testing.TB, prefix string) *testDB {
	t.Helper()

	dsn := requirePostgresDSN(t)
	ctx := context.Background()

	base, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("connect to the Postgres test database: %v", err)
	}
	t.Cleanup(func() { _ = base.Close() })

	schema := quoteIdent(fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), pgIsolatedSeq.Add(1)))
	if _, err := base.ExecContext(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`); err != nil {
		t.Fatalf("drop schema %s: %v", schema, err)
	}
	if _, err := base.ExecContext(ctx, `CREATE SCHEMA `+schema); err != nil {
		t.Fatalf("create schema %s: %v", schema, err)
	}

	pool, err := sql.Open("pgx", withSearchPath(dsn, schema))
	if err != nil {
		t.Fatalf("open schema-scoped connection for %s: %v", schema, err)
	}
	t.Cleanup(func() {
		_ = pool.Close()
		_, _ = base.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+schema+` CASCADE`)
	})
	return newTestDB(pool)
}

// bulkSeedSlicePG is the most rows one bulk-seed statement writes.
const bulkSeedSlicePG = 10_000

// execSeriesInSlicesPG runs a server-side bulk seed over the series [0, n) in
// slices of bulkSeedSlicePG rows, each its own autocommitted statement. sql is an
// INSERT … SELECT that ends in `FROM generate_series($k::int, $m::int) AS g`, its
// placeholders numbered in order: args bind the placeholders before that clause,
// and each slice's bounds bind its last two.
// The casts are required: with both bounds bound as parameters, PostgreSQL cannot
// choose among generate_series's integer, bigint, and numeric forms.
//
// # Why not one statement
//
// Every schema NewPostgresIsolatedDB mints lives in one database, and CREATE
// INDEX CONCURRENTLY waits for every transaction in the database holding a
// snapshot older than its own (vacuum aside), whatever schema that transaction
// writes. A seed of 200k rows in one statement is a single transaction of about
// ten seconds while a full -race suite loads the server, so a concurrent index
// build in any parallel test waits it out: past the 5s LockTimeout the
// concurrent-migration tests set, and on a loaded machine past their one-minute
// guard.
// Slices keep each transaction under a second, so such a build waits for one
// slice at most.
func execSeriesInSlicesPG(t testing.TB, db Executor, sql string, n int, args ...any) {
	t.Helper()

	for lo := 0; lo < n; lo += bulkSeedSlicePG {
		hi := min(lo+bulkSeedSlicePG, n) - 1
		bound := append(append(make([]any, 0, len(args)+2), args...), lo, hi)
		if _, err := db.Exec(context.Background(), sql, bound...); err != nil {
			t.Fatalf("bulk seed rows %d-%d: %v", lo, hi, err)
		}
	}
}

// newPostgresUUIDDB returns a database on the runtime's current schema whose
// every job and run id column is uuid rather than text, as a host that owns its
// schema may declare them (docs/DATABASE.md, "Comparing a database with the
// schema files"). migrateUUIDSchema builds it from the runtime's own schema files, whose
// later ones declare source_job_id text; a host that edits its copy declares it uuid too.
//
// SQL that works on text ids can fail on uuid ones: a comparison of an id with a
// string literal, a bound id cast to text, an id mixed with text in a UNION or a
// CASE. Tests of statements that touch an id column run on both schemas
// (postgresIDSchemas).
func newPostgresUUIDDB(t *testing.T) *testDB {
	t.Helper()
	db := newBarePostgres(t)
	migrateUUIDSchema(t, db)
	mustExec(t, db, `ALTER TABLE jobs ALTER COLUMN source_job_id TYPE uuid USING source_job_id::uuid`)
	return db
}

// postgresIDSchemas are the two id column types a PostgreSQL test of
// id-touching SQL runs on: the runtime's own text, and uuid.
func postgresIDSchemas() []struct {
	name string
	open dbOpener
} {
	return []struct {
		name string
		open dbOpener
	}{
		{name: "text ids", open: postgresOpener},
		{name: "uuid ids", open: newPostgresUUIDDB},
	}
}

// onBothIDTypes runs suite as a parallel subtest on each of postgresIDSchemas.
func onBothIDTypes(t *testing.T, suite func(t *testing.T, open dbOpener)) {
	t.Helper()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			suite(t, schema.open)
		})
	}
}
