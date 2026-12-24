//go:build integration

package core

import (
	"context"
	"testing"

	"github.com/mrz1836/go-foundation/ids"
)

// newBarePostgres mints a fresh, empty PostgreSQL schema with NO tables, so the
// test exercises Migrate from scratch (unlike NewPostgresIsolatedDB, which
// pre-migrates). The schema is dropped on cleanup. Target resolution — including
// whether a missing database is a skip or a failure — is shared with the rest of
// the Postgres suite via requirePostgresDSN.
func newBarePostgres(t *testing.T) *testDB {
	t.Helper()
	return newPostgresSchema(t, "m")
}

// pgHasIndex reports whether a named index exists in the current schema.
func pgHasIndex(t *testing.T, db Executor, name string) bool {
	t.Helper()
	var count int64
	if err := db.QueryRow(context.Background(),
		`SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = $1`, name,
	).Scan(&count); err != nil {
		t.Fatalf("pgHasIndex(%s): %v", name, err)
	}
	return count > 0
}

// TestMigratePostgres proves Migrate stands up the full schema on a bare
// PostgreSQL schema (standalone mode) and is idempotent on a second call.
func TestMigratePostgres(t *testing.T) {
	db := newBarePostgres(t)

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
		if !pgHasIndex(t, db, idx) {
			t.Errorf("expected index %q to exist after Migrate", idx)
		}
	}

	if err := Migrate(t.Context(), db); err != nil {
		t.Fatalf("Migrate (second call): %v", err)
	}
}

// TestMigratePostgresIdempotencyEnforced proves the jobs_unique_key partial
// unique index is enforced on Postgres: a duplicate non-null unique_key insert
// is rejected with SQLSTATE 23505, which the runtime's own collision check
// (isUniqueViolation) reads as a unique violation.
func TestMigratePostgresIdempotencyEnforced(t *testing.T) {
	db := newBarePostgres(t)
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

	a := newJobRowWithUniqueKey(ids.NewID(), nil)
	b := newJobRowWithUniqueKey(ids.NewID(), nil)
	if err := createJob(ctx, db, &a); err != nil {
		t.Fatalf("null-key insert a: %v", err)
	}
	if err := createJob(ctx, db, &b); err != nil {
		t.Fatalf("null-key insert b: %v", err)
	}
}

// TestMigrateTwiceInAQuotedSchemaPostgres proves a second Migrate finds every
// index as the first left it in a schema whose name PostgreSQL quotes: the
// catalog writes the qualifier with its quotes, and a quoted name can hold
// spaces, dots, quotes and the word on.
func TestMigrateTwiceInAQuotedSchemaPostgres(t *testing.T) {
	t.Parallel()
	for _, prefix := range []string{"tenant-a", "Tenant A", "tenant.a", `ten"ant`, `on a."b" on c.d`} {
		t.Run(prefix, func(t *testing.T) {
			t.Parallel()
			db := newPostgresSchema(t, prefix)
			if err := Migrate(t.Context(), db); err != nil {
				t.Fatalf("Migrate: %v", err)
			}
			if err := Migrate(t.Context(), db); err != nil {
				t.Fatalf("Migrate (second call): %v", err)
			}
			drift, err := InspectIndexes(context.Background(), db)
			if err != nil {
				t.Fatalf("InspectIndexes: %v", err)
			}
			if len(drift) != 0 {
				t.Fatalf("InspectIndexes reports drift on the schema Migrate installed: %+v", drift)
			}
		})
	}
}
