//go:build integration

package core

import (
	"errors"
	"testing"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/mrz1836/go-foundation/models"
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
	if err := gormOf(db).Raw(
		`SELECT count(*) FROM pg_indexes WHERE schemaname = current_schema() AND indexname = ?`, name,
	).Scan(&count).Error; err != nil {
		t.Fatalf("pgHasIndex(%s): %v", name, err)
	}
	return count > 0
}

// TestMigratePostgres proves Migrate stands up the full schema on a bare
// PostgreSQL schema (standalone mode) and is idempotent on a second call.
func TestMigratePostgres(t *testing.T) {
	db := newBarePostgres(t)

	if err := Migrate(execOf(db)); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	for _, table := range migrateTables {
		if !gormOf(db).Migrator().HasTable(table) {
			t.Errorf("expected table %q to exist after Migrate", table)
		}
	}
	for _, col := range migrateJobColumns {
		if !gormOf(db).Migrator().HasColumn("jobs", col) {
			t.Errorf("expected column jobs.%s to exist after Migrate", col)
		}
	}
	for _, idx := range migrateIndexes {
		if !pgHasIndex(t, db, idx) {
			t.Errorf("expected index %q to exist after Migrate", idx)
		}
	}

	if err := Migrate(execOf(db)); err != nil {
		t.Fatalf("Migrate (second call): %v", err)
	}
}

// TestMigratePostgresIdempotencyEnforced proves the jobs_unique_key partial
// unique index is enforced on Postgres: a duplicate non-null unique_key insert
// is rejected and classifies as models.ErrDuplicateKey.
func TestMigratePostgresIdempotencyEnforced(t *testing.T) {
	db := newBarePostgres(t)
	if err := Migrate(execOf(db)); err != nil {
		t.Fatalf("Migrate: %v", err)
	}

	uk := "idempotency-key-1"
	first := newJobRowWithUniqueKey(ids.NewID(), &uk)
	if err := gormOf(db).Create(&first).Error; err != nil {
		t.Fatalf("first insert: %v", err)
	}

	dupKey := uk
	second := newJobRowWithUniqueKey(ids.NewID(), &dupKey)
	err := gormOf(db).Create(&second).Error
	if err == nil {
		t.Fatal("expected duplicate unique_key insert to be rejected, got nil error")
	}
	if wrapped := models.WrapDBError(err); !errors.Is(wrapped, models.ErrDuplicateKey) {
		t.Fatalf("expected models.ErrDuplicateKey, got %v", wrapped)
	}

	a := newJobRowWithUniqueKey(ids.NewID(), nil)
	b := newJobRowWithUniqueKey(ids.NewID(), nil)
	if err := gormOf(db).Create(&a).Error; err != nil {
		t.Fatalf("null-key insert a: %v", err)
	}
	if err := gormOf(db).Create(&b).Error; err != nil {
		t.Fatalf("null-key insert b: %v", err)
	}
}
