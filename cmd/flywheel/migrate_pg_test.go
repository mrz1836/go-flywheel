//go:build integration

package main

import (
	"bytes"
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newCLIPostgresDB opens the database the CLI would on a fresh, empty
// PostgreSQL schema, dropped on cleanup. It follows the core suite's rules:
// skipped without FLYWHEEL_TEST_DATABASE_URL, and failed instead when
// FLYWHEEL_REQUIRE_POSTGRES says the suite must not skip.
func newCLIPostgresDB(t *testing.T) *database {
	t.Helper()
	db, err := openDB(t.Context(), &Config{DB: DBConfig{Postgres: newCLIPostgresDSN(t)}, Runtime: defaultConfig().Runtime})
	require.NoError(t, err)
	t.Cleanup(db.close)
	return db
}

// invalidateIndex flips an index's catalog flag the way a failed CREATE INDEX
// CONCURRENTLY leaves it.
func invalidateIndex(t *testing.T, db *database, name string) {
	t.Helper()
	mustExec(t, db.ex, `UPDATE pg_index SET indisvalid = false
		WHERE indexrelid = (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
		                    WHERE n.nspname = current_schema() AND c.relname = $1)`, name)
}

// TestMigrateOnStartRepairsAnInvalidIndexPostgres is the startup path of
// `flywheel serve` after an interrupted `flywheel migrate --concurrently`, which
// leaves jobs_finished behind as an invalid index. migrateOnStart builds
// concurrently, so it rebuilds the index without blocking writers and the start
// proceeds, where a plain build would stop it with an IndexDriftError.
func TestMigrateOnStartRepairsAnInvalidIndexPostgres(t *testing.T) {
	t.Parallel()
	db := newCLIPostgresDB(t)
	ctx := context.Background()
	require.NoError(t, migrateOnStart(t.Context(), db.ex), "a fresh install")
	invalidateIndex(t, db, "jobs_finished")

	require.NoError(t, migrateOnStart(t.Context(), db.ex))
	drift, err := flywheel.InspectIndexes(ctx, db.ex)
	require.NoError(t, err)
	assert.Empty(t, drift, "the invalid index was rebuilt valid")
}

// TestRunDoctorRepairsAnInvalidIndexPostgres is the same leftover met by
// `flywheel doctor`, the post-upgrade check: it repairs the index and reports
// the indexes in sync rather than failing.
func TestRunDoctorRepairsAnInvalidIndexPostgres(t *testing.T) {
	t.Parallel()
	db := newCLIPostgresDB(t)
	require.NoError(t, migrateOnStart(t.Context(), db.ex))
	invalidateIndex(t, db, "jobs_finished")

	var out bytes.Buffer
	cfg := &Config{DB: DBConfig{Postgres: "postgres://unused"}, Runtime: defaultConfig().Runtime}
	require.NoError(t, runDoctor(context.Background(), &out, "cfg.yaml", cfg, db.ex, db.driver))
	assert.Contains(t, out.String(), "indexes:      in sync")
	assert.Contains(t, out.String(), "status:       OK")
}

// TestEveryCommandFinishesACutShortUniqueIndexPostgres is the same leftover of a unique index,
// which the next command that migrates builds again, whichever it is. A plain migrate reports a
// performance index, whose absence costs speed alone, with the command that repairs it.
func TestEveryCommandFinishesACutShortUniqueIndexPostgres(t *testing.T) {
	t.Parallel()
	dsn := newCLIPostgresDSN(t)
	cfg := writeCLIPostgresConfig(t, t.TempDir(), dsn)
	_, err := runRoot(t.Context(), "--config", cfg, "migrate")
	require.NoError(t, err)
	db, err := openDB(t.Context(), &Config{DB: DBConfig{Postgres: dsn}, Runtime: defaultConfig().Runtime})
	require.NoError(t, err)
	t.Cleanup(db.close)

	for name, run := range map[string]func() error{
		"migrate": func() error {
			_, err := runRoot(t.Context(), "--config", cfg, "migrate")
			return err
		},
		"migrate --concurrently": func() error {
			_, err := runRoot(t.Context(), "--config", cfg, "migrate", "--concurrently", "--lock-timeout", "5s")
			return err
		},
		"doctor": func() error {
			_, err := runRoot(t.Context(), "--config", cfg, "doctor")
			return err
		},
		"the start of serve": func() error { return migrateOnStart(t.Context(), db.ex) },
	} {
		for _, index := range []string{"jobs_active_key", "jobs_unique_key", "job_runs_job_attempt", "idx_job_periodics_slug"} {
			invalidateIndex(t, db, index)
		}
		require.NoError(t, run(), name)
		drift, err := flywheel.InspectIndexes(t.Context(), db.ex)
		require.NoError(t, err)
		assert.Empty(t, drift, name)
	}

	invalidateIndex(t, db, "jobs_finished")
	_, err = runRoot(t.Context(), "--config", cfg, "migrate")
	require.ErrorIs(t, err, flywheel.ErrIndexDrift)
	assert.ErrorContains(t, err, "jobs_finished: invalid")
	assert.ErrorContains(t, err, "re-run `flywheel migrate --concurrently`")
	_, err = runRoot(t.Context(), "--config", cfg, "migrate", "--concurrently")
	require.NoError(t, err)
}

// newCLIPostgresDSN returns the DSN of a fresh, empty PostgreSQL schema, dropped
// on cleanup.
func newCLIPostgresDSN(t *testing.T) string {
	t.Helper()
	return testkit.NewPostgresSchema(t, flywheeltest.RequirePostgresDSN(t))
}

// TestCLIMigrateThenServeRunsAJobPostgres proves a fresh PostgreSQL schema goes
// from nothing to a finished job through the CLI alone.
func TestCLIMigrateThenServeRunsAJobPostgres(t *testing.T) {
	t.Parallel()
	migrateThenServeRunsAJob(t, writeCLIPostgresConfig(t, t.TempDir(), newCLIPostgresDSN(t)))
}
