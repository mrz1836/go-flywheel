//go:build integration

package core

import (
	"context"
	"testing"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPostgresIsolatedDBInstallsEveryProductionIndex makes the Postgres fixture
// itself the subject, against the same independent oracle the SQLite half uses.
// It matters more here than there: this is the only dialect that runs the FOR
// UPDATE SKIP LOCKED claim, so a reduced schema under this fixture means the
// exactly-once concurrency tests exercise a plan production never uses.
func TestPostgresIsolatedDBInstallsEveryProductionIndex(t *testing.T) {
	db := NewPostgresIsolatedDB(t)

	for _, table := range migrateTables {
		assert.True(t, countRows(t, db, `information_schema.tables
			WHERE table_schema = current_schema() AND table_name = $1 AND table_type = 'BASE TABLE'`, table) > 0,
			"NewPostgresIsolatedDB must create %q", table)
	}
	for _, name := range migrateIndexes {
		assert.True(t, pgHasIndex(t, db, name),
			"NewPostgresIsolatedDB must install %q — the claim plan is only real with it", name)
	}
}

// TestPostgresIsolatedDBEnforcesOneRunPerAttempt proves job_runs_job_attempt
// rejects on Postgres, not merely that it exists. The two rows carry different
// primary keys, so the unique index on (job_id, attempt) is the only constraint
// that can reject the second insert.
func TestPostgresIsolatedDBEnforcesOneRunPerAttempt(t *testing.T) {
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)

	first := newJobRunRow(ids.NewID(), "job-1", 1)
	require.NoError(t, createRun(ctx, db, &first))

	second := newJobRunRow(ids.NewID(), "job-1", 1)
	require.Error(t, createRun(ctx, db, &second),
		"a second audit row for the same (job_id, attempt) must be rejected")

	next := newJobRunRow(ids.NewID(), "job-1", 2)
	assert.NoError(t, createRun(ctx, db, &next), "attempt 2 on the same job is a distinct audit row")
}

// TestPostgresIsolatedDBEnforcesOnePeriodicPerSlug proves idx_job_periodics_slug
// rejects on Postgres.
func TestPostgresIsolatedDBEnforcesOnePeriodicPerSlug(t *testing.T) {
	ctx := context.Background()
	db := NewPostgresIsolatedDB(t)

	first := newJobPeriodicRow(ids.NewID(), "nightly-rollup")
	require.NoError(t, createPeriodic(ctx, db, &first))

	second := newJobPeriodicRow(ids.NewID(), "nightly-rollup")
	require.Error(t, createPeriodic(ctx, db, &second), "a second schedule for the same slug must be rejected")

	other := newJobPeriodicRow(ids.NewID(), "hourly-sweep")
	assert.NoError(t, createPeriodic(ctx, db, &other), "a different slug is a different schedule")
}
