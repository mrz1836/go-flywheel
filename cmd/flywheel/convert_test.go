package main

import (
	"bytes"
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDoctorLeavesStoredTimesAlone proves doctor rewrites no time on a SQLite
// database whose schema is up to date, where an earlier release may still be
// running, and still repairs one that lacks an index.
func TestDoctorLeavesStoredTimesAlone(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	db := newCLITestDB(t)
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
	const lease = "2026-03-08 09:30:00-05:00"
	_, err := db.ex.Exec(ctx, `INSERT INTO jobs (id, created_at, updated_at, kind, args, state, attempt, scheduled_at, leased_until)
		VALUES ('j', $1, $2, 'k', '{}', 'running', 1, $3, $4)`, lease, lease, lease, lease)
	require.NoError(t, err)
	stored := func() string {
		var text string
		require.NoError(t, db.ex.QueryRow(ctx, `SELECT CAST(leased_until AS TEXT) FROM jobs`).Scan(&text))
		return text
	}
	doctor := func() string {
		var out bytes.Buffer
		require.NoError(t, runDoctor(ctx, &out, "cfg.yaml", doctorSchedulesConfig(), db.ex, cliTestDriver(t, db.ex)))
		return out.String()
	}
	assert.Contains(t, doctor(), "schema:       up to date")
	assert.Equal(t, lease, stored())

	_, err = db.ex.Exec(ctx, `DROP INDEX idx_job_periodics_slug`)
	require.NoError(t, err)
	assert.Contains(t, doctor(), "indexes:      in sync", "an index that is missing is still repaired")
}

// TestPruneKeepsAJobYoungerThanTheCutoff proves prune compares instants on a
// SQLite file an earlier release wrote: a job finished an hour ago in a zone
// west of UTC looks hours older as text.
func TestPruneKeepsAJobYoungerThanTheCutoff(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	cfg := writeCLIConfig(t, t.TempDir(), "")
	_, err := runRoot(ctx, "--config", cfg, "migrate")
	require.NoError(t, err)
	db := openCLIConfigDB(t, cfg)
	// An hour ago, as New York's zone was written, whatever the time is now.
	_, err = db.ex.Exec(ctx, `INSERT INTO jobs (id, created_at, updated_at, kind, args, state, scheduled_at, finalized_at)
		SELECT 'young', t, t, 'k', '{}', 'succeeded', t, t FROM (SELECT datetime('now', '-6 hours') || '-05:00' AS t)`)
	require.NoError(t, err)

	_, err = runRoot(ctx, "--config", cfg, "prune", "--older-than", "2h", "--ignore-stats-rollup")
	require.NoError(t, err)
	var left int
	require.NoError(t, db.ex.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&left))
	assert.Equal(t, 1, left)
}
