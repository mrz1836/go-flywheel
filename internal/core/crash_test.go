package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSweepReclaimsExpiredLeaseAndCrashesStub simulates an executor that
// claimed a job, then died. The next Sweep tick must move the job from
// running back to available and mark its in-flight job_runs row crashed
// rather than leaving it stuck on "started" forever.
func TestSweepReclaimsExpiredLeaseAndCrashesStub(t *testing.T) {
	t.Parallel()
	db := newDB(t)

	// Insert a job in running state with an expired lease and a stub run row.
	now := time.Now().UTC()
	pastLease := now.Add(-time.Minute)
	jobID := "00000000-0000-7000-8000-00000000aaaa"
	runID := "00000000-0000-7000-8000-00000000bbbb"

	ctx := context.Background()
	_, err := db.Exec(ctx,
		`INSERT INTO jobs(id, kind, queue, args, priority, state, attempt, max_attempts, scheduled_at, executor_class, leased_until, tags, created_at, updated_at, metadata)
		 VALUES ($1,'test.k','default','{}',100,$2,1,25,$3,$4,$5,'[]',$6,$7,$8)`,
		jobID, string(StateRunning), now, string(AnyClass), pastLease, now, now, "{}",
	)
	require.NoError(t, err)
	_, err = db.Exec(ctx,
		`INSERT INTO job_runs(id, job_id, attempt, executor_class, executor_id, started_at, outcome, created_at)
		 VALUES ($1,$2,1,$3,'h1',$4,$5,$6)`,
		runID, jobID, "local", now.Add(-time.Hour), string(OutcomeStarted), now.Add(-time.Hour),
	)
	require.NoError(t, err)

	sweeper := noGraceSQLiteDriver(db)
	n, err := sweeper.Sweep(ctx, now)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "exactly one job had an expired lease")

	// The job is back to available; the stub run row is crashed.
	var state string
	require.NoError(t, db.QueryRow(ctx, `SELECT state FROM jobs WHERE id = $1`, jobID).Scan(&state))
	assert.Equal(t, string(StateAvailable), state)

	var outcome string
	require.NoError(t, db.QueryRow(ctx, `SELECT outcome FROM job_runs WHERE id = $1`, runID).Scan(&outcome))
	assert.Equal(t, string(OutcomeCrashed), outcome, "the orphaned stub must be marked crashed, not left started")
}
