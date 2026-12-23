package core

import (
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runByIDSuite proves GetRun reads one attempt by the run id a log line or the
// finish feed carries, as the view ListRuns returns for it, whichever of its
// job's attempts it is, and that an id with no run is ErrRunNotFound.
func runByIDSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	d := driverForTest(t, db)
	jobID := seedCrashJob(t, db, ids.NewID(), "run-by-id", 3)
	_, first := crashAttempt(t, ctx, d, "run-by-id")
	mustExec(t, db, `UPDATE job_runs SET outcome = $1, error_message = $2, finished_at = $3 WHERE id = $4`,
		string(OutcomeError), "upstream refused", time.Now().UTC(), first)
	second := ids.NewID()
	createdAt := time.Now().UTC()
	seedRun(t, db, jobRunRow{
		ID: second, JobID: jobID, Attempt: 2, Kind: "crash.loop", Queue: "run-by-id", ExecutorID: "exec",
		StartedAt: createdAt, Outcome: string(OutcomeStarted), CreatedAt: createdAt,
	})

	session, rec := recordStatements(t, db)
	run, err := GetRun(ctx, session, first)
	require.NoError(t, err)
	assert.Len(t, rec.stmt, 1, "one read: %v", rec.stmt)
	assert.Equal(t, first, run.ID)
	assert.Equal(t, jobID, run.JobID)
	assert.Equal(t, 1, run.Attempt, "an earlier attempt is read as itself, not as the job's latest")
	assert.Equal(t, string(OutcomeError), run.Outcome)
	require.NotNil(t, run.Error)
	assert.Equal(t, "upstream refused", *run.Error)

	listed, err := ListRuns(ctx, db, jobID, ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, listed, 2)
	for _, want := range listed {
		got, err := GetRun(ctx, db, want.ID)
		require.NoError(t, err)
		assert.Equal(t, want, got, "the view ListRuns returns")
	}

	missing, err := GetRun(ctx, db, ids.NewID())
	require.ErrorIs(t, err, ErrRunNotFound)
	assert.NotErrorIs(t, err, ErrJobNotFound)
	assert.Zero(t, missing)
}

// TestGetRunByID runs the read on SQLite.
func TestGetRunByID(t *testing.T) {
	t.Parallel()
	runByIDSuite(t, newDB(t))
}

// TestGetRunNotFound proves an id that names no run, a job's id included, is
// ErrRunNotFound, and that any other failure is not mistaken for it.
func TestGetRunNotFound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	jobID := seedCrashJob(t, db, ids.NewID(), "run-not-found", 3)

	_, err := GetRun(t.Context(), db, jobID)
	require.ErrorIs(t, err, ErrRunNotFound, "a job's id is not a run's")

	mustExec(t, db, `DROP TABLE job_runs`)
	_, err = GetRun(t.Context(), db, jobID)
	require.Error(t, err)
	assert.NotErrorIs(t, err, ErrRunNotFound, "a failed read says so")
}
