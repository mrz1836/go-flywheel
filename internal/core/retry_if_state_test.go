package core

import (
	"testing"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// retryIfStateSuite proves RetryOpts.IfState: a retry of a job that left the
// state its caller read is refused, naming the state found, and leaves the job
// and its history as they were; one of a job still in that state applies; and
// the guard comes before the retry's others and replaces none of them.
func retryIfStateSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	d := driverForTest(t, db)

	// The caller reads a scheduled job; an operator pauses it; the caller retries.
	moved := ids.NewID()
	seedCrashJob(t, db, moved, "if-state-moved", 3)
	mustExec(t, db, `UPDATE jobs SET state = $1 WHERE id = $2`, string(StateScheduled), moved)
	require.NoError(t, PauseJob(ctx, db, moved))
	before := jobRowByID(t, db, moved)
	audits := countRows(t, db, "job_audit")

	err := RetryJobWithOptions(ctx, db, moved, RetryOpts{IfState: StateScheduled})
	require.ErrorIs(t, err, ErrJobStateChanged)
	assert.Contains(t, err.Error(), string(StatePaused), "the error names the state found")
	assert.Contains(t, err.Error(), moved, "and the job")
	assert.Equal(t, before, jobRowByID(t, db, moved), "the job is untouched")
	assert.Equal(t, audits, countRows(t, db, "job_audit"), "and so is the history")

	require.NoError(t, RetryJobWithOptions(ctx, db, moved, RetryOpts{IfState: StatePaused}))
	assert.Equal(t, string(StateAvailable), jobRowByID(t, db, moved).State)

	// A job claimed since the read is refused for its state, not as running.
	claimed := ids.NewID()
	seedCrashJob(t, db, claimed, "if-state-claimed", 3)
	crashAttempt(t, ctx, d, "if-state-claimed")
	err = RetryJobWithOptions(ctx, db, claimed, RetryOpts{IfState: StateAvailable, AllowRunning: true})
	require.ErrorIs(t, err, ErrJobStateChanged)
	require.NotErrorIs(t, err, ErrJobRunning)
	assert.Equal(t, string(StateRunning), jobRowByID(t, db, claimed).State)
	require.ErrorIs(t, RetryJobWithOptions(ctx, db, claimed, RetryOpts{IfState: StateRunning}), ErrJobRunning,
		"IfState never stands in for AllowRunning")

	done := ids.NewID()
	seedCrashJob(t, db, done, "if-state-done", 3)
	mustExec(t, db, `UPDATE jobs SET state = $1 WHERE id = $2`, string(StateDiscarded), done)
	require.ErrorIs(t, RetryJobWithOptions(ctx, db, done, RetryOpts{IfState: StateDiscarded}), ErrJobTerminal,
		"nor for Force")
	require.NoError(t, RetryJobWithOptions(ctx, db, done, RetryOpts{IfState: StateDiscarded, Force: true}))
	assert.Equal(t, string(StateAvailable), jobRowByID(t, db, done).State)

	require.ErrorIs(t, RetryJobWithOptions(ctx, db, ids.NewID(), RetryOpts{IfState: StateAvailable}), ErrJobNotFound)
}

// TestRetryIfStateAppliesOnlyInThatState runs the guard on SQLite.
func TestRetryIfStateAppliesOnlyInThatState(t *testing.T) {
	t.Parallel()
	retryIfStateSuite(t, newDB(t))
}

// TestRetryIfStateRefusesAnUnknownState proves a state the runtime doesn't know
// is refused before any statement runs.
func TestRetryIfStateRefusesAnUnknownState(t *testing.T) {
	t.Parallel()
	session, rec := recordStatements(t, newDB(t))
	err := RetryJobWithOptions(t.Context(), session, "any", RetryOpts{IfState: "finished"})
	requireFieldRefusal(t, err, "if_state")
	assert.Empty(t, rec.stmt)
}

// TestIfStateIsRefusedByBulkAndReplay proves the controls that act on many jobs
// refuse IfState before any statement runs rather than ignore it.
func TestIfStateIsRefusedByBulkAndReplay(t *testing.T) {
	t.Parallel()
	guard := RetryOpts{IfState: StateDiscarded}
	for name, call := range map[string]func(db Executor) error{
		"bulk retry": func(db Executor) error {
			_, err := BulkJobs(t.Context(), db, BulkSpec{Action: BulkRetry, IDs: []string{"a"}, Retry: guard})
			return err
		},
		"replay": func(db Executor) error {
			_, err := Replay(t.Context(), db, ReplayOpts{RetryOpts: guard, Kinds: []string{"a"}})
			return err
		},
		"replay by parent": func(db Executor) error {
			_, err := ReplayByParent(t.Context(), db, "parent", ReplayOpts{RetryOpts: guard})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			session, rec := recordStatements(t, newDB(t))
			requireFieldRefusal(t, call(session), "if_state")
			assert.Empty(t, rec.stmt)
		})
	}
}
