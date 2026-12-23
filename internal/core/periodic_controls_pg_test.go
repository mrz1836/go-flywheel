//go:build integration

package core

import "testing"

// TestAPausedScheduleStaysPausedWhenRedeclaredPostgres runs the re-declaring
// restarts against PostgreSQL, where the pause reads and writes its row under a
// row lock.
func TestAPausedScheduleStaysPausedWhenRedeclaredPostgres(t *testing.T) {
	t.Parallel()
	pausedRedeclaredSuite(t, NewPostgresIsolatedDB(t))
}

// TestAPausedScheduleDoesNotFirePostgres runs the tick's filter on PostgreSQL.
func TestAPausedScheduleDoesNotFirePostgres(t *testing.T) {
	t.Parallel()
	pausedDoesNotFireSuite(t, NewPostgresIsolatedDB(t))
}

// TestResumeDoesNotBackfillSkippedFiresPostgres runs the resume on PostgreSQL,
// whose timestamptz columns return the cursor in the session's zone.
func TestResumeDoesNotBackfillSkippedFiresPostgres(t *testing.T) {
	t.Parallel()
	resumeNoBackfillSuite(t, NewPostgresIsolatedDB(t))
}

// TestPausingAndResumingAreIdempotentPostgres runs the no-op cases and the
// unknown slug on PostgreSQL.
func TestPausingAndResumingAreIdempotentPostgres(t *testing.T) {
	t.Parallel()
	pauseIdempotentSuite(t, NewPostgresIsolatedDB(t))
}

// TestEveryFireIsRememberedNewestFirstPostgres runs the scheduled fires'
// history on PostgreSQL, where a fire rewrites the history under a row lock.
func TestEveryFireIsRememberedNewestFirstPostgres(t *testing.T) {
	t.Parallel()
	fireHistorySuite(t, NewPostgresIsolatedDB(t))
}

// TestAnInterruptedFireIsRememberedPostgres runs the interrupted backfill on
// PostgreSQL.
func TestAnInterruptedFireIsRememberedPostgres(t *testing.T) {
	t.Parallel()
	interruptedFireSuite(t, func(t testing.TB) Executor { return NewPostgresIsolatedDB(t) })
}

// TestPeriodicHistoryReportsEachJobsOutcomePostgres runs the history's read on
// PostgreSQL.
func TestPeriodicHistoryReportsEachJobsOutcomePostgres(t *testing.T) {
	t.Parallel()
	historyOutcomeSuite(t, NewPostgresIsolatedDB(t))
}

// TestTriggerEnqueuesOnceAndRecordsTheFirePostgres runs the manual run on
// PostgreSQL, where the job, the history, and the entry commit in one
// transaction under the schedule's row lock.
func TestTriggerEnqueuesOnceAndRecordsTheFirePostgres(t *testing.T) {
	t.Parallel()
	triggerSuite(t, NewPostgresIsolatedDB(t))
}

// TestPausingAScheduleIsAttributedAndIdempotentPostgres runs the attributed
// pause on PostgreSQL, where the entry is written under the row lock.
func TestPausingAScheduleIsAttributedAndIdempotentPostgres(t *testing.T) {
	t.Parallel()
	pauseAttributedSuite(t, NewPostgresIsolatedDB(t))
}
