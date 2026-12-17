//go:build integration

package core

import (
	"testing"
)

// TestReplayNeverRequeuesAJobWhoseAttemptStillRunsPostgres runs the replay's
// running-attempt rules on PostgreSQL, including the job_runs probe a cancelled
// job's replay makes.
func TestReplayNeverRequeuesAJobWhoseAttemptStillRunsPostgres(t *testing.T) {
	t.Parallel()
	replayRunningSuite(t, func(t *testing.T) *testDB { return NewPostgresIsolatedDB(t) })
}
