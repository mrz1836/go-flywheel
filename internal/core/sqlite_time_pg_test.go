//go:build integration

package core

import "testing"

// TestExecutorReceivesTimesUntouchedPostgres is the PostgreSQL mirror of
// TestExecutorReceivesSQLiteTimesAsText: a timestamptz column takes a time
// value, so on PostgreSQL every route hands the executor the times themselves.
func TestExecutorReceivesTimesUntouchedPostgres(t *testing.T) {
	t.Parallel()
	assertTimesReachTheExecutor(t, NewPostgresIsolatedDB(t), DialectPostgres)
}
