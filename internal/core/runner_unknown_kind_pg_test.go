//go:build integration

package core

import "testing"

// TestRunnerMixedFleetRunsNewKindJobsPostgres runs the suite on PostgreSQL, whose
// claims skip each other's locked rows.
func TestRunnerMixedFleetRunsNewKindJobsPostgres(t *testing.T) {
	t.Parallel()
	mixedFleetSuite(t, NewPostgresIsolatedDB(t))
}
