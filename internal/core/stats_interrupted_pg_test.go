//go:build integration

package core

import "testing"

// TestRollupCountsInterruptedRunsPostgres runs the suite on PostgreSQL.
func TestRollupCountsInterruptedRunsPostgres(t *testing.T) {
	t.Parallel()
	interruptedRunsSuite(t, postgresOpener)
}
