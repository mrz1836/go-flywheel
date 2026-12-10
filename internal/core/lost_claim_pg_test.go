//go:build integration

package core

import "testing"

// TestLostClaimCancelsTheWorkerPostgres runs lostClaimSuite on PostgreSQL.
func TestLostClaimCancelsTheWorkerPostgres(t *testing.T) {
	t.Parallel()
	lostClaimSuite(t, postgresOpener)
}
