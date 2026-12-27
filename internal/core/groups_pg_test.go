//go:build integration

package core

import "testing"

// TestGroupEndsOnceUnderConcurrentChaosPostgres runs the suite on
// PostgreSQL.
func TestGroupEndsOnceUnderConcurrentChaosPostgres(t *testing.T) {
	t.Parallel()
	groupChaosSuite(t, 50, NewPostgresIsolatedDB(t))
}
