//go:build integration

package core

import "testing"

// TestBarrierFiresExactlyOnceUnderConcurrentChaosPostgres runs the suite on
// PostgreSQL.
func TestBarrierFiresExactlyOnceUnderConcurrentChaosPostgres(t *testing.T) {
	t.Parallel()
	barrierChaosSuite(t, 50, NewPostgresIsolatedDB(t))
}
