//go:build integration

package core

import "testing"

// TestStandaloneSweepReclaimsAndReportsPostgres runs the comparison on
// PostgreSQL.
func TestStandaloneSweepReclaimsAndReportsPostgres(t *testing.T) {
	t.Parallel()
	standaloneSweepSuite(t, postgresOpener)
}

// TestSweepPicksTheDialectsDriverPostgres runs the defaults on PostgreSQL.
func TestSweepPicksTheDialectsDriverPostgres(t *testing.T) {
	t.Parallel()
	sweepDefaultsSuite(t, NewPostgresIsolatedDB(t))
}
