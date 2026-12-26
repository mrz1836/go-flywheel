//go:build integration

package core

import "testing"

// TestRunnerPGKeepsClaimingAroundAStragglerPostgres runs the suite against real SKIP
// LOCKED claims.
func TestRunnerPGKeepsClaimingAroundAStragglerPostgres(t *testing.T) {
	stragglerSuite(t, NewPostgresIsolatedDB(t), 4, 40)
}

// TestRunnerPGDrainStrandsNothingTheSweepCannotReclaim runs the suite against the
// real claim.
func TestRunnerPGDrainStrandsNothingTheSweepCannotReclaim(t *testing.T) {
	abandonedDrainSuite(t, NewPostgresIsolatedDB(t))
}

// TestWorkerWaitsForAJobInItsOwnQueuePostgres runs the suite on PostgreSQL.
func TestWorkerWaitsForAJobInItsOwnQueuePostgres(t *testing.T) {
	t.Parallel()
	waitInOwnQueueSuite(t, NewPostgresIsolatedDB(t))
}
