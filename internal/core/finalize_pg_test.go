//go:build integration

package core

import "testing"

// TestFinalizeChunksLargeFollowUpFanOutPostgres is A5's success half on Postgres:
// a 5000-child fan-out is enqueued and counted exactly. 5000 rows × 22 columns
// exceed Postgres's 65535 bind-parameter ceiling in a single INSERT, so a
// finalize that succeeds can only have chunked them.
func TestFinalizeChunksLargeFollowUpFanOutPostgres(t *testing.T) {
	t.Parallel()
	finalizeLargeFanOutSuite(t, postgresOpener)
}

// TestFinalizeFailsLoudlyOverFollowUpLimitPostgres is A5's failure half on
// Postgres: one child past the limit fails the finalize with ErrFollowUpLimit and
// rolls the whole transaction back — nothing enqueued, state and run row unchanged.
func TestFinalizeFailsLoudlyOverFollowUpLimitPostgres(t *testing.T) {
	t.Parallel()
	finalizeOverFollowUpLimitSuite(t, postgresOpener)
}

// TestFinalizeSkipsCollidingFollowUpPostgres proves the chunked fan-out preserves
// the per-child ErrAlreadyEnqueued swallow on Postgres: a child whose unique_key
// already exists is skipped by ON CONFLICT DO NOTHING, not counted, not fatal.
func TestFinalizeSkipsCollidingFollowUpPostgres(t *testing.T) {
	t.Parallel()
	finalizeCollidingFollowUpSuite(t, postgresOpener)
}
