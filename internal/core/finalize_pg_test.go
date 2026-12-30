//go:build integration

package core

import "testing"

// TestFinalizeChunksLargeFollowUpFanOutPostgres proves on PostgreSQL that a
// 5000-child fan-out is enqueued and counted exactly. 5000 rows × 21 columns
// exceed Postgres's 65535 bind-parameter ceiling in a single INSERT, so a
// finalize that succeeds can only have chunked them.
func TestFinalizeChunksLargeFollowUpFanOutPostgres(t *testing.T) {
	t.Parallel()
	finalizeLargeFanOutSuite(t, postgresOpener)
}

// TestFinalizeFailsLoudlyOverFollowUpLimitPostgres proves on PostgreSQL that one
// child past the limit fails the finalize with ErrFollowUpLimit and
// rolls the whole transaction back — nothing enqueued, state and run row unchanged.
func TestFinalizeFailsLoudlyOverFollowUpLimitPostgres(t *testing.T) {
	t.Parallel()
	finalizeOverFollowUpLimitSuite(t, postgresOpener)
}

// TestFinalizeSkipsCollidingFollowUpPostgres proves on PostgreSQL that a child
// whose unique_key already exists is skipped by the chunked insert's ON CONFLICT
// DO NOTHING, not counted, not fatal.
func TestFinalizeSkipsCollidingFollowUpPostgres(t *testing.T) {
	t.Parallel()
	finalizeCollidingFollowUpSuite(t, postgresOpener)
}
