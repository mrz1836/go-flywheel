//go:build integration

package core

import "testing"

// TestSampleQueueHealthEmptyPostgres proves the empty-queue zero-value snapshot
// on Postgres.
func TestSampleQueueHealthEmptyPostgres(t *testing.T) {
	t.Parallel()
	assertQueueHealthEmpty(t, NewPostgresIsolatedDB(t))
}

// TestSampleQueueHealthWithQueuesCountsOnlyThoseQueuesPostgres proves on
// Postgres that a sample scoped to chosen queues counts only their jobs in every
// figure.
func TestSampleQueueHealthWithQueuesCountsOnlyThoseQueuesPostgres(t *testing.T) {
	t.Parallel()
	assertQueueHealthCountsOnlyThoseQueues(t, NewPostgresIsolatedDB(t))
}

// TestSampleQueueHealthWithQueuesIgnoresAnotherQueuesOldestReadyJobPostgres
// proves on Postgres that a scoped sample's lag is its own queues' oldest ready
// job.
func TestSampleQueueHealthWithQueuesIgnoresAnotherQueuesOldestReadyJobPostgres(t *testing.T) {
	t.Parallel()
	assertQueueHealthIgnoresAnotherQueuesOldestReadyJob(t, NewPostgresIsolatedDB(t))
}

// TestRecentFailuresPostgres proves the recent-failures diagnosis read on
// Postgres.
func TestRecentFailuresPostgres(t *testing.T) {
	t.Parallel()
	assertRecentFailures(t, NewPostgresIsolatedDB(t))
}
