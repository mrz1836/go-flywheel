//go:build integration

package core

import "testing"

// TestCrashDiscardedChildEndsTheGroupPostgres runs the end of a group in a sweep
// on PostgreSQL, inside the reclaim statement's transaction.
func TestCrashDiscardedChildEndsTheGroupPostgres(t *testing.T) {
	t.Parallel()
	crashDiscardGroupSuite(t, NewPostgresIsolatedDB(t))
}
