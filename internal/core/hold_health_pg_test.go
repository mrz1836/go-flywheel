//go:build integration

package core

import "testing"

func TestQueueHealthCountsHeldByReasonPostgres(t *testing.T) {
	t.Parallel()
	heldHealthSuite(t, postgresOpener)
}
