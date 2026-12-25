//go:build integration

package core

import "testing"

// TestTickAcrossClockChangesPostgres runs the two nights on PostgreSQL, whose
// driver returns the cursor in the process's zone and not in the clock's.
func TestTickAcrossClockChangesPostgres(t *testing.T) {
	t.Parallel()
	tickAcrossClockChangesSuite(t, postgresOpener)
}
