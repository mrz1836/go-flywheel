//go:build integration

package core

import "testing"

func TestLimitedJobIsInsertedHeldPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, limitedInsertSuite)
}

func TestLimitKeyWithoutNameIsRefusedPostgres(t *testing.T) {
	t.Parallel()
	refusedLimitSuite(t, postgresOpener)
}

func TestUnkeyedInsertStatementIsUnchangedPostgres(t *testing.T) {
	t.Parallel()
	unkeyedInsertSuite(t, postgresOpener)
}

func TestLargestChunkTakesLimitedJobsPostgres(t *testing.T) {
	t.Parallel()
	largestChunkSuite(t, postgresOpener)
}
