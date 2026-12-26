//go:build integration

package core

import "testing"

// onBothIDTypes runs suite on PostgreSQL with text and with uuid ids.
func onBothIDTypes(t *testing.T, suite func(t *testing.T, open dbOpener)) {
	t.Helper()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			suite(t, schema.open)
		})
	}
}

func TestContinuationFollowsEveryEndPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, followsEveryEndSuite)
}

func TestRetrySnoozeAndReclaimAreNotEndsPostgres(t *testing.T) {
	t.Parallel()
	notEndsSuite(t, postgresOpener)
}

func TestContinuationFollowsOnlyItsConditionPostgres(t *testing.T) {
	t.Parallel()
	conditionSuite(t, postgresOpener)
}

func TestContinuationTakesWhatItLeavesEmptyFromTheJobItFollowsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, inheritSuite)
}

func TestArgsStayInTheDatabaseUnlessTheyArePassedOnPostgres(t *testing.T) {
	t.Parallel()
	argsReadSuite(t, postgresOpener)
}

func TestContinuationRollsBackWithTheEndPostgres(t *testing.T) {
	t.Parallel()
	endRollbackSuite(t, postgresOpener)
}

func TestContinuationWithoutConditionIsRefusedPostgres(t *testing.T) {
	t.Parallel()
	refusedContinuationSuite(t, postgresOpener)
}

func TestOnEndTakesItsKindsDefaultsPostgres(t *testing.T) {
	t.Parallel()
	onEndDefaultsSuite(t, postgresOpener)
}

func TestFailingInsertHookDoesNotBlockTheSweepPostgres(t *testing.T) {
	t.Parallel()
	failingHookSuite(t, postgresOpener)
}

func TestCopiedMetadataDropsTheReservedKeyPostgres(t *testing.T) {
	t.Parallel()
	copiedMetadataSuite(t, postgresOpener)
}

func TestStillEndedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, stillEndedSuite)
}

func TestBulkCancelLeavesWhatFollowsACancelPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, bulkContinuationSuite)
}

func TestFollowingABatchOfJobsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, followBatchSuite)
}

func TestFinalizeStatementCountPostgres(t *testing.T) {
	t.Parallel()
	finalizeStatementSuite(t, postgresOpener, []string{"BEGIN", "SELECT", "UPDATE", "WITH", "COMMIT"}, 3)
}

func TestTwoEndsAtOneMomentAreTwoPostgres(t *testing.T) {
	t.Parallel()
	oneMomentSuite(t, postgresOpener)
}
