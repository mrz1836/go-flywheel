//go:build integration

package core

import "testing"

func TestInsertAddsToTheKindsListPostgres(t *testing.T) {
	t.Parallel()
	insertKindListSuite(t, postgresOpener)
}

func TestClaimArmsTheKindsListOncePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, claimKindListSuite)
}

func TestSweepAddsTheKindsListPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, sweepKindListSuite)
}

func TestOneAlertWorkerServesManyKindsPostgres(t *testing.T) {
	t.Parallel()
	alertSuite(t, postgresOpener)
}

func TestChainStopsWhenAKindRepeatsPostgres(t *testing.T) {
	t.Parallel()
	chainSuite(t, postgresOpener)
}

func TestKindListCostsNothingToOtherKindsPostgres(t *testing.T) {
	t.Parallel()
	kindListStatementSuite(t, postgresOpener)
}

func TestReservedKindsAreRefusedPostgres(t *testing.T) {
	t.Parallel()
	reservedKindSuite(t, postgresOpener)
}

func TestKindListIsShownPostgres(t *testing.T) {
	t.Parallel()
	shownKindListSuite(t, postgresOpener)
}

func TestABadWorkerThatFollowsBlocksNoJobPostgres(t *testing.T) {
	t.Parallel()
	badFollowerSuite(t, postgresOpener)
}
