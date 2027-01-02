//go:build integration

package core

import "testing"

func TestKindDefaultLimitReachesEveryInsertPostgres(t *testing.T) {
	t.Parallel()
	kindLimitSuite(t, postgresOpener)
}

func TestKeyWithoutANameNeedsTheRegistryPostgres(t *testing.T) {
	t.Parallel()
	namelessKeySuite(t, postgresOpener)
}

func TestContinuationHasALimitOfItsOwnPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, followingLimitSuite)
}

func TestKindDefaultLimitCoversPlainInsertsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, plainInsertSuite)
}

func TestHandOverIsTheClaimsAlonePostgres(t *testing.T) {
	t.Parallel()
	handOverSuite(t, postgresOpener)
}

func TestJobsLeftByAHandOverKeepTheirPlacesPostgres(t *testing.T) {
	t.Parallel()
	leftJobsSuite(t, postgresOpener)
}

func TestStepRunnerHandsJobsOverPostgres(t *testing.T) {
	t.Parallel()
	steppedHandOverSuite(t, postgresOpener)
}

func TestUnknownKindGraceStartsAtFirstClaimPostgres(t *testing.T) {
	t.Parallel()
	heldGraceSuite(t, postgresOpener)
}

func TestKindsLimitIsPublishedPostgres(t *testing.T) {
	t.Parallel()
	publishedLimitSuite(t, postgresOpener)
}
