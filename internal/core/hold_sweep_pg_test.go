//go:build integration

package core

import "testing"

func TestSweepFreesHeldJobThatHasRoomPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, missedReleaseSuite)
}

func TestSweepLetsInWhatIsDuePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, dueSweepSuite)
}

func TestReclaimedJobKeepsPlacePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, reclaimedPlaceSuite)
}

func TestKeyRowKeepsItsBurstPostgres(t *testing.T) {
	t.Parallel()
	keptBurstSuite(t, postgresOpener)
}

func TestKeyWalkGoesOnWhereItStoppedPostgres(t *testing.T) {
	t.Parallel()
	walkSuite(t, postgresOpener)
}

func TestPausedQueueDoesNotBlockItsKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, pausedHolderSuite)
}

func TestJobHeldOnAPausedQueueIsFoundAgainPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, heldOnPausedSuite)
}

func TestFasterRuleTakesHoldOfAKeyThatWaitsPostgres(t *testing.T) {
	t.Parallel()
	fasterRuleSuite(t, postgresOpener)
}
