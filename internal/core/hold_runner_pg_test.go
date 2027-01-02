//go:build integration

package core

import (
	"errors"
	"testing"
	"time"
)

func TestLimitCapsConcurrencyPerKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, capSuite)
}

func TestLimitRatePacesStartsPostgres(t *testing.T) {
	t.Parallel()
	rateSuite(t, postgresOpener)
}

func TestLimitRetryGivesSlotBackPostgres(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, postgresOpener, Result{}, errors.New("no"))
}

func TestLimitSnoozeGivesSlotBackPostgres(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, postgresOpener, Result{Snooze: new(time.Hour)}, nil)
}

func TestInterruptedJobKeepsSlotPostgres(t *testing.T) {
	t.Parallel()
	interruptedSlotSuite(t, postgresOpener)
}

func TestExpiredJobGivesSlotBackWithoutSchedulerPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredHolderSuite)
}

func TestRateOnlyKeyNeverStallsPostgres(t *testing.T) {
	t.Parallel()
	uncappedSuite(t, postgresOpener)
}

func TestFailedReleaseIsTriedAgainPostgres(t *testing.T) {
	t.Parallel()
	failedReleaseSuite(t, postgresOpener)
}

func TestStoppedRunnerReleasesWhatItsJobsFreePostgres(t *testing.T) {
	t.Parallel()
	stoppedReleaseSuite(t, postgresOpener)
}

func TestCompleteTxReleasesTheKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, completedSlotSuite)
}

func TestWakeSaysThatAJobIsHeldPostgres(t *testing.T) {
	t.Parallel()
	heldWakeSuite(t, postgresOpener)
}

func TestGateCostsNothingWithoutHeldJobsPostgres(t *testing.T) {
	t.Parallel()
	unusedGateSuite(t, postgresOpener)
}

func TestGroupWaitsForLimitedChildrenPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, limitedGroupSuite)
}

func TestStepRunnerFindsHeldJobsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, heldStepSuite)
}

func TestSchedulerLetsHeldJobsInPostgres(t *testing.T) {
	t.Parallel()
	holdsActivitySuite(t, postgresOpener)
}

func TestHoldsNeedTheirTablesPostgres(t *testing.T) {
	t.Parallel()
	holdTablesSuite(t, postgresOpener)
}

func TestDrainReleasesWhatItsJobsFreePostgres(t *testing.T) {
	t.Parallel()
	drainedReleaseSuite(t, postgresOpener)
}

func TestGateGoesOnWhileThereIsMorePostgres(t *testing.T) {
	t.Parallel()
	backlogSuite(t, postgresOpener)
}
