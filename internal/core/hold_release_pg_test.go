//go:build integration

package core

import "testing"

func TestAttemptsEndFreesItsPlacePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, freedPlaceSuite)
}

func TestReleaseStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	releaseCountSuite(t, postgresOpener)
}

func TestFailedReleaseIsTriedAgainPostgres(t *testing.T) {
	t.Parallel()
	failedReleaseSuite(t, postgresOpener)
}

func TestStoppedRunnerReleasesWhatItsJobsFreePostgres(t *testing.T) {
	t.Parallel()
	stoppedReleaseSuite(t, postgresOpener)
}

func TestDrainReleasesWhatItsJobsFreePostgres(t *testing.T) {
	t.Parallel()
	drainedReleaseSuite(t, postgresOpener)
}

func TestCompleteTxReleasesTheKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, completedPlaceSuite)
}

func TestReleaseLeavesAKeyWithoutACapAlonePostgres(t *testing.T) {
	t.Parallel()
	uncappedReleaseSuite(t, postgresOpener)
}

func TestUncertainFinalizeStillReleasesItsKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, uncertainFinalizeSuite)
}

func TestHostsDriverTellsOfAFreePlaceByItsOutcomePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, hostsFinalizeSuite)
}

func TestLateReleaseKeepsTheRunsClockPostgres(t *testing.T) {
	t.Parallel()
	lateReleaseSuite(t, postgresOpener)
}

func TestHungReleaseEndsSoonAfterItsRunPostgres(t *testing.T) {
	t.Parallel()
	hungReleaseSuite(t, postgresOpener)
}

func TestAttemptThatOutlivesItsRunReleasesItsKeyPostgres(t *testing.T) {
	t.Parallel()
	outlivingAttemptSuite(t, postgresOpener)
}
