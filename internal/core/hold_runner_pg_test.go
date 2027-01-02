//go:build integration

package core

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLimitCapsConcurrencyPerKeyPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, capSuite)
}

func TestLimitRatePacesStartsPostgres(t *testing.T) {
	t.Parallel()
	rateSuite(t, postgresOpener)
}

func TestLimitRetryGivesPlaceBackPostgres(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, postgresOpener, Result{}, errors.New("no"))
}

func TestLimitSnoozeGivesPlaceBackPostgres(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, postgresOpener, Result{Snooze: new(time.Hour)}, nil)
}

func TestInterruptedJobKeepsPlacePostgres(t *testing.T) {
	t.Parallel()
	interruptedPlaceSuite(t, postgresOpener)
}

func TestExpiredJobGivesPlaceBackWithoutSchedulerPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredHolderSuite)
}

func TestRateOnlyKeyNeverStallsPostgres(t *testing.T) {
	t.Parallel()
	uncappedSuite(t, postgresOpener)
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

func TestGateGoesOnWhileThereIsMorePostgres(t *testing.T) {
	t.Parallel()
	backlogSuite(t, postgresOpener)
}

func TestRunUntilIdleFillsFreedPlacesBesideALongJobPostgres(t *testing.T) {
	t.Parallel()
	busyPoolSuite(t, postgresOpener)
}

func TestRunUntilIdleGivesUpOnAGateThatFailsPostgres(t *testing.T) {
	t.Parallel()
	failingGateSuite(t, postgresOpener)
}

func TestLastPacedStartIsNotSleptThroughPostgres(t *testing.T) {
	t.Parallel()
	lastStartSuite(t, postgresOpener)
}

func TestRunnerSleepsToTheNextStartPostgres(t *testing.T) {
	t.Parallel()
	nextStartSuite(t, postgresOpener)
}

func TestStartLetInElsewhereIsNotSleptThroughPostgres(t *testing.T) {
	t.Parallel()
	startElsewhereSuite(t, postgresOpener)
}

func TestRunUntilIdleWithoutLimitsAsksNothingOfTheGatePostgres(t *testing.T) {
	t.Parallel()
	pendingOnlySuite(t, postgresOpener)
}

func TestWakeByHandOpensTheGatePostgres(t *testing.T) {
	t.Parallel()
	wakeByHandSuite(t, postgresOpener)
}

func TestRemoteWakesAskTheGateOnceASecondPostgres(t *testing.T) {
	t.Parallel()
	remoteWakesSuite(t, postgresOpener)
}

// TestLimitedJobOfAnotherProcessStartsAtOncePostgres inserts a job under a limit through a hub that
// notifies. A runner on a hub of its own hears of it, and runs the job. It polls once a minute, and no
// Scheduler leads, so nothing but the notification can have told it.
func TestLimitedJobOfAnotherProcessStartsAtOncePostgres(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, postgresOpener, 1)
	theirs, err := NewWakeupsWithOptions(WakeupsOpts{Notify: true, DB: db})
	require.NoError(t, err)
	t.Cleanup(func() { _ = theirs.Close() })
	ours := newListeningHub(t, WakeupsOpts{DB: db})
	listenInBackground(t, ours)
	requireListenerState(t, ours, "listening")
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Wakeups, cfg.PollInterval = ours, time.Minute })
	running(t, r)
	lastAsked := func() time.Duration {
		r.gate.mu.Lock()
		defer r.gate.mu.Unlock()
		return time.Since(r.gate.asked)
	}
	soon(t, func() bool { return lastAsked() < gateSleep }, "the runner has asked")
	soon(t, func() bool { return lastAsked() > gateSleep }, "and a second has gone by")
	began := time.Now()
	_, err = Insert(t.Context(), NewClientWithOptions(db, ClientOpts{Wakeups: theirs}), limitedArgs{}, InsertOpts{Queue: "q", Limit: customer})
	require.NoError(t, err)
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 1 }, "the job runs")
	assert.Less(t, time.Since(began), gateRefresh)
}
