package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lostClaimSuite reclaims a running attempt's job by hand, with the reclaim
// grace off, and proves what the attempt's worker sees: with CancelOnLostClaim
// its context ends with the cause ErrClaimLost at the next renewal, and
// without it nothing happens to the worker, which is the default.
func lostClaimSuite(t *testing.T, open dbOpener) {
	t.Helper()
	pastTheLease := func() time.Time { return time.Now().Add(2 * coopLease) }
	cancelOnLost := func(cfg *RunnerConfig) { cfg.CancelOnLostClaim = true }

	// reclaim returns how many renewals ran before it.
	reclaim := func(t *testing.T, a *coopAttempt) int64 {
		t.Helper()
		// Take the claim while no renewal is in flight, so the next renewal finds
		// it gone.
		a.driver.hold()
		n, err := a.driver.Sweep(context.Background(), pastTheLease())
		require.NoError(t, err)
		require.Equal(t, 1, n)
		renewals := a.driver.renewals.Load()
		a.driver.resume()
		return renewals
	}

	t.Run("with CancelOnLostClaim the worker's context ends with ErrClaimLost", func(t *testing.T) {
		t.Parallel()
		w := newCoopWorker[coopArgs]("test.coop")
		a := startCoopAttempt(t, open(t), false, w, InsertOpts{}, cancelOnLost)
		before := reclaim(t, a)

		w.waitContextDone(t, "the worker was never told its claim was lost")
		assert.EqualValues(t, 1, a.driver.renewals.Load()-before, "the next renewal told it")
		require.ErrorIs(t, w.contextCause(), ErrClaimLost)
		assert.EqualValues(t, 0, a.probe.reads.Load(), "without CooperativeCancel nothing reads the job's state")

		a.finish(t)
		run := a.latestRun(t)
		assert.True(t, run.Superseded, "its result is discarded either way")
		assert.Equal(t, string(StateAvailable), jobState(t, a.db, a.jobID), "the superseded finalize changed nothing")
	})

	t.Run("without it the worker is left running", func(t *testing.T) {
		t.Parallel()
		w := newCoopWorker[coopArgs]("test.coop")
		a := startCoopAttempt(t, open(t), false, w, InsertOpts{})
		reclaim(t, a)

		a.driver.waitLost(t)
		w.assertContextAlive(t, 10*coopHeartbeat, "a lost claim must not stop the worker by default")
		a.finish(t)
		require.NoError(t, w.contextCause())
		assert.True(t, a.latestRun(t).Superseded)
	})

	t.Run("with CooperativeCancel too a reclaim is still ErrClaimLost", func(t *testing.T) {
		t.Parallel()
		w := newCoopWorker[coopArgs]("test.coop")
		a := startCoopAttempt(t, open(t), true, w, InsertOpts{}, cancelOnLost)
		before := reclaim(t, a)

		w.waitContextDone(t, "the worker was never told its claim was lost")
		assert.EqualValues(t, 1, a.driver.renewals.Load()-before, "the next renewal told it")
		require.ErrorIs(t, w.contextCause(), ErrClaimLost)
		a.finish(t)
	})

	t.Run("with CooperativeCancel too a cancel is still ErrJobCancelled", func(t *testing.T) {
		t.Parallel()
		w := newCoopWorker[coopArgs]("test.coop")
		a := startCoopAttempt(t, open(t), true, w, InsertOpts{}, cancelOnLost)
		before := a.cancelJob(t)

		w.waitContextDone(t, "the worker was never told the job was cancelled")
		assert.EqualValues(t, 1, a.driver.renewals.Load()-before, "the next renewal told it")
		require.ErrorIs(t, w.contextCause(), ErrJobCancelled)
		require.NotErrorIs(t, w.contextCause(), ErrClaimLost)
		a.finish(t)
	})
}

// TestLostClaimCancelsTheWorker runs lostClaimSuite on SQLite.
func TestLostClaimCancelsTheWorker(t *testing.T) {
	t.Parallel()
	lostClaimSuite(t, walFileOpener)
}

// TestCancelOnLostClaimNeedsTheHeartbeat proves the setting is refused where no
// renewal could ever find a lost claim.
func TestCancelOnLostClaimNeedsTheHeartbeat(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	_, err := NewRunner(RunnerConfig{
		DB: db, Driver: noGraceSQLiteDriver(db), Registry: NewRegistry(), Queues: []string{"default"},
		HeartbeatInterval: -1, CancelOnLostClaim: true,
	})
	require.ErrorIs(t, err, errRunnerCancelOnLostClaimNeedsHeartbeat)
}
