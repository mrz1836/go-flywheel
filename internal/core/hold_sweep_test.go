package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of the sweep's walk over the keys, which finds what a release or a pass has missed. The
// PostgreSQL mirror is hold_sweep_pg_test.go.

func TestSweepFreesHeldJobThatHasRoom(t *testing.T) {
	t.Parallel()
	missedReleaseSuite(t, sqliteOpener)
}

// missedReleaseSuite ends the holder of the only place with nobody to release it, in two keys of
// which one has no job left. A sweep lets the next job in, and forgets the key that is idle.
func missedReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	idle := LimitKey{Name: customer.Name, Key: "idle"}
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: idle})
	passGate(t, db)
	endLetIn(t, db)
	passGate(t, db)
	require.Equal(t, map[string]int{"succeeded": 1, "held:limit": 1}, statesOf(t, db, customer))
	reclaimed, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Zero(t, reclaimed)
	assert.Equal(t, map[string]int{"succeeded": 1, "available": 1}, statesOf(t, db, customer))
	assert.Equal(t, []string{customer.Key}, queryStringList(t, db, `SELECT key FROM job_keys`))
}

func TestSweepLetsInWhatIsDue(t *testing.T) {
	t.Parallel()
	dueSweepSuite(t, sqliteOpener)
}

// dueSweepSuite has one sweep let in the jobs that are due, whose keys it has never seen. Then it
// is the lease sweep alone that discards a crashed job of a key, and lets its next one in.
func dueSweepSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	crashed := insertLimited(t, db, 1, InsertOpts{Queue: "q", MaxAttempts: 1})[0]
	_, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, crashed, claimOneFrom(t, driverForTest(t, db), t.Context(), "q").ID)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	mustExec(t, db, `UPDATE jobs SET leased_until = $1 WHERE id = $2`, time.Now().Add(-time.Hour), crashed)
	reclaimed, err := driverForTest(t, db).Sweep(t.Context(), time.Now())
	require.NoError(t, err)
	assert.Equal(t, 1, reclaimed)
	assert.Equal(t, map[string]int{"discarded": 1, "available": 1}, statesOf(t, db, customer))
}

func TestReclaimedJobKeepsPlace(t *testing.T) {
	t.Parallel()
	reclaimedPlaceSuite(t, sqliteOpener)
}

// reclaimedPlaceSuite reclaims the lease of a job that has a retry left: it is available, and the
// key is full.
func reclaimedPlaceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	crashed := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	claimOneFrom(t, driverForTest(t, db), t.Context(), "q")
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	mustExec(t, db, `UPDATE jobs SET leased_until = $1 WHERE id = $2`, time.Now().Add(-time.Hour), crashed)
	reclaimed, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, 1, reclaimed)
	assert.Equal(t, []string{crashed}, jobsIn(t, db, StateAvailable))
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, customer))
}

func TestKeyRowKeepsItsBurst(t *testing.T) {
	t.Parallel()
	keptBurstSuite(t, sqliteOpener)
}

// keptBurstSuite uses a key's burst of ten up, ends those jobs, and sweeps a while later. A key
// that the sweep had forgotten would have its whole burst back: only the paced start follows.
func keptBurstSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, LimitRule{Rate: 1, Interval: time.Minute, Burst: 10})
	insertLimited(t, db, 10, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 10}, statesOf(t, db, customer))
	endLetIn(t, db)
	mustExec(t, db, `UPDATE job_keys SET next_at = $1`, time.Now().Add(-30*time.Second)) // a minute and a half later
	_, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	require.EqualValues(t, 1, countRows(t, db, "job_keys"))
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	assert.Equal(t, map[string]int{"succeeded": 10, "available": 1, "held:limit": 2}, statesOf(t, db, customer))
}

func TestKeyWalkGoesOnWhereItStopped(t *testing.T) {
	t.Parallel()
	walkSuite(t, sqliteOpener)
}

// walkSuite walks over three pages of idle keys, a page in each pass. The fourth pass begins
// anew.
func walkSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	store := func(n int) {
		mustExec(t, db, `INSERT INTO job_keys (name, key, updated_at) SELECT 'customer', 'k' || (1000 + n), $1 FROM (
			WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < $2) SELECT n FROM s) q`, time.Now(), n)
	}
	store(2*keyBatch + 1)
	var walk keyWalk
	for _, left := range []int{keyBatch + 1, 1, 0} {
		require.NoError(t, walk.pages(t.Context(), db, 1))
		assert.EqualValues(t, left, countRows(t, db, "job_keys"))
	}
	store(1)
	require.NoError(t, walk.pages(t.Context(), db, 1))
	assert.Zero(t, countRows(t, db, "job_keys"))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, walk.pages(ctx, db, 0), context.Canceled)
}

func TestPausedQueueDoesNotBlockItsKey(t *testing.T) {
	t.Parallel()
	pausedHolderSuite(t, sqliteOpener)
}

// pausedHolderSuite pauses the queue of the job that has the only place, which another one waits
// for. One sweep later that one has it, and once it has ended and the queue goes on, so has the
// first again, with no sweep to help.
func pausedHolderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	d := driverForTest(t, db)
	a := insertLimited(t, db, 1, InsertOpts{Queue: "a"})[0]
	passGate(t, db)
	b := insertLimited(t, db, 1, InsertOpts{Queue: "b"})[0]
	passGate(t, db)
	require.NoError(t, PauseQueue(t.Context(), db, "a"))
	passGate(t, db)
	require.Equal(t, []string{a}, jobsIn(t, db, StateAvailable), "the sweep alone takes a place back")
	_, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, []string{b}, jobsIn(t, db, StateAvailable))
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 1}, statesOf(t, db, customer))

	due := insertLimited(t, db, 1, InsertOpts{Queue: "a", Priority: 1})[0]
	passGate(t, db)
	assert.Equal(t, string(HoldLimit), deref(loadJob(t, db, due).HoldReason), "a due job on a paused queue waits for the limit")
	require.NoError(t, ResumeQueue(t.Context(), db, "a"))
	raw := claimOneFrom(t, d, t.Context(), "b")
	finalizeJob(t, d, t.Context(), raw, Result{}, nil)
	assert.Equal(t, []string{due}, jobsIn(t, db, StateAvailable))
	require.Equal(t, due, claimOneFrom(t, d, t.Context(), "a").ID)
}

func TestJobHeldOnAPausedQueueIsFoundAgain(t *testing.T) {
	t.Parallel()
	heldOnPausedSuite(t, sqliteOpener)
}

// heldOnPausedSuite has the only job of a key come due on a paused queue, and the pause go away
// with nobody told. A walk over the keys finds the job.
func heldOnPausedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	require.NoError(t, PauseQueue(t.Context(), db, "q"))
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, customer))
	require.NoError(t, new(keyWalk).pages(t.Context(), db, 0))
	require.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, customer), "the queue is still paused")
	mustExec(t, db, `DELETE FROM job_queues`)
	require.NoError(t, new(keyWalk).pages(t.Context(), db, 0))
	assert.Equal(t, map[string]int{"available": 1}, statesOf(t, db, customer))
}

func TestFasterRuleTakesHoldOfAKeyThatWaits(t *testing.T) {
	t.Parallel()
	fasterRuleSuite(t, sqliteOpener)
}

// fasterRuleSuite gives a key that has an hour to wait under its rate a faster one, and then sets
// its next start a year ahead, as a clock that was wrong leaves it. Neither waits that out.
func fasterRuleSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, LimitRule{Rate: 1, Interval: time.Hour})
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, customer))
	storeRule(t, db, customer.Name, LimitRule{Rate: 1000, Interval: time.Second})
	letInSoon := func(n int) {
		t.Helper()
		_, err := Sweep(t.Context(), db)
		require.NoError(t, err)
		require.Zero(t, countRows(t, db, "job_keys WHERE next_at > $1", time.Now().Add(10*time.Second)), "the clamped start is stored")
		soon(t, func() bool { passGate(t, db); return statesOf(t, db, customer)["available"] == n }, "they get in")
	}
	letInSoon(3)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	mustExec(t, db, `UPDATE job_keys SET next_at = $1`, time.Now().Add(365*24*time.Hour))
	letInSoon(4)
}

// TestSweepFindsDueJobsWithAHostsDriver sweeps SQLite with a Driver of the host's own, which
// names no database, by a clock whose zone is west of UTC. The times that the gate asks with are
// written in UTC as any others are, so it finds the job that is due.
func TestSweepFindsDueJobsWithAHostsDriver(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, sqliteOpener, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	west := time.Now().Add(time.Second).In(time.FixedZone("UTC-7", -7*60*60))
	_, err := SweepWithOptions(fixedClockCtx(west), WrapSQL(db.sql), SweepOpts{Driver: struct{ Driver }{driverForTest(t, db)}})
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"available": 1}, statesOf(t, db, customer))
}
