package core

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of what comes out of a hold, and when, pass by pass and with no Runner. The
// PostgreSQL mirror is hold_gate_pg_test.go.

// limitedArgs are the args of the jobs these tests put under a limit. The first Fail attempts of
// one fail.
type limitedArgs struct{ Fail int }

func (limitedArgs) Kind() string { return "limited" }

// limitedWorker works for a while, and retries a failed job 300 ms later.
type limitedWorker struct{ work time.Duration }

func (limitedWorker) Kind() string { return "limited" }

func (w limitedWorker) Work(ctx context.Context, job *Job[limitedArgs]) (Result, error) {
	if err := sleep(ctx, w.work); err != nil {
		return Result{}, err
	}
	if job.Attempt <= job.Args.Fail {
		return Result{}, errors.New("not yet")
	}
	return Result{}, nil
}

func (limitedWorker) NextRetry(error, int) time.Duration { return 300 * time.Millisecond }

// customer is the key that most of these tests have jobs of.
var customer = LimitKey{Name: "customer", Key: "42"}

// storeRule writes the declared rule of a limit, in the place of one that it has.
func storeRule(t testing.TB, db Executor, name string, rule limitRule) {
	t.Helper()
	storeRuleOf(t, db, name, "declared", "all", "", rule)
}

// storeRuleOf writes a rule with its source and its scope.
func storeRuleOf(t testing.TB, db Executor, name, source, scope, key string, rule limitRule) {
	t.Helper()
	mustExec(t, db, `DELETE FROM job_limits WHERE name = $1 AND source = $2 AND scope = $3 AND limit_key = $4`, name, source, scope, key)
	mustExec(t, db, `INSERT INTO job_limits (name, source, scope, limit_key, max_concurrent, rate, interval_ms, burst, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`, name, source, scope, key,
		rule.maxConcurrent, rule.rate, rule.interval.Milliseconds(), rule.burst, time.Now())
}

// limitedDB is a database on which at most max jobs of a customer run at once.
func limitedDB(t *testing.T, open dbOpener, most int) *testDB {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{maxConcurrent: most})
	return db
}

// insertLimited enqueues n jobs of the kind "limited" with opts and returns their ids.
func insertLimited(t testing.TB, db Executor, n int, opts InsertOpts) []string {
	t.Helper()
	if !opts.Limit.limited() {
		opts.Limit = customer
	}
	ids := make([]string, n)
	for i := range ids {
		var err error
		ids[i], err = Insert(t.Context(), NewClient(db), limitedArgs{}, opts)
		require.NoError(t, err)
	}
	return ids
}

// passGate runs passes of the gate over every queue until one leaves nothing.
func passGate(t testing.TB, db Executor) {
	t.Helper()
	for full := true; full; {
		var err error
		full, err = gatePass(t.Context(), db, nil, 0)
		require.NoError(t, err)
	}
}

// statesOf counts the jobs of a key by their state, with the reason of a hold.
func statesOf(t testing.TB, db Executor, key LimitKey) map[string]int {
	t.Helper()
	got := map[string]int{}
	var state string
	var n int
	require.NoError(t, scanEach(t.Context(), db, []any{&state, &n}, func() { got[state] = n },
		`SELECT state || COALESCE(':' || hold_reason, ''), count(*) FROM jobs
		WHERE limit_name = $1 AND limit_key = $2 AND deleted_at IS NULL GROUP BY 1`, key.Name, key.Key))
	return got
}

// endAdmitted ends the jobs that have been let in but for those named, as if a worker had
// succeeded at each. It releases nothing.
func endAdmitted(t testing.TB, db Executor, except ...string) []string {
	t.Helper()
	var a sqlArgs
	query := `UPDATE jobs SET state = 'succeeded', finalized_at = ` + a.bind(time.Now()) + ` WHERE state = 'available' AND deleted_at IS NULL`
	if len(except) > 0 {
		query += ` AND id NOT IN ` + a.bindList(except)
	}
	return queryStringList(t, db, query+` RETURNING id`, a.vals...)
}

// jobsIn returns the ids of the jobs in state, in the order that they are claimed.
func jobsIn(t testing.TB, db Executor, state JobState) []string {
	t.Helper()
	return queryStringList(t, db, `SELECT id FROM jobs WHERE state = $1 AND deleted_at IS NULL ORDER BY priority, scheduled_at, id`, string(state))
}

func TestGateLetsInWhatTheRuleAllows(t *testing.T) {
	t.Parallel()
	ruleSuite(t, sqliteOpener)
}

// ruleSuite has five jobs of a key under each combination of rules. The one in force is the key's
// override, then that of the whole limit, then the declared one, and it replaces those below it
// whole.
func ruleSuite(t *testing.T, open dbOpener) {
	t.Helper()
	type rules struct{ declared, override, key *limitRule }
	most := func(n int) *limitRule { return &limitRule{maxConcurrent: n} }
	for name, tc := range map[string]struct {
		rules rules
		want  int
	}{
		"none":                           {rules{}, 5},
		"a declared rule":                {rules{declared: most(2)}, 2},
		"an override":                    {rules{declared: most(2), override: most(3)}, 3},
		"an override without a declared": {rules{override: most(3)}, 3},
		"an override of the key":         {rules{declared: most(2), override: most(3), key: most(1)}, 1},
		"an override that lifts it":      {rules{declared: most(2), override: most(0)}, 5},
		"fields never merge":             {rules{declared: most(2), override: &limitRule{rate: 1, interval: time.Hour, burst: 4}}, 4},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			for _, r := range []struct {
				rule               *limitRule
				source, scope, key string
			}{
				{tc.rules.declared, "declared", "all", ""},
				{tc.rules.override, "override", "all", ""},
				{tc.rules.key, "override", "key", customer.Key},
			} {
				if r.rule != nil {
					storeRuleOf(t, db, customer.Name, r.source, r.scope, r.key, *r.rule)
				}
			}
			storeRuleOf(t, db, customer.Name, "override", "key", "another", limitRule{maxConcurrent: 4})
			storeRule(t, db, "another", limitRule{maxConcurrent: 4})
			insertLimited(t, db, 5, InsertOpts{Queue: "q"})
			passGate(t, db)
			want := map[string]int{"available": tc.want}
			if tc.want < 5 {
				want["held:limit"] = 5 - tc.want
			}
			assert.Equal(t, want, statesOf(t, db, customer))
			for _, row := range loadJobs(t, db, "state = 'available'") {
				assert.Nil(t, row.HoldReason)
				assert.Nil(t, row.HoldUntil)
				assert.Nil(t, row.HeldAt)
				assert.False(t, row.ScheduledAt.Before(row.CreatedAt), "due when it is let in")
			}
			for _, row := range loadJobs(t, db, "state = 'held'") {
				assert.Nil(t, row.HoldUntil)
				assert.NotNil(t, row.HeldAt)
			}
		})
	}
}

func TestHoldChainsFromDueToLimit(t *testing.T) {
	t.Parallel()
	holdChainSuite(t, sqliteOpener)
}

// holdChainSuite has the first of two jobs fail while the other waits for its slot. Its backoff
// ends while that one runs, and then it is held for its limit, and runs once that has ended.
func holdChainSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	d := driverForTest(t, db)
	first := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	second := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	hold := func(id string) *JobHold {
		view, err := FindJob(t.Context(), db, id)
		require.NoError(t, err)
		return view.Hold
	}
	assert.Equal(t, HoldLimit, hold(second).Reason)

	raw := claimOneFrom(t, d, t.Context(), "q")
	require.Equal(t, first, raw.ID)
	out := finalizeJob(t, d, t.Context(), raw, Result{}, &classifiedError{cause: errors.New("no"), class: ErrorTransient, retryDelay: time.Hour})
	assert.True(t, out.Held)
	assert.Equal(t, StateRetryable, out.State)
	held := hold(first)
	assert.Equal(t, HoldDue, held.Reason)
	assert.True(t, out.ScheduledAt.Equal(*held.Until))
	assert.Equal(t, []string{second}, jobsIn(t, db, StateAvailable))

	mustExec(t, db, `UPDATE jobs SET hold_until = $1 WHERE id = $2`, time.Now(), first) // the hour has gone by
	passGate(t, db)
	held = hold(first)
	assert.Equal(t, HoldLimit, held.Reason)
	assert.Equal(t, "customer=42", held.Name)
	assert.Nil(t, held.Until)

	raw = claimOneFrom(t, d, t.Context(), "q")
	require.Equal(t, second, raw.ID)
	assert.False(t, finalizeJob(t, d, t.Context(), raw, Result{}, nil).Held)
	raw = claimOneFrom(t, d, t.Context(), "q")
	assert.Equal(t, first, raw.ID)
	assert.Equal(t, 2, raw.Attempt)
}

func TestAttemptsEndFreesItsSlot(t *testing.T) {
	t.Parallel()
	freedSlotSuite(t, sqliteOpener)
}

// freedSlotSuite ends the attempt that has the only slot of a key in each way there is. The next
// job has the slot at once, but for the one of a shutdown, whose job keeps it. The run says how
// the attempt went.
func freedSlotSuite(t *testing.T, open dbOpener) {
	t.Helper()
	wait := time.Hour
	failed := &classifiedError{cause: errors.New("no"), class: ErrorTransient, retryDelay: time.Hour}
	for name, tc := range map[string]struct {
		result Result
		err    error
		spent  bool // the attempt was the job's last
		want   map[string]int
		state  JobState
		run    RunOutcome
	}{
		"success": {want: map[string]int{"succeeded": 1, "available": 1}, state: StateSucceeded, run: OutcomeSuccess},
		"an error": {
			err: failed, want: map[string]int{"held:due": 1, "available": 1}, state: StateRetryable, run: OutcomeError,
		},
		"a snooze": {
			result: Result{Snooze: &wait}, want: map[string]int{"held:due": 1, "available": 1}, state: StateScheduled, run: OutcomeSnooze,
		},
		"the last error": {
			err: failed, spent: true, want: map[string]int{"discarded": 1, "available": 1}, state: StateDiscarded, run: OutcomeError,
		},
		"a cancel": {
			result: Result{Cancel: true}, want: map[string]int{"cancelled": 1, "available": 1}, state: StateCancelled, run: OutcomeCancelled,
		},
		"a shutdown": {
			err:  &interruptedError{cause: errors.New("stop"), unstarted: true},
			want: map[string]int{"available": 1, "held:limit": 1}, state: StateAvailable, run: OutcomeInterrupted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			d := driverForTest(t, db)
			opts := InsertOpts{Queue: "q"}
			if tc.spent {
				opts.MaxAttempts = 1
			}
			id := insertLimited(t, db, 1, opts)[0]
			insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 200})
			passGate(t, db)
			raw := claimOneFrom(t, d, t.Context(), "q")
			require.Equal(t, id, raw.ID)
			assert.Equal(t, customer, raw.Limit)
			var moved []transition
			ctx := context.WithValue(t.Context(), transitionHookKey{}, func(m []transition) { moved = append(moved, m...) })
			out := finalizeJob(t, d, ctx, raw, tc.result, tc.err)
			assert.Equal(t, tc.state, out.State)
			assert.Equal(t, tc.want["held:due"] == 1, out.Held)
			assert.Equal(t, tc.want, statesOf(t, db, customer))
			run := loadRuns(t, db, "job_id = $1", id)[0]
			assert.Equal(t, string(tc.run), run.Outcome)
			assert.Equal(t, string(tc.state), deref(run.JobState))
			require.Len(t, moved, 1)
			assert.Equal(t, loadJob(t, db, id).State, string(moved[0].To))
		})
	}
}

func TestSweepFreesHeldJobThatHasRoom(t *testing.T) {
	t.Parallel()
	missedReleaseSuite(t, sqliteOpener)
}

// missedReleaseSuite ends the holder of the only slot with nobody to release it, in two keys of
// which one has no job left. A sweep lets the next job in, and forgets the key that is idle.
func missedReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	idle := LimitKey{Name: customer.Name, Key: "idle"}
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: idle})
	passGate(t, db)
	endAdmitted(t, db)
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

func TestReclaimedJobKeepsSlot(t *testing.T) {
	t.Parallel()
	reclaimedSlotSuite(t, sqliteOpener)
}

// reclaimedSlotSuite reclaims the lease of a job that has a retry left: it is available, and the
// key is full.
func reclaimedSlotSuite(t *testing.T, open dbOpener) {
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
	storeRule(t, db, customer.Name, limitRule{rate: 1, interval: time.Minute, burst: 10})
	insertLimited(t, db, 10, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 10}, statesOf(t, db, customer))
	endAdmitted(t, db)
	mustExec(t, db, `UPDATE job_keys SET next_at = $1`, time.Now().Add(-30*time.Second)) // a minute and a half later
	_, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	require.EqualValues(t, 1, countRows(t, db, "job_keys"))
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	assert.Equal(t, map[string]int{"succeeded": 10, "available": 1, "held:limit": 2}, statesOf(t, db, customer))
}

func TestKeyIsNotWokenForNothing(t *testing.T) {
	t.Parallel()
	staleWakeSuite(t, sqliteOpener)
}

// staleWakeSuite has keys that are due for a look when none of their jobs is left. One pass looks
// at them, and no later one does.
func staleWakeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{rate: 1, interval: time.Minute})
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.EqualValues(t, 1, countRows(t, db, "job_keys WHERE wake_at IS NOT NULL"))
	mustExec(t, db, `UPDATE jobs SET state = 'cancelled', finalized_at = $1, hold_reason = NULL, held_at = NULL`, time.Now())
	mustExec(t, db, `UPDATE job_keys SET next_at = $1, wake_at = $2`, time.Now().Add(-time.Hour), time.Now())
	passGate(t, db)
	assert.Zero(t, countRows(t, db, "job_keys WHERE wake_at IS NOT NULL"))
	q, err := askGate(t.Context(), db, nil, 0, true)
	require.NoError(t, err)
	assert.Equal(t, gateQuestion{}, q)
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
		mustExec(t, db, `INSERT INTO job_keys (scope, name, key, updated_at) SELECT 'limit', 'customer', 'k' || (1000 + n), $1 FROM (
			WITH RECURSIVE s(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM s WHERE n < $2) SELECT n FROM s) q`, time.Now(), n)
	}
	store(2*keyBatch + 1)
	var walk keyWalk
	for _, left := range []int{keyBatch + 1, 1, 0} {
		require.NoError(t, walk.pass(t.Context(), db, 1))
		assert.EqualValues(t, left, countRows(t, db, "job_keys"))
	}
	store(1)
	require.NoError(t, walk.pass(t.Context(), db, 1))
	assert.Zero(t, countRows(t, db, "job_keys"))

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, walk.pass(ctx, db, 0), context.Canceled)
}

func TestGateNeverAdmitsExpiredJob(t *testing.T) {
	t.Parallel()
	expiredHeldSuite(t, sqliteOpener)
}

// expiredHeldSuite has a job expire in each hold, beside one that doesn't. The gate, a release
// and the sweep all let the other one in, though the expired ones would go first.
func expiredHeldSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	holder := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1, ExpiresIn: time.Hour})
	good := insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1, ExpiresIn: time.Hour})
	mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE priority = 1`, time.Now().Add(-time.Second))
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 1, "held:limit": 4, "held:due": 1}, statesOf(t, db, customer))
	require.Equal(t, []string{holder}, endAdmitted(t, db))
	require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer}))
	require.Equal(t, good[:1], endAdmitted(t, db))
	_, err := Sweep(t.Context(), db)
	require.NoError(t, err)
	require.Equal(t, good[1:2], endAdmitted(t, db))
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 300})
	passGate(t, db)
	assert.Equal(t, good[2:], jobsIn(t, db, StateAvailable))
	ended, err := ExpireJobs(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, 2, ended)
}

func TestPausedQueueDoesNotBlockItsKey(t *testing.T) {
	t.Parallel()
	pausedHolderSuite(t, sqliteOpener)
}

// pausedHolderSuite pauses the queue of the job that has the only slot, which another one waits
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
	require.Equal(t, []string{a}, jobsIn(t, db, StateAvailable), "the sweep alone takes a slot back")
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

func TestRateSkipsJobThatExpiresBeforeItsStart(t *testing.T) {
	t.Parallel()
	expiringStartSuite(t, sqliteOpener)
}

// expiringStartSuite has three jobs under a rate of one a second. The second would have expired
// by its start, so the third has that start.
func expiringStartSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{rate: 1, interval: time.Second})
	first := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1})[0]
	second := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 2, ExpiresIn: 900 * time.Millisecond})[0]
	third := insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 3, ExpiresIn: time.Minute})[0]
	passGate(t, db)
	assert.Equal(t, []string{first, third}, jobsIn(t, db, StateAvailable))
	assert.Equal(t, string(HoldLimit), deref(loadJob(t, db, second).HoldReason))
	assert.Equal(t, time.Second, loadJob(t, db, third).ScheduledAt.Sub(loadJob(t, db, first).ScheduledAt))
}

func TestFreedSlotInCallerTxNudgesKey(t *testing.T) {
	t.Parallel()
	nudgeSuite(t, sqliteOpener)
}

// nudgeSuite frees the only slot of a key in a transaction of the caller's: an insert on it ends
// the expired job that has its active key. The gate is told of the key by the commit and not before,
// and its next pass lets in the best job that waits.
func nudgeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", UniqueActiveKey: "report-7", ExpiresIn: time.Hour})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 1, ExpiresIn: time.Hour})
	best := insertLimited(t, db, 1, InsertOpts{Queue: "r", Priority: 50})[0]
	passGate(t, db)
	mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE expires_at IS NOT NULL`, time.Now().Add(-time.Second))

	insert := func(t *testing.T, tx Executor) {
		_, err := Enqueue(t.Context(), NewClient(db), "report", nil, InsertOpts{Exec: tx, UniqueActiveKey: "report-7"})
		require.NoError(t, err)
	}
	undone := beginTx(t, db)
	insert(t, undone)
	require.NoError(t, undone.Rollback(t.Context()))
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 3}, statesOf(t, db, customer))
	assert.Empty(t, nudges(t, db))

	tx := beginTx(t, db)
	insert(t, tx)
	if dialectOf(db) == DialectPostgres { // which would wait for the caller, had that locked the key
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		require.NoError(t, releaseKeys(ctx, db, []LimitKey{customer}))
	}
	require.NoError(t, tx.Commit(t.Context()))
	assert.Equal(t, map[string]int{"expired": 1, "held:limit": 3}, statesOf(t, db, customer))
	assert.Equal(t, []string{"customer=42"}, nudges(t, db))
	passGate(t, db)
	assert.Equal(t, map[string]int{"expired": 1, "available": 1, "held:limit": 2}, statesOf(t, db, customer))
	assert.Equal(t, string(StateAvailable), jobState(t, db, best), "and not the one that has expired")
}

func TestHeldJobsKeepTheirOrder(t *testing.T) {
	t.Parallel()
	orderSuite(t, sqliteOpener)
}

// orderSuite has jobs of one key with priorities on three queues, one of them paused at first,
// moves one of them, and lets them in one by one. The best of all goes each time, whether few
// queues have held jobs or many.
func orderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, others := range []int{0, 2 * fewQueues} {
		t.Run(fmt.Sprintf("%d other queues", others), func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			for i := range others {
				insertLimited(t, db, 2, InsertOpts{Queue: fmt.Sprintf("o%02d", i), Limit: LimitKey{Name: customer.Name, Key: fmt.Sprint("other", i)}})
			}
			passGate(t, db)
			endAdmitted(t, db)
			add := func(queue string, priority int) string {
				return insertLimited(t, db, 1, InsertOpts{Queue: queue, Priority: priority})[0]
			}
			next := func() []string {
				endAdmitted(t, db)
				require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer}))
				return jobsIn(t, db, StateAvailable)
			}
			first := add("a", 50)
			a1, b1, a2, p1 := add("a", 100), add("b", 100), add("a", 100), add("p", 100)
			low := add("b", 5)
			require.NoError(t, PauseQueue(t.Context(), db, "p"))
			passGate(t, db)
			require.Equal(t, []string{low}, jobsIn(t, db, StateAvailable))
			assert.Equal(t, []string{first}, next())
			assert.Equal(t, []string{a1}, next())
			urgent := add("c", 10)
			passGate(t, db)
			assert.Equal(t, []string{urgent}, next())
			require.NoError(t, SetJobPriority(t.Context(), db, a2, 20))
			assert.Equal(t, []string{a2}, next())
			require.NoError(t, ResumeQueue(t.Context(), db, "p"))
			assert.Equal(t, []string{b1}, next())
			assert.Equal(t, []string{p1}, next())
			assert.Empty(t, next())
		})
	}
}

func TestUsedFromNeverHidesASlotInUse(t *testing.T) {
	t.Parallel()
	usedFromSuite(t, sqliteOpener)
}

// usedFromSuite has one job work for long on one of two slots, while sixty others go through the
// other one. The count of the slots goes on to see it, however far it has moved on, and no third
// slot opens.
func usedFromSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 2)
	long := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	insertLimited(t, db, 60, InsertOpts{Queue: "q"})
	passGate(t, db)
	for range 60 {
		require.Len(t, endAdmitted(t, db, long), 1)
		mustExec(t, db, `UPDATE job_keys SET updated_at = $1`, time.Now().Add(-time.Minute)) // so that it may be written
		require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer}))
		require.Zero(t, countRows(t, db, "job_keys k JOIN jobs j ON j.id = $1 WHERE k.used_from > j.scheduled_at", long))
	}
	assert.Equal(t, []string{long}, jobsIn(t, db, StateAvailable))
}

func TestReleaseStatementCounts(t *testing.T) {
	t.Parallel()
	releaseCountSuite(t, sqliteOpener)
}

// releaseCountSuite counts what the end of an attempt sends. A finalize sends as much for a job under a
// limit as for any other, and a release that lets the next job in is a transaction of three statements.
func releaseCountSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	d := driverForTest(t, db)
	_, err := Enqueue(t.Context(), NewClient(db), "limited", nil, InsertOpts{Queue: "plain"})
	require.NoError(t, err)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	plain, limited := claimOneFrom(t, d, t.Context(), "plain"), claimOneFrom(t, d, t.Context(), "q")
	var sent []string
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		sent = append(sent, query)
		return nil
	}})
	call := &runtimeCall{releases: true}
	failed := &classifiedError{cause: errors.New("no"), class: ErrorTransient, retryDelay: time.Hour}
	finalizeJob(t, d, t.Context(), plain, Result{}, failed)
	asAnyOther := len(sent)
	sent = nil
	finalizeJob(t, d, withRuntimeCall(t.Context(), call), limited, Result{}, failed)
	assert.Len(t, sent, asAnyOther, "%q", sent)
	assert.Equal(t, []LimitKey{customer}, call.freed, "the Runner's to release")

	sent = nil
	require.NoError(t, releaseKeys(t.Context(), db, call.freed))
	assert.Len(t, sent, 5, "%q", sent)
	assert.Equal(t, map[string]int{"held:due": 1, "available": 1}, statesOf(t, db, customer))
}

func TestManyKeysAreLetInTogether(t *testing.T) {
	t.Parallel()
	manyKeysSuite(t, sqliteOpener)
}

// manyKeysSuite has more due jobs than one pass takes, of more keys than one release takes at
// once.
func manyKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const keys = 600
	db := limitedDB(t, open, 1)
	items, all := make([]BatchItem, 2*keys), make([]LimitKey, keys)
	for i := range items {
		all[i%keys] = LimitKey{Name: customer.Name, Key: fmt.Sprint(i % keys)}
		items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: fmt.Sprint("q", i%3), Limit: all[i%keys]}}
	}
	_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	passGate(t, db)
	require.EqualValues(t, keys, countRows(t, db, "jobs WHERE state = 'available'"))
	require.EqualValues(t, keys, countRows(t, db, "jobs WHERE hold_reason = 'limit'"))
	require.Len(t, endAdmitted(t, db), keys)
	require.NoError(t, releaseKeys(t.Context(), db, all))
	assert.EqualValues(t, keys, countRows(t, db, "jobs WHERE state = 'available'"))
	require.Len(t, endAdmitted(t, db), keys)
	_, err = Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Zero(t, countRows(t, db, "job_keys"))
}
