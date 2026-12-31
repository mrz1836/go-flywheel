package core

import (
	"context"
	"encoding/json"
	"slices"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of what the controls do to a job's expiry: those that give it another due time
// clear one that has passed by then, and the others leave it. The PostgreSQL mirror is
// expiry_controls_pg_test.go.

// movedJob is the kind of the jobs these tests move.
const movedJob = "code.send"

// movingControl is a control that gives a job another due time.
type movingControl struct {
	// from is the state it takes the job from.
	from JobState
	// past is whether the due time may be before now.
	past bool
	// action is what its entry in the control history says, and entry whether that names an
	// expiry it cleared.
	action AuditAction
	entry  bool
	// move makes the job due in after now, with stagger where the control takes one.
	move func(ctx context.Context, db Executor, job jobRow, now time.Time, in, stagger time.Duration) error
}

// movingControls are the six of them.
func movingControls() map[string]movingControl {
	replay := func(in, stagger time.Duration) ReplayOpts {
		return ReplayOpts{
			States: []JobState{StateExpired}, Kinds: []string{movedJob}, Stagger: stagger, RetryOpts: RetryOpts{Delay: in},
		}
	}
	return map[string]movingControl{
		"RetryJobWithOptions": {
			from: StateExpired, action: AuditRetried, entry: true,
			move: func(ctx context.Context, db Executor, job jobRow, _ time.Time, in, _ time.Duration) error {
				return RetryJobWithOptions(ctx, db, job.ID, RetryOpts{Force: true, Delay: in})
			},
		},
		"a bulk retry": {
			from: StateExpired, action: AuditRetried, entry: true,
			move: func(ctx context.Context, db Executor, _ jobRow, _ time.Time, in, stagger time.Duration) error {
				_, err := BulkJobs(ctx, db, BulkSpec{
					Action: BulkRetry, Query: JobQuery{Kinds: []string{movedJob}}, Stagger: stagger, Retry: RetryOpts{Force: true, Delay: in},
				})
				return err
			},
		},
		"Replay": {
			from: StateExpired, action: AuditReplayed,
			move: func(ctx context.Context, db Executor, _ jobRow, _ time.Time, in, stagger time.Duration) error {
				_, err := Replay(ctx, db, replay(in, stagger))
				return err
			},
		},
		"ReplayByParent": {
			from: StateExpired, action: AuditReplayed,
			move: func(ctx context.Context, db Executor, job jobRow, _ time.Time, in, stagger time.Duration) error {
				_, err := ReplayByParent(ctx, db, *job.ParentJobID, replay(in, stagger))
				return err
			},
		},
		"RescheduleJob": {
			from: StateAvailable, past: true, action: AuditRescheduled, entry: true,
			move: func(ctx context.Context, db Executor, job jobRow, now time.Time, in, _ time.Duration) error {
				return RescheduleJob(ctx, db, job.ID, now.Add(in))
			},
		},
		"a bulk reschedule": {
			from: StateAvailable, past: true, action: AuditRescheduled, entry: true,
			move: func(ctx context.Context, db Executor, _ jobRow, now time.Time, in, stagger time.Duration) error {
				_, err := BulkJobs(ctx, db, BulkSpec{
					Action: BulkReschedule, Query: JobQuery{Kinds: []string{movedJob}}, Stagger: stagger, RescheduleAt: now.Add(in),
				})
				return err
			},
		},
	}
}

// expiringChild inserts a job in state with a parent, and an expiry unless it is nil.
func expiringChild(t *testing.T, db *testDB, now time.Time, state JobState, expiry *time.Time) jobRow {
	t.Helper()
	parent := insertJob(t, db, jobRow{Kind: "parent", State: string(StateSucceeded), FinalizedAt: &now})
	row := jobRow{
		Kind: movedJob, State: string(state), ParentJobID: &parent.ID, ExpiresAt: expiry, CreatedAt: now.Add(-3 * time.Hour),
		ScheduledAt: now.Add(-2 * time.Hour),
	}
	if isTerminalStateString(row.State) {
		row.FinalizedAt = &now
	}
	return loadJob(t, db, insertJob(t, db, row).ID)
}

// lastEntry is the details of the last entry of a job in the control history, which must be
// of action.
func lastEntry(t *testing.T, db Executor, id string, action AuditAction) map[string]any {
	t.Helper()
	entries := auditEntriesFor(t, db, AuditTargetJob, id)
	require.NotEmpty(t, entries)
	require.Equal(t, action, entries[0].Action)
	var details map[string]any
	require.NoError(t, json.Unmarshal(entries[0].Details, &details))
	return details
}

// expiryRuleSuite moves a job with each control to a due time, and with an expiry, on each side
// of now and of each other. An expiry at or before the later of the due time and now is
// cleared, and the control's entry says which it was.
func expiryRuleSuite(t *testing.T, open dbOpener, cleared bool) {
	t.Helper()
	now := time.Date(2026, 3, 8, 14, 30, 0, 123456000, time.UTC)
	at := func(d time.Duration) *time.Time { t := now.Add(d); return &t }
	for name, control := range movingControls() {
		for _, in := range []time.Duration{0, time.Hour, -time.Hour} {
			if in < 0 && !control.past {
				continue
			}
			t.Run(name+" due in "+in.String(), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				ctx := clockCtx(t.Context(), clock.NewFixedClock(now))
				later := max(in, 0)
				expiries := []*time.Time{at(-time.Minute), at(0), at(later - time.Minute), at(later)}
				if !cleared {
					expiries = []*time.Time{at(later + time.Microsecond), at(later + time.Hour), nil}
				}
				for _, expiry := range expiries {
					mustExec(t, db, `DELETE FROM jobs`)
					job := expiringChild(t, db, now, control.from, expiry)
					require.NoError(t, control.move(ctx, db, job, now, in, 0))
					got := loadJob(t, db, job.ID)
					require.Equal(t, string(StateAvailable), got.State)
					require.True(t, now.Add(in).Equal(got.ScheduledAt))
					details := lastEntry(t, db, job.ID, control.action)
					if !cleared {
						assert.Equal(t, job.ExpiresAt, got.ExpiresAt, "%v", expiry)
						assert.NotContains(t, details, "cleared_expiry")
						continue
					}
					assert.Nil(t, got.ExpiresAt, "%v", expiry)
					if control.entry {
						assert.Equal(t, expiry.Format(time.RFC3339Nano), details["cleared_expiry"])
					} else {
						assert.NotContains(t, details, "cleared_expiry")
					}
					n, err := ExpireJobs(ctx, db)
					require.NoError(t, err)
					assert.Zero(t, n, "it can start")
				}
			})
		}
	}
}

func TestForcedRetryClearsAPassedExpiry(t *testing.T) {
	t.Parallel()
	expiryRuleSuite(t, sqliteOpener, true)
}

func TestRetryKeepsAFutureExpiry(t *testing.T) {
	t.Parallel()
	expiryRuleSuite(t, sqliteOpener, false)
}

func TestAStaggeredControlClearsEachExpiryByItsOwnDueTime(t *testing.T) {
	t.Parallel()
	staggeredExpirySuite(t, sqliteOpener)
}

// staggeredExpirySuite spreads four jobs over four hours, each with an expiry in ninety
// minutes. The two that are due by then keep it, and the others have it cleared.
func staggeredExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	now := time.Date(2026, 3, 8, 14, 30, 0, 0, time.UTC)
	expiry := now.Add(90 * time.Minute)
	for name, control := range movingControls() {
		if name == "RetryJobWithOptions" || name == "RescheduleJob" {
			continue // one job has no stagger
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := clockCtx(t.Context(), clock.NewFixedClock(now))
			parent := expiringChild(t, db, now, control.from, &expiry)
			ids := []string{parent.ID}
			for range 3 {
				ids = append(ids, insertJob(t, db, jobRow{
					Kind: movedJob, State: string(control.from), ParentJobID: parent.ParentJobID, ExpiresAt: &expiry, ScheduledAt: now, FinalizedAt: parent.FinalizedAt,
				}).ID)
			}
			slices.Sort(ids)
			require.NoError(t, control.move(ctx, db, parent, now, 0, 4*time.Hour))
			for i, id := range ids {
				job := loadJob(t, db, id)
				require.True(t, now.Add(time.Duration(i)*time.Hour).Equal(job.ScheduledAt), "job %d is due at %s", i, job.ScheduledAt)
				assert.Equal(t, i >= 2, job.ExpiresAt == nil, "job %d", i)
				_, named := lastEntry(t, db, id, control.action)["cleared_expiry"]
				assert.Equal(t, i >= 2 && control.entry, named, "job %d", i)
			}
		})
	}
}

func TestALongControlClearsWhatExpiresMeanwhile(t *testing.T) {
	t.Parallel()
	longControlSuite(t, sqliteOpener)
}

// longControlSuite puts two jobs back to work in a batch each, a minute apart, though both are
// due at the time the call began. The expiry of both is between the two: the first keeps it,
// and the second could not have started any more.
func longControlSuite(t *testing.T, open dbOpener) {
	t.Helper()
	now := time.Date(2026, 3, 8, 14, 30, 0, 0, time.UTC)
	expiry := now.Add(30 * time.Second)
	kinds := []string{movedJob}
	for name, control := range map[string]struct {
		from JobState
		move func(ctx context.Context, db Executor) error
	}{
		"Replay": {StateExpired, func(ctx context.Context, db Executor) error {
			_, err := Replay(ctx, db, ReplayOpts{States: []JobState{StateExpired}, Kinds: kinds, BatchSize: 1})
			return err
		}},
		"a bulk retry": {StateExpired, func(ctx context.Context, db Executor) error {
			_, err := BulkJobs(ctx, db, BulkSpec{Action: BulkRetry, Query: JobQuery{Kinds: kinds}, BatchSize: 1, Retry: RetryOpts{Force: true}})
			return err
		}},
		"a bulk reschedule": {StateAvailable, func(ctx context.Context, db Executor) error {
			_, err := BulkJobs(ctx, db, BulkSpec{Action: BulkReschedule, Query: JobQuery{Kinds: kinds}, BatchSize: 1, RescheduleAt: now})
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			clk := clock.NewSimulatedClock(now)
			jobs := []string{expiringChild(t, db, now, control.from, &expiry).ID, expiringChild(t, db, now, control.from, &expiry).ID}
			slices.Sort(jobs)
			updated := 0
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if sqlVerb(query) == "COMMIT" {
					if updated++; updated == 1 {
						clk.Advance(time.Minute)
					}
				}
				return nil
			}})
			require.NoError(t, control.move(clockCtx(t.Context(), clk), db))
			first, second := loadJob(t, db, jobs[0]), loadJob(t, db, jobs[1])
			assert.NotNil(t, first.ExpiresAt)
			assert.Nil(t, second.ExpiresAt)
			assert.True(t, now.Equal(second.ScheduledAt), "due when the call began")
		})
	}
}

func TestOnlyAForcedRetryRevivesAnExpiredJob(t *testing.T) {
	t.Parallel()
	expiredRevivalSuite(t, sqliteOpener)
}

// expiredRevivalSuite proves an expired job is a finished one to the controls that put jobs
// back to work: a retry needs Force, and a replay has to name the state.
func expiredRevivalSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, now := t.Context(), time.Now()
	past := now.Add(-time.Hour)
	job := expiringChild(t, db, now, StateExpired, &past)
	require.ErrorIs(t, RetryJob(ctx, db, job.ID), ErrJobTerminal)
	res, err := BulkJobs(ctx, db, BulkSpec{Action: BulkRetry, IDs: []string{job.ID}})
	require.NoError(t, err)
	assert.Zero(t, res.Changed)
	replayed, err := Replay(ctx, db, ReplayOpts{Kinds: []string{movedJob}})
	require.NoError(t, err)
	assert.Zero(t, replayed.Changed)
	assert.EqualValues(t, 1, replayed.SkippedTerminal)
	assert.Equal(t, job, loadJob(t, db, job.ID))

	replayed, err = ReplayByParent(ctx, db, *job.ParentJobID, ReplayOpts{States: []JobState{StateExpired}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, replayed.Changed)
	claimed, err := driverForTest(t, db).Dequeue(ctx, []string{defaultQueue}, AnyClass, true, 1, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1, "it runs again")
	assert.Equal(t, job.ID, claimed[0].ID)
}

func TestNoControlRevivesAnExpiredJobWhoseAttemptStillRuns(t *testing.T) {
	t.Parallel()
	expiredWhileRunningSuite(t, sqliteOpener)
}

// expiredWhileRunningSuite puts a running job back to work beside its attempt (AllowRunning),
// and has it expire before the next one starts. The attempt still runs, so nothing revives the
// job until it has returned, as after a cancel.
func expiredWhileRunningSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx, now := t.Context(), time.Now()
	d := driverForTest(t, db)
	parent := insertJob(t, db, jobRow{Kind: "parent", State: string(StateSucceeded), FinalizedAt: &now})
	id := insertJob(t, db, jobRow{Kind: movedJob, ParentJobID: &parent.ID, ScheduledAt: now.Add(-time.Minute)}).ID
	raw := claimOne(t, d, ctx)
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(ctx, runID, raw, now, "local", "exec"))
	require.NoError(t, RetryJobWithOptions(ctx, db, id, RetryOpts{AllowRunning: true}))
	setExpiry(t, db, id, now.Add(-time.Second))
	n, err := ExpireJobs(ctx, db)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	named := ReplayOpts{States: []JobState{StateExpired}, Kinds: []string{movedJob}}
	refused := func() {
		require.ErrorIs(t, RetryJobWithOptions(ctx, db, id, RetryOpts{Force: true}), ErrJobRunning)
		for _, dryRun := range []bool{true, false} {
			res, err := BulkJobs(ctx, db, BulkSpec{Action: BulkRetry, IDs: []string{id}, DryRun: dryRun, Retry: RetryOpts{Force: true}})
			require.NoError(t, err)
			assert.Equal(t, map[BulkSkipReason]int64{BulkSkipRunning: 1}, res.Skipped)
		}
		for _, replay := range []func() (ScopeResult, error){
			func() (ScopeResult, error) { return Replay(ctx, db, named) },
			func() (ScopeResult, error) { return ReplayByParent(ctx, db, parent.ID, named) },
		} {
			res, err := replay()
			require.NoError(t, err)
			assert.EqualValues(t, 1, res.SkippedRunning)
			assert.Zero(t, res.Changed)
		}
		assert.Equal(t, string(StateExpired), jobState(t, db, id))
	}
	refused()

	_, err = d.Finalize(ctx, raw, runID, Result{}, nil, now)
	require.NoError(t, err)
	res, err := Replay(ctx, db, named)
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed, "it has returned")
}

func TestOtherControlsLeaveTheExpiry(t *testing.T) {
	t.Parallel()
	untouchedExpirySuite(t, sqliteOpener)
}

// untouchedExpirySuite takes a job with an expiry through everything else that changes one: a
// pause, a resume, another priority, and each way an attempt puts it back in the queue. None
// touches the expiry, though it is before the time the job is due again.
func untouchedExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	day := 24 * time.Hour
	bulk := func(action BulkAction) func(t *testing.T, ctx context.Context, db *testDB, id string) {
		return func(t *testing.T, ctx context.Context, db *testDB, id string) {
			t.Helper()
			res, err := BulkJobs(ctx, db, BulkSpec{Action: action, IDs: []string{id}})
			require.NoError(t, err)
			require.EqualValues(t, 1, res.Changed)
		}
	}
	attempt := func(result Result, workErr error) func(t *testing.T, ctx context.Context, db *testDB, id string) {
		return func(t *testing.T, ctx context.Context, db *testDB, _ string) {
			t.Helper()
			d := driverForTest(t, db)
			finalizeJob(t, d, ctx, claimOne(t, d, ctx), result, workErr)
		}
	}
	for name, tc := range map[string]struct {
		paused bool
		change func(t *testing.T, ctx context.Context, db *testDB, id string)
	}{
		"PauseJob": {false, func(t *testing.T, ctx context.Context, db *testDB, id string) {
			t.Helper()
			require.NoError(t, PauseJob(ctx, db, id))
		}},
		"ResumeJob": {true, func(t *testing.T, ctx context.Context, db *testDB, id string) {
			t.Helper()
			require.NoError(t, ResumeJob(ctx, db, id))
		}},
		"SetJobPriority": {false, func(t *testing.T, ctx context.Context, db *testDB, id string) {
			t.Helper()
			require.NoError(t, SetJobPriority(ctx, db, id, 7))
		}},
		"a bulk pause":           {false, bulk(BulkPause)},
		"a bulk resume":          {true, bulk(BulkResume)},
		"a snooze":               {false, attempt(Result{Snooze: &day}, nil)},
		"a failed attempt":       {false, attempt(Result{}, assert.AnError)},
		"an interrupted attempt": {false, attempt(Result{}, ErrInterrupted)},
		"the sweep's reclaim": {false, func(t *testing.T, ctx context.Context, db *testDB, _ string) {
			t.Helper()
			d := driverForTest(t, db)
			crashAttempt(t, ctx, d, defaultQueue)
			sweepPastTheLease(t, crashScheduler(t, db, d))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			now := time.Now()
			expiry := now.Add(time.Hour).Truncate(time.Microsecond)
			state := StateAvailable
			if tc.paused {
				state = StatePaused
			}
			job := insertJob(t, db, jobRow{Kind: movedJob, State: string(state), MaxAttempts: 5, ScheduledAt: now.Add(-time.Minute), ExpiresAt: &expiry})
			tc.change(t, t.Context(), db, job.ID)
			got := loadJob(t, db, job.ID)
			assert.Contains(t, stateStrings(waitingStates()), got.State)
			require.NotNil(t, got.ExpiresAt)
			assert.True(t, expiry.Equal(*got.ExpiresAt), "%s", got.ExpiresAt)
		})
	}
}
