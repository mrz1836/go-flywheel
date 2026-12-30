package core

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove that every path that ends a job, takes it out of
// running or brings a finished one back reports the move to afterTransitions,
// once per transaction. Whatever follows from a job's end is done there alone, so
// a path that stopped calling it would end jobs that nothing follows. The
// PostgreSQL mirror is transitions_pg_test.go.

func TestEveryEndReportsItsTransition(t *testing.T) {
	t.Parallel()
	transitionPathSuite(t, sqliteOpener)
}

func TestOtherControlsReportNoTransition(t *testing.T) {
	t.Parallel()
	noTransitionSuite(t, sqliteOpener)
}

// TestAfterTransitionsCostsAParentlessJobNothing pins what the step adds to the
// finalize of a job without a parent, the common one: no allocation, and no
// statement, which would panic on the nil executor. It counts allocations, so it
// can't run in parallel.
func TestAfterTransitionsCostsAParentlessJobNothing(t *testing.T) {
	ctx := context.Background()
	for _, to := range []JobState{StateSucceeded, StateDiscarded, StateRetryable} {
		var err error
		allocs := testing.AllocsPerRun(100, func() {
			err = afterTransitions(ctx, nil, []transition{{JobID: "job", From: StateRunning, To: to}})
		})
		require.NoError(t, err)
		assert.Zero(t, allocs, "a job that ends %s", to)
	}
}

// withTransitionHook returns a copy of ctx carrying hook, which afterTransitions
// calls with the moves it was handed (transitionHookFrom).
func withTransitionHook(ctx context.Context, hook func(moved []transition)) context.Context {
	return context.WithValue(ctx, transitionHookKey{}, hook)
}

// jobMove is what these tests compare of a transition: its parent only when the
// move ended the job, the one case the parent matters in.
type jobMove struct {
	JobID, ParentJobID string
	From, To           JobState
}

// moveLog records the moves handed to afterTransitions, one slice a call. A
// runner's attempt may report from a goroutine of its own.
type moveLog struct {
	mu    sync.Mutex
	calls [][]jobMove
}

// record is a transition hook.
func (l *moveLog) record(moved []transition) {
	l.mu.Lock()
	defer l.mu.Unlock()
	call := make([]jobMove, len(moved))
	for i, m := range moved {
		call[i] = jobMove{JobID: m.JobID, From: m.From, To: m.To}
		if m.ended() && m.ParentJobID != nil {
			call[i].ParentJobID = *m.ParentJobID
		}
	}
	l.calls = append(l.calls, call)
}

// moveEnv is a database with one finished parent, whose children the paths move.
type moveEnv struct {
	db     *testDB
	d      Driver
	parent string
	// onEnd is what follows each child.
	onEnd []Continuation
}

// newMoveEnv seeds the parent on db.
func newMoveEnv(t *testing.T, db *testDB) *moveEnv {
	t.Helper()
	parent := insertJob(t, db, jobRow{Kind: "move.parent", State: string(StateSucceeded)})
	return &moveEnv{db: db, d: driverForTest(t, db), parent: parent.ID}
}

// child seeds one of the parent's children, in state, and returns its id.
func (e *moveEnv) child(t *testing.T, state JobState) string {
	t.Helper()
	row := jobRow{Kind: "move.child", State: string(state), ParentJobID: &e.parent, Attempt: 1, OnEnd: e.stored(t)}
	now := time.Now()
	if isTerminalStateString(row.State) {
		row.FinalizedAt = &now
	}
	if state == StateRunning {
		token, until := ids.NewID(), now.Add(time.Hour)
		row.LeaseToken, row.LeasedUntil = &token, &until
	}
	return insertJob(t, e.db, row).ID
}

// stored is e.onEnd as a row holds it.
func (e *moveEnv) stored(t *testing.T) jsonText {
	t.Helper()
	list, err := storeOnEnd("move.child", e.onEnd)
	require.NoError(t, err)
	return list
}

// claim enqueues a child of the parent with maxAttempts, claims it, and writes
// its run stub.
func (e *moveEnv) claim(t *testing.T, maxAttempts int) (RawJob, string) {
	t.Helper()
	insertJob(t, e.db, jobRow{
		Kind: "move.child", ParentJobID: &e.parent, MaxAttempts: maxAttempts, ScheduledAt: time.Now().Add(-time.Minute),
		OnEnd: e.stored(t),
	})
	return crashAttempt(t, context.Background(), e.d, defaultQueue)
}

// move is what a path that moved the child id from one state to another reports.
func (e *moveEnv) move(id string, from, to JobState) jobMove {
	m := jobMove{JobID: id, From: from, To: to}
	if isTerminalStateString(string(to)) {
		m.ParentJobID = e.parent
	}
	return m
}

// transitionPath is one path that ends a job or gives its slot back.
type transitionPath struct {
	name string
	// act takes the path on ctx, which carries the hook, and returns the moves it
	// must report, and in how many calls.
	act func(t *testing.T, ctx context.Context, e *moveEnv) (calls int, want []jobMove)
	// reason is why the path ends its jobs, or "" when it doesn't.
	reason EndReason
}

// reasonOf is why a job ended that a path moved to to, unless it crashed.
func reasonOf(to JobState) EndReason {
	return map[JobState]EndReason{
		StateSucceeded: ReasonSucceeded, StateDiscarded: ReasonFailed, StateCancelled: ReasonCancelled, StateExpired: ReasonExpired,
	}[to]
}

// finalizePath is the path of an attempt that returned result and workErr, which
// moves its job from running to to.
func finalizePath(name string, maxAttempts int, result Result, workErr error, to JobState) transitionPath {
	return transitionPath{name: name, reason: reasonOf(to), act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		raw, runID := e.claim(t, maxAttempts)
		out, err := e.d.Finalize(ctx, raw, runID, result, workErr, time.Now())
		require.NoError(t, err)
		require.Equal(t, to, out.State)
		return 1, []jobMove{e.move(raw.ID, StateRunning, to)}
	}}
}

// interruptedPath is the path of an attempt that a shutdown stopped, on a job of which limit
// interruptions are free (DriverOpts.MaxInterruptions) and which has one attempt.
func interruptedPath(name string, limit int, to JobState) transitionPath {
	reason := reasonOf(to)
	if reason != "" {
		reason = ReasonInterrupted
	}
	return transitionPath{name: name, reason: reason, act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		e.d = driverWith(t, e.db, DriverOpts{MaxInterruptions: limit})
		return finalizePath(name, 1, Result{}, &interruptedError{cause: errRetry}, to).act(t, ctx, e)
	}}
}

// unknownKindPath is the path of a claimed job no worker is registered for, age
// old, which moves it to to.
func unknownKindPath(name string, age time.Duration, to JobState) transitionPath {
	return transitionPath{name: name, reason: reasonOf(to), act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		at := time.Now().Add(-age)
		id := insertJob(t, e.db, jobRow{
			Kind: orphanKind, ParentJobID: &e.parent, CreatedAt: at, ScheduledAt: at, OnEnd: e.stored(t),
		}).ID
		_, ran, err := StepRunner(ctx, hotPathRunner(t, e.db, e.d))
		require.NoError(t, err)
		require.True(t, ran)
		return 1, []jobMove{e.move(id, StateRunning, to)}
	}}
}

// workerPath is the path of a runner's attempt whose worker is fn, on a job that
// is the parent's child, which moves it to to.
func workerPath(name string, fn ledgerWork, to JobState) transitionPath {
	return transitionPath{name: name, reason: reasonOf(to), act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		same := func(*testing.T) *testDB { return e.db }
		led := newLedgerEnv(t, same, fn, InsertOpts{Parent: &e.parent, OnEnd: e.onEnd})
		_, ran, err := StepRunner(ctx, led.runner)
		require.NoError(t, err)
		require.True(t, ran)
		return 1, []jobMove{e.move(led.jobID, StateRunning, to)}
	}}
}

// sweepPath is the path of a claim whose process died, on a job of maxAttempts,
// which the sweep moves to to.
func sweepPath(name string, maxAttempts int, to JobState) transitionPath {
	reason := reasonOf(to)
	if reason != "" {
		reason = ReasonCrashed
	}
	return transitionPath{name: name, reason: reason, act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		raw, _ := e.claim(t, maxAttempts)
		n, err := e.d.Sweep(ctx, time.Now().Add(2*crashLease))
		require.NoError(t, err)
		require.Equal(t, 1, n)
		return 1, []jobMove{e.move(raw.ID, StateRunning, to)}
	}}
}

// jobControlPath is the path of a control of one job, found in from, which moves
// it to to.
func jobControlPath(
	name string, from, to JobState, control func(ctx context.Context, db Executor, id string) error,
) transitionPath {
	return transitionPath{name: name, reason: reasonOf(to), act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		id := e.child(t, from)
		require.NoError(t, control(ctx, e.db, id))
		return 1, []jobMove{e.move(id, from, to)}
	}}
}

// batchControlPath is the path of a control of many jobs, run in batches of two
// over three children found in from, which moves them to to.
func batchControlPath(
	name string, from, to JobState, control func(ctx context.Context, e *moveEnv) (batches int, err error),
) transitionPath {
	return transitionPath{name: name, reason: reasonOf(to), act: func(t *testing.T, ctx context.Context, e *moveEnv) (int, []jobMove) {
		want := make([]jobMove, 3)
		for i := range want {
			want[i] = e.move(e.child(t, from), from, to)
		}
		batches, err := control(ctx, e)
		require.NoError(t, err)
		require.Equal(t, 2, batches)
		return batches, want
	}}
}

// transitionPaths is every path that ends a job, takes it out of running, or
// brings a finished one back. A new one is added here with the code that makes it.
func transitionPaths() []transitionPath {
	snooze := time.Minute
	retry := func(opts RetryOpts) func(ctx context.Context, db Executor, id string) error {
		return func(ctx context.Context, db Executor, id string) error {
			return RetryJobWithOptions(ctx, db, id, opts)
		}
	}
	bulk := func(spec BulkSpec) func(ctx context.Context, e *moveEnv) (int, error) {
		spec.BatchSize = 2
		return func(ctx context.Context, e *moveEnv) (int, error) {
			spec.Query.ParentJobID = e.parent
			res, err := BulkJobs(ctx, e.db, spec)
			return res.Batches, err
		}
	}
	return []transitionPath{
		finalizePath("a finalize of a success", 5, Result{}, nil, StateSucceeded),
		finalizePath("a finalize of a cancel", 5, Result{Cancel: true}, nil, StateCancelled),
		finalizePath("a finalize of a last failure", 5, Result{}, permanentErr(), StateDiscarded),
		finalizePath("a finalize that retries", 5, Result{}, errRetry, StateRetryable),
		finalizePath("a finalize that snoozes", 5, Result{Snooze: &snooze}, nil, StateScheduled),
		interruptedPath("an interruption that hands the job back", 0, StateAvailable),
		interruptedPath("an interruption that spends the last attempt", -1, StateDiscarded),
		workerPath("a result the finalize refuses",
			func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
				return Result{FollowUps: make([]FollowUp, defaultFollowUpLimit+1)}, nil
			}, StateDiscarded),
		unknownKindPath("an unknown kind that is deferred", 0, StateScheduled),
		unknownKindPath("an unknown kind that is discarded", time.Hour, StateDiscarded),
		workerPath("CompleteTx", func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{}, e.postAndComplete(ctx, job, Result{})
		}, StateSucceeded),
		sweepPath("a sweep that returns the job", 5, StateAvailable),
		sweepPath("a sweep that discards the job", 1, StateDiscarded),
		jobControlPath("CancelJob on a waiting job", StateScheduled, StateCancelled, CancelJob),
		jobControlPath("CancelJob on a running job", StateRunning, StateCancelled, CancelJob),
		batchControlPath("CancelByParent", StateAvailable, StateCancelled,
			func(ctx context.Context, e *moveEnv) (int, error) {
				res, err := CancelByParent(ctx, e.db, e.parent, ScopeOpts{BatchSize: 2})
				return res.Batches, err
			}),
		batchControlPath("an expiry pass", StatePaused, StateExpired,
			func(ctx context.Context, e *moveEnv) (int, error) {
				if _, err := withSQLiteTimes(e.db).Exec(ctx, `UPDATE jobs SET expires_at = $1 WHERE kind = 'move.child'`,
					time.Now().Add(-time.Minute)); err != nil {
					return 0, err
				}
				n, err := ExpireJobsWithOptions(ctx, e.db, ExpireOpts{BatchSize: 2})
				return (n + 1) / 2, err
			}),
		batchControlPath("a bulk cancel", StateRetryable, StateCancelled, bulk(BulkSpec{Action: BulkCancel})),
		jobControlPath("a retry of a waiting job", StateRetryable, StateAvailable, RetryJob),
		jobControlPath("a retry of a running job", StateRunning, StateAvailable, retry(RetryOpts{AllowRunning: true})),
		jobControlPath("a forced retry", StateSucceeded, StateAvailable, retry(RetryOpts{Force: true})),
		batchControlPath("a forced bulk retry", StateDiscarded, StateAvailable,
			bulk(BulkSpec{Action: BulkRetry, Retry: RetryOpts{Force: true}})),
		batchControlPath("ReplayByParent", StateDiscarded, StateAvailable,
			func(ctx context.Context, e *moveEnv) (int, error) {
				res, err := ReplayByParent(ctx, e.db, e.parent, ReplayOpts{BatchSize: 2})
				return res.Batches, err
			}),
		batchControlPath("Replay", StateDiscarded, StateAvailable,
			func(ctx context.Context, e *moveEnv) (int, error) {
				res, err := Replay(ctx, e.db, ReplayOpts{Kinds: []string{"move.child"}, BatchSize: 2})
				return res.Batches, err
			}),
	}
}

// transitionPathSuite takes every path on a database of its own from open, and
// checks the moves it reports.
func transitionPathSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, path := range transitionPaths() {
		t.Run(path.name, func(t *testing.T) {
			t.Parallel()
			e := newMoveEnv(t, open(t))
			log := &moveLog{}
			calls, want := path.act(t, withTransitionHook(context.Background(), log.record), e)

			var got []jobMove
			for _, call := range log.calls {
				got = append(got, call...)
			}
			assert.Len(t, log.calls, calls, "one call a transaction")
			assert.ElementsMatch(t, want, got)
			for _, m := range want {
				assert.Equal(t, string(m.To), jobState(t, e.db, m.JobID), "the reported state is the stored one")
			}
		})
	}
}

// noTransitionSuite runs what neither ends a job, takes one out of running nor
// brings a finished one back, on a database open builds, and checks that none of
// it reports a move: a finalize whose claim was lost, and the controls that only
// hold, move, prioritize or remove a job.
func noTransitionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("a superseded finalize", func(t *testing.T) {
		t.Parallel()
		e := newMoveEnv(t, open(t))
		raw, runID := e.claim(t, 5)
		require.NoError(t, CancelJob(context.Background(), e.db, raw.ID))
		log := &moveLog{}
		out, err := e.d.Finalize(withTransitionHook(context.Background(), log.record), raw, runID, Result{}, nil, time.Now())
		require.NoError(t, err)
		require.True(t, out.Superseded)
		assert.Empty(t, log.calls, "the cancel that took the claim reported the end")
	})

	t.Run("the controls that end nothing", func(t *testing.T) {
		t.Parallel()
		e := newMoveEnv(t, open(t))
		log := &moveLog{}
		ctx := withTransitionHook(context.Background(), log.record)
		waiting, finished := e.child(t, StateAvailable), e.child(t, StateSucceeded)

		require.NoError(t, PauseJob(ctx, e.db, waiting))
		require.NoError(t, ResumeJob(ctx, e.db, waiting))
		require.NoError(t, RescheduleJob(ctx, e.db, waiting, time.Now()))
		require.NoError(t, SetJobPriority(ctx, e.db, waiting, 7))
		require.NoError(t, DeleteJob(ctx, e.db, finished))
		require.NoError(t, RestoreJob(ctx, e.db, finished))
		_, err := PauseByParent(ctx, e.db, e.parent, ScopeOpts{})
		require.NoError(t, err)
		_, err = ResumeByParent(ctx, e.db, e.parent, ScopeOpts{})
		require.NoError(t, err)
		for _, spec := range []BulkSpec{
			{Action: BulkPause}, {Action: BulkResume}, {Action: BulkReschedule, RescheduleAt: time.Now()}, {Action: BulkDelete},
		} {
			spec.Query.ParentJobID = e.parent
			res, err := BulkJobs(ctx, e.db, spec)
			require.NoError(t, err)
			require.EqualValues(t, 1, res.Changed, "bulk %s", spec.Action)
		}
		require.NoError(t, PurgeJob(ctx, e.db, finished))
		assert.Empty(t, log.calls)
	})
}
