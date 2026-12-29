package core

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what follows a group that ends more than once: because
// its parent is retried, or because its children are. The PostgreSQL mirror is
// groups_again_pg_test.go.

// groupEnv is a database with one parent on queue "parent", whose children run on
// queue "children", and whose continuations wait on queue "after".
type groupEnv struct {
	db     *testDB
	d      Driver
	parent string
}

// newGroupEnv enqueues the parent on a database open builds.
func newGroupEnv(t *testing.T, open dbOpener) *groupEnv {
	t.Helper()
	db := open(t)
	parent, err := Enqueue(t.Context(), NewClient(db), "report", []byte(`{"n":1}`), InsertOpts{Queue: "parent"})
	require.NoError(t, err)
	return &groupEnv{db: db, d: driverForTest(t, db), parent: parent}
}

// followedBy is a list with one continuation on queue "after" for each kind, by its
// condition.
func followedBy(kinds map[EndCondition]string) []Continuation {
	var list []Continuation
	for _, on := range []EndCondition{EndSuccess, EndFailure, EndAny} {
		if kind, ok := kinds[on]; ok {
			list = append(list, Continuation{On: on, Kind: kind, Queue: "after"})
		}
	}
	return list
}

// children is a result with n children, which list follows.
func children(n int, list []Continuation) Result {
	res := Result{OnChildrenEnd: list}
	for range n {
		res.FollowUps = append(res.FollowUps, FollowUp{Kind: "page", Queue: "children", Parent: true})
	}
	return res
}

// runParent claims the parent and finalizes it with result and workErr.
func (e *groupEnv) runParent(t *testing.T, result Result, workErr error) {
	t.Helper()
	raw := claimOneFrom(t, e.d, t.Context(), "parent")
	require.Equal(t, e.parent, raw.ID)
	finalizeJob(t, e.d, t.Context(), raw, result, workErr)
}

// runChild claims a child and finalizes it with workErr.
func (e *groupEnv) runChild(t *testing.T, workErr error) {
	t.Helper()
	raw := claimOneFrom(t, e.d, t.Context(), "children")
	finalizeJob(t, e.d, t.Context(), raw, Result{}, workErr)
}

// addChild inserts a child of the parent on queue "children", as a host may at any time.
func (e *groupEnv) addChild(t *testing.T) string {
	t.Helper()
	id, err := Enqueue(t.Context(), NewClient(e.db), "page", nil, InsertOpts{Queue: "children", Parent: &e.parent})
	require.NoError(t, err)
	return id
}

// interruptedText is the error a run records when a shutdown stopped its worker.
const interruptedText = "jobs: attempt interrupted by a shutdown: signal: killed"

// interruptForGood finalizes the parent's attempt raw, its last, as one that a shutdown
// interrupted, on a driver that hands no job back for free.
func (e *groupEnv) interruptForGood(t *testing.T, raw RawJob, runID string) {
	t.Helper()
	d := driverWith(t, e.db, DriverOpts{MaxInterruptions: -1})
	out, err := d.Finalize(t.Context(), raw, runID, Result{}, &interruptedError{cause: errors.New("signal: killed")}, time.Now())
	require.NoError(t, err)
	require.Equal(t, StateDiscarded, out.State)
}

// retry retries the parent by force.
func (e *groupEnv) retry(t *testing.T) {
	t.Helper()
	require.NoError(t, RetryJobWithOptions(t.Context(), e.db, e.parent, RetryOpts{Force: true, ResetAttempts: true}))
}

// followers returns the kinds of the jobs that follow the parent, in the order they were
// enqueued.
func (e *groupEnv) followers(t *testing.T) []string {
	t.Helper()
	kinds := []string{}
	for _, row := range followersOf(t, e.db, e.parent) {
		kinds = append(kinds, row.Kind)
	}
	return kinds
}

func TestRetriedParentFiresOnce(t *testing.T) {
	t.Parallel()
	retriedParentSuite(t, sqliteOpener)
}

// retriedParentSuite retries a finished parent whose children something follows, and
// checks that each end of the group is followed once.
func retriedParentSuite(t *testing.T, open dbOpener) {
	t.Helper()
	first := followedBy(map[EndCondition]string{EndAny: "first"})
	second := followedBy(map[EndCondition]string{EndAny: "second"})

	t.Run("with no live child", func(t *testing.T) {
		t.Parallel()
		e := newGroupEnv(t, open)
		e.runParent(t, children(1, first), nil)
		e.runChild(t, nil)
		require.Equal(t, []string{"first"}, e.followers(t))

		e.retry(t)
		assert.Empty(t, loadJob(t, e.db, e.parent).OnChildrenEnd, "the group has been judged, and its list is done with")
		e.runParent(t, Result{}, nil)
		assert.Equal(t, []string{"first"}, e.followers(t), "a run that asks for nothing is followed by nothing")

		e.retry(t)
		e.runParent(t, children(1, second), nil)
		assert.Equal(t, []string{"first"}, e.followers(t))
		e.runChild(t, nil)
		assert.Equal(t, []string{"first", "second"}, e.followers(t))
	})

	t.Run("with one, and a run that asks for nothing", func(t *testing.T) {
		t.Parallel()
		e := newGroupEnv(t, open)
		e.runParent(t, children(2, first), nil)
		e.runChild(t, nil)
		e.retry(t)
		assert.NotEmpty(t, loadJob(t, e.db, e.parent).OnChildrenEnd, "the group is still open")
		e.runParent(t, Result{}, nil)
		assert.Empty(t, e.followers(t))
		e.runChild(t, nil)
		assert.Equal(t, []string{"first"}, e.followers(t))
	})

	t.Run("with one, and a run that asks for something else", func(t *testing.T) {
		t.Parallel()
		e := newGroupEnv(t, open)
		e.runParent(t, children(1, first), nil)
		e.retry(t)
		e.runParent(t, children(1, second), nil)
		e.runChild(t, nil)
		assert.Empty(t, e.followers(t), "the children of both runs are one group")
		e.runChild(t, nil)
		assert.Equal(t, []string{"second"}, e.followers(t), "and the last list counts")
	})

	t.Run("with a child added while it runs", func(t *testing.T) {
		t.Parallel()
		e := newGroupEnv(t, open)
		e.runParent(t, children(1, first), nil)
		e.retry(t)
		raw := claimOneFrom(t, e.d, t.Context(), "parent")
		e.addChild(t)
		e.runChild(t, nil)
		e.runChild(t, nil)
		assert.Empty(t, e.followers(t), "no child is left, but the parent is in the group too")
		finalizeJob(t, e.d, t.Context(), raw, Result{}, nil)
		assert.Equal(t, []string{"first"}, e.followers(t))
	})

	t.Run("with a run that then fails", func(t *testing.T) {
		t.Parallel()
		e := newGroupEnv(t, open)
		e.runParent(t, children(1, followedBy(map[EndCondition]string{EndSuccess: "good", EndFailure: "bad"})), nil)
		e.retry(t)
		raw := claimOneFrom(t, e.d, t.Context(), "parent")
		e.runChild(t, nil)
		assert.Empty(t, e.followers(t))
		finalizeJob(t, e.d, t.Context(), raw, Result{}, permanentErr())
		followers := followersOf(t, e.db, e.parent)
		require.Len(t, followers, 1)
		assert.Equal(t, "good", followers[0].Kind, "only the children decide whether it succeeded")
		ended := mustEnded(t, followers[0])
		assert.Equal(t, StateDiscarded, ended.State, "what it follows is the parent as it is")
		assert.Equal(t, ReasonFailed, ended.Reason)
		assert.Equal(t, ErrorPermanent, ended.ErrorClass)
		assert.Equal(t, "permanent boom", ended.Error)
		assert.Equal(t, runsOf(t, e.db, e.parent)[1].ID, ended.RunID)
		assert.False(t, ended.AttemptMayRun)
	})

	for name, childFirst := range map[string]bool{
		"with a run that dies, found after the child has ended":  true,
		"with a run that dies, found while the child is waiting": false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(1, first), nil)
			e.retry(t)
			mustExec(t, e.db, `UPDATE jobs SET max_attempts = 1 WHERE id = $1`, e.parent)
			_, runID := crashAttempt(t, t.Context(), e.d, "parent")
			ends := []func(){
				func() { e.runChild(t, nil) },
				func() { sweepPastTheLease(t, crashScheduler(t, e.db, e.d)) },
			}
			if !childFirst {
				slices.Reverse(ends)
			}
			ends[0]()
			assert.Empty(t, e.followers(t), "one of the two has not ended")
			ends[1]()
			require.Equal(t, []string{"first"}, e.followers(t))
			ended := mustEnded(t, followersOf(t, e.db, e.parent)[0])
			assert.Equal(t, StateDiscarded, ended.State)
			assert.Equal(t, ReasonCrashed, ended.Reason)
			assert.Equal(t, runID, ended.RunID)
			assert.True(t, ended.AttemptMayRun, "nobody saw the parent's worker return")
		})
	}

	for name, childFirst := range map[string]bool{
		"with a run that died before its worker started, found after the child has ended":  true,
		"with a run that died before its worker started, found while the child is waiting": false,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(1, first), nil)
			e.retry(t)
			mustExec(t, e.db, `UPDATE jobs SET max_attempts = 1, on_end = $1 WHERE id = $2`,
				`{"own":[{"on":"any","kind":"alone","queue":"after"}]}`, e.parent)
			claimOneFrom(t, e.d, t.Context(), "parent") // and nothing more: there is no run
			ends := []func(){
				func() { e.runChild(t, nil) },
				func() { sweepPastTheLease(t, crashScheduler(t, e.db, e.d)) },
			}
			if !childFirst {
				slices.Reverse(ends)
			}
			ends[0]()
			ends[1]()
			require.ElementsMatch(t, []string{"alone", "first"}, e.followers(t))
			for _, row := range followersOf(t, e.db, e.parent) {
				ended := mustEnded(t, row)
				assert.Equal(t, StateDiscarded, ended.State, row.Kind)
				assert.Equal(t, ReasonCrashed, ended.Reason, "%s: one end has one reason", row.Kind)
				assert.True(t, ended.AttemptMayRun, "%s: nobody saw the parent's process end", row.Kind)
				assert.Empty(t, ended.RunID, row.Kind)
				assert.Empty(t, ended.Error, row.Kind)
			}
		})
	}

	for name, late := range map[string]error{
		"with a run that is swept, and whose worker succeeds after that":       nil,
		"with a run that is swept, and whose worker fails after that":          permanentErr(),
		"with a run that is swept, and whose worker is interrupted after that": &interruptedError{cause: errRetry},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(1, first), nil)
			e.retry(t)
			mustExec(t, e.db, `UPDATE jobs SET max_attempts = 1 WHERE id = $1`, e.parent)
			raw, runID := crashAttempt(t, t.Context(), e.d, "parent")
			sweepPastTheLease(t, crashScheduler(t, e.db, e.d))
			out, err := e.d.Finalize(t.Context(), raw, runID, Result{}, late, time.Now())
			require.NoError(t, err)
			require.True(t, out.Superseded)
			require.Equal(t, StateDiscarded, out.State)
			e.runChild(t, nil)
			require.Equal(t, []string{"first"}, e.followers(t))
			ended := mustEnded(t, followersOf(t, e.db, e.parent)[0])
			assert.Equal(t, StateDiscarded, ended.State)
			assert.Equal(t, ReasonCrashed, ended.Reason, "the sweep ended it, whatever its worker returned later")
			assert.Equal(t, runID, ended.RunID)
			assert.Empty(t, ended.Error, "a crash records no error")
			assert.Empty(t, ended.ErrorClass)
			assert.False(t, ended.AttemptMayRun, "the parent's worker has returned")
		})
	}

	for name, childFirst := range map[string]bool{
		"with a run whose interruption spends the last attempt, before the child has ended": false,
		"with a run whose interruption spends the last attempt, after the child has ended":  true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(1, first), nil)
			e.retry(t)
			mustExec(t, e.db, `UPDATE jobs SET max_attempts = 1 WHERE id = $1`, e.parent)
			raw, runID := crashAttempt(t, t.Context(), e.d, "parent")
			ends := []func(){func() { e.interruptForGood(t, raw, runID) }, func() { e.runChild(t, nil) }}
			if childFirst {
				slices.Reverse(ends)
			}
			ends[0]()
			assert.Empty(t, e.followers(t), "one of the two has not ended")
			ends[1]()
			require.Equal(t, []string{"first"}, e.followers(t))
			ended := mustEnded(t, followersOf(t, e.db, e.parent)[0])
			assert.Equal(t, StateDiscarded, ended.State)
			assert.Equal(t, ReasonInterrupted, ended.Reason)
			assert.Equal(t, runID, ended.RunID)
			assert.Equal(t, interruptedText, ended.Error)
			assert.Empty(t, ended.ErrorClass)
			assert.False(t, ended.AttemptMayRun, "the parent's worker has returned")
		})
	}

	t.Run("with one, and cancelled before it runs", func(t *testing.T) {
		t.Parallel()
		e := newGroupEnv(t, open)
		e.runParent(t, children(1, first), nil)
		e.retry(t)
		e.runChild(t, nil)
		assert.Empty(t, e.followers(t))
		require.NoError(t, CancelJob(t.Context(), e.db, e.parent))
		require.Equal(t, []string{"first"}, e.followers(t))
		assert.Equal(t, ReasonCancelled, mustEnded(t, followersOf(t, e.db, e.parent)[0]).Reason)
	})
}

func TestAChildHandedBackKeepsItsGroupOpen(t *testing.T) {
	t.Parallel()
	childHandedBackSuite(t, sqliteOpener)
}

// childHandedBackSuite interrupts a group's last child: the group waits for the attempt that
// ends it, and ends once.
func childHandedBackSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	e.runParent(t, children(2, followedBy(map[EndCondition]string{EndSuccess: "good", EndFailure: "bad"})), nil)
	e.runChild(t, nil)
	raw := claimOneFrom(t, e.d, t.Context(), "children")
	out := finalizeJob(t, e.d, t.Context(), raw, Result{}, &interruptedError{cause: errRetry})
	require.Equal(t, StateAvailable, out.State)
	assert.Empty(t, e.followers(t), "a child is still to run")
	progress, err := Progress(t.Context(), e.db, e.parent)
	require.NoError(t, err)
	assert.EqualValues(t, 1, progress.Pending)

	e.runChild(t, nil)
	require.Equal(t, []string{"good"}, e.followers(t))
	list, err := childrenEndOf(loadJob(t, e.db, e.parent).OnChildrenEnd)
	require.NoError(t, err)
	assert.Equal(t, 1, list.Ends)
	assert.Equal(t, map[JobState]int{StateSucceeded: 2}, mustEnded(t, followersOf(t, e.db, e.parent)[0]).Children)
}

func TestRevivedParentsForgetOnlyTheGroupsThatEnded(t *testing.T) {
	t.Parallel()
	revivedParentsSuite(t, sqliteOpener)
}

// revivedParentsSuite puts two parents back to work in one batch, one with a live child
// and one without, by each control that does so.
func revivedParentsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, revive := range map[string]func(t *testing.T, db Executor) int64{
		"a forced bulk retry": func(t *testing.T, db Executor) int64 {
			res, err := BulkJobs(t.Context(), db, BulkSpec{
				Action: BulkRetry, Query: JobQuery{Kinds: []string{"report"}}, Retry: RetryOpts{Force: true},
			})
			require.NoError(t, err)
			return res.Changed
		},
		"a replay": func(t *testing.T, db Executor) int64 {
			res, err := Replay(t.Context(), db, ReplayOpts{
				Kinds: []string{"report"}, States: []JobState{StateSucceeded}, RetryOpts: RetryOpts{Force: true},
			})
			require.NoError(t, err)
			return res.Changed
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			seed := func(child JobState) string {
				now := time.Now()
				parent := insertJob(t, db, jobRow{
					Kind: "report", State: string(StateSucceeded), FinalizedAt: &now,
					OnChildrenEnd: jsonText(`{"next":[{"on":"any","kind":"after"}],"ends":1}`),
				})
				insertJob(t, db, jobRow{Kind: "page", State: string(child), ParentJobID: &parent.ID})
				return parent.ID
			}
			ended, open := seed(StateSucceeded), seed(StatePaused)
			require.EqualValues(t, 2, revive(t, db))
			assert.Empty(t, loadJob(t, db, ended).OnChildrenEnd)
			assert.NotEmpty(t, loadJob(t, db, open).OnChildrenEnd)
		})
	}
}

func TestRetriedParentStillCountsItsOldFailure(t *testing.T) {
	t.Parallel()
	oldFailureSuite(t, sqliteOpener)
}

// oldFailureSuite proves that a retry of the parent adds children to its group, in which
// a child that failed before still counts.
func oldFailureSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	list := followedBy(map[EndCondition]string{EndSuccess: "publish", EndFailure: "alert"})
	e.runParent(t, children(1, list), nil)
	e.runChild(t, permanentErr())
	e.retry(t)
	e.runParent(t, children(1, list), nil)
	e.runChild(t, nil)
	assert.Equal(t, []string{"alert", "alert"}, e.followers(t))
	assert.Equal(t, map[JobState]int{StateSucceeded: 1, StateDiscarded: 1}, mustEnded(t, followersOf(t, e.db, e.parent)[1]).Children)
}

func TestGroupFailureThenReplayRunsSuccess(t *testing.T) {
	t.Parallel()
	replayedGroupSuite(t, sqliteOpener)
}

// replayedGroupSuite replays the child that failed, and so ends the group as a success.
func replayedGroupSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	e.runParent(t, children(2, followedBy(map[EndCondition]string{EndSuccess: "publish", EndFailure: "alert"})), nil)
	e.runChild(t, nil)
	e.runChild(t, permanentErr())
	require.Equal(t, []string{"alert"}, e.followers(t))

	res, err := ReplayByParent(t.Context(), e.db, e.parent, ReplayOpts{RetryOpts: RetryOpts{ResetAttempts: true}})
	require.NoError(t, err)
	require.EqualValues(t, 1, res.Changed)
	e.runChild(t, nil)
	assert.Equal(t, []string{"alert", "publish"}, e.followers(t))
}

func TestStillEndedForAGroup(t *testing.T) {
	t.Parallel()
	stillEndedGroupSuite(t, sqliteOpener)
}

// stillEndedGroupSuite fails a child, and so its group, and asks whether the undo still
// follows the end it was enqueued for while the child is replayed: to a success, and
// then to another failure.
func stillEndedGroupSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	ctx := t.Context()
	still := func(i int) bool {
		t.Helper()
		ok, err := mustEnded(t, followersOf(t, e.db, e.parent)[i]).StillEnded(ctx, e.db)
		require.NoError(t, err)
		return ok
	}
	replay := func(state JobState) {
		t.Helper()
		res, err := ReplayByParent(ctx, e.db, e.parent, ReplayOpts{
			States: []JobState{state}, RetryOpts: RetryOpts{Force: true, ResetAttempts: true},
		})
		require.NoError(t, err)
		require.EqualValues(t, 1, res.Changed)
	}
	e.runParent(t, children(1, followedBy(map[EndCondition]string{EndFailure: "undo"})), nil)
	e.runChild(t, permanentErr())
	require.Equal(t, []string{"undo"}, e.followers(t))
	assert.True(t, still(0))

	replay(StateDiscarded)
	assert.False(t, still(0), "the child is live again")
	e.runChild(t, nil)
	assert.False(t, still(0), "the group has succeeded since, though the parent's own row says nothing of it")

	replay(StateSucceeded)
	e.runChild(t, permanentErr())
	require.Equal(t, []string{"undo", "undo"}, e.followers(t))
	assert.False(t, still(0), "the group ended again")
	assert.True(t, still(1), "and this one follows that end")

	added := e.addChild(t)
	assert.False(t, still(1), "a child added since opens the group again")
	require.NoError(t, CancelJob(ctx, e.db, added))
	e.retry(t)
	assert.False(t, still(1), "so does a retry of the parent")
}

func TestSkippedCountsOnlyJobsOutsideTheGroup(t *testing.T) {
	t.Parallel()
	skippedSuite(t, sqliteOpener)
}

// skippedSuite has a retried parent return children whose keys are taken, by jobs in its
// group and by jobs outside it.
func skippedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	ctx := t.Context()
	keyed := func(key string, parent bool) FollowUp {
		return FollowUp{Kind: "page", Queue: "children", UniqueKey: key, Parent: parent}
	}
	e.runParent(t, Result{FollowUps: []FollowUp{keyed("mine", true)}}, nil)
	e.runChild(t, nil)
	other, err := Enqueue(ctx, NewClient(e.db), "other", nil, InsertOpts{Queue: "elsewhere"})
	require.NoError(t, err)
	for key, parent := range map[string]*string{"nobody's": nil, "another's": &other, "loose": nil} {
		_, err := Enqueue(ctx, NewClient(e.db), "page", nil, InsertOpts{Queue: "elsewhere", UniqueKey: key, Parent: parent})
		require.NoError(t, err)
	}

	e.retry(t)
	e.runParent(t, Result{
		FollowUps: []FollowUp{
			keyed("mine", true),                               // a child of the first run
			keyed("nobody's", true), keyed("another's", true), // outside the group
			keyed("twice", true), keyed("twice", true), // the second collides with the first
			keyed("loose", false), // was never to be a child
		},
		OnChildrenEnd: followedBy(map[EndCondition]string{EndAny: "after"}),
	}, nil)
	e.runChild(t, nil)
	followers := followersOf(t, e.db, e.parent)
	require.Len(t, followers, 1)
	ended := mustEnded(t, followers[0])
	assert.Equal(t, 2, ended.Skipped)
	assert.Equal(t, map[JobState]int{StateSucceeded: 2}, ended.Children)

	t.Run("a group of none is a success", func(t *testing.T) {
		e := newGroupEnv(t, open)
		_, err := Enqueue(ctx, NewClient(e.db), "page", nil, InsertOpts{Queue: "elsewhere", UniqueKey: "taken"})
		require.NoError(t, err)
		e.runParent(t, Result{
			FollowUps:     []FollowUp{keyed("taken", true)},
			OnChildrenEnd: followedBy(map[EndCondition]string{EndSuccess: "good", EndFailure: "bad"}),
		}, nil)
		require.Equal(t, []string{"good"}, e.followers(t))
		ended := mustEnded(t, followersOf(t, e.db, e.parent)[0])
		assert.Equal(t, 1, ended.Skipped)
		assert.Equal(t, map[JobState]int{}, ended.Children, "a group, with no child")
		assert.Equal(t, ReasonSucceeded, ended.Reason)
		assert.Equal(t, runsOf(t, e.db, e.parent)[0].ID, ended.RunID)
	})
}

func TestGroupKnowsWhenAnAttemptMayRun(t *testing.T) {
	t.Parallel()
	groupAttemptSuite(t, sqliteOpener)
}

// groupAttemptSuite ends a group's last child in each way, and checks whether the
// continuation is told that a worker may not have returned.
func groupAttemptSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		end  func(t *testing.T, e *groupEnv)
		want bool
	}{
		"a failure": {func(t *testing.T, e *groupEnv) { e.runChild(t, permanentErr()) }, false},
		"a cancel of a waiting child": {func(t *testing.T, e *groupEnv) {
			_, err := CancelByParent(t.Context(), e.db, e.parent, ScopeOpts{})
			require.NoError(t, err)
		}, false},
		"a cancel of a running child": {func(t *testing.T, e *groupEnv) {
			raw, _ := crashAttempt(t, t.Context(), e.d, "children")
			require.NoError(t, CancelJob(t.Context(), e.db, raw.ID))
		}, true},
		"a cancel, then a failure": {func(t *testing.T, e *groupEnv) {
			e.addChild(t)
			raw, _ := crashAttempt(t, t.Context(), e.d, "children")
			require.NoError(t, CancelJob(t.Context(), e.db, raw.ID))
			e.runChild(t, permanentErr())
		}, true},
		"a crash": {func(t *testing.T, e *groupEnv) {
			mustExec(t, e.db, `UPDATE jobs SET max_attempts = 1 WHERE parent_job_id = $1`, e.parent)
			crashAttempt(t, t.Context(), e.d, "children")
			sweepPastTheLease(t, crashScheduler(t, e.db, e.d))
		}, true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(1, followedBy(map[EndCondition]string{EndFailure: "undo"})), nil)
			tc.end(t, e)
			followers := followersOf(t, e.db, e.parent)
			require.Len(t, followers, 1)
			ended := mustEnded(t, followers[0])
			assert.Equal(t, tc.want, ended.AttemptMayRun)
			assert.Equal(t, StateSucceeded, ended.State)
			assert.Empty(t, ended.Error, "the parent did not fail")
		})
	}
}

func TestAJobIsFollowedBesideItsGroup(t *testing.T) {
	t.Parallel()
	bothEndsSuite(t, sqliteOpener)
}

// bothEndsSuite cancels a retried parent and its child in one batch, each followed on its
// own, so that the batch ends the group too.
func bothEndsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	res := children(1, followedBy(map[EndCondition]string{EndFailure: "group"}))
	res.FollowUps[0].OnEnd = followedBy(map[EndCondition]string{EndFailure: "child"})
	e.runParent(t, res, nil)
	list, err := storeOnEnd("report", followedBy(map[EndCondition]string{EndFailure: "parent"}))
	require.NoError(t, err)
	mustExec(t, e.db, `UPDATE jobs SET on_end = $1 WHERE id = $2`, string(list), e.parent)
	e.retry(t)
	bulk, err := BulkJobs(t.Context(), e.db, BulkSpec{Action: BulkCancel, Query: JobQuery{Kinds: []string{"report", "page"}}})
	require.NoError(t, err)
	require.EqualValues(t, 2, bulk.Changed)
	assert.ElementsMatch(t, []string{"parent", "group"}, e.followers(t))
	assert.EqualValues(t, 1, countJobsOfKind(t, e.db, "child"))
}
