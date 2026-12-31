package core

import (
	"go/ast"
	"go/parser"
	"go/token"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file hold every place that tells finished states apart to
// TerminalStates: a state added there, and forgotten in one of them, fails here. The
// packages that list the states themselves, config, cmd/flywheel and loadtest, each have a
// test of the same name. The PostgreSQL mirror is finished_states_pg_test.go.

func TestEveryFinishedStateIsHandled(t *testing.T) {
	t.Parallel()

	t.Run("each state is live or finished", func(t *testing.T) {
		t.Parallel()
		declared := declaredJobStates(t)
		assert.ElementsMatch(t, declared, slices.Concat(NonTerminalStates(), TerminalStates()),
			"NonTerminalStates and TerminalStates share out the states between them")
		for _, state := range declared {
			assert.True(t, state.Valid(), state)
			assert.Equal(t, slices.Contains(TerminalStates(), state), isTerminalStateString(string(state)), state)
		}
	})

	refusal := validateRetentionRules([]RetentionRule{{State: StateRunning, MaxAge: time.Hour}})
	require.Error(t, refusal)
	for _, state := range TerminalStates() {
		t.Run(string(state), func(t *testing.T) {
			t.Parallel()
			succeeded := state == StateSucceeded
			assert.Equal(t, !succeeded, slices.Contains(queueHealthStates(), string(state)),
				"a health sample counts every state but succeeded")
			require.NoError(t, validateRetentionRules([]RetentionRule{{State: state, MaxAge: time.Hour}}))
			assert.Contains(t, refusal.Error(), string(state), "the refusal of a live state names the ones a rule may have")

			// A parent that no attempt began needs no read, so none of this has a database.
			ended, err := endedGroup(t.Context(), nil, followedJob{State: string(state)}, transition{}, nil, "")
			require.NoError(t, err)
			assert.Equal(t, succeeded, ended.Reason == ReasonSucceeded, "a parent that ended %s has the reason %q", state, ended.Reason)
		})
	}
}

// declaredJobStates returns the value of every JobState constant types.go declares.
func declaredJobStates(t *testing.T) []JobState {
	t.Helper()
	file, err := parser.ParseFile(token.NewFileSet(), "types.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	var states []JobState
	for _, decl := range file.Decls {
		group, ok := decl.(*ast.GenDecl)
		if !ok || group.Tok != token.CONST {
			continue
		}
		for _, spec := range group.Specs {
			value, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if typ, ok := value.Type.(*ast.Ident); !ok || typ.Name != "JobState" {
				continue
			}
			for _, v := range value.Values {
				lit, ok := v.(*ast.BasicLit)
				require.True(t, ok, "a job state is written as a string")
				state, err := strconv.Unquote(lit.Value)
				require.NoError(t, err)
				states = append(states, JobState(state))
			}
		}
	}
	require.NotEmpty(t, states)
	return states
}

// TestAnExpiredJobIsNoFailure proves that a queue catching up raises no alarm for the jobs
// that expired: none is among the recent failures, though its last attempt failed, and a
// replay leaves them alone unless it names the state.
func TestAnExpiredJobIsNoFailure(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := t.Context()
	now := time.Now()
	job := insertJob(t, db, jobRow{Kind: "report", State: string(StateExpired), Attempt: 1, FinalizedAt: &now})
	insertRun(t, db, jobRunRow{
		JobID: job.ID, Attempt: 1, Kind: job.Kind, Queue: job.Queue, ExecutorID: "host", StartedAt: now, FinishedAt: &now,
		Outcome: string(OutcomeError), ErrorClass: new(string(ErrorTransient)), JobState: new(string(StateRetryable)),
	})

	failures, err := RecentFailures(ctx, db, RecentFailuresParams{})
	require.NoError(t, err)
	assert.Empty(t, failures)

	res, err := Replay(ctx, db, ReplayOpts{Kinds: []string{job.Kind}})
	require.NoError(t, err)
	assert.Zero(t, res.Changed)
	assert.EqualValues(t, 1, res.SkippedTerminal)
	res, err = Replay(ctx, db, ReplayOpts{Kinds: []string{job.Kind}, States: []JobState{StateExpired}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed)
	assert.Equal(t, string(StateAvailable), jobState(t, db, job.ID))
}

func TestAGroupKnowsHowEachChildEnded(t *testing.T) {
	t.Parallel()
	finishedChildSuite(t, sqliteOpener)
}

// finishedChildSuite ends one child of a group in each finished state while an attempt of
// it may still run, and then the other, which succeeds. Every state but succeeded is a
// failure of the group, and the attempt is one that may run.
func finishedChildSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, state := range TerminalStates() {
		t.Run(string(state), func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(2, followedBy(map[EndCondition]string{EndSuccess: "done", EndFailure: "undo"})), nil)
			raw, _ := crashAttempt(t, t.Context(), e.d, "children")
			mustExec(t, e.db, `UPDATE jobs SET state = $1, finalized_at = scheduled_at, leased_until = NULL, lease_token = NULL
				WHERE id = $2`, string(state), raw.ID)
			e.runChild(t, nil)

			want := "undo"
			counts := map[JobState]int{StateSucceeded: 1, state: 1}
			if state == StateSucceeded {
				want, counts = "done", map[JobState]int{StateSucceeded: 2}
			}
			require.Equal(t, []string{want}, e.followers(t))
			ended := mustEnded(t, followersOf(t, e.db, e.parent)[0])
			assert.Equal(t, counts, ended.Children)
			assert.Equal(t, state != StateSucceeded, ended.AttemptMayRun, "nobody saw the child's worker return")
		})
	}
}

func TestAnExpiredParentTellsItsGroupSo(t *testing.T) {
	t.Parallel()
	expiredParentSuite(t, sqliteOpener)
}

// expiredParentSuite retries a finished parent beside a child that is still live, and lets
// the parent expire before it starts again, or while it waits for its next attempt.
func expiredParentSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, fails := range map[string]bool{"before it starts again": false, "after an attempt that failed": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			e := newGroupEnv(t, open)
			e.runParent(t, children(1, followedBy(map[EndCondition]string{EndAny: "first"})), nil)
			e.retry(t)
			if fails {
				e.runParent(t, Result{}, errRetry)
			}
			mustExec(t, e.db, `UPDATE jobs SET state = 'expired', finalized_at = scheduled_at WHERE id = $1`, e.parent)
			e.runChild(t, nil)

			require.Equal(t, []string{"first"}, e.followers(t))
			ended := mustEnded(t, followersOf(t, e.db, e.parent)[0])
			assert.Equal(t, StateExpired, ended.State)
			assert.Equal(t, ReasonExpired, ended.Reason)
			parent := loadJob(t, e.db, e.parent)
			assert.True(t, ended.EndedAt.Equal(*parent.FinalizedAt))
			last := loadRuns(t, e.db, "job_id = $1 ORDER BY attempt DESC", e.parent)[0]
			assert.Equal(t, last.ID, ended.RunID, "the last attempt it did start")
			assert.Equal(t, last.Attempt, ended.Attempt)
			assert.False(t, ended.AttemptMayRun, "whose worker has returned")
			if fails {
				assert.Equal(t, ErrorTransient, ended.ErrorClass)
				assert.Equal(t, errRetry.Error(), ended.Error)
			} else {
				assert.Empty(t, ended.ErrorClass)
				assert.Empty(t, ended.Error)
			}
			still, err := ended.StillEnded(t.Context(), e.db)
			require.NoError(t, err)
			assert.True(t, still)
		})
	}
}
