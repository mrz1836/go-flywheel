package core

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what a Runner does when the finalize refuses what
// a worker returned: a fan-out over the limit, a barrier that could never fire,
// an output or a follow-up that cannot be stored. The same result is refused on
// every attempt, so the job is discarded with the reason rather than left leased
// for the sweep to run again. The PostgreSQL mirror is finalize_refusal_pg_test.go.

func TestRefusedResultDiscardsTheJob(t *testing.T) {
	t.Parallel()
	refusedResultSuite(t, walFileOpener)
}

// refusedResultSuite runs one attempt whose finalize cannot store what its worker
// returned, or fails for another reason, on a database open builds.
func refusedResultSuite(t *testing.T, open dbOpener) {
	t.Helper()
	unencodable := make(chan int)
	child := FollowUp{Kind: "child", Parent: true}
	tests := map[string]struct {
		result  Result
		workErr error
		is      error
		message string
		// lostOutput is set when the output itself is what was refused.
		lostOutput bool
	}{
		"more follow-ups than the limit": {
			result: Result{FollowUps: make([]FollowUp, defaultFollowUpLimit+1)}, is: ErrFollowUpLimit,
		},
		"a barrier over too many children": {
			result: Result{FollowUps: barrierFollowUps("child", defaultBarrierMaxChildren+1), Barrier: &Barrier{Kind: "finalize"}},
			is:     ErrBarrierTooWide,
		},
		"a barrier with no children": {
			result: Result{Barrier: &Barrier{Kind: "finalize"}}, is: ErrBarrierNoChildren,
		},
		"a barrier with no kind": {
			result: Result{FollowUps: []FollowUp{child}, Barrier: &Barrier{}}, is: ErrValidation, message: "barrier kind",
		},
		"barrier args JSON cannot encode": {
			result:  Result{FollowUps: []FollowUp{child}, Barrier: &Barrier{Kind: "finalize", Args: unencodable}},
			message: "marshal barrier args",
		},
		"follow-up args JSON cannot encode": {
			result: Result{FollowUps: []FollowUp{{Kind: "child", Args: unencodable}}}, message: "marshal child args",
		},
		"follow-up metadata over the limit": {
			result: Result{FollowUps: []FollowUp{{
				Kind: "child", Metadata: map[string]any{"k": strings.Repeat("x", MaxMetadataBytes)},
			}}},
			is: ErrValidation, message: "metadata",
		},
		"a follow-up tag that is empty": {
			result: Result{FollowUps: []FollowUp{{Kind: "child", Tags: []string{""}}}}, is: ErrValidation, message: "tags",
		},
		"an output JSON cannot encode": {
			result: Result{Output: unencodable}, message: "marshal output", lostOutput: true,
		},
		"an output JSON cannot encode, beside an error": {
			result: Result{Output: unencodable}, workErr: errors.New("upstream refused"),
			message: "upstream refused", lostOutput: true,
		},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			result := tc.result
			result.CostMicros = 7
			if !tc.lostOutput {
				result.Output = "kept"
			}
			e := newLedgerEnv(t, open, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
				return result, tc.workErr
			}, InsertOpts{})

			e.run(t)

			row := jobRowByID(t, e.db, e.jobID)
			assert.Equal(t, string(StateDiscarded), row.State, "no retry can store the same result")
			assert.Nil(t, row.LeaseToken)
			run := e.onlyRun(t)
			assert.Equal(t, string(OutcomeError), run.Outcome)
			assert.Equal(t, string(ErrorPermanent), run.ErrorClass)
			assert.Equal(t, string(StateDiscarded), run.JobState)
			require.NotNil(t, run.CostMicros)
			assert.EqualValues(t, 7, *run.CostMicros, "what the attempt cost is still recorded")
			require.NotNil(t, run.Error)
			assert.Contains(t, *run.Error, tc.message, "the run says why")
			if tc.message == "" {
				assert.Contains(t, *run.Error, tc.is.Error(), "the run says why")
			}
			if tc.lostOutput {
				assert.Contains(t, *run.Error, "marshal output")
			} else {
				assert.JSONEq(t, `"kept"`, string(run.Output), "an output that can be stored is")
			}
			assert.EqualValues(t, 1, queryInt(t, e.db, `SELECT count(*) FROM jobs`), "nothing was enqueued")

			_, _, finishes, retries := e.obs.snapshot()
			require.Len(t, finishes, 1, "the attempt is reported once")
			assert.Equal(t, OutcomeError, finishes[0].Outcome)
			assert.Equal(t, ErrorPermanent, finishes[0].ErrorClass)
			assert.Equal(t, StateDiscarded, finishes[0].State)
			for _, want := range []error{tc.is, tc.workErr} {
				if want != nil {
					require.ErrorIs(t, finishes[0].Err, want)
				}
			}
			assert.Empty(t, retries)
			assert.Empty(t, e.obs.snapshotSupersedes())
		})
	}

	t.Run("an attempt that lost its claim applies nothing", func(t *testing.T) {
		t.Parallel()
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{Barrier: &Barrier{Kind: "finalize"}}, CancelJob(ctx, e.db, job.ID)
		}, InsertOpts{})

		e.run(t)

		assert.Equal(t, string(StateCancelled), jobState(t, e.db, e.jobID), "the cancel stands")
		assert.True(t, e.onlyRun(t).Superseded)
		_, _, finishes, _ := e.obs.snapshot()
		assert.Empty(t, finishes)
		assert.Len(t, e.obs.snapshotSupersedes(), 1)
	})

	t.Run("a database error leaves the job leased", func(t *testing.T) {
		t.Parallel()
		outage := errors.New("connection reset")
		e := newLedgerEnv(t, open, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
			return Result{}, nil
		}, InsertOpts{})
		finalizes := 0
		hookStatements(t, e.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if query == runStartedSQL {
				finalizes++
				return outage
			}
			return nil
		}})

		_, err := e.runner.pollOnce(context.Background())
		require.ErrorIs(t, err, outage)
		assert.Equal(t, 1, finalizes, "no second finalize")
		assert.Equal(t, string(StateRunning), jobState(t, e.db, e.jobID), "the sweep recovers it")
		_, _, finishes, _ := e.obs.snapshot()
		assert.Empty(t, finishes)
	})

	t.Run("a refused CompleteTx is the worker's to handle", func(t *testing.T) {
		t.Parallel()
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{}, e.postAndComplete(ctx, job, Result{Barrier: &Barrier{Kind: "finalize"}})
		}, InsertOpts{})

		e.run(t)

		run := e.onlyRun(t)
		assert.Equal(t, string(OutcomeError), run.Outcome)
		require.NotNil(t, run.Error)
		assert.Contains(t, *run.Error, ErrBarrierNoChildren.Error())
		assert.Zero(t, queryInt(t, e.db, `SELECT count(*) FROM ledger`), "the worker's writes rolled back")
		_, _, finishes, _ := e.obs.snapshot()
		require.Len(t, finishes, 1)
		require.ErrorIs(t, finishes[0].Err, ErrBarrierNoChildren)
	})

	t.Run("a result refused after a rolled-back CompleteTx", func(t *testing.T) {
		t.Parallel()
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			tx, err := e.db.Begin(ctx)
			if err != nil {
				return Result{}, err
			}
			err = CompleteTx(ctx, tx, job, Result{})
			return Result{Barrier: &Barrier{Kind: "finalize"}}, errors.Join(err, tx.Rollback(ctx))
		}, InsertOpts{})

		e.run(t)

		assert.Equal(t, string(StateDiscarded), jobState(t, e.db, e.jobID))
		run := e.onlyRun(t)
		require.NotNil(t, run.Error)
		assert.Contains(t, *run.Error, ErrBarrierNoChildren.Error())
	})

	t.Run("a refusal of the parent's continuation is not the child's", func(t *testing.T) {
		t.Parallel()
		// The insert hook makes the parent's continuation too large to store. That
		// is not in what the child returned, and discarding the child would only
		// reach the same refusal, so the child's finalize fails as it is.
		e := newLedgerEnv(t, open, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
			return Result{}, nil
		}, InsertOpts{}, func(cfg *RunnerConfig) {
			cfg.Client = NewClientWithOptions(cfg.DB, ClientOpts{InsertHook: func(context.Context, InsertInfo) map[string]any {
				return map[string]any{"k": strings.Repeat("x", MaxMetadataBytes)}
			}})
		})
		parentID, err := Enqueue(context.Background(), NewClient(e.db), "parent", []byte(`{}`), InsertOpts{Queue: "elsewhere"})
		require.NoError(t, err)
		mustExec(t, e.db, `UPDATE jobs SET state = 'succeeded', barrier_kind = 'finalize',
			barrier_spec = '{"queue":"default","executor_class":"","priority":0}' WHERE id = $1`, parentID)
		mustExec(t, e.db, `UPDATE jobs SET parent_job_id = $1 WHERE id = $2`, parentID, e.jobID)

		_, err = e.runner.pollOnce(context.Background())
		require.ErrorIs(t, err, ErrValidation)
		assert.Equal(t, string(StateRunning), jobState(t, e.db, e.jobID))
	})
}

// TestRefusedResultEndsRunUntilIdle proves a refused result no longer fails a
// drain, which reports only what it could not record.
func TestRefusedResultEndsRunUntilIdle(t *testing.T) {
	t.Parallel()
	e := newLedgerEnv(t, walFileOpener, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
		return Result{Barrier: &Barrier{Kind: "finalize"}}, nil
	}, InsertOpts{})
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	runToIdle(t, ctx, e.runner)
	assert.Equal(t, string(StateDiscarded), jobState(t, e.db, e.jobID))
}
