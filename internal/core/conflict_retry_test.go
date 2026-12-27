package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what the runtime does when a write loses to another
// transaction: PostgreSQL rolls it back with a deadlock (40P01) or a serialization
// failure (40001), and a finalize, a parent-scoped control and an attempt that calls
// CompleteTx each go on without spending finished work. SQLite never raises either,
// so here the statement is made to fail with an error that carries the SQLSTATE, as
// the driver's does; the rules are the same code on both dialects. The PostgreSQL
// file, conflict_retry_pg_test.go, has the real conflicts.

// conflictRetryMessage is the warning a finalize that lost a conflict logs.
const conflictRetryMessage = "jobs: write lost to another transaction; trying it again"

// loseStatements makes the statements sent through db that start with prefix, as
// normalizeSQL writes them, fail with err, for the first times of them, and returns
// how many were sent.
func loseStatements(t *testing.T, db Executor, prefix string, times int32, err error) *atomic.Int32 {
	t.Helper()
	var sent atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(normalizeSQL(query), prefix) && sent.Add(1) <= times {
			return err
		}
		return nil
	}})
	return &sent
}

// finalizeSQL is how a finalize's fenced update of a success begins.
const finalizeSQL = "UPDATE jobs SET finalized_at"

// TestConflictRetrySpacing pins when a write that keeps losing is sent again: each
// wait is twice the one before, up to a second, and a random part keeps the
// transactions that met once from meeting again.
func TestConflictRetrySpacing(t *testing.T) {
	t.Parallel()
	for _, state := range []string{"40P01", "40001"} {
		lost := fmt.Errorf("jobs: finalize: %w", sqlStateError(state))
		synctest.Test(t, func(t *testing.T) {
			logs := &captureHandler{}
			retry := writeRetry{logger: slog.New(logs), raw: RawJob{ID: "job"}, runID: "run", patience: 10 * time.Second}
			began := time.Now()
			var at []time.Duration
			failing := func(failures int, err error) func() error {
				began, at = time.Now(), nil
				return func() error {
					at = append(at, time.Since(began))
					if failures--; failures >= 0 {
						return err
					}
					return nil
				}
			}

			require.NoError(t, retry.result(t.Context(), "finalize", failing(7, lost)))
			require.Len(t, at, 8)
			for i, ms := range []int{50, 100, 200, 400, 800, 1000, 1000} {
				assert.InDelta(t, ms, (at[i+1] - at[i]).Milliseconds(), float64(ms)/4+1, "wait %d", i+1)
			}
			assert.Len(t, logs.recordsFor(conflictRetryMessage), 1, "said once")
			assert.Empty(t, logs.recordsFor(busyRetryMessage), "the database was not busy")

			require.ErrorIs(t, retry.result(t.Context(), "finalize", failing(1000, lost)), lost)
			assert.Equal(t, 10*time.Second, at[len(at)-1], "the last try is at the end of the lease")

			for name, err := range map[string]error{
				"a duplicate key":  sqlStateError("23505"),
				"a refused result": &refusedResultError{cause: lost},
				"a lock timeout":   sqlStateError("55P03"),
			} {
				require.ErrorIs(t, retry.result(t.Context(), "finalize", failing(1000, err)), err)
				assert.Len(t, at, 1, "%s is not sent again", name)
			}
			require.ErrorIs(t, retry.stub(t.Context(), time.Now(), failing(1000, lost)), lost)
			assert.Equal(t, 10*time.Second/heartbeatDivisor, at[len(at)-1], "a run stub's is at a third of it")
		})
	}
}

func TestFinalizeRerunsAfterAConflict(t *testing.T) {
	t.Parallel()
	finalizeConflictSuite(t, sqliteOpener)
}

// finalizeConflictSuite runs a job whose finalize loses twice, on a database open
// builds, and checks that its result is recorded once and its worker called once.
func finalizeConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, state := range []string{"40P01", "40001"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := t.Context()
			var calls atomic.Int32
			reg := NewRegistry()
			RegisterFunc(reg, func(context.Context, *Job[busyArgs]) (Result, error) {
				calls.Add(1)
				return Result{FollowUps: []FollowUp{{Kind: "after", Queue: "elsewhere"}}}, nil
			})
			logs := &captureHandler{}
			r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Logger = slog.New(logs) })
			id, err := Insert(ctx, NewClient(db), busyArgs{}, InsertOpts{MaxAttempts: 1})
			require.NoError(t, err)
			sent := loseStatements(t, db, finalizeSQL, 2, sqlStateError(state))

			raw := claimOne(t, driverForTest(t, db), ctx)
			require.NoError(t, r.dispatch(ctx, raw, func() {}, time.Minute))

			assert.EqualValues(t, 3, sent.Load(), "two tries lost, and the third")
			assert.EqualValues(t, 1, calls.Load(), "the worker is not called again")
			assert.Equal(t, string(StateSucceeded), jobState(t, db, id))
			runs := runsOf(t, db, id)
			require.Len(t, runs, 1)
			assert.Equal(t, string(OutcomeSuccess), runs[0].Outcome)
			assert.EqualValues(t, 1, countJobsOfKind(t, db, "after"), "a try that lost left nothing")
			assert.Len(t, logs.recordsFor(conflictRetryMessage), 1)
		})
	}
}

func TestScopedControlRerunsAfterAConflict(t *testing.T) {
	t.Parallel()
	scopedConflictSuite(t, sqliteOpener)
}

// scopedConflictSuite cancels three children while the batch's update fails, on a
// database open builds: a batch that loses is run again at most replayBatchRetries
// times, and counts nothing for the tries that lost.
func scopedConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const update = "UPDATE jobs SET finalized_at"
	seed := func(t *testing.T) *moveEnv {
		t.Helper()
		e := newMoveEnv(t, open(t))
		for range 3 {
			e.child(t, StateAvailable)
		}
		return e
	}

	for _, state := range []string{"40P01", "40001"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			e := seed(t)
			sent := loseStatements(t, e.db, update, replayBatchRetries, sqlStateError(state))
			res, err := CancelByParent(t.Context(), e.db, e.parent, ScopeOpts{})
			require.NoError(t, err)
			assert.EqualValues(t, replayBatchRetries+1, sent.Load())
			assert.Equal(t, ScopeResult{Changed: 3, Batches: 1}, res)
			assert.Len(t, loadAudits(t, e.db, "action = $1", string(AuditCancelled)), 3, "one entry a child")
		})
	}

	t.Run("one that keeps losing", func(t *testing.T) {
		t.Parallel()
		e := seed(t)
		sent := loseStatements(t, e.db, update, 1000, sqlStateError("40P01"))
		res, err := CancelByParent(t.Context(), e.db, e.parent, ScopeOpts{})
		require.ErrorIs(t, err, sqlStateError("40P01"))
		assert.ErrorContains(t, err, "flywheel: cancel by parent: ")
		assert.EqualValues(t, replayBatchRetries+1, sent.Load())
		assert.Zero(t, res)
	})

	t.Run("another error", func(t *testing.T) {
		t.Parallel()
		e := seed(t)
		sent := loseStatements(t, e.db, update, 1000, sqlStateError("23505"))
		_, err := CancelByParent(t.Context(), e.db, e.parent, ScopeOpts{})
		require.ErrorIs(t, err, sqlStateError("23505"))
		assert.EqualValues(t, 1, sent.Load(), "a duplicate key is nothing another run gets past")
	})
}

func TestCompleteTxConflictIsASnooze(t *testing.T) {
	t.Parallel()
	completeTxConflictSuite(t, sqliteOpener)
}

// The statements a CompleteTx of a child can lose at, as normalizeSQL writes them.
const (
	// parentLockSQL is the update of the parent whose group the child may end.
	parentLockSQL = "UPDATE jobs SET updated_at"
	// ownRowSQL is the update of the job's own row.
	ownRowSQL = finalizeSQL
)

// completeTxConflictSuite runs a last attempt whose CompleteTx loses to another
// transaction, on a database open builds, for each thing the worker can do then.
func completeTxConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	conflict := sqlStateError("40001")
	hour := time.Hour
	// complete runs CompleteTx on a transaction of its own and rolls it back.
	complete := func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) error {
		tx, err := e.db.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		return CompleteTx(ctx, tx, job, Result{})
	}
	// returns is a worker that makes of the conflict what it is given.
	returns := func(result Result, of func(err error) error) ledgerWork {
		return func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return result, of(complete(ctx, e, job))
		}
	}
	opaque := func(err error) error { return fmt.Errorf("post the entry: %v", err) } //nolint:errorlint // what a worker may do
	const lockText = "post the entry: jobs: complete in transaction: jobs: lock the parent of a group: sqlstate 40001"

	for name, tc := range map[string]struct {
		fails      string
		with       error
		work       ledgerWork
		classifier Classifier
		state      JobState
		outcome    RunOutcome
		class      ErrorClass
		text       string
	}{
		"an error that hides the conflict": {
			fails: parentLockSQL, work: returns(Result{}, opaque),
			state: StateScheduled, outcome: OutcomeSnooze, text: lockText,
		},
		"a classifier that calls every error permanent": {
			fails: parentLockSQL, work: returns(Result{}, opaque), classifier: fixedClassifier{ErrorPermanent},
			state: StateScheduled, outcome: OutcomeSnooze, text: lockText,
		},
		"the worker says permanent": {
			fails: parentLockSQL, work: returns(Result{}, Permanent),
			state: StateDiscarded, outcome: OutcomeError, class: ErrorPermanent,
		},
		"the worker cancels": {
			fails: parentLockSQL, work: returns(Result{}, Cancel), state: StateCancelled, outcome: OutcomeCancelled,
		},
		"the worker says how long": {
			fails: parentLockSQL, work: returns(Result{Snooze: &hour}, opaque),
			state: StateScheduled, outcome: OutcomeSnooze, text: lockText,
		},
		"the worker finds its input invalid": {
			fails: parentLockSQL, state: StateDiscarded, outcome: OutcomeError, class: ErrorValidation,
			work: returns(Result{}, func(error) error { return newValidationError("amount", "is negative") }),
		},
		"the worker panics": {
			fails: parentLockSQL, state: StateDiscarded, outcome: OutcomeError, class: ErrorTransient,
			work: returns(Result{}, func(error) error { panic("ledger closed") }),
		},
		"a deadlock": {
			fails: parentLockSQL, with: sqlStateError("40P01"), work: returns(Result{}, opaque),
			state: StateScheduled, outcome: OutcomeSnooze,
			text: "post the entry: jobs: complete in transaction: jobs: lock the parent of a group: sqlstate 40P01",
		},
		"a deadlock on the job's own row": {
			fails: ownRowSQL, with: sqlStateError("40P01"), work: returns(Result{}, opaque),
			state: StateScheduled, outcome: OutcomeSnooze,
			text: "post the entry: jobs: complete in transaction: jobs: advance job state: sqlstate 40P01",
		},
		"a conflict on the job's own row": {
			fails: ownRowSQL, work: returns(Result{}, opaque),
			state: StateDiscarded, outcome: OutcomeError, class: ErrorTransient,
		},
		"another call clears it": {
			fails: parentLockSQL, state: StateDiscarded, outcome: OutcomeError, class: ErrorTransient,
			work: func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
				first := complete(ctx, e, job)
				second := complete(ctx, e, job)                                 // succeeds, and is rolled back
				return Result{}, fmt.Errorf("first %v, then %v", first, second) //nolint:errorlint // what a worker may do
			},
		},
		"the worker completes in another call": {
			fails: parentLockSQL, state: StateSucceeded, outcome: OutcomeSuccess,
			work: func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
				if err := complete(ctx, e, job); !errors.Is(err, conflict) {
					return Result{}, fmt.Errorf("the first call: %w", err)
				}
				return Result{}, e.postAndComplete(ctx, job, Result{})
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			d := driverForTest(t, db)
			ctx := t.Context()
			parentID := declareGroupOn(t, ctx, d, db, "conflict-parent", 1)

			var told []RunOutcome
			var toldClass ErrorClass
			tell := func(next AttemptFunc) AttemptFunc {
				return func(ctx context.Context, a Attempt) (Result, error) {
					res, err := next(ctx, a)
					outcome, class := a.Outcome(ctx, res, err)
					told, toldClass = append(told, outcome), class
					return res, err
				}
			}
			same := func(*testing.T) *testDB { return db }
			e := newLedgerEnv(t, same, tc.work, InsertOpts{Parent: &parentID, MaxAttempts: 1}, func(c *RunnerConfig) {
				c.Middleware = []Middleware{tell}
				if tc.classifier != nil {
					reg := NewRegistry()
					Register(reg, classifiedLedgerWorker{
						ledgerWorker: ledgerWorker{fn: func(ctx context.Context, job *Job[ledgerArgs]) (Result, error) {
							return tc.work(ctx, &ledgerEnv{db: db}, job)
						}},
						Classifier: tc.classifier,
					})
					c.Registry = reg
				}
			})
			with := tc.with
			if with == nil {
				with = conflict
			}
			loseStatements(t, db, tc.fails, 1, with)
			before := time.Now()
			e.run(t)

			row := jobRowByID(t, db, e.jobID)
			assert.Equal(t, string(tc.state), row.State)
			run := e.onlyRun(t)
			assert.Equal(t, string(tc.outcome), run.Outcome)
			assert.Equal(t, string(tc.class), run.ErrorClass)
			assert.Equal(t, []RunOutcome{tc.outcome}, told, "a middleware is told the same")
			assert.Equal(t, tc.class, toldClass)
			if tc.text != "" {
				require.NotNil(t, run.Error)
				assert.Equal(t, tc.text, *run.Error, "the run says why")
				assert.Equal(t, 2, row.MaxAttempts, "no attempt is spent")
			}
			if tc.state == StateScheduled && name != "the worker says how long" {
				assert.WithinRange(t, row.ScheduledAt, before.Add(-time.Second), time.Now().Add(time.Second),
					"due again within a second")
			}
		})
	}
}

// classifiedLedgerWorker is a ledgerWorker with a Classifier.
type classifiedLedgerWorker struct {
	ledgerWorker
	Classifier
}

// TestSweepRerunsAfterAConflict runs a sweep's batch again when it loses to another
// transaction: the jobs it reclaims would otherwise wait for the next sweep, and stay
// with a runner that is gone.
func TestSweepRerunsAfterAConflict(t *testing.T) {
	t.Parallel()
	sweepConflictSuite(t, sqliteOpener)
}

// sweepConflictSuite sweeps a crashed last attempt while the statements that crash its
// run stub fail, on a database open builds: the batch is run again at most
// replayBatchRetries times, and reports nothing for the tries that lost.
func sweepConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const stubs = "WITH u AS (UPDATE job_runs"
	setUp := func(t *testing.T) (db Executor, d Driver, jobID, prefix string) {
		t.Helper()
		db, prefix = open(t), stubs
		if dialectOf(db) == DialectSQLite {
			prefix = "UPDATE job_runs"
		}
		e := newMoveEnv(t, db.(*testDB))
		e.onEnd = []Continuation{{On: EndFailure, Kind: "after"}}
		raw, _ := e.claim(t, 1)
		return db, e.d, raw.ID, prefix
	}
	sweep := func(d Driver) (n int, swept []SweptJob, err error) {
		ctx, report := withSweepReport(context.Background())
		n, err = d.Sweep(ctx, time.Now().Add(2*crashLease))
		return n, report.list(), err
	}

	for _, state := range []string{"40P01", "40001"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			db, d, jobID, prefix := setUp(t)
			sent := loseStatements(t, db, prefix, replayBatchRetries, sqlStateError(state))
			n, swept, err := sweep(d)
			require.NoError(t, err)
			assert.EqualValues(t, replayBatchRetries+1, sent.Load())
			assert.Equal(t, 1, n)
			require.Len(t, swept, 1, "each job is reported once")
			assert.Equal(t, jobID, swept[0].JobID)
			assert.EqualValues(t, 1, countJobsOfKind(t, db, "after"))
		})
	}

	t.Run("one that keeps losing", func(t *testing.T) {
		t.Parallel()
		db, d, jobID, prefix := setUp(t)
		sent := loseStatements(t, db, prefix, 1000, sqlStateError("40P01"))
		n, swept, err := sweep(d)
		require.ErrorIs(t, err, sqlStateError("40P01"))
		assert.EqualValues(t, replayBatchRetries+1, sent.Load())
		assert.Zero(t, n)
		assert.Empty(t, swept)
		assert.Equal(t, string(StateRunning), jobState(t, db, jobID), "the next sweep finds it as it was")
	})
}

// TestRunStubRerunsAfterAConflict sends an attempt's run stub again when it lost to another
// transaction, as it does for a busy file: nothing has run, and the claim is a good one. It
// gives up in time for the sweep.
func TestRunStubRerunsAfterAConflict(t *testing.T) {
	t.Parallel()
	stubConflictSuite(t, sqliteOpener)
}

// stubConflictSuite fails the run stubs of an attempt on a database open builds.
func stubConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	setUp := func(t *testing.T) (db *testDB, dispatch func(patience time.Duration) error, calls *atomic.Int32, logs *captureHandler) {
		t.Helper()
		db, calls, logs = open(t), &atomic.Int32{}, &captureHandler{}
		insertFollowed(t, db, "job")
		r := rwRunner(t, db, workerRegistry(listWorker{kind: "job", work: func(*Job[json.RawMessage]) (Result, error) {
			calls.Add(1)
			return Result{}, nil
		}}), func(c *RunnerConfig) { c.Logger = slog.New(logs) })
		raw := claimOneFrom(t, driverForTest(t, db), t.Context(), "followed")
		return db, func(patience time.Duration) error { return r.dispatch(t.Context(), raw, func() {}, patience) }, calls, logs
	}
	for _, state := range []string{"40P01", "40001"} {
		t.Run(state, func(t *testing.T) {
			t.Parallel()
			db, dispatch, calls, logs := setUp(t)
			sent := loseStatements(t, db, "INSERT INTO job_runs", 2, sqlStateError(state))
			require.NoError(t, dispatch(time.Minute))
			assert.EqualValues(t, 3, sent.Load())
			assert.EqualValues(t, 1, calls.Load())
			assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE state = 'succeeded'"))
			require.Len(t, logs.recordsFor(conflictRetryMessage), 1)
			assert.Equal(t, "run stub", logs.recordsFor(conflictRetryMessage)[0].attrs["write"].String())
		})
	}

	t.Run("one that keeps losing", func(t *testing.T) {
		t.Parallel()
		db, dispatch, calls, _ := setUp(t)
		loseStatements(t, db, "INSERT INTO job_runs", 1000, sqlStateError("40001"))
		began := time.Now()
		require.ErrorIs(t, dispatch(600*time.Millisecond), sqlStateError("40001"))
		assert.Less(t, time.Since(began), 5*time.Second, "a third of the lease, and not much more")
		assert.Zero(t, calls.Load(), "a worker without a run is not started")
	})
}
