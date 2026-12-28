package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what becomes of a job whose attempt was running when what
// its Runner was run with ended: a shutdown, or the deadline of a bounded run. Each suite
// runs on SQLite here and on PostgreSQL in interrupt_pg_test.go.
//
// Most of them run one job at a time, on the test's goroutine, and its worker ends the run
// itself, so nothing has to be timed.

// exportKind is the kind of the jobs these tests run.
const exportKind = "export"

// interruptRig is a database with a Runner on it, one job at a time, whose worker is the
// test's.
type interruptRig struct {
	db     *testDB
	runner *Runner
	obs    *recordingObserver
	logs   *captureHandler
	// stop ends the context of the run or the step in progress.
	stop context.CancelFunc
}

// exportWork is a worker's body on a rig.
type exportWork func(ctx context.Context, r *interruptRig) (Result, error)

// newInterruptRig builds the rig on db, with a built-in Driver that has opts.
func newInterruptRig(
	t *testing.T, db *testDB, opts DriverOpts, work exportWork, mutators ...func(*RunnerConfig),
) *interruptRig {
	t.Helper()
	r := &interruptRig{db: db, obs: &recordingObserver{}, logs: &captureHandler{}}
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: exportKind, fn: func(ctx context.Context, _ *Job[json.RawMessage]) (Result, error) {
		return work(ctx, r)
	}})
	r.runner = rwRunner(t, db, reg, append([]func(*RunnerConfig){func(c *RunnerConfig) {
		c.Driver, c.Observer, c.Logger = driverWith(t, db, opts), r.obs, slog.New(r.logs)
	}}, mutators...)...)
	return r
}

// driverWith is a built-in driver for db's dialect with opts, and no reclaim grace, as
// driverForTest's.
func driverWith(t *testing.T, db Executor, opts DriverOpts) Driver {
	t.Helper()
	opts.ReclaimGrace = -1
	if dialectOf(db) == DialectPostgres {
		return NewPostgresDriverWithOptions(db, opts)
	}
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
	require.NoError(t, err)
	return d
}

// stopAndReturn is a worker that is running when the run ends, and honors its context.
func stopAndReturn(ctx context.Context, r *interruptRig) (Result, error) {
	r.interrupt(ctx)
	return Result{}, ctx.Err()
}

// interrupt ends the run, and returns once ctx, a worker's, has ended with it.
func (r *interruptRig) interrupt(ctx context.Context) {
	r.stop()
	<-ctx.Done()
}

// enqueue inserts a job of the rig's kind and returns it as it was stored.
func (r *interruptRig) enqueue(t *testing.T, opts InsertOpts) jobRow {
	t.Helper()
	id, err := Enqueue(t.Context(), NewClient(r.db), exportKind, []byte(`{"pages":3}`), opts)
	require.NoError(t, err)
	return loadJob(t, r.db, id)
}

// step runs one attempt on ctx.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first helper convention
func (r *interruptRig) step(t *testing.T, ctx context.Context) {
	t.Helper()
	ctx, r.stop = context.WithCancel(ctx)
	defer r.stop()
	_, ran, err := StepRunner(ctx, r.runner)
	require.NoError(t, err)
	require.True(t, ran, "a job was due")
}

// run runs the Runner until a worker, or a hook, ends its context.
func (r *interruptRig) run(t *testing.T) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	r.stop = stop
	require.ErrorIs(t, r.runner.Run(ctx), context.Canceled)
}

// interruptedAttemptText is the error of an attempt whose worker returned its context's.
const interruptedAttemptText = "jobs: attempt interrupted by a shutdown: context canceled"

// requireHandedBack checks that the attempt that was made of the job before is recorded as
// interrupted, with text as its error, and that the job is as it was: free to be claimed,
// in its place, and with as many attempts left.
func requireHandedBack(t *testing.T, db Executor, before jobRow, text string) {
	t.Helper()
	job := loadJob(t, db, before.ID)
	assert.Equal(t, string(StateAvailable), job.State)
	assert.Nil(t, job.LeaseToken, "the claim is released")
	assert.Nil(t, job.LeasedUntil)
	assert.Nil(t, job.FinalizedAt, "the job has not ended")
	assert.Equal(t, before.Attempt+1, job.Attempt, "the attempt was made")
	assert.Equal(t, before.MaxAttempts-before.Attempt, job.MaxAttempts-job.Attempt, "and spent nothing")
	assert.True(t, before.ScheduledAt.Equal(job.ScheduledAt), "it keeps its place: %v, not %v", before.ScheduledAt, job.ScheduledAt)

	runs := runsOf(t, db, before.ID)
	require.Len(t, runs, before.Attempt+1)
	run := runs[len(runs)-1]
	assertInterrupted(t, run, StateAvailable, text)
	assert.EqualValues(t, 1, countRows(t, db, "job_run_finishes WHERE run_id = $1", run.ID), "its finish is logged once")
}

// assertInterrupted checks a run that a shutdown interrupted and that left its job in state.
func assertInterrupted(t *testing.T, run jobRunRow, state JobState, text string) {
	t.Helper()
	assert.Equal(t, string(OutcomeInterrupted), run.Outcome)
	assert.Equal(t, string(state), deref(run.JobState))
	assert.Equal(t, text, deref(run.ErrorMessage))
	assert.Nil(t, run.ErrorClass, "an interruption is no failure")
	assert.Nil(t, run.ErrorFingerprint, "and in no error group")
	assert.NotNil(t, run.FinishedAt)
	assert.False(t, run.Superseded)
}

func TestInterruptHandsTheJobBack(t *testing.T) {
	t.Parallel()
	handBackSuite(t, sqliteOpener)
}

// handBackSuite ends each kind of run while its workers wait on their contexts.
func handBackSuite(t *testing.T, open dbOpener) {
	t.Helper()
	assertReported := func(t *testing.T, r *interruptRig, n int) {
		t.Helper()
		_, starts, finishes, retries := r.obs.snapshot()
		assert.Len(t, starts, n)
		require.Len(t, finishes, n)
		for _, ev := range finishes {
			assert.Equal(t, OutcomeInterrupted, ev.Outcome)
			assert.Equal(t, StateAvailable, ev.State)
			assert.Empty(t, ev.ErrorClass)
			require.ErrorIs(t, ev.Err, ErrInterrupted, "a host sees what it was")
			require.ErrorIs(t, ev.Err, context.Canceled, "and what the worker returned")
			assert.EqualError(t, ev.Err, interruptedAttemptText)
		}
		assert.Empty(t, retries, "it is no retry")
		assert.Empty(t, r.obs.snapshotSupersedes())
	}

	for name, run := range map[string]func(t *testing.T, r *interruptRig){
		"Run":      func(t *testing.T, r *interruptRig) { r.run(t) },
		"one step": func(t *testing.T, r *interruptRig) { r.step(t, t.Context()) },
		"RunUntilIdle": func(t *testing.T, r *interruptRig) {
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			r.stop = stop
			require.ErrorIs(t, r.runner.RunUntilIdle(ctx), context.Canceled)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newInterruptRig(t, open(t), DriverOpts{}, stopAndReturn)
			before := r.enqueue(t, InsertOpts{MaxAttempts: 5})
			run(t, r)
			requireHandedBack(t, r.db, before, interruptedAttemptText)
			assertReported(t, r, 1)

			// No sweep, and no wait: the next process takes it at once.
			next := newInterruptRig(t, r.db, DriverOpts{}, func(context.Context, *interruptRig) (Result, error) {
				return Result{}, nil
			})
			next.step(t, t.Context())
			assert.Equal(t, string(StateSucceeded), jobState(t, r.db, before.ID))
			require.Len(t, runsOf(t, r.db, before.ID), 2)
		})
	}

	t.Run("several at once", func(t *testing.T) {
		t.Parallel()
		const jobs = 3
		started := make(chan struct{}, jobs)
		r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, _ *interruptRig) (Result, error) {
			started <- struct{}{}
			<-ctx.Done()
			return Result{}, ctx.Err()
		}, func(c *RunnerConfig) { c.Concurrency = jobs })
		var before []jobRow
		for range jobs {
			before = append(before, r.enqueue(t, InsertOpts{MaxAttempts: 5}))
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		done := make(chan error, 1)
		go func() { done <- r.runner.Run(ctx) }()
		for range jobs {
			await(t, started, "a worker didn't start")
		}
		stop()
		require.ErrorIs(t, await(t, done, "Run didn't return"), context.Canceled)

		assert.Zero(t, r.runner.InFlight(), "Run waited for the attempts to be recorded")
		for _, job := range before {
			requireHandedBack(t, r.db, job, interruptedAttemptText)
		}
		assertReported(t, r, jobs)
	})
}

func TestInterruptReachesTheJobsAStoppedRunnerWaitsFor(t *testing.T) {
	t.Parallel()
	stoppedThenEndedSuite(t, sqliteOpener)
}

// stoppedThenEndedSuite ends a run whose loop has returned already, after a Stop, and which
// waits for a job: as a process does that has drained for as long as it may.
func stoppedThenEndedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	started, causes, hub := make(chan struct{}, 1), make(chan error, 1), NewWakeups()
	r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, _ *interruptRig) (Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		causes <- context.Cause(ctx)
		return Result{}, ctx.Err()
	}, func(c *RunnerConfig) { c.Concurrency, c.Wakeups = 2, hub })
	job := r.enqueue(t, InsertOpts{MaxAttempts: 1})
	ctx, end := context.WithCancel(t.Context())
	defer end()
	done := make(chan error, 1)
	go func() { done <- r.runner.Run(ctx) }()
	await(t, started, "the worker didn't start")

	r.runner.Stop()
	r.loopEnded(t, hub)
	assert.Equal(t, 1, r.runner.InFlight())
	assert.Empty(t, causes, "Stop interrupts nothing")
	end()
	assertRunExitedCleanly(t, await(t, done, "Run didn't return"))
	assert.Equal(t, ErrInterrupted, <-causes)
	requireHandedBack(t, r.db, job, interruptedAttemptText)
}

// hungDriver is a Driver whose database never answers a claim. It tells what the claim's
// context said when it ended.
type hungDriver struct {
	Driver

	claimed chan context.Context
}

func (d *hungDriver) Dequeue(
	ctx context.Context, _ []string, _ ExecutorClass, _ bool, _ int, _ time.Duration,
) ([]RawJob, error) {
	<-ctx.Done()
	d.claimed <- ctx
	return nil, ctx.Err()
}

// TestADatabaseThatHangsHoldsRunOpenBriefly ends a run during a claim that never returns: the
// claim is given a short while more, which a short lease makes shorter, and then the run ends
// with its own deadline as the error. The Driver is a double, so the dialect is no part of it.
func TestADatabaseThatHangsHoldsRunOpenBriefly(t *testing.T) {
	t.Parallel()
	type tenantKey struct{}
	for lease, more := range map[time.Duration]time.Duration{
		30 * time.Second: claimGrace,
		3 * time.Second:  time.Second,
	} {
		t.Run(lease.String(), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := openBusyFile(t)
				hung := &hungDriver{claimed: make(chan context.Context, 1)}
				r := f.runner(t, doNothing, leaseOf(lease), func(c *RunnerConfig) {
					hung.Driver = c.Driver
					c.Driver = hung
				})
				ctx, cancel := context.WithTimeout(context.WithValue(t.Context(), tenantKey{}, "acme"), time.Minute)
				defer cancel()
				began := time.Now()
				require.ErrorIs(t, r.RunUntilIdle(ctx), context.DeadlineExceeded)
				assert.Equal(t, time.Minute+more, time.Since(began))
				assert.Equal(t, "acme", (<-hung.claimed).Value(tenantKey{}), "a claim has the caller's values")
			})
		})
	}
}

// endWatch is an Observer and a Driver that keep the contexts they are given once an attempt
// is over, as one that exports or writes with them does.
type endWatch struct {
	Observer
	Driver

	after []context.Context
}

func (w *endWatch) OnFinish(ctx context.Context, ev FinishEvent) {
	w.after = append(w.after, ctx)
	w.Observer.OnFinish(ctx, ev)
}

func (w *endWatch) OnRetry(ctx context.Context, ev RetryEvent) {
	w.after = append(w.after, ctx)
	w.Observer.OnRetry(ctx, ev)
}

func (w *endWatch) Finalize(
	ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
) (FinalizeOutcome, error) {
	w.after = append(w.after, ctx)
	return w.Driver.Finalize(ctx, raw, runID, result, workErr, finishedAt)
}

// TestTheRecordOfAnAttemptOutlivesTheRun proves that what a Driver finalizes with, and what an
// Observer is told of a finished attempt with, has not ended with the run that stopped it, and
// carries its values. It is the Runner's doing, so the dialect is no part of it.
func TestTheRecordOfAnAttemptOutlivesTheRun(t *testing.T) {
	t.Parallel()
	type tenantKey struct{}
	for name, tc := range map[string]struct {
		work  exportWork
		opts  DriverOpts
		calls int
	}{
		"interrupted": {stopAndReturn, DriverOpts{}, 2},
		"a last one":  {stopAndReturn, DriverOpts{MaxInterruptions: -1}, 3},
		"finished in its grace": {func(ctx context.Context, r *interruptRig) (Result, error) {
			r.interrupt(ctx)
			return Result{}, nil
		}, DriverOpts{}, 2},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			watch := &endWatch{}
			r := newInterruptRig(t, sqliteOpener(t), tc.opts, tc.work, func(c *RunnerConfig) {
				watch.Observer, watch.Driver = c.Observer, c.Driver
				c.Observer, c.Driver = watch, watch
			})
			r.enqueue(t, InsertOpts{MaxAttempts: 3})
			r.step(t, context.WithValue(t.Context(), tenantKey{}, "acme"))
			require.Len(t, watch.after, tc.calls)
			for _, ctx := range watch.after {
				require.NoError(t, ctx.Err())
				assert.Equal(t, "acme", ctx.Value(tenantKey{}))
			}
		})
	}
}

// TestTheHostsCauseReachesTheWorker cancels a run with a cause of the host's own. The worker
// reads both: that its run is over, and why. It is the Runner's doing, so the dialect is no
// part of it.
func TestTheHostsCauseReachesTheWorker(t *testing.T) {
	t.Parallel()
	errEvicted := errors.New("the machine is going away")
	end := func() {}
	r := newInterruptRig(t, sqliteOpener(t), DriverOpts{}, func(ctx context.Context, _ *interruptRig) (Result, error) {
		end()
		<-ctx.Done()
		return Result{}, context.Cause(ctx)
	})
	for _, tc := range []struct {
		cause error
		text  string
	}{
		{errEvicted, "jobs: attempt interrupted by a shutdown: the machine is going away"},
		{nil, "jobs: attempt interrupted by a shutdown"},
		{context.DeadlineExceeded, "jobs: attempt interrupted by a shutdown"},
	} {
		job := r.enqueue(t, InsertOpts{MaxAttempts: 1})
		ctx, cancel := context.WithCancelCause(t.Context())
		end = func() { cancel(tc.cause) }
		_, ran, err := StepRunner(ctx, r.runner)
		require.NoError(t, err)
		require.True(t, ran)
		requireHandedBack(t, r.db, job, tc.text)
		finish := r.obs.finishes[len(r.obs.finishes)-1]
		require.ErrorIs(t, finish.Err, ErrInterrupted)
		if tc.cause != nil {
			assert.Equal(t, tc.cause == errEvicted, errors.Is(finish.Err, tc.cause)) //nolint:errorlint // which case it is
		}
		_, err = r.db.Exec(t.Context(), `DELETE FROM jobs WHERE id = $1`, job.ID)
		require.NoError(t, err)
	}
}

// await receives from ch, and fails the test when nothing comes.
func await[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(coopHung):
		t.Fatal(msg)
		panic("unreachable")
	}
}

func TestInterruptOnTheLastAttemptDoesNotDiscard(t *testing.T) {
	t.Parallel()
	lastAttemptSuite(t, sqliteOpener)
}

// lastAttemptSuite interrupts the only attempt a job has.
func lastAttemptSuite(t *testing.T, open dbOpener) {
	t.Helper()
	r := newInterruptRig(t, open(t), DriverOpts{}, stopAndReturn)
	before := r.enqueue(t, InsertOpts{MaxAttempts: 1, OnEnd: []Continuation{{On: EndAny, Kind: "after", Queue: "after"}}})
	r.run(t)
	requireHandedBack(t, r.db, before, interruptedAttemptText)
	assert.Empty(t, followersOf(t, r.db, before.ID), "it has not ended, so nothing follows it")
}

// endedByDeadline is a context whose cancel stands for its deadline, so that a test needn't
// wait for one.
type endedByDeadline struct {
	context.Context //nolint:containedctx // the context under test

	at time.Time
}

func (c endedByDeadline) Deadline() (time.Time, bool) { return c.at, true }

func (c endedByDeadline) Err() error {
	if c.Context.Err() == nil {
		return nil
	}
	return context.DeadlineExceeded
}

func TestInterruptCauseReachesTheWorker(t *testing.T) {
	t.Parallel()
	causeSuite(t, sqliteOpener)
}

// causeSuite reads what a worker's context says once the run has ended, by a cancel and by
// a deadline, through each context the Runner or a host puts between the two.
func causeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	type tenantKey struct{}
	var outcomes sync.Map
	through := map[string]func(*RunnerConfig){
		"nothing between":      func(*RunnerConfig) {},
		"a timeout":            func(c *RunnerConfig) { c.DefaultTimeout = 48 * time.Hour },
		"a cooperative cancel": func(c *RunnerConfig) { c.CooperativeCancel = true },
		"a middleware": func(c *RunnerConfig) {
			c.Middleware = []Middleware{func(next AttemptFunc) AttemptFunc {
				return func(ctx context.Context, a Attempt) (Result, error) {
					inner, cancel := context.WithCancel(context.WithValue(ctx, tenantKey{}, "acme"))
					defer cancel()
					res, err := next(inner, a)
					outcome, class := a.Outcome(ctx, res, err)
					outcomes.Store(a.ID, string(outcome)+string(class))
					return res, err
				}
			}}
		},
	}
	for name, mutate := range through {
		for _, byDeadline := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, deadline %t", name, byDeadline), func(t *testing.T) {
				t.Parallel()
				at := time.Now().Add(24 * time.Hour).Truncate(time.Second)
				var (
					cause, ended error
					deadline     time.Time
					has          bool
				)
				r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
					deadline, has = ctx.Deadline()
					r.interrupt(ctx)
					cause, ended = context.Cause(ctx), ctx.Err()
					return Result{}, errors.New("signal: killed")
				}, mutate)
				before := r.enqueue(t, InsertOpts{MaxAttempts: 5})
				ctx, stop := context.WithCancel(t.Context())
				defer stop()
				r.stop = stop
				runEnd := context.Canceled
				if byDeadline {
					ctx, runEnd = endedByDeadline{Context: ctx, at: at}, context.DeadlineExceeded
				}
				require.ErrorIs(t, r.runner.Run(ctx), runEnd)

				assert.Equal(t, ErrInterrupted, cause)
				assert.Equal(t, context.Canceled, ended)
				if byDeadline {
					assert.True(t, has && deadline.Equal(at), "the worker sees when its run ends: %v, not %v", at, deadline)
				}
				requireHandedBack(t, r.db, before, "jobs: attempt interrupted by a shutdown: signal: killed")
				if told, ok := outcomes.Load(before.ID); ok {
					assert.Equal(t, string(OutcomeInterrupted), told, "a middleware is told the same")
				} else {
					assert.NotEqual(t, "a middleware", name)
				}
			})
		}
	}
}

func TestRunUntilIdleHandsBackWhatItCouldNotFinish(t *testing.T) {
	t.Parallel()
	boundedRunSuite(t, sqliteOpener)
}

// boundedRunSuite ends a bounded run by its deadline, with one job done and one running.
func boundedRunSuite(t *testing.T, open dbOpener) {
	t.Helper()
	calls := 0
	r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
		if calls++; calls == 1 {
			return Result{}, nil
		}
		return stopAndReturn(ctx, r)
	})
	first := r.enqueue(t, InsertOpts{Priority: 1})
	second := r.enqueue(t, InsertOpts{Priority: 2})
	third := r.enqueue(t, InsertOpts{Priority: 3})
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	r.stop = stop
	err := r.runner.RunUntilIdle(endedByDeadline{Context: ctx, at: time.Now().Add(time.Hour)})
	require.ErrorIs(t, err, context.DeadlineExceeded)

	assert.Equal(t, string(StateSucceeded), jobState(t, r.db, first.ID))
	requireHandedBack(t, r.db, second, interruptedAttemptText)
	assert.Equal(t, third, loadJob(t, r.db, third.ID), "nothing is claimed after the end")
}

// TestRunUntilIdleHandsBackAtARealDeadline runs a bounded run into the deadline of its
// context, in a bubble, where the wait takes no time. A bubble can't hold a connection to
// PostgreSQL, where boundedRunSuite ends the run instead.
func TestRunUntilIdleHandsBackAtARealDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		var cause error
		r := f.runner(t, func(ctx context.Context, _ *Job[busyArgs]) (Result, error) {
			<-ctx.Done()
			cause = context.Cause(ctx)
			return Result{}, ctx.Err()
		}, func(c *RunnerConfig) { c.DefaultTimeout = time.Hour })
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		began := time.Now()
		require.ErrorIs(t, r.RunUntilIdle(ctx), context.DeadlineExceeded)
		assert.Equal(t, time.Minute, time.Since(began))
		assert.Equal(t, ErrInterrupted, cause)
		run := f.requireOneRun(t, id, StateAvailable, OutcomeInterrupted)
		assert.Equal(t, interruptedAttemptText, deref(run.Error))
	})
}

func TestInterruptedWorkerThatSucceedsIsSucceeded(t *testing.T) {
	t.Parallel()
	finishedInTimeSuite(t, sqliteOpener)
}

// finishedInTimeSuite has a worker finish after its run has ended.
func finishedInTimeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
		r.interrupt(ctx)
		return Result{Output: map[string]int{"pages": 3}, FollowUps: []FollowUp{{Kind: "notify"}}}, nil
	})
	job := r.enqueue(t, InsertOpts{})
	r.run(t)
	assert.Equal(t, string(StateSucceeded), jobState(t, r.db, job.ID))
	run := onlyRun(t, r.db, job.ID)
	assert.Equal(t, string(OutcomeSuccess), run.Outcome)
	assert.JSONEq(t, `{"pages":3}`, string(run.Output))
	assert.EqualValues(t, 1, countJobsOfKind(t, r.db, "notify"))
}

func TestInterruptKeepsANamedOutcome(t *testing.T) {
	t.Parallel()
	namedOutcomeSuite(t, sqliteOpener)
}

// namedOutcomeSuite has a worker ask for an outcome by name after its run has ended.
func namedOutcomeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	errGone := errors.New("the account is gone")
	hour := time.Hour
	for name, tc := range map[string]struct {
		result  Result
		err     error
		state   JobState
		outcome RunOutcome
		class   ErrorClass
	}{
		"a snooze":           {err: Snooze(time.Hour), state: StateScheduled, outcome: OutcomeSnooze},
		"a cancel":           {err: Cancel(errGone), state: StateCancelled, outcome: OutcomeCancelled},
		"a permanent error":  {err: Permanent(errGone), state: StateDiscarded, outcome: OutcomeError, class: ErrorPermanent},
		"a result's snooze":  {result: Result{Snooze: &hour}, err: errGone, state: StateScheduled, outcome: OutcomeSnooze},
		"a result's cancel":  {result: Result{Cancel: true}, err: errGone, state: StateCancelled, outcome: OutcomeCancelled},
		"a snooze, no error": {result: Result{Snooze: &hour}, state: StateScheduled, outcome: OutcomeSnooze},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
				r.interrupt(ctx)
				return tc.result, tc.err
			})
			job := r.enqueue(t, InsertOpts{})
			r.run(t)
			assert.Equal(t, string(tc.state), jobState(t, r.db, job.ID))
			run := onlyRun(t, r.db, job.ID)
			assert.Equal(t, string(tc.outcome), run.Outcome)
			assert.Equal(t, string(tc.class), deref(run.ErrorClass))
			assert.NotContains(t, deref(run.ErrorMessage), "interrupted")
		})
	}
}

func TestPanicAfterInterruptIsAFailure(t *testing.T) {
	t.Parallel()
	judgedSuite(t, sqliteOpener)
}

// judgedSuite has an attempt return, after its run has ended, what is a verdict on its job
// and not on the moment it was stopped.
func judgedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		kind  string
		work  func() error
		state JobState
		class ErrorClass
		text  string
	}{
		"a panic": {
			work:  func() error { panic("page out of range") },
			state: StateRetryable, class: ErrorTransient, text: "jobs: worker panicked: page out of range",
		},
		"invalid input": {
			work:  func() error { return newValidationError("pages", "is negative") },
			state: StateDiscarded, class: ErrorValidation, text: "flywheel: pages is negative",
		},
		"args that don't decode": {
			kind: "test.coop", state: StateDiscarded, class: ErrorValidation, text: "jobs: decode args for kind",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			reg := NewRegistry()
			Register(reg, stampTestWorker{kind: exportKind, fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
				return Result{}, tc.work()
			}})
			Register(reg, newCoopWorker[coopArgs]("test.coop"))
			// The run ends in a middleware, before the args are decoded.
			var stop context.CancelFunc
			r := rwRunner(t, db, reg, func(c *RunnerConfig) {
				c.Middleware = []Middleware{func(next AttemptFunc) AttemptFunc {
					return func(ctx context.Context, a Attempt) (Result, error) {
						stop()
						<-ctx.Done()
						return next(ctx, a)
					}
				}}
			})
			kind := tc.kind
			if kind == "" {
				kind = exportKind
			}
			id, err := Enqueue(t.Context(), NewClient(db), kind, []byte(`{"V":7}`), InsertOpts{})
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			stop = cancel
			require.ErrorIs(t, r.Run(ctx), context.Canceled)

			assert.Equal(t, string(tc.state), jobState(t, db, id))
			run := onlyRun(t, db, id)
			assert.Equal(t, string(OutcomeError), run.Outcome)
			assert.Equal(t, string(tc.class), deref(run.ErrorClass))
			assert.Contains(t, deref(run.ErrorMessage), tc.text)
		})
	}
}

func TestWhatCameBeforeTheInterruptKeepsItsVerdict(t *testing.T) {
	t.Parallel()
	firstCauseSuite(t, sqliteOpener)
}

// firstCauseSuite stops a worker for another reason first, and then ends its run.
func firstCauseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("an execution timeout", func(t *testing.T) {
		t.Parallel()
		var cause error
		r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
			<-ctx.Done()
			r.stop()
			cause = context.Cause(ctx)
			return Result{}, ctx.Err()
		})
		job := r.enqueue(t, InsertOpts{Timeout: time.Millisecond, MaxAttempts: 5})
		r.run(t)
		assert.Equal(t, context.DeadlineExceeded, cause)
		assert.Equal(t, string(StateRetryable), jobState(t, r.db, job.ID))
		run := onlyRun(t, r.db, job.ID)
		assert.Equal(t, string(OutcomeTimeout), run.Outcome)
		assert.Equal(t, string(ErrorTimeout), deref(run.ErrorClass))
	})

	t.Run("an operator's cancel", func(t *testing.T) {
		t.Parallel()
		var cause error
		var id string
		r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
			if err := CancelJob(context.WithoutCancel(ctx), r.db, id); err != nil {
				return Result{}, Permanent(err)
			}
			<-ctx.Done()
			r.stop()
			cause = context.Cause(ctx)
			return Result{}, ctx.Err()
		}, func(c *RunnerConfig) { c.CooperativeCancel, c.HeartbeatInterval = true, coopHeartbeat })
		id = r.enqueue(t, InsertOpts{}).ID
		r.run(t)
		assert.Equal(t, ErrJobCancelled, cause)
		assert.Equal(t, string(StateCancelled), jobState(t, r.db, id))
		run := onlyRun(t, r.db, id)
		assert.Equal(t, string(OutcomeCancelled), run.Outcome)
		assert.True(t, run.Superseded)
	})
}

// ledgerInterrupt runs the ledger's one job with work, which is given what ends the run.
func ledgerInterrupt(
	t *testing.T, open dbOpener, work func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], stop func()) error,
) *ledgerEnv {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	e := newLedgerEnv(t, open, func(workCtx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		err := work(workCtx, e, job, func() {
			cancel()
			<-workCtx.Done()
		})
		return Result{}, err
	}, InsertOpts{MaxAttempts: 1})
	require.ErrorIs(t, e.runner.Run(ctx), context.Canceled)
	return e
}

func TestInterruptAroundACompleteTx(t *testing.T) {
	t.Parallel()
	interruptedCompletionSuite(t, sqliteOpener)
}

// interruptedCompletionSuite ends a run after a worker completed its job in its own
// transaction, and before.
func interruptedCompletionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("one that committed stands", func(t *testing.T) {
		t.Parallel()
		e := ledgerInterrupt(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], stop func()) error {
			if err := e.postAndComplete(ctx, job, Result{}); err != nil {
				return err
			}
			stop()
			return ctx.Err()
		})
		e.assertCompletedOnce(t)
		assert.EqualValues(t, 1, ledgerRows(t, e.db, e.jobID))
	})

	t.Run("one the end of the run rolled back is handed back", func(t *testing.T) {
		t.Parallel()
		e := ledgerInterrupt(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], stop func()) error {
			tx, err := e.db.Begin(ctx)
			if err != nil {
				return err
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			if err := errors.Join(post(ctx, tx, job), CompleteTx(ctx, tx, job, Result{})); err != nil {
				return err
			}
			stop()
			return tx.Commit(ctx)
		})
		assert.Equal(t, string(StateAvailable), jobState(t, e.db, e.jobID))
		assert.Equal(t, string(OutcomeInterrupted), e.onlyRun(t).Outcome)
		assert.Zero(t, ledgerRows(t, e.db, e.jobID), "the next attempt makes the write")
	})
}

// TestInterruptComesBeforeALostConflict proves an attempt that was interrupted, and whose
// CompleteTx had lost to another transaction, is handed back rather than snoozed. It asks
// settle alone, which knows no database.
func TestInterruptComesBeforeALostConflict(t *testing.T) {
	t.Parallel()
	ctx, interrupt := context.WithCancelCause(t.Context())
	interrupt(ErrInterrupted)
	completion := &txCompletion{}
	completion.conflicted.Store(true)
	res, err := settle(ctx, Result{}, errRetry, completion, func(err error) error { return err })
	assert.Nil(t, res.Snooze)
	plan := planFinalize(RawJob{Attempt: 1, MaxAttempts: 1}, res, err, time.Now())
	assert.Equal(t, OutcomeInterrupted, plan.runOutcome)
	assert.Equal(t, StateAvailable, plan.jobState)
}

// claimHookDriver calls claimed after each claim that took jobs, before the Runner has them.
type claimHookDriver struct {
	Driver

	claimed  func()
	renewals atomic.Int64
}

func (d *claimHookDriver) Dequeue(
	ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]RawJob, error) {
	batch, err := d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
	if len(batch) > 0 {
		d.claimed()
	}
	return batch, err
}

func (d *claimHookDriver) RenewLease(ctx context.Context, jobID, token string, until time.Time) (bool, error) {
	d.renewals.Add(1)
	return d.Driver.RenewLease(ctx, jobID, token, until)
}

func TestClaimThenStopHandsTheBatchBack(t *testing.T) {
	t.Parallel()
	claimThenStopSuite(t, sqliteOpener)
}

// claimThenStopSuite ends a run between a claim and the start of its workers. The jobs are
// handed back without a worker, and none is left on its lease.
func claimThenStopSuite(t *testing.T, open dbOpener) {
	t.Helper()
	// setUp returns a rig whose worker must not run.
	setUp := func(t *testing.T, concurrency int, mutators ...func(*RunnerConfig)) (*interruptRig, *atomic.Int64) {
		t.Helper()
		var entered atomic.Int64
		r := newInterruptRig(t, open(t), DriverOpts{}, func(context.Context, *interruptRig) (Result, error) {
			entered.Add(1)
			return Result{}, nil
		}, append([]func(*RunnerConfig){func(c *RunnerConfig) {
			c.Concurrency = concurrency
			c.Middleware = []Middleware{func(next AttemptFunc) AttemptFunc {
				return func(ctx context.Context, a Attempt) (Result, error) {
					entered.Add(1)
					return next(ctx, a)
				}
			}}
		}}, mutators...)...)
		return r, &entered
	}
	const neverRan = "jobs: attempt interrupted by a shutdown"
	assertNeverStarted := func(t *testing.T, r *interruptRig, entered *atomic.Int64, before ...jobRow) {
		t.Helper()
		for _, job := range before {
			requireHandedBack(t, r.db, job, neverRan)
		}
		assert.Zero(t, entered.Load(), "no worker and no middleware ran")
		claims, starts, finishes, retries := r.obs.snapshot()
		assert.Len(t, claims, 1)
		assert.Empty(t, starts, "nothing started")
		assert.Empty(t, retries)
		require.Len(t, finishes, len(before), "and each attempt is reported")
		for _, ev := range finishes {
			assert.Equal(t, OutcomeInterrupted, ev.Outcome)
			assert.Equal(t, StateAvailable, ev.State)
		}
		assert.Zero(t, countRows(t, r.db, "jobs WHERE lease_token IS NOT NULL"), "no lease is left behind")
		assert.Empty(t, r.logs.recordsFor("jobs: dispatch failed"))
		assert.Empty(t, r.logs.recordsFor("jobs: poll failed"))
	}

	for name, concurrency := range map[string]int{"between the claim and the stub": 1, "of a batch": 3} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hook := &claimHookDriver{}
			r, entered := setUp(t, concurrency, func(c *RunnerConfig) {
				hook.Driver = c.Driver
				c.Driver, c.HeartbeatInterval = hook, time.Nanosecond
			})
			hook.claimed = func() { r.stop() }
			var before []jobRow
			for range concurrency {
				before = append(before, r.enqueue(t, InsertOpts{MaxAttempts: 2}))
			}
			r.run(t)
			assertNeverStarted(t, r, entered, before...)
			assert.Zero(t, hook.renewals.Load(), "no heartbeat ran")
		})
	}

	t.Run("in a step", func(t *testing.T) {
		t.Parallel()
		hook := &claimHookDriver{}
		r, entered := setUp(t, 1, func(c *RunnerConfig) {
			hook.Driver = c.Driver
			c.Driver = hook
		})
		hook.claimed = func() { r.stop() }
		job := r.enqueue(t, InsertOpts{MaxAttempts: 2})
		r.step(t, t.Context())
		assertNeverStarted(t, r, entered, job)
	})

	claim := map[Dialect]string{DialectSQLite: "UPDATE jobs SET state = 'running'", DialectPostgres: "WITH claimed AS"}
	for name, prefix := range map[string]map[Dialect]string{
		"during the claim":    claim,
		"during the run stub": {DialectSQLite: "INSERT INTO job_runs", DialectPostgres: "INSERT INTO job_runs"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, entered := setUp(t, 1)
			job := r.enqueue(t, InsertOpts{MaxAttempts: 2})
			hookStatements(t, r.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if strings.HasPrefix(normalizeSQL(query), prefix[dialectOf(r.db)]) {
					r.stop()
				}
				return nil
			}})
			r.run(t)
			assertNeverStarted(t, r, entered, job)
		})
	}

	t.Run("while the kind's list is written", func(t *testing.T) {
		t.Parallel()
		reg := workerRegistry(listWorker{
			kind: exportKind, defaults: InsertOpts{OnEnd: []Continuation{{On: EndAny, Kind: "after", Queue: "after"}}},
		})
		r, entered := setUp(t, 1, func(c *RunnerConfig) { c.Registry = reg })
		job := r.enqueue(t, InsertOpts{MaxAttempts: 2})
		require.Empty(t, job.OnEnd, "the insert didn't know the worker")
		hookStatements(t, r.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(normalizeSQL(query), "UPDATE jobs SET on_end") {
				r.stop()
			}
			return nil
		}})
		r.run(t)
		assertNeverStarted(t, r, entered, job)
		assert.NotEmpty(t, loadJob(t, r.db, job.ID).OnEnd)
	})

	t.Run("of a kind nobody registers", func(t *testing.T) {
		t.Parallel()
		hook := &claimHookDriver{}
		r, _ := setUp(t, 1, func(c *RunnerConfig) {
			hook.Driver = c.Driver
			c.Driver = hook
		})
		hook.claimed = func() { r.stop() }
		id, err := Enqueue(t.Context(), NewClient(r.db), orphanKind, nil, InsertOpts{})
		require.NoError(t, err)
		r.run(t)
		assert.Equal(t, string(StateScheduled), jobState(t, r.db, id), "it is deferred as ever")
		requireDeferralRun(t, onlyRun(t, r.db, id))
	})
}

func TestAJobWhoseWorkerNeverStartedIsFree(t *testing.T) {
	t.Parallel()
	neverStartedSuite(t, sqliteOpener)
}

// neverStartedSuite ends runs between a claim and its worker's start, for jobs that have no
// free interruption left. Nothing ran, so nothing is spent, and nothing counts.
func neverStartedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	// setUp returns a rig whose run ends as the run stub is written, a while before the
	// attempt is recorded.
	setUp := func(t *testing.T, limit int) (*interruptRig, *clock.SimulatedClock, *atomic.Bool) {
		t.Helper()
		clk := clock.NewSimulatedClock(hotPathClock())
		r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: limit}, func(ctx context.Context, r *interruptRig) (Result, error) {
			clk.Advance(time.Second)
			return stopAndReturn(ctx, r)
		})
		early := &atomic.Bool{}
		hookStatements(t, r.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if early.Load() && strings.HasPrefix(normalizeSQL(query), "INSERT INTO job_runs") {
				clk.Advance(3 * time.Second)
				r.stop()
			}
			return nil
		}})
		return r, clk, early
	}
	enqueue := func(t *testing.T, ctx context.Context, r *interruptRig) string {
		t.Helper()
		id, err := Enqueue(ctx, NewClient(r.db), exportKind, nil, InsertOpts{MaxAttempts: 1})
		require.NoError(t, err)
		return id
	}

	t.Run("with none free", func(t *testing.T) {
		t.Parallel()
		r, clk, early := setUp(t, -1)
		early.Store(true)
		ctx := clockCtx(t.Context(), clk)
		id := enqueue(t, ctx, r)
		before := loadJob(t, r.db, id)
		log := logBinds(t, r.db)
		r.step(t, ctx)

		requireHandedBack(t, r.db, before, "jobs: attempt interrupted by a shutdown")
		assert.False(t, slices.ContainsFunc(log.take(), func(s boundStatement) bool {
			return strings.Contains(s.query, "count(*) FROM job_runs")
		}), "there is nothing to count")
		run := onlyRun(t, r.db, id)
		require.NotNil(t, run.DurationMs)
		assert.Zero(t, *run.DurationMs, "it ran for no time")
		assert.Equal(t, 3*time.Second, run.FinishedAt.Sub(run.StartedAt), "and finished when it was recorded")
		_, _, finishes, _ := r.obs.snapshot()
		require.Len(t, finishes, 1)
		assert.Zero(t, finishes[0].Duration)
	})

	t.Run("before one that ran", func(t *testing.T) {
		t.Parallel()
		r, clk, early := setUp(t, 1)
		ctx := clockCtx(t.Context(), clk)
		id := enqueue(t, ctx, r)
		early.Store(true)
		for range 3 {
			r.step(t, ctx)
			require.Equal(t, string(StateAvailable), jobState(t, r.db, id))
		}
		early.Store(false)
		r.step(t, ctx)
		require.Equal(t, string(StateAvailable), jobState(t, r.db, id), "the first that ran is the one that is free")
		early.Store(true)
		r.step(t, ctx)
		require.Equal(t, string(StateAvailable), jobState(t, r.db, id), "and one that didn't is free after that too")
		early.Store(false)
		r.step(t, ctx)
		assert.Equal(t, string(StateDiscarded), jobState(t, r.db, id), "the second that ran spends the last attempt")
	})
}

func TestInterruptAtTheInstantOfTheDeadline(t *testing.T) {
	t.Parallel()
	deadlineInstantSuite(t, sqliteOpener)
}

// passedDeadline is a context whose deadline has passed, though it has not ended.
type passedDeadline struct{ context.Context } //nolint:containedctx // the context under test

func (passedDeadline) Deadline() (time.Time, bool) { return time.Now().Add(-time.Microsecond), true }

// deadlineInstantSuite has a worker return the error of a connection that had its deadline
// from the context's, before the context itself has ended. The context ends a moment later,
// as any does. One that goes on past its deadline has not ended, and its attempts fail.
func deadlineInstantSuite(t *testing.T, open dbOpener) {
	t.Helper()
	var told RunOutcome
	var end context.CancelFunc
	r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, _ *interruptRig) (Result, error) {
		if end != nil {
			time.AfterFunc(5*time.Millisecond, end)
		}
		return Result{}, errors.Join(ctx.Err(), errors.New("read tcp: i/o timeout"))
	}, func(c *RunnerConfig) {
		c.Middleware = []Middleware{func(next AttemptFunc) AttemptFunc {
			return func(ctx context.Context, a Attempt) (Result, error) {
				res, err := next(ctx, a)
				told, _ = a.Outcome(ctx, res, err)
				return res, err
			}
		}}
	})
	job := r.enqueue(t, InsertOpts{MaxAttempts: 1})
	var ending context.Context
	ending, end = context.WithCancel(t.Context())
	defer end()
	_, ran, err := StepRunner(passedDeadline{ending}, r.runner)
	require.NoError(t, err)
	require.True(t, ran)
	requireHandedBack(t, r.db, job, "jobs: attempt interrupted by a shutdown: read tcp: i/o timeout")
	assert.Equal(t, OutcomeInterrupted, told, "a middleware is told the same")

	end = nil
	_, ran, err = StepRunner(passedDeadline{t.Context()}, r.runner)
	require.NoError(t, err)
	require.True(t, ran)
	assert.Equal(t, string(StateDiscarded), jobState(t, r.db, job.ID), "the run goes on, so its last attempt failed")
	assert.Equal(t, OutcomeError, told)
}

// TestAConnectionTimesOutWithTheRun gives a worker's connection the deadline of its context,
// as clients do, so that the two pass at one moment. It runs in a bubble, where they do so
// exactly, and many times, since either may come first. A bubble can't hold a connection to
// PostgreSQL; deadlineInstantSuite has the case there.
func TestAConnectionTimesOutWithTheRun(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		r := f.runner(t, func(ctx context.Context, _ *Job[busyArgs]) (Result, error) {
			near, far := net.Pipe()
			defer func() { _, _ = near.Close(), far.Close() }()
			deadline, _ := ctx.Deadline()
			if err := near.SetReadDeadline(deadline); err != nil {
				return Result{}, Permanent(err)
			}
			_, err := near.Read(make([]byte, 1))
			return Result{}, errors.New(err.Error())
		})
		const runs = 9 // one less than are free
		for range runs {
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			require.ErrorIs(t, r.RunUntilIdle(ctx), context.DeadlineExceeded)
			cancel()
		}
		for _, run := range runsOf(t, f.db, id) {
			assert.Equal(t, string(OutcomeInterrupted), run.Outcome, "attempt %d: %s", run.Attempt, deref(run.ErrorMessage))
		}
		assert.Len(t, runsOf(t, f.db, id), runs)
	})
}

func TestTheOutermostVerdictCounts(t *testing.T) {
	t.Parallel()
	nestedVerdictSuite(t, sqliteOpener)
}

// nestedVerdictSuite has a worker return an error that wraps the verdict on another job, as
// one does that runs jobs itself and passes on what its Observer was told (FinishEvent.Err).
func nestedVerdictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	others := func(err error) error { return fmt.Errorf("the nightly export: %w", err) }
	interrupted := &interruptedError{cause: errRetry, retryDelay: time.Hour}
	failed := &classifiedError{cause: errRetry, class: ErrorPermanent, retryDelay: time.Hour}
	for name, tc := range map[string]struct {
		stops   bool // the worker's own run ends
		output  any
		limit   int
		err     error
		state   JobState
		outcome RunOutcome
		class   ErrorClass
	}{
		"another's interruption": {
			err: others(interrupted), state: StateRetryable, outcome: OutcomeError, class: ErrorTransient,
		},
		"another's interruption, as permanent": {
			err: Permanent(others(interrupted)), state: StateDiscarded, outcome: OutcomeError, class: ErrorPermanent,
		},
		"another's interruption, and a result that can't be stored": {
			err: others(interrupted), output: func() {}, state: StateRetryable, outcome: OutcomeError, class: ErrorTransient,
		},
		"another's failure, when interrupted": {
			stops: true, err: others(failed), state: StateAvailable, outcome: OutcomeInterrupted,
		},
		"another's failure, when interrupted with a result that can't be stored": {
			stops: true, err: others(failed), output: func() {}, state: StateAvailable, outcome: OutcomeInterrupted,
		},
		"another's interruption, when that spends an attempt": {
			stops: true, limit: -1, err: others(interrupted), state: StateRetryable, outcome: OutcomeInterrupted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: tc.limit}, func(ctx context.Context, r *interruptRig) (Result, error) {
				if tc.stops {
					r.interrupt(ctx)
				}
				return Result{Output: tc.output}, tc.err
			})
			job := r.enqueue(t, InsertOpts{MaxAttempts: 5})
			before := time.Now()
			r.step(t, t.Context())
			run := onlyRun(t, r.db, job.ID)
			assert.Equal(t, string(tc.outcome), run.Outcome)
			assert.Equal(t, string(tc.class), deref(run.ErrorClass))
			assert.Equal(t, string(tc.state), jobState(t, r.db, job.ID))
			if tc.state == StateRetryable {
				assert.Less(t, loadJob(t, r.db, job.ID).ScheduledAt.Sub(before), 30*time.Minute, "the wait is this job's own")
			}
		})
	}
}

// loopEnded waits until the loop of a run of r on hub has returned.
func (r *interruptRig) loopEnded(t *testing.T, hub *Wakeups) {
	t.Helper()
	require.Eventually(t, func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return len(hub.subs[defaultQueue]) == 0
	}, coopHung, time.Millisecond, "the loop goes on")
}

func TestAFailureToRecordIsReportedByItsOwnRun(t *testing.T) {
	t.Parallel()
	lateDispatchErrorSuite(t, sqliteOpener)
}

// lateDispatchErrorSuite fails the finalize of an attempt that is still running when the loop
// of its run has returned. That run reports it, and no later one.
func lateDispatchErrorSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, run := range map[string]func(ctx context.Context, r *Runner) error{
		"Run":          func(ctx context.Context, r *Runner) error { return r.Run(ctx) },
		"RunUntilIdle": func(ctx context.Context, r *Runner) error { return r.RunUntilIdle(ctx) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			started, release, hub := make(chan struct{}, 1), make(chan struct{}), NewWakeups()
			var again atomic.Bool
			r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, _ *interruptRig) (Result, error) {
				if again.Load() {
					return Result{}, nil
				}
				started <- struct{}{}
				<-release
				return Result{}, ctx.Err()
			}, func(c *RunnerConfig) { c.Concurrency, c.Wakeups = 2, hub })
			outage := errors.New("connection reset")
			hookStatements(t, r.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if query == runStartedSQL && !again.Load() {
					return outage
				}
				return nil
			}})
			job := r.enqueue(t, InsertOpts{})
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			done := make(chan error, 1)
			go func() { done <- run(ctx, r.runner) }()
			await(t, started, "the worker didn't start")
			stop()
			r.loopEnded(t, hub)
			close(release)
			require.ErrorIs(t, await(t, done, "the run didn't return"), context.Canceled)

			failed := r.logs.recordsFor("jobs: dispatch failed")
			require.Len(t, failed, 1, "nothing else says that the job is left on its lease")
			assert.Equal(t, slog.LevelError, failed[0].level)
			assert.Contains(t, failed[0].attrs["error"].String(), "connection reset")
			assert.Equal(t, string(StateRunning), jobState(t, r.db, job.ID))

			again.Store(true)
			_, err := r.runner.cfg.Driver.Sweep(t.Context(), time.Now().Add(time.Hour))
			require.NoError(t, err)
			require.NoError(t, r.runner.RunUntilIdle(t.Context()), "the next run has nothing to do with it")
			assert.Equal(t, string(StateSucceeded), jobState(t, r.db, job.ID))
			assert.Len(t, r.logs.recordsFor("jobs: dispatch failed"), 1)
		})
	}

	t.Run("RunUntilIdle that would have succeeded", func(t *testing.T) {
		t.Parallel()
		r := newInterruptRig(t, open(t), DriverOpts{}, stopAndReturn)
		left := errors.New("left by an attempt")
		hookStatements(t, r.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(normalizeSQL(query), pendingCountPrefix) {
				r.runner.pool.errs.add(left)
			}
			return nil
		}})
		require.ErrorIs(t, r.runner.RunUntilIdle(t.Context()), left, "it promised that nothing was left")
		assert.Empty(t, r.logs.recordsFor("jobs: dispatch failed"), "and it is said once")
	})
}

// TestNoClaimIsSentAfterTheRunHasEnded ends a run while its limiter is asked: the grant and
// the slots go back, and nothing is claimed. Nothing in it depends on the database.
func TestNoClaimIsSentAfterTheRunHasEnded(t *testing.T) {
	t.Parallel()
	for name, failing := range map[string]bool{"a grant": false, "a limiter that fails open": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			lim := &countingLimiter{next: func(resource string, n int) (Grant, error) {
				stop()
				if failing {
					return Grant{}, errors.New("limiter down")
				}
				return Grant{Resource: resource, N: n, Token: ids.NewID()}, nil
			}}
			d := newPoolDriver(5)
			reg := NewRegistry()
			Register(reg, &peakWorker{})
			r := newGatedRunner(t, RunnerConfig{Driver: d, Registry: reg, Limiter: lim, Concurrency: 3})
			require.ErrorIs(t, r.Run(ctx), context.Canceled)
			assert.Empty(t, d.claimLimits(), "no claim was sent")
			assert.Zero(t, lim.inFlight(), "every permit went back")
			free, err := r.pool.reserve(t.Context(), 3)
			require.NoError(t, err)
			assert.Equal(t, 3, free, "and every slot")
		})
	}

	t.Run("a step", func(t *testing.T) {
		t.Parallel()
		r := newInterruptRig(t, newDB(t), DriverOpts{}, stopAndReturn)
		job := r.enqueue(t, InsertOpts{})
		ctx, stop := context.WithCancel(t.Context())
		sent := loseStatements(t, r.db, "UPDATE jobs SET", 0, nil)
		require.NoError(t, r.runner.checkSchema(ctx))
		stop()
		_, ran, err := StepRunner(ctx, r.runner)
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, ran)
		ran, err = StepRunnerJob(ctx, r.runner, job.ID)
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, ran)
		assert.Zero(t, sent.Load())
	})
}

func TestInterruptReturnsThePermits(t *testing.T) {
	t.Parallel()
	interruptedPermitsSuite(t, sqliteOpener)
}

// interruptedPermitsSuite interrupts gated jobs, running and just claimed.
func interruptedPermitsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, beforeTheStart := range map[string]bool{"while they run": false, "before they start": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const jobs = 3
			lim, started, hook := &countingLimiter{next: grantAll()}, make(chan struct{}, jobs), &claimHookDriver{}
			r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, _ *interruptRig) (Result, error) {
				started <- struct{}{}
				<-ctx.Done()
				return Result{}, ctx.Err()
			}, func(c *RunnerConfig) {
				c.Concurrency, c.Limiter, c.Resource = jobs, lim, "provider:pdf"
				hook.Driver = c.Driver
				c.Driver = hook
			})
			for range jobs {
				r.enqueue(t, InsertOpts{})
			}
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			hook.claimed = func() {
				if beforeTheStart {
					stop()
				}
			}
			done := make(chan error, 1)
			go func() { done <- r.runner.Run(ctx) }()
			if !beforeTheStart {
				for range jobs {
					await(t, started, "a worker didn't start")
				}
				stop()
			}
			require.ErrorIs(t, await(t, done, "Run didn't return"), context.Canceled)
			assert.GreaterOrEqual(t, lim.grantedCount(), jobs)
			assert.Zero(t, lim.inFlight(), "every permit went back")
			assert.EqualValues(t, jobs, countRows(t, r.db, "jobs WHERE state = 'available'"))
		})
	}
}

func TestInterruptionsPastTheCapSpendAttempts(t *testing.T) {
	t.Parallel()
	interruptCapSuite(t, sqliteOpener)
}

// interruptCapSuite interrupts one job again and again, each time after a second of work,
// until it ends.
func interruptCapSuite(t *testing.T, open dbOpener) {
	t.Helper()
	clk := clock.NewSimulatedClock(hotPathClock())
	ctx := clockCtx(t.Context(), clk)
	r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: 2}, func(ctx context.Context, r *interruptRig) (Result, error) {
		clk.Advance(time.Second)
		return stopAndReturn(ctx, r)
	})
	id, err := Enqueue(ctx, NewClient(r.db), exportKind, nil, InsertOpts{
		MaxAttempts: 3, OnEnd: []Continuation{
			{On: EndFailure, Kind: "cleanup", Queue: "after"}, {On: EndSuccess, Kind: "publish", Queue: "after"},
		},
	})
	require.NoError(t, err)

	states := []JobState{StateAvailable, StateAvailable, StateRetryable, StateRetryable, StateDiscarded}
	budgets := []int{4, 5, 5, 5, 5} // each free run raises it by one
	for i, want := range states {
		due := loadJob(t, r.db, id).ScheduledAt
		clk.Set(due)
		r.step(t, ctx)
		job := loadJob(t, r.db, id)
		require.Equal(t, string(want), job.State, "after run %d", i+1)
		assert.Nil(t, job.LeaseToken)
		assert.Equal(t, i+1, job.Attempt)
		assert.Equal(t, budgets[i], job.MaxAttempts, "after run %d", i+1)
		if want == StateRetryable {
			assert.Greater(t, job.ScheduledAt, due, "a spent one waits as a failure does")
		} else {
			assert.True(t, job.ScheduledAt.Equal(due))
		}
		if want != StateDiscarded {
			assert.Empty(t, followersOf(t, r.db, id), "the job has not ended")
		}
	}
	job := loadJob(t, r.db, id)
	require.NotNil(t, job.FinalizedAt)

	runs := runsOf(t, r.db, id)
	require.Len(t, runs, len(states))
	for i, run := range runs {
		assertInterrupted(t, run, states[i], interruptedAttemptText)
	}
	_, _, finishes, retries := r.obs.snapshot()
	for i, ev := range finishes {
		assert.Equal(t, OutcomeInterrupted, ev.Outcome)
		assert.Equal(t, states[i], ev.State)
		assert.Empty(t, ev.ErrorClass)
	}
	require.Len(t, retries, 2, "only an attempt that was spent is a retry")
	assert.Positive(t, retries[0].Delay)
	assert.Empty(t, retries[0].ErrorClass)

	followers := followersOf(t, r.db, id)
	require.Len(t, followers, 1)
	assert.Equal(t, "cleanup", followers[0].Kind)
	ended := mustEnded(t, followers[0])
	assert.Equal(t, ReasonInterrupted, ended.Reason)
	assert.Equal(t, StateDiscarded, ended.State)
	assert.Equal(t, interruptedAttemptText, ended.Error)
	assert.Empty(t, ended.ErrorClass)
	assert.False(t, ended.AttemptMayRun, "the worker has returned")
}

func TestFreeInterruptionsAreTen(t *testing.T) {
	t.Parallel()
	defaultCapSuite(t, sqliteOpener)
}

// defaultCapSuite interrupts a job that has been interrupted before, with each limit.
func defaultCapSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		limit, before int
		superseded    int
		unstarted     int
		want          JobState
	}{
		"the tenth time, by default":                {before: 9, want: StateAvailable},
		"the eleventh time, by default":             {before: 10, want: StateRetryable},
		"the first time, with none free":            {limit: -1, want: StateRetryable},
		"after one that had lost its claim, of one": {limit: 1, superseded: 3, want: StateAvailable},
		"after three that ran for no time, of one":  {limit: 1, unstarted: 3, want: StateAvailable},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: tc.limit}, stopAndReturn)
			job := r.enqueue(t, InsertOpts{MaxAttempts: 25})
			other := r.enqueue(t, InsertOpts{Queue: "elsewhere"})
			ran, never := 1, 0
			for i := range tc.before + tc.superseded {
				insertRun(t, r.db, jobRunRow{
					JobID: job.ID, Attempt: 100 + i, ExecutorID: "exec", Outcome: string(OutcomeInterrupted),
					DurationMs: &ran, Superseded: i >= tc.before,
				})
				insertRun(t, r.db, jobRunRow{
					JobID: job.ID, Attempt: 200 + i, ExecutorID: "exec", Outcome: string(OutcomeError), DurationMs: &ran,
				})
				insertRun(t, r.db, jobRunRow{
					JobID: other.ID, Attempt: i + 1, ExecutorID: "exec", Outcome: string(OutcomeInterrupted), DurationMs: &ran,
				})
			}
			for i := range tc.unstarted {
				insertRun(t, r.db, jobRunRow{
					JobID: job.ID, Attempt: 300 + i, ExecutorID: "exec", Outcome: string(OutcomeInterrupted), DurationMs: &never,
				})
			}
			r.run(t)
			assert.Equal(t, string(tc.want), jobState(t, r.db, job.ID))
		})
	}
}

// pacedWorker is a worker that chooses its retry delay, and classifies its errors.
type pacedWorker struct {
	stampTestWorker

	delay      time.Duration
	asked      func(err error)
	classified *atomic.Int64
}

func (w pacedWorker) NextRetry(err error, _ int) time.Duration {
	w.asked(err)
	return w.delay
}

func (w pacedWorker) Classify(error) ErrorClass {
	w.classified.Add(1)
	return ErrorPermanent
}

func TestSpentInterruptionWaitsAsTheWorkerSays(t *testing.T) {
	t.Parallel()
	spentDelaySuite(t, sqliteOpener)
}

// spentDelaySuite interrupts a worker that has a Retryable and a Classifier.
func spentDelaySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	now := hotPathClock()
	ctx, stop := context.WithCancel(clockCtx(t.Context(), clock.NewFixedClock(now)))
	defer stop()
	errCut := errors.New("connection reset")
	var asked []error
	var classified atomic.Int64
	reg := NewRegistry()
	Register(reg, pacedWorker{
		stampTestWorker: stampTestWorker{kind: exportKind, fn: func(ctx context.Context, _ *Job[json.RawMessage]) (Result, error) {
			stop()
			<-ctx.Done()
			return Result{}, errCut
		}},
		delay: 7 * time.Minute, classified: &classified, asked: func(err error) { asked = append(asked, err) },
	})
	r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Driver = driverWith(t, db, DriverOpts{MaxInterruptions: -1}) })
	id, err := Enqueue(ctx, NewClient(db), exportKind, nil, InsertOpts{})
	require.NoError(t, err)
	_, _, err = StepRunner(ctx, r)
	require.NoError(t, err)

	job := loadJob(t, db, id)
	assert.Equal(t, string(StateRetryable), job.State)
	assert.True(t, job.ScheduledAt.Equal(now.Add(7*time.Minute)), "due at %v", job.ScheduledAt)
	assert.Equal(t, []error{errCut}, asked, "NextRetry is given the worker's own error")
	assert.Zero(t, classified.Load(), "there is no failure to classify")
	assertInterrupted(t, onlyRun(t, db, id), StateRetryable, "jobs: attempt interrupted by a shutdown: connection reset")
}

func TestInterruptAfterALostClaimChangesNothing(t *testing.T) {
	t.Parallel()
	lostClaimInterruptSuite(t, sqliteOpener)
}

// lostClaimInterruptSuite interrupts an attempt whose job another one holds by then, and
// one whose job was cancelled.
func lostClaimInterruptSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("claimed again", func(t *testing.T) {
		t.Parallel()
		var second RawJob
		var held jobRow
		r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: 1}, func(ctx context.Context, r *interruptRig) (Result, error) {
			d := r.runner.cfg.Driver
			if n, err := d.Sweep(context.WithoutCancel(ctx), time.Now().Add(time.Hour)); err != nil || n != 1 {
				return Result{}, Permanent(fmt.Errorf("swept %d: %w", n, err))
			}
			batch, err := d.Dequeue(context.WithoutCancel(ctx), []string{defaultQueue}, AnyClass, true, 1, time.Hour)
			if err != nil || len(batch) != 1 {
				return Result{}, Permanent(fmt.Errorf("claimed %d: %w", len(batch), err))
			}
			second = batch[0]
			held = loadJob(t, r.db, second.ID)
			return stopAndReturn(ctx, r)
		})
		id := r.enqueue(t, InsertOpts{}).ID
		r.run(t)

		require.Equal(t, id, second.ID)
		assert.Equal(t, held, loadJob(t, r.db, id), "the second claim is untouched")
		run := onlyRun(t, r.db, id)
		assert.Equal(t, string(OutcomeInterrupted), run.Outcome)
		assert.True(t, run.Superseded)
		assert.Equal(t, string(StateAvailable), deref(run.JobState), "what the sweep recorded")
		_, _, finishes, _ := r.obs.snapshot()
		assert.Empty(t, finishes)
		require.Len(t, r.obs.snapshotSupersedes(), 1)
		assert.Equal(t, StateRunning, r.obs.snapshotSupersedes()[0].State)

		out := finalizeJob(t, r.runner.cfg.Driver, t.Context(), second, Result{}, &interruptedError{cause: context.Canceled})
		assert.Equal(t, StateAvailable, out.State, "the one that lost its claim used nothing of the limit")
	})

	t.Run("cancelled", func(t *testing.T) {
		t.Parallel()
		var id string
		r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
			if err := CancelJob(context.WithoutCancel(ctx), r.db, id); err != nil {
				return Result{}, Permanent(err)
			}
			return stopAndReturn(ctx, r)
		})
		id = r.enqueue(t, InsertOpts{MaxAttempts: 5}).ID
		r.run(t)
		job := loadJob(t, r.db, id)
		assert.Equal(t, string(StateCancelled), job.State)
		assert.Equal(t, 5, job.MaxAttempts)
		assert.True(t, onlyRun(t, r.db, id).Superseded)
	})
}

func TestInterruptedFinalizeReturnsWhatItWrote(t *testing.T) {
	t.Parallel()
	interruptedOutcomeSuite(t, sqliteOpener)
}

// interruptedOutcomeSuite compares what a finalize of an interruption returns with the rows,
// called by the Runner, when the database's clock may decide, and by anyone else.
func interruptedOutcomeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		limit, maxAttempts int
		state              JobState
	}{
		"handed back":            {maxAttempts: 1, state: StateAvailable},
		"an attempt spent":       {limit: -1, maxAttempts: 2, state: StateRetryable},
		"the last attempt spent": {limit: -1, maxAttempts: 1, state: StateDiscarded},
	} {
		for _, byRunner := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, by the runner %t", name, byRunner), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				d := driverWith(t, db, DriverOpts{MaxInterruptions: tc.limit})
				id := insertDueJob(t, db, tc.maxAttempts)
				before := loadJob(t, db, id)
				raw, runID := crashAttempt(t, t.Context(), d, defaultQueue)
				ctx := t.Context()
				if byRunner {
					ctx = withRuntimeCall(ctx, &runtimeCall{started: time.Now()})
				}
				verdict := &interruptedError{cause: errRetry, retryDelay: time.Hour}
				finished := time.Now()
				out, err := d.Finalize(ctx, raw, runID, Result{}, verdict, finished)
				require.NoError(t, err)

				job, run := loadJob(t, db, id), loadRun(t, db, runID)
				assert.Equal(t, tc.state, out.State)
				assert.Equal(t, string(out.State), job.State)
				assert.Equal(t, string(out.State), deref(run.JobState))
				assert.Equal(t, OutcomeInterrupted, out.RunOutcome)
				assert.Equal(t, string(out.RunOutcome), run.Outcome)
				assert.Empty(t, out.ErrorClass)
				assert.Nil(t, run.ErrorClass)
				if tc.state != StateRetryable {
					assert.Nil(t, out.ScheduledAt)
					assert.True(t, before.ScheduledAt.Equal(job.ScheduledAt), "its due time doesn't move")
					return
				}
				require.NotNil(t, out.ScheduledAt)
				assert.WithinDuration(t, job.ScheduledAt, *out.ScheduledAt, time.Microsecond)
				assert.WithinDuration(t, finished.Add(time.Hour), job.ScheduledAt, time.Minute)
			})
		}
	}
}

func TestInterruptWakesTheQueue(t *testing.T) {
	t.Parallel()
	interruptWakeSuite(t, sqliteOpener)
}

// interruptWakeSuite watches a hub while a job is interrupted: another runner should claim
// the job at once, when there is something to claim.
func interruptWakeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		limit int
		woken bool
	}{
		"handed back":      {woken: true},
		"an attempt spent": {limit: -1},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			hub := NewWakeups()
			r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: tc.limit}, stopAndReturn,
				func(c *RunnerConfig) { c.Wakeups = hub })
			r.enqueue(t, InsertOpts{Queue: "periodic"})
			sub, other := hub.subscribe([]string{"periodic"}), hub.subscribe([]string{"default"})
			defer sub.cancel()
			defer other.cancel()
			wake, elsewhere := sub.channel(), other.channel()
			r.run(t)
			assert.Equal(t, tc.woken, woken(wake))
			assert.False(t, woken(elsewhere), "only the job's own queue")
		})
	}
}

func TestInterruptedJobIsRunByAnotherRunner(t *testing.T) {
	t.Parallel()
	interruptedHandOverSuite(t, sqliteOpener)
}

// interruptedHandOverSuite stops a runner beside one that waits for work on the same hub,
// with no sweep, and long before that one polls again.
func interruptedHandOverSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, hub, started := open(t), NewWakeups(), make(chan struct{}, 1)
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: wakeArgs{}.Kind(), fn: func(ctx context.Context, _ *Job[json.RawMessage]) (Result, error) {
		started <- struct{}{}
		<-ctx.Done()
		return Result{}, ctx.Err()
	}})
	first := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Wakeups = hub })
	id, err := Insert(t.Context(), NewClient(db), wakeArgs{}, InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- first.Run(ctx) }()
	await(t, started, "the first runner didn't start the job")

	ran := startWakeRunner(t, db, driverForTest(t, db), hub, defaultQueue)
	stop()
	awaitRun(t, ran, id, 15*time.Second)
	require.ErrorIs(t, await(t, done, "the first runner didn't return"), context.Canceled)
}

func TestInterruptedFinalizeCountsAgainAfterAConflict(t *testing.T) {
	t.Parallel()
	interruptedRetrySuite(t, sqliteOpener)
}

// interruptedRetrySuite fails the first finalize of an interruption with a conflict, and has
// the limit spent before the second.
func interruptedRetrySuite(t *testing.T, open dbOpener) {
	t.Helper()
	r := newInterruptRig(t, open(t), DriverOpts{MaxInterruptions: 1}, stopAndReturn)
	job := r.enqueue(t, InsertOpts{MaxAttempts: 5})
	outside := r.db.session()
	var failed, spent atomic.Bool
	hookStatements(t, r.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		switch {
		case strings.HasPrefix(normalizeSQL(query), "UPDATE jobs SET lease_token") && !failed.Swap(true):
			return sqlStateError("40001")
		case query == "BEGIN" && failed.Load() && !spent.Swap(true):
			ran := 1
			insertRun(t, outside, jobRunRow{
				JobID: job.ID, Attempt: 9, ExecutorID: "exec", Outcome: string(OutcomeInterrupted), DurationMs: &ran,
			})
		}
		return nil
	}})
	r.run(t)
	require.True(t, spent.Load(), "the finalize was sent again")
	assert.Equal(t, string(StateRetryable), jobState(t, r.db, job.ID))
	runs := runsOf(t, r.db, job.ID)
	require.Len(t, runs, 2)
	assertInterrupted(t, runs[0], StateRetryable, interruptedAttemptText)
	_, _, finishes, _ := r.obs.snapshot()
	require.Len(t, finishes, 1)
	assert.Equal(t, StateRetryable, finishes[0].State)
}

func TestInterruptWithAResultThatCannotBeStored(t *testing.T) {
	t.Parallel()
	interruptedRefusalSuite(t, sqliteOpener)
}

// interruptedRefusalSuite interrupts a worker that returns an output no row can hold.
func interruptedRefusalSuite(t *testing.T, open dbOpener) {
	t.Helper()
	r := newInterruptRig(t, open(t), DriverOpts{}, func(ctx context.Context, r *interruptRig) (Result, error) {
		r.interrupt(ctx)
		return Result{Output: func() {}, CostMicros: 12}, ctx.Err()
	})
	job := r.enqueue(t, InsertOpts{MaxAttempts: 1})
	r.run(t)
	requireHandedBack(t, r.db, job, interruptedAttemptText+
		" (its result was not stored: jobs: finalize: jobs: marshal output: json: unsupported type: func())")
}

// TestInterruptedErrorSaysItOnce proves the text of an interruption doesn't repeat itself
// for a worker that returns the cause of its context. It is the text alone, on any database.
func TestInterruptedErrorSaysItOnce(t *testing.T) {
	t.Parallel()
	const itself = "jobs: attempt interrupted by a shutdown"
	for _, tc := range []struct {
		cause error
		want  string
	}{
		{ErrInterrupted, itself},
		{fmt.Errorf("%w: page 3", ErrInterrupted), itself + ": page 3"},
		{context.Canceled, itself + ": context canceled"},
		{errors.New("signal: killed"), itself + ": signal: killed"},
		// What net/http makes of a request whose context ended for a cause.
		{fmt.Errorf(`Get "https://example.com": %w`, ErrInterrupted), itself + `: Get "https://example.com"`},
		// And of one whose run ended with a cause of the host's, such as a signal's.
		{
			fmt.Errorf(`Get "https://example.com": %w: terminated signal received`, ErrInterrupted),
			itself + `: Get "https://example.com": terminated signal received`,
		},
	} {
		err := &interruptedError{cause: tc.cause}
		require.EqualError(t, err, tc.want)
		require.ErrorIs(t, err, ErrInterrupted)
		require.ErrorIs(t, err, tc.cause)
	}
}

// insertDueJob inserts a job of the rig's kind that has been due for a minute, by the
// database's clock too, and returns its id.
func insertDueJob(t *testing.T, db Executor, maxAttempts int) string {
	t.Helper()
	return insertJob(t, db, jobRow{
		Kind: exportKind, MaxAttempts: maxAttempts, ScheduledAt: time.Now().Add(-time.Minute),
	}).ID
}

// earlierInterruptions returns the read of a job's earlier interruptions, as the finalize of
// one sends it.
func earlierInterruptions(t *testing.T, db *testDB, d Driver, raw RawJob, runID string) boundStatement {
	t.Helper()
	log := logBinds(t, db)
	_, err := d.Finalize(t.Context(), raw, runID, Result{}, &interruptedError{cause: context.Canceled}, time.Now())
	require.NoError(t, err)
	reads := slices.DeleteFunc(log.take(), func(s boundStatement) bool { return !strings.Contains(s.query, "count(*) FROM job_runs") })
	require.Len(t, reads, 1)
	return reads[0]
}

// TestInterruptionsAreCountedByTheJobsKey proves the count reads one job's runs, and no
// table of them.
func TestInterruptionsAreCountedByTheJobsKey(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := driverForTest(t, db)
	insertDueJob(t, db, 1)
	raw, runID := crashAttempt(t, t.Context(), d, defaultQueue)
	read := earlierInterruptions(t, db, d, raw, runID)
	assert.Equal(t, "SEARCH job_runs USING INDEX job_runs_job_attempt (job_id=?)\n", sqlitePlan(t, db, read.query, read.args...))
}
