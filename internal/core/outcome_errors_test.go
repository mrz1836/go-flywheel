package core

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

var errOutcomeBoom = errors.New("boom: the upstream said no")

type outcomeArgs struct{ V string }

func (outcomeArgs) Kind() string { return "test.outcome" }

// outcomeChildArgs is the child kind of the barrier tests.
type outcomeChildArgs struct{ V string }

func (outcomeChildArgs) Kind() string { return "child" }

// outcomeWorker returns whatever its fn says, and counts its calls.
type outcomeWorker struct {
	fn    func() (Result, error)
	calls atomic.Int32
}

func (*outcomeWorker) Kind() string { return "test.outcome" }
func (w *outcomeWorker) Work(context.Context, *Job[outcomeArgs]) (Result, error) {
	w.calls.Add(1)
	return w.fn()
}

// classifyingOutcomeWorker is an outcomeWorker with a Classifier.
type classifyingOutcomeWorker struct {
	outcomeWorker
	class ErrorClass
}

func (w *classifyingOutcomeWorker) Classify(error) ErrorClass { return w.class }

// outcomeChildWorker returns whatever its fn says, as the barrier's child kind.
type outcomeChildWorker struct{ fn func() (Result, error) }

func (*outcomeChildWorker) Kind() string { return "child" }
func (w *outcomeChildWorker) Work(context.Context, *Job[outcomeChildArgs]) (Result, error) {
	return w.fn()
}

func resultErr(res Result, err error) func() (Result, error) {
	return func() (Result, error) { return res, err }
}

// outcomeRunner builds a Runner over db for one registry.
func outcomeRunner(t *testing.T, db *gorm.DB, reg *Registry) *Runner {
	t.Helper()
	r, err := NewRunner(RunnerConfig{
		DB: execOf(db), Driver: driverForTest(t, db), Registry: reg, Queues: []string{defaultQueue},
		ExecutorClass: "local", ClaimAnyClass: true, Concurrency: 1,
	})
	require.NoError(t, err)
	return r
}

// runOutcomeJob enqueues one job of test.outcome with maxAttempts, runs one
// attempt of it on db, and returns the job row and its single run.
func runOutcomeJob(t *testing.T, db *gorm.DB, w Worker[outcomeArgs], maxAttempts int) (jobRow, jobRunRow) {
	t.Helper()
	ctx := context.Background()
	reg := NewRegistry()
	Register(reg, w)
	r := outcomeRunner(t, db, reg)

	id, err := Insert(ctx, NewClient(execOf(db)), outcomeArgs{V: "x"}, InsertOpts{MaxAttempts: maxAttempts})
	require.NoError(t, err)
	claimed, err := r.pollOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, claimed)

	runs := runsOf(t, db, id)
	require.Len(t, runs, 1)
	return jobRowByID(t, db, id), runs[0]
}

// requireRunClass asserts a run's error class, or its absence when want is "".
func requireRunClass(t *testing.T, run jobRunRow, want ErrorClass) {
	t.Helper()
	if want == "" {
		assert.Nil(t, run.ErrorClass)
		return
	}
	require.NotNil(t, run.ErrorClass)
	assert.Equal(t, string(want), *run.ErrorClass)
}

func permanentSuite(t *testing.T, open dbOpener) {
	t.Helper()
	w := &outcomeWorker{fn: resultErr(Result{}, fmt.Errorf("wrap: %w", Permanent(errOutcomeBoom)))}
	job, run := runOutcomeJob(t, open(t), w, 5)

	assert.Equal(t, string(StateDiscarded), job.State, "a permanent error ends the job with attempts to spare")
	assert.Equal(t, 1, job.Attempt)
	assert.Equal(t, 5, job.MaxAttempts)
	assert.Equal(t, string(OutcomeError), run.Outcome)
	requireRunClass(t, run, ErrorPermanent)
	require.NotNil(t, run.ErrorMessage)
	assert.Contains(t, *run.ErrorMessage, errOutcomeBoom.Error())
	assert.EqualValues(t, 1, w.calls.Load())
}

// TestWorkerReturnsPermanentIsDiscarded proves a wrapped Permanent error
// discards the job on its first attempt, class permanent, keeping the cause's
// text on the run.
func TestWorkerReturnsPermanentIsDiscarded(t *testing.T) {
	t.Parallel()
	permanentSuite(t, sqliteOpener)
}

func snoozeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const delay = time.Hour
	w := &outcomeWorker{fn: resultErr(Result{}, fmt.Errorf("wrap: %w", Snooze(delay)))}
	before := time.Now()
	job, run := runOutcomeJob(t, open(t), w, 5)
	after := time.Now()

	assert.Equal(t, string(StateScheduled), job.State)
	assert.Equal(t, 1, job.Attempt)
	assert.Equal(t, 6, job.MaxAttempts, "a snooze raises max_attempts by one, so it spends no attempt")
	assert.False(t, job.ScheduledAt.Before(before.Add(delay).Add(-time.Second)), "scheduled at finish + delay")
	assert.False(t, job.ScheduledAt.After(after.Add(delay).Add(time.Second)), "scheduled at finish + delay")
	assert.Equal(t, string(OutcomeSnooze), run.Outcome)
	assert.Nil(t, run.ErrorClass, "a snooze is not a failure")
}

// TestWorkerReturnsSnoozeSpendsNoAttempt proves a returned Snooze reschedules the
// job by its delay and leaves the retry headroom as Result.Snooze does.
func TestWorkerReturnsSnoozeSpendsNoAttempt(t *testing.T) {
	t.Parallel()
	snoozeSuite(t, sqliteOpener)
}

func cancelSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := context.Background()
	d := driverForTest(t, db)
	parentID := declareBarrierParent(t, d, db, ctx, "child", "finalize", 1)

	reg := NewRegistry()
	Register[outcomeChildArgs](reg, &outcomeChildWorker{
		fn: resultErr(Result{}, fmt.Errorf("wrap: %w", Cancel(errOutcomeBoom))),
	})
	r := outcomeRunner(t, db, reg)
	claimed, err := r.pollOnce(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, claimed)

	ids := pendingChildIDs(t, db, parentID, StateCancelled)
	require.Len(t, ids, 1)
	runs := runsOf(t, db, ids[0])
	require.Len(t, runs, 1)
	assert.Equal(t, string(OutcomeCancelled), runs[0].Outcome)
	require.NotNil(t, runs[0].ErrorMessage)
	assert.Contains(t, *runs[0].ErrorMessage, errOutcomeBoom.Error())
	assertBarrierContinuations(t, db, parentID, 1)
}

// TestWorkerReturnsCancelEndsCancelled proves a returned Cancel ends the job as
// cancelled with its message on the run, and that a barrier whose last child it
// was fires its continuation.
func TestWorkerReturnsCancelEndsCancelled(t *testing.T) {
	t.Parallel()
	cancelSuite(t, sqliteOpener)
}

type precedenceCase struct {
	name      string
	class     ErrorClass // the worker's Classifier verdict, when set
	result    Result
	err       error
	wantState JobState
	wantRun   RunOutcome
	wantClass ErrorClass
}

func precedenceCases() []precedenceCase {
	hour := time.Hour
	return []precedenceCase{
		{
			name: "Result.Cancel beats a returned Snooze", result: Result{Cancel: true}, err: Snooze(time.Minute),
			wantState: StateCancelled, wantRun: OutcomeCancelled,
		},
		{
			name: "Result.Cancel beats a returned Permanent", result: Result{Cancel: true}, err: Permanent(errOutcomeBoom),
			wantState: StateCancelled, wantRun: OutcomeCancelled,
		},
		{
			name: "Result.Snooze beats a returned Cancel", result: Result{Snooze: &hour}, err: Cancel(errOutcomeBoom),
			wantState: StateScheduled, wantRun: OutcomeSnooze,
		},
		{
			name: "Result.Snooze beats a returned Permanent", result: Result{Snooze: &hour}, err: Permanent(errOutcomeBoom),
			wantState: StateScheduled, wantRun: OutcomeSnooze,
		},
		{
			name: "a returned Cancel beats a returned Snooze", err: errors.Join(Snooze(time.Minute), Cancel(errOutcomeBoom)),
			wantState: StateCancelled, wantRun: OutcomeCancelled,
		},
		{
			name: "a returned Snooze beats a returned Permanent", err: errors.Join(Permanent(errOutcomeBoom), Snooze(time.Hour)),
			wantState: StateScheduled, wantRun: OutcomeSnooze,
		},
		{
			name: "Permanent beats the Classifier", class: ErrorTransient, err: Permanent(errOutcomeBoom),
			wantState: StateDiscarded, wantRun: OutcomeError, wantClass: ErrorPermanent,
		},
		{
			name: "Permanent beats the deadline override", err: errors.Join(context.DeadlineExceeded, Permanent(errOutcomeBoom)),
			wantState: StateDiscarded, wantRun: OutcomeError, wantClass: ErrorPermanent,
		},
		{
			name: "a bare deadline is still a timeout", err: context.DeadlineExceeded,
			wantState: StateRetryable, wantRun: OutcomeTimeout, wantClass: ErrorTimeout,
		},
	}
}

func precedenceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, tc := range precedenceCases() {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fn := resultErr(tc.result, tc.err)
			var w Worker[outcomeArgs] = &outcomeWorker{fn: fn}
			if tc.class != "" {
				w = &classifyingOutcomeWorker{outcomeWorker: outcomeWorker{fn: fn}, class: tc.class}
			}
			job, run := runOutcomeJob(t, open(t), w, 5)
			assert.Equal(t, string(tc.wantState), job.State)
			assert.Equal(t, string(tc.wantRun), run.Outcome)
			requireRunClass(t, run, tc.wantClass)
		})
	}
}

// TestOutcomePrecedence pins the order in which a worker's Result and returned
// errors steer the runner.
func TestOutcomePrecedence(t *testing.T) {
	t.Parallel()
	precedenceSuite(t, sqliteOpener)
}

func validationSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("a worker's ErrValidation is not retried", func(t *testing.T) {
		t.Parallel()
		w := &outcomeWorker{fn: resultErr(Result{}, fmt.Errorf("bad invoice: %w", ErrValidation))}
		job, run := runOutcomeJob(t, open(t), w, 5)
		assert.Equal(t, string(StateDiscarded), job.State)
		requireRunClass(t, run, ErrorValidation)
	})
	t.Run("a ValidationError is not retried", func(t *testing.T) {
		t.Parallel()
		w := &outcomeWorker{fn: resultErr(Result{}, newValidationError("total", "must be positive"))}
		job, run := runOutcomeJob(t, open(t), w, 5)
		assert.Equal(t, string(StateDiscarded), job.State)
		requireRunClass(t, run, ErrorValidation)
	})
	t.Run("a Classifier's class wins", func(t *testing.T) {
		t.Parallel()
		w := &classifyingOutcomeWorker{
			outcomeWorker: outcomeWorker{fn: resultErr(Result{}, fmt.Errorf("bad invoice: %w", ErrValidation))},
			class:         ErrorTransient,
		}
		job, run := runOutcomeJob(t, open(t), w, 5)
		assert.Equal(t, string(StateRetryable), job.State, "the Classifier kept the old behavior")
		requireRunClass(t, run, ErrorTransient)
	})
	t.Run("a timeout still wins over validation", func(t *testing.T) {
		t.Parallel()
		w := &outcomeWorker{fn: resultErr(Result{}, errors.Join(ErrValidation, context.DeadlineExceeded))}
		_, run := runOutcomeJob(t, open(t), w, 5)
		requireRunClass(t, run, ErrorTimeout)
	})
}

// TestWorkerValidationErrorIsNotRetried proves a worker error wrapping
// ErrValidation is classified as validation and discarded, unless the worker's
// Classifier returns a class.
func TestWorkerValidationErrorIsNotRetried(t *testing.T) {
	t.Parallel()
	validationSuite(t, sqliteOpener)
}

// TestOutcomeErrorsUnwrap proves each error reaches its cause with errors.Is and
// errors.As, through two levels of wrapping, and that a nil cause is allowed.
func TestOutcomeErrorsUnwrap(t *testing.T) {
	t.Parallel()
	twice := func(err error) error { return fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", err)) }

	t.Run("Permanent", func(t *testing.T) {
		t.Parallel()
		err := twice(Permanent(errOutcomeBoom))
		require.ErrorIs(t, err, errOutcomeBoom)
		var pe *PermanentError
		require.ErrorAs(t, err, &pe)
		assert.Equal(t, errOutcomeBoom, pe.Err)
		assert.Equal(t, errOutcomeBoom.Error(), Permanent(errOutcomeBoom).Error())
		assert.NotEmpty(t, Permanent(nil).Error())
		assert.NoError(t, errors.Unwrap(Permanent(nil)))
	})
	t.Run("Cancel", func(t *testing.T) {
		t.Parallel()
		err := twice(Cancel(errOutcomeBoom))
		require.ErrorIs(t, err, errOutcomeBoom)
		var ce *CancelError
		require.ErrorAs(t, err, &ce)
		assert.Equal(t, errOutcomeBoom.Error(), Cancel(errOutcomeBoom).Error())
		assert.NotEmpty(t, Cancel(nil).Error())
		assert.NoError(t, errors.Unwrap(Cancel(nil)))
	})
	t.Run("Snooze", func(t *testing.T) {
		t.Parallel()
		err := twice(Snooze(30 * time.Second))
		var se *SnoozeError
		require.ErrorAs(t, err, &se)
		assert.Equal(t, 30*time.Second, se.Delay)
		assert.Contains(t, se.Error(), "30s")
		assert.NoError(t, errors.Unwrap(Snooze(time.Second)))
	})
	t.Run("a plain error carries no outcome", func(t *testing.T) {
		t.Parallel()
		_, ok := outcomeFromError(twice(errOutcomeBoom))
		assert.False(t, ok)
	})
}

// TestSnoozeWithNoDelayIsAvailableAtOnce proves a zero or negative delay is kept
// as given, so the job is claimable straight away and still spends no attempt.
func TestSnoozeWithNoDelayIsAvailableAtOnce(t *testing.T) {
	t.Parallel()
	for _, d := range []time.Duration{0, -time.Minute} {
		t.Run(d.String(), func(t *testing.T) {
			t.Parallel()
			w := &outcomeWorker{fn: resultErr(Result{}, Snooze(d))}
			before := time.Now()
			job, run := runOutcomeJob(t, newDB(t), w, 5)
			assert.Equal(t, string(StateScheduled), job.State)
			assert.Equal(t, 6, job.MaxAttempts)
			assert.False(t, job.ScheduledAt.After(time.Now()), "claimable now")
			assert.True(t, job.ScheduledAt.Before(before.Add(time.Second)))
			assert.Equal(t, string(OutcomeSnooze), run.Outcome)
		})
	}
}
