package core

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// middlewareKey is a context key a test middleware stores a value under.
type middlewareKey string

// middlewareRunner builds a single-slot Runner over db that wraps every attempt
// in mws, outermost first.
func middlewareRunner(t *testing.T, db Executor, reg *Registry, mws ...Middleware) *Runner {
	t.Helper()
	r, err := NewRunner(RunnerConfig{
		DB:            db,
		Driver:        driverForTest(t, db),
		Registry:      reg,
		Queues:        []string{"default"},
		ExecutorClass: "local",
		ClaimAnyClass: true,
		Concurrency:   1,
		PollInterval:  2 * time.Millisecond,
		Middleware:    mws,
	})
	require.NoError(t, err)
	return r
}

// enqueueOnce enqueues a job of kind that is discarded on its first failure,
// so a failing attempt ends the drain.
func enqueueOnce(t *testing.T, db Executor, kind string, opts InsertOpts) string {
	t.Helper()
	opts.MaxAttempts = 1
	id, err := Enqueue(context.Background(), NewClient(db), kind, []byte(`{}`), opts)
	require.NoError(t, err)
	return id
}

// onlyRun returns a job's one run row.
func onlyRun(t *testing.T, db Executor, jobID string) jobRunRow {
	t.Helper()
	runs := runsOf(t, db, jobID)
	require.Len(t, runs, 1, "the job ran once")
	return runs[0]
}

// TestMiddlewareContextReachesWorker proves two middlewares run outermost
// first, that a value each puts on the context reaches the worker, that each
// sees the worker's result and error, and that the Attempt they get names the
// attempt the Runner recorded.
func TestMiddlewareContextReachesWorker(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	errBoom := errors.New("boom")

	var mu sync.Mutex
	var trail []string
	note := func(s string) {
		mu.Lock()
		defer mu.Unlock()
		trail = append(trail, s)
	}
	type returned struct {
		output any
		err    error
	}
	saw := map[string]returned{}
	var attempt Attempt
	named := func(name string) Middleware {
		return func(next AttemptFunc) AttemptFunc {
			return func(ctx context.Context, a Attempt) (Result, error) {
				if name == "outer" {
					attempt = a
				}
				note(name + " before")
				res, err := next(context.WithValue(ctx, middlewareKey(name), name), a)
				note(name + " after")
				mu.Lock()
				saw[name] = returned{res.Output, err}
				mu.Unlock()
				return res, err
			}
		}
	}

	var fromOuter, fromInner any
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "mw.ctx", fn: func(ctx context.Context, _ *Job[json.RawMessage]) (Result, error) {
		fromOuter, fromInner = ctx.Value(middlewareKey("outer")), ctx.Value(middlewareKey("inner"))
		note("worker")
		return Result{Output: "partial"}, errBoom
	}})
	id := enqueueOnce(t, db, "mw.ctx", InsertOpts{Tags: []string{"reports"}, Metadata: map[string]any{"tenant": "t1"}})
	require.NoError(t, drainWithin(middlewareRunner(t, db, reg, named("outer"), named("inner"))))

	assert.Equal(t, []string{"outer before", "inner before", "worker", "inner after", "outer after"}, trail)
	assert.Equal(t, "outer", fromOuter, "the outer middleware's value reaches the worker")
	assert.Equal(t, "inner", fromInner, "and so does the inner one's")
	for _, name := range []string{"outer", "inner"} {
		assert.Equal(t, "partial", saw[name].output, "%s sees the worker's result", name)
		require.ErrorIs(t, saw[name].err, errBoom, "%s sees the worker's error", name)
	}

	row := jobRowByID(t, db, id)
	run := onlyRun(t, db, id)
	assert.Equal(t, string(StateDiscarded), row.State, "the worker's error is what the Runner recorded")
	assert.Equal(t, id, attempt.ID)
	assert.Equal(t, "mw.ctx", attempt.Kind)
	assert.Equal(t, "default", attempt.Queue)
	assert.Equal(t, 1, attempt.Attempt)
	assert.Equal(t, 1, attempt.MaxAttempts)
	assert.Equal(t, run.ID, attempt.RunID, "the attempt names its run")
	assert.Nil(t, attempt.ParentJobID)
	assert.Equal(t, []string{"reports"}, attempt.Tags)
	assert.JSONEq(t, `{"tenant":"t1"}`, string(attempt.Metadata))
	tenant, ok := attempt.MetadataValue("tenant")
	assert.True(t, ok)
	assert.Equal(t, "t1", tenant)
	assert.True(t, attempt.EnqueuedAt.Equal(row.CreatedAt), "EnqueuedAt is the job's created_at")
	require.NotNil(t, run.QueueWaitMs)
	assert.Equal(t, time.Duration(*run.QueueWaitMs)*time.Millisecond, attempt.QueueWait,
		"QueueWait is the wait the run row records")
}

// TestMiddlewareKeepsTheRequestID proves the context a middleware receives
// carries the job's request id, so a context it derives from it, as any
// middleware that adds a value does, hands the worker the same id.
func TestMiddlewareKeepsTheRequestID(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var inMiddleware, inWorker string
	mw := func(next AttemptFunc) AttemptFunc {
		return func(ctx context.Context, a Attempt) (Result, error) {
			inMiddleware = ctxutil.RequestIDFrom(ctx)
			return next(context.WithValue(ctx, middlewareKey("tenant"), "t1"), a)
		}
	}
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "mw.rid", fn: func(ctx context.Context, _ *Job[json.RawMessage]) (Result, error) {
		inWorker = ctxutil.RequestIDFrom(ctx)
		return Result{}, nil
	}})
	enqueueOnce(t, db, "mw.rid", InsertOpts{RequestID: "req-mw"})
	require.NoError(t, drainWithin(middlewareRunner(t, db, reg, mw)))
	assert.Equal(t, "req-mw", inMiddleware)
	assert.Equal(t, "req-mw", inWorker)
}

// TestMiddlewareIsCoveredByTheTimeout proves the execution timeout applies to
// the middleware as well as the worker: a middleware that waits on its context
// is cut off at the job's timeout, and the attempt is recorded as a timeout.
func TestMiddlewareIsCoveredByTheTimeout(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var hasDeadline bool
	var workerRan atomic.Bool
	mw := func(AttemptFunc) AttemptFunc {
		return func(ctx context.Context, _ Attempt) (Result, error) {
			_, hasDeadline = ctx.Deadline()
			<-ctx.Done()
			return Result{}, ctx.Err()
		}
	}
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "mw.slow", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
		workerRan.Store(true)
		return Result{}, nil
	}})
	id := enqueueOnce(t, db, "mw.slow", InsertOpts{Timeout: 20 * time.Millisecond})
	require.NoError(t, drainWithin(middlewareRunner(t, db, reg, mw)))

	assert.True(t, hasDeadline, "the middleware's context carries the job's timeout")
	assert.False(t, workerRan.Load())
	run := onlyRun(t, db, id)
	assert.Equal(t, string(OutcomeTimeout), run.Outcome)
	require.NotNil(t, run.ErrorClass)
	assert.Equal(t, string(ErrorTimeout), *run.ErrorClass)
}

// panickingMiddleware panics in place of running the attempt.
func panickingMiddleware(AttemptFunc) AttemptFunc {
	return func(context.Context, Attempt) (Result, error) {
		panic("middleware boom")
	}
}

// TestMiddlewarePanicIsRecordedLikeAWorkerPanic proves a middleware's panic is
// recovered and recorded as a worker's is: an ordinary failed attempt whose
// message is the short panic text and whose payload keeps the stack.
func TestMiddlewarePanicIsRecordedLikeAWorkerPanic(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var workerRan atomic.Bool
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "mw.panic", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
		workerRan.Store(true)
		return Result{}, nil
	}})
	id := enqueueOnce(t, db, "mw.panic", InsertOpts{})
	require.NoError(t, drainWithin(middlewareRunner(t, db, reg, panickingMiddleware)))

	assert.False(t, workerRan.Load())
	run := onlyRun(t, db, id)
	assert.Equal(t, string(OutcomeError), run.Outcome)
	require.NotNil(t, run.ErrorMessage)
	assert.Equal(t, "jobs: worker panicked: middleware boom", *run.ErrorMessage)
	stack, ok := decodeObject(t, run.ErrorPayload)["stack"].(string)
	require.True(t, ok, "the payload keeps the stack")
	assert.Contains(t, stack, "panickingMiddleware", "the stack names the middleware that panicked")
}

// panicInWorker panics from a named frame, so the stack can be asserted.
func panicInWorker() {
	panic("worker boom")
}

// TestWorkerPanicReachesMiddlewareAsAnError proves a worker's panic is
// recovered before it reaches a middleware: the middleware's call to next
// returns, with the panic as an ordinary error, and the run still records the
// panic and its stack.
func TestWorkerPanicReachesMiddlewareAsAnError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var returned bool
	var seen error
	mw := func(next AttemptFunc) AttemptFunc {
		return func(ctx context.Context, a Attempt) (Result, error) {
			res, err := next(ctx, a)
			returned, seen = true, err
			return res, err
		}
	}
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "mw.worker_panic", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
		panicInWorker()
		return Result{}, nil
	}})
	id := enqueueOnce(t, db, "mw.worker_panic", InsertOpts{})
	require.NoError(t, drainWithin(middlewareRunner(t, db, reg, mw)))

	assert.True(t, returned, "next returned instead of panicking through the middleware")
	require.ErrorIs(t, seen, errWorkerPanicked)
	run := onlyRun(t, db, id)
	require.NotNil(t, run.ErrorMessage)
	assert.Equal(t, "jobs: worker panicked: worker boom", *run.ErrorMessage)
	stack, ok := decodeObject(t, run.ErrorPayload)["stack"].(string)
	require.True(t, ok, "the payload keeps the stack")
	assert.Contains(t, stack, "panicInWorker", "the stack names the worker's frame")
}

// TestNewRunnerRefusesANilMiddleware proves a nil middleware, or one that
// returns a nil AttemptFunc, is refused at construction, where the mistake is,
// rather than panicking on the first attempt.
func TestNewRunnerRefusesANilMiddleware(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	passThrough := func(next AttemptFunc) AttemptFunc { return next }
	for name, mws := range map[string][]Middleware{
		"a_nil_middleware":              {nil},
		"a_middleware_that_returns_nil": {func(AttemptFunc) AttemptFunc { return nil }},
		"a_nil_one_after_a_valid_one":   {passThrough, nil},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			r, err := NewRunner(RunnerConfig{
				DB: db, Driver: driverForTest(t, db), Registry: NewRegistry(), Queues: []string{"default"},
				Middleware: mws,
			})
			require.Error(t, err)
			assert.Nil(t, r)
			assert.Contains(t, err.Error(), "jobs: runner config")
		})
	}
}

// TestAttemptFieldsDoNotSteerTheWorker proves a middleware cannot redirect an
// attempt through the Attempt's exported fields: the worker gets the job the
// Runner claimed whatever they say, and an Attempt the Runner did not build
// runs nothing.
func TestAttemptFieldsDoNotSteerTheWorker(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var foreign error
	mw := func(next AttemptFunc) AttemptFunc {
		return func(ctx context.Context, a Attempt) (Result, error) {
			_, foreign = next(ctx, Attempt{ID: a.ID, Kind: a.Kind})
			a.ID, a.Kind, a.Attempt, a.Metadata = "another-job", "another.kind", 9, json.RawMessage(`{"tenant":"t2"}`)
			return next(ctx, a)
		}
	}
	var seenID string
	var seenAttempt int
	var seenMeta json.RawMessage
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "mw.steer", fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
		seenID, seenAttempt, seenMeta = job.ID, job.Attempt, job.Metadata
		return Result{}, nil
	}})
	id := enqueueOnce(t, db, "mw.steer", InsertOpts{Metadata: map[string]any{"tenant": "t1"}})
	require.NoError(t, drainWithin(middlewareRunner(t, db, reg, mw)))

	require.ErrorIs(t, foreign, errForeignAttempt, "an Attempt the Runner did not build runs nothing")
	assert.Equal(t, id, seenID, "the worker ran the claimed job")
	assert.Equal(t, 1, seenAttempt)
	assert.JSONEq(t, `{"tenant":"t1"}`, string(seenMeta))
	assert.Equal(t, string(StateSucceeded), jobRowByID(t, db, id).State)
}

// fixedClassifier classifies every error as class.
type fixedClassifier struct{ class ErrorClass }

func (c fixedClassifier) Classify(error) ErrorClass { return c.class }

// classifiedStampWorker is a stampTestWorker whose Classifier names class.
type classifiedStampWorker struct {
	stampTestWorker
	fixedClassifier
}

// TestAttemptOutcomeMatchesTheRecordedVerdict pins Attempt.Outcome to what the
// Runner records for the same result and error: the outcome and error class
// planFinalize decides for its finalize, through every path that steers them.
func TestAttemptOutcomeMatchesTheRecordedVerdict(t *testing.T) {
	t.Parallel()
	r := &Runner{cfg: RunnerConfig{RetryBackoffBase: time.Second, MaxRetryBackoff: time.Minute}}
	raw := RawJob{ID: "job-1", Kind: "outcome.kind", Attempt: 1, MaxAttempts: 3}
	cancelled, cancel := context.WithCancelCause(context.Background())
	cancel(ErrJobCancelled)
	interrupted, interrupt := context.WithCancelCause(context.Background())
	interrupt(ErrInterrupted)
	timedOut, expire := context.WithCancelCause(context.Background())
	expire(context.DeadlineExceeded)
	// The run has ended, and the interrupt has not reached the attempt yet.
	over, end := context.WithCancel(context.Background())
	end()
	late := newWorkerContext(passedDeadline{context.Background()})
	unheard, running := newWorkerContext(over), newWorkerContext(context.Background())
	snooze := time.Minute
	errBoom := errors.New("boom")

	for name, tc := range map[string]struct {
		ctx        context.Context
		classifier Classifier
		res        Result
		err        error
		outcome    RunOutcome
		class      ErrorClass
	}{
		"success":                     {outcome: OutcomeSuccess},
		"an_error":                    {err: errBoom, outcome: OutcomeError, class: ErrorTransient},
		"a_validation_error":          {err: fmt.Errorf("bad: %w", ErrValidation), outcome: OutcomeError, class: ErrorValidation},
		"a_classifier":                {classifier: fixedClassifier{ErrorPermanent}, err: errBoom, outcome: OutcomeError, class: ErrorPermanent},
		"permanent":                   {err: Permanent(errBoom), outcome: OutcomeError, class: ErrorPermanent},
		"permanent_over_classifier":   {classifier: fixedClassifier{ErrorTransient}, err: Permanent(errBoom), outcome: OutcomeError, class: ErrorPermanent},
		"a_returned_snooze":           {err: Snooze(time.Minute), outcome: OutcomeSnooze},
		"a_returned_cancel":           {err: Cancel(errBoom), outcome: OutcomeCancelled},
		"result_snooze_over_error":    {res: Result{Snooze: &snooze}, err: errBoom, outcome: OutcomeSnooze},
		"result_cancel":               {res: Result{Cancel: true}, outcome: OutcomeCancelled},
		"a_timeout_over_classifier":   {classifier: fixedClassifier{ErrorPermanent}, err: fmt.Errorf("slow: %w", context.DeadlineExceeded), outcome: OutcomeTimeout, class: ErrorTimeout},
		"args_that_do_not_decode":     {classifier: fixedClassifier{ErrorTransient}, err: &decodeArgsError{kind: "outcome.kind", err: errBoom}, outcome: OutcomeError, class: ErrorValidation},
		"a_cooperative_cancel":        {ctx: cancelled, err: errBoom, outcome: OutcomeCancelled},
		"cooperative_cancel_snoozed":  {ctx: cancelled, res: Result{Snooze: &snooze}, err: errBoom, outcome: OutcomeCancelled},
		"a_cancel_the_worker_beat":    {ctx: cancelled, outcome: OutcomeSuccess},
		"a_panic":                     {err: &panicError{value: "boom"}, outcome: OutcomeError, class: ErrorTransient},
		"an_interruption":             {ctx: interrupted, classifier: fixedClassifier{ErrorPermanent}, err: errBoom, outcome: OutcomeInterrupted},
		"interrupted_and_out_of_time": {ctx: interrupted, err: context.DeadlineExceeded, outcome: OutcomeInterrupted},
		"interrupted_and_snoozed":     {ctx: interrupted, err: Snooze(time.Minute), outcome: OutcomeSnooze},
		"interrupted_and_permanent":   {ctx: interrupted, err: Permanent(errBoom), outcome: OutcomeError, class: ErrorPermanent},
		"interrupted_and_panicked":    {ctx: interrupted, err: &panicError{value: "boom"}, outcome: OutcomeError, class: ErrorTransient},
		"interrupted_and_done":        {ctx: interrupted, outcome: OutcomeSuccess},
		"interrupted_unheard":         {ctx: context.WithoutCancel(unheard), err: errBoom, outcome: OutcomeInterrupted},
		"a_run_past_its_deadline":     {ctx: late, err: errBoom, outcome: OutcomeError, class: ErrorTransient},
		"a_run_that_goes_on":          {ctx: running, err: context.Canceled, outcome: OutcomeError, class: ErrorTransient},
		"a_timeout_first":             {ctx: timedOut, err: context.DeadlineExceeded, outcome: OutcomeTimeout, class: ErrorTimeout},
		"the_cause_without_the_end":   {err: ErrInterrupted, outcome: OutcomeError, class: ErrorTransient},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx := cmp.Or(tc.ctx, context.Background())
			res, err := r.settle(ctx, registryEntry{classifier: tc.classifier}, raw, tc.res, tc.err, nil)
			plan := planFinalize(raw, res, err, time.Now())
			var recorded ErrorClass
			if plan.errorClass != nil {
				recorded = *plan.errorClass
			}
			require.Equal(t, tc.outcome, plan.runOutcome, "the outcome the Runner records")
			require.Equal(t, tc.class, recorded, "the class the Runner records")

			a := Attempt{ID: raw.ID, Kind: raw.Kind, Attempt: raw.Attempt, MaxAttempts: raw.MaxAttempts, classifier: tc.classifier}
			outcome, class := a.Outcome(ctx, tc.res, tc.err)
			assert.Equal(t, plan.runOutcome, outcome, "Outcome reports the recorded outcome")
			assert.Equal(t, recorded, class, "Outcome reports the recorded class")
		})
	}

	t.Run("end_to_end", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		var outcome RunOutcome
		var class ErrorClass
		mw := func(next AttemptFunc) AttemptFunc {
			return func(ctx context.Context, a Attempt) (Result, error) {
				res, err := next(ctx, a)
				outcome, class = a.Outcome(ctx, res, err)
				return res, err
			}
		}
		reg := NewRegistry()
		Register(reg, classifiedStampWorker{
			stampTestWorker: stampTestWorker{kind: "mw.classified", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
				return Result{}, errBoom
			}},
			fixedClassifier: fixedClassifier{ErrorPermanent},
		})
		id, err := Enqueue(context.Background(), NewClient(db), "mw.classified", []byte(`{}`), InsertOpts{})
		require.NoError(t, err)
		require.NoError(t, drainWithin(middlewareRunner(t, db, reg, mw)))

		run := onlyRun(t, db, id)
		assert.Equal(t, run.Outcome, string(outcome), "Outcome named the outcome the run records")
		require.NotNil(t, run.ErrorClass)
		assert.Equal(t, *run.ErrorClass, string(class), "and the class, the worker's Classifier's")
		assert.Equal(t, ErrorPermanent, class)
	})
}
