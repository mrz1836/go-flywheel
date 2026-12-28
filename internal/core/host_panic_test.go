package core

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove what a panic costs in the host's code that the Runner calls
// outside Work: a worker's Classify, NextRetry and Timeout, and an InsertHook as a finalize
// inserts follow-ups. It costs at most the attempt, and never the process, which would take
// every other job on it along. The hook's tests have a PostgreSQL mirror,
// host_panic_pg_test.go.

// The warnings for a panic that was recovered.
const (
	methodPanickedMessage   = "jobs: a worker's method panicked"
	followUpLeftOutMessage  = "jobs: a follow-up was enqueued without part of what was asked for"
	panickyRetryDelay       = time.Hour
	panickyBackoffBase      = time.Minute
	hookLeftOutReasonPrefix = "what the InsertHook returned was left out: it panicked: "
)

// panickyWorker is a worker of which one optional method, method, panics.
type panickyWorker struct {
	method string
	err    error // what Work returns
	ran    *atomic.Int32
	// armed is set once the worker is registered: Register reads the Timeout too, and
	// panics as it does.
	armed *atomic.Bool
}

func (w panickyWorker) panicIn(method string) {
	if w.method == method && w.armed.Load() {
		panic("no rules for " + method)
	}
}

func (panickyWorker) Kind() string { return "panicky" }

func (w panickyWorker) Work(context.Context, *Job[json.RawMessage]) (Result, error) {
	w.ran.Add(1)
	return Result{}, w.err
}

func (w panickyWorker) Classify(error) ErrorClass {
	w.panicIn("Classify")
	return ErrorTransient
}

func (w panickyWorker) NextRetry(error, int) time.Duration {
	w.panicIn("NextRetry")
	return panickyRetryDelay
}

func (w panickyWorker) Timeout() time.Duration {
	w.panicIn("Timeout")
	return time.Minute
}

func TestAPanicInAWorkersMethodCostsAtMostTheAttempt(t *testing.T) {
	t.Parallel()
	declined := errors.New("declined")
	for name, tc := range map[string]struct {
		method string
		err    error
		runs   int32
		// How the attempt is recorded, and the wait before the next one, 0 for none.
		class   ErrorClass
		message string
		wait    time.Duration
	}{
		"Classify": {method: "Classify", err: declined, runs: 1, class: ErrorTransient, message: "declined", wait: panickyRetryDelay},
		"Classify, of an error that is a validation failure without it": {
			method: "Classify", err: errors.Join(declined, ErrValidation), runs: 1, class: ErrorValidation, message: "declined",
		},
		"Classify, of a timeout": {
			method: "Classify", err: context.DeadlineExceeded, runs: 1, class: ErrorTimeout,
			message: "deadline exceeded", wait: panickyRetryDelay,
		},
		"NextRetry": {method: "NextRetry", err: declined, runs: 1, class: ErrorTransient, message: "declined", wait: panickyBackoffBase},
		"Timeout": {
			method: "Timeout", runs: 0, class: ErrorTransient,
			message: "jobs: worker panicked: no rules for Timeout", wait: panickyRetryDelay,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			w := panickyWorker{method: tc.method, err: tc.err, ran: &atomic.Int32{}, armed: &atomic.Bool{}}
			reg := NewRegistry()
			Register(reg, w)
			w.armed.Store(true)
			// The middleware asks for the verdict, as the Runner does: it is told the class the
			// run records, and the panic is logged once.
			var told ErrorClass
			logs, obs := &captureHandler{}, &recordingObserver{}
			r := rwRunner(t, db, reg, func(c *RunnerConfig) {
				c.Logger, c.Observer, c.RetryBackoffBase = slog.New(logs), obs, panickyBackoffBase
				c.MaxRetryBackoff = 2 * panickyBackoffBase
				c.Middleware = []Middleware{func(next AttemptFunc) AttemptFunc {
					return func(ctx context.Context, a Attempt) (Result, error) {
						res, err := next(ctx, a)
						_, told = a.Outcome(ctx, res, err)
						return res, err
					}
				}}
			})
			id, err := Enqueue(t.Context(), NewClient(db), "panicky", nil, InsertOpts{})
			require.NoError(t, err)
			_, ran, err := StepRunner(t.Context(), r)
			require.NoError(t, err)
			require.True(t, ran)

			assert.Equal(t, tc.runs, w.ran.Load(), "the worker ran")
			job, run := loadJob(t, db, id), onlyRun(t, db, id)
			assert.Equal(t, string(tc.class), deref(run.ErrorClass))
			assert.Equal(t, tc.class, told)
			assert.Contains(t, deref(run.ErrorMessage), tc.message)
			if tc.wait > 0 {
				assert.Equal(t, string(StateRetryable), job.State)
				assert.InDelta(t, tc.wait, job.ScheduledAt.Sub(*run.FinishedAt), float64(tc.wait/2))
			} else {
				assert.Equal(t, string(StateDiscarded), job.State)
			}
			_, _, finishes, _ := obs.snapshot()
			assert.Len(t, finishes, 1, "the attempt is reported as any other")
			if tc.method == "Timeout" {
				assert.Contains(t, decodeObject(t, run.ErrorPayload)["stack"], "panickyWorker.Timeout")
			}

			warned := logs.recordsFor(methodPanickedMessage)
			require.Len(t, warned, 1)
			assert.Equal(t, slog.LevelWarn, warned[0].level)
			for key, want := range map[string]string{
				"method": tc.method, "job_id": id, "kind": "panicky", "attempt": "1", "panic": "no rules for " + tc.method,
			} {
				assert.Equal(t, want, warned[0].attrs[key].String(), key)
			}
		})
	}
}

func TestAPanicInAHookCostsNoFinishedWork(t *testing.T) {
	t.Parallel()
	followUpHookSuite(t, sqliteOpener)
}

// followUpHookSuite finishes a job whose follow-ups an InsertHook panics on, by the Runner's
// finalize and by CompleteTx. The work stands, and each follow-up that the hook panicked on
// is enqueued with all but what the hook adds.
func followUpHookSuite(t *testing.T, open dbOpener) {
	t.Helper()
	// hooked has a hook that panics for the kind page, and stamps any other.
	hooked := func(cfg *RunnerConfig) {
		cfg.Client = NewClientWithOptions(cfg.DB, ClientOpts{InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
			if in.Kind == "page" {
				panic("no tenant")
			}
			return map[string]any{"tenant": "t1"}
		}})
	}
	page := FollowUp{Kind: "page", Parent: true, Args: map[string]int{"n": 1}, Metadata: map[string]any{"own": 1}, Tags: []string{"eu"}}
	split := Result{Output: "split", FollowUps: []FollowUp{page, {Kind: "index"}, page}}

	for name, work := range map[string]ledgerWork{
		"a finalize": func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) { return split, nil },
		"CompleteTx": func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			return Result{}, e.postAndComplete(ctx, job, split)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			logs := &captureHandler{}
			e := newLedgerEnv(t, open, work, InsertOpts{RequestID: "req-1"}, hooked,
				func(cfg *RunnerConfig) { cfg.Logger = slog.New(logs) })
			e.run(t)

			assert.Equal(t, string(StateSucceeded), jobState(t, e.db, e.jobID))
			assert.JSONEq(t, `"split"`, string(e.onlyRun(t).Output))
			pages := loadJobs(t, e.db, "kind = 'page' AND parent_job_id = $1", e.jobID)
			require.Len(t, pages, 2)
			for _, row := range pages {
				assert.JSONEq(t, `{"own":1,"request_id":"req-1"}`, string(row.Metadata))
				assert.JSONEq(t, `{"n":1}`, string(row.Args))
				assert.JSONEq(t, `["eu"]`, string(row.Tags))
			}
			assert.JSONEq(t, `{"tenant":"t1","request_id":"req-1"}`, string(jobRowOfKind(t, e.db, "index").Metadata))

			warned := logs.recordsFor(followUpLeftOutMessage)
			require.Len(t, warned, 1, "once, however many follow-ups the hook panicked on")
			assert.Equal(t, slog.LevelWarn, warned[0].level)
			assert.Equal(t, "page", warned[0].attrs["kind"].String())
			assert.Equal(t, e.jobID, warned[0].attrs["job_id"].String())
			assert.Equal(t, hookLeftOutReasonPrefix+"no tenant", warned[0].attrs["reason"].String())
		})
	}

	t.Run("a follow-up whose own metadata panics", func(t *testing.T) {
		t.Parallel()
		bad := page
		bad.Metadata = map[string]any{"own": panickyJSON{}}
		e := newLedgerEnv(t, open, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
			return Result{FollowUps: []FollowUp{bad}}, nil
		}, InsertOpts{}, hooked)
		e.run(t)
		assert.Equal(t, string(StateDiscarded), jobState(t, e.db, e.jobID), "the worker's mistake is refused as any other")
		assert.Equal(t, `jobs: finalize: jobs: build follow-up "page": its metadata panicked as it was encoded: no JSON`, deref(e.onlyRun(t).Error))
	})

	t.Run("a follow-up that can't be stored either way", func(t *testing.T) {
		t.Parallel()
		bad := page
		bad.OnEnd = []Continuation{{Kind: "receipt"}} // no On
		e := newLedgerEnv(t, open, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
			return Result{FollowUps: []FollowUp{bad}}, nil
		}, InsertOpts{}, hooked)
		e.run(t)
		assert.Equal(t, string(StateDiscarded), jobState(t, e.db, e.jobID), "the worker's mistake is refused as it is without the hook")
		require.NotNil(t, e.onlyRun(t).Error)
		assert.Contains(t, *e.onlyRun(t).Error, "on_end entry 0")
	})
}

// panickyJSON is a value that can't encode itself.
type panickyJSON struct{}

func (panickyJSON) MarshalJSON() ([]byte, error) { panic("no JSON") }

// declinedError is an error of a worker's own, whose Error reads its fields.
type declinedError struct{ code string }

func (e *declinedError) Error() string { return "declined: " + e.code }

// TestAnErrorThatCannotBeReadCostsTheAttempt covers a common mistake: a nil pointer to an
// error type, returned as an error. It isn't nil, and its Error panics.
func TestAnErrorThatCannotBeReadCostsTheAttempt(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[peakArgs]) (Result, error) {
		var declined *declinedError
		return Result{}, declined
	})
	id, err := Insert(t.Context(), NewClient(db), peakArgs{}, InsertOpts{})
	require.NoError(t, err)
	_, ran, err := StepRunner(t.Context(), rwRunner(t, db, reg))
	require.NoError(t, err)
	require.True(t, ran)
	assert.Equal(t, string(StateRetryable), jobState(t, db, id))
	run := onlyRun(t, db, id)
	assert.Contains(t, deref(run.ErrorMessage), "jobs: worker panicked: runtime error: invalid memory address")
	assert.Contains(t, decodeObject(t, run.ErrorPayload)["stack"], "declinedError")
}

// TestMiddlewareKeepsTheDefaultTimeoutAfterAPanicInTimeout proves the middleware around a
// worker whose Timeout panicked is still bounded, by what bounds a worker without one.
func TestMiddlewareKeepsTheDefaultTimeoutAfterAPanicInTimeout(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	w := panickyWorker{method: "Timeout", ran: &atomic.Int32{}, armed: &atomic.Bool{}}
	reg := NewRegistry()
	Register(reg, w)
	w.armed.Store(true)
	var left time.Duration
	r := rwRunner(t, db, reg, func(c *RunnerConfig) {
		c.DefaultTimeout = time.Hour
		c.Middleware = []Middleware{func(next AttemptFunc) AttemptFunc {
			return func(ctx context.Context, a Attempt) (Result, error) {
				if deadline, ok := ctx.Deadline(); ok {
					left = time.Until(deadline)
				}
				return next(ctx, a)
			}
		}}
	})
	_, err := Enqueue(t.Context(), NewClient(db), "panicky", nil, InsertOpts{})
	require.NoError(t, err)
	_, _, err = StepRunner(t.Context(), r)
	require.NoError(t, err)
	assert.InDelta(t, time.Hour, left, float64(time.Minute))
}
