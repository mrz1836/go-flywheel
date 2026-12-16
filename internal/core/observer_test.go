package core

import (
	"context"
	"log/slog"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordingObserver captures every lifecycle event for assertion. It is
// concurrency-safe so it can be shared across a concurrent dispatch batch.
type recordingObserver struct {
	mu         sync.Mutex
	claims     []ClaimEvent
	starts     []JobEvent
	finishes   []FinishEvent
	retries    []RetryEvent
	supersedes []SupersedeEvent
	sweeps     []SweepEvent
}

func (o *recordingObserver) OnClaim(_ context.Context, ev ClaimEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.claims = append(o.claims, ev)
}

func (o *recordingObserver) OnStart(_ context.Context, ev JobEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.starts = append(o.starts, ev)
}

func (o *recordingObserver) OnFinish(_ context.Context, ev FinishEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finishes = append(o.finishes, ev)
}

func (o *recordingObserver) OnRetry(_ context.Context, ev RetryEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.retries = append(o.retries, ev)
}

func (o *recordingObserver) OnSupersede(_ context.Context, ev SupersedeEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.supersedes = append(o.supersedes, ev)
}

func (o *recordingObserver) OnSweep(_ context.Context, ev SweepEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.sweeps = append(o.sweeps, ev)
}

// snapshotSweeps returns the sweep events recorded so far.
func (o *recordingObserver) snapshotSweeps() []SweepEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]SweepEvent(nil), o.sweeps...)
}

// snapshotSupersedes returns the supersede events recorded so far. It is
// separate from snapshot because a supersede is the absence of a finish, and a
// test asserting that pairing reads the two independently.
func (o *recordingObserver) snapshotSupersedes() []SupersedeEvent {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]SupersedeEvent(nil), o.supersedes...)
}

func (o *recordingObserver) snapshot() (claims []ClaimEvent, starts []JobEvent, finishes []FinishEvent, retries []RetryEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return append([]ClaimEvent(nil), o.claims...),
		append([]JobEvent(nil), o.starts...),
		append([]FinishEvent(nil), o.finishes...),
		append([]RetryEvent(nil), o.retries...)
}

// claimedTotal returns the total number of jobs claimed across every OnClaim
// event, matching the running int an event-counting scenario reconciles against.
func (o *recordingObserver) claimedTotal() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, c := range o.claims {
		n += c.Claimed
	}
	return n
}

// startCount returns how many OnStart events were recorded — once per attempt.
func (o *recordingObserver) startCount() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.starts)
}

// outcomeCount returns how many OnFinish events carried the given outcome.
func (o *recordingObserver) outcomeCount(outcome RunOutcome) int {
	o.mu.Lock()
	defer o.mu.Unlock()
	n := 0
	for _, f := range o.finishes {
		if f.Outcome == outcome {
			n++
		}
	}
	return n
}

func TestNewRunnerDefaultsObserverToNoop(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	r := newRunner(t, db, NewRegistry())
	assert.NotNil(t, r.cfg.Observer, "a nil Observer is defaulted to the internal no-op")
	assert.IsType(t, noopObserver{}, r.cfg.Observer)
}

func TestObserverReceivesClaimStartFinishOnSuccess(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()
	Register(reg, &successWorker{})
	obs := &recordingObserver{}
	r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Observer = obs })
	ctx := context.Background()

	id, err := Insert(ctx, NewClient(execOf(db)), successArgs{V: "x"}, InsertOpts{})
	require.NoError(t, err)

	runToIdle(t, ctx, r)

	claims, starts, finishes, retries := obs.snapshot()
	require.NotEmpty(t, claims)
	assert.Equal(t, 1, claims[0].Claimed, "the claim event reports the batch size")

	require.Len(t, starts, 1)
	assert.Equal(t, id, starts[0].JobID)
	assert.Equal(t, "test.success", starts[0].Kind)
	assert.Equal(t, 1, starts[0].Attempt)

	require.Len(t, finishes, 1)
	assert.Equal(t, id, finishes[0].JobID)
	assert.Equal(t, OutcomeSuccess, finishes[0].Outcome)
	assert.NoError(t, finishes[0].Err)
	assert.Empty(t, string(finishes[0].ErrorClass), "success carries no error class")
	assert.Equal(t, StateSucceeded, finishes[0].State, "the finish reports the state the driver persisted")
	assert.Equal(t, defaultMaxAttempts, finishes[0].MaxAttempts, "the finish reports the budget the job was claimed with")

	assert.Empty(t, retries, "a successful job triggers no retry event")
}

func TestObserverOnRetryFiresForTransientError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()
	Register(reg, &retryWorker{failuresBefore: 1})
	obs := &recordingObserver{}
	r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Observer = obs })
	ctx := context.Background()

	id, err := Insert(ctx, NewClient(execOf(db)), retryArgs{V: "x"}, InsertOpts{})
	require.NoError(t, err)

	runToIdle(t, ctx, r)

	_, starts, finishes, retries := obs.snapshot()
	assert.Len(t, starts, 2, "the worker started twice — one failure, one success")
	require.Len(t, retries, 1, "exactly one retry was scheduled")
	assert.Equal(t, id, retries[0].JobID)
	assert.Equal(t, 2, retries[0].NextAttempt, "the retry runs as attempt 2")
	assert.Equal(t, ErrorTransient, retries[0].ErrorClass)
	assert.Positive(t, retries[0].Delay, "the retry carries a positive backoff delay")

	// Two finishes: the first an error (retryable), the second a success.
	require.Len(t, finishes, 2)
	assert.Equal(t, OutcomeError, finishes[0].Outcome)
	assert.Equal(t, StateRetryable, finishes[0].State, "the failed attempt left the job to retry")
	assert.Equal(t, OutcomeSuccess, finishes[1].Outcome)
	assert.Equal(t, StateSucceeded, finishes[1].State)
}

// TestObserverOnFinishReportsADiscardWhenTheBudgetIsSpent: the attempt that
// spends the last of the budget finishes with the job discarded, and no retry.
func TestObserverOnFinishReportsADiscardWhenTheBudgetIsSpent(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()
	Register(reg, &retryWorker{failuresBefore: 5})
	obs := &recordingObserver{}
	r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Observer = obs })
	ctx := context.Background()

	id, err := Insert(ctx, NewClient(execOf(db)), retryArgs{V: "x"}, InsertOpts{MaxAttempts: 2})
	require.NoError(t, err)

	runToIdle(t, ctx, r)

	_, _, finishes, retries := obs.snapshot()
	require.Len(t, finishes, 2, "two attempts, both failed")
	require.Len(t, retries, 1, "only the first failure retries")
	assert.Equal(t, StateRetryable, finishes[0].State)
	last := finishes[1]
	assert.Equal(t, id, last.JobID)
	assert.Equal(t, OutcomeError, last.Outcome)
	assert.Equal(t, StateDiscarded, last.State, "the last attempt's failure discarded the job")
	assert.Equal(t, 2, last.Attempt)
	assert.Equal(t, 2, last.MaxAttempts)
	assert.Error(t, last.Err)
}

// TestObserverOnFinishForADiscardedUnknownKindHasNoStart pins what an observer
// sees of an unknown kind's discard. The deferral that precedes a discard under
// the default grace is covered in runner_unknown_kind_test.go.
func TestObserverOnFinishForADiscardedUnknownKindHasNoStart(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	obs := &recordingObserver{}
	// The grace is disabled so the first claim discards. With the default,
	// RunUntilIdle would wait out the fifteen-minute window for a runner that
	// registers the kind.
	r := rwRunner(t, db, NewRegistry(), func(c *RunnerConfig) { // empty registry
		c.Observer = obs
		c.UnknownKindGrace = -1
		c.Logger = slog.New(slog.DiscardHandler)
	})
	ctx := context.Background()

	id, err := Insert(ctx, NewClient(execOf(db)), successArgs{V: "orphan"}, InsertOpts{})
	require.NoError(t, err)

	runToIdle(t, ctx, r)

	_, starts, finishes, retries := obs.snapshot()
	assert.Empty(t, starts, "an unknown kind never starts a worker")
	require.Len(t, finishes, 1)
	assert.Equal(t, id, finishes[0].JobID)
	assert.Equal(t, OutcomeError, finishes[0].Outcome)
	assert.Equal(t, ErrorPermanent, finishes[0].ErrorClass, "an unknown kind is a permanent error")
	require.ErrorIs(t, finishes[0].Err, ErrUnknownKind)
	assert.Equal(t, StateDiscarded, finishes[0].State)
	assert.Empty(t, retries, "a permanent error does not retry")
}

func TestNoopObserverMethodsDoNotPanic(t *testing.T) {
	t.Parallel()
	var o noopObserver
	ctx := context.Background()
	assert.NotPanics(t, func() {
		o.OnClaim(ctx, ClaimEvent{})
		o.OnStart(ctx, JobEvent{})
		o.OnFinish(ctx, FinishEvent{})
		o.OnRetry(ctx, RetryEvent{})
		o.OnSupersede(ctx, SupersedeEvent{})
		o.OnSweep(ctx, SweepEvent{})
	})
}
