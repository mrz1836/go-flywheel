package core

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

// AttemptFunc runs one attempt of a job: the worker, or the part of the
// middleware chain between a Middleware and the worker. It returns the result
// and error the worker returned, or what a middleware replaced them with, which
// is what the Runner records.
type AttemptFunc func(ctx context.Context, a Attempt) (Result, error)

// Middleware wraps every attempt a Runner makes. It receives next, the rest of
// the chain, and returns the AttemptFunc the Runner calls in its place, so it
// can run code before and after the attempt, hand the worker a context of its
// own (a span, a tenant, a deadline policy), and see, or replace, the result and
// error the Runner records. RunnerConfig.Middleware lists the chain, outermost
// first, and says where it runs relative to the timeout, the panic recovery and
// the Observer events.
//
// A middleware calls next at most once, with the Attempt it received. One that
// does not call next skips the worker, and the Runner records what it returns.
// It is called once, when NewRunner builds the chain, and the function it
// returns is called for every attempt, from as many goroutines as the Runner
// runs at once.
type Middleware func(next AttemptFunc) AttemptFunc

// Attempt identifies one attempt of a job, as a Middleware sees it: the part of
// the worker's Job that does not depend on its args type, so one middleware
// serves every kind, plus how long the attempt waited.
//
// Its fields describe the attempt; they do not steer it. The worker gets the job
// the Runner claimed whatever a middleware writes to them, so a middleware that
// wants to change what the worker sees changes the context instead. Tags and
// Metadata share their backing arrays with the worker's Job and are read-only.
type Attempt struct {
	// ID is the job's id, the same on every attempt of it.
	ID string
	// Kind is the job's kind.
	Kind string
	// Queue is the queue the job was claimed from.
	Queue string
	// Attempt is this attempt's number, as Job.Attempt counts it.
	Attempt int
	// MaxAttempts is the attempt budget the job was claimed with.
	MaxAttempts int
	// RunID is this attempt's run: the job_runs row the Runner records it in,
	// as Job.RunID.
	RunID string
	// ParentJobID is the job's parent, or nil when it has none.
	ParentJobID *string
	// Tags are the job's tags.
	Tags []string
	// Metadata is the job's metadata object, as Job.Metadata carries it. The
	// trace context an insert stamped, or a follow-up inherited, is under
	// MetadataKeyTraceParent and MetadataKeyTraceState.
	Metadata json.RawMessage
	// EnqueuedAt is when the job was inserted, as Job.EnqueuedAt.
	EnqueuedAt time.Time
	// QueueWait is how long this attempt waited for a worker after it became
	// claimable, clamped at zero: the value its run row records in
	// queue_wait_ms, and FinishEvent.QueueWait reports. It is zero when the
	// claimed job carries no ScheduledAt (a custom Driver's RawJob). A job that a
	// shutdown handed back, or the lease sweep, keeps its due time, so the wait of its
	// next attempt includes the time the stopped one ran.
	QueueWait time.Duration

	// in, dispatch and classifier are what the end of the chain runs and what
	// Outcome classifies with. They are unexported so no middleware can
	// redirect the attempt, and nil on an Attempt the Runner did not build.
	in         *dispatchInput
	dispatch   dispatchFunc
	classifier Classifier
}

// MetadataValue returns the value stored under key in the job's metadata, as
// Job.MetadataValue does: decoded on every call, and ok false when the key is
// absent or Metadata is not a JSON object.
func (a Attempt) MetadataValue(key string) (any, bool) {
	return metadataValue(a.Metadata, key)
}

// Outcome reports the run outcome and error class the Runner records for this
// attempt when it returns res and err: what the run row and FinishEvent will
// say, before the finalize writes them. A middleware reads it to set a span's
// status or a log line's level, rather than re-deriving the verdict, which the
// worker's Classifier, its returned Permanent, Snooze or Cancel, ErrValidation,
// the execution timeout, a cooperative cancel, the end of the Runner's own context
// and a conflict in CompleteTx all steer.
//
// Pass the context the middleware received, which tells of a cancel under the attempt, a
// timeout and an interruption. One with a limit of the middleware's own can end first, and
// then it tells of that instead.
//
// The Runner takes its verdict once the whole chain has returned. When its context ends
// between the question and that, the run says interrupted, whatever the answer was.
//
// The class is empty unless the outcome is OutcomeError or OutcomeTimeout. Outcome does not
// say whether an interruption is one of the free ones (DriverOpts.MaxInterruptions):
// only the finalize counts them, and FinishEvent.State tells. Outcome calls the
// worker's Classifier, as the Runner does, but not its Retryable: a retry delay
// changes neither value. A Classifier that panics counts as one with no answer
// here too, and the Runner, which asks it again, logs the panic.
//
// A finalize whose claim was lost records the same outcome on the run, marked
// superseded, and reports OnSupersede rather than OnFinish.
//
// A worker that completed its job in its own transaction (CompleteTx) and
// committed is recorded as a success whatever it returns afterwards. Outcome
// sees only res and err, so for a worker that returns an error after such a
// commit it reports the failure the error alone would be, not the success the
// Runner records.
func (a Attempt) Outcome(ctx context.Context, res Result, err error) (RunOutcome, ErrorClass) {
	var completion *txCompletion
	if a.in != nil {
		completion = a.in.Completion
	}
	res, err = settle(ctx, res, err, completion, func(workErr error) error {
		class, _ := errorClassOf(a.classifier, workErr) // the Runner asks again, and logs a panic
		return &classifiedError{cause: workErr, class: class}
	})
	plan := planFinalize(RawJob{Attempt: a.Attempt, MaxAttempts: a.MaxAttempts}, res, err, time.Time{})
	if plan.errorClass == nil {
		return plan.runOutcome, ""
	}
	return plan.runOutcome, *plan.errorClass
}

// composeMiddleware builds the chain mws describe, outermost first, around
// runAttempt. NewRunner calls it once, so no attempt composes anything. It
// returns a nil chain for no middleware, which leaves the Runner calling the
// worker directly, exactly as it does without the setting. A nil entry, or one
// that returns a nil AttemptFunc, is refused here rather than panicking on the
// first attempt.
func composeMiddleware(mws []Middleware) (AttemptFunc, error) {
	if len(mws) == 0 {
		return nil, nil //nolint:nilnil // a nil chain is the valid "no middleware" value, not a failure
	}
	next := AttemptFunc(runAttempt)
	for i, mw := range slices.Backward(mws) {
		if mw == nil {
			return nil, fmt.Errorf("%w: Middleware[%d] is nil", errRunnerMiddleware, i)
		}
		if next = mw(next); next == nil {
			return nil, fmt.Errorf("%w: Middleware[%d] returned a nil AttemptFunc", errRunnerMiddleware, i)
		}
	}
	return next, nil
}

// runAttempt is the end of every chain: it runs the worker on the attempt the
// Runner built. It recovers the worker's panic into the error runWork would
// record, stack and all, so a panic reaches each middleware as an ordinary
// error returned from next, which a span can record before the Runner does.
func runAttempt(ctx context.Context, a Attempt) (result Result, err error) {
	if a.in == nil || a.dispatch == nil {
		return Result{}, errForeignAttempt
	}
	defer func() {
		if rec := recover(); rec != nil {
			result, err = Result{}, recoveredPanic(rec)
		}
	}()
	return a.dispatch(ctx, *a.in)
}

// runChain runs one attempt through the Runner's middleware chain. It is apart
// from runWork so the Attempt, which a middleware may keep and so is moved to
// the heap, costs an allocation only on a Runner that has a chain; the plain
// path builds nothing.
func (r *Runner) runChain(ctx context.Context, entry registryEntry, in dispatchInput) (Result, error) {
	return r.chain(ctx, Attempt{
		ID:          in.ID,
		Kind:        in.Kind,
		Queue:       in.Queue,
		Attempt:     in.Attempt,
		MaxAttempts: in.MaxAttempts,
		RunID:       in.RunID,
		ParentJobID: in.ParentJobID,
		Tags:        in.Tags,
		Metadata:    in.Metadata,
		EnqueuedAt:  in.EnqueuedAt,
		QueueWait:   in.QueueWait,
		in:          &in,
		dispatch:    entry.dispatch,
		classifier:  entry.classifier,
	})
}
