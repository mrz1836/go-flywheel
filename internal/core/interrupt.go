package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// claimGrace is how long, at most, the statements around a claim may go on once the context
// the Runner was run with has ended. On a short lease it is less (splitContext). A database
// that is up answers in far less, and one that isn't holds Run open for this long.
const claimGrace = 2 * time.Second

// deadlineSlack is how long a context may take to end once its deadline has passed, before
// endedWithRun takes it for one that goes on.
const deadlineSlack = 100 * time.Millisecond

// runContexts are the contexts of one call of run, or of one step. There is one set of them
// for all its claims and attempts.
type runContexts struct {
	// caller is what the caller gave. Its end is the end of the run: it stops the claims
	// and interrupts the attempts.
	caller context.Context //nolint:containedctx // the three travel together
	// claim is for the runtime's statements up to a worker's start: the claim, the kind's
	// list and the run stub. It has caller's values, and ends a short while after it.
	//
	// On caller itself, a claim that PostgreSQL had committed could lose its answer, and its
	// jobs would wait for the sweep on a lease that nobody holds. The delay is bounded, so a
	// database that doesn't answer these can't hold Run open for longer. A finalize has no
	// such bound: the outcome of work that was done is worth waiting for.
	claim context.Context //nolint:containedctx // as caller
	// work is the workers'. It has caller's values and deadline, and ends with it, for the
	// cause ErrInterrupted however that was (interruptCause). Everything else of an attempt
	// runs on it too: what must outlive the end takes it without its cancellation.
	work context.Context //nolint:containedctx // as caller
}

// splitContext returns the contexts for a call that was given ctx, and what releases them
// once every attempt it started is over. Until then the interrupt has to stay armed.
//
// The runtime's statements don't end sooner than they would on ctx, so on SQLite none that
// is in flight is cancelled earlier: see loopContext for what that can cost.
func (r *Runner) splitContext(ctx context.Context) (split runContexts, release func()) {
	claim, endClaim := context.WithCancel(context.WithoutCancel(ctx))
	work, interrupt := context.WithCancelCause(newWorkerContext(ctx))
	grace := min(r.cfg.LeaseDuration/heartbeatDivisor, claimGrace)
	disarm := context.AfterFunc(ctx, func() {
		interrupt(interruptCause(ctx))
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-timer.C:
			endClaim()
		case <-claim.Done():
		}
	})
	return runContexts{caller: ctx, claim: claim, work: work}, func() {
		disarm()
		endClaim()
		interrupt(nil)
	}
}

// interruptCause is why the workers of a run on ctx, which has ended, are stopped:
// ErrInterrupted, and beside it the cause that ctx was cancelled with, when it had one of its
// own, such as the signal of signal.NotifyContext. A deadline isn't named: context.DeadlineExceeded is how a worker knows its own timeout.
func interruptCause(ctx context.Context) error {
	switch cause := context.Cause(ctx); cause { //nolint:errorlint // these very errors: a cause that wraps one is the host's
	case context.Canceled, context.DeadlineExceeded:
		return ErrInterrupted
	default:
		return fmt.Errorf("%w: %w", ErrInterrupted, cause)
	}
}

// claimFailed is err, of a statement on c.claim, with the end of the run beside it once
// that has come: claim outlives the run, so its own error can't say what ended it, and a
// caller of RunUntilIdle looks for its deadline.
func (c runContexts) claimFailed(err error) error {
	if ended := c.caller.Err(); err != nil && ended != nil && !errors.Is(err, ended) {
		return fmt.Errorf("%w: %w", ended, err)
	}
	return err
}

// workerContext is what a worker's context derives from: a context that never ends by
// itself, and that says when the run it belongs to will.
type workerContext struct {
	context.Context //nolint:containedctx // caller's values, without its end

	caller context.Context //nolint:containedctx // what the Runner was run with
}

// callerContextKey is the key a workerContext carries its caller's context under
// (endedWithRun).
type callerContextKey struct{}

// newWorkerContext returns the workerContext of a run on caller. An attempt looks up a
// dozen values, so what it embeds is a context.WithValue: called through this type, the
// Value method of a context.WithoutCancel allocates each time.
func newWorkerContext(caller context.Context) workerContext {
	return workerContext{
		Context: context.WithValue(context.WithoutCancel(caller), callerContextKey{}, caller), caller: caller,
	}
}

// Deadline is the caller's.
func (c workerContext) Deadline() (time.Time, bool) { return c.caller.Deadline() }

// endedWithRun reports whether an attempt on ctx, its worker's context or one derived from
// it, was stopped by the end of its run rather than by something that came first: its
// execution timeout, or a cancel of its own.
//
// The interrupt is delivered on a goroutine of its own. A worker that noticed the end in
// another way may return before that, so a ctx that has no cause yet is judged by the run.
// Even the run may not have been told: a connection that has its deadline from ctx's times
// out in the same instant, and its reader can be the first to go on. So where the deadline
// has passed, the end is waited for, briefly (deadlineSlack). The deadline alone is no end:
// the loop goes by the context, and would claim the job again at once.
func endedWithRun(ctx context.Context) bool {
	if cause := context.Cause(ctx); cause != nil {
		return errors.Is(cause, ErrInterrupted)
	}
	caller, ok := ctx.Value(callerContextKey{}).(context.Context)
	if !ok {
		return false
	}
	if deadline, has := caller.Deadline(); has && caller.Err() == nil && !time.Now().Before(deadline) {
		timer := time.NewTimer(deadlineSlack)
		defer timer.Stop()
		select {
		case <-caller.Done():
		case <-timer.C:
		}
	}
	return caller.Err() != nil
}

// verdict is what the Runner made of an attempt that its worker's error ended: a
// *classifiedError for a failure, an *interruptedError for a shutdown.
type verdict interface {
	error

	isVerdict()
}

func (*classifiedError) isVerdict()  {}
func (*interruptedError) isVerdict() {}

// verdictOf returns the verdict on the attempt whose finalize is given workErr, or nil for an
// error with none. It is the outermost one, beneath what refusedAttempt put around it. A
// verdict further in is on another job: a worker that runs jobs itself may return the error
// its Observer was told of one (FinishEvent.Err).
func verdictOf(workErr error) verdict {
	v, _ := errors.AsType[verdict](workErr)
	return v
}

// interruptedError is the Runner's verdict on an attempt that a shutdown stopped, as
// classifiedError is on a failed one: the worker's error, and the delay before the next
// attempt when this one is spent (DriverOpts.MaxInterruptions). The plan goes by the type
// and not by ErrInterrupted, which a worker may return for any reason. It wraps that too,
// for a Driver of the host's own.
type interruptedError struct {
	cause      error
	retryDelay time.Duration
	// unstarted is set for an attempt whose worker never started. Nothing ran, so nothing
	// is spent, however often the job was interrupted before.
	unstarted bool
}

// Error is ErrInterrupted's text, then the worker's error, which may have that text already:
// at its start when a worker returns context.Cause(ctx), and further on from net/http, which
// puts the cause at the end of its own error.
func (e *interruptedError) Error() string {
	text, prefix := e.cause.Error(), ErrInterrupted.Error()
	if strings.HasPrefix(text, prefix) {
		return text
	}
	text = strings.TrimSuffix(strings.Replace(text, prefix+": ", "", 1), ": "+prefix)
	return prefix + ": " + text
}

// Unwrap exposes ErrInterrupted and the worker's error for errors.Is and errors.As.
func (e *interruptedError) Unwrap() []error { return []error{ErrInterrupted, e.cause} }

// handBack settles a claimed job whose run ended before its worker started, without running
// anything: no OnStart, no middleware, no heartbeat, as for a kind nobody registers
// (finalizeUnknownKind). It is an interrupted attempt that ran for no time, which is always
// free: its finish is its start too, so the run's duration is zero, and no later
// interruption counts it (interruptionsSQL).
//
// A finalize error returns as it does for any attempt, with no observer event: nothing was
// persisted.
func (r *Runner) handBack(
	ctx context.Context, raw RawJob, runID string, ev JobEvent, at attemptTimes, retry writeRetry,
) error {
	ctx = context.WithoutCancel(ctx)
	at.finished = processNow(ctx)
	at.started = at.finished
	stopped := &interruptedError{cause: ErrInterrupted, unstarted: true}
	out, err := r.finalize(r.stepContext(ctx), raw, runID, Result{}, stopped, &at, retry)
	if err != nil {
		return err
	}
	r.observe(ctx, raw, ev, out, stopped, at)
	return nil
}
