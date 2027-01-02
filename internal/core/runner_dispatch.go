package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// dispatch runs one claimed job: it pre-allocates the audit stub, runs the
// worker outside any transaction with panic recovery, then finalizes, unless
// the worker completed the job in its own transaction (CompleteTx) and
// committed, which confirmCompletedInTx checks with one read.
//
// releasePermit returns this job's limiter permit, if it holds one. Its defer is
// the first statement so it is registered first and therefore runs last (LIFO),
// after the heartbeat stop and past every exit: the InsertRunStub failure, the
// unknown-kind deferral or discard, a recovered panic, a timeout, and a
// superseded finalize all return the permit.
//
// Its writes, the stub's among them, and the read that confirms a completion are tried
// again while the SQLite database is busy, and when PostgreSQL failed them for the sake of
// another transaction, for as long as patience says (writeRetry). The permit and the
// slot are held meanwhile. The heartbeat, which starts once the stub is written, goes on.
//
// Up to the stub it runs on ctxs.claim, and from there on ctxs.work, which the worker's
// context derives from. When the run has ended before the worker starts, the job is handed
// back without one (handBack).
func (r *Runner) dispatch(ctxs runContexts, raw RawJob, releasePermit func(), patience time.Duration) error {
	defer releasePermit()

	ctx := ctxs.work
	runID := ids.NewID()
	retry := writeRetry{logger: r.cfg.Logger, raw: raw, runID: runID, patience: patience}
	// The stub's call is marked, so on PostgreSQL a built-in driver stamps the
	// database's now() in place of startedAt, and hands back what it stored: the
	// attempt's wait is then measured on one clock. startedAt stays the
	// process's monotonic reading, which times the attempt.
	var stub *runtimeCall
	var startedAt time.Time
	if err := retry.stub(ctxs.claim, time.Now(), func() error {
		if err := r.giveKindList(ctxs.claim, &raw); err != nil {
			return err
		}
		stub, startedAt = &runtimeCall{}, processNow(ctx)
		return r.cfg.Driver.InsertRunStub(
			withRuntimeCall(ctxs.claim, stub), runID, raw, startedAt, r.cfg.ExecutorClass, r.executorID,
		)
	}); err != nil {
		if errors.Is(err, ErrClaimLost) {
			// The job was purged since the claim, or it is no longer this claim's: a
			// stub that waited long for a busy file may come after the sweep. Nothing
			// ran, so there is no attempt to report.
			r.cfg.Logger.WarnContext(ctx, "jobs: claim lost before the job started; not running it",
				slog.String("job_id", raw.ID), slog.String("kind", raw.Kind), slog.Int("attempt", raw.Attempt))
			return nil
		}
		return ctxs.claimFailed(err)
	}
	at := attemptTimes{started: startedAt, startedOn: startedAt}
	at.queueWait, _ = queueWaitOf(raw.ScheduledAt, startedAt)
	if stub.server {
		at.startedOn, at.startedByDatabase = stub.at, true
		at.queueWait = 0
		if stub.queueWaitMs != nil {
			at.queueWait = time.Duration(*stub.queueWaitMs) * time.Millisecond
		}
	}

	jobEv := JobEvent{JobID: raw.ID, RunID: runID, Kind: raw.Kind, Queue: raw.Queue, Attempt: raw.Attempt}

	entry, known := r.cfg.Registry.lookup(raw.Kind)
	if !known {
		return r.finalizeUnknownKind(ctx, raw, runID, jobEv, at, retry)
	}

	// The attempt's fields, under the keys the slog observer's own lines use, so
	// a worker's lines filter by queue or attempt, read the attempt against its
	// budget, and line up with the runtime's.
	logger := r.cfg.Logger.With(
		"job_id", raw.ID, "kind", raw.Kind, "queue", raw.Queue, "run_id", runID,
		"attempt", raw.Attempt, "max_attempts", raw.MaxAttempts,
	)
	if reqID := ctxutil.RequestIDFromMetadata(raw.Metadata); reqID != "" {
		ctx = ctxutil.WithRequestID(ctx, reqID)
		logger = logger.With("request_id", reqID)
	}

	// The run may have ended since the claim, which its own context tells sooner than the
	// interrupt does.
	if ctxs.caller.Err() != nil {
		return r.handBack(ctx, raw, runID, jobEv, at, retry)
	}

	// With CaptureLogs, the worker's logger also copies its lines into the
	// attempt's buffer. The capture is installed beneath the attributes above,
	// so it keeps only what the worker adds.
	var runLogs *runLogBuffer
	if r.cfg.CaptureLogs != nil {
		runLogs = newRunLogBuffer(ctx, *r.cfg.CaptureLogs, raw.ID, runID)
		logger = slog.New(newRunLogHandler(logger.Handler(), runLogs))
	}

	// The worker's progress reports reach the heartbeat through the sink, which
	// the Job carries for SetProgress, and its captured lines through the buffer.
	// Its CompleteTx reaches the heartbeat and this dispatch through the
	// completion, which shares the sink's allocation.
	attempt := &attemptState{completion: txCompletion{runner: r, raw: raw, runID: runID, started: startedAt}}
	hooks := attemptHooks{progress: &attempt.progress, logs: runLogs, completion: &attempt.completion}
	in := dispatchInput{
		ID:          raw.ID,
		Kind:        raw.Kind,
		Queue:       raw.Queue,
		RawArgs:     raw.Args,
		Attempt:     raw.Attempt,
		MaxAttempts: raw.MaxAttempts,
		ParentJobID: raw.ParentJobID,
		EnqueuedAt:  raw.CreatedAt,
		Tags:        raw.Tags,
		Metadata:    raw.Metadata,
		QueueWait:   at.queueWait,
		Logger:      logger,
		RunID:       runID,
		Progress:    hooks.progress,
		Completion:  hooks.completion,
	}

	r.cfg.Observer.OnStart(ctx, jobEv)

	// The worker's context ends with the run, for the cause ErrInterrupted. With
	// CooperativeCancel or CancelOnLostClaim the attempt's context also carries a
	// cancel of its own, which the heartbeat fires with the cause ErrJobCancelled
	// when it finds the job cancelled, or ErrClaimLost when it finds the claim
	// gone. The execution timeout derives from it, so context.Cause reports whichever
	// of them came first.
	workCtx := ctx
	if r.cfg.CooperativeCancel || r.cfg.CancelOnLostClaim {
		var cancelWork context.CancelCauseFunc
		workCtx, cancelWork = context.WithCancelCause(ctx)
		defer cancelWork(nil)
		hooks.cancel = cancelWork
	}

	// The attempt's last run-log write. It is registered before the heartbeat's
	// stop so it runs after it, once the finalize has returned and no heartbeat
	// write is in flight, and on a context detached from cancellation, as the
	// finalize's transaction is, so a drain does not lose the lines.
	if runLogs != nil {
		defer runLogs.flush(context.WithoutCancel(ctx), r.cfg.DB, r.cfg.Logger, true)
	}

	// Renewal runs for the whole attempt, finalize included. The deferred stop is
	// what stops renewal on every exit path — normal return, recovered panic,
	// and execution timeout alike.
	defer r.startHeartbeat(ctx, raw, runID, hooks)()

	var timeout time.Duration
	if panicked := recovering(func() { timeout = r.resolveTimeout(entry, raw) }); panicked != nil {
		// The worker isn't run without the bound it asked for. The attempt fails as one
		// whose worker panicked, inside the middleware as any other, which is bounded as
		// around a worker without a Timeout.
		r.warnPanicked(ctx, raw, "Timeout", panicked)
		timeout = r.cfg.DefaultTimeout
		entry.dispatch = func(context.Context, dispatchInput) (Result, error) { return Result{}, panicked }
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithTimeout(workCtx, timeout)
		defer cancel()
	}

	result, workErr := r.runWork(workCtx, entry, in)
	// What follows records the attempt and reports it. The run may have ended, and must not
	// take that with it: the Driver's writes, a host's own too, and what an Observer sends.
	ctx = context.WithoutCancel(ctx)
	at.finished = processNow(ctx)
	// From here on a renewal that finds the claim gone is not a lost claim: what
	// follows ends the claim itself, or finds it lost and reports it.
	attempt.completion.returned.Store(true)

	// A worker whose CompleteTx succeeded may already have committed the job's
	// completion with its own writes. When its run says so, there is nothing
	// left to finalize: what the worker returned after it is not recorded.
	if hooks.completion.done() {
		confirmed, err := r.confirmCompletedInTx(ctx, raw, jobEv, hooks.completion, workErr, &at, retry)
		if err != nil || confirmed {
			return err
		}
	}

	result, finalErr := r.settle(workCtx, entry, raw, result, workErr, hooks.completion)
	// Finalize first, then report what was actually persisted. Emitting the
	// outcome before the driver has applied it means a superseded attempt is
	// reported as a success it never had.
	//
	// Finalize runs on ctx, not on workCtx with its timeout and its cancel, so an attempt
	// that was stopped still records its outcome.
	finalizeCtx := r.stepContext(ctx)
	out, err := r.finalize(finalizeCtx, raw, runID, result, finalErr, &at, retry)
	// The finalize rolled back, so the attempt still holds its claim, and another
	// one records the refusal under the same fence. Left leased, the job would be
	// swept as crashed and its finished work run again, to be refused again. Any
	// other error is the database's, and the sweep recovers it. Two rounds settle
	// any result: the follow-ups or what follows them may be refused, then the output.
	// Each round is a write of its own to a busy database, tried again as the first.
	for round := 0; round < 2 && isRefusedResult(err); round++ {
		result, finalErr = refusedAttempt(result, finalErr, err)
		out, err = r.finalize(finalizeCtx, raw, runID, result, finalErr, &at, retry)
	}
	if err != nil {
		// Nothing was persisted, so there is nothing to report. Emitting an event
		// here would describe an outcome the database does not hold.
		return err
	}
	r.observe(ctx, raw, jobEv, out, finalErr, at)
	return nil
}

// giveKindList writes on raw's job, which the runner has just claimed, the list of what
// follows its end that its kind declares, when the claim found none there: a job whose
// insert didn't know the worker (Defaults). It comes before the run stub, so that a job
// whose worker has started has the list whoever ends it, a control too, which knows no
// worker. A kind that declares none costs nothing, and another kind one statement, once.
//
// It writes under the claim's fence, as the stub does: a job taken since is left alone.
// The statement looks for the list again, so it never replaces one.
func (r *Runner) giveKindList(ctx context.Context, raw *RawJob) error {
	if raw.hasKindList || !r.cfg.Registry.follows(raw.Kind) {
		return nil
	}
	err := addKindList(ctx, r.claimDB(), kindList(raw.Kind, r.cfg.Registry), func(a *sqlArgs) string {
		where := "id = " + a.bind(raw.ID) + " AND deleted_at IS NULL"
		if raw.LeaseToken != "" {
			where += " AND " + runningSQL + " AND lease_token = " + a.bind(raw.LeaseToken)
		}
		return where
	})
	raw.hasKindList = err == nil
	raw.lists = listsSome
	return err
}

// stepContext returns ctx carrying what a finalize inserts jobs with, without a change
// to the Driver interface: the Registry, so its follow-ups and continuations take their
// kinds' Defaults; the Client, whose InsertHook stamps them; the hub, so they wake their
// queues once the finalize commits; and the Logger, for what is left out of one. Only a
// finalize's context carries the Client, never a worker's.
func (r *Runner) stepContext(ctx context.Context) context.Context {
	ctx = withInsertClient(withKindRegistry(ctx, r.cfg.Registry), r.cfg.Client)
	return withStepLogger(withDefaultWakeups(ctx, r.cfg.Wakeups), r.cfg.Logger)
}

// refusedAttempt is what an attempt is recorded as when its finalize refused to
// store part of what the worker returned. A success becomes a permanent error
// carrying the refusal, since a retry would only return the same result. Any
// other attempt keeps its own verdict, with its error class and retry delay: it
// failed, snoozed, was cancelled or was interrupted whatever its output holds, and the
// refusal is added to its error message.
//
// What is recorded has no follow-ups and no OnChildrenEnd, and no output when the output is
// what was refused. The cost the worker reported is kept.
func refusedAttempt(result Result, workErr, refusal error) (Result, error) {
	kept := Result{
		Output: result.Output, CostMicros: result.CostMicros, Snooze: result.Snooze, Cancel: result.Cancel,
	}
	if refused, ok := errors.AsType[*refusedResultError](refusal); ok && refused.output {
		kept.Output = nil
	}
	switch {
	case workErr != nil:
		// The refusal is text alone, so the class is read from the worker's error.
		return kept, fmt.Errorf("%w (its result was not stored: %v)", workErr, refusal) //nolint:errorlint // see above
	case kept.Snooze != nil || kept.Cancel:
		return kept, fmt.Errorf("jobs: the attempt's result was not stored: %w", refusal)
	}
	return kept, &classifiedError{cause: refusal, class: ErrorPermanent}
}

// attemptTimes is when one attempt ran, as the Runner reports it.
type attemptTimes struct {
	// started and finished are the process's readings around the attempt, on its
	// monotonic clock: the attempt's duration is finished less started.
	started, finished time.Time
	// startedOn and finishedOn are the start and the finish the rows hold: what the
	// driver handed back on the call's mark, the database's now() or on SQLite the
	// time the finalize got the file, else started and finished.
	startedOn, finishedOn time.Time
	// startedByDatabase is set when the database's clock stamped startedOn.
	startedByDatabase bool
	// queueWait is how long the attempt waited for a worker, as its stub records
	// it.
	queueWait time.Duration
	// finalizeDuration is how long the finalize took.
	finalizeDuration time.Duration
}

// finalize calls Driver.Finalize for one attempt with its call marked, so a
// built-in driver stamps the database's now(), or on SQLite the clock's once it has
// the file, in place of at.finished, and measures duration_ms from at.started to
// at.finished. It fills in at's finishedOn and finalizeDuration, which includes the
// time it spent on tries that failed. The place that it freed under a limit is the Runner's
// to release (owe).
func (r *Runner) finalize(
	ctx context.Context, raw RawJob, runID string, result Result, finalErr error, at *attemptTimes, retry writeRetry,
) (FinalizeOutcome, error) {
	var call *runtimeCall
	var out FinalizeOutcome
	err := retry.result(ctx, "finalize", func() (err error) {
		call = &runtimeCall{started: at.started, releases: true}
		out, err = r.cfg.Driver.Finalize(withRuntimeCall(ctx, call), raw, runID, result, finalErr, at.finished)
		if err != nil {
			// It may have committed all the same, and then nothing else says that the slot is free. To
			// release one that isn't changes nothing.
			r.owe(raw.Limit)
		}
		return err
	})
	if err != nil {
		return out, err
	}
	at.finalizeDuration = processNow(ctx).Sub(at.finished)
	at.finishedOn = at.finished
	if !call.at.IsZero() {
		at.finishedOn = call.at
	}
	if out.Held {
		r.gate.learn()
	}
	freed := call.freed
	if !out.Superseded && (out.Held || !hasPlace(out.State)) {
		freed = append(freed, raw.Limit) // a Driver of the host's own says so by its outcome alone
	}
	r.owe(freed...)
	return out, nil
}

// observe reports one finalized attempt: OnSupersede when the driver persisted
// nothing, otherwise OnFinish and — when the job will run again — OnRetry.
//
// It is a projection of what the driver persisted and derives nothing of its
// own. If it called planFinalize a second time, the runner and the driver would
// compute the same state-machine decision independently and could diverge, and the
// observer would be told an outcome the driver had not agreed to.
func (r *Runner) observe(
	ctx context.Context, raw RawJob, ev JobEvent, out FinalizeOutcome, finalErr error, at attemptTimes,
) {
	duration := at.finished.Sub(at.started)

	if out.Superseded {
		r.cfg.Observer.OnSupersede(ctx, SupersedeEvent{
			JobEvent:   ev,
			Outcome:    out.RunOutcome,
			State:      out.State,
			Duration:   duration,
			LeaseToken: raw.LeaseToken,
		})
		return
	}

	// The wait the run stub recorded, so the event and the row agree to the
	// millisecond.
	r.cfg.Observer.OnFinish(ctx, FinishEvent{
		JobEvent:         ev,
		Outcome:          out.RunOutcome,
		ErrorClass:       out.ErrorClass,
		Err:              finalErr,
		State:            out.State,
		MaxAttempts:      raw.MaxAttempts,
		Duration:         duration,
		FinalizeDuration: at.finalizeDuration,
		QueueWait:        at.queueWait,
	})

	if out.State == StateRetryable {
		// The delay runs from the finish the row holds, on the clock that stamped
		// the due time.
		var delay time.Duration
		if out.ScheduledAt != nil {
			delay = out.ScheduledAt.Sub(at.finishedOn)
		}
		r.cfg.Observer.OnRetry(ctx, RetryEvent{
			JobEvent:    ev,
			NextAttempt: ev.Attempt + 1,
			Delay:       delay,
			ErrorClass:  out.ErrorClass,
		})
	}
}

// resolveTimeout selects the execution timeout for an attempt, preferring the
// per-job timeout, then the worker's per-kind Timeouter, then the runner's
// DefaultTimeout. A zero result means no timeout is applied.
func (r *Runner) resolveTimeout(entry registryEntry, raw RawJob) time.Duration {
	if raw.TimeoutMs != nil && *raw.TimeoutMs > 0 {
		return time.Duration(*raw.TimeoutMs) * time.Millisecond
	}
	if entry.timeouter != nil {
		if d := entry.timeouter.Timeout(); d > 0 {
			return d
		}
	}
	return r.cfg.DefaultTimeout
}

// runWork invokes the worker, recovering a panic into an error so the executor
// survives it. A panicking worker must cost one attempt, not the whole process:
// the recovered value becomes an ordinary job error that retries under the
// normal backoff, and the other in-flight jobs on this runner are unaffected.
// The error keeps the stack at the panic, cut at 16 KiB, which the finalize
// records in the run's error_payload; its message stays the short panic text.
//
// With RunnerConfig.Middleware the chain runs in the worker's place, so this
// recovery covers a middleware's panic too. The end of the chain recovers the
// worker's own panic first (runAttempt), so each middleware sees it as an error.
// Without middleware the worker is called directly, and nothing is built.
//
// An error that can't be read counts as a panic too. A nil pointer to an error type isn't
// a nil error, and its Error panics, which in the finalize would end the process.
func (r *Runner) runWork(
	ctx context.Context, entry registryEntry, in dispatchInput,
) (result Result, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			result, err = Result{}, recoveredPanic(rec)
		}
	}()
	if r.chain != nil {
		result, err = r.runChain(ctx, entry, in)
	} else {
		result, err = entry.dispatch(ctx, in)
	}
	if err != nil {
		_ = err.Error()
	}
	return result, err
}

// settle turns what an attempt returned into the result and error its finalize
// records, with the Runner's retry delay on a classified failure, and on an interruption,
// which waits for it only when it spends an attempt.
func (r *Runner) settle(
	workCtx context.Context, entry registryEntry, raw RawJob, result Result, workErr error, completion *txCompletion,
) (Result, error) {
	result, err := settle(workCtx, result, workErr, completion, func(err error) error {
		return r.classify(workCtx, entry, err, raw)
	})
	if stopped, ok := err.(*interruptedError); ok { //nolint:errorlint // settle's own, not one the worker wrapped
		stopped.retryDelay = r.retryDelay(workCtx, entry, workErr, raw)
	}
	return result, err
}

// conflictSnooze is the longest an attempt whose CompleteTx lost to another
// transaction waits before the job is due again. The wait is random, so that jobs
// which met don't meet again.
const conflictSnooze = time.Second

// settle is the verdict an attempt's return comes to: the Result and error the
// finalize records, which planFinalize maps onto the job's state. The Runner's
// dispatch and Attempt.Outcome both decide through it, so a middleware is told
// the verdict the Runner applies. classify turns an error no named outcome
// claimed into a *classifiedError; the Runner's also picks the retry delay.
//
// A worker error under a cancel of the attempt (cause ErrJobCancelled) records
// the cancel it was rather than a failure: the error stays unclassified, so the
// run reads outcome cancelled with no error class, as its job does. The cancel
// already took the claim, so the finalize is superseded and applies nothing to
// the job.
//
// Otherwise a worker that set Result.Cancel or Result.Snooze itself keeps them,
// and planFinalize's order applies, so the Result takes precedence over any
// error. Failing that, an error carrying Cancel, Snooze or Permanent (Cancel
// first, then Snooze, then Permanent) steers the job before classify runs, so
// neither the worker's Classifier nor the deadline override reaches an outcome
// the worker asked for by name.
//
// Any other error of an attempt that the end of its run stopped (endedWithRun) is an
// *interruptedError, unless the worker's return is a verdict on the job itself
// (judgesTheJob). What the error says doesn't matter: a command that was killed, or a
// connection that was cut, has a text of its own. An attempt that something else stopped
// first, its execution timeout say, has the verdict of that.
//
// completion is the attempt's (nil for none). When its last CompleteTx lost to
// another transaction (lostConflict), the work was done and only its timing was
// wrong, so the job is snoozed for a moment rather than failed, with the error on its
// run. That holds whatever the error the worker returned says, and whatever its
// Classifier makes of it, with the same exception. An interruption comes first: it hands
// the job on at once.
func settle(
	workCtx context.Context, result Result, workErr error, completion *txCompletion, classify func(error) error,
) (Result, error) {
	switch {
	case workErr == nil:
		return result, nil
	case errors.Is(context.Cause(workCtx), ErrJobCancelled):
		result.Cancel = true
		return result, fmt.Errorf("%w: %w", ErrJobCancelled, workErr)
	}
	if !result.Cancel && result.Snooze == nil {
		if outcome, ok := outcomeFromError(workErr); ok {
			switch {
			case outcome.cancel:
				// Unclassified, like a cancel under the attempt: the run reads
				// outcome cancelled with the message and no error class.
				result.Cancel = true
				return result, workErr
			case outcome.snooze != nil:
				// A snooze takes precedence over an error in planFinalize, so the
				// error reaches only the run's error_message.
				result.Snooze = outcome.snooze
				return result, workErr
			default:
				return result, &classifiedError{cause: workErr, class: ErrorPermanent}
			}
		}
		if !judgesTheJob(workErr) {
			if endedWithRun(workCtx) {
				return result, &interruptedError{cause: workErr}
			}
			if completion.lostConflict() {
				wait := rand.N(conflictSnooze) //nolint:gosec // jitter, not security
				result.Snooze = &wait
				return result, workErr
			}
		}
	}
	return result, classify(workErr)
}

// judgesTheJob reports whether a worker's error is a verdict on its job that neither
// the end of its run nor a conflict in its CompleteTx explains: the input is invalid,
// which no other run changes, or the worker panicked, which is a fault of its own.
func judgesTheJob(workErr error) bool {
	if errors.Is(workErr, ErrValidation) || errors.Is(workErr, ErrDecodeArgs) {
		return true
	}
	_, panicked := errors.AsType[*panicError](workErr)
	return panicked
}

// classify wraps a worker error with the Runner's verdict — the error class
// (errorClassOf) and the retry delay (retryDelay) — for the Driver to apply. A
// Classify that panics is logged and gives no answer, so the attempt takes what it
// would without the method.
func (r *Runner) classify(ctx context.Context, entry registryEntry, workErr error, raw RawJob) error {
	class, panicked := errorClassOf(entry.classifier, workErr)
	if panicked != nil {
		r.warnPanicked(ctx, raw, "Classify", panicked)
	}
	return &classifiedError{cause: workErr, class: class, retryDelay: r.retryDelay(ctx, entry, workErr, raw)}
}

// retryDelay is how long raw waits for its next attempt when this one is spent: what the
// worker's Retryable says, else the exponential backoff. A NextRetry that panics is logged
// and gives no answer.
func (r *Runner) retryDelay(ctx context.Context, entry registryEntry, workErr error, raw RawJob) time.Duration {
	var delay time.Duration
	if entry.retryable != nil {
		if panicked := recovering(func() { delay = entry.retryable.NextRetry(workErr, raw.Attempt) }); panicked != nil {
			r.warnPanicked(ctx, raw, "NextRetry", panicked)
		}
	}
	if delay <= 0 {
		delay = r.backoff(raw.Attempt)
	}
	return delay
}

// warnPanicked logs that method, an optional one of raw's worker, panicked.
func (r *Runner) warnPanicked(ctx context.Context, raw RawJob, method string, panicked *panicError) {
	r.cfg.Logger.WarnContext(ctx, "jobs: a worker's method panicked",
		slog.String("method", method), slog.String("job_id", raw.ID), slog.String("kind", raw.Kind),
		slog.Int("attempt", raw.Attempt), slog.String("panic", fmt.Sprint(panicked.value)))
}

// errorClassOf is the class a failed attempt's error is recorded under, given
// the worker's Classifier (nil for none). It reads nothing else, so the Runner
// and Attempt.Outcome classify alike.
//
// Args that failed to decode are a validation error whatever the worker's
// Classifier would say: the worker never ran, so it has nothing to decide, and a
// Classifier that reads every unknown error as transient would otherwise retry
// bytes that can never decode until the attempt budget is spent.
//
// Otherwise a worker error wrapping ErrValidation defaults to validation, the
// Classifier's class replaces that default, and an execution-timeout deadline
// overrides both.
//
// A Classifier that panics names no class. panicked is its panic, for the Runner to
// log, and nil when it didn't.
func errorClassOf(classifier Classifier, workErr error) (class ErrorClass, panicked *panicError) {
	if errors.Is(workErr, ErrDecodeArgs) {
		return ErrorValidation, nil
	}
	class = ErrorTransient
	// A worker's own ErrValidation is a validation failure, which retrying
	// cannot fix. It is the default in place of transient, so a Classifier that
	// returns a class still wins.
	if errors.Is(workErr, ErrValidation) {
		class = ErrorValidation
	}
	if classifier != nil {
		panicked = recovering(func() {
			if c := classifier.Classify(workErr); c != "" {
				class = c
			}
		})
	}
	// An execution-timeout deadline always classifies as timeout, overriding any
	// worker classifier, so a hung attempt is distinguishable in the audit trail.
	if errors.Is(workErr, context.DeadlineExceeded) {
		class = ErrorTimeout
	}
	return class, panicked
}
