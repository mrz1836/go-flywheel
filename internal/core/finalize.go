package core

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/mrz1836/go-foundation/ctxutil"
)

// maxErrorMessage is the byte cap on a stored JobRun.error_message.
const maxErrorMessage = 4096

// Run-output bounds. A Result.Output is stored on its attempt's job_runs row,
// which every later read of the run returns, so its size is capped like any
// other per-attempt record.
const (
	// defaultMaxOutputBytes caps a stored output, as marshaled JSON, when
	// DriverOpts leaves MaxOutputBytes zero.
	defaultMaxOutputBytes = 64 * 1024
	// truncatedOutputHead is how many bytes of an oversized output's JSON its
	// TruncatedOutput keeps.
	truncatedOutputHead = 1024
)

// classifiedError is how the Runner hands the driver its verdict on a failed
// attempt without widening the Driver.Finalize signature: the Runner wraps the
// worker error with the error class it computed and the retry delay it chose
// (worker NextRetry override or config-driven backoff).
type classifiedError struct {
	cause      error
	class      ErrorClass
	retryDelay time.Duration
}

// Error returns the underlying cause's message.
func (e *classifiedError) Error() string { return e.cause.Error() }

// Unwrap exposes the cause for errors.Is/As.
func (e *classifiedError) Unwrap() error { return e.cause }

// FinalizeOutcome reports what a finalization actually persisted.
//
// It is deliberately not the same type as the internal finalizePlan: the plan is
// what the attempt's result implied, this is what the database ended up holding,
// and a superseded finalize is precisely the case where the two differ.
type FinalizeOutcome struct {
	// Superseded is true when the attempt no longer held the claim: the audit row
	// was written, unless it was purged with its job, and the job's state was left
	// untouched.
	Superseded bool
	// State is the job's state after finalization. When Superseded it is the
	// state the superseding claim left, read back rather than planned — which is
	// what distinguishes "cancelled underneath the attempt" from "reclaimed and
	// running again". It is empty only when the job no longer exists or is deleted.
	State JobState
	// RunOutcome is what was written to the audit row. It is the attempt's real
	// outcome even when Superseded: the attempt happened, and losing the claim
	// discards its effect on the job, not the record of the work.
	RunOutcome RunOutcome
	// ErrorClass is the classification written to the audit row, empty when the
	// attempt did not fail: a snooze, a cancel and an interruption have none, though
	// each may carry an error.
	ErrorClass ErrorClass
	// ScheduledAt is when the job next becomes claimable, as stored — set only
	// for a retry or a snooze. It is nil for a terminal state, when Superseded, and
	// for an interrupted job that was handed back, whose due time did not move.
	ScheduledAt *time.Time
	// EnqueuedChildren is the number of follow-ups enqueued; always zero when
	// Superseded.
	EnqueuedChildren int
	// Held is true when the job waits for its next attempt under a limit
	// (InsertOpts.Limit). It is then stored as held, and has given its place under the
	// limit back, while State is the verdict all the same, retryable or scheduled.
	Held bool
}

// finalizePlan is the state-machine decision for one finalization.
type finalizePlan struct {
	jobState   JobState
	runOutcome RunOutcome
	// scheduledAt is when a retry or a snooze is next due: the finish plus delay.
	scheduledAt      *time.Time
	delay            time.Duration
	finalizedAt      *time.Time
	maxAttemptsDelta int
	errorClass       *ErrorClass
	followUps        bool
}

// outcome is what a finalize that applies p reports.
func (p *finalizePlan) outcome() FinalizeOutcome {
	return FinalizeOutcome{
		State: p.jobState, RunOutcome: p.runOutcome, ErrorClass: deref(p.errorClass), ScheduledAt: p.scheduledAt,
	}
}

// spend makes p the plan of an attempt that counts against the job's budget: the job ends
// when the attempt was its last, or when final says that no other could do better, and is
// otherwise due again after delay.
func (p *finalizePlan) spend(raw RawJob, final bool, delay time.Duration, finishedAt time.Time) {
	if final || raw.Attempt >= raw.MaxAttempts {
		p.jobState, p.finalizedAt = StateDiscarded, &finishedAt
		return
	}
	when := finishedAt.Add(delay)
	p.jobState, p.scheduledAt, p.delay = StateRetryable, &when, delay
}

// planFinalize maps an attempt's result and error onto the job state machine.
// Cancellation and snooze take precedence over an error.
//
// A snooze is free: it must never advance the job toward discarded, because a
// worker that defers its own work has not failed. It is made free by raising
// max_attempts by one rather than by decrementing attempt — attempt is the
// dequeue counter and also the JobRun audit key (the job_runs(job_id, attempt)
// unique index), so it must stay strictly monotonic. Raising max_attempts
// preserves the retry headroom (max_attempts - attempt) exactly, which is the
// observable guarantee.
//
// An interruption (interruptedError) is free in the same way. The job is available
// again at once and keeps its due time, so it is claimed in its old place. That is the
// plan while the job has free interruptions left, which only its earlier runs say:
// Finalize counts them, and plans again when there are none (planAttempt).
// It has no error class, since it is no failure.
//
// The Runner leans on the snooze's precedence over an error when it defers a job
// of a kind it does not register: it finalizes a snooze carrying ErrUnknownKind,
// so the error reaches the audit row's error_message while the snooze is what
// the job takes.
func planFinalize(raw RawJob, result Result, workErr error, finishedAt time.Time) finalizePlan {
	switch {
	case result.Cancel:
		return finalizePlan{
			jobState: StateCancelled, runOutcome: OutcomeCancelled, finalizedAt: &finishedAt,
		}
	case result.Snooze != nil:
		when := finishedAt.Add(*result.Snooze)
		return finalizePlan{
			jobState: StateScheduled, runOutcome: OutcomeSnooze,
			scheduledAt: &when, delay: *result.Snooze, maxAttemptsDelta: 1,
		}
	case workErr != nil:
		class := ErrorTransient
		delay := defaultBackoff(raw.Attempt)
		switch v := verdictOf(workErr).(type) {
		case *interruptedError:
			return finalizePlan{jobState: StateAvailable, runOutcome: OutcomeInterrupted, maxAttemptsDelta: 1}
		case *classifiedError:
			if v.class != "" {
				class = v.class
			}
			if v.retryDelay > 0 {
				delay = v.retryDelay
			}
		}
		outcome := OutcomeError
		if class == ErrorTimeout {
			outcome = OutcomeTimeout
		}
		out := finalizePlan{runOutcome: outcome, errorClass: &class}
		out.spend(raw, class == ErrorPermanent || class == ErrorValidation, delay, finishedAt)
		return out
	default:
		return finalizePlan{
			jobState: StateSucceeded, runOutcome: OutcomeSuccess,
			finalizedAt: &finishedAt, followUps: true,
		}
	}
}

// planSpentInterruption is the plan for an interrupted attempt of a job that has been
// handed back for free as often as it may be. It spends the attempt as a failure would,
// with the delay the Runner chose, and it is an interruption all the same: the outcome
// stays, and there is no error class.
func planSpentInterruption(raw RawJob, stopped *interruptedError, finishedAt time.Time) finalizePlan {
	delay := stopped.retryDelay
	if delay <= 0 {
		delay = defaultBackoff(raw.Attempt)
	}
	out := finalizePlan{runOutcome: OutcomeInterrupted}
	out.spend(raw, false, delay, finishedAt)
	return out
}

// interruptionsSQL counts the attempts of one job that a shutdown interrupted, whether each
// was free or not. It reads the job's own runs, by job_runs_job_attempt. Two kinds are left
// out:
//
//   - A superseded one, whose outcome was never applied to the job.
//   - One that ran for no time. Its worker never started (handBack), so it says nothing
//     about the job. A worker that was stopped within its first millisecond records the same
//     duration and isn't counted either. That does no harm: it cost next to nothing, and it
//     took another shutdown, so no job can go round and round that way by itself.
const interruptionsSQL = `SELECT count(*) FROM job_runs WHERE job_id = $1 AND outcome = 'interrupted' ` +
	`AND duration_ms > 0 AND NOT superseded`

// planAttempt is planFinalize for a finalize on ex, its transaction. It reads the job's
// earlier interruptions for an attempt that was interrupted while its worker ran, and sends
// nothing for any other. The attempt's own run still reads started, so the count leaves it
// out.
func (d *baseDriver) planAttempt(
	ctx context.Context, ex Executor, raw RawJob, result Result, workErr error, finishedAt time.Time,
) (finalizePlan, error) {
	plan := planFinalize(raw, result, workErr, finishedAt)
	stopped, ok := verdictOf(workErr).(*interruptedError)
	if !ok || plan.runOutcome != OutcomeInterrupted || stopped.unstarted {
		return plan, nil
	}
	earlier, free := 0, d.opts.maxInterruptions()
	if free > 0 {
		if err := ex.QueryRow(ctx, interruptionsSQL, raw.ID).Scan(&earlier); err != nil {
			return finalizePlan{}, fmt.Errorf("jobs: count the job's interruptions: %w", err)
		}
	}
	if earlier >= free {
		return planSpentInterruption(raw, stopped, finishedAt), nil
	}
	return plan, nil
}

// truncate caps s at n bytes, cutting on a rune boundary so a multi-byte rune is
// never split. A raw byte slice would split a straddling rune and leave invalid
// UTF-8 in the stored error message (corrupting the audit trail, and failing the
// text insert outright on Postgres); backing the cut off to the previous rune
// start keeps the stored prefix valid.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// jobFinalizeUpdate is the jobs-row column set for a finalization.
//
// The lease token is cleared alongside leased_until on every transition, because
// every transition a finalization can make leaves the running state — even a
// snooze, a retry or an interruption, which return the job to the pool for a fresh
// claim to take under a fresh token.
//
// Its times are c's: the finish instant, and the next due time that instant
// plus the plan's delay.
func jobFinalizeUpdate(plan finalizePlan, c dbClock) map[string]any {
	upd := map[string]any{
		"state":        string(plan.jobState),
		"updated_at":   c.value(),
		"leased_until": nil,
		"lease_token":  nil,
	}
	if plan.scheduledAt != nil {
		upd["scheduled_at"] = c.plus(plan.delay)
	}
	if plan.finalizedAt != nil {
		upd["finalized_at"] = c.value()
	}
	if plan.maxAttemptsDelta != 0 {
		upd["max_attempts"] = sqlExpr{sql: "max_attempts + %s", arg: plan.maxAttemptsDelta}
	}
	return upd
}

// runFinalizeUpdate is the job_runs-row column set for a finalization.
//
// finished_at is write-once: COALESCE keeps a value already there. The only
// writer that can get there first is the lease sweep, which stamps a crashed stub
// with the reclaim instant — and an attempt that finishes after its lease was
// reclaimed finalizes superseded, late. Moving finished_at then would move the
// run into a different hour after the stats rollup may already have counted the
// hour it was in. The late finalize still records the attempt's real outcome and
// duration, which is what SupersedeEvent promises.
//
// job_state is the state the finalize applied, so it is written only when the
// finalize was not superseded — a superseded finalize applied nothing. Leaving
// the column out rather than writing NULL keeps the state the sweep may have
// recorded when it reclaimed the job from this attempt: available, or discarded
// when the crash spent the job's last attempt. The stats count a superseded run
// carrying a job state as the crash the sweep recorded, whatever outcome the
// late finalize writes beside it (see runAgg.observe), so the late finalize
// changes no hour the rollup has already counted.
//
// error_fingerprint is written for an attempt whose outcome is error or timeout,
// superseded or not — the failure is real either way — over kind, the job's, and
// the message as stored, or the value an ErrorFingerprinter in workErr's chain
// supplies (see fingerprintOf). Every other outcome leaves it NULL, a snooze
// that carries an error and an interruption included.
func runFinalizeUpdate(
	plan finalizePlan, result Result, workErr error, kind string, finished dbClock,
	durationMs, enqueued int, superseded bool, maxOutputBytes int,
) (map[string]any, error) {
	upd := map[string]any{
		"outcome":           string(plan.runOutcome),
		"finished_at":       finished.utc().fragment("COALESCE(finished_at, %s)"),
		"duration_ms":       durationMs,
		"cost_micros":       result.CostMicros,
		"enqueued_children": enqueued,
		"superseded":        superseded,
	}
	if !superseded {
		upd["job_state"] = string(plan.jobState)
	}
	if plan.errorClass != nil {
		upd["error_class"] = string(*plan.errorClass)
	}
	if workErr != nil {
		var stack string
		if panicked, ok := errors.AsType[*panicError](workErr); ok {
			stack = panicked.stack
		}
		message, payload, err := runErrorFields(workErr.Error(), stack)
		if err != nil {
			return nil, err
		}
		upd["error_message"] = message
		upd["error_payload"] = jsonOrNull(payload)
		if failedOutcome(plan.runOutcome) && plan.errorClass != nil {
			upd["error_fingerprint"] = fingerprintOf(kind, *plan.errorClass, message, workErr)
		}
	}
	if result.Output != nil {
		out, err := marshalRunOutput(result.Output, maxOutputBytes)
		if err != nil {
			return nil, &refusedResultError{cause: err, output: true}
		}
		upd["output"] = jsonOrNull(out)
	}
	return upd, nil
}

// runErrorFields renders a raw error message into the pair of job_runs columns
// that record it: the truncated error_message and its error_payload JSON. It is
// shared by the runtime's own finalize path and SeedRun, so a seeded row's error
// is byte-identical in shape to one a real failed attempt produced — same cap,
// same rune-safe cut, same payload keys.
//
// A NUL or invalid UTF-8 in either is replaced first (storableText), so no error
// text can fail the write that records it.
//
// The payload holds "message", the stored message. A message cut at the cap
// also carries "truncated": true and "message_bytes", its length before the
// cut, so a reader can tell a cut message from a whole one; error_message itself
// stays a plain prefix of what the worker returned. A recovered panic's stack,
// when given, is kept as "stack", at most 16 KiB.
func runErrorFields(message, stack string) (string, jsonText, error) {
	message = storableText(message)
	stored := truncate(message, maxErrorMessage)
	fields := map[string]any{"message": stored}
	if len(stored) < len(message) {
		fields["truncated"] = true
		fields["message_bytes"] = len(message)
	}
	if stack != "" {
		fields["stack"] = truncate(storableText(stack), maxPanicStack)
	}
	payload, err := json.Marshal(fields)
	if err != nil {
		return "", nil, fmt.Errorf("jobs: marshal error payload: %w", err)
	}
	return stored, jsonText(payload), nil
}

// TruncatedOutput is what a run stores in place of a Result.Output whose JSON
// is larger than DriverOpts.MaxOutputBytes. The attempt finalizes as it would
// have; only its record is cut. A reader recognizes the marker by its exact
// shape — an object of these three keys and no other, with $truncated true — and
// JobRunView.OutputTruncated reports it.
type TruncatedOutput struct {
	// Truncated is always true.
	Truncated bool `json:"$truncated"`
	// Bytes is the marshaled size of the output the worker returned.
	Bytes int `json:"$bytes"`
	// Head is the first 1,024 bytes of that marshaled JSON, cut on a rune
	// boundary. It is a preview, not JSON: it usually ends mid-value.
	Head string `json:"$head"`
}

// marshalRunOutput renders a worker's structured output into the job_runs.output
// payload. A nil output stores no value, leaving the column NULL, and an output
// whose JSON is larger than maxBytes stores a TruncatedOutput instead. A NUL or
// invalid UTF-8 in it is replaced (storableJSON), so output captured from a
// command or a response cannot fail the write that records the run. It is
// shared by the finalize path and SeedRun so both land the same bytes in the
// column ListRuns reads back.
func marshalRunOutput(output any, maxBytes int) (jsonText, error) {
	if output == nil {
		return nil, nil
	}
	out, err := json.Marshal(output)
	if err != nil {
		return nil, fmt.Errorf("jobs: marshal output: %w", err)
	}
	out = storableJSON(out)
	if len(out) <= maxBytes {
		return jsonText(out), nil
	}
	marker, err := json.Marshal(TruncatedOutput{
		Truncated: true,
		Bytes:     len(out),
		Head:      truncate(string(out), truncatedOutputHead),
	})
	if err != nil {
		return nil, fmt.Errorf("jobs: marshal truncated output: %w", err)
	}
	return jsonText(marker), nil
}

// Finalize applies one attempt's outcome — the run-row update, the jobs.state
// advance, and any follow-up inserts — in a single transaction, so a crash
// between the three cannot leave a job succeeded with its children unenqueued or
// its audit row still reading started.
//
// It returns what it persisted rather than what it planned. The two diverge
// whenever the attempt's claim was superseded, and the caller has no other way
// to tell: re-deriving the plan on the far side would produce the outcome the
// attempt *would* have had, which is exactly the wrong answer.
//
// An attempt whose job was purged while it ran has neither a claim nor a run
// row: it is superseded, with no state, and nothing is written.
//
// Its own statements are plain SQL on the transaction inTx opens: the stub's
// start (runStartedSQL), then advanceAttempt's (what follows the job's children and
// the fenced state advance), the state a superseding claim left
// (liveJobStateSQL), and recordAttempt's (the follow-up inserts, what the job's
// move sets off, and the run row with its finish entry). CompleteTx runs the
// same two halves on a worker's own transaction. An interrupted attempt sends one
// more, first, for its plan (planAttempt).
//
// When the Runner made the call (callClock), on PostgreSQL the database's now()
// is the finish in place of finishedAt: the job's updated_at and finalized_at,
// the run's finished_at, and the instant a retry's or a snooze's delay counts
// from. The state advance returns what it stored, so ScheduledAt is the stored
// due time, and the mark carries the stored finish. duration_ms is then measured
// from the Runner's own start reading, on the process's monotonic clock, rather
// than from the stub's stored start, a time the database's clock took.
//
// On SQLite the Runner's call stamps the clock's reading in the transaction, once it
// has the file, in place of finishedAt, for the same columns and the same delays,
// and hands it back. The finalize may have waited for the file for as long as a
// lease, and a finish stamped before the wait would land in the finish feed behind
// readers that have read past it (ListRunFinishes), and in an hour the stats may
// have counted already. duration_ms still ends at finishedAt.
func (d *baseDriver) Finalize(
	ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
) (FinalizeOutcome, error) {
	call := runtimeCallFrom(ctx)
	c := callClock(ctx, d.db, finishedAt)
	var stamped *time.Time // the finish the database's clock stamped, when it decided
	var out FinalizeOutcome

	// A recorded outcome must survive shutdown: a drain or cancel that cancels ctx
	// mid-finalize would otherwise roll back the worker's result. WithoutCancel
	// detaches the finalize transaction from ctx's cancellation while preserving
	// its values, so the clock and request id the inserts read still resolve.
	txCtx := context.WithoutCancel(ctx)

	err := inTx(txCtx, d.db, func(ex Executor) error {
		if call != nil && !c.postgres {
			c.at = processNow(txCtx)
		}
		plan, err := d.planAttempt(txCtx, ex, raw, result, workErr, c.at)
		if err != nil {
			return err
		}
		out = plan.outcome()
		var startedAt time.Time
		if err := ex.QueryRow(txCtx, runStartedSQL, runID).Scan(&startedAt); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				gone, readErr := jobGone(txCtx, ex, raw.ID)
				if readErr != nil {
					return fmt.Errorf("jobs: load run stub: %w", readErr)
				}
				if gone {
					// The job was purged with its runs while the attempt ran: the
					// claim is lost, and there is no run left to record it on.
					out.Superseded, out.State, out.ScheduledAt = true, "", nil
					return nil
				}
			}
			return fmt.Errorf("jobs: load run stub: %w", err)
		}
		if call != nil && !call.started.IsZero() {
			startedAt = call.started
		}
		durationMs := int(finishedAt.Sub(startedAt).Milliseconds())

		// Scope the state advance to the claim this attempt still holds. A
		// concurrent CancelJob or a lease-sweep reclaim moves the job out of
		// running and supersedes this finalize, so the UPDATE matches no row. We
		// honor that — no state advance, no follow-up enqueue — but still write the
		// job_runs audit row so the attempt is not lost, then return nil.
		//
		// The token is what makes the guard mean "this job is running under my
		// claim" rather than "this job is running". Without it a reclaimed job is
		// running again under a *different* attempt, the original attempt's
		// finalize still matches, and whichever attempt finishes first wins
		// regardless of which one holds the lease.
		adv, err := advanceAttempt(txCtx, ex, raw, plan, result, c, &out)
		if err != nil {
			return err
		}
		out.Superseded = !adv.held
		stamped = adv.finished
		if out.Superseded {
			// Nothing was scheduled or held, because nothing was written to the job at all.
			out.ScheduledAt, out.Held = nil, false
			// Read back the state the superseding claim left, inside the same
			// transaction. Reporting the plan's state would name a state nothing
			// wrote, and the real one is what tells a caller *how* the claim was
			// lost — cancelled underneath the attempt, or reclaimed and re-running.
			// It is one extra SELECT on a path that should be rare.
			var current string
			switch err := ex.QueryRow(txCtx, liveJobStateSQL, raw.ID).Scan(&current); {
			case err == nil:
				out.State = JobState(current)
			case errors.Is(err, sql.ErrNoRows):
				// Deleted out from under the attempt, or soft-deleted. There is no
				// state to report, and the zero value says exactly that.
				out.State = ""
			default:
				return fmt.Errorf("jobs: read superseded job state: %w", err)
			}
		}

		out.EnqueuedChildren, err = recordAttempt(
			txCtx, ex, d.opts, raw, runID, plan, adv, result, workErr, c, durationMs,
		)
		return err
	})
	if err != nil {
		// The transaction rolled back, so nothing was persisted and there is no
		// outcome to report. The zero value says so.
		return FinalizeOutcome{}, fmt.Errorf("jobs: finalize: %w", err)
	}
	switch {
	case call == nil:
	case stamped != nil:
		call.server, call.at = true, *stamped
	case !c.postgres:
		call.at = c.at
	}
	return out, nil
}

// jobExistsSQL counts a job by its id, soft-deleted or not.
const jobExistsSQL = `SELECT count(*) FROM jobs WHERE id = $1`

// jobGone reports whether no row has job id: it was purged, or retention removed
// it.
func jobGone(ctx context.Context, ex Executor, id string) (bool, error) {
	var n int64
	if err := ex.QueryRow(ctx, jobExistsSQL, id).Scan(&n); err != nil {
		return false, err
	}
	return n == 0, nil
}

// advancedJob is what the state advance of a finalize did (advanceAttempt).
type advancedJob struct {
	// held is whether the attempt still held the claim. When it didn't, nothing was
	// written to the job.
	held bool
	// finished is the finish the database's clock stamped, nil when it didn't decide.
	finished *time.Time
	// hasNext is whether the job has a list of what follows it (transition.HasNext).
	hasNext bool
}

// advanceAttempt is the first half of a finalize, on ex: it advances the job's
// state under the fence (advanceFinalized). What result asks to follow the end of the
// job's children, on a success, is folded into the advance, so it is written atomically
// under the fence and never on a superseded finalize. It is checked first
// (validateChildrenEnd), so a list that can't be stored fails the whole finalize rather
// than half of it. A run that asks for nothing leaves the list the row has: after a
// retry, children of an earlier run may still be at work.
//
// On PostgreSQL the live children the job already has are locked before its own row
// is written (lockLiveChildren): one that is ending has then either committed, or
// waits and finds the list. It matters for a child of a retried job, which may have
// looked for one while the job was finished, before its retry, and not have
// committed yet. The children come first because a child's finalize locks its own row
// and then its parent's: a parent that took its own first and then waited for that
// child would deadlock with it.
//
// Then the job's own row is locked against the children it does not know of, which may
// be looking for a list this moment (lockDeclaring).
//
// On SQLite the finalize's transaction has the file, so no child is ending beside
// it, and nothing is locked.
//
// A job under a limit that is to run again later is held until then (RawJob.heldBy), which gives
// its slot back.
//
// Its times are c's. Finalize and CompleteTx both run it, so the two cannot
// drift on what a completion writes to the job.
func advanceAttempt(
	ctx context.Context, ex Executor, raw RawJob, plan finalizePlan, result Result, c dbClock, out *FinalizeOutcome,
) (advancedJob, error) {
	upd := jobFinalizeUpdate(plan, c)
	if out.Held = raw.heldBy(plan); out.Held {
		upd["state"], upd["hold_reason"] = string(StateHeld), string(HoldDue)
		upd["hold_until"], upd["held_at"] = upd["scheduled_at"], c.value()
	}
	if plan.followUps && len(result.OnChildrenEnd) > 0 {
		list, err := validateChildrenEnd(ctx, result)
		if err != nil {
			return advancedJob{}, &refusedResultError{cause: err}
		}
		upd["on_children_end"] = jsonOrNull(list)
		if c.postgres {
			if err := lockLiveChildren(ctx, ex, raw.ID); err != nil {
				return advancedJob{}, err
			}
			if err := lockDeclaring(ctx, ex, raw.ID); err != nil {
				return advancedJob{}, err
			}
		}
	}
	adv, err := advanceFinalized(ctx, ex, upd, raw, c, out)
	if err != nil {
		return advancedJob{}, fmt.Errorf("jobs: advance job state: %w", err)
	}
	return adv, nil
}

// recordAttempt is the second half of a finalize, on ex, after adv, the first: the
// follow-up inserts of an attempt that still held its claim and what the job's move
// sets off (afterTransitions), then the run row with its finish entry, stamped with
// finished. It reports how many follow-ups were enqueued.
//
// The finishing job's metadata goes to every follow-up it inserts, so each inherits
// its trace context; it is decoded only when one is built.
//
// The move is reported for every outcome, a retry's, a snooze's and an interruption's too,
// whichever way the job ended. A superseded finalize moved nothing: a cancel or a sweep
// discard that took the claim reported the move itself, in the transaction that made it.
//
// The slot that the job had under a limit is free with every move but an interruption's, and comes
// last (freeSlots).
//
// Follow-ups whose unique keys other jobs hold are in the job's group only when their
// holders are. A finalize that asks for something to follow the group therefore stores
// how many are not (EndedJob.Skipped). A group of which none is left ends with the job
// itself, in the step, like any other.
func recordAttempt(
	ctx context.Context, ex Executor, opts DriverOpts, raw RawJob, runID string, plan finalizePlan, adv advancedJob,
	result Result, workErr error, finished dbClock, durationMs int,
) (int, error) {
	enqueued := 0
	if adv.held {
		if plan.followUps {
			var collided []string
			var err error
			if enqueued, collided, err = insertFollowUps(ctx, ex, opts, result.FollowUps, raw.ID, raw.Metadata); err != nil {
				return 0, err
			}
			if len(collided) > 0 && len(result.OnChildrenEnd) > 0 {
				skipped, err := outsideGroup(ctx, ex, raw.ID, collided)
				if err != nil {
					return 0, err
				}
				if skipped > 0 {
					if err := setListCount(ctx, ex, raw.ID, "skipped", skipped); err != nil {
						return 0, err
					}
				}
			}
		}
		followed := adv.hasNext || kindRegistryFrom(ctx).follows(raw.Kind)
		if err := afterTransitions(ctx, ex, []transition{finalizedMove(raw, runID, plan, followed, workErr)}); err != nil {
			return 0, err
		}
		if plan.jobState == StateAvailable {
			// An interrupted job can be claimed as soon as this commits. The process that
			// stops may not get to send the wake, and then a poll finds the job.
			noteRunnable(ctx, ex, raw.Queue)
		}
	}

	runUpd, err := runFinalizeUpdate(
		plan, result, workErr, raw.Kind, finished, durationMs, enqueued, !adv.held, opts.maxOutputBytes(),
	)
	if err != nil {
		return 0, err
	}
	if err := finalizeRunRow(ctx, ex, runID, runUpd); err != nil {
		err = fmt.Errorf("jobs: update run row: %w", err)
		if result.Output != nil && isDataException(err) {
			// The output is the one value of the row jsonb can still refuse: a number
			// beyond its range, say, in JSON the worker encoded itself.
			return 0, &refusedResultError{cause: err, output: true}
		}
		return 0, err
	}
	if adv.held && plan.jobState != StateAvailable {
		if err := freeSlots(ctx, ex, raw.Limit); err != nil {
			return 0, err
		}
	}
	return enqueued, nil
}

// heldBy reports whether a finalize by plan holds the job until its next attempt: a job under a
// limit gives its slot back while it waits for that, so no claim may take it at its time. One that a
// shutdown handed back keeps its slot.
func (raw *RawJob) heldBy(plan finalizePlan) bool {
	return raw.Limit.limited() && plan.scheduledAt != nil
}

// finalizedMove is the move a finalize made by plan, for the step. How the attempt went
// is told only for a job that something may follow: the run holds it for any other.
func finalizedMove(raw RawJob, runID string, plan finalizePlan, hasNext bool, workErr error) transition {
	m := transition{
		JobID: raw.ID, ParentJobID: raw.ParentJobID, From: StateRunning, To: plan.jobState,
		HasNext: hasNext, RunID: runID, ByAttempt: true,
	}
	if raw.heldBy(plan) {
		m.To = StateHeld
	}
	switch plan.jobState {
	case StateSucceeded:
		m.Reason = ReasonSucceeded
	case StateCancelled:
		m.Reason = ReasonCancelled
	case StateDiscarded:
		m.Reason = ReasonFailed
		if plan.runOutcome == OutcomeInterrupted {
			m.Reason = ReasonInterrupted
		}
	}
	if hasNext {
		m.ErrorClass = deref(plan.errorClass)
		if workErr != nil {
			m.Error = storableText(workErr.Error())
		}
	}
	return m
}

// advanceFinalized applies upd, a finalize's jobs column set, to raw's row under
// the fence (finalizeFenceSQL), on ex, and reports what it did: a fence that matched no
// row means that the attempt no longer held the claim.
//
// It also tells whether something follows the job, which the statement reads back
// (advanceReadingBack). On SQLite that costs a finalize about a tenth of its time, and most
// jobs have nothing that follows them. So where the claim found nothing (RawJob.lists), a
// plain UPDATE goes first, on the condition that there is still nothing. That it matched says
// both: the claim was held, and nothing follows. When it matches nothing, one of the two is
// not so, and the statement that tells which is sent, as for any other job.
//
// What the claim found is a hint alone, since a job can be given a list while it runs: a
// repair by Migrate converts what an older release wrote on it (convertObsolete).
func advanceFinalized(
	ctx context.Context, ex Executor, upd map[string]any, raw RawJob, c dbClock, out *FinalizeOutcome,
) (advancedJob, error) {
	if _, declares := upd["on_children_end"]; !c.postgres && raw.lists == listsNone && !declares {
		var a sqlArgs
		set := setList(&a, upd)
		n, err := ex.Exec(ctx, fmt.Sprintf(finalizeFenceSQL+noNextSQL, set, a.bind(raw.ID), a.bind(raw.LeaseToken)), a.vals...)
		if err != nil || n > 0 {
			return advancedJob{held: n > 0}, err
		}
	}
	return advanceReadingBack(ctx, ex, upd, raw, c, out)
}

// advanceReadingBack is advanceFinalized with a statement that reads back whether something
// follows the job.
//
// On PostgreSQL it returns the finish and the due time it stored too.
// When the database's clock decided (c.server), the stored due time replaces
// the plan's as out's ScheduledAt for a retry or a snooze, and the stored
// finish, in UTC, is returned for the caller's mark. Elsewhere out keeps the
// plan's, which are the stored ones, and the finish is nil.
func advanceReadingBack(
	ctx context.Context, ex Executor, upd map[string]any, raw RawJob, c dbClock, out *FinalizeOutcome,
) (advancedJob, error) {
	var (
		a                   sqlArgs
		finished, scheduled time.Time
		adv                 = advancedJob{held: true}
	)
	set := setList(&a, upd)
	query := fmt.Sprintf(finalizeFenceSQL, set, a.bind(raw.ID), a.bind(raw.LeaseToken)) + ` RETURNING ` + hasNextSQL
	var err error
	if c.postgres {
		err = ex.QueryRow(ctx, query+`, updated_at, scheduled_at`, a.vals...).Scan(&adv.hasNext, &finished, &scheduled)
	} else {
		err = ex.QueryRow(ctx, query, a.vals...).Scan(&adv.hasNext)
	}
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return advancedJob{}, nil
	case err != nil:
		return advancedJob{}, err
	case !c.server:
		return adv, nil
	}
	if out.ScheduledAt != nil {
		out.ScheduledAt = &scheduled
	}
	finished = finished.UTC()
	adv.finished = &finished
	return adv, nil
}

// runStartedSQL reads when a run stub started, by its primary key.
const runStartedSQL = `SELECT started_at FROM job_runs WHERE id = $1 LIMIT 1`

// finalizeFenceSQL advances a job's state under the fence: only a job still
// running under the attempt's own claim, and not soft-deleted, matches. The
// first %s is the SET list (setList); the other two are the job's id and the
// attempt's lease token, bound after the list's values.
const finalizeFenceSQL = `UPDATE jobs SET %s WHERE id = %s AND ` + runningSQL + ` AND lease_token = %s ` +
	`AND deleted_at IS NULL`

// noNextSQL narrows finalizeFenceSQL to a job that nothing follows (hasNextSQL).
const noNextSQL = ` AND on_end IS NULL AND on_children_end IS NULL`

// liveJobStateSQL reads one job's state by its id: the state a superseding
// claim left. A job that no longer exists, or was soft-deleted, has none.
const liveJobStateSQL = `SELECT state FROM jobs WHERE id = $1 AND deleted_at IS NULL LIMIT 1`

// attemptJobStateSQL reads the state of an attempt's own job by its id,
// soft-deleted or not, for the heartbeat after a lost claim: a job deleted right
// after it was cancelled is no less cancelled for its running worker.
const attemptJobStateSQL = `SELECT state FROM jobs WHERE id = $1 LIMIT 1`

// buildChildRow constructs the jobs row for one follow-up from fu, the finishing job's
// id, and d, the defaults of fu's kind (nil for none).
//
// Each routing field fu leaves zero takes d's, then the runtime's default: queue,
// priority, executor class, and tags from fu, max attempts, timeout and expiry from
// d alone, since a FollowUp names none of them.
//
// Its tags are fu's, else d's. Its metadata is fu's, merged over inherited (the
// finishing job's trace context) and under the context's request id, and stamped by
// the InsertHook of the Client ctx carries, the Runner's. A refused one fails the
// finalize; an inherited key never does. When the hook panics, the error wraps a
// *hookPanicError. What follows its end is fu.OnEnd and what fu's kind declares in the
// Registry ctx carries, each entry filled from its own kind's defaults there.
//
// A NUL or invalid UTF-8 in its args or metadata is replaced (storableJSON): the
// row is written in the transaction that records finished work, which PostgreSQL
// would otherwise refuse. A number it can't store has no such stand-in, and is refused here
// (checkJSONNumbers), on both databases.
//
// It preserves the child's asymmetry with a top-level Insert: a child may carry a
// UniqueKey and, when fu.Parent, a parent_job_id, but never a UniqueActiveKey.
//
// Its created_at, updated_at and default due time are now's: left zero for the
// insert to stamp with the database's now() when the database decides
// (insertArgsOn), its reading otherwise.
func buildChildRow(
	ctx context.Context, now dbClock, fu FollowUp, parentID string, d *kindDefaults, inherited traceContext,
) (jobRow, error) {
	payload, err := encodeArgs(fu.Args)
	if err != nil {
		return jobRow{}, fmt.Errorf("jobs: marshal child args: %w", err)
	}
	if err := checkJSONNumbers(payload); err != nil {
		return jobRow{}, fmt.Errorf("jobs: build follow-up %q: its args hold %w", fu.Kind, err)
	}
	routed := d.applyTo(InsertOpts{
		Queue: fu.Queue, Priority: fu.Priority, ExecutorClass: fu.ExecutorClass, Tags: fu.Tags, Limit: fu.Limit,
	})
	routed.ScheduleAt, routed.UniqueKey = fu.ScheduleAt, fu.UniqueKey
	if err := cmp.Or(checkExpiry(ctx, routed), routed.Limit.check()); err != nil {
		return jobRow{}, fmt.Errorf("jobs: build follow-up %q: %w", fu.Kind, err)
	}
	queue := orString(routed.Queue, defaultQueue)
	recordedParent := ""
	if fu.Parent {
		recordedParent = parentID
	}
	st, err := hookedStamp(ctx, insertHookFrom(ctx), InsertInfo{
		Kind: fu.Kind, Queue: queue, Source: InsertSourceFollowUp, SpawnedBy: parentID, ParentJobID: recordedParent,
	}, routed.Tags, fu.Metadata, ctxutil.RequestIDFrom(ctx), inherited)
	if err == nil {
		st.onEnd, err = storeOnEnd(fu.Kind, fu.OnEnd, kindRegistryFrom(ctx))
	}
	if err != nil {
		return jobRow{}, fmt.Errorf("jobs: build follow-up %q: %w", fu.Kind, err)
	}
	if len(fu.Metadata) > 0 { // the worker's own, whatever a hook adds
		own, _ := json.Marshal(fu.Metadata) // stampRow has encoded it
		if err := checkJSONNumbers(own); err != nil {
			return jobRow{}, fmt.Errorf("jobs: build follow-up %q: its metadata holds %w", fu.Kind, err)
		}
	}
	if fu.Parent {
		routed.Parent = &parentID
	}
	row := buildRow(now, fu.Kind, storableJSON(payload), routed)
	st.metadata = storableJSON(st.metadata)
	st.apply(&row)
	return row, nil
}

// finishLogInsert is the statement that records a run's finish in
// job_run_finishes, as a suffix over a row source exposing id and finished_at.
// The finish time is read back from the run row rather than passed in: the row
// holds the effective value, which for a late finalize of a stub the sweep
// already crashed is the sweep's (finished_at is write-once), so the log can
// never carry a second, different finish for one run. ON CONFLICT DO NOTHING is
// what absorbs that late finalize's repeat of the same entry.
const finishLogInsert = `INSERT INTO job_run_finishes (finished_at, run_id) SELECT finished_at, id FROM %s ` +
	`WHERE finished_at IS NOT NULL%s ON CONFLICT DO NOTHING`

// finalizeRunRow applies a finalize's job_runs column set to one run and logs
// the run's finish, on ex, the caller's transaction.
//
// On PostgreSQL the two are one statement — the UPDATE as a data-modifying CTE
// whose RETURNING feeds the log INSERT — so logging costs the finalize no extra
// round trip, and the UPDATE stays HOT-eligible because it still writes no
// indexed column. SQLite has no data-modifying CTE; it runs the two statements
// back to back, which in-process costs nothing worth folding away:
//
//	WITH u AS (UPDATE job_runs SET <setList(upd)> WHERE id = $n RETURNING id, finished_at)
//	INSERT INTO job_run_finishes (finished_at, run_id) SELECT finished_at, id FROM u
//	WHERE finished_at IS NOT NULL ON CONFLICT DO NOTHING
func finalizeRunRow(ctx context.Context, ex Executor, runID string, upd map[string]any) error {
	var a sqlArgs
	set := setList(&a, upd)
	if dialectOf(ex) == DialectPostgres {
		_, err := ex.Exec(ctx, `WITH u AS (UPDATE job_runs SET `+set+` WHERE id = `+a.bind(runID)+
			` RETURNING id, finished_at) `+fmt.Sprintf(finishLogInsert, "u", ""), a.vals...)
		return err
	}
	if _, err := ex.Exec(ctx, `UPDATE job_runs SET `+set+` WHERE id = `+a.bind(runID), a.vals...); err != nil {
		return err
	}
	_, err := ex.Exec(ctx, fmt.Sprintf(finishLogInsert, "job_runs", " AND id = $1"), runID)
	return err
}

// insertFollowUps inserts a worker's follow-up jobs on ex, the finalize's
// transaction, within opts' limit and chunk size, and reports how many were
// enqueued. A unique_key collision is skipped rather than fatal: the child
// is already enqueued, so the parent's finalization has nothing to correct and
// must not be rolled back over it. Each child takes its kind's Defaults from the
// Registry ctx carries, which is the Runner's when a Runner finalizes, and is
// stamped as spawned by parentID, the finishing job, by the InsertHook of the
// Client ctx carries, if any. A child whose tags or metadata are refused fails
// the call before anything is written. One on which the hook panics is inserted
// without what the hook adds, since the finishing job's work is done, and the call
// logs one warning, however many there are.
//
// The fan-out is bounded on both axes. A count over the configured limit fails
// with ErrFollowUpLimit before anything is written, so the finalize transaction
// rolls back and enqueues nothing — a loud failure in place of a silently
// truncated set. Within the limit the children are inserted in chunks — one
// bounded multi-row INSERT each, on the finalize tx directly (no sub-transaction,
// so the fan-out stays atomic with the state advance) — instead of one statement
// per child holding the row lock across the whole set. The count is the number of
// rows that actually landed, which each chunk's INSERT … RETURNING id reports: a
// colliding child is skipped by ON CONFLICT DO NOTHING and does not count. collided is
// the unique keys of the skipped ones that were to be children of parentID
// (FollowUp.Parent), one for each.
//
// parentMetadata is the finishing job's metadata. Its trace context is decoded
// once, here, and every child inherits it (see FollowUp.Metadata).
func insertFollowUps(
	ctx context.Context, ex Executor, opts DriverOpts, followUps []FollowUp, parentID string, parentMetadata []byte,
) (enqueued int, collided []string, err error) {
	if len(followUps) == 0 {
		return 0, nil, nil
	}
	if len(followUps) > opts.followUpLimit() {
		return 0, nil, ErrFollowUpLimit
	}

	inherited := traceContextOf(parentMetadata)
	now := clockOf(ctx, ex)
	rows := make([]jobRow, len(followUps))
	with := insertWith{expiry: true}
	warned := false
	for i, fu := range followUps {
		if err := validateRouting(fu.Kind, fu.Queue, fu.ExecutorClass); err != nil {
			return 0, nil, &refusedResultError{cause: err}
		}
		row, panicked, err := followUpRow(ctx, now, fu, parentID, inherited)
		if err != nil {
			return 0, nil, err
		}
		if panicked != nil && !warned {
			warned = true
			stepLoggerFrom(ctx).WarnContext(ctx, "jobs: a follow-up was enqueued without part of what was asked for",
				slog.String("kind", fu.Kind), slog.String("job_id", parentID),
				slog.String("reason", "what the InsertHook returned was left out: "+panicked.Error()))
		}
		if now.postgres && storableText(fu.UniqueKey) != fu.UniqueKey {
			// Replacing bytes could make two keys one and silently drop a child.
			return 0, nil, &refusedResultError{cause: newValidationError("follow-up unique key",
				"holds a NUL or invalid UTF-8, which PostgreSQL cannot store")}
		}
		rows[i] = row
		with.add(&row)
	}

	chunkSize := opts.followUpChunkSize(dialectOf(ex), with)
	for start := 0; start < len(rows); start += chunkSize {
		end := min(start+chunkSize, len(rows))
		landed, err := conflictInsertChunk(ctx, ex, rows[start:end])
		if err != nil {
			if isDataException(err) && insertHookFrom(ctx) == nil {
				// The worker asked for a time PostgreSQL has none for, say. With a hook in
				// play it may be the hook's metadata, which a later attempt may return
				// otherwise.
				err = &refusedResultError{cause: err}
			}
			return enqueued, nil, err
		}
		enqueued += len(landed)
		if len(landed) == end-start {
			continue
		}
		for _, row := range rows[start:end] {
			if _, ok := landed[row.ID]; !ok && row.ParentJobID != nil {
				collided = append(collided, deref(row.UniqueKey))
			}
		}
	}
	return enqueued, collided, nil
}

// followUpRow is buildChildRow for a finalize, which records work that is done. When the
// InsertHook panics on fu, the row is built without what the hook adds, and panicked is
// the panic. What can't be built without the hook either is the worker's own mistake, a
// *refusedResultError.
func followUpRow(
	ctx context.Context, now dbClock, fu FollowUp, parentID string, inherited traceContext,
) (row jobRow, panicked *hookPanicError, err error) {
	d := kindDefaultsFrom(ctx, fu.Kind)
	if row, err = buildChildRow(ctx, now, fu, parentID, d, inherited); err == nil {
		return row, nil, nil
	}
	unhooked, own := buildChildRow(withoutInsertClient(ctx), now, fu, parentID, d, inherited)
	if own != nil {
		return jobRow{}, nil, &refusedResultError{cause: own}
	}
	if panicked, ok := errors.AsType[*hookPanicError](err); ok {
		return unhooked, panicked, nil
	}
	return jobRow{}, nil, err // the hook's metadata was refused
}

// validateRouting rejects a follow-up whose kind the runtime keeps for its own
// (checkKind), or whose kind, queue or executor class holds a NUL or invalid UTF-8
// (unstorableRouting), naming the field.
func validateRouting(kind, queue string, class ExecutorClass) error {
	if err := checkKind(kind); err != nil {
		return err
	}
	if name := unstorableRouting(kind, queue, class); name != "" {
		return newValidationError("follow-up "+name, "holds a NUL or invalid UTF-8")
	}
	return nil
}
