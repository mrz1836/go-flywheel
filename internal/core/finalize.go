package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/mrz1836/go-foundation/backoff"
	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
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
	// attempt carried no error.
	ErrorClass ErrorClass
	// ScheduledAt is when the job next becomes claimable, as stored — set only
	// for a retry or a snooze, nil for a terminal state and when Superseded.
	ScheduledAt *time.Time
	// EnqueuedChildren is the number of follow-ups enqueued; always zero when
	// Superseded.
	EnqueuedChildren int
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
// The Runner leans on the snooze's precedence over an error when it defers a job
// of a kind it does not register: it finalizes a snooze carrying ErrUnknownKind,
// so the error reaches the audit row's error_message while the snooze is what
// the job takes.
//
//nolint:gocognit // one switch over the four mutually exclusive outcomes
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
		if ce, ok := errors.AsType[*classifiedError](workErr); ok {
			if ce.class != "" {
				class = ce.class
			}
			if ce.retryDelay > 0 {
				delay = ce.retryDelay
			}
		}
		outcome := OutcomeError
		if class == ErrorTimeout {
			outcome = OutcomeTimeout
		}
		out := finalizePlan{runOutcome: outcome, errorClass: &class}
		permanent := class == ErrorPermanent || class == ErrorValidation
		if permanent || raw.Attempt >= raw.MaxAttempts {
			out.jobState = StateDiscarded
			out.finalizedAt = &finishedAt
		} else {
			when := finishedAt.Add(delay)
			out.jobState = StateRetryable
			out.scheduledAt, out.delay = &when, delay
		}
		return out
	default:
		return finalizePlan{
			jobState: StateSucceeded, runOutcome: OutcomeSuccess,
			finalizedAt: &finishedAt, followUps: true,
		}
	}
}

// expBackoff is the exponential retry ladder shared by the Runner's
// configurable backoff and the driver's fallback: base, doubling once per
// attempt past the first, capped at maxDelay. The canonical implementation lives
// in go-foundation/backoff; this thin wrapper keeps the call sites and their
// tests unchanged.
func expBackoff(base, maxDelay time.Duration, attempt int) time.Duration {
	return backoff.Exponential(base, maxDelay, attempt)
}

// defaultBackoff is the fallback retry delay when the Runner supplied none.
func defaultBackoff(attempt int) time.Duration {
	return expBackoff(time.Second, time.Minute, attempt)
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
// snooze or a retry, which return the job to the pool for a fresh claim to take
// under a fresh token.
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
// that carries an error included.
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
// start (runStartedSQL), then advanceAttempt's (the barrier's declaration and
// the fenced state advance), the state a superseding claim left
// (liveJobStateSQL), and recordAttempt's (the follow-up inserts, what the job's
// move sets off, and the run row with its finish entry). CompleteTx runs the
// same two halves on a worker's own transaction.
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
	plan := planFinalize(raw, result, workErr, finishedAt)
	call := runtimeCallFrom(ctx)
	c := callClock(ctx, d.db, finishedAt)
	var stamped *time.Time // the finish the database's clock stamped, when it decided
	out := FinalizeOutcome{
		State:       plan.jobState,
		RunOutcome:  plan.runOutcome,
		ScheduledAt: plan.scheduledAt,
	}
	if plan.errorClass != nil {
		out.ErrorClass = *plan.errorClass
	}

	// A recorded outcome must survive shutdown: a drain or cancel that cancels ctx
	// mid-finalize would otherwise roll back the worker's result. WithoutCancel
	// detaches the finalize transaction from ctx's cancellation while preserving
	// its values, so the clock and request id the inserts read still resolve.
	txCtx := context.WithoutCancel(ctx)

	err := inTx(txCtx, d.db, func(ex Executor) error {
		if call != nil && !c.postgres {
			c.at = processNow(txCtx)
			plan = planFinalize(raw, result, workErr, c.at)
			out.ScheduledAt = plan.scheduledAt
		}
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
		advanced, finished, err := advanceAttempt(txCtx, ex, d.opts, raw, plan, result, c, &out)
		if err != nil {
			return err
		}
		out.Superseded = !advanced
		stamped = finished
		if out.Superseded {
			// Nothing was scheduled, because nothing was written to the job at all.
			out.ScheduledAt = nil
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
			txCtx, ex, d.opts, raw, runID, plan, result, workErr, c, durationMs, out.Superseded,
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

// advanceAttempt is the first half of a finalize, on ex: it advances the job's
// state under the fence (advanceFinalized) and reports whether the attempt
// still held the claim, and the finish the database's clock stamped when it
// decided. A barrier that result declares on a success is folded into the
// advance, so it is written atomically under the fence and never on a
// superseded finalize. It is validated first, against opts' ceiling, so a
// too-wide or childless barrier fails the whole finalize rather than
// half-declaring itself.
//
// On PostgreSQL the live children the job already has are updated before its own
// row is (updateLiveChildren): one that is ending has then either committed, or
// waits and finds the barrier. A finalize that enqueues no child updates them once
// more, after its own row (hasLiveChild), and this first update is needed all the
// same, for two reasons. The first is the lock order. A child of a retried parent
// that still has its first run's barrier locks its own row and then the parent's, so
// a parent that locked its own row first and then waited for that child would
// deadlock with it. The second is a child in a REPEATABLE READ transaction, which
// goes by its old snapshot, and so misses the barrier, unless its own row has
// changed. When this finalize does enqueue a child, nothing else changes it.
//
// On SQLite the finalize's transaction has the file, so no child is ending beside
// it, and nothing is updated.
//
// Its times are c's. Finalize and CompleteTx both run it, so the two cannot
// drift on what a completion writes to the job.
func advanceAttempt(
	ctx context.Context, ex Executor, opts DriverOpts, raw RawJob, plan finalizePlan, result Result, c dbClock,
	out *FinalizeOutcome,
) (advanced bool, finished *time.Time, err error) {
	upd := jobFinalizeUpdate(plan, c)
	if plan.followUps && result.Barrier != nil {
		if err := validateBarrier(result, opts.barrierMaxChildren()); err != nil {
			return false, nil, &refusedResultError{cause: err}
		}
		kind, specJSON, err := resolveBarrierColumns(ctx, ex, raw, result.Barrier)
		if errors.Is(err, sql.ErrNoRows) {
			// The job was purged under the attempt, so the fence has no row to match.
			return false, nil, nil
		}
		if err != nil {
			return false, nil, err
		}
		upd["barrier_kind"] = kind
		upd["barrier_spec"] = jsonOrNull(specJSON)
		if c.postgres {
			if _, err := updateLiveChildren(ctx, ex, raw.ID); err != nil {
				return false, nil, err
			}
		}
	}
	advanced, finished, err = advanceFinalized(ctx, ex, upd, raw, c, out)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: advance job state: %w", err)
	}
	return advanced, finished, nil
}

// recordAttempt is the second half of a finalize, on ex: the follow-up inserts
// of an attempt that was not superseded and what the job's move sets off
// (afterTransitions), then the run row with its finish entry, stamped with
// finished. It reports how many follow-ups were enqueued.
//
// The finishing job's metadata goes to every row it inserts, so each inherits
// its trace context; it is decoded only when one is built.
//
// The move is reported for every outcome, a retry's and a snooze's too. When it
// ends the job, its parent's barrier, if it declared one, may now be complete:
// whichever way the job ended, so a half-failed generation still gets its
// finalizer. A superseded finalize moved nothing: a cancel or a sweep discard that
// took the claim reported the move itself, in the transaction that made it.
//
// A finalize that declares a barrier and enqueues none of its children has its own
// barrier checked too (transition.NoChildEnqueued): with every child's unique key
// already taken, no child of the generation is left to finish and run the check. A
// child it did enqueue is pending, and keeps the barrier waiting as ever.
func recordAttempt(
	ctx context.Context, ex Executor, opts DriverOpts, raw RawJob, runID string, plan finalizePlan,
	result Result, workErr error, finished dbClock, durationMs int, superseded bool,
) (int, error) {
	enqueued := 0
	if !superseded {
		childless := false
		if plan.followUps {
			var children int
			var err error
			enqueued, children, err = insertFollowUps(ctx, ex, opts, result.FollowUps, raw.ID, raw.Metadata)
			if err != nil {
				return 0, err
			}
			childless = result.Barrier != nil && children == 0
		}
		if _, err := afterTransitions(ctx, ex, []transition{{
			JobID: raw.ID, ParentJobID: raw.ParentJobID, From: StateRunning, To: plan.jobState,
			Metadata: raw.Metadata, NoChildEnqueued: childless,
		}}); err != nil {
			return 0, err
		}
	}

	runUpd, err := runFinalizeUpdate(
		plan, result, workErr, raw.Kind, finished, durationMs, enqueued, superseded, opts.maxOutputBytes(),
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
	return enqueued, nil
}

// advanceFinalized applies upd, a finalize's jobs column set, to raw's row under
// the fence (finalizeFenceSQL), on ex, and reports whether the attempt still
// held the claim: false means the fence matched no row.
//
// On PostgreSQL the statement returns the finish and the due time it stored.
// When the database's clock decided (c.server), the stored due time replaces
// the plan's as out's ScheduledAt for a retry or a snooze, and the stored
// finish, in UTC, is returned for the caller's mark. Elsewhere out keeps the
// plan's, which are the stored ones, and the finish is nil.
func advanceFinalized(
	ctx context.Context, ex Executor, upd map[string]any, raw RawJob, c dbClock, out *FinalizeOutcome,
) (bool, *time.Time, error) {
	var a sqlArgs
	set := setList(&a, upd)
	query := fmt.Sprintf(finalizeFenceSQL, set, a.bind(raw.ID), a.bind(raw.LeaseToken))
	if !c.postgres {
		n, err := ex.Exec(ctx, query, a.vals...)
		return n > 0, nil, err
	}
	var finished, scheduled time.Time
	switch err := ex.QueryRow(ctx, query+` RETURNING updated_at, scheduled_at`, a.vals...).
		Scan(&finished, &scheduled); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil, nil
	case err != nil:
		return false, nil, err
	}
	if !c.server {
		return true, nil, nil
	}
	if out.ScheduledAt != nil {
		out.ScheduledAt = &scheduled
	}
	finished = finished.UTC()
	return true, &finished, nil
}

// runStartedSQL reads when a run stub started, by its primary key.
const runStartedSQL = `SELECT started_at FROM job_runs WHERE id = $1 LIMIT 1`

// finalizeFenceSQL advances a job's state under the fence: only a job still
// running under the attempt's own claim, and not soft-deleted, matches. The
// first %s is the SET list (setList); the other two are the job's id and the
// attempt's lease token, bound after the list's values.
const finalizeFenceSQL = `UPDATE jobs SET %s WHERE id = %s AND state = 'running' AND lease_token = %s ` +
	`AND deleted_at IS NULL`

// liveJobStateSQL reads one job's state by its id: the state a superseding
// claim left. A job that no longer exists, or was soft-deleted, has none.
const liveJobStateSQL = `SELECT state FROM jobs WHERE id = $1 AND deleted_at IS NULL LIMIT 1`

// attemptJobStateSQL reads the state of an attempt's own job by its id,
// soft-deleted or not, for the heartbeat after a lost claim: a job deleted right
// after it was cancelled is no less cancelled for its running worker.
const attemptJobStateSQL = `SELECT state FROM jobs WHERE id = $1 LIMIT 1`

// buildChildRow constructs the jobs row for one follow-up from fu, the spawning
// job's id, and d, the defaults of fu's kind (nil for none), stamped for source
// as spawned by spawnedBy.
//
// Each routing field fu leaves zero takes d's, then the runtime's default: queue,
// priority, executor class, and tags from fu, max attempts and timeout from d
// alone, since a FollowUp names neither.
//
// Its tags are fu's, else d's. Its metadata is fu's, merged over inherited (the
// trace context of the job whose finalize inserts the row; zero on every other
// path) and under the context's request id, and stamped by the InsertHook of
// the Client ctx carries (the Runner's on a finalize, the Scheduler's on a
// sweep; none on a control's context). A refused one fails the transaction that
// inserts the row; an inherited key never does.
//
// A NUL or invalid UTF-8 in its args or metadata is replaced (storableJSON): the
// row is written in the transaction that records finished work, which PostgreSQL
// would otherwise refuse.
//
// It preserves the child's asymmetry with a top-level Insert: a child may carry a
// UniqueKey and, when fu.Parent, a parent_job_id, but never a UniqueActiveKey. It
// is shared by insertFollowUps (the chunked fan-out) and the barrier's
// continuation, so they cannot drift on a child's row shape.
//
// Its created_at, updated_at and default due time are now's: left zero for the
// insert to stamp with the database's now() when the database decides
// (insertArgsOn), its reading otherwise.
func buildChildRow(
	ctx context.Context, now dbClock, fu FollowUp, parentID, spawnedBy string, source InsertSource, d *kindDefaults,
	inherited traceContext,
) (jobRow, error) {
	payload, err := json.Marshal(fu.Args)
	if err != nil {
		return jobRow{}, fmt.Errorf("jobs: marshal child args: %w", err)
	}
	routed := d.applyTo(InsertOpts{
		Queue: fu.Queue, Priority: fu.Priority, ExecutorClass: fu.ExecutorClass, Tags: fu.Tags,
	})
	queue := orString(routed.Queue, defaultQueue)
	recordedParent := ""
	if fu.Parent {
		recordedParent = parentID
	}
	st, err := stampRow(ctx, insertHookFrom(ctx), InsertInfo{
		Kind: fu.Kind, Queue: queue, Source: source, SpawnedBy: spawnedBy, ParentJobID: recordedParent,
	}, routed.Tags, fu.Metadata, ctxutil.RequestIDFrom(ctx), inherited)
	if err != nil {
		return jobRow{}, fmt.Errorf("jobs: build follow-up %q: %w", fu.Kind, err)
	}
	row := jobRow{
		ID:            ids.NewID(),
		CreatedAt:     now.stamp(),
		UpdatedAt:     now.stamp(),
		Metadata:      storableJSON(st.metadata),
		Kind:          fu.Kind,
		Queue:         queue,
		Args:          storableJSON(payload),
		Priority:      orInt(routed.Priority, defaultPriority),
		State:         string(StateAvailable),
		MaxAttempts:   orInt(routed.MaxAttempts, defaultMaxAttempts),
		ScheduledAt:   now.stamp(),
		ExecutorClass: string(routed.ExecutorClass),
		Tags:          st.tags,
	}
	if routed.Timeout > 0 {
		ms := int(routed.Timeout.Milliseconds())
		row.TimeoutMs = &ms
	}
	if fu.ScheduleAt != nil {
		row.ScheduledAt = *fu.ScheduleAt
	}
	if fu.UniqueKey != "" {
		uk := fu.UniqueKey
		row.UniqueKey = &uk
	}
	if fu.Parent {
		row.ParentJobID = &recordedParent
	}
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
// the call before anything is written.
//
// The fan-out is bounded on both axes. A count over the configured limit fails
// with ErrFollowUpLimit before anything is written, so the finalize transaction
// rolls back and enqueues nothing — a loud failure in place of a silently
// truncated set. Within the limit the children are inserted in chunks — one
// bounded multi-row INSERT each, on the finalize tx directly (no sub-transaction,
// so the fan-out stays atomic with the state advance) — instead of one statement
// per child holding the row lock across the whole set. The count is the number of
// rows that actually landed, which each chunk's INSERT … RETURNING id reports: a
// colliding child is skipped by ON CONFLICT DO NOTHING and does not count.
// children is how many of them are children of parentID (FollowUp.Parent).
//
// parentMetadata is the finishing job's metadata. Its trace context is decoded
// once, here, and every child inherits it (see FollowUp.Metadata).
func insertFollowUps(
	ctx context.Context, ex Executor, opts DriverOpts, followUps []FollowUp, parentID string, parentMetadata []byte,
) (enqueued, children int, err error) {
	if len(followUps) == 0 {
		return 0, 0, nil
	}
	if len(followUps) > opts.followUpLimit() {
		return 0, 0, ErrFollowUpLimit
	}

	inherited := traceContextOf(parentMetadata)
	now := clockOf(ctx, ex)
	rows := make([]jobRow, len(followUps))
	for i, fu := range followUps {
		if err := validateRouting("follow-up", fu.Kind, fu.Queue, fu.ExecutorClass); err != nil {
			return 0, 0, &refusedResultError{cause: err}
		}
		row, err := buildChildRow(ctx, now, fu, parentID, parentID, InsertSourceFollowUp,
			kindDefaultsFrom(ctx, fu.Kind), inherited)
		if err != nil {
			// The insert hook's metadata may be what was refused. Only a follow-up
			// that cannot be built without the hook is the worker's own mistake.
			if _, own := buildChildRow(withoutInsertClient(ctx), now, fu, parentID, parentID, InsertSourceFollowUp,
				kindDefaultsFrom(ctx, fu.Kind), inherited); own != nil {
				return 0, 0, &refusedResultError{cause: own}
			}
			return 0, 0, err
		}
		if now.postgres && storableText(fu.UniqueKey) != fu.UniqueKey {
			// Replacing bytes could make two keys one and silently drop a child.
			return 0, 0, &refusedResultError{cause: newValidationError("follow-up unique key",
				"holds a NUL or invalid UTF-8, which PostgreSQL cannot store")}
		}
		rows[i] = row
	}

	chunkSize := opts.followUpChunkSize(dialectOf(ex))
	for start := 0; start < len(rows); start += chunkSize {
		end := min(start+chunkSize, len(rows))
		landed, err := conflictInsertChunk(ctx, ex, rows[start:end])
		if err != nil {
			return enqueued, children, err
		}
		enqueued += len(landed)
		for i := range rows[start:end] {
			if _, ok := landed[rows[start+i].ID]; ok && rows[start+i].ParentJobID != nil {
				children++
			}
		}
	}
	return enqueued, children, nil
}

// validateRouting rejects a kind, queue or executor class that holds a NUL or
// invalid UTF-8, naming the field: what is a "follow-up" or a "barrier".
// PostgreSQL cannot store one, and replacing its bytes, as a payload's are, would
// send the job to a worker or a queue nobody named.
func validateRouting(what, kind, queue string, class ExecutorClass) error {
	for _, f := range [...]struct{ name, value string }{
		{"kind", kind}, {"queue", queue}, {"executor class", string(class)},
	} {
		if storableText(f.value) != f.value {
			return newValidationError(what+" "+f.name, "holds a NUL or invalid UTF-8")
		}
	}
	return nil
}
