package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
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

// Driver is the database seam the Runner and Scheduler reach through. It has
// two implementations — driver_postgres.go (FOR UPDATE SKIP LOCKED) and
// driver_sqlite.go (BEGIN IMMEDIATE + serialized claim) — so the runtime code
// above it never sees the SQL dialect.
//
// A Driver that wraps another, for metrics or tracing, should also have the
// method
//
//	Unwrap() Driver
//
// returning the Driver it wraps. It is optional, and no part of this interface.
// Through it the runtime finds the built-in driver inside, and holds the wrapper
// to what that driver needs: NewRunner's ErrSQLiteConcurrency and the refusal of
// a driver built on a transaction, and the DriverOpts limits CompleteTx applies.
// Without it a wrapper is taken for a Driver of the host's own: the two checks
// are skipped, and CompleteTx applies the default limits.
type Driver interface {
	// Dequeue atomically claims up to limit ready jobs from the given queues for
	// the given executor class, leasing each for the lease duration. Unless
	// claimAny is set, it claims only jobs whose executor_class equals class or is
	// the empty wildcard. A claimed job has its state advanced to running and its
	// attempt incremented.
	Dequeue(ctx context.Context, queues []string, class ExecutorClass, claimAny bool, limit int, lease time.Duration) ([]RawJob, error)

	// InsertRunStub commits a job_runs row with outcome started before the
	// worker runs, so a side-effect FK to runID resolves through a crash. class
	// is recorded as the run's executor_class. A job whose row is gone (purged
	// since the claim) gets no run: it returns an error wrapping ErrClaimLost, and
	// the Runner drops the attempt without running it.
	//
	// The four methods that take a time (InsertRunStub, Finalize, RenewLease,
	// Sweep) take it from their caller. When the Runner or the Scheduler is the
	// caller, the built-in drivers on PostgreSQL use the database's now() in its
	// place, unless the context carries a clock (clock.WithClock), so every
	// process in a fleet stamps and compares on one clock. A direct call uses
	// the time it passes.
	InsertRunStub(ctx context.Context, runID string, raw RawJob, startedAt time.Time, class ExecutorClass, execID string) error

	// Finalize runs, in one transaction, the run-row outcome update, the
	// jobs.state advance, and any follow-up inserts. A follow-up colliding with
	// an existing unique_key is skipped, not fatal.
	//
	// It reports what it actually persisted, which is not always what the
	// attempt's result implied: an attempt whose claim was superseded has its
	// audit row written and nothing else. The caller is expected to report the
	// returned outcome rather than re-deriving one from the result.
	Finalize(
		ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
	) (FinalizeOutcome, error)

	// RenewLease extends a claimed job's lease, scoped to the claim that holds
	// it. It reports whether the claim is still held: false means the claim was
	// superseded — swept, cancelled, or otherwise released — and the caller must
	// stop renewing.
	//
	// It never returns an error for a lost claim. Losing a claim is an outcome,
	// not a failure: it is the ordinary consequence of a lease expiring, and a
	// caller that had to distinguish it from a database error by inspecting one
	// would get it wrong.
	RenewLease(ctx context.Context, jobID, leaseToken string, until time.Time) (held bool, err error)

	// InsertChild writes one follow-up job through ex, skipping a unique_key
	// collision without error.
	InsertChild(ctx context.Context, ex Executor, fu FollowUp, parentID string) error

	// Sweep reclaims jobs whose lease has expired (state running, leased_until
	// older than now by DriverOpts.ReclaimGrace, which the built-in drivers
	// apply), in bounded batches, and marks each stale run stub crashed. A
	// reclaimed job returns to available unless its crashed attempt was its last
	// (attempt >= max_attempts), or, when DriverOpts.MaxCrashes is positive, its
	// MaxCrashes-th crash: that job is discarded and finalized at now, as a failed
	// last attempt is, so a job whose process dies on every attempt ends instead
	// of looping. Each crashed stub records the state the reclaim applied.
	//
	// The stub it crashes is the reclaimed attempt's, and no other. An older
	// attempt that a retry with RetryOpts.AllowRunning left running keeps its stub
	// started until it returns, so one reclaim is one crashed attempt.
	// It reports how many jobs were reclaimed in total across every batch,
	// returned and discarded alike.
	//
	// The built-in drivers also report each reclaimed job on ctx, batch by batch
	// as each commits, which is how Scheduler.Sweep fills SweepEvent.Jobs. A Driver
	// that wraps a built-in one keeps that report as long as it passes ctx through
	// to it; one that never reaches a built-in driver reports the count alone.
	//
	// Each batch is its own transaction, so a deep backlog never becomes one
	// long lock-holding statement — the case that arises exactly when the system
	// is already in trouble, because a backlog that deep is what an executor
	// pool leaves when it dies holding its whole lease set.
	//
	// It loops until the backlog is drained or ctx is cancelled, and reports the
	// count reclaimed so far alongside the context error. Completed batches are
	// committed and are not rolled back, so a cancelled sweep is partial
	// progress rather than none. The batch in flight when the cancel arrives
	// rolls back whole — its jobs stay running and the next sweep collects them,
	// which makes an interrupted sweep work redone rather than work lost.
	//
	// One Sweep does not guarantee a drained backlog. On PostgreSQL a batch is
	// taken with FOR UPDATE SKIP LOCKED, so a short batch may mean a concurrent
	// sweeper holds the rest rather than that none remain. The next sweep takes
	// them.
	Sweep(ctx context.Context, now time.Time) (reclaimed int, err error)
}

// maxDriverWraps bounds how many wrappers builtinDriver looks through, so an
// Unwrap that leads back to itself ends. No real stack of decorators comes near it.
const maxDriverWraps = 100

// builtinDriver returns the built-in driver d is, or wraps through Unwrap methods
// (see Driver), and nil for a Driver of the host's own: one with no Unwrap on the
// way, one whose Unwrap returns nil, or a cycle. It is how every check that
// depends on the concrete driver finds it.
func builtinDriver(d Driver) Driver {
	for range maxDriverWraps {
		switch d.(type) {
		case *postgresDriver, *sqliteDriver:
			return d
		}
		wrapper, ok := d.(interface{ Unwrap() Driver })
		if !ok {
			return nil
		}
		d = wrapper.Unwrap()
	}
	return nil
}

// defaultSweepBatchSize is the number of expired leases reclaimed per
// transaction when DriverOpts leaves SweepBatchSize zero.
//
// It is a bound, not a tuning knob to switch off: there is no value of
// SweepBatchSize, zero or negative, that produces an unbounded transaction.
const defaultSweepBatchSize = 1000

// Follow-up fan-out bounds applied when DriverOpts leaves them zero. A worker's
// Result.FollowUps is inserted inside the finalize transaction, so an unbounded
// fan-out is an unbounded, lock-holding transaction: the insert is chunked, and
// the total is capped.
const (
	// defaultFollowUpChunk is the number of child rows per INSERT during finalize.
	// Like defaultSweepBatchSize it is a bound, not a knob to switch off.
	defaultFollowUpChunk = 500
	// defaultFollowUpLimit is the maximum children one attempt may enqueue. A
	// larger fan-out is a design error: spawn a fan-out coordinator job instead of
	// returning N children from one attempt.
	defaultFollowUpLimit = 10000
	// defaultBarrierMaxChildren caps a barrier-bearing generation. It shares
	// defaultFollowUpLimit's value but is a separate bound: a barrier adds an
	// O(children) completion count per child finalize on top of the cheap chunked
	// insert FollowUpLimit bounds, so an operator may want to cap it independently.
	defaultBarrierMaxChildren = 10000
	// defaultReclaimGrace is how long a lease must be expired before the sweep
	// reclaims it, when DriverOpts.ReclaimGrace is left zero. It is sized to ride
	// out a typical managed-database failover, which commonly outlasts the lease.
	defaultReclaimGrace = time.Minute
)

// DriverOpts configures a Driver's batching behavior and its lease sweep's crash
// budget. The zero value selects the documented defaults, and no field is ever
// unbounded.
type DriverOpts struct {
	// SweepBatchSize is the number of expired leases reclaimed per transaction.
	// Zero or negative selects 1,000, and above 5,000 reads 5,000.
	//
	// It bounds transaction duration and lock-hold time, and on PostgreSQL it
	// also bounds the statement's bind-parameter count — the reclaim binds one
	// parameter per row, and the extended protocol rejects a statement carrying
	// more than 65,535 of them outright.
	SweepBatchSize int

	// FollowUpChunkSize is the number of child rows per INSERT when a finalize
	// enqueues a worker's Result.FollowUps. Zero or negative selects
	// defaultFollowUpChunk. It bounds how long the finalize transaction holds its
	// row lock while fanning out.
	FollowUpChunkSize int

	// FollowUpLimit is the maximum number of children one attempt may enqueue.
	// Zero or negative selects defaultFollowUpLimit. A worker returning more than
	// this fails the finalize with ErrFollowUpLimit rather than silently
	// truncating, and the Runner discards the job with that error — the fan-out is removed as a way to make the runtime hold an
	// unbounded lock.
	FollowUpLimit int

	// MaxOutputBytes caps a stored Result.Output, measured as the JSON it
	// marshals to. Zero or negative selects 65,536 (64 KiB). An output over the
	// cap is not stored: the attempt records a TruncatedOutput in its place —
	// the output's marshaled size and its first 1,024 bytes — and finalizes as it
	// would have, so a worker that returns megabytes costs its run row about a
	// kilobyte. JobRunView.OutputTruncated reports the marker. SeedRun applies
	// the default.
	MaxOutputBytes int

	// BarrierMaxChildren caps the children of a generation that carries a
	// Result.Barrier. Zero or negative selects defaultBarrierMaxChildren. A wider
	// barrier fails the finalize with ErrBarrierTooWide. It is a separate, and often
	// tighter, bound than FollowUpLimit: the barrier's per-child completion count
	// makes a barrier-bearing generation cost O(children²), where a plain fan-out is
	// O(children).
	BarrierMaxChildren int

	// MaxCrashes, when positive, also discards a job on its MaxCrashes-th crashed
	// attempt. Zero or negative gives crashes no budget of their own: a crash spends
	// one attempt, and the job is discarded when its attempts are used up.
	MaxCrashes int

	// ReclaimGrace is how long a lease must have been expired before the sweep
	// reclaims it: a job is reclaimed when its leased_until is older than now minus
	// the grace. Zero selects defaultReclaimGrace (60 seconds); a negative value
	// disables the grace, so the sweep reclaims a lease the moment it expires.
	//
	// The grace is what lets a running job survive a database outage. While the
	// database is unreachable no renewal can land, so every lease lapses even
	// though every worker is healthy; when the database returns, the next sweep
	// would otherwise reclaim all of them before their runners have renewed, and
	// each job would run twice at once. Within the grace a runner's first renewal
	// after the outage still holds its claim, because renewal is fenced on the
	// lease token and not on the expiry.
	//
	// It also lengthens recovery from a real crash: a job whose runner died is
	// reclaimed about lease + grace + the sweep interval after its last renewal.
	// Size it to the longest database outage or failover to ride out.
	ReclaimGrace time.Duration
}

// reclaimGrace resolves the reclaim grace: zero selects the default and a
// negative value disables it.
func (o DriverOpts) reclaimGrace() time.Duration {
	switch {
	case o.ReclaimGrace < 0:
		return 0
	case o.ReclaimGrace == 0:
		return defaultReclaimGrace
	}
	return o.ReclaimGrace
}

// sweepBatchSize resolves the configured batch size, applying the default for a
// non-positive value and the maximum above it.
func (o DriverOpts) sweepBatchSize() int {
	return boundedBatchSize(o.SweepBatchSize, defaultSweepBatchSize)
}

// followUpChunkSize resolves the follow-up insert chunk size, applying the
// default for a non-positive value.
func (o DriverOpts) followUpChunkSize() int {
	if o.FollowUpChunkSize <= 0 {
		return defaultFollowUpChunk
	}
	return o.FollowUpChunkSize
}

// followUpLimit resolves the per-attempt follow-up ceiling, applying the default
// for a non-positive value.
func (o DriverOpts) followUpLimit() int {
	if o.FollowUpLimit <= 0 {
		return defaultFollowUpLimit
	}
	return o.FollowUpLimit
}

// maxOutputBytes resolves the stored-output cap, applying the default for a
// non-positive value.
func (o DriverOpts) maxOutputBytes() int {
	if o.MaxOutputBytes <= 0 {
		return defaultMaxOutputBytes
	}
	return o.MaxOutputBytes
}

// barrierMaxChildren resolves the per-generation barrier ceiling, applying the
// default for a non-positive value.
func (o DriverOpts) barrierMaxChildren() int {
	if o.BarrierMaxChildren <= 0 {
		return defaultBarrierMaxChildren
	}
	return o.BarrierMaxChildren
}

// reclaimFunc is one dialect's expired-lease batch: it selects up to limit jobs
// whose lease expired before cutoff (the sweep's now less DriverOpts.ReclaimGrace),
// discards each one whose crashed attempt was
// its last or spent its crash budget (spentAttempts, crashBudgetSpent) and
// returns the rest to available, clears every fence token, and reports the jobs
// it reclaimed in reclaim order. now stamps what the reclaim writes
// (finalized_at, updated_at); cutoff alone decides which leases are expired.
//
// Its statements run on ex, the batch's transaction.
//
// The dialect passes this *up* into the shared loop rather than the loop
// reaching *down* into the dialect, because Go embedding promotes methods
// without dispatching them: a loop on baseDriver calling d.reclaimExpired would
// bind to baseDriver's own copy, never the outer type's, and the SKIP LOCKED
// path would silently never run.
type reclaimFunc func(ctx context.Context, ex Executor, now, cutoff time.Time, limit int) ([]reclaimedJob, error)

// reclaimedJob is one job a reclaim batch took from an expired lease: the state
// the reclaim left it in, and what the sweep needs to crash its run stub, report
// it, and check its parent's barrier.
type reclaimedJob struct {
	ID, State, Kind, Queue string
	Attempt, MaxAttempts   int
	ParentJobID            *string
}

// reclaimRow is one expired lease as a dialect's reclaim reads it, with the
// lease that orders it. State is the state the reclaim applied.
type reclaimRow struct {
	ID          string
	State       string
	Kind        string
	Queue       string
	Attempt     int
	MaxAttempts int
	ParentJobID *string
	LeasedUntil time.Time
}

// inReclaimOrder returns rows as reclaimed jobs, oldest expired lease first and
// then by id. A PostgreSQL UPDATE returns its rows in no particular order, so
// both dialects sort here and report a batch the same way.
func inReclaimOrder(rows []reclaimRow) []reclaimedJob {
	slices.SortStableFunc(rows, func(a, b reclaimRow) int {
		if c := a.LeasedUntil.Compare(b.LeasedUntil); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	jobs := make([]reclaimedJob, len(rows))
	for i, r := range rows {
		jobs[i] = reclaimedJob{
			ID: r.ID, State: r.State, Kind: r.Kind, Queue: r.Queue,
			Attempt: r.Attempt, MaxAttempts: r.MaxAttempts, ParentJobID: r.ParentJobID,
		}
	}
	return jobs
}

// spentAttempts reports whether a reclaimed attempt was the job's last, which is
// one of the two things that make the sweep discard the job rather than return
// it: the same budget rule a failed attempt's finalize applies (planFinalize).
// The other is crashBudgetSpent.
func spentAttempts(attempt, maxAttempts int) bool {
	return attempt >= maxAttempts
}

// crashBudgetSpent reports whether a reclaim spends the job's crash budget: with
// earlierCrashes recorded on its runs, the reclaim in progress is its
// maxCrashes-th crash. The reclaim counts whether or not its attempt wrote a run.
// A budget of zero or less is never spent (DriverOpts.MaxCrashes).
func crashBudgetSpent(earlierCrashes, maxCrashes int) bool {
	return maxCrashes > 0 && 1+earlierCrashes >= maxCrashes
}

// crashedRunCondition is the SQL condition, over a job_runs row aliased r, for a
// run the lease sweep crashed: it reads crashed, or it was crashed and its
// attempt's late finalize has since written its own outcome over it, superseded,
// which keeps the job state the sweep recorded. Only the sweep writes a job
// state on a run whose finalize was superseded, so this is the stats' own rule
// (runAgg.observe), and a crash counts toward a crash budget exactly as it
// counts in the stats. Both dialects' reclaims use it, so they cannot disagree.
const crashedRunCondition = `(r.outcome = 'crashed' OR (r.superseded AND r.job_state IS NOT NULL))`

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

// claimableStates are the job states Dequeue may claim from.
var claimableStates = []string{ //nolint:gochecknoglobals // intentional shared constant slice
	string(StateAvailable), string(StateRetryable), string(StateScheduled),
}

// rawFromRow converts a claimed jobs row into a RawJob with the given attempt
// and lease token.
//
// Both are parameters rather than fields read off r because neither dialect
// hands them back: SQLite converts the row it selected *before* the claim
// updated it, and the Postgres claim deliberately does not name lease_token in
// its RETURNING list — the caller minted the token, so returning it would be
// dead weight in the one statement on the hot path.
func rawFromRow(r jobRow, attempt int, leaseToken string) (RawJob, error) {
	var tags []string
	if len(r.Tags) > 0 {
		if err := json.Unmarshal(r.Tags, &tags); err != nil {
			return RawJob{}, fmt.Errorf("jobs: decode tags: %w", err)
		}
	}
	return RawJob{
		ID:          r.ID,
		Kind:        r.Kind,
		Queue:       r.Queue,
		Args:        []byte(r.Args),
		Attempt:     attempt,
		MaxAttempts: r.MaxAttempts,
		TimeoutMs:   r.TimeoutMs,
		LeaseToken:  leaseToken,
		ParentJobID: r.ParentJobID,
		Tags:        tags,
		CreatedAt:   r.CreatedAt,
		ScheduledAt: r.ScheduledAt,
		Metadata:    []byte(r.Metadata),
	}, nil
}

// claimedColumns are the jobs columns a claim reads back, in the order
// scanClaimedRow scans them: exactly the ones rawFromRow reads. The PostgreSQL
// claim names them in its RETURNING list, and the SQLite claim in its SELECT.
const claimedColumns = `jobs.id, jobs.kind, jobs.queue, jobs.args, jobs.attempt, jobs.max_attempts,
    jobs.timeout_ms, jobs.parent_job_id, jobs.tags, jobs.created_at, jobs.scheduled_at, jobs.metadata`

// scanClaimedRow scans one row of claimedColumns into a jobRow, by position,
// with scan, a Rows' or a Row's Scan. The JSON columns go through jsonText's
// Scan, which copies the value whether the driver hands it over as bytes or as
// text; ids scan into strings, so a uuid id reads as its text.
func scanClaimedRow(scan func(dest ...any) error) (jobRow, error) {
	var r jobRow
	err := scan(&r.ID, &r.Kind, &r.Queue, &r.Args, &r.Attempt, &r.MaxAttempts,
		&r.TimeoutMs, &r.ParentJobID, &r.Tags, &r.CreatedAt, &r.ScheduledAt, &r.Metadata)
	return r, err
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

// baseDriver holds the Driver methods shared by the Postgres and SQLite
// implementations — Dequeue and the sweep's reclaim step differ by dialect.
//
// It deliberately has no Sweep method. A method whose correct implementation is
// dialect-specific must not have a dialect-neutral default here: embedding
// hands that default to any dialect that forgets to override it, silently and
// forever, which is how the Scheduler came to run a non-SKIP-LOCKED sweep
// against PostgreSQL. Each dialect declares Sweep and drives the shared loop
// below, so the compiler is the enforcement.
type baseDriver struct {
	db   Executor
	opts DriverOpts
}

// InsertRunStub commits a job_runs row with outcome started before the worker
// runs. Committing first is what makes job_runs.id a usable foreign-key target:
// a side-effect row the worker writes during the attempt can reference it, and
// the reference survives a crash — the sweep marks the stub crashed rather than
// deleting it.
//
// It also records what the stats need to read job_runs without joining jobs —
// the kind, the queue, and how long this attempt waited for a worker — all of
// which raw already carries, so they ride on the insert the runtime makes
// anyway rather than costing a statement.
//
// The row is newRunRow's — a zero startedAt is the context clock's now, and
// every time is stamped in UTC — written by one statement on the executor over
// the driver's handle: insertRunStubSQL on SQLite, insertRunStubPostgresSQL on
// PostgreSQL. It opens no transaction: a single insert commits whole or not at
// all. It inserts only while the job's row exists, and otherwise returns an
// error wrapping ErrClaimLost: a run written after a purge of its job would
// outlive it, since everything that deletes runs finds them through their job.
//
// When the Runner made the call (callClock), on PostgreSQL the database's now()
// is the stub's start in place of startedAt, and the wait is measured to it in
// the statement; the stored start and wait are handed back on the call's mark.
func (d *baseDriver) InsertRunStub(
	ctx context.Context, runID string, raw RawJob, startedAt time.Time, class ExecutorClass, execID string,
) error {
	row, err := newRunRow(ctx, jobRunRow{
		ID:            runID,
		JobID:         raw.ID,
		Attempt:       raw.Attempt,
		Kind:          raw.Kind,
		Queue:         raw.Queue,
		ExecutorClass: string(class),
		ExecutorID:    execID,
		StartedAt:     startedAt,
		Outcome:       string(OutcomeStarted),
		QueueWaitMs:   queueWaitMs(raw.ScheduledAt, startedAt),
		CreatedAt:     startedAt,
	})
	if err != nil {
		return fmt.Errorf("jobs: insert run stub: %w", err)
	}
	ex := withSQLiteTimes(d.db)
	c := callClock(ctx, ex, row.StartedAt)
	if !c.postgres {
		n, err := ex.Exec(ctx, insertRunStubSQL,
			row.ID, row.JobID, row.Attempt, row.Kind, row.Queue, row.ExecutorClass, row.ExecutorID,
			row.StartedAt, row.Outcome, row.QueueWaitMs, row.CreatedAt, row.JobID,
		)
		if err == nil && n == 0 {
			err = ErrClaimLost
		}
		if err != nil {
			return fmt.Errorf("jobs: insert run stub: %w", err)
		}
		return nil
	}

	started, created, wait, scheduled := any(row.StartedAt), any(row.CreatedAt), any(row.QueueWaitMs), any(nil)
	if c.server {
		started, created, wait = nil, nil, nil
		if !raw.ScheduledAt.IsZero() {
			scheduled = raw.ScheduledAt
		}
	}
	var stored struct {
		startedAt time.Time
		waitMs    *int
	}
	if err := ex.QueryRow(ctx, insertRunStubPostgresSQL,
		row.ID, row.JobID, row.Attempt, row.Kind, row.Queue, row.ExecutorClass, row.ExecutorID,
		started, row.Outcome, wait, created, scheduled, row.JobID,
	).Scan(&stored.startedAt, &stored.waitMs); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			err = ErrClaimLost
		}
		return fmt.Errorf("jobs: insert run stub: %w", err)
	}
	if call := runtimeCallFrom(ctx); call != nil && c.server {
		call.server, call.at, call.queueWaitMs = true, stored.startedAt.UTC(), stored.waitMs
	}
	return nil
}

// insertRunStubSQL writes a run stub's eleven columns, while its job's row
// ($12) exists. Every column it leaves
// out is NULL or the column's default: enqueued_children 0, superseded false.
const insertRunStubSQL = `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_class, executor_id, ` +
	`started_at, outcome, queue_wait_ms, created_at) SELECT $1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11 ` +
	`FROM jobs WHERE id = $12`

// insertRunStubPostgresSQL is insertRunStubSQL on PostgreSQL, where the database
// may decide the stub's times: started_at ($8) and created_at ($11) are its
// now() when bound NULL, and queue_wait_ms ($10) is then measured from the
// instant the job became claimable ($12, NULL when unknown) to that now() in
// whole milliseconds, never below zero, as queueWaitMs measures it in Go. It
// returns the start and the wait it stored, and no row for a job whose row ($13)
// is gone. The job's row is locked against its delete, with the weakest lock that
// conflicts with one, so a purge at that moment either deletes this run or
// leaves it unwritten.
const insertRunStubPostgresSQL = `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_class, ` +
	`executor_id, started_at, outcome, queue_wait_ms, created_at) SELECT $1, $2, $3, $4, $5, $6, $7, ` +
	`COALESCE($8::timestamptz, now()), $9, COALESCE($10::bigint, CASE WHEN $12::timestamptz IS NULL THEN NULL ` +
	`ELSE GREATEST(floor(extract(epoch FROM now() - $12::timestamptz) * 1000), 0)::bigint END), ` +
	`COALESCE($11::timestamptz, now()) FROM jobs WHERE id = $13 FOR KEY SHARE RETURNING started_at, queue_wait_ms`

// queueWaitMs is how long an attempt waited for a worker, as job_runs records it:
// queueWaitOf in whole milliseconds, nil when the wait is unknown.
func queueWaitMs(scheduledAt, startedAt time.Time) *int {
	wait, ok := queueWaitOf(scheduledAt, startedAt)
	if !ok {
		return nil
	}
	ms := int(wait.Milliseconds())
	return &ms
}

// queueWaitOf is how long an attempt waited for a worker: from the instant it
// became claimable to the instant it started, cut to whole milliseconds, so the
// run row, FinishEvent.QueueWait and Attempt.QueueWait agree. ok is false when
// the claimable instant is unknown (a RawJob a custom Driver built without
// ScheduledAt). It is clamped at zero, because clock skew between the node that
// scheduled the job and the node that ran it can put the start a hair before the
// schedule, and a negative wait is not a wait.
func queueWaitOf(scheduledAt, startedAt time.Time) (time.Duration, bool) {
	if scheduledAt.IsZero() {
		return 0, false
	}
	return max(startedAt.Sub(scheduledAt).Truncate(time.Millisecond), 0), true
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
// (liveJobStateSQL), and recordAttempt's (the follow-up inserts, the barrier's
// completion check, and the run row with its finish entry). CompleteTx runs the
// same two halves on a worker's own transaction.
//
// When the Runner made the call (callClock), on PostgreSQL the database's now()
// is the finish in place of finishedAt: the job's updated_at and finalized_at,
// the run's finished_at, and the instant a retry's or a snooze's delay counts
// from. The state advance returns what it stored, so ScheduledAt is the stored
// due time, and the mark carries the stored finish. duration_ms is then measured
// from the Runner's own start reading, on the process's monotonic clock, rather
// than from the stub's stored start, a time the database's clock took.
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
	// its values, so the clock and request id InsertChild reads still resolve.
	txCtx := context.WithoutCancel(ctx)

	err := inTx(txCtx, d.db, func(ex Executor) error {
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
	if call != nil && stamped != nil {
		call.server, call.at = true, *stamped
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
	}
	advanced, finished, err = advanceFinalized(ctx, ex, upd, raw, c, out)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: advance job state: %w", err)
	}
	return advanced, finished, nil
}

// recordAttempt is the second half of a finalize, on ex: the follow-up inserts
// and the barrier's completion check of an attempt that was not superseded,
// then the run row with its finish entry, stamped with finished. It reports how
// many follow-ups were enqueued.
//
// The finishing job's metadata goes to every row it inserts, so each inherits
// its trace context; it is decoded only when one is built.
//
// The barrier completion check: when this finalize moves a child to a terminal
// state, its parent's barrier — if it declared one — may now be complete. It
// runs for any terminal transition (success, failure, or cancel), so a
// half-failed generation still gets its finalizer, but never for a retry or
// snooze (the child is still pending) or a superseded finalize: a cancel or a
// sweep discard that took the claim ran the check itself, in the transaction
// that made the child terminal.
//
// A finalize that declares a barrier and inserts fewer follow-ups than it
// returned also checks its own: with every child's unique key already taken, no
// child of the generation is left to finish and run the check. A child it did
// insert is pending, and keeps the barrier waiting as ever.
func recordAttempt(
	ctx context.Context, ex Executor, opts DriverOpts, raw RawJob, runID string, plan finalizePlan,
	result Result, workErr error, finished dbClock, durationMs int, superseded bool,
) (int, error) {
	enqueued := 0
	if plan.followUps && !superseded {
		var err error
		if enqueued, err = insertFollowUps(ctx, ex, opts, result.FollowUps, raw.ID, raw.Metadata); err != nil {
			return 0, err
		}
		if result.Barrier != nil && enqueued < len(result.FollowUps) {
			if _, err := fireBarrierIfCompleteOn(ctx, ex, raw.ID, raw.ID, raw.Metadata); err != nil {
				return 0, err
			}
		}
	}

	if !superseded && raw.ParentJobID != nil && isTerminalStateString(string(plan.jobState)) {
		if _, err := fireBarrierIfCompleteOn(ctx, ex, *raw.ParentJobID, raw.ID, raw.Metadata); err != nil {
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

// RenewLease extends a claimed job's lease for as long as the claim still holds
// it. There is no dialect split: it is a single guarded UPDATE, and both drivers
// express it identically.
//
// The guard is the same one Finalize uses, for the same reason — an attempt that
// no longer holds the claim must not extend a lease the next claim is relying
// on. That makes a lost claim indistinguishable from a lost race here, which is
// correct: both mean "stop renewing".
//
// until is an absolute expiry rather than an extension, so a caller that renews
// to now+lease cannot bank an ever-growing lease out of a stalled heartbeat.
// When the Runner's heartbeat made the call (callClock), on PostgreSQL the
// expiry is the database's now() plus the lease the mark carries, and the
// stored expiry and stamp are handed back on the mark.
//
// It is one statement on the executor over the driver's handle,
// renewLeaseSQL on SQLite and renewLeasePostgresSQL on PostgreSQL, stamping
// updated_at from the context's clock or the database's. A row updated means
// the claim still holds the job; none means it does not, a soft-deleted job
// included.
func (d *baseDriver) RenewLease(
	ctx context.Context, jobID, leaseToken string, until time.Time,
) (bool, error) {
	ex := withSQLiteTimes(d.db)
	c := callClock(ctx, ex, processNow(ctx))
	if !c.postgres {
		n, err := ex.Exec(ctx, renewLeaseSQL, until, c.at, jobID, leaseToken)
		if err != nil {
			return false, fmt.Errorf("jobs: renew lease: %w", err)
		}
		return n == 1, nil
	}
	call := runtimeCallFrom(ctx)
	var lease time.Duration
	var expiry any = until
	if c.server {
		lease, expiry = call.lease, nil
	}
	var stamped, expires time.Time
	switch err := ex.QueryRow(ctx, renewLeasePostgresSQL, expiry, lease.Microseconds(), c.arg(0), jobID, leaseToken).
		Scan(&stamped, &expires); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: renew lease: %w", err)
	}
	if c.server {
		call.server, call.at, call.until = true, stamped, expires
	}
	return true, nil
}

// renewLeaseSQL extends a lease under the fence Finalize applies, on a job that
// has not been soft-deleted.
const renewLeaseSQL = `UPDATE jobs SET leased_until = $1, updated_at = $2 ` +
	`WHERE id = $3 AND state = 'running' AND lease_token = $4 AND deleted_at IS NULL`

// renewLeasePostgresSQL is renewLeaseSQL on PostgreSQL, where the database may
// decide: a NULL expiry ($1) is its now() plus the lease in microseconds ($2),
// and a NULL stamp ($3) its now(). It returns the stamp and the expiry it
// stored, and no row for a claim it does not hold.
const renewLeasePostgresSQL = `UPDATE jobs SET ` +
	`leased_until = COALESCE($1::timestamptz, now() + $2::bigint * interval '1 microsecond'), ` +
	`updated_at = COALESCE($3::timestamptz, now()) ` +
	`WHERE id = $4 AND state = 'running' AND lease_token = $5 AND deleted_at IS NULL ` +
	`RETURNING updated_at, leased_until`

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
// is shared by InsertChild (one child), insertFollowUps (the chunked fan-out), and
// the barrier's continuation, so they cannot drift on a child's row shape.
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

// InsertChild writes one follow-up job through ex. A unique_key collision is
// surfaced as ErrAlreadyEnqueued so Finalize can skip it without aborting.
//
// It remains on the Driver interface as a single-row public seam, but production
// no longer routes through it: the finalize fan-out (insertFollowUps) uses the
// shared chunk primitive. Its single-row behavior here is unchanged. Like a
// finalize's follow-ups, the child takes its kind's Defaults from the Registry
// ctx carries (the Runner's, on the context a Runner finalizes on), and none
// without one, and is stamped as a follow-up spawned by parentID by the
// InsertHook of the Client ctx carries, if any. It is given only the parent's
// id, not its metadata, so the child inherits no trace context.
//
// The row gets the defaults every insert gets (completeRow) and is written by
// insertChildSQL, one statement on ex: it joins ex's transaction when ex is one,
// and commits on its own when ex is a pool. The statement has no conflict
// clause, so a collision is the database's own unique violation, which on
// PostgreSQL aborts a transaction ex is in.
func (d *baseDriver) InsertChild(
	ctx context.Context, ex Executor, fu FollowUp, parentID string,
) error {
	ex = withSQLiteTimes(ex)
	now := clockOf(ctx, ex)
	row, err := buildChildRow(ctx, now, fu, parentID, parentID, InsertSourceFollowUp,
		kindDefaultsFrom(ctx, fu.Kind), traceContext{})
	if err != nil {
		return err
	}
	err = completeRow(&row)
	if err == nil {
		query := insertChildSQL
		if now.postgres {
			query = insertChildPostgresSQL
		}
		_, err = ex.Exec(ctx, query, insertArgsOn(&row, now)...)
	}
	switch {
	case err == nil:
		return nil
	case isUniqueViolation(err):
		return ErrAlreadyEnqueued
	default:
		return fmt.Errorf("jobs: insert child: %w", err)
	}
}

// insertChildSQL inserts one job, its values in insertArgs' order. Unlike
// insertJobSQL it has no conflict clause: InsertChild reports a collision as
// ErrAlreadyEnqueued from the violation itself.
const insertChildSQL = `INSERT INTO jobs (` + insertJobColumns + `) ` +
	`VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18)`

// insertChildPostgresSQL is insertChildSQL on PostgreSQL, where a NULL
// created_at, updated_at or scheduled_at is the database's now() (insertJobsSQL).
const insertChildPostgresSQL = `INSERT INTO jobs (` + insertJobColumns + `) ` +
	`VALUES ($1, COALESCE($2::timestamptz, now()), COALESCE($3::timestamptz, now()), $4, $5, $6, $7, $8, $9, ` +
	`$10, $11, $12, COALESCE($13::timestamptz, now()), $14, $15, $16, $17, $18)`

// sweep runs reclaim in bounded batches until the backlog is drained or ctx is
// cancelled, reporting the total reclaimed across every batch.
//
// It is the shared half of every dialect's Sweep: the loop, the bound, and the
// cancellation contract are dialect-independent, and only the batch's reclaim
// statement is not.
//
// Each batch's jobs are added to the report on ctx, if there is one, only once
// the batch has committed, so a batch that rolls back reports nothing.
//
// There is deliberately no ceiling on the number of batches, where retention
// has one. An unreclaimed lease is stalled work — a job no runner will pick up
// until the sweep releases it — while an unpruned row is only storage. Stopping
// a sweep early to bound its duty cycle would trade a recovery guarantee for
// tidiness.
func (d *baseDriver) sweep(ctx context.Context, now time.Time, reclaim reclaimFunc) (int, error) {
	batchSize := d.opts.sweepBatchSize()
	cutoff := now.Add(-d.opts.reclaimGrace())
	report := sweepReportFrom(ctx)
	reclaimed := 0
	for {
		// Cancellation is checked between batches only. Interrupting a batch
		// mid-transaction would roll it back and lose work already done, and a
		// batch is bounded by construction, so the wait is bounded too.
		if err := ctx.Err(); err != nil {
			return reclaimed, fmt.Errorf("jobs: sweep cancelled after %d reclaimed: %w", reclaimed, err)
		}
		swept, err := d.sweepBatch(ctx, now, cutoff, batchSize, reclaim)
		if err != nil {
			return reclaimed, err
		}
		reclaimed += len(swept)
		report.add(swept)
		// A short batch means the backlog is drained — not that it is empty. Under
		// SKIP LOCKED it may instead mean a concurrent sweeper holds the rest,
		// which the next sweep collects.
		if len(swept) < batchSize {
			return reclaimed, nil
		}
	}
}

// sweepBatch reclaims one bounded batch, crashes its stale run stubs, and runs
// the barrier check for the parents of the jobs it discarded, inside a single
// transaction, so a batch can never leave a job available or discarded with its
// audit row still reading started, or end a generation without its continuation.
// It returns the batch's jobs in reclaim order, each with its crashed run and the
// state the reclaim applied.
//
// inTx opens the transaction on the driver's executor, so a SQLite DSN's
// _txlock=immediate applies to it, and every statement in it is plain SQL on its
// executor.
func (d *baseDriver) sweepBatch(
	ctx context.Context, now, cutoff time.Time, limit int, reclaim reclaimFunc,
) ([]SweptJob, error) {
	var swept []SweptJob
	err := inTx(ctx, d.db, func(ex Executor) error {
		jobs, err := reclaim(ctx, ex, now, cutoff, limit)
		if err != nil {
			return err
		}
		if len(jobs) == 0 {
			return nil
		}
		runs, err := crashStaleStubs(ctx, ex, jobs, now)
		if err != nil {
			return fmt.Errorf("jobs: crash stale stubs: %w", err)
		}
		if err := fireDiscardedParentsBarriers(ctx, ex, jobs); err != nil {
			return err
		}
		noteReclaimed(ctx, ex, jobs)
		swept = make([]SweptJob, len(jobs))
		for i, j := range jobs {
			swept[i] = SweptJob{
				JobEvent: JobEvent{
					JobID: j.ID, RunID: runs[j.ID], Kind: j.Kind, Queue: j.Queue, Attempt: j.Attempt,
				},
				MaxAttempts: j.MaxAttempts,
				State:       JobState(j.State),
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("jobs: sweep: %w", err)
	}
	return swept, nil
}

// noteReclaimed wakes the queues of the jobs a sweep batch returned to
// available, once the batch commits, for the hub ctx carries. A discarded job
// wakes nothing; its continuation, if it fired one, woke its own queue.
func noteReclaimed(ctx context.Context, ex Executor, jobs []reclaimedJob) {
	if wakeupsFrom(ctx) == nil {
		return
	}
	var queues []string
	for _, j := range jobs {
		if j.State == string(StateAvailable) && !slices.Contains(queues, j.Queue) {
			queues = append(queues, j.Queue)
		}
	}
	noteRunnable(ctx, ex, queues...)
}

// sweepReportKey is the context key a sweep's report travels under.
type sweepReportKey struct{}

// sweepReport collects the jobs one Scheduler.Sweep reclaimed, as the built-in
// drivers commit each batch.
//
// It travels on the context rather than through the Driver interface. Driver is
// public and is wrapped (for metrics, tracing, or fault injection), so a new
// Sweep result would break every implementation, and an optional interface found
// by type assertion would be lost behind any wrapper. A wrapper that passes its
// context through, as a wrapper does, carries the report for free.
type sweepReport struct {
	mu   sync.Mutex
	jobs []SweptJob
}

// withSweepReport returns ctx carrying a fresh report, and the report.
func withSweepReport(ctx context.Context) (context.Context, *sweepReport) {
	report := &sweepReport{}
	return context.WithValue(ctx, sweepReportKey{}, report), report
}

// sweepReportFrom returns the report ctx carries, or nil when it carries none: a
// sweep called directly rather than through Scheduler.Sweep.
func sweepReportFrom(ctx context.Context) *sweepReport {
	report, _ := ctx.Value(sweepReportKey{}).(*sweepReport)
	return report
}

// add appends one committed batch's jobs. A nil report ignores them.
func (r *sweepReport) add(jobs []SweptJob) {
	if r == nil || len(jobs) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.jobs = append(r.jobs, jobs...)
}

// list returns the jobs reported so far, in the order they were reclaimed.
func (r *sweepReport) list() []SweptJob {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.jobs)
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

// crashedStub is one run stub the sweep marked crashed.
type crashedStub struct {
	ID      string
	JobID   string
	Attempt int
}

// scanCrashedStubs reads rows of a stub's id, job id and attempt, in that
// order, and closes them, so the next statement can run on the same
// transaction. err is the error of the statement that returned rows.
func scanCrashedStubs(rows Rows, err error) ([]crashedStub, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []crashedStub
	for rows.Next() {
		var s crashedStub
		if err := rows.Scan(&s.ID, &s.JobID, &s.Attempt); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// crashStaleStubs marks the run stub of each reclaimed attempt crashed and logs
// its finish, on ex, the batch's transaction — one statement per state the
// reclaim applied on PostgreSQL, and a read and a write per state on SQLite, for
// the reasons finalizeRunRow gives. It returns, per job, the run of its crashed
// attempt: the stub at the job's attempt. A job whose process died before it
// committed that stub has none.
//
// Only that stub is the sweep's to end. An older attempt of the same job can
// still be running — a retry with RetryOpts.AllowRunning re-queued the job while
// it ran — and its stub, still started, is left for that attempt's own finalize,
// which records it as superseded. Crashing it too would count one reclaim as two
// crashed attempts, and as two discards when the reclaim ended the job. An older
// attempt whose process died as well keeps its stub started, as a cancelled
// job's running attempt does.
//
// Each stub is found through its job's own attempt, keyed by the batch's job
// ids, so a statement binds one value per job: the bound SweepBatchSize already
// places on the reclaim. On PostgreSQL that is a data-modifying CTE per state:
//
//	WITH u AS (UPDATE job_runs SET finished_at = $1, job_state = $2, outcome = $3 FROM jobs j
//	  WHERE j.id IN ($4,…) AND job_runs.job_id = j.id AND job_runs.attempt = j.attempt
//	  AND job_runs.outcome = $n RETURNING job_runs.id, job_runs.job_id, job_runs.attempt, job_runs.finished_at),
//	f AS (<the finish-log insert from u>) SELECT id, job_id, attempt FROM u
//
// The job ids come from the reclaim, which already left soft-deleted jobs out,
// so the join adds no deleted_at condition.
//
// The stub records the state the reclaim applied to its job, so a crashed
// attempt's effect on the job — back to available, or discarded when it ended
// the job — is countable from runs alone, like every finalized attempt's.
func crashStaleStubs(ctx context.Context, ex Executor, jobs []reclaimedJob, now time.Time) (map[string]string, error) {
	byState := make(map[string][]string, 2)
	for _, j := range jobs {
		byState[j.State] = append(byState[j.State], j.ID)
	}
	finished := callClock(ctx, ex, now).utc().value()
	upd := func(state string) map[string]any {
		return map[string]any{
			"outcome":     string(OutcomeCrashed),
			"finished_at": finished,
			"job_state":   state,
		}
	}
	states := []string{string(StateAvailable), string(StateDiscarded)}

	var stubs []crashedStub
	if dialectOf(ex) == DialectPostgres {
		for _, state := range states {
			group := byState[state]
			if len(group) == 0 {
				continue
			}
			var a sqlArgs
			set := setList(&a, upd(state))
			crashed, err := scanCrashedStubs(ex.Query(ctx, `WITH u AS (UPDATE job_runs SET `+set+` FROM jobs j `+
				`WHERE j.id IN `+a.bindList(group)+` AND job_runs.job_id = j.id AND job_runs.attempt = j.attempt `+
				`AND job_runs.outcome = `+a.bind(string(OutcomeStarted))+
				` RETURNING job_runs.id, job_runs.job_id, job_runs.attempt, job_runs.finished_at), `+
				`f AS (`+fmt.Sprintf(finishLogInsert, "u", "")+`) SELECT id, job_id, attempt FROM u`, a.vals...))
			if err != nil {
				return nil, err
			}
			stubs = append(stubs, crashed...)
		}
	} else {
		var err error
		if stubs, err = crashStaleStubsSQLite(ctx, ex, jobs, states, upd); err != nil {
			return nil, err
		}
	}

	runs := make(map[string]string, len(stubs))
	for _, s := range stubs {
		runs[s.JobID] = s.ID
	}
	return runs, nil
}

// crashStaleStubsSQLite is crashStaleStubs without a data-modifying CTE: it
// reads the batch's started stubs, keeps each one at its job's attempt, and
// crashes those by run id, one update per state, before logging their finishes.
// The single writer holds the batch's lock, so the read and the writes cannot
// diverge:
//
//	SELECT id, job_id, attempt FROM job_runs WHERE job_id IN ($1,…) AND outcome = $n
//	UPDATE job_runs SET finished_at = $1, job_state = $2, outcome = $3 WHERE id IN ($4,…)
//	<the finish-log insert from job_runs> AND id IN ($1,…)
func crashStaleStubsSQLite(
	ctx context.Context, ex Executor, jobs []reclaimedJob, states []string, upd func(state string) map[string]any,
) ([]crashedStub, error) {
	ids := make([]string, len(jobs))
	byID := make(map[string]reclaimedJob, len(jobs))
	for i, j := range jobs {
		ids[i] = j.ID
		byID[j.ID] = j
	}
	var a sqlArgs
	started, err := scanCrashedStubs(ex.Query(ctx, `SELECT id, job_id, attempt FROM job_runs WHERE job_id IN `+
		a.bindList(ids)+` AND outcome = `+a.bind(string(OutcomeStarted)), a.vals...))
	if err != nil {
		return nil, err
	}

	var stubs []crashedStub
	runsByState := make(map[string][]string, len(states))
	for _, s := range started {
		if j := byID[s.JobID]; s.Attempt == j.Attempt {
			stubs = append(stubs, s)
			runsByState[j.State] = append(runsByState[j.State], s.ID)
		}
	}
	if len(stubs) == 0 {
		return nil, nil
	}
	for _, state := range states {
		if group := runsByState[state]; len(group) > 0 {
			var u sqlArgs
			set := setList(&u, upd(state))
			if _, err := ex.Exec(ctx, `UPDATE job_runs SET `+set+` WHERE id IN `+u.bindList(group), u.vals...); err != nil {
				return nil, err
			}
		}
	}
	runIDs := make([]string, len(stubs))
	for i, s := range stubs {
		runIDs[i] = s.ID
	}
	var f sqlArgs
	if _, err := ex.Exec(ctx, fmt.Sprintf(finishLogInsert, "job_runs", " AND id IN "+f.bindList(runIDs)),
		f.vals...); err != nil {
		return nil, err
	}
	return stubs, nil
}

// reclaimUpdate is the jobs-row column set for a lease reclaim that returns the
// job to the queue. Only SQLite's reclaim uses it (reclaimJobsSQL), with
// reclaimDiscardUpdate for the jobs it discards. PostgreSQL's reclaim is one statement that decides each
// row's state in place, with a CASE, so it spells the same columns out in its
// SQL; a change here has to be made there too.
//
// Clearing the token is what makes the reclaim final: the attempt whose lease
// just expired can no longer finalize over the next claim, and it cannot renew
// the lease it no longer holds either. Dropping it would silently reopen the
// double-execution window the fence exists to close.
func reclaimUpdate(now time.Time) map[string]any {
	return map[string]any{
		"state":        string(StateAvailable),
		"leased_until": nil,
		"lease_token":  nil,
		"updated_at":   now,
	}
}

// reclaimDiscardUpdate is the jobs-row column set for a lease reclaim whose
// crashed attempt was the job's last, or spent its crash budget: reclaimUpdate's
// columns, with the job discarded and finalized at now, as a finalize discards a
// job whose last attempt failed.
func reclaimDiscardUpdate(now time.Time) map[string]any {
	upd := reclaimUpdate(now)
	upd["state"] = string(StateDiscarded)
	upd["finalized_at"] = now
	return upd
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
// colliding child is skipped by ON CONFLICT DO NOTHING and does not count, exactly
// as it did not under the old per-child ErrAlreadyEnqueued swallow.
//
// parentMetadata is the finishing job's metadata. Its trace context is decoded
// once, here, and every child inherits it (see FollowUp.Metadata).
func insertFollowUps(
	ctx context.Context, ex Executor, opts DriverOpts, followUps []FollowUp, parentID string, parentMetadata []byte,
) (int, error) {
	if len(followUps) == 0 {
		return 0, nil
	}
	if len(followUps) > opts.followUpLimit() {
		return 0, ErrFollowUpLimit
	}

	inherited := traceContextOf(parentMetadata)
	now := clockOf(ctx, ex)
	rows := make([]jobRow, len(followUps))
	for i, fu := range followUps {
		if err := validateRouting("follow-up", fu.Kind, fu.Queue, fu.ExecutorClass); err != nil {
			return 0, &refusedResultError{cause: err}
		}
		row, err := buildChildRow(ctx, now, fu, parentID, parentID, InsertSourceFollowUp,
			kindDefaultsFrom(ctx, fu.Kind), inherited)
		if err != nil {
			// The insert hook's metadata may be what was refused. Only a follow-up
			// that cannot be built without the hook is the worker's own mistake.
			if _, own := buildChildRow(withoutInsertClient(ctx), now, fu, parentID, parentID, InsertSourceFollowUp,
				kindDefaultsFrom(ctx, fu.Kind), inherited); own != nil {
				return 0, &refusedResultError{cause: own}
			}
			return 0, err
		}
		if now.postgres && storableText(fu.UniqueKey) != fu.UniqueKey {
			// Replacing bytes could make two keys one and silently drop a child.
			return 0, &refusedResultError{cause: newValidationError("follow-up unique key",
				"holds a NUL or invalid UTF-8, which PostgreSQL cannot store")}
		}
		rows[i] = row
	}

	chunkSize := opts.followUpChunkSize()
	enqueued := 0
	for start := 0; start < len(rows); start += chunkSize {
		end := min(start+chunkSize, len(rows))
		landed, err := conflictInsertChunk(ctx, ex, rows[start:end])
		if err != nil {
			return enqueued, err
		}
		enqueued += len(landed)
	}
	return enqueued, nil
}

// barrierSpec is the fully-resolved continuation stored in jobs.barrier_spec: the
// defaulted routing, the continuation kind's max attempts, timeout, and tags,
// and the marshaled args, so every path that fires the barrier builds the same
// continuation from the spec alone, without a registry or a re-read of the
// parent's columns.
//
// MaxAttempts, TimeoutMs, and Tags are omitted when zero. A spec that carries
// none of them, as every spec declared without the kind's Defaults does, builds
// a continuation with the runtime's max attempts, no timeout, and no tags.
type barrierSpec struct {
	Args          json.RawMessage `json:"args,omitempty"`
	Queue         string          `json:"queue"`
	ExecutorClass string          `json:"executor_class"`
	Priority      int             `json:"priority"`
	MaxAttempts   int             `json:"max_attempts,omitempty"`
	TimeoutMs     int             `json:"timeout_ms,omitempty"`
	Tags          []string        `json:"tags,omitempty"`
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

// validateBarrier rejects a barrier that could never fire or would cost too much:
// it must name a continuation kind, cover at least one child, and stay within the
// configured ceiling. It runs before any row is written, so a bad barrier fails the
// whole finalize rather than half-declaring itself.
func validateBarrier(result Result, maxChildren int) error {
	if result.Barrier.Kind == "" {
		return newValidationError("barrier kind", "is required")
	}
	if err := validateRouting("barrier", result.Barrier.Kind, result.Barrier.Queue, result.Barrier.ExecutorClass); err != nil {
		return err
	}
	children := 0
	for i := range result.FollowUps {
		if result.FollowUps[i].Parent {
			children++
		}
	}
	if children == 0 {
		return ErrBarrierNoChildren
	}
	if children > maxChildren {
		return ErrBarrierTooWide
	}
	return nil
}

// resolveBarrierColumns builds the barrier_kind and barrier_spec column values for
// the spawning job's row, resolving the continuation when the barrier is declared
// so the later fire needs no defaulting. Each of queue, executor class, and
// priority takes the Barrier's own value, then the continuation kind's default,
// then the parent's; max attempts, the timeout, and the tags take the kind's
// default, or stay unset for the runtime's.
//
// The kind's defaults come from the Registry ctx carries, which is the Runner's
// when a Runner finalizes (the finalize's own context); on any other context
// there are none. queue is on the RawJob; executor_class and priority are read
// from the parent row on ex (barrierRoutingSQL), which is the rare declaration
// path rather than a per-finalize cost.
func resolveBarrierColumns(ctx context.Context, ex Executor, raw RawJob, b *Barrier) (string, jsonText, error) {
	var parentClass string
	var parentPriority int
	if err := ex.QueryRow(ctx, barrierRoutingSQL, raw.ID).Scan(&parentClass, &parentPriority); err != nil {
		return "", nil, fmt.Errorf("jobs: read barrier parent routing: %w", err)
	}
	args, err := json.Marshal(b.Args)
	if err != nil {
		return "", nil, &refusedResultError{cause: fmt.Errorf("jobs: marshal barrier args: %w", err)}
	}
	routed := kindDefaultsFrom(ctx, b.Kind).applyTo(
		InsertOpts{Queue: b.Queue, Priority: b.Priority, ExecutorClass: b.ExecutorClass},
	)
	spec := barrierSpec{
		Args:          args,
		Queue:         orString(routed.Queue, raw.Queue),
		ExecutorClass: orString(string(routed.ExecutorClass), parentClass),
		Priority:      orInt(routed.Priority, parentPriority),
		MaxAttempts:   routed.MaxAttempts,
		Tags:          routed.Tags,
	}
	if routed.Timeout > 0 {
		spec.TimeoutMs = int(routed.Timeout.Milliseconds())
	}
	specJSON, err := json.Marshal(spec)
	if err != nil {
		return "", nil, fmt.Errorf("jobs: marshal barrier spec: %w", err)
	}
	return b.Kind, storableJSON(specJSON), nil
}

// fireBarrierIfCompleteOn enqueues a parent's barrier continuation when the
// child that just became terminal in ex's transaction was the last of the
// generation still pending, and reports whether it did. Every path that makes a
// child terminal runs it in the transaction that does so — the child's finalize,
// the lease sweep's discard, CancelJob, and each CancelByParent batch — so the
// enqueue is atomic with the child's own state change, and the continuation runs
// whichever way the last child ended.
//
// The overwhelmingly common case — a parent that declared no barrier — returns at
// the fast gate, having taken no lock and issued no completion count. When a barrier
// is declared it serializes concurrent completion checks on the parent row: without
// that, two children becoming terminal at once could each see the other as still
// pending under READ COMMITTED and neither fire. On SQLite the single-writer model
// already serializes those writes, so the row lock is taken on PostgreSQL alone.
//
// Its statements are plain SQL on ex, each on the parent's row by its id, and a
// soft-deleted parent's barrier does not fire: the gate (barrierGateSQL), the locked re-read
// (barrierLockSQL, with FOR UPDATE on PostgreSQL), the count of the pending
// children (barrierSiblingsSQL), the continuation's insert (conflictInsertChunk),
// and the clear (clearBarrierSQL). The clear and the continuation are stamped by
// clockOf: the database's now on PostgreSQL, else the context's clock.
//
// The finalize that declares a barrier runs it too, on its own job, when some of
// the children collided with existing unique keys (recordAttempt).
//
// spawnedBy is the job whose transition this check follows, that child or the
// declaring job itself, which an InsertHook on ctx's Client sees as the
// continuation's InsertInfo.SpawnedBy; a control's context carries no Client, so it runs no hook. spawnedByMetadata is
// that job's metadata when a finalize runs the check, so the continuation
// inherits its trace context; the sweep and the controls pass nil, and the
// continuation they fire inherits none. It is decoded only when the
// continuation is built.
//
// fired is true when this call fired the barrier: it inserted the continuation,
// or found it already enqueued, and cleared the barrier. A caller that keeps
// writing the parent's children after a fire must stop: the continuation is now
// the parent's one pending child.
func fireBarrierIfCompleteOn(
	ctx context.Context, ex Executor, parentID, spawnedBy string, spawnedByMetadata []byte,
) (fired bool, err error) {
	// Fast gate: a plain read of the parent's barrier_kind by primary key. A parent
	// with no barrier — every parent that did not declare one — returns here, having
	// touched nothing else.
	var kind *string
	switch err := ex.QueryRow(ctx, barrierGateSQL, parentID).Scan(&kind); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil // the parent row is gone (pruned); nothing to fire
	case err != nil:
		return false, fmt.Errorf("jobs: read barrier gate: %w", err)
	}
	if kind == nil {
		return false, nil
	}

	// A barrier is declared. Lock the parent row so concurrent completion checks
	// serialize on it, then re-read under the lock: a concurrent finalize may have
	// fired and cleared the barrier between the gate read and the lock.
	locked := barrierLockSQL
	if dialectOf(ex) == DialectPostgres {
		locked += " FOR UPDATE"
	}
	var (
		spec      []byte
		deletedAt *time.Time
	)
	switch err := ex.QueryRow(ctx, locked, parentID).Scan(&kind, &spec, &deletedAt); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: lock barrier parent: %w", err)
	}
	if kind == nil {
		return false, nil // a concurrent write already fired and cleared it
	}
	if deletedAt != nil {
		// A deleted parent's barrier waits: RestoreJob runs this check again. The
		// row is locked first because a restore may be in flight: either it commits
		// before this read, or it waits for this child's finish to commit and
		// counts it. Going by an unlocked read, each could miss the other.
		return false, nil
	}

	// Count the parent's still-pending children, index-only via jobs_parent_state
	// (deleted_at IS NULL is in the statement because the partial index requires it).
	// This child's own terminal state is already applied in this transaction, so a
	// zero count means it is the last of the generation.
	var a sqlArgs
	var remaining int64
	if err := ex.QueryRow(ctx,
		fmt.Sprintf(barrierSiblingsSQL, a.bind(parentID), a.bindList(terminalStateStrings())), a.vals...,
	).Scan(&remaining); err != nil {
		return false, fmt.Errorf("jobs: count barrier siblings: %w", err)
	}
	if remaining > 0 {
		return false, nil
	}

	// Last child: enqueue the continuation, keyed so a torn retry can never enqueue it
	// twice, and clear the barrier so the continuation's own finalize skips the check.
	// It is built from the stored spec alone, never from a registry on ctx, so every
	// path that fires the barrier builds the same row.
	fu, err := followUpFromBarrierSpec(*kind, spec, parentID)
	if err != nil {
		return false, err
	}
	d, err := barrierSpecDefaults(spec)
	if err != nil {
		return false, err
	}
	now := clockOf(ctx, ex)
	row, err := buildChildRow(ctx, now, fu, parentID, spawnedBy, InsertSourceBarrier, d,
		traceContextOf(spawnedByMetadata))
	if err != nil {
		return false, err
	}
	if _, err := conflictInsertChunk(ctx, ex, []jobRow{row}); err != nil {
		return false, fmt.Errorf("jobs: enqueue barrier continuation: %w", err)
	}
	var c sqlArgs
	set := setList(&c, map[string]any{"barrier_kind": nil, "barrier_spec": nil, "updated_at": now.value()})
	if _, err := ex.Exec(ctx, fmt.Sprintf(clearBarrierSQL, set, c.bind(parentID)), c.vals...); err != nil {
		return false, fmt.Errorf("jobs: clear fired barrier: %w", err)
	}
	return true, nil
}

// The statements of a barrier, each on one parent's row by its id. The gate and
// the lock find a soft-deleted parent too, whose barrier waits for RestoreJob.
const (
	// barrierRoutingSQL reads the routing a continuation falls back on from the
	// parent declaring the barrier (resolveBarrierColumns). It runs before the
	// fence, so it reads a job deleted under its attempt too: the fence is what
	// finds that claim lost.
	barrierRoutingSQL = `SELECT executor_class, priority FROM jobs WHERE id = $1 LIMIT 1`
	// barrierGateSQL is the fast gate: whether the parent declared a barrier.
	barrierGateSQL = `SELECT barrier_kind FROM jobs WHERE id = $1 LIMIT 1`
	// barrierLockSQL re-reads the barrier, and whether the parent is deleted;
	// PostgreSQL appends FOR UPDATE.
	barrierLockSQL = `SELECT barrier_kind, barrier_spec, deleted_at FROM jobs WHERE id = $1 LIMIT 1`
	// barrierSiblingsSQL counts the parent's children not yet terminal: the
	// first %s is the parent's id, the second the terminal states, one
	// placeholder each.
	barrierSiblingsSQL = `SELECT count(*) FROM jobs WHERE parent_job_id = %s AND state NOT IN %s ` +
		`AND deleted_at IS NULL`
	// clearBarrierSQL clears a fired barrier: the first %s is the SET list
	// (setList), the second the parent's id.
	clearBarrierSQL = `UPDATE jobs SET %s WHERE id = %s AND deleted_at IS NULL`
)

// fireDiscardedParentsBarriers runs the barrier check once for each distinct
// parent of the jobs a sweep batch discarded, in the batch's transaction: a
// discard is a terminal transition like a finalize's, so it may complete its
// parent's generation. The parents are checked in id order, so two sweeps whose
// batches share parents lock those parent rows in the same order. jobs is in
// reclaim order, and a continuation is spawned by the last of its parent's
// children the batch discarded. The checks run on ex, the batch's transaction.
func fireDiscardedParentsBarriers(ctx context.Context, ex Executor, jobs []reclaimedJob) error {
	lastDiscarded := map[string]string{}
	for _, j := range jobs {
		if j.State == string(StateDiscarded) && j.ParentJobID != nil {
			lastDiscarded[*j.ParentJobID] = j.ID
		}
	}
	for _, parentID := range slices.Sorted(maps.Keys(lastDiscarded)) {
		if _, err := fireBarrierIfCompleteOn(ctx, ex, parentID, lastDiscarded[parentID], nil); err != nil {
			return err
		}
	}
	return nil
}

// barrierSpecDefaults returns the max attempts, timeout, and tags a barrier spec
// stored for its continuation. A spec that stored none of them, as one declared
// without the continuation kind's Defaults, yields zero values, which leave the
// runtime's max attempts, no timeout, and no tags.
func barrierSpecDefaults(specJSON jsonText) (*kindDefaults, error) {
	var spec barrierSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return nil, fmt.Errorf("jobs: unmarshal barrier spec: %w", err)
	}
	return &kindDefaults{
		maxAttempts: spec.MaxAttempts,
		timeout:     time.Duration(spec.TimeoutMs) * time.Millisecond,
		tags:        spec.Tags,
	}, nil
}

// followUpFromBarrierSpec reconstructs the continuation FollowUp from a parent's
// stored barrier columns. Parent is set so the continuation joins the same
// generation (and shows up in the parent's own Progress rollup), and the unique key
// is the parent id, so the barrier enqueues at most one continuation ever — even
// under a torn retry, where ON CONFLICT DO NOTHING absorbs the second insert.
func followUpFromBarrierSpec(kind string, specJSON jsonText, parentID string) (FollowUp, error) {
	var spec barrierSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return FollowUp{}, fmt.Errorf("jobs: unmarshal barrier spec: %w", err)
	}
	return FollowUp{
		Kind:          kind,
		Args:          spec.Args,
		Queue:         spec.Queue,
		ExecutorClass: ExecutorClass(spec.ExecutorClass),
		Priority:      spec.Priority,
		Parent:        true,
		UniqueKey:     "barrier:" + parentID,
	}, nil
}
