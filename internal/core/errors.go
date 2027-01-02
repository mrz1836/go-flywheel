package core

import (
	"errors"
	"fmt"
	"runtime/debug"
	"strings"
)

// ErrValidation is the sentinel every lifecycle validation failure wraps, so a
// caller can branch on errors.Is(err, ErrValidation) without depending on a
// host validation package. The runtime owns its own validation seam — it never
// imports a foundation/base-model error type.
var ErrValidation = errors.New("flywheel: validation failed")

// ValidationError is a single field's validation failure: a row's, an option's
// or a constructor's argument's. It unwraps to ErrValidation.
type ValidationError struct {
	Field   string
	Message string
}

// Error renders the field and message.
func (e *ValidationError) Error() string {
	return fmt.Sprintf("flywheel: %s %s", e.Field, e.Message)
}

// Unwrap exposes ErrValidation for errors.Is.
func (e *ValidationError) Unwrap() error { return ErrValidation }

// newValidationError builds a ValidationError for field with message msg.
func newValidationError(field, msg string) error {
	return &ValidationError{Field: field, Message: msg}
}

// ErrAlreadyEnqueued reports that an enqueue collided with a job already holding
// one of its unique keys: the job carrying the same UniqueKey, in any state for as
// long as its row exists, or the live job carrying the same UniqueActiveKey.
// Callers compare it with errors.Is and treat the work as already submitted.
//
// Insert and Enqueue return it inside an *AlreadyEnqueuedError naming that job, so
// errors.As recovers the holder's id and errors.Is matches either form.
var ErrAlreadyEnqueued = errors.New("jobs: already enqueued")

// AlreadyEnqueuedError is what Insert and Enqueue return when a unique key
// collides, and what RetryJobWithOptions wraps when a forced retry cannot go live
// because another job holds its UniqueActiveKey. It names the job already holding
// the key, so a caller that wanted the work done can join that job — wait on
// ExistingID — rather than drop the request. It unwraps to ErrAlreadyEnqueued and
// its message is that sentinel's, so errors.Is(err, ErrAlreadyEnqueued) and every
// match on the text keep working.
//
// The holder is read after the collision, on the executor the write ran on — the
// caller's transaction when InsertOpts.Exec is one. ExistingID is empty only when the
// holder could not be identified: it left the key's scope before the read (a
// UniqueActiveKey holder reached a terminal state, which frees the key, or a delete or
// retention freed a UniqueKey holder's), or the read itself failed. DeleteJob clears the
// keys of the job it deletes, but a job a host soft-deleted with an UPDATE of its own still
// holds its key, since neither unique index excludes deleted_at, so ExistingID can then name
// a job FindJob reports as not found.
//
// A failed read never masks a collision on a UniqueKey. For an insert with a
// UniqueActiveKey, an item of InsertBatch included, the read's failure is the error, and
// isn't ErrAlreadyEnqueued: the job that holds that key may have expired, and then the new
// one takes its place (InsertOpts.UniqueActiveKey), so nothing says that the work is
// enqueued.
type AlreadyEnqueuedError struct {
	// ExistingID is the id of the job holding Key, or empty when it could not be
	// identified.
	ExistingID string
	// Key is the colliding key: the UniqueKey when a job holds it, otherwise the
	// UniqueActiveKey a live job holds. When the read succeeded but found no holder, it
	// is the UniqueActiveKey if the write set one, else the UniqueKey: the key freed
	// between the collision and the read, and a live holder reaching a terminal state
	// is what almost always frees one (a UniqueKey frees only when its holder is
	// deleted, purged, or removed by retention). When the read failed, it is the first
	// key the write set, UniqueKey before UniqueActiveKey.
	Key string
}

// Error returns ErrAlreadyEnqueued's message unchanged: the text is a contract.
func (e *AlreadyEnqueuedError) Error() string { return ErrAlreadyEnqueued.Error() }

// Unwrap exposes ErrAlreadyEnqueued for errors.Is.
func (e *AlreadyEnqueuedError) Unwrap() error { return ErrAlreadyEnqueued }

// ErrFollowUpLimit is returned by Finalize when a worker returns more follow-ups
// than the configured limit. It is deliberately fatal rather than truncating:
// silently dropping some would lose work with no signal, so the finalize
// transaction rolls back and nothing is enqueued. The Runner then discards the job
// with this error on its run, since every retry would return the same fan-out;
// CompleteTx returns it to the worker like any other error. A worker with more children
// than the limit returns some and inserts the rest itself, with InsertMany and
// InsertOpts.Parent set to its own job, or spawns jobs that each return a part.
var ErrFollowUpLimit = errors.New("flywheel: follow-up count exceeds the configured limit")

// ErrNoChildren is returned by Finalize when a worker returns a Result.OnChildrenEnd
// but no FollowUp with Parent set. The list follows the end of the job's children, so
// a job without one has nothing for it to follow, and most likely a FollowUp is
// missing its Parent. It ends the job, or is returned by CompleteTx, as
// ErrFollowUpLimit is.
var ErrNoChildren = errors.New("flywheel: OnChildrenEnd needs a follow-up with Parent set")

// refusedResultError marks an error a finalize raised from what the worker itself
// returned: an output, a follow-up or a continuation that cannot be stored. The same
// result is refused every time. A refusal of what the host's InsertHook added is
// not one, since the worker did nothing wrong. Its text is the cause's own.
type refusedResultError struct {
	cause error
	// output is set when the output is what cannot be stored.
	output bool
}

// Error returns the cause's message unchanged.
func (e *refusedResultError) Error() string { return e.cause.Error() }

// Unwrap exposes the cause for errors.Is and errors.As.
func (e *refusedResultError) Unwrap() error { return e.cause }

// isRefusedResult reports whether a finalize failed because the attempt's result
// cannot be stored, rather than because of the database. The two sentinels are
// matched by themselves too, for a Driver of the host's own that returns them.
func isRefusedResult(err error) bool {
	if _, ok := errors.AsType[*refusedResultError](err); ok {
		return true
	}
	return errors.Is(err, ErrFollowUpLimit) || errors.Is(err, ErrNoChildren)
}

// ErrRunAlreadyRecorded is returned by SeedRun when a seeded run collides with
// an existing (job_id, attempt) pair. It is the job_runs counterpart of
// ErrAlreadyEnqueued: the database rejected the row, so the attempt is already
// recorded and the caller's write was a duplicate.
var ErrRunAlreadyRecorded = errors.New("flywheel: run already recorded for this attempt")

// ErrUnknownKind is the error a Runner records for a claimed job whose kind its
// Registry does not register. Within RunnerConfig.UnknownKindGrace of the job's
// enqueue, or of its first run under a limit, the job is deferred, a snooze that
// spends none of its retry budget, with this error on its audit row and its
// FinishEvent, so a runner that registers the kind can take it. Past the window
// it is the permanent error the job is discarded with. Match it with errors.Is:
// the discard wraps it.
var ErrUnknownKind = errors.New("jobs: unknown job kind")

// ErrDecodeArgs reports that a job's stored args could not be decoded into its
// worker's args type, so the worker never ran. The stored bytes never change, so
// no retry can succeed: the Runner classifies the failure ErrorValidation,
// without consulting the worker's Classifier, and the job is discarded on that
// attempt. The error a decode failure returns keeps its text — the kind and the
// decoder's message — and unwraps to ErrDecodeArgs, ErrValidation, and the
// decoder's own error.
//
// A worker that must accept args its type cannot decode declares json.RawMessage
// args and decodes inside Work, where its Classifier applies.
var ErrDecodeArgs = errors.New("jobs: decode args")

// ErrJobCancelled is the cause a Runner with RunnerConfig.CooperativeCancel gives
// a running attempt's context when an operator cancels its job: read it with
// context.Cause(ctx). A worker that sees it should stop and return; the job is
// already cancelled. An attempt whose worker returns an error after it is
// recorded as cancelled, with that error wrapped in this one, unclassified; one
// whose worker returns success keeps its success. Either way the attempt's
// result is not applied to the job.
var ErrJobCancelled = errors.New("jobs: job cancelled while running")

// ErrClaimLost reports that a running attempt no longer holds its job's claim,
// because the lease sweep reclaimed the job, an operator cancelled or retried
// it, or another runner holds it now. It is the cause a Runner with
// RunnerConfig.CancelOnLostClaim gives the attempt's context when the runner
// finds its claim gone: read it with context.Cause(ctx). CompleteTx returns it,
// wrapped, when its fence matches no row, and so does a Driver's InsertRunStub, for
// an attempt that then doesn't start; match it with errors.Is. A worker that
// sees it should stop, rolling back a transaction it completed the job on,
// because a second attempt may be running the same job and this attempt's
// result will be discarded.
var ErrClaimLost = errors.New("jobs: claim lost while running")

// ErrInterrupted is the cause of a running attempt's cancelled context when the context
// given to Run or RunUntilIdle has ended, by a cancel or by its deadline: the process is
// stopping, or its time is up. A Node ends the context of its runners when only
// NodeConfig.InterruptGrace is left of its DrainTimeout, when a component fails, and on
// Interrupt.
//
// Read the cause with context.Cause(ctx), and compare it with errors.Is: it also wraps the
// cause that the context given to Run ended with, when that had one of its own, as those of
// signal.NotifyContext and context.WithCancelCause do.
//
// A worker that sees it should stop and return an error, the context's own or any other. The
// attempt is then recorded with OutcomeInterrupted, and its job goes back to the queue at
// once with no attempt spent, up to DriverOpts.MaxInterruptions times. A worker that returns
// no error is recorded as having succeeded, whether it finished or not.
//
// The error an interrupted attempt is recorded with wraps it, beside the worker's own. That
// is FinishEvent.Err, and what Driver.Finalize is given.
var ErrInterrupted = errors.New("jobs: attempt interrupted by a shutdown")

// decodeArgsError is the error a registered worker's dispatch returns when the
// job's args do not decode. Its text is the one the runtime has always written to
// the run row, and it is a type rather than a chain of %w because fmt.Errorf
// prints every operand it wraps: wrapping the two sentinels that way would append
// their text to the message.
type decodeArgsError struct {
	kind string
	err  error
}

// Error names the kind and the decoder's message.
func (e *decodeArgsError) Error() string {
	return fmt.Sprintf("jobs: decode args for kind %q: %v", e.kind, e.err)
}

// Unwrap exposes ErrDecodeArgs, ErrValidation, and the decoder's own error for
// errors.Is and errors.As.
func (e *decodeArgsError) Unwrap() []error { return []error{ErrDecodeArgs, ErrValidation, e.err} }

// ErrUnsupportedDialect is returned by Migrate, IndexSet, Indexes, and
// InstallIndexes for a dialect that cannot express the runtime's partial
// indexes (anything but postgres and sqlite). It is wrapped with the offending
// dialect name, so every one of those entry points fails identically under
// errors.Is.
var ErrUnsupportedDialect = errors.New("flywheel: unsupported dialect")

// ErrIndexDrift is the sentinel an IndexDriftError unwraps to, so a caller can
// branch on errors.Is(err, ErrIndexDrift) without depending on the error's
// concrete type. It is returned by InstallIndexes and Migrate when an installed
// index's definition has drifted from the runtime's and reconciliation was not
// requested.
var ErrIndexDrift = errors.New("flywheel: installed index definition has drifted")

// IndexDriftError is returned by the installer when one or more installed indexes
// have drifted from the runtime's definitions and reconciliation was not enabled.
// It carries every drift so a host can act on all of them at once rather than
// rediscovering them one failed deploy at a time. It unwraps to ErrIndexDrift.
//
// The default is to return this rather than to reconcile, because correcting the
// drift takes a table-wide ACCESS EXCLUSIVE lock a host should choose to pay: this
// failure is recoverable, while a lock taken on a deploy the host did not ask for
// is a stall under load. Set IndexOpts.Reconcile or MigrateOpts.Reconcile to
// reconcile instead.
type IndexDriftError struct {
	// Drift is every index whose installed definition differs from the runtime's,
	// each naming the installed and the expected definition.
	Drift []IndexDrift
}

// Error names each drifted index, what is installed, and what was expected, so a
// host can act without reading library source.
//
// An invalid index is described as what it is — the leftover of a concurrent
// build that failed part-way, or of one still at work — with its own fix, because its
// definition usually matches exactly: printing two identical definitions under "drifted"
// and advising reconciliation, which takes an ACCESS EXCLUSIVE lock, would send an
// operator after the wrong problem. Re-running the install with Concurrently repairs it
// without blocking writers. Only one that is not a performance index and has another
// definition too is left for reconciliation, since dropping a unique index is a guarantee
// the host gives up on purpose, and an index with no Kind may be one.
//
// An index is missing here when somebody else dropped it while the install ran.
func (e *IndexDriftError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "flywheel: %d installed index(es) do not match the runtime's:", len(e.Drift))
	drifted := false
	for _, d := range e.Drift {
		same := d.asDeclared()
		switch {
		case d.Installed == "":
			fmt.Fprintf(&b, "\n  %s: missing; re-run `flywheel migrate` (InstallIndexes or Migrate) to build it", d.Name)
			continue
		case d.Invalid:
			fmt.Fprintf(&b, "\n  %s: invalid — a CREATE INDEX CONCURRENTLY that failed part-way, or is still at work, "+
				"left it unused by every query and maintained by every write", d.Name)
			if same || d.Kind == IndexPerformance {
				b.WriteString("; re-run `flywheel migrate --concurrently` (IndexOpts.Concurrently or " +
					"MigrateOpts.Concurrently) to rebuild it without blocking writers")
			} else {
				drifted = true
				b.WriteString("; its definition has drifted too")
			}
		default:
			drifted = true
			fmt.Fprintf(&b, "\n  %s: definition has drifted", d.Name)
		}
		if !same {
			fmt.Fprintf(&b, "\n    installed: %s\n    expected:  %s", d.Installed, d.Expected)
		}
	}
	if drifted {
		b.WriteString("\nenable reconciliation (IndexOpts.Reconcile or MigrateOpts.Reconcile) to rebuild drifted " +
			"definitions, or drop each by hand and re-run `flywheel migrate`: a unique index holds no key in between")
	}
	return b.String()
}

// Unwrap exposes ErrIndexDrift for errors.Is.
func (e *IndexDriftError) Unwrap() error { return ErrIndexDrift }

// ErrSchemaUnversioned is returned by Migrate for a database that has any of the
// runtime's tables but no schema version recorded in job_schema_migrations.
// Migrate cannot tell which schema files such tables already hold, so it refuses
// before it writes anything. The wrapping error names the tables it found.
//
// Either v0.43 or an older release migrated the database last: open it once with
// v0.47.0, whose Migrate records the version, then run this release's. Or a
// host's own migration tool owns the schema: that tool applies the schema files
// (Migrations), and the host never calls Migrate.
var ErrSchemaUnversioned = errors.New("flywheel: the database has the runtime's tables but no recorded schema version")

// ErrSchemaIncompatible is the sentinel a SchemaIncompatibleError unwraps to, so
// a caller can branch on errors.Is(err, ErrSchemaIncompatible) without depending
// on the error's concrete type. Migrate and SchemaDiff return it when the
// runtime's tables differ from what it declares in a way they cannot settle by
// adding tables and columns.
var ErrSchemaIncompatible = errors.New("flywheel: database schema is incompatible with the runtime")

// SchemaIncompatibleError is returned when the database's copy of the runtime's
// tables differs from what the runtime declares in a way Migrate does not change
// in place. Migrate returns it for a missing column it cannot add: one that is
// NOT NULL without a default, or part of a primary key. SchemaDiff returns it for
// those and for a column whose type, default, nullability or primary key would
// change how the runtime's SQL behaves, which Migrate leaves alone and
// InspectSchemaWithOptions reports. It carries every such difference, so a host
// fixes them all at once rather than one failed start at a time, and it unwraps
// to ErrSchemaIncompatible.
//
// Migrate returns it before it adds any missing table or column. There is no
// option to accept the differences: each one is a change in behavior (a filter
// that fails, times that sort wrong, a number that overflows, an insert that
// fails), and the fix is the host's own DDL, which docs/RUNBOOK.md gives for each
// type. A difference the runtime works with unchanged, such as a uuid id column
// where it declares text, is accepted and never reported here.
type SchemaIncompatibleError struct {
	// Drift is every difference Migrate does not change in place, each naming
	// the table and column, the kind of difference, and what was expected and
	// found.
	Drift []SchemaDrift
}

// Error names each difference, what was expected and what was found, and the
// fix, so a host can act without reading library source.
func (e *SchemaIncompatibleError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "flywheel: %d difference(s) between the database schema and the runtime's that Migrate does not change in place:",
		len(e.Drift))
	for _, d := range e.Drift {
		b.WriteString("\n  " + d.String())
		if d.Kind != SchemaDriftMissing {
			continue
		}
		if d.Column == "" {
			b.WriteString(": missing")
			continue
		}
		fmt.Fprintf(&b, ": missing (%s), and a column that is NOT NULL without a default, or part of the primary key, "+
			"can't be added to an existing table", d.Expected)
	}
	b.WriteString("\nchange each column to what is expected with your own DDL, then run Migrate again " +
		"(docs/RUNBOOK.md, \"Migrate refuses an incompatible schema\")")
	return b.String()
}

// Unwrap exposes ErrSchemaIncompatible for errors.Is.
func (e *SchemaIncompatibleError) Unwrap() error { return ErrSchemaIncompatible }

// ErrSQLitePragma reports a SQLite database that is not set up for the runtime to
// run on: a file that is not in WAL, one that keeps its journal in memory included;
// no busy_timeout; synchronous OFF; or a database in memory on a pool that may open a
// second connection. NewSQLiteDriver and NewSQLiteDriverWithOptions return it, and so
// do NewRunner, NewScheduler and SweepWithOptions when they build the driver.
//
// The returned error wraps it and names what is wrong, the pragma or the pool, so
// match it with errors.Is(err, ErrSQLitePragma) rather than by its text.
var ErrSQLitePragma = errors.New("flywheel: sqlite database is not set up for the runtime")

// ErrRunnerStopped is returned by RunUntilIdle when Stop ended the dispatch loop
// before the queue reached a terminal state. It promised a drained queue and did
// not deliver one, so it says so rather than returning nil.
//
// Run returns nil for the same event: a requested stop is how Run is meant to
// end.
var ErrRunnerStopped = errors.New("flywheel: runner stopped before the queue drained")

// DrainTimeoutError is what Drain returns when its deadline arrives before the
// pool empties, carrying how many jobs were still executing at that instant.
//
// The count is the point. "Some in-flight jobs may not have finished" is a
// warning; "3 jobs still in flight" is a diagnostic, and it is the number a host
// needs to decide whether its drain budget is sized for its workload. Those jobs
// keep their leases and are recovered by the lease sweep, exactly as they would
// be after a process kill.
type DrainTimeoutError struct {
	// InFlight is how many jobs were executing when the deadline arrived.
	InFlight int
	// Err is the deadline's own error, so errors.Is reaches
	// context.DeadlineExceeded and context.Canceled through it.
	Err error
}

// Error renders the count alongside the deadline that cut the drain short.
func (e *DrainTimeoutError) Error() string {
	return fmt.Sprintf("flywheel: runner drain left %d jobs in flight: %v", e.InFlight, e.Err)
}

// Unwrap exposes the deadline error for errors.Is.
func (e *DrainTimeoutError) Unwrap() error { return e.Err }

// ErrMissingKind is returned by Insert when the args value does not name its
// job kind. An args type used with Insert must implement Kind() string.
var ErrMissingKind = errors.New("jobs: args value must implement Kind() string")

// RunnerConfig validation errors returned by NewRunner.
var (
	errRunnerNeedsDB       = errors.New("jobs: runner config requires DB")
	errRunnerNeedsRegistry = errors.New("jobs: runner config requires Registry")
	errRunnerNeedsQueue    = errors.New("jobs: runner config requires at least one queue")
	// errRunnerNeedsResource is returned when a Limiter is configured without a
	// Resource. The gate runs before the claim, so the resource must be knowable
	// without inspecting a job — it is a property of the Runner, not the work.
	errRunnerNeedsResource = errors.New("jobs: runner config requires Resource when Limiter is set")
	// errRunnerCooperativeCancelNeedsHeartbeat is returned when CooperativeCancel
	// is set with renewal disabled. A cancel is noticed by the renewal after it,
	// so with no renewal nothing would ever notice one, and the setting would
	// silently do nothing.
	errRunnerCooperativeCancelNeedsHeartbeat = errors.New(
		"jobs: runner config: CooperativeCancel needs the lease heartbeat, and HeartbeatInterval is negative",
	)
	// errRunnerCancelOnLostClaimNeedsHeartbeat is returned when CancelOnLostClaim
	// is set with renewal disabled: a lost claim is found by a renewal, so with
	// none the setting would silently do nothing.
	errRunnerCancelOnLostClaimNeedsHeartbeat = errors.New(
		"jobs: runner config: CancelOnLostClaim needs the lease heartbeat, and HeartbeatInterval is negative",
	)
	// errRunnerMiddleware is returned, wrapped with the entry's index, for a nil
	// RunnerConfig.Middleware entry or one that returns a nil AttemptFunc, which
	// would otherwise panic on the first attempt, far from the mistake.
	errRunnerMiddleware = errors.New("jobs: runner config")
)

// errForeignAttempt is what the end of a middleware chain returns when a
// middleware calls next with an Attempt the Runner did not build: there is no
// claimed job behind it to run.
var errForeignAttempt = errors.New("jobs: middleware called next with an Attempt the Runner did not build")

// errWorkerPanicked wraps a recovered worker panic.
var errWorkerPanicked = errors.New("jobs: worker panicked")

// maxPanicStack is the byte cap on a recovered panic's stack, as carried on its
// panicError and recorded in its run's error_payload.
const maxPanicStack = 16 * 1024

// panicError is a recovered worker panic. Its text stays the short panic
// message, "jobs: worker panicked: <value>", and it unwraps to
// errWorkerPanicked; it also carries the goroutine's stack at the panic, so the
// finalize can record where the worker panicked without widening the Driver
// interface. The finalize finds it with errors.As through the Runner's
// classification wrapper.
type panicError struct {
	value any
	stack string
}

// Error returns the panic message without the stack.
func (e *panicError) Error() string { return fmt.Sprintf("%s: %v", errWorkerPanicked, e.value) }

// Unwrap exposes errWorkerPanicked for errors.Is.
func (e *panicError) Unwrap() error { return errWorkerPanicked }

// recoveredPanic builds the error a recovered panic is recorded as. It is called
// from the deferred function that recovered rec, so the stack it captures still
// holds the frames that panicked.
func recoveredPanic(rec any) *panicError {
	return &panicError{value: rec, stack: truncate(string(debug.Stack()), maxPanicStack)}
}

// recovering calls fn, code of the host's that the Runner runs outside Work, and returns
// its panic, or nil when it didn't: one that nothing recovers ends the process, with every
// other job on it.
func recovering(fn func()) (panicked *panicError) {
	defer func() {
		if rec := recover(); rec != nil {
			panicked = recoveredPanic(rec)
		}
	}()
	fn()
	return nil
}

// SchedulerConfig validation errors returned by NewScheduler.
//
// They are unexported for the same reason errRunnerNeedsDB is: a
// construction failure is a wiring bug the caller fixes in source, not a
// runtime condition it branches on. An exported sentinel invites a caller to
// handle what it should have prevented.
var (
	errSchedulerNeedsDB     = errors.New("jobs: scheduler config requires DB")
	errSchedulerNeedsClient = errors.New("jobs: scheduler config requires Client")
)

// errPeriodicNoSchedule is returned when a periodic definition has neither a
// cron expression nor an interval.
var errPeriodicNoSchedule = errors.New("jobs: periodic has no schedule")

// ErrPeriodicNotFound is returned by SetPeriodicActive, DeletePeriodic,
// PausePeriodic, and ResumePeriodic when no periodic definition has the
// requested slug.
var ErrPeriodicNotFound = errors.New("flywheel: periodic not found")

// ErrJobTerminal is returned when an operator action targets a job that has
// already reached a terminal state (succeeded, cancelled, discarded, expired). The
// runtime refuses the write rather than overwriting a recorded outcome and its
// finalized_at stamp. A bulk Replay whose States name StateSucceeded without
// Force is refused with it too: re-running succeeded work must be deliberate.
var ErrJobTerminal = errors.New("flywheel: job has already reached a terminal state")

// ErrJobRunning is returned when a retry targets a job whose attempt is still
// running: a running job, or, with RetryOpts.Force, a finished one whose attempt has
// not returned (see there). Re-queueing it would let a runner start a second attempt
// while the first still runs, so the job's work would run twice at once. The runtime
// refuses the write and leaves the job and its lease as they were: wait for the
// attempt to finish, or set RetryOpts.AllowRunning to re-queue it anyway.
var ErrJobRunning = errors.New("flywheel: job is running")

// ErrJobStateChanged is returned, wrapped with the state found, when a retry
// with RetryOpts.IfState targets a job that is no longer in that state: a runner
// claimed it, it finished, or another operator acted on it since the caller read
// it. The runtime refuses the write and leaves the job as it was: read the job
// again and decide again.
var ErrJobStateChanged = errors.New("flywheel: job state changed")

// ErrJobNotTerminal is returned when an operator action that needs a finished
// job, such as DeleteJob or PurgeJob, targets one that hasn't finished: a job that is
// available, retryable, scheduled, paused, or held. (A running one is refused with
// ErrJobRunning.) The runtime refuses the write and leaves the job as it was:
// cancel it first, or wait for it to finish.
var ErrJobNotTerminal = errors.New("flywheel: job has not reached a terminal state")

// ErrStillNeeded is returned by DeleteJob and PurgeJob for a finished job that its group, or
// what follows it, still needs. The job is a parent or a child in a group that has not
// ended and whose end something follows (Result.OnChildrenEnd). Or a job that has not
// finished follows it, or follows its parent, and reads what it follows
// (EndedJob.StillEnded) and what the children made (ChildOutputs). Or it is the row of a
// batch (InsertBatch) of which an item has not finished, whether something follows the batch
// or not. The runtime refuses the removal and leaves the job as it was: let what is live in
// the group and what follows it finish, or cancel it, and remove the job then.
var ErrStillNeeded = errors.New("flywheel: job is still needed by its group or by what follows it")

// ErrReplayUnbounded is returned by Replay when neither Kinds nor FailedSince is
// set. An unscoped replay of every discarded job in the database is almost never
// the intent, so the runtime refuses it rather than doing something enormous by
// accident. Bound it by kind or a failure window, or use ReplayByParent to bound
// it by lineage.
var ErrReplayUnbounded = errors.New("flywheel: replay must be bounded by kind, lineage, or a failure window")
