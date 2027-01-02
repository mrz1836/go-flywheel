// Package core is the implementation of the durable, Postgres- and
// SQLite-backed background-work runtime: it enqueues, dispatches, retries,
// audits, schedules, and recovers typed jobs. Consumers do not import it
// directly — the root flywheel package is an API-stable facade over it, and the
// internal/ boundary is what keeps this seam private.
//
// It owns the runtime's row and typed structs (RawJob, Job[A]) and reaches the
// database through a two-implementation Driver seam, so the runtime code never
// sees the SQL dialect. It reaches the database only through the Executor
// interface, and depends on no host application packages, which is what lets
// the whole module ship standalone behind the facade.
package core

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"
)

// ExecutorClass is a free-form routing label that pairs a job with the executor
// pool eligible to run it. It is a convention, not a closed enum: a local or
// SQLite deployment uses "local" (or the empty wildcard), an AWS deployment uses
// "lambda" or "ecs", and a specialized pool uses any string you like ("gpu",
// "high-mem", ...). Its string value is the stable wire form persisted on
// jobs.executor_class and job_runs.executor_class.
//
// The empty class — AnyClass — is the wildcard: a job carrying it may be claimed
// by any runner, and a runner configured with ClaimAnyClass claims jobs of every
// class. Routing a job to a dedicated pool is just a matter of giving the job and
// that pool's runner the same non-empty class.
type ExecutorClass string

// AnyClass is the empty wildcard executor class. A job inserted with AnyClass
// (the default) is claimable by every runner regardless of the runner's own
// class; it is the right choice whenever a job is not pinned to a specific
// executor pool.
const AnyClass ExecutorClass = ""

// ErrorClass classifies a worker error. Permanent and validation errors stop
// retrying; transient and timeout errors are retried.
type ErrorClass string

// Recognized ErrorClass values.
const (
	ErrorTransient  ErrorClass = "transient"
	ErrorPermanent  ErrorClass = "permanent"
	ErrorValidation ErrorClass = "validation"
	ErrorTimeout    ErrorClass = "timeout"
)

// Valid reports whether c is a recognized ErrorClass.
func (c ErrorClass) Valid() bool {
	switch c {
	case ErrorTransient, ErrorPermanent, ErrorValidation, ErrorTimeout:
		return true
	default:
		return false
	}
}

// JobState is a job's lifecycle state. Its string values are the stable wire
// form persisted on jobs rows.
type JobState string

// Recognized JobState values.
const (
	StateAvailable JobState = "available"
	StateRunning   JobState = "running"
	StateRetryable JobState = "retryable"
	StateScheduled JobState = "scheduled"
	// StatePaused is non-terminal but not claimable: an operator has paused the job
	// so no runner picks it up, and it stays so until a resume returns it to
	// available, or to held under a limit. A paused batch is unfinished work, so it
	// keeps RunUntilIdle polling, but no claim will ever advance it. A pause doesn't
	// stop a job's expiry: at that it is ended, paused or not. See
	// PauseByParent/ResumeByParent.
	StatePaused JobState = "paused"
	// StateHeld is a live job that the runtime itself keeps out of the claim until its hold
	// ends, as paused is one that an operator does. It is unfinished work too, and expires
	// like any job that waits. JobView.Hold says why it is held, and since when.
	StateHeld      JobState = "held"
	StateSucceeded JobState = "succeeded"
	StateCancelled JobState = "cancelled"
	StateDiscarded JobState = "discarded"
	// StateExpired is a job that was still waiting to start at its expiry, and was ended
	// without starting again. It is a finished state, and no failure of the job's worker:
	// the job may never have run. One that did run had an attempt that failed, or that was
	// snoozed, interrupted or lost, and expired while it waited for the next.
	StateExpired JobState = "expired"
)

// Valid reports whether s is a recognized JobState.
func (s JobState) Valid() bool {
	switch s {
	case StateAvailable, StateRunning, StateRetryable, StateScheduled, StatePaused, StateHeld,
		StateSucceeded, StateCancelled, StateDiscarded, StateExpired:
		return true
	default:
		return false
	}
}

// RunOutcome is the outcome of a single job attempt. Its string values are the
// stable wire form persisted on job_runs rows.
type RunOutcome string

// Recognized RunOutcome values.
const (
	OutcomeStarted   RunOutcome = "started"
	OutcomeSuccess   RunOutcome = "success"
	OutcomeError     RunOutcome = "error"
	OutcomeSnooze    RunOutcome = "snooze"
	OutcomeCancelled RunOutcome = "cancelled"
	OutcomeTimeout   RunOutcome = "timeout"
	OutcomeCrashed   RunOutcome = "crashed"
	// OutcomeInterrupted is an attempt that its process's shutdown stopped before it
	// finished. It is no failure: its job goes back to the queue at once, and no attempt is
	// spent, up to DriverOpts.MaxInterruptions times. After that an interruption spends one.
	// An attempt that was stopped before its worker started has this outcome too, and is
	// always free.
	OutcomeInterrupted RunOutcome = "interrupted"
)

// Valid reports whether o is a recognized RunOutcome.
func (o RunOutcome) Valid() bool {
	switch o {
	case OutcomeStarted, OutcomeSuccess, OutcomeError, OutcomeSnooze,
		OutcomeCancelled, OutcomeTimeout, OutcomeCrashed, OutcomeInterrupted:
		return true
	default:
		return false
	}
}

// Args is any JSON-serializable struct passed to a worker.
type Args any

// Worker runs the jobs of one kind. A host implements it, and registers it with
// Register.
type Worker[A Args] interface {
	// Kind is the stable worker name, persisted as jobs.kind.
	Kind() string
	// Work runs the job. It executes outside any transaction, and the Runner
	// records what it returns afterwards, in a transaction of its own. A worker
	// whose effect is a write to the runtime's own database can instead
	// complete the job in its own transaction, with CompleteTx, so the write and
	// the completion commit together.
	//
	// ctx ends when the attempt should stop, and context.Cause(ctx) says why:
	// ErrInterrupted when the process is stopping or the Runner's own deadline has
	// passed, context.DeadlineExceeded when the attempt's timeout has (Timeouter),
	// ErrJobCancelled and ErrClaimLost where the RunnerConfig asks for them. A worker
	// that stops for it returns an error, ctx.Err() or any other. One that returns nil
	// is recorded as having succeeded, and the rest of its work is never done.
	Work(ctx context.Context, job *Job[A]) (Result, error)
}

// Retryable is an optional worker interface. When implemented, the Runner uses
// NextRetry to compute the backoff delay instead of the default schedule. When
// NextRetry panics, the attempt takes the default schedule's delay, and the Runner
// logs a warning. It is asked about an interrupted attempt too, with the worker's error,
// and the delay applies only if the interruption spends an attempt.
type Retryable interface {
	NextRetry(err error, attempt int) time.Duration
}

// Classifier is an optional worker interface. When implemented, the Runner uses
// Classify to decide whether an error is retried. When Classify panics, the error
// has the class it would have without a Classifier, and the Runner logs a warning. It
// is not asked about an interrupted attempt, which is no failure.
type Classifier interface {
	Classify(err error) ErrorClass
}

// Defaults is an optional worker interface that declares a kind's routing once, on its
// worker, and what follows its jobs. Register calls Defaults once and keeps nine of
// the fields it returns: Queue, Priority, MaxAttempts, Timeout, ExpiresIn,
// ExecutorClass, Tags, Limit, and OnEnd. Every other field (UniqueKey, UniqueActiveKey,
// ScheduleAt, ExpiresAt, Parent, Exec, RequestID, Metadata) is ignored: use ExpiresIn
// for a kind.
//
// An insert that knows the worker's Registry fills each of the first eight it leaves
// zero from them, so a field the call sets always wins. These inserts know it:
//   - Registry.Enqueue, through any Client;
//   - every insert through a Client built with ClientOpts.Registry: Insert,
//     Enqueue, InsertMany, InsertManyTyped, InsertBatch, TriggerPeriodic, and the
//     periodic fires of a Scheduler whose SchedulerConfig.Client it is;
//   - a Runner's finalize, through RunnerConfig.Registry: the follow-ups and the
//     continuations it inserts.
//
// A Client built with NewClient, the flywheel CLI's enqueue, and a custom Driver
// that does not finalize through a built-in one apply none, and neither does a
// Registry that does not register the kind.
//
// A field resolves in this order: the call's own value, then the kind's
// Defaults, then the runtime's default (queue "default", priority 100, 25
// attempts, no timeout, no expiry, AnyClass, no tags, no limit). Tags count as left zero when
// the call names none, and the kind's then replace them whole, never merged. ExpiresIn
// counts as set when the call sets ExpiresAt, or a negative ExpiresIn for no expiry. A
// FollowUp names no max attempts, timeout or expiry, so a follow-up takes those from
// its kind's Defaults or the runtime's. A continuation's queue, executor class, and
// priority take its own value, then the kind's Defaults, then the followed job's
// (see Continuation). A Timeout is stored on the job like
// InsertOpts.Timeout, so it overrides the worker's Timeouter. Since a zero field
// is one the call left unset, a call cannot choose AnyClass for a kind whose
// Defaults name an ExecutorClass, or no tags for a kind whose Defaults name some.
// The Defaults tags meet the limits InsertOpts.Tags does, at each insert.
//
// Limit holds for every job of the kind, whoever inserts it. It gives the Name alone, and an
// insert may give only the Key: Register panics for a Limit with a Key, which would be that of
// every job. A job that was inserted by somebody who doesn't know the Registry, by plain SQL or
// before the worker named a limit is under none. The Runner that claims it doesn't start it then,
// but puts it under the limit, with no key, and holds it until the limit lets it in. That takes
// one claim more, which counts in Job.Attempt, but it spends no attempt and leaves no run. A job
// whose insert named another limit keeps that. In a rolling deploy that first gives a kind a limit,
// the runners of the older build start the jobs that were inserted without it, and more of the kind
// may run at once than the limit allows until the last of them has stopped.
//
// OnEnd is not a default but an addition: every job of the kind has it, beside the OnEnd
// of its insert. An insert that knows the Registry writes it, or else the Runner that
// first starts the job, or else whoever ends it and knows the Registry: a job control
// doesn't, so a job that is cancelled before any Runner started it may lack it. A job
// keeps the list it has, whatever a later release declares.
//
// What follows a job has the list of its own kind, but a kind doesn't repeat: an entry
// whose kind already led to the job is left out, with a warning, so that two kinds which
// name each other come to an end. Register panics for an OnEnd that no job could store,
// or that names the worker's own kind.
type Defaults interface {
	Defaults() InsertOpts
}

// Timeouter is an optional worker interface. When implemented, the Runner cancels
// the worker's ctx after the returned duration, turning a hung attempt into a
// context.DeadlineExceeded that retries via the normal backoff and records a
// timeout outcome. A zero or negative duration means no per-kind timeout; an
// InsertOpts.Timeout overrides it. A worker that ignores ctx cancellation still
// runs to completion, and the heartbeat renews its lease for as long as it does:
// nothing else ends it.
//
// Register calls Timeout too, and the Runner before each attempt whose job has no
// timeout of its own. When it panics there, the worker isn't run without the bound:
// the attempt fails as one whose worker panicked does, and the Runner logs a warning.
type Timeouter interface {
	Timeout() time.Duration
}

// Job is what a worker receives. RunID and Logger are injected by the Runner.
// ID is the same on every attempt of a job, which makes it, and EffectKey built
// on it, the stable identity of the work; RunID names one attempt.
type Job[A Args] struct {
	ID    string
	Kind  string
	Queue string
	Args  A
	// Attempt is this run's attempt number: 1 on the job's first claim and one
	// more on every claim after it. Every claim counts, including one that ended
	// in a snooze, which raises MaxAttempts by one so it spends none of the retry
	// budget, a deferral by a runner that does not register the kind (see
	// RunnerConfig.UnknownKindGrace), which is a snooze too, an attempt that a
	// shutdown interrupted, which raises it as well, and a claim that only put the job
	// under the limit of its kind (Defaults), which does so too. So a worker's first
	// run of a job can see an Attempt above 1, and a retry backoff keyed on it
	// (the Runner's, or a Retryable's) starts from that rung. What each of them
	// preserves is the headroom, MaxAttempts - Attempt.
	Attempt     int
	MaxAttempts int
	ParentJobID *string
	// EnqueuedAt is when the job was inserted (jobs.created_at), the same instant
	// JobView.EnqueuedAt reports. It is fixed for the job's lifetime: a retry, a
	// snooze, or an InsertOpts.ScheduleAt moves when the job runs, not this.
	EnqueuedAt time.Time
	Tags       []string
	// Metadata is the job's metadata object as the claim returned it: the keys
	// its insert stored (InsertOpts.Metadata or FollowUp.Metadata, and an
	// InsertHook's), the request id under MetadataKeyRequestID, the trace
	// context a follow-up inherits under MetadataKeyTraceParent and
	// MetadataKeyTraceState, and what a continuation follows, under the reserved key
	// flywheel_ended, which Ended decodes. It is "{}" for a job inserted with none of these,
	// and may be empty for a row written outside the runtime or on a Job the
	// Runner did not build.
	//
	// It is read-only. It shares the bytes the claim returned rather than copying
	// them, so a worker that changes it changes what every other reader of this
	// attempt sees, and nothing a worker writes to it is stored. Read one key with
	// MetadataValue, or unmarshal it once to read several.
	Metadata json.RawMessage
	// Logger is RunnerConfig.Logger (slog.Default when unset) carrying the
	// attempt's fields under the keys the slog observer's lines use: job_id,
	// kind, queue, run_id, attempt, and max_attempts, plus request_id when the
	// job was enqueued with one. A worker's lines can then be filtered by queue
	// or by attempt, say whether the attempt was the job's last, and be read
	// beside the runtime's own lines for the same attempt.
	Logger *slog.Logger
	// RunID is the pre-allocated job_runs.id for this attempt, and it is new for
	// every attempt: a retry, a snooze, one after a shutdown or a crash, a forced
	// retry and a replay each get another. Use it to link a record to the attempt that
	// made it, as a foreign key (the run row already exists) or in logs. Do not
	// use it as an idempotency key: a retry would carry a different one and the
	// effect would repeat. Use EffectKey for that.
	RunID string

	// progress carries SetProgress's reports to the attempt's heartbeat. It is
	// nil on a Job the Runner did not build, which makes SetProgress a no-op.
	progress *progressSink
	// completion is the attempt's state for CompleteTx, which completes the job
	// on the worker's own transaction. It is nil on a Job the Runner did not
	// build, which CompleteTx refuses.
	completion *txCompletion
}

// MetadataValue returns the value stored under key in the job's metadata,
// decoded as encoding/json decodes a value into an any: a string, a float64, a
// bool, nil, a []any, or a map[string]any. ok is false when the key is absent,
// or when Metadata is empty or not a JSON object.
//
// It decodes Metadata on every call and keeps nothing, so a worker that reads
// several keys unmarshals Metadata once instead.
func (j *Job[A]) MetadataValue(key string) (any, bool) {
	return metadataValue(j.Metadata, key)
}

// RawJob is a claimed jobs row as the Driver returns it, before the Runner
// binds it into a typed Job[A].
type RawJob struct {
	ID          string
	Kind        string
	Queue       string
	Args        []byte
	Attempt     int
	MaxAttempts int
	// TimeoutMs, when non-nil, is this job's per-job execution timeout in
	// milliseconds, applied by the Runner around the worker call.
	TimeoutMs *int
	// LeaseToken is the fence for this claim. The Runner carries it back into
	// Finalize and every lease renewal; a claim superseded by a sweep or a
	// concurrent operator action no longer matches, so its finalize is a true
	// no-op rather than a race the first finisher wins.
	//
	// One token is minted per claim call, not per row: the claim stamps a single
	// value on every job in the batch. That is sufficient because every guard is
	// `id = ? AND lease_token = ?` — two jobs sharing a token are still
	// disambiguated by id, and a job cannot appear in two concurrent claims,
	// since it must be released and re-claimed first, which is a new call and a
	// new token. Stated explicitly because "the token is not unique per row"
	// reads like a bug to a reader who has not worked it through.
	LeaseToken  string
	ParentJobID *string
	Tags        []string
	// CreatedAt is when the job was inserted; the Runner hands it to the worker
	// as Job.EnqueuedAt and measures RunnerConfig.UnknownKindGrace from it, but
	// for a job under a limit. A Driver that leaves it zero opts every job out of
	// that grace.
	CreatedAt time.Time
	// ScheduledAt is when this attempt became claimable. A retry or a snooze
	// moves it forward, so it is not the enqueue time. A job that a shutdown handed
	// back, or the lease sweep, keeps it, so it can lie before the attempt that was
	// stopped.
	ScheduledAt time.Time
	// Limit is the limit the job is under (InsertOpts.Limit), zero for none. The finalize
	// goes by it to free the job's place under it.
	Limit LimitKey
	// Metadata is the raw jobs.metadata JSON blob. The Runner threads its request_id
	// through to the worker's ctx and slog attrs, hands the whole object to the worker
	// as Job.Metadata and to every Middleware as Attempt.Metadata, and the finalize
	// reads its trace context for the follow-ups it inserts. A worker reads the request
	// id via [ctxutil.RequestIDFrom] rather than parsing it.
	Metadata []byte

	// hasKindList is whether the job has the list of what follows its end that its kind
	// declares (Defaults). A claim of a Driver that doesn't tell reads false, and costs
	// the attempts of such a kind a statement each.
	hasKindList bool
	// lists is whether anything follows the job's end, as a claim read it (claimedLists).
	lists claimedLists
}

// claimedLists is what a claim read of a job's lists of what follows it, on_end and
// on_children_end. The zero value is not known: a Driver that builds its RawJobs itself
// doesn't tell, and the finalize then reads it back.
type claimedLists uint8

const (
	// listsNone is a job that had neither when it was claimed, and that its runner has given
	// none since.
	listsNone claimedLists = iota + 1
	// listsSome is a job that has one.
	listsSome
)

// Result is what a worker returns on success.
type Result struct {
	// Output is the worker's structured output, stored on the JobRun. One whose
	// JSON is larger than DriverOpts.MaxOutputBytes (64 KiB by default) is stored
	// as a TruncatedOutput: its size and its first kilobyte.
	Output any
	// Snooze, when non-nil, reschedules the job for the given delay without
	// consuming an attempt.
	Snooze *time.Duration
	// Cancel, when true, moves the job to a terminal cancelled state.
	Cancel bool
	// FollowUps are jobs to enqueue atomically with the finalize. One with Parent set
	// is a child of this job.
	FollowUps []FollowUp
	// OnChildrenEnd lists what to enqueue when the job and all of its children have
	// ended, at most MaxContinuations of them. It takes at least one FollowUp with Parent
	// set, or the result is refused with ErrNoChildren, and is read of a success alone.
	//
	// The job and its children are a group, and it ends once: with the last child still
	// pending, in the transaction that ends it, whether that is a finalize, a cancel, the
	// lease sweep or the expiry pass. EndSuccess holds when every child succeeded, and
	// EndFailure when one was cancelled, was discarded or expired. All of the job's children
	// count, those of an earlier run included. A child whose UniqueKey a job outside the group
	// holds is not inserted, and is not waited for: EndedJob.Skipped counts those, and when
	// they are all there is, the group ends with the job itself, as a success.
	//
	// A cancelled child counts as ended at the cancel, so a continuation can start while
	// that child's worker is still running (EndedJob.AttemptMayRun). A group can end more
	// than once: a finished child that is retried, or a child added later, opens it again.
	// When children failed, replay the children (ReplayByParent) and not the job: its new
	// run adds children to the same group, in which the old failure still counts.
	//
	// The continuation reads what the children recorded with ChildOutputs, by
	// EndedJob.JobID.
	OnChildrenEnd []Continuation
	// CostMicros is the accumulated external-call cost for this attempt.
	CostMicros int64
}

// FollowUp describes a job a worker asks to be enqueued with its own result. It is a
// child of the worker's job when Parent is set, and a job by itself otherwise.
//
// A field it leaves zero (Queue, Priority, ExecutorClass, Tags) takes its kind's
// Defaults in the Runner's Registry, then the runtime's default. It names no max
// attempts, timeout or expiry, so the follow-up takes those from the same Defaults, or
// the runtime's. A kind the Runner's Registry does not register takes the runtime's
// defaults alone.
type FollowUp struct {
	Kind string
	// Args is the follow-up's payload, encoded as JSON. A []byte is taken as JSON that is encoded
	// already, as BatchItem.Args and Enqueue take it, and empty for {}. One that isn't valid
	// JSON discards the job that returns it, as any args that can't be encoded do.
	Args      any
	Queue     string
	UniqueKey string
	// ScheduleAt, when set, is when the follow-up becomes claimable, as
	// InsertOpts.ScheduleAt is for an insert. Nil makes it claimable at once.
	ScheduleAt *time.Time
	// Parent, when true, makes the follow-up a child of the spawning job: it sets its
	// parent_job_id.
	Parent   bool
	Priority int
	// ExecutorClass routes the follow-up to a specific executor pool. Empty
	// (AnyClass) leaves it claimable by any runner.
	ExecutorClass ExecutorClass
	// Tags and Metadata are stored on the follow-up as InsertOpts.Tags and
	// InsertOpts.Metadata are, under the same limits; the follow-up's request id is
	// the finishing job's. A refused one discards the job that returns it, with the
	// reason on its run. Metadata only an InsertHook makes too large fails the
	// finalize instead, and the lease sweep recovers the job. When the hook panics,
	// the follow-up is enqueued without what it adds, with a warning.
	//
	// The follow-up also inherits the finishing job's trace context, its
	// MetadataKeyTraceParent and MetadataKeyTraceState, unless Metadata or the
	// Runner's InsertHook sets either key; the two are inherited together or not
	// at all. An inherited key never fails the finalize: one that would push the
	// merged object past MaxMetadataBytes is left out.
	Tags     []string
	Metadata map[string]any
	// Limit puts the follow-up under a limit, as InsertOpts.Limit does, and one that leaves its
	// Name empty takes its kind's (Defaults). A refused one discards the job that returns it, as
	// a refused tag does.
	Limit LimitKey
	// OnEnd lists what to enqueue when the follow-up ends, as InsertOpts.OnEnd does. A refused
	// entry discards the job that returns it, as a refused tag does.
	OnEnd []Continuation
}

// InsertOpts configures a single Insert.
//
// Through Registry.Enqueue, or a Client built with ClientOpts.Registry, each of
// Queue, Priority, MaxAttempts, Timeout, ExpiresIn, ExecutorClass, Tags, and the Name of
// Limit left zero takes the kind's Defaults; see Defaults.
//
// For worked recipes and a decision table covering UniqueKey, UniqueActiveKey,
// the bucketed-key pattern, and correlating side effects to an attempt, see
// docs/COOKBOOK.md.
//
// On PostgreSQL an insert stamps the job's created_at, and its due time when
// ScheduleAt is nil, with the database's now(): the start of the transaction it
// runs in, so a job inserted in your transaction (Exec) carries the same time as
// the rows your transaction stamps with now(). On SQLite they are the process's
// clock, and a clock attached to the context (clock.WithClock) decides on both.
type InsertOpts struct {
	Queue string
	// UniqueKey enforces idempotency for as long as the job that carries it
	// exists: an insert collides with any job carrying the same key, terminal or
	// not. Use it for "enqueue this exact unit of work at most once".
	//
	// A consequence to plan for: a job enqueued with UniqueKey cannot be
	// re-enqueued while its row exists — the key collides with the original row,
	// terminal or not. To run that unit of work again, keep its row and retry it
	// (RetryJobWithOptions, or ReplayByParent/Replay for a cohort) rather than
	// re-enqueuing. If a later run is expected instead, UniqueActiveKey is the key
	// that frees on a terminal state.
	//
	// Retention frees the key: DeleteFinishedJobs hard-deletes a terminal job
	// older than its window, and an insert with the key then lands and runs the
	// work again. So does a DeleteJob, a BulkJobs delete, or a PurgeJob of the
	// job at once, and RestoreJob does not take the key back. When "at most once, ever" must outlive retention, hold the key
	// where retention cannot reach it: leave retention off or longer than the key
	// must hold, or insert the key into a table of your own under a unique
	// constraint, in the same transaction as the enqueue (Exec).
	UniqueKey string
	// UniqueActiveKey enforces idempotency only while a job is active (available,
	// running, retryable, scheduled, paused, or held): an insert collides only with a
	// still-live job carrying the same key, and the key frees up once that job
	// reaches a terminal state. Use it for "at most one in-flight job for this
	// subject", where a later run is expected once the current one finishes.
	//
	// An insert ends a job that still waits past its expiry (ExpiresAt), with what follows it,
	// and takes the key. With a transaction in Exec, both are part of that.
	//
	// For "at most once" across terminal states — colliding even with a terminal
	// job, until it is deleted — use UniqueKey instead.
	//
	// Keys that start with "flywheel:periodic:" are reserved: a periodic
	// schedule with OverlapSkip gives each fire "flywheel:periodic:" plus its
	// slug, so the schedule never has two live fires (see OverlapSkip). Nothing
	// refuses such a key, but a job that carries one holds that schedule's
	// fires back while it is live, exactly as a live fire does.
	UniqueActiveKey string
	// ScheduleAt, when set, is when the job becomes claimable: an absolute time,
	// stored as given. On PostgreSQL a claim compares it with the database's
	// now(), so the job is due once the database's clock reaches it, whatever
	// the clock of the process that inserted it or the one that claims it reads;
	// on SQLite it is compared with the claiming process's clock. A time computed
	// from your own clock (time.Now().Add(d)) carries that clock's error with it.
	// Nil makes the job claimable at once.
	ScheduleAt *time.Time
	// Limit bounds how many jobs of one Key run at once, and how fast they start, across all
	// queues and processes on the database. Name is the rule, a row of the table job_limits. A
	// change to the rule counts for the jobs that wait already. The zero value is no limit, and
	// so is a Name without a rule.
	//
	// The job is StateHeld until it is due and the limit has room for it (JobView.Hold). The
	// lowest Priority goes first, and among equals the one due first. ScheduledAt then becomes
	// the time at which the job may start.
	//
	// From then on the job counts against the limit, until it ends, fails or snoozes. It does
	// so even if no runner serves its queue or executor class, and the other jobs of its Key
	// wait for it. Pausing its queue frees its place at the next lease sweep.
	//
	// A kind can name the limit of its jobs (Defaults). Then give the Key alone, or nothing.
	//
	// A *ValidationError means a Key without a Name, given here or by the kind, a Name with "="
	// in it or a space at either end, or a Name or Key that is longer than 256 bytes or holds a NUL
	// or invalid UTF-8.
	Limit         LimitKey
	Parent        *string
	Priority      int
	ExecutorClass ExecutorClass
	MaxAttempts   int
	// Timeout, when > 0, bounds this job's worker execution: the Runner cancels
	// the worker's ctx after it elapses. It overrides the worker's Timeouter and
	// the runner's DefaultTimeout.
	Timeout time.Duration
	// ExpiresAt, when set, is when the job stops being worth starting: no attempt, the first
	// or a retry, starts at or after it. One that is running then goes on; Timeout bounds that.
	//
	// A job that still waits then, paused, held or neither, ends as StateExpired, and what follows a
	// failure is enqueued (OnEnd), with EndedJob.Reason ReasonExpired. The leading Scheduler
	// ends it, normally within five seconds; without a Scheduler, call ExpireJobs.
	//
	// A time that has passed is accepted, and the job ends without running. The zero time, one
	// not after ScheduleAt, and one past the year 9999 are refused with a *ValidationError. The
	// clock is the one ScheduleAt is compared with.
	//
	// A retry, replay or reschedule by hand clears an expiry that the new due time reaches, or
	// that has passed, and sets no other (RetryJobWithOptions).
	//
	// Set this or ExpiresIn; both are refused. With neither, an insert that knows the kind's
	// Registry takes its ExpiresIn (Defaults). Any other job never expires.
	ExpiresAt *time.Time
	// ExpiresIn is ExpiresAt as a time after the job is due: after ScheduleAt, or after the
	// insert when that is nil. A job due tomorrow with ten minutes has ten minutes tomorrow.
	// It is counted once, at the insert: the runtime's own retries and snoozes don't move the
	// expiry, and no job control counts it again.
	//
	// Zero takes the kind's, as above. A negative one, such as -1, means no expiry, whatever
	// the kind's Defaults say.
	ExpiresIn time.Duration
	// Exec, when set, writes the job row through the caller's executor — a pgx or
	// database/sql transaction or pool, adapted by pgxexec.Wrap or WrapSQL — so
	// the job commits or rolls back with the caller's own writes (outbox).
	//
	// The insert is one INSERT … ON CONFLICT DO NOTHING RETURNING id, which is how
	// it learns whether the row landed. At READ COMMITTED, PostgreSQL's default,
	// a unique-key collision therefore leaves the transaction usable: it comes
	// back as an *AlreadyEnqueuedError while the caller's later writes and its
	// commit still succeed. Under REPEATABLE READ or SERIALIZABLE, a collision
	// with a holder that committed after the transaction took its snapshot
	// surfaces as PostgreSQL's serialization failure (SQLSTATE 40001), which such
	// a caller already has to retry; the retried transaction sees the holder and
	// gets the *AlreadyEnqueuedError. A failure of the read that names the holder
	// aborts a PostgreSQL transaction like any failed statement; the collision is
	// still reported, but for one with a UniqueActiveKey (AlreadyEnqueuedError).
	//
	// On PostgreSQL an executor that is neither a pool nor a transaction, such as a wrapper of
	// a pool that leaves out Begin, can end no job. One past its expiry then holds its
	// UniqueActiveKey against the insert until the Scheduler ends it. On SQLite pass no such
	// executor: what the runtime takes for one transaction could run on two connections.
	//
	// On PostgreSQL your transaction holds until it ends each unique key it inserts, and each
	// expired job it ended for a UniqueActiveKey, with the job's parent. So two transactions
	// that make several inserts each can deadlock: when they take their keys in different
	// orders, and in one order too when the holders of their active keys have expired, which
	// may have a parent in common. PostgreSQL then fails one of the two: make it again from the
	// start.
	//
	// With a Wakeups hub (ClientOpts.Wakeups, or WithWakeups), an insert on the
	// caller's transaction cannot wake runners itself: the runtime cannot see the
	// commit, and a runner woken before it would find nothing. When Exec
	// implements AfterCommitter, the wake is registered there and runs after the
	// commit; a wrapper that adds it forwards Dialect too:
	//
	//	type hookedTx struct{ Executor; tx *appTx } // appTx runs OnCommit funcs after COMMIT
	//	func (h hookedTx) AfterCommit(fn func()) { h.tx.OnCommit(fn) }
	//	func (h hookedTx) Dialect() Dialect      { return DialectPostgres }
	//	_, err := Insert(ctx, c, args, InsertOpts{Exec: hookedTx{pgxexec.Wrap(tx.Tx), tx}})
	//
	// Otherwise call Wake once the commit has returned:
	//
	//	_, err := Insert(ctx, c, args, InsertOpts{Queue: "mail", Exec: pgxexec.Wrap(tx)})
	//	if err == nil && tx.Commit(ctx) == nil {
	//		wakeups.Wake(ctx, "mail")
	//	}
	//
	// Without either, runners find the job at their next poll.
	Exec Executor
	// RequestID, when non-empty, is stamped on the job's metadata so the
	// Runner can thread it through ctx + slog on dequeue. Falls back to
	// [ctxutil.RequestIDFrom] on the caller's ctx when this field is empty.
	RequestID string
	// Tags label the job. They are stored in order with duplicates dropped, at
	// most MaxTags of them, each 1 to MaxTagBytes bytes of valid UTF-8 with no
	// control characters; anything else fails the insert with a
	// *ValidationError naming "tags", and nothing is written. A tag filter
	// matches a job carrying any of its tags.
	Tags []string
	// Metadata is merged into the job's metadata object: over the request id,
	// whose key it cannot replace, and under the keys of the Client's
	// InsertHook, which override its own. A merged object larger than
	// MaxMetadataBytes, or one JSON cannot encode, fails the insert with a
	// *ValidationError naming "metadata", and nothing is written.
	//
	// The worker reads it back as Job.Metadata. MetadataKeyTraceParent and
	// MetadataKeyTraceState are the W3C trace context's keys: the job's
	// follow-ups and continuations inherit them (see FollowUp.Metadata).
	Metadata map[string]any
	// OnEnd lists what to enqueue when the job ends, at most MaxContinuations of them,
	// each for a success, a failure or any end. They are enqueued in the transaction that
	// ends the job, also when its process was killed. A retry of the runtime's own and a
	// snooze are not ends. See Continuation.
	//
	// They are beside what the job's kind declares, the OnEnd of its worker's Defaults,
	// and replace none of it.
	//
	// An entry without a condition or a kind, or one that can't be stored, fails the
	// insert with a *ValidationError naming "on_end", and nothing is written.
	OnEnd []Continuation
}
