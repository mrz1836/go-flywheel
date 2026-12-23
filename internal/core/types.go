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
	// StatePaused is non-terminal but not claimable: an operator has held the job
	// so no runner picks it up, and it stays held until a resume returns it to
	// available. It is the one state that is neither claimable nor terminal — a
	// paused batch is unfinished work, so it keeps RunUntilIdle polling, but no
	// claim will ever advance it. See PauseByParent/ResumeByParent.
	StatePaused    JobState = "paused"
	StateSucceeded JobState = "succeeded"
	StateCancelled JobState = "cancelled"
	StateDiscarded JobState = "discarded"
)

// Valid reports whether s is a recognized JobState.
func (s JobState) Valid() bool {
	switch s {
	case StateAvailable, StateRunning, StateRetryable, StateScheduled, StatePaused,
		StateSucceeded, StateCancelled, StateDiscarded:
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
)

// Valid reports whether o is a recognized RunOutcome.
func (o RunOutcome) Valid() bool {
	switch o {
	case OutcomeStarted, OutcomeSuccess, OutcomeError, OutcomeSnooze,
		OutcomeCancelled, OutcomeTimeout, OutcomeCrashed:
		return true
	default:
		return false
	}
}

// Args is any JSON-serializable struct passed to a worker.
type Args any

// Worker is the interface domain authors implement. The runtime ships the
// interface; implementations arrive in later phases.
type Worker[A Args] interface {
	// Kind is the stable worker name, persisted as jobs.kind.
	Kind() string
	// Work runs the job. It executes outside any transaction, and the Runner
	// records what it returns afterwards, in a transaction of its own. A worker
	// whose effect is a write to the runtime's own database can instead
	// complete the job in its own transaction, with CompleteTx, so the write and
	// the completion commit together.
	Work(ctx context.Context, job *Job[A]) (Result, error)
}

// Retryable is an optional worker interface. When implemented, the Runner uses
// NextRetry to compute the backoff delay instead of the default schedule.
type Retryable interface {
	NextRetry(err error, attempt int) time.Duration
}

// Classifier is an optional worker interface. When implemented, the Runner uses
// Classify to decide whether an error is retried.
type Classifier interface {
	Classify(err error) ErrorClass
}

// Defaults is an optional worker interface that declares a kind's routing once,
// on its worker. Register calls Defaults once and keeps six of the fields it
// returns: Queue, Priority, MaxAttempts, Timeout, ExecutorClass, and Tags. Every
// other field (UniqueKey, UniqueActiveKey, ScheduleAt, Parent, Exec, RequestID,
// Metadata) is ignored.
//
// An insert that knows the worker's Registry fills each of those fields it leaves
// zero from them, so a field the call sets always wins. These inserts know it:
//   - Registry.Enqueue, through any Client;
//   - every insert through a Client built with ClientOpts.Registry: Insert,
//     Enqueue, InsertMany, InsertManyTyped, and the periodic fires of a
//     Scheduler whose SchedulerConfig.Client it is;
//   - a Runner's finalize, through RunnerConfig.Registry: the follow-ups it
//     inserts and the barrier continuation it declares.
//
// A Client built with NewClient, the flywheel CLI's enqueue, and a custom Driver
// that does not finalize through a built-in one apply none, and neither does a
// Registry that does not register the kind.
//
// A field resolves in this order: the call's own value, then the kind's
// Defaults, then the runtime's default (queue "default", priority 100, 25
// attempts, no timeout, AnyClass, no tags). Tags count as left zero when the
// call names none, and the kind's then replace them whole, never merged. A
// FollowUp names no max attempts or timeout, so a follow-up takes those from its
// kind's Defaults or the runtime's. A barrier continuation's queue, executor
// class, and priority take the Barrier's own value, then the kind's Defaults,
// then the spawning job's (see Barrier). A Timeout is stored on the job like
// InsertOpts.Timeout, so it overrides the worker's Timeouter. Since a zero field
// is one the call left unset, a call cannot choose AnyClass for a kind whose
// Defaults name an ExecutorClass, or no tags for a kind whose Defaults name some.
// The Defaults tags meet the limits InsertOpts.Tags does, at each insert.
type Defaults interface {
	Defaults() InsertOpts
}

// Timeouter is an optional worker interface. When implemented, the Runner cancels
// the worker's ctx after the returned duration, turning a hung attempt into a
// context.DeadlineExceeded that retries via the normal backoff and records a
// timeout outcome. A zero or negative duration means no per-kind timeout; an
// InsertOpts.Timeout overrides it. A worker that ignores ctx cancellation still
// runs to completion — the lease sweep remains the ultimate backstop.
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
	// budget, and a deferral by a runner that does not register the kind (see
	// RunnerConfig.UnknownKindGrace), which is a snooze too. So a worker's first
	// run of a job can see an Attempt above 1, and a retry backoff keyed on it
	// (the Runner's, or a Retryable's) starts from that rung. What a snooze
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
	// InsertHook's), the request id under MetadataKeyRequestID, and the trace
	// context a follow-up inherits under MetadataKeyTraceParent and
	// MetadataKeyTraceState. It is "{}" for a job inserted with none of these,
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
	// every attempt: a retry, a snooze, a reclaim after a crash, a forced retry
	// and a replay each get another. Use it to link a record to the attempt that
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
	// as Job.EnqueuedAt and measures RunnerConfig.UnknownKindGrace from it. A
	// Driver that leaves it zero opts every job out of that grace.
	CreatedAt time.Time
	// ScheduledAt is when this attempt became claimable. A retry or a snooze
	// moves it forward, so it is not the enqueue time.
	ScheduledAt time.Time
	// Metadata is the raw jobs.metadata JSON blob. The Runner threads its
	// request_id through to the worker's ctx and slog attrs, hands the whole
	// object to the worker as Job.Metadata and to every Middleware as
	// Attempt.Metadata, and the finalize reads its trace context for the
	// follow-ups and barrier continuation it inserts. A worker reads the request
	// id via [ctxutil.RequestIDFrom] rather than parsing it.
	Metadata []byte
}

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
	// FollowUps are child jobs enqueued atomically with finalization.
	FollowUps []FollowUp
	// Barrier, when set, declares a continuation to run once every child in this
	// result reaches a terminal state. It requires at least one FollowUp with Parent
	// set — the barrier is scoped to this job's children — and is applied only on a
	// successful finalize, alongside those children. See Barrier.
	Barrier *Barrier
	// CostMicros is the accumulated external-call cost for this attempt.
	CostMicros int64
}

// Barrier declares a continuation that runs once every child of this generation
// has reached a terminal state. A worker returns it alongside the children
// themselves (Result.FollowUps with Parent set).
//
// The continuation is enqueued in the transaction that makes the last pending
// child terminal: its finalize, a cancel, or the sweep's discard. A child whose
// UniqueKey another job holds is not inserted, so it is not waited for; when that
// leaves none pending, the declaring finalize enqueues the continuation. On
// PostgreSQL, when every child collides and a child the job already had finishes
// while that finalize is still uncommitted, neither may see the other, and the
// continuation is not enqueued. It is keyed
// ("barrier:<parent id>") so a retried, discarded, cancelled, or superseded child
// can never enqueue it twice. It runs when the last child reaches any terminal
// state — succeeded, cancelled, or discarded — because a partly-failed generation
// still needs its finalizer. A cancelled running child counts as terminal at the
// cancel, so the continuation can start while that child's worker is still
// running: a cancel fences an attempt's result, it does not await the worker. The
// continuation reads its children's recorded outputs through ChildOutputs.
//
// The continuation is resolved when the barrier is declared, in the finalize
// that returns it. Each of Queue, ExecutorClass, and Priority takes the Barrier's
// own value, then the continuation kind's Defaults in the Runner's Registry, then
// the spawning job's; its max attempts, timeout, and tags take the kind's
// Defaults, or the runtime's. All of it is stored with the barrier, so whichever
// path fires it builds the same continuation, and a kind without Defaults
// inherits the spawning job's routing.
//
// A barrier-bearing generation is bounded by DriverOpts.BarrierMaxChildren
// (default 10,000): the barrier costs an index-only completion count per child
// finalize, so a wider fan-out is refused with ErrBarrierTooWide, directing the
// host to a tree of bounded generations.
type Barrier struct {
	// Kind is the continuation's worker kind. Required.
	Kind string
	// Args is the continuation's payload.
	Args any
	// Queue and ExecutorClass route the continuation. An empty value takes the
	// continuation kind's Defaults, then the spawning job's.
	Queue         string
	ExecutorClass ExecutorClass
	// Priority, when zero, takes the continuation kind's Defaults, then the
	// spawning job's.
	Priority int
}

// FollowUp describes a child job a worker requests be enqueued.
//
// A field it leaves zero (Queue, Priority, ExecutorClass, Tags) takes its kind's
// Defaults in the Runner's Registry, then the runtime's default. It names no max
// attempts or timeout, so the child takes those from the same Defaults, or the
// runtime's. A kind the Runner's Registry does not register takes the runtime's
// defaults alone.
type FollowUp struct {
	Kind      string
	Args      any
	Queue     string
	UniqueKey string
	// ScheduleAt, when set, is when the child becomes claimable, as
	// InsertOpts.ScheduleAt is for an insert. Nil makes it claimable at once.
	ScheduleAt *time.Time
	// Parent, when true, sets the child's parent_job_id to the spawning job.
	Parent   bool
	Priority int
	// ExecutorClass routes the child job to a specific executor pool. Empty
	// (AnyClass) leaves the child claimable by any runner.
	ExecutorClass ExecutorClass
	// Tags and Metadata are stored on the child as InsertOpts.Tags and
	// InsertOpts.Metadata are, under the same limits; the child's request id is
	// the finishing job's. A refused one discards the job that returns it, with the
	// reason on its run. Metadata only an InsertHook makes too large fails the
	// finalize instead, and the lease sweep recovers the job.
	//
	// The child also inherits the finishing job's trace context, its
	// MetadataKeyTraceParent and MetadataKeyTraceState, unless Metadata or the
	// Runner's InsertHook sets either key; the two are inherited together or not
	// at all. An inherited key never fails the finalize: one that would push the
	// merged object past MaxMetadataBytes is left out.
	Tags     []string
	Metadata map[string]any
}

// InsertOpts configures a single Insert.
//
// Through Registry.Enqueue, or a Client built with ClientOpts.Registry, each of
// Queue, Priority, MaxAttempts, Timeout, ExecutorClass, and Tags left zero takes
// the kind's Defaults; see Defaults.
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
	// work again. When "at most once, ever" must outlive retention, hold the key
	// where retention cannot reach it: leave retention off or longer than the key
	// must hold, or insert the key into a table of your own under a unique
	// constraint, in the same transaction as the enqueue (Exec).
	UniqueKey string
	// UniqueActiveKey enforces idempotency only while a job is active (available,
	// running, retryable, scheduled, or paused): an insert collides only with a
	// still-live job carrying the same key, and the key frees up once that job
	// reaches a terminal state. Use it for "at most one in-flight job for this
	// subject", where a later run is expected once the current one finishes.
	//
	// For "at most once" across terminal states — colliding even with a terminal
	// job, until retention deletes it — use UniqueKey instead.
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
	ScheduleAt    *time.Time
	Parent        *string
	Priority      int
	ExecutorClass ExecutorClass
	MaxAttempts   int
	// Timeout, when > 0, bounds this job's worker execution: the Runner cancels
	// the worker's ctx after it elapses. It overrides the worker's Timeouter and
	// the runner's DefaultTimeout.
	Timeout time.Duration
	// Exec, when set, writes the job row through the caller's executor — a pgx or
	// database/sql transaction or pool, adapted by pgxexec.Wrap or WrapSQL — so
	// the job commits or rolls back with the caller's own writes (outbox). A GORM
	// caller wraps its transaction's connection: WrapSQL(tx.Statement.ConnPool).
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
	// still reported.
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
	// Otherwise call Wake once the commit has returned (with GORM, after
	// Transaction returns nil):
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
	// follow-ups and barrier continuation inherit them (see FollowUp.Metadata).
	Metadata map[string]any
}
