package core

import (
	"time"
)

// jobRow is a row of the jobs table, as the runtime writes and reads it. The
// runtime owns its row structs so it stays decoupled from any host
// application's models. Each field holds the column of the same name in snake
// case; the statements name every column they read or write, and the schema
// files declare them (migrations/). Every column the runtime relies on is NOT
// NULL with a matching default, and the table carries deleted_at, which DeleteJob
// and a bulk delete set, so a job can be restored: every statement on jobs leaves
// such a job out unless it says why (TestSoftDeleteInventory).
//
// LeaseToken is the exception to "every column the runtime relies on is NOT
// NULL": it identifies the claim that currently holds the job, so it is null
// for exactly as long as no claim does. It is stamped by the claim, required by
// finalize and lease renewal, and cleared on every transition out of running —
// which is what makes "this attempt still holds the job" answerable, as distinct
// from "this job is running". It carries no index: it is only ever read in a
// predicate already anchored by id, the primary key.
type jobRow struct {
	ID              string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	Metadata        jsonText
	Kind            string
	Queue           string
	Args            jsonText
	Priority        int
	State           string
	Attempt         int
	MaxAttempts     int
	TimeoutMs       *int
	ScheduledAt     time.Time
	LeasedUntil     *time.Time
	LeaseToken      *string
	UniqueKey       *string
	UniqueActiveKey *string
	ParentJobID     *string
	ExecutorClass   string
	FinalizedAt     *time.Time
	Tags            jsonText
	// OnEnd is what the job's insert asked to follow its end (onEndList), and
	// OnChildrenEnd what its last successful run asked to follow the end of its children
	// (childrenEndList). Both are NULL for most jobs, and that is all the end of such a
	// job looks at. They stay after what they name was enqueued, since a job that is
	// retried can end again.
	OnEnd         jsonText
	OnChildrenEnd jsonText
	// SourceJobID is the job this one was enqueued to follow, nil for a job that follows
	// none. jobs_source is its index.
	SourceJobID *string
	// ExpiresAt is when the job stops being worth starting, nil for never. No attempt
	// starts at or after it; one that is running then is left alone. jobs_expiry is its
	// index.
	ExpiresAt *time.Time
	// ExpiresIn is the expiry of a row that is being inserted, as a time after the insert,
	// when the database is to stamp it (setExpiry). ExpiresAt is nil then. It is no column.
	ExpiresIn time.Duration
	// LimitName and LimitKey are the limit the job is under, and whose budget of it the job
	// counts against (LimitKey). LimitName is nil for a job under no limit, whose key says
	// nothing. The column limit_key is never NULL: LimitKey is nil in a row still to insert.
	LimitName *string
	LimitKey  *string
	// HoldReason, HoldUntil and HeldAt are why the job is held, until when and since when
	// (JobHold). All three are nil in any state but held. jobs_held is their index.
	HoldReason *string
	HoldUntil  *time.Time
	HeldAt     *time.Time
	// DeletedAt is when the job was soft-deleted, nil while it is live. Only the
	// reads that reach deleted jobs, and the locks of the single-job controls,
	// select it.
	DeletedAt *time.Time
}

// jobRunRow is the runtime's own mapping of the job_runs table: one audit row
// per attempt, with no soft-delete and NOT-NULL constraints on every identity
// and timing column the runtime always writes.
//
// It is insert-plus-one-update, not append-only: InsertRunStub inserts the row
// with outcome started before the worker runs, and exactly one of Finalize or
// the lease sweep updates it to its final outcome. A superseded finalize that
// lands after the sweep is the one case a row is updated twice, and it leaves
// finished_at as the sweep wrote it (see runFinalizeUpdate).
//
// That update is kept HOT-eligible on PostgreSQL, deliberately: no column it
// writes is indexed, so the new tuple version stays on its page and no index
// gains an entry. finished_at in particular is not indexed — an index on it is
// what a time-windowed read would naturally want, and it measured at about 10%
// of drain throughput and 21% more WAL per job (docs/BENCHMARKS.md). Windowed
// reads find runs through job_run_finishes instead (see jobRunFinishRow).
//
// Its three timestamps are stamped in UTC (see newRunRow). On PostgreSQL the
// columns are timestamptz and the zone is immaterial; on SQLite a timestamp is
// text, which every value being in UTC makes sort as the times do.
//
// # The analytics columns
//
// Kind, Queue, QueueWaitMs, JobState, and Superseded exist so per-kind
// statistics read job_runs alone. They ride on writes the runtime already makes
// — InsertRunStub's insert and Finalize's update — so they cost no statement.
// Every one is defaulted or nullable, so a binary older than them keeps writing
// valid rows to a schema that has them: an old binary's row carries kind = ”,
// which the stats aggregate resolves through jobs (see resolvedKindExpr).
type jobRunRow struct {
	ID               string
	JobID            string
	Attempt          int
	Kind             string
	Queue            string
	ExecutorClass    string
	ExecutorID       string
	StartedAt        time.Time
	FinishedAt       *time.Time
	Outcome          string
	ErrorClass       *string
	ErrorMessage     *string
	ErrorPayload     jsonText
	Output           jsonText
	DurationMs       *int
	QueueWaitMs      *int
	CostMicros       *int64
	EnqueuedChildren int
	// ErrorFingerprint groups a failed attempt with the others that failed the
	// same way: 16 hex characters over the kind, the error class, and the stored
	// message with its ids and numbers masked (see ErrorFingerprint), or over the
	// value the worker's error supplies through ErrorFingerprinter. Only an
	// attempt whose outcome is error or timeout carries one. Nullable, so a row
	// an older binary writes is valid; a read computes it for such a row.
	ErrorFingerprint *string
	// JobState is the job state this attempt's finalize applied: retryable versus
	// discarded is what splits a retried failure from a final one, so job-level
	// outcomes are countable from runs alone. It is NULL while the attempt runs,
	// NULL when the finalize was superseded (it applied nothing), and, when the
	// lease sweep reclaimed the job from a crashed attempt, the state the sweep
	// applied: available, or discarded when that attempt was the job's last or its
	// DriverOpts.MaxCrashes-th crash.
	JobState *string
	// Superseded records that the attempt's finalize found its claim gone — the
	// job was cancelled or reclaimed underneath it — so the outcome on this row
	// was never applied to the job. It is the durable form of SupersedeEvent: a
	// double-execution signal a host can count after the fact.
	Superseded bool
	// Progress is the last RunProgress the attempt's heartbeat wrote, as JSON,
	// and ProgressAt the renewal it rode on, in UTC. Both are NULL for an
	// attempt that never reported, or finished within one heartbeat. The write
	// is an UPDATE by id of these two columns alone, and neither is indexed, so
	// it stays HOT-eligible like the finalize's.
	Progress   jsonText
	ProgressAt *time.Time
	CreatedAt  time.Time
}

// jobPeriodicRow is the runtime's own mapping of the job_periodics table. It has
// an explicit IsActive toggle and a PausedAt hold in place of soft-delete, so it
// carries no DeletedAt column — a deactivated or paused row stays inspectable.
type jobPeriodicRow struct {
	ID              string
	Slug            string
	Kind            string
	ArgsTemplate    jsonText
	Queue           string
	CronExpr        *string
	IntervalSeconds *int
	NextRunAt       time.Time
	LastEnqueuedAt  *time.Time
	// IsActive is a pointer, not a bool, so a definition can be inserted inactive:
	// a nil IsActive is written as the column's default, true, and only a pointer
	// to false writes false. The runtime's insert (insertPeriodicRow) writes it so.
	// The column is NOT NULL DEFAULT true.
	IsActive *bool
	// Source is the path that last wrote the definition: a PeriodicSource, or
	// empty on a row an older binary wrote.
	Source string
	// PausedAt is when an operator paused the definition with PausePeriodic, and
	// nil while it is not paused. A definition fires only when it is active and
	// not paused. PausePeriodic and ResumePeriodic alone write it and the three
	// columns after it: UpsertPeriodic, ReplacePeriodics, the Scheduler's start-up
	// apply, and its reconcile never do, so a pause holds through every restart
	// that re-declares the definition. Nullable, so a row an older binary inserts
	// is valid and not paused.
	PausedAt *time.Time
	// PausedByType, PausedByID, and PausedReason are the type, id, and reason of
	// the actor who paused the definition, while it is paused; empty otherwise.
	PausedByType string
	PausedByID   string
	PausedReason string
	// RecentJobs is the definition's latest fires, newest first, at most
	// PeriodicHistorySize: a JSON array of periodicFireEntry, rewritten under a
	// row lock in the transaction that records a fire.
	RecentJobs jsonText
	CreatedAt  time.Time
	UpdatedAt  time.Time
	// OverlapPolicy, CatchUpPolicy, and MaxCatchUp are the definition's policies
	// for a fire that is still live and for the buckets it missed. The columns
	// are NOT NULL with defaults ('allow', 'missed', 0) that are the behavior
	// every definition had before them, so a row an older binary inserts fires
	// as it always did. The runtime's insert writes an empty policy as its
	// default.
	OverlapPolicy string
	CatchUpPolicy string
	MaxCatchUp    int
}

// jobRunFinishRow is one entry in job_run_finishes, the append-only finish log
// that makes job_runs searchable by finished_at without indexing finished_at on
// job_runs itself (see jobRunRow for why that index is not there).
//
// The finalize that sets a run's finished_at, and the lease sweep that crashes a
// stub, write the run's entry in the same transaction — on PostgreSQL in the
// same statement, folded into the job_runs UPDATE with a data-modifying CTE — so
// the log is exactly the set of finished runs, keyed by when each finished. It is
// written once per run and never updated; retention deletes an entry with its
// run. A run an older release finalized has no entry until the backfill writes it
// (BackfillRunFinishes), which the stats rollup runs on its own.
//
// The primary key is the only index: (finished_at, run_id) puts every window
// read on one contiguous range of it, and makes the entry its own uniqueness
// guard, so a second writer of the same finish — the late finalize of a stub the
// sweep already crashed — is absorbed by ON CONFLICT DO NOTHING.
type jobRunFinishRow struct {
	FinishedAt time.Time
	RunID      string
}

// jobStatsHourlyRow is one hourly rollup of job_runs for one (kind, queue): the
// outcome counters, the success-duration and queue-wait distributions, and the
// cost, for runs whose finished_at falls in the UTC hour starting at
// BucketStartUnix. The rollup activity writes it (stats_rollup.go) and the stats
// reads sum it (stats.go).
//
// The bucket key is epoch seconds rather than a timestamp so that key equality is
// exact on both dialects: a SQLite timestamp is text whose spelling depends on
// the zone it was written in, and an integer has one spelling. Direct SQL turns it
// back into a time with to_timestamp(bucket_start_unix) on PostgreSQL and
// datetime(bucket_start_unix, 'unixepoch') on SQLite.
//
// Every counter is written, zero included, never left to the column's default. Only
// the columns of Enqueued and Interrupted have one, because a release added each to
// populated tables, which a NOT NULL column without a default refuses.
//
// An hour with no runs has no rows. Which hours the table speaks for — so that a
// missing hour means "nothing ran" rather than "not rolled up yet" — is recorded
// apart from the rows, in job_stats_progress (see jobStatsProgressRow).
type jobStatsHourlyRow struct {
	BucketStartUnix int64
	Kind            string
	Queue           string

	// Attempt outcome counters. Superseded attempts are counted only in
	// Superseded and excluded from every other counter and from the durations:
	// their outcome was never applied to the job.
	Attempts    int64
	Success     int64
	Error       int64
	Timeout     int64
	Snooze      int64
	Cancelled   int64
	Crashed     int64
	Interrupted int64
	Superseded  int64
	// Discarded counts the attempts that discarded their job — the job-level
	// failures, as distinct from the retried errors.
	Discarded int64
	// Enqueued counts the jobs inserted in the hour, by the insert time their
	// UUIDv7 ids carry: arrivals, to set against the attempts that finished. An
	// hour that only received inserts has rows too.
	Enqueued int64

	// The success-duration distribution, over successful attempts only, so a burst
	// of fast failures cannot read as a speed-up.
	DurCount     int64
	DurSumMs     int64
	DurMaxMs     int64
	DurP50Ms     int64
	DurP95Ms     int64
	DurP99Ms     int64
	DurHist      jsonText
	SlowestRunID *string

	// The queue-wait distribution, over every non-superseded attempt that recorded
	// one.
	WaitCount int64
	WaitSumMs int64
	WaitMaxMs int64
	WaitP95Ms int64
	WaitHist  jsonText

	CostMicrosSum int64
	// HistVersion names the bucket bounds DurHist and WaitHist were counted
	// against (see histBoundsV1), so a future change of bounds cannot be merged with
	// counts taken under the old ones.
	HistVersion int
	RolledAt    time.Time
}

// statsProgressID is the key of job_stats_progress's one row.
const statsProgressID = 1

// jobStatsProgressRow is the one row of job_stats_progress: the range of UTC
// hours job_stats_hourly is complete for, and a version that moves whenever a
// rolled hour or the range changes.
//
// Every hour in [CoveredFromUnix, CoveredToUnix) has been rolled up: its rows in
// job_stats_hourly count every run that finished in it, and an hour with no rows
// had none. The stats reads serve those hours from the rollup and everything
// outside them from raw runs; retention never deletes a run the range has not
// reached (see statsRetentionCap).
//
// The range is recorded rather than inferred from the rows because the rows
// cannot say it. An empty hour has no rows, so the first and last stored hours
// are not where coverage starts and ends; and a RebuildStats of hours the rollup
// has not reached yet stores rows past a gap of hours nothing has rolled. Every
// writer extends the range only across hours it has itself just rolled or proven
// empty, in the same transaction, so the range never spans an unrolled hour.
//
// RetainFromUnix is the oldest hour the rollup keeps — now minus StatsRetention
// as of its latest pass. While CoveredFromUnix is above it the rollup is still
// working back through history, and retention holds off the runs it has yet to
// count.
//
// Version increases with every write that changes a rolled hour or the range.
// Baselines memoizes on it, so a rebuild in any process invalidates every
// process's memo on its next read.
type jobStatsProgressRow struct {
	ID              int
	CoveredFromUnix int64
	CoveredToUnix   int64
	RetainFromUnix  int64
	Version         int64
	UpdatedAt       time.Time
}

// jobAuditRow is one entry of the control history: one change one control made
// to one target, with who made it and why. Entries are only ever inserted, by
// the control in the transaction that makes the change; they outlive the jobs
// and schedules they name, and only DeleteAuditEntries removes them.
//
// TargetID is the target's stable name — a job's id, a periodic's slug — and is
// text whatever type a host gives jobs.id, so it is compared only with bound
// values, never joined to another table's key. CreatedAt is UTC, so SQLite's
// text comparison of it is a time comparison.
type jobAuditRow struct {
	ID         string
	CreatedAt  time.Time
	TargetType string
	TargetID   string
	Action     string
	ActorType  string
	ActorID    string
	Reason     string
	Source     string
	RequestID  string
	Details    jsonText
}

// jobKindRow is one kind of the published catalog: the KindInfo a node's
// registry reported for it, who published it last and when, and when it was
// first published. PublishKinds upserts it and never deletes it, so a kind no
// release registers any more stays listed with an old published_at. TimeoutMs
// is NULL when the kind declares no timeout, OnEnd, a list of ContinuationView, when
// it declares nothing to follow its jobs, and LimitName when it puts its jobs under no
// limit. The times are UTC.
type jobKindRow struct {
	Kind             string
	Description      string
	ArgsSchema       jsonText
	ExampleArgs      jsonText
	Queue            string
	Priority         int
	MaxAttempts      int
	TimeoutMs        *int
	ExpiresInMs      *int64
	ExecutorClass    string
	ValidatesArgs    bool
	CustomBackoff    bool
	ClassifiesErrors bool
	PublishedBy      string
	FirstPublishedAt time.Time
	PublishedAt      time.Time
	OnEnd            jsonText
	LimitName        *string
}

// jobErrorGroupHourlyRow is one hour of one error group: the failed attempts of
// one kind that share a fingerprint, among the runs that finished in the UTC
// hour starting at BucketStartUnix. The stats rollup writes it in the same
// transaction as the hour's job_stats_hourly rows, replaces it with them, and
// prunes it with them, so the two tables always cover the same hours.
//
// A failure is an attempt whose outcome is error or timeout and that was not
// superseded. Discarded counts the failures that discarded their job.
// FirstRunID and LastRunID are the hour's earliest and latest failing runs, and
// SampleMessage is the latest one's stored message, cut at 512 bytes.
type jobErrorGroupHourlyRow struct {
	BucketStartUnix int64
	Kind            string
	Fingerprint     string
	ErrorClass      string
	Failures        int64
	Discarded       int64
	FirstRunID      *string
	LastRunID       *string
	SampleMessage   string
	RolledAt        time.Time
}

// jobQueueSampleRow is one reading of one queue's depth, taken by the
// Scheduler's queue-sample activity at SampledAt (UTC): the counts QueueDepth
// reports, and the oldest ready job's age in milliseconds. A Scheduler writes
// samples only with SchedulerConfig.QueueSampleInterval set, and prunes those
// older than QueueSampleRetention.
type jobQueueSampleRow struct {
	Queue          string
	SampledAt      time.Time
	Ready          int64
	ScheduledAhead int64
	Running        int64
	Paused         int64
	OldestReadyMs  int64
	Held           int64
}

// jobNodeRow is one process lifetime of a registering Node: the id it mints at
// start, the executor identity its runners write into job_runs.executor_id, the
// host, version, and commit it reports, when it started, last heartbeat, and
// stopped, whether it runs a Scheduler, its drain state, and, as JSON, its
// runners and the kinds their registries register.
//
// The Node inserts it, heartbeats it, and stamps stopped_at when Run returns;
// RequestDrain stamps drain_requested_at; and a registering Node that runs a
// Scheduler prunes rows whose heartbeat is older than its NodeRetention. The
// node package writes it through its own model, which a test holds column for
// column to this one. The times are UTC, so SQLite's text comparison of them is
// a time comparison.
type jobNodeRow struct {
	ID               string
	ExecutorID       string
	Host             string
	Version          string
	CommitHash       string
	StartedAt        time.Time
	HeartbeatAt      time.Time
	StoppedAt        *time.Time
	Scheduler        bool
	Draining         bool
	DrainRequestedAt *time.Time
	Runners          jsonText
	Kinds            jsonText
}

// jobQueueRow is the state of one queue an operator has paused or capped: when
// it was paused, and the type, id, and reason of the actor who paused it, while
// it is paused, and its concurrency cap. PauseQueue or SetQueueConcurrency
// creates it; ResumeQueue clears its pause columns and keeps it, so a queue
// once paused stays listed. Every Runner reads the paused set and the caps from
// it once per RunnerConfig.QueueStateRefresh. The times are UTC.
type jobQueueRow struct {
	Queue        string
	PausedAt     *time.Time
	PausedByType string
	PausedByID   string
	PausedReason string
	UpdatedAt    time.Time
	// MaxConcurrency, when set, is the most jobs a Runner serving the queue runs
	// at once (SetQueueConcurrency); NULL is no cap.
	MaxConcurrency *int
}

// jobRunLogRow is one line a worker logged during one attempt, captured with
// RunnerConfig.CaptureLogs: its sequence number within the attempt, the job it
// belongs to, when it was logged (UTC), its slog level, its message, and its
// attributes as a JSON object. The Runner inserts it, by the heartbeat and once
// after the finalize, and never updates it; it is deleted with its job's runs
// (see deleteJobRowsOn), by job_id, which job_run_logs_job serves.
type jobRunLogRow struct {
	RunID    string
	Seq      int64
	JobID    string
	LoggedAt time.Time
	Level    int64
	Message  string
	Attrs    jsonText
}

// limiterBucketRow is the DBLimiter's per-resource rate reservoir. The resource
// string is the primary key — one bucket per protected dependency — and the row
// doubles as the per-resource mutex a shared Acquire locks. The limiter sets
// every column and inserts by the meaningful resource key.
type limiterBucketRow struct {
	Resource   string
	Tokens     int
	RefilledAt time.Time
	UpdatedAt  time.Time
	// The overrides SetLimiterBudget writes: each one set replaces its
	// configured value on every Acquire against the resource; NULL keeps the
	// configured value. Acquire reads them on the row it already locks.
	MaxConcurrentOverride *int
	RateOverride          *int
	BurstOverride         *int
}

// limiterHoldRow is one DBLimiter concurrency grant: a minted token, the resource
// it holds, the count it holds (n), and when its reservation lapses without a
// Release. One row per grant carries the whole batch, so its expiry is a shared
// TTL — the deliberately-coarse over-admission-on-lapse the crashed-holder case
// accepts.
type limiterHoldRow struct {
	Token     string
	Resource  string
	N         int
	ExpiresAt time.Time
}
