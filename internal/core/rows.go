package core

import (
	"time"

	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// jobRow is the runtime's own GORM mapping of the jobs table. The runtime owns
// its row structs so it stays decoupled from any host application's models.
//
// The gorm tags carry the canonical schema: every column the runtime relies on
// is NOT NULL with a matching default, and the table is soft-deletable through
// gorm.DeletedAt so a host can retire a job without losing its audit trail. The
// constraints are flywheel's own — no host/foundation base model is imported.
//
// LeaseToken is the exception to "every column the runtime relies on is NOT
// NULL": it identifies the claim that currently holds the job, so it is null
// for exactly as long as no claim does. It is stamped by the claim, required by
// finalize and lease renewal, and cleared on every transition out of running —
// which is what makes "this attempt still holds the job" answerable, as distinct
// from "this job is running". It carries no index: it is only ever read in a
// predicate already anchored by id, the primary key.
type jobRow struct {
	ID              string         `gorm:"column:id;primaryKey"`
	CreatedAt       time.Time      `gorm:"column:created_at;not null"`
	UpdatedAt       time.Time      `gorm:"column:updated_at;not null"`
	Metadata        datatypes.JSON `gorm:"column:metadata;type:jsonb;not null;default:'{}'"`
	Kind            string         `gorm:"column:kind;not null"`
	Queue           string         `gorm:"column:queue;not null;default:'default'"`
	Args            datatypes.JSON `gorm:"column:args;type:jsonb;not null"`
	Priority        int            `gorm:"column:priority;not null;default:100"`
	State           string         `gorm:"column:state;not null;default:'available'"`
	Attempt         int            `gorm:"column:attempt;not null;default:0"`
	MaxAttempts     int            `gorm:"column:max_attempts;not null;default:25"`
	TimeoutMs       *int           `gorm:"column:timeout_ms"`
	ScheduledAt     time.Time      `gorm:"column:scheduled_at;not null"`
	LeasedUntil     *time.Time     `gorm:"column:leased_until"`
	LeaseToken      *string        `gorm:"column:lease_token"`
	UniqueKey       *string        `gorm:"column:unique_key"`
	UniqueActiveKey *string        `gorm:"column:unique_active_key"`
	ParentJobID     *string        `gorm:"column:parent_job_id"`
	ExecutorClass   string         `gorm:"column:executor_class;not null;default:''"`
	FinalizedAt     *time.Time     `gorm:"column:finalized_at"`
	// BarrierKind and BarrierSpec carry a fan-in barrier a job declared over its
	// own children. They are set on the spawning job's row when its Finalize
	// processes Result.Barrier, and read by each child's Finalize to decide whether
	// that child completed the generation. BarrierKind IS NULL is the fast gate that
	// skips the completion count for the overwhelmingly common non-barrier finalize;
	// BarrierSpec is the fully-resolved continuation (args, queue, executor_class,
	// priority), so the child that fires the barrier needs no further defaulting.
	// Both are cleared back to NULL once the barrier fires.
	BarrierKind *string        `gorm:"column:barrier_kind"`
	BarrierSpec datatypes.JSON `gorm:"column:barrier_spec;type:jsonb"`
	Tags        datatypes.JSON `gorm:"column:tags;type:jsonb;not null;default:'[]'"`
	DeletedAt   gorm.DeletedAt `gorm:"column:deleted_at"`
}

// TableName binds jobRow to the jobs table.
func (jobRow) TableName() string { return "jobs" }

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
// text, and only a single zone makes a text range comparison a time comparison.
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
	ID               string         `gorm:"column:id;primaryKey"`
	JobID            string         `gorm:"column:job_id;not null"`
	Attempt          int            `gorm:"column:attempt;not null"`
	Kind             string         `gorm:"column:kind;not null;default:''"`
	Queue            string         `gorm:"column:queue;not null;default:''"`
	ExecutorClass    string         `gorm:"column:executor_class;not null;default:''"`
	ExecutorID       string         `gorm:"column:executor_id;not null"`
	StartedAt        time.Time      `gorm:"column:started_at;not null"`
	FinishedAt       *time.Time     `gorm:"column:finished_at"`
	Outcome          string         `gorm:"column:outcome;not null"`
	ErrorClass       *string        `gorm:"column:error_class"`
	ErrorMessage     *string        `gorm:"column:error_message"`
	ErrorPayload     datatypes.JSON `gorm:"column:error_payload;type:jsonb"`
	Output           datatypes.JSON `gorm:"column:output;type:jsonb"`
	DurationMs       *int           `gorm:"column:duration_ms"`
	QueueWaitMs      *int           `gorm:"column:queue_wait_ms"`
	CostMicros       *int64         `gorm:"column:cost_micros"`
	EnqueuedChildren int            `gorm:"column:enqueued_children;not null;default:0"`
	// ErrorFingerprint groups a failed attempt with the others that failed the
	// same way: 16 hex characters over the kind, the error class, and the stored
	// message with its ids and numbers masked (see ErrorFingerprint), or over the
	// value the worker's error supplies through ErrorFingerprinter. Only an
	// attempt whose outcome is error or timeout carries one. Nullable, so a row
	// an older binary writes is valid; a read computes it for such a row.
	ErrorFingerprint *string `gorm:"column:error_fingerprint"`
	// JobState is the job state this attempt's finalize applied: retryable versus
	// discarded is what splits a retried failure from a final one, so job-level
	// outcomes are countable from runs alone. It is NULL while the attempt runs,
	// NULL when the finalize was superseded (it applied nothing), and, when the
	// lease sweep reclaimed the job from a crashed attempt, the state the sweep
	// applied: available, or discarded when that attempt was the job's last or its
	// DriverOpts.MaxCrashes-th crash.
	JobState *string `gorm:"column:job_state"`
	// Superseded records that the attempt's finalize found its claim gone — the
	// job was cancelled or reclaimed underneath it — so the outcome on this row
	// was never applied to the job. It is the durable form of SupersedeEvent: a
	// double-execution signal a host can count after the fact.
	Superseded bool `gorm:"column:superseded;not null;default:false"`
	// Progress is the last RunProgress the attempt's heartbeat wrote, as JSON,
	// and ProgressAt the renewal it rode on, in UTC. Both are NULL for an
	// attempt that never reported, or finished within one heartbeat. The write
	// is an UPDATE by id of these two columns alone, and neither is indexed, so
	// it stays HOT-eligible like the finalize's.
	Progress   datatypes.JSON `gorm:"column:progress;type:jsonb"`
	ProgressAt *time.Time     `gorm:"column:progress_at"`
	CreatedAt  time.Time      `gorm:"column:created_at;not null"`
}

// TableName binds jobRunRow to the job_runs table.
func (jobRunRow) TableName() string { return "job_runs" }

// jobPeriodicRow is the runtime's own mapping of the job_periodics table. It has
// an explicit IsActive toggle and a PausedAt hold in place of soft-delete, so it
// carries no DeletedAt column — a deactivated or paused row stays inspectable.
type jobPeriodicRow struct {
	ID              string         `gorm:"column:id;primaryKey"`
	Slug            string         `gorm:"column:slug;not null"`
	Kind            string         `gorm:"column:kind;not null"`
	ArgsTemplate    datatypes.JSON `gorm:"column:args_template;type:jsonb;not null;default:'{}'"`
	Queue           string         `gorm:"column:queue;not null;default:'periodic'"`
	CronExpr        *string        `gorm:"column:cron_expr"`
	IntervalSeconds *int           `gorm:"column:interval_seconds"`
	NextRunAt       time.Time      `gorm:"column:next_run_at;not null"`
	LastEnqueuedAt  *time.Time     `gorm:"column:last_enqueued_at"`
	// IsActive is a pointer, not a bool, so a definition can be inserted inactive:
	// a nil IsActive is written as the column's default, true, and only a pointer
	// to false writes false. The runtime's insert (insertPeriodicRow) writes it so,
	// and so does a GORM create of the row, which substitutes a tag's parsed
	// default for a zero value: a bool with default:true could never be written
	// false through it. The column — NOT NULL DEFAULT true — is unchanged.
	IsActive *bool `gorm:"column:is_active;not null;default:true"`
	// Source is the path that last wrote the definition: a PeriodicSource, or
	// empty on a row an older binary wrote.
	Source string `gorm:"column:source;not null;default:''"`
	// PausedAt is when an operator paused the definition with PausePeriodic, and
	// nil while it is not paused. A definition fires only when it is active and
	// not paused. PausePeriodic and ResumePeriodic alone write it and the three
	// columns after it: UpsertPeriodic, the Scheduler's start-up apply, and its
	// reconcile never do, so a pause holds through every restart that re-declares
	// the definition. Nullable, so a row an older binary inserts is valid and not
	// paused.
	PausedAt *time.Time `gorm:"column:paused_at"`
	// PausedByType, PausedByID, and PausedReason are the type, id, and reason of
	// the actor who paused the definition, while it is paused; empty otherwise.
	PausedByType string `gorm:"column:paused_by_type;not null;default:''"`
	PausedByID   string `gorm:"column:paused_by_id;not null;default:''"`
	PausedReason string `gorm:"column:paused_reason;not null;default:''"`
	// RecentJobs is the definition's latest fires, newest first, at most
	// PeriodicHistorySize: a JSON array of periodicFireEntry, rewritten under a
	// row lock in the transaction that records a fire.
	RecentJobs datatypes.JSON `gorm:"column:recent_jobs;type:jsonb;not null;default:'[]'"`
	CreatedAt  time.Time      `gorm:"column:created_at;not null"`
	UpdatedAt  time.Time      `gorm:"column:updated_at;not null"`
}

// TableName binds jobPeriodicRow to the job_periodics table.
func (jobPeriodicRow) TableName() string { return "job_periodics" }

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
	FinishedAt time.Time `gorm:"column:finished_at;primaryKey;autoIncrement:false"`
	RunID      string    `gorm:"column:run_id;primaryKey"`
}

// TableName binds jobRunFinishRow to the job_run_finishes table.
func (jobRunFinishRow) TableName() string { return "job_run_finishes" }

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
// No field but Enqueued carries a default: tag. GORM omits a zero-valued field
// that has one from the INSERT, and a counter that is legitimately zero must be
// written as zero, not left to whatever the column default happens to be.
// Enqueued's comment says why it is the exception.
//
// An hour with no runs has no rows. Which hours the table speaks for — so that a
// missing hour means "nothing ran" rather than "not rolled up yet" — is recorded
// apart from the rows, in job_stats_progress (see jobStatsProgressRow).
type jobStatsHourlyRow struct {
	BucketStartUnix int64  `gorm:"column:bucket_start_unix;primaryKey;autoIncrement:false"`
	Kind            string `gorm:"column:kind;primaryKey"`
	Queue           string `gorm:"column:queue;primaryKey"`

	// Attempt outcome counters. Superseded attempts are counted only in
	// Superseded and excluded from every other counter and from the durations:
	// their outcome was never applied to the job.
	Attempts   int64 `gorm:"column:attempts;not null"`
	Success    int64 `gorm:"column:success;not null"`
	Error      int64 `gorm:"column:error;not null"`
	Timeout    int64 `gorm:"column:timeout;not null"`
	Snooze     int64 `gorm:"column:snooze;not null"`
	Cancelled  int64 `gorm:"column:cancelled;not null"`
	Crashed    int64 `gorm:"column:crashed;not null"`
	Superseded int64 `gorm:"column:superseded;not null"`
	// Discarded counts the attempts that discarded their job — the job-level
	// failures, as distinct from the retried errors.
	Discarded int64 `gorm:"column:discarded;not null"`
	// Enqueued counts the jobs inserted in the hour, by the insert time their
	// UUIDv7 ids carry: arrivals, to set against the attempts that finished. An
	// hour that only received inserts has rows too. It is the one field with a
	// default: tag, because a release added it to populated tables, which a NOT
	// NULL column without a default refuses, and a zero GORM leaves to the
	// default reads the same as one it writes.
	Enqueued int64 `gorm:"column:enqueued;not null;default:0"`

	// The success-duration distribution, over successful attempts only, so a burst
	// of fast failures cannot read as a speed-up.
	DurCount     int64          `gorm:"column:dur_count;not null"`
	DurSumMs     int64          `gorm:"column:dur_sum_ms;not null"`
	DurMaxMs     int64          `gorm:"column:dur_max_ms;not null"`
	DurP50Ms     int64          `gorm:"column:dur_p50_ms;not null"`
	DurP95Ms     int64          `gorm:"column:dur_p95_ms;not null"`
	DurP99Ms     int64          `gorm:"column:dur_p99_ms;not null"`
	DurHist      datatypes.JSON `gorm:"column:dur_hist;type:jsonb;not null"`
	SlowestRunID *string        `gorm:"column:slowest_run_id"`

	// The queue-wait distribution, over every non-superseded attempt that recorded
	// one.
	WaitCount int64          `gorm:"column:wait_count;not null"`
	WaitSumMs int64          `gorm:"column:wait_sum_ms;not null"`
	WaitMaxMs int64          `gorm:"column:wait_max_ms;not null"`
	WaitP95Ms int64          `gorm:"column:wait_p95_ms;not null"`
	WaitHist  datatypes.JSON `gorm:"column:wait_hist;type:jsonb;not null"`

	CostMicrosSum int64 `gorm:"column:cost_micros_sum;not null"`
	// HistVersion names the bucket bounds DurHist and WaitHist were counted
	// against (see histBounds), so a future change of bounds cannot be merged with
	// counts taken under the old ones.
	HistVersion int       `gorm:"column:hist_version;not null"`
	RolledAt    time.Time `gorm:"column:rolled_at;not null"`
}

// TableName binds jobStatsHourlyRow to the job_stats_hourly table.
func (jobStatsHourlyRow) TableName() string { return "job_stats_hourly" }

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
	ID              int       `gorm:"column:id;primaryKey;autoIncrement:false"`
	CoveredFromUnix int64     `gorm:"column:covered_from_unix;not null"`
	CoveredToUnix   int64     `gorm:"column:covered_to_unix;not null"`
	RetainFromUnix  int64     `gorm:"column:retain_from_unix;not null"`
	Version         int64     `gorm:"column:version;not null"`
	UpdatedAt       time.Time `gorm:"column:updated_at;not null"`
}

// TableName binds jobStatsProgressRow to the job_stats_progress table.
func (jobStatsProgressRow) TableName() string { return "job_stats_progress" }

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
	ID         string         `gorm:"column:id;primaryKey"`
	CreatedAt  time.Time      `gorm:"column:created_at;not null"`
	TargetType string         `gorm:"column:target_type;not null"`
	TargetID   string         `gorm:"column:target_id;not null"`
	Action     string         `gorm:"column:action;not null"`
	ActorType  string         `gorm:"column:actor_type;not null"`
	ActorID    string         `gorm:"column:actor_id;not null;default:''"`
	Reason     string         `gorm:"column:reason;not null;default:''"`
	Source     string         `gorm:"column:source;not null;default:''"`
	RequestID  string         `gorm:"column:request_id;not null;default:''"`
	Details    datatypes.JSON `gorm:"column:details;type:jsonb;not null;default:'{}'"`
}

// TableName binds jobAuditRow to the job_audit table.
func (jobAuditRow) TableName() string { return "job_audit" }

// jobKindRow is one kind of the published catalog: the KindInfo a node's
// registry reported for it, who published it last and when, and when it was
// first published. PublishKinds upserts it and never deletes it, so a kind no
// release registers any more stays listed with an old published_at. TimeoutMs
// is NULL when the kind declares no timeout. The times are UTC.
type jobKindRow struct {
	Kind             string         `gorm:"column:kind;primaryKey"`
	Description      string         `gorm:"column:description;not null;default:''"`
	ArgsSchema       datatypes.JSON `gorm:"column:args_schema;type:jsonb"`
	ExampleArgs      datatypes.JSON `gorm:"column:example_args;type:jsonb"`
	Queue            string         `gorm:"column:queue;not null;default:''"`
	Priority         int            `gorm:"column:priority;not null;default:0"`
	MaxAttempts      int            `gorm:"column:max_attempts;not null;default:0"`
	TimeoutMs        *int           `gorm:"column:timeout_ms"`
	ExecutorClass    string         `gorm:"column:executor_class;not null;default:''"`
	ValidatesArgs    bool           `gorm:"column:validates_args;not null;default:false"`
	CustomBackoff    bool           `gorm:"column:custom_backoff;not null;default:false"`
	ClassifiesErrors bool           `gorm:"column:classifies_errors;not null;default:false"`
	PublishedBy      string         `gorm:"column:published_by;not null;default:''"`
	FirstPublishedAt time.Time      `gorm:"column:first_published_at;not null"`
	PublishedAt      time.Time      `gorm:"column:published_at;not null"`
}

// TableName binds jobKindRow to the job_kinds table.
func (jobKindRow) TableName() string { return "job_kinds" }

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
	BucketStartUnix int64     `gorm:"column:bucket_start_unix;primaryKey;autoIncrement:false"`
	Kind            string    `gorm:"column:kind;primaryKey"`
	Fingerprint     string    `gorm:"column:fingerprint;primaryKey"`
	ErrorClass      string    `gorm:"column:error_class;not null"`
	Failures        int64     `gorm:"column:failures;not null"`
	Discarded       int64     `gorm:"column:discarded;not null"`
	FirstRunID      *string   `gorm:"column:first_run_id"`
	LastRunID       *string   `gorm:"column:last_run_id"`
	SampleMessage   string    `gorm:"column:sample_message;not null"`
	RolledAt        time.Time `gorm:"column:rolled_at;not null"`
}

// TableName binds jobErrorGroupHourlyRow to the job_error_groups_hourly table.
func (jobErrorGroupHourlyRow) TableName() string { return "job_error_groups_hourly" }

// jobQueueSampleRow is one reading of one queue's depth, taken by the
// Scheduler's queue-sample activity at SampledAt (UTC): the counts QueueDepth
// reports, and the oldest ready job's age in milliseconds. A Scheduler writes
// samples only with SchedulerConfig.QueueSampleInterval set, and prunes those
// older than QueueSampleRetention.
type jobQueueSampleRow struct {
	Queue          string    `gorm:"column:queue;primaryKey"`
	SampledAt      time.Time `gorm:"column:sampled_at;primaryKey"`
	Ready          int64     `gorm:"column:ready;not null"`
	ScheduledAhead int64     `gorm:"column:scheduled_ahead;not null"`
	Running        int64     `gorm:"column:running;not null"`
	Paused         int64     `gorm:"column:paused;not null"`
	OldestReadyMs  int64     `gorm:"column:oldest_ready_ms;not null"`
}

// TableName binds jobQueueSampleRow to the job_queue_samples table.
func (jobQueueSampleRow) TableName() string { return "job_queue_samples" }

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
	ID               string         `gorm:"column:id;primaryKey"`
	ExecutorID       string         `gorm:"column:executor_id;not null"`
	Host             string         `gorm:"column:host;not null;default:''"`
	Version          string         `gorm:"column:version;not null;default:''"`
	CommitHash       string         `gorm:"column:commit_hash;not null;default:''"`
	StartedAt        time.Time      `gorm:"column:started_at;not null"`
	HeartbeatAt      time.Time      `gorm:"column:heartbeat_at;not null"`
	StoppedAt        *time.Time     `gorm:"column:stopped_at"`
	Scheduler        bool           `gorm:"column:scheduler;not null;default:false"`
	Draining         bool           `gorm:"column:draining;not null;default:false"`
	DrainRequestedAt *time.Time     `gorm:"column:drain_requested_at"`
	Runners          datatypes.JSON `gorm:"column:runners;type:jsonb;not null;default:'[]'"`
	Kinds            datatypes.JSON `gorm:"column:kinds;type:jsonb;not null;default:'[]'"`
}

// TableName binds jobNodeRow to the job_nodes table.
func (jobNodeRow) TableName() string { return "job_nodes" }

// jobQueueRow is the state of one queue an operator has paused or capped: when
// it was paused, and the type, id, and reason of the actor who paused it, while
// it is paused, and its concurrency cap. PauseQueue or SetQueueConcurrency
// creates it; ResumeQueue clears its pause columns and keeps it, so a queue
// once paused stays listed. Every Runner reads the paused set and the caps from
// it once per RunnerConfig.QueueStateRefresh. The times are UTC.
type jobQueueRow struct {
	Queue        string     `gorm:"column:queue;primaryKey"`
	PausedAt     *time.Time `gorm:"column:paused_at"`
	PausedByType string     `gorm:"column:paused_by_type;not null;default:''"`
	PausedByID   string     `gorm:"column:paused_by_id;not null;default:''"`
	PausedReason string     `gorm:"column:paused_reason;not null;default:''"`
	UpdatedAt    time.Time  `gorm:"column:updated_at;not null"`
	// MaxConcurrency, when set, is the most jobs a Runner serving the queue runs
	// at once (SetQueueConcurrency); NULL is no cap.
	MaxConcurrency *int `gorm:"column:max_concurrency"`
}

// TableName binds jobQueueRow to the job_queues table.
func (jobQueueRow) TableName() string { return "job_queues" }

// jobRunLogRow is one line a worker logged during one attempt, captured with
// RunnerConfig.CaptureLogs: its sequence number within the attempt, the job it
// belongs to, when it was logged (UTC), its slog level, its message, and its
// attributes as a JSON object. The Runner inserts it, by the heartbeat and once
// after the finalize, and never updates it; it is deleted with its job's runs
// (see deleteJobRowsOn), by job_id, which job_run_logs_job serves.
type jobRunLogRow struct {
	RunID    string         `gorm:"column:run_id;primaryKey"`
	Seq      int64          `gorm:"column:seq;primaryKey;autoIncrement:false"`
	JobID    string         `gorm:"column:job_id;not null"`
	LoggedAt time.Time      `gorm:"column:logged_at;not null"`
	Level    int64          `gorm:"column:level;not null"`
	Message  string         `gorm:"column:message;not null"`
	Attrs    datatypes.JSON `gorm:"column:attrs;type:jsonb;not null;default:'{}'"`
}

// TableName binds jobRunLogRow to the job_run_logs table.
func (jobRunLogRow) TableName() string { return "job_run_logs" }

// limiterBucketRow is the DBLimiter's per-resource rate reservoir. The resource
// string is the primary key — one bucket per protected dependency — and the row
// doubles as the per-resource mutex a shared Acquire locks. It carries no
// BeforeCreate: the limiter sets every column and inserts by the meaningful
// resource key, never Save.
type limiterBucketRow struct {
	Resource   string    `gorm:"column:resource;primaryKey"`
	Tokens     int       `gorm:"column:tokens;not null"`
	RefilledAt time.Time `gorm:"column:refilled_at;not null"`
	UpdatedAt  time.Time `gorm:"column:updated_at;not null"`
	// The overrides SetLimiterBudget writes: each one set replaces its
	// configured value on every Acquire against the resource; NULL keeps the
	// configured value. Acquire reads them on the row it already locks.
	MaxConcurrentOverride *int `gorm:"column:max_concurrent_override"`
	RateOverride          *int `gorm:"column:rate_override"`
	BurstOverride         *int `gorm:"column:burst_override"`
}

// TableName binds limiterBucketRow to the limiter_buckets table.
func (limiterBucketRow) TableName() string { return "limiter_buckets" }

// limiterHoldRow is one DBLimiter concurrency grant: a minted token, the resource
// it holds, the count it holds (n), and when its reservation lapses without a
// Release. One row per grant carries the whole batch, so its expiry is a shared
// TTL — the deliberately-coarse over-admission-on-lapse the crashed-holder case
// accepts. Like the bucket row it has no BeforeCreate.
type limiterHoldRow struct {
	Token     string    `gorm:"column:token;primaryKey"`
	Resource  string    `gorm:"column:resource;not null"`
	N         int       `gorm:"column:n;not null"`
	ExpiresAt time.Time `gorm:"column:expires_at;not null"`
}

// TableName binds limiterHoldRow to the limiter_holds table.
func (limiterHoldRow) TableName() string { return "limiter_holds" }
