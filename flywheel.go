// Package flywheel provides durable background jobs for Go, in the database you
// already run. That database is PostgreSQL or SQLite, and a job can be enqueued
// in the same transaction as your own data.
//
// # The database
//
// Every call that reaches the database takes an Executor: a small interface
// over a connection pool or a transaction, which docs/DATABASE.md describes.
// Wrap the handle you already have:
//
//   - pgx: pgxexec.Wrap(pool), or pgxexec.Wrap(tx) inside a pgx transaction.
//   - database/sql: WrapSQL(db), or, inside a transaction, WrapSQL(tx) with
//     WithDialect(DialectOfDB(db)) on SQLite, since a *sql.Tx cannot report its
//     driver.
//   - A library built on database/sql: the *sql.DB or *sql.Tx it holds, wrapped
//     as above. The statements go straight to that handle, so the library's own
//     logging and hooks do not see them.
//
// Handed your transaction, a call joins it: a job inserted on it exists if and
// only if your transaction commits, and a control that needs a transaction of
// its own opens a savepoint in yours. A Runner, a Scheduler and a Node begin
// transactions of their own on every claim and sweep, so they take a pool, and
// refuse a transaction when they are built.
//
// # What runs next
//
// A job can name the jobs to enqueue when it ends, in the transaction that ends it: one
// that undoes it when it fails for good, or one that goes on when it succeeds
// (InsertOpts.OnEnd, and the OnEnd of its worker's Defaults). A worker that returns
// children can name what follows them all (Result.OnChildrenEnd), and InsertBatch does
// the same from anywhere. Continuation has the rules, and docs/guides/what-runs-next.md
// an example of each.
//
// # Limits
//
// A job can name a limit and a key, such as its customer's id (InsertOpts.Limit, or the
// Defaults of its worker). The rule of that name says how many jobs of one key run at
// once, and how fast they start, over every process and queue on the database. A program
// declares its rules at every start (DeclareLimits), and an operator changes one while the
// fleet runs (SetLimit, SetKeyLimit). docs/guides/limits-and-admission.md has a complete
// program.
//
// # The facade
//
// This package is a thin, API-stable facade over the implementation in
// internal/core and internal/node. Every exported symbol below is a type alias, a
// re-exported sentinel, or a forwarding function.
//
// # Testing
//
// The flywheeltest package helps a program test its jobs in ordinary Go tests:
// it checks what was enqueued, runs one job the way a Runner does, and moves time
// to a retry or a schedule. docs/guides/testing.md has complete tests to start
// from.
package flywheel

import (
	"context"
	"database/sql"
	"io/fs"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
	node "github.com/mrz1836/go-flywheel/internal/node"
	"github.com/mrz1836/go-foundation/testutil/httpfake"
)

// Generic type aliases. Go 1.24+ generic aliases make a consumer's Job[A] and
// Worker[A] the same types as core's, so a Worker implementation satisfies the
// interface without change.

// Job is the typed job a Worker receives: its decoded Args plus row metadata.
type Job[A Args] = core.Job[A]

// Worker processes jobs whose args decode to A.
type Worker[A Args] = core.Worker[A]

// ArgsValidator is the optional worker interface that checks a kind's decoded
// args before Registry.Validate and Registry.Enqueue accept them.
type ArgsValidator[A Args] = core.ArgsValidator[A]

// Beginner is the optional Executor capability of a connection pool: it opens a
// transaction. WrapSQL over a *sql.DB or a *sql.Conn has it, and so does
// pgxexec.Wrap over a pool or a connection. An executor on a transaction must not,
// so that a write handed the caller's transaction never commits on its own.
//
// On SQLite, an adapter's Begin must take the write lock as it begins, with BEGIN
// IMMEDIATE: docs/DATABASE.md, "Writers on SQLite", says why. Nothing checks it at
// run time. flywheeltest/executortest does, on a pool that can open a second
// connection.
type Beginner = core.Beginner

// SchemaIncompatibleError is returned by Migrate, and by SchemaDiff, when the
// runtime's tables differ from what it declares in a way Migrate does not change
// in place. It names every difference and unwraps to ErrSchemaIncompatible.
type SchemaIncompatibleError = core.SchemaIncompatibleError

// RecentRunFinishesPage is one page RecentRunFinishes returned.
type RecentRunFinishesPage = core.RecentRunFinishesPage

// RecentRunFinishesParams selects a page of RecentRunFinishes.
type RecentRunFinishesParams = core.RecentRunFinishesParams

type (
	ActiveCount           = core.ActiveCount
	Actor                 = core.Actor
	ActorType             = core.ActorType
	AfterCommitter        = core.AfterCommitter
	AlreadyEnqueuedError  = core.AlreadyEnqueuedError
	ConnPinner            = core.ConnPinner
	Continuation          = core.Continuation
	ContinuationView      = core.ContinuationView
	PinnedConn            = core.PinnedConn
	Notification          = core.Notification
	NotificationWaiter    = core.NotificationWaiter
	Dialect               = core.Dialect
	DialectProvider       = core.DialectProvider
	Executor              = core.Executor
	TxExecutor            = core.TxExecutor
	Row                   = core.Row
	Rows                  = core.Rows
	SQLConn               = core.SQLConn
	SQLOption             = core.SQLOption
	Anomaly               = core.Anomaly
	AnomalyParams         = core.AnomalyParams
	AnomalySignal         = core.AnomalySignal
	AnomalyThresholds     = core.AnomalyThresholds
	Args                  = core.Args
	ArgsExampler          = core.ArgsExampler
	ArgsSchemer           = core.ArgsSchemer
	AuditAction           = core.AuditAction
	AuditEntry            = core.AuditEntry
	AuditHook             = core.AuditHook
	AuditOrder            = core.AuditOrder
	AuditPage             = core.AuditPage
	AuditTarget           = core.AuditTarget
	Attempt               = core.Attempt
	AttemptFunc           = core.AttemptFunc
	Baseline              = core.Baseline
	BatchItem             = core.BatchItem
	BatchOpts             = core.BatchOpts
	BatchProgress         = core.BatchProgress
	BatchResult           = core.BatchResult
	BatchSpec             = core.BatchSpec
	BulkAction            = core.BulkAction
	BulkResult            = core.BulkResult
	BulkSkipReason        = core.BulkSkipReason
	BulkSpec              = core.BulkSpec
	CatchUpPolicy         = core.CatchUpPolicy
	ChildOutput           = core.ChildOutput
	ChildOutputsOpts      = core.ChildOutputsOpts
	ClaimEvent            = core.ClaimEvent
	Classifier            = core.Classifier
	Client                = core.Client
	CancelError           = core.CancelError
	ClientOpts            = core.ClientOpts
	CountOpts             = core.CountOpts
	Defaults              = core.Defaults
	Describer             = core.Describer
	DrainTimeoutError     = core.DrainTimeoutError
	Driver                = core.Driver
	DriverOpts            = core.DriverOpts
	DurationSummary       = core.DurationSummary
	ElectionMode          = core.ElectionMode
	EndCondition          = core.EndCondition
	EndReason             = core.EndReason
	EndedJob              = core.EndedJob
	ErrorClass            = core.ErrorClass
	ErrorFingerprinter    = core.ErrorFingerprinter
	ErrorGroup            = core.ErrorGroup
	ErrorGroupsParams     = core.ErrorGroupsParams
	ErrorGroupsResult     = core.ErrorGroupsResult
	ExecutorClass         = core.ExecutorClass
	ExpireEvent           = core.ExpireEvent
	ExpireOpts            = core.ExpireOpts
	ExpiredJob            = core.ExpiredJob
	ExpiryObserver        = core.ExpiryObserver
	FailureView           = core.FailureView
	FakeHTTPDoer          = httpfake.FakeHTTPDoer
	FinalizeOutcome       = core.FinalizeOutcome
	FinishEvent           = core.FinishEvent
	FinishedCursor        = core.FinishedCursor
	FollowUp              = core.FollowUp
	GetJobOpts            = core.GetJobOpts
	Grant                 = core.Grant
	HTTPDoer              = core.HTTPDoer
	HealthConfig          = node.HealthConfig
	HeldCount             = core.HeldCount
	HoldReason            = core.HoldReason
	Index                 = core.Index
	IndexDrift            = core.IndexDrift
	IndexDriftError       = core.IndexDriftError
	IndexKind             = core.IndexKind
	IndexOpts             = core.IndexOpts
	InsertHook            = core.InsertHook
	InsertInfo            = core.InsertInfo
	InsertOpts            = core.InsertOpts
	InsertSource          = core.InsertSource
	InspectIndexOpts      = core.InspectIndexOpts
	InspectSchemaOpts     = core.InspectSchemaOpts
	JobCount              = core.JobCount
	JobDetail             = core.JobDetail
	JobEvent              = core.JobEvent
	JobHold               = core.JobHold
	JobListItem           = core.JobListItem
	JobPage               = core.JobPage
	JobQuery              = core.JobQuery
	JobRunView            = core.JobRunView
	JobSort               = core.JobSort
	JobState              = core.JobState
	JobTreeNode           = core.JobTreeNode
	JobTreeParams         = core.JobTreeParams
	JobTreeResult         = core.JobTreeResult
	JobView               = core.JobView
	JobsOverview          = core.JobsOverview
	KindInfo              = core.KindInfo
	KindRecord            = core.KindRecord
	KindStats             = core.KindStats
	LeaseRenewal          = core.LeaseRenewal
	LeaderView            = core.LeaderView
	LimitInfo             = core.LimitInfo
	LimitKey              = core.LimitKey
	LimitKeyInfo          = core.LimitKeyInfo
	LimitKeysPage         = core.LimitKeysPage
	LimitKeysParams       = core.LimitKeysParams
	LimitRule             = core.LimitRule
	LimitSource           = core.LimitSource
	Limiter               = core.Limiter
	ListAuditParams       = core.ListAuditParams
	ListChildrenParams    = core.ListChildrenParams
	ListFinishedParams    = core.ListFinishedParams
	ListJobsParams        = core.ListJobsParams
	ListNodesParams       = core.ListNodesParams
	ListRunFinishesParams = core.ListRunFinishesParams
	ListRunLogsParams     = core.ListRunLogsParams
	ListRunningParams     = core.ListRunningParams
	ListRunsParams        = core.ListRunsParams
	Middleware            = core.Middleware
	MigrateOpts           = core.MigrateOpts
	Node                  = node.Node
	NodeConfig            = node.NodeConfig
	NodeInfo              = core.NodeInfo
	NodeRunner            = core.NodeRunner
	NodeStart             = core.NodeStart
	NodeStartsPage        = core.NodeStartsPage
	NodeStartsParams      = core.NodeStartsParams
	Observer              = core.Observer
	OutcomeCounts         = core.OutcomeCounts
	OverlapPolicy         = core.OverlapPolicy
	OverviewParams        = core.OverviewParams
	PeriodicFire          = core.PeriodicFire
	PeriodicSource        = core.PeriodicSource
	PeriodicSpec          = core.PeriodicSpec
	PeriodicView          = core.PeriodicView
	PermanentError        = core.PermanentError
	PublishKindsOpts      = core.PublishKindsOpts
	QueueDepth            = core.QueueDepth
	QueueDepthPoint       = core.QueueDepthPoint
	QueueHealth           = core.QueueHealth
	QueueHealthOpts       = core.QueueHealthOpts
	QueueHistoryParams    = core.QueueHistoryParams
	QueueInfo             = core.QueueInfo
	RawJob                = core.RawJob
	RebuildOpts           = core.RebuildOpts
	RebuildResult         = core.RebuildResult
	RecentFailuresParams  = core.RecentFailuresParams
	Registry              = core.Registry
	ReplacePeriodicsOpts  = core.ReplacePeriodicsOpts
	ReplayOpts            = core.ReplayOpts
	Result                = core.Result
	RetentionOpts         = core.RetentionOpts
	RetentionRule         = core.RetentionRule
	RetentionStatusRow    = core.RetentionStatusRow
	RetryEvent            = core.RetryEvent
	RetryOpts             = core.RetryOpts
	Retryable             = core.Retryable
	RollupResult          = core.RollupResult
	RunFinish             = core.RunFinish
	RunFinishPage         = core.RunFinishPage
	RunLogCapture         = core.RunLogCapture
	RunLogLine            = core.RunLogLine
	RunOutcome            = core.RunOutcome
	RunProgress           = core.RunProgress
	RunSummary            = core.RunSummary
	RunSeed               = core.RunSeed
	Runner                = core.Runner
	RunnerConfig          = core.RunnerConfig
	RunnerHandle          = node.RunnerHandle
	RunningJob            = core.RunningJob
	SQLiteOpts            = core.SQLiteOpts
	Scheduler             = core.Scheduler
	SchedulerConfig       = core.SchedulerConfig
	SchemaDrift           = core.SchemaDrift
	SchemaDriftKind       = core.SchemaDriftKind
	ScopeOpts             = core.ScopeOpts
	ScopeResult           = core.ScopeResult
	SeriesInterval        = core.SeriesInterval
	SeriesParams          = core.SeriesParams
	SlowRunsParams        = core.SlowRunsParams
	SnoozeError           = core.SnoozeError
	StatsCoverage         = core.StatsCoverage
	StatsGroupBy          = core.StatsGroupBy
	StatsParams           = core.StatsParams
	StatsPoint            = core.StatsPoint
	StatsResult           = core.StatsResult
	StorageParameter      = core.StorageParameter
	StorageParameterDrift = core.StorageParameterDrift
	SupersedeEvent        = core.SupersedeEvent
	SweepEvent            = core.SweepEvent
	SweepOpts             = core.SweepOpts
	SweptJob              = core.SweptJob
	Timeouter             = core.Timeouter
	TokenBucket           = core.TokenBucket
	TokenBucketConfig     = core.TokenBucketConfig
	TruncatedOutput       = core.TruncatedOutput
	ValidationError       = core.ValidationError
	WaitOpts              = core.WaitOpts
	Wakeups               = core.Wakeups
	WakeupsOpts           = core.WakeupsOpts
)

const (
	DialectPostgres          = core.DialectPostgres
	DialectSQLite            = core.DialectSQLite
	ActorAgent               = core.ActorAgent
	ActorSystem              = core.ActorSystem
	ActorUser                = core.ActorUser
	AnyClass                 = core.AnyClass
	AuditActivated           = core.AuditActivated
	AuditCancelled           = core.AuditCancelled
	AuditDeactivated         = core.AuditDeactivated
	AuditDeleted             = core.AuditDeleted
	AuditDrainRequested      = core.AuditDrainRequested
	AuditFiresSkipped        = core.AuditFiresSkipped
	AuditLimitsSet           = core.AuditLimitsSet
	AuditNewest              = core.AuditNewest
	AuditOldest              = core.AuditOldest
	AuditPaused              = core.AuditPaused
	AuditPurged              = core.AuditPurged
	AuditReplayed            = core.AuditReplayed
	AuditReprioritized       = core.AuditReprioritized
	AuditRescheduled         = core.AuditRescheduled
	AuditRestored            = core.AuditRestored
	AuditResumed             = core.AuditResumed
	AuditRetried             = core.AuditRetried
	AuditTargetJob           = core.AuditTargetJob
	AuditTargetLimiter       = core.AuditTargetLimiter
	AuditTargetNode          = core.AuditTargetNode
	AuditTargetPeriodic      = core.AuditTargetPeriodic
	AuditTargetQueue         = core.AuditTargetQueue
	AuditTriggered           = core.AuditTriggered
	BatchKind                = core.BatchKind
	BulkCancel               = core.BulkCancel
	BulkDelete               = core.BulkDelete
	BulkPause                = core.BulkPause
	BulkReschedule           = core.BulkReschedule
	BulkResume               = core.BulkResume
	BulkRetry                = core.BulkRetry
	BulkSkipActiveKey        = core.BulkSkipActiveKey
	BulkSkipContinuation     = core.BulkSkipContinuation
	BulkSkipNotTerminal      = core.BulkSkipNotTerminal
	BulkSkipRunning          = core.BulkSkipRunning
	BulkSkipState            = core.BulkSkipState
	BulkSkipStillNeeded      = core.BulkSkipStillNeeded
	BulkSkipTerminal         = core.BulkSkipTerminal
	CatchUpLatest            = core.CatchUpLatest
	CatchUpMissed            = core.CatchUpMissed
	CatchUpNone              = core.CatchUpNone
	DefaultBulkMaxJobs       = core.DefaultBulkMaxJobs
	DefaultCountCap          = core.DefaultCountCap
	DefaultFeedSettle        = core.DefaultFeedSettle
	DefaultRunLogBytes       = core.DefaultRunLogBytes
	DefaultRunLogLines       = core.DefaultRunLogLines
	DefaultTreeDepth         = core.DefaultTreeDepth
	DefaultTreeNodes         = core.DefaultTreeNodes
	ElectionOff              = core.ElectionOff
	ElectionOn               = core.ElectionOn
	ElectionSole             = core.ElectionSole
	EndAny                   = core.EndAny
	EndFailure               = core.EndFailure
	EndSuccess               = core.EndSuccess
	ErrorFingerprintVersion  = core.ErrorFingerprintVersion
	ErrorPermanent           = core.ErrorPermanent
	ErrorTimeout             = core.ErrorTimeout
	ErrorTransient           = core.ErrorTransient
	ErrorValidation          = core.ErrorValidation
	HoldDue                  = core.HoldDue
	HoldLimit                = core.HoldLimit
	IndexCorrectness         = core.IndexCorrectness
	IndexPerformance         = core.IndexPerformance
	InsertSourceClient       = core.InsertSourceClient
	InsertSourceContinuation = core.InsertSourceContinuation
	InsertSourceFollowUp     = core.InsertSourceFollowUp
	InsertSourcePeriodic     = core.InsertSourcePeriodic
	IntervalDay              = core.IntervalDay
	IntervalHour             = core.IntervalHour
	JobSortFinished          = core.JobSortFinished
	JobSortNewest            = core.JobSortNewest
	JobSortOldest            = core.JobSortOldest
	JobSortScheduled         = core.JobSortScheduled
	LimitSourceDeclared      = core.LimitSourceDeclared
	LimitSourceKeyOverride   = core.LimitSourceKeyOverride
	LimitSourceOverride      = core.LimitSourceOverride
	MaxActorSourceBytes      = core.MaxActorSourceBytes
	MaxBatchItems            = core.MaxBatchItems
	MaxBulkJobs              = core.MaxBulkJobs
	MaxContainmentWindow     = core.MaxContainmentWindow
	MaxContinuations         = core.MaxContinuations
	MaxCountCap              = core.MaxCountCap
	MaxHistoryPoints         = core.MaxHistoryPoints
	MaxMetadataBytes         = core.MaxMetadataBytes
	MaxNextFires             = core.MaxNextFires
	MaxProgressCounters      = core.MaxProgressCounters
	MaxProgressMessageBytes  = core.MaxProgressMessageBytes
	MaxReadLimit             = core.MaxReadLimit
	MaxReasonBytes           = core.MaxReasonBytes
	MaxRunLogBytes           = core.MaxRunLogBytes
	MaxRunLogLines           = core.MaxRunLogLines
	MaxTagBytes              = core.MaxTagBytes
	MaxTags                  = core.MaxTags
	MaxTreeDepth             = core.MaxTreeDepth
	MaxTreeNodes             = core.MaxTreeNodes
	MetadataKeyRequestID     = core.MetadataKeyRequestID
	MetadataKeyTraceParent   = core.MetadataKeyTraceParent
	MetadataKeyTraceState    = core.MetadataKeyTraceState
	OutcomeCancelled         = core.OutcomeCancelled
	OutcomeCrashed           = core.OutcomeCrashed
	OutcomeError             = core.OutcomeError
	OutcomeInterrupted       = core.OutcomeInterrupted
	OutcomeSnooze            = core.OutcomeSnooze
	OutcomeStarted           = core.OutcomeStarted
	OutcomeSuccess           = core.OutcomeSuccess
	OutcomeTimeout           = core.OutcomeTimeout
	OverlapAllow             = core.OverlapAllow
	OverlapSkip              = core.OverlapSkip
	PeriodicDeclared         = core.PeriodicDeclared
	PeriodicHistorySize      = core.PeriodicHistorySize
	PeriodicUpserted         = core.PeriodicUpserted
	ReasonCancelled          = core.ReasonCancelled
	ReasonCrashed            = core.ReasonCrashed
	ReasonExpired            = core.ReasonExpired
	ReasonFailed             = core.ReasonFailed
	ReasonInterrupted        = core.ReasonInterrupted
	ReasonSucceeded          = core.ReasonSucceeded
	SchemaDriftDefault       = core.SchemaDriftDefault
	SchemaDriftMissing       = core.SchemaDriftMissing
	SchemaDriftObsolete      = core.SchemaDriftObsolete
	SchemaDriftNullability   = core.SchemaDriftNullability
	SchemaDriftPrimaryKey    = core.SchemaDriftPrimaryKey
	SchemaDriftType          = core.SchemaDriftType
	SignalDurationRegression = core.SignalDurationRegression
	SignalFailureSpike       = core.SignalFailureSpike
	StateAvailable           = core.StateAvailable
	StateCancelled           = core.StateCancelled
	StateDiscarded           = core.StateDiscarded
	StateExpired             = core.StateExpired
	StateHeld                = core.StateHeld
	StatePaused              = core.StatePaused
	StateRetryable           = core.StateRetryable
	StateRunning             = core.StateRunning
	StateScheduled           = core.StateScheduled
	StateSucceeded           = core.StateSucceeded
	StatsByKind              = core.StatsByKind
	StatsByKindQueue         = core.StatsByKindQueue
	StatsByQueue             = core.StatsByQueue
)

var (
	ErrAlreadyEnqueued    = core.ErrAlreadyEnqueued
	ErrBulkTooLarge       = core.ErrBulkTooLarge
	ErrBulkUnbounded      = core.ErrBulkUnbounded
	ErrClaimLost          = core.ErrClaimLost
	ErrDecodeArgs         = core.ErrDecodeArgs
	ErrDuplicateRunner    = node.ErrDuplicateRunner
	ErrFollowUpLimit      = core.ErrFollowUpLimit
	ErrIndexDrift         = core.ErrIndexDrift
	ErrInterrupted        = core.ErrInterrupted
	ErrJobCancelled       = core.ErrJobCancelled
	ErrJobNotFound        = core.ErrJobNotFound
	ErrJobNotTerminal     = core.ErrJobNotTerminal
	ErrJobRunning         = core.ErrJobRunning
	ErrJobStateChanged    = core.ErrJobStateChanged
	ErrJobTerminal        = core.ErrJobTerminal
	ErrMissingKind        = core.ErrMissingKind
	ErrNoChildren         = core.ErrNoChildren
	ErrNoLeader           = core.ErrNoLeader
	ErrNodeDraining       = node.ErrNodeDraining
	ErrNodeNotFound       = core.ErrNodeNotFound
	ErrPeriodicNotFound   = core.ErrPeriodicNotFound
	ErrReplayUnbounded    = core.ErrReplayUnbounded
	ErrRunAlreadyRecorded = core.ErrRunAlreadyRecorded
	ErrRunNotFound        = core.ErrRunNotFound
	ErrRunnerStopped      = core.ErrRunnerStopped
	ErrSQLitePragma       = core.ErrSQLitePragma
	ErrSchemaIncompatible = core.ErrSchemaIncompatible
	ErrSchemaOutdated     = core.ErrSchemaOutdated
	ErrSchemaUnversioned  = core.ErrSchemaUnversioned
	ErrStatsNotRolledUp   = core.ErrStatsNotRolledUp
	ErrStillNeeded        = core.ErrStillNeeded
	ErrUnknownKind        = core.ErrUnknownKind
	ErrUnknownRunner      = node.ErrUnknownRunner
	ErrUnsupportedDialect = core.ErrUnsupportedDialect
	ErrSQLiteTooOld       = core.ErrSQLiteTooOld
	ErrValidation         = core.ErrValidation
)

func ActorFrom(ctx context.Context) (Actor, bool) {
	return core.ActorFrom(ctx)
}

func Anomalies(ctx context.Context, db Executor, p AnomalyParams) ([]Anomaly, error) {
	return core.Anomalies(ctx, db, p)
}

func BackfillRunFinishes(ctx context.Context, db Executor) (int64, error) {
	return core.BackfillRunFinishes(ctx, db)
}

func Baselines(ctx context.Context, db Executor, window time.Duration) ([]Baseline, error) {
	return core.Baselines(ctx, db, window)
}

func BulkJobs(ctx context.Context, db Executor, spec BulkSpec) (BulkResult, error) {
	return core.BulkJobs(ctx, db, spec)
}

func Cancel(err error) error {
	return core.Cancel(err)
}

func CancelByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return core.CancelByParent(ctx, db, parentJobID, opts)
}

func CancelJob(ctx context.Context, db Executor, id string) error {
	return core.CancelJob(ctx, db, id)
}

func ChildOutputs(ctx context.Context, db Executor, parentJobID string, p ListRunsParams) ([]ChildOutput, error) {
	return core.ChildOutputs(ctx, db, parentJobID, p)
}

func ChildOutputsWithOptions(ctx context.Context, db Executor, parentJobID string, opts ChildOutputsOpts) ([]ChildOutput, error) {
	return core.ChildOutputsWithOptions(ctx, db, parentJobID, opts)
}

func CountActiveByKind(ctx context.Context, db Executor) ([]ActiveCount, error) {
	return core.CountActiveByKind(ctx, db)
}

func CountActiveJobs(ctx context.Context, db Executor) (int64, error) {
	return core.CountActiveJobs(ctx, db)
}

func CountJobs(ctx context.Context, db Executor, q JobQuery) (JobCount, error) {
	return core.CountJobs(ctx, db, q)
}

func CountJobsWithOptions(ctx context.Context, db Executor, q JobQuery, opts CountOpts) (JobCount, error) {
	return core.CountJobsWithOptions(ctx, db, q, opts)
}

func CountRuns(ctx context.Context, db Executor) (int64, error) {
	return core.CountRuns(ctx, db)
}

// DeclareLimits stores the rules that a program ships with: how many jobs under each limit
// (InsertOpts.Limit) may run at once, and how fast they may start, for each key. Call it at every
// start. It writes what has changed, and leaves an operator's override (SetLimit) in force.
func DeclareLimits(ctx context.Context, db Executor, rules map[string]LimitRule) error {
	return core.DeclareLimits(ctx, db, rules)
}

func DefaultHTTPDoer() HTTPDoer {
	return core.DefaultHTTPDoer()
}

func DeleteAuditEntries(ctx context.Context, db Executor, olderThan time.Time) (int64, error) {
	return core.DeleteAuditEntries(ctx, db, olderThan)
}

func DeleteAuditEntriesWithOptions(ctx context.Context, db Executor, olderThan time.Time, opts RetentionOpts) (int64, error) {
	return core.DeleteAuditEntriesWithOptions(ctx, db, olderThan, opts)
}

func DeleteFinishedJobs(ctx context.Context, db Executor, olderThan time.Time) (int64, error) {
	return core.DeleteFinishedJobs(ctx, db, olderThan)
}

func DeleteFinishedJobsWithOptions(ctx context.Context, db Executor, olderThan time.Time, opts RetentionOpts) (int64, error) {
	return core.DeleteFinishedJobsWithOptions(ctx, db, olderThan, opts)
}

func DeleteJob(ctx context.Context, db Executor, id string) error {
	return core.DeleteJob(ctx, db, id)
}

func DeletePeriodic(ctx context.Context, db Executor, slug string) error {
	return core.DeletePeriodic(ctx, db, slug)
}

func Enqueue(ctx context.Context, c *Client, kind string, args []byte, opts InsertOpts) (string, error) {
	return core.Enqueue(ctx, c, kind, args, opts)
}

func ErrorFingerprint(kind string, class ErrorClass, message string) string {
	return core.ErrorFingerprint(kind, class, message)
}

func ErrorGroups(ctx context.Context, db Executor, p ErrorGroupsParams) (ErrorGroupsResult, error) {
	return core.ErrorGroups(ctx, db, p)
}

func ExpireJobs(ctx context.Context, db Executor) (int, error) {
	return core.ExpireJobs(ctx, db)
}

func ExpireJobsWithOptions(ctx context.Context, db Executor, opts ExpireOpts) (int, error) {
	return core.ExpireJobsWithOptions(ctx, db, opts)
}

func ExplorerIndexSet(dialect string) ([]Index, error) {
	return core.ExplorerIndexSet(dialect)
}

func FindJob(ctx context.Context, db Executor, id string) (JobView, error) {
	return core.FindJob(ctx, db, id)
}

func GetJob(ctx context.Context, db Executor, id string) (JobDetail, error) {
	return core.GetJob(ctx, db, id)
}

// GetLimitKey returns one key of a limit, in use or not: the rule that its jobs go by, where that comes
// from, and how many of them run and wait.
func GetLimitKey(ctx context.Context, db Executor, limit LimitKey) (LimitKeyInfo, error) {
	return core.GetLimitKey(ctx, db, limit)
}

func GetJobWithOptions(ctx context.Context, db Executor, id string, opts GetJobOpts) (JobDetail, error) {
	return core.GetJobWithOptions(ctx, db, id, opts)
}

func GetRun(ctx context.Context, db Executor, runID string) (JobRunView, error) {
	return core.GetRun(ctx, db, runID)
}

func HistogramBounds(version int) []int64 {
	return core.HistogramBounds(version)
}

func IndexSet(dialect string) ([]Index, error) {
	return core.IndexSet(dialect)
}

func Indexes(dialect string) ([]string, error) {
	return core.Indexes(dialect)
}

// InsertBatch inserts jobs and what follows them all, or nothing: in one transaction, or
// on the caller's when BatchSpec.Exec is one. When another job holds the batch's UniqueKey or a
// key of any item, it inserts nothing and returns an *AlreadyEnqueuedError.
//
// BatchResult.BatchID is the id of a job, of the kind BatchKind, whose children the items are.
// It works wherever a parent's id does: Progress, ListChildren, ChildOutputs, CancelByParent
// and the others. WaitForJob on it returns at once, since that job has finished from the
// start: poll Progress to wait for the items.
func InsertBatch(ctx context.Context, c *Client, spec BatchSpec) (BatchResult, error) {
	return core.InsertBatch(ctx, c, spec)
}

// InsertMany enqueues many jobs in bounded chunks, on BatchOpts.Exec when set,
// else on the Client's executor.
func InsertMany(ctx context.Context, c *Client, items []BatchItem, opts BatchOpts) (BatchResult, error) {
	return core.InsertMany(ctx, c, items, opts)
}

func InspectIndexes(ctx context.Context, db Executor) ([]IndexDrift, error) {
	return core.InspectIndexes(ctx, db)
}

func InspectIndexesWithOptions(ctx context.Context, db Executor, opts InspectIndexOpts) ([]IndexDrift, error) {
	return core.InspectIndexesWithOptions(ctx, db, opts)
}

func InspectSchema(ctx context.Context, db Executor) ([]SchemaDrift, error) {
	return core.InspectSchema(ctx, db)
}

func InspectSchemaWithOptions(ctx context.Context, db Executor, opts InspectSchemaOpts) ([]SchemaDrift, error) {
	return core.InspectSchemaWithOptions(ctx, db, opts)
}

func InspectStorageParameters(ctx context.Context, db Executor) ([]StorageParameterDrift, error) {
	return core.InspectStorageParameters(ctx, db)
}

func InstallIndexes(ctx context.Context, db Executor) error {
	return core.InstallIndexes(ctx, db)
}

func InstallIndexesWithOptions(ctx context.Context, db Executor, opts IndexOpts) error {
	return core.InstallIndexesWithOptions(ctx, db, opts)
}

func InstallStorageParameters(ctx context.Context, db Executor) error {
	return core.InstallStorageParameters(ctx, db)
}

func JobTree(ctx context.Context, db Executor, rootJobID string, p JobTreeParams) (JobTreeResult, error) {
	return core.JobTree(ctx, db, rootJobID, p)
}

func LatestRun(ctx context.Context, db Executor, jobID string) (JobRunView, bool, error) {
	return core.LatestRun(ctx, db, jobID)
}

func ListAudit(ctx context.Context, db Executor, p ListAuditParams) (AuditPage, error) {
	return core.ListAudit(ctx, db, p)
}

func ListChildren(ctx context.Context, db Executor, parentJobID string, p ListChildrenParams) (JobPage, error) {
	return core.ListChildren(ctx, db, parentJobID, p)
}

func ListFinished(ctx context.Context, db Executor, p ListFinishedParams) ([]JobView, error) {
	return core.ListFinished(ctx, db, p)
}

func ListJobs(ctx context.Context, db Executor, p ListJobsParams) ([]JobView, error) {
	return core.ListJobs(ctx, db, p)
}

func ListKinds(ctx context.Context, db Executor) ([]KindRecord, error) {
	return core.ListKinds(ctx, db)
}

// ListLimitKeys lists the keys of one limit that are in use, or those that have a rule of their own, a
// page at a time: how many jobs of each run or are ready to, how many wait for the limit to have
// room, and which rule holds.
func ListLimitKeys(ctx context.Context, db Executor, p LimitKeysParams) (LimitKeysPage, error) {
	return core.ListLimitKeys(ctx, db, p)
}

// ListLimits returns every limit: the rule in force, where it comes from and how many keys have one of
// their own, and the limits that jobs or kinds name without any rule, whose jobs run without a limit.
func ListLimits(ctx context.Context, db Executor) ([]LimitInfo, error) {
	return core.ListLimits(ctx, db)
}

func ListNodeStarts(ctx context.Context, db Executor, p NodeStartsParams) (NodeStartsPage, error) {
	return core.ListNodeStarts(ctx, db, p)
}

func ListNodes(ctx context.Context, db Executor, p ListNodesParams) ([]NodeInfo, error) {
	return core.ListNodes(ctx, db, p)
}

func ListPeriodics(ctx context.Context, db Executor) ([]PeriodicView, error) {
	return core.ListPeriodics(ctx, db)
}

func ListQueues(ctx context.Context, db Executor) ([]QueueInfo, error) {
	return core.ListQueues(ctx, db)
}

func ListRunFinishes(ctx context.Context, db Executor, p ListRunFinishesParams) (RunFinishPage, error) {
	return core.ListRunFinishes(ctx, db, p)
}

func ListRunLogs(ctx context.Context, db Executor, runID string, p ListRunLogsParams) ([]RunLogLine, error) {
	return core.ListRunLogs(ctx, db, runID, p)
}

func ListRunning(ctx context.Context, db Executor, p ListRunningParams) ([]RunningJob, error) {
	return core.ListRunning(ctx, db, p)
}

func ListRuns(ctx context.Context, db Executor, jobID string, p ListRunsParams) ([]JobRunView, error) {
	return core.ListRuns(ctx, db, jobID, p)
}

func Migrate(ctx context.Context, db Executor) error {
	return core.Migrate(ctx, db)
}

// Migrations returns the schema files for dialect ("postgres" or "sqlite") as a
// flat fs.FS of NNNN_slug.sql files in apply order, byte for byte the files
// Migrate applies, for a host whose own migration tool owns the database.
func Migrations(dialect string) (fs.FS, error) {
	return core.Migrations(dialect)
}

func MigrateWithOptions(ctx context.Context, db Executor, opts MigrateOpts) error {
	return core.MigrateWithOptions(ctx, db, opts)
}

func NewClient(db Executor) *Client {
	return core.NewClient(db)
}

func NewClientWithOptions(db Executor, opts ClientOpts) *Client {
	return core.NewClientWithOptions(db, opts)
}

func NewFakeHTTPDoer() *FakeHTTPDoer {
	return httpfake.NewFakeHTTPDoer()
}

func NewNode(cfg NodeConfig) (*Node, error) {
	return node.NewNode(cfg)
}

func NewPostgresDriver(db Executor) Driver {
	return core.NewPostgresDriver(db)
}

func NewPostgresDriverWithOptions(db Executor, opts DriverOpts) Driver {
	return core.NewPostgresDriverWithOptions(db, opts)
}

func NewRegistry() *Registry {
	return core.NewRegistry()
}

func NewRunner(cfg RunnerConfig) (*Runner, error) {
	return core.NewRunner(cfg)
}

// NewSQLiteDriver returns a Driver on a SQLite pool, with the default options. It
// returns ErrSQLitePragma, naming what is wrong, for a database that is not set up
// to claim jobs on: a file that is not in WAL, no busy timeout, an unsafe
// synchronous level, or a database in memory on a pool that may open more than one
// connection. An adapter's own Begin must also take the write lock (Beginner),
// which the check cannot see.
func NewSQLiteDriver(db Executor) (Driver, error) {
	return core.NewSQLiteDriver(db)
}

func NewSQLiteDriverWithOptions(db Executor, opts SQLiteOpts) (Driver, error) {
	return core.NewSQLiteDriverWithOptions(db, opts)
}

func NewScheduler(cfg SchedulerConfig) (*Scheduler, error) {
	return core.NewScheduler(cfg)
}

func NewTokenBucket(cfg TokenBucketConfig) *TokenBucket {
	return core.NewTokenBucket(cfg)
}

func NextPeriodicFires(p PeriodicView, after time.Time, n int) ([]time.Time, error) {
	return core.NextPeriodicFires(p, after, n)
}

func NonTerminalStates() []JobState {
	return core.NonTerminalStates()
}

func NormalizeErrorMessage(message string) string {
	return core.NormalizeErrorMessage(message)
}

func NormalizeRunTimestamps(ctx context.Context, db Executor) (int64, error) {
	return core.NormalizeRunTimestamps(ctx, db)
}

func Overview(ctx context.Context, db Executor, p OverviewParams) (JobsOverview, error) {
	return core.Overview(ctx, db, p)
}

func PauseByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return core.PauseByParent(ctx, db, parentJobID, opts)
}

func PauseJob(ctx context.Context, db Executor, id string) error {
	return core.PauseJob(ctx, db, id)
}

func PausePeriodic(ctx context.Context, db Executor, slug string) error {
	return core.PausePeriodic(ctx, db, slug)
}

func PauseQueue(ctx context.Context, db Executor, queue string) error {
	return core.PauseQueue(ctx, db, queue)
}

func PeriodicHistory(ctx context.Context, db Executor, slug string) ([]PeriodicFire, error) {
	return core.PeriodicHistory(ctx, db, slug)
}

// WrapSQL adapts a *sql.DB, *sql.Tx or *sql.Conn as an Executor, which every call
// and config here that reaches the database takes. Over a *sql.DB or *sql.Conn it
// is also a Beginner.
//
// On SQLite any driver works, with any DSN: the runtime formats each time it
// binds itself. A *sql.Conn or a *sql.Tx needs WithDialect(DialectSQLite): without
// it, it is taken for PostgreSQL, and Begin takes no lock.
//
// Begin takes SQLite's write lock at once, even for a transaction that only reads,
// and the end of its context rolls the transaction back. While the transaction is
// open, run every statement on it. A write sent on the pool waits for the
// transaction to end, and fails with "database is locked" after five seconds.
//
// The writes sent through it take turns at the file, the runtime's and yours. One sent
// on the *sql.DB itself takes none, and slows the others down. docs/DATABASE.md,
// "Writers on SQLite", has the details.
func WrapSQL(conn SQLConn, opts ...SQLOption) Executor {
	return core.WrapSQL(conn, opts...)
}

// WithDialect states the dialect of a connection WrapSQL cannot detect.
func WithDialect(d Dialect) SQLOption {
	return core.WithDialect(d)
}

// DialectOfDB returns the dialect of db's driver, for WithDialect on a *sql.Tx.
func DialectOfDB(db *sql.DB) Dialect {
	return core.DialectOfDB(db)
}

func Permanent(err error) error {
	return core.Permanent(err)
}

func Progress(ctx context.Context, db Executor, parentJobID string) (BatchProgress, error) {
	return core.Progress(ctx, db, parentJobID)
}

func ProgressByKind(ctx context.Context, db Executor, kinds []string) (map[string]BatchProgress, error) {
	return core.ProgressByKind(ctx, db, kinds)
}

func ProgressMany(ctx context.Context, db Executor, parentJobIDs []string) (map[string]BatchProgress, error) {
	return core.ProgressMany(ctx, db, parentJobIDs)
}

func PublishKinds(ctx context.Context, db Executor, reg *Registry) error {
	return core.PublishKinds(ctx, db, reg)
}

func PublishKindsWithOptions(ctx context.Context, db Executor, reg *Registry, opts PublishKindsOpts) error {
	return core.PublishKindsWithOptions(ctx, db, reg, opts)
}

func PurgeJob(ctx context.Context, db Executor, id string) error {
	return core.PurgeJob(ctx, db, id)
}

func QueryJobs(ctx context.Context, db Executor, q JobQuery) (JobPage, error) {
	return core.QueryJobs(ctx, db, q)
}

func QueueDepthHistory(ctx context.Context, db Executor, p QueueHistoryParams) ([]QueueDepthPoint, error) {
	return core.QueueDepthHistory(ctx, db, p)
}

func QueueDepths(ctx context.Context, db Executor) ([]QueueDepth, error) {
	return core.QueueDepths(ctx, db)
}

func RebuildStats(ctx context.Context, db Executor, opts RebuildOpts) (RebuildResult, error) {
	return core.RebuildStats(ctx, db, opts)
}

func RecentFailures(ctx context.Context, db Executor, p RecentFailuresParams) ([]FailureView, error) {
	return core.RecentFailures(ctx, db, p)
}

func RecentRunFinishes(ctx context.Context, db Executor, p RecentRunFinishesParams) (RecentRunFinishesPage, error) {
	return core.RecentRunFinishes(ctx, db, p)
}

func Replay(ctx context.Context, db Executor, opts ReplayOpts) (ScopeResult, error) {
	return core.Replay(ctx, db, opts)
}

func ReplayByParent(ctx context.Context, db Executor, parentJobID string, opts ReplayOpts) (ScopeResult, error) {
	return core.ReplayByParent(ctx, db, parentJobID, opts)
}

func RequestDrain(ctx context.Context, db Executor, nodeID string) error {
	return core.RequestDrain(ctx, db, nodeID)
}

func RescheduleJob(ctx context.Context, db Executor, id string, at time.Time) error {
	return core.RescheduleJob(ctx, db, id, at)
}

func RestoreJob(ctx context.Context, db Executor, id string) error {
	return core.RestoreJob(ctx, db, id)
}

func ResumeByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return core.ResumeByParent(ctx, db, parentJobID, opts)
}

func ResumeJob(ctx context.Context, db Executor, id string) error {
	return core.ResumeJob(ctx, db, id)
}

func ResumePeriodic(ctx context.Context, db Executor, slug string) error {
	return core.ResumePeriodic(ctx, db, slug)
}

func ResumeQueue(ctx context.Context, db Executor, queue string) error {
	return core.ResumeQueue(ctx, db, queue)
}

func RetentionStatus(ctx context.Context, db Executor, maxAge time.Duration, rules []RetentionRule) ([]RetentionStatusRow, error) {
	return core.RetentionStatus(ctx, db, maxAge, rules)
}

func RetryJob(ctx context.Context, db Executor, id string) error {
	return core.RetryJob(ctx, db, id)
}

func RetryJobWithOptions(ctx context.Context, db Executor, id string, opts RetryOpts) error {
	return core.RetryJobWithOptions(ctx, db, id, opts)
}

func SampleQueueHealth(ctx context.Context, db Executor) (QueueHealth, error) {
	return core.SampleQueueHealth(ctx, db)
}

func SampleQueueHealthWithOptions(ctx context.Context, db Executor, opts QueueHealthOpts) (QueueHealth, error) {
	return core.SampleQueueHealthWithOptions(ctx, db, opts)
}

// SchemaDiff returns the statements that bring db's copy of the runtime's tables
// to what the first schema file builds, without running them.
func SchemaDiff(ctx context.Context, db Executor) ([]string, error) {
	return core.SchemaDiff(ctx, db)
}

// SchedulerLeader returns the scheduler leader's lease: who holds it, under
// which fence, and whether it has expired; ErrNoLeader when none was taken.
func SchedulerLeader(ctx context.Context, db Executor) (LeaderView, error) {
	return core.SchedulerLeader(ctx, db)
}

// SchemaSQL returns the schema Migrate builds for dialect as one SQL script: the
// schema files in order, then the storage parameters, then the indexes.
func SchemaSQL(dialect string) (string, error) {
	return core.SchemaSQL(dialect)
}

func SchemaVersion(ctx context.Context, db Executor) (int, error) {
	return core.SchemaVersion(ctx, db)
}

// SeedRun writes one job_runs row through db, which is required, and returns
// its id.
func SeedRun(ctx context.Context, db Executor, seed RunSeed) (string, error) {
	return core.SeedRun(ctx, db, seed)
}

func SetJobPriority(ctx context.Context, db Executor, id string, priority int) error {
	return core.SetJobPriority(ctx, db, id, priority)
}

// SetKeyLimit overrides the rule of a limit for one of its keys, as SetLimit does for all of them; nil
// removes the override.
func SetKeyLimit(ctx context.Context, db Executor, name, key string, rule *LimitRule) error {
	return core.SetKeyLimit(ctx, db, name, key, rule)
}

// SetLimit overrides the rule of a limit while the fleet runs, over whatever a program declared; nil
// removes the override. The zero LimitRule lifts the limit: it doesn't stop the jobs, which PauseQueue
// does.
func SetLimit(ctx context.Context, db Executor, name string, rule *LimitRule) error {
	return core.SetLimit(ctx, db, name, rule)
}

func SetPeriodicActive(ctx context.Context, db Executor, slug string, active bool) error {
	return core.SetPeriodicActive(ctx, db, slug, active)
}

func SetQueueConcurrency(ctx context.Context, db Executor, queue string, n *int) error {
	return core.SetQueueConcurrency(ctx, db, queue, n)
}

func SkipMissedFires(ctx context.Context, db Executor, slug string) (time.Time, error) {
	return core.SkipMissedFires(ctx, db, slug)
}

func SlowRuns(ctx context.Context, db Executor, p SlowRunsParams) ([]JobRunView, error) {
	return core.SlowRuns(ctx, db, p)
}

func Snooze(d time.Duration) error {
	return core.Snooze(d)
}

func Stats(ctx context.Context, db Executor, p StatsParams) (StatsResult, error) {
	return core.Stats(ctx, db, p)
}

func StatsSeries(ctx context.Context, db Executor, p SeriesParams) ([]StatsPoint, error) {
	return core.StatsSeries(ctx, db, p)
}

func StorageParameterSet(dialect string) ([]StorageParameter, error) {
	return core.StorageParameterSet(dialect)
}

func StorageParameters(dialect string) ([]string, error) {
	return core.StorageParameters(dialect)
}

func Sweep(ctx context.Context, db Executor) (int, error) {
	return core.Sweep(ctx, db)
}

func SweepWithOptions(ctx context.Context, db Executor, opts SweepOpts) (int, error) {
	return core.SweepWithOptions(ctx, db, opts)
}

func TerminalStates() []JobState {
	return core.TerminalStates()
}

func TriggerPeriodic(ctx context.Context, c *Client, slug string) (string, error) {
	return core.TriggerPeriodic(ctx, c, slug)
}

func UpsertPeriodic(ctx context.Context, db Executor, spec PeriodicSpec) error {
	return core.UpsertPeriodic(ctx, db, spec)
}

func WaitForJob(ctx context.Context, db Executor, id string) (JobView, error) {
	return core.WaitForJob(ctx, db, id)
}

func WaitForJobWithOptions(ctx context.Context, db Executor, id string, opts WaitOpts) (JobView, error) {
	return core.WaitForJobWithOptions(ctx, db, id, opts)
}

func WithActor(ctx context.Context, a Actor) context.Context {
	return core.WithActor(ctx, a)
}

func WithAuditHook(ctx context.Context, hook AuditHook) context.Context {
	return core.WithAuditHook(ctx, hook)
}

// NewWakeups returns a hub that wakes the runners in this process when
// go-flywheel commits work that makes jobs runnable. Wire it through
// ClientOpts.Wakeups, RunnerConfig.Wakeups, SchedulerConfig.Wakeups or
// NodeConfig.Wakeups, and WithWakeups for the controls.
func NewWakeups() *Wakeups {
	return core.NewWakeups()
}

// NewWakeupsWithOptions returns a hub configured by opts; with opts.Notify it
// also sends a PostgreSQL NOTIFY after each commit, on a connection of its own,
// and with opts.Listen its Listen wakes this process's runners for the
// notifications other processes send.
func NewWakeupsWithOptions(opts WakeupsOpts) (*Wakeups, error) {
	return core.NewWakeupsWithOptions(opts)
}

// WithWakeups returns a copy of ctx carrying w, the hub a control called with
// it wakes once it commits.
func WithWakeups(ctx context.Context, w *Wakeups) context.Context {
	return core.WithWakeups(ctx, w)
}

// Generic function forwarders. A generic function cannot be an alias, so each
// forwards to core with its type argument threaded through.

// Insert enqueues one typed job and returns its id.
func Insert[A Args](ctx context.Context, c *Client, args A, opts InsertOpts) (string, error) {
	return core.Insert[A](ctx, c, args, opts)
}

// CompleteTx completes a job as a success on the worker's own transaction, so
// the completion commits or rolls back with the worker's writes. On SQLite, begin
// that transaction with the Runner's executor (Beginner).
func CompleteTx[A Args](ctx context.Context, tx Executor, job *Job[A], result Result) error {
	return core.CompleteTx[A](ctx, tx, job, result)
}

// InsertManyTyped enqueues a homogeneous batch of typed jobs.
func InsertManyTyped[A Args](ctx context.Context, c *Client, args []A, opts InsertOpts, batch BatchOpts) (BatchResult, error) {
	return core.InsertManyTyped[A](ctx, c, args, opts, batch)
}

// Register wires a typed Worker into a Registry.
func Register[A Args](reg *Registry, w Worker[A]) {
	core.Register[A](reg, w)
}

// RegisterFunc registers a function as the worker for the kind its args type
// names, for a worker that needs nothing but its Work:
//
//	flywheel.RegisterFunc(registry, func(ctx context.Context, job *flywheel.Job[Greet]) (flywheel.Result, error) {
//		job.Logger.InfoContext(ctx, "hello "+job.Args.Name)
//		return flywheel.Result{}, nil
//	})
//
// A is inferred from fn, and its Kind method is the one Insert reads. Kind is
// called once, here, on a zero A, or on a pointer to a zero value when A is a
// pointer type, so it must not depend on the args' fields.
//
// The kind has the runtime's defaults. A worker that needs an optional interface
// (Defaults, Timeouter, Retryable, Classifier, Describer, ArgsSchemer,
// ArgsExampler, ArgsValidator) is a type with those methods, registered with
// Register; one the args type implements is not read.
//
// It panics when the kind is already registered or begins with "flywheel:", which
// the runtime keeps for its own kinds, as Register does, and when fn is nil, A is an
// interface type, or A's Kind is empty.
func RegisterFunc[A interface{ Kind() string }](
	reg *Registry, fn func(ctx context.Context, job *Job[A]) (Result, error),
) {
	core.RegisterFunc[A](reg, fn)
}

// RegisterKindFunc is RegisterFunc for a kind that is not its args' own, or whose args
// name none. That is the kind of a job that follows others (Continuation): an undo gets
// the args of the job it undoes, and an alert that serves many kinds takes struct{}:
//
//	flywheel.RegisterKindFunc(registry, "release_stock", func(ctx context.Context, job *flywheel.Job[ReserveStock]) (flywheel.Result, error) {
//		return flywheel.Result{}, release(ctx, job.Args.OrderID)
//	})
//
// docs/guides/what-runs-next.md has what an undo should ask first.
//
// A Kind method of the args type is not read, so nothing holds the kind here against the
// one a job is enqueued with. It panics as RegisterFunc does, and when kind is empty.
func RegisterKindFunc[A Args](
	reg *Registry, kind string, fn func(ctx context.Context, job *Job[A]) (Result, error),
) {
	core.RegisterKindFunc[A](reg, kind, fn)
}
