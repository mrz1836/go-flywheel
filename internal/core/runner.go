package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
)

// Runner defaults applied when a RunnerConfig field is left zero.
const (
	defaultLeaseDuration    = 30 * time.Second
	defaultPollInterval     = 100 * time.Millisecond
	defaultRetryBackoffBase = time.Second
	defaultMaxRetryBackoff  = time.Minute
	backoffJitterSpread     = 0.5 // ±25% — the jitter multiplier spans [0.75, 1.25).
	// defaultMaxPollBackoff caps the delay between polls during a sustained
	// failure. A failing database must not be polled at the empty-queue rate:
	// every runner in a fleet hitting it ten times a second is a retry storm
	// aimed at a recovering database, plus an unbounded volume of error logs.
	defaultMaxPollBackoff = 30 * time.Second
	// heartbeatDivisor derives the renewal interval from the lease: renewing at
	// one third means two consecutive renewals may fail before the lease can
	// expire.
	heartbeatDivisor = 3
	// minHeartbeatInterval floors the derived interval. A lease short enough to
	// want sub-second renewal is a lease being used as a timeout, and renewing
	// faster than this would cost more write amplification than the lease is
	// worth.
	minHeartbeatInterval = time.Second
	// defaultLimiterStarvationInterval is how long a gated runner may be fully
	// denied while holding in-flight work on the same resource before it warns,
	// when RunnerConfig.LimiterStarvationInterval is left zero.
	defaultLimiterStarvationInterval = 30 * time.Second
	// defaultUnknownKindGrace is how long, from its enqueue, a job of a kind a
	// Runner does not register is deferred before it is discarded, when
	// RunnerConfig.UnknownKindGrace is left zero. It is sized for a rolling
	// deploy: comfortably longer than the minutes two releases typically overlap,
	// and short enough that a kind no runner registers is noticed within the
	// quarter-hour.
	defaultUnknownKindGrace = 15 * time.Minute
	// unknownKindDeferralBase and maxUnknownKindDeferral are the deferral's own
	// ladder: one second on the first claim, doubling per claim, capped at a
	// minute. It is fixed rather than taken from RetryBackoffBase and
	// MaxRetryBackoff because it prices a job no runner may ever run: each
	// deferral is a claim, a run row, and a finalize, so a host's short retry
	// ceiling would multiply the rows an orphaned job writes across the window
	// (hundreds at a one-second ceiling), and a long one would park a deferred job
	// for most of the window, which it waits out even once a runner that registers
	// its kind is up. At the default window the ladder writes at most 21 run rows
	// per job, the discard included.
	unknownKindDeferralBase = time.Second
	maxUnknownKindDeferral  = time.Minute
)

// nonTerminalStates are the job states that keep RunUntilIdle polling. paused is
// among them deliberately: a paused batch is unfinished work, not a drained
// queue, so RunUntilIdle waits for it to be resumed or cancelled rather than
// reporting the queue idle around it.
var nonTerminalStates = []string{ //nolint:gochecknoglobals // intentional shared constant slice
	string(StateAvailable), string(StateRunning), string(StateRetryable), string(StateScheduled),
	string(StatePaused),
}

// RunnerConfig configures a Runner.
type RunnerConfig struct {
	// Name labels the Runner on a Node. Optional. A Node refuses two runners
	// with the same non-empty Name, among those in NodeConfig.Runners and those
	// added with Node.AddRunner, and a registering Node reports it on its row
	// (NodeRunner.Name). A Runner run on its own does not read it.
	Name string
	// DB is the database the Runner works on beside its Driver: it checks the schema
	// there, reads its queues' pauses and caps, the state of a job, and what work is
	// left (RunUntilIdle), and writes the progress and the captured log lines of its
	// attempts. So it must be the primary, and able to begin a transaction (a
	// Beginner, such as a wrapped pool): NewRunner refuses a transaction with a
	// *ValidationError naming DB.
	DB Executor
	// Driver claims and finalizes jobs. Nil selects a default one for DB's
	// dialect, which is PostgreSQL unless DB says otherwise (DialectProvider).
	//
	// Set it to pass options (NewPostgresDriverWithOptions,
	// NewSQLiteDriverWithOptions) or a wrapper that instruments the built-in one,
	// and hand the same instance to SchedulerConfig.Driver, so the lease sweep
	// runs through it too.
	Driver Driver
	// Registry maps job kinds to workers. Its workers' Defaults also fill the
	// zero fields of the follow-ups and of the continuations this Runner's finalizes
	// insert; see Defaults.
	Registry *Registry
	// Client is the producer whose ClientOpts apply to this Runner's follow-ups
	// and continuations: its InsertHook stamps each one. Nil applies
	// none. It reaches them through the context the Runner passes to
	// Driver.Finalize, and never through a worker's own context, so a Driver that
	// wraps a built-in one passes that context through.
	Client *Client
	// UnknownKindGrace is how long this Runner defers a claimed job whose kind
	// its Registry does not register before it discards the job, measured from
	// the job's enqueue (Job.EnqueuedAt). Zero selects fifteen minutes; a
	// negative value disables the grace, so such a job is discarded on its first
	// claim.
	//
	// It exists for the rolling deploy. While two releases poll the same queues, a
	// runner of the old one can claim a job of a kind only the new one registers.
	// Within the window it hands the job back, a snooze that spends none of the
	// retry budget, for a runner that registers the kind to take; the job is due
	// again after a delay of its own, one second on the first claim and doubling
	// per claim up to a minute, whatever the retry settings. Past the window it
	// discards the job with ErrUnknownKind, as work no runner in the fleet can
	// run. Size it above the span from the kind's first enqueue to the last old
	// runner's drain.
	//
	// The window is measured from enqueue, not from the first claim, so it covers
	// work enqueued during the deploy, which is all a new kind's work can be, and
	// nothing older: a job older than the window that reaches a runner without
	// its kind (a replay, a kind the new release removed) is discarded on its
	// first claim. A RawJob with no CreatedAt gets no grace. RunUntilIdle over
	// a queue holding a job of a kind no runner registers waits out the window
	// before it returns.
	UnknownKindGrace time.Duration
	// Queues are the logical queues this Runner claims from.
	Queues []string
	// QueueStateRefresh is how often the Runner reads which of its queues an
	// operator paused (PauseQueue) and their concurrency caps
	// (SetQueueConcurrency): one primary-key read of job_queues, at most once per
	// refresh, before it reserves a slot or asks its Limiter. It leaves a paused
	// queue out of its claims, so a pause takes hold within one refresh on every
	// Runner, and with every queue paused it claims nothing, holds no slot, and
	// waits for the next refresh. It runs at most the smallest cap among its
	// queues, never more than Concurrency; with every slot busy it waits for one
	// no longer than the next refresh, so a cap also lands within one. An attempt
	// already running finishes either way. A read that fails keeps the paused
	// set and the cap the last one left, with a warning; until a read succeeds,
	// the Runner claims every queue, uncapped.
	//
	// Zero selects five seconds. A negative value turns the check off: the
	// Runner claims every queue, reads nothing, and does not need job_queues.
	// Otherwise Run refuses to start, with ErrSchemaOutdated, on a database
	// without job_queues.
	QueueStateRefresh time.Duration
	// ExecutorClass is the routing label this Runner serves: it claims jobs whose
	// executor_class equals it (or is the empty wildcard) unless ClaimAnyClass is
	// set, and stamps it on every job_runs row this Runner writes.
	ExecutorClass ExecutorClass
	// ClaimAnyClass, when true, makes this Runner claim jobs of every executor
	// class, not only its own class and the wildcard. A single-node local
	// deployment typically sets it so one Runner drains the whole queue.
	ClaimAnyClass bool
	// LeaseDuration is the visibility timeout on a claimed job. It bounds
	// *dispatch liveness*, not run duration: a running job's lease is renewed on
	// the heartbeat below for as long as its worker is alive, so this is the first
	// part of how long a crashed executor's job stays stranded before the sweep
	// reclaims it (DriverOpts.ReclaimGrace and the sweep's interval come on top) —
	// not a ceiling on how long a worker may take. Size it to how quickly you want a
	// crash noticed. DefaultTimeout is what bounds a hung run.
	//
	// On PostgreSQL a lease runs from the database's now(), and the sweep judges
	// it expired by the same clock, so clock skew between the runner and the
	// scheduler neither shortens nor stretches it. On SQLite, which runs on one
	// host, the process's clock times both.
	LeaseDuration time.Duration
	// HeartbeatInterval is how often a running job's lease is renewed. Zero (the
	// default) derives it from LeaseDuration, renewing at one third of it, so two
	// renewals may fail before the lease can expire. After each renewal that
	// holds the claim, the heartbeat also writes the attempt's progress
	// (Job.SetProgress) when it changed, so it is how often progress reaches the
	// database too.
	//
	// Set it negative to disable renewal entirely, restoring the fixed-lease
	// behavior in which a job slower than its lease is reclaimed and
	// re-dispatched while it is still running. Disabling it is a choice about a
	// specific workload — one whose jobs are reliably shorter than the lease and
	// whose write budget is tight — never a default.
	HeartbeatInterval time.Duration
	// OnLeaseRenewed, when set, is called after each successful renewal with the
	// job and its new expiry. It is the seam for a host that holds its own
	// time-bounded resource for the duration of an attempt — an external
	// reservation, a distributed lock, an advisory claim — and needs to extend it
	// on the same cadence, and for exactly as long as the job actually runs.
	//
	// It is called from the heartbeat goroutine, not the worker's, and must not
	// block for long. An error is logged and does not stop renewal: the lease was
	// already extended by the time it is called, so refusing to renew afterwards
	// would strand a job whose worker is still running.
	OnLeaseRenewed func(ctx context.Context, renewal LeaseRenewal) error
	// CooperativeCancel, when set, cancels an attempt's context with cause
	// ErrJobCancelled within one heartbeat of an operator cancelling its job.
	//
	// The cancel is noticed by the first renewal after it commits: a renewal that
	// finds the attempt's claim gone reads the job's state through DB, one
	// primary-key read, and only a cancelled job has its attempt's context
	// cancelled. A claim lost any other way cancels nothing: the lease sweep's
	// reclaim or crash discard, a claim under another token, a retry with
	// RetryOpts.AllowRunning, a deleted job. A read that fails is retried at each
	// following heartbeat until one answers; renewal never resumes after a lost
	// claim. Point DB at the primary, since a lagging replica can read the job as
	// still running and miss the cancel.
	//
	// It needs the heartbeat. NewRunner refuses it with a negative
	// HeartbeatInterval, and a Driver that issues no lease token runs no heartbeat,
	// so under one nothing is cancelled.
	//
	// A worker that reads context.Cause(ctx) and sees ErrJobCancelled should stop
	// and return. When it returns an error, the attempt is recorded as cancelled:
	// outcome cancelled, superseded, its error wrapped in ErrJobCancelled, no error
	// class. When it returns success, the attempt keeps its success, superseded. A
	// worker that ignores its context runs on as it does without the setting, and
	// its result is discarded. Off by default: then a cancel fences a running
	// attempt's result and leaves its worker running until it returns, which suits
	// a worker that cannot stop safely mid-step.
	CooperativeCancel bool
	// CancelOnLostClaim, when set, cancels an attempt's context with cause
	// ErrClaimLost when the heartbeat finds the attempt's claim gone: the lease
	// sweep reclaimed the job, or another runner claimed it. The renewal that finds
	// the claim gone fires it, so a worker hears within one heartbeat.
	//
	// It shortens the time two attempts of one job overlap, which the default
	// cannot: by default a lost claim stops renewal and logs, and the worker runs
	// to the end with its result discarded. Set it only for workers written to
	// stop safely mid-step; a worker interrupted between two side effects is a
	// failure mode of its own. A worker that reads context.Cause(ctx) and sees
	// ErrClaimLost should stop and return. The attempt's result is discarded
	// either way.
	//
	// With CooperativeCancel also set, a job found cancelled is cancelled with
	// ErrJobCancelled, as it is without this setting, and any other lost claim
	// with ErrClaimLost. It needs the heartbeat: NewRunner refuses it with a
	// negative HeartbeatInterval.
	//
	// A claim the worker ended itself, by completing its job in its own
	// transaction (CompleteTx) and committing, is not a lost claim: its context is
	// not cancelled.
	CancelOnLostClaim bool
	// PollInterval is the pause between empty polls.
	PollInterval time.Duration
	// MaxPollBackoff caps the delay between polls after consecutive failures.
	// Zero selects thirty seconds. The delay starts at PollInterval, doubles per
	// consecutive failure with jitter, and resets on the first success.
	//
	// It is floored at twice PollInterval. A ceiling the first rung already
	// reaches is a ladder with nothing to climb, and RunUntilIdle — which gives
	// up once the ladder saturates — would abandon its drain on a single blip.
	MaxPollBackoff time.Duration
	// Concurrency is the maximum number of jobs this Runner runs at once — its
	// pool size. The Runner claims to fill its free slots and dispatches each
	// job independently, so a slow job occupies one slot rather than stalling
	// the others. Zero, or less, is 1, on PostgreSQL and on SQLite.
	//
	// At 1 the Runner dispatches inline on its own loop goroutine: one job in
	// flight, sequential, no goroutine per job. Above 1 workers run beside each
	// other, so what they share must be safe for that.
	//
	// On SQLite the workers run side by side and the writes to the file take
	// turns: the Runner's claims, renewals and finalizes, and the workers' own. So
	// more slots help jobs that wait, on a request or a command, and jobs that
	// compute. They do little for jobs that mostly write to the same file.
	Concurrency int
	// ClaimBatchSize caps how many jobs one Dequeue asks for. Zero (the default)
	// claims exactly the number of free slots, which is right for almost every
	// deployment. Set it below Concurrency to smooth claim bursts across a fleet;
	// it is never raised above the free-slot count, since a claimed job the
	// Runner cannot start is a job leased and not running.
	ClaimBatchSize int
	// RetryBackoffBase is the base delay for the exponential retry backoff.
	// Optional; defaults to one second.
	RetryBackoffBase time.Duration
	// MaxRetryBackoff caps the exponential retry delay. Optional; defaults to one
	// minute.
	//
	// Size it against MaxAttempts: the backoff doubles from RetryBackoffBase each
	// attempt until it reaches this ceiling, then holds flat. A dependency whose
	// outages last hours is served poorly by the one-minute default — every
	// attempt past the first few fires a minute apart, so a 25-attempt budget is
	// spent in well under half an hour and the job fails permanently while the
	// dependency is still down. Raising the cap to, say, thirty minutes stretches
	// the same attempt budget across hours, matching the retry cadence to the
	// outage length. The cap only widens the spacing of the later rungs; it never
	// changes the first-attempt delay, which stays RetryBackoffBase.
	MaxRetryBackoff time.Duration
	// DefaultTimeout, when > 0, is the execution ceiling applied to every attempt
	// that specifies no timeout of its own (per-job InsertOpts.Timeout or per-kind
	// Timeouter). Optional; zero means no default timeout.
	DefaultTimeout time.Duration
	// Limiter, when set, admits work before it is claimed: the Runner consults it
	// on every poll and claims at most what it grants, so a job that cannot run yet
	// is never claimed, leased, or audited. Nil means unlimited. Setting it requires
	// Resource.
	Limiter Limiter
	// Resource names what this Runner's work consumes, for the Limiter. It is
	// required when Limiter is set: the gate runs before the claim, so the resource
	// must be knowable without inspecting a job.
	//
	// A Runner is therefore the unit of resource scoping. A host protecting several
	// downstreams runs one Runner per downstream — each with its own queue and its
	// own resource (NodeConfig.Runners is a slice) — rather than one Runner sorting
	// jobs by destination after claiming them. Work that only dispatches other work
	// runs ungated, or on a resource distinct from the one its children consume, so
	// a coordinator never holds the capacity its children need.
	Resource string
	// LimiterFailClosed controls behavior when the Limiter returns an error. The
	// zero value (fail-open) claims anyway and logs a warning, because a limiter
	// outage must not become a work outage. Set it true to treat the error as a
	// denial instead — the choice a host makes when the Limiter guards a hard
	// external quota exceeding which has consequences beyond latency.
	LimiterFailClosed bool
	// LimiterStarvationInterval bounds how long a gated Runner may go fully denied
	// while holding in-flight work on the same resource before it warns — the
	// heuristic for a coordinator sharing a gated runner with the children it
	// dispatches. Zero selects thirty seconds; a negative value disables the
	// warning. It has no effect without a Limiter.
	LimiterStarvationInterval time.Duration
	// Observer, when set, receives lifecycle events (claim/start/finish/retry) for
	// metrics or tracing. Optional; a nil Observer installs an internal no-op.
	Observer Observer
	// Middleware wraps every attempt of a registered kind, outermost first: the
	// first entry runs first and returns last, and the last one calls the
	// worker. NewRunner builds the chain once, and refuses a nil entry or one
	// that returns a nil AttemptFunc. Nil or empty calls the worker directly, at
	// no cost per attempt.
	//
	// The chain runs where the worker runs, so the worker's guarantees hold for
	// it:
	//   - after Observer.OnStart and the lease heartbeat's start, on a context
	//     that carries the job's request id, so a context derived from it keeps
	//     the id;
	//   - inside the cooperative-cancel and execution-timeout contexts, so a
	//     cancel reaches the middleware and a timeout covers it too;
	//   - inside the panic recovery, so a middleware's panic is recorded as a
	//     worker's is: an ordinary failed attempt, with its stack. A worker's own
	//     panic is recovered at the end of the chain first, so every middleware
	//     sees it as an error returned from next;
	//   - before the finalize, so OnFinish, OnRetry and OnSupersede fire after the
	//     whole chain has returned, and report what it returned.
	//
	// A job of a kind the Runner does not register runs no middleware, as it
	// fires no OnStart. The context a middleware passes on reaches the worker
	// only: the finalize, and the follow-ups it inserts, run on the Runner's own.
	//
	// An Observer watches; a middleware steers. The context it passes to next is
	// the worker's, and the result and error it returns are what the Runner
	// records. Attempt.Outcome tells it what that record will say.
	Middleware []Middleware
	// Logger is the base logger bound onto each Job. Optional.
	Logger *slog.Logger
	// CaptureLogs, when set, keeps the lines each worker logs through Job.Logger
	// in job_run_logs, per attempt, for ListRunLogs to read back. Nil captures
	// nothing.
	//
	// A line is captured when its level is at or above MinLevel: its message,
	// level, time, and the attributes the worker gave it or added with With and
	// WithGroup, encoded as slog's JSON handler encodes them. The attributes the
	// Runner binds onto Job.Logger (job_id, kind, queue, run_id, attempt,
	// max_attempts, and request_id) are left out, since the line is already
	// keyed by its attempt. The host's handler receives exactly the records it
	// receives without capture.
	//
	// An attempt keeps at most MaxLines lines and MaxBytes bytes. Once a line
	// would pass either bound, it and every later line are dropped and counted,
	// and the attempt's last write adds one line, "jobs: run log truncated", at
	// warn, with the attribute dropped_lines. Lines reach the database on the
	// lease heartbeat, after each renewal that holds the claim, and once after
	// the finalize; with HeartbeatInterval negative, or a Driver that issues no
	// lease token, they are all written after the finalize. A write that fails
	// is retried by the next one; the last one's failure is logged, and the
	// lines it held are lost. Lines a process held when it died are lost too.
	// They are deleted with their job's runs (DeleteFinishedJobsWithOptions,
	// PurgeJob).
	//
	// Run refuses to start, with ErrSchemaOutdated, on a database without
	// job_run_logs.
	CaptureLogs *RunLogCapture
	// Wakeups is the hub that wakes this Runner when work on its queues becomes
	// runnable: an idle Runner, waiting out PollInterval after an empty claim or
	// QueueStateRefresh with every queue paused, claims at once instead. A wake
	// during a claim cuts the next wait short, so none is lost between a claim
	// and the wait after it. A queue resume (ResumeQueue) also makes it read the
	// paused set again at once, and so does a wake from another process, which
	// a listening hub receives (WakeupsOpts.Listen), of a queue the Runner holds
	// paused: a resume there sends one. Backoffs are not cut short: not a
	// limiter's, and not a failing poll's, so a wake cannot hammer a database
	// that is failing.
	//
	// The same hub wakes the Runner's own follow-ups and continuations,
	// once each finalize commits; a hub on the context Run is given wins. Nil
	// leaves the Runner polling as it always has. See Wakeups.
	Wakeups *Wakeups
}

// LeaseRenewal describes one successful lease extension. It is what
// RunnerConfig.OnLeaseRenewed receives.
type LeaseRenewal struct {
	JobID   string
	RunID   string
	Kind    string
	Attempt int
	// LeaseToken is the claim this renewal extended.
	LeaseToken string
	// RenewedAt is when the renewal was applied; ExpiresAt is the lease's new
	// expiry. A host extending its own resource wants ExpiresAt, not an
	// interval — the runtime renews to an absolute time so a stalled heartbeat
	// cannot bank an ever-growing lease. With a built-in driver both are what the
	// job's row holds: on PostgreSQL the database's now() and that plus the lease,
	// on SQLite the runner's clock when the renewal got the file, and that plus the
	// lease. With a Driver of your own they are the runner's clock before the call.
	RenewedAt time.Time
	ExpiresAt time.Time
}

// Runner claims jobs from a Driver and dispatches them to registered workers.
type Runner struct {
	cfg        RunnerConfig
	executorID string
	// chain is RunnerConfig.Middleware composed around the worker call, built
	// once by NewRunner. It is nil without middleware, and then runWork calls
	// the worker directly.
	chain AttemptFunc
	// pool bounds how many dispatches run at once. It is built in NewRunner, not
	// in the dispatch loop, so every method that consults it is total: callable
	// before Run, concurrently with it, and after it returns — which is exactly
	// when a host wants InFlight for a drain warning. A pool created inside the
	// loop would leave Drain reporting "drained" in the window before the loop
	// assigned it.
	pool *pool
	// stopCh is closed by Stop, once. The loop checks it before claiming and every
	// wait inside the loop is derived from it.
	stopCh   chan struct{}
	stopOnce sync.Once
	// schemaChecked records that the startup schema probe ran and found every
	// column the run path writes, so a Runner reused across invocations probes once.
	schemaChecked atomic.Bool
	// queueState is the paused set the Runner last read, and when. Its zero
	// value is ready, which keeps a Runner built as a bare struct literal
	// working.
	queueState queueState
	// unknownKindsWarned maps each kind this Runner has warned it is deferring to
	// when it last warned (a time.Time), so a deploy's worth of deferrals logs one
	// line per kind rather than one per claim, and a later episode, a rollback
	// days after the deploy, warns again once the grace has passed. It holds at
	// most the kinds this Runner has claimed without registering: the handful a
	// deploy introduces. Its zero value is ready, which keeps a Runner built as a
	// bare struct literal working.
	unknownKindsWarned sync.Map
}

// NewRunner validates cfg and returns a Runner. A nil Driver selects the default
// one for DB's dialect, whose own refusals it returns: ErrSQLitePragma for a
// SQLite connection the driver cannot run on, and ErrUnsupportedDialect.
//
// A Runner outlives any transaction and begins its own on every claim and
// finalize, so cfg.DB must be able to begin one (a Beginner, such as a wrapped
// pool), and so must the executor a built-in Driver was built on: an executor
// on a transaction is refused with a *ValidationError naming DB, or Driver. A
// Driver of your own is not checked, unless it has an Unwrap method that leads to
// a built-in one (see Driver).
//
//nolint:gocognit,gocyclo // straight-line config validation and zero-value defaulting
func NewRunner(cfg RunnerConfig) (*Runner, error) {
	if cfg.DB == nil {
		return nil, errRunnerNeedsDB
	}
	cfg.DB = withSQLiteTimes(cfg.DB)
	if err := requireBeginner("DB", cfg.DB); err != nil {
		return nil, err
	}
	if cfg.Driver == nil {
		var err error
		if cfg.Driver, err = driverFor(cfg.DB); err != nil {
			return nil, err
		}
	}
	if err := requireDriverBeginner(cfg.Driver); err != nil {
		return nil, err
	}
	if cfg.Registry == nil {
		return nil, errRunnerNeedsRegistry
	}
	if len(cfg.Queues) == 0 {
		return nil, errRunnerNeedsQueue
	}
	if cfg.Limiter != nil && cfg.Resource == "" {
		return nil, errRunnerNeedsResource
	}
	if cfg.CooperativeCancel && cfg.HeartbeatInterval < 0 {
		return nil, errRunnerCooperativeCancelNeedsHeartbeat
	}
	if cfg.CancelOnLostClaim && cfg.HeartbeatInterval < 0 {
		return nil, errRunnerCancelOnLostClaimNeedsHeartbeat
	}
	chain, err := composeMiddleware(cfg.Middleware)
	if err != nil {
		return nil, err
	}

	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 1
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = defaultLeaseDuration
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.MaxPollBackoff <= 0 {
		cfg.MaxPollBackoff = defaultMaxPollBackoff
	}
	// expBackoff does not clamp on the first attempt, so a ceiling at or below
	// PollInterval would saturate the ladder on the very first failure — and
	// RunUntilIdle, whose give-up rule is saturation, would abandon a drain that
	// had budget left. Two intervals is the smallest ceiling with a rung to climb.
	if floor := 2 * cfg.PollInterval; cfg.MaxPollBackoff < floor {
		cfg.MaxPollBackoff = floor
	}
	if cfg.RetryBackoffBase <= 0 {
		cfg.RetryBackoffBase = defaultRetryBackoffBase
	}
	if cfg.MaxRetryBackoff <= 0 {
		cfg.MaxRetryBackoff = defaultMaxRetryBackoff
	}
	if cfg.Observer == nil {
		cfg.Observer = noopObserver{}
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	return &Runner{
		cfg:        cfg,
		executorID: executorIdentity(),
		chain:      chain,
		pool:       newPool(cfg.Concurrency),
		stopCh:     make(chan struct{}),
	}, nil
}

// --- stop and drain ----------------------------------------------------------

// Stop signals the dispatch loop to claim nothing further. It does not block, it
// is idempotent, and it is final — there is no restart.
//
// It bounds *when the next claim is issued*, not what happens to a claim already
// in flight. A batch that came back from Dequeue after Stop landed is already
// leased, so the Runner dispatches it rather than stranding it until the lease
// sweep reclaims it; Drain waits for that batch too.
//
// Run returns nil once the loop notices, because a requested stop is how Run is
// meant to end. RunUntilIdle returns ErrRunnerStopped, because it promised a
// drained queue and did not deliver one.
//
// Stop is safe before Run, concurrently with it, and after it returns.
//
// # A stopped Runner is spent
//
// There is no restart, and that has a consequence worth stating for a host whose
// process outlives one invocation — a Lambda on a warm container, a worker pool
// driven by an external scheduler. A Runner kept in a package variable and stopped
// once will, on every later invocation, return immediately having claimed nothing:
// no error, no log line, no work. Build a Runner per invocation instead. NewRunner
// does no I/O when it is given a Driver (without one, on SQLite, it reads the
// connection's pragmas), and the Registry, Driver, and database handle are all
// safe to share across them.
func (r *Runner) Stop() {
	r.stopOnce.Do(func() { close(r.stopCh) })
}

// Drain stops claiming and waits for in-flight jobs to finish, bounded by ctx.
//
// It returns nil when the pool is empty, or a *DrainTimeoutError naming the
// still-running count when ctx ends first — in which case those jobs keep their
// leases and are recovered by the lease sweep, exactly as they would be after a
// process kill.
//
// Drain does not cancel in-flight work. A worker that must be interrupted should
// respect the context it was given, and per-job timeouts already exist; Drain's
// contract is "no new claims, then wait", which is what makes a rolling deploy
// lose no work.
//
// Like Stop, it is safe before Run, concurrently with it, and after it returns.
func (r *Runner) Drain(ctx context.Context) error {
	r.Stop()
	if err := r.pool.waitIdle(ctx); err != nil {
		return &DrainTimeoutError{InFlight: r.pool.inFlight(), Err: err}
	}
	return nil
}

// InFlight reports how many jobs this Runner is executing right now.
func (r *Runner) InFlight() int { return r.pool.inFlight() }

// stopping reports whether Stop has been called. A nil stopCh — a Runner built as
// a bare struct literal rather than through NewRunner, which some unit tests do
// for the pure helpers — reads as "not stopping" rather than blocking, because a
// receive on a nil channel falls through to the default arm.
func (r *Runner) stopping() bool {
	select {
	case <-r.stopCh:
		return true
	default:
		return false
	}
}

// loopContext derives the context backing every *wait* inside the dispatch loop:
// the slot reservation, the poll sleep, the backoff sleep, the drain wait. It
// ends when ctx does or when Stop is called.
//
// Dequeue, dispatch, and pendingCount deliberately take the caller's ctx instead.
// Stop must not cancel work already running — that is Drain's whole contract —
// and it must not cancel a Dequeue mid-transaction, whose claim is nearly done.
// WrapSQL keeps the connection of a cancelled SQLite transaction, but an adapter
// that begins with database/sql's BeginTx loses it, and a one-connection :memory:
// database with it.
func (r *Runner) loopContext(ctx context.Context) (context.Context, context.CancelFunc) {
	loopCtx, cancel := context.WithCancel(ctx)
	watching := make(chan struct{})
	go func() {
		defer close(watching)
		select {
		case <-r.stopCh:
			cancel()
		case <-loopCtx.Done():
		}
	}()
	return loopCtx, func() {
		cancel()
		<-watching
	}
}

// stopResult is what the loop returns when Stop ended it.
func (r *Runner) stopResult(untilIdle bool) error {
	if untilIdle {
		return ErrRunnerStopped
	}
	return nil
}

// ended names why a wait inside the loop was cut short — the caller's context, or
// Stop — and returns what the loop should report for it.
func (r *Runner) ended(ctx context.Context, untilIdle bool) error {
	if err := ctx.Err(); err != nil {
		return r.stopped(untilIdle, err)
	}
	return r.stopResult(untilIdle)
}

// --- worker pool -------------------------------------------------------------

// pool bounds how many dispatches run at once and broadcasts when it is empty.
//
// It is a counting semaphore, not a goroutine pool: each dispatch runs on its
// own goroutine and releases its slot on completion, so a slot's lifetime is
// exactly one job's lifetime and a slow job holds one slot rather than the loop.
//
// # Reserve before claiming
//
// The load-bearing choice is that the loop takes its slots *before* issuing
// Dequeue, so a claimed job always has somewhere to run. A claimed job is
// leased, and a leased job the runner has not started is a lease burning in a
// queue. held therefore counts the claim window as well as the running jobs.
//
// # Why there is no sync.WaitGroup
//
// Drain calls the wait from a different goroutine than the loop that starts
// jobs, so a wg.Add with the counter at zero can race a wg.Wait — documented
// misuse that lets Wait return early, which for Drain means reporting a clean
// drain while a job is still running. The close-and-replace idle channel
// releases any number of concurrent waiters from one close, under the same
// mutex that decrements the counter.
type pool struct {
	// size is the pool's configured size. inline is set when size is 1, which
	// makes start run its function on the caller's goroutine.
	size   int
	inline bool

	mu sync.Mutex
	// limit is how many slots the pool lends: size, or less while a queue's
	// concurrency cap is in force (setLimit).
	limit int
	// held counts outstanding reservations: the claim window plus the running
	// jobs. running counts the dispatches actually executing.
	held    int
	running int
	// idle is closed while held is zero and replaced when held rises from zero.
	// It keys on held rather than running so a waiter cannot slip through the
	// window between Dequeue returning a batch and the first start.
	idle chan struct{}
	// freed is closed and replaced each time held drops, waking every waiter in
	// reserve at once.
	//
	// A capacity-1 nudge channel is *almost* right and is wrong in a way that only
	// shows up under a second waiter: two releases racing one unconsumed token
	// drop the second send, and a waiter is then stranded next to a free slot until
	// some later release happens to wake it. Only the dispatch loop reserves today,
	// so that is unreachable — but the next change to this loop should not have to
	// know that.
	freed chan struct{}
	errs  errCollector
}

// newPool builds a pool of the given size, initially idle. A size below 1 is
// treated as 1, matching the config's own defaulting.
func newPool(limit int) *pool {
	if limit < 1 {
		limit = 1
	}
	p := &pool{
		size:   limit,
		inline: limit == 1,
		limit:  limit,
		idle:   make(chan struct{}),
		freed:  make(chan struct{}),
	}
	close(p.idle)
	return p
}

// setLimit sets how many slots the pool lends from now, clamped to between 1
// and its size, so a cap never raises it past the configured Concurrency. It
// changes no reservation: lowered, reserve takes no slot until fewer are held
// than the new limit, so running jobs finish; raised, it wakes every waiter in
// reserve, as a release does.
func (p *pool) setLimit(n int) {
	n = min(max(n, 1), p.size)
	p.mu.Lock()
	defer p.mu.Unlock()
	if n == p.limit {
		return
	}
	raised := n > p.limit
	p.limit = n
	if raised {
		close(p.freed)
		p.freed = make(chan struct{})
	}
}

// reserve takes between 1 and want slots, blocking until at least one is free or
// ctx ends, and reports how many it took. The caller owns every slot it returns
// and must pass each one to start or hand it back with release.
func (p *pool) reserve(ctx context.Context, want int) (int, error) {
	if want < 1 {
		want = 1
	}
	for {
		p.mu.Lock()
		if free := p.limit - p.held; free > 0 {
			n := min(want, free)
			p.admitLocked(n)
			p.mu.Unlock()
			return n, nil
		}
		// Snapshotted under the mutex that replaces it, so a release landing between
		// here and the select closes the channel this waiter is about to wait on
		// rather than one it has already stopped watching.
		freed := p.freed
		p.mu.Unlock()

		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-freed:
		}
	}
}

// admit takes n slots unconditionally, past the limit if need be. It is the
// escape hatch for a Driver that serves more jobs than the limit it was given:
// those jobs are leased and must run, and starting a dispatch the pool has not
// accounted for would let a Drain report empty while it is still executing.
func (p *pool) admit(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.admitLocked(n)
}

// admitLocked records n reservations. The caller holds mu.
func (p *pool) admitLocked(n int) {
	if p.held == 0 {
		p.idle = make(chan struct{})
	}
	p.held += n
}

// release hands n unused reservations back and wakes every waiter in reserve.
func (p *pool) release(n int) {
	if n <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	n = min(n, p.held)
	if n == 0 {
		return
	}
	p.held -= n
	close(p.freed)
	p.freed = make(chan struct{})
	if p.held == 0 {
		close(p.idle)
	}
}

// start runs fn against one reservation the caller already holds, collecting its
// error and releasing the slot when it returns.
//
// At limit 1 it runs fn on the calling goroutine: no goroutine, no channel
// handoff, and a dispatch error deposited before the caller reads the collector.
// It still takes the slot and counts the job, because Drain has to be correct at
// the concurrency most deployments actually run.
func (p *pool) start(fn func() error) {
	p.mu.Lock()
	p.running++
	p.mu.Unlock()

	run := func() {
		defer func() {
			p.mu.Lock()
			p.running--
			p.mu.Unlock()
			p.release(1)
		}()
		p.errs.add(fn())
	}

	if p.inline {
		run()
		return
	}
	go run()
}

// waitIdle blocks until the pool holds nothing — no reservation and no running
// job — or ctx ends, in which case it returns ctx's error.
func (p *pool) waitIdle(ctx context.Context) error {
	p.mu.Lock()
	idle := p.idle
	p.mu.Unlock()

	select {
	case <-idle:
		return nil
	default:
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// inFlight reports how many dispatches are executing. It reports running rather
// than held so a drain warning names actual jobs, not a claim window.
func (p *pool) inFlight() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.running
}

// takeErr returns the dispatch errors collected since the last call, joined, and
// clears them.
func (p *pool) takeErr() error { return p.errs.take() }

// errCollector accumulates dispatch errors from the pool's goroutines. It
// replaces the errors.Join over one batch: with independent slots there is no
// batch to scope the aggregation to, so errors are collected as they land and
// drained by whoever asks.
type errCollector struct {
	mu   sync.Mutex
	errs []error
}

// add records one non-nil error.
func (c *errCollector) add(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.errs = append(c.errs, err)
}

// take joins and clears what has been collected, returning nil when nothing has.
func (c *errCollector) take() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.errs) == 0 {
		return nil
	}
	joined := errors.Join(c.errs...)
	c.errs = nil
	return joined
}

// Run drives the dispatch loop until ctx is cancelled.
//
// On SQLite it first rewrites in UTC any time the database holds in another zone
// (NormalizeRunTimestamps), once per process and database handle, and claims
// nothing until that has succeeded: a failure is logged and retried like a failed
// poll, up to MaxPollBackoff apart. RunUntilIdle does the same, and gives up as it
// does on a failed poll.
func (r *Runner) Run(ctx context.Context) error { return r.run(ctx, false) }

// RunUntilIdle drives the dispatch loop until every job has reached a terminal
// state, then returns. It is for a bounded process that drains the queue and
// exits: it waits in real time for each retry and each job scheduled for later.
// A test runs its jobs with flywheeltest.New instead, one at a time.
//
// A job of a kind this Runner does not register is not terminal until
// RunnerConfig.UnknownKindGrace has passed since its enqueue: it is deferred,
// not discarded, for a runner that does register it. A queue holding one keeps
// RunUntilIdle polling that long, fifteen minutes at the default. The window is
// measured by the runtime's clock: the context's when it carries one, else the
// database's on PostgreSQL and the process's on SQLite.
func (r *Runner) RunUntilIdle(ctx context.Context) error { return r.run(ctx, true) }

// run is the dispatch loop both entry points share. The untilIdle flag selects
// between the two contracts that differ only in how the loop ends and how a poll
// failure is treated:
//
//   - Run polls forever. A poll failure is logged and the loop carries on.
//   - RunUntilIdle stops the moment nothing is claimable and no job is in a
//     non-terminal state. A poll failure is returned to the caller.
//
// Each iteration reserves at most the free-slot count, claims into those
// reservations, and dispatches every claimed job into the pool without waiting
// for it. A slow job therefore holds one slot, not the loop: the remaining slots
// keep claiming.
//
// beforeClaim repeats what it does before a claim, for StepRunner: a change to one
// belongs in the other.
func (r *Runner) run(ctx context.Context, untilIdle bool) error {
	if err := r.checkSchema(ctx); err != nil {
		return err
	}
	loopCtx, endLoop := r.loopContext(ctx)
	defer endLoop()

	// Every dispatch this invocation started is finished before it returns, so a
	// Runner reused for a second invocation starts from an empty pool. The wait is
	// unbounded and on a context of its own: Stop and a host cancel both mean
	// "stop claiming", never "abandon a running job".
	defer func() { _ = r.pool.waitIdle(context.WithoutCancel(ctx)) }()

	// A wake of any of the Runner's queues ends an idle wait early. Without a
	// hub the subscription is nil, its channel is nil, and every wait runs its
	// full length.
	wakes := r.cfg.Wakeups.subscribe(r.cfg.Queues)
	defer wakes.cancel()

	var backoff pollBackoff
	var starvation starvationTracker
	utc := false
	for {
		if err := ctx.Err(); err != nil {
			return r.stopped(untilIdle, err)
		}
		if r.stopping() {
			return r.stopResult(untilIdle)
		}

		// On SQLite nothing is claimed until every stored time is in UTC, or a job
		// due hours from now could sort as due. A failure is a failed poll, on the
		// same ladder.
		if !utc {
			if err := ensureUTCTimes(ctx, loopCtx, r.cfg.DB, r.cfg.Logger); err != nil {
				if loopCtx.Err() != nil {
					return r.ended(ctx, untilIdle)
				}
				if stop := r.onPollError(ctx, loopCtx, &backoff, untilIdle, err); stop != nil {
					return stop
				}
				continue
			}
			utc = true
			backoff.reset()
		}

		// The channel is taken before the claim: a wake that lands while the
		// claim runs, after it missed the job, closes this channel and ends the
		// wait that follows at once.
		// A queue resumed here, or a wake from another process of a queue the
		// Runner holds paused, which a resume there may have sent, makes it read
		// its paused set again now rather than at its refresh.
		woken := wakes.channel()
		resumed, remote := wakes.takeResumed(), wakes.takeRemote()
		if resumed || r.pausedAmong(remote) {
			r.expireQueueState()
		}

		// The paused set comes first, before a slot or a permit is taken: a
		// Runner whose every queue is paused holds neither, and its iteration is
		// an empty claim that reached no database, which waits for the next
		// refresh — and for RunUntilIdle, ends it when nothing is pending.
		queues := r.claimable(ctx)
		if len(queues) == 0 {
			if done, err := r.idle(ctx, loopCtx, &backoff, untilIdle, r.untilQueueStateRefresh(), woken); done {
				return err
			}
			continue
		}

		reserved, err := r.reserveSlots(loopCtx)
		if err != nil {
			return r.ended(ctx, untilIdle)
		}
		if reserved == 0 {
			// Every slot stayed busy until the queue state was due: read it before
			// waiting again, so a cap set meanwhile applies before the next claim.
			continue
		}
		// Stop may have landed while the reservation waited for a slot. Checking
		// again here is what keeps "Stop bounds when the next claim is issued" true
		// for a loop that was parked in a full pool.
		if r.stopping() {
			r.pool.release(reserved)
			return r.stopResult(untilIdle)
		}

		// The pre-claim gate. admit consults the Limiter against the slots already
		// held and hands back the ones a grant does not cover, so a denial or a
		// limiter outage never strands a reservation in pool.held.
		adm := r.admit(ctx, reserved)
		switch adm.action {
		case admitPark:
			// No capacity: the grant was zero. Note the denial for the starvation
			// heuristic, drain any error a running job left, then wait out the
			// limiter's own retry hint before asking again.
			starvation.denied(ctx, r)
			if stop := r.drainDispatchErr(ctx, untilIdle); stop != nil {
				return stop
			}
			if err := r.sleep(loopCtx, adm.wait); err != nil {
				return r.ended(ctx, untilIdle)
			}
			continue
		case admitPollErr:
			// A dead limiter is a poll failure, taken on the same ladder Run backs
			// off on forever and RunUntilIdle gives up on — so a deadline-less drain
			// cannot park here indefinitely, as a plain limiter backoff would.
			if stop := r.drainDispatchErr(ctx, untilIdle); stop != nil {
				return stop
			}
			if stop := r.onPollError(ctx, loopCtx, &backoff, untilIdle, adm.err); stop != nil {
				return stop
			}
			continue
		}
		// A claim got through (a grant, or fail-open/no-limiter): the runner is making
		// progress, so any starvation streak is over.
		starvation.granted()

		claimed, claimErr := r.claimAndDispatch(ctx, queues, adm.toClaim, adm.grant)
		if stop := r.drainDispatchErr(ctx, untilIdle); stop != nil {
			return stop
		}
		if claimErr != nil {
			if stop := r.onPollError(ctx, loopCtx, &backoff, untilIdle, claimErr); stop != nil {
				return stop
			}
			continue
		}
		if claimed > 0 {
			backoff.reset()
			continue
		}
		if done, err := r.idle(ctx, loopCtx, &backoff, untilIdle, r.cfg.PollInterval, woken); done {
			return err
		}
	}
}

// idle ends an iteration that claimed nothing — an empty claim, or a Runner
// whose every queue is paused — and reports whether the loop is done, with the
// error run returns (nil when RunUntilIdle found nothing pending). Otherwise it
// waits out wait before the next iteration, or until woken closes: a wake of
// one of the Runner's queues since the iteration began.
func (r *Runner) idle(
	ctx, loopCtx context.Context, backoff *pollBackoff, untilIdle bool, wait time.Duration, woken <-chan struct{},
) (bool, error) {
	// An empty claim reached the database, but for RunUntilIdle the iteration
	// is not over: the pending count is part of the same poll. Resetting the
	// ladder here instead of after the count would mean a queue that is always
	// empty and a count that always fails never climb a rung — the ladder would
	// reset on every claim and the loop would spin forever.
	if !untilIdle {
		backoff.reset()
	} else {
		// "No job is in a non-terminal state" includes this runner's
		// own in-flight jobs, and with independent slots the claim going empty
		// no longer implies the pool is empty. Waiting for it here makes the
		// guarantee hold by construction rather than by the accident that
		// 'running' happens to be one of nonTerminalStates — and it also pins
		// down the narrower window where a worker body has returned but its
		// Finalize has not committed.
		//
		// It costs nothing in the common case: the pool is already empty.
		if waitErr := r.pool.waitIdle(loopCtx); waitErr != nil {
			return true, r.ended(ctx, untilIdle)
		}
		if dispatchErr := r.pool.takeErr(); dispatchErr != nil {
			return true, dispatchErr
		}

		// The count hits the same database the claim does, so a blip on it is as
		// transient as a blip on the claim and takes the same ladder.
		pending, countErr := r.pendingCount(ctx)
		if countErr != nil {
			if stop := r.onPollError(ctx, loopCtx, backoff, untilIdle, countErr); stop != nil {
				return true, stop
			}
			return false, nil
		}
		backoff.reset()
		if pending == 0 {
			return true, nil
		}
		// Jobs remain but none are claimable yet (retry/snooze backoff, or a
		// paused queue); wait and poll again.
	}

	if err := r.sleepUnlessWoken(loopCtx, wait, woken); err != nil {
		return true, r.ended(ctx, untilIdle)
	}
	return false, nil
}

// checkSchema runs the startup schema probe over the tables the run path writes,
// once per Runner: jobs and job_runs, which the claim, the stub insert, and the
// finalize update write, and job_run_finishes, which every finalize logs to in
// the same transaction; unless QueueStateRefresh is negative, job_queues, whose
// paused set and concurrency caps every iteration reads before it claims; with
// CaptureLogs set, job_run_logs, which every attempt's captured lines are
// written to; and, when the Limiter is a DBLimiter, limiter_buckets with its
// overrides, on the limiter's own handle, since every Acquire reads them. A
// database missing any
// of them fails the run before anything is claimed: claiming first would lease
// a job, fail its stub insert or its finalize, and leave the lease sweep to
// reclaim the same jobs forever; and a limiter whose every Acquire fails would
// either claim nothing or, failing open, claim past its limit. A probe that
// cannot reach the database is not a verdict and is retried on the next run —
// see probeSchema.
func (r *Runner) checkSchema(ctx context.Context) error {
	if r.schemaChecked.Load() {
		return nil
	}
	tables := runPathTables()
	if r.cfg.QueueStateRefresh >= 0 {
		tables = append(tables, "job_queues")
	}
	if r.cfg.CaptureLogs != nil {
		tables = append(tables, "job_run_logs")
	}
	checked, err := probeSchema(ctx, r.cfg.DB, tables...)
	if err != nil {
		return fmt.Errorf("jobs: runner schema check: %w", err)
	}
	if limiter, ok := r.cfg.Limiter.(*DBLimiter); ok {
		limiterChecked, err := probeSchema(ctx, limiter.db, "limiter_buckets")
		if err != nil {
			return fmt.Errorf("jobs: runner schema check: %w", err)
		}
		checked = checked && limiterChecked
	}
	if checked {
		r.schemaChecked.Store(true)
	}
	return nil
}

// sleep waits d out, reporting ctx's error when the wait was cut short.
func (r *Runner) sleep(ctx context.Context, d time.Duration) error {
	return r.sleepUnlessWoken(ctx, d, nil)
}

// sleepUnlessWoken is sleep that also ends, with no error, when woken closes. A
// nil woken never closes.
func (r *Runner) sleepUnlessWoken(ctx context.Context, d time.Duration, woken <-chan struct{}) error {
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	case <-woken:
		return nil
	}
}

// pollBackoff is one dispatch loop's poll-failure ladder.
//
// It is loop-local rather than a Runner field on purpose: two invocations of the
// loop have independent ladders, and a field would be shared state for the drain
// path to reach into for no reason.
type pollBackoff struct{ failures int }

// reset clears the ladder, which a successful poll does immediately.
func (b *pollBackoff) reset() { b.failures = 0 }

// next records one failure and reports how long to wait, plus whether the ladder
// has reached its ceiling.
//
// Saturation is computed from the un-jittered rung, so it is a property of the
// failure count alone: the ladder saturates on failure ceil(log2(maxDelay/base))
// + 1, deterministically. That is what lets RunUntilIdle give up after a fixed
// number of attempts rather than depending on a deadline it may not have.
func (b *pollBackoff) next(base, maxDelay time.Duration) (time.Duration, bool) {
	b.failures++
	rung := expBackoff(base, maxDelay, b.failures)
	return jittered(rung), rung >= maxDelay
}

// onPollError applies the ladder for one failed poll and reports the error the
// loop must stop with, or nil to carry on.
//
// One log line per failed attempt, and attempts are ladder-spaced, so the log
// rate follows the backoff rather than the poll interval — a decaying
// trickle during a sustained outage instead of ten lines a second per runner,
// with no rate limiter to get wrong.
//
// Run never gives up: it backs off forever at the ceiling, because being there
// when the database returns is the whole job. RunUntilIdle gives up on the first
// failure whose ladder rung reaches MaxPollBackoff — bounded by the
// ladder, not by the context, because its callers include harnesses that pass a
// context with no deadline at all, and a context-only bound would hang them.
//
// A wait cut short returns nil, leaving the loop's own top-of-iteration checks to
// own the exit.
func (r *Runner) onPollError(
	ctx, loopCtx context.Context, b *pollBackoff, untilIdle bool, err error,
) error {
	delay, saturated := b.next(r.cfg.PollInterval, r.cfg.MaxPollBackoff)
	r.cfg.Logger.ErrorContext(
		ctx, "jobs: poll failed",
		"error", err,
		"consecutive_failures", b.failures,
		"backoff", delay.String(),
	)
	if untilIdle && saturated {
		return fmt.Errorf("jobs: run-until-idle: poll failed %d consecutive times: %w", b.failures, err)
	}
	_ = r.sleep(loopCtx, delay)
	return nil
}

// starvationInterval resolves the starvation-warning threshold: an explicit
// positive value as given, a negative one as disabled, and zero as the default.
func (r *Runner) starvationInterval() time.Duration {
	switch {
	case r.cfg.LimiterStarvationInterval < 0:
		return 0
	case r.cfg.LimiterStarvationInterval > 0:
		return r.cfg.LimiterStarvationInterval
	}
	return defaultLimiterStarvationInterval
}

// unknownKindGrace resolves the deferral window for a job of an unregistered
// kind: an explicit positive value as given, a negative one as disabled, and
// zero as the default.
func (r *Runner) unknownKindGrace() time.Duration {
	switch {
	case r.cfg.UnknownKindGrace < 0:
		return 0
	case r.cfg.UnknownKindGrace > 0:
		return r.cfg.UnknownKindGrace
	}
	return defaultUnknownKindGrace
}

// unknownKindDeferral decides what a Runner does with a claimed job of a kind it
// does not register, on the job's attempt-th claim: defer it by the returned
// delay (true) while it is younger than grace, or discard it (false) once it is
// not, when the grace is disabled, or when createdAt is zero and there is no
// anchor to bound the deferral.
//
// The delay is the deferral's own ladder for the attempt (unknownKindDeferralBase
// doubling per attempt, capped at maxUnknownKindDeferral), capped again at the
// time left in the window, so the last deferral lands on the window's edge and
// the job is decided on the claim after it rather than a rung later. It takes no
// host setting and no jitter, so the write cost of a job no runner registers is
// the same in every deployment. An enqueue time ahead of now (clock skew between
// the producer and this runner) counts as age zero, so no delay exceeds grace.
func unknownKindDeferral(createdAt, now time.Time, attempt int, grace time.Duration) (time.Duration, bool) {
	if grace <= 0 || createdAt.IsZero() {
		return 0, false
	}
	age := max(now.Sub(createdAt), 0)
	remaining := grace - age
	if remaining <= 0 {
		return 0, false
	}
	return min(expBackoff(unknownKindDeferralBase, maxUnknownKindDeferral, attempt), remaining), true
}

// starvationTracker is one dispatch loop's coordinator-deadlock heuristic. It is
// loop-local, like pollBackoff: a field would be shared state the drain path could
// reach into for no reason.
//
// It watches for the misconfiguration the resource-per-runner design otherwise
// prevents structurally — coordinators and the children they dispatch on one gated
// runner sharing a resource, where the coordinators fill every permit and the
// children can never acquire one, so the queue looks busy and does no work. It is
// a heuristic, not a proof: it fires when the limiter has denied every
// claim for a threshold while this runner holds in-flight jobs on the same
// resource, which is that shape's signature.
type starvationTracker struct {
	// firstDeniedAt is when the current unbroken run of denials began; zero when
	// the last admission was a grant. lastWarnedAt rate-limits the warning to one
	// per threshold across a sustained spell.
	firstDeniedAt time.Time
	lastWarnedAt  time.Time
}

// granted clears the denial streak: a claim got through, so the runner is making
// progress and any prior starvation spell is over.
func (s *starvationTracker) granted() {
	s.firstDeniedAt = time.Time{}
	s.lastWarnedAt = time.Time{}
}

// denied records one zero grant and warns when the streak has outlasted the
// threshold while in-flight work holds the resource. A denial with nothing in
// flight is not starvation — there is no coordinator holding a permit — so it
// resets the streak rather than accumulating toward a false warning.
func (s *starvationTracker) denied(ctx context.Context, r *Runner) {
	threshold := r.starvationInterval()
	if threshold <= 0 {
		return
	}
	inFlight := r.pool.inFlight()
	if inFlight <= 0 {
		s.firstDeniedAt = time.Time{}
		return
	}
	now := processNow(ctx)
	if s.firstDeniedAt.IsZero() {
		s.firstDeniedAt = now
		return
	}
	if now.Sub(s.firstDeniedAt) <= threshold {
		return
	}
	if !s.lastWarnedAt.IsZero() && now.Sub(s.lastWarnedAt) < threshold {
		return
	}
	s.lastWarnedAt = now
	r.cfg.Logger.WarnContext(ctx,
		"jobs: gated runner may be starved; the limiter has denied every claim while jobs are in flight on the same resource",
		slog.String("resource", r.cfg.Resource),
		slog.Int("in_flight", inFlight),
		slog.Duration("denied_for", now.Sub(s.firstDeniedAt)),
	)
}

// stopped wraps the reason the loop ended, naming which entry point ended.
func (r *Runner) stopped(untilIdle bool, err error) error {
	if untilIdle {
		return fmt.Errorf("jobs: run-until-idle stopped: %w", err)
	}
	return fmt.Errorf("jobs: runner stopped: %w", err)
}

// pendingCount reports how many jobs are still in a non-terminal state, leaving
// soft-deleted jobs out. It is one count on the executor over RunnerConfig.DB:
//
//	SELECT count(*) FROM jobs WHERE state IN ($1,…) AND deleted_at IS NULL
func (r *Runner) pendingCount(ctx context.Context) (int64, error) {
	ex := withSQLiteTimes(r.cfg.DB)
	var a sqlArgs
	var count int64
	if err := ex.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE state IN "+a.bindList(nonTerminalStates)+
		" AND deleted_at IS NULL", a.vals...).Scan(&count); err != nil {
		return 0, fmt.Errorf("jobs: count pending: %w", err)
	}
	return count, nil
}

// reserveSlots takes the slots the loop's next claim may fill, waiting for a
// free one. With the queue-state refresh on, it waits no longer than until the
// next refresh is due and then reports zero slots and no error, so the loop
// reads the queue state again: without the bound, a Runner whose every slot is
// busy would read a cap set meanwhile only after its next job finished, and
// claim once more before it did. A free slot is taken at once, whatever the
// bound. With the refresh off it waits as long as it takes.
func (r *Runner) reserveSlots(ctx context.Context) (int, error) {
	if r.queueStateRefresh() <= 0 {
		return r.pool.reserve(ctx, r.claimLimit())
	}
	waitCtx, cancel := context.WithTimeout(ctx, r.untilQueueStateRefresh())
	defer cancel()
	n, err := r.pool.reserve(waitCtx, r.claimLimit())
	if err != nil && ctx.Err() == nil {
		return 0, nil
	}
	return n, err
}

// claimLimit is the largest batch one Dequeue may ask for, before the free-slot
// count reserve applies on top. ClaimBatchSize can only lower it: raising it
// above the pool size would claim a job the Runner has no slot to start, and a
// claimed job the Runner has not started is a lease burning in a queue.
func (r *Runner) claimLimit() int {
	if r.cfg.ClaimBatchSize > 0 && r.cfg.ClaimBatchSize < r.cfg.Concurrency {
		return r.cfg.ClaimBatchSize
	}
	return r.cfg.Concurrency
}

// admitAction is what the pre-claim gate decided for one iteration.
type admitAction int

const (
	// admitProceed claims admission.toClaim jobs against admission.grant. It is
	// also the no-limiter and the fail-open outcome, both of which claim the whole
	// reservation holding no permits (a zero grant).
	admitProceed admitAction = iota
	// admitPark means the grant was zero: park admission.wait, then poll again.
	admitPark
	// admitPollErr means the Limiter failed under fail-closed: route admission.err
	// through the poll-error ladder, then poll again.
	admitPollErr
)

// admission is the pre-claim gate's decision for one iteration.
type admission struct {
	action  admitAction
	toClaim int
	grant   Grant
	wait    time.Duration
	err     error
}

// admit consults the Limiter for the reservation the loop already holds and
// returns what to do with it, having handed back every pool slot the decision
// does not use so pool.held never strands a reservation behind a denial.
//
// Acquire runs on ctx, not the loop context: Stop must not cancel a limiter's
// database transaction mid-flight, exactly as it must not cancel a Dequeue. The
// grant is acquired against ctx so it is honored regardless of Stop; the loop
// sleeps on the loop context so Stop still ends a park promptly.
//
// The four outcomes and their pool accounting:
//
//   - no Limiter, or fail-open on error: proceed with the whole reservation and a
//     zero grant, so claimAndDispatch attaches no permit to any job.
//   - fail-closed on error: release the whole reservation, route the error through
//     the poll-error ladder.
//   - zero grant: release the whole reservation, park on the retry hint.
//   - partial or full grant: release the pool slots the grant did not cover, claim
//     the rest against the grant.
func (r *Runner) admit(ctx context.Context, reserved int) admission {
	if r.cfg.Limiter == nil {
		return admission{action: admitProceed, toClaim: reserved}
	}
	g, err := r.cfg.Limiter.Acquire(ctx, r.cfg.Resource, reserved)
	switch {
	case err != nil && r.limiterFailOpen():
		r.cfg.Logger.WarnContext(ctx, "jobs: limiter failed; admitting anyway",
			slog.String("resource", r.cfg.Resource), slog.Any("error", err))
		return admission{action: admitProceed, toClaim: reserved}
	case err != nil:
		r.pool.release(reserved)
		return admission{action: admitPollErr, err: err}
	case g.N <= 0:
		r.pool.release(reserved)
		return admission{action: admitPark, wait: orDuration(g.RetryAfter, r.cfg.PollInterval)}
	default:
		// A conforming Limiter never grants more than asked, so toClaim is g.N; the
		// min guards a misbehaving one from claiming past the pool. The surplus pool
		// slots are released now; surplus permits (only a misbehaving limiter grants
		// any) are released by claimAndDispatch as the claim's unused remainder.
		toClaim := min(reserved, g.N)
		if surplus := reserved - toClaim; surplus > 0 {
			r.pool.release(surplus)
		}
		return admission{action: admitProceed, toClaim: toClaim, grant: g}
	}
}

// limiterFailOpen reports whether a limiter error is bypassed rather than treated
// as a denial. The config field is inverted — its zero value is fail-open, the
// documented default — so no defaulting code is needed.
func (r *Runner) limiterFailOpen() bool { return !r.cfg.LimiterFailClosed }

// drainDispatchErr takes any per-job errors the pool has collected and either
// returns the first for RunUntilIdle to fail on, or logs them for Run and returns
// nil. It is factored out of the loop so the gate's park paths drain in-flight
// errors on the same terms the claim path does.
func (r *Runner) drainDispatchErr(ctx context.Context, untilIdle bool) error {
	dispatchErr := r.pool.takeErr()
	if dispatchErr == nil {
		return nil
	}
	if untilIdle {
		return dispatchErr
	}
	r.cfg.Logger.ErrorContext(ctx, "jobs: dispatch failed", "error", dispatchErr)
	return nil
}

// releasePermits hands n of a grant's permits back to the Limiter, on a context
// detached from cancellation so a drain that cancels the worker still returns the
// permit rather than leaking it to the limiter's TTL. It is a no-op without a
// Limiter or for a non-positive n, so the nil-limiter and zero-grant paths call it
// unconditionally.
func (r *Runner) releasePermits(ctx context.Context, grant Grant, n int) {
	if r.cfg.Limiter == nil || n <= 0 {
		return
	}
	r.cfg.Limiter.Release(context.WithoutCancel(ctx), Grant{
		Resource: grant.Resource, N: n, Token: grant.Token, ExpiresAt: grant.ExpiresAt,
	})
}

// claimAndDispatch claims into reserved slots and starts every claimed job in
// the pool without waiting for any of it, returning how many were claimed.
//
// Its error is the Dequeue error and nothing else: per-job errors land in the
// pool's collector, where the loop drains them separately. That keeps a poll
// failure — which feeds the backoff ladder and, for RunUntilIdle, the give-up
// rule — distinct from a job that failed to finalize.
//
// Every reservation the claim does not use is released here, so a short claim
// frees its slots immediately rather than at the end of the iteration. Grant
// permits are released in the same lockstep: grant.N were acquired, and grant.N
// are released across this function — the unused remainder up front, then one per
// dispatched job when it finishes. A job dispatched past grant.N (a Driver that
// over-served the reservation, holding no permit) gets a no-op releaser.
func (r *Runner) claimAndDispatch(ctx context.Context, queues []string, reserved int, grant Grant) (int, error) {
	if len(queues) == 0 {
		r.pool.release(reserved)
		r.releasePermits(ctx, grant, grant.N)
		return 0, nil
	}
	claimStart := processNow(ctx)
	batch, err := r.cfg.Driver.Dequeue(
		ctx, queues, r.cfg.ExecutorClass, r.cfg.ClaimAnyClass, reserved, r.cfg.LeaseDuration,
	)
	claimDuration := processNow(ctx).Sub(claimStart)
	if err != nil {
		r.pool.release(reserved)
		r.releasePermits(ctx, grant, grant.N)
		return 0, err
	}
	if len(batch) == 0 {
		r.pool.release(reserved)
		r.releasePermits(ctx, grant, grant.N)
		return 0, nil
	}

	switch {
	case len(batch) < reserved:
		r.pool.release(reserved - len(batch))
	case len(batch) > reserved:
		// A Driver that served past its limit still handed back leased jobs. They
		// run, and the pool accounts for them, because a dispatch the pool has not
		// counted is one Drain would report as finished.
		r.pool.admit(len(batch) - reserved)
	}
	// Permits the claim did not use: grant.N acquired, at most len(batch) attached
	// to jobs below. A conforming limiter's grant.N never exceeds the reservation,
	// so this is the short-claim remainder — and it is still correct if a limiter
	// over-granted.
	if unused := grant.N - len(batch); unused > 0 {
		r.releasePermits(ctx, grant, unused)
	}

	r.cfg.Observer.OnClaim(ctx, ClaimEvent{
		ExecutorClass: r.cfg.ExecutorClass,
		Queues:        r.cfg.Queues,
		Claimed:       len(batch),
		Duration:      claimDuration,
	})
	for i := range batch {
		raw := batch[i]
		release := func() {}
		if i < grant.N {
			release = func() { r.releasePermits(ctx, grant, 1) }
		}
		r.pool.start(func() error { return r.dispatch(ctx, raw, release, r.cfg.LeaseDuration) })
	}
	return len(batch), nil
}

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
func (r *Runner) dispatch(ctx context.Context, raw RawJob, releasePermit func(), patience time.Duration) error {
	defer releasePermit()

	runID := ids.NewID()
	retry := writeRetry{logger: r.cfg.Logger, raw: raw, runID: runID, patience: patience}
	// The stub's call is marked, so on PostgreSQL a built-in driver stamps the
	// database's now() in place of startedAt, and hands back what it stored: the
	// attempt's wait is then measured on one clock. startedAt stays the
	// process's monotonic reading, which times the attempt.
	var stub *runtimeCall
	var startedAt time.Time
	if err := retry.stub(ctx, time.Now(), func() error {
		if err := r.giveKindList(ctx, &raw); err != nil {
			return err
		}
		stub, startedAt = &runtimeCall{}, processNow(ctx)
		return r.cfg.Driver.InsertRunStub(
			withRuntimeCall(ctx, stub), runID, raw, startedAt, r.cfg.ExecutorClass, r.executorID,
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
		return err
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

	// With CooperativeCancel or CancelOnLostClaim the attempt's context carries a
	// cancel of its own, which the heartbeat fires with the cause ErrJobCancelled
	// when it finds the job cancelled, or ErrClaimLost when it finds the claim
	// gone. The execution timeout derives from it, so context.Cause reports the
	// cancel through both.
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
		// whose worker panicked, inside the middleware as any other.
		r.warnPanicked(ctx, raw, "Timeout", panicked)
		entry.dispatch = func(context.Context, dispatchInput) (Result, error) { return Result{}, panicked }
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		workCtx, cancel = context.WithTimeout(workCtx, timeout)
		defer cancel()
	}

	result, workErr := r.runWork(workCtx, entry, in)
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
	// Finalize runs on the parent ctx, not the (possibly expired) workCtx, so a
	// timed-out attempt still records its outcome.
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
			where += " AND state = 'running' AND lease_token = " + a.bind(raw.LeaseToken)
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
// failed, snoozed or was cancelled whatever its output holds, and the refusal is
// added to its error message.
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
// time it spent on tries that failed.
func (r *Runner) finalize(
	ctx context.Context, raw RawJob, runID string, result Result, finalErr error, at *attemptTimes, retry writeRetry,
) (FinalizeOutcome, error) {
	var call *runtimeCall
	var out FinalizeOutcome
	err := retry.result(ctx, "finalize", func() (err error) {
		call = &runtimeCall{started: at.started}
		out, err = r.cfg.Driver.Finalize(withRuntimeCall(ctx, call), raw, runID, result, finalErr, at.finished)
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
	return out, nil
}

// finalizeUnknownKind settles a claimed job whose kind this Runner does not
// register without running anything: no OnStart, no heartbeat, no timeout.
//
// Within UnknownKindGrace of the job's enqueue it defers the job, a snooze, so
// the retry budget is untouched, on the assumption that another runner in the
// fleet registers the kind and this one is a release behind it. Past the window,
// or with the grace disabled, it discards the job with a permanent
// ErrUnknownKind.
//
// The deferral carries ErrUnknownKind unclassified, deliberately. A snooze takes
// precedence over an error in planFinalize, so the error reaches only the audit
// row's error_message, which is what tells an operator why the job was handed
// back. A permanent class would be a verdict the state machine does not apply
// here, and would apply if that precedence ever changed.
//
// A finalize error returns as it does for any attempt, with no log line and no
// observer event: nothing was persisted.
//
// The job's age is its created_at measured to the stub's start, both on the
// clock the rows hold, so a runner whose own clock is off neither defers nor
// discards early.
func (r *Runner) finalizeUnknownKind(
	ctx context.Context, raw RawJob, runID string, ev JobEvent, at attemptTimes, retry writeRetry,
) error {
	at.finished = processNow(ctx)
	grace := r.unknownKindGrace()
	now := at.finished
	if at.startedByDatabase {
		now = at.startedOn
	}
	delay, deferred := unknownKindDeferral(raw.CreatedAt, now, raw.Attempt, grace)

	var result Result
	var finalErr error = &classifiedError{cause: ErrUnknownKind, class: ErrorPermanent}
	if deferred {
		result.Snooze = &delay
		finalErr = ErrUnknownKind
	}
	// A discard ends the job, and may end the group it is in.
	out, err := r.finalize(r.stepContext(ctx), raw, runID, result, finalErr, &at, retry)
	if err != nil {
		return err
	}
	r.observe(ctx, raw, ev, out, finalErr, at)
	if !out.Superseded {
		r.logUnknownKind(ctx, raw, deferred, grace, now)
	}
	return nil
}

// logUnknownKind reports a settled unknown-kind job: a warning when this Runner
// defers a kind it has not warned about within the last grace, and an error for
// every discard, since a discard is enqueued work lost for good. The caller logs
// only a finalize that was not superseded: a superseded finalize settled nothing.
func (r *Runner) logUnknownKind(ctx context.Context, raw RawJob, deferred bool, grace time.Duration, now time.Time) {
	if deferred {
		if !r.claimUnknownKindWarning(raw.Kind, now, grace) {
			return
		}
		r.cfg.Logger.WarnContext(ctx, "jobs: deferring jobs of a kind this runner does not register",
			slog.String("kind", raw.Kind),
			slog.String("job_id", raw.ID),
			slog.String("queue", raw.Queue),
			slog.Duration("grace", grace),
			slog.Time("discard_at", raw.CreatedAt.Add(grace)),
		)
		return
	}
	attrs := []any{
		slog.String("kind", raw.Kind),
		slog.String("job_id", raw.ID),
		slog.String("queue", raw.Queue),
		slog.Int("attempt", raw.Attempt),
		slog.Duration("grace", grace),
	}
	if !raw.CreatedAt.IsZero() {
		attrs = append(attrs, slog.Duration("age", now.Sub(raw.CreatedAt)))
	}
	r.cfg.Logger.ErrorContext(ctx, "jobs: discarded a job of a kind this runner does not register", attrs...)
}

// claimUnknownKindWarning reports whether this deferral of kind is the one to
// warn about: the first this Runner has made, or the first since grace has
// passed from the last warning, so an episode warns once and a later episode
// warns again. The swap is compare-and-swap, so of concurrent deferrals of one
// kind exactly one wins, and a clock that steps backwards never warns twice in a
// window.
func (r *Runner) claimUnknownKindWarning(kind string, now time.Time, grace time.Duration) bool {
	for {
		prev, loaded := r.unknownKindsWarned.LoadOrStore(kind, now)
		if !loaded {
			return true
		}
		last, ok := prev.(time.Time)
		if ok && now.Sub(last) < grace {
			return false
		}
		if r.unknownKindsWarned.CompareAndSwap(kind, prev, now) {
			return true
		}
	}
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
func (r *Runner) runWork(
	ctx context.Context, entry registryEntry, in dispatchInput,
) (result Result, err error) {
	defer func() {
		if rec := recover(); rec != nil {
			result, err = Result{}, recoveredPanic(rec)
		}
	}()
	if r.chain != nil {
		return r.runChain(ctx, entry, in)
	}
	return entry.dispatch(ctx, in)
}

// settle turns what an attempt returned into the result and error its finalize
// records, with the Runner's retry delay on a classified failure.
func (r *Runner) settle(
	workCtx context.Context, entry registryEntry, raw RawJob, result Result, workErr error, completion *txCompletion,
) (Result, error) {
	return settle(workCtx, result, workErr, completion, func(err error) error {
		return r.classify(workCtx, entry, err, raw)
	})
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
// completion is the attempt's (nil for none). When its last CompleteTx lost to
// another transaction (lostConflict), the work was done and only its timing was
// wrong, so the job is snoozed for a moment rather than failed, with the error on its
// run. That holds whatever the error the worker returned says, and whatever its
// Classifier makes of it, unless the worker's return is a verdict on the job itself
// (judgesTheJob).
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
		if completion.lostConflict() && !judgesTheJob(workErr) {
			wait := rand.N(conflictSnooze) //nolint:gosec // jitter, not security
			result.Snooze = &wait
			return result, workErr
		}
	}
	return result, classify(workErr)
}

// judgesTheJob reports whether a worker's error is a verdict on its job that a
// conflict in its CompleteTx doesn't explain: the input is invalid, which no other
// run changes, or the worker panicked, which is a fault of its own.
func judgesTheJob(workErr error) bool {
	if errors.Is(workErr, ErrValidation) || errors.Is(workErr, ErrDecodeArgs) {
		return true
	}
	_, panicked := errors.AsType[*panicError](workErr)
	return panicked
}

// classify wraps a worker error with the Runner's verdict — the error class
// (errorClassOf) and the retry delay (worker Retryable or the exponential
// backoff) — for the Driver to apply. A Classify or a NextRetry that panics is
// logged and gives no answer, so the attempt takes what it would without the
// method.
func (r *Runner) classify(ctx context.Context, entry registryEntry, workErr error, raw RawJob) error {
	class, panicked := errorClassOf(entry.classifier, workErr)
	if panicked != nil {
		r.warnPanicked(ctx, raw, "Classify", panicked)
	}
	var delay time.Duration
	if entry.retryable != nil {
		if panicked := recovering(func() { delay = entry.retryable.NextRetry(workErr, raw.Attempt) }); panicked != nil {
			r.warnPanicked(ctx, raw, "NextRetry", panicked)
		}
	}
	if delay <= 0 {
		delay = r.backoff(raw.Attempt)
	}
	return &classifiedError{cause: workErr, class: class, retryDelay: delay}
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

// backoff is the exponential retry delay with ±25% jitter.
func (r *Runner) backoff(attempt int) time.Duration {
	return jittered(expBackoff(r.cfg.RetryBackoffBase, r.cfg.MaxRetryBackoff, attempt))
}

// jittered spreads d by ±25%. It is the one jitter this package applies — the
// retry ladder and the poll ladder share it, so there is a single spread to
// reason about.
func jittered(d time.Duration) time.Duration {
	spread := (1.0 - backoffJitterSpread/2) + rand.Float64()*backoffJitterSpread //nolint:gosec // jitter, not security
	return time.Duration(float64(d) * spread)
}

// osHostname is os.Hostname, indirected so a test can force the failure fallback.
//
//nolint:gochecknoglobals // a test seam for executorIdentity's hostname-failure path
var osHostname = os.Hostname

// executorIdentity returns this process's executor identity (hostname:pid).
func executorIdentity() string {
	host, err := osHostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	return host + ":" + strconv.Itoa(os.Getpid())
}
