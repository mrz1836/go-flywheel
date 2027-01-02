package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// Scheduler defaults.
const (
	defaultBackfillCap       = 10
	defaultTickInterval      = time.Second
	defaultSweepInterval     = 30 * time.Second
	defaultRetentionInterval = time.Hour
)

// Scheduler enqueues jobs from periodic definitions, reclaims stuck jobs, and ends the ones
// that are still waiting at their expiry. With SchedulerConfig.Periodics set it also applies
// the definitions the host declares and keeps them present.
type Scheduler struct {
	db                   Executor
	trusted              Executor // a handle whose database is known to lack nothing (TrustSchedulerSchema)
	client               *Client
	driver               Driver
	logger               *slog.Logger
	observer             Observer
	backfillCap          int
	tickInterval         time.Duration
	sweepInterval        time.Duration
	expiryInterval       time.Duration // zero when the expiry pass is off
	retentionMaxAge      time.Duration
	auditRetention       time.Duration
	retentionInterval    time.Duration
	retentionOpts        RetentionOpts
	healthSampleInterval time.Duration
	// healthQueues is a copy of SchedulerConfig.HealthQueues: the queues the
	// pulse and SampleHealth read, or every queue when empty.
	healthQueues []string

	// The queue-depth history (queue_history.go). queueSampleInterval is zero
	// when sampling is off.
	queueSampleInterval  time.Duration
	queueSampleRetention time.Duration

	// The stats rollup (stats_scheduler.go). statsInterval is zero when it is off.
	statsInterval   time.Duration
	statsCfg        rollupConfig
	statsAnomalyLog bool
	stats           statsState

	// The declared periodics (scheduler_periodics.go). reconcileInterval is zero
	// when the reconcile pass is off.
	reconcileInterval time.Duration
	// periodicsTurn is a one-slot turn (takePeriodicsTurn) held by whatever writes
	// definitions from the fields below, the start-up apply, the reconcile pass or
	// ReplacePeriodics, from before it reads them until its writes are done, so none
	// writes one that has been replaced meanwhile. It is taken before a transaction
	// and never inside one: on SQLite one connection may be all there is.
	periodicsTurn chan struct{}
	// periodicsMu guards the fields below, and is held only to read or set them,
	// never across a database call. periodics is a validated copy of
	// SchedulerConfig.Periodics, or of the last ReplacePeriodics' specs;
	// pendingPeriodics are those Run could not apply yet.
	periodicsMu      sync.Mutex
	periodics        []PeriodicSpec
	pendingPeriodics []PeriodicSpec

	// elector holds this Scheduler's part in the leader election (election.go);
	// nil with ElectionOff, when every activity runs on every Scheduler.
	elector *elector

	// catchUpGrace is how late a CatchUpNone bucket may be and still fire
	// (configureCatchUpGrace).
	catchUpGrace time.Duration

	// wakeups is SchedulerConfig.Wakeups.
	wakeups *Wakeups

	// keyWalk is where the sweep's walk over the keys of limits goes on, and holdSearch is
	// how far back the holds activity looks for holds that are up.
	keyWalk    keyWalk
	holdSearch holdSearch
}

// SchedulerConfig configures a Scheduler. DB and Client are required; Driver and
// the cadence and backfill knobs default when left zero.
type SchedulerConfig struct {
	// DB is the database the Scheduler reads periodic definitions from and runs
	// the stuck-lease sweep and the expiry pass against. It must be able to begin a
	// transaction (a Beginner, such as a wrapped pool): NewScheduler refuses a transaction
	// with a *ValidationError naming DB.
	DB Executor
	// Client is the producer the Scheduler enqueues periodic jobs through. One
	// built with ClientOpts.Registry gives each fire its kind's Defaults under
	// the periodic's queue. Its ClientOpts.InsertHook stamps each fire, and also
	// the continuations of the jobs the lease sweep discards, which it reaches through
	// the context the Scheduler passes to Driver.Sweep, and those of the jobs that expire;
	// they take their kinds' Defaults from the same Registry.
	Client *Client
	// Driver is the seam the lease sweep runs through. Nil selects a default one
	// for DB's dialect, which nothing else can see.
	//
	// A host that instruments, traces, or fault-injects its Driver must see the
	// sweep like every other database operation, and it only does if the same
	// instance its runners hold is handed here. Passing a freshly constructed
	// Driver satisfies the type and defeats the purpose — the wrapper wraps the
	// instance the host is holding, not the type.
	//
	// It is also the dialect seam. The sweep's reclaim differs by dialect
	// (PostgreSQL takes its batch with FOR NO KEY UPDATE SKIP LOCKED; SQLite has no such
	// clause and needs none), so a Scheduler that picked its own implementation
	// would be choosing a dialect it was never told.
	Driver Driver
	// Logger logs tick, sweep and expiry pass failures, the re-creation of a declared
	// periodic that went missing, and a declared periodic that a start or
	// ReplacePeriodics finds paused. Optional; defaults to slog.Default().
	Logger *slog.Logger
	// Observer receives a SweepEvent after each stuck-lease reclaim pass, so sweep
	// timing joins the same telemetry stream as claims and finalizes. Optional;
	// defaults to a no-op, or, in a Node, to NodeConfig.Observer. Pass the same
	// Observer instance the runners hold, so one recorder accumulates every series —
	// a MetricsObserver here is what records flywheel_sweep_duration_seconds. One that is an
	// ExpiryObserver too receives an ExpireEvent for each batch of expired jobs an expiry
	// pass ended, and for each expired job that a fire ended to take its place (OverlapSkip).
	Observer Observer
	// BackfillCap bounds how many missed buckets a due definition with
	// CatchUpMissed enqueues at once when its PeriodicSpec.MaxCatchUp is zero:
	// the most recent ones, each due at its own time. Optional; zero or
	// negative selects 10. A definition's MaxCatchUp overrides it, and
	// CatchUpLatest and CatchUpNone fire one bucket at most.
	BackfillCap int
	// TickInterval is the cadence at which due periodic definitions are checked, and at
	// which the held jobs are let in that are due and for which their limits have room
	// (InsertOpts.Limit). Optional; defaults to one second.
	TickInterval time.Duration
	// SweepInterval is the cadence of the stuck-lease reclaim sweep. Optional;
	// defaults to 30 seconds.
	SweepInterval time.Duration
	// ExpiryInterval is the cadence at which the jobs that still wait past their expiry are
	// ended, with what follows them. No runner starts such a job, whatever this is. Until the
	// pass it reads as waiting, and holds its group open, and its UniqueActiveKey against a
	// retry or a replay, though not against an insert. Zero selects five seconds; a pass with
	// nothing to end is one read of an index that holds only the waiting jobs that have an
	// expiry. A negative value turns the pass off: then only ExpireJobs ends them, a Runner's
	// RunUntilIdle, and an insert that needs the key.
	ExpiryInterval time.Duration
	// RetentionMaxAge enables the retention sweep: terminal jobs (and their
	// job_runs) finalized longer ago than this are hard-deleted. Zero (the
	// default) disables retention entirely — no surprise deletes for an embedded
	// consumer that never asked for them. A job that is still needed
	// (ErrStillNeeded), and the row of a batch that has items, are kept past it (see
	// DeleteFinishedJobsWithOptions).
	//
	// With the stats rollup enabled, retention never deletes a run the rollup has
	// not counted yet: the cutoff is the earlier of now minus RetentionMaxAge and
	// the rollup watermark (or, while the rollup is still working back through
	// history, the oldest hour it keeps), and nothing is pruned until the rollup
	// has run once. See RetentionOpts.HoldForStatsRollup.
	// A RetentionMaxAge shorter than one hour plus StatsRollupGrace is rejected,
	// because no run would live long enough to be rolled up.
	//
	// With it set, Run refuses to start, with ErrSchemaOutdated, on a database
	// without job_run_logs: the pass deletes each job's captured lines with its
	// runs.
	RetentionMaxAge time.Duration
	// RetentionRules keep the finished jobs they match for their own MaxAge in
	// place of RetentionMaxAge, which still applies to every job no rule
	// matches: discarded jobs kept longer than the rest, say, or a noisy kind
	// kept less. The most specific rule decides (see RetentionOpts.Rules), and
	// the stats-rollup hold caps every rule's cutoff as it caps the default.
	//
	// NewScheduler refuses rules without RetentionMaxAge, which is what
	// turns retention on, a rule RetentionOpts.Rules refuses, and, with the stats
	// rollup on, a rule shorter than one hour plus StatsRollupGrace, as it
	// refuses such a RetentionMaxAge. RetentionStatus reports what each rule
	// keeps and what is due.
	RetentionRules []RetentionRule
	// RetentionInterval is the cadence of the retention sweep. It applies only
	// when RetentionMaxAge or AuditRetention is set; left zero, it defaults to one
	// hour.
	RetentionInterval time.Duration
	// RetentionBatchSize is the number of jobs the retention sweep deletes per
	// transaction: zero or negative selects 1,000, and above 5,000 reads 5,000. So
	// a pass RetentionMaxBatches limits deletes at most 5,000 jobs for each batch
	// it is allowed, whatever is set here.
	RetentionBatchSize int
	// RetentionMaxBatches, when positive, caps how many batches one retention
	// pass runs, bounding the work a single scheduled prune performs. Zero runs
	// each pass until the backlog is exhausted.
	//
	// A pass that ends on this ceiling is logged, so "retention can never keep up
	// with its window" is visible rather than silent.
	RetentionMaxBatches int
	// AuditRetention is how long the control history (job_audit) keeps an entry.
	// Zero (the default) or negative keeps every entry. Positive turns the
	// retention activity on, whether or not RetentionMaxAge is set, and each pass,
	// after pruning jobs, deletes the entries created longer ago than this, oldest
	// first, in batches of RetentionBatchSize capped by RetentionMaxBatches (see
	// DeleteAuditEntriesWithOptions), logging how many it deleted. A Scheduler with
	// it set refuses to start, with ErrSchemaOutdated, against a schema without
	// job_audit.
	AuditRetention time.Duration
	// HealthSampleInterval enables the queue-health heartbeat: when > 0 the
	// Scheduler samples QueueHealth on this cadence and logs a one-line pulse
	// (ready, inflight, scheduled_ahead, the oldest-ready lag as both the
	// oldest_ready string and the numeric oldest_ready_seconds, discarded). Zero
	// (the default) disables it — no surprise log output for an embedded
	// consumer that never asked for a heartbeat; a `/metrics` scrape samples
	// fresh regardless.
	//
	// With the stats rollup enabled the pulse also carries slow_running: how many
	// running attempts have run longer than max(3 × their kind's baseline p99,
	// p99 + 1m). The first time an attempt crosses that line it is logged once,
	// at warn.
	HealthSampleInterval time.Duration
	// HealthQueues, when set, makes the queue-health pulse and SampleHealth read
	// only these queues (QueueHealthOpts.Queues): a host whose queues differ in
	// latency, interactive work beside bulk work it paces on purpose, alarms on
	// the lag of the ones that matter, and a slow queue's deliberate backlog
	// doesn't set it off. The pulse keeps its message and its fields.
	// slow_running stays counted across every queue: a stalled attempt is worth
	// knowing about on any of them. Empty (the default) reads every queue.
	// NewScheduler refuses an empty name.
	HealthQueues []string
	// QueueSampleInterval enables the queue-depth history: when > 0 the
	// Scheduler samples every queue's depth on this cadence — what QueueDepths
	// reports for each queue with a live job: ready, scheduled ahead, running,
	// paused, and the oldest ready job's age — into job_queue_samples, one row
	// per queue per sample, which QueueDepthHistory reads. Zero (the default)
	// writes no samples, and the Scheduler then needs no table for them; set, it
	// refuses to start, with ErrSchemaOutdated, against a schema without
	// job_queue_samples. A minute is a sensible cadence: a sample is the reads
	// QueueDepths makes and one transaction that inserts a row per queue and
	// prunes the old ones. With the election on (Election), only the leader
	// samples, so several Schedulers on one database write one sample per
	// interval; with it off, each samples, and a duplicate's sample at the same
	// instant is kept once.
	QueueSampleInterval time.Duration
	// QueueSampleRetention is how long queue samples are kept: each sampling pass
	// deletes those older. Zero (or negative) selects 30 days.
	QueueSampleRetention time.Duration
	// NodeRetention is how long a node's job_nodes row is kept after its last
	// heartbeat; zero (or negative) selects 7 days. The Scheduler of a
	// registering Node (NodeConfig.RegistryInterval) applies it: that Node
	// deletes the older rows at start and then hourly. A Scheduler run on its
	// own, or in a Node that does not register, ignores it, so a fleet's node
	// rows are kept as long as its registering Scheduler's setting says.
	NodeRetention time.Duration

	// StatsRollupInterval enables the hourly stats rollup: when > 0 the Scheduler
	// rolls each closed hour of job_runs into job_stats_hourly on this cadence,
	// which is what serves Stats, StatsSeries, Baselines, and Anomalies past the
	// last few hours and what keeps trends after retention prunes the raw runs.
	// Zero (the default) disables it, the same opt-in convention as
	// HealthSampleInterval; `flywheel serve` enables it. A minute is a sensible
	// cadence — a pass with nothing to roll is two primary-key reads and a range
	// delete that finds nothing, and writes no row.
	//
	// With the election on (Election), only the leader rolls up, however many
	// Schedulers run on the database. With it off, a duplicate is harmless —
	// every pass replaces whole hours, idempotently — only wasted work.
	StatsRollupInterval time.Duration
	// StatsRollupGrace is how long after an hour ends the rollup waits before
	// closing it, so a run that finalizes a moment late still lands in its own
	// hour. Zero selects five minutes. A run whose finalize commits later than this
	// is missed by the rollup until RebuildStats covers its hour. On PostgreSQL the
	// database's clock times both, so the nodes' clocks play no part.
	StatsRollupGrace time.Duration
	// StatsMaxHoursPerPass bounds the hours one rollup pass closes. Zero selects
	// 24, which spreads a first pass over a long history — or a catch-up after
	// downtime — across ticks instead of one long pass. Empty hours are skipped
	// without counting against it.
	StatsMaxHoursPerPass int
	// StatsRetention is how long hourly rollup rows are kept. Zero selects 400
	// days, enough for a year-over-year comparison. It also bounds how far back a
	// first pass reaches into existing history.
	StatsRetention time.Duration
	// StatsAnomalyLog, when set alongside StatsRollupInterval, evaluates each
	// newly rolled hour with Anomalies and logs each anomaly's onset once, at
	// warn: a kind whose successful runs got markedly slower, or whose jobs are
	// discarded at markedly more than their baseline rate. Hours rolled while the
	// rollup is catching up on old history are not evaluated.
	StatsAnomalyLog bool

	// Periodics are the periodic definitions this host declares. Run applies them
	// on start with UpsertPeriodic's semantics — a missing definition is inserted, a
	// changed one updated, an unchanged one keeps its next_run_at cursor — so every
	// restart re-applies the whole declaration, Active included, and never the
	// pause. ReplacePeriodics changes the declaration without a restart, and then
	// what follows holds for its specs.
	//
	// The declaration's Active and an operator's pause are two switches, and a
	// definition fires only when it is active and not paused. A declared definition
	// deactivated with SetPeriodicActive is active again after the next start:
	// Active is the declaration's switch. One paused with PausePeriodic stays
	// paused through every start until ResumePeriodic, while the start still
	// applies its kind, queue, args, and cadence, and logs it once at info
	// ("jobs: declared periodic is paused", with slug, paused_at, and
	// paused_by_type). So a pause holds whatever the declaration says, and
	// Active: false in code still turns a definition off whatever the pause says.
	// Each start records PeriodicDeclared as the source of every definition it
	// applies, and never touches a definition's history.
	//
	// While Run runs, the reconcile activity re-creates any declared definition
	// whose row has gone missing — a database restored from an older snapshot, one
	// rebuilt from migrations under a running node, a DeletePeriodic — and logs each
	// re-creation once, at warn. It only ever inserts: a definition that exists —
	// deactivated with SetPeriodicActive, paused, edited by hand — is left exactly
	// as it is until the next start or ReplacePeriodics, and one this host does not
	// declare is never touched. A re-created definition fires next at its first
	// fire time after the re-creation; the fires it missed while gone are not
	// backfilled.
	//
	// Retire a declared definition by removing it here first, on every host that
	// declares it, and deleting its row second: a row deleted while it is still
	// declared comes back. Removing it leaves the row active, and firing, until
	// then; removing it with ReplacePeriodics switches it off.
	//
	// Every definition is validated, and slugs must be unique, when the Scheduler
	// is constructed. A PeriodicSpec's zero Active is inactive, so a definition
	// meant to fire says Active: true. Nil (the default) declares nothing.
	Periodics []PeriodicSpec
	// ReconcileInterval is the cadence at which missing declared periodics are
	// re-created. Zero selects one minute — a pass with nothing missing is one
	// indexed read and writes nothing, and one with nothing declared does not touch
	// the database; a negative value disables the pass. The pass runs whether or not
	// Periodics declares anything, so what ReplacePeriodics declares later is kept
	// present too.
	//
	// Disabling the pass does not disable the start-up apply's retry: declarations
	// Run could not apply — the database was unreachable, or refused one — are
	// retried every minute until they land, and the activity then stops. With the
	// pass on, a declaration still waiting on that retry is left out of it, so one
	// that keeps failing holds back only itself.
	ReconcileInterval time.Duration

	// Election makes the Schedulers on one database elect a leader, so running
	// several (two replicas, a rolling deploy's overlap) is safe and costs no
	// more than running one. The zero value and ElectionOn elect; ElectionOff
	// runs every activity on every Scheduler: turn the election off only to
	// compare the two. ElectionSole elects too, for a host
	// with one Scheduler on its database: that Scheduler leads as soon as it
	// starts, even over the lease a crash left. NewScheduler refuses any
	// other value.
	//
	// The leader holds a lease, a row of job_leaders timed by the database's
	// clock, and renews it every LeaderRenewInterval; the others stand by and
	// try to take it every LeaderPollInterval. Only the leader runs what Run
	// drives: the periodic tick, the lease sweep, the expiry pass, retention, the
	// queue-health pulse, the stats rollup, the queue samples, and the reconcile pass.
	// Every Scheduler still applies its declared Periodics on start, and Tick,
	// Sweep, ExpireJobs, PruneRetention, RollupStats, ReconcilePeriodics, ReplacePeriodics and
	// SampleHealth act whether or not it leads.
	//
	// The leader stands down at its own deadline, a lease less one renewal
	// interval after the start of its last successful renewal, by its monotonic
	// clock, so a process that pauses never acts after another could have taken
	// over; every transaction a leader's pass begins first checks the lease's
	// fence, a counter that grows on every change of holder; and a Scheduler
	// whose Run returns while it leads gives the lease up at once. See
	// docs/CONTRACT.md, "The scheduler elects a leader".
	//
	// With it on, Run refuses to start, with ErrSchemaOutdated, on a database
	// without job_leaders.
	Election ElectionMode
	// LeaderLease is how long the leader's lease lasts from its last renewal: a
	// crashed leader is replaced within about LeaderLease plus
	// LeaderPollInterval, or as soon as its successor starts with ElectionSole.
	// Zero (or negative) selects 15 seconds. It must be more than twice
	// LeaderRenewInterval, or NewScheduler refuses it: the leader stands
	// down one renewal interval before its lease runs out.
	LeaderLease time.Duration
	// LeaderRenewInterval is how often the leader renews its lease, and how long
	// it waits for one renewal or acquire. Zero (or negative) selects 5 seconds.
	LeaderRenewInterval time.Duration
	// LeaderPollInterval is how often a Scheduler that stands by tries to take
	// the lease. Zero (or negative) selects 5 seconds.
	LeaderPollInterval time.Duration
	// Wakeups is the hub the Scheduler wakes runners through: for each periodic
	// fire due now, once its insert commits, and for the jobs each sweep batch
	// returns to available and the continuations a sweep or an expiry pass enqueues, once the
	// batch commits. Nil wakes nothing, unless Client has a hub of its own, which a fire then
	// uses; a hub on the context a tick or a sweep is called with wins. See Wakeups.
	Wakeups *Wakeups
}

// driverFor selects the Driver implementation for db's dialect, for a Runner, a
// Scheduler or a sweep configured without one. Its callers have refused a nil db
// by their own name before they ask.
func driverFor(db Executor) (Driver, error) {
	return driverForDialect(string(dialectOf(db)), db)
}

// driverForDialect is the one place the runtime maps a dialect name onto a
// Driver. It takes the name rather than reading it off db so the mapping is
// testable without standing up a database for every dialect it rejects.
//
// It reuses ErrUnsupportedDialect rather than minting a sentinel of its own, so
// a runner, a scheduler or a sweep over an unsupported dialect fails the same way
// Migrate, IndexSet, and InstallIndexes already do for it — the dialect gate has
// one answer, given in one vocabulary.
func driverForDialect(dialect string, db Executor) (Driver, error) {
	switch dialect {
	case "postgres":
		return NewPostgresDriver(db), nil
	case "sqlite":
		return NewSQLiteDriver(db)
	default:
		return nil, fmt.Errorf(
			"flywheel: %w: %q: the runtime supports postgres or sqlite",
			ErrUnsupportedDialect, dialect,
		)
	}
}

// NewScheduler returns a Scheduler from cfg, applying the cadence and
// backfill defaults for any field left zero.
//
// It is the single authority on SchedulerConfig validity: DB and Client are
// required here rather than being re-checked by each caller, so a Node and a
// directly-constructed Scheduler reject the same configurations with the same
// errors. A nil Driver selects the default one for DB's dialect, whose own
// refusals it returns: ErrSQLitePragma for a SQLite connection the driver cannot
// run on, and ErrUnsupportedDialect. The Scheduler begins transactions of its own on cfg.DB
// and on its Driver's executor (each fire's history, the expiry pass, the lease sweep), so
// both must be able to begin one: an executor on a transaction is refused with a
// *ValidationError naming DB, or Driver.
func NewScheduler(cfg SchedulerConfig) (*Scheduler, error) {
	switch {
	case cfg.DB == nil:
		return nil, errSchedulerNeedsDB
	case cfg.Client == nil:
		return nil, errSchedulerNeedsClient
	}
	cfg.DB = withSQLiteTimes(cfg.DB)
	if err := requireBeginner(cfg.DB); err != nil {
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
	if slices.Contains(cfg.HealthQueues, "") {
		return nil, fmt.Errorf("jobs: scheduler config: %w",
			newValidationError("health_queues", "must not name an empty queue"))
	}

	s := &Scheduler{
		db:                cfg.DB,
		client:            cfg.Client,
		driver:            cfg.Driver,
		logger:            cfg.Logger,
		observer:          cfg.Observer,
		backfillCap:       cfg.BackfillCap,
		tickInterval:      cfg.TickInterval,
		sweepInterval:     cfg.SweepInterval,
		expiryInterval:    resolveInterval(cfg.ExpiryInterval, defaultExpiryInterval),
		retentionMaxAge:   cfg.RetentionMaxAge,
		auditRetention:    cfg.AuditRetention,
		retentionInterval: cfg.RetentionInterval,
		retentionOpts: RetentionOpts{
			BatchSize: cfg.RetentionBatchSize, MaxBatches: cfg.RetentionMaxBatches,
		},
		healthSampleInterval: cfg.HealthSampleInterval,
		healthQueues:         slices.Clone(cfg.HealthQueues),
		queueSampleInterval:  max(cfg.QueueSampleInterval, 0),
		queueSampleRetention: cfg.QueueSampleRetention,
		wakeups:              cfg.Wakeups,
		periodicsTurn:        make(chan struct{}, 1),
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if s.observer == nil {
		s.observer = noopObserver{}
	}
	if s.backfillCap <= 0 {
		s.backfillCap = defaultBackfillCap
	}
	if s.queueSampleRetention <= 0 {
		s.queueSampleRetention = defaultQueueSampleRetention
	}
	if s.tickInterval <= 0 {
		s.tickInterval = defaultTickInterval
	}
	if s.sweepInterval <= 0 {
		s.sweepInterval = defaultSweepInterval
	}
	// Retention is opt-in via RetentionMaxAge or AuditRetention; only then does
	// the interval default.
	if s.retentionEnabled() && s.retentionInterval <= 0 {
		s.retentionInterval = defaultRetentionInterval
	}
	if err := s.configureRetentionRules(cfg); err != nil {
		return nil, err
	}
	if err := s.configurePeriodics(cfg); err != nil {
		return nil, err
	}
	if err := s.configureStats(cfg); err != nil {
		return nil, err
	}
	if err := s.configureElection(cfg); err != nil {
		return nil, err
	}
	s.configureCatchUpGrace()
	return s, nil
}

// configureElection validates cfg's election settings and, with the election
// on, builds the Scheduler's elector with the defaults for any zero setting.
func (s *Scheduler) configureElection(cfg SchedulerConfig) error {
	switch cfg.Election {
	case "", ElectionOn, ElectionSole:
	case ElectionOff:
		return nil
	default:
		return fmt.Errorf("jobs: scheduler config: %w", newValidationError("election",
			fmt.Sprintf("%q is not %q, %q, or %q", cfg.Election, ElectionOn, ElectionSole, ElectionOff)))
	}
	lease, renew, poll := cfg.LeaderLease, cfg.LeaderRenewInterval, cfg.LeaderPollInterval
	if lease <= 0 {
		lease = defaultLeaderLease
	}
	if renew <= 0 {
		renew = defaultLeaderRenewInterval
	}
	if poll <= 0 {
		poll = defaultLeaderPollInterval
	}
	if lease <= 2*renew {
		return fmt.Errorf("jobs: scheduler config: %w", newValidationError("leader_lease",
			fmt.Sprintf("%s must be more than twice LeaderRenewInterval (%s): the leader stands down "+
				"one renewal interval before its lease runs out", lease, renew)))
	}
	s.elector = newElector(s.db, s.logger, lease, renew, poll)
	s.elector.sole = cfg.Election == ElectionSole
	return nil
}

// configureRetentionRules validates cfg's RetentionRules and keeps a copy of
// them on the retention pass's options. Rules need RetentionMaxAge, so a host
// never has jobs deleted by rules it thought were off.
func (s *Scheduler) configureRetentionRules(cfg SchedulerConfig) error {
	if len(cfg.RetentionRules) == 0 {
		return nil
	}
	if cfg.RetentionMaxAge <= 0 {
		return fmt.Errorf("jobs: scheduler config: RetentionRules need RetentionMaxAge, which turns retention on: %w",
			ErrValidation)
	}
	if err := validateRetentionRules(cfg.RetentionRules); err != nil {
		return fmt.Errorf("jobs: scheduler config: %w", err)
	}
	s.retentionOpts.Rules = slices.Clone(cfg.RetentionRules)
	return nil
}

// activity is one maintenance loop: a name, a cadence, and the work.
//
// Each activity owns a goroutine. Before that, Run was a single select over
// four tickers with every case inline, so a slow retention prune blocked the
// lease sweep for its whole duration — and the sweep is the only recovery path
// for work lost to a crashed process. The failure compounds in exactly the
// wrong direction: retention is slow because the database is under load, the
// sweep it blocks is what recovers leases, and the leases it fails to recover
// are what keeps jobs from being re-dispatched.
type activity struct {
	// name labels the activity in logs.
	name string
	// interval is the cadence at which run fires.
	interval time.Duration
	// run performs one pass. It returns nothing: no caller above this can act on
	// a maintenance failure, and collapsing four specific log messages into one
	// generic error would lose the strings hosts key their alerts on. Each
	// closure logs its own failure in its own words.
	run func(context.Context)
	// done, when set, is asked after every tick and ends the loop once it
	// reports true. It is for an activity whose work can run out — the reconcile
	// with its pass off, once the start-up apply's retry has landed — so its
	// goroutine exits instead of ticking into an early return for the rest of
	// Run. Nil runs the activity until ctx is cancelled.
	done func() bool
	// scope, when set, gates each pass on leadership: it returns the context the
	// pass runs on, carrying the leader's fence and cancelled when its term
	// ends, and the function that releases it, or false on a Scheduler that
	// stands by, which skips the tick. Nil runs every tick, as every activity
	// does with ElectionOff.
	scope func(context.Context) (context.Context, func(), bool)
}

// loop runs the activity until ctx is cancelled, or until its done hook reports
// that it has no work left. Passes run one at a time on this goroutine, so they
// never overlap: the ticker drops the ticks a slow pass misses, keeping at most
// one to run once the pass ends.
func (a *activity) loop(ctx context.Context, logger *slog.Logger) {
	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			a.tick(ctx, logger)
			if a.done != nil && a.done() {
				return
			}
		}
	}
}

// tick runs one pass, and logs one that took longer than the interval: its
// cadence is not being met. A leader-only activity's tick on a Scheduler that
// stands by does nothing.
func (a *activity) tick(ctx context.Context, logger *slog.Logger) {
	if a.scope != nil {
		scoped, release, ok := a.scope(ctx)
		if !ok {
			return
		}
		defer release()
		ctx = scoped
	}
	start := time.Now()
	a.run(ctx)
	if elapsed := time.Since(start); elapsed > a.interval {
		logger.WarnContext(ctx, "jobs: maintenance pass took longer than its interval",
			"activity", a.name,
			"elapsed", elapsed.String(),
			"interval", a.interval.String())
	}
}

// Run ticks periodic definitions and runs the stuck-lease sweep until ctx is
// cancelled. The sweep runs on a 30-second cadence — frequent enough that a
// crashed executor's jobs come back promptly, cheap enough to be a single
// indexed scan. Every second (TickInterval) it lets in the held jobs for which there is room,
// and every five seconds (ExpiryInterval) it ends the jobs that still wait past
// their expiry, each of which is one read of an index when there is none. When retention is enabled
// (RetentionMaxAge > 0) it also runs a retention sweep on its own cadence, when
// HealthSampleInterval is set it logs a queue-health pulse on that cadence, and when
// QueueSampleInterval is set it samples every queue's depth on that one.
//
// With Periodics declared, Run first applies them, before any activity starts, so
// the first tick already sees them; then the reconcile activity keeps them
// present (see SchedulerConfig.Periodics). A declaration Run cannot apply because
// the database is unreachable does not stop it, for the same reason an
// unreachable database does not fail the schema check: the failure is logged, and
// the reconcile activity retries what did not land.
//
// On SQLite, Run first rewrites in UTC any time the database holds in another
// zone (NormalizeRunTimestamps), as an earlier release wrote them, so its passes
// compare times that sort. Once a database is converted that is one read of each
// table, made once per process and database handle whatever runs on it. Until it
// succeeds Run neither campaigns for the lease nor starts an activity: a failure
// is logged and retried, up to 30 seconds apart.
//
// Each activity runs on its own goroutine, so none can delay another, and none
// can overlap itself: a pass that takes longer than its interval is logged at
// warn, and the ticks it missed are dropped, all but one, rather than queued
// behind it.
//
// With the election on (SchedulerConfig.Election, the default), Run first
// campaigns for the lease, before any activity starts, so a lone Scheduler
// leads from its first tick (after a crash, only once the dead leader's lease
// has run out, unless Election is ElectionSole), and then renews it while it
// leads or campaigns again every LeaderPollInterval while it stands by. Every
// activity but the start-up apply's retry runs only while this Scheduler leads,
// each pass under the lease's fence; one that stands by keeps its activities ticking and skips
// every pass. Run gives the lease up as it returns, so a standby takes over at
// its next poll. Each change of leadership is logged, carrying the fence and the
// holder: at info, "jobs: scheduler leadership gained" and "resigned", which a
// normal start and stop log; at warn, "lost to another holder", "stood down at
// its deadline" and "fence check failed".
//
// Run returns only when ctx is cancelled, and waits for any in-flight pass
// before returning. That wait is bounded by one batch rather than one backlog —
// which is true only because the sweep, the expiry pass and the retention prune are
// batched, and is what makes a Node's DrainTimeout a meaningful bound on shutdown.
//
// The one early return is a schema older than the binary: before starting any
// activity, Run checks that the tables its sweep and its gate for held jobs use,
// job_periodics (which its tick reads), with the stats rollup on, the rollup's tables, with
// QueueSampleInterval set, job_queue_samples, and with the election on,
// job_leaders carry every column, and returns ErrSchemaOutdated naming what is
// missing.
func (s *Scheduler) Run(ctx context.Context) error {
	if err := s.checkSchema(ctx); err != nil {
		return err
	}
	// Before anything here compares a stored time.
	if err := s.awaitUTCTimes(ctx); err != nil {
		return fmt.Errorf("jobs: scheduler stopped: %w", err)
	}
	// The apply runs before activities() so the reconcile activity is built for a
	// retry the apply left pending.
	s.applyDeclaredPeriodics(ctx)
	if s.elector == nil {
		s.runActivities(ctx, s.activities())
		return fmt.Errorf("jobs: scheduler stopped: %w", ctx.Err())
	}
	// The first campaign runs before any activity starts, so a lone Scheduler
	// leads from its first tick.
	s.elector.firstCampaign(ctx)
	elected := make(chan struct{})
	go func() {
		defer close(elected)
		s.elector.run(ctx)
	}()
	s.runActivities(ctx, s.activities())
	<-elected
	s.elector.resign(ctx)
	return fmt.Errorf("jobs: scheduler stopped: %w", ctx.Err())
}

// runActivities runs each activity on its own goroutine until ctx is cancelled,
// then waits for every in-flight pass to finish.
//
// It is separate from Run so the lifecycle — one goroutine each, cancel, wait —
// is expressed once and can be exercised against a hand-built activity set,
// without a Scheduler configuration that can produce the timing under test.
func (s *Scheduler) runActivities(ctx context.Context, activities []*activity) {
	var wg sync.WaitGroup
	for _, a := range activities {
		wg.Go(func() {
			a.loop(ctx, s.logger)
		})
	}
	<-ctx.Done()
	wg.Wait()
}

// activities builds the maintenance set for this Scheduler's configuration.
//
// Retention, the health heartbeat, and the queue samples stay opt-in structurally rather than by a
// disabled ticker: no interval, no goroutine. A capability that is off should
// cost nothing, not tick into a branch that returns early. The reconcile
// activity follows the same rule by its interval: with the pass disabled it runs
// only while a start-up apply that failed is waiting to be retried, and its
// goroutine exits once the retry lands. With the pass on it runs even when
// nothing is declared yet, since ReplacePeriodics can declare the first
// definition while Run runs; until then its pass returns without a query.
func (s *Scheduler) activities() []*activity {
	// Every activity but the reconcile runs on the leader alone; the reconcile
	// gates its own pass, since every Scheduler retries its start-up apply.
	leaderOnly := s.leaderOnlyScope()
	acts := []*activity{
		{name: "periodic", interval: s.tickInterval, run: s.tickOnce, scope: leaderOnly},
		{name: "sweep", interval: s.sweepInterval, run: s.sweepOnce, scope: leaderOnly},
		{name: "holds", interval: s.tickInterval, run: s.holdsOnce, scope: leaderOnly},
	}
	if s.expiryInterval > 0 {
		acts = append(acts, &activity{
			name: "expiry", interval: s.expiryInterval, run: s.expireOnce, scope: leaderOnly,
		})
	}
	if s.retentionEnabled() {
		acts = append(acts, &activity{
			name: "retention", interval: s.retentionInterval, run: s.pruneOnce, scope: leaderOnly,
		})
	}
	if s.healthSampleInterval > 0 {
		acts = append(acts, &activity{
			name: "health", interval: s.healthSampleInterval, run: s.logHealth, scope: leaderOnly,
		})
	}
	if s.statsInterval > 0 {
		acts = append(acts, &activity{
			name: "stats", interval: s.statsInterval, run: s.rollupOnce, scope: leaderOnly,
		})
	}
	if s.queueSampleInterval > 0 {
		acts = append(acts, &activity{
			name: "queue samples", interval: s.queueSampleInterval, run: s.sampleQueuesOnce, scope: leaderOnly,
		})
	}
	if s.reconcileEnabled() {
		acts = append(acts, &activity{
			name: "reconcile", interval: s.reconcileCadence(), run: s.reconcileOnce,
			done: func() bool { return !s.reconcileEnabled() },
		})
	}
	return acts
}

// leaderOnlyScope returns the scope a leader-only activity runs its passes in:
// the elector's, or nil with ElectionOff, which runs every pass.
func (s *Scheduler) leaderOnlyScope() func(context.Context) (context.Context, func(), bool) {
	if s.elector == nil {
		return nil
	}
	return s.elector.scope
}

// tickOnce fires every due periodic definition once.
func (s *Scheduler) tickOnce(ctx context.Context) {
	if _, err := s.Tick(ctx); err != nil {
		s.logMaintenanceError(ctx, "jobs: periodic tick failed", err)
	}
}

// sweepOnce reclaims expired leases once.
func (s *Scheduler) sweepOnce(ctx context.Context) {
	if _, err := s.Sweep(ctx); err != nil {
		s.logMaintenanceError(ctx, "jobs: lease sweep failed", err)
	}
}

// holdsOnce lets in the held jobs for which there is room, on every queue. It begins no pass once
// half of its interval has gone by, so that one which has more to do than it can isn't late.
func (s *Scheduler) holdsOnce(ctx context.Context) {
	work := maintenanceContext(ctx, s.client, s.wakeups, s.logger)
	if err := runGate(ctx, work, driverDB(s.driver, s.db), nil, &s.holdSearch, s.tickInterval/2); err != nil {
		s.logMaintenanceError(ctx, "jobs: gate pass failed", err)
	}
}

// expireOnce ends the jobs that wait past their expiry once.
func (s *Scheduler) expireOnce(ctx context.Context) {
	if _, err := s.ExpireJobs(ctx); err != nil {
		s.logMaintenanceError(ctx, "jobs: expiry pass failed", err)
	}
}

// retentionEnabled reports whether this Scheduler prunes anything: finished jobs
// (RetentionMaxAge), the control history (AuditRetention), or both.
func (s *Scheduler) retentionEnabled() bool {
	return s.retentionMaxAge > 0 || s.auditRetention > 0
}

// pruneOnce runs one retention pass: the finished jobs, then the control
// history's entries.
func (s *Scheduler) pruneOnce(ctx context.Context) {
	s.pruneJobs(ctx)
	if s.auditRetention > 0 {
		s.pruneAudit(ctx)
	}
}

// pruneAudit deletes the control history's entries older than AuditRetention.
func (s *Scheduler) pruneAudit(ctx context.Context) {
	now, err := clockOf(ctx, s.db).read(ctx, s.db)
	if err != nil {
		s.logMaintenanceError(ctx, "jobs: audit retention sweep failed", err)
		return
	}
	cutoff := now.Add(-s.auditRetention)
	n, err := DeleteAuditEntriesWithOptions(ctx, s.db, cutoff, RetentionOpts{
		BatchSize: s.retentionOpts.BatchSize, MaxBatches: s.retentionOpts.MaxBatches,
	})
	if err != nil {
		s.logMaintenanceError(ctx, "jobs: audit retention sweep failed", err)
		return
	}
	if n > 0 {
		s.logger.InfoContext(ctx, "jobs: retention sweep pruned audit entries", "deleted", n)
	}
}

// pruneJobs runs the retention pass over finished jobs.
func (s *Scheduler) pruneJobs(ctx context.Context) {
	n, err := s.PruneRetention(ctx)
	if err != nil {
		s.logMaintenanceError(ctx, "jobs: retention sweep failed", err)
		return
	}
	if n == 0 {
		return
	}
	s.logger.InfoContext(ctx, "jobs: retention sweep pruned finished jobs", "deleted", n)
	if s.prunedOnItsCeiling(n) {
		// A pass that ends on its ceiling every tick is a retention window the
		// deployment can never catch up to. Saying so is the difference between a
		// knob that is working and one that is silently losing.
		s.logger.InfoContext(ctx, "jobs: retention sweep stopped on its batch ceiling",
			"deleted", n, "max_batches", s.retentionOpts.MaxBatches)
	}
}

// logMaintenanceError logs a maintenance failure, with any extra attrs after the
// error, suppressing the ones that are just the shutdown arriving, or the end
// of a leader's term.
//
// A cancelled sweep or prune is what a clean drain looks like from inside the
// activity: the batched implementations report partial progress plus the
// context error, which is correct for a caller and noise in a log. Without this
// every ordinary shutdown would gain an error line the unbounded implementation
// never produced — a new alert for a non-event. A term that ends cancels its
// passes the same way, and a pass whose fence check failed (errNotLeader) is one
// a takeover stopped; the elector logs the term's end once, at warn. A joined
// error, a tick's over several schedules say, is suppressed only when every part
// of it is such an end: one real failure among them is logged with the rest.
func (s *Scheduler) logMaintenanceError(ctx context.Context, msg string, err error, attrs ...any) {
	if onlyStopped(err) {
		return
	}
	s.logger.ErrorContext(ctx, msg, append([]any{"error", err}, attrs...)...)
}

// onlyStopped reports whether err is a pass being stopped and nothing else: a
// context's end or a lost leadership, or a join of only those. errors.Is alone
// would answer for any one part of a join.
func onlyStopped(err error) bool {
	for e := err; e != nil; e = errors.Unwrap(e) {
		if joined, ok := e.(interface{ Unwrap() []error }); ok { //nolint:errorlint // this walks the chain itself
			return !slices.ContainsFunc(joined.Unwrap(), func(part error) bool { return !onlyStopped(part) })
		}
	}
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errNotLeader)
}

// SampleHealth reads a QueueHealth gauge snapshot through the Scheduler's
// database. It parallels Tick, Sweep, ExpireJobs, and PruneRetention so the heartbeat cadence
// is testable directly, and lets a host reuse the Scheduler's db handle as the sampler behind
// a `/metrics` endpoint. With SchedulerConfig.HealthQueues set, it reads only those queues, so
// gauges sampled through it are scoped as the pulse is. It reads whether or not this Scheduler
// leads.
func (s *Scheduler) SampleHealth(ctx context.Context) (QueueHealth, error) {
	return SampleQueueHealthWithOptions(ctx, s.db, QueueHealthOpts{Queues: s.healthQueues})
}

// logHealth samples queue health and logs a one-line pulse. A sample failure is
// logged and swallowed: a transient read error must not stop the scheduler loop.
//
// The lag is logged twice: oldest_ready is a duration string for a person
// reading the log, and oldest_ready_seconds is the same value as a number, for
// a pipeline that derives metrics from log fields (a log-only deployment can
// alarm on it). It is the value the flywheel_queue_oldest_ready_seconds gauge
// reports, and it is always present, zero when nothing is ready, so every pulse
// yields a datapoint.
//
// With the stats rollup enabled it adds slow_running — a number, so a log-only
// deployment can alarm on it like the lag — and warns once per attempt the
// first time one crosses its kind's slow line. See SchedulerConfig.
func (s *Scheduler) logHealth(ctx context.Context) {
	qh, err := s.SampleHealth(ctx)
	if err != nil {
		s.logMaintenanceError(ctx, "jobs: queue health sample failed", err)
		return
	}
	attrs := []any{
		"ready", qh.Ready,
		"inflight", qh.InFlight,
		"scheduled_ahead", qh.ScheduledAhead,
		"held", qh.CountsByState[string(StateHeld)],
		"oldest_ready", qh.OldestReadyAge.String(),
		"oldest_ready_seconds", qh.OldestReadyAge.Seconds(),
		"discarded", qh.CountsByState[string(StateDiscarded)],
	}
	if s.statsInterval > 0 {
		attrs = append(attrs, "slow_running", s.countSlowRunning(ctx))
	}
	s.logger.InfoContext(ctx, "jobs: queue health", attrs...)
}

// Tick processes every due periodic definition that is active and not paused
// once, and reports how many jobs were enqueued. A paused definition is passed
// over and its next_run_at left where the pause found it; ResumePeriodic moves
// it past now. Now is read once for the tick: on PostgreSQL the database's
// now(), unless the context carries a clock (clock.WithClock), and on SQLite
// the process's clock.
//
// The definitions fire in the order they were due, and those due at the same time
// in the order of their slugs. Their jobs then run as any others do, by priority.
//
// Each definition's policies decide which of its due buckets enqueue: its
// catch-up policy which missed buckets it fires, and its overlap policy
// whether a bucket fires while an earlier fire is live (see
// PeriodicSpec.CatchUp and Overlap). A bucket a policy skips moves the cursor
// past it like one that fired, is not remembered in the definition's history,
// and is logged at debug ("jobs: periodic fire skipped").
//
// Tick fires whether or not this Scheduler leads: the election gates only the
// activities Run drives, so a host that ticks by hand keeps doing so. Each fire
// is idempotent on its bucket's unique key, so a Tick beside the leader's own
// enqueues no bucket twice.
//
// A test of a schedule doesn't need it: flywheeltest.New takes the same
// SchedulerConfig, and its Env.Advance moves time to each fire.
func (s *Scheduler) Tick(ctx context.Context) (int, error) {
	if err := ensureUTCTimes(ctx, ctx, s.db, s.logger); err != nil {
		return 0, err
	}
	ctx = withDefaultWakeups(ctx, s.wakeups)
	ex := withSQLiteTimes(s.db)
	// One now for the whole tick: on PostgreSQL the database's, so whether a
	// definition is due, its buckets and its next fire follow the database's
	// clock and not this process's.
	ctx, now, err := pinNow(ctx, ex)
	if err != nil {
		return 0, fmt.Errorf("jobs: load due periodics: %w", err)
	}
	defs, err := queryPeriodics(ctx, ex, duePeriodicsSQL, true, now)
	if err != nil {
		return 0, fmt.Errorf("jobs: load due periodics: %w", err)
	}

	// Each definition is fired in isolation: one broken definition (e.g. an
	// invalid cron that slipped past write-time validation) must not starve the
	// healthy definitions scanned after it. Errors are aggregated and still
	// returned so a caller and the scheduler log see every failure.
	enqueued := 0
	var errs []error
	for i := range defs {
		n, err := s.fire(ctx, defs[i], now)
		enqueued += n
		if err != nil {
			errs = append(errs, err)
		}
	}
	return enqueued, errors.Join(errs...)
}

// duePeriodicsSQL reads the definitions a tick fires: active ($1, bound true),
// not paused, and due at $2, the tick's now. The order is for the caller of Tick:
// without one, PostgreSQL gives the rows in another order once an update has moved
// one.
const duePeriodicsSQL = `SELECT ` + periodicColumns + ` FROM job_periodics ` +
	`WHERE is_active = $1 AND paused_at IS NULL AND next_run_at <= $2 ORDER BY next_run_at, slug`

// Sweep reclaims jobs whose lease has expired — state running with leased_until
// in the past, which is what a job looks like when its executor died mid-attempt
// — and marks each stale run stub crashed. A reclaimed job returns to available
// unless its crashed attempt was its last, or its DriverOpts.MaxCrashes-th crash,
// which discards it, so a job whose process dies on every attempt ends after
// max_attempts crashes, or MaxCrashes when that is set, instead of looping. It is the runtime's only recovery path for work lost to a crashed
// process.
//
// It runs through the configured Driver, so a host that wrapped its Driver
// observes the sweep exactly as it observes a claim or a finalize. A lease is
// expired by the clock that set it: with a built-in driver on PostgreSQL, the
// database's now() (see Driver), so a scheduler whose clock runs ahead of the
// runners' never reclaims a lease they are still renewing.
//
// The pass is timed and reported through the configured Observer: OnSweep fires
// after every pass, carrying the duration, the reclaimed and discarded counts,
// and each reclaimed job, whether the pass succeeded or a partial batch failed.
// That keeps sweep timing in the same telemetry stream as claim and finalize
// timing. The jobs reach the event on the context this passes to Driver.Sweep
// (see SweepEvent.Jobs), and so does the Client whose InsertHook stamps what follows a
// job the pass discards.
//
// Sweep reclaims whether or not this Scheduler leads: the election gates only
// the sweep activity Run drives, so a host that sweeps by hand keeps doing so.
// Two sweeps take disjoint batches. The package-level Sweep runs the same pass
// without a Scheduler.
//
// Then it lets in the held jobs for which their limits have room (InsertOpts.Limit), on
// whatever queue. Run does that each TickInterval for the jobs that are due. What a sweep adds
// is the ones that were left behind, by a process that died just after a job of theirs had ended,
// say. It looks at up to 10,000 of the keys in use, and goes on with the others the next time. None
// of this is in the count or in the event, and a failure there is returned beside them.
func (s *Scheduler) Sweep(ctx context.Context) (int, error) {
	if err := ensureUTCTimes(ctx, ctx, s.db, s.logger); err != nil {
		return 0, err
	}
	n, err := sweepLeases(ctx, s.driver, s.client, s.wakeups, s.observer, s.logger)
	work := maintenanceContext(ctx, s.client, s.wakeups, s.logger)
	db := driverDB(s.driver, s.db)
	return n, errors.Join(err, s.keyWalk.pages(work, db, keyPages), runGate(ctx, work, db, nil, &holdSearch{}, s.tickInterval))
}

// ExpireJobs ends the jobs that still wait past their expiry, once, and returns how many. A
// runner never starts one, and until such a pass it reads as waiting. It runs the same pass as
// ExpireJobsWithOptions, whose documentation says what the end of a job writes, with the
// Scheduler's Client, Observer and Wakeups.
//
// It ends jobs whether or not this Scheduler leads: the election gates only the expiry activity
// Run drives, every ExpiryInterval. Two passes take disjoint batches.
func (s *Scheduler) ExpireJobs(ctx context.Context) (int, error) {
	return s.expire(ctx, s.observer)
}

// expire is ExpireJobs with the Observer that hears of it.
func (s *Scheduler) expire(ctx context.Context, observer Observer) (int, error) {
	if err := ensureUTCTimes(ctx, ctx, s.db, s.logger); err != nil {
		return 0, err
	}
	return expireAll(ctx, ctx, maintenanceContext(ctx, s.client, s.wakeups, s.logger), s.db, 0, observer)
}

// PruneRetention hard-deletes terminal jobs (and their job_runs and captured
// run-log lines) finalized longer ago than RetentionMaxAge, or than the MaxAge
// of the most specific of RetentionRules that matches them, in bounded batches,
// reporting how many jobs were removed. It is a no-op returning (0, nil) when
// retention is disabled, so calling it on a retention-less Scheduler can never
// delete anything.
//
// The returned count is meaningful alongside a non-nil error: committed batches
// are not rolled back by a later batch's failure.
//
// With the stats rollup enabled the pass holds for it, as
// RetentionOpts.HoldForStatsRollup does: retention never deletes a run before
// the rollup has counted it, and nothing is pruned until the rollup has run.
//
// It prunes whether or not this Scheduler leads; the election gates only the
// retention activity Run drives.
func (s *Scheduler) PruneRetention(ctx context.Context) (int64, error) {
	if s.retentionMaxAge <= 0 {
		return 0, nil
	}
	if err := ensureUTCTimes(ctx, ctx, s.db, s.logger); err != nil {
		return 0, err
	}
	opts := s.retentionOpts
	opts.HoldForStatsRollup = opts.HoldForStatsRollup || s.statsInterval > 0
	// The cutoffs count back from the database's now on PostgreSQL, read once
	// for the pass and its rules.
	ctx, now, err := pinNow(ctx, s.db)
	if err != nil {
		return 0, fmt.Errorf("flywheel: delete finished jobs: %w", err)
	}
	return DeleteFinishedJobsWithOptions(ctx, s.db, now.Add(-s.retentionMaxAge), opts)
}

// prunedOnItsCeiling reports whether a pass that deleted n rows used every
// batch it was allowed.
//
// It is an inference rather than a flag the retention pass returns, and it is
// exact about the mechanism — reaching MaxBatches × BatchSize requires every
// batch to have been full, which is the only way the loop exits on its counter
// rather than on an empty batch. It is deliberately not read as "retention is
// falling behind": a backlog that happens to be exactly that size ends on the
// ceiling and on exhaustion at once. The log line says the pass stopped on its
// ceiling, which is what was observed; a run of them across consecutive passes
// is what means the window cannot be kept.
func (s *Scheduler) prunedOnItsCeiling(n int64) bool {
	maxBatches := s.retentionOpts.MaxBatches
	return maxBatches > 0 && n == int64(maxBatches)*int64(s.retentionOpts.batchSize())
}

// fire enqueues one job per due bucket of def its policies keep, advances the
// definition's next_run_at past now, and records each bucket that enqueued in
// the definition's history. A tick whose buckets all collided, or were all
// skipped, advances the cursor alone, with one update. One whose enqueue fails
// partway records the buckets that landed and leaves the cursor for the next
// tick.
//
// The cursor follows the cadence of def, the row as the tick loaded it. When
// another writer has changed the cadence since, the cursor stored with the
// change stands, and the fires this tick made are recorded all the same.
//
// The catch-up policy picks the buckets, from the most recent missed ones,
// which the bucket arithmetic finds without listing the rest: CatchUpMissed
// keeps up to MaxCatchUp, or backfillCap; CatchUpLatest keeps the newest; and
// CatchUpNone keeps the newest only while it is within catchUpGrace of now, and
// skips it otherwise. Under OverlapSkip each fire carries the schedule's active
// key, so a bucket that meets a live fire collides like a bucket already
// enqueued and is skipped. Once one of them has fired, the rest are skipped
// without a try: its job may finish before the next insert, and free the key, and
// a schedule that was down would then run several times. A fire that had expired
// already when it was made doesn't count: nothing runs it, and the next bucket's
// insert ends it and takes the key. Each skipped bucket is
// logged at debug ("jobs: periodic fire skipped"), with its slug, bucket, and
// reason; one beyond the cap drops silently, as it always has. The insert reports
// a refusal, not which key refused it, so under OverlapSkip a bucket a concurrent
// tick already enqueued is logged as an overlap too.
//
// A row naming a policy this release does not know fails its fire with
// errPeriodicUnknownPolicy and keeps its cursor, as one with no schedule does.
func (s *Scheduler) fire(ctx context.Context, def jobPeriodicRow, now time.Time) (int, error) {
	policy, err := policyOf(def)
	if err != nil {
		return 0, err
	}
	limit := policy.limit(s.backfillCap)
	// A cron that names no zone is evaluated in the zone of the time it starts
	// from. The stored one comes back in whatever zone the database reads it in
	// (UTC on SQLite), so it takes the clock's, as it had when it was computed.
	unset := def.NextRunAt.IsZero()
	def.NextRunAt = def.NextRunAt.In(now.Location())
	var (
		buckets []time.Time
		nextRun time.Time
	)
	switch {
	case unset:
		// No fire was ever computed, so none was missed: it starts from now.
		if nextRun, err = resumedNextRun(def, now); err != nil {
			return 0, err
		}
	case def.IntervalSeconds != nil && *def.IntervalSeconds > 0:
		buckets, nextRun = intervalBuckets(def.NextRunAt, *def.IntervalSeconds, now, limit)
	case def.CronExpr != nil && *def.CronExpr != "":
		buckets, nextRun, err = cronBuckets(ctx, *def.CronExpr, def.NextRunAt, now, limit)
		if err != nil {
			return 0, err
		}
	default:
		return 0, fmt.Errorf("%w: %q", errPeriodicNoSchedule, def.Slug)
	}
	if policy.catchUp == CatchUpNone && len(buckets) > 0 && now.Sub(buckets[len(buckets)-1]) > s.catchUpGrace {
		s.logSkipped(ctx, def.Slug, buckets[len(buckets)-1], skipReasonCatchUp)
		buckets = nil
	}

	var fires []periodicFireEntry
	fired := false // whether a fire of this tick may run
	for _, bucket := range buckets {
		if policy.overlap == OverlapSkip && fired {
			s.logSkipped(ctx, def.Slug, bucket, skipReasonOverlap)
			continue
		}
		id, ok, err := s.enqueueBucket(ctx, def, bucket)
		if err != nil {
			return len(fires), errors.Join(err, s.recordPartialFires(ctx, def, fires, now))
		}
		switch {
		case ok:
			fires = append(fires, periodicFireEntry{JobID: id, FiredAt: bucket})
			fired = fired || !s.expiredBy(def.Kind, bucket, now)
		case policy.overlap == OverlapSkip:
			s.logSkipped(ctx, def.Slug, bucket, skipReasonOverlap)
		}
	}

	if len(fires) == 0 {
		_, err := updatePeriodicSameCadence(ctx, s.db, def, map[string]any{"next_run_at": nextRun, "updated_at": now})
		if err != nil {
			return 0, fmt.Errorf("jobs: advance periodic %q: %w", def.Slug, err)
		}
		return 0, nil
	}
	if err := s.recordFires(ctx, def, fires, &nextRun, now); err != nil {
		return len(fires), fmt.Errorf("jobs: advance periodic %q: %w", def.Slug, err)
	}
	return len(fires), nil
}

// expiredBy reports whether a fire of kind that is due at bucket has expired by now. A
// definition has no expiry of its own, so it is the kind's that counts (Defaults).
func (s *Scheduler) expiredBy(kind string, bucket, now time.Time) bool {
	in := s.client.withKindDefaults(kind, InsertOpts{}).ExpiresIn
	return in > 0 && !bucket.Add(in).After(now)
}

// recordFires records fires, the buckets this tick enqueued, in def's history
// and, with nextRun set, advances its next_run_at to it, in one transaction. It
// reads the row's history under a row lock on PostgreSQL, so a concurrent fire
// or TriggerPeriodic rewrites the history after this one rather than over it,
// and writes the cursor, last_enqueued_at, and the history together. A
// definition whose cadence changed since the tick loaded it keeps its cursor,
// and one deleted since stays deleted.
func (s *Scheduler) recordFires(
	ctx context.Context, def jobPeriodicRow, fires []periodicFireEntry, nextRun *time.Time, now time.Time,
) error {
	return inTx(ctx, s.db, func(ex Executor) error {
		row, found, err := lockPeriodicByID(ctx, ex, def.ID)
		if err != nil || !found {
			return err
		}
		history, err := prependFires(row.RecentJobs, fires)
		if err != nil {
			return err
		}
		updates := map[string]any{
			"updated_at":       now,
			"last_enqueued_at": now,
			"recent_jobs":      jsonOrNull(history),
		}
		if nextRun != nil && sameCadence(row, def) {
			updates["next_run_at"] = *nextRun
		}
		return updatePeriodicColumns(ctx, ex, def.ID, updates)
	})
}

// partialFiresTimeout bounds how long a tick cut short waits to record the
// fires it made.
const partialFiresTimeout = 5 * time.Second

// recordPartialFires records the fires that landed before an enqueue failed. The
// cursor stays where it is, so the next tick enqueues the rest; the buckets that
// landed collide then, which is why they are remembered here or never. It runs
// though ctx has ended, since a shutdown or the end of a leader's term is one of
// the ways an enqueue fails; a deposed leader's transaction is still refused by
// its fence.
func (s *Scheduler) recordPartialFires(ctx context.Context, def jobPeriodicRow, fires []periodicFireEntry, now time.Time) error {
	if len(fires) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), partialFiresTimeout)
	defer cancel()
	if err := s.recordFires(ctx, def, fires, nil, now); err != nil {
		return fmt.Errorf("jobs: record fires of periodic %q: %w", def.Slug, err)
	}
	return nil
}

// enqueueBucket enqueues one job for a single time bucket through the Client,
// and returns its id and true, or false when the bucket collided. The bucketed
// unique_key makes a redundant tick idempotent: a tick that fires twice — a
// restart, a clock adjustment, a backfill overlapping the live schedule —
// computes the same key for the same bucket, so the second insert collides and
// is a successful no-op rather than a duplicate run. Under OverlapSkip the job
// also carries the schedule's unique active key, so a bucket that comes due
// while an earlier fire is live collides the same way, in the same statement.
// It inserts through the Client's core rather than Enqueue, so a collision
// costs no read to name the job holding the key: a tick has no use for the holder's
// id. Under OverlapSkip it costs the read that asks whether an earlier fire has
// expired, which then is ended, is reported to the Observer as the pass would, and
// skips no bucket.
func (s *Scheduler) enqueueBucket(ctx context.Context, def jobPeriodicRow, bucket time.Time) (string, bool, error) {
	payload := []byte(def.ArgsTemplate)
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	scheduleAt := bucket
	opts := InsertOpts{
		Queue:      def.Queue,
		UniqueKey:  fmt.Sprintf("%s@%d", def.Slug, bucket.Unix()),
		ScheduleAt: &scheduleAt,
	}
	if OverlapPolicy(def.OverlapPolicy) == OverlapSkip {
		opts.UniqueActiveKey = periodicActiveKey(def.Slug)
	}
	id, held, err := s.client.insert(ctx, def.Kind, payload, opts,
		insertOrigin{source: InsertSourcePeriodic, periodicSlug: def.Slug, observer: s.observer})
	if err != nil {
		return "", false, fmt.Errorf("jobs: enqueue periodic job: %w", err)
	}
	return id, held == nil, nil
}
