package core

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// anomalyRecencyWindow bounds which newly rolled hours the anomaly log
// evaluates: an hour that ended longer ago than this was rolled as part of a
// catch-up over old history, and warning about it now would page someone for the
// past.
const anomalyRecencyWindow = 6 * time.Hour

// slowRunScanLimit bounds the running attempts one heartbeat compares to their
// baselines. The page is longest-running first, so the slow ones come first.
const slowRunScanLimit = 1000

// backfillRecheck is how long after its first backfill a Scheduler backfills
// once more. The first pass covers history; the second covers the runs an older
// binary finalized after the first — the window a rolling deploy keeps both
// binaries running — which is minutes, not hours.
const backfillRecheck = 10 * time.Minute

// statsState is the Scheduler's in-memory stats state, shared by the rollup
// activity and the heartbeat, which run on different goroutines.
type statsState struct {
	// backfills counts the BackfillRunFinishes passes this Scheduler completed,
	// and firstBackfill is when the first one did: the rollup backfills on its
	// first pass and once more backfillRecheck later, then never again.
	backfills     atomic.Int32
	firstBackfill atomic.Int64

	mu sync.Mutex
	// baselines is the per-kind baseline cache the heartbeat compares running
	// attempts to, refreshed after every rollup pass; loaded marks it populated.
	baselines map[string]Baseline
	loaded    bool
	// warned is the set of run ids already logged as slow, so each slow attempt
	// warns once. It is pruned to the attempts still running on every pulse,
	// which keeps it as small as the running set.
	warned map[string]struct{}
}

// configureStats resolves the stats fields of cfg onto s, applying defaults, and
// rejects a retention window, RetentionMaxAge or a rule's, too short for the
// rollup to count a run before retention deletes it.
func (s *Scheduler) configureStats(cfg SchedulerConfig) error {
	if cfg.StatsRollupInterval <= 0 {
		return nil
	}
	s.statsInterval = cfg.StatsRollupInterval
	s.statsAnomalyLog = cfg.StatsAnomalyLog
	s.statsCfg = rollupConfig{
		grace:     cfg.StatsRollupGrace,
		maxHours:  cfg.StatsMaxHoursPerPass,
		retention: cfg.StatsRetention,
	}
	if s.statsCfg.grace <= 0 {
		s.statsCfg.grace = defaultStatsRollupGrace
	}
	if s.statsCfg.maxHours <= 0 {
		s.statsCfg.maxHours = defaultStatsMaxHoursPerPass
	}
	if s.statsCfg.retention <= 0 {
		s.statsCfg.retention = defaultStatsRetention
	}
	if s.retentionMaxAge > 0 && s.retentionMaxAge < time.Hour+s.statsCfg.grace {
		return fmt.Errorf(
			"jobs: scheduler config: RetentionMaxAge %s is shorter than one hour plus StatsRollupGrace (%s), "+
				"so retention would delete runs before the stats rollup could count them: %w",
			s.retentionMaxAge, s.statsCfg.grace, ErrValidation,
		)
	}
	for i, rule := range s.retentionOpts.Rules {
		if rule.MaxAge < time.Hour+s.statsCfg.grace {
			return fmt.Errorf(
				"jobs: scheduler config: RetentionRules[%d]'s MaxAge %s is shorter than one hour plus "+
					"StatsRollupGrace (%s), so retention would delete runs before the stats rollup could count them: %w",
				i, rule.MaxAge, s.statsCfg.grace, ErrValidation,
			)
		}
	}
	s.stats.warned = map[string]struct{}{}
	return nil
}

// runPathTables are the tables the run path writes: a claim and a finalize
// write jobs, the stub insert and the finalize job_runs, and the finalize logs
// to job_run_finishes in the same transaction. The lease sweep writes the same
// three when it crashes a stub. And a Runner and a Scheduler both let held jobs in
// by the rules in job_limits, keep what they need to know of a key in job_keys,
// and look at the keys that job_key_nudges names.
func runPathTables() []string {
	return []string{"jobs", "job_runs", "job_run_finishes", "job_limits", "job_keys", "job_key_nudges"}
}

// checkSchema is the Scheduler's startup schema probe. Its lease sweep writes
// the run path's tables, so they must carry every column it names, or each
// sweep would fail and a crashed worker's jobs would stay running for good; its
// tick reads job_periodics, filtering on paused_at, and what lets held jobs in
// reads the paused queues in job_queues, so those tables must carry
// every column too; with the rollup enabled, so must the two rollup tables and
// job_error_groups_hourly, which the rollup writes with each hour; with
// RetentionMaxAge set, the retention pass deletes each job's run-log lines with
// its runs, so job_run_logs must exist; with AuditRetention set, the retention
// pass prunes job_audit, so it must exist; with QueueSampleInterval set, so
// must job_queue_samples, which the sampling activity writes; and with the
// election on, so must job_leaders, whose lease every leader-only pass checks.
// A gap fails Run before any activity starts, rather than logging the same
// failure every tick. See probeSchema for why an unreachable database is not a
// failure here. A database a Node has already found whole isn't read again
// (TrustSchedulerSchema).
func (s *Scheduler) checkSchema(ctx context.Context) error {
	if isSameHandle(s.db, s.trusted) {
		return nil
	}
	tables := append(runPathTables(), "job_periodics", "job_queues")
	if s.statsInterval > 0 {
		tables = append(tables, "job_stats_hourly", "job_stats_progress", "job_error_groups_hourly")
	}
	if s.retentionMaxAge > 0 {
		tables = append(tables, "job_run_logs")
	}
	if s.auditRetention > 0 {
		tables = append(tables, "job_audit")
	}
	if s.queueSampleInterval > 0 {
		tables = append(tables, "job_queue_samples")
	}
	if s.elector != nil {
		tables = append(tables, "job_leaders")
	}
	if _, err := probeSchema(ctx, s.db, tables...); err != nil {
		return fmt.Errorf("jobs: scheduler schema check: %w", err)
	}
	return nil
}

// RollupStats runs one stats rollup pass: it rolls up the closed hours of
// job_runs past the watermark into job_stats_hourly — and, when the hours the
// rollups cover start later than StatsRetention reaches, the hours before them —
// at most StatsMaxHoursPerPass of them, then prunes rollup rows older than
// StatsRetention. Which hours are covered is recorded in job_stats_progress.
//
// It also completes an upgrade on its own. Its first call backfills the finish
// log for runs an older release finalized (BackfillRunFinishes, which on SQLite
// first rewrites in UTC any time stored in another zone), and a call ten minutes later does it
// once more, for runs an older binary finalized while a rolling deploy kept both
// running; a backfilled run in an hour already rolled up is counted by
// re-rolling the hour. Each backfill first checks, in one statement, whether any
// run lacks its entry, and stops there when none does — after the upgrade,
// always.
//
// It parallels Tick, Sweep, and PruneRetention: the stats activity calls it on
// every StatsRollupInterval tick, and a host that drives its own maintenance
// loop can call it directly. It runs whether or not the activity is enabled,
// with the defaults filled in for any stats field left zero, and whether or not
// this Scheduler leads.
func (s *Scheduler) RollupStats(ctx context.Context) (RollupResult, error) {
	if err := s.backfillIfDue(ctx); err != nil {
		return RollupResult{}, fmt.Errorf("jobs: stats rollup: %w", err)
	}
	cfg := s.statsCfg
	if cfg.grace <= 0 {
		cfg.grace = defaultStatsRollupGrace
	}
	if cfg.maxHours <= 0 {
		cfg.maxHours = defaultStatsMaxHoursPerPass
	}
	if cfg.retention <= 0 {
		cfg.retention = defaultStatsRetention
	}
	// The hours a pass may close count back from the database's now on
	// PostgreSQL, read once, unless the context carries a clock: a scheduler
	// whose clock runs ahead never closes an hour the database is still in.
	ctx, now, err := pinNow(ctx, s.db)
	if err != nil {
		return RollupResult{}, fmt.Errorf("jobs: stats rollup: %w", err)
	}
	res, err := rollupPass(ctx, s.db, now, cfg)
	if err != nil {
		return res, fmt.Errorf("jobs: stats rollup: %w", err)
	}
	return res, nil
}

// backfillIfDue runs BackfillRunFinishes on the first rollup pass and once more
// backfillRecheck after it. The recheck is timed on the wall clock, not the
// context clock: it bounds a real deploy's overlap, and a test driving a fixed
// clock must not be able to suppress it.
func (s *Scheduler) backfillIfDue(ctx context.Context) error {
	switch n := s.stats.backfills.Load(); {
	case n == 0:
	case n == 1 && time.Since(time.Unix(0, s.stats.firstBackfill.Load())) >= backfillRecheck:
	default:
		return nil
	}
	if _, err := BackfillRunFinishes(ctx, s.db); err != nil {
		return err
	}
	if s.stats.backfills.Add(1) == 1 {
		s.stats.firstBackfill.Store(time.Now().UnixNano())
	}
	return nil
}

// rollupOnce is the stats activity's pass: roll up, refresh the baseline cache
// the heartbeat reads, and — when enabled and caught up — log anomaly onsets
// for the hours just rolled.
func (s *Scheduler) rollupOnce(ctx context.Context) {
	res, err := s.RollupStats(ctx)
	if err != nil {
		s.logMaintenanceError(ctx, "jobs: stats rollup failed", err)
		return
	}
	if !res.CaughtUp {
		// Saying so is what tells an operator why Stats still returns
		// ErrStatsNotRolledUp for a long window: the backfill is in progress.
		s.logger.InfoContext(ctx, "jobs: stats rollup catching up",
			"hours", res.Hours, "rolled_through", res.Watermark)
	}
	s.refreshBaselines(ctx)
	if s.statsAnomalyLog && res.CaughtUp {
		s.logAnomalies(ctx, res.Rolled)
	}
}

// refreshBaselines reloads the per-kind baseline cache. A failed read keeps the
// previous cache: a stale baseline is better than none for a heartbeat field.
func (s *Scheduler) refreshBaselines(ctx context.Context) {
	list, err := Baselines(ctx, s.db, 0)
	if err != nil {
		s.logMaintenanceError(ctx, "jobs: stats baseline refresh failed", err)
		return
	}
	s.stats.mu.Lock()
	s.stats.baselines = baselineMap(list)
	s.stats.loaded = true
	s.stats.mu.Unlock()
}

// cachedBaselines returns the baseline cache, loading it on first use so a
// heartbeat that fires before the first rollup pass still has one.
func (s *Scheduler) cachedBaselines(ctx context.Context) map[string]Baseline {
	s.stats.mu.Lock()
	loaded := s.stats.loaded
	s.stats.mu.Unlock()
	if !loaded {
		s.refreshBaselines(ctx)
	}
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	return s.stats.baselines
}

// countSlowRunning counts running attempts past their kind's slow line and warns
// once for each that is new. A read failure is logged and counts zero: the
// heartbeat must keep pulsing through a transient error.
func (s *Scheduler) countSlowRunning(ctx context.Context) int {
	baselines := s.cachedBaselines(ctx)
	if len(baselines) == 0 {
		return 0
	}
	running, err := listRunning(ctx, s.db, ListRunningParams{Limit: slowRunScanLimit}, baselines)
	if err != nil {
		s.logger.ErrorContext(ctx, "jobs: slow-run check failed", "error", err)
		return 0
	}
	s.stats.mu.Lock()
	defer s.stats.mu.Unlock()
	still := make(map[string]struct{}, len(s.stats.warned))
	slow := 0
	for i := range running {
		r := running[i]
		if !r.Slow {
			continue
		}
		slow++
		still[r.RunID] = struct{}{}
		if _, seen := s.stats.warned[r.RunID]; seen {
			continue
		}
		s.logger.WarnContext(ctx, "jobs: run is far slower than its kind's baseline",
			"job_id", r.JobID, "run_id", r.RunID, "kind", r.Kind, "queue", r.Queue,
			"attempt", r.Attempt, "elapsed", r.Elapsed.String(),
			"baseline_p99", r.BaselineP99.String(),
			"threshold", slowRunThreshold(*r.BaselineP99).String())
	}
	s.stats.warned = still
	return slow
}

// logAnomalies evaluates each newly rolled, recent hour and warns once for each
// anomaly's onset. Each hour is rolled once, so each (kind, signal, hour) is
// evaluated once, which is what deduplicates the warnings.
func (s *Scheduler) logAnomalies(ctx context.Context, rolled []time.Time) {
	now := processNow(ctx)
	for _, hour := range rolled {
		if now.Sub(hour.Add(time.Hour)) > anomalyRecencyWindow {
			continue
		}
		found, err := Anomalies(ctx, s.db, AnomalyParams{Hour: hour})
		if err != nil {
			s.logMaintenanceError(ctx, "jobs: stats anomaly check failed", err)
			return
		}
		for _, a := range found {
			if !a.Onset {
				continue
			}
			s.logger.WarnContext(ctx, "jobs: stats anomaly",
				"kind", a.Kind, "signal", string(a.Signal), "hour", a.Hour,
				"metric", a.Metric, "recent", a.Recent, "baseline", a.Baseline,
				"ratio", a.Ratio, "samples", a.Samples, "baseline_samples", a.BaselineSamples)
		}
	}
}
