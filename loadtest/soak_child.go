//go:build loadtest && unix

package loadtest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"gorm.io/gorm"
)

// The roles a soak child can play.
const (
	roleWorker    = "worker"
	roleScheduler = "scheduler"
)

// soakChildConfig is what a child reads from its stdin: everything it needs, the
// DSN included, so no credential ever passes through the environment.
type soakChildConfig struct {
	Role         string `json:"role"`
	Incarnation  string `json:"incarnation"`
	DSN          string `json:"dsn"`
	LedgerSchema string `json:"ledger_schema"`
	EffectsURL   string `json:"effects_url"`

	Queue         string `json:"queue"`
	ExecutorClass string `json:"executor_class"`
	Runners       int    `json:"runners"`
	Workers       int    `json:"workers"`
	LedgerConns   int    `json:"ledger_conns"`

	Lease        time.Duration `json:"lease"`
	Heartbeat    time.Duration `json:"heartbeat"`
	ReclaimGrace time.Duration `json:"reclaim_grace"`

	SweepInterval      time.Duration `json:"sweep_interval"`
	SweepBatchSize     int           `json:"sweep_batch_size"`
	RetentionMaxAge    time.Duration `json:"retention"`
	RetentionInterval  time.Duration `json:"retention_interval"`
	RetentionBatchSize int           `json:"retention_batch_size"`
}

// The soak's periodic definition, declared by its scheduler process.
const (
	soakPeriodicSlug  = "loadtest-soak-periodic"
	soakPeriodicEvery = 15 * time.Second
)

// soakWorkerDrainTimeout bounds a worker process's graceful stop. It is shorter
// than the supervisor's SIGTERM grace, so a stop that drains is never cut short
// by the SIGKILL behind it.
const soakWorkerDrainTimeout = 20 * time.Second

// soakStatsEvery is how often a child reports its SOAK stats line.
const soakStatsEvery = 10 * time.Second

// RunSoakChild runs one soak child process: a worker node or the scheduler, as
// the configuration on the first line of stdin says. It stops gracefully on
// SIGTERM, SIGINT, or the end of stdin, which is how a child notices that its
// supervisor has gone, and returns the process's exit status: 0 for a clean stop.
//
// A program that runs soaks must call it first thing when SoakChildEnv is set, as
// cmd/scenario does, because the soak starts its children by re-running the
// program that runs it.
func RunSoakChild(ctx context.Context, stdin io.Reader, stdout, stderr io.Writer) int {
	logger := slog.New(slog.NewTextHandler(stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))

	br := bufio.NewReader(stdin)
	line, err := br.ReadBytes('\n')
	if err != nil {
		logger.Error("soak: read the child configuration", "error", err)
		return 2
	}
	var cfg soakChildConfig
	if err := json.Unmarshal(line, &cfg); err != nil {
		logger.Error("soak: decode the child configuration", "error", err)
		return 2
	}
	logger = logger.With("incarnation", cfg.Incarnation)

	ctx, stop := signal.NotifyContext(ctx, syscall.SIGTERM, os.Interrupt)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		// The supervisor never writes again: the end of stdin means it is gone.
		_, _ = io.Copy(io.Discard, br)
		logger.Info("soak: stdin closed; stopping")
		cancel()
	}()

	out := &protocolWriter{w: stdout}
	switch cfg.Role {
	case roleWorker:
		err = runSoakWorker(ctx, cfg, out, logger)
	case roleScheduler:
		err = runSoakScheduler(ctx, cfg, out, logger)
	default:
		err = fmt.Errorf("loadtest: unknown soak role %q: %w", cfg.Role, ErrInvalidConfig)
	}
	if err != nil {
		logger.Error("soak: child failed", "error", err)
		return 1
	}
	logger.Info("soak: child stopped")
	return 0
}

// protocolWriter writes the SOAK lines a child reports on stdout, one at a time.
type protocolWriter struct {
	mu sync.Mutex
	w  io.Writer
}

// line writes one protocol line.
func (p *protocolWriter) line(format string, args ...any) {
	p.mu.Lock()
	defer p.mu.Unlock()
	_, _ = fmt.Fprintf(p.w, "SOAK "+format+"\n", args...)
}

// stats reports the child's resource use and its runners' totals every
// soakStatsEvery until ctx ends.
func (p *protocolWriter) stats(ctx context.Context, db *gorm.DB, claims, superseded *atomic.Int64) {
	ticker := time.NewTicker(soakStatsEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		st := soakStats{Goroutines: runtime.NumGoroutine()}
		if rss, ok := currentRSS(); ok {
			st.RSS = rss
		}
		if sqlDB, err := db.DB(); err == nil {
			ds := sqlDB.Stats()
			st.Open, st.InUse, st.WaitCount = ds.OpenConnections, ds.InUse, ds.WaitCount
		}
		if claims != nil {
			st.Claims = claims.Load()
		}
		if superseded != nil {
			st.Superseded = superseded.Load()
		}
		if data, err := json.Marshal(st); err == nil {
			p.line("stats %s", data)
		}
	}
}

// soakObserver counts what the stats line reports: claimed jobs and superseded
// attempts. Every method returns at once: the runner calls them on its dispatch
// path.
type soakObserver struct {
	claims     atomic.Int64
	superseded atomic.Int64
}

func (o *soakObserver) OnClaim(_ context.Context, ev flywheel.ClaimEvent) {
	o.claims.Add(int64(ev.Claimed))
}

func (*soakObserver) OnStart(context.Context, flywheel.JobEvent) {}

func (*soakObserver) OnFinish(context.Context, flywheel.FinishEvent) {}

func (*soakObserver) OnRetry(context.Context, flywheel.RetryEvent) {}

func (o *soakObserver) OnSupersede(context.Context, flywheel.SupersedeEvent) { o.superseded.Add(1) }

func (*soakObserver) OnSweep(context.Context, flywheel.SweepEvent) {}

// pingTimeout bounds a child's first contact with the database.
const pingTimeout = 30 * time.Second

// runSoakWorker runs a worker process: a Node with runners and no scheduler, on
// the runtime's defaults, so the soak measures what a host runs. It returns nil
// once a stop has drained.
func runSoakWorker(ctx context.Context, cfg soakChildConfig, out *protocolWriter, logger *slog.Logger) error {
	work, err := openPool(cfg.DSN, cfg.Runners*(cfg.Workers+1))
	if err != nil {
		return err
	}
	defer closeGorm(work)

	pcfg, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return fmt.Errorf("loadtest: parse the ledger DSN: %w", err)
	}
	pcfg.MaxConns = int32(max(cfg.LedgerConns, 1)) //nolint:gosec // a small pool size
	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	defer cancelPing()
	ledgerPool, err := pgxpool.NewWithConfig(pingCtx, pcfg)
	if err != nil {
		return fmt.Errorf("loadtest: open the ledger pool: %w", err)
	}
	defer ledgerPool.Close()
	if err := ledgerPool.Ping(pingCtx); err != nil {
		return fmt.Errorf("loadtest: reach the database: %w", err)
	}

	driver := flywheel.NewPostgresDriverWithOptions(executorOf(work), flywheel.DriverOpts{ReclaimGrace: cfg.ReclaimGrace})
	registry := flywheel.NewRegistry()
	flywheel.Register(registry, soakWorker{
		ledger:  newLedgerWriter(ledgerPool, cfg.LedgerSchema, cfg.Incarnation, logger),
		effects: &effectsClient{url: cfg.EffectsURL, http: &http.Client{Timeout: 5 * time.Second}},
	})
	obs := &soakObserver{}
	runners := make([]flywheel.RunnerConfig, cfg.Runners)
	for i := range runners {
		runners[i] = flywheel.RunnerConfig{
			Name:              fmt.Sprintf("soak-%d", i),
			DB:                executorOf(work),
			Driver:            driver,
			Registry:          registry,
			Queues:            []string{cfg.Queue},
			ExecutorClass:     flywheel.ExecutorClass(cfg.ExecutorClass),
			Concurrency:       cfg.Workers,
			LeaseDuration:     cfg.Lease,
			HeartbeatInterval: cfg.Heartbeat,
			Observer:          obs,
			Logger:            logger,
		}
	}
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: runners, Logger: logger, DrainTimeout: soakWorkerDrainTimeout,
	})
	if err != nil {
		return fmt.Errorf("loadtest: build the worker node: %w", err)
	}

	out.line("ready")
	statsCtx, stopStats := context.WithCancel(ctx)
	defer stopStats()
	go out.stats(statsCtx, work, &obs.claims, &obs.superseded)

	if err := node.Run(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return fmt.Errorf("loadtest: worker node: %w", err)
	}
	return nil
}

// runSoakScheduler runs the scheduler process: a bare Scheduler running the
// lease sweep, retention, and one periodic definition.
func runSoakScheduler(ctx context.Context, cfg soakChildConfig, out *protocolWriter, logger *slog.Logger) error {
	db, err := openPool(cfg.DSN, soakSchedulerConnections)
	if err != nil {
		return err
	}
	defer closeGorm(db)
	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	defer cancelPing()
	sqlDB, err := db.DB()
	if err == nil {
		err = sqlDB.PingContext(pingCtx)
	}
	if err != nil {
		return fmt.Errorf("loadtest: reach the database: %w", err)
	}

	inner := flywheel.NewPostgresDriverWithOptions(executorOf(db), flywheel.DriverOpts{
		ReclaimGrace: cfg.ReclaimGrace, SweepBatchSize: cfg.SweepBatchSize,
	})
	args, err := json.Marshal(soakArgs{B: behaviorPeriodic, W: fastWorkMillis, I: noChildIndex})
	if err != nil {
		return fmt.Errorf("loadtest: encode the periodic's args: %w", err)
	}
	sched, err := flywheel.NewSchedulerWithConfig(flywheel.SchedulerConfig{
		DB:                 executorOf(db),
		Client:             flywheel.NewClient(executorOf(db)),
		Driver:             &sweepReporter{Driver: inner, out: out},
		Logger:             logger,
		SweepInterval:      cfg.SweepInterval,
		RetentionMaxAge:    cfg.RetentionMaxAge,
		RetentionInterval:  cfg.RetentionInterval,
		RetentionBatchSize: cfg.RetentionBatchSize,
		Periodics: []flywheel.PeriodicSpec{{
			Slug: soakPeriodicSlug, Kind: soakKind, Queue: cfg.Queue, ArgsTemplate: args,
			Every: soakPeriodicEvery, Active: true,
		}},
	})
	if err != nil {
		return fmt.Errorf("loadtest: build the scheduler: %w", err)
	}

	out.line("ready")
	statsCtx, stopStats := context.WithCancel(ctx)
	defer stopStats()
	go out.stats(statsCtx, db, nil, nil)

	if err := sched.Run(ctx); err != nil && ctx.Err() == nil {
		return fmt.Errorf("loadtest: scheduler: %w", err)
	}
	return nil
}

// sweepReporter reports each successful lease sweep on the scheduler's stdout:
// how many leases it reclaimed, and when it started, in Unix nanoseconds.
//
// It wraps the Driver rather than listening on the Observer because the
// Observer's OnSweep fires after a failed pass too: a recovery window closed by
// a sweep that could not reach the database would be closed by nothing.
//
// It reports the start, not the moment the line is read, because a recovery
// window asks for a sweep that ran after the fault: a sweep that began before
// it and finished just after proves nothing about the scheduler's recovery.
// Every soak process runs on one host, so the supervisor can compare the
// instant with its own.
type sweepReporter struct {
	flywheel.Driver
	out *protocolWriter
}

// Sweep runs the sweep and reports it when it worked.
func (s *sweepReporter) Sweep(ctx context.Context, now time.Time) (int, error) {
	start := time.Now()
	n, err := s.Driver.Sweep(ctx, now)
	if err == nil {
		s.out.line("swept %d %d", n, start.UnixNano())
	}
	return n, err //nolint:wrapcheck // a decorator returns the wrapped driver's result unchanged
}

// closeGorm closes a GORM pool's connections.
func closeGorm(db *gorm.DB) {
	if sqlDB, err := db.DB(); err == nil {
		_ = sqlDB.Close()
	}
}
