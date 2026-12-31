package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/observers"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/spf13/cobra"
)

// newServeCmd builds `flywheel serve`: the local daemon. It validates the config,
// migrates the schema, disables the schedules the config no longer names, and
// runs the runners and the scheduler — which applies the config's schedules on
// start and re-creates any that go missing — until SIGINT/SIGTERM, draining
// in-flight work on the way out, for at most runtime.drain_timeout, or
// --drain-timeout, or until a second signal. A SIGHUP reloads the config meanwhile
// (reloader). Its role (runtime.role, or --role) runs the runners alone or the
// scheduler alone instead.
func newServeCmd(configPath *string) *cobra.Command {
	var role, drainTimeout string
	cmd := &cobra.Command{
		Use:   "serve",
		Short: "Run the job runtime (runners + scheduler) until interrupted",
		Long: "Run the job runtime until interrupted: the runners that claim and run jobs, and the scheduler, " +
			"which fires the schedules, runs the lease sweep and the maintenance, and ends the jobs that " +
			"did not start before their expiry.\n\n" +
			"Schedulers on one database elect a leader that does their work, so several serve processes are " +
			"safe. --role (or runtime.role) separates the load: runner runs only the runners, scheduler only " +
			"the scheduler, all (the default) both.\n\n" +
			"SIGINT or SIGTERM stops it: no new job starts, and it waits for the running ones, for at most " +
			"--drain-timeout (or runtime.drain_timeout). When that passes, or on a second signal, it interrupts " +
			"them, which kills their commands and puts the jobs back in the queue, and exits.\n\n" +
			"SIGHUP makes it read the config file again and apply its schedules, secrets and log.level. A file " +
			"with a mistake in it changes nothing, and running jobs are not disturbed. The log names what " +
			"needs a restart. Started from a terminal, it stops on SIGHUP instead, since the terminal has closed.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			overrides, err := parseServeOverrides(role, drainTimeout)
			if err != nil {
				return err
			}
			ctx, signals, release := listenForSignals(cmd.Context())
			defer release()
			cfg, db, err := loadAndOpen(ctx, *configPath)
			if err != nil {
				return err
			}
			overrides.apply(cfg)
			err = serve(ctx, serveHost{
				db: db.ex, driver: db.driver, file: configFile{path: *configPath, overrides: overrides},
				signals: signals, log: os.Stderr,
			}, cfg)
			closeAfterServe(db, err)
			return err
		},
	}
	cmd.Flags().StringVar(&role, "role", "",
		"what to run: all (the runners and the scheduler), runner, or scheduler; overrides runtime.role")
	cmd.Flags().StringVar(&drainTimeout, "drain-timeout", "",
		"how long a stop waits for running jobs before it interrupts them (e.g. 15s; 0s waits without limit); overrides runtime.drain_timeout")
	return cmd
}

// serveOverrides are what serve's flags say over its config file.
type serveOverrides struct {
	role         string // empty leaves the file's
	drainTimeout *Duration
}

// parseServeOverrides reads the flags, an empty one of which was not given.
func parseServeOverrides(role, drainTimeout string) (serveOverrides, error) {
	overrides := serveOverrides{role: role}
	if role != "" {
		if err := validateRole("--role", role); err != nil {
			return overrides, err
		}
	}
	if drainTimeout != "" {
		limit, err := parseHumanDuration(drainTimeout)
		if err != nil {
			return overrides, fmt.Errorf("invalid --drain-timeout %q: %w", drainTimeout, err)
		}
		if limit < 0 {
			return overrides, fmt.Errorf("invalid --drain-timeout %q: must not be negative", drainTimeout)
		}
		overrides.drainTimeout = (*Duration)(&limit)
	}
	return overrides, nil
}

// apply sets the overrides on cfg.
func (o serveOverrides) apply(cfg *Config) {
	if o.role != "" {
		cfg.Runtime.Role = o.role
	}
	if o.drainTimeout != nil {
		cfg.Runtime.DrainTimeout = *o.drainTimeout
	}
}

// serveHost is what a serve runs on, besides its config.
type serveHost struct {
	db     flywheel.Executor
	driver flywheel.Driver
	// file is where the config came from, and a reload finds it again.
	file    configFile
	signals serveSignals
	// log is where the log and the banner go.
	log io.Writer
}

// serve builds the Node, migrates, disables the schedules the config no longer
// names, and runs the Node until ctx is cancelled or a signal stops it. A signal can
// also make it read the config again (reloader). It is the testable core of the serve
// command, taking an already-open db so its build, migrate, and orphan-disable error
// branches can be exercised with an injected executor.
//
// Every role migrates. Only a role that runs the scheduler disables the
// schedules the config no longer names: the schedules are the scheduler's, and
// a runner's config need not declare them.
//
// The secrets are checked and the Node is built first because that is what
// validates the config — the declared schedules included — and it does no I/O: a
// config serve refuses leaves the database exactly as it was, with no DDL run and
// no row disabled.
// The Node's scheduler applies the declared schedules itself when it starts.
func serve(ctx context.Context, host serveHost, cfg *Config) error {
	db, driver := host.db, host.driver
	level := new(slog.LevelVar)
	level.Set(parseLevel(cfg.Log.Level))
	logger := slog.New(newLogHandler(host.log, cfg.Log, level))
	secrets, err := newServeSecrets(cfg)
	if err != nil {
		return fmt.Errorf("config: %w", err)
	}
	statsRollup, rollupOff := cfg.Runtime.effectiveStatsRollup()
	if rollupOff != "" {
		logger.Warn("flywheel serve: stats rollup disabled", "reason", rollupOff)
	}
	node, err := newServeNode(cfg, db, driver, logger, secrets)
	if err != nil {
		return err
	}
	if err := migrateOnStart(ctx, db); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}
	if cfg.Runtime.runsScheduler() {
		if err := disableOrphanSchedules(ctx, db, cfg); err != nil {
			return err
		}
	}

	writeServeBanner(host.log, cfg)
	if cfg.Runtime.runsRunner() {
		logSecretProblems(logger, secrets)
	}
	logger.Info("flywheel serve: started",
		"version", resolveVersion(),
		"role", cfg.Runtime.Role,
		"db", dbLabel(cfg),
		"queues", cfg.Runtime.Queues,
		"runners", cfg.Runtime.describeRunners(dialectOfExecutor(db)),
		"concurrency", cfg.Runtime.Concurrency,
		"schedules", len(cfg.Schedules),
		"drain_timeout", cfg.Runtime.DrainTimeout.Std().String(),
		"retention", cfg.Runtime.Retention.Std().String(),
		"stats_rollup", statsRollup.String(),
		"schedule_reconcile", cfg.Runtime.scheduleReconcileInterval().String(),
		"metrics_addr", cfg.Runtime.MetricsAddr,
		"sighup", string(host.signals.hangup))
	reloads := &reloader{
		file: host.file, db: db, driver: driver, node: node, secrets: secrets, level: level, logger: logger,
		timeout: reloadTimeout, running: cfg,
	}
	return runUntilStopped(ctx, host.signals, node.Run, reloads.reload, cfg.Runtime.DrainTimeout.Std(), node.Interrupt, logger)
}

// logSecretProblems reads every declared secret, and logs one line for each that a
// job would not find, or whose value is too short to hide in what a job prints. One
// bad file must not stop the schedules that do not use it, so none of them stops
// serve. Reading them all also makes the workers hide a value in the output of a job
// that did not ask for it.
func logSecretProblems(logger *slog.Logger, secrets *workers.Secrets) {
	for _, problem := range secrets.Check() {
		logger.Warn("flywheel serve: a declared secret has a problem", "error", problem)
	}
}

// validateServeConfig reports whether serve would accept cfg, by checking its
// schedules against its secrets and building the Node it would run over db and
// driver, which it discards. That does no I/O, so it reads and writes nothing, the
// secrets included.
func validateServeConfig(cfg *Config, db flywheel.Executor, driver flywheel.Driver) error {
	secrets, err := newServeSecrets(cfg)
	if err != nil {
		return err
	}
	_, err = newServeNode(cfg, db, driver, slog.New(slog.DiscardHandler), secrets)
	return err
}

// newServeNode builds the daemon's Node from cfg (serveNodeConfig). Construction is where
// an invalid combination of settings — or a malformed schedule — is refused, so it is
// separate from what serve does with the Node: a reload and doctor build one too, to
// refuse what a start would. It does no I/O.
func newServeNode(
	cfg *Config, db flywheel.Executor, driver flywheel.Driver, logger *slog.Logger, secrets *workers.Secrets,
) (*flywheel.Node, error) {
	node, err := serveNodeConfig(cfg, db, driver, logger, secrets)
	if err != nil {
		return nil, err
	}
	return flywheel.NewNode(node)
}

// serveNodeConfig is the configuration of the daemon's Node: the runners over the
// configured queues (serveRunnerConfigs) and the scheduler, with the config's schedules
// declared, or the one of the two its role runs. Its workers resolve references through
// secrets.
func serveNodeConfig(
	cfg *Config, db flywheel.Executor, driver flywheel.Driver, logger *slog.Logger, secrets *workers.Secrets,
) (flywheel.NodeConfig, error) {
	// Wire telemetry by default: a process-lifetime metrics recorder behind a
	// fan-out observer (structured debug logs + counters), so every consumer
	// gets telemetry for free without hand-rolling and wiring an adapter.
	mem := observers.NewMemRecorder()
	obs := observers.NewMulti(observers.NewSlog(logger), observers.NewMetrics(mem))

	// The metrics HTTP server is opt-in: only with a configured address does
	// the Node expose /healthz, /readyz, and /metrics.
	health := flywheel.HealthConfig{}
	if cfg.Runtime.MetricsAddr != "" {
		health.Addr = cfg.Runtime.MetricsAddr
		health.MetricsHandler = observers.MetricsHandler(mem, func(ctx context.Context) (flywheel.QueueHealth, error) {
			return flywheel.SampleQueueHealth(ctx, db)
		})
	}

	registry := buildRegistry(cfg, secrets)
	var scheduler *flywheel.SchedulerConfig
	if cfg.Runtime.runsScheduler() {
		var err error
		if scheduler, err = serveSchedulerConfig(cfg, db, driver, logger, obs, registry); err != nil {
			return flywheel.NodeConfig{}, err
		}
	}
	return flywheel.NodeConfig{
		Runners:   serveRunnerConfigs(cfg, db, driver, logger, obs, registry),
		Scheduler: scheduler,
		Health:    health,
		Logger:    logger,
		// No limit here: how long a stop waits, and what ends it, is for
		// runUntilStopped, which knows the signals and runtime.drain_timeout.
		DrainTimeout: -1,
	}, nil
}

// serveRunnerConfigs builds the runners cfg's role runs over db: none for the
// scheduler role, else one per set of queues in the runner layout. Each has
// runtime.concurrency slots of its own, and the runners of a split layout are
// named after their queue. They share one registry, driver, logger and observer.
func serveRunnerConfigs(
	cfg *Config, db flywheel.Executor, driver flywheel.Driver, logger *slog.Logger, obs flywheel.Observer,
	registry *flywheel.Registry,
) []flywheel.RunnerConfig {
	if !cfg.Runtime.runsRunner() {
		return nil
	}
	dialect := dialectOfExecutor(db)
	split := cfg.Runtime.splitsRunners(dialect)
	layout := cfg.Runtime.runnerQueues(dialect)
	runners := make([]flywheel.RunnerConfig, 0, len(layout))
	for _, queues := range layout {
		runner := flywheel.RunnerConfig{
			DB:               db,
			Driver:           driver,
			Registry:         registry,
			Queues:           queues,
			ClaimAnyClass:    true,
			Concurrency:      cfg.Runtime.Concurrency,
			LeaseDuration:    cfg.Runtime.Lease.Std(),
			PollInterval:     cfg.Runtime.PollInterval.Std(),
			RetryBackoffBase: cfg.Runtime.RetryBackoffBase.Std(),
			DefaultTimeout:   cfg.Runtime.DefaultTimeout.Std(),
			Logger:           logger,
			Observer:         obs,
		}
		if split && len(queues) == 1 {
			runner.Name = queues[0]
		}
		runners = append(runners, runner)
	}
	return runners
}

// serveSchedulerConfig builds the daemon's scheduler configuration: the lease
// sweep through the runner's driver and observer, the configured retention,
// heartbeat and stats rollup, and the config's schedules as the declared periodics,
// kept present on the runtime.schedule_reconcile cadence. It logs through the
// daemon's logger, so its lines honor log.level and log.format. Its fires, and the jobs
// that follow one its sweep gives up on, take their kinds' defaults from registry.
func serveSchedulerConfig(
	cfg *Config, db flywheel.Executor, driver flywheel.Driver, logger *slog.Logger, obs flywheel.Observer,
	registry *flywheel.Registry,
) (*flywheel.SchedulerConfig, error) {
	specs, err := scheduleSpecs(cfg)
	if err != nil {
		return nil, err
	}
	return &flywheel.SchedulerConfig{
		DB:     db,
		Client: flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Registry: registry}),
		// The runner's driver, not a second one built here: the scheduler's
		// lease sweep is a database operation like any other, and it belongs
		// behind whatever seam the rest of the process observes.
		Driver: driver,
		// The same observer the runners hold, so the sweep's duration lands in
		// the one recorder the /metrics endpoint renders.
		Observer:             obs,
		Logger:               logger,
		RetentionMaxAge:      cfg.Runtime.Retention.Std(),
		HealthSampleInterval: cfg.Runtime.HealthSampleInterval.Std(),
		// The hourly stats rollup is on by default for the daemon — it is what
		// `flywheel stats` reads past the last few hours — and so is the anomaly
		// log, which warns once when a kind slows down or starts failing.
		StatsRollupInterval: cfg.Runtime.statsRollupInterval(),
		StatsAnomalyLog:     true,
		// The file is the source of truth: the scheduler applies these on start
		// and re-creates any whose row is deleted while serve runs. The interval
		// passes through as configured — unset selects the scheduler's one-minute
		// default, and a negative value turns the re-creation off.
		Periodics:         specs,
		ReconcileInterval: cfg.Runtime.ScheduleReconcile.Std(),
	}, nil
}
