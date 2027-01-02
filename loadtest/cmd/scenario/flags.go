//go:build loadtest

package main

import (
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mrz1836/go-flywheel/loadtest"
)

// dsnEnv is the environment variable -dsn falls back to.
//
// It is the harness's own variable, not the integration suite's. A scenario that
// silently adopted the integration DSN would seed six figures of rows into
// whatever database CI had configured.
const dsnEnv = "FLYWHEEL_LOADTEST_DATABASE_URL"

// options is everything the scenario main takes from its command line.
type options struct {
	cfg loadtest.Config
	// out is where the JSON report is written; empty means stdout.
	out string
	// quiet suppresses the human-readable summary, for a run whose output is
	// being piped.
	quiet bool
	// summaryOut is where a soak's Markdown summary is written; empty writes
	// none.
	summaryOut string
}

// parseFlags maps a command line onto a Config.
//
// It builds its own FlagSet rather than using flag.CommandLine, for two reasons
// that are really one: no global mutable state, and therefore a mapping that can
// be table-tested without a database, a process, or an os.Exit. A flag parser
// that can only be exercised by running the program is a flag parser whose
// defaults are verified by whoever runs it next.
func parseFlags(args []string, stderr io.Writer) (options, error) {
	fs := flag.NewFlagSet("scenario", flag.ContinueOnError)
	fs.SetOutput(stderr)

	var (
		opts     options
		mix      string
		indexes  string
		fault    string
		tuned    bool
		limiter  string
		fairness string
		explorer string
	)

	fs.StringVar(&opts.cfg.DSN, "dsn", os.Getenv(dsnEnv),
		"PostgreSQL target (default $"+dsnEnv+")")
	fs.IntVar(&opts.cfg.Jobs, "jobs", 100_000, "number of jobs to seed")
	fs.Int64Var(&opts.cfg.Seed, "seed", 1, "run seed; equal seeds produce byte-identical workloads")
	fs.IntVar(&opts.cfg.Runners, "runners", 4, "number of independent runner loops")
	fs.IntVar(&opts.cfg.Workers, "workers", 8, "per-runner concurrency")
	fs.StringVar(&mix, "mix", string(loadtest.WorkloadDrainOnly),
		"workload shape: enqueue, drain, steady, fan-out, group, mixed-speed, fairness, soak")
	fs.IntVar(&opts.cfg.Children, "children", 0,
		"children per parent in the fan-out, group, and fairness mixes (0 selects the mix default)")
	fs.IntVar(&opts.cfg.Parents, "parents", 0,
		"parents in the fairness mix, each with -children ready children (0 selects 2)")
	fs.StringVar(&fairness, "fairness", string(loadtest.FairnessFIFO),
		"fairness-mix priority strategy: '' (FIFO baseline) or round-robin-parent (banding)")
	fs.StringVar(&indexes, "indexes", string(loadtest.IndexesFull),
		"schema condition: full, correctness-only")
	fs.DurationVar(&opts.cfg.WorkDuration, "work", 0, "simulated per-job work time; zero isolates the database path")
	fs.DurationVar(&opts.cfg.WorkJitter, "jitter", 0, "spread applied to the per-job work time")
	fs.DurationVar(&opts.cfg.Lease, "lease", 0,
		"runner lease duration (default: derived from -work; set it below the work time to exercise renewal)")
	fs.DurationVar(&opts.cfg.Progress, "progress", 0,
		"have each job report its progress at this interval while it works (zero reports none)")
	fs.BoolVar(&opts.cfg.CaptureLogs, "capture-logs", false,
		"have the runners capture the lines each job logs (RunnerConfig.CaptureLogs)")
	fs.IntVar(&opts.cfg.LogLines, "log-lines", 0,
		"have each job log this many lines before it works (zero logs none, or 10 with -capture-logs)")
	fs.StringVar(&fault, "fault", faultNone,
		"fault to inject, as name[@fraction][:duration]; one of "+strings.Join(faultNames(), ", "))
	fs.DurationVar(&opts.cfg.SampleInterval, "sample-interval", 0,
		"storage sampling cadence (0 selects the mix's own: 1s, or 30s for the soak)")
	fs.DurationVar(&opts.cfg.Timeout, "timeout", 30*time.Minute, "hard bound on the whole run")
	fs.StringVar(&opts.cfg.Queue, "queue", "", "queue to enqueue onto (default: the harness default)")
	fs.StringVar(&opts.cfg.ExecutorClass, "executor-class", "",
		"executor class the runners serve (default: the harness default)")
	fs.StringVar(&opts.out, "out", "", "write the JSON report here (default: stdout)")
	fs.BoolVar(&opts.quiet, "quiet", false, "suppress the human-readable summary")

	fs.DurationVar(&opts.cfg.Duration, "duration", 0,
		"steady and soak mixes: hold a constant population for this long instead of draining it "+
			"(must be below -timeout)")
	fs.DurationVar(&opts.cfg.RetentionMaxAge, "retention", 0,
		"enable the scheduler's retention sweep with this window (zero disables it)")
	fs.DurationVar(&opts.cfg.RetentionInterval, "retention-interval", 0,
		"cadence of the retention sweep (default: the runtime's own)")
	fs.IntVar(&opts.cfg.RetentionBatchSize, "retention-batch", 0,
		"jobs deleted per retention transaction (default: the runtime's own; never unbounded)")
	fs.IntVar(&opts.cfg.SweepBatchSize, "sweep-batch", 0,
		"expired leases reclaimed per sweep transaction (default: the runtime's own; never unbounded)")
	fs.StringVar(&opts.cfg.MetricsAddr, "metrics-addr", "",
		"serve the Prometheus /metrics exposition on this host:port for the run (empty disables)")
	fs.BoolVar(&tuned, "storage-tuning", false,
		"apply the tuned fillfactor and autovacuum settings to jobs")
	fs.StringVar(&explorer, "explorer-indexes", "",
		"opt-in explorer indexes to install, a comma list of "+strings.Join(loadtest.ExplorerIndexNames(), ", ")+
			" (with tags, every seeded job carries two tags)")
	fs.IntVar(&opts.cfg.TerminalSeed, "terminal-seed", 0,
		"seed this many already-finalized jobs so retention has a backlog to prune")
	fs.DurationVar(&opts.cfg.TerminalSeedAge, "terminal-seed-age", 0,
		"how far back to date the seeded terminal jobs (default: 90 days)")

	fs.Float64Var(&opts.cfg.FailFraction, "fail-fraction", 0,
		"fan-out mix: share of children that fail transiently, in [0,1); seeds the cohort under one parent")
	fs.IntVar(&opts.cfg.MaxAttempts, "max-attempts", 0,
		"seeded jobs' retry budget (0 selects the runtime default; a replay run defaults it small)")
	fs.DurationVar(&opts.cfg.MaxRetryBackoff, "backoff-cap", 0,
		"cap on the runners' exponential retry delay (0 selects the runtime default of one minute)")
	fs.BoolVar(&opts.cfg.Replay, "replay", false,
		"replay the discarded children after the initial drain and assert the cohort re-converges")
	fs.DurationVar(&opts.cfg.ReplayStagger, "replay-stagger", 0,
		"spread the replayed cohort's scheduled_at across this window (zero replays them at once)")
	fs.IntVar(&opts.cfg.ReplayBudget, "replay-budget", 0,
		"attempts the replay restores per job (0 selects a small default)")

	fs.StringVar(&limiter, "limiter", string(loadtest.LimiterNone),
		"pre-claim admission gate: none, token-bucket")
	fs.IntVar(&opts.cfg.Rate, "rate", 0, "limiter rate in operations/second (0 disables the rate cap)")
	fs.IntVar(&opts.cfg.Burst, "burst", 0, "limiter burst capacity (0 defaults to the rate)")
	fs.IntVar(&opts.cfg.MaxConcurrent, "max-concurrent", 0,
		"limiter concurrency ceiling (0 disables the concurrency cap)")
	fs.IntVar(&opts.cfg.WorkerSnooze, "worker-snooze", 0,
		"claim-then-snooze baseline: hold worker completions to this many/second (mutually exclusive with -limiter)")

	fs.IntVar(&opts.cfg.Processes, "processes", 0,
		"soak mix: worker processes, each running -runners runners at -workers concurrency (0 selects 2)")
	fs.DurationVar(&opts.cfg.ReclaimGrace, "reclaim-grace", 0,
		"soak mix: how long a lease must have expired before the sweep reclaims it "+
			"(0 selects the runtime's 1m; negative turns the grace off)")
	fs.DurationVar(&opts.cfg.SweepInterval, "sweep-interval", 0,
		"soak mix: the scheduler's lease-sweep cadence (0 selects the runtime's 30s)")
	fs.DurationVar(&opts.cfg.CheckInterval, "check-interval", 0,
		"soak mix: how often the invariants are checked (0 selects the smaller of 30s and -retention/4)")
	fs.DurationVar(&opts.cfg.FaultEvery, "fault-every", 0,
		"soak mix: inject the next fault of -fault-kinds this often (0 injects none)")
	fs.StringVar(&opts.cfg.FaultKinds, "fault-kinds", "",
		"soak mix: the faults -fault-every rotates through, a comma list of "+
			strings.Join(loadtest.SoakFaultKinds(), ", ")+" (default all)")
	fs.StringVar(&opts.cfg.FailoverCmd, "failover-cmd", "",
		"soak mix: a shell command that fails the database over, run under sh -c at each -failover-at")
	fs.StringVar(&opts.cfg.FailoverAt, "failover-at", "",
		"soak mix: comma list of offsets into the run at which to run -failover-cmd, such as 2h,8h,14h")
	fs.DurationVar(&opts.cfg.RecoverTimeout, "recover-timeout", 0,
		"soak mix: how long recovery from a failover may take before it counts as a failure (0 selects 10m)")
	fs.IntVar(&opts.cfg.LimitKeys, "limit-keys", 0,
		"soak mix: put the jobs under a limit with this many keys, with -limit-cap, and control some of them (0 is no limit)")
	fs.IntVar(&opts.cfg.LimitCap, "limit-cap", 0, "soak mix: how many jobs of one key may run at once")
	fs.StringVar(&opts.summaryOut, "summary-out", "", "soak mix: write the Markdown summary here")

	if err := fs.Parse(args); err != nil {
		return options{}, fmt.Errorf("scenario: %w", err)
	}
	if fs.NArg() > 0 {
		return options{}, fmt.Errorf("scenario: unexpected argument %q", fs.Arg(0))
	}

	opts.cfg.Mix = loadtest.Workload(mix)
	opts.cfg.Indexes = loadtest.IndexCondition(indexes)
	opts.cfg.Limiter = loadtest.LimiterKind(limiter)
	opts.cfg.Fairness = loadtest.FairnessStrategy(fairness)
	// A bool flag rather than a string enum: there are exactly two conditions and
	// the tuned one is the opt-in, so `-storage-tuning` reads as what it does.
	// The Config keeps the enum, because that is what the report records.
	opts.cfg.Storage = loadtest.StorageDefault
	if tuned {
		opts.cfg.Storage = loadtest.StorageTuned
	}

	// The enum checks live here rather than being left to the harness so a typo
	// costs a message instead of a provisioned schema, and so the message names
	// the flag the operator typed.
	if !opts.cfg.Mix.Valid() {
		return options{}, fmt.Errorf(
			"scenario: -mix %q is not one of enqueue, drain, steady, fan-out, group, mixed-speed, fairness, soak",
			mix,
		)
	}
	if err := checkSoakFlags(opts, fault, limiter, fairness); err != nil {
		return options{}, err
	}
	if !opts.cfg.Fairness.Valid() {
		return options{}, fmt.Errorf("scenario: -fairness %q is not '' or round-robin-parent", fairness)
	}
	if !opts.cfg.Indexes.Valid() {
		return options{}, fmt.Errorf("scenario: -indexes %q is not one of full, correctness-only", indexes)
	}
	if !opts.cfg.Limiter.Valid() {
		return options{}, fmt.Errorf("scenario: -limiter %q is not one of none, token-bucket", limiter)
	}
	if opts.cfg.LogLines < 0 {
		return options{}, fmt.Errorf("scenario: -log-lines must not be negative, got %d", opts.cfg.LogLines)
	}
	if opts.cfg.Progress < 0 {
		return options{}, fmt.Errorf("scenario: -progress must not be negative, got %s", opts.cfg.Progress)
	}
	names, err := parseExplorerIndexes(explorer)
	if err != nil {
		return options{}, err
	}
	opts.cfg.ExplorerIndexes = strings.Join(names, ",")
	// The fault is built here, not in the harness, for the same reason: an
	// unknown name costs a message rather than a provisioned schema, and the
	// message names the flag the operator typed.
	injected, err := parseFault(fault)
	if err != nil {
		return options{}, err
	}
	// Only assign a non-nil fault: Config.Faults is an interface, so storing a
	// typed nil would make the harness's `Faults != nil` check true for a run
	// that asked for no fault.
	if injected != nil {
		opts.cfg.Faults = injected
	}
	if opts.cfg.DSN == "" {
		return options{}, fmt.Errorf("scenario: no target: pass -dsn or set %s", dsnEnv)
	}
	return opts, nil
}

// parseExplorerIndexes reads -explorer-indexes' comma list, refusing a name the
// explorer set does not declare, or one named twice, with a message naming the
// flag. Empty selects none.
func parseExplorerIndexes(list string) ([]string, error) {
	var names []string
	for n := range strings.SplitSeq(list, ",") {
		n = strings.TrimSpace(n)
		if n == "" {
			continue
		}
		if !slices.Contains(loadtest.ExplorerIndexNames(), n) {
			return nil, fmt.Errorf("scenario: -explorer-indexes %q: %q is not one of %s",
				list, n, strings.Join(loadtest.ExplorerIndexNames(), ", "))
		}
		if slices.Contains(names, n) {
			return nil, fmt.Errorf("scenario: -explorer-indexes %q names %q twice", list, n)
		}
		names = append(names, n)
	}
	return names, nil
}

// checkSoakFlags refuses, with the flag's name, a flag the chosen mix would
// ignore: another mix's settings on a soak, and the soak's on another mix.
func checkSoakFlags(opts options, fault, limiter, fairness string) error {
	c := opts.cfg
	if c.Mix != loadtest.WorkloadSoak {
		for _, f := range []struct {
			name string
			set  bool
		}{
			{"-processes", c.Processes != 0},
			{"-reclaim-grace", c.ReclaimGrace != 0},
			{"-sweep-interval", c.SweepInterval != 0},
			{"-check-interval", c.CheckInterval != 0},
			{"-fault-every", c.FaultEvery != 0},
			{"-fault-kinds", c.FaultKinds != ""},
			{"-failover-cmd", c.FailoverCmd != ""},
			{"-failover-at", c.FailoverAt != ""},
			{"-recover-timeout", c.RecoverTimeout != 0},
			{"-summary-out", opts.summaryOut != ""},
		} {
			if f.set {
				return fmt.Errorf("scenario: %s applies only to -mix soak", f.name)
			}
		}
		return nil
	}
	for _, f := range []struct {
		name, why string
		set       bool
	}{
		{
			"-fault", "it injects real faults of its own (-fault-every, -failover-cmd)",
			fault != "" && fault != faultNone,
		},
		{"-limiter", "its runners live in other processes", limiter != "" && limiter != string(loadtest.LimiterNone)},
		{"-worker-snooze", "its workers run their own mix of behaviors", c.WorkerSnooze > 0},
		{"-replay", "replay applies to the fan-out mix", c.Replay},
		{"-fail-fraction", "its workers fail on a schedule of their own", c.FailFraction > 0},
		{"-fairness", "fairness applies to the fairness mix", fairness != ""},
		{"-terminal-seed", "its own workload gives retention a backlog", c.TerminalSeed > 0},
		{"-metrics-addr", "its runners live in other processes", c.MetricsAddr != ""},
	} {
		if f.set {
			return fmt.Errorf("scenario: -mix soak refuses %s: %s", f.name, f.why)
		}
	}
	return nil
}
