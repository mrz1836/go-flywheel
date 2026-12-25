package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
	"go.yaml.in/yaml/v3"
)

// Duration is a time.Duration that unmarshals from a YAML string like "30s",
// "24h", or "14d", so flywheel.yaml can use human-readable durations.
type Duration time.Duration

// UnmarshalYAML parses a duration string into d. Like every error of the decoder,
// its own gives the line and not the text.
func (d *Duration) UnmarshalYAML(value *yaml.Node) error {
	var s string
	if err := value.Decode(&s); err != nil {
		return err
	}
	if s == "" {
		return nil
	}
	parsed, err := parseHumanDuration(s)
	if errors.Is(err, errDurationRange) {
		return yamlProblems{{value.Line, errDurationRange.Error()}}.err()
	}
	if err != nil {
		return yamlProblems{{value.Line, "invalid duration: want a number and its unit, such as 30s, 1h30m or 14d"}}.err()
	}
	*d = Duration(parsed)
	return nil
}

// Std returns the underlying time.Duration.
func (d Duration) Std() time.Duration { return time.Duration(d) }

// errDurationRange is a duration longer than a time.Duration can hold, about 292
// years.
var errDurationRange = errors.New("duration out of range")

// parseHumanDuration parses a Go duration, additionally accepting a trailing
// `d` (days) or `w` (weeks) — units time.ParseDuration lacks — so config files
// and flags can say "14d" or "2w" for retention windows. A number of days or
// weeks too large for a time.Duration is refused, as time.ParseDuration refuses
// one in its own units.
func parseHumanDuration(s string) (time.Duration, error) {
	if n := len(s); n >= 2 {
		switch unit := s[n-1]; unit {
		case 'd', 'w':
			count, err := strconv.ParseInt(s[:n-1], 10, 64)
			if errors.Is(err, strconv.ErrRange) {
				return 0, errDurationRange
			}
			if err == nil {
				per := 24 * time.Hour
				if unit == 'w' {
					per = 7 * 24 * time.Hour
				}
				if limit := math.MaxInt64 / int64(per); count > limit || count < -limit {
					return 0, errDurationRange
				}
				return time.Duration(count) * per, nil
			}
		}
	}
	return time.ParseDuration(s)
}

// parseOlderThan parses an --older-than age, which must be positive: a cutoff is
// now less the age, so a negative one lies in the future and matches every
// finished job.
func parseOlderThan(s string) (time.Duration, error) {
	age, err := parseHumanDuration(s)
	if err != nil {
		return 0, fmt.Errorf("invalid --older-than %q: %w", s, err)
	}
	if age <= 0 {
		return 0, fmt.Errorf("invalid --older-than %q: must be positive", s)
	}
	return age, nil
}

// Config is the flywheel.yaml schema: which database to use, how the runtime
// behaves, how to log, and the declarative schedules (the cron replacement).
type Config struct {
	DB        DBConfig        `yaml:"db"`
	Runtime   RuntimeConfig   `yaml:"runtime"`
	Log       LogConfig       `yaml:"log"`
	Schedules []ScheduleEntry `yaml:"schedules"`
	// Secrets says where each secret is that a schedule or a job names as
	// ${secret:NAME}.
	Secrets SecretsConfig `yaml:"secrets"`
	// Extra collects every other top-level key. Those starting with x- are the
	// file's own, such as an anchor its schedules reuse; checkExtraKeys refuses
	// the rest.
	Extra map[string]any `yaml:",inline"`
}

// checkExtraKeys refuses a top-level key the config does not define, unless it
// starts with x-, in the words the decoder refuses a nested one with. Of several it
// takes the first by name, so the error does not vary. data is the file.
func checkExtraKeys(extra map[string]any, data []byte) error {
	for _, key := range slices.Sorted(maps.Keys(extra)) {
		if !strings.HasPrefix(key, "x-") {
			text := fmt.Sprintf("line %d: field %s not found in the config", topLevelLine(data, key), key)
			return errors.New(hideLineText(text, data))
		}
	}
	return nil
}

// DBConfig selects the datastore. A non-empty Postgres DSN wins; otherwise the
// SQLite file path is used (defaulting to a per-user state file).
type DBConfig struct {
	SQLite   string `yaml:"sqlite"`
	Postgres string `yaml:"postgres"`
}

// RuntimeConfig tunes the runner and scheduler.
type RuntimeConfig struct {
	Queues []string `yaml:"queues"`
	// Concurrency is how many jobs each of serve's runners runs at once. With a
	// runner per queue (RunnerPerQueue) every queue has this many slots of its
	// own, and no setting caps their total.
	Concurrency      int      `yaml:"concurrency"`
	Lease            Duration `yaml:"lease"`
	PollInterval     Duration `yaml:"poll_interval"`
	RetryBackoffBase Duration `yaml:"retry_backoff_base"`
	// DefaultTimeout bounds every attempt of a job enqueued with no timeout of
	// its own (RunnerConfig.DefaultTimeout). A schedule's timeout_seconds runs
	// inside it, so it can only be shorter. Unset (zero) sets none: a command
	// runs as long as it needs, and an http request gets the worker's five
	// minutes.
	DefaultTimeout Duration `yaml:"default_timeout"`
	// Retention, when > 0, enables the daemon's retention sweep in `serve`:
	// terminal jobs (and their runs) finalized longer ago than this are pruned on
	// a cadence. Zero (the default) disables it — nothing is ever deleted.
	Retention Duration `yaml:"retention"`
	// MetricsAddr, when set (e.g. ":9090"), makes `serve` start the Node's HTTP
	// server exposing /healthz, /readyz, and a Prometheus /metrics endpoint. Empty
	// (the default) disables the server entirely.
	MetricsAddr string `yaml:"metrics_addr"`
	// HealthSampleInterval, when > 0, enables the scheduler's queue-health
	// heartbeat in `serve`: a one-line pulse (ready, in-flight, lag, discarded)
	// logged on this cadence. Zero (the default) disables it.
	HealthSampleInterval Duration `yaml:"health_sample_interval"`
	// StatsRollup is the cadence of the scheduler's hourly stats rollup in
	// `serve`, which rolls finished runs into job_stats_hourly so `flywheel stats`
	// can answer for any window and trends outlive retention. Unset (zero) selects
	// one minute — the rollup is on by default; a negative value (e.g. -1s)
	// disables it. With it on, serve also logs the onset of a duration regression
	// or failure spike once, at warn.
	StatsRollup Duration `yaml:"stats_rollup"`
	// ScheduleReconcile is how often `serve` re-creates a declared schedule whose
	// row was deleted while it runs — by `flywheel schedule rm`, a restore, or a
	// rebuilt database. Unset (zero) selects one minute; a negative value (e.g.
	// -1s) disables it. Serve applies the whole schedules list on every start
	// and reload either way.
	ScheduleReconcile Duration `yaml:"schedule_reconcile"`
	// RunnerPerQueue decides how `serve` spreads its queues over runners: true
	// runs one runner per queue, each with Concurrency slots; false runs one
	// runner over every queue, which shares its Concurrency slots among them.
	// Unset (nil) picks by database: one per queue on PostgreSQL, where a claim
	// on one queue reads its jobs in run order while a claim over several reads
	// and sorts the ready jobs of all of them; one runner on SQLite, which has
	// one writer, so more runners add claims and no throughput.
	RunnerPerQueue *bool `yaml:"runner_per_queue"`
	// DrainTimeout bounds how long a stopping `serve` waits for the jobs still
	// running. When it passes they are cancelled, which kills their commands, and
	// serve exits within cancelGrace. Unset (zero) waits for them however long they
	// take. Under a supervisor that kills a slow stop, keep it more than cancelGrace
	// below that supervisor's own limit: the kill does not reach a running command.
	// `serve --drain-timeout` overrides it.
	DrainTimeout Duration `yaml:"drain_timeout"`
	// EnvAllowlist names the host environment variables every command inherits,
	// whichever worker runs it. Nil uses the workers' default (PATH, HOME, SHELL,
	// LANG, TMPDIR).
	EnvAllowlist []string `yaml:"env_allowlist"`
	// Role is what `serve` runs: "all" (the default) runs the runners and the
	// scheduler; "runner" runs only the runners, which claim and run jobs;
	// "scheduler" runs only the scheduler: the schedules, the lease sweep and
	// the maintenance. Schedulers on one database elect a leader that does
	// their work, so any number of "all" or "scheduler" processes is safe; role
	// separates the load, never the correctness. `serve --role` overrides it.
	Role string `yaml:"role"`
}

// The roles `serve` runs (RuntimeConfig.Role).
const (
	roleAll       = "all"
	roleRunner    = "runner"
	roleScheduler = "scheduler"
)

// validateRole refuses a role serve does not run, naming where it came from.
func validateRole(source, role string) error {
	switch role {
	case roleAll, roleRunner, roleScheduler:
		return nil
	}
	return fmt.Errorf("config: %s %q is not %s, %s, or %s", source, role, roleAll, roleRunner, roleScheduler)
}

// runsRunner reports whether serve runs a runner in r's role.
func (r RuntimeConfig) runsRunner() bool { return r.Role != roleScheduler }

// runsScheduler reports whether serve runs the scheduler in r's role.
func (r RuntimeConfig) runsScheduler() bool { return r.Role != roleRunner }

// splitsRunners reports whether serve runs a runner for each queue on dialect:
// what runtime.runner_per_queue says, else whether dialect is PostgreSQL.
func (r RuntimeConfig) splitsRunners(dialect flywheel.Dialect) bool {
	if r.RunnerPerQueue != nil {
		return *r.RunnerPerQueue
	}
	return dialect == flywheel.DialectPostgres
}

// runnerQueues returns the queues each of serve's runners claims from on
// dialect, one entry per runner: every configured queue in one, or one queue in
// each, in the configured order, a repeated queue counting once. No queues is
// one runner over none, which the runtime refuses, naming the setting.
func (r RuntimeConfig) runnerQueues(dialect flywheel.Dialect) [][]string {
	if len(r.Queues) == 0 || !r.splitsRunners(dialect) {
		return [][]string{r.Queues}
	}
	layout := make([][]string, 0, len(r.Queues))
	seen := make(map[string]bool, len(r.Queues))
	for _, queue := range r.Queues {
		if !seen[queue] {
			seen[queue] = true
			layout = append(layout, []string{queue})
		}
	}
	return layout
}

// describeRunners says what runners serve runs on dialect, for the start log
// and doctor.
func (r RuntimeConfig) describeRunners(dialect flywheel.Dialect) string {
	if !r.runsRunner() {
		return "none (role " + r.Role + ")"
	}
	layout := "over every queue"
	if r.splitsRunners(dialect) {
		layout = "one per queue"
	}
	return fmt.Sprintf("%d, %s", len(r.runnerQueues(dialect)), layout)
}

// defaultStatsRollup is the stats rollup cadence `serve` uses when
// runtime.stats_rollup is unset. A pass with nothing to roll is two primary-key
// reads and a range delete that finds nothing, so a minute keeps the rollup
// current at negligible cost.
const defaultStatsRollup = time.Minute

// rollupMinRetention is the shortest runtime.retention the stats rollup can
// work beside: one hour plus the scheduler's default five-minute closing grace.
// Retention any shorter would delete runs before their hour closes, so the
// scheduler refuses the combination.
const rollupMinRetention = time.Hour + 5*time.Minute

// statsRollupInterval resolves runtime.stats_rollup to the scheduler's
// StatsRollupInterval: the default when unset, zero (off) when negative or when the
// retention guard turns the default off (effectiveStatsRollup).
func (r RuntimeConfig) statsRollupInterval() time.Duration {
	interval, _ := r.effectiveStatsRollup()
	return interval
}

// effectiveStatsRollup resolves runtime.stats_rollup and, when the rollup is off
// only because of the retention guard, says why.
//
// The guard applies to the default alone. A config written before the rollup
// existed may carry a retention shorter than the rollup can work beside, and an
// upgrade must not turn that config into a daemon that refuses to start: the
// default steps aside, with a warning. A config that sets stats_rollup
// explicitly asked for both, and the scheduler's own validation rejects it.
func (r RuntimeConfig) effectiveStatsRollup() (time.Duration, string) {
	switch {
	case r.StatsRollup < 0:
		return 0, ""
	case r.StatsRollup > 0:
		return r.StatsRollup.Std(), ""
	case r.Retention > 0 && r.Retention.Std() < rollupMinRetention:
		return 0, fmt.Sprintf("runtime.retention (%s) is shorter than the %s the stats rollup needs; "+
			"raise it, or set runtime.stats_rollup explicitly", r.Retention.Std(), rollupMinRetention)
	default:
		return defaultStatsRollup, ""
	}
}

// defaultScheduleReconcile is the cadence serve re-creates missing declared
// schedules at when runtime.schedule_reconcile is unset. Serve passes the unset
// value through and the scheduler applies its own one-minute default; this names
// the same value so doctor and the start log can report it.
const defaultScheduleReconcile = time.Minute

// scheduleReconcileInterval resolves runtime.schedule_reconcile to the cadence
// serve re-creates missing declared schedules at: the default when unset, zero
// (off) when negative.
func (r RuntimeConfig) scheduleReconcileInterval() time.Duration {
	switch {
	case r.ScheduleReconcile < 0:
		return 0
	case r.ScheduleReconcile > 0:
		return r.ScheduleReconcile.Std()
	default:
		return defaultScheduleReconcile
	}
}

// LogConfig configures the daemon's structured logger.
type LogConfig struct {
	Level  string `yaml:"level"`  // debug|info|warn|error
	Format string `yaml:"format"` // text|json|pretty; empty picks by output (newLogHandler)
}

// ScheduleEntry is one declarative periodic job — a cron line replacement. It
// names a worker (exec, http, shell, python, or mage) and exactly one of cron or
// every.
type ScheduleEntry struct {
	Slug   string      `yaml:"slug"`
	Cron   string      `yaml:"cron"`
	Every  Duration    `yaml:"every"`
	Queue  string      `yaml:"queue"`
	Worker string      `yaml:"worker"` // exec|http|shell|python|mage
	Exec   *execSpec   `yaml:"exec"`
	HTTP   *httpSpec   `yaml:"http"`
	Shell  *shellSpec  `yaml:"shell"`
	Python *pythonSpec `yaml:"python"`
	Mage   *mageSpec   `yaml:"mage"`
	// Overlap, CatchUp, and MaxCatchUp are the schedule's policies
	// (flywheel.PeriodicSpec): overlap is allow (the default) or skip; catch_up
	// is missed (the default), latest, or none; max_catch_up caps missed, zero
	// for the scheduler's default. Serve applies them whenever it applies the
	// rest of the entry.
	Overlap    flywheel.OverlapPolicy `yaml:"overlap"`
	CatchUp    flywheel.CatchUpPolicy `yaml:"catch_up"`
	MaxCatchUp int                    `yaml:"max_catch_up"`
}

// defaultConfig returns the runtime defaults applied to an unset flywheel.yaml.
func defaultConfig() Config {
	return Config{
		Runtime: RuntimeConfig{
			Queues:       []string{"default", "periodic"},
			Concurrency:  1,
			Lease:        Duration(30 * time.Second),
			PollInterval: Duration(250 * time.Millisecond),
			Role:         roleAll,
		},
		Log: LogConfig{Level: "info"},
	}
}

// LoadConfig reads and validates flywheel.yaml at path, applying defaults for any
// unset runtime field. A missing file yields the defaults (so `flywheel serve`
// runs out of the box over a default SQLite file); the root command refuses a
// --config that names none before this runs. A key the schema does not define is
// refused, since a mistyped setting would otherwise be dropped unseen. An error of
// the YAML shows its line and no text that may be a secret.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path) //nolint:gosec // path is an operator-supplied config file
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	return parseConfig(path, data)
}

// parseConfig is LoadConfig for the text of the file at path. No text is the defaults.
func parseConfig(path string, data []byte) (*Config, error) {
	cfg := defaultConfig()
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	// An empty file, or one of comments alone, holds no document: io.EOF.
	if err := dec.Decode(&cfg); err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("parse %s: %w", path, hideConfigText(err, data))
	}
	if err := checkExtraKeys(cfg.Extra, data); err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	applyDefaults(&cfg)
	if err := validateConfig(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// applyDefaults fills any runtime field the file left zero.
func applyDefaults(cfg *Config) {
	d := defaultConfig()
	if len(cfg.Runtime.Queues) == 0 {
		cfg.Runtime.Queues = d.Runtime.Queues
	}
	if cfg.Runtime.Concurrency <= 0 {
		cfg.Runtime.Concurrency = d.Runtime.Concurrency
	}
	if cfg.Runtime.Lease <= 0 {
		cfg.Runtime.Lease = d.Runtime.Lease
	}
	if cfg.Runtime.PollInterval <= 0 {
		cfg.Runtime.PollInterval = d.Runtime.PollInterval
	}
	if cfg.Runtime.Role == "" {
		cfg.Runtime.Role = d.Runtime.Role
	}
	if cfg.Log.Level == "" {
		cfg.Log.Level = d.Log.Level
	}
}

// validateConfig checks that SQLite (a single writer) keeps concurrency at 1, that the
// role is one serve runs, that retention and timeouts are not negative, and that each
// schedule entry has a slug of its own and is valid by itself (ScheduleEntry.validate).
func validateConfig(cfg *Config) error {
	if cfg.DB.Postgres == "" && cfg.Runtime.Concurrency > 1 {
		return fmt.Errorf("config: sqlite requires concurrency 1 (got %d); set a postgres dsn to raise it", cfg.Runtime.Concurrency)
	}
	if cfg.Runtime.Role != "" {
		if err := validateRole("runtime.role", cfg.Runtime.Role); err != nil {
			return err
		}
	}
	if cfg.Runtime.Retention < 0 {
		return fmt.Errorf("config: runtime.retention (%s) must not be negative; leave it unset to keep finished jobs", cfg.Runtime.Retention.Std())
	}
	if cfg.Runtime.DefaultTimeout < 0 {
		return fmt.Errorf("config: runtime.default_timeout (%s) must not be negative; leave it unset for none", cfg.Runtime.DefaultTimeout.Std())
	}
	if cfg.Runtime.DrainTimeout < 0 {
		return fmt.Errorf("config: runtime.drain_timeout (%s) must not be negative; leave it unset to wait for running jobs", cfg.Runtime.DrainTimeout.Std())
	}
	seen := map[string]bool{}
	for i := range cfg.Schedules {
		s := &cfg.Schedules[i]
		if s.Slug == "" {
			return fmt.Errorf("config: schedule[%d] is missing a slug", i)
		}
		if seen[s.Slug] {
			return fmt.Errorf("config: duplicate schedule slug %q", s.Slug)
		}
		seen[s.Slug] = true
		if err := s.validate(cfg.Runtime.DefaultTimeout.Std()); err != nil {
			return err
		}
	}
	return nil
}

// validate checks that the entry names a known worker and gives it what it needs to
// run, that its timeout is no longer than limit, the default that would cut it short
// (zero is none), and that it has exactly one of cron and every.
func (s ScheduleEntry) validate(limit time.Duration) error {
	switch s.Worker {
	case "exec":
		if s.Exec == nil || s.Exec.Command == "" {
			return fmt.Errorf("config: schedule %q (exec) needs an exec.command", s.Slug)
		}
	case "http":
		if s.HTTP == nil || s.HTTP.URL == "" {
			return fmt.Errorf("config: schedule %q (http) needs an http.url", s.Slug)
		}
	case "shell":
		if s.Shell == nil || countSet(s.Shell.Script, s.Shell.Inline) != 1 {
			return fmt.Errorf("config: schedule %q (shell) needs exactly one of shell.script or shell.inline", s.Slug)
		}
	case "python":
		if s.Python == nil || countSet(s.Python.Script, s.Python.Module, s.Python.Inline) != 1 {
			return fmt.Errorf("config: schedule %q (python) needs exactly one of python.script, python.module, or python.inline", s.Slug)
		}
	case "mage":
		if s.Mage == nil || len(s.Mage.Targets) == 0 {
			return fmt.Errorf("config: schedule %q (mage) needs at least one mage.targets entry", s.Slug)
		}
	default:
		return fmt.Errorf("config: schedule %q has unknown worker %q (want exec, http, shell, python, or mage)", s.Slug, s.Worker)
	}
	if own := s.timeoutSeconds(); limit > 0 && time.Duration(own) > limit/time.Second {
		return fmt.Errorf("config: schedule %q: timeout_seconds (%d) is longer than runtime.default_timeout (%s), which would end it first",
			s.Slug, own, limit)
	}
	if s.Every < 0 {
		return fmt.Errorf("config: schedule %q: every (%s) must be positive", s.Slug, s.Every.Std())
	}
	if (s.Cron == "") == (s.Every == 0) {
		return fmt.Errorf("config: schedule %q needs exactly one of cron or every", s.Slug)
	}
	return nil
}

// countSet counts the non-empty strings in vals.
func countSet(vals ...string) int {
	n := 0
	for _, v := range vals {
		if v != "" {
			n++
		}
	}
	return n
}

// needsNoConfig annotates a command that never reads the config, so a --config
// naming no file is no reason to refuse it.
const needsNoConfig = "needs-no-config"

// checkConfigFlag refuses a --config that names no file. The missing file at the
// default path means the defaults, but one the operator named is a mistake, and
// running on the defaults instead would open a different database.
func checkConfigFlag(cmd *cobra.Command, _ []string) error {
	flag := cmd.Flags().Lookup("config")
	if flag == nil || !flag.Changed || cmd.Annotations[needsNoConfig] != "" {
		return nil
	}
	if _, err := os.Stat(flag.Value.String()); err != nil {
		return fmt.Errorf("--config %q: %w", flag.Value.String(), err)
	}
	return nil
}

// defaultConfigPath resolves the default flywheel.yaml location: ./flywheel.yaml
// when present, else the per-user config dir.
func defaultConfigPath() string {
	const name = "flywheel.yaml"
	if _, err := os.Stat(name); err == nil {
		return name
	}
	if dir, err := os.UserConfigDir(); err == nil {
		return filepath.Join(dir, "flywheel", name)
	}
	return name
}
