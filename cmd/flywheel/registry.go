package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"strings"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
)

// execSpec is the YAML form of an exec schedule's command. It mirrors
// workers.ExecArgs but carries YAML tags so flywheel.yaml reads naturally.
type execSpec struct {
	Command        string            `yaml:"command"`
	Args           []string          `yaml:"args"`
	Env            map[string]string `yaml:"env"`
	Dir            string            `yaml:"dir"`
	Stdin          string            `yaml:"stdin"`
	TimeoutSeconds int               `yaml:"timeout_seconds"`
}

// toArgs converts the spec into the worker's args type.
func (e execSpec) toArgs() workerArgs { return workers.ExecArgs(e) }

// httpSpec is the YAML form of an http schedule's request.
type httpSpec struct {
	Method         string            `yaml:"method"`
	URL            string            `yaml:"url"`
	Headers        map[string]string `yaml:"headers"`
	Body           string            `yaml:"body"`
	TimeoutSeconds int               `yaml:"timeout_seconds"`
	SuccessStatus  []int             `yaml:"success_status"`
}

// toArgs converts the spec into the worker's args type.
func (h httpSpec) toArgs() workerArgs { return workers.HTTPArgs(h) }

// shellSpec is the YAML form of a shell schedule's script.
type shellSpec struct {
	Script         string            `yaml:"script"`
	Inline         string            `yaml:"inline"`
	Args           []string          `yaml:"args"`
	Shell          string            `yaml:"shell"`
	Env            map[string]string `yaml:"env"`
	Dir            string            `yaml:"dir"`
	Stdin          string            `yaml:"stdin"`
	TimeoutSeconds int               `yaml:"timeout_seconds"`
}

// toArgs converts the spec into the worker's args type.
func (s shellSpec) toArgs() workerArgs { return workers.ShellArgs(s) }

// pythonSpec is the YAML form of a python schedule's program.
type pythonSpec struct {
	Script         string            `yaml:"script"`
	Module         string            `yaml:"module"`
	Inline         string            `yaml:"inline"`
	Args           []string          `yaml:"args"`
	Interpreter    string            `yaml:"interpreter"`
	Env            map[string]string `yaml:"env"`
	Dir            string            `yaml:"dir"`
	Stdin          string            `yaml:"stdin"`
	TimeoutSeconds int               `yaml:"timeout_seconds"`
}

// toArgs converts the spec into the worker's args type.
func (p pythonSpec) toArgs() workerArgs { return workers.PythonArgs(p) }

// mageSpec is the YAML form of a mage schedule's targets.
type mageSpec struct {
	Targets        []string          `yaml:"targets"`
	Binary         string            `yaml:"binary"`
	Dir            string            `yaml:"dir"`
	Env            map[string]string `yaml:"env"`
	TimeoutSeconds int               `yaml:"timeout_seconds"`
}

// toArgs converts the spec into the worker's args type.
func (m mageSpec) toArgs() workerArgs { return workers.MageArgs(m) }

// workerSpec is the YAML form of a worker's args: what an entry holds under exec, http,
// shell, python or mage.
type workerSpec interface {
	// toArgs converts the spec into the worker's args type.
	toArgs() workerArgs
}

// workerArgs are the args of a worker's job, which name the worker's kind.
type workerArgs interface{ Kind() string }

// workerKind returns the registered worker kind a schedule entry targets.
func (s ScheduleEntry) workerKind() string { return s.spec().toArgs().Kind() }

// spec returns the entry's worker spec, a pointer to it.
func (s ScheduleEntry) spec() workerSpec {
	switch s.Worker {
	case "http":
		return s.HTTP
	case "shell":
		return s.Shell
	case "python":
		return s.Python
	case "mage":
		return s.Mage
	default:
		return s.Exec
	}
}

// timeoutSeconds returns the timeout_seconds of the entry's worker spec, zero
// when it sets none.
func (s ScheduleEntry) timeoutSeconds() int {
	switch s.Worker {
	case "http":
		return s.HTTP.TimeoutSeconds
	case "shell":
		return s.Shell.TimeoutSeconds
	case "python":
		return s.Python.TimeoutSeconds
	case "mage":
		return s.Mage.TimeoutSeconds
	default:
		return s.Exec.TimeoutSeconds
	}
}

// argsTemplate marshals the entry's worker spec into the JSON args template the
// worker decodes on each fire.
func (s ScheduleEntry) argsTemplate() ([]byte, error) { return json.Marshal(s.spec().toArgs()) }

// buildRegistry registers the generic workers so any schedule (or ad-hoc enqueue)
// of those kinds can run with no custom Go: exec/shell/python/mage run local
// commands, scripts, and build targets, and http calls a URL. The command workers
// share the configured host-env allowlist, and all of them share secrets.
func buildRegistry(cfg *Config, secrets *workers.Secrets) *flywheel.Registry {
	reg := flywheel.NewRegistry()
	allow := cfg.Runtime.EnvAllowlist
	flywheel.Register(reg, workers.ExecWorker{EnvAllowlist: allow, Secrets: secrets})
	flywheel.Register(reg, workers.ShellWorker{EnvAllowlist: allow, Secrets: secrets})
	flywheel.Register(reg, workers.PythonWorker{EnvAllowlist: allow, Secrets: secrets})
	flywheel.Register(reg, workers.MageWorker{EnvAllowlist: allow, Secrets: secrets})
	flywheel.Register(reg, workers.HTTPWorker{Doer: flywheel.DefaultHTTPDoer(), Secrets: secrets})
	return reg
}

// scheduleSpecs turns the config's schedules into the periodic definitions they
// declare, each active. It is the one place the YAML becomes PeriodicSpecs, so
// what serve declares and what doctor compares against the database cannot
// drift apart.
func scheduleSpecs(cfg *Config) ([]flywheel.PeriodicSpec, error) {
	specs := make([]flywheel.PeriodicSpec, 0, len(cfg.Schedules))
	for i := range cfg.Schedules {
		s := cfg.Schedules[i]
		args, err := s.argsTemplate()
		if err != nil {
			return nil, fmt.Errorf("schedule %q: marshal args: %w", s.Slug, err)
		}
		specs = append(specs, flywheel.PeriodicSpec{
			Slug:         s.Slug,
			Kind:         s.workerKind(),
			Queue:        s.Queue,
			ArgsTemplate: args,
			Cron:         s.Cron,
			Every:        s.Every.Std(),
			Active:       true,
			Overlap:      s.overlapPolicy(),
			CatchUp:      s.CatchUp,
			MaxCatchUp:   s.MaxCatchUp,
		})
	}
	return specs, nil
}

// overlapPolicy is the overlap policy serve stores for the entry: the one it sets, else
// skip. Serve runs several jobs at once, so a schedule slower than its interval would
// run beside itself, which few scripts are written for. An entry that asks for several
// missed fires, with catch_up missed or max_catch_up, gets allow: under skip only the
// first of them runs.
func (s ScheduleEntry) overlapPolicy() flywheel.OverlapPolicy {
	switch {
	case s.Overlap != "":
		return s.Overlap
	case s.MaxCatchUp > 1, s.CatchUp == flywheel.CatchUpMissed && s.MaxCatchUp != 1:
		return flywheel.OverlapAllow
	}
	return flywheel.OverlapSkip
}

// disableOrphanSchedules makes flywheel.yaml the declarative source of truth for
// which schedules fire: it disables every active definition the config does not
// name. Removing a schedule from the file therefore stops it firing from the next
// start, or reload, on, while preserving its row (and history) for inspection.
//
// It is the half of the reconcile the scheduler cannot do. Serve hands the
// declared schedules to the scheduler, which applies them on start — unchanged
// entries keep their cadence cursor — and re-creates any that go missing while
// it runs; what the scheduler cannot know is which rows the file no longer
// names, so serve disables those here, once, on start. A reload hands them to the
// scheduler with the new schedules, in one transaction (reloader).
func disableOrphanSchedules(ctx context.Context, db flywheel.Executor, cfg *Config) error {
	orphans, err := orphanSchedules(ctx, db, cfg)
	if err != nil {
		return err
	}
	for _, slug := range orphans {
		if err := flywheel.SetPeriodicActive(ctx, db, slug, false); err != nil {
			return fmt.Errorf("disable orphan schedule %q: %w", slug, err)
		}
	}
	return nil
}

// orphanSchedules lists the active definitions in db that the config does not name.
func orphanSchedules(ctx context.Context, db flywheel.Executor, cfg *Config) ([]string, error) {
	existing, err := flywheel.ListPeriodics(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("reconcile schedules: %w", err)
	}
	return undeclaredSchedules(cfg, existing), nil
}

// undeclaredSchedules returns the slugs of the active rows that the config does not
// name, in the order of rows. Serve disables them on a start or a reload.
func undeclaredSchedules(cfg *Config, rows []flywheel.PeriodicView) []string {
	var slugs []string
	for i := range rows {
		if rows[i].Active && !declaresSchedule(cfg, rows[i].Slug) {
			slugs = append(slugs, rows[i].Slug)
		}
	}
	return slugs
}

// declaresSchedule reports whether the config declares a schedule with slug.
func declaresSchedule(cfg *Config, slug string) bool {
	for i := range cfg.Schedules {
		if cfg.Schedules[i].Slug == slug {
			return true
		}
	}
	return false
}

// newLogHandler builds the handler log's format selects over w, for the records at
// or above level. An unset format is pretty when w is a terminal and text everywhere
// else, so what a service or a file gets never depends on who is watching.
func newLogHandler(w io.Writer, log LogConfig, level slog.Leveler) slog.Handler {
	opts := &slog.HandlerOptions{Level: level}
	switch format := strings.ToLower(log.Format); {
	case format == "json":
		return slog.NewJSONHandler(w, opts)
	case format == "pretty", format == "" && screenFor(w).terminal:
		return newPrettyHandler(w, opts.Level)
	default:
		return slog.NewTextHandler(w, opts)
	}
}

// parseLevel maps a level name to slog.Level, defaulting to info.
func parseLevel(name string) slog.Level {
	switch strings.ToLower(name) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
