package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"reflect"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"go.yaml.in/yaml/v3"
)

// reloadTimeout is how long a reload waits for a database that does not answer.
const reloadTimeout = 30 * time.Second

// liveKeys are the keys of the config that a reload applies at once. Every other one
// needs a restart, and the log names it when the file changes it.
var liveKeys = map[string]bool{"schedules": true, "secrets": true, "log.level": true}

// configFile is where a serve's config comes from.
type configFile struct {
	path      string
	overrides serveOverrides
}

// reloader applies the config file to a serve that runs.
type reloader struct {
	file    configFile
	db      flywheel.Executor
	driver  flywheel.Driver
	node    *flywheel.Node
	secrets *workers.Secrets
	level   *slog.LevelVar
	logger  *slog.Logger
	timeout time.Duration
	// running is the config in force: what serve started with, and the live keys of the
	// last file that was applied. Only a reload uses it, and they run one at a time.
	running *Config
}

// reload reads the config file again and applies it, or changes nothing, and logs which.
// It ends with ctx, which ends when serve stops.
func (r *reloader) reload(ctx context.Context) {
	limited, cancel := context.WithTimeout(ctx, r.timeout)
	defer cancel()
	changes, err := r.apply(limited)
	switch {
	case err != nil && ctx.Err() != nil:
		r.logger.Info("flywheel serve: config reload abandoned, serve is stopping")
		return
	case err != nil && limited.Err() != nil:
		err = fmt.Errorf("gave up after %s: %w", r.timeout, err)
		fallthrough
	case err != nil:
		r.logger.Error("flywheel serve: config reload refused, still running the previous config", "error", err)
		return
	}
	// Whoever sent the signal looks for this line, so the level that hides more, the old
	// one or the new, does not apply to it.
	level := parseLevel(r.running.Log.Level)
	r.level.Set(min(level, r.level.Level()))
	r.logger.Info("flywheel serve: config reloaded", changes...)
	r.level.Set(level)
	if r.running.Runtime.runsRunner() {
		logSecretProblems(r.logger, r.secrets)
	}
}

// apply is reload without the log and its level. It returns what changed, as the
// attributes of a log line. On an error everything is as it was, the secrets included.
func (r *reloader) apply(ctx context.Context) (changes []any, err error) {
	next, err := r.file.read()
	if err != nil {
		return nil, err
	}
	if err = r.checkAlone(*next); err != nil {
		return nil, err
	}
	// What serve would run from now on can be wrong though the file is not: a schedule's
	// timeout may fit a runtime.default_timeout that waits for a restart.
	effective, restart := takeLiveKeys(*r.running, *next)
	if err = r.check(&effective); err != nil {
		return nil, fmt.Errorf("with the settings that wait for a restart as they are now: %w", err)
	}

	// Until the schedules have changed in the database and here, a job may name a secret
	// of either file. The old file's say where one that both name is, since a job that
	// starts now must not depend on a file that may still be refused. No Replace fails:
	// both sets have been checked.
	both := maps.Clone(next.Secrets)
	if both == nil {
		both = SecretsConfig{}
	}
	maps.Copy(both, r.running.Secrets)
	_ = r.secrets.Replace(both)
	if effective.Runtime.runsScheduler() {
		if changes, err = r.replaceSchedules(ctx, &effective); err != nil {
			_ = r.secrets.Replace(r.running.Secrets)
			return nil, err
		}
	}
	_ = r.secrets.Replace(effective.Secrets)
	r.running = &effective
	if len(restart) > 0 {
		changes = append(changes, "restart_needed", restart)
	}
	return changes, nil
}

// checkAlone reports whether serve would start with cfg.
func (r *reloader) checkAlone(cfg Config) error {
	if cfg.DB.Postgres != "" {
		if _, err := postgresPoolConfig(cfg.DB.Postgres, 1, 1); err != nil {
			return fmt.Errorf("config: %w", err)
		}
	}
	// A file for PostgreSQL may ask for more jobs at once than the open SQLite database
	// allows. Everything else in it can be checked over that one.
	if isSQLite(r.running) && !isSQLite(&cfg) {
		cfg.Runtime.Concurrency = 1
	}
	return r.check(&cfg)
}

// check reports whether serve would run cfg over the open database, as serve checks it
// at the start.
func (r *reloader) check(cfg *Config) error {
	if err := validateConfig(cfg); err != nil {
		return err
	}
	if err := validateServeConfig(cfg, r.db, r.driver); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	return nil
}

// replaceSchedules makes cfg's schedules the declared ones, in the database and in the
// scheduler, and switches off every other active one, as a start does. It returns the
// counts for the log: added and changed compare cfg with what ran until now, and
// disabled is what was still active.
func (r *reloader) replaceSchedules(ctx context.Context, cfg *Config) ([]any, error) {
	specs, err := scheduleSpecs(cfg)
	if err != nil {
		return nil, err
	}
	before, err := scheduleSpecs(r.running)
	if err != nil {
		return nil, err
	}
	orphans, err := orphanSchedules(ctx, r.db, cfg)
	if err != nil {
		return nil, err
	}
	if err = r.node.ReplacePeriodicsWithOptions(ctx, specs, flywheel.ReplacePeriodicsOpts{Disable: orphans}); err != nil {
		return nil, err
	}
	was := make(map[string]flywheel.PeriodicSpec, len(before))
	for _, spec := range before {
		was[spec.Slug] = spec
	}
	added, changed := 0, 0
	for _, spec := range specs {
		if old, ok := was[spec.Slug]; !ok {
			added++
		} else if !reflect.DeepEqual(old, spec) {
			changed++
		}
	}
	return []any{"added", added, "changed", changed, "disabled", len(orphans)}, nil
}

// takeLiveKeys returns running with the live keys of next, and names the other keys in
// which the two differ. It walks the config by its YAML tags, so a new key that nobody
// thought of here is one that needs a restart.
func takeLiveKeys(running, next Config) (effective Config, restart []string) {
	effective = running
	var walk func(prefix string, into, from reflect.Value)
	walk = func(prefix string, into, from reflect.Value) {
		for i := range into.NumField() {
			key, _, _ := strings.Cut(into.Type().Field(i).Tag.Get("yaml"), ",")
			switch {
			case key == "": // the file's own x- keys, which set nothing
			case liveKeys[prefix+key]:
				into.Field(i).Set(from.Field(i))
			case into.Field(i).Kind() == reflect.Struct:
				walk(prefix+key+".", into.Field(i), from.Field(i))
			case !reflect.DeepEqual(into.Field(i).Interface(), from.Field(i).Interface()):
				restart = append(restart, prefix+key)
			}
		}
	}
	walk("", reflect.ValueOf(&effective).Elem(), reflect.ValueOf(next))
	return effective, restart
}

// read returns the config the file holds now, under serve's flags. A start takes a file
// that is missing or says nothing as the defaults. Here that would switch every schedule
// off, and an editor that saves in two steps leaves such a file for a moment, so it is
// refused. So is what is no regular file: opening a FIFO waits for a writer, for good.
func (f configFile) read() (*Config, error) {
	info, err := os.Stat(f.path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", f.path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("config: " + f.path + " is not a regular file")
	}
	data, err := os.ReadFile(f.path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", f.path, err)
	}
	var file yaml.Node
	if err = yaml.Unmarshal(data, &file); err == nil && (file.IsZero() || file.Content[0].ShortTag() == "!!null") {
		return nil, errors.New("config: " + f.path + " holds no config")
	}
	cfg, err := parseConfig(f.path, data)
	if err != nil {
		return nil, err
	}
	f.overrides.apply(cfg)
	return cfg, nil
}
