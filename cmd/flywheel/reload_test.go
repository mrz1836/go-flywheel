package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// reloadWait bounds each wait of the tests that run serve: far above what a loaded
// machine needs, and below the five minutes that the command of a stoppable runs.
const reloadWait = 60 * time.Second

// reloadable is serve running in this process over a config file.
type reloadable struct {
	*database
	path    string
	stops   chan os.Signal
	hangups chan os.Signal
	log     *watchedLog
	done    chan error
}

// watchedLog is serve's log. A test may watch its lines, and hold serve at one.
type watchedLog struct {
	syncBuffer
	watch atomic.Pointer[func(line string)]
}

func (l *watchedLog) Write(p []byte) (int, error) {
	if watch := l.watch.Load(); watch != nil {
		(*watch)(string(p))
	}
	return l.syncBuffer.Write(p)
}

// sqliteFile is the value of a config's db key for a new SQLite file.
func sqliteFile(t *testing.T) string {
	t.Helper()
	return "{sqlite: " + filepath.Join(t.TempDir(), "flywheel.db") + "}"
}

// reloadConfig is a config over the database db selects that logs plain text at info,
// with extra keys under runtime, and rest after it.
func reloadConfig(db, runtime, rest string) string {
	return "db: " + db + "\nruntime: {poll_interval: 20ms, " + runtime + "}\nlog: {format: text}\n" + rest
}

// hourly is a schedules: list with one entry for each slug=interval, which never fires
// in a test.
func hourly(entries ...string) string {
	list := "schedules:\n"
	for _, entry := range entries {
		slug, every, _ := strings.Cut(entry, "=")
		list += "  - {slug: " + slug + ", every: " + every + ", worker: exec, exec: {command: \"true\"}}\n"
	}
	return list
}

// startReloadable runs serve over config, a config's text, until the test ends. change
// may change what serve runs on first.
func startReloadable(t *testing.T, config string, change func(*serveHost)) *reloadable {
	t.Helper()
	path := writeConfigFile(t, config)
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	db, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	r := &reloadable{
		database: db, path: path, stops: make(chan os.Signal, 2), hangups: make(chan os.Signal, 1),
		log: &watchedLog{}, done: make(chan error, 1),
	}
	host := serveHost{
		db: db.ex, driver: db.driver, file: configFile{path: path},
		signals: serveSignals{stop: r.stops, reload: r.hangups, hangup: hangupReloads}, log: r.log,
	}
	if change != nil {
		change(&host)
	}
	db.ex, db.driver = host.db, host.driver
	ctx, cancel := context.WithCancel(context.Background())
	go func() { r.done <- serve(ctx, host, cfg); close(r.done) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-r.done)
	})
	require.Eventually(t, func() bool {
		views, err := flywheel.ListPeriodics(t.Context(), db.ex)
		return strings.Contains(r.log.String(), "flywheel serve: started") && err == nil && (len(views) >= len(cfg.Schedules) || !cfg.Runtime.runsScheduler())
	}, reloadWait, 10*time.Millisecond, "serve started and applied its schedules")
	return r
}

// reload writes config to the file and hangs up, and returns the line serve logs once
// the reload has ended.
func (r *reloadable) reload(t *testing.T, config string) string {
	t.Helper()
	before := len(r.outcomes())
	r.startReload(t, config)
	return r.awaitOutcome(t, before)
}

// startReload is reload without the wait for its end.
func (r *reloadable) startReload(t *testing.T, config string) {
	t.Helper()
	require.NoError(t, os.WriteFile(r.path, []byte(config), 0o600))
	r.hangups <- syscall.SIGHUP
}

// hangup sends a hangup and returns the line serve logs for it.
func (r *reloadable) hangup(t *testing.T) string {
	t.Helper()
	before := len(r.outcomes())
	r.hangups <- syscall.SIGHUP
	return r.awaitOutcome(t, before)
}

// awaitOutcome waits for the reload after the first n to end, and returns its line.
func (r *reloadable) awaitOutcome(t *testing.T, n int) string {
	t.Helper()
	var lines []string
	require.Eventually(t, func() bool { lines = r.outcomes(); return len(lines) > n }, reloadWait, 10*time.Millisecond, "the reload ended")
	return lines[n]
}

// outcomes returns the line of each reload so far.
func (r *reloadable) outcomes() []string {
	return linesWith(r.log.String(), "flywheel serve: config reload")
}

// periodics returns the schedules in the database, by slug.
func (r *reloadable) periodics(t *testing.T) map[string]flywheel.PeriodicView {
	t.Helper()
	views, err := flywheel.ListPeriodics(t.Context(), r.ex)
	require.NoError(t, err)
	bySlug := make(map[string]flywheel.PeriodicView, len(views))
	for _, view := range views {
		bySlug[view.Slug] = view
	}
	return bySlug
}

// run enqueues a shell script with SECRET set to secret, waits for its first attempt to
// end, and returns the attempt's error, or nothing.
func (r *reloadable) run(t *testing.T, script, secret string) string {
	t.Helper()
	args, err := json.Marshal(workers.ShellArgs{Inline: script, Env: map[string]string{"SECRET": secret}})
	require.NoError(t, err)
	id, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(r.ex), workers.ShellKind, args, flywheel.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	var run flywheel.JobRunView
	require.Eventually(t, func() bool {
		var found bool
		run, found, err = flywheel.LatestRun(t.Context(), r.ex, id)
		return err == nil && found && run.FinishedAt != nil
	}, reloadWait, 10*time.Millisecond, "the job ran")
	if run.Error == nil {
		return ""
	}
	return *run.Error
}

// await waits until reached is closed.
func await(t *testing.T, reached <-chan struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-time.After(reloadWait):
		require.FailNow(t, "the reload never came that far")
	}
}

// hookDatabase puts before in front of every statement serve sends.
func hookDatabase(t *testing.T, before func(ctx context.Context, query string) error) func(*serveHost) {
	t.Helper()
	return func(host *serveHost) {
		hooked := stmthook.Wrap(host.db)
		stmthook.Install(t, hooked, stmthook.Hook{Before: func(ctx context.Context, query string, _ []any) error {
			return before(ctx, stmthook.Normalize(query))
		}})
		host.db = hooked
		if dialectOfExecutor(hooked) == flywheel.DialectSQLite {
			host.driver = mustSQLiteDriver(t, hooked)
		} else {
			host.driver = flywheel.NewPostgresDriver(hooked)
		}
	}
}

// periodicWriteSQL matches a write of one schedule's definition.
var periodicWriteSQL = regexp.MustCompile(`^(INSERT INTO|UPDATE) job_periodics\b`)

func TestReloadAddsChangesAndDisables(t *testing.T) {
	t.Parallel()
	reloadAddsChangesAndDisables(t, sqliteFile(t))
}

// reloadAddsChangesAndDisables proves a reload leaves the database as a restart would:
// a new schedule is added, a changed one takes its new definition and keeps its pause,
// one switched off by hand is on again, an unchanged one keeps its next fire, and every
// other active one is switched off, whoever declared it.
func reloadAddsChangesAndDisables(t *testing.T, db string) {
	t.Helper()
	r := startReloadable(t, reloadConfig(db, "", hourly("kept=1h", "changed=1h", "paused=1h", "off=1h", "gone=1h")), nil)
	ctx := t.Context()
	require.NoError(t, flywheel.PausePeriodic(ctx, r.ex, "paused"))
	require.NoError(t, flywheel.SetPeriodicActive(ctx, r.ex, "off", false))
	require.NoError(t, flywheel.UpsertPeriodic(ctx, r.ex, flywheel.PeriodicSpec{Slug: "by-hand", Kind: "exec", Every: time.Hour, Active: true}))
	before := r.periodics(t)

	line := r.reload(t, reloadConfig(db, "", hourly("kept=1h", "changed=2h", "paused=3h", "off=1h", "new=1h")))
	assert.Contains(t, line, `level=INFO msg="flywheel serve: config reloaded" added=1 changed=2 disabled=2`)
	assert.NotContains(t, line, "restart_needed")
	after := r.periodics(t)
	require.Len(t, after, 7)
	assert.Equal(t, before["kept"].NextRunAt, after["kept"].NextRunAt, "an unchanged schedule keeps its next fire")
	assert.Equal(t, 7200, after["changed"].IntervalSeconds)
	assert.Equal(t, 10800, after["paused"].IntervalSeconds)
	assert.True(t, after["paused"].Paused, "a pause outlives a reload")
	for slug, active := range map[string]bool{
		"kept": true, "changed": true, "paused": true, "off": true, "new": true, "gone": false, "by-hand": false,
	} {
		assert.Equal(t, active, after[slug].Active, slug)
	}

	line = r.reload(t, reloadConfig(db, "", hourly("kept=1h", "changed=2h", "paused=3h", "off=1h", "new=1h", "gone=1h")))
	assert.Contains(t, line, "added=1 changed=0 disabled=0")
	assert.True(t, r.periodics(t)["gone"].Active)
	assert.Equal(t, before["gone"].NextRunAt, r.periodics(t)["gone"].NextRunAt, "one that comes back has the next fire it kept")
	assert.Contains(t, r.hangup(t), "added=0 changed=0 disabled=0", "the same file changes nothing")
}

func TestReloadChangesNothingWhenInvalid(t *testing.T) {
	t.Parallel()
	reloadChangesNothingWhenInvalid(t, sqliteFile(t))
}

// reloadChangesNothingWhenInvalid proves a file that serve would not start with, or
// that says nothing, changes no row, no secret and no level, and is refused by name.
func reloadChangesNothingWhenInvalid(t *testing.T, db string) {
	t.Helper()
	const secrets = "secrets: {old: {value: old-value}}\n"
	r := startReloadable(t, reloadConfig(db, "", secrets+hourly("a=1h", "b=1h")), nil)
	before := dumpTable(t, r.database, "job_periodics")
	require.NotEmpty(t, before)

	valid := reloadConfig(db, "", "secrets: {new: {value: new-value}}\n"+hourly("a=2h", "c=1h"))
	for name, tt := range map[string]struct{ config, want string }{
		"a bad cron":            {strings.ReplaceAll(valid, "every: 1h", `cron: "61 * * * *"`), `periodic \"c\"`},
		"a cron that is never":  {strings.ReplaceAll(valid, "every: 1h", `cron: "0 0 30 2 *"`), `periodic \"c\"`},
		"a duplicate slug":      {valid + "  - {slug: a, every: 1h, worker: exec, exec: {command: x}}\n", `duplicate schedule slug \"a\"`},
		"an empty file":         {"", "holds no config"},
		"comments only":         {"# schedules:\n", "holds no config"},
		"an empty document":     {"---\n", "holds no config"},
		"a null document":       {"null\n", "holds no config"},
		"half a file":           {valid[:len(valid)-3], "did not find expected"},
		"an unknown key":        {valid + "schedule: []\n", "field schedule not found"},
		"a key that is no text": {valid + "? !!binary \"//79\"\n: 1\n", "a field not found in the config"},
		"a map key by a merge":  {valid + "  - {slug: d, every: 1h, worker: exec, exec: {command: x, env: {<<: {A: b}, {{ extra }}: x}}}\n", "a map or a list cannot be a key"},
		"an undeclared secret":  {valid + "  - {slug: d, every: 1h, worker: exec, exec: {command: x, env: {A: \"${secret:old}\"}}}\n", `the secret \"old\", which is not declared`},
		"a plain secret":        {valid + "  - {slug: d, every: 1h, worker: exec, exec: {command: x, env: {TOKEN: abc}}}\n", "exec.env.TOKEN holds a secret in plain text"},
		"no such role":          {strings.Replace(valid, "20ms, ", "20ms, role: both", 1), "runtime.role"},
		"a bad combination":     {strings.Replace(valid, "20ms, ", "20ms, retention: 30m, stats_rollup: 1m", 1), "config: "},
		"a dsn that is none":    {strings.Replace(valid, "db: ", "db: {postgres: \"postgres://app:hunter2\"}\nx-db: ", 1), "config: " + badDSN},
		"a dsn with a bad port": {strings.Replace(valid, "db: ", "db: {postgres: \"host=db password = hunter2 port=54x\"}\nx-db: ", 1), "config: " + badDSN},
	} {
		line := r.reload(t, tt.config)
		assert.Contains(t, line, `level=ERROR msg="flywheel serve: config reload refused, still running the previous config" error=`, name)
		assert.Contains(t, line, tt.want, name)
		assert.NotContains(t, line, "hunter2", name)
		assert.Equal(t, before, dumpTable(t, r.database, "job_periodics"), name)
	}
	require.NoError(t, os.Remove(r.path))
	assert.Contains(t, r.hangup(t), "refused")
	assert.Equal(t, before, dumpTable(t, r.database, "job_periodics"))

	assert.Empty(t, r.run(t, `test "$SECRET" = old-value`, "${secret:old}"), "the old secret is still declared")
	assert.Equal(t, `shell: secret "new": not declared`, r.run(t, "true", "${secret:new}"))
	assert.Contains(t, r.reload(t, valid), "added=1 changed=1 disabled=1", "and the next good file is compared with what runs")
}

// TestRefusedReloadKeepsTheSchedulesFiring proves the old schedules go on after a
// refused reload.
func TestRefusedReloadKeepsTheSchedulesFiring(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "", hourly("tick=1s")), nil)
	assert.Contains(t, r.reload(t, reloadConfig(db, "", hourly("tick=1s", "tick=1s"))), "refused")
	refused := time.Now()
	require.Eventually(t, func() bool {
		last := r.periodics(t)["tick"].LastEnqueuedAt
		return last != nil && last.After(refused)
	}, reloadWait, 20*time.Millisecond, "the schedule fires after the refusal")
}

func TestReloadIsOneTransaction(t *testing.T) {
	t.Parallel()
	reloadIsOneTransaction(t, sqliteFile(t))
}

// reloadIsOneTransaction proves a reload whose third write fails leaves everything as
// it was: every row, the schedules serve keeps present, the secrets and the log level.
func reloadIsOneTransaction(t *testing.T, db string) {
	t.Helper()
	errWrite := errors.New("injected write failure")
	var armed atomic.Bool
	var writes atomic.Int32
	const runtime = "schedule_reconcile: 20ms"
	r := startReloadable(t, reloadConfig(db, runtime, "secrets: {old: {value: old-value}}\n"+hourly("a=1h", "b=1h", "c=1h", "d=1h")),
		hookDatabase(t, func(_ context.Context, query string) error {
			if armed.Load() && periodicWriteSQL.MatchString(query) && writes.Add(1) == 3 {
				return errWrite
			}
			return nil
		}))
	before := dumpTable(t, r.database, "job_periodics")

	next := strings.Replace(reloadConfig(db, runtime, "secrets: {new: {value: new-value}}\n"+hourly("a=2h", "b=2h", "c=2h", "e=1h")),
		"log: {", "log: {level: debug, ", 1)
	armed.Store(true)
	line := r.reload(t, next)
	armed.Store(false)
	assert.Contains(t, line, "refused, still running the previous config")
	assert.Contains(t, line, errWrite.Error())
	assert.Equal(t, int32(3), writes.Load(), "the reload stopped at the failure")
	assert.Equal(t, before, dumpTable(t, r.database, "job_periodics"))
	assert.Empty(t, r.run(t, `test "$SECRET" = old-value`, "${secret:old}"))
	assert.Equal(t, `shell: secret "new": not declared`, r.run(t, "true", "${secret:new}"))
	assert.Empty(t, linesWith(r.log.String(), "level=DEBUG"))

	require.NoError(t, flywheel.DeletePeriodic(t.Context(), r.ex, "a"))
	require.Eventually(t, func() bool { return r.periodics(t)["a"].IntervalSeconds == 3600 }, reloadWait, 10*time.Millisecond,
		"serve re-creates a deleted schedule as the old file has it")

	assert.Contains(t, r.reload(t, next), "added=1 changed=3 disabled=1", "a second hangup applies the file")
	assert.Empty(t, r.run(t, `test "$SECRET" = new-value`, "${secret:new}"))
	assert.NotEmpty(t, linesWith(r.log.String(), "level=DEBUG"), "the level too")
}

// TestReloadLeavesARunningJobAlone proves a command that runs across a reload ends as
// it would have, though its schedule and its secret are gone from the file.
func TestReloadLeavesARunningJobAlone(t *testing.T) {
	t.Parallel()
	db, dir := sqliteFile(t), t.TempDir()
	script := filepath.Join(dir, "wait.sh")
	require.NoError(t, os.WriteFile(script, []byte("echo $$ >>"+dir+"/ran\nwhile [ ! -f "+dir+"/open ]; do sleep 0.02; done\n"+
		"test \"$SECRET\" = old-value && echo \"$SECRET\"\n"), 0o600))
	r := startReloadable(t, reloadConfig(db, "", "secrets: {old: {value: old-value}}\n"+
		"schedules:\n  - {slug: long, every: 1s, overlap: skip, worker: shell, shell: {script: "+script+", env: {SECRET: \"${secret:old}\"}}}\n"), nil)
	require.Eventually(t, func() bool { _, err := os.Stat(filepath.Join(dir, "ran")); return err == nil }, reloadWait, 10*time.Millisecond)

	assert.Contains(t, r.reload(t, reloadConfig(db, "", hourly("other=1h"))), "added=1 changed=0 disabled=1")
	require.NoError(t, os.WriteFile(filepath.Join(dir, "open"), nil, 0o600))
	var id, state, output string
	var attempt int
	require.Eventually(t, func() bool {
		return r.ex.QueryRow(t.Context(), `SELECT j.id, j.state, j.attempt, CAST(r.output AS TEXT) FROM jobs j JOIN job_runs r ON r.job_id = j.id
			WHERE r.finished_at IS NOT NULL ORDER BY r.started_at LIMIT 1`).Scan(&id, &state, &attempt, &output) == nil
	}, reloadWait, 10*time.Millisecond)
	assert.Equal(t, string(flywheel.StateSucceeded), state)
	assert.Equal(t, 1, attempt)
	assert.Contains(t, output, "[secret:old]", "its output is still masked")
	assert.Len(t, strings.Fields(mustRead(t, filepath.Join(dir, "ran"))), 1, "it ran once")
}

// TestReloadFromNoSchedules proves the first schedule can arrive by a reload, and is
// kept present from then on.
func TestReloadFromNoSchedules(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "schedule_reconcile: 20ms", ""), nil)
	assert.Contains(t, r.reload(t, reloadConfig(db, "schedule_reconcile: 20ms", hourly("first=1h"))), "added=1 changed=0 disabled=0")
	require.NoError(t, flywheel.DeletePeriodic(t.Context(), r.ex, "first"))
	require.Eventually(t, func() bool { return r.periodics(t)["first"].Active }, reloadWait, 10*time.Millisecond, "it is re-created")
	assert.Contains(t, r.reload(t, reloadConfig(db, "schedule_reconcile: 20ms", "")), "added=0 changed=0 disabled=1")
	assert.False(t, r.periodics(t)["first"].Active)
}

// TestReloadNamesRestartKeys proves a file that changes keys of both kinds is applied
// in part, and that the log names the ones that wait, by name alone and for as long as
// they wait.
func TestReloadNamesRestartKeys(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "", hourly("a=1h")), nil)
	changed := reloadConfig(db, "drain_timeout: 5s, env_allowlist: [], runner_per_queue: false, queues: [default]", hourly("a=2h"))
	changed = strings.Replace(changed, "log: {format: text}", "log: {format: json, level: info}", 1)
	want := `restart_needed="[runtime.queues runtime.runner_per_queue runtime.drain_timeout runtime.env_allowlist log.format]"`
	assert.Contains(t, r.reload(t, changed), "added=0 changed=1 disabled=0 "+want)
	assert.Contains(t, r.hangup(t), "added=0 changed=0 disabled=0 "+want, "they still wait")
	assert.NotContains(t, r.reload(t, reloadConfig(db, "", hourly("a=2h"))), "restart_needed", "the file is back to what runs")
}

// TestReloadComparesWithTheFlags proves serve's flags hold over the file on a reload as
// at the start, so that they are no change to report.
func TestReloadComparesWithTheFlags(t *testing.T) {
	t.Parallel()
	overrides, err := parseServeOverrides(roleAll, "7s")
	require.NoError(t, err)
	db := sqliteFile(t)
	config := reloadConfig(db, "drain_timeout: 7s", hourly("a=1h"))
	r := startReloadable(t, config, func(host *serveHost) { host.file.overrides = overrides })
	line := r.reload(t, reloadConfig(db, "role: scheduler, drain_timeout: 1h", hourly("a=1h", "b=1h")))
	assert.Contains(t, line, "added=1")
	assert.NotContains(t, line, "restart_needed")
}

// TestEveryKeyIsLiveOrNeedsARestart fails when the config gains a key that a reload
// would neither apply nor name.
func TestEveryKeyIsLiveOrNeedsARestart(t *testing.T) {
	t.Parallel()
	var live []string
	var walk func(prefix string, at []int, typ reflect.Type)
	walk = func(prefix string, at []int, typ reflect.Type) {
		for i := range typ.NumField() {
			field := typ.Field(i)
			name, _, _ := strings.Cut(field.Tag.Get("yaml"), ",")
			index := append(slices.Clone(at), i)
			switch {
			case name == "":
				assert.Equal(t, "Extra", field.Name, "a field with no key")
				continue
			case field.Type.Kind() == reflect.Struct:
				walk(name+".", index, field.Type)
				continue
			}
			running, next := defaultConfig(), defaultConfig()
			value := reflect.ValueOf(&next).Elem().FieldByIndex(index)
			value.Set(anyValue(t, field.Type))
			effective, restart := takeLiveKeys(running, next)
			if len(restart) == 0 {
				live = append(live, prefix+name)
				assert.Equal(t, value.Interface(), reflect.ValueOf(effective).FieldByIndex(index).Interface(), name)
				continue
			}
			assert.Equal(t, []string{prefix + name}, restart)
			assert.Equal(t, running, effective, "%s waits", name)
		}
	}
	walk("", nil, reflect.TypeFor[Config]())
	assert.Equal(t, []string{"log.level", "schedules", "secrets"}, live)
}

// anyValue returns a value of type typ that no default has.
func anyValue(t *testing.T, typ reflect.Type) reflect.Value {
	t.Helper()
	value := reflect.New(typ).Elem()
	switch typ.Kind() {
	case reflect.String:
		value.SetString("changed")
	case reflect.Int, reflect.Int64:
		value.SetInt(77)
	case reflect.Pointer:
		value.Set(reflect.New(typ.Elem()))
	case reflect.Slice:
		value.Set(reflect.MakeSlice(typ, 1, 1))
	case reflect.Map:
		value.Set(reflect.MakeMap(typ))
		value.SetMapIndex(reflect.ValueOf("changed"), reflect.New(typ.Elem()).Elem())
	default:
		t.Fatalf("anyValue makes no %s", typ)
	}
	return value
}

// TestReloadValidatesAgainstTheRunningTimeout proves a schedule is checked against the
// settings in force: its timeout fits the file's new runtime.default_timeout, which
// waits for a restart, and not the one that would end its jobs until then.
func TestReloadValidatesAgainstTheRunningTimeout(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	const long = "schedules:\n  - {slug: long, every: 1h, worker: exec, exec: {command: x, timeout_seconds: 3600}}\n"
	r := startReloadable(t, reloadConfig(db, "default_timeout: 1m", hourly("a=1h")), nil)
	line := r.reload(t, reloadConfig(db, "default_timeout: 2h", long))
	assert.Contains(t, line, "refused")
	assert.Contains(t, line, "with the settings that wait for a restart as they are now: config: schedule")
	assert.Contains(t, line, "timeout_seconds (3600) is longer than runtime.default_timeout (1m0s)")
	assert.True(t, r.periodics(t)["a"].Active)
	assert.Contains(t, r.reload(t, reloadConfig(db, "default_timeout: 2h", hourly("a=1h", "b=1h"))), "added=1")
}

func TestReloadForAnotherDatabase(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	next := `{postgres: "postgres://user:hunter2@nowhere.test/other"}`
	line := reloadForAnotherDatabase(t, db, "", next, "concurrency: 8")
	assert.Contains(t, line, `restart_needed="[db.sqlite db.postgres runtime.concurrency]"`)
	assert.NotContains(t, line, "hunter2")
}

// reloadForAnotherDatabase reloads a file that names the other kind of database, with
// settings only that one takes, and proves what is live is applied to the open one. It
// returns the reload's line.
func reloadForAnotherDatabase(t *testing.T, db, runtime, other, otherRuntime string) string {
	t.Helper()
	r := startReloadable(t, reloadConfig(db, runtime, hourly("a=1h")), nil)
	bad := reloadConfig(other, otherRuntime, "schedules:\n  - {slug: b, cron: \"61 * * * *\", worker: exec, exec: {command: x}}\n")
	assert.Contains(t, r.reload(t, bad), "refused", "the rest of the file is still checked")
	unstartable := reloadConfig(other, "retention: 30m, stats_rollup: 1m, "+otherRuntime, hourly("b=1h"))
	assert.Contains(t, r.reload(t, unstartable), "refused", "and so are the settings that wait for a restart")
	line := r.reload(t, reloadConfig(other, otherRuntime, hourly("b=1h")))
	assert.Contains(t, line, "added=1 changed=0 disabled=1")
	assert.True(t, r.periodics(t)["b"].Active, "in the open database")
	return line
}

// TestReloadOfARunner proves a process that runs no scheduler takes the secrets and
// leaves the schedules, which are not its own, alone and out of the log.
func TestReloadOfARunner(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "role: runner", hourly("a=1h")), nil)
	require.NoError(t, flywheel.UpsertPeriodic(t.Context(), r.ex, flywheel.PeriodicSpec{Slug: "elsewhere", Kind: "exec", Every: time.Hour, Active: true}))
	before := dumpTable(t, r.database, "job_periodics")
	line := r.reload(t, reloadConfig(db, "role: runner", "secrets: {new: {value: new-value}, bad: {file: /nonexistent}}\n"+hourly("b=1h")))
	assert.Equal(t, `msg="flywheel serve: config reloaded"`, strings.TrimSpace(line[strings.Index(line, "msg="):]))
	assert.Equal(t, before, dumpTable(t, r.database, "job_periodics"))
	assert.Empty(t, r.run(t, `test "$SECRET" = new-value`, "${secret:new}"))
	// serve logs what the check of the secrets finds after the line reload waits for.
	require.Eventually(t, func() bool {
		return len(linesWith(r.log.String(), `error="secret \"bad\": file not found"`)) == 1
	}, reloadWait, 10*time.Millisecond, "the new secrets are checked")
}

// TestReloadOfAScheduler proves a process that runs no job applies the schedules, and
// says nothing of a secret its host does not have.
func TestReloadOfAScheduler(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "role: scheduler", hourly("a=1h")), nil)
	assert.Contains(t, r.reload(t, reloadConfig(db, "role: scheduler", "secrets: {bad: {file: /nonexistent}}\n"+hourly("b=1h"))), "added=1 changed=0 disabled=1")
	// A check of the secrets would log after the line reload waits for. Reloads run one at
	// a time, so once a second one has logged its line, the first is over.
	assert.Contains(t, r.hangup(t), "added=0 changed=0 disabled=0")
	assert.Empty(t, linesWith(r.log.String(), "has a problem"))
}

// TestReloadSetsTheLogLevel proves the level changes at once, both ways, and that the
// line that says so is logged whichever of the two levels would hide it.
func TestReloadSetsTheLogLevel(t *testing.T) {
	t.Parallel()
	config := reloadConfig(sqliteFile(t), "", "")
	level := func(level string) string { return strings.Replace(config, "log: {", "log: {level: "+level+", ", 1) }
	r := startReloadable(t, level("info"), nil)
	require.Empty(t, linesWith(r.log.String(), "level=DEBUG"))
	assert.Contains(t, r.reload(t, level("debug")), "config reloaded")
	r.run(t, "true", "")
	assert.NotEmpty(t, linesWith(r.log.String(), "level=DEBUG"))

	assert.Contains(t, r.reload(t, level("error")), "config reloaded", "the old level shows it")
	assert.Contains(t, r.reload(t, ""), "level=ERROR", "a refusal shows at every level")
	quiet := len(linesWith(r.log.String(), "level=DEBUG"))
	r.run(t, "true", "")
	assert.Len(t, linesWith(r.log.String(), "level=DEBUG"), quiet, "and the new level is in force after it")

	assert.Contains(t, r.reload(t, level("info")), "config reloaded", "the new level shows it")
}

// TestReloadKeepsBothSecretsUntilTheCommit holds serve between the commit of the new
// schedules and the end of the reload, and proves a job that a schedule fires then
// finds its secret, whether it was fired from the old definition or the new one.
func TestReloadKeepsBothSecretsUntilTheCommit(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	r := startReloadable(t, reloadConfig(db, "", "secrets: {old: {value: a-value}}\n"+hourly("a=1h")), nil)
	require.NoError(t, flywheel.PausePeriodic(t.Context(), r.ex, "a"))

	// The scheduler logs a paused schedule once its transaction has committed.
	committed, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	watch := func(line string) {
		if strings.Contains(line, "declared periodic is paused") {
			r.log.watch.Store(nil)
			close(committed)
			<-held
		}
	}
	r.log.watch.Store(&watch)
	r.startReload(t, reloadConfig(db, "", "secrets: {new: {value: a-value}}\n"+hourly("a=2h")))
	await(t, committed)
	fromOld, fromNew := r.run(t, `test "$SECRET" = a-value`, "${secret:old}"), r.run(t, `test "$SECRET" = a-value`, "${secret:new}")
	release()
	assert.Empty(t, fromOld)
	assert.Empty(t, fromNew)
	require.Eventually(t, func() bool { return len(r.outcomes()) == 1 }, reloadWait, 10*time.Millisecond)
	assert.Equal(t, `shell: secret "old": not declared`, r.run(t, "true", "${secret:old}"), "then only the file's are left")
}

// TestJobDuringAReloadGetsTheOldSecret holds a reload before it writes, and proves a job
// that names a secret both files declare still gets the running one's: the new file may
// yet be refused. It also proves serve gives the reload a limit.
func TestJobDuringAReloadGetsTheOldSecret(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	entered, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(held) })
	t.Cleanup(release)
	var armed atomic.Bool
	var limit time.Duration
	r := startReloadable(t, reloadConfig(db, "", "secrets: {shared: {value: old-value}}\n"), hookDatabase(t, func(ctx context.Context, query string) error {
		deadline, bounded := ctx.Deadline()
		if bounded && periodicReadSQL.MatchString(query) && armed.CompareAndSwap(true, false) {
			limit = time.Until(deadline)
			close(entered)
			<-held
		}
		return nil
	}))
	armed.Store(true)
	r.startReload(t, reloadConfig(db, "", "secrets: {shared: {value: new-value}}\n"))
	await(t, entered)
	assert.InDelta(t, reloadTimeout, limit, float64(10*time.Second))
	assert.Empty(t, r.run(t, `test "$SECRET" = old-value`, "${secret:shared}"))
	release()
	require.Eventually(t, func() bool { return len(r.outcomes()) == 1 }, reloadWait, 10*time.Millisecond)
	assert.Empty(t, r.run(t, `test "$SECRET" = new-value`, "${secret:shared}"))
}

// TestSecretRotatesAcrossReloads changes where a secret is again and again while jobs
// that use it run, and proves each one finds one of its values.
func TestSecretRotatesAcrossReloads(t *testing.T) {
	t.Parallel()
	db, dir := sqliteFile(t), t.TempDir()
	config := func(file string) string {
		return reloadConfig(db, "", "secrets: {rotated: {file: "+dir+"/"+file+"}}\n")
	}
	for _, file := range []string{"one", "two"} {
		require.NoError(t, os.WriteFile(filepath.Join(dir, file), []byte("value-"+file), 0o600))
	}
	r := startReloadable(t, config("one"), nil)
	client := flywheel.NewClient(r.ex)
	args, err := json.Marshal(workers.ShellArgs{
		Inline: `case "$SECRET" in value-one|value-two) ;; *) exit 1;; esac`, Env: map[string]string{"SECRET": "${secret:rotated}"},
	})
	require.NoError(t, err)
	const rounds = 20
	for round := range rounds {
		for range 3 {
			_, err := flywheel.Enqueue(t.Context(), client, workers.ShellKind, args, flywheel.InsertOpts{MaxAttempts: 1})
			require.NoError(t, err)
		}
		r.reload(t, config([]string{"two", "one"}[round%2]))
	}
	var succeeded int
	require.Eventually(t, func() bool {
		var open int
		return r.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE finalized_at IS NULL`).Scan(&open) == nil && open == 0
	}, reloadWait, 10*time.Millisecond)
	require.NoError(t, r.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE state = 'succeeded'`).Scan(&succeeded))
	assert.Equal(t, 3*rounds, succeeded)
}

// TestHangupDuringTheStartIsKept proves a hangup that arrives while serve migrates
// reloads the file once serve runs.
func TestHangupDuringTheStartIsKept(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	var r *reloadable
	var sent atomic.Bool
	r = startReloadable(t, reloadConfig(db, "", hourly("a=1h")), func(host *serveHost) {
		hangups := make(chan os.Signal, 1)
		host.signals.reload = hangups
		path := host.file.path
		hookDatabase(t, func(_ context.Context, query string) error {
			if strings.HasPrefix(query, "CREATE TABLE") && sent.CompareAndSwap(false, true) {
				assert.NoError(t, os.WriteFile(path, []byte(reloadConfig(db, "", hourly("b=1h"))), 0o600))
				hangups <- syscall.SIGHUP
			}
			return nil
		})(host)
	})
	require.True(t, sent.Load(), "the hangup came during the migration")
	require.Eventually(t, func() bool { return len(r.outcomes()) == 1 }, reloadWait, 10*time.Millisecond)
	// The reload may come before the scheduler has applied what serve started with.
	assert.Contains(t, r.outcomes()[0], "added=1 changed=0")
	assert.True(t, r.periodics(t)["b"].Active)
	assert.False(t, r.periodics(t)["a"].Active)
}

// TestHangupsDuringAReloadMakeOneMore proves hangups that arrive while a reload is in
// progress are neither lost nor run beside it: one more reload follows, with the file
// as it is then.
func TestHangupsDuringAReloadMakeOneMore(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	entered, release := make(chan struct{}), make(chan struct{})
	var armed atomic.Bool
	r := startReloadable(t, reloadConfig(db, "", hourly("a=1h")), hookDatabase(t, func(_ context.Context, query string) error {
		if periodicWriteSQL.MatchString(query) && armed.CompareAndSwap(true, false) {
			close(entered)
			<-release
		}
		return nil
	}))
	armed.Store(true)
	r.startReload(t, reloadConfig(db, "", hourly("a=1h", "b=1h")))
	await(t, entered)
	require.NoError(t, os.WriteFile(r.path, []byte(reloadConfig(db, "", hourly("a=1h", "c=1h"))), 0o600))
	for range 3 {
		select { // as the runtime hands a signal over
		case r.hangups <- syscall.SIGHUP:
		default:
		}
	}
	assert.Empty(t, r.outcomes())
	close(release)
	require.Eventually(t, func() bool { return len(r.outcomes()) == 2 }, reloadWait, 10*time.Millisecond)
	assert.Contains(t, r.outcomes()[1], "added=1 changed=0 disabled=1")
	assert.True(t, r.periodics(t)["c"].Active)
	assert.Contains(t, r.hangup(t), "added=0", "and no third was waiting")
	assert.Len(t, r.outcomes(), 3)
}

// TestStopIsNotHeldByAReload proves serve stops while a reload waits on the database: a
// stop signal cancels the reload, which gives back SQLite's only connection, and the
// running job finishes.
func TestStopIsNotHeldByAReload(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	entered := make(chan struct{})
	var armed atomic.Bool
	r := startReloadable(t, reloadConfig(db, "", hourly("a=1h")), hookDatabase(t, func(ctx context.Context, query string) error {
		if periodicWriteSQL.MatchString(query) && armed.CompareAndSwap(true, false) {
			close(entered) // inside the transaction, which holds the connection
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}))
	id, open := gatedJob(t, r.database, "default")
	armed.Store(true)
	r.startReload(t, reloadConfig(db, "", hourly("a=2h")))
	await(t, entered)
	r.stopsDuringAReload(t, id, open)
}

// stopsDuringAReload sends a stop while a reload waits on the database, lets the running
// job finish, and proves that serve returned with the job done and nothing reloaded. The
// line it looks for is the one of a reload that a stop cancelled, and not of one that
// gave up by itself, so the wait needs no limit of its own.
func (r *reloadable) stopsDuringAReload(t *testing.T, id string, open func()) {
	t.Helper()
	r.stops <- syscall.SIGTERM
	open()
	select {
	case err := <-r.done:
		require.NoError(t, err)
	case <-time.After(reloadWait):
		require.FailNow(t, "the reload held serve")
	}
	awaitJob(t, r.database, id, flywheel.StateSucceeded)
	assert.Contains(t, r.outcomes()[0], `level=INFO msg="flywheel serve: config reload abandoned, serve is stopping"`)
	assert.Equal(t, 3600, r.periodics(t)["a"].IntervalSeconds, "the reload changed nothing")
}

// TestJobsAreCancelledDuringAReload proves the drain timeout and a second signal still
// cancel the running jobs while a reload does not end, and that the jobs and the reload
// share one cancelGrace: serve returns that long after the cancel, though the jobs took
// some of it to end.
func TestJobsAreCancelledDuringAReload(t *testing.T) {
	t.Parallel()
	for name, tt := range map[string]struct {
		limit time.Duration
		stops []os.Signal
		after time.Duration
	}{
		"the drain timeout": {15 * time.Second, []os.Signal{syscall.SIGTERM}, 15 * time.Second},
		"a second signal":   {0, []os.Signal{syscall.SIGTERM, syscall.SIGINT}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				hung := make(chan struct{})
				defer close(hung)
				stops, hangups := make(chan os.Signal, 2), make(chan os.Signal, 1)
				hangups <- syscall.SIGHUP
				cancelled := make(chan struct{})
				var waited time.Duration
				start := time.Now()
				err := runUntilStopped(t.Context(), serveSignals{stop: stops, reload: hangups}, func(context.Context) error {
					<-cancelled
					waited = time.Since(start)
					time.Sleep(3 * time.Second) // the commands take a while to die
					return nil
				}, func(context.Context) {
					for _, sig := range tt.stops {
						stops <- sig
					}
					<-hung
				}, tt.limit, func() { close(cancelled) }, slog.New(slog.DiscardHandler))
				require.ErrorIs(t, err, errReloadStillRunning)
				assert.Equal(t, tt.after, waited)
				assert.Equal(t, tt.after+cancelGrace, time.Since(start))
			})
		})
	}
}

// TestServeGivesUpOnAHungReload proves serve waits cancelGrace, and no longer, for a
// reload that does not end when it is cancelled, and then leaves the database open.
func TestServeGivesUpOnAHungReload(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		hung := make(chan struct{})
		defer close(hung)
		stops, hangups := make(chan os.Signal, 2), make(chan os.Signal, 1)
		hangups <- syscall.SIGHUP
		start := time.Now()
		err := runUntilStopped(t.Context(), serveSignals{stop: stops, reload: hangups}, func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}, func(context.Context) {
			stops <- syscall.SIGTERM
			<-hung
		}, 0, func() {}, slog.New(slog.DiscardHandler))
		require.ErrorIs(t, err, errReloadStillRunning)
		assert.Equal(t, cancelGrace, time.Since(start))
		closeAfterServe(&database{close: func() { assert.Fail(t, "the database was closed") }}, err)
	})
}

// TestReloadEndsWithTheNode proves that when the Node ends by itself, serve cancels the
// reload in progress and returns once it has ended, with the Node's error.
func TestReloadEndsWithTheNode(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		hangups, reloading := make(chan os.Signal, 1), make(chan struct{})
		hangups <- syscall.SIGHUP
		failed, ended := errors.New("a component failed"), false
		start := time.Now()
		err := runUntilStopped(t.Context(), serveSignals{reload: hangups}, func(context.Context) error {
			<-reloading
			return failed
		}, func(ctx context.Context) {
			close(reloading)
			<-ctx.Done()
			time.Sleep(time.Second)
			ended = true
		}, 0, func() {}, slog.New(slog.DiscardHandler))
		require.ErrorIs(t, err, failed)
		require.NotErrorIs(t, err, errReloadStillRunning)
		assert.True(t, ended)
		assert.Equal(t, time.Second, time.Since(start))
	})
}

// TestNoReloadStartsInADrain proves a stop ends the reload in progress at once, and that
// a hangup that waited for it starts no other, however long the drain goes on.
func TestNoReloadStartsInADrain(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		stops, hangups := make(chan os.Signal, 1), make(chan os.Signal, 1)
		hangups <- syscall.SIGHUP
		reloads, start := 0, time.Now()
		var ended time.Duration
		require.NoError(t, runUntilStopped(t.Context(), serveSignals{stop: stops, reload: hangups}, func(ctx context.Context) error {
			<-ctx.Done()
			time.Sleep(time.Minute) // a job that runs on
			return nil
		}, func(ctx context.Context) {
			if reloads++; reloads == 1 {
				hangups <- syscall.SIGHUP
				stops <- syscall.SIGTERM
			}
			<-ctx.Done()
			ended = time.Since(start)
		}, 0, func() {}, slog.New(slog.DiscardHandler)))
		assert.Equal(t, 1, reloads)
		assert.Zero(t, ended, "the stop ended it, and not the end of the Node")
	})
}

// TestReloadGivesUp proves a reload ends by itself when the database does not answer,
// and leaves everything as it was.
func TestReloadGivesUp(t *testing.T) {
	t.Parallel()
	db := sqliteFile(t)
	cfg, err := LoadConfig(writeConfigFile(t, reloadConfig(db, "", "secrets: {old: {value: old-value}}\n"+hourly("a=1h"))))
	require.NoError(t, err)
	opened, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(opened.close)
	require.NoError(t, flywheel.Migrate(t.Context(), opened.ex))
	host := serveHost{db: opened.ex, driver: opened.driver}
	hookDatabase(t, func(ctx context.Context, query string) error {
		if periodicWriteSQL.MatchString(query) {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})(&host)
	var log syncBuffer
	logger := slogTo(&log, LogConfig{Format: "text"})
	secrets, err := newServeSecrets(cfg)
	require.NoError(t, err)
	node, err := newServeNode(cfg, host.db, host.driver, logger, secrets)
	require.NoError(t, err)
	r := &reloader{
		file: configFile{path: writeConfigFile(t, reloadConfig(db, "", "secrets: {new: {value: new-value}}\n"+hourly("a=2h")))},
		db:   host.db, driver: host.driver, node: node, secrets: secrets, level: new(slog.LevelVar), logger: logger,
		timeout: 20 * time.Millisecond, running: cfg,
	}
	r.reload(t.Context())
	assert.Contains(t, log.String(), "refused")
	assert.Contains(t, log.String(), "gave up after 20ms")
	assert.Same(t, cfg, r.running)
	_, err = workers.ExecWorker{Secrets: secrets}.Work(t.Context(), &flywheel.Job[workers.ExecArgs]{
		Args: workers.ExecArgs{Command: "true", Env: map[string]string{"A": "${secret:new}"}},
	})
	assert.ErrorContains(t, err, `secret "new": not declared`)
}

func TestReloadsUnderLoad(t *testing.T) {
	t.Parallel()
	reloadsUnderLoad(t, sqliteFile(t), "", 150)
}

// reloadsUnderLoad reloads again and again, with other schedules each time, while serve
// works off jobs, and proves each job ran to its end exactly once.
func reloadsUnderLoad(t *testing.T, db, runtime string, jobs int) {
	t.Helper()
	ran := filepath.Join(t.TempDir(), "ran")
	config := func(round int) string {
		return reloadConfig(db, runtime, fmt.Sprintf("secrets: {s%d: {value: value-%d}}\n", round, round)+
			hourly("kept=1h", fmt.Sprintf("changed=%dh", round+1), fmt.Sprintf("round-%d=1h", round%3)))
	}
	r := startReloadable(t, config(0), nil)
	client := flywheel.NewClient(r.ex)
	for i := range jobs {
		_, err := flywheel.Enqueue(t.Context(), client, workers.ShellKind,
			fmt.Appendf(nil, `{"inline": "echo job-%d >>%s"}`, i, ran), flywheel.InsertOpts{})
		require.NoError(t, err)
	}
	reloads, open, limit := 0, jobs, time.Now().Add(2*time.Minute)
	for open > 0 || reloads < 10 {
		require.True(t, time.Now().Before(limit), "after two minutes and %d reloads, %d of %d jobs are not done", reloads, open, jobs)
		reloads++
		require.Contains(t, r.reload(t, config(reloads)), "config reloaded")
		require.NoError(t, r.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE finalized_at IS NULL`).Scan(&open))
	}
	var succeeded, runs int
	require.NoError(t, r.ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs WHERE state = 'succeeded' AND attempt = 1`).Scan(&succeeded))
	require.NoError(t, r.ex.QueryRow(t.Context(), `SELECT count(*) FROM job_runs WHERE outcome = 'success'`).Scan(&runs))
	assert.Equal(t, jobs, succeeded, "over %d reloads", reloads)
	assert.Equal(t, jobs, runs)
	lines := strings.Fields(mustRead(t, ran))
	assert.Len(t, lines, jobs)
	slices.Sort(lines)
	assert.Len(t, slices.Compact(lines), jobs, "no command ran twice")
}
