package main

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeConfigFile writes content to a temp flywheel.yaml and returns its path.
func writeConfigFile(t *testing.T, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "flywheel.yaml")
	require.NoError(t, os.WriteFile(p, []byte(content), 0o600))
	return p
}

func TestLoadConfigDefaultsWhenFileMissing(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig(filepath.Join(t.TempDir(), "absent.yaml"))
	require.NoError(t, err)
	assert.Equal(t, []string{"default", "periodic"}, cfg.Runtime.Queues)
	assert.Equal(t, 4, cfg.Runtime.Concurrency)
	assert.Equal(t, 30*time.Second, cfg.Runtime.Lease.Std())
	assert.Equal(t, "info", cfg.Log.Level)
}

func TestLoadConfigParsesDurationsAndSchedules(t *testing.T) {
	t.Parallel()
	p := writeConfigFile(t, `
db:
  sqlite: /tmp/x.db
runtime:
  queues: [q1]
  lease: 45s
  poll_interval: 100ms
schedules:
  - slug: nightly
    cron: "0 2 * * *"
    worker: exec
    exec:
      command: /bin/echo
      args: ["hi"]
      timeout_seconds: 30
  - slug: ping
    every: 1m
    worker: http
    http:
      url: https://x.test/health
`)
	cfg, err := LoadConfig(p)
	require.NoError(t, err)
	assert.Equal(t, 45*time.Second, cfg.Runtime.Lease.Std())
	assert.Equal(t, 100*time.Millisecond, cfg.Runtime.PollInterval.Std())
	require.Len(t, cfg.Schedules, 2)
	assert.Equal(t, "exec", cfg.Schedules[0].Worker)
	require.NotNil(t, cfg.Schedules[0].Exec)
	assert.Equal(t, "/bin/echo", cfg.Schedules[0].Exec.Command)
	assert.Equal(t, 30, cfg.Schedules[0].Exec.TimeoutSeconds)
	assert.Equal(t, time.Minute, cfg.Schedules[1].Every.Std())
	require.NotNil(t, cfg.Schedules[1].HTTP)
	assert.Equal(t, "https://x.test/health", cfg.Schedules[1].HTTP.URL)
}

func TestLoadConfigParsesLocalRunnerSchedules(t *testing.T) {
	t.Parallel()
	p := writeConfigFile(t, `
db:
  sqlite: /tmp/x.db
schedules:
  - slug: maint
    every: 24h
    worker: shell
    shell:
      script: /usr/local/bin/maintenance.sh
      args: ["--verbose"]
      timeout_seconds: 600
  - slug: sync
    cron: "0 * * * *"
    worker: python
    python:
      script: /opt/sync.py
      interpreter: python3
  - slug: deps
    every: 24h
    worker: mage
    mage:
      targets: ["deps:update"]
      binary: magex
      dir: /repo
`)
	cfg, err := LoadConfig(p)
	require.NoError(t, err)
	require.Len(t, cfg.Schedules, 3)

	require.NotNil(t, cfg.Schedules[0].Shell)
	assert.Equal(t, "/usr/local/bin/maintenance.sh", cfg.Schedules[0].Shell.Script)
	assert.Equal(t, []string{"--verbose"}, cfg.Schedules[0].Shell.Args)
	assert.Equal(t, 600, cfg.Schedules[0].Shell.TimeoutSeconds)

	require.NotNil(t, cfg.Schedules[1].Python)
	assert.Equal(t, "/opt/sync.py", cfg.Schedules[1].Python.Script)
	assert.Equal(t, "python3", cfg.Schedules[1].Python.Interpreter)

	require.NotNil(t, cfg.Schedules[2].Mage)
	assert.Equal(t, []string{"deps:update"}, cfg.Schedules[2].Mage.Targets)
	assert.Equal(t, "magex", cfg.Schedules[2].Mage.Binary)
	assert.Equal(t, "/repo", cfg.Schedules[2].Mage.Dir)
}

func TestLoadConfigValidationErrors(t *testing.T) {
	t.Parallel()
	tests := map[string]string{
		"exec without command":     "schedules:\n  - slug: s\n    every: 1m\n    worker: exec\n",
		"http without url":         "schedules:\n  - slug: s\n    every: 1m\n    worker: http\n",
		"shell without script":     "schedules:\n  - slug: s\n    every: 1m\n    worker: shell\n",
		"python without source":    "schedules:\n  - slug: s\n    every: 1m\n    worker: python\n",
		"shell with two sources":   "schedules:\n  - {slug: s, every: 1m, worker: shell, shell: {script: a.sh, inline: b}}\n",
		"python with two sources":  "schedules:\n  - {slug: s, every: 1m, worker: python, python: {script: a.py, module: b}}\n",
		"mage without targets":     "schedules:\n  - slug: s\n    every: 1m\n    worker: mage\n    mage: {dir: /x}\n",
		"unknown worker":           "schedules:\n  - slug: s\n    every: 1m\n    worker: bogus\n    exec: {command: x}\n",
		"both cron and every":      "schedules:\n  - slug: s\n    cron: \"* * * * *\"\n    every: 1m\n    worker: exec\n    exec: {command: x}\n",
		"neither cron nor every":   "schedules:\n  - slug: s\n    worker: exec\n    exec: {command: x}\n",
		"duplicate slug":           "schedules:\n  - {slug: dup, every: 1m, worker: exec, exec: {command: x}}\n  - {slug: dup, every: 1m, worker: exec, exec: {command: y}}\n",
		"bad duration":             "runtime:\n  lease: not-a-duration\n",
		"overflowing duration":     "runtime:\n  retention: 200000d\n",
		"negative retention":       "runtime:\n  retention: -14d\n",
		"negative drain timeout":   "runtime:\n  drain_timeout: -1s\n",
		"negative default timeout": "runtime:\n  default_timeout: -1s\n",
		"timeout over the default": "runtime:\n  default_timeout: 1m\nschedules:\n  - {slug: s, every: 1h, worker: http, http: {url: \"https://x.test\", timeout_seconds: 61}}\n",
		"negative every":           "schedules:\n  - {slug: s, cron: \"* * * * *\", every: -5m, worker: exec, exec: {command: x}}\n",
	}
	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, err := LoadConfig(writeConfigFile(t, body))
			require.Error(t, err)
		})
	}
}

// TestLoadConfigRefusesUnknownKeys proves a key the config does not define is
// refused by name, at every level, instead of being dropped along with the
// setting it was meant to make.
func TestLoadConfigRefusesUnknownKeys(t *testing.T) {
	t.Parallel()
	for key, body := range map[string]string{
		"runtimes":       "runtimes:\n  concurrency: 1\n",
		"pollinterval":   "runtime:\n  pollinterval: 1s\n",
		"evry":           "schedules:\n  - {slug: s, evry: 1m, cron: \"* * * * *\", worker: exec, exec: {command: x}}\n",
		"timeout_second": "schedules:\n  - {slug: s, every: 1m, worker: exec, exec: {command: x, timeout_second: 30}}\n",
	} {
		t.Run(key, func(t *testing.T) {
			t.Parallel()
			_, err := LoadConfig(writeConfigFile(t, body))
			require.ErrorContains(t, err, "field "+key+" not found")
		})
	}
}

// TestLoadConfigAllowsExtensionKeys proves a top-level key starting with x- is
// allowed, to hold an anchor the rest of the file reuses, and only there: below
// the top level it is an unknown key like any other, and what an anchor holds is
// still checked where it is used.
func TestLoadConfigAllowsExtensionKeys(t *testing.T) {
	t.Parallel()
	const uses = "schedules:\n  - {slug: s, every: 1m, worker: exec, exec: {<<: *base, command: x}}\n"
	cfg, err := LoadConfig(writeConfigFile(t, "x-base: &base {env: {A: \"1\"}, timeout_seconds: 30}\n"+uses))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"A": "1"}, cfg.Schedules[0].Exec.Env)
	assert.Equal(t, 30, cfg.Schedules[0].Exec.TimeoutSeconds)

	for key, body := range map[string]string{
		"x-nested":       "runtime:\n  x-nested: 1\n",
		"xbase":          "xbase: {a: 1}\n",
		"timeout_second": "x-base: &base {timeout_second: 30}\n" + uses,
	} {
		_, err := LoadConfig(writeConfigFile(t, body))
		require.ErrorContains(t, err, "field "+key+" not found")
	}
}

// TestLoadConfigAcceptsAnEmptyFile proves a file with nothing in it, or nothing
// but comments, runs on the defaults.
func TestLoadConfigAcceptsAnEmptyFile(t *testing.T) {
	t.Parallel()
	for name, body := range map[string]string{"empty": "", "comments": "# nothing yet\n", "document marker": "---\n"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := LoadConfig(writeConfigFile(t, body))
			require.NoError(t, err)
			assert.Equal(t, []string{"default", "periodic"}, cfg.Runtime.Queues)
		})
	}
}

// commentedSetting is a setting flywheel.example.yaml shows commented out, in
// its db and runtime sections.
var commentedSetting = regexp.MustCompile(`(?m)^  # ([a-z_]+: )`)

// TestDocumentedConfigsLoad proves every config the repository shows loads, and that
// its schedules hold to its secrets: the example file as it ships and with its
// commented settings turned on, and each yaml block of the documentation.
func TestDocumentedConfigsLoad(t *testing.T) {
	t.Parallel()
	example := mustRead(t, "flywheel.example.yaml")
	all := commentedSetting.ReplaceAllString(example, "  $1")
	require.NotEqual(t, example, all)
	configs := map[string]string{
		"example":                       example,
		"example, every setting on":     all,
		"examples/local-tasks's config": "db: {sqlite: local-tasks.db}\n",
	}
	docs, err := filepath.Glob("../../docs/*.md")
	require.NoError(t, err)
	guides, err := filepath.Glob("../../docs/guides/*.md")
	require.NoError(t, err)
	require.NotEmpty(t, guides, "docs/guides holds the guides")
	docs = append(docs, guides...)
	blocks := 0
	for _, path := range append(docs, "README.md", "../../README.md") {
		for i, block := range strings.Split(mustRead(t, path), "```yaml\n")[1:] {
			body, _, closed := strings.Cut(block, "```")
			require.True(t, closed, path)
			if strings.HasPrefix(body, "  - slug:") { // one entry of the list
				body = "schedules:\n" + body
			}
			configs[fmt.Sprintf("%s, block %d", path, i+1)] = body
			blocks++
		}
	}
	require.GreaterOrEqual(t, blocks, 8, "the documentation's yaml blocks are found")
	for name, body := range configs {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := LoadConfig(writeConfigFile(t, body))
			require.NoError(t, err)
			_, err = newServeSecrets(cfg)
			require.NoError(t, err, "serve takes its schedules")
		})
	}
}

// TestExplicitConfigMustExist proves --config refuses a path with no file, or an
// empty one, while a missing file at the default path still runs on the
// defaults.
func TestExplicitConfigMustExist(t *testing.T) {
	dir := t.TempDir() // not parallel: it moves the working directory and HOME
	t.Chdir(dir)
	t.Setenv("HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", dir)
	for _, path := range []string{filepath.Join(dir, "typo.yaml"), ""} {
		_, err := runRoot(t.Context(), "--config", path, "doctor")
		require.ErrorContains(t, err, "--config", "%q", path)
		require.ErrorIs(t, err, os.ErrNotExist, "%q", path)
	}
	_, err := runRoot(t.Context(), "--config", defaultConfigPath(), "doctor")
	require.ErrorContains(t, err, "--config", "the default path, given explicitly, must exist too")

	out, err := runRoot(t.Context(), "doctor")
	require.NoError(t, err)
	assert.Contains(t, out, defaultConfigPath())
}

// TestValidateConfigNamesTheFirstMistake proves what validateConfig says of each mistake,
// and which one it names of several: the config starts with all of them, and each step
// repairs the one that was named.
func TestValidateConfigNamesTheFirstMistake(t *testing.T) {
	t.Parallel()
	cfg := &Config{
		Runtime: RuntimeConfig{
			Role: "both", Retention: Duration(-time.Hour), DefaultTimeout: Duration(-time.Second), DrainTimeout: Duration(-time.Second),
		},
		Schedules: []ScheduleEntry{
			{Worker: "bogus", Cron: "* * * * *", Every: Duration(-5 * time.Minute)},
			{Slug: "a", Worker: "http", Every: Duration(time.Hour)},
			{Slug: "c", Worker: "shell", Every: Duration(time.Hour)},
			{Slug: "d", Worker: "python", Every: Duration(time.Hour)},
			{Slug: "e", Worker: "mage"},
		},
	}
	runtime, a, b, c, d, e := &cfg.Runtime, &cfg.Schedules[0], &cfg.Schedules[1], &cfg.Schedules[2], &cfg.Schedules[3], &cfg.Schedules[4]
	for _, mistake := range []struct {
		want   string
		repair func()
	}{
		{`runtime.role "both" is not all, runner, or scheduler`, func() { runtime.Role = roleAll }},
		{"runtime.retention (-1h0m0s) must not be negative; leave it unset to keep finished jobs", func() { runtime.Retention = 0 }},
		{"runtime.default_timeout (-1s) must not be negative; leave it unset for none", func() { runtime.DefaultTimeout = Duration(time.Minute) }},
		{"runtime.drain_timeout (-1s) must not be negative; leave it unset to wait for running jobs", func() { runtime.DrainTimeout = 0 }},

		{"schedule[0] is missing a slug", func() { a.Slug = "a" }},
		{`schedule "a" has unknown worker "bogus" (want exec, http, shell, python, or mage)`, func() { a.Worker = "exec" }},
		{`schedule "a" (exec) needs an exec.command`, func() { a.Exec = &execSpec{TimeoutSeconds: 61} }},
		{`schedule "a" (exec) needs an exec.command`, func() { a.Exec.Command = "x" }},
		{`schedule "a": timeout_seconds (61) is longer than runtime.default_timeout (1m0s), which would end it first`, func() { a.Exec.TimeoutSeconds = 60 }},
		{`schedule "a": every (-5m0s) must be positive`, func() { a.Every = Duration(time.Hour) }},
		{`schedule "a" needs exactly one of cron or every`, func() { a.Cron = "" }},

		{`duplicate schedule slug "a"`, func() { b.Slug = "b" }},
		{`schedule "b" (http) needs an http.url`, func() { b.HTTP = &httpSpec{} }},
		{`schedule "b" (http) needs an http.url`, func() { b.HTTP.URL = "https://x.test" }},

		{`schedule "c" (shell) needs exactly one of shell.script or shell.inline`, func() { c.Shell = &shellSpec{} }},
		{`schedule "c" (shell) needs exactly one of shell.script or shell.inline`, func() { c.Shell = &shellSpec{Script: "a", Inline: "b"} }},
		{`schedule "c" (shell) needs exactly one of shell.script or shell.inline`, func() { c.Shell.Script = "" }},

		{`schedule "d" (python) needs exactly one of python.script, python.module, or python.inline`, func() { d.Python = &pythonSpec{} }},
		{`schedule "d" (python) needs exactly one of python.script, python.module, or python.inline`, func() { d.Python = &pythonSpec{Module: "a", Inline: "b"} }},
		{`schedule "d" (python) needs exactly one of python.script, python.module, or python.inline`, func() { d.Python.Module = "" }},

		{`schedule "e" (mage) needs at least one mage.targets entry`, func() { e.Mage = &mageSpec{} }},
		{`schedule "e" (mage) needs at least one mage.targets entry`, func() { e.Mage.Targets = []string{"x"} }},
		{`schedule "e" needs exactly one of cron or every`, func() { e.Cron = "* * * * *" }},
	} {
		require.EqualError(t, validateConfig(cfg), "config: "+mistake.want)
		mistake.repair()
	}
	require.NoError(t, validateConfig(cfg))
}

// TestLoadConfigTakesAnyConcurrency proves both databases take what the file says, and
// four jobs at once when it says nothing.
func TestLoadConfigTakesAnyConcurrency(t *testing.T) {
	t.Parallel()
	for _, db := range []string{"sqlite: x.db", "postgres: postgres://x"} {
		for runtime, want := range map[string]int{"": 4, "concurrency: 1": 1, "concurrency: 32": 32} {
			cfg, err := LoadConfig(writeConfigFile(t, "db: {"+db+"}\nruntime: {"+runtime+"}\n"))
			require.NoError(t, err)
			assert.Equal(t, want, cfg.Runtime.Concurrency, "%s, %s", db, runtime)
		}
	}
}

func TestLoadConfigParsesMetricsAddrAndHealthInterval(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig(writeConfigFile(t, `
db:
  sqlite: /tmp/x.db
runtime:
  metrics_addr: ":9090"
  health_sample_interval: 30s
`))
	require.NoError(t, err)
	assert.Equal(t, ":9090", cfg.Runtime.MetricsAddr)
	assert.Equal(t, 30*time.Second, cfg.Runtime.HealthSampleInterval.Std())
}

func TestLoadConfigDefaultsLeaveMetricsDisabled(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig(filepath.Join(t.TempDir(), "absent.yaml"))
	require.NoError(t, err)
	assert.Empty(t, cfg.Runtime.MetricsAddr, "metrics server is off by default")
	assert.Zero(t, cfg.Runtime.HealthSampleInterval.Std(), "heartbeat is off by default")
}

// TestDefaultTimeoutReachesEveryRunner proves runtime.default_timeout is the
// DefaultTimeout of each runner serve builds, and that unset it is none, so a
// command that sets no timeout still runs as long as it needs.
func TestDefaultTimeoutReachesEveryRunner(t *testing.T) {
	t.Parallel()
	for body, want := range map[string]time.Duration{
		"runtime:\n  runner_per_queue: true\n": 0,
		"runtime:\n  runner_per_queue: true\n  default_timeout: 15m\nschedules:\n" +
			"  - {slug: s, every: 1h, worker: exec, exec: {command: x, timeout_seconds: 900}}\n": 15 * time.Minute,
	} {
		cfg, err := LoadConfig(writeConfigFile(t, body))
		require.NoError(t, err)
		db := flywheeltest.NewDB(t)
		runners := serveRunnerConfigs(cfg, db, mustSQLiteDriver(t, db), slog.New(slog.DiscardHandler), nil, buildRegistry(cfg, nil))
		require.Len(t, runners, 2)
		for _, r := range runners {
			assert.Equal(t, want, r.DefaultTimeout)
		}
	}
}

// TestParseHumanDurationRefusesOverflow proves a number of days or weeks a
// duration cannot hold is refused, up to the exact limit, instead of wrapping
// to an unrelated value.
func TestParseHumanDurationRefusesOverflow(t *testing.T) {
	t.Parallel()
	for s, want := range map[string]time.Duration{
		"106751d":  106751 * 24 * time.Hour,
		"-106751d": -106751 * 24 * time.Hour,
		"15250w":   15250 * 7 * 24 * time.Hour,
	} {
		got, err := parseHumanDuration(s)
		require.NoError(t, err, s)
		assert.Equal(t, want, got, s)
	}
	for _, s := range []string{"106752d", "-106752d", "15251w", "213504d", "9223372036854775807w", "99999999999999999999d"} {
		_, err := parseHumanDuration(s)
		require.ErrorContains(t, err, "out of range", s)
	}
}

// FuzzParseHumanDuration exercises the custom day/week duration parser on
// arbitrary input. It must never panic; the d/w branch must accept any integer
// prefix whose duration fits and compute days*unit; and every other input must
// behave exactly like time.ParseDuration (same value, same error decision).
func FuzzParseHumanDuration(f *testing.F) {
	f.Add("30s")
	f.Add("24h")
	f.Add("14d")
	f.Add("2w")
	f.Add("")
	f.Add("not-a-duration")
	f.Add("-5m")
	f.Add("1.5h30m")
	f.Add("200000d")

	f.Fuzz(func(t *testing.T, s string) {
		got, err := parseHumanDuration(s)

		// The custom branch fires only for a d/w suffix on an integer prefix.
		if n := len(s); n >= 2 {
			if unit := s[n-1]; unit == 'd' || unit == 'w' {
				if days, aerr := strconv.Atoi(s[:n-1]); aerr == nil {
					per := 24 * time.Hour
					if unit == 'w' {
						per = 7 * 24 * time.Hour
					}
					if product := time.Duration(days) * per; product/per != time.Duration(days) {
						require.Error(t, err, "a duration that overflows must be rejected")
						return
					}
					require.NoError(t, err, "an integer %c-suffixed duration must parse", unit)
					require.Equal(t, time.Duration(days)*per, got, "d/w duration must be days*unit")
					return
				}
			}
		}

		// Every other input must match time.ParseDuration exactly.
		want, werr := time.ParseDuration(s)
		if werr != nil {
			require.Error(t, err, "input time.ParseDuration rejects must also be rejected")
			return
		}
		require.NoError(t, err)
		require.Equal(t, want, got, "non-d/w durations must match time.ParseDuration")
	})
}
