package main

import (
	"bytes"
	"context"
	"log/slog"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRunnerLayoutByDatabase proves which runners serve runs: one per queue on
// PostgreSQL and one over every queue on SQLite unless runtime.runner_per_queue
// says otherwise, with a repeated queue counting once.
func TestRunnerLayoutByDatabase(t *testing.T) {
	t.Parallel()
	const (
		pg     = flywheel.DialectPostgres
		sqlite = flywheel.DialectSQLite
		unset  = "runtime:\n  queues: [a, b, a]\n"
		on     = unset + "  runner_per_queue: true\n"
		off    = unset + "  runner_per_queue: false\n"
	)
	split, shared := [][]string{{"a"}, {"b"}}, [][]string{{"a", "b", "a"}}
	for name, tt := range map[string]struct {
		yaml      string
		dialect   flywheel.Dialect
		want      [][]string
		describes string
	}{
		"unset on postgres": {unset, pg, split, "2, one per queue"},
		"unset on sqlite":   {unset, sqlite, shared, "1, over every queue"},
		"false on postgres": {off, pg, shared, "1, over every queue"},
		"true on sqlite":    {on, sqlite, split, "2, one per queue"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg, err := LoadConfig(writeConfigFile(t, tt.yaml))
			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Runtime.runnerQueues(tt.dialect))
			assert.Equal(t, tt.describes, cfg.Runtime.describeRunners(tt.dialect))
			cfg.Runtime.Role = roleScheduler
			assert.Equal(t, "none (role scheduler)", cfg.Runtime.describeRunners(tt.dialect))
		})
	}
}

// TestRunnerLayoutWithoutQueuesKeepsOneRunner proves a config with no queues
// still builds a runner, so serve refuses it instead of starting and running no
// jobs.
func TestRunnerLayoutWithoutQueuesKeepsOneRunner(t *testing.T) {
	t.Parallel()
	assert.Len(t, RuntimeConfig{}.runnerQueues(flywheel.DialectPostgres), 1)
}

// layoutConfigs returns the runners serve would run from the flywheel.yaml at
// path over db.
func layoutConfigs(t *testing.T, path string, db *database) []flywheel.RunnerConfig {
	t.Helper()
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	return serveRunnerConfigs(cfg, db.ex, db.driver, slog.New(slog.DiscardHandler), nil, nil)
}

// TestServeKeepsOneRunnerOnSQLite proves serve on SQLite, which has one writer,
// runs one unnamed runner over every queue.
func TestServeKeepsOneRunnerOnSQLite(t *testing.T) {
	t.Parallel()
	runners := layoutConfigs(t, writeCLIConfig(t, t.TempDir(), ""), newCLITestDB(t))
	require.Len(t, runners, 1)
	assert.Equal(t, []string{"default", "periodic"}, runners[0].Queues)
	assert.Equal(t, 1, runners[0].Concurrency)
	assert.Empty(t, runners[0].Name)
}

// TestServeRunnerPerQueueKeyWinsOnSQLite proves runtime.runner_per_queue: true
// splits the queues on SQLite too, and that serve accepts the layout.
func TestServeRunnerPerQueueKeyWinsOnSQLite(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	path := writeConfigFile(t, "runtime:\n  runner_per_queue: true\n")
	runners := layoutConfigs(t, path, db)
	require.Len(t, runners, 2)
	assert.Equal(t, "default", runners[0].Name)
	assert.Equal(t, []string{"periodic"}, runners[1].Queues)
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	require.NoError(t, validateServeConfig(cfg, db.ex, db.driver))
}

// TestDoctorReportsTheRunnerLayout proves doctor says how many runners serve
// would run and what each serves.
func TestDoctorReportsTheRunnerLayout(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	cfg := &Config{DB: DBConfig{SQLite: "/x/y.db"}, Runtime: defaultConfig().Runtime}
	var out bytes.Buffer
	require.NoError(t, runDoctor(context.Background(), &out, "cfg.yaml", cfg, db.ex, db.driver))
	assert.Contains(t, out.String(), "  runners:      1, over every queue\n")
}
