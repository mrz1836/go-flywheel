//go:build integration

package main

import (
	"encoding/json"
	"log/slog"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeTwoQueuePostgresConfig writes a flywheel.yaml over dsn that serves the
// default and periodic queues with one slot per runner, appending extra lines
// to its runtime block.
func writeTwoQueuePostgresConfig(t *testing.T, dsn, extra string) string {
	t.Helper()
	quoted, err := json.Marshal(dsn)
	require.NoError(t, err)
	return writeConfigFile(t, "db:\n  postgres: "+string(quoted)+"\nlog:\n  level: error\nruntime:\n"+
		"  queues: [default, periodic]\n  concurrency: 1\n  poll_interval: 30ms\n"+extra)
}

// runsWhileTheOtherQueueIsBusy holds each queue's only slot in turn with a job
// that waits for a file, and proves a job on the other queue still finishes.
func runsWhileTheOtherQueueIsBusy(t *testing.T, db *database) {
	t.Helper()
	for busy, other := range map[string]string{"default": "periodic", "periodic": "default"} {
		held, open := gatedJob(t, db, busy)
		free, err := flywheel.Enqueue(t.Context(), flywheel.NewClient(db.ex), "exec", []byte(`{"command": "true"}`), flywheel.InsertOpts{Queue: other})
		require.NoError(t, err)
		awaitJob(t, db, free, flywheel.StateSucceeded)
		job, err := flywheel.GetJob(t.Context(), db.ex, held)
		require.NoError(t, err)
		assert.Equal(t, string(flywheel.StateRunning), job.State, busy+" was busy while "+other+" ran a job")
		open()
		awaitJob(t, db, held, flywheel.StateSucceeded)
	}
}

// TestServeRunsOneRunnerPerQueuePostgres proves serve on PostgreSQL gives each
// queue a runner with runtime.concurrency slots of its own, so a queue whose
// slots are all taken holds back no other queue.
func TestServeRunsOneRunnerPerQueuePostgres(t *testing.T) {
	t.Parallel()
	path := writeTwoQueuePostgresConfig(t, newCLIPostgresDSN(t), "")
	db := startServe(t, path, roleAll)
	runners := layoutConfigs(t, path, db)
	require.Len(t, runners, 2)
	for i, queue := range []string{"default", "periodic"} {
		assert.Equal(t, queue, runners[i].Name)
		assert.Equal(t, []string{queue}, runners[i].Queues)
		assert.Equal(t, 1, runners[i].Concurrency)
		assert.True(t, runners[i].ClaimAnyClass)
	}
	runsWhileTheOtherQueueIsBusy(t, db)
}

// TestServeDefaultConcurrencyPostgres proves serve with no runtime setting gives each
// queue four slots, and runs four jobs of one of them at once.
func TestServeDefaultConcurrencyPostgres(t *testing.T) {
	t.Parallel()
	quoted, err := json.Marshal(newCLIPostgresDSN(t))
	require.NoError(t, err)
	path := writeConfigFile(t, "db: {postgres: "+string(quoted)+"}\n")
	db := startServe(t, path, roleAll)
	runners := layoutConfigs(t, path, db)
	require.Len(t, runners, 2)
	for _, runner := range runners {
		assert.Equal(t, 4, runner.Concurrency)
	}
	for range 4 {
		gatedJob(t, db, "default")
	}
	assert.Equal(t, 4, jobsInState(t, db, "default", flywheel.StateRunning))
}

// TestServeRoleRunnerSplitsTooPostgres proves role runner runs the same
// runners, and role scheduler none.
func TestServeRoleRunnerSplitsTooPostgres(t *testing.T) {
	t.Parallel()
	path := writeTwoQueuePostgresConfig(t, newCLIPostgresDSN(t), "")
	db := startServe(t, path, roleRunner)
	runsWhileTheOtherQueueIsBusy(t, db)

	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	cfg.Runtime.Role = roleScheduler
	assert.Empty(t, serveRunnerConfigs(cfg, db.ex, db.driver, slog.New(slog.DiscardHandler), nil, buildRegistry(cfg, nil)))
}

// TestServeRunnerPerQueueKeyWinsPostgres proves runtime.runner_per_queue: false
// keeps one runner over every queue on PostgreSQL.
func TestServeRunnerPerQueueKeyWinsPostgres(t *testing.T) {
	t.Parallel()
	path := writeTwoQueuePostgresConfig(t, newCLIPostgresDSN(t), "  runner_per_queue: false\n")
	cfg, err := LoadConfig(path)
	require.NoError(t, err)
	db, err := openDB(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(db.close)
	runners := layoutConfigs(t, path, db)
	require.Len(t, runners, 1)
	assert.Equal(t, []string{"default", "periodic"}, runners[0].Queues)
	assert.Empty(t, runners[0].Name)
}
