//go:build integration

package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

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
	ctx := context.Background()
	client := flywheel.NewClient(db.ex)
	enqueue := func(queue, script string) string {
		args, err := json.Marshal(map[string]any{"command": "sh", "args": []string{"-c", script}})
		require.NoError(t, err)
		id, err := flywheel.Enqueue(ctx, client, "exec", args, flywheel.InsertOpts{Queue: queue})
		require.NoError(t, err)
		return id
	}
	reaches := func(id string, state flywheel.JobState, why string) {
		require.Eventually(t, func() bool {
			job, err := flywheel.GetJob(ctx, db.ex, id)
			return err == nil && job.State == string(state)
		}, 10*time.Second, 20*time.Millisecond, why)
	}
	for busy, other := range map[string]string{"default": "periodic", "periodic": "default"} {
		gate := filepath.Join(t.TempDir(), "open")
		open := func() { assert.NoError(t, os.WriteFile(gate, nil, 0o600)) }
		t.Cleanup(open) // a failed assertion must not leave the job, and serve's drain, waiting
		held := enqueue(busy, "while [ ! -f '"+gate+"' ]; do sleep 0.05; done")
		reaches(held, flywheel.StateRunning, busy+" is busy")
		reaches(enqueue(other, "true"), flywheel.StateSucceeded, other+" runs while "+busy+" is busy")
		job, err := flywheel.GetJob(ctx, db.ex, held)
		require.NoError(t, err)
		assert.Equal(t, string(flywheel.StateRunning), job.State, "and "+busy+" was busy throughout")
		open()
		reaches(held, flywheel.StateSucceeded, busy+" finishes")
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
	assert.Empty(t, serveRunnerConfigs(cfg, db.ex, db.driver, slog.New(slog.DiscardHandler), nil, nil))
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
