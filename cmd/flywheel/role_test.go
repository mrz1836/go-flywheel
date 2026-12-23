package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// everySecondSchedule declares one exec schedule that fires every second.
const everySecondSchedule = "schedules:\n" +
	"  - slug: tick\n" +
	"    every: 1s\n" +
	"    worker: exec\n" +
	"    exec:\n" +
	"      command: \"true\"\n"

// TestConfigReadsTheRole proves runtime.role: unset is all, and anything but
// all, runner or scheduler is refused, naming the setting.
func TestConfigReadsTheRole(t *testing.T) {
	t.Parallel()
	cfg, err := LoadConfig(writeCLIConfig(t, t.TempDir(), ""))
	require.NoError(t, err)
	assert.Equal(t, roleAll, cfg.Runtime.Role, "unset runs a runner and the scheduler")

	for _, role := range []string{roleAll, roleRunner, roleScheduler} {
		dir := t.TempDir()
		cfg, err := LoadConfig(writeCLIConfig(t, dir, ""))
		require.NoError(t, err)
		cfg.Runtime.Role = role
		require.NoError(t, validateConfig(cfg), role)
	}
	cfg.Runtime.Role = "both"
	err = validateConfig(cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "runtime.role")
	assert.Contains(t, err.Error(), `"both"`)
}

// TestServeRefusesAnUnknownRoleFlag proves --role is held to the same values,
// before serve touches the database.
func TestServeRefusesAnUnknownRoleFlag(t *testing.T) {
	t.Parallel()
	cfg := writeCLIConfig(t, t.TempDir(), "")
	_, err := runRoot(context.Background(), "--config", cfg, "serve", "--role", "both")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "--role")
}

// startServe runs serve over cfgPath with role until the test ends, and
// returns the database it serves, migrated before serve starts, so the test
// can write to it at once.
func startServe(t *testing.T, cfgPath, role string) *database {
	t.Helper()
	loaded, err := LoadConfig(cfgPath)
	require.NoError(t, err)
	loaded.Runtime.Role = role
	db, err := openDB(loaded)
	require.NoError(t, err)
	t.Cleanup(db.close)
	require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runServe(ctx, loaded, db.ex, db.driver) }()
	t.Cleanup(func() {
		cancel()
		assert.NoError(t, <-done)
	})
	return db
}

// TestServeRoleSchedulerRunsNoRunner proves role scheduler: serve takes the
// lease and fires its schedule, and a job waiting on its queue stays there, as
// no runner claims it.
func TestServeRoleSchedulerRunsNoRunner(t *testing.T) {
	t.Parallel()
	cfg := writeCLIConfig(t, t.TempDir(), everySecondSchedule)
	db := startServe(t, cfg, roleScheduler)
	ctx := context.Background()
	waiting, err := flywheel.Enqueue(ctx, flywheel.NewClient(db.ex), "exec", []byte(`{"command":"true"}`),
		flywheel.InsertOpts{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		_, err := flywheel.SchedulerLeader(ctx, db.ex)
		return err == nil
	}, 10*time.Second, 20*time.Millisecond, "the scheduler takes the lease")
	require.Eventually(t, func() bool {
		var fired int
		return db.ex.QueryRow(ctx, `SELECT count(*) FROM jobs WHERE kind = $1 AND queue = $2`, "exec", "periodic").
			Scan(&fired) == nil && fired >= 2
	}, 10*time.Second, 20*time.Millisecond, "the schedule fires")
	job, err := flywheel.GetJob(ctx, db.ex, waiting)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), job.State, "no runner claims the waiting job")
}

// TestServeRoleRunnerRunsNoScheduler proves role runner: serve runs the job
// waiting on its queue, takes no lease, applies none of the config's
// schedules, and disables no schedule the config does not name, since the
// schedules belong to the process that runs the scheduler.
func TestServeRoleRunnerRunsNoScheduler(t *testing.T) {
	t.Parallel()
	cfg := writeCLIConfig(t, t.TempDir(), everySecondSchedule)
	ctx := context.Background()
	withDB(t, cfg, func(db *database) {
		require.NoError(t, flywheel.Migrate(t.Context(), db.ex))
		require.NoError(t, flywheel.UpsertPeriodic(ctx, db.ex, flywheel.PeriodicSpec{
			Slug: "elsewhere", Kind: "exec", Every: time.Hour, Active: true, ArgsTemplate: []byte(`{"command":"true"}`),
		}))
	})
	db := startServe(t, cfg, roleRunner)
	ran, err := flywheel.Enqueue(ctx, flywheel.NewClient(db.ex), "exec", []byte(`{"command":"true"}`),
		flywheel.InsertOpts{})
	require.NoError(t, err)

	require.Eventually(t, func() bool {
		job, err := flywheel.GetJob(ctx, db.ex, ran)
		return err == nil && job.State == string(flywheel.StateSucceeded)
	}, 10*time.Second, 20*time.Millisecond, "the runner runs the waiting job")
	_, err = flywheel.SchedulerLeader(ctx, db.ex)
	require.ErrorIs(t, err, flywheel.ErrNoLeader, "no scheduler takes the lease")
	views, err := flywheel.ListPeriodics(ctx, db.ex)
	require.NoError(t, err)
	require.Len(t, views, 1, "the config's schedule is not applied")
	assert.Equal(t, "elsewhere", views[0].Slug)
	assert.True(t, views[0].Active, "and a schedule the config does not name is left active")
}

// TestStatusShowsTheSchedulerLeader proves status reports the scheduler's
// lease: none before a scheduler has run, then who holds it, in text and in
// JSON.
func TestStatusShowsTheSchedulerLeader(t *testing.T) {
	t.Parallel()
	db := newCLITestDB(t)
	cfg := &Config{DB: DBConfig{SQLite: "/x/y.db"}, Runtime: defaultConfig().Runtime}
	ctx := context.Background()

	var buf bytes.Buffer
	require.NoError(t, renderStatusOnce(ctx, &buf, db.ex, cfg, false))
	assert.Contains(t, buf.String(), "  leader:       none (no scheduler has run)\n")

	sched, err := flywheel.NewSchedulerWithConfig(flywheel.SchedulerConfig{
		DB: db.ex, Client: flywheel.NewClient(db.ex), Driver: flywheel.NewSQLiteDriver(db.ex),
		TickInterval: time.Hour, SweepInterval: time.Hour,
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- sched.Run(runCtx) }()
	var view flywheel.LeaderView
	require.Eventually(t, func() bool {
		view, err = flywheel.SchedulerLeader(ctx, db.ex)
		return err == nil
	}, 10*time.Second, 10*time.Millisecond)

	buf.Reset()
	require.NoError(t, renderStatusOnce(ctx, &buf, db.ex, cfg, false))
	assert.Contains(t, buf.String(), "  leader:       "+view.ExecutorID+", fence 1, expires in ")
	buf.Reset()
	require.NoError(t, renderStatusOnce(ctx, &buf, db.ex, cfg, true))
	var report struct {
		Leader *flywheel.LeaderView `json:"scheduler_leader"`
	}
	require.NoError(t, json.Unmarshal(buf.Bytes(), &report))
	require.NotNil(t, report.Leader)
	assert.Equal(t, view.Holder, report.Leader.Holder)

	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	buf.Reset()
	require.NoError(t, renderStatusOnce(ctx, &buf, db.ex, cfg, false))
	assert.Contains(t, buf.String(), "  leader:       none (the last, "+view.ExecutorID+", fence 1, ended ",
		"a resigned lease is free")
}

// TestNodeStateMarksTheLeader proves the nodes table's STATE names the node
// that leads beside its state.
func TestNodeStateMarksTheLeader(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "live,leader", nodeState(flywheel.NodeInfo{Leader: true}))
	assert.Equal(t, "draining,leader", nodeState(flywheel.NodeInfo{Draining: true, Leader: true}))
	assert.Equal(t, "live", nodeState(flywheel.NodeInfo{}))
}
