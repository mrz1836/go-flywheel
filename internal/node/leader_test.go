package node

import (
	"context"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// schedulerOnly returns the config of a Scheduler over db that ticks every few
// milliseconds.
func schedulerOnly(t testing.TB, db core.Executor) *core.SchedulerConfig {
	return &core.SchedulerConfig{
		DB: db, Client: core.NewClient(db), Driver: mustSQLiteDriver(t, db),
		TickInterval: 5 * time.Millisecond, SweepInterval: 50 * time.Millisecond,
	}
}

// TestNewNodeRequiresARunnerOrAScheduler proves a Node needs something to run:
// a runner, or a Scheduler.
func TestNewNodeRequiresARunnerOrAScheduler(t *testing.T) {
	t.Parallel()
	_, err := NewNode(NodeConfig{})
	require.ErrorIs(t, err, errNodeNeedsRunner)
	assert.EqualError(t, err, "jobs: node config requires at least one runner or a scheduler")
}

// TestANodeRunsASchedulerAlone proves a Node with a Scheduler and no runner
// runs the Scheduler: it leads and fires a due periodic, and its registry row,
// written through the Scheduler's database, lists no runner.
func TestANodeRunsASchedulerAlone(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	testkit.InstallPeriodic(t, db, "scheduler-alone", "test.success", time.Now().Add(-time.Minute))
	n, err := NewNode(NodeConfig{
		Scheduler: schedulerOnly(t, db), RegistryInterval: registryTestInterval,
		Health: HealthConfig{Addr: "127.0.0.1:0"},
	})
	require.NoError(t, err)
	require.NotNil(t, n.cfg.Health.Readiness, "readiness pings the Scheduler's database")
	require.NoError(t, n.cfg.Health.Readiness(context.Background()))
	n.cfg.Health.Addr = "" // the readiness check is the subject, not the server
	cancel, run := startNode(t, n)

	require.Eventually(t, func() bool {
		var fired int
		return db.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE kind = $1`, "test.success").
			Scan(&fired) == nil && fired > 0
	}, 5*time.Second, 5*time.Millisecond, "the Scheduler fires the due periodic")
	info := onlyNode(t, db)
	assert.True(t, info.Scheduler)
	assert.Empty(t, info.Runners, "the node runs no runner")
	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestARegisteringNodeLeadsUnderItsID proves a registering Node's Scheduler
// campaigns under the node's id, so the lease names the node's row and
// ListNodes marks it the leader.
func TestARegisteringNodeLeadsUnderItsID(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners:          []core.RunnerConfig{sqliteRunner(t, db, core.NewRegistry())},
		Scheduler:        schedulerOnly(t, db),
		RegistryInterval: registryTestInterval,
	})
	require.NoError(t, err)
	_, _ = startNode(t, n)

	require.Eventually(t, func() bool {
		nodes, err := core.ListNodes(context.Background(), db, core.ListNodesParams{})
		return err == nil && len(nodes) == 1 && nodes[0].Leader
	}, 5*time.Second, 5*time.Millisecond, "the node is marked the leader")
	info := onlyNode(t, db)
	view, err := core.SchedulerLeader(context.Background(), db)
	require.NoError(t, err)
	assert.Equal(t, info.ID, view.Holder, "the lease's holder is the node's id")
	assert.Equal(t, info.ExecutorID, view.ExecutorID)
}

// TestOnlyTheLeadingNodePrunes proves the registry's prune of old node rows is
// leader-only: a Node whose Scheduler does not lead prunes nothing and keeps the
// prune due, and once it leads, it prunes.
func TestOnlyTheLeadingNodePrunes(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	beat := time.Now().UTC().Add(-8 * 24 * time.Hour)
	insertNodeRows(t, db, nodeRow{
		ID: "eight-days", ExecutorID: "gone:1", Host: "gone", StartedAt: beat.Add(-time.Hour), HeartbeatAt: beat,
	})
	n, err := NewNode(NodeConfig{
		Runners:          []core.RunnerConfig{sqliteRunner(t, db, core.NewRegistry())},
		Scheduler:        schedulerOnly(t, db),
		RegistryInterval: registryTestInterval,
	})
	require.NoError(t, err)
	left := func() int {
		var count int
		require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_nodes WHERE id = $1`,
			"eight-days").Scan(&count))
		return count
	}

	// Its Scheduler has not run, so it does not lead.
	n.registry.mu.Lock()
	n.registry.prune(context.Background())
	pruned := n.registry.lastPrune
	n.registry.mu.Unlock()
	assert.Equal(t, 1, left(), "a Node whose Scheduler does not lead prunes nothing")
	assert.True(t, pruned.IsZero(), "and keeps the prune due")

	_, _ = startNode(t, n)
	require.Eventually(t, func() bool { return left() == 0 }, 5*time.Second, 5*time.Millisecond,
		"once it leads, it prunes")
}
