package docstest

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The wake-up snippet needs PostgreSQL, so it compiles here and runs nowhere:
// internal/apitest/wakeups_listen_pg_test.go runs what it wires.
var _ = nodesWakeups

// TestNodesGuideSnippets runs the page's snippets: a node registers with its
// version, a pause is recorded under the actor, and a runner is added to a
// running node and removed again.
func TestNodesGuideSnippets(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	base := flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: flywheel.NewRegistry(), Queues: []string{"default"},
	}

	node, err := nodesRegister([]flywheel.RunnerConfig{base}, flywheel.SchedulerConfig{
		DB: db, Client: flywheel.NewClient(db), Driver: driver,
	}, "1.2.3", "abc1234")
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	stopped := make(chan error, 1)
	go func() { stopped <- node.Run(ctx) }()
	require.Eventually(t, func() bool {
		nodes, listErr := flywheel.ListNodes(t.Context(), db, flywheel.ListNodesParams{})
		return listErr == nil && len(nodes) == 1 && nodes[0].Version == "1.2.3"
	}, 30*time.Second, 5*time.Millisecond, "the node registers itself")
	cancel()
	require.NoError(t, <-stopped)

	require.NoError(t, nodesPauseQueue(t.Context(), db, "alice"))
	queues, err := flywheel.ListQueues(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, queues, 1)
	assert.True(t, queues[0].IsPaused)
	assert.Equal(t, "provider outage", queues[0].PausedBy.Reason)

	ctx, cancel = context.WithCancel(t.Context())
	defer cancel()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	// The page's runner has four slots, which a SQLite driver refuses. No job runs
	// here, so the check is stepped around with a wrapper that doesn't unwrap.
	require.NoError(t, nodesAddRunner(ctx, cancel, db, struct{ flywheel.Driver }{driver}, flywheel.NewRegistry(), base, logger))
}

func nodesRegister(
	runners []flywheel.RunnerConfig, schedulerCfg flywheel.SchedulerConfig, buildVersion, buildCommit string,
) (*flywheel.Node, error) {
	// snippet:register-node
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners:          runners,
		Scheduler:        &schedulerCfg, // its NodeRetention prunes old node rows: 7 days by default
		Version:          buildVersion,
		Commit:           buildCommit,
		RegistryInterval: 15 * time.Second,
	})
	// end snippet
	return node, err
}

func nodesPauseQueue(ctx context.Context, db flywheel.Executor, userID string) error {
	// snippet:pause-queue
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: userID, Reason: "provider outage"})
	if err := flywheel.PauseQueue(ctx, db, "mail"); err != nil {
		return err
	}
	queues, err := flywheel.ListQueues(ctx, db) // every queue: its depth, IsPaused, PausedAt, PausedBy
	// end snippet
	_ = queues
	return err
}

func nodesAddRunner(
	ctx context.Context, stop func(), db flywheel.Executor, driver flywheel.Driver, reg *flywheel.Registry,
	baseRunner flywheel.RunnerConfig, logger *slog.Logger,
) error {
	// snippet:add-runner
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners:          []flywheel.RunnerConfig{baseRunner}, // stays for the node's life
		DrainTimeout:     25 * time.Second,                    // bounds Run's stop and, since it is set, RemoveRunner
		RegistryInterval: 15 * time.Second,
	})
	if err != nil {
		return err
	}
	stopped := make(chan error, 1)
	go func() { stopped <- node.Run(ctx) }() // returns once ctx ends and the runners have drained

	// The resource is switched on: start a runner for its queue.
	h, err := node.AddRunner(flywheel.RunnerConfig{
		Name: "provider-x", DB: db, Driver: driver, Registry: reg,
		Queues: []string{"provider-x"}, Concurrency: 4,
	})
	if err != nil {
		// ErrNodeDraining: the node is draining or has stopped, and takes no new runner.
		// ErrDuplicateRunner: a runner named "provider-x" is still on the node.
		// Anything else: the config itself is invalid.
		return err
	}

	// Later, the resource is switched off: stop claiming, finish what is in flight, leave.
	if err := node.RemoveRunner(ctx, h); err != nil {
		if timeout, ok := errors.AsType[*flywheel.DrainTimeoutError](err); ok {
			// timeout.InFlight jobs are still running; the runner leaves by itself once they finish.
			logger.Warn("provider-x is still draining", "in_flight", timeout.InFlight)
		}
	}
	// end snippet
	stop()
	return <-stopped
}

func nodesWakeups(db flywheel.Executor, pool *pgxpool.Pool, runners []flywheel.RunnerConfig) error {
	// snippet:wakeups-hub
	hub, err := flywheel.NewWakeupsWithOptions(flywheel.WakeupsOpts{Notify: true, Listen: true, DB: pgxexec.Wrap(pool)})
	if err != nil {
		return err
	}
	defer func() { _ = hub.Close() }()
	client := flywheel.NewClientWithOptions(db, flywheel.ClientOpts{Wakeups: hub})
	node, err := flywheel.NewNode(flywheel.NodeConfig{Runners: runners, Wakeups: hub}) // runs hub.Listen while it runs
	// end snippet
	_, _ = client, node
	return err
}
