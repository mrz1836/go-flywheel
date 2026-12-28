//go:build integration

package node

import (
	"context"
	"errors"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNodePGMultipleRunnersExactlyOnce runs the suite on PostgreSQL, where SKIP
// LOCKED across both runners prevents any double-dispatch.
func TestNodePGMultipleRunnersExactlyOnce(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	multipleRunnersSuite(t, db, core.NewPostgresDriver(db))
}

// TestNodeRemovedRunnerDrainsBeforeItLeavesPostgres runs the suite on PostgreSQL.
func TestNodeRemovedRunnerDrainsBeforeItLeavesPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	removedRunnerSuite(t, db, core.NewPostgresDriver(db))
}

// TestNodeRequestedDrainIncludesAddedRunnersPostgres runs the suite on PostgreSQL.
func TestNodeRequestedDrainIncludesAddedRunnersPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	requestedDrainSuite(t, db, core.NewPostgresDriver(db))
}

// TestNodeAddedRunnerClaimsAndIsListedAtOncePostgres proves a runner added to
// a running Postgres node is on the node's row as soon as AddRunner returns,
// heartbeats an hour apart notwithstanding, and runs every job on its queue
// exactly once across its slots.
func TestNodeAddedRunnerClaimsAndIsListedAtOncePostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	driver := core.NewPostgresDriver(db)
	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{baseRunner(db, driver)}, RegistryInterval: time.Hour})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker()
	close(w.release)
	_, err = n.AddRunner(slotsRunner(db, driver, gateRegistry(w), "gate", 4))
	require.NoError(t, err)
	listed := listedNode(t, db)
	assert.Equal(t, []core.NodeRunner{
		{Name: "base", Queues: []string{"default"}, Concurrency: 2},
		{Name: "gate", Queues: []string{gateQueue}, Concurrency: 4},
	}, listed.Runners, "the row lists the added runner as soon as AddRunner returns")
	assert.Equal(t, []string{"node.gate", "test.success"}, listed.Kinds)

	const jobs = 40
	ids := make([]string, jobs)
	for i := range ids {
		ids[i] = insertGate(t, db)
	}
	for _, id := range ids {
		ft.WaitForJobState(t, db, id, core.StateSucceeded, 30*time.Second)
	}
	assert.EqualValues(t, jobs, w.completed.Load(), "the added runner ran every job exactly once")

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestNodeShutdownDrainsAddedRunnersPostgres proves cancelling a Postgres
// node's Run drains an added runner's job in flight to its end, refuses
// AddRunner from the drain on, and stamps the stop on a row that still lists
// the runner.
func TestNodeShutdownDrainsAddedRunnersPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	driver := core.NewPostgresDriver(db)
	n, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{baseRunner(db, driver)}, RegistryInterval: time.Hour,
		DrainTimeout: longStop, // the job has longer to finish than this test runs for
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	node := onlyNode(t, db)

	w := newGateWorker()
	_, err = n.AddRunner(slotsRunner(db, driver, gateRegistry(w), "gate", 2))
	require.NoError(t, err)
	held := insertGate(t, db)
	awaitEntered(t, w, 1)

	cancel()
	require.Eventually(t, func() bool {
		_, err := n.AddRunner(slotsRunner(db, driver, gateRegistry(newGateWorker()), "during", 1))
		return errors.Is(err, ErrNodeDraining)
	}, 5*time.Second, 5*time.Millisecond, "a node whose drain has begun takes no new runner")
	select {
	case <-run.finished:
		t.Fatalf("Run returned while the added runner's job was in flight: %v", run.err)
	case <-time.After(200 * time.Millisecond):
	}

	close(w.release)
	require.NoError(t, awaitRun(t, run))
	assert.Equal(t, core.StateSucceeded, ft.StateOf(t, db, held))
	assert.Zero(t, w.cancelled.Load())
	nodes, err := core.ListNodes(context.Background(), db, core.ListNodesParams{StoppedSince: node.StartedAt})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	require.NotNil(t, nodes[0].StoppedAt)
	// An AddRunner that landed before Run saw the cancel was accepted, and its
	// runner drained with the rest, so the row may list "during" after these.
	names := runnerNames(nodes[0])
	require.GreaterOrEqual(t, len(names), 2)
	assert.Equal(t, []string{"base", "gate"}, names[:2], "the stop is stamped on a row listing the runner")
}
