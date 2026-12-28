package flywheeltest_test

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestExampleEnqueueAndWait shows a test with a real Node: open a database carrying
// the runtime schema, enqueue a job through the public flywheel API, run a node
// against it, and wait for the job to reach a terminal state. A test of one worker
// needs no Node: see New and Work.
func TestExampleEnqueueAndWait(t *testing.T) {
	t.Parallel()

	// The runner can write while the test polls: the database is a file in WAL mode.
	db := flywheeltest.NewDB(t)

	// Register a worker. SuccessWorker is the trivial always-succeeding worker the
	// package ships for exactly this kind of end-to-end check.
	reg := flywheel.NewRegistry()
	worker := &flywheeltest.SuccessWorker{}
	flywheel.Register(reg, worker)

	// One runner drains the queue.
	node, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB:            db,
			Registry:      reg,
			Queues:        []string{"default"},
			ClaimAnyClass: true,
			PollInterval:  5 * time.Millisecond,
		}},
	})
	require.NoError(t, err)

	// Enqueue one job through the public API.
	id, err := flywheel.Insert(
		context.Background(),
		flywheel.NewClient(db),
		flywheeltest.SuccessArgs{V: "hello"},
		flywheel.InsertOpts{},
	)
	require.NoError(t, err)

	// Run the node in the background, then wait for the job to succeed.
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, 5*time.Second)

	cancel()
	require.NoError(t, <-runErr)
	assert.EqualValues(t, 1, worker.Calls.Load(), "the enqueued job ran exactly once")
}
