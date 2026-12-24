package flywheel_test

import (
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// batchesParentWorker spawns two children and a barrier over them.
type batchesParentWorker struct{}

// Kind names the spawning kind.
func (batchesParentWorker) Kind() string { return "guide.batch" }

// Work returns the guide's barrier over two held children.
func (batchesParentWorker) Work(context.Context, *flywheel.Job[struct{}]) (flywheel.Result, error) {
	return batchesBarrier([]flywheel.FollowUp{
		{Kind: "guide.child", Queue: "children", Parent: true},
		{Kind: "guide.child", Queue: "children", Parent: true},
	})
}

// TestGuideBatchesBarrier runs the guide's barrier, rollup and cancel: ending
// the last pending children enqueues the continuation once, and the cancel
// leaves it alone.
func TestGuideBatchesBarrier(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewWALFileDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, batchesParentWorker{})
	driver, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"},
	})
	require.NoError(t, err)

	parentID, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "guide.batch", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- runner.Run(ctx) }()
	_, err = flywheel.WaitForJob(ctx, db, parentID)
	require.NoError(t, err)
	runner.Stop()
	require.NoError(t, <-done)

	p, err := batchesProgress(ctx, db, parentID)
	require.NoError(t, err)
	assert.Equal(t, 2, p.Pending)

	res, err := batchesCancel(ctx, db, parentID)
	require.NoError(t, err)
	assert.Equal(t, int64(2), res.Changed)
	p, err = batchesProgress(ctx, db, parentID)
	require.NoError(t, err)
	assert.Equal(t, 1, p.Pending, "the continuation the cancel enqueued is pending")
	page, err := flywheel.QueryJobs(ctx, db, flywheel.JobQuery{Kinds: []string{"finalize_batch"}})
	require.NoError(t, err)
	assert.Len(t, page.Items, 1)
}

// TestGuideBatchesBanding runs the guide's banding: child i of every parent
// carries priority base+i.
func TestGuideBatchesBanding(t *testing.T) {
	t.Parallel()
	parentA, parentB := make([]flywheel.BatchItem, 3), make([]flywheel.BatchItem, 2)
	batchesBand(parentA, parentB)
	for i := range parentA {
		assert.Equal(t, 100+i, parentA[i].Opts.Priority)
	}
	for i := range parentB {
		assert.Equal(t, 100+i, parentB[i].Opts.Priority)
	}
}

// batchesProgress reads one parent's rollup.
func batchesProgress(ctx context.Context, db flywheel.Executor, parentID string) (flywheel.BatchProgress, error) {
	// snippet:progress
	p, err := flywheel.Progress(ctx, db, parentID)
	// p.CountsByState["succeeded"], p.Total, p.Terminal, p.Pending
	// p.Pending == 0 means the batch is complete.
	// end snippet
	return p, err
}

// batchesCancel cancels a parent's waiting children.
func batchesCancel(ctx context.Context, db flywheel.Executor, parentID string) (flywheel.ScopeResult, error) {
	// snippet:cancel-by-parent
	res, err := flywheel.CancelByParent(ctx, db, parentID, flywheel.ScopeOpts{})
	// res.Changed cancelled; res.SkippedRunning left in flight; res.SkippedTerminal left as they were.
	// end snippet
	return res, err
}

// batchesBarrier is what a worker returns to run a continuation after children.
func batchesBarrier(children []flywheel.FollowUp) (flywheel.Result, error) {
	// snippet:barrier
	return flywheel.Result{
		FollowUps: children,                                  // each with Parent: true
		Barrier:   &flywheel.Barrier{Kind: "finalize_batch"}, // runs once, when they are all terminal
	}, nil
	// end snippet
}

// batchesBand gives the n-th child of each parent the same priority.
func batchesBand(parentA, parentB []flywheel.BatchItem) {
	// snippet:banding
	const priorityBase = 100 // the runtime's default priority; zero would mean "unset"
	for _, children := range [][]flywheel.BatchItem{parentA, parentB} {
		for i := range children {
			children[i].Opts.Priority = priorityBase + i
		}
	}
	// end snippet
}
