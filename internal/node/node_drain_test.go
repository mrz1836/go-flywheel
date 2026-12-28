package node

import (
	"context"
	"log/slog"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/testutil/logtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type nodeDrainArgs struct{}

func (nodeDrainArgs) Kind() string { return "test.nodedrain" }

// nodeDrainWorker blocks until released *or* until its context ends, recording which
// happened.
//
// It is what distinguishes a drain from an abort, and it is why blockingWorker
// could not be reused: blockingWorker ignores its context entirely, so it cannot
// tell whether the host's cancel reached it. Under a run context derived from the
// host's, a cancel propagates into the worker and this reports cancelled.
type nodeDrainWorker struct {
	started   chan struct{}
	release   chan struct{}
	cancelled atomic.Bool
	completed atomic.Bool
}

func (*nodeDrainWorker) Kind() string { return "test.nodedrain" }

func (w *nodeDrainWorker) Work(ctx context.Context, _ *core.Job[nodeDrainArgs]) (core.Result, error) {
	close(w.started)
	select {
	case <-w.release:
		w.completed.Store(true)
		return core.Result{}, nil
	case <-ctx.Done():
		w.cancelled.Store(true)
		return core.Result{}, ctx.Err()
	}
}

// TestNodeAwaitDrainDrainsEachRunnerBeforeReturning proves a host cancel is a
// drain request rather than an abort.
//
// It is the test the runners' detached context exists for. Were it a child of the
// caller's, a cancel would reach every worker's context: the job below would observe
// the cancellation and be handed back half done, though it had time to finish.
// Instead the runner is told to stop claiming, the in-flight job runs
// to its own completion, and only then does the node tear down.
func TestNodeAwaitDrainDrainsEachRunnerBeforeReturning(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &nodeDrainWorker{started: make(chan struct{}), release: make(chan struct{})}
	core.Register(reg, w)

	// The job has longer to finish than this test runs for.
	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)}, DrainTimeout: longStop,
	})
	require.NoError(t, err)

	id, err := core.Insert(context.Background(), core.NewClient(db), nodeDrainArgs{}, core.InsertOpts{})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	<-w.started
	cancel()

	select {
	case err := <-runErr:
		t.Fatalf("Run returned while a job was still in flight: %v", err)
	case <-time.After(200 * time.Millisecond):
	}
	assert.False(t, w.cancelled.Load(), "the host cancel must not reach the worker's context")

	close(w.release)
	select {
	case err := <-runErr:
		require.NoError(t, err, "a drained node returns nil")
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return after the job finished")
	}

	assert.True(t, w.completed.Load(), "the worker ran to its own completion")
	assert.Equal(t, core.StateSucceeded, ft.StateOf(t, db, id),
		"the drained job recorded its success rather than being retried")
}

// TestNodeDrainTimeoutWarningNamesTheInFlightCount proves the timeout warning
// carries the number. It is the difference between a warning and a diagnostic — a
// host whose workers ignore their contexts needs to know how many jobs it
// abandoned. There is one warning, at the end: that the jobs' time to finish ran out is
// no problem yet, and is logged as such.
func TestNodeDrainTimeoutWarningNamesTheInFlightCount(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &blockingWorker{started: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
	core.Register(reg, w)

	rec := &logtest.RecordingHandler{}
	node, err := NewNode(NodeConfig{
		Runners:      []core.RunnerConfig{sqliteRunner(t, db, reg)},
		DrainTimeout: 100 * time.Millisecond,
		Logger:       slog.New(rec),
	})
	require.NoError(t, err)

	_, err = core.Insert(context.Background(), core.NewClient(db), blockingArgs{}, core.InsertOpts{})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	<-w.started
	cancel()

	select {
	case err := <-runErr:
		require.NoError(t, err, "Run returns on the drain timeout, not on the stuck worker")
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not return within the drain timeout")
	}

	// The line of the interruption holds nothing up, so it may come after Run has returned.
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(rec.Records(), func(e map[string]any) bool { return e["msg"] == interruptingLine })
	}, nodeHung, time.Millisecond)
	var warnings, interruptions int
	for _, entry := range rec.Records() {
		if entry["msg"] == interruptingLine {
			interruptions++
			assert.Equal(t, slog.LevelInfo.String(), entry["level"])
			assert.EqualValues(t, 1, entry["in_flight"])
		}
		if entry["level"] != slog.LevelWarn.String() {
			continue
		}
		warnings++
		assert.EqualValues(t, 1, entry["in_flight"], "the warning names how many jobs were abandoned")
		assert.EqualValues(t, 0, entry["runner"], "and which runner they were on")
		assert.Equal(t, "100ms", entry["drain_timeout"])
	}
	assert.Equal(t, 1, warnings, "a drain that timed out logs a warning")
	assert.Equal(t, 1, interruptions, "and that it interrupted the job before")

	// Release the stuck worker so its goroutine unwinds before the DB goes away.
	close(w.release)
	<-w.done
}
