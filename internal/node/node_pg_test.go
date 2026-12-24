//go:build integration

package node

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNodePGMultipleRunnersExactlyOnce builds one Node hosting two Postgres
// runners (concurrency 4 each) and asserts every enqueued job runs exactly once
// — SKIP LOCKED across both runners prevents any double-dispatch, and the Node
// drains cleanly on cancel.
func TestNodePGMultipleRunnersExactlyOnce(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)

	worker := &ft.SuccessWorker{}
	reg := core.NewRegistry()
	core.Register(reg, worker)

	const totalJobs = 80
	for i := range totalJobs {
		_, err := core.Insert(context.Background(), core.NewClient(db),
			ft.SuccessArgs{V: fmt.Sprintf("v%d", i)}, core.InsertOpts{})
		require.NoError(t, err)
	}

	mkRunner := func() core.RunnerConfig {
		return core.RunnerConfig{
			DB: db, Driver: core.NewPostgresDriver(db), Registry: reg,
			Queues: []string{"default", "periodic"}, ClaimAnyClass: true,
			Concurrency: 4, PollInterval: 5 * time.Millisecond,
		}
	}
	node, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{mkRunner(), mkRunner()}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	succeeded := func() int {
		ov, e := core.Overview(context.Background(), db, core.OverviewParams{})
		require.NoError(t, e)
		return ov.CountsByState[string(core.StateSucceeded)]
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && succeeded() < totalJobs {
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	require.NoError(t, <-runErr)

	assert.EqualValues(t, totalJobs, worker.Calls.Load(), "every job ran exactly once across both Node runners")
	assert.EqualValues(t, totalJobs, succeeded())
}

// pgGateRunner is a Postgres runner config that claims gateQueue alone, under
// name, at concurrency slots.
func pgGateRunner(db core.Executor, reg *core.Registry, name string, concurrency int) core.RunnerConfig {
	return core.RunnerConfig{
		Name: name, DB: db, Driver: core.NewPostgresDriver(db), Registry: reg,
		Queues: []string{gateQueue}, ClaimAnyClass: true,
		Concurrency: concurrency, PollInterval: 5 * time.Millisecond,
	}
}

// claimWatch is a Driver that knows when its runner has stopped claiming. Stop
// keeps a runner from starting another claim, and lets one already on its way to
// the database finish: that one may still take a job enqueued after Stop.
type claimWatch struct {
	core.Driver

	mu      sync.Mutex
	started int // claims begun
	open    int // claims not yet answered
}

// Unwrap returns the driver inside, as a wrapped Driver must.
func (d *claimWatch) Unwrap() core.Driver { return d.Driver }

// Dequeue counts the claim while the driver inside makes it.
func (d *claimWatch) Dequeue(
	ctx context.Context, queues []string, class core.ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]core.RawJob, error) {
	d.mu.Lock()
	d.started++
	d.open++
	d.mu.Unlock()
	defer func() {
		d.mu.Lock()
		d.open--
		d.mu.Unlock()
	}()
	return d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
}

// awaitQuiet waits until the stopped runner's last claim has been answered and
// no other has begun for twenty of the runner's poll intervals.
func (d *claimWatch) awaitQuiet(t *testing.T) {
	t.Helper()
	const quiet = 100 * time.Millisecond
	last, since := -1, time.Now()
	require.Eventually(t, func() bool {
		d.mu.Lock()
		defer d.mu.Unlock()
		if d.started != last || d.open > 0 {
			last, since = d.started, time.Now()
			return false
		}
		return time.Since(since) >= quiet
	}, nodeHung, 5*time.Millisecond, "the stopped runner goes on claiming")
}

// pgBaseRunner is the configured runner the Postgres node tests start with.
func pgBaseRunner(db core.Executor) core.RunnerConfig {
	return core.RunnerConfig{
		Name: "base", DB: db, Driver: core.NewPostgresDriver(db), Registry: successRegistry(),
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 2, PollInterval: 5 * time.Millisecond,
	}
}

// TestNodeAddedRunnerClaimsAndIsListedAtOncePostgres proves a runner added to
// a running Postgres node is on the node's row as soon as AddRunner returns,
// heartbeats an hour apart notwithstanding, and runs every job on its queue
// exactly once across its slots.
func TestNodeAddedRunnerClaimsAndIsListedAtOncePostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{pgBaseRunner(db)}, RegistryInterval: time.Hour})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker()
	close(w.release)
	_, err = n.AddRunner(pgGateRunner(db, gateRegistry(w), "gate", 4))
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
		ft.WaitForJobState(t, db, id, string(core.StateSucceeded), 30*time.Second)
	}
	assert.EqualValues(t, jobs, w.completed.Load(), "the added runner ran every job exactly once")

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestNodeRemovedRunnerDrainsBeforeItLeavesPostgres proves RemoveRunner on a
// Postgres node stops the runner's claims with a slot still free, waits for
// both of its jobs in flight, never cancels them, and drops the runner from the
// row as soon as it returns.
func TestNodeRemovedRunnerDrainsBeforeItLeavesPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{pgBaseRunner(db)}, RegistryInterval: time.Hour})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker()
	gate := pgGateRunner(db, gateRegistry(w), "gate", 3)
	claims := &claimWatch{Driver: gate.Driver}
	gate.Driver = claims
	h, err := n.AddRunner(gate)
	require.NoError(t, err)
	held := []string{insertGate(t, db), insertGate(t, db)}
	awaitEntered(t, w, 2)

	short, cancelShort := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancelShort()
	var timeout *core.DrainTimeoutError
	require.ErrorAs(t, n.RemoveRunner(short, h), &timeout)
	assert.Equal(t, 2, timeout.InFlight, "both jobs are still in flight")
	assert.Equal(t, []string{"base", "gate"}, runnerNames(listedNode(t, db)), "the runner stays listed meanwhile")

	claims.awaitQuiet(t)
	late := insertGate(t, db)
	removed := make(chan error, 1)
	go func() { removed <- n.RemoveRunner(t.Context(), h) }()
	select {
	case err := <-removed:
		t.Fatalf("RemoveRunner returned while its jobs were in flight: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(w.release)
	select {
	case err := <-removed:
		require.NoError(t, err)
	case <-time.After(nodeHung):
		t.Fatal("RemoveRunner did not return after its jobs finished")
	}
	assert.Equal(t, []string{"base"}, runnerNames(listedNode(t, db)), "the row drops the runner as soon as it has left")
	for _, id := range held {
		assert.Equal(t, string(core.StateSucceeded), ft.JobState(t, db, id), "a job in flight ran to its end")
	}
	assert.Zero(t, w.cancelled.Load())
	assert.Equal(t, string(core.StateAvailable), ft.JobState(t, db, late),
		"the stopped runner left its free slot unused")

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestNodeRequestedDrainIncludesAddedRunnersPostgres proves a drain requested
// on a Postgres node's row stops an added runner's claims, holds Drained until
// its job finishes, and refuses AddRunner from then on.
func TestNodeRequestedDrainIncludesAddedRunnersPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{pgBaseRunner(db)}, RegistryInterval: registryTestInterval})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	node := onlyNode(t, db)

	w := newGateWorker()
	gate := pgGateRunner(db, gateRegistry(w), "gate", 2)
	claims := &claimWatch{Driver: gate.Driver}
	gate.Driver = claims
	_, err = n.AddRunner(gate)
	require.NoError(t, err)
	held := insertGate(t, db)
	awaitEntered(t, w, 1)

	require.NoError(t, core.RequestDrain(context.Background(), db, node.ID))
	require.Eventually(t, func() bool { return onlyNode(t, db).Draining }, 5*time.Second, 5*time.Millisecond)
	assert.False(t, onlyNode(t, db).Drained, "not drained while the added runner's job is in flight")
	_, err = n.AddRunner(pgGateRunner(db, gateRegistry(newGateWorker()), "after", 1))
	require.ErrorIs(t, err, ErrNodeDraining)

	claims.awaitQuiet(t)
	late := insertGate(t, db)
	close(w.release)
	require.Eventually(t, func() bool { return onlyNode(t, db).Drained }, 5*time.Second, 5*time.Millisecond)
	time.Sleep(4 * registryTestInterval)
	assert.Equal(t, string(core.StateSucceeded), ft.JobState(t, db, held))
	assert.Equal(t, string(core.StateAvailable), ft.JobState(t, db, late), "the added runner claims nothing after the drain")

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
	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{pgBaseRunner(db)}, RegistryInterval: time.Hour})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	node := onlyNode(t, db)

	w := newGateWorker()
	_, err = n.AddRunner(pgGateRunner(db, gateRegistry(w), "gate", 2))
	require.NoError(t, err)
	held := insertGate(t, db)
	awaitEntered(t, w, 1)

	cancel()
	require.Eventually(t, func() bool {
		_, err := n.AddRunner(pgGateRunner(db, gateRegistry(newGateWorker()), "during", 1))
		return errors.Is(err, ErrNodeDraining)
	}, 5*time.Second, 5*time.Millisecond, "a node whose drain has begun takes no new runner")
	select {
	case <-run.finished:
		t.Fatalf("Run returned while the added runner's job was in flight: %v", run.err)
	case <-time.After(200 * time.Millisecond):
	}

	close(w.release)
	require.NoError(t, awaitRun(t, run))
	assert.Equal(t, string(core.StateSucceeded), ft.JobState(t, db, held))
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
