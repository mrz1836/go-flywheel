package node

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/testutil/logtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gateQueue is the queue the added runners in these tests claim from.
const gateQueue = "gate"

// gateArgs and gateWorker are the kind an added runner serves. Each job holds
// its slot until the test closes release, so a test can hold work in flight
// on one runner while it adds, removes, or drains.
type gateArgs struct{}

func (gateArgs) Kind() string { return "node.gate" }

type gateWorker struct {
	// entered receives once per job, when its Work starts.
	entered chan struct{}
	// release ends every job, now and later, once closed.
	release chan struct{}
	// stopped receives once per job whose context ended before its release.
	stopped chan gateStop
	// stubborn has a job go on until its release though its context has ended.
	stubborn  bool
	completed atomic.Int32
	cancelled atomic.Int32
}

// gateStop is the end of a job's context, as its worker saw it.
type gateStop struct {
	cause error
	at    time.Time
}

func newGateWorker() *gateWorker {
	return &gateWorker{
		entered: make(chan struct{}, 64), release: make(chan struct{}), stopped: make(chan gateStop, 64),
	}
}

func (*gateWorker) Kind() string { return "node.gate" }

// Work reports that it started, then waits for release or for its context:
// a job whose context ends counts as cancelled, which a drain must never do.
func (w *gateWorker) Work(ctx context.Context, _ *core.Job[gateArgs]) (core.Result, error) {
	w.entered <- struct{}{}
	select {
	case <-w.release:
	case <-ctx.Done():
		w.stopped <- gateStop{cause: context.Cause(ctx), at: time.Now()}
		if !w.stubborn {
			w.cancelled.Add(1)
			return core.Result{}, ctx.Err()
		}
		<-w.release
	}
	w.completed.Add(1)
	return core.Result{}, nil
}

// nodeHung is when a wait gives up on something that never happens. It proves
// nothing about time: a loaded machine takes seconds to start a job.
const nodeHung = time.Minute

// awaitEntered waits for n jobs to have started on w.
func awaitEntered(t *testing.T, w *gateWorker, n int) {
	t.Helper()
	for range n {
		select {
		case <-w.entered:
		case <-time.After(nodeHung):
			t.Fatal("a job did not start")
		}
	}
}

// gateRegistry registers w alone, so a runner built on it serves node.gate and
// nothing else.
func gateRegistry(w *gateWorker) *core.Registry {
	reg := core.NewRegistry()
	core.Register(reg, w)
	return reg
}

// gateRunner is a runner config that claims gateQueue alone, under name.
func gateRunner(t testing.TB, db core.Executor, reg *core.Registry, name string) core.RunnerConfig {
	cfg := sqliteRunner(t, db, reg)
	cfg.Name = name
	cfg.Queues = []string{gateQueue}
	return cfg
}

// insertGate enqueues one node.gate job.
func insertGate(t *testing.T, db core.Executor) string {
	t.Helper()
	id, err := core.Insert(context.Background(), core.NewClient(db), gateArgs{}, core.InsertOpts{Queue: gateQueue})
	require.NoError(t, err)
	return id
}

// listedNode reads the one node that has not stopped, at once: no wait for a
// heartbeat, which the tests that use it set an hour apart.
func listedNode(t *testing.T, db core.Executor) core.NodeInfo {
	t.Helper()
	nodes, err := core.ListNodes(context.Background(), db, core.ListNodesParams{})
	require.NoError(t, err)
	require.Len(t, nodes, 1)
	return nodes[0]
}

// runnerNames lists the names of a node's runners in row order.
func runnerNames(node core.NodeInfo) []string {
	names := make([]string, len(node.Runners))
	for i, r := range node.Runners {
		names[i] = r.Name
	}
	return names
}

// successRegistry registers ft.SuccessWorker, for a node's configured runner.
func successRegistry() *core.Registry {
	reg := core.NewRegistry()
	core.Register(reg, &ft.SuccessWorker{})
	return reg
}

// TestAddRunnerStartsAtOnceAndIsListedAtOnce proves a runner added to a
// running node claims and runs work, and that a registering node lists it,
// with its name and its registry's kinds, as soon as AddRunner returns rather
// than at the next heartbeat, which this node takes an hour apart.
func TestAddRunnerStartsAtOnceAndIsListedAtOnce(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	base := sqliteRunner(t, db, successRegistry())
	base.Name = "base"
	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{base}, RegistryInterval: time.Hour})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	before := onlyNode(t, db)
	assert.Equal(t, []string{"base"}, runnerNames(before))
	assert.Equal(t, []string{"test.success"}, before.Kinds)

	w := newGateWorker()
	close(w.release)
	h, err := n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	assert.NotEqual(t, RunnerHandle{}, h, "a handle names its runner")

	after := listedNode(t, db)
	assert.Equal(t, []core.NodeRunner{
		{Name: "base", Queues: []string{"default", "periodic"}, Concurrency: 1},
		{Name: "gate", Queues: []string{gateQueue}, Concurrency: 1},
	}, after.Runners, "the row lists the added runner as soon as AddRunner returns")
	assert.Equal(t, []string{"node.gate", "test.success"}, after.Kinds, "and the kinds its registry registers")

	id := insertGate(t, db)
	ft.WaitForJobState(t, db, id, core.StateSucceeded, 5*time.Second)
	assert.EqualValues(t, 1, w.completed.Load(), "the added runner ran the job")

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestAddRunnerBeforeRunStartsWithRun proves a runner added before Run claims
// nothing until Run starts, then starts with the configured ones and is on
// the row Run writes before any of them claims; and that one removed before
// Run leaves at once, never having run.
func TestAddRunnerBeforeRunStartsWithRun(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}, RegistryInterval: time.Hour,
	})
	require.NoError(t, err)

	w := newGateWorker()
	close(w.release)
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	dropped, err := n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), "dropped"))
	require.NoError(t, err)
	require.NoError(t, n.RemoveRunner(t.Context(), dropped), "a runner that never started leaves at once")
	require.ErrorIs(t, n.RemoveRunner(t.Context(), dropped), ErrUnknownRunner)

	id := insertGate(t, db)
	assert.Equal(t, core.StateAvailable, ft.StateOf(t, db, id), "nothing claims before Run")

	cancel, run := startNode(t, n)
	assert.Equal(t, []string{"", "gate"}, runnerNames(onlyNode(t, db)),
		"the row Run writes at start lists the runner added before it, and not the one removed")
	ft.WaitForJobState(t, db, id, core.StateSucceeded, 5*time.Second)
	assert.EqualValues(t, 1, w.completed.Load(), "the runner added before Run started with it")

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestAddRunnerRefusesADuplicateNameAndAnInvalidConfig proves an added runner
// is validated as a configured one is: through NewRunner, and against the
// names of every runner on the node; and that a name is free again once its
// runner has left.
func TestAddRunnerRefusesADuplicateNameAndAnInvalidConfig(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := successRegistry()
	named := func(name string) core.RunnerConfig {
		cfg := sqliteRunner(t, db, reg)
		cfg.Name = name
		return cfg
	}

	_, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{named("a"), named("a")}})
	require.ErrorIs(t, err, ErrDuplicateRunner, "NewNode refuses two configured runners with one name")

	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{named("a"), named("")}})
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		cfg     core.RunnerConfig
		wantIs  error
		wantMsg string
	}{
		{name: "the name of a configured runner", cfg: named("a"), wantIs: ErrDuplicateRunner},
		{name: "a config NewRunner refuses", cfg: core.RunnerConfig{Name: "b"}, wantMsg: "runner config requires DB"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, err := n.AddRunner(tc.cfg)
			require.Error(t, err)
			if tc.wantIs != nil {
				require.ErrorIs(t, err, tc.wantIs)
			}
			assert.ErrorContains(t, err, tc.wantMsg)
			assert.Equal(t, RunnerHandle{}, h, "a refused runner has no handle")
		})
	}

	first, err := n.AddRunner(named("b"))
	require.NoError(t, err)
	_, err = n.AddRunner(named("b"))
	require.ErrorIs(t, err, ErrDuplicateRunner, "nor the name of an added runner")
	assert.ErrorContains(t, err, `"b"`, "the error names the name")
	_, err = n.AddRunner(named(""))
	require.NoError(t, err, "unnamed runners never collide")

	require.NoError(t, n.RemoveRunner(t.Context(), first))
	_, err = n.AddRunner(named("b"))
	require.NoError(t, err, "a name is free again once its runner has left")
}

// TestRemoveRunnerRefusesAHandleThatNamesNoRunner proves RemoveRunner refuses
// the zero handle, a handle from another node, and a handle whose runner has
// already left.
func TestRemoveRunnerRefusesAHandleThatNamesNoRunner(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	mk := func() *Node {
		n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}})
		require.NoError(t, err)
		return n
	}
	n, other := mk(), mk()
	foreign, err := other.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), ""))
	require.NoError(t, err)
	h, err := n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), ""))
	require.NoError(t, err)
	require.NoError(t, n.RemoveRunner(t.Context(), h))

	for _, tc := range []struct {
		name   string
		handle RunnerHandle
	}{
		{"the zero handle", RunnerHandle{}},
		{"a handle from another node", foreign},
		{"a handle whose runner has left", h},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.ErrorIs(t, n.RemoveRunner(t.Context(), tc.handle), ErrUnknownRunner)
		})
	}
}

// TestRemoveRunnerDrainsItsJobBeforeItLeaves proves RemoveRunner stops a
// running runner's claims, never cancels its job in flight, and returns only
// once the job has finished, at which point the row no longer lists it; and
// that a wait cut short by ctx returns a *DrainTimeoutError and leaves the
// runner listed, stopped, for a second call to wait out.
func TestRemoveRunnerDrainsItsJobBeforeItLeaves(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}, RegistryInterval: time.Hour,
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker()
	h, err := n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	held := insertGate(t, db)
	awaitEntered(t, w, 1)

	short, cancelShort := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancelShort()
	err = n.RemoveRunner(short, h)
	var timeout *core.DrainTimeoutError
	require.ErrorAs(t, err, &timeout, "a wait cut short reports the drain timeout")
	assert.Equal(t, 1, timeout.InFlight, "naming the job still in flight")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Equal(t, []string{"", "gate"}, runnerNames(listedNode(t, db)), "the runner stays on the row meanwhile")

	late := insertGate(t, db)
	removed := make(chan error, 1)
	go func() { removed <- n.RemoveRunner(t.Context(), h) }()
	select {
	case err := <-removed:
		t.Fatalf("RemoveRunner returned while its job was in flight: %v", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(w.release)
	select {
	case err := <-removed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("RemoveRunner did not return after its job finished")
	}
	assert.Equal(t, []string{""}, runnerNames(listedNode(t, db)), "the row drops the runner as soon as it has left")
	assert.Equal(t, []string{"test.success"}, listedNode(t, db).Kinds, "and its kinds")
	assert.Equal(t, core.StateSucceeded, ft.StateOf(t, db, held), "the job in flight ran to its end")
	assert.EqualValues(t, 1, w.completed.Load())
	assert.Zero(t, w.cancelled.Load(), "the removal never cancelled the job")
	assert.Equal(t, core.StateAvailable, ft.StateOf(t, db, late), "a stopped runner claims nothing more")
	require.ErrorIs(t, n.RemoveRunner(t.Context(), h), ErrUnknownRunner, "a runner that has left is gone")

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestRemoveRunnerHonorsTheNodeDrainTimeout proves the node's DrainTimeout
// bounds RemoveRunner as it bounds Run's drain, and that a runner whose
// removal timed out leaves by itself once its job finishes.
func TestRemoveRunnerHonorsTheNodeDrainTimeout(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners:          []core.RunnerConfig{sqliteRunner(t, db, successRegistry())},
		DrainTimeout:     100 * time.Millisecond,
		RegistryInterval: time.Hour,
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker()
	h, err := n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	_ = insertGate(t, db)
	awaitEntered(t, w, 1)

	began := time.Now()
	err = n.RemoveRunner(t.Context(), h)
	require.ErrorIs(t, err, context.DeadlineExceeded, "the node's DrainTimeout ends the wait")
	assert.Less(t, time.Since(began), 2*time.Second)

	close(w.release)
	require.Eventually(t, func() bool { return len(listedNode(t, db).Runners) == 1 }, 5*time.Second,
		5*time.Millisecond, "the runner leaves, and the row drops it, once its job finishes")
	require.ErrorIs(t, n.RemoveRunner(t.Context(), h), ErrUnknownRunner)

	cancel()
	require.NoError(t, awaitRun(t, run))
}

// TestARequestedDrainIncludesAddedRunners proves a drain requested on the row
// stops an added runner's claims with the configured ones, waits for its job
// in flight before the node reports drained, and refuses AddRunner from then
// on.
func TestARequestedDrainIncludesAddedRunners(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}, RegistryInterval: registryTestInterval,
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	node := onlyNode(t, db)

	w := newGateWorker()
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	held := insertGate(t, db)
	awaitEntered(t, w, 1)

	require.NoError(t, core.RequestDrain(context.Background(), db, node.ID))
	require.Eventually(t, func() bool { return onlyNode(t, db).Draining }, 5*time.Second, 5*time.Millisecond,
		"the node reports draining within a heartbeat")
	assert.False(t, onlyNode(t, db).Drained, "not drained while the added runner's job is in flight")
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), "after"))
	require.ErrorIs(t, err, ErrNodeDraining, "a draining node takes no new runner")

	late := insertGate(t, db)
	close(w.release)
	require.Eventually(t, func() bool { return onlyNode(t, db).Drained }, 5*time.Second, 5*time.Millisecond,
		"drained once the added runner's job finished")
	time.Sleep(4 * registryTestInterval)
	assert.Equal(t, core.StateSucceeded, ft.StateOf(t, db, held))
	assert.Equal(t, core.StateAvailable, ft.StateOf(t, db, late), "the added runner claims nothing after the drain")
	assert.Zero(t, w.cancelled.Load())

	cancel()
	require.NoError(t, awaitRun(t, run))
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), "stopped"))
	require.ErrorIs(t, err, ErrNodeDraining, "nor does a stopped one")
}

// TestShutdownDrainsAddedRunners proves cancelling Run's context drains an
// added runner as it drains a configured one: its job in flight runs to its
// end on a context the cancel never reaches, Run returns only after it, and
// AddRunner is refused while the drain runs and after Run returns.
func TestShutdownDrainsAddedRunners(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners:      []core.RunnerConfig{sqliteRunner(t, db, successRegistry())},
		DrainTimeout: longStop, // the job has longer to finish than this test runs for
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)

	w := newGateWorker()
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	held := insertGate(t, db)
	awaitEntered(t, w, 1)

	// The cancel reaches Run asynchronously: an AddRunner before Run sees it is
	// accepted and drained with the rest, and the first one after is refused.
	cancel()
	require.Eventually(t, func() bool {
		_, err := n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), "during"))
		return errors.Is(err, ErrNodeDraining)
	}, 5*time.Second, 5*time.Millisecond, "a node whose drain has begun takes no new runner")
	select {
	case <-run.finished:
		t.Fatalf("Run returned while the added runner's job was in flight: %v", run.err)
	case <-time.After(200 * time.Millisecond):
	}

	close(w.release)
	require.NoError(t, awaitRun(t, run))
	assert.Equal(t, core.StateSucceeded, ft.StateOf(t, db, held), "the added runner's job ran to its end")
	assert.Zero(t, w.cancelled.Load(), "the host's cancel never reached it")
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(newGateWorker()), "after"))
	require.ErrorIs(t, err, ErrNodeDraining, "a stopped node takes no new runner")
}

// TestNodeDrainTimeoutCoversAddedRunners proves Run's DrainTimeout bounds an
// added runner's drain too, and the warning names the runner. Its worker ignores its
// context: one that honors it is interrupted, and hands its job back before then.
func TestNodeDrainTimeoutCoversAddedRunners(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	rec := &logtest.RecordingHandler{}
	n, err := NewNode(NodeConfig{
		Runners:      []core.RunnerConfig{sqliteRunner(t, db, successRegistry())},
		DrainTimeout: 100 * time.Millisecond,
		Logger:       slog.New(rec),
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)

	w := stubbornWorker()
	_, err = n.AddRunner(gateRunner(t, db, gateRegistry(w), "gate"))
	require.NoError(t, err)
	_ = insertGate(t, db)
	awaitEntered(t, w, 1)

	began := time.Now()
	cancel()
	require.NoError(t, awaitRun(t, run), "Run returns on the drain timeout, not on the held job")
	assert.Less(t, time.Since(began), 2*time.Second)

	var warned bool
	for _, entry := range rec.Records() {
		// On a slow machine the first runner may outlast the timeout too, with no job
		// in flight, and is warned about as well.
		if entry["level"] != slog.LevelWarn.String() || entry["name"] != "gate" {
			continue
		}
		warned = true
		assert.EqualValues(t, 1, entry["runner"])
		assert.EqualValues(t, 1, entry["in_flight"])
	}
	assert.True(t, warned, "a drain that timed out logs a warning that names the added runner")

	assert.Equal(t, core.ErrInterrupted, awaitStopped(t, w).cause, "the added runner's job was interrupted first")

	// Let the held job unwind before the database goes away.
	close(w.release)
	require.Eventually(t, func() bool { return w.completed.Load() == 1 }, 5*time.Second, 5*time.Millisecond)
}

// TestAddAndRemoveRunnersConcurrentlyWithADrain adds and removes runners from
// several goroutines while the node heartbeats and then drains, for the race
// detector: every AddRunner either starts its runner or is refused with
// ErrNodeDraining, every RemoveRunner of a runner that was added succeeds, and
// Run returns cleanly.
func TestAddAndRemoveRunnersConcurrentlyWithADrain(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	n, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, successRegistry())}, RegistryInterval: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	cancel, run := startNode(t, n)
	_ = onlyNode(t, db)

	w := newGateWorker()
	close(w.release)
	reg := gateRegistry(w)
	var (
		wg      sync.WaitGroup
		added   atomic.Int32
		refused atomic.Int32
	)
	for range 4 {
		// The configs are built here: building one can end the test, which a
		// goroutine may not do.
		cfgs := make([]core.RunnerConfig, 5)
		for i := range cfgs {
			cfgs[i] = gateRunner(t, db, reg, "")
		}
		wg.Go(func() {
			for _, cfg := range cfgs {
				h, err := n.AddRunner(cfg)
				if errors.Is(err, ErrNodeDraining) {
					refused.Add(1)
					return
				}
				if !assert.NoError(t, err) {
					return
				}
				added.Add(1)
				assert.NoError(t, n.RemoveRunner(context.Background(), h))
			}
		})
	}
	wg.Go(func() {
		// Drain once the adds are under way, while the others still race it.
		deadline := time.Now().Add(5 * time.Second)
		for added.Load() < 4 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		cancel()
	})
	wg.Wait()

	require.NoError(t, awaitRun(t, run))
	assert.GreaterOrEqual(t, added.Load(), int32(4))
	assert.LessOrEqual(t, refused.Load(), int32(4), "a goroutine stops at its first refusal")
	assert.Len(t, n.hostedRunners(), 1, "every added runner left; the configured one stays")
	_, err = n.AddRunner(gateRunner(t, db, reg, ""))
	require.ErrorIs(t, err, ErrNodeDraining)
}

// TestNodeRunnersSelectTheirDriver proves a configured runner and one added while
// the node runs, neither with a Driver, each run jobs on the default one for their
// database, and that what that driver refuses reaches AddRunner's caller.
func TestNodeRunnersSelectTheirDriver(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	w := newGateWorker()
	close(w.release)
	cfg := core.RunnerConfig{
		DB: db, Registry: gateRegistry(w), Queues: []string{"default"},
		ClaimAnyClass: true, PollInterval: 5 * time.Millisecond,
	}
	node, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{cfg}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	client := core.NewClient(db)
	_, err = core.Insert(ctx, client, gateArgs{}, core.InsertOpts{})
	require.NoError(t, err)
	awaitEntered(t, w, 1)

	cfg.Queues, cfg.Concurrency = []string{gateQueue}, 2
	_, err = node.AddRunner(cfg)
	require.NoError(t, err)
	for range 4 {
		_, err = core.Insert(ctx, client, gateArgs{}, core.InsertOpts{Queue: gateQueue})
		require.NoError(t, err)
	}
	awaitEntered(t, w, 4)

	inMemory, err := sql.Open("sqlite", ":memory:") // more than one connection could open it
	require.NoError(t, err)
	defer func() { _ = inMemory.Close() }()
	cfg.DB = core.WrapSQL(inMemory)
	_, err = node.AddRunner(cfg)
	require.ErrorIs(t, err, core.ErrSQLitePragma)

	cancel()
	require.NoError(t, <-runErr)
	assert.Zero(t, w.cancelled.Load())
}
