package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/mrz1836/go-foundation/testutil/nettest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireEventually200 polls url until it returns 200 or the deadline elapses.
func requireEventually200(t *testing.T, url string, timeout time.Duration) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.Get(url)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("GET %s did not return 200 within %s", url, timeout)
}

// sqliteRunner is a one-line core.RunnerConfig for a Node test over db.
func sqliteRunner(t testing.TB, db core.Executor, reg *core.Registry) core.RunnerConfig {
	return core.RunnerConfig{
		DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg,
		Queues: []string{"default", "periodic"}, ClaimAnyClass: true,
		PollInterval: 5 * time.Millisecond,
	}
}

func TestNewNodeRequiresRunner(t *testing.T) {
	t.Parallel()
	_, err := NewNode(NodeConfig{})
	require.ErrorIs(t, err, errNodeNeedsRunner)
}

func TestNewNodeRejectsInvalidRunnerConfig(t *testing.T) {
	t.Parallel()
	_, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{{ /* missing DB */ }}})
	require.ErrorContains(t, err, "runner config requires DB", "an invalid runner config surfaces through NewNode")
}

func TestNewNodeRejectsSchedulerWithoutDBAndClient(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	_, err := NewNode(NodeConfig{
		Runners:   []core.RunnerConfig{sqliteRunner(t, db, reg)},
		Scheduler: &core.SchedulerConfig{}, // nil DB, Client, and Driver
	})
	// The scheduler's own constructor is the authority, so the error names the
	// first missing field rather than a generic "node scheduler config" verdict.
	require.ErrorContains(t, err, "scheduler config requires DB")
}

// TestNewNodePropagatesASchedulerConstructionError proves the propagation for a
// config NewNode itself never inspected: DB is present, and only the Client is
// missing.
func TestNewNodePropagatesASchedulerConstructionError(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	_, err := NewNode(NodeConfig{
		Runners:   []core.RunnerConfig{sqliteRunner(t, db, reg)},
		Scheduler: &core.SchedulerConfig{DB: db}, // nil Client
	})
	require.ErrorContains(t, err, "scheduler config requires Client")
}

func TestNodeRunDrainsRunnerOnContextCancel(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &ft.SuccessWorker{}
	core.Register(reg, w)

	node, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)}})
	require.NoError(t, err)

	id, err := core.Insert(context.Background(), core.NewClient(db), ft.SuccessArgs{V: "x"}, core.InsertOpts{})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	ft.WaitForJobState(t, db, id, core.StateSucceeded, 3*time.Second)
	cancel()

	select {
	case err := <-runErr:
		require.NoError(t, err, "a context-cancel drain returns nil")
	case <-time.After(3 * time.Second):
		t.Fatal("node.Run did not return after cancel")
	}
	assert.EqualValues(t, 1, w.Calls.Load())
}

func TestNodeProcessesEnqueuedBatch(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &ft.SuccessWorker{}
	core.Register(reg, w)

	const jobs = 20
	ids := make([]string, jobs)
	for i := range ids {
		id, err := core.Insert(context.Background(), core.NewClient(db), ft.SuccessArgs{V: fmt.Sprintf("v%d", i)}, core.InsertOpts{})
		require.NoError(t, err)
		ids[i] = id
	}

	// One runner of one slot drains the whole batch. Several, of several slots, are in
	// slots_test.go.
	node, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)}})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	for _, id := range ids {
		ft.WaitForJobState(t, db, id, core.StateSucceeded, 5*time.Second)
	}
	cancel()
	require.NoError(t, <-runErr)
	assert.EqualValues(t, jobs, w.Calls.Load(), "every job ran exactly once")
}

func TestNodeRunsSchedulerEnqueuesPeriodic(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &ft.SuccessWorker{}
	core.Register(reg, w)

	// A periodic that was due a minute ago must fire immediately once the Node's
	// scheduler ticks; the Node's runner then processes the enqueued job.
	testkit.InstallPeriodic(t, db, "node-sched", "test.success", time.Now().Add(-time.Minute))

	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)},
		Scheduler: &core.SchedulerConfig{
			DB: db, Client: core.NewClient(db), Driver: mustSQLiteDriver(t, db),
			TickInterval: 5 * time.Millisecond, SweepInterval: 50 * time.Millisecond,
		},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && w.Calls.Load() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	require.NoError(t, <-runErr)
	assert.Positive(t, w.Calls.Load(), "the scheduler enqueued a periodic job that the runner processed")
}

// blockingArgs/blockingWorker park inside Work until released, modeling a worker
// that does not observe ctx cancellation — used to exercise the drain timeout.
type blockingArgs struct{}

func (blockingArgs) Kind() string { return "test.blocking" }

type blockingWorker struct {
	started chan struct{}
	release chan struct{}
	done    chan struct{}
}

func (*blockingWorker) Kind() string { return "test.blocking" }
func (w *blockingWorker) Work(_ context.Context, _ *core.Job[blockingArgs]) (core.Result, error) {
	close(w.started)
	<-w.release
	close(w.done)
	return core.Result{}, nil
}

func TestNodeRunHonorsDrainTimeout(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &blockingWorker{started: make(chan struct{}), release: make(chan struct{}), done: make(chan struct{})}
	core.Register(reg, w)

	node, err := NewNode(NodeConfig{
		Runners:      []core.RunnerConfig{sqliteRunner(t, db, reg)},
		DrainTimeout: 100 * time.Millisecond,
	})
	require.NoError(t, err)

	_, err = core.Insert(context.Background(), core.NewClient(db), blockingArgs{}, core.InsertOpts{})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	<-w.started // the worker is in-flight and will not return until released
	cancel()    // request shutdown while the worker is blocked

	// Run must return on the drain timeout rather than waiting for the stuck
	// worker, which never observes the cancellation.
	select {
	case err := <-runErr:
		require.NoError(t, err, "Run returns after the drain timeout even with a stuck worker")
		assert.Less(t, time.Since(start), time.Second, "Run returns near the 100ms drain timeout, not blocked on the worker")
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return within the drain timeout")
	}

	// Release the stuck worker so its goroutine unwinds before the DB is torn
	// down. The post-cancel finalize is a no-op the lease sweep would recover.
	close(w.release)
	<-w.done
}

func TestNodeHealthMuxRoutes(t *testing.T) {
	t.Parallel()
	failing := func(context.Context) error { return errors.New("db down") }
	listening := func() string { return "wake-up listener: listening" }
	tests := []struct {
		name      string
		path      string
		readiness func(context.Context) error
		detail    func() string
		wantCode  int
		wantBody  string
	}{
		{"healthz is always 200", "/healthz", nil, nil, http.StatusOK, "ok"},
		{"readyz with nil readiness is ready", "/readyz", nil, nil, http.StatusOK, "ready"},
		{"readyz with passing readiness is ready", "/readyz", func(context.Context) error { return nil }, nil, http.StatusOK, "ready"},
		{"readyz with failing readiness is unavailable", "/readyz", failing, nil, http.StatusServiceUnavailable, "unavailable"},
		{"readyz carries a detail line", "/readyz", nil, listening, http.StatusOK, "ready\nwake-up listener: listening"},
		{"a detail line never makes readyz ready", "/readyz", failing, listening, http.StatusServiceUnavailable, "unavailable\nwake-up listener: listening"},
		{"healthz carries no detail", "/healthz", nil, listening, http.StatusOK, "ok"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			healthMux(tc.readiness, nil, tc.detail).ServeHTTP(rec, req)
			assert.Equal(t, tc.wantCode, rec.Code)
			assert.Equal(t, tc.wantBody, rec.Body.String())
		})
	}
}

func TestNodeHealthMuxServesMetricsWhenHandlerSet(t *testing.T) {
	t.Parallel()
	stub := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("metrics-body"))
	})
	mux := healthMux(nil, stub, nil)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "metrics-body", rec.Body.String(), "the supplied metrics handler is served at /metrics")

	// Liveness is unaffected by a metrics handler being present.
	health := httptest.NewRecorder()
	mux.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusOK, health.Code)
}

func TestNodeHealthMuxMetricsIs404WhenHandlerNil(t *testing.T) {
	t.Parallel()
	mux := healthMux(nil, nil, nil)

	metrics := httptest.NewRecorder()
	mux.ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Equal(t, http.StatusNotFound, metrics.Code, "no handler leaves /metrics unrouted")

	// /healthz still serves with no metrics handler.
	health := httptest.NewRecorder()
	mux.ServeHTTP(health, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusOK, health.Code)
}

func TestNodeServeHealthEndToEnd(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	core.Register(reg, &ft.SuccessWorker{})
	addr := nettest.FreeAddr(t)

	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)},
		Health:  HealthConfig{Addr: addr},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	base := "http://" + addr
	requireEventually200(t, base+"/healthz", 30*time.Second)

	// The default readiness pings the open DB, so /readyz is 200.
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(base + "/readyz")
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Equal(t, http.StatusOK, resp.StatusCode)

	cancel()
	require.NoError(t, <-runErr)

	// After the node drains, the health server is stopped.
	_, err = client.Get(base + "/healthz")
	require.Error(t, err, "the health server is stopped after the node drains")
}

func TestNodeServeMetricsEndToEnd(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	core.Register(reg, &ft.SuccessWorker{})
	addr := nettest.FreeAddr(t)

	metrics := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("flywheel_queue_ready 0\n"))
	})
	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)},
		Health:  HealthConfig{Addr: addr, MetricsHandler: metrics},
	})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()

	base := "http://" + addr
	requireEventually200(t, base+"/metrics", 30*time.Second)

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Get(base + "/metrics")
	require.NoError(t, err)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	assert.Contains(t, string(body), "flywheel_queue_ready", "the Node serves the supplied metrics handler at /metrics")

	// /healthz still serves alongside /metrics.
	requireEventually200(t, base+"/healthz", 30*time.Second)

	cancel()
	require.NoError(t, <-runErr)
}

func TestDBPingerReadiness(t *testing.T) {
	t.Parallel()
	require.NoError(t, dbPinger(nil)(context.Background()), "a nil db is always ready")

	sqlDB := ft.NewSQLDB(t)
	db := core.WrapSQL(sqlDB)
	require.NoError(t, dbPinger(db)(context.Background()), "an open db pings ready")

	require.NoError(t, sqlDB.Close())
	require.Error(t, dbPinger(db)(context.Background()), "a closed db fails readiness")
}

// TestNodeRunSurfacesHealthListenError proves a Node whose health server cannot
// bind its address fails fast: serveHealth returns the listen error, the fail
// closure records it and tears down the siblings, and Run returns that first
// error through drainErrors.
func TestNodeRunSurfacesHealthListenError(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	core.Register(reg, &ft.SuccessWorker{})

	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{{
			DB: db, Driver: mustSQLiteDriver(t, db), Registry: reg,
			Queues: []string{"default"}, ExecutorClass: "local", Concurrency: 1,
			PollInterval: time.Hour, // keep the runner quiet so the health error is the first
		}},
		Health: HealthConfig{Addr: "256.256.256.256:99999"}, // an unbindable address
	})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err = node.Run(ctx)
	require.ErrorContains(t, err, "health server", "the health listen failure is surfaced as the node's first error")
}

// TestNodeFailsFastOnAnOutdatedSchema proves the deploy-order guard reaches a
// Node: a binary newer than the database's schema stops at Run with
// ErrSchemaOutdated, naming the missing column, rather than claiming work it
// cannot record. A column is dropped from a migrated database to stand in for a
// database nobody migrated.
func TestNodeFailsFastOnAnOutdatedSchema(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	mustExec(t, db, `ALTER TABLE job_runs DROP COLUMN superseded`)

	n, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{sqliteRunner(t, db, core.NewRegistry())}})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err = n.Run(ctx)
	require.ErrorIs(t, err, core.ErrSchemaOutdated)
	assert.Contains(t, err.Error(), "job_runs.superseded")
}

// TestNodeRefusesADatabaseThatAnOlderReleaseMigrated proves a Node stops at Run on a
// database whose dropped columns an older release has put back, with the registry on or
// not, and before it writes the row that says it runs.
func TestNodeRefusesADatabaseThatAnOlderReleaseMigrated(t *testing.T) {
	t.Parallel()
	for name, interval := range map[string]time.Duration{"registering": registryTestInterval, "unregistered": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := ft.NewDB(t)
			mustExec(t, db, `ALTER TABLE jobs ADD COLUMN barrier_kind TEXT`)
			mustExec(t, db, `ALTER TABLE jobs ADD COLUMN barrier_spec JSON`)

			n, err := NewNode(NodeConfig{
				Runners: []core.RunnerConfig{sqliteRunner(t, db, core.NewRegistry())}, RegistryInterval: interval,
			})
			require.NoError(t, err)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err = n.Run(ctx)
			require.ErrorIs(t, err, core.ErrSchemaOutdated)
			assert.Contains(t, err.Error(), "an older release has migrated the database since")
			assert.Contains(t, err.Error(), "stop every process of that release")
			var rows int64
			require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_nodes`).Scan(&rows))
			assert.Zero(t, rows, "nothing says it ran")
		})
	}
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db core.Executor) core.Driver {
	t.Helper()
	d, err := core.NewSQLiteDriver(db)
	if err != nil {
		t.Fatalf("build the SQLite driver: %v", err)
	}
	return d
}
