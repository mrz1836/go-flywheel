package node

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// idleSignal is a Driver that closes empty once a claim comes back empty: from
// then on its Runner is waiting out its poll interval.
type idleSignal struct {
	core.Driver

	once  sync.Once
	empty chan struct{}
}

func newIdleSignal(d core.Driver) *idleSignal {
	return &idleSignal{Driver: d, empty: make(chan struct{})}
}

// Dequeue implements core.Driver.
func (d *idleSignal) Dequeue(
	ctx context.Context, queues []string, class core.ExecutorClass, claimAny bool, limit int, lease time.Duration,
) ([]core.RawJob, error) {
	jobs, err := d.Driver.Dequeue(ctx, queues, class, claimAny, limit, lease)
	if err == nil && len(jobs) == 0 {
		d.once.Do(func() { close(d.empty) })
	}
	return jobs, err
}

// awaitIdle waits for d's Runner to make an empty claim.
func awaitIdle(t *testing.T, d *idleSignal) {
	t.Helper()
	select {
	case <-d.empty:
	case <-time.After(15 * time.Second):
		t.Fatal("the runner made no claim within 15s")
	}
}

// TestNodeWakeupsReachItsComponents proves NodeConfig.Wakeups reaches each
// component that leaves its own nil: a configured runner, an added one, and the
// Scheduler. Each runner polls once a minute, so a job claimed within seconds
// was claimed because a wake reached it.
func TestNodeWakeupsReachItsComponents(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &ft.SuccessWorker{}
	core.Register(reg, w)
	hub := core.NewWakeups()
	runner := func(d core.Driver, queue string) core.RunnerConfig {
		cfg := sqliteRunner(t, db, reg)
		cfg.Driver, cfg.Queues, cfg.PollInterval = d, []string{queue}, time.Minute
		return cfg
	}
	configured := newIdleSignal(mustSQLiteDriver(t, db))
	added := newIdleSignal(mustSQLiteDriver(t, db))

	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{runner(configured, "periodic")},
		Scheduler: &core.SchedulerConfig{
			DB: db, Client: core.NewClient(db), Driver: mustSQLiteDriver(t, db), TickInterval: 20 * time.Millisecond,
		},
		Wakeups: hub,
	})
	require.NoError(t, err)
	_, err = node.AddRunner(runner(added, "added"))
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-runErr)
	})
	awaitIdle(t, configured)
	awaitIdle(t, added)

	client := core.NewClientWithOptions(db, core.ClientOpts{Wakeups: hub})
	_, err = core.Insert(t.Context(), client, ft.SuccessArgs{}, core.InsertOpts{Queue: "added"})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return w.Calls.Load() == 1 }, 2*time.Second, 5*time.Millisecond,
		"the added runner was woken by the insert")

	// A minute overdue, the definition fires the bucket it missed and the
	// current one: two jobs, and the first of them to run proves the wake.
	testkit.InstallPeriodic(t, db, "wake-fire", "test.success", time.Now().Add(-time.Minute))
	require.Eventually(t, func() bool { return w.Calls.Load() >= 2 }, 2*time.Second, 5*time.Millisecond,
		"the Scheduler's fire woke the configured runner")
}

// warnLogs is a slog handler that keeps the messages of the warnings it is
// handed.
type warnLogs struct {
	mu   sync.Mutex
	msgs []string
}

func (*warnLogs) Enabled(context.Context, slog.Level) bool { return true }
func (h *warnLogs) WithAttrs([]slog.Attr) slog.Handler     { return h }
func (h *warnLogs) WithGroup(string) slog.Handler          { return h }
func (h *warnLogs) Handle(_ context.Context, r slog.Record) error {
	if r.Level < slog.LevelWarn {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.msgs = append(h.msgs, r.Message)
	return nil
}

// count reports how many warnings carried msg.
func (h *warnLogs) count(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.msgs {
		if m == msg {
			n++
		}
	}
	return n
}

// TestSQLiteNodePollsWithListenOn proves a Node whose hub listens on SQLite,
// which has no LISTEN, says once that it cannot listen and runs its jobs by
// polling as it always has.
func TestSQLiteNodePollsWithListenOn(t *testing.T) {
	t.Parallel()
	db := ft.NewDB(t)
	reg := core.NewRegistry()
	w := &ft.SuccessWorker{}
	core.Register(reg, w)
	logs := &warnLogs{}
	hub, err := core.NewWakeupsWithOptions(core.WakeupsOpts{Listen: true, DB: db, Logger: slog.New(logs)})
	require.NoError(t, err)
	t.Cleanup(func() { _ = hub.Close() })

	node, err := NewNode(NodeConfig{Runners: []core.RunnerConfig{sqliteRunner(t, db, reg)}, Wakeups: hub})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		require.NoError(t, <-runErr)
	})

	const unavailable = "jobs: wake-up listener unavailable; polling only"
	require.Eventually(t, func() bool { return logs.count(unavailable) == 1 }, 5*time.Second, 5*time.Millisecond,
		"the node says it cannot listen")
	_, err = core.Insert(t.Context(), core.NewClient(db), ft.SuccessArgs{}, core.InsertOpts{})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return w.Calls.Load() == 1 }, 5*time.Second, 5*time.Millisecond,
		"the runner claims by polling")
	assert.Equal(t, 1, logs.count(unavailable), "it says so once")
}
