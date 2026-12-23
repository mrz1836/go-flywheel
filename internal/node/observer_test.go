package node

import (
	"context"
	"maps"
	"sync"
	"testing"
	"time"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tallyObserver counts the finishes it is given, by queue, and the sweeps.
type tallyObserver struct {
	mu       sync.Mutex
	finishes map[string]int
	sweeps   int
}

func (*tallyObserver) OnClaim(context.Context, core.ClaimEvent)         {}
func (*tallyObserver) OnStart(context.Context, core.JobEvent)           {}
func (*tallyObserver) OnRetry(context.Context, core.RetryEvent)         {}
func (*tallyObserver) OnSupersede(context.Context, core.SupersedeEvent) {}

// OnFinish implements core.Observer.
func (o *tallyObserver) OnFinish(_ context.Context, ev core.FinishEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.finishes == nil {
		o.finishes = map[string]int{}
	}
	o.finishes[ev.Queue]++
}

// OnSweep implements core.Observer.
func (o *tallyObserver) OnSweep(context.Context, core.SweepEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.sweeps++
}

// read returns how many finishes the observer was given on each queue, and
// whether it was given a sweep.
func (o *tallyObserver) read() (finishes map[string]int, swept bool) {
	o.mu.Lock()
	defer o.mu.Unlock()
	finishes = map[string]int{}
	maps.Copy(finishes, o.finishes)
	return finishes, o.sweeps > 0
}

// nodeObserverSuite runs a Node whose observer is set once: a configured runner,
// one AddRunner added, and the Scheduler report to it, and a configured and an
// added runner with an observer of their own report to that one alone. Each
// queue's one job is reported once.
func nodeObserverSuite(t *testing.T, db core.Executor, driver core.Driver) {
	t.Helper()
	reg := core.NewRegistry()
	core.Register(reg, &ft.SuccessWorker{})
	shared, own := &tallyObserver{}, &tallyObserver{}
	runner := func(queue string, obs core.Observer) core.RunnerConfig {
		return core.RunnerConfig{
			DB: db, Driver: driver, Registry: reg, Observer: obs,
			Queues: []string{queue}, ClaimAnyClass: true, PollInterval: 5 * time.Millisecond,
		}
	}
	node, err := NewNode(NodeConfig{
		Runners: []core.RunnerConfig{runner("configured", nil), runner("configured-own", own)},
		Scheduler: &core.SchedulerConfig{
			DB: db, Client: core.NewClient(db), Driver: driver, SweepInterval: 20 * time.Millisecond,
		},
		Observer: shared,
	})
	require.NoError(t, err)
	for _, cfg := range []core.RunnerConfig{runner("added", nil), runner("added-own", own)} {
		_, err = node.AddRunner(cfg)
		require.NoError(t, err)
	}
	for _, queue := range []string{"configured", "configured-own", "added", "added-own"} {
		_, err = core.Insert(t.Context(), core.NewClient(db), ft.SuccessArgs{}, core.InsertOpts{Queue: queue})
		require.NoError(t, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- node.Run(ctx) }()
	assert.Eventually(t, func() bool {
		s, swept := shared.read()
		o, _ := own.read()
		return swept && len(s) >= 2 && len(o) >= 2
	}, 5*time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)

	finishes, swept := shared.read()
	assert.True(t, swept, "the Scheduler's sweeps reach the node's observer")
	assert.Equal(t, map[string]int{"configured": 1, "added": 1}, finishes, "and each runner's jobs that set none, once")
	finishes, swept = own.read()
	assert.False(t, swept)
	assert.Equal(t, map[string]int{"configured-own": 1, "added-own": 1}, finishes, "an explicit observer wins")
}

// TestNodeObserverAppliesToRunnersAndScheduler runs the proof on SQLite.
func TestNodeObserverAppliesToRunnersAndScheduler(t *testing.T) {
	t.Parallel()
	db := ft.NewWALFileDB(t)
	nodeObserverSuite(t, db, mustSQLiteDriver(t, db))
}

// TestSchedulerKeepsItsOwnObserver proves the node's observer leaves alone a
// Scheduler that set one.
func TestSchedulerKeepsItsOwnObserver(t *testing.T) {
	t.Parallel()
	db := ft.NewWALFileDB(t)
	shared, own := &tallyObserver{}, &tallyObserver{}
	node, err := NewNode(NodeConfig{
		Scheduler: &core.SchedulerConfig{
			DB: db, Client: core.NewClient(db), Driver: mustSQLiteDriver(t, db),
			SweepInterval: 20 * time.Millisecond, Observer: own,
		},
		Observer: shared,
	})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- node.Run(ctx) }()
	require.Eventually(t, func() bool { _, swept := own.read(); return swept }, 5*time.Second, 5*time.Millisecond)
	cancel()
	require.NoError(t, <-done)
	_, swept := shared.read()
	assert.False(t, swept)
}
