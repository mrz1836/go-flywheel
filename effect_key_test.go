package flywheel_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// keyArgs is the job whose worker records the keys it is handed.
type keyArgs struct{}

// Kind names the worker for these args.
func (keyArgs) Kind() string { return "effectkey.record" }

// keyCall is one attempt as the worker saw it.
type keyCall struct {
	JobID   string
	Attempt int
	RunID   string
	Key     string
}

// keyWorker records the key of every attempt, then acts out the script for
// that call: the nth call to the job does script[n-1], and a call past the end
// of the script succeeds.
type keyWorker struct {
	mu     sync.Mutex
	calls  []keyCall
	script []func(ctx context.Context) (flywheel.Result, error)
	perJob map[string]int
}

func (*keyWorker) Kind() string { return "effectkey.record" }

func (w *keyWorker) Work(ctx context.Context, job *flywheel.Job[keyArgs]) (flywheel.Result, error) {
	w.mu.Lock()
	if w.perJob == nil {
		w.perJob = map[string]int{}
	}
	w.perJob[job.ID]++
	n := w.perJob[job.ID]
	w.calls = append(w.calls, keyCall{JobID: job.ID, Attempt: job.Attempt, RunID: job.RunID, Key: job.EffectKey("charge")})
	var act func(ctx context.Context) (flywheel.Result, error)
	switch {
	case job.MaxAttempts == 1:
		// The replay case: a job with one attempt fails its first call only.
		if n == 1 {
			act = func(context.Context) (flywheel.Result, error) { return flywheel.Result{}, errors.New("rejected") }
		}
	case n <= len(w.script):
		act = w.script[n-1]
	}
	w.mu.Unlock()
	if act == nil {
		return flywheel.Result{}, nil
	}
	return act(ctx)
}

// callsFor returns the recorded calls for one job, in order.
func (w *keyWorker) callsFor(id string) []keyCall {
	w.mu.Lock()
	defer w.mu.Unlock()
	var out []keyCall
	for _, c := range w.calls {
		if c.JobID == id {
			out = append(out, c)
		}
	}
	return out
}

// startKeyNode runs a fast-retrying runner over db for the test's lifetime. The
// heartbeat is off, so a test decides when a lease counts as expired.
func startKeyNode(t *testing.T, db *gorm.DB, w *keyWorker) {
	t.Helper()
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, w)
	driver := flywheel.NewSQLiteDriver(flywheeltest.ExecutorOf(db))
	if db.Name() == "postgres" {
		driver = flywheel.NewPostgresDriver(flywheeltest.ExecutorOf(db))
	}
	// Two runners, so a second slot is free while one attempt blocks. The SQLite
	// driver runs one job at a time per runner.
	runner := flywheel.RunnerConfig{
		DB:                flywheeltest.ExecutorOf(db),
		Driver:            driver,
		Registry:          reg,
		Queues:            []string{"default"},
		ClaimAnyClass:     true,
		PollInterval:      10 * time.Millisecond,
		LeaseDuration:     time.Minute,
		HeartbeatInterval: -1,
		RetryBackoffBase:  time.Millisecond,
		MaxRetryBackoff:   5 * time.Millisecond,
	}
	node, err := flywheel.NewNode(flywheel.NodeConfig{Runners: []flywheel.RunnerConfig{runner, runner}})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if rerr := <-done; rerr != nil && !errors.Is(rerr, context.Canceled) {
			t.Errorf("the test's runner: %v", rerr)
		}
	})
}

// waitForCalls waits until the worker has seen n calls for the job.
func waitForCalls(t *testing.T, w *keyWorker, id string, n int) {
	t.Helper()
	require.Eventually(t, func() bool { return len(w.callsFor(id)) >= n }, 30*time.Second, 5*time.Millisecond,
		"job %s never reached %d calls", id, n)
}

// effectKeyStability drives one job through every way it can run again and
// checks the key never moves, while the run id does.
func effectKeyStability(t *testing.T, db *gorm.DB) {
	t.Helper()
	ctx := context.Background()
	client := flywheel.NewClient(flywheeltest.ExecutorOf(db))

	release := make(chan struct{})
	w := &keyWorker{script: []func(context.Context) (flywheel.Result, error){
		// 1: an error retried with backoff.
		func(context.Context) (flywheel.Result, error) {
			return flywheel.Result{}, errors.New("provider unavailable")
		},
		// 2: a snooze.
		func(context.Context) (flywheel.Result, error) {
			d := time.Millisecond
			return flywheel.Result{Snooze: &d}, nil
		},
		// 3: an attempt whose lease expires while it still runs.
		func(ctx context.Context) (flywheel.Result, error) {
			select {
			case <-release:
			case <-ctx.Done():
			}
			return flywheel.Result{}, nil
		},
	}}
	startKeyNode(t, db, w)

	id, err := flywheel.Insert(ctx, client, keyArgs{}, flywheel.InsertOpts{})
	require.NoError(t, err)

	// Attempts 1 and 2 (error, snooze) run themselves; attempt 3 blocks.
	waitForCalls(t, w, id, 3)

	// Expire the blocked attempt's lease and let the sweep reclaim it.
	require.NoError(t, db.Table("jobs").Where("id = ?", id).Update("leased_until", time.Now().Add(-time.Minute)).Error)
	sched, err := newCrashScheduler(db, client)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(ctx)
		require.NoError(t, sweepErr)
		return n > 0
	}, 30*time.Second, 10*time.Millisecond, "the sweep never reclaimed the expired lease")
	waitForCalls(t, w, id, 4)
	flywheeltest.WaitForJobState(t, db, id, string(flywheel.StateSucceeded), 30*time.Second)
	close(release)

	// A forced retry of the succeeded job.
	require.NoError(t, flywheel.RetryJobWithOptions(ctx, flywheeltest.ExecutorOf(db), id, flywheel.RetryOpts{Force: true}))
	waitForCalls(t, w, id, 5)
	flywheeltest.WaitForJobState(t, db, id, string(flywheel.StateSucceeded), 30*time.Second)

	calls := w.callsFor(id)
	require.Len(t, calls, 5)
	runs := map[string]bool{}
	for i, c := range calls {
		assert.Equal(t, id+":charge", c.Key, "call %d", i+1)
		runs[c.RunID] = true
	}
	assert.Len(t, runs, 5, "every attempt has a run id of its own")

	// A replay of a discarded job. A job with one attempt is discarded by its
	// first error, and the replay's attempt carries the same key.
	discardID, err := flywheel.Insert(ctx, client, keyArgs{}, flywheel.InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	flywheeltest.WaitForJobState(t, db, discardID, string(flywheel.StateDiscarded), 30*time.Second)
	_, err = flywheel.Replay(ctx, flywheeltest.ExecutorOf(db), flywheel.ReplayOpts{Kinds: []string{"effectkey.record"}})
	require.NoError(t, err)
	waitForCalls(t, w, discardID, 2)
	replayed := w.callsFor(discardID)
	assert.Equal(t, discardID+":charge", replayed[0].Key)
	assert.Equal(t, replayed[0].Key, replayed[1].Key, "a replay reuses the job's key")
	assert.NotEqual(t, replayed[0].RunID, replayed[1].RunID)
	assert.NotEqual(t, calls[0].Key, replayed[0].Key, "another job has other keys")
}

func TestEffectKeyStability(t *testing.T) {
	t.Parallel()
	effectKeyStability(t, flywheeltest.NewWALFileDB(t))
}

func TestEffectKeyFormat(t *testing.T) {
	t.Parallel()

	j := &flywheel.Job[keyArgs]{ID: "01J0JOB"}
	assert.Equal(t, "01J0JOB:charge", j.EffectKey("charge"))
	assert.NotEqual(t, j.EffectKey("charge"), j.EffectKey("welcome-email"), "a name keys one effect of the job")
	assert.Equal(t, "01J0JOB:", j.EffectKey(""), "an empty name is allowed")

	other := &flywheel.Job[keyArgs]{ID: "01J0OTHER"}
	assert.NotEqual(t, j.EffectKey("charge"), other.EffectKey("charge"), "another job has other keys")

	bare := &flywheel.Job[keyArgs]{}
	assert.Equal(t, ":charge", bare.EffectKey("charge"), "a hand-built job without an ID still returns a key")
}
