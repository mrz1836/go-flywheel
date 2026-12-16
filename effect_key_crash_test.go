//go:build unix

package flywheel_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// Which id a worker sends as the provider's idempotency key.
const (
	keyOnRunID     = "run-id"
	keyOnEffectKey = "effect-key"
)

// chargeArgs is a job that calls a provider once per attempt. The provider's
// URL and the id the worker keys the call on travel in the args, because the
// child process shares nothing with the test but the database.
type chargeArgs struct {
	URL string `json:"url"`
	Key string `json:"key"`
}

// Kind names the worker for these args.
func (chargeArgs) Kind() string { return "crash.charge" }

// chargeWorker POSTs to the provider with an idempotency key. A worker built
// with hold set marks "called" once the provider has answered and then blocks
// until the process dies: the window between the effect and the finalize.
type chargeWorker struct{ hold bool }

func (chargeWorker) Kind() string { return "crash.charge" }

func (w chargeWorker) Work(ctx context.Context, job *flywheel.Job[chargeArgs]) (flywheel.Result, error) {
	key := job.RunID
	if job.Args.Key == keyOnEffectKey {
		key = job.EffectKey("charge")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.Args.URL, http.NoBody)
	if err != nil {
		return flywheel.Result{}, err
	}
	req.Header.Set("Idempotency-Key", key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return flywheel.Result{}, err
	}
	_ = resp.Body.Close()
	if w.hold {
		crashtest.Mark("called")
		<-ctx.Done()
		return flywheel.Result{}, ctx.Err()
	}
	return flywheel.Result{}, nil
}

// provider is a stand-in for an API that deduplicates on Idempotency-Key.
type provider struct {
	mu       sync.Mutex
	requests int
	applied  map[string]bool
}

func newProvider(t *testing.T) (*provider, string) {
	t.Helper()
	p := &provider{applied: map[string]bool{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		p.requests++
		p.applied[r.Header.Get("Idempotency-Key")] = true
		p.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(srv.Close)
	return p, srv.URL
}

func (p *provider) counts() (requests, applied int) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests, len(p.applied)
}

// registerChargeScenario is the child side: a runner whose worker calls the
// provider and then blocks.
func registerChargeScenario() {
	crashtest.Register("charge-then-hold", func(ctx context.Context, in crashtest.Input) error {
		db, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		reg := flywheel.NewRegistry()
		flywheel.Register(reg, chargeWorker{hold: true})
		node, err := newCrashNode(db, reg)
		if err != nil {
			return err
		}
		return node.Run(ctx)
	})
}

// killAfterTheEffect kills a runner between the provider call and the finalize
// and lets a second attempt finish the job, keying the call on keyMode. It
// returns what the provider saw and the job's runs.
func killAfterTheEffect(t *testing.T, db *gorm.DB, dsn, keyMode string) (requests, applied int, runIDs []string) {
	t.Helper()
	ctx := context.Background()
	p, url := newProvider(t)

	id, err := flywheel.Insert(ctx, flywheel.NewClient(flywheeltest.ExecutorOf(db)), chargeArgs{URL: url, Key: keyMode}, flywheel.InsertOpts{})
	require.NoError(t, err)

	child := crashtest.Start(t, "charge-then-hold", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "called", crashStartTimeout)
	child.Kill(t)

	sched, err := newCrashScheduler(db, flywheel.NewClient(flywheeltest.ExecutorOf(db)))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(ctx)
		require.NoError(t, sweepErr)
		return n > 0
	}, 10*crashLease, 50*time.Millisecond, "the sweep never reclaimed the killed runner's job")

	reg := flywheel.NewRegistry()
	flywheel.Register(reg, chargeWorker{})
	node, err := newCrashNode(db, reg)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(ctx)
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		if rerr := <-runErr; rerr != nil && !errors.Is(rerr, context.Canceled) {
			t.Errorf("the test's runner: %v", rerr)
		}
	})
	flywheeltest.WaitForJobState(t, db, id, string(flywheel.StateSucceeded), 30*time.Second)

	runs, err := flywheel.ListRuns(ctx, flywheeltest.ExecutorOf(db), id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	for _, r := range runs {
		runIDs = append(runIDs, r.ID)
	}
	requests, applied = p.counts()
	return requests, applied, runIDs
}

// effectKeyAcrossACrash is the proof both dialects share.
func effectKeyAcrossACrash(t *testing.T, newDB func(t *testing.T) (*gorm.DB, string)) {
	t.Helper()
	t.Run("keyed on RunID applies the effect twice", func(t *testing.T) {
		t.Parallel()
		db, dsn := newDB(t)
		requests, applied, runIDs := killAfterTheEffect(t, db, dsn, keyOnRunID)
		assert.Equal(t, 2, requests, "both attempts called the provider")
		assert.Equal(t, 2, applied, "a key per attempt: the provider applied the effect twice")
		assert.Len(t, runIDs, 2)
	})
	t.Run("keyed on EffectKey applies the effect once", func(t *testing.T) {
		t.Parallel()
		db, dsn := newDB(t)
		requests, applied, runIDs := killAfterTheEffect(t, db, dsn, keyOnEffectKey)
		assert.Equal(t, 2, requests, "both attempts called the provider")
		assert.Equal(t, 1, applied, "one key for the job: the provider applied the effect once")
		require.Len(t, runIDs, 2, "one run for the killed attempt, one for the retry")
		assert.NotEqual(t, runIDs[0], runIDs[1], "the attempts still have run ids of their own")
	})
}

// TestEffectKeyIsStableAcrossAttempts runs the proof on a SQLite WAL file,
// which parent and child share.
func TestEffectKeyIsStableAcrossAttempts(t *testing.T) {
	t.Parallel()
	effectKeyAcrossACrash(t, func(t *testing.T) (*gorm.DB, string) {
		t.Helper()
		dsn := "file:" + t.TempDir() + "/flywheel.db?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
		db, err := openCrashDB(dsn)
		require.NoError(t, err)
		t.Cleanup(func() {
			if sqlDB, derr := db.DB(); derr == nil {
				_ = sqlDB.Close()
			}
		})
		require.NoError(t, flywheel.Migrate(flywheeltest.ExecutorOf(db)))
		return db, dsn
	})
}
