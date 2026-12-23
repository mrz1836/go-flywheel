package core

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// errCampaignCut is the failure a test gives a campaign's statement.
var errCampaignCut = errors.New("campaign cut")

// soleConfig is a Scheduler in mode that samples the queues every 20
// milliseconds while it leads and does nothing else within a test, under a lease
// of an hour, so nothing here takes over because one ran out.
func soleConfig(db Executor, d Driver, mode ElectionMode, h *captureHandler) SchedulerConfig {
	return SchedulerConfig{
		DB: db, Client: NewClient(db), Driver: d, Logger: slog.New(h), Election: mode,
		TickInterval: time.Hour, SweepInterval: time.Hour, QueueSampleInterval: 20 * time.Millisecond,
		LeaderLease: time.Hour, LeaderRenewInterval: 20 * time.Minute, LeaderPollInterval: 50 * time.Millisecond,
	}
}

// runScheduler runs s until the returned stop is called, or the test ends.
func runScheduler(t *testing.T, s *Scheduler) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	var stopped atomic.Bool
	stop = func() {
		if stopped.CompareAndSwap(false, true) {
			cancel()
			assert.ErrorIs(t, <-done, context.Canceled)
		}
	}
	t.Cleanup(stop)
	return stop
}

// seedSampledQueue gives every queue sample a row to write.
func seedSampledQueue(t *testing.T, db Executor) {
	t.Helper()
	seedJob(t, db, jobRow{
		ID: ids.NewID(), Kind: "sole.kind", Queue: "sole-depth", State: string(StateAvailable),
		ScheduledAt: time.Now().Add(-time.Minute),
	})
}

// abandonLease takes the lease as holder and leaves it live, as a process that
// was killed does.
func abandonLease(t *testing.T, db Executor, holder string) {
	t.Helper()
	dead := testElector(db, holder, nil)
	dead.lease = time.Hour
	dead.campaign(t.Context())
	require.NotNil(t, dead.current())
}

// soleTakeoverSuite proves ElectionSole's first campaign: over a live lease that
// a dead holder left, an ElectionOn Scheduler stands by, and a sole one leads
// under a fence one higher and does the leader's work, an hour before the lease
// would have run out.
func soleTakeoverSuite(t *testing.T, db Executor) {
	t.Helper()
	ctx := t.Context()
	seedSampledQueue(t, db)
	abandonLease(t, db, "dead")

	on := newSchedulerCfg(t, soleConfig(db, driverForTest(t, db), ElectionOn, &captureHandler{}))
	stopOn := runScheduler(t, on)
	// Several polls, each a campaign of its own.
	time.Sleep(300 * time.Millisecond)
	view, err := SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, "dead", view.Holder, "ElectionOn waits the lease out")
	assert.EqualValues(t, 1, view.Fence)
	assert.Zero(t, countRows(t, db, "job_queue_samples"))
	stopOn()

	sole := newSchedulerCfg(t, soleConfig(db, driverForTest(t, db), ElectionSole, &captureHandler{}))
	stopSole := runScheduler(t, sole)
	require.Eventually(t, func() bool { return countRows(t, db, "job_queue_samples") > 0 }, 10*time.Second,
		10*time.Millisecond, "the sole Scheduler leads at once and samples")
	view, err = SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, sole.elector.holder, view.Holder)
	assert.EqualValues(t, 2, view.Fence, "the takeover raises the fence by one")
	assert.False(t, view.Expired)

	stopSole()
	view, err = SchedulerLeader(ctx, db)
	require.NoError(t, err)
	assert.True(t, view.Expired, "it resigns as any leader does")
}

// TestASoleSchedulerLeadsAtOnceOverAnUnexpiredLease runs the takeover on SQLite.
func TestASoleSchedulerLeadsAtOnceOverAnUnexpiredLease(t *testing.T) {
	t.Parallel()
	soleTakeoverSuite(t, newWALFileDB(t))
}

// TestASoleSchedulerTicksWithinOneInterval proves a sole Scheduler started over a
// live lease a dead holder left fires a due periodic within its first tick
// interval. It runs on a synctest clock, which a loaded machine cannot stretch;
// that needs a database inside the bubble, so it is SQLite's alone, and the
// loop it times is the same on both dialects.
func TestASoleSchedulerTicksWithinOneInterval(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		db := newDB(t)
		abandonLease(t, db, "dead")
		interval := 3600
		require.NoError(t, createPeriodic(t.Context(), db, &jobPeriodicRow{
			Slug: "due", Kind: "sole.periodic", IntervalSeconds: &interval, NextRunAt: time.Now().UTC().Add(-time.Minute),
		}))
		cfg := soleConfig(db, driverForTest(t, db), ElectionSole, &captureHandler{})
		cfg.TickInterval, cfg.QueueSampleInterval = time.Second, 0
		runScheduler(t, newSchedulerCfg(t, cfg))

		time.Sleep(cfg.TickInterval)
		synctest.Wait()
		assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE kind = $1", "sole.periodic"), "fired within one interval")
	})
}

// soleDeposesSuite proves the takeover is safe when the sole Scheduler is not
// alone: a predecessor that still runs finds its term over at its next fence
// check, writes nothing from then on, and stands by, since only a Run's first
// campaign takes a live lease.
func soleDeposesSuite(t *testing.T, db Executor) {
	t.Helper()
	seedSampledQueue(t, db)
	h := &captureHandler{}
	old := newSchedulerCfg(t, soleConfig(db, driverForTest(t, db), ElectionSole, h))
	runScheduler(t, old)
	require.Eventually(t, func() bool { return countRows(t, db, "job_queue_samples") > 0 }, 10*time.Second,
		10*time.Millisecond, "the predecessor leads")

	// The newcomer samples nothing itself, so every sample from its takeover on
	// would be the predecessor's.
	cfg := soleConfig(db, driverForTest(t, db), ElectionSole, &captureHandler{})
	cfg.QueueSampleInterval = 0
	sole := newSchedulerCfg(t, cfg)
	runScheduler(t, sole)
	require.Eventually(t, func() bool { return sole.elector.current() != nil }, 10*time.Second, time.Millisecond,
		"the newer Scheduler takes the live lease")
	samples := countRows(t, db, "job_queue_samples")

	require.Eventually(t, func() bool { return h.has("jobs: scheduler leader fence check failed; standing down") },
		10*time.Second, 10*time.Millisecond, "the predecessor's next pass finds its term over")
	// Several of its passes, and several polls.
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, samples, countRows(t, db, "job_queue_samples"), "it writes nothing after the takeover")
	assert.Nil(t, old.elector.current(), "it stands by")
	assert.NotNil(t, sole.elector.current(), "and does not take the lease back at a poll")
	view, err := SchedulerLeader(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, sole.elector.holder, view.Holder)
	assert.EqualValues(t, 2, view.Fence, "the lease moved once")
}

// TestASoleSchedulerDeposesALivePredecessor runs the proof on SQLite.
func TestASoleSchedulerDeposesALivePredecessor(t *testing.T) {
	t.Parallel()
	soleDeposesSuite(t, newWALFileDB(t))
}

// TestASoleSchedulerTakesTheLeaseOnItsFirstCampaignAlone proves a first campaign
// that fails is not made up for: the polls after it are ElectionOn's, and stand
// by for a live lease.
func TestASoleSchedulerTakesTheLeaseOnItsFirstCampaignAlone(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t)
	abandonLease(t, db, "dead")
	var campaigns atomic.Int64
	session := db.session()
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(query, "INSERT INTO job_leaders") && campaigns.Add(1) == 1 {
			return errCampaignCut
		}
		return nil
	}})
	h := &captureHandler{}
	s := newSchedulerCfg(t, soleConfig(session, driverForTest(t, session), ElectionSole, h))
	runScheduler(t, s)
	require.Eventually(t, func() bool { return campaigns.Load() >= 4 }, 10*time.Second, 10*time.Millisecond)
	assert.True(t, h.has("jobs: scheduler leader election failed"))
	assert.Nil(t, s.elector.current())
	view, err := SchedulerLeader(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, "dead", view.Holder)
}

// TestASoleSchedulerStillNeedsTheLeadersTable proves ElectionSole keeps the
// start-up check: without job_leaders it refuses to start.
func TestASoleSchedulerStillNeedsTheLeadersTable(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	mustExec(t, db, "DROP TABLE job_leaders")
	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Election: ElectionSole})
	require.ErrorIs(t, s.Run(t.Context()), ErrSchemaOutdated)
}
