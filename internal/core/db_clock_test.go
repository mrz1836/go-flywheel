package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// withProcessSkew returns ctx with the process's wall clock read skew off:
// processNow adds skew to the real clock's reading, standing in for a host whose
// clock is wrong, while an attached clock (clock.WithClock) is never skewed.
func withProcessSkew(ctx context.Context, skew time.Duration) context.Context {
	return context.WithValue(ctx, processSkewKey{}, skew)
}

// processClock is the process's clock as a dbClock, for a test that builds a
// row in Go and writes it with every time set, as the runtime does where the
// database does not decide.
func processClock(ctx context.Context) dbClock {
	return dbClock{at: processNow(ctx)}
}

// TestProcessSkewShiftsOnlyTheWallClock pins the test-only skew: it moves the
// wall clock's reading, and an attached clock wins over it untouched.
func TestProcessSkewShiftsOnlyTheWallClock(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	assert.False(t, clockInjected(ctx), "a context without a clock carries the default")
	assert.WithinDuration(t, time.Now(), processNow(ctx), time.Second)

	skewed := withProcessSkew(ctx, time.Hour)
	assert.False(t, clockInjected(skewed), "a skew is not an attached clock")
	assert.WithinDuration(t, time.Now().Add(time.Hour), processNow(skewed), time.Second)

	at := time.Date(2031, 3, 4, 5, 6, 7, 0, time.UTC)
	fixed := withProcessSkew(clock.WithClock(ctx, clock.NewFixedClock(at)), time.Hour)
	assert.True(t, clockInjected(fixed))
	assert.True(t, at.Equal(processNow(fixed)), "an attached clock is never skewed")
}

// skewArgs is the job the clock tests enqueue.
type skewArgs struct{}

func (skewArgs) Kind() string { return "clock.skew" }

// skewWorker runs a skewArgs job: it reports its start, then waits for release,
// and returns err (nil succeeds), retried after retry when retry is positive.
type skewWorker struct {
	started chan<- struct{}
	release <-chan struct{}
	err     error
	snooze  time.Duration
	retry   time.Duration
}

func (*skewWorker) Kind() string { return skewArgs{}.Kind() }

func (w *skewWorker) Work(context.Context, *Job[skewArgs]) (Result, error) {
	if w.started != nil {
		w.started <- struct{}{}
	}
	if w.release != nil {
		<-w.release
	}
	if w.snooze > 0 {
		d := w.snooze
		return Result{Snooze: &d}, nil
	}
	return Result{}, w.err
}

func (w *skewWorker) NextRetry(error, int) time.Duration { return w.retry }

// clockDriverFunc builds a dialect's driver for the clock suites.
type clockDriverFunc func(t *testing.T, db Executor, opts DriverOpts) Driver

// sqliteClockDriver is the SQLite clockDriverFunc.
func sqliteClockDriver(t *testing.T, db Executor, opts DriverOpts) Driver {
	t.Helper()
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
	require.NoError(t, err)
	return d
}

// claimOnce claims what one Dequeue of queue returns on ctx, with a minute's
// lease.
func claimOnce(t *testing.T, ctx context.Context, d Driver, queue string) []RawJob {
	t.Helper()
	jobs, err := d.Dequeue(ctx, []string{queue}, "", true, 10, time.Minute)
	require.NoError(t, err)
	return jobs
}

// clockSkewClaimSuite claims a job scheduled ten minutes ahead with a runner
// whose clock runs an hour fast, and a job due now with a runner whose clock
// runs an hour slow. processClock says whose clock the dialect compares due
// times against: the process's (SQLite), which claims the first and not the
// second, or the database's (PostgreSQL), which does the opposite.
func clockSkewClaimSuite(t *testing.T, open dbOpener, newDriver clockDriverFunc, processClock bool) {
	t.Helper()
	ctx := context.Background()
	db := open(t)
	d := newDriver(t, db, DriverOpts{})
	client := NewClient(db)

	ahead := time.Now().Add(10 * time.Minute)
	_, err := Insert(ctx, client, skewArgs{}, InsertOpts{Queue: "ahead", ScheduleAt: &ahead})
	require.NoError(t, err)
	_, err = Insert(ctx, client, skewArgs{}, InsertOpts{Queue: "due"})
	require.NoError(t, err)

	fast := claimOnce(t, withProcessSkew(ctx, time.Hour), d, "ahead")
	slow := claimOnce(t, withProcessSkew(ctx, -time.Hour), d, "due")
	if processClock {
		assert.Len(t, fast, 1, "the process clock decides: an hour fast, the job ten minutes ahead is due")
		assert.Empty(t, slow, "the process clock decides: an hour slow, the job due now is not")
		return
	}
	assert.Empty(t, fast, "the database decides: the job ten minutes ahead is not due, however fast the runner")
	assert.Len(t, slow, 1, "the database decides: the job due now is due, however slow the runner")
}

// TestSQLiteKeepsTheProcessClock documents why SQLite is one host only: it
// compares due times against the process's clock, so a skewed process claims
// early and late.
func TestSQLiteKeepsTheProcessClock(t *testing.T) {
	t.Parallel()
	clockSkewClaimSuite(t, sqliteOpener, sqliteClockDriver, true)
}

// injectedClockBase is the instant the injected-clock suite starts at: years
// from the wall clock, so a time taken from anywhere but the attached clock
// fails the comparisons outright.
var injectedClockBase = time.Date(2031, 3, 4, 5, 6, 7, 0, time.UTC) //nolint:gochecknoglobals // a fixed test anchor

// atClock returns ctx carrying a clock fixed at at.
func atClock(ctx context.Context, at time.Time) context.Context {
	return clock.WithClock(ctx, clock.NewFixedClock(at))
}

// injectedClockSuite proves an attached clock still drives every area's time
// on one dialect, exactly: the insert's stamps and due time, the claim's lease,
// the sweep's expiry, a finalize's stamps and snooze, a periodic's due time, the
// retention cutoff, the database limiter's refill, node staleness, and the
// running list's expired lease. It must pass whichever clock the runtime
// otherwise uses.
//
//nolint:gocognit,maintidx // one subtest per area, each short
func injectedClockSuite(t *testing.T, open dbOpener, newDriver clockDriverFunc) {
	t.Helper()
	base := injectedClockBase
	ctx := context.Background()

	t.Run("due time, claim, lease and sweep", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := newDriver(t, db, DriverOpts{ReclaimGrace: -1})
		id, err := Insert(atClock(ctx, base), NewClient(db), skewArgs{}, InsertOpts{})
		require.NoError(t, err)
		row := loadJob(t, db, id)
		assert.True(t, base.Equal(row.CreatedAt), "created_at %v", row.CreatedAt)
		assert.True(t, base.Equal(row.ScheduledAt), "scheduled_at %v", row.ScheduledAt)

		assert.Empty(t, claimOnce(t, atClock(ctx, base.Add(-time.Second)), d, "default"), "not due before its time")
		claimed := claimOnce(t, atClock(ctx, base), d, "default")
		require.Len(t, claimed, 1, "due at its time")
		row = loadJob(t, db, id)
		require.NotNil(t, row.LeasedUntil)
		assert.True(t, base.Add(time.Minute).Equal(*row.LeasedUntil), "leased_until %v", *row.LeasedUntil)

		s, err := NewSchedulerWithConfig(SchedulerConfig{DB: db, Client: NewClient(db), Driver: d})
		require.NoError(t, err)
		n, err := s.Sweep(atClock(ctx, base.Add(59*time.Second)))
		require.NoError(t, err)
		assert.Zero(t, n, "the lease is live until its expiry by the attached clock")
		n, err = s.Sweep(atClock(ctx, base.Add(61*time.Second)))
		require.NoError(t, err)
		assert.Equal(t, 1, n, "and expired after it")
		row = loadJob(t, db, id)
		assert.True(t, base.Add(61*time.Second).Equal(row.UpdatedAt), "the reclaim is stamped %v", row.UpdatedAt)
	})

	t.Run("a finalize's stamps and snooze", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		reg := NewRegistry()
		Register(reg, &skewWorker{snooze: 30 * time.Second})
		id, err := Insert(atClock(ctx, base), NewClient(db), skewArgs{}, InsertOpts{})
		require.NoError(t, err)
		r, err := NewRunner(RunnerConfig{
			DB: db, Driver: newDriver(t, db, DriverOpts{}), Registry: reg, Queues: []string{"default"},
			ClaimAnyClass: true, HeartbeatInterval: -1,
		})
		require.NoError(t, err)
		n, err := r.pollOnce(atClock(ctx, base))
		require.NoError(t, err)
		require.Equal(t, 1, n)

		row := loadJob(t, db, id)
		assert.True(t, base.Add(30*time.Second).Equal(row.ScheduledAt), "snoozed to %v", row.ScheduledAt)
		assert.True(t, base.Equal(row.UpdatedAt), "updated_at %v", row.UpdatedAt)
		runs := loadRuns(t, db, "job_id = $1", id)
		require.Len(t, runs, 1)
		assert.True(t, base.Equal(runs[0].StartedAt), "started_at %v", runs[0].StartedAt)
		require.NotNil(t, runs[0].FinishedAt)
		assert.True(t, base.Equal(*runs[0].FinishedAt), "finished_at %v", *runs[0].FinishedAt)
		require.NotNil(t, runs[0].QueueWaitMs)
		assert.Zero(t, *runs[0].QueueWaitMs)
	})

	t.Run("a periodic's due time", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		require.NoError(t, UpsertPeriodic(atClock(ctx, base), db, PeriodicSpec{
			Slug: "clock.every-minute", Kind: skewArgs{}.Kind(), Every: time.Minute, Active: true,
		}))
		s, err := NewSchedulerWithConfig(SchedulerConfig{DB: db, Client: NewClient(db), Driver: newDriver(t, db, DriverOpts{})})
		require.NoError(t, err)
		n, err := s.Tick(atClock(ctx, base.Add(59*time.Second)))
		require.NoError(t, err)
		assert.Zero(t, n, "not due before its first fire")
		n, err = s.Tick(atClock(ctx, base.Add(time.Minute)))
		require.NoError(t, err)
		assert.Equal(t, 1, n, "due at it")
		jobs := loadJobs(t, db, "kind = $1 AND deleted_at IS NULL", skewArgs{}.Kind())
		require.Len(t, jobs, 1)
		assert.True(t, base.Add(time.Minute).Equal(jobs[0].ScheduledAt), "the fire's bucket %v", jobs[0].ScheduledAt)
		assert.True(t, base.Add(time.Minute).Equal(jobs[0].CreatedAt), "created at the tick %v", jobs[0].CreatedAt)
	})

	t.Run("the retention cutoff", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		seedFinishedJob(t, db, skewArgs{}.Kind(), StateSucceeded, base.Add(-2*time.Hour))
		recent := seedFinishedJob(t, db, skewArgs{}.Kind(), StateSucceeded, base.Add(-30*time.Minute))
		s, err := NewSchedulerWithConfig(SchedulerConfig{
			DB: db, Client: NewClient(db), Driver: newDriver(t, db, DriverOpts{}), RetentionMaxAge: time.Hour,
		})
		require.NoError(t, err)
		n, err := s.PruneRetention(atClock(ctx, base))
		require.NoError(t, err)
		assert.EqualValues(t, 1, n, "the job finalized two hours before the attached clock is pruned")
		_, err = findJob(ctx, db, recent.ID)
		require.NoError(t, err, "and the one half an hour before it is kept")
	})

	t.Run("the database limiter's refill", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		l, err := NewDBLimiter(db, DBLimiterConfig{Rate: 1, Interval: time.Minute, Burst: 1})
		require.NoError(t, err)
		g, err := l.Acquire(atClock(ctx, base), "clock.res", 1)
		require.NoError(t, err)
		assert.Equal(t, 1, g.N)
		g, err = l.Acquire(atClock(ctx, base.Add(30*time.Second)), "clock.res", 1)
		require.NoError(t, err)
		assert.Zero(t, g.N, "half a token has refilled")
		assert.Equal(t, 30*time.Second, g.RetryAfter)
		g, err = l.Acquire(atClock(ctx, base.Add(time.Minute)), "clock.res", 1)
		require.NoError(t, err)
		assert.Equal(t, 1, g.N, "a whole one has")
	})

	t.Run("node staleness", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		seedNode(t, db, jobNodeRow{ID: ids.NewID(), StartedAt: base, HeartbeatAt: base})
		p := ListNodesParams{StaleAfter: time.Minute}
		nodes, err := ListNodes(atClock(ctx, base.Add(30*time.Second)), db, p)
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		assert.False(t, nodes[0].Stale, "a heartbeat 30s old is fresh")
		nodes, err = ListNodes(atClock(ctx, base.Add(2*time.Minute)), db, p)
		require.NoError(t, err)
		require.Len(t, nodes, 1)
		assert.True(t, nodes[0].Stale, "and two minutes old is stale")
	})

	t.Run("an expired lease in the running list", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := newDriver(t, db, DriverOpts{})
		_, err := Insert(atClock(ctx, base), NewClient(db), skewArgs{}, InsertOpts{})
		require.NoError(t, err)
		require.Len(t, claimOnce(t, atClock(ctx, base), d, "default"), 1)
		running, err := ListRunning(atClock(ctx, base.Add(59*time.Second)), db, ListRunningParams{})
		require.NoError(t, err)
		require.Len(t, running, 1)
		assert.False(t, running[0].LeaseExpired, "the lease runs a minute from the claim")
		running, err = ListRunning(atClock(ctx, base.Add(61*time.Second)), db, ListRunningParams{})
		require.NoError(t, err)
		require.Len(t, running, 1)
		assert.True(t, running[0].LeaseExpired)
	})
}

// TestInjectedClockStillControlsTime runs injectedClockSuite on SQLite.
func TestInjectedClockStillControlsTime(t *testing.T) {
	t.Parallel()
	injectedClockSuite(t, walFileOpener, sqliteClockDriver)
}
