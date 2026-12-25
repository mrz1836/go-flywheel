package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/robfig/cron/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// defaultPeriodicIntervalSeconds is the every-minute cadence the scheduler
// tests use across the board.
const defaultPeriodicIntervalSeconds = 60

// installPeriodic seeds a JobPeriodic row directly, bypassing the checks the
// runtime's own insert applies. The scheduler reads job_periodics rows so
// this is the minimum setup needed.
func installPeriodic(t *testing.T, db Executor, slug, kind string, nextRunAt time.Time, active bool) {
	t.Helper()
	mustExec(t, db,
		`INSERT INTO job_periodics(id, slug, kind, args_template, queue, interval_seconds, next_run_at, is_active, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		ids.NewID(), slug, kind, "{}", "periodic", defaultPeriodicIntervalSeconds, nextRunAt, active,
		time.Now().UTC(), time.Now().UTC(),
	)
}

func installPeriodicCron(t *testing.T, db Executor, slug, kind, cronExpr string, nextRunAt time.Time) {
	t.Helper()
	mustExec(t, db,
		`INSERT INTO job_periodics(id, slug, kind, args_template, queue, cron_expr, next_run_at, is_active, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		ids.NewID(), slug, kind, "{}", "periodic", cronExpr, nextRunAt, true,
		time.Now().UTC(), time.Now().UTC(),
	)
}

func jobCount(t *testing.T, db Executor, kind string) int64 {
	t.Helper()
	return countRows(t, db, "jobs WHERE kind = $1", kind)
}

func TestSchedulerTickFiresIntervalAndAdvancesNextRunAt(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)

	// Anchor a fixed clock so the test is unaffected by wall-clock drift /
	// stored-text-vs-time-Time round-trip subtleties.
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	due := now.Add(-time.Minute)
	installPeriodic(t, db, "tick-interval", "test.interval", due, true)

	enqueued, err := sched.Tick(ctx)
	require.NoError(t, err)
	assert.Positive(t, enqueued, "an interval that has been due for a minute must fire at least once")
	assert.Positive(t, jobCount(t, db, "test.interval"))

	var nextRunAt time.Time
	require.NoError(t, db.QueryRow(context.Background(),
		`SELECT next_run_at FROM job_periodics WHERE slug = $1`, "tick-interval").Scan(&nextRunAt))
	assert.True(t, nextRunAt.After(now), "NextRunAt must be advanced past now after firing")
}

func TestSchedulerTickFiresCron(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)

	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	due := now.Add(-2 * time.Minute)
	installPeriodicCron(t, db, "tick-cron", "test.cron", "*/1 * * * *", due)

	enqueued, err := sched.Tick(ctx)
	require.NoError(t, err)
	assert.Positive(t, enqueued, "an every-minute cron with 2 minutes of slack must fire at least once")
	assert.Positive(t, jobCount(t, db, "test.cron"))
}

func TestSchedulerTickIdempotentOnRepeatTick(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)

	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	due := now.Add(-time.Minute)
	installPeriodic(t, db, "tick-idem", "test.idem", due, true)

	_, err := sched.Tick(ctx)
	require.NoError(t, err)
	first := jobCount(t, db, "test.idem")
	require.Positive(t, first)

	// Tick again at the same clock instant — no new job should land because
	// next_run_at advanced past now in the first tick.
	_, err = sched.Tick(ctx)
	require.NoError(t, err)
	second := jobCount(t, db, "test.idem")
	assert.Equal(t, first, second, "a repeat tick at the same clock instant must be a no-op")
}

func TestSchedulerTickSkipsInactiveDefinitions(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)

	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	due := now.Add(-time.Minute)
	installPeriodic(t, db, "tick-inactive", "test.inactive", due, false)

	enqueued, err := sched.Tick(ctx)
	require.NoError(t, err)
	assert.Zero(t, enqueued)
	assert.Zero(t, jobCount(t, db, "test.inactive"))
}

func TestSchedulerTickBackfillsAtMostBackfillCapJobs(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)

	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	// 60s interval, due-time was 1 hour ago = 60 missed buckets. The default
	// backfill cap is 10.
	due := now.Add(-time.Hour)
	installPeriodic(t, db, "tick-backfill", "test.backfill", due, true)

	enqueued, err := sched.Tick(ctx)
	require.NoError(t, err)
	assert.LessOrEqual(t, enqueued, defaultBackfillCap, "backfill is capped, not unbounded")
	assert.LessOrEqual(t, jobCount(t, db, "test.backfill"), int64(defaultBackfillCap))
}

func TestSchedulerSweepReclaimsExpiredLeases(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)

	now := time.Now().UTC()
	pastLease := now.Add(-time.Minute)
	jobID := ids.NewID()
	mustExec(t, db,
		`INSERT INTO jobs(id, kind, queue, args, priority, state, attempt, max_attempts, scheduled_at, executor_class, leased_until, tags, created_at, updated_at, metadata)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
		jobID, "test.k", "default", "{}", 100, string(StateRunning), 1, 25, now, string(AnyClass), pastLease, "[]", now, now, "{}",
	)
	mustExec(t, db,
		`INSERT INTO job_runs(id, job_id, attempt, executor_class, executor_id, started_at, outcome, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		ids.NewID(), jobID, 1, "local", "h1", now.Add(-time.Hour), string(OutcomeStarted), now.Add(-time.Hour),
	)

	reclaimed, err := sched.Sweep(clockCtx(context.Background(), clock.NewFixedClock(now)))
	require.NoError(t, err)
	assert.Equal(t, 1, reclaimed)
}

// TestSchedulerSweepFiresOnSweep proves the scheduler reports each sweep pass
// through the configured Observer, carrying the reclaimed count so sweep timing
// joins the same telemetry stream as claims and finalizes.
func TestSchedulerSweepFiresOnSweep(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	obs := &recordingObserver{}
	sched := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Observer: obs})

	now := time.Now().UTC()
	jobID := ids.NewID()
	mustExec(t, db,
		`INSERT INTO jobs(id, kind, queue, args, priority, state, attempt, max_attempts, scheduled_at, executor_class, leased_until, tags, created_at, updated_at, metadata)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)`,
		jobID, "test.k", "default", "{}", 100, string(StateRunning), 1, 25, now, string(AnyClass), now.Add(-time.Minute), "[]", now, now, "{}",
	)
	mustExec(t, db,
		`INSERT INTO job_runs(id, job_id, attempt, executor_class, executor_id, started_at, outcome, created_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
		ids.NewID(), jobID, 1, "local", "h1", now.Add(-time.Hour), string(OutcomeStarted), now.Add(-time.Hour),
	)

	reclaimed, err := sched.Sweep(clockCtx(context.Background(), clock.NewFixedClock(now)))
	require.NoError(t, err)
	require.Equal(t, 1, reclaimed)

	sweeps := obs.snapshotSweeps()
	require.Len(t, sweeps, 1, "one pass fires exactly one OnSweep")
	assert.Equal(t, 1, sweeps[0].Reclaimed, "the event carries the reclaimed count")
}

// --- logMaintenanceError: suppress the shutdown, log the rest ----------------

// TestLogMaintenanceErrorSuppressesShutdownErrors proves a cancellation or
// deadline — what a clean drain looks like from inside a maintenance activity —
// is swallowed, while any other failure is logged. Without this every ordinary
// shutdown would gain an error line the unbounded implementation never produced.
func TestLogMaintenanceErrorSuppressesShutdownErrors(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)
	h := &captureHandler{}
	sched.logger = slog.New(h)
	ctx := context.Background()

	sched.logMaintenanceError(ctx, "jobs: suppressed cancel", context.Canceled)
	sched.logMaintenanceError(ctx, "jobs: suppressed deadline", context.DeadlineExceeded)
	sched.logMaintenanceError(ctx, "jobs: suppressed wrapped", fmt.Errorf("sweep: %w", context.Canceled))
	assert.Empty(t, h.messages, "a cancelled or deadline-exceeded maintenance error is not logged")

	sched.logMaintenanceError(ctx, "jobs: suppressed join",
		errors.Join(fmt.Errorf("enqueue: %w", context.Canceled), context.DeadlineExceeded))
	assert.Empty(t, h.messages, "nor is a join of nothing else")
	sched.logMaintenanceError(ctx, "jobs: joined failure",
		fmt.Errorf("tick: %w", errors.Join(errors.New("connection reset"), context.DeadlineExceeded)))
	require.Len(t, h.recordsFor("jobs: joined failure"), 1, "one real failure among them is logged")
	assert.Contains(t, h.recordsFor("jobs: joined failure")[0].attrs["error"].String(), "connection reset")

	sched.logMaintenanceError(ctx, "jobs: real failure", errors.New("disk full"))
	require.Len(t, h.recordsFor("jobs: real failure"), 1, "a genuine failure is logged")
	assert.Equal(t, "disk full", h.recordsFor("jobs: real failure")[0].attrs["error"].String())
}

// --- intervalBuckets / cronBuckets: bounded allocation, exact buckets --------

// TestIntervalBucketsGuardsAndBounds pins the closed-form skip-ahead: a
// non-positive interval and a start after now do no work, a normal run returns
// exactly the missed fires and the next, and a run past the cap keeps only the
// most recent limit while still reporting the true next fire.
func TestIntervalBucketsGuardsAndBounds(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Minute) }

	t.Run("non-positive interval does no work", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 0, at(60), 5)
		assert.Empty(t, buckets, "a zero interval has no valid schedule and cannot loop")
		assert.Equal(t, t0, next)
	})
	t.Run("start after now has no missed fire", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(at(60), 60, t0, 5)
		assert.Empty(t, buckets)
		assert.Equal(t, at(60), next, "the first fire is start itself, still in the future")
	})
	t.Run("under the cap returns every missed fire", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 60, at(3), 10)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
		assert.Equal(t, at(4), next, "the next fire is strictly after now")
	})
	t.Run("past the cap keeps only the most recent limit", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 60, at(60), 10)
		require.Len(t, buckets, 10, "allocation is bounded by limit, not the 61-fire history")
		assert.Equal(t, at(51), buckets[0], "the oldest kept fire is now-limit+1")
		assert.Equal(t, at(60), buckets[9], "the newest kept fire is the one at now")
		assert.Equal(t, at(61), next)
	})
	t.Run("a non-positive limit is unbounded", func(t *testing.T) {
		t.Parallel()
		buckets, next := intervalBuckets(t0, 60, at(3), 0)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
		assert.Equal(t, at(4), next)
	})
	t.Run("a start's fraction of a second and its zone are kept", func(t *testing.T) {
		t.Parallel()
		zone := time.FixedZone("ahead", 3600)
		later := func(n int) time.Time { return at(n).Add(500 * time.Millisecond).In(zone) }
		buckets, next := intervalBuckets(later(0), 60, at(2).Add(200*time.Millisecond), 10)
		assert.Equal(t, []time.Time{later(0), later(1)}, buckets, "the third is due 300ms after now")
		assert.Equal(t, later(2), next)
	})
}

// TestCronBucketsRingBufferBounds pins the ring-buffer cap: the unbounded branch
// returns every missed fire, a capped run keeps only the most recent limit in
// order, and a malformed expression is surfaced.
func TestCronBucketsRingBufferBounds(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	at := func(n int) time.Time { return t0.Add(time.Duration(n) * time.Minute) }

	t.Run("a non-positive limit returns every fire", func(t *testing.T) {
		t.Parallel()
		buckets, next, err := cronBuckets(context.Background(), "* * * * *", t0, at(3), 0)
		require.NoError(t, err)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
		assert.Equal(t, at(4), next)
	})
	t.Run("a cap keeps only the most recent limit, in order", func(t *testing.T) {
		t.Parallel()
		buckets, next, err := cronBuckets(context.Background(), "* * * * *", t0, at(3), 2)
		require.NoError(t, err)
		assert.Equal(t, []time.Time{at(2), at(3)}, buckets, "the two most recent fires, oldest first")
		assert.Equal(t, at(4), next, "next is the true next fire, not one the ring dropped")
	})
	t.Run("a limit above the fire count returns them all", func(t *testing.T) {
		t.Parallel()
		buckets, _, err := cronBuckets(context.Background(), "* * * * *", t0, at(3), 10)
		require.NoError(t, err)
		assert.Equal(t, []time.Time{t0, at(1), at(2), at(3)}, buckets)
	})
	t.Run("a malformed expression is surfaced", func(t *testing.T) {
		t.Parallel()
		_, parseErr := cron.ParseStandard("not a cron")
		require.Error(t, parseErr)
		_, _, err := cronBuckets(context.Background(), "not a cron", t0, at(3), 10)
		require.EqualError(t, err, `jobs: parse cron "not a cron": `+parseErr.Error())
	})
}

// neverFires are crons that parse and match no time, 30 February: one that names a
// wall-clock time, and one that runs in every hour. The second names a zone because
// a schedule that took the zero time for a fire would move it by the zone's offset,
// and UTC has none to show it.
var neverFires = []string{"0 0 30 2 *", "CRON_TZ=America/New_York 0 * 30 2 *"} //nolint:gochecknoglobals // read-only

// TestTickReportsACronThatNeverFires proves a stored cron that matches no time
// fails its own fire and nothing else: the tick returns, with an error naming
// the expression, and the definition beside it still fires. Release after
// release accepted such a cron on an existing schedule, so a database can hold
// one.
func TestTickReportsACronThatNeverFires(t *testing.T) {
	t.Parallel()
	for _, expr := range neverFires {
		t.Run(expr, func(t *testing.T) {
			t.Parallel()
			tickReportsNeverFires(t, expr)
		})
	}
}

// tickReportsNeverFires is TestTickReportsACronThatNeverFires for expr.
func tickReportsNeverFires(t *testing.T, expr string) {
	t.Helper()
	want := `jobs: cron "` + expr + `" matches no time within five years`
	for _, limit := range []int{0, 10} {
		// A walk from the cursor, and one that looks back from now.
		for _, late := range []time.Duration{time.Hour, 48 * time.Hour} {
			requireReturns(t, func() {
				start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
				_, _, err := cronBuckets(context.Background(), expr, start, start.Add(late), limit)
				assert.EqualError(t, err, want)
			})
		}
	}

	db := newDB(t)
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	ctx := fixedClockCtx(now)
	for _, slug := range []string{"broken", "healthy"} {
		require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: slug, Kind: "k", Cron: "* * * * *", Active: true}))
	}
	mustExec(t, db, `UPDATE job_periodics SET cron_expr = $1, next_run_at = $2 WHERE slug = 'broken'`, expr, time.Time{})
	sched := newScheduler(t, db)
	requireReturns(t, func() {
		n, err := sched.Tick(fixedClockCtx(now.Add(time.Minute)))
		assert.ErrorContains(t, err, expr)
		assert.Equal(t, 1, n, "the healthy definition fires")
	})
}

// TestCronBucketsIsCheapFromAnyCursor proves a cursor however old costs the
// fires it returns and not the ones since it: a minutely schedule idle for four
// centuries lists its last ten at once, exactly as a walk from a recent cursor
// does, a sparse one still reaches back for its few, and a walk stops when its
// context ends.
func TestCronBucketsIsCheapFromAnyCursor(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	now := time.Date(2026, 3, 8, 12, 0, 30, 0, time.UTC)
	ancient := time.Date(1626, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, expr := range []string{"* * * * *", "@every 1m", "0 9 * * 1", "30 1 * * *", "CRON_TZ=America/New_York 30 1 * * *"} {
		requireReturns(t, func() {
			got, next, err := cronBuckets(ctx, expr, ancient, now, 10)
			if !assert.NoError(t, err) || !assert.Len(t, got, 10, expr) {
				return
			}
			want, wantNext, err := cronBuckets(ctx, expr, got[0], now, 0)
			assert.NoError(t, err)
			assert.Equal(t, want, got, expr)
			assert.Equal(t, wantNext, next, expr)
			assert.False(t, got[9].After(now))
			assert.True(t, next.After(now))
		})
	}
	got, _, err := cronBuckets(ctx, "0 0 29 2 *", now.AddDate(-9, 0, 0), now, 10)
	require.NoError(t, err)
	assert.Equal(t, []time.Time{
		now.AddDate(-9, 0, 0), time.Date(2020, 2, 29, 0, 0, 0, 0, time.UTC), time.Date(2024, 2, 29, 0, 0, 0, 0, time.UTC),
	}, got, "the cursor itself is a fire, then each one since")

	requireReturns(t, func() {
		got, next, err := cronBuckets(ctx, "0 0 1 1 *", ancient, now, 1000)
		assert.NoError(t, err)
		assert.Len(t, got, 401, "every New Year since the cursor, which are fewer than the limit")
		assert.Equal(t, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), next)
	})

	// An interval counts from its cursor, however few of the missed fires are kept.
	first := time.Date(2026, 3, 7, 0, 0, 30, 0, time.UTC)
	got, next, err := cronBuckets(ctx, "@every 1m", first, now.Add(15*time.Second), 10)
	require.NoError(t, err)
	want := make([]time.Time, 10)
	for i := range want {
		want[i] = now.Add(time.Duration(i-9) * time.Minute)
	}
	assert.Equal(t, want, got, "the last ten, each at the cursor's :30")
	assert.Equal(t, now.Add(time.Minute), next)

	ended, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = cronBuckets(ended, "* * * * *", now.Add(-time.Hour), now, 10)
	require.ErrorIs(t, err, context.Canceled)
	require.EqualError(t, err, "jobs: context canceled")
}

// TestTickRestartsAScheduleWithNoCursor proves a zero next_run_at beside a valid
// schedule, what a cron that matched no time once left behind, is a schedule
// that never computed a fire: the tick fires nothing for it, sets its next fire
// after now, and a resume does the same.
func TestTickRestartsAScheduleWithNoCursor(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := time.Date(2026, 1, 1, 12, 0, 30, 0, time.UTC)
	ctx := fixedClockCtx(now)
	want := map[string]time.Time{
		"cron": time.Date(2026, 1, 1, 12, 1, 0, 0, time.UTC), "every": now.Add(time.Hour),
	}
	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "cron", Kind: "k", Cron: "* * * * *", Active: true}))
	require.NoError(t, UpsertPeriodic(ctx, db, PeriodicSpec{Slug: "every", Kind: "k", Every: time.Hour, Active: true}))
	forget := func() { mustExec(t, db, `UPDATE job_periodics SET next_run_at = $1`, time.Time{}) }
	forget()
	requireReturns(t, func() {
		n, err := newScheduler(t, db).Tick(ctx)
		assert.NoError(t, err)
		assert.Zero(t, n)
	})
	for slug, at := range want {
		assert.True(t, mustPeriodic(t, db, slug).NextRunAt.Equal(at), "%s: %s", slug, mustPeriodic(t, db, slug).NextRunAt)
	}
	forget()
	for slug, at := range want {
		next, err := SkipMissedFires(ctx, db, slug)
		require.NoError(t, err)
		assert.True(t, next.Equal(at), "%s: %s", slug, next)
	}
}

// requireReturns runs fn and fails the test if it has not returned within ten
// seconds, so a loop that never ends fails its test and not the whole package.
func requireReturns(t *testing.T, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("did not return")
	}
}

// TestTickOnceAndSweepOnceLogErrors proves the maintenance-activity wrappers log a
// failure and carry on rather than propagating it, so a transient fault does not
// stop the scheduler loop.
func TestTickOnceAndSweepOnceLogErrors(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	sched := newScheduler(t, db)
	h := &captureHandler{}
	sched.logger = slog.New(h)
	closeDB(t, db)
	ctx := context.Background()

	sched.tickOnce(ctx)
	assert.True(t, h.has("jobs: periodic tick failed"), "a failed tick is logged, not propagated")

	sched.sweepOnce(ctx)
	assert.True(t, h.has("jobs: lease sweep failed"), "a failed sweep is logged, not propagated")
}
