package core

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// gateNow is the now of the gate tests' clocks, and gateLater the text an
// earlier release in New York stored for three hours after it, which sorts before
// gateNow's text in UTC: compared as they are, the later time looks past.
const gateLater = "2026-03-10 12:00:00-04:00"

func gateNow() time.Time { return time.Date(2026, 3, 10, 13, 0, 0, 0, time.UTC) }

// newUnconvertedDB is a database a host's migration tool built, so no Migrate has
// run on its handle, with a job due in three hours stored by an earlier release,
// "later", and one due a minute ago, "due".
func newUnconvertedDB(t testing.TB) *testDB {
	t.Helper()
	db := newBareSQLite(t)
	installTablesFromMigrations(t, db)
	for id, at := range map[string]string{"later": gateLater, "due": "2026-03-10 12:59:00+00:00"} {
		mustExec(t, db, `INSERT INTO jobs (id, created_at, updated_at, kind, queue, args, scheduled_at)
			VALUES ($1, $2, $3, 'gate.job', 'q', '{}', $4)`, id, at, at, at)
	}
	return db
}

// isTimesProbe reports whether query is the one read NormalizeRunTimestamps
// starts with: which tables hold a time to rewrite.
func isTimesProbe(query string) bool {
	return strings.Contains(query, "WHERE EXISTS (SELECT 1 FROM jobs")
}

// gateArgs is the kind of the gate tests' jobs, and gateWorker reports each run.
type gateArgs struct{}

func (gateArgs) Kind() string { return "gate.job" }

type gateWorker struct{ ran chan string }

func (*gateWorker) Kind() string { return "gate.job" }

func (w *gateWorker) Work(_ context.Context, job *Job[gateArgs]) (Result, error) {
	w.ran <- job.ID
	return Result{}, nil
}

// gateRunner is a Runner over db whose jobs report on the channel returned.
func gateRunner(t *testing.T, db Executor, logger *slog.Logger) (*Runner, chan string) {
	t.Helper()
	w := &gateWorker{ran: make(chan string, 8)}
	reg := NewRegistry()
	Register(reg, w)
	r, err := NewRunner(RunnerConfig{
		DB: db, Driver: driverForTest(t, db), Registry: reg, Queues: []string{"q"}, ClaimAnyClass: true, Concurrency: 1,
		PollInterval: time.Millisecond, MaxPollBackoff: 8 * time.Millisecond, Logger: logger,
	})
	require.NoError(t, err)
	return r, w.ran
}

// receive returns the next id from ran, failing the test after ten seconds.
func receive(t testing.TB, ran <-chan string) string {
	t.Helper()
	select {
	case id := <-ran:
		return id
	case <-time.After(10 * time.Second):
		t.Fatal("no job ran")
		return ""
	}
}

// TestRunnerConvertsBeforeItClaimsSQLite proves a process that runs only a
// Runner, on a database no Migrate touched, never runs a job early for the zone
// its time was stored in: it converts first, logging a failure and claiming
// nothing until a retry succeeds.
func TestRunnerConvertsBeforeItClaimsSQLite(t *testing.T) {
	t.Parallel()
	for _, failures := range []int64{0, 3} {
		db := newUnconvertedDB(t)
		var probes, early atomic.Int64
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			switch {
			case isTimesProbe(query):
				if probes.Add(1) <= failures {
					return errors.New("database is locked")
				}
			case strings.HasPrefix(strings.TrimSpace(query), "UPDATE jobs SET state") && probes.Load() <= failures:
				early.Add(1)
			}
			return nil
		}})
		h := &captureHandler{}
		r, ran := gateRunner(t, db, slog.New(h))
		done := make(chan error, 1)
		go func() { done <- r.Run(fixedClockCtx(gateNow())) }()

		assert.Equal(t, "due", receive(t, ran))
		// Stop, not a cancelled context, which would cut the finalize off, close
		// its connection and drop the in-memory database with it.
		r.Stop()
		require.NoError(t, <-done)
		assert.Zero(t, countRows(t, db, "job_runs WHERE job_id = $1", "later"), "a job due in three hours waits")
		assert.Equal(t, "2026-03-10 16:00:00+00:00", storedText(t, db, `SELECT CAST(scheduled_at AS TEXT) FROM jobs WHERE id = 'later'`))
		assert.Equal(t, failures+1, probes.Load())
		assert.Zero(t, early.Load(), "nothing is claimed before the conversion")
		logged := 0
		for _, rec := range h.recordsFor("jobs: poll failed") {
			if strings.Contains(rec.attrs["error"].String(), "rewrite stored times in UTC") {
				logged++
			}
		}
		assert.EqualValues(t, failures, logged)
	}
}

// TestRunnerStopsWhileItCannotConvertSQLite proves a conversion that keeps
// failing holds up neither Stop nor RunUntilIdle, which gives up as on any
// failed poll.
func TestRunnerStopsWhileItCannotConvertSQLite(t *testing.T) {
	t.Parallel()
	db := newUnconvertedDB(t)
	failed := make(chan struct{}, 64)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if !isTimesProbe(query) {
			return nil
		}
		select {
		case failed <- struct{}{}:
		default:
		}
		return errors.New("database is locked")
	}})
	quiet := slog.New(&captureHandler{})
	r, _ := gateRunner(t, db, quiet)
	require.ErrorContains(t, r.RunUntilIdle(fixedClockCtx(gateNow())), "database is locked")
	for len(failed) > 0 {
		<-failed
	}

	r, _ = gateRunner(t, db, quiet)
	done := make(chan error, 1)
	go func() { done <- r.Run(fixedClockCtx(gateNow())) }()
	<-failed
	r.Stop()
	require.NoError(t, r.Drain(context.Background()))
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Stop did not end the Runner")
	}
	assert.Zero(t, countRows(t, db, "job_runs"))
}

// TestNothingActsBeforeTheConversionSQLite proves every other call that reclaims,
// fires or prunes by a stored time converts first, and does nothing when it
// cannot.
func TestNothingActsBeforeTheConversionSQLite(t *testing.T) {
	t.Parallel()
	sched := func(t *testing.T, db Executor) *Scheduler {
		return newSchedulerCfg(t, SchedulerConfig{
			DB: db, Client: NewClient(db), Driver: driverForTest(t, db), RetentionMaxAge: time.Hour,
		})
	}
	for name, act := range map[string]func(*testing.T, context.Context, Executor) (int64, error){
		"Sweep": func(_ *testing.T, ctx context.Context, db Executor) (int64, error) {
			n, err := Sweep(ctx, db)
			return int64(n), err
		},
		"Scheduler.Sweep": func(t *testing.T, ctx context.Context, db Executor) (int64, error) {
			n, err := sched(t, db).Sweep(ctx)
			return int64(n), err
		},
		"Scheduler.Tick": func(t *testing.T, ctx context.Context, db Executor) (int64, error) {
			n, err := sched(t, db).Tick(ctx)
			return int64(n), err
		},
		"Scheduler.PruneRetention": func(t *testing.T, ctx context.Context, db Executor) (int64, error) {
			return sched(t, db).PruneRetention(ctx)
		},
		"DeleteFinishedJobs": func(_ *testing.T, ctx context.Context, db Executor) (int64, error) {
			return DeleteFinishedJobs(ctx, db, gateNow())
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := newUnconvertedDB(t)
			mustExec(t, db, `UPDATE jobs SET state = 'running', attempt = 1, lease_token = 'x', leased_until = $1 WHERE id = 'due'`, gateLater)
			mustExec(t, db, `UPDATE jobs SET state = 'succeeded', finalized_at = $1 WHERE id = 'later'`, gateLater)
			mustExec(t, db, `INSERT INTO job_periodics (id, slug, kind, interval_seconds, next_run_at, created_at, updated_at)
				VALUES ('p', 'p', 'k', 60, $1, $2, $3)`, gateLater, gateLater, gateLater)
			var down atomic.Bool
			down.Store(true)
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if down.Load() && isTimesProbe(query) {
					return errors.New("database is locked")
				}
				return nil
			}})
			ctx := fixedClockCtx(gateNow())
			n, err := act(t, ctx, db)
			require.ErrorContains(t, err, "database is locked")
			assert.Zero(t, n)
			down.Store(false)
			n, err = act(t, ctx, db)
			require.NoError(t, err)
			assert.Zero(t, n, "nothing is due, expired or old for hours yet")
			assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE state = 'running'"))
			assert.EqualValues(t, 2, countRows(t, db, "jobs"))
		})
	}
}

// TestSchedulerWaitsForTheConversionSQLite proves Run neither campaigns nor
// starts a pass until the times are converted, retries a failure until they are,
// and ends when told to while it waits.
func TestSchedulerWaitsForTheConversionSQLite(t *testing.T) {
	t.Parallel()
	db := newUnconvertedDB(t)
	var probes atomic.Int64
	var down atomic.Bool
	down.Store(true)
	failed := make(chan struct{}, 64)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if !isTimesProbe(query) {
			return nil
		}
		probes.Add(1)
		if down.Load() {
			failed <- struct{}{}
			return errors.New("database is locked")
		}
		return nil
	}})
	h := &captureHandler{}
	run := func() (context.CancelFunc, chan error) {
		s := newSchedulerCfg(t, SchedulerConfig{
			DB: db, Client: NewClient(db), Driver: driverForTest(t, db), Logger: slog.New(h), TickInterval: time.Millisecond,
		})
		ctx, cancel := context.WithCancel(fixedClockCtx(gateNow()))
		done := make(chan error, 1)
		go func() { done <- s.Run(ctx) }()
		return cancel, done
	}
	cancel, done := run()
	<-failed
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	assert.Zero(t, countRows(t, db, "job_leaders"), "it never led")

	cancel, done = run()
	defer cancel()
	<-failed
	down.Store(false)
	require.Eventually(t, func() bool { return countRows(t, db, "job_leaders") == 1 }, 10*time.Second, 5*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	assert.True(t, h.has("jobs: scheduler waiting: rewriting stored times in UTC failed"))
	assert.Contains(t, storedText(t, db, `SELECT CAST(scheduled_at AS TEXT) FROM jobs WHERE id = 'later'`), "+00:00")
}

// TestTimesAreConvertedOncePerHandleSQLite proves the runners and the Scheduler
// of a process share one reading of a database, however many wrappers of the
// handle they hold, that a Migrate counts as it, and that a transaction's work
// is not remembered: it may be rolled back.
func TestTimesAreConvertedOncePerHandleSQLite(t *testing.T) {
	t.Parallel()
	db := newUnconvertedDB(t)
	var probes atomic.Int64
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if isTimesProbe(query) {
			probes.Add(1)
		}
		return nil
	}})
	tx := beginTx(t, db)
	_, err := NormalizeRunTimestamps(context.Background(), tx)
	require.NoError(t, err)
	require.NoError(t, tx.Rollback(context.Background()))
	require.EqualValues(t, 1, probes.Swap(0))

	ctx := context.Background()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() { assert.NoError(t, ensureUTCTimes(ctx, ctx, withSQLiteTimes(db), slog.Default())) })
	}
	wg.Wait()
	assert.EqualValues(t, 1, probes.Load())

	wrap := func(conn *sql.DB) *timesGate { return timesGateOf(withSQLiteTimes(WrapSQL(conn))) }
	assert.Same(t, wrap(db.sql), wrap(db.sql), "two wrappers of one *sql.DB")
	other := newBareSQLite(t)
	assert.NotSame(t, wrap(db.sql), wrap(other.sql), "two databases")
	require.NoError(t, Migrate(t.Context(), WrapSQL(other.sql)))
	assert.True(t, wrap(other.sql).done.Load(), "Migrate converts")
}
