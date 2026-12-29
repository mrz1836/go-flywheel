package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// busyRetryMessage is the warning of a write that is tried again.
const busyRetryMessage = "jobs: database is busy; trying the write again"

// busyArgs is the job these tests run.
type busyArgs struct{}

func (busyArgs) Kind() string { return "test.busy" }

// busyFile is a SQLite file with a runner's pool on it, and a handle of its own
// that takes the file as another process does. Its connections wait a second for
// the file. The tests run in a bubble, where the waiting takes no time: the file is a
// playedFile.
type busyFile struct {
	db       *testDB
	other    *testDB
	logs     *captureHandler
	observer *recordingObserver
	calls    atomic.Int64
}

func openBusyFile(t *testing.T) *busyFile {
	t.Helper()
	return openBusyFileWaiting(t, time.Second)
}

// openBusyFileWaiting is openBusyFile whose connections wait for the file for wait.
func openBusyFileWaiting(t *testing.T, wait time.Duration) *busyFile {
	t.Helper()
	file := newPlayedFile(t, wait)
	db, _ := file.open(t)
	other, _ := file.open(t)
	return newBusyFile(t, db, other)
}

// newBusyFile is the busyFile of two handles on one file.
func newBusyFile(t *testing.T, db, other *sql.DB) *busyFile {
	t.Helper()
	f := &busyFile{db: newTestDB(db), other: newTestDB(other), logs: &captureHandler{}, observer: &recordingObserver{}}
	require.NoError(t, Migrate(t.Context(), f.db))
	return f
}

// take holds the file, once other statements in it have run, for d.
func (f *busyFile) take(t *testing.T, d time.Duration, statements ...func(tx Executor)) {
	t.Helper()
	tx := beginTx(t, f.other)
	for _, run := range statements {
		run(tx)
	}
	time.AfterFunc(d, func() { _ = tx.Commit(context.Background()) })
}

// takeBefore holds the file for d the first time a statement that begins with
// prefix is about to run on the runner's pool.
func (f *busyFile) takeBefore(t *testing.T, prefix string, d time.Duration) {
	t.Helper()
	var taken atomic.Bool
	hookStatements(t, f.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(normalizeSQL(query), prefix) && !taken.Swap(true) {
			f.take(t, d)
		}
		return nil
	}})
}

// runner builds a runner over the file whose jobs do work, and counts its calls.
func (f *busyFile) runner(
	t *testing.T, work func(ctx context.Context, job *Job[busyArgs]) (Result, error), mutators ...func(*RunnerConfig),
) *Runner {
	t.Helper()
	reg := NewRegistry()
	RegisterFunc(reg, func(ctx context.Context, job *Job[busyArgs]) (Result, error) {
		f.calls.Add(1)
		return work(ctx, job)
	})
	return rwRunner(t, f.db, reg, append([]func(*RunnerConfig){func(cfg *RunnerConfig) {
		cfg.Logger, cfg.Observer = slog.New(f.logs), f.observer
		cfg.PollInterval, cfg.MaxPollBackoff = 100*time.Millisecond, 100*time.Millisecond
	}}, mutators...)...)
}

// drain runs r until nothing is left to do, or for a minute: a job that was left
// running would keep it for ever.
func drain(t *testing.T, r *Runner) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	return r.RunUntilIdle(ctx)
}

// insert enqueues one job.
func (f *busyFile) insert(t *testing.T) string {
	t.Helper()
	id, err := Insert(t.Context(), NewClient(f.db), busyArgs{}, InsertOpts{})
	require.NoError(t, err)
	return id
}

// requireOneRun asserts the job has one attempt, which ended with outcome.
func (f *busyFile) requireOneRun(t *testing.T, id string, state JobState, outcome RunOutcome) JobRunView {
	t.Helper()
	assert.Equal(t, string(state), jobState(t, f.db, id))
	runs, err := ListRuns(t.Context(), f.db, id, ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1)
	assert.Equal(t, string(outcome), runs[0].Outcome)
	return runs[0]
}

// leaseOf sets a runner's lease.
func leaseOf(d time.Duration) func(*RunnerConfig) {
	return func(cfg *RunnerConfig) { cfg.LeaseDuration = d }
}

func doNothing(context.Context, *Job[busyArgs]) (Result, error) { return Result{}, nil }

// TestRenewalStampsAfterItsWait proves a renewal that waited for the file, longer
// than the lease it extends, stores a lease that starts when it got it: a sweep
// with no grace finds no healthy job expired. The callback reports what was stored.
func TestRenewalStampsAfterItsWait(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const lease, hold = 2 * time.Second, 4 * time.Second
		f := openBusyFile(t)
		id := f.insert(t)
		entered, release := make(chan struct{}), make(chan struct{})
		var renewals []LeaseRenewal
		r := f.runner(t, func(_ context.Context, job *Job[busyArgs]) (Result, error) {
			if job.Attempt == 1 {
				close(entered)
				<-release
			}
			return Result{}, nil
		}, leaseOf(lease), func(cfg *RunnerConfig) {
			cfg.HeartbeatInterval = lease / 4
			cfg.OnLeaseRenewed = func(_ context.Context, ev LeaseRenewal) error {
				renewals = append(renewals, ev)
				stored := leasedUntil(t, f.db, id)
				assert.True(t, stored.Equal(ev.ExpiresAt), "reported %s, stored %s", ev.ExpiresAt, stored)
				return nil
			}
		})
		done := make(chan error, 1)
		go func() { done <- drain(t, r) }()
		<-entered

		tx := beginTx(t, f.db)
		sweeping, stop := context.WithCancel(t.Context())
		var sweeps sync.WaitGroup
		var reclaimed atomic.Int64
		sweeps.Go(func() {
			for sweeping.Err() == nil {
				n, err := noGraceSQLiteDriver(f.db).Sweep(t.Context(), time.Now())
				assert.NoError(t, err)
				reclaimed.Add(int64(n))
				time.Sleep(lease / 20)
			}
		})
		time.Sleep(hold)
		waited := time.Now()
		require.NoError(t, tx.Commit(t.Context()))
		time.Sleep(lease)
		stop()
		sweeps.Wait()
		close(release)
		require.NoError(t, <-done)

		assert.Zero(t, reclaimed.Load(), "a healthy job was swept")
		f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
		require.NotEmpty(t, renewals)
		assert.False(t, renewals[0].RenewedAt.Before(waited), "stamped at %s, before the wait ended at %s", renewals[0].RenewedAt, waited)
		assert.Equal(t, lease, renewals[0].ExpiresAt.Sub(renewals[0].RenewedAt))
	})
}

// TestFinalizeRetriesABusyFile proves a finished job whose result met a file
// another process held, for longer than its connection waits, is recorded once the
// file is free: no worker runs again.
func TestFinalizeRetriesABusyFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		const jobs = 4
		var ids []string
		for range jobs {
			ids = append(ids, f.insert(t))
		}
		var atOnce sync.WaitGroup
		atOnce.Add(jobs)
		var last atomic.Int64
		held := make(chan struct{})
		require.NoError(t, drain(t, f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
			atOnce.Done()
			atOnce.Wait()
			if last.Add(1) == jobs {
				f.take(t, 3500*time.Millisecond)
				close(held)
			}
			<-held
			return Result{}, nil
		}, func(cfg *RunnerConfig) { cfg.Concurrency = jobs })))

		assert.EqualValues(t, jobs, f.calls.Load(), "each worker ran once")
		for _, id := range ids {
			f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
		}
		assert.Len(t, f.observer.finishes, jobs)
		warned := map[string]int{}
		for _, rec := range f.logs.recordsFor(busyRetryMessage) {
			assert.Equal(t, slog.LevelWarn, rec.level)
			assert.Equal(t, "finalize", rec.attrs["write"].String())
			assert.Equal(t, "test.busy", rec.attrs["kind"].String())
			assert.EqualValues(t, 1, rec.attrs["attempt"].Int64())
			assert.NotEmpty(t, rec.attrs["run_id"].String())
			assert.Contains(t, rec.attrs["error"].String(), "database is locked")
			warned[rec.attrs["job_id"].String()]++
		}
		assert.NotEmpty(t, warned)
		for id, n := range warned {
			assert.Equal(t, 1, n, "job %s warned once, at its first failure", id)
		}
	})
}

// TestFinalizeRetriesAFileThatIsReallyHeld is TestFinalizeRetriesABusyFile in real
// time, against SQLite's own lock: the file is let go once a finalize has met it.
func TestFinalizeRetriesAFileThatIsReallyHeld(t *testing.T) {
	t.Parallel()
	dsn := fileDSN(t, "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(50)")
	f := newBusyFile(t, openTestDB(t, "sqlite", dsn).sql, openTestDB(t, "sqlite", dsn).sql)
	id := f.insert(t)
	r := f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
		tx := beginTx(t, f.other)
		go func() {
			for len(f.logs.recordsFor(busyRetryMessage)) == 0 && t.Context().Err() == nil {
				time.Sleep(time.Millisecond)
			}
			assert.NoError(t, tx.Commit(context.Background()))
		}()
		return Result{}, nil
	})
	require.NoError(t, drain(t, r))

	assert.EqualValues(t, 1, f.calls.Load(), "the worker ran once")
	f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
	assert.Len(t, f.observer.finishes, 1)
	require.Len(t, f.logs.recordsFor(busyRetryMessage), 1)
	assert.Equal(t, "finalize", f.logs.recordsFor(busyRetryMessage)[0].attrs["write"].String())
}

// TestFinalizeGivesUpAfterALease proves a runner whose file stays busy gives a
// finished job up one lease after the first failure, with the error, which lets a
// drain end, and that the sweep then recovers the job.
func TestFinalizeGivesUpAfterALease(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const lease = 6 * time.Second
		f := openBusyFile(t)
		id := f.insert(t)
		var finished time.Time
		r := f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
			f.take(t, time.Minute)
			finished = time.Now()
			return Result{}, nil
		}, leaseOf(lease))
		done := make(chan error, 1)
		go func() { done <- drain(t, r) }()
		time.Sleep(2 * time.Second)
		require.EqualValues(t, 1, f.calls.Load())
		require.NoError(t, r.Drain(t.Context()), "the drain ends when the retry does")
		took := time.Since(finished)
		requireBusy(t, <-done)
		assert.GreaterOrEqual(t, took, lease, "it went on for a lease")
		assert.Less(t, took, 2*lease, "and little longer")
		assert.EqualValues(t, 1, f.calls.Load())
		assert.Len(t, f.logs.recordsFor(busyRetryMessage), 1)
		assert.Empty(t, f.observer.finishes, "nothing was recorded, so nothing is reported")

		time.Sleep(time.Minute)
		f.requireOneRun(t, id, StateRunning, OutcomeStarted)
		n, err := noGraceSQLiteDriver(f.db).Sweep(t.Context(), time.Now())
		require.NoError(t, err)
		assert.Equal(t, 1, n, "the sweep recovers it")
	})
}

// TestClaimLostWhileAFinalizeIsRetried proves a claim that is taken away while the
// result waits for the file is reported once, as superseded: the retry finds the
// fence closed and writes no second outcome, and no renewal reports it as well.
func TestClaimLostWhileAFinalizeIsRetried(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		r := f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
			f.take(t, 3500*time.Millisecond, func(tx Executor) {
				assert.NoError(t, CancelJob(t.Context(), tx, id))
			})
			return Result{}, nil
		}, func(cfg *RunnerConfig) { cfg.HeartbeatInterval = 100 * time.Millisecond })
		require.NoError(t, drain(t, r))

		assert.EqualValues(t, 1, f.calls.Load())
		assert.Len(t, f.observer.supersedes, 1)
		assert.Empty(t, f.observer.finishes)
		run := f.requireOneRun(t, id, StateCancelled, OutcomeSuccess)
		assert.True(t, run.Superseded)
		assert.EqualValues(t, 1, countRows(t, f.db, "job_run_finishes WHERE run_id = $1", run.ID))
		assert.Empty(t, f.logs.recordsFor(claimLostMessage), "the finalize reports it")
	})
}

// claimLostMessage is the warning of a renewal that finds its claim gone.
const claimLostMessage = "jobs: lease claim lost; this attempt's result will be discarded"

// renewAfterFinalizeDriver holds the attempt's finalize until a renewal waits
// behind it, and that renewal until the finalize has committed.
type renewAfterFinalizeDriver struct {
	Driver

	waiting, finalized chan struct{}
	once               sync.Once
}

func (d *renewAfterFinalizeDriver) RenewLease(ctx context.Context, jobID, token string, until time.Time) (bool, error) {
	d.once.Do(func() { close(d.waiting) })
	<-d.finalized
	return d.Driver.RenewLease(ctx, jobID, token, until)
}

func (d *renewAfterFinalizeDriver) Finalize(
	ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
) (FinalizeOutcome, error) {
	<-d.waiting
	defer close(d.finalized)
	return d.Driver.Finalize(ctx, raw, runID, result, workErr, finishedAt)
}

// TestNoLostClaimWarningAfterOwnFinalize proves a renewal that waited behind its
// own attempt's finalize, and finds the claim gone, reports no lost claim and
// cancels nothing: the result was stored.
func TestNoLostClaimWarningAfterOwnFinalize(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		var workCtx context.Context
		r := f.runner(t, func(ctx context.Context, _ *Job[busyArgs]) (Result, error) {
			workCtx = ctx
			return Result{}, nil
		}, func(cfg *RunnerConfig) {
			cfg.Driver = &renewAfterFinalizeDriver{Driver: cfg.Driver, waiting: make(chan struct{}), finalized: make(chan struct{})}
			cfg.CooperativeCancel, cfg.CancelOnLostClaim = true, true
		})
		require.NoError(t, drain(t, r))

		f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
		assert.Len(t, f.observer.finishes, 1)
		assert.Empty(t, f.logs.recordsFor(claimLostMessage))
		require.NotErrorIs(t, context.Cause(workCtx), ErrClaimLost, "nothing cancelled the worker's context")
	})
}

// TestRunStubRetriesABusyFile proves an attempt whose run stub met a busy file
// starts once the file is free, at that time.
func TestRunStubRetriesABusyFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		began := time.Now()
		f.takeBefore(t, "INSERT INTO job_runs", 2500*time.Millisecond)
		require.NoError(t, drain(t, f.runner(t, doNothing)))

		assert.EqualValues(t, 1, f.calls.Load())
		run := f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
		assert.Greater(t, run.StartedAt.Sub(began), 2*time.Second, "it started when it could")
		require.Len(t, f.observer.starts, 1)
		require.Len(t, f.logs.recordsFor(busyRetryMessage), 1)
		assert.Equal(t, "run stub", f.logs.recordsFor(busyRetryMessage)[0].attrs["write"].String())
	})
}

// TestRunStubGivesUpWithinTheLease proves a run stub is given up a third of the
// lease after the claim, before the job could be anyone else's, and when its context
// ends, a short while after the run's. Nothing has run.
func TestRunStubGivesUpWithinTheLease(t *testing.T) {
	t.Parallel()
	const lease = 12 * time.Second
	t.Run("a third of the lease", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := openBusyFile(t)
			f.insert(t)
			f.takeBefore(t, "INSERT INTO job_runs", time.Minute)
			began := time.Now()
			requireBusy(t, drain(t, f.runner(t, doNothing, leaseOf(lease))))
			assert.GreaterOrEqual(t, time.Since(began), lease/3)
			assert.Less(t, time.Since(began), lease/2)
			assert.Zero(t, f.calls.Load())
			assert.Empty(t, f.observer.starts)
		})
	})
	// The statements around a claim have a short while after the end of the run.
	const long, ended = time.Minute, 1500 * time.Millisecond
	t.Run("its context ends", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := openBusyFile(t)
			f.insert(t)
			f.takeBefore(t, "INSERT INTO job_runs", time.Hour)
			ctx, cancel := context.WithTimeout(t.Context(), ended)
			defer cancel()
			began := time.Now()
			require.ErrorIs(t, f.runner(t, doNothing, leaseOf(long)).RunUntilIdle(ctx), context.DeadlineExceeded)
			assert.GreaterOrEqual(t, time.Since(began), ended+claimGrace)
			assert.Less(t, time.Since(began), ended+claimGrace+2*time.Second, "long before a third of the lease")
			assert.Zero(t, f.calls.Load())
			assert.Empty(t, f.observer.finishes, "nothing was recorded, so nothing is reported")
			assert.Len(t, f.logs.recordsFor(busyRetryMessage), 1, "it was being tried again")
		})
	})
	t.Run("the file is free before that", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			f := openBusyFile(t)
			id := f.insert(t)
			f.takeBefore(t, "INSERT INTO job_runs", ended+claimGrace/2)
			ctx, cancel := context.WithTimeout(t.Context(), ended)
			defer cancel()
			require.ErrorIs(t, f.runner(t, doNothing, leaseOf(long)).RunUntilIdle(ctx), context.DeadlineExceeded)
			assert.Zero(t, f.calls.Load(), "the run is over, so no worker starts")
			f.requireOneRun(t, id, StateAvailable, OutcomeInterrupted)
			assert.Empty(t, f.observer.starts)
			assert.Len(t, f.observer.finishes, 1)
		})
	})
}

// TestStepRunnerTriesABusyWriteOnce proves an attempt run on its caller's
// goroutine doesn't wait for a file that only the caller could free.
func TestStepRunnerTriesABusyWriteOnce(t *testing.T) {
	t.Parallel()
	for name, step := range map[string]func(ctx context.Context, r *Runner, id string) error{
		"StepRunner": func(ctx context.Context, r *Runner, _ string) error {
			_, _, err := StepRunner(ctx, r)
			return err
		},
		"StepRunnerJob": func(ctx context.Context, r *Runner, id string) error {
			_, err := StepRunnerJob(ctx, r, id)
			return err
		},
	} {
		for _, write := range []string{"run stub", "finalize"} {
			t.Run(name+", "+write, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					f := openBusyFile(t)
					id := f.insert(t)
					if write == "run stub" {
						f.takeBefore(t, "INSERT INTO job_runs", time.Minute)
					}
					r := f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
						f.take(t, time.Minute)
						return Result{}, nil
					})
					began := time.Now()
					requireBusy(t, step(t.Context(), r, id))
					assert.Equal(t, time.Second, time.Since(began).Truncate(100*time.Millisecond), "one wait for the file")
					assert.Empty(t, f.logs.recordsFor(busyRetryMessage))
				})
			})
		}
	}
}

// TestRefusedResultAndABusyFile proves a result the finalize refuses is still
// settled when the file is busy before the refusal and again after it: the job is
// discarded for the refusal, and its worker ran once.
func TestRefusedResultAndABusyFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		var refused, again atomic.Bool
		hookStatements(t, f.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			switch {
			case query == "ROLLBACK" && f.calls.Load() == 1:
				refused.Store(true)
			case query == "BEGIN" && refused.Load() && !again.Swap(true):
				// The next round is about to begin, and finds the file taken again.
				f.take(t, 1500*time.Millisecond)
			}
			return nil
		}})
		r := f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
			f.take(t, 1500*time.Millisecond)
			return Result{Output: func() {}}, nil
		})
		require.NoError(t, drain(t, r))

		assert.True(t, again.Load())
		assert.Len(t, f.logs.recordsFor(busyRetryMessage), 2, "each round waited for the file")
		assert.EqualValues(t, 1, f.calls.Load())
		run := f.requireOneRun(t, id, StateDiscarded, OutcomeError)
		require.NotNil(t, run.Error)
		assert.Contains(t, *run.Error, "output")
		assert.Len(t, f.observer.finishes, 1)
	})
}

// TestConfirmingACompletionRetriesABusyFile proves the read that finds out whether
// a worker's own transaction committed is tried again too: given up, the job would
// be reported by nobody.
func TestConfirmingACompletionRetriesABusyFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		var reads atomic.Int64
		hookStatements(t, f.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if query == completedRunSQL && reads.Add(1) <= 2 {
				return sqliteErr(sqliteBusy)
			}
			return nil
		}})
		r := f.runner(t, func(ctx context.Context, job *Job[busyArgs]) (Result, error) {
			tx, err := f.db.Begin(ctx)
			if err != nil {
				return Result{}, err
			}
			return Result{}, errors.Join(CompleteTx(ctx, tx, job, Result{}), tx.Commit(ctx))
		})
		require.NoError(t, drain(t, r))

		assert.EqualValues(t, 3, reads.Load())
		assert.EqualValues(t, 1, f.calls.Load())
		f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
		assert.Len(t, f.observer.finishes, 1)
		assert.Empty(t, f.observer.supersedes)
		require.Len(t, f.logs.recordsFor(busyRetryMessage), 1)
		assert.Equal(t, "completion check", f.logs.recordsFor(busyRetryMessage)[0].attrs["write"].String())
	})
}

// TestRunnerOnAConnectionFinishesBesideItsHeartbeat proves a runner over one
// connection records a job whose finalize meets its own renewal's transaction: it
// waits for that one, and the job is not run again.
func TestRunnerOnAConnectionFinishesBesideItsHeartbeat(t *testing.T) {
	t.Parallel()
	db, faults := openFaults(t, fileDSN(t, walSettings))
	require.NoError(t, Migrate(t.Context(), WrapSQL(db)))
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	ex := WrapSQL(conn, WithDialect(DialectSQLite))
	_, err = Insert(t.Context(), NewClient(ex), busyArgs{}, InsertOpts{})
	require.NoError(t, err)

	renewing := make(chan struct{})
	var once sync.Once
	faults.before(func(_ int, query string) error {
		if strings.HasPrefix(query, "UPDATE jobs SET leased_until") {
			once.Do(func() {
				close(renewing)
				time.Sleep(50 * time.Millisecond)
			})
		}
		return nil
	})
	var calls atomic.Int64
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[busyArgs]) (Result, error) {
		calls.Add(1)
		<-renewing
		return Result{}, nil
	})
	r := rwRunner(t, ex, reg, func(cfg *RunnerConfig) { cfg.HeartbeatInterval = 5 * time.Millisecond })
	require.NoError(t, drain(t, r))
	assert.EqualValues(t, 1, calls.Load())
	assert.EqualValues(t, 1, countRows(t, WrapSQL(db), "job_runs WHERE outcome = 'success' AND superseded = 0"))
}

// TestFinalizeThatWaitedIsInTheFeed proves a finish whose finalize waited for the
// file, for longer than the finish feed holds back, is not passed over by a reader
// that polled meanwhile: it is stamped when it is written. The job and its run agree on
// it, the attempt's duration is still the worker's, and a retry's
// delay counts from it.
func TestFinalizeThatWaitedIsInTheFeed(t *testing.T) {
	t.Parallel()
	for name, work := range map[string]error{"a success": nil, "a retry": errors.New("not yet")} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				const hold = 2 * DefaultFeedSettle
				f := openBusyFile(t)
				id := f.insert(t)
				worked := make(chan time.Time, 1)
				r := f.runner(t, func(_ context.Context, job *Job[busyArgs]) (Result, error) {
					if job.Attempt == 1 {
						time.Sleep(time.Second)
						f.take(t, hold)
						worked <- time.Now()
						return Result{}, work
					}
					return Result{}, nil
				}, func(cfg *RunnerConfig) {
					cfg.RetryBackoffBase, cfg.MaxRetryBackoff = time.Hour, time.Hour
				})
				done := make(chan error, 1)
				go func() { done <- r.Run(t.Context()) }()
				returned := <-worked

				// A console polls on, past the moment the worker returned.
				time.Sleep(hold - time.Second)
				first, err := ListRunFinishes(t.Context(), f.other, ListRunFinishesParams{})
				require.NoError(t, err)
				require.Empty(t, first.Finishes)
				require.True(t, first.Horizon.After(returned))
				time.Sleep(2*DefaultFeedSettle + time.Second)
				next, err := ListRunFinishes(t.Context(), f.other, ListRunFinishesParams{After: first.NextCursor})
				require.NoError(t, err)
				require.Len(t, next.Finishes, 1, "the finish was passed over")
				r.Stop()
				require.NoError(t, <-done)

				finish := next.Finishes[0]
				run := loadRun(t, f.db, finish.RunID)
				require.NotNil(t, run.FinishedAt)
				assert.True(t, run.FinishedAt.Equal(finish.FinishedAt))
				assert.GreaterOrEqual(t, run.FinishedAt.Sub(returned), hold)
				require.NotNil(t, finish.DurationMs)
				assert.Equal(t, 1000, *finish.DurationMs, "the wait is not the worker's time")
				require.Len(t, f.observer.finishes, 1)
				assert.Equal(t, time.Second, f.observer.finishes[0].Duration)
				job := jobRowByID(t, f.db, id)
				assert.True(t, job.UpdatedAt.Equal(*run.FinishedAt))
				if work != nil {
					require.Len(t, f.observer.retries, 1)
					assert.Equal(t, f.observer.retries[0].Delay, job.ScheduledAt.Sub(*run.FinishedAt))
					assert.GreaterOrEqual(t, f.observer.retries[0].Delay, 30*time.Minute)
				}
			})
		})
	}
}

// TestSweepThatWaitedIsInTheFeed proves the finish of a crashed run whose sweep
// waited for the file, for longer than the finish feed holds back, is not passed over by
// a reader that polled meanwhile: it is stamped when it is written, as a job the
// sweep discards is. Which leases are expired is still judged by the time the sweep
// began, and a time a caller of the driver chose is kept.
func TestSweepThatWaitedIsInTheFeed(t *testing.T) {
	t.Parallel()
	const hold = 2 * DefaultFeedSettle
	for name, chosen := range map[string]bool{"the runtime's sweep": false, "a direct call's time": true} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := openBusyFileWaiting(t, time.Minute)
				driver, err := NewSQLiteDriverWithOptions(f.db, SQLiteOpts{DriverOpts: DriverOpts{ReclaimGrace: -1}})
				require.NoError(t, err)
				// crash leaves a job as a process that died in it does, its lease ending in a
				// second.
				crash := func(attempts int) (id string) {
					id, err := Insert(t.Context(), NewClient(f.db), busyArgs{}, InsertOpts{MaxAttempts: attempts})
					require.NoError(t, err)
					claimed, err := driver.Dequeue(t.Context(), []string{"default"}, "", true, 1, time.Second)
					require.NoError(t, err)
					require.Len(t, claimed, 1)
					require.NoError(t, driver.InsertRunStub(t.Context(), "run of "+id, claimed[0], time.Now(), "local", "exec"))
					return id
				}
				last, first := crash(1), crash(2)
				time.Sleep(time.Minute)
				inTime := crash(1)

				start := time.Now()
				f.take(t, hold)
				swept := make(chan int, 1)
				go func() {
					var n int
					var err error
					if chosen {
						n, err = driver.Sweep(t.Context(), start)
					} else {
						n, err = SweepWithOptions(t.Context(), f.db, SweepOpts{Driver: driver})
					}
					assert.NoError(t, err)
					swept <- n
				}()

				// A console polls on, past the moment the sweep began.
				time.Sleep(hold - time.Second)
				before, err := ListRunFinishes(t.Context(), f.other, ListRunFinishesParams{})
				require.NoError(t, err)
				require.Empty(t, before.Finishes)
				assert.Equal(t, 2, <-swept)
				assert.Equal(t, string(StateRunning), jobState(t, f.db, inTime), "its lease ended while the sweep waited")
				time.Sleep(DefaultFeedSettle + time.Second)
				after, err := ListRunFinishes(t.Context(), f.other, ListRunFinishesParams{After: before.NextCursor})
				require.NoError(t, err)

				for id, state := range map[string]JobState{last: StateDiscarded, first: StateAvailable} {
					run := f.requireOneRun(t, id, state, OutcomeCrashed)
					job := jobRowByID(t, f.db, id)
					require.NotNil(t, run.FinishedAt)
					assert.True(t, job.UpdatedAt.Equal(*run.FinishedAt))
					if state == StateDiscarded {
						require.NotNil(t, job.FinalizedAt)
						assert.True(t, job.FinalizedAt.Equal(*run.FinishedAt))
					}
					if chosen {
						assert.True(t, run.FinishedAt.Equal(start), "%v", run.FinishedAt.Sub(start))
						continue
					}
					assert.GreaterOrEqual(t, run.FinishedAt.Sub(start), hold)
					assert.True(t, slices.ContainsFunc(after.Finishes, func(finish RunFinish) bool { return finish.RunID == run.ID }),
						"the finish was passed over")
				}
			})
		})
	}
}

// TestCancelByParentThatWaitedSaysWhenItCancelled proves a cancel of a parent's
// waiting children that waited for the file gives them the time it was written.
func TestCancelByParentThatWaitedSaysWhenItCancelled(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFileWaiting(t, time.Minute)
		parent := f.insert(t)
		child := f.insert(t)
		mustExec(t, f.db, `UPDATE jobs SET parent_job_id = $1 WHERE id = $2`, parent, child)
		start := time.Now()
		f.take(t, 10*time.Second)
		result, err := CancelByParent(t.Context(), f.db, parent, ScopeOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 1, result.Changed)
		job := jobRowByID(t, f.db, child)
		require.NotNil(t, job.FinalizedAt)
		assert.GreaterOrEqual(t, job.FinalizedAt.Sub(start), 10*time.Second)
		assert.True(t, job.UpdatedAt.Equal(*job.FinalizedAt))
	})
}

// TestManyFinalizesGiveUpTogether proves the slots of a runner whose file nobody lets go
// of end within the same time, however many they are: their waits don't add up. A write
// in line hears of the file within three waits for it, the one it came in the middle of
// and two more, so a finalize ends three waits, a lease and three waits after its worker.
func TestManyFinalizesGiveUpTogether(t *testing.T) {
	t.Parallel()
	const lease, wait = 30 * time.Second, 5 * time.Second
	for _, slots := range []int{1, 8, 32} {
		t.Run(fmt.Sprint(slots), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				f := openBusyFileWaiting(t, wait)
				insertBusy(t, f.db, slots)
				var entered, runs sync.WaitGroup
				entered.Add(slots)
				release := make(chan struct{})
				r := f.runner(t, func(context.Context, *Job[busyArgs]) (Result, error) {
					entered.Done()
					<-release
					return Result{}, nil
				}, leaseOf(lease), func(cfg *RunnerConfig) { cfg.Concurrency = slots })
				runs.Go(func() { assert.NoError(t, r.Run(t.Context())) })
				entered.Wait()
				f.take(t, time.Hour)
				start := time.Now()
				close(release)
				require.NoError(t, r.Drain(t.Context()))
				took := time.Since(start)
				t.Logf("%d finalizes in line gave up after %s", slots, took)
				assert.GreaterOrEqual(t, took, lease)
				assert.LessOrEqual(t, took, lease+6*wait)
				assert.EqualValues(t, slots, f.calls.Load())
				runs.Wait()
			})
		})
	}
}

// TestRunStubWhoseClaimWasTakenRunsNothing proves an attempt whose run stub waited
// for so long that the sweep took the job starts no worker: the job is another
// attempt's now.
func TestRunStubWhoseClaimWasTakenRunsNothing(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id := f.insert(t)
		var swept atomic.Bool
		hookStatements(t, f.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(normalizeSQL(query), "INSERT INTO job_runs") && !swept.Swap(true) {
				// Another process sweeps the job, and holds the file a little longer.
				f.take(t, 1500*time.Millisecond, func(tx Executor) {
					mustExec(t, tx, `UPDATE jobs SET state = 'available', lease_token = NULL, leased_until = NULL WHERE id = $1`, id)
				})
			}
			return nil
		}})
		r := f.runner(t, func(_ context.Context, job *Job[busyArgs]) (Result, error) {
			assert.Equal(t, 2, job.Attempt, "the first attempt lost its claim before it started")
			return Result{}, nil
		})
		require.NoError(t, drain(t, r))
		assert.EqualValues(t, 1, f.calls.Load())
		run := f.requireOneRun(t, id, StateSucceeded, OutcomeSuccess)
		assert.Equal(t, 2, run.Attempt)
		require.Len(t, f.logs.recordsFor("jobs: claim lost before the job started; not running it"), 1)
	})
}

// TestUnknownKindRetriesABusyFile proves the finalize that settles a job of a kind
// nobody registered waits for a busy file as any other does.
func TestUnknownKindRetriesABusyFile(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		f := openBusyFile(t)
		id, err := Enqueue(t.Context(), NewClient(f.db), "test.nobody", nil, InsertOpts{})
		require.NoError(t, err)
		var started, taken atomic.Bool
		hookStatements(t, f.db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			switch {
			case strings.HasPrefix(normalizeSQL(query), "INSERT INTO job_runs"):
				started.Store(true)
			case query == "BEGIN" && started.Load() && !taken.Swap(true):
				f.take(t, 2500*time.Millisecond)
			}
			return nil
		}})
		r := f.runner(t, doNothing, func(cfg *RunnerConfig) { cfg.UnknownKindGrace = -1 })
		require.NoError(t, drain(t, r))
		require.True(t, taken.Load())
		f.requireOneRun(t, id, StateDiscarded, OutcomeError)
		assert.Len(t, f.logs.recordsFor(busyRetryMessage), 1)
		assert.Len(t, f.logs.recordsFor("jobs: discarded a job of a kind this runner does not register"), 1)
	})
}

// TestBusyRetrySpacing proves which errors a write is tried again for, how the
// tries are spaced, and when they end.
func TestBusyRetrySpacing(t *testing.T) {
	t.Parallel()
	busy := fmt.Errorf("jobs: finalize: %w", sqliteErr(261)) // SQLITE_BUSY_RECOVERY
	synctest.Test(t, func(t *testing.T) {
		logs := &captureHandler{}
		retry := writeRetry{logger: slog.New(logs), raw: RawJob{ID: "job"}, runID: "run", patience: 10 * time.Second}
		var at []time.Duration
		failing := func(failures int, err error) func() error {
			began := time.Now()
			at = nil
			return func() error {
				at = append(at, time.Since(began))
				if failures--; failures >= 0 {
					return err
				}
				return nil
			}
		}
		ms := func(n int) time.Duration { return time.Duration(n) * time.Millisecond }

		require.NoError(t, retry.result(t.Context(), "finalize", failing(7, busy)))
		assert.Equal(t, []time.Duration{0, ms(50), ms(150), ms(350), ms(750), ms(1550), ms(2550), ms(3550)}, at)
		assert.Len(t, logs.recordsFor(busyRetryMessage), 1)

		require.ErrorIs(t, retry.result(t.Context(), "finalize", failing(1000, busy)), busy)
		assert.Equal(t, 10*time.Second, at[len(at)-1], "the last try is at the end of the lease")

		require.ErrorIs(t, retry.stub(t.Context(), time.Now(), failing(1000, busy)), busy)
		assert.Equal(t, 10*time.Second/3, at[len(at)-1])
		require.ErrorIs(t, retry.stub(t.Context(), time.Now().Add(-5*time.Second), failing(1000, busy)), busy)
		assert.Len(t, at, 1, "too late after the claim to try again")

		ended, cancel := context.WithCancel(t.Context())
		cancel()
		require.NoError(t, retry.result(ended, "finalize", failing(3, busy)), "finished work outlasts its context")
		err := retry.stub(ended, time.Now(), failing(3, busy))
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, busy, "and it says what it was waiting for")

		once := retry
		once.patience = 0
		warned := len(logs.recordsFor(busyRetryMessage))
		for _, tc := range []struct {
			retry writeRetry
			err   error
		}{
			{once, busy},
			{retry, sqliteErr(6)},
			{retry, errors.New("database is locked")}, // a driver whose errors have no Code
			{retry, &refusedResultError{cause: busy}},
		} {
			require.ErrorIs(t, tc.retry.result(t.Context(), "finalize", failing(3, tc.err)), tc.err)
			assert.Len(t, at, 1, "%v is not tried again", tc.err)
		}
		assert.Len(t, logs.recordsFor(busyRetryMessage), warned, "nothing is said of a write that is not tried again")
	})
}

// TestSQLiteDeferredDSNLosesNoFinalize proves the slots that share a file whose DSN
// doesn't ask for the write lock at BEGIN finish every job, each in one attempt: the
// slots of one runner, and those of several.
func TestSQLiteDeferredDSNLosesNoFinalize(t *testing.T) {
	t.Parallel()
	const jobs, slots = 500, 8
	for _, runners := range []int{1, 4} {
		t.Run(fmt.Sprintf("%d runners", runners), func(t *testing.T) {
			t.Parallel()
			db := openSQLiteRaw(t, fileDSN(t, walSettings), 10)
			require.NoError(t, Migrate(t.Context(), db))
			insertBusy(t, db, jobs)

			var calls atomic.Int64
			reg := NewRegistry()
			RegisterFunc(reg, func(context.Context, *Job[busyArgs]) (Result, error) {
				calls.Add(1)
				return Result{}, nil
			})
			var wg sync.WaitGroup
			for range runners {
				r := rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Concurrency = slots })
				wg.Go(func() { assert.NoError(t, drain(t, r)) })
			}
			wg.Wait()

			assert.EqualValues(t, jobs, calls.Load())
			requireEachRanOnce(t, db, jobs)
		})
	}
}
