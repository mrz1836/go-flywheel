package core

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of a release: the end of an attempt frees its place, and the key's next job has it at
// once, whatever becomes of the Runner. The PostgreSQL mirror is hold_release_pg_test.go.

func TestAttemptsEndFreesItsPlace(t *testing.T) {
	t.Parallel()
	freedPlaceSuite(t, sqliteOpener)
}

// freedPlaceSuite ends the attempt that has the only place of a key in each way there is. The next
// job has the place at once, but for the one of a shutdown, whose job keeps it. The run says how
// the attempt went.
func freedPlaceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	wait := time.Hour
	failed := &classifiedError{cause: errors.New("no"), class: ErrorTransient, retryDelay: time.Hour}
	for name, tc := range map[string]struct {
		result Result
		err    error
		spent  bool // the attempt was the job's last
		want   map[string]int
		state  JobState
		run    RunOutcome
	}{
		"success": {want: map[string]int{"succeeded": 1, "available": 1}, state: StateSucceeded, run: OutcomeSuccess},
		"an error": {
			err: failed, want: map[string]int{"held:due": 1, "available": 1}, state: StateRetryable, run: OutcomeError,
		},
		"a snooze": {
			result: Result{Snooze: &wait}, want: map[string]int{"held:due": 1, "available": 1}, state: StateScheduled, run: OutcomeSnooze,
		},
		"the last error": {
			err: failed, spent: true, want: map[string]int{"discarded": 1, "available": 1}, state: StateDiscarded, run: OutcomeError,
		},
		"a cancel": {
			result: Result{Cancel: true}, want: map[string]int{"cancelled": 1, "available": 1}, state: StateCancelled, run: OutcomeCancelled,
		},
		"a shutdown": {
			err:  &interruptedError{cause: errors.New("stop"), unstarted: true},
			want: map[string]int{"available": 1, "held:limit": 1}, state: StateAvailable, run: OutcomeInterrupted,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			d := driverForTest(t, db)
			opts := InsertOpts{Queue: "q"}
			if tc.spent {
				opts.MaxAttempts = 1
			}
			id := insertLimited(t, db, 1, opts)[0]
			insertLimited(t, db, 1, InsertOpts{Queue: "q", Priority: 200})
			passGate(t, db)
			raw := claimOneFrom(t, d, t.Context(), "q")
			require.Equal(t, id, raw.ID)
			assert.Equal(t, customer, raw.Limit)
			var moved []transition
			ctx := context.WithValue(t.Context(), transitionHookKey{}, func(m []transition) { moved = append(moved, m...) })
			out := finalizeJob(t, d, ctx, raw, tc.result, tc.err)
			assert.Equal(t, tc.state, out.State)
			assert.Equal(t, tc.want["held:due"] == 1, out.Held)
			assert.Equal(t, tc.want, statesOf(t, db, customer))
			run := loadRuns(t, db, "job_id = $1", id)[0]
			assert.Equal(t, string(tc.run), run.Outcome)
			assert.Equal(t, string(tc.state), deref(run.JobState))
			require.Len(t, moved, 1)
			assert.Equal(t, loadJob(t, db, id).State, string(moved[0].To))
		})
	}
}

func TestReleaseStatementCounts(t *testing.T) {
	t.Parallel()
	releaseCountSuite(t, sqliteOpener)
}

// releaseCountSuite counts what the end of an attempt sends. A finalize sends as much for a job under a
// limit as for any other, and a release that lets the next job in is a transaction of three statements.
func releaseCountSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	d := driverForTest(t, db)
	_, err := Enqueue(t.Context(), NewClient(db), "limited", nil, InsertOpts{Queue: "plain"})
	require.NoError(t, err)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	plain, limited := claimOneFrom(t, d, t.Context(), "plain"), claimOneFrom(t, d, t.Context(), "q")
	var sent []string
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		sent = append(sent, query)
		return nil
	}})
	call := &runtimeCall{releases: true}
	failed := &classifiedError{cause: errors.New("no"), class: ErrorTransient, retryDelay: time.Hour}
	finalizeJob(t, d, t.Context(), plain, Result{}, failed)
	asAnyOther := len(sent)
	sent = nil
	finalizeJob(t, d, withRuntimeCall(t.Context(), call), limited, Result{}, failed)
	assert.Len(t, sent, asAnyOther, "%q", sent)
	assert.Equal(t, []LimitKey{customer}, call.freed, "the Runner's to release")

	sent = nil
	require.NoError(t, releaseKeys(t.Context(), db, call.freed))
	assert.Len(t, sent, 5, "%q", sent)
	assert.Equal(t, map[string]int{"held:due": 1, "available": 1}, statesOf(t, db, customer))
}

func TestFailedReleaseIsTriedAgain(t *testing.T) {
	t.Parallel()
	failedReleaseSuite(t, sqliteOpener)
}

// failedReleaseSuite fails every release for a second and a half. The result of the attempt that
// freed the place stands, one line says what is wrong, and the next job runs once the database
// lets the release through, with no sweep to help.
func failedReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	until := time.Now().Add(1500 * time.Millisecond)
	var failed atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if isKeyLock(query) && time.Now().Before(until) {
			failed.Add(1)
			return errors.New("the release fails")
		}
		return nil
	}})
	var log lockedBuffer
	running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Logger = slog.New(slog.NewJSONHandler(&log, nil)) }))
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 2 }, "both jobs run")
	assert.EqualValues(t, 2, countRows(t, db, "job_runs WHERE outcome = 'success'"))
	assert.Positive(t, failed.Load())
	assert.LessOrEqual(t, failed.Load(), int32(6), "it is tried again each second, and not with each claim")
	assert.Len(t, log.lines(t), 1, "one line for the streak")
}

func TestStoppedRunnerReleasesWhatItsJobsFree(t *testing.T) {
	t.Parallel()
	stoppedReleaseSuite(t, sqliteOpener)
}

// stoppedReleaseSuite stops a runner while two of its attempts go on. The one under a limit ends:
// its key's next job is let in while the other one still runs.
func stoppedReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	limited, slow := make(chan struct{}), make(chan struct{})
	reg := NewRegistry()
	until := func(ch <-chan struct{}) (Result, error) {
		select {
		case <-ch:
		case <-t.Context().Done(): // the test has failed
		}
		return Result{}, nil
	}
	RegisterFunc(reg, func(context.Context, *Job[limitedArgs]) (Result, error) { return until(limited) })
	RegisterKindFunc(reg, "slow", func(context.Context, *Job[struct{}]) (Result, error) { return until(slow) })
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Queues, cfg.Concurrency = []string{"q"}, 2 })
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	_, err := Enqueue(t.Context(), NewClient(db), "slow", nil, InsertOpts{Queue: "q"})
	require.NoError(t, err)
	running(t, r)
	soon(t, func() bool { return r.InFlight() == 2 }, "both run")
	next := insertLimited(t, db, 1, InsertOpts{Queue: "q"})[0]
	passGate(t, db)
	r.Stop()
	close(limited)
	soon(t, func() bool { return jobState(t, db, next) == string(StateAvailable) }, "the next job is let in")
	assert.Equal(t, 1, r.InFlight())
	close(slow)
}

func TestDrainReleasesWhatItsJobsFree(t *testing.T) {
	t.Parallel()
	drainedReleaseSuite(t, sqliteOpener)
}

// drainedReleaseSuite drains a runner that runs no loop which could release what its job frees.
// The process may end once Drain returns, so the next job has been let in by then.
func drainedReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	r := limitedRunner(t, db, 0, []string{"q"})
	claimed := claimOneFrom(t, r.cfg.Driver, t.Context(), "q")
	ctxs, release := r.splitContext(t.Context())
	defer release()
	r.pool.admit(1)
	r.pool.start(func() error { return r.dispatch(ctxs, claimed, func() {}, 0) })
	require.NoError(t, r.Drain(t.Context()))
	assert.Equal(t, map[string]int{"succeeded": 1, "available": 1}, statesOf(t, db, customer))
}

func TestCompleteTxReleasesTheKey(t *testing.T) {
	t.Parallel()
	completedPlaceSuite(t, sqliteOpener)
}

// completedPlaceSuite has workers complete their jobs in transactions of their own. The jobs of a
// key with one place run one after the other, and nothing but the releases makes the loop go on.
// The last worker works on after its commit: the heartbeat finds that, and lets the next job in
// meanwhile.
func completedPlaceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	ids := insertLimited(t, db, 5, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 1, "held:limit": 4}, statesOf(t, db, customer))
	lingers, leave := make(chan struct{}), make(chan struct{})
	reg := NewRegistry()
	RegisterFunc(reg, func(ctx context.Context, job *Job[limitedArgs]) (Result, error) {
		err := inTx(ctx, db, func(ex Executor) error { return CompleteTx(ctx, ex, job, Result{}) })
		if err == nil && job.ID == ids[3] {
			close(lingers)
			select {
			case <-leave:
			case <-t.Context().Done(): // the test has failed
			}
		}
		return Result{}, err
	})
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) {
		cfg.Queues, cfg.Concurrency, cfg.PollInterval = []string{"q"}, 1, time.Minute
		cfg.HeartbeatInterval = 200 * time.Millisecond
	})
	running(t, r)
	arrives(t, lingers, "the fourth worker has committed")
	assert.Equal(t, 4, statesOf(t, db, customer)["succeeded"])
	soon(t, func() bool { return jobState(t, db, ids[4]) == string(StateAvailable) }, "the last job is let in")
	assert.Equal(t, 1, r.InFlight(), "the worker has not returned")
	close(leave)
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 5 }, "all jobs run")
	assert.EqualValues(t, 1, mostAtOnce(t, db))
}

func TestReleaseLeavesAKeyWithoutACapAlone(t *testing.T) {
	t.Parallel()
	uncappedReleaseSuite(t, sqliteOpener)
}

// uncappedReleaseSuite releases a key that has a rate and no cap, whose jobs' ends make no room,
// and one of the same limit that has a cap of its own. The release looks at the second alone.
func uncappedReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	capped := LimitKey{Name: customer.Name, Key: "capped"}
	storeRule(t, db, customer.Name, LimitRule{Rate: 100, Interval: time.Second})
	storeRuleOf(t, db, customer.Name, "override", capped.Key, LimitRule{MaxConcurrent: 1})
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: capped})
	mustExec(t, db, `UPDATE jobs SET hold_reason = 'limit', hold_until = NULL`)
	require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer, capped}))
	assert.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, customer))
	assert.Equal(t, map[string]int{"available": 1}, statesOf(t, db, capped))
}

func TestUncertainFinalizeStillReleasesItsKey(t *testing.T) {
	t.Parallel()
	uncertainFinalizeSuite(t, sqliteOpener)
}

// uncertainFinalizeSuite loses the answer to a finalize that has committed, in a way that the
// Runner tries again, and is superseded, and in one that it doesn't. The key's next job is let in
// either way, with no sweep to help.
func uncertainFinalizeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, lost := range map[string]error{
		"tried again": sqlStateError("40001"), "given up": errors.New("connection reset"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			insertLimited(t, db, 2, InsertOpts{Queue: "q"})
			passGate(t, db)
			driver := &lostAnswer{Driver: driverForTest(t, db), err: lost}
			running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Driver, cfg.Logger = driver, slog.New(slog.DiscardHandler) }))
			soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 2 }, "both jobs run")
			assert.True(t, driver.lost.Load())
		})
	}
}

// lostAnswer is a Driver whose first finalize commits and fails all the same.
type lostAnswer struct {
	Driver

	err  error
	lost atomic.Bool
}

func (d *lostAnswer) Unwrap() Driver { return d.Driver }

func (d *lostAnswer) Finalize(
	ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
) (FinalizeOutcome, error) {
	out, err := d.Driver.Finalize(ctx, raw, runID, result, workErr, finishedAt)
	if err == nil && !d.lost.Swap(true) {
		return FinalizeOutcome{}, d.err
	}
	return out, err
}

func TestHostsDriverTellsOfAFreePlaceByItsOutcome(t *testing.T) {
	t.Parallel()
	hostsFinalizeSuite(t, sqliteOpener)
}

// hostsFinalizeSuite has a Driver of the host's own store each result with a statement of its own.
// The Runner goes by what it returns, and the jobs of a key with one place run one after the other.
func hostsFinalizeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) {
		cfg.Driver = hostsFinalize{Driver: cfg.Driver, db: db}
	}))
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 3 }, "all run")
}

// hostsFinalize is a Driver that finalizes by itself.
type hostsFinalize struct {
	Driver

	db Executor
}

func (d hostsFinalize) Finalize(ctx context.Context, raw RawJob, _ string, _ Result, _ error, at time.Time) (FinalizeOutcome, error) {
	_, err := d.db.Exec(ctx, `UPDATE jobs SET state = 'succeeded', finalized_at = $1 WHERE id = $2 AND deleted_at IS NULL`, at, raw.ID)
	return FinalizeOutcome{State: StateSucceeded, RunOutcome: OutcomeSuccess}, err
}

func TestLateReleaseKeepsTheRunsClock(t *testing.T) {
	t.Parallel()
	lateReleaseSuite(t, sqliteOpener)
}

// lateReleaseSuite stops a runner whose context has a clock of its own, a year ahead, while an
// attempt goes on. The job that the end of another lets in meanwhile is due by that clock.
func lateReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	ahead := time.Now().Add(365 * 24 * time.Hour).Truncate(time.Microsecond)
	ctx := clockCtx(t.Context(), clock.NewFixedClock(ahead))
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	_, err := gatePass(ctx, db, nil, 0)
	require.NoError(t, err)
	_, err = Enqueue(ctx, NewClient(db), "slow", nil, InsertOpts{Queue: "q"})
	require.NoError(t, err)
	limited, slow := make(chan struct{}), make(chan struct{})
	until := func(ch <-chan struct{}) (Result, error) {
		select {
		case <-ch:
		case <-t.Context().Done(): // the test has failed
		}
		return Result{}, nil
	}
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[limitedArgs]) (Result, error) { return until(limited) })
	RegisterKindFunc(reg, "slow", func(context.Context, *Job[struct{}]) (Result, error) { return until(slow) })
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Queues, cfg.Concurrency = []string{"q"}, 2 })
	var wg sync.WaitGroup
	wg.Go(func() { assert.NoError(t, r.Run(ctx)) })
	soon(t, func() bool { return r.InFlight() == 2 }, "both run")
	r.Stop()
	close(limited)
	soon(t, func() bool { return len(jobsIn(t, db, StateAvailable)) == 1 }, "the next job is let in")
	assert.Equal(t, 1, r.InFlight())
	assert.True(t, ahead.Equal(loadJobs(t, db, "state = 'available'")[0].ScheduledAt))
	close(slow)
	wg.Wait()
}

func TestHungReleaseEndsSoonAfterItsRun(t *testing.T) {
	t.Parallel()
	hungReleaseSuite(t, sqliteOpener)
}

// hungReleaseSuite has every release wait for an answer that doesn't come, and ends the run. Run
// returns within the two seconds that it promises, which the release under way has used up: no
// other begins.
func hungReleaseSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	hung := make(chan struct{})
	var once sync.Once
	var releases atomic.Int32
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if isKeyLock(query) {
			releases.Add(1)
			once.Do(func() { close(hung) })
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		_ = limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Logger = slog.New(slog.DiscardHandler) }).Run(ctx)
	}()
	arrives(t, hung, "a release is under way")
	cancel()
	began := time.Now()
	arrives(t, ended, "Run returns")
	assert.Less(t, time.Since(began), claimGrace+3*time.Second, "on a loaded machine too")
	assert.EqualValues(t, 1, releases.Load())
}

func TestAttemptThatOutlivesItsRunReleasesItsKey(t *testing.T) {
	t.Parallel()
	outlivingAttemptSuite(t, sqliteOpener)
}

// outlivingAttemptSuite ends a run whose worker goes on for longer than the run's claims would
// have. The next job has been let in all the same when Run returns.
func outlivingAttemptSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	reg := NewRegistry()
	started := make(chan struct{})
	RegisterFunc(reg, func(ctx context.Context, _ *Job[limitedArgs]) (Result, error) {
		close(started)
		<-ctx.Done()
		time.Sleep(600 * time.Millisecond)
		return Result{}, nil
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var wg sync.WaitGroup
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) {
		cfg.Queues, cfg.Concurrency, cfg.LeaseDuration = []string{"q"}, 2, 600*time.Millisecond // its claims end after 200 ms
	})
	wg.Go(func() { _ = r.Run(ctx) })
	arrives(t, started, "the worker has started")
	cancel()
	wg.Wait()
	assert.Equal(t, map[string]int{"succeeded": 1, "available": 1}, statesOf(t, db, customer))
}
