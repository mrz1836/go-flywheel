package core

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of the gate, a release and a Runner's part in both when something is amiss: a
// database that fails or hangs, a clock or a rule that was wrong, a row that the runtime didn't
// write, a queue nobody looks at. The PostgreSQL mirror is hold_faults_pg_test.go, which has what
// only its locks allow as well.

func TestJobParkedOnAPausedQueueIsFoundAgain(t *testing.T) {
	t.Parallel()
	parkedOnPausedSuite(t, sqliteOpener)
}

// parkedOnPausedSuite has the only job of a key come due on a paused queue, and the pause go away
// with nobody told. A walk over the keys finds the job.
func parkedOnPausedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	require.NoError(t, PauseQueue(t.Context(), db, "q"))
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, customer))
	require.NoError(t, new(keyWalk).pass(t.Context(), db, 0))
	require.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, customer), "the queue is still paused")
	mustExec(t, db, `DELETE FROM job_queues`)
	require.NoError(t, new(keyWalk).pass(t.Context(), db, 0))
	assert.Equal(t, map[string]int{"available": 1}, statesOf(t, db, customer))
}

func TestFasterRuleTakesHoldOfAKeyThatWaits(t *testing.T) {
	t.Parallel()
	fasterRuleSuite(t, sqliteOpener)
}

// fasterRuleSuite gives a key that has an hour to wait under its rate a faster one, and then sets
// its next start a year ahead, as a clock that was wrong leaves it. Neither waits that out.
func fasterRuleSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{rate: 1, interval: time.Hour})
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	passGate(t, db)
	require.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, customer))
	storeRule(t, db, customer.Name, limitRule{rate: 1000, interval: time.Second})
	letInSoon := func(n int) {
		t.Helper()
		_, err := Sweep(t.Context(), db)
		require.NoError(t, err)
		require.Zero(t, countRows(t, db, "job_keys WHERE next_at > $1", time.Now().Add(10*time.Second)), "the clamped start is stored")
		soon(t, func() bool { passGate(t, db); return statesOf(t, db, customer)["available"] == n }, "they get in")
	}
	letInSoon(3)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	mustExec(t, db, `UPDATE job_keys SET next_at = $1`, time.Now().Add(365*24*time.Hour))
	letInSoon(4)
}

func TestJobWithALimitNameAloneIsValid(t *testing.T) {
	t.Parallel()
	nameAloneSuite(t, sqliteOpener)
}

// nameAloneSuite has plain SQL write jobs under a limit with its name and no key, which is the
// budget of the whole name, and jobs held under none. The first are let in as any other is, and no
// pass fails for the others.
func nameAloneSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insert := func(id, columns string, values ...any) {
		var a sqlArgs
		now := time.Now()
		query := `INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata,
			executor_class, hold_reason, hold_until, held_at` + columns + `) VALUES (` + a.bind(id) + `, ` + a.bind(now) + `, ` + a.bind(now) + `, ` +
			a.bind(now) + `, 'limited', 'q', '{}', 'held', 25, '[]', '{}', '', 'due', ` + a.bind(now) + `, ` + a.bind(now)
		for _, v := range values {
			query += `, ` + a.bind(v)
		}
		mustExec(t, db, query+`)`, a.vals...)
	}
	insert("none", "")
	insert("empty", ", limit_name", "")
	insert("first", ", limit_name", customer.Name)
	insert("second", ", limit_name", customer.Name)
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: LimitKey{Name: customer.Name}})
	passGate(t, db)
	budget := LimitKey{Name: customer.Name}
	assert.Equal(t, map[string]int{"available": 1, "held:limit": 2}, statesOf(t, db, budget))
	assert.Equal(t, []string{"first"}, jobsIn(t, db, StateAvailable))
	view, err := FindJob(t.Context(), db, "second")
	require.NoError(t, err)
	assert.Equal(t, budget, *view.Limit)
	assert.Equal(t, customer.Name, view.Hold.Name)
	view, err = FindJob(t.Context(), db, "none")
	require.NoError(t, err)
	assert.Nil(t, view.Limit)
	q, err := askGate(t.Context(), db, []string{"q"}, 0, true)
	require.NoError(t, err)
	assert.False(t, q.due, "no pass is made for a job that is under no limit")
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
			running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Driver, cfg.Logger = driver, quietLogger() }))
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

func TestHostsDriverTellsOfAFreeSlotByItsOutcome(t *testing.T) {
	t.Parallel()
	hostsFinalizeSuite(t, sqliteOpener)
}

// hostsFinalizeSuite has a Driver of the host's own store each result with a statement of its own.
// The Runner goes by what it returns, and the jobs of a key with one slot run one after the other.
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

// quietLogger logs to nowhere.
func quietLogger() *slog.Logger { return slog.New(slog.DiscardHandler) }

func TestRunUntilIdleFillsFreedSlotsBesideALongJob(t *testing.T) {
	t.Parallel()
	busyPoolSuite(t, sqliteOpener)
}

// busyPoolSuite drains a queue of which one job, under no limit, works until all others have run:
// those of a key with one slot, each of which the one before lets in, and those of a key that a
// rate has start one after the other.
func busyPoolSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	paced := LimitKey{Name: "paced", Key: "7"}
	storeRule(t, db, paced.Name, limitRule{rate: 1, interval: 700 * time.Millisecond})
	reg := NewRegistry()
	var ran atomic.Int32
	all := make(chan struct{})
	RegisterFunc(reg, func(context.Context, *Job[limitedArgs]) (Result, error) {
		if ran.Add(1) == 8 {
			close(all)
		}
		return Result{}, nil
	})
	RegisterKindFunc(reg, "long", func(ctx context.Context, _ *Job[struct{}]) (Result, error) {
		select {
		case <-all:
			return Result{}, nil
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
	})
	_, err := Enqueue(t.Context(), NewClient(db), "long", nil, InsertOpts{Queue: "q", Priority: 1})
	require.NoError(t, err)
	insertLimited(t, db, 4, InsertOpts{Queue: "q"})
	insertLimited(t, db, 4, InsertOpts{Queue: "q", Limit: paced})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	r := rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Queues, cfg.Concurrency = []string{"q"}, 4 })
	require.NoError(t, r.RunUntilIdle(ctx))
	assert.EqualValues(t, 9, countRows(t, db, "jobs WHERE state = 'succeeded'"))
}

func TestRunUntilIdleGivesUpOnAGateThatFails(t *testing.T) {
	t.Parallel()
	failingGateSuite(t, sqliteOpener)
}

// failingGateSuite fails a statement of the gate's or of a release's each time. RunUntilIdle gives
// up as it does on a claim that fails, and Run claims other jobs all the while.
func failingGateSuite(t *testing.T, open dbOpener) {
	t.Helper()
	broken := errors.New("this statement fails")
	question := func(query string) bool {
		return strings.Contains(query, "WITH asked(queue)") && strings.Contains(query, "expires_at")
	}
	for name, tc := range map[string]struct {
		// fails is which statements do.
		fails func(query string) bool
		// full has one job at work when the release fails.
		full bool
	}{
		"its question": {fails: question},
		"its pass":     {fails: isKeyLock},
		"a release":    {fails: isKeyLock, full: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			insertLimited(t, db, 2, InsertOpts{Queue: "q"})
			if tc.full {
				passGate(t, db)
			}
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if tc.fails(query) {
					return broken
				}
				return nil
			}})
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			var log lockedBuffer
			setup := func(cfg *RunnerConfig) {
				cfg.MaxPollBackoff, cfg.Logger = 100*time.Millisecond, slog.New(slog.NewJSONHandler(&log, nil))
			}
			err := limitedRunner(t, db, 0, []string{"q"}, setup).RunUntilIdle(ctx)
			require.ErrorIs(t, err, broken)
			require.NoError(t, ctx.Err(), "it gave up by itself")
			assert.NotEmpty(t, log.lines(t))

			running(t, limitedRunner(t, db, 0, []string{"q"}, setup))
			_, err = Enqueue(t.Context(), NewClient(db), "limited", nil, InsertOpts{Queue: "q"})
			require.NoError(t, err)
			soon(t, func() bool { return countRows(t, db, "jobs WHERE limit_name IS NULL AND state = 'succeeded'") == 1 }, "Run goes on")
		})
	}
}

func TestLastPacedStartIsNotSleptThrough(t *testing.T) {
	t.Parallel()
	lastStartSuite(t, sqliteOpener)
}

// lastStartSuite has a runner that polls once a minute let in the last jobs of a key ahead of
// their starts. It is there for each start, though no job is held any more when it next asks.
func lastStartSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{rate: 1, interval: 900 * time.Millisecond})
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.PollInterval = time.Minute })
	r.gate.asked = time.Now().Add(time.Second - gateRefresh) // it asks again once all are let in
	r.gate.on = true
	running(t, r)
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 3 }, "all start")
}

func TestRunnerSleepsToTheNextStart(t *testing.T) {
	t.Parallel()
	nextStartSuite(t, sqliteOpener)
}

// nextStartSuite has a pass of a runner's, and a release, each give out a start a little ahead. The
// runner sleeps no longer than to the first of those that it knows of, and once that has come it
// goes on at once, and then to the next.
func nextStartSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{maxConcurrent: 2, rate: 1, interval: 1700 * time.Millisecond})
	insertLimited(t, db, 3, InsertOpts{Queue: "q"})
	r := limitedRunner(t, db, 0, []string{"q"})
	require.NoError(t, r.passGate(t.Context(), []string{"q"}, false))
	require.Len(t, r.gate.starts, 1)
	assert.LessOrEqual(t, time.Until(r.gate.starts[0]), 1700*time.Millisecond)
	r.gate.starts[0] = time.Now().Add(300 * time.Millisecond)
	assert.LessOrEqual(t, r.gate.sleep(time.Minute), 300*time.Millisecond)
	r.gate.starts = append(r.gate.starts, time.Now())
	assert.Zero(t, r.gate.sleep(time.Minute), "it has come since the claim")

	r.gate.starts = nil
	require.Len(t, endAdmitted(t, db), 2)
	mustExec(t, db, `UPDATE job_keys SET next_at = $1`, time.Now().Add(500*time.Millisecond))
	r.owe(customer)
	r.releaseOwed(t.Context())
	require.Len(t, r.gate.starts, 1)
	assert.LessOrEqual(t, r.gate.sleep(time.Minute), 500*time.Millisecond)
}

func TestStartLetInElsewhereIsNotSleptThrough(t *testing.T) {
	t.Parallel()
	startElsewhereSuite(t, sqliteOpener)
}

// startElsewhereSuite has another process let in the last job of a key two seconds ahead of its
// start. The runner, which finds no job held any more, looks at its queue often for a while yet.
func startElsewhereSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.PollInterval = time.Minute })
	storeRule(t, db, customer.Name, limitRule{rate: 1, interval: time.Hour})
	holder := insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	endAdmitted(t, db)
	require.NoError(t, r.passGate(t.Context(), []string{"q"}, false))
	require.LessOrEqual(t, r.gate.sleep(time.Minute), gateSleep)
	mustExec(t, db, `UPDATE jobs SET state = 'available', hold_reason = NULL, held_at = NULL, scheduled_at = $1 WHERE id = $2`,
		time.Now().Add(startsAhead), holder[1])
	r.gate.asked = time.Time{}
	require.NoError(t, r.passGate(t.Context(), []string{"q"}, false))
	assert.LessOrEqual(t, r.gate.sleep(time.Minute), gateSleep)
}

func TestRunUntilIdleWithoutLimitsAsksNothingOfTheGate(t *testing.T) {
	t.Parallel()
	pendingOnlySuite(t, sqliteOpener)
}

// pendingOnlySuite drains a queue whose one job is due a while later. Nothing is held, so the gate
// is asked once in each refresh, as by a Runner that runs on.
func pendingOnlySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	var asked atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(query, "WITH asked(queue)") {
			asked.Add(1)
		}
		return nil
	}})
	_, err := Enqueue(t.Context(), NewClient(db), "limited", nil, InsertOpts{Queue: "q", ScheduleAt: new(time.Now().Add(time.Second))})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	began := time.Now()
	require.NoError(t, limitedRunner(t, db, 0, []string{"q"}).RunUntilIdle(ctx))
	assert.LessOrEqual(t, asked.Load(), 1+int32(time.Since(began)/gateRefresh))
}

func TestWakeByHandOpensTheGate(t *testing.T) {
	t.Parallel()
	wakeByHandSuite(t, sqliteOpener)
}

// wakeByHandSuite inserts a job under a limit on a transaction that can't tell of its commit, and
// wakes its queue by hand once it has, as a host does. It runs at once, though the runner had found
// no job held and polls once a minute. A wake with no job held costs the runner one question.
func wakeByHandSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	hub := NewWakeups()
	var asked atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(query, "WITH asked(queue)") {
			asked.Add(1)
		}
		return nil
	}})
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Wakeups, cfg.PollInterval = hub, time.Minute })
	running(t, r)
	soon(t, func() bool { return asked.Load() == 1 }, "the runner has asked")
	began := time.Now()
	hub.Wake(t.Context(), "q")
	soon(t, func() bool { return asked.Load() == 2 }, "it asks again")
	time.Sleep(100 * time.Millisecond)
	assert.LessOrEqual(t, asked.Load(), 2+int32(time.Since(began)/gateRefresh), "once")
	assert.Greater(t, r.gate.sleep(time.Minute), gateSleep)

	tx := beginTx(t, db)
	_, err := Insert(t.Context(), NewClient(db), limitedArgs{}, InsertOpts{Exec: tx, Queue: "q", Limit: customer})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	began = time.Now()
	hub.Wake(t.Context(), "q")
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 1 }, "the job runs")
	assert.Less(t, time.Since(began), gateRefresh-time.Second)
}

func TestRemoteWakesAskTheGateOnceASecond(t *testing.T) {
	t.Parallel()
	remoteWakesSuite(t, sqliteOpener)
}

// remoteWakesSuite wakes an idle runner 200 times in a second from another process, as the inserts
// of a busy fleet do. No job is under a limit, and the gate asks for one once a second at most.
func remoteWakesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	hub := NewWakeups()
	var claims, gate atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		switch {
		case strings.Contains(query, "ORDER BY priority, scheduled_at"):
			claims.Add(1)
		case gateStatement(query):
			gate.Add(1)
		}
		return nil
	}})
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Wakeups, cfg.PollInterval = hub, time.Minute })
	require.NoError(t, r.checkSchema(t.Context()))
	gate.Store(0)
	began := time.Now()
	running(t, r)
	soon(t, func() bool { return claims.Load() == 1 }, "the runner is idle")
	for range 200 {
		hub.wakeRemote([]string{"q"})
		time.Sleep(5 * time.Millisecond)
	}
	assert.Greater(t, claims.Load(), int32(20), "the wakes reach the runner")
	assert.LessOrEqual(t, gate.Load(), 1+int32(time.Since(began)/gateSleep))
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
		_ = limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Logger = quietLogger() }).Run(ctx)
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
	storeRule(t, db, customer.Name, limitRule{rate: 100, interval: time.Second})
	storeRuleOf(t, db, customer.Name, "override", "key", capped.Key, limitRule{maxConcurrent: 1})
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: capped})
	mustExec(t, db, `UPDATE jobs SET hold_reason = 'limit', hold_until = NULL`)
	require.NoError(t, releaseKeys(t.Context(), db, []LimitKey{customer, capped}))
	assert.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, customer))
	assert.Equal(t, map[string]int{"available": 1}, statesOf(t, db, capped))
}

// TestSweepFindsDueJobsWithAHostsDriver sweeps SQLite with a Driver of the host's own, which
// names no database, by a clock whose zone is west of UTC. The times that the gate asks with are
// written in UTC as any others are, so it finds the job that is due.
func TestSweepFindsDueJobsWithAHostsDriver(t *testing.T) {
	t.Parallel()
	db := limitedDB(t, sqliteOpener, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	west := time.Now().Add(time.Second).In(time.FixedZone("UTC-7", -7*60*60))
	_, err := SweepWithOptions(fixedClockCtx(west), WrapSQL(db.sql), SweepOpts{Driver: hostsDriver{driverForTest(t, db)}})
	require.NoError(t, err)
	assert.Equal(t, map[string]int{"available": 1}, statesOf(t, db, customer))
}

// hostsDriver is a Driver that says nothing of the one it wraps.
type hostsDriver struct{ Driver }

// TestLimitNameRefusesAnEqualsSign inserts on each path a job under a limit whose name reads as
// one with its key.
func TestLimitNameRefusesAnEqualsSign(t *testing.T) {
	t.Parallel()
	for path, insert := range limitedInsertPaths() {
		t.Run(path, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			_, err := insert(t, db, InsertOpts{Limit: LimitKey{Name: "customer=42"}})
			require.ErrorContains(t, err, `an "=" in its name`)
			id, err := insert(t, newDB(t), InsertOpts{Limit: LimitKey{Name: "customer", Key: "a=b"}})
			require.NoError(t, err, "a key may have one")
			assert.NotEmpty(t, id)
		})
	}
}
