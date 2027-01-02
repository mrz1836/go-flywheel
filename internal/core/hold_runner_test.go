package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of a Runner whose jobs are under a limit, and of the Scheduler beside it. The
// PostgreSQL mirror is hold_runner_pg_test.go.

// limitedRunner is a Runner of four slots over queue, whose workers work for a while.
func limitedRunner(t testing.TB, db Executor, work time.Duration, queues []string, change ...func(*RunnerConfig)) *Runner {
	t.Helper()
	reg := NewRegistry()
	Register(reg, limitedWorker{work: work})
	return rwRunner(t, db, reg, append([]func(*RunnerConfig){func(cfg *RunnerConfig) {
		cfg.Queues, cfg.Concurrency, cfg.PollInterval = queues, 4, 10*time.Millisecond
	}}, change...)...)
}

// running runs r until the returned function is called, which waits for it to end.
func running(t testing.TB, r *Runner) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	wg.Go(func() { _ = r.Run(ctx) })
	stop = func() {
		r.Stop()
		wg.Wait()
		cancel()
	}
	t.Cleanup(stop)
	return stop
}

// soon waits for is to hold, for as long as a loaded machine may need.
func soon(t testing.TB, is func() bool, what string) {
	t.Helper()
	require.Eventually(t, is, 30*time.Second, 5*time.Millisecond, what)
}

// arrives waits for ch to close, as soon does.
func arrives(t testing.TB, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(30 * time.Second):
		t.Fatal("never happened: " + what)
	}
}

// mostAtOnce is the most runs of one key that overlapped, by the times that the runs recorded.
func mostAtOnce(t testing.TB, db Executor) int64 {
	t.Helper()
	return queryInt(t, db, `
WITH runs AS (
    SELECT j.limit_name || '/' || j.limit_key AS key, r.started_at, r.finished_at
    FROM job_runs r JOIN jobs j ON j.id = r.job_id WHERE r.finished_at IS NOT NULL AND NOT r.superseded AND j.limit_name IS NOT NULL
), moves AS (
    SELECT key, started_at AS at, 1 AS d FROM runs UNION ALL SELECT key, finished_at, -1 FROM runs
)
SELECT COALESCE(max(n), 0) FROM (SELECT sum(d) OVER (PARTITION BY key ORDER BY at, d) AS n FROM moves) s`)
}

func TestLimitCapsConcurrencyPerKey(t *testing.T) {
	t.Parallel()
	capSuite(t, sqliteOpener)
}

// capSuite runs 300 jobs of 3 keys on 2 queues with 4 runners and no Scheduler, one in ten of
// which fails first. Never more than 2 of a key run at once, and all finish.
func capSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 2)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	items := make([]BatchItem, 300)
	for i := range items {
		args := `{}`
		if i%10 == 0 {
			args = `{"Fail":1}`
		}
		items[i] = BatchItem{Kind: "limited", Args: []byte(args), Opts: InsertOpts{
			Queue: fmt.Sprint("q", i%2), Limit: LimitKey{Name: customer.Name, Key: fmt.Sprint("c", i%3)},
		}}
	}
	_, err := InsertMany(ctx, NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	hub := NewWakeups()
	var wg sync.WaitGroup
	for range 4 {
		r := limitedRunner(t, db, 3*time.Millisecond, []string{"q0", "q1"}, func(cfg *RunnerConfig) { cfg.Wakeups = hub })
		wg.Go(func() { assert.NoError(t, r.RunUntilIdle(ctx)) })
	}
	wg.Wait()
	assert.EqualValues(t, 300, countRows(t, db, "jobs WHERE state = 'succeeded'"))
	assert.EqualValues(t, 330, countRows(t, db, "job_runs"))
	assert.EqualValues(t, 2, mostAtOnce(t, db))
}

func TestLimitRatePacesStarts(t *testing.T) {
	t.Parallel()
	rateSuite(t, sqliteOpener)
}

// rateSuite holds 50 jobs to 10 a second with a burst of 1. They are due 100 ms apart, however
// often the gate looks.
func rateSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	storeRule(t, db, customer.Name, limitRule{rate: 10, interval: time.Second})
	insertLimited(t, db, 50, InsertOpts{Queue: "q"})
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	began := time.Now()
	require.NoError(t, limitedRunner(t, db, 0, []string{"q"}).RunUntilIdle(ctx))
	assert.Greater(t, time.Since(began), 4800*time.Millisecond, "49 gaps of 100 ms")
	jobs := loadJobs(t, db, "state = 'succeeded' ORDER BY scheduled_at")
	require.Len(t, jobs, 50)
	for i := range jobs[1:] {
		require.InDelta(t, 100*time.Millisecond, jobs[i+1].ScheduledAt.Sub(jobs[i].ScheduledAt), float64(time.Microsecond))
	}
}

func TestLimitRetryGivesSlotBack(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, sqliteOpener, Result{}, errors.New("no"))
}

func TestLimitSnoozeGivesSlotBack(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, sqliteOpener, Result{Snooze: new(time.Hour)}, nil)
}

// givenBackSuite has the first job of a key with one slot end its attempt with result and err,
// which puts it off for an hour. The second runs meanwhile.
func givenBackSuite(t *testing.T, open dbOpener, result Result, err error) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	reg := NewRegistry()
	var ran atomic.Int32
	RegisterFunc(reg, func(context.Context, *Job[limitedArgs]) (Result, error) {
		if ran.Add(1) == 1 {
			return result, err
		}
		return Result{}, nil
	})
	running(t, rwRunner(t, db, reg, func(cfg *RunnerConfig) {
		cfg.Queues, cfg.RetryBackoffBase, cfg.MaxRetryBackoff = []string{"q"}, time.Hour, time.Hour
	}))
	soon(t, func() bool { return ran.Load() == 2 && statesOf(t, db, customer)["succeeded"] == 1 }, "the second job runs")
	assert.Equal(t, map[string]int{"succeeded": 1, "held:due": 1}, statesOf(t, db, customer))
}

func TestInterruptedJobKeepsSlot(t *testing.T) {
	t.Parallel()
	interruptedSlotSuite(t, sqliteOpener)
}

// interruptedSlotSuite stops a runner at its work: the job goes back to the queue with its slot,
// and the next one waits on.
func interruptedSlotSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	first := insertLimited(t, db, 2, InsertOpts{Queue: "q"})[0]
	started := make(chan struct{})
	reg := NewRegistry()
	RegisterFunc(reg, func(ctx context.Context, _ *Job[limitedArgs]) (Result, error) {
		close(started)
		<-ctx.Done()
		return Result{}, context.Cause(ctx)
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var wg sync.WaitGroup
	wg.Go(func() { _ = rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Queues = []string{"q"} }).Run(ctx) })
	arrives(t, started, "the worker has started")
	cancel()
	wg.Wait()
	assert.Equal(t, []string{first}, jobsIn(t, db, StateAvailable))
	assert.Equal(t, 1, statesOf(t, db, customer)["available"])
	assert.Equal(t, string(OutcomeInterrupted), loadRuns(t, db, "job_id = $1", first)[0].Outcome)
}

func TestExpiredJobGivesSlotBackWithoutScheduler(t *testing.T) {
	t.Parallel()
	expiredHolderSuite(t, sqliteOpener)
}

// expiredHolderSuite has the job with the only slot expire unclaimed, on a queue that nobody
// serves, while a runner of another queue runs, and nothing else. The next job runs.
func expiredHolderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "elsewhere", ExpiresIn: 200 * time.Millisecond})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	var expired atomic.Int32
	running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) {
		cfg.Observer = &expiryCounter{n: &expired}
	}))
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 1 }, "the next job runs")
	assert.Equal(t, map[string]int{"expired": 1, "succeeded": 1}, statesOf(t, db, customer))
	assert.EqualValues(t, 1, expired.Load(), "the runner's Observer hears of it")
}

// expiryCounter is an Observer that counts the jobs that expired.
type expiryCounter struct {
	noopObserver

	n *atomic.Int32
}

func (o *expiryCounter) OnExpire(_ context.Context, ev ExpireEvent) { o.n.Add(int32(len(ev.Jobs))) }

func TestRateOnlyKeyNeverStalls(t *testing.T) {
	t.Parallel()
	uncappedSuite(t, sqliteOpener)
}

// uncappedSuite has a key whose jobs' ends release nothing, since it has no cap. Its jobs are let
// in until the gate stops, for the unclaimed ones of a rate, or for a full batch of a key that
// has lost its rule. Then a runner starts, and runs all of them with no Scheduler.
func uncappedSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		rule limitRule
		// stopped is how many get in before the runner starts.
		stopped int
	}{
		"a rate":              {limitRule{rate: 300, interval: time.Second}, 601},
		"a full batch":        {limitRule{}, admitBatch},
		"a burst and its end": {limitRule{rate: 300, interval: time.Second, burst: 50}, 650},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			const jobs = 1100
			db := limitedDB(t, open, 1)
			items := make([]BatchItem, jobs)
			for i := range items {
				items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", Limit: customer}}
			}
			_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
			require.NoError(t, err)
			passGate(t, db)
			require.Equal(t, map[string]int{"available": 1, "held:limit": jobs - 1}, statesOf(t, db, customer))
			storeRule(t, db, customer.Name, tc.rule)
			mustExec(t, db, `UPDATE jobs SET state = 'held', hold_reason = 'due', hold_until = $1, held_at = $2
				WHERE state = 'available'`, time.Now(), time.Now())
			for range 10 { // each pass but the first is for the key's wake
				_, err := gatePass(t.Context(), db, nil, 0)
				require.NoError(t, err)
				if statesOf(t, db, customer)["available"] >= tc.stopped {
					break
				}
			}
			require.Equal(t, tc.stopped, statesOf(t, db, customer)["available"])
			ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
			defer cancel()
			r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Concurrency = 32 })
			require.NoError(t, r.RunUntilIdle(ctx))
			assert.Equal(t, map[string]int{"succeeded": jobs}, statesOf(t, db, customer))
		})
	}
}

func TestFailedReleaseIsTriedAgain(t *testing.T) {
	t.Parallel()
	failedReleaseSuite(t, sqliteOpener)
}

// failedReleaseSuite fails every release for a second and a half. The result of the attempt that
// freed the slot stands, one line says what is wrong, and the next job runs once the database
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

func TestGateGoesOnWhileThereIsMore(t *testing.T) {
	t.Parallel()
	backlogSuite(t, sqliteOpener)
}

// backlogSuite has more due jobs of a full key than three passes take, before a job of another
// key. A runner gets to that one pass by pass, though it claims nothing in between, and doesn't
// sleep as it does when a pass has left nothing.
func backlogSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "elsewhere"})
	passGate(t, db)
	items := make([]BatchItem, 3*gateBatch+100)
	for i := range items {
		items[i] = BatchItem{Kind: "limited", Opts: InsertOpts{Queue: "q", Limit: customer}}
	}
	_, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	last := insertLimited(t, db, 1, InsertOpts{Queue: "q", Limit: LimitKey{Name: customer.Name, Key: "another"}})[0]
	var (
		mu     sync.Mutex
		passes []time.Time
	)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		mu.Lock()
		defer mu.Unlock()
		if isKeyLock(query) && len(passes) < 4 {
			passes = append(passes, time.Now())
		}
		return nil
	}})
	stop := running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.PollInterval = time.Minute }))
	soon(t, func() bool { return jobState(t, db, last) == string(StateSucceeded) }, "the other key's job runs")
	stop()
	assert.Equal(t, map[string]int{"available": 1, "held:limit": len(items)}, statesOf(t, db, customer))
	require.Len(t, passes, 4)
	assert.Less(t, min(passes[1].Sub(passes[0]), passes[2].Sub(passes[1]), passes[3].Sub(passes[2])), gateSleep)
}

func TestCompleteTxReleasesTheKey(t *testing.T) {
	t.Parallel()
	completedSlotSuite(t, sqliteOpener)
}

// completedSlotSuite has workers complete their jobs in transactions of their own. The jobs of a
// key with one slot run one after the other, and nothing but the releases makes the loop go on.
// The last worker works on after its commit: the heartbeat finds that, and lets the next job in
// meanwhile.
func completedSlotSuite(t *testing.T, open dbOpener) {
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

func TestWakeSaysThatAJobIsHeld(t *testing.T) {
	t.Parallel()
	heldWakeSuite(t, sqliteOpener)
}

// heldWakeSuite inserts jobs under a limit while a runner sleeps for a minute and has found that
// no job is held. Their wake says that they are, so they run at once: of an insert, of a chunk,
// and of a transaction, once that has committed.
func heldWakeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	opts := InsertOpts{Queue: "q", Limit: customer}
	for name, insert := range map[string]func(ctx context.Context, db Executor, c *Client) error{
		"an insert": func(ctx context.Context, _ Executor, c *Client) error {
			_, err := Insert(ctx, c, limitedArgs{}, opts)
			return err
		},
		"a chunk": func(ctx context.Context, _ Executor, c *Client) error {
			_, err := InsertManyTyped(ctx, c, make([]limitedArgs, 3), opts, BatchOpts{})
			return err
		},
		"a transaction": func(ctx context.Context, db Executor, c *Client) error {
			return inTx(ctx, db, func(ex Executor) error {
				opts := opts
				opts.Exec = ex
				_, err := Insert(ctx, c, limitedArgs{}, opts)
				return err
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := limitedDB(t, open, 1)
			hub := NewWakeups()
			var asked atomic.Int32
			hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if strings.Contains(query, "held_at IS NOT NULL") {
					asked.Add(1)
				}
				return nil
			}})
			running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) {
				cfg.Wakeups, cfg.PollInterval = hub, time.Minute
			}))
			soon(t, func() bool { return asked.Load() == 1 }, "the runner has asked")
			began := time.Now()
			require.NoError(t, insert(t.Context(), db, NewClientWithOptions(db, ClientOpts{Wakeups: hub})))
			soon(t, func() bool { return countRows(t, db, "jobs WHERE state <> 'succeeded'") == 0 }, "the jobs run")
			assert.Less(t, time.Since(began), gateRefresh, "no question of its own told the runner")
		})
	}
}

func TestGateCostsNothingWithoutHeldJobs(t *testing.T) {
	t.Parallel()
	unusedGateSuite(t, sqliteOpener)
}

// unusedGateSuite polls a hundred times with no job held. One read asks whether any is, and no
// iteration sends anything else that it didn't before there were limits.
func unusedGateSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	var claims, other atomic.Int32
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		switch {
		case strings.Contains(query, "ORDER BY priority, scheduled_at"):
			claims.Add(1)
		case strings.Contains(query, "job_keys"), strings.Contains(query, "held_at"), strings.Contains(query, "job_limits"):
			other.Add(1)
		}
		return nil
	}})
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.PollInterval = time.Millisecond })
	require.NoError(t, r.checkSchema(t.Context()))
	other.Store(0)
	began := time.Now()
	running(t, r)
	soon(t, func() bool { return claims.Load() > 100 }, "the runner polls")
	assert.LessOrEqual(t, other.Load(), 1+int32(time.Since(began)/gateRefresh))
}

func TestHoldSearchGoesBackToTheLast(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	var search holdSearch
	assert.Zero(t, search.back(t.Context(), db), "SQLite keeps nothing of a hold that is over")

	ctx, pg := t.Context(), postgresDialect{}
	assert.Zero(t, search.back(ctx, pg), "the first goes all the way")
	search.leftNothing(time.Now().Add(-2*time.Second), 0)
	assert.InDelta(t, 3*time.Second, search.back(ctx, pg), float64(time.Second/2), "a second before the last")
	assert.Zero(t, search.back(fixedClockCtx(time.Now()), pg), "a clock of its own may go anywhere")
	search.full = time.Now().Add(-gateRefresh)
	assert.Zero(t, search.back(ctx, pg), "every so often it goes all the way")
	search.leftNothing(time.Now(), time.Second)
	assert.Zero(t, search.back(ctx, pg), "until one that did has left nothing")
	search.leftNothing(time.Now(), 0)
	assert.NotZero(t, search.back(ctx, pg))
}

// postgresDialect is an executor of which only the dialect is asked.
type postgresDialect struct{ Executor }

func (postgresDialect) Dialect() Dialect { return DialectPostgres }

func TestGroupWaitsForLimitedChildren(t *testing.T) {
	t.Parallel()
	limitedGroupSuite(t, sqliteOpener)
}

// limitedGroupSuite has a job split its work into children of a key with one slot, one of which
// fails first. What follows them runs once, after the last, which the others were held for.
func limitedGroupSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	reg := NewRegistry()
	Register(reg, limitedWorker{})
	RegisterKindFunc(reg, "split", func(context.Context, *Job[struct{}]) (Result, error) {
		res := Result{OnChildrenEnd: []Continuation{{On: EndSuccess, Kind: "join", Args: struct{}{}}}}
		for i := range 4 {
			res.FollowUps = append(res.FollowUps, FollowUp{Kind: "limited", Args: limitedArgs{Fail: i % 2}, Parent: true, Limit: customer})
		}
		return res, nil
	})
	var joined []int
	RegisterKindFunc(reg, "join", func(context.Context, *Job[struct{}]) (Result, error) {
		joined = append(joined, statesOf(t, db, customer)["succeeded"])
		return Result{}, nil
	})
	_, err := Enqueue(t.Context(), NewClient(db), "split", nil, InsertOpts{})
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	require.NoError(t, rwRunner(t, db, reg).RunUntilIdle(ctx))
	assert.Equal(t, []int{4}, joined)
	assert.EqualValues(t, 1, mostAtOnce(t, db))
}

func TestStepRunnerFindsHeldJobs(t *testing.T) {
	t.Parallel()
	heldStepSuite(t, sqliteOpener)
}

// heldStepSuite runs the jobs of a key with one slot one step at a time, by a clock that stands
// still, and then one that is asked for by its id, which waits for its key too.
func heldStepSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	ctx := clockCtx(t.Context(), clock.NewFixedClock(time.Now().Truncate(time.Microsecond)))
	ids := make([]string, 4)
	for i := range ids {
		var err error
		ids[i], err = Insert(ctx, NewClient(db), limitedArgs{}, InsertOpts{Limit: customer, Priority: i + 1})
		require.NoError(t, err)
	}
	reg := NewRegistry()
	Register(reg, limitedWorker{})
	r := rwRunner(t, db, reg)
	require.EqualError(t, WhyNotClaimed(ctx, r, ids[0]), "jobs: job "+ids[0]+" waits for its limit customer=42 to let it in")
	assert.Equal(t, 4, statesOf(t, db, customer)["held:due"], "a question changes nothing")
	for _, id := range ids[:2] {
		got, ran, err := StepRunner(ctx, r)
		require.NoError(t, err)
		require.True(t, ran)
		assert.Equal(t, id, got)
	}
	_, err := StepRunnerJob(ctx, r, ids[3])
	require.EqualError(t, err, "jobs: job "+ids[3]+" waits for its limit customer=42 to let it in")
	ran, err := StepRunnerJob(ctx, r, ids[2])
	require.NoError(t, err)
	assert.True(t, ran)
	got, ran, err := StepRunner(ctx, r)
	require.NoError(t, err)
	assert.True(t, ran)
	assert.Equal(t, ids[3], got)
	_, ran, err = StepRunner(ctx, r)
	require.NoError(t, err)
	assert.False(t, ran)
}

func TestSchedulerLetsHeldJobsIn(t *testing.T) {
	t.Parallel()
	holdsActivitySuite(t, sqliteOpener)
}

// holdsActivitySuite runs a Scheduler alone. Its holds activity lets in the jobs that are due, on
// any queue, and not one whose release was missed. Its sweep does that, at the cadence of the
// sweep.
func holdsActivitySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	schedule := func(tick, sweep time.Duration) (stop func()) {
		s := newSchedulerCfg(t, SchedulerConfig{
			DB: db, Client: NewClient(db), Driver: driverForTest(t, db), TickInterval: tick, SweepInterval: sweep,
		})
		ctx, cancel := context.WithCancel(t.Context())
		var wg sync.WaitGroup
		wg.Go(func() { _ = s.Run(ctx) })
		return func() { cancel(); wg.Wait() }
	}
	stop := schedule(20*time.Millisecond, time.Hour)
	insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	want := map[string]int{"available": 1, "held:limit": 1}
	soon(t, func() bool { return maps.Equal(want, statesOf(t, db, customer)) }, "one is let in, and the other waits")
	endAdmitted(t, db)
	time.Sleep(200 * time.Millisecond)
	assert.Equal(t, map[string]int{"succeeded": 1, "held:limit": 1}, statesOf(t, db, customer))
	stop()
	defer schedule(time.Hour, 20*time.Millisecond)()
	soon(t, func() bool { return statesOf(t, db, customer)["available"] == 1 }, "the sweep lets it in")
}

func TestHoldsNeedTheirTables(t *testing.T) {
	t.Parallel()
	holdTablesSuite(t, sqliteOpener)
}

// holdTablesSuite starts a Runner and a Scheduler on a database that lacks a table of the gate's.
// Each refuses.
func holdTablesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, table := range []string{"job_limits", "job_keys", "job_key_nudges"} {
		t.Run(table, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			mustExec(t, db, `DROP TABLE `+table)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			err := limitedRunner(t, db, 0, []string{"q"}).Run(ctx)
			require.ErrorIs(t, err, ErrSchemaOutdated)
			require.ErrorContains(t, err, table)
			s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db)})
			err = s.Run(ctx)
			require.ErrorIs(t, err, ErrSchemaOutdated)
			require.ErrorContains(t, err, table)
		})
	}
}
