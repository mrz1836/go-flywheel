package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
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
	storeRule(t, db, customer.Name, LimitRule{Rate: 10, Interval: time.Second})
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

func TestLimitRetryGivesPlaceBack(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, sqliteOpener, Result{}, errors.New("no"))
}

func TestLimitSnoozeGivesPlaceBack(t *testing.T) {
	t.Parallel()
	givenBackSuite(t, sqliteOpener, Result{Snooze: new(time.Hour)}, nil)
}

// givenBackSuite has the first job of a key with one place end its attempt with result and err,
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

func TestInterruptedJobKeepsPlace(t *testing.T) {
	t.Parallel()
	interruptedPlaceSuite(t, sqliteOpener)
}

// interruptedPlaceSuite stops a runner at its work: the job goes back to the queue with its place,
// and the next one waits on.
func interruptedPlaceSuite(t *testing.T, open dbOpener) {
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

func TestExpiredJobGivesPlaceBackWithoutScheduler(t *testing.T) {
	t.Parallel()
	expiredHolderSuite(t, sqliteOpener)
}

// expiredHolderSuite has the job with the only place expire unclaimed, on a queue that nobody
// serves, while a runner of another queue runs, and nothing else. The next job runs.
func expiredHolderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	insertLimited(t, db, 1, InsertOpts{Queue: "elsewhere", ExpiresIn: 200 * time.Millisecond})
	passGate(t, db)
	insertLimited(t, db, 1, InsertOpts{Queue: "q"})
	expired := &expiryRecorder{}
	running(t, limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Observer = expired }))
	soon(t, func() bool { return statesOf(t, db, customer)["succeeded"] == 1 }, "the next job runs")
	assert.Equal(t, map[string]int{"expired": 1, "succeeded": 1}, statesOf(t, db, customer))
	assert.Len(t, expired.jobs(), 1, "the runner's Observer hears of it")
}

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
		rule LimitRule
		// stopped is how many get in before the runner starts.
		stopped int
	}{
		"a rate":              {LimitRule{Rate: 300, Interval: time.Second}, 601},
		"a full batch":        {LimitRule{}, letInBatch},
		"a burst and its end": {LimitRule{Rate: 300, Interval: time.Second, Burst: 50}, 650},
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
			r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.Concurrency = 8 }) // each slot can take a connection
			require.NoError(t, r.RunUntilIdle(ctx))
			assert.Equal(t, map[string]int{"succeeded": jobs}, statesOf(t, db, customer))
		})
	}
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
			asked := countSent(t, db, func(query string) bool { return strings.Contains(query, "held_at IS NOT NULL") })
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
	claims := countSent(t, db, func(query string) bool { return strings.Contains(query, "ORDER BY priority, scheduled_at") })
	other := countSent(t, db, func(query string) bool {
		return strings.Contains(query, "job_keys") || strings.Contains(query, "held_at") || strings.Contains(query, "job_limits")
	})
	r := limitedRunner(t, db, 0, []string{"q"}, func(cfg *RunnerConfig) { cfg.PollInterval = time.Millisecond })
	require.NoError(t, r.checkSchema(t.Context()))
	other.Store(0)
	began := time.Now()
	running(t, r)
	soon(t, func() bool { return claims.Load() > 100 }, "the runner polls")
	assert.LessOrEqual(t, other.Load(), 1+int32(time.Since(began)/gateRefresh))
}

func TestGroupWaitsForLimitedChildren(t *testing.T) {
	t.Parallel()
	limitedGroupSuite(t, sqliteOpener)
}

// limitedGroupSuite has a job split its work into children of a key with one place, one of which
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

// heldStepSuite runs the jobs of a key with one place one step at a time, by a clock that stands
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
	endLetIn(t, db)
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

func TestRunUntilIdleFillsFreedPlacesBesideALongJob(t *testing.T) {
	t.Parallel()
	busyPoolSuite(t, sqliteOpener)
}

// busyPoolSuite drains a queue of which one job, under no limit, works until all others have run:
// those of a key with one place, each of which the one before lets in, and those of a key that a
// rate has start one after the other.
func busyPoolSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := limitedDB(t, open, 1)
	paced := LimitKey{Name: "paced", Key: "7"}
	storeRule(t, db, paced.Name, LimitRule{Rate: 1, Interval: 700 * time.Millisecond})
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
	storeRule(t, db, customer.Name, LimitRule{Rate: 1, Interval: 900 * time.Millisecond})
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
	storeRule(t, db, customer.Name, LimitRule{MaxConcurrent: 2, Rate: 1, Interval: 1700 * time.Millisecond})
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
	require.Len(t, endLetIn(t, db), 2)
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
	storeRule(t, db, customer.Name, LimitRule{Rate: 1, Interval: time.Hour})
	holder := insertLimited(t, db, 2, InsertOpts{Queue: "q"})
	passGate(t, db)
	endLetIn(t, db)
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
	asked := countSent(t, db, func(query string) bool { return strings.Contains(query, "WITH asked(queue)") })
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
	asked := countSent(t, db, func(query string) bool { return strings.Contains(query, "WITH asked(queue)") })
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
	claims := countSent(t, db, func(query string) bool { return strings.Contains(query, "ORDER BY priority, scheduled_at") })
	gate := countSent(t, db, gateStatement)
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

// TestHoldsActivityIsNotLateWithABacklog proves the activity that lets in the held jobs stops early enough
// for its next turn when more wait than it can look at in one, and so logs no warning each second.
func TestHoldsActivityIsNotLateWithABacklog(t *testing.T) {
	t.Parallel()
	db, now := newDB(t), time.Now().Add(-time.Minute)
	mustExec(t, db, `WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < $1)
		INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata, executor_class,
			limit_name, limit_key, hold_reason, hold_until, held_at)
		SELECT 'job-' || i, $2, $3, $4, 'limited', 'q', '{}', 'held', 25, '[]', '{}', '', 'customer', '', 'due', $5, $6 FROM s`,
		8*gateBatch, now, now, now, now, now)
	var passes atomic.Int64
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.HasPrefix(query, "DELETE FROM job_key_nudges") { // once a pass
			passes.Add(1)
			time.Sleep(600 * time.Millisecond)
		}
		return nil
	}})
	sched := newScheduler(t, db)
	sched.tickInterval = 5 * time.Second // of which the passes may take half
	acts := sched.activities()
	holds := acts[slices.IndexFunc(acts, func(a *activity) bool { return a.name == "holds" })]
	holds.scope = nil // as on the leader
	handler := &captureHandler{}
	holds.tick(t.Context(), slog.New(handler))
	assert.False(t, handler.has(slowPassMessage))
	assert.Positive(t, countRows(t, db, "jobs WHERE state = 'held'"), "there is a backlog left")
	assert.GreaterOrEqual(t, passes.Load(), int64(2), "and it has used its time")
}
