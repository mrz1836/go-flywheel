package core

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file run a Runner of several slots on a real database. On SQLite
// its claims, renewals and finalizes take turns at the file, and only the workers run
// side by side. The suites run on PostgreSQL too, from the package's _pg_test.go files.

// meeting returns a worker whose first n jobs each wait until all of them run at once,
// and a little longer, in which a job too many would start too; and the most jobs of it
// that have run at once.
func meeting(n int32) (work func(context.Context, *Job[busyArgs]) (Result, error), peak *atomic.Int32) {
	var in, running atomic.Int32
	peak = &atomic.Int32{}
	all := make(chan struct{})
	return func(ctx context.Context, _ *Job[busyArgs]) (Result, error) {
		now := running.Add(1)
		defer running.Add(-1)
		for most := peak.Load(); now > most && !peak.CompareAndSwap(most, now); {
			most = peak.Load()
		}
		if in.Add(1) == n {
			time.AfterFunc(50*time.Millisecond, func() { close(all) })
		}
		select {
		case <-all:
			return Result{}, nil
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
	}, peak
}

// insertBusy enqueues n busyArgs jobs on db.
func insertBusy(t *testing.T, db Executor, n int) {
	t.Helper()
	items := make([]BatchItem, n)
	for i := range items {
		items[i] = BatchItem{Kind: busyArgs{}.Kind(), Args: fmt.Appendf(nil, `{"n":%d}`, i)}
	}
	res, err := InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	require.Equal(t, n, res.Inserted)
}

// requireEachRanOnce asserts that all n jobs of db succeeded, each in the one
// attempt it had.
func requireEachRanOnce(t *testing.T, db Executor, n int) {
	t.Helper()
	assert.EqualValues(t, n, countJobsInState(t, db, StateSucceeded))
	assert.EqualValues(t, n, countRows(t, db, "job_runs WHERE outcome = 'success' AND superseded = 0"))
	assert.EqualValues(t, n, countRows(t, db, "job_runs"))
}

// TestRunnerSQLiteRunsJobsSideBySide proves a Runner on SQLite runs as many jobs
// at once as its Concurrency says, and never more, however it came by its driver, whatever it
// claims at a time, and on whatever it was given to reach the database.
func TestRunnerSQLiteRunsJobsSideBySide(t *testing.T) {
	t.Parallel()
	const slots = 4
	for name, open := range map[string]func(t *testing.T) RunnerConfig{
		"the driver the dialect selects": func(t *testing.T) RunnerConfig {
			t.Helper()
			return RunnerConfig{DB: newDB(t)}
		},
		"a driver of its own": func(t *testing.T) RunnerConfig {
			t.Helper()
			db := newDB(t)
			return RunnerConfig{DB: db, Driver: mustSQLiteDriver(t, db)}
		},
		"a wrapped driver": func(t *testing.T) RunnerConfig {
			t.Helper()
			db := newDB(t)
			return RunnerConfig{DB: db, Driver: wrapDriver(mustSQLiteDriver(t, db))}
		},
		"one job a claim": func(t *testing.T) RunnerConfig {
			t.Helper()
			return RunnerConfig{DB: newDB(t), ClaimBatchSize: 1}
		},
		"a claim larger than the slots": func(t *testing.T) RunnerConfig {
			t.Helper()
			return RunnerConfig{DB: newDB(t), ClaimBatchSize: 2 * slots}
		},
		"a pool of one connection": func(t *testing.T) RunnerConfig {
			t.Helper()
			db := newDB(t)
			db.sql.SetMaxOpenConns(1)
			return RunnerConfig{DB: db}
		},
		"one connection of the caller's": func(t *testing.T) RunnerConfig {
			t.Helper()
			conn, err := newDB(t).sql.Conn(t.Context())
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			return RunnerConfig{DB: WrapSQL(conn, WithDialect(DialectSQLite))}
		},
		"a database in memory": func(t *testing.T) RunnerConfig {
			t.Helper()
			return RunnerConfig{DB: newSingleConnMemoryDB(t)}
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			cfg := open(t)
			const jobs = 10 * slots
			insertBusy(t, cfg.DB, jobs)
			reg := NewRegistry()
			work, peak := meeting(slots)
			RegisterFunc(reg, work)
			cfg.Registry, cfg.Queues, cfg.Concurrency = reg, []string{defaultQueue}, slots
			cfg.PollInterval, cfg.HeartbeatInterval = 2*time.Millisecond, 5*time.Millisecond
			r, err := NewRunner(cfg)
			require.NoError(t, err)
			require.NoError(t, drain(t, r))
			assert.EqualValues(t, slots, peak.Load(), "the most that ran at once")
			requireEachRanOnce(t, cfg.DB, jobs)
		})
	}
}

// TestSlowJobDoesNotBlockQuickOnes proves a job that takes long holds one slot and
// no more: the jobs behind it finish while it runs.
func TestSlowJobDoesNotBlockQuickOnes(t *testing.T) {
	t.Parallel()
	stragglerSuite(t, newDB(t), 2, 10)
}

// TestTimedOutDrainLeavesItsJobsToTheSweep runs the suite on SQLite.
func TestTimedOutDrainLeavesItsJobsToTheSweep(t *testing.T) {
	t.Parallel()
	abandonedDrainSuite(t, newDB(t))
}

// TestQueueCapLowersSlotsOnSQLite proves a queue's concurrency cap lowers how many
// jobs a Runner runs at once, and that all its slots come back when it is cleared.
func TestQueueCapLowersSlotsOnSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	client := NewClient(db)
	for i := range 40 {
		_, err := Insert(t.Context(), client, peakArgs{N: i}, InsertOpts{})
		require.NoError(t, err)
	}
	w := newCapWorker()
	r := capRunner(t, db, mustSQLiteDriver(t, db), w, capRefresh, defaultQueue)
	stop := runInBackground(t, r)
	defer stop()
	defer close(w.release)

	w.waitInFlight(t, 8, "the Runner fills its eight slots")
	two := 2
	require.NoError(t, SetQueueConcurrency(t.Context(), db, defaultQueue, &two))
	require.Eventually(t, func() bool {
		r.pool.mu.Lock()
		defer r.pool.mu.Unlock()
		return r.pool.limit == two
	}, 5*time.Second, time.Millisecond, "the Runner reads the cap with every slot busy")
	w.letGo(t, 6)
	w.holdsAt(t, 2, "no slot above the cap is filled again")
	w.resetPeak()
	w.letGo(t, 4)
	w.waitInFlight(t, 2, "the cap's worth keeps running")
	assert.LessOrEqual(t, w.peak.Load(), int32(2), "and never more")

	require.NoError(t, SetQueueConcurrency(t.Context(), db, defaultQueue, nil))
	w.waitInFlight(t, 8, "cleared, the Runner fills every slot")
}

// TestWorkerWaitsForAJobInItsOwnQueue proves a worker can enqueue a job in its own
// queue and wait for it, as long as its Runner has a slot free to run that job in.
func TestWorkerWaitsForAJobInItsOwnQueue(t *testing.T) {
	t.Parallel()
	waitInOwnQueueSuite(t, newDB(t))
}

// waitInOwnQueueSuite has a job enqueue another on the queue it came from and wait
// for it, on a Runner of two slots. The Runner is in Run: RunUntilIdle, once it finds
// nothing to claim, waits for its running jobs to end before it looks again, so the
// job waited for would never start.
func waitInOwnQueueSuite(t *testing.T, db Executor) {
	t.Helper()
	client := NewClient(db)
	reg := NewRegistry()
	Register(reg, &waitWorker{})
	RegisterFunc(reg, func(ctx context.Context, _ *Job[busyArgs]) (Result, error) {
		id, err := Insert(ctx, client, waitArgs{Subject: "s-1"}, InsertOpts{})
		if err != nil {
			return Result{}, err
		}
		view, err := WaitForJobWithOptions(ctx, db, id, waitPoll)
		return Result{Output: map[string]string{"waited for": view.State}}, err
	})
	id, err := Insert(t.Context(), client, busyArgs{}, InsertOpts{})
	require.NoError(t, err)
	startRunner(t, rwRunner(t, db, reg, func(cfg *RunnerConfig) { cfg.Concurrency = 2 }))

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	view, err := WaitForJobWithOptions(ctx, db, id, waitPoll)
	require.NoError(t, err)
	assert.Equal(t, string(StateSucceeded), view.State)
	run, _, err := LatestRun(ctx, db, id)
	require.NoError(t, err)
	assert.JSONEq(t, `{"waited for":"succeeded"}`, string(run.Output))
}

// --- the suites ---------------------------------------------------------------

// slotArgs is the job these suites run. The slow one is the straggler.
type slotArgs struct{ Slow bool }

func (slotArgs) Kind() string { return "slots.work" }

// stragglerWorker runs fast jobs quickly and holds the straggler open until the test
// releases it, tracking concurrency and completions.
type stragglerWorker struct {
	fast time.Duration
	// stragglerIn closes when the straggler enters Work; release lets it finish.
	stragglerIn chan struct{}
	release     chan struct{}

	current atomic.Int32
	peak    atomic.Int32
	// fastDone counts completed fast jobs. The straggler is excluded so the count
	// is a clean "everything else drained around it".
	fastDone atomic.Int32
	// stragglerDone records that the straggler's Work returned. It is the
	// deterministic form of "it is still holding its slot": InFlight can read 2 for
	// the moment the last fast job spends between its worker returning and its
	// finalize committing.
	stragglerDone atomic.Bool
}

func (*stragglerWorker) Kind() string { return "slots.work" }

func (w *stragglerWorker) Work(_ context.Context, job *Job[slotArgs]) (Result, error) {
	cur := w.current.Add(1)
	for {
		peak := w.peak.Load()
		if cur <= peak || w.peak.CompareAndSwap(peak, cur) {
			break
		}
	}
	defer w.current.Add(-1)

	if job.Args.Slow {
		close(w.stragglerIn)
		<-w.release
		w.stragglerDone.Store(true)
		return Result{}, nil
	}
	time.Sleep(w.fast)
	w.fastDone.Add(1)
	return Result{}, nil
}

// seedStraggler enqueues the one job that will not finish until released, at a
// priority that puts it at the head of the claim order.
//
// Ordering is load-bearing. The claim is ORDER BY priority, scheduled_at, so a
// lower priority number is claimed first — and the straggler has to land in the
// *first* batch for this to test anything. If it were claimed last, a
// batch-and-barrier loop would have already finished every other job and the
// assertion would pass against the very behavior it exists to reject.
func seedStraggler(t *testing.T, db Executor) {
	t.Helper()
	_, err := Insert(context.Background(), NewClient(db), slotArgs{Slow: true},
		InsertOpts{Priority: -1})
	require.NoError(t, err)
}

// seedFastJobs enqueues n jobs that finish on their own.
func seedFastJobs(t *testing.T, db Executor, n int) {
	t.Helper()
	ctx := context.Background()
	client := NewClient(db)
	for range n {
		_, err := Insert(ctx, client, slotArgs{}, InsertOpts{})
		require.NoError(t, err)
	}
}

// stragglerSuite proves one job that will not finish does not stop the others: fast
// jobs all finish around it, on a Runner of slots slots.
//
// It asserts the property rather than a percentage, and that choice came from a
// failure. The first version measured slot utilization — worker-busy time over
// slots × wall time — and required it to clear 50 %. That passed at 76 % on a
// developer laptop and failed at 27.7 % on CI, where a containerized PostgreSQL
// makes each job's stub and finalize round trips large relative to a 5 ms sleep.
// The pool was behaving identically in both; the threshold was measuring the
// runner's hardware. Absolute utilization is published in docs/BENCHMARKS.md from
// a deliberate run on a named machine, which is the only place a number like that
// means anything.
//
// What is left is hardware-independent and still rejects the batch-and-barrier
// loop outright. The straggler is claimed in the first batch, so a loop that
// waited for its whole batch before claiming again would stop there: it would finish
// at most slots-1 of the fast jobs.
func stragglerSuite(t *testing.T, db Executor, slots, fast int) {
	t.Helper()
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	w := &stragglerWorker{
		fast:        time.Millisecond,
		stragglerIn: make(chan struct{}),
		release:     release,
	}
	reg := NewRegistry()
	Register(reg, w)

	seedStraggler(t, db)
	seedFastJobs(t, db, fast)

	r, err := NewRunner(RunnerConfig{
		DB:            db,
		Driver:        driverForTest(t, db),
		Registry:      reg,
		Queues:        []string{"default"},
		ClaimAnyClass: true,
		Concurrency:   slots,
		PollInterval:  2 * time.Millisecond,
		LeaseDuration: time.Minute,
	})
	require.NoError(t, err)

	runCtx, cancelRun := context.WithCancel(context.Background())
	defer cancelRun()
	runErr := make(chan error, 1)
	go func() { runErr <- r.Run(runCtx) }()

	// The straggler is confirmed in flight before anything is asserted about the
	// rest, so "they drained around it" cannot be satisfied by it having finished.
	<-w.stragglerIn

	require.Eventually(t, func() bool { return w.fastDone.Load() == int32(fast) },
		60*time.Second, 10*time.Millisecond,
		"every other job drained while the straggler held its slot")

	assert.False(t, w.stragglerDone.Load(), "the straggler is still holding its slot")
	require.Eventually(t, func() bool { return r.InFlight() == 1 },
		10*time.Second, 10*time.Millisecond,
		"exactly the straggler remains in flight once the last fast job finalizes")
	assert.LessOrEqual(t, w.peak.Load(), int32(slots), "the pool bound held throughout")
	assert.Greater(t, w.peak.Load(), int32(1), "and the run was genuinely concurrent")

	releaseOnce.Do(func() { close(release) })
	require.NoError(t, r.Drain(context.Background()), "the straggler finishes on the drain")

	unfinished := countRows(t, db, "jobs WHERE state <> $1 AND deleted_at IS NULL", string(StateSucceeded))
	assert.Zero(t, unfinished, "every job reached a terminal success")

	cancelRun()
	assertRunExitedCleanly(t, <-runErr)
}

// abandonedDrainSuite proves that when a drain times out, the jobs it abandoned are
// left in exactly the shape the lease sweep recovers.
//
// The point is that a timed-out drain is not a lost job. It is the same row shape
// a process kill leaves — state running, a held lease, an audit row reading
// started — and the sweep is what returns it to available.
func abandonedDrainSuite(t *testing.T, db Executor) {
	t.Helper()
	const (
		concurrency = 4
		jobs        = 3
	)

	started := make(chan struct{}, jobs)
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer releaseOnce.Do(func() { close(release) })

	blocked := &blockedWorker{started: started, release: release}
	reg := NewRegistry()
	Register(reg, blocked)
	seedFastJobs(t, db, jobs)

	driver := driverForTest(t, db)
	r, err := NewRunner(RunnerConfig{
		DB:            db,
		Driver:        driver,
		Registry:      reg,
		Queues:        []string{"default"},
		ClaimAnyClass: true,
		Concurrency:   concurrency,
		PollInterval:  2 * time.Millisecond,
		// Short enough that the sweep below has something expired to find, and the
		// heartbeat is off so nothing renews it out from under the sweep.
		LeaseDuration:     500 * time.Millisecond,
		HeartbeatInterval: -1,
	})
	require.NoError(t, err)

	runErr := make(chan error, 1)
	go func() { runErr <- r.Run(context.Background()) }()
	for range jobs {
		<-started
	}

	drainCtx, cancelDrain := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancelDrain()
	drainErr := r.Drain(drainCtx)

	require.ErrorIs(t, drainErr, context.DeadlineExceeded)
	var timeout *DrainTimeoutError
	require.ErrorAs(t, drainErr, &timeout)
	assert.Equal(t, jobs, timeout.InFlight, "the drain named every job it abandoned")

	// The abandoned jobs are running with a lease held — the shape a kill leaves.
	running := countRows(t, db, "jobs WHERE state = $1 AND lease_token IS NOT NULL AND deleted_at IS NULL", string(StateRunning))
	assert.EqualValues(t, jobs, running, "every abandoned job is claimed and leased, not lost")

	// Once the leases expire, the sweep reclaims all of them.
	require.Eventually(t, func() bool {
		reclaimed, sweepErr := driver.Sweep(context.Background(), clock.ClockFrom(context.Background()).Now(context.Background()))
		require.NoError(t, sweepErr)
		return reclaimed == jobs
	}, 5*time.Second, 50*time.Millisecond, "the lease sweep reclaimed every abandoned job")

	available := countRows(t, db, "jobs WHERE state = $1 AND lease_token IS NULL AND deleted_at IS NULL", string(StateAvailable))
	assert.EqualValues(t, jobs, available,
		"and returned them for another attempt with their stale tokens cleared")

	releaseOnce.Do(func() { close(release) })
	require.NoError(t, <-runErr, "Run returns nil for a requested stop")
}

// blockedWorker holds every job until released, announcing each entry.
type blockedWorker struct {
	started chan<- struct{}
	release <-chan struct{}
}

func (*blockedWorker) Kind() string { return "slots.work" }

func (w *blockedWorker) Work(context.Context, *Job[slotArgs]) (Result, error) {
	w.started <- struct{}{}
	<-w.release
	return Result{}, nil
}
