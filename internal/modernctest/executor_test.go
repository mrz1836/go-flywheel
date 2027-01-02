package modernctest_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest/executortest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// walSettings are the settings the runtime asks of a connection. They leave
// _txlock out: a transaction must take the write lock without it.
const walSettings = "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(5000)"

// openFile opens a pool on the file at path with the given DSN settings.
func openFile(t *testing.T, path, settings string) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path+"?"+settings)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// openMigrated opens a pool on a new file with the runtime's tables and indexes.
func openMigrated(t *testing.T, path string) (*sql.DB, flywheel.Executor) {
	t.Helper()
	db := openFile(t, path, walSettings)
	ex := flywheel.WrapSQL(db)
	require.NoError(t, flywheel.Migrate(t.Context(), ex))
	return db, ex
}

// begin begins a transaction on ex.
func begin(t *testing.T, ex flywheel.Executor) flywheel.TxExecutor {
	t.Helper()
	tx, err := ex.(flywheel.Beginner).Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// countJobs counts the jobs committed so far.
func countJobs(t *testing.T, ex flywheel.Executor) int {
	t.Helper()
	var n int
	require.NoError(t, ex.QueryRow(t.Context(), `SELECT count(*) FROM jobs`).Scan(&n))
	return n
}

// TestModerncExecutorConformance runs the conformance suite on WrapSQL over this
// driver.
func TestModerncExecutorConformance(t *testing.T) {
	t.Parallel()
	executortest.Run(t, func(t *testing.T) executortest.DB {
		_, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
		return executortest.DB{
			Dialect: flywheel.DialectSQLite,
			Client:  flywheel.NewClient(ex),
			Pool:    executortest.Handle{Exec: ex},
		}
	})
}

// TestModerncBeginTakesTheWriteLock proves a transaction is a write from its
// start on this driver too: another handle on the file can't begin one until it
// ends, though neither DSN asks for that.
func TestModerncBeginTakesTheWriteLock(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "jobs.db")
	_, ex := openMigrated(t, path)
	other := flywheel.WrapSQL(openFile(t, path, "_pragma=busy_timeout(20)"))

	tx := begin(t, ex)
	_, err := other.(flywheel.Beginner).Begin(t.Context())
	var busy interface{ Code() int }
	require.ErrorAs(t, err, &busy)
	assert.Equal(t, 5, busy.Code()&0xff, "SQLITE_BUSY: %v", err)
	require.NoError(t, tx.Commit(t.Context()))
	require.NoError(t, begin(t, other).Commit(t.Context()))
}

// TestModerncCancelledWait proves a write that waits for an open transaction of
// this process gives up when its context ends, and that the transaction, and the
// writes after it, go on.
func TestModerncCancelledWait(t *testing.T) {
	t.Parallel()
	_, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
	client := flywheel.NewClient(ex)
	tx := begin(t, ex)

	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	_, err := flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{})
	require.ErrorIs(t, err, context.Canceled)

	_, err = flywheel.Insert(t.Context(), client, sendReport{}, flywheel.InsertOpts{Exec: tx})
	require.NoError(t, err)
	require.NoError(t, tx.Commit(t.Context()))
	_, err = flywheel.Insert(t.Context(), client, sendReport{}, flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Equal(t, 2, countJobs(t, ex))
}

// TestModerncCancelledStatementEndsItsTransaction proves a transaction commits
// nothing after one of its statements was cut off, on this driver, which reports
// the context's error rather than SQLite's.
func TestModerncCancelledStatementEndsItsTransaction(t *testing.T) {
	t.Parallel()
	db, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
	client := flywheel.NewClient(ex)
	tx := begin(t, ex)
	_, err := flywheel.Insert(t.Context(), client, sendReport{}, flywheel.InsertOpts{Exec: tx})
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	_, err = tx.Exec(ctx, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n) UPDATE jobs SET priority = (SELECT max(i) FROM n)`)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = flywheel.Insert(t.Context(), client, sendReport{}, flywheel.InsertOpts{Exec: tx})
	require.ErrorIs(t, err, context.DeadlineExceeded, "it takes no more statements")
	require.ErrorIs(t, tx.Commit(t.Context()), context.DeadlineExceeded)

	assert.Zero(t, db.Stats().InUse)
	assert.Zero(t, countJobs(t, ex))
	_, err = flywheel.Insert(t.Context(), client, sendReport{}, flywheel.InsertOpts{})
	require.NoError(t, err, "the next writer gets its turn")
}

// TestModerncCancelledBegin proves a Begin that waits for another handle's
// transaction gives up when its context ends, not when the other one does, and
// leaves the turn free. On a file its busy timeout would end the wait. In a shared
// cache nothing would.
func TestModerncCancelledBegin(t *testing.T) {
	t.Parallel()
	for name, dsn := range map[string]string{
		"a file":         "file:" + filepath.Join(t.TempDir(), "jobs.db") + "?_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)",
		"a shared cache": "file:cancelled-begin?mode=memory&cache=shared",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var handles [2]flywheel.Executor
			for i := range handles {
				db, err := sql.Open("sqlite", dsn)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				db.SetMaxOpenConns(1)
				require.NoError(t, db.PingContext(t.Context()))
				handles[i] = flywheel.WrapSQL(db)
			}
			tx := begin(t, handles[0])

			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			failed := make(chan error, 1)
			go func() {
				_, err := handles[1].(flywheel.Beginner).Begin(ctx)
				failed <- err
			}()
			select {
			case err := <-failed:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case <-time.After(5 * time.Second):
				t.Fatal("Begin went on waiting after its context ended")
			}
			require.NoError(t, tx.Commit(t.Context()))
			require.NoError(t, begin(t, handles[1]).Commit(t.Context()))
		})
	}
}

// TestModerncTxHoldsItsConnection proves Close on a connection the caller holds
// waits for the end of the transaction begun on it, on this driver too, so the
// pool never lends a connection with a transaction open.
func TestModerncTxHoldsItsConnection(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "jobs.db")
	_, ex := openMigrated(t, path)
	db := openFile(t, path, walSettings)
	db.SetMaxOpenConns(1)
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	client := flywheel.NewClient(ex)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tx, err := flywheel.WrapSQL(conn, flywheel.WithDialect(flywheel.DialectSQLite)).(flywheel.Beginner).Begin(ctx)
	require.NoError(t, err)
	_, err = flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{Exec: tx})
	require.NoError(t, err)

	closed := make(chan error, 1)
	go func() { closed <- conn.Close() }()
	select {
	case err := <-closed:
		t.Errorf("Close returned with the transaction open: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the end of its context did not free the connection")
	}
	_, err = flywheel.Insert(t.Context(), client, sendReport{}, flywheel.InsertOpts{Exec: flywheel.WrapSQL(db)})
	require.NoError(t, err)
	assert.Equal(t, 1, countJobs(t, ex), "what another connection sees")
}

// TestModerncCancelledBeginOnAConnection proves a Begin on a connection the caller
// holds gives up when its context ends too, though the DSN makes database/sql's own
// BEGIN wait for the lock, and leaves the connection open.
func TestModerncCancelledBeginOnAConnection(t *testing.T) {
	t.Parallel()
	for name, dsn := range map[string]string{
		"a file": "file:" + filepath.Join(t.TempDir(), "jobs.db") +
			"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)&_txlock=immediate",
		"a shared cache": "file:cancelled-begin-conn?mode=memory&cache=shared&_txlock=immediate",
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var handles [2]*sql.DB
			for i := range handles {
				db, err := sql.Open("sqlite", dsn)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				db.SetMaxOpenConns(1)
				require.NoError(t, db.PingContext(t.Context()))
				handles[i] = db
			}
			tx := begin(t, flywheel.WrapSQL(handles[0]))
			conn, err := handles[1].Conn(t.Context())
			require.NoError(t, err)
			ex := flywheel.WrapSQL(conn, flywheel.WithDialect(flywheel.DialectSQLite))

			ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
			defer cancel()
			failed := make(chan error, 1)
			go func() {
				_, err := ex.(flywheel.Beginner).Begin(ctx)
				failed <- err
			}()
			select {
			case err := <-failed:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			case <-time.After(5 * time.Second):
				t.Fatal("Begin went on waiting after its context ended")
			}
			require.NoError(t, tx.Commit(t.Context()))
			require.NoError(t, begin(t, ex).Commit(t.Context()), "the connection is still open")
			require.NoError(t, conn.Close())
		})
	}
}

// runner builds a runner over ex for sendReport jobs, slots of them at a time.
func runner(t *testing.T, ex flywheel.Executor, slots int, work func(ctx context.Context) error) *flywheel.Runner {
	t.Helper()
	reg := flywheel.NewRegistry()
	flywheel.RegisterFunc(reg, func(ctx context.Context, _ *flywheel.Job[sendReport]) (flywheel.Result, error) {
		return flywheel.Result{}, work(ctx)
	})
	r, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: ex, Registry: reg, Queues: []string{"default"}, Concurrency: slots, PollInterval: 5 * time.Millisecond,
	})
	require.NoError(t, err)
	return r
}

// drain runs r until nothing is left to do, or for half a minute: a job that was
// left running would keep it for ever.
func drain(t *testing.T, r *flywheel.Runner) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	return r.RunUntilIdle(ctx)
}

// count counts the rows of a table, with its condition.
func count(t *testing.T, ex flywheel.Executor, from string) int {
	t.Helper()
	var n int
	require.NoError(t, ex.QueryRow(t.Context(), `SELECT count(*) FROM `+from).Scan(&n))
	return n
}

// insertReports enqueues n sendReport jobs on ex.
func insertReports(t *testing.T, ex flywheel.Executor, n int) {
	t.Helper()
	items := make([]flywheel.BatchItem, n)
	for i := range items {
		items[i] = flywheel.BatchItem{Kind: sendReport{}.Kind(), Args: []byte(`{}`)}
	}
	_, err := flywheel.InsertMany(t.Context(), flywheel.NewClient(ex), items, flywheel.BatchOpts{})
	require.NoError(t, err)
}

// requireEachRanOnce asserts that all n jobs succeeded, each in the one attempt it had.
func requireEachRanOnce(t *testing.T, ex flywheel.Executor, n int) {
	t.Helper()
	assert.Equal(t, n, count(t, ex, `jobs WHERE state = 'succeeded'`))
	assert.Equal(t, n, count(t, ex, `job_runs WHERE outcome = 'success'`))
	assert.Equal(t, n, count(t, ex, `job_runs`))
}

// TestModerncRunsJobsSideBySide proves a runner of several slots runs that many jobs
// at once on this driver, on a pool of many connections and of one, and on a database
// in memory: no job starts its work before four are at it.
func TestModerncRunsJobsSideBySide(t *testing.T) {
	t.Parallel()
	const slots, jobs = 4, 40
	for name, open := range map[string]func(t *testing.T) flywheel.Executor{
		"a file": func(t *testing.T) flywheel.Executor {
			t.Helper()
			_, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
			return ex
		},
		"a file on one connection": func(t *testing.T) flywheel.Executor {
			t.Helper()
			db, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
			db.SetMaxOpenConns(1)
			return ex
		},
		"in memory": func(t *testing.T) flywheel.Executor {
			t.Helper()
			db, err := sql.Open("sqlite", "file::memory:?_pragma=busy_timeout(5000)")
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close() })
			db.SetMaxOpenConns(1)
			ex := flywheel.WrapSQL(db)
			require.NoError(t, flywheel.Migrate(t.Context(), ex))
			return ex
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ex := open(t)
			insertReports(t, ex, jobs)
			var working atomic.Int32
			together := make(chan struct{})
			require.NoError(t, drain(t, runner(t, ex, slots, func(ctx context.Context) error {
				if working.Add(1) == slots {
					close(together)
				}
				select {
				case <-together:
					return nil
				case <-ctx.Done():
					return ctx.Err()
				}
			})))
			requireEachRanOnce(t, ex, jobs)
		})
	}
}

// TestModerncKeepsToALimit proves that what lets held jobs in works on this driver, which gives
// a time back by the column it is in: no more jobs of a key run at once than its rule allows,
// they start no faster than that, and all run, one of them after a failure.
func TestModerncKeepsToALimit(t *testing.T) {
	t.Parallel()
	_, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
	require.NoError(t, flywheel.DeclareLimits(t.Context(), ex, map[string]flywheel.LimitRule{
		"customer": {MaxConcurrent: 2, Rate: 50, Interval: time.Second},
	}))
	const jobs = 12
	for range jobs {
		_, err := flywheel.Insert(t.Context(), flywheel.NewClient(ex), sendReport{}, flywheel.InsertOpts{
			Limit: flywheel.LimitKey{Name: "customer", Key: "42"},
		})
		require.NoError(t, err)
	}
	var calls, working, most atomic.Int32
	began := time.Now()
	require.NoError(t, drain(t, runner(t, ex, 4, func(context.Context) error {
		if n := working.Add(1); n > most.Load() {
			most.Store(n)
		}
		defer working.Add(-1)
		time.Sleep(5 * time.Millisecond)
		if calls.Add(1) == 1 {
			return errors.New("not yet")
		}
		return nil
	})))
	assert.EqualValues(t, jobs+1, calls.Load())
	assert.LessOrEqual(t, most.Load(), int32(2))
	assert.Greater(t, time.Since(began), jobs*20*time.Millisecond, "a start each 20 ms")
	reclaimed, err := flywheel.Sweep(t.Context(), ex)
	require.NoError(t, err)
	assert.Zero(t, reclaimed)
}

// TestModerncListsLimits proves that the limits, their keys and the times of both are read on this
// driver.
func TestModerncListsLimits(t *testing.T) {
	t.Parallel()
	_, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
	ctx, client := t.Context(), flywheel.NewClient(ex)
	slow := flywheel.LimitKey{Name: "slow-api", Key: "7"}
	require.NoError(t, flywheel.SetLimit(ctx, ex, slow.Name, &flywheel.LimitRule{Rate: 1, Interval: time.Hour}))
	for range 2 {
		_, err := flywheel.Insert(ctx, client, sendReport{}, flywheel.InsertOpts{Queue: "slow", Limit: slow})
		require.NoError(t, err)
	}
	_, err := flywheel.Sweep(ctx, ex)
	require.NoError(t, err)
	keys, err := flywheel.ListLimitKeys(ctx, ex, flywheel.LimitKeysParams{Name: slow.Name})
	require.NoError(t, err)
	require.Len(t, keys.Items, 1)
	assert.Equal(t, flywheel.JobCount{N: 1}, keys.Items[0].InUse)
	assert.Equal(t, flywheel.JobCount{N: 1}, keys.Items[0].Held)
	assert.WithinDuration(t, time.Now().Add(time.Hour), *keys.Items[0].NextStart, time.Minute)
	limits, err := flywheel.ListLimits(ctx, ex)
	require.NoError(t, err)
	require.Len(t, limits, 1)
	assert.WithinDuration(t, time.Now(), *limits[0].UpdatedAt, time.Minute)
}

// TestModerncLosesNoFinalizeWithoutTxlock proves runners that share a file, each of
// several slots, finish every job in one attempt on this driver, though the DSN has no
// _txlock.
func TestModerncLosesNoFinalizeWithoutTxlock(t *testing.T) {
	t.Parallel()
	_, ex := openMigrated(t, filepath.Join(t.TempDir(), "jobs.db"))
	const jobs, runners, slots = 100, 2, 8
	insertReports(t, ex, jobs)

	var calls atomic.Int64
	var wg sync.WaitGroup
	for range runners {
		r := runner(t, ex, slots, func(context.Context) error { calls.Add(1); return nil })
		wg.Go(func() { assert.NoError(t, drain(t, r)) })
	}
	wg.Wait()
	assert.EqualValues(t, jobs, calls.Load())
	requireEachRanOnce(t, ex, jobs)
}

// TestModerncTriesABusyFinalizeAgain proves a finished job is recorded, and its
// worker not run again, when another handle held the file for longer than the
// runner's connection waits.
func TestModerncTriesABusyFinalizeAgain(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "jobs.db")
	_, other := openMigrated(t, path)
	ex := flywheel.WrapSQL(openFile(t, path,
		"_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(20)"))
	_, err := flywheel.Insert(t.Context(), flywheel.NewClient(ex), sendReport{}, flywheel.InsertOpts{})
	require.NoError(t, err)

	var calls atomic.Int64
	require.NoError(t, drain(t, runner(t, ex, 1, func(context.Context) error {
		calls.Add(1)
		tx := begin(t, other)
		time.AfterFunc(300*time.Millisecond, func() { _ = tx.Commit(context.Background()) })
		return nil
	})))
	assert.EqualValues(t, 1, calls.Load())
	requireEachRanOnce(t, ex, 1)
}
