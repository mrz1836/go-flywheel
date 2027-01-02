//go:build unix

package apitest

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// crashLimit is the limit of the jobs in these tests, of which one may run at a time.
var crashLimit = flywheel.LimitKey{Name: "customer", Key: "42"}

// storeCrashLimit stores the rule of crashLimit.
func storeCrashLimit(t *testing.T, db flywheel.Executor) {
	t.Helper()
	_, err := db.Exec(t.Context(), `INSERT INTO job_limits (name, source, scope, limit_key, max_concurrent, updated_at)
		VALUES ('customer', 'declared', 'all', '', 1, $1)`, time.Now().UTC())
	require.NoError(t, err)
}

// haltingDB is a database that stops its process for good between an attempt's commit and
// whatever the runtime begins next, which is the release of the slot that the attempt had under a
// limit.
type haltingDB struct {
	flywheel.Executor

	// worked is set once the worker has returned, and committed once the transaction that records
	// it has committed.
	worked, committed atomic.Bool
}

func (h *haltingDB) Dialect() flywheel.Dialect { return dialectOf(h.Executor) }

func (h *haltingDB) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	if h.committed.Load() {
		crashtest.Mark("committed")
		select {}
	}
	tx, err := h.Executor.(flywheel.Beginner).Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &haltingTx{TxExecutor: tx, db: h}, nil
}

// haltingTx is a transaction on a haltingDB.
type haltingTx struct {
	flywheel.TxExecutor

	db *haltingDB
}

func (t *haltingTx) Dialect() flywheel.Dialect { return t.db.Dialect() }

func (t *haltingTx) Commit(ctx context.Context) error {
	err := t.TxExecutor.Commit(ctx)
	if err == nil && t.db.worked.Load() {
		t.db.committed.Store(true)
	}
	return err
}

// registerLimitScenario adds the process that is killed just after the end of its first job has
// committed.
func registerLimitScenario() {
	crashtest.Register("finish-and-halt", func(ctx context.Context, in crashtest.Input) error {
		sqlDB, err := openCrashDB(in["dsn"])
		if err != nil {
			return err
		}
		db := &haltingDB{Executor: flywheel.WrapSQL(sqlDB)}
		reg := flywheel.NewRegistry()
		flywheel.RegisterFunc(reg, func(context.Context, *flywheel.Job[holdArgs]) (flywheel.Result, error) {
			db.worked.Store(true)
			return flywheel.Result{}, nil
		})
		node, err := newCrashNodeLeased(db, reg, 30*time.Second, 0)
		if err != nil {
			return err
		}
		return node.Run(ctx)
	})
}

// insertCrashLimited enqueues two jobs under crashLimit, the first of which goes first.
func insertCrashLimited(t *testing.T, db flywheel.Executor, maxAttempts int) (first, second string) {
	t.Helper()
	ids := make([]string, 2)
	for i := range ids {
		var err error
		ids[i], err = flywheel.Insert(t.Context(), flywheel.NewClient(db), holdArgs{}, flywheel.InsertOpts{
			Limit: crashLimit, Priority: i + 1, MaxAttempts: maxAttempts,
		})
		require.NoError(t, err)
	}
	return ids[0], ids[1]
}

// finishCrashJobs runs the jobs left on db until both have ended.
func finishCrashJobs(t *testing.T, db flywheel.Executor, ids ...string) {
	t.Helper()
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, finishWorker{})
	node, err := newCrashNode(db, reg)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- node.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		if err := <-ended; err != nil && !errors.Is(err, context.Canceled) {
			t.Errorf("the test's runner: %v", err)
		}
	})
	for _, id := range ids {
		flywheeltest.WaitForJobState(t, db, id, flywheel.StateSucceeded, crashStartTimeout)
	}
}

// limitHolderIsKilled kills the process that works at the only job of a key that may run. Its
// slot is not free while its lease runs. The sweep that reclaims the job leaves it the slot, and
// one that discards it gives the slot to the next. Both jobs, or that one, then run.
func limitHolderIsKilled(t *testing.T, open func(*testing.T) (flywheel.Executor, string)) {
	t.Helper()
	for name, maxAttempts := range map[string]int{"reclaimed": 3, "discarded": 1} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, dsn := open(t)
			storeCrashLimit(t, db)
			holder, next := insertCrashLimited(t, db, maxAttempts)
			child := crashtest.Start(t, "hold-a-job", crashtest.Input{"dsn": dsn})
			child.WaitFor(t, "started", crashStartTimeout)
			child.Kill(t)
			_, err := flywheel.Sweep(t.Context(), db) // whose grace keeps it from the lease
			require.NoError(t, err)
			require.Equal(t, string(flywheel.StateRunning), readCrashJob(t, db, holder).State)
			require.Equal(t, string(flywheel.StateHeld), readCrashJob(t, db, next).State)

			sweepTheDeadRunnersJob(t, db)
			if maxAttempts == 1 {
				assert.Equal(t, string(flywheel.StateDiscarded), readCrashJob(t, db, holder).State)
				assert.Equal(t, string(flywheel.StateAvailable), readCrashJob(t, db, next).State)
				finishCrashJobs(t, db, next)
				return
			}
			assert.Equal(t, string(flywheel.StateAvailable), readCrashJob(t, db, holder).State)
			assert.Equal(t, string(flywheel.StateHeld), readCrashJob(t, db, next).State)
			finishCrashJobs(t, db, holder, next)
		})
	}
}

// missedReleaseIsRepaired kills a process between the commit of its job's end and the release of
// the slot that this has freed. The next job waits though there is room, until a sweep lets it
// in.
func missedReleaseIsRepaired(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	storeCrashLimit(t, db)
	first, next := insertCrashLimited(t, db, 3)
	child := crashtest.Start(t, "finish-and-halt", crashtest.Input{"dsn": dsn})
	child.WaitFor(t, "committed", crashStartTimeout)
	child.Kill(t)
	require.Equal(t, string(flywheel.StateSucceeded), readCrashJob(t, db, first).State)
	view, err := flywheel.FindJob(t.Context(), db, next)
	require.NoError(t, err)
	require.NotNil(t, view.Hold)
	require.Equal(t, flywheel.HoldLimit, view.Hold.Reason)
	require.Nil(t, view.Hold.Until, "nothing but the end of a job would have it looked at again")

	_, err = flywheel.Sweep(t.Context(), db)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), readCrashJob(t, db, next).State)
	finishCrashJobs(t, db, next)
}

func TestLimitHolderKilled(t *testing.T) {
	t.Parallel()
	limitHolderIsKilled(t, newCrashWALFile)
}

func TestReleaseWithoutCommitSeenIsRepairedBySweep(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	missedReleaseIsRepaired(t, db, dsn)
}
