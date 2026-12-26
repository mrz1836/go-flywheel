//go:build integration

package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFinalizeRerunsAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	finalizeConflictSuite(t, postgresOpener)
}

func TestScopedControlRerunsAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	scopedConflictSuite(t, postgresOpener)
}

func TestRunStubRerunsAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	stubConflictSuite(t, postgresOpener)
}

func TestSweepRerunsAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	sweepConflictSuite(t, postgresOpener)
}

func TestCompleteTxConflictIsASnoozePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			completeTxConflictSuite(t, schema.open)
		})
	}
}

// losesADeadlock runs call into a deadlock with a transaction that holds job held
// and then wants job wanted, which call has locked by the time it waits for held.
// It returns call's error, and whether PostgreSQL failed call rather than the
// transaction. Which of the two it fails depends on timing, as
// TestReplayRetriesABatchThatLosesAKeyDeadlockPostgres explains.
func losesADeadlock(t *testing.T, db *testDB, held, wanted string, call func() error) (lost bool, err error) {
	t.Helper()
	const lock = `SELECT id FROM jobs WHERE id = $1` + lockToUpdate
	ctx := context.Background()
	host := beginTx(t, db)
	pid := backendPID(t, host)
	mustExec(t, host, lock, held)

	done := make(chan error, 1)
	go func() { done <- call() }()
	awaitBlockedBy(t, db, pid, "the call waits for the job the transaction holds")
	_, hostErr := host.Exec(ctx, lock, wanted)
	var coded interface{ SQLState() string }
	lost = !errors.As(hostErr, &coded) || coded.SQLState() != "40P01"
	if lost {
		require.NoError(t, hostErr)
	}
	require.NoError(t, host.Rollback(ctx))
	return lost, awaitRace(t, done)
}

// untilLost runs try on a fresh database until the deadlock it builds fails the
// runtime's own transaction.
func untilLost(t *testing.T, try func(t *testing.T) (lost bool)) {
	t.Helper()
	for range keyDeadlockAttempts {
		if try(t) {
			return
		}
	}
	t.Fatalf("PostgreSQL failed the other transaction in all %d attempts", keyDeadlockAttempts)
}

// TestFinalizeRerunsAfterADeadlockPostgres deadlocks a child's finalize, which
// holds its own row and waits for its parent's, with a transaction of the host's
// that took the two the other way round. The attempt's result is recorded all the
// same, and its worker isn't called again.
func TestFinalizeRerunsAfterADeadlockPostgres(t *testing.T) {
	t.Parallel()
	untilLost(t, func(t *testing.T) bool {
		t.Helper()
		db := NewPostgresIsolatedDB(t)
		d := driverForTest(t, db)
		ctx := context.Background()
		parentID := declareGroupOn(t, ctx, d, db, "deadlock", 1)
		var calls atomic.Int32
		reg := NewRegistry()
		RegisterFunc(reg, func(context.Context, *Job[siblingArgs]) (Result, error) {
			calls.Add(1)
			return Result{Output: "done"}, nil
		})
		logs := &captureHandler{}
		r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Logger = slog.New(logs) })
		raw := claimOneFrom(t, d, ctx, "deadlock")

		lost, err := losesADeadlock(t, db, parentID, raw.ID, func() error {
			return r.dispatch(ctx, raw, func() {}, time.Minute)
		})
		if !lost {
			return false
		}
		require.NoError(t, err)
		assert.EqualValues(t, 1, calls.Load(), "the finished work is not run again")
		assert.Equal(t, string(StateSucceeded), jobState(t, db, raw.ID))
		runs := runsOf(t, db, raw.ID)
		require.Len(t, runs, 1)
		assert.Equal(t, string(OutcomeSuccess), runs[0].Outcome)
		assert.JSONEq(t, `"done"`, string(runs[0].Output))
		assertGroupEnded(t, db, parentID)
		assert.Len(t, logs.recordsFor(conflictRetryMessage), 1)
		return true
	})
}

// TestScopedControlRerunsAfterADeadlockPostgres deadlocks a CancelByParent batch,
// which locks its children in id order, with a transaction that took two of them the
// other way round.
func TestScopedControlRerunsAfterADeadlockPostgres(t *testing.T) {
	t.Parallel()
	untilLost(t, func(t *testing.T) bool {
		t.Helper()
		e := newMoveEnv(t, NewPostgresIsolatedDB(t))
		first, second := e.child(t, StateAvailable), e.child(t, StateAvailable)
		var res ScopeResult
		lost, err := losesADeadlock(t, e.db, second, first, func() (err error) {
			res, err = CancelByParent(context.Background(), e.db, e.parent, ScopeOpts{})
			return err
		})
		if !lost {
			return false
		}
		require.NoError(t, err)
		assert.Equal(t, ScopeResult{Changed: 2, Batches: 1}, res)
		return true
	})
}

// siblingArgs are the args of the children declareGroupOn enqueues.
type siblingArgs struct{}

// Kind implements Args.
func (siblingArgs) Kind() string { return "child" }

// repeatableReadDB is db's schema on connections whose transactions are REPEATABLE
// READ unless they say otherwise, as for a role set to that default.
func repeatableReadDB(t *testing.T, db *testDB) *testDB {
	t.Helper()
	var schema string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT current_schema()`).Scan(&schema))
	return openTestDB(t, "pgx", withSearchPath(requirePostgresDSN(t), quoteIdent(schema))+
		"&default_transaction_isolation=repeatable%20read")
}

// TestFinalizesThatEndTogetherUnderRepeatableReadPostgres ends 20 siblings at the
// same moment on a database whose transactions are REPEATABLE READ by default. Each
// finalize that finds the parent updated since it began fails with a serialization
// failure. None of the work is run again for it, and the last one to land ends the
// group.
func TestFinalizesThatEndTogetherUnderRepeatableReadPostgres(t *testing.T) {
	t.Parallel()
	const children = 20
	db := repeatableReadDB(t, NewPostgresIsolatedDB(t))
	db.sql.SetMaxIdleConns(children)
	d := driverForTest(t, db)
	ctx := context.Background()
	parentID := declareGroupOn(t, ctx, d, db, "together", children)

	var calls atomic.Int32
	var working sync.WaitGroup
	working.Add(children)
	reg := NewRegistry()
	RegisterFunc(reg, func(context.Context, *Job[siblingArgs]) (Result, error) {
		if calls.Add(1) <= children {
			working.Done()
			working.Wait()
		}
		return Result{}, nil
	})
	logs := &captureHandler{}
	r := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Logger = slog.New(logs) })
	claimed, err := d.Dequeue(ctx, []string{"together"}, AnyClass, true, children, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, children)
	errs := make([]error, children)
	var wg sync.WaitGroup
	for i, raw := range claimed {
		wg.Go(func() { errs[i] = r.dispatch(ctx, raw, func() {}, time.Minute) })
	}
	wg.Wait()

	require.NoError(t, errors.Join(errs...))
	assert.EqualValues(t, children, calls.Load(), "no child runs twice")
	for _, raw := range claimed {
		row := jobRowByID(t, db, raw.ID)
		assert.Equal(t, string(StateSucceeded), row.State)
		assert.Equal(t, 1, row.Attempt)
	}
	assertGroupEnded(t, db, parentID)
	assert.NotEmpty(t, logs.recordsFor(conflictRetryMessage), "some of them met")
}

// TestCompleteTxConflictSpendsNoAttemptPostgres completes 50 children, each with a
// single attempt, in REPEATABLE READ transactions of their workers', 25 at a time.
// Every one that finds the parent updated since its snapshot fails with a
// serialization failure, which its worker wraps as text. None of them is discarded
// for it, and the group ends once.
func TestCompleteTxConflictSpendsNoAttemptPostgres(t *testing.T) {
	t.Parallel()
	const children, atOnce = 50, 25
	db := NewPostgresIsolatedDB(t)
	db.sql.SetMaxIdleConns(atOnce)
	d := driverForTest(t, db)
	ctx := t.Context()
	parentID, err := Enqueue(ctx, NewClient(db), "race.parent", []byte(`{}`), InsertOpts{Queue: "elsewhere"})
	require.NoError(t, err)
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "elsewhere"), Result{
		FollowUps: childFollowUps(raceArgs{}.Kind(), children), OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize", Queue: "elsewhere"}},
	}, nil)
	mustExec(t, db, `UPDATE jobs SET max_attempts = 1 WHERE parent_job_id = $1`, parentID)

	// The first ones all have their snapshots before any of them completes.
	var begun atomic.Int32
	var together sync.WaitGroup
	together.Add(atOnce)
	reg := NewRegistry()
	RegisterFunc(reg, func(ctx context.Context, job *Job[raceArgs]) (Result, error) {
		tx, err := db.sql.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
		if err != nil {
			return Result{}, err
		}
		defer func() { _ = tx.Rollback() }()
		ex := WrapSQL(tx)
		if _, err := readCount(ctx, ex, `SELECT count(*) FROM jobs`); err != nil {
			return Result{}, err
		}
		if begun.Add(1) <= atOnce {
			together.Done()
			together.Wait()
		}
		if err := CompleteTx(ctx, ex, job, Result{}); err != nil {
			return Result{}, fmt.Errorf("complete the page: %v", err) //nolint:errorlint // what a worker may do
		}
		return Result{}, tx.Commit()
	})
	r := rwRunner(t, db, reg, func(c *RunnerConfig) {
		c.Queues, c.Concurrency = []string{"default"}, atOnce
	})
	stopped := make(chan error, 1)
	go func() { stopped <- r.Run(ctx) }()
	const live = "jobs WHERE kind = $1 AND state NOT IN ('succeeded', 'discarded')"
	assert.Eventually(t, func() bool { return countRows(t, db, live, raceArgs{}.Kind()) == 0 }, raceWait, 20*time.Millisecond)
	r.Stop()
	require.NoError(t, awaitRace(t, stopped))

	assert.EqualValues(t, children, countRows(t, db, "jobs WHERE kind = $1 AND state = 'succeeded'", raceArgs{}.Kind()))
	assertGroupEnded(t, db, parentID)
	assert.Zero(t, countRows(t, db, "job_runs WHERE outcome = 'error'"))
	snoozed := loadRuns(t, db, "outcome = 'snooze' ORDER BY id")
	require.NotEmpty(t, snoozed, "some of them met")
	for _, run := range snoozed {
		require.NotNil(t, run.ErrorMessage)
		assert.Contains(t, *run.ErrorMessage, "40001")
	}
}

// TestCompleteTxConflictOnItsOwnRowSpendsAnAttemptPostgres changes the job's own row
// after its worker's REPEATABLE READ snapshot, as a lease renewal does when the
// transaction is a long one. Running again would meet the next renewal, for ever, so
// the attempt is spent like any other that fails.
func TestCompleteTxConflictOnItsOwnRowSpendsAnAttemptPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	id, err := Enqueue(ctx, NewClient(db), raceArgs{}.Kind(), []byte(`{}`), InsertOpts{MaxAttempts: 1})
	require.NoError(t, err)
	held := newRepeatableReadRunner(t, db, "default").hold(t)
	mustExec(t, db, `UPDATE jobs SET updated_at = now() WHERE id = $1`, id)
	held.finish(t)

	assert.Equal(t, string(StateDiscarded), jobState(t, db, id))
	runs := runsOf(t, db, id)
	require.Len(t, runs, 1)
	assert.Equal(t, string(OutcomeError), runs[0].Outcome)
	require.NotNil(t, runs[0].ErrorMessage)
	assert.Contains(t, *runs[0].ErrorMessage, "40001")
}

// TestCompleteTxDeadlockSpendsNoAttemptPostgres deadlocks the CompleteTx of a parent
// that returns OnChildrenEnd, which locks its live child and then its own row, with a
// transaction that takes the two in id order, as a batched control over both does.
// The parent's only attempt isn't spent for it.
func TestCompleteTxDeadlockSpendsNoAttemptPostgres(t *testing.T) {
	t.Parallel()
	untilLost(t, func(t *testing.T) bool {
		t.Helper()
		db := NewPostgresIsolatedDB(t)
		same := func(*testing.T) *testDB { return db }
		working, let := make(chan struct{}), make(chan struct{})
		began := sync.OnceFunc(func() { close(working) })
		e := newLedgerEnv(t, same, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			began()
			<-let
			return Result{}, e.postAndComplete(ctx, job, Result{
				FollowUps: childFollowUps("child", 1), OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}},
			})
		}, InsertOpts{MaxAttempts: 1}, func(c *RunnerConfig) {
			// A renewal would wait for the job's row too, and be taken for the CompleteTx.
			c.LeaseDuration, c.HeartbeatInterval = time.Minute, 20*time.Second
		})
		child := insertJob(t, db, jobRow{Kind: "child", Queue: "elsewhere", ParentJobID: &e.jobID})

		raw := claimOne(t, driverForTest(t, db), context.Background())
		require.Equal(t, e.jobID, raw.ID)
		// The attempt is at work before the transaction takes the job's row, which its run
		// stub would wait for.
		done := make(chan error, 1)
		go func() { done <- e.runner.dispatch(context.Background(), raw, func() {}, time.Minute) }()
		<-working
		lost, err := losesADeadlock(t, db, e.jobID, child.ID, func() error {
			close(let)
			return <-done
		})
		if !lost {
			return false
		}
		require.NoError(t, err)
		assert.Equal(t, string(StateScheduled), jobState(t, db, e.jobID))
		run := e.onlyRun(t)
		assert.Equal(t, string(OutcomeSnooze), run.Outcome)
		require.NotNil(t, run.Error)
		assert.Contains(t, *run.Error, "40P01")

		require.NoError(t, RetryJob(context.Background(), db, e.jobID))
		e.run(t)
		assert.Equal(t, string(StateSucceeded), jobState(t, db, e.jobID))
		assert.EqualValues(t, 1, ledgerRows(t, db, e.jobID), "the write that was rolled back is made once")
		return true
	})
}
