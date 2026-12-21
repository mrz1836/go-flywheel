//go:build unix

package flywheel_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Where a child posting a ledger row holds its attempt until it is killed.
const (
	holdBeforeCommit = "before-commit"
	holdAfterCommit  = "after-commit"
)

// The ledger is a table of the host's own beside the runtime's, with no unique
// constraint, so a posting applied twice shows as two rows.
const (
	crashLedgerDDL = `CREATE TABLE ledger (job_id TEXT NOT NULL, amount INTEGER NOT NULL)`
	crashPostSQL   = `INSERT INTO ledger (job_id, amount) VALUES ($1, $2)`
)

// postArgs is a job that posts one ledger row.
type postArgs struct {
	Amount int `json:"amount"`
}

// Kind names the worker for these args.
func (postArgs) Kind() string { return "crash.post" }

// postWorker posts the job's ledger row and completes the job on one
// transaction of db. With hold set it marks the point it reached and blocks
// until the process dies: after CompleteTx but before the commit, or after the
// commit but before the Runner has seen the attempt end. afterComplete, when
// set, runs on the transaction once CompleteTx has returned.
type postWorker struct {
	db            flywheel.Executor
	hold          string
	afterComplete func(ctx context.Context, tx flywheel.Executor, jobID string)
}

func (postWorker) Kind() string { return "crash.post" }

func (w postWorker) Work(ctx context.Context, job *flywheel.Job[postArgs]) (flywheel.Result, error) {
	tx, err := w.db.(flywheel.Beginner).Begin(ctx)
	if err != nil {
		return flywheel.Result{}, err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if _, err := tx.Exec(ctx, crashPostSQL, job.ID, job.Args.Amount); err != nil {
		return flywheel.Result{}, err
	}
	if err := flywheel.CompleteTx(ctx, tx, job, flywheel.Result{Output: "posted"}); err != nil {
		return flywheel.Result{}, err
	}
	if w.afterComplete != nil {
		w.afterComplete(ctx, tx, job.ID)
	}
	if w.hold == holdBeforeCommit {
		crashtest.Mark("completed")
		<-ctx.Done()
		return flywheel.Result{}, ctx.Err()
	}
	if err := tx.Commit(ctx); err != nil {
		return flywheel.Result{}, err
	}
	if w.hold == holdAfterCommit {
		crashtest.Mark("committed")
		<-ctx.Done()
		return flywheel.Result{}, ctx.Err()
	}
	return flywheel.Result{}, nil
}

// registerCompleteTxScenarios is the child side: a runner whose worker posts a
// ledger row, completes its job in the same transaction, and holds.
func registerCompleteTxScenarios() {
	for _, hold := range []string{holdBeforeCommit, holdAfterCommit} {
		crashtest.Register("post-and-hold-"+hold, func(ctx context.Context, in crashtest.Input) error {
			sqlDB, err := openCrashDB(in["dsn"])
			if err != nil {
				return err
			}
			db := flywheel.WrapSQL(sqlDB)
			reg := flywheel.NewRegistry()
			flywheel.Register(reg, postWorker{db: db, hold: hold})
			node, err := newCrashNode(db, reg)
			if err != nil {
				return err
			}
			return node.Run(ctx)
		})
	}
}

// startPostingChild creates the ledger, enqueues one posting, and starts a child
// that holds it at hold, returning once the child has marked mark, and the job.
func startPostingChild(t *testing.T, db flywheel.Executor, dsn, hold, mark string) (*crashtest.Child, string) {
	t.Helper()
	ctx := context.Background()
	_, err := db.Exec(ctx, crashLedgerDDL)
	require.NoError(t, err)
	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), postArgs{Amount: 250}, flywheel.InsertOpts{})
	require.NoError(t, err)
	child := crashtest.Start(t, "post-and-hold-"+hold, crashtest.Input{"dsn": dsn})
	child.WaitFor(t, mark, crashStartTimeout)
	return child, id
}

// crashLedgerRows counts jobID's ledger rows.
func crashLedgerRows(t *testing.T, db flywheel.Executor, jobID string) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM ledger WHERE job_id = $1`, jobID).Scan(&n))
	return n
}

// crashRunOutcomes reads the outcome of each of the job's attempts.
func crashRunOutcomes(t *testing.T, db flywheel.Executor, jobID string) map[int]string {
	t.Helper()
	runs, err := flywheel.ListRuns(context.Background(), db, jobID, flywheel.ListRunsParams{})
	require.NoError(t, err)
	out := map[int]string{}
	for _, r := range runs {
		out[r.Attempt] = r.Outcome
	}
	return out
}

// runCrashNode runs a node over db with reg's workers until the test ends.
func runCrashNode(t *testing.T, db flywheel.Executor, reg *flywheel.Registry) {
	t.Helper()
	node, err := newCrashNode(db, reg)
	require.NoError(t, err)
	runCtx, cancel := context.WithCancel(context.Background())
	runErr := make(chan error, 1)
	go func() { runErr <- node.Run(runCtx) }()
	t.Cleanup(func() {
		cancel()
		if rerr := <-runErr; rerr != nil && !errors.Is(rerr, context.Canceled) {
			t.Errorf("the test's runner: %v", rerr)
		}
	})
}

// completeTxCrashBeforeCommit kills a runner after its worker completed the job
// in its transaction but before it committed. The transaction dies with the
// process, so the write and the completion are both undone; the sweep reclaims
// the job, and attempt two posts the row once.
func completeTxCrashBeforeCommit(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	ctx := context.Background()
	child, id := startPostingChild(t, db, dsn, holdBeforeCommit, "completed")
	child.Kill(t)

	sched, err := newCrashScheduler(db, flywheel.NewClient(db))
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		n, sweepErr := sched.Sweep(ctx)
		require.NoError(t, sweepErr)
		return n > 0
	}, 10*crashLease, 50*time.Millisecond, "the sweep never reclaimed the killed runner's job")
	assert.Zero(t, crashLedgerRows(t, db, id), "the killed attempt's posting died with its transaction")

	var stateInTx atomic.Value
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, postWorker{db: db, afterComplete: func(ctx context.Context, tx flywheel.Executor, jobID string) {
		var state string
		if tx.QueryRow(ctx, `SELECT state FROM jobs WHERE id = $1`, jobID).Scan(&state) == nil {
			stateInTx.Store(state)
		}
	}})
	runCrashNode(t, db, reg)
	flywheeltest.WaitForJobState(t, db, id, string(flywheel.StateSucceeded), 30*time.Second)

	assert.Equal(t, string(flywheel.StateSucceeded), stateInTx.Load(), "attempt two completed inside its transaction")
	assert.Equal(t, 1, crashLedgerRows(t, db, id), "the posting was applied exactly once")
	assert.Equal(t, map[int]string{
		1: string(flywheel.OutcomeCrashed),
		2: string(flywheel.OutcomeSuccess),
	}, crashRunOutcomes(t, db, id))
}

// completeTxCrashAfterCommit kills a runner after its worker committed the
// write and the completion together, before the runner saw the attempt end.
// The job is already succeeded and holds no lease, so the sweep never reclaims
// it and no runner claims it again: the posting is applied exactly once.
func completeTxCrashAfterCommit(t *testing.T, db flywheel.Executor, dsn string) {
	t.Helper()
	ctx := context.Background()
	child, id := startPostingChild(t, db, dsn, holdAfterCommit, "committed")
	child.Kill(t)

	var state string
	var token *string
	var leasedUntil *time.Time
	require.NoError(t, db.QueryRow(ctx, `SELECT state, lease_token, leased_until FROM jobs WHERE id = $1`, id).
		Scan(&state, &token, &leasedUntil))
	assert.Equal(t, string(flywheel.StateSucceeded), state, "the commit completed the job")
	assert.Nil(t, token, "the lease token is cleared")
	assert.Nil(t, leasedUntil, "the lease is cleared")

	// A sweep far past the lease finds nothing to reclaim.
	sched, err := newCrashScheduler(db, flywheel.NewClient(db))
	require.NoError(t, err)
	late := clock.WithClock(ctx, clock.NewFixedClock(time.Now().Add(10*crashLease)))
	n, err := sched.Sweep(late)
	require.NoError(t, err)
	assert.Zero(t, n, "the sweep does not reclaim a completed job")

	// Nor does a runner claim it again.
	var ran atomic.Int64
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, postWorker{db: db, afterComplete: func(context.Context, flywheel.Executor, string) { ran.Add(1) }})
	driver := flywheel.NewSQLiteDriver(db)
	if dialectOf(db) == flywheel.DialectPostgres {
		driver = flywheel.NewPostgresDriver(db)
	}
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: db, Driver: driver, Registry: reg, Queues: []string{"default"}, ClaimAnyClass: true,
		PollInterval: 20 * time.Millisecond,
	})
	require.NoError(t, err)
	runCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	require.NoError(t, runner.RunUntilIdle(runCtx))
	assert.Zero(t, ran.Load(), "no runner ran the job again")

	assert.Equal(t, 1, crashLedgerRows(t, db, id), "the posting was applied exactly once")
	runs, err := flywheel.ListRuns(ctx, db, id, flywheel.ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1, "one attempt, one run")
	assert.Equal(t, string(flywheel.OutcomeSuccess), runs[0].Outcome)
	assert.False(t, runs[0].Superseded)
}

// TestCompleteTxCrashBeforeCommit runs the before-commit kill on a SQLite WAL
// file, which parent and child share.
func TestCompleteTxCrashBeforeCommit(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	completeTxCrashBeforeCommit(t, db, dsn)
}

// TestCompleteTxCrashAfterCommit runs the after-commit kill on a SQLite WAL
// file.
func TestCompleteTxCrashAfterCommit(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashWALFile(t)
	completeTxCrashAfterCommit(t, db, dsn)
}
