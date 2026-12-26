package core

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove CompleteTx: a worker whose effect is a write to
// the runtime's own database commits that write and its job's completion
// together, on its own transaction. Each runs on a SQLite WAL file here, where
// the worker's transaction and the heartbeat each hold a connection of their
// own, and on PostgreSQL, with text and with uuid ids, in
// complete_tx_pg_test.go.

func TestCompleteTxCommitsWriteAndCompletionTogether(t *testing.T) {
	t.Parallel()
	completeTxCommitsSuite(t, sqliteOpener)
}

func TestCompleteTxRollbackLeavesJobToRunner(t *testing.T) {
	t.Parallel()
	completeTxRollbackSuite(t, sqliteOpener)
}

func TestCompleteTxAfterLostClaimFails(t *testing.T) {
	t.Parallel()
	completeTxLostClaimSuite(t, sqliteOpener)
}

func TestHeartbeatStopsQuietlyAfterCompleteTx(t *testing.T) {
	t.Parallel()
	completeTxHeartbeatSuite(t, sqliteOpener)
}

func TestCompleteTxLateErrorKeepsTheCompletion(t *testing.T) {
	t.Parallel()
	completeTxLateErrorSuite(t, sqliteOpener)
}

func TestCompleteTxCancelledContextLeavesJobToRunner(t *testing.T) {
	t.Parallel()
	completeTxCancelledSuite(t, sqliteOpener)
}

func TestCompleteTxEnqueuesFollowUpsWithTheCommit(t *testing.T) {
	t.Parallel()
	completeTxFollowUpsSuite(t, sqliteOpener)
}

func TestCompleteTxWakesFollowUpsAfterTheCommit(t *testing.T) {
	t.Parallel()
	completeTxWakesSuite(t, sqliteOpener)
}

func TestCompleteTxFromEverySlotAtOnce(t *testing.T) {
	t.Parallel()
	completeTxSlotsSuite(t, sqliteOpener)
}

func TestCompleteTxStatementCounts(t *testing.T) {
	t.Parallel()
	completeTxStatementSuite(t, sqliteOpener)
}

// --- fixtures ---------------------------------------------------------------

// ledgerArgs is the job these tests run: post one ledger row of Amount.
type ledgerArgs struct {
	Amount int `json:"amount"`
}

func (ledgerArgs) Kind() string { return "ledger.post" }

// ledgerWorker runs fn as its Work.
type ledgerWorker struct {
	fn func(ctx context.Context, job *Job[ledgerArgs]) (Result, error)
}

func (ledgerWorker) Kind() string { return "ledger.post" }

func (w ledgerWorker) Work(ctx context.Context, job *Job[ledgerArgs]) (Result, error) {
	return w.fn(ctx, job)
}

// receiptArgs is a follow-up's job, of a kind whose worker declares Defaults.
type receiptArgs struct {
	Amount int `json:"amount"`
}

func (receiptArgs) Kind() string { return "ledger.receipt" }

type receiptWorker struct{}

func (receiptWorker) Kind() string { return "ledger.receipt" }

func (receiptWorker) Work(context.Context, *Job[receiptArgs]) (Result, error) { return Result{}, nil }

func (receiptWorker) Defaults() InsertOpts {
	return InsertOpts{Queue: "receipts", Priority: 7, Tags: []string{"ledger"}}
}

// The ledger is a table of the host's own in the runtime's database. It has no
// unique constraint, so a posting that ran twice shows as two rows.
const (
	ledgerDDL     = `CREATE TABLE ledger (job_id TEXT NOT NULL, amount INTEGER NOT NULL)`
	postLedgerSQL = `INSERT INTO ledger (job_id, amount) VALUES ($1, $2)`
	// logLateError is the warning a worker's error after its completion logs.
	logLateError = "jobs: worker returned an error after completing its job in its own transaction; " +
		"the completion stands"
	// logClaimLost is the warning a renewal that finds the claim gone logs.
	logClaimLost = "jobs: lease claim lost; this attempt's result will be discarded"
)

// ledgerEnv is a database with the ledger table, one ledger.post job enqueued
// on it, and a Runner whose worker is the test's.
type ledgerEnv struct {
	db     *testDB
	driver *gatedRenewDriver
	runner *Runner
	obs    *recordingObserver
	logs   *recordingHandler
	jobID  string
}

// ledgerWork is a test's worker body. It runs in the attempt's goroutine, so it
// reports failures by returning them rather than through t.
type ledgerWork func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error)

// newLedgerEnv opens a database, creates the ledger, registers fn as the
// ledger.post worker (and the receipt worker for follow-ups) on a Runner with
// the cooperative-cancel tests' heartbeat and lease, and enqueues one job with
// opts.
func newLedgerEnv(t *testing.T, open dbOpener, fn ledgerWork, opts InsertOpts, mutators ...func(*RunnerConfig)) *ledgerEnv {
	t.Helper()
	db := open(t)
	mustExec(t, db, ledgerDDL)
	e := &ledgerEnv{
		db:     db,
		driver: newGatedRenewDriver(driverForTest(t, db)),
		obs:    &recordingObserver{},
		logs:   &recordingHandler{},
	}
	reg := NewRegistry()
	Register(reg, ledgerWorker{fn: func(ctx context.Context, job *Job[ledgerArgs]) (Result, error) {
		return fn(ctx, e, job)
	}})
	Register(reg, receiptWorker{})
	e.runner = coopRunner(t, db, e.driver, reg, false, e.obs, e.logs, mutators...)
	id, err := Insert(context.Background(), NewClient(db), ledgerArgs{Amount: 125}, opts)
	require.NoError(t, err)
	e.jobID = id
	return e
}

// run dispatches the job and waits for its attempt to finish.
func (e *ledgerEnv) run(t *testing.T) {
	t.Helper()
	_, ran, err := StepRunner(context.Background(), e.runner)
	require.NoError(t, err)
	require.True(t, ran, "the job was claimed")
}

// post writes job's ledger row on ex.
func post(ctx context.Context, ex Executor, job *Job[ledgerArgs]) error {
	_, err := ex.Exec(ctx, postLedgerSQL, job.ID, job.Args.Amount)
	return err
}

// postAndComplete posts job's ledger row and completes job with result on one
// transaction of e's database, then commits it.
func (e *ledgerEnv) postAndComplete(ctx context.Context, job *Job[ledgerArgs], result Result) error {
	tx, err := e.db.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	if err := post(ctx, tx, job); err != nil {
		return err
	}
	if err := CompleteTx(ctx, tx, job, result); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// readCount runs query, a count, on ex, for a worker body that cannot use t.
func readCount(ctx context.Context, ex Executor, query string, args ...any) (int64, error) {
	var n int64
	err := ex.QueryRow(ctx, query, args...).Scan(&n)
	return n, err
}

// readState reads a job's state on ex, for a worker body that cannot use t.
func readState(ctx context.Context, ex Executor, jobID string) (string, error) {
	var s string
	err := ex.QueryRow(ctx, `SELECT state FROM jobs WHERE id = $1`, jobID).Scan(&s)
	return s, err
}

// ledgerRows counts jobID's ledger rows.
func ledgerRows(t *testing.T, db Executor, jobID string) int64 {
	t.Helper()
	return countRows(t, db, "ledger WHERE job_id = $1", jobID)
}

// kindJob is a job as these tests check it: its list view and its metadata.
type kindJob struct {
	JobView
	Metadata map[string]any
}

// listJobsOfKind reads every job of kind.
func listJobsOfKind(t *testing.T, db Executor, kind string) []kindJob {
	t.Helper()
	views, err := ListJobs(context.Background(), db, ListJobsParams{Kind: kind})
	require.NoError(t, err)
	out := make([]kindJob, len(views))
	for i, v := range views {
		out[i].JobView = v
		require.NoError(t, json.Unmarshal(jobRowByID(t, db, v.ID).Metadata, &out[i].Metadata))
	}
	return out
}

// onlyRun reads the job's runs and requires there is exactly one.
func (e *ledgerEnv) onlyRun(t *testing.T) JobRunView {
	t.Helper()
	runs, err := ListRuns(context.Background(), e.db, e.jobID, ListRunsParams{})
	require.NoError(t, err)
	require.Len(t, runs, 1, "one attempt, one run")
	return runs[0]
}

// logged returns the log records with message msg.
func (e *ledgerEnv) logged(msg string) []map[string]any {
	var out []map[string]any
	for _, rec := range e.logs.records() {
		if rec["msg"] == msg {
			out = append(out, rec)
		}
	}
	return out
}

// assertCompletedOnce checks what a completion the worker committed leaves: a
// succeeded job with its lease cleared, one successful run that applied it,
// its finish logged once, one OnFinish and no supersede, and one ledger row.
func (e *ledgerEnv) assertCompletedOnce(t *testing.T) JobRunView {
	t.Helper()
	row := jobRowByID(t, e.db, e.jobID)
	assert.Equal(t, string(StateSucceeded), row.State)
	assert.NotNil(t, row.FinalizedAt, "the job is finalized")
	assert.Nil(t, row.LeaseToken, "the lease token is cleared")
	assert.Nil(t, row.LeasedUntil, "the lease is cleared")

	run := e.onlyRun(t)
	assert.Equal(t, string(OutcomeSuccess), run.Outcome)
	assert.False(t, run.Superseded, "the completion applied to the job")
	assert.Equal(t, string(StateSucceeded), run.JobState)
	require.NotNil(t, run.FinishedAt)
	require.NotNil(t, run.DurationMs)
	assert.GreaterOrEqual(t, *run.DurationMs, 0)
	assert.EqualValues(t, 1, countRows(t, e.db, "job_run_finishes WHERE run_id = $1", run.ID),
		"the run's finish is logged once")

	_, _, finishes, retries := e.obs.snapshot()
	require.Len(t, finishes, 1, "OnFinish fires once")
	assert.Equal(t, OutcomeSuccess, finishes[0].Outcome)
	assert.Equal(t, StateSucceeded, finishes[0].State)
	require.NoError(t, finishes[0].Err)
	assert.Equal(t, run.ID, finishes[0].RunID)
	assert.Empty(t, retries)
	assert.Empty(t, e.obs.snapshotSupersedes(), "a completion in the worker's transaction is not a supersede")

	assert.EqualValues(t, 1, ledgerRows(t, e.db, e.jobID), "the ledger row exists once")
	return run
}

// --- the suites ---------------------------------------------------------------

// completeTxCommitsSuite proves the write and the completion commit together:
// neither is visible before the worker's commit, and both are after it.
func completeTxCommitsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	var seen struct {
		state  string
		ledger int64
	}
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		tx, err := e.db.Begin(ctx)
		if err != nil {
			return Result{}, err
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		if err := post(ctx, tx, job); err != nil {
			return Result{}, err
		}
		result := Result{Output: map[string]any{"posted": job.Args.Amount}, CostMicros: 42}
		if err := CompleteTx(ctx, tx, job, result); err != nil {
			return Result{}, err
		}
		// Another connection sees neither write until the commit.
		if seen.state, err = readState(ctx, e.db, job.ID); err != nil {
			return Result{}, err
		}
		if seen.ledger, err = readCount(ctx, e.db, `SELECT count(*) FROM ledger WHERE job_id = $1`, job.ID); err != nil {
			return Result{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	}, InsertOpts{})

	e.run(t)

	assert.Equal(t, string(StateRunning), seen.state, "before the commit the job is still running")
	assert.Zero(t, seen.ledger, "before the commit the ledger row is not visible")
	run := e.assertCompletedOnce(t)
	assert.JSONEq(t, `{"posted":125}`, string(run.Output), "the run carries the result CompleteTx was given")
	require.NotNil(t, run.CostMicros)
	assert.EqualValues(t, 42, *run.CostMicros)
	assert.Empty(t, e.logged(logClaimLost))
	assert.Empty(t, e.logged(logLateError))
}

// completeTxSlotsSuite proves the jobs of a Runner of eight slots can each complete in
// a transaction of their own at the same time: every job ends in one attempt, with
// one ledger row.
func completeTxSlotsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const slots, jobs = 8, 64
	var working atomic.Int32
	full := make(chan struct{})
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		if working.Add(1) == slots {
			close(full)
		}
		select {
		case <-full: // every slot goes for the database together
		case <-ctx.Done():
			return Result{}, ctx.Err()
		}
		return Result{}, e.postAndComplete(ctx, job, Result{})
	}, InsertOpts{}, func(cfg *RunnerConfig) { cfg.Concurrency = slots })
	for range jobs - 1 {
		_, err := Insert(t.Context(), NewClient(e.db), ledgerArgs{Amount: 125}, InsertOpts{})
		require.NoError(t, err)
	}
	require.NoError(t, drain(t, e.runner))

	assert.EqualValues(t, jobs, working.Load(), "each job's worker ran once")
	assert.EqualValues(t, jobs, countJobsInState(t, e.db, StateSucceeded))
	assert.EqualValues(t, jobs, countRows(t, e.db, "job_runs WHERE outcome = $1", string(OutcomeSuccess)))
	assert.EqualValues(t, jobs, countRows(t, e.db, "job_runs"))
	assert.EqualValues(t, jobs, countRows(t, e.db, "ledger"))
	assert.EqualValues(t, jobs, countRows(t, e.db, "(SELECT DISTINCT job_id FROM ledger) AS posted"), "one row a job")
	_, _, finishes, _ := e.obs.snapshot()
	assert.Len(t, finishes, jobs)
	assert.Empty(t, e.obs.snapshotSupersedes())
}

// completeTxRollbackSuite proves a rolled-back transaction takes the
// completion with it: the Runner finalizes what the worker returned.
func completeTxRollbackSuite(t *testing.T, open dbOpener) {
	t.Helper()
	var inTx string
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		tx, err := e.db.Begin(ctx)
		if err != nil {
			return Result{}, err
		}
		if err := post(ctx, tx, job); err != nil {
			return Result{}, err
		}
		if err := CompleteTx(ctx, tx, job, Result{Output: "posted"}); err != nil {
			return Result{}, err
		}
		// Inside the transaction the job reads as completed.
		if inTx, err = readState(ctx, tx, job.ID); err != nil {
			return Result{}, err
		}
		if err := tx.Rollback(ctx); err != nil {
			return Result{}, err
		}
		return Result{}, errors.New("the ledger refused the posting")
	}, InsertOpts{})

	e.run(t)

	assert.Equal(t, string(StateSucceeded), inTx, "inside the worker's transaction the job had succeeded")
	assert.Equal(t, string(StateRetryable), jobState(t, e.db, e.jobID), "the rollback left the job to the Runner")
	run := e.onlyRun(t)
	assert.Equal(t, string(OutcomeError), run.Outcome)
	assert.False(t, run.Superseded)
	assert.Equal(t, string(StateRetryable), run.JobState)
	assert.Empty(t, run.Output, "the rolled-back result left nothing on the run")
	assert.Zero(t, ledgerRows(t, e.db, e.jobID), "the ledger row was rolled back")

	_, _, finishes, retries := e.obs.snapshot()
	require.Len(t, finishes, 1)
	assert.Equal(t, OutcomeError, finishes[0].Outcome)
	assert.Len(t, retries, 1)
	assert.Empty(t, e.obs.snapshotSupersedes())
	assert.Empty(t, e.logged(logLateError))
}

// completeTxLostClaimSuite proves the fence: an attempt whose claim the sweep
// took gets ErrClaimLost from CompleteTx, which writes nothing.
func completeTxLostClaimSuite(t *testing.T, open dbOpener) {
	t.Helper()
	ctx := context.Background()
	entered, swept := make(chan struct{}), make(chan struct{})
	sweepDone := sync.OnceFunc(func() { close(swept) })
	var completeErr error
	var stateInTx string
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		close(entered)
		<-swept
		tx, err := e.db.Begin(ctx)
		if err != nil {
			return Result{}, err
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		if err := post(ctx, tx, job); err != nil {
			return Result{}, err
		}
		completeErr = CompleteTx(ctx, tx, job, Result{Output: "posted"})
		if completeErr != nil {
			// The failed call left the transaction usable, and wrote nothing.
			if stateInTx, err = readState(ctx, tx, job.ID); err != nil {
				return Result{}, err
			}
			return Result{}, completeErr
		}
		if err := tx.Commit(ctx); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	}, InsertOpts{})

	cd := dispatchOne(t, e.runner, e.driver, sweepDone)
	select {
	case <-entered:
	case <-time.After(coopHung):
		t.Fatal("the worker never started")
	}
	e.driver.hold()
	n, err := e.driver.Sweep(ctx, time.Now().Add(2*coopLease))
	require.NoError(t, err)
	require.Equal(t, 1, n, "the sweep reclaimed the job from the running attempt")
	sweepDone()
	e.driver.resume()
	cd.wait(t)

	require.ErrorIs(t, completeErr, ErrClaimLost, "the fence refused the completion")
	assert.Equal(t, string(StateAvailable), stateInTx, "the job is as the sweep left it")
	assert.Equal(t, string(StateAvailable), jobState(t, e.db, e.jobID))
	assert.Zero(t, ledgerRows(t, e.db, e.jobID), "the worker rolled its write back")
	run := e.onlyRun(t)
	assert.NotEqual(t, string(OutcomeSuccess), run.Outcome, "nothing recorded a success")
	assert.True(t, run.Superseded, "the Runner's own finalize found the claim gone too")
	_, _, finishes, _ := e.obs.snapshot()
	assert.Empty(t, finishes)
	assert.Len(t, e.obs.snapshotSupersedes(), 1)
}

// completeTxHeartbeatSuite proves the heartbeat treats a completion as the end
// of the attempt, not as a lost claim: a worker that lingers after its commit
// sees no warning, and CancelOnLostClaim does not cancel it.
func completeTxHeartbeatSuite(t *testing.T, open dbOpener) {
	t.Helper()
	committed, lingered := make(chan struct{}), make(chan struct{})
	stopLingering := sync.OnceFunc(func() { close(lingered) })
	var cancelledCause atomic.Value
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		if err := e.postAndComplete(ctx, job, Result{}); err != nil {
			return Result{}, err
		}
		close(committed)
		select {
		case <-ctx.Done():
			cancelledCause.Store(context.Cause(ctx))
		case <-lingered:
		}
		return Result{}, nil
	}, InsertOpts{}, func(cfg *RunnerConfig) { cfg.CancelOnLostClaim = true })

	cd := dispatchOne(t, e.runner, e.driver, stopLingering)
	select {
	case <-committed:
	case <-time.After(coopHung):
		t.Fatal("the worker never committed")
	}
	// Every renewal from the commit on finds the claim gone, so the first to do so
	// is the first after the commit.
	e.driver.waitLost(t)
	time.Sleep(8 * coopHeartbeat)
	afterLinger := e.driver.lost.Load()
	stopLingering()
	cd.wait(t)

	assert.EqualValues(t, 1, afterLinger,
		"the heartbeat stopped at the first renewal after the commit, not one a tick")
	assert.Nil(t, cancelledCause.Load(), "the completed attempt's context was not cancelled")
	assert.Empty(t, e.logged(logClaimLost), "a completion is not a lost claim")
	e.assertCompletedOnce(t)
}

// completeTxLateErrorSuite proves an error the worker returns after its commit
// changes nothing: the completion stands, the Result returned with the error is
// ignored, and the Runner warns once.
func completeTxLateErrorSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		if err := e.postAndComplete(ctx, job, Result{Output: "posted"}); err != nil {
			return Result{}, err
		}
		return Result{
			Output:    "ignored",
			FollowUps: []FollowUp{{Kind: "ledger.receipt", Args: receiptArgs{Amount: 1}}},
		}, errors.New("the receipt email failed")
	}, InsertOpts{})

	e.run(t)

	run := e.assertCompletedOnce(t)
	assert.JSONEq(t, `"posted"`, string(run.Output), "the run keeps the completion's output")
	assert.Nil(t, run.Error, "the late error is not recorded on the run")
	assert.Zero(t, countJobsOfKind(t, e.db, "ledger.receipt"), "the Result returned with the error is ignored")

	lines := e.logged(logLateError)
	require.Len(t, lines, 1, "the late error is logged once")
	assert.Equal(t, slog.LevelWarn.String(), lines[0]["level"])
	assert.Equal(t, e.jobID, lines[0]["job_id"])
	assert.Equal(t, run.ID, lines[0]["run_id"])
	assert.Equal(t, "ledger.post", lines[0]["kind"])
	assert.EqualValues(t, 1, lines[0]["attempt"])
	assert.Equal(t, "the receipt email failed", lines[0]["error"])
}

// completeTxCancelledSuite proves the drain case: CompleteTx on a cancelled
// context writes nothing, and the Runner, whose finalize does not depend on that
// context, records the attempt.
func completeTxCancelledSuite(t *testing.T, open dbOpener) {
	t.Helper()
	var completeErr error
	e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
		tx, err := e.db.Begin(ctx)
		if err != nil {
			return Result{}, err
		}
		defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
		if err := post(ctx, tx, job); err != nil {
			return Result{}, err
		}
		drained, cancel := context.WithCancel(ctx)
		cancel()
		if completeErr = CompleteTx(drained, tx, job, Result{}); completeErr != nil {
			return Result{}, completeErr
		}
		if err := tx.Commit(ctx); err != nil {
			return Result{}, err
		}
		return Result{}, nil
	}, InsertOpts{})

	e.run(t)

	require.ErrorIs(t, completeErr, context.Canceled)
	assert.Zero(t, ledgerRows(t, e.db, e.jobID))
	assert.Equal(t, string(StateRetryable), jobState(t, e.db, e.jobID), "the Runner finalized the attempt")
	run := e.onlyRun(t)
	assert.Equal(t, string(OutcomeError), run.Outcome)
	assert.False(t, run.Superseded)
	_, _, finishes, _ := e.obs.snapshot()
	assert.Len(t, finishes, 1)
	assert.Empty(t, e.obs.snapshotSupersedes())
}

// completeTxFollowUpsSuite proves a completion's follow-ups are enqueued as a
// finalize's are, with their kind's Defaults and the Runner's InsertHook, and
// commit with the worker's transaction; and that completing a group's last child
// enqueues what follows the group.
func completeTxFollowUpsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	ctx := context.Background()

	t.Run("follow-ups commit with the worker's transaction", func(t *testing.T) {
		t.Parallel()
		var beforeCommit int64
		hook := func(_ context.Context, in InsertInfo) map[string]any {
			return map[string]any{"spawned_by": in.SpawnedBy, "source": string(in.Source)}
		}
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			tx, err := e.db.Begin(ctx)
			if err != nil {
				return Result{}, err
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			if err := post(ctx, tx, job); err != nil {
				return Result{}, err
			}
			result := Result{FollowUps: []FollowUp{{Kind: "ledger.receipt", Args: receiptArgs{Amount: job.Args.Amount}}}}
			if err := CompleteTx(ctx, tx, job, result); err != nil {
				return Result{}, err
			}
			if beforeCommit, err = readCount(ctx, e.db, `SELECT count(*) FROM jobs WHERE kind = 'ledger.receipt'`); err != nil {
				return Result{}, err
			}
			if err := tx.Commit(ctx); err != nil {
				return Result{}, err
			}
			return Result{}, nil
		}, InsertOpts{}, func(cfg *RunnerConfig) {
			cfg.Client = NewClientWithOptions(cfg.DB, ClientOpts{InsertHook: hook})
		})

		e.run(t)

		assert.Zero(t, beforeCommit, "the follow-up is not visible before the commit")
		run := e.assertCompletedOnce(t)
		assert.Equal(t, 1, run.EnqueuedChildren)
		receipts := listJobsOfKind(t, e.db, "ledger.receipt")
		require.Len(t, receipts, 1, "the follow-up exists once")
		child := receipts[0]
		assert.Equal(t, "receipts", child.Queue, "the kind's Defaults routed it")
		assert.Equal(t, 7, child.Priority)
		assert.Equal(t, []string{"ledger"}, child.Tags)
		assert.Equal(t, string(StateAvailable), child.State)
		assert.Equal(t, e.jobID, child.Metadata["spawned_by"], "the Runner's InsertHook stamped it")
		assert.Equal(t, string(InsertSourceFollowUp), child.Metadata["source"])
	})

	t.Run("completing the last child ends the group", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		mustExec(t, db, ledgerDDL)
		d := driverForTest(t, db)
		parentID, err := Insert(ctx, NewClient(db), receiptArgs{}, InsertOpts{Queue: "parents"})
		require.NoError(t, err)
		parent := claimOneFrom(t, d, ctx, "parents")
		finalizeJob(t, d, ctx, parent, Result{
			FollowUps:     []FollowUp{{Kind: "ledger.post", Parent: true, Args: ledgerArgs{Amount: 9}}},
			OnChildrenEnd: []Continuation{{On: EndAny, Kind: "ledger.reconcile"}},
		}, nil)
		require.EqualValues(t, 1, countJobsOfKind(t, db, "ledger.post"))
		require.Zero(t, countJobsOfKind(t, db, "ledger.reconcile"))

		var inTx int64
		reg := NewRegistry()
		Register(reg, ledgerWorker{fn: func(ctx context.Context, job *Job[ledgerArgs]) (Result, error) {
			tx, err := db.Begin(ctx)
			if err != nil {
				return Result{}, err
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			if err := post(ctx, tx, job); err != nil {
				return Result{}, err
			}
			if err := CompleteTx(ctx, tx, job, Result{}); err != nil {
				return Result{}, err
			}
			if inTx, err = readCount(ctx, tx, `SELECT count(*) FROM jobs WHERE kind = 'ledger.reconcile'`); err != nil {
				return Result{}, err
			}
			return Result{}, tx.Commit(ctx)
		}})
		r := coopRunner(t, db, d, reg, false, nil, &recordingHandler{})
		_, ran, err := StepRunner(ctx, r)
		require.NoError(t, err)
		require.True(t, ran)

		assert.EqualValues(t, 1, inTx, "the group ended inside the worker's transaction")

		conts := listJobsOfKind(t, db, "ledger.reconcile")
		require.Len(t, conts, 1, "the child's completion ended the group once")
		ended, ok := endedOf(jobRowByID(t, db, conts[0].ID).Metadata)
		require.True(t, ok)
		assert.Equal(t, parentID, ended.JobID)
	})
}

// completeTxWakesSuite proves a completion's follow-ups wake their queue only
// once the worker's transaction has committed: through the transaction's own
// AfterCommitter when it has one, through the Runner when it has none, and
// never after a rollback.
func completeTxWakesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	receipt := Result{FollowUps: []FollowUp{{Kind: "ledger.receipt", Args: receiptArgs{Amount: 1}}}}

	type seen struct {
		wokenBeforeCommit, wokenAfterCommit bool
		registered                          int
	}
	// setup returns the channel the queue's next wake closes, taken before the
	// attempt: a subscription replaces a closed channel when asked for the
	// next one.
	setup := func(t *testing.T, fn func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], woke <-chan struct{}) (seen, error)) (*ledgerEnv, <-chan struct{}, *seen) {
		t.Helper()
		hub := NewWakeups()
		sub := hub.subscribe([]string{"receipts"})
		t.Cleanup(sub.cancel)
		woke := sub.channel()
		got := &seen{}
		e := newLedgerEnv(t, open, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			s, err := fn(ctx, e, job, woke)
			*got = s
			return Result{}, err
		}, InsertOpts{}, func(cfg *RunnerConfig) { cfg.Wakeups = hub })
		return e, woke, got
	}

	t.Run("through the transaction's AfterCommitter", func(t *testing.T) {
		t.Parallel()
		e, woke, got := setup(t, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], woke <-chan struct{}) (seen, error) {
			var s seen
			inner, err := e.db.Begin(ctx)
			if err != nil {
				return s, err
			}
			tx := &afterCommitTx{TxExecutor: inner}
			defer func() { _ = inner.Rollback(context.WithoutCancel(ctx)) }()
			if err := post(ctx, tx, job); err != nil {
				return s, err
			}
			if err := CompleteTx(ctx, tx, job, receipt); err != nil {
				return s, err
			}
			s.wokenBeforeCommit, s.registered = woken(woke), tx.registered()
			if err := tx.commit(ctx); err != nil {
				return s, err
			}
			s.wokenAfterCommit = woken(woke)
			return s, nil
		})
		e.run(t)
		assert.False(t, got.wokenBeforeCommit)
		assert.Equal(t, 1, got.registered, "the wake waits on the transaction's own hook")
		assert.True(t, got.wokenAfterCommit, "the commit's hook woke the queue")
		assert.True(t, woken(woke))
		e.assertCompletedOnce(t)
	})

	t.Run("through the Runner without one", func(t *testing.T) {
		t.Parallel()
		e, woke, got := setup(t, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], woke <-chan struct{}) (seen, error) {
			var s seen
			err := e.postAndComplete(ctx, job, receipt)
			s.wokenAfterCommit = woken(woke)
			return s, err
		})
		e.run(t)
		assert.False(t, got.wokenAfterCommit, "the worker's commit wakes nothing itself")
		assert.True(t, woken(woke), "the Runner woke the queue once it confirmed the commit")
		e.assertCompletedOnce(t)
	})

	t.Run("never after a rollback", func(t *testing.T) {
		t.Parallel()
		e, woke, _ := setup(t, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs], _ <-chan struct{}) (seen, error) {
			var s seen
			tx, err := e.db.Begin(ctx)
			if err != nil {
				return s, err
			}
			if err := CompleteTx(ctx, tx, job, receipt); err != nil {
				return s, err
			}
			if err := tx.Rollback(ctx); err != nil {
				return s, err
			}
			return s, errors.New("rolled back")
		})
		e.run(t)
		assert.False(t, woken(woke), "a rolled-back completion wakes nothing")
		assert.Zero(t, countJobsOfKind(t, e.db, "ledger.receipt"))
		assert.Equal(t, string(StateRetryable), jobState(t, e.db, e.jobID))
	})
}

// TestCompleteTxRefusesMisuse proves each misuse is a *ValidationError naming
// what was wrong, and that a call that failed does not count as the attempt's
// completion.
func TestCompleteTxRefusesMisuse(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	requireInvalid := func(t *testing.T, err error, field string) {
		t.Helper()
		var ve *ValidationError
		require.ErrorAs(t, err, &ve)
		assert.Equal(t, field, ve.Field)
		assert.ErrorIs(t, err, ErrValidation)
	}

	t.Run("a nil job, or one the Runner did not build", func(t *testing.T) {
		t.Parallel()
		db := sqliteOpener(t)
		tx := beginTx(t, db)
		requireInvalid(t, CompleteTx[ledgerArgs](ctx, tx, nil, Result{}), "job")
		requireInvalid(t, CompleteTx(ctx, tx, &Job[ledgerArgs]{ID: ids.NewID()}, Result{}), "job")
	})

	t.Run("inside an attempt", func(t *testing.T) {
		t.Parallel()
		errs := map[string]error{}
		var mu sync.Mutex
		record := func(name string, err error) {
			mu.Lock()
			defer mu.Unlock()
			errs[name] = err
		}
		e := newLedgerEnv(t, sqliteOpener, func(ctx context.Context, e *ledgerEnv, job *Job[ledgerArgs]) (Result, error) {
			tx, err := e.db.Begin(ctx)
			if err != nil {
				return Result{}, err
			}
			defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
			snooze := time.Minute
			record("nil tx", CompleteTx(ctx, nil, job, Result{}))
			record("a pool", CompleteTx(ctx, e.db, job, Result{}))
			record("a snooze", CompleteTx(ctx, tx, job, Result{Snooze: &snooze}))
			record("a cancel", CompleteTx(ctx, tx, job, Result{Cancel: true}))
			// A call whose writes fail does not count: the result has no child to follow.
			record("a failed call", CompleteTx(ctx, tx, job, Result{OnChildrenEnd: []Continuation{{On: EndAny, Kind: "ledger.reconcile"}}}))

			// A second call while the first is still running.
			gate := &gatedTx{TxExecutor: tx, entered: make(chan struct{}), release: make(chan struct{})}
			first := make(chan error, 1)
			go func() { first <- CompleteTx(ctx, gate, job, Result{Output: "first"}) }()
			select {
			case <-gate.entered:
			case <-time.After(coopHung):
				return Result{}, errors.New("the first call never reached its first statement")
			}
			record("while running", CompleteTx(ctx, tx, job, Result{}))
			close(gate.release)
			record("first", <-first)
			record("after done", CompleteTx(ctx, tx, job, Result{}))
			if err := post(ctx, tx, job); err != nil {
				return Result{}, err
			}
			return Result{}, tx.Commit(ctx)
		}, InsertOpts{})

		e.run(t)

		requireInvalid(t, errs["nil tx"], "tx")
		requireInvalid(t, errs["a pool"], "tx")
		requireInvalid(t, errs["a snooze"], "result")
		requireInvalid(t, errs["a cancel"], "result")
		require.ErrorIs(t, errs["a failed call"], ErrNoChildren)
		requireInvalid(t, errs["while running"], "job")
		require.NoError(t, errs["first"], "the first complete call succeeds after the failed one")
		requireInvalid(t, errs["after done"], "job")
		run := e.assertCompletedOnce(t)
		assert.JSONEq(t, `"first"`, string(run.Output))
	})
}

// gatedTx holds the first statement run through it until release is closed,
// and closes entered when that statement arrives.
type gatedTx struct {
	TxExecutor
	entered, release chan struct{}
	once             sync.Once
}

func (g *gatedTx) Dialect() Dialect { return dialectOf(g.TxExecutor) }

func (g *gatedTx) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	g.once.Do(func() {
		close(g.entered)
		<-g.release
	})
	return g.TxExecutor.Exec(ctx, query, args...)
}

// completeTxStatementSuite pins CompleteTx's statements on the worker's
// transaction, and the Runner's one read that confirms the commit.
func completeTxStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	d := driverForTest(t, db)
	r := hotPathRunner(t, db, d)
	ctx := context.Background()
	raw, runID := seedLeasedJob(t, db, d, time.Now())
	job := &Job[ledgerArgs]{ID: raw.ID, completion: &txCompletion{runner: r, raw: raw, runID: runID, started: time.Now()}}

	log := &statementLog{}
	tx := beginTx(t, db)
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	require.NoError(t, CompleteTx(ctx, tx, job, Result{}))
	want := []string{"SAVEPOINT", "UPDATE", "WITH", "RELEASE"}
	if dialectOf(db) == DialectSQLite {
		want = []string{"SAVEPOINT", "UPDATE", "UPDATE", "INSERT", "RELEASE"}
	}
	assert.Equal(t, want, log.take(), "the fenced advance, and the run row with its finish entry, in a savepoint")
	require.NoError(t, tx.Commit(ctx))
	log.take()

	completed, err := runCompletedByAttempt(ctx, r.cfg.DB, runID)
	require.NoError(t, err)
	assert.True(t, completed)
	assert.Equal(t, []string{"SELECT"}, log.take(), "the Runner confirms the commit with one read")
}
