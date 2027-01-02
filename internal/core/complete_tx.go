package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// CompleteTx completes job as a success with result on tx, the worker's own
// transaction, so the job's completion commits or rolls back with the worker's
// writes. A worker whose effect is a write to the runtime's own database (a
// state change, a ledger row, an aggregate) calls it last, just before its
// commit, and a crash can then never leave the write done and the job still
// running, or the job done and the write missing:
//
//	func (w PostWorker) Work(ctx context.Context, job *flywheel.Job[PostArgs]) (flywheel.Result, error) {
//		tx, err := w.pool.Begin(ctx)
//		if err != nil {
//			return flywheel.Result{}, err
//		}
//		defer tx.Rollback(ctx)
//		if _, err := tx.Exec(ctx, `INSERT INTO ledger (account, amount) VALUES ($1, $2)`,
//			job.Args.Account, job.Args.Amount); err != nil {
//			return flywheel.Result{}, err
//		}
//		if err := flywheel.CompleteTx(ctx, pgxexec.Wrap(tx), job, flywheel.Result{}); err != nil {
//			return flywheel.Result{}, err
//		}
//		return flywheel.Result{}, tx.Commit(ctx)
//	}
//
// It writes on tx what the Runner's finalize writes for a success, through the
// same code: the job's state advance, under the same fence (the job must still
// be running under this attempt's claim); result's FollowUps, with their kinds'
// Defaults and the Runner's InsertHook, and its OnChildrenEnd; what follows the end of
// the job, and of the group it is in; and the attempt's run row, with result's Output and
// CostMicros, and its finish entry. They run in a savepoint, so a failure
// undoes only them and leaves tx usable. None of it is visible to anyone else
// until tx commits, and a rollback undoes it with the worker's own writes.
//
// After Work returns, the Runner reads the attempt's run row. If tx committed,
// the job is done: the Runner reports the success to its Observer (OnFinish,
// never OnSupersede) and finalizes nothing, so Work must commit or roll back
// before it returns. An error Work returns after the commit does not undo the
// completion: the Runner logs it at warn and ignores whatever Result Work
// returned with it. If tx rolled back, the Runner finalizes what Work returned,
// as it would have without CompleteTx. With a Wakeups hub, the follow-ups wake
// their queues only after the commit: through tx's AfterCommitter when it has
// one, otherwise from the Runner once its read confirms the commit.
//
// On PostgreSQL a CompleteTx can lose to another transaction: with a deadlock
// (SQLSTATE 40P01), or, when tx is stricter than READ COMMITTED, with a serialization
// failure (40001) because the job's parent, or another child of the same parent, has
// changed since tx began. Roll back and return the error, wrapped in any way: the
// Runner snoozes the job for a random time of up to a second, with the error on its
// run, and spends no attempt. A returned Cancel, Snooze, Permanent or ErrValidation
// still decides, as does a panic, and a later call to CompleteTx takes the place of
// this one. Any other 40001 is an error like any other, one on the job's own row or
// at the worker's own commit included. READ COMMITTED, PostgreSQL's default, meets
// none of the 40001s: use it.
//
// It returns ErrClaimLost, wrapped, when the attempt no longer holds its
// claim: the lease sweep reclaimed the job, or an operator cancelled or retried
// it. Roll back and return; the job belongs to another attempt now. It returns
// a *ValidationError for a nil job, a Job the Runner did not build (one a test
// constructs: run the job with flywheeltest.Work instead), a nil tx, a tx that
// can begin transactions (a pool, which would commit the completion apart from
// the worker's writes), a result with Snooze or Cancel, and a second call in one
// attempt, once a call has succeeded or while one is still running. A call that
// failed does not count: the worker may call again.
//
// From its state advance until the commit, tx holds the job's row lock on
// PostgreSQL, and the write lock on SQLite, so the attempt's lease renewal
// waits for the commit, and one that waits past its deadline logs a failed
// renewal and retries; that is why CompleteTx comes last. On PostgreSQL the renewals
// of two others can wait for the commit as well: those of the live children the job
// already has, when result has an OnChildrenEnd, since tx then holds their rows, and
// that of the job's parent, when the parent was retried and still has the list of
// its run before, or when tx is stricter than READ COMMITTED. On SQLite every other
// write to the file waits for the commit too: the claims, and the renewals and
// finalizes of the other jobs. Begin tx there with the Runner's own executor (a
// Beginner), so that it takes its turn among them. A *sql.Tx takes none, and needs
// WrapSQL's WithDialect(DialectSQLite), since WrapSQL detects the dialect only from
// a *sql.DB.
//
// On PostgreSQL the job's finish, and the run's, is the start of CompleteTx's
// own statement, statement_timestamp(), rather than the start of tx, which may
// have begun long before; the follow-ups are stamped with tx's now(), as any
// insert in it is. On SQLite, or with a clock attached to ctx, it is the
// process's reading.
//
// A result it cannot store (ErrFollowUpLimit, ErrNoChildren, a Continuation that is
// refused, an output that cannot be encoded) is an ordinary error
// too, returned to the worker, which may call again with another result. Returned
// from Work it is classified as any error is; only the Runner's own finalize
// discards the job for it. So is a busy SQLite database, which only the Runner's
// own finalize waits for: here the transaction is the worker's.
//
// It completes successes only. A snooze, a retry or a cancel decides when the
// job runs again, not anything about the worker's data, so those stay with the
// Runner: return them from Work. A failure that must undo the worker's writes
// is a rollback and a returned error. For an effect on another system, key it
// on Job.EffectKey instead.
func CompleteTx[A Args](ctx context.Context, tx Executor, job *Job[A], result Result) error {
	if job == nil {
		return newValidationError("job", "is nil")
	}
	return job.completion.complete(ctx, tx, result)
}

// The states of an attempt's completion. A call moves it from idle to running,
// and on to done when its statements succeed or back to idle when they fail.
const (
	completionIdle int32 = iota
	completionRunning
	completionDone
)

// txCompletion is how far one attempt has come to its end, its CompleteTx above
// all, shared by the Job its worker receives, the attempt's heartbeat, and the
// Runner's dispatch.
type txCompletion struct {
	runner *Runner
	raw    RawJob
	runID  string
	// started is the Runner's reading at the attempt's start, on the process's
	// monotonic clock; duration_ms is measured from it.
	started time.Time

	state atomic.Int32
	// conflicted is set while the last CompleteTx failed on a groupChangedError or a
	// deadlock: it lost to another transaction, and running again is all it takes. It
	// is what the Runner goes by, since the worker may return the error wrapped in any
	// way, or as text (settle).
	conflicted atomic.Bool
	// returned is set once the worker has returned: from then on the Runner settles
	// the attempt and reports how it ended.
	returned atomic.Bool
	// finished is CompleteTx's reading of the process's clock, the attempt's
	// finish, and finishedOn the finish the rows hold: the database's stamp
	// when its clock decided, else finished. took is how long CompleteTx's
	// statements took. They are written before state becomes done and read
	// only after it is.
	finished, finishedOn time.Time
	took                 time.Duration
	// freed are the limits of which the completion has freed a place, for the Runner to release
	// once it has committed. It is written as they are.
	freed []LimitKey

	// wakes are the follow-ups' wakes waiting for the commit, when the worker's
	// transaction has no AfterCommitter of its own: the Runner sends them once
	// its read confirms the commit, and drops them otherwise.
	mu    sync.Mutex
	wakes []func()
}

// complete is CompleteTx on the attempt c is, nil for a Job the Runner did not
// build.
func (c *txCompletion) complete(ctx context.Context, tx Executor, result Result) error {
	switch {
	case c == nil:
		return newValidationError("job", "was not built by a Runner: CompleteTx completes the Job a Runner "+
			"passes to Work")
	case tx == nil:
		return newValidationError("tx", "is nil")
	case result.Snooze != nil || result.Cancel:
		return newValidationError("result", "has Snooze or Cancel: CompleteTx records a success; return a "+
			"snooze or a cancel from Work instead")
	}
	if _, ok := tx.(Beginner); ok {
		return newValidationError("tx", "can begin transactions: pass the transaction the worker's writes "+
			"run on, not a pool")
	}
	if !c.state.CompareAndSwap(completionIdle, completionRunning) {
		return newValidationError("job", "is already completed in its transaction, or a CompleteTx for it "+
			"is still running")
	}
	c.conflicted.Store(false)
	finished := processNow(ctx)
	call := &runtimeCall{releases: true}
	finishedOn, err := c.write(withRuntimeCall(ctx, call), tx, result, finished)
	if err != nil {
		_, changed := errors.AsType[*groupChangedError](err)
		c.conflicted.Store(changed || isDeadlock(err))
		c.state.Store(completionIdle)
		return fmt.Errorf("jobs: complete in transaction: %w", err)
	}
	c.finished, c.finishedOn, c.took = finished, finishedOn, processNow(ctx).Sub(finished)
	c.freed = call.freed
	c.state.Store(completionDone)
	return nil
}

// write runs a success finalize's statements on tx, in a savepoint, and returns
// the finish the rows hold. Its context carries what the Runner's own finalize
// context does, for the follow-ups and the continuations: the Runner's
// Registry, for their kinds' Defaults; its Client, whose InsertHook stamps
// them; its hub, whose wakes wait for the commit (completionTx); and its Logger.
//
// On PostgreSQL the state advance stamps the statement's time, and the run row
// is given the instant the advance stored, so the job and the run agree. On SQLite
// finishedAt is as good: the worker's transaction holds the file already, from its
// BEGIN with WrapSQL and from its first write otherwise, so nothing is waited for
// between that reading and these writes. When these are the first writes of a
// transaction begun without the lock, they may wait for the connection's busy
// timeout after the reading, and that counts as part of the time to the commit, as
// whatever the worker does next.
func (c *txCompletion) write(ctx context.Context, tx Executor, result Result, finishedAt time.Time) (time.Time, error) {
	r := c.runner
	opts := driverOptsOf(r.cfg.Driver)
	ctx = r.stepContext(ctx)
	plan := planFinalize(c.raw, result, nil, finishedAt)
	clk := clockAt(ctx, tx, finishedAt).ofStatement()
	durationMs := int(finishedAt.Sub(c.started).Milliseconds())

	finishedOn := finishedAt
	err := inTx(ctx, completionTx{Executor: tx, completion: c}, func(ex Executor) error {
		var out FinalizeOutcome
		adv, err := advanceAttempt(ctx, ex, c.raw, plan, result, clk, &out)
		if err != nil {
			return err
		}
		if !adv.held {
			return ErrClaimLost
		}
		runClock := clk
		if adv.finished != nil {
			finishedOn = *adv.finished
			runClock = dbClock{at: *adv.finished, postgres: true}
		}
		_, err = recordAttempt(ctx, ex, opts, c.raw, c.runID, plan, adv, result, nil, runClock, durationMs)
		return err
	})
	return finishedOn, err
}

// settling reports whether the worker has returned, so that a claim found gone is
// the attempt's own end, or a loss the Runner is about to find and report itself.
func (c *txCompletion) settling() bool {
	return c != nil && c.returned.Load()
}

// lostConflict reports whether the attempt's last CompleteTx lost to another
// transaction: a job of its group had changed since the worker's transaction began,
// or the two deadlocked.
func (c *txCompletion) lostConflict() bool {
	return c != nil && c.conflicted.Load()
}

// done reports whether a CompleteTx of the attempt has succeeded. It says
// nothing about the commit, which is the worker's.
func (c *txCompletion) done() bool {
	return c != nil && c.state.Load() == completionDone
}

// committed reports whether the attempt's CompleteTx has committed: it
// succeeded, and its run reads as this attempt's success on ex. A read that
// fails reports false.
func (c *txCompletion) committed(ctx context.Context, ex Executor) bool {
	if !c.done() {
		return false
	}
	ok, err := runCompletedByAttempt(ctx, ex, c.runID)
	return err == nil && ok
}

// deferWake keeps fn until the Runner confirms the commit.
func (c *txCompletion) deferWake(fn func()) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.wakes = append(c.wakes, fn)
}

// takeWakes returns the deferred wakes and forgets them.
func (c *txCompletion) takeWakes() []func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	wakes := c.wakes
	c.wakes = nil
	return wakes
}

// completionTx is the worker's transaction as CompleteTx runs on it. It speaks
// the transaction's dialect, and it is an AfterCommitter, so the wakes of the
// follow-ups it inserts wait for the worker's commit: on the transaction's own
// AfterCommitter when it has one, otherwise on the attempt, for the Runner to
// send once it has seen the commit. Embedding the Executor interface keeps it
// from being a Beginner, so inTx opens a savepoint on it.
type completionTx struct {
	Executor

	completion *txCompletion
}

// Dialect implements DialectProvider: the dialect of the worker's transaction.
func (t completionTx) Dialect() Dialect { return dialectOf(t.Executor) }

// AfterCommit implements AfterCommitter.
func (t completionTx) AfterCommit(fn func()) {
	if ac := afterCommitterOf(t.Executor); ac != nil {
		ac.AfterCommit(fn)
		return
	}
	t.completion.deferWake(fn)
}

// driverOptsOf returns the options of d when it is, or unwraps to, a built-in
// driver (builtinDriver), and the defaults for any other: the
// follow-up limit and chunk size and the output cap CompleteTx applies as the driver's
// finalize would.
func driverOptsOf(d Driver) DriverOpts {
	switch drv := builtinDriver(d).(type) {
	case *postgresDriver:
		return drv.opts
	case *sqliteDriver:
		return drv.opts
	}
	return DriverOpts{}
}

// completedRunSQL reads what a run recorded, by its primary key.
const completedRunSQL = `SELECT outcome, superseded FROM job_runs WHERE id = $1`

// runCompletedByAttempt reports whether runID's attempt completed its job: its
// run reads success and was not superseded, which only a finalize that applied
// a success, or a committed CompleteTx, writes. A run still started (its
// worker's transaction rolled back), or none at all, reports false.
func runCompletedByAttempt(ctx context.Context, ex Executor, runID string) (bool, error) {
	var outcome string
	var superseded bool
	switch err := ex.QueryRow(ctx, completedRunSQL, runID).Scan(&outcome, &superseded); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	return outcome == string(OutcomeSuccess) && !superseded, nil
}

// confirmCompletedInTx settles an attempt whose worker's CompleteTx succeeded.
// One read of its run row (completedRunSQL), on RunnerConfig.DB and on a
// context without cancellation, tells whether the worker's transaction
// committed.
//
// When it did, the job is already succeeded and the run recorded, so there is
// nothing to finalize and confirmed is true: the wakes the completion deferred
// are sent, the job's place under a limit is released, an error the worker returned
// anyway is logged at warn, and the Observer is told of the success, timed by
// CompleteTx's own reading so the event and the run row agree. When it did not, the transaction rolled back:
// the deferred wakes are dropped and the caller finalizes what the worker
// returned. A read that meets a busy database is tried again as a finalize is
// (writeRetry). One that fails is returned as a failed finalize is, with nothing
// reported.
func (r *Runner) confirmCompletedInTx(
	ctx context.Context, raw RawJob, ev JobEvent, c *txCompletion, workErr error, at *attemptTimes, retry writeRetry,
) (confirmed bool, err error) {
	var committed bool
	err = retry.result(ctx, "completion check", func() (err error) {
		committed, err = runCompletedByAttempt(context.WithoutCancel(ctx), r.cfg.DB, ev.RunID)
		return err
	})
	wakes := c.takeWakes()
	if err != nil {
		return false, fmt.Errorf("jobs: confirm completion: %w", err)
	}
	if !committed {
		return false, nil
	}
	for _, wake := range wakes {
		wake()
	}
	r.owe(c.freed...)
	if workErr != nil {
		r.cfg.Logger.WarnContext(ctx, "jobs: worker returned an error after completing its job in its own "+
			"transaction; the completion stands",
			slog.String("job_id", raw.ID), slog.String("run_id", ev.RunID),
			slog.String("kind", raw.Kind), slog.Int("attempt", raw.Attempt),
			slog.String("error", workErr.Error()))
	}
	at.finished, at.finishedOn, at.finalizeDuration = c.finished, c.finishedOn, c.took
	r.observe(ctx, raw, ev, FinalizeOutcome{State: StateSucceeded, RunOutcome: OutcomeSuccess}, nil, *at)
	return true, nil
}
