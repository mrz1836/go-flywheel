package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sync"
)

// sqliteTx is a write transaction on a SQLite connection, begun with BEGIN
// IMMEDIATE (Beginner says why). It is written in SQL because database/sql has no
// way to ask for that: its BeginTx begins as the connection's DSN says.
//
// database/sql knows nothing of the transaction, so what a *sql.Tx does for its
// caller is done here:
//
//   - The end of Begin's context rolls it back, so one that is forgotten does
//     not hold the file for ever.
//   - Commit, Rollback and that context race to end it. The first one does, and
//     the others wait until it has, so the file is free when any of them
//     returns. It waits for the statements that are running, closes the rows
//     that are open, and gives the connection and the turn back.
//   - A context cancels a statement, but never COMMIT or ROLLBACK, whose outcome
//     would then be unknown. A BEGIN it cut short is rolled back, begun or not.
//
// It is stricter than a *sql.Tx in one thing. SQLite rolls a transaction back by
// itself after some errors, an interrupt among them, and the next statement
// would then run, and commit, on its own. So after such an error, and after a
// context that ended during a statement, it takes no more statements, and Commit
// rolls back. It knows those errors by their Code() (sqliteCode); a driver whose
// errors have none is held to its context alone. A rollback that SQL asked for,
// RAISE(ROLLBACK) in a trigger for one, has the code of the error it was asked
// for, so that one shows only when the transaction ends.
type sqliteTx struct {
	// ctx is the context it was begun on.
	ctx     context.Context //nolint:containedctx // the transaction ends with the context it began on, as a *sql.Tx does
	writer  *sqliteWriter
	unwatch func() bool

	// running is held for reading by each statement while it is in the driver,
	// and for writing by the end of the transaction.
	running sync.RWMutex
	// over is closed once the transaction has ended and its connection is back.
	over chan struct{}

	// mu guards the fields below. Nothing is waited for while it is held.
	mu sync.Mutex
	// rows are the results still open.
	rows []*sqliteRows
	// failed is the error after which no statement may run.
	failed error
	// ended is set by the first call that ends the transaction, to what the later
	// ones return.
	ended error
}

// beginSQLiteTx begins a transaction on w's connection, and releases w when it
// ends, or at once when it cannot begin.
func beginSQLiteTx(ctx context.Context, w *sqliteWriter) (TxExecutor, error) {
	// unsure is set while the connection may have a transaction open.
	begun, unsure := false, false
	defer func() {
		if !begun {
			w.release(unsure)
		}
	}()
	if err := w.checkVersion(context.WithoutCancel(ctx)); err != nil {
		return nil, err
	}
	w.startWait()
	var err error
	if !w.pooled {
		err = w.holdConn(ctx)
	}
	if err == nil {
		unsure = true
		_, err = w.on.ExecContext(ctx, "BEGIN IMMEDIATE")
	}
	w.endWait(err)
	if ended := ctx.Err(); ended != nil {
		err = ended
	}
	if err != nil {
		if unsure {
			// Whether a BEGIN that was cut short began is the driver's secret.
			rollbackErr := w.rollback()
			unsure = rollbackErr != nil && !hadNoSQLiteTx(rollbackErr)
		}
		return nil, err
	}
	begun = true
	w.turn.open()
	t := &sqliteTx{ctx: ctx, writer: w, over: make(chan struct{})}
	t.unwatch = context.AfterFunc(ctx, func() { _ = t.end(t.contextEnded(), nil) })
	return t, nil
}

// Dialect implements DialectProvider.
func (*sqliteTx) Dialect() Dialect { return DialectSQLite }

// Exec implements Executor.
func (t *sqliteTx) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	if err := t.start(ctx); err != nil {
		return 0, err
	}
	defer t.running.RUnlock()
	n, err := t.writer.exec(ctx, query, args)
	t.note(ctx, err)
	return n, err
}

// Query implements Executor.
func (t *sqliteTx) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	rows, err := t.query(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// QueryRow implements Executor.
func (t *sqliteTx) QueryRow(ctx context.Context, query string, args ...any) Row {
	rows, err := t.query(ctx, query, args)
	return &sqliteRow{rows: rows, err: err}
}

// query runs a query, whose rows the transaction closes if it ends first.
func (t *sqliteTx) query(ctx context.Context, query string, args []any) (*sqliteRows, error) {
	if err := t.start(ctx); err != nil {
		return nil, err
	}
	defer t.running.RUnlock()
	rows, err := t.writer.query(ctx, query, args)
	t.note(ctx, err)
	if err != nil {
		return nil, err
	}
	r := &sqliteRows{ctx: ctx, rows: rows, open: true, writer: t.writer}
	r.closed = func(failure error) {
		t.mu.Lock()
		t.rows = slices.DeleteFunc(t.rows, func(open *sqliteRows) bool { return open == r })
		t.mu.Unlock()
		t.note(context.Background(), failure)
	}
	t.mu.Lock()
	t.rows = append(t.rows, r)
	t.mu.Unlock()
	r.watch()
	return r, nil
}

// start lets one statement run, or says why it may not. When it returns nil the
// caller holds running, and gives it back when the statement has returned.
func (t *sqliteTx) start(ctx context.Context) error {
	t.running.RLock()
	err := ctx.Err()
	if err == nil {
		err = t.refusal()
	}
	if err != nil {
		t.running.RUnlock()
	}
	return err
}

// refusal is why the transaction takes no more statements, or nil.
func (t *sqliteTx) refusal() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case t.ended != nil:
		return t.ended
	case t.failed != nil:
		return fmt.Errorf("jobs: the transaction can only be rolled back, since an earlier statement in it failed: %w", t.failed)
	}
	return t.contextEnded()
}

// contextEnded is what a transaction that ended with the context it began on
// reports, or nil while that context goes on.
func (t *sqliteTx) contextEnded() error {
	if err := t.ctx.Err(); err != nil {
		return fmt.Errorf("%w: %w", sql.ErrTxDone, err)
	}
	return nil
}

// note keeps the first error after which the transaction can't be trusted: a
// statement's err that may have ended it, or the end of the statement's ctx.
func (t *sqliteTx) note(ctx context.Context, err error) {
	switch sqliteCode(err) {
	case sqliteBusy, sqliteNoMem, sqliteInterrupt, sqliteIOErr, sqliteFull:
	default:
		if ended := ctx.Err(); ended != nil {
			err = ended
		} else if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
			return
		}
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failed == nil {
		t.failed = err
	}
}

// Commit implements TxExecutor. It ends the transaction whatever it returns: on
// an ended ctx, after a statement that may have ended the transaction, and when
// COMMIT fails, it rolls back.
func (t *sqliteTx) Commit(ctx context.Context) error {
	return t.finish(func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if failed := t.failure(); failed != nil {
			return fmt.Errorf("jobs: the transaction was rolled back, since a statement in it failed: %w", failed)
		}
		if err := t.contextEnded(); err != nil {
			return err
		}
		_, err := t.writer.on.ExecContext(context.WithoutCancel(ctx), "COMMIT")
		return err
	})
}

// Rollback implements TxExecutor. It runs on an ended context too.
func (t *sqliteTx) Rollback(context.Context) error { return t.finish(nil) }

// finish is end for a caller's own Commit or Rollback.
func (t *sqliteTx) finish(commit func() error) error {
	t.unwatch()
	return t.end(sql.ErrTxDone, commit)
}

// end ends the transaction: it commits with commit, or, when that is nil or
// fails, rolls back. From then on every other call returns why. When another
// call was first, it waits until that one is done and returns its why.
func (t *sqliteTx) end(why error, commit func() error) error {
	t.mu.Lock()
	if ended := t.ended; ended != nil {
		t.mu.Unlock()
		<-t.over
		return ended
	}
	t.ended = why
	t.mu.Unlock()

	clean := false
	defer close(t.over)
	defer func() { t.writer.release(!clean) }()
	for _, r := range t.settle() {
		r.cutShort(why)
	}

	var err error
	if commit != nil {
		if err = commit(); err == nil {
			clean = true
			return nil
		}
	}
	rollbackErr := t.writer.rollback()
	gone := hadNoSQLiteTx(rollbackErr)
	clean = rollbackErr == nil || gone
	switch {
	case err != nil:
		return err
	case gone && t.failure() != nil:
		return nil // the statements after that failure were refused
	case gone:
		return fmt.Errorf("jobs: SQLite had already rolled the transaction back by itself, "+
			"so the statements after that ran, and committed, on their own: %w", rollbackErr)
	}
	return rollbackErr
}

// failure is the error after which the transaction took no more statements, or
// nil.
func (t *sqliteTx) failure() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failed
}

// settle waits for the statements that are running, none of which another can
// follow now that ended is set, and returns the results they left open.
func (t *sqliteTx) settle() []*sqliteRows {
	t.running.Lock()
	defer t.running.Unlock()
	t.mu.Lock()
	defer t.mu.Unlock()
	return slices.Clone(t.rows)
}
