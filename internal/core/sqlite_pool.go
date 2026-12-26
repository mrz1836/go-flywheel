package core

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// sqliteWriteWait is how long a write on a SQLite pool waits for a transaction
// that stays open to end, and then for a connection. It is long enough for any
// transaction that should be short, and short enough to show a write that waits
// for its own caller's.
const sqliteWriteWait = 5 * time.Second

// sqliteDBPool is the database/sql adapter over a *sql.DB on SQLite: a Beginner
// whose transactions take the write lock as they begin (beginSQLiteTx), and a
// ConnPinner.
//
// A SQLite file has one writer at a time, and a connection that finds it taken
// sleeps and tries again, in no order. So the writers of one *sql.DB take turns
// here first, in the order they come (sqliteTurn): a transaction, an Exec, and a
// Query or QueryRow that writes (writesOnSQLite). Any other read takes no turn. The
// turn is for fairness and speed alone. What keeps two writers apart, in this
// process or another, is the file's own lock.
//
// Every writer takes the turn before its connection. The other way round, the
// writers waiting on a small pool would hold every connection, and the one
// whose turn it is would find none.
type sqliteDBPool struct {
	*sqlExecutor

	db *sql.DB
	// turn is the one every pool on db shares (sqliteHandle).
	turn *sqliteTurn
	// wait is sqliteWriteWait, but in a test.
	wait time.Duration
}

// newSQLiteDBPool is the pool over db, whose statements e runs.
func newSQLiteDBPool(e *sqlExecutor, db *sql.DB) *sqliteDBPool {
	return &sqliteDBPool{sqlExecutor: e, db: db, turn: &sqliteHandleOfDB(db).writing, wait: sqliteWriteWait}
}

// PinConn implements ConnPinner. A connection it lends takes no turn: its
// writes wait for the file's lock.
func (p *sqliteDBPool) PinConn(ctx context.Context) (PinnedConn, error) {
	return pinSQLConn(ctx, p.db, p.dialect)
}

// Begin implements Beginner. The transaction has the turn until it ends.
func (p *sqliteDBPool) Begin(ctx context.Context) (TxExecutor, error) {
	w, err := p.writer(ctx)
	if err != nil {
		return nil, err
	}
	return beginSQLiteTx(ctx, w)
}

// Exec implements Executor. It has the turn until it returns.
func (p *sqliteDBPool) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	w, err := p.writer(ctx)
	if err != nil {
		return 0, err
	}
	defer w.release(false)
	if err := w.checkVersion(ctx); err != nil {
		return 0, err
	}
	return w.exec(ctx, query, args)
}

// Query implements Executor. A query that writes has the turn until its rows
// close.
func (p *sqliteDBPool) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if !writesOnSQLite(query) {
		return p.sqlExecutor.Query(ctx, query, args...)
	}
	rows, err := p.queryWrite(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// QueryRow implements Executor. A query that writes has the turn until its row
// is scanned.
func (p *sqliteDBPool) QueryRow(ctx context.Context, query string, args ...any) Row {
	if !writesOnSQLite(query) {
		return p.sqlExecutor.QueryRow(ctx, query, args...)
	}
	rows, err := p.queryWrite(ctx, query, args)
	return &sqliteRow{rows: rows, err: err}
}

// queryWrite runs a query that writes, on a connection its rows give back with
// the turn when they close.
func (p *sqliteDBPool) queryWrite(ctx context.Context, query string, args []any) (*sqliteRows, error) {
	w, err := p.writer(ctx)
	if err != nil {
		return nil, err
	}
	handedOver := false
	defer func() {
		if !handedOver {
			w.release(false)
		}
	}()
	if err := w.checkVersion(ctx); err != nil {
		return nil, err
	}
	rows, err := w.query(ctx, query, args)
	if err != nil {
		return nil, err
	}
	handedOver = true
	w.turn.open()
	r := &sqliteRows{ctx: ctx, rows: rows, open: true, closed: func(error) { w.release(false) }, writer: w}
	r.watch()
	return r, nil
}

// writer waits for the turn, then for a connection of the pool, and returns
// both. It gives up when ctx ends, with ctx's error, and with a sqliteBusyError
// when either takes too long (sqliteTurn.take, and p.wait for the connection).
func (p *sqliteDBPool) writer(ctx context.Context) (*sqliteWriter, error) {
	if err := p.turn.take(ctx, p.wait); err != nil {
		return nil, err
	}
	lent := false
	defer func() {
		if !lent {
			p.turn.give()
		}
	}()
	bounded, cancel := context.WithTimeout(ctx, p.wait)
	defer cancel()
	conn, err := p.db.Conn(bounded)
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case errors.Is(err, context.DeadlineExceeded):
		return nil, &sqliteBusyError{waited: p.wait, on: "a free connection of the pool"}
	default:
		return nil, err
	}
	lent = true
	return &sqliteWriter{on: conn, conn: conn, turn: p.turn}, nil
}

// writesOnSQLite reports whether a query is one of the statements a pool gives
// a turn: its first word is INSERT, UPDATE, DELETE or REPLACE. A write it does
// not see, one after a WITH for example, waits for the file's lock instead.
func writesOnSQLite(query string) bool {
	verb := strings.TrimLeft(query, " \t\r\n\f")
	if end := strings.IndexFunc(verb, func(r rune) bool { return (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') }); end >= 0 {
		verb = verb[:end]
	}
	for _, write := range [...]string{"INSERT", "UPDATE", "DELETE", "REPLACE"} {
		if strings.EqualFold(verb, write) {
			return true
		}
	}
	return false
}

// sqliteWriter is a connection one writer has to itself: one a pool lent, with
// the turn, or the caller's own, which has no turn and stays open.
type sqliteWriter struct {
	// on is what its statements run on: conn, or hold.
	on   SQLConn
	conn *sql.Conn
	// turn is what release gives back with the pool's connection, or nil for the
	// caller's.
	turn *sqliteTurn
	// hold is set on the caller's connection, which the caller may close at any
	// moment. A *sql.Conn waits in Close for the *sql.Tx begun on it, and for
	// nothing else, so this one is kept for as long as the writer is. Without it
	// the connection would go back to its pool with the transaction open, and take
	// other callers' writes into it.
	hold *sql.Tx
	// letGo ends the context hold was begun on, and inTx, which is set while hold
	// is, lets the next transaction begin on the caller's connection.
	letGo context.CancelFunc
	inTx  *atomic.Bool
	// lost is set when a driver panicked in a query, which leaves database/sql
	// counting the connection as in use for ever: closing it would never return.
	lost     atomic.Bool
	released sync.Once
}

// errSQLiteConnInTx refuses a second transaction on a connection.
var errSQLiteConnInTx = errors.New("jobs: another transaction on this connection is open, or is just beginning or ending: " +
	"a SQLite connection has one transaction at a time")

// holdSQLiteConn returns a writer on the caller's connection, which holds it until
// it is released. The transaction it begins to do so is database/sql's, begun as
// the DSN says, and beginSQLiteTx rolls it back before it begins its own on the
// same *sql.Tx.
//
// So the connection has no transaction for a moment, twice, and SQLite would let
// another one begin there, for this one to end. inTx, which the executor over the
// connection keeps, refuses that one from here until the writer is released. Two
// executors over one *sql.Conn don't know of each other: begin on one of them.
func holdSQLiteConn(ctx context.Context, conn *sql.Conn, inTx *atomic.Bool) (*sqliteWriter, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !inTx.CompareAndSwap(false, true) {
		return nil, errSQLiteConnInTx
	}
	holding, letGo := context.WithCancel(context.WithoutCancel(ctx))
	w := &sqliteWriter{conn: conn, inTx: inTx, letGo: letGo}
	held := false
	defer func() {
		if !held {
			w.release(false)
		}
	}()
	// ctx may end the wait for the lock, which the DSN's _txlock=immediate can make
	// this BEGIN wait for, but not the transaction after it.
	keep := func() bool { return true }
	if survivesCancel(conn) {
		keep = context.AfterFunc(ctx, letGo)
	}
	hold, err := conn.BeginTx(holding, nil)
	kept, ended := keep(), ctx.Err()
	if err != nil {
		if ended != nil {
			return nil, ended
		}
		return nil, err
	}
	held = true
	w.on, w.hold = hold, hold
	if !kept {
		// ctx ended just as BEGIN succeeded, and database/sql is rolling hold back. If
		// it was first, nothing tells when it is done, so the connection is not kept.
		w.release(errors.Is(hold.Rollback(), sql.ErrTxDone))
		return nil, ended
	}
	return w, nil
}

// survivesCancel reports whether database/sql keeps conn open when the context of
// a transaction begun on it ends. It closes the connection of a driver that can't
// reset one.
func survivesCancel(conn *sql.Conn) (survives bool) {
	_ = conn.Raw(func(dc any) error {
		_, resets := dc.(driver.SessionResetter)
		_, validates := dc.(driver.Validator)
		survives = resets && validates
		return nil
	})
	return survives
}

// release gives the turn back, and the connection to its pool, once. A
// connection to discard, one that may still have a transaction open, is closed
// instead, the caller's own included. A lost one is left as it is, and only the
// turn is given back.
func (w *sqliteWriter) release(discard bool) {
	w.released.Do(func() {
		if w.turn != nil {
			defer w.turn.give()
		}
		if w.inTx != nil {
			defer w.inTx.Store(false)
			defer w.letGo()
		}
		if w.lost.Load() {
			return
		}
		if w.hold != nil {
			// Its transaction has ended, so all this does is let go of conn.
			_ = w.hold.Rollback()
		}
		switch {
		case discard:
			_ = w.conn.Raw(func(any) error { return driver.ErrBadConn })
		case w.turn != nil:
			_ = w.conn.Close()
		}
	})
}

// rollbackTries is how often an interrupted ROLLBACK is sent.
const rollbackTries = 3

// rollback sends ROLLBACK, and returns an error when the connection may still
// have a transaction open, or had none (hadNoSQLiteTx).
//
// A driver may interrupt the connection a moment after the cancelled statement
// it was meant for has returned, and hit the ROLLBACK instead, so an interrupted
// one is sent again: an in-memory database would be gone with its connection.
func (w *sqliteWriter) rollback() (err error) {
	for range rollbackTries {
		_, err = w.on.ExecContext(context.Background(), "ROLLBACK")
		if sqliteCode(err) != sqliteInterrupt {
			break
		}
	}
	return err
}

// hadNoSQLiteTx reports whether a ROLLBACK failed because no transaction was open,
// which leaves the connection as clean as one that succeeded.
func hadNoSQLiteTx(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no transaction is active")
}

// exec runs a statement and reports the rows it affected. One whose context
// ended while it ran reports that, even when the driver reports no error: the
// driver may have started nothing (sqliteOutcome).
func (w *sqliteWriter) exec(ctx context.Context, query string, args []any) (int64, error) {
	res, err := w.on.ExecContext(ctx, rebindQuestion(query), args...)
	if err := sqliteOutcome(ctx, err); err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// query runs a query.
func (w *sqliteWriter) query(ctx context.Context, query string, args []any) (rows *sql.Rows, err error) {
	w.guard(func() { rows, err = w.on.QueryContext(ctx, rebindQuestion(query), args...) })
	if err = sqliteOutcome(ctx, err); err != nil && rows != nil {
		_ = rows.Close()
		rows = nil
	}
	return rows, err
}

// checkVersion is checkSQLiteVersion on the writer's connection.
func (w *sqliteWriter) checkVersion(ctx context.Context) (err error) {
	w.guard(func() { err = checkSQLiteVersion(ctx, w.on) })
	return err
}

// guard runs call, which queries the connection, and marks the connection lost
// when call does not return.
func (w *sqliteWriter) guard(call func()) {
	returned := false
	defer func() {
		if !returned {
			w.lost.Store(true)
		}
	}()
	call()
	returned = true
}

// The SQLite result codes after which SQLite may have rolled the transaction
// back by itself.
const (
	sqliteBusy      = 5
	sqliteNoMem     = 7
	sqliteInterrupt = 9
	sqliteIOErr     = 10
	sqliteFull      = 13
)

// sqliteCode returns the primary SQLite result code err carries through Code(),
// as the pure-Go drivers' errors do, or 0 for one that carries none.
func sqliteCode(err error) int {
	var lite interface{ Code() int }
	if errors.As(err, &lite) {
		return lite.Code() & 0xff
	}
	return 0
}

// sqliteOutcome is what a statement that ended with err reports: ctx's error in
// place of an interrupt it caused, and in place of no error, since a driver
// whose statement's context ended before it could start may report success.
func sqliteOutcome(ctx context.Context, err error) error {
	if ended := ctx.Err(); ended != nil && (err == nil || sqliteCode(err) == sqliteInterrupt) {
		return ended
	}
	return err
}
