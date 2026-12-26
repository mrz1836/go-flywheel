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

// sqliteShortestWait is the least time a write that found the file busy must have
// taken to count as a wait for it. SQLite refuses some statements at once, whatever
// the busy timeout is: a change of the journal mode beside a reader, for one. Such a
// refusal says nothing about the writers behind it.
const sqliteShortestWait = 100 * time.Millisecond

// sqlitePool is the database/sql adapter on SQLite, over a *sql.DB (sqliteDBPool)
// or over one connection of the caller's: a Beginner whose transactions take the
// write lock as they begin (beginSQLiteTx).
//
// A SQLite file has one writer at a time, and a connection that finds it taken
// sleeps and tries again, in no order. So the writers take turns here first, in
// the order they come (sqliteTurn): a transaction, an Exec, and a Query or QueryRow
// that writes (writesOnSQLite). Any other read takes no turn. Over a *sql.DB the
// turn is for fairness and speed alone. What keeps two writers apart, in this
// process or another, is the file's own lock. Over one connection it is also what
// keeps a write out of a transaction another goroutine has open there: SQLite would
// let it join.
//
// Every writer takes the turn before its connection. The other way round, the
// writers waiting on a small pool would hold every connection, and the one
// whose turn it is would find none.
type sqlitePool struct {
	*sqlExecutor

	// db is the pool the writers' connections come from, and conn, when db is nil,
	// the one connection they share.
	db   *sql.DB
	conn *sql.Conn
	turn *sqliteTurn
	// wait is sqliteWriteWait, but in a test.
	wait time.Duration
}

// newSQLiteConn is the pool over the caller's connection, whose statements e runs.
// Its writers take turns of their own: two such pools on one *sql.Conn don't know
// of each other.
func newSQLiteConn(e *sqlExecutor, conn *sql.Conn) *sqlitePool {
	return &sqlitePool{sqlExecutor: e, conn: conn, turn: &sqliteTurn{}, wait: sqliteWriteWait}
}

// sqliteDBPool is sqlitePool over a *sql.DB, which is a ConnPinner too.
type sqliteDBPool struct{ *sqlitePool }

// newSQLiteDBPool is the pool over db, whose statements e runs. Every one over db
// shares the turns (sqliteHandle).
func newSQLiteDBPool(e *sqlExecutor, db *sql.DB) *sqliteDBPool {
	return &sqliteDBPool{&sqlitePool{sqlExecutor: e, db: db, turn: &sqliteHandleOfDB(db).writing, wait: sqliteWriteWait}}
}

// PinConn implements ConnPinner. The writers of a connection it lends take turns
// among themselves, and wait for the pool's at the file's lock.
func (p *sqliteDBPool) PinConn(ctx context.Context) (PinnedConn, error) {
	return pinSQLConn(ctx, p.db, p.dialect)
}

// Begin implements Beginner. The transaction has the turn until it ends.
func (p *sqlitePool) Begin(ctx context.Context) (TxExecutor, error) {
	w, err := p.writer(ctx)
	if err != nil {
		return nil, err
	}
	return beginSQLiteTx(ctx, w)
}

// Exec implements Executor. It has the turn until it returns.
func (p *sqlitePool) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	w, err := p.writer(ctx)
	if err != nil {
		return 0, err
	}
	defer w.release(false)
	if err := w.checkVersion(ctx); err != nil {
		return 0, err
	}
	w.startWait()
	n, err := w.exec(ctx, query, args)
	w.endWait(err)
	return n, err
}

// Query implements Executor. A query that writes has the turn until its rows
// close.
func (p *sqlitePool) Query(ctx context.Context, query string, args ...any) (Rows, error) {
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
func (p *sqlitePool) QueryRow(ctx context.Context, query string, args ...any) Row {
	if !writesOnSQLite(query) {
		return p.sqlExecutor.QueryRow(ctx, query, args...)
	}
	rows, err := p.queryWrite(ctx, query, args)
	return &sqliteRow{rows: rows, err: err}
}

// queryWrite runs a query that writes, on a connection its rows give back with
// the turn when they close.
func (p *sqlitePool) queryWrite(ctx context.Context, query string, args []any) (*sqliteRows, error) {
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
	w.startWait()
	rows, err := w.query(ctx, query, args)
	if err != nil {
		w.endWait(err)
		return nil, err
	}
	handedOver = true
	r := &sqliteRows{ctx: ctx, rows: rows, open: true, writer: w, closed: func(failure error) {
		w.endWait(failure)
		w.release(false)
	}}
	// A driver may leave all of the statement to its first row, which is where it
	// waits for the file, and writes every row it will return.
	if more, err := r.readAhead(); !more || err != nil {
		return r, err
	}
	w.endWait(nil)
	w.turn.open()
	r.watch()
	return r, nil
}

// writer waits for the turn, then for a connection of the pool, and returns
// both. It gives up when ctx ends, with ctx's error, and with a sqliteBusyError
// when either takes too long (sqliteTurn.take, and p.wait for the connection).
func (p *sqlitePool) writer(ctx context.Context) (*sqliteWriter, error) {
	if err := p.turn.take(ctx, p.wait); err != nil {
		return nil, err
	}
	if p.db == nil {
		return &sqliteWriter{on: p.conn, conn: p.conn, turn: p.turn}, nil
	}
	lent := false
	defer func() {
		if !lent {
			p.turn.give()
		}
	}()
	bounded, cancel := context.WithTimeout(ctx, p.wait)
	defer cancel()
	p.turn.startWait()
	conn, err := p.db.Conn(bounded)
	switch {
	case err == nil:
		p.turn.got(sqliteNeedsConn)
	case ctx.Err() != nil:
		return nil, ctx.Err()
	case errors.Is(err, context.DeadlineExceeded):
		err := &sqliteBusyError{waited: p.wait, on: "a free connection of the pool"}
		p.turn.waitedInVain(sqliteNeedsConn, err)
		return nil, err
	default:
		return nil, err
	}
	lent = true
	return &sqliteWriter{on: conn, conn: conn, turn: p.turn, pooled: true}, nil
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

// sqliteWriter is a connection one writer has to itself, with the turn: one the
// pool lent, or the caller's own, which stays open.
type sqliteWriter struct {
	// on is what its statements run on: conn, or hold.
	on   SQLConn
	conn *sql.Conn
	turn *sqliteTurn
	// pooled is set when conn goes back to its pool with the turn.
	pooled bool
	// hold is set during a transaction on the caller's connection (holdConn), and
	// letGo ends the context it was begun on.
	hold  *sql.Tx
	letGo context.CancelFunc
	// lost is set when a driver panicked in a query, which leaves database/sql
	// counting the connection as in use for ever: closing it would never return.
	lost     atomic.Bool
	released sync.Once
	// waiting is when the writer began to wait for the file, or zero.
	waiting time.Time
}

// startWait notes that the writer is about to send a BEGIN or a single statement,
// which waits for the file as long as its connection's busy timeout says.
func (w *sqliteWriter) startWait() {
	w.turn.startWait()
	w.waiting = time.Now()
}

// endWait notes how that ended, for the writers in line (sqliteTurn): the file stayed
// busy, or the writer got it, which any answer of SQLite's but busy and interrupted
// shows. It is called while the writer still has the turn, and does nothing the second
// time.
func (w *sqliteWriter) endWait(err error) {
	if w.waiting.IsZero() {
		return
	}
	waited := time.Since(w.waiting)
	w.waiting = time.Time{}
	switch code := sqliteCode(err); {
	case code == sqliteBusy && waited >= sqliteShortestWait:
		w.turn.waitedInVain(sqliteNeedsFile, &sqliteBusyError{
			waited: waited.Round(time.Millisecond),
			on:     "the file, as the write before it in this process did, and the one before that",
		})
	case err == nil, code != 0 && code != sqliteBusy && code != sqliteInterrupt:
		w.turn.got(sqliteNeedsFile)
	}
}

// holdConn keeps the caller's connection from being closed until the writer is
// released, and has the writer's statements run on what holds it.
//
// The caller may close the connection at any moment. A *sql.Conn waits in Close for
// the *sql.Tx begun on it, and for nothing else. Without one, the connection would
// go back to its pool with the writer's transaction open, and take other callers'
// writes into it. The transaction that comes with the *sql.Tx is begun as the DSN
// says, so it is rolled back at once, for the writer to begin its own in its place.
func (w *sqliteWriter) holdConn(ctx context.Context) error {
	var holding context.Context
	holding, w.letGo = context.WithCancel(context.WithoutCancel(ctx))
	// ctx may end the wait for the lock, which the DSN's _txlock=immediate can make
	// this BEGIN wait for, but not the transaction after it.
	keep := func() bool { return true }
	if survivesCancel(w.conn) {
		keep = context.AfterFunc(ctx, w.letGo)
	}
	hold, err := w.conn.BeginTx(holding, nil)
	kept, ended := keep(), ctx.Err()
	if err != nil {
		if ended != nil && sqliteCode(err) != sqliteBusy {
			return ended
		}
		return err
	}
	w.on, w.hold = hold, hold
	if !kept {
		// ctx ended just as BEGIN succeeded, and database/sql is rolling hold back. If
		// it was first, nothing tells when it is done, so the connection is not kept.
		w.release(errors.Is(hold.Rollback(), sql.ErrTxDone))
		return ended
	}
	if err := w.rollback(); err != nil {
		w.release(true)
		return err
	}
	return nil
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
		defer w.turn.give()
		if w.letGo != nil {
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
		case w.pooled:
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
