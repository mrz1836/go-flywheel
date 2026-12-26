package core

import (
	"context"
	"database/sql"
	"errors"
	"sync"
)

// sqliteRows is the result of a query on a sqliteWriter's connection. It closes
// by itself after its last row and when its query's context ends, and tells its
// owner once, when it closes: the pool takes back the connection and the turn, and
// a transaction that is ending no longer waits for it.
//
// The end of the context, or of the transaction, closes it from another
// goroutine while the caller may be reading it, and *sql.Rows allows no such
// thing, so every call holds mu.
type sqliteRows struct {
	// ctx is the context the query ran on.
	ctx    context.Context //nolint:containedctx // the rows end with their query's context, as *sql.Rows do
	writer *sqliteWriter
	// closed tells the owner that the rows have closed, and the error that cut
	// them short, if one did.
	closed func(failure error)

	mu   sync.Mutex
	rows *sql.Rows
	open bool
	// ahead is set while the row the next Next moves to has been read already.
	ahead bool
	// complete is set once every row has been read.
	complete bool
	// stuck is set when a call panicked and left rows locked: closing it would
	// never return.
	stuck bool
	// cut is why someone other than the caller closed the rows.
	cut error
	// unwatch stops the wait for ctx's end.
	unwatch func() bool
}

// watch closes the rows when their context ends.
func (r *sqliteRows) watch() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.unwatch = context.AfterFunc(r.ctx, func() { r.cutShort(r.ctx.Err()) })
}

// cutShort closes the rows for a reason the caller doesn't know of, which Err
// then reports: rows that merely ended would read as complete.
func (r *sqliteRows) cutShort(why error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.open {
		r.cut = why
		_ = r.close()
	}
}

// readAhead moves to the first row before the caller asks for it, and reports
// whether there is one, or the error that came instead.
func (r *sqliteRows) readAhead() (bool, error) {
	if !r.Next() {
		return false, r.Err()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ahead = true
	return true, nil
}

// Next implements Rows.
func (r *sqliteRows) Next() (more bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open {
		return false
	}
	if r.ahead {
		r.ahead = false
		return true
	}
	// After the last row, an error, or a driver's panic, nothing is left to read.
	defer func() {
		if !more {
			_ = r.close()
		}
	}()
	more = r.rows.Next()
	r.complete = !more && r.rows.Err() == nil
	return more
}

// Scan implements Rows.
func (r *sqliteRows) Scan(dest ...any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cut != nil {
		return r.cut
	}
	r.stuck = true
	err := r.rows.Scan(dest...)
	r.stuck = false
	return err
}

// Err implements Rows.
func (r *sqliteRows) Err() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.cut != nil {
		return r.cut
	}
	return r.rows.Err()
}

// Close implements Rows.
func (r *sqliteRows) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.open {
		return nil
	}
	return r.close()
}

// close closes the rows and tells the owner, whatever the driver does. The
// caller holds mu, and has seen the rows open.
func (r *sqliteRows) close() (err error) {
	r.open = false
	if r.unwatch != nil {
		r.unwatch()
	}
	failure := r.ctx.Err()
	defer func() { r.closed(failure) }()
	if r.stuck {
		r.writer.lost.Store(true)
		return nil
	}
	r.writer.guard(func() { err = r.rows.Close() })
	switch {
	case r.complete:
		failure = err
	case failure == nil:
		failure = errors.Join(err, r.rows.Err())
	}
	return err
}

// sqliteRow is the result of a QueryRow on a sqliteWriter's connection: the
// first of its rows, or the error the query failed with.
type sqliteRow struct {
	rows *sqliteRows
	err  error
}

// Scan implements Row, as *sql.Row does.
func (r *sqliteRow) Scan(dest ...any) error {
	if r.err != nil {
		return r.err
	}
	defer func() { _ = r.rows.Close() }()
	for _, d := range dest {
		if _, ok := d.(*sql.RawBytes); ok {
			return errors.New("jobs: a sql.RawBytes can't be scanned from a Row, whose memory is gone when Scan returns")
		}
	}
	if !r.rows.Next() {
		if err := r.rows.Err(); err != nil {
			return err
		}
		return sql.ErrNoRows
	}
	if err := r.rows.Scan(dest...); err != nil {
		return err
	}
	return r.rows.Close()
}
