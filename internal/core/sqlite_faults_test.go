package core

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

// sqliteFaults is a SQLite driver for a test that must see which connection a
// statement ran on, or have one fail or panic: it runs each statement on the
// driver the fixtures use, after handing it to the hook. WrapSQL takes it for
// SQLite by its type's name.
type sqliteFaults struct {
	inner driver.Driver
	dsn   string
	// resets makes its connections ones database/sql can reset, and so keeps when
	// the context of a transaction on one ends.
	resets bool

	mu     sync.Mutex
	hook   func(conn int, query string) error
	belied func(query string) error
	opened int
	closed map[int]bool
}

// openFaults opens a pool on dsn through a sqliteFaults, and closes it when the
// test ends.
func openFaults(t testing.TB, dsn string) (*sql.DB, *sqliteFaults) {
	t.Helper()
	probe, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	f := &sqliteFaults{inner: probe.Driver(), dsn: dsn, closed: map[int]bool{}}
	require.NoError(t, probe.Close())
	db := sql.OpenDB(f)
	t.Cleanup(func() { _ = db.Close() })
	return db, f
}

// before installs hook, which sees each statement with its connection's number
// before it runs, and fails it with the error it returns. BEGIN, COMMIT and
// ROLLBACK reach it however they are sent, and so do a query's NEXT and CLOSE.
func (f *sqliteFaults) before(hook func(conn int, query string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hook = hook
}

// belie has each Exec that ran report what lie returns for it.
func (f *sqliteFaults) belie(lie func(query string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.belied = lie
}

// failOn fails every statement whose first word is verb with err.
func (f *sqliteFaults) failOn(verb string, err error) {
	f.before(func(_ int, query string) error {
		if sqlVerb(query) == verb {
			return err
		}
		return nil
	})
}

// panicOn panics in every statement whose first word is verb.
func (f *sqliteFaults) panicOn(verb string) {
	f.before(func(_ int, query string) error {
		if sqlVerb(query) == verb {
			panic("driver: " + verb)
		}
		return nil
	})
}

// isClosed reports whether the connection of that number has been closed.
func (f *sqliteFaults) isClosed(conn int) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed[conn]
}

func (f *sqliteFaults) call(conn int, query string) error {
	f.mu.Lock()
	hook := f.hook
	f.mu.Unlock()
	if hook == nil {
		return nil
	}
	return hook(conn, query)
}

// Driver implements driver.Connector.
func (f *sqliteFaults) Driver() driver.Driver { return f }

// Open implements driver.Driver.
func (f *sqliteFaults) Open(string) (driver.Conn, error) { return f.Connect(context.Background()) }

// Connect implements driver.Connector.
func (f *sqliteFaults) Connect(context.Context) (driver.Conn, error) {
	conn, err := f.inner.Open(f.dsn)
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opened++
	faulty := &faultyConn{Conn: conn, faults: f, id: f.opened}
	if f.resets {
		return &resettableConn{faultyConn: faulty}, nil
	}
	return faulty, nil
}

// resettableConn is a faultyConn database/sql can reset.
type resettableConn struct{ *faultyConn }

func (*resettableConn) ResetSession(context.Context) error { return nil }

func (*resettableConn) IsValid() bool { return true }

type faultyConn struct {
	driver.Conn

	faults *sqliteFaults
	id     int
}

func (c *faultyConn) Close() error {
	c.faults.mu.Lock()
	c.faults.closed[c.id] = true
	c.faults.mu.Unlock()
	return c.Conn.Close()
}

func (c *faultyConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.faults.call(c.id, query); err != nil {
		return nil, err
	}
	res, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	c.faults.mu.Lock()
	lie := c.faults.belied
	c.faults.mu.Unlock()
	if err == nil && lie != nil {
		err = lie(query)
	}
	return res, err
}

func (c *faultyConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if err := c.faults.call(c.id, query); err != nil {
		return nil, err
	}
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
	if err != nil {
		return nil, err
	}
	return &faultyRows{Rows: rows, conn: c}, nil
}

func (c *faultyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.faults.call(c.id, "BEGIN"); err != nil {
		return nil, err
	}
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &faultyTx{Tx: tx, conn: c}, nil
}

type faultyTx struct {
	driver.Tx

	conn *faultyConn
}

func (t *faultyTx) Commit() error {
	if err := t.conn.faults.call(t.conn.id, "COMMIT"); err != nil {
		return err
	}
	return t.Tx.Commit()
}

func (t *faultyTx) Rollback() error {
	if err := t.conn.faults.call(t.conn.id, "ROLLBACK"); err != nil {
		return err
	}
	return t.Tx.Rollback()
}

type faultyRows struct {
	driver.Rows

	conn *faultyConn
}

func (r *faultyRows) Next(dest []driver.Value) error {
	if err := r.conn.faults.call(r.conn.id, "NEXT"); err != nil {
		return err
	}
	return r.Rows.Next(dest)
}

func (r *faultyRows) Close() error {
	if err := r.conn.faults.call(r.conn.id, "CLOSE"); err != nil {
		return err
	}
	return r.Rows.Close()
}

// sqliteErr is a SQLite driver's error: its text, and its result code through
// Code, as the pure-Go drivers report one.
type sqliteErr int

func (e sqliteErr) Error() string { return fmt.Sprintf("sqlite error (%d)", int(e)) }

// Code is the SQLite result code.
func (e sqliteErr) Code() int { return int(e) }
