package core

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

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
	// file plays the write lock of the file, when it is not nil.
	file *playedFile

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
	return openFaultsOn(t, dsn, nil)
}

// openFaultsOn is openFaults with the write lock of dsn's file played by file, unless
// that is nil.
func openFaultsOn(t testing.TB, dsn string, file *playedFile) (*sql.DB, *sqliteFaults) {
	t.Helper()
	probe, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	f := &sqliteFaults{inner: probe.Driver(), dsn: dsn, file: file, closed: map[int]bool{}}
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
	// inTx is set while a transaction is open, for playedFile.
	inTx bool
}

func (c *faultyConn) Close() error {
	c.faults.mu.Lock()
	c.faults.closed[c.id] = true
	c.faults.mu.Unlock()
	defer c.faults.file.letGo(c)
	return c.Conn.Close()
}

func (c *faultyConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if err := c.faults.call(c.id, query); err != nil {
		return nil, err
	}
	if err := c.faults.file.before(ctx, c, query); err != nil {
		return nil, err
	}
	res, err := c.Conn.(driver.ExecerContext).ExecContext(ctx, query, args)
	c.faults.file.after(c, query, err)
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
	return &faultyRows{Rows: rows, conn: c, ctx: ctx, query: query}, nil
}

func (c *faultyConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if err := c.faults.call(c.id, "BEGIN"); err != nil {
		return nil, err
	}
	tx, err := c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
	c.faults.file.after(c, "BEGIN", err)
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
	err := t.Tx.Commit()
	t.conn.faults.file.after(t.conn, "COMMIT", err)
	return err
}

func (t *faultyTx) Rollback() error {
	if err := t.conn.faults.call(t.conn.id, "ROLLBACK"); err != nil {
		return err
	}
	err := t.Tx.Rollback()
	t.conn.faults.file.after(t.conn, "ROLLBACK", err)
	return err
}

type faultyRows struct {
	driver.Rows

	conn  *faultyConn
	ctx   context.Context //nolint:containedctx // the driver leaves the statement to its first row
	query string
}

func (r *faultyRows) Next(dest []driver.Value) error {
	if err := r.conn.faults.call(r.conn.id, "NEXT"); err != nil {
		return err
	}
	if err := r.conn.faults.file.before(r.ctx, r.conn, r.query); err != nil {
		return err
	}
	return r.Rows.Next(dest)
}

func (r *faultyRows) Close() error {
	if err := r.conn.faults.call(r.conn.id, "CLOSE"); err != nil {
		return err
	}
	err := r.Rows.Close()
	r.conn.faults.file.after(r.conn, r.query, err)
	return err
}

// playedFile is a SQLite file whose write lock the test driver plays, for every
// handle opened on it. A test that has a writer wait for the file in a synctest bubble
// uses one: SQLite's own wait sleeps in the driver, which is a system call on some
// platforms, so the bubble's clock stands still, and whoever holds the file by that
// clock never lets it go.
//
// It keeps the rules of a file in WAL mode. BEGIN IMMEDIATE takes the lock, and so does
// a write whose connection doesn't have it, and the end of the transaction gives it
// back, or of the statement outside one. One that finds it taken looks again until its
// busy timeout is over, by the bubble's clock, and fails as SQLite does. Reads need no
// lock. SQLite takes its own locks as well, and always finds them free: each of the
// file's writers has this one first.
type playedFile struct {
	dsn  string
	wait time.Duration

	mu     sync.Mutex
	holder *faultyConn
}

// newPlayedFile returns a new file whose writers wait for it for wait. Its DSN has a
// timeout too, which the driver's checks ask for: a wait at SQLite's own lock would
// fail its test after a second, on every platform.
func newPlayedFile(t *testing.T, wait time.Duration) *playedFile {
	t.Helper()
	return &playedFile{
		dsn:  fileDSN(t, "_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=busy_timeout(1000)"),
		wait: wait,
	}
}

// open opens a handle on the file, and closes it when the test ends.
func (f *playedFile) open(t testing.TB) (*sql.DB, *sqliteFaults) {
	t.Helper()
	return openFaultsOn(t, f.dsn, f)
}

// errPlayedFileBusy is SQLite's error for a file that stayed locked.
var errPlayedFileBusy = playedFileBusy{sqliteBusy}

type playedFileBusy struct{ sqliteErr }

func (playedFileBusy) Error() string { return "database is locked (5) (SQLITE_BUSY)" }

// before has query, about to run on c, wait for the file if it needs it.
func (f *playedFile) before(ctx context.Context, c *faultyConn, query string) error {
	if f == nil || !takesTheFile(query) {
		return nil
	}
	const look = 10 * time.Millisecond
	for left := f.wait; !f.tryTake(c); left -= look {
		switch {
		case ctx.Err() != nil:
			return sqliteErr(sqliteInterrupt)
		case left <= 0:
			return errPlayedFileBusy
		}
		time.Sleep(min(look, left))
	}
	return nil
}

func (f *playedFile) tryTake(c *faultyConn) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.holder == nil {
		f.holder = c
	}
	return f.holder == c
}

// after notes that query has run on c, and gives the file back if c needs it no more.
func (f *playedFile) after(c *faultyConn, query string, err error) {
	if f == nil {
		return
	}
	switch sqlVerb(query) {
	case "BEGIN":
		c.inTx = err == nil
	case "COMMIT":
		c.inTx = err != nil
	case "ROLLBACK": // to a savepoint, it ends nothing
		c.inTx = c.inTx && len(strings.Fields(query)) > 1
	}
	if !c.inTx {
		f.letGo(c)
	}
}

func (f *playedFile) letGo(c *faultyConn) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.holder == c {
		f.holder = nil
	}
}

// takesTheFile reports whether query needs the write lock: BEGIN IMMEDIATE, and any
// statement that is not a read or a word about transactions.
func takesTheFile(query string) bool {
	switch verb := sqlVerb(query); verb {
	case "BEGIN":
		return strings.Contains(strings.ToUpper(query), "IMMEDIATE")
	case "WITH":
		return slices.ContainsFunc(strings.Fields(strings.ToUpper(query)), func(word string) bool {
			return word == "INSERT" || word == "UPDATE" || word == "DELETE"
		})
	default:
		return !slices.Contains([]string{"SELECT", "PRAGMA", "EXPLAIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE"}, verb)
	}
}

// sqliteErr is a SQLite driver's error: its text, and its result code through
// Code, as the pure-Go drivers report one.
type sqliteErr int

func (e sqliteErr) Error() string { return fmt.Sprintf("sqlite error (%d)", int(e)) }

// Code is the SQLite result code.
func (e sqliteErr) Code() int { return int(e) }
