package core

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// Dialect names the SQL dialect an Executor speaks.
type Dialect string

// The dialects the runtime writes SQL for.
const (
	// DialectPostgres is PostgreSQL: $n placeholders and jsonb columns.
	DialectPostgres Dialect = "postgres"
	// DialectSQLite is SQLite 3.35.5 or later: ? placeholders and text JSON.
	DialectSQLite Dialect = "sqlite"
)

// Executor runs the statements an insert needs, on a connection pool or on the
// caller's transaction.
//
// Statements are written with $1, $2, … placeholders; an adapter whose database
// uses another form rewrites them. On SQLite the runtime binds each time as
// text, already formatted, so an adapter passes it on as it is and the stored
// text never depends on its driver. An Executor adapts one database layer (pgx,
// database/sql) and owns no transaction: the caller begins, commits and
// rolls back, and a statement run through it joins whatever transaction the
// adapted value is.
//
// An Executor may also implement DialectProvider. One that does not is
// PostgreSQL.
type Executor interface {
	// Exec runs a statement that returns no rows and reports the rows it affected.
	Exec(ctx context.Context, sql string, args ...any) (rowsAffected int64, err error)
	// Query runs a statement that returns rows. The caller closes the result.
	Query(ctx context.Context, sql string, args ...any) (Rows, error)
	// QueryRow runs a statement expected to return at most one row. An empty
	// result surfaces from Row.Scan as an error that satisfies
	// errors.Is(err, sql.ErrNoRows).
	QueryRow(ctx context.Context, sql string, args ...any) Row
}

// Rows iterates the result of Executor.Query. It is the common shape of pgx.Rows
// and *sql.Rows, except that Close reports an error.
type Rows interface {
	// Next advances to the next row and reports whether there is one.
	Next() bool
	// Scan copies the current row's columns into dest.
	Scan(dest ...any) error
	// Err reports an error met while iterating.
	Err() error
	// Close releases the rows. It is safe to call more than once.
	Close() error
}

// Row is the result of Executor.QueryRow.
type Row interface {
	// Scan copies the row's columns into dest, or returns an error satisfying
	// errors.Is(err, sql.ErrNoRows) when the statement returned no row.
	Scan(dest ...any) error
}

// DialectProvider is the optional Executor capability that names the dialect.
// An Executor without it is treated as PostgreSQL.
type DialectProvider interface {
	// Dialect returns the SQL dialect the executor speaks.
	Dialect() Dialect
}

// Beginner is the optional Executor capability of a connection pool: it opens a
// transaction.
//
// InsertMany and SeedRun use it when they are handed a pool rather than a
// transaction: each chunk of a batch, or a seeded run and its finish entry, is
// written in a transaction of its own and committed before the next one starts.
// An Executor on a transaction must not implement it, so that a write handed the
// caller's transaction can never commit on its own.
//
// On SQLite, Begin must take the write lock as it begins, with BEGIN IMMEDIATE:
// docs/DATABASE.md, "Writers on SQLite", says why. WrapSQL's does, over a *sql.DB,
// and over a *sql.Conn given WithDialect(DialectSQLite). Nothing checks an adapter
// of your own at run time. flywheeltest/executortest does, on a pool that can open
// a second connection.
type Beginner interface {
	// Begin opens a transaction on the pool. With WrapSQL, the end of ctx rolls it
	// back.
	Begin(ctx context.Context) (TxExecutor, error)
}

// TxExecutor is an Executor on a transaction a Beginner opened, with the two
// calls that end it. Its statements run on that transaction until one of them
// is called; after that they fail.
type TxExecutor interface {
	Executor
	// Commit commits the transaction. After an error, call Rollback: an adapter
	// may have left the transaction open.
	Commit(ctx context.Context) error
	// Rollback rolls the transaction back. Calling it after Commit, or a second
	// time, returns an error and changes nothing.
	Rollback(ctx context.Context) error
}

// ConnPinner is the optional Executor capability of a connection pool that can
// lend one of its connections for a caller's sole use.
//
// Migrate uses it on PostgreSQL: it holds the migration's session-level advisory
// lock on the lent connection and runs every statement there, so two processes
// migrating one schema at once run one after the other. WrapSQL over a *sql.DB
// and pgxexec.Wrap over a *pgxpool.Pool implement it. Handed any other executor,
// Migrate runs without the lock: on a transaction, its caller serializes; on an
// adapter of your own, implement ConnPinner to get the lock.
type ConnPinner interface {
	// PinConn takes one connection from the pool. The caller must Close it.
	PinConn(ctx context.Context) (PinnedConn, error)
}

// PinnedConn is one connection a ConnPinner lent. Every statement run through
// it, and every transaction it begins, uses that connection.
//
// Close ends the connection instead of returning it to the pool, so nothing the
// caller left on its session (a lock, a setting, a cached statement plan)
// reaches another caller.
type PinnedConn interface {
	Executor
	Beginner
	// Close ends the connection. Calling it again does nothing.
	Close(ctx context.Context) error
}

// NotificationWaiter is the optional capability of a PinnedConn on PostgreSQL
// that waits for the notifications its session receives (LISTEN). A Wakeups
// hub with WakeupsOpts.Listen needs it on the connection its DB lends.
type NotificationWaiter interface {
	// WaitForNotification blocks until the connection receives a notification,
	// or ctx ends. A connection whose driver cannot wait returns an error that
	// satisfies errors.Is(err, errors.ErrUnsupported).
	WaitForNotification(ctx context.Context) (*Notification, error)
}

// Notification is one PostgreSQL notification a connection received.
type Notification struct {
	// PID is the process id of the server backend that sent it.
	PID uint32
	// Channel is the channel it was sent on.
	Channel string
	// Payload is the text it carries.
	Payload string
}

// dialectOf returns the dialect an executor speaks: its own, else PostgreSQL.
func dialectOf(e Executor) Dialect {
	if p, ok := e.(DialectProvider); ok {
		if d := p.Dialect(); d != "" {
			return d
		}
	}
	return DialectPostgres
}

// SQLConn is what WrapSQL adapts: the method set *sql.DB, *sql.Tx and *sql.Conn
// share.
type SQLConn interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// SQLOption configures WrapSQL.
type SQLOption func(*sqlExecutor)

// WithDialect states the dialect of the wrapped connection. It is needed for a
// *sql.Tx or *sql.Conn on SQLite, and for a SQLite driver WrapSQL does not
// recognize; a *sql.DB on a recognized driver needs no option.
func WithDialect(d Dialect) SQLOption {
	return func(e *sqlExecutor) { e.dialect = d }
}

// DialectOfDB returns the dialect of db's driver: SQLite for a driver whose type
// is named sqlite, PostgreSQL otherwise. Pass it to WithDialect to wrap a *sql.Tx
// opened from db.
func DialectOfDB(db *sql.DB) Dialect {
	if db == nil {
		return DialectPostgres
	}
	return dialectFromDriverName(fmt.Sprintf("%T", db.Driver()))
}

// dialectFromDriverName maps a driver's Go type name onto a dialect.
func dialectFromDriverName(name string) Dialect {
	if strings.Contains(strings.ToLower(name), "sqlite") {
		return DialectSQLite
	}
	return DialectPostgres
}

// WrapSQL adapts a *sql.DB, *sql.Tx or *sql.Conn as an Executor. A statement run
// through it joins the transaction when conn is a *sql.Tx.
//
// A *sql.DB or *sql.Conn — anything that can begin a transaction — is also a
// Beginner, so InsertMany and SeedRun handed one write each chunk, or a run and
// its finish entry, in a transaction of their own. A *sql.Tx is not. Over a
// *sql.DB it is also a ConnPinner, so Migrate can hold its PostgreSQL lock on
// one of the pool's connections. On the pgx driver
// (github.com/jackc/pgx/v5/stdlib), a connection it lends is also a
// NotificationWaiter, so a Wakeups hub can listen on it (WakeupsOpts.Listen).
//
// The dialect is detected once, here, from the driver of a *sql.DB; any other
// conn is PostgreSQL unless WithDialect says otherwise. A transaction a Beginner
// opens keeps the dialect.
//
// # On SQLite
//
// Any driver works, with any DSN: the runtime binds each time as text it formatted
// itself, so a driver's own time format never reaches a table. A *sql.Conn or a
// *sql.Tx needs WithDialect(DialectSQLite): without it, it is taken for PostgreSQL,
// and Begin takes no lock.
//
// Begin over a *sql.DB or a *sql.Conn takes the write lock at once (Beginner), even
// for a transaction that only reads. The end of its context rolls the transaction
// back, and Close on the *sql.Conn waits for the transaction to end. Over any other
// value with a BeginTx, that method begins it, and the DSN needs _txlock=immediate.
//
// The writers of one *sql.DB, and those of one executor over a *sql.Conn, take
// turns in the order they come: a transaction, an Exec, and a Query or QueryRow that
// starts with INSERT, UPDATE, DELETE or REPLACE. Any other read takes none. A write
// fails with "database is locked" when another one's transaction or rows stay open
// for five seconds while it waits, when no connection is free for five seconds, and
// when two writes in a row before it waited for the file, or for a connection, in
// vain. So while a transaction is open, run every statement on it: a write sent on the
// pool, or on the executor over the same *sql.Conn, waits for it.
func WrapSQL(conn SQLConn, opts ...SQLOption) Executor {
	e := &sqlExecutor{conn: conn}
	if db, ok := conn.(*sql.DB); ok {
		e.dialect = DialectOfDB(db)
	}
	for _, opt := range opts {
		opt(e)
	}
	if e.dialect == "" {
		e.dialect = DialectPostgres
	}
	if e.dialect == DialectSQLite {
		switch conn := conn.(type) {
		case *sql.DB:
			return newSQLiteDBPool(e, conn)
		case *sql.Conn:
			return newSQLiteConn(e, conn)
		}
	}
	if b, ok := conn.(sqlBeginner); ok {
		pool := &sqlPool{sqlExecutor: e, beginner: b}
		if db, ok := conn.(*sql.DB); ok {
			return &sqlDBPool{sqlPool: pool, db: db}
		}
		return pool
	}
	return e
}

// sqlBeginner is what a *sql.DB and a *sql.Conn share for opening a transaction.
type sqlBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// sqlExecutor is the database/sql adapter.
type sqlExecutor struct {
	conn    SQLConn
	dialect Dialect
}

// sqlPool is the database/sql adapter over a connection that can begin a
// transaction. Over a *sql.DB or a *sql.Conn on SQLite it is sqlitePool.
type sqlPool struct {
	*sqlExecutor

	beginner sqlBeginner
}

// Begin implements Beginner.
func (p *sqlPool) Begin(ctx context.Context) (TxExecutor, error) {
	tx, err := p.beginner.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &sqlTx{sqlExecutor: &sqlExecutor{conn: tx, dialect: p.dialect}, tx: tx}, nil
}

// sqlDBPool is the database/sql adapter over a *sql.DB on PostgreSQL: a Beginner
// that can also lend one of its connections. On SQLite it is sqliteDBPool.
type sqlDBPool struct {
	*sqlPool

	db *sql.DB
}

// PinConn implements ConnPinner.
func (p *sqlDBPool) PinConn(ctx context.Context) (PinnedConn, error) {
	return pinSQLConn(ctx, p.db, p.dialect)
}

// pinSQLConn takes one connection from db and wraps it in the dialect d.
func pinSQLConn(ctx context.Context, db *sql.DB, d Dialect) (PinnedConn, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &sqlPinnedConn{sqlConnExecutor: WrapSQL(conn, WithDialect(d)).(sqlConnExecutor), conn: conn}, nil
}

// sqlConnExecutor is what WrapSQL returns over a *sql.Conn.
type sqlConnExecutor interface {
	Executor
	DialectProvider
	Beginner
}

// sqlPinnedConn is one connection a *sql.DB lent.
type sqlPinnedConn struct {
	sqlConnExecutor

	conn *sql.Conn
}

// Close implements PinnedConn. Returning driver.ErrBadConn from Raw is
// database/sql's way to close a connection instead of returning it to the
// pool; a connection already closed has nothing left to do.
func (p *sqlPinnedConn) Close(context.Context) error {
	err := p.conn.Raw(func(any) error { return driver.ErrBadConn })
	if err == nil || errors.Is(err, driver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) {
		return nil
	}
	return err
}

// sqlTx is a transaction a sqlPool began.
type sqlTx struct {
	*sqlExecutor

	tx *sql.Tx
}

// Commit implements TxExecutor.
func (t *sqlTx) Commit(context.Context) error { return t.tx.Commit() }

// Rollback implements TxExecutor.
func (t *sqlTx) Rollback(context.Context) error { return t.tx.Rollback() }

// Dialect implements DialectProvider.
func (e *sqlExecutor) Dialect() Dialect { return e.dialect }

// Exec implements Executor.
func (e *sqlExecutor) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	q, err := prepareSQL(ctx, e, e.dialect, query)
	if err != nil {
		return 0, err
	}
	res, err := e.conn.ExecContext(ctx, q, args...)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// Query implements Executor.
func (e *sqlExecutor) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	q, err := prepareSQL(ctx, e, e.dialect, query)
	if err != nil {
		return nil, err
	}
	rows, err := e.conn.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

// QueryRow implements Executor.
func (e *sqlExecutor) QueryRow(ctx context.Context, query string, args ...any) Row {
	q, err := prepareSQL(ctx, e, e.dialect, query)
	if err != nil {
		return errRow{err}
	}
	return e.conn.QueryRowContext(ctx, q, args...)
}

// errRow is a Row that failed before it ran.
type errRow struct{ err error }

// Scan returns the error.
func (r errRow) Scan(...any) error { return r.err }

// sqliteMinVersion is the oldest SQLite the runtime runs on (ErrSQLiteTooOld), as its
// major, minor and patch numbers.
var sqliteMinVersion = [3]int{3, 35, 5} //nolint:gochecknoglobals // a constant, which an array can't be

var sqliteGate struct {
	mu   sync.Mutex
	done bool
	err  error
}

// ErrSQLiteTooOld reports a SQLite library older than 3.35.5. RETURNING came with 3.35.0,
// and until 3.35.5 the DROP COLUMN in a schema file could damage the database file.
var ErrSQLiteTooOld = errors.New("flywheel: SQLite 3.35.5 or later is required (RETURNING and DROP COLUMN)")

// prepareSQL readies a statement for e's dialect: it rebinds the placeholders
// for SQLite, after checking once per process that the library is new enough.
func prepareSQL(ctx context.Context, e *sqlExecutor, d Dialect, query string) (string, error) {
	if d != DialectSQLite {
		return query, nil
	}
	if err := checkSQLiteVersion(ctx, e.conn); err != nil {
		return "", err
	}
	return rebindQuestion(query), nil
}

// checkSQLiteVersion runs select sqlite_version() on conn, once per process, and
// caches a definite answer: the library's version is a property of the linked
// driver, not of a connection. A failed query is not cached.
func checkSQLiteVersion(ctx context.Context, conn SQLConn) error {
	if done, err := sqliteGateResult(); done {
		return err
	}
	// The query runs outside the lock: on a one-connection pool the lock holder
	// would otherwise wait for a connection that another caller holds while it
	// waits for the lock.
	var v string
	if err := conn.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&v); err != nil {
		return fmt.Errorf("jobs: read the SQLite version: %w", err)
	}
	sqliteGate.mu.Lock()
	defer sqliteGate.mu.Unlock()
	if !sqliteGate.done {
		sqliteGate.done = true
		if !sqliteAtLeast(v, sqliteMinVersion) {
			sqliteGate.err = fmt.Errorf("%w (found %s)", ErrSQLiteTooOld, v)
		}
	}
	return sqliteGate.err
}

// sqliteGateResult returns the cached version verdict, and whether there is one.
func sqliteGateResult() (done bool, err error) {
	sqliteGate.mu.Lock()
	defer sqliteGate.mu.Unlock()
	return sqliteGate.done, sqliteGate.err
}

// sqliteAtLeast reports whether version, "major.minor.patch" or "major.minor", is
// least or a later one.
func sqliteAtLeast(version string, least [3]int) bool {
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return false
	}
	var v [3]int
	for i := range min(len(parts), len(v)) {
		n, err := strconv.Atoi(parts[i])
		if err != nil {
			return false
		}
		v[i] = n
	}
	return slices.Compare(v[:], least[:]) >= 0
}

// rebindQuestion rewrites $n placeholders as ?, leaving anything inside a
// single-quoted string literal alone. The statements the runtime writes use each
// placeholder once, in ascending order, so positional ? binds the same values.
func rebindQuestion(query string) string {
	var b strings.Builder
	b.Grow(len(query))
	inString := false
	for i := 0; i < len(query); i++ {
		c := query[i]
		switch {
		case c == '\'':
			inString = !inString
			b.WriteByte(c)
		case c == '$' && !inString && i+1 < len(query) && query[i+1] >= '0' && query[i+1] <= '9':
			j := i + 1
			for j < len(query) && query[j] >= '0' && query[j] <= '9' {
				j++
			}
			b.WriteByte('?')
			i = j - 1
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// isDataException reports whether err carries a PostgreSQL data exception,
// SQLSTATE class 22: a value the server cannot hold in the column's type.
func isDataException(err error) bool {
	var pg interface{ SQLState() string }
	return errors.As(err, &pg) && strings.HasPrefix(pg.SQLState(), "22")
}

// isTxConflict reports whether err is PostgreSQL failing a transaction because of
// another one: a deadlock (SQLSTATE 40P01), or a serialization failure (40001), which
// is how a transaction stricter than READ COMMITTED meets a row changed since its
// snapshot. The transaction has rolled back whole, at the commit too, so running it
// again is safe, and is the way past it. The code is read as isUniqueViolation reads
// it. SQLite raises neither: its writers take turns.
func isTxConflict(err error) bool {
	return isSerializationFailure(err) || isDeadlock(err)
}

// isDeadlock reports whether err is PostgreSQL's 40P01 (isTxConflict).
func isDeadlock(err error) bool { return hasSQLState(err, "40P01") }

// isSerializationFailure reports whether err is PostgreSQL's 40001 (isTxConflict).
func isSerializationFailure(err error) bool { return hasSQLState(err, "40001") }

// hasSQLState reports whether err carries the SQLSTATE state, which it reads through
// the SQLState method pgconn.PgError has, so the runtime does not import the driver
// for it.
func hasSQLState(err error, state string) bool {
	var coded interface{ SQLState() string }
	return errors.As(err, &coded) && coded.SQLState() == state
}

// isUniqueViolation reports whether err carries a unique-constraint violation in
// a driver-neutral way: a PostgreSQL SQLSTATE 23505 through SQLState(), or one of
// SQLite's unique / primary-key constraint codes through Code(). It imports
// neither driver.
func isUniqueViolation(err error) bool {
	if hasSQLState(err, "23505") {
		return true
	}
	var lite interface{ Code() int }
	if errors.As(err, &lite) {
		switch lite.Code() {
		case 1555, 2067: // SQLITE_CONSTRAINT_PRIMARYKEY, SQLITE_CONSTRAINT_UNIQUE
			return true
		}
	}
	return false
}
