package core

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"gorm.io/gorm"
)

// Dialect names the SQL dialect an Executor speaks.
type Dialect string

// The dialects the runtime writes SQL for.
const (
	// DialectPostgres is PostgreSQL: $n placeholders and jsonb columns.
	DialectPostgres Dialect = "postgres"
	// DialectSQLite is SQLite 3.35 or later: ? placeholders and text JSON.
	DialectSQLite Dialect = "sqlite"
)

// Executor runs the statements an insert needs, on a connection pool or on the
// caller's transaction.
//
// Statements are written with $1, $2, … placeholders; an adapter whose database
// uses another form rewrites them. On SQLite the runtime binds each time as
// text, already formatted, so an adapter passes it on as it is and the stored
// text never depends on its driver. An Executor adapts one database layer (pgx,
// database/sql, GORM) and owns no transaction: the caller begins, commits and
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
type Beginner interface {
	// Begin opens a transaction on the pool.
	Begin(ctx context.Context) (TxExecutor, error)
}

// TxExecutor is an Executor on a transaction a Beginner opened, with the two
// calls that end it. Its statements run on that transaction until one of them
// is called; after that they fail.
type TxExecutor interface {
	Executor
	// Commit commits the transaction.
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
// one of the pool's connections.
//
// The dialect is detected once, here, from the driver of a *sql.DB; any other
// conn is PostgreSQL unless WithDialect says otherwise. A transaction a Beginner
// opens keeps the dialect.
//
// On SQLite any driver works, with any DSN: the runtime binds each time as text
// it formatted itself, so a driver's own time format never reaches a table.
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
// transaction.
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

// sqlDBPool is the database/sql adapter over a *sql.DB: a Beginner that can
// also lend one of its connections.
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
	pool := &sqlPool{sqlExecutor: &sqlExecutor{conn: conn, dialect: d}, beginner: conn}
	return &sqlPinnedConn{sqlPool: pool, conn: conn}, nil
}

// sqlPinnedConn is one connection a *sql.DB lent.
type sqlPinnedConn struct {
	*sqlPool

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

// bridgeGORM is the internal bridge from a *gorm.DB — a pool or a transaction —
// to an Executor. It runs statements on the handle's connection pool, bypassing
// GORM's callbacks, so they join the handle's transaction exactly as GORM's own
// would. It fails when the handle's pool is not one database/sql can drive.
//
// Over a pool it is a Beginner whose transactions GORM begins, so GORM's own
// bookkeeping for them stays right, and the statements in them still bypass
// it; over a transaction it is not one, so inTx opens a savepoint in it. On
// SQLite it comes wrapped by withSQLiteTimes, as every executor the core
// receives does. It remembers db, which gormHandleOf returns.
func bridgeGORM(db *gorm.DB) (Executor, error) {
	pool, ok := db.Statement.ConnPool.(SQLConn)
	if !ok {
		return nil, fmt.Errorf("jobs: the gorm handle's connection pool (%T) cannot run plain statements", db.Statement.ConnPool)
	}
	d := DialectPostgres
	if db.Name() == "sqlite" {
		d = DialectSQLite
	}
	bridge := gormBridge{sqlExecutor: &sqlExecutor{conn: pool, dialect: d}, db: db}
	if _, inTx := db.Statement.ConnPool.(gorm.TxCommitter); inTx {
		return withSQLiteTimes(&bridge), nil
	}
	return withSQLiteTimes(&gormBridgePool{gormBridge: bridge}), nil
}

// BridgeGORM returns the executor the runtime runs a GORM handle's statements
// on (bridgeGORM): its statements go to db's connection pool, bypassing GORM's
// callbacks, join db's transaction when db is one, and bind times as text on
// SQLite. Over a pool it can begin a transaction, which GORM begins.
//
// It exists for go-flywheel's own packages outside the core, such as the node
// registry, which reach the core only through its exported names. Being under
// internal/, it is out of reach of every other module, and the root package
// does not forward it.
func BridgeGORM(db *gorm.DB) (Executor, error) { return bridgeGORM(db) }

// gormBridge is the executor bridgeGORM returns: the database/sql adapter over
// a GORM handle's connection pool, holding the handle it came from.
type gormBridge struct {
	*sqlExecutor

	db *gorm.DB
}

// gormBridgePool is the bridge over a GORM handle's pool: a Beginner whose
// transactions GORM begins.
type gormBridgePool struct {
	gormBridge
}

// Begin implements Beginner: it begins a transaction through GORM, on the
// handle's own pool, and bridges it.
func (p *gormBridgePool) Begin(ctx context.Context) (TxExecutor, error) {
	tx := p.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return nil, tx.Error
	}
	conn, ok := tx.Statement.ConnPool.(SQLConn)
	if !ok {
		_ = tx.Rollback().Error
		return nil, fmt.Errorf("jobs: the gorm transaction's connection (%T) cannot run plain statements", tx.Statement.ConnPool)
	}
	return &gormBridgeTx{gormBridge: gormBridge{sqlExecutor: &sqlExecutor{conn: conn, dialect: p.dialect}, db: tx}}, nil
}

// PinConn implements ConnPinner: it lends one connection of the handle's
// database/sql pool, as WrapSQL over that pool does.
func (p *gormBridgePool) PinConn(ctx context.Context) (PinnedConn, error) {
	sqlDB, err := p.db.DB()
	if err != nil {
		return nil, err
	}
	return pinSQLConn(ctx, sqlDB, p.dialect)
}

// gormBridgeTx is a transaction a gormBridgePool began, ended through GORM.
type gormBridgeTx struct {
	gormBridge
}

// Commit implements TxExecutor.
func (t *gormBridgeTx) Commit(context.Context) error { return t.db.Commit().Error }

// Rollback implements TxExecutor.
func (t *gormBridgeTx) Rollback(context.Context) error { return t.db.Rollback().Error }

// gormHandleOf returns the GORM handle an executor from bridgeGORM runs on, and
// false for any other executor. It looks through the SQLite time wrappers and
// the executor inTx hands out.
//
// Inside inTx the handle is the transaction's own, so a statement GORM runs on
// it joins the executor's transaction, commits with it and rolls back with it.
// Code that runs plain SQL uses it to call code that still takes a *gorm.DB.
func gormHandleOf(ex Executor) (*gorm.DB, bool) {
	for {
		switch e := ex.(type) {
		case *txScope:
			ex = e.ex
		case *sqliteTimes:
			ex = e.ex
		case *sqliteTimesPool:
			ex = e.ex
		case *sqliteTimesTx:
			ex = e.ex
		case *gormBridge:
			return e.db, true
		case *gormBridgePool:
			return e.db, true
		case *gormBridgeTx:
			return e.db, true
		default:
			return nil, false
		}
	}
}

// gormNow returns the time GORM stamps updated_at with when a column set on a
// model that has the column leaves it out: the NowFunc of the handle ex runs on
// (gormHandleOf), or, for an executor that is not a GORM bridge, the local wall
// clock, which is GORM's own default NowFunc. A statement moved off GORM that
// relied on that stamp writes it explicitly with this value, so the stamp keeps
// its source of time, which is not the context's clock.
func gormNow(ex Executor) time.Time {
	if db, ok := gormHandleOf(ex); ok && db.NowFunc != nil {
		return db.NowFunc()
	}
	return time.Now().Local()
}

// gormTx runs fn in a transaction on db (inTx over its bridge), handing fn an
// executor on that transaction, and commits when fn returns nil or rolls back
// when it returns an error.
//
// On a pool GORM begins the transaction, through the pool's own BeginTx, so a
// SQLite DSN's _txlock=immediate applies as it does to any GORM transaction.
// Inside a caller's transaction it is a SAVEPOINT, so a failing fn rolls back
// only its own statements and leaves the caller's transaction usable. Every
// statement runs on ctx: pass a context without cancellation for work that
// must finish.
func gormTx(ctx context.Context, db *gorm.DB, fn func(Executor) error) error {
	ex, err := bridgeGORM(db)
	if err != nil {
		return err
	}
	return inTx(ctx, ex, fn)
}

// The oldest SQLite with RETURNING.
const sqliteMinMajor, sqliteMinMinor = 3, 35

var sqliteGate struct {
	mu   sync.Mutex
	done bool
	err  error
}

// ErrSQLiteTooOld reports a SQLite library older than 3.35, which has no RETURNING.
var ErrSQLiteTooOld = errors.New("flywheel: SQLite 3.35 or later is required (RETURNING)")

// prepareSQL readies a statement for e's dialect: it rebinds the placeholders
// for SQLite, after checking once per process that the library is new enough.
func prepareSQL(ctx context.Context, e *sqlExecutor, d Dialect, query string) (string, error) {
	if d != DialectSQLite {
		return query, nil
	}
	if err := checkSQLiteVersion(ctx, e); err != nil {
		return "", err
	}
	return rebindQuestion(query), nil
}

// checkSQLiteVersion runs select sqlite_version() once per process and caches a
// definite answer: the library's version is a property of the linked driver, not
// of a connection. A failed query is not cached.
func checkSQLiteVersion(ctx context.Context, e *sqlExecutor) error {
	if done, err := sqliteGateResult(); done {
		return err
	}
	// The query runs outside the lock: on a one-connection pool the lock holder
	// would otherwise wait for a connection that another caller holds while it
	// waits for the lock.
	var v string
	if err := e.conn.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&v); err != nil {
		return fmt.Errorf("jobs: read the SQLite version: %w", err)
	}
	sqliteGate.mu.Lock()
	defer sqliteGate.mu.Unlock()
	if !sqliteGate.done {
		sqliteGate.done = true
		if !sqliteAtLeast(v, sqliteMinMajor, sqliteMinMinor) {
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

// sqliteAtLeast reports whether version "major.minor.patch" is at least
// major.minor.
func sqliteAtLeast(version string, major, minor int) bool {
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return false
	}
	maj, err1 := strconv.Atoi(parts[0])
	mnr, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return false
	}
	return maj > major || (maj == major && mnr >= minor)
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

// isUniqueViolation reports whether err carries a unique-constraint violation in
// a driver-neutral way: a PostgreSQL SQLSTATE 23505 through SQLState(), or one of
// SQLite's unique / primary-key constraint codes through Code(). It imports
// neither driver.
func isUniqueViolation(err error) bool {
	var pg interface{ SQLState() string }
	if errors.As(err, &pg) && pg.SQLState() == "23505" {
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
