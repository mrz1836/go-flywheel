// Package stmthook lets a test see, and fail, every statement the runtime
// sends through a GORM handle's connection pool.
//
// [Install] replaces the handle's pool with one that hands each statement to a
// [Hook] before it runs: GORM's own statements, the runtime's plain SQL on the
// pool, and those of every transaction either begins from the handle. It sits
// below both GORM and the runtime's executor, so it sees a statement the same
// way whichever of them built it. That is what a test of the runtime's
// statements needs while code moves from one to the other: a GORM callback sees
// only what GORM builds.
//
// The package is test support. It imports testing, and only go-flywheel's own
// tests use it.
package stmthook

import (
	"context"
	"database/sql"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// Hook is what an installed pool calls for the statements it sends. Either
// field may be nil.
type Hook struct {
	// Before sees each statement before it runs, with its context, SQL and
	// bound values. A non-nil error fails the statement instead of running it.
	// BEGIN, COMMIT and ROLLBACK reach it too, as those words with no values,
	// so a test can count a transaction's statements.
	Before func(ctx context.Context, query string, args []any) error
	// Executed sees each Exec that ran without error, with the rows it
	// affected.
	Executed func(ctx context.Context, query string, args []any, rowsAffected int64)
}

// Querier is what a *sql.DB and a *sql.Tx share for running a statement:
// what Conn returns.
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// connKey is the context key Conn reads.
type connKey struct{}

// Conn returns the connection a hooked statement runs on, without the hook: the
// *sql.DB of a statement sent on the pool, or the *sql.Tx of one sent in a
// transaction the pool began. The pool puts it on the context Before and
// Executed receive, so a hook can run a statement of its own in the hooked
// statement's transaction. That is the only way to change a row the
// transaction holds: on SQLite's in-memory shared cache another connection
// waits on the transaction's write lock, and on PostgreSQL on its row locks. A
// statement run on it reaches no hook. Conn returns nil for any other context.
func Conn(ctx context.Context) Querier {
	q, _ := ctx.Value(connKey{}).(Querier)
	return q
}

// InjectedFailureSQL is the statement a hooked QueryRowContext runs in place of
// one its hook fails: a *sql.Row can't be built with an error, so the failure
// comes from a statement that fails on both dialects. Inside a PostgreSQL
// transaction it aborts the transaction, as a failed read there would.
const InjectedFailureSQL = "SELECT injected_statement_failure"

// Install routes every statement sent through db's connection pool to h. It
// replaces the pool on db itself, so a test keeps passing the same handle, to
// whatever it built before or after the call; it is meant to be called while
// nothing else uses db. A second call on the same handle adds its hook after
// the first.
func Install(tb testing.TB, db *gorm.DB, h Hook) {
	tb.Helper()
	if prev, ok := db.Statement.ConnPool.(*pool); ok {
		h = chain(prev.hook, h)
	}
	sqlDB, err := db.DB()
	require.NoError(tb, err)
	db.Statement.ConnPool = &pool{db: sqlDB, hook: h}
}

// Normalize collapses a statement's whitespace and drops GORM's identifier
// quotes, so a test can match the text GORM builds and the text the executor
// sends with one pattern.
func Normalize(query string) string {
	return strings.NewReplacer(`"`, "", "`", "").Replace(strings.Join(strings.Fields(query), " "))
}

// Verb is a statement's first word in upper case: SELECT, UPDATE, WITH, BEGIN
// and so on.
func Verb(query string) string {
	fields := strings.Fields(query)
	if len(fields) == 0 {
		return ""
	}
	return strings.ToUpper(fields[0])
}

// chain returns a hook that calls first, then second.
func chain(first, second Hook) Hook {
	return Hook{
		Before: func(ctx context.Context, query string, args []any) error {
			if first.Before != nil {
				if err := first.Before(ctx, query, args); err != nil {
					return err
				}
			}
			if second.Before != nil {
				return second.Before(ctx, query, args)
			}
			return nil
		},
		Executed: func(ctx context.Context, query string, args []any, n int64) {
			if first.Executed != nil {
				first.Executed(ctx, query, args, n)
			}
			if second.Executed != nil {
				second.Executed(ctx, query, args, n)
			}
		},
	}
}

// pool is a GORM connection pool over a *sql.DB that hands each statement to
// its hook.
type pool struct {
	db   *sql.DB
	hook Hook
}

// tx is a transaction a pool began. It is never a beginner, so a nested GORM
// transaction on it is a savepoint, as on a plain *sql.Tx.
type tx struct {
	tx   *sql.Tx
	hook Hook
}

// conn is what the pool and its transactions share: the four calls a GORM
// connection pool makes.
type conn interface {
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// check runs h.Before on a statement about to run on c, with c on its context
// (Conn).
func (h Hook) check(ctx context.Context, c Querier, query string, args []any) error {
	if h.Before == nil {
		return nil
	}
	return h.Before(context.WithValue(ctx, connKey{}, c), query, args)
}

func hookedExec(ctx context.Context, c conn, h Hook, query string, args []any) (sql.Result, error) {
	if err := h.check(ctx, c, query, args); err != nil {
		return nil, err
	}
	res, err := c.ExecContext(ctx, query, args...)
	if err == nil && h.Executed != nil {
		if n, nErr := res.RowsAffected(); nErr == nil {
			h.Executed(context.WithValue(ctx, connKey{}, Querier(c)), query, args, n)
		}
	}
	return res, err
}

func hookedQuery(ctx context.Context, c conn, h Hook, query string, args []any) (*sql.Rows, error) {
	if err := h.check(ctx, c, query, args); err != nil {
		return nil, err
	}
	return c.QueryContext(ctx, query, args...)
}

func hookedQueryRow(ctx context.Context, c conn, h Hook, query string, args []any) *sql.Row {
	if err := h.check(ctx, c, query, args); err != nil {
		return c.QueryRowContext(ctx, InjectedFailureSQL)
	}
	return c.QueryRowContext(ctx, query, args...)
}

// PrepareContext implements gorm.ConnPool. GORM prepares only with PrepareStmt,
// which no test using the hook sets.
func (p *pool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return p.db.PrepareContext(ctx, query)
}

// ExecContext implements gorm.ConnPool.
func (p *pool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return hookedExec(ctx, p.db, p.hook, query, args)
}

// QueryContext implements gorm.ConnPool.
func (p *pool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return hookedQuery(ctx, p.db, p.hook, query, args)
}

// QueryRowContext implements gorm.ConnPool.
func (p *pool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return hookedQueryRow(ctx, p.db, p.hook, query, args)
}

// BeginTx implements gorm.ConnPoolBeginner: GORM begins its transactions
// through it, and so does the runtime when it opens one through GORM.
func (p *pool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	if err := p.hook.check(ctx, p.db, "BEGIN", nil); err != nil {
		return nil, err
	}
	t, err := p.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &tx{tx: t, hook: p.hook}, nil
}

// GetDBConn implements gorm.GetDBConnector, for db.DB().
func (p *pool) GetDBConn() (*sql.DB, error) { return p.db, nil }

// PrepareContext implements gorm.ConnPool.
func (t *tx) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return t.tx.PrepareContext(ctx, query)
}

// ExecContext implements gorm.ConnPool.
func (t *tx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return hookedExec(ctx, t.tx, t.hook, query, args)
}

// QueryContext implements gorm.ConnPool.
func (t *tx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return hookedQuery(ctx, t.tx, t.hook, query, args)
}

// QueryRowContext implements gorm.ConnPool.
func (t *tx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return hookedQueryRow(ctx, t.tx, t.hook, query, args)
}

// Commit implements gorm.TxCommitter.
func (t *tx) Commit() error {
	if err := t.hook.check(context.Background(), t.tx, "COMMIT", nil); err != nil {
		return err
	}
	return t.tx.Commit()
}

// Rollback implements gorm.TxCommitter.
func (t *tx) Rollback() error {
	_ = t.hook.check(context.Background(), t.tx, "ROLLBACK", nil)
	return t.tx.Rollback()
}
