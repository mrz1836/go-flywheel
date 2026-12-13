package core

import (
	"context"
	"database/sql"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// stmtHook is what a stmtHookPool calls for the statements it sends. Either
// field may be nil.
type stmtHook struct {
	// before sees each statement before it runs, with its context, SQL and bound
	// values. A non-nil error fails the statement instead of running it. BEGIN,
	// COMMIT and ROLLBACK reach it too, as those words with no values, so a
	// test can count a transaction's statements.
	before func(ctx context.Context, query string, args []any) error
	// executed sees each Exec that ran without error, with the rows it affected.
	executed func(ctx context.Context, query string, args []any, rowsAffected int64)
}

// hookStatements routes every statement sent through db's connection pool to
// hook: GORM's, the executor's, and those of every transaction either begins
// from db. It replaces the pool on db itself, so a test body keeps passing the
// same handle, to a Runner or a Driver built before or after the call; it is
// meant to be called while nothing else uses db. A second call on the same
// handle adds its hook after the first.
//
// It sits below both GORM and the executor, so it sees a statement the same way
// whichever of them built it. That is what a test of the runtime's statements
// needs while code moves from one to the other: a GORM callback sees only what
// GORM builds.
func hookStatements(t testing.TB, db *gorm.DB, hook stmtHook) {
	t.Helper()
	if prev, ok := db.Statement.ConnPool.(*stmtHookPool); ok {
		hook = chainStmtHooks(prev.hook, hook)
	}
	sqlDB, err := db.DB()
	require.NoError(t, err)
	db.Statement.ConnPool = &stmtHookPool{db: sqlDB, hook: hook}
}

// chainStmtHooks returns a hook that calls first, then second.
func chainStmtHooks(first, second stmtHook) stmtHook {
	return stmtHook{
		before: func(ctx context.Context, query string, args []any) error {
			if first.before != nil {
				if err := first.before(ctx, query, args); err != nil {
					return err
				}
			}
			if second.before != nil {
				return second.before(ctx, query, args)
			}
			return nil
		},
		executed: func(ctx context.Context, query string, args []any, n int64) {
			if first.executed != nil {
				first.executed(ctx, query, args, n)
			}
			if second.executed != nil {
				second.executed(ctx, query, args, n)
			}
		},
	}
}

// injectedFailureSQL is the statement a hooked QueryRowContext runs in place of
// one its hook fails: a *sql.Row can't be built with an error, so the failure
// comes from a statement that fails on both dialects. Inside a PostgreSQL
// transaction it aborts the transaction, as a failed read there would.
const injectedFailureSQL = "SELECT injected_statement_failure"

// stmtHookPool is a GORM connection pool over a *sql.DB that hands each
// statement to its hook (hookStatements).
type stmtHookPool struct {
	db   *sql.DB
	hook stmtHook
}

// stmtHookTx is a transaction a stmtHookPool began. It is never a beginner, so
// a nested GORM transaction on it is a savepoint, as on a plain *sql.Tx.
type stmtHookTx struct {
	tx   *sql.Tx
	hook stmtHook
}

// hookedConn is what the pool and its transactions share: the four calls a
// GORM connection pool makes.
type hookedConn interface {
	PrepareContext(ctx context.Context, query string) (*sql.Stmt, error)
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func (h stmtHook) check(ctx context.Context, query string, args []any) error {
	if h.before == nil {
		return nil
	}
	return h.before(ctx, query, args)
}

func hookedExec(ctx context.Context, c hookedConn, h stmtHook, query string, args []any) (sql.Result, error) {
	if err := h.check(ctx, query, args); err != nil {
		return nil, err
	}
	res, err := c.ExecContext(ctx, query, args...)
	if err == nil && h.executed != nil {
		if n, nErr := res.RowsAffected(); nErr == nil {
			h.executed(ctx, query, args, n)
		}
	}
	return res, err
}

func hookedQuery(ctx context.Context, c hookedConn, h stmtHook, query string, args []any) (*sql.Rows, error) {
	if err := h.check(ctx, query, args); err != nil {
		return nil, err
	}
	return c.QueryContext(ctx, query, args...)
}

func hookedQueryRow(ctx context.Context, c hookedConn, h stmtHook, query string, args []any) *sql.Row {
	if err := h.check(ctx, query, args); err != nil {
		return c.QueryRowContext(ctx, injectedFailureSQL)
	}
	return c.QueryRowContext(ctx, query, args...)
}

// PrepareContext implements gorm.ConnPool. GORM prepares only with PrepareStmt,
// which no test using the hook sets.
func (p *stmtHookPool) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return p.db.PrepareContext(ctx, query)
}

// ExecContext implements gorm.ConnPool.
func (p *stmtHookPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return hookedExec(ctx, p.db, p.hook, query, args)
}

// QueryContext implements gorm.ConnPool.
func (p *stmtHookPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return hookedQuery(ctx, p.db, p.hook, query, args)
}

// QueryRowContext implements gorm.ConnPool.
func (p *stmtHookPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return hookedQueryRow(ctx, p.db, p.hook, query, args)
}

// BeginTx implements gorm.ConnPoolBeginner: GORM begins its transactions
// through it, and so does the executor's gormTx, which opens them through GORM.
func (p *stmtHookPool) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	if err := p.hook.check(ctx, "BEGIN", nil); err != nil {
		return nil, err
	}
	tx, err := p.db.BeginTx(ctx, opts)
	if err != nil {
		return nil, err
	}
	return &stmtHookTx{tx: tx, hook: p.hook}, nil
}

// GetDBConn implements gorm.GetDBConnector, for db.DB().
func (p *stmtHookPool) GetDBConn() (*sql.DB, error) { return p.db, nil }

// PrepareContext implements gorm.ConnPool.
func (t *stmtHookTx) PrepareContext(ctx context.Context, query string) (*sql.Stmt, error) {
	return t.tx.PrepareContext(ctx, query)
}

// ExecContext implements gorm.ConnPool.
func (t *stmtHookTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return hookedExec(ctx, t.tx, t.hook, query, args)
}

// QueryContext implements gorm.ConnPool.
func (t *stmtHookTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return hookedQuery(ctx, t.tx, t.hook, query, args)
}

// QueryRowContext implements gorm.ConnPool.
func (t *stmtHookTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return hookedQueryRow(ctx, t.tx, t.hook, query, args)
}

// Commit implements gorm.TxCommitter.
func (t *stmtHookTx) Commit() error {
	if err := t.hook.check(context.Background(), "COMMIT", nil); err != nil {
		return err
	}
	return t.tx.Commit()
}

// Rollback implements gorm.TxCommitter.
func (t *stmtHookTx) Rollback() error {
	_ = t.hook.check(context.Background(), "ROLLBACK", nil)
	return t.tx.Rollback()
}

// sqlVerb is a statement's first word in upper case: SELECT, UPDATE, WITH,
// BEGIN and so on.
func sqlVerb(query string) string {
	fields := strings.Fields(query)
	if len(fields) == 0 {
		return ""
	}
	return strings.ToUpper(fields[0])
}

// normalizeSQL collapses a statement's whitespace and drops GORM's identifier
// quotes, so a test can match the text GORM builds and the text the executor
// sends with one pattern.
func normalizeSQL(query string) string {
	return strings.NewReplacer(`"`, "", "`", "").Replace(strings.Join(strings.Fields(query), " "))
}

// pendingCountPrefix is how RunUntilIdle's pending count begins, as
// normalizeSQL renders it.
const pendingCountPrefix = "SELECT count(*) FROM jobs WHERE state IN"

// jobStateReadPrefix is how a read of one job's state by id begins, as
// normalizeSQL renders it: the heartbeat's read after a lost claim, and a
// superseded finalize's read-back.
const jobStateReadPrefix = "SELECT state FROM jobs WHERE id = "

// progressWriteSQL matches the heartbeat's progress write, as normalizeSQL
// renders it.
var progressWriteSQL = regexp.MustCompile(`^UPDATE job_runs SET progress\s*=`)
