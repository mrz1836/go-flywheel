//go:build loadtest

package loadtest

import (
	"context"
	"database/sql"

	"gorm.io/gorm"
)

// statementCapture is a GORM connection pool that records the last statement
// sent through it, with its bind values, and passes every call on to the pool
// it wraps.
//
// It sits where a statement leaves for the database, below GORM, so it sees a
// statement whether GORM built it or the runtime wrote it as plain SQL. The
// claim is the second kind: it runs on the connection directly, and GORM's
// logger never sees it.
type statementCapture struct {
	gorm.ConnPool

	query string
	args  []any
}

// ExecContext records the statement and runs it.
func (c *statementCapture) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	c.query, c.args = query, args
	return c.ConnPool.ExecContext(ctx, query, args...)
}

// QueryContext records the statement and runs it.
func (c *statementCapture) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	c.query, c.args = query, args
	return c.ConnPool.QueryContext(ctx, query, args...)
}

// QueryRowContext records the statement and runs it.
func (c *statementCapture) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	c.query, c.args = query, args
	return c.ConnPool.QueryRowContext(ctx, query, args...)
}
