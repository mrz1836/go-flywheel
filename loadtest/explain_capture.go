//go:build loadtest

package loadtest

import (
	"context"
	"database/sql"
	"slices"
	"sync"
	"time"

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

// recordedStatement is one statement a statementLog saw, with its bind values
// and when it was sent.
type recordedStatement struct {
	query string
	args  []any
	at    time.Time
}

// statementRecord is the statements a statementLog and the transactions it
// began have sent, in order.
type statementRecord struct {
	mu         sync.Mutex
	statements []recordedStatement
}

// add records one statement.
func (r *statementRecord) add(query string, args []any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.statements = append(r.statements, recordedStatement{query: query, args: args, at: time.Now()})
}

// all returns every statement recorded, in order.
func (r *statementRecord) all() []recordedStatement {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.statements)
}

// recordingConn records each statement sent through the connection pool or
// transaction it wraps, then passes the call on.
type recordingConn struct {
	gorm.ConnPool

	rec *statementRecord
}

// ExecContext records the statement and runs it.
func (c recordingConn) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	c.rec.add(query, args)
	return c.ConnPool.ExecContext(ctx, query, args...)
}

// QueryContext records the statement and runs it.
func (c recordingConn) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	c.rec.add(query, args)
	return c.ConnPool.QueryContext(ctx, query, args...)
}

// QueryRowContext records the statement and runs it.
func (c recordingConn) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	c.rec.add(query, args)
	return c.ConnPool.QueryRowContext(ctx, query, args...)
}

// statementLog is a GORM connection pool that records every statement sent
// through it, with its bind values, in order, and passes every call on to the
// pool it wraps. A transaction begun on it records into the same log.
//
// Like statementCapture it sits below GORM, so it sees a statement whether GORM
// built it or the runtime wrote it as plain SQL and sent it on the handle's
// pool. A GORM logger sees only the first kind.
type statementLog struct {
	recordingConn
}

// newStatementLog wraps pool in a statementLog with an empty record.
func newStatementLog(pool gorm.ConnPool) *statementLog {
	return &statementLog{recordingConn{ConnPool: pool, rec: &statementRecord{}}}
}

// statements returns every statement recorded, in order.
func (l *statementLog) statements() []recordedStatement { return l.rec.all() }

// BeginTx implements gorm.ConnPoolBeginner: GORM begins its transactions through
// it, and so does the runtime when it opens one through GORM. The transaction
// records into the same log.
func (l *statementLog) BeginTx(ctx context.Context, opts *sql.TxOptions) (gorm.ConnPool, error) {
	var (
		tx  gorm.ConnPool
		err error
	)
	switch b := l.ConnPool.(type) {
	case gorm.TxBeginner:
		tx, err = b.BeginTx(ctx, opts)
	case gorm.ConnPoolBeginner:
		tx, err = b.BeginTx(ctx, opts)
	default:
		return nil, gorm.ErrInvalidTransaction
	}
	if err != nil {
		return nil, err
	}
	return &statementLogTx{recordingConn{ConnPool: tx, rec: l.rec}}, nil
}

// GetDBConn implements gorm.GetDBConnector, for db.DB().
func (l *statementLog) GetDBConn() (*sql.DB, error) {
	switch p := l.ConnPool.(type) {
	case gorm.GetDBConnector:
		return p.GetDBConn()
	case *sql.DB:
		return p, nil
	}
	return nil, gorm.ErrInvalidDB
}

// statementLogTx is a transaction a statementLog began. It is never a beginner,
// so a nested GORM transaction on it is a savepoint, as on a plain *sql.Tx.
type statementLogTx struct {
	recordingConn
}

// Commit implements gorm.TxCommitter.
func (t *statementLogTx) Commit() error {
	c, ok := t.ConnPool.(gorm.TxCommitter)
	if !ok {
		return gorm.ErrInvalidTransaction
	}
	return c.Commit()
}

// Rollback implements gorm.TxCommitter.
func (t *statementLogTx) Rollback() error {
	c, ok := t.ConnPool.(gorm.TxCommitter)
	if !ok {
		return gorm.ErrInvalidTransaction
	}
	return c.Rollback()
}
