// Package pgxexec adapts pgx to the executor an enqueue runs on, so a job, a
// batch of jobs or a seeded run can join a pgx transaction.
//
//	tx, _ := pool.Begin(ctx)
//	// … the caller's own writes on tx …
//	_, err := flywheel.Insert(ctx, client, args, flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)})
//	// commit or roll back tx: the job goes with it.
//
// Wrapped, a *pgxpool.Pool or *pgx.Conn is also a flywheel.Beginner, so
// InsertMany and SeedRun handed one write each chunk, or a run and its finish
// entry, in a transaction of their own. A wrapped *pgxpool.Pool is also a
// flywheel.ConnPinner, so Migrate can hold its lock on one of the pool's
// connections, and each connection it lends is a flywheel.NotificationWaiter,
// so a Wakeups hub can listen on it (WakeupsOpts.Listen).
package pgxexec

import (
	"context"
	"database/sql"
	"errors"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/mrz1836/go-flywheel/internal/core"
)

// Querier is the method set of pgx.Tx, *pgx.Conn and *pgxpool.Pool that Wrap needs.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Wrap adapts a pgx.Tx, *pgx.Conn or *pgxpool.Pool as an executor for the Exec
// option of an insert, a batch or a seed. A statement run through it joins the
// transaction when q is a pgx.Tx. The dialect is PostgreSQL.
//
// When q is not a pgx.Tx but can begin one — a *pgxpool.Pool or a *pgx.Conn —
// the executor is also a core.Beginner, whose transactions are pgx.Tx values
// wrapped the same way. A pgx.Tx is never one, even though it has a Begin of its
// own (a savepoint): a write handed the caller's transaction must not commit on
// its own. Over a *pgxpool.Pool it is also a core.ConnPinner, whose connections
// wait for notifications (core.NotificationWaiter).
func Wrap(q Querier) core.Executor {
	if _, ok := q.(pgx.Tx); ok {
		return executor{q}
	}
	if pool, ok := q.(*pgxpool.Pool); ok {
		return pgxPool{poolExecutor: poolExecutor{executor: executor{pool}, b: pool}, pool: pool}
	}
	if b, ok := q.(beginner); ok {
		return poolExecutor{executor: executor{q}, b: b}
	}
	return executor{q}
}

// beginner is what *pgxpool.Pool and *pgx.Conn share for opening a transaction.
type beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

type executor struct{ q Querier }

// poolExecutor is the executor over a pool or a connection, which can begin a
// transaction.
type poolExecutor struct {
	executor

	b beginner
}

// Begin implements core.Beginner.
func (p poolExecutor) Begin(ctx context.Context) (core.TxExecutor, error) {
	tx, err := p.b.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return txExecutor{executor: executor{tx}, tx: tx}, nil
}

// pgxPool is the executor over a *pgxpool.Pool: a Beginner that can also lend
// one of its connections.
type pgxPool struct {
	poolExecutor

	pool *pgxpool.Pool
}

// PinConn implements core.ConnPinner.
func (p pgxPool) PinConn(ctx context.Context) (core.PinnedConn, error) {
	c, err := p.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	conn := c.Conn()
	return &pinnedConn{poolExecutor: poolExecutor{executor: executor{conn}, b: conn}, conn: c}, nil
}

// pinnedConn is one connection a pgxPool lent.
type pinnedConn struct {
	poolExecutor

	once sync.Once
	conn *pgxpool.Conn
}

// Close implements core.PinnedConn. It closes the connection, then releases it:
// the pool destroys a closed connection rather than reusing it, and opens a new
// one in its place when it needs one.
func (p *pinnedConn) Close(ctx context.Context) error {
	var err error
	p.once.Do(func() {
		err = p.conn.Conn().Close(ctx)
		p.conn.Release()
	})
	return err
}

// WaitForNotification implements core.NotificationWaiter: it waits for the
// next notification the connection's session receives (LISTEN), or for ctx to
// end. A wait that ends with ctx leaves the connection usable.
func (p *pinnedConn) WaitForNotification(ctx context.Context) (*core.Notification, error) {
	n, err := p.conn.Conn().WaitForNotification(ctx)
	if n == nil {
		return nil, err
	}
	return &core.Notification{PID: n.PID, Channel: n.Channel, Payload: n.Payload}, err
}

// txExecutor is a transaction a poolExecutor began.
type txExecutor struct {
	executor

	tx pgx.Tx
}

// Commit implements core.TxExecutor.
func (t txExecutor) Commit(ctx context.Context) error { return t.tx.Commit(ctx) }

// Rollback implements core.TxExecutor.
func (t txExecutor) Rollback(ctx context.Context) error { return t.tx.Rollback(ctx) }

// Dialect implements core.DialectProvider.
func (executor) Dialect() core.Dialect { return core.DialectPostgres }

// Exec implements core.Executor.
func (e executor) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	tag, err := e.q.Exec(ctx, sql, args...)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Query implements core.Executor.
func (e executor) Query(ctx context.Context, sql string, args ...any) (core.Rows, error) {
	rows, err := e.q.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return rowsAdapter{rows}, nil
}

// QueryRow implements core.Executor.
func (e executor) QueryRow(ctx context.Context, sql string, args ...any) core.Row {
	return rowAdapter{e.q.QueryRow(ctx, sql, args...)}
}

// rowsAdapter gives pgx.Rows, whose Close returns nothing, the core.Rows shape.
type rowsAdapter struct{ pgx.Rows }

// Close releases the rows. It never fails; the error from iterating is Err's.
func (r rowsAdapter) Close() error {
	r.Rows.Close()
	return nil
}

// rowAdapter reports an empty result as sql.ErrNoRows, the one error the
// executor contract names.
type rowAdapter struct{ pgx.Row }

// Scan copies the row into dest.
func (r rowAdapter) Scan(dest ...any) error {
	err := r.Row.Scan(dest...)
	if errors.Is(err, pgx.ErrNoRows) {
		return sql.ErrNoRows
	}
	return err
}
