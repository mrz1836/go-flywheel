package core

import "context"

// betweenStatements runs fn on ex, a SQLite executor, so that a ctx that ends is
// noticed before each of fn's statements and never during one: a statement
// refuses to start on an ended ctx, and one that started runs to its end.
//
// Cancelling a statement in flight can cost the connection: a driver may call an
// interrupted one unusable, and database/sql closes the one a transaction of its
// own (BeginTx) was cancelled on. An in-memory database is gone with its last
// connection. Between two statements fn gives up with ctx's error and its
// transaction is rolled back, on a connection that stays.
//
// Over a *sql.DB, fn runs on one connection of the pool, returned to it after,
// so that only taking the connection waits for the pool, and ctx ends that wait.
// Its transactions wait for the file's lock, not for a turn among the pool's
// writers (sqliteDBPool). Any other executor is used as it is: its wait for a
// connection, if it has one, is part of a statement.
func betweenStatements(ctx context.Context, ex Executor, fn func(Executor) error) error {
	inner := ex
	if pool, ok := ex.(*sqliteDBPool); ok {
		conn, err := pool.db.Conn(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		inner = &sqlPool{sqlExecutor: &sqlExecutor{conn: conn, dialect: pool.dialect}, beginner: conn}
	}
	whole := wholeStatements{ex: inner}
	if b, ok := inner.(Beginner); ok {
		return fn(withSQLiteTimes(&wholeStatementsPool{wholeStatements: whole, beginner: b, handle: ex}))
	}
	return fn(withSQLiteTimes(&whole))
}

// wholeStatements is a SQLite executor that starts no statement once its ctx has
// ended, and lets one it started finish.
type wholeStatements struct {
	ex Executor
}

// Dialect implements DialectProvider.
func (*wholeStatements) Dialect() Dialect { return DialectSQLite }

// Exec implements Executor.
func (w *wholeStatements) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return w.ex.Exec(context.WithoutCancel(ctx), query, args...)
}

// Query implements Executor.
func (w *wholeStatements) Query(ctx context.Context, query string, args ...any) (Rows, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return w.ex.Query(context.WithoutCancel(ctx), query, args...)
}

// QueryRow implements Executor.
func (w *wholeStatements) QueryRow(ctx context.Context, query string, args ...any) Row {
	if err := ctx.Err(); err != nil {
		return errRow{err}
	}
	return w.ex.QueryRow(context.WithoutCancel(ctx), query, args...)
}

// wholeStatementsPool is wholeStatements over a pool or a connection: a
// Beginner, whose transactions outlive their ctx too.
type wholeStatementsPool struct {
	wholeStatements

	beginner Beginner
	// handle is the executor the caller gave, which sqliteHandleKey identifies the
	// database by.
	handle Executor
}

// Begin implements Beginner.
func (p *wholeStatementsPool) Begin(ctx context.Context) (TxExecutor, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	tx, err := p.beginner.Begin(context.WithoutCancel(ctx))
	if err != nil {
		return nil, err
	}
	return &wholeStatementsTx{wholeStatements: wholeStatements{ex: tx}, tx: tx}, nil
}

// wholeStatementsTx is a transaction a wholeStatementsPool began. It is never a
// Beginner.
type wholeStatementsTx struct {
	wholeStatements

	tx TxExecutor
}

// Commit implements TxExecutor. An ended ctx refuses it, as database/sql does
// for a transaction begun on that ctx.
func (t *wholeStatementsTx) Commit(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return t.tx.Commit(context.WithoutCancel(ctx))
}

// Rollback implements TxExecutor.
func (t *wholeStatementsTx) Rollback(ctx context.Context) error {
	return t.tx.Rollback(context.WithoutCancel(ctx))
}
