// Package pgxexec adapts pgx to the executor an enqueue runs on, so a job can
// join a pgx transaction.
//
//	tx, _ := pool.Begin(ctx)
//	// … the caller's own writes on tx …
//	_, err := flywheel.Insert(ctx, client, args, flywheel.InsertOpts{Exec: pgxexec.Wrap(tx)})
//	// commit or roll back tx: the job goes with it.
package pgxexec

import (
	"context"
	"database/sql"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/mrz1836/go-flywheel/internal/core"
)

// Querier is the method set of pgx.Tx, *pgx.Conn and *pgxpool.Pool that Wrap needs.
type Querier interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Wrap adapts a pgx.Tx, *pgx.Conn or *pgxpool.Pool as an executor for
// InsertOpts.Exec. A statement run through it joins the transaction when q is a
// pgx.Tx. The dialect is PostgreSQL.
func Wrap(q Querier) core.Executor { return executor{q} }

type executor struct{ q Querier }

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
