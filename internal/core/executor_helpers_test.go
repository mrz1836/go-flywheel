package core

import (
	"context"
	"database/sql"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// hookPool is a GORM connection pool over a *sql.DB that records the plain
// statements the runtime sends through it, and can fail its queries. A
// transaction it begins is the *sql.DB's own, so statements inside one pass it
// by: on InsertMany's default path it sees the holder reads, which run after each
// chunk commits, and not the chunks.
type hookPool struct {
	*sql.DB

	onQuery func(query string) error

	mu         sync.Mutex
	statements []string
}

func (p *hookPool) record(query string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.statements = append(p.statements, query)
}

// recorded returns the statements sent through the pool so far.
func (p *hookPool) recorded() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.Clone(p.statements)
}

func (p *hookPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	p.record(query)
	return p.DB.ExecContext(ctx, query, args...)
}

func (p *hookPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	p.record(query)
	if p.onQuery != nil {
		if err := p.onQuery(query); err != nil {
			return nil, err
		}
	}
	return p.DB.QueryContext(ctx, query, args...)
}

func (p *hookPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	p.record(query)
	return p.DB.QueryRowContext(ctx, query, args...)
}

// withHookPool returns a handle on db whose connection pool is a hookPool over
// db's own *sql.DB, failing queries with onQuery when it is set.
func withHookPool(t *testing.T, db *gorm.DB, onQuery func(query string) error) (*gorm.DB, *hookPool) {
	t.Helper()
	sqlDB, err := db.DB()
	require.NoError(t, err)
	pool := &hookPool{DB: sqlDB, onQuery: onQuery}
	hooked := db.WithContext(context.Background())
	hooked.Statement.ConnPool = pool
	return hooked, pool
}

// hookExecutor decorates an Executor so a test can fail or observe the statements
// an insert sends. A hook returning an error fails that call with it.
type hookExecutor struct {
	Executor
	onQuery    func(sql string) error
	onQueryRow func(sql string) error
}

// Dialect forwards the wrapped executor's dialect.
func (h *hookExecutor) Dialect() Dialect { return dialectOf(h.Executor) }

// Query runs onQuery, then the wrapped Query.
func (h *hookExecutor) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	if h.onQuery != nil {
		if err := h.onQuery(sql); err != nil {
			return nil, err
		}
	}
	return h.Executor.Query(ctx, sql, args...)
}

// QueryRow runs onQueryRow, then the wrapped QueryRow.
func (h *hookExecutor) QueryRow(ctx context.Context, sql string, args ...any) Row {
	if h.onQueryRow != nil {
		if err := h.onQueryRow(sql); err != nil {
			return errRow{err}
		}
	}
	return h.Executor.QueryRow(ctx, sql, args...)
}

// recordingExecutor records every statement sent through the wrapped Executor.
type recordingExecutor struct {
	Executor
	statements []string
}

// Dialect forwards the wrapped executor's dialect.
func (r *recordingExecutor) Dialect() Dialect { return dialectOf(r.Executor) }

// Exec records, then runs.
func (r *recordingExecutor) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	r.statements = append(r.statements, sql)
	return r.Executor.Exec(ctx, sql, args...)
}

// Query records, then runs.
func (r *recordingExecutor) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	r.statements = append(r.statements, sql)
	return r.Executor.Query(ctx, sql, args...)
}

// QueryRow records, then runs.
func (r *recordingExecutor) QueryRow(ctx context.Context, sql string, args ...any) Row {
	r.statements = append(r.statements, sql)
	return r.Executor.QueryRow(ctx, sql, args...)
}
