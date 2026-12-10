package core

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// failGormHolderReads registers a Query callback on db that fails every read of
// the columns readKeyHolders selects: the holder lookup the GORM-based batch path
// runs, and nothing else.
func failGormHolderReads(t *testing.T, db *gorm.DB) {
	t.Helper()
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:fail_holder_read",
		func(tx *gorm.DB) {
			if slices.Contains(tx.Statement.Selects, "unique_active_key") {
				_ = tx.AddError(errors.New("holder read failed"))
			}
		}))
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
