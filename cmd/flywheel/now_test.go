package main

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	flywheel "github.com/mrz1836/go-flywheel"
)

// clockExecutor is an executor of a given dialect whose only statement is the
// read of the database's clock, which returns at. It counts the reads.
type clockExecutor struct {
	dialect flywheel.Dialect
	at      time.Time
	reads   int
}

func (e *clockExecutor) Dialect() flywheel.Dialect { return e.dialect }

func (e *clockExecutor) Exec(context.Context, string, ...any) (int64, error) {
	return 0, errors.New("unexpected statement")
}

func (e *clockExecutor) Query(context.Context, string, ...any) (flywheel.Rows, error) {
	return nil, errors.New("unexpected statement")
}

func (e *clockExecutor) QueryRow(_ context.Context, query string, _ ...any) flywheel.Row {
	e.reads++
	return clockRow{at: e.at, ok: query == `SELECT now()`}
}

// clockRow is the row clockExecutor returns.
type clockRow struct {
	at time.Time
	ok bool
}

func (r clockRow) Scan(dest ...any) error {
	if !r.ok || len(dest) != 1 {
		return errors.New("unexpected statement")
	}
	*dest[0].(*time.Time) = r.at
	return nil
}

// TestDatabaseNowReadsTheClockTheRuntimeReads proves the CLI counts its windows
// and cutoffs from the clock the runtime stamps rows with: the database's on
// PostgreSQL, the process's on SQLite, and an attached clock's on both.
func TestDatabaseNowReadsTheClockTheRuntimeReads(t *testing.T) {
	t.Parallel()
	dbAt := time.Date(2031, 3, 4, 5, 6, 7, 0, time.UTC)
	ctx := context.Background()

	pg := &clockExecutor{dialect: flywheel.DialectPostgres, at: dbAt}
	now, err := databaseNow(ctx, pg)
	require.NoError(t, err)
	assert.True(t, dbAt.Equal(now), "PostgreSQL: the database's now, %v", now)
	assert.Equal(t, 1, pg.reads)

	lite := &clockExecutor{dialect: flywheel.DialectSQLite, at: dbAt}
	now, err = databaseNow(ctx, lite)
	require.NoError(t, err)
	assert.WithinDuration(t, time.Now(), now, time.Minute, "SQLite: the process's clock")
	assert.Zero(t, lite.reads)

	fixed := time.Date(2029, 1, 2, 3, 4, 5, 0, time.UTC)
	now, err = databaseNow(clock.WithClock(ctx, clock.NewFixedClock(fixed)), pg)
	require.NoError(t, err)
	assert.True(t, fixed.Equal(now), "an attached clock decides")
	assert.Equal(t, 1, pg.reads, "and reads nothing")
}
