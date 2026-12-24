//go:build integration

package core

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewRunnerSelectsTheDriverFromTheDialectPostgres proves a RunnerConfig
// without a Driver gets the PostgreSQL one for a PostgreSQL database: it takes a
// Concurrency SQLite would refuse, and runs every job once.
func TestNewRunnerSelectsTheDriverFromTheDialectPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	reg := NewRegistry()
	var calls atomic.Int32
	RegisterFunc(reg, func(context.Context, *Job[funcArgs]) (Result, error) {
		calls.Add(1)
		return Result{}, nil
	})

	const jobs = 20
	for i := range jobs {
		_, err := Insert(ctx, NewClient(db), funcArgs{Name: fmt.Sprint(i)}, InsertOpts{})
		require.NoError(t, err)
	}

	cfg := driverlessConfig(db, reg)
	cfg.Concurrency = 4
	r, err := NewRunner(cfg)
	require.NoError(t, err)
	assert.IsType(t, &postgresDriver{}, r.cfg.Driver)
	runToIdle(t, ctx, r)

	assert.EqualValues(t, jobs, calls.Load())
	var succeeded int
	require.NoError(t, db.QueryRow(ctx,
		`SELECT count(*) FROM jobs WHERE state = $1 AND deleted_at IS NULL`, string(StateSucceeded)).Scan(&succeeded))
	assert.Equal(t, jobs, succeeded)
}

// TestNewRunnerWithoutADriverRefusesATransactionPostgres proves a Runner on a
// transaction is refused by its DB, not by the Driver it would have selected.
func TestNewRunnerWithoutADriverRefusesATransactionPostgres(t *testing.T) {
	t.Parallel()
	_, err := NewRunner(driverlessConfig(beginTx(t, NewPostgresIsolatedDB(t)), NewRegistry()))
	var verr *ValidationError
	require.ErrorAs(t, err, &verr)
	assert.Equal(t, "DB", verr.Field)
}
