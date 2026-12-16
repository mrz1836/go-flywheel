//go:build integration

package pgxexec_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/flywheeltest/executortest"
	"github.com/mrz1836/go-flywheel/pgxexec"
	"github.com/stretchr/testify/require"
)

// TestExecutorConformancePGXPostgres runs the adapter conformance suite over a
// pgxpool on an isolated schema. The pool begins the suite's transactions.
func TestExecutorConformancePGXPostgres(t *testing.T) {
	t.Parallel()
	executortest.Run(t, func(t *testing.T) executortest.DB {
		db := flywheeltest.NewPostgresIsolatedDB(t)
		require.NoError(t, flywheel.InstallIndexes(context.Background(), flywheeltest.ExecutorOf(db)))
		var schema string
		require.NoError(t, db.Raw("SELECT current_schema()").Scan(&schema).Error)
		pool, err := pgxpool.New(context.Background(), flywheeltest.WithSearchPath(flywheeltest.RequirePostgresDSN(t), schema))
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return executortest.DB{
			Dialect: flywheel.DialectPostgres,
			Client:  flywheel.NewClient(flywheeltest.ExecutorOf(db)),
			Pool:    executortest.Handle{Exec: pgxexec.Wrap(pool)},
		}
	})
}
