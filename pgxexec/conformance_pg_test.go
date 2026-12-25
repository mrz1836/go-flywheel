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
		pool, err := pgxpool.New(context.Background(), flywheeltest.NewPostgresIsolatedDSN(t))
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		db := pgxexec.Wrap(pool)
		return executortest.DB{
			Dialect: flywheel.DialectPostgres,
			Client:  flywheel.NewClient(db),
			Pool:    executortest.Handle{Exec: db},
		}
	})
}
