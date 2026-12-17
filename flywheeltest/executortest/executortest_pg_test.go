//go:build integration

package executortest_test

import (
	"database/sql"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver the SQL factory opens, registered as "pgx"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/flywheeltest/executortest"
	"github.com/stretchr/testify/require"
)

// postgresSQL opens the database/sql adapter on an isolated, migrated
// PostgreSQL schema: WrapSQL over a pgx database/sql pool, which begins its own
// transactions.
func postgresSQL(t *testing.T) flywheel.Executor {
	t.Helper()
	db, err := sql.Open("pgx", flywheeltest.NewPostgresIsolatedDSN(t))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return flywheel.WrapSQL(db)
}

// postgresExecutor opens the executor flywheeltest.NewPostgresIsolatedDB
// returns.
func postgresExecutor(t *testing.T) flywheel.Executor { return flywheeltest.NewPostgresIsolatedDB(t) }

func TestExecutorConformanceSQLPostgres(t *testing.T) {
	t.Parallel()
	executortest.Run(t, executorFactory(postgresSQL))
}

func TestExecutorConformanceFlywheeltestPostgres(t *testing.T) {
	t.Parallel()
	executortest.Run(t, executorFactory(postgresExecutor))
}
