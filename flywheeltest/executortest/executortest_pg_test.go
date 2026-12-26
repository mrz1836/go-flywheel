//go:build integration

package executortest_test

import (
	"database/sql"
	"strings"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib" // the database/sql driver the SQL factory opens, registered as "pgx"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/flywheeltest/executortest"
	"github.com/stretchr/testify/assert"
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

// TestExecutorConformanceSQLPostgres also proves the suite opens one database a case,
// and has no case for a behavior that only SQLite has.
func TestExecutorConformanceSQLPostgres(t *testing.T) {
	t.Parallel()
	flywheeltest.RequirePostgresDSN(t) // skips here, not case by case, without PostgreSQL
	open := executorFactory(postgresSQL)
	opened := map[string]int{}
	executortest.Run(t, func(t *testing.T) executortest.DB {
		opened[strings.TrimPrefix(t.Name(), "TestExecutorConformanceSQLPostgres/")]++
		return open(t)
	})
	assert.NotContains(t, opened, "begin_takes_the_write_lock")
	for name, times := range opened {
		assert.Equal(t, 1, times, name)
	}
}

func TestExecutorConformanceFlywheeltestPostgres(t *testing.T) {
	t.Parallel()
	executortest.Run(t, executorFactory(postgresExecutor))
}
