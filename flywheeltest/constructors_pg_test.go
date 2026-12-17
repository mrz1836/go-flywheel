//go:build integration

package flywheeltest_test

import (
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// TestFlywheeltestReturnsTheExecutorPostgres proves NewPostgresIsolatedDB hands
// back what the runtime runs on, as it is: an executor on a pgx pool that
// speaks PostgreSQL, opens transactions, lends a connection, and carries the
// runtime's schema.
func TestFlywheeltestReturnsTheExecutorPostgres(t *testing.T) {
	t.Parallel()
	assertUsableExecutor(t, flywheeltest.NewPostgresIsolatedDB(t), flywheel.DialectPostgres)
}
