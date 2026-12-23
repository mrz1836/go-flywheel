//go:build integration

package opsapi

import (
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// newPostgresWorld is a world on a PostgreSQL schema of its own.
func newPostgresWorld(t *testing.T) *world {
	t.Helper()
	return newWorld(t, flywheeltest.NewPostgresIsolatedDB(t), func(_ testing.TB, db flywheel.Executor) flywheel.Driver {
		return flywheel.NewPostgresDriver(db)
	})
}

// TestEveryWriteRouteCallsItsControlPostgres is runWriteRoutes on PostgreSQL,
// where each control locks its rows FOR UPDATE. The cases run one after
// another, each on a schema of its own, to keep the connections the suite
// holds at once low.
func TestEveryWriteRouteCallsItsControlPostgres(t *testing.T) {
	t.Parallel()
	flywheeltest.RequirePostgresDSN(t) // skips here, not case by case, without PostgreSQL
	runWriteRoutes(t, newPostgresWorld, false, nil)
}

// TestAuditHookRunsInTheControlsTransactionPostgres is runAuditHook on
// PostgreSQL, where a failing hook aborts the control's transaction.
func TestAuditHookRunsInTheControlsTransactionPostgres(t *testing.T) {
	t.Parallel()
	runAuditHook(t, newPostgresWorld(t))
}
