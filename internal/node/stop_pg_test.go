//go:build integration

package node

import (
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
)

// TestNodeInterruptsInsideTheDrainTimeoutPostgres runs the suite on PostgreSQL.
func TestNodeInterruptsInsideTheDrainTimeoutPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	interruptInsideSuite(t, db, core.NewPostgresDriver(db))
}

// TestStubbornWorkerIsLeftToItsLeasePostgres runs the suite on PostgreSQL.
func TestStubbornWorkerIsLeftToItsLeasePostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	stubbornWorkerSuite(t, db, core.NewPostgresDriver(db))
}

// TestFailedComponentInterruptsRunnersPostgres runs the suite on PostgreSQL.
func TestFailedComponentInterruptsRunnersPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	failedComponentSuite(t, db, core.NewPostgresDriver(db))
}

// TestInterruptStopsARunningNodePostgres runs the suite on PostgreSQL.
func TestInterruptStopsARunningNodePostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	interruptSuite(t, db, core.NewPostgresDriver(db))
}

// TestAFailedNodeGivesUpItsLeadAtOncePostgres runs the suite on PostgreSQL.
func TestAFailedNodeGivesUpItsLeadAtOncePostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	failedLeaderSuite(t, db, core.NewPostgresDriver(db))
}
