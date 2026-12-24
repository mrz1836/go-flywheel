//go:build integration

package node

import (
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
)

// TestNodeObserverAppliesToRunnersAndSchedulerPostgres runs the proof on
// PostgreSQL.
func TestNodeObserverAppliesToRunnersAndSchedulerPostgres(t *testing.T) {
	t.Parallel()
	db := ft.NewPostgresIsolatedDB(t)
	nodeObserverSuite(t, db, core.NewPostgresDriver(db))
}
