//go:build integration

package core

import (
	"testing"
	"time"
)

// TestRollupCountsInterruptedRunsPostgres runs the suite on PostgreSQL.
func TestRollupCountsInterruptedRunsPostgres(t *testing.T) {
	t.Parallel()
	interruptedRunsSuite(t, postgresOpener)
}

// TestUpgradeCountsNoInterruptionsBeforePostgres is the upgrade with the live-database
// options.
func TestUpgradeCountsNoInterruptionsBeforePostgres(t *testing.T) {
	t.Parallel()
	interruptedUpgradeSuite(t, newBarePostgres(t), MigrateOpts{Concurrently: true, LockTimeout: 5 * time.Second})
}
