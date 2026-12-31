//go:build integration

package core

import (
	"testing"
	"time"
)

func TestInsertStoresTheExpiryPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, storedExpirySuite)
}

// TestUpgradeGivesNoJobAnExpiryPostgres is the upgrade with the live-database options.
func TestUpgradeGivesNoJobAnExpiryPostgres(t *testing.T) {
	t.Parallel()
	expiryUpgradeSuite(t, newBarePostgres(t), MigrateOpts{Concurrently: true, LockTimeout: 5 * time.Second})
}

func TestUpgradeRestoresADroppedKindCatalogPostgres(t *testing.T) {
	t.Parallel()
	droppedCatalogSuite(t, newBarePostgres)
}
