//go:build integration

package core

import (
	"context"
	"testing"
	"time"
)

// TestInspectSchemaReportsWhatThePreviousReleaseLacksPostgres mirrors the parity
// check through information_schema's dialect.
func TestInspectSchemaReportsWhatThePreviousReleaseLacksPostgres(t *testing.T) {
	t.Parallel()
	previousReleaseGapSuite(t, newBarePostgres(t))
}

// TestInspectNamesTheIndexAnOlderReleaseLacksPostgres runs the check on PostgreSQL.
func TestInspectNamesTheIndexAnOlderReleaseLacksPostgres(t *testing.T) {
	t.Parallel()
	olderReleaseGapSuite(t, newBarePostgres(t))
}

// TestSchedulerRefusesToStartWithoutThePausedAtColumnPostgres is the
// deploy-order guard on PostgreSQL.
func TestSchedulerRefusesToStartWithoutThePausedAtColumnPostgres(t *testing.T) {
	t.Parallel()
	schedulerRefusesWithoutPausedAtSuite(t, NewPostgresIsolatedDB(t))
}

// TestSchedulerRefusesToStartWithoutThePeriodicColumnsPostgres is the schedule
// columns' deploy-order guard on PostgreSQL.
func TestSchedulerRefusesToStartWithoutThePeriodicColumnsPostgres(t *testing.T) {
	t.Parallel()
	schedulerRefusesWithoutPeriodicColumnsSuite(t, NewPostgresIsolatedDB(t))
}

// TestMigrateUpgradesThePreviousReleaseSchemaPostgres is the library-owned
// upgrade from the previous release, run with the live-database options.
func TestMigrateUpgradesThePreviousReleaseSchemaPostgres(t *testing.T) {
	t.Parallel()
	previousReleaseUpgradeSuite(t, newBarePostgres(t), func(db Executor) error {
		return migrateFromFirstFile(t, db, MigrateOpts{Concurrently: true, LockTimeout: 5 * time.Second})
	})
}

// TestHostOwnedUpgradeFromThePreviousReleasePostgres is the host-owned upgrade
// from the previous release: SchemaDiff's statements add what it lacks up to
// the first schema file, the host's tool applies the later files, then the
// deploy step installs the indexes as it always does.
func TestHostOwnedUpgradeFromThePreviousReleasePostgres(t *testing.T) {
	t.Parallel()
	previousReleaseUpgradeSuite(t, newBarePostgres(t), func(db Executor) error {
		if err := applySchemaDiff(context.Background(), db); err != nil {
			return err
		}
		return InstallIndexesWithOptions(context.Background(), db, IndexOpts{Concurrently: true, LockTimeout: 5 * time.Second})
	})
}

// TestMigrateUpgradesThePolicyColumnsPostgres is the library-owned upgrade from
// the schema version before the policies, run with the live-database options.
func TestMigrateUpgradesThePolicyColumnsPostgres(t *testing.T) {
	t.Parallel()
	policyUpgradeSuite(t, newBarePostgres(t), func(db Executor) error {
		return MigrateWithOptions(t.Context(), db, MigrateOpts{Concurrently: true, LockTimeout: 5 * time.Second})
	})
}
