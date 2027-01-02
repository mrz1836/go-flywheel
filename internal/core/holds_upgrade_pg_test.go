//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestMigrateKeepsJobsAndDropsRetiredActiveKeyIndexPostgres is the upgrade with a plain Migrate,
// and with the options for a live database.
func TestMigrateKeepsJobsAndDropsRetiredActiveKeyIndexPostgres(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string]MigrateOpts{
		"plain": {}, "live": {Concurrently: true, LockTimeout: 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			holdsUpgradeSuite(t, newBarePostgres(t), opts)
		})
	}
}

func TestAnOlderReleaseMayMigrateInBetweenPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, olderMigrateSuite)
}

func TestUnusedTablesMayBeThereOrNotPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, unusedTablesSuite)
}

func TestTheOlderLimiterHoldsThroughTheUpgradePostgres(t *testing.T) {
	t.Parallel()
	for name, opts := range map[string]MigrateOpts{
		"plain": {}, "live": {Concurrently: true, LockTimeout: 5 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			olderLimiterSuite(t, newBarePostgres(t), opts)
		})
	}
}

// TestARetiredIndexStaysWhileItsReplacementIsNotReadyPostgres leaves the new index invalid, and
// of another definition. One that is invalid alone is built again (index_rebuild_pg_test.go).
func TestARetiredIndexStaysWhileItsReplacementIsNotReadyPostgres(t *testing.T) {
	t.Parallel()
	retirementWaitsSuite(t, NewPostgresIsolatedDB(t), func(db Executor) {
		mustExec(t, db, `DROP INDEX jobs_active_key`)
		mustExec(t, db, `CREATE UNIQUE INDEX jobs_active_key ON jobs (unique_active_key) WHERE state = 'available'`)
		mustExec(t, db, `UPDATE pg_index SET indisvalid = false WHERE indexrelid = to_regclass('jobs_active_key')`)
	})
}

func TestUpgradeRestoresADroppedSampleTablePostgres(t *testing.T) {
	t.Parallel()
	droppedSamplesSuite(t, newBarePostgres(t))
}

func TestMigrateRebuildsTheLimitTablesAsTheFilesDoPostgres(t *testing.T) {
	t.Parallel()
	rebuiltLimitsSuite(t, NewPostgresIsolatedDB(t))
}

// TestRetiringAnIndexStallsNobodyPostgres retires an index while a transaction that has read
// jobs stays open. The drop has to wait for it, and whoever comes after the drop waits for that:
// with a LockTimeout it gives up, and with Concurrently nobody waits for it.
func TestRetiringAnIndexStallsNobodyPostgres(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T) (*testDB, TxExecutor) {
		t.Helper()
		db := NewPostgresIsolatedDB(t)
		installRetiredIndexes(t, db, "jobs_expiring")
		reader := beginTx(t, db)
		assert.Zero(t, countRows(t, reader, "jobs"))
		return db, reader
	}

	t.Run("LockTimeout", func(t *testing.T) {
		t.Parallel()
		db, reader := setup(t)
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		err := InstallIndexesWithOptions(ctx, db, IndexOpts{LockTimeout: 200 * time.Millisecond})
		require.ErrorContains(t, err, "SQLSTATE 55P03")
		require.NoError(t, reader.Rollback(ctx))
		require.NoError(t, InstallIndexesWithOptions(ctx, db, IndexOpts{LockTimeout: 5 * time.Second}))
		assertNoSchemaOrIndexDrift(t, db)
	})

	t.Run("Concurrently", func(t *testing.T) {
		t.Parallel()
		db, reader := setup(t)
		done := make(chan error, 1)
		go func() { done <- InstallIndexesWithOptions(t.Context(), db, IndexOpts{Concurrently: true}) }()
		require.Eventually(t, func() bool {
			return countRows(t, db, `pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'
				AND query LIKE '%DROP INDEX CONCURRENTLY%' AND query NOT LIKE '%pg_stat_activity%'`) > 0 ||
				!indexNamesOf(t.Context(), t, db)["jobs_expiring"]
		}, 10*time.Second, 10*time.Millisecond, "the drop is under way")
		require.NoError(t, inTx(t.Context(), db, func(tx Executor) error {
			if err := setLocalLockTimeout(t.Context(), tx, time.Second); err != nil {
				return err
			}
			_, err := tx.Exec(t.Context(), `UPDATE jobs SET priority = 1 WHERE id = 'none'`)
			return err
		}), "a writer doesn't wait")
		require.NoError(t, reader.Rollback(t.Context()))
		require.NoError(t, <-done)
		assertNoSchemaOrIndexDrift(t, db)
	})
}
