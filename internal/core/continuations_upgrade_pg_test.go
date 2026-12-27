//go:build integration

package core

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUpgradeConvertsBarriersPostgres(t *testing.T) {
	t.Parallel()
	t.Run("text ids", func(t *testing.T) {
		t.Parallel()
		upgradeBarriersSuite(t, func(t *testing.T) *testDB {
			t.Helper()
			db := newBarePostgres(t)
			installReleaseByMigrate(t, db, beforeContinuations)
			loadBarrierFixture(t, db)
			return db
		})
	})
	t.Run("uuid ids", func(t *testing.T) {
		t.Parallel()
		upgradeBarriersSuite(t, func(t *testing.T) *testDB {
			t.Helper()
			db := newBarePostgres(t)
			// The first file's tables with uuid ids, job_run_logs as Migrate would add it, and
			// the files up to the last of that release.
			installUUIDHostSchema(t, db)
			recordSchemaVersions(t, db, 1)
			files, err := schemaFiles(DialectPostgres)
			require.NoError(t, err)
			for _, f := range files[1:beforeContinuations] {
				require.NoError(t, inTx(t.Context(), db, func(tx Executor) error { return applySchemaFile(t.Context(), tx, f, false, 0) }))
			}
			loadBarrierFixture(t, db)
			return db
		})
	})
}
