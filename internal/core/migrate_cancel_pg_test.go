//go:build integration

package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// requireMigratesClean migrates db and requires the whole schema and every index
// valid after it.
func requireMigratesClean(t *testing.T, db Executor, opts MigrateOpts) {
	t.Helper()
	require.NoError(t, MigrateWithOptions(t.Context(), db, opts))
	gaps, err := InspectSchema(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, gaps)
	drift, err := InspectIndexes(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, drift)
}

// TestMigrateCancelledWaitingForTheLockPostgres cancels a Migrate that waits
// while another session holds the schema's migration lock: it returns at once,
// with nothing created, and holds nothing the next one would wait for.
func TestMigrateCancelledWaitingForTheLockPostgres(t *testing.T) {
	t.Parallel()
	db := newBarePostgres(t)
	holder, err := db.sql.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = holder.Close() })
	_, err = holder.ExecContext(t.Context(), `SELECT pg_advisory_lock($1, hashtext(current_schema()))`, migrationLockClass)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := db.session()
	attempts := 0
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		// The second attempt proves the first found the lock taken.
		if strings.Contains(query, "pg_try_advisory_lock") {
			if attempts++; attempts == 2 {
				cancel()
			}
		}
		return nil
	}})
	done := make(chan error, 1)
	go func() { done <- Migrate(ctx, session) }()
	require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)
	assert.False(t, catalogHasTable(t, db, "jobs"), "nothing was created")

	_, err = holder.ExecContext(t.Context(), `SELECT pg_advisory_unlock($1, hashtext(current_schema()))`, migrationLockClass)
	require.NoError(t, err)
	requireMigratesClean(t, db, MigrateOpts{})
}

// TestMigrateCancelledWaitingForATablePostgres cancels a Migrate whose statement
// waits in the server for a table another transaction holds: the statement is
// cancelled, the migration lock released, and the next Migrate completes what
// was left.
func TestMigrateCancelledWaitingForATablePostgres(t *testing.T) {
	t.Parallel()
	db := newBarePostgres(t)
	installLegacySchema(t, db)
	recordSchemaVersions(t, db, 1)
	holder := beginTx(t, db)
	_, err := holder.Exec(t.Context(), `LOCK TABLE jobs IN SHARE UPDATE EXCLUSIVE MODE`)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- Migrate(ctx, db) }()
	require.Eventually(t, func() bool {
		return countRows(t, db, "pg_locks WHERE relation = to_regclass('jobs') AND NOT granted") > 0
	}, 10*time.Second, 10*time.Millisecond, "the migrate queues behind the holder")
	cancel()
	require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)

	require.NoError(t, holder.Rollback(t.Context()))
	requireMigratesClean(t, db, MigrateOpts{})
}

// TestMigrateCancelledInAConcurrentBuildPostgres cancels a Migrate as it starts
// the concurrent build of each index in turn. A build cancelled part-way leaves
// an invalid index, and Migrate replaces only a performance one, so a correctness
// index's build runs to its end: the next Migrate always completes.
func TestMigrateCancelledInAConcurrentBuildPostgres(t *testing.T) {
	t.Parallel()
	for _, kind := range []IndexKind{IndexCorrectness, IndexPerformance} {
		t.Run(string(kind), func(t *testing.T) {
			t.Parallel()
			var target Index
			for _, idx := range runtimeIndexes() {
				if idx.Kind == kind {
					target = idx
					break
				}
			}
			db := NewPostgresIsolatedDB(t)
			mustExec(t, db, `DROP INDEX `+target.Name)
			// A concurrent build waits for the transactions whose snapshot is older
			// than its own, so this one holds it open in the server.
			holder := beginTx(t, db)
			_, err := holder.Exec(t.Context(), `UPDATE jobs SET priority = 0 WHERE false`)
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			opts := MigrateOpts{Concurrently: true}
			done := make(chan error, 1)
			go func() { done <- MigrateWithOptions(ctx, db, opts) }()
			require.Eventually(t, func() bool {
				return countRows(t, db, "pg_index WHERE indexrelid = to_regclass($1) AND NOT indisvalid", target.Name) > 0
			}, 10*time.Second, 10*time.Millisecond, "the build is under way")
			cancel()
			if kind == IndexCorrectness {
				select {
				case err := <-done:
					t.Fatalf("the correctness build was cut short: %v", err)
				case <-time.After(200 * time.Millisecond):
				}
				require.NoError(t, holder.Rollback(t.Context()))
				if err := awaitMigrate(t, done); err != nil {
					require.ErrorIs(t, err, context.Canceled)
				}
			} else {
				require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)
				require.NoError(t, holder.Rollback(t.Context()))
			}
			requireMigratesClean(t, db, opts)
		})
	}
}
