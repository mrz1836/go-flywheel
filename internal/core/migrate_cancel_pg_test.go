//go:build integration

package core

import (
	"context"
	"database/sql"
	"log/slog"
	"strings"
	"sync"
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
				require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)
			} else {
				require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)
				require.NoError(t, holder.Rollback(t.Context()))
			}
			requireMigratesClean(t, db, opts)
		})
	}
}

// TestMigrateStartsNoBuildOnceCancelledPostgres cancels a Migrate as it starts
// the first of two correctness builds. That one runs to its end, the second never
// starts, and Migrate reports the cancellation.
func TestMigrateStartsNoBuildOnceCancelledPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	mustExec(t, db, `DROP INDEX jobs_unique_key, jobs_unique_active_key`)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := testDBOf(t, db).session()
	var builds []string
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if strings.Contains(query, "CONCURRENTLY") {
			builds = append(builds, query)
			cancel()
		}
		return nil
	}})
	opts := MigrateOpts{Concurrently: true}
	require.ErrorIs(t, MigrateWithOptions(ctx, session, opts), context.Canceled)
	require.Len(t, builds, 1, "no build starts on an ended context")
	requireMigratesClean(t, db, opts)
}

// TestBuildSaysWhatItWaitsForPostgres ends the context while a correctness build
// waits for an open transaction: a line names the index and the wait, and the
// build finishes once the transaction ends.
func TestBuildSaysWhatItWaitsForPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	mustExec(t, db, `DROP INDEX jobs_unique_key`)
	holder := beginTx(t, db)
	_, err := holder.Exec(t.Context(), `UPDATE jobs SET priority = 0 WHERE false`)
	require.NoError(t, err)
	drift, err := InspectIndexes(t.Context(), db)
	require.NoError(t, err)
	require.Len(t, drift, 1)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := &captureHandler{}
	done := make(chan error, 1)
	go func() { done <- buildCorrectnessIndex(ctx, db, drift[0], slog.New(h)) }()
	const waits = "flywheel: stopping once a unique index is built: cut short, it would be left invalid; " +
		"the build waits for the transactions already open in the database"
	require.Eventually(t, func() bool {
		return countRows(t, db, "pg_index WHERE indexrelid = to_regclass('jobs_unique_key') AND NOT indisvalid") > 0
	}, 10*time.Second, 10*time.Millisecond, "the build is under way")
	assert.False(t, h.has(waits), "nothing is said before the context ends")
	cancel()
	require.Eventually(t, func() bool { return h.has(waits) }, 10*time.Second, time.Millisecond)
	assert.Equal(t, "jobs_unique_key", h.recordsFor(waits)[0].attrs["index"].String())

	require.NoError(t, holder.Rollback(t.Context()))
	require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)
	requireMigratesClean(t, db, MigrateOpts{})
}

// fullPool is a pool of one connection that is taken just before the
// first index build asks for it.
type fullPool struct {
	*testDB

	take func()
}

// Exec implements Executor.
func (p *fullPool) Exec(ctx context.Context, query string, args ...any) (int64, error) {
	p.take()
	return p.testDB.Exec(ctx, query, args...)
}

// PinConn implements ConnPinner.
func (p *fullPool) PinConn(ctx context.Context) (PinnedConn, error) {
	p.take()
	return p.testDB.PinConn(ctx)
}

// TestInstallIndexesCancelledWaitingForThePoolPostgres proves ctx ends the wait
// for a connection to build a correctness index on: only the build itself is not
// cancelled.
func TestInstallIndexesCancelledWaitingForThePoolPostgres(t *testing.T) {
	t.Parallel()
	db := testDBOf(t, NewPostgresIsolatedDB(t))
	mustExec(t, db, `DROP INDEX jobs_unique_key`)
	db.sql.SetMaxOpenConns(1)
	var held *sql.Conn
	pool := &fullPool{testDB: db, take: sync.OnceFunc(func() {
		var err error
		held, err = db.sql.Conn(context.Background())
		assert.NoError(t, err)
	})}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiting := db.sql.Stats().WaitCount
	done := make(chan error, 1)
	go func() { done <- InstallIndexesWithOptions(ctx, pool, IndexOpts{Concurrently: true}) }()
	require.Eventually(t, func() bool { return db.sql.Stats().WaitCount > waiting }, 10*time.Second, time.Millisecond,
		"the build waits for the connection")
	cancel()
	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		_ = held.Close()
		t.Fatal("the cancelled install still waits for the pool")
	}
	require.NoError(t, held.Close())
	require.NoError(t, InstallIndexesWithOptions(t.Context(), db, IndexOpts{Concurrently: true}))
}
