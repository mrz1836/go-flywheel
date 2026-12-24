package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// awaitMigrate returns what a Migrate running in the background reported,
// failing the test when it has not returned within ten seconds.
func awaitMigrate(t *testing.T, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("the cancelled Migrate did not return")
		return nil
	}
}

// TestMigrateCancelledMidConversionSQLite cancels a Migrate of an in-memory
// database while it rewrites stored times in UTC. It gives up before its next
// statement, keeps the batches it committed, and leaves the database there: a
// statement or a transaction cancelled in flight would close its connection, and
// the last one takes the database with it. The next Migrate rewrites the rest.
func TestMigrateCancelledMidConversionSQLite(t *testing.T) {
	t.Parallel()
	const rows = 2*normalizeBatchSize + 1
	db := newSingleConnMemoryDB(t)
	mustExec(t, db, `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < $1)
		INSERT INTO job_queue_samples (queue, sampled_at, ready, scheduled_ahead, running, paused, oldest_ready_ms)
		SELECT printf('q%05d', i), '2026-03-08 09:30:00.5-05:00', 0, 0, 0, 0, 0 FROM n`, rows)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := db.session()
	updates := 0
	var begun context.Context
	hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		switch sqlVerb(query) {
		case "BEGIN":
			begun = ctx
		case "UPDATE":
			if updates++; updates == normalizeBatchSize+1 {
				cancel()
				// Either one cancelled here can close the connection.
				assert.NoError(t, ctx.Err(), "the statement in flight is not cancelled")
				assert.NoError(t, begun.Err(), "nor is its open transaction")
			}
		}
		return nil
	}})
	require.ErrorIs(t, Migrate(ctx, session), context.Canceled)
	assert.Equal(t, normalizeBatchSize+1, updates, "the statement in flight is the last")

	const unconverted = "job_queue_samples WHERE sampled_at LIKE '%-05:00'"
	assert.EqualValues(t, rows-normalizeBatchSize, countRows(t, db, unconverted), "the first batch is kept, the second rolled back")
	assert.EqualValues(t, rows, countRows(t, db, "job_queue_samples"), "the database is still there")

	require.NoError(t, Migrate(t.Context(), session))
	assert.Zero(t, countRows(t, db, unconverted))
	assert.EqualValues(t, rows, countRows(t, db, "job_queue_samples"))
}

// TestMigrateCancelledInstallingSQLite cancels a first install part-way through
// a schema file. The file is rolled back whole, and the next
// Migrate installs it.
func TestMigrateCancelledInstallingSQLite(t *testing.T) {
	t.Parallel()
	db := newBareSQLite(t)
	db.sql.SetMaxOpenConns(1)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	session := db.session()
	hookStatements(t, session, stmtHook{executed: func(_ context.Context, query string, _ []any, _ int64) {
		if sqlVerb(query) == "CREATE" {
			cancel()
		}
	}})
	require.ErrorIs(t, Migrate(ctx, session), context.Canceled)
	assert.False(t, catalogHasTable(t, db, "job_schema_migrations"))

	require.NoError(t, Migrate(t.Context(), db))
	gaps, err := InspectSchema(t.Context(), db)
	require.NoError(t, err)
	assert.Empty(t, gaps)
}

// TestMigrateCancelledWaitingForThePoolSQLite proves ctx ends the wait for a
// connection of a pool that has none free, and that the transaction holding the
// one there is goes on.
func TestMigrateCancelledWaitingForThePoolSQLite(t *testing.T) {
	t.Parallel()
	db := newSingleConnMemoryDB(t)
	tx := beginTx(t, db)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- Migrate(ctx, WrapSQL(db.sql)) }()
	require.Eventually(t, func() bool { return db.sql.Stats().WaitCount > 0 }, 10*time.Second, time.Millisecond,
		"Migrate waits for the connection")
	cancel()
	require.ErrorIs(t, awaitMigrate(t, done), context.Canceled)

	require.NoError(t, tx.Commit(t.Context()))
	require.NoError(t, Migrate(t.Context(), WrapSQL(db.sql)))
}
