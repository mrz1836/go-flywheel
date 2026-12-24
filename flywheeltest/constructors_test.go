package flywheeltest_test

import (
	"context"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFlywheeltestReturnsTheExecutor proves each SQLite constructor hands back
// what the runtime runs on, as it is: an executor that speaks SQLite, opens
// transactions, lends a connection, and carries the runtime's schema, or none
// for the bare database until Migrate runs on it.
func TestFlywheeltestReturnsTheExecutor(t *testing.T) {
	t.Parallel()
	migrated := map[string]func(testing.TB) flywheel.Executor{
		"NewDB":        flywheeltest.NewDB,
		"NewWALFileDB": flywheeltest.NewWALFileDB,
		"NewSQLDB": func(tb testing.TB) flywheel.Executor {
			return flywheel.WrapSQL(flywheeltest.NewSQLDB(tb))
		},
	}
	for name, open := range migrated {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			assertUsableExecutor(t, open(t), flywheel.DialectSQLite)
		})
	}

	t.Run("NewBareSQLite", func(t *testing.T) {
		t.Parallel()
		ex := flywheeltest.NewBareSQLite(t)
		var tables int
		require.NoError(t, ex.QueryRow(context.Background(),
			`SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'jobs'`).Scan(&tables))
		assert.Zero(t, tables, "a bare database carries no schema")
		require.NoError(t, flywheel.Migrate(t.Context(), ex))
		assertUsableExecutor(t, ex, flywheel.DialectSQLite)
	})
}

// assertUsableExecutor proves ex is an executor the runtime runs on as it is: it
// reports dialect, is a Beginner, an enqueue through a Client on it lands, an
// enqueue on a transaction it begins lands when the transaction commits and not
// when it rolls back, and it is a ConnPinner whose connection reaches the same
// database.
func assertUsableExecutor(t *testing.T, ex flywheel.Executor, dialect flywheel.Dialect) {
	t.Helper()
	ctx := context.Background()

	provider, ok := ex.(flywheel.DialectProvider)
	require.Truef(t, ok, "%T reports no dialect", ex)
	assert.Equal(t, dialect, provider.Dialect())
	beginner, ok := ex.(flywheel.Beginner)
	require.Truef(t, ok, "%T is not a flywheel.Beginner", ex)
	client := flywheel.NewClient(ex)
	id, err := flywheel.Enqueue(ctx, client, "constructor.pool", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), flywheeltest.JobState(t, ex, id))

	committed := enqueueInTx(t, beginner, client, func(tx flywheel.TxExecutor) error { return tx.Commit(ctx) })
	assert.Equal(t, string(flywheel.StateAvailable), flywheeltest.JobState(t, ex, committed),
		"a job enqueued on a committed transaction lands")
	rolledBack := enqueueInTx(t, beginner, client, func(tx flywheel.TxExecutor) error { return tx.Rollback(ctx) })
	assert.Empty(t, flywheeltest.JobState(t, ex, rolledBack), "a job enqueued on a rolled-back transaction does not")

	// Last: a lent connection is closed rather than returned, and closing the
	// last connection to a shared-cache in-memory database drops the database.
	pinner, ok := ex.(flywheel.ConnPinner)
	require.Truef(t, ok, "%T is not a flywheel.ConnPinner", ex)
	conn, err := pinner.PinConn(ctx)
	require.NoError(t, err)
	assert.Equal(t, string(flywheel.StateAvailable), flywheeltest.JobState(t, conn, id),
		"the lent connection reaches the same database")
	require.NoError(t, conn.Close(ctx))
}

// enqueueInTx enqueues one job on a transaction b begins, ends the transaction
// with end, and returns the job's id.
func enqueueInTx(
	t *testing.T, b flywheel.Beginner, client *flywheel.Client, end func(flywheel.TxExecutor) error,
) string {
	t.Helper()
	ctx := context.Background()
	tx, err := b.Begin(ctx)
	require.NoError(t, err)
	id, err := flywheel.Enqueue(ctx, client, "constructor.tx", []byte(`{}`), flywheel.InsertOpts{Exec: tx})
	require.NoError(t, err)
	require.NoError(t, end(tx))
	return id
}
