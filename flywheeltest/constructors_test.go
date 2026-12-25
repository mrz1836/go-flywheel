package flywheeltest_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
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
		"NewDB": flywheeltest.NewDB,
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

// TestNewDBReadsBesideAnOpenTransaction proves a test can read through the pool
// while a transaction holds a write, and sees what is committed: the job only
// the transaction can see is missing until the commit.
func TestNewDBReadsBesideAnOpenTransaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := flywheeltest.NewDB(t)
	client := flywheel.NewClient(db)

	tx, err := db.(flywheel.Beginner).Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(ctx) }()
	id, err := flywheel.Enqueue(ctx, client, "constructor.tx", []byte(`{}`), flywheel.InsertOpts{Exec: tx})
	require.NoError(t, err)

	assert.Equal(t, flywheel.StateAvailable, flywheeltest.JobState(t, tx, id), "the transaction sees its own write")
	assert.Empty(t, flywheeltest.JobState(t, db, id), "the pool reads, and does not see it yet")
	require.NoError(t, tx.Commit(ctx))
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.JobState(t, db, id), "the pool sees it once it is committed")
}

// TestSQLiteDatabasesAreFilesOfTheTest proves each SQLite constructor opens a
// file of its own in the test's temp directory, whatever the test is called: a
// second case of one name has a # in it, which a file: URI reads as the end of
// the path. Its connections are in WAL mode and enforce foreign keys, as a
// runner asks of a file.
func TestSQLiteDatabasesAreFilesOfTheTest(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(testing.TB) flywheel.Executor{
		"NewDB":         flywheeltest.NewDB,
		"NewBareSQLite": flywheeltest.NewBareSQLite,
		"NewSQLDB": func(tb testing.TB) flywheel.Executor {
			return flywheel.WrapSQL(flywheeltest.NewSQLDB(tb))
		},
	} {
		t.Run(name+" at 100%20 #1", func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			db, other := open(t), open(t)
			file, otherFile := databaseFile(t, db), databaseFile(t, other)
			assert.NotEqual(t, file, otherFile, "each call opens a database of its own")
			inTempDir, err := filepath.EvalSymlinks(filepath.Dir(t.TempDir()))
			require.NoError(t, err)
			assert.Equal(t, inTempDir, filepath.Dir(filepath.Dir(file)))

			var journal string
			require.NoError(t, db.QueryRow(ctx, `PRAGMA journal_mode`).Scan(&journal))
			assert.Equal(t, "wal", journal)
			var foreignKeys int
			require.NoError(t, db.QueryRow(ctx, `PRAGMA foreign_keys`).Scan(&foreignKeys))
			assert.Equal(t, 1, foreignKeys)
		})
	}
}

// TestNewSQLDBHasOneWriteTransactionAtATime proves an ordinary transaction
// takes the write lock when it begins, as a runner's claim needs, so another one
// and a write on another connection are refused until it ends, and a read-only
// one is not.
func TestNewSQLDBHasOneWriteTransactionAtATime(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	db := flywheeltest.NewSQLDB(t)
	other, err := db.Conn(ctx)
	require.NoError(t, err)
	defer func() { _ = other.Close() }()
	_, err = other.ExecContext(ctx, `PRAGMA busy_timeout = 1`) // not the 5 seconds a refusal takes
	require.NoError(t, err)

	idle, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = idle.Rollback() }()

	_, err = other.BeginTx(ctx, nil)
	require.ErrorContains(t, err, "database is locked")
	_, err = other.ExecContext(ctx, `DELETE FROM jobs`)
	require.ErrorContains(t, err, "database is locked")

	readOnly, err := other.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	require.NoError(t, err)
	var jobs int
	require.NoError(t, readOnly.QueryRowContext(ctx, `SELECT count(*) FROM jobs`).Scan(&jobs))
	require.NoError(t, readOnly.Rollback())

	require.NoError(t, idle.Rollback())
	_, err = other.ExecContext(ctx, `DELETE FROM jobs`)
	require.NoError(t, err)
}

// TestNewBareSQLiteTakesConcurrentConnections proves the first statements on a
// new database can run at once. Connections that race to put a new file in WAL
// mode refuse each other without waiting, so the constructor does it.
func TestNewBareSQLiteTakesConcurrentConnections(t *testing.T) {
	t.Parallel()
	for range 50 {
		db := flywheeltest.NewBareSQLite(t)
		start, errs := make(chan struct{}), make(chan error)
		const connections = 8
		for range connections {
			go func() {
				<-start
				var one int
				errs <- db.QueryRow(context.Background(), `SELECT 1`).Scan(&one)
			}()
		}
		close(start)
		var failed error
		for range connections {
			failed = errors.Join(failed, <-errs)
		}
		require.NoError(t, failed)
	}
}

// databaseFile returns the path of the file db is open on, or "" for a database
// in memory.
func databaseFile(t *testing.T, db flywheel.Executor) string {
	t.Helper()
	var file string
	require.NoError(t, db.QueryRow(t.Context(), `SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&file))
	return file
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
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.JobState(t, ex, id))

	committed := enqueueInTx(t, beginner, client, func(tx flywheel.TxExecutor) error { return tx.Commit(ctx) })
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.JobState(t, ex, committed),
		"a job enqueued on a committed transaction lands")
	rolledBack := enqueueInTx(t, beginner, client, func(tx flywheel.TxExecutor) error { return tx.Rollback(ctx) })
	assert.Empty(t, flywheeltest.JobState(t, ex, rolledBack), "a job enqueued on a rolled-back transaction does not")

	pinner, ok := ex.(flywheel.ConnPinner)
	require.Truef(t, ok, "%T is not a flywheel.ConnPinner", ex)
	conn, err := pinner.PinConn(ctx)
	require.NoError(t, err)
	assert.Equal(t, flywheel.StateAvailable, flywheeltest.JobState(t, conn, id),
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
