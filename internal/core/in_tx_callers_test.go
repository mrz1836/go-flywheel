package core

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"

	_ "github.com/glebarez/go-sqlite" // the "sqlite" database/sql driver
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// openSQLiteExecutor opens a migrated SQLite file database through
// database/sql, with the connection settings the runtime requires, and returns
// the pool and the executor over it.
func openSQLiteExecutor(t *testing.T) (*sql.DB, Executor) {
	t.Helper()
	dsn := "file:" + filepath.Join(t.TempDir(), "jobs.db") + "?_pragma=journal_mode(WAL)" +
		"&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ex := WrapSQL(db)
	require.NoError(t, Migrate(t.Context(), ex))
	return db, ex
}

// callerTx begins a caller's transaction and returns the executor over it and
// the call that commits it.
type callerTx func(t *testing.T) (ex Executor, commit func() error)

// sqlCallerTx begins a database/sql transaction on db, stating its dialect,
// since a *sql.Tx cannot report its driver.
func sqlCallerTx(db *sql.DB, dialect Dialect) callerTx {
	return func(t *testing.T) (Executor, func() error) {
		t.Helper()
		tx, err := db.BeginTx(context.Background(), nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return WrapSQL(tx, WithDialect(dialect)), tx.Commit
	}
}

// TestInTxNestsInTheCallersTransaction proves that controls called inside a
// caller's transaction each run in a savepoint of it: one refused by a unique
// index leaves the transaction usable, one whose audit hook fails rolls back
// only its own change, and the controls before and after both commit with the
// caller.
func TestInTxNestsInTheCallersTransaction(t *testing.T) {
	t.Parallel()
	db, pool := openSQLiteExecutor(t)
	controlsNestInTheCallersTransaction(t, pool, sqlCallerTx(db, DialectSQLite))
}

// errHookRefused is the error an audit hook refuses a control with.
var errHookRefused = errors.New("the host refused the change")

// controlsNestInTheCallersTransaction runs four controls in one caller's
// transaction on pool's database and checks what its commit kept.
func controlsNestInTheCallersTransaction(t *testing.T, pool Executor, begin callerTx) {
	t.Helper()
	ctx := context.Background()
	client := NewClient(pool)
	const key = "nightly-report"
	retired, err := Enqueue(ctx, client, "report.build", []byte(`{}`), InsertOpts{UniqueActiveKey: key})
	require.NoError(t, err)
	require.NoError(t, CancelJob(ctx, pool, retired))
	holder, err := Enqueue(ctx, client, "report.build", []byte(`{}`), InsertOpts{UniqueActiveKey: key})
	require.NoError(t, err, "the cancelled job no longer holds the key")
	other, err := Enqueue(ctx, client, "report.send", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)

	tx, commit := begin(t)
	require.NoError(t, SetJobPriority(ctx, tx, other, 7), "a control before the refused one")

	err = RetryJobWithOptions(ctx, tx, retired, RetryOpts{Force: true})
	var already *AlreadyEnqueuedError
	require.ErrorAs(t, err, &already, "the live job's key refuses the retry")
	assert.Equal(t, holder, already.ExistingID)

	require.NoError(t, PauseJob(ctx, tx, other), "the caller's transaction is still usable")

	refusing := WithAuditHook(ctx, func(context.Context, Executor, []AuditEntry) error { return errHookRefused })
	require.ErrorIs(t, PauseJob(refusing, tx, holder), errHookRefused)
	require.NoError(t, commit())

	view, err := FindJob(ctx, pool, other)
	require.NoError(t, err)
	assert.Equal(t, 7, view.Priority, "the control before the refused one committed")
	assert.Equal(t, string(StatePaused), view.State, "and the one after it")
	view, err = FindJob(ctx, pool, retired)
	require.NoError(t, err)
	assert.Equal(t, string(StateCancelled), view.State, "the refused retry changed nothing")
	view, err = FindJob(ctx, pool, holder)
	require.NoError(t, err)
	assert.Equal(t, string(StateAvailable), view.State, "the pause whose hook failed rolled back alone")

	var entries int
	require.NoError(t, pool.QueryRow(ctx, `SELECT count(*) FROM job_audit WHERE target_id IN ($1, $2)`,
		retired, holder).Scan(&entries))
	assert.Equal(t, 1, entries, "only the cancel recorded an entry for the two refused jobs")
}
