//go:build integration

package core

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// changeWhileItWaits is the interleaver that holds change uncommitted on a
// connection of its own until call, on another, waits for the definition's row,
// and then commits it: call read the row before the change, and its write lands
// on the row the change left.
func changeWhileItWaits(t *testing.T, db *testDB, call, change func(Executor) error) error {
	t.Helper()
	tx := beginTx(t, db)
	pid := backendPID(t, tx)
	require.NoError(t, change(tx))
	done := make(chan error, 1)
	go func() { done <- call(db) }()
	assert.True(t, blockedBy(t, db, pid, done), "the call waits for the change")
	require.NoError(t, tx.Commit(context.Background()))
	return <-done
}

// TestTickDuringACadenceChangeKeepsTheNewNextRunPostgres has a tick wait for a
// cadence change on a second connection.
func TestTickDuringACadenceChangeKeepsTheNewNextRunPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			cadenceChangeSuite(t, schema.open(t), changeWhileItWaits)
		})
	}
}

// TestUpsertDuringACadenceChangeFitsItsNextFirePostgres has an upsert wait for a
// cadence change on a second connection.
func TestUpsertDuringACadenceChangeFitsItsNextFirePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			upsertDuringAChangeSuite(t, schema.open(t), changeWhileItWaits)
		})
	}
}

// TestConcurrentUpsertsAgreeOnTheNextFirePostgres races the upserts on
// PostgreSQL.
func TestConcurrentUpsertsAgreeOnTheNextFirePostgres(t *testing.T) {
	t.Parallel()
	concurrentUpsertsSuite(t, postgresOpener)
}
