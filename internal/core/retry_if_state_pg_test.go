//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRetryIfStateAppliesOnlyInThatStatePostgres runs the guard on PostgreSQL,
// with text ids and with a host's uuid ids.
func TestRetryIfStateAppliesOnlyInThatStatePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			retryIfStateSuite(t, schema.open(t))
		})
	}
}

// TestRetryIfStateReadsTheStateUnderTheRowLockPostgres proves the guard reads
// the state under the job's row lock: a retry sent while a pause of the job is
// still uncommitted waits for it, then refuses with the state the pause left.
func TestRetryIfStateReadsTheStateUnderTheRowLockPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	id := seedCrashJob(t, db, ids.NewID(), "if-state-race", 3)

	tx, err := db.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	require.NoError(t, PauseJob(ctx, tx, id))

	retried := make(chan error, 1)
	go func() { retried <- RetryJobWithOptions(ctx, db, id, RetryOpts{IfState: StateAvailable}) }()
	select {
	case err := <-retried:
		t.Fatalf("the retry did not wait for the pause in flight: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	require.NoError(t, tx.Commit(ctx))
	require.ErrorIs(t, <-retried, ErrJobStateChanged)
	assert.Equal(t, string(StatePaused), jobRowByID(t, db, id).State)
}
