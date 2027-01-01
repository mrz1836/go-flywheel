package core

import (
	"context"
	"database/sql"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slicedExecutor is a host's executor of a type that can't be compared.
type slicedExecutor struct {
	Executor

	_ []string
}

// TestIsSameHandle proves which executors count as one handle: the same one, and
// any two over one *sql.DB, whatever adapter each came through. Any other two are
// not, nor two that can't be compared.
func TestIsSameHandle(t *testing.T) {
	t.Parallel()
	open := func() *sql.DB {
		db, err := sql.Open("sqlite", "file::memory:")
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		return db
	}
	one, other := open(), open()
	wrapped := WrapSQL(one)

	assert.True(t, isSameHandle(wrapped, wrapped))
	assert.True(t, isSameHandle(wrapped, WrapSQL(one)), "two adapters over one pool")
	assert.True(t, isSameHandle(wrapped, WithSQLiteTimes(WrapSQL(one))), "one of them formatting times")
	assert.False(t, isSameHandle(wrapped, WrapSQL(other)))
	assert.False(t, isSameHandle(wrapped, nil))
	assert.False(t, isSameHandle(nil, nil), "nothing is trusted before a node says so")
	sliced := slicedExecutor{Executor: wrapped}
	assert.False(t, isSameHandle(sliced, sliced), "two that can't be compared")
	tx, err := one.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	assert.False(t, isSameHandle(wrapped, WrapSQL(tx, WithDialect(DialectSQLite))), "a transaction is a handle of its own")
}
