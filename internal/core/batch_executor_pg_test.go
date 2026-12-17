//go:build integration

package core

import (
	"testing"
)

func TestInsertManyJoinsCallerTransactionPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	assertInsertManyJoinsCallerTransaction(t, db, pgAdapters(t, db))
}

func TestSeedRunOnExecutorPostgres(t *testing.T) {
	t.Parallel()
	db := newSeedPostgresDB(t)
	assertSeedRunOnExecutor(t, db, pgAdapters(t, db))
}

func TestInsertManyResultIsTheSameAtEveryChunkSizePostgres(t *testing.T) {
	t.Parallel()
	assertInsertManyResultIsTheSameAtEveryChunkSize(t, DialectPostgres, func(t *testing.T) *testDB { return NewPostgresIsolatedDB(t) })
}
