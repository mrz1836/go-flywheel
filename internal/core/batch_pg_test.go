//go:build integration

package core

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestInsertManyInsertsAllRowsInInputOrderPostgres proves on PostgreSQL that every
// row lands, IDs stay aligned to input order, and the batch is split into the
// expected number of statements.
func TestInsertManyInsertsAllRowsInInputOrderPostgres(t *testing.T) {
	t.Parallel()
	insertManyInputOrderSuite(t, postgresOpener)
}

// TestInsertManyHonorsCallerTransactionPostgres proves that a batch whose
// BatchOpts.Exec is the caller's transaction opens none of its own: its rows are
// invisible to any other connection until the caller commits, a rolled-back caller
// transaction leaves nothing, and a committed one lands every row.
func TestInsertManyHonorsCallerTransactionPostgres(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	items := []BatchItem{
		{Kind: "b", Args: []byte(`{}`)},
		{Kind: "b", Args: []byte(`{}`)},
		{Kind: "b", Args: []byte(`{}`)},
	}

	t.Run("uncommitted rows are invisible to another connection, then commit reveals all", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		c := NewClient(db)

		// Read from a second pool connection while the domain transaction is still
		// open. Under READ COMMITTED it sees only committed rows, so the batch's
		// uncommitted rows must not appear — this is the orphaned-job check.
		var seenMidTx int64 = -1
		err := inTx(context.Background(), db, func(tx Executor) error {
			res, e := InsertMany(ctx, c, items, BatchOpts{Exec: tx})
			if e != nil {
				return e
			}
			require.Equal(t, len(items), res.Inserted)
			return db.QueryRow(ctx, `SELECT count(*) FROM jobs`).Scan(&seenMidTx)
		})
		require.NoError(t, err)
		assert.EqualValues(t, 0, seenMidTx, "another connection must not see uncommitted batch rows")

		assert.EqualValues(t, len(items), countRows(t, db, "jobs"), "commit reveals every row at once")
	})

	t.Run("rolled-back caller transaction leaves nothing", func(t *testing.T) {
		t.Parallel()
		db := NewPostgresIsolatedDB(t)
		c := NewClient(db)

		errRollback := errors.New("roll back the domain txn")
		err := inTx(context.Background(), db, func(tx Executor) error {
			res, e := InsertMany(ctx, c, items, BatchOpts{Exec: tx})
			require.NoError(t, e)
			require.Equal(t, len(items), res.Inserted)
			return errRollback
		})
		require.ErrorIs(t, err, errRollback)

		assert.EqualValues(t, 0, countRows(t, db, "jobs"), "a rolled-back caller txn must leave no orphaned job")
	})
}

// TestInsertManyReportsPartialProgressPostgres proves on PostgreSQL that a row the
// insert refuses in the third chunk leaves chunks 0–1 committed, that the error
// names chunk 2, and that no id is reported for a row that never landed.
func TestInsertManyReportsPartialProgressPostgres(t *testing.T) {
	t.Parallel()
	insertManyPartialProgressSuite(t, postgresOpener)
}

// TestInsertManySkipsDuplicatesPerRowPostgres proves on PostgreSQL that colliding
// rows are skipped one by one: 250 unique_key and 100 unique_active_key collisions
// → Inserted 650, Skipped 350, exactly the 350 colliding IDs empty, each naming its
// holder in ExistingIDs, no error.
func TestInsertManySkipsDuplicatesPerRowPostgres(t *testing.T) {
	t.Parallel()
	insertManySkipsDuplicatesSuite(t, postgresOpener)
}

// TestInsertManyIntraBatchDuplicatesNameTheSiblingThatLandedPostgres proves an
// intra-batch duplicate names the sibling that landed on PostgreSQL, where one
// multi-row ON CONFLICT DO NOTHING statement inserts the rows in input order.
func TestInsertManyIntraBatchDuplicatesNameTheSiblingThatLandedPostgres(t *testing.T) {
	t.Parallel()
	assertInsertManyIntraBatchDuplicatesNameTheSibling(t, NewPostgresIsolatedDB(t))
}

// TestInsertManyTxNamesHoldersOnTheCallersTransactionPostgres proves the batch's
// holder read sees a holder still uncommitted on the caller's transaction, which
// no other connection can.
func TestInsertManyTxNamesHoldersOnTheCallersTransactionPostgres(t *testing.T) {
	t.Parallel()
	assertInsertManyTxNamesHolders(t, NewPostgresIsolatedDB(t))
}
