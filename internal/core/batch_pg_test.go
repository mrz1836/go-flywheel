//go:build integration

package core

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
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

// TestInsertManyOfTheSameItemsPostgres has several callers insert the same items at once, each
// in an order of its own and in several chunks, wherever a call may write. Each key gets one
// job, and every row that was skipped names one that landed. Nobody meets a deadlock on the
// way: a chunk that did would be written again, or on the caller's transaction fail the call.
func TestInsertManyOfTheSameItemsPostgres(t *testing.T) {
	t.Parallel()
	const callers, rounds, size, chunkSize = 8, 5, 100, 40
	for _, where := range []string{"on the pool", "on the caller's transaction", "by a client on the caller's transaction"} {
		for name, tc := range map[string]struct {
			keys func(opts *InsertOpts, round, i int)
			jobs int // how many land in a round
		}{
			"unique keys": {jobs: size, keys: func(opts *InsertOpts, round, i int) {
				opts.UniqueKey = fmt.Sprintf("event-%d-%d", round, i)
			}},
			"active keys": {jobs: size, keys: func(opts *InsertOpts, round, i int) {
				opts.UniqueActiveKey = fmt.Sprintf("customer-%d-%d", round, i)
			}},
			"unique keys, of which some share an active one": {jobs: 60, keys: func(opts *InsertOpts, round, i int) {
				opts.UniqueKey = fmt.Sprintf("event-%d-%d", round, i)
				opts.UniqueActiveKey = fmt.Sprintf("customer-%d-%d", round, i%60)
			}},
		} {
			t.Run(where+", "+name, func(t *testing.T) {
				t.Parallel()
				db := postgresOpener(t)
				insert := func(session *testDB, items []BatchItem) (res BatchResult, err error) {
					if where == "on the pool" {
						return InsertMany(t.Context(), NewClient(session), items, BatchOpts{ChunkSize: chunkSize})
					}
					tx, err := session.Begin(t.Context())
					if err != nil {
						return res, err
					}
					defer func() { _ = tx.Rollback(context.WithoutCancel(t.Context())) }()
					client, opts := NewClient(tx), BatchOpts{ChunkSize: chunkSize}
					if where == "on the caller's transaction" {
						client, opts.Exec = NewClient(session), tx
					}
					if res, err = InsertMany(t.Context(), client, items, opts); err != nil {
						return res, err
					}
					return res, tx.Commit(t.Context())
				}
				for round := range rounds {
					var (
						wg      sync.WaitGroup
						start   = make(chan struct{})
						items   [callers][]BatchItem
						results [callers]BatchResult
						errs    [callers]error
						written [callers]atomic.Int32
					)
					for c := range callers {
						items[c] = leaves(size)
						for i := range items[c] {
							tc.keys(&items[c][i].Opts, round, i)
						}
						rand.Shuffle(size, func(i, j int) { items[c][i], items[c][j] = items[c][j], items[c][i] })
						session := db.session()
						hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
							if strings.HasPrefix(query, "INSERT INTO jobs") {
								written[c].Add(1)
							}
							return nil
						}})
						wg.Go(func() {
							<-start
							results[c], errs[c] = insert(session, items[c])
						})
					}
					close(start)
					wg.Wait()

					landed := map[string]bool{}
					for c := range callers {
						require.NoError(t, errs[c])
						assert.Equal(t, size, results[c].Inserted+results[c].Skipped)
						assert.Equal(t, 3, results[c].Chunks)
						assert.EqualValues(t, 3, written[c].Load(), "each chunk was written once")
						for i, id := range results[c].IDs {
							if id != "" {
								landed[id] = true
								assert.JSONEq(t, string(items[c][i].Args), string(loadJob(t, db, id).Args), "the ids are in the items' order")
							}
						}
					}
					require.Len(t, landed, tc.jobs)
					for c := range callers {
						for i, holder := range results[c].ExistingIDs {
							if results[c].IDs[i] != "" {
								continue
							}
							if assert.True(t, landed[holder], "a skipped item names a job that landed") {
								job, opts := loadJob(t, db, holder), items[c][i].Opts
								assert.True(t, deref(job.UniqueKey) == opts.UniqueKey && opts.UniqueKey != "" ||
									deref(job.UniqueActiveKey) == opts.UniqueActiveKey && opts.UniqueActiveKey != "", "which holds a key of the item's")
							}
						}
					}
				}
				assert.EqualValues(t, rounds*tc.jobs, countRows(t, db, "jobs"))
			})
		}
	}
}

func TestInsertManyWritesAChunkAgainAfterAConflictPostgres(t *testing.T) {
	t.Parallel()
	insertManyConflictSuite(t, postgresOpener)
}

func TestInsertManySiblingsKeepTheirOrderPostgres(t *testing.T) {
	t.Parallel()
	insertManySiblingsSuite(t, postgresOpener)
}
