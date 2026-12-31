//go:build integration

package core

import (
	"context"
	"database/sql"
	"fmt"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInsertBatchRefusesACollisionPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchCollisionSuite)
}

func TestInsertBatchLandsOnceItsActiveKeyIsFreePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, freedBatchKeySuite)
}

func TestARefusedInsertBatchIsRefusedAtOncePostgres(t *testing.T) {
	t.Parallel()
	refusedAtOnceSuite(t, postgresOpener)
}

func TestInsertBatchRollsBackWithTheCallerPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchInACallersTransactionSuite)
}

func TestInsertBatchRefusesWhatCannotRunPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchLimitsSuite)
}

func TestInsertBatchTakesTenThousandItemsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, largestBatchSuite)
}

func TestInsertBatchStampsItsRowsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchRowsSuite)
}

func TestBatchWholeLifePostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchLifeSuite)
	onMixedIDTypes(t, batchLifeSuite)
}

func TestBatchRowCannotBeRetriedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchRetrySuite)
}

func TestBatchRowIsNoWorkPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchIsNoWorkSuite)
}

func TestBatchRowTakesTheControlsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, batchControlsSuite)
}

// insertBatchOn starts an InsertBatch of spec on db, and returns where it reports.
func insertBatchOn(ctx context.Context, db Executor, spec BatchSpec) (res *BatchResult, done chan error) {
	res, done = new(BatchResult), make(chan error, 1)
	go func() {
		var err error
		*res, err = InsertBatch(ctx, NewClient(db), spec)
		done <- err
	}()
	return res, done
}

// TestInsertBatchWaitsForAKeyThatIsBeingInsertedPostgres inserts a batch while another
// transaction has inserted one of its keys and not committed. The batch waits, and is
// refused or lands as that one ends, whichever row the key is on.
func TestInsertBatchWaitsForAKeyThatIsBeingInsertedPostgres(t *testing.T) {
	t.Parallel()
	for _, on := range []string{"the batch", "an item"} {
		for _, commit := range []bool{true, false} {
			for _, own := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s, committed: %t, in a transaction of its own: %t", on, commit, own), func(t *testing.T) {
					t.Parallel()
					db := postgresOpener(t)
					ctx := t.Context()
					other := beginTx(t, db)
					var pid int64
					require.NoError(t, other.QueryRow(ctx, `SELECT pg_backend_pid()`).Scan(&pid))
					holder, err := Enqueue(ctx, NewClient(db), "holder", []byte(`{}`), InsertOpts{Exec: other, UniqueKey: "k"})
					require.NoError(t, err)

					spec := BatchSpec{Items: leaves(3)}
					want := make([]string, 3)
					if on == "the batch" {
						spec.UniqueKey = "k"
					} else {
						spec.Items[1].Opts.UniqueKey = "k"
						want[1] = holder
					}
					var tx TxExecutor
					if !own {
						tx = beginTx(t, db)
						spec.Exec = tx
					}
					res, done := insertBatchOn(ctx, db, spec)
					require.True(t, blockedBy(t, db, pid, done), "the batch waits for the other insert")
					if commit {
						require.NoError(t, other.Commit(ctx))
					} else {
						require.NoError(t, other.Rollback(ctx))
					}
					err = awaitRace(t, done)
					if tx != nil {
						require.NoError(t, tx.Commit(ctx), "it is usable either way")
					}
					if !commit {
						require.NoError(t, err)
						assert.EqualValues(t, 3, countRows(t, db, "jobs WHERE parent_job_id = $1", res.BatchID))
						return
					}
					var held *AlreadyEnqueuedError
					require.ErrorAs(t, err, &held)
					assert.Equal(t, AlreadyEnqueuedError{ExistingID: holder, Key: "k"}, *held)
					assert.Equal(t, want, res.ExistingIDs)
					assert.EqualValues(t, 1, countRows(t, db, "jobs"))
				})
			}
		}
	}
}

// TestInsertBatchesOfTheSameKeysTakeTurnsPostgres has several callers insert the same items at
// once, each in an order of its own. One of them lands, and every other is told who holds each
// of its items' keys. None meets a deadlock on the way, after which it would insert again.
func TestInsertBatchesOfTheSameKeysTakeTurnsPostgres(t *testing.T) {
	t.Parallel()
	const callers, rounds, keys = 8, 5, 100
	for _, active := range []bool{false, true} {
		t.Run(fmt.Sprintf("active keys: %t", active), func(t *testing.T) {
			t.Parallel()
			db := postgresOpener(t)
			for round := range rounds {
				var (
					wg      sync.WaitGroup
					start   = make(chan struct{})
					specs   [callers][]BatchItem
					results [callers]BatchResult
					errs    [callers]error
					tries   [callers]atomic.Int32
				)
				for c := range callers {
					specs[c] = leaves(keys)
					for i := range specs[c] {
						key := fmt.Sprintf("round-%d-%03d", round, i)
						if active {
							specs[c][i].Opts.UniqueActiveKey = key
						} else {
							specs[c][i].Opts.UniqueKey = key
						}
					}
					rand.Shuffle(keys, func(i, j int) { specs[c][i], specs[c][j] = specs[c][j], specs[c][i] })
					session := db.session()
					hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
						if query == "BEGIN" {
							tries[c].Add(1)
						}
						return nil
					}})
					wg.Go(func() {
						<-start
						results[c], errs[c] = InsertBatch(t.Context(), NewClient(session), BatchSpec{Items: specs[c]})
					})
				}
				close(start)
				wg.Wait()

				winner := slices.Index(errs[:], nil)
				require.GreaterOrEqual(t, winner, 0, "%v", errs)
				held := map[string]string{} // the holder of each key
				for i, item := range specs[winner] {
					held[item.Opts.UniqueKey+item.Opts.UniqueActiveKey] = results[winner].IDs[i]
					assert.JSONEq(t, string(item.Args), string(loadJob(t, db, results[winner].IDs[i]).Args), "the ids are in the items' order")
				}
				for c := range callers {
					assert.EqualValues(t, 1, tries[c].Load(), "it inserted once")
					if c == winner {
						continue
					}
					var collision *AlreadyEnqueuedError
					if !assert.ErrorAs(t, errs[c], &collision) {
						continue
					}
					want := make([]string, keys)
					for i, item := range specs[c] {
						want[i] = held[item.Opts.UniqueKey+item.Opts.UniqueActiveKey]
					}
					assert.Equal(t, want, results[c].ExistingIDs)
				}
			}
			assert.EqualValues(t, rounds*(keys+1), countRows(t, db, "jobs"))
		})
	}
}

// TestInsertBatchesThatCrossTheirKeysPostgres inserts two batches whose items share two active
// keys, and have unique keys that put the two in opposite orders, each batch held between its
// two statements, so that PostgreSQL fails one of them for a deadlock. That one inserts again,
// and finds the keys held.
func TestInsertBatchesThatCrossTheirKeysPostgres(t *testing.T) {
	t.Parallel()
	for _, own := range []bool{true, false} {
		t.Run(fmt.Sprintf("in transactions of their own: %t", own), func(t *testing.T) {
			t.Parallel()
			db := postgresOpener(t)
			ctx := t.Context()
			crossed := func(first, last string) []BatchItem {
				items := leaves(defaultPostgresChunk + 1)
				for i := range items {
					items[i].Opts.UniqueKey = fmt.Sprintf("%s-first-%04d", first, i)
				}
				items[0].Opts.UniqueActiveKey, items[defaultPostgresChunk].Opts.UniqueActiveKey = first, last
				return items
			}
			var (
				results [2]*BatchResult
				done    [2]chan error
				held    [2]*heldStatement
				txs     [2]TxExecutor
			)
			for i, items := range [][]BatchItem{crossed("a", "b"), crossed("b", "a")} {
				session := db.session()
				spec := BatchSpec{Items: items}
				if !own {
					txs[i] = beginTx(t, session)
					spec.Exec = txs[i]
				}
				// The third insert is the items' second statement.
				held[i] = holdNth(t, session, "INSERT INTO jobs", 3)
				results[i], done[i] = insertBatchOn(ctx, session, spec)
				held[i].await(t, done[i])
			}
			held[0].let()
			held[1].let()

			// With transactions of the caller's, the one that landed holds the other up until it
			// is committed.
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i := range done {
				wg.Go(func() {
					errs[i] = <-done[i]
					if txs[i] != nil {
						assert.NoError(t, txs[i].Commit(ctx), "it is usable either way")
					}
				})
			}
			wg.Wait()
			landed, refused := 0, 1
			if errs[0] != nil {
				landed, refused = 1, 0
			}
			require.NoError(t, errs[landed])
			var collision *AlreadyEnqueuedError
			require.ErrorAs(t, errs[refused], &collision)
			assert.NotEmpty(t, collision.ExistingID)
			assert.EqualValues(t, defaultPostgresChunk+2, countRows(t, db, "jobs"))
			for _, i := range []int{0, defaultPostgresChunk} {
				assert.NotEmpty(t, results[refused].ExistingIDs[i], "both holders are named")
			}
		})
	}
}

// holdNth is holdBefore for the nth statement that starts with prefix.
func holdNth(t *testing.T, session *testDB, prefix string, n int32) *heldStatement {
	t.Helper()
	let := make(chan struct{})
	h := &heldStatement{reached: make(chan struct{}), let: sync.OnceFunc(func() { close(let) })}
	t.Cleanup(h.let)
	var seen atomic.Int32
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if len(query) < len(prefix) || query[:len(prefix)] != prefix || seen.Add(1) != n {
			return nil
		}
		close(h.reached)
		<-let
		return nil
	}})
	return h
}

// TestABatchEndsOnceBesideARunnerPostgres inserts batches while runners take their items as
// fast as they can. No item can end before what follows the batch is there to be found, so
// each batch is followed, and once.
func TestABatchEndsOnceBesideARunnerPostgres(t *testing.T) {
	t.Parallel()
	const batches = 60
	db := postgresOpener(t)
	ctx, stop := context.WithTimeout(t.Context(), time.Minute)
	defer stop()
	var followed sync.Map
	var ends atomic.Int32
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "leaf"})
	Register(reg, endedWorker{fn: func(ended EndedJob) {
		n, _ := followed.LoadOrStore(ended.JobID, new(atomic.Int32))
		n.(*atomic.Int32).Add(1)
		if ends.Add(1) == batches {
			stop()
		}
	}})
	hub := NewWakeups()
	runner := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Concurrency, c.Wakeups = 8, hub })
	ran := make(chan error, 1)
	go func() { ran <- runner.Run(ctx) }()

	client := NewClientWithOptions(db, ClientOpts{Wakeups: hub})
	ids := make([]string, batches)
	var wg sync.WaitGroup
	for worker := range 4 {
		wg.Go(func() {
			for i := worker; i < batches; i += 4 {
				res, err := InsertBatch(ctx, client, BatchSpec{Items: leaves(1 + i%3), OnEnd: []Continuation{next(EndSuccess, "after")}})
				assert.NoError(t, err)
				ids[i] = res.BatchID
			}
		})
	}
	wg.Wait()
	require.ErrorIs(t, <-ran, context.Canceled, "the last batch was followed, and stopped the runner")
	for _, id := range ids {
		n, ok := followed.Load(id)
		require.True(t, ok, "batch %s was followed", id)
		assert.EqualValues(t, 1, n.(*atomic.Int32).Load())
	}
	assert.EqualValues(t, batches, countRows(t, db, "jobs WHERE kind = 'after'"))
}

// endedWorker hands fn what a job of the kind after follows.
type endedWorker struct{ fn func(EndedJob) }

func (endedWorker) Kind() string { return "after" }

func (w endedWorker) Work(_ context.Context, job *Job[map[string]string]) (Result, error) {
	ended, _ := job.Ended()
	w.fn(ended)
	return Result{}, nil
}

// TestInsertBatchInAStricterTransactionPostgres inserts a batch in a caller's REPEATABLE READ
// transaction, which goes by a snapshot that a held key may be newer than.
func TestInsertBatchInAStricterTransactionPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, func(t *testing.T, open dbOpener) {
		t.Helper()
		db := open(t)
		ctx := t.Context()
		begin := func() *sql.Tx {
			tx, err := db.sql.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
			require.NoError(t, err)
			t.Cleanup(func() { _ = tx.Rollback() })
			_, err = tx.ExecContext(ctx, `SELECT count(*) FROM jobs`) // takes the snapshot
			require.NoError(t, err)
			return tx
		}
		tx := begin()
		res := mustInsertBatch(t, db, BatchSpec{
			Exec: WrapSQL(tx, WithDialect(DialectPostgres)), Items: leaves(2), UniqueKey: "k", OnEnd: []Continuation{next(EndSuccess, "after")},
		})
		require.NoError(t, tx.Commit())
		reg := NewRegistry()
		Register(reg, stampTestWorker{kind: "leaf"})
		Register(reg, stampTestWorker{kind: "after"})
		runCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		require.NoError(t, rwRunner(t, db, reg).RunUntilIdle(runCtx))
		assert.Len(t, followersOf(t, db, res.BatchID), 1)

		// A holder the snapshot sees is named. One that came after it fails the transaction, as
		// it does for Insert, and is named when the caller tries again.
		tx = begin()
		_, err := InsertBatch(ctx, NewClient(db), BatchSpec{Exec: WrapSQL(tx, WithDialect(DialectPostgres)), Items: leaves(1), UniqueKey: "k"})
		var held *AlreadyEnqueuedError
		require.ErrorAs(t, err, &held)
		assert.Equal(t, res.BatchID, held.ExistingID)
		require.NoError(t, tx.Rollback())

		tx = begin()
		later := mustInsertBatch(t, db, BatchSpec{Items: leaves(1), UniqueKey: "later"})
		_, err = InsertBatch(ctx, NewClient(db), BatchSpec{Exec: WrapSQL(tx, WithDialect(DialectPostgres)), Items: leaves(1), UniqueKey: "later"})
		assert.True(t, isSerializationFailure(err), "%v", err)
		require.NoError(t, tx.Rollback())
		_, err = InsertBatch(ctx, NewClient(db), BatchSpec{Items: leaves(1), UniqueKey: "later"})
		require.ErrorAs(t, err, &held)
		assert.Equal(t, later.BatchID, held.ExistingID)
	})
}
