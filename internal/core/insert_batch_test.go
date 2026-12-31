package core

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file insert batches: jobs, and what follows them all, in one call. The
// PostgreSQL mirror, with the races against a running runner and between two batches, is
// insert_batch_pg_test.go.

// leaves are n plain items of a batch, on the default queue.
func leaves(n int) []BatchItem {
	items := make([]BatchItem, n)
	for i := range items {
		items[i] = BatchItem{Kind: "leaf", Args: fmt.Appendf(nil, `{"n":%d}`, i)}
	}
	return items
}

// next is what follows the end on of a batch: a job of kind, with args of its own.
func next(on EndCondition, kind string) Continuation {
	return Continuation{On: on, Kind: kind, Args: map[string]string{"gallery": "summer"}}
}

// mustInsertBatch inserts spec through a plain client on db.
func mustInsertBatch(t testing.TB, db Executor, spec BatchSpec) BatchResult {
	t.Helper()
	res, err := InsertBatch(t.Context(), NewClient(db), spec)
	require.NoError(t, err)
	return res
}

// assertNoBatch checks that res is of a batch that a held key refused.
func assertNoBatch(t *testing.T, res BatchResult, n int) {
	t.Helper()
	assert.Empty(t, res.BatchID)
	assert.Equal(t, make([]string, n), res.IDs)
	assert.Zero(t, res.Inserted)
	assert.Zero(t, res.Skipped)
	assert.Zero(t, res.Chunks)
}

func TestInsertBatchRefusesACollision(t *testing.T) {
	t.Parallel()
	batchCollisionSuite(t, sqliteOpener)
}

func TestInsertBatchLandsOnceItsActiveKeyIsFree(t *testing.T) {
	t.Parallel()
	freedBatchKeySuite(t, sqliteOpener)
}

// freedBatchKeySuite has the holder of an item's active key end between the insert that met it
// and a read that asks who it is. Nobody is in the way of the batch any more, so it lands, on a
// pool and in a caller's transaction.
func freedBatchKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	// The holder ends on another connection. On SQLite nobody else can write while the batch's
	// transaction is open, so there it ends on that one, and again once it has rolled back.
	finish := func(ctx context.Context, conn Executor) error {
		_, err := conn.Exec(ctx, `UPDATE jobs SET state = 'cancelled' WHERE kind = 'holder'`)
		return err
	}
	pass := func(ctx context.Context, conn Executor) error {
		_, err := expireDue(ctx, conn, expiryScope{})
		return err
	}
	for name, tc := range map[string]struct {
		hold func(t *testing.T, db *testDB) string
		end  func(ctx context.Context, conn Executor) error
		from int // the first read before which it ends
		want JobState
	}{
		"a pass ends it":                       {hold: expiredHolder, end: pass, from: 1, want: StateExpired},
		"it finishes":                          {hold: keyHolderForGood, end: finish, from: 1, want: StateCancelled},
		"it finishes after the batch gave way": {hold: keyHolderForGood, end: finish, from: 2, want: StateCancelled},
	} {
		for _, onTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, in a transaction: %t", name, onTx), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				holder := tc.hold(t, db)
				session := db.session()
				reads := 0
				hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
					if !holderRead(query) {
						return nil
					}
					if reads++; reads < tc.from {
						return nil
					}
					if dialectOf(db) == DialectSQLite {
						return tc.end(ctx, stmtConn(ctx))
					}
					return tc.end(ctx, db)
				}})
				spec := BatchSpec{Items: leaves(3), OnEnd: []Continuation{next(EndAny, "after")}, UniqueKey: "batch"}
				spec.Items[1].Opts = InsertOpts{UniqueKey: "own", UniqueActiveKey: periodicActiveKey("report")}
				var tx TxExecutor
				if onTx {
					tx = beginTx(t, session)
					spec.Exec = tx
				}
				res, err := InsertBatch(t.Context(), NewClient(session), spec)
				require.NoError(t, err)
				if onTx {
					require.NoError(t, tx.Commit(t.Context()))
				}
				assert.Equal(t, 2, reads, "one in the batch's transaction, and one to find it free")
				assert.Equal(t, 3, res.Inserted)
				assert.Equal(t, make([]string, 3), res.ExistingIDs)
				assert.EqualValues(t, 3, countRows(t, db, "jobs WHERE parent_job_id = $1", res.BatchID))
				assert.EqualValues(t, 5, countRows(t, db, "jobs"), "the holder, the batch and its items, once")
				assert.Equal(t, string(tc.want), jobState(t, db, holder))
			})
		}
	}

	t.Run("it changes hands at each turn", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		session := db.session()
		begun, reads := 0, 0
		hookStatements(t, session, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
			switch {
			case query == "BEGIN":
				begun++
				keyHolderForGood(t, db)
			case holderRead(query):
				if reads++; reads%2 == 0 { // the batch has rolled back
					return finish(ctx, db)
				}
			}
			return nil
		}})
		items := leaves(3)
		items[1].Opts.UniqueActiveKey = periodicActiveKey("report")
		res, err := InsertBatch(t.Context(), NewClient(session), BatchSpec{Items: items})
		requireHolder(t, err, "", periodicActiveKey("report"))
		assertNoBatch(t, res, 3)
		assert.Equal(t, 1+maxKeyTurns, begun, "it doesn't go on for ever")
		assert.EqualValues(t, begun, countRows(t, db, "jobs"))
	})
}

// keyHolderForGood is keyHolder with a job that never expires.
func keyHolderForGood(t *testing.T, db *testDB) string {
	t.Helper()
	return keyHolder(t, db, nil)
}

func TestARefusedInsertBatchIsRefusedAtOnce(t *testing.T) {
	t.Parallel()
	refusedAtOnceSuite(t, sqliteOpener)
}

// refusedAtOnceSuite counts the statements of a batch that can't land: its transaction, and the
// read that names the holders. For an active key there is one more in the transaction, which
// asks whether the holder has expired.
func refusedAtOnceSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	_, err := Enqueue(t.Context(), c, "holder", nil, InsertOpts{UniqueKey: "unique", UniqueActiveKey: "active"})
	require.NoError(t, err)
	log := logBinds(t, db)
	for name, tc := range map[string]struct {
		key  string
		opts InsertOpts
		want []string
	}{
		"the batch's key":      {key: "unique", want: []string{"BEGIN", "INSERT", "ROLLBACK", "SELECT"}},
		"an item's unique key": {opts: InsertOpts{UniqueKey: "unique"}, want: []string{"BEGIN", "INSERT", "INSERT", "ROLLBACK", "SELECT"}},
		"an item's active key": {opts: InsertOpts{UniqueActiveKey: "active"}, want: []string{"BEGIN", "INSERT", "INSERT", "SELECT", "ROLLBACK", "SELECT"}},
	} {
		_, err := InsertBatch(t.Context(), c, BatchSpec{UniqueKey: tc.key, Items: []BatchItem{{Kind: "leaf", Opts: tc.opts}}})
		require.ErrorIs(t, err, ErrAlreadyEnqueued, name)
		assert.Equal(t, tc.want, verbsOf(log.take()), name)
	}
}

// batchCollisionSuite inserts batches of which a key is held, on a pool and in a caller's
// transaction, and checks that nothing lands, that every holder is named, and that the
// batch lands once the keys are free.
func batchCollisionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, tc := range []struct {
		name string
		key  string
		// unique and active are the held keys of items, by index, of n items.
		unique, active map[int]string
		n              int
		batchHeld      bool
		wantKey        string
	}{
		{name: "the batch's key", key: "batch", batchHeld: true, n: 3, wantKey: "batch"},
		{name: "an item's unique key", key: "batch", unique: map[int]string{1: "u1"}, n: 3, wantKey: "u1"},
		{name: "an item's active key", active: map[int]string{2: "a2"}, n: 3, wantKey: "a2"},
		{name: "several, in the first statement and the last", unique: map[int]string{7: "u7", 1100: "u1100"}, active: map[int]string{8: "a8"}, n: 1101, wantKey: "u7"},
		{name: "one in the last statement alone", unique: map[int]string{1100: "u1100"}, n: 1101, wantKey: "u1100"},
		{name: "the batch's and an item's", key: "batch", batchHeld: true, unique: map[int]string{0: "u0"}, n: 2, wantKey: "batch"},
	} {
		for _, onTx := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, in a transaction: %t", tc.name, onTx), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				ctx, c := t.Context(), NewClient(db)
				holders := map[string]string{}
				hold := func(key string, opts InsertOpts) {
					id, err := Enqueue(ctx, c, "holder", []byte(`{}`), opts)
					require.NoError(t, err)
					holders[key] = id
				}
				spec := BatchSpec{Items: leaves(tc.n), OnEnd: []Continuation{next(EndAny, "after")}, UniqueKey: tc.key}
				if tc.batchHeld {
					hold(tc.key, InsertOpts{UniqueKey: tc.key})
				}
				want := make([]string, tc.n)
				for i := range spec.Items {
					spec.Items[i].Opts.UniqueKey = fmt.Sprintf("free-%d", i)
					if key := tc.unique[i]; key != "" {
						spec.Items[i].Opts.UniqueKey = key
						hold(key, InsertOpts{UniqueKey: key})
						want[i] = holders[key]
					}
					if key := tc.active[i]; key != "" {
						spec.Items[i].Opts.UniqueActiveKey = key
						hold(key, InsertOpts{UniqueActiveKey: key})
						want[i] = holders[key]
					}
				}
				before := countRows(t, db, "jobs")

				var tx TxExecutor
				if onTx {
					tx = beginTx(t, db)
					spec.Exec = tx
				}
				res, err := InsertBatch(ctx, c, spec)
				var held *AlreadyEnqueuedError
				require.ErrorAs(t, err, &held)
				require.ErrorIs(t, err, ErrAlreadyEnqueued)
				assert.Equal(t, AlreadyEnqueuedError{ExistingID: holders[tc.wantKey], Key: tc.wantKey}, *held)
				assertNoBatch(t, res, tc.n)
				assert.Equal(t, want, res.ExistingIDs, "the holder of every item's key")
				if onTx {
					// The transaction goes on, and commits what it does next.
					_, err := Enqueue(ctx, c, "beside", []byte(`{}`), InsertOpts{Exec: tx})
					require.NoError(t, err)
					require.NoError(t, tx.Commit(ctx))
					assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE kind = 'beside'"))
					mustExec(t, db, `DELETE FROM jobs WHERE kind = 'beside'`)
				}
				assert.Equal(t, before, countRows(t, db, "jobs"), "nothing was inserted")

				for _, id := range holders {
					require.NoError(t, CancelJob(ctx, db, id))
					require.NoError(t, DeleteJob(ctx, db, id))
				}
				spec.Exec = nil
				landed := mustInsertBatch(t, db, spec)
				assert.Equal(t, tc.n, landed.Inserted)
				_, err = InsertBatch(ctx, c, spec)
				require.ErrorIs(t, err, ErrAlreadyEnqueued, "the batch holds its keys now")
			})
		}
	}

	t.Run("the holder of a unique key is deleted since", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		holder, err := Enqueue(ctx, NewClient(db), "holder", []byte(`{}`), InsertOpts{UniqueKey: "u1"})
		require.NoError(t, err)
		// The holder goes between the insert that met it and the read that looks for it.
		hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
			if !holderRead(query) {
				return nil
			}
			_, err := stmtConn(ctx).Exec(ctx, `DELETE FROM jobs WHERE id = $1`, holder)
			return err
		}})
		items := leaves(3)
		items[1].Opts.UniqueKey = "u1"
		res, err := InsertBatch(ctx, NewClient(db), BatchSpec{Items: items})
		requireHolder(t, err, "", "u1")
		assertNoBatch(t, res, 3)
		assert.Equal(t, make([]string, 3), res.ExistingIDs)
	})

	for name, tc := range map[string]struct {
		keys  [3]InsertOpts
		key   string
		field string
		text  string
	}{
		"two items share a unique key": {
			keys: [3]InsertOpts{{UniqueKey: "same"}, {}, {UniqueKey: "same"}}, field: "unique_key", text: "item 2: flywheel: unique_key is item 0's too",
		},
		"two items share an active key": {
			keys: [3]InsertOpts{{}, {UniqueActiveKey: "same"}, {UniqueActiveKey: "same"}}, field: "unique_active_key", text: "item 2: flywheel: unique_active_key is item 1's too",
		},
		"an item has the batch's key": {
			keys: [3]InsertOpts{{}, {UniqueKey: "same"}}, key: "same", field: "unique_key", text: "item 1: flywheel: unique_key is the batch's too",
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			items := leaves(3)
			for i := range items {
				items[i].Opts = tc.keys[i]
			}
			log := logBinds(t, db)
			res, err := InsertBatch(t.Context(), NewClient(db), BatchSpec{Items: items, UniqueKey: tc.key})
			assertInvalid(t, err, tc.field)
			assert.Contains(t, err.Error(), tc.text)
			assert.Zero(t, res)
			assert.Empty(t, log.take(), "nothing was sent")
		})
	}

	t.Run("one text as a unique key and as an active key are two keys", func(t *testing.T) {
		t.Parallel()
		items := leaves(2)
		items[0].Opts.UniqueKey, items[1].Opts.UniqueActiveKey = "same", "same"
		assert.Equal(t, 2, mustInsertBatch(t, open(t), BatchSpec{Items: items}).Inserted)
	})
}

func TestInsertBatchRollsBackWithTheCaller(t *testing.T) {
	t.Parallel()
	batchInACallersTransactionSuite(t, sqliteOpener)
}

// batchInACallersTransactionSuite writes batches beside a host's own row.
func batchInACallersTransactionSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, commit := range []bool{true, false} {
		t.Run(fmt.Sprintf("committed: %t", commit), func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := t.Context()
			mustExec(t, db, `CREATE TABLE galleries (name text)`)
			tx := beginTx(t, db)
			mustExec(t, tx, `INSERT INTO galleries VALUES ('summer')`)
			res := mustInsertBatch(t, db, BatchSpec{Exec: tx, Items: leaves(3), OnEnd: []Continuation{next(EndAny, "after")}})
			assert.EqualValues(t, 4, countRows(t, tx, "jobs"), "the transaction sees them")
			end, want := tx.Rollback, int64(0)
			if commit {
				end, want = tx.Commit, 1
			}
			require.NoError(t, end(ctx))
			assert.Equal(t, want, countRows(t, db, "galleries"))
			assert.Equal(t, want, countRows(t, db, "jobs WHERE id = $1", res.BatchID))
			assert.Equal(t, 3*want, countRows(t, db, "jobs WHERE parent_job_id = $1", res.BatchID))
		})
	}

	t.Run("a batch takes more items from the same transaction", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		tx := beginTx(t, db)
		res := mustInsertBatch(t, db, BatchSpec{Exec: tx, Items: leaves(1), OnEnd: []Continuation{next(EndAny, "after")}})
		more := leaves(2)
		for i := range more {
			more[i].Opts.Parent = &res.BatchID
		}
		_, err := InsertMany(ctx, NewClient(db), more, BatchOpts{Exec: tx})
		require.NoError(t, err)
		require.NoError(t, tx.Commit(ctx))
		for i, id := range liveChildren(t, db, res.BatchID) {
			assert.Empty(t, followersOf(t, db, res.BatchID), "after %d of 3", i)
			require.NoError(t, CancelJob(ctx, db, id))
		}
		assert.Len(t, followersOf(t, db, res.BatchID), 1)
	})

	t.Run("a statement that fails leaves the transaction usable", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		broken := &staticErr{"the insert broke"}
		var sent atomic.Int32
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if strings.HasPrefix(query, "INSERT INTO jobs") && sent.Add(1) == 3 { // the second statement of the items
				return broken
			}
			return nil
		}})
		tx := beginTx(t, db)
		res, err := InsertBatch(ctx, NewClient(db), BatchSpec{Exec: tx, Items: leaves(1101)})
		require.ErrorIs(t, err, broken)
		assert.Contains(t, err.Error(), "jobs: insert batch: ")
		assert.Zero(t, res)
		assert.Zero(t, countRows(t, tx, "jobs"))
		mustInsertBatch(t, db, BatchSpec{Exec: tx, Items: leaves(1)})
		require.NoError(t, tx.Commit(ctx))
		assert.EqualValues(t, 2, countRows(t, db, "jobs"))
	})

	t.Run("its queues are woken once it is committed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		hub := NewWakeups()
		mail, never := hub.subscribe([]string{"mail"}), hub.subscribe([]string{"batches", "later"})
		t.Cleanup(mail.cancel)
		t.Cleanup(never.cancel)
		ch, quiet := mail.channel(), never.channel()
		var early atomic.Bool
		hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
			if query == "COMMIT" && woken(ch) {
				early.Store(true)
			}
			return nil
		}})
		items := leaves(2)
		items[0].Opts.Queue = "mail"
		items[1].Opts = InsertOpts{Queue: "later", ScheduleAt: new(time.Now().Add(time.Hour))}
		_, err := InsertBatch(t.Context(), NewClientWithOptions(db, ClientOpts{Wakeups: hub}), BatchSpec{Items: items, Queue: "batches"})
		require.NoError(t, err)
		assert.False(t, early.Load(), "nobody can see it before")
		assert.True(t, woken(ch))
		assert.False(t, woken(quiet), "the batch's own row is no work, and one item is due later")
	})
}

func TestInsertBatchRefusesWhatCannotRun(t *testing.T) {
	t.Parallel()
	batchLimitsSuite(t, sqliteOpener)
}

// batchLimitsSuite inserts batches that break one rule each, and checks that each is refused
// by name before anything is written.
func batchLimitsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := logBinds(t, db)
	long := strings.Repeat("q", maxRoutingBytes+1)
	tags := make([]string, MaxTags+1)
	for i := range tags {
		tags[i] = fmt.Sprintf("tag-%d", i)
	}
	big := map[string]any{"note": strings.Repeat("x", MaxMetadataBytes)}
	parent := ids.NewID()
	item := func(kind string, opts InsertOpts) []BatchItem {
		return append(leaves(1), BatchItem{Kind: kind, Args: []byte(`{}`), Opts: opts})
	}
	after := func(list ...Continuation) BatchSpec { return BatchSpec{Items: leaves(1), OnEnd: list} }
	noArgs := next(EndSuccess, "after")
	noArgs.Args = nil
	for name, tc := range map[string]struct {
		spec  BatchSpec
		field string
		text  string
	}{
		"no items":                      {BatchSpec{}, "items", "is empty"},
		"too many items":                {BatchSpec{Items: leaves(MaxBatchItems + 1)}, "items", "has more than 10000 entries"},
		"an item with a parent":         {BatchSpec{Items: item("leaf", InsertOpts{Parent: &parent})}, "Parent", "item 1: "},
		"an item with an executor":      {BatchSpec{Items: item("leaf", InsertOpts{Exec: db})}, "Exec", "set BatchSpec.Exec"},
		"an item without a kind":        {BatchSpec{Items: item("", InsertOpts{})}, "kind", "item 1: "},
		"an item of a reserved kind":    {BatchSpec{Items: item(BatchKind, InsertOpts{})}, "kind", "item 1: "},
		"an item with too many tags":    {BatchSpec{Items: item("leaf", InsertOpts{Tags: tags})}, "tags", "item 1: "},
		"an item with a large metadata": {BatchSpec{Items: item("leaf", InsertOpts{Metadata: big})}, "metadata", "item 1: "},
		"an item with a bad list":       {BatchSpec{Items: item("leaf", InsertOpts{OnEnd: []Continuation{{Kind: "after"}}})}, "on_end", "item 1: "},
		"too many tags":                 {BatchSpec{Items: leaves(1), Tags: tags}, "tags", "jobs: insert batch: flywheel: tags"},
		"a large metadata":              {BatchSpec{Items: leaves(1), Metadata: big}, "metadata", "jobs: insert batch: flywheel: metadata"},
		"a long queue":                  {BatchSpec{Items: leaves(1), Queue: long}, "queue", "is longer than 512 bytes"},
		"a queue that can't be stored":  {BatchSpec{Items: leaves(1), Queue: "a\x00b"}, "queue", "holds a NUL"},
		"too many continuations":        {after(slices.Repeat([]Continuation{next(EndAny, "after")}, MaxContinuations+1)...), "on_end", "has more than 4 entries"},
		"a continuation without On":     {after(next(EndAny, "after"), next("", "after")), "on_end", "entry 1 has"},
		"a continuation without a kind": {after(next(EndAny, "")), "on_end", "entry 0 names no Kind"},
		"a continuation of a batch":     {after(next(EndAny, BatchKind)), "on_end", "entry 0 has a Kind that begins with"},
		"a continuation without args":   {after(next(EndAny, "after"), noArgs), "on_end", "entry 1 has no Args"},
	} {
		res, err := InsertBatch(t.Context(), NewClient(db), tc.spec)
		assertInvalid(t, err, tc.field)
		assert.Contains(t, err.Error(), tc.text, name)
		assert.Zero(t, res, name)
	}

	hooked := NewClientWithOptions(db, ClientOpts{InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
		if in.Kind == "stamped" || in.Queue == "stamped" {
			return big
		}
		return nil
	}})
	for name, spec := range map[string]BatchSpec{
		"item 1: ": {Items: item("stamped", InsertOpts{})}, "jobs: insert batch: flywheel: ": {Items: leaves(1), Queue: "stamped"},
	} {
		_, err := InsertBatch(t.Context(), hooked, spec)
		assertInvalid(t, err, "metadata")
		assert.Contains(t, err.Error(), name, "what a hook adds is bounded as for an insert")
	}
	assert.Empty(t, log.take(), "nothing was sent")

	_, err := InsertBatch(t.Context(), NewClient(nil), BatchSpec{Items: leaves(1)})
	require.ErrorIs(t, err, errClientWithoutDB)
	// A typed nil is an args value: the worker gets null, as it would from an insert.
	noList := next(EndAny, "after")
	noList.Args = (*struct{})(nil)
	mustInsertBatch(t, db, after(noList))
}

func TestInsertBatchTakesTenThousandItems(t *testing.T) {
	t.Parallel()
	largestBatchSuite(t, sqliteOpener)
}

// largestBatchSuite inserts a batch of MaxBatchItems items, and counts what it sent.
func largestBatchSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := logBinds(t, db)
	res := mustInsertBatch(t, db, BatchSpec{Items: leaves(MaxBatchItems), OnEnd: []Continuation{next(EndAny, "after")}})
	chunks := MaxBatchItems / chunkSizeFor(dialectOf(db), 0)
	sent := queriesOf(log.take())
	assert.Len(t, sent, chunks+3, "BEGIN, the batch's own row, the items in chunks, and COMMIT")
	assert.Equal(t, "BEGIN", sent[0])
	assert.Equal(t, "COMMIT", sent[len(sent)-1])
	assert.Equal(t, chunks, res.Chunks)
	assert.Equal(t, MaxBatchItems, res.Inserted)
	assert.Equal(t, make([]string, MaxBatchItems), res.ExistingIDs)

	args := map[string]string{}
	var id, stored string
	require.NoError(t, scanEach(t.Context(), db, []any{&id, &stored}, func() { args[id] = stored },
		`SELECT id, args FROM jobs WHERE parent_job_id = $1`, res.BatchID))
	require.Len(t, args, MaxBatchItems)
	for i, id := range res.IDs {
		require.JSONEq(t, fmt.Sprintf(`{"n":%d}`, i), args[id], "the ids are in the items' order")
	}
	progress, err := Progress(t.Context(), db, res.BatchID)
	require.NoError(t, err)
	assert.Equal(t, MaxBatchItems, progress.Pending)
}

// TestInsertBatchReadsTheClockOnceItHasTheFile inserts a batch while another transaction has
// the SQLite file. The batch is as old as its commit, not as its wait.
func TestInsertBatchReadsTheClockOnceItHasTheFile(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	began := make(chan struct{})
	var once sync.Once
	session := db.session()
	hookStatements(t, session, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if query == "BEGIN" {
			once.Do(func() { close(began) })
		}
		return nil
	}})
	writer := beginTx(t, db)
	mustExec(t, writer, `UPDATE jobs SET priority = 1`)
	inserted := make(chan error, 1)
	var res BatchResult
	go func() {
		var err error
		res, err = InsertBatch(t.Context(), NewClient(session), BatchSpec{Items: leaves(1)})
		inserted <- err
	}()
	<-began
	time.Sleep(20 * time.Millisecond)
	freed := time.Now()
	require.NoError(t, writer.Rollback(t.Context()))
	require.NoError(t, <-inserted)
	for _, id := range []string{res.BatchID, res.IDs[0]} {
		job := unscopedJob(t, db, id)
		assert.False(t, job.CreatedAt.Before(freed.Truncate(time.Microsecond)), "%v is before %v", job.CreatedAt, freed)
	}
}

// routedWorker is a worker of a kind that declares defaults and a list of its own.
type routedWorker struct {
	stampTestWorker

	defaults InsertOpts
}

func (w routedWorker) Defaults() InsertOpts { return w.defaults }

func TestInsertBatchStampsItsRows(t *testing.T) {
	t.Parallel()
	batchRowsSuite(t, sqliteOpener)
}

// batchRowsSuite checks what a batch writes: its own row, its items with their kind's
// defaults and list, and the routing of what follows it.
func batchRowsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	reg := NewRegistry()
	Register(reg, routedWorker{stampTestWorker{kind: "resize"}, InsertOpts{
		Queue: "images", Priority: 7, MaxAttempts: 3, Tags: []string{"image"},
		OnEnd: []Continuation{{On: EndFailure, Kind: "alert", Args: struct{}{}}},
	}})
	Register(reg, routedWorker{stampTestWorker{kind: "publish"}, InsertOpts{Queue: "publishing"}})
	Register(reg, stampTestWorker{kind: "alert"})
	var seen []InsertInfo
	client := NewClientWithOptions(db, ClientOpts{Registry: reg, InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
		seen = append(seen, in)
		return map[string]any{"by": "hook"}
	}})
	ctx := ctxutil.WithRequestID(t.Context(), "req-1")
	res, err := InsertBatch(ctx, client, BatchSpec{
		Items: []BatchItem{
			{Kind: "resize", Args: []byte(`{"n":1}`)},
			{Kind: "resize", Args: []byte(`{"n":2}`), Opts: InsertOpts{Queue: "big", Tags: []string{"own"}, OnEnd: []Continuation{after(EndSuccess)}}},
		},
		OnEnd: []Continuation{
			next(EndAny, "publish"), next(EndAny, "tell"), {On: EndAny, Kind: "publish", Args: struct{}{}, Queue: "own"},
		},
		Queue: "galleries", UniqueKey: "gallery-1", Tags: []string{"gallery", "gallery"}, Metadata: map[string]any{"tenant": "acme"},
	})
	require.NoError(t, err)

	assert.Equal(t, []InsertInfo{
		{Kind: BatchKind, Queue: "galleries", Source: InsertSourceClient},
		{Kind: "resize", Queue: "images", Source: InsertSourceClient, ParentJobID: res.BatchID},
		{Kind: "resize", Queue: "big", Source: InsertSourceClient, ParentJobID: res.BatchID},
	}, seen, "the hook runs for the batch and for each item")

	row := unscopedJob(t, db, res.BatchID)
	assert.Equal(t, "flywheel:batch", row.Kind)
	assert.Equal(t, string(StateSucceeded), row.State)
	assert.Equal(t, "galleries", row.Queue)
	assert.Zero(t, row.Attempt)
	assert.Equal(t, "gallery-1", deref(row.UniqueKey))
	assert.Nil(t, row.ParentJobID)
	assert.Empty(t, row.OnEnd)
	assert.JSONEq(t, `["gallery"]`, string(row.Tags))
	assert.JSONEq(t, `{"by":"hook","request_id":"req-1","tenant":"acme"}`, string(row.Metadata))
	require.NotNil(t, row.FinalizedAt)
	for _, at := range []time.Time{row.UpdatedAt, row.ScheduledAt, *row.FinalizedAt} {
		assert.True(t, row.CreatedAt.Equal(at), "it is one moment: %v and %v", row.CreatedAt, at)
	}

	first, second := loadJob(t, db, res.IDs[0]), loadJob(t, db, res.IDs[1])
	for _, item := range []jobRow{first, second} {
		assert.Equal(t, res.BatchID, deref(item.ParentJobID))
		assert.Equal(t, string(StateAvailable), item.State)
		assert.True(t, item.CreatedAt.Equal(row.CreatedAt), "a batch has one time")
		assert.JSONEq(t, `{"by":"hook","request_id":"req-1"}`, string(item.Metadata), "it takes nothing of the batch's own")
		list, err := onEndOf(item.OnEnd)
		require.NoError(t, err)
		require.Len(t, list.Kind, 1)
		assert.Equal(t, "alert", list.Kind[0].Kind, "what the kind declares")
	}
	assert.Equal(t, routing{Queue: "images", Priority: 7, MaxAttempts: 3, Tags: []string{"image"}}, routingOfRow(first))
	assert.Equal(t, routing{Queue: "big", Priority: 7, MaxAttempts: 3, Tags: []string{"own"}}, routingOfRow(second))
	list, err := onEndOf(second.OnEnd)
	require.NoError(t, err)
	require.Len(t, list.Own, 1)

	for _, id := range res.IDs {
		require.NoError(t, CancelJob(t.Context(), db, id))
	}
	queues := map[string][]string{}
	for _, f := range followersOf(t, db, res.BatchID) {
		queues[f.Kind] = append(queues[f.Kind], f.Queue)
		assert.Equal(t, defaultPriority, f.Priority)
		assert.Equal(t, "req-1", ctxutil.RequestIDFromMetadata(f.Metadata), "it carries the batch's request id")
	}
	assert.ElementsMatch(t, []string{"publishing", "own"}, queues["publish"], "an entry's own queue, then its kind's")
	assert.Equal(t, []string{"galleries"}, queues["tell"], "then the batch's")

	plain := mustInsertBatch(t, db, BatchSpec{Items: leaves(1), OnEnd: []Continuation{next(EndAny, "tell")}})
	require.NoError(t, CancelJob(t.Context(), db, plain.IDs[0]))
	assert.Equal(t, "default", followersOf(t, db, plain.BatchID)[0].Queue, "and then the runtime's")
}

// batchLife is the workers of a batch's whole life, and what they were given.
type batchLife struct {
	mu     sync.Mutex
	broken atomic.Bool
	ended  map[string][]EndedJob
	args   map[string][]string
}

// newBatchLife registers resize, whose second item fails while the life is broken, and
// publish and alert, which keep what they follow.
func newBatchLife(reg *Registry) *batchLife {
	life := &batchLife{ended: map[string][]EndedJob{}, args: map[string][]string{}}
	life.broken.Store(true)
	Register(reg, stampTestWorker{kind: "resize", fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
		if strings.Contains(string(job.Args), "1") && life.broken.Load() {
			return Result{}, Permanent(&staticErr{"it isn't an image"})
		}
		return Result{Output: json.RawMessage(`{"resized":true}`)}, nil
	}})
	for _, kind := range []string{"publish", "alert"} {
		Register(reg, stampTestWorker{kind: kind, fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
			ended, ok := job.Ended()
			if !ok || job.ParentJobID != nil {
				return Result{}, Permanent(&staticErr{"it doesn't find what it follows"})
			}
			life.mu.Lock()
			defer life.mu.Unlock()
			life.ended[kind] = append(life.ended[kind], ended)
			life.args[kind] = append(life.args[kind], string(job.Args))
			return Result{}, nil
		}})
	}
	return life
}

func TestBatchWholeLife(t *testing.T) {
	t.Parallel()
	batchLifeSuite(t, sqliteOpener)
}

// batchLifeSuite inserts a batch beside a host's row, runs it with an item that fails, and
// replays that item: the failure is followed first, and the success then.
func batchLifeSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := t.Context()
	mustExec(t, db, `CREATE TABLE galleries (name text, batch text)`)
	tx := beginTx(t, db)
	items := leaves(3)
	for i := range items {
		items[i].Kind = "resize"
	}
	res := mustInsertBatch(t, db, BatchSpec{
		Exec: tx, Items: items, OnEnd: []Continuation{next(EndSuccess, "publish"), next(EndFailure, "alert")},
	})
	mustExec(t, tx, `INSERT INTO galleries VALUES ('summer', $1)`, res.BatchID)
	require.NoError(t, tx.Commit(ctx))

	reg := NewRegistry()
	life := newBatchLife(reg)
	runner := rwRunner(t, db, reg)
	run := func() {
		runCtx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		require.NoError(t, runner.RunUntilIdle(runCtx))
	}
	run()
	assert.Empty(t, life.ended["publish"])
	require.Len(t, life.ended["alert"], 1)
	alerted := life.ended["alert"][0]
	assert.Empty(t, alerted.Error, "the batch itself has not failed: Children tells")
	row := unscopedJob(t, db, res.BatchID)
	assert.True(t, alerted.EndedAt.Equal(*row.FinalizedAt), "a batch's own row ended when it was inserted")
	want := EndedJob{
		JobID: res.BatchID, Kind: BatchKind, Queue: "default", State: StateSucceeded, Reason: ReasonSucceeded,
		Children: map[JobState]int{StateSucceeded: 2, StateDiscarded: 1}, EndedAt: alerted.EndedAt,
		ends: 1, chain: []string{BatchKind},
	}
	assert.Equal(t, want, alerted)
	assert.JSONEq(t, `{"gallery":"summer"}`, life.args["alert"][0])
	still, err := alerted.StillEnded(ctx, db)
	require.NoError(t, err)
	assert.True(t, still)

	life.broken.Store(false)
	replayed, err := ReplayByParent(ctx, db, res.BatchID, ReplayOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, replayed.Changed)
	assert.EqualValues(t, 2, replayed.SkippedTerminal)
	still, err = alerted.StillEnded(ctx, db)
	require.NoError(t, err)
	assert.False(t, still, "an item of it is live again")
	run()
	require.Len(t, life.ended["alert"], 1, "the failure is followed once")
	require.Len(t, life.ended["publish"], 1)
	want.Children, want.ends = map[JobState]int{StateSucceeded: 3}, 2
	assert.Equal(t, want, life.ended["publish"][0])
	still, err = life.ended["publish"][0].StillEnded(ctx, db)
	require.NoError(t, err)
	assert.True(t, still)
	still, err = alerted.StillEnded(ctx, db)
	require.NoError(t, err)
	assert.False(t, still, "the batch has ended again since")

	outputs, err := ChildOutputs(ctx, db, res.BatchID, ListRunsParams{})
	require.NoError(t, err)
	assert.Len(t, outputs, 3)
	assert.Equal(t, row.FinalizedAt, unscopedJob(t, db, res.BatchID).FinalizedAt)
}

func TestBatchRowCannotBeRetried(t *testing.T) {
	t.Parallel()
	batchRetrySuite(t, sqliteOpener)
}

// batchRetrySuite tries every way to put a batch's own row back to work.
func batchRetrySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := t.Context()
	res := mustInsertBatch(t, db, BatchSpec{Items: leaves(1), OnEnd: []Continuation{next(EndAny, "after")}})
	done := seedCtl(t, db, ctlJob{state: StateSucceeded, attempt: 1})
	before := jobColumns(t, db, res.BatchID)
	for _, opts := range []RetryOpts{
		{}, {Force: true}, {Force: true, AllowRunning: true, ResetAttempts: true, Budget: 3}, {Force: true, IfState: StateSucceeded},
	} {
		assert.Equal(t, ErrJobTerminal, RetryJobWithOptions(ctx, db, res.BatchID, opts), "%+v", opts)
	}

	for _, dry := range []bool{true, false} {
		for name, spec := range map[string]BulkSpec{
			"by id": {IDs: []string{res.BatchID}}, "by kind": {Query: JobQuery{Kinds: []string{BatchKind}}},
		} {
			spec.Action, spec.Retry, spec.DryRun = BulkRetry, RetryOpts{Force: true}, dry
			bulk, err := BulkJobs(ctx, db, spec)
			require.NoError(t, err)
			assert.Zero(t, bulk.Changed, name)
			assert.Equal(t, map[BulkSkipReason]int64{BulkSkipTerminal: 1}, bulk.Skipped, name)
		}
	}

	for name, opts := range map[string]ReplayOpts{
		"by kind": {Kinds: []string{BatchKind}},
		// The window has both of them.
		"by time": {FailedSince: ctlNow.Add(-24 * time.Hour), Stagger: time.Second},
	} {
		opts.Force, opts.States = true, []JobState{StateSucceeded}
		replayed, err := Replay(ctx, db, opts)
		require.NoError(t, err)
		assert.EqualValues(t, 1, replayed.SkippedTerminal, name)
		if name == "by time" {
			assert.EqualValues(t, 1, replayed.Changed, "the job beside it is replayed")
		} else {
			assert.Zero(t, replayed.Changed)
		}
	}
	assert.Equal(t, string(StateAvailable), jobState(t, db, done))
	assert.Equal(t, before, jobColumns(t, db, res.BatchID), "nothing touched it")
	assert.Empty(t, auditRows(t, db, res.BatchID))
}

func TestBatchRowIsNoWork(t *testing.T) {
	t.Parallel()
	batchIsNoWorkSuite(t, sqliteOpener)
}

// batchIsNoWorkSuite runs a batch and looks for its own row where work shows.
func batchIsNoWorkSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := t.Context()
	from := time.Now().Add(-time.Hour)
	res := mustInsertBatch(t, db, BatchSpec{Items: leaves(2), Queue: "batches"})
	depths, err := QueueDepths(ctx, db)
	require.NoError(t, err)
	require.Len(t, depths, 1)
	assert.Equal(t, "default", depths[0].Queue)
	assert.EqualValues(t, 2, depths[0].Ready)
	active, err := CountActiveJobs(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, 2, active)

	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "leaf"})
	runner := rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues = []string{"default", "batches"} })
	require.ErrorContains(t, WhyNotClaimed(ctx, runner, res.BatchID), "is already succeeded")
	runCtx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, runner.RunUntilIdle(runCtx))
	assert.Zero(t, countRows(t, db, "job_runs WHERE job_id = $1", res.BatchID), "it has no run")
	feed, err := RecentRunFinishes(ctx, db, RecentRunFinishesParams{})
	require.NoError(t, err)
	assert.Len(t, feed.Finishes, 2, "the items' alone")

	window := StatsParams{From: from, To: time.Now().Add(time.Hour)}
	stats, err := Stats(ctx, db, window)
	require.NoError(t, err)
	require.Len(t, stats.Kinds, 1)
	assert.Equal(t, "leaf", stats.Kinds[0].Kind)
	assert.EqualValues(t, 2, stats.Total.Enqueued, "a batch of two is two jobs that arrived")
	window.Kind = BatchKind
	stats, err = Stats(ctx, db, window)
	require.NoError(t, err)
	assert.Empty(t, stats.Kinds)

	// As a row it is a succeeded job, found as any other.
	overview, err := Overview(ctx, db, OverviewParams{})
	require.NoError(t, err)
	assert.Equal(t, map[string]int{string(StateSucceeded): 3}, overview.CountsByState)
	page, err := QueryJobs(ctx, db, JobQuery{Kinds: []string{BatchKind}})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, res.BatchID, page.Items[0].ID)
	view, err := WaitForJob(ctx, db, res.BatchID)
	require.NoError(t, err)
	assert.Equal(t, string(StateSucceeded), view.State)
}

// assertBatchRemovable is assertAllRemovable for a batch's own row and the finished jobs in
// ids, every one there is: a retention pass takes those, and the next one the row.
func assertBatchRemovable(t *testing.T, db Executor, pruned bool, batchID string, ids ...string) {
	t.Helper()
	if !pruned {
		assertRemovable(t, db, append([]string{batchID}, ids...)...)
		return
	}
	assertAllRemovable(t, db, true, ids...)
	assertAllRemovable(t, db, true, batchID)
}

func TestBatchRowTakesTheControls(t *testing.T) {
	t.Parallel()
	batchControlsSuite(t, sqliteOpener)
}

// batchControlsSuite runs each read and control of a parent on a batch.
func batchControlsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	t.Run("while its items are live", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		res := mustInsertBatch(t, db, BatchSpec{Items: leaves(3), OnEnd: []Continuation{next(EndSuccess, "publish"), next(EndFailure, "alert")}})
		view, err := WaitForJob(ctx, db, res.BatchID)
		require.NoError(t, err, "it returns at once, though no item has run")
		assert.Equal(t, string(StateSucceeded), view.State)
		for name, err := range map[string]error{
			"pause": PauseJob(ctx, db, res.BatchID), "resume": ResumeJob(ctx, db, res.BatchID), "cancel": CancelJob(ctx, db, res.BatchID),
			"reschedule": RescheduleJob(ctx, db, res.BatchID, time.Now()), "priority": SetJobPriority(ctx, db, res.BatchID, 1),
		} {
			assert.Equal(t, ErrJobTerminal, err, name)
		}
		assertKept(t, db, res.BatchID)

		progress, err := Progress(ctx, db, res.BatchID)
		require.NoError(t, err)
		assert.Equal(t, StateSucceeded, progress.ParentState)
		assert.Equal(t, 3, progress.Pending)
		many, err := ProgressMany(ctx, db, []string{res.BatchID})
		require.NoError(t, err)
		assert.Equal(t, 3, many[res.BatchID].Total)
		detail, err := GetJob(ctx, db, res.BatchID)
		require.NoError(t, err)
		assert.Len(t, detail.OnChildrenEnd, 2)
		assert.Nil(t, detail.LatestRun)

		paused, err := PauseByParent(ctx, db, res.BatchID, ScopeOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 3, paused.Changed)
		resumed, err := ResumeByParent(ctx, db, res.BatchID, ScopeOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 3, resumed.Changed)
		cancelled, err := CancelByParent(ctx, db, res.BatchID, ScopeOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 3, cancelled.Changed)
		followers := followersOf(t, db, res.BatchID)
		require.Len(t, followers, 1, "a cancel is no success")
		assert.Equal(t, "alert", followers[0].Kind)

		children, err := ListChildren(ctx, db, res.BatchID, ListChildrenParams{})
		require.NoError(t, err)
		assert.Len(t, children.Items, 3)
		tree, err := JobTree(ctx, db, res.BatchID, JobTreeParams{})
		require.NoError(t, err)
		assert.Equal(t, BatchKind, tree.Root.Kind)
		assert.EqualValues(t, 3, tree.Root.ChildCount)
		assert.Len(t, tree.Root.Children, 3)
		require.Len(t, tree.Root.Continuations, 1)
		assert.Equal(t, "alert", tree.Root.Continuations[0].Kind)
	})

	eitherWay(t, "once it has ended", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx := t.Context()
		res := mustInsertBatch(t, db, BatchSpec{Items: leaves(1), OnEnd: []Continuation{next(EndAny, "after")}, UniqueKey: "once"})
		require.NoError(t, CancelJob(ctx, db, res.IDs[0]))
		join := followersOf(t, db, res.BatchID)[0].ID
		assertKept(t, db, res.BatchID, res.IDs[0])
		require.NoError(t, CancelJob(ctx, db, join))
		assertBatchRemovable(t, db, pruned, res.BatchID, res.IDs[0], join)
		mustInsertBatch(t, db, BatchSpec{Items: leaves(1), UniqueKey: "once"})
	})

	// The row holds the batch's key, and its state is what Progress reports of the parent.
	eitherWay(t, "without a list, its own row stays while an item is live", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx := t.Context()
		res := mustInsertBatch(t, db, BatchSpec{Items: leaves(2), UniqueKey: "once"})
		assert.Empty(t, unscopedJob(t, db, res.BatchID).OnChildrenEnd)
		assertKept(t, db, res.BatchID)
		require.NoError(t, CancelJob(ctx, db, res.IDs[0]))
		assertRemovable(t, db, res.IDs[0]) // nothing will read it
		assertKept(t, db, res.BatchID)
		progress, err := Progress(ctx, db, res.BatchID)
		require.NoError(t, err)
		assert.Equal(t, StateSucceeded, progress.ParentState)
		_, err = InsertBatch(ctx, NewClient(db), BatchSpec{Items: leaves(1), UniqueKey: "once"})
		require.ErrorIs(t, err, ErrAlreadyEnqueued)

		cancelled, err := CancelByParent(ctx, db, res.BatchID, ScopeOpts{})
		require.NoError(t, err)
		assert.EqualValues(t, 1, cancelled.Changed)
		assert.EqualValues(t, 2, countRows(t, db, "jobs"), "nothing followed")
		assertBatchRemovable(t, db, pruned, res.BatchID, res.IDs[1])
	})

	// The row is as old as the insert, and an item as its own end. Were the row to go first, a
	// replay of the items that failed would be followed by nothing.
	t.Run("in retention its own row outlives its items", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		res := mustInsertBatch(t, db, BatchSpec{Items: leaves(2), OnEnd: []Continuation{next(EndFailure, "alert")}, UniqueKey: "once"})
		require.NoError(t, CancelJob(ctx, db, res.IDs[0]))
		require.NoError(t, CancelJob(ctx, db, res.IDs[1]))
		require.NoError(t, CancelJob(ctx, db, followersOf(t, db, res.BatchID)[0].ID))

		// Only the row is past its age.
		later, _ := finishedLongAgo()
		rules := []RetentionRule{{Kind: BatchKind, MaxAge: time.Minute}}
		due := func() (int64, int64) {
			t.Helper()
			status, err := RetentionStatus(later, db, 30*retentionDay, rules)
			require.NoError(t, err)
			n, err := DeleteFinishedJobsWithOptions(later, db, retentionNow, RetentionOpts{Rules: rules})
			require.NoError(t, err)
			return status[0].Due.N, n
		}
		announced, deleted := due()
		assert.Zero(t, announced)
		assert.Zero(t, deleted)
		_, err := InsertBatch(ctx, NewClient(db), BatchSpec{Items: leaves(1), UniqueKey: "once"})
		require.ErrorIs(t, err, ErrAlreadyEnqueued)
		replayed, err := ReplayByParent(ctx, db, res.BatchID, ReplayOpts{States: []JobState{StateCancelled}})
		require.NoError(t, err)
		require.EqualValues(t, 2, replayed.Changed)
		require.NoError(t, CancelJob(ctx, db, res.IDs[0]))
		require.NoError(t, CancelJob(ctx, db, res.IDs[1]))
		assert.Len(t, followersOf(t, db, res.BatchID), 2, "the batch has ended again, and that is followed again")
		require.NoError(t, CancelJob(ctx, db, followersOf(t, db, res.BatchID)[1].ID))

		// One item is enough, until it is gone or deleted. To delete the row takes no more than before.
		require.NoError(t, PurgeJob(ctx, db, res.IDs[0]))
		_, deleted = due()
		assert.Zero(t, deleted)
		require.NoError(t, DeleteJob(ctx, db, res.BatchID))
		require.NoError(t, RestoreJob(ctx, db, res.BatchID))
		require.NoError(t, DeleteJob(ctx, db, res.IDs[1]))
		announced, deleted = due()
		assert.EqualValues(t, 1, announced)
		assert.EqualValues(t, 1, deleted)
		_, err = findJobIncludingDeleted(ctx, db, res.BatchID)
		require.Error(t, err)
	})

	// Any other finished parent that nothing follows can go before its children, as ever.
	eitherWay(t, "a parent that is no batch", func(t *testing.T, pruned bool) {
		db := open(t)
		parent := insertFollowed(t, db, "split")
		endFollowed(t, db, Result{FollowUps: childFollowUps("leaf", 1)}, nil)
		assertAllRemovable(t, db, pruned, parent)
	})
}
