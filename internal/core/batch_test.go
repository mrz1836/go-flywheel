package core

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// batchItems builds n plain BatchItems whose args carry their input index, so a
// test can prove IDs stay aligned to input order.
func batchItems(n int) []BatchItem {
	items := make([]BatchItem, n)
	for i := range items {
		items[i] = BatchItem{Kind: "batch.kind", Args: fmt.Appendf(nil, `{"n":%d}`, i)}
	}
	return items
}

// TestChunkSizeFor pins the dialect-aware sizing: default for a non-positive
// request, pass-through in range, clamp above the dialect maximum, and the safe
// SQLite bounds for an unrecognized dialect.
func TestChunkSizeFor(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		dialect   Dialect
		requested int
		want      int
	}{
		{"sqlite default", "sqlite", 0, defaultSQLiteChunk},
		{"sqlite negative", "sqlite", -5, defaultSQLiteChunk},
		{"sqlite in range", "sqlite", 100, 100},
		{"sqlite clamped", "sqlite", 1_000_000, maxSQLiteChunk},
		{"postgres default", "postgres", 0, defaultPostgresChunk},
		{"postgres in range", "postgres", 2000, 2000},
		{"postgres clamped", "postgres", 1_000_000, maxPostgresChunk},
		{"unknown dialect uses sqlite bounds", "mysql", 0, defaultSQLiteChunk},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, chunkSizeFor(tc.dialect, tc.requested))
		})
	}
}

// TestConflictChunkSkipsIntraBatchDuplicate proves that of two rows that share a
// unique_key in ONE statement, the first lands and the second is skipped. The batch
// relies on the database for that: a targetless ON CONFLICT DO NOTHING skips a
// duplicate within a single statement, and RETURNING reports only the row that
// landed.
func TestConflictChunkSkipsIntraBatchDuplicate(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()

	rows := []jobRow{
		buildRow(processClock(ctx), "k", []byte(`{}`), InsertOpts{UniqueKey: "same"}),
		buildRow(processClock(ctx), "k", []byte(`{}`), InsertOpts{UniqueKey: "same"}),
	}
	landed, err := conflictInsertChunk(ctx, db, rows)
	require.NoError(t, err)
	assert.Equal(t, map[string]struct{}{rows[0].ID: {}}, landed, "the first of two intra-batch duplicates lands, and only it is returned")

	assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE unique_key = $1", "same"))
}

// TestInsertManyInsertsAllRowsInInputOrder proves on SQLite that every row lands,
// IDs stay aligned to input order, and the chunk count matches ChunkSize.
func TestInsertManyInsertsAllRowsInInputOrder(t *testing.T) {
	t.Parallel()
	insertManyInputOrderSuite(t, sqliteOpener)
}

// insertManyInputOrderSuite is the body of TestInsertManyInsertsAllRowsInInputOrder and its
// PostgreSQL twin.
func insertManyInputOrderSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	ctx := context.Background()

	const n = 2500
	items := batchItems(n)

	res, err := InsertMany(ctx, c, items, BatchOpts{ChunkSize: 1000})
	require.NoError(t, err)
	assert.Equal(t, n, res.Inserted)
	assert.Equal(t, 0, res.Skipped)
	assert.Equal(t, 3, res.Chunks) // ceil(2500/1000)
	require.Len(t, res.IDs, n)

	assert.EqualValues(t, n, countRows(t, db, "jobs"))

	// One query, then confirm each returned id maps to the row whose args carry
	// that id's input index.
	rows := loadJobs(t, db, "deleted_at IS NULL")
	byID := make(map[string]string, len(rows))
	for _, r := range rows {
		byID[r.ID] = string(r.Args)
	}
	for i, id := range res.IDs {
		require.NotEmptyf(t, id, "IDs[%d]", i)
		assert.JSONEq(t, fmt.Sprintf(`{"n":%d}`, i), byID[id])
	}
}

// TestInsertManyDefaultChunkSizeIsDialectDefault proves ChunkSize <= 0 selects
// the SQLite default rather than issuing one statement for the whole batch.
func TestInsertManyDefaultChunkSizeIsDialectDefault(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	c := NewClient(db)

	items := batchItems(defaultSQLiteChunk*2 + 10)
	res, err := InsertMany(context.Background(), c, items, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, len(items), res.Inserted)
	assert.Equal(t, 3, res.Chunks) // ceil((2*500+10)/500)
}

// TestInsertManySkipsDuplicatesPerRow proves on SQLite that colliding rows are
// skipped one by one: 250 unique_key and 100 unique_active_key collisions against
// pre-existing jobs → Inserted 650, Skipped 350, exactly the 350 colliding IDs
// empty, each naming its holder in ExistingIDs, with no error.
func TestInsertManySkipsDuplicatesPerRow(t *testing.T) {
	t.Parallel()
	insertManySkipsDuplicatesSuite(t, sqliteOpener)
}

// insertManySkipsDuplicatesSuite is the body of TestInsertManySkipsDuplicatesPerRow and its
// PostgreSQL twin.
func insertManySkipsDuplicatesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	ctx := context.Background()

	const (
		total         = 1000
		ukCollisions  = 250
		uakCollisions = 100
	)
	holders := make([]string, 0, ukCollisions+uakCollisions)
	for i := range ukCollisions {
		id, err := Enqueue(ctx, c, "pre", []byte(`{}`), InsertOpts{UniqueKey: fmt.Sprintf("uk-%d", i)})
		require.NoError(t, err)
		holders = append(holders, id)
	}
	for i := range uakCollisions {
		id, err := Enqueue(ctx, c, "pre", []byte(`{}`), InsertOpts{UniqueActiveKey: fmt.Sprintf("uak-%d", i)})
		require.NoError(t, err)
		holders = append(holders, id)
	}

	items := make([]BatchItem, total)
	for i := range items {
		opts := InsertOpts{}
		switch {
		case i < ukCollisions:
			opts.UniqueKey = fmt.Sprintf("uk-%d", i)
		case i < ukCollisions+uakCollisions:
			opts.UniqueActiveKey = fmt.Sprintf("uak-%d", i-ukCollisions)
		}
		items[i] = BatchItem{Kind: "batch.kind", Args: []byte(`{}`), Opts: opts}
	}

	res, err := InsertMany(ctx, c, items, BatchOpts{ChunkSize: 300})
	require.NoError(t, err)
	assert.Equal(t, total-ukCollisions-uakCollisions, res.Inserted, "650 land")
	assert.Equal(t, ukCollisions+uakCollisions, res.Skipped, "350 collide")

	emptyIDs := 0
	for i, id := range res.IDs {
		if id == "" {
			emptyIDs++
			assert.Less(t, i, ukCollisions+uakCollisions, "only the leading colliding rows should be empty")
		}
	}
	assert.Equal(t, ukCollisions+uakCollisions, emptyIDs)

	// Each skipped row names the pre-existing job holding its key; every row that
	// landed has no holder.
	require.Len(t, res.ExistingIDs, total, "ExistingIDs is aligned with IDs")
	assert.Equal(t, holders, res.ExistingIDs[:ukCollisions+uakCollisions])
	assert.Equal(t, make([]string, total-ukCollisions-uakCollisions), res.ExistingIDs[ukCollisions+uakCollisions:])
}

// TestInsertManySkipDuplicatesFlag pins what the flag governs: whether a
// collision is reported — counted in Skipped and its holder named in ExistingIDs,
// which takes a read the flag skips. Both modes land the same rows and clear the
// same IDs.
func TestInsertManySkipDuplicatesFlag(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		skip            bool
		wantSkipped     int
		wantHolder      bool
		wantHolderReads int
	}{
		{"reported by default", false, 1, true, 1},
		{"dropped when SkipDuplicates", true, 0, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			ctx := context.Background()

			holder, err := Enqueue(ctx, NewClient(db), "pre", []byte(`{}`), InsertOpts{UniqueKey: "dup"})
			require.NoError(t, err)

			items := []BatchItem{
				{Kind: "b", Args: []byte(`{}`)},
				{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "dup"}},
				{Kind: "b", Args: []byte(`{}`)},
			}
			hooked, pool := withHookPool(t, db, nil)
			res, err := InsertMany(ctx, NewClient(hooked), items, BatchOpts{SkipDuplicates: tc.skip})
			require.NoError(t, err)
			assert.Equal(t, 2, res.Inserted)
			assert.Equal(t, tc.wantSkipped, res.Skipped)
			assert.NotEmpty(t, res.IDs[0])
			assert.Empty(t, res.IDs[1], "the colliding row's id is cleared in both modes")
			assert.NotEmpty(t, res.IDs[2])

			want := []string{"", "", ""}
			if tc.wantHolder {
				want[1] = holder
			}
			assert.Equal(t, want, res.ExistingIDs)
			assert.Len(t, holderReads(pool.recorded()), tc.wantHolderReads)
		})
	}
}

// holderReads returns the statements among reads that are holder reads — the
// only SELECT naming unique_active_key.
func holderReads(reads []string) []string {
	var out []string
	for _, r := range reads {
		if strings.Contains(r, "unique_active_key") {
			out = append(out, r)
		}
	}
	return out
}

// assertInsertManyIntraBatchDuplicatesNameTheSibling proves a row skipped by a
// sibling earlier in the same batch names that sibling, for both kinds of key. It
// is shared by the SQLite and (integration) PostgreSQL suites.
func assertInsertManyIntraBatchDuplicatesNameTheSibling(t *testing.T, db Executor) {
	t.Helper()
	items := []BatchItem{
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "A"}},
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "A"}},
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueActiveKey: "B"}},
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueActiveKey: "B"}},
	}
	res, err := InsertMany(context.Background(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, 2, res.Inserted)
	assert.Equal(t, 2, res.Skipped)
	require.NotEmpty(t, res.IDs[0])
	require.NotEmpty(t, res.IDs[2])
	assert.Equal(t, []string{res.IDs[0], "", res.IDs[2], ""}, res.IDs)
	assert.Equal(t, []string{"", res.IDs[0], "", res.IDs[2]}, res.ExistingIDs,
		"each duplicate names the sibling that landed")
}

func TestInsertManyIntraBatchDuplicatesNameTheSiblingThatLanded(t *testing.T) {
	t.Parallel()
	assertInsertManyIntraBatchDuplicatesNameTheSibling(t, newDB(t))
}

// TestInsertManyNamesHoldersAcrossChunks proves the holder read is per chunk and
// only for a chunk that skipped a row: a duplicate of a sibling that landed two
// chunks earlier names it, a pre-existing holder is named in a later chunk, and a
// clean chunk costs no read. Nor does one whose write has found the holder already, since
// it asked whether that had expired.
func TestInsertManyNamesHoldersAcrossChunks(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	pre, err := Enqueue(ctx, NewClient(db), "pre", []byte(`{}`), InsertOpts{UniqueActiveKey: "held"})
	require.NoError(t, err)

	plain := BatchItem{Kind: "b", Args: []byte(`{}`)}
	items := []BatchItem{
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "A"}}, plain, // chunk 0: lands
		plain, plain, // chunk 1: no key
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "A"}}, plain, // chunk 2: the sibling's duplicate
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "C"}}, plain, // chunk 3: keyed, lands
		plain, {Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueActiveKey: "held"}}, // chunk 4: pre-existing holder
	}
	hooked, pool := withHookPool(t, db, nil)
	res, err := InsertMany(ctx, NewClient(hooked), items, BatchOpts{ChunkSize: 2})
	require.NoError(t, err)
	assert.Equal(t, 5, res.Chunks)
	assert.Equal(t, 8, res.Inserted)
	assert.Equal(t, 2, res.Skipped)

	want := make([]string, len(items))
	want[4], want[9] = res.IDs[0], pre
	assert.Equal(t, want, res.ExistingIDs)
	assert.Len(t, holderReads(pool.recorded()), 1, "for chunk 2, whose UniqueKey nobody has looked up")
}

// assertInsertManyTxNamesHolders proves the batch's holder read runs on the
// caller's transaction: a holder enqueued earlier in the same, still-open
// transaction is named, and the transaction still commits. On a single-connection
// SQLite pool a read on the write connection would wait on the transaction's own
// connection until ctx expired; on PostgreSQL it could not see the uncommitted
// holder. It is shared by both suites.
func assertInsertManyTxNamesHolders(t *testing.T, db Executor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := NewClient(db)

	require.NoError(t, inTx(context.Background(), db, func(tx Executor) error {
		holder, err := Enqueue(ctx, c, "holder", []byte(`{}`), InsertOpts{UniqueKey: "x", Exec: tx})
		require.NoError(t, err)

		items := []BatchItem{
			{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "x"}},
			{Kind: "b", Args: []byte(`{}`)},
		}
		res, err := InsertMany(ctx, c, items, BatchOpts{Exec: tx})
		require.NoError(t, err)
		assert.Equal(t, []string{holder, ""}, res.ExistingIDs, "the holder written earlier on the transaction is named")
		return nil
	}))

	assert.EqualValues(t, 2, countRows(t, db, "jobs WHERE deleted_at IS NULL"), "the holder and the unkeyed row committed")
}

func TestInsertManyTxNamesHoldersOnTheCallersTransaction(t *testing.T) {
	t.Parallel()
	assertInsertManyTxNamesHolders(t, newSingleConnMemoryDB(t))
}

// TestInsertManyHolderReadFailureLeavesTheRowsLanded proves the holder read is
// best effort and runs after the chunk is written: when it fails, the rows that
// landed stay landed and the skipped row simply names no holder.
func TestInsertManyHolderReadFailureLeavesTheRowsLanded(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	_, err := Enqueue(ctx, NewClient(db), "pre", []byte(`{}`), InsertOpts{UniqueKey: "dup"})
	require.NoError(t, err)
	hooked, pool := withHookPool(t, db, func(query string) error {
		if strings.Contains(query, "unique_active_key") {
			return errors.New("holder read failed")
		}
		return nil
	})

	items := []BatchItem{
		{Kind: "b", Args: []byte(`{}`)},
		{Kind: "b", Args: []byte(`{}`), Opts: InsertOpts{UniqueKey: "dup"}},
	}
	res, err := InsertMany(ctx, NewClient(hooked), items, BatchOpts{})
	require.Len(t, holderReads(pool.recorded()), 1, "the holder read ran, and failed")
	require.NoError(t, err, "a failed holder read is not a failed batch")
	assert.Equal(t, 1, res.Inserted)
	assert.Equal(t, 1, res.Skipped)
	assert.Equal(t, []string{"", ""}, res.ExistingIDs)

	assert.EqualValues(t, 1, countRows(t, db, "jobs WHERE kind = $1 AND deleted_at IS NULL", "b"),
		"the chunk's landed row is committed")
}

// TestInsertManyReportsPartialProgress proves on SQLite that a row the insert
// refuses in the third chunk aborts that chunk before any SQL and leaves chunks 0–1
// committed, that the error names chunk 2, and that no id is reported for a row that
// never landed.
func TestInsertManyReportsPartialProgress(t *testing.T) {
	t.Parallel()
	insertManyPartialProgressSuite(t, sqliteOpener)
}

// insertManyPartialProgressSuite is the body of TestInsertManyReportsPartialProgress and its
// PostgreSQL twin.
func insertManyPartialProgressSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	c := NewClient(db)
	ctx := context.Background()

	items := batchItems(250) // chunks of 100: [0,99] [100,199] [200,249]
	items[210].Kind = ""     // empty Kind → completeRow's ValidationError, in chunk 2

	res, err := InsertMany(ctx, c, items, BatchOpts{ChunkSize: 100})
	require.Error(t, err)
	assert.ErrorContains(t, err, "chunk 2")
	assert.ErrorIs(t, err, ErrValidation)

	assert.Equal(t, 2, res.Chunks, "chunks 0 and 1 committed")
	assert.Equal(t, 200, res.Inserted)
	assert.EqualValues(t, 200, countRows(t, db, "jobs"), "the failing chunk rolled back whole")

	require.Len(t, res.IDs, len(items), "IDs stays aligned to the input")
	for i, id := range res.IDs[:200] {
		assert.NotEmptyf(t, id, "IDs[%d] landed in a committed chunk", i)
	}
	assert.Equal(t, make([]string, len(items)-200), res.IDs[200:],
		"a row that never landed has no id: its chunk failed")
}

// TestInsertManyHonorsCallerTransaction proves BatchOpts.Exec on SQLite: a
// rolled-back caller transaction leaves no orphaned job, and a committed one
// lands every row. That no other connection sees the rows before the commit is
// proven on PostgreSQL.
func TestInsertManyHonorsCallerTransaction(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	items := []BatchItem{{Kind: "b", Args: []byte(`{}`)}, {Kind: "b", Args: []byte(`{}`)}}

	t.Run("rollback leaves nothing", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		c := NewClient(db)

		errRollback := errors.New("roll back the domain txn")
		err := inTx(context.Background(), db, func(tx Executor) error {
			res, e := InsertMany(ctx, c, items, BatchOpts{Exec: tx})
			require.NoError(t, e)
			require.Equal(t, 2, res.Inserted)
			return errRollback
		})
		require.ErrorIs(t, err, errRollback)

		assert.EqualValues(t, 0, countRows(t, db, "jobs"), "a rolled-back caller txn must leave no orphaned job")
	})

	t.Run("commit lands every row", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		c := NewClient(db)

		err := inTx(context.Background(), db, func(tx Executor) error {
			_, e := InsertMany(ctx, c, items, BatchOpts{Exec: tx})
			return e
		})
		require.NoError(t, err)

		assert.EqualValues(t, 2, countRows(t, db, "jobs"))
	})
}

// TestInsertManyTypedReadsKindAndMarshals proves the generic form reads Kind from
// the args value and applies the shared opts to every row.
func TestInsertManyTypedReadsKindAndMarshals(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	c := NewClient(db)
	ctx := context.Background()

	args := []typedArgs{{Value: "a"}, {Value: "b"}, {Value: "c"}}
	res, err := InsertManyTyped(ctx, c, args, InsertOpts{Queue: "q"}, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, 3, res.Inserted)

	rows := loadJobs(t, db, "deleted_at IS NULL")
	require.Len(t, rows, 3)
	for _, r := range rows {
		assert.Equal(t, "test.typed", r.Kind)
		assert.Equal(t, "q", r.Queue)
	}
}

// TestInsertManyTypedRejectsKindlessArgs mirrors Insert's ErrMissingKind contract.
func TestInsertManyTypedRejectsKindlessArgs(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	c := NewClient(db)
	_, err := InsertManyTyped(context.Background(), c, []kindlessArgs{{Value: "x"}}, InsertOpts{}, BatchOpts{})
	require.ErrorIs(t, err, ErrMissingKind)
}

// TestInsertManyEmptyInputIsNoop confirms an empty batch neither errors nor writes.
func TestInsertManyEmptyInputIsNoop(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	c := NewClient(db)
	res, err := InsertMany(context.Background(), c, nil, BatchOpts{})
	require.NoError(t, err)
	assert.Equal(t, BatchResult{}, res)
}

// TestInsertManyWritesAChunkAgainAfterAConflict proves what a chunk does that PostgreSQL
// fails for the sake of another transaction. In a transaction of its own it is written again,
// up to three times. In the caller's the call fails at once, in a savepoint too: that
// transaction may hold a key from before that the other one waits for.
func TestInsertManyWritesAChunkAgainAfterAConflict(t *testing.T) {
	t.Parallel()
	insertManyConflictSuite(t, sqliteOpener)
}

// insertManyConflictSuite is the body of TestInsertManyWritesAChunkAgainAfterAConflict and its
// PostgreSQL twin. It makes up the failures, before the statement is sent.
func insertManyConflictSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const deadlock, serialization = "40P01", "40001"
	for name, tc := range map[string]struct {
		where string
		state string
		lost  int32 // how many of the first writes are failed
		sent  int32 // how many writes are sent, for two chunks
		fails bool
	}{
		"a deadlock":                      {where: "pool", state: deadlock, lost: 1, sent: 3},
		"a serialization failure":         {where: "pool", state: serialization, lost: 3, sent: 5},
		"once too often":                  {where: "pool", state: deadlock, lost: 4, sent: 4, fails: true},
		"another failure":                 {where: "pool", state: "53100", lost: 1, sent: 1, fails: true},
		"a deadlock in the caller's":      {where: "caller", state: deadlock, lost: 1, sent: 1, fails: true},
		"a deadlock in a savepoint of it": {where: "savepoint", state: deadlock, lost: 1, sent: 1, fails: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			session := db.session()
			client, opts := NewClient(session), BatchOpts{ChunkSize: 3}
			var tx TxExecutor
			if tc.where != "pool" {
				tx = beginTx(t, session)
				if tc.where == "caller" {
					opts.Exec = tx
				} else {
					client = NewClient(tx)
				}
			}
			sent := loseStatements(t, session, "INSERT INTO jobs", tc.lost, sqlStateError(tc.state))
			res, err := InsertMany(t.Context(), client, batchItems(5), opts)
			assert.Equal(t, tc.sent, sent.Load())
			if tx != nil {
				require.NoError(t, tx.Commit(t.Context()))
			}
			if tc.fails {
				require.ErrorContains(t, err, "jobs: insert many: chunk 0: ")
				assert.Equal(t, BatchResult{IDs: make([]string, 5), ExistingIDs: make([]string, 5)}, res)
				assert.Zero(t, countRows(t, db, "jobs"))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, 5, res.Inserted)
			assert.Equal(t, 2, res.Chunks, "a chunk written again counts once")
			assert.EqualValues(t, 5, countRows(t, db, "jobs"))
		})
	}
}

// TestInsertManySiblingsKeepTheirOrder proves that of the items of one call that share a key
// the first lands, in whatever order their keys are written.
func TestInsertManySiblingsKeepTheirOrder(t *testing.T) {
	t.Parallel()
	insertManySiblingsSuite(t, sqliteOpener)
}

// insertManySiblingsSuite is the body of TestInsertManySiblingsKeepTheirOrder and its
// PostgreSQL twin.
func insertManySiblingsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for name, tc := range map[string]struct {
		keys [][2]string // each item's unique key, and its active one
		// The position of the item that holds an item's key, its own where it landed.
		holder []int
	}{
		"a unique key": {
			keys:   [][2]string{{"b", ""}, {"a", ""}, {"b", ""}, {"a", ""}},
			holder: []int{0, 1, 0, 1},
		},
		"a unique key, beside active ones that sort the other way": {
			keys:   [][2]string{{"k", "z"}, {"k", "a"}},
			holder: []int{0, 0},
		},
		"an active key": {
			keys:   [][2]string{{"", "b"}, {"", "a"}, {"", "b"}},
			holder: []int{0, 1, 0},
		},
		"an active key, beside unique ones that sort the other way": {
			keys:   [][2]string{{"z", "k"}, {"a", "k"}},
			holder: []int{0, 0},
		},
	} {
		for _, own := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s, on the caller's transaction: %t", name, !own), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				items := leaves(len(tc.keys))
				for i, k := range tc.keys {
					items[i].Opts.UniqueKey, items[i].Opts.UniqueActiveKey = k[0], k[1]
				}
				var opts BatchOpts
				if !own {
					opts.Exec = beginTx(t, db)
				}
				res, err := InsertMany(t.Context(), NewClient(db), items, opts)
				require.NoError(t, err)
				for i, holder := range tc.holder {
					if holder == i {
						assert.NotEmpty(t, res.IDs[i], "item %d is the first of its key", i)
						continue
					}
					assert.Empty(t, res.IDs[i], "item %d", i)
					assert.Equal(t, res.IDs[holder], res.ExistingIDs[i], "item %d", i)
				}
			})
		}
	}
}

// TestKeyOrder pins the order in which rows with unique keys are written.
func TestKeyOrder(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		keys [][2]string // each row's unique key, and its active one
		want []int
	}{
		"no keys":                          {keys: [][2]string{{}, {}, {}}, want: []int{0, 1, 2}},
		"unique keys":                      {keys: [][2]string{{"c"}, {"a"}, {"b"}}, want: []int{1, 2, 0}},
		"active keys":                      {keys: [][2]string{{"", "c"}, {"", "a"}, {"", "b"}}, want: []int{1, 2, 0}},
		"rows without a key come first":    {keys: [][2]string{{"b"}, {}, {"a"}, {}}, want: []int{1, 3, 2, 0}},
		"active keys come before unique":   {keys: [][2]string{{"a"}, {"", "z"}, {"", "b"}}, want: []int{2, 1, 0}},
		"siblings keep their order":        {keys: [][2]string{{"b", "z"}, {"b", "y"}, {"a"}}, want: []int{2, 0, 1}},
		"an active key beside unique ones": {keys: [][2]string{{"c", "k"}, {"d"}, {"b", "k"}, {"a"}}, want: []int{3, 0, 2, 1}},
		"siblings of siblings": {
			keys: [][2]string{{"z", "k"}, {"m"}, {"y", "k"}, {"y", "l"}, {"a", "l"}, {"b"}},
			want: []int{0, 2, 3, 4, 5, 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			rows := make([]jobRow, len(tc.keys))
			for i, k := range tc.keys {
				if k[0] != "" {
					rows[i].UniqueKey = &k[0]
				}
				if k[1] != "" {
					rows[i].UniqueActiveKey = &k[1]
				}
			}
			assert.Equal(t, tc.want, keyOrder(rows))
		})
	}
}
