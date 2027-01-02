package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInsertManyJoinsCallerTransaction(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	assertInsertManyJoinsCallerTransaction(t, db, []adapter{executorTxAdapter(db), sqlAdapter(db)})
}

func TestSeedRunOnExecutor(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	assertSeedRunOnExecutor(t, db, []adapter{executorTxAdapter(db), sqlAdapter(db)})
}

// countingConnPool is a database/sql transaction that counts the statements
// naming the jobs table that run on it. The SQLite version probe names no
// table, so it is not counted.
type countingConnPool struct {
	*sql.Tx

	jobs int
}

func (p *countingConnPool) note(query string) {
	if strings.Contains(query, "jobs") {
		p.jobs++
	}
}

func (p *countingConnPool) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	p.note(query)
	return p.Tx.ExecContext(ctx, query, args...)
}

func (p *countingConnPool) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	p.note(query)
	return p.Tx.QueryContext(ctx, query, args...)
}

func (p *countingConnPool) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	p.note(query)
	return p.Tx.QueryRowContext(ctx, query, args...)
}

// TestInsertManyKeyedChunkIsOneStatement proves a chunk learns which rows landed
// from its own INSERT … RETURNING id: a keyed chunk with no collision is one
// statement, and a collision adds only the read that names its holder, which
// SkipDuplicates skips.
func TestInsertManyKeyedChunkIsOneStatement(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	c := NewClient(db)
	_, err := Enqueue(ctx, c, "pre", []byte(`{}`), InsertOpts{UniqueKey: "held"})
	require.NoError(t, err)

	sqlTx, err := sqlDBOf(t, db).Begin()
	require.NoError(t, err)
	defer func() { _ = sqlTx.Rollback() }()
	pool := &countingConnPool{Tx: sqlTx}
	tx := WrapSQL(pool, WithDialect(dialectOf(db)))

	for _, step := range []struct {
		what  string
		items []BatchItem
		skip  bool
		want  int
	}{
		{"a keyed chunk with no collision", []BatchItem{
			{Kind: "b", Opts: InsertOpts{UniqueKey: "a"}},
			{Kind: "b", Opts: InsertOpts{UniqueActiveKey: "b"}},
			{Kind: "b"},
		}, false, 1},
		{"a chunk with a collision", []BatchItem{
			{Kind: "b", Opts: InsertOpts{UniqueKey: "held"}},
			{Kind: "b", Opts: InsertOpts{UniqueKey: "c"}},
		}, false, 2},
		{"a chunk with a collision under SkipDuplicates", []BatchItem{
			{Kind: "b", Opts: InsertOpts{UniqueKey: "held"}},
			{Kind: "b", Opts: InsertOpts{UniqueKey: "d"}},
		}, true, 1},
	} {
		before := pool.jobs
		_, err := InsertMany(ctx, c, step.items, BatchOpts{Exec: tx, SkipDuplicates: step.skip})
		require.NoError(t, err, step.what)
		assert.Equal(t, step.want, pool.jobs-before, step.what)
	}
}

// beginRecorder is a pool executor that records the transactions it begins and
// how each ended.
type beginRecorder struct {
	Executor

	mu     sync.Mutex
	events []string
}

func (r *beginRecorder) record(event string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, event)
}

// Dialect forwards the wrapped executor's dialect.
func (r *beginRecorder) Dialect() Dialect { return dialectOf(r.Executor) }

// Begin begins on the wrapped pool.
func (r *beginRecorder) Begin(ctx context.Context) (TxExecutor, error) {
	b, ok := r.Executor.(Beginner)
	if !ok {
		return nil, errors.New("the wrapped executor cannot begin")
	}
	tx, err := b.Begin(ctx)
	if err != nil {
		return nil, err
	}
	r.record("begin")
	return &recordedTx{TxExecutor: tx, r: r}, nil
}

// recordedTx is a transaction a beginRecorder began.
type recordedTx struct {
	TxExecutor

	r *beginRecorder
}

func (t *recordedTx) Dialect() Dialect { return dialectOf(t.TxExecutor) }

func (t *recordedTx) Commit(ctx context.Context) error {
	t.r.record("commit")
	return t.TxExecutor.Commit(ctx)
}

func (t *recordedTx) Rollback(ctx context.Context) error {
	t.r.record("rollback")
	return t.TxExecutor.Rollback(ctx)
}

// TestInsertManyOnAPoolExecutorCommitsEachChunk proves a pool executor gets one
// transaction per chunk: the chunks before a failing one are committed, the
// failing one is rolled back whole, and the error names it.
func TestInsertManyOnAPoolExecutorCommitsEachChunk(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	pool := &beginRecorder{Executor: WrapSQL(sqlDBOf(t, db))}

	items := kindItems("per.chunk", 250) // chunks of 100: [0,99] [100,199] [200,249]
	items[210].Kind = ""                 // a refused row, in chunk 2
	res, err := InsertMany(context.Background(), NewClient(db), items, BatchOpts{ChunkSize: 100, Exec: pool})
	require.ErrorIs(t, err, ErrValidation)
	assert.ErrorContains(t, err, "chunk 2")
	assert.Equal(t, 2, res.Chunks)
	assert.Equal(t, 200, res.Inserted)
	assert.Equal(t, []string{"begin", "commit", "begin", "commit", "begin", "rollback"}, pool.events,
		"each chunk ran in a transaction of its own")
	assert.EqualValues(t, 200, countWhere(t, db, "jobs", "kind = $1", "per.chunk"), "chunks 0 and 1 committed, chunk 2 rolled back")
}

func TestWrapSQLBeginsOnAPoolOnly(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	sqlDB := sqlDBOf(t, db)

	pool, ok := WrapSQL(sqlDB).(Beginner)
	require.True(t, ok, "a *sql.DB can begin")
	conn, err := sqlDB.Conn(ctx)
	require.NoError(t, err)
	_, ok = WrapSQL(conn, WithDialect(DialectSQLite)).(Beginner)
	assert.True(t, ok, "a *sql.Conn can begin")
	require.NoError(t, conn.Close())
	sqlTx, err := sqlDB.Begin()
	require.NoError(t, err)
	_, ok = WrapSQL(sqlTx).(Beginner)
	assert.False(t, ok, "a *sql.Tx cannot: a write handed it must never commit on its own")
	require.NoError(t, sqlTx.Rollback())

	c := NewClient(db)
	for _, commit := range []bool{true, false} {
		tx, err := pool.Begin(ctx)
		require.NoError(t, err)
		_, nested := tx.(Beginner)
		assert.False(t, nested, "a transaction a pool began cannot begin another")
		assert.Equal(t, DialectSQLite, dialectOf(tx), "the transaction keeps the pool's dialect")
		id, err := Enqueue(ctx, c, "begun", []byte(`{}`), InsertOpts{Exec: tx})
		require.NoError(t, err)
		want := int64(0)
		if commit {
			want = 1
			require.NoError(t, tx.Commit(ctx))
			assert.Error(t, tx.Rollback(ctx), "a committed transaction cannot be rolled back")
		} else {
			require.NoError(t, tx.Rollback(ctx))
		}
		assert.Equal(t, want, countWhere(t, db, "jobs", "id = $1", id))
	}
}

// TestInsertArgsFitTheChunkCeiling pins the chunk sizing to the insert: every
// row binds as many values as the statement has placeholders, and no more than
// jobRowColumns, the divisor the maximum chunk sizes are computed from.
func TestInsertArgsFitTheChunkCeiling(t *testing.T) {
	t.Parallel()
	later := time.Now().Add(time.Hour)
	parent := "parent"
	row := buildRow(processClock(context.Background()), "k", []byte(`{}`), InsertOpts{
		Queue: "q", Priority: 1, MaxAttempts: 2, Timeout: time.Second, ExecutorClass: "x",
		ScheduleAt: &later, Parent: &parent, UniqueKey: "uk", UniqueActiveKey: "uak",
	})
	for _, d := range supportedDialects {
		for _, with := range []insertWith{{}, {expiry: true}, {limit: true}, {expiry: true, limit: true}} {
			now := dbClock{postgres: d == string(DialectPostgres)}
			bound, query := insertArgsOn(&row, now, with), insertJobSQLFor(now, with)
			assert.Len(t, bound, insertJobBinds(Dialect(d), with), d)
			assert.Contains(t, query, "$"+strconv.Itoa(len(bound)), d)
			assert.NotContains(t, query, "$"+strconv.Itoa(len(bound)+1), d)
			if !with.limit || d == string(DialectSQLite) {
				assert.Equal(t, strings.Count(query, "$"), len(bound), "each placeholder is written once: %s", d)
			}
			assert.LessOrEqual(t, len(bound), jobRowColumns, d)
		}
	}
	// As DriverOpts says.
	most := DriverOpts{FollowUpChunkSize: 1 << 20}
	assert.Equal(t, 2_978, most.followUpChunkSize(DialectPostgres, insertWith{expiry: true}))
	assert.Equal(t, 1_560, most.followUpChunkSize(DialectSQLite, insertWith{expiry: true}))
	assert.Equal(t, 2_730, most.followUpChunkSize(DialectPostgres, insertWith{expiry: true, limit: true}))
	assert.Equal(t, 1_424, most.followUpChunkSize(DialectSQLite, insertWith{expiry: true, limit: true}))
}

// chunkSizeMix builds n rows whose fate does not depend on where the chunk
// boundaries fall: fresh rows; rows colliding with the holders by key, by
// active key and on a soft-deleted holder; and siblings colliding with rows
// earlier in the batch, in the same chunk at the default size and across chunks
// at every size.
func chunkSizeMix(n int) []BatchItem {
	items := kindItems("mix", n)
	items[1].Opts.UniqueKey = "held"
	items[2].Opts.UniqueActiveKey = "held-active"
	items[3].Opts.UniqueKey = "deleted"
	items[4].Opts.UniqueKey = "sibling"
	items[6].Opts.UniqueActiveKey = "sibling-active"
	items[7].Opts.UniqueActiveKey = "sibling-active"
	items[n-2].Opts.UniqueKey = "sibling"
	items[n-1].Opts.UniqueKey = "held"
	return items
}

// chunkSizeMixWant is chunkSizeMix's expected outcome per row, as labels.
func chunkSizeMixWant(n int, skip bool) []string {
	want := make([]string, n)
	for i := range want {
		want[i] = "landed"
	}
	for i, holder := range map[int]string{1: "held", 2: "held-active", 3: "deleted", 7: "sibling-active", n - 2: "sibling", n - 1: "held"} {
		want[i] = "held by " + holder
		if skip {
			want[i] = "skipped"
		}
	}
	return want
}

// assertInsertManyResultIsTheSameAtEveryChunkSize runs chunkSizeMix at one row
// per chunk, the default, and above the maximum (clamped), with and without
// SkipDuplicates, and checks every run reports the same per-row outcome.
func assertInsertManyResultIsTheSameAtEveryChunkSize(t *testing.T, dialect Dialect, open func(t *testing.T) *testDB) {
	t.Helper()
	ctx := context.Background()
	def, hardMax := defaultSQLiteChunk, maxSQLiteChunk
	if dialect == DialectPostgres {
		def, hardMax = defaultPostgresChunk, maxPostgresChunk
	}
	n := hardMax + 2
	for _, skip := range []bool{false, true} {
		for _, size := range []int{1, 0, hardMax + 1} {
			t.Run(fmt.Sprintf("ChunkSize %d, SkipDuplicates %v", size, skip), func(t *testing.T) {
				t.Parallel()
				db := open(t)
				c := NewClient(db)
				label := map[string]string{}
				for name, opts := range map[string]InsertOpts{
					"held": {UniqueKey: "held"}, "held-active": {UniqueActiveKey: "held-active"}, "deleted": {UniqueKey: "deleted"},
				} {
					id, err := Enqueue(ctx, c, "holder", []byte(`{}`), opts)
					require.NoError(t, err)
					label[id] = name
				}
				mustExec(t, db, `UPDATE jobs SET deleted_at = $1 WHERE unique_key = $2 AND deleted_at IS NULL`,
					time.Now(), "deleted")

				res, err := InsertMany(ctx, c, chunkSizeMix(n), BatchOpts{ChunkSize: size, SkipDuplicates: skip})
				require.NoError(t, err)
				label[res.IDs[4]], label[res.IDs[6]] = "sibling", "sibling-active"
				got := make([]string, n)
				for i := range got {
					switch {
					case res.IDs[i] != "":
						got[i] = "landed"
					case res.ExistingIDs[i] != "":
						got[i] = "held by " + label[res.ExistingIDs[i]]
					default:
						got[i] = "skipped"
					}
				}
				assert.Equal(t, chunkSizeMixWant(n, skip), got)
				assert.Equal(t, n-6, res.Inserted)
				wantSkipped := 6
				if skip {
					wantSkipped = 0
				}
				assert.Equal(t, wantSkipped, res.Skipped)

				effective := size
				switch {
				case size <= 0:
					effective = def
				case size > hardMax:
					effective = hardMax
				}
				assert.Equal(t, (n+effective-1)/effective, res.Chunks)
				assert.EqualValues(t, n-6, countWhere(t, db, "jobs", "kind = $1", "mix"))
			})
		}
	}
}

func TestInsertManyResultIsTheSameAtEveryChunkSize(t *testing.T) {
	t.Parallel()
	assertInsertManyResultIsTheSameAtEveryChunkSize(t, DialectSQLite, func(t *testing.T) *testDB { return newDB(t) })
}
