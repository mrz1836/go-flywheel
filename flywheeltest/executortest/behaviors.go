package executortest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// executorID names the worker on every run the suite seeds.
const executorID = "conformance"

// written is what writeAll wrote on one handle.
type written struct {
	job, run, callerRow string
	batch               []string
}

// ids returns every job writeAll wrote.
func (w written) ids() []string { return append([]string{w.job}, w.batch...) }

// writeAll writes, on h, one job, a batch of three, a finished run of the job,
// and a row of the caller's own referencing the run.
func (s *suite) writeAll(t *testing.T, h Handle, kind string) written {
	t.Helper()
	w := written{callerRow: kind + "-row"}
	w.job = s.mustEnqueue(t, h, kind, flywheel.InsertOpts{Queue: "conformance"})

	res, err := s.insertMany(h, items(kind+".batch", 3), flywheel.BatchOpts{})
	require.NoError(t, err, "InsertMany")
	require.Equal(t, 3, res.Inserted, "InsertMany: Inserted")
	w.batch = res.IDs

	started := time.Now().UTC().Add(-time.Second)
	finished := started.Add(250 * time.Millisecond)
	w.run, err = s.seedRun(h, flywheel.RunSeed{
		JobID: w.job, Attempt: 1, ExecutorID: executorID,
		Outcome: flywheel.OutcomeSuccess, StartedAt: started, FinishedAt: &finished,
	})
	require.NoError(t, err, "SeedRun")
	require.NoError(t, s.writeCallerRow(h, w.callerRow, w.run), "the caller's own write, referencing the run")
	return w
}

// transactionCommit: a job, a batch and a seeded run committed with the caller's
// own write all exist after the commit, and the run is a stable target for a
// later reference.
func transactionCommit(t *testing.T, s *suite) {
	s.createCallerTable(t)
	tx := s.begin(t)
	w := s.writeAll(t, tx.Handle, "commit")
	assert.Equal(t, "commit", s.text(t, tx.Handle, "SELECT kind FROM job_runs WHERE id = $1", w.run),
		"the run copied its job's kind, read on the transaction that inserted the job")
	require.NoError(t, tx.Commit(s.ctx), "commit")

	assert.EqualValues(t, len(w.ids()), s.countIDs(t, s.Pool, "jobs", w.ids()...), "the jobs committed")
	assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "job_runs", w.run), "the run committed")
	assert.EqualValues(t, 1, s.count(t, s.Pool, "SELECT count(*) FROM job_run_finishes WHERE run_id = $1", w.run),
		"the run's finish entry committed with it")
	assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "caller_rows", w.callerRow), "the caller's row committed")

	require.NoError(t, s.writeCallerRow(s.Pool, "later", w.run), "a later write references the committed run")
	if s.Dialect == flywheel.DialectPostgres {
		assert.Error(t, s.writeCallerRow(s.Pool, "dangling", "no-such-run"),
			"the foreign key is enforced, so the reference above proves the run committed")
	}
}

// transactionRollback: the same writes, rolled back, leave nothing.
func transactionRollback(t *testing.T, s *suite) {
	s.createCallerTable(t)
	tx := s.begin(t)
	w := s.writeAll(t, tx.Handle, "rollback")
	require.NoError(t, tx.Rollback(s.ctx), "rollback")

	assert.Zero(t, s.countIDs(t, s.Pool, "jobs", w.ids()...), "the jobs rolled back")
	assert.Zero(t, s.countIDs(t, s.Pool, "job_runs", w.run), "the run rolled back")
	assert.Zero(t, s.count(t, s.Pool, "SELECT count(*) FROM job_run_finishes WHERE run_id = $1", w.run),
		"the run's finish entry rolled back")
	assert.Zero(t, s.countIDs(t, s.Pool, "caller_rows", w.callerRow), "the caller's row rolled back")
}

// poolWrites: with no transaction of the caller's, each write lands, a batch
// spans several chunks, and a finished run has its finish entry.
func poolWrites(t *testing.T, s *suite) {
	job := s.mustEnqueue(t, s.Pool, "pool", flywheel.InsertOpts{})
	assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "jobs", job), "Enqueue on the pool")

	res, err := s.insertMany(s.Pool, items("pool.batch", 5), flywheel.BatchOpts{ChunkSize: 2})
	require.NoError(t, err, "InsertMany on the pool")
	assert.Equal(t, 5, res.Inserted, "InsertMany: Inserted")
	assert.Equal(t, 3, res.Chunks, "InsertMany: five rows in chunks of two")
	assert.EqualValues(t, 5, s.countIDs(t, s.Pool, "jobs", res.IDs...), "every chunk landed")

	finished := time.Now().UTC()
	run, err := s.seedRun(s.Pool, flywheel.RunSeed{
		JobID: job, Attempt: 1, ExecutorID: executorID, Outcome: flywheel.OutcomeSuccess,
		StartedAt: finished.Add(-time.Second), FinishedAt: &finished,
	})
	require.NoError(t, err, "SeedRun on the pool, finished")
	assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "job_runs", run), "the finished run landed")
	assert.EqualValues(t, 1, s.count(t, s.Pool, "SELECT count(*) FROM job_run_finishes WHERE run_id = $1", run),
		"a finished run has its finish entry")

	open, err := s.seedRun(s.Pool, flywheel.RunSeed{JobID: job, Attempt: 2, ExecutorID: executorID})
	require.NoError(t, err, "SeedRun on the pool, unfinished")
	assert.Zero(t, s.count(t, s.Pool, "SELECT count(*) FROM job_run_finishes WHERE run_id = $1", open),
		"an unfinished run has no finish entry")
}

// poolBegins: a pool executor that is a Beginner opens a transaction whose
// commit keeps a row and whose rollback drops it.
func poolBegins(t *testing.T, s *suite) {
	b, ok := s.Pool.Exec.(flywheel.Beginner)
	if !ok {
		t.Skipf("Pool.Exec (%T) is not a flywheel.Beginner: InsertMany and SeedRun write on it directly", s.Pool.Exec)
	}
	for _, commit := range []bool{true, false} {
		tx, err := b.Begin(s.ctx)
		require.NoError(t, err, "Begin")
		_, nested := tx.(flywheel.Beginner)
		assert.False(t, nested, "a transaction is not a Beginner, so a write handed it never commits on its own")
		if p, ok := tx.(flywheel.DialectProvider); ok {
			assert.Equal(t, s.Dialect, p.Dialect(), "the transaction speaks the pool's dialect")
		} else {
			assert.Equal(t, flywheel.DialectPostgres, s.Dialect, "a transaction with no Dialect is PostgreSQL")
		}

		id := s.mustEnqueue(t, Handle{Exec: tx}, "begins", flywheel.InsertOpts{})
		if commit {
			require.NoError(t, tx.Commit(s.ctx), "Commit")
			assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "jobs", id), "a committed transaction keeps its row")
		} else {
			require.NoError(t, tx.Rollback(s.ctx), "Rollback")
			assert.Zero(t, s.countIDs(t, s.Pool, "jobs", id), "a rolled-back transaction drops its row")
		}
	}
}

// lockWait is how long the suite lets a transaction wait for another one's lock.
const lockWait = 100 * time.Millisecond

// beginTakesTheWriteLock: on SQLite a transaction the pool begins is a write from
// its start, before its first statement, so a second one can't begin beside it.
func beginTakesTheWriteLock(t *testing.T, s *suite) {
	if s.Dialect != flywheel.DialectSQLite {
		t.Skip("only SQLite has one writer at a time: a PostgreSQL transaction locks the rows it writes")
	}
	b, ok := s.Pool.Exec.(flywheel.Beginner)
	if !ok {
		t.Skipf("Pool.Exec (%T) is not a flywheel.Beginner: the runtime begins no transaction on it", s.Pool.Exec)
	}
	first, err := b.Begin(s.ctx)
	require.NoError(t, err, "Begin")
	t.Cleanup(func() { _ = first.Rollback(context.Background()) })

	ctx, cancel := context.WithTimeout(s.ctx, lockWait)
	defer cancel()
	second, err := b.Begin(ctx)
	if err == nil {
		_ = second.Rollback(s.ctx)
	}
	require.Error(t, err, "a second transaction began beside an open one, so Begin took no write lock: "+
		"run BEGIN IMMEDIATE, or a claim that reads before it writes can fail with SQLITE_BUSY at any time")

	id := s.mustEnqueue(t, Handle{Exec: first}, "lock", flywheel.InsertOpts{})
	require.NoError(t, first.Commit(s.ctx), "the open transaction commits after another one was refused")
	assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "jobs", id), "its row is there")
	third, err := b.Begin(s.ctx)
	require.NoError(t, err, "Begin, once the first transaction has ended")
	require.NoError(t, third.Rollback(s.ctx), "Rollback")
}

// keyCase is one way a job can hold a key.
type keyCase struct {
	name        string
	opts        func(key string) flywheel.InsertOpts
	softDeleted bool
}

// keyCases are the holders a collision must name: a UniqueKey, a
// UniqueActiveKey, and a soft-deleted job still holding its UniqueKey.
func keyCases() []keyCase {
	unique := func(k string) flywheel.InsertOpts { return flywheel.InsertOpts{UniqueKey: k} }
	active := func(k string) flywheel.InsertOpts { return flywheel.InsertOpts{UniqueActiveKey: k} }
	return []keyCase{
		{"unique key", unique, false},
		{"unique active key", active, false},
		{"soft-deleted unique key holder", unique, true},
	}
}

// collisions: an insert that collides names the holder, on the pool and on a
// transaction, and the transaction stays usable.
func collisions(t *testing.T, s *suite) {
	s.createCallerTable(t)
	for i, kc := range keyCases() {
		t.Run(kc.name, func(t *testing.T) {
			key := fmt.Sprintf("collide-%d", i)
			holder := s.mustEnqueue(t, s.Pool, "holder", kc.opts(key))
			if kc.softDeleted {
				s.softDelete(t, holder)
			}

			_, err := s.enqueue(s.Pool, "dup", kc.opts(key))
			requireHolder(t, err, holder, key, "on the pool")

			tx := s.begin(t)
			_, err = s.enqueue(tx.Handle, "dup", kc.opts(key))
			requireHolder(t, err, holder, key, "on a transaction")
			require.NoError(t, s.writeCallerRow(tx.Handle, "after-"+key, ""), "the transaction is usable after the collision")
			require.NoError(t, tx.Commit(s.ctx), "the transaction commits after the collision")

			assert.EqualValues(t, 1, s.countIDs(t, s.Pool, "caller_rows", "after-"+key), "the caller's later write committed")
			assert.Zero(t, s.countKind(t, s.Pool, "dup"), "no colliding insert wrote a row")
		})
	}
}

// batchHolders are the pre-existing jobs a collision mix collides with.
type batchHolders struct{ key, activeKey, deleted string }

// newBatchHolders inserts the holders on the pool: one by UniqueKey, one by
// UniqueActiveKey, and one by UniqueKey that is then soft-deleted.
func (s *suite) newBatchHolders(t *testing.T) batchHolders {
	t.Helper()
	h := batchHolders{
		key:       s.mustEnqueue(t, s.Pool, "holder", flywheel.InsertOpts{UniqueKey: "batch-held"}),
		activeKey: s.mustEnqueue(t, s.Pool, "holder", flywheel.InsertOpts{UniqueActiveKey: "batch-active"}),
		deleted:   s.mustEnqueue(t, s.Pool, "holder", flywheel.InsertOpts{UniqueKey: "batch-deleted"}),
	}
	s.softDelete(t, h.deleted)
	return h
}

// collisionMix builds a batch of kind whose rows land or collide by position:
// fresh rows land; rows 1–3 collide with the holders; rows 5 and 7 collide with
// the siblings at 4 and 6, whose keys carry prefix so each mix has its own.
func collisionMix(kind, prefix string) []flywheel.BatchItem {
	return []flywheel.BatchItem{
		keyed(kind, flywheel.InsertOpts{}),
		keyed(kind, flywheel.InsertOpts{UniqueKey: "batch-held"}),
		keyed(kind, flywheel.InsertOpts{UniqueActiveKey: "batch-active"}),
		keyed(kind, flywheel.InsertOpts{UniqueKey: "batch-deleted"}),
		keyed(kind, flywheel.InsertOpts{UniqueKey: prefix + "sibling"}),
		keyed(kind, flywheel.InsertOpts{UniqueKey: prefix + "sibling"}),
		keyed(kind, flywheel.InsertOpts{UniqueActiveKey: prefix + "sibling-active"}),
		keyed(kind, flywheel.InsertOpts{UniqueActiveKey: prefix + "sibling-active"}),
		keyed(kind, flywheel.InsertOpts{}),
	}
}

// collisionMixLanded is how many rows of a collision mix land.
const collisionMixLanded = 4

// assertCollisionMix checks a collision mix's result: which rows landed, and,
// unless skip, the holder each skipped row names.
func assertCollisionMix(t *testing.T, res flywheel.BatchResult, h batchHolders, skip bool, where string) {
	t.Helper()
	require.Lenf(t, res.IDs, 9, "%s: IDs is aligned with the input", where)
	require.Lenf(t, res.ExistingIDs, 9, "%s: ExistingIDs is aligned with the input", where)
	holders := map[int]string{1: h.key, 2: h.activeKey, 3: h.deleted, 5: res.IDs[4], 7: res.IDs[6]}
	for i := range res.IDs {
		holder, skipped := holders[i]
		if !skipped {
			assert.NotEmptyf(t, res.IDs[i], "%s: row %d landed", where, i)
			assert.Emptyf(t, res.ExistingIDs[i], "%s: row %d landed, so it names no holder", where, i)
			continue
		}
		assert.Emptyf(t, res.IDs[i], "%s: row %d collided, so it has no id", where, i)
		if skip {
			assert.Emptyf(t, res.ExistingIDs[i], "%s: SkipDuplicates names no holder (row %d)", where, i)
		} else {
			assert.Equalf(t, holder, res.ExistingIDs[i], "%s: row %d names the job holding its key", where, i)
		}
	}
	assert.Equalf(t, collisionMixLanded, res.Inserted, "%s: Inserted", where)
	if skip {
		assert.Zerof(t, res.Skipped, "%s: SkipDuplicates does not count the collisions", where)
	} else {
		assert.Equalf(t, len(holders), res.Skipped, "%s: Skipped", where)
	}
}

// batchCollisions: a batch colliding with pre-existing holders, a soft-deleted
// holder and its own earlier siblings reports each collision, on the pool and on
// a transaction, which stays usable.
func batchCollisions(t *testing.T, s *suite) {
	s.createCallerTable(t)
	h := s.newBatchHolders(t)
	for _, skip := range []bool{false, true} {
		for _, onTx := range []bool{false, true} {
			where := "pool"
			if onTx {
				where = "transaction"
			}
			if skip {
				where += ", SkipDuplicates"
			}
			prefix := strings.ReplaceAll(where, ", ", "-") + "-"
			kind := "batch." + prefix

			handle, tx := s.Pool, Tx{}
			if onTx {
				tx = s.begin(t)
				handle = tx.Handle
			}
			res, err := s.insertMany(handle, collisionMix(kind, prefix), flywheel.BatchOpts{SkipDuplicates: skip})
			require.NoErrorf(t, err, "%s: a collision is never an error", where)
			assertCollisionMix(t, res, h, skip, where)
			if onTx {
				require.NoErrorf(t, s.writeCallerRow(handle, prefix+"after", ""), "%s: the transaction is usable after the batch", where)
				require.NoErrorf(t, tx.Commit(s.ctx), "%s: commit", where)
			}
			assert.EqualValuesf(t, collisionMixLanded, s.countKind(t, s.Pool, kind), "%s: the landed rows, and only they, exist", where)
		}
	}
}

// maxChunk is the most rows one InsertMany statement holds on each dialect, the
// published maximum a larger ChunkSize is clamped to.
var maxChunk = map[flywheel.Dialect]int{flywheel.DialectPostgres: 2730, flywheel.DialectSQLite: 1365}

// chunkSizes: one row per chunk gives the same result as the default, and a
// chunk at the dialect's maximum goes through.
func chunkSizes(t *testing.T, s *suite) {
	h := s.newBatchHolders(t)
	for _, size := range []int{1, 0} {
		where := fmt.Sprintf("ChunkSize %d", size)
		prefix := fmt.Sprintf("size-%d-", size)
		mix := collisionMix("chunks."+prefix, prefix)
		res, err := s.insertMany(s.Pool, mix, flywheel.BatchOpts{ChunkSize: size})
		require.NoError(t, err, where)
		assertCollisionMix(t, res, h, false, where)
		if size == 1 {
			assert.Equal(t, len(mix), res.Chunks, "ChunkSize 1 writes one chunk per row")
		} else {
			assert.Equal(t, 1, res.Chunks, "the default chunk holds the whole mix")
		}
	}

	// A ChunkSize far above the maximum is clamped to it, so two rows more than
	// the maximum take exactly two statements, the first holding the maximum. The
	// first and last rows collide, so a collision lands in each chunk.
	first := s.mustEnqueue(t, s.Pool, "holder", flywheel.InsertOpts{UniqueKey: "edge-first"})
	last := s.mustEnqueue(t, s.Pool, "holder", flywheel.InsertOpts{UniqueKey: "edge-last"})
	n := maxChunk[s.Dialect] + 2
	big := items("chunks.max", n)
	big[0].Opts.UniqueKey = "edge-first"
	big[n-1].Opts.UniqueKey = "edge-last"
	res, err := s.insertMany(s.Pool, big, flywheel.BatchOpts{ChunkSize: 1_000_000})
	require.NoError(t, err, "a ChunkSize above the maximum is clamped, not refused")
	assert.Equal(t, 2, res.Chunks, "a chunk at the maximum, then the two rows past it")
	assert.Equal(t, n-2, res.Inserted, "every row but the two collisions landed")
	assert.Equal(t, 2, res.Skipped)
	assert.Equal(t, first, res.ExistingIDs[0], "the collision in the first chunk names its holder")
	assert.Equal(t, last, res.ExistingIDs[n-1], "the collision in the last chunk names its holder")
	assert.EqualValues(t, n-2, s.countKind(t, s.Pool, "chunks.max"), "the rows that landed exist")
}

// jsonColumns: args, tags and metadata round-trip, and tags or metadata over the
// limits are refused, naming the field, before anything is written.
func jsonColumns(t *testing.T, s *suite) {
	args := []byte(`{"to":"a@example.com","n":7,"nested":{"ok":true,"list":[1,2,3]},"text":"é \"quoted\" \\ /"}`)
	opts := flywheel.InsertOpts{
		Tags:     []string{"reports", "nightly", "reports"},
		Metadata: map[string]any{"tenant": "t-1", "count": 3, "nested": map[string]any{"a": []any{1, "b"}}},
	}
	ref := s.reference(t, "json", args, opts)

	single, err := flywheel.Enqueue(s.ctx, s.Client, "json", args, s.Pool.insertOpts(opts))
	require.NoError(t, err, "Enqueue")
	res, err := s.insertMany(s.Pool, []flywheel.BatchItem{{Kind: "json", Args: args, Opts: opts}}, flywheel.BatchOpts{})
	require.NoError(t, err, "InsertMany")
	for how, id := range map[string]string{"Enqueue": single, "InsertMany": res.IDs[0]} {
		for _, col := range []string{"args", "tags", "metadata"} {
			query := "SELECT CAST(" + col + " AS TEXT) FROM jobs WHERE id = $1"
			assert.JSONEqf(t, s.text(t, s.Pool, query, ref), s.text(t, s.Pool, query, id),
				"jobs.%s written through %s matches the runtime's own row", col, how)
		}
		assert.JSONEqf(t, string(args), s.text(t, s.Pool, "SELECT CAST(args AS TEXT) FROM jobs WHERE id = $1", id),
			"jobs.args written through %s is the payload", how)
	}

	run, err := s.seedRun(s.Pool, flywheel.RunSeed{
		JobID: single, Attempt: 1, ExecutorID: executorID, Outcome: flywheel.OutcomeSuccess,
		Output: map[string]any{"records": 42, "note": "é"}, ErrorMessage: "upstream refused",
	})
	require.NoError(t, err, "SeedRun")
	assert.JSONEq(t, `{"records":42,"note":"é"}`,
		s.text(t, s.Pool, "SELECT CAST(output AS TEXT) FROM job_runs WHERE id = $1", run), "job_runs.output")
	assert.JSONEq(t, `{"message":"upstream refused"}`,
		s.text(t, s.Pool, "SELECT CAST(error_payload AS TEXT) FROM job_runs WHERE id = $1", run), "job_runs.error_payload")

	tooBig := flywheel.InsertOpts{Metadata: map[string]any{"blob": strings.Repeat("x", flywheel.MaxMetadataBytes)}}
	_, err = s.enqueue(s.Pool, "json.refused", tooBig)
	requireRefused(t, err, "metadata", "Enqueue with metadata over MaxMetadataBytes")

	tooMany := make([]string, flywheel.MaxTags+1)
	for i := range tooMany {
		tooMany[i] = fmt.Sprintf("tag-%d", i)
	}
	_, err = s.insertMany(s.Pool, []flywheel.BatchItem{
		keyed("json.refused", flywheel.InsertOpts{}), keyed("json.refused", flywheel.InsertOpts{Tags: tooMany}),
	}, flywheel.BatchOpts{})
	requireRefused(t, err, "tags", "InsertMany with an item over MaxTags")
	assert.Zero(t, s.countKind(t, s.Pool, "json.refused"), "a refused insert writes nothing, not even the valid items")
}

// requireRefused asserts err is a *flywheel.ValidationError naming field.
func requireRefused(t *testing.T, err error, field, what string) {
	t.Helper()
	var ve *flywheel.ValidationError
	require.ErrorAsf(t, err, &ve, "%s is refused with a *flywheel.ValidationError", what)
	assert.Equalf(t, field, ve.Field, "%s: the refusal names the field", what)
}

// nullColumns: the optional columns of a job inserted with no options, and of an
// unfinished seeded run, are NULL.
func nullColumns(t *testing.T, s *suite) {
	job := s.mustEnqueue(t, s.Pool, "nulls", flywheel.InsertOpts{})
	res, err := s.insertMany(s.Pool, items("nulls", 1), flywheel.BatchOpts{})
	require.NoError(t, err, "InsertMany")
	jobColumns := []string{
		"timeout_ms", "leased_until", "lease_token", "unique_key", "unique_active_key", "parent_job_id",
		"finalized_at", "barrier_kind", "barrier_spec", "deleted_at",
	}
	for how, id := range map[string]string{"Enqueue": job, "InsertMany": res.IDs[0]} {
		for _, col := range jobColumns {
			assert.EqualValuesf(t, 1, s.count(t, s.Pool, "SELECT count(*) FROM jobs WHERE id = $1 AND "+col+" IS NULL", id),
				"jobs.%s is NULL on a job inserted through %s with no options", col, how)
		}
	}

	run, err := s.seedRun(s.Pool, flywheel.RunSeed{JobID: job, Attempt: 1, ExecutorID: executorID})
	require.NoError(t, err, "SeedRun")
	runColumns := []string{
		"finished_at", "error_class", "error_message", "error_payload", "output", "duration_ms", "queue_wait_ms",
		"cost_micros", "error_fingerprint", "job_state", "progress", "progress_at",
	}
	for _, col := range runColumns {
		assert.EqualValuesf(t, 1, s.count(t, s.Pool, "SELECT count(*) FROM job_runs WHERE id = $1 AND "+col+" IS NULL", run),
			"job_runs.%s is NULL on an unfinished run", col)
	}
}

// timestamps: on PostgreSQL every timestamp keeps its instant to the
// microsecond; on SQLite each is stored as the same text the runtime writes.
func timestamps(t *testing.T, s *suite) {
	// 400 ns below the microsecond, so truncating and rounding agree.
	at := time.Date(2026, 3, 4, 5, 6, 7, 123456400, time.FixedZone("UTC-5", -5*60*60))
	finished := at.Add(1500 * time.Millisecond)

	job := s.mustEnqueue(t, s.Pool, "times", flywheel.InsertOpts{ScheduleAt: &at})
	res, err := s.insertMany(s.Pool, []flywheel.BatchItem{keyed("times", flywheel.InsertOpts{ScheduleAt: &at})}, flywheel.BatchOpts{})
	require.NoError(t, err, "InsertMany")
	run, err := s.seedRun(s.Pool, flywheel.RunSeed{
		JobID: job, Attempt: 1, ExecutorID: executorID, Outcome: flywheel.OutcomeSuccess,
		StartedAt: at, FinishedAt: &finished,
	})
	require.NoError(t, err, "SeedRun")
	assert.EqualValues(t, 1500, s.count(t, s.Pool, "SELECT duration_ms FROM job_runs WHERE id = $1", run), "job_runs.duration_ms")

	type stamp struct {
		table, column, id string
		want              time.Time
	}
	stamps := []stamp{
		{"jobs", "scheduled_at", job, at},
		{"jobs", "scheduled_at", res.IDs[0], at},
		{"job_runs", "started_at", run, at},
		{"job_runs", "created_at", run, at},
		{"job_runs", "finished_at", run, finished},
	}

	if s.Dialect == flywheel.DialectPostgres {
		for _, st := range stamps {
			var got time.Time
			require.NoErrorf(t, s.Pool.Exec.QueryRow(s.ctx, "SELECT "+st.column+" FROM "+st.table+" WHERE id = $1", st.id).Scan(&got),
				"read %s.%s", st.table, st.column)
			want := st.want.Truncate(time.Microsecond)
			assert.Truef(t, got.Equal(want), "%s.%s: stored %s, want %s to the microsecond", st.table, st.column,
				got.Format(time.RFC3339Nano), want.Format(time.RFC3339Nano))
		}
		return
	}

	// SQLite stores a timestamp as text, and the runtime's range reads compare
	// that text, so the adapter must write what the runtime writes: a job's
	// scheduled_at as given, and a run's timestamps in UTC.
	textOf := func(id string) string {
		return s.text(t, s.Pool, "SELECT CAST(scheduled_at AS TEXT) FROM jobs WHERE id = $1", id)
	}
	reference := func(v time.Time) string {
		return textOf(s.reference(t, "times.reference", nil, flywheel.InsertOpts{ScheduleAt: &v}))
	}
	want := map[string]string{
		"jobs.scheduled_at":    reference(at),
		"job_runs.started_at":  reference(at.UTC()),
		"job_runs.created_at":  reference(at.UTC()),
		"job_runs.finished_at": reference(finished.UTC()),
	}
	for _, st := range stamps {
		column := st.table + "." + st.column
		got := s.text(t, s.Pool, "SELECT CAST("+st.column+" AS TEXT) FROM "+st.table+" WHERE id = $1", st.id)
		assert.Equalf(t, want[column], got, "%s is stored as the text the runtime writes", column)
	}
}

// errorMapping: a duplicate run maps to ErrRunAlreadyRecorded, and a write on a
// finished transaction fails without being taken for a collision.
func errorMapping(t *testing.T, s *suite) {
	const noIndex = "; if the duplicate was accepted, the factory's database lacks the runtime's indexes " +
		"(flywheel.InstallIndexes installs job_runs_job_attempt)"
	job := s.mustEnqueue(t, s.Pool, "errors", flywheel.InsertOpts{})
	_, err := s.seedRun(s.Pool, flywheel.RunSeed{JobID: job, Attempt: 1, ExecutorID: executorID})
	require.NoError(t, err, "SeedRun")
	_, err = s.seedRun(s.Pool, flywheel.RunSeed{JobID: job, Attempt: 1, ExecutorID: "other"})
	require.ErrorIs(t, err, flywheel.ErrRunAlreadyRecorded, "a second run for one attempt, on the pool"+noIndex)

	tx := s.begin(t)
	_, err = s.seedRun(tx.Handle, flywheel.RunSeed{JobID: job, Attempt: 2, ExecutorID: executorID})
	require.NoError(t, err, "SeedRun on a transaction")
	_, err = s.seedRun(tx.Handle, flywheel.RunSeed{JobID: job, Attempt: 2, ExecutorID: "other"})
	require.ErrorIs(t, err, flywheel.ErrRunAlreadyRecorded, "a second run for one attempt, on a transaction"+noIndex)
	require.NoError(t, tx.Rollback(s.ctx), "rollback after the duplicate")
	assert.Zero(t, s.count(t, s.Pool, "SELECT count(*) FROM job_runs WHERE job_id = $1 AND attempt = 2", job),
		"the rolled-back run is gone")

	done := s.begin(t)
	require.NoError(t, done.Commit(s.ctx), "commit an empty transaction")
	_, err = s.enqueue(done.Handle, "errors.finished", flywheel.InsertOpts{UniqueKey: "finished-tx"})
	assertNotCollision(t, err, "Enqueue on a finished transaction")
	_, err = s.insertMany(done.Handle, items("errors.finished", 2), flywheel.BatchOpts{})
	assertNotCollision(t, err, "InsertMany on a finished transaction")
	_, err = s.seedRun(done.Handle, flywheel.RunSeed{JobID: job, Attempt: 3, ExecutorID: executorID})
	assertNotCollision(t, err, "SeedRun on a finished transaction")
	assert.Zero(t, s.countKind(t, s.Pool, "errors.finished"), "nothing was written on the finished transaction")
}

// assertNotCollision asserts err is an error and not one of the collisions.
func assertNotCollision(t *testing.T, err error, what string) {
	t.Helper()
	require.Errorf(t, err, "%s fails", what)
	assert.Falsef(t, errors.Is(err, flywheel.ErrAlreadyEnqueued), "%s is not a unique-key collision: %v", what, err)
	assert.Falsef(t, errors.Is(err, flywheel.ErrRunAlreadyRecorded), "%s is not a duplicate run: %v", what, err)
}

// contextCancellation: a cancelled context surfaces as context.Canceled from
// every write, on the pool and on a transaction, and writes nothing.
func contextCancellation(t *testing.T, s *suite) {
	job := s.mustEnqueue(t, s.Pool, "cancel.parent", flywheel.InsertOpts{})
	cancelled, cancel := context.WithCancel(s.ctx)
	cancel()

	check := func(h Handle, where string) {
		_, err := flywheel.Enqueue(cancelled, s.Client, "cancel", []byte(`{}`), h.insertOpts(flywheel.InsertOpts{}))
		assert.ErrorIsf(t, err, context.Canceled, "Enqueue %s", where)
		_, err = flywheel.InsertMany(cancelled, s.Client, items("cancel", 2), h.batchOpts(flywheel.BatchOpts{}))
		assert.ErrorIsf(t, err, context.Canceled, "InsertMany %s", where)
		_, err = flywheel.SeedRun(cancelled, h.Exec, flywheel.RunSeed{JobID: job, Attempt: 1, ExecutorID: executorID})
		assert.ErrorIsf(t, err, context.Canceled, "SeedRun %s", where)
	}
	check(s.Pool, "on the pool")
	assert.Zero(t, s.countKind(t, s.Pool, "cancel"), "a cancelled insert writes nothing")
	assert.Zero(t, s.count(t, s.Pool, "SELECT count(*) FROM job_runs WHERE job_id = $1", job), "a cancelled seed writes nothing")

	tx := s.begin(t)
	check(tx.Handle, "on a transaction")
	require.NoError(t, tx.Rollback(s.ctx), "rollback")
}

// statementCount: on an executor the runtime writes through, a keyed chunk is one
// statement, plus one read only when a row collided and SkipDuplicates is unset.
func statementCount(t *testing.T, s *suite) {
	s.mustEnqueue(t, s.Pool, "holder", flywheel.InsertOpts{UniqueKey: "count-held"})
	tx := s.begin(t)
	counter := &countingExecutor{Executor: tx.Exec}
	h := Handle{Exec: counter}

	steps := []struct {
		what string
		want int
		run  func() error
	}{
		{"a single insert", 1, func() error {
			_, err := s.enqueue(h, "count", flywheel.InsertOpts{})
			return err
		}},
		{"a keyed chunk with no collision", 1, func() error {
			_, err := s.insertMany(h, []flywheel.BatchItem{
				keyed("count", flywheel.InsertOpts{UniqueKey: "count-a"}),
				keyed("count", flywheel.InsertOpts{UniqueActiveKey: "count-b"}),
				keyed("count", flywheel.InsertOpts{}),
			}, flywheel.BatchOpts{})
			return err
		}},
		{"a chunk with a collision (the insert, then the holder read)", 2, func() error {
			_, err := s.insertMany(h, []flywheel.BatchItem{
				keyed("count", flywheel.InsertOpts{UniqueKey: "count-held"}),
				keyed("count", flywheel.InsertOpts{UniqueKey: "count-c"}),
			}, flywheel.BatchOpts{})
			return err
		}},
		{"a chunk with a collision under SkipDuplicates", 1, func() error {
			_, err := s.insertMany(h, []flywheel.BatchItem{
				keyed("count", flywheel.InsertOpts{UniqueKey: "count-held"}),
				keyed("count", flywheel.InsertOpts{UniqueKey: "count-d"}),
			}, flywheel.BatchOpts{SkipDuplicates: true})
			return err
		}},
	}
	for _, step := range steps {
		before := counter.n
		require.NoError(t, step.run(), step.what)
		assert.Equalf(t, step.want, counter.n-before, "%s costs %d statement(s)", step.what, step.want)
	}
	require.NoError(t, tx.Rollback(s.ctx), "rollback")
}
