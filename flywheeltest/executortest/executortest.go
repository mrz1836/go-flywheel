package executortest

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// caseTimeout bounds one behavior, so a write that waits on a lock it can never
// get fails the subtest instead of hanging the run. It is generous because a
// chunk at SQLite's maximum binds 24,570 values, which some SQLite drivers bind
// in time quadratic in their count: seconds on a fast machine, far longer under
// the race detector on a small CI runner.
const caseTimeout = 5 * time.Minute

// Factory opens a fresh database for one subtest and registers its cleanup on t.
type Factory func(t *testing.T) DB

// DB is one database the suite runs a behavior on.
type DB struct {
	// Dialect is the database's SQL dialect.
	Dialect flywheel.Dialect
	// Client enqueues onto the database. The suite inserts its reference rows
	// through it with no executor, and the runtime's other calls through it
	// with the handle's executor.
	Client *flywheel.Client
	// Pool is the database's connection pool.
	Pool Handle
	// Begin opens a transaction on the database. When it is nil, Pool.Exec must
	// be a flywheel.Beginner, and the suite opens transactions through it.
	Begin func(t *testing.T) Tx
}

// Handle is a pool or a transaction as the suite drives it.
type Handle struct {
	// Exec runs the suite's own statements: its reads, and the caller's writes.
	// Unless Bind is set, the runtime's writes go through it as well, as
	// InsertOpts.Exec and BatchOpts.Exec. A seeded run always goes through it,
	// as SeedRun's database.
	Exec flywheel.Executor
	// Bind, when set, routes the runtime's writes instead of Exec. It is for an
	// adapter the runtime reaches through other options; Exec must then reach
	// the same connection or transaction.
	Bind Binder
}

// Tx is a transaction the suite writes on, with the calls that end it.
type Tx struct {
	Handle
	// Commit commits the transaction.
	Commit func(ctx context.Context) error
	// Rollback rolls the transaction back.
	Rollback func(ctx context.Context) error
}

// Binder routes the runtime's writes to a handle by setting the options each
// call takes.
type Binder interface {
	// BindInsert sets the options of an Insert or Enqueue.
	BindInsert(opts *flywheel.InsertOpts)
	// BindBatch sets the options of an InsertMany.
	BindBatch(opts *flywheel.BatchOpts)
	// BindSeed sets the options of a SeedRun.
	BindSeed(seed *flywheel.RunSeed)
}

// behavior is one subtest of the suite.
type behavior struct {
	name string
	run  func(t *testing.T, s *suite)
}

// behaviors lists the suite in the order Run runs it.
func behaviors() []behavior {
	return []behavior{
		{"transaction commit", transactionCommit},
		{"transaction rollback", transactionRollback},
		{"pool", poolWrites},
		{"pool begins", poolBegins},
		{"collisions", collisions},
		{"batch collisions", batchCollisions},
		{"chunk sizes", chunkSizes},
		{"json", jsonColumns},
		{"null columns", nullColumns},
		{"timestamps", timestamps},
		{"errors", errorMapping},
		{"context cancellation", contextCancellation},
		{"statement count", statementCount},
	}
}

// Run runs every behavior of the suite as a subtest of t, each on a fresh
// database from open.
func Run(t *testing.T, open Factory) {
	t.Helper()
	for _, b := range behaviors() {
		t.Run(b.name, func(t *testing.T) {
			b.run(t, newSuite(t, open(t)))
		})
	}
}

// suite is one behavior's database and the context its calls run under.
type suite struct {
	DB

	// ctx bounds every call of the behavior by caseTimeout.
	ctx context.Context
}

// newSuite checks what the factory returned and bounds the behavior's calls.
func newSuite(t *testing.T, db DB) *suite {
	t.Helper()
	require.NotNil(t, db.Client, "the factory returned no Client")
	require.NotNil(t, db.Pool.Exec, "the factory returned no Pool.Exec: the suite reads through it")
	require.Contains(t, []flywheel.Dialect{flywheel.DialectPostgres, flywheel.DialectSQLite}, db.Dialect,
		"the factory returned an unknown dialect")
	ctx, cancel := context.WithTimeout(context.Background(), caseTimeout)
	t.Cleanup(cancel)
	return &suite{DB: db, ctx: ctx}
}

// begin opens a transaction: through the factory's Begin, else through the
// pool's Beginner. It is rolled back on cleanup if the behavior leaves it open.
func (s *suite) begin(t *testing.T) Tx {
	t.Helper()
	var tx Tx
	if s.Begin != nil {
		tx = s.Begin(t)
		require.NotNil(t, tx.Exec, "Begin returned a Tx with no Exec")
		require.NotNil(t, tx.Commit, "Begin returned a Tx with no Commit")
		require.NotNil(t, tx.Rollback, "Begin returned a Tx with no Rollback")
	} else {
		b, ok := s.Pool.Exec.(flywheel.Beginner)
		require.Truef(t, ok, "DB.Begin is nil and Pool.Exec (%T) is not a flywheel.Beginner: the suite cannot open a transaction", s.Pool.Exec)
		ex, err := b.Begin(s.ctx)
		require.NoError(t, err, "Pool.Exec.Begin")
		tx = Tx{Handle: Handle{Exec: ex}, Commit: ex.Commit, Rollback: ex.Rollback}
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// insertOpts routes an insert to h.
func (h Handle) insertOpts(opts flywheel.InsertOpts) flywheel.InsertOpts {
	if h.Bind != nil {
		h.Bind.BindInsert(&opts)
	} else {
		opts.Exec = h.Exec
	}
	return opts
}

// batchOpts routes a batch to h.
func (h Handle) batchOpts(opts flywheel.BatchOpts) flywheel.BatchOpts {
	if h.Bind != nil {
		h.Bind.BindBatch(&opts)
	} else {
		opts.Exec = h.Exec
	}
	return opts
}

// runSeed sets the options of a seeded run on h, through its Binder when it has
// one. The run itself is written through h.Exec, SeedRun's database.
func (h Handle) runSeed(seed flywheel.RunSeed) flywheel.RunSeed {
	if h.Bind != nil {
		h.Bind.BindSeed(&seed)
	}
	return seed
}

// enqueue inserts one job of kind on h.
func (s *suite) enqueue(h Handle, kind string, opts flywheel.InsertOpts) (string, error) {
	return flywheel.Enqueue(s.ctx, s.Client, kind, []byte(`{}`), h.insertOpts(opts))
}

// mustEnqueue is enqueue for a write the behavior depends on.
func (s *suite) mustEnqueue(t *testing.T, h Handle, kind string, opts flywheel.InsertOpts) string {
	t.Helper()
	id, err := s.enqueue(h, kind, opts)
	require.NoErrorf(t, err, "Enqueue %s", kind)
	return id
}

// insertMany inserts items on h.
func (s *suite) insertMany(h Handle, items []flywheel.BatchItem, opts flywheel.BatchOpts) (flywheel.BatchResult, error) {
	return flywheel.InsertMany(s.ctx, s.Client, items, h.batchOpts(opts))
}

// seedRun writes one run on h, through h.Exec.
func (s *suite) seedRun(h Handle, seed flywheel.RunSeed) (string, error) {
	return flywheel.SeedRun(s.ctx, h.Exec, h.runSeed(seed))
}

// reference inserts a job through the Client with no executor: the row the
// runtime writes on its own, which an adapter's row is compared against.
func (s *suite) reference(t *testing.T, kind string, args []byte, opts flywheel.InsertOpts) string {
	t.Helper()
	id, err := flywheel.Enqueue(s.ctx, s.Client, kind, args, opts)
	require.NoError(t, err, "the reference insert through the Client with no executor")
	return id
}

// count runs a SELECT count(*) on h.
func (s *suite) count(t *testing.T, h Handle, query string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoErrorf(t, h.Exec.QueryRow(s.ctx, query, args...).Scan(&n), "read: %s", query)
	return n
}

// countIDs counts the rows of table among ids.
func (s *suite) countIDs(t *testing.T, h Handle, table string, ids ...string) int64 {
	t.Helper()
	placeholders := make([]string, len(ids))
	args := make([]any, len(ids))
	for i, id := range ids {
		placeholders[i] = fmt.Sprintf("$%d", i+1)
		args[i] = id
	}
	return s.count(t, h, "SELECT count(*) FROM "+table+" WHERE id IN ("+strings.Join(placeholders, ", ")+")", args...)
}

// countKind counts the jobs of kind.
func (s *suite) countKind(t *testing.T, h Handle, kind string) int64 {
	t.Helper()
	return s.count(t, h, "SELECT count(*) FROM jobs WHERE kind = $1", kind)
}

// text reads one value as text on h.
func (s *suite) text(t *testing.T, h Handle, query string, args ...any) string {
	t.Helper()
	var v string
	require.NoErrorf(t, h.Exec.QueryRow(s.ctx, query, args...).Scan(&v), "read: %s", query)
	return v
}

// createCallerTable creates the table the caller's own writes go to. Its run_id
// references job_runs, which PostgreSQL enforces.
func (s *suite) createCallerTable(t *testing.T) {
	t.Helper()
	_, err := s.Pool.Exec.Exec(s.ctx, "CREATE TABLE caller_rows (id TEXT PRIMARY KEY, run_id TEXT REFERENCES job_runs (id))")
	require.NoError(t, err, "create the caller's table")
}

// writeCallerRow writes one row of the caller's own on h, referencing runID
// unless it is empty.
func (s *suite) writeCallerRow(h Handle, id, runID string) error {
	var run any
	if runID != "" {
		run = runID
	}
	_, err := h.Exec.Exec(s.ctx, "INSERT INTO caller_rows (id, run_id) VALUES ($1, $2)", id, run)
	return err
}

// softDelete marks a job deleted, as a host's soft delete does.
func (s *suite) softDelete(t *testing.T, id string) {
	t.Helper()
	n, err := s.Pool.Exec.Exec(s.ctx, "UPDATE jobs SET deleted_at = $1 WHERE id = $2", time.Now().UTC(), id)
	require.NoError(t, err, "soft-delete the holder")
	require.EqualValues(t, 1, n, "soft-delete the holder")
}

// items builds n jobs of kind with no options, each carrying its index.
func items(kind string, n int) []flywheel.BatchItem {
	out := make([]flywheel.BatchItem, n)
	for i := range out {
		out[i] = flywheel.BatchItem{Kind: kind, Args: fmt.Appendf(nil, `{"n":%d}`, i)}
	}
	return out
}

// keyed builds one job of kind carrying opts.
func keyed(kind string, opts flywheel.InsertOpts) flywheel.BatchItem {
	return flywheel.BatchItem{Kind: kind, Args: []byte(`{}`), Opts: opts}
}

// requireHolder asserts err is the collision naming holder by key.
func requireHolder(t *testing.T, err error, holder, key, where string) {
	t.Helper()
	var already *flywheel.AlreadyEnqueuedError
	require.ErrorAsf(t, err, &already, "%s: a unique-key collision returns *flywheel.AlreadyEnqueuedError", where)
	assert.ErrorIsf(t, err, flywheel.ErrAlreadyEnqueued, "%s: the collision unwraps to ErrAlreadyEnqueued", where)
	assert.Equalf(t, holder, already.ExistingID, "%s: the collision names the job holding the key", where)
	assert.Equalf(t, key, already.Key, "%s: the collision names the key", where)
}

// countingExecutor counts the statements sent through an Executor. It forwards
// the dialect and nothing else, so a batch handed it writes on it directly.
type countingExecutor struct {
	flywheel.Executor

	n int
}

// Dialect forwards the wrapped executor's dialect.
func (c *countingExecutor) Dialect() flywheel.Dialect {
	if p, ok := c.Executor.(flywheel.DialectProvider); ok {
		return p.Dialect()
	}
	return flywheel.DialectPostgres
}

// Exec counts, then runs.
func (c *countingExecutor) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	c.n++
	return c.Executor.Exec(ctx, sql, args...)
}

// Query counts, then runs.
func (c *countingExecutor) Query(ctx context.Context, sql string, args ...any) (flywheel.Rows, error) {
	c.n++
	return c.Executor.Query(ctx, sql, args...)
}

// QueryRow counts, then runs.
func (c *countingExecutor) QueryRow(ctx context.Context, sql string, args ...any) flywheel.Row {
	c.n++
	return c.Executor.QueryRow(ctx, sql, args...)
}
