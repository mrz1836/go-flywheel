//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
)

// fakeExecutor stands in for a pool or a transaction: it runs nothing and
// notes each call it receives, so a test can see the statementLog pass every
// call on unchanged. It cannot begin a transaction; a fakePool can.
type fakeExecutor struct {
	dialect flywheel.Dialect
	calls   *[]string
}

func (f fakeExecutor) note(call string) { *f.calls = append(*f.calls, call) }

func (f fakeExecutor) Dialect() flywheel.Dialect { return f.dialect }

func (f fakeExecutor) Exec(_ context.Context, query string, _ ...any) (int64, error) {
	f.note("exec " + query)
	return 1, nil
}

func (f fakeExecutor) Query(_ context.Context, query string, _ ...any) (flywheel.Rows, error) {
	f.note("query " + query)
	return nil, errors.New("fake rows")
}

func (f fakeExecutor) QueryRow(_ context.Context, query string, _ ...any) flywheel.Row {
	f.note("query row " + query)
	return nil
}

// fakePool is a fakeExecutor that begins fakeTx transactions.
type fakePool struct{ fakeExecutor }

func (p fakePool) Begin(context.Context) (flywheel.TxExecutor, error) {
	p.note("begin")
	return fakeTx(p), nil
}

// fakeTx is a transaction a fakePool began.
type fakeTx struct{ fakeExecutor }

func (t fakeTx) Commit(context.Context) error {
	t.note("commit")
	return nil
}

func (t fakeTx) Rollback(context.Context) error {
	t.note("rollback")
	return nil
}

// TestStatementLogRecordsAndPassesOnEveryCall proves the recording executor's
// contract without a database: each statement is recorded as it was sent, its
// values the very ones bound, and handed on unchanged; a transaction it begins
// records into the same log, as do BEGIN, COMMIT and ROLLBACK; the dialect is
// the wrapped executor's; and a transaction cannot begin another.
func TestStatementLogRecordsAndPassesOnEveryCall(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	var calls []string
	log := newStatementLog(fakePool{fakeExecutor{dialect: flywheel.DialectSQLite, calls: &calls}})
	if got := log.Dialect(); got != flywheel.DialectSQLite {
		t.Errorf("Dialect() = %q, want the wrapped executor's", got)
	}

	if n, err := log.Exec(ctx, "UPDATE t SET a = $1 WHERE b = $10", "x", 10); err != nil || n != 1 {
		t.Fatalf("Exec = %d, %v: the wrapped executor's result must come back", n, err)
	}
	if _, err := log.Query(ctx, "SELECT $1", 2); err == nil || err.Error() != "fake rows" {
		t.Fatalf("Query: the wrapped executor's error must come back, got %v", err)
	}
	_ = log.QueryRow(ctx, "SELECT 3")

	tx, err := log.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, ok := tx.(flywheel.Beginner); ok {
		t.Error("a transaction the log began must not begin another: the runtime opens a savepoint on it instead")
	}
	if p, ok := tx.(flywheel.DialectProvider); !ok || p.Dialect() != flywheel.DialectSQLite {
		t.Error("a transaction the log began must keep the wrapped executor's dialect")
	}
	_, _ = tx.Exec(ctx, "SAVEPOINT flywheel_sp_1")
	_, _ = tx.Exec(ctx, "INSERT INTO t VALUES ($1)", "in tx")
	_, _ = tx.Exec(ctx, "RELEASE SAVEPOINT flywheel_sp_1")
	if err = tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	tx, err = log.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	_ = tx.QueryRow(ctx, "SELECT 4")
	if err = tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	wantCalls := []string{
		"exec UPDATE t SET a = $1 WHERE b = $10", "query SELECT $1", "query row SELECT 3",
		"begin", "exec SAVEPOINT flywheel_sp_1", "exec INSERT INTO t VALUES ($1)", "exec RELEASE SAVEPOINT flywheel_sp_1",
		"commit", "begin", "query row SELECT 4", "rollback",
	}
	if !slices.Equal(calls, wantCalls) {
		t.Errorf("the wrapped executor received\n%q\nwant\n%q", calls, wantCalls)
	}

	recorded := log.statements()
	var queries []string
	for _, s := range recorded {
		queries = append(queries, s.query)
	}
	wantQueries := []string{
		"UPDATE t SET a = $1 WHERE b = $10", "SELECT $1", "SELECT 3",
		"BEGIN", "SAVEPOINT flywheel_sp_1", "INSERT INTO t VALUES ($1)", "RELEASE SAVEPOINT flywheel_sp_1",
		"COMMIT", "BEGIN", "SELECT 4", "ROLLBACK",
	}
	if !slices.Equal(queries, wantQueries) {
		t.Fatalf("recorded\n%q\nwant\n%q", queries, wantQueries)
	}
	if args := recorded[0].args; len(args) != 2 || args[0] != "x" || args[1] != 10 {
		t.Errorf("the first statement's values = %#v, want the two it bound", args)
	}
	if args := recorded[5].args; len(args) != 1 || args[0] != "in tx" {
		t.Errorf("the transaction's insert values = %#v, want the one it bound", args)
	}
	for i, s := range recorded {
		if s.at.IsZero() {
			t.Errorf("statement %d carries no time", i)
		}
		if i > 0 && s.at.Before(recorded[i-1].at) {
			t.Errorf("statement %d is recorded before the one sent ahead of it", i)
		}
		if strings.HasPrefix(s.query, "BEGIN") || s.query == "COMMIT" || s.query == "ROLLBACK" {
			if len(s.args) != 0 {
				t.Errorf("%s must be recorded with no values, got %#v", s.query, s.args)
			}
		}
	}
}

// TestStatementLogRefusesToBeginOnATransaction proves a log over an executor
// that cannot begin a transaction says so, rather than pretending to.
func TestStatementLogRefusesToBeginOnATransaction(t *testing.T) {
	t.Parallel()

	var calls []string
	log := newStatementLog(fakeExecutor{calls: &calls})
	if _, err := log.Begin(context.Background()); err == nil {
		t.Fatal("Begin on a log over an executor that cannot begin must fail")
	}
	if got := log.Dialect(); got != flywheel.DialectPostgres {
		t.Errorf("Dialect() = %q: an executor that names none is PostgreSQL", got)
	}
	if len(calls) != 0 || len(log.statements()) != 0 {
		t.Errorf("a refused Begin must send and record nothing: calls %q, recorded %d", calls, len(log.statements()))
	}
}

// TestStatementLogRecordsPoolAndTransactionStatementsPostgres proves the stats
// explain sees what a call sends, on a real pool: statements on the pool, each
// statement of a transaction begun on the log, the savepoint the runtime opens
// inside a transaction it is handed, nested in one of the test's own, and the
// COMMIT and ROLLBACK that end the two transactions, in the order sent and
// with $n placeholders as the runtime wrote them. The committed job is there
// afterward and the rolled-back one is not, so the log passed both ends on.
func TestStatementLogRecordsPoolAndTransactionStatementsPostgres(t *testing.T) {
	dsn := requireDSN(t)
	ctx := context.Background()

	admin, err := openPool(dsn, 2)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	defer closePool(admin)
	schema := newSchemaName()
	if err = createSchema(ctx, admin, schema); err != nil {
		t.Fatalf("createSchema: %v", err)
	}
	defer func() { _ = dropSchema(ctx, admin, schema) }()
	db, err := openPool(withSearchPath(dsn, schema), 2)
	if err != nil {
		t.Fatalf("openPool: %v", err)
	}
	defer closePool(db)
	if err = installSchema(ctx, db, IndexesFull, StorageDefault); err != nil {
		t.Fatalf("installSchema: %v", err)
	}

	log := newStatementLog(db.ex)
	if got := log.Dialect(); got != flywheel.DialectPostgres {
		t.Errorf("Dialect() = %q, want postgres", got)
	}
	var one int
	if err = log.QueryRow(ctx, "SELECT $1::int", 1).Scan(&one); err != nil || one != 1 {
		t.Fatalf("a read on the pool: %d, %v", one, err)
	}
	if _, err = log.Exec(ctx, "SELECT 2"); err != nil {
		t.Fatalf("a statement on the pool: %v", err)
	}

	tx, err := log.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	rows, err := tx.Query(ctx, "SELECT 3")
	if err != nil {
		t.Fatalf("a read in the transaction: %v", err)
	}
	for rows.Next() {
	}
	if err = errors.Join(rows.Err(), rows.Close()); err != nil {
		t.Fatalf("a read in the transaction: %v", err)
	}
	if _, err = tx.Exec(ctx, "SAVEPOINT loadtest_outer"); err != nil {
		t.Fatalf("SAVEPOINT: %v", err)
	}
	// A client on the transaction writes a batch in a savepoint of its own.
	res, err := flywheel.InsertMany(ctx, flywheel.NewClient(tx), []flywheel.BatchItem{{Kind: "record.commit"}}, flywheel.BatchOpts{})
	if err != nil || res.Inserted != 1 {
		t.Fatalf("InsertMany in the transaction: %+v, %v", res, err)
	}
	if _, err = tx.Exec(ctx, "RELEASE SAVEPOINT loadtest_outer"); err != nil {
		t.Fatalf("RELEASE SAVEPOINT: %v", err)
	}
	if err = tx.Commit(ctx); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	tx, err = log.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if _, err = flywheel.Enqueue(ctx, flywheel.NewClient(log), "record.rollback", nil, flywheel.InsertOpts{Exec: tx}); err != nil {
		t.Fatalf("Enqueue in the transaction: %v", err)
	}
	if err = tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback: %v", err)
	}

	for kind, want := range map[string]int64{"record.commit": 1, "record.rollback": 0} {
		var n int64
		if err = db.ex.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE kind = $1", kind).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", kind, err)
		}
		if n != want {
			t.Errorf("%d %s jobs, want %d: the transaction did not end as recorded", n, kind, want)
		}
	}

	// The runtime's own writes are folded into one entry per run of them, so
	// the sequence states what the test controls and where the runtime's
	// statements fall in it, whatever their number.
	const runtime = "<runtime>"
	own := []string{"SELECT $1::int", "SELECT 2", "SELECT 3", "SAVEPOINT loadtest_outer", "RELEASE SAVEPOINT loadtest_outer"}
	recorded := log.statements()
	var got []string
	placeholders := false
	for _, s := range recorded {
		q := strings.TrimSpace(s.query)
		switch {
		case slices.Contains(own, q), q == "BEGIN", q == "COMMIT", q == "ROLLBACK",
			strings.HasPrefix(q, "SAVEPOINT flywheel_sp_"), strings.HasPrefix(q, "RELEASE SAVEPOINT flywheel_sp_"):
		default:
			placeholders = placeholders || (strings.Contains(q, "$1") && len(s.args) > 0)
			q = runtime
		}
		got = append(got, q)
	}
	got = slices.Compact(got)
	want := []string{
		"SELECT $1::int", "SELECT 2",
		"BEGIN", "SELECT 3", "SAVEPOINT loadtest_outer",
		"SAVEPOINT flywheel_sp_1", runtime, "RELEASE SAVEPOINT flywheel_sp_1",
		"RELEASE SAVEPOINT loadtest_outer", "COMMIT",
		"BEGIN", runtime, "ROLLBACK",
	}
	if !slices.Equal(got, want) {
		t.Errorf("recorded\n%q\nwant\n%q", got, want)
	}
	if len(recorded) == 0 || len(recorded[0].args) != 1 || recorded[0].args[0] != 1 {
		t.Errorf("the first statement must be recorded with the value it bound")
	}
	if !placeholders {
		t.Error("the runtime's statements must be recorded as it wrote them, $n placeholders and their values apart")
	}
}
