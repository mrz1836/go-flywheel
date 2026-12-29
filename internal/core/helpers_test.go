package core

import (
	"context"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newBareSQLite opens a fresh SQLite database with NO schema applied: a file in
// the test's temp directory, configured as the runbook asks a host to configure
// one. It is the open half every SQLite fixture in the package shares, so the DSN
// and the cleanup are written once: newDB migrates on top of it,
// newDBWithIndexKinds installs a reduced schema on top of it, and the migrate
// tests use it directly to exercise Migrate from scratch.
//
// Cleanup runs in reverse, so the pool closes before its directory is removed.
func newBareSQLite(t testing.TB) *testDB {
	t.Helper()
	// The directory is named after the test, and a second case of one name has a
	// # in it, which ends the path of a file: URI unless it is escaped.
	path := url.URL{Path: filepath.Join(t.TempDir(), "flywheel.db")}
	db := openTestDB(t, "sqlite", "file:"+path.EscapedPath()+
		"?_pragma=journal_mode(WAL)"+
		"&_pragma=busy_timeout(5000)"+
		"&_pragma=synchronous(NORMAL)"+
		"&_pragma=foreign_keys(1)"+
		"&_txlock=immediate")
	// The first connection puts the new file in WAL mode. Two that race to do it
	// don't wait for each other: one fails with "database is locked".
	if err := db.sql.PingContext(t.Context()); err != nil {
		t.Fatalf("newBareSQLite: open: %v", err)
	}
	return db
}

// newDB builds a fresh SQLite database carrying the runtime's full production
// schema — every table and every index, exactly what a host gets from Migrate. It
// is the default fixture for the package's functional tests.
//
// # Why the whole schema, not a reduced one
//
// The schema comes from Migrate rather than from a local DDL list so it cannot
// drift: there is one installer, every real caller uses it (cmd/flywheel/serve.go,
// the examples, and every host whose schema the library owns), and a test fixture
// that installs something else is testing a database that does not exist anywhere.
//
// Concretely, an index-reduced fixture makes a passing test prove something
// other than what it says. Without jobs_ready the claim runs as a sequential
// scan, so "the claim returns the highest-priority job" proves the ORDER BY
// works, not that the index serves it. Without job_runs_job_attempt — which is
// correctness-bearing, see IndexSet — nothing enforces one audit row per attempt,
// which is the invariant planFinalize's free-snooze reasoning rests on.
//
// The standing rule that follows: no test file in this package carries local
// index DDL. A test that wants a deliberately reduced schema calls
// newDBWithIndexKinds and says at the call site why.
//
// # The pool is a host's
//
// The database is a WAL file, and the pool is left uncapped: a runner, its
// heartbeat and a scheduler can write while the test reads, each on a connection
// of its own. The file takes one write transaction at a time, and one begun on the
// pool is a write from its start. While it is open, a write sent on the pool
// instead of on the transaction waits five seconds, and fails with "database is
// locked"; a read on the pool sees what was committed before it.
//
// A test about an in-memory database calls newSingleConnMemoryDB.
func newDB(t testing.TB) *testDB {
	t.Helper()
	db := newBareSQLite(t)
	if err := Migrate(t.Context(), db); err != nil {
		t.Fatalf("newDB: migrate: %v", err)
	}
	return db
}

// newDBWithIndexKinds builds a SQLite database whose schema carries only the named
// index kinds — the tables from the schema files, then the IndexSet entries
// matching kinds and nothing else. Passing no kinds yields a schema with no
// indexes at all.
//
// It exists to quantify what a kind is worth, and it is derived from IndexSet so
// it cannot drift from the real set. No functional test may use it: a test that
// asserts behavior on a reduced schema asserts it about a database no host runs.
func newDBWithIndexKinds(t testing.TB, kinds ...IndexKind) *testDB {
	t.Helper()
	db := newBareSQLite(t)
	installTablesFromMigrations(t, db)
	applyIndexKinds(t, db, kinds...)
	return db
}

// applyIndexKinds applies exactly the IndexSet entries for db's dialect whose
// Kind appears in kinds, and reports how many it applied. It fails the test when
// the selection is empty, because a comparison against an empty subset proves
// nothing about the subset.
func applyIndexKinds(t testing.TB, db Executor, kinds ...IndexKind) int {
	t.Helper()
	dialect := string(dialectOf(db))
	set, err := IndexSet(dialect)
	if err != nil {
		t.Fatalf("applyIndexKinds: IndexSet(%q): %v", dialect, err)
	}
	want := make(map[IndexKind]bool, len(kinds))
	for _, k := range kinds {
		want[k] = true
	}
	applied := 0
	for _, idx := range set {
		if !want[idx.Kind] {
			continue
		}
		if _, err := db.Exec(context.Background(), idx.DDL); err != nil {
			t.Fatalf("applyIndexKinds: create index %s: %v", idx.Name, err)
		}
		applied++
	}
	if len(kinds) > 0 && applied == 0 {
		t.Fatalf("applyIndexKinds: %v matched no index; the comparison would be vacuous", kinds)
	}
	return applied
}

// newRunner builds a SQLite-backed Runner. Tests that need a custom registry
// pre-populate it before calling.
func newRunner(t testing.TB, db Executor, reg *Registry) *Runner {
	t.Helper()
	runner, err := NewRunner(RunnerConfig{
		DB:            db,
		Driver:        noGraceSQLiteDriver(db),
		Registry:      reg,
		Queues:        []string{"default", "periodic"},
		ExecutorClass: "local",
		Concurrency:   1,
	})
	if err != nil {
		t.Fatalf("newRunner: %v", err)
	}
	return runner
}

// runToIdle drains the queue and fails the test on any error.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first convention used by the test helpers
func runToIdle(t testing.TB, ctx context.Context, r *Runner) {
	t.Helper()
	if err := r.RunUntilIdle(ctx); err != nil {
		t.Fatalf("runToIdle: %v", err)
	}
}

// clockCtx returns a ctx carrying clk so scheduler-driven tests get a
// deterministic clock.
func clockCtx(ctx context.Context, clk clock.Clock) context.Context {
	return clock.WithClock(ctx, clk)
}

// newScheduler builds a Scheduler over db with the default cadences, failing the
// test on a construction error.
//
// It exists so a test whose subject is a tick, a sweep, or a prune does not
// carry three lines of construction error handling that its assertion never
// reads. The construction contract itself — what is required, and that the
// dialect selects a Driver — is asserted directly in scheduler_driver_test.go,
// which is where a reader should look for it.
func newScheduler(t testing.TB, db Executor) *Scheduler {
	t.Helper()
	s, err := NewScheduler(SchedulerConfig{DB: db, Client: NewClient(db), Driver: noGraceSQLiteDriver(db)})
	if err != nil {
		t.Fatalf("newScheduler: %v", err)
	}
	return s
}

// newSchedulerCfg builds a Scheduler from cfg and fails the test on a
// construction error. A nil Driver is noGraceSQLiteDriver here, not the default
// NewScheduler selects, whose sweep waits out a grace.
func newSchedulerCfg(t testing.TB, cfg SchedulerConfig) *Scheduler {
	t.Helper()
	if cfg.Driver == nil && cfg.DB != nil {
		cfg.Driver = noGraceSQLiteDriver(cfg.DB)
	}
	s, err := NewScheduler(cfg)
	if err != nil {
		t.Fatalf("newSchedulerCfg: %v", err)
	}
	return s
}

// newSingleConnMemoryDB opens a bare `:memory:` SQLite database capped at one
// connection, which is the shape an embedding host's test boundary uses: each
// pooled connection to a bare `:memory:` DSN gets its own private empty
// database, so the cap is not a tuning choice but a correctness requirement.
func newSingleConnMemoryDB(t *testing.T) *testDB {
	t.Helper()
	db := openTestDB(t, "sqlite", ":memory:")
	db.sql.SetMaxOpenConns(1)
	require.NoError(t, Migrate(t.Context(), db))
	return db
}

// rwRunner builds a single-concurrency Runner on db's dialect that claims every executor
// class on the default and periodic queues, with a tight poll interval so
// backoff/snooze scenarios drain fast. The optional mutators tweak the config
// (backoff base, observer, default timeout, ...). It is the generic observed
// runner the real-world scenarios, the observer suite, and the supersede suite
// all build on.
func rwRunner(t testing.TB, db Executor, reg *Registry, mutators ...func(*RunnerConfig)) *Runner {
	t.Helper()
	var driver Driver
	if dialectOf(db) == DialectPostgres {
		driver = NewPostgresDriverWithOptions(db, DriverOpts{ReclaimGrace: -1})
	} else {
		driver = noGraceSQLiteDriver(db)
	}
	cfg := RunnerConfig{
		DB:            db,
		Driver:        driver,
		Registry:      reg,
		Queues:        []string{"default", "periodic"},
		ExecutorClass: "local",
		ClaimAnyClass: true,
		Concurrency:   1,
		PollInterval:  2 * time.Millisecond,
	}
	for _, m := range mutators {
		m(&cfg)
	}
	r, err := NewRunner(cfg)
	if err != nil {
		t.Fatalf("rwRunner: %v", err)
	}
	return r
}

// noGraceSQLiteDriver is a SQLite driver whose sweep reclaims a lease the moment
// it expires, for the many tests that expire a lease by a second or a minute and
// sweep at once. The grace itself is tested in reclaim_grace_test.go.
func noGraceSQLiteDriver(db Executor) Driver {
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: DriverOpts{ReclaimGrace: -1}, SkipPragmaCheck: true})
	if err != nil {
		panic(err)
	}
	return d
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db Executor) Driver {
	t.Helper()
	d, err := NewSQLiteDriver(db)
	if err != nil {
		t.Fatalf("build the SQLite driver: %v", err)
	}
	return d
}

// assertAbout compares the times of a synctest bubble. Nothing waits there, but the SQLite
// driver may sleep for a microsecond now and then, which moves the bubble's clock.
func assertAbout(t *testing.T, want, got time.Duration, msg ...any) {
	t.Helper()
	assert.InDelta(t, want.Seconds(), got.Seconds(), 0.1, msg...)
}
