package core

import (
	"context"
	"database/sql"
	"sync"
	"testing"

	_ "github.com/glebarez/go-sqlite" // the SQLite database/sql driver the fixtures open, registered as "sqlite"
	"gorm.io/gorm"
)

// testDB is a test's database: the executor the runtime takes, over a
// database/sql pool, with a slot for a statement hook (hookStatements), and the
// pool itself, for a test that closes, caps or inspects it. It is what WrapSQL
// over the pool is to the runtime: it reports the pool's dialect, begins
// transactions and lends connections. Every database fixture in the package
// returns one.
type testDB struct {
	*hookedPool

	sql *sql.DB

	gormOnce sync.Once
	gormDB   *gorm.DB
}

// newTestDB is the testDB over db.
func newTestDB(db *sql.DB) *testDB {
	return &testDB{hookedPool: newHookedPool(WrapSQL(db).(pinningPool), &hookSlot{}), sql: db}
}

// openTestDB opens dsn with the named database/sql driver, closes the pool
// when the test ends, and returns the testDB over it.
func openTestDB(t testing.TB, driver, dsn string) *testDB {
	t.Helper()
	db, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatalf("open %s database: %v", driver, err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return newTestDB(db)
}

// session returns a handle on db's pool with a hook slot of its own, so a hook
// installed on it sees only the statements sent through it.
func (db *testDB) session() *testDB {
	return &testDB{hookedPool: newHookedPool(db.pool, &hookSlot{}), sql: db.sql}
}

// testDBOf returns the test database ex is, looking through the wrappers the
// runtime puts around the executor it is given, and fails the test when ex is
// not one.
func testDBOf(t testing.TB, ex Executor) *testDB {
	t.Helper()
	if db := findTestDB(ex); db != nil {
		return db
	}
	t.Fatalf("%T is not a test database", ex)
	return nil
}

// findTestDB returns the test database ex is, through the runtime's wrappers,
// or nil.
func findTestDB(ex Executor) *testDB {
	for {
		switch e := ex.(type) {
		case *testDB:
			return e
		case *sqliteTimes:
			ex = e.ex
		case *sqliteTimesPool:
			ex = e.ex
		default:
			return nil
		}
	}
}

// sqlDBOf returns the pool under the test database ex is.
func sqlDBOf(t testing.TB, ex Executor) *sql.DB {
	t.Helper()
	return testDBOf(t, ex).sql
}

// beginTx begins a transaction on db and rolls it back when the test ends if
// the test leaves it open.
func beginTx(t testing.TB, db Executor) TxExecutor {
	t.Helper()
	b, ok := db.(Beginner)
	if !ok {
		t.Fatalf("%T cannot begin a transaction", db)
	}
	tx, err := b.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}
