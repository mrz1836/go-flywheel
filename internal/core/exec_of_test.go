package core

import (
	"context"
	"database/sql"
	"fmt"
	"sync"

	"github.com/glebarez/sqlite"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// execOf returns the executor of x: x itself when it is one, or, for a GORM
// handle, an adapter that runs the handle's statements on its connection pool
// or the transaction it is in (execOfGORM). It bridges the tests while their
// GORM builder calls move to plain SQL.
func execOf(x any) Executor {
	switch v := x.(type) {
	case Executor:
		return v
	case *gorm.DB:
		return execOfGORM(v)
	}
	panic(fmt.Sprintf("execOf: %T is neither an executor nor a GORM handle", x))
}

// execOfGORM adapts a test's GORM handle to the executor the runtime takes, as a
// host that opened its database with GORM wraps it (docs/DATABASE.md, "Using a
// GORM handle"): the statements run on the handle's connection pool, or the
// transaction it is in, not through GORM.
//
// The executor reads the handle's connection afresh for every statement. Over a
// pool it begins each transaction through GORM, on the handle's own pool and
// its wrappers, and lends a connection for Migrate's lock; over a transaction
// it is neither, so the runtime opens a savepoint in it. It is a comparable
// value, so two wraps of one handle are the same executor.
func execOfGORM(db *gorm.DB) Executor {
	dialect := DialectPostgres
	if db.Name() == "sqlite" {
		dialect = DialectSQLite
	}
	h := gormHandle{db: db, dialect: dialect}
	if _, inTx := db.Statement.ConnPool.(gorm.TxCommitter); inTx {
		return withSQLiteTimes(h)
	}
	return withSQLiteTimes(gormPoolHandle{gormHandle: h})
}

// gormOf returns a GORM handle on x's connection: x itself when it is one, the
// handle on a test database's pool (testDB.gorm), a handle on the transaction
// an executor runs on, or the handle under an executor execOfGORM built. Its
// statements reach no statement hook. It bridges the tests while their GORM
// builder calls move to plain SQL.
func gormOf(x any) *gorm.DB {
	switch v := x.(type) {
	case *gorm.DB:
		return v
	case Executor:
		if db := findTestDB(v); db != nil {
			return db.gorm()
		}
		if tx := sqlTxOf(v); tx != nil {
			return gormOnTx(dialectOf(v), tx)
		}
		if g := gormOfHandle(v); g != nil {
			return g
		}
	}
	panic(fmt.Sprintf("gormOf: %T has no GORM handle", x))
}

// gormOfHandle returns the GORM handle under an executor execOfGORM built,
// looking through the SQLite time wrappers, or nil.
func gormOfHandle(ex Executor) *gorm.DB {
	for {
		switch e := ex.(type) {
		case *sqliteTimes:
			ex = e.ex
		case *sqliteTimesPool:
			ex = e.ex
		case gormPoolHandle:
			return e.db
		case gormHandle:
			return e.db
		default:
			return nil
		}
	}
}

// sqlTxOf returns the *sql.Tx an executor runs on, looking through the
// runtime's and the tests' wrappers, or nil.
func sqlTxOf(ex Executor) *sql.Tx {
	for {
		switch e := ex.(type) {
		case *hookedTx:
			ex = e.tx
		case *sqliteTimesTx:
			ex = e.tx
		case *sqliteTimes:
			ex = e.ex
		case *txScope:
			ex = e.ex
		case *sqlTx:
			return e.tx
		default:
			return nil
		}
	}
}

// gormTxHandles caches the GORM handle gormOnTx opened on each transaction.
//
//nolint:gochecknoglobals // a cache the tests share while they move off GORM
var gormTxHandles sync.Map

// gormOnTx returns a GORM handle in the transaction tx, in dialect d. GORM sees
// it as a transaction, so a Transaction on it is a savepoint.
func gormOnTx(d Dialect, tx *sql.Tx) *gorm.DB {
	if g, ok := gormTxHandles.Load(tx); ok {
		return g.(*gorm.DB)
	}
	g, err := openGORM(gormDialector(d, tx), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		panic(fmt.Sprintf("gormOnTx: %v", err))
	}
	gormTxHandles.Store(tx, g)
	return g
}

// gormDialector is the GORM dialector of d over conn.
func gormDialector(d Dialect, conn gorm.ConnPool) gorm.Dialector {
	if d == DialectSQLite {
		return &sqlite.Dialector{Conn: conn}
	}
	return postgres.New(postgres.Config{Conn: conn})
}

// gorm returns the GORM handle on db's pool, opened on first use. Its
// statements reach no statement hook.
func (db *testDB) gorm() *gorm.DB {
	db.gormOnce.Do(func() {
		g, err := openGORM(gormDialector(db.Dialect(), db.sql), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
		if err != nil {
			panic(fmt.Sprintf("testDB.gorm: %v", err))
		}
		db.gormDB = g
	})
	return db.gormDB
}

// gormHandle runs each statement on the connection its GORM handle holds when
// the statement runs.
type gormHandle struct {
	db      *gorm.DB
	dialect Dialect
}

// conn adapts the handle's current connection.
func (h gormHandle) conn() Executor {
	return WrapSQL(h.db.Statement.ConnPool, WithDialect(h.dialect))
}

// Dialect implements DialectProvider.
func (h gormHandle) Dialect() Dialect { return h.dialect }

// Exec implements Executor.
func (h gormHandle) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	return h.conn().Exec(ctx, sql, args...)
}

// Query implements Executor.
func (h gormHandle) Query(ctx context.Context, sql string, args ...any) (Rows, error) {
	return h.conn().Query(ctx, sql, args...)
}

// QueryRow implements Executor.
func (h gormHandle) QueryRow(ctx context.Context, sql string, args ...any) Row {
	return h.conn().QueryRow(ctx, sql, args...)
}

// gormPoolHandle is a gormHandle over a pool: it begins transactions through
// GORM and lends connections.
type gormPoolHandle struct {
	gormHandle
}

// Begin implements Beginner: GORM begins the transaction on the handle's pool,
// through whatever wraps it, and the statements in it bypass GORM.
func (p gormPoolHandle) Begin(ctx context.Context) (TxExecutor, error) {
	tx := p.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return nil, tx.Error
	}
	if _, ok := tx.Statement.ConnPool.(SQLConn); !ok {
		_ = tx.Rollback().Error
		return nil, fmt.Errorf("the gorm transaction's connection (%T) cannot run plain statements", tx.Statement.ConnPool)
	}
	return gormTxHandle{gormHandle: gormHandle{db: tx, dialect: p.dialect}}, nil
}

// PinConn implements ConnPinner: one connection of the handle's database/sql
// pool, as WrapSQL over that pool lends it.
func (p gormPoolHandle) PinConn(ctx context.Context) (PinnedConn, error) {
	sqlDB, err := p.db.DB()
	if err != nil {
		return nil, err
	}
	return WrapSQL(sqlDB, WithDialect(p.dialect)).(ConnPinner).PinConn(ctx)
}

// gormTxHandle is a transaction a gormPoolHandle began, ended through GORM.
type gormTxHandle struct {
	gormHandle
}

// Commit implements TxExecutor.
func (t gormTxHandle) Commit(context.Context) error { return t.db.Commit().Error }

// Rollback implements TxExecutor.
func (t gormTxHandle) Rollback(context.Context) error { return t.db.Rollback().Error }

// explainedSQL returns query with args written into it, for a test that re-runs
// a captured statement as it ran. On SQLite the statement is first rebound to
// the ? placeholders GORM's Explain fills in.
func explainedSQL(db Executor, query string, args []any) string {
	if dialectOf(db) == DialectSQLite {
		query = rebindQuestion(query)
	}
	return gormOf(db).Explain(query, args...)
}
