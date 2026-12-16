package core

import (
	"context"
	"fmt"

	"gorm.io/gorm"
)

// execOf adapts a test's GORM handle to the executor the runtime takes, as a
// host that opened its database with GORM wraps it (docs/DATABASE.md, "Using a
// GORM handle"): the statements run on the handle's connection pool, or the
// transaction it is in, not through GORM.
//
// The executor reads the handle's connection afresh for every statement, so a
// statement hook a test installs on the handle after building a component
// (stmthook.Install swaps the handle's pool) sees that component's statements
// too. Over a pool it begins each transaction through GORM, on the handle's own
// pool and its wrappers, and lends a connection for Migrate's lock; over a
// transaction it is neither, so the runtime opens a savepoint in it. It is a
// comparable value, so two wraps of one handle are the same executor.
func execOf(db *gorm.DB) Executor {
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

// gormOf returns the GORM handle under an executor execOf built, looking
// through the SQLite time wrappers, for a test that installs a statement hook
// on, or closes, the database a component was configured with.
func gormOf(ex Executor) *gorm.DB {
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
			panic(fmt.Sprintf("gormOf: %T is not an executor execOf built", ex))
		}
	}
}
