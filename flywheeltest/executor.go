package flywheeltest

import (
	"context"
	"fmt"

	core "github.com/mrz1836/go-flywheel/internal/core"
	"gorm.io/gorm"
)

// ExecutorOf adapts a GORM handle to the executor go-flywheel takes, as a host
// that opened its database with GORM wraps it: the statements run on the
// handle's own connection pool, or the transaction it is in, not through GORM.
//
// It reads the handle's connection afresh for every statement, so a statement
// hook installed on the handle after a component was built still sees that
// component's statements. Over a pool it begins each transaction through GORM,
// on the pool and whatever wraps it, and lends a connection for Migrate's
// lock; over a transaction it does neither, so the runtime opens a savepoint
// in it. Two calls on one handle return equal executors.
func ExecutorOf(db *gorm.DB) core.Executor {
	dialect := core.DialectPostgres
	if db.Name() == "sqlite" {
		dialect = core.DialectSQLite
	}
	h := gormHandle{db: db, dialect: dialect}
	if _, inTx := db.Statement.ConnPool.(gorm.TxCommitter); inTx {
		return h
	}
	return gormPoolHandle{gormHandle: h}
}

// gormHandle runs each statement on the connection its GORM handle holds when
// the statement runs.
type gormHandle struct {
	db      *gorm.DB
	dialect core.Dialect
}

// conn adapts the handle's current connection.
func (h gormHandle) conn() core.Executor {
	return core.WrapSQL(h.db.Statement.ConnPool, core.WithDialect(h.dialect))
}

// Dialect implements core.DialectProvider.
func (h gormHandle) Dialect() core.Dialect { return h.dialect }

// Exec implements core.Executor.
func (h gormHandle) Exec(ctx context.Context, sql string, args ...any) (int64, error) {
	return h.conn().Exec(ctx, sql, args...)
}

// Query implements core.Executor.
func (h gormHandle) Query(ctx context.Context, sql string, args ...any) (core.Rows, error) {
	return h.conn().Query(ctx, sql, args...)
}

// QueryRow implements core.Executor.
func (h gormHandle) QueryRow(ctx context.Context, sql string, args ...any) core.Row {
	return h.conn().QueryRow(ctx, sql, args...)
}

// gormPoolHandle is a gormHandle over a pool: it begins transactions through
// GORM and lends connections.
type gormPoolHandle struct {
	gormHandle
}

// Begin implements core.Beginner: GORM begins the transaction on the handle's
// pool, through whatever wraps it, and the statements in it bypass GORM.
func (p gormPoolHandle) Begin(ctx context.Context) (core.TxExecutor, error) {
	tx := p.db.WithContext(ctx).Begin()
	if tx.Error != nil {
		return nil, tx.Error
	}
	if _, ok := tx.Statement.ConnPool.(core.SQLConn); !ok {
		_ = tx.Rollback().Error
		return nil, fmt.Errorf("flywheeltest: the gorm transaction's connection (%T) cannot run plain statements",
			tx.Statement.ConnPool)
	}
	return gormTxHandle{gormHandle: gormHandle{db: tx, dialect: p.dialect}}, nil
}

// PinConn implements core.ConnPinner: one connection of the handle's
// database/sql pool, as WrapSQL over that pool lends it.
func (p gormPoolHandle) PinConn(ctx context.Context) (core.PinnedConn, error) {
	sqlDB, err := p.db.DB()
	if err != nil {
		return nil, err
	}
	return core.WrapSQL(sqlDB, core.WithDialect(p.dialect)).(core.ConnPinner).PinConn(ctx)
}

// gormTxHandle is a transaction a gormPoolHandle began, ended through GORM.
type gormTxHandle struct {
	gormHandle
}

// Commit implements core.TxExecutor.
func (t gormTxHandle) Commit(context.Context) error { return t.db.Commit().Error }

// Rollback implements core.TxExecutor.
func (t gormTxHandle) Rollback(context.Context) error { return t.db.Rollback().Error }
