package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/glebarez/sqlite"
	flywheel "github.com/mrz1836/go-flywheel"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	gormlogger "gorm.io/gorm/logger"
)

// openDB opens the database the config selects and returns it with the matching
// flywheel.Driver. A non-empty Postgres DSN wins; otherwise a hardened, WAL-mode
// SQLite file is opened (single writer, busy-timeout, immediate transactions).
func openDB(cfg *Config) (*gorm.DB, flywheel.Driver, error) {
	gcfg := &gorm.Config{Logger: gormlogger.Default.LogMode(gormlogger.Silent)}

	if cfg.DB.Postgres != "" {
		gdb, err := gorm.Open(postgres.Open(cfg.DB.Postgres), gcfg)
		if err != nil {
			return nil, nil, fmt.Errorf("open postgres: %w", err)
		}
		return gdb, flywheel.NewPostgresDriver(executorOf(gdb)), nil
	}

	path, err := sqlitePath(cfg)
	if err != nil {
		return nil, nil, err
	}
	if mkErr := os.MkdirAll(filepath.Dir(path), 0o750); mkErr != nil {
		return nil, nil, fmt.Errorf("create sqlite dir: %w", mkErr)
	}
	gdb, err := gorm.Open(sqlite.Open(sqliteDSN(path)), gcfg)
	if err != nil {
		return nil, nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	sqlDB, err := gdb.DB()
	if err != nil {
		return nil, nil, fmt.Errorf("sqlite handle: %w", err)
	}
	// SQLite is a single writer; one connection serializes writes cleanly and
	// pairs with the enforced Concurrency 1.
	sqlDB.SetMaxOpenConns(1)
	return gdb, flywheel.NewSQLiteDriver(executorOf(gdb)), nil
}

// executorOf adapts a GORM handle to the executor the library takes: the
// handle's own connection pool, or the transaction it is in.
func executorOf(db *gorm.DB) flywheel.Executor {
	dialect := flywheel.DialectPostgres
	if db.Name() == "sqlite" {
		dialect = flywheel.DialectSQLite
	}
	ex := flywheel.WrapSQL(db.Statement.ConnPool, flywheel.WithDialect(dialect))
	if b, ok := db.Statement.ConnPool.(gorm.ConnPoolBeginner); ok {
		return &gormPool{Executor: ex, beginner: b, dialect: dialect}
	}
	return ex
}

// gormPool is the executor over a GORM connection pool that begins its
// transactions the way GORM asks rather than the way database/sql does, such
// as one that records or hooks each statement. WrapSQL runs its statements but
// cannot begin a transaction on it, so gormPool begins one through the pool,
// and that transaction's statements pass through the pool's wrapper too.
type gormPool struct {
	flywheel.Executor

	beginner gorm.ConnPoolBeginner
	dialect  flywheel.Dialect
}

// Dialect implements flywheel.DialectProvider.
func (p *gormPool) Dialect() flywheel.Dialect { return p.dialect }

// Begin implements flywheel.Beginner.
func (p *gormPool) Begin(ctx context.Context) (flywheel.TxExecutor, error) {
	conn, err := p.beginner.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	tx, ok := conn.(gorm.TxCommitter)
	if !ok {
		return nil, gorm.ErrInvalidTransaction
	}
	return &gormTx{Executor: flywheel.WrapSQL(conn, flywheel.WithDialect(p.dialect)), tx: tx, dialect: p.dialect}, nil
}

// gormTx is a transaction a gormPool began.
type gormTx struct {
	flywheel.Executor

	tx      gorm.TxCommitter
	dialect flywheel.Dialect
}

// Dialect implements flywheel.DialectProvider.
func (t *gormTx) Dialect() flywheel.Dialect { return t.dialect }

// Commit implements flywheel.TxExecutor.
func (t *gormTx) Commit(context.Context) error { return t.tx.Commit() }

// Rollback implements flywheel.TxExecutor.
func (t *gormTx) Rollback(context.Context) error { return t.tx.Rollback() }

// sqlitePath resolves the configured SQLite file path, expanding a leading ~ and
// defaulting to a per-user state file.
func sqlitePath(cfg *Config) (string, error) {
	path := cfg.DB.SQLite
	if path == "" {
		dir, err := os.UserConfigDir()
		if err != nil {
			return "", fmt.Errorf("resolve user config dir: %w", err)
		}
		return filepath.Join(dir, "flywheel", "flywheel.db"), nil
	}
	return expandHome(path)
}

// sqliteDSN builds the hardened DSN: WAL journaling for concurrent reads, a busy
// timeout to absorb the brief claim lock, immediate transactions for the
// serialized claim, and foreign keys on. The pragmas use modernc/glebarez's
// `_pragma=` query syntax (the pure-Go driver, so the release needs no CGO).
func sqliteDSN(path string) string {
	return "file:" + path +
		"?_pragma=journal_mode(WAL)" +
		"&_pragma=busy_timeout(5000)" +
		"&_pragma=synchronous(NORMAL)" +
		"&_pragma=foreign_keys(1)" +
		"&_txlock=immediate"
}

// expandHome expands a leading ~/ in a path to the user's home directory.
func expandHome(path string) (string, error) {
	if path == "~" || strings.HasPrefix(path, "~/") {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve home dir: %w", err)
		}
		if path == "~" {
			return home, nil
		}
		return filepath.Join(home, path[2:]), nil
	}
	return path, nil
}

// isSQLite reports whether the config targets SQLite (no Postgres DSN).
func isSQLite(cfg *Config) bool { return cfg.DB.Postgres == "" }
