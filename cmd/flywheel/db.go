package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"

	_ "github.com/glebarez/go-sqlite" // the pure-Go SQLite driver, registered as "sqlite"
	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/pgxexec"
)

// database is an open database: the executor the commands hand the library,
// the driver its runners claim through, the dialect, and how to close the pool
// under them.
type database struct {
	ex      flywheel.Executor
	driver  flywheel.Driver
	dialect flywheel.Dialect
	close   func()
}

// sqliteConns is how many connections the pool on a SQLite file opens at most, and keeps.
//
// The number does not follow runtime.concurrency. The runtime's writes take turns, so one
// connection writes for all the jobs that run, and the commands and requests of those
// jobs use none. The other three are for reads, which don't wait for a write: the
// scheduler's, a command's, and those of a metrics scrape, whose number is not serve's to
// choose, and which should not open more and more connections.
const sqliteConns = 4

// sqliteInMemory is the db.sqlite of a database that is in no file and ends with its
// process.
const sqliteInMemory = ":memory:"

// openDB opens the database the config selects and pings it, so a database
// that cannot be reached or written fails here, naming it, and a connect that
// waits ends with ctx. A non-empty Postgres DSN wins, opened as a pgx pool sized
// for serve's workers; otherwise a hardened, WAL-mode SQLite file is opened
// (sqliteDSN), on a pool of sqliteConns connections.
func openDB(ctx context.Context, cfg *Config) (*database, error) {
	if cfg.DB.Postgres != "" {
		poolCfg, err := postgresPoolConfig(
			cfg.DB.Postgres, len(cfg.Runtime.runnerQueues(flywheel.DialectPostgres)), cfg.Runtime.Concurrency,
		)
		if err != nil {
			return nil, fmt.Errorf("open postgres: %w", err)
		}
		pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
		if err != nil {
			return nil, fmt.Errorf("open postgres: %w", err)
		}
		if err = pool.Ping(ctx); err != nil {
			pool.Close()
			return nil, fmt.Errorf("open postgres: %w", err)
		}
		ex := pgxexec.Wrap(pool)
		return &database{
			ex: ex, driver: flywheel.NewPostgresDriver(ex), dialect: flywheel.DialectPostgres, close: pool.Close,
		}, nil
	}

	path, err := sqlitePath(cfg)
	if err != nil {
		return nil, err
	}
	if mkErr := os.MkdirAll(filepath.Dir(path), 0o750); mkErr != nil {
		return nil, fmt.Errorf("create sqlite dir: %w", mkErr)
	}
	sqlDB, err := openSQLitePool(path)
	if err != nil {
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	if err = sqlDB.PingContext(ctx); err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	ex := flywheel.WrapSQL(sqlDB)
	driver, err := flywheel.NewSQLiteDriver(ex)
	if err != nil {
		_ = sqlDB.Close()
		return nil, fmt.Errorf("open sqlite %s: %w", path, err)
	}
	return &database{
		ex: ex, driver: driver, dialect: flywheel.DialectSQLite, close: func() { _ = sqlDB.Close() },
	}, nil
}

// openSQLitePool returns the pool on the SQLite file at path, or on a database in memory.
// It opens no connection.
func openSQLitePool(path string) (*sql.DB, error) {
	sqlDB, err := sql.Open("sqlite", sqliteDSN(path))
	if err != nil {
		return nil, err
	}
	conns := sqliteConns
	if path == sqliteInMemory {
		conns = 1 // each connection to it would open a database of its own
	}
	sqlDB.SetMaxOpenConns(conns)
	sqlDB.SetMaxIdleConns(conns)
	return sqlDB, nil
}

// postgresPoolConfig parses dsn into the pool serve runs on. The pool holds at
// least one connection per worker and one for the claim loop of each of
// runners, plus one for the scheduler, so no worker queues for a connection;
// pgx's default, or a pool_max_conns the DSN sets, is kept when it is larger. Its
// error leaves out pgx's, which quotes the DSN and misses the password in some of them.
// pgx caches each statement's plan per connection, as it does by default.
func postgresPoolConfig(dsn string, runners, concurrency int) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, errors.New("db.postgres is not a valid connection string; its text is not shown, since it can hold a password")
	}
	// Bounding each factor first keeps the product inside an int64.
	perRunner := int64(min(concurrency, math.MaxInt32-1)) + 1
	floor := int64(min(runners, math.MaxInt32))*perRunner + 1
	cfg.MaxConns = max(cfg.MaxConns, int32(min(floor, math.MaxInt32))) //nolint:gosec // min bounds it to an int32
	return cfg, nil
}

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
// timeout for a write that finds another process writing, immediate transactions,
// and foreign keys on. The pragmas use glebarez/go-sqlite's
// `_pragma=` query syntax (a pure-Go driver built on modernc.org/sqlite, so the
// release needs no CGO).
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
