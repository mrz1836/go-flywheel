package core

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// verifySQLitePragmas checks the connection pragmas the serialized claim cannot
// run without, returning ErrSQLitePragma (naming the pragma and the value it
// needs) on the first failure. inMemory reports an in-memory database, which the
// caller exempts from its warnings.
//
// A file database must be in WAL so readers do not block the claim's writer. An
// in-memory database cannot use WAL and is exempt from that one requirement, but
// it needs a pool of one connection: another one opens a database of its own,
// or, with a shared cache, one whose writers fail at once rather than wait for
// each other. Only WrapSQL over a *sql.DB can be asked how many it may open; any
// other executor is not refused for it.
//
// Every database needs a positive busy_timeout, to absorb the brief claim lock
// instead of failing with SQLITE_BUSY, and a synchronous level of NORMAL or FULL,
// with which a power loss leaves the file sound. NORMAL can lose the last commits
// to one, and FULL loses none. A crash of the process alone loses none with either.
//
// Beyond that it reads pragmas only, so it makes no assumption about the driver
// or how the connection was opened.
func verifySQLitePragmas(ex Executor) (inMemory bool, err error) {
	journalMode, err := sqlitePragma[string](ex, "journal_mode")
	if err != nil {
		return false, fmt.Errorf("%w: reading journal_mode: %w", ErrSQLitePragma, err)
	}
	file, err := sqliteDatabaseFile(ex)
	if err != nil {
		return false, fmt.Errorf("%w: reading database_list: %w", ErrSQLitePragma, err)
	}
	// A file may keep its journal in memory, and a temporary database on disk has
	// no name, so neither says it alone.
	inMemory = file == "" && strings.EqualFold(journalMode, "memory")
	if inMemory && !hasOneConnection(ex) {
		return false, fmt.Errorf(
			"%w: an in-memory database needs SetMaxOpenConns(1), since another connection to it can open a database of its own",
			ErrSQLitePragma,
		)
	}
	if !inMemory && !strings.EqualFold(journalMode, "wal") {
		return false, fmt.Errorf(
			"%w: journal_mode is %q, want wal — open with _pragma=journal_mode(WAL) in the DSN, or _journal_mode=WAL for mattn/go-sqlite3",
			ErrSQLitePragma, journalMode,
		)
	}

	busyTimeout, err := sqlitePragma[int](ex, "busy_timeout")
	if err != nil {
		return false, fmt.Errorf("%w: reading busy_timeout: %w", ErrSQLitePragma, err)
	}
	if busyTimeout <= 0 {
		return false, fmt.Errorf(
			"%w: busy_timeout is %d, want > 0 — open with _pragma=busy_timeout(5000) in the DSN, or _busy_timeout=5000 for mattn/go-sqlite3",
			ErrSQLitePragma, busyTimeout,
		)
	}

	synchronous, err := sqlitePragma[int](ex, "synchronous")
	if err != nil {
		return false, fmt.Errorf("%w: reading synchronous: %w", ErrSQLitePragma, err)
	}
	// With 0, OFF, SQLite never waits for the disk, so a power loss can corrupt the
	// file, and every job in it with it. 1 is NORMAL and 2 is FULL.
	if synchronous != 1 && synchronous != 2 {
		return false, fmt.Errorf(
			"%w: synchronous is %d, want NORMAL(1) or FULL(2); with OFF(0) a power loss can corrupt the file",
			ErrSQLitePragma, synchronous,
		)
	}

	return inMemory, nil
}

// sqliteDatabaseFile returns the path of the file ex's main database is in, or
// "" when it has none.
func sqliteDatabaseFile(ex Executor) (string, error) {
	rows, err := ex.Query(context.Background(), "PRAGMA database_list")
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			seq  int
			name string
			file sql.NullString
		)
		if err := rows.Scan(&seq, &name, &file); err != nil {
			return "", err
		}
		if name == "main" {
			return file.String, nil
		}
	}
	return "", rows.Err()
}

// hasOneConnection reports whether ex's pool may open no more than one
// connection. An executor that is no pool of WrapSQL's can't be asked, and is
// taken to have one.
func hasOneConnection(ex Executor) bool {
	if times, ok := ex.(*sqliteTimesPool); ok {
		ex = times.ex
	}
	pool, ok := ex.(*sqliteDBPool)
	return !ok || pool.db.Stats().MaxOpenConnections == 1
}

// sqlitePragma reads a single-valued PRAGMA into a T. name is a constant chosen
// by the caller, never user input. The constructors that check pragmas take no
// context, so the read runs on a background one.
func sqlitePragma[T any](ex Executor, name string) (T, error) {
	var v T
	err := ex.QueryRow(context.Background(), "PRAGMA "+name).Scan(&v)
	return v, err
}
