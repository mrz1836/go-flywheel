package core

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	"gorm.io/gorm"
)

// verifySQLitePragmas checks the connection pragmas the serialized claim cannot
// run without, returning ErrSQLitePragma (naming the pragma and the value it
// needs) on the first failure. inMemory reports an in-memory database, which the
// caller exempts from its warnings.
//
// A file database must be in WAL so readers do not block the claim's writer; an
// in-memory database cannot use WAL and is exempt from that one requirement.
// Every database needs a positive busy_timeout, to absorb the brief claim lock
// instead of failing with SQLITE_BUSY, and a synchronous level of NORMAL or
// FULL, so a committed outcome survives a crash.
//
// It reads pragmas only, so it makes no assumption about the driver or how the
// connection was opened.
func verifySQLitePragmas(ex Executor) (inMemory bool, err error) {
	journalMode, err := sqlitePragma[string](ex, "journal_mode")
	if err != nil {
		return false, fmt.Errorf("%w: reading journal_mode: %w", ErrSQLitePragma, err)
	}
	inMemory = strings.EqualFold(journalMode, "memory")
	if !inMemory && !strings.EqualFold(journalMode, "wal") {
		return false, fmt.Errorf(
			"%w: journal_mode is %q, want wal — open with the _pragma=journal_mode(WAL) DSN parameter",
			ErrSQLitePragma, journalMode,
		)
	}

	busyTimeout, err := sqlitePragma[int](ex, "busy_timeout")
	if err != nil {
		return false, fmt.Errorf("%w: reading busy_timeout: %w", ErrSQLitePragma, err)
	}
	if busyTimeout <= 0 {
		return false, fmt.Errorf(
			"%w: busy_timeout is %d, want > 0 — open with the _pragma=busy_timeout(5000) DSN parameter",
			ErrSQLitePragma, busyTimeout,
		)
	}

	synchronous, err := sqlitePragma[int](ex, "synchronous")
	if err != nil {
		return false, fmt.Errorf("%w: reading synchronous: %w", ErrSQLitePragma, err)
	}
	// 1 is NORMAL and 2 is FULL, both safe. 0 is OFF, which can lose a committed
	// write on power loss: the failure a durable job runtime exists to prevent.
	if synchronous != 1 && synchronous != 2 {
		return false, fmt.Errorf(
			"%w: synchronous is %d, want NORMAL(1) or FULL(2), not OFF(0)",
			ErrSQLitePragma, synchronous,
		)
	}

	return inMemory, nil
}

// sqlitePragma reads a single-valued PRAGMA into a T. name is a constant chosen
// by the caller, never user input. The constructors that check pragmas take no
// context, so the read runs on a background one.
func sqlitePragma[T any](ex Executor, name string) (T, error) {
	var v T
	err := ex.QueryRow(context.Background(), "PRAGMA "+name).Scan(&v)
	return v, err
}

// sqliteDSN returns the DSN a SQLite dialector was opened with, and whether it
// could be read. It reads the exported string field DSN, which the dialectors of
// github.com/glebarez/sqlite and gorm.io/driver/sqlite both declare, through
// reflection, so the core imports neither driver: a program that uses only
// PostgreSQL links no SQLite engine.
//
// A dialector not named "sqlite", a nil one, or one without such a field (a
// host's wrapper, say) reports false, and the caller skips the check rather than
// guess.
func sqliteDSN(d gorm.Dialector) (string, bool) {
	if d == nil {
		return "", false
	}
	v := reflect.ValueOf(d)
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return "", false
		}
		v = v.Elem()
	}
	if v.Kind() != reflect.Struct || d.Name() != "sqlite" {
		return "", false
	}
	field, ok := v.Type().FieldByName("DSN")
	if !ok || !field.IsExported() || field.Type.Kind() != reflect.String {
		return "", false
	}
	dsn, err := v.FieldByIndexErr(field.Index)
	if err != nil {
		return "", false
	}
	return dsn.String(), true
}
