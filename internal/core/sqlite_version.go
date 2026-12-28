package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
)

// sqliteMinVersion is the oldest SQLite the runtime runs on (ErrSQLiteTooOld), as its
// major, minor and patch numbers.
var sqliteMinVersion = [3]int{3, 35, 5} //nolint:gochecknoglobals // a constant, which an array can't be

// sqliteVersion is the verdict of checkSQLiteVersion on the linked library, once there is one.
var sqliteVersion struct {
	mu   sync.Mutex
	done bool
	err  error
}

// ErrSQLiteTooOld reports a SQLite library older than 3.35.5. RETURNING came with 3.35.0,
// and until 3.35.5 the DROP COLUMN in a schema file could damage the database file.
var ErrSQLiteTooOld = errors.New("flywheel: SQLite 3.35.5 or later is required (RETURNING and DROP COLUMN)")

// checkSQLiteVersion runs select sqlite_version() on conn, once per process, and
// caches a definite answer: the library's version is a property of the linked
// driver, not of a connection. A failed query is not cached.
func checkSQLiteVersion(ctx context.Context, conn SQLConn) error {
	if done, err := sqliteVersionResult(); done {
		return err
	}
	// The query runs outside the lock: on a one-connection pool the lock holder
	// would otherwise wait for a connection that another caller holds while it
	// waits for the lock.
	var v string
	if err := conn.QueryRowContext(ctx, "SELECT sqlite_version()").Scan(&v); err != nil {
		return fmt.Errorf("jobs: read the SQLite version: %w", err)
	}
	sqliteVersion.mu.Lock()
	defer sqliteVersion.mu.Unlock()
	if !sqliteVersion.done {
		sqliteVersion.done = true
		if !sqliteAtLeast(v, sqliteMinVersion) {
			sqliteVersion.err = fmt.Errorf("%w (found %s)", ErrSQLiteTooOld, v)
		}
	}
	return sqliteVersion.err
}

// sqliteVersionResult returns the cached version verdict, and whether there is one.
func sqliteVersionResult() (done bool, err error) {
	sqliteVersion.mu.Lock()
	defer sqliteVersion.mu.Unlock()
	return sqliteVersion.done, sqliteVersion.err
}

// sqliteAtLeast reports whether version, "major.minor.patch" or "major.minor", is
// least or a later one.
func sqliteAtLeast(version string, least [3]int) bool {
	parts := strings.Split(version, ".")
	if len(parts) < 2 {
		return false
	}
	var v [3]int
	for i := range min(len(parts), len(v)) {
		n, err := strconv.Atoi(parts[i])
		if err != nil {
			return false
		}
		v[i] = n
	}
	return slices.Compare(v[:], least[:]) >= 0
}
