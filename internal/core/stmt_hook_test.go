package core

import (
	"context"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"gorm.io/gorm"
)

// stmtHook is what a hooked pool calls for the statements it sends. Either
// field may be nil. It is stmthook.Hook under the names this package's tests
// use.
type stmtHook struct {
	// before sees each statement before it runs, with its context, SQL and bound
	// values. A non-nil error fails the statement instead of running it. BEGIN,
	// COMMIT and ROLLBACK reach it too, as those words with no values, so a
	// test can count a transaction's statements.
	before func(ctx context.Context, query string, args []any) error
	// executed sees each Exec that ran without error, with the rows it affected.
	executed func(ctx context.Context, query string, args []any, rowsAffected int64)
}

// hookStatements routes every statement sent through db's connection pool to
// hook: GORM's, the executor's, and those of every transaction either begins
// from db (stmthook.Install). It replaces the pool on db itself, so a test body
// keeps passing the same handle, to a Runner or a Driver built before or after
// the call; it is meant to be called while nothing else uses db. A second call
// on the same handle adds its hook after the first.
func hookStatements(t testing.TB, db *gorm.DB, hook stmtHook) {
	t.Helper()
	stmthook.Install(t, db, stmthook.Hook{Before: hook.before, Executed: hook.executed})
}

// beforeFirstUpdate runs query just before the first UPDATE db sends, on that
// UPDATE's own connection (stmthook.Conn), so it joins the UPDATE's transaction
// as a concurrent write that committed first would look to it. A failure fails
// the UPDATE. It reports whether it has run.
func beforeFirstUpdate(t testing.TB, db *gorm.DB, query string) *atomic.Bool {
	t.Helper()
	var fired atomic.Bool
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, q string, _ []any) error {
		if sqlVerb(q) != "UPDATE" || fired.Swap(true) {
			return nil
		}
		_, err := stmthook.Conn(ctx).ExecContext(ctx, query)
		return err
	}})
	return &fired
}

// isSQLiteVersionProbe reports whether query is the executor's one-time SQLite
// version read, which a test counting a call's statements leaves out: it runs
// once per process, on whichever statement reaches the executor first.
func isSQLiteVersionProbe(query string) bool {
	return normalizeSQL(query) == "SELECT sqlite_version()"
}

// isLockJobRead reports whether query is a single-job control's read of the
// job under its lock, as GORM's builder or a hand-written statement spells it.
func isLockJobRead(query string) bool {
	return strings.HasPrefix(strings.ReplaceAll(normalizeSQL(query), ", ", ","),
		"SELECT id,state,kind,parent_job_id,priority,scheduled_at,attempt FROM jobs ")
}

// sqlVerb is a statement's first word in upper case: SELECT, UPDATE, WITH,
// BEGIN and so on.
func sqlVerb(query string) string { return stmthook.Verb(query) }

// normalizeSQL collapses a statement's whitespace and drops GORM's identifier
// quotes, so a test can match the text GORM builds and the text the executor
// sends with one pattern.
func normalizeSQL(query string) string { return stmthook.Normalize(query) }

// pendingCountPrefix is how RunUntilIdle's pending count begins, as
// normalizeSQL renders it.
const pendingCountPrefix = "SELECT count(*) FROM jobs WHERE state IN"

// jobStateReadPrefix is how a read of one job's state by id begins, as
// normalizeSQL renders it: the heartbeat's read after a lost claim, and a
// superseded finalize's read-back.
const jobStateReadPrefix = "SELECT state FROM jobs WHERE id = "

// progressWriteSQL matches the heartbeat's progress write, as normalizeSQL
// renders it.
var progressWriteSQL = regexp.MustCompile(`^UPDATE job_runs SET progress\s*=`)
