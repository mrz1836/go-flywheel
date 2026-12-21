//go:build integration && unix

package flywheel_test

import "testing"

// TestCompleteTxCrashBeforeCommitPostgres is the PostgreSQL mirror of the
// before-commit kill: the server rolls the dead runner's transaction back.
func TestCompleteTxCrashBeforeCommitPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	completeTxCrashBeforeCommit(t, db, dsn)
}

// TestCompleteTxCrashAfterCommitPostgres is the PostgreSQL mirror of the
// after-commit kill.
func TestCompleteTxCrashAfterCommitPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	completeTxCrashAfterCommit(t, db, dsn)
}
