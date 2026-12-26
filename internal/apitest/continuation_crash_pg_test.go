//go:build integration && unix

package apitest

import "testing"

// TestContinuationSurvivesAKilledProcessPostgres is the PostgreSQL mirror of the SQLite
// proof.
func TestContinuationSurvivesAKilledProcessPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	continuationSurvivesAKill(t, db, dsn)
}
