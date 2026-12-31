//go:build integration && unix

package apitest

import (
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
)

// TestExpiryPassSurvivesAKillPostgres is the PostgreSQL mirror of the SQLite proof, with
// text ids and with uuid ids.
func TestExpiryPassSurvivesAKillPostgres(t *testing.T) {
	t.Parallel()
	for name, open := range map[string]func(*testing.T) (flywheel.Executor, string){
		"text ids": newCrashPostgres,
		"uuid ids": newCrashPostgresUUID,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db, dsn := open(t)
			expiryPassSurvivesAKill(t, db, dsn)
		})
	}
}
