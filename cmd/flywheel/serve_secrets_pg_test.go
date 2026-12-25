//go:build integration && unix

package main

import "testing"

// TestScheduledSecretNeverReachesTheDatabasePostgres is
// TestScheduledSecretNeverReachesTheDatabase on PostgreSQL.
func TestScheduledSecretNeverReachesTheDatabasePostgres(t *testing.T) {
	t.Parallel()
	scheduledSecretsStayOut(t, postgresSchema(t))
}
