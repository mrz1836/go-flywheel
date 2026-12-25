//go:build integration && unix

package main

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestScheduledSecretNeverReachesTheDatabasePostgres is
// TestScheduledSecretNeverReachesTheDatabase on PostgreSQL.
func TestScheduledSecretNeverReachesTheDatabasePostgres(t *testing.T) {
	t.Parallel()
	quoted, err := json.Marshal(newCLIPostgresDSN(t))
	require.NoError(t, err)
	scheduledSecretsStayOut(t, "{postgres: "+string(quoted)+"}")
}
