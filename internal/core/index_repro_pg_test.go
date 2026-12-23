//go:build integration

package core

import "testing"

// TestInstallerCatchesTheHistoricalDriftPostgres is the PostgreSQL half of the
// reproduction. It matters most here: the incidents were on PostgreSQL databases,
// and this is the dialect whose catalog rewrites the definition on the way in, so
// a comparison that reduced too far would miss the drift exactly where it
// happened. The name check is shown green on both stale indexes, and the
// definition check is shown to catch them and the default install to fail.
func TestInstallerCatchesTheHistoricalDriftPostgres(t *testing.T) {
	t.Parallel()
	installerHistoricalDriftSuite(t, newBarePostgres, pgHasIndex)
}
