//go:build integration

package core

import "testing"

// TestWorkerReadsInsertMetadataPostgres proves a key stamped at insert reaches
// the worker on PostgreSQL, whose claim returns metadata from a jsonb column.
func TestWorkerReadsInsertMetadataPostgres(t *testing.T) {
	t.Parallel()
	workerReadsInsertMetadataCase(t, postgresOpener(t))
}
