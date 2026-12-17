//go:build integration

package core

import (
	"testing"
)

// TestRunLogsCaptureTheWorkersLinesAndAttrsPostgres runs the capture suite on
// PostgreSQL, where the attributes are stored as jsonb.
func TestRunLogsCaptureTheWorkersLinesAndAttrsPostgres(t *testing.T) {
	t.Parallel()
	runLogsCaptureSuite(t, func(t *testing.T) (*testDB, Driver) {
		t.Helper()
		db := NewPostgresIsolatedDB(t)
		return db, NewPostgresDriver(execOf(db))
	})
}
