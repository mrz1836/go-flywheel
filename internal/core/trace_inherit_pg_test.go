//go:build integration

package core

import "testing"

// TestFollowUpInheritsTraceContextPostgres runs the follow-up inheritance on
// PostgreSQL, whose jsonb column re-encodes the metadata the finalize reads the
// trace context from.
func TestFollowUpInheritsTraceContextPostgres(t *testing.T) {
	t.Parallel()
	followUpInheritsTraceContextCase(t, postgresOpener(t))
}

// TestBarrierContinuationInheritsTraceContextPostgres runs the continuation's
// inheritance on PostgreSQL, whose barrier fire locks the parent row first.
func TestBarrierContinuationInheritsTraceContextPostgres(t *testing.T) {
	t.Parallel()
	barrierContinuationInheritsTraceContextCase(t, postgresOpener(t))
}
