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

// TestContinuationInheritsTraceContextPostgres runs the continuation's
// inheritance on PostgreSQL, where the end of a child locks the parent row first.
func TestContinuationInheritsTraceContextPostgres(t *testing.T) {
	t.Parallel()
	continuationInheritsTraceContextCase(t, postgresOpener(t))
}
