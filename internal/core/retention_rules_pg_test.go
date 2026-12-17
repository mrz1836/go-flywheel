//go:build integration

package core

import (
	"testing"
)

// TestARetentionRuleKeepsDiscardedJobsLongerPostgres runs the suite on
// PostgreSQL, where the rule's cutoffs are bound against timestamptz.
func TestARetentionRuleKeepsDiscardedJobsLongerPostgres(t *testing.T) {
	t.Parallel()
	retentionRuleKeepsDiscardedJobsLongerSuite(t, func(t *testing.T) *testDB {
		t.Helper()
		return NewPostgresIsolatedDB(t)
	})
}
