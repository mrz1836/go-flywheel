//go:build integration

package core

import (
	"testing"
)

// TestCancellingTheLastPendingChildEndsTheGroupPostgres runs the cancel
// cases on PostgreSQL, where the end of a child locks the parent row.
func TestCancellingTheLastPendingChildEndsTheGroupPostgres(t *testing.T) {
	t.Parallel()
	cancelGroupSuite(t, func(t *testing.T) *testDB { return NewPostgresIsolatedDB(t) })
}
