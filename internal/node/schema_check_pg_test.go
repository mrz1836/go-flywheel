//go:build integration

package node

import (
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
)

// TestNodeReadsTheCatalogOncePostgres runs the suite on PostgreSQL, whose
// catalog read is the one worth sparing.
func TestNodeReadsTheCatalogOncePostgres(t *testing.T) {
	t.Parallel()
	schemaCheckSuite(t, func(t *testing.T) core.Executor {
		t.Helper()
		return stmthook.Wrap(ft.NewPostgresIsolatedDB(t))
	})
}
