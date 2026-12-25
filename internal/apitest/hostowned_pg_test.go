//go:build integration

package apitest

import (
	"testing"

	flywheel "github.com/mrz1836/go-flywheel"
)

// TestHostOwnedInstallNeverNeedsTheVersionTablePostgres is the PostgreSQL
// mirror of TestHostOwnedInstallNeverNeedsTheVersionTable.
func TestHostOwnedInstallNeverNeedsTheVersionTablePostgres(t *testing.T) {
	t.Parallel()
	hostOwnedInstallSuite(t, flywheel.WrapSQL(openPostgresPool(t, newPostgresSchemaDSN(t), 0)))
}
