//go:build integration

package opsapi

import (
	"testing"

	"github.com/mrz1836/go-flywheel/flywheeltest"
)

// TestEveryReadRouteMatchesItsFunctionPostgres is
// TestEveryReadRouteMatchesItsFunction on PostgreSQL, inside the read-only
// timeout transaction every route but two runs in there.
func TestEveryReadRouteMatchesItsFunctionPostgres(t *testing.T) {
	t.Parallel()
	runParity(t, flywheeltest.NewPostgresIsolatedDB(t))
}
