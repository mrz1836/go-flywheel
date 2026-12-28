//go:build integration

package core

import "testing"

func TestAPanicInAHookCostsNoFinishedWorkPostgres(t *testing.T) {
	t.Parallel()
	followUpHookSuite(t, postgresOpener)
}
