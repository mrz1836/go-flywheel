//go:build integration

package core

import "testing"

func TestFinalizeStoresTextWithNULsPostgres(t *testing.T) {
	t.Parallel()
	finalizeNULSuite(t, postgresOpener)
}
