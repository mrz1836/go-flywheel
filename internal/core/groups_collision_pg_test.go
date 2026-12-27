//go:build integration

package core

import "testing"

func TestGroupOfCollidingChildrenPostgres(t *testing.T) {
	t.Parallel()
	groupCollisionSuite(t, postgresOpener)
}
