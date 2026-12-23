//go:build integration

package core

import "testing"

func TestBarrierOverCollidingChildrenPostgres(t *testing.T) {
	t.Parallel()
	barrierCollisionSuite(t, postgresOpener)
}
