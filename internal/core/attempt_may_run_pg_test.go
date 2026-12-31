//go:build integration

package core

import "testing"

func TestAJobThatEndsWhileItWaitsTellsOfAnAttemptThatMayRunPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, waitingEndSuite)
}
