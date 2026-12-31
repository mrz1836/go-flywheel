//go:build integration

package core

import "testing"

func TestEveryJobViewShowsTheExpiryPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, shownExpirySuite)
}

func TestReadsCountAnExpiredJobAsWaitingUntilItIsEndedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredCountsSuite)
}
