//go:build integration

package core

import "testing"

func TestAGroupKnowsHowEachChildEndedPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, finishedChildSuite)
}

func TestAnExpiredParentTellsItsGroupSoPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, expiredParentSuite)
}
