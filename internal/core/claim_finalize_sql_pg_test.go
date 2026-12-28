//go:build integration

package core

import "testing"

func TestClaimFinalizeStatementsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, claimFinalizeSuite)
}

func TestHotPathStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, hotPathStatementSuite)
}
