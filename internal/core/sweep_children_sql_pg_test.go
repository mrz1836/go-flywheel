//go:build integration

package core

import "testing"

func TestSweepAndChildrenStatementsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, sweepChildrenSuite)
}

func TestSweepAndChildrenStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, sweepChildrenStatementSuite)
}
