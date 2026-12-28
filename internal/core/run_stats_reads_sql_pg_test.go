//go:build integration

package core

import "testing"

func TestRunStatsReadsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, runStatsReadsSQLSuite)
}

func TestRunStatsReadStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, runStatsReadStatementSuite)
}
