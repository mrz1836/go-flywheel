//go:build integration

package core

import "testing"

func TestSchedulerStatementsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, schedulerSQLSuite)
}

func TestSchedulerStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	onBothIDTypes(t, schedulerStatementSuite)
}
