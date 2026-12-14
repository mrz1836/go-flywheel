//go:build integration

package core

import "testing"

func TestSchedulerStatementsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			schedulerSQLSuite(t, schema.open)
		})
	}
}

func TestSchedulerStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			schedulerStatementSuite(t, schema.open)
		})
	}
}
