//go:build integration

package core

import "testing"

func TestSweepAndChildrenStatementsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			sweepChildrenSuite(t, schema.open)
		})
	}
}

func TestSweepAndChildrenStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			sweepChildrenStatementSuite(t, schema.open)
		})
	}
}
