//go:build integration

package core

import "testing"

func TestRunStatsReadsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			runStatsReadsSQLSuite(t, schema.open)
		})
	}
}

func TestRunStatsReadStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			runStatsReadStatementSuite(t, schema.open)
		})
	}
}
