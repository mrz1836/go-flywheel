//go:build integration

package core

import "testing"

func TestJobReadsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			jobReadsSQLSuite(t, schema.open)
		})
	}
}

func TestJobReadStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			jobReadStatementSuite(t, schema.open)
		})
	}
}
