//go:build integration

package core

import "testing"

func TestClaimFinalizeStatementsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			claimFinalizeSuite(t, schema.open)
		})
	}
}

func TestHotPathStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			hotPathStatementSuite(t, schema.open)
		})
	}
}
