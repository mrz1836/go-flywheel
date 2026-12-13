//go:build integration

package core

import "testing"

func TestDBLimiterStatementsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			dbLimiterSuite(t, schema.open)
		})
	}
}
