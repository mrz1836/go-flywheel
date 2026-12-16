//go:build integration

package core

import "testing"

func TestInTxOnADatabasePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			inTxDBSuite(t, schema.open)
		})
	}
}
