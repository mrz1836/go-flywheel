//go:build integration

package core

import "testing"

func TestGormTxPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			gormTxSuite(t, schema.open)
		})
	}
}
