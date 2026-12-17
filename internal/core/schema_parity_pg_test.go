//go:build integration

package core

import (
	"testing"
)

func TestInspectSchemaParityPostgres(t *testing.T) {
	t.Parallel()
	assertInspectSchemaParity(t, func(t *testing.T) *testDB {
		t.Helper()
		return newBarePostgres(t)
	})
}
