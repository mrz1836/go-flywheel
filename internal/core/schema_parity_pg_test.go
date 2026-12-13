//go:build integration

package core

import (
	"testing"

	"gorm.io/gorm"
)

func TestInspectSchemaParityPostgres(t *testing.T) {
	t.Parallel()
	assertInspectSchemaParity(t, func(t *testing.T) *gorm.DB {
		t.Helper()
		return newBarePostgres(t)
	})
}
