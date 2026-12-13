//go:build integration

package node

import (
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// registryPostgresSchemas are the id column types the registry's PostgreSQL
// tests run on: the runtime's own text, and uuid, which a host that owns its
// schema may declare job_nodes.id as.
func registryPostgresSchemas() []struct {
	name string
	open registryOpener
} {
	return []struct {
		name string
		open registryOpener
	}{
		{name: "text ids", open: ft.NewPostgresIsolatedDB},
		{name: "uuid ids", open: uuidNodeDB},
	}
}

// uuidNodeDB is a PostgreSQL database whose job_nodes.id is uuid: the one id
// column the registry's statements touch.
func uuidNodeDB(t *testing.T) *gorm.DB {
	t.Helper()
	db := ft.NewPostgresIsolatedDB(t)
	require.NoError(t, db.Exec(`ALTER TABLE job_nodes ALTER COLUMN id TYPE uuid USING id::uuid`).Error)
	return db
}

func TestNodeRegistryStatementsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range registryPostgresSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			registrySQLSuite(t, schema.open)
		})
	}
}

func TestNodeRegistryStatementCountsPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range registryPostgresSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			registryStatementSuite(t, schema.open)
		})
	}
}
