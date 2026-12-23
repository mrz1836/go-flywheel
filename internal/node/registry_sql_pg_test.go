//go:build integration

package node

import (
	"testing"

	ft "github.com/mrz1836/go-flywheel/flywheeltest"
	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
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
		{name: "text ids", open: func(t *testing.T) core.Executor { return stmthook.Wrap(ft.NewPostgresIsolatedDB(t)) }},
		{name: "uuid ids", open: uuidNodeDB},
	}
}

// uuidNodeDB is a PostgreSQL database whose job_nodes.id is uuid: the one id
// column the registry's statements touch.
func uuidNodeDB(t *testing.T) core.Executor {
	t.Helper()
	db := ft.NewPostgresIsolatedDB(t)
	mustExec(t, db, `ALTER TABLE job_nodes ALTER COLUMN id TYPE uuid USING id::uuid`)
	return stmthook.Wrap(db)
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

// TestNodeRegistryOutagePostgres is TestNodeRegistryOutage on PostgreSQL, where
// a prune reads the database's clock first.
func TestNodeRegistryOutagePostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range registryPostgresSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			registryOutageSuite(t, schema.open)
		})
	}
}
