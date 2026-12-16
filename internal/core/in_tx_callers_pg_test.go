//go:build integration

package core

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib" // the "pgx" database/sql driver
	"github.com/stretchr/testify/require"
)

// openPostgresExecutorSchema creates a fresh, empty PostgreSQL schema through
// database/sql, drops it when the test ends, and returns a pool whose
// connections resolve names in it.
func openPostgresExecutorSchema(t *testing.T) *sql.DB {
	t.Helper()
	dsn := requirePostgresDSN(t)
	ctx := context.Background()
	base, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	schema := fmt.Sprintf("x_%d_%d", time.Now().UnixNano(), pgIsolatedSeq.Add(1))
	_, err = base.ExecContext(ctx, `CREATE SCHEMA `+schema)
	require.NoError(t, err)
	db, err := sql.Open("pgx", withSearchPath(dsn, schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = db.Close()
		_, _ = base.ExecContext(ctx, `DROP SCHEMA IF EXISTS `+schema+` CASCADE`)
		_ = base.Close()
	})
	return db
}

// postgresExecutorSchemas are the two id column types a PostgreSQL test of
// id-touching SQL runs on, each opened through database/sql and migrated: the
// runtime's own text, and uuid, as a host that owns its schema may declare
// them.
func postgresExecutorSchemas() []struct {
	name string
	open func(t *testing.T) *sql.DB
} {
	return []struct {
		name string
		open func(t *testing.T) *sql.DB
	}{
		{name: "text ids", open: func(t *testing.T) *sql.DB {
			t.Helper()
			db := openPostgresExecutorSchema(t)
			require.NoError(t, Migrate(WrapSQL(db)))
			return db
		}},
		{name: "uuid ids", open: func(t *testing.T) *sql.DB {
			t.Helper()
			db := openPostgresExecutorSchema(t)
			statements, _ := uuidHostSchemaStatements(t)
			for _, stmt := range statements {
				_, err := db.ExecContext(context.Background(), stmt)
				require.NoError(t, err, stmt)
			}
			require.NoError(t, Migrate(WrapSQL(db)))
			return db
		}},
	}
}

// TestInTxNestsInTheCallersTransactionPostgres is the PostgreSQL mirror of
// TestInTxNestsInTheCallersTransaction, where a failed statement aborts the
// transaction it runs in: only the savepoint around each control keeps the
// caller's transaction usable after a refusal.
func TestInTxNestsInTheCallersTransactionPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresExecutorSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			controlsNestInTheCallersTransaction(t, WrapSQL(db), sqlCallerTx(db, DialectPostgres))
		})
	}
}
