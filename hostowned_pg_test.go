//go:build integration

package flywheel_test

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/require"
)

// bareSchemaSeq disambiguates the schemas newBarePostgresSchema mints.
//
//nolint:gochecknoglobals // per-process sequence counter for schema uniqueness
var bareSchemaSeq atomic.Uint64

// newBarePostgresSchema returns an executor on a fresh, empty PostgreSQL schema,
// selected by the connection's search_path, and drops it when the test ends.
func newBarePostgresSchema(t *testing.T) flywheel.Executor {
	t.Helper()
	dsn := flywheeltest.RequirePostgresDSN(t)
	base, err := sql.Open("pgx", dsn)
	require.NoError(t, err)
	schema := fmt.Sprintf("host_%d_%d", time.Now().UnixNano(), bareSchemaSeq.Add(1))
	_, err = base.ExecContext(context.Background(), `CREATE SCHEMA `+schema)
	require.NoError(t, err)
	db, err := sql.Open("pgx", flywheeltest.WithSearchPath(dsn, schema))
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = db.Close()
		_, _ = base.ExecContext(context.Background(), `DROP SCHEMA IF EXISTS `+schema+` CASCADE`)
		_ = base.Close()
	})
	return flywheel.WrapSQL(db)
}

// TestHostOwnedInstallNeverNeedsTheVersionTablePostgres is the PostgreSQL
// mirror of TestHostOwnedInstallNeverNeedsTheVersionTable.
func TestHostOwnedInstallNeverNeedsTheVersionTablePostgres(t *testing.T) {
	t.Parallel()
	hostOwnedInstallSuite(t, newBarePostgresSchema(t))
}
