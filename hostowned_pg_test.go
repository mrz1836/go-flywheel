//go:build integration

package flywheel_test

import (
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// bareSchemaSeq disambiguates the schemas newBarePostgresSchema mints.
//
//nolint:gochecknoglobals // per-process sequence counter for schema uniqueness
var bareSchemaSeq atomic.Uint64

// newBarePostgresSchema returns a handle on a fresh, empty PostgreSQL schema,
// selected by the connection's search_path, and drops it when the test ends.
func newBarePostgresSchema(t *testing.T) *gorm.DB {
	t.Helper()
	dsn := flywheeltest.RequirePostgresDSN(t)
	config := &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)}
	base, err := gorm.Open(postgres.Open(dsn), config)
	require.NoError(t, err)
	schema := fmt.Sprintf("host_%d_%d", time.Now().UnixNano(), bareSchemaSeq.Add(1))
	require.NoError(t, base.Exec(`CREATE SCHEMA `+schema).Error)
	db, err := gorm.Open(postgres.Open(flywheeltest.WithSearchPath(dsn, schema)), config)
	require.NoError(t, err)
	t.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
		_ = base.Exec(`DROP SCHEMA IF EXISTS ` + schema + ` CASCADE`).Error
		if sqlDB, derr := base.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
	return db
}

// TestHostOwnedInstallNeverNeedsTheVersionTablePostgres is the PostgreSQL
// mirror of TestHostOwnedInstallNeverNeedsTheVersionTable.
func TestHostOwnedInstallNeverNeedsTheVersionTablePostgres(t *testing.T) {
	t.Parallel()
	hostOwnedInstallSuite(t, newBarePostgresSchema(t))
}
