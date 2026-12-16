//go:build integration

package core

import (
	"testing"

	"gorm.io/gorm"
)

// TestReclaimGraceDelaysTheSweepPostgres runs reclaimGraceSuite on PostgreSQL.
func TestReclaimGraceDelaysTheSweepPostgres(t *testing.T) {
	t.Parallel()
	reclaimGraceSuite(t, postgresOpener, func(db *gorm.DB, opts DriverOpts) Driver {
		return NewPostgresDriverWithOptions(execOf(db), opts)
	})
}
