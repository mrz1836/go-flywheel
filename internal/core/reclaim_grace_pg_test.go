//go:build integration

package core

import (
	"testing"
)

// TestReclaimGraceDelaysTheSweepPostgres runs reclaimGraceSuite on PostgreSQL.
func TestReclaimGraceDelaysTheSweepPostgres(t *testing.T) {
	t.Parallel()
	reclaimGraceSuite(t, postgresOpener, func(db Executor, opts DriverOpts) Driver {
		return NewPostgresDriverWithOptions(execOf(db), opts)
	})
}
