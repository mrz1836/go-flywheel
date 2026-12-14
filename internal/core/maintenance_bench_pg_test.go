//go:build integration

package core

import (
	"testing"

	"gorm.io/gorm"
)

// BenchmarkMaintenanceCallsPostgres is BenchmarkMaintenanceCalls on
// PostgreSQL, with a fresh isolated schema for each call it measures:
//
//	go test -tags=integration -run '^$' -bench BenchmarkMaintenanceCallsPostgres -benchtime 100x -benchmem ./internal/core/
func BenchmarkMaintenanceCallsPostgres(b *testing.B) {
	benchMaintenanceCalls(b, func(b *testing.B) *gorm.DB { return NewPostgresIsolatedDB(b) })
}
