//go:build integration

package core

import (
	"testing"

	"gorm.io/gorm"
)

// BenchmarkHotPathCallsPostgres is BenchmarkHotPathCalls on PostgreSQL, a fresh
// isolated schema for each call it measures:
//
//	go test -tags=integration -run '^$' -bench BenchmarkHotPathCallsPostgres -benchtime 1000x -benchmem ./internal/core/
func BenchmarkHotPathCallsPostgres(b *testing.B) {
	benchHotPathCalls(b, func(b *testing.B) *gorm.DB { return NewPostgresIsolatedDB(b) })
}
