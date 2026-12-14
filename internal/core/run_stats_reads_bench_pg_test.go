//go:build integration

package core

import "testing"

// BenchmarkRunStatsReadCallsPostgres is BenchmarkRunStatsReadCalls on
// PostgreSQL, on a fresh isolated schema, its statistics gathered before the
// first call:
//
//	go test -tags=integration -run '^$' -bench BenchmarkRunStatsReadCallsPostgres -benchmem ./internal/core/
func BenchmarkRunStatsReadCallsPostgres(b *testing.B) {
	benchRunStatsReadCalls(b, NewPostgresIsolatedDB(b))
}
