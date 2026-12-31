//go:build integration

package core

import "testing"

// BenchmarkExpiryCallsPostgres is BenchmarkExpiryCalls on PostgreSQL, with a fresh isolated
// schema for each call it measures:
//
//	go test -tags=integration -run '^$' -bench BenchmarkExpiryCallsPostgres -benchtime 50x -benchmem ./internal/core/
func BenchmarkExpiryCallsPostgres(b *testing.B) {
	benchExpiryCalls(b, func(b *testing.B) *testDB { return NewPostgresIsolatedDB(b) })
}
