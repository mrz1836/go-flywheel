//go:build integration

package core

import "testing"

// BenchmarkControlCallsPostgres is BenchmarkControlCalls on PostgreSQL, on a
// fresh isolated schema, its statistics gathered before the first call:
//
//	go test -tags=integration -run '^$' -bench BenchmarkControlCallsPostgres -benchmem ./internal/core/
func BenchmarkControlCallsPostgres(b *testing.B) {
	benchControlCalls(b, NewPostgresIsolatedDB(b))
}
