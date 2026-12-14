//go:build integration

package core

import "testing"

// BenchmarkJobReadCallsPostgres is BenchmarkJobReadCalls on PostgreSQL, on a
// fresh isolated schema, its statistics gathered before the first call:
//
//	go test -tags=integration -run '^$' -bench BenchmarkJobReadCallsPostgres -benchmem ./internal/core/
func BenchmarkJobReadCallsPostgres(b *testing.B) {
	benchJobReadCalls(b, NewPostgresIsolatedDB(b))
}
