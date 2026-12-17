//go:build integration

package core

import (
	"testing"
)

// BenchmarkSweepAndChildrenCallsPostgres is BenchmarkSweepAndChildrenCalls on
// PostgreSQL, with a fresh isolated schema for each call it measures:
//
//	go test -tags=integration -run '^$' -bench BenchmarkSweepAndChildrenCallsPostgres -benchtime 200x -benchmem ./internal/core/
func BenchmarkSweepAndChildrenCallsPostgres(b *testing.B) {
	benchSweepAndChildrenCalls(b, func(b *testing.B) *testDB { return NewPostgresIsolatedDB(b) }, false)
}
