//go:build integration

package core

import "testing"

// BenchmarkFinalizeByGroupWidthPostgres is BenchmarkFinalizeByGroupWidth on
// PostgreSQL, with a fresh isolated schema for each width. Its role must be allowed
// to run CHECKPOINT:
//
//	go test -tags=integration -run '^$' -bench BenchmarkFinalizeByGroupWidthPostgres -benchtime 2000x ./internal/core/
func BenchmarkFinalizeByGroupWidthPostgres(b *testing.B) {
	benchFinalizeByGroupWidth(b, func(b *testing.B) *testDB { return NewPostgresIsolatedDB(b) })
}
