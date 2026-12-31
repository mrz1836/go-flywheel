package core

import (
	"context"
	"testing"
	"time"
)

// BenchmarkExpiryCalls measures what jobs with an expiry cost where they cost something: a pass
// with nothing to end beside 50,000 waiting jobs, a batch of 1,000 expired jobs that nothing
// follows, and a claim of 32 jobs that has to read past 50,000 expired ones first, as every
// claim does from an expiry that they share to the end of the next pass. It runs on a SQLite file
// in WAL mode with _txlock=immediate; its PostgreSQL mirror is BenchmarkExpiryCallsPostgres.
//
// What a claim and an insert cost without an expiry is in BenchmarkHotPathCalls and in the load
// harness's enqueue benchmarks.
//
// Run it at a fixed count, so every round works on the same number of rows:
//
//	go test -run '^$' -bench 'BenchmarkExpiryCalls$' -benchtime 50x -benchmem ./internal/core/
func BenchmarkExpiryCalls(b *testing.B) {
	benchExpiryCalls(b, openBenchSQLite)
}

// benchExpiryCalls runs the sub-benchmarks on databases open returns, a fresh one for each.
func benchExpiryCalls(b *testing.B, open func(*testing.B) *testDB) {
	b.Helper()
	const waiting = 50_000
	ctx := context.Background()

	b.Run("nothingToEnd", func(b *testing.B) {
		db := open(b)
		seedBenchJobs(ctx, b, db, waiting)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if n, err := ExpireJobs(ctx, db); err != nil || n != 0 {
				b.Fatalf("ended %d jobs: %v", n, err)
			}
		}
	})

	b.Run("batch1000", func(b *testing.B) {
		db := open(b)
		seedBenchExpired(ctx, b, db, b.N*defaultExpiryBatchSize)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ended, err := expireDue(ctx, db, expiryScope{})
			if err != nil || len(ended) != defaultExpiryBatchSize {
				b.Fatalf("ended %d jobs: %v", len(ended), err)
			}
		}
	})

	b.Run("claim32BehindExpired", func(b *testing.B) {
		const claimBatch = 32
		db := open(b)
		seedBenchExpired(ctx, b, db, waiting)
		seedBenchJobs(ctx, b, db, b.N*claimBatch)
		d := benchDriver(b, db)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			claimed, err := d.Dequeue(ctx, []string{defaultQueue}, AnyClass, true, claimBatch, time.Minute)
			if err != nil || len(claimed) != claimBatch {
				b.Fatalf("claimed %d jobs: %v", len(claimed), err)
			}
		}
	})
}

// seedBenchExpired inserts n jobs whose expiry has passed, ahead of those of seedBenchJobs.
func seedBenchExpired(ctx context.Context, b *testing.B, db Executor, n int) {
	b.Helper()
	past := time.Now().Add(-time.Minute)
	items := make([]BatchItem, n)
	for i := range items {
		items[i] = BatchItem{Kind: "bench.expired", Args: []byte(`{"n":1}`), Opts: InsertOpts{ExpiresAt: &past, Priority: 1}}
	}
	if _, err := InsertMany(ctx, NewClient(db), items, BatchOpts{}); err != nil {
		b.Fatal(err)
	}
}
