package core

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/mrz1836/go-foundation/models"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

// BenchmarkHotPathCalls measures, one call at a time, the statements a job meets
// on its way through a runner: a claim of 32 jobs, the run stub, a lease
// renewal, and a successful finalize. It runs on a SQLite file in WAL mode with
// _txlock=immediate, the configuration the runbook asks a host for; its
// PostgreSQL mirror is BenchmarkHotPathCallsPostgres.
//
// Each call works on rows seeded before the timer starts, so the time and the
// allocations reported are the call's own. Run it at a fixed count, so every
// round works on the same number of rows:
//
//	go test -run '^$' -bench BenchmarkHotPathCalls -benchtime 1000x -benchmem ./internal/core/
func BenchmarkHotPathCalls(b *testing.B) {
	benchHotPathCalls(b, openBenchSQLite)
}

// openBenchSQLite opens a migrated SQLite file database configured as the
// runbook asks a host to configure one.
func openBenchSQLite(b *testing.B) *gorm.DB {
	b.Helper()
	dsn := "file:" + filepath.Join(b.TempDir(), "bench.db") +
		"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(NORMAL)&_txlock=immediate"
	db, err := openGORM(sqlite.Open(dsn), &gorm.Config{Logger: logger.Default.LogMode(logger.Silent)})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if sqlDB, derr := db.DB(); derr == nil {
			_ = sqlDB.Close()
		}
	})
	if err := Migrate(execOf(db)); err != nil {
		b.Fatal(err)
	}
	return db
}

// benchHotPathCalls runs the four sub-benchmarks on databases open returns, a
// fresh one for each.
func benchHotPathCalls(b *testing.B, open func(*testing.B) *gorm.DB) {
	b.Helper()
	const claimBatch = 32
	ctx := context.Background()
	queues := []string{"default"}

	b.Run("claim32", func(b *testing.B) {
		db := open(b)
		d := benchDriver(b, db)
		seedBenchJobs(ctx, b, db, b.N*claimBatch)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			claimed, err := d.Dequeue(ctx, queues, "", true, claimBatch, time.Minute)
			if err != nil || len(claimed) != claimBatch {
				b.Fatalf("claimed %d jobs: %v", len(claimed), err)
			}
		}
	})

	b.Run("stub", func(b *testing.B) {
		db := open(b)
		d := benchDriver(b, db)
		raw := RawJob{ID: models.NewID(), Kind: "bench.hot", Queue: "default", ScheduledAt: time.Now()}
		runIDs := benchIDs(b.N)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			raw.Attempt = i + 1
			if err := d.InsertRunStub(ctx, runIDs[i], raw, time.Now(), "", "bench"); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("renewal", func(b *testing.B) {
		db := open(b)
		d := benchDriver(b, db)
		seedBenchJobs(ctx, b, db, 1)
		claimed, err := d.Dequeue(ctx, queues, "", true, 1, time.Minute)
		if err != nil || len(claimed) != 1 {
			b.Fatalf("claimed %d jobs: %v", len(claimed), err)
		}
		raw := claimed[0]
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			held, err := d.RenewLease(ctx, raw.ID, raw.LeaseToken, time.Now().Add(time.Minute))
			if err != nil || !held {
				b.Fatalf("renewal held=%v: %v", held, err)
			}
		}
	})

	b.Run("finalize", func(b *testing.B) {
		db := open(b)
		d := benchDriver(b, db)
		seedBenchJobs(ctx, b, db, b.N)
		var raws []RawJob
		for len(raws) < b.N {
			claimed, err := d.Dequeue(ctx, queues, "", true, 500, time.Hour)
			if err != nil || len(claimed) == 0 {
				b.Fatalf("claimed %d jobs: %v", len(claimed), err)
			}
			raws = append(raws, claimed...)
		}
		runIDs := benchIDs(b.N)
		for i, raw := range raws {
			if err := d.InsertRunStub(ctx, runIDs[i], raw, time.Now(), "", "bench"); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			out, err := d.Finalize(ctx, raws[i], runIDs[i], Result{}, nil, time.Now())
			if err != nil || out.Superseded {
				b.Fatalf("finalize superseded=%v: %v", out.Superseded, err)
			}
		}
	})
}

// benchDriver is the dialect's Driver for db, with the pragma check skipped:
// the benchmark's database is configured by openBenchSQLite.
func benchDriver(b *testing.B, db *gorm.DB) Driver {
	b.Helper()
	if db.Name() == "postgres" {
		return NewPostgresDriver(execOf(db))
	}
	d, err := NewSQLiteDriverWithOptions(execOf(db), SQLiteOpts{SkipPragmaCheck: true})
	if err != nil {
		b.Fatal(err)
	}
	return d
}

// seedBenchJobs inserts n available jobs on the default queue.
func seedBenchJobs(ctx context.Context, b *testing.B, db *gorm.DB, n int) {
	b.Helper()
	items := make([]BatchItem, n)
	for i := range items {
		items[i] = BatchItem{Kind: "bench.hot", Args: []byte(`{"n":1}`)}
	}
	if _, err := InsertMany(ctx, NewClient(execOf(db)), items, BatchOpts{}); err != nil {
		b.Fatal(err)
	}
}

// benchIDs mints n run ids before the timer starts.
func benchIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = models.NewID()
	}
	return ids
}
