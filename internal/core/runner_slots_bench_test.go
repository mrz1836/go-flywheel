package core

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// slowReadSQL is a read that keeps its connection for tens of milliseconds, whatever
// the database holds.
const slowReadSQL = `WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) SELECT max(i) FROM n`

// BenchmarkRunnerSQLiteConcurrency measures how many jobs a second one Runner drains
// from a SQLite file at 1, 8 and 32 slots: jobs that do nothing, which leave only the
// runtime's own writes, and jobs that wait 20 ms, as on a request. Each runs alone, and
// beside a loop of slow reads on the Runner's pool, whose size is database/sql's default.
//
// One operation is one drain of a queue seeded before the timer starts: 2,000 empty jobs,
// or 50 waiting ones a slot, so that each takes about a second. It reports the jobs a
// second, and the longest any finalize took, waiting for its turn at the file included:
//
//	go test -run '^$' -bench BenchmarkRunnerSQLiteConcurrency -benchtime 3x ./internal/core/
func BenchmarkRunnerSQLiteConcurrency(b *testing.B) {
	for _, work := range []struct {
		name string
		wait time.Duration
		jobs func(slots int) int
	}{
		{"empty", 0, func(int) int { return 2000 }},
		{"wait20ms", 20 * time.Millisecond, func(slots int) int { return 50 * slots }},
	} {
		for _, reads := range []bool{false, true} {
			for _, slots := range []int{1, 8, 32} {
				b.Run(fmt.Sprintf("%s/reads=%t/slots=%d", work.name, reads, slots), func(b *testing.B) {
					benchSQLiteDrain(b, slots, work.jobs(slots), work.wait, reads)
				})
			}
		}
	}
}

// benchSQLiteDrain times b.N drains of jobs jobs, each of which waits for wait, on a
// Runner of slots slots over a fresh file.
func benchSQLiteDrain(b *testing.B, slots, jobs int, wait time.Duration, reads bool) {
	b.Helper()
	reg := NewRegistry()
	Register(reg, benchSlotWorker{wait: wait})
	var slowest atomic.Int64
	var draining time.Duration
	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		db := openBenchSQLite(b)
		seedBenchJobs(b.Context(), b, db, jobs)
		r := rwRunner(b, db, reg, func(cfg *RunnerConfig) {
			cfg.Concurrency = slots
			cfg.Driver = &finalizeTimer{Driver: cfg.Driver, slowest: &slowest}
		})
		stopReads := func() {}
		if reads {
			stopReads = readInALoop(b, db)
		}
		began := time.Now()
		b.StartTimer()
		if err := r.RunUntilIdle(b.Context()); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		draining += time.Since(began)
		stopReads()
		if n := countJobsInState(b, db, StateSucceeded); n != int64(jobs) {
			b.Fatalf("%d of %d jobs succeeded", n, jobs)
		}
		_ = db.sql.Close()
		b.StartTimer()
	}
	b.StopTimer()
	b.ReportMetric(float64(b.N*jobs)/draining.Seconds(), "jobs/s")
	b.ReportMetric(float64(slowest.Load())/float64(time.Millisecond), "finalize-max-ms")
}

// readInALoop sends slowReadSQL on db, one after another, until the function it returns
// is called.
func readInALoop(b *testing.B, db Executor) (stop func()) {
	b.Helper()
	ctx, cancel := context.WithCancel(b.Context())
	var reading sync.WaitGroup
	reading.Go(func() {
		for ctx.Err() == nil {
			var n int
			if err := db.QueryRow(ctx, slowReadSQL).Scan(&n); err != nil && ctx.Err() == nil {
				b.Error(err)
				return
			}
		}
	})
	return func() {
		cancel()
		reading.Wait()
	}
}

// benchSlotWorker runs the jobs seedBenchJobs wrote. Each waits for wait.
type benchSlotWorker struct{ wait time.Duration }

func (benchSlotWorker) Kind() string { return "bench.hot" }

func (w benchSlotWorker) Work(context.Context, *Job[runWorkArgs]) (Result, error) {
	time.Sleep(w.wait)
	return Result{}, nil
}

// finalizeTimer is a Driver that keeps the longest time any Finalize took, in
// nanoseconds.
type finalizeTimer struct {
	Driver

	slowest *atomic.Int64
}

// Unwrap returns the driver inside, as a wrapped Driver must.
func (d *finalizeTimer) Unwrap() Driver { return d.Driver }

func (d *finalizeTimer) Finalize(
	ctx context.Context, raw RawJob, runID string, result Result, workErr error, finishedAt time.Time,
) (FinalizeOutcome, error) {
	began := time.Now()
	out, err := d.Driver.Finalize(ctx, raw, runID, result, workErr, finishedAt)
	took := int64(time.Since(began))
	for longest := d.slowest.Load(); took > longest && !d.slowest.CompareAndSwap(longest, took); {
		longest = d.slowest.Load()
	}
	return out, err
}
