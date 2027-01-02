//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// benchHeldJobs is how many jobs are held in these benchmarks. With -short it is a hundredth.
func benchHeldJobs() int {
	if testing.Short() {
		return 10_000
	}
	return 1_000_000
}

// benchHeldColumns are the columns that seedHoldBench adds for a job held for its limit, one of 500 keys.
const (
	benchHeldColumns = `, limit_name, limit_key, held_at, hold_reason`
	benchHeldValues  = `, 'customer', 'k' || g % 500, now(), 'limit'`
)

// seedHoldBench inserts n jobs in state on queue, due for an hour, with the values, in SQL, of more columns.
func seedHoldBench(b *testing.B, db Executor, n int, queue, state, columns, values string) {
	b.Helper()
	mustExec(b, db, `INSERT INTO jobs (id, created_at, updated_at, kind, queue, args, scheduled_at, state`+columns+`)
		SELECT uuidv7()::text, now(), now(), 'report', $1, '{}', now() - interval '1 hour' + g * interval '1 microsecond', $2`+values+`
		FROM generate_series(1, $3::int) AS g`, queue, state, n)
}

// vacuumBench leaves the measured calls nothing to pay for that the seeding wrote.
func vacuumBench(b *testing.B, db Executor) {
	b.Helper()
	for _, query := range []string{`VACUUM ANALYZE jobs`, `VACUUM ANALYZE job_keys`, `CHECKPOINT`} {
		mustExec(b, db, query)
	}
}

// BenchmarkClaimBesideHeldPostgres measures a claim of 8 jobs beside 1,000,000 held ones, beside as many
// that have finished, and beside neither. The others are stored half before and half after the 100,000
// that are ready. Each iteration claims once in each of the three, and they take turns at going first, so
// that what else the machine does falls on all alike. It reports the median and the 99th percentile of
// each, in microseconds. Run it at a fixed count. The ready jobs last for 12,000 claims in all:
//
//	go test -tags=integration -run '^$' -bench BenchmarkClaimBesideHeldPostgres -benchtime 4000x -count 3 ./internal/core/
func BenchmarkClaimBesideHeldPostgres(b *testing.B) {
	const batch = 8
	ctx := context.Background()
	others := []struct{ name, state, columns, values string }{
		{name: "alone"},
		{"finished", "succeeded", `, limit_name, limit_key, finalized_at`, `, 'customer', 'k' || g % 500, now()`},
		{"held", "held", benchHeldColumns, benchHeldValues},
	}
	drivers := make([]Driver, len(others))
	for i, o := range others {
		db := NewPostgresIsolatedDB(b)
		half := func() {
			if o.state != "" {
				seedHoldBench(b, db, benchHeldJobs()/2, defaultQueue, o.state, o.columns, o.values)
			}
		}
		half()
		seedHoldBench(b, db, 100_000, defaultQueue, "available", "", "")
		half()
		vacuumBench(b, db)
		drivers[i] = benchDriver(b, db)
	}
	b.Run("claim8", func(b *testing.B) {
		took := make([][]time.Duration, len(drivers))
		for n := range b.N {
			for k := range drivers {
				i := (n + k) % len(drivers)
				start := time.Now()
				jobs, err := drivers[i].Dequeue(ctx, []string{defaultQueue}, AnyClass, true, batch, time.Hour)
				took[i] = append(took[i], time.Since(start))
				if err != nil || len(jobs) != batch {
					b.Fatalf("claimed %d jobs, not %d; the ready ones last for 12,000 claims in all: %v", len(jobs), batch, err)
				}
			}
		}
		for i, o := range others {
			reportBenchPercentiles(b, o.name, took[i])
		}
	})
}

// BenchmarkGatePassPostgres measures a pass of the gate over 500 jobs that have come due, one of each of
// 500 keys. A key has room for one more job, and jobs held on two queues and on a third, which is paused
// and has 1,000,000 of them. It reports the median and the 99th percentile in microseconds. Run it at a
// fixed count:
//
//	go test -tags=integration -run '^$' -bench BenchmarkGatePassPostgres -benchtime 300x ./internal/core/
func BenchmarkGatePassPostgres(b *testing.B) {
	const keys = 500
	ctx := context.Background()
	db := NewPostgresIsolatedDB(b)
	storeRule(b, db, "customer", LimitRule{MaxConcurrent: 2})
	seedHoldBench(b, db, keys, "a", "running", `, limit_name, limit_key`, `, 'customer', 'k' || g % 500`)
	for queue, n := range map[string]int{"a": 40 * keys, "b": 40 * keys, "paused": benchHeldJobs()} {
		seedHoldBench(b, db, n, queue, "held", benchHeldColumns, benchHeldValues)
	}
	require.NoError(b, PauseQueue(ctx, db, "paused"))
	vacuumBench(b, db)
	b.Run("due500", func(b *testing.B) {
		took := make([]time.Duration, b.N)
		for i := range took {
			b.StopTimer()
			seedHoldBench(b, db, keys, []string{"a", "b"}[i%2], "held", benchHeldColumns+`, hold_until`,
				`, 'customer', 'k' || g % 500, now(), 'due', now()`)
			b.StartTimer()
			start := time.Now()
			if _, err := gatePass(ctx, db, nil, 0); err != nil {
				b.Fatal(err)
			}
			took[i] = time.Since(start)
			b.StopTimer()
			// What the pass has let in ends, which makes the room for the next one.
			if n, err := db.Exec(ctx, `UPDATE jobs SET state = 'succeeded', finalized_at = now() WHERE state = 'available'`); err != nil || n != keys {
				b.Fatalf("a pass let in %d jobs, not %d: %v", n, keys, err)
			}
			b.StartTimer()
		}
		reportBenchPercentiles(b, "pass", took)
	})
}
