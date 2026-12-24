//go:build loadtest

package loadtest

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// benchJobs is the depth every benchmark here runs at.
const benchJobs = 100_000

// benchDSN resolves the target for a benchmark, or skips.
//
// The order is deliberate: short mode first, then the harness's own variable.
// There is no fallback to FLYWHEEL_TEST_DATABASE_URL, and that omission is the
// point — the integration workflow sets that one, and a 100k benchmark that
// started itself there would run for minutes inside a job budgeted in seconds.
func benchDSN(b *testing.B) string {
	b.Helper()
	if testing.Short() {
		b.Skip("skipping the load harness in short mode")
	}
	dsn := envOrEmpty(databaseURLEnv)
	if dsn == "" {
		b.Skipf("%s is not set; skipping the load benchmarks", databaseURLEnv)
	}
	return dsn
}

// baselineConfig is the shape every benchmark derives from.
//
// One function owns it so the benchmarks differ only where they mean to. In
// particular BenchmarkClaimNoPerfIndexes100k mutates a single field of this
// config, which makes it structurally impossible for the index-condition
// comparison to differ in more than the index condition.
func baselineConfig(dsn string) Config {
	return Config{
		DSN:     dsn,
		Jobs:    benchJobs,
		Seed:    1,
		Runners: 4,
		Workers: 8,
		Mix:     WorkloadDrainOnly,
		Indexes: IndexesFull,
		// A no-op worker isolates the database path: with no simulated work, the
		// reported throughput is the runtime's own ceiling rather than a
		// measurement of how long the harness chose to sleep.
		WorkDuration:   0,
		SampleInterval: time.Second,
		Timeout:        30 * time.Minute,
	}
}

// runBenchmark drives cfg for b.N iterations, timing only the drive phase.
//
// StopTimer and StartTimer bracket provisioning and seeding on every iteration.
// b.ResetTimer would not do: it only discards setup that ran once before the
// loop, and here the setup — a fresh schema and 100k rows — runs inside it and
// is most of the wall clock.
//
// The reported metrics are throughput and the two percentiles, because ns/op for
// a whole 100k run is a number benchstat can compare but nobody can interpret.
func runBenchmark(b *testing.B, cfg Config) {
	b.Helper()

	var (
		totalJobs   float64
		totalTime   float64
		claimP99    float64
		finalizeP99 float64
	)

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		h, err := newHarness(context.Background(), cfg)
		if h == nil {
			b.Fatalf("newHarness: %v", err)
		}
		if err != nil {
			_ = h.Close(context.Background())
			b.Fatalf("newHarness: %v", err)
		}
		p, specs := h.prepareWorkload()
		if _, err := h.insert(context.Background(), p, specs); err != nil {
			_ = h.Close(context.Background())
			b.Fatalf("seed: %v", err)
		}
		b.StartTimer()

		start := time.Now()
		driveErr := h.drive(context.Background())
		elapsed := time.Since(start)

		b.StopTimer()
		if driveErr != nil {
			_ = h.Close(context.Background())
			b.Fatalf("drive: %v", driveErr)
		}
		totalJobs += float64(p.TotalJobs())
		totalTime += elapsed.Seconds()
		claimP99 += float64(h.timings.claim.latency().P99.Nanoseconds())
		finalizeP99 += float64(h.timings.finalize.latency().P99.Nanoseconds())
		if err := h.Close(context.Background()); err != nil {
			b.Fatalf("close: %v", err)
		}
		b.StartTimer()
	}
	b.StopTimer()

	if totalTime > 0 {
		b.ReportMetric(totalJobs/totalTime, "jobs/s")
	}
	if b.N > 0 {
		b.ReportMetric(claimP99/float64(b.N), "claim-p99-ns")
		b.ReportMetric(finalizeP99/float64(b.N), "finalize-p99-ns")
	}
}

// BenchmarkClaim100k drains 100,000 pre-seeded jobs with the full production
// index set. It is the baseline every other number here is compared against.
func BenchmarkClaim100k(b *testing.B) {
	runBenchmark(b, baselineConfig(benchDSN(b)))
}

// BenchmarkClaimNoPerfIndexes100k is the same run with only the
// correctness-bearing indexes installed, which is what quantifies the
// performance indexes.
//
// It derives its config from BenchmarkClaim100k's and mutates exactly one field.
// That is not tidiness: two hand-written configs would eventually drift in a
// second field, and the delta between them would then measure something nobody
// named.
func BenchmarkClaimNoPerfIndexes100k(b *testing.B) {
	cfg := baselineConfig(benchDSN(b))
	cfg.Indexes = IndexesCorrectness
	runBenchmark(b, cfg)
}

// BenchmarkFinalize100k drains the same depth with a small per-job work
// duration, so finalize is measured against a dispatch loop that is doing
// something rather than one spinning as fast as the claim allows.
func BenchmarkFinalize100k(b *testing.B) {
	cfg := baselineConfig(benchDSN(b))
	cfg.WorkDuration = time.Millisecond
	runBenchmark(b, cfg)
}

// BenchmarkEnqueue100k measures the producer API: 100,000 single-row inserts
// through Enqueue, with nothing draining them.
func BenchmarkEnqueue100k(b *testing.B) {
	cfg := baselineConfig(benchDSN(b))
	cfg.Mix = WorkloadEnqueueOnly
	runEnqueueBenchmark(b, cfg)
}

// runEnqueueBenchmark times the seed rather than the drive, since for this mix
// the insert is the measurement.
func runEnqueueBenchmark(b *testing.B, cfg Config) {
	b.Helper()

	var totalJobs, totalTime float64

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		h, err := newHarness(context.Background(), cfg)
		if h == nil {
			b.Fatalf("newHarness: %v", err)
		}
		if err != nil {
			_ = h.Close(context.Background())
			b.Fatalf("newHarness: %v", err)
		}
		p, specs := h.prepareWorkload()
		b.StartTimer()

		elapsed, seedErr := h.insert(context.Background(), p, specs)

		b.StopTimer()
		if seedErr != nil {
			_ = h.Close(context.Background())
			b.Fatalf("seed: %v", seedErr)
		}
		totalJobs += float64(len(specs))
		totalTime += elapsed.Seconds()
		if err := h.Close(context.Background()); err != nil {
			b.Fatalf("close: %v", err)
		}
		b.StartTimer()
	}
	b.StopTimer()

	if totalTime > 0 {
		b.ReportMetric(totalJobs/totalTime, "jobs/s")
	}
}

// BenchmarkEnqueueBatched100k measures the bulk producer API: 100,000 rows
// through flywheel.InsertMany, swept across chunk sizes to justify the default.
//
// It coexists with BenchmarkEnqueue100k (single-row through Enqueue) rather than
// replacing it — the two are the before/after of the same 100k enqueue — and its
// name keeps it inside a -bench=BenchmarkEnqueue filter. The sub-benchmarks vary
// only the chunk size, so the delta between them is attributable to nothing else.
func BenchmarkEnqueueBatched100k(b *testing.B) {
	dsn := benchDSN(b)
	for _, chunk := range []int{250, 500, 1000, 2000} {
		b.Run(fmt.Sprintf("chunk=%d", chunk), func(b *testing.B) {
			cfg := baselineConfig(dsn)
			cfg.Mix = WorkloadEnqueueOnly
			runBatchedEnqueueBenchmark(b, cfg, chunk)
		})
	}
}

// runBatchedEnqueueBenchmark times seedInsertMany — the bulk enqueue path through
// the exported InsertMany — at the given chunk size, reporting jobs/s.
//
// Like runEnqueueBenchmark it times the seed rather than a drive, since for this
// mix the insert is the measurement; the harness provisioning is bracketed out of
// the timer on every iteration.
func runBatchedEnqueueBenchmark(b *testing.B, cfg Config, chunkSize int) {
	b.Helper()
	runSeedBenchmark(b, cfg, func(ctx context.Context, h *Harness, specs []jobSpec) error {
		return seedInsertMany(ctx, h.work, h.cfg, specs, chunkSize, func(n int) { h.prog.enqueued.Add(int64(n)) })
	})
}

// BenchmarkEnqueueBatchedKeyed100k measures an idempotent bulk load: 100,000
// rows through flywheel.InsertMany at the default chunk of 1,000, each carrying a
// UniqueKey of its own. A keyed chunk is the one whose landed rows are not known
// in advance, so this is the measurement of how a chunk learns them.
func BenchmarkEnqueueBatchedKeyed100k(b *testing.B) {
	cfg := baselineConfig(benchDSN(b))
	cfg.Mix = WorkloadEnqueueOnly
	runSeedBenchmark(b, cfg, func(ctx context.Context, h *Harness, specs []jobSpec) error {
		return seedInsertManyKeyed(ctx, h.work, h.cfg, specs, 1000, func(n int) { h.prog.enqueued.Add(int64(n)) })
	})
}

// runSeedBenchmark times seed, a bulk enqueue of the prepared workload, and
// reports jobs/s; the harness provisioning is bracketed out of the timer on
// every iteration, as runBatchedEnqueueBenchmark does.
func runSeedBenchmark(b *testing.B, cfg Config, seed func(ctx context.Context, h *Harness, specs []jobSpec) error) {
	b.Helper()

	var totalJobs, totalTime float64

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		h, err := newHarness(context.Background(), cfg)
		if h == nil {
			b.Fatalf("newHarness: %v", err)
		}
		if err != nil {
			_ = h.Close(context.Background())
			b.Fatalf("newHarness: %v", err)
		}
		_, specs := h.prepareWorkload()
		b.StartTimer()

		start := time.Now()
		seedErr := seed(context.Background(), h, specs)
		elapsed := time.Since(start)

		b.StopTimer()
		if seedErr != nil {
			_ = h.Close(context.Background())
			b.Fatalf("seed: %v", seedErr)
		}
		totalJobs += float64(len(specs))
		totalTime += elapsed.Seconds()
		if err := h.Close(context.Background()); err != nil {
			b.Fatalf("close: %v", err)
		}
		b.StartTimer()
	}
	b.StopTimer()

	if totalTime > 0 {
		b.ReportMetric(totalJobs/totalTime, "jobs/s")
	}
}

// BenchmarkEnqueueBatchedStamped100k measures what stamping costs a bulk
// enqueue: 100,000 rows through flywheel.InsertMany at chunk 1,000, once plain
// and once through a Client whose InsertHook returns three short keys, each job
// carrying two tags and three metadata keys of its own. Both arms run on one
// binary through the same timing loop, so the difference between them is the
// stamp alone, and the name keeps it inside a -bench=BenchmarkEnqueue filter.
func BenchmarkEnqueueBatchedStamped100k(b *testing.B) {
	dsn := benchDSN(b)
	for _, stamp := range []seedStamp{seedStampNone, seedStampHookTagsMetadata} {
		b.Run("stamp="+stamp.String(), func(b *testing.B) {
			cfg := baselineConfig(dsn)
			cfg.Mix = WorkloadEnqueueOnly
			runStampedEnqueueBenchmark(b, cfg, 1000, stamp)
		})
	}
}

// runStampedEnqueueBenchmark times seedInsertManyStamped at the given chunk size
// and stamp, reporting jobs/s, as runBatchedEnqueueBenchmark times the plain
// seed: the harness provisioning is bracketed out of the timer on every
// iteration.
func runStampedEnqueueBenchmark(b *testing.B, cfg Config, chunkSize int, stamp seedStamp) {
	b.Helper()
	runSeedBenchmark(b, cfg, func(ctx context.Context, h *Harness, specs []jobSpec) error {
		return seedInsertManyStamped(ctx, h.work, h.cfg, specs, chunkSize, stamp,
			func(n int) { h.prog.enqueued.Add(int64(n)) })
	})
}

// heartbeatBenchConfig is the shape both halves of the A/B derive from.
//
// The work duration and the lease are the whole design. At 25 ms of work against
// a 1 s lease the heartbeat's default interval is one third of a second, so a
// job lives a fraction of an interval and most attempts pay *nothing* — which is
// the honest common case and would measure a difference of zero. The 4-runner ×
// 8-worker drain is what makes the difference visible: at that concurrency there
// are always 32 attempts in flight, so renewals land continuously even though no
// single attempt outlives its lease.
func heartbeatBenchConfig(dsn string) Config {
	cfg := baselineConfig(dsn)
	cfg.WorkDuration = 25 * time.Millisecond
	cfg.Lease = time.Second
	return cfg
}

// BenchmarkDrainWithHeartbeatOff and BenchmarkDrainWithHeartbeatOn are the two
// halves of the heartbeat's write-cost measurement (run them together with
// -bench 'BenchmarkDrainWithHeartbeat' and compare with benchstat).
//
// They are a same-binary A/B and not a comparison against the published
// baseline, which would be neither: the baseline was taken on a different
// commit, at a different work duration, with a derived lease. The only field
// that differs between these two is Heartbeat, so the delta is attributable to
// renewal and to nothing else.
//
// Read the result as write amplification, not as a slowdown. A workload whose
// jobs are shorter than the lease pays roughly nothing; one whose jobs are
// longer pays one UPDATE per job per third-of-lease and buys a correctness
// guarantee it did not previously have. See docs/BENCHMARKS.md.
func BenchmarkDrainWithHeartbeatOff(b *testing.B) {
	cfg := heartbeatBenchConfig(benchDSN(b))
	cfg.Heartbeat = -1 // renewal disabled: the pre-v0.7.0 fixed-lease behavior
	runBenchmark(b, cfg)
}

// BenchmarkDrainWithHeartbeatOn is the other half; see the Off half's comment.
func BenchmarkDrainWithHeartbeatOn(b *testing.B) {
	runBenchmark(b, heartbeatBenchConfig(benchDSN(b)))
}

// logCaptureBenchConfig is the shape both halves of the run-log capture A/B
// derive from: the heartbeat A/B's drain, each job logging defaultLogLines
// lines at info before it works. Both halves log the same lines to the same
// discarding handler, so the only field that differs is CaptureLogs.
func logCaptureBenchConfig(dsn string) Config {
	cfg := heartbeatBenchConfig(dsn)
	cfg.LogLines = defaultLogLines
	return cfg
}

// BenchmarkDrainWithLogCaptureOff and BenchmarkDrainWithLogCaptureOn are the two
// halves of the run-log capture's cost (run them together with -bench
// 'BenchmarkDrainWithLogCapture' and compare with benchstat). With capture on,
// every attempt's lines are encoded and kept in memory and written in one
// batched insert after its finalize, since a 25 ms job ends inside one
// heartbeat interval. See docs/BENCHMARKS.md.
func BenchmarkDrainWithLogCaptureOff(b *testing.B) {
	runBenchmark(b, logCaptureBenchConfig(benchDSN(b)))
}

// BenchmarkDrainWithLogCaptureOn is the other half; see the Off half's comment.
func BenchmarkDrainWithLogCaptureOn(b *testing.B) {
	cfg := logCaptureBenchConfig(benchDSN(b))
	cfg.CaptureLogs = true
	runBenchmark(b, cfg)
}

// BenchmarkSweep100k measures a sweep that reclaims nothing.
//
// That is deliberate and the doc comment has to say so, because "sweep with
// 100,000 rows present and no expired leases" sounds like a test that does
// nothing. It is the opposite: a no-op sweep is the fixed cost a scheduler pays
// forever, on every interval, for the entire life of a deployment — and it is
// exactly where jobs_running_leased earns its keep, because without that index
// the sweep's "find expired leases" predicate scans the whole table to find
// nothing.
//
// Read it as steady-state cost, never as reclaim throughput.
func BenchmarkSweep100k(b *testing.B) {
	cfg := baselineConfig(benchDSN(b))

	h, err := newHarness(context.Background(), cfg)
	if h == nil {
		b.Fatalf("newHarness: %v", err)
	}
	defer func() {
		if closeErr := h.Close(context.Background()); closeErr != nil {
			b.Errorf("close: %v", closeErr)
		}
	}()
	if err != nil {
		b.Fatalf("newHarness: %v", err)
	}

	p, specs := h.prepareWorkload()
	if _, err := h.insert(context.Background(), p, specs); err != nil {
		b.Fatalf("seed: %v", err)
	}

	// Every seeded job is available, not running, so no lease has expired and
	// every sweep reclaims zero.
	sweeper := newTimingDriver(h.inner, h.timings, 0)

	b.ResetTimer()
	for range b.N {
		reclaimed, err := sweeper.Sweep(context.Background(), time.Now())
		if err != nil {
			b.Fatalf("sweep: %v", err)
		}
		if reclaimed != 0 {
			b.Fatalf("this benchmark measures the no-op sweep; it reclaimed %d", reclaimed)
		}
	}
	b.StopTimer()

	b.ReportMetric(float64(h.timings.sweep.latency().P99.Nanoseconds()), "sweep-p99-ns")
}
