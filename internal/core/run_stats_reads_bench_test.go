package core

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// BenchmarkRunStatsReadCalls measures, one call at a time, the reads behind a
// dashboard's history and an operator's incident views: a page of the finish
// feed, a day of queue depth, the stats, their series, baselines, anomalies
// and error groups, queue health and recent failures, a page of the control
// history and of node starts, the node and limiter listings, and a run's log
// lines. It runs on a SQLite file in WAL mode; its PostgreSQL mirror is
// BenchmarkRunStatsReadCallsPostgres.
//
// Every call reads the same seeded rows and writes nothing, so the time and the
// allocations reported are the read's own:
//
//	go test -run '^$' -bench BenchmarkRunStatsReadCalls -benchmem ./internal/core/
func BenchmarkRunStatsReadCalls(b *testing.B) {
	benchRunStatsReadCalls(b, openBenchSQLite(b))
}

// The benchmark fixture's size: two days of runs, rolled up but for the last
// two hours, and beside them the control history, nodes, limiters, queue
// samples and log lines a busy deployment holds.
const (
	benchStatsRuns    = 20_000
	benchStatsSpan    = 48 * time.Hour
	benchAuditEntries = 1000
	benchNodes        = 50
	benchLimiters     = 20
	benchLogLines     = 200
)

// seedRunStatsBench writes the benchmark's fixture around now, the end of the
// history, and returns the run whose log lines it wrote.
func seedRunStatsBench(b *testing.B, db Executor, now time.Time) string {
	b.Helper()
	rng := rand.New(rand.NewPCG(31, 7)) //nolint:gosec // deterministic fixture
	runs := randomHistory(rng, benchStatsRuns, now.Add(-benchStatsSpan), benchStatsSpan)
	for i := range runs {
		runs[i].Legacy = false
	}
	seedHistory(b, db, runs)
	rollupAll(b, db, now.Add(-2*time.Hour+defaultStatsRollupGrace))

	var live []jobRow
	states := []JobState{StateAvailable, StateRetryable, StateScheduled, StateRunning, StatePaused}
	for i := range 500 {
		at := now.Add(-time.Duration(500-i) * time.Second)
		state := states[i%len(states)]
		scheduled := at
		if state == StateScheduled {
			scheduled = now.Add(time.Hour)
		}
		live = append(live, jobRow{
			ID: mintIDAt(at), Kind: "bench.live", Queue: fmt.Sprintf("bench-q%d", i%4), State: string(state),
			MaxAttempts: 3, CreatedAt: at, UpdatedAt: at, ScheduledAt: scheduled, Args: jsonText(`{}`),
		})
	}
	benchCreate(b, db, live)

	audit := make([]jobAuditRow, benchAuditEntries)
	for i := range audit {
		audit[i] = jobAuditRow{
			ID: ids.NewID(), CreatedAt: now.Add(-time.Duration(benchAuditEntries-i) * time.Minute),
			TargetType: string(AuditTargetJob), TargetID: live[i%len(live)].ID, Action: string(AuditRetried),
			ActorType: string(ActorUser), ActorID: "ops@example.com", Details: jsonText(`{"from_state": "discarded"}`),
		}
	}
	benchCreate(b, db, audit)

	nodes := make([]jobNodeRow, benchNodes)
	for i := range nodes {
		id := ids.NewID()
		started := now.Add(-time.Duration(benchNodes-i) * time.Hour)
		nodes[i] = jobNodeRow{
			ID: id, ExecutorID: "host-" + id + ":42", Host: "host-" + id, Version: "v1.2", CommitHash: "c0ffee",
			StartedAt: started, HeartbeatAt: now.Add(-time.Duration(i) * time.Second),
			Runners: jsonText(`[{"queues": ["default"], "in_flight": 1, "concurrency": 4, "executor_class": "cpu"}]`),
			Kinds:   jsonText(`["mail.send", "report.build"]`),
		}
		if i%3 == 0 {
			stopped := started.Add(30 * time.Minute)
			nodes[i].StoppedAt = &stopped
		}
	}
	benchCreate(b, db, nodes)

	var (
		buckets []limiterBucketRow
		holds   []limiterHoldRow
	)
	for i := range benchLimiters {
		resource := fmt.Sprintf("bench:res-%02d", i)
		buckets = append(buckets, limiterBucketRow{Resource: resource, Tokens: i, RefilledAt: now, UpdatedAt: now})
		for h := range 3 {
			holds = append(holds, limiterHoldRow{
				Token: ids.NewID(), Resource: resource, N: 1, ExpiresAt: now.Add(time.Duration(h-1) * time.Minute),
			})
		}
	}
	benchCreate(b, db, buckets)
	benchCreate(b, db, holds)

	samples := make([]jobQueueSampleRow, 0, 1440)
	for m := range 1440 {
		samples = append(samples, jobQueueSampleRow{
			Queue: "bench-q0", SampledAt: now.Add(-time.Duration(1440-m) * time.Minute), Ready: int64(m % 50),
			Running: int64(m % 8), OldestReadyMs: int64(m * 10),
		})
	}
	benchCreate(b, db, samples)

	runID := ids.NewID()
	lines := make([]jobRunLogRow, benchLogLines)
	for i := range lines {
		lines[i] = jobRunLogRow{
			RunID: runID, Seq: int64(i + 1), JobID: live[0].ID, LoggedAt: now.Add(time.Duration(i) * time.Millisecond),
			Level: int64(slog.LevelInfo), Message: "processed a batch", Attrs: jsonText(`{"n": 50, "batch": 7}`),
		}
	}
	benchCreate(b, db, lines)
	return runID
}

// benchCreate inserts rows, every column written, failing the benchmark on an
// error.
func benchCreate[T any](b *testing.B, db Executor, rows []T) {
	b.Helper()
	switch rows := any(rows).(type) {
	case []jobRow:
		for i := range rows {
			if err := createJob(context.Background(), db, &rows[i]); err != nil {
				b.Fatalf("seed %T: %v", rows, err)
			}
		}
	case []jobAuditRow:
		for _, r := range rows {
			insertAudit(b, db, r)
		}
	case []jobNodeRow:
		for _, r := range rows {
			insertNode(b, db, r)
		}
	case []limiterBucketRow:
		insertLimiterBucketRows(b, db, rows...)
	case []limiterHoldRow:
		insertLimiterHoldRows(b, db, rows...)
	case []jobQueueSampleRow:
		insertQueueSampleRows(b, db, rows...)
	case []jobRunLogRow:
		insertRunLogRows(b, db, rows...)
	default:
		b.Fatalf("seed %T: no inserter", rows)
	}
}

// benchRunStatsReadCalls runs one sub-benchmark per read on db, seeded once.
func benchRunStatsReadCalls(b *testing.B, db Executor) {
	b.Helper()
	now := rollupBase.Add(benchStatsSpan)
	runID := seedRunStatsBench(b, db, now)
	if dialectOf(db) == DialectPostgres {
		if _, err := db.Exec(context.Background(), `ANALYZE`); err != nil {
			b.Fatal(err)
		}
	}
	ctx := fixedClockCtx(now)
	day := StatsParams{From: now.Add(-24 * time.Hour), To: now}
	for _, c := range []struct {
		name string
		call func(ctx context.Context) error
	}{
		{"ListRunFinishesPage100", func(ctx context.Context) error {
			_, err := ListRunFinishes(ctx, db, ListRunFinishesParams{Since: now.Add(-24 * time.Hour)})
			return err
		}},
		{"QueueDepthHistoryDay", func(ctx context.Context) error {
			_, err := QueueDepthHistory(ctx, db, QueueHistoryParams{Queue: "bench-q0", From: now.Add(-24 * time.Hour)})
			return err
		}},
		{"Stats24h", func(ctx context.Context) error { _, err := Stats(ctx, db, day); return err }},
		{"Stats24hByQueue", func(ctx context.Context) error {
			p := day
			p.GroupBy = StatsByQueue
			_, err := Stats(ctx, db, p)
			return err
		}},
		{"StatsSeries24hHourly", func(ctx context.Context) error {
			_, err := StatsSeries(ctx, db, SeriesParams{From: day.From, To: day.To})
			return err
		}},
		{"BaselinesMemoized", func(ctx context.Context) error { _, err := Baselines(ctx, db, 0); return err }},
		{"Anomalies", func(ctx context.Context) error { _, err := Anomalies(ctx, db, AnomalyParams{}); return err }},
		{"ErrorGroups24h", func(ctx context.Context) error {
			_, err := ErrorGroups(ctx, db, ErrorGroupsParams{From: day.From, To: day.To})
			return err
		}},
		{"SampleQueueHealth", func(ctx context.Context) error { _, err := SampleQueueHealth(ctx, db); return err }},
		{"RecentFailures", func(ctx context.Context) error {
			_, err := RecentFailures(ctx, db, RecentFailuresParams{})
			return err
		}},
		{"ListAuditPage50", func(ctx context.Context) error { _, err := ListAudit(ctx, db, ListAuditParams{}); return err }},
		{"ListNodeStartsPage", func(ctx context.Context) error {
			_, err := ListNodeStarts(ctx, db, NodeStartsParams{})
			return err
		}},
		{"ListNodes", func(ctx context.Context) error { _, err := ListNodes(ctx, db, ListNodesParams{}); return err }},
		{"ListLimiters", func(ctx context.Context) error { _, err := ListLimiters(ctx, db); return err }},
		{"ListRunLogs200", func(ctx context.Context) error {
			_, err := ListRunLogs(ctx, db, runID, ListRunLogsParams{})
			return err
		}},
	} {
		b.Run(c.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := c.call(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
