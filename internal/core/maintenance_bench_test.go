package core

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
)

// BenchmarkMaintenanceCalls measures, one call at a time, the statements that
// keep the database bounded: a retention batch of 1,000 finished jobs with
// their runs, finish entries and log lines (one transaction, so the time is the
// transaction's length); a control-history prune batch of 1,000 entries; the
// replace of one rolled hour of 1,000 runs; a stats rollup pass with nothing to
// roll; RetentionStatus with two rules; and a queue sample of 20 queues. It
// runs on a SQLite file in WAL mode with _txlock=immediate; its PostgreSQL
// mirror is BenchmarkMaintenanceCallsPostgres.
//
// Each call works on rows seeded before the timer starts, so the time and the
// allocations reported are the call's own. Run it at a fixed count, so every
// round works on the same number of rows:
//
//	go test -run '^$' -bench BenchmarkMaintenanceCalls -benchtime 100x -benchmem ./internal/core/
func BenchmarkMaintenanceCalls(b *testing.B) {
	benchMaintenanceCalls(b, openBenchSQLite)
}

// benchMaintenanceBatch is the rows one measured retention or prune batch
// deletes, and the runs one measured rolled hour holds.
const benchMaintenanceBatch = 1000

// benchMaintenanceBase is the whole UTC hour the benchmark's rows start at.
func benchMaintenanceBase() time.Time {
	return time.Date(2026, 3, 2, 0, 0, 0, 0, time.UTC)
}

// benchMaintenanceCalls runs the sub-benchmarks on databases open returns, a
// fresh one for each.
//
//nolint:gocognit // one sub-benchmark per call, each with its own fixture
func benchMaintenanceCalls(b *testing.B, open func(*testing.B) *testDB) {
	b.Helper()
	ctx := context.Background()
	base := benchMaintenanceBase()

	b.Run("retentionBatch1000", func(b *testing.B) {
		db := open(b)
		seedBenchFinishedJobs(b, db, b.N*benchMaintenanceBatch, base)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			n, err := DeleteFinishedJobsWithOptions(ctx, execOf(db), base.Add(1000*time.Hour), RetentionOpts{MaxBatches: 1})
			if err != nil || n != benchMaintenanceBatch {
				b.Fatalf("deleted %d: %v", n, err)
			}
		}
		b.StopTimer()
		for _, table := range []string{"jobs", "job_runs", "job_run_finishes", "job_run_logs"} {
			var left int64
			if err := gormOf(db).Raw(`SELECT count(*) FROM ` + table).Scan(&left).Error; err != nil || left != 0 {
				b.Fatalf("%s holds %d rows after every batch: %v", table, left, err)
			}
		}
	})

	b.Run("auditBatch1000", func(b *testing.B) {
		db := open(b)
		seedBenchAuditEntries(b, db, b.N*benchMaintenanceBatch, base)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			n, err := DeleteAuditEntriesWithOptions(ctx, execOf(db), base.Add(24*time.Hour), RetentionOpts{MaxBatches: 1})
			if err != nil || n != benchMaintenanceBatch {
				b.Fatalf("deleted %d: %v", n, err)
			}
		}
	})

	b.Run("rollupHour1000", func(b *testing.B) {
		db := open(b)
		seedBenchHourlyRuns(b, db, b.N, base)
		rolledAt := base.Add(time.Duration(b.N+1) * time.Hour)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			n, err := rollupHour(ctx, execOf(db), base.Add(time.Duration(i)*time.Hour), rolledAt, false, coverageStep{})
			if err != nil || n != 1 {
				b.Fatalf("rolled %d groups: %v", n, err)
			}
		}
	})

	b.Run("rollupPassCaughtUp", func(b *testing.B) {
		db := open(b)
		seedBenchHourlyRuns(b, db, 3, base)
		now := base.Add(6 * time.Hour)
		cfg := rollupConfig{grace: defaultStatsRollupGrace, maxHours: 24, retention: defaultStatsRetention}
		if _, err := rollupPass(fixedClockCtx(now), execOf(db), now, cfg); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			res, err := rollupPass(ctx, execOf(db), now, cfg)
			if err != nil || res.Hours != 0 || !res.CaughtUp {
				b.Fatalf("rolled %d hours, caught up %v: %v", res.Hours, res.CaughtUp, err)
			}
		}
	})

	b.Run("retentionStatusTwoRules", func(b *testing.B) {
		db := open(b)
		seedBenchFinishedJobs(b, db, 5000, base)
		statusCtx := fixedClockCtx(base.Add(72 * time.Hour))
		rules := []RetentionRule{{Kind: "bench.mail", MaxAge: 24 * time.Hour}, {State: StateDiscarded, MaxAge: 72 * time.Hour}}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			rows, err := RetentionStatus(statusCtx, execOf(db), 30*24*time.Hour, rules)
			if err != nil || len(rows) != 3 {
				b.Fatalf("%d rows: %v", len(rows), err)
			}
		}
	})

	b.Run("sampleQueues20", func(b *testing.B) {
		db := open(b)
		for q := range 20 {
			if _, err := Enqueue(fixedClockCtx(base), NewClient(execOf(db)), "bench.kind", []byte(`{}`),
				InsertOpts{Queue: "bench-" + strconv.Itoa(q)}); err != nil {
				b.Fatal(err)
			}
		}
		s, err := NewSchedulerWithConfig(SchedulerConfig{
			DB: execOf(db), Client: NewClient(execOf(db)), Driver: noGraceSQLiteDriverOrPostgres(db), QueueSampleInterval: time.Minute,
		})
		if err != nil {
			b.Fatal(err)
		}
		// Each sample is a minute after the last, so every one writes its rows.
		ctxs := make([]context.Context, b.N)
		for i := range ctxs {
			ctxs[i] = clockCtx(ctx, clock.NewFixedClock(base.Add(time.Duration(i+1)*time.Minute)))
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			if err := s.sampleQueues(ctxs[i]); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// noGraceSQLiteDriverOrPostgres is a Driver for db on its own dialect.
func noGraceSQLiteDriverOrPostgres(db Executor) Driver {
	if gormOf(db).Name() == "postgres" {
		return NewPostgresDriver(execOf(db))
	}
	return noGraceSQLiteDriver(db)
}

// benchExec runs one fixture statement, failing the benchmark on an error.
func benchExec(b *testing.B, db Executor, sql string, args ...any) {
	b.Helper()
	if err := gormOf(db).Exec(sql, args...).Error; err != nil {
		b.Fatalf("seed: %v\n%s", err, sql)
	}
}

// benchSeries is a row source of n integers from 0, named seq(n), for an
// INSERT … SELECT: generate_series on PostgreSQL, a recursive CTE on SQLite.
func benchSeries(db Executor, n int) string {
	if gormOf(db).Name() == "postgres" {
		return `(SELECT g AS n FROM generate_series(0, ` + strconv.Itoa(n-1) + `) AS g) AS seq`
	}
	return `(WITH RECURSIVE s(n) AS (SELECT 0 UNION ALL SELECT n + 1 FROM s WHERE n + 1 < ` + strconv.Itoa(n) +
		`) SELECT n FROM s) AS seq`
}

// benchID is the SQL of a fixture id: prefix and the row number, zero-padded so
// the ids sort in row order.
func benchID(db Executor, prefix string) string {
	if gormOf(db).Name() == "postgres" {
		return `'` + prefix + `' || lpad(seq.n::text, 9, '0')`
	}
	return `printf('` + prefix + `%09d', seq.n)`
}

// benchTime is the SQL of a fixture time secs seconds after base, as each
// dialect stores a UTC time (on SQLite, the text the core binds), with the one
// value it binds.
func benchTime(db Executor, base time.Time, secs string) (string, any) {
	if gormOf(db).Name() == "postgres" {
		return `?::timestamptz + make_interval(secs => ` + secs + `)`, base
	}
	return `strftime('%Y-%m-%d %H:%M:%S', ?, '+' || (` + secs + `) || ' seconds') || '+00:00'`,
		base.UTC().Format("2006-01-02 15:04:05")
}

// seedBenchFinishedJobs writes n finished jobs, finalized a second apart from
// at, each with one finished run, its finish entry and one log line. One job in
// ten is discarded, and one in two is bench.mail, so retention rules have jobs
// of every shape to decide.
func seedBenchFinishedJobs(b *testing.B, db Executor, n int, at time.Time) {
	b.Helper()
	series, job, run := benchSeries(db, n), benchID(db, "bench-job-"), benchID(db, "bench-run-")
	finished, arg := benchTime(db, at, "seq.n")
	benchExec(b, db, `INSERT INTO jobs (id, created_at, updated_at, kind, queue, args, state, attempt, max_attempts, `+
		`scheduled_at, finalized_at) SELECT `+job+`, f, f, `+
		`CASE WHEN seq.n % 2 = 0 THEN 'bench.mail' ELSE 'bench.report' END, 'default', '{}', `+
		`CASE WHEN seq.n % 10 = 0 THEN 'discarded' ELSE 'succeeded' END, 1, 1, f, f `+
		`FROM (SELECT seq.n AS n, `+finished+` AS f FROM `+series+`) AS seq`, arg)
	benchExec(b, db, `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_id, started_at, finished_at, `+
		`outcome, created_at) SELECT `+run+`, `+job+`, 1, 'bench.mail', 'default', 'bench', f, f, 'success', f `+
		`FROM (SELECT seq.n AS n, `+finished+` AS f FROM `+series+`) AS seq`, arg)
	benchExec(b, db, `INSERT INTO job_run_finishes (finished_at, run_id) SELECT finished_at, id FROM job_runs`)
	benchExec(b, db, `INSERT INTO job_run_logs (run_id, seq, job_id, logged_at, level, message) `+
		`SELECT id, 1, job_id, finished_at, 0, 'done' FROM job_runs`)
	analyzeBench(b, db)
}

// seedBenchAuditEntries writes n control-history entries, all created at at.
func seedBenchAuditEntries(b *testing.B, db Executor, n int, at time.Time) {
	b.Helper()
	benchExec(b, db, `INSERT INTO job_audit (id, created_at, target_type, target_id, action, actor_type) `+
		`SELECT `+benchID(db, "bench-audit-")+`, ?, 'job', 'bench', 'retried', 'system' FROM `+benchSeries(db, n), at)
	analyzeBench(b, db)
}

// seedBenchHourlyRuns writes benchMaintenanceBatch successful runs of one kind
// in each of the hours hours from base, three seconds apart, with their jobs
// and finish entries: what one rolled hour reads.
func seedBenchHourlyRuns(b *testing.B, db Executor, hours int, base time.Time) {
	b.Helper()
	n := hours * benchMaintenanceBatch
	series, job, run := benchSeries(db, n), benchID(db, "bench-job-"), benchID(db, "bench-run-")
	finished, arg := benchTime(db, base, "(seq.n / 1000) * 3600 + (seq.n % 1000) * 3")
	benchExec(b, db, `INSERT INTO jobs (id, created_at, updated_at, kind, queue, args, state, attempt, max_attempts, `+
		`scheduled_at, finalized_at) SELECT `+job+`, f, f, 'bench.mail', 'default', '{}', 'succeeded', 1, 1, f, f `+
		`FROM (SELECT seq.n AS n, `+finished+` AS f FROM `+series+`) AS seq`, arg)
	benchExec(b, db, `INSERT INTO job_runs (id, job_id, attempt, kind, queue, executor_id, started_at, finished_at, `+
		`outcome, duration_ms, queue_wait_ms, cost_micros, job_state, created_at) SELECT `+run+`, `+job+`, 1, `+
		`'bench.mail', 'default', 'bench', f, f, 'success', 20 + seq.n % 500, seq.n % 50, 10, 'succeeded', f `+
		`FROM (SELECT seq.n AS n, `+finished+` AS f FROM `+series+`) AS seq`, arg)
	benchExec(b, db, `INSERT INTO job_run_finishes (finished_at, run_id) SELECT finished_at, id FROM job_runs`)
	analyzeBench(b, db)
}

// analyzeBench gathers PostgreSQL's statistics for a freshly seeded schema, as
// a database that has been running carries them: autovacuum has not reached a
// table written a moment ago, and a plan made without statistics measures that
// rather than the statement.
func analyzeBench(b *testing.B, db Executor) {
	b.Helper()
	if gormOf(db).Name() == "postgres" {
		benchExec(b, db, `ANALYZE`)
	}
}
