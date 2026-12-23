package core

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// BenchmarkSweepAndChildrenCalls measures, one call at a time, the statements
// around a job's own claim and finalize: a sweep that reclaims 100 expired
// leases and crashes their stubs, a finalize that inserts 10 follow-ups, a
// child's finalize that fires its parent's barrier, a flush of 100 captured log
// lines, and a DBLimiter acquire with its release. It runs on a SQLite file in
// WAL mode with _txlock=immediate, the configuration the runbook asks a host
// for; its PostgreSQL mirror is BenchmarkSweepAndChildrenCallsPostgres, which
// leaves the limiter to BenchmarkDBLimiterAcquirePostgres.
//
// Each call works on rows seeded before the timer starts, so the time and the
// allocations reported are the call's own. Run it at a fixed count, so every
// round works on the same number of rows:
//
//	go test -run '^$' -bench BenchmarkSweepAndChildrenCalls -benchtime 200x -benchmem ./internal/core/
func BenchmarkSweepAndChildrenCalls(b *testing.B) {
	benchSweepAndChildrenCalls(b, openBenchSQLite, true)
}

// benchSweepBatch is how many expired leases one measured sweep reclaims.
const benchSweepBatch = 100

// benchSweepAndChildrenCalls runs the sub-benchmarks on databases open returns,
// a fresh one for each; withLimiter adds the limiter's.
func benchSweepAndChildrenCalls(b *testing.B, open func(*testing.B) *testDB, withLimiter bool) {
	b.Helper()
	ctx := context.Background()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	b.Run("sweep100", func(b *testing.B) {
		db := open(b)
		d := benchSweepDriver(b, db)
		base := seedBenchExpiredLeases(ctx, b, db, b.N)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			// Batch i's leases expired at base + i seconds; this sweep's cutoff is
			// just past them, and every earlier batch is already reclaimed.
			n, err := d.Sweep(ctx, base.Add(time.Duration(i)*time.Second+time.Millisecond))
			if err != nil || n != benchSweepBatch {
				b.Fatalf("reclaimed %d: %v", n, err)
			}
		}
	})

	b.Run("finalize10followups", func(b *testing.B) {
		db := open(b)
		d := benchDriver(b, db)
		raws, runIDs := claimBenchJobs(ctx, b, db, d, b.N)
		followUps := make([]FollowUp, 10)
		for i := range followUps {
			followUps[i] = FollowUp{Kind: "bench.child", Args: map[string]int{"i": i}}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			out, err := d.Finalize(ctx, raws[i], runIDs[i], Result{FollowUps: followUps}, nil, time.Now())
			if err != nil || out.EnqueuedChildren != len(followUps) {
				b.Fatalf("enqueued %d: %v", out.EnqueuedChildren, err)
			}
		}
	})

	b.Run("barrierFire", func(b *testing.B) {
		db := open(b)
		d := benchDriver(b, db)
		children, runIDs := seedBenchBarrierChildren(ctx, b, db, b.N)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			out, err := d.Finalize(ctx, children[i], runIDs[i], Result{}, nil, time.Now())
			if err != nil || out.Superseded {
				b.Fatalf("finalize superseded=%v: %v", out.Superseded, err)
			}
		}
	})

	b.Run("runLogFlush100", func(b *testing.B) {
		db := open(b)
		raws, runIDs := claimBenchJobs(ctx, b, db, benchDriver(b, db), b.N)
		buffers := make([]*runLogBuffer, b.N)
		at := time.Now().UTC()
		for i := range buffers {
			buffers[i] = fillRunLog(100, at)
			buffers[i].jobID, buffers[i].runID = raws[i].ID, runIDs[i]
			for j := range buffers[i].pending {
				buffers[i].pending[j].JobID, buffers[i].pending[j].RunID = raws[i].ID, runIDs[i]
			}
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			buffers[i].flush(ctx, db, logger, false)
		}
	})

	if !withLimiter {
		return
	}
	b.Run("limiterAcquireRelease", func(b *testing.B) {
		db := open(b)
		lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 16, HoldTTL: time.Minute})
		if err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			g, err := lim.Acquire(ctx, "bench", 1)
			if err != nil || g.N != 1 {
				b.Fatalf("granted %d: %v", g.N, err)
			}
			lim.Release(ctx, g)
		}
	})
}

// benchSweepDriver is the dialect's Driver for db with no reclaim grace, so a
// sweep reclaims every lease that expired before its now.
func benchSweepDriver(b *testing.B, db Executor) Driver {
	b.Helper()
	opts := DriverOpts{ReclaimGrace: -1}
	if dialectOf(db) == DialectPostgres {
		return NewPostgresDriverWithOptions(db, opts)
	}
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
	if err != nil {
		b.Fatal(err)
	}
	return d
}

// seedBenchExpiredLeases seeds batches of benchSweepBatch running jobs, each
// with its started stub, batch i's leases expiring at the returned base plus i
// seconds.
func seedBenchExpiredLeases(ctx context.Context, b *testing.B, db Executor, batches int) time.Time {
	b.Helper()
	seedBenchJobs(ctx, b, db, batches*benchSweepBatch)
	jobIDs, err := queryStrings(ctx, db, `SELECT id FROM jobs WHERE deleted_at IS NULL ORDER BY id`)
	if err != nil {
		b.Fatal(err)
	}
	base := time.Now().Add(-24 * time.Hour)
	stubs := make([]jobRunRow, 0, len(jobIDs))
	for i := range batches {
		batch := jobIDs[i*benchSweepBatch : (i+1)*benchSweepBatch]
		until := base.Add(time.Duration(i) * time.Second)
		var a sqlArgs
		update := `UPDATE jobs SET state = ` + a.bind(string(StateRunning)) + `, attempt = ` + a.bind(1) +
			`, lease_token = ` + a.bind(ids.NewID()) + `, leased_until = ` + a.bind(until) +
			`, updated_at = ` + a.bind(time.Now()) + ` WHERE id IN ` + a.bindList(batch) + ` AND deleted_at IS NULL`
		if _, err := db.Exec(ctx, update, a.vals...); err != nil {
			b.Fatal(err)
		}
		for _, id := range batch {
			stubs = append(stubs, jobRunRow{
				JobID: id, Attempt: 1, Kind: "bench.hot", Queue: defaultQueue, ExecutorID: "bench",
				StartedAt: base, Outcome: string(OutcomeStarted),
			})
		}
	}
	if err := insertBenchRunRows(ctx, db, stubs); err != nil {
		b.Fatal(err)
	}
	if dialectOf(db) == DialectPostgres {
		// Freshly written tables have no statistics until autovacuum reaches
		// them, and a plan made without any is not the one a host's sweep runs.
		if _, err := db.Exec(ctx, "ANALYZE jobs, job_runs"); err != nil {
			b.Fatal(err)
		}
	}
	return base
}

// claimBenchJobs seeds n jobs, claims them all, and writes each one's run stub.
func claimBenchJobs(ctx context.Context, b *testing.B, db Executor, d Driver, n int) ([]RawJob, []string) {
	b.Helper()
	seedBenchJobs(ctx, b, db, n)
	raws := claimSeededBenchJobs(ctx, b, d, n)
	runIDs := benchIDs(n)
	for i, raw := range raws {
		if err := d.InsertRunStub(ctx, runIDs[i], raw, time.Now(), "", "bench"); err != nil {
			b.Fatal(err)
		}
	}
	return raws, runIDs
}

// seedBenchBarrierChildren seeds n finished parents, each with a declared
// barrier and one running child, the generation's last, and the child's run
// stub; it returns the children as a claim handed them out, and their stubs.
func seedBenchBarrierChildren(ctx context.Context, b *testing.B, db Executor, n int) ([]RawJob, []string) {
	b.Helper()
	now := time.Now()
	kind := "bench.continuation"
	spec := jsonText(`{"args":{},"queue":"default","executor_class":"","priority":100}`)
	parents := make([]jobRow, n)
	for i := range parents {
		parents[i] = jobRow{
			Kind: "bench.parent", State: string(StateSucceeded), ScheduledAt: now, BarrierKind: &kind, BarrierSpec: spec,
		}
	}
	if err := insertBenchJobRows(ctx, db, parents); err != nil {
		b.Fatal(err)
	}
	until := now.Add(time.Hour)
	children := make([]jobRow, n)
	raws := make([]RawJob, n)
	for i := range children {
		token := ids.NewID()
		parentID := parents[i].ID
		children[i] = jobRow{
			Kind: "bench.child", State: string(StateRunning), Attempt: 1, ScheduledAt: now,
			ParentJobID: &parentID, LeaseToken: &token, LeasedUntil: &until,
		}
	}
	if err := insertBenchJobRows(ctx, db, children); err != nil {
		b.Fatal(err)
	}
	runIDs := benchIDs(n)
	stubs := make([]jobRunRow, n)
	for i, c := range children {
		raws[i] = RawJob{
			ID: c.ID, Kind: c.Kind, Queue: c.Queue, Args: []byte(`{}`), Attempt: 1, MaxAttempts: c.MaxAttempts,
			LeaseToken: *c.LeaseToken, ParentJobID: c.ParentJobID, CreatedAt: c.CreatedAt, ScheduledAt: now,
			Metadata: []byte(`{}`),
		}
		stubs[i] = jobRunRow{
			ID: runIDs[i], JobID: c.ID, Attempt: 1, Kind: c.Kind, Queue: c.Queue, ExecutorID: "bench",
			StartedAt: now, Outcome: string(OutcomeStarted),
		}
	}
	if err := insertBenchRunRows(ctx, db, stubs); err != nil {
		b.Fatal(err)
	}
	return raws, runIDs
}

// insertBenchJobRows inserts rows into jobs in one transaction, each as
// createJob writes it, with the defaults it applies on ctx's clock, and fills
// rows in place.
func insertBenchJobRows(ctx context.Context, db Executor, rows []jobRow) error {
	return inTx(ctx, db, func(tx Executor) error {
		for i := range rows {
			if err := createJob(ctx, tx, &rows[i]); err != nil {
				return err
			}
		}
		return nil
	})
}

// insertBenchRunRows inserts rows into job_runs in one transaction, in
// multi-row statements of up to 500 rows, every column written, after the
// defaults the runtime's own insert applies on ctx's clock (newRunRow). It
// fills rows in place.
func insertBenchRunRows(ctx context.Context, db Executor, rows []jobRunRow) error {
	for i := range rows {
		r, err := newRunRow(ctx, rows[i])
		if err != nil {
			return err
		}
		rows[i] = r
	}
	cols := len(jobRunArgs(&jobRunRow{}))
	return inTx(ctx, db, func(tx Executor) error {
		for start := 0; start < len(rows); start += 500 {
			batch := rows[start:min(start+500, len(rows))]
			var b strings.Builder
			b.WriteString(`INSERT INTO job_runs (` + jobRunColumns + `) VALUES `)
			writeValueRows(&b, len(batch), cols)
			args := make([]any, 0, len(batch)*cols)
			for i := range batch {
				args = append(args, jobRunArgs(&batch[i])...)
			}
			if _, err := withSQLiteTimes(tx).Exec(ctx, b.String(), args...); err != nil {
				return err
			}
		}
		return nil
	})
}
