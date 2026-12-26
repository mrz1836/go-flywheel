package core

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// BenchmarkFinalizeByGroupWidth measures what a child's finalize costs as its
// parent's group grows, when the parent waits on the group with a barrier: groups
// of 10, 10,000 and 100,000 children. Beside each child it finalizes a job without
// a parent, in turn on the same database, so the two meet the same tables, caches
// and disk. It reports the median and the 99th percentile of each, in
// microseconds; ns/op covers the pair.
//
// Each group is near its end, where a finalize has the most to look past. All its
// children have been claimed, one claimed among the first still runs, the measured
// ones finish one by one, and the rest ended just before. On PostgreSQL nothing
// has been vacuumed since, so jobs_parent_state still holds an entry for every
// state an ended child was in, and the planner's statistics date from when every
// child was still available.
//
// On SQLite the log is checkpointed between the measured finalizes, not by them. An
// automatic checkpoint falls on whichever finalize fills the log, about one in a
// hundred, so chance would decide whether it is in the 99th percentile, whatever the
// width.
//
// It runs on a SQLite file in WAL mode with _txlock=immediate, the configuration
// the runbook asks a host for; its PostgreSQL mirror is
// BenchmarkFinalizeByGroupWidthPostgres. Run it at a fixed count, with nothing
// else running:
//
//	go test -run '^$' -bench BenchmarkFinalizeByGroupWidth -benchtime 2000x ./internal/core/
func BenchmarkFinalizeByGroupWidth(b *testing.B) {
	benchFinalizeByGroupWidth(b, openBenchSQLite)
}

// benchFinalizeByGroupWidth runs one sub-benchmark for each width, on a fresh
// database from open.
func benchFinalizeByGroupWidth(b *testing.B, open func(*testing.B) *testDB) {
	b.Helper()
	ctx := context.Background()
	for _, width := range []int{10, 10_000, 100_000} {
		b.Run(fmt.Sprintf("children=%d", width), func(b *testing.B) {
			db := open(b)
			d := benchDriver(b, db)
			children, childless := seedBenchGroups(ctx, b, db, width, b.N)
			finalize := func(job benchClaim) time.Duration {
				start := time.Now()
				out, err := d.Finalize(ctx, job.raw, job.runID, Result{}, nil, start)
				took := time.Since(start)
				if err != nil || out.Superseded {
					b.Fatalf("finalize superseded=%v: %v", out.Superseded, err)
				}
				return took
			}
			checkpoint := func(int) {}
			if dialectOf(db) == DialectSQLite {
				checkpoint = benchManualCheckpoints(ctx, b, db)
			}
			ofChild, ofChildless := make([]time.Duration, b.N), make([]time.Duration, b.N)
			b.ResetTimer()
			for i := range b.N {
				checkpoint(i)
				// They take turns at going first, so neither always follows the other.
				if i%2 == 0 {
					ofChild[i], ofChildless[i] = finalize(children[i]), finalize(childless[i])
				} else {
					ofChildless[i], ofChild[i] = finalize(childless[i]), finalize(children[i])
				}
			}
			b.StopTimer()
			reportBenchPercentiles(b, "child", ofChild)
			reportBenchPercentiles(b, "childless", ofChildless)
		})
	}
}

// benchManualCheckpoints turns off db's automatic checkpoints, on the one connection
// it leaves it, and returns a function that checkpoints the log on every 50th call,
// with the timer stopped.
func benchManualCheckpoints(ctx context.Context, b *testing.B, db *testDB) func(i int) {
	b.Helper()
	db.sql.SetMaxOpenConns(1)
	run := func(pragma string) {
		if _, err := db.Exec(ctx, pragma); err != nil {
			b.Fatal(err)
		}
	}
	run(`PRAGMA wal_autocheckpoint = 0`)
	return func(i int) {
		if i%50 == 0 {
			b.StopTimer()
			run(`PRAGMA wal_checkpoint(TRUNCATE)`)
			b.StartTimer()
		}
	}
}

// benchClaim is a claimed job and its run stub, ready to finalize.
type benchClaim struct {
	raw   RawJob
	runID string
}

// reportBenchPercentiles reports the median and the 99th percentile of took, in
// microseconds, under name.
func reportBenchPercentiles(b *testing.B, name string, took []time.Duration) {
	b.Helper()
	slices.Sort(took)
	at := func(percent int) float64 {
		return float64(took[min(len(took)*percent/100, len(took)-1)]) / float64(time.Microsecond)
	}
	b.ReportMetric(at(50), name+"-p50-µs")
	b.ReportMetric(at(99), name+"-p99-µs")
}

// seedBenchGroups seeds enough groups of width children to finalize n of them
// while each group stays open, and n jobs without a parent, and returns the n
// claims of each.
//
// A group's children are enqueued available, as a finalize enqueues them. Then
// they are claimed and ended in id order, in batches of a transaction each, as
// runners drain them: the first stays running, and the last ones, up to n, are the
// claims returned.
func seedBenchGroups(ctx context.Context, b *testing.B, db *testDB, width, n int) (children, childless []benchClaim) {
	b.Helper()
	exec := func(query string, args ...any) {
		b.Helper()
		if _, err := db.Exec(ctx, query, args...); err != nil {
			b.Fatal(err)
		}
	}
	perGroup := min(n, width-2)
	kind, spec := "bench.continuation", jsonText(`{"args":{},"queue":"default","executor_class":"","priority":100}`)
	parents := make([]jobRow, (n+perGroup-1)/perGroup)
	for i := range parents {
		parents[i] = jobRow{Kind: "bench.parent", State: string(StateSucceeded), BarrierKind: &kind, BarrierSpec: spec}
	}
	if err := insertBenchJobRows(ctx, db, parents); err != nil {
		b.Fatal(err)
	}
	items := make([]BatchItem, 0, len(parents)*width+n)
	for i := range parents {
		for range width {
			items = append(items, BatchItem{Kind: "bench.child", Args: []byte(`{"n":1}`), Opts: InsertOpts{Parent: &parents[i].ID}})
		}
	}
	for range n {
		items = append(items, BatchItem{Kind: "bench.childless", Args: []byte(`{"n":1}`)})
	}
	if dialectOf(db) == DialectPostgres {
		exec(`ALTER TABLE jobs SET (autovacuum_enabled = false)`)
		exec(`ALTER TABLE job_runs SET (autovacuum_enabled = false)`)
	}
	if _, err := InsertMany(ctx, NewClient(db), items, BatchOpts{}); err != nil {
		b.Fatal(err)
	}
	if dialectOf(db) == DialectPostgres {
		exec(`ANALYZE jobs`)
	}

	const batch = 1000
	token, until := ids.NewID(), time.Now().Add(time.Hour)
	claim := func(jobIDs []string) {
		for part := range slices.Chunk(jobIDs, batch) {
			var a sqlArgs
			query := `UPDATE jobs SET state = 'running', attempt = 1, lease_token = ` + a.bind(token) + `, leased_until = ` +
				a.bind(until) + `, updated_at = ` + a.bind(time.Now()) + ` WHERE id IN ` + a.bindList(part) +
				` AND deleted_at IS NULL`
			exec(query, a.vals...)
		}
	}
	end := func(jobIDs []string) {
		for part := range slices.Chunk(jobIDs, batch) {
			var a sqlArgs
			now := time.Now()
			query := `UPDATE jobs SET state = 'succeeded', lease_token = NULL, leased_until = NULL, finalized_at = ` +
				a.bind(now) + `, updated_at = ` + a.bind(now) + ` WHERE id IN ` + a.bindList(part) + ` AND deleted_at IS NULL`
			exec(query, a.vals...)
		}
	}
	claims := func(kind string, jobIDs []string, parentID *string) []benchClaim {
		out := make([]benchClaim, len(jobIDs))
		stubs := make([]jobRunRow, len(jobIDs))
		for i, id := range jobIDs {
			out[i] = benchClaim{runID: ids.NewID(), raw: RawJob{
				ID: id, Kind: kind, Queue: defaultQueue, Args: []byte(`{}`), Attempt: 1, MaxAttempts: defaultMaxAttempts,
				LeaseToken: token, ParentJobID: parentID, CreatedAt: until, ScheduledAt: until, Metadata: []byte(`{}`),
			}}
			stubs[i] = jobRunRow{
				ID: out[i].runID, JobID: id, Attempt: 1, Kind: kind, Queue: defaultQueue, ExecutorID: "bench",
				StartedAt: time.Now(), Outcome: string(OutcomeStarted),
			}
		}
		if err := insertBenchRunRows(ctx, db, stubs); err != nil {
			b.Fatal(err)
		}
		return out
	}
	idsOf := func(where string, args ...any) []string {
		found, err := queryStrings(ctx, db, `SELECT id FROM jobs WHERE `+where+` AND deleted_at IS NULL ORDER BY id`, args...)
		if err != nil {
			b.Fatal(err)
		}
		return found
	}
	for i := range parents {
		all := idsOf(`parent_job_id = $1`, parents[i].ID)
		measured := all[width-min(perGroup, n-len(children)):]
		claim(all[:1])
		for part := range slices.Chunk(all[1:width-len(measured)], batch) {
			claim(part)
			end(part)
		}
		claim(measured)
		children = append(children, claims("bench.child", measured, &parents[i].ID)...)
	}
	loose := idsOf(`kind = $1`, "bench.childless")
	claim(loose)
	childless = claims("bench.childless", loose, nil)

	// What the seeding wrote is flushed here rather than during the measurement.
	if dialectOf(db) == DialectPostgres {
		exec(`CHECKPOINT`)
	} else {
		exec(`PRAGMA wal_checkpoint(TRUNCATE)`)
	}
	return children, childless
}
