package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// BenchmarkControlCalls measures, one call at a time, the operator controls:
// the single-job controls, retry and cancel, the parent-scoped controls over
// twenty children, replay, a bulk dry run and apply, the queue controls and
// the queue listing, a limiter budget and a drain request. It runs on a SQLite
// file in WAL mode; its PostgreSQL mirror is BenchmarkControlCallsPostgres.
//
// Each call changes rows and writes its audit entries. A call that can't run
// twice on the same rows (a cancel, a retry under Force, a replay, a drain) has
// them put back by primary key outside the timer, and a delete gets a fresh job
// there in place of the one it deleted, so jobs keeps its size whatever b.N each
// sub-benchmark reaches, and the time reported is the control's own:
//
//	go test -run '^$' -bench BenchmarkControlCalls -benchmem ./internal/core/
func BenchmarkControlCalls(b *testing.B) {
	benchControlCalls(b, openBenchSQLite(b))
}

// The benchmark's fixture: a backdrop of jobs a busy deployment holds, and
// beside them the rows each control acts on.
const (
	benchControlBackdrop = 2000
	benchControlChildren = 20
	benchControlBulk     = 200
	benchControlQueues   = 20
)

// seedControlBackdrop writes benchControlBackdrop jobs across states, kinds,
// queues and parents, and a job_queues row for each of benchControlQueues
// queues.
func seedControlBackdrop(b *testing.B, db Executor) {
	b.Helper()
	states := []JobState{StateAvailable, StateScheduled, StateRunning, StateSucceeded, StateDiscarded, StateCancelled}
	parents := make([]string, 50)
	for i := range parents {
		parents[i] = ids.NewID()
	}
	rows := make([]jobRow, benchControlBackdrop)
	for i := range rows {
		state := states[i%len(states)]
		parent := parents[i%len(parents)]
		rows[i] = jobRow{
			ID: ids.NewID(), Kind: fmt.Sprintf("bench.kind.%d", i%10), Queue: fmt.Sprintf("bench-q-%d", i%benchControlQueues),
			State: string(state), Priority: 100, MaxAttempts: 3, CreatedAt: ctlNow.Add(-2 * time.Hour),
			UpdatedAt: ctlNow.Add(-2 * time.Hour), ScheduledAt: ctlNow.Add(-time.Minute), Args: jsonText(`{}`),
			ParentJobID: &parent,
		}
		if isTerminalStateString(string(state)) {
			fin := ctlNow.Add(-time.Hour)
			rows[i].FinalizedAt = &fin
		}
	}
	insertJobsInOneTx(b, db, rows)
	ctx := context.Background()
	for i := range benchControlQueues {
		row := jobQueueRow{Queue: fmt.Sprintf("bench-q-%d", i), UpdatedAt: ctlNow}
		if _, err := db.Exec(ctx, `INSERT INTO job_queues
			(queue, paused_at, paused_by_type, paused_by_id, paused_reason, updated_at, max_concurrency)
			VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			row.Queue, row.PausedAt, row.PausedByType, row.PausedByID, row.PausedReason, row.UpdatedAt,
			row.MaxConcurrency); err != nil {
			b.Fatal(err)
		}
	}
	if dialectOf(db) == DialectPostgres {
		if _, err := db.Exec(ctx, `ANALYZE`); err != nil {
			b.Fatal(err)
		}
	}
}

// seedControlJobs writes n jobs of kind in state, under parent when it is set,
// and returns their ids.
func seedControlJobs(b *testing.B, db Executor, n int, kind, parent string, state JobState) []string {
	b.Helper()
	jobIDs := make([]string, n)
	rows := make([]jobRow, n)
	for i := range rows {
		jobIDs[i] = ids.NewID()
		rows[i] = jobRow{
			ID: jobIDs[i], Kind: kind, Queue: "bench-ctl", State: string(state), Priority: 100, MaxAttempts: 3,
			CreatedAt: ctlNow.Add(-time.Hour), UpdatedAt: ctlNow.Add(-time.Hour), ScheduledAt: ctlNow.Add(-time.Minute),
			Args: jsonText(`{}`),
		}
		if parent != "" {
			rows[i].ParentJobID = &parent
		}
		if isTerminalStateString(string(state)) {
			fin := ctlNow.Add(-30 * time.Minute)
			rows[i].FinalizedAt = &fin
		}
	}
	insertJobsInOneTx(b, db, rows)
	return jobIDs
}

// benchControlCalls runs every control's sub-benchmark on db.
func benchControlCalls(b *testing.B, db Executor) {
	b.Helper()
	seedControlBackdrop(b, db)
	ctx := ctlCtx()
	check := func(b *testing.B, err error) {
		b.Helper()
		if err != nil {
			b.Fatal(err)
		}
	}
	one := func(kind string, state JobState) string { return seedControlJobs(b, db, 1, kind, "", state)[0] }
	// The rows a repeatable call acts on are seeded once, here: Go runs a
	// sub-benchmark's function more than once, to size b.N.
	toPause, toReschedule, toPrioritize := one("bench.pause", StateAvailable), one("bench.reschedule", StateScheduled),
		one("bench.priority", StateAvailable)
	toRetry, toForce := one("bench.retry", StateRetryable), one("bench.force", StateDiscarded)
	toCancel := one("bench.cancel", StateAvailable)
	cancelParent, holdParent, replayParent := ids.NewID(), ids.NewID(), ids.NewID()
	seedControlJobs(b, db, benchControlChildren, "bench.child", cancelParent, StateAvailable)
	seedControlJobs(b, db, benchControlChildren, "bench.hold", holdParent, StateAvailable)
	seedControlJobs(b, db, benchControlChildren, "bench.replay", replayParent, StateDiscarded)
	seedControlJobs(b, db, benchControlBulk, "bench.bulk.dry", "", StateAvailable)
	bulkIDs := seedControlJobs(b, db, benchControlChildren, "bench.bulk", "", StateAvailable)
	seedCtlBucket(b, db, "bench-api")
	node := seedCtlNode(b, db, false)

	b.Run("PauseJob+ResumeJob", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			if i%2 == 0 {
				check(b, PauseJob(ctx, db, toPause))
			} else {
				check(b, ResumeJob(ctx, db, toPause))
			}
		}
	})
	b.Run("RescheduleJob", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			check(b, RescheduleJob(ctx, db, toReschedule, ctlNow.Add(time.Duration(i%2+1)*time.Hour)))
		}
	})
	b.Run("SetJobPriority", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			check(b, SetJobPriority(ctx, db, toPrioritize, 5+i%2))
		}
	})
	b.Run("RetryJob", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			check(b, RetryJob(ctx, db, toRetry))
		}
	})
	b.Run("RetryJobWithOptions/Force", func(b *testing.B) {
		opts := RetryOpts{Force: true, ResetAttempts: true, Budget: 2}
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = $1, finalized_at = $2 WHERE id = $3`,
				string(StateDiscarded), ctlNow.Add(-time.Minute), toForce)
			b.StartTimer()
			check(b, RetryJobWithOptions(ctx, db, toForce, opts))
		}
	})
	b.Run("CancelJob", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = $1, finalized_at = NULL WHERE id = $2`,
				string(StateAvailable), toCancel)
			b.StartTimer()
			check(b, CancelJob(ctx, db, toCancel))
		}
	})
	b.Run("DeleteJob", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			id := one("bench.delete", StateSucceeded)
			b.StartTimer()
			check(b, DeleteJob(ctx, db, id))
		}
	})
	b.Run("CancelByParent/20", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = $1, finalized_at = NULL WHERE parent_job_id = $2`,
				string(StateAvailable), cancelParent)
			b.StartTimer()
			res, err := CancelByParent(ctx, db, cancelParent, ScopeOpts{})
			check(b, err)
			if res.Changed != benchControlChildren {
				b.Fatalf("cancelled %d", res.Changed)
			}
		}
	})
	b.Run("PauseByParent+ResumeByParent/20", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			var err error
			if i%2 == 0 {
				_, err = PauseByParent(ctx, db, holdParent, ScopeOpts{})
			} else {
				_, err = ResumeByParent(ctx, db, holdParent, ScopeOpts{})
			}
			check(b, err)
		}
	})
	b.Run("ReplayByParent/20", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = $1, finalized_at = $2 WHERE parent_job_id = $3`,
				string(StateDiscarded), ctlNow.Add(-time.Minute), replayParent)
			b.StartTimer()
			res, err := ReplayByParent(ctx, db, replayParent, ReplayOpts{RetryOpts: RetryOpts{ResetAttempts: true}})
			check(b, err)
			if res.Changed != benchControlChildren {
				b.Fatalf("replayed %d", res.Changed)
			}
		}
	})
	b.Run("BulkJobs/DryRun/200", func(b *testing.B) {
		spec := BulkSpec{Query: JobQuery{Kinds: []string{"bench.bulk.dry"}}, Action: BulkCancel, DryRun: true}
		b.ReportAllocs()
		for range b.N {
			res, err := BulkJobs(ctx, db, spec)
			check(b, err)
			if res.Changed != benchControlBulk {
				b.Fatalf("would cancel %d", res.Changed)
			}
		}
	})
	b.Run("BulkJobs/Cancel/20", func(b *testing.B) {
		spec := BulkSpec{IDs: bulkIDs, Action: BulkCancel}
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			var reset sqlArgs
			state := reset.bind(string(StateAvailable))
			benchExec(b, db, `UPDATE jobs SET state = `+state+`, finalized_at = NULL WHERE id IN `+reset.bindList(bulkIDs),
				reset.vals...)
			b.StartTimer()
			res, err := BulkJobs(ctx, db, spec)
			check(b, err)
			if res.Changed != benchControlChildren {
				b.Fatalf("cancelled %d", res.Changed)
			}
		}
	})
	b.Run("PauseQueue+ResumeQueue", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			if i%2 == 0 {
				check(b, PauseQueue(ctx, db, "bench-paused"))
			} else {
				check(b, ResumeQueue(ctx, db, "bench-paused"))
			}
		}
	})
	b.Run("SetQueueConcurrency", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			n := 2 + i%2
			check(b, SetQueueConcurrency(ctx, db, "bench-capped", &n))
		}
	})
	b.Run("ListQueues", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := ListQueues(ctx, db); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SetLimiterBudget", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			n := 2 + i%2
			check(b, SetLimiterBudget(ctx, db, "bench-api", LimiterBudget{MaxConcurrent: &n}))
		}
	})
	b.Run("RequestDrain", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE job_nodes SET drain_requested_at = NULL WHERE id = $1`, node)
			b.StartTimer()
			check(b, RequestDrain(ctx, db, node))
		}
	})
}
