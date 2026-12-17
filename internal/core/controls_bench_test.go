package core

import (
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
	if err := gormOf(db).CreateInBatches(&rows, 200).Error; err != nil {
		b.Fatal(err)
	}
	for i := range benchControlQueues {
		row := jobQueueRow{Queue: fmt.Sprintf("bench-q-%d", i), UpdatedAt: ctlNow}
		if err := gormOf(db).Create(&row).Error; err != nil {
			b.Fatal(err)
		}
	}
	if gormOf(db).Name() == "postgres" {
		if err := gormOf(db).Exec(`ANALYZE`).Error; err != nil {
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
	if err := gormOf(db).CreateInBatches(&rows, 200).Error; err != nil {
		b.Fatal(err)
	}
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
				check(b, PauseJob(ctx, execOf(db), toPause))
			} else {
				check(b, ResumeJob(ctx, execOf(db), toPause))
			}
		}
	})
	b.Run("RescheduleJob", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			check(b, RescheduleJob(ctx, execOf(db), toReschedule, ctlNow.Add(time.Duration(i%2+1)*time.Hour)))
		}
	})
	b.Run("SetJobPriority", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			check(b, SetJobPriority(ctx, execOf(db), toPrioritize, 5+i%2))
		}
	})
	b.Run("RetryJob", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			check(b, RetryJob(ctx, execOf(db), toRetry))
		}
	})
	b.Run("RetryJobWithOptions/Force", func(b *testing.B) {
		opts := RetryOpts{Force: true, ResetAttempts: true, Budget: 2}
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = ?, finalized_at = ? WHERE id = ?`,
				string(StateDiscarded), ctlNow.Add(-time.Minute), toForce)
			b.StartTimer()
			check(b, RetryJobWithOptions(ctx, execOf(db), toForce, opts))
		}
	})
	b.Run("CancelJob", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = ?, finalized_at = NULL WHERE id = ?`,
				string(StateAvailable), toCancel)
			b.StartTimer()
			check(b, CancelJob(ctx, execOf(db), toCancel))
		}
	})
	b.Run("DeleteJob", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			id := one("bench.delete", StateSucceeded)
			b.StartTimer()
			check(b, DeleteJob(ctx, execOf(db), id))
		}
	})
	b.Run("CancelByParent/20", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = ?, finalized_at = NULL WHERE parent_job_id = ?`,
				string(StateAvailable), cancelParent)
			b.StartTimer()
			res, err := CancelByParent(ctx, execOf(db), cancelParent, ScopeOpts{})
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
				_, err = PauseByParent(ctx, execOf(db), holdParent, ScopeOpts{})
			} else {
				_, err = ResumeByParent(ctx, execOf(db), holdParent, ScopeOpts{})
			}
			check(b, err)
		}
	})
	b.Run("ReplayByParent/20", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE jobs SET state = ?, finalized_at = ? WHERE parent_job_id = ?`,
				string(StateDiscarded), ctlNow.Add(-time.Minute), replayParent)
			b.StartTimer()
			res, err := ReplayByParent(ctx, execOf(db), replayParent, ReplayOpts{RetryOpts: RetryOpts{ResetAttempts: true}})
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
			res, err := BulkJobs(ctx, execOf(db), spec)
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
			benchExec(b, db, `UPDATE jobs SET state = ?, finalized_at = NULL WHERE id IN ?`,
				string(StateAvailable), bulkIDs)
			b.StartTimer()
			res, err := BulkJobs(ctx, execOf(db), spec)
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
				check(b, PauseQueue(ctx, execOf(db), "bench-paused"))
			} else {
				check(b, ResumeQueue(ctx, execOf(db), "bench-paused"))
			}
		}
	})
	b.Run("SetQueueConcurrency", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			n := 2 + i%2
			check(b, SetQueueConcurrency(ctx, execOf(db), "bench-capped", &n))
		}
	})
	b.Run("ListQueues", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := ListQueues(ctx, execOf(db)); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("SetLimiterBudget", func(b *testing.B) {
		b.ReportAllocs()
		for i := range b.N {
			n := 2 + i%2
			check(b, SetLimiterBudget(ctx, execOf(db), "bench-api", LimiterBudget{MaxConcurrent: &n}))
		}
	})
	b.Run("RequestDrain", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			benchExec(b, db, `UPDATE job_nodes SET drain_requested_at = NULL WHERE id = ?`, node)
			b.StartTimer()
			check(b, RequestDrain(ctx, execOf(db), node))
		}
	})
}
