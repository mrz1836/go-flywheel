package core

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
)

// BenchmarkJobReadCalls measures, one call at a time, the reads a dashboard,
// the CLI or an operator calls: a page of the job query and its count, one
// job's detail, a parent's children, its tree and its progress, the progress
// of several parents, the running and finished views, queue depths, a job's
// runs and the overview. It runs on a SQLite file in WAL mode; its PostgreSQL
// mirror is BenchmarkJobReadCallsPostgres.
//
// Every call reads the same seeded rows and writes nothing, so the time and the
// allocations reported are the read's own:
//
//	go test -run '^$' -bench BenchmarkJobReadCalls -benchmem ./internal/core/
func BenchmarkJobReadCalls(b *testing.B) {
	benchJobReadCalls(b, openBenchSQLite(b))
}

// The benchmark fixture's shape: one parent with benchReadChildren children,
// benchReadSolo jobs beside it, and benchReadParents more parents of one child
// each for ProgressMany.
const (
	benchReadChildren = 200
	benchReadSolo     = 1000
	benchReadParents  = 9
)

// benchReadIDs are the fixture rows the benchmark's calls read.
type benchReadIDs struct {
	parent  string
	parents []string
	running string // a running child with a run
	retried string // a job with three runs
}

// seedBenchReads writes the benchmark's fixture: a running parent whose
// children cycle through available, running, succeeded and discarded, each
// claimed one with its run and a finished one with its output; solo jobs over
// four queues in every waiting and finished state, the claimed ones with a run;
// one job retried twice; and more parents of one child each.
func seedBenchReads(b *testing.B, db Executor, now time.Time) benchReadIDs {
	b.Helper()
	var (
		jobIDs benchReadIDs
		jobs   []jobRow
		runs   []jobRunRow
		n      int
	)
	job := func(kind, queue string, state JobState, attempt int, parent *string) jobRow {
		n++
		at := now.Add(-time.Duration(benchReadSolo+benchReadChildren+100-n) * time.Second)
		row := jobRow{
			ID: mintIDAt(at), Kind: kind, Queue: queue, State: string(state), Attempt: attempt, MaxAttempts: 25,
			Priority: defaultPriority, CreatedAt: at, UpdatedAt: at, ScheduledAt: at, ParentJobID: parent,
			Args: jsonText(`{"n": 1}`), Metadata: jsonText(`{"source": "bench"}`), Tags: jsonText(`["bench"]`),
		}
		if isTerminalStateString(string(state)) {
			row.FinalizedAt = &at
		}
		if state == StateRunning {
			leased := now.Add(time.Minute)
			row.LeasedUntil = &leased
		}
		jobs = append(jobs, row)
		for a := 1; a <= attempt; a++ {
			run := jobRunRow{
				ID: ids.NewID(), JobID: row.ID, Attempt: a, Kind: kind, Queue: queue, ExecutorID: "bench",
				StartedAt: at, Outcome: string(OutcomeStarted), CreatedAt: at,
			}
			if state != StateRunning || a < attempt {
				finished, ms := at.Add(time.Second), 1000
				run.Outcome, run.FinishedAt, run.DurationMs = string(OutcomeSuccess), &finished, &ms
				run.Output = jsonText(`{"ok": true}`)
			}
			runs = append(runs, run)
		}
		return row
	}

	parent := job("bench.batch", "bench-main", StateRunning, 1, nil)
	jobIDs.parent = parent.ID
	childStates := []JobState{StateAvailable, StateRunning, StateSucceeded, StateDiscarded}
	for i := range benchReadChildren {
		state := childStates[i%len(childStates)]
		attempt := 1
		if state == StateAvailable {
			attempt = 0
		}
		child := job("bench.child", "bench-main", state, attempt, &jobIDs.parent)
		if state == StateRunning {
			jobIDs.running = child.ID
		}
	}
	soloStates := []JobState{StateAvailable, StateRetryable, StateScheduled, StateRunning, StateSucceeded, StateCancelled}
	for i := range benchReadSolo {
		state := soloStates[i%len(soloStates)]
		attempt := 0
		if state == StateRunning || state == StateSucceeded || state == StateRetryable {
			attempt = 1
		}
		job("bench.solo", fmt.Sprintf("bench-q%d", i%4), state, attempt, nil)
	}
	jobIDs.retried = job("bench.solo", "bench-q0", StateSucceeded, 3, nil).ID
	for range benchReadParents {
		p := job("bench.batch", "bench-main", StateSucceeded, 1, nil)
		jobIDs.parents = append(jobIDs.parents, p.ID)
		job("bench.child", "bench-main", StateSucceeded, 1, &p.ID)
	}
	jobIDs.parents = append(jobIDs.parents, jobIDs.parent)

	if err := gormOf(db).CreateInBatches(jobs, 200).Error; err != nil {
		b.Fatalf("seed jobs: %v", err)
	}
	if err := gormOf(db).CreateInBatches(runs, 200).Error; err != nil {
		b.Fatalf("seed runs: %v", err)
	}
	return jobIDs
}

// benchJobReadCalls runs one sub-benchmark per read on db, seeded once.
func benchJobReadCalls(b *testing.B, db Executor) {
	b.Helper()
	now := time.Date(2026, 3, 2, 12, 0, 0, 0, time.UTC)
	ids := seedBenchReads(b, db, now)
	if gormOf(db).Name() == "postgres" {
		if err := gormOf(db).Exec(`ANALYZE jobs; ANALYZE job_runs`).Error; err != nil {
			b.Fatal(err)
		}
	}
	ctx := fixedClockCtx(now)
	solo := JobQuery{Kinds: []string{"bench.solo"}}
	for _, c := range []struct {
		name string
		call func(ctx context.Context) error
	}{
		{"QueryJobsPage50", func(ctx context.Context) error { _, err := QueryJobs(ctx, execOf(db), solo); return err }},
		{"CountJobs", func(ctx context.Context) error { _, err := CountJobs(ctx, execOf(db), solo); return err }},
		{"GetJob", func(ctx context.Context) error { _, err := GetJob(ctx, execOf(db), ids.running); return err }},
		{"ListChildrenPage50", func(ctx context.Context) error {
			_, err := ListChildren(ctx, execOf(db), ids.parent, ListChildrenParams{})
			return err
		}},
		{"JobTree201", func(ctx context.Context) error {
			_, err := JobTree(ctx, execOf(db), ids.parent, JobTreeParams{})
			return err
		}},
		{"Progress", func(ctx context.Context) error { _, err := Progress(ctx, execOf(db), ids.parent); return err }},
		{"ProgressMany10", func(ctx context.Context) error { _, err := ProgressMany(ctx, execOf(db), ids.parents); return err }},
		{"ListRunning", func(ctx context.Context) error {
			_, err := ListRunning(ctx, execOf(db), ListRunningParams{})
			return err
		}},
		{"QueueDepths", func(ctx context.Context) error { _, err := QueueDepths(ctx, execOf(db)); return err }},
		{"ListFinished", func(ctx context.Context) error {
			_, err := ListFinished(ctx, execOf(db), ListFinishedParams{})
			return err
		}},
		{"ListRuns3", func(ctx context.Context) error {
			_, err := ListRuns(ctx, execOf(db), ids.retried, ListRunsParams{})
			return err
		}},
		{"Overview", func(ctx context.Context) error { _, err := Overview(ctx, execOf(db), OverviewParams{}); return err }},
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
