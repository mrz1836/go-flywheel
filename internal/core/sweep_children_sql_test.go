package core

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the statements around a job's own claim and
// finalize do with the rows: the lease sweep's reclaim, the stubs it crashes and
// its crash budget, the follow-ups and continuations a finalize or a sweep writes,
// the single-row child insert, and the run-log flush. Each runs on SQLite here
// and on PostgreSQL, with text and with uuid ids, in
// sweep_children_sql_pg_test.go.

func TestSweepAndChildrenStatements(t *testing.T) {
	t.Parallel()
	sweepChildrenSuite(t, sqliteOpener)
}

func TestSweepAndChildrenStatementCounts(t *testing.T) {
	t.Parallel()
	sweepChildrenStatementSuite(t, sqliteOpener)
}

// driverWithOptions is the dialect's Driver for db with opts, the pragma check
// skipped as driverForTest skips it.
func driverWithOptions(t *testing.T, db Executor, opts DriverOpts) Driver {
	t.Helper()
	if dialectOf(db) == DialectPostgres {
		return NewPostgresDriverWithOptions(db, opts)
	}
	d, err := NewSQLiteDriverWithOptions(db, SQLiteOpts{DriverOpts: opts, SkipPragmaCheck: true})
	require.NoError(t, err)
	return d
}

// seedExpiringJob seeds a running job at attempt, of maxAttempts, leased until a
// minute after now, with its run stub at that attempt, and returns the job as a
// claim would hand it out and the stub's id.
func seedExpiringJob(t *testing.T, db Executor, d Driver, now time.Time, attempt, maxAttempts int) (RawJob, string) {
	t.Helper()
	token := ids.NewID()
	until := now.Add(time.Minute)
	row := jobRow{
		Kind: "sweep.job", State: string(StateRunning), Attempt: attempt, MaxAttempts: maxAttempts,
		LeaseToken: &token, LeasedUntil: &until, ScheduledAt: now, CreatedAt: now, UpdatedAt: now,
	}
	require.NoError(t, createJob(context.Background(), db, &row))
	raw := RawJob{
		ID: row.ID, Kind: row.Kind, Queue: row.Queue, Args: []byte(`{}`), Attempt: attempt, MaxAttempts: maxAttempts,
		LeaseToken: token, CreatedAt: now, ScheduledAt: now, Metadata: []byte(`{}`),
	}
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(context.Background(), runID, raw, now, "", "exec-1"))
	return raw, runID
}

// seedEarlierStub writes a started stub for an earlier attempt of raw's job.
func seedEarlierStub(t *testing.T, d Driver, raw RawJob, attempt int, startedAt time.Time) string {
	t.Helper()
	earlier := raw
	earlier.Attempt = attempt
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(context.Background(), runID, earlier, startedAt, "", "exec-0"))
	return runID
}

// declareGroupOn enqueues a parent on queue, claims it, and finalizes it with
// n children of kind "child" and a continuation of kind "finalize" after them, all on
// queue, and returns the parent's id.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first helper convention
func declareGroupOn(t *testing.T, ctx context.Context, d Driver, db Executor, queue string, n int) string {
	t.Helper()
	parentID, err := Enqueue(ctx, NewClient(db), "group.parent", []byte(`{}`), InsertOpts{Queue: queue})
	require.NoError(t, err)
	parent := claimOneFrom(t, d, ctx, queue)
	require.Equal(t, parentID, parent.ID)
	children := make([]FollowUp, n)
	for i := range children {
		children[i] = FollowUp{Kind: "child", Queue: queue, Parent: true, Args: map[string]int{"i": i}}
	}
	finalizeJob(t, d, ctx, parent, Result{FollowUps: children, OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize", Queue: queue}}}, nil)
	return parentID
}

// childIDs returns the ids of parentID's children of kind "child", soft-deleted
// ones included, in id order.
func childIDs(t *testing.T, db Executor, parentID string) []string {
	t.Helper()
	ids, err := queryStrings(context.Background(), db,
		`SELECT id FROM jobs WHERE parent_job_id = $1 AND kind = $2 ORDER BY id`, parentID, "child")
	require.NoError(t, err)
	return ids
}

// assertGroupEnded checks that parentID's group ended once: one continuation of kind
// "finalize", which follows the parent, is no child of it, and waits to run. It returns
// the parent.
func assertGroupEnded(t testing.TB, db Executor, parentID string) jobRow {
	t.Helper()
	conts := loadJobs(t, db, "kind = $1 AND source_job_id = $2 AND deleted_at IS NULL", "finalize", parentID)
	require.Len(t, conts, 1, "one continuation")
	cont := conts[0]
	assert.Nil(t, cont.ParentJobID, "a continuation is no child of what it follows")
	assert.Nil(t, cont.UniqueKey)
	assert.Equal(t, string(StateAvailable), cont.State)
	ended, ok := endedOf(cont.Metadata)
	require.True(t, ok, "it holds what it follows")
	assert.Equal(t, parentID, ended.JobID)
	assert.NotNil(t, ended.Children, "and the children, since it is their end")
	parent := unscopedJob(t, db, parentID)
	list, err := childrenEndOf(parent.OnChildrenEnd)
	require.NoError(t, err)
	assert.Equal(t, 1, list.Ends, "the group ended once")
	return parent
}

// assertGroupOpen checks that parentID has a list for the end of its children, that the
// group has not ended since the list was declared, and that no continuation follows it.
func assertGroupOpen(t testing.TB, db Executor, parentID string) {
	t.Helper()
	list, err := childrenEndOf(unscopedJob(t, db, parentID).OnChildrenEnd)
	require.NoError(t, err)
	assert.NotEmpty(t, list.Next, "the list is still there")
	assert.Zero(t, list.Ends)
	assert.Zero(t, countRows(t, db, "jobs WHERE source_job_id = $1", parentID), "nothing follows it yet")
}

// jobColumns reads every column of one jobs row by name, soft-deleted or not:
// allJobColumns and deleted_at, each scanned as the database returns it.
func jobColumns(t *testing.T, db Executor, id string) map[string]any {
	t.Helper()
	cols := strings.Split(allJobColumns+", deleted_at", ",")
	vals := make([]any, len(cols))
	dest := make([]any, len(cols))
	for i := range cols {
		cols[i], dest[i] = strings.TrimSpace(cols[i]), &vals[i]
	}
	require.NoError(t, db.QueryRow(context.Background(),
		`SELECT `+strings.Join(cols, ", ")+` FROM jobs WHERE id = $1 LIMIT 1`, id).Scan(dest...))
	row := make(map[string]any, len(cols))
	for i, col := range cols {
		row[col] = vals[i]
	}
	return row
}

// assertStampWithin checks that at, a stamp the runtime wrote with no clock on
// the context, was read while the call ran, between before and after. The bounds
// must be read from the clock that wrote the stamp: two machines' clocks differ.
func assertStampWithin(t *testing.T, at, before, after time.Time, what string) {
	t.Helper()
	assert.False(t, at.Before(before.Truncate(time.Microsecond)), "%s %v is not before the call began (%v)", what, at, before)
	assert.False(t, at.After(after), "%s %v is not after the call returned (%v)", what, at, after)
}

// fillRunLog adds n lines, numbered from 1, to a fresh buffer for one attempt,
// all logged at at.
func fillRunLog(n int, at time.Time) *runLogBuffer {
	buf := newRunLogBuffer(context.Background(), RunLogCapture{MaxLines: MaxRunLogLines, MaxBytes: MaxRunLogBytes},
		ids.NewID(), ids.NewID())
	for i := 1; i <= n; i++ {
		buf.add(slog.LevelInfo, "line "+strconv.Itoa(i), []byte(`{"i":`+strconv.Itoa(i)+`}`), at)
	}
	return buf
}

// storedRunLog reads every line stored for runID, in sequence order.
func storedRunLog(t *testing.T, db Executor, runID string) []jobRunLogRow {
	t.Helper()
	rows, err := queryRowStructs[jobRunLogRow](context.Background(), db,
		`SELECT `+strings.Join(rowStructColumns[jobRunLogRow](), ", ")+` FROM job_run_logs WHERE run_id = $1 ORDER BY seq`,
		runID)
	require.NoError(t, err)
	return rows
}

// sweepChildrenSuite pins what the sweep, the follow-ups and continuations, the
// single-row child insert and the run-log flush do with the rows, on db's
// dialect: the soft-delete filter, the parent's updated_at and the child
// row's defaults included, since no caller asks for those by name.
//
//nolint:maintidx // one subtest per behavior, each short
func sweepChildrenSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("a soft-deleted job whose lease expired is not reclaimed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		live, liveRun := seedExpiringJob(t, db, d, now, 1, 5)
		deleted, deletedRun := seedExpiringJob(t, db, d, now, 1, 5)
		softDeleteJob(t, db, deleted.ID)

		n, err := d.Sweep(context.Background(), now.Add(2*time.Minute))
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		gone := unscopedJob(t, db, deleted.ID)
		assert.Equal(t, string(StateRunning), gone.State, "the deleted job is untouched")
		assert.NotNil(t, gone.LeaseToken)
		assert.Equal(t, string(OutcomeStarted), readRun(t, db, deletedRun).Outcome, "and so is its stub")
		assert.Equal(t, string(StateAvailable), jobRowByID(t, db, live.ID).State)
		assert.Equal(t, string(OutcomeCrashed), readRun(t, db, liveRun).Outcome)
	})

	t.Run("a reclaim returns the job and crashes only the stub at its attempt", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		raw, runID := seedExpiringJob(t, db, d, now, 2, 5)
		olderRun := seedEarlierStub(t, d, raw, 1, now.Add(-time.Hour))
		ctx, report := withSweepReport(context.Background())
		sweptAt := now.Add(2 * time.Minute)

		n, err := d.Sweep(ctx, sweptAt)
		require.NoError(t, err)
		assert.Equal(t, 1, n)

		row := jobRowByID(t, db, raw.ID)
		assert.Equal(t, string(StateAvailable), row.State)
		assert.Equal(t, 2, row.Attempt, "the attempt is kept for the next claim to advance")
		assert.Nil(t, row.LeaseToken, "the reclaim clears the claim's token")
		assert.Nil(t, row.LeasedUntil)
		assert.Nil(t, row.FinalizedAt)
		assert.True(t, sweptAt.Equal(row.UpdatedAt), "updated_at is the sweep's now: %v", row.UpdatedAt)

		run := readRun(t, db, runID)
		assert.Equal(t, string(OutcomeCrashed), run.Outcome)
		require.NotNil(t, run.JobState)
		assert.Equal(t, string(StateAvailable), *run.JobState, "the stub records the state the reclaim applied")
		require.NotNil(t, run.FinishedAt)
		assert.True(t, sweptAt.Equal(*run.FinishedAt), "finished_at: %v", *run.FinishedAt)
		entries := finishEntries(t, db, runID)
		require.Len(t, entries, 1, "the crashed run's finish is logged")
		assert.True(t, sweptAt.Equal(entries[0].FinishedAt))

		older := readRun(t, db, olderRun)
		assert.Equal(t, string(OutcomeStarted), older.Outcome, "an older attempt's stub is left to its own finalize")
		assert.Nil(t, older.FinishedAt)
		assert.Empty(t, finishEntries(t, db, olderRun))

		swept := report.list()
		require.Len(t, swept, 1)
		assert.Equal(t, raw.ID, swept[0].JobID)
		assert.Equal(t, runID, swept[0].RunID)
		assert.Equal(t, 2, swept[0].Attempt)
		assert.Equal(t, StateAvailable, swept[0].State)
	})

	t.Run("a reclaim past the crash budget or the last attempt discards the job", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverWithOptions(t, db, DriverOpts{ReclaimGrace: -1, MaxCrashes: 2})
		now := hotPathClock()
		crashedBefore, crashedBeforeRun := seedExpiringJob(t, db, d, now, 2, 5)
		earlier := seedEarlierStub(t, d, crashedBefore, 1, now.Add(-time.Hour))
		_, err := db.Exec(context.Background(), `UPDATE job_runs SET outcome = $1 WHERE id = $2`,
			string(OutcomeCrashed), earlier)
		require.NoError(t, err)
		last, lastRun := seedExpiringJob(t, db, d, now, 3, 3)
		fresh, freshRun := seedExpiringJob(t, db, d, now, 1, 5)
		sweptAt := now.Add(2 * time.Minute)

		n, err := d.Sweep(context.Background(), sweptAt)
		require.NoError(t, err)
		assert.Equal(t, 3, n)

		for _, c := range []struct {
			name, id, runID string
		}{
			{"a second crash with a budget of two", crashedBefore.ID, crashedBeforeRun},
			{"a crash of the last attempt", last.ID, lastRun},
		} {
			row := jobRowByID(t, db, c.id)
			assert.Equal(t, string(StateDiscarded), row.State, c.name)
			require.NotNil(t, row.FinalizedAt, c.name)
			assert.True(t, sweptAt.Equal(*row.FinalizedAt), "%s: finalized_at %v", c.name, *row.FinalizedAt)
			assert.True(t, sweptAt.Equal(row.UpdatedAt), c.name)
			assert.Nil(t, row.LeaseToken, c.name)
			run := readRun(t, db, c.runID)
			require.NotNil(t, run.JobState, c.name)
			assert.Equal(t, string(StateDiscarded), *run.JobState, c.name)
		}
		row := jobRowByID(t, db, fresh.ID)
		assert.Equal(t, string(StateAvailable), row.State, "a first crash with attempts left is returned")
		assert.Nil(t, row.FinalizedAt)
		require.NotNil(t, readRun(t, db, freshRun).JobState)
		assert.Equal(t, string(StateAvailable), *readRun(t, db, freshRun).JobState)
	})

	t.Run("a child the sweep discards ends its group", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		ctx := context.Background()
		parentID := declareGroupOn(t, ctx, d, db, "sweep-group", 2)
		_, err := db.Exec(ctx, `UPDATE jobs SET max_attempts = $1, updated_at = $2 WHERE parent_job_id = $3 AND deleted_at IS NULL`,
			1, time.Now(), parentID)
		require.NoError(t, err)
		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "sweep-group"), Result{}, nil)
		child, childRun := crashAttempt(t, ctx, d, "sweep-group")
		assertGroupOpen(t, db, parentID)
		sweepCtx, report := withSweepReport(ctx)

		// No clock is attached, so on PostgreSQL the database stamps the parent:
		// its clock bounds the call, since this process's may be ahead of it.
		before, err := clockOf(ctx, db).read(ctx, db)
		require.NoError(t, err)
		_, err = d.Sweep(sweepCtx, time.Now().Add(2*crashLease))
		require.NoError(t, err)
		after, err := clockOf(ctx, db).read(ctx, db)
		require.NoError(t, err)

		swept := report.list()
		require.Len(t, swept, 1)
		assert.Equal(t, child.ID, swept[0].JobID)
		assert.Equal(t, childRun, swept[0].RunID)
		assert.Equal(t, StateDiscarded, swept[0].State)
		parent := assertGroupEnded(t, db, parentID)
		assertStampWithin(t, parent.UpdatedAt, before, after, "the parent's updated_at")

		n, err := d.Sweep(ctx, time.Now().Add(2*crashLease))
		require.NoError(t, err)
		assert.Zero(t, n, "a second sweep finds nothing to reclaim")
		assertGroupEnded(t, db, parentID)
	})

	t.Run("the last child's finalize ends the group, stamped by the context's clock", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		ctxNow := hotPathClock()
		ctx := clock.WithClock(context.Background(), clock.NewFixedClock(ctxNow))
		parentID := declareGroupOn(t, ctx, d, db, "finalize-group", 2)

		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "finalize-group"), Result{}, nil)
		assertGroupOpen(t, db, parentID)
		last := claimOneFrom(t, d, ctx, "finalize-group")
		later := ctxNow.Add(time.Minute)
		finalizeJob(t, d, clock.WithClock(ctx, clock.NewFixedClock(later)), last, Result{}, nil)

		parent := assertGroupEnded(t, db, parentID)
		assert.True(t, later.Equal(parent.UpdatedAt), "the parent's updated_at %v is the clock's now %v", parent.UpdatedAt, later)
	})

	t.Run("a soft-deleted unfinished child does not hold the group open", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		ctx := context.Background()
		parentID := declareGroupOn(t, ctx, d, db, "deleted-child", 2)
		children := childIDs(t, db, parentID)
		require.Len(t, children, 2)
		softDeleteJob(t, db, children[1])

		raw := claimOneFrom(t, d, ctx, "deleted-child")
		require.Equal(t, children[0], raw.ID, "the deleted child is not claimed")
		finalizeJob(t, d, ctx, raw, Result{}, nil)

		assertGroupEnded(t, db, parentID)
	})

	t.Run("a soft-deleted parent's group ends as any other", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		ctx := context.Background()
		parentID := declareGroupOn(t, ctx, d, db, "deleted-parent", 1)
		softDeleteJob(t, db, parentID)

		out := finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "deleted-parent"), Result{}, nil)
		assert.Equal(t, StateSucceeded, out.State)
		assertGroupEnded(t, db, parentID)
	})

	t.Run("a list no entry of which matches still counts the end", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		ctx := context.Background()
		parentID := declareGroupOn(t, ctx, d, db, "no-match", 1)
		mustExec(t, db, `UPDATE jobs SET on_children_end = '{"next":[{"on":"failure","kind":"finalize"}]}' WHERE id = $1`, parentID)
		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "no-match"), Result{}, nil)
		list, err := childrenEndOf(jobRowByID(t, db, parentID).OnChildrenEnd)
		require.NoError(t, err)
		assert.Equal(t, 1, list.Ends)
		assert.Zero(t, countJobsOfKind(t, db, "finalize"))
	})

	t.Run("a list stored under a registry holds its kinds' defaults", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		reg := NewRegistry()
		Register(reg, rollupWorker{})
		ctx := withKindRegistry(context.Background(), reg)
		parentID, err := Enqueue(ctx, NewClient(db), "group.parent", []byte(`{}`), InsertOpts{Queue: "registry"})
		require.NoError(t, err)

		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "registry"), Result{
			FollowUps: childFollowUps("child", 1), OnChildrenEnd: []Continuation{{On: EndAny, Kind: "report.rollup"}},
		}, nil)

		list, err := childrenEndOf(jobRowByID(t, db, parentID).OnChildrenEnd)
		require.NoError(t, err)
		assert.Equal(t, []storedContinuation{{
			On: EndAny, Kind: "report.rollup", Queue: "reports", Priority: 30, ExecutorClass: "batch", MaxAttempts: 3,
			TimeoutMs: 20_000, ExpiresInMs: 300_000, Tags: []string{"reports"},
		}}, list.Next)
	})

	t.Run("a follow-up that collides on its unique key is skipped and the finalize commits", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		ctx := context.Background()
		_, err := Enqueue(ctx, NewClient(db), "follow.holder", []byte(`{}`), InsertOpts{UniqueKey: "follow-taken"})
		require.NoError(t, err)
		parentID, err := Enqueue(ctx, NewClient(db), "follow.parent", []byte(`{}`), InsertOpts{Queue: "follow"})
		require.NoError(t, err)
		raw := claimOneFrom(t, d, ctx, "follow")
		runID := ids.NewID()
		require.NoError(t, d.InsertRunStub(ctx, runID, raw, time.Now(), "", "exec-1"))

		out, err := d.Finalize(ctx, raw, runID, Result{FollowUps: []FollowUp{
			{Kind: "follow.child", UniqueKey: "follow-taken"},
			{Kind: "follow.child", UniqueKey: "follow-free"},
			{Kind: "follow.child", Parent: true},
		}}, nil, time.Now())
		require.NoError(t, err)
		assert.False(t, out.Superseded)
		assert.Equal(t, 2, out.EnqueuedChildren, "only the rows that landed count")
		assert.Equal(t, string(StateSucceeded), jobRowByID(t, db, parentID).State)
		assert.EqualValues(t, 2, countJobsOfKind(t, db, "follow.child"))
		assert.Equal(t, 2, readRun(t, db, runID).EnqueuedChildren)
	})

	t.Run("a follow-up is the row a whole-row insert of it would write", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
		later := now.Add(time.Hour)
		parentID, err := Enqueue(ctx, NewClient(db), "follow.parent", []byte(`{}`), InsertOpts{Queue: "seam-parent"})
		require.NoError(t, err)
		fu := FollowUp{
			Kind: "child.seam", Args: map[string]int{"n": 1}, Queue: "seam", Priority: 7, ExecutorClass: "gpu",
			Tags: []string{"seam"}, UniqueKey: "seam-key", Parent: true, ScheduleAt: &later,
			Metadata: map[string]any{"source": "test"},
		}
		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "seam-parent"), Result{FollowUps: []FollowUp{fu}}, nil)
		var child jobRow
		require.NoError(t, db.QueryRow(ctx, `SELECT `+allJobColumns+` FROM jobs WHERE unique_key = $1 AND deleted_at IS NULL
			ORDER BY id LIMIT 1`, "seam-key").Scan(jobRowDest(&child)...))

		reference, err := buildChildRow(ctx, processClock(ctx), fu, parentID, nil, traceContext{})
		require.NoError(t, err)
		referenceKey := "seam-reference"
		reference.UniqueKey = &referenceKey
		require.NoError(t, createJob(ctx, db, &reference))

		got, want := jobColumns(t, db, child.ID), jobColumns(t, db, reference.ID)
		require.Len(t, got, len(want))
		for col, w := range want {
			switch col {
			case "id":
				continue
			case "unique_key":
				assert.EqualValues(t, "seam-key", got[col])
				continue
			}
			assert.Equal(t, w, got[col], "column %s", col)
		}
	})

	t.Run("a flush larger than one statement lands whole and in sequence", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		at := hotPathClock().UTC()
		buf := fillRunLog(2*runLogWriteBatch+1, at)
		seedRun(t, db, jobRunRow{ID: buf.runID, JobID: buf.jobID, Attempt: 1, ExecutorID: "exec-1", StartedAt: hotPathClock(), Outcome: string(OutcomeStarted)})

		buf.flush(context.Background(), db, slog.New(slog.NewTextHandler(io.Discard, nil)), false)

		rows := storedRunLog(t, db, buf.runID)
		require.Len(t, rows, 2*runLogWriteBatch+1)
		for i, r := range rows {
			n := i + 1
			assert.EqualValues(t, n, r.Seq)
			assert.Equal(t, buf.jobID, r.JobID)
			assert.Equal(t, "line "+strconv.Itoa(n), r.Message)
			assert.JSONEq(t, `{"i":`+strconv.Itoa(n)+`}`, string(r.Attrs))
			assert.EqualValues(t, slog.LevelInfo, r.Level)
			assert.True(t, at.Equal(r.LoggedAt), "logged_at: %v", r.LoggedAt)
		}
	})

	t.Run("a flush whose second statement fails is finished by the next, each line once", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		failRunLogWrites(t, db, func(n int64) bool { return n == 2 })
		var logged bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logged, nil))
		buf := fillRunLog(2*runLogWriteBatch+1, hotPathClock().UTC())
		seedRun(t, db, jobRunRow{ID: buf.runID, JobID: buf.jobID, Attempt: 1, ExecutorID: "exec-1", StartedAt: hotPathClock(), Outcome: string(OutcomeStarted)})

		buf.flush(context.Background(), db, logger, false)
		assert.Len(t, storedRunLog(t, db, buf.runID), runLogWriteBatch, "the first statement committed on its own")
		assert.Contains(t, logged.String(), "jobs: run log write failed")

		buf.flush(context.Background(), db, logger, false)
		rows := storedRunLog(t, db, buf.runID)
		require.Len(t, rows, 2*runLogWriteBatch+1)
		for i, r := range rows {
			require.EqualValues(t, i+1, r.Seq, "every sequence number once")
		}
	})
}

// sweepChildrenStatementSuite pins the statements each call around a job's own
// claim and finalize sends, by their leading word, transactions included: the
// sweep, a finalize's follow-ups and the end of a group, the single-row child
// insert, the database limiter, and the run-log flush.
func sweepChildrenStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	sqlite := dialectOf(db) == DialectSQLite
	// runRow is how a finalize writes its run row and finish entry: one
	// statement on PostgreSQL, two on SQLite.
	runRow := []string{"WITH"}
	if sqlite {
		runRow = []string{"UPDATE", "INSERT"}
	}
	both := func(pg, lite []string) []string {
		if sqlite {
			return lite
		}
		return pg
	}
	seq := func(parts ...[]string) []string {
		var out []string
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	tx := func(stmts ...string) []string { return seq([]string{"BEGIN"}, stmts, []string{"COMMIT"}) }
	ctx := context.Background()
	now := hotPathClock()
	d := driverForTest(t, db)
	finalize := func(raw RawJob, result Result) {
		t.Helper()
		runID := ids.NewID()
		require.NoError(t, d.InsertRunStub(ctx, runID, raw, time.Now(), "", "exec-1"))
		log.take()
		out, err := d.Finalize(ctx, raw, runID, result, nil, time.Now())
		require.NoError(t, err)
		require.False(t, out.Superseded)
	}

	// The sweep.
	_, err := d.Sweep(ctx, now)
	require.NoError(t, err)
	assert.Equal(t, both(tx("WITH"), tx("SELECT")), log.take(), "a sweep with nothing expired")

	seedExpiringJob(t, db, d, now, 1, 5)
	log.take()
	_, err = d.Sweep(ctx, now.Add(2*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, both(
		tx("WITH", "WITH"),
		tx("SELECT", "UPDATE", "SELECT", "UPDATE", "INSERT"),
	), log.take(), "a sweep of one lease: the reclaim, and the stub with its finish entry")

	budget := driverWithOptions(t, db, DriverOpts{ReclaimGrace: -1, MaxCrashes: 2})
	seedExpiringJob(t, db, budget, now.Add(time.Hour), 1, 5)
	log.take()
	_, err = budget.Sweep(ctx, now.Add(time.Hour+2*time.Minute))
	require.NoError(t, err)
	assert.Equal(t, both(
		tx("WITH", "WITH"),
		tx("SELECT", "SELECT", "UPDATE", "SELECT", "UPDATE", "INSERT"),
	), log.take(), "a sweep with a crash budget: on SQLite, one read of the earlier crashes")

	// groupEnd is what the last child of a group adds: the first look at the parent, the
	// parent's update, the probe for a live child, the read of the parent with its list,
	// the count of the children, the count of the group's ends, the parent's last run, and
	// the insert. A child that didn't succeed adds a look for one whose attempt may run.
	groupEnd := []string{"SELECT", "UPDATE", "SELECT", "SELECT", "SELECT", "UPDATE", "SELECT", "INSERT"}
	failedGroupEnd := []string{"SELECT", "UPDATE", "SELECT", "SELECT", "SELECT", "UPDATE", "SELECT", "SELECT", "INSERT"}
	parentID := declareGroupOn(t, ctx, d, db, "count-sweep", 1)
	_, err = db.Exec(ctx, `UPDATE jobs SET max_attempts = $1, updated_at = $2 WHERE parent_job_id = $3 AND deleted_at IS NULL`,
		1, time.Now(), parentID)
	require.NoError(t, err)
	crashAttempt(t, ctx, d, "count-sweep")
	log.take()
	_, err = d.Sweep(ctx, time.Now().Add(2*crashLease))
	require.NoError(t, err)
	assert.Equal(t, both(
		seq([]string{"BEGIN", "WITH", "WITH"}, failedGroupEnd, []string{"COMMIT"}),
		seq([]string{"BEGIN", "SELECT", "UPDATE", "SELECT", "UPDATE", "INSERT"}, failedGroupEnd, []string{"COMMIT"}),
	), log.take(), "a sweep whose discard ends a group")

	// A finalize's follow-ups and the end of a group.
	_, err = Enqueue(ctx, NewClient(db), "count.parent", []byte(`{}`), InsertOpts{Queue: "count-declare"})
	require.NoError(t, err)
	children := []FollowUp{
		{Kind: "child", Queue: "count-group", Parent: true},
		{Kind: "child", Queue: "count-group", Parent: true},
	}
	after := []Continuation{{On: EndAny, Kind: "finalize"}}
	// declaring is how a finalize that returns OnChildrenEnd begins: the stub's start, on
	// PostgreSQL the look for live children to lock and the lock on its own row, the fence,
	// and the follow-ups.
	declaring := both([]string{"SELECT", "SELECT", "SELECT", "UPDATE", "INSERT"}, []string{"SELECT", "UPDATE", "INSERT"})
	finalize(claimOneFrom(t, d, ctx, "count-declare"), Result{FollowUps: children, OnChildrenEnd: after})
	assert.Equal(t, tx(seq(declaring, []string{"SELECT", "SELECT"}, runRow)...), log.take(),
		"a finalize with OnChildrenEnd: its lists, and the probe for a live child")

	_, err = Enqueue(ctx, NewClient(db), "count.holder", []byte(`{}`), InsertOpts{Queue: "elsewhere", UniqueKey: "count-taken"})
	require.NoError(t, err)
	taken := FollowUp{Kind: "child", Queue: "count-some", UniqueKey: "count-taken", Parent: true}
	_, err = Enqueue(ctx, NewClient(db), "count.parent", []byte(`{}`), InsertOpts{Queue: "count-declare"})
	require.NoError(t, err)
	finalize(claimOneFrom(t, d, ctx, "count-declare"), Result{
		FollowUps: []FollowUp{taken, {Kind: "child", Queue: "count-some", Parent: true}}, OnChildrenEnd: after,
	})
	assert.Equal(t, tx(seq(declaring, []string{"SELECT", "UPDATE"}, []string{"SELECT", "SELECT"}, runRow)...), log.take(),
		"one of the children collides: who holds its key, and how many are outside the group")

	_, err = Enqueue(ctx, NewClient(db), "count.parent", []byte(`{}`), InsertOpts{Queue: "count-declare"})
	require.NoError(t, err)
	finalize(claimOneFrom(t, d, ctx, "count-declare"), Result{FollowUps: []FollowUp{taken}, OnChildrenEnd: after})
	assert.Equal(t, tx(seq(declaring, []string{"SELECT", "UPDATE"},
		[]string{"SELECT", "SELECT", "SELECT", "UPDATE", "INSERT"}, runRow)...), log.take(),
		"every child collides: the job's own end ends the group, whose row it has written and read")

	_, err = Enqueue(ctx, NewClient(db), "count.parent", []byte(`{}`), InsertOpts{Queue: "count-follow"})
	require.NoError(t, err)
	finalize(claimOneFrom(t, d, ctx, "count-follow"), Result{FollowUps: []FollowUp{
		{Kind: "child", Queue: "count-gate", Parent: true},
		{Kind: "child", Queue: "count-loose"},
	}})
	assert.Equal(t, tx(seq([]string{"SELECT", "UPDATE", "INSERT"}, runRow)...), log.take(),
		"a finalize with follow-ups: one insert for the chunk")

	finalize(claimOneFrom(t, d, ctx, "count-gate"), Result{})
	assert.Equal(t, tx(seq([]string{"SELECT", "UPDATE", "SELECT"}, runRow)...), log.take(),
		"a child of a parent nothing follows: one look at the parent")

	running := insertJob(t, db, jobRow{Kind: "count.parent", State: string(StateRunning)})
	_, err = Enqueue(ctx, NewClient(db), "child", []byte(`{}`), InsertOpts{Queue: "count-running", Parent: &running.ID})
	require.NoError(t, err)
	finalize(claimOneFrom(t, d, ctx, "count-running"), Result{})
	assert.Equal(t, tx(seq([]string{"SELECT", "UPDATE", "SELECT"}, both([]string{"SELECT"}, nil), runRow)...), log.take(),
		"a child of a running parent nothing follows: one look, and on PostgreSQL another with a key-share lock")

	finalize(claimOneFrom(t, d, ctx, "count-group"), Result{})
	assert.Equal(t, tx(seq([]string{"SELECT", "UPDATE", "SELECT", "UPDATE", "SELECT"}, runRow)...), log.take(),
		"the first child of a group: the look at the parent, its update and the probe for a live child")

	finalize(claimOneFrom(t, d, ctx, "count-group"), Result{})
	assert.Equal(t, tx(seq([]string{"SELECT", "UPDATE"}, groupEnd, runRow)...), log.take(),
		"the last child of a group: it ends")

	// The database limiter.
	clockCtxAt := func(at time.Time) context.Context {
		return clock.WithClock(context.Background(), clock.NewFixedClock(at))
	}
	lim, err := NewDBLimiter(db, DBLimiterConfig{MaxConcurrent: 4, HoldTTL: time.Minute})
	require.NoError(t, err)
	g, err := lim.Acquire(clockCtxAt(now), "count", 2)
	require.NoError(t, err)
	require.Equal(t, 2, g.N)
	assert.Equal(t, tx("INSERT", "SELECT", "DELETE", "SELECT", "UPDATE", "INSERT"), log.take(),
		"Acquire: the seed, the locked bucket, the expired holds, the held count, the bucket and the hold")
	lim.Release(ctx, Grant{Resource: g.Resource, N: 1, Token: g.Token})
	assert.Equal(t, tx("UPDATE", "DELETE"), log.take(), "Release: the decrement and the empty hold's delete")
	reaped, err := lim.Sweep(clockCtxAt(now.Add(2 * time.Minute)))
	require.NoError(t, err)
	require.Equal(t, 1, reaped)
	assert.Equal(t, tx("SELECT", "DELETE"), log.take(), "the hold sweep: the expired tokens, then their delete")

	// The run-log flush.
	buf := fillRunLog(2*runLogWriteBatch+1, now.UTC())
	seedRun(t, db, jobRunRow{ID: buf.runID, JobID: buf.jobID, Attempt: 1, ExecutorID: "exec-1", StartedAt: hotPathClock(), Outcome: string(OutcomeStarted)})
	log.take()
	buf.flush(ctx, db, slog.New(slog.NewTextHandler(io.Discard, nil)), false)
	assert.Equal(t, []string{"INSERT", "INSERT", "INSERT"}, log.take(), "one insert per batch, each on its own")
}
