package core

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file pin what the statements a job meets on its way through
// a runner do with the rows: the claim, the run stub, a lease renewal, a
// progress write, the heartbeat's state read, the finalize, the queue-state
// read and RunUntilIdle's pending count. Each runs on SQLite here and on
// PostgreSQL, with text and with uuid ids, in claim_finalize_sql_pg_test.go.

func TestClaimFinalizeStatements(t *testing.T) {
	t.Parallel()
	claimFinalizeSuite(t, sqliteOpener)
}

func TestHotPathStatementCounts(t *testing.T) {
	t.Parallel()
	hotPathStatementSuite(t, sqliteOpener)
}

// hotPathClock is the instant the suite's calls read from their context's
// clock: whole microseconds, so PostgreSQL's timestamptz holds it exactly, in a
// zone other than UTC, so a time stored in the wrong zone shows.
func hotPathClock() time.Time {
	return time.Date(2026, 3, 8, 9, 30, 0, 123456000, time.FixedZone("UTC-5", -5*3600))
}

// hotPathRunner builds a Runner over db and d with nothing configured beyond
// what its constructor requires, for calling the runner's own statements
// directly.
func hotPathRunner(t *testing.T, db Executor, d Driver) *Runner {
	t.Helper()
	r, err := NewRunner(RunnerConfig{
		DB: execOf(db), Driver: d, Registry: NewRegistry(),
		Queues: []string{"default"}, ClaimAnyClass: true, Concurrency: 1,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	require.NoError(t, err)
	return r
}

// unscopedJob reads a whole jobs row, soft-deleted or not.
func unscopedJob(t *testing.T, db Executor, id string) jobRow {
	t.Helper()
	var row jobRow
	require.NoError(t, gormOf(db).Unscoped().Model(&jobRow{}).Where("id = ?", id).First(&row).Error)
	return row
}

// softDeleteJob soft-deletes a job, as a host retiring it would.
func softDeleteJob(t *testing.T, db Executor, id string) {
	t.Helper()
	softDeleteJobAt(t, db, id, time.Now())
}

// seedLeasedJob seeds a running job holding a fresh token, and its run stub
// through the driver, and returns the job as a claim would hand it out and the
// run's id.
func seedLeasedJob(t *testing.T, db Executor, d Driver, now time.Time) (RawJob, string) {
	t.Helper()
	token := ids.NewID()
	until := now.Add(time.Minute)
	row := jobRow{
		Kind: "hot.path", State: string(StateRunning), Attempt: 1, MaxAttempts: 5,
		LeaseToken: &token, LeasedUntil: &until, ScheduledAt: now, CreatedAt: now, UpdatedAt: now,
	}
	require.NoError(t, gormOf(db).Create(&row).Error)
	raw := RawJob{
		ID: row.ID, Kind: row.Kind, Queue: row.Queue, Args: []byte(`{}`), Attempt: 1, MaxAttempts: 5,
		LeaseToken: token, CreatedAt: now, ScheduledAt: now, Metadata: []byte(`{}`),
	}
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(context.Background(), runID, raw, now, "", "exec-1"))
	return raw, runID
}

// claimFinalizeSuite pins what each statement on a job's way through a runner
// does with the rows, on db's dialect: the implicit behaviors GORM added to them
// (the soft-delete filter, the stamps, the run row's defaults) included.
//
//nolint:maintidx // one subtest per statement, each short
func claimFinalizeSuite(t *testing.T, open dbOpener) {
	t.Helper()

	t.Run("a soft-deleted job is never claimed", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		client := NewClient(execOf(db))
		live, err := Enqueue(ctx, client, "hot.path", []byte(`{}`), InsertOpts{Queue: "claim-deleted"})
		require.NoError(t, err)
		deleted, err := Enqueue(ctx, client, "hot.path", []byte(`{}`), InsertOpts{Queue: "claim-deleted", Priority: 1})
		require.NoError(t, err)
		softDeleteJob(t, db, deleted)

		claimed, err := driverForTest(t, db).Dequeue(ctx, []string{"claim-deleted"}, "", true, 10, time.Minute)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		assert.Equal(t, live, claimed[0].ID)
		assert.Equal(t, string(StateAvailable), unscopedJob(t, db, deleted).State, "the deleted job is untouched")
	})

	t.Run("the claim stamps the attempt, a fresh token, the lease and updated_at", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := hotPathClock()
		ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
		old := now.Add(-time.Hour)
		var ids []string
		for range 3 {
			row := jobRow{
				Kind: "hot.path", Queue: "claim-stamps", Attempt: 2, ScheduledAt: old, CreatedAt: old, UpdatedAt: old,
			}
			require.NoError(t, gormOf(db).Create(&row).Error)
			ids = append(ids, row.ID)
		}
		d := driverForTest(t, db)
		const lease = 90 * time.Second

		first, err := d.Dequeue(ctx, []string{"claim-stamps"}, "", true, 2, lease)
		require.NoError(t, err)
		require.Len(t, first, 2)
		second, err := d.Dequeue(ctx, []string{"claim-stamps"}, "", true, 2, lease)
		require.NoError(t, err)
		require.Len(t, second, 1)

		var claimedIDs []string
		for _, raw := range slices.Concat(first, second) {
			claimedIDs = append(claimedIDs, raw.ID)
		}
		assert.ElementsMatch(t, ids, claimedIDs, "the two claims took the three jobs, each once")
		token := first[0].LeaseToken
		require.NotEmpty(t, token)
		assert.NotEqual(t, token, second[0].LeaseToken, "each claim mints its own token")
		for _, raw := range slices.Concat(first, second) {
			assert.Equal(t, 3, raw.Attempt, "the claim hands out the incremented attempt")
			row := jobRowByID(t, db, raw.ID)
			assert.Equal(t, string(StateRunning), row.State)
			assert.Equal(t, 3, row.Attempt, "attempt + 1")
			require.NotNil(t, row.LeaseToken)
			assert.Equal(t, raw.LeaseToken, *row.LeaseToken, "the stored token is the one handed out")
			require.NotNil(t, row.LeasedUntil)
			assert.True(t, now.Add(lease).Equal(*row.LeasedUntil), "leased_until is now + lease: %v", *row.LeasedUntil)
			assert.True(t, now.Equal(row.UpdatedAt), "updated_at is the context clock's now: %v", row.UpdatedAt)
		}
		for _, raw := range first {
			assert.Equal(t, token, raw.LeaseToken, "one token per claim, on every row it claimed")
		}
	})

	t.Run("the claim reads every field a claimed job carries", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		created := time.Date(2026, 1, 2, 3, 4, 5, 678000000, time.UTC)
		scheduled := created.Add(90 * time.Minute)
		parent := ids.NewID()
		timeout := 4321
		row := jobRow{
			Kind: "hot.fields", Queue: "claim-fields", Args: jsonText(`{"to":"a@example.com","n":7}`),
			Attempt: 4, MaxAttempts: 9, TimeoutMs: &timeout, ParentJobID: &parent,
			Tags: jsonText(`["billing","urgent"]`), Metadata: jsonText(`{"trace":"abc"}`),
			CreatedAt: created, UpdatedAt: created, ScheduledAt: scheduled,
		}
		require.NoError(t, gormOf(db).Create(&row).Error)

		claimed, err := driverForTest(t, db).Dequeue(ctx, []string{"claim-fields"}, "", true, 1, time.Minute)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		got := claimed[0]
		assert.Equal(t, row.ID, got.ID)
		assert.Equal(t, "hot.fields", got.Kind)
		assert.Equal(t, "claim-fields", got.Queue)
		assert.JSONEq(t, `{"to":"a@example.com","n":7}`, string(got.Args))
		assert.Equal(t, 5, got.Attempt)
		assert.Equal(t, 9, got.MaxAttempts)
		require.NotNil(t, got.TimeoutMs)
		assert.Equal(t, timeout, *got.TimeoutMs)
		assert.NotEmpty(t, got.LeaseToken)
		require.NotNil(t, got.ParentJobID)
		assert.Equal(t, parent, *got.ParentJobID)
		assert.Equal(t, []string{"billing", "urgent"}, got.Tags)
		assert.True(t, created.Equal(got.CreatedAt), "created_at: %v", got.CreatedAt)
		assert.True(t, scheduled.Equal(got.ScheduledAt), "scheduled_at: %v", got.ScheduledAt)
		assert.JSONEq(t, `{"trace":"abc"}`, string(got.Metadata))
	})

	t.Run("the run stub writes the row GORM's insert of it would", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		now := hotPathClock()
		ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
		d := driverForTest(t, db)
		started := now.Add(2 * time.Second)
		for _, tc := range []struct {
			name    string
			raw     RawJob
			started time.Time
			class   ExecutorClass
		}{
			{
				name:    "every field",
				raw:     RawJob{ID: ids.NewID(), Kind: "hot.stub", Queue: "stubs", Attempt: 3, ScheduledAt: now},
				started: started, class: "gpu",
			},
			{
				name:    "zero values: the clock's now, no wait, no class",
				raw:     RawJob{ID: ids.NewID(), Attempt: 1},
				started: time.Time{}, class: "",
			},
		} {
			stubID, createdID := ids.NewID(), ids.NewID()
			require.NoError(t, d.InsertRunStub(ctx, stubID, tc.raw, tc.started, tc.class, "exec-1"), tc.name)
			reference := jobRunRow{
				ID: createdID, JobID: tc.raw.ID, Attempt: tc.raw.Attempt + 100, Kind: tc.raw.Kind, Queue: tc.raw.Queue,
				ExecutorClass: string(tc.class), ExecutorID: "exec-1", StartedAt: tc.started,
				Outcome: string(OutcomeStarted), QueueWaitMs: queueWaitMs(tc.raw.ScheduledAt, tc.started), CreatedAt: tc.started,
			}
			require.NoError(t, gormOf(db).WithContext(ctx).Create(&reference).Error, tc.name)

			stub, created := runColumns(t, db, stubID), runColumns(t, db, createdID)
			require.Len(t, stub, len(created), tc.name)
			for col, want := range created {
				switch col {
				case "id":
					continue
				case "attempt":
					assert.EqualValues(t, tc.raw.Attempt, stub[col], "%s: attempt", tc.name)
					continue
				}
				assert.Equal(t, want, stub[col], "%s: column %s", tc.name, col)
			}
		}
	})

	t.Run("a renewal of a soft-deleted job reports the lease lost", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
		live, _ := seedLeasedJob(t, db, d, now)
		deleted, _ := seedLeasedJob(t, db, d, now)
		softDeleteJob(t, db, deleted.ID)
		until := now.Add(5 * time.Minute)

		held, err := d.RenewLease(ctx, deleted.ID, deleted.LeaseToken, until)
		require.NoError(t, err)
		assert.False(t, held, "a soft-deleted job's lease is not renewed")
		assert.True(t, now.Add(time.Minute).Equal(*unscopedJob(t, db, deleted.ID).LeasedUntil), "and its row is untouched")

		held, err = d.RenewLease(ctx, live.ID, live.LeaseToken, until)
		require.NoError(t, err)
		assert.True(t, held)
		row := jobRowByID(t, db, live.ID)
		assert.True(t, until.Equal(*row.LeasedUntil))
		assert.True(t, now.Equal(row.UpdatedAt), "a renewal stamps updated_at from the context clock")
	})

	t.Run("a finalize of a soft-deleted job is superseded with no state", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		raw, runID := seedLeasedJob(t, db, d, now)
		softDeleteJob(t, db, raw.ID)

		out, err := d.Finalize(context.Background(), raw, runID, Result{}, nil, now.Add(time.Second))
		require.NoError(t, err)
		assert.True(t, out.Superseded)
		assert.Equal(t, JobState(""), out.State, "a soft-deleted job reads as gone")
		assert.Nil(t, out.ScheduledAt)
		assert.Equal(t, string(StateRunning), unscopedJob(t, db, raw.ID).State, "the job is untouched")
		var run jobRunRow
		require.NoError(t, gormOf(db).Where("id = ?", runID).First(&run).Error)
		assert.Equal(t, string(OutcomeSuccess), run.Outcome, "the attempt is still recorded")
		assert.True(t, run.Superseded)
		assert.Nil(t, run.JobState)
	})

	t.Run("progress round-trips through its column", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		raw, runID := seedLeasedJob(t, db, d, now)
		r := hotPathRunner(t, db, d)
		sink := newProgressSink()
		sink.set(RunProgress{Message: "copying ✓", Counters: map[string]int64{"rows": 42, "bytes": 1 << 40}})
		at := now.Add(3 * time.Second)

		r.writeProgress(context.Background(), raw, runID, sink, at)
		_, _, pending := sink.pending()
		assert.False(t, pending, "the write succeeded")

		run, ok, err := LatestRun(context.Background(), execOf(db), raw.ID)
		require.NoError(t, err)
		require.True(t, ok)
		require.NotNil(t, run.Progress)
		assert.Equal(t, "copying ✓", run.Progress.Message)
		assert.Equal(t, map[string]int64{"rows": 42, "bytes": 1 << 40}, run.Progress.Counters)
		var stored jobRunRow
		require.NoError(t, gormOf(db).Where("id = ?", runID).First(&stored).Error)
		require.NotNil(t, stored.ProgressAt)
		assert.True(t, at.Equal(*stored.ProgressAt))
	})

	t.Run("the heartbeat's state read leaves soft-deleted jobs out", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		d := driverForTest(t, db)
		now := hotPathClock()
		r := hotPathRunner(t, db, d)
		cancelled, runID := seedLeasedJob(t, db, d, now)
		gone, goneRun := seedLeasedJob(t, db, d, now)
		for _, id := range []string{cancelled.ID, gone.ID} {
			require.NoError(t, gormOf(db).Model(&jobRow{}).Where("id = ?", id).Update("state", string(StateCancelled)).Error)
		}
		softDeleteJob(t, db, gone.ID)

		var causes []error
		cancelWork := func(cause error) { causes = append(causes, cause) }
		answered, didCancel := r.cancelIfJobCancelled(context.Background(), gone, goneRun, cancelWork, true)
		assert.True(t, answered, "a soft-deleted job reads as gone, which is an answer")
		assert.False(t, didCancel)
		assert.Empty(t, causes)

		answered, didCancel = r.cancelIfJobCancelled(context.Background(), cancelled, runID, cancelWork, true)
		assert.True(t, answered)
		assert.True(t, didCancel)
		assert.Equal(t, []error{ErrJobCancelled}, causes)
	})

	t.Run("the pending count leaves soft-deleted jobs out", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := context.Background()
		client := NewClient(execOf(db))
		var ids []string
		for range 3 {
			id, err := Enqueue(ctx, client, "hot.path", []byte(`{}`), InsertOpts{})
			require.NoError(t, err)
			ids = append(ids, id)
		}
		softDeleteJob(t, db, ids[0])
		r := hotPathRunner(t, db, driverForTest(t, db))

		n, err := r.pendingCount(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 2, n)
	})
}

// runColumns reads every column of one job_runs row by name.
func runColumns(t *testing.T, db Executor, id string) map[string]any {
	t.Helper()
	row := map[string]any{}
	require.NoError(t, gormOf(db).Table("job_runs").Where("id = ?", id).Take(&row).Error)
	return row
}

// statementLog records the leading word of each statement a hooked handle sends.
type statementLog struct {
	mu    sync.Mutex
	verbs []string
}

// take returns the words recorded since the last take.
func (l *statementLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.verbs
	l.verbs = nil
	return out
}

// hotPathStatementSuite pins the statements each call on a job's way through a
// runner sends, by their leading word, transactions included: one statement for
// each write that needs no transaction, and the finalize, and the claim on
// SQLite, in one transaction each. SQLite's once-per-process version check is
// left out.
func hotPathStatementSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	log := &statementLog{}
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if normalizeSQL(query) == "SELECT sqlite_version()" {
			return nil
		}
		log.mu.Lock()
		log.verbs = append(log.verbs, sqlVerb(query))
		log.mu.Unlock()
		return nil
	}})
	sqlite := gormOf(db).Name() == "sqlite"
	both := func(pg, lite []string) []string {
		if sqlite {
			return lite
		}
		return pg
	}
	now := hotPathClock()
	ctx := clock.WithClock(context.Background(), clock.NewFixedClock(now))
	d := driverForTest(t, db)
	r := hotPathRunner(t, db, d)
	_, err := Enqueue(ctx, NewClient(execOf(db)), "hot.path", []byte(`{}`), InsertOpts{})
	require.NoError(t, err)
	log.take()

	claimed, err := d.Dequeue(ctx, []string{"default"}, "", true, 32, time.Minute)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	raw := claimed[0]
	assert.Equal(t, both([]string{"WITH"}, []string{"BEGIN", "SELECT", "UPDATE", "COMMIT"}), log.take(), "claim")

	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(ctx, runID, raw, now, "", "exec-1"))
	assert.Equal(t, []string{"INSERT"}, log.take(), "run stub")

	held, err := d.RenewLease(ctx, raw.ID, raw.LeaseToken, now.Add(time.Minute))
	require.NoError(t, err)
	require.True(t, held)
	assert.Equal(t, []string{"UPDATE"}, log.take(), "lease renewal")

	sink := newProgressSink()
	sink.set(RunProgress{Message: "half"})
	r.writeProgress(ctx, raw, runID, sink, now)
	assert.Equal(t, []string{"UPDATE"}, log.take(), "progress write")

	out, err := d.Finalize(ctx, raw, runID, Result{}, nil, now.Add(time.Second))
	require.NoError(t, err)
	require.False(t, out.Superseded)
	assert.Equal(t, both(
		[]string{"BEGIN", "SELECT", "UPDATE", "WITH", "COMMIT"},
		[]string{"BEGIN", "SELECT", "UPDATE", "UPDATE", "INSERT", "COMMIT"},
	), log.take(), "finalize: the stub's start, the fenced update, the run row and its finish entry")

	answered, _ := r.cancelIfJobCancelled(ctx, raw, runID, func(error) {}, false)
	require.True(t, answered)
	assert.Equal(t, []string{"SELECT"}, log.take(), "the heartbeat's state read")

	assert.Equal(t, []string{"default"}, r.claimable(ctx))
	assert.Equal(t, []string{"SELECT"}, log.take(), "the queue-state read")

	_, err = r.pendingCount(ctx)
	require.NoError(t, err)
	assert.Equal(t, []string{"SELECT"}, log.take(), "the pending count")
}
