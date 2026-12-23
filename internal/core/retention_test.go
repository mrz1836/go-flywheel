package core

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// jobExists reports whether a jobs row with id is physically present (raw table,
// so a hard delete reads as absent and a soft delete as present).
func jobExists(t *testing.T, db Executor, id string) bool {
	t.Helper()
	return countRows(t, db, "jobs WHERE id = $1", id) > 0
}

// seedFinished seeds a terminal job finalized at finalizedAt, plus one run row.
func seedFinished(t *testing.T, db Executor, id string, state JobState, finalizedAt time.Time) {
	t.Helper()
	fin := finalizedAt
	seedJob(t, db, jobRow{
		ID: id, Kind: "k", State: string(state), FinalizedAt: &fin,
		CreatedAt: finalizedAt, UpdatedAt: finalizedAt, ScheduledAt: finalizedAt,
	})
	seedRun(t, db, jobRunRow{
		ID: "run-" + id, JobID: id, Attempt: 1, ExecutorID: "h",
		StartedAt: finalizedAt, Outcome: string(OutcomeSuccess), CreatedAt: finalizedAt,
	})
}

func TestDeleteFinishedJobsDeletesOnlyOldTerminalJobsAndRuns(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	old := now.Add(-30 * 24 * time.Hour)
	recent := now.Add(-time.Hour)
	cutoff := now.Add(-14 * 24 * time.Hour)

	seedFinished(t, db, "old-done", StateSucceeded, old)
	seedFinished(t, db, "old-cancelled", StateCancelled, old)
	seedFinished(t, db, "new-done", StateSucceeded, recent)

	// An old but still-active job (no finalized_at) must never be pruned.
	seedJob(t, db, jobRow{
		ID: "old-active", Kind: "k", State: string(StateRunning),
		CreatedAt: old, UpdatedAt: old, ScheduledAt: old,
	})
	seedRun(t, db, jobRunRow{
		ID: "run-old-active", JobID: "old-active", Attempt: 1, ExecutorID: "h",
		StartedAt: old, Outcome: string(OutcomeStarted), CreatedAt: old,
	})

	seedJob(t, db, jobRow{
		ID: "old-pending", Kind: "k", State: string(StateAvailable),
		CreatedAt: old, UpdatedAt: old, ScheduledAt: old,
	})

	deleted, err := DeleteFinishedJobs(ctx, db, cutoff)
	require.NoError(t, err)
	assert.EqualValues(t, 2, deleted, "only the two old terminal jobs are deleted")

	assert.False(t, jobExists(t, db, "old-done"))
	assert.False(t, jobExists(t, db, "old-cancelled"))
	assert.True(t, jobExists(t, db, "new-done"), "a recent terminal job is kept")
	assert.True(t, jobExists(t, db, "old-active"), "an old non-terminal job is kept")
	assert.Equal(t, string(StateAvailable), jobState(t, db, "old-pending"), "an old job never claimed is untouched")

	assert.EqualValues(t, 0, runCount(t, db, "old-done"), "the old terminal job's runs are deleted")
	assert.EqualValues(t, 1, runCount(t, db, "new-done"), "the recent job's runs are kept")
	assert.EqualValues(t, 1, runCount(t, db, "old-active"), "the active job's runs are kept")
}

func TestSchedulerPruneRetentionDeletesOldTerminalJobs(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	seedFinished(t, db, "old-done", StateSucceeded, now.Add(-30*24*time.Hour))
	seedFinished(t, db, "new-done", StateSucceeded, now.Add(-time.Hour))

	sched := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db), RetentionMaxAge: 14 * 24 * time.Hour,
	})
	deleted, err := sched.PruneRetention(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	assert.False(t, jobExists(t, db, "old-done"))
	assert.True(t, jobExists(t, db, "new-done"))
}

func TestSchedulerPruneRetentionDisabledIsNoOp(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	seedFinished(t, db, "old-done", StateSucceeded, now.Add(-30*24*time.Hour))

	sched := newScheduler(t, db) // no RetentionMaxAge => disabled
	deleted, err := sched.PruneRetention(ctx)
	require.NoError(t, err)
	assert.Zero(t, deleted, "retention disabled deletes nothing")
	assert.True(t, jobExists(t, db, "old-done"))
}

func TestSchedulerRunFiresRetentionOnCadence(t *testing.T) {
	t.Parallel()
	db := newWALFileDB(t) // file-backed WAL so the Run goroutine and the poll don't deadlock
	now := time.Now().UTC().Truncate(time.Second)

	seedFinished(t, db, "old-done", StateSucceeded, now.Add(-30*24*time.Hour))

	sched := newSchedulerCfg(t, SchedulerConfig{
		DB: db, Client: NewClient(db),
		TickInterval:      time.Hour, // keep the periodic and lease sweeps quiet
		SweepInterval:     time.Hour,
		RetentionMaxAge:   14 * 24 * time.Hour,
		RetentionInterval: 10 * time.Millisecond,
	})
	ctx, cancel := context.WithCancel(clockCtx(context.Background(), clock.NewFixedClock(now)))
	defer cancel()
	go func() { _ = sched.Run(ctx) }()

	require.Eventually(t, func() bool {
		return !jobExists(t, db, "old-done")
	}, 3*time.Second, 10*time.Millisecond, "the retention ticker prunes the old terminal job on cadence")
}

// --- pruneOnce: the scheduler activity around PruneRetention -----------------

// TestPruneOnceLogsAndSuppresses drives the three arms of pruneOnce: a failed
// pass is logged as a maintenance error, a pass that deletes nothing stays quiet,
// and a pass that ends on its batch ceiling logs both the deletion and the
// ceiling note so an operator can tell a working knob from one falling behind.
func TestPruneOnceLogsAndSuppresses(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC().Truncate(time.Second)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	t.Run("a failed pass is logged as a maintenance error", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		sched := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), RetentionMaxAge: 14 * 24 * time.Hour})
		h := &captureHandler{}
		sched.logger = slog.New(h)
		closeDB(t, db)

		sched.pruneOnce(ctx)
		assert.True(t, h.has("jobs: retention sweep failed"), "a real prune failure is surfaced")
	})

	t.Run("a pass that deletes nothing stays quiet", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		sched := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), RetentionMaxAge: 14 * 24 * time.Hour})
		h := &captureHandler{}
		sched.logger = slog.New(h)
		seedFinished(t, db, "recent", StateSucceeded, now.Add(-time.Hour)) // inside the window

		sched.pruneOnce(ctx)
		assert.False(t, h.has("jobs: retention sweep pruned finished jobs"), "a zero-delete pass logs nothing")
	})

	t.Run("a pass that ends on its ceiling says so", func(t *testing.T) {
		t.Parallel()
		db := newDB(t)
		sched := newSchedulerCfg(t, SchedulerConfig{
			DB: db, Client: NewClient(db), RetentionMaxAge: 14 * 24 * time.Hour,
			RetentionBatchSize: 1, RetentionMaxBatches: 1,
		})
		h := &captureHandler{}
		sched.logger = slog.New(h)
		seedFinished(t, db, "old", StateSucceeded, now.Add(-30*24*time.Hour))

		sched.pruneOnce(ctx)
		assert.True(t, h.has("jobs: retention sweep pruned finished jobs"), "the deletion is logged")
		assert.True(t, h.has("jobs: retention sweep stopped on its batch ceiling"),
			"reaching MaxBatches*BatchSize is reported as a ceiling stop")
	})
}
