package core

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// healthAnchor is the fixed clock instant the queue-health and failures tests
// seed and sample against, so past/future scheduled_at and the lag are exact.
//
//nolint:gochecknoglobals // shared deterministic test anchor
var healthAnchor = time.Date(2026, 6, 22, 12, 0, 0, 0, time.UTC)

// seedDiscarded seeds a terminal discarded job finalized at finalizedAt.
func seedDiscarded(t *testing.T, db Executor, id string, finalizedAt time.Time, attempt int) {
	t.Helper()
	seedJob(t, db, jobRow{
		ID: id, Kind: "k", Queue: "default", State: string(StateDiscarded),
		Attempt: attempt, ScheduledAt: finalizedAt, FinalizedAt: new(finalizedAt),
		CreatedAt: finalizedAt, UpdatedAt: finalizedAt,
	})
}

// seedRunErr seeds a failed job_runs row carrying an error class and message.
func seedRunErr(t *testing.T, db Executor, id, jobID string, attempt int, class ErrorClass, msg string) {
	t.Helper()
	c := string(class)
	m := msg
	seedRun(t, db, jobRunRow{
		ID: id, JobID: jobID, Attempt: attempt, ExecutorID: "h",
		StartedAt: healthAnchor, Outcome: string(OutcomeError),
		ErrorClass: &c, ErrorMessage: &m, CreatedAt: healthAnchor,
	})
}

// assertQueueHealthSnapshot seeds a known mix of jobs across states with past and
// future scheduled_at and asserts every QueueHealth field — counts, ready,
// in-flight, scheduled-ahead, and the oldest-ready lag — plus that a soft-deleted
// job is excluded from all of them. Shared by the SQLite and Postgres suites so
// both dialects prove the gauge.
func assertQueueHealthSnapshot(t *testing.T, db Executor) {
	t.Helper()
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	// Ready: claimable and due. qh-ready-old is the oldest, so it sets the lag.
	seedJob(t, db, jobRow{ID: "qh-ready-old", Kind: "k", State: string(StateAvailable), ScheduledAt: now.Add(-10 * time.Minute)})
	seedJob(t, db, jobRow{ID: "qh-ready-new", Kind: "k", State: string(StateRetryable), ScheduledAt: now.Add(-1 * time.Minute)})
	// Scheduled ahead: claimable but not yet due.
	seedJob(t, db, jobRow{ID: "qh-ahead", Kind: "k", State: string(StateScheduled), ScheduledAt: now.Add(30 * time.Minute)})
	// In flight: running.
	seedJob(t, db, jobRow{ID: "qh-running", Kind: "k", State: string(StateRunning), ScheduledAt: now.Add(-5 * time.Minute)})
	// Terminal: cancelled and discarded are counted in CountsByState only, and
	// succeeded is not counted at all.
	seedJob(t, db, jobRow{ID: "qh-done", Kind: "k", State: string(StateSucceeded), ScheduledAt: now.Add(-time.Hour)})
	seedJob(t, db, jobRow{ID: "qh-discarded", Kind: "k", State: string(StateDiscarded), ScheduledAt: now.Add(-time.Hour)})
	// Soft-deleted but otherwise the oldest ready job: must be excluded everywhere.
	seedJob(t, db, jobRow{ID: "qh-deleted", Kind: "k", State: string(StateAvailable), ScheduledAt: now.Add(-2 * time.Hour)})
	softDeleteJob(t, db, "qh-deleted")

	qh, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)

	assert.EqualValues(t, 2, qh.Ready, "two claimable-and-due jobs are ready")
	assert.EqualValues(t, 1, qh.InFlight, "one running job is in flight")
	assert.EqualValues(t, 1, qh.ScheduledAhead, "one claimable job is not yet due")
	assert.Equal(t, 10*time.Minute, qh.OldestReadyAge, "lag is now minus the oldest ready scheduled_at")
	assert.True(t, qh.SampledAt.Equal(now), "the snapshot is stamped with the context clock")

	assert.EqualValues(t, 1, qh.CountsByState[string(StateAvailable)])
	assert.EqualValues(t, 1, qh.CountsByState[string(StateRetryable)])
	assert.EqualValues(t, 1, qh.CountsByState[string(StateScheduled)])
	assert.EqualValues(t, 1, qh.CountsByState[string(StateRunning)])
	assert.NotContains(t, qh.CountsByState, string(StateSucceeded), "succeeded jobs are not counted")
	assert.EqualValues(t, 1, qh.CountsByState[string(StateDiscarded)])

	var total int64
	for _, n := range qh.CountsByState {
		total += n
	}
	assert.EqualValues(t, 5, total, "the soft-deleted and succeeded jobs are excluded from the counts")
}

// assertQueueHealthEmpty asserts the zero-value snapshot of an empty queue.
func assertQueueHealthEmpty(t *testing.T, db Executor) {
	t.Helper()
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))

	qh, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	assert.Empty(t, qh.CountsByState, "no states present on an empty queue")
	assert.Zero(t, qh.Ready)
	assert.Zero(t, qh.InFlight)
	assert.Zero(t, qh.ScheduledAhead)
	assert.Zero(t, qh.OldestReadyAge, "no ready jobs means zero lag, not a negative age")
	assert.True(t, qh.SampledAt.Equal(now))
}

// assertRecentFailures seeds discarded and non-discarded jobs with runs and
// asserts RecentFailures returns only the in-window discarded jobs, newest first,
// each carrying the error from its final attempt, with the limit honored. Shared
// by the SQLite and Postgres suites.
func assertRecentFailures(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	now := healthAnchor

	// d1: discarded 1h ago over two attempts; the second (permanent) ended it.
	seedDiscarded(t, db, "d1", now.Add(-time.Hour), 2)
	seedRunErr(t, db, "d1-r1", "d1", 1, ErrorTransient, "boom transient")
	seedRunErr(t, db, "d1-r2", "d1", 2, ErrorPermanent, "boom final")
	// d2: discarded 30m ago on its first attempt.
	seedDiscarded(t, db, "d2", now.Add(-30*time.Minute), 1)
	seedRunErr(t, db, "d2-r1", "d2", 1, ErrorPermanent, "kaboom")
	// d3: discarded 48h ago — outside the 24h window.
	seedDiscarded(t, db, "d3", now.Add(-48*time.Hour), 1)
	seedRunErr(t, db, "d3-r1", "d3", 1, ErrorPermanent, "stale")
	// s1: succeeded — never a failure.
	seedJob(t, db, jobRow{ID: "s1", Kind: "k", State: string(StateSucceeded), ScheduledAt: now, FinalizedAt: new(now.Add(-10 * time.Minute))})

	since := now.Add(-24 * time.Hour)
	fails, err := RecentFailures(ctx, db, RecentFailuresParams{Since: since, Limit: 50})
	require.NoError(t, err)
	require.Len(t, fails, 2, "only the two in-window discarded jobs are returned")

	// Newest finalized first: d2 (30m ago) then d1 (1h ago).
	assert.Equal(t, "d2", fails[0].JobID)
	assert.Equal(t, "default", fails[0].Queue)
	assert.Equal(t, string(ErrorPermanent), fails[0].ErrorClass)
	assert.Equal(t, "kaboom", fails[0].ErrorMessage)
	assert.Equal(t, 1, fails[0].Attempt)
	assert.True(t, fails[0].FinalizedAt.Equal(now.Add(-30*time.Minute)))

	assert.Equal(t, "d1", fails[1].JobID)
	assert.Equal(t, string(ErrorPermanent), fails[1].ErrorClass, "the final attempt's class wins over the earlier transient one")
	assert.Equal(t, "boom final", fails[1].ErrorMessage)
	assert.Equal(t, 2, fails[1].Attempt, "the attempt number is the final recorded attempt")

	limited, err := RecentFailures(ctx, db, RecentFailuresParams{Since: since, Limit: 1})
	require.NoError(t, err)
	require.Len(t, limited, 1, "the limit caps the page")
	assert.Equal(t, "d2", limited[0].JobID, "the newest failure is kept under the limit")
}

// seedQueueHealthOnTwoQueues seeds jobs in every state on two queues, mail and
// bulk. bulk holds two of each live job to mail's one, and the older ready job,
// so a sample that read the other queue too would show it in every figure.
func seedQueueHealthOnTwoQueues(t *testing.T, db Executor, now time.Time) {
	t.Helper()
	seed := func(id, queue string, state JobState, scheduledAt time.Time) {
		seedJob(t, db, jobRow{ID: id, Kind: "k", Queue: queue, State: string(state), ScheduledAt: scheduledAt})
	}

	seed("mail-ready", "mail", StateAvailable, now.Add(-time.Minute))
	seed("mail-retry", "mail", StateRetryable, now.Add(-30*time.Second))
	seed("mail-ahead", "mail", StateScheduled, now.Add(10*time.Minute))
	seed("mail-running", "mail", StateRunning, now.Add(-2*time.Minute))
	seed("mail-paused", "mail", StatePaused, now.Add(-time.Minute))
	seed("mail-cancelled", "mail", StateCancelled, now.Add(-time.Hour))
	seed("mail-discarded", "mail", StateDiscarded, now.Add(-time.Hour))
	seed("mail-done", "mail", StateSucceeded, now.Add(-time.Hour))

	seed("bulk-ready-1", "bulk", StateAvailable, now.Add(-20*time.Minute))
	seed("bulk-ready-2", "bulk", StateAvailable, now.Add(-5*time.Minute))
	seed("bulk-retry-1", "bulk", StateRetryable, now.Add(-3*time.Minute))
	seed("bulk-retry-2", "bulk", StateRetryable, now.Add(-3*time.Minute))
	seed("bulk-ahead-1", "bulk", StateScheduled, now.Add(time.Hour))
	seed("bulk-ahead-2", "bulk", StateScheduled, now.Add(time.Hour))
	seed("bulk-running-1", "bulk", StateRunning, now.Add(-2*time.Minute))
	seed("bulk-running-2", "bulk", StateRunning, now.Add(-2*time.Minute))
	seed("bulk-paused-1", "bulk", StatePaused, now.Add(-time.Minute))
	seed("bulk-paused-2", "bulk", StatePaused, now.Add(-time.Minute))
	seed("bulk-cancelled-1", "bulk", StateCancelled, now.Add(-time.Hour))
	seed("bulk-cancelled-2", "bulk", StateCancelled, now.Add(-time.Hour))
	seed("bulk-discarded-1", "bulk", StateDiscarded, now.Add(-time.Hour))
	seed("bulk-discarded-2", "bulk", StateDiscarded, now.Add(-time.Hour))
	seed("bulk-done", "bulk", StateSucceeded, now.Add(-time.Hour))
}

// liveStateCounts is the CountsByState a sample reports for a queue holding n
// jobs in each state it counts.
func liveStateCounts(n int64) map[string]int64 {
	out := map[string]int64{}
	for _, s := range queueHealthStates() {
		out[s] = n
	}
	return out
}

// assertQueueHealthCountsOnlyThoseQueues seeds two queues and asserts that a
// sample scoped to one counts only that queue's jobs in every figure, and that
// a sample naming both reads what the unscoped sample reads. Shared by the
// SQLite and Postgres suites.
func assertQueueHealthCountsOnlyThoseQueues(t *testing.T, db Executor) {
	t.Helper()
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
	seedQueueHealthOnTwoQueues(t, db, now)

	mail, err := SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{Queues: []string{"mail"}})
	require.NoError(t, err)
	assert.Equal(t, liveStateCounts(1), mail.CountsByState, "one of each live job is mail's")
	assert.EqualValues(t, 2, mail.Ready, "mail's available and retryable jobs are ready")
	assert.EqualValues(t, 1, mail.InFlight)
	assert.EqualValues(t, 1, mail.ScheduledAhead)
	assert.Equal(t, time.Minute, mail.OldestReadyAge, "the lag is mail's oldest ready job, not bulk's")
	assert.True(t, mail.SampledAt.Equal(now))

	bulk, err := SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{Queues: []string{"bulk"}})
	require.NoError(t, err)
	assert.Equal(t, liveStateCounts(2), bulk.CountsByState)
	assert.EqualValues(t, 4, bulk.Ready)
	assert.EqualValues(t, 2, bulk.InFlight)
	assert.EqualValues(t, 2, bulk.ScheduledAhead)
	assert.Equal(t, 20*time.Minute, bulk.OldestReadyAge)

	whole, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	both, err := SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{Queues: []string{"mail", "bulk"}})
	require.NoError(t, err)
	assert.Equal(t, liveStateCounts(3), both.CountsByState)
	assert.Equal(t, whole, both, "a sample naming every queue reads what the unscoped sample reads")
}

// assertQueueHealthIgnoresAnotherQueuesOldestReadyJob asserts that the lag of a
// scoped sample is its own queue's oldest ready job, however long another
// queue's has waited. Shared by the SQLite and Postgres suites.
func assertQueueHealthIgnoresAnotherQueuesOldestReadyJob(t *testing.T, db Executor) {
	t.Helper()
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
	seedJob(t, db, jobRow{ID: "bulk-old", Kind: "k", Queue: "bulk", State: string(StateAvailable), ScheduledAt: now.Add(-10 * time.Minute)})
	seedJob(t, db, jobRow{ID: "mail-new", Kind: "k", Queue: "mail", State: string(StateAvailable), ScheduledAt: now.Add(-time.Second)})

	whole, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	require.Equal(t, 10*time.Minute, whole.OldestReadyAge, "unscoped, bulk's job sets the lag")

	mail, err := SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{Queues: []string{"mail"}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, mail.Ready)
	assert.Equal(t, time.Second, mail.OldestReadyAge, "scoped to mail, the lag is mail's own")
}

func TestSampleQueueHealthWithQueuesCountsOnlyThoseQueues(t *testing.T) {
	t.Parallel()
	assertQueueHealthCountsOnlyThoseQueues(t, newDB(t))
}

func TestSampleQueueHealthWithQueuesIgnoresAnotherQueuesOldestReadyJob(t *testing.T) {
	t.Parallel()
	assertQueueHealthIgnoresAnotherQueuesOldestReadyJob(t, newDB(t))
}

func TestSampleQueueHealthWithNoQueuesMatchesSampleQueueHealth(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := clockCtx(context.Background(), clock.NewFixedClock(healthAnchor))
	seedQueueHealthOnTwoQueues(t, db, healthAnchor)

	whole, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	for name, opts := range map[string]QueueHealthOpts{
		"zero options":  {},
		"an empty list": {Queues: []string{}},
	} {
		got, err := SampleQueueHealthWithOptions(ctx, db, opts)
		require.NoError(t, err, name)
		assert.Equal(t, whole, got, "%s reads every queue", name)
	}
}

func TestSampleQueueHealthRefusesAnEmptyQueueName(t *testing.T) {
	t.Parallel()
	// A closed database fails any read, so a refusal that names the field
	// proves the options were checked before anything was read.
	db := newDB(t)
	require.NoError(t, db.sql.Close())

	_, err := SampleQueueHealthWithOptions(context.Background(), db, QueueHealthOpts{Queues: []string{"mail", ""}})
	require.ErrorIs(t, err, ErrValidation)
	var ve *ValidationError
	require.ErrorAs(t, err, &ve, "the refusal is a *ValidationError, not a failed read")
	assert.Equal(t, "queues", ve.Field)
}

func TestSampleQueueHealthSnapshotSQLite(t *testing.T) {
	t.Parallel()
	assertQueueHealthSnapshot(t, newDB(t))
}

func TestSampleQueueHealthEmptySQLite(t *testing.T) {
	t.Parallel()
	assertQueueHealthEmpty(t, newDB(t))
}

func TestRecentFailuresSQLite(t *testing.T) {
	t.Parallel()
	assertRecentFailures(t, newDB(t))
}

func TestRecentFailuresJobWithoutRunsHasEmptyError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	// A discarded job with no job_runs row (e.g. a hand-cancelled-to-discarded
	// edge) falls back to the job's own attempt and carries no error fields.
	seedDiscarded(t, db, "no-runs", healthAnchor.Add(-time.Minute), 3)

	fails, err := RecentFailures(ctx, db, RecentFailuresParams{Since: healthAnchor.Add(-time.Hour), Limit: 10})
	require.NoError(t, err)
	require.Len(t, fails, 1)
	assert.Equal(t, "no-runs", fails[0].JobID)
	assert.Equal(t, 3, fails[0].Attempt, "the job's own attempt is used when no run exists")
	assert.Empty(t, fails[0].ErrorClass)
	assert.Empty(t, fails[0].ErrorMessage)
}

func TestRecentFailuresZeroSinceHasNoLowerBound(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	// Two discarded jobs far apart in time; a zero Since returns both.
	seedDiscarded(t, db, "ancient", healthAnchor.Add(-365*24*time.Hour), 1)
	seedDiscarded(t, db, "recent", healthAnchor.Add(-time.Minute), 1)

	fails, err := RecentFailures(ctx, db, RecentFailuresParams{Limit: 10})
	require.NoError(t, err)
	require.Len(t, fails, 2, "a zero Since applies no lower bound")
	assert.Equal(t, "recent", fails[0].JobID, "still newest finalized first")
	assert.Equal(t, "ancient", fails[1].JobID)
}

func TestRecentFailuresEmptyReturnsEmptySlice(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	fails, err := RecentFailures(context.Background(), db, RecentFailuresParams{Since: healthAnchor})
	require.NoError(t, err)
	assert.NotNil(t, fails, "an empty result is a non-nil empty slice")
	assert.Empty(t, fails)
}

func TestRecentFailuresExcludesSoftDeleted(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	seedDiscarded(t, db, "soft", healthAnchor.Add(-time.Minute), 1)
	softDeleteJob(t, db, "soft")

	fails, err := RecentFailures(context.Background(), db, RecentFailuresParams{Since: healthAnchor.Add(-time.Hour)})
	require.NoError(t, err)
	assert.Empty(t, fails, "a soft-deleted discarded job is excluded")
}

func TestSampleQueueHealthJustDueJobHasZeroLag(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
	// A job whose scheduled_at is exactly now is ready, but its lag is zero — it
	// just became claimable, it has not fallen behind.
	seedJob(t, db, jobRow{ID: "just-due", Kind: "k", State: string(StateAvailable), ScheduledAt: now})

	qh, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, 1, qh.Ready, "a job due exactly now is ready")
	assert.Zero(t, qh.OldestReadyAge, "a just-due job contributes zero lag, not a negative age")
}

// TestSampleQueueHealthLastReadyJobClaimedMidSample proves a sample whose only
// ready job is claimed after it was counted reports no lag, not the age of the
// zero time.
func TestSampleQueueHealthLastReadyJobClaimedMidSample(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	now := healthAnchor
	ctx := clockCtx(context.Background(), clock.NewFixedClock(now))
	seedJob(t, db, jobRow{ID: "claimed", Kind: "k", State: string(StateAvailable), ScheduledAt: now.Add(-time.Minute)})
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if !strings.HasPrefix(normalizeSQL(query), "SELECT scheduled_at FROM jobs") {
			return nil
		}
		_, err := stmtConn(ctx).Exec(ctx, `UPDATE jobs SET state = 'running' WHERE id = 'claimed'`)
		return err
	}})

	qh, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	require.EqualValues(t, 1, qh.Ready, "the job was ready when it was counted")
	assert.Zero(t, qh.OldestReadyAge, "no job is left to wait")
}

func TestSampleQueueHealthErrorsOnClosedDB(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.NoError(t, db.sql.Close())

	_, err := SampleQueueHealth(context.Background(), db)
	require.Error(t, err, "a broken database surfaces as an error, not a partial snapshot")
}

func TestRecentFailuresErrorsOnClosedDB(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	require.NoError(t, db.sql.Close())

	_, err := RecentFailures(context.Background(), db, RecentFailuresParams{})
	require.Error(t, err)
}

func TestSampleQueueHealthSurfacesReadyQueryError(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	// jobs_ready covers scheduled_at, and SQLite refuses to drop a column an index
	// still references — so the index goes first. Needed since the fixture gained
	// the full production schema; before that, jobs_ready did not exist here.
	mustExec(t, db, "DROP INDEX jobs_ready")
	// Drop scheduled_at so the by-state count still succeeds but the ready query —
	// which filters on scheduled_at — errors, proving a mid-snapshot query failure
	// is surfaced rather than yielding a half-built gauge.
	mustExec(t, db, "ALTER TABLE jobs DROP COLUMN scheduled_at")

	_, err := SampleQueueHealth(context.Background(), db)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ready", "the failing query is named in the error")
}
