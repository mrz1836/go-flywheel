//go:build integration && unix

package apitest

import (
	"context"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/internal/crashtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newElectPostgres returns an executor on a fresh, migrated schema, with a job
// on electQueue, and the DSN the children share it by.
func newElectPostgres(t *testing.T) (flywheel.Executor, string) {
	t.Helper()
	db, dsn := newCrashPostgres(t)
	require.NoError(t, flywheel.Migrate(t.Context(), db))
	seedElectQueue(t, db)
	return db, dsn
}

// TestTwoSchedulersActOncePostgres runs two Scheduler processes on one
// PostgreSQL schema: one leads and does the work, the other stands by.
func TestTwoSchedulersActOncePostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	require.NoError(t, flywheel.Migrate(t.Context(), db))
	twoSchedulersActOnce(t, db, dsn)
}

// TestKilledLeaderIsReplacedWithinOneLeasePostgres SIGKILLs the leader: the
// standby takes the lease once it has run out, within a lease and a poll, under
// a fence one higher, and the schedule's fires go on with no gap longer than
// that and one tick.
func TestKilledLeaderIsReplacedWithinOneLeasePostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newElectPostgres(t)
	a := startElector(t, dsn)
	waitUntilLeads(t, db, a, crashStartTimeout)
	b := startElector(t, dsn)
	waitForFires(t, db, countFires(t, db)+2)
	before, ok := readElectLease(t, db)
	require.True(t, ok)

	a.Kill(t)
	killed := time.Now()
	waitUntilLeads(t, db, b, 30*time.Second)
	took := time.Since(killed)
	assert.LessOrEqual(t, took, electLease+electRenew+electSlack, "the standby took over within a lease and a poll")
	after, ok := readElectLease(t, db)
	require.True(t, ok)
	assert.Equal(t, before.Fence+1, after.Fence, "the fence grows by one with the change of holder")
	assert.NotEqual(t, before.Holder, after.Holder)

	waitForFires(t, db, countFires(t, db)+3)
	assert.LessOrEqual(t, longestFireGap(t, db), electLease+electRenew+electTick+electSlack,
		"the fires go on with no gap longer than the takeover and a tick")
	assert.Zero(t, countDuplicateBuckets(t, db), "one job per bucket")
}

// TestPausedLeaderStandsDownPostgres freezes the leader with SIGSTOP for longer
// than its lease: the standby takes over. When the old leader wakes, it stands
// down and says why, and no COMMIT it sends from then on succeeds: not a
// sample's, a retention pass's, a sweep's or a fire's history's. Which reason it
// gives is a race: the timer of its own deadline, a renewal, and a pass's fence
// check are all due as it wakes, and the first to get there ends the term. Each
// has an exact test in the core, on a clock of its own. A COMMIT it sent before it
// froze may land, ahead of the takeover, which waits for it. The queue is still
// sampled once per interval, and each bucket still holds one job.
func TestPausedLeaderStandsDownPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newElectPostgres(t)
	a := startElector(t, dsn)
	waitUntilLeads(t, db, a, crashStartTimeout)
	b := startElector(t, dsn)
	waitForFires(t, db, countFires(t, db)+2)
	before, ok := readElectLease(t, db)
	require.True(t, ok)

	a.Pause(t)
	// Once the lease has run out, and, if the leader froze inside a transaction,
	// once the server has ended that session.
	waitUntilLeads(t, db, b, 60*time.Second)
	after, ok := readElectLease(t, db)
	require.True(t, ok)
	assert.Equal(t, before.Fence+1, after.Fence)

	offA := len(a.Output())
	samples0, fires0 := countSamples(t, db), countFires(t, db)
	a.Resume(t)
	require.Eventually(t, func() bool {
		woke := a.Output()[offA:]
		return strings.Contains(woke, "jobs: scheduler leader stood down at its deadline") ||
			strings.Contains(woke, "jobs: scheduler leadership lost to another holder") ||
			strings.Contains(woke, "jobs: scheduler leader fence check failed; standing down")
	}, 30*time.Second, 20*time.Millisecond, "the old leader never said that it stood down\n%s", outputSince{a, offA})
	waitForFires(t, db, fires0+5)

	assert.Empty(t, commitsSentSince(a, offA),
		"no COMMIT the old leader sends once it wakes succeeds\n%s", a.Output()[offA:])
	samples, fires := countSamples(t, db)-samples0, countFires(t, db)-fires0
	assert.LessOrEqual(t, samples, fires+2, "one sample per interval: %d samples over %d fires", samples, fires)
	assert.Zero(t, countDuplicateBuckets(t, db), "one job per bucket")
	assert.True(t, leads(t, db, b), "the standby keeps the lease")
}

// TestLeaderResignsOnShutdownPostgres stops the leader with SIGTERM: it resigns
// as it shuts down, so the standby takes over at its next poll instead of
// waiting out the lease, which here outlasts the test.
func TestLeaderResignsOnShutdownPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newElectPostgres(t)
	in := crashtest.Input{"dsn": dsn, "lease": soleLease.String()}
	a := startElectorWith(t, in)
	waitUntilLeads(t, db, a, crashStartTimeout)
	b := startElectorWith(t, in)
	waitForFires(t, db, countFires(t, db)+2)
	before, ok := readElectLease(t, db)
	require.True(t, ok)

	require.NoError(t, a.Stop(t, 30*time.Second))
	waitUntilLeads(t, db, b, electHung)
	assert.Contains(t, a.Output(), "jobs: scheduler leadership resigned")
	after, ok := readElectLease(t, db)
	require.True(t, ok)
	assert.Equal(t, before.Fence+1, after.Fence)
}

// TestSoleSchedulerLeadsAtOnceAfterACrashPostgres runs the restart on
// PostgreSQL.
func TestSoleSchedulerLeadsAtOnceAfterACrashPostgres(t *testing.T) {
	t.Parallel()
	db, dsn := newCrashPostgres(t)
	require.NoError(t, flywheel.Migrate(t.Context(), db))
	soleSchedulerRestartsAfterACrash(t, db, dsn)
}

// longestFireGap returns the longest time between two consecutive inserts of
// the schedule's jobs, by the database's clock.
func longestFireGap(t *testing.T, db flywheel.Executor) time.Duration {
	t.Helper()
	rows, err := db.Query(context.Background(),
		`SELECT created_at FROM jobs WHERE kind = $1 AND deleted_at IS NULL ORDER BY created_at`, electKind)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var (
		longest time.Duration
		prev    time.Time
	)
	for rows.Next() {
		var at time.Time
		require.NoError(t, rows.Scan(&at))
		if !prev.IsZero() {
			longest = max(longest, at.Sub(prev))
		}
		prev = at
	}
	require.NoError(t, rows.Err())
	return longest
}
