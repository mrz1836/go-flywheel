//go:build integration

package core

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// progressHOTWrites is how many progress writes the HOT test waits for: fifty
// heartbeats' worth, enough versions of one row to fill its page more than
// once, so the test also covers the pruning that makes room for the next.
const progressHOTWrites = 50

// progressHOTHeartbeat is the HOT test's heartbeat interval. On PostgreSQL each
// lease renewal must finish within nine tenths of the interval, and progress is
// written only after a renewal that did. progressHeartbeat's 20ms leaves 18ms,
// which a loaded machine (the integration suite under -race) can miss on every
// tick for as long as the test waits; a tenth of a second leaves 90ms.
const progressHOTHeartbeat = 100 * time.Millisecond

// TestProgressWritesKeepTheRunUpdateHOTPostgres proves the heartbeat's progress
// write stays a heap-only update on PostgreSQL: no index covers the columns it
// sets, so across fifty writes, and the finalize after them, every job_runs
// update in the test's schema is HOT, except where a full page forced the row
// onto a new one.
//
// A HOT update needs room on the row's page, which pruning the row's dead
// versions makes, and an open snapshot anywhere in the database holds pruning
// back. The test does not run in parallel, so no other test in its package
// holds one, but go test ./... runs the other packages' tests against the same
// database at the same time. While pruning is held back, the row's versions fill
// its page and the next one moves to a new page, an update that cannot be HOT.
// So the test allows as many non-HOT updates as the versions it wrote can fill
// pages (pageFills), and no more: an index on a column the heartbeat or the
// finalize writes would make every one of them non-HOT.
func TestProgressWritesKeepTheRunUpdateHOTPostgres(t *testing.T) {
	db := NewPostgresIsolatedDB(t)
	writes := countProgressWrites(t, db)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	release := make(chan struct{})
	w := &progressWorker{work: func(_ context.Context, job *Job[progressArgs]) (Result, error) {
		for i := int64(1); ; i++ {
			job.SetProgress(RunProgress{Message: "copying", Counters: map[string]int64{"rows": i}})
			select {
			case <-release:
				return Result{}, nil
			case <-time.After(time.Millisecond):
			}
		}
	}}
	_, err := Insert(ctx, NewClient(db), progressArgs{}, InsertOpts{})
	require.NoError(t, err)
	wait := drainInBackground(t, ctx, progressRunnerEvery(t, db, NewPostgresDriver(db), w, progressHOTHeartbeat))

	require.Eventually(t, func() bool { return writes.Load() >= progressHOTWrites },
		60*time.Second, 10*time.Millisecond, "the heartbeat writes the changing progress")
	close(release)
	wait()

	// The finalize is the one other update of the run. The statistics reach
	// pg_stat_user_tables a little after each backend goes idle, so poll until
	// they count every update the test made.
	want := writes.Load() + 1
	var upd, hot int64
	require.Eventually(t, func() bool {
		upd, hot = runUpdateStats(t, db)
		return upd >= want
	}, 15*time.Second, 100*time.Millisecond, "the statistics count every update")
	fills := pageFills(t, db, upd)
	t.Logf("job_runs: %d updates, %d of them HOT; the versions fill at most %d pages", upd, hot, fills)
	assert.LessOrEqual(t, upd-hot, fills, "every job_runs update is HOT but those a full page moved")
}

// pageFills returns how many pages n versions of the test's one job_runs row
// fill: the row's size on a page, with its line pointer, over a page's room
// after its header, rounded up. That is the most of n updates that can lose HOT
// for want of room. The row's latest version stands in for all of them, since
// the earlier ones carried less.
func pageFills(t *testing.T, db Executor, n int64) int64 {
	t.Helper()
	const pageHeader, linePointer = 24, 4
	var row struct{ Block, Tuple int64 }
	require.NoError(t, db.QueryRow(context.Background(), `SELECT current_setting('block_size')::bigint AS block, `+
		`pg_column_size(r.*) AS tuple FROM job_runs r`).Scan(&row.Block, &row.Tuple))
	perPage := (row.Block - pageHeader) / (row.Tuple + linePointer)
	return (n + perPage - 1) / perPage
}

// runUpdateStats reads the test schema's job_runs update counts.
func runUpdateStats(t *testing.T, db Executor) (updates, hotUpdates int64) {
	t.Helper()
	var row struct {
		Upd int64
		Hot int64
	}
	require.NoError(t, db.QueryRow(context.Background(), `SELECT n_tup_upd AS upd, n_tup_hot_upd AS hot FROM pg_stat_user_tables `+
		`WHERE schemaname = current_schema() AND relname = 'job_runs'`).Scan(&row.Upd, &row.Hot))
	return row.Upd, row.Hot
}
