//go:build integration

package core

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestSoftDeletePostgres runs the suite of a deleted job's life on PostgreSQL,
// with text and with uuid ids.
func TestSoftDeletePostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			softDeleteSuite(t, s.open)
		})
	}
}

// TestDeletedJobsReachTheirIndexPostgres is the plan gate of the list and the
// count of deleted jobs: with one job in five hundred deleted, each statement
// reads idx_jobs_deleted_at.
func TestDeletedJobsReachTheirIndexPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedQueryShapesPG(t, db, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), 5_000)
	mustExec(t, db, `UPDATE jobs SET deleted_at = now() WHERE state = 'succeeded' AND right(id, 2) = '1b'
		AND deleted_at IS NULL`)
	mustExec(t, db, `ANALYZE jobs; ANALYZE job_runs`)
	for _, stmt := range captureSQL(t, db, readDeletedJobs(t)) {
		assert.Contains(t, forcedIndexPlan(t, db, stmt), "idx_jobs_deleted_at", "statement:\n%s", stmt)
	}
}

// TestRestoreRacingTheLastChildFiresTheBarrierPostgres runs a restore of a
// barrier's parent against the finish of its last child, in both orders. Neither
// sees what the other has not committed, so the second must wait for the first:
// if both went ahead, the child would find its parent deleted, the restore would
// find the child pending, and the continuation would never be enqueued.
func TestRestoreRacingTheLastChildFiresTheBarrierPostgres(t *testing.T) {
	t.Parallel()
	restore := func(db Executor, parent, _ string) error { return RestoreJob(ctlCtx(), db, parent) }
	finish := func(db Executor, _, child string) error { return CancelJob(ctlCtx(), db, child) }
	for _, c := range []struct {
		name          string
		first, second func(db Executor, parent, child string) error
	}{
		{"the restore first", restore, finish},
		{"the child first", finish, restore},
	} {
		for _, s := range postgresIDSchemas() {
			t.Run(c.name+", "+s.name, func(t *testing.T) {
				t.Parallel()
				db := s.open(t)
				parent, kids := seedBarrierParent(t, db, 1)
				require.NoError(t, DeleteJob(ctlCtx(), db, parent))

				tx, err := db.Begin(context.Background())
				require.NoError(t, err)
				defer func() { _ = tx.Rollback(context.Background()) }()
				require.NoError(t, c.first(tx, parent, kids[0]))
				done := make(chan error, 1)
				go func() { done <- c.second(db, parent, kids[0]) }()
				awaitBlockedBy(t, db, backendPID(t, tx), "the second waits on the parent's row")
				require.NoError(t, tx.Commit(context.Background()))
				require.NoError(t, <-done)
				assert.EqualValues(t, 1, countJobsOfKind(t, db, "ctl.after"), "the continuation is enqueued once")
			})
		}
	}
}

// TestPurgeRacingAnAttemptsWritesPostgres runs a purge of a cancelled job
// against each write its still-running attempt makes, in both orders. The
// second waits for the first, so a write that lands is deleted and one that
// comes after finds nothing to write to; either way nothing of the job is left.
func TestPurgeRacingAnAttemptsWritesPostgres(t *testing.T) {
	t.Parallel()
	const line = "ssn 123-45-6789"
	purge := func(db Executor, raw RawJob, _ string) error { return PurgeJob(ctlCtx(), db, raw.ID) }
	writes := []struct {
		name  string
		stub  bool // whether the run row is written before the race
		write func(db Executor, raw RawJob, runID string) error
	}{
		{"log lines", true, func(db Executor, raw RawJob, runID string) error {
			return writeRunLogRows(context.Background(), db, []jobRunLogRow{
				{RunID: runID, Seq: 1, JobID: raw.ID, LoggedAt: ctlNow, Message: line},
				{RunID: runID, Seq: 2, JobID: raw.ID, LoggedAt: ctlNow, Message: line},
			})
		}},
		{"the finalize", true, func(db Executor, raw RawJob, runID string) error {
			_, err := NewPostgresDriver(db).Finalize(context.Background(), raw, runID, Result{Output: line}, nil, time.Now())
			return err
		}},
		{"the run row", false, func(db Executor, raw RawJob, runID string) error {
			err := NewPostgresDriver(db).InsertRunStub(context.Background(), runID, raw, time.Now(), "", "w")
			if errors.Is(err, ErrClaimLost) {
				return nil
			}
			return err
		}},
	}
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := s.open(t)
			for _, w := range writes {
				for _, purgeFirst := range []bool{false, true} {
					name := fmt.Sprintf("%s, purge first %t", w.name, purgeFirst)
					raw := RawJob{
						ID: seedCtl(t, db, ctlJob{state: StateCancelled, attempt: 1}), Attempt: 1, MaxAttempts: 3,
						Kind: "ctl.leaf", Queue: "ctl-q", LeaseToken: ids.NewID(),
					}
					runID := ids.NewID()
					if w.stub {
						require.NoError(t, NewPostgresDriver(db).InsertRunStub(ctx, runID, raw, time.Now(), "", "w"))
					}
					first, second := w.write, purge
					if purgeFirst {
						first, second = purge, w.write
					}
					tx, err := db.Begin(ctx)
					require.NoError(t, err)
					defer func() { _ = tx.Rollback(ctx) }()
					pid := backendPID(t, tx)
					require.NoError(t, first(tx, raw, runID), name)
					done := make(chan error, 1)
					go func() { done <- second(db, raw, runID) }()
					// A finalize after the purge's deletes reads the run row they have not
					// committed, and finds it gone at its own update.
					assert.True(t, blockedBy(t, db, pid, done), "%s: the second waits for the first", name)
					require.NoError(t, tx.Commit(ctx))
					require.NoError(t, <-done, name)
					assertNothingLeftOf(t, db, raw.ID, runID)
				}
			}
		})
	}
}

// blockedBy waits until a backend waits on the transaction of the backend pid,
// and reports true, or until done has a result, which it puts back, and
// reports false.
func blockedBy(t *testing.T, db Executor, pid int64, done chan error) bool {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		select {
		case err := <-done:
			done <- err
			return false
		case <-time.After(2 * time.Millisecond):
		}
		var waiting int64
		require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM pg_locks waiter
			JOIN pg_locks holder ON holder.locktype = 'transactionid' AND holder.transactionid = waiter.transactionid
			WHERE waiter.locktype = 'transactionid' AND NOT waiter.granted AND holder.granted AND holder.pid = $1`,
			pid).Scan(&waiting))
		if waiting > 0 {
			return true
		}
	}
	return false
}
