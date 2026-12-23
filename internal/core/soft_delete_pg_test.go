//go:build integration

package core

import (
	"context"
	"testing"
	"time"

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
