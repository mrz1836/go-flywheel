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
// count of deleted jobs: each statement reads idx_jobs_deleted_at and never the
// primary key, with few jobs deleted and with the oldest third deleted. The
// second is where the planner is wrong about a page: it takes the deleted jobs
// to be spread over the ids, so a walk from the newest looks short, and reads
// every live job to reach them.
func TestDeletedJobsReachTheirIndexPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			db := s.open(t)
			const jobs = 4_000
			mustExec(t, db, `INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority, state,
					attempt, max_attempts, scheduled_at, executor_class, tags, finalized_at)
				SELECT CAST(lpad(to_hex(g), 8, '0') || '-0000-7000-8000-000000000000' AS `+idType(t, db)+`), now(), now(),
					'{}', 'plan.k', 'q', '{}', 100, 'succeeded', 1, 25, now(), '', '[]', now()
				FROM generate_series(1, $1) AS g`, jobs)
			mustExec(t, db, `ANALYZE job_runs`)
			for _, d := range []struct {
				name string
				last int
			}{{"few", 12}, {"the oldest third", jobs / 3}} {
				mustExec(t, db, fmt.Sprintf(`UPDATE jobs SET deleted_at = now()
					WHERE deleted_at IS NULL AND id IN (SELECT id FROM jobs ORDER BY id LIMIT %d)`, d.last))
				mustExec(t, db, `ANALYZE jobs`)
				for _, stmt := range captureSQL(t, db, readDeletedJobs(t)) {
					plan := forcedIndexPlan(t, db, stmt)
					assert.Contains(t, plan, "idx_jobs_deleted_at", "%s deleted:\n%s", d.name, stmt)
					assert.NotContains(t, plan, "jobs_pkey", "%s deleted:\n%s", d.name, stmt)
				}
			}
		})
	}
}

// idType is the SQL type of db's jobs.id: text or uuid.
func idType(t *testing.T, db Executor) string {
	t.Helper()
	var typ string
	require.NoError(t, db.QueryRow(context.Background(), `SELECT pg_typeof(id)::text FROM jobs
		RIGHT JOIN (SELECT 1) AS one ON true LIMIT 1`).Scan(&typ))
	return typ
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
			err := stubOfACancelledJob(context.Background(), db, raw, runID)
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
						require.NoError(t, stubOfACancelledJob(ctx, db, raw, runID))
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

// stubOfACancelledJob writes the run stub of an attempt whose job was cancelled
// since. The claim's fence would refuse it now, so it names no claim.
func stubOfACancelledJob(ctx context.Context, db Executor, raw RawJob, runID string) error {
	raw.LeaseToken = ""
	return NewPostgresDriver(db).InsertRunStub(ctx, runID, raw, time.Now(), "", "w")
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

// TestPurgeInsideAFinalizeSupersedesItPostgres purges the job after its
// attempt's finalize has read the run and before it reads the job's routing for
// a barrier, the one read of the job row the finalize makes outside its fence.
func TestPurgeInsideAFinalizeSupersedesItPostgres(t *testing.T) {
	t.Parallel()
	for _, s := range postgresIDSchemas() {
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			db := s.open(t)
			raw := RawJob{
				ID: seedCtl(t, db, ctlJob{state: StateCancelled, attempt: 1}), Attempt: 1, MaxAttempts: 3,
				Kind: "ctl.leaf", Queue: "ctl-q", LeaseToken: ids.NewID(),
			}
			runID := ids.NewID()
			require.NoError(t, stubOfACancelledJob(ctx, db, raw, runID))
			attempt := db.session()
			purged := false
			hookStatements(t, attempt, stmtHook{before: func(_ context.Context, query string, _ []any) error {
				if query != barrierRoutingSQL {
					return nil
				}
				purged = true
				return PurgeJob(ctlCtx(), db, raw.ID)
			}})
			out, err := NewPostgresDriver(attempt).Finalize(ctx, raw, runID, Result{
				FollowUps: []FollowUp{{Kind: "lost.child", Parent: true}}, Barrier: &Barrier{Kind: "lost.after"},
			}, nil, time.Now())
			require.NoError(t, err)
			require.True(t, purged)
			assert.True(t, out.Superseded)
			assert.Empty(t, out.State)
			assertNothingLeftOf(t, db, raw.ID, runID)
		})
	}
}
