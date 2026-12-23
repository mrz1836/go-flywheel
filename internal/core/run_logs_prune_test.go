package core

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runLogsPruneSuite proves a job's captured lines leave with its runs, through
// the database open returns: retention and PurgeJob each remove one of two
// finished jobs, and that job's lines are gone while the other's remain; a
// soft delete, single or bulk, keeps them. With hostKey it first declares the foreign key a host may
// add from the lines to their runs, with no cascade, so a delete that removed
// the runs before their lines would be refused.
func runLogsPruneSuite(t *testing.T, open func(t *testing.T) (*testDB, Driver), hostKey bool) {
	t.Helper()

	// seed runs two jobs that each log two lines, and returns the database and
	// the jobs' ids.
	seed := func(t *testing.T) (db *testDB, gone, kept string) {
		t.Helper()
		db, d := open(t)
		if hostKey {
			mustExec(t, db, `ALTER TABLE job_run_logs
				ADD CONSTRAINT fk_job_run_logs_run FOREIGN KEY (run_id) REFERENCES job_runs(id)`)
		}
		ctx := context.Background()
		var err error
		gone, err = Insert(ctx, NewClient(db), runLogArgs{V: "gone"}, InsertOpts{})
		require.NoError(t, err)
		kept, err = Insert(ctx, NewClient(db), runLogArgs{V: "kept"}, InsertOpts{})
		require.NoError(t, err)
		require.NoError(t, runLogRunner(t, db, d, logging(func(l *slog.Logger) {
			l.Info("one")
			l.Warn("two")
		}), nil).RunUntilIdle(ctx))
		require.EqualValues(t, 2, runLogCount(t, db, gone))
		require.EqualValues(t, 2, runLogCount(t, db, kept))
		return db, gone, kept
	}
	assertPruned := func(t *testing.T, db Executor, gone, kept string) {
		t.Helper()
		var jobs int64
		require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE id = $1`, gone).Scan(&jobs))
		assert.Zero(t, jobs, "the job is deleted")
		assert.Zero(t, runLogCount(t, db, gone), "and its lines with it")
		assert.EqualValues(t, 2, runLogCount(t, db, kept), "the other job keeps its lines")
	}

	t.Run("retention", func(t *testing.T) {
		t.Parallel()
		db, gone, kept := seed(t)
		now := time.Now()
		mustExec(t, db, `UPDATE jobs SET finalized_at = $1, updated_at = $2 WHERE id = $3 AND deleted_at IS NULL`,
			now.Add(-40*24*time.Hour), time.Now(), gone)
		n, err := DeleteFinishedJobs(context.Background(), db, now.Add(-30*24*time.Hour))
		require.NoError(t, err)
		assert.EqualValues(t, 1, n)
		assertPruned(t, db, gone, kept)
	})

	t.Run("PurgeJob", func(t *testing.T) {
		t.Parallel()
		db, gone, kept := seed(t)
		require.NoError(t, PurgeJob(context.Background(), db, gone))
		assertPruned(t, db, gone, kept)
	})

	t.Run("a soft delete keeps them", func(t *testing.T) {
		t.Parallel()
		db, gone, kept := seed(t)
		_, err := BulkJobs(context.Background(), db, BulkSpec{IDs: []string{gone}, Action: BulkDelete})
		require.NoError(t, err)
		require.NoError(t, DeleteJob(context.Background(), db, kept))
		assert.EqualValues(t, 2, runLogCount(t, db, gone))
		assert.EqualValues(t, 2, runLogCount(t, db, kept))
	})
}

// runLogCount counts the captured lines of jobID's runs.
func runLogCount(t *testing.T, db Executor, jobID string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_run_logs WHERE job_id = $1`, jobID).Scan(&n))
	return n
}

// TestRunLogsArePrunedWithTheirRuns runs the prune suite on SQLite.
func TestRunLogsArePrunedWithTheirRuns(t *testing.T) {
	t.Parallel()
	runLogsPruneSuite(t, func(t *testing.T) (*testDB, Driver) {
		t.Helper()
		db := newDB(t)
		return db, mustSQLiteDriver(t, db)
	}, false)
}
