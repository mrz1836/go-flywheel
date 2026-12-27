//go:build integration

package core

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDeleteFinishedJobsPrunesADeepBacklogPostgres is the depth half of the
// retention acceptance.
//
// Before this change the pass built one DELETE binding a parameter per row, and
// PostgreSQL's extended protocol rejects a statement carrying more than 65,535
// of them: measured at HEAD, retention failed outright at 65,536 rows. A first
// prune against a long-lived database is exactly where that ceiling is met, so
// the batching is what makes retention usable rather than merely faster.
func TestDeleteFinishedJobsPrunesADeepBacklogPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)

	const backlog = 200_000
	seedTerminalJobsBulkPG(t, db, backlog, time.Now().UTC().Add(-90*24*time.Hour))

	deleted, err := DeleteFinishedJobsWithOptions(
		context.Background(), db, time.Now(), RetentionOpts{BatchSize: 1000},
	)
	require.NoError(t, err, "a backlog past the 65,535-parameter limit must still prune")
	assert.EqualValues(t, backlog, deleted)

	var jobs, runs int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE deleted_at IS NULL`).Scan(&jobs))
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_runs`).Scan(&runs))
	assert.EqualValues(t, 0, jobs)
	assert.EqualValues(t, 0, runs, "audit rows go with their jobs")
}

// TestDeleteFinishedJobsHonorsAHostCascadePostgres is the one place the
// runs-before-jobs order is observable in data rather than in the statement
// stream.
//
// A host may declare the foreign key the library does not. Under
// ON DELETE CASCADE, deleting a jobs row removes its job_runs rows
// automatically — so the order decides which statement does the work. Deleting
// runs first, as the contract requires, makes the runs delete report the real
// count; reversing it would leave the runs delete matching nothing and let the
// cascade do the work silently, with the reported counts unchanged. That is
// precisely the kind of change that looks harmless in a diff.
func TestDeleteFinishedJobsHonorsAHostCascadePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)

	// The FK a host declares, which the library never does.
	mustExec(t, db, `
		ALTER TABLE job_runs
		ADD CONSTRAINT fk_job_runs_job FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
	`)

	seedTerminalJobsBulkPG(t, db, 5_000, time.Now().UTC().Add(-90*24*time.Hour))

	deleted, err := DeleteFinishedJobsWithOptions(
		context.Background(), db, time.Now(), RetentionOpts{BatchSize: 500},
	)
	require.NoError(t, err, "the delete order must not violate the host's constraint")
	assert.EqualValues(t, 5_000, deleted)

	var jobs, runs int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE deleted_at IS NULL`).Scan(&jobs))
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_runs`).Scan(&runs))
	assert.EqualValues(t, 0, jobs)
	assert.EqualValues(t, 0, runs)
}

// TestDeleteFinishedJobsKeysetCoversEveryRowPostgres guards the cursor against
// the failure mode keyset pagination actually has: a batch boundary that skips
// or repeats a row.
//
// A backlog that is not a whole multiple of the batch size, pruned to
// exhaustion, is where an off-by-one in the cursor shows up — either as
// survivors or as a pass that never terminates.
func TestDeleteFinishedJobsKeysetCoversEveryRowPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)

	const backlog = 4_097 // deliberately not a multiple of the batch size
	seedTerminalJobsBulkPG(t, db, backlog, time.Now().UTC().Add(-90*24*time.Hour))

	deleted, err := DeleteFinishedJobsWithOptions(
		context.Background(), db, time.Now(), RetentionOpts{BatchSize: 512},
	)
	require.NoError(t, err)
	assert.EqualValues(t, backlog, deleted, "no row is skipped and none is counted twice")

	var jobs int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM jobs WHERE deleted_at IS NULL`).Scan(&jobs))
	assert.EqualValues(t, 0, jobs)
}

// TestDeleteFinishedJobsPurgesSoftDeletedTerminalJobsPostgres pins the Unscoped
// half of the contract: retention reclaims storage, so a soft-deleted terminal
// job is purged rather than left behind to orphan its audit rows.
func TestDeleteFinishedJobsPurgesSoftDeletedTerminalJobsPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedTerminalJobsBulkPG(t, db, 10, time.Now().UTC().Add(-90*24*time.Hour))
	softDeleteJob(t, db, "bulk-terminal-0")

	deleted, err := DeleteFinishedJobsWithOptions(
		context.Background(), db, time.Now(), RetentionOpts{BatchSize: 4},
	)
	require.NoError(t, err)
	assert.EqualValues(t, 10, deleted, "a soft-deleted terminal job is purged, not skipped")

	var jobs int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM jobs`).Scan(&jobs))
	assert.EqualValues(t, 0, jobs)
}

// TestDeleteFinishedJobsOnAUUIDKeyedSchemaPostgres is the regression gate for a
// defect the library's own tests structurally could not catch.
//
// Migrate creates jobs.id as text, because it comes from a Go string field. A
// host whose migration tool owns the schema is free to declare it uuid, and one
// does. The keyset cursor used to be seeded with an empty string — a valid text
// value that every id sorts after, and an invalid uuid literal — so the first
// batch failed outright with `invalid input syntax for type uuid: ""` on
// precisely the schemas the library never builds for itself.
//
// It was found by running the runtime against a consumer's freshly migrated
// database rather than by review, which is the argument for doing that at all.
func TestDeleteFinishedJobsOnAUUIDKeyedSchemaPostgres(t *testing.T) {
	t.Parallel()
	db := newPostgresUUIDDB(t)

	finalized := time.Now().UTC().Add(-90 * 24 * time.Hour)
	const backlog = 2_500
	mustExec(t, db, `
		INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority,
		                  state, attempt, max_attempts, scheduled_at, finalized_at,
		                  executor_class, tags)
		SELECT gen_random_uuid(), $1, $2, '{}'::jsonb, 'retention.uuid', 'default', '{}'::jsonb, 100,
		       'succeeded', 1, 25, $3, $4, '', '[]'::jsonb
		FROM generate_series(1, $5)`,
		finalized, finalized, finalized, finalized, backlog)
	mustExec(t, db, `
		INSERT INTO job_runs (id, job_id, attempt, executor_class, executor_id, started_at,
		                      finished_at, outcome, enqueued_children, created_at)
		SELECT gen_random_uuid(), j.id, 1, '', 'exec-1', $1, $2, $3, 0, $4
		FROM jobs j`,
		finalized, finalized, string(OutcomeSuccess), finalized)

	// Several batches, so the cursor is exercised rather than just the first
	// batch's absent predicate.
	deleted, err := DeleteFinishedJobsWithOptions(
		context.Background(), db, time.Now(), RetentionOpts{BatchSize: 250},
	)
	require.NoError(t, err, "a uuid-keyed jobs table must prune like any other")
	assert.EqualValues(t, backlog, deleted)

	var jobs, runs int64
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM jobs`).Scan(&jobs))
	require.NoError(t, db.QueryRow(context.Background(), `SELECT count(*) FROM job_runs`).Scan(&runs))
	assert.EqualValues(t, 0, jobs)
	assert.EqualValues(t, 0, runs, "audit rows go with their jobs on a uuid schema too")
}

// seedTerminalJobsBulkPG writes n succeeded jobs finalized at finalizedAt, plus
// their finished run rows, generated server-side in slices
// (execSeriesInSlicesPG says why not one statement per table).
func seedTerminalJobsBulkPG(t *testing.T, db Executor, n int, finalizedAt time.Time) {
	t.Helper()

	execSeriesInSlicesPG(t, db, `
		INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority,
		                  state, attempt, max_attempts, scheduled_at, finalized_at,
		                  executor_class, tags)
		SELECT 'bulk-terminal-' || g, $1, $2, '{}'::jsonb, 'retention.batch', 'default', '{}'::jsonb, 100,
		       'succeeded', 1, 25, $3, $4, '', '[]'::jsonb
		FROM generate_series($5::int, $6::int) AS g`,
		n, finalizedAt, finalizedAt, finalizedAt, finalizedAt)

	execSeriesInSlicesPG(t, db, `
		INSERT INTO job_runs (id, job_id, attempt, executor_class, executor_id, started_at,
		                      finished_at, outcome, enqueued_children, created_at)
		SELECT 'bulk-trun-' || g, 'bulk-terminal-' || g, 1, 'local', 'exec-1', $1, $2, $3, 0, $4
		FROM generate_series($5::int, $6::int) AS g`,
		n, finalizedAt, finalizedAt, string(OutcomeSuccess), finalizedAt)
}

// TestRetentionLeavesAJobBeingRetriedPostgres proves retention never deletes a
// job an operator is retrying: a forced retry holds the job's row when the batch
// reads its ids and commits before the batch's first delete, the latest moment
// it could. The batch passes over the locked row, finds nothing else, and ends.
func TestRetentionLeavesAJobBeingRetriedPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	old := time.Now().UTC().Add(-90 * 24 * time.Hour)
	seedJob(t, db, jobRow{ID: "retried", Kind: "k", State: string(StateDiscarded), FinalizedAt: &old, ScheduledAt: old})

	retry, err := db.sql.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = retry.Rollback() }()
	require.NoError(t, RetryJobWithOptions(ctx, WrapSQL(retry, WithDialect(DialectPostgres)), "retried", RetryOpts{Force: true}))

	committed := false
	hookStatements(t, db, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if sqlVerb(query) != "DELETE" || committed {
			return nil
		}
		committed = true
		return retry.Commit()
	}})
	deleted, err := DeleteFinishedJobs(ctx, db, time.Now())
	require.NoError(t, err)
	assert.Zero(t, deleted, "the retried job is not retention's")
	if !committed {
		require.NoError(t, retry.Commit())
	}
	assert.Equal(t, string(StateAvailable), jobState(t, db, "retried"), "the retried job is still there to run")
}

// TestRetentionHoldsItsBatchUntilTheDeletePostgres proves the lock and the
// deletes share one transaction: at every delete of the batch, another
// connection still can't take the job's row, so no retry can land between them.
func TestRetentionHoldsItsBatchUntilTheDeletePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	old := time.Now().UTC().Add(-90 * 24 * time.Hour)
	seedTerminalJobs(t, db, 1, old)

	var refused, taken int
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if sqlVerb(query) != "DELETE" {
			return nil
		}
		rows, err := db.sql.QueryContext(ctx, `SELECT id FROM jobs FOR UPDATE NOWAIT`)
		if err == nil {
			for rows.Next() {
				taken++
			}
			err = errors.Join(rows.Err(), rows.Close())
		}
		var coded interface{ SQLState() string }
		if errors.As(err, &coded) && coded.SQLState() == "55P03" {
			refused++
			return nil
		}
		return err
	}})
	deleted, err := DeleteFinishedJobs(ctx, db, time.Now())
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted)
	assert.Zero(t, taken, "no other connection takes the job's row before the batch commits")
	assert.Equal(t, 4, refused, "the finish entries', the lines', the runs' and the job's deletes each run under the lock")
}

// TestRetentionPassesOverALockedJobPostgres proves a batch a locked row makes
// short is not taken for the end of the backlog: the jobs after the locked one go
// in later batches, and a later pass takes it once it is free.
func TestRetentionPassesOverALockedJobPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	ctx := context.Background()
	old := time.Now().UTC().Add(-90 * 24 * time.Hour)
	for _, id := range []string{"a", "b", "c", "d", "e"} {
		seedJob(t, db, jobRow{ID: id, Kind: "k", State: string(StateSucceeded), FinalizedAt: &old, ScheduledAt: old})
	}
	holder, err := db.sql.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = holder.Rollback() }()
	_, err = holder.ExecContext(ctx, `SELECT id FROM jobs WHERE id = 'b' FOR UPDATE`)
	require.NoError(t, err)

	// A pass that waited on the row would wait forever, so bound it.
	bounded, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	deleted, err := DeleteFinishedJobsWithOptions(bounded, db, time.Now(), RetentionOpts{BatchSize: 2})
	require.NoError(t, err)
	assert.EqualValues(t, 4, deleted, "every job but the locked one goes")
	require.NoError(t, holder.Rollback())
	deleted, err = DeleteFinishedJobs(ctx, db, time.Now())
	require.NoError(t, err)
	assert.EqualValues(t, 1, deleted, "the next pass takes it")
}

// TestRetentionIsNotCompiledPostgres proves the reads that ask of each job whether it is
// still needed run without PostgreSQL's JIT, which costs more than all of a page does, in
// the transactions the runtime begins itself. A caller's transaction keeps its setting.
func TestRetentionIsNotCompiledPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedPlainJobs(t, db, 20, "succeeded", "NULL")
	mustExec(t, db, `UPDATE jobs SET finalized_at = scheduled_at`)
	// jitAt is what jit is set to when each statement of a call on ex asks.
	var asked []string
	hookStatements(t, db, stmtHook{before: func(ctx context.Context, query string, _ []any) error {
		if !strings.Contains(query, "AS follower") {
			return nil
		}
		var jit string
		if err := stmtConn(ctx).QueryRow(ctx, `SELECT current_setting('jit')`).Scan(&jit); err != nil {
			return err
		}
		asked = append(asked, jit)
		return nil
	}})
	calls := map[string]func(ex Executor) error{
		"a pass": func(ex Executor) error {
			ctx, cutoff := finishedLongAgo()
			_, err := DeleteFinishedJobsWithOptions(ctx, ex, cutoff, RetentionOpts{BatchSize: 5, MaxBatches: 2})
			return err
		},
		"the status": func(ex Executor) error {
			_, err := RetentionStatus(t.Context(), ex, time.Minute, []RetentionRule{{Kind: "plain", MaxAge: time.Hour}})
			return err
		},
	}
	setting := func(ex Executor) string {
		var jit string
		require.NoError(t, ex.QueryRow(t.Context(), `SELECT current_setting('jit')`).Scan(&jit))
		return jit
	}
	require.Equal(t, "on", setting(db))
	for name, call := range calls {
		asked = nil
		require.NoError(t, call(db), name)
		assert.Equal(t, []string{"off", "off"}, asked, name)
		assert.Equal(t, "on", setting(db), "%s leaves the connection as it was", name)

		tx := beginTx(t, db)
		asked = nil
		require.NoError(t, call(tx), name)
		assert.Equal(t, []string{"on", "on"}, asked, name)
		assert.Equal(t, "on", setting(tx), name)
		require.NoError(t, tx.Rollback(t.Context()))
	}
}

// TestNeededIsAskedAFewHundredAtATimePostgres proves a delete asks whether its jobs are
// still needed in statements small enough that PostgreSQL compiles none, however many jobs
// a batch holds.
func TestNeededIsAskedAFewHundredAtATimePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	seedPlainJobs(t, db, 2*neededChunk+1, "succeeded", "NULL")
	for _, dry := range []bool{true, false} {
		log := logBinds(t, db)
		res, err := BulkJobs(t.Context(), db, BulkSpec{
			Action: BulkDelete, Query: JobQuery{Kinds: []string{"plain"}}, BatchSize: 5000, DryRun: dry,
		})
		require.NoError(t, err)
		assert.EqualValues(t, 2*neededChunk+1, res.Changed)
		asked := 0
		for _, s := range log.take() {
			if strings.Contains(s.query, "AS follower") {
				asked++
				assert.LessOrEqual(t, len(s.args), neededChunk)
			}
		}
		assert.Equal(t, 3, asked, "dry run %v", dry)
	}
}
