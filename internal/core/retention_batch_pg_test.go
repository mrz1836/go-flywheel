//go:build integration

package core

import (
	"context"
	"errors"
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
	db := NewPostgresIsolatedDB(t)

	// Rebuild the job tables with uuid keys, the way a host's migration would.
	mustExec(t, db, `DROP TABLE IF EXISTS job_runs, jobs CASCADE`)
	mustExec(t, db, `
		CREATE TABLE jobs (
			id uuid PRIMARY KEY,
			created_at timestamptz NOT NULL, updated_at timestamptz NOT NULL,
			deleted_at timestamptz,
			metadata jsonb NOT NULL DEFAULT '{}', kind text NOT NULL,
			queue text NOT NULL DEFAULT 'default', args jsonb NOT NULL,
			priority int NOT NULL DEFAULT 100, state text NOT NULL DEFAULT 'available',
			attempt int NOT NULL DEFAULT 0, max_attempts int NOT NULL DEFAULT 25,
			timeout_ms int, scheduled_at timestamptz NOT NULL,
			leased_until timestamptz, lease_token text,
			unique_key text, unique_active_key text, parent_job_id uuid,
			executor_class text NOT NULL DEFAULT '', finalized_at timestamptz,
			tags jsonb NOT NULL DEFAULT '[]'
		)`)
	mustExec(t, db, `
		CREATE TABLE job_runs (
			id uuid PRIMARY KEY, job_id uuid NOT NULL, attempt int NOT NULL,
			executor_class text NOT NULL DEFAULT '', executor_id text NOT NULL,
			started_at timestamptz NOT NULL, finished_at timestamptz,
			outcome text NOT NULL, error_class text, error_message text,
			error_payload jsonb, output jsonb, duration_ms int, cost_micros bigint,
			enqueued_children int NOT NULL DEFAULT 0, created_at timestamptz NOT NULL
		)`)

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
