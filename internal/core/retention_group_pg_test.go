//go:build integration

package core

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetentionKeepsAParentWhoseChildrenAreAwaitedPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			retentionGroupSuite(t, schema.open)
		})
	}
}

// TestRetentionReadsAParentIDOfAnotherTypePostgres proves retention works where
// a host declares jobs.id and jobs.parent_job_id as different types, uuid and
// text, which the schema check accepts and PostgreSQL has no = for.
func TestRetentionReadsAParentIDOfAnotherTypePostgres(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name   string
		open   dbOpener
		parent string
	}{
		{"uuid id, text parent", newPostgresUUIDDB, "text"},
		{"text id, uuid parent", postgresOpener, "uuid"},
		{"text id, parent a domain over a domain over uuid", postgresOpener, "job_ref"},
		{"uuid id, parent a domain over a domain over uuid", newPostgresUUIDDB, "job_ref"},
		{"uuid id, parent a domain over text", newPostgresUUIDDB, "job_name"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			db := tc.open(t)
			mustExec(t, db, `CREATE DOMAIN any_ref AS uuid`)
			mustExec(t, db, `CREATE DOMAIN job_ref AS any_ref`)
			mustExec(t, db, `CREATE DOMAIN job_name AS text`)
			mustExec(t, db, `ALTER TABLE jobs ALTER COLUMN parent_job_id TYPE `+tc.parent+` USING parent_job_id::`+tc.parent)
			f := seedWaitingFamily(t, db, StateAvailable)
			spent := seedWaitingFamily(t, db, StateSucceeded)
			ctx := fixedClockCtx(retentionNow)
			status, err := RetentionStatus(ctx, db, 30*retentionDay, nil)
			require.NoError(t, err)
			assert.EqualValues(t, 1, status[0].Due.N)
			n, err := DeleteFinishedJobs(ctx, db, retentionNow.Add(-30*retentionDay))
			require.NoError(t, err)
			assert.EqualValues(t, 1, n)
			assert.Equal(t, []string{f.parent}, jobIDs(t, db, "batch"), "%s went", spent.parent)
		})
	}
}

// TestRetentionRacesTheLastChildPostgres proves a child that finishes while a
// batch runs still ends its group: the batch read the parent as
// waiting, so it neither locks nor deletes it, and the child, finishing before
// the batch's first delete, finds it.
func TestRetentionRacesTheLastChildPostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	f := seedWaitingFamily(t, db, StateAvailable)
	seedWaitingFamily(t, db, StateSucceeded) // what the batch deletes
	ctx := fixedClockCtx(retentionNow)
	batch := db.session()
	finished := false
	hookStatements(t, batch, stmtHook{before: func(_ context.Context, query string, _ []any) error {
		if sqlVerb(query) != "DELETE" || finished {
			return nil
		}
		finished = true
		// A batch that had locked the parent would hold the cancel up for good.
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return CancelJob(bounded, db, f.child)
	}})
	n, err := DeleteFinishedJobs(ctx, batch, retentionNow.Add(-30*retentionDay))
	require.NoError(t, err)
	require.True(t, finished)
	assert.EqualValues(t, 1, n)
	assert.Equal(t, []string{f.parent}, jobIDs(t, db, "batch"))
	assert.Len(t, jobIDs(t, db, "after.batch"), 1, "the continuation runs")
}

// TestRetentionLocksNoParentPastItsLastDeletePostgres proves a pass with fewer
// jobs left to delete than a page holds does not lock a waiting parent it stops
// short of: that parent's last child finishes while the batch deletes.
func TestRetentionLocksNoParentPastItsLastDeletePostgres(t *testing.T) {
	t.Parallel()
	db := NewPostgresIsolatedDB(t)
	// Pages of two and four deletes: (spent, waiting), (spent, spent), then one
	// delete left for (spent, waiting).
	seedWaitingFamily(t, db, StateSucceeded)
	seedWaitingFamily(t, db, StateAvailable)
	seedWaitingFamily(t, db, StateSucceeded)
	seedWaitingFamily(t, db, StateSucceeded)
	final := seedWaitingFamily(t, db, StateSucceeded)
	past := seedWaitingFamily(t, db, StateAvailable)
	ctx := fixedClockCtx(retentionNow)
	batch := db.session()
	finished := false
	hookStatements(t, batch, stmtHook{before: func(_ context.Context, query string, args []any) error {
		if sqlVerb(query) != "DELETE" || finished || !slices.Contains(args, any(final.parent)) {
			return nil
		}
		finished = true
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return CancelJob(bounded, db, past.child)
	}})
	n, err := DeleteFinishedJobsWithOptions(ctx, batch, retentionNow.Add(-30*retentionDay), RetentionOpts{BatchSize: 2, MaxBatches: 2})
	require.NoError(t, err)
	require.True(t, finished)
	assert.EqualValues(t, 4, n)
	assert.Len(t, jobIDs(t, db, "after.batch"), 1, "the continuation runs")
}

// TestRetentionFindsAWaitingChildByIndexPostgres proves the child lookup is a
// probe of jobs_parent_state for a parent that waits, and never a hash of every
// unfinished job, which PostgreSQL may plan for an EXISTS here.
func TestRetentionFindsAWaitingChildByIndexPostgres(t *testing.T) {
	t.Parallel()
	for _, schema := range postgresIDSchemas() {
		t.Run(schema.name, func(t *testing.T) {
			t.Parallel()
			db := schema.open(t)
			for range 100 { // enough unfinished jobs that a probe by state is no equal of one by parent
				seedWaitingFamily(t, db, StateAvailable)
			}
			mustExec(t, db, `ANALYZE jobs`)
			read := retentionBatchRead(t, db)
			var plan string
			require.NoError(t, inTx(t.Context(), db, func(tx Executor) error {
				if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
					return err
				}
				rows, err := queryStrings(t.Context(), tx, `EXPLAIN `+read.query, read.args...)
				plan = strings.Join(rows, "\n")
				return err
			}))
			assert.Regexp(t, `(?s)SubPlan.*Index (Only )?Scan Backward using jobs_parent_state on jobs child.*Index Cond: \(\(ROW\(parent_job_id, state\) >= `, plan)
			assert.NotContains(t, plan, "hashed")
		})
	}
}
