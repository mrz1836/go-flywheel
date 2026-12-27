package core

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove that the reads which find a job's followers by its id go to
// jobs_source, with no statistics, with old ones and with new ones. The PostgreSQL mirror is
// source_query_pg_test.go.

// sourceStatistics is when those statistics are gathered. Those of a table that was one job
// and its followers alone are left out: with them a planner takes the job's followers to be
// most of any later table, and a read of them, like one of a parent's children, scans it
// once.
func sourceStatistics() []string { return []string{statsNever, statsQuiet, statsLive} }

// sourceReads seeds a table in which one job has eight followers among tens of thousands of
// jobs, with statistics gathered at the moment when says, lists, counts and selects them, and
// returns the statements that look for them, with their values.
func sourceReads(t *testing.T, db *testDB, when, analyze string) []boundStatement {
	t.Helper()
	ctx := t.Context()
	var charge string
	followed := func() {
		charge = insertFollowed(t, db, "charge", after(EndAny), after(EndAny), after(EndAny), after(EndAny))
		for range 2 {
			require.NoError(t, CancelJob(ctx, db, charge))
			require.NoError(t, RetryJobWithOptions(ctx, db, charge, RetryOpts{Force: true}))
		}
		require.Len(t, followersOf(t, db, charge), 8)
	}
	seedPlainJobs(t, db, 20_000, "succeeded", pastParentID(db))
	if when == statsQuiet {
		mustExec(t, db, analyze)
	}
	followed()
	if when == statsLive {
		mustExec(t, db, analyze)
	}
	seedPlainJobs(t, db, 20_000, "available", "NULL")

	log := logBinds(t, db)
	q := JobQuery{SourceJobID: charge}
	page, err := QueryJobs(ctx, db, q)
	require.NoError(t, err)
	require.Len(t, page.Items, 8)
	n, err := CountJobs(ctx, db, q)
	require.NoError(t, err)
	require.EqualValues(t, 8, n.N)
	oldest := q
	oldest.Sort, oldest.Limit = JobSortOldest, 2
	page, err = QueryJobs(ctx, db, oldest)
	require.NoError(t, err)
	oldest.Cursor = page.NextCursor
	_, err = QueryJobs(ctx, db, oldest)
	require.NoError(t, err)
	res, err := BulkJobs(ctx, db, BulkSpec{Action: BulkPause, Query: q, BatchSize: 3})
	require.NoError(t, err)
	require.EqualValues(t, 8, res.Changed)
	tree, err := JobTree(ctx, db, charge, JobTreeParams{})
	require.NoError(t, err)
	require.Equal(t, 9, tree.Nodes)
	_, err = JobTree(ctx, db, charge, JobTreeParams{MaxNodes: 3})
	require.NoError(t, err)
	var reads []boundStatement
	for _, s := range log.take() {
		bySource := strings.Contains(s.query, "source_job_id = ") || strings.Contains(s.query, "source_job_id IN ")
		byID := strings.Contains(s.query, "jobs.id IN (") // a bulk batch, read again under its lock
		if strings.HasPrefix(s.query, "SELECT") && bySource && !byID {
			reads = append(reads, s)
		}
	}
	return reads
}

func TestWhatFollowedAJobIsFoundByIndex(t *testing.T) {
	t.Parallel()
	for _, when := range sourceStatistics() {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			reads := sourceReads(t, db, when, `ANALYZE`)
			require.GreaterOrEqual(t, len(reads), 12)
			for _, read := range reads {
				plan := sqlitePlan(t, db, read.query, read.args...)
				assert.Contains(t, plan, "jobs_source (source_job_id=?", read.query)
				assert.NotContains(t, plan, "SCAN jobs", read.query)
			}
		})
	}
}
