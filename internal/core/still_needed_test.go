package core

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove that what a continuation needs is kept: the jobs of a group
// whose end something follows, until it has ended, and what an unfinished job follows,
// until that one has finished. The PostgreSQL mirror, with the races, is
// still_needed_pg_test.go.

// declaredGroup runs a parent that enqueues n children on the default queue, whose end next
// follows, and returns its id. What follows inherits the parent's queue, "followed".
func declaredGroup(t *testing.T, db Executor, n int, next Continuation) string {
	t.Helper()
	parent := insertFollowed(t, db, "batch")
	raw := endFollowed(t, db, Result{FollowUps: childFollowUps("leaf", n), OnChildrenEnd: []Continuation{next}}, nil)
	require.Equal(t, parent, raw.ID)
	return parent
}

// liveChildren are the ids of parent's children that wait to be claimed.
func liveChildren(t *testing.T, db Executor, parent string) []string {
	t.Helper()
	return queryStringList(t, db, `SELECT id FROM jobs WHERE parent_job_id = $1 AND state = 'available' ORDER BY id`, parent)
}

// finishedLongAgo is the context and the cutoff of a retention pass to which every
// finished job is old.
func finishedLongAgo() (context.Context, time.Time) {
	later := time.Now().Add(time.Hour)
	return fixedClockCtx(later), later.Add(-time.Minute)
}

// prune runs a retention pass to which every finished job is old, checks that
// RetentionStatus announced as many, and returns how many it deleted.
func prune(t *testing.T, db Executor, opts RetentionOpts) int64 {
	t.Helper()
	ctx, cutoff := finishedLongAgo()
	status, err := RetentionStatus(ctx, db, time.Minute, nil)
	require.NoError(t, err)
	n, err := DeleteFinishedJobsWithOptions(ctx, db, cutoff, opts)
	require.NoError(t, err)
	assert.Equal(t, status[0].Due.N, n, "what is due is what a pass deletes")
	return n
}

// assertKept checks that nothing removes the finished jobs in ids, and that each refusal
// is what a caller can act on and leaves no trace.
func assertKept(t *testing.T, db Executor, ids ...string) {
	t.Helper()
	ctx := t.Context()
	prune(t, db, RetentionOpts{})
	for _, id := range ids {
		before, history := loadJob(t, db, id), len(auditRows(t, db, id))
		runs := countRows(t, db, "job_runs WHERE job_id = $1", id)
		assert.Equal(t, ErrStillNeeded, DeleteJob(ctx, db, id), "the refusal is returned as it is")
		assert.Equal(t, ErrStillNeeded, PurgeJob(ctx, db, id), "the refusal is returned as it is")
		for _, dry := range []bool{true, false} {
			bulk, err := BulkJobs(ctx, db, BulkSpec{Action: BulkDelete, IDs: []string{id}, DryRun: dry})
			require.NoError(t, err)
			assert.Zero(t, bulk.Changed)
			assert.Equal(t, map[BulkSkipReason]int64{BulkSkipStillNeeded: 1}, bulk.Skipped)
			assert.EqualValues(t, 1, bulk.Matched)
		}
		assert.Equal(t, before, loadJob(t, db, id))
		assert.Len(t, auditRows(t, db, id), history)
		assert.Equal(t, runs, countRows(t, db, "job_runs WHERE job_id = $1", id))
	}
}

// assertRemovable checks that each of the finished jobs in ids can be deleted, alone and in
// bulk, and purged, and purges it.
func assertRemovable(t *testing.T, db Executor, ids ...string) {
	t.Helper()
	ctx := t.Context()
	for _, id := range ids {
		require.NoError(t, DeleteJob(ctx, db, id))
		require.NoError(t, RestoreJob(ctx, db, id))
		for _, dry := range []bool{true, false} {
			bulk, err := BulkJobs(ctx, db, BulkSpec{Action: BulkDelete, IDs: []string{id}, DryRun: dry})
			require.NoError(t, err)
			assert.EqualValues(t, 1, bulk.Changed)
			assert.Empty(t, bulk.Skipped)
		}
		require.NoError(t, RestoreJob(ctx, db, id))
		require.NoError(t, PurgeJob(ctx, db, id))
	}
}

// assertAllRemovable checks that the finished jobs in ids, which are all the finished ones,
// can go either way: purged one by one on one copy of the scene, pruned on the other.
func assertAllRemovable(t *testing.T, db Executor, pruned bool, ids ...string) {
	t.Helper()
	if !pruned {
		assertRemovable(t, db, ids...)
		return
	}
	assert.EqualValues(t, len(ids), prune(t, db, RetentionOpts{}))
	for _, id := range ids {
		_, err := findJobIncludingDeleted(t.Context(), db, id)
		require.Error(t, err, "%s is gone", id)
	}
}

// eitherWay runs scene twice, to end in a purge of what it frees and in a retention pass.
func eitherWay(t *testing.T, name string, scene func(t *testing.T, pruned bool)) {
	t.Helper()
	for _, pruned := range []bool{false, true} {
		t.Run(name+map[bool]string{false: "/purged", true: "/pruned"}[pruned], func(t *testing.T) {
			t.Parallel()
			scene(t, pruned)
		})
	}
}

func TestNeededJobsStay(t *testing.T) {
	t.Parallel()
	neededJobsSuite(t, sqliteOpener)
}

// neededJobsSuite builds what a continuation needs and checks that every way to remove a
// job leaves it, and takes it once it is needed no longer.
func neededJobsSuite(t *testing.T, open dbOpener) {
	t.Helper()

	eitherWay(t, "a group, until what follows its end has finished", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx, d := t.Context(), driverForTest(t, db)
		parent := declaredGroup(t, db, 3, after(EndAny))
		failed := claimOne(t, d, ctx)
		finalizeJob(t, d, ctx, failed, Result{}, permanentErr())
		running := claimOne(t, d, ctx)
		waits := liveChildren(t, db, parent)[0]

		assertKept(t, db, parent, failed.ID)
		assert.Equal(t, ErrJobRunning, DeleteJob(ctx, db, running.ID), "the state is refused first")
		assert.Equal(t, ErrJobNotTerminal, PurgeJob(ctx, db, waits), "the state is refused first")
		bulk, err := BulkJobs(ctx, db, BulkSpec{Action: BulkDelete, Query: JobQuery{ParentJobID: parent}})
		require.NoError(t, err)
		assert.Zero(t, bulk.Changed)
		assert.Equal(t, map[BulkSkipReason]int64{BulkSkipStillNeeded: 1, BulkSkipRunning: 1, BulkSkipNotTerminal: 1}, bulk.Skipped)

		finalizeJob(t, d, ctx, running, Result{}, nil)
		assertKept(t, db, parent, failed.ID, running.ID)
		require.NoError(t, CancelJob(ctx, db, waits))
		group := []string{parent, failed.ID, running.ID, waits}

		// The group has ended, and its continuation goes through every live state.
		joins := followersOf(t, db, parent)
		require.Len(t, joins, 1)
		assertKept(t, db, group...)
		require.NoError(t, PauseJob(ctx, db, joins[0].ID))
		assertKept(t, db, group...)
		require.NoError(t, ResumeJob(ctx, db, joins[0].ID))
		require.NoError(t, RescheduleJob(ctx, db, joins[0].ID, time.Now().Add(-time.Second)))
		join := claimOneFrom(t, d, ctx, "followed")
		require.Equal(t, joins[0].ID, join.ID)
		assertKept(t, db, group...)
		finalizeJob(t, d, ctx, join, Result{Snooze: new(time.Hour)}, nil)
		assertKept(t, db, group...)
		require.NoError(t, CancelJob(ctx, db, join.ID))
		assertAllRemovable(t, db, pruned, append(group, join.ID)...)
	})

	eitherWay(t, "a group whose end nothing follows", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx, d := t.Context(), driverForTest(t, db)
		parent := declaredGroup(t, db, 2, after(EndSuccess))
		failed := claimOne(t, d, ctx)
		finalizeJob(t, d, ctx, failed, Result{}, permanentErr())
		assertKept(t, db, parent, failed.ID) // without the failure the end would be a success
		last := claimOne(t, d, ctx)
		finalizeJob(t, d, ctx, last, Result{}, nil)
		require.Empty(t, followersOf(t, db, parent))
		assertAllRemovable(t, db, pruned, parent, failed.ID, last.ID)
	})

	eitherWay(t, "a parent that is retried while a child is live", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx, d := t.Context(), driverForTest(t, db)
		parent := declaredGroup(t, db, 2, after(EndAny))
		failed := claimOne(t, d, ctx)
		finalizeJob(t, d, ctx, failed, Result{}, permanentErr())
		require.NoError(t, RetryJobWithOptions(ctx, db, parent, RetryOpts{Force: true}))
		assertKept(t, db, failed.ID)
		last := liveChildren(t, db, parent)[0]
		require.NoError(t, CancelJob(ctx, db, last))
		assertKept(t, db, failed.ID, last) // the parent is live itself, and still has its list
		require.NoError(t, CancelJob(ctx, db, parent))
		join := followersOf(t, db, parent)
		require.Len(t, join, 1)
		assertKept(t, db, parent, failed.ID, last)
		require.NoError(t, CancelJob(ctx, db, join[0].ID))
		assertAllRemovable(t, db, pruned, parent, failed.ID, last, join[0].ID)
	})

	eitherWay(t, "a job, until its undo has finished", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx := t.Context()
		charge := insertFollowed(t, db, "charge", Continuation{On: EndFailure, Kind: "refund"})
		endFollowed(t, db, Result{}, permanentErr())
		refund := followersOf(t, db, charge)
		require.Len(t, refund, 1)
		assertKept(t, db, charge)
		require.NoError(t, CancelJob(ctx, db, refund[0].ID))
		assertAllRemovable(t, db, pruned, charge, refund[0].ID)
	})

	eitherWay(t, "the children of a job that is followed itself", func(t *testing.T, pruned bool) {
		db := open(t)
		ctx, d := t.Context(), driverForTest(t, db)
		parent := insertFollowed(t, db, "batch", after(EndAny))
		endFollowed(t, db, Result{FollowUps: childFollowUps("leaf", 1)}, nil)
		child := liveChildren(t, db, parent)[0]
		require.NoError(t, CancelJob(ctx, db, child))
		follower := followersOf(t, db, parent)
		require.Len(t, follower, 1)
		assertKept(t, db, parent, child)
		finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "followed"), Result{}, nil)
		assertAllRemovable(t, db, pruned, parent, child, follower[0].ID)
	})

	t.Run("what nothing needs", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx, d := t.Context(), driverForTest(t, db)
		running := insertFollowed(t, db, "batch")
		claimOneFrom(t, d, ctx, "followed")
		early, err := Enqueue(ctx, NewClient(db), "leaf", []byte(`{}`), InsertOpts{Parent: &running})
		require.NoError(t, err)
		require.NoError(t, CancelJob(ctx, db, early))
		assertRemovable(t, db, early) // its parent has declared nothing

		parent := declaredGroup(t, db, 2, after(EndAny))
		gone := claimOne(t, d, ctx)
		finalizeJob(t, d, ctx, gone, Result{}, permanentErr())
		softDeleteJob(t, db, gone.ID)
		require.NoError(t, PurgeJob(ctx, db, gone.ID), "a child that is deleted is not part of the group")
		child := liveChildren(t, db, parent)[0]
		grandchild, err := Enqueue(ctx, NewClient(db), "leaf", []byte(`{}`), InsertOpts{Parent: &child, Queue: "deep"})
		require.NoError(t, err)
		require.NoError(t, CancelJob(ctx, db, grandchild))
		assertRemovable(t, db, grandchild) // the group is its parent's, not its own

		other := insertFollowed(t, db, "charge", after(EndAny))
		endFollowed(t, db, Result{}, nil)
		require.NoError(t, PauseJob(ctx, db, followersOf(t, db, other)[0].ID))
		charge := insertFollowed(t, db, "charge", after(EndAny))
		endFollowed(t, db, Result{}, nil)
		softDeleteJob(t, db, followersOf(t, db, charge)[0].ID)
		assertRemovable(t, db, charge) // a deleted follower never runs
		assertKept(t, db, other)
	})

	t.Run("a deleted job is still followed, and a deleted parent still judged", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		ctx := t.Context()
		parent := declaredGroup(t, db, 1, after(EndAny))
		charge := insertFollowed(t, db, "charge", after(EndAny))
		endFollowed(t, db, Result{}, nil)
		for _, id := range []string{charge, parent} {
			// A host's own update: DeleteJob refuses both.
			softDeleteJob(t, db, id)
			assert.Equal(t, ErrStillNeeded, PurgeJob(ctx, db, id))
		}
		assert.Zero(t, prune(t, db, RetentionOpts{}))
	})
}

// TestARetentionPassGoesPastAKeptGroup proves a pass reads each page of a group that is
// kept once, in a transaction of its own, and deletes what is past it.
func TestARetentionPassGoesPastAKeptGroup(t *testing.T) {
	t.Parallel()
	keptGroupSuite(t, sqliteOpener)
}

// keptGroupSuite seeds a group of children that is kept between jobs that are not.
func keptGroupSuite(t *testing.T, open dbOpener) {
	t.Helper()
	const size, wide, others = 10, 65, 5
	db := open(t)
	old := retentionNow.Add(-100 * retentionDay)
	plain := func() {
		for range others {
			seedJob(t, db, jobRow{Kind: "plain", State: string(StateSucceeded), ScheduledAt: old, FinalizedAt: &old})
		}
	}
	plain()
	group := seedWaitingFamily(t, db, StatePaused)
	for range wide {
		seedJob(t, db, jobRow{Kind: "leaf", State: string(StateSucceeded), ScheduledAt: old, FinalizedAt: &old, ParentJobID: &group.parent})
	}
	plain()

	log := logBinds(t, db)
	// The pass may delete one batch. The kept jobs don't count.
	n, err := DeleteFinishedJobsWithOptions(fixedClockCtx(retentionNow), db, retentionNow.Add(-30*retentionDay),
		RetentionOpts{BatchSize: size, MaxBatches: 1})
	require.NoError(t, err)
	assert.EqualValues(t, 2*others, n)
	reads := 0
	for _, s := range log.take() {
		if strings.Contains(s.query, "AS follower") {
			reads++
		}
	}
	due := 2*others + 1 + wide
	pages := (due + size - 1) / size
	if dialectOf(db) == DialectPostgres {
		pages++ // the first is read again, once it turns out to hold jobs that are kept
	}
	assert.Equal(t, pages, reads, "each page is read once")
	assert.EqualValues(t, wide+1, countRows(t, db, "jobs WHERE kind = 'leaf' AND parent_job_id = $1", group.parent))
	assert.Zero(t, countRows(t, db, "jobs WHERE kind = 'plain'"))
}

// removalReads seeds a database in which one group and the jobs that something follows are
// a small part, with statistics gathered at the moment when says, runs every removal, and
// returns the statements that ask whether a job is still needed, with their values, one of
// each shape.
func removalReads(t *testing.T, db *testDB, when, analyze string) []boundStatement {
	t.Helper()
	var parentID string
	group := func() {
		parentID = seedWideGroup(t, db, 1000)
		mustExec(t, db, `UPDATE jobs SET on_children_end = '{"next":[{"on":"any","kind":"join"}]}' WHERE kind = 'wide.parent'`)
		mustExec(t, db, `UPDATE jobs SET source_job_id = $1 WHERE kind = 'wide.child'`, parentID)
	}
	ended := `UPDATE jobs SET state = 'succeeded', source_job_id = NULL, finalized_at = scheduled_at WHERE kind IN ('wide.parent', 'wide.child')`
	past := func() {
		seedPlainJobs(t, db, 20_000, "succeeded", pastParentID(db))
		mustExec(t, db, `UPDATE jobs SET finalized_at = scheduled_at WHERE kind = 'plain'`)
	}
	switch when {
	case statsFilled:
		group()
		mustExec(t, db, analyze)
		past()
	case statsLive:
		past()
		group()
		mustExec(t, db, analyze)
	case statsQuiet:
		past()
		mustExec(t, db, analyze)
		group()
	default:
		past()
		group()
	}
	mustExec(t, db, ended)
	seedPlainJobs(t, db, 20_000, "available", "NULL")
	// On PostgreSQL a job on the first page of a retention pass is kept.
	followed := queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'succeeded' AND kind = 'plain' ORDER BY id LIMIT 1`)[0]
	follower := queryStringList(t, db, `SELECT id FROM jobs WHERE state = 'available' ORDER BY id LIMIT 1`)[0]
	mustExec(t, db, `UPDATE jobs SET source_job_id = $1 WHERE id = $2`, followed, follower)

	ctx, cutoff := finishedLongAgo()
	log := logBinds(t, db)
	child := loadJobs(t, db, "parent_job_id = $1 ORDER BY id DESC LIMIT 1", parentID)[0].ID
	require.NoError(t, DeleteJob(ctx, db, child))
	require.NoError(t, PurgeJob(ctx, db, child))
	_, err := BulkJobs(ctx, db, BulkSpec{Action: BulkDelete, Query: JobQuery{ParentJobID: parentID}, BatchSize: 100})
	require.NoError(t, err)
	_, err = RetentionStatus(ctx, db, time.Minute, nil)
	require.NoError(t, err)
	_, err = DeleteFinishedJobsWithOptions(ctx, db, cutoff, RetentionOpts{BatchSize: 100, MaxBatches: 1})
	require.NoError(t, err)
	var reads []boundStatement
	seen, ids := map[string]bool{}, regexp.MustCompile(`\$\d+(, ?\$\d+)*`)
	for _, s := range log.take() {
		shape := ids.ReplaceAllString(s.query, "")
		asks := strings.Contains(s.query, "AS follower") && !strings.HasPrefix(s.query, "EXPLAIN")
		if asks && !seen[shape] {
			seen[shape] = true
			reads = append(reads, s)
		}
	}
	return reads
}

// assertReads checks that reads has a statement with each of the marks: a delete's, the
// status's, and a retention page's. Only the last two look for the items of a batch.
func assertReads(t *testing.T, reads []boundStatement, marks ...string) {
	t.Helper()
	for _, read := range reads {
		assert.NotEqual(t, strings.Contains(read.query, "FROM jobs WHERE id IN ("), strings.Contains(read.query, "AS item"), read.query)
	}
	for _, mark := range marks {
		assert.True(t, slices.ContainsFunc(reads, func(s boundStatement) bool { return strings.Contains(s.query, mark) }), mark)
	}
}

// TestNeededJobsAreFoundByIndex proves that whether a job is still needed is a search in
// jobs_source and jobs_parent_state, and the parent's own row, whatever the planner has
// been told of the table.
func TestNeededJobsAreFoundByIndex(t *testing.T) {
	t.Parallel()
	for _, when := range childStatistics() {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			reads := removalReads(t, db, when, `ANALYZE`)
			assertReads(t, reads, "FROM jobs WHERE id IN (", "count(*)", "NOT kept")
			for _, read := range reads {
				plan := sqlitePlan(t, db, read.query, read.args...)
				times := strings.Count(plan, "SEARCH parent USING INDEX sqlite_autoindex_jobs_1 (id=?)")
				assert.Positive(t, times, plan)
				assert.Equal(t, 2*times, strings.Count(plan,
					"SEARCH follower USING INDEX jobs_source ((source_job_id,state)>(?,?) AND (source_job_id,state)<(?,?))"), plan)
				assert.Equal(t, 2*times*len(nonTerminalStateStrings()), strings.Count(plan,
					"SEARCH child USING INDEX jobs_parent_state ((parent_job_id,state)>(?,?) AND (parent_job_id,state)<(?,?))"), plan)
				items := 0
				if strings.Contains(read.query, "AS item") {
					items = times
				}
				assert.Equal(t, items, strings.Count(plan,
					"SEARCH item USING INDEX jobs_parent_state ((parent_job_id,state)>(?,?) AND (parent_job_id,state)<(?,?))"), plan)
				assert.NotRegexp(t, regexp.MustCompile(`SCAN (child|follower|parent|item)`), plan)
			}
		})
	}
}
