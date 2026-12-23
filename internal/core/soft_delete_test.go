package core

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The suite of a deleted job's life: what DeleteJob hides, what RestoreJob
// brings back, what PurgeJob erases, and what the reads that never look at jobs
// go on counting. It runs on SQLite here and on PostgreSQL, with text and with
// uuid ids, in soft_delete_pg_test.go.

func TestSoftDelete(t *testing.T) {
	t.Parallel()
	softDeleteSuite(t, sqliteOpener)
}

func softDeleteSuite(t *testing.T, open dbOpener) {
	t.Helper()
	for _, c := range []struct {
		name  string
		check func(t *testing.T, db Executor)
	}{
		{"a_deleted_job_leaves_every_read_and_comes_back", checkDeleteAndRestore},
		{"a_delete_frees_both_unique_keys_and_records_them", checkDeleteFreesKeys},
		{"a_restore_runs_the_barrier_check_it_missed", checkRestoreFiresBarrier},
		{"a_deleted_child_does_not_hold_its_parents_barrier", checkDeletedChildAndBarrier},
		{"a_purge_erases_a_job_deleted_or_not", checkPurge},
		{"a_purge_under_a_running_attempt_leaves_nothing", checkPurgeOfARunningAttempt},
		{"a_job_purged_before_its_attempt_starts_is_not_run", checkPurgeOfAClaimedJob},
		{"every_outcome_ends_the_run_of_a_deleted_job", func(t *testing.T, db Executor) {
			t.Helper()
			checkLostAttemptsEndCleanly(t, db, DeleteJob, false)
		}},
		{"every_outcome_ends_the_run_of_a_purged_job", func(t *testing.T, db Executor) {
			t.Helper()
			checkLostAttemptsEndCleanly(t, db, PurgeJob, true)
		}},
		{"a_deleted_jobs_worker_still_hears_the_cancel", checkCooperativeCancelOfADeletedJob},
		{"a_deleted_running_job_is_swept_once_restored", checkSweepOfADeletedRunningJob},
		{"retention_goes_by_finish_time_not_delete_time", checkRetentionOfDeletedJobs},
		{"run_numbers_do_not_change", checkRunNumbers},
		{"bulk_refuses_a_query_for_deleted_jobs", checkBulkRefusesDeleted},
		{"deleted_jobs_filter_sort_and_page", checkDeletedListing},
		{"refusals_and_rollbacks_in_a_callers_transaction", checkSoftDeleteInATransaction},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			c.check(t, open(t))
		})
	}
}

// jobDeletedAt reads job id's deleted_at, nil while it is live.
func jobDeletedAt(t testing.TB, db Executor, id string) *time.Time {
	t.Helper()
	var at *time.Time
	require.NoError(t, db.QueryRow(context.Background(), `SELECT deleted_at FROM jobs WHERE id = $1`, id).Scan(&at))
	return at
}

// assertSoftDeleted asserts the job read as before is now soft-deleted: its row
// kept as it was, but for deleted_at, updated_at, and its cleared unique keys.
func assertSoftDeleted(t testing.TB, db Executor, before jobRow) {
	t.Helper()
	require.NotNil(t, jobDeletedAt(t, db, before.ID), "%s is soft-deleted", before.ID)
	after := loadJobIncludingDeleted(t, db, before.ID)
	assert.False(t, after.UpdatedAt.Before(before.UpdatedAt))
	before.UniqueKey, before.UniqueActiveKey, before.UpdatedAt = nil, nil, after.UpdatedAt
	assert.Equal(t, before, after, "a delete keeps everything else")
}

// seedFinishedRun writes attempt 1 of jobID, failed at fin, with its finish-log
// entry and one captured line, and returns the run's id.
func seedFinishedRun(t testing.TB, db Executor, jobID string, fin time.Time) string {
	t.Helper()
	msg, class := "vendor said no", string(ErrorPermanent)
	run := jobRunRow{
		ID: ids.NewID(), JobID: jobID, Attempt: 1, Kind: "ctl.leaf", Queue: "ctl-q", ExecutorID: "w",
		StartedAt: fin.Add(-time.Second), FinishedAt: &fin, Outcome: string(OutcomeError),
		ErrorMessage: &msg, ErrorClass: &class, Output: jsonText(`{"secret":"output"}`),
	}
	seedRun(t, db, run)
	mustExec(t, db, `INSERT INTO job_run_finishes (finished_at, run_id) VALUES ($1, $2)`, fin.UTC(), run.ID)
	mustExec(t, db, `INSERT INTO job_run_logs (run_id, seq, job_id, logged_at, level, message, attrs)
		VALUES ($1, 1, $2, $3, 0, 'one', '{}')`, run.ID, jobID, fin.UTC())
	return run.ID
}

// deletedIDs lists the ids of the deleted jobs, as JobQuery.Deleted finds them.
func deletedIDs(t testing.TB, db Executor, q JobQuery) []string {
	t.Helper()
	q.Deleted = true
	page, err := QueryJobs(context.Background(), db, q)
	require.NoError(t, err)
	out := make([]string, 0, len(page.Items))
	for _, it := range page.Items {
		require.NotNil(t, it.DeletedAt, "a deleted job says when it was deleted")
		out = append(out, it.ID)
	}
	return out
}

func checkDeleteAndRestore(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	parent, kids := seedCtlChildren(t, db, 2, StateDiscarded)
	seedCtl(t, db, ctlJob{id: parent, state: StateSucceeded})
	id, sibling := kids[0], kids[1]
	run := seedFinishedRun(t, db, id, ctlNow.Add(-30*time.Minute))
	before := jobRowByID(t, db, id)

	require.NoError(t, DeleteJob(ctx, db, id))
	assertSoftDeleted(t, db, before)
	assert.True(t, jobDeletedAt(t, db, id).Equal(ctlNow), "deleted at the control's clock reading")
	assert.EqualValues(t, 1, runCount(t, db, id))
	assert.Len(t, finishEntries(t, db, run), 1)

	// Gone from every read of jobs.
	_, err := FindJob(ctx, db, id)
	require.ErrorIs(t, err, ErrJobNotFound)
	_, err = GetJob(ctx, db, id)
	require.ErrorIs(t, err, ErrJobNotFound)
	_, err = JobTree(ctx, db, id, JobTreeParams{})
	require.ErrorIs(t, err, ErrJobNotFound)
	_, err = WaitForJob(ctx, db, id)
	require.ErrorIs(t, err, ErrJobNotFound)
	page, err := QueryJobs(ctx, db, JobQuery{IDs: []string{id, sibling}})
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	assert.Equal(t, sibling, page.Items[0].ID)
	assert.Nil(t, page.Items[0].DeletedAt, "a live job has none")
	children, err := ListChildren(ctx, db, parent, ListChildrenParams{})
	require.NoError(t, err)
	assert.Len(t, children.Items, 1)
	progress, err := Progress(ctx, db, parent)
	require.NoError(t, err)
	assert.EqualValues(t, 1, progress.Total)
	failures, err := RecentFailures(ctx, db, RecentFailuresParams{Since: ctlNow.Add(-time.Hour)})
	require.NoError(t, err)
	assert.Len(t, failures, 1, "the failure list is one of jobs, so the deleted one leaves it")

	// From every control but the two that act on it.
	require.ErrorIs(t, DeleteJob(ctx, db, id), ErrJobNotFound, "a second delete finds nothing")
	require.ErrorIs(t, RetryJobWithOptions(ctx, db, id, RetryOpts{Force: true}), ErrJobNotFound)

	// Its runs, read by their own ids and its, stay readable, and so does its
	// history.
	runs, err := ListRuns(ctx, db, id, ListRunsParams{})
	require.NoError(t, err)
	assert.Len(t, runs, 1)
	assert.Equal(t, []string{id}, deletedIDs(t, db, JobQuery{}))
	n, err := CountJobs(ctx, db, JobQuery{Deleted: true})
	require.NoError(t, err)
	assert.EqualValues(t, 1, n.N)

	require.NoError(t, RestoreJob(ctx, db, id))
	after := jobRowByID(t, db, id)
	want := before
	want.UpdatedAt = after.UpdatedAt
	assert.Equal(t, want, after, "it comes back as it was")
	assert.Empty(t, deletedIDs(t, db, JobQuery{}))
	entries := auditRows(t, db, id)
	require.Len(t, entries, 2)
	assert.ElementsMatch(t, []string{"deleted", "restored"}, []string{entries[0].Action, entries[1].Action})

	// A job that is not deleted is left as it is, and nothing is recorded.
	later := WithActor(context.Background(), ctlActor)
	require.NoError(t, RestoreJob(later, db, id))
	assert.Equal(t, after, jobRowByID(t, db, id))
	assert.Len(t, auditRows(t, db, id), 2)
	require.ErrorIs(t, RestoreJob(ctx, db, ids.NewID()), ErrJobNotFound)
	for _, bad := range invalidActors() {
		badCtx := WithActor(context.Background(), bad.actor)
		assertRefusedActor(t, RestoreJob(badCtx, db, id), bad)
		assertRefusedActor(t, PurgeJob(badCtx, db, id), bad)
	}

	// Restored, it is an ordinary job again.
	require.NoError(t, RetryJobWithOptions(ctx, db, id, RetryOpts{Force: true}))
	assert.Equal(t, string(StateAvailable), jobState(t, db, id))
}

func checkDeleteFreesKeys(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	client := NewClient(db)
	opts := InsertOpts{UniqueKey: "invoice-7", UniqueActiveKey: "customer-7"}
	insert := func() (string, error) { return Insert(ctx, client, runLogArgs{V: "x"}, opts) }
	finish := func(id string) {
		mustExec(t, db, `UPDATE jobs SET state = 'succeeded', finalized_at = $1 WHERE id = $2 AND deleted_at IS NULL`,
			ctlNow.UTC(), id)
	}

	first, err := insert()
	require.NoError(t, err)
	finish(first)
	_, err = insert()
	require.ErrorIs(t, err, ErrAlreadyEnqueued, "a finished job holds its UniqueKey")
	require.NoError(t, DeleteJob(ctx, db, first))
	details := auditDetails(t, onlyAuditRow(t, db, first))
	assert.Equal(t, "invoice-7", details["unique_key"])
	assert.Equal(t, "customer-7", details["unique_active_key"])

	second, err := insert()
	require.NoError(t, err, "the delete freed both keys")
	require.NoError(t, RestoreJob(ctx, db, first), "a restore never collides with the new holder")
	restored := jobRowByID(t, db, first)
	assert.Nil(t, restored.UniqueKey)
	assert.Nil(t, restored.UniqueActiveKey)
	_, err = insert()
	var held *AlreadyEnqueuedError
	require.ErrorAs(t, err, &held)
	assert.Equal(t, second, held.ExistingID, "the new job holds the key")

	// A bulk delete does the same.
	finish(second)
	res, err := BulkJobs(ctx, db, BulkSpec{IDs: []string{second}, Action: BulkDelete, OperationID: "op-k"})
	require.NoError(t, err)
	require.EqualValues(t, 1, res.Changed)
	details = auditDetails(t, onlyAuditRow(t, db, second))
	assert.Equal(t, "invoice-7", details["unique_key"])
	assert.Equal(t, "customer-7", details["unique_active_key"])
	assert.Equal(t, "op-k", details["operation_id"])
	third, err := insert()
	require.NoError(t, err, "and frees both keys")

	// A purge frees them too, and its entry names none.
	finish(third)
	require.NoError(t, PurgeJob(ctx, db, third))
	assert.NotContains(t, auditDetails(t, onlyAuditRow(t, db, third)), "unique_key")
	_, err = insert()
	require.NoError(t, err)
}

// seedBarrierParent writes a succeeded job with a barrier declared and not
// fired, and n available children of it.
func seedBarrierParent(t *testing.T, db Executor, n int) (parent string, kids []string) {
	t.Helper()
	parent, kids = seedCtlChildren(t, db, n, StateAvailable)
	seedCtl(t, db, ctlJob{id: parent, state: StateSucceeded})
	mustExec(t, db, `UPDATE jobs SET barrier_kind = 'ctl.after', barrier_spec = '{"queue":"ctl-q","priority":100}'
		WHERE id = $1 AND deleted_at IS NULL`, parent)
	return parent, kids
}

func checkRestoreFiresBarrier(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	parent, kids := seedBarrierParent(t, db, 2)

	require.NoError(t, DeleteJob(ctx, db, parent))
	require.NoError(t, CancelJob(ctx, db, kids[0]))
	require.NoError(t, RestoreJob(ctx, db, parent))
	assert.Zero(t, countJobsOfKind(t, db, "ctl.after"), "a child is still pending")

	require.NoError(t, DeleteJob(ctx, db, parent))
	require.NoError(t, CancelJob(ctx, db, kids[1]))
	assert.Zero(t, countJobsOfKind(t, db, "ctl.after"), "a deleted parent's barrier does not fire")
	require.NoError(t, RestoreJob(ctx, db, parent))
	assert.EqualValues(t, 1, countJobsOfKind(t, db, "ctl.after"), "the restore ran the check it missed")
	assert.Nil(t, jobRowByID(t, db, parent).BarrierKind, "and the barrier is spent")

	require.NoError(t, DeleteJob(ctx, db, parent))
	require.NoError(t, RestoreJob(ctx, db, parent))
	assert.EqualValues(t, 1, countJobsOfKind(t, db, "ctl.after"), "it fires once")

	// Restored while a child is pending, the parent's barrier waits for it.
	parent, kids = seedBarrierParent(t, db, 1)
	require.NoError(t, DeleteJob(ctx, db, parent))
	require.NoError(t, RestoreJob(ctx, db, parent))
	assert.EqualValues(t, 1, countJobsOfKind(t, db, "ctl.after"))
	require.NoError(t, CancelJob(ctx, db, kids[0]))
	assert.EqualValues(t, 2, countJobsOfKind(t, db, "ctl.after"), "and fires when it finishes")
}

func checkDeletedChildAndBarrier(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	_, kids := seedBarrierParent(t, db, 2)
	require.NoError(t, CancelJob(ctx, db, kids[0]))
	require.NoError(t, DeleteJob(ctx, db, kids[0]), "a finished child")
	assert.Zero(t, countJobsOfKind(t, db, "ctl.after"), "its sibling is still pending")
	require.NoError(t, CancelJob(ctx, db, kids[1]))
	assert.EqualValues(t, 1, countJobsOfKind(t, db, "ctl.after"), "the last child fires the barrier")
	require.NoError(t, RestoreJob(ctx, db, kids[0]))
	assert.EqualValues(t, 1, countJobsOfKind(t, db, "ctl.after"), "restoring a child fires nothing")
}

func checkPurge(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	for _, deletedFirst := range []bool{false, true} {
		id := seedCtl(t, db, ctlJob{state: StateDiscarded, attempt: 1})
		run := seedFinishedRun(t, db, id, ctlNow.Add(-time.Hour))
		wantEntries := 1
		if deletedFirst {
			require.NoError(t, DeleteJob(ctx, db, id))
			wantEntries++
		}
		require.NoError(t, PurgeJob(ctx, db, id))
		assert.True(t, readCtl(t, db, id).Gone)
		assert.Zero(t, runCount(t, db, id))
		assert.Empty(t, finishEntries(t, db, run))
		assert.Zero(t, runLogCount(t, db, id))
		assert.Len(t, auditRows(t, db, id), wantEntries, "the history stays")
		require.ErrorIs(t, PurgeJob(ctx, db, id), ErrJobNotFound)
		require.ErrorIs(t, RestoreJob(ctx, db, id), ErrJobNotFound, "a purge cannot be undone")
	}

	// A job a host soft-deleted before it finished is not purged from under the
	// attempt it may have, and a restore brings it back as it stood.
	waiting := seedCtl(t, db, ctlJob{state: StateScheduled})
	softDeleteJob(t, db, waiting)
	require.ErrorIs(t, PurgeJob(ctx, db, waiting), ErrJobNotTerminal)
	require.NoError(t, RestoreJob(ctx, db, waiting))
	assert.Equal(t, string(StateScheduled), jobState(t, db, waiting))
}

func checkRetentionOfDeletedJobs(t *testing.T, db Executor) {
	t.Helper()
	const maxAge = 24 * time.Hour
	ctx := ctlCtx()
	finished := func(age time.Duration) string {
		id := seedCtl(t, db, ctlJob{state: StateSucceeded, attempt: 1})
		fin := ctlNow.Add(-age)
		mustExec(t, db, `UPDATE jobs SET finalized_at = $1 WHERE id = $2 AND deleted_at IS NULL`, fin.UTC(), id)
		seedFinishedRun(t, db, id, fin)
		return id
	}
	oldLive, oldDeleted, freshDeleted := finished(48*time.Hour), finished(47*time.Hour), finished(time.Hour)
	require.NoError(t, DeleteJob(ctx, db, oldDeleted), "deleted just now, finished long ago")
	require.NoError(t, DeleteJob(ctx, db, freshDeleted))

	status, err := RetentionStatus(ctx, db, maxAge, nil)
	require.NoError(t, err)
	require.Len(t, status, 1)
	assert.EqualValues(t, 2, status[0].Due.N, "a deleted job is due like a live one")

	n, err := DeleteFinishedJobs(ctx, db, ctlNow.Add(-maxAge).UTC())
	require.NoError(t, err)
	assert.EqualValues(t, 2, n)
	for _, id := range []string{oldLive, oldDeleted} {
		assert.True(t, readCtl(t, db, id).Gone)
		assert.Zero(t, runCount(t, db, id))
		assert.Zero(t, runLogCount(t, db, id))
	}
	assert.False(t, readCtl(t, db, freshDeleted).Gone, "its finish is inside the window")
	require.NoError(t, RestoreJob(ctx, db, freshDeleted))
}

func checkRunNumbers(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	var jobs []string
	for i := range 3 {
		id := seedCtl(t, db, ctlJob{state: StateDiscarded, attempt: 1})
		seedFinishedRun(t, db, id, ctlNow.Add(-time.Duration(80+i)*time.Minute))
		jobs = append(jobs, id)
	}
	from, to := ctlNow.Add(-2*time.Hour), ctlNow
	read := func() map[string]any {
		stats, err := Stats(ctx, db, StatsParams{From: from, To: to})
		require.NoError(t, err)
		groups, err := ErrorGroups(ctx, db, ErrorGroupsParams{From: from, To: to})
		require.NoError(t, err)
		finishes, err := RecentRunFinishes(ctx, db, RecentRunFinishesParams{})
		require.NoError(t, err)
		return map[string]any{"stats": stats.Kinds, "groups": groups.Groups, "finishes": finishes.Finishes}
	}
	before := read()
	require.Len(t, before["finishes"], 3)
	overview, err := Overview(ctx, db, OverviewParams{})
	require.NoError(t, err)
	assert.EqualValues(t, 3, overview.Total)

	require.NoError(t, DeleteJob(ctx, db, jobs[0]))
	assert.Equal(t, before, read(), "runs are counted whether or not their job is deleted")
	overview, err = Overview(ctx, db, OverviewParams{})
	require.NoError(t, err)
	assert.EqualValues(t, 2, overview.Total, "a count of jobs leaves the deleted one out")

	// The hour rolled up while the job is deleted counts it too.
	_, err = RebuildStats(ctx, db, RebuildOpts{From: from, To: to})
	require.NoError(t, err)
	var runs int64
	require.NoError(t, db.QueryRow(ctx, `SELECT sum(attempts) FROM job_stats_hourly WHERE kind = 'ctl.leaf' AND queue = 'ctl-q'`).Scan(&runs))
	assert.EqualValues(t, 3, runs)
}

func checkBulkRefusesDeleted(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	id := seedCtl(t, db, ctlJob{state: StateDiscarded, attempt: 1})
	require.NoError(t, DeleteJob(ctx, db, id))
	before := loadJobIncludingDeleted(t, db, id)
	for _, action := range bulkActions() {
		for _, q := range []JobQuery{{Deleted: true}, {Deleted: true, Kinds: []string{"ctl.leaf"}}} {
			for _, dry := range []bool{true, false} {
				_, err := BulkJobs(ctx, db, BulkSpec{Query: q, Action: action, DryRun: dry})
				var ve *ValidationError
				require.ErrorAs(t, err, &ve, "%s", action)
				assert.Equal(t, "deleted", ve.Field)
			}
		}
	}
	// Named by id, a deleted job is not selected either.
	res, err := BulkJobs(ctx, db, BulkSpec{IDs: []string{id}, Action: BulkRetry, Retry: RetryOpts{Force: true}})
	require.NoError(t, err)
	assert.Zero(t, res.Matched)
	replayed, err := Replay(ctx, db, ReplayOpts{Kinds: []string{"ctl.leaf"}})
	require.NoError(t, err)
	assert.Zero(t, replayed.Changed)
	assert.Equal(t, before, loadJobIncludingDeleted(t, db, id))
}

func checkDeletedListing(t *testing.T, db Executor) {
	t.Helper()
	ids := orderedIDs(6)
	for i, id := range ids {
		kind := "ctl.a"
		if i%2 == 1 {
			kind = "ctl.b"
		}
		seedCtl(t, db, ctlJob{id: id, state: StateSucceeded, kind: kind})
	}
	for _, id := range ids[:4] {
		require.NoError(t, DeleteJob(ctlCtx(), db, id))
	}
	assert.Equal(t, []string{ids[3], ids[2], ids[1], ids[0]}, deletedIDs(t, db, JobQuery{}), "newest first")
	assert.Equal(t, ids[:4], deletedIDs(t, db, JobQuery{Sort: JobSortOldest}))
	assert.Equal(t, []string{ids[2], ids[0]}, deletedIDs(t, db, JobQuery{Kinds: []string{"ctl.a"}}))
	assert.Len(t, deletedIDs(t, db, JobQuery{Sort: JobSortFinished, States: []JobState{StateSucceeded}}), 4)
	assert.Empty(t, deletedIDs(t, db, JobQuery{States: []JobState{StateAvailable}}))
	var walked []string
	for q := (JobQuery{Deleted: true, Limit: 3}); ; {
		page, err := QueryJobs(context.Background(), db, q)
		require.NoError(t, err)
		for _, it := range page.Items {
			walked = append(walked, it.ID)
		}
		if page.NextCursor == "" {
			break
		}
		q.Cursor = page.NextCursor
	}
	assert.Equal(t, []string{ids[3], ids[2], ids[1], ids[0]}, walked)
}

func checkSoftDeleteInATransaction(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	finished := seedCtl(t, db, ctlJob{state: StateSucceeded})
	waiting := seedCtl(t, db, ctlJob{})
	errHost := errors.New("the host changed its mind")
	calls := func(tx Executor) error {
		if err := DeleteJob(ctx, tx, finished); err != nil {
			return err
		}
		if err := RestoreJob(ctx, tx, ids.NewID()); !errors.Is(err, ErrJobNotFound) {
			return fmt.Errorf("a missing job: %w", err)
		}
		if err := PurgeJob(ctx, tx, waiting); !errors.Is(err, ErrJobNotTerminal) {
			return fmt.Errorf("a waiting job: %w", err)
		}
		return RestoreJob(ctx, tx, finished)
	}
	require.ErrorIs(t, inTx(ctx, db, func(tx Executor) error {
		require.NoError(t, calls(tx), "a refusal leaves the caller's transaction usable")
		require.NoError(t, PurgeJob(ctx, tx, finished))
		return errHost
	}), errHost)
	assert.Equal(t, string(StateSucceeded), jobState(t, db, finished), "the host's rollback undid all three")
	assert.Empty(t, auditRows(t, db, finished))
	require.NoError(t, inTx(ctx, db, calls))
	assert.Len(t, auditRows(t, db, finished), 2)
}

// TestDeletedJobsReachTheirIndexSQLite proves the list and the count of deleted
// jobs read idx_jobs_deleted_at, with no table statistics, rather than walking
// every job for the few that are deleted.
func TestDeletedJobsReachTheirIndexSQLite(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for i := range 50 {
		seedJob(t, db, jobRow{ID: fmt.Sprintf("plan-%02d", i), Kind: "k", State: string(StateSucceeded)})
	}
	softDeleteJob(t, db, "plan-07")
	for _, stmt := range captureSQL(t, db, readDeletedJobs(t)) {
		assert.Contains(t, sqlitePlan(t, db, stmt), "idx_jobs_deleted_at", stmt)
	}
}

// readDeletedJobs lists and counts the deleted jobs in the shapes whose plan is
// pinned: each id sort, a narrowing filter, and a cursor.
func readDeletedJobs(t *testing.T) func(db Executor) {
	return func(db Executor) {
		cursor, err := encodeQueryCursor(queryCursor{Sort: JobSortNewest, ID: "ffffffff-ffff-7fff-bfff-ffffffffffff"})
		require.NoError(t, err)
		for _, q := range []JobQuery{
			{Deleted: true},
			{Deleted: true, Sort: JobSortOldest},
			{Deleted: true, Cursor: cursor},
			{Deleted: true, States: []JobState{StateSucceeded}},
		} {
			_, err := QueryJobs(context.Background(), db, q)
			require.NoError(t, err)
			_, err = CountJobs(context.Background(), db, q)
			require.NoError(t, err)
		}
	}
}

// assertNothingLeftOf asserts no table holds a row of the purged job or run.
func assertNothingLeftOf(t *testing.T, db Executor, jobID, runID string) {
	t.Helper()
	assert.Zero(t, countRows(t, db, "jobs WHERE id = $1", jobID), "the job")
	assert.Zero(t, runCount(t, db, jobID), "its runs")
	assert.Zero(t, runLogCount(t, db, jobID), "their log lines")
	if runID != "" {
		assert.Empty(t, finishEntries(t, db, runID), "their finish entries")
	}
}

// supersedes collects what an attempt told its Observer at its end.
type supersedes struct {
	noopObserver

	mu       sync.Mutex
	events   []SupersedeEvent
	finishes int
}

func (o *supersedes) OnSupersede(_ context.Context, ev SupersedeEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, ev)
}

func (o *supersedes) OnFinish(context.Context, FinishEvent) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.finishes++
}

// errorLog is a logger that keeps the errors a Runner logs.
func errorLog() (*slog.Logger, *lockedBuffer) {
	var out lockedBuffer
	return slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{Level: slog.LevelError})), &out
}

// checkPurgeOfARunningAttempt proves an attempt whose job is cancelled and
// purged while it runs writes nothing afterwards, not the lines it had buffered
// nor those it logs later, and ends as any attempt that lost its claim does.
func checkPurgeOfARunningAttempt(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	id, err := Insert(context.Background(), NewClient(db), runLogArgs{}, InsertOpts{})
	require.NoError(t, err)
	var runID string
	w := &runLogWorker{work: func(_ context.Context, job *Job[runLogArgs]) (Result, error) {
		runID = job.RunID
		job.Logger.Info("logged before the purge")
		if err := errors.Join(CancelJob(ctx, db, id), PurgeJob(ctx, db, id)); err != nil {
			return Result{}, err
		}
		job.Logger.Info("logged after the purge")
		return Result{Output: map[string]string{"ssn": "123-45-6789"}}, nil
	}}
	obs := &supersedes{}
	logger, logged := errorLog()
	r := runLogRunner(t, db, driverForTest(t, db), w, func(c *RunnerConfig) {
		c.HeartbeatInterval, c.Observer, c.Logger = -1, obs, logger
	})
	require.NoError(t, r.RunUntilIdle(context.Background()))

	assertNothingLeftOf(t, db, id, runID)
	assert.Empty(t, logged.lines(t), "a purge under a running attempt is not an error")
	assert.Zero(t, obs.finishes)
	require.Len(t, obs.events, 1, "the attempt ends superseded")
	assert.Equal(t, OutcomeSuccess, obs.events[0].Outcome, "what it did")
	assert.Empty(t, obs.events[0].State, "the job no longer exists")
}

// purgingDriver purges the job it claimed before it writes the attempt's stub.
type purgingDriver struct {
	Driver

	purge func(jobID string) error
}

func (d purgingDriver) InsertRunStub(
	ctx context.Context, runID string, raw RawJob, at time.Time, class ExecutorClass, execID string,
) error {
	if err := d.purge(raw.ID); err != nil {
		return err
	}
	return d.Driver.InsertRunStub(ctx, runID, raw, at, class, execID)
}

// checkPurgeOfAClaimedJob proves a job purged between its claim and its
// attempt's run row is never run, and gets no run row, which nothing would ever
// delete.
func checkPurgeOfAClaimedJob(t *testing.T, db Executor) {
	t.Helper()
	ctx := ctlCtx()
	id, err := Insert(context.Background(), NewClient(db), runLogArgs{}, InsertOpts{})
	require.NoError(t, err)
	ran := false
	w := &runLogWorker{work: func(context.Context, *Job[runLogArgs]) (Result, error) {
		ran = true
		return Result{}, nil
	}}
	logger, logged := errorLog()
	d := purgingDriver{Driver: driverForTest(t, db), purge: func(jobID string) error {
		return errors.Join(CancelJob(ctx, db, jobID), PurgeJob(ctx, db, jobID))
	}}
	r := runLogRunner(t, db, d, w, func(c *RunnerConfig) { c.Logger = logger })
	require.NoError(t, r.RunUntilIdle(context.Background()))
	assert.False(t, ran, "a purged job is not run")
	assert.Empty(t, logged.lines(t))
	assertNothingLeftOf(t, db, id, "")
}

// lostAttempt is one way a worker ends an attempt whose job was removed while
// it ran, and what its run then records.
type lostAttempt struct {
	name    string
	end     func(ctx context.Context, db Executor, job *Job[runLogArgs]) (Result, error)
	outcome RunOutcome
	output  string
	// refused marks a result the finalize will not store, which it finds out only
	// while there is a run to store it on: purged, the attempt ends as returned.
	refused bool
}

// lostAttempts lists every outcome a worker can return or commit.
func lostAttempts() []lostAttempt {
	returns := func(res Result, err error) func(context.Context, Executor, *Job[runLogArgs]) (Result, error) {
		return func(context.Context, Executor, *Job[runLogArgs]) (Result, error) { return res, err }
	}
	completes := func(res Result) func(context.Context, Executor, *Job[runLogArgs]) (Result, error) {
		return func(ctx context.Context, db Executor, job *Job[runLogArgs]) (Result, error) {
			err := inTx(ctx, db, func(tx Executor) error { return CompleteTx(ctx, tx, job, res) })
			if !errors.Is(err, ErrClaimLost) {
				return Result{}, Permanent(fmt.Errorf("CompleteTx: want ErrClaimLost, got %w", err))
			}
			return Result{Output: "rolled back"}, nil
		}
	}
	snooze := time.Minute
	kids := []FollowUp{{Kind: "lost.child", Parent: true}}
	barrier := Result{Output: "fan-out", FollowUps: kids, Barrier: &Barrier{Kind: "lost.after"}}
	return []lostAttempt{
		{"success", returns(Result{}, nil), OutcomeSuccess, "", false},
		{"output", returns(Result{Output: "report"}, nil), OutcomeSuccess, `"report"`, false},
		{"retryable error", returns(Result{}, errors.New("boom")), OutcomeError, "", false},
		{"permanent error", returns(Result{}, Permanent(errors.New("boom"))), OutcomeError, "", false},
		{"snooze", returns(Result{Snooze: &snooze}, nil), OutcomeSnooze, "", false},
		{"cancel", returns(Result{Cancel: true}, nil), OutcomeCancelled, "", false},
		{"follow-ups", returns(Result{FollowUps: kids}, nil), OutcomeSuccess, "", false},
		{"barrier", returns(barrier, nil), OutcomeSuccess, `"fan-out"`, false},
		{"a barrier with no children", returns(Result{Barrier: &Barrier{Kind: "lost.after"}}, nil), OutcomeError, "", true},
		{"CompleteTx", completes(Result{Output: "done"}), OutcomeSuccess, `"rolled back"`, false},
		{"CompleteTx with a barrier", completes(barrier), OutcomeSuccess, `"rolled back"`, false},
	}
}

// checkLostAttemptsEndCleanly proves each worker outcome ends its run when the
// job was cancelled and deleted, or purged, under the attempt: superseded, with
// nothing applied, no error logged and no run left started, so a deleted job
// comes back cancelled and can be retried at once.
func checkLostAttemptsEndCleanly(
	t *testing.T, db Executor, remove func(ctx context.Context, db Executor, id string) error, purge bool,
) {
	t.Helper()
	ctx := ctlCtx()
	for _, c := range lostAttempts() {
		name := c.name
		id, err := Insert(context.Background(), NewClient(db), runLogArgs{}, InsertOpts{})
		require.NoError(t, err)
		var runID string
		w := &runLogWorker{work: func(wctx context.Context, job *Job[runLogArgs]) (Result, error) {
			runID = job.RunID
			job.Logger.Info("started")
			if err := errors.Join(CancelJob(ctx, db, id), remove(ctx, db, id)); err != nil {
				return Result{}, err
			}
			return c.end(wctx, db, job)
		}}
		obs := &supersedes{}
		logger, logged := errorLog()
		r := runLogRunner(t, db, driverForTest(t, db), w, func(cfg *RunnerConfig) {
			cfg.HeartbeatInterval, cfg.Observer, cfg.Logger = -1, obs, logger
		})
		require.NoError(t, r.RunUntilIdle(context.Background()), name)

		assert.Empty(t, logged.lines(t), "%s: no error is logged", name)
		assert.Zero(t, obs.finishes, name)
		if assert.Len(t, obs.events, 1, "%s: the attempt ends superseded", name) {
			want := c.outcome
			if purge && c.refused {
				want = OutcomeSuccess
			}
			assert.Equal(t, want, obs.events[0].Outcome, name)
			assert.Empty(t, obs.events[0].State, name)
		}
		assert.Zero(t, countJobsOfKind(t, db, "lost.child")+countJobsOfKind(t, db, "lost.after"),
			"%s: nothing is enqueued", name)
		if purge {
			assertNothingLeftOf(t, db, id, runID)
			continue
		}

		run := loadRun(t, db, runID)
		assert.Equal(t, string(c.outcome), run.Outcome, name)
		assert.True(t, run.Superseded, name)
		assert.NotNil(t, run.FinishedAt, name)
		assert.Equal(t, c.output, string(run.Output), "%s: the output is kept", name)
		assert.Len(t, finishEntries(t, db, runID), 1, name)
		assert.EqualValues(t, 1, runLogCount(t, db, id), name)
		require.NoError(t, RestoreJob(ctx, db, id), name)
		restored := jobRowByID(t, db, id)
		assert.Equal(t, string(StateCancelled), restored.State, name)
		assert.Nil(t, restored.BarrierKind, name)
		require.NoError(t, RetryJobWithOptions(context.Background(), db, id, RetryOpts{Force: true}),
			"%s: no attempt reads as still running", name)
		assert.Equal(t, string(StateAvailable), jobState(t, db, id), name)
		require.NoError(t, CancelJob(ctx, db, id), "out of the next case's way")
	}
}

// checkCooperativeCancelOfADeletedJob proves a worker still hears that its job
// was cancelled when the job is deleted before the next heartbeat.
func checkCooperativeCancelOfADeletedJob(t *testing.T, db Executor) {
	t.Helper()
	id, err := Insert(context.Background(), NewClient(db), runLogArgs{}, InsertOpts{})
	require.NoError(t, err)
	var cause error
	var runID string
	w := &runLogWorker{work: func(ctx context.Context, job *Job[runLogArgs]) (Result, error) {
		runID = job.RunID
		// In one transaction, so no heartbeat can read the job between the two.
		if err := inTx(ctlCtx(), db, func(tx Executor) error {
			return errors.Join(CancelJob(ctlCtx(), tx, id), DeleteJob(ctlCtx(), tx, id))
		}); err != nil {
			return Result{}, err
		}
		select {
		case <-ctx.Done():
			cause = context.Cause(ctx)
			return Result{}, ctx.Err()
		case <-time.After(coopHung):
			return Result{}, nil
		}
	}}
	// At runLogHeartbeat a renewal has 18ms on PostgreSQL, which a loaded machine
	// can miss for as long as the test waits: each miss drops the connection, and
	// the next renewal must open one inside its own 18ms. This driver renews
	// without that deadline.
	d := newGatedRenewDriver(driverForTest(t, db))
	r := runLogRunner(t, db, d, w, func(c *RunnerConfig) { c.CooperativeCancel = true })
	require.NoError(t, r.RunUntilIdle(context.Background()))
	require.ErrorIs(t, cause, ErrJobCancelled)
	assert.Equal(t, string(OutcomeCancelled), loadRun(t, db, runID).Outcome)
}

// checkSweepOfADeletedRunningJob proves a running job a host soft-deleted with
// its own UPDATE is left to its attempt, whose finish is recorded as
// superseded, and that once restored the sweep returns it to work: with its run
// crashed when the attempt died, and as its attempt recorded it otherwise.
func checkSweepOfADeletedRunningJob(t *testing.T, db Executor) {
	t.Helper()
	ctx := context.Background()
	d := driverForTest(t, db)
	for _, finishes := range []bool{false, true} {
		raw, runID := runningJob(t, ctx, d, db, ids.NewID())
		softDeleteJob(t, db, raw.ID)
		if finishes {
			out, err := d.Finalize(ctx, raw, runID, Result{Output: "kept"}, nil, time.Now())
			require.NoError(t, err)
			assert.True(t, out.Superseded)
		}
		later := time.Now().Add(time.Hour)
		n, err := d.Sweep(ctx, later)
		require.NoError(t, err)
		assert.Zero(t, n, "a deleted job is not reclaimed")
		require.NoError(t, RestoreJob(ctx, db, raw.ID))
		n, err = d.Sweep(ctx, later)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
		assert.Equal(t, string(StateAvailable), jobState(t, db, raw.ID))
		want := OutcomeCrashed
		if finishes {
			want = OutcomeSuccess
		}
		assert.Equal(t, string(want), loadRun(t, db, runID).Outcome)
	}
}
