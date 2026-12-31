package core

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file hold what the reads say of a job with an expiry: the time itself, and
// how the job counts before a pass has ended it, and after. The PostgreSQL mirror is
// expiry_reads_pg_test.go.

func TestEveryJobViewShowsTheExpiry(t *testing.T) {
	t.Parallel()
	shownExpirySuite(t, sqliteOpener)
}

// shownExpirySuite reads two children of a job through every read that returns a JobView. The
// one with an expiry shows it, as a value and in JSON, and the other has no such key.
func shownExpirySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	c := NewClient(db)
	parent, err := Enqueue(ctx, c, "batch", nil, InsertOpts{Queue: "other"})
	require.NoError(t, err)
	at := time.Now().Add(time.Hour).Truncate(time.Microsecond)
	want := map[string]*time.Time{}
	for _, expiry := range []*time.Time{nil, &at} {
		id, err := Enqueue(ctx, c, "code.send", nil, InsertOpts{Parent: &parent, ExpiresAt: expiry})
		require.NoError(t, err)
		want[id] = expiry
	}
	check := func(read string, view JobView, whole any) {
		t.Helper()
		expiry, known := want[view.ID]
		if !assert.True(t, known, "%s: a job that wasn't asked for", read) {
			return
		}
		text, err := json.Marshal(whole)
		require.NoError(t, err)
		var fields map[string]any
		require.NoError(t, json.Unmarshal(text, &fields))
		if expiry == nil {
			assert.Nil(t, view.ExpiresAt, read)
			assert.NotContains(t, fields, "expires_at", read)
			return
		}
		if assert.NotNil(t, view.ExpiresAt, read) {
			assert.True(t, at.Equal(*view.ExpiresAt), "%s: %s, want %s", read, view.ExpiresAt, at)
		}
		assert.Contains(t, fields, "expires_at", read)
	}
	each := func(read string, views []JobView) {
		t.Helper()
		assert.Len(t, views, 2, read)
		for _, view := range views {
			check(read, view, view)
		}
	}

	for id := range want {
		view, err := FindJob(ctx, db, id)
		require.NoError(t, err)
		check("FindJob", view, view)
		detail, err := GetJob(ctx, db, id)
		require.NoError(t, err)
		check("GetJob", detail.JobView, detail)
	}
	listed, err := ListJobs(ctx, db, ListJobsParams{Kind: "code.send"})
	require.NoError(t, err)
	each("ListJobs", listed)
	page, err := QueryJobs(ctx, db, JobQuery{ParentJobID: parent})
	require.NoError(t, err)
	assert.Len(t, page.Items, 2)
	for _, item := range page.Items {
		check("QueryJobs", item.JobView, item)
	}
	page, err = ListChildren(ctx, db, parent, ListChildrenParams{})
	require.NoError(t, err)
	assert.Len(t, page.Items, 2)
	for _, item := range page.Items {
		check("ListChildren", item.JobView, item)
	}
	tree, err := JobTree(ctx, db, parent, JobTreeParams{})
	require.NoError(t, err)
	assert.Len(t, tree.Root.Children, 2)
	for _, node := range tree.Root.Children {
		check("JobTree", node.JobView, node)
	}
	preview, err := BulkJobs(ctx, db, BulkSpec{Action: BulkCancel, DryRun: true, Query: JobQuery{ParentJobID: parent}})
	require.NoError(t, err)
	each("a dry run of BulkJobs", preview.Sample)

	mustExec(t, db, `UPDATE jobs SET state = 'succeeded', finalized_at = scheduled_at WHERE parent_job_id = $1`, parent)
	finished, err := ListFinished(ctx, db, ListFinishedParams{Kind: "code.send"})
	require.NoError(t, err)
	each("ListFinished", finished)
	for id := range want {
		view, err := WaitForJob(ctx, db, id)
		require.NoError(t, err)
		check("WaitForJob", view, view)
	}
}

func TestReadsCountAnExpiredJobAsWaitingUntilItIsEnded(t *testing.T) {
	t.Parallel()
	expiredCountsSuite(t, sqliteOpener)
}

// expiredCountsSuite reads the counts beside a job that is past its expiry: before a pass has
// ended it, when it is the waiting job it was, and after, when it is a finished one, of a state
// that every filter knows.
func expiredCountsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	c := NewClient(db)
	parent, err := Enqueue(ctx, c, "batch", nil, InsertOpts{Queue: "other"})
	require.NoError(t, err)
	mustExec(t, db, `UPDATE jobs SET state = 'succeeded', finalized_at = scheduled_at WHERE id = $1`, parent)
	due := time.Now().Add(-time.Hour)
	_, err = Enqueue(ctx, c, "code.send", nil, InsertOpts{Queue: "mail", Parent: &parent, ScheduleAt: &due, ExpiresIn: time.Minute})
	require.NoError(t, err)

	requireExpiryCounts(t, db, parent, StateAvailable, 1)
	n, err := ExpireJobs(ctx, db)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	requireExpiryCounts(t, db, parent, StateExpired, 0)
}

// requireExpiryCounts holds every count to parent's one child being in state, and to live jobs
// in all that wait.
func requireExpiryCounts(t *testing.T, db Executor, parent string, state JobState, live int) {
	t.Helper()
	ctx := t.Context()
	health, err := SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{Queues: []string{"mail"}})
	require.NoError(t, err)
	assert.EqualValues(t, live, health.Ready, "the ready count of %s", state)
	assert.Equal(t, live > 0, health.OldestReadyAge > 0, "the lag of %s", state)
	depths, err := QueueDepths(ctx, db)
	require.NoError(t, err)
	assert.Len(t, depths, live)
	for _, d := range depths {
		assert.EqualValues(t, live, d.Ready)
		assert.Positive(t, d.OldestReadyAge)
	}
	active, err := CountActiveJobs(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, live, active)
	kinds, err := CountActiveByKind(ctx, db)
	require.NoError(t, err)
	assert.Len(t, kinds, live)

	overview, err := Overview(ctx, db, OverviewParams{Kind: "code.send"})
	require.NoError(t, err)
	progress, err := Progress(ctx, db, parent)
	require.NoError(t, err)
	assert.Equal(t, live > 0, progress.OldestPendingAge > 0)
	many, err := ProgressMany(ctx, db, []string{parent})
	require.NoError(t, err)
	byKind, err := ProgressByKind(ctx, db, []string{"code.send"})
	require.NoError(t, err)
	for _, p := range []BatchProgress{progress, many[parent], byKind["code.send"]} {
		assert.Equal(t, map[string]int{string(state): 1}, p.CountsByState)
		assert.Equal(t, live, p.Pending)
		assert.Equal(t, 1-live, p.Terminal)
	}
	assert.Equal(t, map[string]int{string(state): 1}, overview.CountsByState)
	assert.EqualValues(t, 1, health.CountsByState[string(state)])

	for _, filter := range []JobState{StateAvailable, StateExpired} {
		want := 0
		if filter == state {
			want = 1
		}
		q := JobQuery{States: []JobState{filter}}
		counted, err := CountJobs(ctx, db, q)
		require.NoError(t, err)
		assert.EqualValues(t, want, counted.N, "CountJobs of %s", filter)
		page, err := QueryJobs(ctx, db, q)
		require.NoError(t, err)
		assert.Len(t, page.Items, want, "QueryJobs of %s", filter)
	}
	latest, err := QueryJobs(ctx, db, JobQuery{States: []JobState{StateExpired}, Sort: JobSortFinished})
	require.NoError(t, err)
	assert.Len(t, latest.Items, 1-live)
	finished, err := ListFinished(ctx, db, ListFinishedParams{States: []JobState{StateExpired}})
	require.NoError(t, err)
	assert.Len(t, finished, 1-live)
	finished, err = ListFinished(ctx, db, ListFinishedParams{Kind: "code.send"})
	require.NoError(t, err)
	assert.Len(t, finished, 1-live, "without a state it lists them all")
}

func TestWaitForJobReturnsWhenTheJobExpires(t *testing.T) {
	t.Parallel()
	db, ctx := newDB(t), t.Context()
	past := time.Now().Add(-time.Minute)
	id, err := Enqueue(ctx, NewClient(db), "code.send", nil, InsertOpts{ExpiresAt: &past})
	require.NoError(t, err)
	reads := 0
	view, err := WaitForJobWithOptions(ctx, &hookExecutor{Executor: db, onQuery: func(string) error {
		if reads++; reads == 3 {
			_, err := ExpireJobs(ctx, db)
			return err
		}
		return nil
	}}, id, WaitOpts{PollInterval: time.Millisecond})
	require.NoError(t, err)
	assert.Equal(t, string(StateExpired), view.State)
	assert.Equal(t, 3, reads, "it waited until a pass had ended the job")
}
