package core

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of a held job, each stored held here, as no call makes one of a job under no limit.
// The PostgreSQL mirror is hold_pg_test.go.

// limitedChild stores a job that parent waits for, held for its limit with no end of its own, and
// returns its id.
func limitedChild(t *testing.T, db Executor, parent string, row jobRow) string {
	t.Helper()
	row.Kind, row.State, row.ParentJobID = "report", string(StateHeld), &parent
	row.LimitName, row.LimitKey = new("customer"), new("42")
	row.HoldReason, row.HeldAt = new(string(HoldLimit)), new(time.Now())
	return insertJob(t, db, row).ID
}

// batchParent stores a finished job for children to have as their parent.
func batchParent(t *testing.T, db Executor) string {
	t.Helper()
	return insertJob(t, db, jobRow{Kind: "batch", State: string(StateSucceeded), FinalizedAt: new(time.Now())}).ID
}

func TestHeldWaitsAndIsNotClaimable(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "held", string(StateHeld))
	assert.True(t, StateHeld.Valid())
	assert.Contains(t, NonTerminalStates(), StateHeld)
	assert.Contains(t, waitingStates(), StateHeld)
	assert.NotContains(t, claimableStates, string(StateHeld))
	assert.NotContains(t, TerminalStates(), StateHeld)
	assert.Equal(t, []JobState{StateAvailable, StateRetryable, StateScheduled, StateHeld}, pausableStates())

	assert.Equal(t, "due", string(HoldDue))
	assert.Equal(t, "limit", string(HoldLimit))
	assert.True(t, HoldDue.Valid() && HoldLimit.Valid())
	assert.False(t, HoldReason("invented").Valid())
}

func TestHeldJobIsNeverClaimed(t *testing.T) {
	t.Parallel()
	heldClaimSuite(t, sqliteOpener)
}

// heldClaimSuite offers a held job that is long due to each way of claiming one.
func heldClaimSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	id := limitedChild(t, db, batchParent(t, db), jobRow{ScheduledAt: time.Now().Add(-time.Hour)})

	claimed, err := driverForTest(t, db).Dequeue(ctx, []string{defaultQueue}, AnyClass, true, 5, time.Minute)
	require.NoError(t, err)
	assert.Empty(t, claimed)
	r := rwRunner(t, db, NewRegistry())
	_, ok, err := r.claimByID(ctx, id, []string{defaultQueue})
	require.NoError(t, err)
	assert.False(t, ok)
	require.EqualError(t, WhyNotClaimed(ctx, r, id), "jobs: job "+id+" is held")
	assert.Equal(t, string(StateHeld), jobState(t, db, id))
}

func TestActiveKeyRefusedWhileHeld(t *testing.T) {
	t.Parallel()
	heldKeySuite(t, sqliteOpener)
}

// heldKeySuite gives a held job's active key to another job in each way there is. All are
// refused, and name the held job where they name one, until it ends.
func heldKeySuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	c, opts := NewClient(db), InsertOpts{UniqueActiveKey: "customer-3"}
	now := time.Now()
	id := limitedChild(t, db, batchParent(t, db), jobRow{UniqueActiveKey: &opts.UniqueActiveKey})
	finished := insertJob(t, db, jobRow{Kind: "old", State: string(StateDiscarded), FinalizedAt: &now, UniqueActiveKey: &opts.UniqueActiveKey}).ID
	refused := func(err error) {
		t.Helper()
		var held *AlreadyEnqueuedError
		if assert.ErrorAs(t, err, &held) {
			assert.Equal(t, id, held.ExistingID)
		}
	}

	_, err := Enqueue(ctx, c, "report", nil, opts)
	refused(err)
	many, err := InsertMany(ctx, c, []BatchItem{{Kind: "report", Opts: opts}}, BatchOpts{})
	require.NoError(t, err)
	assert.Zero(t, many.Inserted)
	refused(RetryJobWithOptions(ctx, db, finished, RetryOpts{Force: true}))
	replayed, err := Replay(ctx, db, ReplayOpts{Kinds: []string{"old"}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, replayed.SkippedActiveKey)
	assert.EqualValues(t, 3, countRows(t, db, "jobs"))

	require.NoError(t, CancelJob(ctx, db, id))
	_, err = Enqueue(ctx, c, "report", nil, opts)
	require.NoError(t, err)
}

func TestGroupWaitsForHeldChild(t *testing.T) {
	t.Parallel()
	heldGroupSuite(t, sqliteOpener)
}

// heldGroupSuite ends all of a group but a child that is held. The group goes on, and its parent
// can't be deleted, until that child ends too.
func heldGroupSuite(t *testing.T, open dbOpener) {
	t.Helper()
	e := newGroupEnv(t, open)
	e.runParent(t, children(2, followedBy(map[EndCondition]string{EndAny: "done"})), nil)
	raw := claimOneFrom(t, e.d, t.Context(), "children")
	require.EqualValues(t, 1, mustExec(t, e.db, `UPDATE jobs SET state = 'held', hold_reason = 'due', held_at = created_at
		WHERE state = 'available' AND parent_job_id = $1`, e.parent))
	finalizeJob(t, e.d, t.Context(), raw, Result{}, nil)
	assert.Empty(t, e.followers(t))
	require.ErrorIs(t, DeleteJob(t.Context(), e.db, e.parent), ErrStillNeeded)
	_, err := DeleteFinishedJobs(t.Context(), e.db, time.Now().Add(time.Hour))
	require.NoError(t, err)
	assert.EqualValues(t, 1, countRows(t, e.db, "jobs WHERE state = 'held'"), "retention deletes what has finished")
	assert.EqualValues(t, 1, countRows(t, e.db, "jobs WHERE id = $1", e.parent), "and keeps the group of what has not")

	res, err := CancelByParent(t.Context(), e.db, e.parent, ScopeOpts{})
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed)
	assert.Equal(t, []string{"done"}, e.followers(t))
}

func TestHeldJobsAreCountedByThemselves(t *testing.T) {
	t.Parallel()
	heldCountsSuite(t, sqliteOpener)
}

// heldCountsSuite reads every count beside a held job that is long due. It is unfinished in all
// of them, and ready in none.
func heldCountsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	parent := batchParent(t, db)
	limitedChild(t, db, parent, jobRow{Queue: "mail", ScheduledAt: time.Now().Add(-time.Hour)})
	softDeleteJob(t, db, limitedChild(t, db, parent, jobRow{Queue: "mail"}))

	depths, err := QueueDepths(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []QueueDepth{{Queue: "mail", Held: 1}}, depths)
	queues, err := ListQueues(ctx, db)
	require.NoError(t, err)
	require.Len(t, queues, 1)
	assert.EqualValues(t, 1, queues[0].Held)
	health, err := SampleQueueHealth(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, map[string]int64{"held": 1}, health.CountsByState)
	assert.Zero(t, health.Ready+health.ScheduledAhead+health.InFlight)
	assert.Zero(t, health.OldestReadyAge)
	active, err := CountActiveJobs(ctx, db)
	require.NoError(t, err)
	assert.EqualValues(t, 1, active, "RunUntilIdle and a drain wait for it")
	kinds, err := CountActiveByKind(ctx, db)
	require.NoError(t, err)
	assert.Equal(t, []ActiveCount{{Kind: "report", Queue: "mail", State: StateHeld, Count: 1}}, kinds)
	progress, err := Progress(ctx, db, parent)
	require.NoError(t, err)
	assert.Equal(t, 1, progress.Pending)
	assert.Zero(t, progress.Terminal)
	page, err := QueryJobs(ctx, db, JobQuery{States: []JobState{StateHeld}})
	require.NoError(t, err)
	assert.Len(t, page.Items, 1)
}

func TestQueueSamplesCountHeldJobs(t *testing.T) {
	t.Parallel()
	heldSamplesSuite(t, sqliteOpener)
}

// heldSamplesSuite samples a queue with two held jobs, and again with one. The history shows
// the most there were.
func heldSamplesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, at := open(t), time.Now().UTC().Truncate(time.Hour)
	parent := batchParent(t, db)
	limitedChild(t, db, parent, jobRow{Queue: "mail"})
	second := limitedChild(t, db, parent, jobRow{Queue: "mail"})
	s := newSchedulerCfg(t, SchedulerConfig{DB: db, Client: NewClient(db), Driver: driverForTest(t, db), QueueSampleInterval: time.Minute})
	require.NoError(t, s.sampleQueues(fixedClockCtx(at)))
	require.NoError(t, CancelJob(t.Context(), db, second))
	require.NoError(t, s.sampleQueues(fixedClockCtx(at.Add(time.Second))))

	history, err := QueueDepthHistory(t.Context(), db, QueueHistoryParams{Queue: "mail", From: at, To: at.Add(time.Minute)})
	require.NoError(t, err)
	assert.Equal(t, []QueueDepthPoint{{Start: at, Samples: 2, Held: 2}}, history)
}

func TestWhatMovesAHeldJobEndsItsHold(t *testing.T) {
	t.Parallel()
	endedHoldSuite(t, sqliteOpener)
}

// endedHoldSuite takes a held job out of the state in every way there is. Its hold goes with the
// state, the limit it is under stays, and the history says that it was held.
func endedHoldSuite(t *testing.T, open dbOpener) {
	t.Helper()
	bulk := func(spec BulkSpec) func(ctx context.Context, db Executor, id, parent string) error {
		return func(ctx context.Context, db Executor, id, _ string) error {
			spec.IDs = []string{id}
			_, err := BulkJobs(ctx, db, spec)
			return err
		}
	}
	for name, tc := range map[string]struct {
		to   JobState
		move func(ctx context.Context, db Executor, id, parent string) error
	}{
		"PauseJob":  {StatePaused, func(ctx context.Context, db Executor, id, _ string) error { return PauseJob(ctx, db, id) }},
		"CancelJob": {StateCancelled, func(ctx context.Context, db Executor, id, _ string) error { return CancelJob(ctx, db, id) }},
		"RetryJob":  {StateAvailable, func(ctx context.Context, db Executor, id, _ string) error { return RetryJob(ctx, db, id) }},
		"PauseByParent": {StatePaused, func(ctx context.Context, db Executor, _, parent string) error {
			_, err := PauseByParent(ctx, db, parent, ScopeOpts{})
			return err
		}},
		"CancelByParent": {StateCancelled, func(ctx context.Context, db Executor, _, parent string) error {
			_, err := CancelByParent(ctx, db, parent, ScopeOpts{})
			return err
		}},
		"ReplayByParent": {StateAvailable, func(ctx context.Context, db Executor, _, parent string) error {
			_, err := ReplayByParent(ctx, db, parent, ReplayOpts{States: []JobState{StateHeld}})
			return err
		}},
		"a bulk pause":  {StatePaused, bulk(BulkSpec{Action: BulkPause})},
		"a bulk cancel": {StateCancelled, bulk(BulkSpec{Action: BulkCancel})},
		"a bulk retry":  {StateAvailable, bulk(BulkSpec{Action: BulkRetry})},
		"ExpireJobs": {StateExpired, func(ctx context.Context, db Executor, id, _ string) error {
			mustExec(t, db, `UPDATE jobs SET expires_at = $1 WHERE id = $2`, time.Now().Add(-time.Minute), id)
			_, err := ExpireJobs(ctx, db)
			return err
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			parent := batchParent(t, db)
			id := limitedChild(t, db, parent, jobRow{HoldUntil: new(time.Now().Add(time.Hour))})
			require.NoError(t, tc.move(t.Context(), db, id, parent))

			got := loadJob(t, db, id)
			assert.Equal(t, string(tc.to), got.State)
			assert.Nil(t, got.HoldReason)
			assert.Nil(t, got.HoldUntil)
			assert.Nil(t, got.HeldAt)
			assert.Equal(t, "customer", deref(got.LimitName))
			assert.Equal(t, "42", deref(got.LimitKey))
			entries := auditEntriesFor(t, db, AuditTargetJob, id)
			if tc.to == StateExpired {
				assert.Empty(t, entries)
				return
			}
			require.Len(t, entries, 1)
			assert.Contains(t, strings.ReplaceAll(string(entries[0].Details), " ", ""), `"from_state":"held"`)
		})
	}
}

func TestEveryJobViewShowsTheHoldAndTheLimit(t *testing.T) {
	t.Parallel()
	shownHoldSuite(t, sqliteOpener)
}

// shownHoldSuite reads jobs that are held for each reason, and one that is under a limit and not
// held, through every read that returns a JobView.
func shownHoldSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	parent := batchParent(t, db)
	since := time.Now().Add(-time.Minute).UTC().Truncate(time.Microsecond)
	until := since.Add(time.Hour)
	store := func(row jobRow) string {
		row.Kind, row.ParentJobID = "report", &parent
		return insertJob(t, db, row).ID
	}
	customer := &LimitKey{Name: "customer", Key: "42"}
	want := map[string]JobView{
		store(jobRow{
			State: string(StateHeld), LimitName: &customer.Name, LimitKey: &customer.Key,
			HoldReason: new("limit"), HeldAt: &since,
		}): {Limit: customer, Hold: &JobHold{Reason: HoldLimit, Name: "customer=42", Since: since}},
		store(jobRow{
			State: string(StateHeld), LimitName: new("mail-api"), LimitKey: new(""),
			HoldReason: new("limit"), HoldUntil: &until, HeldAt: &since,
		}): {Limit: &LimitKey{Name: "mail-api"}, Hold: &JobHold{Reason: HoldLimit, Name: "mail-api", Since: since, Until: &until}},
		store(jobRow{
			State: string(StateHeld), LimitName: &customer.Name, LimitKey: &customer.Key,
			HoldReason: new("due"), HoldUntil: &until, HeldAt: &since,
		}): {Limit: customer, Hold: &JobHold{Reason: HoldDue, Since: since, Until: &until}},
		store(jobRow{LimitName: &customer.Name, LimitKey: &customer.Key}): {Limit: customer},
		store(jobRow{}): {},
	}
	check := func(read string, got JobView) {
		t.Helper()
		expected, known := want[got.ID]
		require.True(t, known, "%s: a job that wasn't asked for", read)
		assert.Equal(t, expected.Limit, got.Limit, read)
		if hold := got.Hold; hold != nil {
			hold.Since = hold.Since.UTC()
			if hold.Until != nil {
				hold.Until = new(hold.Until.UTC())
			}
		}
		assert.Equal(t, expected.Hold, got.Hold, read)
	}
	for id := range want {
		view, err := FindJob(ctx, db, id)
		require.NoError(t, err)
		check("FindJob", view)
		detail, err := GetJob(ctx, db, id)
		require.NoError(t, err)
		check("GetJob", detail.JobView)
	}
	listed, err := ListJobs(ctx, db, ListJobsParams{Kind: "report"})
	require.NoError(t, err)
	assert.Len(t, listed, len(want))
	for _, view := range listed {
		check("ListJobs", view)
	}
	page, err := QueryJobs(ctx, db, JobQuery{ParentJobID: parent, Kinds: []string{"report"}})
	require.NoError(t, err)
	assert.Len(t, page.Items, len(want))
	for _, item := range page.Items {
		check("QueryJobs", item.JobView)
	}
	tree, err := JobTree(ctx, db, parent, JobTreeParams{})
	require.NoError(t, err)
	assert.Len(t, tree.Root.Children, len(want))
	for _, node := range tree.Root.Children {
		check("JobTree", node.JobView)
	}
}

// TestAHoldReadsAsJSON pins the keys of a job's limit and hold, which a job without them lacks.
func TestAHoldReadsAsJSON(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 3, 8, 14, 30, 0, 0, time.UTC)
	fields := func(view JobView) string {
		raw, err := json.Marshal(view)
		require.NoError(t, err)
		_, rest, ok := strings.Cut(string(raw), `"tags":null`)
		require.True(t, ok)
		return rest
	}
	assert.Equal(t, `}`, fields(JobView{}))
	assert.Equal(t, `,"limit":{"name":"customer","key":"42"},"hold":{"reason":"limit","name":"customer=42","since":"2026-03-08T14:30:00Z"}}`,
		fields(JobView{Limit: &LimitKey{Name: "customer", Key: "42"}, Hold: &JobHold{Reason: HoldLimit, Name: "customer=42", Since: at}}))
	assert.Equal(t, `,"limit":{"name":"mail-api"},"hold":{"reason":"due","since":"2026-03-08T14:30:00Z","until":"2026-03-08T14:30:00Z"}}`,
		fields(JobView{Limit: &LimitKey{Name: "mail-api"}, Hold: &JobHold{Reason: HoldDue, Since: at, Until: &at}}))
}

// TestHeldCountsReadTheirIndex pins the plan of the count of held jobs on SQLite: one walk of
// jobs_held, which is in the order of the queues.
func TestHeldCountsReadTheirIndex(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	for i := range 50 {
		insertJob(t, db, jobRow{Kind: "report", Queue: fmt.Sprintf("q%d", i%3)})
	}
	for _, analyzed := range []bool{false, true} {
		if analyzed {
			mustExec(t, db, "ANALYZE")
		}
		plan := sqlitePlan(t, db, heldCountsSQL)
		assert.Contains(t, plan, "INDEX jobs_held", plan)
		assert.NotContains(t, plan, "TEMP B-TREE", plan)
	}
}
