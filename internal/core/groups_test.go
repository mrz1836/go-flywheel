package core

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// childFollowUps builds n Parent child follow-ups of the given kind.
func childFollowUps(childKind string, n int) []FollowUp {
	fus := make([]FollowUp, n)
	for i := range fus {
		fus[i] = FollowUp{Kind: childKind, Parent: true, Args: map[string]int{"i": i}}
	}
	return fus
}

// claimOneFrom claims exactly one job from the named queue.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first helper convention
func claimOneFrom(t testing.TB, d Driver, ctx context.Context, queue string) RawJob {
	t.Helper()
	batch, err := d.Dequeue(ctx, []string{queue}, AnyClass, true, 1, time.Minute)
	require.NoError(t, err)
	require.Len(t, batch, 1, "a job must be claimable from %q", queue)
	return batch[0]
}

// claimOne claims one job from the default queue.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first helper convention
func claimOne(t testing.TB, d Driver, ctx context.Context) RawJob {
	return claimOneFrom(t, d, ctx, "default")
}

// finalizeJob runs the stub-and-finalize half of a claim for raw.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first helper convention
func finalizeJob(t testing.TB, d Driver, ctx context.Context, raw RawJob, result Result, workErr error) FinalizeOutcome {
	t.Helper()
	out, err := stubAndFinalize(ctx, d, raw, result, workErr)
	require.NoError(t, err)
	return out
}

// stubAndFinalize is finalizeJob returning its error, for a goroutine, which
// may not end the test.
func stubAndFinalize(ctx context.Context, d Driver, raw RawJob, result Result, workErr error) (FinalizeOutcome, error) {
	runID := ids.NewID()
	if err := d.InsertRunStub(ctx, runID, raw, time.Now(), "local", "exec"); err != nil {
		return FinalizeOutcome{}, err
	}
	return d.Finalize(ctx, raw, runID, result, workErr, time.Now())
}

// declareGroup seeds a parent, claims it, and finalizes it with childCount children of
// childKind and a continuation of contKind after them. It returns the parent id;
// afterwards the children are available on the default queue.
//
//nolint:revive // ctx-as-second-arg matches the testing.TB-first helper convention
func declareGroup(t testing.TB, d Driver, db Executor, ctx context.Context, childKind, contKind string, childCount int) string {
	t.Helper()
	ids := seedClaimable(t, db, 1)
	parent := claimOneFrom(t, d, ctx, "default")
	require.Equal(t, ids[0], parent.ID)
	finalizeJob(t, d, ctx, parent, Result{
		FollowUps:     childFollowUps(childKind, childCount),
		OnChildrenEnd: []Continuation{{On: EndAny, Kind: contKind}},
	}, nil)
	return parent.ID
}

// countJobsOfKind counts non-deleted jobs of a kind.
func countJobsOfKind(t testing.TB, db Executor, kind string) int64 {
	t.Helper()
	return countRows(t, db, "jobs WHERE kind = $1 AND deleted_at IS NULL", kind)
}

// permanentErr is a permanent-classified error, so one finalize discards the job.
func permanentErr() error {
	return &classifiedError{cause: errors.New("permanent boom"), class: ErrorPermanent}
}

func TestGroupEndsWithItsLastChild(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	parent := declareGroup(t, d, db, ctx, "child", "finalize", 3)

	bp, err := Progress(ctx, db, parent)
	require.NoError(t, err)
	assert.Equal(t, 3, bp.Total, "the parent has three children")
	assert.EqualValues(t, 0, countJobsOfKind(t, db, "finalize"), "no continuation before the children finish")

	// The first two children finalize, and the group is still open.
	for range 2 {
		finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	}
	assert.EqualValues(t, 0, countJobsOfKind(t, db, "finalize"), "the group waits for the last child")

	// The last child ends the group, and the continuation is enqueued once.
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	assertGroupEnded(t, db, parent)

	bp, err = Progress(ctx, db, parent)
	require.NoError(t, err)
	assert.Equal(t, 3, bp.Total, "the continuation is no child of the parent")
}

// TestGroupEndsHoweverItsChildrenEnd proves a half-failed group is followed too. The
// three children end succeeded, discarded, and cancelled, and the group ends with the
// last of them.
func TestGroupEndsHoweverItsChildrenEnd(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	declareGroup(t, d, db, ctx, "child", "finalize", 3)

	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)            // succeeded
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, permanentErr()) // discarded
	assert.EqualValues(t, 0, countJobsOfKind(t, db, "finalize"), "two of three have ended")
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{Cancel: true}, nil) // cancelled

	assert.EqualValues(t, 1, countJobsOfKind(t, db, "finalize"),
		"the group ends when its last child ends in any way")
}

// TestGroupWaitsForARetryingChild proves a child that retries keeps the group open: it
// is still pending, so the group ends only once that child does.
func TestGroupWaitsForARetryingChild(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	declareGroup(t, d, db, ctx, "child", "finalize", 2)

	// Child A retries with a negligible backoff so it is immediately re-claimable.
	a := claimOne(t, d, ctx)
	finalizeJob(t, d, ctx, a, Result{},
		&classifiedError{cause: errors.New("transient"), class: ErrorTransient, retryDelay: time.Nanosecond})
	// Child B succeeds. The group must not end: A is retryable, and still live.
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	assert.EqualValues(t, 0, countJobsOfKind(t, db, "finalize"), "a retryable child keeps the group open")

	// A's retry succeeds, and with it the group ends.
	require.Eventually(t, func() bool {
		batch, err := d.Dequeue(ctx, []string{"default"}, AnyClass, true, 1, time.Minute)
		require.NoError(t, err)
		if len(batch) == 0 {
			return false
		}
		finalizeJob(t, d, ctx, batch[0], Result{}, nil)
		return true
	}, 2*time.Second, 5*time.Millisecond, "the retrying child must become claimable")

	assert.EqualValues(t, 1, countJobsOfKind(t, db, "finalize"), "the group ends once the retry completes")
}

// TestContinuationsEndEndsNoGroup proves that the end of a continuation doesn't end the
// group it follows again: it is no child of the parent.
func TestContinuationsEndEndsNoGroup(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	parent := declareGroup(t, d, db, ctx, "child", "finalize", 2)
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	assertGroupEnded(t, db, parent)

	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)
	assert.EqualValues(t, 1, countJobsOfKind(t, db, "finalize"), "the continuation's own end enqueues nothing")
}

func TestContinuationInheritsTheParentsRouting(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	// A parent on a bespoke queue/class/priority, with a continuation that overrides none.
	now := time.Now().Add(-time.Minute)
	seedJob(t, db, jobRow{
		ID: "P", Kind: "coordinator", Queue: "special", ExecutorClass: "gpu", Priority: 5,
		State: string(StateAvailable), MaxAttempts: 5, ScheduledAt: now,
	})
	parent := claimOneFrom(t, d, ctx, "special")
	finalizeJob(t, d, ctx, parent, Result{
		FollowUps:     childFollowUps("child", 1),
		OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}}, // no queue/class/priority overrides
	}, nil)

	// The one child (on the default queue) ends the group.
	finalizeJob(t, d, ctx, claimOne(t, d, ctx), Result{}, nil)

	var cont jobRow
	require.NoError(t, db.QueryRow(ctx, `SELECT `+allJobColumns+` FROM jobs WHERE kind = $1 AND deleted_at IS NULL
		ORDER BY id LIMIT 1`, "finalize").Scan(jobRowDest(&cont)...))
	assert.Equal(t, "special", cont.Queue, "the continuation inherits the parent's queue")
	assert.Equal(t, "gpu", cont.ExecutorClass, "and its executor class")
	assert.Equal(t, 5, cont.Priority, "and its priority")
}

func TestChildrenEndWithoutChildrenIsRefused(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	seedClaimable(t, db, 1)
	parent := claimOne(t, d, ctx)
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(ctx, runID, parent, time.Now(), "local", "exec"))
	// FollowUps present, but none is a Parent child: there is no group to follow.
	_, err := d.Finalize(ctx, parent, runID, Result{
		FollowUps:     []FollowUp{{Kind: "sibling"}},
		OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}},
	}, nil, time.Now())
	require.ErrorIs(t, err, ErrNoChildren)
}

func TestContinuationWithoutAKindIsRefused(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	seedClaimable(t, db, 1)
	parent := claimOne(t, d, ctx)
	runID := ids.NewID()
	require.NoError(t, d.InsertRunStub(ctx, runID, parent, time.Now(), "local", "exec"))
	_, err := d.Finalize(ctx, parent, runID, Result{
		FollowUps:     childFollowUps("child", 1),
		OnChildrenEnd: []Continuation{{On: EndAny, Kind: ""}},
	}, nil, time.Now())
	require.ErrorIs(t, err, ErrValidation)
	assert.EqualValues(t, 0, countJobsOfKind(t, db, "child"), "the whole finalize rolled back: no children enqueued")
	assert.Equal(t, string(StateRunning), jobState(t, db, parent.ID), "and the parent is not advanced")
}

// TestGroupEndsOnceInAnyOrder drives a whole group serially through
// a mix of terminal outcomes, fifty times, asserting the continuation lands exactly
// once each time. The concurrent form is
// TestGroupEndsOnceUnderConcurrentChaos; the serial loop pins the state
// machine by itself.
func TestGroupEndsOnceInAnyOrder(t *testing.T) {
	t.Parallel()
	for rep := range 50 {
		db := newDB(t)
		d := mustSQLiteDriver(t, db)
		ctx := context.Background()

		declareGroup(t, d, db, ctx, "child", "finalize", 6)
		// A mix: some succeed, one discards, one cancels; order varies by repetition.
		outcomes := []func(RawJob){
			func(r RawJob) { finalizeJob(t, d, ctx, r, Result{}, nil) },
			func(r RawJob) { finalizeJob(t, d, ctx, r, Result{}, nil) },
			func(r RawJob) { finalizeJob(t, d, ctx, r, Result{}, permanentErr()) },
			func(r RawJob) { finalizeJob(t, d, ctx, r, Result{}, nil) },
			func(r RawJob) { finalizeJob(t, d, ctx, r, Result{Cancel: true}, nil) },
			func(r RawJob) { finalizeJob(t, d, ctx, r, Result{}, nil) },
		}
		for i := range 6 {
			outcomes[(i+rep)%len(outcomes)](claimOne(t, d, ctx))
		}
		require.EqualValues(t, 1, countJobsOfKind(t, db, "finalize"),
			"rep %d: the group ends exactly once regardless of outcome order", rep)
	}
}

// TestCorruptListsAreErrors proves that a list in jobs.on_end or jobs.on_children_end
// that doesn't decode is an error, rather than an end that nothing follows.
func TestCorruptListsAreErrors(t *testing.T) {
	t.Parallel()
	_, err := onEndOf([]byte("not json"))
	require.ErrorContains(t, err, "read on_end")
	_, err = childrenEndOf([]byte(`{"next":7}`))
	require.ErrorContains(t, err, "read on_children_end")
}

// TestChildOfAPrunedParentEnds proves that a vanished parent has no group to end: a
// child whose parent_job_id points at a row retention has already pruned finalizes
// cleanly.
func TestChildOfAPrunedParentEnds(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	d := mustSQLiteDriver(t, db)
	ctx := context.Background()

	ghost := "pruned-parent"
	seedJob(t, db, jobRow{
		ID: "orphan", Kind: "child", Queue: "default", ExecutorClass: "local",
		State: string(StateAvailable), MaxAttempts: 5, ScheduledAt: time.Now().Add(-time.Minute),
		ParentJobID: &ghost, Args: jsonText("{}"),
	})

	raw := claimOne(t, d, ctx)
	require.Equal(t, "orphan", raw.ID)
	require.NotNil(t, raw.ParentJobID, "the claimed child carries its dangling parent id")

	// The first look at the parent finds no row, so the child still finalizes cleanly.
	finalizeJob(t, d, ctx, raw, Result{}, nil)
	assert.Equal(t, string(StateSucceeded), jobState(t, db, "orphan"),
		"a child of a pruned parent still reaches its terminal state")
}
