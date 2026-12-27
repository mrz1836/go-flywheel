package docstest

import (
	"context"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGuideReplay runs the guide's two replays over discarded jobs: each
// returns its job to available with a restored budget, and the window leaves an
// older failure alone.
func TestGuideReplay(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	client := flywheel.NewClient(db)
	parentID, err := flywheel.Enqueue(ctx, client, "fan_out", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)

	outageStart := time.Now().UTC().Add(-time.Hour)
	discarded := func(parent *string, finalizedAt time.Time) string {
		t.Helper()
		id, err := flywheel.Enqueue(ctx, client, "fetch_report", []byte(`{}`),
			flywheel.InsertOpts{Parent: parent, MaxAttempts: 5})
		require.NoError(t, err)
		_, err = db.Exec(ctx, `UPDATE jobs SET state = 'discarded', attempt = 5, finalized_at = $1 WHERE id = $2`,
			finalizedAt, id)
		require.NoError(t, err)
		return id
	}
	child := discarded(&parentID, outageStart.Add(-time.Hour))
	old := discarded(nil, outageStart.Add(-time.Hour))
	recent := discarded(nil, outageStart.Add(time.Minute))

	res, err := replayChildren(ctx, db, parentID)
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.Changed)
	res, err = replayWindow(ctx, db, outageStart)
	require.NoError(t, err)
	assert.Equal(t, int64(1), res.Changed)

	for id, want := range map[string]struct {
		state       flywheel.JobState
		maxAttempts int
	}{
		child:  {flywheel.StateAvailable, 10}, // attempt 5 plus the job's max_attempts
		recent: {flywheel.StateAvailable, 8},  // attempt 5 plus the budget of 3
		old:    {flywheel.StateDiscarded, 5},
	} {
		job, err := flywheel.FindJob(ctx, db, id)
		require.NoError(t, err)
		assert.Equal(t, string(want.state), job.State)
		assert.Equal(t, want.maxAttempts, job.MaxAttempts)
		assert.Equal(t, 5, job.Attempt, "a replay never rewinds the attempt")
	}
}

// replayChildren replays the failed children of one parent.
func replayChildren(ctx context.Context, db flywheel.Executor, parentID string) (flywheel.ScopeResult, error) {
	// snippet:replay-by-parent
	res, err := flywheel.ReplayByParent(ctx, db, parentID, flywheel.ReplayOpts{
		RetryOpts: flywheel.RetryOpts{ResetAttempts: true}, // restore the retry budget
		Stagger:   5 * time.Minute,                         // spread arrivals over five minutes
	})
	// res.Changed replayed; res.SkippedTerminal left as they were; res.SkippedRunning left in flight;
	// res.SkippedActiveKey left terminal because their UniqueActiveKey was already held.
	// end snippet
	return res, err
}

// replayWindow replays one kind's failures since an outage began.
func replayWindow(ctx context.Context, db flywheel.Executor, outageStart time.Time) (flywheel.ScopeResult, error) {
	// snippet:replay-window
	// One kind, bounded to the outage window, with three attempts each.
	res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
		RetryOpts:   flywheel.RetryOpts{ResetAttempts: true, Budget: 3},
		Kinds:       []string{"fetch_report"},
		FailedSince: outageStart,
	})
	// end snippet
	return res, err
}

// TestGuideReplayFindsWhatWasUndone runs the guide's query: it finds the failure that has an
// undo, with the undo's state, and leaves out one that has none.
func TestGuideReplayFindsWhatWasUndone(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx, client := t.Context(), flywheel.NewClient(db)
	fail := func(onEnd ...flywheel.Continuation) string {
		t.Helper()
		id, err := flywheel.Enqueue(ctx, client, "charge_invoice", []byte(`{}`), flywheel.InsertOpts{OnEnd: onEnd})
		require.NoError(t, err)
		require.NoError(t, flywheel.CancelJob(ctx, db, id))
		return id
	}
	undone := fail(flywheel.Continuation{On: flywheel.EndFailure, Kind: "refund_invoice"})
	fail()

	rows, err := db.Query(ctx, docQuery(t, "docs/guides/replay.md", `name="has-it-been-undone"`))
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var found []string
	for rows.Next() {
		var id, kind, state string
		require.NoError(t, rows.Scan(&id, &kind, &state))
		found = append(found, id+" "+kind+" "+state)
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, []string{undone + " refund_invoice available"}, found)
}
