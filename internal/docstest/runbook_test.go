package docstest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// runbook is the operator's guide whose marked Go blocks this file compiles.
const runbook = "docs/RUNBOOK.md"

// TestRunbookSnippetsCompile proves every Go block the runbook marks
// `<!-- snippet:NAME -->` is code this file compiles: it equals, with tabs read
// as four spaces, the region between `// snippet:NAME` and `// end snippet` in
// one of the functions below. Every region is in the runbook too, so none is
// compiled for nothing.
func TestRunbookSnippetsCompile(t *testing.T) {
	t.Parallel()
	requireSnippetsCompiled(t, runbook, "runbook_test.go")
}

// docQuery returns the first SQL block of a page after the text after, without its semicolon.
func docQuery(t *testing.T, page, after string) string {
	t.Helper()
	raw, err := os.ReadFile(page) //nolint:gosec // a page of this repository
	require.NoError(t, err)
	_, rest, found := strings.Cut(string(raw), after)
	require.True(t, found)
	_, rest, found = strings.Cut(rest, "```sql\n")
	require.True(t, found)
	query, _, found := strings.Cut(rest, ";\n```")
	require.True(t, found)
	return query
}

// TestRunbookQueryFindsWhatNeverRan runs the page's query for the jobs whose continuations
// never ran. An older release is played by an UPDATE, which ends a job as that one does. A job
// that this release ended has what follows it, and one that nothing follows is none of them.
func TestRunbookQueryFindsWhatNeverRan(t *testing.T) {
	t.Parallel()
	query := docQuery(t, runbook, "**4. Look for jobs whose continuations never ran.**")
	db := flywheeltest.NewDB(t)
	ctx, client := t.Context(), flywheel.NewClient(db)
	charge := func(kind string, onEnd ...flywheel.Continuation) string {
		id, err := flywheel.Enqueue(ctx, client, kind, []byte(`{}`), flywheel.InsertOpts{OnEnd: onEnd})
		require.NoError(t, err)
		return id
	}
	refund := flywheel.Continuation{On: flywheel.EndFailure, Kind: "refund"}
	lost, followed, plain := charge("charge", refund), charge("charge", refund), charge("report")
	batch, err := flywheel.InsertBatch(ctx, client, flywheel.BatchSpec{
		Items: []flywheel.BatchItem{{Kind: "page", Args: []byte(`{}`)}},
		OnEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble", Args: struct{}{}}},
	})
	require.NoError(t, err)
	require.NoError(t, flywheel.CancelJob(ctx, db, followed))
	for _, id := range []string{lost, plain, batch.IDs[0]} {
		_, err := db.Exec(ctx, `UPDATE jobs SET state = 'discarded', finalized_at = updated_at WHERE id = $1`, id)
		require.NoError(t, err)
	}

	rows, err := db.Query(ctx, `SELECT id FROM (`+query+`) AS unfollowed`)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()
	var got []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		got = append(got, id)
	}
	require.NoError(t, rows.Err())
	assert.ElementsMatch(t, []string{lost, batch.BatchID}, got)
}

// TestRunbookDeletesABatch deletes a batch whose items have an undo each. While one of those
// waits its item stays, and so does the batch's own row, so that the call can be made again.
func TestRunbookDeletesABatch(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	undo := []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "undo_page"}}
	batch, err := flywheel.InsertBatch(ctx, flywheel.NewClient(db), flywheel.BatchSpec{
		Items: []flywheel.BatchItem{
			{Kind: "page", Args: []byte(`{}`), Opts: flywheel.InsertOpts{OnEnd: undo}},
			{Kind: "page", Args: []byte(`{}`), Opts: flywheel.InsertOpts{OnEnd: undo}},
		},
		OnEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "assemble", Args: struct{}{}}},
	})
	require.NoError(t, err)
	left := func(q flywheel.JobQuery) int64 {
		t.Helper()
		count, err := flywheel.CountJobs(ctx, db, q)
		require.NoError(t, err)
		return count.N
	}
	require.ErrorContains(t, runbookDeleteBatch(ctx, db, batch.BatchID), "not_terminal:2")
	_, err = flywheel.CancelByParent(ctx, db, batch.BatchID, flywheel.ScopeOpts{})
	require.NoError(t, err)
	require.ErrorContains(t, runbookDeleteBatch(ctx, db, batch.BatchID), "not_terminal:1", "what follows the batch waits")
	_, err = flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{
		Action: flywheel.BulkCancel, Query: flywheel.JobQuery{SourceJobID: batch.BatchID},
	})
	require.NoError(t, err)

	require.ErrorContains(t, runbookDeleteBatch(ctx, db, batch.BatchID), "still_needed:2", "the undos of the items wait")
	require.EqualValues(t, 2, left(flywheel.JobQuery{ParentJobID: batch.BatchID}))
	_, err = flywheel.FindJob(ctx, db, batch.BatchID)
	require.NoError(t, err, "the batch's own row goes last")

	_, err = db.Exec(ctx, `UPDATE jobs SET state = 'succeeded', finalized_at = updated_at WHERE kind = 'undo_page'`)
	require.NoError(t, err)
	for range 2 { // the second call finds nothing left to do
		require.NoError(t, runbookDeleteBatch(ctx, db, batch.BatchID))
	}
	assert.EqualValues(t, 2, left(flywheel.JobQuery{}), "the undos stay")
	assert.EqualValues(t, 2, left(flywheel.JobQuery{Kinds: []string{"undo_page"}}))
}

// runbookDeleteBatch deletes a batch that has been given up.
func runbookDeleteBatch(ctx context.Context, db flywheel.Executor, batchID string) error {
	// snippet:delete-batch
	for _, part := range []flywheel.JobQuery{{SourceJobID: batchID}, {ParentJobID: batchID}} { // what followed it, and its items
		res, err := flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{Action: flywheel.BulkDelete, Query: part})
		if err != nil {
			return err
		}
		if len(res.Skipped) > 0 { // such as map[still_needed:3]: the undos of three items have not finished
			return fmt.Errorf("jobs of the batch %s can't be deleted yet: %v", batchID, res.Skipped)
		}
	}
	if err := flywheel.DeleteJob(ctx, db, batchID); !errors.Is(err, flywheel.ErrJobNotFound) {
		return err
	}
	return nil // an earlier run deleted it
	// end snippet
}

// The bulk snippets compile here and run nowhere: BulkJobs and Replay are tested
// in their own package.
var (
	_ = runbookBulkRetry
	_ = runbookReplayKind
	_ = runbookHoldKind
)

// TestRunbookEmergencyStop runs the runbook's emergency stop and restart: the
// stop pauses every queue and schedule, one it finds only in the runners'
// configuration or on a schedule included; a second stop changes nothing; and
// the restart resumes what the stop paused and leaves an earlier pause alone.
func TestRunbookEmergencyStop(t *testing.T) {
	t.Parallel()
	const (
		stop    = "emergency stop: incident 42"
		earlier = "provider outage"
	)
	db := flywheeltest.NewDB(t)
	ctx := t.Context()

	_, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "send_invoice", []byte(`{}`), flywheel.InsertOpts{Queue: "invoices"})
	require.NoError(t, err)
	overdue := time.Now().UTC().Add(-time.Hour)
	testkit.InstallPeriodic(t, db, "nightly-report", "send_report", overdue)
	testkit.InstallPeriodic(t, db, "weekly-digest", "send_digest", overdue)

	before := flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: "someone-else", Reason: earlier})
	require.NoError(t, flywheel.PauseQueue(before, db, "mail"))
	require.NoError(t, flywheel.PausePeriodic(before, db, "weekly-digest"))

	require.NoError(t, runbookEmergencyStop(ctx, db, "operator", stop, []string{"exports", "invoices"}))
	assert.Equal(t, map[string]string{"exports": stop, "invoices": stop, "mail": earlier, "periodic": stop},
		pausedQueues(t, db), "every queue is paused, each under the reason that paused it first")
	assert.Equal(t, map[string]string{"nightly-report": stop, "weekly-digest": earlier}, pausedSchedules(t, db))

	recorded := auditCount(t, db)
	require.NoError(t, runbookEmergencyStop(ctx, db, "operator", stop, []string{"exports", "invoices"}))
	assert.Equal(t, recorded, auditCount(t, db), "stopping again records nothing")

	restarted := time.Now().UTC()
	require.NoError(t, runbookEmergencyRestart(ctx, db, "operator", stop))
	assert.Equal(t, map[string]string{"mail": earlier}, pausedQueues(t, db), "the earlier pause survives the restart")
	assert.Equal(t, map[string]string{"weekly-digest": earlier}, pausedSchedules(t, db))
	schedules, err := flywheel.ListPeriodics(ctx, db)
	require.NoError(t, err)
	for _, s := range schedules {
		if s.Slug == "nightly-report" {
			assert.True(t, s.NextRunAt.After(restarted), "a resumed schedule drops the fires it missed")
		}
	}
}

// pausedQueues returns the reason each paused queue was paused for, by queue.
func pausedQueues(t *testing.T, db flywheel.Executor) map[string]string {
	t.Helper()
	queues, err := flywheel.ListQueues(t.Context(), db)
	require.NoError(t, err)
	paused := map[string]string{}
	for _, q := range queues {
		if q.IsPaused {
			paused[q.Queue] = q.PausedBy.Reason
		}
	}
	return paused
}

// pausedSchedules returns the reason each paused schedule was paused for, by
// slug.
func pausedSchedules(t *testing.T, db flywheel.Executor) map[string]string {
	t.Helper()
	schedules, err := flywheel.ListPeriodics(t.Context(), db)
	require.NoError(t, err)
	paused := map[string]string{}
	for _, s := range schedules {
		if s.Paused {
			paused[s.Slug] = s.PausedBy.Reason
		}
	}
	return paused
}

// auditCount returns how many entries the control history holds.
func auditCount(t *testing.T, db flywheel.Executor) int {
	t.Helper()
	page, err := flywheel.ListAudit(t.Context(), db, flywheel.ListAuditParams{Limit: flywheel.MaxReadLimit})
	require.NoError(t, err)
	return len(page.Entries)
}

// runbookEmergencyStop pauses every queue, those the runners are configured with
// included, and every schedule.
func runbookEmergencyStop(ctx context.Context, db flywheel.Executor, operator, reason string, configured []string) error {
	// snippet:emergency-stop
	// reason names this incident, and no other pause uses it: the restart matches on it.
	// configured is every queue your runners claim.
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: reason})
	queues := slices.Clone(configured)
	listed, listErr := flywheel.ListQueues(ctx, db)
	for _, q := range listed {
		queues = append(queues, q.Queue)
	}
	schedules, schedulesErr := flywheel.ListPeriodics(ctx, db)
	for _, s := range schedules {
		queues = append(queues, s.Queue)
	}

	errs := []error{listErr, schedulesErr} // one failure must not leave the rest running
	slices.Sort(queues)
	for _, q := range slices.Compact(queues) {
		errs = append(errs, flywheel.PauseQueue(ctx, db, q))
	}
	for _, s := range schedules {
		errs = append(errs, flywheel.PausePeriodic(ctx, db, s.Slug))
	}
	return errors.Join(errs...) // nil when everything is paused; safe to run again
	// end snippet
}

// runbookEmergencyRestart resumes the queues and schedules paused for reason.
func runbookEmergencyRestart(ctx context.Context, db flywheel.Executor, operator, reason string) error {
	// snippet:emergency-restart
	// reason is the one the stop was given.
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: "restart after " + reason})
	queues, queuesErr := flywheel.ListQueues(ctx, db)
	schedules, schedulesErr := flywheel.ListPeriodics(ctx, db)

	errs := []error{queuesErr, schedulesErr}
	for _, q := range queues {
		if q.IsPaused && q.PausedBy.Reason == reason {
			errs = append(errs, flywheel.ResumeQueue(ctx, db, q.Queue))
		}
	}
	for _, s := range schedules {
		if s.Paused && s.PausedBy.Reason == reason {
			errs = append(errs, flywheel.ResumePeriodic(ctx, db, s.Slug))
		}
	}
	return errors.Join(errs...)
	// end snippet
}

// runbookBulkRetry previews a bulk retry of an outage's failures, then applies
// exactly what the preview saw.
func runbookBulkRetry(
	ctx context.Context, db flywheel.Executor, operator, incidentID string, outageStart, outageEnd time.Time,
) error {
	// snippet:bulk-preview
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: "replay the mail outage"})
	spec := flywheel.BulkSpec{
		Query: flywheel.JobQuery{
			Kinds:         []string{"send_invoice"},
			States:        []flywheel.JobState{flywheel.StateDiscarded},
			FinalizedFrom: outageStart,
			FinalizedTo:   outageEnd,
			ErrorClasses:  []flywheel.ErrorClass{flywheel.ErrorTransient},
		},
		Action: flywheel.BulkRetry,
		Retry:  flywheel.RetryOpts{Force: true, ResetAttempts: true, Budget: 3},
		DryRun: true,
	}
	preview, err := flywheel.BulkJobs(ctx, db, spec)
	// end snippet
	if err != nil {
		return err
	}
	// snippet:bulk-apply
	if preview.Matched == 0 {
		return nil // nothing to retry, and nothing to pin an apply to
	}
	spec.DryRun = false
	spec.MaxJobs = int(preview.Matched) // never more than the preview counted
	spec.MaxID = preview.ResumeAfter    // never a job enqueued since
	spec.OperationID = incidentID       // on every entry the run writes
	spec.Stagger = 15 * time.Minute     // the cohort arrives over fifteen minutes
	res, err := flywheel.BulkJobs(ctx, db, spec)
	// end snippet
	_ = res
	return err
}

// runbookReplayKind replays the jobs of a kind discarded since an incident
// began.
func runbookReplayKind(ctx context.Context, db flywheel.Executor, incidentStart time.Time) error {
	// snippet:replay-kind
	res, err := flywheel.Replay(ctx, db, flywheel.ReplayOpts{
		Kinds:       []string{"the_kind"},
		FailedSince: incidentStart,
	})
	// end snippet
	_ = res
	return err
}

// runbookHoldKind pauses the waiting jobs of one kind.
func runbookHoldKind(ctx context.Context, db flywheel.Executor) error {
	// snippet:hold-kind
	res, err := flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{
		Query: flywheel.JobQuery{
			Kinds:  []string{"charge_card"},
			States: []flywheel.JobState{flywheel.StateAvailable, flywheel.StateRetryable, flywheel.StateScheduled, flywheel.StateHeld},
		},
		Action: flywheel.BulkPause,
	})
	// end snippet
	_ = res
	return err
}
