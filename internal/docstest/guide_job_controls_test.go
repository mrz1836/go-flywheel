package docstest

import (
	"context"
	"errors"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestGuideJobControlsOneJob runs the guide's single-job controls, its audit
// hook, and its read of the history: each change is one entry, and the hook's
// row commits with it.
func TestGuideJobControlsOneJob(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	_, err := db.Exec(ctx, `CREATE TABLE app_audit (target text, action text, actor text, reason text)`)
	require.NoError(t, err)
	jobID, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "fetch_report", []byte(`{}`), flywheel.InsertOpts{})
	require.NoError(t, err)

	hooked := controlsAuditHook(ctx)
	require.NoError(t, controlsReschedule(hooked, db, jobID, "u-1", time.Now().Add(time.Hour)))
	require.NoError(t, controlsCancel(hooked, db, jobID, "u-1"))
	require.NoError(t, controlsReschedule(hooked, db, jobID, "u-1", time.Now()), "a finished job is left alone")

	page, err := controlsHistory(ctx, db, jobID)
	require.NoError(t, err)
	require.Len(t, page.Entries, 2)
	assert.Equal(t, flywheel.AuditCancelled, page.Entries[0].Action)
	assert.Equal(t, "stuck behind the payments outage", page.Entries[0].Actor.Reason)
	assert.Equal(t, flywheel.AuditRescheduled, page.Entries[1].Action)
	var rows int
	require.NoError(t, db.QueryRow(ctx, `SELECT count(*) FROM app_audit WHERE target = $1`, jobID).Scan(&rows))
	assert.Equal(t, 2, rows)
}

// TestGuideJobControlsBulk runs the guide's preview and apply: the apply changes
// exactly what the preview counted, and an interrupted run carries on from where
// it stopped.
func TestGuideJobControlsBulk(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	client := flywheel.NewClient(db)
	for range 3 {
		_, err := flywheel.Enqueue(ctx, client, "fetch_report", []byte(`{}`), flywheel.InsertOpts{})
		require.NoError(t, err)
	}
	_, err := db.Exec(ctx, `UPDATE jobs SET state = 'discarded'`)
	require.NoError(t, err)

	var preview, res flywheel.BulkResult
	require.NoError(t, controlsBulkRetry(ctx, db, "incident-42", &preview, &res))
	assert.Equal(t, int64(3), preview.Changed)
	assert.Equal(t, int64(3), res.Changed)
	assert.True(t, res.Done)

	stopped, cancel := context.WithCancel(ctx)
	cancel()
	pause := flywheel.BulkSpec{Query: flywheel.JobQuery{Kinds: []string{"fetch_report"}}, Action: flywheel.BulkPause}
	pause, _, err = controlsBulkResume(stopped, db, pause)
	require.ErrorIs(t, err, context.Canceled)
	_, res, err = controlsBulkResume(ctx, db, pause)
	require.NoError(t, err)
	assert.Equal(t, int64(3), res.Changed)
}

// TestGuideJobControlsStopUndos cancels a queue by mistake, and stops the refunds it enqueued:
// a cancel by their kind leaves them alone, and one by their ids takes them.
func TestGuideJobControlsStopUndos(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	ctx := t.Context()
	mistake := time.Now().Add(-time.Minute)
	for range 2 {
		_, err := flywheel.Enqueue(ctx, flywheel.NewClient(db), "charge", []byte(`{}`), flywheel.InsertOpts{
			Queue: "charges", OnEnd: []flywheel.Continuation{{On: flywheel.EndFailure, Kind: "refund", Queue: "refunds"}},
		})
		require.NoError(t, err)
	}
	cancelBy := func(q flywheel.JobQuery) flywheel.BulkResult {
		res, err := flywheel.BulkJobs(ctx, db, flywheel.BulkSpec{Action: flywheel.BulkCancel, Query: q})
		require.NoError(t, err)
		return res
	}
	assert.EqualValues(t, 2, cancelBy(flywheel.JobQuery{Queues: []string{"charges"}}).Changed)
	assert.Equal(t, map[flywheel.BulkSkipReason]int64{flywheel.BulkSkipContinuation: 2},
		cancelBy(flywheel.JobQuery{Kinds: []string{"refund"}}).Skipped)

	var stopped flywheel.BulkResult
	require.NoError(t, controlsStopUndos(ctx, db, mistake, &stopped))
	assert.EqualValues(t, 2, stopped.Changed)
	assert.Empty(t, stopped.Skipped)
}

// controlsReschedule moves one waiting job.
func controlsReschedule(
	ctx context.Context, db flywheel.Executor, jobID, userID string, windowCloses time.Time,
) error {
	// snippet:reschedule-job
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: userID, Reason: "after the vendor window"})

	switch err := flywheel.RescheduleJob(ctx, db, jobID, windowCloses); {
	case errors.Is(err, flywheel.ErrJobRunning):
		// a runner claimed it first: let it run, or cancel it
	case errors.Is(err, flywheel.ErrJobTerminal):
		// it has already finished
	case err != nil:
		return err
	}
	// SetJobPriority(ctx, db, jobID, 10), PauseJob, ResumeJob, CancelJob,
	// RetryJob, DeleteJob, RestoreJob, and PurgeJob take the same shape.
	// end snippet
	return nil
}

// controlsBulkRetry previews a bulk retry, then applies what it previewed, and
// stores both results.
func controlsBulkRetry(
	ctx context.Context, db flywheel.Executor, operationID string, previewed, applied *flywheel.BulkResult,
) error {
	// snippet:bulk-jobs
	spec := flywheel.BulkSpec{
		Query:  flywheel.JobQuery{Kinds: []string{"fetch_report"}, States: []flywheel.JobState{flywheel.StateDiscarded}},
		Action: flywheel.BulkRetry,
		Retry:  flywheel.RetryOpts{Force: true, ResetAttempts: true},
		DryRun: true,
	}
	preview, err := flywheel.BulkJobs(ctx, db, spec)
	// preview.Matched jobs matched; preview.Changed would change; preview.Skipped by reason;
	// preview.ByState and preview.ByKind; preview.Sample, the 20 newest it would change.
	if err != nil || preview.Matched == 0 {
		return err // nothing matched, so there is nothing to pin an apply to
	}

	spec.DryRun = false
	spec.MaxJobs = int(preview.Matched) // never more than the preview counted
	spec.MaxID = preview.ResumeAfter    // never a job enqueued after the preview
	spec.OperationID = operationID      // recorded on every entry
	spec.Stagger = 10 * time.Minute     // spread the retried jobs' due times
	res, err := flywheel.BulkJobs(ctx, db, spec)
	// end snippet
	*previewed, *applied = preview, res
	return err
}

// controlsBulkResume runs spec, and returns it set to carry on when the run was
// interrupted.
func controlsBulkResume(
	ctx context.Context, db flywheel.Executor, spec flywheel.BulkSpec,
) (flywheel.BulkSpec, flywheel.BulkResult, error) {
	// snippet:bulk-resume
	res, err := flywheel.BulkJobs(ctx, db, spec)
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		spec.After = res.ResumeAfter // keep it: a later call with it carries on from here
	}
	// end snippet
	return spec, res, err
}

// controlsStopUndos cancels the refunds that were enqueued since the mistake, and stores the
// result.
func controlsStopUndos(ctx context.Context, db flywheel.Executor, mistake time.Time, stopped *flywheel.BulkResult) error {
	// snippet:stop-the-undos
	if err := flywheel.PauseQueue(ctx, db, "refunds"); err != nil {
		return err
	}
	undos := flywheel.JobQuery{
		Kinds: []string{"refund"}, CreatedFrom: mistake, Limit: flywheel.MaxReadLimit,
		States: []flywheel.JobState{flywheel.StateAvailable, flywheel.StateRetryable, flywheel.StateScheduled, flywheel.StateHeld},
	}
	page, err := flywheel.QueryJobs(ctx, db, undos) // page.NextCursor, as undos.Cursor, reads the next
	if err != nil {
		return err
	}
	stop := flywheel.BulkSpec{Action: flywheel.BulkCancel}
	for _, undo := range page.Items {
		stop.IDs = append(stop.IDs, undo.ID) // GetJob has the job it would undo, as SourceJobID
	}
	res, err := flywheel.BulkJobs(ctx, db, stop) // then ResumeQueue
	// end snippet
	*stopped = res
	return err
}

// controlsCancel cancels one job as a user.
func controlsCancel(ctx context.Context, db flywheel.Executor, jobID, userID string) error {
	// snippet:with-actor
	ctx = flywheel.WithActor(ctx, flywheel.Actor{
		Type:   flywheel.ActorUser,
		ID:     userID,
		Reason: "stuck behind the payments outage",
		Source: "admin-console",
	})
	err := flywheel.CancelJob(ctx, db, jobID) // one "cancelled" entry, from the state the job was in
	// end snippet
	return err
}

// controlsAuditHook returns ctx with a hook that writes the host's own record.
func controlsAuditHook(ctx context.Context) context.Context {
	// snippet:audit-hook
	ctx = flywheel.WithAuditHook(ctx, func(ctx context.Context, tx flywheel.Executor, entries []flywheel.AuditEntry) error {
		for _, e := range entries {
			_, err := tx.Exec(ctx, `INSERT INTO app_audit (target, action, actor, reason) VALUES ($1, $2, $3, $4)`,
				e.TargetID, string(e.Action), e.Actor.ID, e.Actor.Reason)
			if err != nil {
				return err
			}
		}
		return nil
	})
	// end snippet
	return ctx
}

// controlsHistory reads one job's history.
func controlsHistory(ctx context.Context, db flywheel.Executor, jobID string) (flywheel.AuditPage, error) {
	// snippet:list-audit
	page, err := flywheel.ListAudit(ctx, db, flywheel.ListAuditParams{
		TargetType: flywheel.AuditTargetJob, TargetID: jobID, Limit: 20,
	})
	// page.Entries newest first; pass page.NextCursor as Cursor for the next page.
	// end snippet
	return page, err
}
