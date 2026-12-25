package docstest

import (
	"context"
	"errors"
	"slices"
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
	ctx = flywheel.WithActor(ctx, flywheel.Actor{Type: flywheel.ActorUser, ID: operator, Reason: "replay the payments outage"})
	spec := flywheel.BulkSpec{
		Query: flywheel.JobQuery{
			Kinds:         []string{"charge_card"},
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
			States: []flywheel.JobState{flywheel.StateAvailable, flywheel.StateRetryable, flywheel.StateScheduled},
		},
		Action: flywheel.BulkPause,
	})
	// end snippet
	_ = res
	return err
}
