package core

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// RescheduleJob moves a waiting job — available, retryable, scheduled, or
// paused — to another time, keeping its state: it sets scheduled_at to at, as
// given (as InsertOpts.ScheduleAt is), and updated_at. A time in the past makes
// an available job claimable at once; a paused job stays paused until
// ResumeJob. A zero at is refused with a *ValidationError naming "at".
//
// It never touches a running job: a running job is refused with ErrJobRunning,
// and a job that has reached a terminal state with ErrJobTerminal, each left
// exactly as it was. It returns ErrJobNotFound when no live job has the id.
//
// It runs in a transaction of its own — a savepoint when db is a caller's
// transaction — in which it reads the job under a row lock (FOR NO KEY UPDATE on
// PostgreSQL), refuses from the state it read, and writes one AuditRescheduled
// entry to the control history: attributed to the context's actor (WithActor;
// the system when there is none), with the state the job was in (from_state)
// and its old and new scheduled_at (from, to) in UTC. A refused call writes
// nothing, and a caller's rollback removes the entry with the change. An actor
// the history can't record is refused with a *ValidationError before anything
// is read.
func RescheduleJob(ctx context.Context, db Executor, id string, at time.Time) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if at.IsZero() {
		return newValidationError("at", "is required")
	}
	return controlJob(ctx, db, actor, "reschedule", AuditRescheduled, id, waitingStates(),
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
			// A paused job stays paused, and a job due later is found by polling.
			wakes := wakeupsFrom(ctx) != nil && JobState(job.State) != StatePaused && !at.After(processNow(ctx))
			upd := map[string]any{"scheduled_at": at, "updated_at": now.value()}
			changed, err := updateLockedJob(ctx, ex, job, upd, wakes)
			if err != nil {
				return nil, false, err
			}
			if wakes {
				noteRunnable(ctx, ex, changed.Queue)
			}
			return map[string]any{
				"from_state": job.State,
				"from":       job.ScheduledAt.UTC().Format(time.RFC3339Nano),
				"to":         at.UTC().Format(time.RFC3339Nano),
			}, true, nil
		})
}

// SetJobPriority gives a waiting job — available, retryable, scheduled, or
// paused — another priority, keeping its state: it sets priority and
// updated_at. A runner claims the lowest priority first, as it does for
// InsertOpts.Priority. A priority below 1 is refused with a *ValidationError
// naming "priority". Setting the priority the job already has changes nothing,
// updated_at included, and records nothing.
//
// It never touches a running job: a running job is refused with ErrJobRunning,
// and a job that has reached a terminal state with ErrJobTerminal, each left
// exactly as it was. It returns ErrJobNotFound when no live job has the id.
//
// It reads the job under a row lock in a transaction of its own, as
// RescheduleJob does, and writes one AuditReprioritized entry, with the state
// the job was in (from_state) and its old and new priority (from, to).
func SetJobPriority(ctx context.Context, db Executor, id string, priority int) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if priority < 1 {
		return newValidationError("priority", "must be at least 1")
	}
	return controlJob(ctx, db, actor, "reprioritize", AuditReprioritized, id, waitingStates(),
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
			if job.Priority == priority {
				return nil, false, nil
			}
			upd := map[string]any{"priority": priority, "updated_at": now.value()}
			if _, err := updateLockedJob(ctx, ex, job, upd, false); err != nil {
				return nil, false, err
			}
			return map[string]any{"from_state": job.State, "from": job.Priority, "to": priority}, true, nil
		})
}

// PauseJob holds one claimable job — available, retryable, or scheduled — in
// the paused state, so no runner claims it until ResumeJob: it sets state and
// updated_at, and keeps scheduled_at. Pausing a job that is already paused
// changes nothing, updated_at included, and records nothing. It is the
// single-job twin of PauseByParent.
//
// It never touches a running job: a running job is refused with ErrJobRunning,
// and a job that has reached a terminal state with ErrJobTerminal, each left
// exactly as it was. It returns ErrJobNotFound when no live job has the id.
//
// It reads the job under a row lock in a transaction of its own, as
// RescheduleJob does, and writes one AuditPaused entry, with the state the job
// was in (from_state).
func PauseJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	return controlJob(ctx, db, actor, "pause", AuditPaused, id, waitingStates(),
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
			if JobState(job.State) == StatePaused {
				return nil, false, nil
			}
			upd := map[string]any{"state": string(StatePaused), "updated_at": now.value()}
			if _, err := updateLockedJob(ctx, ex, job, upd, false); err != nil {
				return nil, false, err
			}
			return map[string]any{"from_state": job.State}, true, nil
		})
}

// ResumeJob returns a paused job to available: it sets state and updated_at,
// and keeps scheduled_at, so a job paused while deferred stays deferred rather
// than becoming claimable early. Resuming a job that is available, retryable,
// or scheduled changes nothing, updated_at included, and records nothing. It is
// the single-job twin of ResumeByParent.
//
// It never touches a running job: a running job is refused with ErrJobRunning,
// and a job that has reached a terminal state with ErrJobTerminal, each left
// exactly as it was. It returns ErrJobNotFound when no live job has the id.
//
// It reads the job under a row lock in a transaction of its own, as
// RescheduleJob does, and writes one AuditResumed entry, with the state the job
// was in (from_state).
func ResumeJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	return controlJob(ctx, db, actor, "resume", AuditResumed, id, waitingStates(),
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
			if JobState(job.State) != StatePaused {
				return nil, false, nil
			}
			// The job keeps its scheduled_at: one paused while deferred stays
			// deferred, and polling finds it when it is due.
			wakes := wakeupsFrom(ctx) != nil && !job.ScheduledAt.After(processNow(ctx))
			upd := map[string]any{"state": string(StateAvailable), "updated_at": now.value()}
			changed, err := updateLockedJob(ctx, ex, job, upd, wakes)
			if err != nil {
				return nil, false, err
			}
			if wakes {
				noteRunnable(ctx, ex, changed.Queue)
			}
			return map[string]any{"from_state": job.State}, true, nil
		})
}

// DeleteJob soft-deletes one finished job — succeeded, cancelled, or discarded:
// it sets deleted_at, and the job leaves every read of jobs, every count of
// them, and every control but RestoreJob and PurgeJob, all of which report it as
// not found or pass it by. RestoreJob undoes it.
//
// The job's rows stay in the database — its args, its runs with their outputs
// and errors, and their captured log lines — until retention
// (DeleteFinishedJobs) deletes the job by its finish time, or PurgeJob does. To
// erase data, use PurgeJob: DeleteJob erases nothing. Without retention or a
// purge a deleted job is kept forever.
//
// Its runs still count in the stats, the error groups and the finish feed, which
// read runs rather than jobs, so no past number changes. JobQuery.Deleted lists
// the deleted jobs.
//
// Deleting a job frees its InsertOpts.UniqueKey and UniqueActiveKey. The unique
// indexes include soft-deleted rows, so the delete clears both keys and records
// them in its entry; a restored job comes back without them.
//
// It deletes only a finished job, and never touches a running one: a running
// job is refused with ErrJobRunning, and a job that is available, retryable,
// scheduled, or paused with ErrJobNotTerminal, each left exactly as it was. So is
// a finished job that its group or what follows it still needs, with ErrStillNeeded.
// It returns ErrJobNotFound when no live job has the id; a job already deleted is
// left as it is.
//
// The job's history stays, and the delete adds one AuditDeleted entry, with the
// state the job was in (from_state and state), its kind, and the keys it cleared
// (unique_key and unique_active_key, each only when set), written as
// RescheduleJob writes its own, under a row lock in a transaction of its own.
// Its children are not deleted and keep their parent_job_id.
func DeleteJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	return controlJob(ctx, db, actor, "delete", AuditDeleted, id, TerminalStates(),
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
			if err := refuseNeeded(ctx, ex, job); err != nil {
				return nil, false, err
			}
			if _, err := updateLockedJob(ctx, ex, job, softDeleteUpdates(now), false); err != nil {
				return nil, false, err
			}
			return deleteDetails(job.State, job.Kind, job.UniqueKey, job.UniqueActiveKey), true, nil
		})
}

// softDeleteUpdates is the column map a delete writes at now. It clears both
// unique keys, since neither unique index leaves a soft-deleted row out: a key
// the row kept would still refuse a new job.
func softDeleteUpdates(now dbClock) map[string]any {
	return map[string]any{
		"deleted_at": now.value(), "unique_key": nil, "unique_active_key": nil, "updated_at": now.value(),
	}
}

// deleteDetails is the details a delete records: the state and kind of the job,
// and the unique keys the delete cleared, which are kept nowhere else.
func deleteDetails(state, kind string, uniqueKey, uniqueActiveKey *string) map[string]any {
	details := map[string]any{"from_state": state, "kind": kind, "state": state}
	if uniqueKey != nil {
		details["unique_key"] = *uniqueKey
	}
	if uniqueActiveKey != nil {
		details["unique_active_key"] = *uniqueActiveKey
	}
	return details
}

// restoreJobSQL brings a soft-deleted job back: %s is the SET list (setList), %s
// the job's id.
const restoreJobSQL = `UPDATE jobs SET %s WHERE id = %s AND deleted_at IS NOT NULL`

// RestoreJob brings a soft-deleted job back, undoing DeleteJob or a BulkJobs
// delete: it clears deleted_at, and the job is read, counted and controlled
// again, in the state it was deleted in, with its args, runs and history.
//
// It comes back without its UniqueKey and UniqueActiveKey, which the delete
// cleared: another job may hold them by now. An insert with either key therefore
// does not collide with the restored job, and enqueues the work again. The
// delete's AuditDeleted entry names the keys.
//
// A job that is not deleted is left exactly as it is, updated_at included, and
// records nothing, as ResumeJob leaves a job that is not paused. It returns
// ErrJobNotFound when no row has the id: the job never existed, or retention or
// a purge removed it.
//
// It reads the job under a row lock in a transaction of its own, as
// RescheduleJob does, and writes one AuditRestored entry, with the state the job
// is in (from_state and state), its kind, and when it had been deleted
// (deleted_at).
func RestoreJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	// In any state: a host may have soft-deleted a job that had not finished with
	// an UPDATE of its own, and it comes back in the state it holds.
	return controlLockedJob(ctx, db, actor, "restore", AuditRestored, id, nil, lockAnyJob,
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
			if job.DeletedAt == nil {
				return nil, false, nil
			}
			var a sqlArgs
			set := setList(&a, map[string]any{"deleted_at": nil, "updated_at": now.value()})
			n, err := ex.Exec(ctx, fmt.Sprintf(restoreJobSQL, set, a.bind(job.ID)), a.vals...)
			if err != nil {
				return nil, false, err
			}
			if n != 1 {
				return nil, false, fmt.Errorf("flywheel: job %q changed while it was locked", job.ID)
			}
			return map[string]any{
				"from_state": job.State, "kind": job.Kind, "state": job.State,
				"deleted_at": job.DeletedAt.UTC().Format(time.RFC3339Nano),
			}, true, nil
		})
}

// PurgeJob removes one finished job — succeeded, cancelled, or discarded — from
// the database at once, soft-deleted or not, with everything the runtime stored
// for it: its args, its runs with their outputs and errors, their captured log
// lines, and their finish-log entries, in the order DeleteFinishedJobs deletes
// them. It is how to erase a job's data on purpose, and it cannot be undone.
//
// The control history stays, with what earlier entries recorded: reasons, and
// the unique keys a DeleteJob cleared. A job whose keys hold data to erase is
// purged without deleting it first, since a purge's entry names no key;
// DeleteAuditEntries removes old entries. The hourly rollups keep their counts,
// and an error group rolled up from the job's runs keeps its sample message.
//
// A job that followed this one (a Continuation) stays too, with what it copied: the
// first 512 bytes of this job's error (EndedJob.Error), and this job's args when it
// was given none of its own. What followed that job in turn may have those args
// from it. To erase the data, purge them as well: JobQuery.SourceJobID finds the
// jobs that followed one, before its purge and after, and with JobQuery.Deleted
// those among them that were deleted.
//
// A cancelled job's attempt may still run: a cancel does not wait for it. A purge
// then leaves it nothing to write to. Its log lines, its result and its finish
// are dropped, and it ends as an attempt that lost its claim does
// (Observer.OnSupersede, with no state).
//
// It never touches a job that has not finished: a running job is refused with
// ErrJobRunning, and a job that is available, retryable, scheduled, or paused
// with ErrJobNotTerminal, each left exactly as it was. A finished job that its
// group or what follows it still needs is refused with ErrStillNeeded: to remove it
// now, cancel what is live in its group, and then what follows. It returns
// ErrJobNotFound when no row has the id. A purge frees the job's unique keys.
//
// It reads the job under a row lock in a transaction of its own, as
// RescheduleJob does, and writes one AuditPurged entry, with the state the job
// was in (from_state and state) and its kind. The job's children keep their
// parent_job_id.
func PurgeJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	return controlLockedJob(ctx, db, actor, "purge", AuditPurged, id, TerminalStates(), lockDoomedJob,
		func(ex Executor, job jobRow, _ dbClock) (map[string]any, bool, error) {
			if err := refuseNeeded(ctx, ex, job); err != nil {
				return nil, false, err
			}
			deleted, err := deleteJobRowsOn(ctx, ex, []string{job.ID})
			if err != nil {
				return nil, false, err
			}
			if deleted != 1 {
				return nil, false, fmt.Errorf("flywheel: job %q changed while it was locked", job.ID)
			}
			return deleteDetails(job.State, job.Kind, nil, nil), true, nil
		})
}

// waitingStates are the states a job waits to be claimed in, the ones
// RescheduleJob, SetJobPriority, PauseJob, and ResumeJob act on.
func waitingStates() []JobState {
	return []JobState{StateAvailable, StateRetryable, StateScheduled, StatePaused}
}

// jobChange makes a single-job control's change to job, on ex, at now, the
// clock reading the control took after its lock. It returns the details the
// change's entry records, or false for a no-op that wrote nothing.
type jobChange func(ex Executor, job jobRow, now dbClock) (details map[string]any, changed bool, err error)

// controlJob runs a single-job control in a transaction of its own (a
// savepoint when db is a caller's transaction): it reads the job under a row
// lock, refuses a state outside acts through controlMiss, reads the clock, and
// runs change; when change changed the job, it records one action entry for
// it under actor, stamped with that reading, in the same transaction. A
// refusal returns its sentinel as it is, and any other failure names op and
// the job.
func controlJob(
	ctx context.Context, db Executor, actor Actor, op string, action AuditAction, id string, acts []JobState,
	change jobChange,
) error {
	return controlLockedJob(ctx, db, actor, op, action, id, acts, lockJob, change)
}

// controlLockedJob is controlJob with the job read by lock: lockJob, which finds
// a live job alone, or lockAnyJob or lockDoomedJob, for the controls that act on a
// deleted one.
// Nil acts refuses no state.
//
// From the lock on, a control goes by the id the job's row holds, never by the caller's:
// where ids are uuids, a caller may write one in upper case or without dashes, and finds
// the job all the same.
func controlLockedJob(
	ctx context.Context, db Executor, actor Actor, op string, action AuditAction, id string, acts []JobState,
	lock func(ctx context.Context, ex Executor, id string) (jobRow, error), change jobChange,
) error {
	err := inTx(ctx, db, func(ex Executor) error {
		job, err := lock(ctx, ex, id)
		if err != nil {
			return err
		}
		// The states a control acts on are named rather than the refused ones
		// excluded, as the retry and the cancel do: a row in a state this
		// runtime does not recognize is refused rather than changed.
		if acts != nil && !slices.Contains(acts, JobState(job.State)) {
			return controlMiss(JobState(job.State))
		}
		now := clockOf(ctx, ex)
		details, changed, err := change(ex, job, now)
		if err != nil || !changed {
			return err
		}
		return recordAudit(ctx, ex, actor, now, []auditChange{{
			target: AuditTargetJob, targetID: job.ID, action: action, details: details,
		}})
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobRunning), errors.Is(err, ErrJobTerminal),
		errors.Is(err, ErrJobNotTerminal), errors.Is(err, ErrStillNeeded):
		return err
	default:
		return fmt.Errorf("flywheel: %s job %q: %w", op, id, err)
	}
}

// RetryOpts configures a RetryJobWithOptions call. The zero value is a plain,
// guarded retry: a running job is refused with ErrJobRunning and a terminal job
// with ErrJobTerminal, no retry budget is restored, and the re-run is immediate —
// exactly what RetryJob issues.
type RetryOpts struct {
	// Force also retries a job that has already reached a terminal state —
	// including a succeeded one. Without it a terminal job is refused with
	// ErrJobTerminal, so an operator "retry now" can never silently re-run finished
	// work. Re-running a completed job is a legitimate action; it just has to be
	// deliberate. The row that stands for a batch, of the kind flywheel:batch, is refused
	// with it too: it has no work of its own. Replay the batch's items instead (ReplayByParent).
	//
	// Force never retries a running job, nor a cancelled one whose attempt is still
	// running: a cancel fences a running attempt without awaiting it, so the
	// attempt's run stays started until its worker returns, and re-queueing the job
	// would start a second attempt beside the first. Both are refused with
	// ErrJobRunning unless AllowRunning is set too.
	Force bool
	// AllowRunning also re-queues a job whose attempt is still running: a running
	// job, or, with Force, a cancelled one whose attempt has not returned. That
	// attempt is not stopped. Its claim is cleared, so a runner can claim the job
	// again while it still runs, and its result is discarded when it returns (a
	// supersede): the job's work may run twice, at the same time. Set it when the
	// attempt's process is known to be gone — a cancelled job whose process died
	// before its attempt returned keeps a started run that nothing else clears — or
	// when a second, overlapping run is acceptable. Replay ignores it.
	AllowRunning bool
	// ResetAttempts restores the job's retry budget by raising max_attempts so the
	// job has Budget attempts remaining. It never lowers attempt: the attempt counter
	// is the audit key for job_runs and stays strictly monotonic, so the budget is
	// expressed as headroom rather than as a rewind — the same mechanism a snooze uses
	// to stay free. Without it a retry grants no new headroom, so a job discarded at
	// attempt == max_attempts is re-claimed exactly once and discarded again on that
	// attempt, which is rarely what "replay the failures" intends.
	ResetAttempts bool
	// Budget is the number of attempts to grant when ResetAttempts is set. A
	// positive value sets max_attempts to attempt + Budget. Zero (or negative)
	// grants the job's current max_attempts as headroom — max_attempts becomes
	// attempt + max_attempts — which is its original budget only for a job that
	// never snoozed: every snooze raised max_attempts by one, so a job that
	// snoozed n times gets n more attempts than it was enqueued with. Set Budget
	// to grant an exact number. It is ignored when ResetAttempts is false.
	Budget int
	// Delay, when > 0, schedules the job that far in the future instead of making it
	// immediately available. The claim gates on scheduled_at <= now in both drivers,
	// so a future scheduled_at defers the re-run without any state change.
	Delay time.Duration
	// IfState, when set, applies the retry only if the job is still in this state:
	// the one the caller read before it decided to retry. The state is checked
	// under the job's row lock, before the other guards, and a job in any other
	// state is left as it is with an error wrapping ErrJobStateChanged. It narrows a
	// retry and permits nothing: a terminal state still needs Force, and running
	// still needs AllowRunning. Empty checks nothing.
	//
	// A state the runtime doesn't know is refused with a *ValidationError naming
	// if_state. So is any IfState on a BulkJobs or a Replay, which choose their
	// jobs by state already.
	IfState JobState
}

// RetryJob returns a waiting job — available, retryable, scheduled, or paused — to
// available so a runner claims it on the next poll, clearing any lease and
// finalization. It is the operator action behind a "retry now".
//
// It is state-guarded to the same standard as CancelJob: a job that has already
// reached a terminal state (succeeded, cancelled, discarded) is left exactly as it
// is and ErrJobTerminal is returned, so a retry can never silently re-run finished
// work and clear the outcome that recorded it. A running job is left exactly as it
// is too, with its lease, and ErrJobRunning is returned: re-queueing it would let a
// runner start a second attempt while the first still runs, so its work would run
// twice at once. Use RetryJobWithOptions with Force to re-run a terminal job
// deliberately, and with AllowRunning to re-queue a running one anyway. It returns
// ErrJobNotFound when no live job has the id.
//
// It records one AuditRetried entry under the context's actor (WithActor), as
// RetryJobWithOptions does.
func RetryJob(ctx context.Context, db Executor, id string) error {
	return RetryJobWithOptions(ctx, db, id, RetryOpts{})
}

// RetryJobWithOptions is RetryJob with explicit options. Force also retries a job
// that has already reached a terminal state; without it a terminal job returns
// ErrJobTerminal. A running job returns ErrJobRunning, and so, with Force, does a
// cancelled job whose attempt is still running, unless AllowRunning is set.
// ResetAttempts restores the job's retry budget by raising max_attempts (see
// RetryOpts.Budget) rather than rewinding attempt, so a job discarded at attempt
// == max_attempts gets real headroom and the job_runs audit sequence stays
// continuous. Delay schedules the re-run into the future instead of making the job
// immediately available. It returns ErrJobNotFound when no live job has the id.
// IfState applies the retry only if the job is still in the state the caller read,
// and returns an error wrapping ErrJobStateChanged otherwise. See RetryOpts.
//
// Under Force, a terminal job whose UniqueActiveKey a newer live job now holds
// cannot return to a live state: the index allows one live holder per key. The
// call then returns an error wrapping an *AlreadyEnqueuedError that names that
// job, and leaves the retried job as it was. The UPDATE runs in a transaction of
// its own — a savepoint when db is a caller's transaction — so that refusal
// leaves a caller's PostgreSQL transaction usable, for the read that names the holder and for the caller's
// own writes after it.
//
// In that transaction it reads the job under a row lock (FOR NO KEY UPDATE on
// PostgreSQL), refuses from the state it read, and, when it changes the job,
// writes one AuditRetried entry to the control history: attributed to the
// context's actor (WithActor; the system when there is none), stamped with the
// time it acted, and recording the state the job changed from and opts. A refused
// call writes nothing, and a caller's rollback removes the entry with the change.
// An actor the history can't record is refused with a *ValidationError before
// anything is read.
func RetryJobWithOptions(ctx context.Context, db Executor, id string, opts RetryOpts) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if opts.IfState != "" && !opts.IfState.Valid() {
		return newValidationError("if_state", fmt.Sprintf("%q is not a job state", opts.IfState))
	}
	// A refused UPDATE aborts the PostgreSQL transaction it runs in. Running it in
	// a transaction of its own — inTx makes that a savepoint on a caller's
	// transaction — confines the abort to this call, so the holder read
	// below and the caller's own work after this call still run. Retry is an
	// operator action, so the extra statements cost nothing that matters.
	err = inTx(ctx, db, func(ex Executor) error {
		job, err := lockJob(ctx, ex, id)
		if err != nil {
			return err
		}
		// The states the options allow are named rather than the refused ones
		// excluded — the same guard CancelJob uses, and for the same reason: a row
		// in a state this runtime does not recognize is refused rather than
		// clobbered.
		from := JobState(job.State)
		// First, so a caller learns its reading is stale rather than being refused
		// for a state it never saw.
		if opts.IfState != "" && from != opts.IfState {
			return fmt.Errorf("%w: job %q is %s, not %s", ErrJobStateChanged, id, from, opts.IfState)
		}
		if !slices.Contains(retryStateStrings(opts), job.State) {
			return controlMiss(from)
		}
		if job.Kind == BatchKind { // no worker has the kind, so there is nothing to run again
			return ErrJobTerminal
		}
		if from == StateCancelled && opts.Force && !opts.AllowRunning {
			// A cancelled job is terminal by state while its attempt may still be
			// running; re-queueing it then would run its work twice at once.
			running, err := attemptStillRuns(ctx, ex, job)
			if err != nil {
				return err
			}
			if running {
				return ErrJobRunning
			}
		}
		now := clockOf(ctx, ex)
		// A Delay defers the re-run, and polling finds it when it is due.
		wakes := wakeupsFrom(ctx) != nil && opts.Delay <= 0
		changed, err := updateLockedJob(ctx, ex, job, retryUpdates(now, opts), wakes)
		if err != nil {
			return err
		}
		if wakes {
			noteRunnable(ctx, ex, changed.Queue)
		}
		if err := afterTransitions(ctx, ex, []transition{{
			JobID: job.ID, ParentJobID: job.ParentJobID, From: from, To: StateAvailable, HasNext: changed.HasNext,
		}}); err != nil {
			return err
		}
		return recordAudit(ctx, ex, actor, now, []auditChange{{
			target: AuditTargetJob, targetID: job.ID, action: AuditRetried, details: retryDetails(from, opts),
		}})
	})
	switch {
	case err == nil:
		return nil
	case isUniqueViolation(err):
		return fmt.Errorf("flywheel: retry job %q: %w", id, retryHolder(ctx, db, id))
	case errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobTerminal), errors.Is(err, ErrJobRunning),
		errors.Is(err, ErrJobStateChanged):
		return err
	default:
		return fmt.Errorf("flywheel: retry job %q: %w", id, err)
	}
}

// refuseIfState refuses RetryOpts.IfState for a control that acts on many jobs,
// which would otherwise ignore it: such a control chooses its jobs by state.
func refuseIfState(opts RetryOpts) error {
	if opts.IfState == "" {
		return nil
	}
	return newValidationError("if_state", "is read by a retry of one job alone")
}

// retryUpdates is the column map a retry with opts writes at now.
func retryUpdates(now dbClock, opts RetryOpts) map[string]any {
	upd := map[string]any{
		"state":        string(StateAvailable),
		"leased_until": nil,
		// Under AllowRunning an attempt may still be running against this job.
		// Clearing its token is what stops that attempt finalizing over the re-run
		// the operator just asked for.
		"lease_token":  nil,
		"finalized_at": nil,
		// Delay 0 makes the job immediately claimable (scheduled_at == now); a
		// positive Delay defers the re-run, gated by the claim's scheduled_at <= now.
		"scheduled_at": now.plus(opts.Delay),
		"updated_at":   now.value(),
	}
	applyRetryBudget(upd, opts)
	return upd
}

// retryDetails is the details a retry records: the state the job changed from,
// and the options the call used. IfState is left out: a retry that applied found
// the job in that state, so from_state already says it.
func retryDetails(from JobState, opts RetryOpts) map[string]any {
	return map[string]any{
		"from_state":     string(from),
		"force":          opts.Force,
		"allow_running":  opts.AllowRunning,
		"reset_attempts": opts.ResetAttempts,
		"budget":         opts.Budget,
		"delay_ms":       opts.Delay.Milliseconds(),
	}
}

// The statements a retry reads besides the job it locks.
const (
	// attemptStartedSQL counts the runs of a job's attempt that still read
	// started. job_runs has no soft delete.
	attemptStartedSQL = `SELECT count(*) FROM job_runs WHERE job_id = $1 AND attempt = $2 AND outcome = $3`
	// retryActiveKeySQL reads a live job's UniqueActiveKey, for the holder a
	// forced retry's collision names.
	retryActiveKeySQL = `SELECT unique_active_key FROM jobs WHERE id = $1 AND deleted_at IS NULL LIMIT 1`
)

// attemptStillRuns reports whether job's run at its attempt still reads started:
// a cancel fences a running attempt without awaiting it, and the run is recorded
// only when its worker returns. It is one probe of job_runs_job_attempt, on ex.
func attemptStillRuns(ctx context.Context, ex Executor, job jobRow) (bool, error) {
	var started int64
	if err := ex.QueryRow(ctx, attemptStartedSQL, job.ID, job.Attempt, string(OutcomeStarted)).Scan(&started); err != nil {
		return false, err
	}
	return started > 0, nil
}

// retryStateStrings returns the states a retry with opts may move a job out of:
// the waiting states (available, retryable, scheduled, paused) always, the
// terminal states with Force, and running with AllowRunning.
func retryStateStrings(opts RetryOpts) []string {
	states := []JobState{StateAvailable, StateRetryable, StateScheduled, StatePaused}
	if opts.Force {
		states = append(states, TerminalStates()...)
	}
	if opts.AllowRunning {
		states = append(states, StateRunning)
	}
	return stateStrings(states)
}

// cancelledAttemptStillRuns is a correlated SQL predicate over the jobs row the
// query names outer: true when the job is cancelled while the attempt it was
// cancelled under is still running. A cancel fences a running attempt without
// awaiting it, and the attempt's run is recorded only when its worker returns, so
// until then the run at the job's attempt still reads started. It is one probe of
// job_runs_job_attempt. The retry under Force and the replay share it, so neither
// can start a second attempt beside one still running. The states are the
// runtime's own constants, so inlining them carries no injection risk.
func cancelledAttemptStillRuns(outer string) string {
	return "(" + outer + ".state = '" + string(StateCancelled) + "' AND EXISTS (SELECT 1 FROM job_runs AS r" +
		" WHERE r.job_id = " + outer + ".id AND r.attempt = " + outer + ".attempt" +
		" AND r.outcome = '" + string(OutcomeStarted) + "'))"
}

// retryHolder builds the collision error for a retry whose UPDATE hit a unique
// index. Only jobs_unique_active_key can reject it — the retry writes no
// unique_key — and only when the job was terminal and a newer live job holds its
// UniqueActiveKey, so the holder is read through the same predicate an insert's
// collision uses; the retried job, still terminal, cannot match it. Either read
// failing leaves the holder unnamed rather than masking the collision.
//
// It reads on db, the handle the retry was given, after the retry's own
// transaction or savepoint rolled back, so a caller's transaction answers it.
func retryHolder(ctx context.Context, db Executor, id string) *AlreadyEnqueuedError {
	ex := withSQLiteTimes(db)
	var key *string
	if err := ex.QueryRow(ctx, retryActiveKeySQL, id).Scan(&key); err != nil || key == nil {
		return &AlreadyEnqueuedError{}
	}
	return alreadyEnqueuedOn(ctx, ex, "", *key)
}

// applyRetryBudget adds the max_attempts reset to a retry's column map when
// opts.ResetAttempts is set. The budget is restored as headroom above the current
// attempt — max_attempts = attempt + Budget, or attempt + max_attempts (the
// current max_attempts, which every snooze raised by one) when Budget is
// non-positive — applied in-SQL per row, mirroring the free-snooze path's
// max_attempts + n in jobFinalizeUpdate. attempt itself is never written, so it stays
// strictly monotonic as the job_runs(job_id, attempt) audit key and a replayed
// job's next run continues the sequence rather than colliding with it. It is shared by RetryJobWithOptions and the bulk replay engine, so the
// two cannot drift on the arithmetic that makes a replay obviously correct.
func applyRetryBudget(upd map[string]any, opts RetryOpts) {
	if !opts.ResetAttempts {
		return
	}
	if opts.Budget <= 0 {
		upd["max_attempts"] = sqlFragment{sql: "attempt + max_attempts"}
	} else {
		upd["max_attempts"] = sqlExpr{sql: "attempt + %s", arg: opts.Budget}
	}
}

// CancelJob moves a still-in-flight job to the terminal cancelled state. The job
// will not be retried or re-claimed, and an attempt already running is fenced:
// its result is discarded when it returns. That attempt is not interrupted
// unless its Runner sets RunnerConfig.CooperativeCancel, in which case its
// context is cancelled with the cause ErrJobCancelled within one heartbeat, for
// its worker to stop on. Until the attempt returns, GetJob reports
// JobDetail.CancelPending, and the job reads cancelled (FindJob) while its run
// at the job's attempt still reads outcome started (LatestRun, ListRuns): that
// is a cancel still waiting on a running attempt.
//
// What follows the job's end is enqueued in the same transaction, as a finalize that
// ended the job would have: its OnEnd, and its parent's OnChildrenEnd when it was the
// last job of its group still pending. A cancel is a failure to both. It ends a running
// job at once, and the attempt's late finalize is superseded and enqueues nothing. A
// continuation can therefore start while the cancelled attempt's worker is still
// running, since a cancel fences an attempt's result and does not wait for its worker
// to stop: EndedJob.AttemptMayRun tells it so.
//
// A job that has already reached a terminal state (succeeded, cancelled, or
// discarded) is left exactly as it is and ErrJobTerminal is returned: cancelling
// must never overwrite a recorded outcome or its finalized_at stamp. It returns
// ErrJobNotFound when no live job has the id.
//
// The update and what follows it run in a transaction of their own — a savepoint when
// db is a caller's transaction. In it the cancel reads the job under a row lock (FOR NO
// KEY UPDATE on PostgreSQL), so a concurrent change commits first, refuses from the
// state it read, and writes one AuditCancelled entry to the control history: attributed
// to the context's actor (WithActor; the system when there is none), and recording the
// state the job changed from and whether its attempt was running. A caller's rollback
// removes the entry with the cancel. An actor the history can't record is refused with
// a *ValidationError before anything is read.
func CancelJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	err = inTx(ctx, db, func(ex Executor) error {
		job, err := lockJob(ctx, ex, id)
		if err != nil {
			return err
		}
		// The states a job can still be cancelled from are named rather than the
		// terminal ones excluded: a row in a state this runtime does not recognize
		// is refused rather than clobbered, so the guard can never be defeated by a
		// state added to the vocabulary but missed here.
		from := JobState(job.State)
		if !slices.Contains(nonTerminalStateStrings(), job.State) {
			return controlMiss(from)
		}
		now := clockOf(ctx, ex)
		changed, err := updateLockedJob(ctx, ex, job, map[string]any{
			"state":        string(StateCancelled),
			"leased_until": nil,
			// The running attempt is not interrupted here, but its claim is:
			// clearing the token is what keeps its finalize from overwriting the
			// cancel, and what a cooperative Runner's heartbeat notices.
			"lease_token":  nil,
			"finalized_at": now.value(),
			"updated_at":   now.value(),
		}, false)
		if err != nil {
			return err
		}
		if err := afterTransitions(ctx, ex, []transition{{
			JobID: job.ID, ParentJobID: job.ParentJobID, From: from, To: StateCancelled, Reason: ReasonCancelled,
			HasNext: changed.HasNext,
		}}); err != nil {
			return err
		}
		return recordAudit(ctx, ex, actor, now, []auditChange{{
			target: AuditTargetJob, targetID: job.ID, action: AuditCancelled,
			details: map[string]any{"from_state": string(from), "was_running": from == StateRunning},
		}})
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobTerminal):
		return err
	default:
		return fmt.Errorf("flywheel: cancel job %q: %w", id, err)
	}
}

// defaultScopeBatchSize bounds a parent-scoped operation's per-transaction batch
// when ScopeOpts leaves BatchSize zero. Like defaultSweepBatchSize it is a bound,
// not a knob to switch off: no value of BatchSize, zero or negative, produces an
// unbounded transaction.
const defaultScopeBatchSize = 1000

// ScopeResult reports what a parent-scoped operation did. The skipped counts are
// broken out by reason so a caller distinguishes "nothing to do" from "refused".
//
// For a replay, Changed + SkippedTerminal + SkippedRunning + SkippedActiveKey is
// every in-scope job that was terminal or running when the replay began, unless a
// concurrent operation moved one mid-replay. A FailedSince window leaves the
// targeted jobs finalized before it out of the sum.
//
// Each changed job has one entry in the control history, written in its batch's
// transaction, so Changed is also the number of entries the call wrote.
type ScopeResult struct {
	// Changed is the number of children whose state the operation advanced.
	Changed int64 `json:"changed"`
	// SkippedTerminal is the number of children left alone because they had already
	// reached a terminal state — a succeeded child is never clobbered by a batch
	// cancel. It is counted before the operation runs, so a cancel's own
	// freshly-cancelled rows are never miscounted as pre-existing terminal ones.
	SkippedTerminal int64 `json:"skipped_terminal"`
	// SkippedRunning is the number of children left in flight. None of the three
	// operations interrupts a running attempt: it finalizes normally, and the pause
	// or cancel doesn't reach its job, which runs again if the attempt is retried or
	// snoozed. A replay that targets cancelled jobs also counts here each one whose
	// attempt is still running, which it leaves cancelled.
	SkippedRunning int64 `json:"skipped_running"`
	// SkippedActiveKey is set by a replay alone; the batch controls leave it zero. It
	// is the number of targeted jobs left terminal because another job held their
	// UniqueActiveKey live when their batch ran: a job outside the cohort, or one the
	// replay itself returned to available, earlier in the same batch or in an
	// earlier one. The index allows one live job per key at a time, so of the
	// targeted jobs in a batch that share a key, the first in id order is the one
	// replayed.
	SkippedActiveKey int64 `json:"skipped_active_key"`
	// Batches is the number of transactions that changed rows. A batch that changed
	// none is not counted: one whose rows a concurrent operation moved first, or a
	// replay batch whose jobs were all left terminal for their key.
	Batches int `json:"batches"`
}

// ScopeOpts bounds a parent-scoped operation.
type ScopeOpts struct {
	// BatchSize is the number of children updated per transaction: zero or
	// negative selects 1,000, and above 5,000 reads 5,000. On PostgreSQL a batch
	// holds its children's row locks until it commits.
	BatchSize int
}

// batchSize resolves the configured batch size, applying the default for a
// non-positive value and the maximum above it.
func (o ScopeOpts) batchSize() int {
	return boundedBatchSize(o.BatchSize, defaultScopeBatchSize)
}

// scopeTransition is one parent-scoped operation's state machine: the states it
// moves children out of and the columns it writes. The three operations differ
// only in these and share scopeByParent's batched, guarded loop.
type scopeTransition struct {
	op      string
	action  AuditAction
	source  []string
	updates func(now dbClock) map[string]any
	// wakes wakes the queues of the children each batch changed, once it
	// commits, when the context carries a hub: the resume. The batch reads no
	// scheduled_at, so a child paused while deferred costs a woken runner one
	// empty claim.
	wakes bool
}

// PauseByParent holds every claimable child of a parent — available, retryable,
// or scheduled — in the paused state, so no further child is claimed. It is
// state-guarded: a terminal child is never touched (counted in SkippedTerminal),
// and a running child is left to finalize (counted in SkippedRunning). A running
// attempt is not interrupted, and its job is not paused: if it is retried or
// snoozed, it is claimed again. Call again to hold it.
//
// The work is bounded — one transaction per batch, BatchSize children each —
// exactly like the lease sweep. A held child leaves the claimable scope, so the
// loop terminates on a short batch with no cursor. Cancellation is checked between
// batches and committed batches are kept, so a cancelled pause is partial progress,
// returned alongside the wrapped context error. A batch that deadlocks with another
// transaction, or fails to serialize, rolls back and runs again, at most three times.
//
// Each batch locks the children it selected, in id order (FOR NO KEY UPDATE on
// PostgreSQL), and writes one AuditPaused entry per child it changed, in its own
// transaction: attributed to the context's actor (WithActor; the system when
// there is none), with the state the child changed from, via "parent", and the
// parent's id. A batch reads back the ids its update changed with RETURNING id,
// which its statement carries on every executor, so a child it skipped gets no
// entry. An actor the history can't record is refused with a *ValidationError
// before anything is read.
func PauseByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:     "pause",
		action: AuditPaused,
		source: []string{string(StateAvailable), string(StateRetryable), string(StateScheduled)},
		updates: func(now dbClock) map[string]any {
			return map[string]any{"state": string(StatePaused), "updated_at": now.value()}
		},
	})
}

// ResumeByParent returns every paused child of a parent to available. It resumes
// only jobs paused by PauseByParent — its source state is paused alone — so a child
// deferred to a future time by its own backoff is not disturbed. A resumed child
// keeps its scheduled_at, so one paused while deferred stays deferred rather than
// becoming claimable early.
//
// It is bounded and cancellable on the same terms as PauseByParent, and records
// one AuditResumed entry per child it changed the way PauseByParent records its
// pauses.
func ResumeByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:     "resume",
		action: AuditResumed,
		source: []string{string(StatePaused)},
		updates: func(now dbClock) map[string]any {
			return map[string]any{"state": string(StateAvailable), "updated_at": now.value()}
		},
		wakes: true,
	})
}

// CancelByParent moves every non-running, non-terminal child of a parent — paused,
// available, retryable, or scheduled — to the terminal cancelled state, stamping
// finalized_at and releasing any lease. A running child is left to finalize
// (SkippedRunning) and a terminal child is left exactly as it is (SkippedTerminal),
// so a succeeded child's state and finalized_at are never overwritten.
//
// What follows the end of each child, and of the group when a batch leaves none
// pending, is enqueued in that batch's transaction, as CancelJob does. With a child
// still running, the group ends when that child finishes. A continuation is not a child
// of the parent, so the call never cancels one: cancel it by its own id.
//
// It is bounded and cancellable on the same terms as PauseByParent. Each batch
// locks the children it selected, in id order (FOR NO KEY UPDATE on PostgreSQL), and
// writes one AuditCancelled entry per child it cancelled, in its own transaction:
// attributed to the context's actor (WithActor; the system when there is none),
// with the state the child changed from as it read it under the lock,
// was_running false, via "parent", and the parent's id. A batch reads back the
// ids its update changed with RETURNING id, which its statement carries on every
// executor, so a child it skipped gets no entry. An actor the history can't
// record is refused with a *ValidationError before anything is read.
func CancelByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:     "cancel",
		action: AuditCancelled,
		source: []string{
			string(StatePaused), string(StateAvailable), string(StateRetryable), string(StateScheduled),
		},
		updates: func(now dbClock) map[string]any {
			return map[string]any{
				"state": string(StateCancelled), "finalized_at": now.value(),
				"leased_until": nil, "lease_token": nil, "updated_at": now.value(),
			}
		},
	})
}

// scopeByParent runs one parent-scoped transition: it counts what the operation
// leaves alone, then moves the source-state children to the target in bounded,
// per-transaction batches. It is the shared engine behind Pause/Resume/CancelByParent.
func scopeByParent(
	ctx context.Context, db Executor, parentJobID string, opts ScopeOpts, t scopeTransition,
) (ScopeResult, error) {
	if db == nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: db is nil", t.op)
	}
	actor, err := resolveActor(ctx)
	if err != nil {
		return ScopeResult{}, err
	}
	batchSize := opts.batchSize()
	var result ScopeResult

	// A dead context on entry does no work at all — not even the counting reads —
	// and reports the progress made in the loop's own vocabulary, matching the sweep.
	if err := ctx.Err(); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent cancelled after 0 changed: %w", t.op, err)
	}

	ex := withSQLiteTimes(db)

	// Count what the operation deliberately leaves alone, before it runs. Counting
	// terminal children first is what keeps a cancel's own freshly-cancelled rows out
	// of SkippedTerminal: after the loop those rows are terminal too, and a post-hoc
	// count could not tell them from ones that were terminal all along.
	if err := ex.QueryRow(ctx,
		`SELECT count(*) FROM jobs WHERE parent_job_id = $1 AND state = $2 AND deleted_at IS NULL`,
		parentJobID, string(StateRunning),
	).Scan(&result.SkippedRunning); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: count running: %w", t.op, err)
	}
	var a sqlArgs
	terminal := "SELECT count(*) FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) +
		" AND state IN " + a.bindList(terminalStateStrings()) + " AND deleted_at IS NULL"
	if err := ex.QueryRow(ctx, terminal, a.vals...).Scan(&result.SkippedTerminal); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: count terminal: %w", t.op, err)
	}

	// Move the source-state children to the target in bounded batches, one
	// transaction each — the sweep's shape. A moved child leaves the source scope, so
	// termination is a short SELECT, no cursor. Cancellation is checked between
	// batches; the batch in flight when a cancel arrives rolls back whole and the
	// committed ones are kept, so a cancelled operation is partial progress.
	for {
		if err := ctx.Err(); err != nil {
			return result, fmt.Errorf(
				"flywheel: %s by parent cancelled after %d changed: %w", t.op, result.Changed, err,
			)
		}
		var (
			selected int
			changed  int64
		)
		if err := rerunBatch(isTxConflict, func() (err error) {
			selected, changed, err = scopeBatch(ctx, db, parentJobID, t, batchSize, actor)
			return err
		}); err != nil {
			return result, fmt.Errorf("flywheel: %s by parent: %w", t.op, err)
		}
		result.Changed += changed
		if changed > 0 {
			result.Batches++
		}
		if selected < batchSize {
			return result, nil
		}
	}
}

// scopeBatch moves one bounded batch of a parent's source-state children to the
// target inside a single transaction, and records one entry per child it changed,
// attributed to actor. It returns how many rows it selected (which drives the
// loop's termination) and how many it actually changed.
//
// The UPDATE re-guards on the source states — WHERE id IN ? AND state IN ? — rather
// than trusting the ids the SELECT found: without SKIP LOCKED a concurrent operation
// could move one of them between the SELECT and the UPDATE, and an unguarded UPDATE
// would resurrect it out of the state that concurrent operation left it in. The
// re-guard makes the batch move only children still eligible, so Changed counts real
// transitions and no terminal row is ever revived.
//
// Before the UPDATE the batch reads the selected rows' states under a lock, in id
// order (FOR NO KEY UPDATE on PostgreSQL), so an entry names the state its child changed
// from; the UPDATE returns the jobs it changed, so a child the re-guard skipped gets
// no entry.
func scopeBatch(
	ctx context.Context, db Executor, parentJobID string, t scopeTransition, batchSize int, actor Actor,
) (selected int, changed int64, err error) {
	err = inTx(ctx, db, func(ex Executor) error {
		// The batch is any batchSize of the source-state children, in no order:
		// the lock below takes them in id order.
		// The parent's id is read from the children too: the caller may have written it
		// another way (controlLockedJob).
		var (
			a          sqlArgs
			id, parent string
			ids        []string
		)
		q := "SELECT id, parent_job_id FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) + " AND state IN " +
			a.bindList(t.source) + " AND deleted_at IS NULL " + limitSQL(&a, dialectOf(ex), batchSize)
		if e := scanEach(ctx, ex, []any{&id, &parent}, func() { ids = append(ids, id) }, q, a.vals...); e != nil {
			return e
		}
		selected = len(ids)
		if selected == 0 {
			return nil
		}
		states, e := lockJobStates(ctx, ex, ids)
		if e != nil {
			return e
		}
		now := clockOf(ctx, ex)
		wakes := t.wakes && wakeupsFrom(ctx) != nil
		moved, e := updateJobs(ctx, ex, t.updates(now), func(a *sqlArgs) string {
			return "id IN " + a.bindList(ids) + " AND state IN " + a.bindList(t.source)
		}, wakes)
		if e != nil {
			return e
		}
		changed = int64(len(moved))
		if changed == 0 {
			return nil
		}
		if wakes {
			noteRunnable(ctx, ex, queuesOf(moved)...)
		}
		if t.action == AuditCancelled {
			moves := make([]transition, len(moved))
			for i, m := range moved {
				moves[i] = transition{
					JobID: m.ID, ParentJobID: &parent, From: states[m.ID], To: StateCancelled, Reason: ReasonCancelled,
					HasNext: m.HasNext,
				}
			}
			if e := afterTransitions(ctx, ex, moves); e != nil {
				return e
			}
		}
		changes := make([]auditChange, len(moved))
		for i, m := range moved {
			details := map[string]any{"from_state": string(states[m.ID]), "via": "parent", "parent_job_id": parent}
			if t.action == AuditCancelled {
				details["was_running"] = false
			}
			changes[i] = auditChange{target: AuditTargetJob, targetID: m.ID, action: t.action, details: details}
		}
		return recordAudit(ctx, ex, actor, now, changes)
	})
	return selected, changed, err
}
