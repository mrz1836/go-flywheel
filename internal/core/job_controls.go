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
// transaction — in which it reads the job under a row lock (FOR UPDATE on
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
			queue, err := updateLockedJob(ctx, ex, job, upd, wakes)
			if err != nil {
				return nil, false, err
			}
			if wakes {
				noteRunnable(ctx, ex, queue)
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
			queue, err := updateLockedJob(ctx, ex, job, upd, wakes)
			if err != nil {
				return nil, false, err
			}
			if wakes {
				noteRunnable(ctx, ex, queue)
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
// scheduled, or paused with ErrJobNotTerminal, each left exactly as it was. It
// returns ErrJobNotFound when no live job has the id; a job already deleted is
// left as it is.
//
// The job's history stays, and the delete adds one AuditDeleted entry, with the
// state the job was in (from_state and state), its kind, and the keys it cleared
// (unique_key and unique_active_key, each only when set), written as
// RescheduleJob writes its own, under a row lock in a transaction of its own.
// Its children are not deleted and keep their parent_job_id. A barrier it
// declared and had not fired does not fire while the job is deleted; RestoreJob
// runs the check it missed.
func DeleteJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	return controlJob(ctx, db, actor, "delete", AuditDeleted, id, TerminalStates(),
		func(ex Executor, job jobRow, now dbClock) (map[string]any, bool, error) {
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
// When the job had declared a Barrier that had not fired, the restore runs its
// completion check, which nothing ran while the job was deleted: if every child
// has finished meanwhile, it enqueues the continuation in the same transaction,
// and otherwise the last child to finish does.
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
			// The children that finished while the job was deleted found no parent
			// to check.
			if _, err := fireBarrierIfCompleteOn(ctx, ex, job.ID, job.ID, nil); err != nil {
				return nil, false, err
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
// A cancelled job's attempt may still run: a cancel does not wait for it. A purge
// then leaves it nothing to write to. Its log lines, its result and its finish
// are dropped, and it ends as an attempt that lost its claim does
// (Observer.OnSupersede, with no state).
//
// It never touches a job that has not finished: a running job is refused with
// ErrJobRunning, and a job that is available, retryable, scheduled, or paused
// with ErrJobNotTerminal, each left exactly as it was. It returns ErrJobNotFound
// when no row has the id. A purge frees the job's unique keys.
//
// It reads the job under a row lock in a transaction of its own, as
// RescheduleJob does, and writes one AuditPurged entry, with the state the job
// was in (from_state and state) and its kind. The job's children keep their
// parent_job_id, and a barrier it declared and had not fired goes with its row,
// so that barrier never fires.
func PurgeJob(ctx context.Context, db Executor, id string) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	return controlLockedJob(ctx, db, actor, "purge", AuditPurged, id, TerminalStates(), lockAnyJob,
		func(ex Executor, job jobRow, _ dbClock) (map[string]any, bool, error) {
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
// a live job alone, or lockAnyJob, for the controls that act on a deleted one.
// Nil acts refuses no state.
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
			target: AuditTargetJob, targetID: id, action: action, details: details,
		}})
	})
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrJobNotFound), errors.Is(err, ErrJobRunning), errors.Is(err, ErrJobTerminal),
		errors.Is(err, ErrJobNotTerminal):
		return err
	default:
		return fmt.Errorf("flywheel: %s job %q: %w", op, id, err)
	}
}
