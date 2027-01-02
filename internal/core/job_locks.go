package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// lockJobColumns is what a single-job control reads of the job it locks, in the
// order lockedJobDest scans it.
const lockJobColumns = `id, state, kind, parent_job_id, priority, scheduled_at, expires_at, attempt, ` +
	`unique_key, unique_active_key, deleted_at, limit_name, limit_key`

// lockedJobDest returns where a row selected as lockJobColumns scans to.
func lockedJobDest(job *jobRow) []any {
	return []any{
		&job.ID, &job.State, &job.Kind, &job.ParentJobID, &job.Priority, &job.ScheduledAt, &job.ExpiresAt, &job.Attempt,
		&job.UniqueKey, &job.UniqueActiveKey, &job.DeletedAt, &job.LimitName, &job.LimitKey,
	}
}

// The locks a statement takes on the jobs it reads, on PostgreSQL. Whoever is about to
// change a job takes lockToUpdate, which is the lock its UPDATE takes anyway: two of them
// wait for each other, and SKIP LOCKED passes such a job over. It lets a key-share lock
// by, the one a child's end holds on its parent (groupDeclared), so nothing that happens
// to a parent waits for its children.
//
// lockToDelete is for a row about to be deleted. A DELETE conflicts with a key-share lock,
// so whoever deletes waits for it before it does anything else, holding nothing the other
// may want.
const (
	lockToUpdate = " FOR NO KEY UPDATE"
	lockToDelete = " FOR UPDATE"
)

// The statements that lock the jobs a control changes. Each reads live jobs
// only, but lockAnyJobSQL; PostgreSQL appends the lock, after the ORDER BY
// and LIMIT.
const (
	// lockJobSQL reads the job a single-job control decides from.
	lockJobSQL = `SELECT ` + lockJobColumns + ` FROM jobs WHERE id = $1 AND deleted_at IS NULL LIMIT 1`
	// lockAnyJobSQL reads the same of a job soft-deleted or not, for the two
	// controls that act on a deleted one: RestoreJob and PurgeJob.
	lockAnyJobSQL = `SELECT ` + lockJobColumns + ` FROM jobs WHERE id = $1 LIMIT 1`
	// lockJobStatesSQL reads the states of a batch's jobs, in id order: %s is
	// the id list (bindList).
	lockJobStatesSQL = `SELECT id, state FROM jobs WHERE id IN %s AND deleted_at IS NULL ORDER BY id`
)

// lockJob reads the job a control is about to change, on ex, locking its row on
// PostgreSQL (SQLite serializes writers). A concurrent change therefore commits
// first, and the control decides and records from what it then reads. A missing
// or soft-deleted job is ErrJobNotFound.
//
// It reads through Query rather than QueryRow: a connection pool that wraps
// another, a tracer's or a test's, can fail a query with an error of its own,
// but can't build a *sql.Row that carries one, so a failed QueryRow would
// surface as some other statement's error.
func lockJob(ctx context.Context, ex Executor, id string) (jobRow, error) {
	return lockJobRow(ctx, ex, lockJobSQL, lockToUpdate, id)
}

// lockAnyJob is lockJob for a job soft-deleted or not: only a missing row is
// ErrJobNotFound, and DeletedAt tells a deleted job from a live one.
func lockAnyJob(ctx context.Context, ex Executor, id string) (jobRow, error) {
	return lockJobRow(ctx, ex, lockAnyJobSQL, lockToUpdate, id)
}

// lockDoomedJob is lockAnyJob for a job about to be deleted.
func lockDoomedJob(ctx context.Context, ex Executor, id string) (jobRow, error) {
	return lockJobRow(ctx, ex, lockAnyJobSQL, lockToDelete, id)
}

// lockJobRow runs q, lockJobSQL or lockAnyJobSQL, for id, as lockJob documents, with
// lock on PostgreSQL.
func lockJobRow(ctx context.Context, ex Executor, q, lock, id string) (jobRow, error) {
	if dialectOf(ex) == DialectPostgres {
		q += lock
	}
	jobs, err := queryAll(ctx, ex, lockedJobDest, q, id)
	if err != nil {
		return jobRow{}, fmt.Errorf("flywheel: read job %q: %w", id, err)
	}
	if len(jobs) == 0 {
		return jobRow{}, ErrJobNotFound
	}
	return jobs[0], nil
}

// updateLockedJob applies upd to job, on ex, guarded on the state lockJob read.
// The row is locked, so the guard always matches; a miss means the row changed
// under the lock, and the control fails rather than record a change it didn't
// make. Every caller's upd sets updated_at itself.
//
// It reads back, from the update itself, whether something follows the job (hasNextSQL),
// for the step, the expiry it left (noteClearedExpiry), the job's limit (holdLimited), and
// with readQueue also its queue, for the wake its control sends once it commits: a control
// reads the queue only when it has a hub to wake.
func updateLockedJob(
	ctx context.Context, ex Executor, job jobRow, upd map[string]any, readQueue bool,
) (changedJob, error) {
	var a sqlArgs
	set := setList(&a, upd)
	query := "UPDATE jobs SET " + set + " WHERE id = " + a.bind(job.ID) + " AND " + inStatesSQL(&a, []string{job.State}) +
		" AND deleted_at IS NULL"
	changed, err := queryChangedJobs(ctx, ex, query, a.vals, readQueue)
	if err != nil {
		return changedJob{}, err
	}
	if len(changed) != 1 {
		return changedJob{}, fmt.Errorf("flywheel: job %q changed while it was locked", job.ID)
	}
	return changed[0], nil
}

// changedJob is what a control's update reads back of a job it changed.
type changedJob struct {
	ID string
	// HasNext is whether something follows the job (transition.HasNext).
	HasNext bool
	// ExpiresAt is the job's expiry after the update, nil for none.
	ExpiresAt *time.Time
	// LimitName and LimitKey are the limit the job is under, nil for none.
	LimitName, LimitKey *string
	// Queue is empty when the control did not ask for it.
	Queue string
}

// queryChangedJobs runs update, an UPDATE of jobs without its RETURNING, on ex and reads
// back each job it changed, with its queue when readQueue is set.
func queryChangedJobs(ctx context.Context, ex Executor, update string, args []any, readQueue bool) ([]changedJob, error) {
	update += " RETURNING id, " + hasNextSQL + ", expires_at, limit_name, limit_key"
	dest := func(c *changedJob) []any {
		return []any{&c.ID, &c.HasNext, &c.ExpiresAt, &c.LimitName, &c.LimitKey}
	}
	if readQueue {
		update += ", queue"
		dest = func(c *changedJob) []any {
			return []any{&c.ID, &c.HasNext, &c.ExpiresAt, &c.LimitName, &c.LimitKey, &c.Queue}
		}
	}
	return queryAll(ctx, ex, dest, update, args...)
}

// lockJobStates reads, on ex, the state of each job in ids, in id order, locking
// the rows the same way lockJob does, for a batch about to update them. The id
// order is the lock order, so two batches never lock in opposite orders. A job
// that is gone or soft-deleted is absent from the map.
func lockJobStates(ctx context.Context, ex Executor, ids []string) (map[string]JobState, error) {
	var a sqlArgs
	q := fmt.Sprintf(lockJobStatesSQL, a.bindList(ids))
	if dialectOf(ex) == DialectPostgres {
		q += lockToUpdate
	}
	var id, state string
	states := make(map[string]JobState, len(ids))
	if err := scanEach(ctx, ex, []any{&id, &state}, func() { states[id] = JobState(state) }, q, a.vals...); err != nil {
		return nil, fmt.Errorf("lock jobs: %w", err)
	}
	return states, nil
}

// updateJobs runs upd on the live jobs rows where selects, on ex, and returns the jobs
// it changed, in id order, each with whether something follows it, its expiry and its limit,
// and with readQueues also its queue, as updateLockedJob does for one.
// where writes the statement's conditions, joined by AND, binding their values
// on a after the SET list's, so the placeholders follow in the order their
// values were bound. Every caller's upd sets updated_at itself.
//
// Its error is the update's own, unwrapped, so a caller still recognizes a
// duplicate key or a deadlock.
func updateJobs(
	ctx context.Context, ex Executor, upd map[string]any, where func(a *sqlArgs) string, readQueues bool,
) ([]changedJob, error) {
	var a sqlArgs
	set := setList(&a, upd)
	query := "UPDATE jobs SET " + set + " WHERE " + where(&a) + " AND deleted_at IS NULL"
	changed, err := queryChangedJobs(ctx, ex, query, a.vals, readQueues)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(changed, func(x, y changedJob) int { return strings.Compare(x.ID, y.ID) })
	return changed, nil
}
