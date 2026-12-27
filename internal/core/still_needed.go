package core

import (
	"context"
	"fmt"
	"maps"
	"slices"
)

// A finished job is still needed while something may yet read it, on a continuation's behalf
// or a batch's. That is the case in three situations:
//
//   - The job is in a group that has not ended and whose end something follows, as the
//     parent or as a child. The end reads the list off the parent's row, and counts the
//     children that are there: without a failed one it would be a success.
//   - A job that has not finished follows it, or follows its parent. That job may ask
//     whether what it follows is still as it ended (EndedJob.StillEnded), and what the
//     children made (ChildOutputs).
//   - It is the row of a batch (BatchKind) of which an item has not finished, whether or not
//     something follows the batch. The row holds the batch's key, without which the same batch
//     could be inserted again beside its own items.
//
// Retention, RetentionStatus, DeleteJob, PurgeJob and the bulk delete all go by the one
// condition stillNeededSQL writes, and leave such a job alone.
//
// Nothing locks what the condition finds. It is asked in one statement, of jobs that the
// transaction holds by then, or that the statement itself takes. A group that ends meanwhile
// is either still open to that statement, or its continuation is there. In two statements it
// could be neither.

// jobIDTypesSQL reads whether each id column of jobs is uuid, or a domain that comes down
// to it, on PostgreSQL.
const jobIDTypesSQL = `WITH RECURSIVE types AS (` +
	`SELECT a.attname::text AS name, t.oid, t.typbasetype FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid ` +
	`WHERE a.attrelid = 'jobs'::regclass AND a.attname IN ('id', 'parent_job_id', 'source_job_id') ` +
	`UNION ALL SELECT types.name, t.oid, t.typbasetype FROM types JOIN pg_type t ON t.oid = types.typbasetype) ` +
	`SELECT name, oid = 'uuid'::regtype FROM types WHERE typbasetype = 0`

// The searches of stillNeededSQL, each for one row. All are scalar subqueries rather than
// an EXISTS, because PostgreSQL may run a correlated EXISTS under an OR as a hash of every
// unfinished job in the table.
const (
	// anyFollowerSQL finds out whether any job follows another. It names no row of the
	// statement around it, so it runs once however many jobs that asks about, and the
	// searches for a job's own followers don't run at all in a database that uses no
	// continuation. Without the index jobs_source, which such a database can do without, each
	// of those would be a scan of the table.
	anyFollowerSQL = `SELECT 1 FROM jobs AS any_follower WHERE any_follower.source_job_id IS NOT NULL ` +
		`AND any_follower.deleted_at IS NULL ORDER BY any_follower.source_job_id LIMIT 1`
	// followerSQL finds a job that follows %[1]s and has not finished: %[2]s is the live
	// states (liveStatesSQL). Those that have finished may be read and passed, since a job
	// has only a few followers for each time it ended.
	//
	// It is written for the planner as liveChildInStateSQL is, and on both dialects: with
	// a plain comparison either may scan the table for every job it asks about, when the
	// statistics are old. The pairs can be searched in jobs_source alone, and the bounds
	// take in every state there is. The state itself is compared as an expression, so that
	// no index on it can serve: the planner would read every live job.
	followerSQL = `SELECT 1 FROM jobs AS follower WHERE (follower.source_job_id, follower.state) >= (%[1]s, '') ` +
		`AND (follower.source_job_id, follower.state) <= (%[1]s, 'zz') AND follower.source_job_id IS NOT NULL ` +
		`AND follower.state || '' IN %[2]s AND follower.deleted_at IS NULL ` +
		`ORDER BY follower.source_job_id DESC, follower.state DESC LIMIT 1`
	// openParentSQL finds the parent %[1]s when something follows the end of its group and
	// the group has not ended: %[2]s is the live states, and %[3]s the search for a live
	// child of the same parent (liveChildInStatesSQL).
	openParentSQL = `SELECT 1 FROM jobs AS parent WHERE parent.id = %[1]s AND parent.on_children_end IS NOT NULL ` +
		`AND (parent.state IN %[2]s OR (%[3]s) IS NOT NULL)`
)

// stillNeededSQL returns the condition that a finished job, a row of jobs, is still needed
// by what follows it or its group. It binds no value and is never NULL.
//
// In a database that uses no continuation it costs one look at the empty jobs_source for the
// whole statement, and for a child its parent's row. In another, each job costs a search of
// jobs_source, and a child two. Only a job with a list for the end of its children, or whose
// parent has one, and the row of a batch, cost the searches for a live child.
//
// A soft-deleted child is not part of its group, and is needed only by what follows it
// itself. A soft-deleted parent is still judged, and is needed as any other is.
//
// On PostgreSQL it first reads the types of the three id columns, for the whole call. A host
// may declare one uuid and another text, which have no = between them, and the job's own id
// is cast to the type of the column it is compared with, so that the column's index serves.
func stillNeededSQL(ctx context.Context, db Executor) (string, error) {
	as := func(id, _ string) string { return id }
	if dialectOf(db) == DialectPostgres {
		var (
			column string
			isUUID bool
			uuids  = map[string]bool{}
		)
		if err := scanEach(ctx, db, []any{&column, &isUUID}, func() { uuids[column] = isUUID }, jobIDTypesSQL); err != nil {
			return "", fmt.Errorf("read the types of the job ids: %w", err)
		}
		as = func(id, column string) string {
			if uuids[column] {
				return id + "::uuid"
			}
			return id + "::text"
		}
	}
	const (
		id      = "jobs.id"
		parent  = "jobs.parent_job_id"
		isChild = `(jobs.parent_job_id IS NOT NULL AND jobs.deleted_at IS NULL)`
	)
	finds := func(search string) string { return `(` + search + `) IS NOT NULL` }
	followed := func(id string) string {
		return finds(fmt.Sprintf(followerSQL, as(id, "source_job_id"), liveStatesSQL()))
	}
	return `((` + finds(anyFollowerSQL) + ` AND (` + followed(id) + ` OR (` + isChild + ` AND ` + followed(parent) + `)))` +
		` OR ((jobs.on_children_end IS NOT NULL OR jobs.kind = '` + BatchKind + `') AND ` + finds(liveChildInStatesSQL(as(id, "parent_job_id"))) + `)` +
		` OR (` + isChild + ` AND ` +
		finds(fmt.Sprintf(openParentSQL, as(parent, "id"), liveStatesSQL(), liveChildInStatesSQL(parent))) + `))`, nil
}

// lockNeeded is readNeeded for jobs that the transaction ex runs on holds locked and is about
// to delete.
//
// A parent that has not finished and has no list may be writing one right now, in a
// finalize that has already counted its children. So the transaction first takes, on
// PostgreSQL, the place among that parent's children that one which ends takes
// (groupDeclared): it waits for such a finalize, and then sees the list, or the finalize
// waits for it, and then counts the children that are left. Retention takes no such place:
// what it deletes finished long before, and a child that a parent still at work has not
// declared for yet may go in any case.
func lockNeeded(ctx context.Context, ex Executor, needed string, jobs []jobRow) (map[string]bool, error) {
	var parents []string
	for _, j := range jobs {
		if j.ParentJobID != nil && j.DeletedAt == nil {
			parents = append(parents, *j.ParentJobID)
		}
	}
	if len(parents) > 0 && dialectOf(ex) == DialectPostgres {
		slices.Sort(parents)
		gates, err := readGates(ctx, ex, slices.Compact(parents))
		if err != nil {
			return nil, err
		}
		for _, id := range slices.Sorted(maps.Keys(gates)) {
			if _, err := groupDeclared(ctx, ex, id, gates[id]); err != nil {
				return nil, err
			}
		}
	}
	return readNeeded(ctx, ex, needed, jobs)
}

// neededChunk is the most jobs one statement of readNeeded asks about. About a few thousand,
// PostgreSQL may take the statement to be worth compiling, and that costs more than asking.
const neededChunk = 500

// readNeeded reads which of jobs, finished jobs, are still needed, by id, each in one
// statement: needed is the condition stillNeededSQL wrote.
func readNeeded(ctx context.Context, ex Executor, needed string, jobs []jobRow) (map[string]bool, error) {
	out := make(map[string]bool, len(jobs))
	for chunk := range slices.Chunk(jobs, neededChunk) {
		var (
			a     sqlArgs
			id    string
			still bool
			ids   = make([]string, len(chunk))
		)
		for i, j := range chunk {
			ids[i] = j.ID
		}
		query := `SELECT id, ` + needed + ` FROM jobs WHERE id IN ` + a.bindList(ids)
		if err := scanEach(ctx, ex, []any{&id, &still}, func() { out[id] = still }, query, a.vals...); err != nil {
			return nil, fmt.Errorf("read whether a job is still needed: %w", err)
		}
	}
	return out, nil
}

// inUncompiledTx is inTx with PostgreSQL's JIT turned off, for the statements that ask of
// whole pages whether each job is still needed. Their plans have so many small searches that
// PostgreSQL, with statistics that are a little old, compiles every one of them anew, which
// can take several times as long as running it. The setting ends with the transaction, and a
// caller's own keeps what it has.
func inUncompiledTx(ctx context.Context, db Executor, fn func(ex Executor) error) error {
	return inTx(ctx, db, func(ex Executor) error {
		if beginsPostgresTx(db) {
			if _, err := ex.Exec(ctx, `SET LOCAL jit = off`); err != nil {
				return fmt.Errorf("turn jit off: %w", err)
			}
		}
		return fn(ex)
	})
}

// beginsPostgresTx reports whether inTx on db begins a transaction of its own, on
// PostgreSQL, rather than a savepoint in a caller's.
func beginsPostgresTx(db Executor) bool {
	_, begins := db.(Beginner)
	return begins && dialectOf(db) == DialectPostgres
}

// refuseNeeded returns ErrStillNeeded when job, a finished job that the control on ex has
// locked and is about to delete, is still needed.
func refuseNeeded(ctx context.Context, ex Executor, job jobRow) error {
	needed, err := stillNeededSQL(ctx, ex)
	if err != nil {
		return err
	}
	still, err := lockNeeded(ctx, ex, needed, []jobRow{job})
	if err != nil {
		return err
	}
	if still[job.ID] {
		return ErrStillNeeded
	}
	return nil
}
