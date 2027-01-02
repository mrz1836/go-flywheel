package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// A group is a job and its children. It is open while any of them is live, the parent
// included, and it is judged when a child ends and when the parent does: the end that
// leaves none live enqueues what the parent's last successful run declared
// (Result.OnChildrenEnd, stored in jobs.on_children_end), in its own transaction.

// validateChildrenEnd refuses a Result.OnChildrenEnd that no end could follow, because
// result returns no child, and otherwise returns the list as it is stored. What an
// entry leaves empty is filled from its kind's defaults in the Registry ctx carries,
// the Runner's when a Runner finalizes. It runs before any row is written, so a bad
// list fails the whole finalize.
func validateChildrenEnd(ctx context.Context, result Result) (jsonText, error) {
	if !slices.ContainsFunc(result.FollowUps, func(fu FollowUp) bool { return fu.Parent }) {
		return nil, ErrNoChildren
	}
	next, err := storeContinuations("on_children_end", result.OnChildrenEnd, kindRegistryFrom(ctx))
	if err != nil {
		return nil, err
	}
	list, err := json.Marshal(childrenEndList{Next: next})
	return jsonText(list), err
}

// openGate is what the first look at a parent says of its group.
type openGate struct {
	// declared is whether the parent has a list for the end of its children.
	declared bool
	// unsettled is whether one may appear while the transaction runs.
	unsettled bool
	// snapshot is whether the transaction is stricter than READ COMMITTED, so that every
	// read of it goes by the view it began with.
	snapshot bool
}

// readGates is the first look at the groups of some children that ended, by the ids of
// their parents: one plain read of the parents' rows on ex, soft-deleted ones included.
// A parent that is gone, pruned or purged, is absent, and has no list.
//
// This is all that the end of an ordinary child costs, and on SQLite always: the
// transaction has the file there, so no finalize runs beside it.
func readGates(ctx context.Context, ex Executor, parentIDs []string) (map[string]openGate, error) {
	var (
		a     sqlArgs
		id    string
		g     openGate
		gates = make(map[string]openGate, len(parentIDs))
		query string
		dest  = []any{&id, &g.declared}
	)
	if dialectOf(ex) == DialectPostgres {
		query = fmt.Sprintf(groupGatePostgresSQL, liveStatesSQL(), a.bindList(parentIDs))
		dest = append(dest, &g.unsettled, &g.snapshot)
	} else {
		query = fmt.Sprintf(groupGateSQL, a.bindList(parentIDs))
	}
	if err := scanEach(ctx, ex, dest, func() { gates[id] = g }, query, a.vals...); err != nil {
		return nil, fmt.Errorf("jobs: read what follows a parent's children: %w", err)
	}
	return gates, nil
}

// groupDeclared reports whether parentID has a list for the end of its children, by
// what readGates read of it. It is asked by a child that has just ended in ex's
// transaction.
//
// On PostgreSQL a parent without one may be declaring it right now, in a finalize
// that is not committed. Its own children wait for that commit before they can end,
// but not a child that joined since the finalize looked at them: one inserted under
// the parent, retried or replayed meanwhile. Such a child would find no list and
// leave, while the others, once the parent has committed, see it as live and leave
// the end to it. So a parent that has not finished is read again with a key-share
// lock, which conflicts with the lock such a finalize takes (lockDeclaring):
//
//   - A finalize that has taken it makes the read wait for its commit, and return what
//     it wrote.
//   - One that has not is made to wait for this child's commit. Its own look at the
//     children, a later statement, then finds this one ended.
//
// Nothing else the runtime does to a job conflicts with a key-share lock (lockToUpdate),
// so a parent whose children end all the time renews its lease, and is cancelled, swept
// and claimed, as if they did not. Nor do the children wait for each other, or for the
// update by which one of them then takes its turn on the parent (lockGroup).
//
// A transaction stricter than READ COMMITTED goes by its snapshot, in which the
// parent may read finished though it has been retried since. It takes the lock
// whatever the parent's state reads, and takes a share lock, which fails when the row
// has changed at all since the snapshot, with a serialization failure, which costs the
// attempt nothing (groupChangedError). A key-share lock would let the change of a parent
// that has declared a list by: PostgreSQL marks it as one that key-share lockers must
// heed only when the declaring transaction held no other lock on the row before
// (lockDeclaring), and a host's own statement may well take one. The price is that a
// renewal of the parent's lease fails such a child too, and that the child, once it has
// looked, holds the renewals up until it commits.
func groupDeclared(ctx context.Context, ex Executor, parentID string, gate openGate) (bool, error) {
	if gate.declared || !gate.unsettled {
		return gate.declared, nil
	}
	query := groupKeyShareSQL
	if gate.snapshot {
		query = groupShareSQL
	}
	var declared bool
	err := ex.QueryRow(ctx, query, parentID).Scan(&declared)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("jobs: read what follows a parent's children: %w", asGroupChange(err))
	}
	return declared, nil
}

// lockGroup takes a child's turn on its parent, whose group it is about to judge, and
// reports whether there is something to judge: the parent has a list, and has ended. A
// live parent's group is judged when the parent ends. The parent may be soft-deleted.
//
// The turn is taken with an UPDATE because a SELECT … FOR UPDATE holds only under
// READ COMMITTED. A child that completes in its worker's REPEATABLE READ transaction
// keeps the snapshot that transaction began with. Once a sibling's transaction has
// committed, it would get the row lock, and then still read that sibling as live. A
// row the sibling has updated since the snapshot, though, PostgreSQL refuses to
// update, with a serialization failure (40001), and the worker's retry reads the
// truth. updated_at is in no index, so the update stays cheap.
func lockGroup(ctx context.Context, ex Executor, parentID string) (bool, error) {
	var (
		a        sqlArgs
		state    string
		declared bool
	)
	query := fmt.Sprintf(groupLockSQL, setList(&a, map[string]any{"updated_at": clockOf(ctx, ex).value()}), a.bind(parentID))
	switch err := ex.QueryRow(ctx, query, a.vals...).Scan(&state, &declared); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: lock the parent of a group: %w", asGroupChange(err))
	}
	return declared && isTerminalStateString(state), nil
}

// endGroup ends g when none of its children is live, and enqueues what follows that
// end, on ex. The call's transaction has updated the parent's row already, by the
// parent's own move or in lockGroup, so that calls about one group take turns; its look
// for a live child is a new statement, which under READ COMMITTED sees what committed
// while the update waited.
//
// ending is the run of a child whose finalize the call is, which is recorded after the
// step, or "".
//
// The children are counted once, only here. The end is counted too, whether or not an
// entry follows it: it is what tells an undo that its group has ended again since
// (EndedJob.StillEnded).
func endGroup(ctx context.Context, ex Executor, g group, ending string) error {
	if live, err := hasLiveChild(ctx, ex, g.parentID); err != nil || live {
		return err
	}
	if g.parent == nil {
		read, err := readFollowed(ctx, ex, []string{g.parentID})
		if err != nil {
			return err
		}
		j := read[g.parentID]
		g.parent = &j
	}
	parentID, parent := g.parentID, *g.parent
	list, err := childrenEndOf(parent.OnChildrenEnd)
	if err != nil {
		return err
	}
	counts, err := queryStateCounts(ctx, ex, progressCountsSQL, parentID)
	if err != nil {
		return fmt.Errorf("jobs: count the children of a group: %w", err)
	}
	children, total := make(map[JobState]int, len(counts)), 0
	for state, n := range counts {
		children[JobState(state)] = n
		total += n
	}
	succeeded := children[StateSucceeded] == total
	list.Ends++
	if err := setListCount(ctx, ex, parentID, "ends", list.Ends); err != nil {
		return err
	}
	if !slices.ContainsFunc(list.Next, func(e storedContinuation) bool { return e.On.holds(succeeded) }) {
		return nil
	}

	ended, err := endedGroup(ctx, ex, parent, g.move, children, ending)
	if err != nil {
		return err
	}
	ended.Children, ended.Skipped, ended.ends = children, list.Skipped, list.Ends
	b := newContinuationBuilder(ctx, ex)
	rows, err := b.matching(ctx, nil, list.Next, parent, succeeded, ended)
	if err != nil {
		return err
	}
	return b.insert(ctx, ex, rows)
}

// endedGroup is the parent of a group as it is now, with how its last attempt went,
// and whether an attempt of any of the group's jobs may still run. own is the parent's
// own move when the call ended it, and says how the attempt went before a finalize has
// recorded it; the zero transition otherwise.
func endedGroup(
	ctx context.Context, ex Executor, parent followedJob, own transition, children map[JobState]int, ending string,
) (EndedJob, error) {
	var run lastRun
	if own.RunID != "" {
		run = own.lastRun()
	} else if parent.Attempt > 0 {
		runs, err := readLastRuns(ctx, ex, []string{parent.ID})
		if err != nil {
			return EndedJob{}, err
		}
		var began bool
		if run, began = runs[parent.ID]; !began && parent.State == string(StateDiscarded) {
			// Its process died between the claim and the run stub. Only the sweep discards a
			// job whose attempt has no run.
			run.Outcome, run.Crashed = OutcomeCrashed, true
		}
	}
	reason := ReasonSucceeded
	switch JobState(parent.State) {
	case StateCancelled:
		reason = ReasonCancelled
	case StateExpired:
		reason = ReasonExpired
	case StateDiscarded:
		switch {
		case run.Crashed:
			// The sweep ended the job. What its worker returned after that didn't, and a
			// crash records no error.
			reason, run.Class, run.Message = ReasonCrashed, "", ""
		case run.Outcome == OutcomeInterrupted:
			reason = ReasonInterrupted
		default:
			reason = ReasonFailed
		}
	}
	e := endedJobOf(parent, run, reason)
	e.AttemptMayRun = reason != ReasonSucceeded && run.mayRun()
	failed := unsuccessfulStates()
	if e.AttemptMayRun || !slices.ContainsFunc(failed, func(s JobState) bool { return children[s] > 0 }) {
		return e, nil
	}
	a := sqlArgs{vals: []any{parent.ID}}
	other := ""
	if ending != "" {
		other = " AND r.id <> " + a.bind(ending)
	}
	var one int
	switch err := ex.QueryRow(ctx, fmt.Sprintf(childAttemptMayRunSQL, statesSQL(stateStrings(failed)), other), a.vals...).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
	case err != nil:
		return EndedJob{}, fmt.Errorf("jobs: look for a child's attempt that may run: %w", err)
	default:
		e.AttemptMayRun = true
	}
	return e, nil
}

// setListCount writes n under name, "ends" or "skipped", in the on_children_end of
// parentID, whose row the transaction ex runs on has updated already.
func setListCount(ctx context.Context, ex Executor, parentID, name string, n int) error {
	query := `UPDATE jobs SET on_children_end = json_set(on_children_end, '$.` + name + `', $1) WHERE id = $2`
	if dialectOf(ex) == DialectPostgres {
		query = `UPDATE jobs SET on_children_end = jsonb_set(on_children_end, '{` + name + `}', to_jsonb($1::bigint)) WHERE id = $2`
	}
	if _, err := ex.Exec(ctx, query, n, parentID); err != nil {
		return fmt.Errorf("jobs: write the %s of a group: %w", name, err)
	}
	return nil
}

// outsideGroup counts the keys, those of the children parentID's finalize could not
// enqueue, that a job outside parentID's group holds. The holder of any other is a
// child of parentID already: one an earlier run enqueued, or one in the same result.
func outsideGroup(ctx context.Context, ex Executor, parentID string, keys []string) (int, error) {
	inside := make(map[string]bool, len(keys))
	for chunk := range slices.Chunk(keys, maxBatchSize) {
		var (
			a      sqlArgs
			key    string
			holder *string
		)
		if err := scanEach(ctx, ex, []any{&key, &holder}, func() { inside[key] = deref(holder) == parentID },
			fmt.Sprintf(groupKeyHoldersSQL, a.bindList(chunk)), a.vals...); err != nil {
			return 0, fmt.Errorf("jobs: read who holds a child's key: %w", err)
		}
	}
	outside := 0
	for _, key := range keys {
		if !inside[key] {
			outside++
		}
	}
	return outside, nil
}

// forgetEndedGroups clears the on_children_end of the jobs in ids that no live child
// is left of, on ex. The jobs are finished parents that a retry or a replay has just
// put back to work. A group without a live child has been judged, and its list must
// not be judged again with the parent's next end. With one, the list stays: the group
// is judged when the parent ends again, by the list its run returns, or else by this
// one.
func forgetEndedGroups(ctx context.Context, ex Executor, ids []string) error {
	var a sqlArgs
	var parent string
	open := map[string]bool{}
	if err := scanEach(ctx, ex, []any{&parent}, func() { open[parent] = true },
		fmt.Sprintf(openGroupsSQL, a.bindList(ids), liveStatesSQL()), a.vals...); err != nil {
		return fmt.Errorf("jobs: look for the live children of a retried job: %w", err)
	}
	judged := slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return open[id] })
	if len(judged) == 0 {
		return nil
	}
	a = sqlArgs{}
	if _, err := ex.Exec(ctx, fmt.Sprintf(forgetGroupsSQL, a.bindList(judged)), a.vals...); err != nil {
		return fmt.Errorf("jobs: forget a retried job's group: %w", err)
	}
	return nil
}

// hasLiveChild reports whether parentID has a child that has not ended, on ex. A
// soft-deleted child doesn't count.
//
// It looks for the first live child in jobs_parent_state, one short search for each
// live state on PostgreSQL (liveChildInStatesSQL) and one in all on SQLite
// (liveChildSQL), so the children that have ended cost it nothing once PostgreSQL has
// cleaned up after them. Until then the index has an entry for each live state an
// ended child was in. The first probe that passes over an entry nobody can see any
// longer marks it, and the next ones skip it. While an older transaction is open
// anywhere in the database nothing can be marked, and every probe reads the row
// behind each entry it passes.
func hasLiveChild(ctx context.Context, ex Executor, parentID string) (bool, error) {
	var one int
	switch err := ex.QueryRow(ctx, liveChildQuery(dialectOf(ex)), parentID).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: look for a live child: %w", err)
	}
	return true, nil
}

// lockLiveChildren locks every live child of parentID, on ex, a PostgreSQL
// transaction. Only the finalize of a parent that returns OnChildrenEnd runs it, before
// it writes the parent's own row (advanceAttempt), so that no child the parent
// already has ends unseen. Few parents have one: a retried parent whose first run's
// children are still at work, or a parent that a host's own insert gave a child.
//
// A child whose end is not committed yet makes the lock wait, and has then ended. A
// child that has not begun to end waits for the parent to commit, and then finds the
// list. In a REPEATABLE READ transaction of the parent's own the lock fails with a
// serialization failure when a child has changed since the snapshot.
//
// The parent then locks its own row (lockDeclaring), for the children it does not know of.
//
// The rows are only locked. A new version of a child's row would make the child's own
// REPEATABLE READ transaction fail on that row, which spends its attempt; it fails at
// the gate instead (groupDeclared), which doesn't.
//
// The rows are taken in id order, the order in which every batched control takes
// them.
//
// It probes for a live child first. Most parents have none, and the statement that
// locks them can cost a scan of the table (lockLiveChildrenSQL). Nothing is missed for
// it: a child whose end is not committed still reads as live, and one that is made
// live after the probe has not looked at the parent yet.
func lockLiveChildren(ctx context.Context, ex Executor, parentID string) error {
	if found, err := hasLiveChild(ctx, ex, parentID); err != nil || !found {
		return err
	}
	var live int64
	if err := ex.QueryRow(ctx, fmt.Sprintf(lockLiveChildrenSQL, liveStatesSQL()), parentID).Scan(&live); err != nil {
		return fmt.Errorf("jobs: lock the live children: %w", asGroupChange(err))
	}
	return nil
}

// lockDeclaring locks the row of parentID against the children that look at it for a list
// (groupDeclared), on ex, a PostgreSQL transaction that is about to write one there. A
// child that has looked and not committed makes it wait, and has then ended by the time
// the parent looks for a live child.
//
// The lock is held until the transaction ends, so a child that comes later waits for the
// commit, and then reads the list. The update that writes the list leaves the job's id
// alone, so by itself it would conflict with no key-share lock. That matters after the
// commit alone, to a child whose snapshot is older: PostgreSQL marks the row's old version
// as one it must fail on only when this lock and the update are the first the transaction
// has on the row. In a CompleteTx the worker's transaction may hold another one, by a
// foreign key or a lock of its own, so such a child takes a stronger lock (groupDeclared).
func lockDeclaring(ctx context.Context, ex Executor, parentID string) error {
	var one int
	switch err := ex.QueryRow(ctx, lockDeclaringSQL, parentID).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows): // It was purged, and the fence will find nothing.
		return nil
	case err != nil:
		return fmt.Errorf("jobs: lock a job that something is to follow: %w", err)
	}
	return nil
}

// groupChangedError marks a serialization failure that a transaction met on the row
// of a parent or of a parent's live child: another job of the group ended, was
// retried, or renewed its lease, after the transaction had fixed what it sees. Running
// again is all it takes, and it can't go on for ever: the failures stop when the
// others have stopped. Its text is the cause's own.
type groupChangedError struct{ cause error }

// Error returns the cause's message unchanged.
func (e *groupChangedError) Error() string { return e.cause.Error() }

// Unwrap exposes the cause, whose SQLSTATE the callers that rerun a transaction read.
func (e *groupChangedError) Unwrap() error { return e.cause }

// asGroupChange marks err as a groupChangedError when it is a serialization failure,
// and returns any other error as it is.
func asGroupChange(err error) error {
	if !isSerializationFailure(err) {
		return err
	}
	return &groupChangedError{cause: err}
}

// The statements of a group: its parent's, each on that row by its id, and those that
// look at the parent's children. A group is judged whether or not its parent is
// soft-deleted, so the parent's say nothing of it.
const (
	// groupGateSQL is the first look at some parents on SQLite, by their ids (%s):
	// whether each has a list for the end of its children.
	groupGateSQL = `SELECT id, on_children_end IS NOT NULL FROM jobs WHERE id IN %s`
	// groupGatePostgresSQL is the same on PostgreSQL, which also reads whether the
	// answer can still change under the transaction: the parent is live (%[1]s is the
	// live states), or the transaction goes by a snapshot.
	groupGatePostgresSQL = `SELECT id, on_children_end IS NOT NULL, state IN %[1]s OR strict, strict FROM jobs, ` +
		`(SELECT current_setting('transaction_isolation') IN ('repeatable read', 'serializable') AS strict) AS tx ` +
		`WHERE id IN %[2]s`
	// groupKeyShareSQL looks again, and locks the parent's row against the finalize that
	// would declare a list on it (lockDeclaringSQL).
	groupKeyShareSQL = `SELECT on_children_end IS NOT NULL FROM jobs WHERE id = $1 FOR KEY SHARE`
	// groupShareSQL is the same in a transaction that goes by a snapshot: it fails when
	// the row has changed since.
	groupShareSQL = `SELECT on_children_end IS NOT NULL FROM jobs WHERE id = $1 FOR SHARE`
	// lockDeclaringSQL locks a job's own row before its finalize declares a list on it.
	// Of the locks on a job that stays, it is the only one a key-share lock conflicts with.
	lockDeclaringSQL = `SELECT 1 FROM jobs WHERE id = $1 FOR UPDATE`
	// groupLockSQL locks the parent's row by updating it, and reads back its state and
	// whether it has a list: the first %s is the SET list (setList), updated_at alone,
	// the second the parent's id.
	groupLockSQL = `UPDATE jobs SET %s WHERE id = %s RETURNING state, on_children_end IS NOT NULL`
	// liveChildSQL finds one live child of $1 on SQLite: %s is the live states
	// (liveStatesSQL). Without the ORDER BY, SQLite scans the table once ANALYZE has
	// told it that much of it is one parent's live children, though they may have ended
	// since. In this order it reads jobs_parent_state, which has it. That holds for a
	// bound id alone: for another table's column SQLite sorts what it scanned.
	liveChildSQL = `SELECT 1 FROM jobs WHERE parent_job_id = $1 AND state IN %s AND deleted_at IS NULL ` +
		`ORDER BY parent_job_id DESC, state DESC LIMIT 1`
	// liveChildInStateSQL finds one child of %[2]s in the state %[1]s. It is
	// written for PostgreSQL's planner, whose statistics may be older than the whole group.
	// With the plain conditions it reads jobs_state when they say that few jobs are
	// live, and passes every other live job, or scans the table when they say that much
	// of it is this parent's live children, and passes every ended one.
	//
	// A comparison of the pair (parent_job_id, state) can be searched only in an index
	// that begins with it, and the bounds here leave one key. The ORDER BY keeps the
	// planner from a scan: it would have to read and sort the whole table first.
	//
	// The order is descending because of the entries that are not cleaned up yet
	// (hasLiveChild). Equal entries are kept in the order of their rows, and children
	// are claimed in the order they were inserted, so the live ones are among the last.
	liveChildInStateSQL = `SELECT 1 FROM (SELECT 1 FROM jobs AS child ` +
		`WHERE (child.parent_job_id, child.state) >= (%[2]s, '%[1]s') AND (child.parent_job_id, child.state) <= (%[2]s, '%[1]s') ` +
		`AND child.parent_job_id IS NOT NULL AND child.deleted_at IS NULL ` +
		`ORDER BY child.parent_job_id DESC, child.state DESC LIMIT 1) AS %[1]s`
	// lockLiveChildrenSQL locks the live children of $1 in id order, and counts them:
	// %s is the live states. PostgreSQL checks the state again on a row it waited for,
	// so a child that ended meanwhile is left out.
	//
	// The state is written as an expression so that no index on state can serve it: with
	// old statistics the planner would read every live job through jobs_state. As it is,
	// it reads the parent's children, the ended ones too, through jobs_parent_state, or
	// scans the table when its statistics say that the table holds little else.
	lockLiveChildrenSQL = `SELECT count(*) FROM (SELECT 1 FROM jobs WHERE parent_job_id = $1 AND state || '' IN %s ` +
		`AND deleted_at IS NULL ORDER BY id` + lockToUpdate + `) AS live`
	// childAttemptMayRunSQL finds a child of $1 that ended without success, in one of the
	// states %[1]s, and whose last attempt has not returned, as far as its run says. %[2]s
	// leaves out a run that is about to be recorded. The state is an expression as in
	// lockLiveChildrenSQL.
	childAttemptMayRunSQL = `SELECT 1 FROM jobs JOIN job_runs AS r ON r.job_id = jobs.id AND r.attempt = jobs.attempt ` +
		`WHERE jobs.parent_job_id = $1 AND jobs.state || '' IN %[1]s AND jobs.deleted_at IS NULL ` +
		`AND r.outcome IN ('started', 'crashed')%[2]s LIMIT 1`
	// groupKeyHoldersSQL reads which job's child holds each of some unique keys (%s). A
	// holder that is soft-deleted counts as no child, as everywhere in a group.
	groupKeyHoldersSQL = `SELECT unique_key, parent_job_id FROM jobs WHERE unique_key IN %s AND deleted_at IS NULL`
	// openGroupsSQL reads which of some parents, by their ids (%[1]s), have a live child:
	// %[2]s is the live states. The state is an expression as in lockLiveChildrenSQL.
	openGroupsSQL = `SELECT DISTINCT parent_job_id FROM jobs WHERE parent_job_id IN %[1]s AND state || '' IN %[2]s ` +
		`AND deleted_at IS NULL`
	// forgetGroupsSQL clears the list of some parents, by their ids.
	forgetGroupsSQL = `UPDATE jobs SET on_children_end = NULL WHERE id IN %s AND on_children_end IS NOT NULL`
)

// liveChildQuery is the probe for one live child of $1 on dialect d: liveChildSQL, or
// on PostgreSQL liveChildInStatesSQL.
func liveChildQuery(d Dialect) string {
	if d == DialectPostgres {
		return liveChildInStatesSQL("$1")
	}
	return fmt.Sprintf(liveChildSQL, liveStatesSQL())
}

// liveChildInStatesSQL is a probe for one live child of parent, a bound value or a column
// of the statement around it: a search for each live state (liveChildInStateSQL), of which
// the first to find a child is the last to run. available comes last, since a group near
// its end has none left but the most entries that are not cleaned up yet.
func liveChildInStatesSQL(parent string) string {
	states := nonTerminalStateStrings()
	probes := make([]string, 0, len(states))
	for _, state := range slices.Backward(states) {
		probes = append(probes, fmt.Sprintf(liveChildInStateSQL, state, parent))
	}
	return strings.Join(probes, " UNION ALL ") + " LIMIT 1"
}
