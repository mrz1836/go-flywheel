package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// barrierSpec is the fully-resolved continuation stored in jobs.barrier_spec: the
// defaulted routing, the continuation kind's max attempts, timeout, and tags,
// and the marshaled args, so every path that fires the barrier builds the same
// continuation from the spec alone, without a registry or a re-read of the
// parent's columns.
//
// MaxAttempts, TimeoutMs, and Tags are omitted when zero. A spec that carries
// none of them, as every spec declared without the kind's Defaults does, builds
// a continuation with the runtime's max attempts, no timeout, and no tags.
type barrierSpec struct {
	Args          json.RawMessage `json:"args,omitempty"`
	Queue         string          `json:"queue"`
	ExecutorClass string          `json:"executor_class"`
	Priority      int             `json:"priority"`
	MaxAttempts   int             `json:"max_attempts,omitempty"`
	TimeoutMs     int             `json:"timeout_ms,omitempty"`
	Tags          []string        `json:"tags,omitempty"`
}

// validateBarrier rejects a barrier that could never fire or would cost too much:
// it must name a continuation kind, cover at least one child, and stay within the
// configured ceiling. It runs before any row is written, so a bad barrier fails the
// whole finalize rather than half-declaring itself.
func validateBarrier(result Result, maxChildren int) error {
	if result.Barrier.Kind == "" {
		return newValidationError("barrier kind", "is required")
	}
	if err := validateRouting("barrier", result.Barrier.Kind, result.Barrier.Queue, result.Barrier.ExecutorClass); err != nil {
		return err
	}
	children := 0
	for i := range result.FollowUps {
		if result.FollowUps[i].Parent {
			children++
		}
	}
	if children == 0 {
		return ErrBarrierNoChildren
	}
	if children > maxChildren {
		return ErrBarrierTooWide
	}
	return nil
}

// resolveBarrierColumns builds the barrier_kind and barrier_spec column values for
// the spawning job's row, resolving the continuation when the barrier is declared
// so the later fire needs no defaulting. Each of queue, executor class, and
// priority takes the Barrier's own value, then the continuation kind's default,
// then the parent's; max attempts, the timeout, and the tags take the kind's
// default, or stay unset for the runtime's.
//
// The kind's defaults come from the Registry ctx carries, which is the Runner's
// when a Runner finalizes (the finalize's own context); on any other context
// there are none. queue is on the RawJob; executor_class and priority are read
// from the parent row on ex (barrierRoutingSQL), which is the rare declaration
// path rather than a per-finalize cost.
func resolveBarrierColumns(ctx context.Context, ex Executor, raw RawJob, b *Barrier) (string, jsonText, error) {
	var parentClass string
	var parentPriority int
	if err := ex.QueryRow(ctx, barrierRoutingSQL, raw.ID).Scan(&parentClass, &parentPriority); err != nil {
		return "", nil, fmt.Errorf("jobs: read barrier parent routing: %w", err)
	}
	args, err := json.Marshal(b.Args)
	if err != nil {
		return "", nil, &refusedResultError{cause: fmt.Errorf("jobs: marshal barrier args: %w", err)}
	}
	routed := kindDefaultsFrom(ctx, b.Kind).applyTo(
		InsertOpts{Queue: b.Queue, Priority: b.Priority, ExecutorClass: b.ExecutorClass},
	)
	spec := barrierSpec{
		Args:          args,
		Queue:         orString(routed.Queue, raw.Queue),
		ExecutorClass: orString(string(routed.ExecutorClass), parentClass),
		Priority:      orInt(routed.Priority, parentPriority),
		MaxAttempts:   routed.MaxAttempts,
		Tags:          routed.Tags,
	}
	if routed.Timeout > 0 {
		spec.TimeoutMs = int(routed.Timeout.Milliseconds())
	}
	specJSON, err := json.Marshal(spec)
	if err != nil {
		return "", nil, fmt.Errorf("jobs: marshal barrier spec: %w", err)
	}
	return b.Kind, storableJSON(specJSON), nil
}

// fireBarrierIfCompleteOn enqueues a parent's barrier continuation when the
// child that just became terminal in ex's transaction was the last of the
// generation still pending, and reports whether it did. Every path that makes a
// child terminal runs it in the transaction that does so, through
// afterTransitions, so the enqueue is atomic with the child's own state change, and
// the continuation runs whichever way the last child ended. RestoreJob runs it on
// the job it brings back.
//
// The overwhelmingly common case — a parent that declared no barrier — returns at
// the fast gate, having taken no lock and looked at no child. When a barrier
// is declared, the check updates the parent row before it looks for a live child, so
// that concurrent checks take turns on that row: without it, two children becoming
// terminal at once could each see the other as still pending and neither fire.
//
// The turn is taken with an UPDATE because a SELECT … FOR UPDATE holds only under
// READ COMMITTED. A child that completes in its worker's REPEATABLE READ transaction
// keeps the snapshot that transaction began with. Once a sibling's transaction has
// committed, it would get the row lock, and then still read that sibling as live. A
// row the sibling has updated since the snapshot, though, PostgreSQL refuses to
// update, with a serialization failure (40001), and the worker's retry reads the
// truth. updated_at is in no index, so the update stays cheap.
//
// Its statements are plain SQL on ex, and a soft-deleted parent's barrier does not
// fire: the gate (barrierGateSQL), the update that locks the parent and reads the
// barrier back (barrierLockSQL), the look for a live child (hasLiveChild), the
// continuation's insert (conflictInsertChunk), and the clear (clearBarrierSQL). Each
// is a statement of its own, so that under READ COMMITTED the look sees what
// committed while the update waited. The stamps are clockOf's: the database's now on
// PostgreSQL, else the context's clock.
//
// spawnedBy is the job whose move this check follows: the child that ended, the
// job that declared the barrier when its own end is what is checked, or the job a
// restore brought back. An InsertHook on ctx's Client sees it as the continuation's
// InsertInfo.SpawnedBy; a control's context carries no Client, so it runs no hook.
// spawnedByMetadata is that job's metadata when a finalize runs the check, so the
// continuation inherits its trace context; the sweep and the controls pass nil, and
// the continuation they fire inherits none. It is decoded only when the
// continuation is built.
//
// declaring is set for the job's own barrier when its finalize declares it and
// enqueued none of the children (transition.NoChildEnqueued). It changes how a live
// child is looked for (hasLiveChild).
//
// fired is true when this call fired the barrier: it inserted the continuation,
// or found it already enqueued, and cleared the barrier. A caller that keeps
// writing the parent's children after a fire must stop: the continuation is now
// the parent's one pending child.
func fireBarrierIfCompleteOn(
	ctx context.Context, ex Executor, parentID, spawnedBy string, spawnedByMetadata []byte, declaring bool,
) (fired bool, err error) {
	// Fast gate: a plain read of the parent's barrier_kind by primary key. A parent
	// with no barrier — every parent that did not declare one — returns here, having
	// touched nothing else.
	var kind *string
	switch err := ex.QueryRow(ctx, barrierGateSQL, parentID).Scan(&kind); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil // the parent row is gone (pruned); nothing to fire
	case err != nil:
		return false, fmt.Errorf("jobs: read barrier gate: %w", err)
	}
	if kind == nil {
		return false, nil
	}

	// A barrier is declared. Update the parent row so concurrent completion checks
	// take turns on it, and read the barrier back: a concurrent finalize may have
	// fired and cleared it between the gate read and this one's turn.
	now := clockOf(ctx, ex)
	var (
		l         sqlArgs
		spec      []byte
		deletedAt *time.Time
	)
	lock := fmt.Sprintf(barrierLockSQL, setList(&l, map[string]any{"updated_at": now.value()}), l.bind(parentID))
	switch err := ex.QueryRow(ctx, lock, l.vals...).Scan(&kind, &spec, &deletedAt); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: lock barrier parent: %w", asGroupChange(err))
	}
	if kind == nil {
		return false, nil // a concurrent write already fired and cleared it
	}
	if deletedAt != nil {
		// A deleted parent's barrier waits: RestoreJob runs this check again. The
		// row is locked first because a restore may be in flight: either it commits
		// before this read, or it waits for this child's finish to commit and
		// counts it. Going by an unlocked read, each could miss the other.
		return false, nil
	}

	// This child's own terminal state is already applied in this transaction, so
	// with no live child left it was the last of the generation.
	switch live, err := hasLiveChild(ctx, ex, parentID, declaring); {
	case err != nil:
		return false, err
	case live:
		return false, nil
	}

	// Last child: enqueue the continuation, keyed so a torn retry can never enqueue it
	// twice, and clear the barrier so the continuation's own finalize skips the check.
	// It is built from the stored spec alone, never from a registry on ctx, so every
	// path that fires the barrier builds the same row.
	fu, d, err := followUpFromBarrierSpec(*kind, spec, parentID)
	if err != nil {
		return false, err
	}
	row, err := buildChildRow(ctx, now, fu, parentID, spawnedBy, InsertSourceBarrier, d,
		traceContextOf(spawnedByMetadata))
	if err != nil {
		return false, err
	}
	if _, err := conflictInsertChunk(ctx, ex, []jobRow{row}); err != nil {
		return false, fmt.Errorf("jobs: enqueue barrier continuation: %w", err)
	}
	var c sqlArgs
	set := setList(&c, map[string]any{"barrier_kind": nil, "barrier_spec": nil, "updated_at": now.value()})
	if _, err := ex.Exec(ctx, fmt.Sprintf(clearBarrierSQL, set, c.bind(parentID)), c.vals...); err != nil {
		return false, fmt.Errorf("jobs: clear fired barrier: %w", err)
	}
	return true, nil
}

// hasLiveChild reports whether parentID has a child that has not ended, on ex. A
// soft-deleted child doesn't count.
//
// It is one probe of jobs_parent_state for the first live child it meets
// (liveChildSQL), so it costs the same however many children there are.
//
// A parent that is declaring its barrier, with none of the declared children
// enqueued, updates its live children instead (updateLiveChildren), on PostgreSQL.
// No child was made to wait by this finalize: one added since its first update of
// them may be ending right now, uncommitted. The probe would read that child as
// live and leave the end to it, while the child, which can't see the uncommitted
// barrier, leaves it to nobody. The update waits for the child instead, and then
// finds it ended; or it comes first, and the child waits and finds the barrier.
//
// This update comes after the parent's own row was locked, so a child that a retried
// parent was given since its first one, and that ends under the barrier of its first
// run, can meet it the other way round. PostgreSQL then fails one of the two with a
// deadlock, and neither end is lost: that transaction rolls back whole.
func hasLiveChild(ctx context.Context, ex Executor, parentID string, declaring bool) (bool, error) {
	if declaring && dialectOf(ex) == DialectPostgres {
		n, err := updateLiveChildren(ctx, ex, parentID)
		return n > 0, err
	}
	var one int
	switch err := ex.QueryRow(ctx, fmt.Sprintf(liveChildSQL, liveStatesSQL()), parentID, parentID).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: look for a live child: %w", err)
	}
	return true, nil
}

// updateLiveChildren stamps updated_at on every live child of parentID, on ex, and
// returns how many there were. Only the finalize of a parent that declares a barrier
// runs it, on PostgreSQL, so that no child the parent already has ends unseen. Few
// parents have one: a retried parent whose first run's children are still at work,
// or a parent that a host's own insert gave a child.
//
// A child whose end is not committed yet makes the update wait, and has then ended
// and is left out. A child that has not begun to end waits for the parent to commit,
// and then finds the barrier. Updating the rows is what holds for a child in a
// REPEATABLE READ transaction too: with a lock alone, its own update would succeed
// once the parent had committed, and it would go on to read the parent as it was
// before the barrier. After an update it fails with a serialization failure, as in
// fireBarrierIfCompleteOn, and its retry finds the barrier.
//
// The rows are taken in id order, the order in which every batched control takes
// them. advanceAttempt says why they are taken before the parent's own row.
func updateLiveChildren(ctx context.Context, ex Executor, parentID string) (int64, error) {
	var a sqlArgs
	parent := a.bind(parentID)
	set := setList(&a, map[string]any{"updated_at": clockOf(ctx, ex).value()})
	n, err := ex.Exec(ctx, fmt.Sprintf(updateLiveChildrenSQL, parent, liveStatesSQL(), set), a.vals...)
	if err != nil {
		return 0, fmt.Errorf("jobs: update the live children: %w", asGroupChange(err))
	}
	return n, nil
}

// groupChangedError marks a serialization failure that a transaction met on the row
// of a parent or of a parent's live child: another job of the group ended, or renewed
// its lease, after the transaction had fixed what it sees. Running again is all it
// takes, and it can't go on for ever: the failures stop when the others have stopped.
// Its text is the cause's own.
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

// The statements of a barrier: its parent's, each on that row by its id, and the
// two that look at the parent's children. The gate and the lock find a soft-deleted
// parent too, whose barrier waits for RestoreJob.
const (
	// barrierRoutingSQL reads the routing a continuation falls back on from the
	// parent declaring the barrier (resolveBarrierColumns). It runs before the
	// fence, so it reads a job deleted under its attempt too: the fence is what
	// finds that claim lost.
	barrierRoutingSQL = `SELECT executor_class, priority FROM jobs WHERE id = $1 LIMIT 1`
	// barrierGateSQL is the fast gate: whether the parent declared a barrier.
	barrierGateSQL = `SELECT barrier_kind FROM jobs WHERE id = $1 LIMIT 1`
	// barrierLockSQL locks the parent's row by updating it, and reads back the
	// barrier and whether the parent is deleted: the first %s is the SET list
	// (setList), updated_at alone, the second the parent's id.
	barrierLockSQL = `UPDATE jobs SET %s WHERE id = %s RETURNING barrier_kind, barrier_spec, deleted_at`
	// liveChildSQL finds one live child of a parent, whose id is both $1 and $2:
	// %s is the live states (liveStatesSQL).
	//
	// The ORDER BY is there for the planner. Asked for any one row, both dialects
	// scan the table when their statistics say that much of it is this parent's live
	// children, expecting to meet one at once. Statistics date from before the
	// children ended, and the scan then reads past every ended one. Only
	// jobs_parent_state returns rows in the order asked for here, so that is what
	// they read, whatever the statistics say. PostgreSQL drops a column compared
	// with one value from an ORDER BY, and any index on state would do for what is
	// left, so the parent is an IN of its id twice.
	//
	// The order is descending because of what PostgreSQL has not vacuumed yet. The
	// index still has an entry for each live state an ended child was in, and equal
	// entries are kept in the order of their rows. Children are claimed in the order
	// they were inserted, so the live ones are among the last.
	liveChildSQL = `SELECT 1 FROM jobs WHERE parent_job_id IN ($1, $2) AND state IN %s ` +
		`AND deleted_at IS NULL ORDER BY parent_job_id DESC, state DESC LIMIT 1`
	// updateLiveChildrenSQL updates a parent's live children, locked in id order:
	// the first %s is the parent's id, the second the live states, the third the SET
	// list (setList). PostgreSQL checks the state again on a row it waited for, so a
	// child that ended meanwhile is left out.
	updateLiveChildrenSQL = `WITH live AS (SELECT id FROM jobs WHERE parent_job_id = %s AND state IN %s ` +
		`AND deleted_at IS NULL ORDER BY id FOR UPDATE) UPDATE jobs SET %s FROM live WHERE jobs.id = live.id`
	// clearBarrierSQL clears a fired barrier: the first %s is the SET list
	// (setList), the second the parent's id.
	clearBarrierSQL = `UPDATE jobs SET %s WHERE id = %s AND deleted_at IS NULL`
)

// followUpFromBarrierSpec reconstructs the continuation FollowUp, and the
// defaults it is built with, from a parent's stored barrier columns. Parent is
// set so the continuation joins the same generation (and shows up in the
// parent's own Progress rollup), and the unique key is the parent id, so the
// barrier enqueues at most one continuation ever — even under a torn retry,
// where ON CONFLICT DO NOTHING absorbs the second insert.
//
// The defaults are the max attempts, timeout, and tags the spec stored. A spec
// that stored none of them, as one declared without the continuation kind's
// Defaults, yields zero values, which leave the runtime's max attempts, no
// timeout, and no tags.
func followUpFromBarrierSpec(kind string, specJSON jsonText, parentID string) (FollowUp, *kindDefaults, error) {
	var spec barrierSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return FollowUp{}, nil, fmt.Errorf("jobs: unmarshal barrier spec: %w", err)
	}
	fu := FollowUp{
		Kind:          kind,
		Args:          spec.Args,
		Queue:         spec.Queue,
		ExecutorClass: ExecutorClass(spec.ExecutorClass),
		Priority:      spec.Priority,
		Parent:        true,
		UniqueKey:     "barrier:" + parentID,
	}
	defaults := &kindDefaults{
		maxAttempts: spec.MaxAttempts,
		timeout:     time.Duration(spec.TimeoutMs) * time.Millisecond,
		tags:        spec.Tags,
	}
	return fu, defaults, nil
}
