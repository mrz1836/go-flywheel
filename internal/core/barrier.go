package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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
// The overwhelmingly common case — a finished parent that declared no barrier —
// returns at the gate (barrierDeclared), having taken no lock and looked at no
// child. When a barrier is declared, the check updates the parent row before it
// looks for a live child, so that concurrent checks take turns on that row: without
// it, two children becoming terminal at once could each see the other as still
// pending and neither fire.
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
// fire: the gate (barrierDeclared), the update that locks the parent and reads the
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
// fired is true when this call fired the barrier: it inserted the continuation,
// or found it already enqueued, and cleared the barrier. A caller that keeps
// writing the parent's children after a fire must stop: the continuation is now
// the parent's one pending child.
func fireBarrierIfCompleteOn(
	ctx context.Context, ex Executor, parentID, spawnedBy string, spawnedByMetadata []byte,
) (fired bool, err error) {
	if declared, err := barrierDeclared(ctx, ex, parentID); err != nil || !declared {
		return false, err
	}

	// Update the parent row so concurrent completion checks take turns on it, and
	// read the barrier back: a concurrent finalize may have fired and cleared it
	// between the gate and this one's turn.
	now := clockOf(ctx, ex)
	var (
		l         sqlArgs
		kind      *string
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
	switch live, err := hasLiveChild(ctx, ex, parentID); {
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

// barrierDeclared is the gate: it reports whether parentID has a barrier, by a plain
// read of its row on ex. A missing parent, one that was pruned, has none.
//
// On PostgreSQL a parent without one may be declaring it right now, in a finalize
// that is not committed. Its own children wait for that commit before they can end,
// but not a child that joined since the finalize looked at them: one inserted under
// the parent, retried or replayed meanwhile. Such a child would find no barrier and
// leave, while the others, once the parent has committed, see it as live and leave
// the end to it. So a parent that has not finished is read again with a share lock:
//
//   - A finalize that has updated the parent makes the read wait for its commit, and
//     return what it wrote.
//   - One that has not is made to wait for this child's commit. Its own look at the
//     children, a later statement, then finds this one ended.
//
// Share locks don't wait for each other, so the children of a running parent end
// side by side. The parent's own writes do wait for them, its lease renewals and its
// finalize, and a child that comes while one waits gets in ahead of it.
//
// The lock is taken in a savepoint when it has to wait, and dropped with it when a
// barrier has appeared, since the child then updates the parent's row. Children that
// waited together would otherwise each keep the others from that update, and deadlock.
//
// A transaction stricter than READ COMMITTED goes by its snapshot, in which the
// parent may read finished though it has been retried since. It takes the lock
// whatever the parent's state reads, and fails when the row has changed, with a
// serialization failure, which costs the attempt nothing (groupChangedError).
//
// On SQLite the transaction has the file, so no finalize runs beside it.
func barrierDeclared(ctx context.Context, ex Executor, parentID string) (bool, error) {
	var kind *string
	if dialectOf(ex) != DialectPostgres {
		err := ex.QueryRow(ctx, barrierGateSQL, parentID).Scan(&kind)
		return kind != nil, gateError(err)
	}
	var unsettled bool
	gate := fmt.Sprintf(barrierGatePostgresSQL, liveStatesSQL())
	if err := ex.QueryRow(ctx, gate, parentID).Scan(&kind, &unsettled); err != nil {
		return false, gateError(err)
	}
	if kind != nil || !unsettled {
		return kind != nil, nil
	}
	err := ex.QueryRow(ctx, barrierShareSQL+" SKIP LOCKED", parentID).Scan(&kind)
	if errors.Is(err, sql.ErrNoRows) { // Somebody is writing the row.
		err = inTx(ctx, ex, func(ex Executor) error {
			if err := ex.QueryRow(ctx, barrierShareSQL, parentID).Scan(&kind); err != nil {
				return err
			}
			if kind != nil {
				return errBarrierAppeared
			}
			return nil
		})
		if errors.Is(err, errBarrierAppeared) {
			err = nil
		}
	}
	return kind != nil, gateError(asGroupChange(err))
}

// errBarrierAppeared rolls back the savepoint barrierDeclared waited in.
var errBarrierAppeared = errors.New("a barrier has appeared")

// gateError is what barrierDeclared returns for err, the error of one of its reads:
// nil for a missing parent, which has no barrier.
func gateError(err error) error {
	if err == nil || errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	return fmt.Errorf("jobs: read barrier gate: %w", err)
}

// hasLiveChild reports whether parentID has a child that has not ended, on ex. A
// soft-deleted child doesn't count.
//
// It looks for the first live child in jobs_parent_state, one short search for each
// live state on PostgreSQL (liveChildPostgresSQL) and one in all on SQLite
// (liveChildSQL), so the children that have ended cost it nothing once PostgreSQL has
// cleaned up after them. Until then the index has an entry for each live state an
// ended child was in. The first probe that passes over an entry nobody can see any
// longer marks it, and the next ones skip it. While an older transaction is open
// anywhere in the database nothing can be marked, and every probe reads the row
// behind each entry it passes.
func hasLiveChild(ctx context.Context, ex Executor, parentID string) (bool, error) {
	query := fmt.Sprintf(liveChildSQL, liveStatesSQL())
	if dialectOf(ex) == DialectPostgres {
		query = liveChildPostgresSQL()
	}
	var one int
	switch err := ex.QueryRow(ctx, query, parentID).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: look for a live child: %w", err)
	}
	return true, nil
}

// lockLiveChildren locks every live child of parentID, on ex, a PostgreSQL
// transaction. Only the finalize of a parent that declares a barrier runs it, before
// it writes the parent's own row (advanceAttempt), so that no child the parent
// already has ends unseen. Few parents have one: a retried parent whose first run's
// children are still at work, or a parent that a host's own insert gave a child.
//
// A child whose end is not committed yet makes the lock wait, and has then ended. A
// child that has not begun to end waits for the parent to commit, and then finds the
// barrier. In a REPEATABLE READ transaction of the parent's own the lock fails with a
// serialization failure when a child has changed since the snapshot.
//
// The rows are only locked. A new version of a child's row would make the child's own
// REPEATABLE READ transaction fail on that row, which spends its attempt; it fails at
// the gate instead (barrierDeclared), which doesn't.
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

// The statements of a barrier: its parent's, each on that row by its id, and the
// two that look at the parent's children. The gate and the lock find a soft-deleted
// parent too, whose barrier waits for RestoreJob.
const (
	// barrierRoutingSQL reads the routing a continuation falls back on from the
	// parent declaring the barrier (resolveBarrierColumns). It runs before the
	// fence, so it reads a job deleted under its attempt too: the fence is what
	// finds that claim lost.
	barrierRoutingSQL = `SELECT executor_class, priority FROM jobs WHERE id = $1 LIMIT 1`
	// barrierGateSQL is the gate on SQLite: whether the parent declared a barrier.
	barrierGateSQL = `SELECT barrier_kind FROM jobs WHERE id = $1 LIMIT 1`
	// barrierGatePostgresSQL is the gate on PostgreSQL, which also reads whether the
	// answer can still change under the transaction: the parent is live (%s is the live
	// states), or the transaction goes by a snapshot.
	barrierGatePostgresSQL = `SELECT barrier_kind, state IN %s OR ` +
		`current_setting('transaction_isolation') IN ('repeatable read', 'serializable') FROM jobs WHERE id = $1 LIMIT 1`
	// barrierShareSQL reads the gate again, and locks the parent's row against the
	// finalize that would declare a barrier on it. With SKIP LOCKED after it, it returns
	// no row instead of waiting for a transaction that is writing the row.
	barrierShareSQL = `SELECT barrier_kind FROM jobs WHERE id = $1 FOR SHARE`
	// barrierLockSQL locks the parent's row by updating it, and reads back the
	// barrier and whether the parent is deleted: the first %s is the SET list
	// (setList), updated_at alone, the second the parent's id.
	barrierLockSQL = `UPDATE jobs SET %s WHERE id = %s RETURNING barrier_kind, barrier_spec, deleted_at`
	// liveChildSQL finds one live child of $1 on SQLite: %s is the live states
	// (liveStatesSQL). Without the ORDER BY, SQLite scans the table once ANALYZE has
	// told it that much of it is one parent's live children, though they may have ended
	// since. In this order it reads jobs_parent_state, which has it.
	liveChildSQL = `SELECT 1 FROM jobs WHERE parent_job_id = $1 AND state IN %s AND deleted_at IS NULL ` +
		`ORDER BY parent_job_id DESC, state DESC LIMIT 1`
	// liveChildInStateSQL finds one child of $1 in the state %[1]s on PostgreSQL. It is
	// written for the planner, whose statistics may be older than the whole generation.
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
	liveChildInStateSQL = `SELECT 1 FROM (SELECT 1 FROM jobs WHERE (parent_job_id, state) >= ($1, '%[1]s') ` +
		`AND (parent_job_id, state) <= ($1, '%[1]s') AND parent_job_id IS NOT NULL AND deleted_at IS NULL ` +
		`ORDER BY parent_job_id DESC, state DESC LIMIT 1) AS %[1]s`
	// lockLiveChildrenSQL locks the live children of $1 in id order, and counts them:
	// %s is the live states. PostgreSQL checks the state again on a row it waited for,
	// so a child that ended meanwhile is left out.
	//
	// The state is written as an expression so that no index on state can serve it: with
	// old statistics the planner would read every live job through jobs_state. As it is,
	// it reads the parent's children, the ended ones too, through jobs_parent_state, or
	// scans the table when its statistics say that the table holds little else.
	lockLiveChildrenSQL = `SELECT count(*) FROM (SELECT 1 FROM jobs WHERE parent_job_id = $1 AND state || '' IN %s ` +
		`AND deleted_at IS NULL ORDER BY id FOR UPDATE) AS live`
	// clearBarrierSQL clears a fired barrier: the first %s is the SET list
	// (setList), the second the parent's id.
	clearBarrierSQL = `UPDATE jobs SET %s WHERE id = %s AND deleted_at IS NULL`
)

// liveChildPostgresSQL is the probe for one live child of $1 on PostgreSQL: a search
// for each live state (liveChildInStateSQL), of which the first to find a child is the
// last to run. available comes last, since a generation near its end has none left but
// the most entries that are not cleaned up yet.
func liveChildPostgresSQL() string {
	states := nonTerminalStateStrings()
	probes := make([]string, 0, len(states))
	for _, state := range slices.Backward(states) {
		probes = append(probes, fmt.Sprintf(liveChildInStateSQL, state))
	}
	return strings.Join(probes, " UNION ALL ") + " LIMIT 1"
}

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
