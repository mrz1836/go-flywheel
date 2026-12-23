package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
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
// child terminal runs it in the transaction that does so — the child's finalize,
// the lease sweep's discard, CancelJob, and each CancelByParent batch — so the
// enqueue is atomic with the child's own state change, and the continuation runs
// whichever way the last child ended.
//
// The overwhelmingly common case — a parent that declared no barrier — returns at
// the fast gate, having taken no lock and issued no completion count. When a barrier
// is declared it serializes concurrent completion checks on the parent row: without
// that, two children becoming terminal at once could each see the other as still
// pending under READ COMMITTED and neither fire. On SQLite the single-writer model
// already serializes those writes, so the row lock is taken on PostgreSQL alone.
//
// Its statements are plain SQL on ex, each on the parent's row by its id, and a
// soft-deleted parent's barrier does not fire: the gate (barrierGateSQL), the locked re-read
// (barrierLockSQL, with FOR UPDATE on PostgreSQL), the count of the pending
// children (barrierSiblingsSQL), the continuation's insert (conflictInsertChunk),
// and the clear (clearBarrierSQL). The clear and the continuation are stamped by
// clockOf: the database's now on PostgreSQL, else the context's clock.
//
// The finalize that declares a barrier runs it too, on its own job, when some of
// the children collided with existing unique keys (recordAttempt).
//
// spawnedBy is the job whose transition this check follows, that child or the
// declaring job itself, which an InsertHook on ctx's Client sees as the
// continuation's InsertInfo.SpawnedBy; a control's context carries no Client, so it runs no hook. spawnedByMetadata is
// that job's metadata when a finalize runs the check, so the continuation
// inherits its trace context; the sweep and the controls pass nil, and the
// continuation they fire inherits none. It is decoded only when the
// continuation is built.
//
// fired is true when this call fired the barrier: it inserted the continuation,
// or found it already enqueued, and cleared the barrier. A caller that keeps
// writing the parent's children after a fire must stop: the continuation is now
// the parent's one pending child.
func fireBarrierIfCompleteOn(
	ctx context.Context, ex Executor, parentID, spawnedBy string, spawnedByMetadata []byte,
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

	// A barrier is declared. Lock the parent row so concurrent completion checks
	// serialize on it, then re-read under the lock: a concurrent finalize may have
	// fired and cleared the barrier between the gate read and the lock.
	locked := barrierLockSQL
	if dialectOf(ex) == DialectPostgres {
		locked += " FOR UPDATE"
	}
	var (
		spec      []byte
		deletedAt *time.Time
	)
	switch err := ex.QueryRow(ctx, locked, parentID).Scan(&kind, &spec, &deletedAt); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("jobs: lock barrier parent: %w", err)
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

	// Count the parent's still-pending children, index-only via jobs_parent_state
	// (deleted_at IS NULL is in the statement because the partial index requires it).
	// This child's own terminal state is already applied in this transaction, so a
	// zero count means it is the last of the generation.
	var a sqlArgs
	var remaining int64
	if err := ex.QueryRow(ctx,
		fmt.Sprintf(barrierSiblingsSQL, a.bind(parentID), a.bindList(terminalStateStrings())), a.vals...,
	).Scan(&remaining); err != nil {
		return false, fmt.Errorf("jobs: count barrier siblings: %w", err)
	}
	if remaining > 0 {
		return false, nil
	}

	// Last child: enqueue the continuation, keyed so a torn retry can never enqueue it
	// twice, and clear the barrier so the continuation's own finalize skips the check.
	// It is built from the stored spec alone, never from a registry on ctx, so every
	// path that fires the barrier builds the same row.
	fu, err := followUpFromBarrierSpec(*kind, spec, parentID)
	if err != nil {
		return false, err
	}
	d, err := barrierSpecDefaults(spec)
	if err != nil {
		return false, err
	}
	now := clockOf(ctx, ex)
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

// The statements of a barrier, each on one parent's row by its id. The gate and
// the lock find a soft-deleted parent too, whose barrier waits for RestoreJob.
const (
	// barrierRoutingSQL reads the routing a continuation falls back on from the
	// parent declaring the barrier (resolveBarrierColumns). It runs before the
	// fence, so it reads a job deleted under its attempt too: the fence is what
	// finds that claim lost.
	barrierRoutingSQL = `SELECT executor_class, priority FROM jobs WHERE id = $1 LIMIT 1`
	// barrierGateSQL is the fast gate: whether the parent declared a barrier.
	barrierGateSQL = `SELECT barrier_kind FROM jobs WHERE id = $1 LIMIT 1`
	// barrierLockSQL re-reads the barrier, and whether the parent is deleted;
	// PostgreSQL appends FOR UPDATE.
	barrierLockSQL = `SELECT barrier_kind, barrier_spec, deleted_at FROM jobs WHERE id = $1 LIMIT 1`
	// barrierSiblingsSQL counts the parent's children not yet terminal: the
	// first %s is the parent's id, the second the terminal states, one
	// placeholder each.
	barrierSiblingsSQL = `SELECT count(*) FROM jobs WHERE parent_job_id = %s AND state NOT IN %s ` +
		`AND deleted_at IS NULL`
	// clearBarrierSQL clears a fired barrier: the first %s is the SET list
	// (setList), the second the parent's id.
	clearBarrierSQL = `UPDATE jobs SET %s WHERE id = %s AND deleted_at IS NULL`
)

// fireDiscardedParentsBarriers runs the barrier check once for each distinct
// parent of the jobs a sweep batch discarded, in the batch's transaction: a
// discard is a terminal transition like a finalize's, so it may complete its
// parent's generation. The parents are checked in id order, so two sweeps whose
// batches share parents lock those parent rows in the same order. jobs is in
// reclaim order, and a continuation is spawned by the last of its parent's
// children the batch discarded. The checks run on ex, the batch's transaction.
func fireDiscardedParentsBarriers(ctx context.Context, ex Executor, jobs []reclaimedJob) error {
	lastDiscarded := map[string]string{}
	for _, j := range jobs {
		if j.State == string(StateDiscarded) && j.ParentJobID != nil {
			lastDiscarded[*j.ParentJobID] = j.ID
		}
	}
	for _, parentID := range slices.Sorted(maps.Keys(lastDiscarded)) {
		if _, err := fireBarrierIfCompleteOn(ctx, ex, parentID, lastDiscarded[parentID], nil); err != nil {
			return err
		}
	}
	return nil
}

// barrierSpecDefaults returns the max attempts, timeout, and tags a barrier spec
// stored for its continuation. A spec that stored none of them, as one declared
// without the continuation kind's Defaults, yields zero values, which leave the
// runtime's max attempts, no timeout, and no tags.
func barrierSpecDefaults(specJSON jsonText) (*kindDefaults, error) {
	var spec barrierSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return nil, fmt.Errorf("jobs: unmarshal barrier spec: %w", err)
	}
	return &kindDefaults{
		maxAttempts: spec.MaxAttempts,
		timeout:     time.Duration(spec.TimeoutMs) * time.Millisecond,
		tags:        spec.Tags,
	}, nil
}

// followUpFromBarrierSpec reconstructs the continuation FollowUp from a parent's
// stored barrier columns. Parent is set so the continuation joins the same
// generation (and shows up in the parent's own Progress rollup), and the unique key
// is the parent id, so the barrier enqueues at most one continuation ever — even
// under a torn retry, where ON CONFLICT DO NOTHING absorbs the second insert.
func followUpFromBarrierSpec(kind string, specJSON jsonText, parentID string) (FollowUp, error) {
	var spec barrierSpec
	if err := json.Unmarshal(specJSON, &spec); err != nil {
		return FollowUp{}, fmt.Errorf("jobs: unmarshal barrier spec: %w", err)
	}
	return FollowUp{
		Kind:          kind,
		Args:          spec.Args,
		Queue:         spec.Queue,
		ExecutorClass: ExecutorClass(spec.ExecutorClass),
		Priority:      spec.Priority,
		Parent:        true,
		UniqueKey:     "barrier:" + parentID,
	}, nil
}
