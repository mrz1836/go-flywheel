package core

import (
	"context"
	"fmt"
)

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
	// snoozed. A replay that targets cancelled or expired jobs also counts here each one
	// whose attempt is still running, which it leaves as it is.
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
	// back is whether it puts the children back to work: the resume. Those under a
	// limit are then held (holdLimited), and the queues of all that a batch changed
	// are woken once it commits, when the context carries a hub. The batch reads no
	// scheduled_at, so a child paused while deferred costs a woken runner one
	// empty claim.
	back bool
}

// PauseByParent pauses every waiting child of a parent — available, retryable,
// scheduled, or held — so no further child is claimed. It is
// state-guarded: a terminal child is never touched (counted in SkippedTerminal),
// and a running child is left to finalize (counted in SkippedRunning). A running
// attempt is not interrupted, and its job is not paused: if it is retried or
// snoozed, it is claimed again. Call again to pause it. A paused child still expires
// at its expiry, as PauseJob says.
//
// The work is bounded — one transaction per batch, BatchSize children each —
// exactly like the lease sweep. A paused child leaves the scope, so the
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
		op:      "pause",
		action:  AuditPaused,
		source:  stateStrings(pausableStates()),
		updates: func(now dbClock) map[string]any { return stateUpdates(StatePaused, now) },
	})
}

// ResumeByParent returns every paused child of a parent to available. It resumes
// only jobs paused by PauseByParent — its source state is paused alone — so a child
// deferred to a future time by its own backoff is not disturbed. A resumed child
// keeps its scheduled_at, so one paused while deferred stays deferred rather than
// becoming claimable early, and its expiry, as ResumeJob says. One under a limit is
// held, as ResumeJob leaves it too.
//
// It is bounded and cancellable on the same terms as PauseByParent, and records
// one AuditResumed entry per child it changed the way PauseByParent records its
// pauses.
func ResumeByParent(ctx context.Context, db Executor, parentJobID string, opts ScopeOpts) (ScopeResult, error) {
	return scopeByParent(ctx, db, parentJobID, opts, scopeTransition{
		op:      "resume",
		action:  AuditResumed,
		source:  []string{string(StatePaused)},
		updates: func(now dbClock) map[string]any { return stateUpdates(StateAvailable, now) },
		back:    true,
	})
}

// CancelByParent moves every non-running, non-terminal child of a parent — paused,
// held, available, retryable, or scheduled — to the terminal cancelled state, stamping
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
		op:      "cancel",
		action:  AuditCancelled,
		source:  stateStrings(waitingStates()),
		updates: cancelUpdates,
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
	count := func(states []string) (n int64, err error) {
		var a sqlArgs
		query := "SELECT count(*) FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) +
			" AND " + inStatesSQL(&a, states) + " AND deleted_at IS NULL"
		err = ex.QueryRow(ctx, query, a.vals...).Scan(&n)
		return n, err
	}
	if result.SkippedRunning, err = count([]string{string(StateRunning)}); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s by parent: count running: %w", t.op, err)
	}
	if result.SkippedTerminal, err = count(terminalStateStrings()); err != nil {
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
		q := "SELECT id, parent_job_id FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) + " AND " +
			inStatesSQL(&a, t.source) + " AND deleted_at IS NULL " + limitSQL(&a, dialectOf(ex), batchSize)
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
		wakes := t.back && wakeupsFrom(ctx) != nil
		moved, e := updateJobs(ctx, ex, t.updates(now), func(a *sqlArgs) string {
			return "id IN " + a.bindList(ids) + " AND " + inStatesSQL(a, t.source)
		}, wakes)
		if e != nil {
			return e
		}
		changed = int64(len(moved))
		if changed == 0 {
			return nil
		}
		if t.back {
			if e := holdLimited(ctx, ex, now, moved...); e != nil {
				return e
			}
		}
		if wakes {
			noteBack(ctx, ex, moved...)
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
		if e := recordAudit(ctx, ex, actor, now, changes); e != nil {
			return e
		}
		return freePlacesOf(ctx, ex, moved, states)
	})
	return selected, changed, err
}
