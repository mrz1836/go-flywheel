package core

import (
	"context"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"time"
)

// ReplayOpts configures a bulk replay. It embeds RetryOpts, so the budget
// restoration and delay a single retry offers apply to every job in the cohort —
// ResetAttempts is what makes a replay grant a real second life rather than the
// one-more-try a plain retry gives (see RetryOpts).
//
// A replay never touches a job whose attempt is still running, so it never runs a
// job's work twice at once: a running job, and a finished one whose attempt has
// not returned (RetryOpts.Force). It ignores RetryOpts.AllowRunning; a single
// RetryJobWithOptions is the way to re-queue such a job deliberately.
// RetryOpts.IfState is refused with a *ValidationError: States chooses a replay's
// jobs.
//
// A job under a limit (InsertOpts.Limit) is held where another would be available, until it is
// due and its limit lets it in, as RetryJob leaves one.
//
// It clears an expiry (InsertOpts.ExpiresAt) that the job's new due time reaches, each by
// its own under a Stagger, or that has passed, as RetryJobWithOptions does. A later one
// stays. Its audit entries don't name what it cleared.
//
// Each replayed job gets one AuditReplayed entry in its batch's transaction,
// recording the state it changed from and these retry options, with
// allow_running false.
type ReplayOpts struct {
	RetryOpts

	// States filters which jobs are replayed. Empty replays discarded jobs only —
	// the overwhelmingly common intent, and the safe default: a bulk replay must
	// never re-run work that succeeded by accident. Naming StateSucceeded here
	// additionally requires RetryOpts.Force, or the call returns ErrJobTerminal.
	// It never replays the row that stands for a batch, of the kind flywheel:batch, which
	// counts in ScopeResult.SkippedTerminal: replay the batch's items (ReplayByParent).
	// Naming StateRunning is refused, before any write, with a *ValidationError on
	// "states". Naming StateCancelled replays the cancelled jobs whose attempt has
	// returned and leaves a cancelled job whose attempt is still running as it is,
	// counted in ScopeResult.SkippedRunning. Naming StateExpired replays the expired ones,
	// under the same guard.
	//
	// The states named here should be terminal ones — a replay reasons about
	// finished work. The accounting in ScopeResult is stated over the terminal
	// jobs a replay targets and the running ones it never interrupts.
	States []JobState

	// Kinds, when non-empty, restricts the replay to these job kinds. It is one of
	// the two bounds an unscoped Replay accepts; it also further narrows a
	// ReplayByParent when a parent's children span more than one kind.
	Kinds []string

	// FailedSince, when non-zero, restricts the replay to jobs finalized at or after
	// it, so an incident window can be replayed without touching older failures. It
	// is the other bound an unscoped Replay accepts.
	FailedSince time.Time

	// Stagger, when > 0, spreads the replayed cohort's scheduled_at uniformly across
	// that window instead of making every job immediately available — how a
	// 30,000-job replay avoids arriving at a just-recovered dependency all at once.
	// Job i of n (a global index across batches, over the pre-counted cohort) lands
	// at base + Stagger*i/n, where base is now + Delay. The placement is
	// deterministic — no randomness — so an operator can predict when the last job
	// lands, and it is reproducible.
	//
	// n counts every job the replay targets, including the ones it leaves terminal
	// because their UniqueActiveKey is held, and such a job keeps its slot unused:
	// the jobs after it land where they would have, so the window stays an upper
	// bound and the gaps are negligible unless much of the cohort shares keys.
	//
	// Stagger shapes arrival; it is not a rate ceiling. It does not cap how fast the
	// cohort is claimed once each job is due, only when each becomes due. For a cap
	// on the claim rate, give the runner a Limiter (RunnerConfig.Limiter).
	Stagger time.Duration

	// BatchSize is the number of jobs per transaction: zero or negative selects
	// 1,000, and above 5,000 reads 5,000.
	BatchSize int
}

// batchSize resolves the configured batch size, applying defaultScopeBatchSize for
// a non-positive value and the maximum above it — so a replay and the scoped controls bound a transaction
// identically, and no value is ever unbounded.
func (o ReplayOpts) batchSize() int {
	return boundedBatchSize(o.BatchSize, defaultScopeBatchSize)
}

// replayStates returns the states a replay targets, defaulting an empty States to
// discarded alone — the safe default that never re-runs succeeded work.
func (o ReplayOpts) replayStates() []JobState {
	if len(o.States) == 0 {
		return []JobState{StateDiscarded}
	}
	return o.States
}

// ReplayByParent returns the matching children of a parent to available in bounded
// batches, restoring their retry budget when ResetAttempts is set. It is the bulk
// form of RetryJobWithOptions scoped to a lineage, so replaying a cohort is one
// call and one bounded loop rather than N per-id transactions.
//
// It is state-guarded exactly like the scoped controls: a running child is left to
// finalize (SkippedRunning), and a terminal child in a state the replay does not
// target is left alone (SkippedTerminal) — a succeeded child is never replayed
// unless States names its state and Force is set. A States that names running is
// refused before any write, and a finished child whose attempt is still running
// (RetryOpts.Force) is left as it is (SkippedRunning), so a replay never starts a child's
// work beside an attempt still running. It replays the discarded children by default.
// Kinds, when set, further narrows the cohort to those kinds, and FailedSince to
// jobs finalized within an incident window.
//
// It never puts a child live while another job holds its UniqueActiveKey, which the
// unique index would reject: a targeted child whose key another job holds live
// when its batch runs stays terminal, counted in SkippedActiveKey, and the replay
// carries on past it. Of the targeted children in one batch that share a key, the
// first in id order is replayed; a child in a later batch is skipped while that
// one is live, and replayed if it has already finished. When States names a live
// state, a targeted child that is already live keeps its key. A skipped child can
// be replayed once the job holding its key finishes.
//
// The work is bounded — one transaction per batch, BatchSize children each — and
// cancellation is checked between batches, so a cancelled replay is partial
// progress returned alongside the wrapped context error, with the committed batches
// kept.
//
// Each batch locks the children it is about to replay, in id order (FOR NO KEY UPDATE on
// PostgreSQL), and writes one AuditReplayed entry per child it returned to
// available, in its own transaction: attributed to the context's actor
// (WithActor; the system when there is none), with via "parent" and the parent's
// id. A child left terminal for its key gets no entry, and a batch rerun after a
// lost race writes its entries once. A batch reads back the ids its update changed
// with RETURNING id, which its statement carries on every executor, so it records
// exactly the children it changed. An actor the history can't record is refused
// with a *ValidationError before anything is read.
func ReplayByParent(ctx context.Context, db Executor, parentJobID string, opts ReplayOpts) (ScopeResult, error) {
	scope := func(a *sqlArgs, states []string) []string {
		return applyKindFilter(a, []string{"parent_job_id = " + a.bind(parentJobID), inStatesSQL(a, states)}, opts.Kinds)
	}
	return replay(ctx, db, scope, "replay by parent", auditScope{via: "parent", parentJobID: parentJobID}, opts)
}

// Replay returns every job matching opts to available, unscoped by lineage,
// restoring their retry budget when ResetAttempts is set. It is the incident-shaped
// recovery: replay a kind that a downed dependency failed, bounded to the outage
// window.
//
// Kinds or FailedSince must bound it. An unbounded replay of every discarded job in
// the database is almost never the intent, so a Replay with neither set returns
// ErrReplayUnbounded rather than doing something enormous by accident — use
// ReplayByParent to bound a replay by lineage instead.
//
// It carries the same state guards (a running job, or a finished one whose
// attempt is still running, is never replayed), UniqueActiveKey rule, batching,
// cancellation contract, and control history as ReplayByParent; its entries record
// via "replay".
func Replay(ctx context.Context, db Executor, opts ReplayOpts) (ScopeResult, error) {
	if len(opts.Kinds) == 0 && opts.FailedSince.IsZero() {
		return ScopeResult{}, ErrReplayUnbounded
	}
	scope := func(a *sqlArgs, states []string) []string {
		return applyKindFilter(a, []string{"state IN " + a.bindList(states)}, opts.Kinds)
	}
	return replay(ctx, db, scope, "replay", auditScope{via: "replay"}, opts)
}

// replayScope writes the conditions that bound a replay's cohort, its lineage
// and its kinds, to the jobs in one of states, binding each value on a, for a statement on
// jobs to join with AND into its own. It writes the states because they are what finds the jobs
// of a Replay, and must not be where the parent does (inStatesSQL).
type replayScope func(a *sqlArgs, states []string) []string

// applyKindFilter adds the kind bound to conds when kinds names any, binding
// each kind on a, and returns conds as they were otherwise. It is shared by both
// entry points so a kind bound reads the same whether it scopes an unscoped
// Replay or narrows a ReplayByParent.
func applyKindFilter(a *sqlArgs, conds, kinds []string) []string {
	if len(kinds) > 0 {
		conds = append(conds, "kind IN "+a.bindList(kinds))
	}
	return conds
}

// replay is the shared engine behind ReplayByParent and Replay. scope writes the
// caller's lineage and/or kind conditions into each statement — each pre-loop
// count and each batch's SELECT — so the engine stays agnostic to which entry
// point invoked it. label names the operation in errors.
//
// # Accounting
//
// ScopeResult accounts for the finished-or-finishing work in scope. With no
// FailedSince window, Changed + SkippedTerminal + SkippedRunning + SkippedActiveKey
// equals the number of in-scope jobs that were terminal or running when the replay
// began: each targeted terminal job is either replayed (Changed) or left terminal
// because its UniqueActiveKey was held (SkippedActiveKey), the terminal jobs in an
// untargeted state are left alone (SkippedTerminal), and the running attempts are
// never interrupted (SkippedRunning) — including the attempt of a targeted
// cancelled job that is still running, which is left cancelled. Jobs that were
// merely available or scheduled are neither — a replay reasons about finished
// work, not pending work. A FailedSince window narrows Changed, SkippedActiveKey,
// and those cancelled jobs to the jobs finalized within it, deliberately leaving
// older targeted jobs untouched and out of the accounting.
//
// The sum is exact for a replay nothing else races. A job a concurrent operation
// moves, or whose key a concurrent write takes, between its batch's SELECT and
// UPDATE is skipped by the UPDATE's re-guard and counted in no bucket: Changed
// counts only real transitions.
func replay(
	ctx context.Context, db Executor, scope replayScope, label string, audit auditScope, opts ReplayOpts,
) (ScopeResult, error) {
	if db == nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s: db is nil", label)
	}
	if err := refuseIfState(opts.RetryOpts); err != nil {
		return ScopeResult{}, err
	}
	states := opts.replayStates()
	// Guards, each refusing the whole call before any write — a rejected replay
	// changes nothing. A running job's attempt is never interrupted, and re-queueing
	// it would start a second attempt beside the first, so a States that names
	// running is a caller's mistake to show rather than a cohort to narrow quietly.
	// Re-running succeeded work is the destructive case, so naming StateSucceeded
	// requires Force explicitly.
	if slices.Contains(states, StateRunning) {
		return ScopeResult{}, newValidationError("states", "must not name running")
	}
	if !opts.Force && slices.Contains(states, StateSucceeded) {
		return ScopeResult{}, ErrJobTerminal
	}
	actor, err := resolveActor(ctx)
	if err != nil {
		return ScopeResult{}, err
	}
	stateStrs := stateStrings(states)
	batchSize := opts.batchSize()
	// One reading of now for the whole call, the database's when it decides, so
	// every batch's due times count from the same instant.
	now, err := clockOf(ctx, db).read(ctx, db)
	if err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s: %w", label, err)
	}
	// base is the cohort's un-staggered arrival: Delay 0 makes it immediately
	// claimable, a positive Delay defers it, and a Stagger spreads arrivals from base.
	base := now.Add(opts.Delay)
	var result ScopeResult

	// A dead context on entry does no work at all — not even the counting reads — and
	// reports the progress made in the loop's own vocabulary, matching the sweep and
	// the scoped controls.
	if err := ctx.Err(); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s cancelled after 0 changed: %w", label, err)
	}
	ex := withSQLiteTimes(db)
	// since narrows a statement to the jobs finalized within FailedSince's window.
	since := func(a *sqlArgs, conds []string) []string {
		if !opts.FailedSince.IsZero() {
			conds = append(conds, "finalized_at >= "+a.bind(opts.FailedSince))
		}
		return conds
	}

	// Count what the replay leaves alone, before it runs — the scoped controls'
	// shape. Counting the untargeted terminal children before the loop is what keeps
	// the replay's own freshly-available rows out of SkippedTerminal: after the loop
	// those rows are available, and a post-hoc count could not tell them from ones
	// that were never targeted.
	if result.SkippedRunning, err = countReplayScope(ctx, ex, scope, []string{string(StateRunning)}, nil); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s: count running: %w", label, err)
	}
	if result.SkippedTerminal, err = countReplayScope(ctx, ex, scope, terminalStateStrings(), func(a *sqlArgs) []string {
		untargeted := "state NOT IN " + a.bindList(stateStrs)
		if slices.Contains(states, StateSucceeded) {
			untargeted = "(" + untargeted + " OR kind = '" + BatchKind + "')"
		}
		return []string{untargeted}
	}); err != nil {
		return ScopeResult{}, fmt.Errorf("flywheel: %s: count terminal: %w", label, err)
	}
	// The row of a batch has always succeeded, and there is nothing in it to run again.
	if slices.Contains(states, StateSucceeded) {
		all := scope
		scope = func(a *sqlArgs, states []string) []string { return append(all(a, states), notBatchSQL) }
	}
	// A targeted job that is finished while its attempt is still running is left as it is, and
	// counted with the running attempts the replay never interrupts.
	if namesFenced(stateStrs) {
		running, err := countReplayScope(ctx, ex, scope, stateStrings(fencedStates()), func(a *sqlArgs) []string {
			return since(a, []string{fencedAttemptStillRuns("jobs")})
		})
		if err != nil {
			return ScopeResult{}, fmt.Errorf("flywheel: %s: count fenced attempts still running: %w", label, err)
		}
		result.SkippedRunning += running
	}

	// The stagger denominator: the size of the changeable set, counted once so job i
	// of n lands at base + Stagger*i/n across the whole cohort rather than restarting
	// per batch. Only counted when staggering — the common uniform replay skips it.
	total := 0
	if opts.Stagger > 0 {
		n, err := countReplayScope(ctx, ex, scope, stateStrs, func(a *sqlArgs) []string {
			return since(a, skipAttemptsStillRunning(nil, stateStrs))
		})
		if err != nil {
			return ScopeResult{}, fmt.Errorf("flywheel: %s: count changeable: %w", label, err)
		}
		total = int(n)
	}

	// Move the targeted children to available in bounded batches, one transaction
	// each, advancing a keyset cursor over id. The cursor — rather than the scoped
	// controls' "moved rows leave the source scope, so a short page means done" — is
	// what guarantees termination even if States overlaps the target state, and it
	// gives the deterministic global running index a staggered replay needs.
	// Cancellation is checked between batches; the committed batches are kept, so a
	// cancelled replay is partial progress. placed is the global running index — how
	// many jobs have been assigned a stagger slot so far, advanced by every selected
	// row so a re-guard skip, or a job left terminal for its key, leaves only a
	// negligible gap in the distribution rather than shifting the jobs after it.
	var cursor string
	placed := 0
	for {
		if err := ctx.Err(); err != nil {
			return result, fmt.Errorf("flywheel: %s cancelled after %d changed: %w", label, result.Changed, err)
		}
		// The rerun of a batch that lost a race for a key reads the new holder and
		// leaves that job terminal.
		var b replayBatchResult
		if err := rerunBatch(retryableBatchError, func() (err error) {
			b, err = replayBatch(ctx, db, scope, stateStrs, opts, cursor, batchSize, now, base, total, placed, actor, audit)
			return err
		}); err != nil {
			return result, fmt.Errorf("flywheel: %s: %w", label, err)
		}
		result.Changed += b.changed
		result.SkippedActiveKey += b.skippedActiveKey
		placed += b.selected
		if b.changed > 0 {
			result.Batches++
		}
		if b.selected < batchSize {
			return result, nil
		}
		cursor = b.last
	}
}

// namesFenced reports whether a replay's target states include one that a job can hold while
// its attempt is still running (fencedStates).
func namesFenced(stateStrs []string) bool {
	return slices.ContainsFunc(fencedStates(), func(s JobState) bool { return slices.Contains(stateStrs, string(s)) })
}

// skipAttemptsStillRunning narrows a replay's conditions over jobs to the jobs
// whose attempt is not still running, when the replay targets a state that leaves
// that open (fencedStates): replaying the job then would start a second attempt
// beside the first. Any other replay gets conds back unchanged and pays nothing for
// the probe.
func skipAttemptsStillRunning(conds, stateStrs []string) []string {
	if !namesFenced(stateStrs) {
		return conds
	}
	return append(conds, "NOT "+fencedAttemptStillRuns("jobs"))
}

// countReplayScope counts, on ex, the jobs in scope and in one of states, soft-deleted ones
// left out, that also match the conditions more writes, if any. The values bind in the order
// the conditions are written: the scope's, then more's.
func countReplayScope(
	ctx context.Context, ex Executor, scope replayScope, states []string, more func(a *sqlArgs) []string,
) (int64, error) {
	var a sqlArgs
	conds := scope(&a, states)
	if more != nil {
		conds = append(conds, more(&a)...)
	}
	var n int64
	err := ex.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE "+strings.Join(conds, " AND ")+" AND deleted_at IS NULL",
		a.vals...).Scan(&n)
	return n, err
}

// replayBatchRetries bounds how many times in a row a batched control reruns a batch
// that lost a race (rerunBatch), so a key that keeps changing hands ends a replay
// with the error rather than looping. The budget is per batch.
const replayBatchRetries = 3

// rerunBatch calls run, one batch in a transaction of its own, and calls it again
// while it fails with an error that again reports, at most replayBatchRetries times
// more. It returns run's last error. A batch that failed rolled back whole, so its
// rerun starts from what the database holds by then.
func rerunBatch(again func(err error) bool, run func() error) error {
	for races := 0; ; races++ {
		err := run()
		if err == nil || races == replayBatchRetries || !again(err) {
			return err
		}
	}
}

// retryableBatchError reports whether a replay batch failed in a way that running
// it again resolves. The batch's transaction rolls back on any error, so none of
// it committed and a rerun is safe; these are the failures a rerun gets past:
//
//   - a duplicate key: a concurrent write took one of the batch's keys while its
//     UPDATE ran, after the NOT EXISTS guard had read the key as free.
//   - a deadlock (40P01): that write then waited on a key the UPDATE had already
//     taken, and PostgreSQL broke the cycle by failing the UPDATE. Two replays
//     whose cohorts share keys can meet the same way.
//   - a serialization failure (40001), the form the same conflict takes when the
//     host runs transactions at a stricter isolation level.
func retryableBatchError(err error) bool { return isUniqueViolation(err) || isTxConflict(err) }

// auditScope is what bounded a replay's cohort, which its entries record: via is
// "parent", with the parent's id, for ReplayByParent, and "replay" for Replay. A batch
// takes the parent's id as its jobs hold it, since the caller may have written it another
// way (controlLockedJob).
type auditScope struct {
	via         string
	parentJobID string
}

// replayBatchResult is what one replay batch did.
type replayBatchResult struct {
	// selected is how many rows the batch's SELECT returned, which drives the loop's
	// termination and the stagger's running index.
	selected int
	// changed is how many of them the UPDATE moved to available.
	changed int64
	// skippedActiveKey is how many it left terminal because their key was held.
	skippedActiveKey int64
	// last is the last id selected: the next cursor.
	last string
}

// replayCandidate is one row a replay batch selected, with whether another job
// held its UniqueActiveKey live when the batch read it.
type replayCandidate struct {
	ID              string
	UniqueActiveKey *string
	Held            bool
	// ParentJobID is the job's parent, nil for none.
	ParentJobID *string
}

// replayBatch selects and replays one bounded batch inside a single transaction,
// advancing a keyset cursor over id.
//
// No job goes live while another holds its UniqueActiveKey, because
// jobs_active_key allows one live job per key and a violation would fail
// the batch. The SELECT reads, with each row, whether another job holds its key
// live (activeKeyHeld), and
// liveReplayCandidates keeps the rows that may go live: every unkeyed row and, per
// key, the first row in id order whose key is free. A row it drops counts in
// skippedActiveKey. A later batch needs no memory of this one: once this batch
// commits, its replayed rows are live holders that the next SELECT reads.
//
// The UPDATE re-guards rather than trusting what the SELECT found: without SKIP
// LOCKED a concurrent finalize or retry could move a row between the SELECT and the
// UPDATE, and a concurrent enqueue or retry could take its key. WHERE id IN ? AND
// state IN ? keeps an unguarded UPDATE from resurrecting a row out of the state a
// concurrent operation left it in, and NOT activeKeyHeld keeps it from putting a
// second live job on a key. A row either guard drops is simply not changed, so
// Changed counts real transitions. Only a write that takes a key while the UPDATE
// itself runs gets past the guard. It fails the UPDATE with a duplicate key or,
// when that write then waits on a key the UPDATE already took, with a deadlock;
// either way the batch rolls back whole and the caller reruns it.
func replayBatch(
	ctx context.Context, db Executor, scope replayScope, stateStrs []string,
	opts ReplayOpts, cursor string, batchSize int, now, base time.Time, total, placed int,
	actor Actor, audit auditScope,
) (b replayBatchResult, err error) {
	err = inTx(ctx, db, func(ex Executor) error {
		rows, e := readReplayBatch(ctx, ex, scope, stateStrs, opts, cursor, batchSize)
		if e != nil {
			return e
		}
		b.selected = len(rows)
		if b.selected == 0 {
			return nil
		}
		b.last = rows[b.selected-1].ID
		if audit.parentJobID != "" {
			audit.parentJobID = deref(rows[0].ParentJobID)
		}

		live := liveReplayCandidates(rows)
		b.skippedActiveKey = int64(b.selected - len(live))
		if len(live) == 0 {
			return nil
		}

		// Every selected row keeps its stagger slot, so a skipped row leaves a gap
		// instead of shifting the rows after it.
		ids := make([]string, b.selected)
		for k, r := range rows {
			ids[k] = r.ID
		}
		// Whether an expiry has passed is a matter of the batch's own time: a long replay would
		// put back a job that has expired since it began.
		upd := retryUpdates(clockOf(ctx, ex), scheduledAtValue(ids, base, opts.Stagger, total, placed), opts.RetryOpts)
		// But every batch stamps updated_at with the call's one reading, bound as it is.
		upd["updated_at"] = now

		states, e := lockJobStates(ctx, ex, live)
		if e != nil {
			return e
		}
		// A Delay defers the cohort, and polling finds it when it is due; a
		// Stagger's first jobs are due at once, so it wakes.
		wakes := wakeupsFrom(ctx) != nil && opts.Delay <= 0
		replayed, e := updateJobs(ctx, ex, upd, func(a *sqlArgs) string {
			guard := "id IN " + a.bindList(live) + " AND " + inStatesSQL(a, stateStrs) + " AND NOT " + activeKeyHeld("jobs")
			if namesFenced(stateStrs) {
				guard += " AND NOT " + fencedAttemptStillRuns("jobs")
			}
			return guard
		}, wakes)
		if e != nil {
			return e
		}
		b.changed = int64(len(replayed))
		if err := holdLimited(ctx, ex, clockOf(ctx, ex), replayed...); err != nil {
			return err
		}
		if wakes {
			noteBack(ctx, ex, replayed...)
		}
		moves := make([]transition, len(replayed))
		for i, r := range replayed {
			moves[i] = transition{JobID: r.ID, From: states[r.ID], To: r.backAs(), HasNext: r.HasNext}
		}
		if err := afterTransitions(ctx, ex, moves); err != nil {
			return err
		}
		if err := recordAudit(ctx, ex, actor, clockOf(ctx, ex), replayChanges(replayed, states, opts, audit)); err != nil {
			return err
		}
		return freePlacesOf(ctx, ex, replayed, states)
	})
	return b, err
}

// readReplayBatch reads, on ex, the next batch of at most batchSize targeted jobs
// past cursor, in id order, each with whether another job holds its
// UniqueActiveKey live.
//
// The key check runs over a derived table already cut to the batch. In a single
// SELECT, SQLite evaluates the select list for every row that enters its top-N
// sorter, and when the scan visits rows out of id order that is most of the rows
// left in the cohort, on every batch. The inner read takes live jobs only; the
// derived table holds only what it read, so it needs no filter of its own.
func readReplayBatch(
	ctx context.Context, ex Executor, scope replayScope, stateStrs []string, opts ReplayOpts, cursor string,
	batchSize int,
) ([]replayCandidate, error) {
	var a sqlArgs
	conds := skipAttemptsStillRunning(scope(&a, stateStrs), stateStrs)
	if !opts.FailedSince.IsZero() {
		conds = append(conds, "finalized_at >= "+a.bind(opts.FailedSince))
	}
	if cursor != "" {
		conds = append(conds, "id > "+a.bind(cursor))
	}
	inner := "SELECT id, unique_active_key, parent_job_id FROM jobs WHERE " + strings.Join(conds, " AND ") +
		" AND deleted_at IS NULL ORDER BY id " + limitSQL(&a, dialectOf(ex), batchSize)
	return queryAll(ctx, ex, func(c *replayCandidate) []any {
		return []any{&c.ID, &c.UniqueActiveKey, &c.ParentJobID, &c.Held}
	}, "SELECT batch.id, batch.unique_active_key, batch.parent_job_id, "+activeKeyHeld("batch")+
		" AS held FROM ("+inner+") AS batch ORDER BY batch.id", a.vals...)
}

// replayChanges is one AuditReplayed change per replayed job: the state it
// changed from, the retry options the replay used (allow_running false, since a
// replay ignores it), and what bounded the cohort.
func replayChanges(jobs []changedJob, states map[string]JobState, opts ReplayOpts, audit auditScope) []auditChange {
	retry := opts.RetryOpts
	retry.AllowRunning = false
	changes := make([]auditChange, len(jobs))
	for i, j := range jobs {
		details := retryDetails(states[j.ID], retry)
		details["via"] = audit.via
		if audit.parentJobID != "" {
			details["parent_job_id"] = audit.parentJobID
		}
		changes[i] = auditChange{target: AuditTargetJob, targetID: j.ID, action: AuditReplayed, details: details}
	}
	return changes
}

// liveReplayCandidates returns the ids of the rows that may go live, in id order:
// every unkeyed row, and per UniqueActiveKey the first row whose key no other job
// holds live. rows arrive in id order, which makes the choice deterministic.
func liveReplayCandidates(rows []replayCandidate) []string {
	live := make([]string, 0, len(rows))
	taken := make(map[string]bool)
	for _, r := range rows {
		if r.UniqueActiveKey == nil {
			live = append(live, r.ID)
			continue
		}
		if r.Held || taken[*r.UniqueActiveKey] {
			continue
		}
		taken[*r.UniqueActiveKey] = true
		live = append(live, r.ID)
	}
	return live
}

// activeKeyHeld is a correlated SQL predicate over the row the query names outer,
// a jobs row or a projection of its id and unique_active_key: true when another
// job holds that row's UniqueActiveKey live. It is jobs_active_key's own
// predicate — the key, in exactly the index's live states, on an aliased jobs with
// no deleted_at condition, since the index has none — so it is true exactly when
// the index would reject the row going live. A row with no key matches nothing.
// The row itself is excluded: a replay whose States names a live state selects a
// row that holds its own key.
//
// The live states are liveStatesSQL's literals, not bound parameters, so the lookup
// probes the partial index instead of scanning jobs once per row.
func activeKeyHeld(outer string) string {
	return "EXISTS (SELECT 1 FROM jobs AS holder" +
		" WHERE holder.unique_active_key = " + outer + ".unique_active_key" +
		" AND holder.state IN " + liveStatesSQL() +
		" AND holder.id <> " + outer + ".id)"
}

// scheduledAtValue is the scheduled_at assignment for one batch. Without a stagger
// window every replayed job lands at base — one uniform value, the fast path and the
// common case. With a window, job at global index placed+k lands at
// base + Stagger*(placed+k)/total, expressed as a portable CASE id WHEN … THEN …
// ELSE scheduled_at END (an sqlFragment setList writes) so a single UPDATE places
// the whole batch at once. The CASE binds two parameters per row, bounded by the
// batch size, the id untyped, so it compares as the column's type, text or uuid,
// and reads identically on PostgreSQL and SQLite. The placement is deterministic:
// an operator can predict when the last job lands, and a test can assert exact
// per-decile counts.
//
// The ELSE scheduled_at branch is never reached — every id in the batch matches a
// WHEN — but it gives the CASE a concrete timestamp type. Without it PostgreSQL
// types the untyped time parameters as text and rejects the assignment to the
// timestamptz column; the existing-value ELSE resolves that portably rather than
// with a dialect-specific cast.
func scheduledAtValue(ids []string, base time.Time, window time.Duration, total, placed int) any {
	if window <= 0 || total <= 0 {
		return base
	}
	var b strings.Builder
	b.Grow(len("CASE id ELSE scheduled_at END") + len(ids)*len(" WHEN %s THEN %s"))
	b.WriteString("CASE id")
	args := make([]any, 0, len(ids)*2)
	for k, id := range ids {
		b.WriteString(" WHEN %s THEN %s")
		args = append(args, id, base.Add(staggerOffset(window, int64(placed+k), int64(total))))
	}
	b.WriteString(" ELSE scheduled_at END")
	return sqlFragment{sql: b.String(), args: args}
}

// staggerOffset is how far into window job i of total lands: window*i/total,
// which never decreases as i grows and is always short of window. The product is
// taken at 128 bits, since three hours times a million jobs is past an int64 of
// nanoseconds. total is counted before the walk, so a cohort that grew since can
// reach an i at or past it, and that job takes the last slot. window and total
// are positive, and i is not negative, so the quotient is short of window.
func staggerOffset(window time.Duration, i, total int64) time.Duration {
	hi, lo := bits.Mul64(uint64(window), uint64(min(i, total-1))) //nolint:gosec // neither is negative
	offset, _ := bits.Div64(hi, lo, uint64(total))                //nolint:gosec // it is positive
	return time.Duration(offset)                                  //nolint:gosec // it is short of window
}
