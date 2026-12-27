package core

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
)

// BatchProgress is the aggregate state of one parent's children, plus the
// parent's own state. It is the "how is this batch doing?" read: one call yields
// the per-state counts, the totals, and the age of the oldest pending child, so a
// caller renders a batch view without writing its own GROUP BY against the
// runtime's unexported rows.
type BatchProgress struct {
	// ParentJobID is the parent whose children this rolls up. In ProgressByKind it
	// is empty, because a kind is not a parent job.
	ParentJobID string `json:"parent_job_id"`
	// ParentState is the parent job's own state. It is empty when the parent row no
	// longer exists — pruned by retention, soft-deleted, or an unknown id — which is
	// how a caller tells "the parent is gone but its children remain" from "the
	// parent is still here". It is always empty in ProgressByKind.
	ParentState JobState `json:"parent_state"`
	// CountsByState is the child count per state; absent states are zero.
	CountsByState map[string]int `json:"counts_by_state"`
	// Total is the number of children (or, in ProgressByKind, jobs of the kind).
	Total int `json:"total"`
	// Terminal is the number of children that can no longer progress (succeeded,
	// cancelled, discarded); Pending is Total - Terminal, and includes running and
	// paused. A batch is complete when Pending is zero.
	Terminal int `json:"terminal"`
	Pending  int `json:"pending"`
	// OldestPendingAge is how long the least-recently-scheduled pending child has
	// been waiting (the sample instant minus its scheduled_at). It is zero when
	// nothing is pending. It is the signal a host anchors a batch deadline to: a
	// stalled-behind-backlog batch is distinguished from a healthy one by how old its
	// oldest pending child is, not by how long ago it was spawned — so a deadline
	// measured from spawn time would kill a healthy batch that is merely behind.
	//
	// It is populated only by Progress. ProgressMany and ProgressByKind leave it
	// zero: the oldest-pending read is a per-batch ordered scan that does not batch
	// across parents without either an O(total-pending) scan or a MIN() that is not
	// dialect-safe on SQLite, so the batched forms stay O(1) queries independent of
	// pending depth and a caller watching one batch's deadline calls Progress.
	OldestPendingAge time.Duration `json:"oldest_pending_age"`
}

// Progress returns the rollup for one parent, reading through db. It is up to
// three index-backed reads: the parent's own state (a primary-key lookup), the
// grouped child-count read (GROUP BY state, served index-only by the partial index
// jobs_parent_state, which its deleted_at IS NULL condition lets the planner use),
// and — only when there is pending work — the oldest pending child's scheduled_at.
//
// An unknown or already-pruned parent is not an error: the children can outlive
// the parent row, so Progress returns the children's rollup with an empty
// ParentState rather than refusing. A caller distinguishing "unknown parent" from
// "known parent, no children" checks ParentState against Total.
func Progress(ctx context.Context, db Executor, parentJobID string) (BatchProgress, error) {
	ex := withSQLiteTimes(db)
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return BatchProgress{}, fmt.Errorf("flywheel: progress: %w", err)
	}
	bp := BatchProgress{ParentJobID: parentJobID, CountsByState: map[string]int{}}

	// The parent's own state, best-effort: a parent pruned by retention or
	// soft-deleted leaves its children pointing at an id no live row has, and that
	// is a reportable state (empty ParentState), not a failure.
	var state string
	switch err := ex.QueryRow(ctx, liveJobStateSQL, parentJobID).Scan(&state); {
	case err == nil:
		bp.ParentState = JobState(state)
	case errors.Is(err, sql.ErrNoRows):
		// Leave ParentState empty: the parent row is gone or the id is unknown.
	default:
		return BatchProgress{}, fmt.Errorf("flywheel: progress parent state: %w", err)
	}

	// Grouped child counts. Leaving soft-deleted children out is both correct (a
	// soft-deleted child is not part of the batch) and what keeps the read on the
	// jobs_parent_state partial index.
	counts, err := queryStateCounts(ctx, ex, progressCountsSQL, parentJobID)
	if err != nil {
		return BatchProgress{}, fmt.Errorf("flywheel: progress counts: %w", err)
	}
	foldStateCounts(&bp, counts)

	// The age of the oldest pending child, read only when something is pending. It
	// copies SampleQueueHealth's oldest-ready pattern exactly: an ordered single-row
	// read of the real typed scheduled_at column, never MIN(scheduled_at), because
	// SQLite returns a bare aggregate as text and drops the column's datetime
	// affinity — which would fail the time scan on that dialect alone. A child that
	// stopped pending between the two reads leaves no row and the zero time, whose
	// age is the longest a duration holds.
	if bp.Pending > 0 {
		var (
			a      sqlArgs
			oldest time.Time
		)
		err := ex.QueryRow(ctx, "SELECT scheduled_at FROM jobs WHERE parent_job_id = "+a.bind(parentJobID)+
			" AND state IN "+a.bindList(nonTerminalStateStrings())+
			" AND deleted_at IS NULL ORDER BY scheduled_at asc LIMIT 1", a.vals...).Scan(&oldest)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return BatchProgress{}, fmt.Errorf("flywheel: progress oldest pending: %w", err)
		}
		if age := now.Sub(oldest); age > 0 {
			bp.OldestPendingAge = age
		}
	}

	return bp, nil
}

// progressCountsSQL counts one parent's children by state, soft-deleted ones
// aside.
const progressCountsSQL = "SELECT state, count(*) AS n FROM jobs WHERE parent_job_id = $1 AND deleted_at IS NULL " +
	"GROUP BY state"

// ProgressMany returns rollups for several parents in a fixed number of reads —
// two, not one per parent — so a dashboard listing N batches does not issue N
// queries. It reads the parents' own states in one IN lookup and the children's
// counts in one GROUP BY parent_job_id, state.
//
// A requested parent with no children still gets an entry, with a zero Total,
// rather than being absent: that is what lets a caller distinguish "no children"
// (Total zero, ParentState set) from "unknown parent" (Total zero, ParentState
// empty). OldestPendingAge is left zero on every entry — see BatchProgress.
//
// The entries are under the ids as they were given, in whatever form.
func ProgressMany(ctx context.Context, db Executor, parentJobIDs []string) (map[string]BatchProgress, error) {
	out := make(map[string]BatchProgress, len(parentJobIDs))
	// The database returns an id its own way: asked says which entries it is for.
	asked := make(map[string][]string, len(parentJobIDs))
	for _, id := range parentJobIDs {
		if _, again := out[id]; again {
			continue
		}
		out[id] = BatchProgress{ParentJobID: id, CountsByState: map[string]int{}}
		asked[canonicalID(id)] = append(asked[canonicalID(id)], id)
	}
	if len(parentJobIDs) == 0 {
		return out, nil
	}
	ex := withSQLiteTimes(db)

	// The parents' own states, in one lookup. A parent absent from the result is
	// gone or unknown and keeps its empty ParentState.
	states, err := readParentStates(ctx, ex, parentJobIDs)
	if err != nil {
		return nil, fmt.Errorf("flywheel: progress-many parent states: %w", err)
	}
	for parentID, state := range states {
		for _, id := range asked[canonicalID(parentID)] {
			bp := out[id]
			bp.ParentState = state
			out[id] = bp
		}
	}

	// The children's counts across every requested parent, in one GROUP BY.
	var a sqlArgs
	rows, err := queryGroupCounts(ctx, ex, "SELECT parent_job_id, state, count(*) AS n FROM jobs WHERE parent_job_id IN "+
		a.bindList(parentJobIDs)+" AND deleted_at IS NULL GROUP BY parent_job_id, state", a.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: progress-many counts: %w", err)
	}
	for _, r := range rows {
		for _, id := range asked[canonicalID(r.group)] {
			bp := out[id]
			bp.CountsByState[r.state] = r.n
			bp.Total += r.n
			if isTerminalStateString(r.state) {
				bp.Terminal += r.n
			}
			out[id] = bp
		}
	}
	for id, bp := range out {
		bp.Pending = bp.Total - bp.Terminal
		out[id] = bp
	}
	return out, nil
}

// canonicalID returns id as PostgreSQL writes it when it is a uuid in one of the forms
// PostgreSQL reads, and any other id as it is. It is for holding a caller's id against one
// the database returned, and for putting callers' ids in the database's order; what goes
// to the database is always the caller's own.
func canonicalID(id string) string {
	digits := strings.ReplaceAll(strings.TrimSuffix(strings.TrimPrefix(id, "{"), "}"), "-", "")
	if len(digits) != 32 {
		return id
	}
	if _, err := hex.DecodeString(digits); err != nil {
		return id
	}
	d := strings.ToLower(digits)
	return d[:8] + "-" + d[8:12] + "-" + d[12:16] + "-" + d[16:20] + "-" + d[20:]
}

// readParentStates reads the state of each of ids that is a live job, in one
// statement; an id with no live row is absent.
func readParentStates(ctx context.Context, ex Executor, ids []string) (map[string]JobState, error) {
	var (
		a         sqlArgs
		id, state string
	)
	out := make(map[string]JobState, len(ids))
	query := "SELECT id, state FROM jobs WHERE id IN " + a.bindList(ids) + " AND deleted_at IS NULL"
	if err := scanEach(ctx, ex, []any{&id, &state}, func() { out[id] = JobState(state) }, query, a.vals...); err != nil {
		return nil, err
	}
	return out, nil
}

// groupCount is one row of a count grouped by something and a state.
type groupCount struct {
	group, state string
	n            int
}

// queryGroupCounts runs query, a statement selecting a group, a state and a
// count per row, on ex and returns every row it reads.
func queryGroupCounts(ctx context.Context, ex Executor, query string, args ...any) ([]groupCount, error) {
	return queryAll(ctx, ex, func(c *groupCount) []any { return []any{&c.group, &c.state, &c.n} }, query, args...)
}

// ProgressByKind returns counts-by-state grouped by job kind — the parentless
// form of the rollup, for a host whose batches are defined by what the work is
// rather than by who spawned it. It is one GROUP BY kind, state across the
// requested kinds, and returns an entry for every requested kind including one
// with no jobs.
//
// ParentJobID and ParentState are empty on every entry (a kind is not a parent),
// and OldestPendingAge is zero — see BatchProgress.
//
// The kind filter is deliberately not index-served, exactly like Overview's kind
// filter: measured on a 1M table, the read plans the same whether or not a
// (kind, state) index exists, so none is added. It is an inspection query a human
// or a dashboard runs on demand, not a hot path a runner polls, so it does not
// justify widening the heavily-used jobs_state index or carrying a bespoke index
// for a single reader.
func ProgressByKind(ctx context.Context, db Executor, kinds []string) (map[string]BatchProgress, error) {
	out := make(map[string]BatchProgress, len(kinds))
	for _, k := range kinds {
		out[k] = BatchProgress{CountsByState: map[string]int{}}
	}
	if len(kinds) == 0 {
		return out, nil
	}

	ex := withSQLiteTimes(db)
	var a sqlArgs
	rows, err := queryGroupCounts(ctx, ex, "SELECT kind, state, count(*) AS n FROM jobs WHERE kind IN "+
		a.bindList(kinds)+" AND deleted_at IS NULL GROUP BY kind, state", a.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: progress-by-kind counts: %w", err)
	}
	for _, r := range rows {
		bp := out[r.group]
		bp.CountsByState[r.state] = r.n
		bp.Total += r.n
		if isTerminalStateString(r.state) {
			bp.Terminal += r.n
		}
		out[r.group] = bp
	}
	for k, bp := range out {
		bp.Pending = bp.Total - bp.Terminal
		out[k] = bp
	}
	return out, nil
}

// foldStateCounts folds a state→count grouping into bp: it fills CountsByState and
// accumulates Total, Terminal, and Pending. It is the shared reduction behind the
// single-parent Progress read.
func foldStateCounts(bp *BatchProgress, counts map[string]int) {
	for state, n := range counts {
		bp.CountsByState[state] = n
		bp.Total += n
		if isTerminalStateString(state) {
			bp.Terminal += n
		}
	}
	bp.Pending = bp.Total - bp.Terminal
}

// isTerminalStateString reports whether a persisted state string is one of the
// terminal states (succeeded, cancelled, discarded). It is the string-keyed twin
// of TerminalStates, used to fold a grouped count without allocating a set per
// call.
func isTerminalStateString(s string) bool {
	switch JobState(s) {
	case StateSucceeded, StateCancelled, StateDiscarded:
		return true
	default:
		return false
	}
}

// ChildOutput is one child of a parent, paired with the recorded output of its
// latest attempt. ChildOutputs reads the terminal children, which is how a continuation
// that follows the end of a group (Result.OnChildrenEnd) sees what the group produced.
// ChildOutputsWithOptions reads the children in any states.
type ChildOutput struct {
	JobID string `json:"job_id"`
	// State is the child's state when read: from ChildOutputs, its final state,
	// succeeded, cancelled, or discarded.
	State JobState `json:"state"`
	// Attempt is the attempt number of the recorded run this output came from. It is
	// zero for a child that never ran (a child cancelled before it was claimed has a
	// terminal state but no attempt and no output, and one still waiting for its
	// first claim has neither).
	Attempt int `json:"attempt"`
	// Output is the child's latest attempt's recorded Result.Output, empty when the
	// child produced none, never ran, or is still running that attempt, and a
	// TruncatedOutput when its JSON was larger than DriverOpts.MaxOutputBytes.
	Output json.RawMessage `json:"output,omitempty"`
}

// ChildOutputsOpts configures ChildOutputsWithOptions. The zero value reads what
// ChildOutputs reads: every terminal child.
type ChildOutputsOpts struct {
	// States keeps the children in any of these states; empty selects the
	// terminal states, ChildOutputs' set.
	States []JobState
	// Before is a created_at cursor, as ChildOutputs': only children created
	// strictly before it are read. Zero means newest.
	Before time.Time
	// Limit caps the read when positive; zero reads every matching child, as
	// ChildOutputs does.
	Limit int
}

// ChildOutputs returns the recorded output of each terminal child of a parent,
// newest attempt per child, reading through db. It pages the terminal children by
// created_at (newest first): p.Before is a created_at cursor (zero means newest),
// p.BeforeAttempt is ignored, and a positive p.Limit caps the page; a zero
// p.Limit reads every terminal child, which is what a continuation of the whole group
// wants.
//
// That zero is the one list read MaxReadLimit does not cap, on purpose: a
// continuation that folded only the first MaxReadLimit children would act on
// part of its group as though it were the whole. A positive p.Limit is applied as
// given; a caller that shows children passes one. p.Before can't page among children
// that one transaction inserted, such as the follow-ups of one result or the items of a
// batch: they share a created_at. ListChildren pages any children, by id.
//
// The outputs come from a second read keyed by the page's child ids, 5,000 children
// a statement, rather than a SQL join, mirroring RecentFailures: the runs are loaded
// ordered by attempt, and the last row seen per child — the highest attempt — is the
// one that reached the terminal state. A terminal child with no recorded run
// (cancelled before it was claimed) still gets an entry, with a zero Attempt and an
// empty Output.
//
// It is ChildOutputsWithOptions with the terminal states and p's Before and
// Limit.
func ChildOutputs(ctx context.Context, db Executor, parentJobID string, p ListRunsParams) ([]ChildOutput, error) {
	return ChildOutputsWithOptions(ctx, db, parentJobID, ChildOutputsOpts{Before: p.Before, Limit: p.Limit})
}

// ChildOutputsWithOptions returns each child of a parent in opts.States, paired
// with its latest recorded attempt's number and output, reading through db. It
// reads what ChildOutputs reads, children newest first by created_at and id,
// opts.Before and opts.Limit applied the same way, but in any states: with the
// running and retryable states, a caller sees what a group has produced
// before the whole of it has ended. A running child reports its current
// attempt, whose output is empty until it finishes; a child never claimed
// reports a zero Attempt.
//
// Like ChildOutputs, a zero opts.Limit reads every matching child, which
// MaxReadLimit does not cap; a caller listing children for display passes a
// Limit. An unknown state is a *ValidationError naming states, returned before
// any statement runs.
func ChildOutputsWithOptions(ctx context.Context, db Executor, parentJobID string, opts ChildOutputsOpts) ([]ChildOutput, error) {
	states := terminalStateStrings()
	if len(opts.States) > 0 {
		for _, s := range opts.States {
			if !s.Valid() {
				return nil, newValidationError("states", fmt.Sprintf("%q is not a job state", s))
			}
		}
		states = stateStrings(opts.States)
	}
	ex := withSQLiteTimes(db)
	var a sqlArgs
	query := "SELECT id, state FROM jobs WHERE parent_job_id = " + a.bind(parentJobID) + " AND state IN " +
		a.bindList(states)
	if !opts.Before.IsZero() {
		query += " AND created_at < " + a.bind(opts.Before)
	}
	query += " AND deleted_at IS NULL ORDER BY created_at desc, id desc"
	if opts.Limit > 0 {
		query += " " + limitSQL(&a, dialectOf(ex), opts.Limit)
	}
	children, err := queryChildStates(ctx, ex, query, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: child outputs: %w", err)
	}
	if len(children) == 0 {
		return []ChildOutput{}, nil
	}

	ids := make([]string, len(children))
	for i := range children {
		ids[i] = children[i].JobID
	}
	// attempt asc means the last row read per child is the highest (final)
	// attempt.
	latest, err := readLatestOutputs(ctx, ex, ids)
	if err != nil {
		return nil, fmt.Errorf("flywheel: child outputs runs: %w", err)
	}

	for i := range children {
		if run, ok := latest[children[i].JobID]; ok {
			children[i].Attempt = run.Attempt
			if len(run.Output) > 0 {
				children[i].Output = run.Output
			}
		}
	}
	return children, nil
}

// queryChildStates runs query, a statement selecting a child's id and state, on
// ex and returns an output entry for every row it reads, its run not yet read.
func queryChildStates(ctx context.Context, ex Executor, query string, args ...any) ([]ChildOutput, error) {
	var (
		out       []ChildOutput
		id, state string
	)
	if err := scanEach(ctx, ex, []any{&id, &state}, func() {
		out = append(out, ChildOutput{JobID: id, State: JobState(state)})
	}, query, args...); err != nil {
		return nil, err
	}
	return out, nil
}

// readLatestOutputs reads the runs of ids, each child's attempts in ascending
// order, and returns the last one read per child: its highest attempt, with its
// output as stored, nil when NULL.
//
// A parent can have any number of children, and a statement binds a value for each
// id, so it reads maxBatchSize children at a time, which either dialect can
// bind. A child's runs are all in one statement.
func readLatestOutputs(ctx context.Context, ex Executor, ids []string) (map[string]ChildOutput, error) {
	var (
		jobID   string
		attempt int
		output  []byte
	)
	out := make(map[string]ChildOutput, len(ids))
	for chunk := range slices.Chunk(ids, maxBatchSize) {
		var a sqlArgs
		query := "SELECT job_id, attempt, output FROM job_runs WHERE job_id IN " + a.bindList(chunk) + " ORDER BY attempt asc"
		if err := scanEach(ctx, ex, []any{&jobID, &attempt, &output}, func() {
			out[jobID] = ChildOutput{Attempt: attempt, Output: output}
		}, query, a.vals...); err != nil {
			return nil, err
		}
	}
	return out, nil
}
