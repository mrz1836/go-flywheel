package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Read-API page defaults, applied when a Limit is not positive.
const (
	defaultListRunningLimit  = 100
	defaultListFinishedLimit = 50
	defaultSlowRunsLimit     = 20
	// defaultSlowRunsWindow is SlowRuns' window when Since is zero. Slow runs
	// further back than a day come from the rollup's slowest_run_id per hour,
	// which Stats reports, rather than from a scan of raw history.
	defaultSlowRunsWindow = 24 * time.Hour
)

// Slow-run rule: a running attempt is slow once it has run longer than
// max(slowRunFactor × the kind's baseline p99, p99 + slowRunMargin), and only
// when that p99 is drawn from at least slowRunMinSamples successful runs. The
// factor alone flags a 30 ms job at 100 ms, which is noise; the margin alone
// never flags a 3-hour job; together they flag what an operator would call stuck.
const (
	slowRunFactor     = 3
	slowRunMargin     = time.Minute
	slowRunMinSamples = 200
)

// RunningJob is one job in the running state and the attempt running it.
type RunningJob struct {
	JobID       string `json:"job_id"`
	Kind        string `json:"kind"`
	Queue       string `json:"queue"`
	Attempt     int    `json:"attempt"`
	MaxAttempts int    `json:"max_attempts"`
	ParentJobID string `json:"parent_job_id,omitempty"`
	// RunID, ExecutorClass, and ExecutorID identify the attempt. They are empty,
	// and StartedAt nil, while the job is Starting.
	RunID         string     `json:"run_id,omitempty"`
	ExecutorClass string     `json:"executor_class,omitempty"`
	ExecutorID    string     `json:"executor_id,omitempty"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	// Starting is true in the instant between the claim and the attempt's audit
	// row: the job is leased but its run has not begun. It never falls back to the
	// job's updated_at, which every lease renewal moves.
	Starting bool `json:"starting"`
	// Elapsed is how long the attempt has been running, zero while Starting.
	Elapsed time.Duration `json:"elapsed"`
	// LeasedUntil is the claim's lease expiry. LeaseExpired is true once it has
	// passed by the clock the sweep uses (see ListRunning): the worker has
	// stopped renewing — usually because its process died — and the next lease
	// sweep will reclaim the job.
	LeasedUntil  *time.Time `json:"leased_until,omitempty"`
	LeaseExpired bool       `json:"lease_expired"`
	// BaselineP99 is the kind's baseline p99 success duration, set only with
	// ListRunningParams.WithBaseline and a baseline drawn from enough samples.
	BaselineP99 *time.Duration `json:"baseline_p99,omitempty"`
	// Slow is true when Elapsed exceeds max(3 × BaselineP99, BaselineP99 + 1m).
	Slow bool `json:"slow"`
	// Progress is the last progress the attempt's heartbeat wrote (see
	// Job.SetProgress): nil until its worker reports and a heartbeat writes it.
	Progress *RunProgress `json:"progress,omitempty"`
}

// ListRunningParams scopes a ListRunning page. The zero value lists the 100
// longest-running jobs of every kind and queue, without baselines.
type ListRunningParams struct {
	// Kind and Queue, when set, are exact-match filters.
	Kind  string
	Queue string
	// Limit caps the page (default 100 when not positive, at most MaxReadLimit).
	Limit int
	// WithBaseline compares each run to its kind's baseline from the rollups —
	// one extra read — and sets BaselineP99 and Slow.
	WithBaseline bool
	// BaselineWindow is the baseline's trailing window; zero selects 7 days.
	BaselineWindow time.Duration
}

// ListRunning returns the jobs running right now, longest-running first: what
// each is, which attempt, on which executor, for how long, and whether its lease
// is still being renewed.
//
// It reads jobs in the running state — served by the jobs_running_leased
// partial index, whose predicate is exactly that — joined to each one's current
// attempt by the job_runs_job_attempt unique index. The join is a LEFT JOIN
// because a job is running from its claim, and its audit row lands a moment
// later: in that gap the job is reported as Starting rather than dropped.
// Elapsed, LeaseExpired, and Slow are computed in Go against now, read once:
// the clock the context carries (clock.WithClock), else the database's now() on
// PostgreSQL, which is the clock the sweep judges a lease by, and the process's
// clock on SQLite.
// It returns at most MaxReadLimit jobs, whatever p.Limit asks for.
func ListRunning(ctx context.Context, db Executor, p ListRunningParams) ([]RunningJob, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: ListRunning: db is nil")
	}
	var baselines map[string]Baseline
	if p.WithBaseline {
		list, err := Baselines(ctx, db, p.BaselineWindow)
		if err != nil {
			return nil, fmt.Errorf("flywheel: ListRunning: %w", err)
		}
		baselines = baselineMap(list)
	}
	p.Limit = readLimit(p.Limit, defaultListRunningLimit)
	out, err := listRunning(ctx, db, p, baselines)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListRunning: %w", err)
	}
	return out, nil
}

// baselineMap keys a baseline list by kind.
func baselineMap(list []Baseline) map[string]Baseline {
	out := make(map[string]Baseline, len(list))
	for _, b := range list {
		out[b.Kind] = b
	}
	return out
}

// listRunning is ListRunning against baselines the caller already holds — the
// Scheduler's heartbeat passes its cached set rather than re-reading rollups on
// every pulse. A nil map compares nothing.
//
// It applies p.Limit as given, without ListRunning's MaxReadLimit clamp: the
// Scheduler's slow-run check reads a page of its own (slowRunScanLimit) to
// compare running attempts with their baselines, and returns none of them to a
// caller, so a smaller page would only hide a slow attempt behind longer ones.
func listRunning(
	ctx context.Context, db Executor, p ListRunningParams, baselines map[string]Baseline,
) ([]RunningJob, error) {
	limit := p.Limit
	if limit <= 0 {
		limit = defaultListRunningLimit
	}
	ex := withSQLiteTimes(db)
	var a sqlArgs
	query := `SELECT j.id AS job_id, j.kind, j.queue, j.attempt, j.max_attempts, j.parent_job_id, j.leased_until, ` +
		`r.id AS run_id, r.executor_class, r.executor_id, r.started_at, r.progress ` +
		`FROM jobs AS j LEFT JOIN job_runs r ON r.job_id = j.id AND r.attempt = j.attempt ` +
		`WHERE j.state = ` + a.bind(string(StateRunning)) + ` AND j.deleted_at IS NULL`
	if p.Kind != "" {
		query += " AND j.kind = " + a.bind(p.Kind)
	}
	if p.Queue != "" {
		query += " AND j.queue = " + a.bind(p.Queue)
	}
	// Longest-running first, starting jobs last: the CASE spells NULLS LAST
	// portably, since the two dialects default to opposite ends.
	query += " ORDER BY CASE WHEN r.started_at IS NULL THEN 1 ELSE 0 END, r.started_at ASC, j.id ASC " +
		limitSQL(&a, dialectOf(ex), limit)
	rows, err := queryRunningRows(ctx, ex, query, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("read running jobs: %w", err)
	}

	// Elapsed time and an expired lease are judged against the database's now on
	// PostgreSQL, read once, unless the context carries a clock, so a reader on a
	// host whose clock is off reports what the sweep will do.
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return nil, fmt.Errorf("read running jobs: %w", err)
	}
	out := make([]RunningJob, len(rows))
	for i := range rows {
		r := rows[i]
		rj := RunningJob{
			JobID: r.JobID, Kind: r.Kind, Queue: r.Queue,
			Attempt: r.Attempt, MaxAttempts: r.MaxAttempts,
			LeasedUntil: r.LeasedUntil, StartedAt: r.StartedAt,
			Starting: r.RunID == nil,
			Progress: decodeProgress(r.Progress),
		}
		if r.ParentJobID != nil {
			rj.ParentJobID = *r.ParentJobID
		}
		if r.RunID != nil {
			rj.RunID = *r.RunID
		}
		if r.ExecutorClass != nil {
			rj.ExecutorClass = *r.ExecutorClass
		}
		if r.ExecutorID != nil {
			rj.ExecutorID = *r.ExecutorID
		}
		if r.StartedAt != nil {
			rj.Elapsed = max(now.Sub(*r.StartedAt), 0)
		}
		if r.LeasedUntil != nil {
			rj.LeaseExpired = now.After(*r.LeasedUntil)
		}
		if b, ok := baselines[r.Kind]; ok && b.Samples >= slowRunMinSamples && b.P99 > 0 {
			p99 := b.P99
			rj.BaselineP99 = &p99
			rj.Slow = !rj.Starting && rj.Elapsed > slowRunThreshold(p99)
		}
		out[i] = rj
	}
	return out, nil
}

// runningRow is one row of listRunning's read: a running job and its current
// attempt's run, every run column NULL while it is starting.
type runningRow struct {
	JobID         string
	Kind          string
	Queue         string
	Attempt       int
	MaxAttempts   int
	ParentJobID   *string
	LeasedUntil   *time.Time
	RunID         *string
	ExecutorClass *string
	ExecutorID    *string
	StartedAt     *time.Time
	Progress      []byte
}

// queryRunningRows runs query, listRunning's read, on ex and returns every row
// it reads, its columns scanned in the select list's order.
func queryRunningRows(ctx context.Context, ex Executor, query string, args ...any) ([]runningRow, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		out []runningRow
		r   runningRow
	)
	dest := []any{
		&r.JobID, &r.Kind, &r.Queue, &r.Attempt, &r.MaxAttempts, &r.ParentJobID, &r.LeasedUntil,
		&r.RunID, &r.ExecutorClass, &r.ExecutorID, &r.StartedAt, &r.Progress,
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// slowRunThreshold is the elapsed time past which a run of a kind with baseline
// p99 is slow: max(3 × p99, p99 + 1m).
func slowRunThreshold(p99 time.Duration) time.Duration {
	return max(slowRunFactor*p99, p99+slowRunMargin)
}

// FinishedCursor is ListFinished's keyset cursor: the (finalized_at, id) of the
// last job on the previous page.
type FinishedCursor struct {
	FinalizedAt time.Time `json:"finalized_at"`
	ID          string    `json:"id"`
}

// ListFinishedParams scopes a ListFinished page. The zero value lists the 50
// most recently finished jobs in every terminal state.
type ListFinishedParams struct {
	// States restricts the page to some terminal states; empty means all three.
	// A non-terminal state is rejected with ErrValidation; a repeated one counts
	// once.
	States []JobState
	// Kind and Queue, when set, are exact-match filters.
	Kind  string
	Queue string
	// Since, when set, drops jobs finalized before it.
	Since time.Time
	// Before, when set, continues from a previous page: only jobs strictly older
	// than the cursor are returned. Pass the FinalizedAt and ID of the last job on
	// that page.
	Before *FinishedCursor
	// Limit caps the page (default 50 when not positive, at most MaxReadLimit).
	Limit int
}

// ListFinished returns the most recently finished jobs, newest first by
// (finalized_at, id) — what completed, and how it ended. It returns at most
// MaxReadLimit jobs, whatever p.Limit asks for.
//
// It runs one LIMIT n range scan per requested state on the jobs_finished index,
// whose (state, finalized_at, id) key hands each scan its rows already in page
// order, and merges the per-state pages in Go. That is three short index scans
// instead of one scan of every terminal job sorted by finalization, which is what
// a single "state IN (...) ORDER BY finalized_at" has to do.
//
// finalized_at bounds and cursors compare in the zone the jobs table was written
// in. A cursor taken from a previous page's job round-trips exactly.
func ListFinished(ctx context.Context, db Executor, p ListFinishedParams) ([]JobView, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: ListFinished: db is nil")
	}
	states := p.States
	if len(states) == 0 {
		states = TerminalStates()
	}
	// Each state is read once: a repeated one would fetch the same page twice and
	// list every job on it twice.
	seen := make(map[JobState]bool, len(states))
	unique := make([]JobState, 0, len(states))
	for _, s := range states {
		if !isTerminalStateString(string(s)) {
			return nil, newValidationError("states", fmt.Sprintf("%q is not a terminal state", s))
		}
		if !seen[s] {
			seen[s] = true
			unique = append(unique, s)
		}
	}
	states = unique
	limit := readLimit(p.Limit, defaultListFinishedLimit)
	ex := withSQLiteTimes(db)

	var all []jobRow
	for _, s := range states {
		rows, err := finishedPage(ctx, ex, s, p, limit)
		if err != nil {
			return nil, fmt.Errorf("flywheel: ListFinished: %w", err)
		}
		all = append(all, rows...)
	}
	sort.Slice(all, func(i, j int) bool {
		a, b := all[i].FinalizedAt, all[j].FinalizedAt
		if !a.Equal(*b) {
			return a.After(*b)
		}
		return all[i].ID > all[j].ID
	})
	if len(all) > limit {
		all = all[:limit]
	}
	views := make([]JobView, len(all))
	for i := range all {
		views[i] = jobViewFromRow(all[i])
	}
	return views, nil
}

// finishedPage reads one state's page off jobs_finished, newest first, loading
// only the columns a JobView carries.
func finishedPage(ctx context.Context, ex Executor, state JobState, p ListFinishedParams, limit int) ([]jobRow, error) {
	var a sqlArgs
	query := "SELECT " + jobViewSelect + " FROM jobs WHERE state = " + a.bind(string(state)) +
		" AND finalized_at IS NOT NULL"
	if p.Kind != "" {
		query += " AND kind = " + a.bind(p.Kind)
	}
	if p.Queue != "" {
		query += " AND queue = " + a.bind(p.Queue)
	}
	if !p.Since.IsZero() {
		query += " AND finalized_at >= " + a.bind(p.Since)
	}
	if p.Before != nil {
		query += " AND (finalized_at < " + a.bind(p.Before.FinalizedAt) + " OR (finalized_at = " +
			a.bind(p.Before.FinalizedAt) + " AND id < " + a.bind(p.Before.ID) + "))"
	}
	query += " AND deleted_at IS NULL ORDER BY finalized_at DESC, id DESC " + limitSQL(&a, dialectOf(ex), limit)
	rows, err := queryJobRows(ctx, ex, query, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("read %s page: %w", state, err)
	}
	return rows, nil
}

// SlowRunsParams scopes a SlowRuns read. The zero value returns the 20 slowest
// finished runs of the last 24 hours.
type SlowRunsParams struct {
	// Kind, when set, restricts the read to one kind.
	Kind string
	// Since bounds the window's start; zero selects 24 hours before now. The
	// window is a range of the job_run_finishes log, so it is meant to be short —
	// for slow runs further back, read the per-hour slowest run from Stats.
	Since time.Time
	// MinDuration, when positive, drops runs faster than it.
	MinDuration time.Duration
	// Limit caps the result (default 20 when not positive, at most MaxReadLimit).
	Limit int
}

// SlowRuns returns the slowest finished runs in a recent window, slowest first,
// across every outcome — a timeout is exactly the slow run an operator wants to
// see. Superseded runs are included and flagged. Crashed runs have no duration
// and are not ranked. It returns at most MaxReadLimit runs, whatever p.Limit asks
// for.
func SlowRuns(ctx context.Context, db Executor, p SlowRunsParams) ([]JobRunView, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: SlowRuns: db is nil")
	}
	limit := readLimit(p.Limit, defaultSlowRunsLimit)
	ex := withSQLiteTimes(db)
	since := p.Since
	if since.IsZero() {
		now, err := clockOf(ctx, ex).read(ctx, ex)
		if err != nil {
			return nil, fmt.Errorf("flywheel: SlowRuns: %w", err)
		}
		since = now.Add(-defaultSlowRunsWindow)
	}
	var a sqlArgs
	query := "SELECT r." + strings.ReplaceAll(jobRunColumns, ", ", ", r.") +
		" FROM job_run_finishes AS f JOIN job_runs r ON r.id = f.run_id WHERE f.finished_at >= " + a.bind(since.UTC()) +
		" AND r.duration_ms IS NOT NULL"
	if p.Kind != "" {
		query += " AND " + resolvedKindExpr + " = " + a.bind(p.Kind)
	}
	if p.MinDuration > 0 {
		query += " AND r.duration_ms >= " + a.bind(p.MinDuration.Milliseconds())
	}
	query += " ORDER BY r.duration_ms DESC, r.id DESC " + limitSQL(&a, dialectOf(ex), limit)
	rows, err := queryRunRows(ctx, ex, query, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: SlowRuns: %w", err)
	}
	views := make([]JobRunView, len(rows))
	for i := range rows {
		views[i] = jobRunViewFromRow(rows[i])
	}
	return views, nil
}

// QueueDepth is one queue's point-in-time depth: the per-queue counterpart of
// QueueHealth.
type QueueDepth struct {
	Queue string `json:"queue"`
	// Ready is claimable right now; ScheduledAhead is claimable but not yet due.
	Ready          int64 `json:"ready"`
	ScheduledAhead int64 `json:"scheduled_ahead"`
	// Running is claimed and not yet finalized; Paused is held by an operator.
	Running int64 `json:"running"`
	Paused  int64 `json:"paused"`
	// OldestReadyAge is how long the queue's oldest ready job has been claimable
	// — the queue's lag. Zero when nothing is ready.
	OldestReadyAge time.Duration `json:"oldest_ready_age"`
}

// QueueDepths returns every queue's depth, sorted by queue, with the same
// access paths and cost profile as SampleQueueHealth: the ready and
// scheduled-ahead counts are grouped reads of the jobs_ready index, whose key
// leads with queue; running and paused are read through jobs_state; and the lag
// is one ordered single-row read per queue with ready work.
//
// A queue appears once it holds any non-terminal job. It is a sample, not a
// transaction — see SampleQueueHealth.
func QueueDepths(ctx context.Context, db Executor) ([]QueueDepth, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: QueueDepths: db is nil")
	}
	ex := withSQLiteTimes(db)
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepths: %w", err)
	}
	depths := map[string]*QueueDepth{}
	get := func(q string) *QueueDepth {
		d, ok := depths[q]
		if !ok {
			d = &QueueDepth{Queue: q}
			depths[q] = d
		}
		return d
	}

	var readyArgs, aheadArgs sqlArgs
	ready, err := queryQueueCounts(ctx, ex, claimableCountsSQL(&readyArgs, "<=", now), readyArgs.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepths: ready: %w", err)
	}
	ahead, err := queryQueueCounts(ctx, ex, claimableCountsSQL(&aheadArgs, ">", now), aheadArgs.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepths: scheduled-ahead: %w", err)
	}
	held, err := queryGroupCounts(ctx, ex, heldCountsSQL, string(StateRunning), string(StatePaused))
	if err != nil {
		return nil, fmt.Errorf("flywheel: QueueDepths: running: %w", err)
	}
	for _, c := range ready {
		get(c.queue).Ready = c.n
	}
	for _, c := range ahead {
		get(c.queue).ScheduledAhead = c.n
	}
	for _, c := range held {
		if c.state == string(StateRunning) {
			get(c.group).Running = int64(c.n)
		} else {
			get(c.group).Paused = int64(c.n)
		}
	}

	for _, c := range ready {
		if c.n == 0 {
			continue
		}
		// Ordered rather than MIN(scheduled_at): SQLite returns a bare aggregate
		// of a time column as text. See SampleQueueHealth.
		var (
			a      sqlArgs
			oldest time.Time
		)
		err := ex.QueryRow(ctx, "SELECT scheduled_at FROM jobs WHERE queue = "+a.bind(c.queue)+
			" AND state IN "+a.bindList(claimableStates)+" AND scheduled_at <= "+a.bind(now)+
			" AND deleted_at IS NULL ORDER BY scheduled_at ASC LIMIT 1", a.vals...).Scan(&oldest)
		switch {
		case err == nil:
			get(c.queue).OldestReadyAge = max(now.Sub(oldest), 0)
		case !errors.Is(err, sql.ErrNoRows):
			return nil, fmt.Errorf("flywheel: QueueDepths: oldest-ready: %w", err)
		}
	}

	out := make([]QueueDepth, 0, len(depths))
	for _, d := range depths {
		out = append(out, *d)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Queue < out[j].Queue })
	return out, nil
}

// claimableCountsSQL counts each queue's claimable jobs whose scheduled_at
// compares to now by op, <= for the ready ones and > for those scheduled ahead,
// soft-deleted ones aside, binding on a. The states are bound, as these counts
// have always bound them.
func claimableCountsSQL(a *sqlArgs, op string, now time.Time) string {
	return "SELECT queue, count(*) AS n FROM jobs WHERE state IN " + a.bindList(claimableStates) +
		" AND scheduled_at " + op + " " + a.bind(now) + " AND deleted_at IS NULL GROUP BY queue"
}

// queueCount is one queue's row of a count grouped by queue.
type queueCount struct {
	queue string
	n     int64
}

// queryQueueCounts runs query, a statement selecting a queue and a count per
// row, on ex and returns every row it reads.
func queryQueueCounts(ctx context.Context, ex Executor, query string, args ...any) ([]queueCount, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		out []queueCount
		c   queueCount
	)
	dest := []any{&c.queue, &c.n}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// heldCountsSQL counts each queue's jobs in either of two states, running and
// paused, by state, soft-deleted ones aside.
const heldCountsSQL = "SELECT queue, state, count(*) AS n FROM jobs WHERE state IN ($1,$2) AND deleted_at IS NULL " +
	"GROUP BY queue, state"

// ActiveCount is the number of jobs of one kind, on one queue, in one
// non-terminal state.
type ActiveCount struct {
	Kind  string   `json:"kind"`
	Queue string   `json:"queue"`
	State JobState `json:"state"`
	Count int64    `json:"count"`
}

// CountActiveByKind returns how many jobs are in flight per (kind, queue,
// state), over the non-terminal states only, sorted by kind, queue, and state.
// The state predicate is the jobs_state index's access path, so the read visits
// only in-flight rows however much finished history the table holds — which is
// why it, and not a GROUP BY kind over all of jobs, is the per-kind backlog read.
func CountActiveByKind(ctx context.Context, db Executor) ([]ActiveCount, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: CountActiveByKind: db is nil")
	}
	ex := withSQLiteTimes(db)
	var a sqlArgs
	rows, err := ex.Query(ctx, "SELECT kind, queue, state, count(*) AS count FROM jobs WHERE state IN "+
		a.bindList(nonTerminalStateStrings())+" AND deleted_at IS NULL GROUP BY kind, queue, state "+
		"ORDER BY kind, queue, state", a.vals...)
	if err != nil {
		return nil, fmt.Errorf("flywheel: CountActiveByKind: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := []ActiveCount{}
	var c ActiveCount
	dest := []any{&c.Kind, &c.Queue, &c.State, &c.Count}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("flywheel: CountActiveByKind: %w", err)
		}
		out = append(out, c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("flywheel: CountActiveByKind: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("flywheel: CountActiveByKind: %w", err)
	}
	return out, nil
}
