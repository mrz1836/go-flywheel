package core

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"
)

// QueueHealth is a point-in-time gauge snapshot of the queue: how much work is
// piling up and how far behind the oldest claimable job has fallen. Where the
// Observer seam reports per-attempt flows (counters, durations), QueueHealth is
// the depth/lag view an operator scrapes to answer "is work starving?". It is
// read by SampleQueueHealth, surfaced by the Scheduler heartbeat, the `/metrics`
// gauges, and `flywheel status`.
type QueueHealth struct {
	// CountsByState is the job count per state, soft-deleted jobs excluded, for
	// every state but succeeded. Every present state maps to its count; absent
	// states are zero. Succeeded jobs are not counted, so the map never has a
	// succeeded key (see SampleQueueHealth); Overview counts every state.
	CountsByState map[string]int64 `json:"counts_by_state"`
	// Ready is the number of jobs claimable right now: a claimable state
	// (available, retryable, scheduled) whose scheduled_at is at or before the
	// sample instant. A job past its expiry counts until a pass ends it, though
	// nothing claims it.
	Ready int64 `json:"ready"`
	// InFlight is the number of running jobs (claimed, not yet finalized).
	InFlight int64 `json:"inflight"`
	// ScheduledAhead is the number of claimable jobs not yet due (scheduled_at in
	// the future) — work that is waiting on the clock, not on a runner.
	ScheduledAhead int64 `json:"scheduled_ahead"`
	// OldestReadyAge is the lag: how long the oldest ready job has been claimable
	// (sample instant minus its scheduled_at). It is zero when nothing is ready.
	// A growing OldestReadyAge is the canonical "the runners are falling behind"
	// signal. A job that a shutdown handed back, or the lease sweep, keeps its due time,
	// so until it is claimed again its age includes the time it had run. A job past its
	// expiry counts as it does in Ready.
	OldestReadyAge time.Duration `json:"oldest_ready_age"`
	// Held is how many jobs the runtime keeps out of the claim, by queue and by why (JobView.Hold),
	// sorted by both: a queue has no entry for a reason that holds none of its jobs. Together
	// they are the held jobs of CountsByState. Most often this is work that waits for its limit
	// to have room (HoldLimit), which more runners would not start any sooner.
	Held []HeldCount `json:"held"`
	// SampledAt is the instant the snapshot was taken, by the clock its ages are
	// measured on: the context's when it carries one, else the database's on
	// PostgreSQL and the process's on SQLite. A caller can reason about
	// staleness deterministically.
	SampledAt time.Time `json:"sampled_at"`
}

// HeldCount is how many jobs of one queue are held for one reason.
type HeldCount struct {
	Queue  string     `json:"queue"`
	Reason HoldReason `json:"reason"`
	Count  int64      `json:"count"`
}

// QueueHealthOpts narrows a queue-health sample to the jobs on chosen queues.
// The zero value reads every queue, as SampleQueueHealth does.
type QueueHealthOpts struct {
	// Queues, when set, limits every figure of the sample to the jobs on these
	// queues: the counts by state, the ready, in-flight, and scheduled-ahead
	// counts, and the oldest-ready lag. A host that runs interactive queues
	// beside bulk queues it paces on purpose samples the interactive ones, so a
	// deliberately slow queue's backlog doesn't read as lag on the queues
	// whose lag matters. Empty reads every queue; an empty name is refused.
	Queues []string
}

// SampleQueueHealth reads a QueueHealth gauge snapshot through db. "Now" is the
// clock the context carries (clock.WithClock), so a test drives it
// deterministically with a clock.FixedClock; without one it is the database's
// now() on PostgreSQL, read once, and the process's clock on SQLite.
//
// It runs four index-backed reads, none of which mutate: a count per state over
// every state but succeeded (soft-deleted excluded; one range of the jobs_state
// index per state, and the held jobs by queue and reason from jobs_held, which has
// them alone), a ready count and a scheduled-ahead count over the claimable
// states (both served by the jobs_ready partial index), and an ordered
// single-row read for the oldest ready scheduled_at. The lag is read by ordering
// rather than MIN(scheduled_at) because SQLite returns a bare aggregate as text
// and drops the column's datetime affinity, which would fail the time scan; an
// ordered read of the real typed column round-trips on both dialects.
//
// # Succeeded jobs are not counted
//
// Succeeded jobs are most of a retained table: every job that ever ran, until
// retention removes it, and every job forever with retention off. Counting them
// made each sample read that whole history, on every Scheduler health interval
// and every /metrics scrape, and no gauge or alarm reads the figure: the backlog
// is the live states, and lost work is discarded. So the sample reads only the
// other states, whose ranges stay as small as the live queue and the failures.
// Overview still counts every state, succeeded included, at the cost of reading
// them all.
//
// The snapshot is a sample, not a transaction: the reads are not serialized
// against concurrent claims, so a busy queue's numbers may not be mutually
// consistent to the single job. That is the right trade for a gauge an operator
// scrapes infrequently — correctness of each number, not a frozen global view.
//
// It is SampleQueueHealthWithOptions with the zero QueueHealthOpts.
func SampleQueueHealth(ctx context.Context, db Executor) (QueueHealth, error) {
	return SampleQueueHealthWithOptions(ctx, db, QueueHealthOpts{})
}

// SampleQueueHealthWithOptions reads a QueueHealth gauge snapshot through db as
// SampleQueueHealth does, narrowed by opts.
//
// With opts.Queues set, each of the four reads counts only the jobs on those
// queues, so every figure, the lag included, is theirs alone: a bulk queue's
// oldest ready job, however old, leaves a scoped sample's lag alone. The
// ready, scheduled-ahead, and oldest-ready reads stay on the jobs_ready index,
// whose key leads with the queue, as jobs_held's does. No index is keyed by both state and queue,
// so the count by state reads jobs_state's ranges and checks each job's queue,
// or, where ExplorerIndexSet's jobs_explore_queue is installed, may read the
// queues' jobs through it and check each one's state. Without queues, the
// statements are exactly SampleQueueHealth's.
//
// An empty queue name is refused with a *ValidationError naming "queues",
// before anything is read.
func SampleQueueHealthWithOptions(ctx context.Context, db Executor, opts QueueHealthOpts) (QueueHealth, error) {
	if slices.Contains(opts.Queues, "") {
		return QueueHealth{}, newValidationError("queues", "must not name an empty queue")
	}
	ex := withSQLiteTimes(db)
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return QueueHealth{}, fmt.Errorf("flywheel: queue health: %w", err)
	}
	qh := QueueHealth{CountsByState: map[string]int64{}, Held: []HeldCount{}, SampledAt: now}

	// Counts by state, succeeded aside, soft-deleted jobs left out, and the held ones by
	// queue and reason. The running count doubles as InFlight, so no separate query is needed.
	var a sqlArgs
	var (
		state, queue string
		n, due       int64
	)
	query := healthCountsSQL(&a, opts.Queues)
	if err := scanEach(ctx, ex, []any{&state, &queue, &n, &due}, func() {
		switch state {
		case string(StateHeld):
			qh.addHeld(queue, due, n)
			return
		case string(StateRunning):
			qh.InFlight = n
		}
		qh.CountsByState[state] = n
	}, query, a.vals...); err != nil {
		return QueueHealth{}, fmt.Errorf("flywheel: queue health counts: %w", err)
	}
	slices.SortFunc(qh.Held, func(a, b HeldCount) int {
		return cmp.Or(cmp.Compare(a.Queue, b.Queue), cmp.Compare(a.Reason, b.Reason))
	})

	// Ready now: claimable and due.
	a = sqlArgs{}
	if err := ex.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE state IN "+a.bindList(claimableStates)+
		queueScopeSQL(&a, opts.Queues)+" AND scheduled_at <= "+a.bind(now)+" AND deleted_at IS NULL",
		a.vals...).Scan(&qh.Ready); err != nil {
		return QueueHealth{}, fmt.Errorf("flywheel: queue health ready: %w", err)
	}

	// Scheduled ahead: claimable but not yet due.
	a = sqlArgs{}
	if err := ex.QueryRow(ctx, "SELECT count(*) FROM jobs WHERE state IN "+a.bindList(claimableStates)+
		queueScopeSQL(&a, opts.Queues)+" AND scheduled_at > "+a.bind(now)+" AND deleted_at IS NULL",
		a.vals...).Scan(&qh.ScheduledAhead); err != nil {
		return QueueHealth{}, fmt.Errorf("flywheel: queue health scheduled-ahead: %w", err)
	}

	// Lag: age of the oldest ready job. Read the real typed scheduled_at column of
	// the earliest-scheduled ready job (ordered, not MIN — see the doc comment).
	// A job claimed since the ready count can leave no row, and so no lag.
	if qh.Ready > 0 {
		var oldest time.Time
		a = sqlArgs{}
		err := ex.QueryRow(ctx, "SELECT scheduled_at FROM jobs WHERE state IN "+a.bindList(claimableStates)+
			queueScopeSQL(&a, opts.Queues)+" AND scheduled_at <= "+a.bind(now)+
			" AND deleted_at IS NULL ORDER BY scheduled_at asc LIMIT 1", a.vals...).Scan(&oldest)
		switch {
		case err == nil:
			qh.OldestReadyAge = max(now.Sub(oldest), 0)
		case !errors.Is(err, sql.ErrNoRows):
			return QueueHealth{}, fmt.Errorf("flywheel: queue health oldest-ready: %w", err)
		}
	}

	return qh, nil
}

// queueScopeSQL is the predicate that limits a queue-health read to queues,
// binding each on a. With no queues it is empty, so an unscoped read's
// statement is unchanged.
func queueScopeSQL(a *sqlArgs, queues []string) string {
	if len(queues) == 0 {
		return ""
	}
	return " AND queue IN " + a.bindList(queues)
}

// healthCountsSQL counts the jobs on queues, every queue for none, by state, and the held ones by queue, as
// rows of state, queue and two counts. Of a held job's queue the counts are those without an end of
// their hold, which are held for their limit, and those with one, which are held for their due time.
//
// A limit can hold a million jobs, and hold_reason is in no index, so to group them by it would read
// each from the table. So jobs_held alone is counted, each of its entries once. The count by state
// leaves the held out, or they would be read there once more.
//
// The queues are found one by one, as the gate finds them, and each has its part of the index. So
// no statistics can have the planner sort a million jobs by their queue.
func healthCountsSQL(a *sqlArgs, queues []string) string {
	if len(queues) == 0 {
		queues = nil
	}
	states := slices.DeleteFunc(queueHealthStates(), func(s string) bool { return s == string(StateHeld) })
	held := func(which string) string {
		return "(SELECT count(*) FROM jobs WHERE queue = asked.queue AND held_at IS NOT NULL AND deleted_at IS NULL AND " + which + ")"
	}
	return "WITH asked(queue) AS (" + askedQueuesSQL(a, queues) + ") SELECT state, '', count(*), 0 FROM jobs WHERE state IN " +
		a.bindList(states) + queueScopeSQL(a, queues) + " AND deleted_at IS NULL GROUP BY state UNION ALL SELECT 'held', queue, " +
		held("hold_until IS NULL") + ", " + held("hold_until IS NOT NULL") + " FROM asked"
}

// addHeld adds the held jobs of a queue to qh: those that wait for their time, and those for their limit.
func (qh *QueueHealth) addHeld(queue string, due, limit int64) {
	for _, c := range []HeldCount{{Queue: queue, Reason: HoldDue, Count: due}, {Queue: queue, Reason: HoldLimit, Count: limit}} {
		if c.Count > 0 {
			qh.Held = append(qh.Held, c)
			qh.CountsByState[string(StateHeld)] += c.Count
		}
	}
}

// queueHealthStates is every job state SampleQueueHealth counts: all of them but
// succeeded.
func queueHealthStates() []string {
	return stateStrings(append(NonTerminalStates(), unsuccessfulStates()...))
}

// FailureView is one recently discarded job paired with the error from its final
// recorded attempt. It is the "what is failing, and why" diagnosis surface behind
// `flywheel status` and an operator dashboard: a discarded job is one that
// exhausted its retries (or hit a permanent error), so its last job_runs row
// carries the classification and message that ended it.
type FailureView struct {
	JobID        string    `json:"job_id"`
	Kind         string    `json:"kind"`
	Queue        string    `json:"queue"`
	Attempt      int       `json:"attempt"`
	FinalizedAt  time.Time `json:"finalized_at"`
	ErrorClass   string    `json:"error_class"`
	ErrorMessage string    `json:"error_message"`
}

// RecentFailuresParams scopes a RecentFailures query. Since bounds the window —
// only jobs finalized at or after it are returned; a zero Since means no lower
// bound. Limit caps the rows (default 20 when not positive, at most
// MaxReadLimit).
type RecentFailuresParams struct {
	Since time.Time
	Limit int
}

// defaultRecentFailuresLimit caps a RecentFailures page when the caller passes no
// positive limit.
const defaultRecentFailuresLimit = 20

// failureRun is the part of a job's final attempt a FailureView reports.
type failureRun struct {
	JobID        string
	Attempt      int
	ErrorClass   *string
	ErrorMessage *string
}

// RecentFailures returns the most recently discarded jobs (newest finalized
// first) within the window, each joined to the error on its final attempt,
// reading through db. Soft-deleted jobs are excluded. It powers the failures
// section of `flywheel status` so an operator can glance and see what broke. It
// returns at most MaxReadLimit jobs, whatever p.Limit asks for.
//
// The page is one range scan of the jobs_finished index — (state, finalized_at,
// id) with state = 'discarded' — which hands back rows already in page order, so
// the read stops at Limit instead of sorting every discarded job.
//
// The errors come from a second read keyed by the page's job ids, so the page
// size bounds both queries. It joins each job to its own final attempt
// (r.attempt = j.attempt) through the job_runs_job_attempt unique index — the
// attempt that discarded it — so it reads one run per job, not every attempt.
// Both reads select only the columns a FailureView reports: no args, no outputs,
// and no error payloads.
func RecentFailures(ctx context.Context, db Executor, p RecentFailuresParams) ([]FailureView, error) {
	limit := readLimit(p.Limit, defaultRecentFailuresLimit)
	ex := withSQLiteTimes(db)

	var a sqlArgs
	query := "SELECT id, kind, queue, attempt, finalized_at FROM jobs WHERE state = " + a.bind(string(StateDiscarded)) +
		" AND finalized_at IS NOT NULL"
	if !p.Since.IsZero() {
		query += " AND finalized_at >= " + a.bind(p.Since)
	}
	query += " AND deleted_at IS NULL ORDER BY finalized_at desc, id desc " + limitSQL(&a, dialectOf(ex), limit)
	jobs, err := queryFailedJobs(ctx, ex, query, a.vals)
	if err != nil {
		return nil, fmt.Errorf("flywheel: recent failures: %w", err)
	}
	if len(jobs) == 0 {
		return []FailureView{}, nil
	}

	ids := make([]string, len(jobs))
	for i := range jobs {
		ids[i] = jobs[i].ID
	}
	a = sqlArgs{}
	runs, err := queryFailureRuns(ctx, ex, finalAttemptErrorsSQL+a.bindList(ids), a.vals)
	if err != nil {
		return nil, fmt.Errorf("flywheel: recent failures runs: %w", err)
	}
	// (job_id, attempt) is unique, so each job has at most one final attempt.
	latest := make(map[string]failureRun, len(runs))
	for i := range runs {
		latest[runs[i].JobID] = runs[i]
	}

	views := make([]FailureView, len(jobs))
	for i := range jobs {
		v := FailureView{
			JobID:   jobs[i].ID,
			Kind:    jobs[i].Kind,
			Queue:   jobs[i].Queue,
			Attempt: jobs[i].Attempt,
		}
		v.FinalizedAt = deref(jobs[i].FinalizedAt)
		if run, ok := latest[jobs[i].ID]; ok {
			v.Attempt = run.Attempt
			v.ErrorClass = deref(run.ErrorClass)
			v.ErrorMessage = deref(run.ErrorMessage)
		}
		views[i] = v
	}
	return views, nil
}

// finalAttemptErrorsSQL reads the error of each listed job's own final
// attempt: its job_runs row, joined on (job_id, attempt) through the
// job_runs_job_attempt unique index. The job ids follow, a parenthesized list of
// one placeholder each. It is not scoped to live jobs: the ids come from a page
// that already left soft-deleted jobs out.
const finalAttemptErrorsSQL = `SELECT r.job_id, r.attempt, r.error_class, r.error_message FROM job_runs AS r ` +
	`JOIN jobs j ON r.job_id = j.id AND r.attempt = j.attempt WHERE j.id IN `

// queryFailedJobs runs query, a page of failed jobs selecting id, kind, queue,
// attempt and finalized_at, on ex and returns its rows.
func queryFailedJobs(ctx context.Context, ex Executor, query string, args []any) ([]jobRow, error) {
	return queryAll(ctx, ex, func(r *jobRow) []any {
		return []any{&r.ID, &r.Kind, &r.Queue, &r.Attempt, &r.FinalizedAt}
	}, query, args...)
}

// queryFailureRuns runs query, a read of final attempts' errors selecting
// job_id, attempt, error_class and error_message, on ex and returns its rows.
func queryFailureRuns(ctx context.Context, ex Executor, query string, args []any) ([]failureRun, error) {
	return queryAll(ctx, ex, func(r *failureRun) []any {
		return []any{&r.JobID, &r.Attempt, &r.ErrorClass, &r.ErrorMessage}
	}, query, args...)
}
