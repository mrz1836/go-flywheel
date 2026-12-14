package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/mrz1836/go-foundation/models"
	"gorm.io/gorm"
)

// Stats rollup defaults, applied when the SchedulerConfig field is left zero.
const (
	// defaultStatsRollupGrace is how long past an hour's end the rollup waits
	// before closing it, so a run finalized a moment late — clock skew between
	// nodes, a finalize that committed just after the hour turned — still lands in
	// its own hour's rollup.
	defaultStatsRollupGrace = 5 * time.Minute
	// defaultStatsMaxHoursPerPass bounds one pass's work: a first pass over a long
	// history, or a catch-up after downtime, is spread across ticks rather than
	// taken in one.
	defaultStatsMaxHoursPerPass = 24
	// defaultStatsRetention is how long hourly rollup rows are kept: a little over
	// a year, so a year-over-year comparison has its whole range.
	defaultStatsRetention = 400 * 24 * time.Hour
)

// statsTotalKey is the kind or queue of a total row. Every rolled hour stores,
// beside its (kind, queue) group rows, one (kind, "") row per kind — that kind
// across every queue — and one ("", "") row for the whole hour. A read takes the
// narrowest class its filter allows: an all-kinds trend reads one row per hour
// rather than one per group. Real groups never carry the empty key — a run's kind
// is required, its queue defaults to "default", and a run whose kind or queue
// cannot be resolved groups as unknownStatsKey.
const statsTotalKey = ""

// unknownStatsKey is the kind and queue a run is grouped under when they cannot
// be resolved: a row an older binary wrote, whose job has since been deleted.
const unknownStatsKey = "(unknown)"

// rollupRows selects one class of job_stats_hourly rows. The classes are
// disjoint sums of the same runs, so a read takes exactly one.
type rollupRows int

const (
	// groupRows are the (kind, queue) rows.
	groupRows rollupRows = iota
	// kindRows are the per-kind totals, (kind, "").
	kindRows
	// totalRows are the whole-hour totals, ("", "").
	totalRows
)

// rowsFor picks the narrowest row class that can answer a read filtered by f:
// a queue filter needs the groups; a kind filter, or a per-kind breakdown, the
// per-kind totals; nothing narrower than the hour, the hour's total.
func rowsFor(f statsFilter, perKind bool) rollupRows {
	switch {
	case f.Queue != "":
		return groupRows
	case f.Kind != "" || perKind:
		return kindRows
	default:
		return totalRows
	}
}

// ErrStatsNotRolledUp is returned by Stats and StatsSeries when serving the
// requested window would aggregate more raw job_runs than StatsParams.MaxRawSpan
// allows — the window reaches past what the hourly rollups cover. The fix is to
// enable the rollup (SchedulerConfig.StatsRollupInterval) and let it catch up,
// or to backfill the range with RebuildStats.
var ErrStatsNotRolledUp = errors.New("flywheel: stats window is not covered by hourly rollups")

// runAgg is the aggregate of one (kind, queue)'s finished runs over a window,
// and of its jobs inserted in it: the shape both the hourly rollup stores and
// the stats reads merge. It is built by one function, aggregateRuns, whichever
// of the two is asking — which is what makes a window served from rollups
// identical to the same window served raw.
type runAgg struct {
	Kind, Queue string

	Attempts, Success, Error, Timeout, Snooze, Cancelled, Crashed int64
	Superseded, Discarded                                         int64
	// Enqueued is the jobs inserted in the window, by their ids (see
	// countEnqueued); a group can hold inserts and no finished run.
	Enqueued int64

	DurCount, DurSumMs, DurMaxMs int64
	DurHist                      histogram
	// SlowestRunID is the successful run with the largest duration, ties broken
	// by the larger id, so the choice is the same however the window is split.
	SlowestRunID string

	WaitCount, WaitSumMs, WaitMaxMs int64
	WaitHist                        histogram

	CostMicrosSum int64
}

// newRunAgg returns an empty aggregate for one group.
func newRunAgg(kind, queue string) *runAgg {
	return &runAgg{Kind: kind, Queue: queue, DurHist: newHistogram(), WaitHist: newHistogram()}
}

// merge adds other into a. Counters and histograms add; maxima take the larger;
// the slowest run follows the duration maximum with the id tie-break.
func (a *runAgg) merge(other *runAgg) {
	a.Attempts += other.Attempts
	a.Success += other.Success
	a.Error += other.Error
	a.Timeout += other.Timeout
	a.Snooze += other.Snooze
	a.Cancelled += other.Cancelled
	a.Crashed += other.Crashed
	a.Superseded += other.Superseded
	a.Discarded += other.Discarded
	a.Enqueued += other.Enqueued

	if other.DurCount > 0 && (other.DurMaxMs > a.DurMaxMs ||
		(other.DurMaxMs == a.DurMaxMs && other.SlowestRunID > a.SlowestRunID)) {
		a.SlowestRunID = other.SlowestRunID
	}
	a.DurCount += other.DurCount
	a.DurSumMs += other.DurSumMs
	a.DurMaxMs = max(a.DurMaxMs, other.DurMaxMs)
	a.DurHist.add(other.DurHist)

	a.WaitCount += other.WaitCount
	a.WaitSumMs += other.WaitSumMs
	a.WaitMaxMs = max(a.WaitMaxMs, other.WaitMaxMs)
	a.WaitHist.add(other.WaitHist)

	a.CostMicrosSum += other.CostMicrosSum
}

// statsFilter scopes an aggregate to one kind and/or one queue. Empty matches
// every value.
type statsFilter struct {
	Kind, Queue string
}

// resolvedKindExpr and resolvedQueueExpr are a run's kind and queue as the
// stats see them. A row this release wrote carries both. A row an older binary
// wrote — before the upgrade, or during a rolling deploy that mixes versions —
// carries the column default, the empty string, and is resolved through its job
// by primary key.
//
// The subquery is portable, and both dialects evaluate a CASE branch only when
// it is taken, so the lookup costs nothing on a row that carries its own kind.
// That is what lets the upgrade skip a backfill of the history: an old row
// resolves on read, at the price of one PK probe each, and only for as long as
// such rows sit inside a window being aggregated.
const (
	resolvedKindExpr = `CASE WHEN r.kind = '' THEN COALESCE((SELECT j.kind FROM jobs j WHERE j.id = r.job_id), '` +
		unknownStatsKey + `') ELSE r.kind END`
	resolvedQueueExpr = `CASE WHEN r.queue = '' THEN COALESCE((SELECT j.queue FROM jobs j WHERE j.id = r.job_id), '` +
		unknownStatsKey + `') ELSE r.queue END`
	// resolvedJobStateExpr is the job state a run applied. A row this release
	// finalized carries it. A failed attempt that does not — one an older binary
	// wrote, or one SeedRun imported, which cannot know the state its attempt
	// applied — has whether it discarded its job recovered through the job: it did
	// when its job is discarded and this was the job's last attempt. A superseded
	// attempt applied nothing, and is not looked up.
	resolvedJobStateExpr = `CASE WHEN r.job_state IS NOT NULL THEN r.job_state ` +
		`WHEN NOT r.superseded AND r.outcome IN ('error', 'timeout') THEN ` +
		`(SELECT CASE WHEN j.state = 'discarded' AND j.attempt = r.attempt THEN 'discarded' END ` +
		`FROM jobs j WHERE j.id = r.job_id) END`
)

// runWindowSQL is the derived table every aggregate reads: one row per run
// finished in [from, to), with its kind and queue resolved, the flags the
// counters need precomputed, and what an error group needs of a failure — its
// finish, class, stored fingerprint, and message, the message read for an error
// or a timeout only.
//
// The window is a range of job_run_finishes' primary key — the finish log is
// what makes job_runs searchable by finish time — and each entry reaches its run
// by job_runs' primary key. An entry whose run retention has since deleted joins
// to nothing and drops out.
const runWindowSQL = `SELECT ` +
	resolvedKindExpr + ` AS kind, ` +
	resolvedQueueExpr + ` AS queue, ` +
	`r.id AS id, r.outcome AS outcome, ` +
	`CASE WHEN r.superseded THEN 1 ELSE 0 END AS sup, ` +
	resolvedJobStateExpr + ` AS job_state, ` +
	`r.duration_ms AS duration_ms, r.queue_wait_ms AS queue_wait_ms, r.cost_micros AS cost_micros, ` +
	`f.finished_at AS finished_at, r.error_class AS error_class, r.error_fingerprint AS error_fingerprint, ` +
	`CASE WHEN r.outcome IN ('error', 'timeout') THEN r.error_message END AS error_message ` +
	`FROM job_run_finishes f JOIN job_runs r ON r.id = f.run_id ` +
	`WHERE f.finished_at >= $1 AND f.finished_at < $2`

// filterSQL renders f as a WHERE over the derived table's resolved columns,
// binding its values on a.
func filterSQL(a *sqlArgs, f statsFilter) string {
	var conds []string
	if f.Kind != "" {
		conds = append(conds, `t.kind = `+a.bind(f.Kind))
	}
	if f.Queue != "" {
		conds = append(conds, `t.queue = `+a.bind(f.Queue))
	}
	if len(conds) == 0 {
		return ""
	}
	return ` WHERE ` + strings.Join(conds, " AND ")
}

// aggregateRuns is aggregateWindow's per-(kind, queue) half: the runs finished
// in [from, to) and the jobs inserted in it. The stats reads call it for the
// part of a window the rollups do not cover yet.
func aggregateRuns(ctx context.Context, db *gorm.DB, from, to time.Time, f statsFilter) (map[statsGroup]*runAgg, error) {
	win, err := aggregateWindow(ctx, db, from, to, f)
	if err != nil {
		return nil, err
	}
	return win.runs, nil
}

// windowAgg is one window's aggregates: per (kind, queue), its finished runs
// and inserted jobs; and per error group, its failures.
type windowAgg struct {
	runs   map[statsGroup]*runAgg
	groups map[errorGroupKey]*errorGroupAgg
}

// aggregateWindow aggregates the runs finished in [from, to) per (kind, queue),
// finding them through the job_run_finishes log, adds each group's jobs inserted
// in the window (countEnqueued), and groups the window's failures by kind and
// fingerprint. It is the one aggregate code path: the hourly rollup stores its
// result, and the stats and error-group reads aggregate the part of a window the
// rollups do not cover yet with it.
//
// A failure is an attempt whose outcome is error or timeout and that was not
// superseded, the stats' own rule, so a group never counts more failures than
// the kind's error and timeout counters. Its group is its resolved kind and its
// stored fingerprint, or, for a run written before fingerprints were stored, the
// one ErrorFingerprint computes from the run's class and message.
//
// It reads the window once and aggregates in Go. Each run in the window costs
// the database one primary-key probe of job_runs, and that probe is the whole
// cost of the read; computing the counters, both histograms, and the slowest run
// in SQL would take one pass of probes per statement, where streaming the rows
// takes one pass in all. The rows carry only what the aggregate needs, and Go
// buckets each duration with histBucket — exactly the bounds every stored
// histogram uses.
//
// Bounds are bound in UTC, the zone every job_runs timestamp is stamped in, so
// the comparison is right on SQLite, where it is textual. Both reads run on
// db's connection.
func aggregateWindow(ctx context.Context, db *gorm.DB, from, to time.Time, f statsFilter) (windowAgg, error) {
	out := windowAgg{runs: map[statsGroup]*runAgg{}, groups: map[errorGroupKey]*errorGroupAgg{}}
	if !from.Before(to) {
		return out, nil
	}
	ex, err := bridgeGORM(db)
	if err != nil {
		return out, fmt.Errorf("aggregate runs: %w", err)
	}
	// runWindowSQL's $1 and $2.
	a := sqlArgs{vals: []any{from.UTC(), to.UTC()}}
	where := filterSQL(&a, f)
	rows, err := ex.Query(ctx, `SELECT t.kind, t.queue, t.id, t.outcome, t.sup, t.job_state, `+
		`t.duration_ms, t.queue_wait_ms, t.cost_micros, t.finished_at, t.error_class, t.error_fingerprint, `+
		`t.error_message FROM (`+runWindowSQL+`) t`+where, a.vals...)
	if err != nil {
		return out, fmt.Errorf("aggregate runs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	var (
		kind, queue, id, outcome    string
		sup                         int64
		jobState                    *string
		duration, wait, cost        *int64
		finished                    any
		class, fingerprint, message *string
	)
	// One destination list for the whole window: built per row, the variadic
	// slice an interface's Scan takes escapes, an allocation for every run. Scan
	// sets each destination afresh, a nullable one to nil or a new value.
	dest := []any{
		&kind, &queue, &id, &outcome, &sup, &jobState, &duration, &wait, &cost,
		&finished, &class, &fingerprint, &message,
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return out, fmt.Errorf("aggregate runs: scan: %w", err)
		}
		g := statsGroup{Kind: kind, Queue: queue}
		a, ok := out.runs[g]
		if !ok {
			a = newRunAgg(kind, queue)
			out.runs[g] = a
		}
		a.observe(id, RunOutcome(outcome), sup != 0, jobState, duration, wait, cost)
		if sup == 0 && failedOutcome(RunOutcome(outcome)) {
			finishedAt, err := scannedTime(finished)
			if err != nil {
				return out, fmt.Errorf("aggregate runs: %w", err)
			}
			out.observeFailure(kind, id, finishedAt, class, fingerprint, message, jobState)
		}
	}
	if err := rows.Err(); err != nil {
		return out, fmt.Errorf("aggregate runs: %w", err)
	}
	counts, err := countEnqueued(ctx, ex, from, to, f)
	if err != nil {
		return out, err
	}
	for g, n := range counts {
		a, ok := out.runs[g]
		if !ok {
			a = newRunAgg(g.Kind, g.Queue)
			out.runs[g] = a
		}
		a.Enqueued += n
	}
	return out, nil
}

// scannedTime is a timestamp a raw read scanned into an any, in UTC. Both
// dialects' drivers hand back a time.Time there. A *time.Time destination
// instead has PostgreSQL's driver plan the conversion for every row, which over
// an hour of runs cost more than the rest of the read.
func scannedTime(v any) (time.Time, error) {
	t, ok := v.(time.Time)
	if !ok {
		return time.Time{}, fmt.Errorf("read a %T where a timestamp was expected", v)
	}
	return t.UTC(), nil
}

// observeFailure counts one failure into its error group: by the stored
// fingerprint, or by the one computed from its class and message when the run
// stores none.
func (w windowAgg) observeFailure(
	kind, id string, finishedAt time.Time, class, fingerprint, message, jobState *string,
) {
	var c, msg string
	if class != nil {
		c = *class
	}
	if message != nil {
		msg = *message
	}
	fp := ""
	if fingerprint != nil {
		fp = *fingerprint
	}
	if fp == "" {
		fp = ErrorFingerprint(kind, ErrorClass(c), msg)
	}
	key := errorGroupKey{Kind: kind, Fingerprint: fp}
	g, ok := w.groups[key]
	if !ok {
		g = newErrorGroupAgg(key)
		w.groups[key] = g
	}
	g.observe(runRef{At: finishedAt.UTC(), ID: id, exact: true}, c, msg, jobState != nil && *jobState == string(StateDiscarded))
}

// countEnqueued counts the jobs inserted in [from, to) per (kind, queue), by
// the insert time their ids carry: the jobs whose id is in [idFloor(from),
// idFloor(to)), one range of the jobs primary key. It counts by the id rather
// than created_at, which a fixed or simulated clock can stamp with another
// time, and counts soft-deleted jobs too — the insert happened. A job a host
// inserted with an id of its own counts in the hour its leading 48 bits name.
func countEnqueued(
	ctx context.Context, ex Executor, from, to time.Time, f statsFilter,
) (map[statsGroup]int64, error) {
	out := map[statsGroup]int64{}
	if !from.Before(to) {
		return out, nil
	}
	var a sqlArgs
	query := `SELECT kind, queue, count(*) FROM jobs WHERE id >= ` + a.bind(idFloor(from)) + ` AND id < ` + a.bind(idFloor(to))
	if f.Kind != "" {
		query += ` AND kind = ` + a.bind(f.Kind)
	}
	if f.Queue != "" {
		query += ` AND queue = ` + a.bind(f.Queue)
	}
	rows, err := ex.Query(ctx, query+` GROUP BY kind, queue`, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("count enqueued jobs: %w", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var (
			g statsGroup
			n int64
		)
		if err := rows.Scan(&g.Kind, &g.Queue, &n); err != nil {
			return nil, fmt.Errorf("count enqueued jobs: scan: %w", err)
		}
		out[g] = n
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("count enqueued jobs: %w", err)
	}
	return out, nil
}

// observe counts one finished run into a. A superseded run is counted only as
// superseded: its outcome was never applied to the job, so it is in no outcome
// counter and no duration or wait distribution. Durations are successful runs
// only.
//
// A run the lease sweep reclaimed is counted as the crash it was when it
// finished, whatever its row says now: outcome crashed, or a superseded row that
// carries a job state — a superseded finalize writes none, so only the sweep can
// have recorded it. The attempt may still finish after the reclaim, and its late,
// superseded finalize then records its real outcome, duration, and cost on the
// row; but it keeps the row's finished_at, job state, and queue wait. Counting
// by those keeps the run where the sweep put it — one crashed attempt, its wait,
// and either a retry (job state available) or a discard (discarded, when the
// crash spent the job's last attempt), and nothing else — so an hour rolled up
// before the late finalize equals the same hour aggregated after it.
func (a *runAgg) observe(
	id string, outcome RunOutcome, superseded bool, jobState *string, duration, wait, cost *int64,
) {
	if outcome == OutcomeCrashed || (superseded && jobState != nil) {
		outcome, superseded, duration, cost = OutcomeCrashed, false, nil, nil
	}
	if superseded {
		a.Superseded++
		return
	}
	a.Attempts++
	switch outcome {
	case OutcomeSuccess:
		a.Success++
	case OutcomeError:
		a.Error++
	case OutcomeTimeout:
		a.Timeout++
	case OutcomeSnooze:
		a.Snooze++
	case OutcomeCancelled:
		a.Cancelled++
	case OutcomeCrashed:
		a.Crashed++
	}
	if jobState != nil && *jobState == string(StateDiscarded) {
		a.Discarded++
	}
	if outcome == OutcomeSuccess && duration != nil {
		d := *duration
		if a.DurCount == 0 || d > a.DurMaxMs || (d == a.DurMaxMs && id > a.SlowestRunID) {
			a.SlowestRunID = id
		}
		a.DurCount++
		a.DurSumMs += d
		a.DurMaxMs = max(a.DurMaxMs, d)
		a.DurHist.observe(d)
	}
	if wait != nil {
		a.WaitCount++
		a.WaitSumMs += *wait
		a.WaitMaxMs = max(a.WaitMaxMs, *wait)
		a.WaitHist.observe(*wait)
	}
	if cost != nil {
		a.CostMicrosSum += *cost
	}
}

// statsGroup keys an aggregate by (kind, queue).
type statsGroup struct {
	Kind, Queue string
}

// hourRows renders one hour's aggregates as the rows the rollup stores: one per
// (kind, queue) group, one per-kind total, and the hour's total (see
// statsTotalKey), each with the percentile columns a direct-SQL trend chart reads.
// An hour with no aggregates — no finished run and no insert — renders as no
// rows: job_stats_progress, not a row, records that it was rolled.
func hourRows(bucket time.Time, aggs map[statsGroup]*runAgg, rolledAt time.Time) []jobStatsHourlyRow {
	if len(aggs) == 0 {
		return nil
	}
	out := make([]jobStatsHourlyRow, 0, len(aggs)*2+1)
	kinds := map[string]*runAgg{}
	total := newRunAgg(statsTotalKey, statsTotalKey)
	for g, a := range aggs {
		out = append(out, rowFromAgg(bucket, a, rolledAt))
		k, ok := kinds[g.Kind]
		if !ok {
			k = newRunAgg(g.Kind, statsTotalKey)
			kinds[g.Kind] = k
		}
		k.merge(a)
		total.merge(a)
	}
	for _, k := range kinds {
		out = append(out, rowFromAgg(bucket, k, rolledAt))
	}
	out = append(out, rowFromAgg(bucket, total, rolledAt))
	// Key order, so every writer of the hour inserts its rows in the same
	// sequence; the maps above iterate in a different order each time.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Queue < out[j].Queue
	})
	return out
}

// rowFromAgg renders one aggregate as a stored row.
func rowFromAgg(bucket time.Time, a *runAgg, rolledAt time.Time) jobStatsHourlyRow {
	row := jobStatsHourlyRow{
		BucketStartUnix: bucket.Unix(),
		Kind:            a.Kind,
		Queue:           a.Queue,
		Attempts:        a.Attempts,
		Success:         a.Success,
		Error:           a.Error,
		Timeout:         a.Timeout,
		Snooze:          a.Snooze,
		Cancelled:       a.Cancelled,
		Crashed:         a.Crashed,
		Superseded:      a.Superseded,
		Discarded:       a.Discarded,
		Enqueued:        a.Enqueued,
		DurCount:        a.DurCount,
		DurSumMs:        a.DurSumMs,
		DurMaxMs:        a.DurMaxMs,
		DurP50Ms:        a.DurHist.quantile(0.50, a.DurMaxMs),
		DurP95Ms:        a.DurHist.quantile(0.95, a.DurMaxMs),
		DurP99Ms:        a.DurHist.quantile(0.99, a.DurMaxMs),
		DurHist:         a.DurHist.marshal(),
		WaitCount:       a.WaitCount,
		WaitSumMs:       a.WaitSumMs,
		WaitMaxMs:       a.WaitMaxMs,
		WaitP95Ms:       a.WaitHist.quantile(0.95, a.WaitMaxMs),
		WaitHist:        a.WaitHist.marshal(),
		CostMicrosSum:   a.CostMicrosSum,
		HistVersion:     histVersion,
		RolledAt:        rolledAt.UTC(),
	}
	if a.SlowestRunID != "" {
		id := a.SlowestRunID
		row.SlowestRunID = &id
	}
	return row
}

// errRollupWouldShrink is returned by a guarded rollupHour when the recompute
// counts fewer runs, or fewer enqueued jobs, than the rollup already stores for
// the hour — the signature of raw history retention (or a host) has deleted
// since the hour was rolled.
var errRollupWouldShrink = errors.New("recompute counts fewer than the stored rollup")

// rollupHour recomputes one closed hour and replaces its rollup rows, in one
// transaction: delete the hour, then upsert what the recompute produced. The
// delete is what gives replace semantics — a group the recompute no longer
// produces (re-resolved to another kind, say) disappears rather than lingering —
// and the upsert is what makes a second scheduler racing the first on the same
// hour harmless: both compute the same rows, and whichever commits second
// overwrites the first with identical values.
//
// guard refuses a recompute that would count fewer runs or fewer enqueued jobs
// than the stored rows, returning errRollupWouldShrink and leaving the hour
// untouched. RebuildStats
// sets it, and so does the re-roll after a backfill; the rollup activity, which
// rolls hours no rollup has covered yet, does not need it.
//
// step extends the covered range across the hour, in the same transaction, when
// the hour is one the range has not reached; a zero step leaves the range alone.
// Either way the transaction bumps job_stats_progress's version, which is what
// tells every process's Baselines memo that a rolled hour changed.
//
// An hour with no runs and no inserts writes no rows; it is still recorded as
// rolled, by the step.
//
// The hour's error groups are part of the hour: replaced in the same
// transaction, after its stats rows, so the two tables always hold the same
// hours.
//
// The recompute reads on db's connection; the transaction is one GORM begins on
// db (gormTx), or a savepoint inside db's own. It reports the number of (kind,
// queue) groups written.
func rollupHour(
	ctx context.Context, db *gorm.DB, hour, rolledAt time.Time, guard bool, step coverageStep,
) (int, error) {
	win, err := aggregateWindow(ctx, db, hour, hour.Add(time.Hour), statsFilter{})
	if err != nil {
		return 0, err
	}
	rows := hourRows(hour, win.runs, rolledAt)
	groups := errorGroupHourRows(hour, win.groups, rolledAt)
	err = gormTx(ctx, db, func(ex Executor) error {
		if err := lockStatsHour(ctx, ex, hour); err != nil {
			return err
		}
		if guard {
			if err := refuseShrink(ctx, ex, hour, win.runs); err != nil {
				return err
			}
		}
		if _, err := ex.Exec(ctx, `DELETE FROM job_stats_hourly WHERE bucket_start_unix = $1`, hour.Unix()); err != nil {
			return fmt.Errorf("clear hour: %w", err)
		}
		if err := statsHourlyTable.upsert(ctx, ex, len(rows), statsHourlyArgs(rows)); err != nil {
			return fmt.Errorf("write hour: %w", err)
		}
		if _, err := ex.Exec(ctx, `DELETE FROM job_error_groups_hourly WHERE bucket_start_unix = $1`, hour.Unix()); err != nil {
			return fmt.Errorf("clear hour's error groups: %w", err)
		}
		if err := errorGroupHourlyTable.upsert(ctx, ex, len(groups), errorGroupHourlyArgs(groups)); err != nil {
			return fmt.Errorf("write hour's error groups: %w", err)
		}
		return applyCoverageStep(ctx, ex, step, rolledAt)
	})
	if err != nil {
		return 0, fmt.Errorf("roll up hour %s: %w", hour.UTC().Format(time.RFC3339), err)
	}
	return len(win.runs), nil
}

// rollupTable is one of the hourly rollup tables, with the columns an upsert
// of a rolled hour's rows names: the primary key, which is the conflict target,
// then every column the upsert overwrites when the key is stored already.
// TestRollupUpsertColumns holds both lists to the migrated table, so a column
// added to the table and the row but not to the upsert fails it.
type rollupTable struct {
	name    string
	key     []string
	updated []string
}

// The two hourly rollup tables. Every column outside the key is overwritten,
// enqueued included: its column default exists only for the release that added
// it to populated tables, and the upsert always writes it.
//
//nolint:gochecknoglobals // fixed column lists
var (
	statsHourlyTable = rollupTable{
		name: "job_stats_hourly",
		key:  []string{"bucket_start_unix", "kind", "queue"},
		updated: []string{
			"attempts", "success", "error", "timeout", "snooze", "cancelled", "crashed", "superseded", "discarded",
			"enqueued", "dur_count", "dur_sum_ms", "dur_max_ms", "dur_p50_ms", "dur_p95_ms", "dur_p99_ms", "dur_hist",
			"slowest_run_id", "wait_count", "wait_sum_ms", "wait_max_ms", "wait_p95_ms", "wait_hist",
			"cost_micros_sum", "hist_version", "rolled_at",
		},
	}
	errorGroupHourlyTable = rollupTable{
		name: "job_error_groups_hourly",
		key:  []string{"bucket_start_unix", "kind", "fingerprint"},
		updated: []string{
			"error_class", "failures", "discarded", "first_run_id", "last_run_id", "sample_message", "rolled_at",
		},
	}
)

// upsertSQL returns the statement that writes rows rows of t, each binding its
// key then its updated columns, in that order, numbered $1 onward row after
// row:
//
//	INSERT INTO t (key…, updated…) VALUES ($1, …), …
//	ON CONFLICT (key…) DO UPDATE SET c = excluded.c, …
func (t rollupTable) upsertSQL(rows int) string {
	var b strings.Builder
	b.WriteString(`INSERT INTO ` + t.name + ` (`)
	b.WriteString(strings.Join(t.key, ", "))
	for _, c := range t.updated {
		b.WriteString(", " + c)
	}
	b.WriteString(`) VALUES `)
	writeValueRows(&b, rows, len(t.key)+len(t.updated))
	b.WriteString(` ON CONFLICT (` + strings.Join(t.key, ", ") + `) DO UPDATE SET `)
	for i, c := range t.updated {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(c + " = excluded." + c)
	}
	return b.String()
}

// upsert writes rows rows of t on ex, as one statement, binding args: nothing
// when rows is zero.
func (t rollupTable) upsert(ctx context.Context, ex Executor, rows int, args []any) error {
	if rows == 0 {
		return nil
	}
	_, err := ex.Exec(ctx, t.upsertSQL(rows), args...)
	return err
}

// statsHourlyArgs binds rows in statsHourlyTable's column order. JSON travels as
// text, which PostgreSQL parses as jsonb and SQLite stores as written.
func statsHourlyArgs(rows []jobStatsHourlyRow) []any {
	args := make([]any, 0, len(rows)*(len(statsHourlyTable.key)+len(statsHourlyTable.updated)))
	for i := range rows {
		r := &rows[i]
		args = append(args, r.BucketStartUnix, r.Kind, r.Queue,
			r.Attempts, r.Success, r.Error, r.Timeout, r.Snooze, r.Cancelled, r.Crashed, r.Superseded, r.Discarded,
			r.Enqueued, r.DurCount, r.DurSumMs, r.DurMaxMs, r.DurP50Ms, r.DurP95Ms, r.DurP99Ms, jsonOrNull(r.DurHist),
			stringOrNull(r.SlowestRunID), r.WaitCount, r.WaitSumMs, r.WaitMaxMs, r.WaitP95Ms, jsonOrNull(r.WaitHist),
			r.CostMicrosSum, r.HistVersion, r.RolledAt)
	}
	return args
}

// errorGroupHourlyArgs binds rows in errorGroupHourlyTable's column order.
func errorGroupHourlyArgs(rows []jobErrorGroupHourlyRow) []any {
	args := make([]any, 0, len(rows)*(len(errorGroupHourlyTable.key)+len(errorGroupHourlyTable.updated)))
	for i := range rows {
		r := &rows[i]
		args = append(args, r.BucketStartUnix, r.Kind, r.Fingerprint,
			r.ErrorClass, r.Failures, r.Discarded, stringOrNull(r.FirstRunID), stringOrNull(r.LastRunID),
			r.SampleMessage, r.RolledAt)
	}
	return args
}

// stringOrNull binds an optional text or id column: its value, or NULL.
func stringOrNull(s *string) any {
	if s == nil {
		return nil
	}
	return *s
}

// statsLockClass is the first key of the advisory lock that serializes writers
// of one rollup hour on PostgreSQL: "flyw" as an int32, a namespace no host
// lock is likely to share. The second key is the hour.
const statsLockClass = 0x666c7977

// lockStatsHour serializes, on PostgreSQL, every transaction replacing the same
// hour: a transaction-scoped advisory lock keyed on it, taken on ex, the
// replacing transaction, and released at its commit.
//
// Without it two replaces of one hour — a duplicate Scheduler, or RebuildStats
// overlapping the rollup — delete and re-insert the same keys concurrently, and
// each can end up waiting on a key the other inserted: a deadlock PostgreSQL
// breaks by failing one of them. Serialized, the second replace simply runs after
// the first and writes the same rows. SQLite needs no lock: it has one writer.
func lockStatsHour(ctx context.Context, ex Executor, hour time.Time) error {
	if dialectOf(ex) != DialectPostgres {
		return nil
	}
	if _, err := ex.Exec(ctx, `SELECT pg_advisory_xact_lock($1, $2)`,
		statsLockClass, int32(hour.Unix()/3600)); err != nil { //nolint:gosec // hours since 1970 fit an int32 until the year 246,000
		return fmt.Errorf("lock hour: %w", err)
	}
	return nil
}

// refuseShrink compares a recompute's run count and enqueue count for hour
// against what the stored hour-total row counts, on ex inside the replacing
// transaction, and refuses when either is fewer.
func refuseShrink(ctx context.Context, ex Executor, hour time.Time, aggs map[statsGroup]*runAgg) error {
	var storedRuns, storedEnqueued int64
	if err := ex.QueryRow(ctx, `SELECT CAST(COALESCE(SUM(attempts + superseded), 0) AS BIGINT) AS runs, `+
		`CAST(COALESCE(SUM(enqueued), 0) AS BIGINT) AS enqueued FROM job_stats_hourly `+
		`WHERE bucket_start_unix = $1 AND kind = $2 AND queue = $3`, hour.Unix(), statsTotalKey, statsTotalKey).
		Scan(&storedRuns, &storedEnqueued); err != nil {
		return fmt.Errorf("read stored hour: %w", err)
	}
	var runs, enqueued int64
	for _, a := range aggs {
		runs += a.Attempts + a.Superseded
		enqueued += a.Enqueued
	}
	if runs < storedRuns {
		return fmt.Errorf("%w: runs (%d stored, %d recomputed)", errRollupWouldShrink, storedRuns, runs)
	}
	if enqueued < storedEnqueued {
		return fmt.Errorf("%w: enqueued jobs (%d stored, %d recomputed)", errRollupWouldShrink, storedEnqueued, enqueued)
	}
	return nil
}

// floorHour truncates t to the start of its UTC hour.
func floorHour(t time.Time) time.Time {
	return t.UTC().Truncate(time.Hour)
}

// ceilHour rounds t up to the start of the next UTC hour, or returns it when it
// starts one.
func ceilHour(t time.Time) time.Time {
	h := floorHour(t)
	if h.Before(t.UTC()) {
		return h.Add(time.Hour)
	}
	return h
}

// prevFinishedAt returns the latest finish in [lo, hi), or ok false when there
// is none: nextFinishedAt's mirror, one descending probe of job_run_finishes'
// primary key.
func prevFinishedAt(ctx context.Context, ex Executor, lo, hi time.Time) (time.Time, bool, error) {
	var at time.Time
	err := ex.QueryRow(ctx, `SELECT finished_at FROM job_run_finishes WHERE finished_at >= $1 AND finished_at < $2 `+
		`ORDER BY finished_at DESC LIMIT 1`, lo.UTC(), hi.UTC()).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("probe previous finished run: %w", err)
	}
	return at.UTC(), true, nil
}

// nextActivityAt returns the earliest activity at or after from: the earlier of
// the next finish (nextFinishedAt) and the insert time of the next job inserted
// in [from, hi), or ok false when there is neither. It is how the rollup walk
// and the raw-span trim skip a quiet stretch, now that an hour holding only
// inserts has rows to roll: one more ordered probe, of the jobs primary key. A
// next id whose time idTime cannot read returns from itself, so a walk rolls the
// hour it is at and advances an hour at a time. Both probes run on db's
// connection.
func nextActivityAt(ctx context.Context, db *gorm.DB, from, hi time.Time) (time.Time, bool, error) {
	ex, err := bridgeGORM(db)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("probe next activity: %w", err)
	}
	next, found, err := nextFinishedAt(ctx, ex, from)
	if err != nil {
		return time.Time{}, false, err
	}
	bound := hi
	if found && next.Before(bound) {
		bound = next
	}
	ids, err := probeJobIDs(ctx, ex, from, bound, "id")
	if err != nil {
		return time.Time{}, false, err
	}
	if len(ids) == 0 {
		return next, found, nil
	}
	at, ok := idTime(ids[0])
	if !ok {
		return from.UTC(), true, nil
	}
	return at, true, nil
}

// prevActivityAt is nextActivityAt's mirror: the later of the latest finish in
// [lo, hi) and the insert time of the last job inserted in it, or ok false when
// there is neither. A last id whose time idTime cannot read returns an instant
// of the hour just below hi.
func prevActivityAt(ctx context.Context, db *gorm.DB, lo, hi time.Time) (time.Time, bool, error) {
	ex, err := bridgeGORM(db)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("probe previous activity: %w", err)
	}
	prev, found, err := prevFinishedAt(ctx, ex, lo, hi)
	if err != nil {
		return time.Time{}, false, err
	}
	floor := lo
	if found && prev.After(floor) {
		floor = prev
	}
	ids, err := probeJobIDs(ctx, ex, floor, hi, "id DESC")
	if err != nil {
		return time.Time{}, false, err
	}
	if len(ids) == 0 {
		return prev, found, nil
	}
	at, ok := idTime(ids[0])
	if !ok {
		return hi.UTC().Add(-time.Hour), true, nil
	}
	return at, true, nil
}

// probeJobIDs reads at most one id of a job inserted in [from, to), in order, by
// the ids' range (see countEnqueued) — one ordered probe of the jobs primary key,
// soft-deleted jobs included.
func probeJobIDs(ctx context.Context, ex Executor, from, to time.Time, order string) ([]string, error) {
	if !from.Before(to) {
		return nil, nil
	}
	ids, err := queryStrings(ctx, ex, `SELECT id FROM jobs WHERE id >= $1 AND id < $2 ORDER BY `+order+` LIMIT 1`,
		idFloor(from), idFloor(to))
	if err != nil {
		return nil, fmt.Errorf("probe inserted jobs: %w", err)
	}
	return ids, nil
}

// nextFinishedAt returns the earliest finish at or after from, or ok false when
// no run has finished since. It is one ordered probe of job_run_finishes' primary
// key — an ordered read of the typed column rather than MIN(), which SQLite
// returns as text — and it is how the rollup skips a quiet stretch in one step
// instead of visiting every empty hour.
func nextFinishedAt(ctx context.Context, ex Executor, from time.Time) (time.Time, bool, error) {
	var at time.Time
	err := ex.QueryRow(ctx, `SELECT finished_at FROM job_run_finishes WHERE finished_at >= $1 `+
		`ORDER BY finished_at LIMIT 1`, from.UTC()).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("probe next finished run: %w", err)
	}
	return at.UTC(), true, nil
}

// rollupConfig is one rollup pass's parameters, resolved from SchedulerConfig.
type rollupConfig struct {
	grace     time.Duration
	maxHours  int
	retention time.Duration
}

// RollupResult reports what one stats rollup pass did.
type RollupResult struct {
	// Hours is the closed hours rolled up with runs or inserts in them. Empty
	// hours, skipped in one probe per quiet stretch, are not counted.
	Hours int `json:"hours"`
	// Rolled lists the start of each hour written, in hour order.
	Rolled []time.Time `json:"rolled"`
	// RolledFrom and Watermark bound the hours the rollups cover after the pass:
	// every hour in [RolledFrom, Watermark) is rolled up.
	RolledFrom time.Time `json:"rolled_from"`
	Watermark  time.Time `json:"watermark"`
	// CaughtUp is true when the pass reached the last closed hour and the
	// covered range reaches back to the retention; false when it stopped on its
	// per-pass ceiling with hours still to roll.
	CaughtUp bool `json:"caught_up"`
	// Pruned is the rollup rows — stats and error groups — deleted for being
	// older than the retention.
	Pruned int64 `json:"pruned"`
}

// rollupPass rolls up closed hours into job_stats_hourly and
// job_error_groups_hourly, at most cfg.maxHours of them, extending the covered
// range recorded in job_stats_progress, then prunes both tables' rows older than
// the retention.
//
// An hour is closed once its end plus the grace is in the past. The pass first
// raises the range to the retention boundary (now minus cfg.retention), creating
// it there on the first pass. It then works forward from the range's upper edge
// to the last closed hour — the new hours dashboards want first — and, with
// whatever budget is left, backward from the range's lower edge toward the
// retention boundary, which matters only when the range starts above it (a
// RebuildStats created it, or the retention grew). So enabling the rollup on a
// long-lived database backfills its history a bounded pass at a time, and a
// stretch with no runs costs one indexed probe, however long.
func rollupPass(ctx context.Context, db *gorm.DB, now time.Time, cfg rollupConfig) (RollupResult, error) {
	var res RollupResult
	closedBefore := floorHour(now.Add(-cfg.grace))
	earliest := floorHour(now.Add(-cfg.retention))
	if closedBefore.Before(earliest) {
		earliest = closedBefore
	}

	p, err := advanceStatsFloor(ctx, db, earliest, now)
	if err != nil {
		return res, err
	}
	fwd, err := rollForward(ctx, db, p.To, closedBefore, now, false, cfg.maxHours)
	if err != nil {
		return res, fmt.Errorf("stats rollup: %w", err)
	}
	back := rollWalk{done: true}
	if left := cfg.maxHours - len(fwd.rolled); fwd.done && left > 0 {
		if back, err = rollBackward(ctx, db, earliest, p.From, now, false, left); err != nil {
			return res, fmt.Errorf("stats rollup: %w", err)
		}
	} else if earliest.Before(p.From) {
		back.done = false
	}
	for i := len(back.rolled) - 1; i >= 0; i-- {
		res.Rolled = append(res.Rolled, back.rolled[i])
	}
	res.Rolled = append(res.Rolled, fwd.rolled...)
	res.Hours = len(res.Rolled)
	res.CaughtUp = fwd.done && back.done

	if p, _, err = readStatsProgress(ctx, db); err != nil {
		return res, err
	}
	res.RolledFrom, res.Watermark = p.From, p.To

	// Prune by primary-key range: the hours below the retention boundary, which
	// the range was raised past above, in both tables, one statement each.
	ex, err := bridgeGORM(db)
	if err != nil {
		return res, fmt.Errorf("prune stats rollups: %w", err)
	}
	for _, table := range []rollupTable{statsHourlyTable, errorGroupHourlyTable} {
		n, err := ex.Exec(ctx, `DELETE FROM `+table.name+` WHERE bucket_start_unix < $1`, earliest.Unix())
		if err != nil {
			return res, fmt.Errorf("prune stats rollups: %w", err)
		}
		res.Pruned += n
	}
	return res, nil
}

// RebuildOpts scopes a RebuildStats call. From and To are required; Force is off
// by default.
type RebuildOpts struct {
	// From and To bound the hours rebuilt: every UTC hour that starts in
	// [From, To), with From floored to its hour. To is clamped to the last closed
	// hour — the open hour and the grace window belong to the rollup activity.
	From, To time.Time
	// Grace is the closing grace the clamp uses. Zero selects the rollup's
	// default (5m); pass the Scheduler's StatsRollupGrace when it differs.
	Grace time.Duration
	// Force rebuilds an hour even when the recompute counts fewer runs, or fewer
	// enqueued jobs, than the stored rollup. Without it such an hour stops the
	// rebuild: fewer raw runs or jobs than were rolled up means retention (or a
	// host) has deleted some since, and the recompute would replace a complete
	// rollup with a partial one. Set it only to repair a rollup you know is wrong.
	Force bool
}

// RebuildResult reports what a RebuildStats call did.
type RebuildResult struct {
	// From and To are the hour range requested, after flooring and clamping.
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
	// Hours is the number of hours recomputed — the requested range's, and any
	// with runs or inserts in a gap rolled to keep the covered range contiguous;
	// Groups the (kind, queue) rollup rows written across them.
	Hours  int `json:"hours"`
	Groups int `json:"groups"`
	// RolledFrom and RolledThrough bound the hours the rollups cover after the
	// rebuild — the range Stats serves from them.
	RolledFrom    time.Time `json:"rolled_from"`
	RolledThrough time.Time `json:"rolled_through"`
}

// RebuildStats recomputes the hourly rollups for a range of closed hours from
// the raw job_runs, replacing whatever the rollup stored. It is the repair for
// runs that landed in an hour after the rollup closed it — clock skew beyond the
// grace, a SeedRun import of history — and the fast way to roll up a range
// without waiting out the rollup activity's per-pass ceiling.
//
// Each hour is replaced in its own transaction, exactly as the rollup activity
// replaces it, so a rebuild and a running rollup can overlap safely, and a
// cancelled rebuild leaves every hour it finished rebuilt.
//
// # The covered range
//
// The rollups serve exactly the hours job_stats_progress records as covered,
// and that range never has a gap. A rebuild extends it: hours past its upper
// edge are rebuilt oldest first, each extending the range up as it commits, and
// hours below its lower edge newest first, extending it down. When the requested
// range does not touch the covered one, the hours between are rolled too — only
// those with runs cost a recompute; an empty stretch is one probe — so a
// rebuild of recent hours while the rollup is still catching up on older ones
// rolls everything in between rather than leaving it uncounted. On a database
// no rollup has run on, the rebuilt range becomes the covered range; a rollup
// enabled later extends it both ways.
//
// It sees the runs the finish log holds. Runs an older release finalized —
// before an upgrade, or during a rolling deploy — are visible once
// BackfillRunFinishes has written their entries; the rollup activity does that
// on its own, `flywheel stats rebuild` runs it first, and the backfill re-rolls
// any covered hour it adds runs to, so the order of the two does not matter.
//
// Without Force it refuses to shrink an hour: when the recompute counts fewer
// runs, or fewer enqueued jobs, than the stored rollup, the rebuild stops at
// that hour with an error wrapping ErrValidation, leaving it and every hour not
// yet reached as they were. Raw history is what retention prunes; the rollup is
// what outlives it. An hour rolled before the rollup counted inserts stores
// zero enqueued jobs, so a rebuild fills it in.
func RebuildStats(ctx context.Context, db *gorm.DB, opts RebuildOpts) (RebuildResult, error) {
	if db == nil {
		return RebuildResult{}, fmt.Errorf("flywheel: RebuildStats: db is nil")
	}
	if opts.From.IsZero() || opts.To.IsZero() {
		return RebuildResult{}, newValidationError("rebuild range", "requires both From and To")
	}
	now := models.ClockFrom(ctx).Now(ctx)
	grace := opts.Grace
	if grace <= 0 {
		grace = defaultStatsRollupGrace
	}
	from := floorHour(opts.From)
	to := opts.To.UTC()
	if closed := floorHour(now.Add(-grace)); to.After(closed) {
		to = closed
	}
	res := RebuildResult{From: from, To: to}
	if end := ceilHour(to); from.Before(end) {
		if err := rebuildRange(ctx, db, from, end, now, !opts.Force, &res); err != nil {
			if errors.Is(err, errRollupWouldShrink) {
				return res, fmt.Errorf("flywheel: RebuildStats: %w", &ValidationError{
					Field: "rebuild range",
					Message: fmt.Sprintf("%v; its raw runs or jobs were deleted after it was rolled up "+
						"(set Force to rebuild it anyway)", err),
				})
			}
			return res, fmt.Errorf("flywheel: RebuildStats: %w", err)
		}
	}
	p, _, err := readStatsProgress(ctx, db)
	if err != nil {
		return res, fmt.Errorf("flywheel: RebuildStats: %w", err)
	}
	res.RolledFrom, res.RolledThrough = p.From, p.To
	return res, nil
}

// rebuildRange rebuilds every hour in [from, end) relative to the covered
// range: the hours inside it in place, then the hours above it — after rolling
// any gap below them — oldest first, then the hours below it — after any gap
// above them — newest first, so every hour that extends the range is adjacent to
// it when it commits.
func rebuildRange(
	ctx context.Context, db *gorm.DB, from, end, now time.Time, guard bool, res *RebuildResult,
) error {
	if err := ensureStatsProgress(ctx, db, from, now); err != nil {
		return err
	}
	p, _, err := readStatsProgress(ctx, db)
	if err != nil {
		return err
	}
	rebuild := func(hour time.Time, step coverageStep) error {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("cancelled after %d hours: %w", res.Hours, err)
		}
		n, err := rollupHour(ctx, db, hour, now, guard, step)
		if err != nil {
			return err
		}
		res.Hours++
		res.Groups += n
		return nil
	}
	walked := func(w rollWalk) {
		res.Hours += len(w.rolled)
		res.Groups += w.groups
	}

	for hour := maxTime(from, p.From); hour.Before(minTime(end, p.To)); hour = hour.Add(time.Hour) {
		if err := rebuild(hour, coverageStep{}); err != nil {
			return err
		}
	}
	if p.To.Before(end) {
		start := maxTime(from, p.To)
		gap, err := rollForward(ctx, db, p.To, start, now, guard, 0)
		walked(gap)
		if err != nil {
			return err
		}
		for hour := start; hour.Before(end); hour = hour.Add(time.Hour) {
			if err := rebuild(hour, stepUp(hour, hour.Add(time.Hour))); err != nil {
				return err
			}
		}
	}
	if from.Before(p.From) {
		top := minTime(end, p.From)
		gap, err := rollBackward(ctx, db, top, p.From, now, guard, 0)
		walked(gap)
		if err != nil {
			return err
		}
		for hour := top.Add(-time.Hour); !hour.Before(from); hour = hour.Add(-time.Hour) {
			if err := rebuild(hour, stepDown(hour, hour.Add(time.Hour))); err != nil {
				return err
			}
		}
	}
	return nil
}

// minTime and maxTime are min and max for times.
func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// backfillBatchSize is the number of job_runs rows BackfillRunFinishes examines
// per statement.
const backfillBatchSize = 1000

// unloggedLegacyRunPredicate selects, over job_runs r, the finished runs an
// older binary wrote that have no finish-log entry yet. An older binary leaves
// kind at its column default and writes no entry; this release stamps every
// run's kind. A run SeedRun imported against a job that no longer exists also
// has an empty kind, but SeedRun logs its finish, so the entry check excludes
// it.
const unloggedLegacyRunPredicate = `r.kind = '' AND r.finished_at IS NOT NULL AND NOT EXISTS ` +
	`(SELECT 1 FROM job_run_finishes f WHERE f.finished_at = r.finished_at AND f.run_id = r.id)`

// BackfillRunFinishes writes the job_run_finishes entry of every finished run
// that lacks one, and reports how many it wrote. It exists for the upgrade: a run
// finalized by a release older than the finish log has no entry, so the stats
// reads — which find runs through the log — cannot see it until this writes one.
//
// The stats rollup runs it on its own: on a Scheduler's first pass, and once
// more ten minutes later, which covers the runs an older binary still finalizes
// while a rolling deploy overlaps the two; `flywheel stats rebuild` runs it
// before rebuilding. A host calls it directly to make older runs visible without
// running the rollup at all.
//
// It first asks whether there is anything to do — one statement that reads
// job_runs once and stops at the first unlogged run — and returns at once when
// there is not, which after the upgrade is always. When there is, it walks
// job_runs in primary-key batches and logs exactly the unlogged runs each batch
// holds. On SQLite it first re-stamps legacy timestamps in UTC
// (NormalizeRunTimestamps), so every entry is written in the zone the log is
// compared in. It is idempotent.
//
// A backfilled run whose hour the rollups already cover — an older binary
// finalized it after the rollup closed its hour — is counted by re-rolling that
// hour, guarded like a RebuildStats: an hour whose recompute would count fewer
// runs than its stored rollup is left as it was.
func BackfillRunFinishes(ctx context.Context, db *gorm.DB) (int64, error) {
	if db == nil {
		return 0, fmt.Errorf("flywheel: BackfillRunFinishes: db is nil")
	}
	if _, err := NormalizeRunTimestamps(ctx, db); err != nil {
		return 0, fmt.Errorf("flywheel: BackfillRunFinishes: %w", err)
	}
	ex, err := bridgeGORM(db)
	if err != nil {
		return 0, fmt.Errorf("flywheel: BackfillRunFinishes: %w", err)
	}
	var probe string
	err = ex.QueryRow(ctx, `SELECT r.id FROM job_runs r WHERE `+unloggedLegacyRunPredicate+` LIMIT 1`).Scan(&probe)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("flywheel: BackfillRunFinishes: probe: %w", err)
	}
	written, hours, err := backfillWalk(ctx, db)
	if err != nil {
		return written, fmt.Errorf("flywheel: BackfillRunFinishes: %w", err)
	}
	if err := rerollCoveredHours(ctx, db, hours); err != nil {
		return written, fmt.Errorf("flywheel: BackfillRunFinishes: %w", err)
	}
	return written, nil
}

// backfillWalk logs every unlogged legacy run, one primary-key batch of job_runs
// at a time, and returns how many entries it wrote and the hours they fell in.
// A batch's unlogged runs are read, then exactly those are logged, so the hours
// returned are the hours of the entries written: a run an older binary
// finalizes between the read and the write is not logged now, and the next
// backfill finds it. Every statement runs on db's connection, each committed on
// its own unless db is a transaction.
func backfillWalk(ctx context.Context, db *gorm.DB) (int64, map[int64]struct{}, error) {
	var (
		written int64
		cursor  string
	)
	hours := map[int64]struct{}{}
	ex, err := bridgeGORM(db)
	if err != nil {
		return written, hours, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return written, hours, fmt.Errorf("cancelled after %d entries: %w", written, err)
		}
		var a sqlArgs
		query := `SELECT id FROM job_runs`
		if cursor != "" {
			query += ` WHERE id > ` + a.bind(cursor)
		}
		ids, err := queryStrings(ctx, ex, query+` ORDER BY id LIMIT `+strconv.Itoa(backfillBatchSize), a.vals...)
		if err != nil {
			return written, hours, fmt.Errorf("read batch: %w", err)
		}
		if len(ids) == 0 {
			return written, hours, nil
		}
		logged, err := unloggedRunsIn(ctx, ex, ids[0], ids[len(ids)-1], hours)
		if err != nil {
			return written, hours, fmt.Errorf("read unlogged runs: %w", err)
		}
		if len(logged) > 0 {
			var in sqlArgs
			n, err := ex.Exec(ctx, fmt.Sprintf(finishLogInsert, "job_runs", " AND id IN "+in.bindList(logged)), in.vals...)
			if err != nil {
				return written, hours, fmt.Errorf("write batch: %w", err)
			}
			written += n
		}
		cursor = ids[len(ids)-1]
	}
}

// unloggedRunsIn returns the ids of the unlogged legacy runs whose ids are in
// [first, last], and adds the hour each finished in to hours.
func unloggedRunsIn(ctx context.Context, ex Executor, first, last string, hours map[int64]struct{}) ([]string, error) {
	rows, err := ex.Query(ctx, `SELECT r.id, r.finished_at FROM job_runs r WHERE r.id >= $1 AND r.id <= $2 AND `+
		unloggedLegacyRunPredicate, first, last)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		ids      []string
		id       string
		finished time.Time
	)
	dest := []any{&id, &finished} // one list for every row (see queryStrings)
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, err
		}
		ids = append(ids, id)
		hours[floorHour(finished).Unix()] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return ids, rows.Close()
}

// rerollCoveredHours re-rolls each hour in hours that the rollups already
// cover, oldest first, so the runs a backfill just logged are counted. An hour
// whose recompute would shrink its stored rollup — retention pruned some of its
// runs after it was rolled — keeps its rollup: it counted more than a recompute
// can.
func rerollCoveredHours(ctx context.Context, db *gorm.DB, hours map[int64]struct{}) error {
	if len(hours) == 0 {
		return nil
	}
	p, ok, err := readStatsProgress(ctx, db)
	if err != nil || !ok || !p.covered() {
		return err
	}
	sorted := make([]int64, 0, len(hours))
	for h := range hours {
		sorted = append(sorted, h)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	now := models.ClockFrom(ctx).Now(ctx)
	for _, sec := range sorted {
		hour := unixHour(sec)
		if !p.covers(hour) {
			continue
		}
		if _, err := rollupHour(ctx, db, hour, now, true, coverageStep{}); err != nil &&
			!errors.Is(err, errRollupWouldShrink) {
			return err
		}
	}
	return nil
}

// normalizeBatchSize is the number of job_runs rows NormalizeRunTimestamps
// re-stamps per transaction.
const normalizeBatchSize = 500

// nonUTCRunPredicate selects the job_runs rows whose stored text carries a zone
// other than UTC. SQLite stores a timestamp as the driver formatted it, and the
// runtime's driver writes UTC as a trailing +00:00, so any other suffix is a row
// written before job_runs timestamps were stamped in UTC.
const nonUTCRunPredicate = `(substr(started_at, -6) <> '+00:00' OR substr(created_at, -6) <> '+00:00' ` +
	`OR (finished_at IS NOT NULL AND substr(finished_at, -6) <> '+00:00'))`

// NormalizeRunTimestamps re-stamps, in UTC, any job_runs timestamps SQLite holds
// in another zone, and reports how many rows it changed. On PostgreSQL it does
// nothing and returns zero: timestamptz has no stored zone to normalize.
//
// It exists for SQLite databases written before this release, which stamped
// job_runs in the clock's local zone. SQLite compares timestamps as text, so a
// window over a mix of zones — or over one zone across a DST change, whose offset
// flips — selects the wrong rows. The stats rollup calls it once per Scheduler
// before its first pass, so an upgrade needs no manual step; it is exported for a
// host that reads job_runs windows without running the rollup.
//
// It walks the table in primary-key batches, each its own transaction, parsing
// and re-formatting in Go: SQLite's own datetime functions would drop the
// fractional seconds. Each column is rewritten only while it still holds a
// non-UTC value, so a finalize that stamps a fresh UTC finished_at between the
// read and the write is never overwritten. It is idempotent: once a database is
// normalized, a re-run reads the table once and changes nothing.
func NormalizeRunTimestamps(ctx context.Context, db *gorm.DB) (int64, error) {
	if db == nil {
		return 0, fmt.Errorf("flywheel: NormalizeRunTimestamps: db is nil")
	}
	if db.Name() != "sqlite" {
		return 0, nil
	}
	ex, err := bridgeGORM(db)
	if err != nil {
		return 0, fmt.Errorf("flywheel: NormalizeRunTimestamps: %w", err)
	}
	var (
		changed int64
		cursor  string
	)
	for {
		if err := ctx.Err(); err != nil {
			return changed, fmt.Errorf("flywheel: NormalizeRunTimestamps: cancelled after %d rows: %w", changed, err)
		}
		var a sqlArgs
		query := `SELECT id, started_at, finished_at, created_at FROM job_runs WHERE ` + nonUTCRunPredicate
		if cursor != "" {
			query += ` AND id > ` + a.bind(cursor)
		}
		rows, err := readRunTimes(ctx, ex, query+` ORDER BY id LIMIT `+strconv.Itoa(normalizeBatchSize), a.vals...)
		if err != nil {
			return changed, fmt.Errorf("flywheel: NormalizeRunTimestamps: read: %w", err)
		}
		if len(rows) == 0 {
			return changed, nil
		}
		err = gormTx(ctx, db, func(tx Executor) error {
			for i := range rows {
				var finished any
				if rows[i].FinishedAt != nil {
					finished = rows[i].FinishedAt.UTC()
				}
				n, err := tx.Exec(ctx, normalizeRunSQL,
					rows[i].StartedAt.UTC(), rows[i].CreatedAt.UTC(), finished, rows[i].ID)
				if err != nil {
					return err
				}
				changed += n
			}
			return nil
		})
		if err != nil {
			return changed, fmt.Errorf("flywheel: NormalizeRunTimestamps: write: %w", err)
		}
		cursor = rows[len(rows)-1].ID
	}
}

// normalizeRunSQL re-stamps one job_runs row's times in UTC, each column only
// while it still holds a non-UTC value.
const normalizeRunSQL = `UPDATE job_runs SET ` +
	`started_at = CASE WHEN substr(started_at, -6) <> '+00:00' THEN $1 ELSE started_at END, ` +
	`created_at = CASE WHEN substr(created_at, -6) <> '+00:00' THEN $2 ELSE created_at END, ` +
	`finished_at = CASE WHEN finished_at IS NOT NULL AND substr(finished_at, -6) <> '+00:00' ` +
	`THEN COALESCE($3, finished_at) ELSE finished_at END ` +
	`WHERE id = $4`

// runTimes is one job_runs row's id and times, as NormalizeRunTimestamps reads
// them.
type runTimes struct {
	ID                   string
	StartedAt, CreatedAt time.Time
	FinishedAt           *time.Time
}

// readRunTimes reads the rows query selects as runTimes, its columns id,
// started_at, finished_at, created_at.
func readRunTimes(ctx context.Context, ex Executor, query string, args ...any) ([]runTimes, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		out []runTimes
		r   runTimes
	)
	// One list for every row (see queryStrings); Scan sets FinishedAt to nil or
	// to a new time each row, so each appended copy keeps its own.
	dest := []any{&r.ID, &r.StartedAt, &r.FinishedAt, &r.CreatedAt}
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
