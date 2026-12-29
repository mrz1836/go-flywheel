package core

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"sync"
	"time"
)

// defaultMaxRawSpan bounds how much raw job_runs history one stats read
// aggregates when StatsParams or SeriesParams leaves MaxRawSpan zero.
const defaultMaxRawSpan = 7 * 24 * time.Hour

// DurationSummary describes a distribution of durations: how many were counted,
// their mean, three percentiles, and the maximum. Percentiles are estimated from
// the stored histograms — within a few percent, and never above Max, which is
// exact. A zero Count means nothing was counted and every other field is zero.
type DurationSummary struct {
	Count int64         `json:"count"`
	Avg   time.Duration `json:"avg"`
	P50   time.Duration `json:"p50"`
	P95   time.Duration `json:"p95"`
	P99   time.Duration `json:"p99"`
	Max   time.Duration `json:"max"`
}

// OutcomeCounts counts attempts by recorded outcome. Superseded attempts —
// whose outcome was recorded but never applied to the job — are counted in
// KindStats.Superseded and not here.
type OutcomeCounts struct {
	Success   int64 `json:"success"`
	Error     int64 `json:"error"`
	Timeout   int64 `json:"timeout"`
	Snooze    int64 `json:"snooze"`
	Cancelled int64 `json:"cancelled"`
	Crashed   int64 `json:"crashed"`
	// Interrupted counts the attempts that their process's shutdown stopped before
	// they finished. They are no failures, and none is in Retries.
	Interrupted int64 `json:"interrupted"`
}

// KindStats is one job kind's activity over a window, counted by the instant
// each attempt finished — or, with StatsParams.GroupBy, one queue's, or one
// kind's on one queue.
type KindStats struct {
	// Kind is the job kind; empty on StatsResult.Total, on a series point that
	// spans every kind, and on an entry grouped by queue alone.
	Kind string `json:"kind"`
	// Queue is the entry's queue when Stats groups by queue (StatsByQueue or
	// StatsByKindQueue), and empty otherwise.
	Queue string `json:"queue,omitempty"`
	// Attempts is every finished, non-superseded attempt, by outcome below.
	Attempts int64         `json:"attempts"`
	Outcomes OutcomeCounts `json:"outcomes"`
	// Succeeded and Discarded are job-level outcomes: jobs that finished
	// successfully, and jobs that failed for good — a permanent error, a
	// retryable one on the last attempt, a crash on the last attempt or on the
	// last one DriverOpts.MaxCrashes allows, or a last attempt that an
	// interruption spent.
	Succeeded int64 `json:"succeeded"`
	Discarded int64 `json:"discarded"`
	// Retries counts attempts after which the job ran again: failed and crashed
	// attempts that did not discard it, error + timeout + crashed - discarded, and
	// never less than zero. A job that an interruption discarded is in the last
	// number but in none of the others, so each makes Retries one too low.
	Retries int64 `json:"retries"`
	// Superseded counts attempts that finished after their claim was gone — a
	// cancel or a lease reclaim underneath them — so the work may have run twice.
	Superseded int64 `json:"superseded"`
	// Enqueued counts the jobs inserted in the window, the arrivals to set
	// against the attempts that finished. A job counts by the insert time its
	// UUIDv7 id carries, not created_at, soft-deleted jobs included; a job a
	// host inserted with an id of its own counts where its id's leading 48 bits
	// put it. The row that stands for a batch, of the kind flywheel:batch, is no arrival, and
	// is left out.
	// Hours the rollup closed before it counted inserts read zero until
	// RebuildStats re-rolls them.
	Enqueued int64 `json:"enqueued"`
	// SuccessRate is Succeeded / (Succeeded + Discarded): the share of jobs that
	// ended well among those that ended. It is zero when none ended.
	SuccessRate float64 `json:"success_rate"`
	// Duration is successful attempts' run time only, so a burst of fast failures
	// cannot read as a speed-up.
	Duration DurationSummary `json:"duration"`
	// QueueWait is how long attempts waited for a worker after becoming
	// claimable.
	QueueWait DurationSummary `json:"queue_wait"`
	// CostMicros sums the attempts' Result.CostMicros.
	CostMicros int64 `json:"cost_micros"`
	// SlowestRunID is the job_runs id of the slowest successful attempt, for a
	// drill-down through ListRuns; empty when there was none.
	SlowestRunID string `json:"slowest_run_id,omitempty"`
}

// StatsCoverage reports how a stats read was served.
type StatsCoverage struct {
	// RolledFrom and RolledThrough bound the hours the rollups covered when the
	// read ran: whole hours in [RolledFrom, RolledThrough) were served from
	// job_stats_hourly. RolledThrough is the rollup watermark. Both are zero when
	// nothing has been rolled up.
	RolledFrom    time.Time `json:"rolled_from"`
	RolledThrough time.Time `json:"rolled_through"`
	// RawFrom and RawTo bound the tail of the window aggregated from raw job_runs
	// — the part past the watermark, or the whole window when no rollup covers
	// it. They are equal when no tail was read.
	RawFrom time.Time `json:"raw_from"`
	RawTo   time.Time `json:"raw_to"`
	// RawSpan is the total raw span aggregated: the tail, the partial hour at the
	// window's start when From is not on an hour boundary, and any part of the
	// window older than RolledFrom. When that would exceed MaxRawSpan, each raw
	// part is first trimmed to start at its first activity — the first run that
	// finished in it, or the first job inserted — since a stretch with neither
	// costs nothing to read, and RawSpan is the trimmed total.
	RawSpan time.Duration `json:"raw_span"`
}

// StatsGroupBy is how Stats keys the entries of StatsResult.Kinds.
type StatsGroupBy string

// The supported groupings.
const (
	// StatsByKind is one entry per kind, Queue empty: the zero GroupBy.
	StatsByKind StatsGroupBy = "kind"
	// StatsByQueue is one entry per queue, Kind empty.
	StatsByQueue StatsGroupBy = "queue"
	// StatsByKindQueue is one entry per kind on each queue, both set.
	StatsByKindQueue StatsGroupBy = "kind_queue"
)

// StatsParams scopes a Stats read. From and To are required.
type StatsParams struct {
	// From and To bound the window: attempts whose finished_at is in [From, To).
	From, To time.Time
	// Kind and Queue, when set, restrict the read to one kind and one queue.
	Kind  string
	Queue string
	// MaxRawSpan caps the raw job_runs history one read aggregates. Zero selects
	// 7 days; a negative value removes the cap. A window that would exceed it
	// fails with ErrStatsNotRolledUp rather than scanning a month of raw runs.
	// A stretch with no runs and no inserts does not count against it (see
	// StatsCoverage.RawSpan).
	MaxRawSpan time.Duration
	// GroupBy keys StatsResult.Kinds: one entry per kind (StatsByKind, the zero
	// value), per queue (StatsByQueue), or per kind on each queue
	// (StatsByKindQueue). Any other value is refused with a ValidationError
	// naming group_by.
	GroupBy StatsGroupBy
}

// StatsResult is Stats' answer: per-kind statistics, their total, and how the
// window was served.
type StatsResult struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
	// Kinds holds one entry per group with activity in the window: per kind,
	// sorted by kind; or, with StatsParams.GroupBy, per queue, sorted by queue,
	// or per kind and queue, sorted by kind and then queue.
	Kinds []KindStats `json:"kinds"`
	// Total sums every entry in Kinds, whatever the grouping.
	Total    KindStats     `json:"total"`
	Coverage StatsCoverage `json:"coverage"`
}

// Stats returns per-kind job statistics for a window: attempts by outcome, jobs
// succeeded and discarded, retries and superseded attempts, the success rate,
// success-duration and queue-wait distributions, cost, and the slowest run.
// StatsParams.GroupBy groups them by queue, or by kind and queue, instead.
//
// # A hybrid read
//
// Whole hours the rollups cover are read from job_stats_hourly — one row per
// (hour, kind, queue), merged in Go. The rest — the hours past the rollup
// watermark, a partial hour at either edge, and any hours older than the
// rollups reach (the rollup keeps StatsRetention of them) — is aggregated from
// job_runs by the same function the rollup itself runs, through the
// job_run_finishes log.
// Both halves count with the same histogram, so a window served half from rollups
// equals the same window served entirely raw, percentiles included.
//
// With the rollup off nothing is rolled up, and the whole window is read raw:
// correct, only slower, and capped by MaxRawSpan so a dashboard asking for a
// month does not scan a month of runs. The fix ErrStatsNotRolledUp names is to
// enable the rollup or backfill with RebuildStats.
//
// Counts reflect raw history only as far back as retention keeps it; rolled-up
// hours outlive retention, which is what makes month-over-month trends possible.
// A window older than the rollups is read raw, so it answers with what
// retention left, or ErrStatsNotRolledUp when that is more than MaxRawSpan.
func Stats(ctx context.Context, db Executor, p StatsParams) (StatsResult, error) {
	if db == nil {
		return StatsResult{}, fmt.Errorf("flywheel: Stats: db is nil")
	}
	groupBy := p.GroupBy
	switch groupBy {
	case "":
		groupBy = StatsByKind
	case StatsByKind, StatsByQueue, StatsByKindQueue:
	default:
		return StatsResult{}, newValidationError("group_by",
			fmt.Sprintf("%q is not %s, %s, or %s", groupBy, StatsByKind, StatsByQueue, StatsByKindQueue))
	}
	if p.From.IsZero() || p.To.IsZero() || !p.From.Before(p.To) {
		return StatsResult{}, newValidationError("stats window", "requires From before To")
	}
	ex := withSQLiteTimes(db)
	f := statsFilter{Kind: p.Kind, Queue: p.Queue}
	class := rowsFor(f, true)
	if groupBy != StatsByKind {
		class = groupRows
	}
	merged, cov, err := windowAggs(ctx, db, ex, p.From, p.To, f, class, p.MaxRawSpan)
	if err != nil {
		return StatsResult{}, fmt.Errorf("flywheel: Stats: %w", err)
	}

	res := StatsResult{From: p.From, To: p.To, Coverage: cov}
	res.Kinds, res.Total = groupKindStats(merged, groupBy)
	return res, nil
}

// groupKindStats merges per-(kind, queue) aggregates into one entry per group
// of groupBy, sorted, and their total.
func groupKindStats(aggs map[statsGroup]*runAgg, groupBy StatsGroupBy) ([]KindStats, KindStats) {
	groups := map[statsGroup]*runAgg{}
	total := newRunAgg("", "")
	for g, a := range aggs {
		key := statsGroup{Kind: g.Kind}
		switch groupBy {
		case StatsByQueue:
			key = statsGroup{Queue: g.Queue}
		case StatsByKindQueue:
			key = g
		}
		k, ok := groups[key]
		if !ok {
			k = newRunAgg(key.Kind, key.Queue)
			groups[key] = k
		}
		k.merge(a)
		total.merge(a)
	}
	out := make([]KindStats, 0, len(groups))
	for key, a := range groups {
		ks := kindStatsFromAgg(a)
		ks.Queue = key.Queue
		out = append(out, ks)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Queue < out[j].Queue
	})
	return out, kindStatsFromAgg(total)
}

// windowAggs aggregates [from, to) per (kind, queue), serving whole rolled hours
// from rollups and the rest raw. It is the shared core of Stats and of every
// series bucket that straddles the watermark. It reads the rolled hours on ex,
// db with the SQLite time format applied; the progress, the raw-span trim and
// the raw aggregates run on db, which their own functions wrap the same way.
func windowAggs(
	ctx context.Context, db, ex Executor, from, to time.Time, f statsFilter, class rollupRows,
	maxRaw time.Duration,
) (map[statsGroup]*runAgg, StatsCoverage, error) {
	p, _, err := readStatsProgress(ctx, db)
	if err != nil {
		return nil, StatsCoverage{}, err
	}
	plan := planWindow(from, to, p)
	if err := fitRawSpan(ctx, db, []*windowPlan{&plan}, p, maxRaw); err != nil {
		return nil, StatsCoverage{}, err
	}

	merged := map[statsGroup]*runAgg{}
	if plan.rolledFrom.Before(plan.rolledTo) {
		hours, err := loadRolledHours(ctx, ex, plan.rolledFrom, plan.rolledTo, f, class)
		if err != nil {
			return nil, StatsCoverage{}, err
		}
		for _, h := range hours {
			mergeInto(merged, h.aggs)
		}
	}
	for _, seg := range plan.raw {
		aggs, err := aggregateRuns(ctx, db, seg[0], seg[1], f)
		if err != nil {
			return nil, StatsCoverage{}, err
		}
		mergeInto(merged, aggs)
	}

	cov := StatsCoverage{RawSpan: plan.rawSpan()}
	if p.covered() {
		cov.RolledFrom, cov.RolledThrough = p.From, p.To
	}
	cov.RawFrom, cov.RawTo = plan.tail[0], plan.tail[1]
	return merged, cov, nil
}

// windowPlan splits a window into the whole hours rollups serve and the raw
// segments around them.
type windowPlan struct {
	rolledFrom, rolledTo time.Time
	// raw holds every raw segment: the partial head hour, and the tail.
	raw [][2]time.Time
	// tail is the raw segment past the rolled hours (equal bounds when none).
	tail [2]time.Time
}

// rawSpan totals the plan's raw segments.
func (p windowPlan) rawSpan() time.Duration {
	var d time.Duration
	for _, seg := range p.raw {
		d += seg[1].Sub(seg[0])
	}
	return d
}

// planWindow decides which part of [from, to) the rollups serve: the whole hours
// of the window inside the covered range [p.From, p.To). Everything else is raw:
// a head before them — a partial first hour, and any hours older than the
// covered range — and a tail after them. With nothing covered, or no whole
// covered hour inside the window, the whole window is raw.
func planWindow(from, to time.Time, p statsProgress) windowPlan {
	from, to = from.UTC(), to.UTC()
	rolledFrom, rolledTo := ceilHour(from), floorHour(to)
	if p.covered() {
		rolledFrom, rolledTo = maxTime(rolledFrom, p.From), minTime(rolledTo, p.To)
	}
	if !p.covered() || !rolledFrom.Before(rolledTo) {
		return windowPlan{raw: [][2]time.Time{{from, to}}, tail: [2]time.Time{from, to}}
	}
	plan := windowPlan{rolledFrom: rolledFrom, rolledTo: rolledTo, tail: [2]time.Time{rolledTo, to}}
	if from.Before(rolledFrom) {
		plan.raw = append(plan.raw, [2]time.Time{from, rolledFrom})
	}
	if rolledTo.Before(to) {
		plan.raw = append(plan.raw, [2]time.Time{rolledTo, to})
	}
	return plan
}

// fitRawSpan enforces the raw-history cap on plans, which together serve one
// read.
//
// The cap bounds work, and a raw stretch before the first run in it is no work:
// the aggregate is a range of job_run_finishes, and an empty range reads
// nothing. So when the planned raw spans exceed the cap, every raw segment is
// first trimmed to start at its first activity — the first run finished, or the
// first job inserted, at or after it — and a segment with neither is dropped:
// one probe of the finish log and one of the jobs primary key, paid only by a
// read that would otherwise be refused. A window reaching back past the
// oldest run, or past the rollups' coverage into hours with no runs, is then
// served; one that would really read more than the cap of raw runs fails with
// ErrStatsNotRolledUp.
func fitRawSpan(ctx context.Context, db Executor, plans []*windowPlan, p statsProgress, maxRaw time.Duration) error {
	if maxRaw == 0 {
		maxRaw = defaultMaxRawSpan
	}
	span, start, end := time.Duration(0), time.Time{}, time.Time{}
	for _, plan := range plans {
		span += plan.rawSpan()
		for _, seg := range plan.raw {
			if start.IsZero() || seg[0].Before(start) {
				start = seg[0]
			}
			end = maxTime(end, seg[1])
		}
	}
	if maxRaw < 0 || span <= maxRaw {
		return nil
	}
	first, found, err := nextActivityAt(ctx, db, start, end)
	if err != nil {
		return err
	}
	span, preCoverage := 0, false
	for _, plan := range plans {
		kept := plan.raw[:0]
		for _, seg := range plan.raw {
			if !found || !first.Before(seg[1]) {
				continue
			}
			seg[0] = maxTime(seg[0], first)
			kept = append(kept, seg)
			span += seg[1].Sub(seg[0])
			preCoverage = preCoverage || (p.covered() && seg[0].Before(p.From))
		}
		plan.raw = kept
	}
	if span <= maxRaw {
		return nil
	}
	hint := "enable the hourly rollup (SchedulerConfig.StatsRollupInterval, or runtime.stats_rollup for " +
		"`flywheel serve`) and let it catch up, roll the range up with RebuildStats, or raise MaxRawSpan"
	if preCoverage {
		hint = "the window reaches back past " + p.From.Format(time.RFC3339) + ", the oldest hour the rollups " +
			"keep (SchedulerConfig.StatsRetention); narrow it, keep rollups longer, or raise MaxRawSpan"
	}
	return fmt.Errorf("%w: serving it would aggregate %s of raw job_runs, over the %s cap; %s",
		ErrStatsNotRolledUp, span.Round(time.Minute), maxRaw, hint)
}

// mergeInto merges every aggregate in src into dst by group.
func mergeInto(dst, src map[statsGroup]*runAgg) {
	for g, a := range src {
		cur, ok := dst[g]
		if !ok {
			cur = newRunAgg(g.Kind, g.Queue)
			dst[g] = cur
		}
		cur.merge(a)
	}
}

// rolledHour is one stored hour's aggregates, keyed by group.
type rolledHour struct {
	start time.Time
	aggs  map[statsGroup]*runAgg
}

// rolledColumns is the column list loadRolledHours reads: the key, the
// counters, and the two histograms — not the percentile columns, which exist for
// direct SQL and are recomputed from the merged histograms here.
const rolledColumns = `bucket_start_unix, kind, queue, attempts, success, error, timeout, snooze, cancelled, crashed, ` +
	`superseded, discarded, dur_count, dur_sum_ms, dur_max_ms, dur_hist, slowest_run_id, ` +
	`wait_count, wait_sum_ms, wait_max_ms, wait_hist, cost_micros_sum, hist_version, enqueued, interrupted`

// loadRolledHours reads one class of rollup rows for hours in [from, to),
// filtered, in hour order, on ex. It is one primary-key range read.
//
// It scans by hand, into one destination list for every row, and parses the
// histograms with parseSparseHist rather than encoding/json: a month of hourly
// rows across twenty kinds is tens of thousands of rows, and decoding each row
// by reflection was most of what a 30-day Stats call once cost.
func loadRolledHours(
	ctx context.Context, ex Executor, from, to time.Time, f statsFilter, class rollupRows,
) ([]rolledHour, error) {
	var a sqlArgs
	query := `SELECT ` + rolledColumns + ` FROM job_stats_hourly WHERE bucket_start_unix >= ` + a.bind(from.Unix()) +
		` AND bucket_start_unix < ` + a.bind(to.Unix())
	switch class {
	case groupRows:
		query += ` AND kind <> ` + a.bind(statsTotalKey) + ` AND queue <> ` + a.bind(statsTotalKey)
	case kindRows:
		query += ` AND kind <> ` + a.bind(statsTotalKey) + ` AND queue = ` + a.bind(statsTotalKey)
	case totalRows:
		query += ` AND kind = ` + a.bind(statsTotalKey) + ` AND queue = ` + a.bind(statsTotalKey)
	}
	if f.Kind != "" && class != totalRows {
		query += ` AND kind = ` + a.bind(f.Kind)
	}
	if f.Queue != "" && class == groupRows {
		query += ` AND queue = ` + a.bind(f.Queue)
	}
	rows, err := ex.Query(ctx, query+` ORDER BY bucket_start_unix`, a.vals...)
	if err != nil {
		return nil, fmt.Errorf("read stats rollups: %w", err)
	}
	defer func() { _ = rows.Close() }()

	var (
		out               []rolledHour
		bucket            int64
		agg               runAgg
		durHist, waitHist []byte
		slowest           *string
		version           int64
	)
	// Every field of agg but the histograms and the slowest run is scanned
	// afresh for each row, and those three are set from the row below.
	dest := []any{
		&bucket, &agg.Kind, &agg.Queue, &agg.Attempts, &agg.Success, &agg.Error, &agg.Timeout,
		&agg.Snooze, &agg.Cancelled, &agg.Crashed, &agg.Superseded, &agg.Discarded,
		&agg.DurCount, &agg.DurSumMs, &agg.DurMaxMs, &durHist, &slowest,
		&agg.WaitCount, &agg.WaitSumMs, &agg.WaitMaxMs, &waitHist, &agg.CostMicrosSum, &version, &agg.Enqueued,
		&agg.Interrupted,
	}
	for rows.Next() {
		if err := rows.Scan(dest...); err != nil {
			return nil, fmt.Errorf("read stats rollups: scan: %w", err)
		}
		a := agg
		if version != histVersion {
			return nil, fmt.Errorf("stats row %d/%s/%s: unsupported hist_version %d", bucket, a.Kind, a.Queue, version)
		}
		if a.DurHist, err = parseSparseHist(durHist); err != nil {
			return nil, err
		}
		if a.WaitHist, err = parseSparseHist(waitHist); err != nil {
			return nil, err
		}
		a.SlowestRunID = deref(slowest)
		if len(out) == 0 || out[len(out)-1].start.Unix() != bucket {
			out = append(out, rolledHour{start: time.Unix(bucket, 0).UTC(), aggs: map[statsGroup]*runAgg{}})
		}
		out[len(out)-1].aggs[statsGroup{Kind: a.Kind, Queue: a.Queue}] = &a
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read stats rollups: %w", err)
	}
	return out, rows.Close()
}

// kindStatsFromAgg projects an aggregate into the public KindStats.
func kindStatsFromAgg(a *runAgg) KindStats {
	ks := KindStats{
		Kind:     a.Kind,
		Attempts: a.Attempts,
		Outcomes: OutcomeCounts{
			Success: a.Success, Error: a.Error, Timeout: a.Timeout,
			Snooze: a.Snooze, Cancelled: a.Cancelled, Crashed: a.Crashed, Interrupted: a.Interrupted,
		},
		Succeeded:    a.Success,
		Discarded:    a.Discarded,
		Retries:      max(a.Error+a.Timeout+a.Crashed-a.Discarded, 0),
		Superseded:   a.Superseded,
		Enqueued:     a.Enqueued,
		Duration:     summarize(a.DurHist, a.DurCount, a.DurSumMs, a.DurMaxMs),
		QueueWait:    summarize(a.WaitHist, a.WaitCount, a.WaitSumMs, a.WaitMaxMs),
		CostMicros:   a.CostMicrosSum,
		SlowestRunID: a.SlowestRunID,
	}
	if ended := ks.Succeeded + ks.Discarded; ended > 0 {
		ks.SuccessRate = float64(ks.Succeeded) / float64(ended)
	}
	return ks
}

// summarize renders a histogram and its exact count, sum, and max as a
// DurationSummary.
func summarize(h histogram, count, sumMs, maxMs int64) DurationSummary {
	if count == 0 {
		return DurationSummary{}
	}
	ms := func(v int64) time.Duration { return time.Duration(v) * time.Millisecond }
	return DurationSummary{
		Count: count,
		Avg:   time.Duration(float64(sumMs) / float64(count) * float64(time.Millisecond)),
		P50:   ms(h.quantile(0.50, maxMs)),
		P95:   ms(h.quantile(0.95, maxMs)),
		P99:   ms(h.quantile(0.99, maxMs)),
		Max:   ms(maxMs),
	}
}

// SeriesInterval is a StatsSeries bucket width.
type SeriesInterval string

// The supported series intervals.
const (
	// IntervalHour buckets by UTC hour — which is also the local hour in every
	// zone whose offset is a whole number of hours.
	IntervalHour SeriesInterval = "hour"
	// IntervalDay buckets by calendar day in SeriesParams.Location, summed from
	// hourly rollups. A day across a DST change is 23 or 25 hours long.
	IntervalDay SeriesInterval = "day"
)

// SeriesParams scopes a StatsSeries read. From and To are required.
type SeriesParams struct {
	// From and To bound the series. Buckets are whole: the first is the one
	// containing From and the last the one containing the instant before To, and
	// each counts its whole hour or day.
	From, To time.Time
	// Kind and Queue, when set, restrict every point to one kind and one queue.
	// With Kind empty each point totals every kind.
	Kind  string
	Queue string
	// Interval is the bucket width; empty selects IntervalHour.
	Interval SeriesInterval
	// Location is the zone day buckets start at midnight in, and the zone each
	// point's Start is reported in. Nil selects UTC. A zone whose offset is not a
	// whole number of hours (Asia/Kolkata, +05:30) cannot be summed from hourly
	// rollups and is rejected for IntervalDay with ErrValidation.
	Location *time.Location
	// MaxRawSpan caps the raw job_runs history the series aggregates; see
	// StatsParams.MaxRawSpan.
	MaxRawSpan time.Duration
}

// StatsPoint is one bucket of a StatsSeries.
type StatsPoint struct {
	// Start and End bound the bucket, in SeriesParams.Location.
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	// Stats is the bucket's activity. Its Kind is SeriesParams.Kind.
	Stats KindStats `json:"stats"`
}

// maxSeriesPoints bounds a series, so a mistyped range cannot allocate millions
// of empty buckets: 400 days of hours.
const maxSeriesPoints = 400 * 24

// StatsSeries returns a time series of statistics — one point per hour or per
// day, empty buckets included, so a chart's x-axis needs no gap filling. Points
// are served exactly as Stats serves a window: rolled hours from
// job_stats_hourly, the rest raw, with the same MaxRawSpan cap.
//
// A raw bucket costs one indexed aggregate, so a series reaching past the
// watermark costs one query per raw hour (or per raw day part) on top of the one
// rollup read for everything the rollups cover.
func StatsSeries(ctx context.Context, db Executor, p SeriesParams) ([]StatsPoint, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: StatsSeries: db is nil")
	}
	if p.From.IsZero() || p.To.IsZero() || !p.From.Before(p.To) {
		return nil, newValidationError("series window", "requires From before To")
	}
	loc := p.Location
	if loc == nil {
		loc = time.UTC
	}
	buckets, err := seriesBuckets(p.From, p.To, p.Interval, loc)
	if err != nil {
		return nil, err
	}
	ex := withSQLiteTimes(db)

	progress, _, err := readStatsProgress(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("flywheel: StatsSeries: %w", err)
	}
	plans := make([]windowPlan, len(buckets))
	fit := make([]*windowPlan, len(buckets))
	for i, b := range buckets {
		plans[i] = planWindow(b[0], b[1], progress)
		fit[i] = &plans[i]
	}
	if err := fitRawSpan(ctx, db, fit, progress, p.MaxRawSpan); err != nil {
		return nil, fmt.Errorf("flywheel: StatsSeries: %w", err)
	}

	f := statsFilter{Kind: p.Kind, Queue: p.Queue}
	byHour := map[int64]map[statsGroup]*runAgg{}
	if progress.covered() {
		start := maxTime(buckets[0][0], progress.From)
		end := minTime(buckets[len(buckets)-1][1], progress.To)
		if start.Before(end) {
			hours, err := loadRolledHours(ctx, ex, start, end, f, rowsFor(f, false))
			if err != nil {
				return nil, fmt.Errorf("flywheel: StatsSeries: %w", err)
			}
			for _, h := range hours {
				byHour[h.start.Unix()] = h.aggs
			}
		}
	}

	points := make([]StatsPoint, len(buckets))
	for i, b := range buckets {
		total := newRunAgg(p.Kind, "")
		plan := plans[i]
		for h := plan.rolledFrom; h.Before(plan.rolledTo); h = h.Add(time.Hour) {
			for _, a := range byHour[h.Unix()] {
				total.merge(a)
			}
		}
		for _, seg := range plan.raw {
			aggs, err := aggregateRuns(ctx, db, seg[0], seg[1], f)
			if err != nil {
				return nil, fmt.Errorf("flywheel: StatsSeries: %w", err)
			}
			for _, a := range aggs {
				total.merge(a)
			}
		}
		total.Kind = p.Kind
		points[i] = StatsPoint{Start: b[0].In(loc), End: b[1].In(loc), Stats: kindStatsFromAgg(total)}
	}
	return points, nil
}

// seriesBuckets lays out the whole buckets covering [from, to).
func seriesBuckets(from, to time.Time, interval SeriesInterval, loc *time.Location) ([][2]time.Time, error) {
	var buckets [][2]time.Time
	switch interval {
	case IntervalHour, "":
		for h := floorHour(from); h.Before(to); h = h.Add(time.Hour) {
			buckets = append(buckets, [2]time.Time{h, h.Add(time.Hour)})
			if len(buckets) > maxSeriesPoints {
				return nil, newValidationError("series window", fmt.Sprintf("exceeds %d points", maxSeriesPoints))
			}
		}
	case IntervalDay:
		local := from.In(loc)
		day := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, loc)
		for day.Before(to) {
			next := day.AddDate(0, 0, 1)
			for _, edge := range []time.Time{day, next} {
				if _, offset := edge.Zone(); offset%3600 != 0 {
					return nil, newValidationError("series location",
						fmt.Sprintf("%s is offset %+.2fh from UTC at %s; day buckets need a whole-hour offset "+
							"to be summed from hourly rollups", loc, float64(offset)/3600, edge.Format(time.DateOnly)))
				}
			}
			buckets = append(buckets, [2]time.Time{day.UTC(), next.UTC()})
			if len(buckets) > maxSeriesPoints {
				return nil, newValidationError("series window", fmt.Sprintf("exceeds %d points", maxSeriesPoints))
			}
			day = next
		}
	default:
		return nil, newValidationError("series interval", fmt.Sprintf("%q is not hour or day", interval))
	}
	return buckets, nil
}

// Baseline is one kind's recent normal: its success-duration percentiles and
// discard rate over a trailing window of rolled-up hours. It is what ListRunning
// flags a slow run against and what Anomalies compares a recent hour to.
type Baseline struct {
	Kind string `json:"kind"`
	// From and To bound the hours the baseline was computed over.
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
	// Samples is the number of successful attempts the percentiles are drawn
	// from. A consumer should not trust a percentile drawn from a handful.
	Samples int64         `json:"samples"`
	P50     time.Duration `json:"p50"`
	P95     time.Duration `json:"p95"`
	P99     time.Duration `json:"p99"`
	// Jobs is jobs ended (succeeded plus discarded); DiscardRate is
	// Discarded / Jobs, zero when none ended.
	Jobs        int64   `json:"jobs"`
	Discarded   int64   `json:"discarded"`
	DiscardRate float64 `json:"discard_rate"`
}

// Baselines returns each kind's baseline over the window of rolled-up hours
// ending at the rollup watermark, sorted by kind. It reads rollups only — a
// baseline is history, and the hour in progress is what gets compared to it — so
// it returns an empty slice until the rollup has run. A non-positive window
// selects 7 days.
//
// The window is clipped to the hours the rollups cover, so a young deployment's
// baseline is drawn from what it has (From and To say which hours).
//
// The result is memoized per database and window, keyed by the rollup's
// progress — its covered range and the version every rollup write moves — so a
// dashboard polling ListRunning(WithBaseline) every few seconds pays one
// primary-key read per call rather than a week of rollup rows, and a rollup pass
// or a RebuildStats in any process invalidates the memo on the next call.
func Baselines(ctx context.Context, db Executor, window time.Duration) ([]Baseline, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: Baselines: db is nil")
	}
	if window <= 0 {
		window = 7 * 24 * time.Hour
	}
	p, _, err := readStatsProgress(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("flywheel: Baselines: %w", err)
	}
	if !p.covered() {
		return []Baseline{}, nil
	}
	key, memoize := newBaselineKey(db, window)
	if memoize {
		if cached, ok := baselineMemo.get(key, p); ok {
			return cached, nil
		}
	}
	ex := withSQLiteTimes(db)
	from := maxTime(floorHour(p.To.Add(-window)), p.From)
	hours, err := loadRolledHours(ctx, ex, from, p.To, statsFilter{}, kindRows)
	if err != nil {
		return nil, fmt.Errorf("flywheel: Baselines: %w", err)
	}
	out := baselinesFrom(hours, from, p.To)
	if memoize {
		baselineMemo.put(key, p, out)
	}
	return slices.Clone(out), nil
}

// baselineKey identifies a memoized baseline: the database and the window.
//
// The database is identified by the pool the executor runs on (poolIdentity),
// so every executor over one pool shares an entry: two WrapSQL calls on one
// *sql.DB, or two pgxexec.Wrap calls on one *pgxpool.Pool.
type baselineKey struct {
	pool   any
	window time.Duration
}

// newBaselineKey builds db's memo key. memoize is false for an executor whose
// pool cannot be named (poolIdentity), and such a read is simply not memoized.
func newBaselineKey(db Executor, window time.Duration) (baselineKey, bool) {
	pool, ok := poolIdentity(db)
	if !ok {
		return baselineKey{}, false
	}
	return baselineKey{pool: pool, window: window}, true
}

// poolIdentity names the pool ex runs on, for a memo keyed by database: the
// *sql.DB or *sql.Conn WrapSQL adapts, looking through the SQLite time
// wrapper, or else ex itself. It reports false for an executor that cannot
// begin a transaction, a caller's transaction, whose pool it cannot see and
// which ends long before a memo entry would; and for one whose type cannot be
// a map key, such as a host's adapter that is not comparable.
func poolIdentity(ex Executor) (any, bool) {
	if ex == nil {
		return nil, false
	}
	if _, ok := ex.(Beginner); !ok {
		return nil, false
	}
	if wrapped, ok := ex.(*sqliteTimesPool); ok {
		ex = wrapped.ex
	}
	var id any = ex
	switch e := ex.(type) {
	case *sqlDBPool:
		id = e.db
	case *sqliteDBPool:
		id = e.db
	case *sqlitePool:
		id = e.conn
	case *sqlPool:
		id = e.conn
	}
	if !reflect.TypeOf(id).Comparable() {
		return nil, false
	}
	return id, true
}

// baselineMemoLimit bounds the memo. A process reads baselines from one or two
// databases; the bound only keeps a test binary that opens hundreds from
// holding every one. Replacing an existing key's entry never counts against it.
const baselineMemoLimit = 16

// baselineMemoEntry is one memoized result and the rollup progress it is valid
// at.
type baselineMemoEntry struct {
	progress  statsProgress
	baselines []Baseline
}

// baselineCache is Baselines' memo; see Baselines for when it is valid.
type baselineCache struct {
	mu      sync.Mutex
	entries map[baselineKey]baselineMemoEntry
}

// baselineMemo is the process's memo.
//
//nolint:gochecknoglobals // process-wide memo of data immutable per rollup version
var baselineMemo = &baselineCache{}

// get returns a copy of the memoized baselines for key at progress p.
func (c *baselineCache) get(key baselineKey, p statsProgress) ([]Baseline, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || e.progress != p {
		return nil, false
	}
	return slices.Clone(e.baselines), true
}

// put memoizes baselines for key at progress p.
func (c *baselineCache) put(key baselineKey, p statsProgress, baselines []Baseline) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; !ok && len(c.entries) >= baselineMemoLimit {
		c.entries = nil
	}
	if c.entries == nil {
		c.entries = map[baselineKey]baselineMemoEntry{}
	}
	c.entries[key] = baselineMemoEntry{progress: p, baselines: slices.Clone(baselines)}
}

// baselinesFrom merges hours per kind into baselines. An aggregate with no
// finished attempt — an hour that only received inserts — is skipped, so a kind
// that only had jobs inserted has no baseline.
func baselinesFrom(hours []rolledHour, from, to time.Time) []Baseline {
	byKind := map[string]*runAgg{}
	for _, h := range hours {
		for _, a := range h.aggs {
			if a.Attempts+a.Superseded == 0 {
				continue
			}
			k, ok := byKind[a.Kind]
			if !ok {
				k = newRunAgg(a.Kind, "")
				byKind[a.Kind] = k
			}
			k.merge(a)
		}
	}
	out := make([]Baseline, 0, len(byKind))
	for kind, a := range byKind {
		out = append(out, baselineFromAgg(kind, a, from, to))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Kind < out[j].Kind })
	return out
}

// baselineFromAgg projects one kind's merged aggregate into a Baseline.
func baselineFromAgg(kind string, a *runAgg, from, to time.Time) Baseline {
	ms := func(v int64) time.Duration { return time.Duration(v) * time.Millisecond }
	b := Baseline{
		Kind: kind, From: from, To: to,
		Samples:   a.DurCount,
		P50:       ms(a.DurHist.quantile(0.50, a.DurMaxMs)),
		P95:       ms(a.DurHist.quantile(0.95, a.DurMaxMs)),
		P99:       ms(a.DurHist.quantile(0.99, a.DurMaxMs)),
		Jobs:      a.Success + a.Discarded,
		Discarded: a.Discarded,
	}
	if b.Jobs > 0 {
		b.DiscardRate = float64(b.Discarded) / float64(b.Jobs)
	}
	return b
}
