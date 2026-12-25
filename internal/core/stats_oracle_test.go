package core

import (
	"context"
	"math/rand/v2"
	"sort"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// oracleSpan is how much history the oracle seeds.
const oracleSpan = 72 * time.Hour

// oracleSuite is the main correctness gate for the hybrid read: for random
// windows, filters, and groupings, Stats and StatsSeries served from rollups
// plus a raw tail must equal the same window aggregated entirely from raw
// job_runs. It runs twice — with the watermark mid-history, so most windows
// straddle it, and fully rolled — over seeded history with every outcome,
// superseded and crashed rows, missing waits, and legacy rows that resolve
// their kind through jobs.
func oracleSuite(t *testing.T, open dbOpener) {
	db := open(t)
	rng := rand.New(rand.NewPCG(42, 1)) //nolint:gosec // deterministic test data
	runs := randomHistory(rng, 3000, rollupBase, oracleSpan)
	seedHistory(t, db, runs)
	end := rollupBase.Add(oracleSpan)

	t.Run("watermark mid-history", func(t *testing.T) {
		res := rollupAll(t, db, rollupBase.Add(40*time.Hour))
		require.True(t, res.Watermark.After(rollupBase) && res.Watermark.Before(end))
		checkOracle(t, db, rng, 40)
	})
	t.Run("fully rolled", func(t *testing.T) {
		rollupAll(t, db, end.Add(2*time.Hour))
		checkOracle(t, db, rng, 40)
	})
}

// oracleFilters are the filter shapes each window is checked under.
//
//nolint:gochecknoglobals // shared fixture
var oracleFilters = []statsFilter{
	{}, {Kind: "alpha"}, {Queue: "bulk"}, {Kind: "gamma", Queue: "default"}, {Kind: "no-such-kind"},
}

// checkOracle compares n random windows (unaligned edges, reaching past both
// ends of the history) and their hourly and daily series.
func checkOracle(t *testing.T, db Executor, rng *rand.Rand, n int) {
	t.Helper()
	ctx := context.Background()
	spanMin := int64(oracleSpan / time.Minute)
	for i := range n {
		from := rollupBase.Add(time.Duration(rng.Int64N(spanMin+240)-120) * time.Minute)
		to := from.Add(time.Duration(1+rng.Int64N(spanMin)) * time.Minute)
		f := oracleFilters[i%len(oracleFilters)]

		// The window's runs are the same however they are grouped, so they are read
		// once.
		raw := rawRuns(t, db, from, to, f)
		for _, groupBy := range []StatsGroupBy{"", StatsByQueue, StatsByKindQueue} {
			got, err := Stats(ctx, db, StatsParams{
				From: from, To: to, Kind: f.Kind, Queue: f.Queue, MaxRawSpan: -1, GroupBy: groupBy,
			})
			require.NoError(t, err)
			wantKinds, wantTotal := groupRawStats(raw, groupBy)
			require.Equal(t, wantKinds, got.Kinds, "window %s..%s filter %+v grouped %q", from, to, f, groupBy)
			require.Equal(t, wantTotal, got.Total, "window %s..%s filter %+v grouped %q", from, to, f, groupBy)
		}

		// Series are checked on a subset, over at most a day: each raw bucket is a
		// query on both sides of the comparison, and a day of buckets already
		// straddles the watermark and both unaligned edges.
		if i%5 == 0 {
			seriesTo := to
			if day := from.Add(24 * time.Hour); day.Before(seriesTo) {
				seriesTo = day
			}
			checkSeriesOracle(t, db, from, seriesTo, f, IntervalHour, time.UTC)
		}
		if i%10 == 0 {
			ny, err := time.LoadLocation("America/New_York")
			require.NoError(t, err)
			checkSeriesOracle(t, db, from, to, f, IntervalDay, ny)
		}
	}
}

// checkSeriesOracle compares every point of a series against the raw
// aggregate of that point's bucket.
func checkSeriesOracle(
	t *testing.T, db Executor, from, to time.Time, f statsFilter, interval SeriesInterval, loc *time.Location,
) {
	t.Helper()
	points, err := StatsSeries(context.Background(), db, SeriesParams{
		From: from, To: to, Kind: f.Kind, Queue: f.Queue, Interval: interval, Location: loc, MaxRawSpan: -1,
	})
	require.NoError(t, err)
	require.NotEmpty(t, points)
	for _, p := range points {
		_, want := rawKindStats(t, db, p.Start, p.End, f)
		want.Kind = f.Kind
		require.Equal(t, want, p.Stats, "%s bucket %s..%s filter %+v", interval, p.Start, p.End, f)
	}
}

// TestStatsHybridReadEqualsRawOracle is the SQLite half of the oracle.
func TestStatsHybridReadEqualsRawOracle(t *testing.T) {
	t.Parallel()
	oracleSuite(t, sqliteOpener)
}

// TestStatsCoverageDescribesTheSplit pins Coverage: whole rolled hours come from
// rollups, the tail past the watermark and an unaligned head are raw.
func TestStatsCoverageDescribesTheSplit(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	seedHistory(t, db, []histRun{okRun("a", hourAt(rollupBase, 1), 100), okRun("a", hourAt(rollupBase, 6), 100)})
	res := rollupAll(t, db, hourAt(rollupBase, 4).Add(10*time.Minute))
	require.Equal(t, hourAt(rollupBase, 4), res.Watermark)

	from := hourAt(rollupBase, 0).Add(30 * time.Minute)
	to := hourAt(rollupBase, 7)
	got, err := Stats(context.Background(), db, StatsParams{From: from, To: to})
	require.NoError(t, err)
	assert.Equal(t, res.Watermark, got.Coverage.RolledThrough)
	assert.Equal(t, hourAt(rollupBase, 4), got.Coverage.RawFrom)
	assert.Equal(t, to, got.Coverage.RawTo)
	assert.Equal(t, 30*time.Minute+3*time.Hour, got.Coverage.RawSpan, "the half-hour head plus the three-hour tail")
	assert.EqualValues(t, 2, got.Total.Attempts)
}

// TestStatsRefusesAnUnrolledLongWindow proves the raw cap: with no rollup, a
// window that would read more than MaxRawSpan of raw runs fails with
// ErrStatsNotRolledUp naming the fix, a shorter one is served raw, and a
// negative cap removes the limit.
func TestStatsRefusesAnUnrolledLongWindow(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	seedHistory(t, db, []histRun{okRun("a", rollupBase.Add(-20*24*time.Hour), 100), okRun("a", rollupBase, 100)})
	ctx := context.Background()

	_, err := Stats(ctx, db, StatsParams{From: rollupBase.Add(-30 * 24 * time.Hour), To: rollupBase.Add(time.Hour)})
	require.ErrorIs(t, err, ErrStatsNotRolledUp)
	assert.Contains(t, err.Error(), "StatsRollupInterval")
	assert.Contains(t, err.Error(), "RebuildStats")

	_, err = StatsSeries(ctx, db, SeriesParams{From: rollupBase.Add(-30 * 24 * time.Hour), To: rollupBase})
	require.ErrorIs(t, err, ErrStatsNotRolledUp)

	got, err := Stats(ctx, db, StatsParams{From: rollupBase.Add(-24 * time.Hour), To: rollupBase.Add(time.Hour)})
	require.NoError(t, err)
	assert.EqualValues(t, 1, got.Total.Attempts, "with the rollup off a short window is read raw — correct, only slower")
	assert.True(t, got.Coverage.RolledThrough.IsZero())

	got, err = Stats(ctx, db, StatsParams{
		From: rollupBase.Add(-30 * 24 * time.Hour), To: rollupBase.Add(time.Hour), MaxRawSpan: -1,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 2, got.Total.Attempts)

	// The cap measures raw runs, not the clock: a window reaching back past the
	// oldest run reads only from that run on.
	got, err = Stats(ctx, db, StatsParams{From: rollupBase.Add(-10 * 24 * time.Hour), To: rollupBase.Add(time.Hour)})
	require.NoError(t, err, "ten days back, but the only run in the window is an hour old")
	assert.EqualValues(t, 1, got.Total.Attempts)
	assert.Equal(t, time.Hour, got.Coverage.RawSpan, "measured from the first run in the window")
	points, err := StatsSeries(ctx, db, SeriesParams{
		From: rollupBase.Add(-10 * 24 * time.Hour), To: rollupBase.Add(time.Hour), Interval: IntervalDay,
	})
	require.NoError(t, err, "and so does a series")
	var total int64
	for _, p := range points {
		total += p.Stats.Attempts
	}
	assert.EqualValues(t, 1, total)
	got, err = Stats(ctx, db, StatsParams{
		From: rollupBase.Add(-60 * 24 * time.Hour), To: rollupBase.Add(-30 * 24 * time.Hour),
	})
	require.NoError(t, err, "a window with no runs at all reads nothing")
	assert.Zero(t, got.Total.Attempts)
	assert.Zero(t, got.Coverage.RawSpan)
}

// TestStatsValidatesItsWindow covers the argument checks.
func TestStatsValidatesItsWindow(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	_, err := Stats(ctx, db, StatsParams{From: rollupBase, To: rollupBase})
	require.ErrorIs(t, err, ErrValidation)
	_, err = Stats(ctx, db, StatsParams{To: rollupBase})
	require.ErrorIs(t, err, ErrValidation)
	_, err = Stats(ctx, nil, StatsParams{From: rollupBase, To: rollupBase.Add(time.Hour)})
	require.Error(t, err)
	_, err = StatsSeries(ctx, db, SeriesParams{From: rollupBase, To: rollupBase.Add(time.Hour), Interval: "week"})
	require.ErrorIs(t, err, ErrValidation)
	_, err = StatsSeries(ctx, db, SeriesParams{From: rollupBase, To: rollupBase.Add(time.Hour * 24 * 500), MaxRawSpan: -1})
	require.ErrorIs(t, err, ErrValidation, "a series is bounded in points")
}

// TestStatsKindStatsDerivedFields pins the derived job-level numbers on a
// hand-built hour: retries, the success rate, and the slowest run.
func TestStatsKindStatsDerivedFields(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	h := hourAt(rollupBase, 0)
	slow := okRun("k", h.Add(3*time.Minute), 4000)
	slow.ID = "run-slowest"
	retried := histRun{Kind: "k", Outcome: OutcomeError, JobState: StateRetryable, FinishedAt: h.Add(4 * time.Minute), DurationMs: 20, WaitMs: 5}
	crashed := histRun{Kind: "k", Outcome: OutcomeCrashed, JobState: StateAvailable, FinishedAt: h.Add(5 * time.Minute), DurationMs: -1, WaitMs: 5}
	superseded := histRun{Kind: "k", Outcome: OutcomeSuccess, Superseded: true, FinishedAt: h.Add(6 * time.Minute), DurationMs: 9000, WaitMs: 5}
	seedHistory(t, db, []histRun{
		okRun("k", h.Add(time.Minute), 100), okRun("k", h.Add(2*time.Minute), 200), slow,
		discardRun("k", h.Add(3*time.Minute)), retried, crashed, superseded,
	})
	got, err := Stats(context.Background(), db, StatsParams{From: h, To: h.Add(time.Hour)})
	require.NoError(t, err)
	k := mustKind(t, got, "k")
	assert.EqualValues(t, 6, k.Attempts, "the superseded attempt is not an attempt outcome")
	assert.EqualValues(t, 1, k.Superseded)
	assert.EqualValues(t, 3, k.Succeeded)
	assert.EqualValues(t, 1, k.Discarded)
	assert.EqualValues(t, 2, k.Retries, "one retried error plus one crash the sweep reclaimed")
	assert.InDelta(t, 0.75, k.SuccessRate, 1e-9)
	assert.EqualValues(t, 3, k.Duration.Count, "successful, non-superseded attempts only")
	assert.Equal(t, 4*time.Second, k.Duration.Max, "the superseded 9s run is excluded")
	assert.Equal(t, "run-slowest", k.SlowestRunID)
	assert.EqualValues(t, 6, k.QueueWait.Count)
}

// TestStatsSeriesBuckets covers the bucket layout: empty buckets are present,
// a DST day is 23 hours, and a half-hour zone is refused for day buckets.
func TestStatsSeriesBuckets(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	ctx := context.Background()
	seedHistory(t, db, []histRun{okRun("a", hourAt(rollupBase, 2).Add(time.Minute), 100)})

	points, err := StatsSeries(ctx, db, SeriesParams{From: hourAt(rollupBase, 0), To: hourAt(rollupBase, 5)})
	require.NoError(t, err)
	require.Len(t, points, 5, "every hour is a point, empty or not")
	assert.Zero(t, points[0].Stats.Attempts)
	assert.EqualValues(t, 1, points[2].Stats.Attempts)

	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	dst := time.Date(2026, 3, 8, 12, 0, 0, 0, ny) // the spring-forward day
	points, err = StatsSeries(ctx, db, SeriesParams{
		From: dst, To: dst.Add(time.Hour), Interval: IntervalDay, Location: ny,
	})
	require.NoError(t, err)
	require.Len(t, points, 1)
	assert.Equal(t, 23*time.Hour, points[0].End.Sub(points[0].Start), "the spring-forward day is 23 hours")
	assert.Equal(t, 0, points[0].Start.Hour(), "and starts at local midnight")

	kolkata, err := time.LoadLocation("Asia/Kolkata")
	require.NoError(t, err)
	_, err = StatsSeries(ctx, db, SeriesParams{
		From: rollupBase, To: rollupBase.Add(time.Hour), Interval: IntervalDay, Location: kolkata,
	})
	require.ErrorIs(t, err, ErrValidation, "a +05:30 day cannot be summed from hourly rollups")
	_, err = StatsSeries(ctx, db, SeriesParams{
		From: rollupBase, To: rollupBase.Add(time.Hour), Interval: IntervalHour, Location: kolkata,
	})
	require.NoError(t, err, "hour buckets are UTC hours, valid in any zone")
}

// TestStatsWindowAcrossADSTChangeSQLite proves the UTC stamping holds on the
// dialect it exists for: runs written by a clock in a DST zone on both sides of
// the spring-forward gap are all counted by a window spanning it, and none by a
// window just outside.
func TestStatsWindowAcrossADSTChangeSQLite(t *testing.T) {
	t.Parallel()
	db, d := sqliteWritePath(t)
	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	// 01:30 EST and 03:30 EDT are one hour apart in real time.
	before := time.Date(2026, 3, 8, 1, 30, 0, 0, ny)
	after := time.Date(2026, 3, 8, 3, 30, 0, 0, ny)
	for _, at := range []time.Time{before, after} {
		ctx := fixedClockCtx(at)
		_, err := Enqueue(ctx, NewClient(db), "dst.kind", []byte(`{}`), InsertOpts{Queue: "dq"})
		require.NoError(t, err)
		jobs, err := d.Dequeue(ctx, []string{"dq"}, AnyClass, true, 1, time.Minute)
		require.NoError(t, err)
		require.Len(t, jobs, 1)
		require.NoError(t, d.InsertRunStub(ctx, "run-"+at.Format("1504"), jobs[0], at, "", "x"))
		_, err = d.Finalize(ctx, jobs[0], "run-"+at.Format("1504"), Result{}, nil, at.Add(time.Second))
		require.NoError(t, err)
	}
	got, err := Stats(context.Background(), db, StatsParams{From: before, To: after.Add(time.Minute)})
	require.NoError(t, err)
	assert.EqualValues(t, 2, got.Total.Attempts, "both sides of the gap are in the window")

	got, err = Stats(context.Background(), db, StatsParams{From: before.Add(5 * time.Second), To: after})
	require.NoError(t, err)
	assert.Zero(t, got.Total.Attempts, "and neither is in the hour between them")
}

// errorGroupsOracleSuite is the correctness gate for ErrorGroups: for random
// windows and kind filters, the groups served from rolled hours plus the raw
// segments must equal the groups aggregated entirely from raw job_runs, every
// field — the first sighting over the rolled hours before To as well as the
// window, the hourly counts included. It runs with the watermark mid-history
// and fully rolled, over history with stored and computed fingerprints, legacy
// rows, and every outcome.
func errorGroupsOracleSuite(t *testing.T, open dbOpener) {
	db := open(t)
	rng := rand.New(rand.NewPCG(7, 3)) //nolint:gosec // deterministic test data
	seedHistory(t, db, randomHistory(rng, 3000, rollupBase, oracleSpan))
	end := rollupBase.Add(oracleSpan)

	t.Run("watermark mid-history", func(t *testing.T) {
		rollupAll(t, db, rollupBase.Add(40*time.Hour))
		checkErrorGroupsOracle(t, db, rng, 30)
	})
	t.Run("fully rolled", func(t *testing.T) {
		rollupAll(t, db, end.Add(2*time.Hour))
		checkErrorGroupsOracle(t, db, rng, 30)
	})
}

// checkErrorGroupsOracle compares n random windows (unaligned edges, reaching
// past both ends of the history), every third filtered to one kind.
func checkErrorGroupsOracle(t *testing.T, db Executor, rng *rand.Rand, n int) {
	t.Helper()
	ctx := context.Background()
	p, _, err := readStatsProgress(ctx, db)
	require.NoError(t, err)
	spanMin := int64(oracleSpan / time.Minute)
	rolled := rolledFailures{}
	groups, lookedBack := 0, 0
	for i := range n {
		from := rollupBase.Add(time.Duration(rng.Int64N(spanMin+240)-120) * time.Minute)
		to := from.Add(time.Duration(1+rng.Int64N(spanMin)) * time.Minute)
		kind := []string{"", "", "beta"}[i%3]
		got, err := ErrorGroups(ctx, db, ErrorGroupsParams{
			From: from, To: to, Kind: kind, Limit: MaxReadLimit, WithHourly: true, MaxRawSpan: -1,
		})
		require.NoError(t, err)
		require.Less(t, len(got.Groups), MaxReadLimit, "the oracle compares every group")
		want := rawErrorGroupsWith(t, db, from, to, kind, rolled.before(t, db, to, kind, p))
		require.Equal(t, want, got.Groups, "window %s..%s kind %q", from, to, kind)
		groups += len(got.Groups)
		for _, g := range got.Groups {
			if g.FirstSeen.Before(from) {
				lookedBack++
			}
		}
	}
	require.Positive(t, groups, "the windows held failures")
	require.Positive(t, lookedBack, "and some groups were first seen before their window")
}

// rawErrorGroups is the oracle: the window's failures aggregated from raw
// job_runs alone, each group's first sighting the earliest failure in the
// window or in the rolled hours that start before to.
func rawErrorGroups(t *testing.T, db Executor, from, to time.Time, kind string, p statsProgress) []ErrorGroup {
	t.Helper()
	return rawErrorGroupsWith(t, db, from, to, kind, rolledFailures{}.before(t, db, to, kind, p))
}

// rolledRange is what decides which failures of the rolled hours a window looks
// back over: the Unix end of the range, and the kind.
type rolledRange struct {
	end  int64
	kind string
}

// rolledFailures remembers those failures, aggregated from raw job_runs, per
// range: every window that ends past the last rolled hour looks back over the
// same one, which is all of them. Use it only while neither the runs nor the
// covered range change.
type rolledFailures map[rolledRange]map[errorGroupKey]*errorGroupAgg

// before returns the failures of kind in the rolled hours that start before to.
func (r rolledFailures) before(
	t *testing.T, db Executor, to time.Time, kind string, p statsProgress,
) map[errorGroupKey]*errorGroupAgg {
	t.Helper()
	if !p.covered() {
		return nil
	}
	end := minTime(p.To, ceilHour(to))
	key := rolledRange{end: end.Unix(), kind: kind}
	groups, ok := r[key]
	if !ok {
		win, err := aggregateWindow(context.Background(), db, p.From, end, statsFilter{Kind: kind})
		require.NoError(t, err)
		groups = win.groups
		r[key] = groups
	}
	return groups
}

// rawErrorGroupsWith is rawErrorGroups with the failures of the rolled hours
// before to already read.
func rawErrorGroupsWith(
	t *testing.T, db Executor, from, to time.Time, kind string, rolled map[errorGroupKey]*errorGroupAgg,
) []ErrorGroup {
	t.Helper()
	win, err := aggregateWindow(context.Background(), db, from, to, statsFilter{Kind: kind})
	require.NoError(t, err)
	out := make([]ErrorGroup, 0, len(win.groups))
	for key, g := range win.groups {
		first := g.First
		if r, ok := rolled[key]; ok && r.First.before(first) {
			first = r.First
		}
		eg := ErrorGroup{
			Kind: key.Kind, Fingerprint: key.Fingerprint, ErrorClass: g.ErrorClass,
			Failures: g.Failures, Discarded: g.Discarded, Retried: g.Failures - g.Discarded,
			FirstSeen: first.At, LastSeen: g.Last.At, FirstRunID: first.ID, LastRunID: g.Last.ID,
			SampleMessage: g.Sample, Message: NormalizeErrorMessage(g.Sample),
		}
		for h := floorHour(from); h.Before(to); h = h.Add(time.Hour) {
			eg.Hourly = append(eg.Hourly, g.hourly[h.Unix()])
		}
		out = append(out, eg)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Failures != out[j].Failures {
			return out[i].Failures > out[j].Failures
		}
		if out[i].Kind != out[j].Kind {
			return out[i].Kind < out[j].Kind
		}
		return out[i].Fingerprint < out[j].Fingerprint
	})
	return out
}

// TestErrorGroupsMatchAcrossRollupAndRaw is the SQLite half of the error-group
// oracle.
func TestErrorGroupsMatchAcrossRollupAndRaw(t *testing.T) {
	t.Parallel()
	errorGroupsOracleSuite(t, sqliteOpener)
}
